# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Fixtures for the tests that need Postgres.

``OAF_TEST_DATABASE_URL`` names the superuser of a database prepared by ``scripts/db_setup.sh``
(bootstrapped and migrated by the pinned ``oaf-api`` image, then ``m09_orchestrator``), and
``OAF_TEST_SECRETS_DIR`` the directory bootstrap wrote the password files to. Without them these
tests skip, and under ``CI=true`` they fail -- a database suite that quietly skipped would report
green with nothing measured.

**One login per caller, because the privileges are the design.** ``oaf_app`` for the listeners,
``oaf_worker`` for the claim, the lease and the reaper (0003j), ``oaf_maint`` for what the
operator's login is refused,
``oaf_orchestrator_consumers`` for the lifecycle consumer's apply half and
``oaf_files_maintenance`` for the grace-end purge (oaf-api#406). A test that used the superuser
throughout would pass whatever the grants said, which is most of what there is to get wrong here.

**The superuser plants rows and nothing else.** Credentials (``oaf.credentials``) and service
identities are M01's, and M9 never writes them; a test needs them to exist so that a scoped
transaction can be opened at all, so they are inserted directly and removed when the test ends.

**``oaf.mint_run_credential`` (A13) is M01's and is not written yet.** Where the database already
has it, these tests use it. Where it does not, ``mint`` installs a stand-in with the pinned
signature that does what the contract says -- writes a ``run`` credential for the run with the
given expiry and returns its value -- so that A12's **own** behaviour can be measured at all.

Two things about that, because a stand-in is exactly the kind of prop that quietly becomes the
thing being tested:

* **No test here asserts anything about A13's behaviour.** The one claim made about it is that A12
  goes through it, and that is read from the migration's text in ``tests/test_migration_text.py``,
  which needs neither a database nor a stand-in. What the database tests measure is A12's own
  property -- lease, generation, event and credential in **one** transaction -- which holds for
  any A13 that writes in its caller's transaction and is what rolling the claim back proves.
* **The stand-in needs a privilege the real A13 will not need from this role**, because it stands
  in the m09 definer's shoes rather than M01's minting owner's: it is granted ``INSERT`` on
  ``oaf.credentials`` for the session and it is taken away again afterwards. So the live-catalog
  assertions in ``test_roles.py`` are about this schema's own tables, where the fixture changes
  nothing, and the claim that the migration grants this role nothing outside its own schema is
  read from the migration's text instead of from the catalog it would pollute.
"""

import hashlib
import os
import secrets as secrets_module
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from pathlib import Path

import psycopg
import pytest
from oaf_kernel.context import Actor, CredentialKind, TenantContext
from oaf_kernel.db import create_engine
from oaf_kernel.ids import from_uuid, new_id
from pydantic import SecretStr
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

DATABASE_URL = os.environ.get("OAF_TEST_DATABASE_URL")
SECRETS_DIR = os.environ.get("OAF_TEST_SECRETS_DIR")

#: The stand-in for M01's A13, with its pinned signature. Installed only when the database has no
#: ``oaf.mint_run_credential`` at all; see this module's docstring.
MINT_STANDIN = """
CREATE FUNCTION oaf.mint_run_credential(p_run uuid, p_expires_at timestamptz)
RETURNS text
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $mint_run_credential$
DECLARE
  v_value text;
BEGIN
  v_value := replace(gen_random_uuid()::text, '-', '')
          || replace(gen_random_uuid()::text, '-', '');
  INSERT INTO oaf.credentials (hash, tenant_id, kind, subject_id, expires_at)
  SELECT encode(sha256(convert_to(v_value, 'UTF8')), 'hex'), r.tenant_id, 'run', r.id,
         p_expires_at
    FROM m09_orchestrator.runs AS r
   WHERE r.id = p_run;
  RETURN v_value;
END
$mint_run_credential$
"""


#: The stand-in for M11's ``oaf.bound_trigger_target()`` (oaf-kernel#216, oaf-triggers 0009; its
#: ``source_node_id``, oaf-orchestrator#104, oaf-triggers 0010), with its pinned signature: the
#: trigger the job credential in scope is bound to, the target that trigger's row pins and the
#: workflow trigger node the row belongs to, read ``FOR SHARE``. M11's definer reads its own
#: ``triggers`` row, which this database does not have (oaf-triggers is another repository); the
#: stand-in reads the same columns from ``oaf.standin_trigger_pins``, a table the tests plant per
#: (tenant, trigger), and holds that row ``FOR SHARE`` as M11's holds its own, so a change of pin
#: waits for a start in flight. It answers no row for a credential bound to no live firing.
#: Installed only when the database has no such function. No test asserts the stand-in's own
#: behaviour; what the tests measure is M9's use of its answer, and where in the start M9 asks.
BOUND_TARGET_STANDIN = (
    """
CREATE TABLE oaf.standin_trigger_pins (
  tenant_id uuid NOT NULL,
  trigger_id uuid NOT NULL,
  target_kind text NOT NULL,
  target_id text NOT NULL,
  target_version integer NOT NULL,
  source_node_id text,
  PRIMARY KEY (tenant_id, trigger_id)
)
""",
    """
CREATE FUNCTION oaf.bound_trigger_target()
RETURNS TABLE (trigger_id uuid, target_kind text, target_id text, target_version integer,
               source_node_id text)
LANGUAGE sql VOLATILE SET search_path = pg_catalog AS $bound_trigger_target$
  SELECT p.trigger_id, p.target_kind, p.target_id, p.target_version, p.source_node_id
    FROM oaf.current_job_binding() AS b
    JOIN oaf.standin_trigger_pins AS p
      ON p.tenant_id = oaf.current_tenant()
     AND p.trigger_id = (b.scope ->> 'trigger_id')::uuid
   WHERE b.live
     AND b.source_kind IN ('webhook_firing', 'schedule_firing', 'watcher_poll', 'email_firing',
                           'test_firing')
     FOR SHARE OF p
$bound_trigger_target$
""",
)


def _require_database() -> tuple[str, Path]:
    if not DATABASE_URL or not SECRETS_DIR:
        message = "set OAF_TEST_DATABASE_URL and OAF_TEST_SECRETS_DIR (scripts/db_setup.sh)"
        if os.environ.get("CI") == "true":
            pytest.fail(message)
        pytest.skip(message)
    return DATABASE_URL, Path(SECRETS_DIR)


def sha256(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


@dataclass(frozen=True)
class Credential:
    """A credential a test planted, and the context that presents it."""

    value: str
    hash: str
    tenant_id: str
    kind: CredentialKind
    subject: uuid.UUID

    def context(self, *, actor: Actor | None = None) -> TenantContext:
        if actor is None:
            if self.kind == "run":
                actor = Actor(kind="run", id=from_uuid(self.subject, "run"))
            else:
                actor = Actor(kind="user", id=from_uuid(self.subject, "usr"))
        return TenantContext(
            tenant_id=self.tenant_id,
            actor=actor,
            credential=self.kind,
            credential_hash=SecretStr(self.hash),
            source="ui" if self.kind == "session" else "system",
            request_id=new_id("req"),
        )

    def behalf(self) -> dict[str, str]:
        """The two headers the gateway forwards for this credential."""
        return {
            "OAF-On-Behalf-Of": f"{self.hash};{self.tenant_id}",
            "OAF-Source": "ui" if self.kind == "session" else "system",
        }


@dataclass
class Rows:
    """Rows a test wrote as the superuser, removed when it ends."""

    su: psycopg.Connection
    tokens: dict[str, str] = field(default_factory=dict)
    hashes: list[str] = field(default_factory=list)
    service_hashes: list[str] = field(default_factory=list)
    users: list[uuid.UUID] = field(default_factory=list)

    def service(self, name: str) -> str:
        """A registered service token for ``name`` (a bare service identity, ADR 0020 point 3)."""
        if name not in self.tokens:
            token = secrets_module.token_hex(32)
            self.su.execute(
                "INSERT INTO oaf.service_identities (service, token_hash) VALUES (%s, %s)",
                (name, sha256(token)),
            )
            self.service_hashes.append(sha256(token))
            self.tokens[name] = token
        return self.tokens[name]

    def credential(
        self,
        kind: CredentialKind = "session",
        *,
        tenant: uuid.UUID | None = None,
        subject: uuid.UUID | None = None,
    ) -> Credential:
        tenant = tenant or uuid.uuid4()
        subject = subject or uuid.uuid4()
        value = secrets_module.token_hex(32)
        hashed = sha256(value)
        self.su.execute(
            "INSERT INTO oaf.credentials (hash, tenant_id, kind, subject_id, expires_at) "
            "VALUES (%s, %s, %s, %s, now() + interval '1 hour')",
            (hashed, tenant, kind, subject),
        )
        self.hashes.append(hashed)
        return Credential(value, hashed, from_uuid(tenant, "ten"), kind, subject)

    def operator(self, *, tenant: uuid.UUID | None = None) -> Credential:
        """A session of the installation operator: an M01 user listed in ``operators``, which is
        what A46 ``oaf.current_credential_is_operator()`` reads. Removed with the test's rows."""
        user = uuid.uuid4()
        self.su.execute(
            "INSERT INTO m01_identity.users (id, email, name) VALUES (%s, %s, 'Operator')",
            (user, f"operator-{user.hex}@example.test"),
        )
        self.users.append(user)
        self.su.execute("INSERT INTO m01_identity.operators (user_id) VALUES (%s)", (user,))
        return self.credential("session", tenant=tenant, subject=user)

    def run_credential_for(self, run_id: str, tenant_id: str) -> Credential:
        """A ``run`` credential whose subject is that run, as A13 will mint."""
        return self.credential(
            "run",
            tenant=uuid.UUID(tenant_id.partition("_")[2]),
            subject=uuid.UUID(run_id.partition("_")[2]),
        )

    def revoked(self) -> list[str]:
        found = self.su.execute(
            "SELECT hash FROM oaf.credentials WHERE revoked AND hash = ANY(%s)", (self.hashes,)
        ).fetchall()
        return [row[0] for row in found]

    def cleanup(self) -> None:
        # Children before parents, and the three M9 tables before the credentials that reached
        # them, so a failed test cannot leave a row that makes the next one pass or fail wrongly.
        self.su.execute("DELETE FROM m09_orchestrator.run_settings")
        self.su.execute("DELETE FROM m09_orchestrator.web_access_settings")
        self.su.execute("DELETE FROM m09_orchestrator.run_cap_overrides")
        # The cap tables refuse any writer but an operator session, the superuser included
        # (0003l's trigger); the reset to the seeded default goes round it, as a restore would.
        with self.su.transaction():
            self.su.execute("SET LOCAL session_replication_role = replica")
            self.su.execute("UPDATE m09_orchestrator.run_cap_default SET cap = 10")
        self.su.execute("DELETE FROM m09_orchestrator.operation_ledger")
        self.su.execute("DELETE FROM m09_orchestrator.waits")
        self.su.execute("DELETE FROM m09_orchestrator.pending_actions")
        self.su.execute("DELETE FROM m09_orchestrator.run_idempotency")
        self.su.execute("DELETE FROM m09_orchestrator.run_threads")
        self.su.execute("DELETE FROM m09_orchestrator.run_events")
        self.su.execute("DELETE FROM m09_orchestrator.run_seq")
        self.su.execute("DELETE FROM m09_orchestrator.steps")
        self.su.execute("DELETE FROM m09_orchestrator.run_inputs")
        self.su.execute("DELETE FROM m09_orchestrator.runs")
        self.su.execute("DELETE FROM m01_identity.run_scopes")
        self.su.execute("DELETE FROM m09_orchestrator.oaf_internal_idempotency")
        self.su.execute("DELETE FROM m09_orchestrator.oaf_internal_idempotency_installation")
        if self.hashes:
            self.su.execute("DELETE FROM oaf.credentials WHERE hash = ANY(%s)", (self.hashes,))
        if self.users:
            self.su.execute("DELETE FROM m01_identity.users WHERE id = ANY(%s)", (self.users,))
        if self.service_hashes:
            self.su.execute(
                "DELETE FROM oaf.service_identities WHERE token_hash = ANY(%s)",
                (self.service_hashes,),
            )


@pytest.fixture
def su() -> Iterator[psycopg.Connection]:
    url, _ = _require_database()
    with psycopg.connect(url, autocommit=True) as connection:
        yield connection


@pytest.fixture
def rows(su: psycopg.Connection) -> Iterator[Rows]:
    found = Rows(su)
    found.cleanup()
    try:
        yield found
    finally:
        found.cleanup()


@pytest.fixture(scope="session")
def mint() -> Iterator[str]:
    """Make sure the database has ``oaf.mint_run_credential``; say which one it has.

    ``"platform"`` when M01 brought it, ``"stand-in"`` when this fixture installed one. Yielded
    rather than hidden, so a test that cares can name it and a failure report carries it.
    """
    url, _ = _require_database()
    with psycopg.connect(url, autocommit=True) as connection:
        found = connection.execute(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'oaf' AND p.proname = 'mint_run_credential'"
        ).fetchone()
        assert found is not None
        if found[0]:
            yield "platform"
            return
        connection.execute(MINT_STANDIN)
        connection.execute(
            "ALTER FUNCTION oaf.mint_run_credential(uuid, timestamptz) "
            "OWNER TO m09_orchestrator_definer"
        )
        # The stand-in stands in M01's shoes but is owned by this schema's definer, which is why
        # it needs a privilege the real A13 will not need from this role. Taken away below.
        connection.execute("GRANT INSERT ON oaf.credentials TO m09_orchestrator_definer")
        try:
            yield "stand-in"
        finally:
            connection.execute("REVOKE INSERT ON oaf.credentials FROM m09_orchestrator_definer")
            connection.execute("DROP FUNCTION oaf.mint_run_credential(uuid, timestamptz)")


@pytest.fixture(scope="session")
def bound_target() -> Iterator[str]:
    """Make sure the database has ``oaf.bound_trigger_target()``; say which one it has
    (``"platform"`` or ``"stand-in"``, as ``mint``)."""
    url, _ = _require_database()
    with psycopg.connect(url, autocommit=True) as connection:
        found = connection.execute(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
            "WHERE n.nspname = 'oaf' AND p.proname = 'bound_trigger_target'"
        ).fetchone()
        assert found is not None
        if found[0]:
            yield "platform"
            return
        for statement in BOUND_TARGET_STANDIN:
            connection.execute(statement)
        connection.execute("REVOKE EXECUTE ON FUNCTION oaf.bound_trigger_target() FROM PUBLIC")
        connection.execute("GRANT EXECUTE ON FUNCTION oaf.bound_trigger_target() TO oaf_app")
        # FOR SHARE needs UPDATE on the row's table, as M11's definer owner holds on ``triggers``.
        connection.execute("GRANT SELECT, UPDATE ON oaf.standin_trigger_pins TO oaf_app")
        try:
            yield "stand-in"
        finally:
            connection.execute("DROP FUNCTION oaf.bound_trigger_target()")
            connection.execute("DROP TABLE oaf.standin_trigger_pins")


def _engine_for(login: str) -> AsyncEngine:
    url, secrets_dir = _require_database()
    password = (secrets_dir / f"{login}.password").read_text().strip()
    built = make_url(url).set(drivername="postgresql+psycopg", username=login, password=password)
    return create_engine(built.render_as_string(hide_password=False))


@pytest.fixture
async def app_engine() -> AsyncIterator[AsyncEngine]:
    """``oaf_app``: the login the two listeners run as."""
    built = _engine_for("oaf_app")
    try:
        yield built
    finally:
        await built.dispose()


@pytest.fixture
async def worker_engine() -> AsyncIterator[AsyncEngine]:
    """``oaf_worker``: the only login that may claim a run or hold a lease."""
    built = _engine_for("oaf_worker")
    try:
        yield built
    finally:
        await built.dispose()


@pytest.fixture
async def consumers_engine() -> AsyncIterator[AsyncEngine]:
    """``oaf_orchestrator_consumers``: the lifecycle consumer's apply login (oaf-api#406, 0003f)."""
    built = _engine_for("oaf_orchestrator_consumers")
    try:
        yield built
    finally:
        await built.dispose()


@pytest.fixture
async def files_maintenance_engine() -> AsyncIterator[AsyncEngine]:
    """``oaf_files_maintenance``: oaf-api's grace-end purge, which calls this module's purge."""
    built = _engine_for("oaf_files_maintenance")
    try:
        yield built
    finally:
        await built.dispose()


@pytest.fixture
async def maint_engine() -> AsyncIterator[AsyncEngine]:
    """``oaf_maint``: the operator's login, which every M9 definer body refuses (0003f, 0003j)."""
    built = _engine_for("oaf_maint")
    try:
        yield built
    finally:
        await built.dispose()
