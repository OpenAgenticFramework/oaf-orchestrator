# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``oaf.pending_action_binding(uuid)`` against a real database (0003t, #93).

M1 mints an approval link from what this answers, so each claim here is a claim about a link that
would otherwise be minted wrongly or refused for the wrong reason:

* the five facts, for the real caller: ``oaf_minting``, the role that owns
  ``oaf.mint_approval_link``, holding no tenant credential -- the definer's owner bypasses the
  tenant wall, and M1 compares the ``tenant_id`` it is handed;
* the status word is the row's own, unmapped, so ``open`` is distinguishable from an answered one;
* ``live`` is the deadline, read on the clock, so a passed deadline A15 has not applied yet is
  already not live;
* the creating person comes from both columns M9's own answer path compares, and is NULL for a run
  creator and for a credential with nobody behind it;
* the action's run is the row's own ``run_id`` (0003x, oaf-kernel#231), NULL for an action with no
  run, and never the creating run: M1 compares it with the notifying run credential;
* an unknown id answers nothing, and an id two tenants share is refused rather than resolved;
* only ``oaf_minting`` may call it: the two application logins are refused, and PUBLIC holds
  nothing.

The rows are planted as the superuser, as the rest of ``tests/db`` plants them; the ``rows``
fixture empties the table when the test ends. The call is made under ``SET LOCAL ROLE``, because
``oaf_minting`` is a role with no login of its own.
"""

import uuid
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from oaf_kernel.db import no_tenant_transaction, scoped_transaction
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.dbfixtures import Rows

BINDING = text("SELECT * FROM oaf.pending_action_binding(CAST(:action AS uuid))")
SIGNATURE = "oaf.pending_action_binding(uuid)"
DEFINER = "m09_orchestrator_definer"
MINTING = "oaf_minting"
COLUMNS = ["tenant_id", "status", "live", "created_by_subject", "run_id"]


def plant(
    su: psycopg.Connection,
    *,
    tenant: uuid.UUID | None = None,
    action: uuid.UUID | None = None,
    status: str = "open",
    deadline: datetime | None = None,
    created_by_kind: str = "session",
    created_by_subject: str | None = "set",
    created_by_user: uuid.UUID | None = None,
    answered_by_kind: str | None = None,
    run_id: uuid.UUID | None = None,
) -> tuple[uuid.UUID, uuid.UUID]:
    """One ``pending_actions`` row, honouring the table's checks. Returns ``(tenant, action)``."""
    tenant = tenant or uuid.uuid4()
    action = action or uuid.uuid4()
    by_run = created_by_kind == "run"
    if created_by_subject == "set":
        created_by_subject = None if by_run else f"usr_{uuid.uuid4().hex}"
    su.execute(
        "INSERT INTO m09_orchestrator.pending_actions (tenant_id, id, kind, created_by_kind, "
        "created_by_subject, created_by_user, created_by_run, subject, description, deadline, "
        "status, answered_by_kind, answered_at, run_id) "
        "VALUES (%s, %s, 'form', %s, %s, %s, %s, 'subject', 'description', %s, %s, %s, %s, %s)",
        (
            tenant,
            action,
            created_by_kind,
            created_by_subject,
            created_by_user,
            action if by_run else None,
            deadline,
            status,
            answered_by_kind,
            None if status == "open" else datetime.now(UTC),
            run_id,
        ),
    )
    return tenant, action


def ask(
    su: psycopg.Connection, action: uuid.UUID | None, role: str = MINTING
) -> list[tuple[object, ...]]:
    """The binding as ``role`` sees it, with the column names it declares. ``SET LOCAL ROLE``
    because ``oaf_minting`` is a role with no login of its own."""
    with su.transaction():
        su.execute(f"SET LOCAL ROLE {role}")
        found = su.execute("SELECT * FROM oaf.pending_action_binding(CAST(%s AS uuid))", (action,))
        assert [column.name for column in found.description or []] == COLUMNS
        return found.fetchall()


# --- the five facts ---------------------------------------------------------------------------


def test_an_open_person_created_action_answers_its_tenant_status_life_and_person(
    su: psycopg.Connection, rows: Rows
) -> None:
    """The happy path, from which a link is minted: no deadline is live, and the person is the one
    A170 named at creation (``created_by_user``, 0003k)."""
    person = uuid.uuid4()
    tenant, action = plant(su, created_by_user=person)
    assert ask(su, action) == [(tenant, "open", True, person, None)]


def test_the_status_word_is_the_rows_own(su: psycopg.Connection, rows: Rows) -> None:
    """M9 has no ``pending`` or ``submitted`` status: ``open`` is the one a link may be minted
    for, and a mapping here would hide an answered action behind a word M1 does not compare."""
    seen = {}
    for status, answered_by in (
        ("open", None),
        ("approved", "session"),
        ("rejected", "session"),
        ("expired", "deadline"),
        ("cancelled", None),
    ):
        _, action = plant(su, status=status, answered_by_kind=answered_by)
        seen[status] = ask(su, action)[0][1]
    assert seen == {
        "open": "open",
        "approved": "approved",
        "rejected": "rejected",
        "expired": "expired",
        "cancelled": "cancelled",
    }


def test_live_is_the_deadline_and_a_passed_one_is_not_live(
    su: psycopg.Connection, rows: Rows
) -> None:
    """A deadline A15 has not applied yet leaves the row ``open``, and M9's answer path refuses
    it, so a link minted on the status alone would be a link that cannot be used."""
    now = datetime.now(UTC)
    _, none = plant(su)
    _, future = plant(su, deadline=now + timedelta(hours=1))
    _, passed = plant(su, deadline=now - timedelta(seconds=1))
    assert [ask(su, a)[0][1:3] for a in (none, future, passed)] == [
        ("open", True),
        ("open", True),
        ("open", False),
    ]


def test_the_person_is_read_from_both_columns_and_is_null_where_there_is_none(
    su: psycopg.Connection, rows: Rows
) -> None:
    """``created_by_user`` first, then the subject when it names a user -- the pair M9's own answer
    path compares, so a link is never minted for someone who would be refused at answer time.
    NULL for a run creator and for a key with nobody behind it."""
    person, behind_the_key = uuid.uuid4(), uuid.uuid4()
    _, by_user = plant(su, created_by_subject=f"usr_{person.hex}", created_by_user=None)
    _, by_key = plant(
        su,
        created_by_kind="api_key",
        created_by_subject=f"key_{uuid.uuid4().hex}",
        created_by_user=behind_the_key,
    )
    _, anonymous_key = plant(
        su, created_by_kind="api_key", created_by_subject=f"key_{uuid.uuid4().hex}"
    )
    _, by_run = plant(su, created_by_kind="run")
    assert [ask(su, a)[0][3] for a in (by_user, by_key, anonymous_key, by_run)] == [
        person,
        behind_the_key,
        None,
        None,
    ]


def test_the_run_is_the_actions_own_and_null_when_it_holds_none(
    su: psycopg.Connection, rows: Rows
) -> None:
    """0003x (oaf-kernel#231): ``run_id`` is the run the action holds -- a workflow's human node,
    an agent's tool approval -- which is the run the orchestrator notifies under. An action that
    holds no run answers NULL, so no run owns it. A run-created action whose ``created_by_run``
    differs from the run it holds answers the held run: owning is holding, not creating."""
    held, creator = uuid.uuid4(), uuid.uuid4()
    _, holds = plant(su, run_id=held)
    _, holds_none = plant(su)
    _, created_by_another = plant(su, created_by_kind="run", run_id=held)
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET created_by_run = %s WHERE id = %s",
        (creator, created_by_another),
    )
    # Each plant is its own tenant, so the one-open-action-per-run index does not apply here.
    assert [ask(su, a)[0][4] for a in (holds, holds_none, created_by_another)] == [
        held,
        None,
        held,
    ]


# --- what it will not answer ------------------------------------------------------------------


def test_an_unknown_id_and_a_null_id_answer_nothing(su: psycopg.Connection, rows: Rows) -> None:
    plant(su)
    assert ask(su, uuid.uuid4()) == []
    assert ask(su, None) == []


def test_an_id_two_tenants_share_is_refused_rather_than_resolved_to_either(
    su: psycopg.Connection, rows: Rows
) -> None:
    """The key is ``(tenant_id, id)``, so an id is unique per tenant only. Answering for one of
    the two would have M1 compare a tenant that is not the action's."""
    shared = uuid.uuid4()
    plant(su, action=shared)
    plant(su, action=shared)
    with pytest.raises(psycopg.errors.InsufficientPrivilege) as refused:
        ask(su, shared)
    assert "is not unique" in str(refused.value)


def test_it_reads_a_tenants_row_with_no_credential_in_scope(
    su: psycopg.Connection, rows: Rows
) -> None:
    """The owner bypasses the tenant wall (0001), which is what lets M1 be handed a tenant to
    compare; the binding takes no tenant argument, so there is nothing for a caller to assert."""
    tenant, action = plant(su)
    with su.transaction():
        su.execute(f"SET LOCAL ROLE {MINTING}")
        scope = su.execute("SELECT oaf.current_tenant()").fetchone()
        assert scope is not None and scope[0] is None
        found = su.execute(
            "SELECT tenant_id FROM oaf.pending_action_binding(CAST(%s AS uuid))", (action,)
        ).fetchall()
    assert found == [(tenant,)]


def test_the_lookup_by_action_id_alone_has_an_index(su: psycopg.Connection) -> None:
    """The primary key is ``(tenant_id, id)`` and the binding has no tenant to lead it, so without
    this index every mint reads the table end to end."""
    found = su.execute(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'm09_orchestrator' "
        "AND tablename = 'pending_actions' AND indexname = 'pending_actions_id'"
    ).fetchone()
    assert found is not None, "no index on pending_actions (id)"
    assert found[0].endswith("USING btree (id)")


# --- who may call it --------------------------------------------------------------------------


def test_only_the_minting_owner_may_execute_it(su: psycopg.Connection) -> None:
    """Read from the ACL, which is what a ``GRANT`` writes, with the owner it was handed to."""
    found = su.execute(
        "SELECT p.oid::regprocedure::text, pg_get_userbyid(p.proowner), "
        "ARRAY(SELECT DISTINCT a.grantee::regrole::text FROM aclexplode(p.proacl) a "
        "WHERE a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner) "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = 'oaf' AND p.proname = 'pending_action_binding'"
    ).fetchall()
    assert [(name, owner, sorted(grantees)) for name, owner, grantees in found] == [
        (SIGNATURE, DEFINER, [MINTING])
    ]
    public = su.execute(
        "SELECT has_function_privilege('public', %s, 'EXECUTE')", (SIGNATURE,)
    ).fetchone()
    assert public is not None and public[0] is False


@pytest.mark.parametrize("with_credential", [False, True])
async def test_a_tenant_login_is_refused(
    app_engine: AsyncEngine, rows: Rows, with_credential: bool
) -> None:
    """``oaf_app`` serves tenants' requests and never mints an approval link: it holds no
    ``EXECUTE``, with or without a credential in scope."""
    params = {"action": str(uuid.uuid4())}
    with pytest.raises(DBAPIError) as refused:
        if with_credential:
            async with scoped_transaction(app_engine, rows.credential().context()) as conn:
                await conn.execute(BINDING, params)
        else:
            async with no_tenant_transaction(app_engine) as conn:
                await conn.execute(BINDING, params)
    assert isinstance(refused.value.orig, psycopg.errors.InsufficientPrivilege)


async def test_the_worker_login_is_refused(worker_engine: AsyncEngine) -> None:
    """The run worker holds ``EXECUTE`` on M9's other ``oaf`` definers and must not hold this
    one: nothing in a run's own path mints a link."""
    with pytest.raises(DBAPIError) as refused:
        async with no_tenant_transaction(worker_engine) as conn:
            await conn.execute(BINDING, {"action": str(uuid.uuid4())})
    assert isinstance(refused.value.orig, psycopg.errors.InsufficientPrivilege)
