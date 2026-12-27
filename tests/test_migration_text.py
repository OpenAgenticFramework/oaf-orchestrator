# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The migrations, read as text, against the four shapes something outside this repository needs.

``oaf-api`` owns the guard for schema ``m09_orchestrator`` and ships none of its SQL: it pins every
definer here by a **digest of the body exactly as written**, generated from this package by
``scripts/gen_external_chain.py``. That generator is not run in this repository's CI and cannot be
-- a drift check needs both checkouts -- so freshness is an obligation on this side, and these
tests are the part of it that can be automated here:

1. **Every definer is in the one shape that generator can read**: ``RETURNS``, ``LANGUAGE``,
   volatility, ``SECURITY DEFINER``, ``SET search_path``, then a dollar-quoted body whose tag holds
   letters and underscores only. A tag with a digit in it (``$v2$``) parses in Postgres and is
   invisible to the generator, which drops the definer from the artefact, leaves its pin unanchored
   and tells nobody.
2. **Each definition is whole inside one Python string literal**, because that is what the
   generator reads. A definition built by concatenation applies correctly and digests as nothing.
3. **No schema of another module is named.** ``oaf-lint`` makes this check from a ``mNN_name/``
   path segment, and this package has none -- ``src/oaf_orchestrator/migrations`` is the path
   ``oaf-api``'s generator expects -- so the lint infers no module here and the check is made in
   this file instead. Losing it silently is how a module ends up reading another's tables.
4. **The revision chain is linear and its ids are real.** A placeholder id, or a second root,
   would be published as a graph the guard cannot place a live head in.
"""

import ast
import importlib
import re
from pathlib import Path

import pytest

VERSIONS = Path("src/oaf_orchestrator/migrations/versions")

# The generator's own pattern (oaf-api ``db/guard/migration_text.py``), kept to the parts that
# decide whether a definition is readable at all.
DEFINITION = re.compile(
    r"\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+"
    r"(?P<name>[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*)\s*\((?P<args>[^()]*)\)\s*"
    r"RETURNS\s+(?P<returns>.+?)\s+"
    r"LANGUAGE\s+(?P<language>[a-z]+)\s+"
    r"(?P<volatility>STABLE|VOLATILE|IMMUTABLE)\s+"
    r"(?P<definer>SECURITY\s+DEFINER\s+)?"
    r"SET\s+search_path\s*=\s*(?P<path>[a-z_][a-z0-9_]*(?:\s*,\s*[a-z_][a-z0-9_]*)*)\s+"
    r"AS\s+(?P<tag>\$[a-z_]*\$)(?P<body>.*?)(?P=tag)",
    re.IGNORECASE | re.DOTALL,
)
ANY_DEFINITION = re.compile(r"\bcreate\s+(?:or\s+replace\s+)?function\b", re.IGNORECASE)
#: Whether an occurrence the strict pattern cannot read **might** be a definer, which is the
#: generator's own rule and the one this file has to copy. It asks "can I be sure this is *not* a
#: definer", not "does it look like one": the generator skips an unreadable definition only when
#: there is no ``SECURITY`` word in it, and refuses the file otherwise. Copying that here matters
#: in both directions -- a stricter rule would fail on the words ``CREATE FUNCTION`` appearing in
#: a docstring, and the fix for a false positive is always to relax the check, which is how a
#: check stops checking.
SECURITY_WORD = re.compile(r"\bsecurity\b", re.IGNORECASE)
INVOKER = re.compile(r"\bsecurity\s+invoker\b", re.IGNORECASE)
#: A reference to a module schema: ``mNN_name`` followed by a dot, and the name after it.
FOREIGN_SCHEMA = re.compile(
    r"(?<![\w$])(m\d{2}_[a-z0-9_]+)\s*\.\s*([a-z_][a-z0-9_]*)?", re.IGNORECASE
)
#: The one function of another module a migration here may name: M2's A78, which the README's
#: event-consumer rule (step 3; R38) has A85 call so that the tenant comes from M2's row. Exact
#: ``schema.function``: anything else of M2's, or of any other module, is still a finding.
ALLOWED_FOREIGN = frozenset({"m02_tenancy.tenant_lifecycle_event"})
#: Suffixes that make ``m09_orchestrator<suffix>`` a role rather than a schema.
ROLE_SUFFIXES = ("_definer", "_run_check", "_run_events_reader", "_outbox_reader", "_event_jobs")

#: The definers this package delivers, with the architecture's number for each.
EXPECTED = {
    "oaf.claim_run()": "A12",
    "oaf.renew_run_lease(p_run uuid, p_fencing bigint)": "A74",
    "oaf.claim_is_current(p_run uuid, p_fencing bigint)": "A20",
    "oaf.claim_expired_runs()": "A21",
    "m09_orchestrator.on_tenant_lifecycle(p_event uuid)": "A85",
    "m09_orchestrator.purge_tenant_rows(p_tenant uuid)": "purge (list A)",
    "oaf.queue_depth()": "A30",
    "oaf.enqueue_due_waits()": "A15",
    "m09_orchestrator.run_committed(p_run uuid)": "A101",
    "m09_orchestrator.read_run_events(p_after bigint, p_limit integer)": "A76 (run events)",
    "m09_orchestrator.enqueue_event_job(p_event uuid, p_consumer text)": "A77",
    "oaf.pending_action_binding(p_action uuid)": "the approval-link binding",
}


def files() -> list[Path]:
    found = sorted(p for p in VERSIONS.glob("*.py") if p.name != "__init__.py")
    assert found, f"no migrations under {VERSIONS}"
    return found


def literals(path: Path) -> list[str]:
    """Every string constant in the file, docstrings included: what the generator reads."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]


def definitions() -> dict[str, re.Match[str]]:
    found: dict[str, re.Match[str]] = {}
    for path in files():
        for literal in literals(path):
            for match in DEFINITION.finditer(literal):
                signature = f"{match.group('name')}({match.group('args').strip()})"
                found[signature] = match
    return found


def might_be_a_definer(span: str) -> bool:
    """The generator's rule, copied: only an explicit ``SECURITY INVOKER``, or no ``SECURITY``
    word at all, is confidently not a definer."""
    return bool(SECURITY_WORD.search(span)) and not INVOKER.search(span)


def test_every_definition_is_readable_and_whole_in_one_literal() -> None:
    """A ``CREATE FUNCTION`` the generator cannot read is a definer nobody pinned."""
    for path in files():
        in_literals = sum(len(ANY_DEFINITION.findall(text)) for text in literals(path))
        in_file = len(ANY_DEFINITION.findall(path.read_text(encoding="utf-8")))
        # Equal, not merely non-zero: a definition split across two literals, or built outside a
        # literal, raises the file's count without raising the literals' count.
        assert in_literals == in_file, f"{path.name}: a definition is not inside one literal"
        for text in literals(path):
            for start in ANY_DEFINITION.finditer(text):
                if DEFINITION.search(text, start.start()):
                    continue
                # Unreadable. That is a failure unless it is confidently not a definer -- the
                # words appearing in prose, which is the only other way they occur here.
                assert not might_be_a_definer(text[start.start() :]), (
                    f"{path.name}: a definition at offset {start.start()} is not in the "
                    "shape oaf-api's chain generator reads"
                )


def test_every_expected_definer_is_present_and_is_a_definer() -> None:
    found = definitions()
    for signature, number in EXPECTED.items():
        assert signature in found, f"{number} {signature} is missing"
        assert found[signature].group("definer"), f"{number} is not SECURITY DEFINER"


@pytest.mark.parametrize("signature", sorted(EXPECTED))
def test_a_dollar_quote_tag_holds_letters_and_underscores_only(signature: str) -> None:
    """The ruling behind this: the generator's tag class is ``[a-z_]*`` and Postgres's is wider."""
    tag = definitions()[signature].group("tag")
    assert re.fullmatch(r"\$[a-z_]*\$", tag), f"{signature}: tag {tag} is not letters-only"


@pytest.mark.parametrize("signature", sorted(EXPECTED))
def test_every_definer_sets_its_search_path(signature: str) -> None:
    """Without it the body resolves names against the caller's path, which the caller chooses."""
    assert definitions()[signature].group("path")


def test_no_schema_of_another_module_is_named() -> None:
    """The check ``oaf-lint`` cannot make at this path; see this module's docstring, point 3."""
    for path in files():
        text = path.read_text(encoding="utf-8")
        for name in text.split("\n"):
            for match in FOREIGN_SCHEMA.finditer(name):
                schema = match.group(1).lower()
                qualified = f"{schema}.{(match.group(2) or '').lower()}"
                assert schema == "m09_orchestrator" or qualified in ALLOWED_FOREIGN, (
                    f"{path.name}: names {qualified}"
                )
        # The role names this file does build must stay role names: followed by a dot they would
        # be schema references, which is exactly what the loop above would then catch.
        for suffix in ROLE_SUFFIXES:
            assert f"m09_orchestrator{suffix}." not in text


def test_the_revision_chain_is_linear_with_real_ids() -> None:
    chain: dict[str, str | None] = {}
    for path in files():
        namespace: dict[str, object] = {}
        for node in ast.parse(path.read_text(encoding="utf-8")).body:
            if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
                name = node.targets[0].id
                if name in ("revision", "down_revision"):
                    namespace[name] = ast.literal_eval(node.value)
        revision = namespace.get("revision")
        assert isinstance(revision, str) and revision, f"{path.name}: no revision id"
        assert revision == path.stem, f"{path.name}: revision {revision} is not the file name"
        assert "placeholder" not in revision and "phase2" not in revision
        # alembic_version.version_num is varchar(32): a longer id applies every statement of its
        # migration and then fails to record it.
        assert len(revision) <= 32, f"{path.name}: revision id longer than 32 characters"
        chain[revision] = namespace.get("down_revision")  # type: ignore[assignment]
    roots = [rev for rev, parent in chain.items() if parent is None]
    assert len(roots) == 1, f"a published graph needs one root, found {sorted(roots)}"
    for revision, parent in chain.items():
        assert parent is None or parent in chain, f"{revision}: parent {parent} is not here"
    assert len(set(chain.values())) == len(chain), "two revisions share a parent"


LEASE_BOUND = "oaf_orchestrator.migrations.versions.0003b_lease_bound_credentials"


def compact(text: str) -> str:
    return " ".join(text.split())


def statement(body: str, start: str) -> str:
    """The statement of ``body`` starting at ``start``, to its semicolon, whitespace folded."""
    tail = body[body.index(start) :]
    return compact(tail[: tail.index(";")])


CAPS_AT_CLAIM = "oaf_orchestrator.migrations.versions.0003m_run_caps_at_claim"
LONG_LIVED = "oaf_orchestrator.migrations.versions.0003n_long_lived_runs"
CLAIM_TENANT = "oaf_orchestrator.migrations.versions.0004i_claim_is_current_tenant"


def test_the_definers_read_are_the_lease_bound_ones() -> None:
    """The last revision to write A74 is 0003n, A20's is 0004i and A12's is 0003m; each replaces in
    place.

    ``definitions()`` keeps the last definition per signature, which is what the database ends up
    with; every test below reads that one. ``CREATE OR REPLACE`` keeps owner and grants.
    """
    for module_name, signature in (
        (CAPS_AT_CLAIM, "oaf.claim_run()"),
        (LONG_LIVED, "oaf.renew_run_lease(p_run uuid, p_fencing bigint)"),
        (CLAIM_TENANT, "oaf.claim_is_current(p_run uuid, p_fencing bigint)"),
    ):
        module = importlib.import_module(module_name)
        match = definitions()[signature]
        assert any(match.group(0) in text for text in module.DEFINERS), signature
        assert re.match(r"\s*CREATE\s+OR\s+REPLACE\s+FUNCTION", match.group(0)), signature


def test_the_claim_counts_the_tenant_again_under_its_lock() -> None:
    """A12 (0003m, oaf-orchestrator#67): the scan passes over tenants at their cap, then the
    tenant's advisory lock is taken and the cap and the going runs are read again before the
    lease is written. The lock's key is the one the module names."""
    module = importlib.import_module(CAPS_AT_CLAIM)
    body = compact(definitions()["oaf.claim_run()"].group("body"))
    assert module.CAP_LOCK_CLASS == int.from_bytes(b"oafc", "big")
    gate = body.index("IF session_user <> 'oaf_worker' THEN")
    scan = body.index("FOR UPDATE OF r SKIP LOCKED")
    lock = body.index(
        f"IF pg_try_advisory_xact_lock({module.CAP_LOCK_CLASS}, hashtext(v_tenant::text)) THEN"
    )
    recount = body.index("SELECT count(*) INTO v_going", lock)
    admit = body.index("EXIT WHEN v_status = 'queued' AND v_going < v_cap;")
    lease = body.index("SET status = 'starting'")
    assert gate < scan < lock < recount < admit < lease
    # The override, else the installation default, in the scan and again under the lock.
    assert body.count("FROM m09_orchestrator.run_cap_overrides AS o") == 2
    assert body.count("g.status IN ('starting', 'running')") == 2
    assert "RAISE EXCEPTION 'oaf.claim_run: the installation run cap is missing'" in body
    # The recount needs a fresh snapshot per statement: READ COMMITTED, refused otherwise, and
    # checked before the scan.
    isolation = body.index("IF current_setting('transaction_isolation') <> 'read committed' THEN")
    assert gate < isolation < scan
    # Both halves of the cap are read again after the lock, not carried from before it.
    after = body[lock:lease]
    assert "FROM m09_orchestrator.run_cap_overrides AS o WHERE o.tenant_id = v_tenant" in after
    assert "(SELECT d.cap FROM m09_orchestrator.run_cap_default AS d WHERE d.id)" in after
    assert "v_default" not in after


def test_the_retain_until_trigger_is_not_a_definer_and_fires_on_the_run_end() -> None:
    """0003m's trigger function runs as whoever ends the run: no ``SECURITY`` clause, so the
    guard pins its digest; it sets ``retain_until`` only on the write that sets ``ended_at``, from
    the tenant's retention or the contract's default."""
    module = importlib.import_module(CAPS_AT_CLAIM)
    settings = importlib.import_module(RUN_SETTINGS)
    whole = compact(module.RETAIN_UNTIL)
    assert "SECURITY" not in whole
    match = definitions()["m09_orchestrator.runs_retain_until()"]
    assert match.group("definer") is None
    assert (
        "IF NEW.ended_at IS NOT NULL AND (TG_OP = 'INSERT' OR OLD.ended_at IS NULL) THEN" in whole
    )
    assert "NEW.retain_until := NEW.ended_at + make_interval(days => COALESCE(" in whole
    assert f"WHERE s.tenant_id = NEW.tenant_id), {module.RETENTION_DEFAULT_DAYS}));" in whole
    assert settings.RETENTION_MIN <= module.RETENTION_DEFAULT_DAYS <= settings.RETENTION_MAX
    assert any(
        "BEFORE INSERT OR UPDATE ON m09_orchestrator.runs FOR EACH ROW" in compact(t)
        for t in module.TRIGGERS
    )


def test_the_claim_mints_the_credential_to_the_lease() -> None:
    """A12 mints the run credential to ``v_expires``, the value it writes as the lease."""
    lease = importlib.import_module(LEASE_BOUND).LEASE_SECONDS
    body = definitions()["oaf.claim_run()"].group("body")
    expiry = f"v_expires := clock_timestamp() + ({lease} * interval '1 second')"
    assert statement(body, "v_expires :=") == expiry
    assert "lease_expires_at = v_expires" in compact(body)
    assert statement(body, "v_token :=") == "v_token := oaf.mint_run_credential(v_run, v_expires)"


def test_the_heartbeat_renews_the_credential_to_the_lease_and_no_further() -> None:
    """A74 hands M01 exactly the lease expiry it writes, checks its answer, and only then writes.

    The order is the property: the credential renewal sits between the locked, fenced read and the
    lease update, and a NULL answer returns before the update.
    """
    lease = importlib.import_module(LEASE_BOUND).LEASE_SECONDS
    body = compact(definitions()["oaf.renew_run_lease(p_run uuid, p_fencing bigint)"].group("body"))
    read = body.index("FOR UPDATE")
    expiry = body.index(f"v_expires := clock_timestamp() + ({lease} * interval '1 second')")
    renew = body.index("v_renewed := oaf.renew_run_credential(p_run, v_expires)")
    refuse = body.index("IF v_renewed IS NULL THEN RETURN NULL; END IF;")
    write = body.index("SET lease_expires_at = v_expires")
    assert read < expiry < renew < refuse < write
    assert body.count("oaf.renew_run_credential(") == 1
    for check in ("r.fencing = p_fencing", "r.lease_expires_at > clock_timestamp()"):
        assert check in body[:read], check
    # And again once the lock is held, before anything is renewed.
    recheck = body[read:renew]
    for check in ("v_fencing IS DISTINCT FROM p_fencing", "v_lease <= clock_timestamp()"):
        assert check in recheck, check


LIFECYCLE = "oaf_orchestrator.migrations.versions.0003c_lifecycle_purge_queue"


def test_the_lifecycle_definer_takes_the_tenant_from_m2s_row_and_marks_only() -> None:
    """A85 asks A78 for the tenant and type, keys every write on that tenant, and only marks.

    The maintenance check comes first, and the tenant it writes under is the one A78 answered:
    nothing in its argument list could name another.
    """
    signature = "m09_orchestrator.on_tenant_lifecycle(p_event uuid)"
    body = compact(definitions()[signature].group("body"))
    # 0003f's replacement: the consumer's own login, never ``oaf_maint`` (oaf-api#406).
    gate = body.index("IF session_user <> 'oaf_orchestrator_consumers' THEN")
    assert "'oaf_maint'" not in body
    read = body.index("FROM m02_tenancy.tenant_lifecycle_event(p_event) AS e")
    first_write = body.index("UPDATE m09_orchestrator.runs")
    assert gate < read < first_write
    assert "WHERE q.tenant_id = v_tenant" in body
    # A suspension acts only while the tenant is still suspended, decided before any write.
    assert body.index("IF v_state IS DISTINCT FROM 'suspended' THEN RETURN 0;") < first_write
    assert "v_statuses := ARRAY['queued', 'starting', 'running'];" in body
    assert "v_statuses := ARRAY['queued', 'starting', 'running', 'waiting'];" in body
    # It marks; it never deletes and never reaches another table of the run's.
    assert not re.search(r"\bDELETE\s+FROM\b", body, re.IGNORECASE)


PENDING = "oaf_orchestrator.migrations.versions.0003d_pending_actions"


LEDGER = "oaf_orchestrator.migrations.versions.0003e_ledger_and_child_waits"
RUN_SETTINGS = "oaf_orchestrator.migrations.versions.0003l_run_settings_and_caps"
STEPS = "oaf_orchestrator.migrations.versions.0003r_steps"
WEB_ACCESS = "oaf_orchestrator.migrations.versions.0004f_web_access"


def test_the_purge_empties_exactly_the_tables_it_is_granted() -> None:
    """The DELETEs and the purge owner's grants name the same tables. Whether they are *every*
    tenant table is read from the catalogue by ``tests/db/test_lifecycle.py``.

    The last definition is 0004f's replacement, and the purge owner's grants are 0003e's list plus
    0003l's two tables plus 0003n's ``run_inputs`` plus 0003r's ``steps`` plus 0004f's
    ``web_access_settings``.
    """
    module = importlib.import_module(LONG_LIVED)
    steps = importlib.import_module(STEPS)
    settings = importlib.import_module(RUN_SETTINGS)
    earlier = importlib.import_module(LEDGER)
    assert set(settings.PURGED_TABLES) == {
        *earlier.PURGED_TABLES,
        "run_settings",
        "run_cap_overrides",
    }
    assert set(module.PURGED_TABLES) == {*settings.PURGED_TABLES, "run_inputs"}
    assert (
        "GRANT SELECT, DELETE ON m09_orchestrator.run_settings, "
        "m09_orchestrator.run_cap_overrides TO oaf_purge"
    ) in settings.GRANTS
    assert "GRANT SELECT, DELETE ON m09_orchestrator.run_inputs TO oaf_purge" in module.GRANTS
    assert set(steps.PURGED_TABLES) == {*module.PURGED_TABLES, "steps"}
    assert "GRANT SELECT, DELETE ON m09_orchestrator.steps TO oaf_purge" in steps.GRANTS
    web = importlib.import_module(WEB_ACCESS)
    assert set(web.PURGED_TABLES) == {*steps.PURGED_TABLES, "web_access_settings"}
    assert "GRANT SELECT, DELETE ON m09_orchestrator.web_access_settings TO oaf_purge" in web.GRANTS
    body = definitions()["m09_orchestrator.purge_tenant_rows(p_tenant uuid)"].group("body")
    deleted = set(re.findall(r"DELETE FROM m09_orchestrator\.([a-z_]+)", body))
    assert deleted == set(web.PURGED_TABLES)
    claimed = body.index("oaf.tenant_purge_claimed(p_tenant)")
    assert claimed < body.index("DELETE")


def test_the_cap_trigger_is_not_a_definer_and_asks_a46() -> None:
    """0003l's trigger function runs as the writing login: no ``SECURITY`` clause at all, so it is
    not a definer and oaf-api's chain generator reads it (and the guard pins its digest), and its
    body refuses unless A46 says operator."""
    module = importlib.import_module(RUN_SETTINGS)
    whole = compact(module.OPERATOR_ONLY)
    assert "SECURITY" not in whole
    match = definitions()["m09_orchestrator.run_caps_operator_only()"]
    assert match.group("definer") is None
    assert "IF NOT COALESCE(oaf.current_credential_is_operator(), false) THEN" in whole
    assert "USING ERRCODE = '42501'" in whole
    for table in ("run_cap_default", "run_cap_overrides"):
        assert any(
            f"BEFORE INSERT OR UPDATE ON m09_orchestrator.{table} FOR EACH ROW" in compact(t)
            for t in module.TRIGGERS
        ), table
    # No DELETE for the listener: NULL clears an override, and only the purge removes a row.
    assert not any("DELETE" in g and "TO oaf_app" in g for g in module.GRANTS)


def test_queue_depth_answers_counts_only() -> None:
    match = definitions()["oaf.queue_depth()"]
    assert compact(match.group("returns")) == "TABLE (depth bigint, oldest_wait_s double precision)"
    assert match.group("volatility").upper() == "STABLE"


def test_the_deadline_wakeup_is_the_workers_and_locks_the_run_before_the_action() -> None:
    """A15 (0003d): the worker's login only, active tenants only, the run row then the action row,
    each ``SKIP LOCKED``, and the action re-read ``open`` and due under its lock -- the property
    that makes a deadline apply once and never over an answer that committed first."""
    module = importlib.import_module(PENDING)
    whole = compact(definitions()["oaf.enqueue_due_waits()"].group("body"))
    # Steps 1 to 3 are 0003d's and are read here; step 4 (0003e) has its own test below.
    body = whole[: whole.index("-- 4. Child waits")]
    gate = body.index("IF session_user <> 'oaf_worker' THEN")
    select = body.index("FROM m09_orchestrator.pending_actions AS p")
    assert gate < select
    assert "AND l.state = 'active'" in body
    assert f"LIMIT {module.DEADLINE_BATCH}" in body
    run_lock = body.index("FROM m09_orchestrator.runs AS r")
    action_lock = body.index("AND p.status = 'open' AND p.deadline <= now() FOR UPDATE SKIP LOCKED")
    first_write = body.index("UPDATE m09_orchestrator.pending_actions")
    assert run_lock < action_lock < first_write
    assert body.count("FOR UPDATE SKIP LOCKED") == 2
    # A deadline is answered by the deadline, and its approve can never reach a run-created
    # action: the table refuses that combination (below), so A15 needs no second check.
    assert "answered_by_kind = 'deadline'" in body
    assert "NOT (created_by_kind = 'run' AND deadline_outcome = 'approve')" in compact(module.TABLE)
    # A run a claim still holds is never queued here: a deadline on it is only recorded, and a
    # recorded resume is applied only once that claim's lease has run out (review round 1).
    assert "IF v_run_status = 'waiting' AND NOT v_unclaimed THEN" in body
    assert (
        "AND r.status_reason IN ('resume_requested', 'timeout_requested') "
        "AND r.lease_expires_at <= now()"
    ) in body
    # And a waiting run's time limit is enforced, for a run no claim holds.
    assert "AND r.started_at + (r.max_run_time_s * interval '1 second') <= now()" in body


def test_the_child_step_locks_parent_child_wait_and_reads_active_tenants_only() -> None:
    """A15's step 4 (0003e): after the worker gate, active tenants only, the parent run then the
    child run then the wait, each ``SKIP LOCKED`` and re-read under its lock, before any write; a
    parent resumes only when no other wait and no open action holds it."""
    module = importlib.import_module(LEDGER)
    whole = compact(definitions()["oaf.enqueue_due_waits()"].group("body"))
    assert whole.index("IF session_user <> 'oaf_worker' THEN") < whole.index("-- 4. Child waits")
    step = whole[whole.index("-- 4. Child waits") :]
    assert "AND l.state = 'active'" in step
    assert f"LIMIT {module.CHILD_BATCH}" in step
    parent = step.index("WHERE pr.tenant_id = w.tenant_id AND pr.id = w.run_id FOR UPDATE SKIP")
    child = step.index("WHERE cr.tenant_id = w.tenant_id AND cr.id = w.target_id FOR UPDATE SKIP")
    wait = step.index("AND wl.state IN ('open', 'abandoned') FOR UPDATE SKIP LOCKED")
    first_write = step.index("UPDATE m09_orchestrator.waits")
    assert parent < child < wait < first_write
    assert "AND wo.state = 'open' AND wo.id <> w.id" in step
    assert "AND po.status = 'open'" in step
    # A claimed child is asked to stop, never ended under its lease holder's feet.
    assert "IF v_child_status = 'queued' OR (v_child_status = 'waiting' AND v_child_unclaimed)" in (
        step
    )
    assert "SET status_reason = 'cancel_requested'" in step
    # Step 5: a run past its parent's deadline, read on the wall clock, detached or not.
    ceiling = whole[whole.index("-- 5. A run past its parent's deadline") :]
    assert "WHERE r.parent_deadline <= clock_timestamp()" in ceiling
    assert "AND l.state = 'active'" in ceiling


TIMERS = "oaf_orchestrator.migrations.versions.0003s_workflow_timer_waits"


def test_the_timer_step_wakes_due_timers_once_and_moves_only_a_waiting_run() -> None:
    """A15's step 6 (0003s): after the worker gate, active tenants only, due on the wall clock,
    the run then the wait, each ``SKIP LOCKED``, the wait re-read open and due under its lock
    before any write (two callers at once wake it once); a waiting run that was not asked to cancel
    is queued or, under a live claim, marked for its lease holder's park. Steps 1-5 unchanged."""
    module = importlib.import_module(TIMERS)
    earlier = compact(importlib.import_module(LEDGER).ENQUEUE_DUE_WAITS)
    # 0003s's own body: 0003w changes step 4 again (its test is below).
    whole = compact(DEFINITION.search(module.ENQUEUE_DUE_WAITS).group("body"))
    assert whole.index("IF session_user <> 'oaf_worker' THEN") < whole.index("-- 6. Timer waits")
    step = whole[whole.index("-- 6. Timer waits") :]
    before = whole[: whole.index("-- 6. Timer waits")]
    # Steps 1-5 are 0003e's, word for word; only the new record is declared besides.
    assert before.replace("w record; t record;", "w record;") in earlier
    assert "WHERE wt.kind = 'timer' AND wt.state = 'open' AND wt.wake_at <= clock_timestamp()" in (
        step
    )
    assert "AND l.state = 'active'" in step
    assert f"LIMIT {module.TIMER_BATCH}" in step
    run = step.index("WHERE tr.tenant_id = t.tenant_id AND tr.id = t.run_id FOR UPDATE SKIP LOCKED")
    wait = step.index(
        "AND tl.state = 'open' AND tl.wake_at <= clock_timestamp() FOR UPDATE SKIP LOCKED"
    )
    first_write = step.index("UPDATE m09_orchestrator.waits")
    assert run < wait < first_write
    assert "SET state = 'resolved', outcome = 'succeeded', resolved_at = now()" in step
    assert (
        "IF v_parent_status = 'waiting' AND v_parent_reason IS DISTINCT FROM 'cancel_requested'"
    ) in step
    assert "SET status_reason = 'resume_requested'" in step
    # No event: the contract has no timer type; the claim's ``run.run.resumed`` says it.
    assert "run_events" not in step


def test_the_cancel_marker_is_one_value() -> None:
    """``pending/store.py`` keeps its own copy so it imports nothing of the run service's."""
    from oaf_orchestrator.pending.store import CANCEL_REQUESTED as in_store
    from oaf_orchestrator.runs.service import CANCEL_REQUESTED as in_runs

    assert in_store == in_runs


READER = "oaf_orchestrator.migrations.versions.0003i_run_events_reader"
RUN_ID_READER = "oaf_orchestrator.migrations.versions.0003u_run_events_run_id"


def test_the_run_event_reader_is_the_workers_and_hands_over_ids_only() -> None:
    """A76 (0003i, replaced by 0003u): the worker gate before any read, whole finished
    transactions, and of each event its transaction, id, type, the workflow id of a failed
    workflow run, and for a lifecycle event its run id and the run's kind -- never the payload,
    which the body does not name at all."""
    match = definitions()["m09_orchestrator.read_run_events(p_after bigint, p_limit integer)"]
    module = importlib.import_module(RUN_ID_READER)
    assert match.group(0) in module.READ_RUN_EVENTS, "the last A76 is not 0003u's"
    assert compact(match.group("returns")) == (
        "TABLE (xact bigint, event_id uuid, event_type text, subject_id text, run_id uuid, "
        "run_kind text)"
    )
    # A lifecycle event names its run and the run's kind, from the same tenant's row; every
    # other event names neither.
    body_text = compact(match.group("body"))
    assert "CASE WHEN e.type LIKE 'run.run.%' THEN e.run_id END" in body_text
    assert "CASE WHEN e.type LIKE 'run.run.%' THEN r.definition_kind END" in body_text
    assert "ON r.tenant_id = e.tenant_id AND r.id = e.run_id" in body_text
    assert match.group("volatility").upper() == "STABLE"
    body = compact(match.group("body"))
    gate = body.index("IF session_user <> 'oaf_worker' THEN")
    assert gate < body.index("FROM m09_orchestrator.run_events")
    assert "payload" not in body and "actor" not in body
    assert "e.xact < horizon" in body and "e.xact <= last_xact" in body
    assert (
        "CASE WHEN e.type = 'run.run.failed' AND r.definition_kind = 'workflow' "
        "AND r.definition_id ~ '^wf_[0-9a-f]{32}$' THEN r.definition_id END"
    ) in body


def test_the_event_job_takes_its_tenant_from_the_event_row() -> None:
    """A77 (0003i): the worker gate, then the tenant read from M9's own row and handed to A92;
    an id two tenants share is refused, never resolved to either."""
    body = compact(
        definitions()["m09_orchestrator.enqueue_event_job(p_event uuid, p_consumer text)"].group(
            "body"
        )
    )
    gate = body.index("IF session_user <> 'oaf_worker' THEN")
    read = body.index("FROM m09_orchestrator.run_events e WHERE e.id = p_event")
    assert gate < read < body.index("oaf.enqueue_event_job_row(event_tenant, p_consumer, p_event)")
    assert "INTO STRICT event_tenant" in body
    assert "WHEN too_many_rows THEN" in body


def test_the_reader_and_the_event_job_are_granted_to_the_worker_alone() -> None:
    module = importlib.import_module(READER)
    grants = [g for g in module.GRANTS if g.startswith("GRANT EXECUTE")]
    assert grants == [
        f"GRANT EXECUTE ON FUNCTION {module.READ_SIG} TO oaf_worker",
        f"GRANT EXECUTE ON FUNCTION {module.ENQUEUE_SIG} TO oaf_worker",
    ]
    # The reader bypasses the wall, so its reads are columns: the event store without its payload.
    assert (
        "REVOKE SELECT ON m09_orchestrator.run_events FROM m09_orchestrator_run_events_reader"
        in (module.GRANTS)
    )
    assert (
        "GRANT SELECT (tenant_id, run_id, seq, id, type, xact) ON m09_orchestrator.run_events "
        "TO m09_orchestrator_run_events_reader"
    ) in module.GRANTS
    assert (
        "GRANT SELECT (tenant_id, id, definition_kind, definition_id) ON m09_orchestrator.runs "
        "TO m09_orchestrator_run_events_reader"
    ) in module.GRANTS


def test_the_replaced_reader_keeps_its_owner_and_its_one_grantee() -> None:
    """0003u drops A76 and creates it again (a result cannot change in place), as its owner under
    the momentary grant, so the owner is unchanged; the grants the drop took with it are given
    back exactly, and no column grant is widened."""
    module = importlib.import_module(RUN_ID_READER)
    reader = "m09_orchestrator_run_events_reader"
    sig = "m09_orchestrator.read_run_events(bigint, integer)"
    assert module.READ_SIG == sig
    assert list(module.STATEMENTS) == [
        f"GRANT {reader} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
        f"GRANT CREATE ON SCHEMA m09_orchestrator TO {reader}",
        f"SET ROLE {reader}",
        f"DROP FUNCTION {sig}",
        module.READ_RUN_EVENTS,
        f"REVOKE EXECUTE ON FUNCTION {sig} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {sig} TO oaf_worker",
        "RESET ROLE",
        f"REVOKE CREATE ON SCHEMA m09_orchestrator FROM {reader}",
        f"REVOKE {reader} FROM oaf_owner",
    ]


REAPER = "oaf_orchestrator.migrations.versions.0003j_reaper_on_worker"


def test_the_reaper_is_the_workers_and_sweeps_one_at_a_time() -> None:
    """A21 (0003j, oaf-orchestrator#54): the worker gate, then the advisory lock, both before the
    first read of ``runs``; the lock's key is the one the module names."""
    module = importlib.import_module(REAPER)
    match = definitions()["oaf.claim_expired_runs()"]
    assert any(match.group(0) in text for text in module.OWNERS), "A21 is not 0003j's"
    assert re.match(r"\s*CREATE\s+OR\s+REPLACE\s+FUNCTION", match.group(0))
    body = match.group("body")
    gate = body.index("IF session_user <> 'oaf_worker' THEN")
    lock = body.index(f"IF NOT pg_try_advisory_xact_lock({module.REAP_LOCK_CLASS}, 21) THEN")
    assert gate < lock < body.index("FROM m09_orchestrator.runs")
    assert "'oaf_maint'" not in body
    # The wall clock, never the transaction's start, and once more under the row lock.
    assert "now()" not in body.split("LOOP", 1)[0]
    assert body.count("lease_expires_at <= clock_timestamp()") == 2
    loop = body.index("FOR UPDATE SKIP LOCKED")
    assert (
        loop < body.index("lease_expires_at <= clock_timestamp()", loop) < body.index("UPDATE m09")
    )
    assert module.REAP_LOCK_CLASS == int.from_bytes(b"oaf9", "big")
    assert f"GRANT EXECUTE ON FUNCTION {module.SIGNATURE} TO oaf_worker" in module.OWNERS


BINDING = "oaf_orchestrator.migrations.versions.0003t_pending_action_binding"


def test_the_pending_action_binding_answers_five_facts_and_reads_one_table() -> None:
    """0003t (#93): one row for the action or none, the row's own status word, the deadline read
    as ``live``, and the creating person from both columns M9's own answer path compares. 0003x
    (oaf-kernel#231) adds the run the action holds. It takes no tenant argument and names no table
    but ``pending_actions``."""
    match = definitions()["oaf.pending_action_binding(p_action uuid)"]
    assert compact(match.group("returns")) == (
        "TABLE (tenant_id uuid, status text, live boolean, created_by_subject uuid, run_id uuid)"
    )
    assert match.group("volatility").upper() == "STABLE"
    assert match.group("args").strip() == "p_action uuid", "a tenant argument would be the caller's"
    body = compact(match.group("body"))
    # One table, and no mapping of the status word: ``open`` reaches M1 as ``open``.
    assert body.count("m09_orchestrator.") == body.count("m09_orchestrator.pending_actions") == 2
    assert "'pending'" not in body and "'submitted'" not in body
    assert "CASE WHEN p.status" not in body
    assert "SELECT p.tenant_id, p.status, (p.deadline IS NULL OR p.deadline > now())," in body
    # The creating person from either column: created_by_user (0003k), else the subject when it
    # names a user. M9's answer path compares both, so a link minted on one would be declined.
    assert (
        "COALESCE( p.created_by_user, CASE WHEN p.created_by_subject ~ '^usr_[0-9a-f]{32}$' "
        "THEN CAST(substring(p.created_by_subject FROM 5) AS uuid) END)"
    ) in body
    # The run is the row's own ``run_id`` (the run the action holds), never the creating run.
    assert "THEN CAST(substring(p.created_by_subject FROM 5) AS uuid) END), p.run_id FROM" in body
    assert "created_by_run" not in body
    # An id two tenants share is refused rather than resolved to either (A77's rule), and the
    # count is read before any row is returned.
    assert body.index("IF v_rows > 1 THEN") < body.index("RETURN QUERY")
    assert "RAISE EXCEPTION 'pending_action_binding: that pending action id is not unique'" in body
    # The grant is the gate: a session_user check would refuse every real caller, because a mint
    # runs under the API's own login and EXECUTE is checked against current_user.
    assert "session_user" not in body


def test_the_pending_action_binding_is_granted_to_the_minting_owner_alone() -> None:
    module = importlib.import_module(BINDING)
    assert module.SIGNATURE == "oaf.pending_action_binding(uuid)"
    assert module.MINTING == "oaf_minting"
    executes = [s for s in module.OWNED if "EXECUTE" in s]
    assert executes == [
        f"REVOKE EXECUTE ON FUNCTION {module.SIGNATURE} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {module.SIGNATURE} TO oaf_minting",
    ]
    # Owned by this schema's definer owner, which already holds SELECT on the table (0003d): the
    # revision adds no table grant at all.
    assert f"SET ROLE {module.DEFINER}" in module.OWNED
    assert not [s for s in module.OWNED if s.startswith("GRANT SELECT")]
    # The lookup is by the action id alone, which the primary key (tenant_id, id) cannot serve;
    # the index is created by the migrating owner, not inside the SET ROLE block.
    assert module.INDEX == (
        "CREATE INDEX pending_actions_id ON m09_orchestrator.pending_actions (id)"
    )
    assert module.INDEX not in module.OWNED
    # The momentary CREATE on schema oaf, given and given back (oaf-api#21).
    given = module.OWNED.index(f"GRANT CREATE ON SCHEMA oaf TO {module.DEFINER}")
    assert given < module.OWNED.index(f"REVOKE CREATE ON SCHEMA oaf FROM {module.DEFINER}")


BINDING_RUN = "oaf_orchestrator.migrations.versions.0003x_pending_action_run_id"


def test_the_binding_is_dropped_and_created_again_with_its_grant_given_back() -> None:
    """0003x: a changed result needs a drop, which takes EXECUTE with it; the grant is given back
    to ``oaf_minting`` alone, by the same owner, inside the momentary hand-over."""
    module = importlib.import_module(BINDING_RUN)
    owned = module.OWNED
    assert module.SIGNATURE == "oaf.pending_action_binding(uuid)"
    assert owned.index(f"SET ROLE {module.DEFINER}") < owned.index(
        f"DROP FUNCTION {module.SIGNATURE}"
    )
    assert owned.index(f"DROP FUNCTION {module.SIGNATURE}") < owned.index(module.BINDING)
    assert [s for s in owned if "EXECUTE" in s] == [
        f"REVOKE EXECUTE ON FUNCTION {module.SIGNATURE} FROM PUBLIC",
        f"GRANT EXECUTE ON FUNCTION {module.SIGNATURE} TO oaf_minting",
    ]
    assert owned.index(module.BINDING) < owned.index("RESET ROLE")
    assert not [s for s in owned if s.startswith("GRANT SELECT")]


CHILDREN_EVENTS = "oaf_orchestrator.migrations.versions.0003w_workflow_children_events"


def test_a_workflow_child_wait_resumes_its_parent_whatever_else_is_open() -> None:
    """A15 at 0003w: 0003s's body with one change, in step 4's resume condition. A child wait a
    workflow frontier wrote (``step_key``) resumes a waiting parent at once; an agent's child wait
    still waits until no other wait and no open action holds its parent."""
    timers = compact(importlib.import_module(TIMERS).ENQUEUE_DUE_WAITS)
    latest = compact(importlib.import_module(CHILDREN_EVENTS).ENQUEUE_DUE_WAITS)
    assert "SELECT wl.state, wl.step_key INTO v_wait_state, v_step_key" in latest
    assert "AND (v_step_key IS NOT NULL OR (NOT EXISTS (" in latest
    assert "AND wo.state = 'open' AND wo.id <> w.id" in latest
    # Everything from step 5 on is 0003s's, word for word.
    tail = latest[latest.index("-- 5. A run past its parent's deadline") :]
    assert tail == timers[timers.index("-- 5. A run past its parent's deadline") :]
    head = latest[: latest.index("-- 4. Child waits")]
    assert head.replace(" v_step_key text;", "") == timers[: timers.index("-- 4. Child waits")]


#: 0004f's changes to A15, each exactly once: (0003w's text, 0004f's text).
WEB_ACCESS_A15_CHANGES = (
    ("v_kind text;", "v_kind text; v_host text;"),
    (
        "SELECT p.deadline_outcome, p.kind INTO v_outcome, v_kind",
        "SELECT p.deadline_outcome, p.kind, p.host INTO v_outcome, v_kind, v_host",
    ),
    (
        "IF v_run_status = 'waiting' AND NOT v_unclaimed THEN",
        "IF v_kind = 'host_access' THEN -- A site card (0004f) never moves its run, whatever the"
        " run waits for: its host is -- recorded as denied, once, at most 64, and the run is left"
        " exactly as it is. UPDATE m09_orchestrator.runs AS u SET denied_hosts = u.denied_hosts"
        " || ARRAY[v_host] WHERE u.tenant_id = a.tenant_id AND u.id = a.run_id AND NOT (v_host ="
        " ANY(u.denied_hosts)) AND cardinality(u.denied_hosts) < 64; ELSIF v_run_status ="
        " 'waiting' AND NOT v_unclaimed THEN",
    ),
    (
        "AND po.status = 'open'))) THEN",
        "AND po.status = 'open' AND po.host IS NULL))) THEN",
    ),
)


def test_a_site_cards_deadline_records_its_host_and_never_moves_its_run() -> None:
    """A15 at 0004f: 0003w's body with exactly these changes and nothing else. A ``host_access``
    card past its deadline takes the first branch, which writes ``denied_hosts`` and no run
    status, so a run waiting on something else stays waiting; and an open card never keeps a
    parent from resuming when its child ends."""
    children = compact(importlib.import_module(CHILDREN_EVENTS).ENQUEUE_DUE_WAITS)
    latest = compact(importlib.import_module(WEB_ACCESS).ENQUEUE_DUE_WAITS)
    assert compact(definitions()["oaf.enqueue_due_waits()"].group("body")) in latest
    expected = children
    for before, after in WEB_ACCESS_A15_CHANGES:
        assert expected.count(before) == 1, before
        expected = expected.replace(before, after)
    assert latest == expected
    branch = latest[latest.index("IF v_kind = 'host_access' THEN") :]
    branch = branch[: branch.index("ELSIF")]
    assert "status" not in branch.replace("v_run_status", "")


def test_a_site_card_never_holds_its_run_and_is_one_per_host() -> None:
    """0003v's one-open-action index keeps its predicate and leaves host cards out; host cards
    have their own unique index on (tenant, run, host)."""
    module = importlib.import_module(WEB_ACCESS)
    cards = [compact(s) for s in module.CARDS]
    assert (
        "CREATE UNIQUE INDEX pending_actions_one_open_per_run ON m09_orchestrator.pending_actions"
        " (tenant_id, run_id) WHERE status = 'open' AND run_id IS NOT NULL AND ask_key IS NULL"
        " AND host IS NULL"
    ) in cards
    assert (
        "CREATE UNIQUE INDEX pending_actions_hosts ON m09_orchestrator.pending_actions"
        " (tenant_id, run_id, host) WHERE host IS NOT NULL"
    ) in cards


WEB_ACCESS_BACKFILL = "oaf_orchestrator.migrations.versions.0004g_web_access_backfill"


def test_the_web_access_backfill_reads_every_tenant_table_of_this_schema() -> None:
    """0004g's "workspaces M9 already knows" is every tenant table the purge empties at 0004f (its
    completeness is read from the catalogue by ``tests/db/test_lifecycle.py``), less the target
    and the kernel's ``oaf_internal_idempotency``. A table left out would leave a workspace known
    only from it on ``ask`` after the deploy."""
    module = importlib.import_module(WEB_ACCESS_BACKFILL)
    web = importlib.import_module(WEB_ACCESS)
    assert len(set(module.SOURCE_TABLES)) == len(module.SOURCE_TABLES)
    assert {*module.SOURCE_TABLES, module.TARGET, "oaf_internal_idempotency"} == set(
        web.PURGED_TABLES
    )
    backfill = compact(module.BACKFILL)
    assert f"'{module.EXISTING_MODE}'" in backfill and module.EXISTING_MODE == "listed_only"
    assert backfill.endswith("ON CONFLICT (tenant_id) DO NOTHING")
    read = re.findall(r"SELECT tenant_id FROM m09_orchestrator\.([a-z_]+)\b", backfill)
    assert sorted(read) == sorted(module.SOURCE_TABLES)


def test_a_browsing_run_in_a_workspace_with_no_row_freezes_ask() -> None:
    """OpenAgenticFramework#176: the start's insert reads the workspace's row, and ``ask`` when it
    has none; a kind that never browses still stores ``NULL``."""
    web_access = importlib.import_module("oaf_orchestrator.web_access")
    sql = compact(web_access.mode_at_start("kind"))
    assert web_access.NO_ROW_MODE == "ask"
    assert sql.startswith("CASE WHEN :kind IN ('agent', 'workflow') THEN COALESCE((SELECT w.mode")
    assert sql.endswith("), 'ask') END")
    assert "ELSE" not in sql
