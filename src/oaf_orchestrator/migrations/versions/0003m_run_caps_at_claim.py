# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run cap applied at the claim, and ``retain_until`` written at the run end (#67).

0003l (oaf-orchestrator#60) stored the operator's caps and each tenant's retention, and nothing read
them: a saved cap changed nothing, and ``retain_until`` was written only when retention changed.

* **``oaf.claim_run()`` (A12) admits a tenant's run only while that tenant is under its cap**
  (contract M9 section 1 ``run_cap_overrides`` "read by ``oaf.claim_run()``", design 6.9). The cap
  is the tenant's ``run_cap_overrides`` row when it holds one with a cap, else the installation's
  ``run_cap_default``. A run **goes** while it holds a claim: ``starting`` or ``running``. The scan
  passes over every tenant at its cap, so a busy tenant's queue does not delay another's; its own
  runs wait in the queue and the next claim after one of them ends takes the oldest.
* **Two workers cannot admit past the cap together.** Each claim takes a transaction-scoped
  advisory lock on the tenant, ``pg_try_advisory_xact_lock(CAP_LOCK_CLASS, hashtext(tenant))``,
  once it holds the candidate run's row lock, and **counts the tenant's going runs again under
  both locks**. The lock is held until the claim commits, so the next claim of that tenant counts
  after the first one is visible. A claim that finds the tenant's lock held passes over the tenant
  rather than waiting for it, as ``SKIP LOCKED`` passes over a row: it never blocks, and the claim
  that holds the lock is admitting that tenant's run now. The cap (override and default) is read
  again under the lock as well. The recount relies on READ COMMITTED, where each statement takes
  a fresh snapshot; the claim refuses to run at any other isolation level rather than count on a
  snapshot older than a claim committed meanwhile. The run's status is re-read under the
  row lock too, and its generation and attempt are read only then.
* **``retain_until`` is written by the database at every run end**: a ``BEFORE INSERT OR UPDATE``
  row trigger on ``runs``, ``m09_orchestrator.runs_retain_until()``, sets it to ``ended_at`` plus
  the tenant's retention (``run_settings``, or the contract's default of 30 days) on the write that
  gives the run its ``ended_at``. Every terminal write -- the worker's, the cancel, the reaper, the
  deadline and child sweeps, the lifecycle consumer -- stamps ``ended_at`` on the database's clock,
  so ``retain_until`` is measured from that, and no path can end a run and leave it unset. A later
  change of retention moves it, as 0003l's ``updateRunSettings`` already does; the trigger leaves a
  run that had already ended alone.

**Rulings this revision states**, each repeated in the pull request:

1. **The trigger is not a definer.** It runs as the login or definer that ends the run and reads
   ``run_settings`` behind its wall, in that writer's tenant scope: the worker as the run's own
   credential, the listener as the caller's, the definers as their owner (which bypasses the wall,
   and reads the run's tenant by key). So ``oaf_worker`` gains ``SELECT`` on ``run_settings``, and
   the definer owner gains ``SELECT`` on ``run_settings`` and on both cap tables. Written without a
   ``SECURITY`` clause in the form oaf-api's chain generator reads, as 0003l's cap trigger is, so
   the guard pins its body and the trigger that calls it. One writer the wall hides the row from:
   a ``delegation`` credential (0003l's settings wall refuses one, the run tables' wall admits
   one). No delegation is issued before P5-10, which decides what delegations may do to a run;
   until then a run end in that scope would read the default, and that ticket owes the answer.
2. **"Going" is ``starting`` and ``running``.** A ``waiting`` run has given up its claim and its
   box, and a resumed run is queued again and admitted by the claim like any other.
3. **The order within the cap stays oldest first.** Contract M9 asks for round-robin across
   tenants within each tenant's cap. Passing over tenants at their cap is what keeps one tenant from
   delaying another; a strict rotation among tenants under their caps is a change of order of its
   own, not this one's.
4. **The lock key's first half is "oafc"** as a signed 32-bit integer (M9's cap; 0003j's reaper is
   "oaf9"), and its second is ``hashtext`` of the tenant id. Two tenants that share a hash share
   the lock: the cost is a claim that passes over one of them until the other's claim commits.
5. **A missing ``run_cap_default`` row fails the claim** rather than admitting without a cap. 0003l
   seeds it, and ``oaf_app`` holds no ``DELETE`` on it.

A12 is replaced as its owner, under ``SET ROLE`` for the length of the change, which keeps owner and
grants (0003b, 0003j). The revision is ``0003m``, not ``0004``, for the reason 0003c gives.
"""

from alembic import op

revision = "0003m_run_caps_at_claim"
down_revision = "0003l_run_settings_and_caps"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"

#: ``"oafc"`` as a signed 32-bit integer: the first half of the per-tenant cap lock's key. Written
#: into the body as a literal, because a definition must be whole in one string;
#: ``test_migration_text`` ties the two together.
CAP_LOCK_CLASS = 1868654179

#: Contract M9 *Phase 2 values*: retention defaults to 30 days. Written into the trigger body as a
#: literal; ``test_migration_text`` ties it to 0003l's range.
RETENTION_DEFAULT_DAYS = 30

# A12. As 0003b, except the scan passes over tenants at their cap, and the claim takes the tenant's
# lock and counts again before it leases the run.
CLAIM_RUN = """
CREATE OR REPLACE FUNCTION oaf.claim_run()
RETURNS TABLE (
    run_id uuid,
    tenant_id uuid,
    fencing bigint,
    attempt integer,
    lease_expires_at timestamptz,
    run_token text,
    run_token_hash text
)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $claim_run$
DECLARE
  v_run uuid;
  v_tenant uuid;
  v_status text;
  v_fencing bigint;
  v_attempt integer;
  v_started timestamptz;
  v_expires timestamptz;
  v_token text;
  v_seq bigint;
  v_default integer;
  v_cap integer;
  v_going bigint;
  v_passed uuid[] := '{}';
BEGIN
  -- The one grantee is the run worker's login. Checked as well as granted, because a definer that
  -- leases a run and mints a credential is not an operation to leave to a grant alone.
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.claim_run: only the run worker may claim a run';
  END IF;
  -- The recount under the tenant's lock is correct only if each statement takes a fresh snapshot,
  -- which is READ COMMITTED. At a snapshot-per-transaction level it would count on a snapshot
  -- older than a claim committed in the meantime and could admit past the cap, so it refuses.
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'oaf.claim_run: a claim runs at READ COMMITTED only';
  END IF;

  -- The installation's cap. 0003l seeds the row and nobody may delete it; a claim without it
  -- would admit without a cap, so it fails instead.
  SELECT d.cap INTO v_default FROM m09_orchestrator.run_cap_default AS d WHERE d.id;
  IF v_default IS NULL THEN
    RAISE EXCEPTION 'oaf.claim_run: the installation run cap is missing';
  END IF;

  LOOP
    -- Oldest queued first among the tenants under their cap, and a row another worker is already
    -- claiming is skipped rather than waited for, so two workers never contend for one run
    -- (ADR 0013). A tenant this claim has passed over is not looked at again.
    SELECT r.id, r.tenant_id
      INTO v_run, v_tenant
      FROM m09_orchestrator.runs AS r
     WHERE r.status = 'queued'
       AND r.tenant_id <> ALL (v_passed)
       AND (SELECT count(*)
              FROM m09_orchestrator.runs AS g
             WHERE g.tenant_id = r.tenant_id AND g.status IN ('starting', 'running'))
           < COALESCE((SELECT o.cap
                         FROM m09_orchestrator.run_cap_overrides AS o
                        WHERE o.tenant_id = r.tenant_id), v_default)
     ORDER BY r.queued_at, r.id
     LIMIT 1
       FOR UPDATE OF r SKIP LOCKED;
    IF v_run IS NULL THEN
      RETURN;
    END IF;

    -- The tenant's admission lock, held until this claim commits. Held by another claim, the
    -- tenant is passed over: that claim is admitting one of its runs now and counts after it.
    IF pg_try_advisory_xact_lock(1868654179, hashtext(v_tenant::text)) THEN
      -- Checked again under the row lock and the tenant's lock. The scan counted on its own
      -- snapshot; a claim of this tenant that committed since is counted now, and Postgres
      -- re-evaluates a locked row's predicate only when the row itself changed.
      SELECT r.status, r.fencing + 1, r.attempt + 1, COALESCE(r.started_at, now())
        INTO v_status, v_fencing, v_attempt, v_started
        FROM m09_orchestrator.runs AS r
       WHERE r.tenant_id = v_tenant AND r.id = v_run;
      -- The cap is read again too, the override and the default: an operator's change that
      -- committed since the scan is the one this admission answers to.
      SELECT COALESCE((SELECT o.cap
                         FROM m09_orchestrator.run_cap_overrides AS o
                        WHERE o.tenant_id = v_tenant),
                      (SELECT d.cap FROM m09_orchestrator.run_cap_default AS d WHERE d.id))
        INTO v_cap;
      IF v_cap IS NULL THEN
        RAISE EXCEPTION 'oaf.claim_run: the installation run cap is missing';
      END IF;
      SELECT count(*) INTO v_going
        FROM m09_orchestrator.runs AS g
       WHERE g.tenant_id = v_tenant AND g.status IN ('starting', 'running');
      EXIT WHEN v_status = 'queued' AND v_going < v_cap;
    END IF;
    v_passed := v_passed || v_tenant;
    v_run := NULL;
  END LOOP;

  -- The wall clock, not the transaction's start: a claim made late in a long transaction still
  -- gets a full lease, and its credential is never handed an expiry already in the past.
  v_expires := clock_timestamp() + (30 * interval '1 second');

  UPDATE m09_orchestrator.runs AS r
     SET status = 'starting',
         attempt = v_attempt,
         fencing = v_fencing,
         lease_owner = COALESCE(
             NULLIF(current_setting('application_name', true), ''),
             'pid:' || pg_backend_pid()::text),
         lease_expires_at = v_expires,
         started_at = v_started
   WHERE r.tenant_id = v_tenant AND r.id = v_run;

  -- The claim's event, in the claim's transaction (ADR 0013 gate (a)); see 0002.
  SELECT s.seq + 1 INTO v_seq
    FROM m09_orchestrator.run_seq AS s
   WHERE s.tenant_id = v_tenant AND s.run_id = v_run
     FOR UPDATE;
  IF v_seq IS NULL THEN
    RAISE EXCEPTION 'oaf.claim_run: run % has no event counter', v_run;
  END IF;
  UPDATE m09_orchestrator.run_seq AS s
     SET seq = v_seq
   WHERE s.tenant_id = v_tenant AND s.run_id = v_run;
  INSERT INTO m09_orchestrator.run_events
       (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
  SELECT v_tenant, v_run, v_seq, e.epoch, gen_random_uuid(), 'run.run.starting', now(),
         'system', 'oaf.claim_run',
         jsonb_build_object('attempt', v_attempt, 'fencing', v_fencing)
    FROM m09_orchestrator.event_epoch AS e;

  -- The lease and the credential commit together or not at all (R7), and expire together: the
  -- credential is minted to the lease's expiry and A74 carries it forward with every renewal.
  -- A13 revokes whatever an earlier claim of this run left live before it mints.
  v_token := oaf.mint_run_credential(v_run, v_expires);

  RETURN QUERY
  SELECT v_run, v_tenant, v_fencing, v_attempt, v_expires, v_token,
         encode(sha256(convert_to(v_token, 'UTF8')), 'hex');
END
$claim_run$
"""

# Not a definer: it runs as whoever ends the run (see ruling 1). Written without a SECURITY clause,
# in the form oaf-api's chain generator reads, so the guard pins its body and its trigger.
RETAIN_UNTIL = """
CREATE FUNCTION m09_orchestrator.runs_retain_until()
RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $runs_retain_until$
BEGIN
  -- The write that ends the run, and only that one: a run that had already ended keeps the value
  -- it has, which a change of retention moves.
  IF NEW.ended_at IS NOT NULL AND (TG_OP = 'INSERT' OR OLD.ended_at IS NULL) THEN
    NEW.retain_until := NEW.ended_at + make_interval(days => COALESCE(
        (SELECT s.retention_days
           FROM m09_orchestrator.run_settings AS s
          WHERE s.tenant_id = NEW.tenant_id), 30));
  END IF;
  RETURN NEW;
END
$runs_retain_until$
"""

TRIGGERS: tuple[str, ...] = (
    RETAIN_UNTIL,
    f"REVOKE ALL ON FUNCTION {SCHEMA}.runs_retain_until() FROM PUBLIC",
    f"CREATE TRIGGER runs_retain_until BEFORE INSERT OR UPDATE ON {SCHEMA}.runs "
    f"FOR EACH ROW EXECUTE FUNCTION {SCHEMA}.runs_retain_until()",
)

GRANTS: tuple[str, ...] = (
    # Ruling 1: the worker ends a run as the run's own credential, behind the wall.
    f"GRANT SELECT ON {SCHEMA}.run_settings TO oaf_worker",
    # A12 reads both caps; every definer that ends a run reads the tenant's retention.
    f"GRANT SELECT ON {SCHEMA}.run_cap_default, {SCHEMA}.run_cap_overrides, "
    f"{SCHEMA}.run_settings TO {DEFINER}",
)

# Replaced as its owner, which ``CREATE OR REPLACE`` requires; owner and grants are kept.
OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    CLAIM_RUN,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)

DEFINERS = (CLAIM_RUN,)


def upgrade() -> None:
    for statement in (*TRIGGERS, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
