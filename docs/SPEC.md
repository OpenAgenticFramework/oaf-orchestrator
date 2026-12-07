# oaf-orchestrator — specification slice

> Section numbers below ("6.10", "8.2") refer to the platform design. The design is
> summarised in the [architecture documents](https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/README.md):
> one contract per module, plus the ADRs that decided each shape.


This is the part of the OpenAgenticFramework design that `oaf-orchestrator` builds. It summarises; the
authority is the contract [M9][m09], the design ([6.6][d66], [6.7][d67], [6.8][d68], [6.10][d610]) and
the ADRs and rulings named below. When this file and those disagree, they win; say so on the issue.

[m09]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/contracts/M09-orchestrator.md
[m10]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/contracts/M10-runner.md
[m11]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/contracts/M11-triggers.md
[d66]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/README.md
[d67]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/README.md
[d68]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/README.md
[d610]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/README.md
[adr13]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/adr/0013-durable-execution.md
[adr15]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/adr/0015-queue-and-event-transport.md
[rulings]: https://github.com/OpenAgenticFramework/OpenAgenticFramework/blob/main/docs/architecture/rulings.md

## 1. Purpose and scope

**Owns (module M9, platform side):**

- **The run engine** (ADR 0013): a run is a row with a program counter, claimed with `FOR UPDATE SKIP
  LOCKED`, leased with a heartbeat and a fencing generation; the claim mints the run credential (R7).
- **The run lifecycle**: `queued → starting → running ⇄ waiting → succeeded | failed | cancelled |
  timed_out`; time limits; lost boxes; child runs (awaited and detached); long-lived runs; the
  per-tenant fairness cap; retention; summary-only runs; the tenancy consumer.
- **Run events** (ADR 0015): `run_events` and `run_seq`, the per-process coalescer, the `LISTEN` hub,
  the backstop poll, the SSE stream with epochs.
- **The operation ledger**: effects at most once; reconcile or wait for a person; **the one approval
  gate**.
- **Pending actions**: tool approvals, workflow approvals, forms, assistant changes, unknown outcomes;
  deadlines; who may answer.
- **The diagnostic task** (phase 2): a built-in run kind that proves the engine on demand.
- **Triggered starts and webhook responses** for M11.
- **The workflow interpreter** (phase 4): next step, items between nodes, mappings, branches, merge,
  loops, retries, waits, error edges, human nodes, respond-to-webhook.
- Remote placement and one trace across machines (phase 6); the git binding (phase 6).

**Does not own (and must not do):**

- Boxes, networks, the broker, the sweeper: **M10** (`oaf-runner`). M9 calls `start_box`/`stop_box`.
- The step executor and code runner inside a workflow box: M9's, but in **`oaf-box`**. Engines:
  **M7** (`oaf-engines`). M9 never runs code-node source.
- Credentials: **M1** issues and stores them (`oaf.claim_run()` mints through M1's minting contract).
- Triggers, webhooks, schedules, watchers: **M11** (`oaf-triggers`); M9 only starts the run and
  produces the response.
- Agent and workflow definitions, publish checks (one respond node per path, no summary-only samples):
  **M6**, **M8** (`oaf-api`). Bundle signatures: **M14**.
- Outbound webhook delivery of run events: **M12**. Alerts and pending-action notifications: **M13**.
  Usage records: **M4** (written by M10's broker).
- The runs screen, run view and pending-action screens: **`oaf-ui`** (P2-8, P4-7), over this API.

## 2. Modules and design sections

| Piece | Design | Contract ([M9][m09]) | ADRs and rulings |
|---|---|---|---|
| Runs, claims, leases, run end | 6.10 run lifecycle | section 2 *Runs*, *Run credentials, claims, waiting and run end* | 0013, 0014; R7, T5 |
| Events and SSE | 6.10 events | section 2 *Events*, section 3 *The SSE stream*, section 4 | 0015 |
| Operation ledger and approval gate | 6.5, 6.10 | section 2 *Operation ledger* | 0013 gate (g), 0002 rule 8; T4 |
| Pending actions | 6.7, 6.8 | section 2 *Pending actions* | R12, R14, R16, R25, R26 |
| Triggered starts | 6.9 | section 2 *Triggered starts (called by M11)* | R6, R31; fix rounds 3–5 |
| Children and long-lived runs | 6.6 | section 2 *Runs* | — |
| Fairness, retention, settings | 6.9, 6.10 | section 2 *Settings*, section 1 | R9 |
| Workflow interpreter and step work | 6.8 | section 2 *Step work*, section 9 | 0003, 0004 |

## 3. Diagrams

### Where it sits

```mermaid
flowchart LR
  UI[oaf-ui] -- /v1/runs, /v1/pending-actions, SSE --> GW[oaf-api gateway M12]
  GW -- routed (R11) --> ORCH[oaf-orchestrator<br/>M9 :8003 / :9000]
  BOX[box: engine or step executor] -- /v1/runs/... via API relay, run token --> GW
  TRIG[oaf-triggers M11] -- start_triggered_run, get_triggered_run, await_trigger_response --> ORCH
  ORCH -- start_box, stop_box, attach_box --> RUN[oaf-runner M10]
  RUN -- report_box_state, claim_is_current --> ORCH
  ORCH -- authorize, record_run_scope, revoke, frozen definitions, audit, files --> API[oaf-api<br/>M1 M3 M4 M5 M6 M8 M13 M14 M18]
  ORCH --> PG[(Postgres<br/>m09_orchestrator, oaf.jobs)]
  WORKER[oaf-orchestrator-worker] --> PG
```

### Claim, run and end

```mermaid
sequenceDiagram
  participant C as caller (API, M11, parent run)
  participant O as orchestrator
  participant DB as Postgres
  participant W as worker
  participant R as oaf-runner
  C->>O: startRun (Idempotency-Key)
  O->>DB: insert run (queued) + run.run.queued, record_run_scope, enqueue job
  W->>DB: oaf.claim_run() — lease 30 s, fencing+1, mint run credential, revoke previous claim's
  W->>DB: run.run.starting {attempt, fencing}
  W->>R: start_box(run credential, BoxSpec)
  W->>DB: running + run.run.started {box_id}
  loop every 10 s
    W->>DB: oaf.renew_run_lease(run, fencing) (lease and credential expiry)
  end
  Note over W,R: box appends events, uses the ledger, all with fencing
  W->>DB: terminal state + its event (one transaction)
  W->>R: stop_box (with the claim's credential, broker drains ≤ 10 s)
  W->>DB: revoke broker tokens, minted credentials, run credential
```

### Ledger decision (`begin_operation`)

```mermaid
flowchart TD
  B[begin_operation run, step, item, fencing] --> F{fencing current?}
  F -- no --> RS[refused_stale]
  F -- yes --> E{ledger entry for key?}
  E -- none --> G{write_act and approval_required?}
  G -- yes --> AA[await_approval: create tool_approval, run waits]
  G -- no --> P[intended, proceed]
  E -- succeeded --> RR[return_result]
  E -- intended from a lost claim --> U[outcome_unknown]
  U --> RC{tool has reconcile?}
  RC -- yes --> REC["reconcile: found → reconciled, return_result. Not found → intended, proceed"]
  RC -- no --> AP[await_approval: unknown_outcome pending action]
  E -- approval answered --> D{approved?}
  D -- yes --> P
  D -- rejected or expired --> RJ[rejected]
```

### Run states

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> starting: claim
  starting --> running: start_box returned
  running --> waiting: approval, form, timer, child, event, input
  waiting --> running: resumed (fresh box on a new claim if the engine can resume)
  running --> starting: box lost, new claim (up to max_attempts 3)
  running --> succeeded
  running --> failed
  waiting --> failed
  queued --> cancelled
  starting --> cancelled
  running --> cancelled
  waiting --> cancelled
  running --> timed_out: max_run_time, max_steps, max_spend, parent_limit
  waiting --> timed_out
  succeeded --> [*]
  failed --> [*]
  cancelled --> [*]
  timed_out --> [*]
```

### Pending action states

```mermaid
stateDiagram-v2
  [*] --> open: created (a run-bound one puts its run in waiting)
  open --> approved: approve (person or API caller, never the run, never the creator person)
  open --> rejected: reject
  open --> expired: deadline passed (outcome reject or fail_run for a run creator)
  open --> cancelled: run ended
  approved --> [*]
  rejected --> [*]
  expired --> [*]
  cancelled --> [*]
```

### Ledger entry states

```mermaid
stateDiagram-v2
  [*] --> intended
  intended --> succeeded
  intended --> failed
  intended --> outcome_unknown: crash, timeout, lost box
  outcome_unknown --> reconciled: reconcile found the effect
  outcome_unknown --> intended: reconcile found nothing (same key, current fencing)
```

### Webhook-triggered start (with M11)

```mermaid
sequenceDiagram
  participant H as oaf-triggers handler
  participant O as orchestrator
  H->>O: start_triggered_run(job ctx, trigger, firing_key, input, limits, run_id)
  O->>O: re-check firing credential (FOR SHARE), max_running, insert run (queued), untrusted_input_seen = true
  O-->>H: TriggeredRunRef (or run.trigger_limit_reached → 429)
  H->>O: await_trigger_response(run_id, timeout) [with-result mode]
  O-->>H: response or None (the run carries on)
  Note over H,O: on a timed-out start, M11's oaf.firing_outcome calls m09_orchestrator.run_committed(run_id) → boolean
```

## 4. Interfaces

### Produces

Internal operations (`oaf_kernel.contracts.m09`, `/internal/m09/v1/…`):

| Group | Operations | Callers | Phase |
|---|---|---|---|
| `Runs` | `start_run`, `get_run`, `list_runs`, `cancel_run`, `send_input`, `list_inputs`, `cancel_runs_of`, `export_runs_for_tenant`, `queue_health`, `get_run_pins` | oaf-api (M2, M6, M8, M12, M13, M15, M18), oaf-runner | 2 (`send_input` 3) |
| `RunEvents` | `append_events`, `read_events` | oaf-orchestrator (box calls) | 2 |
| `BoxReports` | `report_box_state`, `claim_is_current` | oaf-runner | 2 |
| `OperationLedger` | `begin_operation`, `complete_operation`, `get_operation` | box calls (R11) | 2 |
| `PendingActions` | `create_pending_action`, `get_pending_action`, `list_pending_actions`, `answer_pending_action`, `consume_approved_action` | oaf-api, box calls | 2 (`consume_approved_action` 3) |
| `TriggeredRuns` | `start_triggered_run`, `get_triggered_run`, `await_trigger_response` | oaf-triggers only | 2 |
| `RunSettingsApi` | `get_run_settings`, `update_run_settings`, `set_default_run_cap`, `set_tenant_run_cap` | oaf-api, operator endpoints | 2 |
| `StepWork` | `get_step_work`, `report_step_result`, `get_step_items` | workflow box, oaf-api (M8) | 4 |

Public operations ([M9 section 3][m09]), all under `/v1`, `Idempotency-Key` on mutations, `Page[T]` lists:
`startRun`, `listRuns`, `getRun`, `cancelRun`, `listRunSteps`, `sendRunInput`, `listRunInputs`,
`listRunEvents`, `streamRunEvents`, `appendRunEvents`, `beginOperation`, `completeOperation`,
`getOperation`, `getStepWork` and `reportStepResult` (phase 4), `createPendingAction`,
`listPendingActions`, `getPendingAction`, `approvePendingAction`, `rejectPendingAction`,
`submitPendingActionForm` (phase 4), `getRunSettings`, `updateRunSettings`, `setWorkspaceRunCap`
(allow-listed, R9), `setDefaultRunCap`. The broker token is accepted by none of them.

Events: run events in `run_events` (types in [M9 section 4][m09]: `run.run.*`, `run.step.*`,
`run.engine.*`, `run.tool_call.*`, `run.operation.*`, `run.child.*`, `run.pending_action.*`,
`run.input.*`, `run.box.lost`, …); only the **box-reportable** types are accepted from a run credential.
Module events with no run go to `m09_orchestrator.outbox` (R10).

Definers written, tested and migrated here (owners whose grants reach only the named M9 tables):
`oaf.claim_run()` (A12), `oaf.renew_run_lease(uuid, bigint)` (A74), `oaf.enqueue_due_waits()` (A15),
`oaf.claim_is_current(uuid, bigint)` (A20), `oaf.claim_expired_runs()` (A21), `oaf.queue_depth()` (A30),
`m09_orchestrator.on_tenant_lifecycle(uuid)` (A85), `m09_orchestrator.read_run_events(bigint, int)`
and `m09_orchestrator.enqueue_event_job(uuid, text)` (A76, A77; 0003i), `m09_orchestrator.run_committed(uuid)`
(A101), `m09_orchestrator.purge_tenant_rows(uuid)`. `m09_orchestrator.read_outbox` (the non-run outbox)
is not written yet: the `outbox` table it reads does not exist.

`read_run_events` returns `(xact, event_id, event_type, subject_id, run_id, run_kind)` for whole
finished transactions (0003u): `subject_id` is the workflow id of a `run.run.failed` whose run is a
workflow's, and NULL otherwise (oaf-api#423 ruling 1); `run_id` and `run_kind` (the run's definition
kind) are given for every run lifecycle event (`run.run.*`), from the event's own row and the same
tenant's run row, and NULL for every other type (oaf-orchestrator#87: M15 closes an assistant
conversation when its run ends). It never returns a payload. Both definers are `oaf_worker`'s alone, and each
body refuses every other login.

Errors: `run.*`, `run_operation.*`, `pending_action.*`, `run_settings.*` ([M9 section 5][m09]), each in
`en` and `es`.

### Consumes

| Call | From | Why |
|---|---|---|
| `M01.authorize`, `M01.record_run_scope`, `revoke_run_credential`, `revoke_broker_tokens`; `oaf.mint_run_credential` (through the claim), `oaf.enqueue_job`, `oaf.dequeue_job`, `oaf.enqueue_sweep_jobs` | oaf-api (M1) | permissions, run scope, credential life |
| `M03.revoke_minted_for_run` | oaf-api | run end |
| `M04.get_provider_route`, `get_run_spend` | oaf-api | `BoxSpec` routes; usage shown on the run |
| `M05.describe_tool`, `package_mounts`, `route_specs`; `ApprovalPolicy.approval_required` (kernel) | oaf-api / kernel | ledger classes; box packages and routes; the approval gate (phase 3) |
| `M06.get_frozen`, `get_test_snapshot`, `current_published`, `open_thread`, `approval_view` | oaf-api | agent runs (phase 3) |
| `M07.get_engine` | M7 | events supplied, `can_resume`, image |
| `M08.get_frozen`, `get_test_snapshot`, `current_published`, `approval_view`; `ExpressionLibrary` (kernel import) | oaf-api / kernel | workflow runs (phase 4) |
| `M10.start_box`, `stop_box`, `attach_box`, `get_box` | oaf-runner | box lifecycle |
| `M13.record_audit`, `raise_alert`, `notify_pending_action` | oaf-api | audit, failure alerts, approval notices (phase 4) |
| `M14.verify_for_run` | oaf-api | run-start bundle check (phase 5) |
| `M18.set_owner_expiry`, `delete_owner_files`, `sweep_tenant`, `store_file` | oaf-api | retention, sweeps, outputs over 10 MB, snapshots |
| Events `tenancy.tenant.suspended`, `.reactivated`, `.deleted` | M2 outbox | cancel or hold runs (through A85) |

## 5. Data it owns

Schema `m09_orchestrator` (ADR 0010). Every tenant table has `tenant_id`, RLS `ENABLE` + `FORCE` with
one pinned policy, composite keys `(tenant_id, id)`; no foreign key leaves the schema. Tables whose
policy admits the `job` credential: `runs`, `run_seq`, `run_events`, `waits`, `pending_actions`,
`outbox` — no others.

| Table | Holds |
|---|---|
| `runs` | kind, pinned definition, parent and root, trigger, starter, status and reason, program counter, attempt, lease owner and expiry, fencing, `test`, `summary_only`, `long_lived`, `untrusted_input_seen`, limits, runner labels, input and output (null when summary-only), times, `retain_until`; `git_binding` (phase 6) |
| `run_seq` | the per-run event counter, locked insert to commit |
| `run_events` | `(tenant_id, run_id, seq)`, type, time, actor, payload, schema version |
| `event_epoch` | one row, the failover epoch (not a tenant table) |
| `steps` | one row per step execution (node, item, attempt, status, timing, tokens, error; data null when summary-only) |
| `run_inputs` | long-lived runs' ordered input queue |
| `waits` | what a waiting run waits for (`pending_action`, `timer`, `child`, `event`, `input`) |
| `operation_ledger` | key, tool pin, intent, state, result, fencing of every write |
| `pending_actions` | kind, run and step, creator, ledger key, `confirms`, `change_diff`, deadline and outcome, status, answerer and its credential kind |
| `run_settings` | per tenant: retention days; `item_reference_threshold_mb` (phase 4) |
| `run_cap_default`, `run_cap_overrides` | installation scope: per-tenant cap on runs going at once |
| `outbox` | non-run module events |

## 6. Security rules

- The tenant is derived by the database from the presented credential; no operation takes a tenant id.
- A run credential may read and append its own run's events and inputs, use its own ledger, create
  pending actions for its own run and start the children its version pins; nothing else
  (`auth.forbidden`). The assistant's run (`run (on-behalf-of)`) may also read runs its user may see.
- SSE fan-out is keyed by tenant and checked against the subscriber's credential; the open stream
  re-checks the credential every 5 s with `M01.is_credential_live`.
- A run never answers a pending action; a person never answers one they created; a run-created
  action's deadline outcome is never `approve`; `consume_approved_action` binds the call, the revision
  and the content hash and is used once (R25, R26).
- Summary-only runs store no input, output, item data or error data; reads answer `run.data_not_kept`.
- The tenancy lifecycle consumer applies events as its own login, `oaf_orchestrator_consumers`
  (`OAF_MAINT_DATABASE_USER`, `OAF_MAINT_DATABASE_PASSWORD_FILE`), which holds `lifecycle_cursor` and
  A85 only; it reads M2's outbox as `oaf_worker`. No process here logs in as `oaf_maint`.
- Telemetry carries ids, timings and counts only — never tenant data or a credential hash.
- Workers that handle several tenants hold per-run state in one object dropped at its end (ADR 0014,
  open bug class).

## 7. Non-functional requirements

| What | Value | Source |
|---|---|---|
| Lease / heartbeat | lease 30 s, renewed every 10 s | phase 2 Global Constraints |
| Lost box | resumed up to `max_attempts` 3, then `failed` with `box_lost` | phase 2 Gaps G11 |
| Coalescer | at most one `NOTIFY` commit per ~20 ms, own connection, `synchronous_commit=off` | ADR 0015 |
| Backstop poll | 2 s; 0.25 s while the listener is down | ADR 0015 |
| SSE | `retry: 1000` first, `X-Accel-Buffering: no`, a comment every 15 s, credential re-check every 5 s | M9 section 3 |
| Event latency | p95 ≤ 1 s write to client (200 events/s, 50 clients) | phase 2 Global Constraints; P2-3 |
| ADR 0015 gate 4 | ≥ 190 events/s with 2–4 writers on the target disk | ADR 0015 |
| Event payload | ≤ 64 KiB (`run.event_too_large`) | phase 2 Gaps G12 |
| Per-tenant cap | default 10, range 1–1,000 | phase 2 Gaps |
| Retention | 30 days default, 1–365 | design 6.10; G12 |
| Outputs by reference | over 10 MB (tenant setting, installation maximum 100) | M9 section 9; P4-4 |
| Retry policy | count 0–10 (default 0), delay ≥ 1 s, max delay ≤ 3,600 s | P4-4 |
| Long-lived idle pause | 600 s default | P3-5b, P3-5c |
| Webhook response wait | as M11 asks: default 30 s, max 120 s | phase 2 Global Constraints |

## 8. Decisions that bind it

- **ADR 0013** — own durable engine on Postgres; accepted on gates (a)–(g) by the end of the phase 2
  milestone; fallback Temporal (decision D13).
- **ADR 0015** — events in Postgres, coalesced `NOTIFY`, SSE, backstop poll; gates 1–5; fallback Redis
  Streams, then NATS.
- **ADR 0014** — RLS keyed on a database-derived tenant; definer-only minting; the open bug class.
- **ADR 0020** — internal calls on `:9000` with per-service tokens.
- **ADR 0003** — CEL, evaluated only in this process; expression time is `run.started_at`.
- **ADR 0004** — M9 stores and forwards code-node source; never runs it.
- **ADR 0002** rule 8 — the ledger reads `write_act`, idempotency and reconcile from the pinned manifest.
- **ADR 0018** — the run-start bundle check (phase 5).
- **ADR 0006** — sweep-job scheduling; **ADR 0010** — schema `m09_orchestrator`.
- **R6** work with no user is a job or maintenance. **R7** the claim leases and mints in one
  transaction, round-robin within each tenant's cap. **R9** the operator cap override names a tenant
  (allow-listed). **R10** module events via outboxes. **R11** this process serves runs and the stream.
  **R12** the assistant runs as a run and can never approve its own action. **R14** approved actions
  are performed by the resumed run. **R25** a timeout is never a yes. **R26** an approval binds the
  revision and content hash. **R31** a webhook's 202 follows the queued run. **R38** outboxes read only
  through the module's own reader definers. **T4** the ledger is a gate. **T5** a non-resumable engine
  keeps its box while waiting.

## 9. Open questions touching this repository

- M9 OQ 9 (awaited children's spend) — phase 2 G25 defers; phase 3 caps a child's spend and time at the
  parent's remaining (P3-5b).
- M9 OQ 10 (where `epoch`/`seq` and node id sit in the event envelope) — settled with kernel `RunEvent`
  (P2-0a) and the P2-0h amendments.
- M9 OQ 11 (the `LISTEN` driver) — phase 2 G8: psycopg 3.
- M9 OQ 12 (webhook status URL) — phase 2 G20: the 202 body is `{run_id, status_url: "/v1/runs/<run_id>"}`.
- Phase 2 G3: the diagnostic task's input, scope and three pseudo-tools (`diag.effect.keyed`,
  `diag.effect.reconcile`, `diag.effect.plain`).
- Phase 2 G10: audit across processes is written after commit with an idempotency key and 3 retries;
  `oaf.audit.write_failed` on failure.
- Phase 2 G17 and G18: `attach_box` returns only a live box at the current fencing; a reconcile "not
  found" goes back to `intended` and proceeds once.
- Phase 2 G19: gate (d) uses run-time limits and deadlines until phase 4's wait node.
- Phase 4 G1: logic, agent, human, trigger and respond nodes are platform steps; tool, data, code and
  output nodes are box steps; the box starts at the first box step and stops when the run waits or ends.
- Phase 4 G4, G5, G8, G12–G14: frontier in `runs.program_counter` (`jsonb`); expressions over a
  by-reference list are `expression.limit_exceeded`; event waits resume through `sendRunInput`; retry
  default 0; an error workflow's own failure starts nothing; approval recipients default to the starter.
- Phase 5 gap 15: audit `source = "mcp"` only with `OAF-Entry: mcp` and a verified `oaf-api` service token.
- Phase 6 G12: a run waiting for a runner stays `starting` (`waiting_for_runner`); its time counts from the claim.
- Open decision D13: switch to Temporal only if P2-3d reports a gate failure that cannot be fixed
  inside the engine.
