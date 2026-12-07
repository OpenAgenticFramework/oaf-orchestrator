---
title: How it works
nav_order: 2
---

# How it works

> **Design, not code.** Nothing on this page is built. It describes what `oaf-orchestrator` is specified to do, with the phase that delivers each part. Where this page and the contract differ, the [M9 contract](https://openagenticframework.github.io/OpenAgenticFramework/architecture/contracts/M09-orchestrator.html) wins.

## Processes and entry points (phase 2; the two listeners and the worker are built)

One image, `ghcr.io/openagenticframework/oaf-orchestrator`, with three entry points:

| Entry point | Listens on | Does |
|---|---|---|
| `oaf-orchestrator` | public `:8003`, internal `:9000` | The public run, pending-action and run-settings operations (routed here by the API gateway) and M9's internal API. |
| `oaf-orchestrator-worker` | nothing | Claims runs, renews leases, starts and stops boxes, ends runs, enqueues due waits. |
| `oaf-orchestrator-consumers` | nothing | The tenancy lifecycle consumer: reads M2's outbox and applies each lifecycle event through A85. |

Both start from their `OAF_*` settings alone and refuse to start without the ones they need:

| Setting | Default | Used by |
|---|---|---|
| `OAF_SERVICE_TOKEN_FILE` | none (required) | both: the service token for every internal call, identity `orchestrator` |
| `OAF_API_INTERNAL_URL` | `http://api-internal:9000` | both: M01 (`authorize`, `record_run_scope`, the revocations), M06 (`get_frozen`), M04 (`get_provider_route`) |
| `OAF_RUNNER_INTERNAL_URL` | `http://runner:9000` | worker: M10 `start_box`, `stop_box` |
| `OAF_ENGINES_DESCRIPTOR` | none (required) | worker: the engine descriptor file, to resolve a run's engine image |
| `OAF_BOX_BROKER_URL` | `http://broker:8080` | worker and listener: the broker as the box sees it, for each provider route's base URL in the engine spec and each route of a workflow step. Must equal oaf-runner's value exactly: the box refuses a step whose route is not an address of its own broker |
| `OAF_BOX_API_URL` | `http://broker:8081` | worker: the API relay as the box sees it, the engine spec's `api_base_url` |

The two box addresses must match oaf-runner's settings of the same names.

Each process logs in as its own database login (`OAF_DATABASE_USER` with `OAF_DATABASE_PASSWORD_FILE`):
`oaf_app` for the listeners, `oaf_worker` for the worker. The consumer uses two: it **reads** M2's
outbox as `oaf_worker` (A76 is granted to `oaf_app` and `oaf_worker` only) and **applies** each event
as `oaf_orchestrator_consumers`, set with `OAF_MAINT_DATABASE_USER` (default
`oaf_orchestrator_consumers`) and `OAF_MAINT_DATABASE_PASSWORD_FILE` (the
`oaf_orchestrator_consumers.password` file bootstrap writes, oaf-api#406). That login holds the
cursor row and A85 and nothing else, and A85 refuses every other login. `oaf_maint`, the operator's
login whose password is stored nowhere, is refused at start.

## Packages (planned)

| Package | Responsibility | Phase |
|---|---|---|
| `engine/` | claim, worker loop, lease renewal, run end | 2 |
| `runs/` | run service and routes, limits, fairness, retention, start | 2, 3 |
| `events/` | event store, coalescer, `LISTEN` hub, SSE stream | 2 |
| `ledger/` | operation ledger, keys, the approval gate | 2, 3 |
| `children.py` | awaited and detached child runs | 2 |
| `pending/` | pending actions, deadlines, assistant changes | 2, 3 |
| `diagnostic/` | the built-in diagnostic run kind | 2 |
| `agent_runs/`, `long_lived/`, `untrusted.py` | agent, assistant and ingestion runs; pause to snapshot and resume; untrusted-input marking | 3 |
| `interpreter/`, `stepwork/` | the workflow interpreter and the step-work API | 4 |
| `git_binding.py`, `remote_placement.py` | repository bound at run start; runs on remote runners | 6 |

## The run engine (ADR 0013)

A run is a row in Postgres with a program counter. A worker claims it with `FOR UPDATE SKIP LOCKED`, leases it for 30 seconds, renews every 10 seconds, and bumps a **fencing generation** on every claim. The claim also mints the **run credential** in the same transaction, and revokes the previous claim's. Every call a box makes carries the fencing, so a box from a lost claim is refused (`run_operation.stale_fencing`).

If gates (a) to (g) of ADR 0013 are not green at the end of the phase 2 milestone, the design falls back to Temporal rather than patching around a double execution.

```mermaid
sequenceDiagram
  participant C as caller (API, triggers, parent run)
  participant O as orchestrator
  participant DB as Postgres
  participant W as worker
  participant R as oaf-runner
  C->>O: startRun (Idempotency-Key)
  O->>DB: insert run (queued) and its event, enqueue job
  W->>DB: claim_run: lease 30 s, fencing+1, mint run credential
  W->>R: start_box(run credential, BoxSpec)
  W->>DB: running + run.run.started
  loop every 10 s
    W->>DB: renew_run_lease(run, fencing)
  end
  Note over W,R: the box appends events and uses the ledger, with fencing
  W->>DB: terminal state and its event, one transaction
  W->>R: stop_box
  W->>DB: revoke broker tokens, minted credentials, run credential
```

**Run end order is fixed:** terminal state and event, then `stop_box`, then revoke credentials. Never revoke first.

### Run states

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> starting: claim
  starting --> running: box started
  running --> waiting: approval, form, timer, child, event, input
  waiting --> running: resumed
  running --> starting: box lost, new claim (max_attempts 3)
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

A lost box is resumed up to three attempts, then the run fails with `box_lost`. A waiting run holds no box when its engine can resume; an engine that cannot resume keeps its box while it waits.

## Events and the stream (ADR 0015)

Every state transition writes its events in the same transaction, with no notification. A per-process **coalescer** then sends at most one `NOTIFY` per roughly 20 ms, on its own connection. Subscribers `LISTEN`, with a backstop poll every 2 seconds (0.25 seconds while the listener is down). The server-sent-events stream sends `retry: 1000` first, a comment every 15 seconds, and re-checks the subscriber's credential every 5 seconds. Event order is commit order. Payloads are limited to 64 KiB.

## The operation ledger and the one approval gate

Every write or act tool call goes through `begin_operation`. The ledger answers with one of: proceed, return the stored result, reconcile, wait for approval, or refuse as rejected or stale. An effect whose outcome is unknown (a crash, a timeout, a lost box) is reconciled if the tool can reconcile, otherwise it becomes a pending action for a person. It is never retried blindly. Engines and the step executor never create a tool approval; this is the only gate.

```mermaid
flowchart TD
  B[begin_operation run, step, item, fencing] --> F{fencing current?}
  F -- no --> RS[refused_stale]
  F -- yes --> E{ledger entry for key?}
  E -- none --> G{write_act and approval_required?}
  G -- yes --> AA[await_approval: run waits]
  G -- no --> P[intended, proceed]
  E -- succeeded --> RR[return_result]
  E -- intended from a lost claim --> U[outcome_unknown]
  U --> RC{tool can reconcile?}
  RC -- yes --> REC[reconcile: found then return_result, not found then proceed once]
  RC -- no --> AP[await_approval: unknown_outcome]
  E -- approval answered --> D{approved?}
  D -- yes --> P
  D -- no --> RJ[rejected]
```

## Pending actions

Kinds: tool approvals, workflow approvals, forms, assistant changes and unknown outcomes. A run-bound action puts its run in `waiting`. A run never answers a pending action, a person never answers one they created, and a timeout is never a yes: a run-created action's deadline outcome is `reject` or `fail_run`. An approval binds the call, the revision and the content hash, and is consumed once.

## Triggered starts

[oaf-triggers](https://openagenticframework.github.io/oaf-triggers/) calls `start_triggered_run` with a pre-allocated run id. The orchestrator re-checks the firing credential, applies `max_running`, inserts the run as `queued` with `untrusted_input_seen` set, and returns a reference. For a webhook that answers with the result, `await_trigger_response` waits up to the time the trigger asks (default 30 seconds, maximum 120).

## The workflow interpreter (planned, phase 4)

For a published workflow the orchestrator keeps a frontier in the run's program counter and decides the next node. Logic, agent, human, trigger and respond nodes are platform steps run in the orchestrator; tool, data, code and output nodes are box steps. The box starts at the first box step and stops when the run waits or ends. The orchestrator evaluates expressions (CEL) only in its own process and **stores and forwards code-node source; it never runs it**. Retries default to zero; error edges, error workflows, timer and event waits, human nodes and respond-to-webhook arrive in the same phase.

## Data it owns

Schema `m09_orchestrator`. Every tenant table carries `tenant_id` with row-level security enabled and forced, and no foreign key leaves the schema.

| Table | Holds |
|---|---|
| `runs` | kind, pinned definition, parent and root, trigger, status, program counter, attempt, lease, fencing, flags (`test`, `summary_only`, `long_lived`, `untrusted_input_seen`), limits, input and output, times, `retain_until` |
| `run_seq`, `run_events` | the per-run counter and the ordered events |
| `steps` | one row per step execution |
| `run_inputs` | a long-lived run's ordered input queue |
| `waits` | what a waiting run waits for |
| `operation_ledger` | the key, tool pin, intent, state, result and fencing of every write |
| `pending_actions` | kind, creator, deadline, outcome, status, answerer |
| `run_settings`, `run_cap_default`, `run_cap_overrides` | retention and per-tenant run caps |
| `outbox` | module events that belong to no run |

## Security boundaries

- The tenant comes from the credential, never from a request. No operation takes a tenant id.
- A run credential can read and append its own run's events and inputs, use its own ledger, create pending actions for its own run and start the children its version pins. Nothing else.
- The server-sent-events fan-out is keyed by tenant and re-checks the credential while a stream is open.
- Summary-only runs store no input, output, item data or error data.
- Telemetry carries ids, timings and counts only, never tenant data or a credential hash.
- The orchestrator holds no secrets itself; credentials are issued by M1 and the vault.

## Exact interfaces

- [M9 Orchestrator contract](https://openagenticframework.github.io/OpenAgenticFramework/architecture/contracts/M09-orchestrator.html)
- [ADR 0013, durable execution](https://openagenticframework.github.io/OpenAgenticFramework/architecture/adr/0013-durable-execution.html)
- [ADR 0015, queue and event transport](https://openagenticframework.github.io/OpenAgenticFramework/architecture/adr/0015-queue-and-event-transport.html)
- [M8 Workflows contract](https://openagenticframework.github.io/OpenAgenticFramework/architecture/contracts/M08-workflows.html), for what the interpreter runs
- [Platform rules](https://openagenticframework.github.io/OpenAgenticFramework/architecture/rules.html) and [rulings](https://openagenticframework.github.io/OpenAgenticFramework/architecture/rulings.html)
