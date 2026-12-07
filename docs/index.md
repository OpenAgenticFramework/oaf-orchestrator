---
title: Home
nav_order: 1
---

# oaf-orchestrator

`oaf-orchestrator` is the part of [OpenAgenticFramework](https://openagenticframework.github.io/OpenAgenticFramework/) that **runs things**. A run is one execution of an agent or a workflow. The orchestrator creates the run, hands it to a worker, keeps it alive, retries it, parks it while it waits for a person or a timer, and records everything that happens to it as an ordered stream of events. It is module **M9** of the platform.

## What it will do

- **Run engine.** A durable engine on Postgres: a run is a database row that a worker claims, leases and renews, so a restart or a lost worker never loses a run and never runs a step twice by accident.
- **Run lifecycle.** `queued`, `starting`, `running`, `waiting`, then one of `succeeded`, `failed`, `cancelled` or `timed_out`. Time limits, child runs, a per-tenant cap on runs going at once, and retention.
- **Events.** Every change is stored as a run event and streamed to clients over server-sent events.
- **Operation ledger and approvals.** Every tool call that changes the world goes through the ledger so it happens at most once, and the ledger is the single place where an approval is required.
- **Pending actions.** Approvals, forms, assistant changes and "the outcome is unknown" questions that wait for a person.
- **Workflow interpreter** (phase 4). Decides the next node of a published workflow, moves items between nodes, applies mappings, branches, merges, loops, retries and waits.
- **Triggered starts.** Starts runs for [oaf-triggers](https://openagenticframework.github.io/oaf-triggers/) and produces webhook responses.

It does **not** start boxes (that is [oaf-runner](https://openagenticframework.github.io/oaf-runner/)), execute code nodes, own triggers, or hold credentials. See [How it works](how-it-works.md).

## Where it sits

```mermaid
flowchart LR
  UI[oaf-ui] --> API[oaf-api gateway]
  API -- routed run operations --> ORCH
  TRIG[oaf-triggers] -- triggered starts --> ORCH
  BOX[box: engine or step executor] -- events, ledger, via API relay --> API
  ORCH[oaf-orchestrator<br/>M9]:::me -- start_box, stop_box --> RUN[oaf-runner]
  RUN -- report_box_state --> ORCH
  ORCH -- authorize, definitions, audit, files --> API
  ORCH --> PG[(Postgres)]
  classDef me fill:#fde9a8,stroke:#b8860b,stroke-width:3px,color:#000
```

## Status

The orchestrator manages the run lifecycle, step execution, workflow interpretation, and the
event ledger. The platform release manifest pins its image by digest.

## Where to go next

- [How it works](how-it-works.md): the planned processes, flows, data and security rules.
- [In the platform](platform.md): the modules it implements, who calls it, what it calls, and its phases.
- [Development](development.md): what is in the repository today and how it will be built.
- [SPEC](SPEC.md): the full specification slice.
- [Platform home](https://openagenticframework.github.io/OpenAgenticFramework/), [how the platform works](https://openagenticframework.github.io/OpenAgenticFramework/how-it-works.html) and [all components](https://openagenticframework.github.io/OpenAgenticFramework/components.html).
