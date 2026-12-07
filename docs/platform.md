---
title: In the platform
nav_order: 3
---

# In the platform

> Partly built. The connections this repository already makes are M01 (the permission check and the run's scope), M04 (a run's provider route), M06 (the frozen definition) and M10 (the box); the rest below are **design**. The two doors -- the public run API and the internal listener -- are built.

## Modules it implements

| Module | Contract | What this repository does for it |
|---|---|---|
| M9 Orchestrator (platform side) | [M09](https://openagenticframework.github.io/OpenAgenticFramework/architecture/contracts/M09-orchestrator.html) | All of it: runs, events, ledger, pending actions, triggered starts, settings, and from phase 4 the workflow interpreter. |

The step executor that runs inside a workflow box is also M9's, but it lives in [oaf-box](https://openagenticframework.github.io/oaf-box/).

## Who calls it, and through what

| Caller | Through | For |
|---|---|---|
| [oaf-api](https://openagenticframework.github.io/oaf-api/) gateway | HTTP, routed `/v1` run operations; internal listener | Public runs, pending actions, settings; internal run operations from several API modules |
| [oaf-ui](https://openagenticframework.github.io/oaf-ui/) | HTTP and server-sent events, via the gateway | Runs screens, run view, approvals |
| [oaf-triggers](https://openagenticframework.github.io/oaf-triggers/) | internal listener | `start_triggered_run`, `get_triggered_run`, `await_trigger_response` |
| [oaf-runner](https://openagenticframework.github.io/oaf-runner/) | internal listener | `report_box_state`, `claim_is_current` |
| Boxes running [engines](https://openagenticframework.github.io/oaf-engines/) or the step executor | HTTP through the API relay, with the run credential | Append events, begin and complete operations, create pending actions |

## What it calls

| Target | Through | For |
|---|---|---|
| [oaf-runner](https://openagenticframework.github.io/oaf-runner/) (M10) | internal listener | `start_box`, `stop_box`, `attach_box`, `get_box` |
| [oaf-api](https://openagenticframework.github.io/oaf-api/) (identity, vault, providers, tools, agents, workflows, audit, bundles, files) | internal listener | Authorise, record run scope, revoke credentials, fetch frozen definitions, audit and alerts, store large outputs |
| Engines (M7) | descriptor lookup | Which events an engine supplies and whether it can resume |
| [oaf-kernel](https://openagenticframework.github.io/oaf-kernel/) | library import | Contract types, the expression library, test fakes |
| Postgres | database | Schema `m09_orchestrator` and the shared job queue |

All internal calls follow [ADR 0020](https://openagenticframework.github.io/OpenAgenticFramework/architecture/adr/0020-internal-service-calls.html).

## Place in the roadmap

| Phase | What this repository delivers | State |
|---|---|---|
| 2 Run engine | Lifecycle, claims, events, ledger, children, pending actions, the diagnostic task, the ADR 0013 and 0015 gate suites | Planned |
| 3 Agents | Agent runs, long-lived runs, the approval gate with per-tool settings, untrusted input, assistant changes | Planned |
| 4 Workflows | The interpreter, step work, retries, human nodes, respond to webhook | Planned |
| 5 Outside doors | Run-start bundle check, delegations on run endpoints | Planned |
| 6 Software factory | Git binding at run start, runs on remote runners with one trace | Planned |

Phase 2 is first. Its first task needs the kernel's M9 fake and conformance suite, the API's guard and run credentials, and runs against fakes of the runner and files modules until those land. See the [roadmap](https://openagenticframework.github.io/OpenAgenticFramework/how-it-works.html) in the platform walk-through and the [component list](https://openagenticframework.github.io/OpenAgenticFramework/components.html).
