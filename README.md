# oaf-orchestrator

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

Runs, retries, waiting, approvals and the workflow interpreter for [OpenAgenticFramework](https://openagenticframework.github.io/OpenAgenticFramework/). It is module M9: a durable run engine on Postgres that claims and leases runs, stores and streams their events, makes every side effect happen at most once, and parks runs that wait for a person.

## Where it fits

```mermaid
flowchart LR
  UI[oaf-ui] --> API[oaf-api gateway]
  API --> ORCH[oaf-orchestrator]
  TRIG[oaf-triggers] --> ORCH
  ORCH --> RUN[oaf-runner]
  RUN --> ORCH
  ORCH --> API
```

## Status

The orchestrator manages the run lifecycle, step execution, workflow interpretation, and the
event ledger. The platform release manifest pins its image by digest.

**Testing the platform?** You do not build this repository. Install the whole platform from a
release with the [install guide](https://openagenticframework.github.io/OpenAgenticFramework/operations/install.html), and report problems on the
[main repository](https://github.com/OpenAgenticFramework/OpenAgenticFramework/issues) if you are not sure which component is at fault.

## Quick start

Run the whole platform with `docker compose up` from the [glue repository](https://github.com/OpenAgenticFramework/OpenAgenticFramework); see [Getting started](https://openagenticframework.github.io/OpenAgenticFramework/getting-started.html). This service alone needs a Postgres the platform has already migrated, so there is nothing useful to start on its own.

To work on it, see [Development](docs/development.md).

## Documentation

- This component: <https://openagenticframework.github.io/oaf-orchestrator/>
- The platform: <https://openagenticframework.github.io/OpenAgenticFramework/>
- In this repository: [`docs/SPEC.md`](docs/SPEC.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Contributors sign the CLA described there.

## Security

See [SECURITY.md](SECURITY.md) for how to report a vulnerability.

## License

Apache License 2.0. Copyright (c) 2026 AInvirion LLC.
