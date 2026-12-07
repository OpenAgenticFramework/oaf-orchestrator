---
title: Development
nav_order: 4
---

# Development

The first slice of phase 2 is built. This page says what is in the repository, how to run it, and
what is not here yet.

## What is in the repository today

```text
pyproject.toml, uv.lock, Dockerfile          the package oaf-orchestrator and its single image
.github/workflows/                           ci, test, image, kernel-contract, licences
ci/oaf-api-image                              the oaf-api image the database tests bootstrap from
scripts/db_setup.sh                           bootstrap and migrate a Postgres for those tests
scripts/check_licences.py                     the licence gate's own check
src/oaf_orchestrator/app.py                   the public run API (:8003) and the internal listener (:9000)
src/oaf_orchestrator/migrations/              schema m09_orchestrator and M9's oaf.* definers
src/oaf_orchestrator/engine/                  the claim, the lease, the box spec and the worker
src/oaf_orchestrator/runs/                    the run service and the public routes
src/oaf_orchestrator/events/                  the run event store
tests/                                        no-database tests, database tests, the slice's suite
```

Three entry points, from one image: `oaf-orchestrator` serves both listeners, and
`oaf-orchestrator-worker` claims runs and drives them. They use **different database logins** --
`oaf_app` and `oaf_worker` -- because only the worker may claim a run or hold a lease, and a claim
mints the run's credential. The third, `oaf-orchestrator-consumers`, reads M2's outbox as `oaf_worker`
and applies lifecycle events as its own login, `oaf_orchestrator_consumers` (migration 0003f).

## Commands

```bash
uv sync                                     # setup; needs SSH access to the private oaf-kernel
uv run ruff check .                         # lint
uv run ruff format --check .                # format check
uv run mypy src                             # types
uv run oaf-lint src                         # the kernel's database-access lint
uv run pytest -q --ignore=tests/db --ignore=tests/contract    # the tests that need no database
```

The database tests and the slice's contract suite need a Postgres 16 bootstrapped and migrated the
way an install does it, then this repository's own migrations:

```bash
scripts/db_setup.sh <oaf-api image> <host> <port> ./.secrets
CI=true OAF_TEST_DATABASE_URL=postgresql://postgres:postgres@<host>:<port>/oaf \
  OAF_TEST_SECRETS_DIR=./.secrets uv run pytest -q         # 0 skipped required
```

Without those two variables the database tests **skip**, and under `CI=true` they fail instead, so
a run with no database cannot report green for work it did not measure.

Build the image: `docker build --ssh default -t oaf-orchestrator .`. The private `oaf-kernel`
dependency is fetched through the BuildKit SSH mount and no key is ever copied into a layer.

## What is not built yet

Each of these is tracked as an issue in this repository, and the code names the gap where a
caller would reach for it:

| Not here yet |
|---|
| The event stream over SSE, its coalescer and `LISTEN`/`NOTIFY`, epoch changes |
| Cancellation, run settings and retention, the per-tenant fairness cap, triggered starts, the tenancy consumer, summary-only runs |
| The operation ledger and child runs |
| Pending actions |
| The diagnostic run kind, and with it the kernel's own `M09OrchestratorSuite` |
| The ADR 0013 and ADR 0015 gate suites |
| Long-lived runs; the approval gate and untrusted-input marking |
| The workflow interpreter and step work |

The internal listener serves M9's contract **whole**, because the kernel's adapter will not mount a
contract whose implementation is missing an operation; an operation from the list above answers 500
and names the task that brings it, rather than looking like an answer.

## Releases

No tag has been cut. The image is pushed to the private GitHub container registry on every merge to `main` and on every tag, so a release can pin a digest for any merged commit; a version is pinned in the platform release manifest ([ADR 0021](https://openagenticframework.github.io/OpenAgenticFramework/architecture/adr/0021-release-manifest-and-cross-repo-ci.html)). Releases are cut by maintainers.

## Contributing

Read `CONTRIBUTING.md` in the repository root, and the design in [SPEC](SPEC.md). Every user-facing string and error code needs English and Spanish messages, and a pull request names its test count.

## Design rules

These hold for every change in this repository. A change that cannot keep one of them is a design question, not a patch.

1. **Persist before notify.** Every state transition writes its events with `insert_event` in the same
   transaction, with no `NOTIFY`; the coalescer notifies after commit. Seq order is commit order.
2. **Fencing on every box call.** Event appends, inputs, the ledger and step work carry the claim's
   fencing; a stale one is `run_operation.stale_fencing`. A run credential lives exactly one claim.
3. **Run end order:** terminal state and event → `M10.stop_box` with the claim's run credential →
   revoke broker tokens, minted credentials, the run credential. Never revoke first.
4. **Effects at most once.** Every write/act call goes through `begin_operation`; an unknown outcome is
   reconciled or waits for a person, never retried blindly. **The one approval gate** is
   `begin_operation`; engines and the step executor never create a `tool_approval`.
5. **A timeout is never a yes.** A run-created pending action's deadline outcome is `reject` or
   `fail_run`; a run never answers a pending action; a person never answers one they created.
6. **The tenant comes from the credential, never from a request.** RLS `ENABLE` + `FORCE` with one
   pinned policy on every tenant table; only the listed tables admit `job`. M9's own definers return
   no tenant data and are migrated here, by an owner whose grants reach only the named tables.
7. **`untrusted_input_seen` is M9's own flag**, set from triggered starts, outside tool completions
   (judged from the pinned descriptor, never the box's flag) and `run.input.marked_untrusted`; it never
   goes back to false.
8. **Expressions are evaluated only in this process** (ADR 0003), only in the interpreter's mapping and
   settings code; code nodes are stored and forwarded, never run here.
9. **The ADR 0013 and 0015 gates decide the engine.** If gates (a)–(g) are not green by the end of the
   phase 2 milestone, stop and raise the Temporal fallback (D13); do not patch around a double execution.
