# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The meta assistant's runs (P3-5b; contract M9 sections 2 and 3, rulings R12 and R20).

**What a start records.** ``oaf-api`` starts a conversation's run for M15 with **the user's own
session** (contract M9 section 2: "``assistant`` is M15's platform-shipped definition, started by
``oaf-api`` for M15 with the user's session"), naming ``DefinitionRef(kind="assistant",
id="assistant", version=<M15's definition version>)`` and the conversation it serves. The scope M9
records with M01 before the run is claimable is:

* ``on_behalf_of_user_id`` -- the starting session's user, and nobody a request names (R12): the
  run acts with that user's permissions, never more;
* ``allowed_operations`` -- exactly the kernel's ``ASSISTANT_ALLOWED_OPERATIONS`` (R12, R20): the
  public operations the assistant's tools wrap, its memory operations and
  ``recordAssistantChange``. Taken from the kernel, never from the request or from the definition
  a caller describes, so a start cannot widen it;
* ``providers`` -- the one provider of the model M15 read when the conversation started (6.4),
  which ``oaf-api`` sends in the start's input as ``model`` (``assistant_model``). M15 keeps the
  same pair on its conversation and answers it as the definition's ``provider_ref`` (ruling R22,
  glue#377), so the provider the broker admits and the model the box calls are one read. A start
  without it is refused: the run could reach no model;
* no bound connection and no child.

**What its credential may read** (contract M9 section 3, *What a run credential may do here*): "the
meta assistant's run (``run (on-behalf-of)``, R12, R20) may also read runs and their events the
on-behalf-of user may see (``getRun``, ``listRuns``, ``listRunEvents``)". Who that user is comes
from the assistant run's **own row** -- ``definition_kind = 'assistant'`` and the user that started
it -- read for the credential's own run, which the internal adapter resolved from the database;
nothing in the request names it. The user sees the runs they started, and an admin or owner of the
tenant sees every run of it (the kernel fake's rule and the suite's
``test_assistant_run_reads_only_runs_its_user_may_see``). The role is M01's answer to
``list_members_with_role``, asked under the assistant run's own credential, so it is the user's
role in that tenant now, not when the run started.

**The box** (glue#377). At every claim the worker reads the run's definition from M15
(``get_assistant_definition``, under the claim's own run credential) and builds the box from it:
the prompt, the ``assistant_conversation`` memory binding, the limits and ``provider_ref``, on the
newest ``minimal`` engine this installation runs (``assistant_box_spec``).

**What the definition replaces, and what it cannot.** Its ``limits`` decide the box at the claim:
steps, spend, the idle pause, and the run time, which never exceeds what the row stored. The row's
``long_lived`` and ``max_run_time_s`` are written at the **start**, where there is no run credential
to read the definition with (the call is ``kind run``, that run's own), and ``AssistantDefinition``
carries no long-lived flag at all. So ``ASSISTANT_LONG_LIVED`` and ``ASSISTANT_MAX_RUN_TIME_S`` stay
the start's values, mirroring M15's ``LIMITS``; the claim narrows the run time to the definition's
when it is shorter.
"""

from typing import Any

from oaf_kernel.contracts.m01_identity import RunScope
from oaf_kernel.contracts.m04_providers import ModelRef
from oaf_kernel.contracts.m06_agents import MAX_RUN_TIME_LONG_LIVED_DEFAULT_S, AgentLimits
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.contracts.m15_assistant import ASSISTANT_ALLOWED_OPERATIONS

from oaf_orchestrator.agent_runs.scope import version_ref

__all__ = [
    "ADMIN_ROLES",
    "ASSISTANT_DEFINITION_ID",
    "ASSISTANT_LONG_LIVED",
    "ASSISTANT_MAX_RUN_TIME_S",
    "ASSISTANT_START_ACTION",
    "ON_BEHALF_OF_TEST_ACTION",
    "ON_BEHALF_OF_TEST_OPERATION",
    "ON_BEHALF_OF_WORKFLOW_TEST_ACTION",
    "ON_BEHALF_OF_WORKFLOW_TEST_OPERATION",
    "assistant_model",
    "assistant_run_time_s",
    "assistant_scope",
    "is_test_of_draft",
    "on_behalf_of_user",
]

#: The one assistant definition id M15 ships (``m15_assistant.definition.DEFINITION_ID``).
ASSISTANT_DEFINITION_ID = "assistant"
#: The limits of M15's definition (``m15_assistant.definition.LIMITS``; contract M15 section 1):
#: a conversation's run is long-lived (design 6.6), so every message of the conversation is an
#: input to the one run (``sendRunInput``), and its run time is the long-lived default (Gaps 4).
#: Written at the start, before the run has a credential to read M15's definition with, and
#: ``AssistantDefinition`` names no long-lived flag (module docstring); a run stored as not
#: long-lived refuses every message with ``run.not_long_lived`` (oaf-orchestrator#115). The claim
#: takes the run time from the definition when it is shorter (``assistant_run_time_s``).
ASSISTANT_LONG_LIVED = True
ASSISTANT_MAX_RUN_TIME_S = MAX_RUN_TIME_LONG_LIVED_DEFAULT_S
#: M15's action for opening a conversation (``m15_assistant.ACTIONS``): what a start asks of M01.
ASSISTANT_START_ACTION = "assistant.converse"
#: The public operation behind the assistant's test run of a draft (M06 ``startAgentTestRun``),
#: and the action that operation checks (M06 section 3, ``agent.test``). M9 asks M1 for exactly
#: this pair when it starts that run, so M1 decides it for the on-behalf-of user; the operation
#: does not cross from oaf-api into this process on its own (``internal_api``).
ON_BEHALF_OF_TEST_OPERATION = "startAgentTestRun"
ON_BEHALF_OF_TEST_ACTION = "agent.test"
#: The same pair for a workflow's draft (M08 ``startWorkflowTestRun``, which checks
#: ``workflow.edit`` on the workflow; oaf-api#594).
ON_BEHALF_OF_WORKFLOW_TEST_OPERATION = "startWorkflowTestRun"
ON_BEHALF_OF_WORKFLOW_TEST_ACTION = "workflow.edit"
#: The roles that see every run of their tenant.
ADMIN_ROLES = ("owner", "admin")


def assistant_model(task_input: dict[str, Any]) -> ModelRef | None:
    """The start input's ``model``: the assistant model M15 read for this conversation; ``None``
    when it is missing or not a model reference."""
    try:
        model = ModelRef.model_validate(task_input.get("model"))
    except ValueError:
        return None
    if not model.provider_id.startswith("prv_") or not model.model_name:
        return None
    return model


def assistant_scope(definition: DefinitionRef, *, user_id: str, provider_id: str) -> RunScope:
    """The scope of one assistant run started by ``user_id``'s session (module docstring)."""
    return RunScope(
        version_ref=version_ref(definition),
        started_by=user_id,
        bound_connection_ids=frozenset(),
        providers=frozenset({provider_id}),
        child_refs=frozenset(),
        on_behalf_of_user_id=user_id,
        allowed_operations=ASSISTANT_ALLOWED_OPERATIONS,
    )


def on_behalf_of_user(own_row: Any) -> str | None:
    """The user an assistant run acts for, read from that run's own row; ``None`` for any other
    run (every other run credential reads only its own run and its awaited children)."""
    if own_row is None or own_row.definition_kind != "assistant":
        return None
    if own_row.started_by_kind != "user":
        return None
    return str(own_row.started_by_id)


def is_test_of_draft(req: StartRunRequest) -> bool:
    """Whether ``req`` has the one shape M06's ``startAgentTestRun`` and M08's
    ``startWorkflowTestRun`` send M9: a test run of an agent's or a workflow's draft snapshot,
    attached to no parent, with no version, node or system task. Anything else from a run
    credential is a child start (``children.check_child_request``)."""
    definition = req.definition
    return (
        req.test
        and req.parent is None
        and definition.kind in ("agent", "workflow")
        and definition.test_snapshot_id is not None
        and definition.version is None
        and definition.node_id is None
        and definition.system_task is None
    )


def assistant_run_time_s(stored_s: int, limits: AgentLimits) -> int:
    """The run time an assistant run's box gets at a claim: the definition's ``max_run_time_s``
    when it has one, never more than the row stored at the start (module docstring)."""
    if limits.max_run_time_s is None:
        return stored_s
    return min(stored_s, limits.max_run_time_s)
