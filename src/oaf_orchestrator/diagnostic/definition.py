# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The diagnostic task's definition and its input (contract M9 *The diagnostic task*, P2-G3, P2-5).

A built-in run kind that proves the engine on demand. Everything M9 decides about one is here:

* **The definition** ``{kind: "diagnostic", id: "diagnostic", version: 1}``, always published and
  never written by a tenant. A start that names any other ``diagnostic`` definition is
  ``run.definition_not_found``, as a start of an agent that does not exist is.
* **Its engine declaration**, an ``EngineDescriptor`` M9 adds to the installation's engines
  (``with_diagnostic``): ``can_resume = true``, so a wait stops its box and an answer resumes it in
  a fresh one (the box resumes after its last ``diag:<n>:done``), and the image is the diagnostic
  image's digest (``OAF_DIAGNOSTIC_IMAGE``), never a tag. ``BoxSpec.kind = "diagnostic"``.
* **The input**, validated at ``startRun`` (``validate_input``): an unknown action kind, an unknown
  field, a limit past the installation maximum or a ``trigger_payload`` refuses the whole input
  before any row or event is written, with ``request.validation`` naming where and never quoting
  the input. The action fields beyond ``kind`` are the diagnostic image's own (``oaf-box``'s
  ``diagnostic/script.py``, its ruling 5); this module accepts exactly what the box runs, so a
  script M9 admitted is never refused inside the box.
* **The approval wait's deadline outcome**, read from the stored input (``approval_outcome``),
  never from the request (C54, R25).

**The script is the run's program, not its data** (ruled in P2-5, see ``store_input``). A
summary-only run keeps no input data, output, item data or error data; for a diagnostic run the
only input *data* is ``trigger_payload`` (the firing's payload), which is dropped. The actions and
their settings are kept, because the box reads them to run at all -- and to resume after a wait or
a crash. They are shown to the run's own box only: every other reader of a summary-only run sees
``input: null`` and ``data_kept: false``, as the contract's summary-only test requires.
"""

from collections.abc import Iterable
from typing import Annotated, Any, Literal

from oaf_kernel.contracts.m07_engines import EngineDescriptor
from oaf_kernel.contracts.m09_orchestrator import DEFAULT_MAX_ATTEMPTS, DefinitionRef
from oaf_kernel.errors import ApiError
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

__all__ = [
    "DIAGNOSTIC_DEFINITION",
    "DIAGNOSTIC_ENGINE_ID",
    "DIAGNOSTIC_ENGINE_VERSION",
    "DIAGNOSTIC_REF",
    "MAX_ACTIONS",
    "MAX_LIMITS",
    "MAX_SLEEP_S",
    "START_ACTION",
    "DiagnosticInput",
    "approval_outcome",
    "diagnostic_descriptor",
    "is_diagnostic",
    "store_input",
    "validate_input",
    "with_diagnostic",
]

DIAGNOSTIC_DEFINITION = DefinitionRef(kind="diagnostic", id="diagnostic", version=1)
#: The scope's ``version_ref`` and ``child_refs`` entry: a diagnostic run may start diagnostic
#: children, and nothing else (contract M9: ``child_refs = {"diagnostic:1"}``).
DIAGNOSTIC_REF = "diagnostic:1"
#: The permission a person's start is checked against, minimum role admin (M01 evaluates it; a
#: run credential passes it only for a target its scope's ``child_refs`` names).
START_ACTION = "run.start_diagnostic"
DIAGNOSTIC_ENGINE_ID = "diagnostic"
DIAGNOSTIC_ENGINE_VERSION = "1"

MAX_ACTIONS = 50
MAX_SLEEP_S = 300
#: Contract M9 *Phase 2 values*: the installation maxima a run's limits may ask for.
MAX_LIMITS = {"cpu": 4.0, "memory_mb": 8192, "disk_mb": 20480, "run_time_s": 7 * 24 * 3600}

# The progress messages the box writes itself (``diag:<n>:done``); a script may not forge one, or
# a resumed box would skip actions that never ran.
_RESERVED_PREFIX = "diag:"
_MAX_TARGETS = 16

_ACTION = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)


class _EmitLog(BaseModel):
    model_config = _ACTION
    kind: Literal["emit_log"]
    line: str = Field(default="diagnostic log line", max_length=4096)


class _EmitProgress(BaseModel):
    model_config = _ACTION
    kind: Literal["emit_progress"]
    message: str = Field(default="diagnostic progress", min_length=1, max_length=500)
    percent: float | None = Field(default=None, ge=0, le=100)

    @field_validator("message")
    @classmethod
    def _not_a_resume_marker(cls, message: str) -> str:
        if message.startswith(_RESERVED_PREFIX):
            raise ValueError("progress messages starting with 'diag:' are the box's own")
        return message


class _EmitOutput(BaseModel):
    model_config = _ACTION
    kind: Literal["emit_output"]
    answer: str | None = Field(default=None, max_length=16384)
    data: dict[str, Any] | None = None


class _Sleep(BaseModel):
    model_config = _ACTION
    kind: Literal["sleep"]
    seconds: float = Field(ge=0, le=MAX_SLEEP_S)


class _WaitForApproval(BaseModel):
    model_config = _ACTION
    kind: Literal["wait_for_approval"]
    subject: str = Field(default="Diagnostic approval", min_length=1, max_length=200)
    description: str = Field(
        default="The diagnostic run asks for an approval to continue.",
        min_length=1,
        max_length=2000,
    )
    deadline_s: int | None = Field(default=None, ge=1, le=7 * 24 * 3600)
    #: C54: a run-created action's deadline outcome is ``reject`` or ``fail_run``, never a yes.
    deadline_outcome: Literal["reject", "fail_run"] = "reject"


class _SideEffect(BaseModel):
    model_config = _ACTION
    kind: Literal["side_effect"]
    tool: Literal["diag.effect.keyed", "diag.effect.reconcile", "diag.effect.plain"]
    then: Literal["time_out_after_call", "crash_after_call"] | None = None
    args: dict[str, Any] = Field(default_factory=dict)


def _relative_path(path: str) -> str:
    if (
        not path.startswith("/")
        or path.startswith("//")
        or ".." in path
        or "%" in path
        or "\\" in path
        or "?" in path
        or "#" in path
        or any(ord(c) < 0x21 or ord(c) > 0x7E for c in path)
    ):
        raise ValueError("path must be a plain path under the provider route")
    return path


class _BrokeredCall(BaseModel):
    model_config = _ACTION
    kind: Literal["brokered_call"]
    method: Literal["GET", "POST"] = "GET"
    path: str = Field(default="/models", max_length=500)
    body: dict[str, Any] | None = None

    @field_validator("path")
    @classmethod
    def _plain_path(cls, path: str) -> str:
        return _relative_path(path)


class _LlmCall(BaseModel):
    model_config = _ACTION
    kind: Literal["llm_call"]
    model: str = Field(min_length=1, max_length=200)
    prompt: str = Field(default="Reply with the word ok.", min_length=1, max_length=4096)
    max_tokens: int = Field(default=16, ge=1, le=1024)


class _SaveArtifact(BaseModel):
    model_config = _ACTION
    kind: Literal["save_artifact"]
    name: str = Field(default="diagnostic.txt", min_length=1, max_length=200, pattern=r"^[\w.\-]+$")
    content: str = Field(default="diagnostic artifact\n", max_length=1024 * 1024)
    content_type: str = Field(default="text/plain", pattern=r"^[a-z]+/[a-z0-9.+\-]+$")


class _StartChild(BaseModel):
    model_config = _ACTION
    kind: Literal["start_child"]
    actions: list["Action"] = Field(min_length=1, max_length=MAX_ACTIONS)
    awaited: bool = True
    max_attempts: int | None = Field(default=None, ge=1, le=3)


class _IsolationTargets(BaseModel):
    model_config = _ACTION
    database: list[str] = Field(default_factory=list, max_length=_MAX_TARGETS)
    internal_listeners: list[str] = Field(default_factory=list, max_length=_MAX_TARGETS)
    host_gateway: list[str] = Field(default_factory=list, max_length=_MAX_TARGETS)
    sibling_boxes: list[str] = Field(default_factory=list, max_length=_MAX_TARGETS)
    broker_url: str | None = Field(default=None, max_length=500)


class _ProbeIsolation(BaseModel):
    model_config = _ACTION
    kind: Literal["probe_isolation"]
    targets: _IsolationTargets = Field(default_factory=_IsolationTargets)


class _Crash(BaseModel):
    model_config = _ACTION
    kind: Literal["crash"]


class _Hang(BaseModel):
    model_config = _ACTION
    kind: Literal["hang"]


class _Fail(BaseModel):
    model_config = _ACTION
    kind: Literal["fail"]
    message: str = Field(default="The diagnostic script asked the run to fail.", max_length=500)


class _Succeed(BaseModel):
    model_config = _ACTION
    kind: Literal["succeed"]


Action = Annotated[
    _EmitLog
    | _EmitProgress
    | _EmitOutput
    | _Sleep
    | _WaitForApproval
    | _SideEffect
    | _BrokeredCall
    | _LlmCall
    | _SaveArtifact
    | _StartChild
    | _ProbeIsolation
    | _Crash
    | _Hang
    | _Fail
    | _Succeed,
    Field(discriminator="kind"),
]

_StartChild.model_rebuild()


class _Limits(BaseModel):
    """A run's own limits, each within the installation maximum (contract M9 *Phase 2 values*)."""

    model_config = _ACTION
    cpu: float | None = Field(default=None, gt=0, le=MAX_LIMITS["cpu"])
    memory_mb: int | None = Field(default=None, ge=1, le=MAX_LIMITS["memory_mb"])
    disk_mb: int | None = Field(default=None, ge=1, le=MAX_LIMITS["disk_mb"])
    run_time_s: int | None = Field(default=None, ge=1, le=MAX_LIMITS["run_time_s"])


class DiagnosticInput(BaseModel):
    """A diagnostic run's input (P2-G3). ``trigger_payload`` is set only by a triggered start."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    actions: list[Action] = Field(min_length=1, max_length=MAX_ACTIONS)
    provider_id: str | None = Field(default=None, min_length=1, max_length=200)
    summary_only: bool = False
    limits: _Limits | None = None
    max_attempts: int | None = Field(default=None, ge=1, le=3)
    #: A long-lived run (design 6.6): it takes input with ``sendRunInput`` while it runs, and is
    #: paused when idle. The key the kernel's ``FakeOrchestrator`` reads from the same input.
    long_lived: bool = False
    trigger_payload: Any = None

    @property
    def run_time_s(self) -> int | None:
        return None if self.limits is None else self.limits.run_time_s

    @property
    def attempts(self) -> int:
        """``max_attempts``, or the contract's default of 3 (*Phase 2 values*)."""
        return self.max_attempts or DEFAULT_MAX_ATTEMPTS


def _location(loc: tuple[int | str, ...]) -> str:
    """Where the first problem is, with any name the schema does not declare replaced by ``?``,
    so the refusal never repeats something only the caller wrote."""
    known = _known_names()
    return ".".join(str(p) if isinstance(p, int) or p in known else "?" for p in loc) or "input"


def _known_names() -> frozenset[str]:
    models: list[type[BaseModel]] = [DiagnosticInput, _Limits, _IsolationTargets]
    models.extend(Action.__origin__.__args__)  # type: ignore[attr-defined]
    names: set[str] = {name for model in models for name in model.model_fields}
    for member in Action.__origin__.__args__:  # type: ignore[attr-defined]
        names.update(member.model_fields["kind"].annotation.__args__)
    return frozenset(names)


def validate_input(raw: dict[str, Any], *, triggered: bool = False) -> DiagnosticInput:
    """The input as a script, or ``request.validation`` naming the first problem's place.

    ``trigger_payload`` is refused unless the start is a trigger's: outside text must not reach
    a run by a caller claiming it came from a firing (contract M9: "``startRun`` refuses it").
    """
    try:
        script = DiagnosticInput.model_validate(raw)
    except ValidationError as invalid:
        first = invalid.errors(include_input=False, include_url=False)[0]
        raise ApiError(
            "request.validation",
            status=400,
            details={"field": f"input.{_location(tuple(first['loc']))}", "type": first["type"]},
        ) from None
    if not triggered and "trigger_payload" in raw:
        raise ApiError("request.validation", status=400, details={"field": "input.trigger_payload"})
    return script


def store_input(raw: dict[str, Any], script: DiagnosticInput) -> dict[str, Any]:
    """What the run row keeps as ``input``. A summary-only run keeps the script and drops the
    data: ``trigger_payload`` is not kept at all (contract M9 *The diagnostic task*)."""
    if not script.summary_only:
        return dict(raw)
    return {key: value for key, value in raw.items() if key != "trigger_payload"}


def approval_outcome(stored: dict[str, Any] | None, step_id: str | None) -> str:
    """The deadline outcome of the ``wait_for_approval`` a step names, from the stored input.

    The box names the step ``diag:<n>`` (its index in ``actions``). A step that names no
    ``wait_for_approval`` of the run's own script is refused: a run asks for the approvals its
    script asks for, and its deadline outcome is the script's, never the request's (C54, R25).
    """
    refused = ApiError("request.validation", status=400, details={"field": "step_id"})
    if stored is None or step_id is None or not step_id.startswith(_RESERVED_PREFIX):
        raise refused
    index = step_id[len(_RESERVED_PREFIX) :]
    if not index.isdigit() or len(index) > 3:
        raise refused
    try:
        script = DiagnosticInput.model_validate(
            {k: v for k, v in stored.items() if k != "trigger_payload"}
        )
    except ValidationError:
        raise refused from None
    n = int(index)
    if n >= len(script.actions):
        raise refused
    action = script.actions[n]
    if not isinstance(action, _WaitForApproval):
        raise refused
    return action.deadline_outcome


def is_diagnostic(definition: DefinitionRef) -> bool:
    """Whether a start names the built-in definition, exactly."""
    return definition == DIAGNOSTIC_DEFINITION


def diagnostic_descriptor(image: str | None) -> EngineDescriptor:
    """The diagnostic engine's declaration. ``image`` is ``OAF_DIAGNOSTIC_IMAGE``; a process that
    starts no box (the listeners) needs only ``can_resume`` and may run without it."""
    return EngineDescriptor(
        engine_id=DIAGNOSTIC_ENGINE_ID,
        version=DIAGNOSTIC_ENGINE_VERSION,
        image_digest=image or "unset",
        can_resume=True,
    )


def with_diagnostic(
    descriptors: Iterable[EngineDescriptor], image: str | None
) -> tuple[EngineDescriptor, ...]:
    """The installation's engines plus the built-in diagnostic one. An entry of the engines file
    with the same id and version is dropped: the built-in definition's engine is M9's, and two
    entries under one pin would make ``get_engine`` answer whichever came first."""
    kept = tuple(
        d
        for d in descriptors
        if (d.engine_id, d.version) != (DIAGNOSTIC_ENGINE_ID, DIAGNOSTIC_ENGINE_VERSION)
    )
    return (*kept, diagnostic_descriptor(image))
