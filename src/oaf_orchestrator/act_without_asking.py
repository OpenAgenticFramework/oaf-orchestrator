# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workspace's *act without asking* setting as M9 reads it (OpenAgenticFramework#572; contract
M09 *Amendments (2026-11-27, OpenAgenticFramework#572)*).

**One validator, used by the gate and by pending actions alike**, so the two can never disagree on
what counts as "on". It validates the **whole** setting against one strict schema -- every field
M15 defines (``enabled_by``, ``enabled_at``, ``targets``), its type and its format, and nothing
else -- and fails closed: absent, ``None``, or anything that does not validate is ``None``, so
nothing is waived and every card waits for a person.
"""

from typing import Annotated, Any, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    StringConstraints,
    ValidationError,
    model_validator,
)

__all__ = ["BuildFacts", "ChangeFacts", "Waiver", "build_facts_of", "change_facts_of", "waiver_of"]

UserId = Annotated[str, StringConstraints(pattern=r"^usr_[0-9a-f]{32}$")]
TargetId = Annotated[str, StringConstraints(pattern=r"^(agt|wf)_[0-9a-f]{32}$")]


class Waiver(BaseModel):
    """The setting while on: the admin it answers in the name of, when they turned it on, and the
    conversation's own targets (the only ones whose publish or test run it answers)."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    enabled_by: UserId
    enabled_at: AwareDatetime
    targets: frozenset[TargetId]


class BuildFacts(BaseModel):
    """A build conversation's facts while M15 states them (OpenAgenticFramework#591; contract M09
    *Amendments (2026-11-27, OpenAgenticFramework#591)*): the conversation's user, the targets its
    run created, those of them never published, and when the per-build switch was turned on."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    owner: UserId
    created: frozenset[TargetId]
    unpublished: frozenset[TargetId]
    without_asking_at: AwareDatetime | None

    @model_validator(mode="after")
    def _unpublished_within_created(self) -> "BuildFacts":
        if not self.unpublished <= self.created:
            raise ValueError("unpublished names a target outside created")
        return self


class ChangeFacts(BaseModel):
    """A change conversation's *Change and publish without asking* while it is on
    (OpenAgenticFramework#634; contract M09 *Amendments (2026-11-28, OpenAgenticFramework#634)*):
    the conversation's user, its one target and that target's kind, and when the switch was turned
    on. It exists only while the switch is on, so ``without_asking_at`` is never ``None``."""

    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)

    owner: UserId
    target_kind: Literal["agent", "workflow"]
    target_id: TargetId
    without_asking_at: AwareDatetime

    @model_validator(mode="after")
    def _target_of_its_kind(self) -> "ChangeFacts":
        prefix = "agt_" if self.target_kind == "agent" else "wf_"
        if not self.target_id.startswith(prefix):
            raise ValueError("the target id is not of the waiver's kind")
        return self


def _fields(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump()
    if isinstance(value, dict):
        return value
    if hasattr(value, "__dict__"):
        return dict(vars(value))
    return None


def build_facts_of(definition: Any) -> BuildFacts | None:
    """The definition's ``build_waiver`` if the whole of it validates, else ``None``: absent, a
    shape this release cannot read, or any field of the wrong type or format waives nothing."""
    facts = getattr(definition, "build_waiver", None)
    if facts is None:
        return None
    if getattr(definition, "change_waiver", None) is not None:
        # A definition M15 never emits (one conversation is a build or a change): both waivers
        # are treated as absent and every card is raised (M09 #634 item 1).
        return None
    fields = _fields(facts)
    if not isinstance(fields, dict):
        return None
    for name in ("created", "unpublished"):
        listed = fields.get(name)
        if isinstance(listed, list) and all(isinstance(t, str) for t in listed):
            fields = {**fields, name: frozenset(listed)}
    try:
        return BuildFacts.model_validate(fields)
    except (ValidationError, TypeError):
        return None


def change_facts_of(definition: Any) -> ChangeFacts | None:
    """The definition's ``change_waiver`` if the whole of it validates and no ``build_waiver`` is
    beside it, else ``None``: anything this release cannot read waives nothing."""
    facts = getattr(definition, "change_waiver", None)
    if facts is None or getattr(definition, "build_waiver", None) is not None:
        return None
    fields = _fields(facts)
    if not isinstance(fields, dict):
        return None
    try:
        return ChangeFacts.model_validate(fields)
    except (ValidationError, TypeError):
        return None


def waiver_of(definition: Any) -> Waiver | None:
    """The definition's setting if the whole of it validates, else ``None`` (module docstring)."""
    setting = getattr(definition, "act_without_asking", None)
    if setting is None:
        return None
    if isinstance(setting, BaseModel):
        fields: Any = setting.model_dump()
    elif isinstance(setting, dict):
        fields = setting
    elif hasattr(setting, "__dict__"):
        fields = dict(vars(setting))
    else:
        return None
    targets = fields.get("targets") if isinstance(fields, dict) else None
    if isinstance(targets, list) and all(isinstance(t, str) for t in targets):
        # The wire's list read as the set it is; anything else is left to fail strictly.
        fields = {**fields, "targets": frozenset(targets)}
    try:
        return Waiver.model_validate(fields)
    except (ValidationError, TypeError):
        return None
