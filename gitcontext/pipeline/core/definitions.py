"""Declarative pipeline and stage definitions.

Definitions describe *what* a pipeline is. They hold no runtime state and no
executable logic; stage implementations are bound to them in later steps.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum

from gitcontext.pipeline.core.errors import InvalidDefinitionError

_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]*$")


class PipelineType(str, Enum):
    """The three pipeline families the core must support."""

    INBOUND = "inbound"  # GitHub -> GitContext
    OUTBOUND = "outbound"  # GitContext -> GitHub
    SYNCHRONIZATION = "synchronization"  # GitHub <-> GitContext


def _validate_name(kind: str, name: str) -> None:
    if not isinstance(name, str) or not _NAME_PATTERN.match(name):
        raise InvalidDefinitionError(
            f"Invalid {kind} name {name!r}: must start with a letter and contain "
            "only letters, digits, '_', '.' or '-'"
        )


@dataclass(frozen=True)
class StageDefinition:
    """Declarative description of one stage.

    ``idempotent`` declares whether re-running the stage after an uncertain
    outcome is safe. It defaults to ``False`` (the safe assumption) and must be
    declared explicitly as ``True`` by stage authors who have verified that a
    repeated run has no harmful side effects. It must be a real ``bool``.

    Non-idempotent stages are never auto-retried after an interruption (enforced
    in the orchestrator and recovery steps).
    """

    name: str
    description: str = ""
    idempotent: bool = False

    def __post_init__(self) -> None:
        _validate_name("stage", self.name)
        if not isinstance(self.idempotent, bool):
            raise InvalidDefinitionError(
                f"idempotent must be a bool, got {type(self.idempotent).__name__}: "
                f"{self.idempotent!r}"
            )


@dataclass(frozen=True)
class PipelineDefinition:
    """An ordered, named list of stages of a given pipeline type.

    ``stages`` may be empty so that future pipelines can be registered as
    placeholders. The registry (Step 5) decides whether a definition is
    executable.
    """

    pipeline_id: str
    pipeline_type: PipelineType
    stages: tuple[StageDefinition, ...] = ()
    version: int = 1
    description: str = ""

    def __post_init__(self) -> None:
        _validate_name("pipeline", self.pipeline_id)
        if not isinstance(self.pipeline_type, PipelineType):
            raise InvalidDefinitionError(
                f"pipeline_type must be a PipelineType, got {self.pipeline_type!r}"
            )
        if self.version < 1:
            raise InvalidDefinitionError("version must be >= 1")
        object.__setattr__(self, "stages", tuple(self.stages))
        seen: set[str] = set()
        for stage in self.stages:
            if not isinstance(stage, StageDefinition):
                raise InvalidDefinitionError(f"Not a StageDefinition: {stage!r}")
            if stage.name in seen:
                raise InvalidDefinitionError(
                    f"Duplicate stage name {stage.name!r} in pipeline {self.pipeline_id!r}"
                )
            seen.add(stage.name)

    @property
    def stage_names(self) -> tuple[str, ...]:
        return tuple(stage.name for stage in self.stages)
