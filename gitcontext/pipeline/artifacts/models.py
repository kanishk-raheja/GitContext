"""Artifact metadata.

Metadata only: the bytes live in an ArtifactStore (Step 3) and are addressed by
``storage_ref``. ``artifact_type`` is an open string (for example "file",
"code_snapshot", "parsed_representation", "test_report") so new kinds need no
core change. ``attempt_id`` identifies the stage attempt that produced the
artifact, which lets recovery tell orphaned bytes from committed outputs.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class ArtifactMetadata:
    artifact_id: str
    execution_id: str
    artifact_type: str
    storage_ref: str
    producing_stage: str
    attempt_id: str
    created_at: datetime
    metadata: Mapping[str, Any] = field(default_factory=dict)
    size_bytes: int | None = None
    checksum_sha256: str | None = None

    def __post_init__(self) -> None:
        for name in (
            "artifact_id",
            "execution_id",
            "artifact_type",
            "storage_ref",
            "producing_stage",
            "attempt_id",
        ):
            if not getattr(self, name):
                raise ValueError(f"{name} is required")
        if self.size_bytes is not None and self.size_bytes < 0:
            raise ValueError("size_bytes must be >= 0")
