from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, ConfigDict, Field

from .scheduler import StepType


class StepIn(BaseModel):
    type: StepType
    workspace: Optional[str] = Field(default=None, description="required for acquire/release")
    duration_ms: int = Field(default=0, ge=0, description="simulated compile time")


class BuildIn(BaseModel):
    id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    base_priority: int = Field(ge=0, description="larger value = higher priority")
    steps: list[StepIn] = Field(min_length=1)


class EditStepsIn(BaseModel):
    """Request body for the step-editing ("改步") endpoint.

    ``edit_token`` is the ``edit_token`` returned by ``GET /builds/{id}``.
    ``steps`` REPLACES the remaining (not-yet-completed) steps and must end
    with a ``compile`` step.  The same identifier is also accepted under the
    aliases ``token`` / ``edit_id`` / ``revision`` / ``version`` and via the
    ``If-Match`` header; ``remaining_steps`` / ``new_steps`` alias ``steps``.
    """

    model_config = ConfigDict(extra="allow")

    edit_token: str = Field(
        min_length=1,
        description="optimistic-concurrency identifier from build details",
        examples=["et1.WzEsICJCIiwgN10.ab12cd34ef56gh78"],
    )
    steps: list[StepIn] = Field(
        min_length=1,
        description="replacement for the remaining steps; must end in compile",
    )


class WorkspaceIn(BaseModel):
    id: str = Field(min_length=1)


class ResetIn(BaseModel):
    workspace_ids: list[str] = Field(min_length=1)


class AdvanceIn(BaseModel):
    steps: int = Field(default=1, ge=1, le=10_000)


class ErrorOut(BaseModel):
    detail: str
