"""
Pydantic schemas for execution (runs).
"""
from datetime import datetime
from typing import Optional, Any
from uuid import UUID

from pydantic import BaseModel, Field


class RunCreate(BaseModel):
    trigger_type: str = Field(default="manual", pattern="^(manual|webhook|schedule)$")
    graph_version_id: Optional[UUID] = None


class RunResponse(BaseModel):
    id: UUID
    graph_id: UUID
    graph_version_id: Optional[UUID]
    trigger_type: str
    triggered_by: Optional[UUID]
    status: str
    error_message: Optional[str]
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class RunListResponse(BaseModel):
    runs: list[RunResponse]
    total: int


class RunNodeResponse(BaseModel):
    id: UUID
    run_id: UUID
    node_id: str
    node_type: str
    status: str
    attempt_count: int
    max_retries: int
    input_data: Optional[dict] = None
    output_data: Optional[dict] = None
    items_processed: Optional[int] = None
    duration_ms: Optional[int] = None
    error_message: Optional[str] = None
    created_at: datetime

    model_config = {"from_attributes": True}


class RunDetailResponse(BaseModel):
    run: RunResponse
    run_nodes: list[RunNodeResponse] = Field(default_factory=list)


class RunCompareRunSummary(BaseModel):
    """Non-sensitive run header used by the comparison endpoint.

    Deliberately excludes payload-bearing fields (trigger_payload,
    error_message) so a comparison never leaks run-level data.
    """

    id: UUID
    graph_id: UUID
    graph_version_id: UUID | None = None
    trigger_type: str
    status: str
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class RunNodeComparison(BaseModel):
    """Per-node diff between two runs of the same graph.

    Only node identity, type, status, duration, and attempt counters are exposed; node
    input_data/output_data payloads are never serialized here.
    """

    node_id: str
    base_node_type: str | None = None
    other_node_type: str | None = None
    present_in_base: bool
    present_in_other: bool
    base_status: str | None = None
    other_status: str | None = None
    status_changed: bool
    base_duration_ms: int | None = None
    other_duration_ms: int | None = None
    duration_delta_ms: int | None = None
    duration_changed: bool
    base_attempt_count: int | None = None
    other_attempt_count: int | None = None
    attempt_count_delta: int | None = None
    attempt_count_changed: bool


class RunCompareSummary(BaseModel):
    nodes_compared: int
    only_in_base: int
    only_in_other: int
    status_changed: int
    duration_changed: int
    attempt_count_changed: int


class RunCompareResponse(BaseModel):
    base_run: RunCompareRunSummary
    other_run: RunCompareRunSummary
    nodes: list[RunNodeComparison] = Field(default_factory=list)
    summary: RunCompareSummary


class RunControlRequest(BaseModel):
    """Request body for run control operations (cancel, pause, resume, retry)."""
    pass  # No additional parameters needed for Phase 1
