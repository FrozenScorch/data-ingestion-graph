"""
Execution API routes: run creation, management, and retrieval.
"""

from typing import Annotated
from uuid import UUID

from app.db.session import get_session
from app.engine.graph_data import unpack_version_data
from app.middleware.auth import get_current_user
from app.models.execution import Run, RunJob, RunJobType
from app.schemas.execution import (
    RunCompareResponse,
    RunCompareRunSummary,
    RunCompareSummary,
    RunCreate,
    RunDetailResponse,
    RunListResponse,
    RunNodeComparison,
    RunNodeResponse,
    RunResponse,
)
from app.services.execution_service import (
    cancel_run,
    create_run,
    get_run,
    list_runs,
    pause_run,
    resume_run,
)
from app.services.graph_service import get_graph, get_graph_versions
from app.services.run_queue_service import enqueue_run_job
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

router = APIRouter(tags=["executions"])


async def _check_run_access(run, current_user: dict, db: AsyncSession) -> None:
    """Verify the current user has access to the run's graph."""
    if current_user["role"] == "admin":
        return
    from app.models.graph import Graph

    result = await db.execute(select(Graph.owner_id).where(Graph.id == run.graph_id))
    owner_id = result.scalar_one_or_none()
    if owner_id is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Associated graph not found"
        )
    if str(owner_id) != str(current_user["user_id"]):
        # Avoid confirming another tenant's run exists.
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")


_unpack_version_data = unpack_version_data


@router.post(
    "/api/graphs/{graph_id}/run", response_model=RunResponse, status_code=status.HTTP_201_CREATED
)
async def start_run(
    graph_id: UUID,
    request: RunCreate | None = None,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """Start a new execution run for a graph."""
    # Verify graph exists and user has access
    graph = await get_graph(db, graph_id)
    if not graph:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Graph not found")
    if current_user["role"] != "admin" and str(graph.owner_id) != str(current_user["user_id"]):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="No permission")

    # Get latest version if not specified
    graph_version_id = request.graph_version_id if request else None
    if graph_version_id:
        from app.models.graph import GraphVersion

        version_result = await db.execute(
            select(GraphVersion.id).where(
                GraphVersion.id == graph_version_id,
                GraphVersion.graph_id == graph_id,
            )
        )
        if version_result.scalar_one_or_none() is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Graph version not found",
            )
    else:
        versions = await get_graph_versions(db, graph_id, limit=1)
        if versions:
            graph_version_id = versions[0].id
    if graph_version_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Graph has no saved version to execute",
        )

    trigger_type = request.trigger_type if request else "manual"

    run = await create_run(
        db,
        graph_id=graph_id,
        triggered_by=current_user["user_id"],
        trigger_type=trigger_type,
        graph_version_id=graph_version_id,
        enqueue_job_type=RunJobType.FULL.value,
    )
    return run


@router.get("/api/executions", response_model=RunListResponse)
async def list_executions(
    graph_id: UUID | None = Query(None),
    status_filter: str | None = Query(None, alias="status"),
    offset: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=100),
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """List all execution runs."""
    runs, total = await list_runs(
        db,
        graph_id=graph_id,
        status=status_filter,
        offset=offset,
        limit=limit,
        owner_id=None if current_user["role"] == "admin" else current_user["user_id"],
    )
    return RunListResponse(runs=runs, total=total)


@router.get("/api/executions/{run_id}", response_model=RunDetailResponse)
async def get_run_detail(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """Get detailed run information including node statuses."""
    run = await get_run(db, run_id, load_nodes=True)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)

    run_nodes = [RunNodeResponse.model_validate(node) for node in run.run_nodes]
    return RunDetailResponse(
        run=RunResponse.model_validate(run),
        run_nodes=run_nodes,
    )


def _build_node_comparison(
    base_nodes: list, other_nodes: list
) -> tuple[list[RunNodeComparison], RunCompareSummary]:
    """Diff two run-node lists by node_id.

    Only node identity, type, status, duration_ms, and attempt_count are read from the run nodes;
    payload columns (input_data/output_data) are intentionally ignored so the
    comparison response can never leak node data.
    """
    base_by_node = {node.node_id: node for node in base_nodes}
    other_by_node = {node.node_id: node for node in other_nodes}
    if len(base_by_node) != len(base_nodes) or len(other_by_node) != len(other_nodes):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Multiple records for a node make this comparison ambiguous",
        )
    all_node_ids = sorted(set(base_by_node) | set(other_by_node))

    entries: list[RunNodeComparison] = []
    summary = {
        "nodes_compared": 0,
        "only_in_base": 0,
        "only_in_other": 0,
        "status_changed": 0,
        "duration_changed": 0,
        "attempt_count_changed": 0,
    }
    for node_id in all_node_ids:
        base_node = base_by_node.get(node_id)
        other_node = other_by_node.get(node_id)
        base_status = base_node.status if base_node else None
        other_status = other_node.status if other_node else None
        base_duration = base_node.duration_ms if base_node else None
        other_duration = other_node.duration_ms if other_node else None
        base_attempts = base_node.attempt_count if base_node else None
        other_attempts = other_node.attempt_count if other_node else None

        if base_node is not None and other_node is not None:
            summary["nodes_compared"] += 1
            status_changed = base_status != other_status
            duration_changed = base_duration != other_duration
            attempts_changed = base_attempts != other_attempts
            if status_changed:
                summary["status_changed"] += 1
            if duration_changed:
                summary["duration_changed"] += 1
            if attempts_changed:
                summary["attempt_count_changed"] += 1
        else:
            status_changed = False
            duration_changed = False
            attempts_changed = False
            if base_node is not None:
                summary["only_in_base"] += 1
            else:
                summary["only_in_other"] += 1

        entries.append(
            RunNodeComparison(
                node_id=node_id,
                base_node_type=base_node.node_type if base_node else None,
                other_node_type=other_node.node_type if other_node else None,
                present_in_base=base_node is not None,
                present_in_other=other_node is not None,
                base_status=base_status,
                other_status=other_status,
                status_changed=status_changed,
                base_duration_ms=base_duration,
                other_duration_ms=other_duration,
                duration_delta_ms=(
                    other_duration - base_duration
                    if base_duration is not None and other_duration is not None
                    else None
                ),
                duration_changed=duration_changed,
                base_attempt_count=base_attempts,
                other_attempt_count=other_attempts,
                attempt_count_delta=(
                    other_attempts - base_attempts
                    if base_attempts is not None and other_attempts is not None
                    else None
                ),
                attempt_count_changed=attempts_changed,
            )
        )
    return entries, RunCompareSummary(**summary)


@router.get(
    "/api/executions/{base_run_id}/compare/{other_run_id}",
    response_model=RunCompareResponse,
)
async def compare_runs(
    base_run_id: UUID,
    other_run_id: UUID,
    db: Annotated[AsyncSession, Depends(get_session)],
    current_user: Annotated[dict, Depends(get_current_user)],
):
    """Compare two runs of the same graph by node status, duration, and attempts.

    The response contains only non-payload comparison data. Node input and
    output payloads are never read into the response, and run-level
    trigger payloads / error messages are excluded.
    """
    if base_run_id == other_run_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Cannot compare a run with itself",
        )

    base_run = await get_run(db, base_run_id, load_nodes=True)
    if not base_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(base_run, current_user, db)

    other_run = await get_run(db, other_run_id, load_nodes=True)
    if not other_run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(other_run, current_user, db)

    if base_run.graph_id != other_run.graph_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Runs belong to different graphs and cannot be compared",
        )

    nodes, summary = _build_node_comparison(base_run.run_nodes, other_run.run_nodes)
    return RunCompareResponse(
        base_run=RunCompareRunSummary.model_validate(base_run),
        other_run=RunCompareRunSummary.model_validate(other_run),
        nodes=nodes,
        summary=summary,
    )


@router.post("/api/executions/{run_id}/cancel", response_model=RunResponse)
async def cancel_run_endpoint(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """Cancel a running execution."""
    run = await get_run(db, run_id)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)
    run = await cancel_run(db, run_id)
    return run


@router.post("/api/executions/{run_id}/pause", response_model=RunResponse)
async def pause_run_endpoint(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """Pause a running execution."""
    run = await get_run(db, run_id)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)
    run = await pause_run(db, run_id)
    return run


@router.post("/api/executions/{run_id}/resume", response_model=RunResponse)
async def resume_run_endpoint(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """Resume a paused execution."""
    run = await get_run(db, run_id)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)
    run = await resume_run(db, run_id)
    return run


@router.post("/api/executions/{run_id}/retry", response_model=RunResponse)
async def retry_failed_run(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """
    Retry only the failed nodes of a run, using checkpointed data from
    successful nodes. The original run_id is reused and status is reset.
    """
    run = await get_run(db, run_id)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)

    job_lock_result = await db.execute(
        select(RunJob)
        .where(RunJob.run_id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    job_lock_result.scalar_one_or_none()

    locked_result = await db.execute(
        select(Run)
        .where(Run.id == run_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    run = locked_result.scalar_one_or_none()
    if run is None:
        await db.rollback()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")

    if run.status != "failed":
        current_status = run.status
        await db.rollback()
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                f"Cannot retry run in '{current_status}' status. "
                "Only failed runs can retry failed nodes; replay a cancelled run instead."
            ),
        )

    if run.graph_version_id is None:
        await db.rollback()
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Run has no graph version, cannot retry",
        )

    run.status = "pending"
    run.error_message = None
    await enqueue_run_job(
        db,
        run.id,
        job_type=RunJobType.RETRY_FAILED.value,
        commit=False,
    )
    await db.commit()
    await db.refresh(run)
    return run


@router.post(
    "/api/executions/{run_id}/replay",
    response_model=RunResponse,
    status_code=status.HTTP_201_CREATED,
)
async def replay_run(
    run_id: UUID,
    db: AsyncSession = Depends(get_session),
    current_user: dict = Depends(get_current_user),
):
    """
    Full replay of a run from the beginning.
    Creates a new run with a new run_id, using the same graph version.
    """
    run = await get_run(db, run_id)
    if not run:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Run not found")
    await _check_run_access(run, current_user, db)

    if run.graph_version_id is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Run has no graph version, cannot replay",
        )

    new_run = await create_run(
        db,
        graph_id=run.graph_id,
        triggered_by=current_user["user_id"],
        trigger_type="manual",
        graph_version_id=run.graph_version_id,
        enqueue_job_type=RunJobType.FULL.value,
    )
    return new_run
