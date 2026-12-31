"""
Run comparison feature tests.

Covers the GET /api/executions/{base_run_id}/compare/{other_run_id}
endpoint: authorization, graph-scoping, per-node diffs (status, duration,
attempts), and a regression guard asserting node input/output payloads and
run-level trigger payloads never appear in the comparison response.
"""

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from app.api.executions import _build_node_comparison, compare_runs
from app.schemas.execution import RunCompareResponse
from fastapi import HTTPException

NOW = datetime(2026, 12, 31, tzinfo=UTC)


def make_node(
    node_id,
    *,
    status="completed",
    duration_ms=100,
    attempts=1,
    node_type="file_source",
    secret=None,
):
    return SimpleNamespace(
        id=uuid4(),
        run_id=uuid4(),
        node_id=node_id,
        node_type=node_type,
        status=status,
        attempt_count=attempts,
        max_retries=3,
        input_data={"secret_input": secret or f"{node_id}-input-token"},
        output_data={"secret_output": secret or f"{node_id}-output-token"},
        items_processed=1,
        duration_ms=duration_ms,
        error_message=None,
        created_at=NOW,
    )


def make_run(graph_id, nodes, *, status="completed", graph_version_id=None, trigger_payload=None):
    return SimpleNamespace(
        id=uuid4(),
        graph_id=graph_id,
        graph_version_id=graph_version_id or uuid4(),
        trigger_type="manual",
        triggered_by=uuid4(),
        status=status,
        error_message=None,
        trigger_payload=trigger_payload or {"secret_trigger": "run-trigger-token"},
        run_nodes=nodes,
        created_at=NOW,
        updated_at=NOW,
    )


def owner_result(owner_id):
    result = MagicMock()
    result.scalar_one_or_none.return_value = owner_id
    return result


@pytest.mark.asyncio
async def test_compare_returns_status_duration_and_attempt_diffs():
    graph_id = uuid4()
    base = make_run(
        graph_id,
        [
            make_node("extract", status="completed", duration_ms=100, attempts=1),
            make_node("transform", status="failed", duration_ms=500, attempts=3),
            make_node("load", status="skipped"),
        ],
    )
    other = make_run(
        graph_id,
        [
            make_node("extract", status="completed", duration_ms=150, attempts=1),
            make_node("transform", status="completed", duration_ms=300, attempts=2),
            make_node("load", status="completed", duration_ms=80, attempts=1),
        ],
    )
    db = AsyncMock()

    with patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])):
        response = await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )

    assert isinstance(response, RunCompareResponse)
    assert response.base_run.id == base.id
    assert response.other_run.id == other.id
    by_node = {entry.node_id: entry for entry in response.nodes}
    assert set(by_node) == {"extract", "transform", "load"}

    extract = by_node["extract"]
    assert extract.status_changed is False
    assert extract.duration_delta_ms == 50
    assert extract.attempt_count_delta == 0

    transform = by_node["transform"]
    assert transform.base_status == "failed"
    assert transform.other_status == "completed"
    assert transform.status_changed is True
    assert transform.duration_delta_ms == -200
    assert transform.base_attempt_count == 3
    assert transform.other_attempt_count == 2
    assert transform.attempt_count_delta == -1

    assert response.summary.nodes_compared == 3
    assert response.summary.status_changed == 2
    assert response.summary.duration_changed == 3
    assert response.summary.attempt_count_changed == 1  # only transform: 3 -> 2


@pytest.mark.asyncio
async def test_compare_reports_nodes_missing_from_either_run():
    graph_id = uuid4()
    base = make_run(graph_id, [make_node("shared"), make_node("legacy_only")])
    other = make_run(graph_id, [make_node("shared"), make_node("new_only")])
    db = AsyncMock()

    with patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])):
        response = await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )

    by_node = {entry.node_id: entry for entry in response.nodes}
    assert by_node["legacy_only"].present_in_base is True
    assert by_node["legacy_only"].present_in_other is False
    assert by_node["legacy_only"].other_status is None
    assert by_node["new_only"].present_in_base is False
    assert by_node["new_only"].base_duration_ms is None
    assert by_node["new_only"].duration_delta_ms is None
    assert by_node["new_only"].attempt_count_delta is None
    assert by_node["shared"].present_in_base is True
    assert by_node["shared"].present_in_other is True

    assert response.summary.nodes_compared == 1
    assert response.summary.only_in_base == 1
    assert response.summary.only_in_other == 1


@pytest.mark.asyncio
async def test_compare_never_exposes_node_or_run_payloads():
    """Regression guard: payloads must not leak into the comparison response."""
    graph_id = uuid4()
    base = make_run(
        graph_id,
        [make_node("extract", secret="super-secret-input-value")],
        trigger_payload={"api_key": "run-level-secret"},
    )
    other = make_run(graph_id, [make_node("extract", secret="other-secret-value")])
    db = AsyncMock()

    with patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])):
        response = await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )

    dumped = response.model_dump_json()
    for forbidden in (
        "super-secret-input-value",
        "other-secret-value",
        "run-level-secret",
        "api_key",
        "input_data",
        "output_data",
        "trigger_payload",
        "error_message",
        "items_processed",
    ):
        assert forbidden not in dumped, f"leaked field/value: {forbidden}"


@pytest.mark.asyncio
async def test_compare_rejects_runs_from_different_graphs():
    base = make_run(uuid4(), [make_node("extract")])
    other = make_run(uuid4(), [make_node("extract")])
    db = AsyncMock()

    with (
        patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])),
        pytest.raises(HTTPException) as exc,
    ):
        await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )
    assert exc.value.status_code == 400


@pytest.mark.asyncio
async def test_compare_rejects_self_comparison_and_missing_runs():
    run_id = uuid4()
    db = AsyncMock()

    with pytest.raises(HTTPException) as exc:
        await compare_runs(
            base_run_id=run_id,
            other_run_id=run_id,
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )
    assert exc.value.status_code == 400

    existing = make_run(uuid4(), [])
    with (
        patch("app.api.executions.get_run", new=AsyncMock(side_effect=[existing, None])),
        pytest.raises(HTTPException) as exc,
    ):
        await compare_runs(
            base_run_id=existing.id,
            other_run_id=uuid4(),
            db=db,
            current_user={"user_id": uuid4(), "role": "admin"},
        )
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_other_user_cannot_compare_victim_runs():
    victim_owner = uuid4()
    attacker = uuid4()
    graph_id = uuid4()
    base = make_run(graph_id, [make_node("extract")])
    other = make_run(graph_id, [make_node("extract")])
    db = AsyncMock()
    db.execute = AsyncMock(return_value=owner_result(victim_owner))

    with (
        patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])),
        pytest.raises(HTTPException) as exc,
    ):
        await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": attacker, "role": "user"},
        )
    assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_owner_can_compare_own_runs():
    owner = uuid4()
    graph_id = uuid4()
    base = make_run(graph_id, [make_node("extract")])
    other = make_run(graph_id, [make_node("extract")])
    db = AsyncMock()
    db.execute = AsyncMock(return_value=owner_result(owner))

    with patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])):
        response = await compare_runs(
            base_run_id=base.id,
            other_run_id=other.id,
            db=db,
            current_user={"user_id": owner, "role": "user"},
        )
    assert response.base_run.graph_id == graph_id
    assert response.summary.nodes_compared == 1


def test_build_node_comparison_ignores_none_durations():
    base = [make_node("a", duration_ms=None, attempts=2)]
    other = [make_node("a", duration_ms=40, attempts=2)]
    entries, summary = _build_node_comparison(base, other)
    assert entries[0].base_duration_ms is None
    assert entries[0].duration_delta_ms is None
    assert entries[0].duration_changed is True
    assert summary.duration_changed == 1
    assert summary.attempt_count_changed == 0


def test_build_node_comparison_empty_inputs():
    entries, summary = _build_node_comparison([], [])
    assert entries == []
    assert summary.model_dump() == {
        "nodes_compared": 0,
        "only_in_base": 0,
        "only_in_other": 0,
        "status_changed": 0,
        "duration_changed": 0,
        "attempt_count_changed": 0,
    }


def test_compare_route_registered_and_reachable_over_http():
    """Route-level smoke test: correct path, auth dependency, JSON shape."""
    from app.api.executions import get_session, router
    from app.middleware.auth import get_current_user
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    graph_id = uuid4()
    base = make_run(graph_id, [make_node("extract", duration_ms=10, attempts=1)])
    other = make_run(graph_id, [make_node("extract", duration_ms=25, attempts=2)])
    owner = uuid4()

    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_current_user] = lambda: {
        "user_id": owner,
        "username": "owner",
        "role": "admin",
    }
    app.dependency_overrides[get_session] = lambda: AsyncMock()

    with (
        patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])) as mock_get,
        TestClient(app) as client,
    ):
        response = client.get(f"/api/executions/{base.id}/compare/{other.id}")

    assert response.status_code == 200
    body = response.json()
    assert body["summary"]["nodes_compared"] == 1
    node = body["nodes"][0]
    assert node["node_id"] == "extract"
    assert node["duration_delta_ms"] == 15
    assert node["attempt_count_delta"] == 1
    assert "input_data" not in node and "output_data" not in node
    assert mock_get.await_count == 2


@pytest.mark.parametrize("side", [0, 1])
def test_duplicate_node_ids_do_not_silently_drop_attempts(side):
    rows = [[make_node("same")], [make_node("same")]]
    rows[side].append(make_node("same", status="failed"))
    with pytest.raises(HTTPException) as exc:
        _build_node_comparison(*rows)
    assert exc.value.status_code == 409


def test_node_replacement_reports_both_types():
    nodes, _ = _build_node_comparison(
        [make_node("n", node_type="old")], [make_node("n", node_type="new")]
    )
    assert nodes[0].base_node_type == "old"
    assert nodes[0].other_node_type == "new"


@pytest.mark.asyncio
async def test_owned_base_does_not_reveal_another_owners_graph():
    owner = uuid4()
    base, other = make_run(uuid4(), []), make_run(uuid4(), [])
    db = AsyncMock()
    db.execute.side_effect = [owner_result(owner), owner_result(uuid4())]
    with (
        patch("app.api.executions.get_run", new=AsyncMock(side_effect=[base, other])),
        pytest.raises(HTTPException) as exc,
    ):
        await compare_runs(base.id, other.id, db, {"role": "user", "user_id": owner})
    assert exc.value.status_code == 404
