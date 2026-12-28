from __future__ import annotations

import json
import sys
import time
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi import FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from helpers import chain, stage

from crawlflow import (
    App,
    EventType,
    Flow,
    InMemoryStateStore,
    RunEvent,
    Stage,
    job,
    parallel,
)
from crawlflow.control.rest import install_error_handlers


class _RejectingCodec:
    def dumps(self, value: Any) -> str:
        text = json.dumps(value, default=str)
        if "not-serializable" in text:
            raise TypeError("rejected by the test codec")
        return text

    def loads(self, text: str) -> Any:
        return json.loads(text)


def _build_flows() -> list[Flow[Any]]:
    @stage(name="only")
    def only(ctx: Any) -> None:
        ctx.state["done"] = True

    @stage(name="collect")
    def collect(ctx: Any) -> None:
        ctx.state["collected"] = True

    @stage(name="parse")
    def parse(ctx: Any) -> None:
        raise RuntimeError("boom")

    @stage(name="upload")
    def upload(ctx: Any) -> None:
        ctx.state["uploaded"] = True

    @stage(name="loop")
    def loop(ctx: Any) -> None:
        while True:
            ctx.checkpoint()
            time.sleep(0.01)

    @stage(name="wait-gate")
    def wait_gate(ctx: Any) -> None:
        ctx.state["got"] = ctx.wait("approve", timeout=5.0)

    @stage(name="wait-forever")
    def wait_forever(ctx: Any) -> None:
        ctx.state["got"] = ctx.wait("approve")

    @job(name="init")
    def init(ctx: Any) -> None:
        """Initialize the run before fan-out."""
        return None

    @job(name="left")
    def left(ctx: Any) -> None:
        return None

    @job(name="right")
    def right(ctx: Any) -> None:
        return None

    @stage(name="alpha")
    def alpha(ctx: Any) -> None:
        return None

    @stage(name="beta")
    def beta(ctx: Any) -> None:
        return None

    @stage(name="omega")
    def omega(ctx: Any) -> None:
        return None

    class Entry(Stage[Any]):
        """Entry stage with an init job and a parallel fan-out."""

        name = "entry"
        jobs = (init, parallel(left, right, max_workers=2))
        next_stages = (parallel(alpha, beta, max_workers=1), omega)

    return [
        chain("quick", only),
        chain("failing", collect, parse, upload),
        chain("sleeper", loop),
        chain("waiter", wait_gate),
        chain("forever", wait_forever),
        Flow(name="planned", entry=Entry),
    ]


def _new_app(store: Any) -> App:
    return App(
        store=store,
        flows=_build_flows(),
        workers=1,
        poll_interval=0.02,
    )


@pytest.fixture
def rest_env(store: Any) -> Iterator[tuple[TestClient, App]]:
    app_obj = _new_app(store)
    app_obj.open()
    api = FastAPI()
    api.include_router(app_obj.api_router())
    try:
        yield TestClient(api), app_obj
    finally:
        app_obj.close()


def _wait_terminal(client: TestClient, run_id: str, timeout: float = 5.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/runs/{run_id}")
        assert response.status_code == 200
        detail: dict[str, Any] = response.json()
        if detail["status"] in {"succeeded", "failed", "cancelled"}:
            return detail
        time.sleep(0.02)
    raise AssertionError(f"run {run_id!r} did not reach a terminal state")


def _wait_status(
    client: TestClient, run_id: str, status: str, timeout: float = 5.0
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/runs/{run_id}")
        assert response.status_code == 200
        detail: dict[str, Any] = response.json()
        if detail["status"] == status:
            return detail
        time.sleep(0.02)
    raise AssertionError(f"run {run_id!r} did not reach {status!r}")


def _wait_running(client: TestClient, run_id: str, timeout: float = 5.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/runs/{run_id}")
        assert response.status_code == 200
        detail: dict[str, Any] = response.json()
        stages = detail.get("stages") or []
        if (
            detail["status"] == "running"
            and stages
            and stages[0]["status"] == "running"
            and stages[0]["started_at"] is not None
        ):
            return detail
        time.sleep(0.02)
    raise AssertionError(f"run {run_id!r} did not start running")


def _wait_commands_done(client: TestClient, run_id: str, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    last_items: Any = None
    last_status: int | None = None
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/runs/{run_id}/commands")
        last_status = response.status_code
        if response.status_code == 200:
            last_items = response.json()["items"]
            if last_items and all(item["status"] == "done" for item in last_items):
                return
        time.sleep(0.02)
    raise AssertionError(
        f"run {run_id!r} still has open commands: "
        f"status={last_status} items={last_items}"
    )


def _stable_get(client: TestClient, run_id: str) -> Any:
    last_version: int | None = None
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        response = client.get(f"/api/v1/runs/{run_id}")
        assert response.status_code == 200
        version = response.json()["version"]
        if version == last_version:
            return response
        last_version = version
        time.sleep(0.03)
    raise AssertionError(f"run {run_id!r} version did not settle")


def _start(client: TestClient, **body: Any) -> Any:
    return client.post("/api/v1/runs", json={"flow": "quick", **body})


def test_openapi_contract(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    response = client.get("/openapi.json")
    assert response.status_code == 200
    spec = response.json()
    paths = spec["paths"]
    for path in (
        "/api/v1/health",
        "/api/v1/flows",
        "/api/v1/flows/{flow_name}",
        "/api/v1/runs",
        "/api/v1/runs/stats",
        "/api/v1/runs/{run_id}",
        "/api/v1/runs/{run_id}/stages",
        "/api/v1/runs/{run_id}/events",
        "/api/v1/runs/{run_id}/events/stream",
        "/api/v1/runs/{run_id}/commands",
        "/api/v1/runs/{run_id}/pause",
        "/api/v1/runs/{run_id}/resume",
        "/api/v1/runs/{run_id}/cancel",
        "/api/v1/runs/{run_id}/stages/{stage}/retry",
        "/api/v1/runs/{run_id}/state",
        "/api/v1/runs/{run_id}/signals/{name}",
        "/api/v1/events",
        "/api/v1/events/stream",
    ):
        assert path in paths, path
    schemas = spec["components"]["schemas"]
    for name in (
        "ErrorResponse",
        "HealthResponse",
        "RunSummary",
        "RunDetail",
        "RunPage",
        "RunStats",
        "EventOut",
        "EventPage",
        "EventFeed",
        "CommandOut",
        "CommandPage",
        "SignalReceipt",
        "RetryAccepted",
        "FlowSummary",
        "FlowList",
        "FlowDetail",
        "StagePlan",
        "JobPlanItem",
        "JobRetryPlan",
        "ParallelJobGroup",
        "StageNode",
        "StageGroupNode",
    ):
        assert name in schemas, name
    detail_schema = schemas["RunDetail"]
    assert "state" in detail_schema["properties"]
    assert "stages" in detail_schema["properties"]
    run_post = paths["/api/v1/runs"]["post"]
    assert run_post["responses"]["202"]["content"]["application/json"]["schema"]
    assert "400" in run_post["responses"]
    list_get = paths["/api/v1/runs"]["get"]
    params = {item["name"] for item in list_get["parameters"]}
    assert {
        "status",
        "flow",
        "label",
        "created_after",
        "created_before",
        "updated_after",
        "updated_before",
        "q",
        "q_field",
        "sort",
        "order",
        "cursor",
        "limit",
    } <= params
    event_params = {
        item["name"] for item in paths["/api/v1/runs/{run_id}/events"]["get"]["parameters"]
    }
    assert {"after_seq", "before_seq", "tail", "limit"} <= event_params
    retry_params = {
        item["name"]
        for item in paths["/api/v1/runs/{run_id}/stages/{stage}/retry"]["post"]["parameters"]
    }
    assert {"mode", "job"} <= retry_params


def test_flows_list_and_detail(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    listed = client.get("/api/v1/flows")
    assert listed.status_code == 200
    payload = listed.json()
    assert payload["total"] == 6
    by_name = {item["name"]: item for item in payload["items"]}
    assert by_name["quick"]["entry_executor"] == "thread"
    assert by_name["quick"]["stage_count"] == 1
    assert by_name["planned"]["stage_count"] == 4

    detail = client.get("/api/v1/flows/planned")
    assert detail.status_code == 200
    flow = detail.json()
    assert flow["name"] == "planned"
    assert flow["entry"] == "entry"
    assert flow["entry_executor"] == "thread"
    entry = flow["stages"][0]
    assert entry["name"] == "entry"
    assert entry["description"] == "Entry stage with an init job and a parallel fan-out."
    job_defaults = {
        "description": None,
        "timeout": None,
        "on_error": "abort",
        "is_async": False,
        "retry": {"max_attempts": 1, "backoff": 0.0},
    }
    assert entry["jobs"][0] == {
        "type": "job",
        "name": "init",
        **job_defaults,
        "description": "Initialize the run before fan-out.",
    }
    assert entry["jobs"][1] == {
        "type": "parallel",
        "max_workers": 2,
        "executor": "thread",
        "jobs": [
            {"type": "job", "name": "left", **job_defaults},
            {"type": "job", "name": "right", **job_defaults},
        ],
    }
    assert flow["plan"]["type"] == "stage"
    assert flow["plan"]["name"] == "entry"
    assert flow["plan"]["description"] == "Entry stage with an init job and a parallel fan-out."
    assert flow["plan"]["then"][0]["type"] == "parallel"
    assert [
        item["name"] for item in flow["plan"]["then"][0]["items"]
    ] == ["alpha", "beta"]
    assert flow["plan"]["then"][1] == {
        "type": "stage",
        "name": "omega",
        "description": None,
        "then": [],
    }

    missing = client.get("/api/v1/flows/missing")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "flow_not_found"


def test_health_states(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    response = client.get("/api/v1/health")
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ok"
    assert payload["app_open"] is True
    assert payload["version"]

    closed_app = _new_app(InMemoryStateStore())
    api = FastAPI()
    api.include_router(closed_app.api_router())
    closed = TestClient(api).get("/api/v1/health")
    assert closed.status_code == 503
    assert closed.json() == {
        "status": "unavailable",
        "version": closed.json()["version"],
        "app_open": False,
    }

    class _BrokenStore(InMemoryStateStore):
        def runs(self, **kwargs: Any) -> Any:
            raise RuntimeError("store offline")

    broken_app = _new_app(_BrokenStore())
    broken_api = FastAPI()
    broken_api.include_router(broken_app.api_router())
    broken = TestClient(broken_api).get("/api/v1/health")
    assert broken.status_code == 503
    assert broken.json()["status"] == "unavailable"
    assert broken.json()["app_open"] is False


def test_create_run_location_etag_and_detail(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    created = _start(
        client,
        run_id="http-1",
        state={"n": 1},
        labels={"env": "prod"},
        priority=3,
    )
    assert created.status_code == 202
    assert created.headers["location"] == "/api/v1/runs/http-1"
    assert created.headers["etag"] == '"1"'
    body = created.json()
    assert body["run_id"] == "http-1"
    assert body["flow"] == "quick"
    assert body["labels"] == {"env": "prod"}
    assert body["priority"] == 3
    assert body["version"] == 1
    assert body["created_at"].endswith("Z")
    assert "stages" in body and "waits" in body and "state" in body

    detail = _wait_terminal(client, "http-1")
    assert detail["status"] == "succeeded"
    assert detail["state"] == {"n": 1, "done": True}

    fetched = client.get("/api/v1/runs/http-1")
    assert fetched.status_code == 200
    assert fetched.headers["etag"] == f'"{fetched.json()["version"]}"'
    assert fetched.json()["stages"][0]["name"] == "only"

    stages = client.get("/api/v1/runs/http-1/stages")
    assert stages.status_code == 200
    assert stages.json()["total"] == 1
    assert stages.json()["items"][0]["jobs"][0]["name"] == "only"

    duplicate = _start(client, run_id="http-1")
    assert duplicate.status_code == 409
    error = duplicate.json()["error"]
    assert error["code"] == "run_exists"
    assert error["details"] == {
        "run_id": "http-1",
        "location": "/api/v1/runs/http-1",
    }


def test_create_run_validation_and_storage_errors(
    rest_env: tuple[TestClient, App], monkeypatch: pytest.MonkeyPatch
) -> None:
    client, app_obj = rest_env

    missing_flow = client.post("/api/v1/runs", json={"flow": "nope"})
    assert missing_flow.status_code == 404
    assert missing_flow.json()["error"]["code"] == "flow_not_found"

    validation = client.post("/api/v1/runs", json={"flow": "quick", "delay": -1})
    assert validation.status_code == 400
    error = validation.json()["error"]
    assert error["code"] == "invalid_request"
    assert isinstance(error["details"], list)

    missing_body = client.post("/api/v1/runs", json={})
    assert missing_body.status_code == 400
    assert missing_body.json()["error"]["code"] == "invalid_request"

    bad_run_id = _start(client, run_id="bad id")
    assert bad_run_id.status_code == 400
    assert bad_run_id.json()["error"]["code"] == "invalid_request"

    with pytest.raises(ValueError):
        app_obj.start(flow="quick", run_id="bad id")

    def raise_value(**kwargs: Any) -> Any:
        raise ValueError("invalid start arguments")

    monkeypatch.setattr(app_obj, "start", raise_value)
    api_value = FastAPI()
    api_value.include_router(app_obj.api_router())
    response = TestClient(api_value).post(
        "/api/v1/runs", json={"flow": "quick"}
    )
    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": "invalid_request",
        "message": "invalid start arguments",
    }

    rejecting_app = App(
        store=InMemoryStateStore(codec=_RejectingCodec()),
        flows=_build_flows(),
        workers=1,
        poll_interval=0.02,
    )
    rejecting_app.open()
    try:
        rejecting_api = FastAPI()
        rejecting_api.include_router(rejecting_app.api_router())
        rejecting = TestClient(rejecting_api).post(
            "/api/v1/runs",
            json={
                "flow": "quick",
                "run_id": "codec-bad",
                "state": {"k": "not-serializable"},
            },
        )
        assert rejecting.status_code == 400
        assert rejecting.json()["error"]["code"] == "state_not_serializable"
    finally:
        rejecting_app.close()

    closed = _new_app(InMemoryStateStore())
    closed_api = FastAPI()
    closed_api.include_router(closed.api_router())
    unavailable = TestClient(closed_api).post(
        "/api/v1/runs", json={"flow": "quick"}
    )
    assert unavailable.status_code == 503
    assert unavailable.json()["error"]["code"] == "app_unavailable"


def test_list_runs_filters_pagination_and_errors(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    created_ids = []
    for run_id, labels, priority in (
        ("a-1", {"tenant": "tax", "kind": "invoice"}, 1),
        ("a-2", {"tenant": "tax", "kind": "receipt"}, 5),
        ("a-3", {"tenant": "other"}, 5),
    ):
        response = _start(client, run_id=run_id, labels=labels, priority=priority)
        assert response.status_code == 202
        created_ids.append(run_id)
        _wait_terminal(client, run_id)

    page1 = client.get("/api/v1/runs", params={"limit": 2})
    assert page1.status_code == 200
    first = page1.json()
    assert len(first["items"]) == 2
    assert first["has_more"] is True
    assert first["next_cursor"] is not None
    assert first["total"] == 3

    page2 = client.get(
        "/api/v1/runs", params={"limit": 2, "cursor": first["next_cursor"]}
    )
    assert page2.status_code == 200
    second = page2.json()
    assert len(second["items"]) == 1
    assert second["has_more"] is False
    assert second["next_cursor"] is None
    seen = {item["run_id"] for item in first["items"] + second["items"]}
    assert seen == set(created_ids)

    filtered = client.get(
        "/api/v1/runs",
        params=[
            ("status", "succeeded"),
            ("status", "failed"),
            ("flow", "quick"),
            ("label", "tenant:tax"),
            ("label", "kind:invoice"),
            ("created_after", "0"),
            ("created_before", "4102444800"),
            ("updated_after", "1970-01-01T00:00:00Z"),
            ("updated_before", "2099-01-01T00:00:00+08:00"),
        ],
    )
    assert filtered.status_code == 200
    payload = filtered.json()
    assert [item["run_id"] for item in payload["items"]] == ["a-1"]
    assert payload["total"] == 1

    unix_numeric = client.get("/api/v1/runs", params={"created_after": "0.0"})
    assert unix_numeric.status_code == 200
    naive = client.get(
        "/api/v1/runs", params={"updated_after": "1970-01-01T00:00:00"}
    )
    assert naive.status_code == 200

    priority_page = client.get(
        "/api/v1/runs",
        params={"sort": "priority", "order": "desc", "limit": 1},
    )
    assert priority_page.status_code == 200
    assert priority_page.json()["items"][0]["priority"] == 5
    assert priority_page.json()["next_cursor"] is not None
    priority_rest = client.get(
        "/api/v1/runs",
        params={
            "sort": "priority",
            "order": "desc",
            "limit": 5,
            "cursor": priority_page.json()["next_cursor"],
        },
    )
    assert priority_rest.status_code == 200
    assert [item["priority"] for item in priority_rest.json()["items"]] == [5, 1]

    created_page = client.get(
        "/api/v1/runs", params={"sort": "created_at", "order": "asc", "limit": 1}
    )
    assert created_page.status_code == 200
    assert created_page.json()["next_cursor"] is not None

    bad_filters = [
        ({"label": "broken"}, "invalid_labels"),
        ({"created_after": "yesterday"}, "invalid_query"),
        ({"created_after": "nan"}, "invalid_query"),
        ({"sort": "nope"}, "invalid_sort"),
        ({"order": "up"}, "invalid_order"),
        ({"status": "exploded"}, "invalid_status"),
        ({"limit": 0}, "invalid_limit"),
        ({"cursor": "!!!"}, "invalid_cursor"),
    ]
    for params, code in bad_filters:
        response = client.get("/api/v1/runs", params=params)
        assert response.status_code == 400, params
        assert response.json()["error"]["code"] == code


def test_run_lifecycle_actions_and_preconditions(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    _start(client, flow="sleeper", run_id="loop-1", state={"count": 0})
    _wait_running(client, "loop-1")
    current = client.get("/api/v1/runs/loop-1")
    etag = current.headers["etag"]
    assert etag == f'"{current.json()["version"]}"'

    patched = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 1}, "expected_version": current.json()["version"]},
    )
    assert patched.status_code == 200
    assert patched.json()["state"]["count"] == 1
    patched_etag = patched.headers["etag"]

    stale_body = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 2}, "expected_version": current.json()["version"]},
    )
    assert stale_body.status_code == 412
    assert stale_body.json()["error"]["code"] == "version_conflict"

    header_patch = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 2}},
        headers={"If-Match": patched_etag},
    )
    assert header_patch.status_code == 200

    any_patch = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 3}},
        headers={"If-Match": "*"},
    )
    assert any_patch.status_code == 200
    unquoted_etag = any_patch.headers["etag"].strip('"')
    unquoted_patch = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 4}},
        headers={"If-Match": unquoted_etag},
    )
    assert unquoted_patch.status_code == 200
    current_etag = unquoted_patch.headers["etag"]

    stale_header = client.patch(
        "/api/v1/runs/loop-1/state",
        json={"state": {"count": 5}},
        headers={"If-Match": patched_etag},
    )
    assert stale_header.status_code == 412
    assert stale_header.json()["error"]["code"] == "version_conflict"

    for bad_etag in ("not-a-version", '"0"'):
        invalid = client.post(
            "/api/v1/runs/loop-1/pause", headers={"If-Match": bad_etag}
        )
        assert invalid.status_code == 400
        assert invalid.json()["error"]["code"] == "invalid_precondition"

    empty_state = client.patch("/api/v1/runs/loop-1/state", json={"state": {}})
    assert empty_state.status_code == 400
    assert empty_state.json()["error"]["code"] == "invalid_state"

    paused = client.post(
        "/api/v1/runs/loop-1/pause", headers={"If-Match": current_etag}
    )
    assert paused.status_code == 202
    assert paused.json()["status"] == "paused"
    paused_etag = _stable_get(client, "loop-1").headers["etag"]

    stale_resume = client.post(
        "/api/v1/runs/loop-1/resume", headers={"If-Match": current_etag}
    )
    assert stale_resume.status_code == 412
    assert stale_resume.json()["error"]["code"] == "version_conflict"

    resumed = client.post(
        "/api/v1/runs/loop-1/resume", headers={"If-Match": paused_etag}
    )
    assert resumed.status_code == 202
    assert resumed.json()["status"] == "running"

    cancelled = client.post("/api/v1/runs/loop-1/cancel")
    assert cancelled.status_code == 202
    assert cancelled.json()["status"] == "cancelled"

    again = client.post("/api/v1/runs/loop-1/pause")
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "invalid_transition"

    for path in ("pause", "resume", "cancel"):
        missing = client.post(f"/api/v1/runs/missing/{path}")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "run_not_found"

    succeeded = _start(client, run_id="done-1")
    assert succeeded.status_code == 202
    _wait_terminal(client, "done-1")
    injected = client.patch(
        "/api/v1/runs/done-1/state", json={"state": {"late": True}}
    )
    assert injected.status_code == 409
    assert injected.json()["error"]["code"] == "run_succeeded"


def test_retry_endpoint(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    created = client.post(
        "/api/v1/runs", json={"flow": "failing", "run_id": "fail-1"}
    )
    assert created.status_code == 202
    failed = _wait_terminal(client, "fail-1")
    assert failed["status"] == "failed"
    _wait_commands_done(client, "fail-1")
    etag = client.get("/api/v1/runs/fail-1").headers["etag"]

    stale = client.post(
        "/api/v1/runs/fail-1/stages/parse/retry?mode=all",
        headers={"If-Match": '"999"'},
    )
    assert stale.status_code == 412
    assert stale.json()["error"]["code"] == "version_conflict"

    retried = client.post(
        "/api/v1/runs/fail-1/stages/parse/retry?mode=unfinished",
        headers={"If-Match": etag},
    )
    assert retried.status_code == 202
    accepted = retried.json()
    assert accepted["command"]["kind"] == "start"
    assert accepted["command"]["stage"] == "parse"
    assert accepted["run"]["run_id"] == "fail-1"
    assert retried.headers["etag"].startswith('"')

    bad_mode = client.post("/api/v1/runs/fail-1/stages/parse/retry?mode=weird")
    assert bad_mode.status_code == 400
    assert bad_mode.json()["error"]["code"] == "invalid_retry_mode"
    missing_stage = client.post("/api/v1/runs/fail-1/stages/nope/retry")
    assert missing_stage.status_code == 404
    assert missing_stage.json()["error"]["code"] == "stage_not_found"
    missing_run = client.post("/api/v1/runs/missing/stages/parse/retry")
    assert missing_run.status_code == 404
    assert missing_run.json()["error"]["code"] == "run_not_found"
    _wait_terminal(client, "fail-1")
    _wait_commands_done(client, "fail-1")
    not_failed = client.post("/api/v1/runs/fail-1/stages/collect/retry")
    assert not_failed.status_code == 409
    assert not_failed.json()["error"]["code"] == "stage_not_failed"


def test_run_waits_in_detail(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    assert _start(client, flow="waiter", run_id="wait-1").status_code == 202
    _wait_status(client, "wait-1", "waiting")
    timed = client.get("/api/v1/runs/wait-1")
    assert timed.status_code == 200
    waits = timed.json()["waits"]
    assert len(waits) == 1
    assert waits[0]["name"] == "approve"
    assert waits[0]["deadline"] is not None
    assert waits[0]["created_at"].endswith("Z")

    assert _start(client, flow="forever", run_id="wait-2").status_code == 202
    _wait_status(client, "wait-2", "waiting")
    forever = client.get("/api/v1/runs/wait-2")
    assert forever.status_code == 200
    assert forever.json()["waits"][0]["deadline"] is None

    assert client.post("/api/v1/runs/wait-1/cancel").status_code == 202
    assert client.post("/api/v1/runs/wait-2/cancel").status_code == 202


def test_commands_and_events_endpoints(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    started = _start(client, flow="sleeper", run_id="loop-2")
    assert started.status_code == 202
    _wait_running(client, "loop-2")

    commands = client.get("/api/v1/runs/loop-2/commands")
    assert commands.status_code == 200
    payload = commands.json()
    assert payload["limit"] == 100
    assert payload["has_more"] is False
    assert payload["items"][0]["run_id"] == "loop-2"
    assert payload["items"][0]["kind"] == "start"
    assert payload["items"][0]["created_at"].endswith("Z")
    missing_commands = client.get("/api/v1/runs/missing/commands")
    assert missing_commands.status_code == 404

    events = client.get("/api/v1/runs/loop-2/events", params={"limit": 2})
    assert events.status_code == 200
    event_page = events.json()
    assert len(event_page["items"]) == 2
    assert event_page["next_after_seq"] == 2
    rest = client.get(
        "/api/v1/runs/loop-2/events",
        params={"after_seq": event_page["next_after_seq"], "limit": 50},
    )
    assert rest.status_code == 200
    assert all(item["seq"] > 2 for item in rest.json()["items"])
    bad_limit = client.get("/api/v1/runs/loop-2/events", params={"limit": 0})
    assert bad_limit.status_code == 400
    assert bad_limit.json()["error"]["code"] == "invalid_limit"
    missing_events = client.get("/api/v1/runs/missing/events")
    assert missing_events.status_code == 404

    feed = client.get(
        "/api/v1/events", params={"limit": 1, "run_id": "loop-2"}
    )
    assert feed.status_code == 200
    feed_page = feed.json()
    assert feed_page["has_more"] is True
    assert feed_page["next_cursor"] is not None
    typed = client.get(
        "/api/v1/events",
        params=[("type", "run_started"), ("type", "command_claimed"), ("limit", "50")],
    )
    assert typed.status_code == 200
    assert all(
        item["type"] in {"run_started", "command_claimed"}
        for item in typed.json()["items"]
    )
    after_cursor = client.get(
        "/api/v1/events", params={"cursor": feed_page["next_cursor"], "limit": 1}
    )
    assert after_cursor.status_code == 200
    bad_type = client.get("/api/v1/events", params={"type": "bogus"})
    assert bad_type.status_code == 400
    assert bad_type.json()["error"]["code"] == "invalid_event_type"
    bad_cursor = client.get("/api/v1/events", params={"cursor": "!!!"})
    assert bad_cursor.status_code == 400
    assert bad_cursor.json()["error"]["code"] == "invalid_cursor"

    cancelled = client.post("/api/v1/runs/loop-2/cancel")
    assert cancelled.status_code == 202


def test_signal_endpoint_idempotency(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    started = _start(client, flow="sleeper", run_id="loop-3")
    assert started.status_code == 202
    _wait_running(client, "loop-3")

    header_signal = client.post(
        "/api/v1/runs/loop-3/signals/gate", headers={"Idempotency-Key": "key-1"}
    )
    assert header_signal.status_code == 202
    receipt = header_signal.json()
    assert receipt["created"] is True
    assert receipt["signal_id"] == "key-1"
    assert receipt["run"]["run_id"] == "loop-3"

    replay = client.post(
        "/api/v1/runs/loop-3/signals/gate", headers={"Idempotency-Key": "key-1"}
    )
    assert replay.status_code == 202
    assert replay.json()["created"] is False
    assert replay.json()["signal_id"] == "key-1"

    body_signal = client.post(
        "/api/v1/runs/loop-3/signals/gate",
        json={"payload": {"ok": True}, "signal_id": "sig-body"},
    )
    assert body_signal.status_code == 202
    assert body_signal.json()["created"] is True
    assert body_signal.json()["signal_id"] == "sig-body"

    body_replay = client.post(
        "/api/v1/runs/loop-3/signals/gate",
        json={"payload": {"ok": True}, "signal_id": "sig-body"},
    )
    assert body_replay.status_code == 202
    assert body_replay.json()["created"] is False

    conflict = client.post(
        "/api/v1/runs/loop-3/signals/gate",
        json={"payload": {"ok": False}, "signal_id": "sig-body"},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "signal_conflict"

    invalid = client.post(
        "/api/v1/runs/loop-3/signals/gate", json={"signal_id": ""}
    )
    assert invalid.status_code == 400
    assert invalid.json()["error"]["code"] == "invalid_request"

    missing = client.post("/api/v1/runs/missing/signals/gate")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "run_not_found"

    cancelled = client.post("/api/v1/runs/loop-3/cancel")
    assert cancelled.status_code == 202
    replay_after_terminal = client.post(
        "/api/v1/runs/loop-3/signals/gate",
        json={"payload": {"ok": True}, "signal_id": "sig-body"},
    )
    assert replay_after_terminal.status_code == 202
    assert replay_after_terminal.json()["created"] is False
    assert replay_after_terminal.json()["signal_id"] == "sig-body"
    conflict_after_terminal = client.post(
        "/api/v1/runs/loop-3/signals/gate",
        json={"payload": {"ok": False}, "signal_id": "sig-body"},
    )
    assert conflict_after_terminal.status_code == 409
    assert conflict_after_terminal.json()["error"]["code"] == "signal_conflict"
    terminal = client.post("/api/v1/runs/loop-3/signals/gate")
    assert terminal.status_code == 409
    assert terminal.json()["error"]["code"] == "run_terminal"


def test_delete_run(rest_env: tuple[TestClient, App]) -> None:
    client, _ = rest_env
    assert _start(client, run_id="del-1").status_code == 202
    _wait_terminal(client, "del-1")
    _wait_commands_done(client, "del-1")
    etag = _stable_get(client, "del-1").headers["etag"]

    bad = client.delete("/api/v1/runs/del-1", headers={"If-Match": "junk"})
    assert bad.status_code == 400
    assert bad.json()["error"]["code"] == "invalid_precondition"
    stale = client.delete(
        "/api/v1/runs/del-1", headers={"If-Match": '"999"'}
    )
    assert stale.status_code == 412
    assert stale.json()["error"]["code"] == "version_conflict"

    deleted = client.delete("/api/v1/runs/del-1", headers={"If-Match": etag})
    assert deleted.status_code == 204
    assert deleted.content == b""
    assert client.get("/api/v1/runs/del-1").status_code == 404
    missing = client.delete("/api/v1/runs/del-1")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "run_not_found"

    assert _start(client, run_id="del-2").status_code == 202
    _wait_terminal(client, "del-2")
    _wait_commands_done(client, "del-2")
    assert client.delete("/api/v1/runs/del-2").status_code == 204

    assert _start(client, flow="sleeper", run_id="loop-del").status_code == 202
    _wait_running(client, "loop-del")
    active = client.delete("/api/v1/runs/loop-del")
    assert active.status_code == 409
    assert active.json()["error"]["code"] == "run_not_terminal"
    assert client.post("/api/v1/runs/loop-del/cancel").status_code == 202


def test_sse_streams(rest_env: tuple[TestClient, App]) -> None:
    client, app_obj = rest_env
    assert _start(client, run_id="sse-done").status_code == 202
    _wait_terminal(client, "sse-done")

    streamed = client.get(
        "/api/v1/runs/sse-done/events/stream",
        params={"after_seq": 0, "timeout": 0},
    )
    assert streamed.status_code == 200
    assert streamed.headers["content-type"].startswith("text/event-stream")
    assert streamed.headers["cache-control"] == "no-cache"
    events = [
        json.loads(line[len("data: ") :])
        for line in streamed.text.splitlines()
        if line.startswith("data: ")
    ]
    assert events
    assert events[0]["run_id"] == "sse-done"
    assert any(item["type"] == "run_succeeded" for item in events)
    assert "id:" in streamed.text and "event:" in streamed.text

    missing = client.get("/api/v1/runs/missing/events/stream")
    assert missing.status_code == 404
    bad_after = client.get(
        "/api/v1/runs/sse-done/events/stream", params={"after_seq": -1}
    )
    assert bad_after.status_code == 400
    assert bad_after.json()["error"]["code"] == "invalid_query"
    bad_timeout = client.get(
        "/api/v1/runs/sse-done/events/stream", params={"timeout": -0.1}
    )
    assert bad_timeout.status_code == 400
    assert bad_timeout.json()["error"]["code"] == "invalid_query"

    assert _start(client, flow="sleeper", run_id="loop-sse").status_code == 202
    _wait_running(client, "loop-sse")
    quiet = client.get(
        "/api/v1/runs/loop-sse/events/stream",
        params={"after_seq": 999, "timeout": 0.01},
    )
    assert quiet.status_code == 200
    assert quiet.text == ""
    assert client.post("/api/v1/runs/loop-sse/cancel").status_code == 202

    feed = client.get(
        "/api/v1/events",
        params={"run_id": "sse-done", "limit": 1},
    )
    assert feed.status_code == 200
    cursor = feed.json()["next_cursor"]
    assert cursor is not None
    global_stream = client.get(
        "/api/v1/events/stream",
        params={"run_id": "sse-done", "timeout": 0},
    )
    assert global_stream.status_code == 200
    assert "run_succeeded" in global_stream.text
    after_stream = client.get(
        "/api/v1/events/stream",
        params={
            "after": cursor,
            "run_id": "sse-done",
            "type": "run_succeeded",
            "timeout": 0,
        },
    )
    assert after_stream.status_code == 200
    assert "event: run_succeeded" in after_stream.text
    empty_global = client.get(
        "/api/v1/events/stream",
        params={"run_id": "no-such-run", "timeout": 0.01},
    )
    assert empty_global.status_code == 200
    assert empty_global.text == ""
    bad_after_global = client.get("/api/v1/events/stream", params={"after": "!!!"})
    assert bad_after_global.status_code == 400
    assert bad_after_global.json()["error"]["code"] == "invalid_cursor"
    bad_type_global = client.get(
        "/api/v1/events/stream", params={"type": "bogus"}
    )
    assert bad_type_global.status_code == 400
    assert bad_type_global.json()["error"]["code"] == "invalid_event_type"
    bad_global_timeout = client.get(
        "/api/v1/events/stream", params={"timeout": "nan"}
    )
    assert bad_global_timeout.status_code == 400
    assert bad_global_timeout.json()["error"]["code"] == "invalid_query"

    _wait_commands_done(client, "sse-done")
    base = time.time()
    for index in range(120):
        app_obj.store.append_event(
            event=RunEvent(
                run_id="sse-done",
                seq=0,
                type=EventType.CUSTOM,
                at=base + index * 0.001,
                stage=None,
                data={"index": index, "custom": "burst"},
            )
        )
    burst = client.get(
        "/api/v1/runs/sse-done/events/stream", params={"timeout": 0}
    )
    assert burst.status_code == 200
    burst_items = [
        json.loads(line[len("data: ") :])
        for line in burst.text.splitlines()
        if line.startswith("data: ")
    ]
    assert len(burst_items) >= 120
    burst_global = client.get(
        "/api/v1/events/stream",
        params={"run_id": "sse-done", "timeout": 0},
    )
    assert burst_global.status_code == 200
    global_items = [
        json.loads(line[len("data: ") :])
        for line in burst_global.text.splitlines()
        if line.startswith("data: ")
    ]
    assert len(global_items) >= 120


def test_auth_dependency(store: Any) -> None:
    def require_token(x_token: str | None = Header(default=None)) -> None:
        if x_token != "secret":
            raise HTTPException(
                status_code=401,
                detail="missing token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    app_obj = _new_app(store)
    app_obj.open()
    api = FastAPI()
    api.include_router(app_obj.api_router(auth=require_token))
    client = TestClient(api)
    try:
        assert client.get("/api/v1/health").status_code == 200
        unauthorized = client.get("/api/v1/flows")
        assert unauthorized.status_code == 401
        assert unauthorized.headers["www-authenticate"] == "Bearer"
        assert unauthorized.json()["error"] == {
            "code": "unauthorized",
            "message": "missing token",
        }
        allowed = client.get("/api/v1/flows", headers={"X-Token": "secret"})
        assert allowed.status_code == 200
    finally:
        app_obj.close()


def test_api_router_console_uses_v1(store: Any) -> None:
    app_obj = _new_app(store)
    app_obj.open()
    try:
        api = FastAPI()
        api.include_router(app_obj.api_router(ui=True))
        client = TestClient(api)
        page = client.get("/ui")
        assert page.status_code == 200
        assert page.headers["content-type"].startswith("text/html")
        assert 'const API_PREFIX = "/api/v1";' in page.text
        assert 'const UI_PREFIX = "/ui";' in page.text
        assert 'const FLOWS_API = ROOT + "/api/v1/flows";' in page.text
        assert "__API_PREFIX_JSON__" not in page.text
        assert "__UI_PREFIX_JSON__" not in page.text
        assert "__FLOWS_PREFIX_JSON__" not in page.text
        assert client.get("/api/v1/flows").status_code == 200

        custom = FastAPI()
        custom.include_router(
            app_obj.api_router(prefix="/v2", ui=True, ui_prefix="/console")
        )
        custom_client = TestClient(custom)
        custom_page = custom_client.get("/console")
        assert custom_page.status_code == 200
        assert 'const API_PREFIX = "/v2";' in custom_page.text
        assert 'const FLOWS_API = ROOT + "/v2/flows";' in custom_page.text
        assert custom_client.get("/ui").status_code == 404

        disabled = FastAPI()
        disabled.include_router(app_obj.api_router(ui_prefix=None))
        assert TestClient(disabled).get("/ui").status_code == 404
    finally:
        app_obj.close()


def test_api_router_console_inherits_app_ui_setting(store: Any) -> None:
    app_obj = App(
        store=store,
        flows=_build_flows(),
        workers=1,
        poll_interval=0.02,
        ui=True,
    )
    app_obj.open()
    try:
        inherited = FastAPI()
        inherited.include_router(app_obj.api_router())
        assert TestClient(inherited).get("/ui").status_code == 200

        disabled = FastAPI()
        disabled.include_router(app_obj.api_router(ui=False))
        assert TestClient(disabled).get("/ui").status_code == 404

        with pytest.raises(ValueError, match="ui must be a boolean"):
            App(
                store=InMemoryStateStore(),
                flows=_build_flows(),
                ui="yes",  # type: ignore[arg-type]
            )
    finally:
        app_obj.close()


def test_api_router_console_respects_auth(store: Any) -> None:
    def require_token(x_token: str | None = Header(default=None)) -> None:
        if x_token != "secret":
            raise HTTPException(
                status_code=401,
                detail="missing token",
                headers={"WWW-Authenticate": "Bearer"},
            )

    app_obj = _new_app(store)
    app_obj.open()
    try:
        api = FastAPI()
        api.include_router(app_obj.api_router(auth=require_token, ui=True))
        client = TestClient(api)
        assert client.get("/api/v1/health").status_code == 200
        assert client.get("/ui").status_code == 401
        assert client.get("/ui", headers={"X-Token": "secret"}).status_code == 200
    finally:
        app_obj.close()


def test_error_envelopes_and_handlers(store: Any) -> None:
    app_obj = _new_app(store)
    app_obj.open()
    api = FastAPI()
    api.include_router(app_obj.api_router())

    @api.get("/direct")
    def direct(value: int) -> dict[str, int]:
        return {"value": value}

    @api.get("/boom")
    def boom() -> None:
        raise RuntimeError("exploded")

    api_installed = FastAPI()
    api_installed.include_router(app_obj.api_router())
    install_error_handlers(api_installed)

    @api_installed.get("/direct")
    def direct_installed(value: int) -> dict[str, int]:
        return {"value": value}

    @api_installed.get("/boom")
    def boom_installed() -> None:
        raise RuntimeError("exploded")

    try:
        plain = TestClient(api, raise_server_exceptions=False)
        validation = plain.get("/direct", params={"value": "nope"})
        assert validation.status_code == 422
        assert isinstance(validation.json()["detail"], list)
        unhandled = plain.get("/boom")
        assert unhandled.status_code == 500

        installed = TestClient(api_installed, raise_server_exceptions=False)
        missing = installed.get("/api/v1/nope")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "not_found"
        method = installed.post("/api/v1/health")
        assert method.status_code == 405
        assert method.json()["error"]["code"] == "method_not_allowed"
        bad = installed.get("/direct", params={"value": "nope"})
        assert bad.status_code == 400
        assert bad.json()["error"]["code"] == "invalid_request"
        exploded = installed.get("/boom")
        assert exploded.status_code == 500
        assert exploded.json()["error"] == {
            "code": "internal_error",
            "message": "internal server error",
        }

        internal = TestClient(api)
        original_control = app_obj._control

        class _BoomControl:
            def __getattr__(self, name: str) -> Any:
                raise RuntimeError("control exploded")

        app_obj._control = _BoomControl()  # type: ignore[assignment]
        try:
            crash = internal.get("/api/v1/runs")
        finally:
            app_obj._control = original_control
        assert crash.status_code == 500
        assert crash.json()["error"]["code"] == "internal_error"
    finally:
        app_obj.close()


def test_api_router_requires_fastapi(monkeypatch: pytest.MonkeyPatch) -> None:
    app_obj = _new_app(InMemoryStateStore())
    monkeypatch.setitem(sys.modules, "fastapi", None)
    with pytest.raises(RuntimeError, match="requires the 'fastapi' extra"):
        app_obj.api_router()


def test_stats_search_events_tail_and_job_retry(
    rest_env: tuple[TestClient, App],
) -> None:
    client, _app = rest_env
    assert _start(client, flow="quick", run_id="quick-1").status_code == 202
    _wait_terminal(client, "quick-1")

    stats = client.get("/api/v1/runs/stats")
    assert stats.status_code == 200
    payload = stats.json()
    assert payload["total"] == 1
    assert payload["by_status"]["succeeded"] == 1
    assert payload["by_flow"]["quick"]["succeeded"] == 1

    empty = client.get("/api/v1/runs/stats", params={"q": "zzz"})
    assert empty.status_code == 200
    assert empty.json()["total"] == 0
    assert empty.json()["by_flow"] == {}
    by_flow = client.get(
        "/api/v1/runs/stats", params={"q": "quick-1", "q_field": "run_id"}
    )
    assert by_flow.status_code == 200
    assert by_flow.json()["total"] == 1

    listed = client.get(
        "/api/v1/runs", params={"q": "quick", "q_field": "flow"}
    )
    assert listed.status_code == 200
    assert [item["run_id"] for item in listed.json()["items"]] == ["quick-1"]
    bad_field = client.get(
        "/api/v1/runs", params={"q": "quick", "q_field": "bogus"}
    )
    assert bad_field.status_code == 400
    assert bad_field.json()["error"]["code"] == "invalid_search_field"
    bad_stats_field = client.get(
        "/api/v1/runs/stats", params={"q": "quick", "q_field": "bogus"}
    )
    assert bad_stats_field.status_code == 400
    assert bad_stats_field.json()["error"]["code"] == "invalid_search_field"

    created = client.post(
        "/api/v1/runs", json={"flow": "failing", "run_id": "fail-job"}
    )
    assert created.status_code == 202
    assert _wait_terminal(client, "fail-job")["status"] == "failed"
    _wait_commands_done(client, "fail-job")

    full = client.get(
        "/api/v1/runs/fail-job/events", params={"limit": 500}
    ).json()["items"]
    assert len(full) > 2
    tail = client.get(
        "/api/v1/runs/fail-job/events", params={"tail": "true", "limit": 2}
    )
    assert tail.status_code == 200
    assert tail.json()["items"] == full[-2:]
    assert tail.json()["has_more"] is True
    older = client.get(
        "/api/v1/runs/fail-job/events",
        params={"before_seq": full[2]["seq"], "limit": 1},
    )
    assert older.status_code == 200
    assert older.json()["items"] == [full[1]]
    assert older.json()["has_more"] is True
    bad_before = client.get(
        "/api/v1/runs/fail-job/events", params={"before_seq": 0}
    )
    assert bad_before.status_code == 400
    assert bad_before.json()["error"]["code"] == "invalid_query"
    both = client.get(
        "/api/v1/runs/fail-job/events",
        params={"after_seq": 0, "tail": "true"},
    )
    assert both.status_code == 400
    assert both.json()["error"]["code"] == "invalid_query"

    combo = client.post(
        "/api/v1/runs/fail-job/stages/parse/retry",
        params={"job": "parse", "mode": "all"},
    )
    assert combo.status_code == 400
    assert combo.json()["error"]["code"] == "invalid_retry_mode"
    missing_job = client.post(
        "/api/v1/runs/fail-job/stages/parse/retry", params={"job": "nope"}
    )
    assert missing_job.status_code == 404
    assert missing_job.json()["error"]["code"] == "job_not_found"
    accepted = client.post(
        "/api/v1/runs/fail-job/stages/parse/retry", params={"job": "parse"}
    )
    assert accepted.status_code == 202
    assert accepted.json()["command"]["stage"] == "parse"
    assert _wait_terminal(client, "fail-job")["status"] == "failed"
    _wait_commands_done(client, "fail-job")

    feed = client.get(
        "/api/v1/events", params={"run_id": "fail-job", "limit": 1}
    )
    cursor = feed.json()["next_cursor"]
    assert cursor is not None
    conflict = client.get(
        "/api/v1/events/stream", params={"tail": "true", "after": cursor}
    )
    assert conflict.status_code == 400
    assert conflict.json()["error"]["code"] == "invalid_query"
    tail_stream = client.get(
        "/api/v1/events/stream", params={"tail": "true", "timeout": 0}
    )
    assert tail_stream.status_code == 200
    assert tail_stream.headers["content-type"].startswith("text/event-stream")
