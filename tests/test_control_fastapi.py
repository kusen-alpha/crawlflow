from __future__ import annotations

import json
import sys
from typing import Any

import pytest
from helpers import chain

from crawlflow import App, ControlPlane, Flow, InMemoryStateStore, stage


def quick_flow() -> Flow[dict[str, Any]]:
    @stage(name="one")
    def one(ctx: Any) -> None:
        ctx.state["one"] = True

    return chain("quick", one)


class _RejectingCodec:
    """JSON codec that refuses one sentinel value.

    An HTTP body can never carry a non-JSON value, so the store's
    ``check_state`` would be unreachable from a real request. This codec makes
    ``StateSerializationError`` reachable over HTTP without touching src/.
    """

    def dumps(self, value: Any) -> str:
        text = json.dumps(value, default=str)
        if "not-serializable" in text:
            raise TypeError("rejected by the test codec")
        return text

    def loads(self, text: str) -> Any:
        return json.loads(text)


@pytest.fixture
def client(store: Any, failing_flow: Any) -> Any:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from crawlflow.control.fastapi import build_router

    flow, _ = failing_flow
    flow.build(store=store).run(run_id="r1")

    app = FastAPI()
    app.include_router(build_router(control=ControlPlane(store=store)))
    return TestClient(app)


def test_list_and_detail(client: Any) -> None:
    response = client.get("/runs")
    assert response.status_code == 200
    assert response.json()[0]["run_id"] == "r1"
    assert response.json()[0]["status"] == "failed"

    detail = client.get("/runs/r1")
    assert detail.status_code == 200
    assert [item["name"] for item in detail.json()["stages"]] == ["collect", "parse", "upload"]
    assert detail.json()["state"] == {"collected": True}

    stages = client.get("/runs/r1/stages")
    assert stages.status_code == 200
    assert len(stages.json()) == 3

    events = client.get("/runs/r1/events", params={"limit": 2})
    assert events.status_code == 200
    assert len(events.json()) == 2


def test_retry_endpoint(client: Any) -> None:
    first = client.post("/runs/r1/stages/parse/retry")
    assert first.status_code == 202
    assert first.json()["status"] == "pending"

    # the stage is pending now, so a second retry conflicts
    second = client.post("/runs/r1/stages/parse/retry")
    assert second.status_code == 409

    wrong_stage = client.post("/runs/r1/stages/collect/retry")
    assert wrong_stage.status_code == 409


def test_error_status_codes(client: Any) -> None:
    assert client.get("/runs/missing").status_code == 404
    assert client.post("/runs/missing/stages/parse/retry").status_code == 404
    assert client.get("/runs", params={"status": "exploded"}).status_code == 400
    assert client.get("/runs", params={"limit": 0}).status_code == 400


def test_cancel_endpoint(client: Any) -> None:
    assert client.post("/runs/missing/cancel").status_code == 404
    assert client.post("/runs/r1/cancel").status_code == 409


@pytest.fixture
def app_client() -> Any:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    store = InMemoryStateStore(codec=_RejectingCodec())
    app_obj = App(store=store, flows=[quick_flow()], workers=1, poll_interval=0.05)
    app_obj.open()
    try:
        api = FastAPI()
        api.include_router(app_obj.router())
        yield TestClient(api), app_obj
    finally:
        app_obj.close()


def test_missing_run_endpoints_answer_404(client: Any) -> None:
    assert client.get("/runs/missing/stages").status_code == 404
    assert client.get("/runs/missing/events").status_code == 404
    assert client.post("/runs/missing/resume").status_code == 404
    assert client.get("/runs/r1/events", params={"limit": 0}).status_code == 400



def test_resume_endpoint_rejects_a_failed_run(client: Any) -> None:
    assert client.post("/runs/r1/resume").status_code == 409


def test_build_router_without_fastapi(monkeypatch: pytest.MonkeyPatch) -> None:
    from crawlflow.control.fastapi import build_router

    # sys.modules[...] = None makes ``import fastapi`` raise ImportError without
    # uninstalling anything, and monkeypatch restores the real module afterwards.
    monkeypatch.setitem(sys.modules, "fastapi", None)

    with pytest.raises(RuntimeError, match="requires the 'fastapi' extra"):
        build_router(control=ControlPlane(store=InMemoryStateStore()))


def test_app_router_without_fastapi(monkeypatch: pytest.MonkeyPatch) -> None:
    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])

    monkeypatch.setitem(sys.modules, "fastapi", None)

    with pytest.raises(RuntimeError, match="requires the 'fastapi' extra"):
        app_obj.router()


def test_app_router_lists_flows_and_starts_runs(app_client: Any) -> None:
    client, _ = app_client

    flows = client.get("/flows")
    assert flows.status_code == 200
    assert flows.json() == {"flows": ["quick"]}

    started = client.post(
        "/runs", json={"flow": "quick", "run_id": "http-1", "state": {"n": 1}}
    )
    assert started.status_code == 202
    assert started.json()["run_id"] == "http-1"
    assert started.json()["state"]["n"] == 1


def test_app_router_start_errors(app_client: Any) -> None:
    client, _ = app_client

    unknown = client.post("/runs", json={"flow": "missing"})
    assert unknown.status_code == 404

    bad_state = client.post(
        "/runs",
        json={"flow": "quick", "run_id": "bad", "state": {"k": "not-serializable"}},
    )
    assert bad_state.status_code == 400
    assert "not serializable" in bad_state.json()["detail"]

    assert client.post("/runs", json={"flow": "quick", "run_id": "dup"}).status_code == 202
    assert client.post("/runs", json={"flow": "quick", "run_id": "dup"}).status_code == 409


def test_app_router_start_requires_an_open_app() -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app_obj = App(store=InMemoryStateStore(), flows=[quick_flow()])
    api = FastAPI()
    api.include_router(app_obj.router())

    response = TestClient(api).post("/runs", json={"flow": "quick"})

    assert response.status_code == 409
    assert "not open" in response.json()["detail"]


def test_app_router_serves_builtin_console(app_client: Any) -> None:
    client, _ = app_client

    response = client.get("/ui")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "crawlflow 控制台" in response.text
    assert 'const API_PREFIX = "/runs";' in response.text

    # A run whose id is "ui" still resolves under the /runs prefix.
    assert client.post("/runs", json={"flow": "quick", "run_id": "ui"}).status_code == 202
    detail = client.get("/runs/ui")
    assert detail.status_code == 200
    assert detail.json()["run_id"] == "ui"


def test_app_router_console_prefix_and_disable(app_client: Any) -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from crawlflow.control.fastapi import build_app_router

    _, app_obj = app_client
    api = FastAPI()
    api.include_router(
        build_app_router(app=app_obj, prefix="/jobs", ui_prefix="/console")
    )
    client = TestClient(api)
    page = client.get("/console")
    assert page.status_code == 200
    assert 'const API_PREFIX = "/jobs";' in page.text
    assert client.get("/ui").status_code == 404

    disabled = FastAPI()
    disabled.include_router(build_app_router(app=app_obj, prefix="/runs", ui_prefix=None))
    assert TestClient(disabled).get("/ui").status_code == 404


def test_build_ui_router_serves_page_and_requires_fastapi(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("fastapi")
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from crawlflow.control.fastapi import build_router, build_ui_router

    api = FastAPI()
    api.include_router(build_router(control=ControlPlane(store=InMemoryStateStore())))
    api.include_router(build_ui_router(api_prefix="/runs"))
    response = TestClient(api).get("/ui")
    assert response.status_code == 200
    assert "crawlflow 控制台" in response.text

    monkeypatch.setitem(sys.modules, "fastapi", None)
    with pytest.raises(RuntimeError, match="requires the 'fastapi' extra"):
        build_ui_router()
