from __future__ import annotations

import json
import os
import socket
import threading
import time
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from helpers import chain, stage

from crawlflow import App, InMemoryStateStore

pytest.importorskip("playwright.sync_api")


@dataclass
class ConsoleServer:
    base_url: str
    app: App
    succeeded_run: str
    failed_run: str


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_run(base_url: str, runs_prefix: str, run_id: str, timeout: float = 8.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with urllib.request.urlopen(f"{base_url}{runs_prefix}/{run_id}") as response:
            data: dict[str, Any] = json.load(response)
        if data["status"] in {"succeeded", "failed"}:
            return data
        time.sleep(0.05)
    raise AssertionError(f"run {run_id} did not finish in time")


def _build_flows() -> tuple[Any, Any]:
    @stage(name="collect")
    def collect(ctx: Any) -> None:
        """从数据源采集原始数据。"""
        ctx.state["collected"] = True

    @stage(name="finish")
    def finish(ctx: Any) -> None:
        """写入完成标记。"""
        ctx.state["finished"] = True

    @stage(name="verify")
    def verify(ctx: Any) -> None:
        """校验结果，失败时抛出错误。"""
        raise RuntimeError("boom")

    return chain("demo", collect, finish), chain("flaky", verify)


@pytest.fixture(scope="module")
def console_server() -> Iterator[ConsoleServer]:
    pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    from fastapi import FastAPI

    demo_flow, flaky_flow = _build_flows()
    app = App(
        store=InMemoryStateStore(),
        flows=[demo_flow, flaky_flow],
        workers=2,
        poll_interval=0.05,
        ui=True,
    )
    app.open()
    api = FastAPI()
    api.include_router(app.api_router(prefix="/api/v1", ui=True))
    runs_prefix = "/api/v1/runs"
    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(api, host="127.0.0.1", port=port, log_level="warning"))
    server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not server.started and time.monotonic() < deadline:
        time.sleep(0.02)
    if not server.started:
        raise AssertionError("console server did not start")

    base_url = f"http://127.0.0.1:{port}"
    succeeded = app.start(flow="demo", run_id="visual-demo", labels={"env": "prod", "team": "data"})
    failed = app.start(flow="flaky", run_id="visual-flaky")
    try:
        _wait_run(base_url, runs_prefix, succeeded.run_id)
        _wait_run(base_url, runs_prefix, failed.run_id)
        yield ConsoleServer(base_url, app, succeeded.run_id, failed.run_id)
    finally:
        server.should_exit = True
        thread.join(timeout=5)
        app.close()
        if thread.is_alive():
            thread.join(timeout=5)


def _cached_chromium() -> str | None:
    root = Path(os.environ.get("LOCALAPPDATA", "")) / "ms-playwright"
    patterns = (
        "chromium-*/chrome-win64/chrome.exe",
        "chromium_headless_shell-*/chrome-headless-shell-win64/chrome-headless-shell.exe",
    )
    for pattern in patterns:
        matches = sorted(root.glob(pattern))
        if matches:
            return str(matches[-1])
    return None


@pytest.fixture(scope="module")
def browser() -> Iterator[Any]:
    sync_api = pytest.importorskip("playwright.sync_api")
    playwright = sync_api.sync_playwright().start()
    try:
        try:
            instance = playwright.chromium.launch()
        except Exception:
            executable = _cached_chromium()
            if executable is None:
                pytest.skip("Playwright Chromium is not installed")
            instance = playwright.chromium.launch(executable_path=executable)
        yield instance
        instance.close()
    finally:
        playwright.stop()


def test_desktop_visual_states(console_server: ConsoleServer, browser: Any) -> None:
    context = browser.new_context(viewport={"width": 1440, "height": 900})
    page = context.new_page()
    errors: list[str] = []
    page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error" else None)
    page.on("pageerror", lambda err: errors.append(str(err)))
    try:
        page.goto(f"{console_server.base_url}/ui#/runs")
        page.wait_for_selector("#runs-body tr")
        assert page.locator(".stat-card").count() == 5
        assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

        dark_bg = page.evaluate("getComputedStyle(document.body).backgroundColor")
        page.click("#theme-toggle")
        page.wait_for_function("document.documentElement.dataset.theme === 'light'")
        light_bg = page.evaluate("getComputedStyle(document.body).backgroundColor")
        assert dark_bg != light_bg
        assert page.evaluate("localStorage.getItem('crawlflow-ui-theme')") == "light"
        page.reload()
        page.wait_for_selector("#runs-body tr")
        assert page.evaluate("document.documentElement.dataset.theme") == "light"

        page.goto(f"{console_server.base_url}/ui#/flows")
        page.wait_for_selector("#flow-cards .flow-card")
        assert page.locator("#flow-cards .flow-card").count() == 2
        page.goto(f"{console_server.base_url}/ui#/flows/demo")
        page.wait_for_selector("#flow-graph-wrap svg")
        flow_box = page.locator("#flow-graph-wrap svg").bounding_box()
        assert flow_box is not None and flow_box["width"] > 200

        page.goto(f"{console_server.base_url}/ui#/runs/{console_server.failed_run}")
        page.wait_for_selector("#run-graph-wrap svg")
        assert page.locator("#run-controls-card").is_hidden()
        assert page.locator("#retry-mode-wrap").is_visible()
        assert page.locator("#d-error").is_visible()
        assert page.locator("#d-stages .error-box").count() == 0
        kept = page.evaluate(
            """async () => {
              const svg = document.querySelector('#run-graph-wrap svg');
              const stage = document.querySelector('#d-stages .stage-item');
              svg.__probe = 'kept';
              stage.__probe = 'kept';
              await refreshAll();
              return document.querySelector('#run-graph-wrap svg') === svg
                && document.querySelector('#d-stages .stage-item') === stage;
            }"""
        )
        assert kept is True
        assert not errors, errors
    finally:
        context.close()


def test_mobile_table_layout(console_server: ConsoleServer, browser: Any) -> None:
    context = browser.new_context(viewport={"width": 390, "height": 844})
    page = context.new_page()
    try:
        page.goto(f"{console_server.base_url}/ui#/runs")
        page.wait_for_selector("#runs-body tr")
        assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
        assert (
            page.evaluate("getComputedStyle(document.querySelector('#runs-table thead')).display")
            == "none"
        )
        assert (
            page.evaluate("getComputedStyle(document.querySelector('#runs-body tr')).display")
            == "block"
        )
        assert page.locator("#runs-body td[data-label='状态']").count() >= 2
        assert page.locator("#runs-body td[data-label='更新时间']").count() >= 2
    finally:
        context.close()


def test_modal_focus_trap_and_inert(console_server: ConsoleServer, browser: Any) -> None:
    context = browser.new_context(viewport={"width": 1440, "height": 900})
    page = context.new_page()
    try:
        page.goto(f"{console_server.base_url}/ui#/flows")
        trigger = page.locator("[data-start-flow='demo']")
        trigger.wait_for()
        trigger.focus()
        trigger.click()
        page.wait_for_selector("#start-modal:not(.hidden)")
        assert page.evaluate("document.getElementById('app').inert") is True
        assert page.locator("#start-flow-label").is_hidden()
        assert page.locator("#start-flow-fixed").is_visible()
        assert page.locator("#start-flow-name").inner_text() == "demo"
        assert page.evaluate("document.activeElement.id") == "start-state"

        page.locator("#start-form button[type='submit']").focus()
        page.keyboard.press("Tab")
        assert page.evaluate("document.activeElement.id") == "start-close"
        page.keyboard.press("Shift+Tab")
        submit_focused = page.evaluate(
            "document.activeElement.matches('#start-form button[type=submit]')"
        )
        assert submit_focused is True

        page.keyboard.press("Escape")
        assert page.locator("#start-modal").is_hidden()
        assert page.evaluate("document.getElementById('app').inert") is False
        assert page.evaluate("document.activeElement.dataset.startFlow") == "demo"
    finally:
        context.close()


def test_flow_context_start_and_filter_url(console_server: ConsoleServer, browser: Any) -> None:
    context = browser.new_context(viewport={"width": 1440, "height": 900})
    page = context.new_page()
    try:
        page.goto(f"{console_server.base_url}/ui#/runs")
        page.wait_for_selector("#runs-body tr")

        page.click("#runs-start")
        page.wait_for_selector("#start-modal:not(.hidden)")
        assert page.locator("#start-flow-label").is_visible()
        assert page.locator("#start-flow-fixed").is_hidden()
        assert page.evaluate("document.activeElement.id") == "start-flow"
        options = page.locator("#start-flow option").all_inner_texts()
        assert "demo" in options and "flaky" in options
        page.keyboard.press("Escape")

        page.select_option("#status-filter", "failed")
        assert page.evaluate("location.hash") == "#/runs?status=failed"
        page.reload()
        page.wait_for_selector("#runs-body tr")
        assert page.locator("#status-filter").input_value() == "failed"
        assert page.locator("#runs-body tr").count() == 1

        page.goto(f"{console_server.base_url}/ui#/flows/demo")
        page.wait_for_selector("#flow-graph-wrap svg")
        assert page.locator("#flow-detail .page-head a.btn").count() == 0
        page.click("#f-start")
        page.wait_for_selector("#start-modal:not(.hidden)")
        assert page.locator("#start-flow-fixed").is_visible()
        assert page.locator("#start-flow-name").inner_text() == "demo"
        assert page.locator("#start-flow-label").is_hidden()
    finally:
        context.close()


def test_console_live_search_bulk_and_detail_features(
    console_server: ConsoleServer, browser: Any
) -> None:
    context = browser.new_context(viewport={"width": 1440, "height": 900})
    page = context.new_page()
    errors: list[str] = []
    page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error" else None)
    page.on("pageerror", lambda err: errors.append(str(err)))
    base = console_server.base_url
    try:
        page.goto(f"{base}/ui#/runs")
        page.wait_for_selector("#runs-body tr")
        assert "失败" in page.title()
        assert "共 2 条" in page.locator("#runs-page-info").inner_text()

        console_server.app.start(flow="demo", run_id="visual-live")
        page.wait_for_function(
            "document.querySelector('#runs-body').innerText.includes('visual-live')",
            timeout=8000,
        )
        live = _wait_run(base, "/api/v1/runs", "visual-live")
        assert live["status"] == "succeeded"

        page.fill("#run-search", "visual-flaky")
        page.wait_for_function(
            "document.querySelectorAll('#runs-body tr').length === 1", timeout=5000
        )
        assert "q=visual-flaky" in page.evaluate("location.hash")
        assert "visual-flaky" in page.locator("#runs-body").inner_text()
        page.reload()
        page.wait_for_selector("#runs-body tr")
        assert page.locator("#run-search").input_value() == "visual-flaky"
        assert page.locator("#runs-body tr").count() == 1
        page.click("#clear-filters")
        page.wait_for_function(
            "document.querySelectorAll('#runs-body tr').length === 3", timeout=5000
        )
        assert page.evaluate("location.hash") == "#/runs"

        page.click(".stat-card[data-key='failed']")
        page.wait_for_function(
            "document.querySelectorAll('#runs-body tr').length === 1", timeout=5000
        )
        assert "status=failed" in page.evaluate("location.hash")
        page.click(".stat-card[data-key='failed']")
        page.wait_for_function(
            "document.querySelectorAll('#runs-body tr').length === 3", timeout=5000
        )
        assert page.evaluate("location.hash") == "#/runs"

        page.goto(f"{base}/ui#/flows")
        page.wait_for_selector("#flow-cards .flow-card")
        assert page.locator("#flow-cards .flow-card").count() == 2
        page.fill("#flow-search", "demo")
        page.wait_for_function(
            "document.querySelectorAll('#flow-cards .flow-card').length === 1",
            timeout=5000,
        )
        page.fill("#flow-search", "no-such-flow")
        page.wait_for_function(
            "document.querySelectorAll('#flow-cards .flow-card').length === 0",
            timeout=5000,
        )
        assert page.locator("#flows-empty-title").inner_text() == "没有匹配的 Flow"
        page.fill("#flow-search", "")
        page.wait_for_function(
            "document.querySelectorAll('#flow-cards .flow-card').length === 2",
            timeout=5000,
        )

        page.goto(f"{base}/ui#/flows/demo")
        page.wait_for_selector("#flow-graph-wrap svg")
        page.wait_for_selector("#flow-runs table")
        assert page.locator("#flow-runs tbody tr").count() >= 2

        page.goto(f"{base}/ui#/runs/{console_server.failed_run}")
        page.wait_for_selector("#run-graph-wrap svg")
        page.wait_for_selector("#d-commands-card:not(.hidden)")
        assert page.locator("#d-commands-list .command-row").count() >= 1
        assert page.locator("#copy-run-snapshot").is_visible()
        assert page.locator("#copy-events").is_visible()
        page.wait_for_selector("#d-stages .job-row button")
        assert page.locator("#d-stages .job-row button").inner_text() == "重试 Job"

        page.goto(f"{base}/ui#/runs")
        page.wait_for_selector("#runs-body tr")
        live_row = page.locator("#runs-body tr", has_text="visual-live")
        live_row.locator("input[type=checkbox]").check()
        page.wait_for_selector("#runs-bulk:not(.hidden)")
        assert page.locator("#runs-bulk-info").inner_text() == "已选 1 项"
        page.click("#runs-bulk-delete")
        page.wait_for_selector("#confirm-modal:not(.hidden)")
        page.click("#confirm-ok")
        page.wait_for_function(
            "!document.querySelector('#runs-body').innerText.includes('visual-live')",
            timeout=8000,
        )

        page.goto(f"{base}/ui#/runs/{console_server.succeeded_run}")
        page.wait_for_selector("#run-graph-wrap svg")
        page.wait_for_selector("#btn-delete-run:not(.hidden)")
        page.click("#btn-delete-run")
        page.wait_for_selector("#confirm-modal:not(.hidden)")
        page.click("#confirm-ok")
        page.wait_for_function("location.hash === '#/runs'", timeout=5000)
        page.wait_for_function(
            "!document.querySelector('#runs-body').innerText.includes('visual-demo')",
            timeout=5000,
        )

        page.select_option("#refresh-interval", "0")
        page.wait_for_function(
            "document.querySelector('#updated').textContent === '已暂停刷新'",
            timeout=5000,
        )
        page.select_option("#refresh-interval", "2")
        page.wait_for_function(
            "document.querySelector('#updated').textContent.includes('更新于')",
            timeout=5000,
        )
        assert not errors, errors
    finally:
        context.close()


def test_flow_topology_node_details_and_docstrings(
    console_server: ConsoleServer, browser: Any
) -> None:
    context = browser.new_context(viewport={"width": 1440, "height": 900})
    page = context.new_page()
    errors: list[str] = []
    page.on("console", lambda msg: errors.append(msg.text) if msg.type == "error" else None)
    page.on("pageerror", lambda err: errors.append(str(err)))
    base = console_server.base_url
    try:
        page.goto(f"{base}/ui#/flows/demo")
        page.wait_for_selector("#flow-graph-wrap svg")
        side = page.locator("#flow-topology-side")
        assert side.is_visible()
        assert "点击节点查看详情" in side.inner_text()

        page.locator(
            "#flow-graph-wrap g.topo-cluster[data-stage='collect'] text.topo-stage-name"
        ).click()
        page.wait_for_function(
            "document.querySelector('#flow-topology-side .side-tag')?.textContent === '入口 Stage'",
            timeout=5000,
        )
        side_text = side.inner_text()
        assert "入口 Stage" in side_text
        assert "Stage 1 / 2" in side_text
        assert "后续 Stage：finish" in side_text
        assert side.locator(".side-job-btn").count() == 1

        page.click("#flow-graph-wrap g.tjob[data-stage='collect'][data-job='collect']")
        page.wait_for_function(
            "document.querySelector('#flow-topology-side .side-tag')?.textContent === 'Job'",
            timeout=5000,
        )
        job_text = side.inner_text()
        assert side.locator("h3").inner_text() == "collect"
        assert "所属 Stage" in job_text
        assert "串行步骤" in job_text
        assert "sync" in job_text
        assert "不重试" in job_text
        assert "中断（abort）" in job_text
        assert "从数据源采集原始数据。" in job_text
        assert "g.tjob.selected[data-job='collect']" in page.content() or page.locator(
            "#flow-graph-wrap g.tjob.selected[data-job='collect']"
        ).count() == 1

        page.locator(
            "#flow-graph-wrap g.topo-cluster[data-stage='finish'] text.topo-stage-name"
        ).click()
        page.wait_for_function(
            "document.querySelector('#flow-topology-side h3')?.textContent === 'finish' && "
            "document.querySelector('#flow-topology-side .side-tag')?.textContent === 'Stage'",
            timeout=5000,
        )
        side.locator(".side-job-btn").click()
        page.wait_for_function(
            "document.querySelector('#flow-topology-side .side-tag')?.textContent === 'Job'",
            timeout=5000,
        )
        assert "写入完成标记。" in side.inner_text()

        page.goto(f"{base}/ui#/flows")
        page.wait_for_selector("#flow-cards .flow-card")
        page.goto(f"{base}/ui#/flows/demo")
        page.wait_for_selector("#flow-graph-wrap svg")
        assert "点击节点查看详情" in side.inner_text()
        assert not errors, errors
    finally:
        context.close()
