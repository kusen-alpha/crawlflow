"""FastAPI adapter exposing the control plane as a router."""

from collections.abc import Sequence
from enum import Enum
from typing import Annotated, Any, cast

from ..errors import FlowConfigError, RunExistsError, StateSerializationError
from .core import ControlError, ControlPlane
from .ui import ui_html


def build_router(
    *, control: ControlPlane, prefix: str = "/runs", tags: Sequence[str] | None = None
) -> Any:
    """Build an ``APIRouter``. Requires the ``crawlflow[fastapi]`` extra."""
    try:
        from fastapi import APIRouter, HTTPException, Query
        from pydantic import BaseModel
    except ImportError as error:
        raise RuntimeError(
            "crawlflow control plane requires the 'fastapi' extra: pip install 'crawlflow[fastapi]'"
        ) from error

    class InjectState(BaseModel):
        state: dict[str, Any]
        expected_version: int | None = None

    tag_list: list[str | Enum] = list(tags) if tags is not None else ["crawlflow"]
    router = APIRouter(prefix=prefix, tags=tag_list)

    def error_response(error: ControlError) -> HTTPException:
        return HTTPException(status_code=error.status_code, detail=str(error))

    @router.get("")
    def list_runs(
        status: str | None = None,
        label: Annotated[list[str] | None, Query()] = None,
        limit: int = 50,
    ) -> Any:
        labels: dict[str, str] | None = None
        if label:
            labels = {}
            for item in label:
                key, sep, value = item.partition(":")
                if not sep or not key:
                    raise HTTPException(
                        status_code=400,
                        detail="label filter must use 'key:value'",
                    )
                labels[key] = value
        try:
            return control.runs(status=status, labels=labels, limit=limit)
        except ControlError as error:
            raise error_response(error) from error

    @router.get("/{run_id}")
    def run_detail(run_id: str) -> Any:
        try:
            return control.run(run_id=run_id)
        except ControlError as error:
            raise error_response(error) from error

    @router.get("/{run_id}/stages")
    def run_stages(run_id: str) -> Any:
        try:
            return control.stages(run_id=run_id)
        except ControlError as error:
            raise error_response(error) from error

    @router.get("/{run_id}/events")
    def run_events(
        run_id: str, after_seq: int | None = None, limit: int = 500
    ) -> Any:
        try:
            return control.events(run_id=run_id, after_seq=after_seq, limit=limit)
        except ControlError as error:
            raise error_response(error) from error

    @router.post("/{run_id}/stages/{stage}/retry", status_code=202)
    def retry_stage(run_id: str, stage: str, mode: str | None = None) -> Any:
        try:
            return control.retry(run_id=run_id, stage=stage, mode=mode)
        except ControlError as error:
            raise error_response(error) from error

    @router.post("/{run_id}/pause", status_code=202)
    def pause_run(run_id: str) -> Any:
        try:
            return control.pause(run_id=run_id)
        except ControlError as error:
            raise error_response(error) from error

    @router.post("/{run_id}/resume", status_code=202)
    def resume_run(run_id: str) -> Any:
        try:
            return control.resume(run_id=run_id)
        except ControlError as error:
            raise error_response(error) from error

    @router.post("/{run_id}/cancel", status_code=202)
    def cancel_run(run_id: str) -> Any:
        try:
            return control.cancel(run_id=run_id)
        except ControlError as error:
            raise error_response(error) from error

    @router.patch("/{run_id}/state")
    def inject_state(run_id: str, body: InjectState) -> Any:
        try:
            return control.inject(
                run_id=run_id, state=dict(body.state), expected_version=body.expected_version
            )
        except ControlError as error:
            raise error_response(error) from error

    return router


def build_ui_router(*, prefix: str = "/ui", api_prefix: str = "/runs") -> Any:
    """Build the minimal built-in control console router. Requires FastAPI."""
    try:
        from fastapi import APIRouter
        from fastapi.responses import HTMLResponse
    except ImportError as error:
        raise RuntimeError(
            "crawlflow control console requires the 'fastapi' extra: "
            "pip install 'crawlflow[fastapi]'"
        ) from error

    router = APIRouter(prefix=prefix, include_in_schema=False)

    @router.get("", response_class=HTMLResponse)
    def control_console() -> str:
        return ui_html(api_prefix=api_prefix)

    return router


def build_app_router(
    *,
    app: Any,
    prefix: str = "/runs",
    ui_prefix: str | None = "/ui",
) -> Any:
    """Extend the control routes with flow listing, run start and the console."""
    try:
        from fastapi import APIRouter, HTTPException
        from pydantic import BaseModel, Field
    except ImportError as error:
        raise RuntimeError(
            "App.router() requires the 'fastapi' extra: pip install 'crawlflow[fastapi]'"
        ) from error

    # Defined here (not at module scope) so importing this module never
    # requires the optional dependency; no postponed annotations in this
    # file, so FastAPI can resolve the model class without module globals.
    class StartRun(BaseModel):
        flow: str
        run_id: str | None = None
        state: dict[str, Any] = Field(default_factory=dict)
        labels: dict[str, str] | None = None
        priority: int = 0
        delay: float = 0.0

    class SignalBody(BaseModel):
        payload: Any = None

    api = APIRouter()
    api.include_router(build_router(control=app.control, prefix=prefix))
    if ui_prefix is not None:
        api.include_router(build_ui_router(prefix=ui_prefix, api_prefix=prefix))

    def error_response(error: ControlError) -> HTTPException:
        return HTTPException(status_code=error.status_code, detail=str(error))

    @api.get("/flows")
    def list_flows() -> dict[str, list[str]]:
        return {"flows": app.flows()}

    @api.post(prefix, status_code=202)
    def start_run(body: StartRun) -> Any:
        try:
            snapshot = app.start(
                flow=body.flow,
                run_id=body.run_id,
                state=dict(body.state),
                labels=body.labels,
                priority=body.priority,
                delay=body.delay,
            )
        except FlowConfigError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except StateSerializationError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except (RunExistsError, RuntimeError) as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        return cast(dict[str, Any], app.control.run(run_id=snapshot.run_id))

    @api.post(prefix + "/{run_id}/signals/{name}", status_code=202)
    def signal_run(
        run_id: str, name: str, body: SignalBody | None = None
    ) -> Any:
        try:
            return app.control.signal(
                run_id=run_id,
                name=name,
                payload=body.payload if body is not None else None,
            )
        except ControlError as error:
            raise error_response(error) from error

    return api
