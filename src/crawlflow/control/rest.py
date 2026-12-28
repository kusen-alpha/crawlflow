"""Versioned REST API for external platforms (requires the fastapi extra)."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping, Sequence
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, cast

from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from .. import __version__
from ..app import App
from ..errors import FlowConfigError, RunExistsError, StateSerializationError
from ..state import EventPosition, EventType, RunEvent, RunStatus
from .core import (
    ControlError,
    decode_event_cursor,
)
from .ui import ui_html

logger = logging.getLogger("crawlflow.rest")

_STREAM_BATCH = 100
_STREAM_POLL = 0.05
_MAX_TIMEOUT = 300.0
_TERMINAL_STATUSES = (
    RunStatus.SUCCEEDED,
    RunStatus.FAILED,
    RunStatus.CANCELLED,
)
_HTTP_ERROR_CODES = {
    400: "invalid_request",
    401: "unauthorized",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    409: "conflict",
    412: "precondition_failed",
    422: "invalid_request",
}

RunStatusValue = Literal[
    "queued",
    "running",
    "waiting",
    "paused",
    "succeeded",
    "failed",
    "cancelled",
]
StageStatusValue = Literal["pending", "running", "succeeded", "failed"]


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: Any = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


class HealthResponse(BaseModel):
    status: Literal["ok", "unavailable"]
    version: str
    app_open: bool


class RunSummary(BaseModel):
    run_id: str
    flow: str
    status: RunStatusValue
    created_at: datetime
    updated_at: datetime
    error: str | None
    labels: dict[str, str]
    priority: int


class JobSummary(BaseModel):
    name: str
    status: StageStatusValue
    attempts: int
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None


class StageSummary(BaseModel):
    name: str
    status: StageStatusValue
    visits: int
    started_at: datetime | None
    finished_at: datetime | None
    error: str | None
    jobs: list[JobSummary]


class WaitInfo(BaseModel):
    stage: str
    job: str | None
    name: str
    deadline: datetime | None
    created_at: datetime


class RunDetail(RunSummary):
    state: dict[str, Any]
    version: int
    stages: list[StageSummary]
    waits: list[WaitInfo]


class RunPage(BaseModel):
    items: list[RunSummary]
    limit: int
    has_more: bool
    next_cursor: str | None
    total: int


class RunStats(BaseModel):
    total: int
    by_status: dict[str, int]
    by_flow: dict[str, dict[str, int]]


class StageList(BaseModel):
    items: list[StageSummary]
    total: int


class EventOut(BaseModel):
    run_id: str
    seq: int
    type: str
    at: datetime
    stage: str | None
    data: dict[str, Any]


class EventPage(BaseModel):
    items: list[EventOut]
    limit: int
    has_more: bool
    next_after_seq: int | None


class EventFeed(BaseModel):
    items: list[EventOut]
    limit: int
    has_more: bool
    next_cursor: str | None


class CommandOut(BaseModel):
    id: str
    run_id: str
    stage: str | None
    kind: str
    status: str
    created_at: datetime
    claimed_at: datetime | None
    claimed_by: str | None
    done_at: datetime | None
    result: str | None
    due_at: datetime
    priority: int


class CommandPage(BaseModel):
    items: list[CommandOut]
    limit: int
    has_more: bool


class SignalRequest(BaseModel):
    payload: Any = None
    signal_id: str | None = Field(default=None, min_length=1)


class SignalReceipt(BaseModel):
    run_id: str
    name: str
    signal_id: str
    created: bool
    run: RunSummary


class RetryAccepted(BaseModel):
    command: CommandOut
    run: RunDetail


class StartRunRequest(BaseModel):
    flow: str = Field(min_length=1)
    run_id: str | None = Field(
        default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"
    )
    state: dict[str, Any] = Field(default_factory=dict)
    labels: dict[str, str] | None = None
    priority: int = 0
    delay: float = Field(default=0.0, ge=0)


class StatePatchRequest(BaseModel):
    state: dict[str, Any]
    expected_version: int | None = None


class JobRetryPlan(BaseModel):
    max_attempts: int
    backoff: float


class JobPlanItem(BaseModel):
    type: Literal["job"]
    name: str
    description: str | None = None
    timeout: float | None = None
    on_error: str
    is_async: bool
    retry: JobRetryPlan


class ParallelJobGroup(BaseModel):
    type: Literal["parallel"]
    max_workers: int | None
    executor: str
    jobs: list[JobPlanItem]


class StagePlan(BaseModel):
    name: str
    description: str | None = None
    jobs: list[
        Annotated[JobPlanItem | ParallelJobGroup, Field(discriminator="type")]
    ]


class StageNode(BaseModel):
    type: Literal["stage"]
    name: str
    description: str | None = None
    then: list[
        Annotated[StageNode | StageGroupNode, Field(discriminator="type")]
    ] = Field(default_factory=list)


class StageGroupNode(BaseModel):
    type: Literal["parallel"]
    max_workers: int | None
    executor: str
    items: list[
        Annotated[StageNode | StageGroupNode, Field(discriminator="type")]
    ] = Field(default_factory=list)


StageNode.model_rebuild()
StageGroupNode.model_rebuild()


class FlowSummary(BaseModel):
    name: str
    entry: str
    entry_executor: str
    stage_count: int


class FlowList(BaseModel):
    items: list[FlowSummary]
    total: int


class FlowDetail(BaseModel):
    name: str
    entry: str
    entry_executor: str
    stages: list[StagePlan]
    plan: Annotated[StageNode | StageGroupNode, Field(discriminator="type")]


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        details: Any = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details
        self.headers = headers


def _error_json(
    status_code: int,
    code: str,
    message: str,
    *,
    details: Any = None,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    error: dict[str, Any] = {"code": code, "message": message}
    if details is not None:
        error["details"] = details
    return JSONResponse(
        status_code=status_code, content={"error": error}, headers=headers
    )


class _RestRoute(APIRoute):
    def get_route_handler(
        self,
    ) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        original = super().get_route_handler()

        async def handler(request: Request) -> Response:
            try:
                return await original(request)
            except RequestValidationError as error:
                return _error_json(
                    400,
                    "invalid_request",
                    "request validation failed",
                    details=jsonable_encoder(error.errors()),
                )
            except ApiError as error:
                return _error_json(
                    error.status_code,
                    error.code,
                    error.message,
                    details=error.details,
                    headers=error.headers,
                )
            except ControlError as error:
                status = 412 if error.code == "version_conflict" else error.status_code
                return _error_json(status, error.code, str(error))
            except StarletteHTTPException as error:
                code = _HTTP_ERROR_CODES.get(error.status_code, "http_error")
                return _error_json(
                    error.status_code,
                    code,
                    str(error.detail),
                    headers=error.headers,
                )
            except Exception:  # noqa: BLE001 - uniform 500 envelope for clients
                logger.exception("unhandled REST API error")
                return _error_json(500, "internal_error", "internal server error")

        return handler


def _http_error_response(
    status_code: int, detail: Any, headers: Mapping[str, str] | None
) -> JSONResponse:
    code = _HTTP_ERROR_CODES.get(status_code, "http_error")
    return _error_json(status_code, code, str(detail), headers=headers)


def install_error_handlers(app: FastAPI) -> None:
    """Normalize host-level 404/405, validation and 500 responses to the API envelope."""

    async def http_handler(
        request: Request, error: StarletteHTTPException
    ) -> JSONResponse:
        return _http_error_response(error.status_code, error.detail, error.headers)

    async def validation_handler(
        request: Request, error: RequestValidationError
    ) -> JSONResponse:
        return _error_json(
            400,
            "invalid_request",
            "request validation failed",
            details=jsonable_encoder(error.errors()),
        )

    async def unhandled_handler(request: Request, error: Exception) -> JSONResponse:
        logger.exception("unhandled application error")
        return _error_json(500, "internal_error", "internal server error")

    app.add_exception_handler(StarletteHTTPException, cast(Any, http_handler))
    app.add_exception_handler(RequestValidationError, cast(Any, validation_handler))
    app.add_exception_handler(Exception, cast(Any, unhandled_handler))


def _iso(timestamp: float) -> datetime:
    return datetime.fromtimestamp(timestamp, tz=timezone.utc)


def _optional_iso(timestamp: float | None) -> datetime | None:
    if timestamp is None:
        return None
    return _iso(timestamp)


def _etag(version: int) -> str:
    return f'"{version}"'


def _run_summary(payload: Mapping[str, Any]) -> RunSummary:
    return RunSummary(
        run_id=payload["run_id"],
        flow=payload["flow_name"],
        status=payload["status"],
        created_at=_iso(payload["created_at"]),
        updated_at=_iso(payload["updated_at"]),
        error=payload["error"],
        labels=dict(payload["labels"]),
        priority=payload["priority"],
    )


def _job_out(payload: Mapping[str, Any]) -> JobSummary:
    return JobSummary(
        name=payload["name"],
        status=payload["status"],
        attempts=payload["attempts"],
        started_at=_optional_iso(payload["started_at"]),
        finished_at=_optional_iso(payload["finished_at"]),
        error=payload["error"],
    )


def _stage_out(payload: Mapping[str, Any]) -> StageSummary:
    return StageSummary(
        name=payload["name"],
        status=payload["status"],
        visits=payload["visits"],
        started_at=_optional_iso(payload["started_at"]),
        finished_at=_optional_iso(payload["finished_at"]),
        error=payload["error"],
        jobs=[_job_out(item) for item in payload["jobs"]],
    )


def _wait_out(payload: Mapping[str, Any]) -> WaitInfo:
    return WaitInfo(
        stage=payload["stage"],
        job=payload["job"],
        name=payload["name"],
        deadline=_optional_iso(payload["deadline"]),
        created_at=_iso(payload["created_at"]),
    )


def _run_detail(payload: Mapping[str, Any]) -> RunDetail:
    summary = _run_summary(payload)
    return RunDetail(
        **summary.model_dump(),
        state=dict(payload["state"]),
        version=payload["version"],
        stages=[_stage_out(item) for item in payload["stages"]],
        waits=[_wait_out(item) for item in payload["waits"]],
    )


def _event_out(payload: Mapping[str, Any]) -> EventOut:
    return EventOut(
        run_id=payload["run_id"],
        seq=payload["seq"],
        type=payload["type"],
        at=_iso(payload["at"]),
        stage=payload["stage"],
        data=dict(payload["data"]),
    )


def _event_out_from_event(event: RunEvent) -> EventOut:
    return _event_out(
        {
            "run_id": event.run_id,
            "seq": event.seq,
            "type": event.type.value,
            "at": event.at,
            "stage": event.stage,
            "data": event.data,
        }
    )


def _command_out(payload: Mapping[str, Any]) -> CommandOut:
    return CommandOut(
        id=payload["id"],
        run_id=payload["run_id"],
        stage=payload["stage"],
        kind=payload["kind"],
        status=payload["status"],
        created_at=_iso(payload["created_at"]),
        claimed_at=_optional_iso(payload["claimed_at"]),
        claimed_by=payload["claimed_by"],
        done_at=_optional_iso(payload["done_at"]),
        result=payload["result"],
        due_at=_iso(payload["due_at"]),
        priority=payload["priority"],
    )


def _signal_receipt(payload: Mapping[str, Any]) -> SignalReceipt:
    return SignalReceipt(
        run_id=payload["run_id"],
        name=payload["name"],
        signal_id=payload["signal_id"],
        created=payload["created"],
        run=_run_summary(payload["run"]),
    )


def _flow_detail(payload: Mapping[str, Any]) -> FlowDetail:
    return FlowDetail(
        name=payload["flow"],
        entry=payload["entry"],
        entry_executor=payload["entry_executor"],
        stages=[StagePlan.model_validate(item) for item in payload["stages"]],
        plan=payload["plan"],
    )


def _parse_labels(items: Sequence[str] | None) -> dict[str, str] | None:
    if not items:
        return None
    parsed: dict[str, str] = {}
    for item in items:
        key, sep, value = item.partition(":")
        if not sep or not key:
            raise ApiError(
                400, "invalid_labels", "label filter must use 'key:value'"
            )
        parsed[key] = value
    return parsed


def _parse_time(raw: str | None) -> float | None:
    if raw is None:
        return None
    try:
        value = float(raw)
    except ValueError:
        text = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError as error:
            raise ApiError(
                400, "invalid_query", f"invalid timestamp {raw!r}"
            ) from error
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    if not math.isfinite(value):
        raise ApiError(400, "invalid_query", f"invalid timestamp {raw!r}")
    return value


def _expected_version(if_match: str | None, body_version: int | None) -> int | None:
    if if_match is None:
        return body_version
    raw = if_match.strip()
    if raw == "*":
        return None
    if len(raw) >= 2 and raw.startswith('"') and raw.endswith('"'):
        raw = raw[1:-1]
    try:
        version = int(raw)
    except ValueError as error:
        raise ApiError(
            400, "invalid_precondition", "If-Match must be a run version ETag"
        ) from error
    if version < 1:
        raise ApiError(
            400, "invalid_precondition", "If-Match must be a run version ETag"
        )
    return version


def _validate_timeout(timeout: float) -> float:
    if not math.isfinite(timeout) or timeout < 0 or timeout > _MAX_TIMEOUT:
        raise ApiError(
            400, "invalid_query", f"timeout must be between 0 and {_MAX_TIMEOUT}"
        )
    return timeout


def _sse(event: RunEvent) -> str:
    data = _event_out_from_event(event).model_dump(mode="json")
    body = json.dumps(data, ensure_ascii=False)
    return f"id: {event.seq}\nevent: {event.type.value}\ndata: {body}\n\n"


def build_api_router(
    *,
    app: App,
    prefix: str = "/api/v1",
    auth: Callable[..., Any] | None = None,
    ui: bool | None = None,
    ui_prefix: str | None = "/ui",
) -> APIRouter:
    """Build the standard REST router. Requires the ``crawlflow[fastapi]`` extra."""
    error_responses: dict[int | str, dict[str, Any]] = {
        400: {"model": ErrorResponse},
        401: {"model": ErrorResponse},
        403: {"model": ErrorResponse},
        404: {"model": ErrorResponse},
        409: {"model": ErrorResponse},
        412: {"model": ErrorResponse},
        500: {"model": ErrorResponse},
    }
    router = APIRouter(prefix=prefix, route_class=_RestRoute)
    protected = APIRouter(route_class=_RestRoute, responses=error_responses)

    @router.get(
        "/health",
        response_model=HealthResponse,
        tags=["system"],
        summary="Service health",
    )
    def health(response: Response) -> HealthResponse:
        opened = app.is_open
        store_ok = True
        try:
            app.store.runs(limit=1)
        except Exception:  # noqa: BLE001 - any store failure means unavailable
            logger.exception("health check failed to read the state store")
            store_ok = False
        healthy = opened and store_ok
        if not healthy:
            response.status_code = 503
        return HealthResponse(
            status="ok" if healthy else "unavailable",
            version=__version__,
            app_open=opened,
        )

    @protected.get(
        "/flows", response_model=FlowList, tags=["flows"], summary="List registered flows"
    )
    def list_flows() -> FlowList:
        items: list[FlowSummary] = []
        for name in app.flows():
            payload = app._flow(name).plan.payload()
            items.append(
                FlowSummary(
                    name=name,
                    entry=payload["entry"],
                    entry_executor=payload["entry_executor"],
                    stage_count=len(payload["stages"]),
                )
            )
        return FlowList(items=items, total=len(items))

    @protected.get(
        "/flows/{flow_name}",
        response_model=FlowDetail,
        tags=["flows"],
        summary="Get a flow plan",
    )
    def get_flow(flow_name: str) -> FlowDetail:
        try:
            flow = app._flow(flow_name)
        except FlowConfigError as error:
            raise ApiError(404, "flow_not_found", str(error)) from error
        return _flow_detail(flow.plan.payload())

    @protected.post(
        "/runs",
        response_model=RunDetail,
        status_code=202,
        tags=["runs"],
        summary="Create and enqueue a run",
    )
    def create_run(body: StartRunRequest, response: Response) -> RunDetail:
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
            raise ApiError(404, "flow_not_found", str(error)) from error
        except StateSerializationError as error:
            raise ApiError(
                400, "state_not_serializable", str(error)
            ) from error
        except ValueError as error:
            raise ApiError(400, "invalid_request", str(error)) from error
        except RunExistsError as error:
            raise ApiError(
                409,
                "run_exists",
                str(error),
                details={
                    "run_id": body.run_id,
                    "location": f"{prefix}/runs/{body.run_id}",
                },
            ) from error
        except RuntimeError as error:
            raise ApiError(503, "app_unavailable", str(error)) from error
        detail = app.control.run(run_id=snapshot.run_id)
        response.headers["Location"] = f"{prefix}/runs/{snapshot.run_id}"
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.get(
        "/runs",
        response_model=RunPage,
        tags=["runs"],
        summary="List runs with server-side filtering and cursor pagination",
    )
    def list_runs(
        status: Annotated[list[str] | None, Query()] = None,
        flow: str | None = None,
        label: Annotated[list[str] | None, Query()] = None,
        created_after: str | None = None,
        created_before: str | None = None,
        updated_after: str | None = None,
        updated_before: str | None = None,
        q: str | None = None,
        q_field: str = "all",
        sort: str = "updated_at",
        order: str = "desc",
        cursor: str | None = None,
        limit: int = 50,
    ) -> RunPage:
        page = app.control.runs_page(
            statuses=status,
            flow=flow,
            labels=_parse_labels(label),
            created_after=_parse_time(created_after),
            created_before=_parse_time(created_before),
            updated_after=_parse_time(updated_after),
            updated_before=_parse_time(updated_before),
            q=q,
            q_field=q_field,
            sort=sort,
            order=order,
            cursor=cursor,
            limit=limit,
        )
        return RunPage(
            items=[_run_summary(item) for item in page["items"]],
            limit=page["limit"],
            has_more=page["has_more"],
            next_cursor=page["next_cursor"],
            total=page["total"],
        )

    @protected.get(
        "/runs/stats",
        response_model=RunStats,
        tags=["runs"],
        summary="Aggregate run counts by status and flow",
    )
    def run_stats(
        flow: str | None = None,
        label: Annotated[list[str] | None, Query()] = None,
        created_after: str | None = None,
        created_before: str | None = None,
        updated_after: str | None = None,
        updated_before: str | None = None,
        q: str | None = None,
        q_field: str = "all",
    ) -> RunStats:
        stats = app.control.runs_stats(
            flow=flow,
            labels=_parse_labels(label),
            created_after=_parse_time(created_after),
            created_before=_parse_time(created_before),
            updated_after=_parse_time(updated_after),
            updated_before=_parse_time(updated_before),
            q=q,
            q_field=q_field,
        )
        return RunStats(
            total=stats["total"],
            by_status=stats["by_status"],
            by_flow=stats["by_flow"],
        )

    @protected.get(
        "/runs/{run_id}",
        response_model=RunDetail,
        tags=["runs"],
        summary="Get a run snapshot with its ETag",
    )
    def get_run(run_id: str, response: Response) -> RunDetail:
        detail = app.control.run(run_id=run_id)
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.get(
        "/runs/{run_id}/stages",
        response_model=StageList,
        tags=["runs"],
        summary="List run stages",
    )
    def list_run_stages(run_id: str) -> StageList:
        items = [_stage_out(item) for item in app.control.stages(run_id=run_id)]
        return StageList(items=items, total=len(items))

    @protected.get(
        "/runs/{run_id}/events",
        response_model=EventPage,
        tags=["events"],
        summary="List run events with forward, older, or tail cursors",
    )
    def list_run_events(
        run_id: str,
        after_seq: int | None = None,
        before_seq: int | None = None,
        tail: bool = False,
        limit: int = 50,
    ) -> EventPage:
        page = app.control.events_page(
            run_id=run_id,
            after_seq=after_seq,
            before_seq=before_seq,
            tail=tail,
            limit=limit,
        )
        return EventPage(
            items=[_event_out(item) for item in page["items"]],
            limit=page["limit"],
            has_more=page["has_more"],
            next_after_seq=page["next_after_seq"],
        )

    @protected.get(
        "/runs/{run_id}/commands",
        response_model=CommandPage,
        tags=["commands"],
        summary="List commands issued for a run",
    )
    def list_run_commands(run_id: str, limit: int = 100) -> CommandPage:
        page = app.control.commands_page(run_id=run_id, limit=limit)
        return CommandPage(
            items=[_command_out(item) for item in page["items"]],
            limit=page["limit"],
            has_more=page["has_more"],
        )

    @protected.post(
        "/runs/{run_id}/pause",
        response_model=RunDetail,
        status_code=202,
        tags=["runs"],
        summary="Pause a running run",
    )
    def pause_run(
        run_id: str,
        response: Response,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> RunDetail:
        app.control.pause(
            run_id=run_id, expected_version=_expected_version(if_match, None)
        )
        detail = app.control.run(run_id=run_id)
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.post(
        "/runs/{run_id}/resume",
        response_model=RunDetail,
        status_code=202,
        tags=["runs"],
        summary="Resume a paused or cancelled run",
    )
    def resume_run(
        run_id: str,
        response: Response,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> RunDetail:
        app.control.resume(
            run_id=run_id, expected_version=_expected_version(if_match, None)
        )
        detail = app.control.run(run_id=run_id)
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.post(
        "/runs/{run_id}/cancel",
        response_model=RunDetail,
        status_code=202,
        tags=["runs"],
        summary="Cancel a queued, running, waiting or paused run",
    )
    def cancel_run(
        run_id: str,
        response: Response,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> RunDetail:
        app.control.cancel(
            run_id=run_id, expected_version=_expected_version(if_match, None)
        )
        detail = app.control.run(run_id=run_id)
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.post(
        "/runs/{run_id}/stages/{stage}/retry",
        response_model=RetryAccepted,
        status_code=202,
        tags=["runs"],
        summary="Retry a failed stage",
    )
    def retry_stage(
        run_id: str,
        stage: str,
        response: Response,
        mode: str | None = None,
        job: str | None = None,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> RetryAccepted:
        command = app.control.retry(
            run_id=run_id,
            stage=stage,
            mode=mode,
            job=job,
            expected_version=_expected_version(if_match, None),
        )
        detail = app.control.run(run_id=run_id)
        response.headers["ETag"] = _etag(detail["version"])
        return RetryAccepted(
            command=_command_out(command), run=_run_detail(detail)
        )

    @protected.patch(
        "/runs/{run_id}/state",
        response_model=RunDetail,
        tags=["runs"],
        summary="Merge keys into a run's state",
    )
    def patch_state(
        run_id: str,
        body: StatePatchRequest,
        response: Response,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> RunDetail:
        detail = app.control.inject(
            run_id=run_id,
            state=dict(body.state),
            expected_version=_expected_version(if_match, body.expected_version),
        )
        response.headers["ETag"] = _etag(detail["version"])
        return _run_detail(detail)

    @protected.post(
        "/runs/{run_id}/signals/{name}",
        response_model=SignalReceipt,
        status_code=202,
        tags=["signals"],
        summary="Deliver a signal to a run",
    )
    def send_signal(
        run_id: str,
        name: str,
        body: SignalRequest | None = None,
        idempotency_key: Annotated[
            str | None, Header(alias="Idempotency-Key")
        ] = None,
    ) -> SignalReceipt:
        request = body if body is not None else SignalRequest()
        signal_id = (
            request.signal_id
            if request.signal_id is not None
            else idempotency_key
        )
        receipt = app.control.signal_receipt(
            run_id=run_id,
            name=name,
            payload=request.payload,
            signal_id=signal_id,
        )
        return _signal_receipt(receipt)

    @protected.delete(
        "/runs/{run_id}",
        status_code=204,
        tags=["runs"],
        summary="Delete a terminal run and its history",
    )
    def delete_run(
        run_id: str,
        if_match: Annotated[str | None, Header(alias="If-Match")] = None,
    ) -> Response:
        app.control.delete(
            run_id=run_id, expected_version=_expected_version(if_match, None)
        )
        return Response(status_code=204)

    @protected.get(
        "/events",
        response_model=EventFeed,
        tags=["events"],
        summary="List events across runs with an opaque cursor",
    )
    def list_events(
        run_id: str | None = None,
        event_type: Annotated[list[str] | None, Query(alias="type")] = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> EventFeed:
        feed = app.control.events_feed(
            cursor=cursor, run_id=run_id, types=event_type, limit=limit
        )
        return EventFeed(
            items=[_event_out(item) for item in feed["items"]],
            limit=feed["limit"],
            has_more=feed["has_more"],
            next_cursor=feed["next_cursor"],
        )

    @protected.get(
        "/runs/{run_id}/events/stream",
        tags=["events"],
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}},
        summary="Stream a run's events with SSE",
    )
    async def stream_run_events(
        run_id: str, after_seq: int = 0, timeout: float = 30.0
    ) -> StreamingResponse:
        if after_seq < 0:
            raise ApiError(400, "invalid_query", "after_seq must be >= 0")
        window = _validate_timeout(timeout)
        app.control.events_page(run_id=run_id, after_seq=after_seq, limit=1)
        return StreamingResponse(
            _run_event_stream(run_id, after_seq, window),
            media_type="text/event-stream",
            headers=_SSE_HEADERS,
        )

    @protected.get(
        "/events/stream",
        tags=["events"],
        response_class=StreamingResponse,
        responses={200: {"content": {"text/event-stream": {}}}},
        summary="Stream events across runs with SSE",
    )
    async def stream_events(
        run_id: str | None = None,
        event_type: Annotated[list[str] | None, Query(alias="type")] = None,
        after: str | None = None,
        tail: bool = False,
        timeout: float = 30.0,
    ) -> StreamingResponse:
        window = _validate_timeout(timeout)
        if tail and after is not None:
            raise ApiError(400, "invalid_query", "after and tail cannot be combined")
        position = decode_event_cursor(after) if after is not None else None
        if tail:
            position = app.store.last_event_position()
        parsed_types: tuple[EventType, ...] | None = None
        if event_type is not None:
            parsed: list[EventType] = []
            for value in event_type:
                try:
                    parsed.append(EventType(value))
                except ValueError as error:
                    raise ApiError(
                        400, "invalid_event_type", f"invalid event type {value!r}"
                    ) from error
            parsed_types = tuple(parsed)
        return StreamingResponse(
            _global_event_stream(position, run_id, parsed_types, window),
            media_type="text/event-stream",
            headers=_SSE_HEADERS,
        )

    async def _run_event_stream(
        run_id: str, after_seq: int, timeout: float
    ) -> AsyncIterator[str]:
        cursor = after_seq
        deadline = time.monotonic() + timeout
        while True:
            batch = app.store.events(
                run_id=run_id, after_seq=cursor, limit=_STREAM_BATCH
            )
            for event in batch:
                cursor = event.seq
                yield _sse(event)
            if len(batch) == _STREAM_BATCH:
                continue
            snapshot = app.store.snapshot(run_id=run_id, include_state=False)
            if snapshot is None or snapshot.status in _TERMINAL_STATUSES:
                return
            if time.monotonic() >= deadline:
                return
            await asyncio.sleep(_STREAM_POLL)

    async def _global_event_stream(
        after: EventPosition | None,
        run_id: str | None,
        types: tuple[EventType, ...] | None,
        timeout: float,
    ) -> AsyncIterator[str]:
        cursor = after
        deadline = time.monotonic() + timeout
        while True:
            batch = app.store.all_events(
                after=cursor,
                run_id=run_id,
                types=types,
                limit=_STREAM_BATCH,
            )
            for event in batch:
                cursor = EventPosition(
                    at=event.at, run_id=event.run_id, seq=event.seq
                )
                yield _sse(event)
            if len(batch) == _STREAM_BATCH:
                continue
            if time.monotonic() >= deadline:
                return
            await asyncio.sleep(_STREAM_POLL)

    dependencies = [Depends(auth)] if auth is not None else []
    router.include_router(protected, dependencies=dependencies)
    enabled = app._ui if ui is None else ui
    if not enabled or ui_prefix is None:
        return router
    console_prefix = ui_prefix
    ui_router = APIRouter(prefix=console_prefix, include_in_schema=False)

    @ui_router.get("", response_class=HTMLResponse)
    def control_console() -> str:
        return ui_html(api_prefix=prefix, ui_prefix=console_prefix)

    root = APIRouter()
    root.include_router(router)
    root.include_router(ui_router, dependencies=dependencies)
    return root


_SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "X-Accel-Buffering": "no",
}
