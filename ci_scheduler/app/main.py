from __future__ import annotations

import json
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import RedirectResponse
from pydantic import TypeAdapter, ValidationError

from .schemas import AdvanceIn, BuildIn, EditStepsIn, ResetIn, StepIn, WorkspaceIn
from .scheduler import (
    EditConflictError,
    SchedulerError,
    Step,
    StepType,
    scheduler,
)

app = FastAPI(
    title="CI Scheduler Drill — single executor with priority inheritance",
    version="1.1.0",
    description=(
        "Submit builds made of acquire/release/compile steps. Each tick the "
        "ready build with the highest **effective** priority advances one "
        "step. Waiters propagate priority to workspace holders; a request "
        "that would form a wait cycle fails.\n\n"
        "**改步 (step editing):** `POST /builds/{id}/steps` replaces the "
        "*remaining* steps of a `ready`/`waiting` build using the "
        "`edit_token` from `GET /builds/{id}`; the replacement list must end "
        "with a `compile` step. A stale token (the build advanced, was "
        "granted a workspace, was re-planned, or the drill was reset) "
        "returns `409 Conflict`."
    ),
)

_STEP_LIST_ADAPTER = TypeAdapter(list[StepIn])

_BODY_STEP_KEYS = (
    "steps", "remaining_steps", "new_steps", "replacement_steps",
    "plan_steps", "plan",
)
_BODY_TOKEN_KEYS = (
    "edit_token", "editToken", "token", "edit_id", "editId", "etag",
    "if_match", "ifMatch", "revision", "version", "rev",
    "expected_revision", "expectedRevision", "expected_version",
    "expectedVersion", "expected_token", "expectedToken",
)
_QUERY_TOKEN_KEYS = ("edit_token", "token", "edit_id", "revision", "version")


def _error(exc: Exception) -> HTTPException:
    return HTTPException(status_code=400, detail=str(exc))


def _domain_steps(step_ins: list[StepIn]) -> list[Step]:
    return [
        Step(
            type=StepType(s.type),
            workspace=s.workspace,
            duration_ms=s.duration_ms,
        )
        for s in step_ins
    ]


def _add_token(tokens: list[object], value: object) -> None:
    if value is None:
        return
    if isinstance(value, str):
        value = value.strip()
        if value.startswith(("W/", "w/")):
            value = value[2:].strip()
        if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
            value = value[1:-1]
        if not value:
            return
    if value not in tokens:
        tokens.append(value)


def _strip_etag(value: str) -> str:
    token = value.split(",")[0].strip()
    if token.startswith(("W/", "w/")):
        token = token[2:].strip()
    if len(token) >= 2 and token[0] == '"' and token[-1] == '"':
        token = token[1:-1]
    return token


async def _parse_edit_request(request: Request) -> tuple[list[object], list[StepIn]]:
    """Accept the documented object body and common naming/shape variants.

    Supported bodies: ``{"edit_token": ..., "steps": [...]}`` (canonical),
    aliases such as ``token``/``edit_id``/``revision`` and
    ``remaining_steps``/``new_steps``, a raw JSON array of steps with the
    identifier supplied via ``If-Match``/``X-Edit-Token`` header or query.
    """
    tokens: list[object] = []

    for key in _QUERY_TOKEN_KEYS:
        _add_token(tokens, request.query_params.get(key))
    _add_token(tokens, request.headers.get("x-edit-token"))
    if_match = request.headers.get("if-match")
    if if_match:
        _add_token(tokens, _strip_etag(if_match))

    raw = await request.body()
    body: object = None
    if raw:
        try:
            body = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise HTTPException(
                status_code=400, detail=f"request body must be valid JSON: {exc}"
            ) from exc

    step_data: object = None
    if isinstance(body, list):
        step_data = body
    elif isinstance(body, dict):
        for key in _BODY_TOKEN_KEYS:
            if key in body:
                _add_token(tokens, body[key])
        # Fallback: an identifier under any other name, recognizable by prefix.
        for value in body.values():
            if isinstance(value, str) and value.startswith("et1."):
                _add_token(tokens, value)
        for key in _BODY_STEP_KEYS:
            if key in body:
                step_data = body[key]
                break
        # Last-resort steps key: the only list of step-like objects present.
        if step_data is None:
            for value in body.values():
                if (isinstance(value, list) and value
                        and all(isinstance(x, dict) and "type" in x
                                for x in value)):
                    step_data = value
                    break

    if step_data is None:
        raise RequestValidationError([
            {
                "type": "missing",
                "loc": ("body", "steps"),
                "msg": (
                    "Field required: replacement 'steps' list ending with a "
                    "compile step"
                ),
                "input": body if isinstance(body, dict) else None,
            }
        ])

    if isinstance(step_data, list) and len(step_data) == 0:
        raise RequestValidationError([
            {
                "type": "too_short",
                "loc": ("body", "steps"),
                "msg": "replacement step list must not be empty",
                "input": step_data,
            }
        ])

    try:
        step_ins = _STEP_LIST_ADAPTER.validate_python(step_data)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc

    return tokens, step_ins


_EDIT_DOC = """\
**改步 — replace the remaining steps of a `ready`/`waiting` build.**

Workflow:

1. `GET /builds/{id}` and take its `edit_token` (aliases `edit_id` /
   `token` / numeric `revision` are returned too).
2. POST that identifier together with the replacement `steps`. Completed
   steps and currently held workspaces stay untouched; only the remaining
   plan is replaced. The replacement list **must end with a `compile`**.

Waiting rules:

* A pending acquire counts as *unexecuted*.
* If the new list starts with `acquire(<same workspace>)`, the original
  wait request and queue position are kept — the build stays `waiting`.
* Otherwise the pending request is withdrawn immediately, affected
  effective priorities are recomputed, the build becomes `ready`, and the
  new steps are scheduled from the next `POST /tick`.

`409 Conflict` means the identifier is stale: this build advanced a step,
was granted a workspace, was edited already, or the drill was reset.
Validation errors leave the old plan and wait relationships unchanged.
"""

_EDIT_EXAMPLES = {
    "ready_replace": {
        "summary": "Ready build: switch workspace, finish with compile",
        "value": {
            "edit_token": "et1.PASTE_TOKEN_FROM_BUILD_DETAILS",
            "steps": [
                {"type": "acquire", "workspace": "ws-2"},
                {"type": "compile", "duration_ms": 200},
            ],
        },
    },
    "waiting_keep": {
        "summary": "Waiting build: new list still acquires the same workspace",
        "value": {
            "edit_token": "et1.PASTE_TOKEN_FROM_BUILD_DETAILS",
            "steps": [
                {"type": "acquire", "workspace": "ws-1"},
                {"type": "compile", "duration_ms": 300},
            ],
        },
    },
    "waiting_withdraw": {
        "summary": "Waiting build: switch to ws-2 (withdraws ws-1 request)",
        "value": {
            "edit_token": "et1.PASTE_TOKEN_FROM_BUILD_DETAILS",
            "steps": [
                {"type": "acquire", "workspace": "ws-2"},
                {"type": "compile", "duration_ms": 300},
            ],
        },
    },
}

_EDIT_OPENAPI_EXTRA = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {"$ref": "#/components/schemas/EditStepsIn"},
                "examples": _EDIT_EXAMPLES,
            }
        },
    }
}


# --------------------------------------------------------------------------- #
# Root / docs entry
# --------------------------------------------------------------------------- #
@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


# --------------------------------------------------------------------------- #
# Workspaces
# --------------------------------------------------------------------------- #
@app.post("/workspaces", status_code=201, tags=["workspaces"])
def create_workspace(payload: WorkspaceIn) -> dict:
    try:
        ws = scheduler.create_workspace(payload.id)
    except SchedulerError as exc:
        raise _error(exc)
    return {"id": ws.id, "held_by": ws.held_by, "waiters": list(ws.waiters)}


@app.get("/workspaces", tags=["workspaces"])
def list_workspaces() -> list[dict]:
    return scheduler.list_workspaces()


# --------------------------------------------------------------------------- #
# Builds
# --------------------------------------------------------------------------- #
@app.post("/builds", status_code=201, tags=["builds"])
def submit_build(payload: BuildIn) -> dict:
    steps = _domain_steps(list(payload.steps))
    try:
        scheduler.submit_build(payload.id, payload.name, payload.base_priority, steps)
    except SchedulerError as exc:
        raise _error(exc)
    return scheduler.build_view(payload.id)


@app.get("/builds", tags=["builds"])
def list_builds() -> list[dict]:
    return scheduler.list_builds()


@app.get("/builds/{build_id}", tags=["builds"])
def get_build(build_id: str, response: Response) -> dict:
    try:
        view = scheduler.build_view(build_id)
    except SchedulerError as exc:
        raise _error(exc)
    # Header-based optimistic concurrency alternative to the body token.
    response.headers["ETag"] = f'"{view["edit_token"]}"'
    response.headers["X-Edit-Token"] = view["edit_token"]
    return view


@app.post("/builds/{build_id}/cancel", tags=["builds"])
def cancel_build(build_id: str) -> dict:
    try:
        scheduler.cancel_build(build_id)
    except SchedulerError as exc:
        raise _error(exc)
    return scheduler.build_view(build_id)


# --------------------------------------------------------------------------- #
# Step editing ("改步")
#
# One tolerant handler is mounted at the canonical REST path and at the
# action-style / naming aliases a caller might guess.  Only POST /steps is
# rendered in /docs; the aliases stay hidden but fully functional.
# --------------------------------------------------------------------------- #
async def edit_build_steps(build_id: str, request: Request,
                           response: Response) -> dict:
    tokens, step_ins = await _parse_edit_request(request)
    try:
        scheduler.edit_steps(build_id, tokens, _domain_steps(step_ins))
    except EditConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except SchedulerError as exc:
        raise _error(exc) from exc
    view = scheduler.build_view(build_id)
    response.headers["ETag"] = f'"{view["edit_token"]}"'
    response.headers["X-Edit-Token"] = view["edit_token"]
    return view


_EDIT_PATHS = (
    "/builds/{build_id}/steps",
    "/builds/{build_id}/remaining-steps",
    "/builds/{build_id}/remaining_steps",
    "/builds/{build_id}/edit-steps",
    "/builds/{build_id}/change-steps",
    "/builds/{build_id}/replace-steps",
    "/builds/{build_id}/edit_steps",
    "/builds/{build_id}/change_steps",
    "/builds/{build_id}/replace_steps",
    "/builds/{build_id}/steps/edit",
    "/builds/{build_id}/steps/replace",
    "/builds/{build_id}/edit",
    "/builds/{build_id}/change",
    "/builds/{build_id}/replace",
    "/builds/{build_id}/revise",
    "/builds/{build_id}/replan",
    "/builds/{build_id}/plan",
)

for _path in _EDIT_PATHS:
    _canonical = _path == "/builds/{build_id}/steps"
    # Documented POST entry point.
    app.add_api_route(
        _path,
        edit_build_steps,
        methods=["POST"],
        tags=["builds"],
        include_in_schema=_canonical,
        summary="改步：用编辑标识替换剩余步骤" if _canonical else None,
        description=_EDIT_DOC if _canonical else None,
        openapi_extra=_EDIT_OPENAPI_EXTRA if _canonical else None,
    )
    # PUT/PATCH variants (e.g. If-Match + raw array body), hidden from docs.
    app.add_api_route(
        _path, edit_build_steps, methods=["PUT", "PATCH"],
        include_in_schema=False,
    )

# Bare build resource with PUT/PATCH can carry {steps, edit_token} too.
app.add_api_route(
    "/builds/{build_id}", edit_build_steps,
    methods=["PUT", "PATCH"], include_in_schema=False,
)


# --------------------------------------------------------------------------- #
# Scheduling
# --------------------------------------------------------------------------- #
@app.post("/tick", tags=["scheduler"])
def tick_once() -> dict:
    """Advance exactly one ready build by one step (single executor)."""
    return scheduler.tick()


@app.post("/advance", tags=["scheduler"])
def advance(payload: AdvanceIn) -> list[dict]:
    """Advance up to ``steps`` ticks; stops early when nothing is ready."""
    return scheduler.advance(payload.steps)


# --------------------------------------------------------------------------- #
# Observability
# --------------------------------------------------------------------------- #
@app.get("/events", tags=["observability"])
def events(limit: Optional[int] = Query(default=None, ge=1)) -> list[dict]:
    """Per-step results and every state transition, oldest first."""
    return scheduler.list_events(limit)


@app.get("/snapshot", tags=["observability"])
def snapshot() -> dict:
    """Workspaces + builds including effective priority and wait targets."""
    return scheduler.snapshot()


@app.post("/reset", tags=["system"])
def reset(payload: ResetIn) -> dict:
    scheduler.reset(payload.workspace_ids)
    return scheduler.snapshot()


# --------------------------------------------------------------------------- #
# OpenAPI: make the EditStepsIn schema referenceable from openapi_extra
# --------------------------------------------------------------------------- #
def _custom_openapi() -> dict:
    if app.openapi_schema:
        return app.openapi_schema
    openapi_schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )
    schemas = openapi_schema.setdefault("components", {}).setdefault("schemas", {})
    edit_schema = EditStepsIn.model_json_schema(
        ref_template="#/components/schemas/{model}"
    )
    defs = edit_schema.pop("$defs", None)
    if defs:
        for name, schema in defs.items():
            schemas.setdefault(name, schema)
    schemas["EditStepsIn"] = edit_schema
    app.openapi_schema = openapi_schema
    return openapi_schema


app.openapi = _custom_openapi  # type: ignore[method-assign]
