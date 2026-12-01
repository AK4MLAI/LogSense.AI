"""Protected, bounded HTTP routing for the operator API."""

from asyncio import timeout
from collections.abc import Callable, Coroutine, Sequence
from base64 import b64decode, urlsafe_b64encode
from binascii import Error as Base64Error
import hmac
import json
import logging
import re
from secrets import token_bytes
from threading import BoundedSemaphore
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from .access import Access, AccessError, Principal
from .control import Control, ControlError
from .intake import wall_clock
from .projection import utc_micros
from .store import FILTERS, ResultStore, StorageError


_MAX_WRITE_BYTES = 256 * 1024
_LOG = logging.getLogger(__name__)
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
_ALLOW_METHODS = _SAFE_METHODS | {"POST", "PUT", "PATCH", "DELETE"}
_JSON_TYPE = re.compile(
    r'application/json(?:[ \t]*;[ \t]*charset[ \t]*=[ \t]*(?:utf-8|"utf-8"))?',
    re.IGNORECASE | re.ASCII,
)
_PRIVATE_HEADERS = frozenset(
    {b"authorization", b"proxy-authorization", b"cookie", b"forwarded", b"x-real-ip", b"x-request-id"}
)
_ERRORS = {
    400: ("invalid_request", "The request is invalid."),
    401: ("unauthorized", "Valid Bearer credentials are required."),
    403: ("forbidden", "Access denied."),
    404: ("not_found", "The requested resource was not found."),
    405: ("method_not_allowed", "The method is not allowed."),
    408: ("request_timeout", "The request body deadline expired."),
    409: ("conflict", "The request conflicts with current state."),
    413: ("body_too_large", "The request body exceeds the allowed size."),
    415: ("unsupported_media_type", "Write requests accept only UTF-8 JSON."),
    422: ("validation_error", "Request validation failed."),
    429: ("too_many_requests", "The request concurrency limit was reached."),
    500: ("internal_error", "The request could not be completed."),
    503: ("service_unavailable", "The service is temporarily unavailable."),
}
_DAY = 86_400_000_000
_CURSOR_LIFETIME = 900_000_000
_OPAQUE_ID = re.compile(r"[0-9a-f]{64}\Z")


class OperatorError(HTTPException):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(status)
        self.code = code
        self.message = message


def _error_response(request_id: str, status: int, override: tuple[str, str] | None = None) -> JSONResponse:
    if not 400 <= status <= 599:
        status = 500
    code, message = override or _ERRORS.get(status, ("http_error", "The request could not be completed."))
    return JSONResponse(
        {"error": {"code": code, "message": message}, "request_id": request_id},
        status_code=status,
        headers={"WWW-Authenticate": "Bearer"} if status == 401 else None,
    )


async def _handle_http_error(request: Request, error: HTTPException) -> Response:
    override = (error.code, error.message) if isinstance(error, OperatorError) else None
    response = _error_response(request.state.request_id, error.status_code, override)
    if error.status_code == 405 and error.headers:
        methods = error.headers.get("Allow", "").split(",")
        allowed = [m.strip() for m in methods if m.strip() in _ALLOW_METHODS]
        if allowed:
            response.headers["Allow"] = ", ".join(allowed)
    return response


async def _handle_access_error(request: Request, error: AccessError) -> Response:
    return _error_response(request.state.request_id, error.status_code)


async def _handle_validation_error(request: Request, error: RequestValidationError) -> Response:
    status = 422 if any(issue["loc"] and issue["loc"][0] == "body" for issue in error.errors()) else 400
    await _audit_denied(request, getattr(request.state, "audit_action", None), "invalid_request",
                        getattr(request.state, "principal", None))
    return _error_response(request.state.request_id, status)


def _actor(principal: Principal | None) -> str | None:
    return f"{principal.issuer}|{principal.subject}" if principal else None


async def _audit_denied(request: Request, action: str | None, reason: str,
                        principal: Principal | None) -> None:
    control = getattr(request.app.state, "control", None)
    if not action or control is None:
        return
    try:
        await run_in_threadpool(control.record, _actor(principal), action, request.path_params.get("component", ""),
                                "rejected", reason=reason, request_id=request.state.request_id)
    except StorageError as error:
        _LOG.error("operator_failure stage=audit category=%s request_id=%s", error.code, request.state.request_id)


class _OperatorBoundary:
    def __init__(self, app: ASGIApp, *, max_concurrent: int) -> None:
        self._app = app
        self._admission = BoundedSemaphore(max_concurrent)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        request_id = uuid4().hex
        scope = {**scope, "state": {**scope.get("state", {}), "request_id": request_id}}
        started = False

        async def send_safe(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                headers = [
                    (name, value)
                    for name, value in message.get("headers", ())
                    if name.lower() not in {b"cache-control", b"x-request-id"}
                ]
                headers.extend(((b"cache-control", b"no-store"), (b"x-request-id", request_id.encode("ascii"))))
                message = {**message, "headers": headers}
            await send(message)

        if not self._admission.acquire(blocking=False):
            await _error_response(request_id, 429)(scope, receive, send_safe)
            return

        try:
            await self._app(scope, receive, send_safe)
        except Exception:
            _LOG.error("operator_failure stage=http category=internal_error request_id=%s", request_id)
            if not started:
                await _error_response(request_id, 500)(scope, receive, send_safe)
            else:
                raise RuntimeError("operator response interrupted") from None
        finally:
            self._admission.release()


async def _write_body(request: Request) -> bytes:
    lengths = request.headers.getlist("content-length")
    declared = None
    if lengths:
        if len(lengths) != 1 or not lengths[0].isascii() or not lengths[0].isdecimal():
            raise HTTPException(400)
        digits = lengths[0].lstrip("0") or "0"
        if len(digits) > len(str(_MAX_WRITE_BYTES)):
            raise HTTPException(413)
        declared = int(digits)
        if declared > _MAX_WRITE_BYTES:
            raise HTTPException(413)

    types = request.headers.getlist("content-type")
    encodings = request.headers.getlist("content-encoding")
    if (
        len(types) > 1
        or (types and not _JSON_TYPE.fullmatch(types[0].strip()))
        or (encodings and [v.lower() for v in encodings] != ["identity"])
    ):
        raise HTTPException(415)

    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > _MAX_WRITE_BYTES:
            raise HTTPException(413)
        body.extend(chunk)
    if declared is not None and declared != len(body):
        raise HTTPException(400)
    if body and not types:
        raise HTTPException(415)
    try:
        body.decode("utf-8")
    except UnicodeDecodeError:
        raise HTTPException(400) from None
    return bytes(body)


class _OperatorRoute(APIRoute):
    capability: str | None = None
    audit_action: str | None = None
    empty_body = False

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def protected(request: Request) -> Response:
            if self.capability is None:
                raise HTTPException(404)
            principal = None
            try:
                values = request.headers.getlist("authorization")
                principal = request.app.state.access.authenticate(values[0] if len(values) == 1 else None)
                if self.capability not in principal.grant.capabilities:
                    raise AccessError(forbidden=True)
            except AccessError as error:
                await _audit_denied(request, self.audit_action, error.code, principal)
                raise
            request.state.principal = principal
            request.state.audit_action = self.audit_action

            scope = {
                **request.scope,
                "headers": [
                    (name, value)
                    for name, value in request.scope["headers"]
                    if name.lower() not in _PRIVATE_HEADERS and not name.lower().startswith(b"x-forwarded-")
                ],
            }
            receive = request.receive
            if request.method not in _SAFE_METHODS:
                try:
                    async with timeout(5):
                        body = await _write_body(request)
                    if self.empty_body and body:
                        raise HTTPException(400)
                except TimeoutError:
                    await _audit_denied(request, self.audit_action, "request_timeout", principal)
                    raise HTTPException(408) from None
                except HTTPException:
                    await _audit_denied(request, self.audit_action, "invalid_request", principal)
                    raise
                pending = True

                async def replay() -> Message:
                    nonlocal pending
                    if pending:
                        pending = False
                        return {"type": "http.request", "body": body, "more_body": False}
                    return await request.receive()

                receive = replay
            return await handler(Request(scope, receive))

        return protected


def make_app(access: Access, *, max_concurrent: int = 16) -> FastAPI:
    """Create the endpoint-free foundation; use Uvicorn with access_log=False and proxy_headers=False."""
    if type(max_concurrent) is not int or max_concurrent < 1:
        raise ValueError("Invalid operator request concurrency limit.")
    app = FastAPI(
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        swagger_ui_oauth2_redirect_url=None,
        redirect_slashes=False,
    )
    app.state.access = access
    app.router.route_class = _OperatorRoute
    app.add_middleware(_OperatorBoundary, max_concurrent=max_concurrent)
    app.add_exception_handler(HTTPException, _handle_http_error)
    app.add_exception_handler(AccessError, _handle_access_error)
    app.add_exception_handler(RequestValidationError, _handle_validation_error)
    return app


def operator_route[Endpoint: Callable[..., Any]](
    app: FastAPI,
    path: str,
    *,
    methods: Sequence[str],
    capability: str,
    audit_action: str | None = None,
    empty_body: bool = False,
    **options: Any,
) -> Callable[[Endpoint], Endpoint]:
    """Register a path relative to /v1. Endpoints receive the principal on request.state."""
    if (
        not path.startswith("/")
        or path.startswith("//")
        or not capability.strip()
        or not methods
        or isinstance(methods, str)
    ):
        raise ValueError("Invalid protected operator route.")

    class ProtectedRoute(_OperatorRoute):
        pass

    ProtectedRoute.capability = capability
    ProtectedRoute.audit_action = audit_action
    ProtectedRoute.empty_body = empty_body

    def register(endpoint: Endpoint) -> Endpoint:
        app.router.add_api_route(
            "/v1" + path, endpoint, methods=list(methods), route_class_override=ProtectedRoute, **options
        )
        return endpoint

    return register


def _bad_query() -> OperatorError:
    return OperatorError(400, "invalid_query", "The filters, limits, or continuation are invalid.")


def _storage_failure(error: StorageError, request: Request) -> OperatorError:
    _LOG.error("operator_failure stage=query category=%s request_id=%s", error.code, request.state.request_id)
    code = "query_deadline" if error.code == "query_deadline" else "storage_unavailable"
    return OperatorError(503, code, "Operator data is temporarily unavailable.")


def _parameters(request: Request, supported: frozenset[str]) -> dict[str, str]:
    pairs = request.query_params.multi_items()
    result = dict(pairs)
    if len(result) != len(pairs) or result.keys() - supported:
        raise _bad_query()
    if any(not value or len(value) > (8192 if key == "cursor" else 256)
           or not value.isprintable() for key, value in result.items()):
        raise _bad_query()
    return result


def _bounds(parameters: dict[str, str], default: tuple[int, int]) -> tuple[int, int, int]:
    try:
        start, end = default
        if ("start" in parameters) != ("end" in parameters):
            raise ValueError
        if "start" in parameters:
            start = utc_micros(parameters["start"].replace("+00:00", "Z"))
            end = utc_micros(parameters["end"].replace("+00:00", "Z"))
        raw_limit = parameters.get("limit", "50")
        if not re.fullmatch(r"[0-9]{1,3}", raw_limit):
            raise ValueError
        limit = int(raw_limit)
        if not (0 < end - start <= 31 * _DAY and 1 <= limit <= 200):
            raise ValueError
        return start, end, limit
    except ValueError:
        raise _bad_query() from None


class Continuations:
    def __init__(self) -> None:
        self._key = token_bytes(32)

    def sign(self, value: dict[str, object]) -> str:
        payload = json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("ascii")
        return urlsafe_b64encode(payload + hmac.digest(self._key, payload, "sha256")).decode("ascii").rstrip("=")

    def verify(self, token: str, binding: list[str], now: int) -> dict[str, Any]:
        try:
            raw = b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
            payload, signature = raw[:-32], raw[-32:]
            if not hmac.compare_digest(signature, hmac.digest(self._key, payload, "sha256")):
                raise ValueError
            value = json.loads(payload)
            if value["binding"] != binding or value["expires"] <= now:
                raise ValueError
            return value
        except (Base64Error, ValueError, UnicodeError, KeyError, TypeError):
            raise _bad_query() from None


def add_findings_routes(app: FastAPI, store: ResultStore, *, clock: Callable[[], int] = wall_clock) -> None:
    cursors = Continuations()

    @operator_route(app, "/findings", methods=("GET",), capability="findings.read")
    def search(request: Request) -> dict[str, object]:
        principal = request.state.principal
        binding = ["findings", principal.issuer, principal.subject, request.app.state.access.policy_revision]
        now = clock()
        parameters = _parameters(request, FILTERS | {"start", "end", "cursor", "limit"})
        token = parameters.pop("cursor", None)
        after = None
        expires = now + _CURSOR_LIFETIME
        if token:
            state = cursors.verify(token, binding, now)
            expires = state["expires"]
            start, end, limit = state["query"]
            filters = state["filters"]
            after = tuple(state["after"])
            if parameters and (_bounds(parameters, (start, end)) != (start, end, limit)
                               or {name: parameters[name] for name in parameters.keys() & FILTERS} != filters):
                raise _bad_query()
        else:
            start, end, limit = _bounds(parameters, (now - _DAY, now))
            filters = {name: parameters[name] for name in parameters.keys() & FILTERS}
        try:
            rows = store.search(principal.grant, filters, start, end, now, limit + 1, after=after)
        except StorageError as error:
            raise _storage_failure(error, request) from None
        cursor = None
        if len(rows) > limit:
            cursor = cursors.sign({"binding": binding, "expires": expires, "query": [start, end, limit],
                                   "filters": filters, "after": list(rows[limit - 1][0])})
        return {"items": [summary for _, summary in rows[:limit]], "next_cursor": cursor}

    @operator_route(app, "/findings/{ident}", methods=("GET",), capability="findings.read")
    def detail(request: Request, ident: str) -> dict[str, object]:
        _parameters(request, frozenset())
        if not _OPAQUE_ID.fullmatch(ident):
            raise HTTPException(404)
        try:
            result = store.detail(request.state.principal.grant, ident, clock())
        except StorageError as error:
            raise _storage_failure(error, request) from None
        if result is None:
            raise HTTPException(404)
        return result


    @operator_route(app, "/findings/{ident}/evidence/{link}", methods=("GET",), capability="findings.read")
    def evidence(request: Request, ident: str, link: str) -> dict[str, object]:
        _parameters(request, frozenset())
        if not _OPAQUE_ID.fullmatch(ident) or not _OPAQUE_ID.fullmatch(link):
            raise HTTPException(404)
        try:
            result = store.evidence(request.state.principal.grant, ident, link, clock())
        except StorageError as error:
            raise _storage_failure(error, request) from None
        if result is None:
            raise HTTPException(404)
        return result


def add_status_routes(app: FastAPI, snapshot: Callable[[], dict[str, object]]) -> None:
    @operator_route(app, "/health/live", methods=("GET",), capability="probe.read")
    def live(request: Request) -> dict[str, object]:
        _parameters(request, frozenset())
        return {"live": True}

    @operator_route(app, "/health/ready", methods=("GET",), capability="probe.read")
    def ready(request: Request) -> dict[str, object]:
        _parameters(request, frozenset())
        if snapshot().get("ready") is not True:
            raise OperatorError(503, "not_ready", "The operator capability is not ready.")
        return {"ready": True}

    @operator_route(app, "/status", methods=("GET",), capability="status.read")
    def status(request: Request) -> dict[str, object]:
        _parameters(request, frozenset())
        return snapshot()


class RevisionBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    settings_yaml: str


class LifecycleBody(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: str
    expected_revision: str | None
    revision_id: str | None = None


def _admin_error(error: ControlError | StorageError, request: Request) -> OperatorError:
    if isinstance(error, ControlError):
        return OperatorError(error.status, error.code, str(error))
    _LOG.error("operator_failure stage=audit category=%s request_id=%s", error.code, request.state.request_id)
    return OperatorError(503, "audit_unavailable", "The required administrative journal is unavailable.")


def add_control_routes(app: FastAPI, control: Control) -> None:
    cursors = Continuations()
    app.state.control = control

    @operator_route(app, "/config/{component}", methods=("GET",), capability="config.read")
    def effective(request: Request, component: str) -> dict[str, object]:
        _parameters(request, frozenset())
        try:
            return control.effective(component)
        except (ControlError, StorageError) as error:
            raise _admin_error(error, request) from None

    @operator_route(app, "/config/{component}/revisions", methods=("POST",), capability="config.write",
                    audit_action="stage", status_code=201)
    def stage(request: Request, component: str, body: RevisionBody) -> dict[str, object]:
        try:
            revision = control.stage(component, body.settings_yaml, _actor(request.state.principal) or "unknown",
                                     request_id=request.state.request_id)
        except (ControlError, StorageError) as error:
            raise _admin_error(error, request) from None
        return {"revision_id": revision}

    @operator_route(app, "/config/{component}/revisions/{revision}/validate", methods=("POST",),
                    capability="config.write", audit_action="validate", empty_body=True)
    def validate(request: Request, component: str, revision: str) -> dict[str, object]:
        try:
            return control.validate(component, revision, _actor(request.state.principal) or "unknown",
                                    request_id=request.state.request_id)
        except (ControlError, StorageError) as error:
            raise _admin_error(error, request) from None

    @operator_route(app, "/lifecycle/{component}/operations", methods=("POST",), capability="lifecycle.manage",
                    audit_action="lifecycle", status_code=202)
    def request_operation(request: Request, component: str, body: LifecycleBody) -> dict[str, object]:
        principal = request.state.principal
        actor = _actor(principal) or "unknown"
        keys = request.headers.getlist("idempotency-key")
        try:
            if body.revision_id is not None and "config.write" not in principal.grant.capabilities:
                try:
                    control.record(actor, "lifecycle", component, "rejected", reason="forbidden",
                                   request_id=request.state.request_id)
                except StorageError as error:
                    _LOG.error("operator_failure stage=audit category=%s request_id=%s", error.code, request.state.request_id)
                raise AccessError(forbidden=True)
            operation = control.request(component, body.action, actor, keys[0] if len(keys) == 1 else "",
                                        body.expected_revision, body.revision_id, request_id=request.state.request_id)
        except (ControlError, StorageError) as error:
            raise _admin_error(error, request) from None
        return {"operation_id": operation}

    @operator_route(app, "/lifecycle/{component}/operations/{operation}", methods=("GET",), capability="lifecycle.manage")
    def operation_status(request: Request, component: str, operation: str) -> dict[str, object]:
        _parameters(request, frozenset())
        try:
            result = control.operation(component, operation)
        except StorageError as error:
            raise _admin_error(error, request) from None
        if result is None:
            raise HTTPException(404)
        return result

    @operator_route(app, "/audit", methods=("GET",), capability="audit.read")
    def audit(request: Request) -> dict[str, object]:
        principal = request.state.principal
        now = control.clock()
        binding = ["audit", principal.issuer, principal.subject, request.app.state.access.policy_revision]
        parameters = _parameters(request, frozenset({"start", "end", "cursor", "limit"}))
        token = parameters.pop("cursor", None)
        after = None
        expires = now + _CURSOR_LIFETIME
        if token:
            state = cursors.verify(token, binding, now)
            expires = state["expires"]
            start, end, limit = state["query"]
            after = tuple(state["after"])
            if parameters and _bounds(parameters, (start, end)) != (start, end, limit):
                raise _bad_query()
        else:
            start, end, limit = _bounds(parameters, (now - _DAY, now))
        try:
            rows = control.audit(start, end, limit + 1, after)
        except StorageError as error:
            raise _admin_error(error, request) from None
        next_cursor = cursors.sign({"binding": binding, "expires": expires, "query": [start, end, limit],
                                   "after": list(rows[limit - 1][0])}) if len(rows) > limit else None
        return {"items": [summary for _, summary in rows[:limit]], "next_cursor": next_cursor}
