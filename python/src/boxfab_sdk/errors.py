"""Typed exception hierarchy for the BoxFab Native API SDK."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .models import TemplateBuild


class BoxFabError(Exception):
    """Base exception for all BoxFab SDK errors."""


class BoxFabConfigError(BoxFabError):
    """Raised when required SDK configuration (rack_url, api_key, etc.) is missing or invalid."""


class BoxFabTransportError(BoxFabError):
    """Raised when an HTTP/WebSocket transport failure occurs talking to a BoxFab rack."""


class BoxFabTerminalError(BoxFabError):
    """Raised when an interactive PTY WebSocket session encounters a protocol or server error."""


class BoxFabBuildError(BoxFabError):
    """Raised when a Native template build terminates with status `failed`."""

    def __init__(self, build: TemplateBuild) -> None:
        self.build = build
        self.build_id = build.build_id
        self.template_name = build.template_name
        self.error = build.error
        detail = build.error or "template build failed"
        super().__init__(
            f"Template build {build.build_id} ({build.template_name}) failed: {detail}"
        )


class BoxFabApiError(BoxFabError):
    """Structured error returned by the BoxFab Native rack API."""

    def __init__(
        self,
        status_code: int,
        message: str,
        *,
        error_code: str = "api_error",
        response_body: Any = None,
    ) -> None:
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        self.response_body = response_body
        super().__init__(f"[{status_code}] {error_code}: {message}")


class BoxFabAuthError(BoxFabApiError):
    """HTTP 401 — missing, invalid, or expired fab_... API key."""


class BoxFabForbiddenError(BoxFabApiError):
    """HTTP 403 — placement denied or insufficient permission."""


class BoxFabNotFoundError(BoxFabApiError):
    """HTTP 404 — sandbox, template, file, or build not found."""


class BoxFabConflictError(BoxFabApiError):
    """HTTP 409 — invalid sandbox state transition or conflicting resource."""


class BoxFabValidationError(BoxFabApiError):
    """HTTP 400 / 422 — invalid request payload or query parameters."""


class BoxFabServiceUnavailableError(BoxFabApiError):
    """HTTP 503 — no eligible host or rack backend temporarily unavailable."""


class BoxFabServerError(BoxFabApiError):
    """HTTP 5xx — unexpected rack-side error."""


def api_error_from_response(status_code: int, body: Any, raw_text: str = "") -> BoxFabApiError:
    """Build the most specific typed BoxFabApiError from a rack HTTP error response."""
    error_code = "api_error"
    message = raw_text.strip() or f"HTTP {status_code}"
    if isinstance(body, dict):
        raw_code = body.get("error")
        if isinstance(raw_code, str) and raw_code.strip():
            error_code = raw_code.strip()
        raw_msg = body.get("message")
        if isinstance(raw_msg, str) and raw_msg.strip():
            message = raw_msg.strip()
        else:
            raw_detail = body.get("detail")
            if isinstance(raw_detail, str) and raw_detail.strip():
                message = raw_detail.strip()

    cls: type[BoxFabApiError]
    if status_code == 401:
        cls = BoxFabAuthError
    elif status_code == 403:
        cls = BoxFabForbiddenError
    elif status_code == 404:
        cls = BoxFabNotFoundError
    elif status_code == 409:
        cls = BoxFabConflictError
    elif status_code in (400, 422):
        cls = BoxFabValidationError
    elif status_code == 503:
        cls = BoxFabServiceUnavailableError
    elif status_code >= 500:
        cls = BoxFabServerError
    else:
        cls = BoxFabApiError

    return cls(
        status_code=status_code,
        message=message,
        error_code=error_code,
        response_body=body,
    )
