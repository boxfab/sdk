"""Internal HTTP transport, config normalization, rack discovery, retry policy, and SSE parsing."""

from __future__ import annotations

import asyncio
import json
import math
import os
import random
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import quote, urlencode, urlsplit, urlunsplit

import httpx

from .errors import (
    BoxFabConfigError,
    BoxFabTransportError,
    api_error_from_response,
)
from .models import BuildLogLine, BuildLogStreamEvent, BuildStatusEvent

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE", "OPTIONS"})
RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
DEFAULT_TIMEOUT_SECONDS = 60.0
DEFAULT_MAX_RETRIES = 2
DEFAULT_CONTROL_URL = "https://api.boxfab.io"
MAX_RETRY_AFTER_SECONDS = 60.0
EXEC_TIMEOUT_OVERHEAD_SECONDS = 15.0
SSE_READ_SLICE_SECONDS = 5.0


def normalize_http_url(raw_url: str, *, field_name: str = "rack_url") -> str:
    """Normalize an HTTP(S) base URL, defaulting bare hostnames to https://."""
    raw = raw_url.strip()
    if not raw:
        raise BoxFabConfigError(f"Invalid {field_name} {raw_url!r}: expected http(s)://host[:port].")
    candidate = raw if "://" in raw else f"https://{raw}"
    parsed = urlsplit(candidate)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise BoxFabConfigError(
            f"Invalid {field_name} {raw_url!r}: expected http(s)://host[:port]."
        )
    path = parsed.path.rstrip("/")
    return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))


def normalize_rack_url(rack_url: str | None) -> str:
    """Resolve and normalize a BoxFab rack base URL."""
    raw = (rack_url if rack_url is not None else os.environ.get("BOXFAB_RACK_URL", "")).strip()
    if not raw:
        raise BoxFabConfigError(
            "Missing rack_url: pass rack_url=... or set the BOXFAB_RACK_URL environment variable."
        )
    return normalize_http_url(raw, field_name="rack_url")


@dataclass(frozen=True, slots=True)
class EndpointConfig:
    """Resolved client routing configuration (direct rack URL or lazy control-plane discovery)."""

    rack_url: str | None
    control_url: str | None
    rack_id: str | None


def resolve_endpoint_config(
    *,
    rack_url: str | None = None,
    control_url: str | None = None,
    rack_id: str | None = None,
) -> EndpointConfig:
    """Resolve direct rack URL vs. control-plane rack discovery configuration.

    Priority:
    1. Explicit `rack_url` argument -> direct data-plane mode (zero control-plane calls).
    2. Explicit `control_url` or `rack_id` argument -> dynamic discovery mode
       (`control_url` defaults to `BOXFAB_CONTROL_URL` or `https://api.boxfab.io`).
    3. `BOXFAB_RACK_URL` environment variable -> direct data-plane mode.
    4. `BOXFAB_CONTROL_URL` environment variable -> dynamic discovery mode.
    5. Default -> dynamic discovery via `https://api.boxfab.io` (`GET /v1/racks` once,
       then all sandbox/template calls go directly to the leased rack data plane).
    """
    clean_rack_id = (
        rack_id.strip()
        if rack_id is not None
        else os.environ.get("BOXFAB_RACK_ID", "").strip()
    ) or None

    if rack_url is not None:
        if not rack_url.strip():
            raise BoxFabConfigError(
                "Invalid rack_url: pass a non-empty rack_url or omit it for control_url discovery."
            )
        return EndpointConfig(
            rack_url=normalize_http_url(rack_url, field_name="rack_url"),
            control_url=None,
            rack_id=clean_rack_id,
        )

    if control_url is not None or rack_id is not None:
        raw_ctrl = (
            control_url
            if control_url is not None
            else (os.environ.get("BOXFAB_CONTROL_URL", "").strip() or DEFAULT_CONTROL_URL)
        )
        if not raw_ctrl.strip():
            raise BoxFabConfigError(
                "Invalid control_url: expected http(s)://host[:port] (e.g. https://api.boxfab.io)."
            )
        return EndpointConfig(
            rack_url=None,
            control_url=normalize_http_url(raw_ctrl, field_name="control_url"),
            rack_id=clean_rack_id,
        )

    env_rack = os.environ.get("BOXFAB_RACK_URL", "").strip()
    if env_rack:
        return EndpointConfig(
            rack_url=normalize_http_url(env_rack, field_name="rack_url"),
            control_url=None,
            rack_id=clean_rack_id,
        )

    env_ctrl = os.environ.get("BOXFAB_CONTROL_URL", "").strip()
    if env_ctrl:
        return EndpointConfig(
            rack_url=None,
            control_url=normalize_http_url(env_ctrl, field_name="control_url"),
            rack_id=clean_rack_id,
        )

    return EndpointConfig(
        rack_url=None,
        control_url=DEFAULT_CONTROL_URL,
        rack_id=clean_rack_id,
    )


def build_rack_discovery_url(control_url: str) -> str:
    """Build the control-plane `GET /v1/racks` URL without duplicating a trailing `/v1`."""
    base = control_url.rstrip("/")
    if base.endswith("/v1"):
        return f"{base}/racks"
    return f"{base}/v1/racks"


def _extract_entry_url(entry: Mapping[str, Any]) -> str | None:
    for key in ("rack_url", "endpoint_url", "endpoint_domain"):
        val = entry.get(key)
        if isinstance(val, str) and val.strip():
            return normalize_http_url(val, field_name=key)
    return None


def _extract_entry_id(entry: Mapping[str, Any]) -> str | None:
    for key in ("rack_id", "id"):
        val = entry.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return None


def select_discovered_rack_url(
    payload: Any,
    *,
    rack_id: str | None = None,
) -> tuple[str | None, str]:
    """Select the target rack URL from a `GET /v1/racks` discovery response payload."""
    if not isinstance(payload, dict):
        raise BoxFabTransportError("Control plane /v1/racks returned an invalid JSON payload.")

    raw_racks = payload.get("racks")
    entries: list[dict[str, Any]] = (
        [item for item in raw_racks if isinstance(item, dict)]
        if isinstance(raw_racks, list)
        else []
    )

    requested_id = rack_id.strip() if rack_id else None
    if requested_id:
        for entry in entries:
            if _extract_entry_id(entry) == requested_id:
                url = _extract_entry_url(entry)
                if url:
                    return (requested_id, url)
        available = [eid for entry in entries if (eid := _extract_entry_id(entry)) is not None]
        avail_str = ", ".join(available) if available else "none"
        raise BoxFabConfigError(
            f"Rack {requested_id!r} was not found in leased racks (available: {avail_str})."
        )

    for top_key in ("default_rack_url", "default_endpoint_url"):
        top_val = payload.get(top_key)
        if isinstance(top_val, str) and top_val.strip():
            default_id = payload.get("default_rack_id")
            resolved_id = (
                default_id.strip() if isinstance(default_id, str) and default_id.strip() else None
            )
            return (resolved_id, normalize_http_url(top_val, field_name=top_key))

    default_id_raw = payload.get("default_rack_id")
    if isinstance(default_id_raw, str) and default_id_raw.strip():
        def_id = default_id_raw.strip()
        for entry in entries:
            if _extract_entry_id(entry) == def_id:
                url = _extract_entry_url(entry)
                if url:
                    return (def_id, url)

    for entry in entries:
        if entry.get("connected") is True:
            url = _extract_entry_url(entry)
            if url:
                return (_extract_entry_id(entry), url)

    for entry in entries:
        url = _extract_entry_url(entry)
        if url:
            return (_extract_entry_id(entry), url)

    raise BoxFabConfigError("No leased rack endpoints returned by control plane GET /v1/racks.")


def resolve_api_key(api_key: str | None) -> str:
    """Resolve the fab_... API key from argument or BOXFAB_API_KEY env var."""
    raw = (api_key if api_key is not None else os.environ.get("BOXFAB_API_KEY", "")).strip()
    if not raw:
        raise BoxFabConfigError(
            "Missing api_key: pass api_key=... or set the BOXFAB_API_KEY environment variable."
        )
    return raw


def build_ws_terminal_url(
    rack_url: str,
    sandbox_id: str,
    *,
    cols: int | None = None,
    rows: int | None = None,
) -> str:
    """Build a ws:// or wss:// URL for `/v1/sandboxes/{id}/terminal` without secret query params."""
    parsed = urlsplit(rack_url)
    ws_scheme = "wss" if parsed.scheme == "https" else "ws"
    base_path = parsed.path.rstrip("/")
    encoded_id = quote(sandbox_id, safe="")
    path = f"{base_path}/v1/sandboxes/{encoded_id}/terminal"
    params: dict[str, int] = {}
    if cols is not None:
        params["cols"] = max(1, cols)
    if rows is not None:
        params["rows"] = max(1, rows)
    query = urlencode(params)
    return urlunsplit((ws_scheme, parsed.netloc, path, query, ""))


def build_default_headers(
    api_key: str,
    extra_headers: Mapping[str, str] | None = None,
) -> dict[str, str]:
    headers: dict[str, str] = {
        "Authorization": f"Bearer {api_key}",
        "Accept": "application/json",
        "User-Agent": "boxfab-sdk-python/0.1.1",
    }
    if extra_headers:
        headers.update(extra_headers)
    return headers


def build_port_headers(accept: str = "application/json") -> dict[str, str]:
    """Build headers for guest-exposed port calls without attaching the rack API key."""
    return {
        "Accept": accept,
        "User-Agent": "boxfab-sdk-python/0.1.1",
    }


def compute_exec_timeout_seconds(
    client_timeout: float,
    timeout_seconds: float | None,
) -> float | None:
    """Extend per-request HTTP timeout to `max(client_timeout, timeout_seconds + 15)`."""
    if timeout_seconds is None:
        return None
    return max(client_timeout, float(timeout_seconds) + EXEC_TIMEOUT_OVERHEAD_SECONDS)


def parse_retry_after_seconds(header_value: str | None) -> float | None:
    """Parse an HTTP `Retry-After` header (delay-seconds or HTTP-date), capped safely."""
    if header_value is None:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        secs = float(raw)
    except ValueError:
        secs = -1.0
    else:
        if math.isfinite(secs) and secs >= 0.0:
            return min(MAX_RETRY_AFTER_SECONDS, secs)
        return None

    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    delta = (dt - datetime.now(UTC)).total_seconds()
    return min(MAX_RETRY_AFTER_SECONDS, max(0.0, delta))


def compute_backoff_seconds(attempt: int) -> float:
    base = 0.2 * (2**attempt)
    jitter = random.uniform(0.0, 0.1)
    return min(4.0, base + jitter)


def compute_retry_delay_seconds(attempt: int, retry_after_header: str | None = None) -> float:
    """Compute retry sleep delay, honoring `Retry-After` when present and valid."""
    retry_after = parse_retry_after_seconds(retry_after_header)
    if retry_after is not None:
        return retry_after
    return compute_backoff_seconds(attempt)


def parse_error_response(response: httpx.Response) -> Exception:
    raw_text = ""
    body: Any = None
    try:
        raw_text = response.text
        if raw_text:
            body = response.json()
    except Exception:
        body = None
    return api_error_from_response(response.status_code, body, raw_text=raw_text)


# ---------------------------------------------------------------------------
# WHATWG Server-Sent Events (SSE) Parsing
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RawSseEvent:
    """Raw Server-Sent Event parsed per the WHATWG SSE specification."""

    event: str
    data: str
    id: str | None = None


def _strip_single_sse_space(value: str) -> str:
    """Strip at most one leading ASCII space (0x20) per WHATWG SSE field rules."""
    return value[1:] if value.startswith(" ") else value


class _SseLineBuffer:
    """Incremental WHATWG SSE line splitter handling CR, LF, and split CRLF chunks."""

    def __init__(self) -> None:
        self._buf = ""
        self._pending_cr = False
        self._started = False

    def feed(self, chunk: str) -> list[str]:
        if not chunk:
            return []
        if not self._started:
            self._started = True
            if chunk.startswith("\ufeff"):
                chunk = chunk[1:]
                if not chunk:
                    return []
        if self._pending_cr:
            self._pending_cr = False
            if chunk.startswith("\n"):
                chunk = chunk[1:]
                if not chunk:
                    return []

        lines: list[str] = []
        data = self._buf + chunk
        self._buf = ""
        pos = 0
        n = len(data)
        while pos < n:
            nl = data.find("\n", pos)
            cr = data.find("\r", pos)
            if nl == -1 and cr == -1:
                self._buf = data[pos:]
                break
            if cr != -1 and (nl == -1 or cr < nl):
                lines.append(data[pos:cr])
                if cr + 1 < n:
                    pos = cr + 2 if data[cr + 1] == "\n" else cr + 1
                else:
                    self._pending_cr = True
                    pos = cr + 1
            else:
                lines.append(data[pos:nl])
                pos = nl + 1
        return lines

    def flush(self) -> list[str]:
        self._pending_cr = False
        if self._buf:
            line = self._buf
            self._buf = ""
            return [line]
        return []


class _SseEventParser:
    """Stateful WHATWG SSE line-to-event parser."""

    def __init__(self) -> None:
        self._event_name = "message"
        self._data_lines: list[str] = []
        self._last_event_id: str | None = None

    def feed_line(self, line: str) -> RawSseEvent | None:
        if line == "":
            return self._dispatch()
        if line.startswith(":"):
            return None
        colon_idx = line.find(":")
        if colon_idx == -1:
            field_name = line
            value = ""
        else:
            field_name = line[:colon_idx]
            value = _strip_single_sse_space(line[colon_idx + 1 :])

        if field_name == "event":
            self._event_name = value
        elif field_name == "data":
            self._data_lines.append(value)
        elif field_name == "id" and "\x00" not in value:
            self._last_event_id = value
        return None

    def flush(self) -> RawSseEvent | None:
        return self._dispatch()

    def _dispatch(self) -> RawSseEvent | None:
        if not self._data_lines:
            self._event_name = "message"
            return None
        ev = RawSseEvent(
            event=self._event_name,
            data="\n".join(self._data_lines),
            id=self._last_event_id,
        )
        self._event_name = "message"
        self._data_lines = []
        return ev


def _decode_build_sse_event(raw: RawSseEvent) -> BuildLogStreamEvent | None:
    if not raw.data.strip():
        return None
    payload = json.loads(raw.data)
    if raw.event == "log":
        return BuildLogStreamEvent(event="log", log=BuildLogLine.from_wire(payload))
    if raw.event == "status":
        return BuildLogStreamEvent(event="status", status=BuildStatusEvent.from_wire(payload))
    return None


def parse_sse_frame(event_name: str, data_lines: list[str]) -> BuildLogStreamEvent | None:
    """Parse a single SSE frame from `/v1/templates/builds/{id}/logs`."""
    if not data_lines:
        return None
    return _decode_build_sse_event(RawSseEvent(event=event_name, data="\n".join(data_lines)))


def iter_raw_sse_text_sync(
    chunks: Iterator[str],
    *,
    on_line: Callable[[], None] | None = None,
) -> Iterator[RawSseEvent]:
    """Incrementally parse raw WHATWG SSE events from a synchronous text chunk iterator."""
    splitter = _SseLineBuffer()
    parser = _SseEventParser()
    for chunk in chunks:
        for line in splitter.feed(chunk):
            if on_line is not None:
                on_line()
            ev = parser.feed_line(line)
            if ev is not None:
                yield ev
    for line in splitter.flush():
        if on_line is not None:
            on_line()
        ev = parser.feed_line(line)
        if ev is not None:
            yield ev
    trailing = parser.flush()
    if trailing is not None:
        yield trailing


async def iter_raw_sse_text_async(chunks: AsyncIterator[str]) -> AsyncIterator[RawSseEvent]:
    """Incrementally parse raw WHATWG SSE events from an asynchronous text chunk iterator."""
    splitter = _SseLineBuffer()
    parser = _SseEventParser()
    async for chunk in chunks:
        for line in splitter.feed(chunk):
            ev = parser.feed_line(line)
            if ev is not None:
                yield ev
    for line in splitter.flush():
        ev = parser.feed_line(line)
        if ev is not None:
            yield ev
    trailing = parser.flush()
    if trailing is not None:
        yield trailing


def iter_sse_text_sync(
    chunks: Iterator[str],
    *,
    on_line: Callable[[], None] | None = None,
) -> Iterator[BuildLogStreamEvent]:
    """Incrementally parse typed build SSE events from a synchronous text chunk iterator."""
    for raw in iter_raw_sse_text_sync(chunks, on_line=on_line):
        ev = _decode_build_sse_event(raw)
        if ev is not None:
            yield ev


async def iter_sse_text_async(
    chunks: AsyncIterator[str],
) -> AsyncIterator[BuildLogStreamEvent]:
    """Incrementally parse typed build SSE events from an asynchronous text chunk iterator."""
    async for raw in iter_raw_sse_text_async(chunks):
        ev = _decode_build_sse_event(raw)
        if ev is not None:
            yield ev


def iter_sse_lines_sync(
    lines: Iterator[str],
    *,
    on_line: Callable[[], None] | None = None,
) -> Iterator[BuildLogStreamEvent]:
    """Incrementally parse SSE lines from a synchronous line iterator."""
    parser = _SseEventParser()
    for raw_line in lines:
        if on_line is not None:
            on_line()
        line = raw_line.rstrip("\r\n")
        raw = parser.feed_line(line)
        if raw is not None:
            ev = _decode_build_sse_event(raw)
            if ev is not None:
                yield ev
    trailing = parser.flush()
    if trailing is not None:
        ev = _decode_build_sse_event(trailing)
        if ev is not None:
            yield ev


async def iter_sse_lines_async(lines: AsyncIterator[str]) -> AsyncIterator[BuildLogStreamEvent]:
    """Incrementally parse SSE lines from an asynchronous line iterator."""
    parser = _SseEventParser()
    async for raw_line in lines:
        line = raw_line.rstrip("\r\n")
        raw = parser.feed_line(line)
        if raw is not None:
            ev = _decode_build_sse_event(raw)
            if ev is not None:
                yield ev
    trailing = parser.flush()
    if trailing is not None:
        ev = _decode_build_sse_event(trailing)
        if ev is not None:
            yield ev


def _build_port_httpx_request(
    method: str,
    url: str,
    *,
    accept: str,
    json_body: Any,
    timeout: float | httpx.Timeout | None,
) -> httpx.Request:
    extensions: dict[str, Any] = {}
    if timeout is not None:
        resolved = timeout if isinstance(timeout, httpx.Timeout) else httpx.Timeout(timeout)
        extensions["timeout"] = resolved.as_dict()
    return httpx.Request(
        method,
        url,
        headers=build_port_headers(accept=accept),
        json=json_body,
        extensions=extensions,
    )


def send_port_request_sync(
    http: httpx.Client,
    method: str,
    url: str,
    *,
    max_retries: int,
    accept: str = "application/json",
    json_body: Any = None,
    timeout: float | httpx.Timeout | None = None,
    stream: bool = False,
) -> httpx.Response:
    """Send an HTTP request to a sandbox-exposed port without leaking rack credentials."""
    can_retry = method.upper() in IDEMPOTENT_METHODS
    attempts = (max_retries + 1) if can_retry else 1
    last_exc: Exception | None = None

    for attempt in range(attempts):
        req = _build_port_httpx_request(
            method,
            url,
            accept=accept,
            json_body=json_body,
            timeout=timeout,
        )
        try:
            resp = http.send(req, stream=stream)
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                time.sleep(compute_backoff_seconds(attempt))
                continue
            raise BoxFabTransportError(f"{method} {url} failed: {exc}") from exc

        if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < attempts:
            retry_after = resp.headers.get("retry-after")
            if stream:
                resp.close()
            time.sleep(compute_retry_delay_seconds(attempt, retry_after))
            continue

        if resp.status_code >= 400:
            if stream:
                try:
                    resp.read()
                finally:
                    resp.close()
            raise parse_error_response(resp)
        return resp

    raise BoxFabTransportError(f"{method} {url} failed: {last_exc}")


async def send_port_request_async(
    http: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    max_retries: int,
    accept: str = "application/json",
    json_body: Any = None,
    timeout: float | httpx.Timeout | None = None,
    stream: bool = False,
) -> httpx.Response:
    """Async version of `send_port_request_sync` for sandbox-exposed port calls."""
    can_retry = method.upper() in IDEMPOTENT_METHODS
    attempts = (max_retries + 1) if can_retry else 1
    last_exc: Exception | None = None

    for attempt in range(attempts):
        req = _build_port_httpx_request(
            method,
            url,
            accept=accept,
            json_body=json_body,
            timeout=timeout,
        )
        try:
            resp = await http.send(req, stream=stream)
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                await asyncio.sleep(compute_backoff_seconds(attempt))
                continue
            raise BoxFabTransportError(f"{method} {url} failed: {exc}") from exc

        if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < attempts:
            retry_after = resp.headers.get("retry-after")
            if stream:
                await resp.aclose()
            await asyncio.sleep(compute_retry_delay_seconds(attempt, retry_after))
            continue

        if resp.status_code >= 400:
            if stream:
                try:
                    await resp.aread()
                finally:
                    await resp.aclose()
            raise parse_error_response(resp)
        return resp

    raise BoxFabTransportError(f"{method} {url} failed: {last_exc}")


def request_sync(
    http: httpx.Client,
    method: str,
    path: str,
    *,
    max_retries: int,
    params: Mapping[str, Any] | None = None,
    json_body: Any = None,
    timeout: float | httpx.Timeout | None = None,
) -> httpx.Response:
    can_retry = method.upper() in IDEMPOTENT_METHODS
    attempts = (max_retries + 1) if can_retry else 1
    last_exc: Exception | None = None

    for attempt in range(attempts):
        try:
            resp = http.request(
                method,
                path,
                params=params,
                json=json_body,
                timeout=timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT,
            )
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                time.sleep(compute_backoff_seconds(attempt))
                continue
            raise BoxFabTransportError(f"{method} {path} failed: {exc}") from exc

        if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < attempts:
            time.sleep(compute_retry_delay_seconds(attempt, resp.headers.get("retry-after")))
            continue

        if resp.status_code >= 400:
            raise parse_error_response(resp)
        return resp

    raise BoxFabTransportError(f"{method} {path} failed: {last_exc}")


async def request_async(
    http: httpx.AsyncClient,
    method: str,
    path: str,
    *,
    max_retries: int,
    params: Mapping[str, Any] | None = None,
    json_body: Any = None,
    timeout: float | httpx.Timeout | None = None,
) -> httpx.Response:
    can_retry = method.upper() in IDEMPOTENT_METHODS
    attempts = (max_retries + 1) if can_retry else 1
    last_exc: Exception | None = None

    for attempt in range(attempts):
        try:
            resp = await http.request(
                method,
                path,
                params=params,
                json=json_body,
                timeout=timeout if timeout is not None else httpx.USE_CLIENT_DEFAULT,
            )
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                await asyncio.sleep(compute_backoff_seconds(attempt))
                continue
            raise BoxFabTransportError(f"{method} {path} failed: {exc}") from exc

        if resp.status_code in RETRYABLE_STATUS_CODES and attempt + 1 < attempts:
            await asyncio.sleep(
                compute_retry_delay_seconds(attempt, resp.headers.get("retry-after"))
            )
            continue

        if resp.status_code >= 400:
            raise parse_error_response(resp)
        return resp

    raise BoxFabTransportError(f"{method} {path} failed: {last_exc}")
