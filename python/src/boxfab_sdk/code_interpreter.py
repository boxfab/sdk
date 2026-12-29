"""Typed stateful Code Interpreter helpers (`:49999`) for Python & JS/TS/Bash sandboxes."""

from __future__ import annotations

import asyncio
import inspect
import json
import threading
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import httpx

from ._transport import (
    compute_exec_timeout_seconds,
    send_port_request_async,
    send_port_request_sync,
)
from .errors import BoxFabTransportError
from .models import (
    CodeContext,
    CodeExecutionResult,
    CodeInterpreterHealth,
    ExecutionError,
    ExecutionLogs,
    ExecutionOutput,
)

if TYPE_CHECKING:
    from .client import AsyncSandbox, Sandbox

CODE_INTERPRETER_PORT = 49999


def _encode_context_id(context_id: str) -> str:
    return quote(context_id, safe="")


def _build_create_context_payload(
    *,
    language: str | None,
    cwd: str | None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    if language is not None:
        payload["language"] = language
    if cwd is not None:
        payload["cwd"] = cwd
    return payload


def _build_execute_payload(
    code: str,
    *,
    language: str | None,
    context_id: str | None,
    env: Mapping[str, str] | None,
    timeout_seconds: float | None,
) -> dict[str, Any]:
    if timeout_seconds is not None and timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")
    payload: dict[str, Any] = {"code": code}
    if language is not None:
        payload["language"] = language
    if context_id is not None:
        payload["context_id"] = context_id
    if env:
        payload["env_vars"] = {str(k): str(v) for k, v in env.items()}
    if timeout_seconds is not None:
        payload["timeout_secs"] = float(timeout_seconds)
    return payload


def _is_aggregated_json_content_type(content_type: str | None) -> bool:
    lower = (content_type or "").lower()
    if "ndjson" in lower:
        return False
    return "application/json" in lower


def _is_aggregated_payload(obj: Any) -> bool:
    if not isinstance(obj, dict) or "type" in obj:
        return False
    return any(
        key in obj for key in ("results", "stdout", "stderr", "error", "execution_count")
    )


def _normalize_log_chunks(raw: Any) -> list[str]:
    if isinstance(raw, list):
        return [str(item) for item in raw if str(item)]
    if isinstance(raw, str) and raw:
        return [raw]
    return []


class _NdjsonLineBuffer:
    """Incremental NDJSON line splitter handling split chunks and CRLF endings."""

    def __init__(self) -> None:
        self._buf = ""

    def feed(self, chunk: str) -> list[str]:
        if not chunk:
            return []
        data = self._buf + chunk
        lines: list[str] = []
        start = 0
        while True:
            idx = data.find("\n", start)
            if idx == -1:
                self._buf = data[start:]
                break
            line = data[start:idx].rstrip("\r")
            if line.strip():
                lines.append(line)
            start = idx + 1
        return lines

    def flush(self) -> list[str]:
        tail = self._buf.rstrip("\r")
        self._buf = ""
        return [tail] if tail.strip() else []


def _fold_aggregated_sync(
    payload: Any,
    *,
    on_stdout: Callable[[str], Any] | None = None,
    on_stderr: Callable[[str], Any] | None = None,
    on_result: Callable[[ExecutionOutput], Any] | None = None,
    on_error: Callable[[ExecutionError], Any] | None = None,
) -> CodeExecutionResult:
    if not isinstance(payload, dict):
        raise BoxFabTransportError("Code Interpreter /execute returned a non-object JSON payload.")

    stdout_chunks = _normalize_log_chunks(payload.get("stdout"))
    stderr_chunks = _normalize_log_chunks(payload.get("stderr"))
    for chunk in stdout_chunks:
        if on_stdout is not None:
            on_stdout(chunk)
    for chunk in stderr_chunks:
        if on_stderr is not None:
            on_stderr(chunk)

    raw_results = payload.get("results")
    results: list[ExecutionOutput] = []
    if isinstance(raw_results, list):
        for item in raw_results:
            output = ExecutionOutput.from_wire(item)
            results.append(output)
            if on_result is not None:
                on_result(output)

    error: ExecutionError | None = None
    if payload.get("error") is not None:
        error = ExecutionError.from_wire(payload["error"])
        if on_error is not None:
            on_error(error)

    raw_count = payload.get("execution_count")
    execution_count = int(raw_count) if raw_count is not None else None
    return CodeExecutionResult(
        logs=ExecutionLogs(stdout=stdout_chunks, stderr=stderr_chunks),
        results=results,
        error=error,
        execution_count=execution_count,
    )


async def _maybe_await(result: Any) -> None:
    if inspect.isawaitable(result):
        await result


async def _fold_aggregated_async(
    payload: Any,
    *,
    on_stdout: Callable[[str], Any] | None = None,
    on_stderr: Callable[[str], Any] | None = None,
    on_result: Callable[[ExecutionOutput], Any] | None = None,
    on_error: Callable[[ExecutionError], Any] | None = None,
) -> CodeExecutionResult:
    if not isinstance(payload, dict):
        raise BoxFabTransportError("Code Interpreter /execute returned a non-object JSON payload.")

    stdout_chunks = _normalize_log_chunks(payload.get("stdout"))
    stderr_chunks = _normalize_log_chunks(payload.get("stderr"))
    for chunk in stdout_chunks:
        if on_stdout is not None:
            await _maybe_await(on_stdout(chunk))
    for chunk in stderr_chunks:
        if on_stderr is not None:
            await _maybe_await(on_stderr(chunk))

    raw_results = payload.get("results")
    results: list[ExecutionOutput] = []
    if isinstance(raw_results, list):
        for item in raw_results:
            output = ExecutionOutput.from_wire(item)
            results.append(output)
            if on_result is not None:
                await _maybe_await(on_result(output))

    error: ExecutionError | None = None
    if payload.get("error") is not None:
        error = ExecutionError.from_wire(payload["error"])
        if on_error is not None:
            await _maybe_await(on_error(error))

    raw_count = payload.get("execution_count")
    execution_count = int(raw_count) if raw_count is not None else None
    return CodeExecutionResult(
        logs=ExecutionLogs(stdout=stdout_chunks, stderr=stderr_chunks),
        results=results,
        error=error,
        execution_count=execution_count,
    )


class SandboxCodeInterpreter:
    """Synchronous typed helper for stateful code execution on sandbox port `49999`.

    Automatically exposes and caches port `49999` via `sbx.ports.expose(49999)` on first call.
    Works seamlessly with both `code-interpreter-python` (Python + Bash) and
    `code-interpreter-js` (TypeScript + JavaScript + Bash) templates.
    """

    def __init__(self, sandbox: Sandbox) -> None:
        self._sandbox = sandbox
        self._base_url: str | None = None
        self._url_lock = threading.Lock()

    def resolve_url(self) -> str:
        """Resolve and cache the exposed public URL for port `49999`."""
        cached = self._base_url
        if cached is not None:
            return cached
        with self._url_lock:
            cached = self._base_url
            if cached is not None:
                return cached
            exposed = self._sandbox.ports.expose(CODE_INTERPRETER_PORT)
            resolved = exposed.url.rstrip("/")
            self._base_url = resolved
            return resolved

    def health(self) -> CodeInterpreterHealth:
        """Check readiness of the sandbox Code Interpreter server (`GET /health`)."""
        base_url = self.resolve_url()
        resp = send_port_request_sync(
            self._sandbox._client._http,
            "GET",
            f"{base_url}/health",
            max_retries=self._sandbox._client._max_retries,
        )
        return CodeInterpreterHealth.from_wire(resp.json())

    def list_contexts(self) -> list[CodeContext]:
        """List active stateful execution contexts (`GET /contexts`)."""
        base_url = self.resolve_url()
        resp = send_port_request_sync(
            self._sandbox._client._http,
            "GET",
            f"{base_url}/contexts",
            max_retries=self._sandbox._client._max_retries,
        )
        raw = resp.json()
        if not isinstance(raw, list):
            raise BoxFabTransportError("Code Interpreter GET /contexts returned invalid JSON.")
        return [CodeContext.from_wire(item) for item in raw]

    def create_context(
        self,
        language: str | None = None,
        cwd: str | None = None,
    ) -> CodeContext:
        """Create an isolated stateful execution context (`POST /contexts`)."""
        base_url = self.resolve_url()
        payload = _build_create_context_payload(language=language, cwd=cwd)
        resp = send_port_request_sync(
            self._sandbox._client._http,
            "POST",
            f"{base_url}/contexts",
            max_retries=self._sandbox._client._max_retries,
            json_body=payload,
        )
        return CodeContext.from_wire(resp.json())

    def restart_context(self, context_id: str) -> CodeContext:
        """Reset an existing context back to a clean state (`POST /contexts/{id}/restart`)."""
        base_url = self.resolve_url()
        resp = send_port_request_sync(
            self._sandbox._client._http,
            "POST",
            f"{base_url}/contexts/{_encode_context_id(context_id)}/restart",
            max_retries=self._sandbox._client._max_retries,
        )
        return CodeContext.from_wire(resp.json())

    def destroy_context(self, context_id: str) -> None:
        """Shut down and remove an existing execution context (`DELETE /contexts/{id}`)."""
        base_url = self.resolve_url()
        send_port_request_sync(
            self._sandbox._client._http,
            "DELETE",
            f"{base_url}/contexts/{_encode_context_id(context_id)}",
            max_retries=self._sandbox._client._max_retries,
        )

    def run_code(
        self,
        code: str,
        *,
        language: str | None = None,
        context_id: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: float | None = None,
        on_stdout: Callable[[str], Any] | None = None,
        on_stderr: Callable[[str], Any] | None = None,
        on_result: Callable[[ExecutionOutput], Any] | None = None,
        on_error: Callable[[ExecutionError], Any] | None = None,
    ) -> CodeExecutionResult:
        """Execute code in a stateful kernel/shell context (`POST /execute`).

        Streams NDJSON events by default and also supports aggregated JSON responses.
        """
        payload = _build_execute_payload(
            code,
            language=language,
            context_id=context_id,
            env=env,
            timeout_seconds=timeout_seconds,
        )
        base_url = self.resolve_url()
        url = f"{base_url}/execute"
        request_timeout = compute_exec_timeout_seconds(
            self._sandbox._client._timeout,
            timeout_seconds,
        )
        resp = send_port_request_sync(
            self._sandbox._client._http,
            "POST",
            url,
            max_retries=self._sandbox._client._max_retries,
            accept="application/x-ndjson",
            json_body=payload,
            timeout=request_timeout,
            stream=True,
        )
        try:
            if _is_aggregated_json_content_type(resp.headers.get("content-type")):
                resp.read()
                try:
                    data = resp.json()
                except json.JSONDecodeError as exc:
                    raise BoxFabTransportError(f"POST {url} returned invalid JSON: {exc}") from exc
                return _fold_aggregated_sync(
                    data,
                    on_stdout=on_stdout,
                    on_stderr=on_stderr,
                    on_result=on_result,
                    on_error=on_error,
                )

            stdout_chunks: list[str] = []
            stderr_chunks: list[str] = []
            results: list[ExecutionOutput] = []
            error: ExecutionError | None = None
            execution_count: int | None = None
            splitter = _NdjsonLineBuffer()

            def _handle_line(line: str) -> CodeExecutionResult | None:
                nonlocal error, execution_count
                ev = json.loads(line)
                if _is_aggregated_payload(ev):
                    return _fold_aggregated_sync(
                        ev,
                        on_stdout=on_stdout,
                        on_stderr=on_stderr,
                        on_result=on_result,
                        on_error=on_error,
                    )
                if not isinstance(ev, dict):
                    return None
                ev_type = ev.get("type")
                if ev_type == "stdout":
                    text = str(ev.get("text", ""))
                    if text:
                        stdout_chunks.append(text)
                        if on_stdout is not None:
                            on_stdout(text)
                elif ev_type == "stderr":
                    text = str(ev.get("text", ""))
                    if text:
                        stderr_chunks.append(text)
                        if on_stderr is not None:
                            on_stderr(text)
                elif ev_type == "result":
                    output = ExecutionOutput.from_wire(ev)
                    results.append(output)
                    if on_result is not None:
                        on_result(output)
                elif ev_type == "error":
                    error = ExecutionError.from_wire(ev)
                    if on_error is not None:
                        on_error(error)
                elif ev_type == "number_of_executions":
                    raw_count = ev.get("execution_count")
                    if raw_count is not None:
                        execution_count = int(raw_count)
                return None

            try:
                for chunk in resp.iter_text():
                    for line in splitter.feed(chunk):
                        agg = _handle_line(line)
                        if agg is not None:
                            return agg
                for line in splitter.flush():
                    agg = _handle_line(line)
                    if agg is not None:
                        return agg
            except (httpx.HTTPError, json.JSONDecodeError, ValueError) as exc:
                raise BoxFabTransportError(f"POST {url} stream failed: {exc}") from exc

            return CodeExecutionResult(
                logs=ExecutionLogs(stdout=stdout_chunks, stderr=stderr_chunks),
                results=results,
                error=error,
                execution_count=execution_count,
            )
        finally:
            resp.close()


class AsyncSandboxCodeInterpreter:
    """Asynchronous typed helper for stateful code execution on sandbox port `49999`.

    Automatically exposes and caches port `49999` via `await sbx.ports.expose(49999)` on first
    call. Supports both synchronous and asynchronous streaming callbacks.
    """

    def __init__(self, sandbox: AsyncSandbox) -> None:
        self._sandbox = sandbox
        self._base_url: str | None = None
        self._url_lock = asyncio.Lock()

    async def resolve_url(self) -> str:
        """Resolve and cache the exposed public URL for port `49999` (single-flight)."""
        cached = self._base_url
        if cached is not None:
            return cached
        async with self._url_lock:
            cached = self._base_url
            if cached is not None:
                return cached
            exposed = await self._sandbox.ports.expose(CODE_INTERPRETER_PORT)
            resolved = exposed.url.rstrip("/")
            self._base_url = resolved
            return resolved

    async def health(self) -> CodeInterpreterHealth:
        """Check readiness of the sandbox Code Interpreter server (`GET /health`)."""
        base_url = await self.resolve_url()
        resp = await send_port_request_async(
            self._sandbox._client._http,
            "GET",
            f"{base_url}/health",
            max_retries=self._sandbox._client._max_retries,
        )
        return CodeInterpreterHealth.from_wire(resp.json())

    async def list_contexts(self) -> list[CodeContext]:
        """List active stateful execution contexts (`GET /contexts`)."""
        base_url = await self.resolve_url()
        resp = await send_port_request_async(
            self._sandbox._client._http,
            "GET",
            f"{base_url}/contexts",
            max_retries=self._sandbox._client._max_retries,
        )
        raw = resp.json()
        if not isinstance(raw, list):
            raise BoxFabTransportError("Code Interpreter GET /contexts returned invalid JSON.")
        return [CodeContext.from_wire(item) for item in raw]

    async def create_context(
        self,
        language: str | None = None,
        cwd: str | None = None,
    ) -> CodeContext:
        """Create an isolated stateful execution context (`POST /contexts`)."""
        base_url = await self.resolve_url()
        payload = _build_create_context_payload(language=language, cwd=cwd)
        resp = await send_port_request_async(
            self._sandbox._client._http,
            "POST",
            f"{base_url}/contexts",
            max_retries=self._sandbox._client._max_retries,
            json_body=payload,
        )
        return CodeContext.from_wire(resp.json())

    async def restart_context(self, context_id: str) -> CodeContext:
        """Reset an existing context back to a clean state (`POST /contexts/{id}/restart`)."""
        base_url = await self.resolve_url()
        resp = await send_port_request_async(
            self._sandbox._client._http,
            "POST",
            f"{base_url}/contexts/{_encode_context_id(context_id)}/restart",
            max_retries=self._sandbox._client._max_retries,
        )
        return CodeContext.from_wire(resp.json())

    async def destroy_context(self, context_id: str) -> None:
        """Shut down and remove an existing execution context (`DELETE /contexts/{id}`)."""
        base_url = await self.resolve_url()
        await send_port_request_async(
            self._sandbox._client._http,
            "DELETE",
            f"{base_url}/contexts/{_encode_context_id(context_id)}",
            max_retries=self._sandbox._client._max_retries,
        )

    async def run_code(
        self,
        code: str,
        *,
        language: str | None = None,
        context_id: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: float | None = None,
        on_stdout: Callable[[str], Any] | None = None,
        on_stderr: Callable[[str], Any] | None = None,
        on_result: Callable[[ExecutionOutput], Any] | None = None,
        on_error: Callable[[ExecutionError], Any] | None = None,
    ) -> CodeExecutionResult:
        """Execute code in a stateful kernel/shell context (`POST /execute`).

        Streams NDJSON events by default and also supports aggregated JSON responses.
        """
        payload = _build_execute_payload(
            code,
            language=language,
            context_id=context_id,
            env=env,
            timeout_seconds=timeout_seconds,
        )
        base_url = await self.resolve_url()
        url = f"{base_url}/execute"
        request_timeout = compute_exec_timeout_seconds(
            self._sandbox._client._timeout,
            timeout_seconds,
        )
        resp = await send_port_request_async(
            self._sandbox._client._http,
            "POST",
            url,
            max_retries=self._sandbox._client._max_retries,
            accept="application/x-ndjson",
            json_body=payload,
            timeout=request_timeout,
            stream=True,
        )
        try:
            if _is_aggregated_json_content_type(resp.headers.get("content-type")):
                await resp.aread()
                try:
                    data = resp.json()
                except json.JSONDecodeError as exc:
                    raise BoxFabTransportError(f"POST {url} returned invalid JSON: {exc}") from exc
                return await _fold_aggregated_async(
                    data,
                    on_stdout=on_stdout,
                    on_stderr=on_stderr,
                    on_result=on_result,
                    on_error=on_error,
                )

            stdout_chunks: list[str] = []
            stderr_chunks: list[str] = []
            results: list[ExecutionOutput] = []
            error: ExecutionError | None = None
            execution_count: int | None = None
            splitter = _NdjsonLineBuffer()

            async def _handle_line(line: str) -> CodeExecutionResult | None:
                nonlocal error, execution_count
                ev = json.loads(line)
                if _is_aggregated_payload(ev):
                    return await _fold_aggregated_async(
                        ev,
                        on_stdout=on_stdout,
                        on_stderr=on_stderr,
                        on_result=on_result,
                        on_error=on_error,
                    )
                if not isinstance(ev, dict):
                    return None
                ev_type = ev.get("type")
                if ev_type == "stdout":
                    text = str(ev.get("text", ""))
                    if text:
                        stdout_chunks.append(text)
                        if on_stdout is not None:
                            await _maybe_await(on_stdout(text))
                elif ev_type == "stderr":
                    text = str(ev.get("text", ""))
                    if text:
                        stderr_chunks.append(text)
                        if on_stderr is not None:
                            await _maybe_await(on_stderr(text))
                elif ev_type == "result":
                    output = ExecutionOutput.from_wire(ev)
                    results.append(output)
                    if on_result is not None:
                        await _maybe_await(on_result(output))
                elif ev_type == "error":
                    error = ExecutionError.from_wire(ev)
                    if on_error is not None:
                        await _maybe_await(on_error(error))
                elif ev_type == "number_of_executions":
                    raw_count = ev.get("execution_count")
                    if raw_count is not None:
                        execution_count = int(raw_count)
                return None

            try:
                async for chunk in resp.aiter_text():
                    for line in splitter.feed(chunk):
                        agg = await _handle_line(line)
                        if agg is not None:
                            return agg
                for line in splitter.flush():
                    agg = await _handle_line(line)
                    if agg is not None:
                        return agg
            except (httpx.HTTPError, json.JSONDecodeError, ValueError) as exc:
                raise BoxFabTransportError(f"POST {url} stream failed: {exc}") from exc

            return CodeExecutionResult(
                logs=ExecutionLogs(stdout=stdout_chunks, stderr=stderr_chunks),
                results=results,
                error=error,
                execution_count=execution_count,
            )
        finally:
            await resp.aclose()
