"""Unit tests for synchronous and asynchronous `sbx.code_interpreter` (`:49999`) helpers."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest

from boxfab_sdk import (
    CODE_INTERPRETER_PORT,
    AsyncBoxFabClient,
    BoxFabClient,
    BoxFabNotFoundError,
    BoxFabTransportError,
    BoxFabValidationError,
    ExecutionError,
    ExecutionOutput,
)


def _sample_sandbox(sandbox_id: str = "sb-ci01") -> dict[str, Any]:
    return {
        "sandbox_id": sandbox_id,
        "template": "code-interpreter-python",
        "state": "running",
        "host_id": "worker-01",
        "requested_compute": {
            "vcpu_milli": 2000,
            "max_vcpus": 8,
            "mem_mib": 2048,
            "max_mem_mib": 8192,
            "disk_mib": 10240,
        },
        "actual_plugged_mem_mib": 2048,
        "placement": "shared",
        "created_at_unix": 1798390000,
        "expires_at_unix": 1798390900,
        "base_url": f"https://{sandbox_id}.us-west-1.boxfab.dev",
        "metadata": {},
    }


def _ndjson_bytes(*events: dict[str, Any]) -> bytes:
    return "".join(json.dumps(ev) + "\n" for ev in events).encode("utf-8")


class _SplitChunkSyncStream(httpx.SyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    def __iter__(self) -> Any:
        yield from self._chunks


class _SplitChunkAsyncStream(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def __aiter__(self) -> Any:
        for chunk in self._chunks:
            yield chunk


def test_code_interpreter_ndjson_json_errors_and_context_lifecycle_sync() -> None:
    expose_calls = 0
    seen_port_requests: list[tuple[str, str, dict[str, str], Any, dict[str, Any]]] = []
    port_url = "https://49999-sb-ci01.us-west-1.boxfab.dev"

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal expose_calls
        url = str(request.url)
        body = json.loads(request.content) if request.content else None

        if url == "https://us-west-1.boxfab.dev/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox())
        if (
            url == "https://us-west-1.boxfab.dev/v1/sandboxes/sb-ci01"
            and request.method == "DELETE"
        ):
            return httpx.Response(204)
        if url == "https://us-west-1.boxfab.dev/v1/sandboxes/sb-ci01/ports":
            expose_calls += 1
            assert request.headers["Authorization"] == "Bearer fab_live_secret"
            assert body == {"port": CODE_INTERPRETER_PORT}
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "sb-ci01",
                    "port": CODE_INTERPRETER_PORT,
                    "url": f"{port_url}/",
                },
            )

        if url.startswith(port_url):
            # Rack API key must NEVER be sent to guest-exposed ports.
            assert "authorization" not in {k.lower() for k in request.headers}
            seen_port_requests.append(
                (
                    request.method,
                    request.url.path,
                    dict(request.headers),
                    body,
                    dict(request.extensions.get("timeout", {})),
                )
            )

            if request.url.path == "/health" and request.method == "GET":
                return httpx.Response(
                    200,
                    json={
                        "status": "ok",
                        "default_context_ready": True,
                        "contexts": 1,
                        "languages": ["bash", "python"],
                    },
                )
            if request.url.path == "/contexts" and request.method == "POST":
                lang = (body or {}).get("language", "python")
                cwd = (body or {}).get("cwd", "/workspace")
                return httpx.Response(200, json={"id": "ctx_py_1", "language": lang, "cwd": cwd})
            if request.url.path == "/contexts" and request.method == "GET":
                return httpx.Response(
                    200,
                    json=[{"id": "ctx_py_1", "language": "python", "cwd": "/workspace/app"}],
                )
            if request.url.path == "/contexts/ctx_py_1/restart" and request.method == "POST":
                return httpx.Response(
                    200,
                    json={"id": "ctx_py_1", "language": "python", "cwd": "/workspace/app"},
                )
            if request.url.path == "/contexts/ctx_py_1" and request.method == "DELETE":
                return httpx.Response(204)
            if request.url.path == "/contexts/missing" and request.method == "DELETE":
                return httpx.Response(404, json={"detail": "Context 'missing' not found"})

            if request.url.path == "/execute" and request.method == "POST":
                assert isinstance(body, dict)
                code = body["code"]
                if code == "ndjson_rich":
                    raw = _ndjson_bytes(
                        {"type": "stdout", "text": "hello ", "timestamp": 1001},
                        {"type": "stdout", "text": "world\n", "timestamp": 1002},
                        {"type": "stderr", "text": "warn\n", "timestamp": 1003},
                        {
                            "type": "result",
                            "is_main_result": False,
                            "png": "iVBORw0KGgo=",
                            "svg": "<svg/>",
                            "html": "<b>chart</b>",
                        },
                        {
                            "type": "result",
                            "is_main_result": True,
                            "text": "42",
                            "json": {"answer": 42, "zero": 0},
                            "extra": {"application/vnd.custom+json": {"v": 1}},
                        },
                        {"type": "number_of_executions", "execution_count": 3},
                        {"type": "end"},
                    )
                    # Split mid-line to test incremental NDJSON buffering.
                    split_at = len(raw) // 2
                    return httpx.Response(
                        200,
                        headers={"Content-Type": "application/x-ndjson"},
                        stream=_SplitChunkSyncStream([raw[:split_at], raw[split_at:]]),
                    )
                if code == "json_aggregated":
                    return httpx.Response(
                        200,
                        headers={"Content-Type": "application/json"},
                        json={
                            "stdout": "agg stdout\n",
                            "stderr": "",
                            "results": [
                                {"is_main_result": True, "text": "7", "json": 7},
                            ],
                            "error": None,
                            "execution_count": 4,
                        },
                    )
                if code == "runtime_error":
                    return httpx.Response(
                        200,
                        headers={"Content-Type": "application/x-ndjson"},
                        content=_ndjson_bytes(
                            {"type": "stdout", "text": "before boom\n"},
                            {
                                "type": "error",
                                "name": "ZeroDivisionError",
                                "value": "division by zero",
                                "traceback": "Traceback...\nZeroDivisionError: division by zero",
                            },
                            {"type": "number_of_executions", "execution_count": 5},
                            {"type": "end"},
                        ),
                    )
                if code == "bad_lang":
                    return httpx.Response(
                        400,
                        json={
                            "detail": (
                                "Unsupported language 'ruby'; supported: ['bash', 'python']"
                            )
                        },
                    )
                if code == "bad_stream":
                    return httpx.Response(
                        200,
                        headers={"Content-Type": "application/x-ndjson"},
                        content=b"{not-json\n",
                    )

        raise AssertionError(f"unexpected {request.method} {url}")

    with (
        BoxFabClient(
            rack_url="https://us-west-1.boxfab.dev",
            api_key="fab_live_secret",
            timeout=20.0,
            transport=httpx.MockTransport(handler),
        ) as client,
        client.sandboxes.create("code-interpreter-python") as sbx,
    ):
        # 1. Health check triggers port 49999 expose once and caches it.
        health = sbx.code_interpreter.health()
        assert health.status == "ok"
        assert health.default_context_ready is True
        assert health.languages == ["bash", "python"]
        assert expose_calls == 1

        # 2. Context lifecycle
        ctx = sbx.code_interpreter.create_context(language="python", cwd="/workspace/app")
        assert ctx.id == "ctx_py_1"
        assert ctx.language == "python"
        assert ctx.cwd == "/workspace/app"
        assert seen_port_requests[-1][3] == {"language": "python", "cwd": "/workspace/app"}

        # Calling create_context() with no args sends {} so server chooses default language.
        sbx.code_interpreter.create_context()
        assert seen_port_requests[-1][3] == {}

        contexts = sbx.code_interpreter.list_contexts()
        assert len(contexts) == 1 and contexts[0].id == "ctx_py_1"

        restarted = sbx.code_interpreter.restart_context(ctx.id)
        assert restarted.id == "ctx_py_1"

        # 3. NDJSON streaming execution with callbacks & extended timeout
        streamed_stdout: list[str] = []
        streamed_stderr: list[str] = []
        streamed_results: list[ExecutionOutput] = []

        res = sbx.code_interpreter.run_code(
            "ndjson_rich",
            language="python",
            context_id=ctx.id,
            env={"APP_ENV": "test"},
            timeout_seconds=45.0,
            on_stdout=streamed_stdout.append,
            on_stderr=streamed_stderr.append,
            on_result=streamed_results.append,
        )
        assert res.ok is True
        assert res.error is None
        assert res.execution_count == 3
        assert res.logs.stdout == ["hello ", "world\n"]
        assert res.logs.stderr == ["warn\n"]
        assert streamed_stdout == ["hello ", "world\n"]
        assert streamed_stderr == ["warn\n"]
        assert len(res.results) == 2
        assert len(streamed_results) == 2
        assert res.results[0].png == "iVBORw0KGgo="
        assert res.results[0].svg == "<svg/>"
        assert res.results[0].html == "<b>chart</b>"
        assert res.results[0].is_main_result is False
        assert res.results[1].text == "42"
        assert res.results[1].json == {"answer": 42, "zero": 0}
        assert res.results[1].is_main_result is True
        assert res.results[1].data["application/vnd.custom+json"] == {"v": 1}
        assert res.text == "42"

        # Verify wire payload & HTTP timeout extension (45 + 15 = 60s > 20s client timeout)
        assert seen_port_requests[-1][3] == {
            "code": "ndjson_rich",
            "language": "python",
            "context_id": "ctx_py_1",
            "env_vars": {"APP_ENV": "test"},
            "timeout_secs": 45.0,
        }
        assert seen_port_requests[-1][4]["read"] == 60.0

        # 4. Aggregated JSON response handling
        agg = sbx.code_interpreter.run_code("json_aggregated")
        assert agg.ok is True
        assert agg.logs.stdout == ["agg stdout\n"]
        assert agg.logs.stderr == []
        assert agg.text == "7"
        assert agg.results[0].json == 7
        assert agg.execution_count == 4

        # 5. Runtime execution error
        seen_errors: list[ExecutionError] = []
        err_res = sbx.code_interpreter.run_code("runtime_error", on_error=seen_errors.append)
        assert err_res.ok is False
        assert err_res.error is not None
        assert err_res.error.name == "ZeroDivisionError"
        assert err_res.error.value == "division by zero"
        assert "ZeroDivisionError" in err_res.error.traceback
        assert err_res.logs.stdout == ["before boom\n"]
        assert err_res.execution_count == 5
        assert len(seen_errors) == 1

        # 6. HTTP validation & not-found errors surface clean `detail` messages
        with pytest.raises(BoxFabValidationError, match="Unsupported language 'ruby'"):
            sbx.code_interpreter.run_code("bad_lang", language="ruby")

        with pytest.raises(BoxFabNotFoundError, match="Context 'missing' not found"):
            sbx.code_interpreter.destroy_context("missing")

        with pytest.raises(BoxFabTransportError, match="stream failed"):
            sbx.code_interpreter.run_code("bad_stream")

        with pytest.raises(ValueError, match="timeout_seconds"):
            sbx.code_interpreter.run_code("1+1", timeout_seconds=0)

        sbx.code_interpreter.destroy_context(ctx.id)

        # Port 49999 was exposed ONCE across all calls.
        assert expose_calls == 1


@pytest.mark.asyncio
async def test_code_interpreter_async_single_flight_and_streaming() -> None:
    expose_calls = 0
    port_url = "https://49999-sb-ci-async.us-west-1.boxfab.dev"

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal expose_calls
        url = str(request.url)
        body = json.loads(request.content) if request.content else None

        if url == "https://us-west-1.boxfab.dev/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox("sb-ci-async"))
        if (
            url == "https://us-west-1.boxfab.dev/v1/sandboxes/sb-ci-async"
            and request.method == "DELETE"
        ):
            return httpx.Response(204)
        if url == "https://us-west-1.boxfab.dev/v1/sandboxes/sb-ci-async/ports":
            expose_calls += 1
            return httpx.Response(
                200,
                json={"sandbox_id": "sb-ci-async", "port": 49999, "url": port_url},
            )
        if url == f"{port_url}/health":
            assert "authorization" not in {k.lower() for k in request.headers}
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "default_context_ready": True,
                    "contexts": 1,
                    "languages": ["bash", "javascript", "typescript"],
                    "runtime": "bun 1.5.0",
                },
            )
        if url == f"{port_url}/contexts" and request.method == "POST":
            return httpx.Response(
                200, json={"id": "ctx_ts_1", "language": "typescript", "cwd": "/workspace"}
            )
        if url == f"{port_url}/contexts/ctx_ts_1" and request.method == "DELETE":
            return httpx.Response(204)
        if url == f"{port_url}/execute" and request.method == "POST":
            assert isinstance(body, dict)
            if body["code"] == "json_mode":
                return httpx.Response(
                    200,
                    headers={"Content-Type": "application/json"},
                    json={
                        "stdout": "done\n",
                        "stderr": "",
                        "results": [{"is_main_result": True, "text": "ok", "json": {"ok": True}}],
                        "error": None,
                        "execution_count": 2,
                    },
                )
            raw = _ndjson_bytes(
                {"type": "stdout", "text": "async line\n"},
                {"type": "result", "is_main_result": True, "text": "99", "json": 99},
                {"type": "number_of_executions", "execution_count": 1},
                {"type": "end"},
            )
            return httpx.Response(
                200,
                headers={"Content-Type": "application/x-ndjson"},
                stream=_SplitChunkAsyncStream([raw[:25], raw[25:]]),
            )
        raise AssertionError(f"unexpected {request.method} {url}")

    async with (
        AsyncBoxFabClient(
            rack_url="https://us-west-1.boxfab.dev",
            api_key="fab_live_secret",
            transport=httpx.MockTransport(handler),
        ) as client,
        await client.sandboxes.create("code-interpreter-js") as sbx,
    ):
        # Concurrent calls share a single expose(49999) round-trip.
        h1, h2 = await asyncio.gather(
            sbx.code_interpreter.health(),
            sbx.code_interpreter.health(),
        )
        assert expose_calls == 1
        assert h1.runtime == "bun 1.5.0"
        assert h2.status == "ok"

        ctx = await sbx.code_interpreter.create_context(language="typescript")
        assert ctx.id == "ctx_ts_1"

        seen_out: list[str] = []

        async def on_stdout_async(chunk: str) -> None:
            seen_out.append(chunk)

        res = await sbx.code_interpreter.run_code(
            "console.log('async line'); 99",
            language="typescript",
            context_id=ctx.id,
            on_stdout=on_stdout_async,
        )
        assert res.ok is True
        assert res.text == "99"
        assert res.results[0].json == 99
        assert seen_out == ["async line\n"]

        agg = await sbx.code_interpreter.run_code("json_mode")
        assert agg.text == "ok"
        assert agg.execution_count == 2

        await sbx.code_interpreter.destroy_context(ctx.id)
        assert expose_calls == 1
