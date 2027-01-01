"""Comprehensive unit tests for synchronous and asynchronous BoxFab Native API clients."""

from __future__ import annotations

import asyncio
import base64
import http.server
import json
import threading
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from boxfab_sdk import (
    DEFAULT_CONTROL_URL,
    AsyncBoxFabClient,
    BoxFabAuthError,
    BoxFabBuildError,
    BoxFabClient,
    BoxFabConfigError,
    BoxFabConflictError,
    BoxFabForbiddenError,
    BoxFabNotFoundError,
    BoxFabServerError,
    BoxFabServiceUnavailableError,
    BoxFabTransportError,
    BoxFabValidationError,
    BuildLogLine,
    BuildStatusEvent,
    ComputeSpec,
    DeclarativeSource,
    DeclarativeSpec,
    DockerfileSource,
    EgressConfig,
    OciImageSource,
    SandboxData,
    SecretBinding,
    Template,
    TemplateBuild,
)
from boxfab_sdk._transport import (
    iter_raw_sse_text_sync,
    parse_retry_after_seconds,
)


def _sample_sandbox(
    sandbox_id: str = "sb-01test",
    *,
    state: str = "running",
    vcpu_milli: int = 2000,
    mem_mib: int = 1024,
) -> dict[str, Any]:
    return {
        "sandbox_id": sandbox_id,
        "template": "base",
        "state": state,
        "host_id": "worker-01",
        "requested_compute": {
            "vcpu_milli": vcpu_milli,
            "max_vcpus": 8,
            "mem_mib": mem_mib,
            "max_mem_mib": 16384,
            "disk_mib": 10240,
        },
        "actual_plugged_mem_mib": mem_mib,
        "placement": "shared",
        "created_at_unix": 1798390000,
        "expires_at_unix": 1798390300,
        "base_url": f"https://{sandbox_id}.us-west1.boxfab.dev",
        "metadata": {"env": "test"},
    }


def _sample_template(template_id: str = "tpl_base", name: str = "base") -> dict[str, Any]:
    return {
        "template_id": template_id,
        "name": name,
        "digest": "abc123",
        "erofs_layer_digests": ["sha256:layer0"],
        "total_erofs_bytes": 123456,
        "has_warm_snapshot": True,
        "created_at_unix": 1798390000,
        "visibility": "platform",
        "slug": name,
        "version_digest": "abc123",
        "channel": "stable",
        "total_size_bytes": 123456,
        "cpu_profile": "intel-x86_64-f6m85",
        "prewarm_status": "ready",
    }


def _sample_build(
    build_id: str = "bld_01",
    status: str = "queued",
    *,
    template_name: str = "custom-py",
    template_id: str | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    resolved_tpl_id = template_id if template_id is not None else (
        "tpl_custom" if status == "ready" else None
    )
    return {
        "build_id": build_id,
        "template_name": template_name,
        "template_id": resolved_tpl_id,
        "visibility": "private",
        "status": status,
        "started_at_unix": 1798390000,
        "finished_at_unix": 1798390010 if status in ("ready", "failed") else None,
        "duration_ms": 10000 if status in ("ready", "failed") else 0,
        "error": error,
        "logs": [{"timestamp_unix": 1798390001, "stage": "build", "line": "FROM debian:13"}],
    }


def _sample_snapshot(
    snapshot_id: str = "snap_01abc",
    *,
    source_sandbox_id: str = "sb-01test",
    name: str | None = "warm-agent",
    memory_captured: bool = True,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "snapshot_id": snapshot_id,
        "tenant_id": "ten_alpha",
        "source_sandbox_id": source_sandbox_id,
        "base_template": "base",
        "memory_captured": memory_captured,
        "compute": {
            "vcpu_milli": 4000,
            "max_vcpus": 8,
            "mem_mib": 4096,
            "max_mem_mib": 16384,
            "disk_mib": 10240,
        },
        "actual_plugged_mem_mib": 4096,
        "host_id": "worker-01",
        "mem_bytes": 536870912 if memory_captured else 0,
        "disk_bytes": 134217728,
        "created_at_unix": 1798390020,
    }
    if name is not None:
        payload["name"] = name
    return payload


def test_config_normalization_and_env_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BOXFAB_RACK_URL", raising=False)
    monkeypatch.delenv("BOXFAB_API_KEY", raising=False)
    monkeypatch.delenv("BOXFAB_CONTROL_URL", raising=False)
    monkeypatch.delenv("BOXFAB_RACK_ID", raising=False)

    # Omitting both rack_url and control_url defaults to https://api.boxfab.io auto-discovery.
    with BoxFabClient(api_key="fab_live_abc") as default_client:
        assert default_client.control_url == DEFAULT_CONTROL_URL
        assert default_client.rack_url == ""

    with pytest.raises(BoxFabConfigError, match="rack_url"):
        BoxFabClient(rack_url="   ", api_key="fab_live_abc")

    with pytest.raises(BoxFabConfigError, match="control_url"):
        BoxFabClient(control_url="   ", api_key="fab_live_abc")

    with pytest.raises(BoxFabConfigError, match="api_key"):
        BoxFabClient(rack_url="us-west1.boxfab.dev")

    with BoxFabClient(rack_url="us-west1.boxfab.dev/", api_key="fab_live_abc") as client:
        assert client.rack_url == "https://us-west1.boxfab.dev"
        assert client.control_url is None

    with BoxFabClient(rack_url="http://198.51.100.10:3100/", api_key="fab_live_abc") as client:
        assert client.rack_url == "http://198.51.100.10:3100"
        assert client.control_url is None


def test_sync_client_full_lifecycle_and_native_features() -> None:
    seen: list[tuple[str, str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fab_live_secret"
        body = json.loads(request.content) if request.content else None
        seen.append((request.method, str(request.url), body))
        path = request.url.path

        if path == "/healthz":
            return httpx.Response(200, json={"status": "ok"})
        if path == "/v1/sandboxes" and request.method == "POST":
            assert isinstance(body, dict)
            assert body["template"] == "base"
            assert body["egress"] == {"preset": "web", "allow_domains": ["api.openai.com"]}
            assert body["secrets"] == [
                {
                    "env_var": "OPENAI_API_KEY",
                    "secret_ref": "openai_prod",
                    "allowed_hosts": ["api.openai.com"],
                    "header_name": "Authorization",
                }
            ]
            return httpx.Response(201, json=_sample_sandbox())
        if path == "/v1/sandboxes" and request.method == "GET":
            assert request.url.params.get("state") == "running"
            return httpx.Response(200, json={"sandboxes": [_sample_sandbox()]})
        if path == "/v1/sandboxes/sb-01test" and request.method == "GET":
            return httpx.Response(200, json=_sample_sandbox(vcpu_milli=4000, mem_mib=4096))
        if path == "/v1/sandboxes/sb-01test/scale":
            assert body == {
                "target_vcpu_milli": 4000,
                "target_mem_mib": 4096,
                "sync_guest_cpus": True,
            }
            return httpx.Response(200, json=_sample_sandbox(vcpu_milli=4000, mem_mib=4096))
        if path == "/v1/sandboxes/sb-01test/exec":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "hello\n",
                    "stderr": "",
                    "duration_ms": 12,
                    "truncated": False,
                },
            )
        if path == "/v1/sandboxes/sb-01test/files" and request.method == "PUT":
            assert isinstance(body, dict)
            return httpx.Response(
                200,
                json={"path": body["path"], "bytes_written": len(body["content"])},
            )
        if path == "/v1/sandboxes/sb-01test/files" and request.method == "GET":
            if request.url.params["path"] == "/workspace/bin.dat":
                return httpx.Response(
                    200,
                    json={
                        "path": "/workspace/bin.dat",
                        "content": base64.b64encode(b"\x00\xffboxfab").decode("ascii"),
                        "encoding": "base64",
                        "truncated": False,
                    },
                )
            return httpx.Response(
                200,
                json={
                    "path": "/workspace/hello.txt",
                    "content": "world",
                    "encoding": "utf8",
                    "truncated": False,
                },
            )
        if path == "/v1/sandboxes/sb-01test/files/list":
            return httpx.Response(
                200,
                json={
                    "path": "/workspace",
                    "entries": [
                        {
                            "name": "hello.txt",
                            "is_dir": False,
                            "size_bytes": 5,
                            "mtime_unix": 1798390001,
                        }
                    ],
                },
            )
        if path == "/v1/sandboxes/sb-01test/ports":
            assert body == {"port": 8080}
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "sb-01test",
                    "port": 8080,
                    "url": "https://8080-sb-01test.us-west1.boxfab.dev",
                },
            )
        if path == "/v1/sandboxes/sb-01test/telemetry":
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "sb-01test",
                    "state": "running",
                    "observed_at_unix": 1798390005,
                    "cpu_pct": 12.5,
                    "cpu_usage_usec": 125000,
                    "vcpu_quota_milli": 4000,
                    "mem_current_mib": 128.5,
                    "mem_plugged_mib": 4096,
                    "mem_max_mib": 16384,
                    "disk_used_mib": 64.0,
                    "disk_max_mib": 10240,
                    "metrics_fifo_available": True,
                    "samples": [
                        {
                            "timestamp_unix": 1798390005,
                            "cpu_pct": 12.5,
                            "mem_current_mib": 128.5,
                            "mem_plugged_mib": 4096,
                            "disk_used_mib": 64.0,
                        }
                    ],
                },
            )
        if path == "/v1/sandboxes/sb-01test/logs":
            assert request.url.params.get("limit") == "50"
            return httpx.Response(
                200,
                json={
                    "sandbox_id": "sb-01test",
                    "entries": [
                        {
                            "timestamp_unix": 1798390001,
                            "source": "lifecycle",
                            "level": "info",
                            "message": "sandbox created",
                        }
                    ],
                },
            )
        if path == "/v1/sandboxes/sb-01test/pause":
            return httpx.Response(
                200,
                json={
                    "checkpoint_id": "cp_01",
                    "sandbox_id": "sb-01test",
                    "label": "pause",
                    "mem_bytes": 1048576,
                    "disk_bytes": 2097152,
                    "created_at_unix": 1798390010,
                },
            )
        if path == "/v1/sandboxes/sb-01test/resume":
            return httpx.Response(200, json=_sample_sandbox(vcpu_milli=2000, mem_mib=2048))
        if path == "/v1/sandboxes/sb-01test/fork":
            assert body == {
                "count": 2,
                "ttl_seconds": 120,
                "branch_env_overrides": [{"B": "1"}, {"B": "2"}],
            }
            return httpx.Response(
                201,
                json={
                    "base_checkpoint": {
                        "checkpoint_id": "cp_fork",
                        "sandbox_id": "sb-01test",
                        "label": "fork",
                        "mem_bytes": 512,
                        "disk_bytes": 1024,
                        "created_at_unix": 1798390015,
                    },
                    "branches": [_sample_sandbox("sb-branch1"), _sample_sandbox("sb-branch2")],
                },
            )
        if path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected request {request.method} {request.url}")

    transport = httpx.MockTransport(handler)
    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=transport,
    ) as client:
        assert client.healthz() == {"status": "ok"}

        with client.sandboxes.create(
            "base",
            compute=ComputeSpec(vcpu_milli=2000, max_vcpus=8, mem_mib=1024, max_mem_mib=16384),
            egress=EgressConfig(preset="web", allow_domains=["api.openai.com"]),
            secrets=[
                SecretBinding(
                    env_var="OPENAI_API_KEY",
                    secret_ref="openai_prod",
                    allowed_hosts=["api.openai.com"],
                    header_name="Authorization",
                )
            ],
            placement="shared",
            metadata={"env": "test"},
        ) as sbx:
            assert sbx.sandbox_id == "sb-01test"
            assert len(client.sandboxes.list(state="running")) == 1

            sbx.scale(target_vcpu_milli=4000, target_mem_mib=4096, sync_guest_cpus=True)
            assert sbx.actual_plugged_mem_mib == 4096
            assert sbx.refresh().requested_compute.vcpu_milli == 4000

            exec_str = sbx.exec("echo hi")
            assert exec_str.ok and exec_str.stdout == "hello\n"
            assert seen[-1][2]["command"] == ["sh", "-lc", "echo hi"]

            sbx.exec(["python3", "-c", "print(1)"], cwd="/workspace", timeout_seconds=30)
            assert seen[-1][2]["command"] == ["python3", "-c", "print(1)"]

            sbx.files.write("/workspace/hello.txt", "world", mode=0o644)
            assert seen[-1][2]["encoding"] == "utf8"
            sbx.files.write("/workspace/bin.dat", b"\x00\xffboxfab")
            assert seen[-1][2]["encoding"] == "base64"

            assert sbx.files.read("/workspace/hello.txt").text == "world"
            assert sbx.files.read("/workspace/bin.dat").as_bytes() == b"\x00\xffboxfab"
            assert sbx.files.list("/workspace").entries[0].name == "hello.txt"

            port = sbx.ports.expose(8080)
            assert port.url == "https://8080-sb-01test.us-west1.boxfab.dev"

            tel = sbx.telemetry()
            assert tel.cpu_pct == 12.5 and len(tel.samples) == 1

            logs = sbx.logs(limit=50)
            assert logs.entries[0].source == "lifecycle"

            cp = sbx.pause()
            assert cp.checkpoint_id == "cp_01"
            assert sbx.state == "paused"

            sbx.resume(
                ttl_seconds=600,
                compute_override=ComputeSpec(
                    vcpu_milli=2000, max_vcpus=8, mem_mib=2048, max_mem_mib=16384
                ),
            )
            assert sbx.state == "running"
            assert sbx.actual_plugged_mem_mib == 2048

            forked = sbx.fork(
                count=2,
                ttl_seconds=120,
                branch_env_overrides=[{"B": "1"}, {"B": "2"}],
            )
            assert forked.base_checkpoint.checkpoint_id == "cp_fork"
            assert [b.sandbox_id for b in forked.branches] == ["sb-branch1", "sb-branch2"]
            for branch in forked.branches:
                branch.destroy()

    # Context manager exit must have destroyed sb-01test.
    assert any(m == "DELETE" and "/v1/sandboxes/sb-01test" in u for m, u, _ in seen)


def test_templates_and_sse_build_logs_sync() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/templates" and request.method == "GET":
            assert request.url.params.get("visibility") == "platform"
            return httpx.Response(200, json={"templates": [_sample_template()]})
        if path == "/v1/templates/build" and request.method == "POST":
            assert isinstance(body, dict)
            assert body["source_type"] == "oci_image"
            assert body["oci_image_ref"] == "python:3.15-slim"
            return httpx.Response(201, json=_sample_template("tpl_custom", "custom"))
        if path == "/v1/templates/builds" and request.method == "POST":
            assert isinstance(body, dict)
            assert body["source_type"] == "declarative"
            assert body["declarative"]["base_image"] == "debian:13-slim"
            return httpx.Response(202, json=_sample_build())
        if path == "/v1/templates/builds" and request.method == "GET":
            return httpx.Response(200, json={"builds": [_sample_build(status="ready")]})
        if path == "/v1/templates/builds/bld_01" and request.method == "GET":
            return httpx.Response(200, json=_sample_build(status="ready"))
        if path == "/v1/templates/builds/bld_01/logs" and request.method == "GET":
            log_ev = json.dumps(
                {"timestamp_unix": 1798390001, "stage": "build", "line": "step 1"}
            )
            status_ev = json.dumps(
                {
                    "status": "ready",
                    "template_id": "tpl_custom",
                    "duration_ms": 2500,
                    "error": None,
                }
            )
            sse_payload = (
                f": keepalive\n\nevent: log\ndata: {log_ev}\n\n"
                f"event: status\ndata: {status_ev}\n\n"
            )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_payload.encode("utf-8"),
            )
        if path == "/v1/templates/tpl_custom" and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {path}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        tpls = client.templates.list(visibility="platform")
        assert len(tpls) == 1 and tpls[0].slug == "base"

        built = client.templates.build("custom", OciImageSource("python:3.15-slim"))
        assert built.template_id == "tpl_custom"

        started = client.templates.start_build(
            "custom-py",
            DeclarativeSource(DeclarativeSpec(base_image="debian:13-slim", pip_packages=["httpx"])),
            ready_command="python3 --version",
        )
        assert started.build_id == "bld_01"
        assert len(client.templates.list_builds()) == 1
        assert client.templates.get_build("bld_01").status == "ready"

        events = list(client.templates.stream_build_logs("bld_01"))
        assert len(events) == 2
        assert events[0].event == "log" and events[0].log is not None
        assert events[0].log.line == "step 1"
        assert events[1].event == "status" and events[1].status is not None
        assert events[1].status.status == "ready"

        client.templates.delete("tpl_custom")


@pytest.mark.parametrize(
    ("status", "exc_cls"),
    [
        (400, BoxFabValidationError),
        (401, BoxFabAuthError),
        (403, BoxFabForbiddenError),
        (404, BoxFabNotFoundError),
        (409, BoxFabConflictError),
        (422, BoxFabValidationError),
        (500, BoxFabServerError),
        (503, BoxFabServiceUnavailableError),
    ],
)
def test_typed_error_mapping(status: int, exc_cls: type[Exception]) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status,
            json={"code": status, "error": "test_err", "message": f"boom {status}"},
        )

    with (
        BoxFabClient(
            rack_url="https://us-west1.boxfab.dev",
            api_key="fab_live_secret",
            max_retries=0,
            transport=httpx.MockTransport(handler),
        ) as client,
        pytest.raises(exc_cls, match=f"boom {status}"),
    ):
        client.sandboxes.get("sb-missing")


def test_retries_only_idempotent_methods() -> None:
    get_attempts = 0
    post_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal get_attempts, post_attempts
        if request.method == "GET":
            get_attempts += 1
            if get_attempts < 2:
                return httpx.Response(503, json={"error": "transient", "message": "retry me"})
            return httpx.Response(200, json={"status": "ok"})
        post_attempts += 1
        return httpx.Response(503, json={"error": "no_host", "message": "no capacity"})

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        max_retries=2,
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.healthz() == {"status": "ok"}
        assert get_attempts == 2

        with pytest.raises(BoxFabServiceUnavailableError):
            client.sandboxes.create("base")
        assert post_attempts == 1


@pytest.mark.asyncio
async def test_async_client_lifecycle_and_sse() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox())
        if path == "/v1/sandboxes/sb-01test/scale":
            return httpx.Response(200, json=_sample_sandbox(vcpu_milli=4000, mem_mib=2048))
        if path == "/v1/sandboxes/sb-01test/exec":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "async-ok",
                    "stderr": "",
                    "duration_ms": 5,
                    "truncated": False,
                },
            )
        if path == "/v1/sandboxes/sb-01test" and request.method == "DELETE":
            return httpx.Response(204)
        if path == "/v1/templates/builds" and request.method == "POST":
            return httpx.Response(202, json=_sample_build())
        if path == "/v1/templates/builds/bld_01/logs":
            log_ev = json.dumps({"timestamp_unix": 1, "stage": "pack", "line": "packing"})
            status_ev = json.dumps(
                {"status": "ready", "template_id": "tpl_1", "duration_ms": 100, "error": None}
            )
            sse = f"event: log\ndata: {log_ev}\n\nevent: status\ndata: {status_ev}\n\n"
            return httpx.Response(200, content=sse.encode("utf-8"))
        raise AssertionError(f"unexpected {request.method} {path}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        async with await client.sandboxes.create("base") as sbx:
            await sbx.scale(target_vcpu_milli=4000, target_mem_mib=2048)
            assert sbx.actual_plugged_mem_mib == 2048
            res = await sbx.exec("echo async-ok")
            assert res.stdout == "async-ok"

        build = await client.templates.start_build(
            "df-tpl", DockerfileSource("FROM debian:13-slim\n")
        )
        events = [ev async for ev in client.templates.stream_build_logs(build.build_id)]
        assert len(events) == 2
        assert events[0].log is not None and events[0].log.stage == "pack"
        assert events[1].status is not None and events[1].status.template_id == "tpl_1"


def _sse_response(*frames: tuple[str, dict[str, Any]]) -> httpx.Response:
    chunks = [f"event: {ev}\ndata: {json.dumps(data)}\n\n" for ev, data in frames]
    return httpx.Response(
        200,
        headers={"Content-Type": "text/event-stream"},
        content="".join(chunks).encode("utf-8"),
    )


def test_template_build_helpers_and_wait_for_build_sync(tmp_path: Path) -> None:
    posted_bodies: list[dict[str, Any]] = []
    poll_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_calls
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/templates/builds" and request.method == "POST":
            assert isinstance(body, dict)
            posted_bodies.append(body)
            name = body["name"]
            bid = {
                "fail-tpl": "bld_fail",
                "poll-tpl": "bld_poll",
            }.get(name, f"bld_{name}")
            return httpx.Response(
                202,
                json=_sample_build(bid, "queued", template_name=name),
            )

        if path == "/v1/templates/builds/bld_df-app/logs":
            return _sse_response(
                ("log", {"timestamp_unix": 10, "stage": "build", "line": "FROM python:3.12"}),
                (
                    "status",
                    {"status": "building", "template_id": None, "duration_ms": 100, "error": None},
                ),
                ("log", {"timestamp_unix": 11, "stage": "pack", "line": "packed layers"}),
                (
                    "status",
                    {
                        "status": "ready",
                        "template_id": "tpl_df",
                        "duration_ms": 1400,
                        "error": None,
                    },
                ),
            )

        if path == "/v1/templates/builds/bld_df-app":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_df-app", "ready", template_name="df-app", template_id="tpl_df"
                ),
            )

        if path == "/v1/templates/builds/bld_oci-app/logs":
            return _sse_response(
                (
                    "status",
                    {
                        "status": "ready",
                        "template_id": "tpl_oci",
                        "duration_ms": 500,
                        "error": None,
                    },
                ),
            )

        if path == "/v1/templates/builds/bld_oci-app":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_oci-app", "ready", template_name="oci-app", template_id="tpl_oci"
                ),
            )

        if path == "/v1/templates/builds/bld_decl-app/logs":
            return _sse_response(
                (
                    "status",
                    {
                        "status": "ready",
                        "template_id": "tpl_decl",
                        "duration_ms": 900,
                        "error": None,
                    },
                ),
            )

        if path == "/v1/templates/builds/bld_decl-app":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_decl-app", "ready", template_name="decl-app", template_id="tpl_decl"
                ),
            )

        if path == "/v1/templates/builds/bld_fail/logs":
            return _sse_response(
                ("log", {"timestamp_unix": 20, "stage": "build", "line": "ERROR: exit 1"}),
                (
                    "status",
                    {
                        "status": "failed",
                        "template_id": None,
                        "duration_ms": 300,
                        "error": "build exited 1",
                    },
                ),
            )

        if path == "/v1/templates/builds/bld_fail":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_fail",
                    "failed",
                    template_name="fail-tpl",
                    error="build exited 1",
                ),
            )

        if path == "/v1/templates/builds/bld_poll/logs":
            # Simulate premature SSE close before terminal status.
            return _sse_response(
                ("log", {"timestamp_unix": 30, "stage": "build", "line": "step 1"}),
            )

        if path == "/v1/templates/builds/bld_poll":
            poll_calls += 1
            status = "building" if poll_calls == 1 else "ready"
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_poll", status, template_name="poll-tpl", template_id="tpl_poll"
                ),
            )

        raise AssertionError(f"unexpected {request.method} {path}")

    dockerfile_path = tmp_path / "Dockerfile"
    dockerfile_path.write_text("FROM python:3.12-slim\nRUN pip install httpx\n", encoding="utf-8")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        seen_logs: list[BuildLogLine] = []
        seen_statuses: list[BuildStatusEvent] = []
        df_build = client.templates.build_from_dockerfile(
            "df-app",
            dockerfile_path,
            ready_command="python3 --version",
            wait_for_warm_snapshot=True,
            on_log=seen_logs.append,
            on_status=seen_statuses.append,
        )
        assert df_build.status == "ready"
        assert df_build.template_id == "tpl_df"
        assert df_build.is_terminal
        assert [line.stage for line in seen_logs] == ["build", "pack"]
        assert [st.status for st in seen_statuses] == ["building", "ready"]
        assert posted_bodies[0]["source_type"] == "dockerfile"
        assert "FROM python:3.12-slim" in posted_bodies[0]["dockerfile"]
        assert posted_bodies[0]["ready_command"] == "python3 --version"
        assert posted_bodies[0]["wait_for_warm_snapshot"] is True

        # Non-blocking start (wait=False)
        queued = client.templates.build_from_dockerfile(
            "df-nowait", "FROM debian:13-slim\n", wait=False
        )
        assert queued.status == "queued" and not queued.is_terminal

        # OCI image build
        oci_build = client.templates.build_from_oci("oci-app", "python:3.15-slim")
        assert oci_build.template_id == "tpl_oci"
        assert posted_bodies[2]["source_type"] == "oci_image"
        assert posted_bodies[2]["oci_image_ref"] == "python:3.15-slim"

        # Declarative build via inline keyword arguments
        decl_build = client.templates.build_from_declarative(
            "decl-app",
            base_image="debian:13-slim",
            apt_packages=["git", "curl"],
            pip_packages=["httpx"],
            npm_packages=["tsx"],
            run_commands=["mkdir -p /workspace"],
        )
        assert decl_build.template_id == "tpl_decl"
        assert posted_bodies[3]["source_type"] == "declarative"
        assert posted_bodies[3]["declarative"] == {
            "base_image": "debian:13-slim",
            "apt_packages": ["git", "curl"],
            "pip_packages": ["httpx"],
            "npm_packages": ["tsx"],
            "run_commands": ["mkdir -p /workspace"],
        }

        # Declarative argument validation
        with pytest.raises(ValueError, match="base_image"):
            client.templates.build_from_declarative("invalid")
        with pytest.raises(ValueError, match="not both"):
            client.templates.build_from_declarative(
                "invalid",
                DeclarativeSpec(base_image="debian:13-slim"),
                base_image="ubuntu:24.04",
            )

        # Failed build raises BoxFabBuildError by default
        with pytest.raises(BoxFabBuildError, match="build exited 1") as exc_info:
            client.templates.build_from_dockerfile("fail-tpl", "FROM bad\n")
        assert exc_info.value.build_id == "bld_fail"
        assert exc_info.value.build.status == "failed"

        # Failed build returns TemplateBuild when raise_on_failure=False
        failed_build = client.templates.wait_for_build("bld_fail", raise_on_failure=False)
        assert failed_build.status == "failed"
        assert failed_build.error == "build exited 1"

        # Premature SSE close falls back to polling get_build until terminal
        polled = client.templates.build_from_dockerfile(
            "poll-tpl", "FROM debian:13-slim\n", poll_interval=0.01
        )
        assert polled.status == "ready"
        assert poll_calls == 2


@pytest.mark.asyncio
async def test_template_build_helpers_and_wait_for_build_async() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/templates/builds" and request.method == "POST":
            assert isinstance(body, dict)
            return httpx.Response(
                202,
                json=_sample_build(f"bld_{body['name']}", "queued", template_name=body["name"]),
            )
        if path == "/v1/templates/builds/bld_async-df/logs":
            return _sse_response(
                ("log", {"timestamp_unix": 1, "stage": "build", "line": "step 1"}),
                (
                    "status",
                    {
                        "status": "ready",
                        "template_id": "tpl_async_df",
                        "duration_ms": 420,
                        "error": None,
                    },
                ),
            )
        if path == "/v1/templates/builds/bld_async-df":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_async-df", "ready", template_name="async-df", template_id="tpl_async_df"
                ),
            )
        if path == "/v1/templates/builds/bld_async-oci/logs":
            return _sse_response(
                (
                    "status",
                    {
                        "status": "ready",
                        "template_id": "tpl_async_oci",
                        "duration_ms": 300,
                        "error": None,
                    },
                ),
            )
        if path == "/v1/templates/builds/bld_async-oci":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_async-oci",
                    "ready",
                    template_name="async-oci",
                    template_id="tpl_async_oci",
                ),
            )
        if path == "/v1/templates/builds/bld_async-decl/logs":
            return _sse_response(
                (
                    "status",
                    {
                        "status": "failed",
                        "template_id": None,
                        "duration_ms": 120,
                        "error": "apt failed",
                    },
                ),
            )
        if path == "/v1/templates/builds/bld_async-decl":
            return httpx.Response(
                200,
                json=_sample_build(
                    "bld_async-decl", "failed", template_name="async-decl", error="apt failed"
                ),
            )
        raise AssertionError(f"unexpected {request.method} {path}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        logged: list[str] = []

        async def on_log_async(line: BuildLogLine) -> None:
            logged.append(f"{line.stage}:{line.line}")

        df = await client.templates.build_from_dockerfile(
            "async-df", "FROM debian:13-slim\n", on_log=on_log_async
        )
        assert df.template_id == "tpl_async_df"
        assert logged == ["build:step 1"]

        oci = await client.templates.build_from_oci("async-oci", "node:22-slim")
        assert oci.template_id == "tpl_async_oci"

        with pytest.raises(BoxFabBuildError, match="apt failed"):
            await client.templates.build_from_declarative(
                "async-decl", DeclarativeSpec(base_image="debian:13-slim", apt_packages=["badpkg"])
            )


def test_reusable_snapshots_sync() -> None:
    seen: list[tuple[str, str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        raw_path = request.url.raw_path
        body = json.loads(request.content) if request.content else None
        seen.append((request.method, str(request.url), body))

        if path == "/v1/sandboxes" and request.method == "POST":
            assert isinstance(body, dict)
            sb_id = "sb-restored" if body["template"] == "warm-agent" else "sb-01test"
            return httpx.Response(201, json=_sample_sandbox(sb_id))
        if path == "/v1/sandboxes/sb-01test/snapshots" and request.method == "POST":
            assert isinstance(body, dict)
            memory = bool(body.get("memory", True))
            name = body.get("name")
            snap_id = "snap_mem01" if memory else "snap_disk02"
            return httpx.Response(
                201,
                json=_sample_snapshot(snap_id, name=name, memory_captured=memory),
            )
        if path == "/v1/snapshots" and request.method == "GET":
            assert request.url.params.get("sandbox_id") == "sb-01test"
            assert request.url.params.get("name") == "warm-agent"
            assert request.url.params.get("limit") == "10"
            return httpx.Response(
                200,
                json={
                    "snapshots": [
                        _sample_snapshot("snap_mem01", name="warm-agent", memory_captured=True),
                        _sample_snapshot("snap_disk02", name=None, memory_captured=False),
                    ]
                },
            )
        if (
            raw_path in (b"/v1/snapshots/snap_mem01", b"/v1/snapshots/team%2Fwarm-agent")
            and request.method == "DELETE"
        ):
            return httpx.Response(204)
        if path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {request.url}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        sbx = client.sandboxes.create("base")

        # Named memory snapshot via Sandbox handle
        snap_mem = sbx.create_snapshot(name="warm-agent", memory=True)
        assert snap_mem.snapshot_id == "snap_mem01"
        assert snap_mem.tenant_id == "ten_alpha"
        assert snap_mem.source_sandbox_id == "sb-01test"
        assert snap_mem.base_template == "base"
        assert snap_mem.name == "warm-agent"
        assert snap_mem.memory_captured is True
        assert snap_mem.compute.vcpu_milli == 4000
        assert snap_mem.actual_plugged_mem_mib == 4096
        assert snap_mem.host_id == "worker-01"
        assert snap_mem.mem_bytes == 536870912
        assert snap_mem.disk_bytes == 134217728
        assert snap_mem.created_at_unix == 1798390020
        assert seen[-1][2] == {"name": "warm-agent", "memory": True}

        # Disk-only unnamed snapshot via client.snapshots.create
        snap_disk = client.snapshots.create("sb-01test", memory=False)
        assert snap_disk.snapshot_id == "snap_disk02"
        assert snap_disk.name is None
        assert snap_disk.memory_captured is False
        assert snap_disk.mem_bytes == 0
        assert seen[-1][2] == {"memory": False}

        # List with filters
        snaps = client.snapshots.list(sandbox_id="sb-01test", name="warm-agent", limit=10)
        assert [s.snapshot_id for s in snaps] == ["snap_mem01", "snap_disk02"]

        # Spawn new sandbox directly from snapshot alias
        restored = client.sandboxes.create("warm-agent")
        assert restored.sandbox_id == "sb-restored"
        restored.destroy()
        sbx.destroy()

        # Delete by ID and by slash-containing alias name (must be URL-encoded)
        client.snapshots.delete("snap_mem01")
        client.snapshots.delete("team/warm-agent")


@pytest.mark.asyncio
async def test_reusable_snapshots_async() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox())
        if path == "/v1/sandboxes/sb-01test/snapshots" and request.method == "POST":
            assert body == {"name": "async-snap", "memory": True}
            return httpx.Response(201, json=_sample_snapshot("snap_async", name="async-snap"))
        if path == "/v1/snapshots" and request.method == "GET":
            assert request.url.params.get("sandbox_id") == "sb-01test"
            return httpx.Response(
                200, json={"snapshots": [_sample_snapshot("snap_async", name="async-snap")]}
            )
        if path == "/v1/snapshots/snap_async" and request.method == "DELETE":
            return httpx.Response(204)
        if path == "/v1/sandboxes/sb-01test" and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {request.url}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        async with await client.sandboxes.create("base") as sbx:
            snap = await sbx.create_snapshot(name="async-snap", memory=True)
            assert snap.snapshot_id == "snap_async"
            assert snap.name == "async-snap"
            listed = await client.snapshots.list(sandbox_id=sbx.sandbox_id)
            assert len(listed) == 1 and listed[0].snapshot_id == "snap_async"
        await client.snapshots.delete("snap_async")


def test_packages_egress_preset_and_compat_source() -> None:
    seen_egress: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            body = json.loads(request.content)
            seen_egress.append(body["egress"])
            return httpx.Response(201, json=_sample_sandbox())
        if request.url.path == "/v1/templates/builds" and request.method == "GET":
            native_b = _sample_build("bld_native", "ready")
            compat_b = {**_sample_build("bld_compat", "ready"), "compat_source": "compat_v2"}
            return httpx.Response(200, json={"builds": [native_b, compat_b]})
        if request.url.path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {request.url}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        with client.sandboxes.create(
            "base",
            egress=EgressConfig(preset="packages", allow_domains=["pypi.org"]),
        ):
            pass
        assert seen_egress == [{"preset": "packages", "allow_domains": ["pypi.org"]}]

        builds = client.templates.list_builds()
        assert len(builds) == 2
        assert builds[0].compat_source is None
        assert builds[1].compat_source == "compat_v2"
        assert TemplateBuild.from_wire(_sample_build()).compat_source is None


def test_ai_apis_egress_preset() -> None:
    seen_egress: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            body = json.loads(request.content)
            seen_egress.append(body["egress"])
            return httpx.Response(201, json=_sample_sandbox())
        if request.url.path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {request.url}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        with client.sandboxes.create(
            "base",
            egress=EgressConfig(preset="ai_apis"),
        ):
            pass
        with client.sandboxes.create(
            "base",
            egress=EgressConfig(preset="ai_apis", allow_domains=["api.openai.com"]),
        ):
            pass
        assert seen_egress == [
            {"preset": "ai_apis", "allow_domains": []},
            {"preset": "ai_apis", "allow_domains": ["api.openai.com"]},
        ]


def test_exec_and_template_build_per_request_timeouts_sync() -> None:
    recorded_timeouts: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_timeouts.append((request.url.path, dict(request.extensions.get("timeout", {}))))
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox())
        if request.url.path == "/v1/sandboxes/sb-01test/exec":
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "ok",
                    "stderr": "",
                    "duration_ms": 5,
                    "truncated": False,
                },
            )
        if request.url.path == "/v1/templates/build":
            return httpx.Response(201, json=_sample_template("tpl_slow", "slow"))
        raise AssertionError(f"unexpected {request.method} {request.url}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        timeout=20.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        sbx = client.sandboxes.create("base")
        # timeout_seconds + 15 > client_timeout => 45.0s
        sbx.exec("sleep 1", timeout_seconds=30)
        assert recorded_timeouts[-1][1]["read"] == 45.0
        # timeout_seconds + 15 < client_timeout => keeps client_timeout (20.0s)
        sbx.exec("echo fast", timeout_seconds=2)
        assert recorded_timeouts[-1][1]["read"] == 20.0
        # No timeout_seconds => uses client default (20.0s)
        sbx.exec(["echo", "list"])
        assert recorded_timeouts[-1][1]["read"] == 20.0
        # Explicit timeout override on templates.build(...)
        client.templates.build("slow", OciImageSource("debian:13-slim"), timeout=300.0)
        assert recorded_timeouts[-1][1]["read"] == 300.0


@pytest.mark.asyncio
async def test_exec_pause_and_template_build_timeouts_async() -> None:
    recorded_timeouts: list[tuple[str, dict[str, Any]]] = []
    seen_commands: list[list[str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        recorded_timeouts.append((request.url.path, dict(request.extensions.get("timeout", {}))))
        body = json.loads(request.content) if request.content else None
        if request.url.path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=_sample_sandbox())
        if request.url.path == "/v1/sandboxes/sb-01test/exec":
            assert isinstance(body, dict)
            seen_commands.append(body["command"])
            return httpx.Response(
                200,
                json={
                    "exit_code": 0,
                    "stdout": "ok",
                    "stderr": "",
                    "duration_ms": 5,
                    "truncated": False,
                },
            )
        if request.url.path == "/v1/sandboxes/sb-01test/pause":
            return httpx.Response(
                200,
                json={
                    "checkpoint_id": "cp_async",
                    "sandbox_id": "sb-01test",
                    "label": "pause",
                    "mem_bytes": 100,
                    "disk_bytes": 200,
                    "created_at_unix": 1798390010,
                },
            )
        if request.url.path == "/v1/templates/build":
            return httpx.Response(201, json=_sample_template("tpl_async_slow", "slow"))
        raise AssertionError(f"unexpected {request.method} {request.url}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        timeout=15.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        sbx = await client.sandboxes.create("base")
        await sbx.exec("echo hi", timeout_seconds=50)
        assert recorded_timeouts[-1][1]["read"] == 65.0
        await sbx.exec(["/bin/true"], timeout_seconds=1)
        assert recorded_timeouts[-1][1]["read"] == 16.0
        assert seen_commands == [["sh", "-lc", "echo hi"], ["/bin/true"]]

        await sbx.pause()
        assert sbx.state == "paused"

        await client.templates.build("slow", OciImageSource("debian:13-slim"), timeout=240.0)
        assert recorded_timeouts[-1][1]["read"] == 240.0


def test_whatwg_sse_parsing_single_space_split_crlf_and_eof_flush() -> None:
    chunks = [
        "\ufeff: keepalive comment\r",
        "\nevent:  two-spaces\r",
        "\nid:  id-2\r",
        "\ndata:  leading-space\r",
        "\ndata:\tleading-tab\r",
        "\ndata:no-space\r",
        "\n\r",
        "\ndata: trailing-payload\r",
        "\nevent: log",
    ]
    events = list(iter_raw_sse_text_sync(iter(chunks)))
    assert len(events) == 2
    assert events[0].event == " two-spaces"
    assert events[0].id == " id-2"
    assert events[0].data == " leading-space\n\tleading-tab\nno-space"
    # Trailing event: at EOF without final newline must still flush with event == "log".
    assert events[1].event == "log"
    assert events[1].data == "trailing-payload"


def test_sse_trailing_event_at_eof_and_midstream_errors_sync() -> None:
    log_payload = json.dumps({"timestamp_unix": 7, "stage": "pack", "line": "done"})

    class SplitCrlfStream(httpx.SyncByteStream):
        def __iter__(self) -> Any:
            # Split CRLF and place `event: log` at EOF with no trailing newline.
            yield f"data: {log_payload}\r".encode()
            yield b"\nevent: log"

    class BrokenStream(httpx.SyncByteStream):
        def __iter__(self) -> Any:
            yield f"event: log\ndata: {log_payload}\n\n".encode()
            raise httpx.RemoteProtocolError("peer reset mid-stream")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/templates/builds/bld_eof/logs":
            return httpx.Response(200, stream=SplitCrlfStream())
        if request.url.path == "/v1/templates/builds/bld_badjson/logs":
            return httpx.Response(200, content=b"event: log\ndata: {not-valid-json\n\n")
        if request.url.path == "/v1/templates/builds/bld_drop/logs":
            return httpx.Response(200, stream=BrokenStream())
        raise AssertionError(f"unexpected {request.url}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        events = list(client.templates.stream_build_logs("bld_eof"))
        assert len(events) == 1
        assert events[0].event == "log"
        assert events[0].log is not None and events[0].log.line == "done"

        with pytest.raises(BoxFabTransportError, match="stream failed"):
            list(client.templates.stream_build_logs("bld_badjson"))

        with pytest.raises(BoxFabTransportError, match="stream failed"):
            list(client.templates.stream_build_logs("bld_drop"))


@pytest.mark.asyncio
async def test_sse_midstream_errors_wrapped_async() -> None:
    log_payload = json.dumps({"timestamp_unix": 7, "stage": "pack", "line": "done"})

    class AsyncBrokenStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> Any:
            yield f"event: log\ndata: {log_payload}\n\n".encode()
            raise httpx.RemoteProtocolError("async peer reset")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/templates/builds/bld_badjson/logs":
            return httpx.Response(200, content=b"event: status\ndata: {broken\n\n")
        if request.url.path == "/v1/templates/builds/bld_drop/logs":
            return httpx.Response(200, stream=AsyncBrokenStream())
        raise AssertionError(f"unexpected {request.url}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        with pytest.raises(BoxFabTransportError, match="stream failed"):
            _ = [ev async for ev in client.templates.stream_build_logs("bld_badjson")]

        with pytest.raises(BoxFabTransportError, match="stream failed"):
            _ = [ev async for ev in client.templates.stream_build_logs("bld_drop")]


def test_wait_for_build_sync_bounded_timeout_on_stalled_and_keepalive_streams() -> None:
    # 1. Real hanging HTTP server: stalls silently after sending SSE headers.
    stop_event = threading.Event()

    class HangingHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.flush()
            if self.path.endswith("/bld_keepalive/logs"):
                while not stop_event.is_set():
                    try:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                    except OSError:
                        return
                    stop_event.wait(0.02)
            else:
                stop_event.wait(5.0)

        def log_message(self, _format: str, *_args: Any) -> None:
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), HangingHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with BoxFabClient(
            rack_url=f"http://127.0.0.1:{port}",
            api_key="fab_live_secret",
            timeout=30.0,
        ) as client:
            t0 = time.monotonic()
            with pytest.raises(BoxFabTransportError, match="Timed out waiting"):
                client.templates.wait_for_build("bld_stall", timeout=0.2)
            elapsed_stall = time.monotonic() - t0
            assert elapsed_stall < 1.5

            t1 = time.monotonic()
            with pytest.raises(BoxFabTransportError, match="Timed out waiting"):
                client.templates.wait_for_build("bld_keepalive", timeout=0.15)
            elapsed_keepalive = time.monotonic() - t1
            assert elapsed_keepalive < 1.5
    finally:
        stop_event.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2.0)


def test_wait_for_build_sync_reconnects_after_read_timeout_without_duplicating_logs() -> None:
    stream_calls = 0
    observed_read_timeouts: list[float] = []
    line1 = json.dumps({"timestamp_unix": 1, "stage": "build", "line": "step 1"})
    line2 = json.dumps({"timestamp_unix": 2, "stage": "pack", "line": "step 2"})
    status_ready = json.dumps(
        {"status": "ready", "template_id": "tpl_ok", "duration_ms": 500, "error": None}
    )

    class FirstTimeoutStream(httpx.SyncByteStream):
        def __iter__(self) -> Any:
            yield f"event: log\ndata: {line1}\n\n".encode()
            raise httpx.ReadTimeout("5s quiet slice")

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal stream_calls
        if request.url.path == "/v1/templates/builds/bld_quiet/logs":
            stream_calls += 1
            read_to = request.extensions.get("timeout", {}).get("read")
            assert isinstance(read_to, float)
            observed_read_timeouts.append(read_to)
            if stream_calls == 1:
                return httpx.Response(200, stream=FirstTimeoutStream())
            sse = (
                f"event: log\ndata: {line1}\n\n"
                f"event: log\ndata: {line2}\n\n"
                f"event: status\ndata: {status_ready}\n\n"
            )
            return httpx.Response(200, content=sse.encode("utf-8"))
        if request.url.path == "/v1/templates/builds/bld_quiet":
            return httpx.Response(
                200,
                json=_sample_build("bld_quiet", "ready", template_id="tpl_ok"),
            )
        raise AssertionError(f"unexpected {request.url}")

    seen_logs: list[str] = []
    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        build = client.templates.wait_for_build(
            "bld_quiet",
            on_log=lambda line: seen_logs.append(line.line),
            timeout=20.0,
        )
        assert build.status == "ready"
        assert stream_calls == 2
        assert all(rt <= 5.0 for rt in observed_read_timeouts)
        # Replayed "step 1" on reconnect must be deduplicated.
        assert seen_logs == ["step 1", "step 2"]


def test_retry_after_header_honored_sync_and_parser(monkeypatch: pytest.MonkeyPatch) -> None:
    future_date = format_datetime(datetime.now(UTC) + timedelta(seconds=3), usegmt=True)
    past_date = format_datetime(datetime.now(UTC) - timedelta(seconds=10), usegmt=True)
    assert parse_retry_after_seconds("2") == 2.0
    assert parse_retry_after_seconds("0") == 0.0
    assert parse_retry_after_seconds("999") == 60.0
    assert parse_retry_after_seconds(past_date) == 0.0
    parsed_future = parse_retry_after_seconds(future_date)
    assert parsed_future is not None and 0.5 <= parsed_future <= 5.0
    assert parse_retry_after_seconds("not-a-date") is None

    slept: list[float] = []
    monkeypatch.setattr("boxfab_sdk._transport.time.sleep", slept.append)

    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, headers={"Retry-After": "1.5"}, json={"message": "slow"})
        return httpx.Response(200, json={"status": "ok"})

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        max_retries=2,
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.healthz() == {"status": "ok"}
        assert attempts == 2
        assert slept == [1.5]


@pytest.mark.asyncio
async def test_retry_after_header_honored_async(monkeypatch: pytest.MonkeyPatch) -> None:
    slept: list[float] = []

    async def fake_sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr("boxfab_sdk._transport.asyncio.sleep", fake_sleep)

    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, headers={"Retry-After": "2"}, json={"message": "busy"})
        return httpx.Response(200, json={"status": "ok"})

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        max_retries=2,
        transport=httpx.MockTransport(handler),
    ) as client:
        assert await client.healthz() == {"status": "ok"}
        assert attempts == 2
        assert slept == [2.0]


def test_dynamic_rack_discovery_sync(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BOXFAB_RACK_URL", raising=False)
    monkeypatch.delenv("BOXFAB_CONTROL_URL", raising=False)
    monkeypatch.delenv("BOXFAB_RACK_ID", raising=False)

    discovery_calls = 0
    rack_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal discovery_calls
        assert request.headers["Authorization"] == "Bearer fab_live_disc"
        if str(request.url) == "https://api.boxfab.io/v1/racks":
            discovery_calls += 1
            return httpx.Response(
                200,
                json={
                    "tenant_id": "ten_1",
                    "default_rack_id": "us-west1",
                    "default_rack_url": "https://us-west1.boxfab.dev",
                    "racks": [
                        {
                            "rack_id": "us-west1",
                            "endpoint_domain": "us-west1.boxfab.dev",
                            "rack_url": "https://us-west1.boxfab.dev",
                            "connected": True,
                        },
                        {
                            "rack_id": "eu-central-1",
                            "endpoint_url": "https://eu-central-1.boxfab.dev",
                            "connected": True,
                        },
                    ],
                },
            )
        rack_calls.append(str(request.url))
        if request.url.path == "/healthz":
            return httpx.Response(200, json={"status": "ok"})
        if request.url.path == "/v1/sandboxes":
            return httpx.Response(200, json={"sandboxes": []})
        raise AssertionError(f"unexpected {request.url}")

    # Zero-friction default: api_key alone (no rack_url, no control_url) auto-discovers via
    # https://api.boxfab.io/v1/racks ONCE and caches rack_url.
    with BoxFabClient(
        api_key="fab_live_disc",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.control_url == DEFAULT_CONTROL_URL
        assert client.healthz() == {"status": "ok"}
        assert client.sandboxes.list() == []
        assert discovery_calls == 1
        assert client.rack_url == "https://us-west1.boxfab.dev"
        assert client.rack_id == "us-west1"
        assert rack_calls == [
            "https://us-west1.boxfab.dev/healthz",
            "https://us-west1.boxfab.dev/v1/sandboxes",
        ]

    # Zero-friction env-only: BOXFAB_API_KEY alone also auto-discovers via https://api.boxfab.io.
    discovery_calls = 0
    rack_calls.clear()
    monkeypatch.setenv("BOXFAB_API_KEY", "fab_live_disc")
    with BoxFabClient(transport=httpx.MockTransport(handler)) as client:
        assert client.control_url == DEFAULT_CONTROL_URL
        assert client.healthz() == {"status": "ok"}
        assert discovery_calls == 1
        assert client.rack_url == "https://us-west1.boxfab.dev"

    # Explicit rack_url fast path NEVER calls api.boxfab.io.
    discovery_calls = 0
    rack_calls.clear()
    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.control_url is None
        assert client.healthz() == {"status": "ok"}
        assert discovery_calls == 0
        assert rack_calls == ["https://us-west1.boxfab.dev/healthz"]
    monkeypatch.delenv("BOXFAB_API_KEY", raising=False)

    # Explicit rack_id selects matching rack (including endpoint_url schema).
    discovery_calls = 0
    rack_calls.clear()
    with BoxFabClient(
        api_key="fab_live_disc",
        control_url="https://api.boxfab.io/v1",
        rack_id="eu-central-1",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.healthz() == {"status": "ok"}
        assert discovery_calls == 1
        assert client.rack_url == "https://eu-central-1.boxfab.dev"
        assert rack_calls == ["https://eu-central-1.boxfab.dev/healthz"]

    # Unknown rack_id raises BoxFabConfigError.
    with (
        BoxFabClient(
            api_key="fab_live_disc",
            control_url="https://api.boxfab.io",
            rack_id="ap-south-1",
            transport=httpx.MockTransport(handler),
        ) as client,
        pytest.raises(BoxFabConfigError, match="ap-south-1"),
    ):
        client.healthz()


@pytest.mark.asyncio
async def test_dynamic_rack_discovery_async_single_flight(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BOXFAB_RACK_URL", raising=False)
    monkeypatch.delenv("BOXFAB_CONTROL_URL", raising=False)
    monkeypatch.delenv("BOXFAB_RACK_ID", raising=False)

    discovery_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal discovery_calls
        if str(request.url) == "https://api.boxfab.io/v1/racks":
            discovery_calls += 1
            return httpx.Response(
                200,
                json={
                    "tenant_id": "ten_1",
                    "racks": [
                        {
                            "rack_id": "us-west1",
                            "endpoint_url": "https://us-west1.boxfab.dev",
                            "connected": True,
                        }
                    ],
                },
            )
        if str(request.url) == "https://us-west1.boxfab.dev/healthz":
            return httpx.Response(200, json={"status": "ok"})
        raise AssertionError(f"unexpected {request.url}")

    async with AsyncBoxFabClient(
        api_key="fab_live_disc",
        transport=httpx.MockTransport(handler),
    ) as client:
        assert client.control_url == DEFAULT_CONTROL_URL
        results = await asyncio.gather(client.healthz(), client.healthz(), client.healthz())
        assert list(results) == [{"status": "ok"}, {"status": "ok"}, {"status": "ok"}]
        assert discovery_calls == 1
        assert client.rack_url == "https://us-west1.boxfab.dev"


def test_sandbox_egress_parsing_and_sync_client() -> None:
    # Direct wire parsing: populated, missing allow_domains, and null allow_domains.
    assert EgressConfig.from_wire(
        {"preset": "ai_apis", "allow_domains": ["api.example.com"]}
    ) == EgressConfig(preset="ai_apis", allow_domains=["api.example.com"])
    assert EgressConfig.from_wire({"preset": "deny"}) == EgressConfig(
        preset="deny", allow_domains=[]
    )
    assert EgressConfig.from_wire(
        {"preset": "packages", "allow_domains": None}
    ) == EgressConfig(preset="packages", allow_domains=[])

    # SandboxData.from_wire with egress present, explicit null, and omitted.
    raw_with_egress = {
        **_sample_sandbox("sb-egress"),
        "egress": {"preset": "ai_apis", "allow_domains": ["api.example.com"]},
    }
    parsed_with = SandboxData.from_wire(raw_with_egress)
    assert parsed_with.egress == EgressConfig(
        preset="ai_apis", allow_domains=["api.example.com"]
    )

    parsed_null = SandboxData.from_wire({**_sample_sandbox("sb-null"), "egress": None})
    assert parsed_null.egress is None

    parsed_omitted = SandboxData.from_wire(_sample_sandbox("sb-omitted"))
    assert parsed_omitted.egress is None

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=raw_with_egress)
        if path == "/v1/sandboxes/sb-egress" and request.method == "GET":
            return httpx.Response(200, json=raw_with_egress)
        if path == "/v1/sandboxes/sb-omitted" and request.method == "GET":
            return httpx.Response(200, json=_sample_sandbox("sb-omitted"))
        if path == "/v1/sandboxes" and request.method == "GET":
            return httpx.Response(
                200,
                json={"sandboxes": [raw_with_egress, _sample_sandbox("sb-omitted")]},
            )
        if path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {path}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        with client.sandboxes.create(
            "base",
            egress=EgressConfig(preset="ai_apis", allow_domains=["api.example.com"]),
        ) as sbx:
            assert sbx.egress == EgressConfig(
                preset="ai_apis", allow_domains=["api.example.com"]
            )
            assert sbx.refresh().egress == EgressConfig(
                preset="ai_apis", allow_domains=["api.example.com"]
            )

        fetched = client.sandboxes.get("sb-egress")
        assert fetched.egress == EgressConfig(
            preset="ai_apis", allow_domains=["api.example.com"]
        )

        omitted = client.sandboxes.get("sb-omitted")
        assert omitted.egress is None

        listed = client.sandboxes.list()
        assert [item.egress for item in listed] == [
            EgressConfig(preset="ai_apis", allow_domains=["api.example.com"]),
            None,
        ]


@pytest.mark.asyncio
async def test_sandbox_egress_async_client() -> None:
    raw_with_egress = {
        **_sample_sandbox("sb-async-egress"),
        "egress": {"preset": "ai_apis", "allow_domains": ["api.example.com"]},
    }
    raw_without_egress = _sample_sandbox("sb-async-none")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v1/sandboxes" and request.method == "POST":
            return httpx.Response(201, json=raw_with_egress)
        if path == "/v1/sandboxes/sb-async-egress" and request.method == "GET":
            return httpx.Response(200, json=raw_with_egress)
        if path == "/v1/sandboxes/sb-async-none" and request.method == "GET":
            return httpx.Response(200, json=raw_without_egress)
        if path == "/v1/sandboxes" and request.method == "GET":
            return httpx.Response(
                200,
                json={"sandboxes": [raw_with_egress, raw_without_egress]},
            )
        if path.startswith("/v1/sandboxes/") and request.method == "DELETE":
            return httpx.Response(204)
        raise AssertionError(f"unexpected {request.method} {path}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        async with await client.sandboxes.create(
            "base",
            egress=EgressConfig(preset="ai_apis", allow_domains=["api.example.com"]),
        ) as sbx:
            assert sbx.egress == EgressConfig(
                preset="ai_apis", allow_domains=["api.example.com"]
            )
            assert (await sbx.refresh()).egress == EgressConfig(
                preset="ai_apis", allow_domains=["api.example.com"]
            )

        assert (await client.sandboxes.get("sb-async-egress")).egress == EgressConfig(
            preset="ai_apis", allow_domains=["api.example.com"]
        )
        assert (await client.sandboxes.get("sb-async-none")).egress is None
        listed = await client.sandboxes.list()
        assert [item.egress for item in listed] == [
            EgressConfig(preset="ai_apis", allow_domains=["api.example.com"]),
            None,
        ]


def test_template_compute_defaults_parsing_and_sync_client() -> None:
    # Direct Template.from_wire parsing: populated, explicit null, and omitted.
    raw_with_defaults = {
        **_sample_template("tpl_sized", "sized"),
        "default_vcpu": 4,
        "default_mem_mib": 4096,
        "max_vcpu": 16,
        "max_mem_mib": 65536,
    }
    parsed_with = Template.from_wire(raw_with_defaults)
    assert parsed_with.default_vcpu == 4
    assert parsed_with.default_mem_mib == 4096
    assert parsed_with.max_vcpu == 16
    assert parsed_with.max_mem_mib == 65536

    parsed_null = Template.from_wire(
        {
            **_sample_template("tpl_null", "null-compute"),
            "default_vcpu": None,
            "default_mem_mib": None,
            "max_vcpu": None,
            "max_mem_mib": None,
        }
    )
    assert parsed_null.default_vcpu is None
    assert parsed_null.default_mem_mib is None
    assert parsed_null.max_vcpu is None
    assert parsed_null.max_mem_mib is None

    parsed_omitted = Template.from_wire(_sample_template("tpl_omitted", "omitted"))
    assert parsed_omitted.default_vcpu is None
    assert parsed_omitted.default_mem_mib is None
    assert parsed_omitted.max_vcpu is None
    assert parsed_omitted.max_mem_mib is None

    recorded: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/templates" and request.method == "GET":
            return httpx.Response(
                200,
                json={"templates": [raw_with_defaults, _sample_template("tpl_omitted", "omitted")]},
            )
        if path == "/v1/templates/build" and request.method == "POST":
            assert isinstance(body, dict)
            recorded.append((path, body))
            if body["name"] == "sized":
                return httpx.Response(201, json=raw_with_defaults)
            return httpx.Response(201, json=_sample_template("tpl_default", body["name"]))
        if path == "/v1/templates/builds" and request.method == "POST":
            assert isinstance(body, dict)
            recorded.append((path, body))
            return httpx.Response(
                202,
                json=_sample_build(f"bld_{body['name']}", "queued", template_name=body["name"]),
            )
        raise AssertionError(f"unexpected {request.method} {path}")

    with BoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        # Sync build with all 4 compute defaults.
        built_sized = client.templates.build(
            "sized",
            OciImageSource("python:3.12-slim"),
            default_vcpu=4,
            default_mem_mib=4096,
            max_vcpu=16,
            max_mem_mib=65536,
        )
        assert built_sized.default_vcpu == 4
        assert built_sized.default_mem_mib == 4096
        assert built_sized.max_vcpu == 16
        assert built_sized.max_mem_mib == 65536
        assert recorded[0] == (
            "/v1/templates/build",
            {
                "name": "sized",
                "source_type": "oci_image",
                "oci_image_ref": "python:3.12-slim",
                "wait_for_warm_snapshot": False,
                "visibility": "private",
                "default_vcpu": 4,
                "default_mem_mib": 4096,
                "max_vcpu": 16,
                "max_mem_mib": 65536,
            },
        )

        # Sync build without compute defaults omits all 4 keys.
        built_default = client.templates.build("plain", OciImageSource("debian:13-slim"))
        assert built_default.default_vcpu is None
        assert built_default.default_mem_mib is None
        assert built_default.max_vcpu is None
        assert built_default.max_mem_mib is None
        for key in ("default_vcpu", "default_mem_mib", "max_vcpu", "max_mem_mib"):
            assert key not in recorded[1][1]

        # start_build with partial compute defaults includes only non-None fields.
        client.templates.start_build(
            "partial",
            DockerfileSource("FROM debian:13-slim\n"),
            default_vcpu=2,
            max_mem_mib=16384,
        )
        assert recorded[2][0] == "/v1/templates/builds"
        assert recorded[2][1]["default_vcpu"] == 2
        assert recorded[2][1]["max_mem_mib"] == 16384
        assert "default_mem_mib" not in recorded[2][1]
        assert "max_vcpu" not in recorded[2][1]

        # Convenience helpers forward compute defaults cleanly.
        client.templates.build_from_dockerfile(
            "df-sized",
            "FROM debian:13-slim\n",
            default_vcpu=4,
            default_mem_mib=2048,
            wait=False,
        )
        assert recorded[3][1]["default_vcpu"] == 4
        assert recorded[3][1]["default_mem_mib"] == 2048
        assert "max_vcpu" not in recorded[3][1]
        assert "max_mem_mib" not in recorded[3][1]

        client.templates.build_from_oci(
            "oci-sized",
            "node:22-slim",
            max_vcpu=12,
            max_mem_mib=32768,
            wait=False,
        )
        assert recorded[4][1]["max_vcpu"] == 12
        assert recorded[4][1]["max_mem_mib"] == 32768
        assert "default_vcpu" not in recorded[4][1]

        client.templates.build_from_declarative(
            "decl-sized",
            base_image="debian:13-slim",
            default_vcpu=6,
            default_mem_mib=8192,
            max_vcpu=24,
            max_mem_mib=65536,
            wait=False,
        )
        assert recorded[5][1]["default_vcpu"] == 6
        assert recorded[5][1]["default_mem_mib"] == 8192
        assert recorded[5][1]["max_vcpu"] == 24
        assert recorded[5][1]["max_mem_mib"] == 65536
        assert len(recorded) == 6

        # List templates parses populated and omitted compute defaults.
        listed = client.templates.list()
        assert [(t.default_vcpu, t.default_mem_mib, t.max_vcpu, t.max_mem_mib) for t in listed] == [
            (4, 4096, 16, 65536),
            (None, None, None, None),
        ]


@pytest.mark.asyncio
async def test_template_compute_defaults_async_client() -> None:
    raw_with_defaults = {
        **_sample_template("tpl_async_sized", "async-sized"),
        "default_vcpu": 8,
        "default_mem_mib": 8192,
        "max_vcpu": 32,
        "max_mem_mib": 65536,
    }
    recorded: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else None

        if path == "/v1/templates/build" and request.method == "POST":
            assert isinstance(body, dict)
            recorded.append((path, body))
            if body["name"] == "async-sized":
                return httpx.Response(201, json=raw_with_defaults)
            return httpx.Response(201, json=_sample_template("tpl_async_plain", body["name"]))
        if path == "/v1/templates/builds" and request.method == "POST":
            assert isinstance(body, dict)
            recorded.append((path, body))
            return httpx.Response(
                202,
                json=_sample_build(f"bld_{body['name']}", "queued", template_name=body["name"]),
            )
        raise AssertionError(f"unexpected {request.method} {path}")

    async with AsyncBoxFabClient(
        rack_url="https://us-west1.boxfab.dev",
        api_key="fab_live_secret",
        transport=httpx.MockTransport(handler),
    ) as client:
        built = await client.templates.build(
            "async-sized",
            OciImageSource("python:3.12-slim"),
            default_vcpu=8,
            default_mem_mib=8192,
            max_vcpu=32,
            max_mem_mib=65536,
        )
        assert built.default_vcpu == 8
        assert built.default_mem_mib == 8192
        assert built.max_vcpu == 32
        assert built.max_mem_mib == 65536
        assert recorded[0] == (
            "/v1/templates/build",
            {
                "name": "async-sized",
                "source_type": "oci_image",
                "oci_image_ref": "python:3.12-slim",
                "wait_for_warm_snapshot": False,
                "visibility": "private",
                "default_vcpu": 8,
                "default_mem_mib": 8192,
                "max_vcpu": 32,
                "max_mem_mib": 65536,
            },
        )

        plain = await client.templates.build("async-plain", OciImageSource("debian:13-slim"))
        assert plain.default_vcpu is None
        assert plain.max_mem_mib is None
        for key in ("default_vcpu", "default_mem_mib", "max_vcpu", "max_mem_mib"):
            assert key not in recorded[1][1]

        await client.templates.start_build(
            "async-start",
            DockerfileSource("FROM debian:13-slim\n"),
            default_vcpu=4,
            default_mem_mib=4096,
            max_vcpu=16,
            max_mem_mib=32768,
        )
        assert recorded[2][0] == "/v1/templates/builds"
        assert recorded[2][1]["default_vcpu"] == 4
        assert recorded[2][1]["default_mem_mib"] == 4096
        assert recorded[2][1]["max_vcpu"] == 16
        assert recorded[2][1]["max_mem_mib"] == 32768

        await client.templates.build_from_dockerfile(
            "async-df",
            "FROM debian:13-slim\n",
            default_vcpu=2,
            max_vcpu=8,
            wait=False,
        )
        assert recorded[3][1]["default_vcpu"] == 2
        assert recorded[3][1]["max_vcpu"] == 8
        assert "default_mem_mib" not in recorded[3][1]
        assert "max_mem_mib" not in recorded[3][1]

        await client.templates.build_from_oci(
            "async-oci",
            "node:22-slim",
            default_mem_mib=2048,
            wait=False,
        )
        assert recorded[4][1]["default_mem_mib"] == 2048
        assert "default_vcpu" not in recorded[4][1]

        await client.templates.build_from_declarative(
            "async-decl",
            base_image="debian:13-slim",
            max_mem_mib=16384,
            wait=False,
        )
        assert recorded[5][1]["max_mem_mib"] == 16384
        assert "max_vcpu" not in recorded[5][1]
        assert len(recorded) == 6
