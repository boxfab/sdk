"""Synchronous and asynchronous clients for the BoxFab Native API (`boxfab.v1`)."""

from __future__ import annotations

import asyncio
import base64
import builtins
import inspect
import json
import threading
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from ._transport import (
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
    SSE_READ_SLICE_SECONDS,
    build_default_headers,
    build_rack_discovery_url,
    compute_exec_timeout_seconds,
    iter_sse_text_async,
    iter_sse_text_sync,
    parse_error_response,
    request_async,
    request_sync,
    resolve_api_key,
    resolve_endpoint_config,
    select_discovered_rack_url,
)
from .code_interpreter import AsyncSandboxCodeInterpreter, SandboxCodeInterpreter
from .errors import BoxFabBuildError, BoxFabConfigError, BoxFabTransportError
from .models import (
    BuildLogLine,
    BuildLogStreamEvent,
    BuildStatusEvent,
    Checkpoint,
    ComputeSpec,
    DeclarativeSource,
    DeclarativeSpec,
    DockerfileSource,
    EgressConfig,
    ExecResult,
    ExposePortResult,
    ListFilesResult,
    OciImageSource,
    PlacementClass,
    ReadFileResult,
    SandboxData,
    SandboxLogs,
    SandboxSnapshot,
    SandboxTelemetry,
    SecretBinding,
    Template,
    TemplateBuild,
    TemplateSource,
    TemplateVisibility,
    WriteFileResult,
)
from .terminal import AsyncTerminalSession, TerminalAuthMode


def _encode_id(value: str) -> str:
    return quote(value, safe="")


def _normalize_command(command: str | Sequence[str]) -> list[str]:
    if isinstance(command, str):
        return ["sh", "-lc", command]
    argv = [str(part) for part in command]
    if not argv:
        raise ValueError("command must not be empty")
    return argv


def _build_create_sandbox_payload(
    *,
    template: str,
    compute: ComputeSpec | None,
    ttl_seconds: int,
    auto_pause: bool,
    egress: EgressConfig | None,
    env: Mapping[str, str] | None,
    secrets: Sequence[SecretBinding] | None,
    placement: PlacementClass | None,
    metadata: Mapping[str, str] | None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "template": template,
        "ttl_seconds": ttl_seconds,
        "auto_pause": auto_pause,
        "env": dict(env) if env else {},
        "secrets": [s.to_wire() for s in secrets] if secrets else [],
        "metadata": dict(metadata) if metadata else {},
    }
    if compute is not None:
        compute_wire = compute.to_wire()
        if compute_wire:
            payload["compute"] = compute_wire
    if egress is not None:
        payload["egress"] = egress.to_wire()
    if placement is not None:
        payload["placement"] = placement
    return payload


def _build_template_payload(
    *,
    name: str,
    source: TemplateSource,
    ready_command: str | None,
    wait_for_warm_snapshot: bool,
    visibility: TemplateVisibility,
    default_vcpu: int | None = None,
    default_mem_mib: int | None = None,
    max_vcpu: int | None = None,
    max_mem_mib: int | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": name,
        **source.to_wire(),
        "wait_for_warm_snapshot": wait_for_warm_snapshot,
        "visibility": visibility,
    }
    if ready_command is not None:
        payload["ready_command"] = ready_command
    if default_vcpu is not None:
        payload["default_vcpu"] = default_vcpu
    if default_mem_mib is not None:
        payload["default_mem_mib"] = default_mem_mib
    if max_vcpu is not None:
        payload["max_vcpu"] = max_vcpu
    if max_mem_mib is not None:
        payload["max_mem_mib"] = max_mem_mib
    return payload


def _build_write_file_payload(
    path: str,
    content: str | bytes,
    *,
    mode: int | None,
) -> dict[str, Any]:
    if isinstance(content, bytes):
        payload: dict[str, Any] = {
            "path": path,
            "content": base64.b64encode(content).decode("ascii"),
            "encoding": "base64",
        }
    else:
        payload = {
            "path": path,
            "content": content,
            "encoding": "utf8",
        }
    if mode is not None:
        payload["mode"] = mode
    return payload


def _build_create_snapshot_payload(
    *,
    name: str | None,
    memory: bool,
) -> dict[str, Any]:
    payload: dict[str, Any] = {"memory": memory}
    if name is not None:
        payload["name"] = name
    return payload


def _build_list_snapshots_params(
    *,
    sandbox_id: str | None,
    name: str | None,
    limit: int | None,
) -> dict[str, Any] | None:
    params: dict[str, Any] = {}
    if sandbox_id is not None:
        params["sandbox_id"] = sandbox_id
    if name is not None:
        params["name"] = name
    if limit is not None:
        params["limit"] = limit
    return params or None


def _resolve_dockerfile_text(dockerfile: str | Path) -> str:
    if isinstance(dockerfile, Path):
        return dockerfile.read_text(encoding="utf-8")
    return dockerfile


def _resolve_declarative_spec(
    spec: DeclarativeSpec | None,
    *,
    base_image: str | None,
    apt_packages: Sequence[str] | None,
    pip_packages: Sequence[str] | None,
    npm_packages: Sequence[str] | None,
    run_commands: Sequence[str] | None,
) -> DeclarativeSpec:
    has_kwargs = any(
        val is not None
        for val in (base_image, apt_packages, pip_packages, npm_packages, run_commands)
    )
    if spec is not None:
        if has_kwargs:
            raise ValueError(
                "Pass either `spec` or individual declarative keyword arguments, not both."
            )
        return spec
    if base_image is None:
        raise ValueError("Pass either `spec=DeclarativeSpec(...)` or `base_image=...`.")
    return DeclarativeSpec(
        base_image=base_image,
        apt_packages=list(apt_packages or ()),
        pip_packages=list(pip_packages or ()),
        npm_packages=list(npm_packages or ()),
        run_commands=list(run_commands or ()),
    )


# ---------------------------------------------------------------------------
# Synchronous Client & Handles
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ForkSandboxResult:
    """Result of `Sandbox.fork(...)` with live bound `Sandbox` handles."""

    base_checkpoint: Checkpoint
    branches: list[Sandbox]


class SandboxFiles:
    """File I/O operations bound to a specific sandbox."""

    def __init__(self, client: BoxFabClient, sandbox_id: str) -> None:
        self._client = client
        self._sandbox_id = sandbox_id

    def read(self, path: str) -> ReadFileResult:
        resp = self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files",
            params={"path": path},
        )
        return ReadFileResult.from_wire(resp.json())

    def write(
        self,
        path: str,
        content: str | bytes,
        *,
        mode: int | None = None,
    ) -> WriteFileResult:
        payload = _build_write_file_payload(path, content, mode=mode)
        resp = self._client._request(
            "PUT",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files",
            json_body=payload,
        )
        return WriteFileResult.from_wire(resp.json())

    def list(self, path: str | None = None) -> ListFilesResult:
        params = {"path": path} if path is not None else None
        resp = self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files/list",
            params=params,
        )
        return ListFilesResult.from_wire(resp.json())


class SandboxPorts:
    """Exposed port routing operations bound to a specific sandbox."""

    def __init__(self, client: BoxFabClient, sandbox_id: str) -> None:
        self._client = client
        self._sandbox_id = sandbox_id

    def expose(self, port: int) -> ExposePortResult:
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/ports",
            json_body={"port": port},
        )
        return ExposePortResult.from_wire(resp.json())


class Sandbox:
    """Live handle to a BoxFab sandbox.

    Using a sandbox as a context manager (`with client.sandboxes.create(...) as sbx:`)
    automatically destroys the sandbox on exit.
    """

    def __init__(self, client: BoxFabClient, data: SandboxData) -> None:
        self._client = client
        self.data = data
        self.files = SandboxFiles(client, data.sandbox_id)
        self.ports = SandboxPorts(client, data.sandbox_id)
        self.code_interpreter = SandboxCodeInterpreter(self)

    @property
    def sandbox_id(self) -> str:
        return self.data.sandbox_id

    @property
    def template(self) -> str:
        return self.data.template

    @property
    def state(self) -> str:
        return self.data.state

    @property
    def host_id(self) -> str:
        return self.data.host_id

    @property
    def requested_compute(self) -> ComputeSpec:
        return self.data.requested_compute

    @property
    def actual_plugged_mem_mib(self) -> int:
        return self.data.actual_plugged_mem_mib

    @property
    def placement(self) -> str:
        return self.data.placement

    @property
    def base_url(self) -> str:
        return self.data.base_url

    @property
    def metadata(self) -> dict[str, str]:
        return self.data.metadata

    @property
    def egress(self) -> EgressConfig | None:
        return self.data.egress

    def refresh(self) -> Sandbox:
        resp = self._client._request("GET", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}")
        self.data = SandboxData.from_wire(resp.json())
        return self

    def scale(
        self,
        *,
        target_vcpu_milli: int | None = None,
        target_mem_mib: int | None = None,
        sync_guest_cpus: bool = False,
    ) -> Sandbox:
        payload: dict[str, Any] = {"sync_guest_cpus": sync_guest_cpus}
        if target_vcpu_milli is not None:
            payload["target_vcpu_milli"] = target_vcpu_milli
        if target_mem_mib is not None:
            payload["target_mem_mib"] = target_mem_mib
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/scale",
            json_body=payload,
        )
        self.data = SandboxData.from_wire(resp.json())
        return self

    def pause(self) -> Checkpoint:
        resp = self._client._request("POST", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/pause")
        checkpoint = Checkpoint.from_wire(resp.json())
        self.data = replace(self.data, state="paused")
        return checkpoint

    def resume(
        self,
        *,
        ttl_seconds: int | None = None,
        compute_override: ComputeSpec | None = None,
    ) -> Sandbox:
        payload: dict[str, Any] = {}
        if ttl_seconds is not None:
            payload["ttl_seconds"] = ttl_seconds
        if compute_override is not None:
            payload["compute_override"] = compute_override.to_wire()
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/resume",
            json_body=payload,
        )
        self.data = SandboxData.from_wire(resp.json())
        return self

    def fork(
        self,
        *,
        count: int = 1,
        ttl_seconds: int | None = None,
        branch_env_overrides: Sequence[Mapping[str, str]] | None = None,
    ) -> ForkSandboxResult:
        payload: dict[str, Any] = {
            "count": count,
            "branch_env_overrides": [dict(m) for m in branch_env_overrides]
            if branch_env_overrides
            else [],
        }
        if ttl_seconds is not None:
            payload["ttl_seconds"] = ttl_seconds
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/fork",
            json_body=payload,
        )
        raw = resp.json()
        return ForkSandboxResult(
            base_checkpoint=Checkpoint.from_wire(raw["base_checkpoint"]),
            branches=[Sandbox(self._client, SandboxData.from_wire(b)) for b in raw["branches"]],
        )

    def create_snapshot(
        self,
        *,
        name: str | None = None,
        memory: bool = True,
    ) -> SandboxSnapshot:
        """Capture a persistent reusable snapshot of this sandbox.

        The sandbox remains running after snapshot capture, and the resulting snapshot
        persists even after this sandbox is destroyed. Pass `snapshot.snapshot_id` or
        `snapshot.name` as `template` to `client.sandboxes.create(...)` to launch sandboxes
        directly from the snapshot.
        """
        payload = _build_create_snapshot_payload(name=name, memory=memory)
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/snapshots",
            json_body=payload,
        )
        return SandboxSnapshot.from_wire(resp.json())

    def exec(
        self,
        command: str | Sequence[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: int | None = None,
        user: str | None = None,
    ) -> ExecResult:
        payload: dict[str, Any] = {
            "command": _normalize_command(command),
            "env": dict(env) if env else {},
        }
        if cwd is not None:
            payload["cwd"] = cwd
        if timeout_seconds is not None:
            payload["timeout_seconds"] = timeout_seconds
        if user is not None:
            payload["user"] = user
        request_timeout = compute_exec_timeout_seconds(self._client._timeout, timeout_seconds)
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/exec",
            json_body=payload,
            timeout=request_timeout,
        )
        return ExecResult.from_wire(resp.json())

    def telemetry(self) -> SandboxTelemetry:
        resp = self._client._request(
            "GET", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/telemetry"
        )
        return SandboxTelemetry.from_wire(resp.json())

    def logs(self, *, limit: int | None = None) -> SandboxLogs:
        params = {"limit": limit} if limit is not None else None
        resp = self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/logs",
            params=params,
        )
        return SandboxLogs.from_wire(resp.json())

    def destroy(self) -> None:
        self._client._request("DELETE", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}")

    def __enter__(self) -> Sandbox:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.destroy()


class SandboxesResource:
    """Synchronous `/v1/sandboxes` operations."""

    def __init__(self, client: BoxFabClient) -> None:
        self._client = client

    def create(
        self,
        template: str,
        *,
        compute: ComputeSpec | None = None,
        ttl_seconds: int = 300,
        auto_pause: bool = False,
        egress: EgressConfig | None = None,
        env: Mapping[str, str] | None = None,
        secrets: Sequence[SecretBinding] | None = None,
        placement: PlacementClass | None = None,
        metadata: Mapping[str, str] | None = None,
    ) -> Sandbox:
        payload = _build_create_sandbox_payload(
            template=template,
            compute=compute,
            ttl_seconds=ttl_seconds,
            auto_pause=auto_pause,
            egress=egress,
            env=env,
            secrets=secrets,
            placement=placement,
            metadata=metadata,
        )
        resp = self._client._request("POST", "/v1/sandboxes", json_body=payload)
        return Sandbox(self._client, SandboxData.from_wire(resp.json()))

    def get(self, sandbox_id: str) -> Sandbox:
        resp = self._client._request("GET", f"/v1/sandboxes/{_encode_id(sandbox_id)}")
        return Sandbox(self._client, SandboxData.from_wire(resp.json()))

    def list(self, *, state: str | None = None) -> list[Sandbox]:
        params = {"state": state} if state is not None else None
        resp = self._client._request("GET", "/v1/sandboxes", params=params)
        raw = resp.json()
        return [
            Sandbox(self._client, SandboxData.from_wire(item)) for item in raw.get("sandboxes", [])
        ]

    def destroy(self, sandbox_id: str) -> None:
        self._client._request("DELETE", f"/v1/sandboxes/{_encode_id(sandbox_id)}")


class SnapshotsResource:
    """Synchronous `/v1/snapshots` operations for persistent reusable sandbox snapshots."""

    def __init__(self, client: BoxFabClient) -> None:
        self._client = client

    def create(
        self,
        sandbox_id: str,
        *,
        name: str | None = None,
        memory: bool = True,
    ) -> SandboxSnapshot:
        payload = _build_create_snapshot_payload(name=name, memory=memory)
        resp = self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(sandbox_id)}/snapshots",
            json_body=payload,
        )
        return SandboxSnapshot.from_wire(resp.json())

    def list(
        self,
        *,
        sandbox_id: str | None = None,
        name: str | None = None,
        limit: int | None = None,
    ) -> builtins.list[SandboxSnapshot]:
        params = _build_list_snapshots_params(sandbox_id=sandbox_id, name=name, limit=limit)
        resp = self._client._request("GET", "/v1/snapshots", params=params)
        raw = resp.json()
        return [SandboxSnapshot.from_wire(item) for item in raw.get("snapshots", [])]

    def delete(self, snapshot_id_or_name: str) -> None:
        self._client._request("DELETE", f"/v1/snapshots/{_encode_id(snapshot_id_or_name)}")


class TemplatesResource:
    """Synchronous `/v1/templates*` operations including SSE build log streaming."""

    def __init__(self, client: BoxFabClient) -> None:
        self._client = client

    def list(self, *, visibility: TemplateVisibility | None = None) -> list[Template]:
        params = {"visibility": visibility} if visibility is not None else None
        resp = self._client._request("GET", "/v1/templates", params=params)
        raw = resp.json()
        return [Template.from_wire(item) for item in raw.get("templates", [])]

    def build(
        self,
        name: str,
        source: TemplateSource,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        timeout: float | None = None,
    ) -> Template:
        payload = _build_template_payload(
            name=name,
            source=source,
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        resp = self._client._request(
            "POST",
            "/v1/templates/build",
            json_body=payload,
            timeout=timeout,
        )
        return Template.from_wire(resp.json())

    def start_build(
        self,
        name: str,
        source: TemplateSource,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
    ) -> TemplateBuild:
        payload = _build_template_payload(
            name=name,
            source=source,
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        resp = self._client._request("POST", "/v1/templates/builds", json_body=payload)
        return TemplateBuild.from_wire(resp.json())

    def list_builds(self) -> builtins.list[TemplateBuild]:
        resp = self._client._request("GET", "/v1/templates/builds")
        raw = resp.json()
        return [TemplateBuild.from_wire(item) for item in raw.get("builds", [])]

    def get_build(self, build_id: str) -> TemplateBuild:
        return self._get_build(build_id)

    def _get_build(self, build_id: str, *, timeout: float | None = None) -> TemplateBuild:
        resp = self._client._request(
            "GET",
            f"/v1/templates/builds/{_encode_id(build_id)}",
            timeout=timeout,
        )
        return TemplateBuild.from_wire(resp.json())

    def _stream_build_logs(
        self,
        build_id: str,
        *,
        stream_timeout: httpx.Timeout | None = None,
        on_line: Callable[[], None] | None = None,
    ) -> Iterator[BuildLogStreamEvent]:
        self._client.resolve_rack_url()
        path = f"/v1/templates/builds/{_encode_id(build_id)}/logs"
        effective_timeout = (
            stream_timeout
            if stream_timeout is not None
            else httpx.Timeout(self._client._timeout, read=None)
        )
        try:
            with self._client._http.stream(
                "GET",
                path,
                headers={"Accept": "text/event-stream"},
                timeout=effective_timeout,
            ) as resp:
                if resp.status_code >= 400:
                    resp.read()
                    raise parse_error_response(resp)
                yield from iter_sse_text_sync(resp.iter_text(), on_line=on_line)
        except (httpx.HTTPError, json.JSONDecodeError) as exc:
            raise BoxFabTransportError(f"GET {path} stream failed: {exc}") from exc

    def stream_build_logs(self, build_id: str) -> Iterator[BuildLogStreamEvent]:
        yield from self._stream_build_logs(build_id)

    def wait_for_build(
        self,
        build_id: str,
        *,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Stream live SSE build logs until the build reaches `ready` or `failed`.

        Returns the authoritative final `TemplateBuild` record. When `raise_on_failure`
        is `True` (default), raises `BoxFabBuildError` if the build ends in `failed`.
        """
        deadline = (time.monotonic() + timeout) if timeout is not None else None
        seen_logs = 0

        def _raise_if_expired() -> None:
            if deadline is not None and time.monotonic() >= deadline:
                raise BoxFabTransportError(
                    f"Timed out waiting for template build {build_id} after {timeout}s"
                )

        def _bounded_request_timeout() -> float | None:
            if deadline is None:
                return None
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise BoxFabTransportError(
                    f"Timed out waiting for template build {build_id} after {timeout}s"
                )
            return min(self._client._timeout, remaining)

        while True:
            _raise_if_expired()
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise BoxFabTransportError(
                        f"Timed out waiting for template build {build_id} after {timeout}s"
                    )
                base_to = min(self._client._timeout, remaining)
                stream_timeout = httpx.Timeout(
                    connect=base_to,
                    read=min(SSE_READ_SLICE_SECONDS, remaining),
                    write=base_to,
                    pool=base_to,
                )
            else:
                stream_timeout = httpx.Timeout(self._client._timeout, read=None)

            attempt_started = time.monotonic()
            stream_log_idx = 0
            try:
                for event in self._stream_build_logs(
                    build_id,
                    stream_timeout=stream_timeout,
                    on_line=_raise_if_expired if deadline is not None else None,
                ):
                    if event.event == "log" and event.log is not None:
                        stream_log_idx += 1
                        if stream_log_idx > seen_logs:
                            seen_logs = stream_log_idx
                            if on_log is not None:
                                on_log(event.log)
                    elif event.event == "status" and event.status is not None:
                        if on_status is not None:
                            on_status(event.status)
                        if event.status.is_terminal:
                            break
                    _raise_if_expired()
                break
            except BoxFabTransportError as exc:
                if deadline is not None and isinstance(exc.__cause__, httpx.ReadTimeout):
                    _raise_if_expired()
                    elapsed = time.monotonic() - attempt_started
                    if elapsed < 0.05:
                        rem = deadline - time.monotonic()
                        if rem > 0:
                            time.sleep(min(0.05 - elapsed, rem))
                    continue
                raise

        build = self._get_build(build_id, timeout=_bounded_request_timeout())
        while not build.is_terminal:
            _raise_if_expired()
            sleep_for = max(0.01, poll_interval)
            if deadline is not None:
                sleep_for = min(sleep_for, max(0.0, deadline - time.monotonic()))
            if sleep_for > 0:
                time.sleep(sleep_for)
            build = self._get_build(build_id, timeout=_bounded_request_timeout())

        if build.status == "failed" and raise_on_failure:
            raise BoxFabBuildError(build)
        return build

    def build_from_dockerfile(
        self,
        name: str,
        dockerfile: str | Path,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template directly from Dockerfile text (or a `pathlib.Path`).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        started = self.start_build(
            name,
            DockerfileSource(_resolve_dockerfile_text(dockerfile)),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    def build_from_oci(
        self,
        name: str,
        oci_image_ref: str,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template directly from an OCI image reference (e.g. `python:3.12-slim`).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        started = self.start_build(
            name,
            OciImageSource(oci_image_ref),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    def build_from_declarative(
        self,
        name: str,
        spec: DeclarativeSpec | None = None,
        *,
        base_image: str | None = None,
        apt_packages: Sequence[str] | None = None,
        pip_packages: Sequence[str] | None = None,
        npm_packages: Sequence[str] | None = None,
        run_commands: Sequence[str] | None = None,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template from a `DeclarativeSpec` (or inline package kwargs).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        resolved = _resolve_declarative_spec(
            spec,
            base_image=base_image,
            apt_packages=apt_packages,
            pip_packages=pip_packages,
            npm_packages=npm_packages,
            run_commands=run_commands,
        )
        started = self.start_build(
            name,
            DeclarativeSource(resolved),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    def delete(self, template_id: str) -> None:
        self._client._request("DELETE", f"/v1/templates/{_encode_id(template_id)}")


class BoxFabClient:
    """Synchronous client for a BoxFab rack Native API (`boxfab.v1`)."""

    def __init__(
        self,
        *,
        rack_url: str | None = None,
        api_key: str | None = None,
        control_url: str | None = None,
        rack_id: str | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        headers: Mapping[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        endpoint = resolve_endpoint_config(
            rack_url=rack_url,
            control_url=control_url,
            rack_id=rack_id,
        )
        self._rack_url: str | None = endpoint.rack_url
        self.control_url: str | None = endpoint.control_url
        self._requested_rack_id: str | None = endpoint.rack_id
        self.rack_id: str | None = endpoint.rack_id
        self._api_key = resolve_api_key(api_key)
        self._timeout = float(timeout)
        self._max_retries = max(0, max_retries)
        self._resolve_lock = threading.Lock()
        self._http = httpx.Client(
            base_url=self._rack_url or "",
            headers=build_default_headers(self._api_key, headers),
            timeout=self._timeout,
            transport=transport,
        )
        self.sandboxes = SandboxesResource(self)
        self.snapshots = SnapshotsResource(self)
        self.templates = TemplatesResource(self)

    @property
    def rack_url(self) -> str:
        """Resolved rack data-plane base URL (empty until first call when using discovery)."""
        return self._rack_url or ""

    def _cached_rack_url(self) -> str | None:
        return self._rack_url

    def resolve_rack_url(self) -> str:
        """Return the direct rack URL or resolve it once via control-plane `GET /v1/racks`."""
        cached = self._cached_rack_url()
        if cached is not None:
            return cached
        with self._resolve_lock:
            cached = self._cached_rack_url()
            if cached is not None:
                return cached
            if self.control_url is None:
                raise BoxFabConfigError(
                    "Missing rack_url and control_url: cannot resolve rack endpoint."
                )
            discovery_url = build_rack_discovery_url(self.control_url)
            resp = request_sync(
                self._http,
                "GET",
                discovery_url,
                max_retries=self._max_retries,
            )
            try:
                payload = resp.json()
            except json.JSONDecodeError as exc:
                raise BoxFabTransportError(
                    f"GET {discovery_url} returned invalid JSON: {exc}"
                ) from exc
            resolved_id, resolved_url = select_discovered_rack_url(
                payload,
                rack_id=self._requested_rack_id,
            )
            self._http.base_url = httpx.URL(resolved_url)
            if resolved_id is not None:
                self.rack_id = resolved_id
            self._rack_url = resolved_url
            return resolved_url

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> httpx.Response:
        self.resolve_rack_url()
        return request_sync(
            self._http,
            method,
            path,
            max_retries=self._max_retries,
            params=params,
            json_body=json_body,
            timeout=timeout,
        )

    def healthz(self) -> dict[str, Any]:
        resp = self._request("GET", "/healthz")
        data = resp.json()
        return dict(data) if isinstance(data, dict) else {"status": str(data)}

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> BoxFabClient:
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Asynchronous Client & Handles
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class AsyncForkSandboxResult:
    """Result of `await AsyncSandbox.fork(...)` with bound `AsyncSandbox` handles."""

    base_checkpoint: Checkpoint
    branches: list[AsyncSandbox]


class AsyncSandboxFiles:
    """Async file I/O operations bound to a specific sandbox."""

    def __init__(self, client: AsyncBoxFabClient, sandbox_id: str) -> None:
        self._client = client
        self._sandbox_id = sandbox_id

    async def read(self, path: str) -> ReadFileResult:
        resp = await self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files",
            params={"path": path},
        )
        return ReadFileResult.from_wire(resp.json())

    async def write(
        self,
        path: str,
        content: str | bytes,
        *,
        mode: int | None = None,
    ) -> WriteFileResult:
        payload = _build_write_file_payload(path, content, mode=mode)
        resp = await self._client._request(
            "PUT",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files",
            json_body=payload,
        )
        return WriteFileResult.from_wire(resp.json())

    async def list(self, path: str | None = None) -> ListFilesResult:
        params = {"path": path} if path is not None else None
        resp = await self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/files/list",
            params=params,
        )
        return ListFilesResult.from_wire(resp.json())


class AsyncSandboxPorts:
    """Async exposed port routing operations bound to a specific sandbox."""

    def __init__(self, client: AsyncBoxFabClient, sandbox_id: str) -> None:
        self._client = client
        self._sandbox_id = sandbox_id

    async def expose(self, port: int) -> ExposePortResult:
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self._sandbox_id)}/ports",
            json_body={"port": port},
        )
        return ExposePortResult.from_wire(resp.json())


class AsyncSandbox:
    """Async handle to a BoxFab sandbox (supports `async with` auto-destroy and PTY terminal)."""

    def __init__(self, client: AsyncBoxFabClient, data: SandboxData) -> None:
        self._client = client
        self.data = data
        self.files = AsyncSandboxFiles(client, data.sandbox_id)
        self.ports = AsyncSandboxPorts(client, data.sandbox_id)
        self.code_interpreter = AsyncSandboxCodeInterpreter(self)

    @property
    def sandbox_id(self) -> str:
        return self.data.sandbox_id

    @property
    def template(self) -> str:
        return self.data.template

    @property
    def state(self) -> str:
        return self.data.state

    @property
    def host_id(self) -> str:
        return self.data.host_id

    @property
    def requested_compute(self) -> ComputeSpec:
        return self.data.requested_compute

    @property
    def actual_plugged_mem_mib(self) -> int:
        return self.data.actual_plugged_mem_mib

    @property
    def placement(self) -> str:
        return self.data.placement

    @property
    def base_url(self) -> str:
        return self.data.base_url

    @property
    def metadata(self) -> dict[str, str]:
        return self.data.metadata

    @property
    def egress(self) -> EgressConfig | None:
        return self.data.egress

    async def refresh(self) -> AsyncSandbox:
        resp = await self._client._request("GET", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}")
        self.data = SandboxData.from_wire(resp.json())
        return self

    async def scale(
        self,
        *,
        target_vcpu_milli: int | None = None,
        target_mem_mib: int | None = None,
        sync_guest_cpus: bool = False,
    ) -> AsyncSandbox:
        payload: dict[str, Any] = {"sync_guest_cpus": sync_guest_cpus}
        if target_vcpu_milli is not None:
            payload["target_vcpu_milli"] = target_vcpu_milli
        if target_mem_mib is not None:
            payload["target_mem_mib"] = target_mem_mib
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/scale",
            json_body=payload,
        )
        self.data = SandboxData.from_wire(resp.json())
        return self

    async def pause(self) -> Checkpoint:
        resp = await self._client._request(
            "POST", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/pause"
        )
        checkpoint = Checkpoint.from_wire(resp.json())
        self.data = replace(self.data, state="paused")
        return checkpoint

    async def resume(
        self,
        *,
        ttl_seconds: int | None = None,
        compute_override: ComputeSpec | None = None,
    ) -> AsyncSandbox:
        payload: dict[str, Any] = {}
        if ttl_seconds is not None:
            payload["ttl_seconds"] = ttl_seconds
        if compute_override is not None:
            payload["compute_override"] = compute_override.to_wire()
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/resume",
            json_body=payload,
        )
        self.data = SandboxData.from_wire(resp.json())
        return self

    async def fork(
        self,
        *,
        count: int = 1,
        ttl_seconds: int | None = None,
        branch_env_overrides: Sequence[Mapping[str, str]] | None = None,
    ) -> AsyncForkSandboxResult:
        payload: dict[str, Any] = {
            "count": count,
            "branch_env_overrides": [dict(m) for m in branch_env_overrides]
            if branch_env_overrides
            else [],
        }
        if ttl_seconds is not None:
            payload["ttl_seconds"] = ttl_seconds
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/fork",
            json_body=payload,
        )
        raw = resp.json()
        return AsyncForkSandboxResult(
            base_checkpoint=Checkpoint.from_wire(raw["base_checkpoint"]),
            branches=[
                AsyncSandbox(self._client, SandboxData.from_wire(b)) for b in raw["branches"]
            ],
        )

    async def create_snapshot(
        self,
        *,
        name: str | None = None,
        memory: bool = True,
    ) -> SandboxSnapshot:
        """Capture a persistent reusable snapshot of this sandbox.

        The sandbox remains running after snapshot capture, and the resulting snapshot
        persists even after this sandbox is destroyed. Pass `snapshot.snapshot_id` or
        `snapshot.name` as `template` to `await client.sandboxes.create(...)` to launch sandboxes
        directly from the snapshot.
        """
        payload = _build_create_snapshot_payload(name=name, memory=memory)
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/snapshots",
            json_body=payload,
        )
        return SandboxSnapshot.from_wire(resp.json())

    async def exec(
        self,
        command: str | Sequence[str],
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout_seconds: int | None = None,
        user: str | None = None,
    ) -> ExecResult:
        payload: dict[str, Any] = {
            "command": _normalize_command(command),
            "env": dict(env) if env else {},
        }
        if cwd is not None:
            payload["cwd"] = cwd
        if timeout_seconds is not None:
            payload["timeout_seconds"] = timeout_seconds
        if user is not None:
            payload["user"] = user
        request_timeout = compute_exec_timeout_seconds(self._client._timeout, timeout_seconds)
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/exec",
            json_body=payload,
            timeout=request_timeout,
        )
        return ExecResult.from_wire(resp.json())

    async def telemetry(self) -> SandboxTelemetry:
        resp = await self._client._request(
            "GET", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/telemetry"
        )
        return SandboxTelemetry.from_wire(resp.json())

    async def logs(self, *, limit: int | None = None) -> SandboxLogs:
        params = {"limit": limit} if limit is not None else None
        resp = await self._client._request(
            "GET",
            f"/v1/sandboxes/{_encode_id(self.sandbox_id)}/logs",
            params=params,
        )
        return SandboxLogs.from_wire(resp.json())

    def terminal(
        self,
        *,
        cols: int = 80,
        rows: int = 24,
        cmd: Sequence[str] | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        auth_mode: TerminalAuthMode = "first_frame",
        open_timeout: float = 15.0,
    ) -> AsyncTerminalSession:
        """Open an interactive WebSocket PTY session (`async with sbx.terminal() as term:`)."""
        return AsyncTerminalSession(
            rack_url=self._client.rack_url,
            api_key=self._client._api_key,
            sandbox_id=self.sandbox_id,
            cols=cols,
            rows=rows,
            cmd=cmd,
            cwd=cwd,
            env=env,
            auth_mode=auth_mode,
            open_timeout=open_timeout,
            rack_url_resolver=self._client.resolve_rack_url,
        )

    async def destroy(self) -> None:
        await self._client._request("DELETE", f"/v1/sandboxes/{_encode_id(self.sandbox_id)}")

    async def __aenter__(self) -> AsyncSandbox:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.destroy()


class AsyncSandboxesResource:
    """Asynchronous `/v1/sandboxes` operations."""

    def __init__(self, client: AsyncBoxFabClient) -> None:
        self._client = client

    async def create(
        self,
        template: str,
        *,
        compute: ComputeSpec | None = None,
        ttl_seconds: int = 300,
        auto_pause: bool = False,
        egress: EgressConfig | None = None,
        env: Mapping[str, str] | None = None,
        secrets: Sequence[SecretBinding] | None = None,
        placement: PlacementClass | None = None,
        metadata: Mapping[str, str] | None = None,
    ) -> AsyncSandbox:
        payload = _build_create_sandbox_payload(
            template=template,
            compute=compute,
            ttl_seconds=ttl_seconds,
            auto_pause=auto_pause,
            egress=egress,
            env=env,
            secrets=secrets,
            placement=placement,
            metadata=metadata,
        )
        resp = await self._client._request("POST", "/v1/sandboxes", json_body=payload)
        return AsyncSandbox(self._client, SandboxData.from_wire(resp.json()))

    async def get(self, sandbox_id: str) -> AsyncSandbox:
        resp = await self._client._request("GET", f"/v1/sandboxes/{_encode_id(sandbox_id)}")
        return AsyncSandbox(self._client, SandboxData.from_wire(resp.json()))

    async def list(self, *, state: str | None = None) -> list[AsyncSandbox]:
        params = {"state": state} if state is not None else None
        resp = await self._client._request("GET", "/v1/sandboxes", params=params)
        raw = resp.json()
        return [
            AsyncSandbox(self._client, SandboxData.from_wire(item))
            for item in raw.get("sandboxes", [])
        ]

    async def destroy(self, sandbox_id: str) -> None:
        await self._client._request("DELETE", f"/v1/sandboxes/{_encode_id(sandbox_id)}")


class AsyncSnapshotsResource:
    """Asynchronous `/v1/snapshots` operations for persistent reusable sandbox snapshots."""

    def __init__(self, client: AsyncBoxFabClient) -> None:
        self._client = client

    async def create(
        self,
        sandbox_id: str,
        *,
        name: str | None = None,
        memory: bool = True,
    ) -> SandboxSnapshot:
        payload = _build_create_snapshot_payload(name=name, memory=memory)
        resp = await self._client._request(
            "POST",
            f"/v1/sandboxes/{_encode_id(sandbox_id)}/snapshots",
            json_body=payload,
        )
        return SandboxSnapshot.from_wire(resp.json())

    async def list(
        self,
        *,
        sandbox_id: str | None = None,
        name: str | None = None,
        limit: int | None = None,
    ) -> builtins.list[SandboxSnapshot]:
        params = _build_list_snapshots_params(sandbox_id=sandbox_id, name=name, limit=limit)
        resp = await self._client._request("GET", "/v1/snapshots", params=params)
        raw = resp.json()
        return [SandboxSnapshot.from_wire(item) for item in raw.get("snapshots", [])]

    async def delete(self, snapshot_id_or_name: str) -> None:
        await self._client._request("DELETE", f"/v1/snapshots/{_encode_id(snapshot_id_or_name)}")


class AsyncTemplatesResource:
    """Asynchronous `/v1/templates*` operations including live SSE build log streaming."""

    def __init__(self, client: AsyncBoxFabClient) -> None:
        self._client = client

    async def list(self, *, visibility: TemplateVisibility | None = None) -> list[Template]:
        params = {"visibility": visibility} if visibility is not None else None
        resp = await self._client._request("GET", "/v1/templates", params=params)
        raw = resp.json()
        return [Template.from_wire(item) for item in raw.get("templates", [])]

    async def build(
        self,
        name: str,
        source: TemplateSource,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        timeout: float | None = None,
    ) -> Template:
        payload = _build_template_payload(
            name=name,
            source=source,
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        resp = await self._client._request(
            "POST",
            "/v1/templates/build",
            json_body=payload,
            timeout=timeout,
        )
        return Template.from_wire(resp.json())

    async def start_build(
        self,
        name: str,
        source: TemplateSource,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
    ) -> TemplateBuild:
        payload = _build_template_payload(
            name=name,
            source=source,
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        resp = await self._client._request("POST", "/v1/templates/builds", json_body=payload)
        return TemplateBuild.from_wire(resp.json())

    async def list_builds(self) -> builtins.list[TemplateBuild]:
        resp = await self._client._request("GET", "/v1/templates/builds")
        raw = resp.json()
        return [TemplateBuild.from_wire(item) for item in raw.get("builds", [])]

    async def get_build(self, build_id: str) -> TemplateBuild:
        resp = await self._client._request("GET", f"/v1/templates/builds/{_encode_id(build_id)}")
        return TemplateBuild.from_wire(resp.json())

    async def stream_build_logs(self, build_id: str) -> AsyncIterator[BuildLogStreamEvent]:
        await self._client.resolve_rack_url()
        path = f"/v1/templates/builds/{_encode_id(build_id)}/logs"
        try:
            async with self._client._http.stream(
                "GET",
                path,
                headers={"Accept": "text/event-stream"},
                timeout=httpx.Timeout(self._client._timeout, read=None),
            ) as resp:
                if resp.status_code >= 400:
                    await resp.aread()
                    raise parse_error_response(resp)
                async for event in iter_sse_text_async(resp.aiter_text()):
                    yield event
        except (httpx.HTTPError, json.JSONDecodeError) as exc:
            raise BoxFabTransportError(f"GET {path} stream failed: {exc}") from exc

    async def wait_for_build(
        self,
        build_id: str,
        *,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Stream live SSE build logs until the build reaches `ready` or `failed`.

        Supports both sync and async `on_log` / `on_status` callbacks. Returns the
        authoritative final `TemplateBuild` record, or raises `BoxFabBuildError` when
        `raise_on_failure=True` (default) and the build fails.
        """
        try:
            async with asyncio.timeout(timeout):
                async for event in self.stream_build_logs(build_id):
                    if event.event == "log" and event.log is not None and on_log is not None:
                        res = on_log(event.log)
                        if inspect.isawaitable(res):
                            await res
                    elif event.event == "status" and event.status is not None:
                        if on_status is not None:
                            res = on_status(event.status)
                            if inspect.isawaitable(res):
                                await res
                        if event.status.is_terminal:
                            break

                build = await self.get_build(build_id)
                while not build.is_terminal:
                    await asyncio.sleep(max(0.01, poll_interval))
                    build = await self.get_build(build_id)
        except TimeoutError as exc:
            raise BoxFabTransportError(
                f"Timed out waiting for template build {build_id} after {timeout}s"
            ) from exc

        if build.status == "failed" and raise_on_failure:
            raise BoxFabBuildError(build)
        return build

    async def build_from_dockerfile(
        self,
        name: str,
        dockerfile: str | Path,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template directly from Dockerfile text (or a `pathlib.Path`).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        started = await self.start_build(
            name,
            DockerfileSource(_resolve_dockerfile_text(dockerfile)),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return await self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    async def build_from_oci(
        self,
        name: str,
        oci_image_ref: str,
        *,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template directly from an OCI image reference (e.g. `python:3.12-slim`).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        started = await self.start_build(
            name,
            OciImageSource(oci_image_ref),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return await self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    async def build_from_declarative(
        self,
        name: str,
        spec: DeclarativeSpec | None = None,
        *,
        base_image: str | None = None,
        apt_packages: Sequence[str] | None = None,
        pip_packages: Sequence[str] | None = None,
        npm_packages: Sequence[str] | None = None,
        run_commands: Sequence[str] | None = None,
        ready_command: str | None = None,
        wait_for_warm_snapshot: bool = False,
        visibility: TemplateVisibility = "private",
        default_vcpu: int | None = None,
        default_mem_mib: int | None = None,
        max_vcpu: int | None = None,
        max_mem_mib: int | None = None,
        wait: bool = True,
        on_log: Callable[[BuildLogLine], Any] | None = None,
        on_status: Callable[[BuildStatusEvent], Any] | None = None,
        raise_on_failure: bool = True,
        poll_interval: float = 1.0,
        timeout: float | None = None,
    ) -> TemplateBuild:
        """Build a Native template from a `DeclarativeSpec` (or inline package kwargs).

        Starts an async build via `POST /v1/templates/builds` and, when `wait=True`
        (default), streams live SSE build logs until completion.
        """
        resolved = _resolve_declarative_spec(
            spec,
            base_image=base_image,
            apt_packages=apt_packages,
            pip_packages=pip_packages,
            npm_packages=npm_packages,
            run_commands=run_commands,
        )
        started = await self.start_build(
            name,
            DeclarativeSource(resolved),
            ready_command=ready_command,
            wait_for_warm_snapshot=wait_for_warm_snapshot,
            visibility=visibility,
            default_vcpu=default_vcpu,
            default_mem_mib=default_mem_mib,
            max_vcpu=max_vcpu,
            max_mem_mib=max_mem_mib,
        )
        if not wait:
            return started
        return await self.wait_for_build(
            started.build_id,
            on_log=on_log,
            on_status=on_status,
            raise_on_failure=raise_on_failure,
            poll_interval=poll_interval,
            timeout=timeout,
        )

    async def delete(self, template_id: str) -> None:
        await self._client._request("DELETE", f"/v1/templates/{_encode_id(template_id)}")


class AsyncBoxFabClient:
    """Asynchronous client for a BoxFab rack Native API (`boxfab.v1`)."""

    def __init__(
        self,
        *,
        rack_url: str | None = None,
        api_key: str | None = None,
        control_url: str | None = None,
        rack_id: str | None = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        headers: Mapping[str, str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        endpoint = resolve_endpoint_config(
            rack_url=rack_url,
            control_url=control_url,
            rack_id=rack_id,
        )
        self._rack_url: str | None = endpoint.rack_url
        self.control_url: str | None = endpoint.control_url
        self._requested_rack_id: str | None = endpoint.rack_id
        self.rack_id: str | None = endpoint.rack_id
        self._api_key = resolve_api_key(api_key)
        self._timeout = float(timeout)
        self._max_retries = max(0, max_retries)
        self._resolve_lock = asyncio.Lock()
        self._http = httpx.AsyncClient(
            base_url=self._rack_url or "",
            headers=build_default_headers(self._api_key, headers),
            timeout=self._timeout,
            transport=transport,
        )
        self.sandboxes = AsyncSandboxesResource(self)
        self.snapshots = AsyncSnapshotsResource(self)
        self.templates = AsyncTemplatesResource(self)

    @property
    def rack_url(self) -> str:
        """Resolved rack data-plane base URL (empty until first call when using discovery)."""
        return self._rack_url or ""

    def _cached_rack_url(self) -> str | None:
        return self._rack_url

    async def resolve_rack_url(self) -> str:
        """Return the direct rack URL or resolve it once via control-plane `GET /v1/racks`."""
        cached = self._cached_rack_url()
        if cached is not None:
            return cached
        async with self._resolve_lock:
            cached = self._cached_rack_url()
            if cached is not None:
                return cached
            if self.control_url is None:
                raise BoxFabConfigError(
                    "Missing rack_url and control_url: cannot resolve rack endpoint."
                )
            discovery_url = build_rack_discovery_url(self.control_url)
            resp = await request_async(
                self._http,
                "GET",
                discovery_url,
                max_retries=self._max_retries,
            )
            try:
                payload = resp.json()
            except json.JSONDecodeError as exc:
                raise BoxFabTransportError(
                    f"GET {discovery_url} returned invalid JSON: {exc}"
                ) from exc
            resolved_id, resolved_url = select_discovered_rack_url(
                payload,
                rack_id=self._requested_rack_id,
            )
            self._http.base_url = httpx.URL(resolved_url)
            if resolved_id is not None:
                self.rack_id = resolved_id
            self._rack_url = resolved_url
            return resolved_url

    async def _request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json_body: Any = None,
        timeout: float | None = None,
    ) -> httpx.Response:
        await self.resolve_rack_url()
        return await request_async(
            self._http,
            method,
            path,
            max_retries=self._max_retries,
            params=params,
            json_body=json_body,
            timeout=timeout,
        )

    async def healthz(self) -> dict[str, Any]:
        resp = await self._request("GET", "/healthz")
        data = resp.json()
        return dict(data) if isinstance(data, dict) else {"status": str(data)}

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> AsyncBoxFabClient:
        return self

    async def __aexit__(self, *_exc: Any) -> None:
        await self.aclose()
