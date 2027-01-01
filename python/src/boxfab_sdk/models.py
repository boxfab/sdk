"""Wire models for the BoxFab Native API (`boxfab.v1`)."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from typing import Any, Literal, cast

EgressPreset = Literal["deny", "packages", "ai_apis", "web", "open"]
PlacementClass = Literal["shared", "dedicated"]
TemplateVisibility = Literal["private", "platform"]
TemplateBuildStatus = Literal["queued", "building", "ready", "failed"]
SandboxLogSource = Literal["lifecycle", "exec", "serial"]
SandboxLogLevel = Literal["info", "warn", "error"]


def _as_dict(raw: Any, context: str) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError(f"expected JSON object for {context}, got {type(raw).__name__}")
    return raw


@dataclass(frozen=True, slots=True)
class ComputeSpec:
    """Compute bounds for live CPU and RAM scaling."""

    vcpu_milli: int | None = None
    max_vcpus: int | None = None
    mem_mib: int | None = None
    max_mem_mib: int | None = None
    disk_mib: int | None = None

    def to_wire(self) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if self.vcpu_milli is not None:
            payload["vcpu_milli"] = self.vcpu_milli
        if self.max_vcpus is not None:
            payload["max_vcpus"] = self.max_vcpus
        if self.mem_mib is not None:
            payload["mem_mib"] = self.mem_mib
        if self.max_mem_mib is not None:
            payload["max_mem_mib"] = self.max_mem_mib
        if self.disk_mib is not None:
            payload["disk_mib"] = self.disk_mib
        return payload

    @classmethod
    def from_wire(cls, raw: Any) -> ComputeSpec:
        d = _as_dict(raw, "ComputeSpec")
        return cls(
            vcpu_milli=int(d["vcpu_milli"]),
            max_vcpus=int(d["max_vcpus"]),
            mem_mib=int(d["mem_mib"]),
            max_mem_mib=int(d["max_mem_mib"]),
            disk_mib=int(d.get("disk_mib", 4096)),
        )


@dataclass(frozen=True, slots=True)
class EgressConfig:
    """Per-sandbox outbound network policy narrowing the tenant lease.

    Supported presets form a strict ladder:
    ``"deny"`` < ``"packages"`` (22 default curated package registries) <
    ``"ai_apis"`` (22 package registries + 5 default curated AI/LLM API endpoints on HTTPS :443 —
    ``api.openai.com``, ``api.anthropic.com``, ``generativelanguage.googleapis.com``,
    ``aiplatform.googleapis.com``, ``api.mistral.ai``; operator-editable in Console) <
    ``"web"`` (DNS :53, HTTP :80, HTTPS :443) <
    ``"open"`` (all public ports except unconditionally blocked SMTP; per-tenant operator opt-in
    only).
    """

    preset: EgressPreset = "web"
    allow_domains: list[str] = field(default_factory=list)

    def to_wire(self) -> dict[str, Any]:
        return {
            "preset": self.preset,
            "allow_domains": list(self.allow_domains),
        }

    @classmethod
    def from_wire(cls, raw: Any) -> EgressConfig:
        d = _as_dict(raw, "EgressConfig")
        raw_domains = d.get("allow_domains")
        allow_domains = (
            [str(item) for item in raw_domains] if isinstance(raw_domains, list) else []
        )
        raw_preset = d.get("preset")
        preset = str(raw_preset) if raw_preset is not None else "web"
        return cls(
            preset=cast(EgressPreset, preset),
            allow_domains=allow_domains,
        )


@dataclass(frozen=True, slots=True)
class SecretBinding:
    """Host-side secret injection rule (real credentials never enter guest RAM)."""

    env_var: str
    secret_ref: str
    allowed_hosts: list[str] = field(default_factory=list)
    header_name: str | None = None

    def to_wire(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "env_var": self.env_var,
            "secret_ref": self.secret_ref,
            "allowed_hosts": list(self.allowed_hosts),
        }
        if self.header_name is not None:
            payload["header_name"] = self.header_name
        return payload


@dataclass(frozen=True, slots=True)
class SandboxData:
    """Immutable snapshot of a BoxFab sandbox returned by `/v1/sandboxes*`."""

    sandbox_id: str
    template: str
    state: str
    host_id: str
    requested_compute: ComputeSpec
    actual_plugged_mem_mib: int
    placement: str
    created_at_unix: int
    expires_at_unix: int
    base_url: str
    metadata: dict[str, str] = field(default_factory=dict)
    egress: EgressConfig | None = None

    @classmethod
    def from_wire(cls, raw: Any) -> SandboxData:
        d = _as_dict(raw, "Sandbox")
        meta = d.get("metadata") or {}
        raw_egress = d.get("egress")
        return cls(
            sandbox_id=str(d["sandbox_id"]),
            template=str(d["template"]),
            state=str(d["state"]),
            host_id=str(d["host_id"]),
            requested_compute=ComputeSpec.from_wire(d["requested_compute"]),
            actual_plugged_mem_mib=int(d["actual_plugged_mem_mib"]),
            placement=str(d["placement"]),
            created_at_unix=int(d["created_at_unix"]),
            expires_at_unix=int(d["expires_at_unix"]),
            base_url=str(d["base_url"]),
            metadata={str(k): str(v) for k, v in meta.items()},
            egress=EgressConfig.from_wire(raw_egress) if raw_egress is not None else None,
        )


@dataclass(frozen=True, slots=True)
class Checkpoint:
    """Point-in-time VM memory + disk checkpoint returned by pause or fork."""

    checkpoint_id: str
    sandbox_id: str
    label: str
    mem_bytes: int
    disk_bytes: int
    created_at_unix: int

    @classmethod
    def from_wire(cls, raw: Any) -> Checkpoint:
        d = _as_dict(raw, "Checkpoint")
        return cls(
            checkpoint_id=str(d["checkpoint_id"]),
            sandbox_id=str(d["sandbox_id"]),
            label=str(d["label"]),
            mem_bytes=int(d["mem_bytes"]),
            disk_bytes=int(d["disk_bytes"]),
            created_at_unix=int(d["created_at_unix"]),
        )


@dataclass(frozen=True, slots=True)
class SandboxSnapshot:
    """Persistent reusable sandbox snapshot returned by `/v1/sandboxes/{id}/snapshots`
    and `/v1/snapshots`.

    Snapshots survive source sandbox destruction, replicate across rack workers,
    and can be spawned directly by passing `snapshot_id` or `name` as the `template`
    argument to `client.sandboxes.create(...)`.
    """

    snapshot_id: str
    tenant_id: str
    source_sandbox_id: str
    base_template: str
    memory_captured: bool
    compute: ComputeSpec
    actual_plugged_mem_mib: int
    host_id: str
    mem_bytes: int
    disk_bytes: int
    created_at_unix: int
    name: str | None = None

    @classmethod
    def from_wire(cls, raw: Any) -> SandboxSnapshot:
        d = _as_dict(raw, "SandboxSnapshot")
        return cls(
            snapshot_id=str(d["snapshot_id"]),
            tenant_id=str(d["tenant_id"]),
            source_sandbox_id=str(d["source_sandbox_id"]),
            base_template=str(d["base_template"]),
            name=str(d["name"]) if d.get("name") is not None else None,
            memory_captured=bool(d["memory_captured"]),
            compute=ComputeSpec.from_wire(d["compute"]),
            actual_plugged_mem_mib=int(d["actual_plugged_mem_mib"]),
            host_id=str(d["host_id"]),
            mem_bytes=int(d["mem_bytes"]),
            disk_bytes=int(d["disk_bytes"]),
            created_at_unix=int(d["created_at_unix"]),
        )


@dataclass(frozen=True, slots=True)
class ExecResult:
    """Result of executing a command inside a sandbox via `POST /v1/sandboxes/{id}/exec`."""

    exit_code: int
    stdout: str
    stderr: str
    duration_ms: int
    truncated: bool

    @property
    def ok(self) -> bool:
        return self.exit_code == 0

    @classmethod
    def from_wire(cls, raw: Any) -> ExecResult:
        d = _as_dict(raw, "ExecResponse")
        return cls(
            exit_code=int(d["exit_code"]),
            stdout=str(d["stdout"]),
            stderr=str(d["stderr"]),
            duration_ms=int(d["duration_ms"]),
            truncated=bool(d["truncated"]),
        )


@dataclass(frozen=True, slots=True)
class ReadFileResult:
    """File read response supporting both UTF-8 text and base64 binary payloads."""

    path: str
    content: str
    encoding: str
    truncated: bool

    def as_bytes(self) -> bytes:
        if self.encoding == "base64":
            return base64.b64decode(self.content.encode("ascii"))
        return self.content.encode("utf-8")

    @property
    def text(self) -> str:
        if self.encoding == "base64":
            return self.as_bytes().decode("utf-8", errors="replace")
        return self.content

    @classmethod
    def from_wire(cls, raw: Any) -> ReadFileResult:
        d = _as_dict(raw, "ReadFileResponse")
        return cls(
            path=str(d["path"]),
            content=str(d["content"]),
            encoding=str(d["encoding"]),
            truncated=bool(d["truncated"]),
        )


@dataclass(frozen=True, slots=True)
class WriteFileResult:
    """Result of writing a file into a sandbox."""

    path: str
    bytes_written: int

    @classmethod
    def from_wire(cls, raw: Any) -> WriteFileResult:
        d = _as_dict(raw, "WriteFileResponse")
        return cls(path=str(d["path"]), bytes_written=int(d["bytes_written"]))


@dataclass(frozen=True, slots=True)
class FileListEntry:
    """Single directory entry returned by `GET /v1/sandboxes/{id}/files/list`."""

    name: str
    is_dir: bool
    size_bytes: int
    mtime_unix: int

    @classmethod
    def from_wire(cls, raw: Any) -> FileListEntry:
        d = _as_dict(raw, "FileListEntry")
        return cls(
            name=str(d["name"]),
            is_dir=bool(d["is_dir"]),
            size_bytes=int(d["size_bytes"]),
            mtime_unix=int(d["mtime_unix"]),
        )


@dataclass(frozen=True, slots=True)
class ListFilesResult:
    """Directory listing inside a sandbox."""

    path: str
    entries: list[FileListEntry]

    @classmethod
    def from_wire(cls, raw: Any) -> ListFilesResult:
        d = _as_dict(raw, "ListFilesResponse")
        return cls(
            path=str(d["path"]),
            entries=[FileListEntry.from_wire(item) for item in d.get("entries", [])],
        )


@dataclass(frozen=True, slots=True)
class ExposePortResult:
    """Exposed sandbox port routing metadata."""

    sandbox_id: str
    port: int
    url: str

    @classmethod
    def from_wire(cls, raw: Any) -> ExposePortResult:
        d = _as_dict(raw, "ExposePortResponse")
        return cls(
            sandbox_id=str(d["sandbox_id"]),
            port=int(d["port"]),
            url=str(d["url"]),
        )


@dataclass(frozen=True, slots=True)
class TelemetrySample:
    """Single point in a sandbox's rolling telemetry ring."""

    timestamp_unix: int
    cpu_pct: float
    mem_current_mib: float
    mem_plugged_mib: int
    disk_used_mib: float

    @classmethod
    def from_wire(cls, raw: Any) -> TelemetrySample:
        d = _as_dict(raw, "TelemetrySample")
        return cls(
            timestamp_unix=int(d["timestamp_unix"]),
            cpu_pct=float(d["cpu_pct"]),
            mem_current_mib=float(d["mem_current_mib"]),
            mem_plugged_mib=int(d["mem_plugged_mib"]),
            disk_used_mib=float(d["disk_used_mib"]),
        )


@dataclass(frozen=True, slots=True)
class SandboxTelemetry:
    """Live zero-sidecar telemetry snapshot returned by `GET /v1/sandboxes/{id}/telemetry`."""

    sandbox_id: str
    state: str
    observed_at_unix: int
    cpu_pct: float
    cpu_usage_usec: int
    vcpu_quota_milli: int
    mem_current_mib: float
    mem_plugged_mib: int
    mem_max_mib: int
    disk_used_mib: float
    disk_max_mib: int
    metrics_fifo_available: bool
    samples: list[TelemetrySample] = field(default_factory=list)

    @classmethod
    def from_wire(cls, raw: Any) -> SandboxTelemetry:
        d = _as_dict(raw, "SandboxTelemetry")
        return cls(
            sandbox_id=str(d["sandbox_id"]),
            state=str(d["state"]),
            observed_at_unix=int(d["observed_at_unix"]),
            cpu_pct=float(d["cpu_pct"]),
            cpu_usage_usec=int(d["cpu_usage_usec"]),
            vcpu_quota_milli=int(d["vcpu_quota_milli"]),
            mem_current_mib=float(d["mem_current_mib"]),
            mem_plugged_mib=int(d["mem_plugged_mib"]),
            mem_max_mib=int(d["mem_max_mib"]),
            disk_used_mib=float(d["disk_used_mib"]),
            disk_max_mib=int(d["disk_max_mib"]),
            metrics_fifo_available=bool(d["metrics_fifo_available"]),
            samples=[TelemetrySample.from_wire(s) for s in d.get("samples", [])],
        )


@dataclass(frozen=True, slots=True)
class SandboxLogEntry:
    """Single lifecycle, exec, or serial console log line."""

    timestamp_unix: int
    source: str
    level: str
    message: str

    @classmethod
    def from_wire(cls, raw: Any) -> SandboxLogEntry:
        d = _as_dict(raw, "SandboxLogEntry")
        return cls(
            timestamp_unix=int(d["timestamp_unix"]),
            source=str(d["source"]),
            level=str(d["level"]),
            message=str(d["message"]),
        )


@dataclass(frozen=True, slots=True)
class SandboxLogs:
    """Bounded sandbox log snapshot returned by `GET /v1/sandboxes/{id}/logs`."""

    sandbox_id: str
    entries: list[SandboxLogEntry]

    @classmethod
    def from_wire(cls, raw: Any) -> SandboxLogs:
        d = _as_dict(raw, "SandboxLogsResponse")
        return cls(
            sandbox_id=str(d["sandbox_id"]),
            entries=[SandboxLogEntry.from_wire(e) for e in d.get("entries", [])],
        )


@dataclass(frozen=True, slots=True)
class DeclarativeSpec:
    """Declarative template recipe rendered deterministically into a standard Dockerfile."""

    base_image: str
    apt_packages: list[str] = field(default_factory=list)
    pip_packages: list[str] = field(default_factory=list)
    npm_packages: list[str] = field(default_factory=list)
    run_commands: list[str] = field(default_factory=list)

    def to_wire(self) -> dict[str, Any]:
        return {
            "base_image": self.base_image,
            "apt_packages": list(self.apt_packages),
            "pip_packages": list(self.pip_packages),
            "npm_packages": list(self.npm_packages),
            "run_commands": list(self.run_commands),
        }


@dataclass(frozen=True, slots=True)
class OciImageSource:
    """Build a template directly from an OCI image reference."""

    oci_image_ref: str

    def to_wire(self) -> dict[str, Any]:
        return {"source_type": "oci_image", "oci_image_ref": self.oci_image_ref}


@dataclass(frozen=True, slots=True)
class DockerfileSource:
    """Build a template from raw Dockerfile text."""

    dockerfile: str

    def to_wire(self) -> dict[str, Any]:
        return {"source_type": "dockerfile", "dockerfile": self.dockerfile}


@dataclass(frozen=True, slots=True)
class DeclarativeSource:
    """Build a template from a structured DeclarativeSpec."""

    declarative: DeclarativeSpec

    def to_wire(self) -> dict[str, Any]:
        return {"source_type": "declarative", "declarative": self.declarative.to_wire()}


TemplateSource = OciImageSource | DockerfileSource | DeclarativeSource


@dataclass(frozen=True, slots=True)
class Template:
    """Template metadata returned by `/v1/templates` and `POST /v1/templates/build`."""

    template_id: str
    name: str
    digest: str
    erofs_layer_digests: list[str]
    total_erofs_bytes: int
    has_warm_snapshot: bool
    created_at_unix: int
    visibility: str = "private"
    slug: str | None = None
    version_digest: str | None = None
    channel: str | None = None
    total_size_bytes: int | None = None
    cpu_profile: str | None = None
    prewarm_status: str | None = None
    default_vcpu: int | None = None
    default_mem_mib: int | None = None
    max_vcpu: int | None = None
    max_mem_mib: int | None = None

    @classmethod
    def from_wire(cls, raw: Any) -> Template:
        d = _as_dict(raw, "Template")
        return cls(
            template_id=str(d["template_id"]),
            name=str(d["name"]),
            digest=str(d["digest"]),
            erofs_layer_digests=[str(x) for x in d.get("erofs_layer_digests", [])],
            total_erofs_bytes=int(d["total_erofs_bytes"]),
            has_warm_snapshot=bool(d["has_warm_snapshot"]),
            created_at_unix=int(d["created_at_unix"]),
            visibility=str(d.get("visibility", "private")),
            slug=str(d["slug"]) if d.get("slug") is not None else None,
            version_digest=(
                str(d["version_digest"]) if d.get("version_digest") is not None else None
            ),
            channel=str(d["channel"]) if d.get("channel") is not None else None,
            total_size_bytes=(
                int(d["total_size_bytes"]) if d.get("total_size_bytes") is not None else None
            ),
            cpu_profile=str(d["cpu_profile"]) if d.get("cpu_profile") is not None else None,
            prewarm_status=(
                str(d["prewarm_status"]) if d.get("prewarm_status") is not None else None
            ),
            default_vcpu=(
                int(d["default_vcpu"]) if d.get("default_vcpu") is not None else None
            ),
            default_mem_mib=(
                int(d["default_mem_mib"]) if d.get("default_mem_mib") is not None else None
            ),
            max_vcpu=int(d["max_vcpu"]) if d.get("max_vcpu") is not None else None,
            max_mem_mib=(
                int(d["max_mem_mib"]) if d.get("max_mem_mib") is not None else None
            ),
        )


@dataclass(frozen=True, slots=True)
class BuildLogLine:
    """Single stage-annotated template build log line."""

    timestamp_unix: int
    stage: str
    line: str

    @classmethod
    def from_wire(cls, raw: Any) -> BuildLogLine:
        d = _as_dict(raw, "BuildLogLine")
        return cls(
            timestamp_unix=int(d["timestamp_unix"]),
            stage=str(d["stage"]),
            line=str(d["line"]),
        )


@dataclass(frozen=True, slots=True)
class BuildStatusEvent:
    """SSE `status` frame emitted by `GET /v1/templates/builds/{build_id}/logs`."""

    status: str
    template_id: str | None
    duration_ms: int
    error: str | None

    @property
    def is_terminal(self) -> bool:
        return self.status in ("ready", "failed")

    @classmethod
    def from_wire(cls, raw: Any) -> BuildStatusEvent:
        d = _as_dict(raw, "BuildStatusEvent")
        return cls(
            status=str(d["status"]),
            template_id=str(d["template_id"]) if d.get("template_id") is not None else None,
            duration_ms=int(d["duration_ms"]),
            error=str(d["error"]) if d.get("error") is not None else None,
        )


@dataclass(frozen=True, slots=True)
class TemplateBuild:
    """Template build job record returned by `/v1/templates/builds*`."""

    build_id: str
    template_name: str
    template_id: str | None
    visibility: str
    status: str
    started_at_unix: int
    finished_at_unix: int | None
    duration_ms: int
    error: str | None
    logs: list[BuildLogLine] = field(default_factory=list)
    compat_source: str | None = None

    @property
    def is_terminal(self) -> bool:
        return self.status in ("ready", "failed")

    @classmethod
    def from_wire(cls, raw: Any) -> TemplateBuild:
        d = _as_dict(raw, "TemplateBuild")
        return cls(
            build_id=str(d["build_id"]),
            template_name=str(d["template_name"]),
            template_id=str(d["template_id"]) if d.get("template_id") is not None else None,
            visibility=str(d.get("visibility", "private")),
            status=str(d["status"]),
            started_at_unix=int(d["started_at_unix"]),
            finished_at_unix=(
                int(d["finished_at_unix"]) if d.get("finished_at_unix") is not None else None
            ),
            duration_ms=int(d["duration_ms"]),
            error=str(d["error"]) if d.get("error") is not None else None,
            logs=[BuildLogLine.from_wire(item) for item in d.get("logs", [])],
            compat_source=(
                str(d["compat_source"]) if d.get("compat_source") is not None else None
            ),
        )


@dataclass(frozen=True, slots=True)
class BuildLogStreamEvent:
    """Typed Server-Sent Event yielded by `stream_build_logs`."""

    event: Literal["log", "status"]
    log: BuildLogLine | None = None
    status: BuildStatusEvent | None = None


@dataclass(frozen=True, slots=True)
class CodeContext:
    """Isolated stateful execution context inside a Code Interpreter sandbox."""

    id: str
    language: str
    cwd: str

    @classmethod
    def from_wire(cls, raw: Any) -> CodeContext:
        d = _as_dict(raw, "CodeContext")
        return cls(
            id=str(d["id"]),
            language=str(d["language"]),
            cwd=str(d["cwd"]),
        )


@dataclass(frozen=True, slots=True)
class CodeInterpreterHealth:
    """Readiness summary returned by `GET /health` on a Code Interpreter sandbox."""

    status: str
    default_context_ready: bool
    contexts: int
    languages: list[str] = field(default_factory=list)
    runtime: str | None = None

    @classmethod
    def from_wire(cls, raw: Any) -> CodeInterpreterHealth:
        d = _as_dict(raw, "CodeInterpreterHealth")
        raw_langs = d.get("languages")
        langs = [str(item) for item in raw_langs] if isinstance(raw_langs, list) else []
        return cls(
            status=str(d.get("status", "unknown")),
            default_context_ready=bool(d.get("default_context_ready", False)),
            contexts=int(d.get("contexts", 0)),
            languages=langs,
            runtime=str(d["runtime"]) if d.get("runtime") is not None else None,
        )


@dataclass(frozen=True, slots=True)
class ExecutionError:
    """Runtime exception or command error returned by a Code Interpreter cell."""

    name: str
    value: str
    traceback: str = ""

    @classmethod
    def from_wire(cls, raw: Any) -> ExecutionError:
        d = _as_dict(raw, "ExecutionError")
        return cls(
            name=str(d.get("name", "Error")),
            value=str(d.get("value", "")),
            traceback=str(d.get("traceback", "")),
        )


@dataclass(frozen=True, slots=True)
class ExecutionLogs:
    """Captured stdout and stderr chunks emitted during code execution."""

    stdout: list[str] = field(default_factory=list)
    stderr: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ExecutionOutput:
    """Rich display or expression output returned by a Code Interpreter cell."""

    text: str | None = None
    html: str | None = None
    markdown: str | None = None
    png: str | None = None
    jpeg: str | None = None
    svg: str | None = None
    pdf: str | None = None
    latex: str | None = None
    javascript: str | None = None
    json: Any = None
    data: dict[str, Any] = field(default_factory=dict)
    is_main_result: bool = False

    @classmethod
    def from_wire(cls, raw: Any) -> ExecutionOutput:
        d = _as_dict(raw, "ExecutionOutput")
        raw_data: dict[str, Any] = {}
        for key, value in d.items():
            if key in ("type", "is_main_result"):
                continue
            if key in ("extra", "data") and isinstance(value, dict):
                raw_data.update({str(k): v for k, v in value.items()})
            else:
                raw_data[str(key)] = value

        return cls(
            text=str(d["text"]) if d.get("text") is not None else None,
            html=str(d["html"]) if d.get("html") is not None else None,
            markdown=str(d["markdown"]) if d.get("markdown") is not None else None,
            png=str(d["png"]) if d.get("png") is not None else None,
            jpeg=str(d["jpeg"]) if d.get("jpeg") is not None else None,
            svg=str(d["svg"]) if d.get("svg") is not None else None,
            pdf=str(d["pdf"]) if d.get("pdf") is not None else None,
            latex=str(d["latex"]) if d.get("latex") is not None else None,
            javascript=str(d["javascript"]) if d.get("javascript") is not None else None,
            json=d["json"] if "json" in d and d["json"] is not None else None,
            data=raw_data,
            is_main_result=bool(d.get("is_main_result", False)),
        )


@dataclass(frozen=True, slots=True)
class CodeExecutionResult:
    """Structured result of executing code via `sbx.code_interpreter.run_code(...)`."""

    logs: ExecutionLogs = field(default_factory=ExecutionLogs)
    results: list[ExecutionOutput] = field(default_factory=list)
    error: ExecutionError | None = None
    execution_count: int | None = None

    @property
    def ok(self) -> bool:
        """True when execution completed without raising a runtime error."""
        return self.error is None

    @property
    def text(self) -> str | None:
        """Text representation of the primary result, or the first text output if any."""
        for item in self.results:
            if item.is_main_result and item.text is not None:
                return item.text
        for item in self.results:
            if item.text is not None:
                return item.text
        return None
