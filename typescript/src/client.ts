/** Main TypeScript client & live Sandbox handle for the BoxFab Native API (`boxfab.v1`). */

import { SandboxCodeInterpreter } from "./code-interpreter.js";
import { BoxFabBuildError, BoxFabTransportError } from "./errors.js";
import { TerminalSession, type WebSocketCtor } from "./terminal.js";
import {
  DEFAULT_CONTROL_URL,
  DEFAULT_MAX_RETRIES,
  DEFAULT_TIMEOUT_MS,
  type FetchLike,
  type TransportConfig,
  computeExecTimeoutMs,
  decodeBase64,
  decodeUtf8,
  encodeBase64,
  encodeUtf8,
  ensureRackUrl,
  parseSseStream,
  requestRaw,
  resolveApiKey,
  resolveEndpointConfig,
  sleepWithSignal,
} from "./transport.js";
import type {
  BuildFromDeclarativeOptions,
  BuildFromDockerfileOptions,
  BuildFromOciOptions,
  BuildLogStreamEvent,
  BuildTemplateOptions,
  Checkpoint,
  CreateSandboxOptions,
  CreateSnapshotOptions,
  EgressConfig,
  ExecOptions,
  ExecResult,
  ExposePortResult,
  ForkSandboxOptions,
  ListFilesResult,
  ListSnapshotsOptions,
  ReadFileResult,
  ReadFileWireResponse,
  ResumeSandboxOptions,
  SandboxData,
  SandboxLogs,
  SandboxSnapshot,
  SandboxTelemetry,
  ScaleSandboxOptions,
  Template,
  TemplateBuild,
  TemplateVisibility,
  TerminalOptions,
  WaitForBuildOptions,
  WriteFileOptions,
  WriteFileResult,
} from "./types.js";

export interface BoxFabClientOptions {
  rackUrl?: string;
  apiKey?: string;
  controlUrl?: string;
  rackId?: string;
  timeoutMs?: number;
  maxRetries?: number;
  headers?: Record<string, string>;
  fetch?: FetchLike;
  WebSocket?: WebSocketCtor;
}

export interface ForkSandboxResult {
  base_checkpoint: Checkpoint;
  branches: Sandbox[];
}

function normalizeCommand(command: string | string[]): string[] {
  if (typeof command === "string") {
    return ["sh", "-lc", command];
  }
  if (command.length === 0) {
    throw new Error("command must not be empty");
  }
  return command;
}

function wrapReadFileResult(wire: ReadFileWireResponse): ReadFileResult {
  return {
    ...wire,
    bytes(): Uint8Array {
      return wire.encoding === "base64" ? decodeBase64(wire.content) : encodeUtf8(wire.content);
    },
    text(): string {
      return wire.encoding === "base64" ? decodeUtf8(decodeBase64(wire.content)) : wire.content;
    },
  };
}

function buildTemplateBody(options: BuildTemplateOptions): Record<string, unknown> {
  const body: Record<string, unknown> = {
    name: options.name,
    ...options.source,
    wait_for_warm_snapshot: options.wait_for_warm_snapshot ?? false,
    visibility: options.visibility ?? "private",
  };
  if (options.ready_command !== undefined) {
    body.ready_command = options.ready_command;
  }
  if (options.default_vcpu !== undefined) {
    body.default_vcpu = options.default_vcpu;
  }
  if (options.default_mem_mib !== undefined) {
    body.default_mem_mib = options.default_mem_mib;
  }
  if (options.max_vcpu !== undefined) {
    body.max_vcpu = options.max_vcpu;
  }
  if (options.max_mem_mib !== undefined) {
    body.max_mem_mib = options.max_mem_mib;
  }
  return body;
}

function buildCreateSnapshotBody(options?: CreateSnapshotOptions): Record<string, unknown> {
  const body: Record<string, unknown> = {
    memory: options?.memory ?? true,
  };
  if (options?.name !== undefined) {
    body.name = options.name;
  }
  return body;
}

function isTerminalBuildStatus(status: string): boolean {
  return status === "ready" || status === "failed";
}

export class SandboxFiles {
  private readonly cfg: TransportConfig;
  private readonly sandboxId: string;

  constructor(cfg: TransportConfig, sandboxId: string) {
    this.cfg = cfg;
    this.sandboxId = sandboxId;
  }

  async read(path: string): Promise<ReadFileResult> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/files`,
      { params: { path } },
    );
    const wire = (await resp.json()) as ReadFileWireResponse;
    return wrapReadFileResult(wire);
  }

  async write(
    path: string,
    content: string | Uint8Array,
    options?: WriteFileOptions,
  ): Promise<WriteFileResult> {
    const body: Record<string, unknown> =
      typeof content === "string"
        ? { path, content, encoding: "utf8" }
        : { path, content: encodeBase64(content), encoding: "base64" };
    if (options?.mode !== undefined) {
      body.mode = options.mode;
    }
    const resp = await requestRaw(
      this.cfg,
      "PUT",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/files`,
      { body },
    );
    return (await resp.json()) as WriteFileResult;
  }

  async list(path?: string): Promise<ListFilesResult> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/files/list`,
      { params: path !== undefined ? { path } : undefined },
    );
    return (await resp.json()) as ListFilesResult;
  }
}

export class SandboxPorts {
  private readonly cfg: TransportConfig;
  private readonly sandboxId: string;

  constructor(cfg: TransportConfig, sandboxId: string) {
    this.cfg = cfg;
    this.sandboxId = sandboxId;
  }

  async expose(port: number): Promise<ExposePortResult> {
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/ports`,
      { body: { port } },
    );
    return (await resp.json()) as ExposePortResult;
  }
}

export class Sandbox {
  data: SandboxData;
  readonly files: SandboxFiles;
  readonly ports: SandboxPorts;
  readonly codeInterpreter: SandboxCodeInterpreter;
  private readonly cfg: TransportConfig;
  private readonly wsCtor?: WebSocketCtor;

  constructor(cfg: TransportConfig, data: SandboxData, wsCtor?: WebSocketCtor) {
    this.cfg = cfg;
    this.data = data;
    this.wsCtor = wsCtor;
    this.files = new SandboxFiles(cfg, data.sandbox_id);
    this.ports = new SandboxPorts(cfg, data.sandbox_id);
    this.codeInterpreter = new SandboxCodeInterpreter(cfg, (port) => this.ports.expose(port));
  }

  get sandboxId(): string {
    return this.data.sandbox_id;
  }

  get state(): string {
    return this.data.state;
  }

  get hostId(): string {
    return this.data.host_id;
  }

  get baseUrl(): string {
    return this.data.base_url;
  }

  get egress(): EgressConfig | null {
    return this.data.egress ?? null;
  }

  async refresh(): Promise<Sandbox> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}`,
    );
    this.data = (await resp.json()) as SandboxData;
    return this;
  }

  async scale(options: ScaleSandboxOptions): Promise<Sandbox> {
    const body: Record<string, unknown> = {
      sync_guest_cpus: options.sync_guest_cpus ?? false,
    };
    if (options.target_vcpu_milli !== undefined) {
      body.target_vcpu_milli = options.target_vcpu_milli;
    }
    if (options.target_mem_mib !== undefined) {
      body.target_mem_mib = options.target_mem_mib;
    }
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/scale`,
      { body },
    );
    this.data = (await resp.json()) as SandboxData;
    return this;
  }

  async pause(): Promise<Checkpoint> {
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/pause`,
    );
    const checkpoint = (await resp.json()) as Checkpoint;
    this.data = { ...this.data, state: "paused" };
    return checkpoint;
  }

  async resume(options?: ResumeSandboxOptions): Promise<Sandbox> {
    const body: Record<string, unknown> = {};
    if (options?.ttl_seconds !== undefined) {
      body.ttl_seconds = options.ttl_seconds;
    }
    if (options?.compute_override !== undefined) {
      body.compute_override = options.compute_override;
    }
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/resume`,
      { body },
    );
    this.data = (await resp.json()) as SandboxData;
    return this;
  }

  async fork(options?: ForkSandboxOptions): Promise<ForkSandboxResult> {
    const body: Record<string, unknown> = {
      count: options?.count ?? 1,
      branch_env_overrides: options?.branch_env_overrides ?? [],
    };
    if (options?.ttl_seconds !== undefined) {
      body.ttl_seconds = options.ttl_seconds;
    }
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/fork`,
      { body },
    );
    const raw = (await resp.json()) as {
      base_checkpoint: Checkpoint;
      branches: SandboxData[];
    };
    return {
      base_checkpoint: raw.base_checkpoint,
      branches: raw.branches.map((b) => new Sandbox(this.cfg, b, this.wsCtor)),
    };
  }

  /**
   * Capture a persistent reusable snapshot of this sandbox.
   *
   * The sandbox remains running after snapshot capture, and the resulting snapshot
   * survives destruction of this sandbox. Pass `snapshot.snapshot_id` or `snapshot.name`
   * as `template` to `client.sandboxes.create({ template })` to launch sandboxes directly
   * from the snapshot.
   */
  async createSnapshot(options?: CreateSnapshotOptions): Promise<SandboxSnapshot> {
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/snapshots`,
      { body: buildCreateSnapshotBody(options) },
    );
    return (await resp.json()) as SandboxSnapshot;
  }

  async exec(command: string | string[], options?: ExecOptions): Promise<ExecResult> {
    const body: Record<string, unknown> = {
      command: normalizeCommand(command),
      env: options?.env ?? {},
    };
    if (options?.cwd !== undefined) body.cwd = options.cwd;
    if (options?.timeout_seconds !== undefined) body.timeout_seconds = options.timeout_seconds;
    if (options?.user !== undefined) body.user = options.user;

    const timeoutMs = computeExecTimeoutMs(this.cfg.timeoutMs, options?.timeout_seconds);
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/exec`,
      { body, timeoutMs },
    );
    return (await resp.json()) as ExecResult;
  }

  async telemetry(): Promise<SandboxTelemetry> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/telemetry`,
    );
    return (await resp.json()) as SandboxTelemetry;
  }

  async logs(options?: { limit?: number }): Promise<SandboxLogs> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}/logs`,
      { params: options?.limit !== undefined ? { limit: options.limit } : undefined },
    );
    return (await resp.json()) as SandboxLogs;
  }

  async terminal(options?: TerminalOptions): Promise<TerminalSession> {
    const rackUrl = await ensureRackUrl(this.cfg);
    return await TerminalSession.connect({
      rackUrl,
      apiKey: this.cfg.apiKey,
      sandboxId: this.sandboxId,
      options,
      WebSocketImpl: this.wsCtor,
    });
  }

  async destroy(): Promise<void> {
    await requestRaw(
      this.cfg,
      "DELETE",
      `/v1/sandboxes/${encodeURIComponent(this.sandboxId)}`,
    );
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.destroy();
  }
}

export class SandboxesResource {
  private readonly cfg: TransportConfig;
  private readonly wsCtor?: WebSocketCtor;

  constructor(cfg: TransportConfig, wsCtor?: WebSocketCtor) {
    this.cfg = cfg;
    this.wsCtor = wsCtor;
  }

  async create(options: CreateSandboxOptions): Promise<Sandbox> {
    const body: Record<string, unknown> = {
      template: options.template,
      ttl_seconds: options.ttl_seconds ?? 300,
      auto_pause: options.auto_pause ?? false,
      env: options.env ?? {},
      secrets: (options.secrets ?? []).map((s) => ({
        env_var: s.env_var,
        secret_ref: s.secret_ref,
        allowed_hosts: s.allowed_hosts ?? [],
        ...(s.header_name !== undefined ? { header_name: s.header_name } : {}),
      })),
      metadata: options.metadata ?? {},
    };
    if (options.compute && Object.keys(options.compute).length > 0) {
      body.compute = options.compute;
    }
    if (options.egress !== undefined) {
      body.egress = {
        preset: options.egress.preset,
        allow_domains: options.egress.allow_domains ?? [],
      };
    }
    if (options.placement !== undefined) {
      body.placement = options.placement;
    }

    const resp = await requestRaw(this.cfg, "POST", "/v1/sandboxes", { body });
    const data = (await resp.json()) as SandboxData;
    return new Sandbox(this.cfg, data, this.wsCtor);
  }

  async get(sandboxId: string): Promise<Sandbox> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}`,
    );
    const data = (await resp.json()) as SandboxData;
    return new Sandbox(this.cfg, data, this.wsCtor);
  }

  async list(options?: { state?: string }): Promise<Sandbox[]> {
    const resp = await requestRaw(this.cfg, "GET", "/v1/sandboxes", {
      params: options?.state !== undefined ? { state: options.state } : undefined,
    });
    const raw = (await resp.json()) as { sandboxes: SandboxData[] };
    return (raw.sandboxes ?? []).map((s) => new Sandbox(this.cfg, s, this.wsCtor));
  }

  async destroy(sandboxId: string): Promise<void> {
    await requestRaw(
      this.cfg,
      "DELETE",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}`,
    );
  }
}

export class SnapshotsResource {
  private readonly cfg: TransportConfig;

  constructor(cfg: TransportConfig) {
    this.cfg = cfg;
  }

  async create(sandboxId: string, options?: CreateSnapshotOptions): Promise<SandboxSnapshot> {
    const resp = await requestRaw(
      this.cfg,
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/snapshots`,
      { body: buildCreateSnapshotBody(options) },
    );
    return (await resp.json()) as SandboxSnapshot;
  }

  async list(options?: ListSnapshotsOptions): Promise<SandboxSnapshot[]> {
    const params: Record<string, string | number | undefined> = {};
    if (options?.sandboxId !== undefined) {
      params.sandbox_id = options.sandboxId;
    }
    if (options?.name !== undefined) {
      params.name = options.name;
    }
    if (options?.limit !== undefined) {
      params.limit = options.limit;
    }
    const resp = await requestRaw(this.cfg, "GET", "/v1/snapshots", {
      params: Object.keys(params).length > 0 ? params : undefined,
    });
    const raw = (await resp.json()) as { snapshots: SandboxSnapshot[] };
    return raw.snapshots ?? [];
  }

  async delete(idOrName: string): Promise<void> {
    await requestRaw(
      this.cfg,
      "DELETE",
      `/v1/snapshots/${encodeURIComponent(idOrName)}`,
    );
  }
}

export class TemplatesResource {
  private readonly cfg: TransportConfig;

  constructor(cfg: TransportConfig) {
    this.cfg = cfg;
  }

  async list(options?: { visibility?: TemplateVisibility }): Promise<Template[]> {
    const resp = await requestRaw(this.cfg, "GET", "/v1/templates", {
      params: options?.visibility !== undefined ? { visibility: options.visibility } : undefined,
    });
    const raw = (await resp.json()) as { templates: Template[] };
    return raw.templates ?? [];
  }

  async build(options: BuildTemplateOptions): Promise<Template> {
    const resp = await requestRaw(this.cfg, "POST", "/v1/templates/build", {
      body: buildTemplateBody(options),
      timeoutMs: options.timeoutMs,
      signal: options.signal,
    });
    return (await resp.json()) as Template;
  }

  async startBuild(options: BuildTemplateOptions): Promise<TemplateBuild> {
    const resp = await requestRaw(this.cfg, "POST", "/v1/templates/builds", {
      body: buildTemplateBody(options),
      timeoutMs: options.timeoutMs,
      signal: options.signal,
    });
    return (await resp.json()) as TemplateBuild;
  }

  async listBuilds(): Promise<TemplateBuild[]> {
    const resp = await requestRaw(this.cfg, "GET", "/v1/templates/builds");
    const raw = (await resp.json()) as { builds: TemplateBuild[] };
    return raw.builds ?? [];
  }

  async getBuild(buildId: string): Promise<TemplateBuild> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/templates/builds/${encodeURIComponent(buildId)}`,
    );
    return (await resp.json()) as TemplateBuild;
  }

  async *streamBuildLogs(
    buildId: string,
    options?: { signal?: AbortSignal },
  ): AsyncGenerator<BuildLogStreamEvent, void, void> {
    const resp = await requestRaw(
      this.cfg,
      "GET",
      `/v1/templates/builds/${encodeURIComponent(buildId)}/logs`,
      {
        accept: "text/event-stream",
        timeoutMs: null,
        signal: options?.signal,
      },
    );
    if (!resp.body) {
      return;
    }
    yield* parseSseStream(resp.body);
  }

  /**
   * Stream live SSE build logs until the build reaches `ready` or `failed`, then return
   * the authoritative final `TemplateBuild` record.
   *
   * When `throwOnFailure` is `true` (default), throws `BoxFabBuildError` if the build fails.
   */
  async waitForBuild(
    buildId: string,
    options?: WaitForBuildOptions,
  ): Promise<TemplateBuild> {
    const throwOnFailure = options?.throwOnFailure ?? true;
    const pollIntervalMs = Math.max(10, options?.pollIntervalMs ?? 1000);
    const timeoutMs = options?.timeoutMs;
    const deadline = timeoutMs !== undefined && timeoutMs > 0 ? Date.now() + timeoutMs : undefined;

    const controller = new AbortController();
    const onExternalAbort = () => controller.abort(options?.signal?.reason);
    if (options?.signal) {
      if (options.signal.aborted) {
        throw new BoxFabTransportError(
          `Waiting for template build ${buildId} aborted`,
          options.signal.reason,
        );
      }
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
    }
    const timeoutTimer =
      timeoutMs !== undefined && timeoutMs > 0
        ? setTimeout(
            () =>
              controller.abort(
                new Error(`Timed out waiting for template build ${buildId} after ${timeoutMs}ms`),
              ),
            timeoutMs,
          )
        : undefined;

    try {
      for await (const ev of this.streamBuildLogs(buildId, { signal: controller.signal })) {
        if (ev.event === "log") {
          await options?.onLog?.(ev.log);
        } else if (ev.event === "status") {
          await options?.onStatus?.(ev.status);
          if (isTerminalBuildStatus(ev.status.status)) {
            break;
          }
        }
      }

      let build = await this.getBuild(buildId);
      while (!isTerminalBuildStatus(build.status)) {
        if (deadline !== undefined && Date.now() >= deadline) {
          throw new BoxFabTransportError(
            `Timed out waiting for template build ${buildId} after ${timeoutMs}ms`,
          );
        }
        const remaining = deadline !== undefined ? Math.max(0, deadline - Date.now()) : pollIntervalMs;
        const sleepMs = Math.min(pollIntervalMs, remaining);
        if (sleepMs > 0) {
          await sleepWithSignal(sleepMs, controller.signal);
        }
        build = await this.getBuild(buildId);
      }

      if (build.status === "failed" && throwOnFailure) {
        throw new BoxFabBuildError(build);
      }
      return build;
    } catch (err) {
      if (err instanceof Error && err.name.startsWith("BoxFab")) {
        throw err;
      }
      if (controller.signal.aborted) {
        const reason = controller.signal.reason;
        const msg =
          reason instanceof Error
            ? reason.message
            : `Waiting for template build ${buildId} aborted`;
        throw new BoxFabTransportError(msg, reason);
      }
      throw err;
    } finally {
      if (timeoutTimer) clearTimeout(timeoutTimer);
      options?.signal?.removeEventListener("abort", onExternalAbort);
    }
  }

  /**
   * Build a Native template directly from a Dockerfile.
   *
   * Starts an async build via `POST /v1/templates/builds` and, when `wait` is `true`
   * (default), streams live SSE build logs until completion.
   */
  async buildFromDockerfile(options: BuildFromDockerfileOptions): Promise<TemplateBuild> {
    const started = await this.startBuild({
      name: options.name,
      source: { source_type: "dockerfile", dockerfile: options.dockerfile },
      ready_command: options.ready_command,
      wait_for_warm_snapshot: options.wait_for_warm_snapshot,
      visibility: options.visibility,
      default_vcpu: options.default_vcpu,
      default_mem_mib: options.default_mem_mib,
      max_vcpu: options.max_vcpu,
      max_mem_mib: options.max_mem_mib,
    });
    if (options.wait === false) {
      return started;
    }
    return await this.waitForBuild(started.build_id, options);
  }

  /**
   * Build a Native template directly from an OCI image reference (e.g. `python:3.12-slim`).
   *
   * Starts an async build via `POST /v1/templates/builds` and, when `wait` is `true`
   * (default), streams live SSE build logs until completion.
   */
  async buildFromOci(options: BuildFromOciOptions): Promise<TemplateBuild> {
    const started = await this.startBuild({
      name: options.name,
      source: { source_type: "oci_image", oci_image_ref: options.oci_image_ref },
      ready_command: options.ready_command,
      wait_for_warm_snapshot: options.wait_for_warm_snapshot,
      visibility: options.visibility,
      default_vcpu: options.default_vcpu,
      default_mem_mib: options.default_mem_mib,
      max_vcpu: options.max_vcpu,
      max_mem_mib: options.max_mem_mib,
    });
    if (options.wait === false) {
      return started;
    }
    return await this.waitForBuild(started.build_id, options);
  }

  /**
   * Build a Native template from a structured `DeclarativeSpec`.
   *
   * Starts an async build via `POST /v1/templates/builds` and, when `wait` is `true`
   * (default), streams live SSE build logs until completion.
   */
  async buildFromDeclarative(options: BuildFromDeclarativeOptions): Promise<TemplateBuild> {
    const started = await this.startBuild({
      name: options.name,
      source: { source_type: "declarative", declarative: options.declarative },
      ready_command: options.ready_command,
      wait_for_warm_snapshot: options.wait_for_warm_snapshot,
      visibility: options.visibility,
      default_vcpu: options.default_vcpu,
      default_mem_mib: options.default_mem_mib,
      max_vcpu: options.max_vcpu,
      max_mem_mib: options.max_mem_mib,
    });
    if (options.wait === false) {
      return started;
    }
    return await this.waitForBuild(started.build_id, options);
  }

  async delete(templateId: string): Promise<void> {
    await requestRaw(
      this.cfg,
      "DELETE",
      `/v1/templates/${encodeURIComponent(templateId)}`,
    );
  }
}

export class BoxFabClient {
  readonly controlUrl: string | undefined;
  readonly sandboxes: SandboxesResource;
  readonly snapshots: SnapshotsResource;
  readonly templates: TemplatesResource;
  private readonly cfg: TransportConfig;

  constructor(options: BoxFabClientOptions = {}) {
    const endpoint = resolveEndpointConfig({
      rackUrl: options.rackUrl,
      controlUrl: options.controlUrl,
      rackId: options.rackId,
    });
    const apiKey = resolveApiKey(options.apiKey);
    const fetchImpl = options.fetch ?? globalThis.fetch;
    if (!fetchImpl) {
      throw new Error("fetch is not available in this runtime; pass a custom fetch implementation.");
    }

    this.controlUrl = endpoint.controlUrl;
    this.cfg = {
      rackUrl: endpoint.rackUrl,
      controlUrl: endpoint.controlUrl,
      rackId: endpoint.rackId,
      requestedRackId: endpoint.rackId,
      apiKey,
      timeoutMs: options.timeoutMs ?? DEFAULT_TIMEOUT_MS,
      maxRetries: Math.max(0, options.maxRetries ?? DEFAULT_MAX_RETRIES),
      headers: { ...(options.headers ?? {}) },
      fetchImpl,
    };
    this.sandboxes = new SandboxesResource(this.cfg, options.WebSocket);
    this.snapshots = new SnapshotsResource(this.cfg);
    this.templates = new TemplatesResource(this.cfg);
  }

  /** Resolved rack data-plane base URL (empty until first call when using discovery). */
  get rackUrl(): string {
    return this.cfg.rackUrl;
  }

  /** Selected or discovered rack identifier, when configured or resolved via control plane. */
  get rackId(): string | undefined {
    return this.cfg.rackId;
  }

  /** Return the direct rack URL or resolve it once via control-plane `GET /v1/racks`. */
  async resolveRackUrl(): Promise<string> {
    return await ensureRackUrl(this.cfg);
  }

  async healthz(): Promise<{ status: string; [key: string]: unknown }> {
    const resp = await requestRaw(this.cfg, "GET", "/healthz");
    return (await resp.json()) as { status: string; [key: string]: unknown };
  }
}

export { DEFAULT_CONTROL_URL };
