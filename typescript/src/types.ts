/** Wire types for the BoxFab Native API (`boxfab.v1`). */

/**
 * Per-sandbox outbound egress preset ladder:
 * - `"deny"`: no public internet egress (allowlisted domains only)
 * - `"packages"`: 22 default curated software package registries (operator-editable in Console)
 * - `"ai_apis"`: 22 default curated package registries + 5 default curated AI/LLM API endpoints on
 *   HTTPS :443 (`api.openai.com`, `api.anthropic.com`, `generativelanguage.googleapis.com`,
 *   `aiplatform.googleapis.com`, `api.mistral.ai`; operator-editable in Console)
 * - `"web"`: general DNS (:53), HTTP (:80), and HTTPS (:443)
 * - `"open"`: all public ports except unconditionally blocked SMTP (per-tenant operator opt-in only)
 */
export type EgressPreset = "deny" | "packages" | "ai_apis" | "web" | "open";
export type PlacementClass = "shared" | "dedicated";
export type TemplateVisibility = "private" | "platform";
export type TemplateBuildStatus = "queued" | "building" | "ready" | "failed";
export type SandboxLogSource = "lifecycle" | "exec" | "serial";
export type SandboxLogLevel = "info" | "warn" | "error";

export interface ComputeSpec {
  vcpu_milli: number;
  max_vcpus: number;
  mem_mib: number;
  max_mem_mib: number;
  disk_mib: number;
}

export type PartialComputeSpec = Partial<ComputeSpec>;

export interface EgressConfig {
  preset: EgressPreset;
  allow_domains?: string[];
}

export interface SecretBinding {
  env_var: string;
  secret_ref: string;
  allowed_hosts?: string[];
  header_name?: string;
}

export interface CreateSandboxOptions {
  template: string;
  compute?: PartialComputeSpec;
  ttl_seconds?: number;
  auto_pause?: boolean;
  egress?: EgressConfig;
  env?: Record<string, string>;
  secrets?: SecretBinding[];
  placement?: PlacementClass;
  metadata?: Record<string, string>;
}

export interface SandboxData {
  sandbox_id: string;
  template: string;
  state: string;
  host_id: string;
  requested_compute: ComputeSpec;
  actual_plugged_mem_mib: number;
  placement: string;
  created_at_unix: number;
  expires_at_unix: number;
  base_url: string;
  metadata: Record<string, string>;
  egress?: EgressConfig | null;
}

export interface ScaleSandboxOptions {
  target_vcpu_milli?: number;
  target_mem_mib?: number;
  sync_guest_cpus?: boolean;
}

export interface Checkpoint {
  checkpoint_id: string;
  sandbox_id: string;
  label: string;
  mem_bytes: number;
  disk_bytes: number;
  created_at_unix: number;
}

export interface CreateSnapshotOptions {
  /** Optional human-friendly alias (unique per tenant; rebinds if already assigned). */
  name?: string;
  /** Capture live RAM + vCPU state (`true`, default) or disk-only (`false`). */
  memory?: boolean;
}

export interface ListSnapshotsOptions {
  sandboxId?: string;
  name?: string;
  limit?: number;
}

/** Persistent reusable sandbox snapshot returned by `/v1/sandboxes/{id}/snapshots` and `/v1/snapshots`. */
export interface SandboxSnapshot {
  snapshot_id: string;
  tenant_id: string;
  source_sandbox_id: string;
  base_template: string;
  name?: string | null;
  memory_captured: boolean;
  compute: ComputeSpec;
  actual_plugged_mem_mib: number;
  host_id: string;
  mem_bytes: number;
  disk_bytes: number;
  created_at_unix: number;
}

export interface ResumeSandboxOptions {
  ttl_seconds?: number;
  compute_override?: ComputeSpec;
}

export interface ForkSandboxOptions {
  count?: number;
  ttl_seconds?: number;
  branch_env_overrides?: Array<Record<string, string>>;
}

export interface ExecOptions {
  cwd?: string;
  env?: Record<string, string>;
  timeout_seconds?: number;
  user?: string;
}

export interface ExecResult {
  exit_code: number;
  stdout: string;
  stderr: string;
  duration_ms: number;
  truncated: boolean;
}

export interface ReadFileWireResponse {
  path: string;
  content: string;
  encoding: string;
  truncated: boolean;
}

export interface ReadFileResult extends ReadFileWireResponse {
  bytes(): Uint8Array;
  text(): string;
}

export interface WriteFileOptions {
  mode?: number;
}

export interface WriteFileResult {
  path: string;
  bytes_written: number;
}

export interface FileListEntry {
  name: string;
  is_dir: boolean;
  size_bytes: number;
  mtime_unix: number;
}

export interface ListFilesResult {
  path: string;
  entries: FileListEntry[];
}

export interface ExposePortResult {
  sandbox_id: string;
  port: number;
  url: string;
}

export interface TelemetrySample {
  timestamp_unix: number;
  cpu_pct: number;
  mem_current_mib: number;
  mem_plugged_mib: number;
  disk_used_mib: number;
}

export interface SandboxTelemetry {
  sandbox_id: string;
  state: string;
  observed_at_unix: number;
  cpu_pct: number;
  cpu_usage_usec: number;
  vcpu_quota_milli: number;
  mem_current_mib: number;
  mem_plugged_mib: number;
  mem_max_mib: number;
  disk_used_mib: number;
  disk_max_mib: number;
  metrics_fifo_available: boolean;
  samples: TelemetrySample[];
}

export interface SandboxLogEntry {
  timestamp_unix: number;
  source: SandboxLogSource | string;
  level: SandboxLogLevel | string;
  message: string;
}

export interface SandboxLogs {
  sandbox_id: string;
  entries: SandboxLogEntry[];
}

export interface DeclarativeSpec {
  base_image: string;
  apt_packages?: string[];
  pip_packages?: string[];
  npm_packages?: string[];
  run_commands?: string[];
}

export type TemplateSource =
  | { source_type: "oci_image"; oci_image_ref: string }
  | { source_type: "dockerfile"; dockerfile: string }
  | { source_type: "declarative"; declarative: DeclarativeSpec };

export interface BuildTemplateOptions {
  name: string;
  source: TemplateSource;
  ready_command?: string;
  wait_for_warm_snapshot?: boolean;
  visibility?: TemplateVisibility;
  default_vcpu?: number;
  default_mem_mib?: number;
  max_vcpu?: number;
  max_mem_mib?: number;
  /** Optional per-request HTTP timeout override in milliseconds (e.g. for synchronous `templates.build`). */
  timeoutMs?: number | null;
  signal?: AbortSignal;
}

export interface Template {
  template_id: string;
  name: string;
  digest: string;
  erofs_layer_digests: string[];
  total_erofs_bytes: number;
  has_warm_snapshot: boolean;
  created_at_unix: number;
  visibility: TemplateVisibility | string;
  slug?: string;
  version_digest?: string;
  channel?: string;
  total_size_bytes?: number;
  cpu_profile?: string;
  prewarm_status?: string;
  default_vcpu?: number;
  default_mem_mib?: number;
  max_vcpu?: number;
  max_mem_mib?: number;
}

export interface BuildLogLine {
  timestamp_unix: number;
  stage: string;
  line: string;
}

export interface BuildStatusEvent {
  status: TemplateBuildStatus | string;
  template_id: string | null;
  duration_ms: number;
  error: string | null;
}

export interface TemplateBuild {
  build_id: string;
  template_name: string;
  template_id: string | null;
  visibility: TemplateVisibility | string;
  status: TemplateBuildStatus | string;
  started_at_unix: number;
  finished_at_unix: number | null;
  duration_ms: number;
  error: string | null;
  logs: BuildLogLine[];
  compat_source?: string | null;
}

export type BuildLogStreamEvent =
  | { event: "log"; log: BuildLogLine }
  | { event: "status"; status: BuildStatusEvent };

export interface WaitForBuildOptions {
  onLog?: (line: BuildLogLine) => void | Promise<void>;
  onStatus?: (status: BuildStatusEvent) => void | Promise<void>;
  /** When `true` (default), throws `BoxFabBuildError` if the build terminates in `failed`. */
  throwOnFailure?: boolean;
  /** Fallback poll interval (ms) if the SSE stream ends before reaching a terminal status. */
  pollIntervalMs?: number;
  /** Optional overall timeout in milliseconds for streaming and polling. */
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface BuildFromDockerfileOptions extends WaitForBuildOptions {
  name: string;
  dockerfile: string;
  ready_command?: string;
  wait_for_warm_snapshot?: boolean;
  visibility?: TemplateVisibility;
  default_vcpu?: number;
  default_mem_mib?: number;
  max_vcpu?: number;
  max_mem_mib?: number;
  /** When `true` (default), streams live SSE build logs and waits until completion. */
  wait?: boolean;
}

export interface BuildFromOciOptions extends WaitForBuildOptions {
  name: string;
  oci_image_ref: string;
  ready_command?: string;
  wait_for_warm_snapshot?: boolean;
  visibility?: TemplateVisibility;
  default_vcpu?: number;
  default_mem_mib?: number;
  max_vcpu?: number;
  max_mem_mib?: number;
  /** When `true` (default), streams live SSE build logs and waits until completion. */
  wait?: boolean;
}

export interface BuildFromDeclarativeOptions extends WaitForBuildOptions {
  name: string;
  declarative: DeclarativeSpec;
  ready_command?: string;
  wait_for_warm_snapshot?: boolean;
  visibility?: TemplateVisibility;
  default_vcpu?: number;
  default_mem_mib?: number;
  max_vcpu?: number;
  max_mem_mib?: number;
  /** When `true` (default), streams live SSE build logs and waits until completion. */
  wait?: boolean;
}

export interface TerminalOptions {
  cols?: number;
  rows?: number;
  cmd?: string[];
  cwd?: string;
  env?: Record<string, string>;
  /** Handshake timeout in milliseconds for WebSocket open + `ready` frame (default: `15_000`). */
  openTimeoutMs?: number;
  /** Optional AbortSignal to cancel connection setup or close an active session. */
  signal?: AbortSignal;
}

export type TerminalEvent =
  | { type: "output"; data: Uint8Array; text: string }
  | { type: "exit"; exit_code: number }
  | { type: "error"; message: string };

export interface CodeContext {
  id: string;
  language: string;
  cwd: string;
}

export interface CodeInterpreterHealth {
  status: string;
  default_context_ready: boolean;
  contexts: number;
  languages: string[];
  runtime?: string | null;
}

export interface CreateCodeContextOptions {
  language?: string;
  cwd?: string;
}

export interface ExecutionError {
  name: string;
  value: string;
  traceback: string;
}

export interface ExecutionLogs {
  stdout: string[];
  stderr: string[];
}

export interface ExecutionOutput {
  text?: string | null;
  html?: string | null;
  markdown?: string | null;
  png?: string | null;
  jpeg?: string | null;
  svg?: string | null;
  pdf?: string | null;
  latex?: string | null;
  javascript?: string | null;
  json?: unknown;
  data: Record<string, unknown>;
  is_main_result: boolean;
}

export interface CodeExecutionResult {
  logs: ExecutionLogs;
  results: ExecutionOutput[];
  error: ExecutionError | null;
  execution_count: number | null;
  /** Text representation of the primary result, or the first text output if present. */
  text: string | null;
}

export interface RunCodeOptions {
  language?: string;
  contextId?: string;
  env?: Record<string, string>;
  timeoutSeconds?: number;
  onStdout?: (text: string) => void | Promise<void>;
  onStderr?: (text: string) => void | Promise<void>;
  onResult?: (output: ExecutionOutput) => void | Promise<void>;
  onError?: (error: ExecutionError) => void | Promise<void>;
  signal?: AbortSignal;
}
