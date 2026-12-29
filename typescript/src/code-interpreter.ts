/** Typed stateful Code Interpreter helper (`:49999`) for Python & JS/TS/Bash sandboxes. */

import { BoxFabTransportError } from "./errors.js";
import {
  type TransportConfig,
  computeExecTimeoutMs,
  requestPortRaw,
} from "./transport.js";
import type {
  CodeContext,
  CodeExecutionResult,
  CodeInterpreterHealth,
  CreateCodeContextOptions,
  ExecutionError,
  ExecutionOutput,
  ExposePortResult,
  RunCodeOptions,
} from "./types.js";

export const CODE_INTERPRETER_PORT = 49999;

function isAggregatedJsonContentType(contentType: string | null): boolean {
  const lower = (contentType ?? "").toLowerCase();
  if (lower.includes("ndjson")) return false;
  return lower.includes("application/json");
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === "object" && !Array.isArray(value));
}

function isAggregatedPayload(value: unknown): value is Record<string, unknown> {
  if (!isRecord(value) || "type" in value) return false;
  return (
    "results" in value ||
    "stdout" in value ||
    "stderr" in value ||
    "error" in value ||
    "execution_count" in value
  );
}

function parseExecutionOutput(raw: unknown): ExecutionOutput {
  if (!isRecord(raw)) {
    throw new BoxFabTransportError("Code Interpreter returned a non-object execution output.");
  }
  const data: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (key === "type" || key === "is_main_result") continue;
    if ((key === "extra" || key === "data") && isRecord(value)) {
      Object.assign(data, value);
    } else {
      data[key] = value;
    }
  }

  return {
    text: raw.text !== undefined && raw.text !== null ? String(raw.text) : null,
    html: raw.html !== undefined && raw.html !== null ? String(raw.html) : null,
    markdown: raw.markdown !== undefined && raw.markdown !== null ? String(raw.markdown) : null,
    png: raw.png !== undefined && raw.png !== null ? String(raw.png) : null,
    jpeg: raw.jpeg !== undefined && raw.jpeg !== null ? String(raw.jpeg) : null,
    svg: raw.svg !== undefined && raw.svg !== null ? String(raw.svg) : null,
    pdf: raw.pdf !== undefined && raw.pdf !== null ? String(raw.pdf) : null,
    latex: raw.latex !== undefined && raw.latex !== null ? String(raw.latex) : null,
    javascript:
      raw.javascript !== undefined && raw.javascript !== null ? String(raw.javascript) : null,
    json: "json" in raw && raw.json !== undefined && raw.json !== null ? raw.json : undefined,
    data,
    is_main_result: Boolean(raw.is_main_result),
  };
}

function parseExecutionError(raw: unknown): ExecutionError {
  if (!isRecord(raw)) {
    return { name: "Error", value: String(raw), traceback: "" };
  }
  return {
    name: typeof raw.name === "string" && raw.name ? raw.name : "Error",
    value: raw.value !== undefined && raw.value !== null ? String(raw.value) : "",
    traceback: raw.traceback !== undefined && raw.traceback !== null ? String(raw.traceback) : "",
  };
}

function resolvePrimaryText(results: ExecutionOutput[]): string | null {
  for (const item of results) {
    if (item.is_main_result && item.text !== null && item.text !== undefined) {
      return item.text;
    }
  }
  for (const item of results) {
    if (item.text !== null && item.text !== undefined) {
      return item.text;
    }
  }
  return null;
}

function normalizeLogChunks(raw: unknown): string[] {
  if (Array.isArray(raw)) {
    return raw.map((item) => String(item)).filter((s) => s.length > 0);
  }
  if (typeof raw === "string" && raw.length > 0) {
    return [raw];
  }
  return [];
}

async function foldAggregatedPayload(
  payload: unknown,
  options?: RunCodeOptions,
): Promise<CodeExecutionResult> {
  if (!isRecord(payload)) {
    throw new BoxFabTransportError("Code Interpreter /execute returned a non-object JSON payload.");
  }

  const stdout = normalizeLogChunks(payload.stdout);
  const stderr = normalizeLogChunks(payload.stderr);
  for (const chunk of stdout) {
    await options?.onStdout?.(chunk);
  }
  for (const chunk of stderr) {
    await options?.onStderr?.(chunk);
  }

  const results: ExecutionOutput[] = [];
  if (Array.isArray(payload.results)) {
    for (const item of payload.results) {
      const output = parseExecutionOutput(item);
      results.push(output);
      await options?.onResult?.(output);
    }
  }

  let error: ExecutionError | null = null;
  if (payload.error !== undefined && payload.error !== null) {
    error = parseExecutionError(payload.error);
    await options?.onError?.(error);
  }

  const executionCount =
    typeof payload.execution_count === "number" ? payload.execution_count : null;

  return {
    logs: { stdout, stderr },
    results,
    error,
    execution_count: executionCount,
    text: resolvePrimaryText(results),
  };
}

class NdjsonLineBuffer {
  private buf = "";

  feed(chunk: string): string[] {
    if (!chunk) return [];
    const data = this.buf + chunk;
    const lines: string[] = [];
    let start = 0;
    while (true) {
      const idx = data.indexOf("\n", start);
      if (idx === -1) {
        this.buf = data.slice(start);
        break;
      }
      const line = data.slice(start, idx).replace(/\r$/, "");
      if (line.trim().length > 0) {
        lines.push(line);
      }
      start = idx + 1;
    }
    return lines;
  }

  flush(): string[] {
    const tail = this.buf.replace(/\r$/, "");
    this.buf = "";
    return tail.trim().length > 0 ? [tail] : [];
  }
}

async function* iterNdjsonLines(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<string, void, void> {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8");
  const buffer = new NdjsonLineBuffer();
  try {
    while (true) {
      let step: Awaited<ReturnType<typeof reader.read>>;
      try {
        step = await reader.read();
      } catch (err) {
        throw new BoxFabTransportError(
          `Code Interpreter NDJSON stream read failed: ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
      if (step.done) break;
      const chunk = decoder.decode(step.value, { stream: true });
      for (const line of buffer.feed(chunk)) {
        yield line;
      }
    }
    const tail = decoder.decode();
    for (const line of buffer.feed(tail)) {
      yield line;
    }
    for (const line of buffer.flush()) {
      yield line;
    }
  } finally {
    reader.releaseLock();
  }
}

/**
 * Typed stateful Code Interpreter helper bound to a sandbox's `:49999` execution server.
 *
 * Automatically exposes and caches port `49999` via `sbx.ports.expose(49999)` on first call.
 * Works with both `code-interpreter-python` (Python + Bash) and `code-interpreter-js`
 * (TypeScript + JavaScript + Bash) templates.
 */
export class SandboxCodeInterpreter {
  private readonly cfg: TransportConfig;
  private readonly exposePort: (port: number) => Promise<ExposePortResult>;
  private cachedUrl?: string;
  private pendingUrl?: Promise<string>;

  constructor(cfg: TransportConfig, exposePort: (port: number) => Promise<ExposePortResult>) {
    this.cfg = cfg;
    this.exposePort = exposePort;
  }

  /** Resolve and cache the exposed public URL for port `49999` (single-flight). */
  async resolveUrl(): Promise<string> {
    if (this.cachedUrl) {
      return this.cachedUrl;
    }
    if (!this.pendingUrl) {
      this.pendingUrl = this.exposePort(CODE_INTERPRETER_PORT)
        .then((exposed) => {
          const clean = exposed.url.replace(/\/+$/, "");
          this.cachedUrl = clean;
          return clean;
        })
        .catch((err) => {
          this.pendingUrl = undefined;
          throw err;
        });
    }
    return await this.pendingUrl;
  }

  /** Check readiness of the sandbox Code Interpreter server (`GET /health`). */
  async health(): Promise<CodeInterpreterHealth> {
    const baseUrl = await this.resolveUrl();
    const resp = await requestPortRaw(this.cfg, "GET", `${baseUrl}/health`);
    return (await resp.json()) as CodeInterpreterHealth;
  }

  /** List active stateful execution contexts (`GET /contexts`). */
  async listContexts(): Promise<CodeContext[]> {
    const baseUrl = await this.resolveUrl();
    const resp = await requestPortRaw(this.cfg, "GET", `${baseUrl}/contexts`);
    return (await resp.json()) as CodeContext[];
  }

  /** Create an isolated stateful execution context (`POST /contexts`). */
  async createContext(options?: CreateCodeContextOptions): Promise<CodeContext> {
    const baseUrl = await this.resolveUrl();
    const body: Record<string, unknown> = {};
    if (options?.language !== undefined) {
      body.language = options.language;
    }
    if (options?.cwd !== undefined) {
      body.cwd = options.cwd;
    }
    const resp = await requestPortRaw(this.cfg, "POST", `${baseUrl}/contexts`, { body });
    return (await resp.json()) as CodeContext;
  }

  /** Reset an existing execution context back to a clean state (`POST /contexts/{id}/restart`). */
  async restartContext(contextId: string): Promise<CodeContext> {
    const baseUrl = await this.resolveUrl();
    const resp = await requestPortRaw(
      this.cfg,
      "POST",
      `${baseUrl}/contexts/${encodeURIComponent(contextId)}/restart`,
    );
    return (await resp.json()) as CodeContext;
  }

  /** Shut down and remove an existing execution context (`DELETE /contexts/{id}`). */
  async destroyContext(contextId: string): Promise<void> {
    const baseUrl = await this.resolveUrl();
    await requestPortRaw(
      this.cfg,
      "DELETE",
      `${baseUrl}/contexts/${encodeURIComponent(contextId)}`,
    );
  }

  /**
   * Execute code in a stateful kernel/shell context (`POST /execute`).
   *
   * Streams NDJSON events by default (invoking `onStdout`/`onStderr`/`onResult`/`onError`
   * incrementally) and also supports aggregated `application/json` responses.
   */
  async runCode(code: string, options?: RunCodeOptions): Promise<CodeExecutionResult> {
    if (options?.timeoutSeconds !== undefined && options.timeoutSeconds <= 0) {
      throw new RangeError("timeoutSeconds must be positive");
    }

    const body: Record<string, unknown> = { code };
    if (options?.language !== undefined) body.language = options.language;
    if (options?.contextId !== undefined) body.context_id = options.contextId;
    if (options?.env && Object.keys(options.env).length > 0) body.env_vars = options.env;
    if (options?.timeoutSeconds !== undefined) body.timeout_secs = options.timeoutSeconds;

    const baseUrl = await this.resolveUrl();
    const url = `${baseUrl}/execute`;
    const timeoutMs = computeExecTimeoutMs(this.cfg.timeoutMs, options?.timeoutSeconds);
    const resp = await requestPortRaw(this.cfg, "POST", url, {
      body,
      accept: "application/x-ndjson",
      timeoutMs,
      signal: options?.signal,
    });

    if (isAggregatedJsonContentType(resp.headers.get("content-type"))) {
      let payload: unknown;
      try {
        payload = await resp.json();
      } catch (err) {
        throw new BoxFabTransportError(
          `POST ${url} returned invalid JSON: ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
      return await foldAggregatedPayload(payload, options);
    }

    if (!resp.body) {
      return {
        logs: { stdout: [], stderr: [] },
        results: [],
        error: null,
        execution_count: null,
        text: null,
      };
    }

    const stdout: string[] = [];
    const stderr: string[] = [];
    const results: ExecutionOutput[] = [];
    let error: ExecutionError | null = null;
    let executionCount: number | null = null;

    for await (const line of iterNdjsonLines(resp.body)) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(line);
      } catch (err) {
        throw new BoxFabTransportError(
          `POST ${url} emitted invalid NDJSON: ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
      if (isAggregatedPayload(parsed)) {
        return await foldAggregatedPayload(parsed, options);
      }
      if (!isRecord(parsed)) continue;

      const evType = parsed.type;
      if (evType === "stdout") {
        const text = parsed.text !== undefined && parsed.text !== null ? String(parsed.text) : "";
        if (text.length > 0) {
          stdout.push(text);
          await options?.onStdout?.(text);
        }
      } else if (evType === "stderr") {
        const text = parsed.text !== undefined && parsed.text !== null ? String(parsed.text) : "";
        if (text.length > 0) {
          stderr.push(text);
          await options?.onStderr?.(text);
        }
      } else if (evType === "result") {
        const output = parseExecutionOutput(parsed);
        results.push(output);
        await options?.onResult?.(output);
      } else if (evType === "error") {
        error = parseExecutionError(parsed);
        await options?.onError?.(error);
      } else if (evType === "number_of_executions") {
        if (typeof parsed.execution_count === "number") {
          executionCount = parsed.execution_count;
        }
      }
    }

    return {
      logs: { stdout, stderr },
      results,
      error,
      execution_count: executionCount,
      text: resolvePrimaryText(results),
    };
  }
}
