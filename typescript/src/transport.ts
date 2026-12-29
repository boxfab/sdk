/** Internal HTTP transport, URL normalization, rack discovery, base64 helpers, idempotent retries, and SSE parser. */

import {
  BoxFabConfigError,
  BoxFabTransportError,
  apiErrorFromResponse,
} from "./errors.js";
import type {
  BuildLogLine,
  BuildLogStreamEvent,
  BuildStatusEvent,
} from "./types.js";

const IDEMPOTENT_METHODS = new Set(["GET", "HEAD", "PUT", "DELETE", "OPTIONS"]);
const RETRYABLE_STATUS_CODES = new Set([429, 502, 503, 504]);

export const DEFAULT_TIMEOUT_MS = 60_000;
export const DEFAULT_MAX_RETRIES = 2;
export const DEFAULT_CONTROL_URL = "https://api.boxfab.io";
export const MAX_RETRY_AFTER_MS = 60_000;
export const EXEC_TIMEOUT_OVERHEAD_MS = 15_000;

function readEnv(name: string): string | undefined {
  const proc = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return proc?.env?.[name];
}

export function normalizeHttpUrl(rawUrl: string, fieldName = "rackUrl"): string {
  const raw = rawUrl.trim();
  if (!raw) {
    throw new BoxFabConfigError(
      `Invalid ${fieldName} ${JSON.stringify(rawUrl)}: expected http(s)://host[:port].`,
    );
  }
  const withScheme = raw.includes("://") ? raw : `https://${raw}`;
  let parsed: URL;
  try {
    parsed = new URL(withScheme);
  } catch {
    throw new BoxFabConfigError(
      `Invalid ${fieldName} ${JSON.stringify(rawUrl)}: expected http(s)://host[:port].`,
    );
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new BoxFabConfigError(
      `Invalid ${fieldName} ${JSON.stringify(rawUrl)}: expected http(s)://host[:port].`,
    );
  }
  const cleanPath = parsed.pathname.replace(/\/+$/, "");
  return `${parsed.protocol}//${parsed.host}${cleanPath}`;
}

export function normalizeRackUrl(rackUrl?: string): string {
  const raw = (rackUrl ?? readEnv("BOXFAB_RACK_URL") ?? "").trim();
  if (!raw) {
    throw new BoxFabConfigError(
      "Missing rackUrl: pass rackUrl or set the BOXFAB_RACK_URL environment variable.",
    );
  }
  return normalizeHttpUrl(raw, "rackUrl");
}

export interface EndpointConfig {
  rackUrl: string;
  controlUrl?: string;
  rackId?: string;
}

export function resolveEndpointConfig(options: {
  rackUrl?: string;
  controlUrl?: string;
  rackId?: string;
}): EndpointConfig {
  const envRackId = readEnv("BOXFAB_RACK_ID")?.trim();
  const cleanRackId =
    (options.rackId !== undefined ? options.rackId.trim() : envRackId) || undefined;

  if (options.rackUrl !== undefined) {
    if (!options.rackUrl.trim()) {
      throw new BoxFabConfigError(
        "Invalid rackUrl: pass a non-empty rackUrl or omit it to use controlUrl discovery.",
      );
    }
    return {
      rackUrl: normalizeHttpUrl(options.rackUrl, "rackUrl"),
      rackId: cleanRackId,
    };
  }

  if (options.controlUrl !== undefined || options.rackId !== undefined) {
    const rawControl =
      options.controlUrl !== undefined
        ? options.controlUrl
        : readEnv("BOXFAB_CONTROL_URL")?.trim() || DEFAULT_CONTROL_URL;
    if (!rawControl.trim()) {
      throw new BoxFabConfigError(
        "Invalid controlUrl: expected http(s)://host[:port] (e.g. https://api.boxfab.io).",
      );
    }
    return {
      rackUrl: "",
      controlUrl: normalizeHttpUrl(rawControl, "controlUrl"),
      rackId: cleanRackId,
    };
  }

  const envRackUrl = readEnv("BOXFAB_RACK_URL")?.trim();
  if (envRackUrl) {
    return {
      rackUrl: normalizeHttpUrl(envRackUrl, "rackUrl"),
      rackId: cleanRackId,
    };
  }

  const envControlUrl = readEnv("BOXFAB_CONTROL_URL")?.trim();
  if (envControlUrl) {
    return {
      rackUrl: "",
      controlUrl: normalizeHttpUrl(envControlUrl, "controlUrl"),
      rackId: cleanRackId,
    };
  }

  return {
    rackUrl: "",
    controlUrl: DEFAULT_CONTROL_URL,
    rackId: cleanRackId,
  };
}

export function buildRackDiscoveryUrl(controlUrl: string): string {
  const base = controlUrl.replace(/\/+$/, "");
  if (base.endsWith("/v1")) {
    return `${base}/racks`;
  }
  return `${base}/v1/racks`;
}

function extractEntryUrl(entry: Record<string, unknown>): string | undefined {
  for (const key of ["rack_url", "endpoint_url", "endpoint_domain"] as const) {
    const val = entry[key];
    if (typeof val === "string" && val.trim().length > 0) {
      return normalizeHttpUrl(val, key);
    }
  }
  return undefined;
}

function extractEntryId(entry: Record<string, unknown>): string | undefined {
  for (const key of ["rack_id", "id"] as const) {
    const val = entry[key];
    if (typeof val === "string" && val.trim().length > 0) {
      return val.trim();
    }
  }
  return undefined;
}

export function selectDiscoveredRackUrl(
  payload: unknown,
  rackId?: string,
): { rackId?: string; rackUrl: string } {
  if (!payload || typeof payload !== "object") {
    throw new BoxFabTransportError("Control plane /v1/racks returned an invalid JSON payload.");
  }
  const rec = payload as Record<string, unknown>;
  const rawRacks = Array.isArray(rec.racks) ? rec.racks : [];
  const entries = rawRacks.filter(
    (item): item is Record<string, unknown> => Boolean(item && typeof item === "object"),
  );

  const requestedId = rackId?.trim() || undefined;
  if (requestedId) {
    for (const entry of entries) {
      if (extractEntryId(entry) === requestedId) {
        const url = extractEntryUrl(entry);
        if (url) {
          return { rackId: requestedId, rackUrl: url };
        }
      }
    }
    const available = entries
      .map((entry) => extractEntryId(entry))
      .filter((id): id is string => Boolean(id));
    const availStr = available.length > 0 ? available.join(", ") : "none";
    throw new BoxFabConfigError(
      `Rack ${JSON.stringify(requestedId)} was not found in leased racks (available: ${availStr}).`,
    );
  }

  for (const topKey of ["default_rack_url", "default_endpoint_url"] as const) {
    const topVal = rec[topKey];
    if (typeof topVal === "string" && topVal.trim().length > 0) {
      const defId =
        typeof rec.default_rack_id === "string" && rec.default_rack_id.trim().length > 0
          ? rec.default_rack_id.trim()
          : undefined;
      return { rackId: defId, rackUrl: normalizeHttpUrl(topVal, topKey) };
    }
  }

  if (typeof rec.default_rack_id === "string" && rec.default_rack_id.trim().length > 0) {
    const defId = rec.default_rack_id.trim();
    for (const entry of entries) {
      if (extractEntryId(entry) === defId) {
        const url = extractEntryUrl(entry);
        if (url) {
          return { rackId: defId, rackUrl: url };
        }
      }
    }
  }

  for (const entry of entries) {
    if (entry.connected === true) {
      const url = extractEntryUrl(entry);
      if (url) {
        return { rackId: extractEntryId(entry), rackUrl: url };
      }
    }
  }

  for (const entry of entries) {
    const url = extractEntryUrl(entry);
    if (url) {
      return { rackId: extractEntryId(entry), rackUrl: url };
    }
  }

  throw new BoxFabConfigError("No leased rack endpoints returned by control plane GET /v1/racks.");
}

export function resolveApiKey(apiKey?: string): string {
  const raw = (apiKey ?? readEnv("BOXFAB_API_KEY") ?? "").trim();
  if (!raw) {
    throw new BoxFabConfigError(
      "Missing apiKey: pass apiKey or set the BOXFAB_API_KEY environment variable.",
    );
  }
  return raw;
}

export function buildWsTerminalUrl(rackUrl: string, sandboxId: string): string {
  const parsed = new URL(rackUrl);
  const wsProto = parsed.protocol === "https:" ? "wss:" : "ws:";
  const cleanPath = parsed.pathname.replace(/\/+$/, "");
  return `${wsProto}//${parsed.host}${cleanPath}/v1/sandboxes/${encodeURIComponent(sandboxId)}/terminal`;
}

interface BufferLikeCtor {
  from(data: Uint8Array): { toString(encoding: "base64"): string };
  from(data: string, encoding: "base64"): Uint8Array;
}

function getBufferCtor(): BufferLikeCtor | undefined {
  const ctor = (globalThis as { Buffer?: BufferLikeCtor }).Buffer;
  return typeof ctor?.from === "function" ? ctor : undefined;
}

export function encodeBase64Chunked(bytes: Uint8Array): string {
  const CHUNK_SIZE = 0x8000;
  const parts: string[] = [];
  for (let i = 0; i < bytes.length; i += CHUNK_SIZE) {
    const chunk = bytes.subarray(i, Math.min(i + CHUNK_SIZE, bytes.length));
    parts.push(String.fromCharCode(...chunk));
  }
  return btoa(parts.join(""));
}

export function encodeBase64(bytes: Uint8Array): string {
  const Buf = getBufferCtor();
  if (Buf) {
    return Buf.from(bytes).toString("base64");
  }
  return encodeBase64Chunked(bytes);
}

export function decodeBase64(b64: string): Uint8Array {
  const Buf = getBufferCtor();
  if (Buf) {
    const buf = Buf.from(b64, "base64");
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  const binary = atob(b64);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i += 1) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

export function encodeUtf8(text: string): Uint8Array {
  return new TextEncoder().encode(text);
}

export function decodeUtf8(bytes: Uint8Array): string {
  return new TextDecoder("utf-8", { fatal: false }).decode(bytes);
}

export function computeExecTimeoutMs(
  clientTimeoutMs: number,
  timeoutSeconds?: number,
): number | undefined {
  if (timeoutSeconds === undefined) {
    return undefined;
  }
  return Math.max(clientTimeoutMs, timeoutSeconds * 1000 + EXEC_TIMEOUT_OVERHEAD_MS);
}

export function parseRetryAfterMs(header: string | null): number | null {
  if (!header) return null;
  const trimmed = header.trim();
  if (!trimmed) return null;
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return Math.min(MAX_RETRY_AFTER_MS, Math.round(seconds * 1000));
    }
  }
  const dateMs = Date.parse(trimmed);
  if (!Number.isNaN(dateMs)) {
    return Math.min(MAX_RETRY_AFTER_MS, Math.max(0, dateMs - Date.now()));
  }
  return null;
}

function computeBackoffMs(attempt: number): number {
  const base = 200 * 2 ** attempt;
  const jitter = Math.random() * 100;
  return Math.min(4000, base + jitter);
}

export function computeRetryDelayMs(attempt: number, retryAfterHeader: string | null): number {
  const retryAfter = parseRetryAfterMs(retryAfterHeader);
  if (retryAfter !== null) {
    return retryAfter;
  }
  return computeBackoffMs(attempt);
}

export function sleepWithSignal(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) {
    if (signal?.aborted) {
      return Promise.reject(new BoxFabTransportError("Operation aborted", signal.reason));
    }
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new BoxFabTransportError("Operation aborted", signal.reason));
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new BoxFabTransportError("Operation aborted", signal?.reason));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

export type FetchLike = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>;

export interface TransportConfig {
  rackUrl: string;
  controlUrl?: string;
  rackId?: string;
  requestedRackId?: string;
  pendingDiscovery?: Promise<string>;
  apiKey: string;
  timeoutMs: number;
  maxRetries: number;
  headers: Record<string, string>;
  fetchImpl: FetchLike;
}

export async function parseErrorResponse(resp: Response): Promise<Error> {
  let rawText = "";
  let body: unknown = undefined;
  try {
    rawText = await resp.text();
    if (rawText.trim().length > 0) {
      body = JSON.parse(rawText);
    }
  } catch {
    body = undefined;
  }
  return apiErrorFromResponse(resp.status, body, rawText);
}

async function fetchWithRetries(
  cfg: TransportConfig,
  method: string,
  targetUrl: URL,
  logPath: string,
  options?: {
    body?: unknown;
    accept?: string;
    timeoutMs?: number | null;
    signal?: AbortSignal;
    includeAuth?: boolean;
  },
): Promise<Response> {
  const upper = method.toUpperCase();
  const canRetry = IDEMPOTENT_METHODS.has(upper);
  const attempts = canRetry ? cfg.maxRetries + 1 : 1;
  const includeAuth = options?.includeAuth ?? true;

  const headers: Record<string, string> = includeAuth
    ? {
        Authorization: `Bearer ${cfg.apiKey}`,
        Accept: options?.accept ?? "application/json",
        ...cfg.headers,
      }
    : {
        Accept: options?.accept ?? "application/json",
      };

  let bodyStr: string | undefined;
  if (options?.body !== undefined) {
    headers["Content-Type"] = "application/json";
    bodyStr = JSON.stringify(options.body);
  }

  let lastErr: unknown;
  for (let attempt = 0; attempt < attempts; attempt += 1) {
    const controller = new AbortController();
    const effectiveTimeout = options?.timeoutMs === undefined ? cfg.timeoutMs : options.timeoutMs;
    const timer =
      effectiveTimeout !== null && effectiveTimeout > 0
        ? setTimeout(() => controller.abort(new Error("request timeout")), effectiveTimeout)
        : undefined;

    const onExternalAbort = () => controller.abort(options?.signal?.reason);
    if (options?.signal) {
      if (options.signal.aborted) {
        if (timer) clearTimeout(timer);
        throw new BoxFabTransportError(`${upper} ${logPath} aborted`, options.signal.reason);
      }
      options.signal.addEventListener("abort", onExternalAbort, { once: true });
    }

    try {
      const resp = await cfg.fetchImpl(targetUrl.toString(), {
        method: upper,
        headers,
        body: bodyStr,
        signal: controller.signal,
      });

      if (timer) clearTimeout(timer);
      options?.signal?.removeEventListener("abort", onExternalAbort);

      if (RETRYABLE_STATUS_CODES.has(resp.status) && attempt + 1 < attempts) {
        const delayMs = computeRetryDelayMs(attempt, resp.headers.get("retry-after"));
        try {
          await resp.body?.cancel();
        } catch {
          // ignore stream cancel errors on retryable responses
        }
        await sleepWithSignal(delayMs, options?.signal);
        continue;
      }

      if (!resp.ok) {
        throw await parseErrorResponse(resp);
      }
      return resp;
    } catch (err) {
      if (timer) clearTimeout(timer);
      options?.signal?.removeEventListener("abort", onExternalAbort);

      if (err instanceof Error && err.name.startsWith("BoxFab")) {
        throw err;
      }
      lastErr = err;
      if (attempt + 1 < attempts && !options?.signal?.aborted) {
        await sleepWithSignal(computeBackoffMs(attempt), options?.signal);
        continue;
      }
      throw new BoxFabTransportError(
        `${upper} ${logPath} failed: ${err instanceof Error ? err.message : String(err)}`,
        err,
      );
    }
  }

  throw new BoxFabTransportError(`${upper} ${logPath} failed`, lastErr);
}

export async function ensureRackUrl(cfg: TransportConfig): Promise<string> {
  if (cfg.rackUrl) {
    return cfg.rackUrl;
  }
  if (!cfg.controlUrl) {
    throw new BoxFabConfigError(
      "Missing rackUrl and controlUrl: cannot resolve target rack endpoint.",
    );
  }
  if (!cfg.pendingDiscovery) {
    const discoveryUrl = buildRackDiscoveryUrl(cfg.controlUrl);
    cfg.pendingDiscovery = (async () => {
      const resp = await fetchWithRetries(cfg, "GET", new URL(discoveryUrl), discoveryUrl);
      let payload: unknown;
      try {
        payload = await resp.json();
      } catch (err) {
        throw new BoxFabTransportError(
          `GET ${discoveryUrl} returned invalid JSON: ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
      const selected = selectDiscoveredRackUrl(payload, cfg.requestedRackId);
      cfg.rackUrl = selected.rackUrl;
      if (selected.rackId !== undefined) {
        cfg.rackId = selected.rackId;
      }
      return selected.rackUrl;
    })().catch((err) => {
      cfg.pendingDiscovery = undefined;
      throw err;
    });
  }
  return await cfg.pendingDiscovery;
}

export async function requestPortRaw(
  cfg: TransportConfig,
  method: string,
  targetUrl: string,
  options?: {
    body?: unknown;
    accept?: string;
    timeoutMs?: number | null;
    signal?: AbortSignal;
  },
): Promise<Response> {
  const url = new URL(targetUrl);
  return await fetchWithRetries(cfg, method, url, targetUrl, {
    ...options,
    includeAuth: false,
  });
}

export async function requestRaw(
  cfg: TransportConfig,
  method: string,
  path: string,
  options?: {
    params?: Record<string, string | number | undefined>;
    body?: unknown;
    accept?: string;
    timeoutMs?: number | null;
    signal?: AbortSignal;
  },
): Promise<Response> {
  const baseRackUrl = await ensureRackUrl(cfg);
  const url = new URL(`${baseRackUrl}${path}`);
  if (options?.params) {
    for (const [key, value] of Object.entries(options.params)) {
      if (value !== undefined) {
        url.searchParams.set(key, String(value));
      }
    }
  }
  return await fetchWithRetries(cfg, method, url, path, options);
}

// ---------------------------------------------------------------------------
// WHATWG Server-Sent Events (SSE) Parsing
// ---------------------------------------------------------------------------

export interface RawSseEvent {
  event: string;
  data: string;
  id?: string;
}

function stripSingleSseSpace(value: string): string {
  return value.startsWith(" ") ? value.slice(1) : value;
}

class SseLineBuffer {
  private buf = "";
  private pendingCr = false;

  feed(chunk: string): string[] {
    if (!chunk) return [];
    let text = chunk;
    if (this.pendingCr) {
      this.pendingCr = false;
      if (text.startsWith("\n")) {
        text = text.slice(1);
        if (!text) return [];
      }
    }

    const lines: string[] = [];
    const data = this.buf + text;
    this.buf = "";
    let pos = 0;
    const len = data.length;

    while (pos < len) {
      const nl = data.indexOf("\n", pos);
      const cr = data.indexOf("\r", pos);
      if (nl === -1 && cr === -1) {
        this.buf = data.slice(pos);
        break;
      }
      if (cr !== -1 && (nl === -1 || cr < nl)) {
        lines.push(data.slice(pos, cr));
        if (cr + 1 < len) {
          pos = data[cr + 1] === "\n" ? cr + 2 : cr + 1;
        } else {
          this.pendingCr = true;
          pos = cr + 1;
        }
      } else {
        lines.push(data.slice(pos, nl));
        pos = nl + 1;
      }
    }

    return lines;
  }

  flush(): string[] {
    this.pendingCr = false;
    if (this.buf.length > 0) {
      const line = this.buf;
      this.buf = "";
      return [line];
    }
    return [];
  }
}

class SseEventParser {
  private eventName = "message";
  private dataLines: string[] = [];
  private lastEventId: string | undefined = undefined;

  feedLine(line: string): RawSseEvent | null {
    if (line === "") {
      return this.dispatch();
    }
    if (line.startsWith(":")) {
      return null;
    }
    const colonIdx = line.indexOf(":");
    let field: string;
    let value: string;
    if (colonIdx === -1) {
      field = line;
      value = "";
    } else {
      field = line.slice(0, colonIdx);
      value = stripSingleSseSpace(line.slice(colonIdx + 1));
    }

    if (field === "event") {
      this.eventName = value;
    } else if (field === "data") {
      this.dataLines.push(value);
    } else if (field === "id" && !value.includes("\0")) {
      this.lastEventId = value;
    }
    return null;
  }

  flush(): RawSseEvent | null {
    return this.dispatch();
  }

  private dispatch(): RawSseEvent | null {
    if (this.dataLines.length === 0) {
      this.eventName = "message";
      return null;
    }
    const ev: RawSseEvent = {
      event: this.eventName,
      data: this.dataLines.join("\n"),
      ...(this.lastEventId !== undefined ? { id: this.lastEventId } : {}),
    };
    this.eventName = "message";
    this.dataLines = [];
    return ev;
  }
}

export async function* parseRawSseStream(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<RawSseEvent, void, void> {
  const reader = body.getReader();
  const decoder = new TextDecoder("utf-8");
  const lineBuffer = new SseLineBuffer();
  const parser = new SseEventParser();

  try {
    while (true) {
      let readResult: Awaited<ReturnType<typeof reader.read>>;
      try {
        readResult = await reader.read();
      } catch (err) {
        throw new BoxFabTransportError(
          `SSE stream read failed: ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
      if (readResult.done) break;
      const chunk = decoder.decode(readResult.value, { stream: true });
      for (const line of lineBuffer.feed(chunk)) {
        const ev = parser.feedLine(line);
        if (ev) yield ev;
      }
    }

    const tail = decoder.decode();
    for (const line of lineBuffer.feed(tail)) {
      const ev = parser.feedLine(line);
      if (ev) yield ev;
    }
    for (const line of lineBuffer.flush()) {
      const ev = parser.feedLine(line);
      if (ev) yield ev;
    }
    const trailing = parser.flush();
    if (trailing) yield trailing;
  } finally {
    reader.releaseLock();
  }
}

function decodeBuildSseEvent(raw: RawSseEvent): BuildLogStreamEvent | null {
  if (!raw.data.trim()) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw.data) as unknown;
  } catch (err) {
    throw new BoxFabTransportError(
      `Invalid SSE JSON payload: ${err instanceof Error ? err.message : String(err)}`,
      err,
    );
  }
  if (raw.event === "log") {
    return { event: "log", log: parsed as BuildLogLine };
  }
  if (raw.event === "status") {
    return { event: "status", status: parsed as BuildStatusEvent };
  }
  return null;
}

export async function* parseSseStream(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<BuildLogStreamEvent, void, void> {
  for await (const raw of parseRawSseStream(body)) {
    const ev = decodeBuildSseEvent(raw);
    if (ev) yield ev;
  }
}
