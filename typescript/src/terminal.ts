/** Interactive WebSocket PTY client for `WS /v1/sandboxes/{id}/terminal`. */

import { BoxFabTerminalError, BoxFabTransportError } from "./errors.js";
import {
  buildWsTerminalUrl,
  decodeBase64,
  decodeUtf8,
  encodeBase64,
  encodeUtf8,
} from "./transport.js";
import type { TerminalEvent, TerminalOptions } from "./types.js";

export const DEFAULT_TERMINAL_OPEN_TIMEOUT_MS = 15_000;

export type WebSocketCtor = new (url: string) => WebSocket;

export class TerminalSession implements AsyncIterable<TerminalEvent> {
  readonly sandboxId: string;
  readonly cols: number;
  readonly rows: number;
  private readonly ws: WebSocket;
  private readonly queue: Array<TerminalEvent | null> = [];
  private readonly waiters: Array<(item: TerminalEvent | null) => void> = [];
  private readonly signal?: AbortSignal;
  private onSignalAbort?: () => void;
  private closed = false;

  private constructor(
    ws: WebSocket,
    sandboxId: string,
    cols: number,
    rows: number,
    signal?: AbortSignal,
  ) {
    this.ws = ws;
    this.sandboxId = sandboxId;
    this.cols = cols;
    this.rows = rows;
    this.signal = signal;
    if (signal) {
      this.onSignalAbort = () => {
        this.close();
      };
      if (signal.aborted) {
        this.close();
      } else {
        signal.addEventListener("abort", this.onSignalAbort, { once: true });
      }
    }
  }

  static async connect(params: {
    rackUrl: string;
    apiKey: string;
    sandboxId: string;
    options?: TerminalOptions;
    WebSocketImpl?: WebSocketCtor;
  }): Promise<TerminalSession> {
    const WsCtor = params.WebSocketImpl ?? globalThis.WebSocket;
    if (!WsCtor) {
      throw new BoxFabTransportError("WebSocket is not available in this JavaScript runtime.");
    }

    const signal = params.options?.signal;
    if (signal?.aborted) {
      throw new BoxFabTransportError("terminal WebSocket connect aborted", signal.reason);
    }

    const openTimeoutMs = params.options?.openTimeoutMs ?? DEFAULT_TERMINAL_OPEN_TIMEOUT_MS;
    const cols = Math.max(1, params.options?.cols ?? 80);
    const rows = Math.max(1, params.options?.rows ?? 24);
    const url = buildWsTerminalUrl(params.rackUrl, params.sandboxId);
    const ws = new WsCtor(url);

    return await new Promise<TerminalSession>((resolve, reject) => {
      let settled = false;
      let session: TerminalSession | null = null;

      const clearHandshakeGuards = () => {
        if (openTimer !== undefined) {
          clearTimeout(openTimer);
          openTimer = undefined;
        }
        if (signal && onHandshakeAbort) {
          signal.removeEventListener("abort", onHandshakeAbort);
        }
      };

      const fail = (err: Error) => {
        if (!settled) {
          settled = true;
          clearHandshakeGuards();
          try {
            ws.close();
          } catch {
            // ignore close error
          }
          reject(err);
        } else if (session) {
          session.pushEvent(null);
        }
      };

      const onHandshakeAbort = () => {
        fail(new BoxFabTransportError("terminal WebSocket connect aborted", signal?.reason));
      };
      if (signal) {
        signal.addEventListener("abort", onHandshakeAbort, { once: true });
      }

      let openTimer: ReturnType<typeof setTimeout> | undefined =
        Number.isFinite(openTimeoutMs) && openTimeoutMs > 0
          ? setTimeout(() => {
              fail(
                new BoxFabTransportError(
                  `terminal WebSocket handshake timed out after ${openTimeoutMs}ms`,
                ),
              );
            }, openTimeoutMs)
          : undefined;

      ws.addEventListener("open", () => {
        if (settled) return;
        const authFrame: Record<string, unknown> = {
          type: "auth",
          token: params.apiKey,
          cols,
          rows,
          cmd: params.options?.cmd ?? [],
          env: params.options?.env ?? {},
        };
        if (params.options?.cwd !== undefined) {
          authFrame.cwd = params.options.cwd;
        }
        try {
          ws.send(JSON.stringify(authFrame));
        } catch (err) {
          fail(
            new BoxFabTransportError(
              `failed to send terminal auth frame: ${err instanceof Error ? err.message : String(err)}`,
              err,
            ),
          );
        }
      });

      ws.addEventListener("message", (ev: MessageEvent) => {
        if (typeof ev.data !== "string") {
          fail(new BoxFabTerminalError("received non-text WebSocket frame from terminal server"));
          return;
        }
        let parsed: Record<string, unknown>;
        try {
          parsed = JSON.parse(ev.data) as Record<string, unknown>;
        } catch (err) {
          fail(new BoxFabTerminalError(`invalid terminal JSON frame: ${String(err)}`));
          return;
        }

        const frameType = parsed.type;
        if (!settled) {
          if (frameType === "ready") {
            settled = true;
            clearHandshakeGuards();
            const readyCols = typeof parsed.cols === "number" ? parsed.cols : cols;
            const readyRows = typeof parsed.rows === "number" ? parsed.rows : rows;
            session = new TerminalSession(ws, params.sandboxId, readyCols, readyRows, signal);
            resolve(session);
            return;
          }
          if (frameType === "error") {
            fail(
              new BoxFabTerminalError(
                typeof parsed.message === "string" ? parsed.message : "terminal auth failed",
              ),
            );
            return;
          }
          fail(new BoxFabTerminalError(`unexpected initial terminal frame: ${ev.data}`));
          return;
        }

        if (!session) return;
        if (frameType === "output") {
          const data = decodeBase64(typeof parsed.data_b64 === "string" ? parsed.data_b64 : "");
          session.pushEvent({ type: "output", data, text: decodeUtf8(data) });
        } else if (frameType === "exit") {
          const exitCode = typeof parsed.exit_code === "number" ? parsed.exit_code : 0;
          session.pushEvent({ type: "exit", exit_code: exitCode });
          session.pushEvent(null);
        } else if (frameType === "error") {
          const msg = typeof parsed.message === "string" ? parsed.message : "terminal error";
          session.pushEvent({ type: "error", message: msg });
          session.pushEvent(null);
        }
      });

      ws.addEventListener("error", () => {
        fail(new BoxFabTransportError("terminal WebSocket error"));
      });

      ws.addEventListener("close", () => {
        if (!settled) {
          fail(new BoxFabTerminalError("terminal WebSocket closed before ready handshake"));
        } else if (session) {
          session.pushEvent(null);
        }
      });
    });
  }

  private pushEvent(item: TerminalEvent | null): void {
    if (item === null) {
      this.closed = true;
      if (this.signal && this.onSignalAbort) {
        this.signal.removeEventListener("abort", this.onSignalAbort);
        this.onSignalAbort = undefined;
      }
      while (this.waiters.length > 0) {
        const resolve = this.waiters.shift()!;
        resolve(null);
      }
      return;
    }
    if (this.closed) {
      return;
    }
    if (this.waiters.length > 0) {
      const resolve = this.waiters.shift()!;
      resolve(item);
      return;
    }
    this.queue.push(item);
  }

  sendInput(data: string | Uint8Array): void {
    const bytes = typeof data === "string" ? encodeUtf8(data) : data;
    this.ws.send(JSON.stringify({ type: "input", data_b64: encodeBase64(bytes) }));
  }

  resize(cols: number, rows: number): void {
    this.ws.send(
      JSON.stringify({
        type: "resize",
        cols: Math.max(1, cols),
        rows: Math.max(1, rows),
      }),
    );
  }

  async nextEvent(): Promise<TerminalEvent | null> {
    if (this.queue.length > 0) {
      return this.queue.shift()!;
    }
    if (this.closed) {
      return null;
    }
    return await new Promise<TerminalEvent | null>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<TerminalEvent, void, void> {
    while (true) {
      const ev = await this.nextEvent();
      if (ev === null) return;
      yield ev;
      if (ev.type === "exit" || ev.type === "error") return;
    }
  }

  close(): void {
    if (this.signal && this.onSignalAbort) {
      this.signal.removeEventListener("abort", this.onSignalAbort);
      this.onSignalAbort = undefined;
    }
    if (!this.closed) {
      this.closed = true;
      try {
        this.ws.close();
      } catch {
        // ignore
      }
      this.pushEvent(null);
    }
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.close();
  }
}
