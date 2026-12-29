import { describe, expect, test } from "bun:test";
import {
  BoxFabClient,
  BoxFabTerminalError,
  BoxFabTransportError,
  DEFAULT_TERMINAL_OPEN_TIMEOUT_MS,
  Sandbox,
} from "../src/index.js";

describe("TerminalSession WebSocket PTY", () => {
  test("authenticates via first frame, sends input/resize, streams output and exit", async () => {
    const server = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("not ws", { status: 400 });
      },
      websocket: {
        message(ws, raw) {
          const frame = JSON.parse(String(raw)) as Record<string, unknown>;
          if (frame.type === "auth") {
            expect(frame.token).toBe("fab_live_ws");
            expect(frame.cols).toBe(100);
            expect(frame.rows).toBe(30);
            ws.send(
              JSON.stringify({ type: "ready", sandbox_id: "sb-ws1", cols: 100, rows: 30 }),
            );
            ws.send(JSON.stringify({ type: "output", data_b64: btoa("$ ") }));
          } else if (frame.type === "resize") {
            ws.send(
              JSON.stringify({
                type: "output",
                data_b64: btoa(`size:${frame.cols}x${frame.rows}\n`),
              }),
            );
          } else if (frame.type === "input") {
            const decoded = atob(String(frame.data_b64));
            ws.send(JSON.stringify({ type: "output", data_b64: frame.data_b64 }));
            if (decoded.includes("exit")) {
              ws.send(JSON.stringify({ type: "exit", exit_code: 0 }));
              ws.close();
            }
          }
        },
      },
    });

    try {
      const client = new BoxFabClient({
        rackUrl: `http://127.0.0.1:${server.port}`,
        apiKey: "fab_live_ws",
        fetch: async () =>
          new Response(
            JSON.stringify({
              sandbox_id: "sb-ws1",
              template: "base",
              state: "running",
              host_id: "worker-01",
              requested_compute: {
                vcpu_milli: 2000,
                max_vcpus: 4,
                mem_mib: 512,
                max_mem_mib: 4096,
                disk_mib: 10240,
              },
              actual_plugged_mem_mib: 512,
              placement: "shared",
              created_at_unix: 1,
              expires_at_unix: 301,
              base_url: `http://127.0.0.1:${server.port}`,
              metadata: {},
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          ),
      });

      const sbx: Sandbox = await client.sandboxes.get("sb-ws1");
      const term = await sbx.terminal({ cols: 100, rows: 30, cmd: ["/bin/bash"] });
      expect(term.cols).toBe(100);
      expect(term.rows).toBe(30);

      const prompt = await term.nextEvent();
      expect(prompt?.type).toBe("output");
      if (prompt?.type === "output") expect(prompt.text).toBe("$ ");

      term.resize(120, 40);
      const resized = await term.nextEvent();
      expect(resized?.type).toBe("output");
      if (resized?.type === "output") expect(resized.text).toBe("size:120x40\n");

      term.sendInput("exit\n");
      const rest = [];
      for await (const ev of term) {
        rest.push(ev);
      }
      expect(rest[0]?.type).toBe("output");
      expect(rest[1]).toEqual({ type: "exit", exit_code: 0 });
      term.close();
    } finally {
      server.stop(true);
    }
  });

  test("rejects with BoxFabTerminalError when server sends error before ready", async () => {
    const server = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("not ws", { status: 400 });
      },
      websocket: {
        message(ws) {
          ws.send(JSON.stringify({ type: "error", message: "invalid api key" }));
          ws.close();
        },
      },
    });

    try {
      const client = new BoxFabClient({
        rackUrl: `http://127.0.0.1:${server.port}`,
        apiKey: "fab_live_bad",
        fetch: async () =>
          new Response(
            JSON.stringify({
              sandbox_id: "sb-ws2",
              template: "base",
              state: "running",
              host_id: "worker-02",
              requested_compute: {
                vcpu_milli: 2000,
                max_vcpus: 4,
                mem_mib: 512,
                max_mem_mib: 4096,
                disk_mib: 10240,
              },
              actual_plugged_mem_mib: 512,
              placement: "shared",
              created_at_unix: 1,
              expires_at_unix: 301,
              base_url: `http://127.0.0.1:${server.port}`,
              metadata: {},
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          ),
      });

      const sbx = await client.sandboxes.get("sb-ws2");
      await expect(sbx.terminal()).rejects.toBeInstanceOf(BoxFabTerminalError);
    } finally {
      server.stop(true);
    }
  });

  test("enforces openTimeoutMs, supports AbortSignal, maintains FIFO nextEvent() queue, and implements Symbol.asyncDispose", async () => {
    expect(DEFAULT_TERMINAL_OPEN_TIMEOUT_MS).toBe(15_000);

    // 1. Server that accepts WS upgrade and never sends `ready` -> triggers openTimeoutMs & AbortSignal.
    const silentServer = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("not ws", { status: 400 });
      },
      websocket: {
        message() {
          // intentionally never send ready
        },
      },
    });

    const makeSandbox = async (port: number, id: string) => {
      const client = new BoxFabClient({
        rackUrl: `http://127.0.0.1:${port}`,
        apiKey: "fab_live_ws",
        fetch: async () =>
          new Response(
            JSON.stringify({
              sandbox_id: id,
              template: "base",
              state: "running",
              host_id: "worker-01",
              requested_compute: {
                vcpu_milli: 2000,
                max_vcpus: 4,
                mem_mib: 512,
                max_mem_mib: 4096,
                disk_mib: 10240,
              },
              actual_plugged_mem_mib: 512,
              placement: "shared",
              created_at_unix: 1,
              expires_at_unix: 301,
              base_url: `http://127.0.0.1:${port}`,
              metadata: {},
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          ),
      });
      return await client.sandboxes.get(id);
    };

    try {
      const sbxSilent = await makeSandbox(silentServer.port!, "sb-silent");

      // openTimeoutMs fires on hung ready handshake
      await expect(sbxSilent.terminal({ openTimeoutMs: 60 })).rejects.toBeInstanceOf(
        BoxFabTransportError,
      );

      // Pre-aborted signal rejects immediately
      const preAborted = new AbortController();
      preAborted.abort(new Error("already aborted"));
      await expect(sbxSilent.terminal({ signal: preAborted.signal })).rejects.toBeInstanceOf(
        BoxFabTransportError,
      );

      // Mid-handshake abort rejects promptly
      const midAbort = new AbortController();
      setTimeout(() => midAbort.abort(new Error("cancelled")), 30);
      await expect(
        sbxSilent.terminal({ openTimeoutMs: 5_000, signal: midAbort.signal }),
      ).rejects.toBeInstanceOf(BoxFabTransportError);
    } finally {
      silentServer.stop(true);
    }

    // 2. Concurrent nextEvent() FIFO ordering + close() waking remaining waiters + Symbol.asyncDispose
    let serverClosed = false;
    const fifoServer = Bun.serve({
      port: 0,
      fetch(req, srv) {
        if (srv.upgrade(req)) return;
        return new Response("not ws", { status: 400 });
      },
      websocket: {
        message(ws, raw) {
          const frame = JSON.parse(String(raw)) as Record<string, unknown>;
          if (frame.type === "auth") {
            ws.send(JSON.stringify({ type: "ready", sandbox_id: "sb-fifo", cols: 80, rows: 24 }));
          } else if (frame.type === "input") {
            setTimeout(() => {
              ws.send(JSON.stringify({ type: "output", data_b64: btoa("first") }));
              ws.send(JSON.stringify({ type: "output", data_b64: btoa("second") }));
            }, 15);
          }
        },
        close() {
          serverClosed = true;
        },
      },
    });

    try {
      const sbxFifo = await makeSandbox(fifoServer.port!, "sb-fifo");
      const activeAbort = new AbortController();
      const term = await sbxFifo.terminal({ signal: activeAbort.signal });

      // Queue 3 concurrent waiters BEFORE output arrives
      const p1 = term.nextEvent();
      const p2 = term.nextEvent();
      const p3 = term.nextEvent();

      term.sendInput("go");
      const [e1, e2] = await Promise.all([p1, p2]);
      expect(e1?.type).toBe("output");
      expect(e2?.type).toBe("output");
      if (e1?.type === "output") expect(e1.text).toBe("first");
      if (e2?.type === "output") expect(e2.text).toBe("second");

      // Disposing via Symbol.asyncDispose wakes the 3rd queued waiter with null and closes WS
      await term[Symbol.asyncDispose]();
      expect(await p3).toBeNull();
      await new Promise((r) => setTimeout(r, 25));
      expect(serverClosed).toBe(true);
    } finally {
      fifoServer.stop(true);
    }
  });
});
