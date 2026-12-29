import { describe, expect, test } from "bun:test";
import {
  BoxFabClient,
  BoxFabNotFoundError,
  BoxFabTransportError,
  BoxFabValidationError,
  CODE_INTERPRETER_PORT,
  type ExecutionError,
  type ExecutionOutput,
} from "../src/index.js";

function sampleSandbox(sandboxId = "sb-ci01") {
  return {
    sandbox_id: sandboxId,
    template: "code-interpreter-python",
    state: "running",
    host_id: "worker-01",
    requested_compute: {
      vcpu_milli: 2000,
      max_vcpus: 8,
      mem_mib: 2048,
      max_mem_mib: 8192,
      disk_mib: 10240,
    },
    actual_plugged_mem_mib: 2048,
    placement: "shared",
    created_at_unix: 1798390000,
    expires_at_unix: 1798390900,
    base_url: `https://${sandboxId}.us-west-1.boxfab.dev`,
    metadata: {},
  };
}

function jsonResp(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function ndjsonStream(events: Array<Record<string, unknown>>, splitAt?: number): Response {
  const full = `${events.map((ev) => JSON.stringify(ev)).join("\n")}\n`;
  const encoder = new TextEncoder();
  const bytes = encoder.encode(full);
  const cut = splitAt ?? Math.floor(bytes.length / 2);
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(bytes.subarray(0, cut));
      controller.enqueue(bytes.subarray(cut));
      controller.close();
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { "Content-Type": "application/x-ndjson" },
  });
}

describe("SandboxCodeInterpreter (:49999)", () => {
  test("auto-exposes port 49999 once (single-flight), streams NDJSON, handles JSON, errors, and context lifecycle", async () => {
    let exposeCalls = 0;
    const portRequests: Array<{ method: string; path: string; body: unknown }> = [];
    const portUrl = "https://49999-sb-ci01.us-west-1.boxfab.dev";

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      const headers = new Headers(init?.headers);
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;

      if (url.origin === "https://us-west-1.boxfab.dev") {
        expect(headers.get("Authorization")).toBe("Bearer fab_live_ts");
        if (url.pathname === "/v1/sandboxes" && method === "POST") {
          return jsonResp(201, sampleSandbox());
        }
        if (url.pathname === "/v1/sandboxes/sb-ci01/ports" && method === "POST") {
          exposeCalls += 1;
          expect(body).toEqual({ port: CODE_INTERPRETER_PORT });
          return jsonResp(200, {
            sandbox_id: "sb-ci01",
            port: CODE_INTERPRETER_PORT,
            url: `${portUrl}/`,
          });
        }
        if (url.pathname === "/v1/sandboxes/sb-ci01" && method === "DELETE") {
          return new Response(null, { status: 204 });
        }
      }

      if (url.origin === portUrl) {
        // Rack API key must never be sent to guest-exposed ports.
        expect(headers.get("Authorization")).toBeNull();
        portRequests.push({ method, path: url.pathname, body });

        if (url.pathname === "/health" && method === "GET") {
          return jsonResp(200, {
            status: "ok",
            default_context_ready: true,
            contexts: 1,
            languages: ["bash", "javascript", "typescript"],
            runtime: "bun 1.5.0",
          });
        }
        if (url.pathname === "/contexts" && method === "POST") {
          const req = (body ?? {}) as { language?: string; cwd?: string };
          return jsonResp(200, {
            id: "ctx_ts_1",
            language: req.language ?? "typescript",
            cwd: req.cwd ?? "/workspace",
          });
        }
        if (url.pathname === "/contexts" && method === "GET") {
          return jsonResp(200, [
            { id: "ctx_ts_1", language: "typescript", cwd: "/workspace/app" },
          ]);
        }
        if (url.pathname === "/contexts/ctx_ts_1/restart" && method === "POST") {
          return jsonResp(200, {
            id: "ctx_ts_1",
            language: "typescript",
            cwd: "/workspace/app",
          });
        }
        if (url.pathname === "/contexts/ctx_ts_1" && method === "DELETE") {
          return new Response(null, { status: 204 });
        }
        if (url.pathname === "/contexts/missing" && method === "DELETE") {
          return jsonResp(404, { detail: "Context 'missing' not found" });
        }
        if (url.pathname === "/execute" && method === "POST") {
          const req = body as { code: string };
          if (req.code === "ndjson_rich") {
            return ndjsonStream([
              { type: "stdout", text: "hello ", timestamp: 1001 },
              { type: "stdout", text: "world\n", timestamp: 1002 },
              { type: "stderr", text: "warn\n", timestamp: 1003 },
              {
                type: "result",
                is_main_result: false,
                png: "iVBORw0KGgo=",
                svg: "<svg/>",
                html: "<b>chart</b>",
              },
              {
                type: "result",
                is_main_result: true,
                text: "42",
                json: { answer: 42, zero: 0 },
                extra: { "application/vnd.custom+json": { v: 1 } },
              },
              { type: "number_of_executions", execution_count: 3 },
              { type: "end" },
            ]);
          }
          if (req.code === "json_aggregated") {
            return jsonResp(200, {
              stdout: "agg stdout\n",
              stderr: "",
              results: [{ is_main_result: true, text: "7", json: 7 }],
              error: null,
              execution_count: 4,
            });
          }
          if (req.code === "runtime_error") {
            return ndjsonStream([
              { type: "stdout", text: "before boom\n" },
              {
                type: "error",
                name: "ReferenceError",
                value: "x is not defined",
                traceback: "ReferenceError: x is not defined\n    at cell-5.ts:1:1",
              },
              { type: "number_of_executions", execution_count: 5 },
              { type: "end" },
            ]);
          }
          if (req.code === "bad_lang") {
            return jsonResp(400, { detail: "Unsupported language 'ruby'" });
          }
          if (req.code === "bad_stream") {
            return new Response("{broken-ndjson\n", {
              status: 200,
              headers: { "Content-Type": "application/x-ndjson" },
            });
          }
        }
      }

      throw new Error(`unexpected ${method} ${url.toString()}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west-1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    const sbx = await client.sandboxes.create({ template: "code-interpreter-js" });

    // Concurrent calls share a single expose(49999) round-trip.
    const [h1, h2] = await Promise.all([
      sbx.codeInterpreter.health(),
      sbx.codeInterpreter.health(),
    ]);
    expect(exposeCalls).toBe(1);
    expect(h1.status).toBe("ok");
    expect(h1.runtime).toBe("bun 1.5.0");
    expect(h2.default_context_ready).toBe(true);

    // Context lifecycle
    const ctx = await sbx.codeInterpreter.createContext({
      language: "typescript",
      cwd: "/workspace/app",
    });
    expect(ctx).toEqual({ id: "ctx_ts_1", language: "typescript", cwd: "/workspace/app" });
    expect(portRequests.at(-1)?.body).toEqual({ language: "typescript", cwd: "/workspace/app" });

    // Default createContext() sends empty object so server picks its default language.
    await sbx.codeInterpreter.createContext();
    expect(portRequests.at(-1)?.body).toEqual({});

    const contexts = await sbx.codeInterpreter.listContexts();
    expect(contexts.length).toBe(1);
    expect(contexts[0]?.id).toBe("ctx_ts_1");

    const restarted = await sbx.codeInterpreter.restartContext(ctx.id);
    expect(restarted.id).toBe("ctx_ts_1");

    // NDJSON streaming execution with rich MIME outputs & callbacks
    const streamedOut: string[] = [];
    const streamedErr: string[] = [];
    const streamedResults: ExecutionOutput[] = [];

    const res = await sbx.codeInterpreter.runCode("ndjson_rich", {
      language: "typescript",
      contextId: ctx.id,
      env: { APP_ENV: "test" },
      timeoutSeconds: 45,
      onStdout: (chunk) => {
        streamedOut.push(chunk);
      },
      onStderr: async (chunk) => {
        streamedErr.push(chunk);
      },
      onResult: (output) => {
        streamedResults.push(output);
      },
    });

    expect(res.error).toBeNull();
    expect(res.execution_count).toBe(3);
    expect(res.logs.stdout).toEqual(["hello ", "world\n"]);
    expect(res.logs.stderr).toEqual(["warn\n"]);
    expect(streamedOut).toEqual(["hello ", "world\n"]);
    expect(streamedErr).toEqual(["warn\n"]);
    expect(res.results.length).toBe(2);
    expect(streamedResults.length).toBe(2);
    expect(res.results[0]?.png).toBe("iVBORw0KGgo=");
    expect(res.results[0]?.svg).toBe("<svg/>");
    expect(res.results[0]?.html).toBe("<b>chart</b>");
    expect(res.results[0]?.is_main_result).toBe(false);
    expect(res.results[1]?.text).toBe("42");
    expect(res.results[1]?.json).toEqual({ answer: 42, zero: 0 });
    expect(res.results[1]?.is_main_result).toBe(true);
    expect(res.results[1]?.data["application/vnd.custom+json"]).toEqual({ v: 1 });
    expect(res.text).toBe("42");
    expect(portRequests.at(-1)?.body).toEqual({
      code: "ndjson_rich",
      language: "typescript",
      context_id: "ctx_ts_1",
      env_vars: { APP_ENV: "test" },
      timeout_secs: 45,
    });

    // Aggregated JSON response handling
    const agg = await sbx.codeInterpreter.runCode("json_aggregated");
    expect(agg.error).toBeNull();
    expect(agg.logs.stdout).toEqual(["agg stdout\n"]);
    expect(agg.logs.stderr).toEqual([]);
    expect(agg.text).toBe("7");
    expect(agg.results[0]?.json).toBe(7);
    expect(agg.execution_count).toBe(4);

    // Runtime execution error
    const seenErrors: ExecutionError[] = [];
    const errRes = await sbx.codeInterpreter.runCode("runtime_error", {
      onError: (err) => {
        seenErrors.push(err);
      },
    });
    expect(errRes.error).toEqual({
      name: "ReferenceError",
      value: "x is not defined",
      traceback: "ReferenceError: x is not defined\n    at cell-5.ts:1:1",
    });
    expect(errRes.logs.stdout).toEqual(["before boom\n"]);
    expect(errRes.execution_count).toBe(5);
    expect(seenErrors.length).toBe(1);

    // HTTP errors map cleanly to typed SDK exceptions using `detail`
    await expect(
      sbx.codeInterpreter.runCode("bad_lang", { language: "ruby" }),
    ).rejects.toBeInstanceOf(BoxFabValidationError);

    await expect(sbx.codeInterpreter.destroyContext("missing")).rejects.toBeInstanceOf(
      BoxFabNotFoundError,
    );

    await expect(sbx.codeInterpreter.runCode("bad_stream")).rejects.toBeInstanceOf(
      BoxFabTransportError,
    );

    await expect(
      sbx.codeInterpreter.runCode("1 + 1", { timeoutSeconds: 0 }),
    ).rejects.toBeInstanceOf(RangeError);

    await sbx.codeInterpreter.destroyContext(ctx.id);
    await sbx.destroy();
    expect(exposeCalls).toBe(1);
  });
});
