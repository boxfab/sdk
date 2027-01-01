import { describe, expect, test } from "bun:test";
import {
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
  DEFAULT_CONTROL_URL,
  type BuildLogLine,
  type BuildStatusEvent,
  type EgressConfig,
  type Template,
  type TemplateBuild,
} from "../src/index.js";
import {
  computeExecTimeoutMs,
  decodeBase64,
  encodeBase64,
  encodeBase64Chunked,
  parseRawSseStream,
  parseRetryAfterMs,
} from "../src/transport.js";

function sampleSandbox(overrides: Record<string, unknown> = {}) {
  return {
    sandbox_id: "sb-01ts",
    template: "base",
    state: "running",
    host_id: "worker-01",
    requested_compute: {
      vcpu_milli: 2000,
      max_vcpus: 8,
      mem_mib: 1024,
      max_mem_mib: 16384,
      disk_mib: 10240,
    },
    actual_plugged_mem_mib: 1024,
    placement: "shared",
    created_at_unix: 1798390000,
    expires_at_unix: 1798390300,
    base_url: "https://sb-01ts.us-west1.boxfab.dev",
    metadata: { env: "test" },
    ...overrides,
  };
}

function sampleTemplate(overrides: Record<string, unknown> = {}) {
  return {
    template_id: "tpl_base",
    name: "base",
    digest: "sha256:abc",
    erofs_layer_digests: ["sha256:l0"],
    total_erofs_bytes: 65536,
    has_warm_snapshot: true,
    created_at_unix: 1798390000,
    visibility: "platform",
    slug: "base",
    ...overrides,
  };
}

function sampleBuild(overrides: Record<string, unknown> = {}) {
  return {
    build_id: "bld_01",
    template_name: "custom-ts",
    template_id: null,
    visibility: "private",
    status: "queued",
    started_at_unix: 1798390000,
    finished_at_unix: null,
    duration_ms: 0,
    error: null,
    logs: [],
    ...overrides,
  };
}

function sampleSnapshot(overrides: Record<string, unknown> = {}) {
  return {
    snapshot_id: "snap_01ts",
    tenant_id: "ten_alpha",
    source_sandbox_id: "sb-01ts",
    base_template: "base",
    name: "warm-ts-agent",
    memory_captured: true,
    compute: {
      vcpu_milli: 4000,
      max_vcpus: 8,
      mem_mib: 4096,
      max_mem_mib: 16384,
      disk_mib: 10240,
    },
    actual_plugged_mem_mib: 4096,
    host_id: "worker-01",
    mem_bytes: 536870912,
    disk_bytes: 134217728,
    created_at_unix: 1798390020,
    ...overrides,
  };
}

function jsonResp(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

describe("BoxFabClient config", () => {
  test("defaults to https://api.boxfab.io discovery, validates apiKey and empty URLs, and normalizes bare hostnames", () => {
    const prevUrl = process.env.BOXFAB_RACK_URL;
    const prevKey = process.env.BOXFAB_API_KEY;
    const prevCtrl = process.env.BOXFAB_CONTROL_URL;
    const prevRackId = process.env.BOXFAB_RACK_ID;
    delete process.env.BOXFAB_RACK_URL;
    delete process.env.BOXFAB_API_KEY;
    delete process.env.BOXFAB_CONTROL_URL;
    delete process.env.BOXFAB_RACK_ID;
    try {
      // Omitting both rackUrl and controlUrl defaults to https://api.boxfab.io discovery.
      const defaultClient = new BoxFabClient({ apiKey: "fab_live_x" });
      expect(defaultClient.controlUrl).toBe(DEFAULT_CONTROL_URL);
      expect(defaultClient.rackUrl).toBe("");

      expect(() => new BoxFabClient({ rackUrl: "   ", apiKey: "fab_live_x" })).toThrow(
        BoxFabConfigError,
      );
      expect(() => new BoxFabClient({ controlUrl: "   ", apiKey: "fab_live_x" })).toThrow(
        BoxFabConfigError,
      );
      expect(() => new BoxFabClient({ rackUrl: "us-west1.boxfab.dev" })).toThrow(
        BoxFabConfigError,
      );

      const client = new BoxFabClient({
        rackUrl: "us-west1.boxfab.dev/",
        apiKey: "fab_live_x",
      });
      expect(client.rackUrl).toBe("https://us-west1.boxfab.dev");
      expect(client.controlUrl).toBeUndefined();
    } finally {
      if (prevUrl !== undefined) process.env.BOXFAB_RACK_URL = prevUrl;
      if (prevKey !== undefined) process.env.BOXFAB_API_KEY = prevKey;
      if (prevCtrl !== undefined) process.env.BOXFAB_CONTROL_URL = prevCtrl;
      if (prevRackId !== undefined) process.env.BOXFAB_RACK_ID = prevRackId;
    }
  });
});

describe("BoxFabClient full Native API lifecycle", () => {
  test("covers sandboxes, scaling, secrets, egress, files, ports, telemetry, logs, pause/resume, fork, destroy", async () => {
    const calls: Array<{ method: string; url: string; body: unknown }> = [];

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      const headers = new Headers(init?.headers);
      expect(headers.get("Authorization")).toBe("Bearer fab_live_ts");
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      calls.push({ method, url: url.toString(), body });

      if (url.pathname === "/healthz") return jsonResp(200, { status: "ok" });
      if (url.pathname === "/v1/sandboxes" && method === "POST") {
        expect(body.egress).toEqual({ preset: "web", allow_domains: ["api.openai.com"] });
        expect(body.secrets).toEqual([
          {
            env_var: "OPENAI_API_KEY",
            secret_ref: "openai_prod",
            allowed_hosts: ["api.openai.com"],
            header_name: "Authorization",
          },
        ]);
        return jsonResp(201, sampleSandbox());
      }
      if (url.pathname === "/v1/sandboxes" && method === "GET") {
        expect(url.searchParams.get("state")).toBe("running");
        return jsonResp(200, { sandboxes: [sampleSandbox()] });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts" && method === "GET") {
        return jsonResp(200, sampleSandbox({ actual_plugged_mem_mib: 4096 }));
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/scale") {
        expect(body).toEqual({
          target_vcpu_milli: 4000,
          target_mem_mib: 4096,
          sync_guest_cpus: true,
        });
        return jsonResp(200, sampleSandbox({ actual_plugged_mem_mib: 4096 }));
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/exec") {
        return jsonResp(200, {
          exit_code: 0,
          stdout: "ok\n",
          stderr: "",
          duration_ms: 9,
          truncated: false,
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/files" && method === "PUT") {
        return jsonResp(200, { path: body.path, bytes_written: 6 });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/files" && method === "GET") {
        if (url.searchParams.get("path") === "/workspace/bin.dat") {
          return jsonResp(200, {
            path: "/workspace/bin.dat",
            content: btoa("\x00\x01\x02hi"),
            encoding: "base64",
            truncated: false,
          });
        }
        return jsonResp(200, {
          path: "/workspace/a.txt",
          content: "hello!",
          encoding: "utf8",
          truncated: false,
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/files/list") {
        return jsonResp(200, {
          path: "/workspace",
          entries: [{ name: "a.txt", is_dir: false, size_bytes: 6, mtime_unix: 100 }],
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/ports") {
        expect(body).toEqual({ port: 3000 });
        return jsonResp(200, {
          sandbox_id: "sb-01ts",
          port: 3000,
          url: "https://3000-sb-01ts.us-west1.boxfab.dev",
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/telemetry") {
        return jsonResp(200, {
          sandbox_id: "sb-01ts",
          state: "running",
          observed_at_unix: 1798390010,
          cpu_pct: 5.5,
          cpu_usage_usec: 55000,
          vcpu_quota_milli: 4000,
          mem_current_mib: 64.0,
          mem_plugged_mib: 4096,
          mem_max_mib: 16384,
          disk_used_mib: 32.0,
          disk_max_mib: 10240,
          metrics_fifo_available: true,
          samples: [],
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/logs") {
        expect(url.searchParams.get("limit")).toBe("25");
        return jsonResp(200, {
          sandbox_id: "sb-01ts",
          entries: [
            { timestamp_unix: 100, source: "lifecycle", level: "info", message: "created" },
          ],
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/pause") {
        return jsonResp(200, {
          checkpoint_id: "cp_01",
          sandbox_id: "sb-01ts",
          label: "pause",
          mem_bytes: 1024,
          disk_bytes: 2048,
          created_at_unix: 110,
        });
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/resume") {
        return jsonResp(200, sampleSandbox({ actual_plugged_mem_mib: 2048 }));
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/fork") {
        return jsonResp(201, {
          base_checkpoint: {
            checkpoint_id: "cp_fork",
            sandbox_id: "sb-01ts",
            label: "fork",
            mem_bytes: 512,
            disk_bytes: 512,
            created_at_unix: 120,
          },
          branches: [
            sampleSandbox({ sandbox_id: "sb-fork1" }),
            sampleSandbox({ sandbox_id: "sb-fork2" }),
          ],
        });
      }
      if (url.pathname.startsWith("/v1/sandboxes/") && method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    expect(await client.healthz()).toEqual({ status: "ok" });

    const sbx = await client.sandboxes.create({
      template: "base",
      compute: { vcpu_milli: 2000, max_vcpus: 8, mem_mib: 1024, max_mem_mib: 16384 },
      egress: { preset: "web", allow_domains: ["api.openai.com"] },
      secrets: [
        {
          env_var: "OPENAI_API_KEY",
          secret_ref: "openai_prod",
          allowed_hosts: ["api.openai.com"],
          header_name: "Authorization",
        },
      ],
      placement: "shared",
      metadata: { env: "test" },
    });

    expect((await client.sandboxes.list({ state: "running" })).length).toBe(1);
    await sbx.scale({ target_vcpu_milli: 4000, target_mem_mib: 4096, sync_guest_cpus: true });
    expect(sbx.data.actual_plugged_mem_mib).toBe(4096);
    await sbx.refresh();

    const execStr = await sbx.exec("echo ok");
    expect(execStr.stdout).toBe("ok\n");
    expect((calls.at(-1)?.body as { command: string[] }).command).toEqual(["sh", "-lc", "echo ok"]);

    await sbx.files.write("/workspace/a.txt", "hello!", { mode: 0o644 });
    await sbx.files.write("/workspace/bin.dat", new Uint8Array([0, 1, 2, 104, 105]));
    expect((await sbx.files.read("/workspace/a.txt")).text()).toBe("hello!");
    expect(Array.from((await sbx.files.read("/workspace/bin.dat")).bytes())).toEqual([
      0, 1, 2, 104, 105,
    ]);
    expect((await sbx.files.list("/workspace")).entries[0]?.name).toBe("a.txt");

    const port = await sbx.ports.expose(3000);
    expect(port.url).toBe("https://3000-sb-01ts.us-west1.boxfab.dev");

    const tel = await sbx.telemetry();
    expect(tel.cpu_pct).toBe(5.5);

    const logs = await sbx.logs({ limit: 25 });
    expect(logs.entries[0]?.message).toBe("created");

    const cp = await sbx.pause();
    expect(cp.checkpoint_id).toBe("cp_01");
    expect(sbx.state).toBe("paused");
    expect(sbx.data.state).toBe("paused");

    await sbx.resume({ ttl_seconds: 600 });
    expect(sbx.state).toBe("running");
    expect(sbx.data.actual_plugged_mem_mib).toBe(2048);

    const forked = await sbx.fork({ count: 2, branch_env_overrides: [{ A: "1" }, { A: "2" }] });
    expect(forked.branches.map((b) => b.sandboxId)).toEqual(["sb-fork1", "sb-fork2"]);
    for (const branch of forked.branches) {
      await branch.destroy();
    }
    await sbx.destroy();
  });
});

describe("Templates, SSE build logs, typed errors, and retries", () => {
  test("lists, builds, streams SSE build logs, and deletes templates", async () => {
    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      if (url.pathname === "/v1/templates" && method === "GET") {
        return jsonResp(200, { templates: [sampleTemplate()] });
      }
      if (url.pathname === "/v1/templates/build" && method === "POST") {
        return jsonResp(201, sampleTemplate({ template_id: "tpl_custom", name: "custom" }));
      }
      if (url.pathname === "/v1/templates/builds" && method === "POST") {
        return jsonResp(202, sampleBuild());
      }
      if (url.pathname === "/v1/templates/builds" && method === "GET") {
        return jsonResp(200, { builds: [sampleBuild({ status: "ready" })] });
      }
      if (url.pathname === "/v1/templates/builds/bld_01" && method === "GET") {
        return jsonResp(200, sampleBuild({ status: "ready", template_id: "tpl_custom" }));
      }
      if (url.pathname === "/v1/templates/builds/bld_01/logs" && method === "GET") {
        const sse = [
          ": keepalive",
          "",
          "event: log",
          `data: ${JSON.stringify({ timestamp_unix: 100, stage: "build", line: "RUN echo hi" })}`,
          "",
          "event: status",
          `data: ${JSON.stringify({ status: "ready", template_id: "tpl_custom", duration_ms: 1500, error: null })}`,
          "",
        ].join("\n");
        return new Response(sse, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      if (url.pathname === "/v1/templates/tpl_custom" && method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    expect((await client.templates.list({ visibility: "platform" }))[0]?.slug).toBe("base");
    const built = await client.templates.build({
      name: "custom",
      source: { source_type: "oci_image", oci_image_ref: "python:3.15-slim" },
    });
    expect(built.template_id).toBe("tpl_custom");

    const build = await client.templates.startBuild({
      name: "custom-ts",
      source: {
        source_type: "declarative",
        declarative: { base_image: "debian:13-slim", npm_packages: ["tsx"] },
      },
    });
    expect(build.build_id).toBe("bld_01");
    expect((await client.templates.listBuilds()).length).toBe(1);
    expect((await client.templates.getBuild("bld_01")).status).toBe("ready");

    const events = [];
    for await (const ev of client.templates.streamBuildLogs("bld_01")) {
      events.push(ev);
    }
    expect(events.length).toBe(2);
    expect(events[0]?.event).toBe("log");
    expect(events[1]?.event).toBe("status");
    if (events[1]?.event === "status") {
      expect(events[1].status.template_id).toBe("tpl_custom");
    }

    await client.templates.delete("tpl_custom");
  });

  test("maps HTTP statuses to typed errors and retries only idempotent requests", async () => {
    const cases: Array<[number, new (...args: never[]) => Error]> = [
      [400, BoxFabValidationError],
      [401, BoxFabAuthError],
      [403, BoxFabForbiddenError],
      [404, BoxFabNotFoundError],
      [409, BoxFabConflictError],
      [422, BoxFabValidationError],
      [500, BoxFabServerError],
      [503, BoxFabServiceUnavailableError],
    ];

    for (const [status, ErrCls] of cases) {
      const client = new BoxFabClient({
        rackUrl: "https://us-west1.boxfab.dev",
        apiKey: "fab_live_ts",
        maxRetries: 0,
        fetch: async () =>
          jsonResp(status, { code: status, error: "err", message: `boom ${status}` }),
      });
      await expect(client.sandboxes.get("sb-missing")).rejects.toBeInstanceOf(ErrCls);
    }

    let getCount = 0;
    let postCount = 0;
    const retryClient = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      maxRetries: 2,
      fetch: async (_input: string | URL | Request, init?: RequestInit) => {
        if ((init?.method ?? "GET") === "GET") {
          getCount += 1;
          if (getCount < 2) return jsonResp(503, { error: "busy", message: "retry" });
          return jsonResp(200, { status: "ok" });
        }
        postCount += 1;
        return jsonResp(503, { error: "busy", message: "no host" });
      },
    });

    expect(await retryClient.healthz()).toEqual({ status: "ok" });
    expect(getCount).toBe(2);
    await expect(retryClient.sandboxes.create({ template: "base" })).rejects.toBeInstanceOf(
      BoxFabServiceUnavailableError,
    );
    expect(postCount).toBe(1);
  });
});

describe("Native Template Build helpers and waitForBuild", () => {
  test("supports buildFromDockerfile, buildFromOci, buildFromDeclarative, waitForBuild, failures, and poll fallback", async () => {
    const postedBodies: Array<Record<string, unknown>> = [];
    let pollCalls = 0;

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : undefined;

      if (url.pathname === "/v1/templates/builds" && method === "POST" && body) {
        postedBodies.push(body);
        const name = String(body.name);
        return jsonResp(202, sampleBuild({ build_id: `bld_${name}`, template_name: name }));
      }
      if (url.pathname === "/v1/templates/builds/bld_df-app/logs") {
        // Stream in multiple chunks to verify incremental SSE parsing across chunk boundaries.
        const encoder = new TextEncoder();
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            const chunks = [
              ": keepalive\n\nevent: log\ndata: ",
              `${JSON.stringify({ timestamp_unix: 10, stage: "build", line: "FROM node:22-slim" })}\n\n`,
              `event: status\ndata: ${JSON.stringify({ status: "building", template_id: null, duration_ms: 80, error: null })}\n\n`,
              `event: log\ndata: ${JSON.stringify({ timestamp_unix: 11, stage: "pack", line: "packing layers" })}\n\n`,
              `event: status\ndata: ${JSON.stringify({ status: "ready", template_id: "tpl_df", duration_ms: 1200, error: null })}\n\n`,
            ];
            for (const chunk of chunks) {
              controller.enqueue(encoder.encode(chunk));
            }
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }
      if (url.pathname === "/v1/templates/builds/bld_df-app") {
        return jsonResp(
          200,
          sampleBuild({
            build_id: "bld_df-app",
            template_name: "df-app",
            template_id: "tpl_df",
            status: "ready",
            finished_at_unix: 1798390012,
            duration_ms: 1200,
          }),
        );
      }
      if (url.pathname === "/v1/templates/builds/bld_oci-app/logs") {
        const sse = `event: status\ndata: ${JSON.stringify({ status: "ready", template_id: "tpl_oci", duration_ms: 400, error: null })}\n\n`;
        return new Response(sse, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      }
      if (url.pathname === "/v1/templates/builds/bld_oci-app") {
        return jsonResp(
          200,
          sampleBuild({
            build_id: "bld_oci-app",
            template_name: "oci-app",
            template_id: "tpl_oci",
            status: "ready",
          }),
        );
      }
      if (url.pathname === "/v1/templates/builds/bld_decl-app/logs") {
        const sse = `event: status\ndata: ${JSON.stringify({ status: "ready", template_id: "tpl_decl", duration_ms: 600, error: null })}\n\n`;
        return new Response(sse, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      }
      if (url.pathname === "/v1/templates/builds/bld_decl-app") {
        return jsonResp(
          200,
          sampleBuild({
            build_id: "bld_decl-app",
            template_name: "decl-app",
            template_id: "tpl_decl",
            status: "ready",
          }),
        );
      }
      if (url.pathname === "/v1/templates/builds/bld_fail-app/logs") {
        const sse = [
          "event: log",
          `data: ${JSON.stringify({ timestamp_unix: 20, stage: "build", line: "RUN false failed" })}`,
          "",
          "event: status",
          `data: ${JSON.stringify({ status: "failed", template_id: null, duration_ms: 250, error: "build exit 1" })}`,
          "",
        ].join("\n");
        return new Response(sse, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      }
      if (url.pathname === "/v1/templates/builds/bld_fail-app") {
        return jsonResp(
          200,
          sampleBuild({
            build_id: "bld_fail-app",
            template_name: "fail-app",
            status: "failed",
            error: "build exit 1",
          }),
        );
      }
      if (url.pathname === "/v1/templates/builds/bld_poll-app/logs") {
        const sse = `event: log\ndata: ${JSON.stringify({ timestamp_unix: 30, stage: "build", line: "starting" })}\n\n`;
        return new Response(sse, { status: 200, headers: { "Content-Type": "text/event-stream" } });
      }
      if (url.pathname === "/v1/templates/builds/bld_poll-app") {
        pollCalls += 1;
        return jsonResp(
          200,
          sampleBuild({
            build_id: "bld_poll-app",
            template_name: "poll-app",
            template_id: pollCalls >= 2 ? "tpl_poll" : null,
            status: pollCalls >= 2 ? "ready" : "building",
          }),
        );
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    const logs: BuildLogLine[] = [];
    const statuses: BuildStatusEvent[] = [];
    const dfBuild = await client.templates.buildFromDockerfile({
      name: "df-app",
      dockerfile: "FROM node:22-slim\nRUN npm i -g tsx\n",
      ready_command: "node --version",
      wait_for_warm_snapshot: true,
      onLog: async (line) => {
        logs.push(line);
      },
      onStatus: (st) => {
        statuses.push(st);
      },
    });
    expect(dfBuild.status).toBe("ready");
    expect(dfBuild.template_id).toBe("tpl_df");
    expect(logs.map((l) => l.stage)).toEqual(["build", "pack"]);
    expect(statuses.map((s) => s.status)).toEqual(["building", "ready"]);
    expect(postedBodies[0]).toEqual({
      name: "df-app",
      source_type: "dockerfile",
      dockerfile: "FROM node:22-slim\nRUN npm i -g tsx\n",
      ready_command: "node --version",
      wait_for_warm_snapshot: true,
      visibility: "private",
    });

    // wait: false returns immediately without streaming
    const queued = await client.templates.buildFromDockerfile({
      name: "df-nowait",
      dockerfile: "FROM debian:13-slim\n",
      wait: false,
    });
    expect(queued.status).toBe("queued");

    // OCI build
    const ociBuild = await client.templates.buildFromOci({
      name: "oci-app",
      oci_image_ref: "python:3.15-slim",
    });
    expect(ociBuild.template_id).toBe("tpl_oci");
    expect(postedBodies[2]?.source_type).toBe("oci_image");
    expect(postedBodies[2]?.oci_image_ref).toBe("python:3.15-slim");

    // Declarative build
    const declBuild = await client.templates.buildFromDeclarative({
      name: "decl-app",
      declarative: {
        base_image: "debian:13-slim",
        apt_packages: ["git", "curl"],
        pip_packages: ["httpx"],
        npm_packages: ["tsx"],
        run_commands: ["mkdir -p /workspace"],
      },
    });
    expect(declBuild.template_id).toBe("tpl_decl");
    expect(postedBodies[3]?.source_type).toBe("declarative");

    // Failed build throws BoxFabBuildError by default
    let caught: unknown;
    try {
      await client.templates.buildFromDockerfile({
        name: "fail-app",
        dockerfile: "FROM bad\n",
      });
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(BoxFabBuildError);
    if (caught instanceof BoxFabBuildError) {
      expect(caught.buildId).toBe("bld_fail-app");
      expect(caught.buildError).toBe("build exit 1");
      expect(caught.build.status).toBe("failed");
    }

    // throwOnFailure: false returns failed TemplateBuild directly
    const failed = await client.templates.waitForBuild("bld_fail-app", {
      throwOnFailure: false,
    });
    expect(failed.status).toBe("failed");
    expect(failed.error).toBe("build exit 1");

    // Premature SSE EOF falls back to polling getBuild until terminal
    const polled = await client.templates.buildFromDockerfile({
      name: "poll-app",
      dockerfile: "FROM debian:13-slim\n",
      pollIntervalMs: 10,
    });
    expect(polled.status).toBe("ready");
    expect(pollCalls).toBe(2);
  });
});

describe("Reusable Sandbox Snapshots", () => {
  test("creates memory & disk-only snapshots, lists with filters, restores sandboxes, and deletes", async () => {
    const requests: Array<{ method: string; path: string; search: string; body: unknown }> = [];

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : undefined;
      requests.push({ method, path: url.pathname, search: url.search, body });

      if (url.pathname === "/v1/sandboxes" && method === "POST") {
        const tpl = (body as { template: string }).template;
        return jsonResp(
          201,
          sampleSandbox({ sandbox_id: tpl === "warm-ts-agent" ? "sb-restored" : "sb-01ts" }),
        );
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/snapshots" && method === "POST") {
        const req = body as { name?: string; memory?: boolean };
        const memory = req.memory ?? true;
        return jsonResp(
          201,
          sampleSnapshot({
            snapshot_id: memory ? "snap_mem01" : "snap_disk02",
            ...(req.name !== undefined ? { name: req.name } : { name: undefined }),
            memory_captured: memory,
            mem_bytes: memory ? 536870912 : 0,
          }),
        );
      }
      if (url.pathname === "/v1/snapshots" && method === "GET") {
        expect(url.searchParams.get("sandbox_id")).toBe("sb-01ts");
        expect(url.searchParams.get("name")).toBe("warm-ts-agent");
        expect(url.searchParams.get("limit")).toBe("5");
        return jsonResp(200, {
          snapshots: [
            sampleSnapshot({ snapshot_id: "snap_mem01", name: "warm-ts-agent" }),
            sampleSnapshot({
              snapshot_id: "snap_disk02",
              name: undefined,
              memory_captured: false,
              mem_bytes: 0,
            }),
          ],
        });
      }
      if (
        (url.pathname === "/v1/snapshots/snap_mem01" ||
          url.pathname === "/v1/snapshots/team%2Fwarm-ts-agent") &&
        method === "DELETE"
      ) {
        return new Response(null, { status: 204 });
      }
      if (url.pathname.startsWith("/v1/sandboxes/") && method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    const sbx = await client.sandboxes.create({ template: "base" });

    // Named memory snapshot via Sandbox handle
    const snapMem = await sbx.createSnapshot({ name: "warm-ts-agent", memory: true });
    expect(snapMem.snapshot_id).toBe("snap_mem01");
    expect(snapMem.tenant_id).toBe("ten_alpha");
    expect(snapMem.source_sandbox_id).toBe("sb-01ts");
    expect(snapMem.base_template).toBe("base");
    expect(snapMem.name).toBe("warm-ts-agent");
    expect(snapMem.memory_captured).toBe(true);
    expect(snapMem.compute.vcpu_milli).toBe(4000);
    expect(snapMem.actual_plugged_mem_mib).toBe(4096);
    expect(snapMem.host_id).toBe("worker-01");
    expect(snapMem.mem_bytes).toBe(536870912);
    expect(snapMem.disk_bytes).toBe(134217728);
    expect(snapMem.created_at_unix).toBe(1798390020);
    expect(requests.at(-1)?.body).toEqual({ name: "warm-ts-agent", memory: true });

    // Disk-only unnamed snapshot via client.snapshots.create
    const snapDisk = await client.snapshots.create("sb-01ts", { memory: false });
    expect(snapDisk.snapshot_id).toBe("snap_disk02");
    expect(snapDisk.memory_captured).toBe(false);
    expect(snapDisk.mem_bytes).toBe(0);
    expect(requests.at(-1)?.body).toEqual({ memory: false });

    // List snapshots with filters
    const snaps = await client.snapshots.list({
      sandboxId: "sb-01ts",
      name: "warm-ts-agent",
      limit: 5,
    });
    expect(snaps.map((s) => s.snapshot_id)).toEqual(["snap_mem01", "snap_disk02"]);

    // Spawn a sandbox directly from snapshot alias
    const restored = await client.sandboxes.create({ template: "warm-ts-agent" });
    expect(restored.sandboxId).toBe("sb-restored");
    await restored.destroy();
    await sbx.destroy();

    // Delete by snapshot ID and by slash-containing alias name
    await client.snapshots.delete("snap_mem01");
    await client.snapshots.delete("team/warm-ts-agent");
  });
});


describe("HTTP timeouts, WHATWG SSE, retries, egress presets, and dynamic rack discovery", () => {
  test("supports 'packages' EgressPreset and optional TemplateBuild.compat_source", async () => {
    const egressSeen: unknown[] = [];
    const egressCfg: EgressConfig = { preset: "packages", allow_domains: ["registry.npmjs.org"] };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: async (input, init) => {
        const url = new URL(String(input));
        const method = (init?.method ?? "GET").toUpperCase();
        if (url.pathname === "/v1/sandboxes" && method === "POST") {
          const body = JSON.parse(String(init?.body)) as { egress: unknown };
          egressSeen.push(body.egress);
          return jsonResp(201, sampleSandbox());
        }
        if (url.pathname === "/v1/templates/builds" && method === "GET") {
          return jsonResp(200, {
            builds: [
              sampleBuild({ build_id: "bld_native", status: "ready" }),
              sampleBuild({ build_id: "bld_compat", status: "ready", compat_source: "compat_v2" }),
            ],
          });
        }
        throw new Error(`unexpected ${method} ${url.pathname}`);
      },
    });

    await client.sandboxes.create({ template: "base", egress: egressCfg });
    expect(egressSeen).toEqual([{ preset: "packages", allow_domains: ["registry.npmjs.org"] }]);

    const builds: TemplateBuild[] = await client.templates.listBuilds();
    expect(builds[0]?.compat_source).toBeUndefined();
    expect(builds[1]?.compat_source).toBe("compat_v2");
  });

  test("supports 'ai_apis' EgressPreset with default and explicit allow_domains", async () => {
    const egressSeen: unknown[] = [];
    const defaultCfg: EgressConfig = { preset: "ai_apis" };
    const explicitCfg: EgressConfig = {
      preset: "ai_apis",
      allow_domains: ["api.anthropic.com"],
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: async (input, init) => {
        const url = new URL(String(input));
        const method = (init?.method ?? "GET").toUpperCase();
        if (url.pathname === "/v1/sandboxes" && method === "POST") {
          const body = JSON.parse(String(init?.body)) as { egress: unknown };
          egressSeen.push(body.egress);
          return jsonResp(201, sampleSandbox());
        }
        throw new Error(`unexpected ${method} ${url.pathname}`);
      },
    });

    await client.sandboxes.create({ template: "base", egress: defaultCfg });
    await client.sandboxes.create({ template: "base", egress: explicitCfg });
    expect(egressSeen).toEqual([
      { preset: "ai_apis", allow_domains: [] },
      { preset: "ai_apis", allow_domains: ["api.anthropic.com"] },
    ]);
  });

  test("extends HTTP timeout for sandbox.exec(timeout_seconds) and honors templates.build timeoutMs", async () => {
    expect(computeExecTimeoutMs(60_000, undefined)).toBeUndefined();
    expect(computeExecTimeoutMs(60_000, 10)).toBe(60_000);
    expect(computeExecTimeoutMs(60_000, 120)).toBe(135_000);
    expect(computeExecTimeoutMs(10_000, 30)).toBe(45_000);

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (url.pathname === "/v1/sandboxes" && init?.method === "POST") {
        return jsonResp(201, sampleSandbox());
      }
      if (url.pathname === "/v1/sandboxes/sb-01ts/exec") {
        // Delay 80ms (> client 30ms timeout) — must succeed because timeout_seconds extends timeout.
        await new Promise((resolve, reject) => {
          const t = setTimeout(resolve, 80);
          init?.signal?.addEventListener("abort", () => {
            clearTimeout(t);
            reject(init.signal?.reason ?? new Error("aborted"));
          });
        });
        return jsonResp(200, {
          exit_code: 0,
          stdout: "extended\n",
          stderr: "",
          duration_ms: 80,
          truncated: false,
        });
      }
      if (url.pathname === "/v1/templates/build") {
        await new Promise((resolve, reject) => {
          const t = setTimeout(resolve, 80);
          init?.signal?.addEventListener("abort", () => {
            clearTimeout(t);
            reject(init.signal?.reason ?? new Error("aborted"));
          });
        });
        return jsonResp(201, sampleTemplate({ template_id: "tpl_built" }));
      }
      throw new Error(`unexpected ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      timeoutMs: 30,
      maxRetries: 0,
      fetch: mockFetch,
    });

    const sbx = await client.sandboxes.create({ template: "base" });
    const execRes = await sbx.exec("sleep 0.08", { timeout_seconds: 1 });
    expect(execRes.stdout).toBe("extended\n");

    const tpl = await client.templates.build({
      name: "slow-tpl",
      source: { source_type: "oci_image", oci_image_ref: "debian:13-slim" },
      timeoutMs: 500,
    });
    expect(tpl.template_id).toBe("tpl_built");

    await expect(
      client.templates.build({
        name: "too-slow",
        source: { source_type: "oci_image", oci_image_ref: "debian:13-slim" },
        timeoutMs: 15,
      }),
    ).rejects.toBeInstanceOf(BoxFabTransportError);
  });

  test("WHATWG SSE parser strips at most one 0x20 space, handles split CRLF, flushes trailing event at EOF, and wraps malformed JSON", async () => {
    const encoder = new TextEncoder();
    const rawStream = new ReadableStream<Uint8Array>({
      start(controller) {
        const chunks = [
          ": keepalive\r",
          "\nevent:  two-spaces\r",
          "\nid:  id-2\r",
          "\ndata:  leading-space\r",
          "\ndata:\tleading-tab\r",
          "\ndata:no-space\r",
          "\n\r",
          "\ndata: trailing-payload\r",
          "\nevent: log",
        ];
        for (const chunk of chunks) {
          controller.enqueue(encoder.encode(chunk));
        }
        controller.close();
      },
    });

    const rawEvents = [];
    for await (const ev of parseRawSseStream(rawStream)) {
      rawEvents.push(ev);
    }
    expect(rawEvents).toEqual([
      {
        event: " two-spaces",
        id: " id-2",
        data: " leading-space\n\tleading-tab\nno-space",
      },
      {
        event: "log",
        id: " id-2",
        data: "trailing-payload",
      },
    ]);

    const logJson = JSON.stringify({ timestamp_unix: 9, stage: "pack", line: "eof-ok" });
    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: async (input) => {
        const url = new URL(String(input));
        if (url.pathname === "/v1/templates/builds/bld_eof/logs") {
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(encoder.encode(`data: ${logJson}\r`));
              controller.enqueue(encoder.encode("\nevent: log"));
              controller.close();
            },
          });
          return new Response(stream, {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          });
        }
        if (url.pathname === "/v1/templates/builds/bld_bad/logs") {
          return new Response("event: log\ndata: {bad-json\n\n", {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          });
        }
        throw new Error(`unexpected ${url.pathname}`);
      },
    });

    const eofEvents = [];
    for await (const ev of client.templates.streamBuildLogs("bld_eof")) {
      eofEvents.push(ev);
    }
    expect(eofEvents).toEqual([
      { event: "log", log: { timestamp_unix: 9, stage: "pack", line: "eof-ok" } },
    ]);

    await expect(
      (async () => {
        for await (const _ev of client.templates.streamBuildLogs("bld_bad")) {
          // consume
        }
      })(),
    ).rejects.toBeInstanceOf(BoxFabTransportError);
  });

  test("cancels retried 429/503 response bodies, honors Retry-After, and optimizes encodeBase64", async () => {
    expect(parseRetryAfterMs("0")).toBe(0);
    expect(parseRetryAfterMs("1.5")).toBe(1500);
    expect(parseRetryAfterMs("999")).toBe(60_000);
    expect(parseRetryAfterMs("Wed, 21 Oct 2000 07:28:00 GMT")).toBe(0);
    const future = new Date(Date.now() + 2500).toUTCString();
    const parsedFuture = parseRetryAfterMs(future);
    expect(parsedFuture).not.toBeNull();
    expect(parsedFuture!).toBeGreaterThanOrEqual(500);
    expect(parsedFuture!).toBeLessThanOrEqual(5000);
    expect(parseRetryAfterMs("invalid")).toBeNull();

    let canceledBodies = 0;
    let attempts = 0;
    const t0 = Date.now();
    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      maxRetries: 2,
      fetch: async () => {
        attempts += 1;
        if (attempts <= 2) {
          const stream = new ReadableStream<Uint8Array>({
            cancel() {
              canceledBodies += 1;
            },
          });
          return new Response(stream, {
            status: attempts === 1 ? 429 : 503,
            headers: { "Retry-After": attempts === 1 ? "0.02" : "0" },
          });
        }
        return jsonResp(200, { status: "ok" });
      },
    });

    expect(await client.healthz()).toEqual({ status: "ok" });
    expect(attempts).toBe(3);
    expect(canceledBodies).toBe(2);
    expect(Date.now() - t0).toBeLessThan(1000);

    // Base64 fast path vs chunked fallback on large payload (> 64 KiB) and subarray views
    const large = new Uint8Array(100_000);
    for (let i = 0; i < large.length; i += 1) {
      large[i] = i & 0xff;
    }
    const sub = large.subarray(17, 99_123);
    const b64Fast = encodeBase64(sub);
    const b64Chunked = encodeBase64Chunked(sub);
    expect(b64Fast).toBe(b64Chunked);
    expect(decodeBase64(b64Fast)).toEqual(sub);
  });

  test("defaults to https://api.boxfab.io rack discovery once via GET /v1/racks with single-flight caching, while explicit rackUrl skips discovery", async () => {
    const prevUrl = process.env.BOXFAB_RACK_URL;
    const prevKey = process.env.BOXFAB_API_KEY;
    const prevCtrl = process.env.BOXFAB_CONTROL_URL;
    const prevRackId = process.env.BOXFAB_RACK_ID;
    delete process.env.BOXFAB_RACK_URL;
    delete process.env.BOXFAB_API_KEY;
    delete process.env.BOXFAB_CONTROL_URL;
    delete process.env.BOXFAB_RACK_ID;

    let discoveryCalls = 0;
    const rackCalls: string[] = [];

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      const headers = new Headers(init?.headers);
      expect(headers.get("Authorization")).toBe("Bearer fab_live_disc");

      if (url === "https://api.boxfab.io/v1/racks") {
        discoveryCalls += 1;
        return jsonResp(200, {
          tenant_id: "ten_1",
          default_rack_id: "us-west1",
          default_rack_url: "https://us-west1.boxfab.dev",
          racks: [
            {
              rack_id: "us-west1",
              endpoint_domain: "us-west1.boxfab.dev",
              rack_url: "https://us-west1.boxfab.dev",
              connected: true,
            },
            {
              rack_id: "eu-central-1",
              endpoint_url: "https://eu-central-1.boxfab.dev",
              connected: true,
            },
          ],
        });
      }
      rackCalls.push(url);
      if (url.endsWith("/healthz")) {
        return jsonResp(200, { status: "ok" });
      }
      throw new Error(`unexpected ${url}`);
    };

    try {
      // Zero-friction default: apiKey alone auto-discovers via https://api.boxfab.io/v1/racks
      // ONCE across concurrent calls.
      const client = new BoxFabClient({
        apiKey: "fab_live_disc",
        fetch: mockFetch,
      });
      expect(client.controlUrl).toBe(DEFAULT_CONTROL_URL);
      const res = await Promise.all([client.healthz(), client.healthz(), client.healthz()]);
      expect(res).toEqual([{ status: "ok" }, { status: "ok" }, { status: "ok" }]);
      expect(discoveryCalls).toBe(1);
      expect(client.rackUrl).toBe("https://us-west1.boxfab.dev");
      expect(client.rackId).toBe("us-west1");
      expect(rackCalls).toEqual([
        "https://us-west1.boxfab.dev/healthz",
        "https://us-west1.boxfab.dev/healthz",
        "https://us-west1.boxfab.dev/healthz",
      ]);

      // Env-only BOXFAB_API_KEY also auto-discovers via https://api.boxfab.io.
      discoveryCalls = 0;
      rackCalls.length = 0;
      process.env.BOXFAB_API_KEY = "fab_live_disc";
      const envClient = new BoxFabClient({ fetch: mockFetch });
      expect(envClient.controlUrl).toBe(DEFAULT_CONTROL_URL);
      expect(await envClient.healthz()).toEqual({ status: "ok" });
      expect(discoveryCalls).toBe(1);

      // Explicit rackUrl bypasses control-plane discovery completely.
      discoveryCalls = 0;
      rackCalls.length = 0;
      const directClient = new BoxFabClient({
        rackUrl: "https://us-west1.boxfab.dev",
        fetch: mockFetch,
      });
      expect(directClient.controlUrl).toBeUndefined();
      expect(await directClient.healthz()).toEqual({ status: "ok" });
      expect(discoveryCalls).toBe(0);
      expect(rackCalls).toEqual(["https://us-west1.boxfab.dev/healthz"]);
      delete process.env.BOXFAB_API_KEY;

      // Specific rackId selects matching rack (and /v1 suffix on controlUrl does not duplicate).
      discoveryCalls = 0;
      rackCalls.length = 0;
      const euClient = new BoxFabClient({
        apiKey: "fab_live_disc",
        controlUrl: "https://api.boxfab.io/v1",
        rackId: "eu-central-1",
        fetch: mockFetch,
      });
      expect(await euClient.healthz()).toEqual({ status: "ok" });
      expect(discoveryCalls).toBe(1);
      expect(euClient.rackUrl).toBe("https://eu-central-1.boxfab.dev");

      // Unknown rackId throws BoxFabConfigError.
      const badRackClient = new BoxFabClient({
        apiKey: "fab_live_disc",
        controlUrl: "https://api.boxfab.io",
        rackId: "ap-south-1",
        fetch: mockFetch,
      });
      await expect(badRackClient.healthz()).rejects.toBeInstanceOf(BoxFabConfigError);
    } finally {
      if (prevUrl !== undefined) process.env.BOXFAB_RACK_URL = prevUrl;
      if (prevKey !== undefined) process.env.BOXFAB_API_KEY = prevKey;
      if (prevCtrl !== undefined) process.env.BOXFAB_CONTROL_URL = prevCtrl;
      if (prevRackId !== undefined) process.env.BOXFAB_RACK_ID = prevRackId;
    }
  });
});

describe("Sandbox effective egress policy", () => {
  test("preserves egress on create, get, list, and refresh, and returns null when omitted or null", async () => {
    const expectedEgress: EgressConfig = {
      preset: "ai_apis",
      allow_domains: ["api.example.com"],
    };

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();

      if (url.pathname === "/v1/sandboxes" && method === "POST") {
        return jsonResp(
          201,
          sampleSandbox({ sandbox_id: "sb-egress", egress: expectedEgress }),
        );
      }
      if (url.pathname === "/v1/sandboxes/sb-egress" && method === "GET") {
        return jsonResp(
          200,
          sampleSandbox({ sandbox_id: "sb-egress", egress: expectedEgress }),
        );
      }
      if (url.pathname === "/v1/sandboxes/sb-omitted" && method === "GET") {
        return jsonResp(200, sampleSandbox({ sandbox_id: "sb-omitted" }));
      }
      if (url.pathname === "/v1/sandboxes/sb-null" && method === "GET") {
        return jsonResp(200, sampleSandbox({ sandbox_id: "sb-null", egress: null }));
      }
      if (url.pathname === "/v1/sandboxes" && method === "GET") {
        return jsonResp(200, {
          sandboxes: [
            sampleSandbox({ sandbox_id: "sb-egress", egress: expectedEgress }),
            sampleSandbox({ sandbox_id: "sb-omitted" }),
            sampleSandbox({ sandbox_id: "sb-null", egress: null }),
          ],
        });
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    const created = await client.sandboxes.create({
      template: "base",
      egress: expectedEgress,
    });
    expect(created.egress).toEqual(expectedEgress);
    expect(created.data.egress).toEqual(expectedEgress);

    await created.refresh();
    expect(created.egress).toEqual(expectedEgress);

    const fetched = await client.sandboxes.get("sb-egress");
    expect(fetched.egress).toEqual(expectedEgress);

    const omitted = await client.sandboxes.get("sb-omitted");
    expect(omitted.egress).toBeNull();
    expect(omitted.data.egress).toBeUndefined();

    const nulled = await client.sandboxes.get("sb-null");
    expect(nulled.egress).toBeNull();
    expect(nulled.data.egress).toBeNull();

    const listed = await client.sandboxes.list();
    expect(listed.map((s) => s.egress)).toEqual([expectedEgress, null, null]);
  });
});

describe("Template default compute parameters", () => {
  test("forwards compute defaults on build/startBuild/helpers only when defined and parses Template response fields", async () => {
    const recorded: Array<{ path: string; body: Record<string, unknown> }> = [];
    const sizedTemplate = sampleTemplate({
      template_id: "tpl_sized",
      name: "sized",
      default_vcpu: 4,
      default_mem_mib: 4096,
      max_vcpu: 16,
      max_mem_mib: 65536,
    });
    const plainTemplate = sampleTemplate({
      template_id: "tpl_plain",
      name: "plain",
    });

    const mockFetch = async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      const method = (init?.method ?? "GET").toUpperCase();
      const body =
        typeof init?.body === "string"
          ? (JSON.parse(init.body) as Record<string, unknown>)
          : undefined;

      if (url.pathname === "/v1/templates" && method === "GET") {
        return jsonResp(200, { templates: [sizedTemplate, plainTemplate] });
      }
      if (url.pathname === "/v1/templates/build" && method === "POST" && body) {
        recorded.push({ path: url.pathname, body });
        return jsonResp(201, body.name === "sized" ? sizedTemplate : plainTemplate);
      }
      if (url.pathname === "/v1/templates/builds" && method === "POST" && body) {
        recorded.push({ path: url.pathname, body });
        const name = String(body.name);
        return jsonResp(202, sampleBuild({ build_id: `bld_${name}`, template_name: name }));
      }
      throw new Error(`unexpected ${method} ${url.pathname}`);
    };

    const client = new BoxFabClient({
      rackUrl: "https://us-west1.boxfab.dev",
      apiKey: "fab_live_ts",
      fetch: mockFetch,
    });

    // POST /v1/templates/build with all 4 compute defaults.
    const builtSized: Template = await client.templates.build({
      name: "sized",
      source: { source_type: "oci_image", oci_image_ref: "python:3.12-slim" },
      default_vcpu: 4,
      default_mem_mib: 4096,
      max_vcpu: 16,
      max_mem_mib: 65536,
    });
    expect(builtSized.default_vcpu).toBe(4);
    expect(builtSized.default_mem_mib).toBe(4096);
    expect(builtSized.max_vcpu).toBe(16);
    expect(builtSized.max_mem_mib).toBe(65536);
    expect(recorded.at(-1)).toEqual({
      path: "/v1/templates/build",
      body: {
        name: "sized",
        source_type: "oci_image",
        oci_image_ref: "python:3.12-slim",
        wait_for_warm_snapshot: false,
        visibility: "private",
        default_vcpu: 4,
        default_mem_mib: 4096,
        max_vcpu: 16,
        max_mem_mib: 65536,
      },
    });

    // POST /v1/templates/build without compute defaults omits all 4 keys.
    const builtPlain: Template = await client.templates.build({
      name: "plain",
      source: { source_type: "oci_image", oci_image_ref: "debian:13-slim" },
    });
    expect(builtPlain.default_vcpu).toBeUndefined();
    expect(builtPlain.default_mem_mib).toBeUndefined();
    expect(builtPlain.max_vcpu).toBeUndefined();
    expect(builtPlain.max_mem_mib).toBeUndefined();
    expect(recorded.at(-1)?.body).toEqual({
      name: "plain",
      source_type: "oci_image",
      oci_image_ref: "debian:13-slim",
      wait_for_warm_snapshot: false,
      visibility: "private",
    });

    // POST /v1/templates/builds with partial compute defaults includes only defined fields.
    await client.templates.startBuild({
      name: "partial",
      source: { source_type: "dockerfile", dockerfile: "FROM debian:13-slim\n" },
      default_vcpu: 2,
      max_mem_mib: 16384,
    });
    expect(recorded.at(-1)).toEqual({
      path: "/v1/templates/builds",
      body: {
        name: "partial",
        source_type: "dockerfile",
        dockerfile: "FROM debian:13-slim\n",
        wait_for_warm_snapshot: false,
        visibility: "private",
        default_vcpu: 2,
        max_mem_mib: 16384,
      },
    });

    // Convenience builders forward compute defaults cleanly.
    await client.templates.buildFromDockerfile({
      name: "df-sized",
      dockerfile: "FROM node:22-slim\n",
      default_vcpu: 4,
      default_mem_mib: 2048,
      wait: false,
    });
    expect(recorded.at(-1)?.body.default_vcpu).toBe(4);
    expect(recorded.at(-1)?.body.default_mem_mib).toBe(2048);
    expect("max_vcpu" in (recorded.at(-1)?.body ?? {})).toBe(false);
    expect("max_mem_mib" in (recorded.at(-1)?.body ?? {})).toBe(false);

    await client.templates.buildFromOci({
      name: "oci-sized",
      oci_image_ref: "node:22-slim",
      max_vcpu: 12,
      max_mem_mib: 32768,
      wait: false,
    });
    expect(recorded.at(-1)?.body.max_vcpu).toBe(12);
    expect(recorded.at(-1)?.body.max_mem_mib).toBe(32768);
    expect("default_vcpu" in (recorded.at(-1)?.body ?? {})).toBe(false);

    await client.templates.buildFromDeclarative({
      name: "decl-sized",
      declarative: { base_image: "debian:13-slim" },
      default_vcpu: 6,
      default_mem_mib: 8192,
      max_vcpu: 24,
      max_mem_mib: 65536,
      wait: false,
    });
    expect(recorded.at(-1)?.body.default_vcpu).toBe(6);
    expect(recorded.at(-1)?.body.default_mem_mib).toBe(8192);
    expect(recorded.at(-1)?.body.max_vcpu).toBe(24);
    expect(recorded.at(-1)?.body.max_mem_mib).toBe(65536);

    // GET /v1/templates preserves compute defaults when present and leaves undefined when omitted.
    const listed = await client.templates.list();
    expect(listed[0]?.default_vcpu).toBe(4);
    expect(listed[0]?.default_mem_mib).toBe(4096);
    expect(listed[0]?.max_vcpu).toBe(16);
    expect(listed[0]?.max_mem_mib).toBe(65536);
    expect(listed[1]?.default_vcpu).toBeUndefined();
    expect(listed[1]?.default_mem_mib).toBeUndefined();
    expect(listed[1]?.max_vcpu).toBeUndefined();
    expect(listed[1]?.max_mem_mib).toBeUndefined();
  });
});
