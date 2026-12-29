# @boxfab/sdk (TypeScript)

Official TypeScript SDK for **BoxFab** — bare-metal microVM sandboxes engineered for AI agents, stateful code execution, and high-density compute.

Zero runtime dependencies — built exclusively on Web standard `fetch`, `ReadableStream`, and `WebSocket` (works in Bun `>=1.4`, Node `>=22`, edge runtimes, and browsers). Set `BOXFAB_API_KEY` to start immediately: the SDK discovers your leased rack once via `https://api.boxfab.io`, then sends every sandbox, template, snapshot, and code-execution call straight to your rack data plane.

## Installation

```bash
bun add @boxfab/sdk
# or
npm install @boxfab/sdk
```

## Key Capabilities

- **Sub-Second Warm Boots & `<100 ms` Memory-Snapshot Forking:** Boot hardware-isolated bare-metal microVMs, capture live RAM + disk snapshots replicated across rack workers, and fork up to 32 parallel agent branches in milliseconds.
- **Built-In Stateful Code Interpreter (`sbx.codeInterpreter`):** Execute stateful TypeScript, JavaScript, Python, and Bash with automatic port `49999` routing, streaming stdout/stderr callbacks, isolated contexts, and rich MIME outputs (`text`, `html`, `png`, `svg`, `json`, `data`).
- **Live Vertical Scaling Without Restart:** Adjust `vcpu_milli` and `mem_mib` live on running sandboxes up to `32+ vCPU` / `64+ GiB RAM` without restarting processes, or schedule on dedicated bare-metal host pools (`placement: "dedicated"`).
- **Zero-Secret Guest RAM:** Bind credentials with `secrets` so real API keys are injected at the host-side egress proxy only for allowlisted hosts and never enter guest VM memory.
- **Curated AI & Package Egress Firewalls:** Per-sandbox `deny` / `packages` / `ai_apis` / `web` / `open` presets (`ai_apis` permits 22 curated package registries plus 5 default frontier AI API endpoints on HTTPS `:443` — `api.openai.com`, `api.anthropic.com`, `generativelanguage.googleapis.com`, `aiplatform.googleapis.com`, `api.mistral.ai` — operator-editable in Console) plus explicit domain allowlists.
- **Standard Dockerfile & OCI Templates:** Build directly from standard `Dockerfile`s, OCI images, or declarative specs with real-time SSE log streaming and persistent build history.
- **Zero-Sidecar Telemetry, Logs & Interactive PTY:** Read live host-side telemetry and logs, or attach interactive WebSocket PTY sessions (`await sbx.terminal()`).

## Quickstart (`BOXFAB_API_KEY` Only)

```ts
import { BoxFabClient } from "@boxfab/sdk";

// Reads BOXFAB_API_KEY and discovers your rack once via https://api.boxfab.io.
// Pass { rackUrl: "https://us-west-1.boxfab.dev" } (or BOXFAB_RACK_URL) to skip discovery.
const client = new BoxFabClient();

const sbx = await client.sandboxes.create({
  template: "code-interpreter-js",
  compute: { vcpu_milli: 2000, max_vcpus: 16, mem_mib: 2048, max_mem_mib: 32768 },
  egress: { preset: "ai_apis" },
  secrets: [
    {
      env_var: "OPENAI_API_KEY",
      secret_ref: "openai_prod",
      allowed_hosts: ["api.openai.com"],
      header_name: "Authorization",
    },
  ],
});

try {
  // Stateful execution on :49999 with automatic port resolution & caching
  const ctx = await sbx.codeInterpreter.createContext({
    language: "typescript",
    cwd: "/workspace",
  });
  await sbx.codeInterpreter.runCode("const factor = 21;", { contextId: ctx.id });
  const result = await sbx.codeInterpreter.runCode("console.log('ready'); factor * 2", {
    contextId: ctx.id,
  });
  console.log(result.logs.stdout, result.text); // ["ready\n"] "42"
  await sbx.codeInterpreter.destroyContext(ctx.id);

  // Live vertical scaling without restarting the sandbox
  await sbx.scale({ target_vcpu_milli: 8000, target_mem_mib: 16384, sync_guest_cpus: true });

  // Fork into parallel branches in <100 ms
  const forked = await sbx.fork({
    count: 2,
    branch_env_overrides: [{ ROLE: "planner" }, { ROLE: "coder" }],
  });
  for (const branch of forked.branches) {
    console.log(branch.sandboxId, (await branch.exec("echo $ROLE")).stdout.trim());
    await branch.destroy();
  }
} finally {
  await sbx.destroy();
}
```

## Standard Dockerfile, OCI & Declarative Template Builds

```ts
import { BoxFabClient } from "@boxfab/sdk";

const client = new BoxFabClient();

// Build directly from a standard Dockerfile with real-time SSE log streaming
const dfBuild = await client.templates.buildFromDockerfile({
  name: "ts-worker",
  dockerfile: `
    FROM node:22-slim
    RUN npm install -g tsx
  `,
  ready_command: "node --version",
  onLog: (line) => console.log(`[${line.stage}] ${line.line}`),
});

// Pull an OCI image directly
const ociBuild = await client.templates.buildFromOci({
  name: "py312-slim",
  oci_image_ref: "python:3.12-slim",
  onLog: (line) => console.log(`[${line.stage}] ${line.line}`),
});

// Or declare packages without writing a Dockerfile
const declBuild = await client.templates.buildFromDeclarative({
  name: "web-agent",
  declarative: {
    base_image: "debian:13-slim",
    apt_packages: ["git", "curl"],
    npm_packages: ["tsx"],
    run_commands: ["mkdir -p /workspace"],
  },
  onLog: (line) => console.log(`[${line.stage}] ${line.line}`),
});

// Start non-blocking and stream/wait separately
const started = await client.templates.buildFromOci({
  name: "bg-img",
  oci_image_ref: "debian:13-slim",
  wait: false,
});
const finished = await client.templates.waitForBuild(started.build_id, {
  onLog: (line) => console.log(line.line),
});
```

Failed builds throw `BoxFabBuildError` (with `.build`, `.buildId`, `.buildError`) by default; pass `{ throwOnFailure: false }` to inspect the failed `TemplateBuild` directly.

## Reusable Memory & Disk Snapshots

```ts
const sbx = await client.sandboxes.create({
  template: "ts-worker",
  compute: { vcpu_milli: 4000, max_vcpus: 16, mem_mib: 4096, max_mem_mib: 32768 },
});

await sbx.exec("node /workspace/warm-cache.mjs");

// Live memory + disk snapshot (source sandbox remains running)
const memSnap = await sbx.createSnapshot({ name: "cache-ready", memory: true });

// Or disk-only snapshot
const diskSnap = await sbx.createSnapshot({ name: "cache-disk", memory: false });

await sbx.destroy();

// Launch a fresh sandbox from the snapshot after the source sandbox is destroyed
const restored = await client.sandboxes.create({ template: "cache-ready" });
console.log("Restored on host:", restored.hostId);
await restored.destroy();

await client.snapshots.delete(memSnap.snapshot_id);
await client.snapshots.delete("cache-disk");
```

## Resources

- [BoxFab Documentation](https://docs.boxfab.io) — guides, templates, egress presets, and hosted OAuth 2.1 MCP.
- [GitHub Repository](https://github.com/boxfab/sdk) — source code and issue tracker.
