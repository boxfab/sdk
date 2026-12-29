# BoxFab SDK (`boxfab-sdk` & `@boxfab/sdk`)

Official **Python** (`boxfab-sdk`) and **TypeScript** (`@boxfab/sdk`) SDKs for **BoxFab** — bare-metal microVM sandboxes built for AI agents, code execution, and high-throughput workloads.

- **Sub-second warm boots & `<100 ms` memory-snapshot forking:** Boot isolated hardware microVMs on bare metal, persist live RAM + disk snapshots replicated across rack workers, and fork up to 32 parallel agent branches in milliseconds.
- **Built-in stateful Code Interpreter:** Execute stateful Python, TypeScript, JavaScript, and Bash via `sbx.code_interpreter` / `sbx.codeInterpreter` with streaming stdout/stderr, isolated contexts, and rich MIME outputs (`text`, `html`, `png`, `svg`, `json`, `data`).
- **Live vertical scaling without restart:** Resize CPU and RAM live on running sandboxes up to `32+ vCPU` / `64+ GiB RAM` without restarting processes, or schedule on dedicated bare-metal host pools.
- **Zero-secret guest RAM:** Bind credentials with host-side secret injection so real API tokens are attached at the host egress proxy only for allowlisted hosts and never enter guest VM memory.
- **Curated AI & package egress firewalls:** Enforce least-privilege outbound policies per sandbox (`deny`, `packages`, `ai_apis`, `web`, `open`) plus explicit domain allowlists.
- **Standard Dockerfile & OCI templates:** Build custom environments directly from standard `Dockerfile`s, OCI images, or declarative specs with real-time SSE build log streaming — no proprietary template DSL.
- **Zero control-plane hot path:** Start with just `BOXFAB_API_KEY` (one-time rack discovery via `https://api.boxfab.io`), then talk directly to your rack data plane over HTTPS/JSON, SSE, and WebSocket PTY. Also available via BoxFab's **hosted OAuth 2.1 MCP server** for instant agent tool integration.

## Packages

| Package | Registry | Directory | Runtime Requirements |
|---|---|---|---|
| `boxfab-sdk` | [PyPI](https://pypi.org/project/boxfab-sdk/) | [`python/`](./python/) | Python `>=3.12`, `httpx`, `websockets` (sync `BoxFabClient` + async `AsyncBoxFabClient`) |
| `@boxfab/sdk` | [npm](https://www.npmjs.com/package/@boxfab/sdk) | [`typescript/`](./typescript/) | Zero runtime dependencies — Web `fetch`, `ReadableStream`, `WebSocket` (Bun `>=1.4`, Node `>=22`, browsers) |

## Quickstart — Python

```bash
pip install boxfab-sdk
# or
uv add boxfab-sdk
export BOXFAB_API_KEY="fab_live_..."
```

```python
from boxfab_sdk import BoxFabClient, ComputeSpec, EgressConfig, SecretBinding

# Zero-friction setup: uses BOXFAB_API_KEY and auto-discovers your rack once via https://api.boxfab.io.
# Pass rack_url="https://us-west-1.boxfab.dev" (or BOXFAB_RACK_URL) to bypass discovery completely.
with BoxFabClient() as client:
    # 1. Run stateful Python + rich outputs with the built-in Code Interpreter helper
    with client.sandboxes.create(
        template="code-interpreter-python",
        egress=EgressConfig(preset="ai_apis"),
        secrets=[
            SecretBinding(
                env_var="OPENAI_API_KEY",
                secret_ref="openai_prod",
                allowed_hosts=["api.openai.com"],
                header_name="Authorization",
            )
        ],
    ) as sbx:
        res = sbx.code_interpreter.run_code(
            """
            import pandas as pd
            df = pd.DataFrame({"metric": [12, 18, 24]})
            print("rows:", len(df))
            df["metric"].sum().item()
            """
        )
        print(res.logs.stdout)  # ['rows: 3\n']
        print(res.text)         # '54'

    # 2. Build a custom template from a standard Dockerfile with live SSE build logs
    build = client.templates.build_from_dockerfile(
        "py-agent",
        """
        FROM python:3.12-slim
        RUN pip install --no-cache-dir httpx pydantic
        """,
        ready_command="python3 --version",
        on_log=lambda line: print(f"[{line.stage}] {line.line}"),
    )

    # 3. Live vertical scale without restart, capture a memory snapshot, and fork in <100 ms
    with client.sandboxes.create(
        template=build.template_id or "py-agent",
        compute=ComputeSpec(vcpu_milli=4000, max_vcpus=32, mem_mib=4096, max_mem_mib=65536),
        egress=EgressConfig(preset="ai_apis", allow_domains=["api.github.com"]),
    ) as sbx:
        sbx.scale(target_vcpu_milli=16000, target_mem_mib=32768, sync_guest_cpus=True)
        snap = sbx.create_snapshot(name="warm-py-agent", memory=True)

        forked = sbx.fork(count=2, branch_env_overrides=[{"BRANCH": "a"}, {"BRANCH": "b"}])
        for branch in forked.branches:
            print(branch.sandbox_id, branch.exec("echo $BRANCH").stdout.strip())
            branch.destroy()

    # 4. Launch fresh sandboxes directly from the persisted memory snapshot
    with client.sandboxes.create(template="warm-py-agent") as restored:
        print("Restored from snapshot:", restored.sandbox_id, "on host:", restored.host_id)
    client.snapshots.delete(snap.snapshot_id)
```

Asynchronous usage (`AsyncBoxFabClient`) mirrors every method with `await` / `async with`, plus interactive WebSocket PTY sessions via `async with sbx.terminal(cols=120, rows=40) as term:`.

## Quickstart — TypeScript

```bash
bun add @boxfab/sdk
# or
npm install @boxfab/sdk
export BOXFAB_API_KEY="fab_live_..."
```

```ts
import { BoxFabClient } from "@boxfab/sdk";

// Uses BOXFAB_API_KEY and auto-discovers your rack once via https://api.boxfab.io.
// Pass { rackUrl: "https://us-west-1.boxfab.dev" } (or BOXFAB_RACK_URL) to bypass discovery.
const client = new BoxFabClient();

// 1. Run stateful TypeScript / JavaScript / Python via the built-in Code Interpreter helper
const interpreter = await client.sandboxes.create({
  template: "code-interpreter-js",
  egress: { preset: "ai_apis" },
  secrets: [
    {
      env_var: "ANTHROPIC_API_KEY",
      secret_ref: "anthropic_prod",
      allowed_hosts: ["api.anthropic.com"],
      header_name: "x-api-key",
    },
  ],
});

try {
  const result = await interpreter.codeInterpreter.runCode(
    `
    const scores: number[] = [14, 21, 7];
    console.log("count:", scores.length);
    scores.reduce((a, b) => a + b, 0)
    `,
    { language: "typescript" },
  );
  console.log(result.logs.stdout, result.text); // ["count: 3\n"] "42"
} finally {
  await interpreter.destroy();
}

// 2. Build a custom template from a standard Dockerfile with real-time SSE logs
const build = await client.templates.buildFromDockerfile({
  name: "ts-agent",
  dockerfile: `
    FROM node:22-slim
    RUN npm install -g tsx
  `,
  ready_command: "node --version",
  onLog: (line) => console.log(`[${line.stage}] ${line.line}`),
});

// 3. Live scale, snapshot, and fork parallel branches in <100 ms
const sbx = await client.sandboxes.create({
  template: build.template_id ?? "ts-agent",
  compute: { vcpu_milli: 4000, max_vcpus: 32, mem_mib: 4096, max_mem_mib: 65536 },
  egress: { preset: "ai_apis", allow_domains: ["api.github.com"] },
});

try {
  await sbx.scale({ target_vcpu_milli: 16000, target_mem_mib: 32768, sync_guest_cpus: true });
  const snap = await sbx.createSnapshot({ name: "warm-ts-agent", memory: true });

  const forked = await sbx.fork({
    count: 2,
    branch_env_overrides: [{ BRANCH: "a" }, { BRANCH: "b" }],
  });
  for (const branch of forked.branches) {
    console.log(branch.sandboxId, (await branch.exec("echo $BRANCH")).stdout.trim());
    await branch.destroy();
  }

  console.log("Captured snapshot:", snap.snapshot_id);
} finally {
  await sbx.destroy();
}

const restored = await client.sandboxes.create({ template: "warm-ts-agent" });
await restored.destroy();
await client.snapshots.delete("warm-ts-agent");
```

## Documentation

- [BoxFab Documentation](https://docs.boxfab.io) — guides, API reference, templates, and hosted OAuth 2.1 MCP setup.
- [`python/README.md`](./python/README.md) — Python SDK (`boxfab-sdk`) guide and reference.
- [`typescript/README.md`](./typescript/README.md) — TypeScript SDK (`@boxfab/sdk`) guide and reference.
- [GitHub Repository](https://github.com/boxfab/sdk) — source code, issues, and releases.
