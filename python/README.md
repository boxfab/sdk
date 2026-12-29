# boxfab-sdk (Python)

Official Python SDK for **BoxFab** — bare-metal microVM sandboxes engineered for AI agents, stateful code execution, and high-density compute.

Includes both synchronous (`BoxFabClient`) and asynchronous (`AsyncBoxFabClient`) clients. Set `BOXFAB_API_KEY` to get started in seconds: the SDK resolves your leased rack once via `https://api.boxfab.io`, then routes every sandbox, template, snapshot, and code-interpreter call directly to the rack data plane.

## Installation

```bash
pip install boxfab-sdk
# or
uv add boxfab-sdk
```

Requires Python `>=3.12`.

## Key Capabilities

- **Sub-Second Warm Boots & `<100 ms` Memory-Snapshot Forking:** Boot hardware-isolated bare-metal microVMs, capture live RAM + disk snapshots replicated across rack workers, and fork up to 32 parallel agent branches in milliseconds.
- **Built-In Stateful Code Interpreter (`sbx.code_interpreter`):** Run stateful Python, TypeScript, JavaScript, and Bash with automatic port `49999` routing, streaming stdout/stderr callbacks, isolated contexts, and rich MIME outputs (`text`, `html`, `png`, `svg`, `json`, `data`).
- **Live Vertical Scaling Without Restart:** Adjust `vcpu_milli` and `mem_mib` live on running sandboxes up to `32+ vCPU` / `64+ GiB RAM` without restarting processes, or target dedicated bare-metal host pools (`placement="dedicated"`).
- **Zero-Secret Guest RAM:** Bind credentials via `SecretBinding` so real API keys are injected at the host-side egress proxy only for allowlisted hosts and never enter guest VM memory.
- **Curated AI & Package Egress Firewalls:** Per-sandbox `deny` / `packages` / `ai_apis` / `web` / `open` presets (`ai_apis` permits 22 curated package registries plus 5 default frontier AI API endpoints on HTTPS `:443` — `api.openai.com`, `api.anthropic.com`, `generativelanguage.googleapis.com`, `aiplatform.googleapis.com`, `api.mistral.ai` — operator-editable in Console) plus explicit domain allowlists.
- **Standard Dockerfile & OCI Templates:** Build directly from standard `Dockerfile`s, OCI images, or declarative specs with real-time SSE log streaming and persistent build history.
- **Zero-Sidecar Telemetry, Logs & Interactive PTY:** Read live host-side telemetry and logs, or attach interactive WebSocket PTY sessions (`async with sbx.terminal() as term:`).

## Quickstart (`BOXFAB_API_KEY` Only)

```python
from boxfab_sdk import BoxFabClient, ComputeSpec, EgressConfig, SecretBinding

# Reads BOXFAB_API_KEY and discovers your rack once via https://api.boxfab.io.
# Pass rack_url="https://us-west-1.boxfab.dev" (or BOXFAB_RACK_URL) to skip discovery.
with BoxFabClient() as client:
    with client.sandboxes.create(
        template="code-interpreter-python",
        compute=ComputeSpec(vcpu_milli=2000, max_vcpus=16, mem_mib=2048, max_mem_mib=32768),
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
        # Stateful execution on :49999 with automatic port resolution & caching
        ctx = sbx.code_interpreter.create_context(language="python", cwd="/workspace")
        sbx.code_interpreter.run_code("x = 21", context_id=ctx.id)
        result = sbx.code_interpreter.run_code("print('computed'); x * 2", context_id=ctx.id)
        print(result.logs.stdout, result.text)  # ['computed\n'] '42'
        sbx.code_interpreter.destroy_context(ctx.id)

        # Live vertical scaling without restarting the sandbox
        sbx.scale(target_vcpu_milli=8000, target_mem_mib=16384, sync_guest_cpus=True)

        # Fork into parallel branches in <100 ms
        forked = sbx.fork(count=2, branch_env_overrides=[{"ROLE": "planner"}, {"ROLE": "coder"}])
        for branch in forked.branches:
            print(branch.sandbox_id, branch.exec("echo $ROLE").stdout.strip())
            branch.destroy()
```

## Standard Dockerfile, OCI & Declarative Template Builds

```python
from pathlib import Path
from boxfab_sdk import BoxFabClient

with BoxFabClient() as client:
    # Build from a standard Dockerfile string or pathlib.Path with live SSE logs
    df_build = client.templates.build_from_dockerfile(
        "data-worker",
        Path("Dockerfile"),
        ready_command="python3 --version",
        on_log=lambda line: print(f"[{line.stage}] {line.line}"),
    )

    # Pull an OCI image directly
    oci_build = client.templates.build_from_oci(
        "py312-slim",
        "python:3.12-slim",
        on_log=lambda line: print(f"[{line.stage}] {line.line}"),
    )

    # Or declare packages without writing a Dockerfile
    decl_build = client.templates.build_from_declarative(
        "web-agent",
        base_image="debian:13-slim",
        apt_packages=["git", "curl"],
        pip_packages=["httpx", "fastapi"],
        run_commands=["mkdir -p /workspace"],
        on_log=lambda line: print(f"[{line.stage}] {line.line}"),
    )

    # Start non-blocking and stream/wait later
    started = client.templates.build_from_oci("bg-img", "node:22-slim", wait=False)
    finished = client.templates.wait_for_build(started.build_id, on_log=lambda l: print(l.line))
```

Failed builds raise `BoxFabBuildError` (carrying `.build`, `.build_id`, `.error`) by default; pass `raise_on_failure=False` to inspect the failed `TemplateBuild` directly.

## Reusable Memory & Disk Snapshots

```python
with BoxFabClient() as client:
    with client.sandboxes.create("data-worker") as sbx:
        sbx.exec("python3 /workspace/preload_model.py")

        # Live RAM + disk snapshot (source sandbox stays running)
        mem_snap = sbx.create_snapshot(name="model-ready", memory=True)

        # Or disk-only snapshot
        disk_snap = sbx.create_snapshot(name="model-disk", memory=False)

    # Snapshots survive source sandbox destruction and replicate across rack workers
    with client.sandboxes.create(template="model-ready") as restored:
        print("Instant restore on host:", restored.host_id)

    client.snapshots.delete(mem_snap.snapshot_id)
    client.snapshots.delete("model-disk")
```

## Async Client & Interactive PTY

```python
import asyncio
from boxfab_sdk import AsyncBoxFabClient

async def main() -> None:
    async with AsyncBoxFabClient() as client:
        async with await client.sandboxes.create("code-interpreter-python") as sbx:
            res = await sbx.code_interpreter.run_code("sum(range(101))")
            print("Result:", res.text)

            async with sbx.terminal(cols=120, rows=40) as term:
                await term.send_input("uname -a\nexit\n")
                async for ev in term:
                    if ev.type == "output" and ev.text:
                        print(ev.text, end="")

asyncio.run(main())
```

## Resources

- [BoxFab Documentation](https://docs.boxfab.io) — guides, templates, egress presets, and hosted OAuth 2.1 MCP.
- [GitHub Repository](https://github.com/boxfab/sdk) — source code and issue tracker.
