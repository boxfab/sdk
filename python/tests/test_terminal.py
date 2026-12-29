"""WebSocket interactive PTY terminal tests against a local mock BoxFab rack WS server."""

from __future__ import annotations

import base64
import json
from typing import Any

import pytest
import websockets
from websockets.asyncio.server import ServerConnection

from boxfab_sdk import AsyncBoxFabClient, BoxFabTerminalError


@pytest.mark.asyncio
async def test_terminal_first_frame_auth_input_resize_and_exit() -> None:
    received_frames: list[dict[str, Any]] = []

    async def server_handler(ws: ServerConnection) -> None:
        raw_auth = await ws.recv()
        assert isinstance(raw_auth, str)
        auth = json.loads(raw_auth)
        received_frames.append(auth)
        assert auth["type"] == "auth"
        assert auth["token"] == "fab_live_ws_test"
        assert auth["cols"] == 100
        assert auth["rows"] == 30
        assert auth["cmd"] == ["/bin/bash"]

        await ws.send(
            json.dumps({"type": "ready", "sandbox_id": "sb-ws1", "cols": 100, "rows": 30})
        )
        await ws.send(
            json.dumps({"type": "output", "data_b64": base64.b64encode(b"$ ").decode("ascii")})
        )

        async for raw in ws:
            assert isinstance(raw, str)
            frame = json.loads(raw)
            received_frames.append(frame)
            if frame["type"] == "resize":
                msg = f"resized:{frame['cols']}x{frame['rows']}\n".encode()
                await ws.send(
                    json.dumps(
                        {"type": "output", "data_b64": base64.b64encode(msg).decode("ascii")}
                    )
                )
            elif frame["type"] == "input":
                data = base64.b64decode(frame["data_b64"])
                await ws.send(
                    json.dumps(
                        {"type": "output", "data_b64": base64.b64encode(data).decode("ascii")}
                    )
                )
                if b"exit" in data:
                    await ws.send(json.dumps({"type": "exit", "exit_code": 0}))
                    return

    async with websockets.serve(server_handler, "127.0.0.1", 0) as server:
        sock = next(iter(server.sockets))
        port = sock.getsockname()[1]

        async with AsyncBoxFabClient(
            rack_url=f"http://127.0.0.1:{port}",
            api_key="fab_live_ws_test",
        ) as client:
            from boxfab_sdk import ComputeSpec, SandboxData
            from boxfab_sdk.client import AsyncSandbox

            sbx = AsyncSandbox(
                client,
                SandboxData(
                    sandbox_id="sb-ws1",
                    template="base",
                    state="running",
                    host_id="worker-01",
                    requested_compute=ComputeSpec(
                        vcpu_milli=2000, max_vcpus=4, mem_mib=512, max_mem_mib=4096, disk_mib=10240
                    ),
                    actual_plugged_mem_mib=512,
                    placement="shared",
                    created_at_unix=1,
                    expires_at_unix=301,
                    base_url="http://127.0.0.1",
                ),
            )

            async with sbx.terminal(cols=100, rows=30, cmd=["/bin/bash"]) as term:
                assert term.ready_cols == 100
                assert term.ready_rows == 30

                prompt = await term.recv()
                assert prompt is not None and prompt.text == "$ "

                await term.resize(132, 42)
                resized = await term.recv()
                assert resized is not None and resized.text == "resized:132x42\n"

                await term.send_input("exit\n")
                events = [ev async for ev in term]
                assert events[0].type == "output" and events[0].text == "exit\n"
                assert events[1].type == "exit" and events[1].exit_code == 0


@pytest.mark.asyncio
async def test_terminal_header_auth_and_error_frame() -> None:
    seen_auth_header: list[str | None] = []

    async def server_handler(ws: ServerConnection) -> None:
        seen_auth_header.append(ws.request.headers.get("Authorization") if ws.request else None)
        await ws.send(json.dumps({"type": "error", "message": "sandbox not found"}))
        await ws.close()

    async with websockets.serve(server_handler, "127.0.0.1", 0) as server:
        sock = next(iter(server.sockets))
        port = sock.getsockname()[1]

        async with AsyncBoxFabClient(
            rack_url=f"http://127.0.0.1:{port}",
            api_key="fab_live_hdr",
        ) as client:
            from boxfab_sdk import ComputeSpec, SandboxData
            from boxfab_sdk.client import AsyncSandbox

            sbx = AsyncSandbox(
                client,
                SandboxData(
                    sandbox_id="sb-missing",
                    template="base",
                    state="running",
                    host_id="worker-02",
                    requested_compute=ComputeSpec(
                        vcpu_milli=2000, max_vcpus=4, mem_mib=512, max_mem_mib=4096, disk_mib=10240
                    ),
                    actual_plugged_mem_mib=512,
                    placement="shared",
                    created_at_unix=1,
                    expires_at_unix=301,
                    base_url="http://127.0.0.1",
                ),
            )

            with pytest.raises(BoxFabTerminalError, match="sandbox not found"):
                async with sbx.terminal(auth_mode="header"):
                    pass

            assert seen_auth_header == ["Bearer fab_live_hdr"]
