"""Interactive WebSocket PTY client for `WS /v1/sandboxes/{id}/terminal`."""

from __future__ import annotations

import asyncio
import base64
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import websockets
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosed

from ._transport import build_ws_terminal_url
from .errors import BoxFabTerminalError, BoxFabTransportError

TerminalAuthMode = Literal["first_frame", "header"]


@dataclass(frozen=True, slots=True)
class TerminalEvent:
    """Typed server event emitted by `/v1/sandboxes/{id}/terminal`."""

    type: Literal["output", "exit", "error"]
    data: bytes = b""
    exit_code: int | None = None
    message: str | None = None

    @property
    def text(self) -> str:
        return self.data.decode("utf-8", errors="replace")


class AsyncTerminalSession:
    """Async context manager wrapping a live interactive PTY over WebSocket."""

    def __init__(
        self,
        *,
        rack_url: str,
        api_key: str,
        sandbox_id: str,
        cols: int = 80,
        rows: int = 24,
        cmd: Sequence[str] | None = None,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        auth_mode: TerminalAuthMode = "first_frame",
        open_timeout: float = 15.0,
        rack_url_resolver: Callable[[], Awaitable[str]] | None = None,
    ) -> None:
        self._rack_url = rack_url
        self._rack_url_resolver = rack_url_resolver
        self._api_key = api_key
        self._sandbox_id = sandbox_id
        self._cols = max(1, cols)
        self._rows = max(1, rows)
        self._cmd = list(cmd) if cmd is not None else []
        self._cwd = cwd
        self._env = dict(env) if env is not None else {}
        self._auth_mode = auth_mode
        self._open_timeout = open_timeout
        self._ws: ClientConnection | None = None
        self.ready_cols: int = self._cols
        self.ready_rows: int = self._rows

    async def connect(self) -> AsyncTerminalSession:
        rack_url = self._rack_url
        if not rack_url and self._rack_url_resolver is not None:
            rack_url = await self._rack_url_resolver()
            self._rack_url = rack_url
        url = build_ws_terminal_url(
            rack_url,
            self._sandbox_id,
            cols=self._cols if self._auth_mode == "header" else None,
            rows=self._rows if self._auth_mode == "header" else None,
        )
        headers: dict[str, str] = {}
        if self._auth_mode == "header":
            headers["Authorization"] = f"Bearer {self._api_key}"

        try:
            ws = await websockets.connect(
                url,
                additional_headers=headers or None,
                open_timeout=self._open_timeout,
            )
        except Exception as exc:
            raise BoxFabTransportError(f"failed to connect terminal WebSocket: {exc}") from exc

        self._ws = ws
        try:
            if self._auth_mode == "first_frame":
                auth_frame: dict[str, Any] = {
                    "type": "auth",
                    "token": self._api_key,
                    "cols": self._cols,
                    "rows": self._rows,
                    "cmd": self._cmd,
                    "env": self._env,
                }
                if self._cwd is not None:
                    auth_frame["cwd"] = self._cwd
                await ws.send(json.dumps(auth_frame))

            try:
                raw_ready = await asyncio.wait_for(ws.recv(), timeout=self._open_timeout)
            except TimeoutError as exc:
                raise BoxFabTransportError(
                    f"terminal WebSocket handshake timed out after {self._open_timeout}s"
                ) from exc
            if not isinstance(raw_ready, str):
                raise BoxFabTerminalError("expected JSON text ready frame from terminal server")
            ready = json.loads(raw_ready)
            frame_type = ready.get("type")
            if frame_type == "error":
                raise BoxFabTerminalError(str(ready.get("message", "terminal auth error")))
            if frame_type != "ready":
                raise BoxFabTerminalError(f"unexpected initial terminal frame: {ready!r}")
            self.ready_cols = int(ready.get("cols", self._cols))
            self.ready_rows = int(ready.get("rows", self._rows))
        except Exception:
            await self.close()
            raise

        return self

    async def send_input(self, data: str | bytes) -> None:
        ws = self._require_ws()
        raw = data.encode("utf-8") if isinstance(data, str) else data
        frame = {"type": "input", "data_b64": base64.b64encode(raw).decode("ascii")}
        await ws.send(json.dumps(frame))

    async def resize(self, cols: int, rows: int) -> None:
        ws = self._require_ws()
        frame = {"type": "resize", "cols": max(1, cols), "rows": max(1, rows)}
        await ws.send(json.dumps(frame))

    async def recv(self) -> TerminalEvent | None:
        """Receive the next terminal event, or None if the WebSocket closed cleanly."""
        ws = self._require_ws()
        try:
            raw = await ws.recv()
        except ConnectionClosed:
            return None
        if not isinstance(raw, str):
            raise BoxFabTerminalError("received non-text frame from terminal server")
        parsed = json.loads(raw)
        frame_type = parsed.get("type")
        if frame_type == "output":
            raw_b64 = str(parsed.get("data_b64", ""))
            return TerminalEvent(type="output", data=base64.b64decode(raw_b64.encode("ascii")))
        if frame_type == "exit":
            return TerminalEvent(type="exit", exit_code=int(parsed.get("exit_code", 0)))
        if frame_type == "error":
            return TerminalEvent(type="error", message=str(parsed.get("message", "terminal error")))
        raise BoxFabTerminalError(f"unknown terminal server frame: {parsed!r}")

    def __aiter__(self) -> AsyncIterator[TerminalEvent]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[TerminalEvent]:
        while True:
            event = await self.recv()
            if event is None:
                return
            yield event
            if event.type in ("exit", "error"):
                return

    async def close(self) -> None:
        if self._ws is not None:
            ws = self._ws
            self._ws = None
            await ws.close()

    async def __aenter__(self) -> AsyncTerminalSession:
        return await self.connect()

    async def __aexit__(self, *_exc: Any) -> None:
        await self.close()

    def _require_ws(self) -> ClientConnection:
        if self._ws is None:
            raise BoxFabTerminalError("terminal session is not connected")
        return self._ws
