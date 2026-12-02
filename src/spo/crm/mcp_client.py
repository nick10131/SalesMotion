"""MCP client wrapper with a per-caller tool allowlist.

The agent gets a READ-ONLY client; workflow activities get a client that may also write. Every tool call
is traced and failures surface as exceptions (Temporal retries them; the agent degrades gracefully).
"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from mcp import Client

from spo.common.telemetry import span
from spo.crm.mcp_server import READ_TOOLS, WRITE_TOOLS


class ToolNotAllowed(PermissionError):
    pass


class McpToolError(RuntimeError):
    pass


class CrmToolSession:
    def __init__(self, client: Client, allowed: frozenset[str]):
        self._client = client
        self._allowed = allowed

    async def call(self, tool: str, **args: Any) -> Any:
        if tool not in self._allowed:
            raise ToolNotAllowed(f"tool '{tool}' is not permitted for this caller")
        with span("mcp.call_tool", tool=tool):
            res = await self._client.call_tool(tool, args)
        text = "".join(getattr(c, "text", "") for c in res.content)
        if res.is_error:
            raise McpToolError(f"{tool} failed: {text}")
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return {"text": text}


class CrmToolClient:
    """`target` is either an MCP URL (streamable HTTP) or an in-process MCPServer instance."""

    def __init__(self, target: Any, *, allow_writes: bool = False):
        self.target = target
        self.allowed = READ_TOOLS | WRITE_TOOLS if allow_writes else READ_TOOLS

    @asynccontextmanager
    async def session(self) -> AsyncIterator[CrmToolSession]:
        async with Client(self.target) as c:
            yield CrmToolSession(c, self.allowed)


_inproc_server = None


def default_crm_target(url: str | None) -> Any:
    """Use the remote MCP server if configured, else a process-wide in-process server (dev/tests)."""
    global _inproc_server
    if url:
        return url
    if _inproc_server is None:
        from spo.crm.mcp_server import build_crm_server

        _inproc_server = build_crm_server()
    return _inproc_server


def set_inproc_server(server: Any) -> None:
    global _inproc_server
    _inproc_server = server
