# -*- coding: utf-8 -*-
"""workbench.adapters.mcp —— Generic MCP (stdio / Streamable HTTP) adapter."""
from __future__ import annotations

import hashlib
import json
import os
import threading
import time

from workbench.adapters.base import AgentAdapter, build_dispatch_text, now_iso, parse_receipt
from workbench.adapters.cdp import build_natural_dispatch_text
from workbench.adapters.mcp_client import McpError

class GenericMcpAdapter(AgentAdapter):
    """T-20261222-006：通用 MCP 执行者适配器（stdio / Streamable HTTP）。

    配置：
      transport   'stdio' | 'http'
      stdio:      command / args / env / cwd
      http:       url / headers
      tool_name   接活工具名（health 会核对它存在）
      prompt_arg 该工具接收派活正文的入参字段名（默认 'prompt'）
      extra_args 额外固定入参 dict（会合并进 arguments，prompt_arg 优先）
      timeout_s  RPC 超时

    send 在后台守护线程异步 tools/call，用 dispatch_id 记录状态，绝不阻塞调度器；
    probe_busy 反映在途调用；poll 复用 parse_receipt 解析回执；list_tools 供接入向导发现工具与 schema。
    """

    def __init__(
        self,
        transport: str = "stdio",
        command: str | None = None,
        args: list | None = None,
        env: dict | None = None,
        cwd: str | None = None,
        url: str | None = None,
        headers: dict | None = None,
        tool_name: str = "submit_task",
        prompt_arg: str = "prompt",
        extra_args: dict | None = None,
        timeout_s: float = 30.0,
        id: str = "generic-mcp",
        name: str = "通用 MCP 执行者",
        channel: str = "generic-mcp",
        text_style: str = "structured",
    ):
        self.id = id
        self.name = name
        self.channel = channel
        self.transport = str(transport or "stdio").strip().lower()
        self.command = command
        self.args = args
        self.env = env
        self.cwd = cwd
        self.url = url
        self.headers = headers
        self.tool_name = tool_name
        self.prompt_arg = prompt_arg
        self.extra_args = dict(extra_args or {})
        self.timeout_s = float(timeout_s)
        self.text_style = text_style
        self._client = None
        self._client_lock = threading.Lock()
        self._calls: dict[str, dict] = {}
        self._calls_lock = threading.Lock()

    # ---- client ----
    def _get_client(self):
        with self._client_lock:
            if self._client is None:
                from workbench.adapters.mcp_client import make_stdio_client, make_http_client
                if self.transport == "http":
                    if not self.url:
                        raise RuntimeError("http transport requires url")
                    self._client = make_http_client(self.url, headers=self.headers, timeout_s=self.timeout_s)
                elif self.transport == "stdio":
                    if not self.command:
                        raise RuntimeError("stdio transport requires command")
                    self._client = make_stdio_client(
                        self.command, args=self.args, env=self.env, cwd=self.cwd, timeout_s=self.timeout_s)
                else:
                    raise RuntimeError("unknown transport: %s" % self.transport)
            return self._client

    def list_tools(self) -> dict:
        """接入向导用：返回 {ok, tools:[{name, description, inputSchema}], tool_name, tool_found}。"""
        try:
            tools = self._get_client().list_tools(timeout=self.timeout_s)
        except Exception as e:
            return {"ok": False, "error": "list_tools failed: %s" % e, "tools": [], "tool_name": self.tool_name}
        found = any(isinstance(t, dict) and t.get("name") == self.tool_name for t in tools)
        return {"ok": True, "tools": tools, "tool_name": self.tool_name, "tool_found": found}

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        try:
            client = self._get_client()
            if not getattr(client, "initialized", False):
                client.initialize(timeout=self.timeout_s)
            tools = client.list_tools(timeout=self.timeout_s)
        except Exception as e:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "mcp connect failed: %s" % e,
                    "transport": self.transport, "implemented": True}
        names = [t.get("name") for t in tools if isinstance(t, dict)]
        target = next((t for t in tools if isinstance(t, dict) and t.get("name") == self.tool_name), None)
        ok = target is not None
        detail = ("ok (server=%s, tools=%d, target=%s)" % (
            str(client.server_info.get("name") or "?"), len(tools), self.tool_name)) if ok else (
            "tool '%s' not found (tools=%s)" % (self.tool_name, names))
        return {"ok": ok, "latency_ms": int((time.time() - t0) * 1000), "detail": detail,
                "transport": self.transport, "implemented": True,
                "server_info": client.server_info, "tools": names, "tool_schema": target}

    def probe_busy(self) -> bool:
        with self._calls_lock:
            return any(str(c.get("state")) == "running" for c in self._calls.values())

    def cursor(self) -> str:
        with self._calls_lock:
            done = sum(1 for c in self._calls.values() if str(c.get("state")) == "done")
            running = sum(1 for c in self._calls.values() if str(c.get("state")) == "running")
        return "mcp|%d|%d|%s" % (done, running, self.id)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = (build_dispatch_text(task, anchor) if self.text_style == "structured"
                else build_natural_dispatch_text(task, anchor))
        arguments = dict(self.extra_args)
        arguments[self.prompt_arg] = text
        with self._calls_lock:
            self._calls[dispatch_id] = {"state": "running", "sent_at": now_iso(), "result": None, "error": None}

        def _worker():
            try:
                result = self._get_client().call_tool(self.tool_name, arguments, timeout=self.timeout_s)
                if result.get("is_error"):
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": result,
                            "error": str(result.get("text") or "tool returned isError")[:300],
                        }
                else:
                    with self._calls_lock:
                        self._calls[dispatch_id] = {"state": "done", "sent_at": now_iso(), "result": result, "error": None}
            except Exception as e:
                with self._calls_lock:
                    self._calls[dispatch_id] = {"state": "error", "sent_at": now_iso(), "result": None, "error": str(e)[:300]}

        threading.Thread(target=_worker, daemon=True, name="mcp-send-%s" % dispatch_id[:12]).start()
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(),
                "status": "dispatched", "async": True, "tool": self.tool_name,
                "arguments": sorted(arguments.keys())}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        with self._calls_lock:
            state = dict(self._calls.get(dispatch_id) or {})
        st = state.get("state")
        if st == "done":
            result = state.get("result") or {}
            raw = str(result.get("text") or "")
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": now_iso(), "matched_by": "mcp_async_call",
            }
        if st == "error":
            return {"state": "error", "detail": state.get("error") or "mcp call error"}
        return {"state": "running", "detail": "mcp tool call in flight"}

    def close(self) -> None:
        with self._client_lock:
            c = self._client
            self._client = None
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
