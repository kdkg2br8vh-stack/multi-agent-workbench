# -*- coding: utf-8 -*-
r"""wb_mcp_client.py —— 多agent协作工作台 · 轻量 MCP JSON-RPC 2.0 客户端（仅 Python 标准库）

用途：给 GenericMcpAdapter 提供统一 MCP 客户端，同时支持两种传输：
  - stdio：拉起 MCP server 子进程（必须带 CREATE_NO_WINDOW），stdin 写 JSON-RPC 行，
           后台线程读 stdout 按 id 分发响应；支持 env/cwd/args。
  - Streamable HTTP：POST JSON-RPC + 自定义 headers；兼容 application/json 与
           text/event-stream（SSE `data:` 行）两种响应，采集 Mcp-Session-Id。

实现的方法：initialize / tools/list / tools/call（另有 ping 与 notifications/initialized）。

纪律：
  - 所有 subprocess.Popen 均带 CREATE_NO_WINDOW，不弹黑框；
  - stdio 子进程后台读线程 daemon 化，close() 优雅 terminate + 兜底 kill；
  - 请求 id 单调递增，超时有界，响应里 error 一律抛 McpError；
  - 不依赖任何第三方包（无 mcp / httpx），纯标准库。
"""
from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.request
from typing import Any


class McpError(RuntimeError):
    """MCP 客户端统一异常（传输失败 / 协议错误 / 超时）。"""


def _creation_flags() -> int:
    return getattr(subprocess, "CREATE_NO_WINDOW", 0)


# --------------------------------------------------------------------------- 基础
class _McpTransport:
    """传输抽象：start()/send()/close()。send 发一条完整 JSON-RPC 并返回 result dict。"""

    def start(self) -> None:
        raise NotImplementedError

    def send(self, method: str, params: dict | None = None, timeout: float | None = None) -> dict:
        raise NotImplementedError

    def notify(self, method: str, params: dict | None = None) -> None:
        """发通知（无 id、无响应）。默认降级为 send 并忽略结果。"""
        try:
            self.send(method, params)
        except Exception:
            pass

    def close(self) -> None:
        pass


# --------------------------------------------------------------------------- stdio
class StdioMcpTransport(_McpTransport):
    """stdio 传输：拉起子进程，JSON-RPC 行协议，后台线程按 id 分发响应。"""

    def __init__(
        self,
        command: str,
        args: list | None = None,
        env: dict | None = None,
        cwd: str | None = None,
        timeout_s: float = 30.0,
    ):
        if not command:
            raise McpError("stdio command required")
        self.command = command
        self.args = [str(x) for x in (args or [])]
        self.env = env
        self.cwd = cwd
        self.timeout_s = float(timeout_s)
        self._proc: subprocess.Popen | None = None
        self._lock = threading.Lock()
        self._seq = 0
        self._pending: dict[int, dict] = {}
        self._reader: threading.Thread | None = None
        self._alive = False
        self._stderr_tail: list[str] = []
        self._closed = False

    def _next_id(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def start(self) -> None:
        if self._alive and self._proc and self._proc.poll() is None:
            return
        run_env = None
        if self.env:
            run_env = dict(os.environ)
            run_env.update({str(k): str(v) for k, v in self.env.items()})
        argv = [self.command] + self.args
        try:
            self._proc = subprocess.Popen(
                argv,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=run_env,
                cwd=self.cwd,
                creationflags=_creation_flags(),
            )
        except Exception as e:
            raise McpError("stdio spawn failed: %s" % e)
        self._alive = True
        self._reader = threading.Thread(target=self._read_loop, daemon=True, name="mcp-stdio-reader")
        self._reader.start()
        err_reader = threading.Thread(target=self._stderr_loop, daemon=True, name="mcp-stdio-stderr")
        err_reader.start()

    def _stderr_loop(self) -> None:
        p = self._proc
        try:
            if p and p.stderr:
                for line in p.stderr:
                    try:
                        self._stderr_tail.append(line.decode("utf-8", errors="replace").rstrip())
                    except Exception:
                        pass
                    if len(self._stderr_tail) > 50:
                        self._stderr_tail.pop(0)
        except Exception:
            pass

    def _read_loop(self) -> None:
        p = self._proc
        try:
            if not p or not p.stdout:
                return
            for raw in p.stdout:
                line = raw.decode("utf-8", errors="replace").strip() if isinstance(raw, bytes) else str(raw).strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except Exception:
                    continue
                if not isinstance(msg, dict):
                    continue
                mid = msg.get("id")
                if mid is None:
                    continue  # 通知类消息忽略
                with self._lock:
                    slot = self._pending.pop(int(mid), None)
                if slot:
                    slot["msg"] = msg
                    slot["event"].set()
        except Exception:
            pass
        finally:
            self._alive = False
            # 进程退出：唤醒所有在途请求，避免死等
            with self._lock:
                slots = list(self._pending.values())
                self._pending.clear()
            for slot in slots:
                slot["msg"] = {"error": {"code": -1, "message": "stdio_eof"}}
                slot["event"].set()

    def send(self, method: str, params: dict | None = None, timeout: float | None = None) -> dict:
        self.start()
        if not self._proc or not self._proc.stdin or not self._alive:
            raise McpError("stdio process not alive")
        rid = self._next_id()
        event = threading.Event()
        slot = {"event": event, "msg": None}
        with self._lock:
            self._pending[rid] = slot
        payload = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            payload["params"] = params
        try:
            line = json.dumps(payload, ensure_ascii=False) + "\n"
            self._proc.stdin.write(line.encode("utf-8"))
            self._proc.stdin.flush()
        except Exception as e:
            with self._lock:
                self._pending.pop(rid, None)
            raise McpError("stdio write failed: %s" % e)
        tmo = float(timeout) if timeout else self.timeout_s
        if not event.wait(tmo):
            with self._lock:
                self._pending.pop(rid, None)
            raise McpError("stdio timeout after %.1fs: %s" % (tmo, method))
        msg = slot["msg"] or {}
        if not isinstance(msg, dict):
            raise McpError("invalid JSON-RPC response: expected object, got %s" % type(msg).__name__)
        if msg.get("error"):
            raise McpError("JSON-RPC error: %s" % json.dumps(msg["error"], ensure_ascii=False)[:300])
        if "result" not in msg and "error" not in msg:
            raise McpError("invalid JSON-RPC response: missing result/error (id=%s)" % rid)
        result = msg.get("result")
        return result if isinstance(result, dict) else {}

    def notify(self, method: str, params: dict | None = None) -> None:
        self.start()
        if not self._proc or not self._proc.stdin or not self._alive:
            return
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        try:
            self._proc.stdin.write((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
            self._proc.stdin.flush()
        except Exception:
            pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._alive = False
        p = self._proc
        try:
            if p and p.poll() is None:
                try:
                    if p.stdin:
                        p.stdin.close()
                except Exception:
                    pass
                try:
                    p.terminate()
                    p.wait(timeout=3)
                except Exception:
                    try:
                        p.kill()
                    except Exception:
                        pass
        except Exception:
            pass

    def stderr_tail(self, n: int = 20) -> list[str]:
        return list(self._stderr_tail[-n:])


# --------------------------------------------------------------------------- HTTP
class HttpMcpTransport(_McpTransport):
    """Streamable HTTP 传输：POST JSON-RPC + 自定义 headers，兼容 JSON 与 SSE 响应。"""

    def __init__(
        self,
        url: str,
        headers: dict | None = None,
        timeout_s: float = 30.0,
    ):
        if not url:
            raise McpError("http url required")
        self.url = url
        self.headers = {str(k): str(v) for k, v in (headers or {}).items()}
        self.timeout_s = float(timeout_s)
        self._seq = 0
        self._lock = threading.Lock()
        self._session_id: str | None = None

    def _next_id(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def start(self) -> None:
        return  # HTTP 无状态，无需预先建连

    def _post(self, payload: dict, timeout: float) -> tuple[str, str]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "User-Agent": "woek-mcp-client/0.1",
        }
        headers.update(self.headers)
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        req = urllib.request.Request(self.url, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
                if sid:
                    self._session_id = sid
                ctype = resp.headers.get("Content-Type", "")
                body = resp.read().decode("utf-8", errors="replace")
                return ctype, body
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            raise McpError("http %d: %s" % (e.code, body[:300]))
        except Exception as e:
            raise McpError("http post failed: %s" % e)

    def send(self, method: str, params: dict | None = None, timeout: float | None = None) -> dict:
        rid = self._next_id()
        payload = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            payload["params"] = params
        tmo = float(timeout) if timeout else self.timeout_s
        ctype, body = self._post(payload, tmo)
        msg = self._validate_envelope(self._parse_response(ctype, body, rid), rid)
        if msg.get("error"):
            raise McpError("JSON-RPC error: %s" % json.dumps(msg["error"], ensure_ascii=False)[:300])
        result = msg.get("result")
        return result if isinstance(result, dict) else {}

    @staticmethod
    def _validate_envelope(msg, rid=None) -> dict:
        """JSON-RPC 响应信封校验：必须为 dict 且至少含 result 或 error 键。"""
        if not isinstance(msg, dict):
            raise McpError("invalid JSON-RPC response: expected object, got %s" % type(msg).__name__)
        if "result" not in msg and "error" not in msg:
            got_id = msg.get("id") if msg.get("id") is not None else rid
            raise McpError("invalid JSON-RPC response: missing result/error (id=%s)" % got_id)
        return msg

    def _parse_response(self, ctype: str, body: str, rid: int) -> dict:
        if "text/event-stream" in ctype.lower():
            # SSE：逐行找 `data:`，解析其中的 JSON-RPC 响应，匹配 id
            for line in body.splitlines():
                line = line.strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if not data or data == "[DONE]":
                    continue
                try:
                    msg = json.loads(data)
                except Exception:
                    continue
                if isinstance(msg, dict) and (msg.get("id") == rid or msg.get("result") is not None or msg.get("error") is not None):
                    return self._validate_envelope(msg, rid)
            raise McpError("SSE response missing matching id=%s" % rid)
        # 默认按 JSON 解析（兼容 BOM / 前后空白）
        txt = body.strip().lstrip("\ufeff")
        if not txt:
            raise McpError("invalid JSON-RPC response: empty body (id=%s)" % rid)
        try:
            msg = json.loads(txt)
        except Exception:
            raise McpError("http response not JSON: %s" % body[:200])
        if isinstance(msg, list):  # 批量响应
            for m in msg:
                if isinstance(m, dict) and m.get("id") == rid:
                    return self._validate_envelope(m, rid)
            raise McpError("JSON-RPC batch response missing id=%s" % rid)
        return self._validate_envelope(msg, rid)

    def notify(self, method: str, params: dict | None = None) -> None:
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        try:
            self._post(payload, min(float(self.timeout_s), 5.0))
        except Exception:
            pass  # notifications/initialized 无响应体，部分 server 直接断开，忽略

    def close(self) -> None:
        self._session_id = None


# --------------------------------------------------------------------------- 客户端
class McpClient:
    """MCP 客户端：封装 initialize / tools/list / tools/call 的标准握手与调用。"""

    PROTOCOL_VERSION = "2024-11-05"

    def __init__(self, transport: _McpTransport, client_name: str = "woek-workbench", client_version: str = "0.1"):
        self.transport = transport
        self.client_name = client_name
        self.client_version = client_version
        self._lock = threading.Lock()
        self._initialized = False
        self._server_info: dict = {}
        self._capabilities: dict = {}

    def initialize(self, timeout: float | None = None) -> dict:
        result = self.transport.send(
            "initialize",
            {
                "protocolVersion": self.PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": self.client_name, "version": self.client_version},
            },
            timeout=timeout,
        )
        with self._lock:
            self._initialized = True
            self._server_info = result.get("serverInfo") or {}
            self._capabilities = result.get("capabilities") or {}
        # MCP 规范：客户端需回一条 initialized 通知
        self.transport.notify("notifications/initialized", {})
        return result

    def list_tools(self, timeout: float | None = None) -> list:
        self._ensure_init(timeout)
        result = self.transport.send("tools/list", {}, timeout=timeout)
        tools = result.get("tools")
        return tools if isinstance(tools, list) else []

    def call_tool(self, name: str, arguments: dict | None = None, timeout: float | None = None) -> dict:
        """返回 {content[], structuredContent|None, is_error}；content 已拼成 text。"""
        self._ensure_init(timeout)
        result = self.transport.send(
            "tools/call",
            {"name": name, "arguments": arguments or {}},
            timeout=timeout,
        )
        content = result.get("content")
        if not isinstance(content, list):
            content = []
        texts = []
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                texts.append(str(item.get("text") or ""))
            elif isinstance(item, str):
                texts.append(item)
        return {
            "content": content,
            "text": "\n".join(texts),
            "structured": result.get("structuredContent"),
            "is_error": bool(result.get("isError")),
            "raw": result,
        }

    def ping(self, timeout: float | None = None) -> bool:
        try:
            self.transport.send("ping", {}, timeout=timeout)
            return True
        except Exception:
            return False

    def _ensure_init(self, timeout: float | None = None) -> None:
        with self._lock:
            if self._initialized:
                return
        self.initialize(timeout=timeout)

    @property
    def initialized(self) -> bool:
        return bool(self._initialized)

    @property
    def server_info(self) -> dict:
        return dict(self._server_info)

    @property
    def capabilities(self) -> dict:
        return dict(self._capabilities)

    def close(self) -> None:
        try:
            self.transport.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- 工厂
def make_stdio_client(
    command: str,
    args: list | None = None,
    env: dict | None = None,
    cwd: str | None = None,
    timeout_s: float = 30.0,
    **client_kw,
) -> McpClient:
    return McpClient(StdioMcpTransport(command, args=args, env=env, cwd=cwd, timeout_s=timeout_s), **client_kw)


def make_http_client(url: str, headers: dict | None = None, timeout_s: float = 30.0, **client_kw) -> McpClient:
    return McpClient(HttpMcpTransport(url, headers=headers, timeout_s=timeout_s), **client_kw)
