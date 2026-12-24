# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import os
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from workbench.adapters import MockAdapter, RECEIPT_END, RECEIPT_START, UnimplementedAdapter
from workbench.core import Core

TMP_DIRS: list[str] = []


def mk_tmp(prefix: str = "wb_selftest_") -> str:
    d = tempfile.mkdtemp(prefix=prefix)
    TMP_DIRS.append(d)
    return d


def make_core(mock: MockAdapter | None = None, **kw):
    d = mk_tmp()
    if mock is None:
        mock = MockAdapter("agent-3")
    adapters = {
        "agent-3": mock,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0, **kw)
    return d, core, mock


def receipt_text(task_id: str, artifacts: str = "D:/a.txt, D:/b.txt", verify: str = "自测通过 12/12") -> str:
    return (
        "已完成。\n---WORKBENCH-RECEIPT---\n"
        "task_id: %s\nstatus: done\nartifacts: %s\nverify: %s\n---END-RECEIPT---" % (task_id, artifacts, verify)
    )


def _start_mock_coord_server(handler_fn):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _reply(self, status, obj):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            try:
                status, obj = handler_fn("GET", self.path, None, dict(self.headers))
            except Exception as e:  # noqa: BLE001
                status, obj = 500, {"error": str(e)}
            self._reply(status, obj)

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(n) if n else b"{}"
            try:
                body = json.loads(raw.decode("utf-8"))
            except Exception:
                body = {}
            try:
                status, obj = handler_fn("POST", self.path, body, dict(self.headers))
            except Exception as e:  # noqa: BLE001
                status, obj = 500, {"error": str(e)}
            self._reply(status, obj)

    srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
    srv.daemon_threads = True
    th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True)
    th.start()
    return srv, "http://127.0.0.1:%d" % srv.server_address[1]


def _http_json_mock(state):
    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "mock-http-json", "model": "none"}
        if method == "POST" and path == "/plan":
            state["calls"].append(body)
            if body.get("protocol") != "woek-coordinator/1":
                return 400, {"error": "bad protocol"}
            goal = body.get("goal") or ""
            clar = body.get("clarifications")
            if "需要澄清" in goal and not clar:
                return 200, {"summary": "", "questions": ["归档时是否保留原始压缩包作为冷备？"],
                             "thread_id": "hj-thread-1", "tasks": []}
            if clar:
                if body.get("thread_id") != "hj-thread-1":
                    return 200, {"summary": "", "questions": ["thread_id 未续接，请重新回答"],
                                 "thread_id": "hj-thread-1"}
                return 200, {"summary": "http-json 澄清后草案：2 条串联", "thread_id": "hj-thread-1", "tasks": [
                    {"temp_id": "t1", "title": "盘点资料包", "brief": "盘点并生成 files.json",
                     "acceptance": ["files.json 存在"], "assignee": "agent-1", "deps": [], "priority": 1},
                    {"temp_id": "t2", "title": "归档并出报告", "brief": "依赖 t1",
                     "acceptance": ["报告存在"], "assignee": "agent-3", "deps": ["t1"], "priority": 0},
                ]}
            return 200, {"summary": "http-json 草案：2 条串联", "thread_id": "hj-thread-1", "tasks": [
                {"temp_id": "t1", "title": "http-json 步骤一", "brief": "b1", "acceptance": ["a1"],
                 "assignee": "agent-1", "deps": [], "priority": 0},
                {"temp_id": "t2", "title": "http-json 步骤二", "brief": "b2", "acceptance": ["a2"],
                 "assignee": "agent-3", "deps": ["t1"], "priority": 0},
            ]}
        return 404, {"error": "not found"}
    return handler


def _openai_mock(state):
    def handler(method, path, body, headers):
        if method == "GET" and path.endswith("/models"):
            return 200, {"object": "list", "data": [{"id": "mock-gpt", "object": "model"}]}
        if method == "POST" and path.endswith("/chat/completions"):
            state["calls"].append(body)
            msgs = body.get("messages") or []
            last_user = ""
            for m in reversed(msgs):
                if m.get("role") == "user":
                    last_user = str(m.get("content") or "")
                    break
            if "需要澄清" in last_user and "操作员回答" not in last_user:
                content = json.dumps({"summary": "", "questions": ["要汇总哪些天？"],
                                      "thread_id": "oai-thread-1"}, ensure_ascii=False)
            elif "需要澄清" in last_user:
                content = json.dumps({"summary": "openai 澄清后草案", "thread_id": "oai-thread-1", "tasks": [
                    {"temp_id": "t1", "title": "openai 澄清步骤一", "brief": "b", "acceptance": ["a"],
                     "assignee": "agent-2", "deps": [], "priority": 0}]}, ensure_ascii=False)
            else:
                content = json.dumps({"summary": "openai 草案：2 条串联", "thread_id": "oai-thread-1", "tasks": [
                    {"temp_id": "t1", "title": "openai 步骤一", "brief": "b1", "acceptance": ["a1"],
                     "assignee": "agent-2", "deps": [], "priority": 0},
                    {"temp_id": "t2", "title": "openai 步骤二", "brief": "b2", "acceptance": ["a2"],
                     "assignee": "agent-3", "deps": ["t1"], "priority": 0},
                ]}, ensure_ascii=False)
            return 200, {"id": "chatcmpl-mock", "object": "chat.completion", "model": "mock-gpt",
                         "choices": [{"index": 0, "message": {"role": "assistant", "content": content},
                                      "finish_reason": "stop"}], "usage": {}}
        return 404, {"error": "not found"}
    return handler
