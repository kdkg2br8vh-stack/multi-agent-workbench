# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from workbench.adapters import (
    DSHAdapter,
    GenericCdpAdapter,
    GenericCliAdapter,
    GenericMcpAdapter,
    MockAdapter,
    NiziAdapter,
    RECEIPT_END,
    RECEIPT_START,
    UnimplementedAdapter,
    WorkBuddyCdpAdapter,
    build_dispatch_text,
    build_natural_dispatch_text,
    filter_cdp_targets,
    parse_receipt,
)
from workbench.config import (
    AGENTS,
    BUILTIN_AGENT_IDS,
    DEFAULT_PROJECT_ID,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    REPO_ROOT,
)
from workbench.coordinators import make_coordinator
from workbench.core import Core
from workbench.memory import wiki as wb_memory
from workbench.models import WorkbenchError
from workbench.server.http_server import Scheduler, WBHandler, WBHTTPServer, build_server
HERE = str(REPO_ROOT)
from tests.helpers import TMP_DIRS, _http_json_mock, _openai_mock, _start_mock_coord_server, make_core, mk_tmp, receipt_text


def test_http_api_sse():
    d = mk_tmp()
    mock = MockAdapter("agent-3")
    adapters = {
        "agent-3": mock,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    srv = build_server(core, "127.0.0.1", 0)
    port = srv.server_address[1]
    base = "http://127.0.0.1:%d" % port
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    sched = Scheduler(core, interval=0.05)
    sched.start()

    def req(method, path, body=None):
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        r = urllib.request.Request(base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json; charset=utf-8"})
        try:
            with urllib.request.urlopen(r, timeout=10) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw}

    try:
        code, h = req("GET", "/health")
        assert code == 200 and h["ok"] is True and h["service"] == "woek-workbench"
        assert h["db"]["journal_mode"].lower() == "wal"
        assert h["bridges"]["agent-3"]["ok"] is True and h["bridges"]["agent-1"]["ok"] is False
        assert h["coordinator"]["active"] == "manual" and h["coordinator"]["ok"] is True

        # SSE 订阅（先连上，再触发事件）
        sse_events = []
        sse_connected = threading.Event()

        def sse_reader():
            try:
                with urllib.request.urlopen(base + "/api/events", timeout=30) as r:
                    sse_connected.set()
                    for raw in r:
                        line = raw.decode("utf-8", errors="replace").strip()
                        if line.startswith("data: "):
                            try:
                                sse_events.append(json.loads(line[6:]))
                            except Exception:
                                pass
            except Exception:
                pass

        threading.Thread(target=sse_reader, daemon=True).start()
        sse_connected.wait(3)

        # 建卡 → 调度器自动派发 → mock 回执 → 验收
        code, t = req("POST", "/api/tasks", {"title": "HTTP任务", "acceptance": ["a"], "assignee": "agent-3"})
        assert code == 201 and t["status"] == "queued"
        tid = t["id"]
        deadline = time.time() + 5
        while time.time() < deadline and len(mock.sent) < 1:
            time.sleep(0.05)
        assert len(mock.sent) == 1, "scheduler did not dispatch"
        mock.set_reply(mock.sent[0]["dispatch_id"], receipt_text(tid, "D:/http.txt", "HTTP 验证通过"))
        deadline = time.time() + 5
        while time.time() < deadline:
            code, tt = req("GET", "/api/tasks/" + tid)
            if tt.get("status") == "needs_review":
                break
            time.sleep(0.05)
        assert tt["status"] == "needs_review", tt
        code, rv = req("POST", "/api/review/" + tid, {"decision": "accept", "notes": "ok"})
        assert code == 200 and rv["task"]["status"] == "done"

        # board
        code, board = req("GET", "/api/board")
        assert code == 200 and any(x["id"] == tid for x in board["tasks"])
        assert board["active_coordinator"] == "manual" and "agent-3" in board["agents"]
        assert board["agents"]["agent-3"]["online"] is True

        # 方案：确认闸依赖闭包（HTTP 409）
        code, plan = req("POST", "/api/plans/request", {"goal": "http plan", "tasks": [
            {"temp_id": "t1", "title": "P1", "acceptance": ["a"], "assignee": ""},
            {"temp_id": "t2", "title": "P2", "acceptance": ["a"], "assignee": "agent-3", "deps": ["t1"]},
        ]})
        assert code == 200 and plan["state"] == "proposed", (code, plan)
        code, err = req("POST", "/api/plans/%s/confirm" % plan["id"], {"selected": ["t2"]})
        assert code == 409 and err.get("error") == "dependency_closure_violation", (code, err)
        code, okc = req("POST", "/api/plans/%s/confirm" % plan["id"], {"selected": ["t1", "t2"]})
        assert code == 200 and okc["plan"]["state"] == "approved" and len(okc["tasks"]) == 2, (code, okc)

        # 协调者切换（未实现槽位 → 503）
        code, sw = req("PUT", "/api/coordinators/active", {"id": "mcp"})
        assert code == 200 and sw["active"] == "mcp" and sw["coordinator"]["health"]["ok"] is False
        code, err = req("POST", "/api/plans/request", {"goal": "x", "tasks": [
            {"temp_id": "t1", "title": "P1", "acceptance": ["a"], "assignee": "agent-3"}]})
        assert code == 503, (code, err)
        code, sw = req("PUT", "/api/coordinators/active", {"id": "manual"})
        assert code == 200 and sw["coordinator"]["health"]["ok"] is True

        # PATCH cancel（assignee 空 → 不会派发）
        code, tq = req("POST", "/api/tasks", {"title": "待取消", "acceptance": ["a"], "assignee": ""})
        assert code == 201 and tq["status"] == "queued"
        code, tc = req("PATCH", "/api/tasks/" + tq["id"], {"action": "cancel"})
        assert code == 200 and tc["status"] == "cancelled"

        # 404 / 400
        code, _ = req("GET", "/api/tasks/T-19990101-999")
        assert code == 404
        code, _ = req("POST", "/api/tasks", {"title": "", "acceptance": ["a"], "assignee": "agent-3"})
        assert code == 400

        # SSE 收到事件
        deadline = time.time() + 5
        while time.time() < deadline and len(sse_events) < 3:
            time.sleep(0.05)
        sse_kinds = [e.get("kind") for e in sse_events]
        assert "task.created" in sse_kinds, sse_kinds
        assert "plan.confirmed" in sse_kinds, sse_kinds
        assert "coordinator.switched" in sse_kinds, sse_kinds
        return "HTTP 200/201/400/404/409/503 + SSE events=%d (%s...)" % (len(sse_events), sse_kinds[0])
    finally:
        sched.stop()
        srv.shutdown()
        srv.server_close()
        core.close()

def test_chat_and_agui_sse():
    """阶段 E：POST /api/chat 与 AG-UI /agent SSE 端到端；plain_reply 不建 plan 行、不入队。"""
    state = {"calls": []}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "mock-chat"}
        if method == "POST" and path == "/chat":
            state["calls"].append(body)
            return 200, {"reply": "普通对话回复：收到「%s」" % str(body.get("message") or ""),
                         "thread_id": "chat-t1"}
        if method == "POST" and path == "/plan":
            state["calls"].append(body)
            return 200, {"plain_reply": "这不是草案，只是一句普通回复", "thread_id": "chat-t1"}
        return 404, {"error": "not found"}

    srv, base = _start_mock_coord_server(handler)
    try:
        d = mk_tmp()
        cfg = {"version": 1, "active": "chatmock", "coordinators": [
            {"id": "manual", "kind": "manual", "name": "手动模式", "enabled": True, "config": {}},
            {"id": "chatmock", "kind": "http-json", "name": "Mock Chat", "enabled": True,
             "config": {"url": base + "/plan", "timeout_s": 10}},
        ]}
        with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False, indent=2))
        core = Core(data_dir=d, adapters={}, poll_interval_s=0)
        wbsrv = build_server(core, "127.0.0.1", 0)
        port = wbsrv.server_address[1]
        threading.Thread(target=wbsrv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        api_base = "http://127.0.0.1:%d" % port

        def req(method, path, body=None):
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
            r = urllib.request.Request(api_base + path, data=data, method=method,
                                       headers={"Content-Type": "application/json; charset=utf-8"})
            try:
                with urllib.request.urlopen(r, timeout=10) as resp:
                    raw = resp.read().decode("utf-8")
                    return resp.status, json.loads(raw) if raw.strip() else None
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8", errors="replace")
                try:
                    return e.code, json.loads(raw)
                except Exception:
                    return e.code, {"raw": raw}

        def sse(payload):
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            r = urllib.request.Request(api_base + "/agent", data=data,
                                       headers={"Content-Type": "application/json; charset=utf-8"})
            with urllib.request.urlopen(r, timeout=10) as resp:
                assert resp.status == 200
                assert resp.headers.get("Content-Type", "").startswith("text/event-stream")
                raw = resp.read().decode("utf-8")
            return [json.loads(ln[6:]) for ln in raw.splitlines() if ln.startswith("data: ")]

        try:
            # 1) /api/chat 普通对话
            code, r = req("POST", "/api/chat", {"message": "你好"})
            assert code == 200 and r["coordinator_id"] == "chatmock", (code, r)
            assert r["reply"].startswith("普通对话回复"), r
            assert state["calls"][-1].get("protocol") == "woek-coordinator/1", state["calls"][-1]
            assert "chat.reply" in [e["kind"] for e in core.read_events_since(0)]

            # 2) AG-UI /agent SSE 五件套
            events = sse({"threadId": "t-e", "runId": "r-e",
                          "messages": [{"role": "user",
                                        "content": [{"type": "text", "text": "再问一句"}]}]})
            types = [e["type"] for e in events]
            assert types == ["RUN_STARTED", "TEXT_MESSAGE_START", "TEXT_MESSAGE_CONTENT",
                             "TEXT_MESSAGE_END", "RUN_FINISHED"], types
            assert events[0]["threadId"] == "t-e" and events[0]["runId"] == "r-e", events[0]
            assert events[1]["messageId"] == "msg_r-e" and events[1]["role"] == "assistant", events[1]
            assert "再问一句" in events[2]["delta"], events[2]

            # 3) 空消息 → RUN_ERROR（仍能正常收尾）
            err_events = sse({"threadId": "t-e2", "runId": "r-e2", "messages": []})
            assert err_events[-1]["type"] == "RUN_ERROR", err_events
            assert any(e["type"] == "TEXT_MESSAGE_END" for e in err_events), err_events

            # 4) plan 解析失败 → plain_reply：不建 plan 行、不建卡入队
            before_tasks, before_plans = len(core.list_tasks()), len(core.list_plans())
            code, r = req("POST", "/api/plans/request", {"goal": "不是草案"})
            assert code == 200 and r["state"] == "plain_reply", (code, r)
            assert "普通回复" in r["reply"], r
            assert len(core.list_tasks()) == before_tasks and len(core.list_plans()) == before_plans, "plain_reply 不得建卡/建 plan"
            assert "plan.plain_reply" in [e["kind"] for e in core.read_events_since(0)]

            # 5) manual 协调者不支持 chat → 明确报错，不静默
            core.set_active_coordinator({"id": "manual"})
            code, err = req("POST", "/api/chat", {"message": "hi"})
            assert code in (400, 502, 503), (code, err)
            return "chat reply ok; /agent 5 events + RUN_ERROR ok; plain_reply tasks=%d plans=%d (unchanged); manual chat rejected" % (before_tasks, before_plans)
        finally:
            wbsrv.shutdown()
            wbsrv.server_close()
            core.close()
    finally:
        srv.shutdown()
