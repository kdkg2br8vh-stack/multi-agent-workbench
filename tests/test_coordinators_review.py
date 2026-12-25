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
from workbench.server.http_server import WBHandler, WBHTTPServer, build_server
HERE = str(REPO_ROOT)
from tests.helpers import TMP_DIRS, _http_json_mock, _openai_mock, _start_mock_coord_server, make_core, mk_tmp, receipt_text


def test_confirmation_gate_closure():
    d, core, mock = make_core()
    plan = core.request_plan({"goal": "g1", "tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "agent-3"},
        {"temp_id": "t2", "title": "T2", "acceptance": ["a"], "assignee": "agent-3", "deps": ["t1"]},
    ]})
    assert plan["state"] == "proposed", plan
    before = len(core.list_tasks())
    try:
        core.confirm_plan(plan["id"], {"selected": ["t2"]})
        raise AssertionError("closure violation should be rejected")
    except WorkbenchError as ex:
        assert ex.status == 409 and ex.message == "dependency_closure_violation", (ex.status, ex.message)
        assert ex.payload["violations"] == [{"task": "t2", "missing_dep": "t1"}], ex.payload
    assert len(core.list_tasks()) == before, "被拦截时不得建任何卡"
    assert core.get_plan(plan["id"])["state"] == "proposed"
    # 显式解除依赖后才可只勾 t2
    r = core.confirm_plan(plan["id"], {"selected": ["t2"], "detach_deps": ["t2"]})
    assert r["plan"]["state"] == "approved" and len(r["tasks"]) == 1
    assert r["tasks"][0]["title"] == "T2" and r["tasks"][0]["deps"] == [] and r["tasks"][0]["status"] == "queued"

    # 全选：t2 blocked 依赖 t1；改派 override 生效
    plan2 = core.request_plan({"goal": "g2", "tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": ""},
        {"temp_id": "t2", "title": "T2", "acceptance": ["a"], "assignee": "agent-3", "deps": ["t1"]},
    ]})
    r2 = core.confirm_plan(plan2["id"], {"selected": ["t1", "t2"], "overrides": {"t1": {"assignee": "agent-3"}}})
    assert r2["plan"]["state"] == "approved" and len(r2["tasks"]) == 2
    s1 = [x for x in r2["tasks"] if x["title"] == "T1"][0]
    s2 = [x for x in r2["tasks"] if x["title"] == "T2"][0]
    assert s1["assignee"] == "agent-3" and s1["status"] == "queued"
    assert s2["status"] == "blocked" and s2["deps"] == [s1["id"]]

    # 校验失败 → invalid
    p3 = core.request_plan({"goal": "g3", "tasks": [
        {"temp_id": "t1", "title": "x", "acceptance": ["a"], "assignee": "ghost"}]})
    assert p3["state"] == "invalid" and any("invalid assignee" in e for e in p3["errors"]), p3["errors"]
    p4 = core.request_plan({"goal": "g4", "tasks": [
        {"temp_id": "a", "title": "A", "acceptance": ["a"], "assignee": "agent-3", "deps": ["b"]},
        {"temp_id": "b", "title": "B", "acceptance": ["a"], "assignee": "agent-3", "deps": ["a"]}]})
    assert p4["state"] == "invalid" and any("cycle" in e for e in p4["errors"]), p4["errors"]
    p5 = core.request_plan({"goal": "g5", "tasks": [
        {"temp_id": "t1", "title": "x", "acceptance": [], "assignee": "agent-3"}]})
    assert p5["state"] == "invalid" and any("acceptance" in e for e in p5["errors"]), p5["errors"]

    # 澄清闭环
    p6 = core.request_plan({"goal": "g6"})
    assert p6["state"] == "clarifying" and p6["questions"]
    p6b = core.clarify_plan(p6["id"], {"tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "agent-3"}]})
    assert p6b["state"] == "proposed"
    # 驳回
    p7 = core.request_plan({"goal": "g7", "tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "agent-3"}]})
    p7r = core.reject_plan(p7["id"], {"reason": "不要"})
    assert p7r["state"] == "rejected"
    try:
        core.confirm_plan(p7["id"], {})
        raise AssertionError("rejected plan must not be confirmable")
    except WorkbenchError as ex:
        assert ex.status == 409
    # 协调者切换：未实现槽位 → 不可派发（503）
    sw = core.set_active_coordinator({"id": "mcp"})
    assert sw["active"] == "mcp" and sw["coordinator"]["health"]["ok"] is False
    try:
        core.request_plan({"goal": "g8", "tasks": [{"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "agent-3"}]})
        raise AssertionError("unavailable coordinator must reject plan request")
    except WorkbenchError as ex:
        assert ex.status == 503
    sw2 = core.set_active_coordinator({"id": "manual"})
    assert sw2["active"] == "manual" and sw2["coordinator"]["health"]["ok"] is True
    kinds = [e["kind"] for e in core.read_events_since(0)]
    for k in ("plan.proposed", "plan.confirmed", "plan.invalid", "plan.clarifying", "plan.rejected", "coordinator.switched"):
        assert k in kinds, "missing %s" % k
    core.close()
    return "selected=[t2] → 409 dependency_closure_violation (no task created); detach_deps → approved; cycle/invalid/clarify/reject ok"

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


def test_coordinators_hot_switch_mock():
    """阶段 D：http-json 与 openai-compatible 两个 mock 指挥官热切换、各出草案、澄清闭环（thread_id 续接）与确认闸部分勾选派发。"""
    s1 = {"calls": []}
    s2 = {"calls": []}
    srv1, base1 = _start_mock_coord_server(_http_json_mock(s1))
    srv2, base2 = _start_mock_coord_server(_openai_mock(s2))
    try:
        d = mk_tmp()
        cfg = {
            "version": 1, "active": "manual",
            "coordinators": [
                {"id": "manual", "kind": "manual", "name": "手动模式", "enabled": True, "config": {}},
                {"id": "http-json", "kind": "http-json", "name": "Mock HTTP-JSON", "enabled": True,
                 "config": {"url": base1 + "/plan", "timeout_s": 10}},
                {"id": "openai-compatible", "kind": "openai-compatible", "name": "Mock OpenAI", "enabled": True,
                 "config": {"base_url": base2 + "/v1", "model": "mock-gpt", "timeout_s": 10}},
                {"id": "antigravity-sdk", "kind": "antigravity-sdk", "name": "Google Antigravity SDK",
                 "enabled": True, "config": {"model": "", "thinking_level": "", "api_key_env": ""}},
            ],
        }
        with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False, indent=2))
        adapters = {
            "agent-3": MockAdapter("agent-3"),
            "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
            "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
        }
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        try:
            coords = core.get_coordinators()
            by_id = {c["id"]: c for c in coords["coordinators"]}
            assert by_id["http-json"]["health"]["ok"] is True, by_id["http-json"]
            assert by_id["openai-compatible"]["health"]["ok"] is True, by_id["openai-compatible"]

            # 1) 切到 http-json，出一份草案
            core.set_active_coordinator({"id": "http-json"})
            p1 = core.request_plan({"goal": "整理资料并归档"})
            assert p1["state"] == "proposed" and p1["coordinator_id"] == "http-json", p1
            assert len(p1["items"]) == 2 and p1["thread_id"] == "hj-thread-1", p1
            assert s1["calls"] and s1["calls"][-1].get("protocol") == "woek-coordinator/1", s1["calls"][-1]
            assert "board" in s1["calls"][-1] and "tasks" in s1["calls"][-1]["board"], s1["calls"][-1].keys()

            # 2) 热切换到 openai-compatible，出另一份草案
            core.set_active_coordinator({"id": "openai-compatible"})
            assert core.get_active_coordinator_id() == "openai-compatible"
            p2 = core.request_plan({"goal": "汇总周报"})
            assert p2["state"] == "proposed" and p2["coordinator_id"] == "openai-compatible", p2
            assert p2["items"][0]["title"].startswith("openai"), p2["items"][0]
            assert s2["calls"] and s2["calls"][-1].get("model") == "mock-gpt", s2["calls"][-1].get("model")

            # 3) 澄清闭环（http-json）：clarifying → 回答 → proposed，thread_id 续接
            core.set_active_coordinator({"id": "http-json"})
            pc = core.request_plan({"goal": "需要澄清的归档任务"})
            assert pc["state"] == "clarifying" and pc["questions"], pc
            assert pc["thread_id"] == "hj-thread-1", pc["thread_id"]
            pc2 = core.clarify_plan(pc["id"], {"answers": ["保留原件"]})
            assert pc2["state"] == "proposed" and len(pc2["items"]) == 2, pc2
            assert s1["calls"][-1].get("clarifications") == ["保留原件"], s1["calls"][-1].get("clarifications")
            assert s1["calls"][-1].get("thread_id") == "hj-thread-1", s1["calls"][-1].get("thread_id")

            # 3b) 澄清闭环（openai-compatible）：消息历史随 thread_id 续接
            core.set_active_coordinator({"id": "openai-compatible"})
            po = core.request_plan({"goal": "需要澄清的周报汇总"})
            assert po["state"] == "clarifying" and po["questions"], po
            po2 = core.clarify_plan(po["id"], {"answers": "只要本周"})
            assert po2["state"] == "proposed" and po2["coordinator_id"] == "openai-compatible", po2
            assert len(s2["calls"][-1].get("messages") or []) >= 3, s2["calls"][-1].keys()

            # 4) 确认闸部分勾选：只勾 t2（依赖 t1）→ 409；显式解除依赖后才可建卡
            try:
                core.confirm_plan(p1["id"], {"selected": ["t2"]})
                raise AssertionError("expected dependency_closure_violation")
            except WorkbenchError as e:
                assert e.status == 409 and e.message == "dependency_closure_violation", (e.status, e.message)
            res = core.confirm_plan(p1["id"], {"selected": ["t2"], "detach_deps": ["t2:t1"]})
            assert res["plan"]["state"] == "approved" and len(res["tasks"]) == 1, res
            # 全选确认 → 2 条任务，下游 blocked
            res2 = core.confirm_plan(pc2["id"], {"selected": ["t1", "t2"]})
            assert len(res2["tasks"]) == 2 and any(t["status"] == "blocked" for t in res2["tasks"]), res2

            # 5) antigravity-sdk：未安装则如实报红+提示安装，不崩；request_plan 返回 503
            ag = by_id["antigravity-sdk"]["health"]
            assert "ok" in ag and isinstance(ag.get("detail"), str), ag
            if not ag.get("installed"):
                assert ag["ok"] is False and "google-antigravity" in ag["detail"], ag
                try:
                    core.request_plan({"goal": "x", "coordinator_id": "antigravity-sdk"})
                    raise AssertionError("expected coordinator unavailable")
                except WorkbenchError as e:
                    assert e.status == 503, e.status

            # 6) 热更新禁用 → request_plan 503 disabled；改回启用恢复
            core.update_coordinator("http-json", {"enabled": False})
            try:
                core.request_plan({"goal": "x", "coordinator_id": "http-json"})
                raise AssertionError("expected disabled")
            except WorkbenchError as e:
                assert e.status == 503 and "disabled" in e.message, (e.status, e.message)
            core.update_coordinator("http-json", {"enabled": True})
            assert core.coordinator_status("http-json")["ok"] is True
            return "http-json plan=%s(%d tasks); openai plan=%s(%d tasks); clarify thread ok; gate 409 ok; ag installed=%s" % (
                p1["id"], len(p1["items"]), p2["id"], len(p2["items"]), ag.get("installed"))
        finally:
            core.close()
    finally:
        srv1.shutdown()
        srv2.shutdown()

def test_review_mode_settings_and_rule():
    """T-20261221-004：设置接口持久化 + rule 模式全过自动 done 并解锁下游；失败留人工。"""
    d, core, mock = make_core()
    try:
        default = core.get_review_mode()
        assert default == {"mode": "manual", "max_auto_retries": 2}, default
        core.set_review_mode({"mode": "rule", "max_auto_retries": 3})
        got = core.get_review_mode()
        assert got == {"mode": "rule", "max_auto_retries": 3}, got
        # 换实例读同一数据目录 → 持久化生效
        core2 = Core(data_dir=d, adapters={}, poll_interval_s=0)
        assert core2.get_review_mode() == got, core2.get_review_mode()
        core2.close()
        try:
            core.set_review_mode({"mode": "bogus"})
            raise AssertionError("invalid mode should be rejected")
        except WorkbenchError as e:
            assert e.status == 400, e.status

        # 结构化断言：file_exists + reply_contains（全过）
        artifact = os.path.join(d, "proof.txt")
        with open(artifact, "w", encoding="utf-8") as f:
            f.write("ok")
        a = core.create_task({
            "title": "规则验收", "assignee": "agent-3",
            "acceptance": [
                {"text": "产物存在", "check": {"type": "file_exists", "path": artifact}},
                {"text": "回执含通过", "check": {"type": "reply_contains", "text": "验收通过"}},
            ],
        })
        b = core.create_task({"title": "下游", "assignee": "agent-3",
                              "acceptance": ["x"], "deps": [a["id"]]})
        assert b["status"] == "blocked"
        core.tick()
        att = core.get_task(a["id"])["attempts"][0]
        mock.set_reply(att["dispatch_id"], receipt_text(a["id"], verify="验收通过"))
        core.tick()  # poll → needs_review → auto rule review
        a2 = core.get_task(a["id"])
        assert a2["status"] == "done", a2["status"]
        assert a2["attempts"][0]["state"] == "accepted"
        rv = a2["attempts"][0]["review"]
        assert rv["decision"] == "accept" and rv["auto"] is True and rv["by"] == "auto:rule", rv
        assert len(rv["checks"]) == 2 and all(c["ok"] for c in rv["checks"]), rv["checks"]
        assert core.get_task(b["id"])["status"] in ("queued", "running"), "下游未解锁"
        # 释放单执行者泳道，避免下游任务占用 mock 导致后续用例无法派发
        core.patch_task(b["id"], {"action": "cancel"})

        kinds = [e["kind"] for e in core.read_events_since(0)]
        for k in ("review.auto.started", "review.auto.rule", "review.auto.accepted", "review.done", "task.done"):
            assert k in kinds, "missing %s" % k

        # 断言失败 → 留 needs_review 交人工
        c = core.create_task({
            "title": "规则失败", "assignee": "agent-3",
            "acceptance": [{"text": "必存在", "check": {"type": "file_exists", "path": os.path.join(d, "nope.zzz")}}],
        })
        core.tick()
        catt = core.get_task(c["id"])["attempts"][0]
        mock.set_reply(catt["dispatch_id"], receipt_text(c["id"]))
        core.tick()
        c2 = core.get_task(c["id"])
        assert c2["status"] == "needs_review", c2["status"]
        assert c2["attempts"][0]["review"]["decision"] == "manual_required"
        return "settings persisted (rule/3); rule pass→done+unblocked; rule fail→needs_review"
    finally:
        core.close()


# --------------------------------------------------------------------------- 14
def test_review_mode_coordinator_and_retry_cap():
    """T-20261221-004：coordinator 模式自动通过/打回重派，达 max_auto_retries 上限强制停在 needs_review。"""
    decisions = {"queue": ["accept"]}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "review-mock"}
        if method == "POST" and path == "/chat":
            decision = decisions["queue"].pop(0) if decisions["queue"] else "reject"
            return 200, {"reply": json.dumps({
                "decision": decision,
                "checks": [{"item": "人工评审", "ok": decision == "accept", "reason": decision}],
                "notes": "mock review " + decision,
            }, ensure_ascii=False)}
        if method == "POST" and path == "/plan":
            return 200, {"summary": "mock", "tasks": []}
        return 404, {"error": "not found"}

    srv, base = _start_mock_coord_server(handler)
    try:
        d = mk_tmp()
        cfg = {"version": 1, "active": "reviewmock", "coordinators": [
            {"id": "manual", "kind": "manual", "name": "手动", "enabled": True, "config": {}},
            {"id": "reviewmock", "kind": "http-json", "name": "评审 Mock", "enabled": True,
             "config": {"url": base + "/plan", "timeout_s": 10}},
        ]}
        with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False))
        mock = MockAdapter("agent-3")
        adapters = {"agent-3": mock,
                    "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp:9223"),
                    "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp:9222")}
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        try:
            core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})

            # ① 指挥官 accept → 自动 done
            t = core.create_task({"title": "评审通过", "assignee": "agent-3", "acceptance": ["ok"]})
            core.tick()
            att = core.get_task(t["id"])["attempts"][0]
            mock.set_reply(att["dispatch_id"], receipt_text(t["id"]))
            core.tick()
            t2 = core.get_task(t["id"])
            assert t2["status"] == "done", t2["status"]
            assert t2["attempts"][0]["review"]["by"] == "auto:coordinator", t2["attempts"][0]["review"]
            assert t2["attempts"][0]["review"]["coordinator_id"] == "reviewmock"

            # ② 指挥官连续 reject → 重派两次后强制停 needs_review（防死循环）
            decisions["queue"] = ["reject", "reject", "reject", "reject"]
            r = core.create_task({"title": "评审打回", "assignee": "agent-3", "acceptance": ["ok"]})
            core.tick()
            seen_attempts = []
            for _ in range(6):
                cur = core.get_task(r["id"])
                att_no = cur["current_attempt"]
                if cur["status"] == "queued":
                    core.tick()  # dispatch new attempt
                    continue
                if cur["status"] == "running":
                    att = cur["attempts"][-1]
                    if att["dispatch_id"] not in mock.replies:
                        mock.set_reply(att["dispatch_id"], receipt_text(r["id"]))
                    core.tick()
                    continue
                if cur["status"] == "needs_review":
                    break
            final = core.get_task(r["id"])
            assert final["status"] == "needs_review", final["status"]
            assert final["current_attempt"] == 3, final["current_attempt"]  # 1 + 2 retries
            assert final["attempts"][2]["review"]["decision"] == "max_auto_retries", final["attempts"][2]["review"]
            assert all(a["state"] == "rejected" for a in final["attempts"][:2]), [a["state"] for a in final["attempts"]]
            kinds = [e["kind"] for e in core.read_events_since(0)]
            assert "review.auto.rejected" in kinds and "review.auto.deferred" in kinds
            assert "task.requeued" in kinds
            return "coordinator accept→done; reject→attempt2/3 requeue; cap→needs_review(attempt=3)"
        finally:
            core.close()
    finally:
        srv.shutdown()

def test_capability_pool_routing():
    """T-20261223-001：@capability 能力池动态路由（在线 > 空闲 > 无路径锁冲突 > 低 RTT）+ capabilities 持久化。"""
    d = mk_tmp()
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    adapters = {
        "agent-3": mock_wuer,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
    ACC = [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}]
    srv = build_server(core, "127.0.0.1", 0)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def req(method, path, body=None):
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        r = urllib.request.Request(base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json; charset=utf-8"})
        try:
            with urllib.request.urlopen(r, timeout=15) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw}

    mcp_cfg = {"transport": "stdio", "command": sys.executable, "args": ["-c", "pass"]}
    try:
        # 1) 注册带 capabilities 的 Agent（归一化小写去重；非法 400；落盘 agents.json）
        code, a1 = req("POST", "/api/agents", {"id": "coder-a", "name": "编码 A", "mode": "mcp",
                                               "config": mcp_cfg, "capabilities": ["code", "Ops", "code"]})
        assert code == 201 and a1["capabilities"] == ["code", "ops"], (code, a1)
        code, a2 = req("POST", "/api/agents", {"id": "coder-b", "name": "编码 B", "mode": "mcp",
                                               "config": mcp_cfg, "capabilities": ["code"]})
        assert code == 201 and a2["capabilities"] == ["code"], (code, a2)
        code, rv = req("POST", "/api/agents", {"id": "reviewer", "name": "评审", "mode": "mcp",
                                               "config": mcp_cfg, "capabilities": ["review"]})
        assert code == 201 and rv["capabilities"] == ["review"], (code, rv)
        code, bad = req("POST", "/api/agents", {"id": "badcap", "mode": "mcp", "config": mcp_cfg,
                                                "capabilities": ["bad cap!"]})
        assert code == 400, (code, bad)
        with open(os.path.join(d, "agents.json"), encoding="utf-8") as f:
            disk = {a["id"]: a for a in json.load(f)["agents"]}
        assert disk["coder-a"]["capabilities"] == ["code", "ops"], disk["coder-a"]
        assert disk["reviewer"]["capabilities"] == ["review"]
        code, la = req("GET", "/api/agents")
        assert code == 200 and {a["id"]: a["capabilities"] for a in la["agents"]}["coder-b"] == ["code"]
        code, up = req("PUT", "/api/agents/coder-b", {"capabilities": ["code", "docs"]})
        assert code == 200 and up["capabilities"] == ["code", "docs"], (code, up)
        assert "@code" in core._dynamic_constraints()["assignees"] and "@review" in core._dynamic_constraints()["assignees"]
        # 替换为可控 MockAdapter（coder-a RTT 高、coder-b RTT 低）
        ma = MockAdapter("coder-a", "编码 A", "mock-a"); ma.latency_ms = 80
        mb = MockAdapter("coder-b", "编码 B", "mock-b"); mb.latency_ms = 5
        mr = MockAdapter("reviewer", "评审", "mock-r"); mr.latency_ms = 10
        core.adapters["coder-a"] = ma
        core.adapters["coder-b"] = mb
        core.adapters["reviewer"] = mr

        # 2) @code：两候选均在线空闲 → 低 RTT 的 coder-b 胜出，落盘实际执行者
        code, t1 = req("POST", "/api/tasks", {"title": "池任务 1", "assignee": "@code", "acceptance": ACC})
        assert code == 201 and t1["assignee"] == "@code" and t1["status"] == "queued", (code, t1)
        core.tick()
        t1b = core.get_task(t1["id"])
        assert t1b["assignee"] == "coder-b" and t1b["status"] == "running", (t1b["assignee"], t1b["status"])
        assert len(mb.sent) == 1 and mb.sent[0]["task_id"] == t1["id"] and len(ma.sent) == 0
        evs = [e for e in core.read_events_since(0) if e["kind"] == "task.routed"]
        assert len(evs) == 1 and evs[0]["payload"]["resolved_assignee"] == "coder-b" \
            and evs[0]["payload"]["requested_assignee"] == "@code", evs
        code, gt = req("GET", "/api/tasks/" + t1["id"])
        assert code == 200 and gt["assignee"] == "coder-b", gt

        # 3) coder-b 忙 → 第二个 @code 自动分流到 coder-a（并持路径锁 D:/proj/shared）
        code, t2 = req("POST", "/api/tasks", {"title": "池任务 2", "assignee": "@code",
                                              "locks": ["D:/proj/shared"], "acceptance": ACC})
        assert code == 201
        core.tick()
        t2b = core.get_task(t2["id"])
        assert t2b["assignee"] == "coder-a" and t2b["status"] == "running", (t2b["assignee"], t2b["status"])
        assert len(ma.sent) == 1 and ma.sent[0]["task_id"] == t2["id"]

        # 4) 两候选都忙 → 第三个 @code 留在 queued（保留 @code 原样）
        code, t3 = req("POST", "/api/tasks", {"title": "池任务 3", "assignee": "@code",
                                              "locks": ["D:/proj/shared/sub"], "acceptance": ACC})
        core.tick()
        t3b = core.get_task(t3["id"])
        assert t3b["status"] == "queued" and t3b["assignee"] == "@code", (t3b["status"], t3b["assignee"])

        # 5) 无路径锁冲突优先：t1 完成 → coder-b 空闲，但 t2 仍持 D:/proj/shared 锁 → t3 继续排队
        mb.set_reply(mb.sent[0]["dispatch_id"], receipt_text(t1["id"], verify="验收通过 T1"))
        core.tick()
        assert core.get_task(t1["id"])["status"] == "done", core.get_task(t1["id"])["status"]
        t3c = core.get_task(t3["id"])
        assert t3c["status"] == "queued", "路径锁冲突时不应派发: %s" % t3c["status"]
        board = core.board()
        bt3 = [x for x in board["tasks"] if x["id"] == t3["id"]][0]
        assert bt3["lock_waiting"] is True, bt3

        # 6) 锁释放（t2 完成）→ t3 派给空闲且低 RTT 的 coder-b
        ma.set_reply(ma.sent[0]["dispatch_id"], receipt_text(t2["id"], verify="验收通过 T2"))
        core.tick()
        assert core.get_task(t2["id"])["status"] == "done"
        t3d = core.get_task(t3["id"])
        assert t3d["assignee"] == "coder-b" and t3d["status"] == "running", (t3d["assignee"], t3d["status"])
        assert [s["task_id"] for s in mb.sent].count(t3["id"]) == 1

        # 7) 离线优先级：两候选都离线 → @code 留在 queued；仅 coder-a 在线 → 派给 coder-a
        mb.set_reply(mb.sent[-1]["dispatch_id"], receipt_text(t3["id"], verify="验收通过 T3"))
        core.tick()
        assert core.get_task(t3["id"])["status"] == "done"
        ma.online = False
        mb.online = False
        code, t4 = req("POST", "/api/tasks", {"title": "池任务 4", "assignee": "@code", "acceptance": ACC})
        core.tick()
        t4b = core.get_task(t4["id"])
        assert t4b["status"] == "queued" and t4b["assignee"] == "@code", (t4b["status"], t4b["assignee"])
        ma.online = True
        core.tick()
        t4c = core.get_task(t4["id"])
        assert t4c["assignee"] == "coder-a" and t4c["status"] == "running", (t4c["assignee"], t4c["status"])

        # 8) @review 只命中 reviewer（coder-b 无 review 能力）
        code, tr = req("POST", "/api/tasks", {"title": "评审任务", "assignee": "@review", "acceptance": ["a"]})
        core.tick()
        trb = core.get_task(tr["id"])
        assert trb["assignee"] == "reviewer" and trb["status"] == "running", (trb["assignee"], trb["status"])
        assert len(mr.sent) == 1 and mr.sent[0]["task_id"] == tr["id"]

        # 9) 未知能力池：格式合法可建单，但无候选 → 不派发；非法 @ 格式 400
        code, tg = req("POST", "/api/tasks", {"title": "未知池", "assignee": "@ghost", "acceptance": ["a"]})
        assert code == 201 and tg["assignee"] == "@ghost", (code, tg)
        core.tick()
        assert core.get_task(tg["id"])["status"] == "queued"
        code, _ = req("POST", "/api/tasks", {"title": "坏池", "assignee": "@Bad!", "acceptance": ["a"]})
        assert code == 400, code
        code, _ = req("POST", "/api/tasks", {"title": "坏池2", "assignee": "bad@x", "acceptance": ["a"]})
        assert code == 400, code
        return ("capabilities persisted/normalized; @code pool picked coder-b (lower RTT) then coder-a (b busy); "
                "lock-conflict blocked pool dispatch until release; offline skipped; @review->reviewer; unknown @ghost stays queued")
    finally:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- 23
def test_plan_preflight_and_recover():
    """T-20261223-001：方案预检 API（分层/关键路径/离线/锁串行）与节点自愈 recover（附注重跑/改派/跳过解锁）。"""
    d = mk_tmp()
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    adapters = {
        "agent-3": mock_wuer,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
    ACC = [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}]
    srv = build_server(core, "127.0.0.1", 0)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def req(method, path, body=None):
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        r = urllib.request.Request(base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json; charset=utf-8"})
        try:
            with urllib.request.urlopen(r, timeout=15) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw}

    mcp_cfg = {"transport": "stdio", "command": sys.executable, "args": ["-c", "pass"]}
    try:
        code, cb = req("POST", "/api/agents", {"id": "coder-b", "name": "编码 B", "mode": "mcp",
                                               "config": mcp_cfg, "capabilities": ["code"]})
        assert code == 201, (code, cb)
        mb = MockAdapter("coder-b", "编码 B", "mock-b"); mb.latency_ms = 5
        core.adapters["coder-b"] = mb

        # ---------- A. preflight ----------
        code, plan = req("POST", "/api/plans/request", {"goal": "预检测试", "tasks": [
            {"temp_id": "t1", "title": "写后端", "assignee": "coder-b", "locks": ["D:/proj/a"], "acceptance": ["a"]},
            {"temp_id": "t2", "title": "离线节点", "assignee": "agent-2", "acceptance": ["a"]},
            {"temp_id": "t3", "title": "空能力池", "assignee": "@ops", "acceptance": ["a"]},
            {"temp_id": "t4", "title": "写前端", "assignee": "agent-3", "deps": ["t1"],
             "locks": ["D:/proj/a/sub"], "acceptance": ["a"]},
            {"temp_id": "t5", "title": "联调", "assignee": "agent-3", "deps": ["t4"], "acceptance": ["a"]},
        ]})
        assert code == 200 and plan["state"] == "proposed", (code, plan)
        pid = plan["id"]
        code, pf = req("POST", "/api/plans/%s/preflight" % pid, {})
        assert code == 200 and pf["ok"] is True, (code, pf)
        for k in ("parallel_layers", "critical_path_len", "offline_assignees", "lock_serializations", "warnings"):
            assert k in pf, k
        assert pf["parallel_layers"] == [["t1", "t2", "t3"], ["t4"], ["t5"]], pf["parallel_layers"]
        assert pf["critical_path_len"] == 3, pf["critical_path_len"]
        assert "agent-2" in pf["offline_assignees"] and "@ops" in pf["offline_assignees"], pf["offline_assignees"]
        assert "coder-b" not in pf["offline_assignees"] and "agent-3" not in pf["offline_assignees"]
        assert len(pf["lock_serializations"]) == 1, pf["lock_serializations"]
        ls = pf["lock_serializations"][0]
        assert ls["tasks"] == ["t1", "t4"] and ["d:/proj/a", "d:/proj/a/sub"] in ls["locks"], ls
        assert any("串行" in w for w in pf["warnings"]) and any("离线" in w for w in pf["warnings"]), pf["warnings"]
        # 覆盖 selected/overrides：只勾 t1 时只有一层、无锁串行
        code, pf2 = req("POST", "/api/plans/%s/preflight" % pid, {"selected": ["t1"]})
        assert code == 200 and pf2["parallel_layers"] == [["t1"]] and pf2["lock_serializations"] == [], pf2
        # 覆盖 assignee 改到在线 agent → 不再报离线
        code, pf3 = req("POST", "/api/plans/%s/preflight" % pid,
                        {"overrides": {"t2": {"assignee": "agent-3"}, "t3": {"assignee": "coder-b"}}})
        assert code == 200 and pf3["offline_assignees"] == [], pf3["offline_assignees"]
        code, _ = req("POST", "/api/plans/P-NOPE/preflight", {})
        assert code == 404, code

        # ---------- B. recover: retry_with_note ----------
        mock_wuer.send_should_fail = "mock bridge down"
        code, r1 = req("POST", "/api/tasks", {"title": "会失败的任务", "brief": "原始说明",
                                              "assignee": "agent-3", "acceptance": ACC})
        assert code == 201, (code, r1)
        core.tick()
        r1b = core.get_task(r1["id"])
        assert r1b["status"] == "failed" and r1b["current_attempt"] == 1, (r1b["status"], r1b["current_attempt"])
        assert "mock bridge down" in (r1b["reason"] or ""), r1b["reason"]
        mock_wuer.send_should_fail = None
        code, rc = req("POST", "/api/tasks/%s/recover" % r1["id"],
                       {"action": "retry_with_note", "note": "检查桥接进程是否存活后重试", "by": "selftest"})
        assert code == 200 and rc["ok"] is True and rc["action"] == "retry_with_note", (code, rc)
        r1c = rc["task"]
        assert r1c["status"] == "queued" and r1c["current_attempt"] == 2 and r1c["reason"] is None, \
            (r1c["status"], r1c["current_attempt"], r1c["reason"])
        assert "【恢复备注】" in r1c["brief"] and "检查桥接进程是否存活后重试" in r1c["brief"] \
            and "mock bridge down" in r1c["brief"] and "原始说明" in r1c["brief"], r1c["brief"]
        ev = [e for e in core.read_events_since(0) if e["kind"] == "task.recovered"
              and e["task_id"] == r1["id"]]
        assert len(ev) == 1 and ev[0]["payload"]["action"] == "retry_with_note" \
            and ev[0]["payload"]["from_status"] == "failed" and ev[0]["actor"] == "selftest", ev
        core.tick()
        r1d = core.get_task(r1["id"])
        assert r1d["status"] == "running" and r1d["current_attempt"] == 2, (r1d["status"], r1d["current_attempt"])
        last = [s for s in mock_wuer.sent if s["task_id"] == r1["id"]][-1]
        assert "【恢复备注】" in last["text"] and "检查桥接进程是否存活后重试" in last["text"], last["text"]
        # 非法输入
        code, _ = req("POST", "/api/tasks/%s/recover" % r1["id"], {"action": "retry_with_note", "note": "x"})
        assert code == 409, code   # running 不可 retry_with_note
        code, _ = req("POST", "/api/tasks/%s/recover" % r1["id"], {"action": "bogus"})
        assert code == 400, code
        code, _ = req("POST", "/api/tasks/T-NOPE/recover", {"action": "skip_unblock"})
        assert code == 404, code
        # 完成 r1 释放泳道
        mock_wuer.set_reply(last["dispatch_id"], receipt_text(r1["id"], verify="验收通过 R1"))
        core.tick()
        assert core.get_task(r1["id"])["status"] == "done", core.get_task(r1["id"])["status"]

        # ---------- C. recover: reassign ----------
        mock_wuer.send_should_fail = "boom2"
        code, r2 = req("POST", "/api/tasks", {"title": "改派任务", "assignee": "agent-3", "acceptance": ACC})
        core.tick()
        r2b = core.get_task(r2["id"])
        assert r2b["status"] == "failed", r2b["status"]
        mock_wuer.send_should_fail = None
        code, rc2 = req("POST", "/api/tasks/%s/recover" % r2["id"],
                        {"action": "reassign", "assignee": "coder-b", "note": "换更稳的执行者"})
        assert code == 200 and rc2["task"]["assignee"] == "coder-b" and rc2["task"]["status"] == "queued", (code, rc2)
        assert rc2["task"]["current_attempt"] == 2, rc2["task"]["current_attempt"]
        assert "【改派备注】" in rc2["task"]["brief"] and "换更稳的执行者" in rc2["task"]["brief"]
        ev2 = [e for e in core.read_events_since(0) if e["kind"] == "task.recovered"
               and e["task_id"] == r2["id"]][-1]
        assert ev2["payload"]["action"] == "reassign" and ev2["payload"]["from_assignee"] == "agent-3" \
            and ev2["payload"]["to_assignee"] == "coder-b", ev2
        core.tick()
        r2c = core.get_task(r2["id"])
        assert r2c["status"] == "running" and r2c["assignee"] == "coder-b", (r2c["status"], r2c["assignee"])
        assert len(mb.sent) == 1 and mb.sent[0]["task_id"] == r2["id"]
        code, _ = req("POST", "/api/tasks/%s/recover" % r2["id"], {"action": "reassign", "assignee": "agent-3"})
        assert code == 409, code   # running 不可改派
        mb.set_reply(mb.sent[0]["dispatch_id"], receipt_text(r2["id"], verify="验收通过 R2"))
        core.tick()
        assert core.get_task(r2["id"])["status"] == "done"

        # ---------- D. recover: skip_unblock ----------
        mock_wuer.send_should_fail = "upstream broken"
        code, u = req("POST", "/api/tasks", {"title": "上游坏节点", "assignee": "agent-3", "acceptance": ACC})
        core.tick()
        ub = core.get_task(u["id"])
        assert ub["status"] == "failed", ub["status"]
        mock_wuer.send_should_fail = None
        code, dn = req("POST", "/api/tasks", {"title": "下游阻塞", "assignee": "agent-3",
                                              "deps": [u["id"]], "acceptance": ACC})
        assert code == 201 and dn["status"] == "blocked", (code, dn["status"])
        code, rc3 = req("POST", "/api/tasks/%s/recover" % u["id"],
                        {"action": "skip_unblock", "note": "上游桥永久故障，人工跳过", "by": "selftest"})
        assert code == 200 and rc3["ok"] is True and rc3["action"] == "skip_unblock", (code, rc3)
        uc = rc3["task"]
        assert uc["status"] == "skipped" and "skipped_by_recover" in (uc["reason"] or ""), (uc["status"], uc["reason"])
        assert dn["id"] in rc3["unblocked"], rc3["unblocked"]
        assert core.get_task(dn["id"])["status"] == "queued", core.get_task(dn["id"])["status"]
        evs = core.read_events_since(0)
        assert any(e["kind"] == "task.skipped" and e["task_id"] == u["id"] for e in evs)
        assert any(e["kind"] == "task.recovered" and e["task_id"] == u["id"]
                   and e["payload"]["action"] == "skip_unblock" and e["payload"]["to_status"] == "skipped" for e in evs)
        assert any(e["kind"] == "task.unblocked" and e["task_id"] == dn["id"] for e in evs)
        # skipped 视为依赖已满足：新建依赖它的任务直接 queued；下游可正常派发完成
        code, e2 = req("POST", "/api/tasks", {"title": "跳过后的新下游", "assignee": "agent-3",
                                              "deps": [u["id"]], "acceptance": ACC})
        assert code == 201 and e2["status"] == "queued", (code, e2["status"])
        core.tick()
        dnb = core.get_task(dn["id"])
        assert dnb["status"] == "running", dnb["status"]
        dlast = [s for s in mock_wuer.sent if s["task_id"] == dn["id"]][-1]
        mock_wuer.set_reply(dlast["dispatch_id"], receipt_text(dn["id"], verify="验收通过 DN"))
        core.tick()
        assert core.get_task(dn["id"])["status"] == "done"
        code, _ = req("POST", "/api/tasks/%s/recover" % dn["id"], {"action": "skip_unblock"})
        assert code == 409, code   # done 不可再跳过

        # ---------- E. 确认方案（预检过的草案可正常确认入队） ----------
        code, cf = req("POST", "/api/plans/%s/confirm" % pid, {"selected": ["t1", "t4", "t5"]})
        assert code == 200, (code, cf)
        by_t = {t["title"]: t for t in cf["tasks"]}
        assert by_t["写后端"]["status"] == "queued" and by_t["写后端"]["assignee"] == "coder-b", by_t["写后端"]
        assert by_t["写前端"]["status"] == "blocked" and by_t["联调"]["status"] == "blocked"
        return ("preflight layers/critical_path/offline/lock_serializations+warnings ok (selected/overrides); "
                "recover retry_with_note injects note+prev reason & re-dispatches; reassign to coder-b re-queues; "
                "skip_unblock marks skipped + unblocks downstream + audit events; plan confirm after preflight ok")
    finally:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass


def test_review_busy_retry_and_midstream_guards():
    """Verify coordinator busy auto-review backoff retry (no premature manual_required), midstream tail detection, and snappy GenericCdpAdapter poll_timeout_s."""
    from workbench.adapters.cdp import GenericCdpAdapter, _incomplete_reply_reason
    from workbench.coordinators import CoordinatorError

    # 1. Midstream tail guard catches tool-call / waiting lines while passing clean receipts
    assert _incomplete_reply_reason("正在排查...\n调用工具中 ViewImage\n已消耗\n0") == "midstream_thinking_waiting"
    assert _incomplete_reply_reason("已读取 3 张图片\n等待模型响应\n") == "midstream_thinking_waiting"
    assert _incomplete_reply_reason("验收回执完成 PASS。全部测试通过。") is None

    # 2. GenericCdpAdapter default poll_timeout_s <= 5s (never stalls global tick)
    gc = GenericCdpAdapter(cdp_url="http://127.0.0.1:9225", profile={})
    assert gc.poll_timeout_s <= 5.0, gc.poll_timeout_s

    # 3. Auto-review retries cleanly when coordinator is temporarily busy (Antigravity generating)
    state = {"busy_left": 2, "chat_calls": 0}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "busy-mock"}
        if method == "POST" and path == "/chat":
            state["chat_calls"] += 1
            if state["busy_left"] > 0:
                state["busy_left"] -= 1
                return 503, {"error": "Antigravity 正在生成中，已拒发（不点停止、不打断）"}
            return 200, {"reply": json.dumps({
                "decision": "accept",
                "checks": [{"item": "ok", "ok": True, "reason": "verified"}],
                "notes": "recovered after busy",
            }, ensure_ascii=False)}
        return 404, {"error": "not found"}

    srv, base = _start_mock_coord_server(handler)
    try:
        d = mk_tmp()
        cfg = {"version": 1, "active": "busymock", "coordinators": [
            {"id": "manual", "kind": "manual", "name": "手动", "enabled": True, "config": {}},
            {"id": "busymock", "kind": "http-json", "name": "繁忙重试 Mock", "enabled": True,
             "config": {"url": base + "/plan", "timeout_s": 10}},
        ]}
        with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False))
        mock = MockAdapter("agent-3")
        adapters = {"agent-3": mock,
                    "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp:9223"),
                    "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp:9222")}
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        try:
            core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
            t = core.create_task({"title": "繁忙退避重试测试", "assignee": "agent-3", "acceptance": ["ok"]})
            core.tick()
            att = core.get_task(t["id"])["attempts"][0]
            mock.set_reply(att["dispatch_id"], receipt_text(t["id"]))
            core.tick()
            # First busy hit: must remain needs_review WITHOUT manual_required review record, and stay queued for retry
            t_mid = core.get_task(t["id"])
            assert t_mid["status"] == "needs_review", t_mid["status"]
            assert t_mid["attempts"][0]["review"] is None, t_mid["attempts"][0]["review"]
            assert len(core._review_queue) == 1, core._review_queue
            # Fast-forward backoff timer twice so it retries through busy #2 and succeeds on call #3
            for _ in range(3):
                with core._review_lock:
                    core._review_queue[:] = [(x[0], x[1], x[2], 0.0) for x in core._review_queue]
                core.tick()
            t_done = core.get_task(t["id"])
            assert t_done["status"] == "done", t_done
            assert t_done["attempts"][0]["review"]["decision"] == "accept", t_done["attempts"][0]["review"]
            assert state["chat_calls"] == 3, state
            return "busy_auto_retry=3calls->done + midstream_guard + poll_timeout<=5s ok"
        finally:
            core.close()
    finally:
        srv.shutdown()
        srv.server_close()
