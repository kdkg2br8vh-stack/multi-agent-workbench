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


def test_contract_verification_engine():
    """T-20261223-004：Rattle 式契约验收引擎（requires 门禁 / ensures 硬核验 / 哈希防篡改 / 白名单断言 / 契约 API）。"""
    coord_state = {"chats": [], "queue": ["accept"]}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "contract-review-mock"}
        if method == "POST" and path == "/chat":
            coord_state["chats"].append(body)
            decision = coord_state["queue"].pop(0) if coord_state["queue"] else "accept"
            return 200, {"reply": json.dumps({
                "decision": decision,
                "checks": [{"item": "契约评审", "ok": decision == "accept", "reason": decision}],
                "notes": "mock contract review " + decision,
            }, ensure_ascii=False)}
        if method == "POST" and path == "/plan":
            return 200, {"summary": "mock", "tasks": []}
        return 404, {"error": "not found"}

    coord_srv, coord_base = _start_mock_coord_server(handler)
    try:
        d = mk_tmp()
        cfg = {"version": 1, "active": "reviewmock", "coordinators": [
            {"id": "manual", "kind": "manual", "name": "手动", "enabled": True, "config": {}},
            {"id": "reviewmock", "kind": "http-json", "name": "契约评审 Mock", "enabled": True,
             "config": {"url": coord_base + "/plan", "timeout_s": 10}},
        ]}
        with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False))
        mock = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
        adapters = {"agent-3": mock,
                    "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
                    "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222")}
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        srv = build_server(core, "127.0.0.1", 0)
        base = "http://127.0.0.1:%d" % srv.server_address[1]
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

        def req(method, path, body=None):
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
            r = urllib.request.Request(base + path, data=data, method=method,
                                       headers={"Content-Type": "application/json; charset=utf-8"})
            try:
                with urllib.request.urlopen(r, timeout=20) as resp:
                    raw = resp.read().decode("utf-8")
                    return resp.status, json.loads(raw) if raw.strip() else None
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8", errors="replace")
                try:
                    return e.code, json.loads(raw)
                except Exception:
                    return e.code, {"raw": raw}

        work = mk_tmp()

        def wfile(name, content):
            p = os.path.join(work, name)
            with open(p, "w", encoding="utf-8") as f:
                f.write(content)
            return p

        def sha(path):
            h = hashlib.sha256()
            with open(path, "rb") as f:
                h.update(f.read())
            return h.hexdigest()

        try:
            # ---------- A. 内置契约模板 + contracts.json 持久化 ----------
            assert os.path.isfile(os.path.join(d, "contracts.json")), "contracts.json not created"
            with open(os.path.join(d, "contracts.json"), "r", encoding="utf-8") as f:
                persisted = json.load(f)
            ids = [c["id"] for c in persisted.get("contracts") or []]
            for bid in ("backend_py_safe", "frontend_html_safe", "readonly_probe", "workbench_8096_guard"):
                assert bid in ids, ids
            code, lst = req("GET", "/api/contracts")
            assert code == 200 and lst["count"] == 4 and {c["id"] for c in lst["contracts"]} == set(ids), (code, lst)
            by_id = {c["id"]: c for c in lst["contracts"]}
            assert by_id["backend_py_safe"]["builtin"] is True
            etypes = {a["type"] for a in by_id["backend_py_safe"]["ensures"]}
            assert {"py_compile", "receipt_regex"} <= etypes, etypes
            etypes2 = {a["type"] for a in by_id["frontend_html_safe"]["ensures"]}
            assert {"html_inline_js_check", "receipt_regex"} <= etypes2, etypes2
            etypes3 = {a["type"] for a in by_id["readonly_probe"]["ensures"]}
            assert {"receipt_regex"} <= etypes3, etypes3
            assert any(a["type"] == "file_sha256_fixed" for a in by_id["workbench_8096_guard"]["requires"])
            etypes4 = {a["type"] for a in by_id["workbench_8096_guard"]["ensures"]}
            assert {"file_sha256_fixed", "http_assert"} <= etypes4, etypes4

            # ---------- B. /api/contracts CRUD ----------
            target = wfile("artifact.txt", "hello-contract")
            h0 = sha(target)
            code, created = req("POST", "/api/contracts", {
                "id": "probe_custom", "name": "自定义探针", "description": "v1",
                "ensures": [{"type": "file_sha256_fixed", "path": target, "sha256": h0}],
            })
            assert code == 201 and created["id"] == "probe_custom" and created["builtin"] is False, (code, created)
            assert created["ensures"][0]["sha256"] == h0
            code, dup = req("POST", "/api/contracts", {"id": "probe_custom", "name": "dup"})
            assert code == 409, (code, dup)
            code, bad = req("POST", "/api/contracts", {"id": "bad_host", "name": "bad",
                                                       "ensures": [{"type": "http_assert", "url": "http://example.com/x"}]})
            assert code == 400, (code, bad)
            code, upd = req("PUT", "/api/contracts/probe_custom",
                            {"description": "v2", "ensures": [{"type": "file_exists", "path": target}]})
            assert code == 200 and upd["description"] == "v2" and upd["ensures"][0]["type"] == "file_exists", (code, upd)
            with open(os.path.join(d, "contracts.json"), "r", encoding="utf-8") as f:
                disk = {c["id"]: c for c in json.load(f)["contracts"]}
            assert disk["probe_custom"]["description"] == "v2" and disk["probe_custom"]["ensures"][0]["type"] == "file_exists", disk["probe_custom"]
            # 内置模板可编辑不可删
            code, bed = req("PUT", "/api/contracts/backend_py_safe", {"description": "edited-by-test"})
            assert code == 200 and bed["builtin"] is True and bed["description"] == "edited-by-test", (code, bed)
            code, bdel = req("DELETE", "/api/contracts/backend_py_safe")
            assert code == 409, (code, bdel)
            code, dele = req("DELETE", "/api/contracts/probe_custom")
            assert code == 200 and dele.get("ok") is True, (code, dele)
            code, lst2 = req("GET", "/api/contracts")
            assert all(c["id"] != "probe_custom" for c in lst2["contracts"]), lst2

            # ---------- C. /api/contracts/test 六类断言 ----------
            # C1 file_exists + file_sha256_fixed 防篡改
            code, r_ok = req("POST", "/api/contracts/test", {"contracts": {"ensures": [
                {"type": "file_exists", "path": target},
                {"type": "file_sha256_fixed", "path": target, "sha256": h0},
            ]}})
            assert code == 200 and r_ok["ok"] is True and r_ok["passed"] == 2 and r_ok["failed"] == 0, (code, r_ok)
            with open(target, "a", encoding="utf-8") as f:
                f.write("X")  # 动一字节
            code, r_bad = req("POST", "/api/contracts/test", {"contracts": {"ensures": [
                {"type": "file_sha256_fixed", "path": target, "sha256": h0},
            ]}})
            assert code == 200 and r_bad["ok"] is False and r_bad["failed"] == 1, (code, r_bad)
            assert "sha256 mismatch" in r_bad["results"][0]["detail"], r_bad["results"][0]
            with open(target, "w", encoding="utf-8") as f:
                f.write("hello-contract")
            # C2 py_compile 正/反例
            good_py = wfile("good_mod.py", "def add(a, b):\n    return a + b\n")
            bad_py = wfile("bad_mod.py", "def broken(:\n    pass\n")
            code, r_py = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "py_compile", "files": [good_py]}]})
            assert code == 200 and r_py["ok"] is True and r_py["results"][0]["type"] == "py_compile", (code, r_py)
            code, r_py2 = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "py_compile", "files": [bad_py]}]})
            assert code == 200 and r_py2["ok"] is False and "py_compile failed" in r_py2["results"][0]["detail"], (code, r_py2)
            # C3 http_assert 本机 200 + json_eq（打本测试服务器 /health）
            code, r_http = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "http_assert", "url": base + "/health", "expect_status": 200, "json_eq": {"ok": True}},
                {"type": "http_assert", "url": base + "/health", "expect_status": 200, "json_eq": {"ok": False}},
            ]})
            assert code == 200 and r_http["passed"] == 1 and r_http["failed"] == 1, (code, r_http)
            assert r_http["results"][0]["ok"] is True and r_http["results"][1]["ok"] is False
            assert "json_eq mismatch" in r_http["results"][1]["detail"], r_http["results"][1]
            # 非本机 URL 一律 400
            code, r_evil = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "http_assert", "url": "http://192.168.1.9:8096/health"}]})
            assert code == 400, (code, r_evil)
            # C4 receipt_regex
            code, r_rx = req("POST", "/api/contracts/test", {
                "assertions": [{"type": "receipt_regex", "pattern": r"验收通过\s*\d+/\d+"}],
                "summary": "本轮验收通过 12/12", "raw_reply": ""})
            assert code == 200 and r_rx["ok"] is True, (code, r_rx)
            code, r_rx2 = req("POST", "/api/contracts/test", {
                "assertions": [{"type": "receipt_regex", "pattern": r"验收通过\s*\d+/\d+"}],
                "summary": "还没完成", "raw_reply": "failed"})
            assert code == 200 and r_rx2["ok"] is False, (code, r_rx2)
            # C5 html_inline_js_check 正/反例（node --check）
            good_html = wfile("good.html", "<html><body><script>var x = 1; function f(){ return x + 1; }</script></body></html>")
            bad_html = wfile("bad.html", "<html><body><script>function f( { return ;</script></body></html>")
            code, r_js = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "html_inline_js_check", "path": good_html}]})
            assert code == 200 and r_js["ok"] is True and "node --check ok" in r_js["results"][0]["detail"], (code, r_js)
            code, r_js2 = req("POST", "/api/contracts/test", {"assertions": [
                {"type": "html_inline_js_check", "path": bad_html}]})
            assert code == 200 and r_js2["ok"] is False and "node --check failed" in r_js2["results"][0]["detail"], (code, r_js2)
            # 白名单外断言类型 / 非法正则 → 400
            code, _ = req("POST", "/api/contracts/test", {"assertions": [{"type": "shell_exec", "cmd": "echo hi"}]})
            assert code == 400, code
            code, _ = req("POST", "/api/contracts/test", {"assertions": [{"type": "receipt_regex", "pattern": "([bad"}]})
            assert code == 400, code

            # ---------- D. requires 派发前门禁 ----------
            gate_file = os.path.join(work, "gate.txt")
            code, t_gate = req("POST", "/api/tasks", {
                "title": "门禁任务", "assignee": "agent-3", "acceptance": ["交付"],
                "contracts": {"requires": [{"type": "file_exists", "path": gate_file}],
                              "ensures": [{"type": "file_exists", "path": gate_file}]}})
            assert code == 201 and t_gate["contracts"]["requires"][0]["type"] == "file_exists", (code, t_gate)
            gid = t_gate["id"]
            sent_before = len(mock.sent)
            core.tick()
            assert len(mock.sent) == sent_before, "requires 未通过却派发了"
            assert core.get_task(gid)["status"] == "queued", core.get_task(gid)["status"]
            core.tick()  # 第二次 tick 不得重复刷审计事件
            blocked_ev = [e for e in core.read_events_since(0)
                          if e["kind"] == "task.contract_blocked" and e["task_id"] == gid]
            assert len(blocked_ev) == 1, len(blocked_ev)
            assert blocked_ev[0]["payload"]["phase"] == "requires" and blocked_ev[0]["payload"]["reasons"], blocked_ev[0]
            code, brd = req("GET", "/api/board")
            bt = next(t for t in brd["tasks"] if t["id"] == gid)
            assert bt["contract_blocked"] is True and bt["contract_block_reasons"], bt
            assert any("file_exists" in r for r in bt["contract_block_reasons"]), bt["contract_block_reasons"]
            # 补齐前置文件 → 门禁放行并派发
            wfile("gate.txt", "ready")
            core.tick()
            assert core.get_task(gid)["status"] == "running", core.get_task(gid)["status"]
            assert len(mock.sent) == sent_before + 1, len(mock.sent)
            code, brd2 = req("GET", "/api/board")
            bt2 = next(t for t in brd2["tasks"] if t["id"] == gid)
            assert bt2["contract_blocked"] is False and bt2["contract_block_reasons"] == [], bt2
            # 让该任务走完，避免占住 wuer 泳道
            att = core.get_task(gid)["attempts"][-1]
            mock.set_reply(att["dispatch_id"], receipt_text(gid, verify="验收通过 1/1"))
            core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
            core.tick()
            assert core.get_task(gid)["status"] == "done", core.get_task(gid)["status"]
            done_task = core.get_task(gid)
            assert done_task["attempts"][-1]["review"]["contract_ok"] is True, done_task["attempts"][-1]["review"]
            assert done_task["attempts"][-1]["review"]["contract_checks"][0]["ok"] is True
            # 未知 preset / 非法断言 → 400
            code, _ = req("POST", "/api/tasks", {"title": "坏契约", "assignee": "agent-3", "acceptance": ["a"],
                                                 "contracts": {"preset_id": "no_such_preset"}})
            assert code == 400, code
            code, _ = req("POST", "/api/tasks", {"title": "坏断言", "assignee": "agent-3", "acceptance": ["a"],
                                                 "contracts": {"ensures": [{"type": "eval", "code": "1"}]}})
            assert code == 400, code
            # PATCH /api/tasks 支持 contracts
            code, t_patch = req("POST", "/api/tasks", {"title": "PATCH契约", "assignee": "agent-3", "acceptance": ["a"]})
            assert code == 201 and t_patch["contracts"] == {}, t_patch
            code, t_patched = req("PATCH", "/api/tasks/%s" % t_patch["id"], {"contracts": {
                "requires": [{"type": "file_exists", "path": gate_file}]}})
            assert code == 200 and t_patched["contracts"]["requires"][0]["type"] == "file_exists", (code, t_patched)
            code, _ = req("PATCH", "/api/tasks/%s" % t_patch["id"], {"action": "cancel"})
            assert code == 200, code

            # ---------- E. 方案草案任务项支持 contracts（request → confirm 落库） ----------
            code, plan = req("POST", "/api/plans/request", {"goal": "契约草案", "coordinator_id": "manual", "tasks": [
                {"temp_id": "t1", "title": "带契约节点", "assignee": "agent-3", "acceptance": ["a"],
                 "contracts": {"requires": [{"type": "file_exists", "path": gate_file}]}}]})
            assert code == 200 and plan["state"] == "proposed", (code, plan)
            assert plan["items"][0]["contracts"]["requires"][0]["type"] == "file_exists", plan["items"][0]
            code, conf = req("POST", "/api/plans/%s/confirm" % plan["id"], {})
            assert code == 200 and conf["tasks"][0]["contracts"]["requires"][0]["type"] == "file_exists", (code, conf)
            code, _ = req("PATCH", "/api/tasks/%s" % conf["tasks"][0]["id"], {"action": "cancel"})
            assert code == 200, code

            # ---------- F. ensures 失败 → 免调指挥官自动打回；达上限停 needs_review ----------
            tamper_file = wfile("tamper.txt", "good-content")
            h_good = sha(tamper_file)
            with open(tamper_file, "w", encoding="utf-8") as f:
                f.write("bad-content!")  # 篡改：ensures 必然失败
            core.set_review_mode({"mode": "coordinator", "max_auto_retries": 1})
            coord_state["chats"].clear()
            code, t_fail = req("POST", "/api/tasks", {
                "title": "硬契约失败自动打回", "assignee": "agent-3", "acceptance": ["交付"],
                "contracts": {"ensures": [{"type": "file_sha256_fixed", "path": tamper_file, "sha256": h_good}]}})
            assert code == 201, (code, t_fail)
            fid = t_fail["id"]
            core.tick()
            assert core.get_task(fid)["status"] == "running", core.get_task(fid)["status"]
            a1 = core.get_task(fid)["attempts"][-1]
            mock.set_reply(a1["dispatch_id"], receipt_text(fid, verify="验收通过 1/1"))
            core.tick()
            tf1 = core.get_task(fid)
            assert tf1["status"] == "queued" and tf1["current_attempt"] == 2, (tf1["status"], tf1["current_attempt"])
            rev1 = tf1["attempts"][0]["review"]
            assert tf1["attempts"][0]["state"] == "rejected", tf1["attempts"][0]["state"]
            assert rev1["decision"] == "reject" and rev1["contract_ok"] is False, rev1
            assert rev1["contract_checks"][0]["ok"] is False and "sha256 mismatch" in rev1["contract_checks"][0]["detail"], rev1["contract_checks"]
            assert "硬契约失败" in rev1["notes"], rev1["notes"]
            assert len(coord_state["chats"]) == 0, "ensures 失败不应调用指挥官: %r" % coord_state["chats"]
            # attempt 2 仍失败 → 达上限（1）停在 needs_review，仍不调指挥官
            core.tick()
            assert core.get_task(fid)["status"] == "running", core.get_task(fid)["status"]
            a2 = core.get_task(fid)["attempts"][-1]
            mock.set_reply(a2["dispatch_id"], receipt_text(fid, verify="验收通过 1/1"))
            core.tick()
            tf2 = core.get_task(fid)
            assert tf2["status"] == "needs_review" and tf2["current_attempt"] == 2, (tf2["status"], tf2["current_attempt"])
            rev2 = tf2["attempts"][-1]["review"]
            assert rev2["decision"] == "max_auto_retries" and rev2["contract_ok"] is False, rev2
            assert rev2["manual_required"] is True and "硬契约失败" in rev2["notes"], rev2
            assert len(coord_state["chats"]) == 0, coord_state["chats"]
            # 清场：人工接受该任务
            code, _ = req("POST", "/api/review/%s" % fid, {"decision": "accept", "notes": "人工放行"})
            assert code == 200, code
            assert core.get_task(fid)["status"] == "done", core.get_task(fid)["status"]

            # ---------- G. ensures 全过：rule 自动 done；coordinator 收到 contract_checks ----------
            ok_file = wfile("ok.txt", "stable-content")
            h_ok = sha(ok_file)
            core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
            code, t_rule = req("POST", "/api/tasks", {
                "title": "rule 契约全过", "assignee": "agent-3", "acceptance": ["纯契约验收"],
                "contracts": {"ensures": [{"type": "file_sha256_fixed", "path": ok_file, "sha256": h_ok}]}})
            assert code == 201, (code, t_rule)
            rid = t_rule["id"]
            core.tick()
            assert core.get_task(rid)["status"] == "running", core.get_task(rid)["status"]
            ra = core.get_task(rid)["attempts"][-1]
            mock.set_reply(ra["dispatch_id"], receipt_text(rid, verify="验收通过 2/2"))
            core.tick()
            tr = core.get_task(rid)
            assert tr["status"] == "done", tr["status"]
            rrev = tr["attempts"][-1]["review"]
            assert rrev["contract_ok"] is True and rrev["contract_checks"][0]["ok"] is True, rrev
            assert rrev["decision"] == "accept" and rrev["by"] == "auto:rule", rrev

            core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
            coord_state["chats"].clear()
            coord_state["queue"] = ["accept"]
            code, t_coord = req("POST", "/api/tasks", {
                "title": "coordinator 契约全过", "assignee": "agent-3", "acceptance": ["交付"],
                "contracts": {"ensures": [{"type": "file_exists", "path": ok_file}]}})
            assert code == 201, (code, t_coord)
            cid_t = t_coord["id"]
            core.tick()
            assert core.get_task(cid_t)["status"] == "running", core.get_task(cid_t)["status"]
            ca = core.get_task(cid_t)["attempts"][-1]
            mock.set_reply(ca["dispatch_id"], receipt_text(cid_t, verify="验收通过 2/2"))
            core.tick()
            tc = core.get_task(cid_t)
            assert tc["status"] == "done", tc["status"]
            crev = tc["attempts"][-1]["review"]
            assert crev["by"] == "auto:coordinator" and crev["contract_ok"] is True, crev
            assert crev["contract_checks"][0]["ok"] is True, crev["contract_checks"]
            assert len(coord_state["chats"]) == 1, len(coord_state["chats"])
            chat_payload = json.dumps(coord_state["chats"][0], ensure_ascii=False)
            assert "contract_checks" in chat_payload and "contract_ok" in chat_payload, chat_payload[:300]
            return ("templates=3 CRUD/test ok; requires block+dedup+board ok; ensures reject w/o coordinator ok; "
                    "cap needs_review ok; sha256 tamper ok; rule/coordinator pass ok")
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
    finally:
        try:
            coord_srv.shutdown()
        except Exception:
            pass

def test_spec_first_contract_discipline():
    """T-20261223-009：Spec-First 契约驱动开发规程（skill_prompt）与未闭合契约目标（Open Goals）增量收敛注入。"""
    from wb_adapters import build_natural_dispatch_text
    d, core, mock = make_core()
    try:
        # ---------- A. 内置 3 套模板预置精炼 skill_prompt 并落盘 ----------
        by_id = {c["id"]: c for c in core.list_contracts()["contracts"]}
        for bid in ("backend_py_safe", "frontend_html_safe", "readonly_probe"):
            sp = by_id[bid].get("skill_prompt") or ""
            assert sp, "内置模板缺 skill_prompt: %s" % bid
            for kw in ("实现修改", "契约断言核验", "最小复现自测"):
                assert kw in sp, (bid, kw)
            assert "严禁" in sp and ("篡改" in sp or "绕过" in sp), (bid, sp)
            assert "先读清本轮机械核验清单" in sp, (bid, sp)
        with open(os.path.join(d, "contracts.json"), "r", encoding="utf-8") as f:
            disk = {c["id"]: c for c in json.load(f)["contracts"]}
        assert disk["backend_py_safe"]["skill_prompt"] == by_id["backend_py_safe"]["skill_prompt"]
        assert disk["readonly_probe"]["skill_prompt"] == by_id["readonly_probe"]["skill_prompt"]

        # ---------- A2. 旧数据缺失 skill_prompt：内置回填默认规程，自定义回填空串，并落盘 ----------
        d_old = mk_tmp()
        legacy = {"version": 1, "contracts": [
            {"id": "backend_py_safe", "name": "旧内置", "description": "legacy", "builtin": True,
             "requires": [], "ensures": []},
            {"id": "legacy_custom", "name": "旧自定义", "description": "legacy", "builtin": False,
             "requires": [], "ensures": []},
        ]}
        with open(os.path.join(d_old, "contracts.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(legacy, ensure_ascii=False))
        core_old = Core(data_dir=d_old, adapters={"agent-3": MockAdapter("agent-3")}, poll_interval_s=0)
        try:
            old_by = {c["id"]: c for c in core_old.list_contracts()["contracts"]}
            assert "实现修改" in (old_by["backend_py_safe"].get("skill_prompt") or ""), old_by["backend_py_safe"]
            assert old_by["legacy_custom"].get("skill_prompt") == "", old_by["legacy_custom"]
            assert "frontend_html_safe" in old_by and old_by["frontend_html_safe"].get("skill_prompt"), list(old_by)
            with open(os.path.join(d_old, "contracts.json"), "r", encoding="utf-8") as f:
                disk_old = {c["id"]: c for c in json.load(f)["contracts"]}
            assert "实现修改" in disk_old["backend_py_safe"]["skill_prompt"], "旧内置回填未落盘"
            assert disk_old["legacy_custom"]["skill_prompt"] == "", disk_old["legacy_custom"]
        finally:
            core_old.close()

        # ---------- B. 自定义契约 skill_prompt CRUD（create / get / update / 清空 / delete） ----------
        c_created = core.create_contract({"id": "spec_custom", "name": "自定义规程", "description": "t",
                                          "skill_prompt": "自定义 Spec-First 规程：先读契约清单再改代码",
                                          "ensures": []})
        assert c_created["skill_prompt"] == "自定义 Spec-First 规程：先读契约清单再改代码", c_created
        assert core.get_contract("spec_custom")["skill_prompt"] == c_created["skill_prompt"]
        c_upd = core.update_contract("spec_custom", {"skill_prompt": "自定义规程 v2：分离修改/核验/自测"})
        assert c_upd["skill_prompt"] == "自定义规程 v2：分离修改/核验/自测", c_upd
        with open(os.path.join(d, "contracts.json"), "r", encoding="utf-8") as f:
            disk_c = {c["id"]: c for c in json.load(f)["contracts"]}
        assert disk_c["spec_custom"]["skill_prompt"] == "自定义规程 v2：分离修改/核验/自测"
        c_clr = core.update_contract("spec_custom", {"skill_prompt": ""})
        assert c_clr["skill_prompt"] == "", c_clr
        core.delete_contract("spec_custom")

        # ---------- C. contract_discipline 组装：内置 / 任务级自定义 / 无契约 ----------
        disc_builtin = core._build_contract_discipline({"contracts": {"preset_id": "backend_py_safe"}})
        assert disc_builtin["preset_id"] == "backend_py_safe" and disc_builtin["preset_name"] == "通用 Python 后端安全契约", disc_builtin
        assert "实现修改" in disc_builtin["skill_prompt"] and "严禁" in disc_builtin["skill_prompt"], disc_builtin
        es = disc_builtin["ensures_summary"]
        assert len(es) == 2 and any("py_compile" in x for x in es) and any("receipt_regex" in x for x in es), es
        disc_inline = core._build_contract_discipline({"contracts": {"ensures": [{"type": "file_exists", "path": "D:/x"}]}})
        assert disc_inline and disc_inline["preset_id"] == "" and disc_inline["ensures_summary"] and "file_exists" in disc_inline["ensures_summary"][0], disc_inline
        assert core._build_contract_discipline({"contracts": {}}) is None
        assert core._build_contract_discipline({}) is None

        # ---------- D. 首轮派发正文：Spec-First 规程 + ensures 清单（结构化 & 自然对话） ----------
        work = mk_tmp()
        missing = os.path.join(work, "must_exist.txt")
        core.create_contract({"id": "spec_guard", "name": "Spec 收敛契约",
                              "skill_prompt": "自定义规程：先读 ensures 清单，再分离实现/核验/自测，严禁绕过断言。",
                              "ensures": [
                                  {"type": "file_exists", "path": missing},
                                  {"type": "receipt_regex", "pattern": "验收通过"},
                              ]})
        core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
        t = core.create_task({"title": "Spec 规程派发", "brief": "验证规程注入", "assignee": "agent-3",
                              "acceptance": ["纯契约验收"], "contracts": {"preset_id": "spec_guard"}})
        tid = t["id"]
        assert t["open_contract_goals_count"] == 0, t
        core.tick()
        assert core.get_task(tid)["status"] == "running", core.get_task(tid)["status"]
        s1 = mock.sent[-1]
        assert s1["attempt_no"] == 1, s1["attempt_no"]
        d1 = s1["contract_discipline"]
        assert d1 and d1["preset_id"] == "spec_guard" and d1["preset_name"] == "Spec 收敛契约", d1
        assert d1["skill_prompt"] == "自定义规程：先读 ensures 清单，再分离实现/核验/自测，严禁绕过断言。", d1
        assert len(d1["ensures_summary"]) == 2 and "file_exists" in d1["ensures_summary"][0] and "receipt_regex" in d1["ensures_summary"][1], d1["ensures_summary"]
        assert missing in d1["ensures_summary"][0], d1["ensures_summary"][0]
        assert not s1["open_contract_goals"], s1["open_contract_goals"]
        txt1 = s1["text"]
        assert "【契约驱动开发规程（Spec-First）】" in txt1 and "自定义规程：先读 ensures 清单" in txt1, txt1
        assert "本轮机械核验清单" in txt1 and missing in txt1 and "receipt_regex" in txt1, txt1
        assert "【未闭合契约目标" not in txt1, txt1
        nat1 = build_natural_dispatch_text(s1["payload"], "⟨wb:test⟩")
        assert "【契约驱动开发规程（Spec-First）】" in nat1 and "Spec 收敛契约（spec_guard）" in nat1, nat1
        assert missing in nat1 and "本轮机械核验清单" in nat1 and "【未闭合契约目标" not in nat1, nat1

        # ---------- E. ensures 失败打回后，第 2 轮重派精确携带 open_contract_goals 与失败原因 ----------
        mock.set_reply(s1["dispatch_id"], receipt_text(tid, verify="验收通过 1/1"))
        core.tick()
        tf = core.get_task(tid)
        assert tf["status"] == "queued" and tf["current_attempt"] == 2, (tf["status"], tf["current_attempt"])
        rev1 = tf["attempts"][0]["review"]
        assert rev1["contract_ok"] is False and rev1["contract_checks"][0]["ok"] is False, rev1
        assert tf["open_contract_goals_count"] == 1, tf["open_contract_goals_count"]
        bt = next(x for x in core.board()["tasks"] if x["id"] == tid)
        assert bt["open_contract_goals_count"] == 1, bt.get("open_contract_goals_count")
        snap_t = next(x for x in core._board_snapshot()["tasks"] if x["id"] == tid)
        assert snap_t["open_contract_goals_count"] == 1, snap_t
        core.tick()
        assert core.get_task(tid)["status"] == "running", core.get_task(tid)["status"]
        s2 = mock.sent[-1]
        assert s2["attempt_no"] == 2 and s2["task_id"] == tid, (s2["attempt_no"], s2["task_id"])
        goals = s2["open_contract_goals"]
        assert isinstance(goals, list) and len(goals) == 1, goals
        g = goals[0]
        assert g["type"] == "file_exists" and g["target"] == missing and g["attempt_no"] == 1, g
        assert "path not found" in g["reason"], g
        assert s2["contract_discipline"] and s2["contract_discipline"]["preset_id"] == "spec_guard", s2["contract_discipline"]
        txt2 = s2["text"]
        assert "【契约驱动开发规程（Spec-First）】" in txt2, txt2
        assert "【未闭合契约目标（Open Goals · 逐条修复后再交卷）】" in txt2, txt2
        assert "逐条读取未闭合失败项 → 局部定点修复 → 增量复跑验证 → 零剩余再交卷" in txt2, txt2
        assert "file_exists" in txt2 and missing in txt2 and "失败原因：" in txt2 and "path not found" in txt2, txt2
        assert "第 1 轮未闭合" in txt2, txt2
        nat2 = build_natural_dispatch_text(s2["payload"], "⟨wb:test⟩")
        assert "【未闭合契约目标（Open Goals · 逐条修复后再交卷）】" in nat2 and missing in nat2 and "path not found" in nat2, nat2
        assert "【契约驱动开发规程（Spec-First）】" in nat2, nat2

        # ---------- F. 局部修复 → 第 2 轮交卷通过 → open goals 归零 ----------
        with open(missing, "w", encoding="utf-8") as f:
            f.write("fixed")
        mock.set_reply(s2["dispatch_id"], receipt_text(tid, verify="验收通过 2/2"))
        core.tick()
        td = core.get_task(tid)
        assert td["status"] == "done", td["status"]
        assert td["attempts"][-1]["review"]["contract_ok"] is True, td["attempts"][-1]["review"]
        assert td["open_contract_goals_count"] == 0, td["open_contract_goals_count"]
        bt2 = next(x for x in core.board()["tasks"] if x["id"] == tid)
        assert bt2["open_contract_goals_count"] == 0, bt2.get("open_contract_goals_count")
        return ("builtin skill_prompt ok; legacy backfill ok; CRUD ok; attempt1 Spec-First+ensures ok; "
                "attempt2 open_contract_goals exact + natural text ok; board/snapshot count ok; converge to 0 ok")
    finally:
        try:
            core.close()
        except Exception:
            pass

def test_generic_project_contracts():
    """通用跨项目契约：{project_root}/{locked_py_files}/{locked_html_files} 动态展开、v1->v2 迁移、跨项目零硬编码核验。"""
    d = mk_tmp()
    proj_py = os.path.join(d, "ext_py_repo")
    proj_web = os.path.join(d, "ext_web_repo")
    os.makedirs(proj_py, exist_ok=True)
    os.makedirs(proj_web, exist_ok=True)
    good_py = os.path.join(proj_py, "app.py")
    bad_py = os.path.join(proj_py, "broken.py")
    good_html = os.path.join(proj_web, "index.html")
    bad_html = os.path.join(proj_web, "bad.html")
    open(good_py, "w", encoding="utf-8").write("x = 1 + 2\n")
    open(bad_py, "w", encoding="utf-8").write("def broken(:\n  pass\n")
    open(good_html, "w", encoding="utf-8").write("<html><script>const a = 1 + 2;</script></html>")
    open(bad_html, "w", encoding="utf-8").write("<html><script>const a = (;</script></html>")
    open(os.path.join(proj_py, "README.md"), "w", encoding="utf-8").write("# ext py\n")

    core = Core(data_dir=d, adapters={
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp"),
        "agent-3": UnimplementedAdapter("agent-3", "Agent-3", "cdp"),
    }, poll_interval_s=0)
    try:
        core.create_project({"id": "proj_py", "name": "外部 Python 项目", "root_dir": proj_py})
        core.create_project({"id": "proj_web", "name": "外部前端项目", "root_dir": proj_web})

        # 1) backend_py_safe 对 proj_py 的合法 .py 通过、语法错误 .py 失败
        r_ok = core.test_contracts({"preset_id": "backend_py_safe", "project_id": "proj_py",
                                    "locks": [good_py], "summary": "验收通过 PASS"})
        assert r_ok["ok"] is True and r_ok["passed"] == 2, r_ok
        r_bad = core.test_contracts({"preset_id": "backend_py_safe", "project_id": "proj_py",
                                     "locks": [bad_py], "summary": "验收通过 PASS"})
        assert r_bad["ok"] is False and r_bad["results"][0]["type"] == "py_compile" and r_bad["results"][0]["ok"] is False, r_bad

        # 2) frontend_html_safe 对 proj_web 的合法 .html 通过、语法错误 .html 失败
        h_ok = core.test_contracts({"preset_id": "frontend_html_safe", "project_id": "proj_web",
                                    "locks": [good_html], "summary": "已完成 OK"})
        assert h_ok["ok"] is True and h_ok["passed"] == 2, h_ok
        h_bad = core.test_contracts({"preset_id": "frontend_html_safe", "project_id": "proj_web",
                                     "locks": [bad_html], "summary": "已完成 OK"})
        assert h_bad["ok"] is False and h_bad["results"][0]["type"] == "html_inline_js_check" and h_bad["results"][0]["ok"] is False, h_bad

        # 3) readonly_probe 不依赖 8096/health，纯回执即过
        ro = core.test_contracts({"preset_id": "readonly_probe", "project_id": "proj_py", "summary": "只读探测完成"})
        assert ro["ok"] is True and ro["total"] == 1, ro

        # 4) {project_root} 占位符在 file_exists 中按项目根展开
        fe = core.test_contracts({"project_id": "proj_py",
                                  "assertions": [{"type": "file_exists", "path": "{project_root}/README.md"}]})
        assert fe["ok"] is True, fe
        fe_miss = core.test_contracts({"project_id": "proj_web",
                                       "assertions": [{"type": "file_exists", "path": "{project_root}/README.md"}]})
        assert fe_miss["ok"] is False, fe_miss

        # 5) 无 .py 文件项目跑 backend_py_safe 不误报（显式 skipped）
        r_skip = core.test_contracts({"preset_id": "backend_py_safe", "project_id": "proj_web", "summary": "PASS"})
        assert r_skip["ok"] is True and "skipped" in r_skip["results"][0]["detail"], r_skip
        return "generic backend_py_safe/frontend_html_safe/readonly_probe + {project_root}/{locked_*_files} + skip-on-empty ok"
    finally:
        core.close()
