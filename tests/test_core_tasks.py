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
    EVENT_FIELDS,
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


def test_state_machine_flow():
    d, core, mock = make_core()
    t = core.create_task({
        "title": "写报告", "brief": "完整上下文", "assignee": "agent-3",
        "acceptance": ["a1", {"text": "a2", "check": {"type": "file_exists", "target": "x"}}],
    })
    assert t["status"] == "queued" and t["current_attempt"] == 0 and t["attempts"] == [], t
    core.tick()
    t = core.get_task(t["id"])
    assert t["status"] == "running", t["status"]
    assert t["current_attempt"] == 1 and len(t["attempts"]) == 1
    att = t["attempts"][0]
    assert att["attempt_no"] == 1 and att["dispatch_id"] and att["cursor_before"] == "0"
    assert att["anchor"].startswith("⟨wb:") and att["state"] == "running"
    assert len(mock.sent) == 1
    text = mock.sent[0]["text"]
    assert text.startswith("[工作台任务 %s | 第 1 轮 | 锚 ⟨wb:" % t["id"]), text[:80]
    assert "---WORKBENCH-RECEIPT---" in text and "---END-RECEIPT---" in text

    mock.set_reply(att["dispatch_id"], receipt_text(t["id"]))
    core.tick()
    t = core.get_task(t["id"])
    assert t["status"] == "needs_review", t["status"]
    r = t["attempts"][0]["result"]
    assert r["source"] == "bridge" and r["summary"] == "自测通过 12/12"
    assert r["evidence"] == ["D:/a.txt", "D:/b.txt"] and r["receipt_found"] is True
    res = core.review_task(t["id"], {"decision": "accept", "notes": "ok"})
    assert res["task"]["status"] == "done"
    assert res["attempt"]["review"]["decision"] == "accept" and res["attempt"]["state"] == "accepted"

    evs = core.read_events_since(0)
    kinds = [e["kind"] for e in evs]
    for k in ("task.created", "dispatch.dispatching", "dispatch.sent", "dispatch.reply", "review.done", "task.done"):
        assert k in kinds, "missing event %s in %s" % (k, kinds)
    assert kinds.index("dispatch.dispatching") < kinds.index("dispatch.sent")
    # events.jsonl 每行恰好 8 字段
    with open(core.events_path, "r", encoding="utf-8") as f:
        lines = [json.loads(ln) for ln in f if ln.strip()]
    assert lines and all(tuple(sorted(x.keys())) == tuple(sorted(EVENT_FIELDS)) for x in lines), lines[0].keys()
    # WAL 模式
    assert core.conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    core.close()
    return "events=%d, attempt1=dispatch_id+cursor+anchor, result.receipt_found=true" % len(evs)


# --------------------------------------------------------------------------- 2
def test_dependency_block_unblock():
    d, core, mock = make_core()
    a = core.create_task({"title": "A", "acceptance": ["ok"], "assignee": "agent-3"})
    b = core.create_task({"title": "B", "acceptance": ["ok"], "assignee": "agent-3", "deps": [a["id"]]})
    assert a["status"] == "queued" and b["status"] == "blocked"
    board = core.board()
    bt = [x for x in board["tasks"] if x["id"] == b["id"]][0]
    assert bt["dep_warning"] is False and bt["dep_problems"][0]["task_id"] == a["id"]
    core.tick()
    assert core.get_task(a["id"])["status"] == "running"
    assert core.get_task(b["id"])["status"] == "blocked"
    att_a = core.get_task(a["id"])["attempts"][0]
    mock.set_reply(att_a["dispatch_id"], receipt_text(a["id"]))
    core.tick()
    assert core.get_task(a["id"])["status"] == "needs_review"
    assert core.get_task(b["id"])["status"] == "blocked", "上游未 done 前下游仍应阻塞"
    core.review_task(a["id"], {"decision": "accept"})
    assert core.get_task(b["id"])["status"] == "queued", "上游 done 后下游应自动解锁"
    kinds = [e["kind"] for e in core.read_events_since(0)]
    assert "task.unblocked" in kinds
    # 让 B 完成，腾出泳道
    core.tick()
    tb = core.get_task(b["id"])
    assert tb["status"] == "running"
    mock.set_reply(tb["attempts"][0]["dispatch_id"], receipt_text(b["id"]))
    core.tick()
    core.review_task(b["id"], {"decision": "accept"})
    assert core.get_task(b["id"])["status"] == "done"

    # 前置失败：C 失败 → D 仍 blocked 且 dep_warning=true；人工 unblock
    c = core.create_task({"title": "C", "acceptance": ["ok"], "assignee": "agent-3"})
    dd = core.create_task({"title": "D", "acceptance": ["ok"], "assignee": "agent-3", "deps": [c["id"]]})
    assert dd["status"] == "blocked"
    core.tick()
    tc = core.get_task(c["id"])
    assert tc["status"] == "running"
    mock.set_reply(tc["attempts"][0]["dispatch_id"], "出错了", state="error")
    core.tick()
    tc = core.get_task(c["id"])
    assert tc["status"] == "failed" and "bridge_error" in (tc["reason"] or ""), tc
    bd = core.board()
    dt = [x for x in bd["tasks"] if x["id"] == dd["id"]][0]
    assert dt["status"] == "blocked" and dt["dep_warning"] is True, dt
    assert dt["dep_problems"] == [{"task_id": c["id"], "status": "failed"}]
    # 依赖 failed 的新建任务同样 blocked + 告警
    e = core.create_task({"title": "E", "acceptance": ["ok"], "assignee": "agent-3", "deps": [c["id"]]})
    assert e["status"] == "blocked"
    bd2 = core.board()
    et = [x for x in bd2["tasks"] if x["id"] == e["id"]][0]
    assert et["dep_warning"] is True
    # 人工解除依赖
    u = core.unblock_task(dd["id"], {})
    assert u["status"] == "queued" and u["deps"] == []
    # 非 blocked 不能 unblock
    try:
        core.unblock_task(a["id"], {})
        raise AssertionError("unblock on done should fail")
    except WorkbenchError as ex:
        assert ex.status == 409
    # failed → retry（attempt_no+1）
    r = core.patch_task(c["id"], {"action": "retry"})
    assert r["status"] == "queued" and r["current_attempt"] == 2
    core.tick()
    tc2 = core.get_task(c["id"])
    assert tc2["status"] == "running" and tc2["attempts"][-1]["attempt_no"] == 2
    assert tc2["attempts"][-1]["dispatch_id"] != tc["attempts"][0]["dispatch_id"]
    # cancel 未终态
    cancelled = core.patch_task(e["id"], {"action": "cancel"})
    assert cancelled["status"] == "cancelled"
    core.close()
    return "blocked→auto-unblocked(deps_done); failed→dep_warning=true→manual unblock; retry attempt2"

def test_restart_recovery_no_resend():
    # A: 无法确认 → failed(service_restarted)，不重发
    d = mk_tmp()
    mock1 = MockAdapter("agent-3")
    c1 = Core(data_dir=d, adapters={"agent-3": mock1}, poll_interval_s=0)
    t = c1.create_task({"title": "R", "acceptance": ["a"], "assignee": "agent-3"})
    c1.tick()
    t = c1.get_task(t["id"])
    assert t["status"] == "running" and len(mock1.sent) == 1
    old_dispatch = t["attempts"][0]["dispatch_id"]
    c1.close()  # 模拟进程退出

    mock2 = MockAdapter("agent-3")  # poll 默认 running；send 计数从 0 开始
    c2 = Core(data_dir=d, adapters={"agent-3": mock2}, poll_interval_s=0)
    outcomes = c2.recover()
    t2 = c2.get_task(t["id"])
    assert t2["status"] == "failed" and t2["reason"] == "service_restarted", (t2["status"], t2["reason"])
    assert len(mock2.sent) == 0, "重启对账绝不允许重发"
    assert len(mock2.poll_calls) == 1, "只 poll 一次: %s" % mock2.poll_calls
    assert t2["attempts"][0]["state"] == "failed"
    assert outcomes and outcomes[0]["outcome"] == "failed"
    rec = [e for e in c2.read_events_since(0) if e["kind"] == "recovery.reconciled"]
    assert rec and rec[-1]["payload"]["reason"] == "service_restarted" and rec[-1]["payload"]["resent"] is False
    # 再 recover 一次：已无 dispatching/running，不再 poll
    assert c2.recover() == [] and len(mock2.poll_calls) == 1
    # 人工 retry → 新轮次、新 dispatch_id
    r = c2.patch_task(t["id"], {"action": "retry"})
    assert r["status"] == "queued" and r["current_attempt"] == 2
    c2.tick()
    t3 = c2.get_task(t["id"])
    assert t3["status"] == "running" and len(mock2.sent) == 1
    a2 = t3["attempts"][-1]
    assert a2["attempt_no"] == 2 and a2["dispatch_id"] != old_dispatch
    c2.close()

    # B: 对账 poll 能拿到回执 → needs_review，同样不重发
    d2 = mk_tmp()
    mock3 = MockAdapter("agent-3")
    c3 = Core(data_dir=d2, adapters={"agent-3": mock3}, poll_interval_s=0)
    tb = c3.create_task({"title": "R2", "acceptance": ["a"], "assignee": "agent-3"})
    c3.tick()
    tb = c3.get_task(tb["id"])
    disp = tb["attempts"][0]["dispatch_id"]
    c3.close()
    mock4 = MockAdapter("agent-3")
    mock4.set_reply(disp, receipt_text(tb["id"], "D:/r2.txt", "对账拿到回执"))
    c4 = Core(data_dir=d2, adapters={"agent-3": mock4}, poll_interval_s=0)
    out4 = c4.recover()
    tb4 = c4.get_task(tb["id"])
    assert tb4["status"] == "needs_review", tb4["status"]
    assert len(mock4.sent) == 0 and len(mock4.poll_calls) == 1
    assert tb4["attempts"][0]["result"]["summary"] == "对账拿到回执"
    assert out4 and out4[0]["outcome"] == "needs_review"
    c4.close()
    return "restart: poll×1, send×0, failed(service_restarted); retry→attempt2 new dispatch_id; poll=done→needs_review"


# --------------------------------------------------------------------------- 5
def test_manual_receipt_and_round_isolation():
    d, core, mock = make_core()
    t = core.create_task({"title": "M", "acceptance": ["a"], "assignee": "agent-3"})
    core.tick()
    t = core.get_task(t["id"])
    assert t["status"] == "running"
    d1 = t["attempts"][0]["dispatch_id"]
    # 人工补录回执（running 状态）
    t = core.manual_receipt(t["id"], {"summary": "人工粘贴的回执", "evidence": ["D:/x.txt"], "raw_reply": "窗口原文"})
    assert t["status"] == "needs_review"
    r1 = t["attempts"][0]["result"]
    assert r1["source"] == "manual" and r1["summary"] == "人工粘贴的回执" and r1["evidence"] == ["D:/x.txt"]
    # 打回 → rejected → queued(attempt_no+1)
    res = core.review_task(t["id"], {"decision": "reject", "notes": "证据不足"})
    t = core.get_task(t["id"])
    assert t["status"] == "queued" and t["current_attempt"] == 2
    assert t["attempts"][0]["review"]["decision"] == "reject" and t["attempts"][0]["state"] == "rejected"
    # 重派第 2 轮
    core.tick()
    t = core.get_task(t["id"])
    assert t["status"] == "running" and len(t["attempts"]) == 2
    a2 = t["attempts"][1]
    assert a2["attempt_no"] == 2 and a2["dispatch_id"] != d1
    assert len(mock.sent) == 2 and mock.sent[1]["attempt_no"] == 2
    assert "第 2 轮" in mock.sent[1]["text"]
    mock.set_reply(a2["dispatch_id"], receipt_text(t["id"], "D:/y.txt", "第2轮验证通过"))
    core.tick()
    t = core.get_task(t["id"])
    assert t["status"] == "needs_review"
    assert t["attempts"][0]["result"]["source"] == "manual", "第 1 轮结果不得被覆盖"
    assert t["attempts"][1]["result"]["summary"] == "第2轮验证通过"
    # 验收只认最新轮次
    res = core.review_task(t["id"], {"decision": "accept", "notes": "第2轮通过"})
    assert res["attempt"]["attempt_no"] == 2
    t = core.get_task(t["id"])
    assert t["status"] == "done" and t["current_attempt"] == 2
    assert t["attempts"][0]["review"]["decision"] == "reject"
    assert t["attempts"][1]["review"]["decision"] == "accept"
    # 终态不可再验收
    try:
        core.review_task(t["id"], {"decision": "accept"})
        raise AssertionError("review on done should 409")
    except WorkbenchError as ex:
        assert ex.status == 409
    # 降级全文（无尾块）
    t2 = core.create_task({"title": "M2", "acceptance": ["a"], "assignee": "agent-3"})
    core.tick()
    t2 = core.get_task(t2["id"])
    assert t2["status"] == "running"
    mock.set_reply(t2["attempts"][0]["dispatch_id"], "纯文本回复，没有尾块")
    core.tick()
    t2 = core.get_task(t2["id"])
    r = t2["attempts"][0]["result"]
    assert t2["status"] == "needs_review" and r["receipt_found"] is False and r["evidence"] == []
    assert "纯文本回复" in r["summary"]
    # 非允许状态（blocked）manual-receipt → 409
    tb = core.create_task({"title": "MB", "acceptance": ["a"], "assignee": "agent-3", "deps": [t2["id"]]})
    assert tb["status"] == "blocked"
    try:
        core.manual_receipt(tb["id"], {"summary": "不应允许"})
        raise AssertionError("manual receipt on blocked should 409")
    except WorkbenchError as ex:
        assert ex.status == 409
    core.close()
    return "manual-receipt→needs_review; reject→queued(attempt2)→running→needs_review; attempt1.review=reject kept; accept→done; fallback ok"


# --------------------------------------------------------------------------- 6
def test_receipt_parse_unit():
    p = parse_receipt("说明\n---WORKBENCH-RECEIPT---\ntask_id: T-1\nstatus: done\nartifacts: a.txt, b.txt\nverify: OK 3/3\n---END-RECEIPT---")
    assert p["receipt_found"] is True and p["summary"] == "OK 3/3" and p["evidence"] == ["a.txt", "b.txt"]
    p2 = parse_receipt("没有尾块，只有正文")
    assert p2["receipt_found"] is False and p2["fallback"] is True and p2["summary"] == "没有尾块，只有正文"
    text = build_dispatch_text({"id": "T-20261221-001", "attempt_no": 2, "title": "T", "brief": "B",
                                "acceptance": ["a1", {"text": "a2"}]}, "⟨wb:12345678⟩")
    assert text.startswith("[工作台任务 T-20261221-001 | 第 2 轮 | 锚 ⟨wb:12345678⟩]")
    assert "1) a1" in text and "2) a2" in text and "---WORKBENCH-RECEIPT---" in text
    return "structured block + fallback + dispatch text format"

def test_lock_path_mutex_scheduling():
    d = mk_tmp()
    # 旧库兼容：先用 Core 建库并留一条存量任务，再 DROP COLUMN 模拟旧版 schema
    boot = Core(data_dir=d, adapters={"agent-3": MockAdapter("agent-3")})
    legacy = boot.create_task({"title": "legacy", "acceptance": ["ok"], "assignee": ""})
    boot.close()
    conn = sqlite3.connect(os.path.join(d, "workbench.db"))
    conn.execute("ALTER TABLE tasks DROP COLUMN locks_json")
    conn.commit()
    conn.close()

    mock_nizi = MockAdapter("agent-1", "Mock · Agent-1", "mock-nizi")
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    adapters = {
        "agent-1": mock_nizi,
        "agent-3": mock_wuer,
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    try:
        assert core.get_task(legacy["id"])["locks"] == [], "旧库迁移后存量任务应默认 []"
        assert "locks_json" in [r[1] for r in core.conn.execute("PRAGMA table_info(tasks)").fetchall()]

        # 草案任务项 locks 入口 + 规范化（大写/反斜杠/尾斜杠）
        plan = core.request_plan({"goal": "locks", "tasks": [
            {"temp_id": "t1", "title": "A", "acceptance": ["ok"], "assignee": "agent-1",
             "locks": ["D:\\src\\app.py"]},
            {"temp_id": "t2", "title": "B", "acceptance": ["ok"], "assignee": "agent-3",
             "locks": ["d:/src/app.py"]},
        ]})
        confirmed = core.confirm_plan(plan["id"], {"selected": ["t1", "t2"]})
        a, b = confirmed["tasks"]
        assert a["locks"] == ["d:/src/app.py"] and b["locks"] == ["d:/src/app.py"], (a["locks"], b["locks"])
        a = core.patch_task(a["id"], {"priority": 10})  # 保证 A 先拿写锁
        # POST 与 PATCH 入口：父子目录规范化
        c = core.create_task({"title": "C", "acceptance": ["ok"], "assignee": "agent-3",
                              "locks": ["D:/SRC/"], "priority": 5})
        assert c["locks"] == ["d:/src"], c["locks"]
        c = core.patch_task(c["id"], {"locks": ["D:/src"]})
        assert c["locks"] == ["d:/src"]
        b = core.patch_task(b["id"], {"priority": 1})

        # A 获得写锁；B（同文件）与 C（父子目录）都被拦
        core.tick()
        ta = core.get_task(a["id"])
        assert ta["status"] == "running" and len(mock_nizi.sent) == 1
        assert len(mock_wuer.sent) == 0, "路径锁冲突不应派发到 wuer"
        board = core.board()
        bt = {t["id"]: t for t in board["tasks"]}
        assert bt[a["id"]]["lock_waiting"] is False
        for tid in (b["id"], c["id"]):
            assert bt[tid]["lock_waiting"] is True, bt[tid]
            assert bt[tid]["lock_holders"] == [{"task_id": a["id"], "path": "d:/src/app.py"}], bt[tid]["lock_holders"]
        q = board["agents"]["agent-3"]["queue"]
        qb = [x for x in q if x["id"] == b["id"]][0]
        qc = [x for x in q if x["id"] == c["id"]][0]
        assert qb["lock_waiting"] and qc["lock_waiting"]
        assert qb["lock_holders"][0]["task_id"] == a["id"]
        assert [e["kind"] for e in core.read_events_since(0)].count("task.lock_waiting") == 2
        core.tick()
        assert [e["kind"] for e in core.read_events_since(0)].count("task.lock_waiting") == 2, "审计去重失败"

        # A 完成释放 → C（父目录，优先级高）先派发，B 继续等待 C
        mock_nizi.set_reply(ta["attempts"][0]["dispatch_id"], receipt_text(a["id"]))
        core.tick()
        assert core.get_task(a["id"])["status"] == "needs_review"
        core.review_task(a["id"], {"decision": "accept"})
        core.tick()
        assert len(mock_wuer.sent) == 1 and mock_wuer.sent[0]["task_id"] == c["id"], mock_wuer.sent
        assert core.get_task(c["id"])["status"] == "running"
        bt = {t["id"]: t for t in core.board()["tasks"]}
        assert bt[b["id"]]["lock_waiting"] is True
        assert bt[b["id"]]["lock_holders"] == [{"task_id": c["id"], "path": "d:/src"}], bt[b["id"]]["lock_holders"]

        # C 完成释放 → 同文件 B 自动派发
        tc = core.get_task(c["id"])
        mock_wuer.set_reply(tc["attempts"][0]["dispatch_id"], receipt_text(c["id"]))
        core.tick()
        core.review_task(c["id"], {"decision": "accept"})
        core.tick()
        assert len(mock_wuer.sent) == 2 and mock_wuer.sent[1]["task_id"] == b["id"], mock_wuer.sent
        bt = {t["id"]: t for t in core.board()["tasks"]}
        assert bt[b["id"]]["status"] == "running" and bt[b["id"]]["lock_waiting"] is False

        # failed / cancelled 同样释放：B 失败 → D 派发；D 取消 → E 派发
        mock_wuer.set_reply(core.get_task(b["id"])["attempts"][0]["dispatch_id"], "boom", state="error")
        core.tick()
        assert core.get_task(b["id"])["status"] == "failed"
        d = core.create_task({"title": "D", "acceptance": ["ok"], "assignee": "agent-3",
                              "locks": ["d:/src/app.py"]})
        core.tick()
        assert core.get_task(d["id"])["status"] == "running" and len(mock_wuer.sent) == 3
        core.patch_task(d["id"], {"action": "cancel"})
        e = core.create_task({"title": "E", "acceptance": ["ok"], "assignee": "agent-3",
                              "locks": ["D:\\src\\app.py"]})
        core.tick()
        assert core.get_task(e["id"])["status"] == "running" and len(mock_wuer.sent) == 4

        # POST/PATCH /api/tasks 端点确实透传并规范化 locks（不启调度器，避免干扰上面的时序）
        srv = build_server(core, "127.0.0.1", 0)
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        base = "http://127.0.0.1:%d" % srv.server_address[1]

        def req(method, path, body):
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            r = urllib.request.Request(base + path, data=data, method=method,
                                       headers={"Content-Type": "application/json; charset=utf-8"})
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        try:
            code, ht = req("POST", "/api/tasks", {"title": "HTTP locks", "acceptance": ["ok"],
                                                  "assignee": "", "locks": ["D:/HTTP/"]})
            assert code == 201 and ht["locks"] == ["d:/http"], (code, ht)
            code, ht2 = req("PATCH", "/api/tasks/" + ht["id"], {"locks": ["D:/HTTP/Sub"]})
            assert code == 200 and ht2["locks"] == ["d:/http/sub"], (code, ht2)
        finally:
            srv.shutdown()
            srv.server_close()
        return ("legacy locks_json migrated; plan locks normalized; same-file+parent conflict; "
                "done/failed/cancelled all release; lock_waiting events deduped; POST/PATCH verified")
    finally:
        core.close()


# --------------------------------------------------------------------------- 16
def test_auto_summary():
    """自动结项总结：人工/规则/指挥官三条 done 路径均触发；plan 与 batch 幂等去重；board 与 /api/summaries 返回。"""
    def rule_acceptance():
        return [{"text": "含通过", "check": {"type": "reply_contains", "text": "自测通过"}}]

    # ---- A) plan 全 done → plan 总结（人工验收路径）+ 去重 + SSE
    d, core, mock = make_core()
    try:
        plan = core.request_plan({"goal": "结项总结验证", "tasks": [
            {"temp_id": "t1", "title": "总结子任务一", "acceptance": ["a"], "assignee": "agent-3"},
            {"temp_id": "t2", "title": "总结子任务二", "acceptance": ["a"], "assignee": "agent-3"},
        ]})
        conf = core.confirm_plan(plan["id"], {"selected": ["t1", "t2"]})
        a, b = conf["tasks"]
        # 先完成 a，plan 未全 done → 不应有总结
        core.tick()
        mock.set_reply(core.get_task(a["id"])["attempts"][0]["dispatch_id"],
                       receipt_text(a["id"], "D:/sum1.txt", "自测通过 子任务一"))
        core.tick()
        core.review_task(a["id"], {"decision": "accept", "notes": "人工通过一"})
        assert core.list_summaries() == [], "plan 未全 done 不应生成总结"
        # 完成 b → plan 全 done → 生成 1 份 plan 总结
        core.tick()
        mock.set_reply(core.get_task(b["id"])["attempts"][0]["dispatch_id"],
                       receipt_text(b["id"], "D:/sum2.txt", "自测通过 子任务二"))
        core.tick()
        core.review_task(b["id"], {"decision": "accept", "notes": "人工通过二"})
        sums = core.list_summaries()
        assert len(sums) == 1, sums
        ps = sums[0]
        assert ps["scope_kind"] == "plan" and ps["scope_id"] == plan["id"], ps
        assert "完成任务数：2" in ps["markdown"] and "方案目标" in ps["markdown"], ps["markdown"]
        assert a["id"] in ps["markdown"] and b["id"] in ps["markdown"]
        assert "人工验收" in ps["markdown"]
        assert len(ps["tasks"]) == 2 and all(t["verifier"].startswith("人工验收") for t in ps["tasks"]), ps["tasks"]
        assert "子任务一" in ps["tasks"][0]["receipt_summary"] or "子任务一" in ps["markdown"]
        # 去重：同一 plan 再次 done 检查不重复生成
        core._maybe_summarize(b["id"])
        assert len(core.list_summaries()) == 1, "plan 总结应幂等去重"
        kinds = [e["kind"] for e in core.read_events_since(0)]
        assert kinds.count("plan.summarized") == 1, "plan.summarized 应恰好一次"
    finally:
        core.close()

    # ---- B) 无 plan_id 批次全清 → batch 总结（规则自动验收路径）+ 去重
    d2, core2, mock2 = make_core()
    try:
        core2.set_review_mode({"mode": "rule", "max_auto_retries": 2})
        c = core2.create_task({"title": "批次任务甲", "acceptance": rule_acceptance(), "assignee": "agent-3"})
        e = core2.create_task({"title": "批次任务乙", "acceptance": rule_acceptance(), "assignee": "agent-3"})
        core2.tick()
        mock2.set_reply(core2.get_task(c["id"])["attempts"][0]["dispatch_id"],
                        receipt_text(c["id"], "D:/batch1.txt", "自测通过 批次甲"))
        core2.tick()  # 甲 rule 自动 → done，但乙仍在途 → 不生成 batch
        assert core2.get_task(c["id"])["status"] == "done"
        assert core2.list_summaries() == [], "批次未全清不应生成总结"
        core2.tick()
        mock2.set_reply(core2.get_task(e["id"])["attempts"][0]["dispatch_id"],
                        receipt_text(e["id"], "D:/batch2.txt", "自测通过 批次乙"))
        core2.tick()  # 乙 rule 自动 → done，全板清空 → 生成 batch 总结
        assert core2.get_task(e["id"])["status"] == "done"
        sums = core2.list_summaries()
        assert len(sums) == 1, sums
        bs = sums[0]
        assert bs["scope_kind"] == "batch" and bs["scope_id"].startswith("batch-"), bs
        assert "完成任务数：2" in bs["markdown"] and "批次" in bs["title"], bs["markdown"]
        assert c["id"] in bs["markdown"] and e["id"] in bs["markdown"]
        assert len(bs["tasks"]) == 2 and all(t["verifier"].startswith("自动验收(rule)") for t in bs["tasks"]), bs["tasks"]
        core2._maybe_summarize(e["id"])
        assert len(core2.list_summaries()) == 1, "batch 总结应幂等去重"

        # board 与 /api/summaries 返回校验（core2 仍开着）
        srv2 = build_server(core2, "127.0.0.1", 0)
        port = srv2.server_address[1]
        base2 = "http://127.0.0.1:%d" % port
        threading.Thread(target=srv2.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

        def req(method, path):
            r = urllib.request.Request(base2 + path, method=method)
            with urllib.request.urlopen(r, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        try:
            code, board = req("GET", "/api/board")
            assert code == 200 and isinstance(board.get("summaries"), list), board.keys()
            assert len(board["summaries"]) == 1 and board["summaries"][0]["scope_kind"] == "batch"
            assert board["stats"]["summaries_total"] == 1
            code, data = req("GET", "/api/summaries")
            assert code == 200 and len(data["summaries"]) == 1, data
            assert data["summaries"][0]["scope_id"] == board["summaries"][0]["scope_id"]
        finally:
            srv2.shutdown()
            srv2.server_close()
    finally:
        core2.close()

    # ---- C) 指挥官自动验收路径也触发（复用 mock coordinator）
    decisions = {"queue": ["accept"]}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "sum-review-mock"}
        if method == "POST" and path == "/chat":
            return 200, {"reply": json.dumps({"decision": "accept", "checks": [], "notes": "指挥官通过"},
                                             ensure_ascii=False)}
        return 404, {"error": "not found"}

    srv, base = _start_mock_coord_server(handler)
    try:
        d3 = mk_tmp()
        cfg = {"version": 1, "active": "summock", "coordinators": [
            {"id": "manual", "kind": "manual", "name": "手动", "enabled": True, "config": {}},
            {"id": "summock", "kind": "http-json", "name": "总结评审 Mock", "enabled": True,
             "config": {"url": base + "/plan", "timeout_s": 10}},
        ]}
        with open(os.path.join(d3, "coordinators.json"), "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False))
        mock3 = MockAdapter("agent-3")
        core3 = Core(data_dir=d3, adapters={
            "agent-3": mock3,
            "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp:9223"),
            "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp:9222"),
        }, poll_interval_s=0)
        try:
            core3.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
            t = core3.create_task({"title": "指挥官验收任务", "acceptance": ["a"], "assignee": "agent-3"})
            core3.tick()
            mock3.set_reply(core3.get_task(t["id"])["attempts"][0]["dispatch_id"],
                            receipt_text(t["id"], "D:/coord.txt", "自测通过 指挥官"))
            core3.tick()
            t2 = core3.get_task(t["id"])
            assert t2["status"] == "done", t2["status"]
            sums = core3.list_summaries()
            assert len(sums) == 1 and sums[0]["scope_kind"] == "batch", sums
            assert "自动验收(coordinator)" in sums[0]["markdown"], sums[0]["markdown"]
        finally:
            core3.close()
    finally:
        srv.shutdown()

    # ---- D) T-20261224-015：done+skipped 全终态自动生成、按需 summarize 幂等/force、无任务 409
    d4, core4, mock4 = make_core()
    try:
        plan4 = core4.request_plan({"goal": "同草案自动总结目标", "tasks": [
            {"temp_id": "t1", "title": "子任务甲", "acceptance": ["a"], "assignee": "agent-3"},
            {"temp_id": "t2", "title": "子任务乙", "acceptance": ["a"], "assignee": "agent-3"},
        ]})
        conf4 = core4.confirm_plan(plan4["id"], {"selected": ["t1", "t2"]})
        a4, b4 = conf4["tasks"]
        # 先 skip t2（仍非全终态，不应自动生成），再完成 t1 → done+skipped 全终态自动生成
        core4.recover_task(b4["id"], {"action": "skip_unblock", "note": "无需重复执行"})
        assert core4.get_task(b4["id"])["status"] == "skipped"
        assert core4.list_summaries() == [], "done+skipped 未齐前不应自动生成总结"
        core4.tick()
        mock4.set_reply(core4.get_task(a4["id"])["attempts"][0]["dispatch_id"],
                        receipt_text(a4["id"], "D:/done_a.txt, D:/shared.txt", "验收通过 子任务甲"))
        core4.tick()
        core4.review_task(a4["id"], {"decision": "accept", "notes": "验收通过甲"})
        sums4 = core4.list_summaries()
        assert len(sums4) == 1, sums4
        ps4 = sums4[0]
        assert ps4["scope_kind"] == "plan" and ps4["scope_id"] == plan4["id"], ps4
        assert "同草案自动总结目标" in ps4["title"] and plan4["id"] in ps4["title"], ps4["title"]
        assert "done=1" in ps4["markdown"] and "skipped=1" in ps4["markdown"], ps4["markdown"]
        assert "D:/done_a.txt" in ps4["markdown"] and "去重产物清单" in ps4["markdown"], ps4["markdown"]
        assert ps4["markdown"].count("D:/done_a.txt") == 1, "去重产物清单不应重复列出同一路径"
        assert {t["status"] for t in ps4["tasks"]} == {"done", "skipped"}, ps4["tasks"]
        se4 = [e for e in core4.read_events_since(0) if e["kind"] == "plan.summarized"]
        assert len(se4) == 1, se4

        # HTTP 接口：幂等、force=true 刷新、未全终态按需生成、无任务 409
        srv4 = build_server(core4, "127.0.0.1", 0)
        base4 = "http://127.0.0.1:%d" % srv4.server_address[1]
        threading.Thread(target=srv4.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

        def req4(method, path, body=None):
            data = json.dumps(body).encode("utf-8") if body is not None else None
            r = urllib.request.Request(base4 + path, data=data, method=method,
                                       headers={"Content-Type": "application/json; charset=utf-8"} if data else {})
            with urllib.request.urlopen(r, timeout=8) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        try:
            # 幂等返回：created=False 且内容不变
            code, r_idem = req4("POST", "/api/plans/%s/summarize" % plan4["id"], {"force": False})
            assert code == 200 and r_idem["created"] is False, r_idem
            assert r_idem["summary"]["markdown"] == ps4["markdown"], "幂等不应改写已有总结"
            assert len(core4.list_summaries()) == 1

            # 未全终态已确认草案按需生成：首次 created=True
            plan_on = core4.request_plan({"goal": "按需生成未全终态目标", "tasks": [
                {"temp_id": "m1", "title": "按需子任务1", "acceptance": ["a"], "assignee": "agent-3"},
                {"temp_id": "m2", "title": "按需子任务2", "acceptance": ["a"], "assignee": "agent-3"},
            ]})
            core4.confirm_plan(plan_on["id"], {"selected": ["m1", "m2"]})
            code, r_new = req4("POST", "/api/plans/%s/summarize" % plan_on["id"])
            assert code == 200 and r_new["created"] is True, r_new
            prev_updated = r_new["summary"]["updated_at"]
            md_before = r_new["summary"]["markdown"]

            # force=true 强制重算：created=False，markdown 与 updated_at 刷新且保持唯一一行
            time.sleep(0.03)
            core4.conn.execute("UPDATE tasks SET title='按需子任务2-已改名' WHERE plan_id=? AND title='按需子任务2'",
                               (plan_on["id"],))
            core4.conn.commit()
            code, r_force = req4("POST", "/api/plans/%s/summarize" % plan_on["id"], {"force": True})
            assert code == 200 and r_force["created"] is False, r_force
            assert r_force["summary"]["updated_at"] > prev_updated, (prev_updated, r_force["summary"]["updated_at"])
            assert "按需子任务2-已改名" in r_force["summary"]["markdown"] and r_force["summary"]["markdown"] != md_before
            with core4.lock:
                cnt = core4.conn.execute(
                    "SELECT COUNT(*) AS n FROM summaries WHERE scope_kind='plan' AND scope_id=?",
                    (plan_on["id"],)).fetchone()["n"]
                ijson = core4.conn.execute(
                    "SELECT items_json FROM summaries WHERE scope_kind='plan' AND scope_id=?",
                    (plan_on["id"],)).fetchone()["items_json"]
            assert cnt == 1, "force 刷新不得新增重复行: %s" % cnt
            assert "按需子任务2-已改名" in ijson, "items_json 应同步更新"

            # 无任务草案（已建 plan 未 confirm 建卡）→ Core 抛 409 且 HTTP 返回 409
            empty_plan = core4.request_plan({"goal": "空草案无任务", "tasks": [
                {"temp_id": "e1", "title": "空子任务", "acceptance": ["a"], "assignee": "agent-3"},
            ]})
            try:
                core4.summarize_plan(empty_plan["id"])
                raise AssertionError("无任务草案应抛 WorkbenchError")
            except WorkbenchError as e:
                assert e.status == 409, e.status
            try:
                req4("POST", "/api/plans/%s/summarize" % empty_plan["id"], {"force": True})
                raise AssertionError("无任务草案 HTTP 应返回 409")
            except urllib.error.HTTPError as e:
                assert e.code == 409, e.code
                e.read()
        finally:
            srv4.shutdown()
            srv4.server_close()
    finally:
        core4.close()

    # ---- E) cancelled + done 全终态组合自动生成（cancel 最后收尾也触发）
    d5, core5, mock5 = make_core()
    try:
        plan5 = core5.request_plan({"goal": "cancel终态组合目标", "tasks": [
            {"temp_id": "c1", "title": "完成项", "acceptance": ["a"], "assignee": "agent-3"},
            {"temp_id": "c2", "title": "取消项", "acceptance": ["a"], "assignee": "agent-3"},
        ]})
        conf5 = core5.confirm_plan(plan5["id"], {"selected": ["c1", "c2"]})
        a5, b5 = conf5["tasks"]
        core5.tick()
        # 把 b5 恢复为 blocked/queued 以便取消（dispatching/running 不可直接 skip，这里直接通过状态恢复验证 cancel）
        mock5.set_reply(core5.get_task(a5["id"])["attempts"][0]["dispatch_id"],
                        receipt_text(a5["id"], "D:/cancel_mix.txt", "验收通过 完成项"))
        core5.tick()
        core5.review_task(a5["id"], {"decision": "accept", "notes": "验收通过"})
        # b5 尚在 running：patch_task 的 cancel 允许非终态直接取消 → 全终态（done+cancelled）自动触发
        srv5 = build_server(core5, "127.0.0.1", 0)
        base5 = "http://127.0.0.1:%d" % srv5.server_address[1]
        threading.Thread(target=srv5.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        try:
            data = json.dumps({"action": "cancel"}).encode("utf-8")
            rq = urllib.request.Request(base5 + "/api/tasks/%s" % b5["id"], data=data, method="PATCH",
                                        headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(rq, timeout=5) as resp:
                assert resp.status == 200
            sums5 = core5.list_summaries()
            assert len(sums5) == 1 and sums5[0]["scope_kind"] == "plan", sums5
            assert "cancelled=1" in sums5[0]["markdown"] and "done=1" in sums5[0]["markdown"], sums5[0]["markdown"]
        finally:
            srv5.shutdown()
            srv5.server_close()
    finally:
        core5.close()

    return ("plan 全 done→plan 总结(2 tasks)/幂等; 无 plan_id 全清→batch 总结(2 tasks)/幂等; "
            "coordinator 自动 done→触发; SSE plan.summarized; board+GET /api/summaries 返回; "
            "T-015: done+skipped/cancelled 终态自动总结 + POST summarize 幂等/force/无任务 409 ok")

def test_scheduler_pause_and_upstream_context():
    """T-20261222-009：全局暂停门控（settings/health/board 一致 + SSE + 持久化）与上游产物自动接力注入。"""
    from wb_adapters import build_natural_dispatch_text

    d = mk_tmp()
    mock_nizi = MockAdapter("agent-1", "Mock · Agent-1", "mock-nizi")
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    adapters = {
        "agent-1": mock_nizi,
        "agent-3": mock_wuer,
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    srv = None
    try:
        # 默认不暂停
        st0 = core.get_scheduler_state()
        assert st0["paused"] is False and st0["scheduler_paused"] is False, st0
        assert core.health()["scheduler_paused"] is False
        assert core.board()["scheduler_paused"] is False

        # 规则自动验收，用于验证暂停期 _tick_review 照常收尾
        core.set_review_mode({"mode": "rule", "max_auto_retries": 2})

        # 暂停前先派一个在途任务 A（nizi）
        upstream_artifacts = "D:/proof/up1.txt, D:/proof/up2.md"
        a = core.create_task({
            "title": "上游 A", "assignee": "agent-1",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        core.tick()
        ta = core.get_task(a["id"])
        assert ta["status"] == "running" and len(mock_nizi.sent) == 1, ta["status"]
        assert "【上游已完成依赖产物与结论】" not in mock_nizi.sent[0]["text"], "无 deps 不应带上游区块"

        srv = build_server(core, "127.0.0.1", 0)
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        base = "http://127.0.0.1:%d" % srv.server_address[1]

        def req(method, path, body=None):
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
            r = urllib.request.Request(base + path, data=data, method=method,
                                       headers={"Content-Type": "application/json; charset=utf-8"})
            try:
                with urllib.request.urlopen(r, timeout=5) as resp:
                    return resp.status, json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                return e.code, json.loads(e.read().decode("utf-8"))

        code, g0 = req("GET", "/api/settings/scheduler")
        assert code == 200 and g0["paused"] is False, (code, g0)
        # 暂停
        code, p1 = req("PUT", "/api/settings/scheduler", {"paused": True, "by": "selftest"})
        assert code == 200 and p1["paused"] is True and p1["actor"] == "selftest", (code, p1)
        code, g1 = req("GET", "/api/settings/scheduler")
        assert code == 200 and g1["paused"] is True, (code, g1)
        code, h1 = req("GET", "/health")
        assert code == 200 and h1["scheduler_paused"] is True, h1.get("scheduler_paused")
        code, b1 = req("GET", "/api/board")
        assert code == 200 and b1["scheduler_paused"] is True
        evs = [e for e in core.read_events_since(0) if e["kind"] == "scheduler.state.changed"]
        assert len(evs) == 1 and evs[0]["payload"]["paused"] is True and evs[0]["actor"] == "selftest", evs
        # 非法输入
        code, _ = req("PUT", "/api/settings/scheduler", {"paused": "maybe"})
        assert code == 400, code
        code, _ = req("PUT", "/api/settings/scheduler", {})
        assert code == 400, code
        try:
            core.set_scheduler_paused("maybe")
            raise AssertionError("invalid paused should raise")
        except WorkbenchError as e:
            assert e.status == 400, e.status
        # meta 持久化：新实例读同一数据目录
        core2 = Core(data_dir=d, adapters={}, poll_interval_s=0)
        assert core2.get_scheduler_state()["paused"] is True
        core2.close()

        # 暂停期：空闲泳道 wuer 上的 queued 不派发
        q = core.create_task({
            "title": "暂停期排队 Q", "assignee": "agent-3",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        assert q["status"] == "queued", q["status"]
        core.tick()
        assert core.get_task(q["id"])["status"] == "queued", "暂停期 queued 不应被派发"
        assert len(mock_wuer.sent) == 0, mock_wuer.sent

        # 暂停期：在途 A 仍能 poll → needs_review → rule 自动验收 done，解锁下游 B 回到 queued
        b = core.create_task({
            "title": "下游 B", "assignee": "agent-3", "deps": [a["id"]],
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        assert b["status"] == "blocked", b["status"]
        da = ta["attempts"][0]["dispatch_id"]
        mock_nizi.set_reply(da, receipt_text(a["id"], artifacts=upstream_artifacts, verify="验收通过 9/9"))
        core.tick()
        a2 = core.get_task(a["id"])
        assert a2["status"] == "done" and a2["attempts"][0]["state"] == "accepted", a2["status"]
        b2 = core.get_task(b["id"])
        assert b2["status"] == "queued", "解锁后应回到 queued（暂停期不派发）: %s" % b2["status"]
        assert len(mock_wuer.sent) == 0, "暂停期不应派发下游"
        assert core.get_scheduler_state()["paused"] is True

        # 恢复 → 立即派发 queued
        code, r1 = req("PUT", "/api/settings/scheduler", {"paused": False, "by": "selftest"})
        assert code == 200 and r1["paused"] is False, (code, r1)
        assert core.health()["scheduler_paused"] is False and core.board()["scheduler_paused"] is False
        core.tick()
        assert core.get_task(q["id"])["status"] == "running", "恢复后 Q 应立即派发"
        assert len(mock_wuer.sent) == 1 and mock_wuer.sent[0]["task_id"] == q["id"], mock_wuer.sent
        evs = [e for e in core.read_events_since(0) if e["kind"] == "scheduler.state.changed"]
        assert len(evs) == 2 and evs[1]["payload"]["paused"] is False, evs

        # Q 完成 → B 派发；下游任务书真实收到上游回执摘要与证据路径
        mock_wuer.set_reply(mock_wuer.sent[0]["dispatch_id"],
                            receipt_text(q["id"], artifacts="D:/proof/q.txt", verify="验收通过 Q"))
        core.tick()
        assert core.get_task(q["id"])["status"] == "done", core.get_task(q["id"])["status"]
        bs = [s for s in mock_wuer.sent if s["task_id"] == b["id"]]
        assert len(bs) == 1, [s["task_id"] for s in mock_wuer.sent]
        bsent = bs[0]
        txt = bsent["text"]
        for needle in ("【上游已完成依赖产物与结论】", "[%s]" % a["id"], "上游 A", "agent-1",
                       "验收通过 9/9", "D:/proof/up1.txt", "D:/proof/up2.md"):
            assert needle in txt, "下游任务书缺 %r:\n%s" % (needle, txt)
        uctx = bsent.get("upstream_context") or []
        assert len(uctx) == 1 and uctx[0]["task_id"] == a["id"] and uctx[0]["title"] == "上游 A" \
            and uctx[0]["assignee"] == "agent-1" and uctx[0]["summary"] == "验收通过 9/9" \
            and uctx[0]["evidence"] == ["D:/proof/up1.txt", "D:/proof/up2.md"], uctx
        # 自然对话风格同样携带
        nat = build_natural_dispatch_text({
            "id": "T-down-nat", "attempt_no": 1, "title": "下游自然", "brief": "b",
            "acceptance": ["ok"], "upstream_context": uctx,
        }, "⟨wb:nat⟩")
        for needle in ("【上游已完成依赖产物与结论】", a["id"], "上游 A", "验收通过 9/9", "D:/proof/up1.txt"):
            assert needle in nat, "自然派活缺 %r:\n%s" % (needle, nat)

        # 摘要裁剪 ≤400 字（含省略号）
        l = core.create_task({
            "title": "超长摘要 L", "assignee": "agent-1",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        core.tick()
        tl = core.get_task(l["id"])
        assert tl["status"] == "running", tl["status"]
        mock_nizi.set_reply(tl["attempts"][0]["dispatch_id"],
                            receipt_text(l["id"], artifacts="D:/proof/l.txt", verify="验收通过 " + "长" * 600))
        core.tick()
        assert core.get_task(l["id"])["status"] == "done", core.get_task(l["id"])["status"]
        lctx = core._build_upstream_context([l["id"]])
        assert len(lctx) == 1 and len(lctx[0]["summary"]) <= 400 and lctx[0]["summary"].endswith("…"), \
            (len(lctx[0]["summary"]), lctx[0]["summary"][-20:])
        return ("paused blocks queued; in-flight poll+auto review done while paused; resume dispatches; "
                "settings/health/board+SSE+persistence consistent; upstream summary/evidence injected into structured+natural brief")
    finally:
        try:
            if srv is not None:
                srv.shutdown()
                srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass


# --------------------------------------------------------------------------- 21
def test_structured_handoff_envelope():
    """T-20261223-001：结构化接力信封（首尾各 220 + pinned_tokens 零截断 + 兼容旧版回执）。"""
    from wb_adapters import build_natural_dispatch_text, _format_upstream_context

    d = mk_tmp()
    mock_nizi = MockAdapter("agent-1", "Mock · Agent-1", "mock-nizi")
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    adapters = {
        "agent-1": mock_nizi, "agent-3": mock_wuer,
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    try:
        core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
        canary = "HANDOFF-CANARY-20261223"
        # 1) 上游长回复：中间 520 字填充，末尾埋暗号 + 版本标识
        up = core.create_task({
            "title": "上游长回执", "assignee": "agent-1",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        core.tick()
        tu = core.get_task(up["id"])
        assert tu["status"] == "running", tu["status"]
        long_verify = "验收通过 " + "中" * 520 + " 末尾关键暗号 " + canary + " 版本 V4-BUILD-7788"
        mock_nizi.set_reply(tu["attempts"][0]["dispatch_id"],
                            receipt_text(up["id"], artifacts="D:/proof/handoff.txt", verify=long_verify))
        core.tick()
        assert core.get_task(up["id"])["status"] == "done", core.get_task(up["id"])["status"]

        ctx = core._build_upstream_context([up["id"]])
        assert len(ctx) == 1, ctx
        c = ctx[0]
        assert c["task_id"] == up["id"] and c["title"] == "上游长回执" and c["assignee"] == "agent-1", c
        assert len(c["head_summary"]) == 220 and len(c["tail_summary"]) == 220, \
            (len(c["head_summary"]), len(c["tail_summary"]))
        assert c["head_summary"] != c["tail_summary"]
        assert canary in c["tail_summary"], c["tail_summary"][-80:]
        assert canary in c["pinned_tokens"] and "V4-BUILD-7788" in c["pinned_tokens"], c["pinned_tokens"]
        assert c["pinned_tokens"].count(canary) == 1, c["pinned_tokens"]
        assert c["truncated"] is True
        assert len(c["summary"]) <= 400 and c["summary"].endswith("…"), len(c["summary"])
        assert c["evidence"] == ["D:/proof/handoff.txt"], c["evidence"]

        # 2) 下游派发：结构化正文携带首段 + 末段 + pinned_tokens（暗号零截断）
        down = core.create_task({
            "title": "下游接力", "assignee": "agent-3", "deps": [up["id"]],
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        assert down["status"] == "queued", down["status"]
        core.tick()
        sent = [s for s in mock_wuer.sent if s["task_id"] == down["id"]]
        assert len(sent) == 1, [s["task_id"] for s in mock_wuer.sent]
        txt = sent[0]["text"]
        assert "【上游已完成依赖产物与结论】" in txt
        assert "结论摘要·首段（前220字）：" in txt and "结论摘要·末段（后220字）：" in txt, txt[:400]
        assert canary in txt and "V4-BUILD-7788" in txt
        assert "关键暗号/标识（pinned_tokens，必达，勿截断）：" in txt
        uc = sent[0]["upstream_context"][0]
        for k in ("task_id", "title", "assignee", "head_summary", "tail_summary", "pinned_tokens", "summary", "evidence"):
            assert k in uc, k
        nat = build_natural_dispatch_text({
            "id": "T-nat", "attempt_no": 1, "title": "下游自然", "brief": "b",
            "acceptance": ["ok"], "upstream_context": ctx,
        }, "⟨wb:nat⟩")
        for needle in ("【上游已完成依赖产物与结论】", "结论摘要·首段", "结论摘要·末段", canary, "V4-BUILD-7788"):
            assert needle in nat, needle

        # 3) 短摘要（<=440）：tail_summary 留空、不重复
        dw = core.get_task(down["id"])
        mock_wuer.set_reply(dw["attempts"][0]["dispatch_id"],
                            receipt_text(down["id"], artifacts="D:/proof/down.txt", verify="验收通过 下游"))
        core.tick()
        assert core.get_task(down["id"])["status"] == "done"
        short = core.create_task({
            "title": "上游短回执", "assignee": "agent-3",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        core.tick()
        ts = core.get_task(short["id"])
        assert ts["status"] == "running", ts["status"]
        mock_wuer.set_reply(ts["attempts"][0]["dispatch_id"],
                            receipt_text(short["id"], artifacts="D:/proof/s.txt", verify="验收通过 SHORT-TOKEN-1"))
        core.tick()
        assert core.get_task(short["id"])["status"] == "done"
        sc = core._build_upstream_context([short["id"]])[0]
        assert len(sc["head_summary"]) <= 440 and sc["tail_summary"] == "", \
            (len(sc["head_summary"]), sc["tail_summary"])
        assert sc["truncated"] is False
        assert "SHORT-TOKEN-1" in sc["pinned_tokens"], sc["pinned_tokens"]
        short_txt = "\n".join(_format_upstream_context({"upstream_context": [sc]}))
        assert "结论摘要·末段" not in short_txt and "验收通过 SHORT-TOKEN-1" in short_txt

        # 4) 兼容旧版回执（只有 summary/evidence，无 head/tail/pinned）
        legacy_item = {"task_id": "T-legacy", "title": "旧版", "assignee": "agent-1",
                       "summary": "旧版回执摘要 " + "旧" * 30, "evidence": ["D:/legacy.txt"]}
        lines = "\n".join(_format_upstream_context({"upstream_context": [legacy_item]}))
        assert "旧版回执摘要" in lines and "D:/legacy.txt" in lines and "T-legacy" in lines
        assert "结论摘要·末段" not in lines
        legacy_long = {"task_id": "T-legacy2", "title": "旧版长", "assignee": "agent-1",
                       "summary": "头" * 450 + "尾" + "OLD-TAIL-TOKEN-9", "evidence": []}
        lines2 = "\n".join(_format_upstream_context({"upstream_context": [legacy_long]}))
        assert "结论摘要·首段" in lines2 and "结论摘要·末段" in lines2 and "OLD-TAIL-TOKEN-9" in lines2
        return ("structured envelope: head/tail 220 each + pinned_tokens zero-truncation (canary at tail); "
                "structured+natural brief both render head/tail/tokens; short summary tail empty; legacy receipt compatible")
    finally:
        try:
            core.close()
        except Exception:
            pass
