# -*- coding: utf-8 -*-
"""selftest_wb.py —— 多agent协作工作台 · 阶段 B 自动化自测

覆盖（任务书 §4.2）：
  1. 状态机流转：queued → dispatching → running → needs_review → accepted → done（+ 结构化回执解析）
  2. 前置阻塞 / 自动解锁 / 前置失败告警 / 人工解除依赖 / 失败重试
  3. 部分勾选依赖闭包拦截（409）与显式解除依赖；方案校验（非法 assignee / 依赖环 / 澄清闭环 / 驳回）
  4. 重启对账不重发（poll 一次；无法确认 → failed(reason=service_restarted)；send 计数不变）；可对账出回执
  5. 人工补录回执 → needs_review；打回重派轮次隔离（attempt 1 保留 reject、attempt 2 accept）
  6. 降级全文回执解析
  7. HTTP REST + SSE 端到端（临时端口）
  8. DSH 真实转录助手只读验证（venv python + zstandard）与 DSHAdapter 探活/消息格式
  9. 阶段 D：外部指挥官热切换 / mock 草案 / 澄清续接 / 确认闸；nizi 适配器只读
  10. 阶段 E：antigravity-cdp 探活（9224 未开如实报红、真实端口只读 probe）
  11. 阶段 E：POST /api/chat 与 AG-UI /agent SSE（含 plain_reply 不入队）
  12. T-007：locks_json 旧库迁移 / 草案与 PATCH 入口 / 双执行者同文件与父子目录互斥 / 释放后自动派发 / 审计去重
  13. 自动结项总结：plan 全 done / 无 plan_id 批次全清触发、按 scope 幂等去重、SSE plan.summarized、board 与 /api/summaries 返回
  14. T-20261222-005：GenericCdpAdapter profile 解析（dict/inline/file/坏输入）+ 通用 driver 五子命令封装
      （mock driver 验证 health/probe/cursor/send/poll/inspect、超长落盘、busy 拒发、CREATE_NO_WINDOW）+ 真实 9223 inspect 只读
  15. T-20261222-006：wb_mcp_client 双传输（stdio mock server 握手 + HTTP JSON 响应）+ GenericMcpAdapter
      异步 send/poll 全流程 + list_tools 工具发现 + probe_busy + CREATE_NO_WINDOW
  16. T-20261222-007：agents.json 动态 Agent 注册表（内置三泳道 + 动态 MCP/CDP 新增/编辑/删除）、
      /api/agents/probe 预探测（cdp→inspect、mcp→list_tools+入参字段）、动态任务派发轮询回执、
      board mode/builtin/脱敏 config、PLAN_SYSTEM_PROMPT 动态列出执行者、内置泳道绑定与禁删
  17. T-20261222-009：全局暂停调度门控（meta 持久化 / scheduler.state.changed / settings·health·board 一致 /
      暂停期 queued 不派发、在途 poll+验收照常、恢复后立即派发）+ 上游产物自动接力上下文注入（摘要≤400字+证据路径）

用法：python selftest_wb.py
输出：[PASS]/[FAIL] 逐项 + 末尾 PASS=n FAIL=0；退出码 0/1。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

from wb_adapters import (  # noqa: E402
    DSHAdapter,
    MockAdapter,
    UnimplementedAdapter,
    build_dispatch_text,
    parse_receipt,
)
from wb_core import Core, EVENT_FIELDS, WorkbenchError  # noqa: E402
from wb_server import Scheduler, build_server  # noqa: E402

TMP_DIRS = []


def mk_tmp() -> str:
    d = tempfile.mkdtemp(prefix="wb_selftest_")
    TMP_DIRS.append(d)
    return d


def make_core(mock: MockAdapter | None = None, **kw):
    d = mk_tmp()
    if mock is None:
        mock = MockAdapter("wuer")
    adapters = {
        "wuer": mock,
        "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0, **kw)
    return d, core, mock


def receipt_text(task_id: str, artifacts: str = "D:/a.txt, D:/b.txt", verify: str = "自测通过 12/12") -> str:
    return (
        "已完成。\n---WORKBENCH-RECEIPT---\n"
        "task_id: %s\nstatus: done\nartifacts: %s\nverify: %s\n---END-RECEIPT---" % (task_id, artifacts, verify)
    )


# --------------------------------------------------------------------------- 1
def test_state_machine_flow():
    d, core, mock = make_core()
    t = core.create_task({
        "title": "写报告", "brief": "完整上下文", "assignee": "wuer",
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
    a = core.create_task({"title": "A", "acceptance": ["ok"], "assignee": "wuer"})
    b = core.create_task({"title": "B", "acceptance": ["ok"], "assignee": "wuer", "deps": [a["id"]]})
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
    c = core.create_task({"title": "C", "acceptance": ["ok"], "assignee": "wuer"})
    dd = core.create_task({"title": "D", "acceptance": ["ok"], "assignee": "wuer", "deps": [c["id"]]})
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
    e = core.create_task({"title": "E", "acceptance": ["ok"], "assignee": "wuer", "deps": [c["id"]]})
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


# --------------------------------------------------------------------------- 3
def test_confirmation_gate_closure():
    d, core, mock = make_core()
    plan = core.request_plan({"goal": "g1", "tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "wuer"},
        {"temp_id": "t2", "title": "T2", "acceptance": ["a"], "assignee": "wuer", "deps": ["t1"]},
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
        {"temp_id": "t2", "title": "T2", "acceptance": ["a"], "assignee": "wuer", "deps": ["t1"]},
    ]})
    r2 = core.confirm_plan(plan2["id"], {"selected": ["t1", "t2"], "overrides": {"t1": {"assignee": "wuer"}}})
    assert r2["plan"]["state"] == "approved" and len(r2["tasks"]) == 2
    s1 = [x for x in r2["tasks"] if x["title"] == "T1"][0]
    s2 = [x for x in r2["tasks"] if x["title"] == "T2"][0]
    assert s1["assignee"] == "wuer" and s1["status"] == "queued"
    assert s2["status"] == "blocked" and s2["deps"] == [s1["id"]]

    # 校验失败 → invalid
    p3 = core.request_plan({"goal": "g3", "tasks": [
        {"temp_id": "t1", "title": "x", "acceptance": ["a"], "assignee": "ghost"}]})
    assert p3["state"] == "invalid" and any("invalid assignee" in e for e in p3["errors"]), p3["errors"]
    p4 = core.request_plan({"goal": "g4", "tasks": [
        {"temp_id": "a", "title": "A", "acceptance": ["a"], "assignee": "wuer", "deps": ["b"]},
        {"temp_id": "b", "title": "B", "acceptance": ["a"], "assignee": "wuer", "deps": ["a"]}]})
    assert p4["state"] == "invalid" and any("cycle" in e for e in p4["errors"]), p4["errors"]
    p5 = core.request_plan({"goal": "g5", "tasks": [
        {"temp_id": "t1", "title": "x", "acceptance": [], "assignee": "wuer"}]})
    assert p5["state"] == "invalid" and any("acceptance" in e for e in p5["errors"]), p5["errors"]

    # 澄清闭环
    p6 = core.request_plan({"goal": "g6"})
    assert p6["state"] == "clarifying" and p6["questions"]
    p6b = core.clarify_plan(p6["id"], {"tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "wuer"}]})
    assert p6b["state"] == "proposed"
    # 驳回
    p7 = core.request_plan({"goal": "g7", "tasks": [
        {"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "wuer"}]})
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
        core.request_plan({"goal": "g8", "tasks": [{"temp_id": "t1", "title": "T1", "acceptance": ["a"], "assignee": "wuer"}]})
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


# --------------------------------------------------------------------------- 4
def test_restart_recovery_no_resend():
    # A: 无法确认 → failed(service_restarted)，不重发
    d = mk_tmp()
    mock1 = MockAdapter("wuer")
    c1 = Core(data_dir=d, adapters={"wuer": mock1}, poll_interval_s=0)
    t = c1.create_task({"title": "R", "acceptance": ["a"], "assignee": "wuer"})
    c1.tick()
    t = c1.get_task(t["id"])
    assert t["status"] == "running" and len(mock1.sent) == 1
    old_dispatch = t["attempts"][0]["dispatch_id"]
    c1.close()  # 模拟进程退出

    mock2 = MockAdapter("wuer")  # poll 默认 running；send 计数从 0 开始
    c2 = Core(data_dir=d, adapters={"wuer": mock2}, poll_interval_s=0)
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
    mock3 = MockAdapter("wuer")
    c3 = Core(data_dir=d2, adapters={"wuer": mock3}, poll_interval_s=0)
    tb = c3.create_task({"title": "R2", "acceptance": ["a"], "assignee": "wuer"})
    c3.tick()
    tb = c3.get_task(tb["id"])
    disp = tb["attempts"][0]["dispatch_id"]
    c3.close()
    mock4 = MockAdapter("wuer")
    mock4.set_reply(disp, receipt_text(tb["id"], "D:/r2.txt", "对账拿到回执"))
    c4 = Core(data_dir=d2, adapters={"wuer": mock4}, poll_interval_s=0)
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
    t = core.create_task({"title": "M", "acceptance": ["a"], "assignee": "wuer"})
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
    t2 = core.create_task({"title": "M2", "acceptance": ["a"], "assignee": "wuer"})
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
    tb = core.create_task({"title": "MB", "acceptance": ["a"], "assignee": "wuer", "deps": [t2["id"]]})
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


# --------------------------------------------------------------------------- 7
def test_http_api_sse():
    d = mk_tmp()
    mock = MockAdapter("wuer")
    adapters = {
        "wuer": mock,
        "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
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
        assert h["bridges"]["wuer"]["ok"] is True and h["bridges"]["nizi"]["ok"] is False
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
        code, t = req("POST", "/api/tasks", {"title": "HTTP任务", "acceptance": ["a"], "assignee": "wuer"})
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
        assert board["active_coordinator"] == "manual" and "wuer" in board["agents"]
        assert board["agents"]["wuer"]["online"] is True

        # 方案：确认闸依赖闭包（HTTP 409）
        code, plan = req("POST", "/api/plans/request", {"goal": "http plan", "tasks": [
            {"temp_id": "t1", "title": "P1", "acceptance": ["a"], "assignee": ""},
            {"temp_id": "t2", "title": "P2", "acceptance": ["a"], "assignee": "wuer", "deps": ["t1"]},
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
            {"temp_id": "t1", "title": "P1", "acceptance": ["a"], "assignee": "wuer"}]})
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
        code, _ = req("POST", "/api/tasks", {"title": "", "acceptance": ["a"], "assignee": "wuer"})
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


# --------------------------------------------------------------------------- 8
def test_dsh_real_transcript_helper():
    venv_py = r"D:\woek\能力区\AI对话归档\.venv\Scripts\python.exe"
    helper = os.path.join(HERE, "dsh_transcript_helper.py")
    sess_dir = os.path.join(os.path.expanduser("~"), ".dsh", "sessions", "--D-woek--")
    session_id = "session-360bef2b-b224-405b-9968-5ec3e2bd8855"
    if not (os.path.exists(venv_py) and os.path.isdir(os.path.join(sess_dir, session_id))):
        return "SKIP (venv 或 DSH 会话转录不存在)"

    def call(op, **kw):
        req = {"op": op, "session_id": session_id, "sessions_dir": sess_dir}
        req.update(kw)
        p = subprocess.run([venv_py, helper], input=json.dumps(req, ensure_ascii=False).encode("utf-8"),
                           capture_output=True, timeout=30)
        out = (p.stdout or b"").decode("utf-8", errors="replace").strip()
        return json.loads(out.splitlines()[-1])

    r = call("cursor")
    assert r.get("ok") and int(r["cursor"]) > 1000, r
    cur = r["cursor"]
    b = call("busy")
    assert b.get("ok") and isinstance(b.get("busy"), bool), b
    # 用真实历史派活验证 poll：bridge-e2e-20261114-001 的回执是 "OK"
    p = call("poll", dispatch_id="bridge-e2e-20261114-001", cursor_before="0", anchor="")
    assert p.get("state") == "done", p
    assert "OK" in (p.get("raw_reply") or ""), p
    # DSHAdapter 探活（19391 若未开 → ok:false，detail=bridge unreachable；如实返回）
    ad = DSHAdapter(sessions_dir=sess_dir, helper_python=venv_py)
    h = ad.health()
    assert "ok" in h and isinstance(h.get("latency_ms"), int), h
    return "cursor=%s events=%s busy=%s; poll(real dispatch)=done raw=%r; health ok=%s detail=%s" % (
        cur, r.get("events"), b.get("busy"), (p.get("raw_reply") or "")[:20], h.get("ok"), str(h.get("detail"))[:60])


# --------------------------------------------------------------------------- 9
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
                     "acceptance": ["files.json 存在"], "assignee": "nizi", "deps": [], "priority": 1},
                    {"temp_id": "t2", "title": "归档并出报告", "brief": "依赖 t1",
                     "acceptance": ["报告存在"], "assignee": "wuer", "deps": ["t1"], "priority": 0},
                ]}
            return 200, {"summary": "http-json 草案：2 条串联", "thread_id": "hj-thread-1", "tasks": [
                {"temp_id": "t1", "title": "http-json 步骤一", "brief": "b1", "acceptance": ["a1"],
                 "assignee": "nizi", "deps": [], "priority": 0},
                {"temp_id": "t2", "title": "http-json 步骤二", "brief": "b2", "acceptance": ["a2"],
                 "assignee": "wuer", "deps": ["t1"], "priority": 0},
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
            if "需要澄清" in last_user and "父亲回答" not in last_user:
                content = json.dumps({"summary": "", "questions": ["要汇总哪些天？"],
                                      "thread_id": "oai-thread-1"}, ensure_ascii=False)
            elif "需要澄清" in last_user:
                content = json.dumps({"summary": "openai 澄清后草案", "thread_id": "oai-thread-1", "tasks": [
                    {"temp_id": "t1", "title": "openai 澄清步骤一", "brief": "b", "acceptance": ["a"],
                     "assignee": "shuzi", "deps": [], "priority": 0}]}, ensure_ascii=False)
            else:
                content = json.dumps({"summary": "openai 草案：2 条串联", "thread_id": "oai-thread-1", "tasks": [
                    {"temp_id": "t1", "title": "openai 步骤一", "brief": "b1", "acceptance": ["a1"],
                     "assignee": "shuzi", "deps": [], "priority": 0},
                    {"temp_id": "t2", "title": "openai 步骤二", "brief": "b2", "acceptance": ["a2"],
                     "assignee": "wuer", "deps": ["t1"], "priority": 0},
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
            "wuer": MockAdapter("wuer"),
            "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
            "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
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


# --------------------------------------------------------------------------- 10
def test_nizi_adapter_readonly():
    """阶段 D：nizi 适配器只读 health / probe_busy / cursor 实测（不发任何消息）+ 目标过滤与自然派活正文单测。"""
    from wb_adapters import NiziAdapter, filter_cdp_targets, build_natural_dispatch_text

    fake = [
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?locale=zh-CN"},
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?locale=zh-CN&windowKind=office"},
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?windowAppId=office"},
        {"type": "page", "title": "WorkBuddy", "url": "data:text/html,hi"},
        {"type": "page", "title": "Other", "url": "https://example.com"},
        {"type": "service_worker", "title": "sw", "url": "https://x/sw.js"},
    ]
    filtered = filter_cdp_targets(fake)
    pages = [t for t in filtered if t["type"] == "page"]
    assert len(pages) == 1 and "windowKind" not in pages[0]["url"], pages

    txt = build_natural_dispatch_text(
        {"id": "T-1", "attempt_no": 1, "title": "整理资料", "brief": "b", "acceptance": ["a1"]}, "⟨wb:abcd1234⟩")
    assert not txt.startswith("[工作台任务") and "整理资料" in txt and "---WORKBENCH-RECEIPT---" not in txt, txt[:100]

    ad = NiziAdapter()
    h = ad.health()
    assert isinstance(h, dict) and "ok" in h and isinstance(h.get("latency_ms"), int) and isinstance(h.get("detail"), str), h
    info = "health ok=%s detail=%s" % (h.get("ok"), str(h.get("detail"))[:70])
    if h.get("ok"):
        busy = ad.probe_busy()
        assert isinstance(busy, bool)
        cur = ad.cursor()
        assert isinstance(cur, str) and cur.startswith("wbdom|"), cur
        info += "; probe_busy=%s cursor=%s" % (busy, cur[:48])
    return info


# --------------------------------------------------------------------------- 11
def test_antigravity_cdp_probe():
    """阶段 E：antigravity-cdp 探活（9224 未开如实报红+启动提示；真实运行端口只读 probe），全程不发消息。"""
    from wb_coordinators import AntigravityCdpCoordinator, make_coordinator

    row = {"id": "agy", "kind": "antigravity-cdp", "name": "AGY",
           "config": {"cdp": "http://127.0.0.1:9224", "timeout_s": 15}}
    ad = make_coordinator(row)
    assert isinstance(ad, AntigravityCdpCoordinator)
    h = ad.health()
    assert isinstance(h, dict) and h.get("implemented") is True and isinstance(h.get("ok"), bool), h
    assert h.get("cdp") == "http://127.0.0.1:9224", h
    if not h.get("ok"):
        assert "9224" in (str(h.get("detail")) + str(h.get("hint"))), h
        assert "手动" in str(h.get("hint")), h.get("hint")
    info = "9224: ok=%s detail=%s" % (h.get("ok"), str(h.get("detail"))[:70])

    # 真实运行端口（DevToolsActivePort）只读 probe：验证适配器确能读到 Antigravity DOM
    port_file = os.path.join(os.environ.get("APPDATA", ""), "Antigravity", "DevToolsActivePort")
    if os.path.isfile(port_file):
        with open(port_file, encoding="utf-8", errors="replace") as f:
            first = f.readline().strip()
        if first.isdigit() and first != "9224":
            row2 = dict(row)
            row2["config"] = {"cdp": "http://127.0.0.1:%s" % first, "timeout_s": 15}
            h2 = make_coordinator(row2).health()
            if h2.get("ok"):
                assert h2.get("counts") and "user" in h2["counts"], h2
                assert str(h2.get("cursor") or "").startswith("agy|"), h2
                info += "; real=%s ok=True counts=%s cursor=%s" % (first, h2["counts"], h2["cursor"][:32])
            else:
                info += "; real=%s ok=False (client may have exited)" % first

    # 启动脚本：存在、带 9224 参数、且绝不强杀进程
    script = os.path.join(HERE, "启动Antigravity-带调试口9224.cmd")
    assert os.path.isfile(script), script
    with open(script, encoding="utf-8", errors="replace") as f:
        content = f.read()
    low = content.lower()
    assert "taskkill" not in low and "stop-process" not in low, "启动脚本不得强杀进程"
    assert "--remote-debugging-port=9224" in content, "启动脚本必须带固定调试口"
    assert "手动" in content, "启动脚本必须提示父亲手动关闭"
    return info


# --------------------------------------------------------------------------- 12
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


# --------------------------------------------------------------------------- 13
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
            "title": "规则验收", "assignee": "wuer",
            "acceptance": [
                {"text": "产物存在", "check": {"type": "file_exists", "path": artifact}},
                {"text": "回执含通过", "check": {"type": "reply_contains", "text": "验收通过"}},
            ],
        })
        b = core.create_task({"title": "下游", "assignee": "wuer",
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
            "title": "规则失败", "assignee": "wuer",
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
        mock = MockAdapter("wuer")
        adapters = {"wuer": mock,
                    "nizi": UnimplementedAdapter("nizi", "逆子", "cdp:9223"),
                    "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp:9222")}
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        try:
            core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})

            # ① 指挥官 accept → 自动 done
            t = core.create_task({"title": "评审通过", "assignee": "wuer", "acceptance": ["ok"]})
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
            r = core.create_task({"title": "评审打回", "assignee": "wuer", "acceptance": ["ok"]})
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


# --------------------------------------------------------------------------- 15
def test_lock_path_mutex_scheduling():
    d = mk_tmp()
    # 旧库兼容：先用 Core 建库并留一条存量任务，再 DROP COLUMN 模拟旧版 schema
    boot = Core(data_dir=d, adapters={"wuer": MockAdapter("wuer")})
    legacy = boot.create_task({"title": "legacy", "acceptance": ["ok"], "assignee": ""})
    boot.close()
    conn = sqlite3.connect(os.path.join(d, "workbench.db"))
    conn.execute("ALTER TABLE tasks DROP COLUMN locks_json")
    conn.commit()
    conn.close()

    mock_nizi = MockAdapter("nizi", "Mock · 逆子", "mock-nizi")
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    adapters = {
        "nizi": mock_nizi,
        "wuer": mock_wuer,
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    try:
        assert core.get_task(legacy["id"])["locks"] == [], "旧库迁移后存量任务应默认 []"
        assert "locks_json" in [r[1] for r in core.conn.execute("PRAGMA table_info(tasks)").fetchall()]

        # 草案任务项 locks 入口 + 规范化（大写/反斜杠/尾斜杠）
        plan = core.request_plan({"goal": "locks", "tasks": [
            {"temp_id": "t1", "title": "A", "acceptance": ["ok"], "assignee": "nizi",
             "locks": ["D:\\src\\app.py"]},
            {"temp_id": "t2", "title": "B", "acceptance": ["ok"], "assignee": "wuer",
             "locks": ["d:/src/app.py"]},
        ]})
        confirmed = core.confirm_plan(plan["id"], {"selected": ["t1", "t2"]})
        a, b = confirmed["tasks"]
        assert a["locks"] == ["d:/src/app.py"] and b["locks"] == ["d:/src/app.py"], (a["locks"], b["locks"])
        a = core.patch_task(a["id"], {"priority": 10})  # 保证 A 先拿写锁
        # POST 与 PATCH 入口：父子目录规范化
        c = core.create_task({"title": "C", "acceptance": ["ok"], "assignee": "wuer",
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
        q = board["agents"]["wuer"]["queue"]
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
        d = core.create_task({"title": "D", "acceptance": ["ok"], "assignee": "wuer",
                              "locks": ["d:/src/app.py"]})
        core.tick()
        assert core.get_task(d["id"])["status"] == "running" and len(mock_wuer.sent) == 3
        core.patch_task(d["id"], {"action": "cancel"})
        e = core.create_task({"title": "E", "acceptance": ["ok"], "assignee": "wuer",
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
            {"temp_id": "t1", "title": "总结子任务一", "acceptance": ["a"], "assignee": "wuer"},
            {"temp_id": "t2", "title": "总结子任务二", "acceptance": ["a"], "assignee": "wuer"},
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
        c = core2.create_task({"title": "批次任务甲", "acceptance": rule_acceptance(), "assignee": "wuer"})
        e = core2.create_task({"title": "批次任务乙", "acceptance": rule_acceptance(), "assignee": "wuer"})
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
        mock3 = MockAdapter("wuer")
        core3 = Core(data_dir=d3, adapters={
            "wuer": mock3,
            "nizi": UnimplementedAdapter("nizi", "逆子", "cdp:9223"),
            "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp:9222"),
        }, poll_interval_s=0)
        try:
            core3.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
            t = core3.create_task({"title": "指挥官验收任务", "acceptance": ["a"], "assignee": "wuer"})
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

    return ("plan 全 done→plan 总结(2 tasks)/幂等; 无 plan_id 全清→batch 总结(2 tasks)/幂等; "
            "coordinator 自动 done→触发; SSE plan.summarized; board+GET /api/summaries 返回")


# --------------------------------------------------------------------------- 17
def test_generic_cdp_adapter():
    """T-20261222-005：GenericCdpAdapter 的 profile 解析 + 通用 driver 封装（mock 脚本不发真消息）
    + 超长正文落盘 + busy 拒发 + CREATE_NO_WINDOW + 真实 9223 inspect 只读。"""
    from wb_adapters import GenericCdpAdapter, find_node

    node = find_node()
    assert node and os.path.isfile(node), "node not found"
    prof = {
        "target_include": ["WorkBuddy"],
        "target_exclude": ["windowKind=office", "data:"],
        "editor": ["[contenteditable=true]", "textarea"],
        "send_btn": ["button[aria-label*=Send]"],
        "agent_msg": ["[data-message-author-role=assistant]"],
        "quirks": {"newline_mode": "collapse", "input_mode": "insertText", "stable_polls": 2},
    }

    # ---- A) profile 三种形态 + 坏输入 ----
    a = GenericCdpAdapter(profile=prof, node=node)
    assert json.loads(a.profile_arg()) == prof
    inline = json.dumps(prof, ensure_ascii=False)
    assert GenericCdpAdapter(profile=inline, node=node).profile_arg() == inline
    pf = os.path.join(mk_tmp(), "profile.json")
    with open(pf, "w", encoding="utf-8") as f:
        f.write(inline)
    assert GenericCdpAdapter(profile=pf, node=node).profile_arg() == pf
    bad = GenericCdpAdapter(profile=os.path.join(mk_tmp(), "nope.json"), node=node)
    assert "profile_invalid" in bad._run("inspect").get("error", "")
    bad2 = GenericCdpAdapter(profile="{not-json", node=node)
    assert "profile_invalid" in bad2._run("inspect").get("error", "")

    # ---- B) mock driver：验证五子命令封装，全程不发真消息 ----
    d = mk_tmp()
    mock_driver = os.path.join(d, "mock_driver.mjs")
    with open(mock_driver, "w", encoding="utf-8") as f:
        f.write(
            "import { appendFileSync } from 'node:fs';\n"
            "const argv = process.argv.slice(2);\n"
            "const cmd = argv[0] || '';\n"
            "const log = process.env.WB_MOCK_LOG;\n"
            "if (log) { try { appendFileSync(log, cmd + '\\n'); } catch {} }\n"
            "const key = 'WB_MOCK_' + cmd.toUpperCase() + '_JSON';\n"
            "const raw = process.env[key] || JSON.stringify({ok:false, error:'no mock for '+cmd});\n"
            "process.stdout.write(raw + '\\n');\n"
        )
    log_file = os.path.join(d, "driver_calls.txt")
    env_keys = ["WB_MOCK_LOG", "WB_MOCK_PROBE_JSON", "WB_MOCK_STATE_JSON",
                "WB_MOCK_SEND_JSON", "WB_MOCK_POLL_JSON", "WB_MOCK_INSPECT_JSON"]
    saved = {k: os.environ.get(k) for k in env_keys}
    os.environ["WB_MOCK_LOG"] = log_file
    os.environ["WB_MOCK_PROBE_JSON"] = json.dumps(
        {"ok": True, "matched": {"editor": True, "sendBtn": True}, "busy": False, "sessionTitle": "Mock"}, ensure_ascii=False)
    os.environ["WB_MOCK_STATE_JSON"] = json.dumps({"ok": True, "cursor": "gen|1|2|abc123", "busy": False})
    os.environ["WB_MOCK_SEND_JSON"] = json.dumps({"ok": True, "status": "sent", "cursor_before": "gen|1|2|0"})
    os.environ["WB_MOCK_POLL_JSON"] = json.dumps({"ok": True, "state": "done", "raw_reply": receipt_text(
        "T-G", "D:/g.txt", "通用CDP自测通过"), "matched_by": "cursor_growth"}, ensure_ascii=False)
    os.environ["WB_MOCK_INSPECT_JSON"] = json.dumps(
        {"ok": True, "draft": {"editor": ["div"], "send_btn": ["button"]}})

    def hv(method, path, body, headers):
        if method == "GET" and path == "/json/version":
            return 200, {"Browser": "mock"}
        return 404, {}

    srv, base = _start_mock_coord_server(hv)
    try:
        had = GenericCdpAdapter(cdp_url=base, profile=prof, node=node, driver=mock_driver)
        hh = had.health()
        assert hh["ok"] is True and hh["matched"]["editor"] is True and hh["busy"] is False, hh

        ad = GenericCdpAdapter(profile=prof, node=node, driver=mock_driver, offload_threshold=1200)
        assert ad.probe_busy() is False
        assert ad.cursor() == "gen|1|2|abc123"
        ins = ad.inspect()
        assert ins["ok"] and "draft" in ins
        send = ad.send({"id": "T-G", "attempt_no": 1, "title": "mock", "dispatch_id": "D-G",
                        "acceptance": ["a"]}, "⟨wb:abcd1234⟩")
        assert send["ok"] and send["status"] == "sent" and send["offloaded_path"] is None, send
        pr = ad.poll("D-G", "gen|1|2|abc123", "⟨wb:abcd1234⟩")
        assert pr["state"] == "done" and pr["receipt_found"] and pr["summary"] == "通用CDP自测通过", pr

        # CREATE_NO_WINDOW：捕获 subprocess.run 的 creationflags
        import wb_adapters as wa
        orig_run = wa.subprocess.run
        captured = {}

        def spy_run(*args, **kwargs):
            captured["flags"] = kwargs.get("creationflags")
            captured["argv"] = args[0] if args else kwargs.get("args")
            return orig_run(*args, **kwargs)

        wa.subprocess.run = spy_run
        try:
            ad.probe_busy()
        finally:
            wa.subprocess.run = orig_run
        assert captured["flags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0), captured
        assert captured["argv"][1] == mock_driver, captured["argv"]

        # 超长正文落盘：阈值 40，正文必落盘
        prev_wb = os.environ.get("WOEK_WB_DATA")
        os.environ["WOEK_WB_DATA"] = d
        ad2 = GenericCdpAdapter(profile=prof, node=node, driver=mock_driver, offload_threshold=40)
        send2 = ad2.send({"id": "T-LONG", "attempt_no": 1, "title": "超长", "dispatch_id": "D-L",
                          "brief": "很长的说明" * 30, "acceptance": ["a"]}, "⟨wb:long1234⟩")
        assert send2["ok"] and send2["offloaded_path"] and os.path.isfile(send2["offloaded_path"]), send2
        with open(send2["offloaded_path"], encoding="utf-8") as f:
            assert "很长的说明" in f.read()
        if prev_wb is None:
            os.environ.pop("WOEK_WB_DATA", None)
        else:
            os.environ["WOEK_WB_DATA"] = prev_wb

        # busy 拒发：driver 返回 status=busy
        os.environ["WB_MOCK_SEND_JSON"] = json.dumps(
            {"ok": False, "status": "busy", "reason": "target-generating"})
        bs = ad.send({"id": "T-B", "attempt_no": 1, "title": "busy", "dispatch_id": "D-B",
                      "acceptance": ["a"]}, "⟨wb:busy1234⟩")
        assert bs["ok"] is False and bs["status"] == "busy" and "target_busy" in bs["error"], bs

        # 所有命令确实都下到了 driver
        with open(log_file, encoding="utf-8") as f:
            called = [ln.strip() for ln in f if ln.strip()]
        for c in ("probe", "state", "send", "poll", "inspect"):
            assert c in called, (c, called)
    finally:
        srv.shutdown()
        for k in env_keys:
            if saved[k] is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = saved[k]

    # ---- C) 真实 9223 inspect 只读（不发消息）----
    info = "profile(dict/inline/file/bad) ok; mock driver 5 cmds ok; CREATE_NO_WINDOW ok; offload ok; busy reject ok"
    real = GenericCdpAdapter(profile=prof, node=node)
    try:
        ins2 = real.inspect()
        if ins2.get("ok"):
            dkeys = ("editor", "send_btn", "stop_btn", "busy", "user_msg", "agent_msg",
                     "session_title", "sidebar_item")
            assert all(k in ins2.get("draft", {}) for k in dkeys), ins2.get("draft", {}).keys()
            info += "; real 9223 inspect ok draft_keys=%d" % len(ins2["draft"])
        else:
            info += "; real 9223 inspect unavailable: %s" % str(ins2.get("error"))[:60]
    except Exception as e:
        info += "; real 9223 inspect raised %s" % type(e).__name__
    return info


# --------------------------------------------------------------------------- 18
_MOCK_MCP_SERVER_SRC = r'''# -*- coding: utf-8 -*-
import sys, json
sys.stdout.reconfigure(encoding="utf-8")
TOOLS = [
  {"name":"submit_task","description":"接收工作台任务并返回回执",
   "inputSchema":{"type":"object","properties":{"prompt":{"type":"string"},"dispatch_id":{"type":"string"}},"required":["prompt"]}},
  {"name":"echo","description":"原样回显","inputSchema":{"type":"object","properties":{"text":{"type":"string"}}}},
]
def reply(mid, result):
    sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":result}, ensure_ascii=False) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        m = json.loads(line)
    except Exception:
        continue
    method, mid = m.get("method"), m.get("id")
    if method == "initialize":
        reply(mid, {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                    "serverInfo":{"name":"mock-mcp-stdio","version":"0.1"}})
    elif method == "notifications/initialized":
        continue
    elif method == "ping":
        reply(mid, {})
    elif method == "tools/list":
        reply(mid, {"tools":TOOLS})
    elif method == "tools/call":
        p = m.get("params") or {}
        name = p.get("name")
        args = p.get("arguments") or {}
        if name == "submit_task":
            text = ("已收到任务并异步执行。\n---WORKBENCH-RECEIPT---\n"
                    "task_id: T-MCP-TEST\nstatus: done\nartifacts: D:/mock-mcp.txt\n"
                    "verify: MCP stdio 全流程自测通过\n---END-RECEIPT---\n"
                    "# 派活摘要\n" + str(args.get("prompt") or "")[:200])
            reply(mid, {"content":[{"type":"text","text":text}],"isError":False})
        elif name == "echo":
            reply(mid, {"content":[{"type":"text","text":str(args.get("text") or "")}]})
        else:
            reply(mid, {"content":[{"type":"text","text":"unknown tool"}],"isError":True})
    elif mid is not None:
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,
            "error":{"code":-32601,"message":"method not found"}}, ensure_ascii=False) + "\n")
        sys.stdout.flush()
'''


def test_generic_mcp_adapter():
    """T-20261222-006：wb_mcp_client 双传输 + GenericMcpAdapter 异步全流程（mock stdio/HTTP，不发真消息）。"""
    import subprocess as _sp
    from wb_mcp_client import make_stdio_client, make_http_client
    from wb_adapters import GenericMcpAdapter

    d = mk_tmp()
    server = os.path.join(d, "mock_mcp_server.py")
    with open(server, "w", encoding="utf-8") as f:
        f.write(_MOCK_MCP_SERVER_SRC)

    # ---- A) stdio 客户端：握手 + 三方法 ----
    c = make_stdio_client(sys.executable, args=[server], timeout_s=8)
    try:
        init = c.initialize()
        assert init.get("serverInfo", {}).get("name") == "mock-mcp-stdio", init
        tools = c.list_tools()
        assert [t["name"] for t in tools] == ["submit_task", "echo"], tools
        r = c.call_tool("submit_task", {"prompt": "hi", "dispatch_id": "D1"})
        assert r["is_error"] is False and "WORKBENCH-RECEIPT" in r["text"], r
        assert c.ping() is True
    finally:
        c.close()

    # ---- B) HTTP 传输（JSON 响应，复用 mock server）+ 自定义 headers ----
    seen_headers = {}

    def h(method, path, body, headers):
        if method != "POST":
            return 404, {"error": "not found"}
        seen_headers.update(headers)
        m = body or {}
        mid = m.get("id")
        mn = m.get("method")
        if mn == "initialize":
            res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                   "serverInfo": {"name": "mock-mcp-http", "version": "0.1"}}
        elif mn == "tools/list":
            res = {"tools": [{"name": "submit_task", "description": "接活",
                              "inputSchema": {"type": "object"}}]}
        elif mn == "tools/call":
            res = {"content": [{"type": "text", "text": receipt_text(
                "T-HTTP", "D:/h.txt", "HTTP OK")}]}
        else:
            res = {}
        return 200, {"jsonrpc": "2.0", "id": mid, "result": res}

    srv, base = _start_mock_coord_server(h)
    try:
        hc = make_http_client(base + "/mcp", headers={"X-Test": "1"}, timeout_s=5)
        hi = hc.initialize()
        assert hi["serverInfo"]["name"] == "mock-mcp-http", hi
        ht = hc.list_tools()
        assert [t["name"] for t in ht] == ["submit_task"], ht
        hr = hc.call_tool("submit_task", {"prompt": "hi"})
        assert "WORKBENCH-RECEIPT" in hr["text"], hr
        assert seen_headers.get("X-Test") == "1", seen_headers
        hc.close()
    finally:
        srv.shutdown()

    # ---- C) CREATE_NO_WINDOW：捕获 Popen creationflags ----
    import wb_mcp_client as _wmc
    orig_popen = _sp.Popen
    captured = {}

    def spy_popen(argv, **kw):
        captured["flags"] = kw.get("creationflags")
        captured["argv"] = argv
        return orig_popen(argv, **kw)

    _wmc.subprocess.Popen = spy_popen
    try:
        c2 = make_stdio_client(sys.executable, args=[server], timeout_s=5)
        c2.initialize()
        c2.close()
    finally:
        _wmc.subprocess.Popen = orig_popen
    assert captured["flags"] == getattr(_sp, "CREATE_NO_WINDOW", 0), captured
    assert captured["argv"][1] == server, captured

    # ---- D) GenericMcpAdapter：list_tools / health / 异步 send / probe_busy / poll ----
    ad = GenericMcpAdapter(
        transport="stdio", command=sys.executable, args=[server],
        tool_name="submit_task", prompt_arg="prompt", extra_args={"dispatch_id": "D1"}, timeout_s=8)
    lt = ad.list_tools()
    assert lt["ok"] and lt["tool_found"] and [t["name"] for t in lt["tools"]] == ["submit_task", "echo"], lt
    hh = ad.health()
    assert hh["ok"] and hh["tool_schema"] and hh["server_info"]["name"] == "mock-mcp-stdio", hh
    task = {"id": "T-MCP-001", "attempt_no": 1, "title": "MCP 异步派活", "dispatch_id": "D-MCP-001",
            "brief": "test", "acceptance": ["a"], "assignee": "generic-mcp"}
    s = ad.send(task, "⟨wb:mcp1234⟩")
    assert s["ok"] and s["status"] == "dispatched" and s["async"] is True, s
    busy_observed = ad.probe_busy()
    cur = ad.cursor()
    assert cur.startswith("mcp|"), cur
    pr = {"state": "running"}
    deadline = time.time() + 8
    while time.time() < deadline:
        pr = ad.poll("D-MCP-001", cur, "⟨wb:mcp1234⟩")
        if pr["state"] != "running":
            break
        time.sleep(0.2)
    assert pr["state"] == "done" and pr["receipt_found"] and pr["summary"] == "MCP stdio 全流程自测通过", pr
    assert pr["evidence"] == ["D:/mock-mcp.txt"], pr

    # 错误路径：tool isError → error
    ad2 = GenericMcpAdapter(
        transport="stdio", command=sys.executable, args=[server],
        tool_name="no_such_tool", timeout_s=8)
    s2 = ad2.send({"id": "T-MCP-ERR", "dispatch_id": "D-MCP-ERR", "title": "x", "attempt_no": 1}, "⟨wb:e⟩")
    assert s2["ok"]  # 异步派发本身成功
    deadline = time.time() + 8
    pe = {"state": "running"}
    while time.time() < deadline:
        pe = ad2.poll("D-MCP-ERR", "mcp|0|0|generic-mcp", "⟨wb:e⟩")
        if pe["state"] != "running":
            break
        time.sleep(0.2)
    assert pe["state"] == "error", pe

    info = ("stdio handshake+3 methods ok; HTTP JSON+custom headers ok; CREATE_NO_WINDOW ok; "
            "adapter list_tools/health/async send/poll(done+error) ok; busy_observed=%s" % busy_observed)
    return info


# --------------------------------------------------------------------------- 19
def test_dynamic_agent_registry():
    """T-20261222-007：agents.json 动态注册表 + CDP/MCP 双模接入探测 + 动态派发与删除清理。"""
    from wb_adapters import GenericCdpAdapter, GenericMcpAdapter
    from wb_coordinators import build_plan_system_prompt

    d = mk_tmp()
    mock = MockAdapter("wuer")
    adapters = {
        "wuer": mock,
        "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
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

    mcp_script = os.path.join(d, "mock_mcp_server.py")
    with open(mcp_script, "w", encoding="utf-8") as f:
        f.write(_MOCK_MCP_SERVER_SRC)
    cdp_driver = os.path.join(d, "mock_cdp_driver.mjs")
    with open(cdp_driver, "w", encoding="utf-8") as f:
        f.write(
            "const out = {ok:true, title:'MockCdp', counts:{editors:1,buttons:2,containers:1},"
            "draft:{editor:['div[contenteditable]'],send_btn:['#send'],stop_btn:[],busy:[],"
            "user_msg:[],agent_msg:[],session_title:[],sidebar_item:[]}};\n"
            "process.stdout.write(JSON.stringify(out) + '\\n');\n"
        )
    apath = os.path.join(d, "agents.json")

    def disk_agents():
        with open(apath, encoding="utf-8") as f:
            return json.load(f)["agents"]

    try:
        # 1) 初始化：agents.json 落盘内置三泳道
        assert os.path.isfile(apath), "agents.json not created"
        assert [a["id"] for a in disk_agents()] == ["nizi", "shuzi", "wuer"]
        assert all(a["builtin"] and a["mode"] == "builtin" for a in disk_agents())
        code, la = req("GET", "/api/agents")
        assert code == 200 and [a["id"] for a in la["agents"]] == ["nizi", "shuzi", "wuer"], (code, la)
        assert la["agents"][0]["mode"] == "builtin" and la["agents"][0]["builtin"] is True

        # 2) 校验：ID 格式 / mode 合法性 / 重复 ID / mcp 必填
        code, _ = req("POST", "/api/agents", {"id": "Bad ID!", "mode": "mcp", "config": {"command": "x"}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "a1", "mode": "builtin", "config": {}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "mcp-agent", "mode": "mcp", "config": {"transport": "http"}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "nizi", "mode": "cdp", "config": {}})
        assert code == 409

        # 3) 预探测（未落盘）：MCP → 工具列表 + 入参字段
        code, pr = req("POST", "/api/agents/probe", {"mode": "mcp", "config": {
            "transport": "stdio", "command": sys.executable, "args": [mcp_script],
            "tool_name": "submit_task"}})
        assert code == 200 and pr["ok"] is True and pr["tool_count"] == 2, (code, pr)
        tmap = {t["name"]: t for t in pr["tools"]}
        assert "submit_task" in tmap and any(f["name"] == "prompt" for f in tmap["submit_task"]["input_fields"]), tmap
        assert [a["id"] for a in disk_agents()] == ["nizi", "shuzi", "wuer"], "probe must not persist"

        # 4) 预探测（未落盘）：CDP → 候选选择器草案
        code, pc = req("POST", "/api/agents/probe", {"mode": "cdp", "config": {
            "cdp": "http://127.0.0.1:9", "driver": cdp_driver,
            "profile": {"target_include": ["Mock"]}}})
        assert code == 200 and pc["ok"] is True and pc["draft"].get("editor") == ["div[contenteditable]"], (code, pc)

        # 5) 动态新增 MCP Agent（敏感 header 脱敏）
        code, ma = req("POST", "/api/agents", {
            "id": "mcp-agent", "name": "MCP 测试执行者", "mode": "mcp",
            "config": {"transport": "stdio", "command": sys.executable, "args": [mcp_script],
                       "tool_name": "submit_task", "prompt_arg": "prompt",
                       "headers": {"Authorization": "Bearer secret-xyz", "X-Trace": "1"}}})
        assert code == 201 and ma["id"] == "mcp-agent" and ma["mode"] == "mcp" and ma["builtin"] is False, (code, ma)
        assert ma["config"]["headers"]["Authorization"] == "***" and ma["config"]["headers"]["X-Trace"] == "1", ma
        assert "mcp-agent" in core.allowed_assignees() and isinstance(core.adapters["mcp-agent"], GenericMcpAdapter)
        assert "mcp-agent" in [a["id"] for a in disk_agents()]

        # 6) 动态新增 CDP Agent + PUT 编辑
        code, ca = req("POST", "/api/agents", {
            "id": "cdp-agent", "name": "CDP 测试执行者", "mode": "cdp",
            "config": {"cdp": "http://127.0.0.1:9", "driver": cdp_driver,
                       "profile": {"target_include": ["Mock"]}}})
        assert code == 201 and ca["mode"] == "cdp", (code, ca)
        assert isinstance(core.adapters["cdp-agent"], GenericCdpAdapter)
        code, ua = req("PUT", "/api/agents/cdp-agent", {"name": "CDP 改名"})
        assert code == 200 and ua["name"] == "CDP 改名" and ua["mode"] == "cdp", (code, ua)

        # 7) board 返回 mode / builtin / 脱敏 config
        code, board = req("GET", "/api/board")
        assert code == 200, code
        assert board["agents"]["mcp-agent"]["mode"] == "mcp" and board["agents"]["mcp-agent"]["builtin"] is False
        assert board["agents"]["mcp-agent"]["config"]["headers"]["Authorization"] == "***"
        assert board["agents"]["cdp-agent"]["mode"] == "cdp"
        assert board["agents"]["wuer"]["mode"] == "builtin" and board["agents"]["wuer"]["builtin"] is True

        # 8) 动态任务创建 → 派发 → 轮询回执（MCP 异步适配器）
        code, t = req("POST", "/api/tasks", {"title": "动态 MCP 任务", "brief": "mcp dispatch",
                                             "acceptance": ["收到回执"], "assignee": "mcp-agent"})
        assert code == 201 and t["status"] == "queued", (code, t)
        tid = t["id"]
        deadline = time.time() + 12
        tt = t
        while time.time() < deadline:
            core.tick()
            code, tt = req("GET", "/api/tasks/" + tid)
            if tt.get("status") in ("needs_review", "failed"):
                break
            time.sleep(0.08)
        assert tt["status"] == "needs_review", tt
        att = tt["attempts"][-1]
        assert att["result"] and att["result"].get("receipt_found") is True, att
        assert att["result"].get("summary") == "MCP stdio 全流程自测通过", att
        code, rv = req("POST", "/api/review/" + tid, {"decision": "accept", "notes": "ok"})
        assert code == 200 and rv["task"]["status"] == "done", (code, rv)

        # 9) 方案草案校验动态读取执行者集合
        code, plan = req("POST", "/api/plans/request", {"goal": "dynamic plan", "tasks": [
            {"temp_id": "t1", "title": "动态执行者", "acceptance": ["a"], "assignee": "mcp-agent"}]})
        assert code == 200 and plan["state"] == "proposed", (code, plan)
        code, plan2 = req("POST", "/api/plans/request", {"goal": "ghost plan", "tasks": [
            {"temp_id": "t1", "title": "未知执行者", "acceptance": ["a"], "assignee": "ghost-agent"}]})
        assert code == 200 and plan2["state"] == "invalid", (code, plan2)

        # 10) PLAN_SYSTEM_PROMPT 动态列出当前可用执行者
        prompt = build_plan_system_prompt({
            "constraints": {"assignees": ["nizi", "mcp-agent", ""]},
            "board": {"agents": {"nizi": {"name": "逆子 · WorkBuddy"},
                                 "mcp-agent": {"name": "MCP 测试执行者"}}},
        })
        assert '"mcp-agent"(MCP 测试执行者)' in prompt and '"nizi"(逆子 · WorkBuddy)' in prompt, prompt
        assert "mcp-agent" in core._dynamic_constraints()["assignees"]

        # 11) 给内置占位泳道 shuzi 绑定 cdp 模式，再切回 builtin
        code, bs = req("PUT", "/api/agents/shuzi", {
            "mode": "cdp", "config": {"cdp": "http://127.0.0.1:9", "driver": cdp_driver,
                                      "profile": {"target_include": ["Mock"]}}})
        assert code == 200 and bs["mode"] == "cdp" and bs["builtin"] is True, (code, bs)
        assert isinstance(core.adapters["shuzi"], GenericCdpAdapter)
        code, bs2 = req("PUT", "/api/agents/shuzi", {"mode": "builtin"})
        assert code == 200 and bs2["mode"] == "builtin" and bs2["builtin"] is True, (code, bs2)
        assert isinstance(core.adapters["shuzi"], UnimplementedAdapter)

        # 12) 禁止删除内置泳道
        code, de = req("DELETE", "/api/agents/shuzi")
        assert code in (400, 403), (code, de)

        # 13) 删除自定义 Agent：适配器清理 + agents.json 落盘 + 任务校验失效
        code, dl = req("DELETE", "/api/agents/mcp-agent")
        assert code == 200 and dl.get("deleted") is True, (code, dl)
        assert "mcp-agent" not in core.allowed_assignees() and "mcp-agent" not in core.adapters
        assert "mcp-agent" not in [a["id"] for a in disk_agents()]
        code, de2 = req("POST", "/api/tasks", {"title": "x", "acceptance": ["a"], "assignee": "mcp-agent"})
        assert code == 400, (code, de2)
        code, dl2 = req("DELETE", "/api/agents/cdp-agent")
        assert code == 200, (code, dl2)
        code, dl3 = req("DELETE", "/api/agents/cdp-agent")
        assert code == 404, (code, dl3)

        # 14) 内置泳道行为不受影响
        code, t2 = req("POST", "/api/tasks", {"title": "内置 wuer 任务", "acceptance": ["a"], "assignee": "wuer"})
        assert code == 201 and t2["assignee"] == "wuer" and t2["status"] == "queued", (code, t2)
        req("PATCH", "/api/tasks/" + t2["id"], {"action": "cancel"})
    finally:
        try:
            srv.shutdown()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass
    return ("agents.json builtin3 + dynamic mcp/cdp create/update/delete; probe cdp inspect + mcp tools/input_fields; "
            "board mode/builtin/masked; dynamic task dispatch→needs_review receipt; plan validation dynamic; "
            "prompt dynamic; builtin shuzi bind cdp→builtin; builtin delete forbidden")


# --------------------------------------------------------------------------- 20
def test_scheduler_pause_and_upstream_context():
    """T-20261222-009：全局暂停门控（settings/health/board 一致 + SSE + 持久化）与上游产物自动接力注入。"""
    from wb_adapters import build_natural_dispatch_text

    d = mk_tmp()
    mock_nizi = MockAdapter("nizi", "Mock · 逆子", "mock-nizi")
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    adapters = {
        "nizi": mock_nizi,
        "wuer": mock_wuer,
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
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
            "title": "上游 A", "assignee": "nizi",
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
            "title": "暂停期排队 Q", "assignee": "wuer",
            "acceptance": [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}],
        })
        assert q["status"] == "queued", q["status"]
        core.tick()
        assert core.get_task(q["id"])["status"] == "queued", "暂停期 queued 不应被派发"
        assert len(mock_wuer.sent) == 0, mock_wuer.sent

        # 暂停期：在途 A 仍能 poll → needs_review → rule 自动验收 done，解锁下游 B 回到 queued
        b = core.create_task({
            "title": "下游 B", "assignee": "wuer", "deps": [a["id"]],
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
        for needle in ("【上游已完成依赖产物与结论】", "[%s]" % a["id"], "上游 A", "nizi",
                       "验收通过 9/9", "D:/proof/up1.txt", "D:/proof/up2.md"):
            assert needle in txt, "下游任务书缺 %r:\n%s" % (needle, txt)
        uctx = bsent.get("upstream_context") or []
        assert len(uctx) == 1 and uctx[0]["task_id"] == a["id"] and uctx[0]["title"] == "上游 A" \
            and uctx[0]["assignee"] == "nizi" and uctx[0]["summary"] == "验收通过 9/9" \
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
            "title": "超长摘要 L", "assignee": "nizi",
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
    mock_nizi = MockAdapter("nizi", "Mock · 逆子", "mock-nizi")
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    adapters = {
        "nizi": mock_nizi, "wuer": mock_wuer,
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    try:
        core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
        canary = "HANDOFF-CANARY-20261223"
        # 1) 上游长回复：中间 520 字填充，末尾埋暗号 + 版本标识
        up = core.create_task({
            "title": "上游长回执", "assignee": "nizi",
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
        assert c["task_id"] == up["id"] and c["title"] == "上游长回执" and c["assignee"] == "nizi", c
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
            "title": "下游接力", "assignee": "wuer", "deps": [up["id"]],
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
            "title": "上游短回执", "assignee": "wuer",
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
        legacy_item = {"task_id": "T-legacy", "title": "旧版", "assignee": "nizi",
                       "summary": "旧版回执摘要 " + "旧" * 30, "evidence": ["D:/legacy.txt"]}
        lines = "\n".join(_format_upstream_context({"upstream_context": [legacy_item]}))
        assert "旧版回执摘要" in lines and "D:/legacy.txt" in lines and "T-legacy" in lines
        assert "结论摘要·末段" not in lines
        legacy_long = {"task_id": "T-legacy2", "title": "旧版长", "assignee": "nizi",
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


# --------------------------------------------------------------------------- 22
def test_capability_pool_routing():
    """T-20261223-001：@capability 能力池动态路由（在线 > 空闲 > 无路径锁冲突 > 低 RTT）+ capabilities 持久化。"""
    d = mk_tmp()
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    adapters = {
        "wuer": mock_wuer,
        "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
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
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    adapters = {
        "wuer": mock_wuer,
        "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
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
            {"temp_id": "t2", "title": "离线节点", "assignee": "shuzi", "acceptance": ["a"]},
            {"temp_id": "t3", "title": "空能力池", "assignee": "@ops", "acceptance": ["a"]},
            {"temp_id": "t4", "title": "写前端", "assignee": "wuer", "deps": ["t1"],
             "locks": ["D:/proj/a/sub"], "acceptance": ["a"]},
            {"temp_id": "t5", "title": "联调", "assignee": "wuer", "deps": ["t4"], "acceptance": ["a"]},
        ]})
        assert code == 200 and plan["state"] == "proposed", (code, plan)
        pid = plan["id"]
        code, pf = req("POST", "/api/plans/%s/preflight" % pid, {})
        assert code == 200 and pf["ok"] is True, (code, pf)
        for k in ("parallel_layers", "critical_path_len", "offline_assignees", "lock_serializations", "warnings"):
            assert k in pf, k
        assert pf["parallel_layers"] == [["t1", "t2", "t3"], ["t4"], ["t5"]], pf["parallel_layers"]
        assert pf["critical_path_len"] == 3, pf["critical_path_len"]
        assert "shuzi" in pf["offline_assignees"] and "@ops" in pf["offline_assignees"], pf["offline_assignees"]
        assert "coder-b" not in pf["offline_assignees"] and "wuer" not in pf["offline_assignees"]
        assert len(pf["lock_serializations"]) == 1, pf["lock_serializations"]
        ls = pf["lock_serializations"][0]
        assert ls["tasks"] == ["t1", "t4"] and ["d:/proj/a", "d:/proj/a/sub"] in ls["locks"], ls
        assert any("串行" in w for w in pf["warnings"]) and any("离线" in w for w in pf["warnings"]), pf["warnings"]
        # 覆盖 selected/overrides：只勾 t1 时只有一层、无锁串行
        code, pf2 = req("POST", "/api/plans/%s/preflight" % pid, {"selected": ["t1"]})
        assert code == 200 and pf2["parallel_layers"] == [["t1"]] and pf2["lock_serializations"] == [], pf2
        # 覆盖 assignee 改到在线 agent → 不再报离线
        code, pf3 = req("POST", "/api/plans/%s/preflight" % pid,
                        {"overrides": {"t2": {"assignee": "wuer"}, "t3": {"assignee": "coder-b"}}})
        assert code == 200 and pf3["offline_assignees"] == [], pf3["offline_assignees"]
        code, _ = req("POST", "/api/plans/P-NOPE/preflight", {})
        assert code == 404, code

        # ---------- B. recover: retry_with_note ----------
        mock_wuer.send_should_fail = "mock bridge down"
        code, r1 = req("POST", "/api/tasks", {"title": "会失败的任务", "brief": "原始说明",
                                              "assignee": "wuer", "acceptance": ACC})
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
        code, r2 = req("POST", "/api/tasks", {"title": "改派任务", "assignee": "wuer", "acceptance": ACC})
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
        assert ev2["payload"]["action"] == "reassign" and ev2["payload"]["from_assignee"] == "wuer" \
            and ev2["payload"]["to_assignee"] == "coder-b", ev2
        core.tick()
        r2c = core.get_task(r2["id"])
        assert r2c["status"] == "running" and r2c["assignee"] == "coder-b", (r2c["status"], r2c["assignee"])
        assert len(mb.sent) == 1 and mb.sent[0]["task_id"] == r2["id"]
        code, _ = req("POST", "/api/tasks/%s/recover" % r2["id"], {"action": "reassign", "assignee": "wuer"})
        assert code == 409, code   # running 不可改派
        mb.set_reply(mb.sent[0]["dispatch_id"], receipt_text(r2["id"], verify="验收通过 R2"))
        core.tick()
        assert core.get_task(r2["id"])["status"] == "done"

        # ---------- D. recover: skip_unblock ----------
        mock_wuer.send_should_fail = "upstream broken"
        code, u = req("POST", "/api/tasks", {"title": "上游坏节点", "assignee": "wuer", "acceptance": ACC})
        core.tick()
        ub = core.get_task(u["id"])
        assert ub["status"] == "failed", ub["status"]
        mock_wuer.send_should_fail = None
        code, dn = req("POST", "/api/tasks", {"title": "下游阻塞", "assignee": "wuer",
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
        code, e2 = req("POST", "/api/tasks", {"title": "跳过后的新下游", "assignee": "wuer",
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


# --------------------------------------------------------------------------- 24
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
        mock = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
        adapters = {"wuer": mock,
                    "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
                    "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222")}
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
                "title": "门禁任务", "assignee": "wuer", "acceptance": ["交付"],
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
            code, _ = req("POST", "/api/tasks", {"title": "坏契约", "assignee": "wuer", "acceptance": ["a"],
                                                 "contracts": {"preset_id": "no_such_preset"}})
            assert code == 400, code
            code, _ = req("POST", "/api/tasks", {"title": "坏断言", "assignee": "wuer", "acceptance": ["a"],
                                                 "contracts": {"ensures": [{"type": "eval", "code": "1"}]}})
            assert code == 400, code
            # PATCH /api/tasks 支持 contracts
            code, t_patch = req("POST", "/api/tasks", {"title": "PATCH契约", "assignee": "wuer", "acceptance": ["a"]})
            assert code == 201 and t_patch["contracts"] == {}, t_patch
            code, t_patched = req("PATCH", "/api/tasks/%s" % t_patch["id"], {"contracts": {
                "requires": [{"type": "file_exists", "path": gate_file}]}})
            assert code == 200 and t_patched["contracts"]["requires"][0]["type"] == "file_exists", (code, t_patched)
            code, _ = req("PATCH", "/api/tasks/%s" % t_patch["id"], {"action": "cancel"})
            assert code == 200, code

            # ---------- E. 方案草案任务项支持 contracts（request → confirm 落库） ----------
            code, plan = req("POST", "/api/plans/request", {"goal": "契约草案", "coordinator_id": "manual", "tasks": [
                {"temp_id": "t1", "title": "带契约节点", "assignee": "wuer", "acceptance": ["a"],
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
                "title": "硬契约失败自动打回", "assignee": "wuer", "acceptance": ["交付"],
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
                "title": "rule 契约全过", "assignee": "wuer", "acceptance": ["纯契约验收"],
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
                "title": "coordinator 契约全过", "assignee": "wuer", "acceptance": ["交付"],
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


def test_generic_cli_adapter():
    """T-20261223-011：GenericCliAdapter（CLI 三模式异步执行 / probe_cli / mode=cli 注册探测 / 报错路径 / CREATE_NO_WINDOW）。"""
    import inspect as _inspect
    from wb_adapters import GenericCliAdapter

    d = mk_tmp()
    mock_cli = os.path.join(d, "mock_cli.py")
    log_path = os.path.join(d, "cli_calls.jsonl")
    with open(mock_cli, "w", encoding="utf-8") as f:
        f.write(
            "import sys, json, os, time, re\n"
            "args = sys.argv[1:]\n"
            "if '--version' in args:\n"
            "    print('mock-cli 1.2.3'); sys.exit(0)\n"
            "if '--fail' in args:\n"
            "    sys.stderr.write('boom-stderr\\n'); sys.exit(3)\n"
            "if '--sleep' in args:\n"
            "    time.sleep(float(args[args.index('--sleep') + 1]))\n"
            "stdin_data = sys.stdin.read() if '--read-stdin' in args else ''\n"
            "prompt_arg = args[args.index('--prompt') + 1] if '--prompt' in args else ''\n"
            "brief_file = args[args.index('--brief') + 1] if '--brief' in args else ''\n"
            "brief_content = ''\n"
            "if brief_file:\n"
            "    try:\n"
            "        with open(brief_file, encoding='utf-8') as bf: brief_content = bf.read()\n"
            "    except Exception as e: brief_content = 'ERR:' + str(e)\n"
            "log = os.environ.get('MOCK_CLI_LOG')\n"
            "if log:\n"
            "    with open(log, 'a', encoding='utf-8') as lf:\n"
            "        lf.write(json.dumps({'stdin_len': len(stdin_data), 'prompt_arg': prompt_arg, 'brief_file': brief_file, 'brief_len': len(brief_content), 'argv': args}, ensure_ascii=False) + '\\n')\n"
            "text = stdin_data or prompt_arg or brief_content\n"
            "m = re.search(r'task_id:\\s*(\\S+)', text) or re.search(r'任务\\s+(T-[0-9A-Za-z-]+)', text)\n"
            "tid = m.group(1) if m else 'unknown'\n"
            "print('---WORKBENCH-RECEIPT---')\n"
            "print('task_id: ' + tid)\n"
            "print('status: done')\n"
            "print('artifacts: D:/a.txt')\n"
            "print('verify: mock-cli 验收通过 stdin=%d arg=%d file=%d' % (len(stdin_data), len(prompt_arg), len(brief_content)))\n"
            "print('---END-RECEIPT---')\n"
        )

    old_wb_data = os.environ.get("WOEK_WB_DATA")
    os.environ["WOEK_WB_DATA"] = d

    def _wait_poll(ad, dispatch_id, timeout=12.0):
        deadline = time.time() + timeout
        res = {"state": "running"}
        while time.time() < deadline:
            res = ad.poll(dispatch_id, "0", "⟨wb:t⟩")
            if res.get("state") != "running":
                break
            time.sleep(0.05)
        return res

    def _read_log():
        if not os.path.isfile(log_path):
            return []
        with open(log_path, "r", encoding="utf-8") as lf:
            return [json.loads(x) for x in lf.read().splitlines() if x.strip()]

    try:
        # ---------- A. 安全纪律：AST 校验 subprocess 调用无 shell 参数且全部带 CREATE_NO_WINDOW ----------
        import ast as _ast
        import textwrap as _textwrap
        src = _inspect.getsource(GenericCliAdapter)
        cls_node = _ast.parse(_textwrap.dedent(src)).body[0]
        sub_calls = []
        for node in _ast.walk(cls_node):
            if isinstance(node, _ast.Call) and isinstance(node.func, _ast.Attribute) \
                    and isinstance(node.func.value, _ast.Name) and node.func.value.id == "subprocess":
                kw = {k.arg: k.value for k in node.keywords if k.arg}
                assert "shell" not in kw, "GenericCliAdapter must not pass shell kwarg: %s" % _ast.unparse(node)
                assert "creationflags" in kw and "CREATE_NO_WINDOW" in _ast.unparse(kw["creationflags"]), \
                    "subprocess call missing CREATE_NO_WINDOW: %s" % _ast.unparse(node)
                sub_calls.append(node.func.attr)
        assert sub_calls.count("Popen") >= 1 and sub_calls.count("run") >= 1, sub_calls

        # ---------- B. health / probe_cli 直接单测 ----------
        ad_bad = GenericCliAdapter(command="definitely-no-such-cli-xyz-009", id="cli-bad")
        hb = ad_bad.health()
        assert hb["ok"] is False and hb["resolved_command"] is None and "command not found" in hb["detail"], hb
        pb = ad_bad.probe_cli()
        assert pb["ok"] is False and pb["resolved_command"] is None and "command not found" in pb["error"], pb

        ad = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--read-stdin"],
                               prompt_mode="stdin", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-unit",
                               version_args=[mock_cli, "--version"])
        h = ad.health()
        assert h["ok"] is True and h["resolved_command"] == sys.executable and "prompt_mode=stdin" in h["detail"], h
        pr = ad.probe_cli()
        assert pr["ok"] is True and pr["returncode"] == 0 and pr["resolved_command"] == sys.executable, pr
        assert "mock-cli 1.2.3" in pr["version_output"], pr
        ad_badver = GenericCliAdapter(command=sys.executable, args=[mock_cli], version_args=[mock_cli, "--fail"], id="cli-badver")
        pbv = ad_badver.probe_cli()
        assert pbv["ok"] is False and pbv["returncode"] == 3 and "boom-stderr" in pbv["version_output"], pbv
        ad_badcwd = GenericCliAdapter(command=sys.executable, args=[mock_cli], cwd=os.path.join(d, "no_such_dir"), id="cli-cwd")
        hc = ad_badcwd.health()
        assert hc["ok"] is False and "cwd not a directory" in hc["detail"], hc

        # ---------- C. 三模式异步 send + poll ----------
        base_task = {"id": "T-CLI-1", "attempt_no": 1, "title": "CLI 测试任务", "brief": "clitest brief 正文",
                     "acceptance": ["收到回执"], "dispatch_id": "d-cli-stdin"}
        r = ad.send(base_task, "⟨wb:t1⟩")
        assert r["ok"] is True and r["async"] is True and r["prompt_mode"] == "stdin", r
        p = _wait_poll(ad, "d-cli-stdin")
        assert p["state"] == "done" and p["receipt_found"] is True and p["matched_by"] == "cli_async_exec", p
        assert "验收通过" in p["summary"] and p["evidence"] == ["D:/a.txt"] and "---WORKBENCH-RECEIPT---" in p["raw_reply"], p
        calls = _read_log()
        assert calls and calls[-1]["stdin_len"] > 50 and calls[-1]["prompt_arg"] == "" and calls[-1]["brief_len"] == 0, calls[-1]

        ad_arg = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--prompt", "{prompt}", "--tid", "{task_id}"],
                                   prompt_mode="arg", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-arg")
        t_arg = dict(base_task, dispatch_id="d-cli-arg")
        r2 = ad_arg.send(t_arg, "⟨wb:t2⟩")
        assert r2["ok"] is True and r2["prompt_mode"] == "arg", r2
        p2 = _wait_poll(ad_arg, "d-cli-arg")
        assert p2["state"] == "done" and p2["receipt_found"] is True and "验收通过" in p2["summary"], p2
        calls = _read_log()
        assert calls[-1]["stdin_len"] == 0 and "CLI 测试任务" in calls[-1]["prompt_arg"] and "T-CLI-1" in calls[-1]["argv"], calls[-1]

        # arg 模式超长正文 → 落盘 dispatch-briefs/T-CLI-1-r1-cli.md + 短提示兜底
        ad_short = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--prompt", "{prompt}"],
                                     prompt_mode="arg", env={"MOCK_CLI_LOG": log_path},
                                     timeout_s=20, offload_threshold=50, id="cli-arg-short")
        t_long = dict(base_task, dispatch_id="d-cli-arg-long", brief="超长正文 " + ("细节 " * 200))
        ad_short.send(t_long, "⟨wb:t3⟩")
        p3 = _wait_poll(ad_short, "d-cli-arg-long")
        assert p3["state"] == "done", p3
        calls = _read_log()
        brief_path = os.path.join(d, "dispatch-briefs", "T-CLI-1-r1-cli.md")
        assert os.path.isfile(brief_path), "brief file not written: %s" % brief_path
        with open(brief_path, "r", encoding="utf-8") as bf:
            brief_text = bf.read()
        assert "超长正文" in brief_text and "验收标准" in brief_text, brief_text[:120]
        assert len(calls[-1]["prompt_arg"]) < 400 and "已保存到" in calls[-1]["prompt_arg"] and brief_path in calls[-1]["prompt_arg"], calls[-1]["prompt_arg"]

        # file 模式 + {brief_file} / {task_id} 占位符
        ad_file = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--brief", "{brief_file}", "--tid", "{task_id}"],
                                    prompt_mode="file", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-file")
        t_file = dict(base_task, id="T-CLI-FILE", attempt_no=2, dispatch_id="d-cli-file")
        r4 = ad_file.send(t_file, "⟨wb:t4⟩")
        assert r4["ok"] is True and r4["prompt_mode"] == "file", r4
        p4 = _wait_poll(ad_file, "d-cli-file")
        assert p4["state"] == "done" and p4["receipt_found"] is True, p4
        calls = _read_log()
        file2 = os.path.join(d, "dispatch-briefs", "T-CLI-FILE-r2-cli.md")
        assert os.path.isfile(file2), file2
        assert calls[-1]["brief_file"] == file2 and calls[-1]["brief_len"] > 50 and "T-CLI-FILE" in calls[-1]["argv"], calls[-1]

        # ---------- D. 错误路径：非零退出码 / 超时 / 后台 busy ----------
        ad_fail = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--fail"],
                                    prompt_mode="stdin", timeout_s=10, id="cli-fail")
        ad_fail.send(dict(base_task, dispatch_id="d-cli-fail"), "⟨wb:t5⟩")
        pf = _wait_poll(ad_fail, "d-cli-fail")
        assert pf["state"] == "error" and pf.get("returncode") == 3, pf
        assert "cli exited with code 3" in pf["detail"] and "boom-stderr" in pf["detail"], pf
        assert "boom-stderr" in (pf.get("stderr_tail") or ""), pf

        ad_to = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--sleep", "5"],
                                  prompt_mode="stdin", timeout_s=0.5, id="cli-timeout")
        ad_to.send(dict(base_task, dispatch_id="d-cli-to"), "⟨wb:t6⟩")
        pt = _wait_poll(ad_to, "d-cli-to", timeout=8.0)
        assert pt["state"] == "error" and "timeout" in pt["detail"], pt

        ad_busy = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--sleep", "0.8", "--read-stdin"],
                                    prompt_mode="stdin", timeout_s=10, id="cli-busy")
        assert ad_busy.probe_busy() is False
        ad_busy.send(dict(base_task, dispatch_id="d-cli-busy"), "⟨wb:t7⟩")
        deadline = time.time() + 3
        saw_busy = False
        while time.time() < deadline:
            if ad_busy.probe_busy():
                saw_busy = True
                break
            time.sleep(0.03)
        assert saw_busy is True, "probe_busy did not turn true during in-flight cli"
        pb2 = _wait_poll(ad_busy, "d-cli-busy", timeout=10)
        assert pb2["state"] == "done", pb2
        assert ad_busy.probe_busy() is False, "probe_busy should be false after done"
        assert ad_busy.cursor().startswith("cli|"), ad_busy.cursor()
        ad_busy.close()

        # ---------- E. 动态注册表 / API：mode=cli 注册、探测、脱敏、内置槽位绑定、删除清理 ----------
        mock = MockAdapter("wuer")
        adapters = {
            "wuer": mock,
            "nizi": UnimplementedAdapter("nizi", "逆子 · WorkBuddy", "workbuddy-cdp:9223"),
            "shuzi": UnimplementedAdapter("shuzi", "竖子 · QwenWork", "qwenwork-cdp:9222"),
        }
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        srv = build_server(core, "127.0.0.1", 0)
        base = "http://127.0.0.1:%d" % srv.server_address[1]
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

        def req(method, path, body=None):
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
            rq = urllib.request.Request(base + path, data=data, method=method,
                                        headers={"Content-Type": "application/json; charset=utf-8"})
            try:
                with urllib.request.urlopen(rq, timeout=15) as resp:
                    raw = resp.read().decode("utf-8")
                    return resp.status, json.loads(raw) if raw.strip() else None
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8", errors="replace")
                try:
                    return e.code, json.loads(raw)
                except Exception:
                    return e.code, {"raw": raw}

        try:
            apath = os.path.join(d, "agents.json")

            def disk_agents():
                with open(apath, encoding="utf-8") as f:
                    return json.load(f)["agents"]

            # 预探测（不落盘）
            code, prc = req("POST", "/api/agents/probe", {"mode": "cli", "config": {
                "command": sys.executable, "args": [mock_cli], "version_args": [mock_cli, "--version"]}})
            assert code == 200 and prc["ok"] is True and prc["mode"] == "cli", (code, prc)
            assert prc["resolved_command"] == sys.executable and prc["returncode"] == 0, prc
            assert "mock-cli 1.2.3" in prc["version_output"], prc
            assert [a["id"] for a in disk_agents()] == ["nizi", "shuzi", "wuer"], "probe must not persist"
            code, prbad = req("POST", "/api/agents/probe", {"mode": "cli", "config": {"command": "no-such-cli-abc-999"}})
            assert code == 200 and prbad["ok"] is False and "command not found" in prbad["error"], (code, prbad)
            # 校验：缺 command / 非法 prompt_mode / 非法 args → 400
            code, _ = req("POST", "/api/agents", {"id": "cli-bad1", "mode": "cli", "config": {}})
            assert code == 400, code
            code, _ = req("POST", "/api/agents", {"id": "cli-bad2", "mode": "cli", "config": {
                "command": sys.executable, "prompt_mode": "weird"}})
            assert code == 400, code
            code, _ = req("POST", "/api/agents", {"id": "cli-bad3", "mode": "cli", "config": {
                "command": sys.executable, "args": "not-a-list"}})
            assert code == 400, code

            # 新增 mode=cli Agent（env 敏感键脱敏）
            code, ca = req("POST", "/api/agents", {
                "id": "cli-agent", "name": "CLI 测试执行者", "mode": "cli",
                "config": {"command": sys.executable, "args": [mock_cli, "--read-stdin"],
                           "prompt_mode": "stdin",
                           "env": {"MOCK_CLI_LOG": log_path, "API_TOKEN": "secret-xyz", "PLAIN": "1"},
                           "timeout_s": 20, "offload_threshold": 5000}})
            assert code == 201 and ca["id"] == "cli-agent" and ca["mode"] == "cli" and ca["builtin"] is False, (code, ca)
            assert ca["config"]["env"]["API_TOKEN"] == "***" and ca["config"]["env"]["PLAIN"] == "1", ca
            assert ca["config"]["env"]["MOCK_CLI_LOG"] == log_path, ca
            assert isinstance(core.adapters["cli-agent"], GenericCliAdapter), type(core.adapters["cli-agent"])
            assert "cli-agent" in core.allowed_assignees()
            da = {a["id"]: a for a in disk_agents()}
            assert "cli-agent" in da and da["cli-agent"]["mode"] == "cli", da.keys()

            # GET /api/agents + board health
            code, la = req("GET", "/api/agents")
            assert code == 200 and any(a["id"] == "cli-agent" and a["mode"] == "cli" for a in la["agents"]), (code, la)
            code, brd = req("GET", "/api/board")
            assert code == 200 and brd["agents"]["cli-agent"]["mode"] == "cli"
            assert brd["agents"]["cli-agent"]["online"] is True, brd["agents"]["cli-agent"]
            assert brd["agents"]["cli-agent"]["health"]["resolved_command"] == sys.executable, brd["agents"]["cli-agent"]["health"]

            # PUT 编辑 cli-agent
            code, ua = req("PUT", "/api/agents/cli-agent", {"name": "CLI 改名"})
            assert code == 200 and ua["name"] == "CLI 改名" and ua["mode"] == "cli", (code, ua)
            code, ua2 = req("PUT", "/api/agents/cli-agent", {"config": {
                "command": sys.executable, "args": [mock_cli, "--prompt", "{prompt}"], "prompt_mode": "arg",
                "env": {"MOCK_CLI_LOG": log_path}, "timeout_s": 20}})
            assert code == 200 and ua2["mode"] == "cli" and isinstance(core.adapters["cli-agent"], GenericCliAdapter), (code, ua2)

            # 内置占位泳道 shuzi 绑定 cli 模式 → 还原 builtin
            code, su = req("PUT", "/api/agents/shuzi", {"mode": "cli", "config": {
                "command": sys.executable, "args": [mock_cli, "--read-stdin"],
                "env": {"MOCK_CLI_LOG": log_path}, "timeout_s": 20}})
            assert code == 200 and su["mode"] == "cli" and isinstance(core.adapters["shuzi"], GenericCliAdapter), (code, su)
            code, su2 = req("PUT", "/api/agents/shuzi", {"mode": "builtin", "config": {}})
            assert code == 200 and su2["mode"] == "builtin" and isinstance(core.adapters["shuzi"], UnimplementedAdapter), (code, su2)

            # 真实调度：cli-agent 任务 → tick 派发 → 异步 CLI → poll 回执 → needs_review
            core.set_review_mode({"mode": "rule", "max_auto_retries": 1})
            code, t = req("POST", "/api/tasks", {"title": "CLI 调度任务", "brief": "cli dispatch e2e",
                                                 "acceptance": ["收到回执"], "assignee": "cli-agent"})
            assert code == 201 and t["status"] == "queued", (code, t)
            tid = t["id"]
            core.tick()
            assert core.get_task(tid)["status"] == "running", core.get_task(tid)["status"]
            deadline = time.time() + 15
            tt = None
            while time.time() < deadline:
                core.tick()
                tt = core.get_task(tid)
                if tt["status"] == "needs_review":
                    break
                time.sleep(0.08)
            assert tt and tt["status"] == "needs_review", (tt or {}).get("status")
            last_att = tt["attempts"][-1]
            assert last_att["result"] and "验收通过" in (last_att["result"].get("summary") or ""), last_att["result"]
            code, _ = req("PATCH", "/api/tasks/%s" % tid, {"action": "cancel"})
            assert code == 200, code

            # DELETE 清理
            code, de = req("DELETE", "/api/agents/cli-agent")
            assert code == 200 and de.get("ok") is True, (code, de)
            assert "cli-agent" not in core.adapters and "cli-agent" not in [a["id"] for a in disk_agents()]
            code, la2 = req("GET", "/api/agents")
            assert code == 200 and all(a["id"] != "cli-agent" for a in la2["agents"]), la2
            return ("probe_cli ok; health ok/bad-cmd/bad-cwd ok; stdin/arg/file+offload async ok; "
                    "nonzero+timeout error ok; busy ok; CREATE_NO_WINDOW ok; mode=cli CRUD/probe/mask/builtin-slot/dispatch/delete ok")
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
        if old_wb_data is None:
            os.environ.pop("WOEK_WB_DATA", None)
        else:
            os.environ["WOEK_WB_DATA"] = old_wb_data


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
        core_old = Core(data_dir=d_old, adapters={"wuer": MockAdapter("wuer")}, poll_interval_s=0)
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
        t = core.create_task({"title": "Spec 规程派发", "brief": "验证规程注入", "assignee": "wuer",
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


def test_project_workspace_isolation():
    """多项目与工作区隔离：projects.json CRUD / DB 迁移 / 相对路径锁按项目根归一 / CLI 动态 cwd+env / 项目级暂停 / board 过滤。"""
    d = mk_tmp()
    root_a = os.path.join(d, "repo_a")
    root_b = os.path.join(d, "repo_b")
    os.makedirs(root_a, exist_ok=True)
    os.makedirs(root_b, exist_ok=True)
    core = Core(data_dir=d, adapters={
        "nizi": UnimplementedAdapter("nizi", "逆子", "cdp"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp"),
        "wuer": UnimplementedAdapter("wuer", "吾儿", "cdp"),
    }, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 1})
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

    try:
        # 1) 默认项目自动初始化且不可删除
        code, pr = req("GET", "/api/projects")
        assert code == 200 and any(p["id"] == "default" and p["builtin"] for p in pr["projects"]), (code, pr)
        code, _ = req("DELETE", "/api/projects/default")
        assert code == 409, code

        # 2) 创建两个独立项目 proj_a / proj_b，含独立 root_dir 与 env
        code, pa = req("POST", "/api/projects", {
            "id": "proj_a", "name": "项目 A", "root_dir": root_a, "env": {"WB_PROJ_MARK": "MARK_A"}
        })
        assert code == 201 and pa["id"] == "proj_a", (code, pa)
        code, pb = req("POST", "/api/projects", {
            "id": "proj_b", "name": "项目 B", "root_dir": root_b, "env": {"WB_PROJ_MARK": "MARK_B"}
        })
        assert code == 201 and pb["id"] == "proj_b", (code, pb)

        # 3) 注册两个 CLI Mock Agent（分别打印 os.getcwd() 与 WB_PROJ_MARK）
        cli_code = (
            "import os, sys; _ = sys.stdin.read(); "
            "print('CWD=' + os.getcwd().replace('\\\\', '/').lower()); "
            "print('MARK=' + os.environ.get('WB_PROJ_MARK', '')); "
            "print('---WORKBENCH-RECEIPT---'); "
            "print('status: done'); "
            "print('verify: CWD=' + os.getcwd().replace('\\\\', '/').lower() + ' MARK=' + os.environ.get('WB_PROJ_MARK', '')); "
            "print('---END-WORKBENCH-RECEIPT---')"
        )
        for aid in ("cli_a", "cli_b"):
            code, ca = req("POST", "/api/agents", {
                "id": aid, "name": aid, "mode": "cli",
                "config": {"command": sys.executable, "args": ["-c", cli_code], "prompt_mode": "stdin", "timeout_s": 15}
            })
            assert code == 201, (code, ca)

        # 4) 两个项目声明相同相对路径锁 src/app.py → 归一为不同绝对路径，可并发派发不误冲突
        code, ta = req("POST", "/api/tasks", {
            "title": "A 任务", "assignee": "cli_a", "project_id": "proj_a",
            "locks": ["src/app.py"], "acceptance": [{"text": "含 MARK_A", "check": {"type": "reply_contains", "text": "MARK_A"}}],
            "contracts": {"disabled": True},
        })
        code2, tb = req("POST", "/api/tasks", {
            "title": "B 任务", "assignee": "cli_b", "project_id": "proj_b",
            "locks": ["src/app.py"], "acceptance": [{"text": "含 MARK_B", "check": {"type": "reply_contains", "text": "MARK_B"}}],
            "contracts": {"disabled": True},
        })
        assert code == 201 and code2 == 201, (code, code2)
        assert ta["locks"][0].endswith("/repo_a/src/app.py") and tb["locks"][0].endswith("/repo_b/src/app.py"), (ta["locks"], tb["locks"])
        assert ta["locks"][0] != tb["locks"][0]

        # 5) 暂停 proj_a → 仅 proj_b 派发，proj_a 留在 queued
        code, upd = req("PUT", "/api/projects/proj_a", {"paused": True})
        assert code == 200 and upd["paused"] is True, (code, upd)
        core.tick()
        assert core.get_task(ta["id"])["status"] == "queued", core.get_task(ta["id"])["status"]
        assert core.get_task(tb["id"])["status"] in ("running", "done"), core.get_task(tb["id"])["status"]

        # 恢复 proj_a → 派发执行，等待两个任务都 done 并验证各自 cwd + env
        code, upd2 = req("PUT", "/api/projects/proj_a", {"paused": False})
        assert code == 200 and upd2["paused"] is False, (code, upd2)
        deadline = time.time() + 10.0
        while time.time() < deadline:
            core.tick()
            sa = core.get_task(ta["id"])["status"]
            sb = core.get_task(tb["id"])["status"]
            if sa == "done" and sb == "done":
                break
            time.sleep(0.08)
        ta_done = core.get_task(ta["id"])
        tb_done = core.get_task(tb["id"])
        assert ta_done["status"] == "done" and tb_done["status"] == "done", (ta_done["status"], tb_done["status"])
        sum_a = ta_done["attempts"][-1]["result"]["summary"]
        sum_b = tb_done["attempts"][-1]["result"]["summary"]
        assert root_a.replace("\\", "/").lower() in sum_a and "MARK_A" in sum_a, sum_a
        assert root_b.replace("\\", "/").lower() in sum_b and "MARK_B" in sum_b, sum_b

        # 6) /api/board?project_id=proj_a 严格隔离任务；project_id=all 返回全部
        code, ba = req("GET", "/api/board?project_id=proj_a")
        assert code == 200 and ba["active_project_id"] == "proj_a", (code, ba.get("active_project_id"))
        a_ids = [t["id"] for t in ba["tasks"]]
        assert ta["id"] in a_ids and tb["id"] not in a_ids, a_ids
        code, ball = req("GET", "/api/board?project_id=all")
        all_ids = [t["id"] for t in ball["tasks"]]
        assert ta["id"] in all_ids and tb["id"] in all_ids, all_ids

        # 7) 删除无活跃任务的项目成功
        code, del_res = req("DELETE", "/api/projects/proj_b")
        assert code == 200 and del_res["ok"] is True, (code, del_res)
        return "projects CRUD + default guard + relative lock resolution + CLI dynamic cwd/env + per-project pause + board filtering ok"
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


def test_project_memory_wiki():
    """项目共享 LLM Wiki (.wb-memory/)：自动 .gitignore / CRUD+search+log+lint / 验收后零 token 沉淀 / 派发 <=600 字目录注入 / 指挥官整理编译 / 跨项目隔离。"""
    coord_calls = []

    def coord_handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "wiki-compile-mock"}
        if method == "POST" and path == "/chat":
            coord_calls.append(body)
            return 200, {"reply": json.dumps({
                "pages": [{
                    "slug": "compiled-overview",
                    "title": "架构总览（指挥官整理）",
                    "category": "architecture",
                    "summary": "合并后的核心架构摘要",
                    "tags": ["arch", "compiled"],
                    "links": ["redlines"],
                    "pinned": False,
                    "content": "由指挥官整理归并的稳定架构说明。",
                }],
                "delete_slugs": ["draft-note"],
                "notes": "合并碎片词条并归档 draft-note",
            }, ensure_ascii=False)}
        return 404, {"error": "not found"}

    coord_srv, coord_base = _start_mock_coord_server(coord_handler)
    d = mk_tmp()
    repo_a = os.path.join(d, "git_repo_a")
    repo_b = os.path.join(d, "repo_b")
    os.makedirs(os.path.join(repo_a, ".git"), exist_ok=True)
    os.makedirs(repo_b, exist_ok=True)
    mock_wuer = MockAdapter("wuer", "Mock · 吾儿", "mock-wuer")
    core = Core(data_dir=d, adapters={
        "wuer": mock_wuer,
        "nizi": UnimplementedAdapter("nizi", "逆子", "cdp"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp"),
    }, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 0})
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

    try:
        # 1) 创建两个项目（proj_a 带 .git，proj_b 无 .git）
        code, _ = req("POST", "/api/projects", {"id": "proj_a", "name": "项目 A", "root_dir": repo_a})
        assert code == 201
        code, _ = req("POST", "/api/projects", {"id": "proj_b", "name": "项目 B", "root_dir": repo_b})
        assert code == 201

        # 2) 初始化 .wb-memory/ 并自动写入 .gitignore（幂等）
        code, idx = req("GET", "/api/projects/proj_a/memory")
        assert code == 200 and idx["gitignore_applied"] is True and idx["page_count"] == 0, (code, idx)
        gi_text = open(os.path.join(repo_a, ".gitignore"), encoding="utf-8").read()
        assert ".wb-memory/" in gi_text, gi_text
        # 再次调用不重复追加
        req("GET", "/api/projects/proj_a/memory")
        assert open(os.path.join(repo_a, ".gitignore"), encoding="utf-8").read().count(".wb-memory/") == 1

        # 3) 词条 CRUD + 置顶红线 + 断链 Lint 检测 + 检索
        code, p1 = req("POST", "/api/projects/proj_a/memory/pages", {
            "slug": "redlines", "title": "项目红线", "category": "redline",
            "summary": "绝对禁止修改钉版驱动", "tags": ["redline", "pinned"],
            "pinned": True, "content": "钉版哈希必须固定。",
        })
        assert code == 200 and p1["created"] is True and p1["page"]["pinned"] is True, (code, p1)
        code, p2 = req("POST", "/api/projects/proj_a/memory/pages", {
            "slug": "draft-note", "title": "临时草稿", "category": "general",
            "summary": "待合并碎片", "links": ["missing-slug"], "content": "含断链测试。",
        })
        assert code == 200
        code, lint1 = req("GET", "/api/projects/proj_a/memory/lint")
        assert code == 200 and lint1["healthy"] is False and len(lint1["broken_links"]) == 1, (code, lint1)
        code, sr = req("GET", "/api/projects/proj_a/memory/search?q=redline")
        assert code == 200 and any(x["slug"] == "redlines" for x in sr["results"]), (code, sr)

        # 4) 失败/未验收轮次绝不写入 .wb-memory/；验收通过（done）后零 token 自动沉淀
        ACC = [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}]
        code, t_fail = req("POST", "/api/tasks", {
            "title": "会失败的任务", "assignee": "wuer", "project_id": "proj_a",
            "locks": ["src/bad.py"], "acceptance": ACC, "contracts": {"disabled": True},
        })
        assert code == 201
        core.tick()
        last_d = mock_wuer.sent[-1]["dispatch_id"]
        # 验证派发正文收到 <=600 字项目记忆目录且置顶 redlines 排前
        sent_txt = mock_wuer.sent[-1]["text"]
        assert "【项目共享记忆目录（.wb-memory · 按需读取）】" in sent_txt, sent_txt
        assert "[置顶] redlines" in sent_txt, sent_txt
        assert len(mock_wuer.sent[-1]["payload"]["project_memory"]["index_text"]) <= 600
        # 交卷不满足验收 → needs_review（max_auto_retries=0），绝不写记忆
        mock_wuer.set_reply(last_d, receipt_text(t_fail["id"], verify="未达标"))
        core.tick()
        assert core.get_task(t_fail["id"])["status"] == "needs_review"
        code, idx_after_fail = req("GET", "/api/projects/proj_a/memory")
        assert not any("mod-bad" == x["slug"] for x in idx_after_fail["pages"]), idx_after_fail["pages"]
        # 人工打回并取消，释放泳道
        req("PATCH", "/api/tasks/%s" % t_fail["id"], {"action": "cancel"})

        # 5) 正常任务验收通过 → 自动零 token 沉淀到 mod-engine.md + log.md
        code, t_ok = req("POST", "/api/tasks", {
            "title": "实现核心引擎", "assignee": "wuer", "project_id": "proj_a",
            "locks": ["src/engine.py"], "acceptance": ACC, "contracts": {"disabled": True},
        })
        assert code == 201
        core.tick()
        last_ok = mock_wuer.sent[-1]["dispatch_id"]
        mock_wuer.set_reply(last_ok, receipt_text(t_ok["id"], artifacts="src/engine.py", verify="验收通过 ENGINE_OK"))
        core.tick()
        assert core.get_task(t_ok["id"])["status"] == "done"
        code, pg = req("GET", "/api/projects/proj_a/memory/pages/mod-engine")
        assert code == 200 and t_ok["id"] in pg["page"]["source_tasks"] and "ENGINE_OK" in pg["page"]["content"], (code, pg)

        # 6) 跨项目严格隔离：proj_b 没有任何 proj_a 的词条，派发正文不注入 proj_a 记忆
        code, idx_b = req("GET", "/api/projects/proj_b/memory")
        assert code == 200 and idx_b["page_count"] == 0, idx_b
        code, tb = req("POST", "/api/tasks", {
            "title": "B 独立任务", "assignee": "wuer", "project_id": "proj_b",
            "acceptance": ACC, "contracts": {"disabled": True},
        })
        core.tick()
        assert "【项目共享记忆目录" not in mock_wuer.sent[-1]["text"]
        mock_wuer.set_reply(mock_wuer.sent[-1]["dispatch_id"], receipt_text(tb["id"], verify="验收通过 B"))
        core.tick()

        # 7) 指挥官按需整理编译 Wiki
        code, _ = req("PUT", "/api/coordinators/http-json", {
            "enabled": True,
            "config": {"url": coord_base + "/plan", "chat_url": coord_base + "/chat", "health_url": coord_base + "/health"},
        })
        assert code == 200
        code, _ = req("PUT", "/api/coordinators/active", {"id": "http-json"})
        assert code == 200
        code, comp = req("POST", "/api/projects/proj_a/memory/compile", {})
        assert code == 200 and "compiled-overview" in comp["updated"] and "draft-note" in comp["deleted"], (code, comp)
        code, lint2 = req("GET", "/api/projects/proj_a/memory/lint")
        assert code == 200 and lint2["healthy"] is True, (code, lint2)
        code, log_res = req("GET", "/api/projects/proj_a/memory/log")
        assert code == 200 and any("compile" in x for x in log_res["entries"]), log_res
        return "auto-.gitignore + CRUD/search/lint + post-acceptance zero-token capture + <=600-char dispatch index + cross-project isolation + coordinator compile ok"
    finally:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        try:
            coord_srv.shutdown()
            coord_srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass


def test_cli_presets_env_probe():
    """GET /api/agents/cli-presets：目标预设全覆盖 + 必需字段 + 已检出项 command 为真实存在路径 + 无 shell=True。"""
    import inspect as _inspect
    import shutil as _shutil
    d = mk_tmp()
    core = Core(data_dir=d, adapters={
        "nizi": UnimplementedAdapter("nizi", "逆子", "cdp"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp"),
        "wuer": UnimplementedAdapter("wuer", "吾儿", "cdp"),
    }, poll_interval_s=0)
    srv = build_server(core, "127.0.0.1", 0)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def req(method, path):
        r = urllib.request.Request(base + path, method=method)
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    try:
        code, body = req("GET", "/api/agents/cli-presets")
        assert code == 200 and isinstance(body.get("presets"), list), (code, body)
        presets = body["presets"]
        by_id = {p["id"]: p for p in presets}
        targets = ("agy", "workbuddy_intl", "workbuddy", "qwenwork", "qoder",
                   "doubaowork", "codebuddy", "claude", "codex", "gemini", "custom")
        for pid in targets:
            assert pid in by_id, "missing preset: %s" % pid
        required = ("id", "name", "installed", "command", "resolved_command",
                    "args", "prompt_mode", "version_args", "hint")
        installed_cnt = 0
        for pid, p in by_id.items():
            for k in required:
                assert k in p, "%s missing field %s" % (pid, k)
            assert isinstance(p["installed"], bool), pid
            assert isinstance(p["args"], list) and isinstance(p["version_args"], list), pid
            assert p["prompt_mode"] in ("stdin", "arg", "file"), (pid, p["prompt_mode"])
            if p["installed"]:
                installed_cnt += 1
                cmd = p["command"]
                assert cmd and (os.path.isfile(cmd) or _shutil.which(cmd)), (pid, cmd)
                assert p["resolved_command"] and os.path.isfile(p["resolved_command"]), (pid, p["resolved_command"])
                assert p["resolved_command"] == os.path.abspath(cmd), (pid, cmd, p["resolved_command"])
            else:
                assert p["resolved_command"] == "", (pid, p["resolved_command"])
        # 本机 t1 实测的关键入口应被自动检出
        assert by_id["codebuddy"]["installed"] and by_id["codebuddy"]["resolved_command"].lower().endswith("buddy.cmd"), by_id["codebuddy"]
        assert by_id["qwenwork"]["installed"] and by_id["qwenwork"]["resolved_command"].lower().endswith("qianwen.cmd"), by_id["qwenwork"]
        assert by_id["qoder"]["installed"], by_id["qoder"]
        assert by_id["workbuddy_intl"]["installed"] and os.path.isfile(by_id["workbuddy_intl"]["command"]), by_id["workbuddy_intl"]
        assert by_id["agy"]["installed"] and by_id["agy"]["resolved_command"].lower().endswith("language_server.exe"), by_id["agy"]
        # 未安装项如实标注 installed=false
        assert by_id["doubaowork"]["installed"] is False and by_id["doubaowork"]["command"] == "doubao", by_id["doubaowork"]
        assert by_id["custom"]["installed"] is False and by_id["custom"]["command"] == "", by_id["custom"]
        # 源码级纪律：get_cli_presets 纯文件存在性/which，无 subprocess 调用 / shell 关键字实参（AST 级，注释不算）
        import ast as _ast
        import textwrap as _tw
        src = "\n".join(_tw.dedent(_inspect.getsource(fn))
                        for fn in (Core.get_cli_presets, Core._cli_probe_first_file, Core._cli_probe_which))
        tree = _ast.parse(src)
        for node in _ast.walk(tree):
            if isinstance(node, _ast.Call):
                kw = {k.arg for k in node.keywords if k.arg}
                assert "shell" not in kw, "shell=True keyword found"
                fn = node.func
                name = fn.id if isinstance(fn, _ast.Name) else (fn.attr if isinstance(fn, _ast.Attribute) else "")
                assert name not in ("Popen", "run", "check_output", "call", "check_call"), "subprocess call found: %s" % name
                assert not (isinstance(fn, _ast.Attribute) and isinstance(fn.value, _ast.Name) and fn.value.id == "subprocess"), "subprocess.* found"
        return "cli-presets 11 ids ok, installed=%d, all installed commands resolve to real files, no shell" % installed_cnt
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
        "nizi": UnimplementedAdapter("nizi", "逆子", "cdp"),
        "shuzi": UnimplementedAdapter("shuzi", "竖子", "cdp"),
        "wuer": UnimplementedAdapter("wuer", "吾儿", "cdp"),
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


TESTS = [
    ("cli_presets_env_probe", test_cli_presets_env_probe),
    ("state_machine_flow", test_state_machine_flow),
    ("dependency_block_unblock", test_dependency_block_unblock),
    ("confirmation_gate_closure", test_confirmation_gate_closure),
    ("restart_recovery_no_resend", test_restart_recovery_no_resend),
    ("manual_receipt_and_round_isolation", test_manual_receipt_and_round_isolation),
    ("receipt_parse_unit", test_receipt_parse_unit),
    ("http_api_sse", test_http_api_sse),
    ("dsh_real_transcript_helper", test_dsh_real_transcript_helper),
    ("coordinators_hot_switch_mock", test_coordinators_hot_switch_mock),
    ("nizi_adapter_readonly", test_nizi_adapter_readonly),
    ("antigravity_cdp_probe", test_antigravity_cdp_probe),
    ("chat_and_agui_sse", test_chat_and_agui_sse),
    ("review_mode_settings_and_rule", test_review_mode_settings_and_rule),
    ("review_mode_coordinator_and_retry_cap", test_review_mode_coordinator_and_retry_cap),
    ("lock_path_mutex_scheduling", test_lock_path_mutex_scheduling),
    ("auto_summary", test_auto_summary),
    ("generic_cdp_adapter", test_generic_cdp_adapter),
    ("generic_mcp_adapter", test_generic_mcp_adapter),
    ("dynamic_agent_registry", test_dynamic_agent_registry),
    ("scheduler_pause_and_upstream_context", test_scheduler_pause_and_upstream_context),
    ("structured_handoff_envelope", test_structured_handoff_envelope),
    ("capability_pool_routing", test_capability_pool_routing),
    ("plan_preflight_and_recover", test_plan_preflight_and_recover),
    ("contract_verification_engine", test_contract_verification_engine),
    ("spec_first_contract_discipline", test_spec_first_contract_discipline),
    ("generic_cli_adapter", test_generic_cli_adapter),
    ("project_workspace_isolation", test_project_workspace_isolation),
    ("project_memory_wiki", test_project_memory_wiki),
    ("generic_project_contracts", test_generic_project_contracts),
]


def main():
    passed = 0
    failed = 0
    for name, fn in TESTS:
        t0 = time.time()
        try:
            info = fn()
            passed += 1
            print("[PASS] %-36s (%.2fs) %s" % (name, time.time() - t0, info or ""))
        except Exception as e:
            failed += 1
            print("[FAIL] %-36s (%.2fs) %s: %s" % (name, time.time() - t0, type(e).__name__, e))
            traceback.print_exc()
        sys.stdout.flush()
    for d in TMP_DIRS:
        try:
            shutil.rmtree(d, ignore_errors=True)
        except Exception:
            pass
    print("\nSUMMARY PASS=%d FAIL=%d" % (passed, failed))
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
