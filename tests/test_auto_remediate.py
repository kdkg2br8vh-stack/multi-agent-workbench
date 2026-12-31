# -*- coding: utf-8 -*-
"""T-20261226-001：Auto-Remediate 自动补救引擎 / 测试防空转硬规则 / 4 道熔断护栏专项单测。"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request

from workbench.adapters import MockAdapter, UnimplementedAdapter
from workbench.core import Core
from workbench.models import WorkbenchError
from workbench.server.http_server import build_server
from tests.helpers import _start_mock_coord_server, mk_tmp, receipt_text


def _setup_env(plan_tasks=None, plan_busy_left=0, review_queue=None):
    """起一个带 http-json Mock 指挥官（/health + /chat 评审 + /plan 补救方案）的隔离 Core。"""
    state = {"chat_calls": 0, "plan_calls": 0, "busy_left": int(plan_busy_left),
             "review": list(review_queue or []), "plan_requests": [],
             "plan_questions": None, "plan_tasks_override": None}

    def handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "remediate-mock"}
        if method == "POST" and path == "/chat":
            state["chat_calls"] += 1
            if state["review"]:
                obj = state["review"].pop(0)
            else:
                obj = {"decision": "reject",
                       "checks": [{"item": "验收", "ok": False, "reason": "mock reject"}],
                       "notes": "mock reject"}
            return 200, {"reply": json.dumps(obj, ensure_ascii=False)}
        if method == "POST" and path == "/plan":
            state["plan_calls"] += 1
            state["plan_requests"].append(body)
            if state["busy_left"] > 0:
                state["busy_left"] -= 1
                return 503, {"error": "Antigravity 正在生成中，已拒发（不点停止、不打断）"}
            if state.get("plan_questions"):
                return 200, {"summary": "", "questions": list(state["plan_questions"]), "tasks": []}
            tasks = state.get("plan_tasks_override")
            if tasks is None:
                tasks = plan_tasks(state) if callable(plan_tasks) else plan_tasks
            if tasks is None:
                tasks = [{"temp_id": "t1", "title": "修复缺陷", "brief": "修复导致验收失败的缺陷",
                          "acceptance": ["修复通过"], "assignee": "agent-3", "deps": [], "priority": 1}]
            return 200, {"summary": "auto_remediate 修复方案", "tasks": tasks}
        return 404, {"error": "not found"}

    srv, base = _start_mock_coord_server(handler)
    d = mk_tmp()
    cfg = {"version": 1, "active": "remmock", "coordinators": [
        {"id": "manual", "kind": "manual", "name": "手动", "enabled": True, "config": {}},
        {"id": "remmock", "kind": "http-json", "name": "补救评审 Mock", "enabled": True,
         "config": {"url": base + "/plan", "timeout_s": 10}},
    ]}
    with open(os.path.join(d, "coordinators.json"), "w", encoding="utf-8") as f:
        f.write(json.dumps(cfg, ensure_ascii=False))
    mock = MockAdapter("agent-3")
    adapters = {
        "agent-3": mock,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    return d, core, mock, state, srv


def _ro_task(core, title="只读测试：全链路回归核验", **kw):
    body = {"title": title, "assignee": "agent-3", "acceptance": ["回执通过"],
            "contracts": {"preset_id": "readonly_probe"}}
    body.update(kw)
    return core.create_task(body)


def _drive_review(core, mock, task_id, raw=None):
    core.tick()  # dispatch → running
    att = core.get_task(task_id)["attempts"][-1]
    mock.set_reply(att["dispatch_id"], raw if raw is not None else receipt_text(task_id))
    core.tick()  # poll → needs_review → auto review
    return core.get_task(task_id)


def _ev_kinds(core, since=0):
    return [e["kind"] for e in core.read_events_since(since)]


def _remediate_plans(core):
    return [p for p in core.list_plans() if p.get("source") == "auto_remediate"]


# --------------------------------------------------------------------------- 1
def test_remediate_settings_and_modes():
    """三档行为：off 回落既有重派 / draft 只生成草稿不派发 / auto 自动 confirm_plan 派发；设置持久化与校验。"""
    d, core, mock, state, srv = _setup_env()
    try:
        assert core.get_remediate_settings() == {"mode": "draft", "max_remediate_rounds": 2}
        got = core.set_remediate_settings({"mode": "auto", "max_remediate_rounds": 3})
        assert got == {"mode": "auto", "max_remediate_rounds": 3}, got
        core2 = Core(data_dir=d, adapters={}, poll_interval_s=0)
        try:
            assert core2.get_remediate_settings() == got, core2.get_remediate_settings()
        finally:
            core2.close()
        for bad in ({"mode": "bogus"}, {"max_remediate_rounds": 4}, {"max_remediate_rounds": -1}):
            try:
                core.set_remediate_settings(bad)
                raise AssertionError("invalid remediate settings should be rejected: %r" % (bad,))
            except WorkbenchError as e:
                assert e.status == 400, e.status
        assert core.health()["remediate_settings"] == got, core.health().get("remediate_settings")
        assert core.board()["remediate_settings"] == got, core.board().get("remediate_settings")

        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})

        # ---- off：关闭自动补救 → 回落既有打回重派
        core.set_remediate_settings({"mode": "off", "max_remediate_rounds": 2})
        t_off = _ro_task(core, title="只读测试：off 档回落")
        core.tick()
        att = core.get_task(t_off["id"])["attempts"][-1]
        mock.set_reply(att["dispatch_id"], receipt_text(t_off["id"]))
        core.tick()
        cur = core.get_task(t_off["id"])
        assert cur["status"] in ("queued", "blocked"), cur["status"]
        assert cur["current_attempt"] == 2, cur["current_attempt"]
        assert cur["attempts"][0]["review"]["decision"] == "reject", cur["attempts"][0]["review"]
        assert not [p for p in _remediate_plans(core) if p["source_task_id"] == t_off["id"]], "off 档不得生成补救方案"
        assert "remediate.skipped" in _ev_kinds(core)
        core.patch_task(t_off["id"], {"action": "cancel"})

        # ---- draft：生成补救方案草稿（proposed），不自动派发
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        t_dr = _ro_task(core, title="只读测试：draft 档草稿")
        cur = _drive_review(core, mock, t_dr["id"])
        assert cur["status"] == "rejected", cur["status"]
        rv = cur["attempts"][0]["review"]
        assert rv["decision"] == "remediate_triggered" and rv["remediate_plan_id"], rv
        assert rv["auto_dispatched"] is False and rv["remediate_draft_reason"] == "mode_draft", rv
        p_dr = core.get_plan(rv["remediate_plan_id"])
        assert p_dr["source"] == "auto_remediate" and p_dr["state"] == "proposed", p_dr
        assert p_dr["source_task_id"] == t_dr["id"] and p_dr["root_task_id"] == t_dr["id"]
        assert p_dr["remediate_round"] == 1 and p_dr["root_cause"], p_dr
        assert not [t for t in core.list_tasks() if t.get("plan_id") == p_dr["id"]], "draft 档不得自动建补救任务"
        assert "remediate.plan.draft" in _ev_kinds(core)

        # ---- auto：自动 confirm_plan 派发补救任务
        core.set_remediate_settings({"mode": "auto", "max_remediate_rounds": 2})
        t_au = _ro_task(core, title="只读测试：auto 档自动派发")
        cur = _drive_review(core, mock, t_au["id"])
        rv = cur["attempts"][0]["review"]
        assert cur["status"] == "rejected" and rv["decision"] == "remediate_triggered", rv
        assert rv["auto_dispatched"] is True and rv["remediate_tasks"], rv
        p_au = core.get_plan(rv["remediate_plan_id"])
        assert p_au["state"] == "approved" and p_au["source"] == "auto_remediate", p_au
        rem_tasks = [t for t in core.list_tasks() if t.get("plan_id") == p_au["id"]]
        assert len(rem_tasks) == 1 and rem_tasks[0]["id"] == rv["remediate_tasks"][0], rem_tasks
        assert rem_tasks[0]["status"] in ("queued", "running", "blocked"), rem_tasks[0]["status"]
        kinds = _ev_kinds(core)
        for k in ("remediate.plan.created", "remediate.triggered", "remediate.auto_dispatched", "plan.confirmed"):
            assert k in kinds, "missing event %s" % k
        return "default draft/2 持久化+400 校验; off→回落重派; draft→proposed 不派发; auto→approved+建补救任务"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 2
def test_remediate_readonly_review_no_spin():
    """规则(a)：只读测试任务被 coordinator reject 且漏填 reject_kind → 默认 remediate_fix，不原地重派空转。"""
    d, core, mock, state, srv = _setup_env()
    try:
        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        t = _ro_task(core, title="只读测试：E2E 回归核验",
                     brief="只读测试并核验接口与页面，不修改任何文件")
        cur = _drive_review(core, mock, t["id"])
        assert cur["status"] == "rejected", cur["status"]
        assert cur["current_attempt"] == 1, cur["current_attempt"]
        rv = cur["attempts"][0]["review"]
        assert rv["decision"] == "remediate_triggered", rv
        assert rv["remediate_plan_id"] and rv["remediate_round"] == 1, rv
        assert rv["root_task_id"] == t["id"] and rv["root_cause"], rv
        assert rv["remediate_source"] == "coordinator_reject", rv
        # 未原地重派：只派发过 1 次，且该任务无 task.requeued 事件
        assert len(mock.sent) == 1, len(mock.sent)
        evs = core.read_events_since(0)
        assert not [e for e in evs if e["kind"] == "task.requeued" and e.get("task_id") == t["id"]], \
            "只读测试任务不得原地重派空转"
        trig = [e for e in evs if e["kind"] == "remediate.triggered" and e.get("task_id") == t["id"]]
        assert len(trig) == 1 and trig[0]["payload"]["decision"] == "remediate_triggered", trig
        assert trig[0]["payload"]["remediate_plan_id"] == rv["remediate_plan_id"]
        p = core.get_plan(rv["remediate_plan_id"])
        assert p["source"] == "auto_remediate" and p["source_task_id"] == t["id"] and p["root_task_id"] == t["id"]
        assert p["remediate_round"] == 1 and p["remediate_attempt_no"] == 1 and p["root_cause"], p
        # 故障上下文打包：原任务书 + 失败回执 + 评审 notes + 同草案上游改动路径 + 契约明细
        goal = p["goal"]
        for token in ("Auto-Remediate", "只读测试：E2E 回归核验", "原任务说明：", "失败回执摘要：",
                      "mock reject", "同草案上游改动路径", "未通过的契约断言", "评审 notes："):
            assert token in goal, "goal missing %r" % token
        req = state["plan_requests"][-1]
        assert req["constraints"]["auto_remediate"] is True and req["constraints"]["source"] == "auto_remediate"
        assert req["constraints"]["root_task_id"] == t["id"] and req["constraints"]["remediate_round"] == 1
        return "漏填 reject_kind→默认 remediate_fix：1 次派发/零 requeue/方案 round=1/故障上下文 8 要素齐全"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 3
def test_remediate_retry_same_task_once_then_force():
    """规则(a) 边界：显式 retry_same_task 且 attempt<=1 允许重跑 1 次；第 2 次仍不通过强制转补救。"""
    d, core, mock, state, srv = _setup_env(review_queue=[
        {"decision": "reject", "reject_kind": "retry_same_task", "remediate_needed": False,
         "checks": [{"item": "x", "ok": False, "reason": "执行者漏跑"}], "notes": "偶发遗漏，允许重跑一次"},
        {"decision": "reject", "reject_kind": "retry_same_task", "remediate_needed": False,
         "checks": [{"item": "x", "ok": False, "reason": "仍漏跑"}], "notes": "第二次仍不通过"},
    ])
    try:
        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        t = _ro_task(core, title="只读测试：允许重跑一次")
        # 第 1 轮：显式 retry_same_task 且 attempt_no=1 → 允许重跑 1 次（requeue attempt 2）
        cur = _drive_review(core, mock, t["id"])
        assert cur["status"] in ("queued", "blocked"), cur["status"]
        assert cur["current_attempt"] == 2, cur["current_attempt"]
        assert cur["attempts"][0]["review"]["decision"] == "reject", cur["attempts"][0]["review"]
        assert not _remediate_plans(core), "第 1 次允许重跑时不得生成补救方案"
        # 第 2 轮：仍 reject（即使仍标 retry_same_task）→ attempt_no=2 > 1 强制转补救
        core.tick()  # dispatch attempt 2
        att2 = core.get_task(t["id"])["attempts"][-1]
        assert att2["attempt_no"] == 2, att2
        mock.set_reply(att2["dispatch_id"], receipt_text(t["id"]))
        core.tick()
        cur2 = core.get_task(t["id"])
        assert cur2["status"] == "rejected", cur2["status"]
        assert cur2["current_attempt"] == 2, cur2["current_attempt"]
        rv2 = cur2["attempts"][1]["review"]
        assert rv2["decision"] == "remediate_triggered" and rv2["remediate_plan_id"], rv2
        assert rv2["remediate_round"] == 1 and rv2["root_task_id"] == t["id"], rv2
        assert len(mock.sent) == 2, len(mock.sent)
        assert state["plan_calls"] == 1, state["plan_calls"]
        # 第 1 轮若同时 remediate_needed=True → 即使标 retry_same_task 也立即转补救
        state["review"] = [{"decision": "reject", "reject_kind": "retry_same_task", "remediate_needed": True,
                            "root_cause": "接口返回 500 属产品缺陷", "notes": "需修复"}]
        t2 = _ro_task(core, title="只读测试：remediate_needed 优先")
        cur3 = _drive_review(core, mock, t2["id"])
        rv3 = cur3["attempts"][0]["review"]
        assert cur3["status"] == "rejected" and rv3["decision"] == "remediate_triggered", rv3
        assert "接口返回 500" in rv3["root_cause"], rv3["root_cause"]
        return "retry_same_task 第1次→requeue attempt2；第2次→强制补救 round=1；remediate_needed=True 立即补救"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 4
def test_remediate_contract_assertion_split():
    """规则(b)：只读测试任务 ensures 硬契约失败按断言类型分流（硬断言直出补救；纯 receipt_regex 无报错特征重跑 1 次）。"""
    d, core, mock, state, srv = _setup_env()
    try:
        core.set_review_mode({"mode": "rule", "max_auto_retries": 2})
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        missing = os.path.join(d, "no_such_artifact.txt")
        # (i) file_exists 硬断言失败 → 直接补救（不重跑）
        t1 = core.create_task({"title": "只读测试：产物存在性核验", "assignee": "agent-3", "acceptance": ["回执通过"],
                               "contracts": {"ensures": [{"type": "file_exists", "path": missing}]}})
        cur = _drive_review(core, mock, t1["id"])
        rv = cur["attempts"][0]["review"]
        assert cur["status"] == "rejected" and rv["decision"] == "remediate_triggered", rv
        assert "file_exists" in rv["root_cause"], rv["root_cause"]
        assert len(mock.sent) == 1, "硬断言失败不得原地重跑"
        assert state["plan_calls"] == 1, state["plan_calls"]
        # (ii) http_assert 硬断言失败 → 直接补救
        t2 = core.create_task({"title": "只读测试：接口状态核验", "assignee": "agent-3", "acceptance": ["回执通过"],
                               "contracts": {"ensures": [{"type": "http_assert",
                                                          "url": "http://127.0.0.1:1/health",
                                                          "expect_status": 200, "timeout_s": 1}]}})
        cur2 = _drive_review(core, mock, t2["id"])
        rv2 = cur2["attempts"][0]["review"]
        assert cur2["status"] == "rejected" and rv2["decision"] == "remediate_triggered", rv2
        assert "http_assert" in rv2["root_cause"], rv2["root_cause"]
        assert state["plan_calls"] == 2, state["plan_calls"]
        # (iii) 纯 receipt_regex 未命中且回执无 FAIL=/Traceback/AssertionError → 允许重跑 1 次；第 2 次转补救
        t3 = core.create_task({"title": "只读测试：回执关键字核验", "assignee": "agent-3", "acceptance": ["回执通过"],
                               "contracts": {"ensures": [{"type": "receipt_regex", "pattern": "验收通过"}]}})
        cur3 = _drive_review(core, mock, t3["id"], raw=receipt_text(t3["id"], verify="自测通过 12/12"))
        assert cur3["status"] in ("queued", "blocked"), cur3["status"]
        assert cur3["current_attempt"] == 2, cur3["current_attempt"]
        assert cur3["attempts"][0]["review"]["decision"] == "reject", cur3["attempts"][0]["review"]
        assert state["plan_calls"] == 2, "纯 receipt_regex 未命中首轮应先重跑，不生成补救方案"
        core.tick()  # dispatch attempt 2
        att3b = core.get_task(t3["id"])["attempts"][-1]
        assert att3b["attempt_no"] == 2, att3b
        mock.set_reply(att3b["dispatch_id"], receipt_text(t3["id"], verify="自测通过 12/12"))
        core.tick()
        cur3b = core.get_task(t3["id"])
        rv3b = cur3b["attempts"][1]["review"]
        assert cur3b["status"] == "rejected" and rv3b["decision"] == "remediate_triggered", rv3b
        assert state["plan_calls"] == 3, state["plan_calls"]
        # (iv) receipt_regex 未命中但回执含 Traceback → 首轮直接补救
        t4 = core.create_task({"title": "只读测试：回执带报错", "assignee": "agent-3", "acceptance": ["回执通过"],
                               "contracts": {"ensures": [{"type": "receipt_regex", "pattern": "验收通过"}]}})
        raw4 = "执行异常\nTraceback (most recent call last):\n  File \"x.py\", line 1\n" + receipt_text(t4["id"], verify="失败")
        cur4 = _drive_review(core, mock, t4["id"], raw=raw4)
        rv4 = cur4["attempts"][0]["review"]
        assert cur4["status"] == "rejected" and rv4["decision"] == "remediate_triggered", rv4
        assert "receipt_regex" in rv4["root_cause"], rv4["root_cause"]
        # (v) receipt_regex 未命中但回执含 FAIL= → 首轮直接补救
        t5 = core.create_task({"title": "只读测试：回执带 FAIL=", "assignee": "agent-3", "acceptance": ["回执通过"],
                               "contracts": {"ensures": [{"type": "receipt_regex", "pattern": "验收通过"}]}})
        raw5 = "FAIL=2 passed=3\n" + receipt_text(t5["id"], verify="部分通过")
        cur5 = _drive_review(core, mock, t5["id"], raw=raw5)
        rv5 = cur5["attempts"][0]["review"]
        assert cur5["status"] == "rejected" and rv5["decision"] == "remediate_triggered", rv5
        assert state["plan_calls"] == 5, state["plan_calls"]
        return "file_exists/http_assert 直出补救; 纯 receipt_regex 首轮重跑第2轮补救; Traceback/FAIL= 首轮补救"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 5
def test_remediate_guards_budget_dedup_pause():
    """护栏：根任务链轮次预算熔断 / 同 (task_id, attempt_no) 幂等去重 / scheduler_paused、questions、preflight 阻断降级 draft。"""
    d, core, mock, state, srv = _setup_env()
    try:
        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})

        # ---- 护栏 1：预算轮次熔断（max_remediate_rounds=1：第 1 轮补救后再次失败 → budget_exhausted 转人工）
        core.set_remediate_settings({"mode": "auto", "max_remediate_rounds": 1})
        t1 = _ro_task(core, title="只读测试：预算熔断首轮")
        cur = _drive_review(core, mock, t1["id"])
        rv = cur["attempts"][0]["review"]
        assert rv["decision"] == "remediate_triggered" and rv["auto_dispatched"] is True, rv
        p1 = core.get_plan(rv["remediate_plan_id"])
        assert p1["remediate_round"] == 1 and p1["state"] == "approved", p1
        rem_tasks = [t for t in core.list_tasks() if t.get("plan_id") == p1["id"]]
        assert len(rem_tasks) == 1, rem_tasks
        t_rem = rem_tasks[0]
        assert t_rem["status"] == "queued", t_rem["status"]
        # 补救任务再次失败（第 2 轮需求 > max=1）→ 熔断
        state["review"] = [{"decision": "reject", "reject_kind": "remediate_fix", "remediate_needed": True,
                            "root_cause": "修复后仍失败", "notes": "仍不通过"}]
        cur_rem = _drive_review(core, mock, t_rem["id"])
        assert cur_rem["status"] == "needs_review", cur_rem["status"]
        rv_rem = cur_rem["attempts"][0]["review"]
        assert rv_rem["decision"] == "max_auto_retries" and rv_rem.get("manual_required") is True, rv_rem
        assert rv_rem.get("remediate_budget_exhausted") is True and rv_rem.get("remediate_round") == 2, rv_rem
        assert rv_rem.get("root_task_id") == t1["id"], rv_rem
        assert len(_remediate_plans(core)) == 1, "熔断后不得再生成补救方案"
        be = [e for e in core.read_events_since(0) if e["kind"] == "remediate.budget_exhausted"]
        assert len(be) == 1 and be[0]["payload"]["round"] == 2 and be[0]["payload"]["max_remediate_rounds"] == 1, be
        assert be[0]["payload"]["root_task_id"] == t1["id"], be

        # ---- 护栏 2：同 (task_id, attempt_no) 幂等去重
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        t2 = _ro_task(core, title="只读测试：幂等去重")
        cur2 = _drive_review(core, mock, t2["id"])
        rv2 = cur2["attempts"][0]["review"]
        assert rv2["decision"] == "remediate_triggered", rv2
        plan_count_before = len(_remediate_plans(core))
        again = core.trigger_remediate_for_task(t2["id"], actor="user", manual=True)
        assert again.get("deduped") is True and again.get("plan_id") == rv2["remediate_plan_id"], again
        assert again.get("triggered") is False and again.get("handled") is True, again
        again_auto = core.trigger_remediate_for_task(t2["id"], actor="system")
        assert again_auto.get("deduped") is True and again_auto.get("plan_id") == rv2["remediate_plan_id"], again_auto
        assert len(_remediate_plans(core)) == plan_count_before, "同轮次重复触发不得新建补救方案"
        assert "remediate.deduped" in _ev_kinds(core)

        # ---- 护栏 4a：scheduler_paused=true → auto 档强制降级 draft
        core.set_remediate_settings({"mode": "auto", "max_remediate_rounds": 2})
        t3 = _ro_task(core, title="只读测试：暂停降级")
        core.tick()  # 先派发到 running（暂停只拦 queued 派发，poll/review 照常）
        att3 = core.get_task(t3["id"])["attempts"][-1]
        mock.set_reply(att3["dispatch_id"], receipt_text(t3["id"]))
        core.set_scheduler_paused(True)
        core.tick()  # poll → review → auto 档因暂停降级 draft
        cur3 = core.get_task(t3["id"])
        rv3 = cur3["attempts"][0]["review"]
        assert rv3["decision"] == "remediate_triggered", rv3
        assert rv3["auto_dispatched"] is False and rv3["remediate_draft_reason"] == "scheduler_paused", rv3
        p3 = core.get_plan(rv3["remediate_plan_id"])
        assert p3["state"] == "proposed", p3["state"]
        assert not [t for t in core.list_tasks() if t.get("plan_id") == p3["id"]], "暂停时不得自动建补救任务"
        dg = [e for e in core.read_events_since(0) if e["kind"] == "remediate.downgraded"]
        assert any(e["payload"]["reason"] == "scheduler_paused" and e["plan_id"] == p3["id"] for e in dg), dg
        core.set_scheduler_paused(False)

        # ---- 护栏 4b：方案含 questions（clarifying）→ 降级 draft
        state["plan_questions"] = ["请补充失败日志全文"]
        t4 = _ro_task(core, title="只读测试：问题澄清降级")
        cur4 = _drive_review(core, mock, t4["id"])
        rv4 = cur4["attempts"][0]["review"]
        assert rv4["decision"] == "remediate_triggered" and rv4["auto_dispatched"] is False, rv4
        assert rv4["remediate_draft_reason"] == "plan_clarifying", rv4
        p4 = core.get_plan(rv4["remediate_plan_id"])
        assert p4["state"] == "clarifying" and p4["questions"], p4
        state["plan_questions"] = None

        # ---- 护栏 4c：preflight 阻断（补救任务执行者离线）→ 降级 draft
        state["plan_tasks_override"] = [{"temp_id": "t1", "title": "离线执行者修复任务", "brief": "b",
                                         "acceptance": ["修复通过"], "assignee": "agent-1",
                                         "deps": [], "priority": 1}]
        t5 = _ro_task(core, title="只读测试：预检阻断降级")
        cur5 = _drive_review(core, mock, t5["id"])
        rv5 = cur5["attempts"][0]["review"]
        assert rv5["decision"] == "remediate_triggered" and rv5["auto_dispatched"] is False, rv5
        assert rv5["remediate_draft_reason"] == "preflight_blocked", rv5
        p5 = core.get_plan(rv5["remediate_plan_id"])
        assert p5["state"] == "proposed", p5["state"]
        assert not [t for t in core.list_tasks() if t.get("plan_id") == p5["id"]], "预检阻断不得自动建补救任务"
        state["plan_tasks_override"] = None
        return "预算熔断(round2>max1→budget_exhausted+manual_required); 幂等去重; paused/questions/preflight→降级 draft"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 6
def test_remediate_manual_http_and_failed_entries():
    """POST /api/tasks/{id}/remediate + GET/PUT /api/settings/remediate + failed 入口（timeout 触发 / 纯桥断连排除）。"""
    d, core, mock, state, srv = _setup_env()
    httpd = build_server(core, "127.0.0.1", 0)
    th = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    th.start()
    base = "http://127.0.0.1:%d" % httpd.server_address[1]

    def req(method, path, body=None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        r = urllib.request.Request(base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode("utf-8"))

    try:
        # ---- 设置接口与 board/health 暴露
        st, obj = req("GET", "/api/settings/remediate")
        assert st == 200 and obj == {"mode": "draft", "max_remediate_rounds": 2}, (st, obj)
        st, obj = req("PUT", "/api/settings/remediate", {"mode": "off", "max_remediate_rounds": 1})
        assert st == 200 and obj == {"mode": "off", "max_remediate_rounds": 1}, (st, obj)
        st, obj = req("GET", "/health")
        assert st == 200 and obj.get("remediate_settings") == {"mode": "off", "max_remediate_rounds": 1}, obj.get("remediate_settings")
        st, obj = req("GET", "/api/board")
        assert st == 200 and obj.get("remediate_settings") == {"mode": "off", "max_remediate_rounds": 1}, obj.get("remediate_settings")
        st, obj = req("PUT", "/api/settings/remediate", {"mode": "bogus"})
        assert st == 400, (st, obj)

        # ---- 人工触发：off 档下 manual=True 仍生成 draft 补救方案（不自动派发）
        t = core.create_task({"title": "人工触发补救目标", "assignee": "agent-3", "acceptance": ["回执通过"]})
        st, obj = req("POST", "/api/tasks/%s/remediate" % t["id"],
                      {"root_cause": "人工发现产品缺陷", "notes": "请生成修复方案"})
        assert st == 200 and obj.get("triggered") is True and obj.get("plan_id"), (st, obj)
        assert obj["mode"] == "draft" and obj["plan_state"] == "proposed", obj
        p = core.get_plan(obj["plan_id"])
        assert p["source"] == "auto_remediate" and p["source_task_id"] == t["id"] and p["remediate_round"] == 1, p
        assert "人工发现产品缺陷" in p["root_cause"], p["root_cause"]
        cur = core.get_task(t["id"])
        assert cur["status"] == "rejected", cur["status"]
        assert cur["attempts"][-1]["review"]["decision"] == "remediate_triggered", cur["attempts"][-1]["review"]
        # 幂等：再次 POST 同任务 → deduped 不重复建方案
        st, obj2 = req("POST", "/api/tasks/%s/remediate" % t["id"], {})
        assert st == 200 and obj2.get("deduped") is True and obj2.get("plan_id") == obj["plan_id"], (st, obj2)
        assert len(_remediate_plans(core)) == 1, _remediate_plans(core)
        st, obj3 = req("POST", "/api/tasks/T-NOPE-000/remediate", {})
        assert st == 404, (st, obj3)
        # 运行中任务不可人工补救（409）
        t_run = core.create_task({"title": "运行中任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()
        assert core.get_task(t_run["id"])["status"] == "running"
        st, obj4 = req("POST", "/api/tasks/%s/remediate" % t_run["id"], {})
        assert st == 409, (st, obj4)
        core.patch_task(t_run["id"], {"action": "cancel"})

        # ---- failed 入口：timeout（非桥断连）→ 自动补救
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        core.dispatch_timeout_s = 0.05
        t_to = core.create_task({"title": "超时失败任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()  # dispatch
        assert core.get_task(t_to["id"])["status"] == "running"
        time.sleep(0.08)
        core.tick()  # poll → timeout → failed → auto remediate
        cur_to = core.get_task(t_to["id"])
        rv_to = cur_to["attempts"][0]["review"]
        assert cur_to["status"] == "failed" and "timeout" in str(cur_to.get("reason") or ""), cur_to
        assert rv_to["decision"] == "remediate_triggered" and rv_to["remediate_source"] == "task_failed", rv_to
        assert "timeout" in rv_to["root_cause"], rv_to["root_cause"]
        assert len([x for x in _remediate_plans(core) if x["source_task_id"] == t_to["id"]]) == 1
        core.dispatch_timeout_s = 900

        # ---- failed 入口：send_failed（纯桥断连）→ 不触发补救
        mock.send_should_fail = "bridge socket disconnected"
        t_sf = core.create_task({"title": "桥断连失败任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()
        mock.send_should_fail = None
        cur_sf = core.get_task(t_sf["id"])
        assert cur_sf["status"] == "failed" and str(cur_sf["reason"]).startswith("send_failed"), cur_sf
        assert not [x for x in _remediate_plans(core) if x["source_task_id"] == t_sf["id"]], "纯桥断连不得触发补救"

        # ---- failed 入口：poll error 非连接类 detail（执行器报错）→ 触发补救
        t_pe = core.create_task({"title": "执行器报错任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()
        att_pe = core.get_task(t_pe["id"])["attempts"][-1]
        mock.replies[att_pe["dispatch_id"]] = {"state": "error", "detail": "agent crashed: AssertionError"}
        core.tick()
        cur_pe = core.get_task(t_pe["id"])
        assert cur_pe["status"] == "failed", cur_pe["status"]
        assert cur_pe["attempts"][0]["review"]["decision"] == "remediate_triggered", cur_pe["attempts"][0]["review"]

        # ---- failed 入口：poll error 连接类 detail（纯桥断连）→ 不触发
        t_ce = core.create_task({"title": "桥连接重置任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()
        att_ce = core.get_task(t_ce["id"])["attempts"][-1]
        mock.replies[att_ce["dispatch_id"]] = {"state": "error", "detail": "connection reset by peer"}
        core.tick()
        cur_ce = core.get_task(t_ce["id"])
        assert cur_ce["status"] == "failed", cur_ce["status"]
        assert not [x for x in _remediate_plans(core) if x["source_task_id"] == t_ce["id"]], "桥连接类失败不得触发补救"

        # ---- 补救方案全部验收通过后自动放行原失败任务并解锁下游依赖
        t_src = core.create_task({"title": "会被补救替代的原任务", "assignee": "agent-3", "acceptance": ["ok"]})
        t_down = core.create_task({"title": "下游依赖任务", "assignee": "agent-3", "deps": [t_src["id"]], "acceptance": ["ok"]})
        assert core.get_task(t_down["id"])["status"] == "blocked"
        core.tick()
        att_src = core.get_task(t_src["id"])["attempts"][-1]
        mock.replies[att_src["dispatch_id"]] = {"state": "error", "detail": "agent crashed: RuntimeError"}
        core.tick()
        assert core.get_task(t_src["id"])["status"] == "failed"
        rplans = [x for x in _remediate_plans(core) if x["source_task_id"] == t_src["id"]]
        assert len(rplans) == 1, rplans
        rpid = rplans[0]["id"]
        c_res = core.confirm_plan(rpid, {})
        rem_tids = [x["id"] for x in (c_res.get("tasks") or [])]
        assert rem_tids, c_res
        # 执行补救任务并验收通过
        core.set_review_mode({"mode": "rule", "max_auto_retries": 0})
        for rtid in rem_tids:
            core.tick()
            ratt = core.get_task(rtid)["attempts"][-1]
            mock.set_reply(ratt["dispatch_id"], "验收回执完成 PASS 修复通过")
            core.tick()
            if core.get_task(rtid)["status"] == "needs_review":
                core.review_task(rtid, {"decision": "accept", "notes": "remediate ok"})
            assert core.get_task(rtid)["status"] == "done", core.get_task(rtid)
        src_after = core.get_task(t_src["id"])
        down_after = core.get_task(t_down["id"])
        assert src_after["status"] == "skipped" and "resolved_by_remediate:" in (src_after.get("reason") or ""), src_after
        assert down_after["status"] in ("queued", "running", "done"), down_after
        assert "remediate.source_unblocked" in _ev_kinds(core)
        # 取消已解锁的 t_down 以释放 agent-3 泳道给后续保活测试
        if down_after["status"] in ("queued", "running"):
            core.patch_task(t_down["id"], {"action": "cancel"})

        # ---- 活跃保活：generating=True 超过 idle_timeout 不误杀，静默卡死则超时
        core.dispatch_timeout_s = 3600.0
        core.dispatch_idle_timeout_s = 0.05
        t_alive = core.create_task({"title": "长耗时活跃任务", "assignee": "agent-3", "acceptance": ["ok"]})
        core.tick()
        att_al = core.get_task(t_alive["id"])["attempts"][-1]
        mock.replies[att_al["dispatch_id"]] = {"state": "running", "generating": True, "detail": "generating"}
        time.sleep(0.08)
        core.tick()
        assert core.get_task(t_alive["id"])["status"] == "running", "活跃生成中不得被 idle 超时误杀"
        mock.replies[att_al["dispatch_id"]] = {"state": "running", "generating": False, "detail": "silent"}
        core.tick()
        time.sleep(0.08)
        core.tick()
        assert core.get_task(t_alive["id"])["status"] == "failed", "长时间无进展应触发超时"
        return "GET/PUT remediate+board/health 暴露; 人工 POST 触发+幂等+404/409; timeout 触发; send_failed/连接类排除; 执行器报错触发; 补救完自动放行下游; 活跃保活防误杀"
    finally:
        try:
            httpd.shutdown()
            httpd.server_close()
        except Exception:
            pass
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 7
def test_remediate_busy_backoff_and_cap():
    """护栏 3：指挥官遇忙 5s 退避重入队（最多 60 次），恢复后成功；连续繁忙 61 次转人工。"""
    d, core, mock, state, srv = _setup_env(plan_busy_left=2)
    try:
        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
        core.set_remediate_settings({"mode": "draft", "max_remediate_rounds": 2})
        t = _ro_task(core, title="只读测试：繁忙退避")
        cur = _drive_review(core, mock, t["id"])
        assert cur["status"] == "needs_review", cur["status"]
        assert cur["attempts"][0]["review"]["decision"] == "remediate_pending", cur["attempts"][0]["review"]
        assert state["plan_calls"] == 1 and len(core._remediate_queue) == 1, (state["plan_calls"], core._remediate_queue)
        assert core._remediate_queue[0]["ready_at"] > time.monotonic(), "退避应延迟 5s 后再重入队"
        assert "remediate.busy_backoff" in _ev_kinds(core)
        assert not _remediate_plans(core), "繁忙等待期间不得生成半成品方案"
        # 快进退避计时：连续 2 次繁忙后第 3 次成功
        for _ in range(3):
            for it in core._remediate_queue:
                it["ready_at"] = 0.0
            core.tick()
        cur2 = core.get_task(t["id"])
        rv = cur2["attempts"][0]["review"]
        assert cur2["status"] == "rejected" and rv["decision"] == "remediate_triggered", rv
        assert state["plan_calls"] == 3, state["plan_calls"]
        assert not core._remediate_queue and not core._remediate_busy, (core._remediate_queue, core._remediate_busy)

        # 连续繁忙 61 次 → 退避耗尽转人工
        state["busy_left"] = 61
        state["plan_calls"] = 0
        t2 = _ro_task(core, title="只读测试：繁忙上限")
        cur3 = _drive_review(core, mock, t2["id"])
        assert cur3["attempts"][0]["review"]["decision"] == "remediate_pending", cur3["attempts"][0]["review"]
        for _ in range(70):
            if not core._remediate_queue:
                break
            for it in core._remediate_queue:
                it["ready_at"] = 0.0
            core.tick()
        cur4 = core.get_task(t2["id"])
        rv4 = cur4["attempts"][0]["review"]
        assert rv4["decision"] == "max_auto_retries" and rv4.get("manual_required") is True, rv4
        assert state["plan_calls"] == 61, state["plan_calls"]
        assert not core._remediate_queue, core._remediate_queue
        assert "remediate.failed" in _ev_kinds(core)
        assert not [x for x in _remediate_plans(core) if x["source_task_id"] == t2["id"]]
        return "繁忙 5s 退避 2 次后第 3 次成功；连续繁忙 61 次→退避耗尽转人工 manual_required"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()


# --------------------------------------------------------------------------- 8
def test_remediate_nested_cascade_unblock():
    """多级嵌套补救链（root -> rem1 -> rem2）收口后，rem2 验收自动递归放行 rem1 与 root 并解锁下游任务。"""
    d, core, mock, state, srv = _setup_env()
    try:
        core.set_review_mode({"mode": "coordinator", "max_auto_retries": 2})
        core.set_remediate_settings({"mode": "auto", "max_remediate_rounds": 3})
        t_root = _ro_task(core, title="只读终审：嵌套根任务")
        t_down = core.create_task({
            "title": "依赖根任务的收尾任务", "assignee": "agent-3",
            "acceptance": ["收尾通过"], "deps": [t_root["id"]],
        })
        assert t_down["status"] == "blocked", t_down["status"]
        # 第 1 轮补救：t_root 失败触发 rem1
        state["review"] = [{"decision": "reject", "reject_kind": "remediate_fix", "remediate_needed": True,
                            "root_cause": "一轮缺陷", "notes": "触发 rem1"}]
        cur_root = _drive_review(core, mock, t_root["id"])
        p1_id = cur_root["attempts"][0]["review"]["remediate_plan_id"]
        rem1_tasks = [t for t in core.list_tasks() if t.get("plan_id") == p1_id]
        assert len(rem1_tasks) == 1, rem1_tasks
        t_rem1 = rem1_tasks[0]
        # 第 2 轮嵌套补救：t_rem1 失败触发 rem2
        state["review"] = [{"decision": "reject", "reject_kind": "remediate_fix", "remediate_needed": True,
                            "root_cause": "二轮缺陷", "notes": "触发 rem2"}]
        cur_rem1 = _drive_review(core, mock, t_rem1["id"])
        p2_id = cur_rem1["attempts"][0]["review"]["remediate_plan_id"]
        rem2_tasks = [t for t in core.list_tasks() if t.get("plan_id") == p2_id]
        assert len(rem2_tasks) == 1, rem2_tasks
        t_rem2 = rem2_tasks[0]
        # rem2 验收通过 → 应级联跳过 t_rem1 和 t_root，并解锁 t_down
        state["review"] = [{"decision": "accept", "notes": "二轮补救通过"}]
        cur_rem2 = _drive_review(core, mock, t_rem2["id"])
        assert cur_rem2["status"] == "done", cur_rem2["status"]
        rem1_after = core.get_task(t_rem1["id"])
        root_after = core.get_task(t_root["id"])
        down_after = core.get_task(t_down["id"])
        assert rem1_after["status"] == "skipped" and str(rem1_after.get("reason") or "").startswith("resolved_by_remediate:"), rem1_after
        assert root_after["status"] == "skipped" and str(root_after.get("reason") or "").startswith("resolved_by_remediate:"), root_after
        assert down_after["status"] in ("queued", "running"), down_after
        return "2级嵌套补救链(root->rem1->rem2)收口自动递归跳过rem1与root并解锁下游"
    finally:
        core.close()
        srv.shutdown()
        srv.server_close()
