# -*- coding: utf-8 -*-
from __future__ import annotations

import datetime as _dt
import glob
import hashlib
import json
import os
import queue
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from workbench.adapters import (
    AgentAdapter,
    DSHAdapter,
    GenericCdpAdapter,
    GenericCliAdapter,
    GenericMcpAdapter,
    NiziAdapter,
    UnimplementedAdapter,
    now_iso,
    parse_receipt,
)
from workbench.config import (
    AGENTS,
    AGENT_ID_RE,
    AGENT_MODES,
    BUILTIN_AGENT_IDS,
    CAPABILITY_RE,
    CAPABILITY_TAG_RE,
    CONTRACT_ASSERT_TYPES,
    CONTRACT_DEFAULT_HTTP_TIMEOUT_S,
    CONTRACT_DEFAULT_SKILL_PROMPT,
    CONTRACT_HTTP_HOSTS,
    CONTRACT_ID_RE,
    CONTRACT_MAX_ASSERTIONS,
    CONTRACT_MAX_HTTP_BODY_BYTES,
    CONTRACT_MAX_HTTP_TIMEOUT_S,
    CONTRACT_NODE_CHECK_TIMEOUT_S,
    CONTRACT_PY_COMPILE_TIMEOUT_S,
    DEFAULT_COORDINATORS,
    DEFAULT_DATA_DIR,
    DEFAULT_MAX_AUTO_RETRIES,
    DEFAULT_PROJECT_ID,
    DEFAULT_PROJECT_ROOT,
    DEFAULT_REVIEW_MODE,
    EVENT_FIELDS,
    HANDOFF_HEAD_CHARS,
    HANDOFF_LEGACY_SUMMARY_CHARS,
    HANDOFF_TAIL_CHARS,
    LEGACY_AGENT_ID_MAP,
    MAX_AUTO_RETRIES_CAP,
    MAX_PLAN_TASKS,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    PINNED_TOKEN_RE,
    PROJECT_ID_RE,
    REPO_ROOT,
    REVIEW_MODES,
    REVIEW_SYSTEM_PROMPT,
    SHA256_RE as _SHA256_RE,
    STATUSES,
    TERMINAL,
    resolve_node_exe,
)
from workbench.coordinators import (
    CoordinatorError,
    DEFAULT_CONSTRAINTS as COORDINATOR_CONSTRAINTS,
    PROTOCOL as COORDINATOR_PROTOCOL,
    extract_json_object,
    make_coordinator,
)
from workbench.memory import wiki as wb_memory
from workbench.migrations import migrate_agents_json, migrate_tasks_db, resolve_legacy_agent_id
from workbench.models import (
    WorkbenchError,
    _dep_satisfied,
    _dumps,
    contract_assertion_expect,
    contract_assertion_summary,
    contract_assertion_target,
    default_contract_templates,
    is_absolute_lock_path,
    lock_paths_conflict,
    mask_agent_config,
    normalize_acceptance,
    normalize_assertion_list,
    normalize_capabilities,
    normalize_contract_assertion,
    normalize_contract_template,
    normalize_lock_path,
    normalize_locks,
    resolve_lock_path_for_root,
)

_CONTRACT_WB_DIR = str(REPO_ROOT)


class SchedulerMixin:
    def recover(self) -> list:
        """服务启动时的崩溃恢复：对残留 dispatching/running 任务只 poll() 一次，无法确认 → failed(service_restarted)。绝不自动重发。"""
        with self.lock:
            rows = [dict(r) for r in self.conn.execute(
                "SELECT * FROM tasks WHERE status IN ('dispatching','running') ORDER BY id"
            ).fetchall()]
        outcomes = []
        for row in rows:
            tid = row["id"]
            attempt_no = int(row["current_attempt"] or 0)
            att = None
            with self.lock:
                att = self._attempt_row(tid, attempt_no) if attempt_no > 0 else None
                if att is None:
                    last = self.conn.execute(
                        "SELECT * FROM attempts WHERE task_id=? ORDER BY attempt_no DESC LIMIT 1", (tid,)
                    ).fetchone()
                    att = dict(last) if last else None
                    if att:
                        attempt_no = att["attempt_no"]
            adapter = self.adapters.get(row["assignee"])
            poll_result = None
            polled = False
            still_busy = False
            if adapter is not None and att is not None and att.get("dispatch_id"):
                try:
                    poll_result = adapter.poll(att["dispatch_id"], att.get("cursor_before") or "", att.get("anchor") or "")
                    polled = True
                except Exception as e:
                    poll_result = {"state": "error", "detail": str(e)}
                if row["status"] == "running" and polled and isinstance(poll_result, dict) and poll_result.get("state") == "running":
                    try:
                        still_busy = bool(adapter.probe_busy())
                    except Exception:
                        still_busy = False
            with self.lock:
                t = self._task_row(tid)
                if not t or t["status"] not in ("dispatching", "running"):
                    continue
                now = now_iso()
                if polled and isinstance(poll_result, dict) and poll_result.get("state") == "done":
                    self._apply_poll_locked(t, attempt_no, poll_result, recovery=True)
                    outcomes.append({"task_id": tid, "outcome": "needs_review", "poll_state": "done"})
                elif t["status"] == "running" and still_busy:
                    # 执行者仍在生成本轮任务（例如任务自身热重载了 8096），保持 running 继续轮询，绝不误判失败、绝不重发
                    self.emit(
                        "recovery.reconciled", task_id=tid, attempt_no=attempt_no, actor="system",
                        payload={"from_status": t["status"], "outcome": "resumed_running",
                                 "poll_state": "running", "busy": True, "polled": True, "resent": False},
                    )
                    outcomes.append({"task_id": tid, "outcome": "resumed_running", "poll_state": "running"})
                else:
                    if att is not None:
                        self.conn.execute(
                            "UPDATE attempts SET state='failed', updated_at=? WHERE task_id=? AND attempt_no=?",
                            (now, tid, attempt_no),
                        )
                    self.conn.execute(
                        "UPDATE tasks SET status='failed', reason='service_restarted', updated_at=? WHERE id=?",
                        (now, tid),
                    )
                    self.conn.commit()
                    self.emit(
                        "recovery.reconciled", task_id=tid, attempt_no=attempt_no, actor="system",
                        payload={"from_status": t["status"], "outcome": "failed",
                                 "reason": "service_restarted",
                                 "poll_state": (poll_result or {}).get("state") if isinstance(poll_result, dict) else None,
                                 "polled": polled, "resent": False},
                    )
                    outcomes.append({"task_id": tid, "outcome": "failed", "reason": "service_restarted"})
        return outcomes

    def _attempt_age_s(self, att: dict) -> float:
        sent = att.get("sent_at")
        if not sent:
            return 0.0
        try:
            dt = _dt.datetime.fromisoformat(str(sent))
            if dt.tzinfo is None:
                dt = dt.astimezone()
            return (_dt.datetime.now().astimezone() - dt).total_seconds()
        except Exception:
            return 0.0

    def _apply_poll_locked(self, t: dict, attempt_no: int, r: dict, recovery: bool = False):
        raw = r.get("raw_reply") or ""
        p = parse_receipt(raw) if raw else {"receipt_found": False, "summary": r.get("summary") or "",
                                            "evidence": r.get("evidence") or [], "receipt": None, "fallback": True}
        summary = r.get("summary") or p["summary"]
        evidence = r.get("evidence") if r.get("evidence") is not None else p["evidence"]
        receipt_found = r.get("receipt_found")
        if receipt_found is None:
            receipt_found = bool(p.get("receipt_found"))
        receipt = r.get("receipt") if r.get("receipt") is not None else p.get("receipt")
        now = now_iso()
        result = {
            "source": "bridge",
            "summary": summary,
            "raw_reply": raw,
            "evidence": evidence,
            "receipt": receipt,
            "receipt_found": bool(receipt_found),
            "received_at": now,
            "finished_at": r.get("finished_at"),
        }
        self.conn.execute(
            "UPDATE attempts SET state='needs_review', result=?, updated_at=? WHERE task_id=? AND attempt_no=?",
            (_dumps(result), now, t["id"], attempt_no),
        )
        self.conn.execute("UPDATE tasks SET status='needs_review', updated_at=? WHERE id=?", (now, t["id"]))
        self.conn.commit()
        att = self._attempt_row(t["id"], attempt_no) or {}
        if recovery:
            self.emit("recovery.reconciled", task_id=t["id"], attempt_no=attempt_no, actor="system",
                      payload={"from_status": t["status"], "outcome": "needs_review", "poll_state": "done",
                               "polled": True, "resent": False})
        self.emit("dispatch.reply", task_id=t["id"], attempt_no=attempt_no, actor="system",
                  payload={"dispatch_id": att.get("dispatch_id"), "source": "bridge",
                           "summary": (summary or "")[:500], "receipt_found": bool(receipt_found),
                           "evidence_count": len(evidence or [])})
        self._queue_auto_review(t["id"], attempt_no, "bridge")

    def _lane_busy(self, assignee: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM tasks WHERE assignee=? AND status IN ('dispatching','running') LIMIT 1", (assignee,)
        ).fetchone()
        return row is not None

    def _active_lock_holders(self) -> list:
        """当前占用写锁的任务（仅 dispatching/running），返回 [{task_id, path}]。"""
        rows = self.conn.execute(
            "SELECT id, locks_json FROM tasks WHERE status IN ('dispatching','running')"
        ).fetchall()
        holders = []
        for r in rows:
            try:
                locks = json.loads(r["locks_json"] or "[]")
            except Exception:
                locks = []
            for p in locks:
                path = normalize_lock_path(p)
                if path:
                    holders.append({"task_id": r["id"], "path": path})
        return holders

    @staticmethod
    def _lock_conflict_holders(locks: list, holders: list) -> list:
        """求 locks 与占用锁的冲突项；去重、保持顺序。"""
        out = []
        for lp in locks or []:
            path = normalize_lock_path(lp)
            if not path:
                continue
            for h in holders or []:
                if lock_paths_conflict(path, h["path"]):
                    pair = {"task_id": h["task_id"], "path": h["path"]}
                    if pair not in out:
                        out.append(pair)
        return out

    def _record_lock_waiting(self, task_id: str, holders: list, locks: list):
        """同一 holder 组合只记一次审计，避免每 tick 刷屏。"""
        sig = _dumps(holders)
        with self._lock_wait_lock:
            if self._lock_wait_sig.get(task_id) == sig:
                return
            self._lock_wait_sig[task_id] = sig
        self.emit("task.lock_waiting", task_id=task_id, actor="scheduler",
                  payload={"locks": locks, "holders": holders})

    def _clear_lock_waiting(self, task_id: str):
        with self._lock_wait_lock:
            self._lock_wait_sig.pop(task_id, None)

    def tick(self):
        """调度一拍：① 轮询 running 任务拿回执；② 对空闲泳道派发 queued 任务；③ 处理自动验收队列；④ 处理补救退避队列。"""
        with self._tick_lock:
            self._tick_poll()
            self._tick_dispatch()
            self._tick_review()
            self._tick_remediate()

    def _tick_poll(self):
        with self.lock:
            rows = [dict(r) for r in self.conn.execute("SELECT * FROM tasks WHERE status='running' ORDER BY id").fetchall()]
        for row in rows:
            tid = row["id"]
            attempt_no = int(row["current_attempt"] or 0)
            if attempt_no <= 0:
                continue
            with self.lock:
                att = self._attempt_row(tid, attempt_no)
            if not att:
                continue
            adapter = self.adapters.get(row["assignee"])
            if adapter is None:
                continue
            key = (tid, attempt_no)
            mono = time.monotonic()
            if mono - self._last_poll.get(key, 0.0) < self.poll_interval_s:
                continue
            self._last_poll[key] = mono
            try:
                r = adapter.poll(att["dispatch_id"], att.get("cursor_before") or "", att.get("anchor") or "")
            except Exception as e:
                r = {"state": "running", "error": str(e)}
            if not isinstance(r, dict):
                r = {"state": "running"}
            state = r.get("state")
            failed_remediate = None
            with self.lock:
                t = self._task_row(tid)
                if not t or t["status"] != "running" or int(t["current_attempt"] or 0) != attempt_no:
                    continue
                if state == "done":
                    self._apply_poll_locked(t, attempt_no, r)
                    self._last_poll.pop(key, None)
                    self._last_progress.pop(key, None)
                elif state == "error":
                    now = now_iso()
                    detail = r.get("detail") or r.get("error") or "unknown"
                    self.conn.execute("UPDATE attempts SET state='failed', updated_at=? WHERE task_id=? AND attempt_no=?",
                                      (now, tid, attempt_no))
                    self.conn.execute("UPDATE tasks SET status='failed', reason=?, updated_at=? WHERE id=?",
                                      ("bridge_error: %s" % detail, now, tid))
                    self.conn.commit()
                    self.emit("dispatch.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                              payload={"dispatch_id": att.get("dispatch_id"), "reason": "bridge_error", "detail": detail})
                    self.emit("task.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                              payload={"reason": "bridge_error"})
                    self._last_poll.pop(key, None)
                    self._last_progress.pop(key, None)
                    # T-20261226-001：任务进入 failed（非取消/非纯桥断连）→ 自动补救入口（锁外执行）
                    failed_remediate = (tid, attempt_no, "bridge_error", detail)
                else:
                    # 活跃保活：执行者正在生成或回复/细节持续变化时刷新活跃时间，仅超过硬上限或长时间无进展才判超时
                    raw_len = len(str(r.get("raw_reply") or ""))
                    det_str = str(r.get("detail") or "")[:120]
                    is_active = bool(
                        r.get("generating") or r.get("busy")
                        or ("generating" in det_str.lower())
                        or ("streaming" in det_str.lower())
                    )
                    sig = (raw_len, det_str)
                    prev_sig, last_prog_mono = self._last_progress.get(key, (None, mono))
                    if prev_sig is None or sig != prev_sig or is_active:
                        self._last_progress[key] = (sig, mono)
                        last_prog_mono = mono
                    age_s = self._attempt_age_s(att)
                    idle_s = mono - last_prog_mono
                    idle_cap = float(getattr(self, "dispatch_idle_timeout_s", 900.0) or 900.0)
                    timed_out = (age_s > self.dispatch_timeout_s) or (
                        (not is_active) and (self.dispatch_timeout_s > idle_cap) and (idle_s > idle_cap)
                    )
                    if timed_out:
                        now = now_iso()
                        self.conn.execute("UPDATE attempts SET state='failed', updated_at=? WHERE task_id=? AND attempt_no=?",
                                          (now, tid, attempt_no))
                        self.conn.execute("UPDATE tasks SET status='failed', reason='timeout', updated_at=? WHERE id=?",
                                          (now, tid))
                        self.conn.commit()
                        self.emit("dispatch.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                                  payload={"dispatch_id": att.get("dispatch_id"), "reason": "timeout",
                                           "age_s": round(age_s, 1), "idle_s": round(idle_s, 1)})
                        self.emit("task.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                                  payload={"reason": "timeout"})
                        self._last_poll.pop(key, None)
                        self._last_progress.pop(key, None)
                        failed_remediate = (tid, attempt_no, "timeout", "")
            if failed_remediate:
                try:
                    self._auto_remediate_failed_task(*failed_remediate)
                except Exception:
                    traceback.print_exc()

    def _build_upstream_context(self, deps) -> list:
        """T-20261222-009 / T-20261223-001（v4 P0）：结构化接力信封。

        读取各已完成上游依赖的最新 done/accepted 轮次回执，返回：
          [{task_id, title, assignee,
            head_summary(前 220 字), tail_summary(尾 220 字；总长<=440 时不重复、留空),
            pinned_tokens(匹配 [A-Z][A-Z0-9_-]{4,} 的暗号/标识，去重，永不截断),
            evidence[], summary(旧版兼容字段，<=400 字)}]
        """
        out = []
        seen = set()
        for dep in deps or []:
            if isinstance(dep, dict):
                did = str(dep.get("id") or dep.get("task_id") or "")
            else:
                did = str(dep or "")
            if not did or did in seen:
                continue
            seen.add(did)
            row = self._task_row(did)
            if not row or row["status"] not in ("done", "accepted"):
                continue
            atts = self.conn.execute(
                "SELECT * FROM attempts WHERE task_id=? AND state IN ('accepted','done') "
                "ORDER BY attempt_no DESC",
                (did,),
            ).fetchall()
            result = None
            for a in atts:
                raw = a["result"]
                if not raw:
                    continue
                try:
                    res = json.loads(raw)
                except Exception:
                    continue
                if isinstance(res, dict) and (res.get("summary") or res.get("evidence")):
                    result = res
                    break
            if not result:
                continue
            full = re.sub(r"\s+", " ", str(result.get("summary") or "").strip())
            head = full[:HANDOFF_HEAD_CHARS]
            if len(full) <= HANDOFF_HEAD_CHARS + HANDOFF_TAIL_CHARS:
                tail = ""
            else:
                tail = full[-HANDOFF_TAIL_CHARS:]
            pinned = []
            for tok in PINNED_TOKEN_RE.findall(full):
                if tok not in pinned:
                    pinned.append(tok)
            summary = full
            if len(summary) > HANDOFF_LEGACY_SUMMARY_CHARS:
                summary = summary[:HANDOFF_LEGACY_SUMMARY_CHARS - 1].rstrip() + "…"
            ev = result.get("evidence") or []
            if isinstance(ev, str):
                ev = [ev]
            evidence = []
            if isinstance(ev, list):
                for x in ev:
                    if isinstance(x, dict):
                        x = x.get("path") or x.get("url") or x.get("name") or json.dumps(x, ensure_ascii=False)
                    s = str(x or "").strip()
                    if s and s not in evidence:
                        evidence.append(s)
            out.append({
                "task_id": did,
                "title": row["title"],
                "assignee": row["assignee"],
                "summary": summary,
                "head_summary": head,
                "tail_summary": tail,
                "pinned_tokens": pinned,
                "truncated": bool(tail),
                "evidence": evidence,
            })
        return out

    def _tick_dispatch(self):
        # T-20261222-009：全局暂停门控 + 全局并发上限门控
        sched = self.get_scheduler_state()
        if sched["paused"]:
            return
        max_conc = int(sched.get("max_concurrent_running") or 0)
        with self.lock:
            if max_conc > 0:
                active_cnt = self.conn.execute(
                    "SELECT COUNT(*) FROM tasks WHERE status IN ('dispatching', 'running')"
                ).fetchone()[0]
                if active_cnt >= max_conc:
                    return
            queued = [dict(r) for r in self.conn.execute(
                "SELECT * FROM tasks WHERE status='queued' ORDER BY priority DESC, created_at ASC, id ASC"
            ).fetchall()]
        for row in queued:
            if max_conc > 0:
                with self.lock:
                    active_cnt = self.conn.execute(
                        "SELECT COUNT(*) FROM tasks WHERE status IN ('dispatching', 'running')"
                    ).fetchone()[0]
                if active_cnt >= max_conc:
                    break
            requested = row["assignee"]
            if not requested:
                continue
            # 项目级暂停门控：仅跳过已暂停项目的 queued 任务，不影响其他项目
            proj_id = row.get("project_id") or DEFAULT_PROJECT_ID
            proj_def = self._project_defs.get(proj_id)
            if proj_def and proj_def.get("paused"):
                continue
            # T-20261223-004：派发前门禁（requires）——任一断言失败则拦截派发并写去重审计事件
            req_assertions, _ens = self._resolve_contracts(self._task_contracts_spec(row))
            if req_assertions:
                req_res = self._run_contract_assertions(req_assertions, phase="requires")
                if not req_res["ok"]:
                    self._record_contract_blocked(row["id"], req_res["failed_reasons"], req_res["checks"])
                    continue
            self._clear_contract_blocked(row["id"])
            is_pool = requested.startswith("@")
            if is_pool:
                pool_cap = requested[1:].lower()
                cand_ids = self._capability_candidates(pool_cap)
                if not cand_ids:
                    continue
            else:
                if requested not in self.adapters:
                    continue
                cand_ids = [requested]
            try:
                locks = json.loads(row["locks_json"] or "[]")
            except Exception:
                locks = []
            with self.lock:
                holders = self._active_lock_holders()
                conflicts = self._lock_conflict_holders(locks, holders)
            if conflicts:
                self._record_lock_waiting(row["id"], conflicts, locks)
                continue
            self._clear_lock_waiting(row["id"])

            # 能力池动态路由（T-20261223-001）：在线 > 空闲 > 无路径锁冲突（上面已统一判定）> 低 RTT
            hmap = {}
            if is_pool:
                def _rank(aid):
                    h = self._agent_health(aid, fresh=True)
                    hmap[aid] = h
                    online = bool(h.get("ok"))
                    with self.lock:
                        lane_busy = self._lane_busy(aid)
                    rtt = h.get("latency_ms")
                    try:
                        rtt = int(rtt or 0)
                    except Exception:
                        rtt = 0
                    idx = self._agent_order.index(aid) if aid in self._agent_order else 999
                    return (0 if online else 1, 1 if lane_busy else 0, rtt, idx)
                cand_ids = sorted(cand_ids, key=_rank)

            assignee = None
            adapter = None
            cursor_before = None
            for aid in cand_ids:
                ad = self.adapters.get(aid)
                if ad is None:
                    continue
                with self.lock:
                    if self._lane_busy(aid):
                        continue
                if is_pool:
                    h = hmap.get(aid) or {"ok": False}
                else:
                    try:
                        h = ad.health()
                    except Exception:
                        h = {"ok": False}
                if not isinstance(h, dict) or not h.get("ok"):
                    continue
                try:
                    if ad.probe_busy():
                        continue
                except Exception:
                    continue
                try:
                    cb = ad.cursor()
                except Exception:
                    continue
                assignee, adapter, cursor_before = aid, ad, cb
                break
            if assignee is None:
                continue
            # 事务式落库 dispatching（先写 dispatch_id / cursor_before / anchor 再发桥）
            with self.lock:
                t = self._task_row(row["id"])
                if not t or t["status"] != "queued" or t["assignee"] != requested:
                    continue
                if self._lane_busy(assignee):
                    continue
                attempt_no = int(t["current_attempt"] or 0)
                if attempt_no <= 0:
                    attempt_no = 1
                if self._attempt_row(t["id"], attempt_no):
                    # 该轮次已有 attempt 记录（异常残留）→ 不重复派发
                    continue
                dispatch_id = "wb-%s-a%d-%s" % (t["id"], attempt_no, uuid.uuid4().hex[:8])
                anchor = "⟨wb:%s⟩" % uuid.uuid4().hex[:8]
                now = now_iso()
                if is_pool and assignee != requested:
                    # 落盘实际执行者（能力池任务从此绑定到被选中的 Agent）
                    self.conn.execute("UPDATE tasks SET assignee=?, updated_at=? WHERE id=?",
                                      (assignee, now, t["id"]))
                self.conn.execute(
                    "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (t["id"], attempt_no, dispatch_id, str(cursor_before), anchor, now, "dispatching", now),
                )
                self.conn.execute(
                    "UPDATE tasks SET status='dispatching', current_attempt=?, updated_at=? WHERE id=?",
                    (attempt_no, now, t["id"]),
                )
                self.conn.commit()
                self._clear_lock_waiting(t["id"])
                task_payload = self._task_to_dict(self._task_row(t["id"]), with_attempts=False)
                task_payload["attempt_no"] = attempt_no
                task_payload["dispatch_id"] = dispatch_id
                task_payload["anchor"] = anchor
                if proj_def:
                    task_payload["project_id"] = proj_id
                    task_payload["project_name"] = proj_def.get("name") or proj_id
                    task_payload["project_cwd"] = proj_def.get("root_dir") or ""
                    task_payload["project_env"] = dict(proj_def.get("env") or {})
                    try:
                        mem_snip = wb_memory.build_dispatch_index_snippet(proj_def.get("root_dir") or "", max_chars=600)
                        if mem_snip:
                            task_payload["project_memory"] = mem_snip
                    except Exception:
                        pass
                if is_pool:
                    task_payload["requested_assignee"] = requested
                task_payload["upstream_context"] = self._build_upstream_context(
                    json.loads(t["deps"] or "[]"))
                # T-20261223-009：挂载有效契约 → 注入 Spec-First 规程；存在未闭合失败项 → 注入 Open Goals
                contract_discipline = self._build_contract_discipline(task_payload)
                if contract_discipline:
                    task_payload["contract_discipline"] = contract_discipline
                open_goals = self._latest_contract_goals(t["id"])
                if open_goals:
                    task_payload["open_contract_goals"] = open_goals
                if is_pool:
                    self.emit("task.routed", task_id=t["id"], attempt_no=attempt_no, actor="scheduler",
                              payload={"capability": requested, "requested_assignee": requested,
                                       "resolved_assignee": assignee})
                self.emit("dispatch.dispatching", task_id=t["id"], attempt_no=attempt_no, actor="scheduler",
                          payload={"dispatch_id": dispatch_id, "anchor": anchor, "cursor_before": str(cursor_before),
                                   "assignee": assignee,
                                   "requested_assignee": requested if is_pool else None})
            # 发桥（不持锁）
            sent_at = now_iso()
            try:
                res = adapter.send(task_payload, anchor)
            except Exception as e:
                res = {"ok": False, "error": str(e)}
            if not isinstance(res, dict):
                res = {"ok": False, "error": "bad send result"}
            ok = bool(res.get("ok"))
            send_failed_info = None
            with self.lock:
                t2 = self._task_row(t["id"])
                if not t2 or t2["status"] != "dispatching" or int(t2["current_attempt"] or 0) != attempt_no:
                    if t2:
                        self.emit("dispatch.sent", task_id=t2["id"], attempt_no=attempt_no, actor="scheduler",
                                  payload={"dispatch_id": dispatch_id, "ok": ok,
                                           "note": "task status changed to %s during send" % t2["status"]})
                    continue
                now2 = now_iso()
                if ok:
                    self.conn.execute(
                        "UPDATE attempts SET state='running', sent_at=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                        (res.get("sent_at") or sent_at, now2, t2["id"], attempt_no),
                    )
                    self.conn.execute("UPDATE tasks SET status='running', updated_at=? WHERE id=?", (now2, t2["id"]))
                    self.conn.commit()
                    self.emit("dispatch.sent", task_id=t2["id"], attempt_no=attempt_no, actor="scheduler",
                              payload={"dispatch_id": dispatch_id, "anchor": anchor,
                                       "cursor_before": str(cursor_before),
                                       "message_id": res.get("message_id"), "duplicate": res.get("duplicate")})
                else:
                    err = res.get("error") or "send_failed"
                    self.conn.execute("UPDATE attempts SET state='failed', updated_at=? WHERE task_id=? AND attempt_no=?",
                                      (now2, t2["id"], attempt_no))
                    self.conn.execute("UPDATE tasks SET status='failed', reason=?, updated_at=? WHERE id=?",
                                      ("send_failed: %s" % err, now2, t2["id"]))
                    self.conn.commit()
                    self.emit("dispatch.failed", task_id=t2["id"], attempt_no=attempt_no, actor="scheduler",
                              payload={"dispatch_id": dispatch_id, "reason": "send_failed", "detail": err})
                    self.emit("task.failed", task_id=t2["id"], attempt_no=attempt_no, actor="scheduler",
                              payload={"reason": "send_failed", "detail": err})
                    send_failed_info = (t2["id"], attempt_no, "send_failed", str(err))
            if send_failed_info:
                try:
                    self._auto_remediate_failed_task(*send_failed_info)
                except Exception:
                    traceback.print_exc()

    # ------------------------------------------------------------------ health / board
    def _agent_health(self, aid: str, fresh: bool = False) -> dict:
        adapter = self.adapters.get(aid)
        if adapter is None:
            return {"ok": False, "latency_ms": 0, "detail": "no adapter"}
        now = time.monotonic()
        if not fresh:
            cached = self._agent_health_cache.get(aid)
            if cached and cached[1] is adapter:
                if cached[0] > now:
                    return cached[2]
                if now - cached[0] < 30.0:
                    self._submit_bg_probe("ah:" + aid, lambda a=aid: self._agent_health(a, fresh=True))
                    return cached[2]
        try:
            h = adapter.health()
            res = h if isinstance(h, dict) else {"ok": False, "latency_ms": 0, "detail": "bad health result"}
        except Exception as e:
            res = {"ok": False, "latency_ms": 0, "detail": "health error: %s" % e}
        self._agent_health_cache[aid] = (time.monotonic() + 4.0, adapter, res)
        return res

    def _agent_busy(self, aid: str, fresh: bool = False):
        adapter = self.adapters.get(aid)
        if adapter is None:
            return None
        now = time.monotonic()
        if not fresh:
            cached = self._agent_busy_cache.get(aid)
            if cached and cached[1] is adapter:
                if cached[0] > now:
                    return cached[2]
                if now - cached[0] < 30.0:
                    self._submit_bg_probe("ab:" + aid, lambda a=aid: self._agent_busy(a, fresh=True))
                    return cached[2]
        try:
            b = bool(adapter.probe_busy())
        except Exception:
            b = None
        self._agent_busy_cache[aid] = (time.monotonic() + 3.0, adapter, b)
        return b

    def health(self, include_probe: bool = False, fresh: bool = False) -> dict:
        aids = list(self._agent_order)
        h_futs = {aid: self._probe_pool.submit(self._agent_health, aid, fresh) for aid in aids}
        h_map = {aid: f.result() for aid, f in h_futs.items()}
        b_map = {}
        if include_probe:
            b_futs = {aid: self._probe_pool.submit(self._agent_busy, aid, fresh) for aid in aids if h_map[aid].get("ok")}
            b_map = {aid: f.result() for aid, f in b_futs.items()}
        bridges = {}
        for aid in aids:
            d = self._agent_defs.get(aid) or {}
            h = h_map[aid]
            entry = {"id": aid, "name": d.get("name") or aid,
                     "channel": getattr(self.adapters.get(aid), "channel", ""),
                     "mode": d.get("mode") or "builtin",
                     "builtin": bool(d.get("builtin")),
                     "capabilities": list(d.get("capabilities") or []), **h}
            if include_probe and h.get("ok"):
                entry["busy"] = b_map.get(aid)
            bridges[aid] = entry
        with self.lock:
            try:
                wal = self.conn.execute("PRAGMA journal_mode").fetchone()[0]
            except Exception:
                wal = "unknown"
            rows = self.conn.execute("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status").fetchall()
            counts = {r["status"]: r["n"] for r in rows}
        return {
            "ok": True,
            "service": "woek-workbench",
            "version": "0.3.5-v4-p0",
            "pid": os.getpid(),
            "uptime_s": round(time.time() - self.started_at, 1),
            "time": now_iso(),
            "data_dir": str(self.data_dir),
            "db": {"path": str(self.db_path), "journal_mode": wal},
            "bridges": bridges,
            "coordinator": self.coordinator_status(),
            "review_mode": self.get_review_mode(),
            "remediate_settings": self.get_remediate_settings(),
            "scheduler_paused": self.get_scheduler_state()["paused"],
            "max_concurrent_running": self.get_scheduler_state()["max_concurrent_running"],
            "counts": counts,
        }

    def board(self, fresh: bool = False, project_id: str | None = None) -> dict:
        pid = self._resolve_project_id(project_id, allow_all=True) if project_id else "all"
        with self.lock:
            if pid != "all":
                task_rows = [dict(r) for r in self.conn.execute(
                    "SELECT * FROM tasks WHERE project_id=? ORDER BY created_at ASC, id ASC", (pid,)).fetchall()]
            else:
                task_rows = [dict(r) for r in self.conn.execute("SELECT * FROM tasks ORDER BY created_at ASC, id ASC").fetchall()]
            att_map = self._load_attempts_map([r["id"] for r in task_rows])
            tasks = [self._task_to_dict(r, preloaded_attempts=att_map.get(r["id"], [])) for r in task_rows]
            plans = self.list_plans(project_id=pid)
            summaries = self.list_summaries(project_id=pid)
            projects = self.list_projects()
            active = self.get_active_coordinator_id()
            coord_rows = [dict(r) for r in self.conn.execute("SELECT * FROM coordinators ORDER BY rowid ASC").fetchall()]
        by_id = {t["id"]: t for t in tasks}
        for t in tasks:
            if t["status"] == "blocked":
                probs = []
                for d in t["deps"]:
                    dt = by_id.get(d)
                    ds = dt["status"] if dt else "missing"
                    if not _dep_satisfied(ds):
                        probs.append({"task_id": d, "status": ds})
                t["dep_problems"] = probs
                t["dep_warning"] = any(p["status"] in ("failed", "cancelled") for p in probs)
        with self.lock:
            active_holders = self._active_lock_holders()
        for t in tasks:
            conflicts = self._lock_conflict_holders(t.get("locks") or [], active_holders) if t["status"] == "queued" else []
            t["lock_waiting"] = bool(conflicts)
            t["lock_holders"] = conflicts
        for t in tasks:
            t["contract_blocked"] = False
            t["contract_block_reasons"] = []
            if t["status"] in ("queued", "blocked"):
                reqs, _ens = self._resolve_contracts(t.get("contracts") or {})
                if reqs:
                    try:
                        res = self._run_contract_assertions(reqs, phase="requires")
                    except Exception as e:
                        res = {"ok": False, "failed_reasons": ["requires evaluation error: %s" % e], "checks": []}
                    if not res["ok"]:
                        t["contract_blocked"] = True
                        t["contract_block_reasons"] = res["failed_reasons"]
        aids = list(self._agent_order)
        h_futs = {aid: self._probe_pool.submit(self._agent_health, aid, fresh) for aid in aids}
        c_futs = [self._probe_pool.submit(self._coord_public, r) for r in coord_rows]
        h_map = {aid: f.result() for aid, f in h_futs.items()}
        b_futs = {aid: self._probe_pool.submit(self._agent_busy, aid, fresh) for aid in aids if h_map[aid].get("ok")}
        b_map = {aid: f.result() for aid, f in b_futs.items()}
        coordinators = [f.result() for f in c_futs]
        agents = {}
        for aid in aids:
            d = self._agent_defs.get(aid) or {}
            adapter = self.adapters.get(aid)
            h = h_map[aid]
            busy = b_map.get(aid) if h.get("ok") else None
            lane = [t for t in tasks if t["assignee"] == aid]
            current = next((t for t in lane if t["status"] in ("dispatching", "running")), None)
            queue_items = [{"id": t["id"], "title": t["title"], "status": t["status"], "priority": t["priority"],
                            "deps": t["deps"], "locks": t.get("locks") or [],
                            "lock_waiting": t.get("lock_waiting", False),
                            "lock_holders": t.get("lock_holders") or []}
                           for t in lane if t["status"] in ("queued", "blocked")]
            counts = Counter(t["status"] for t in lane)
            agents[aid] = {
                "id": aid,
                "name": d.get("name") or aid,
                "channel": getattr(adapter, "channel", ""),
                "mode": d.get("mode") or "builtin",
                "builtin": bool(d.get("builtin")),
                "capabilities": list(d.get("capabilities") or []),
                "config": mask_agent_config(d.get("config") or {}),
                "online": bool(h.get("ok")),
                "busy": busy,
                "health": h,
                "current_task": current["id"] if current else None,
                "queue": queue_items,
                "counts": dict(counts),
            }
        active_coord = next((c for c in coordinators if c["id"] == active), None)
        counts = dict(Counter(t["status"] for t in tasks))
        return {
            "generated_at": now_iso(),
            "service_ok": True,
            "tasks": tasks,
            "projects": projects,
            "active_project_id": pid,
            "agents": agents,
            "agents_list": self.list_agents(),
            "plans": plans,
            "active_coordinator": active,
            "coordinator": active_coord,
            "coordinators": coordinators,
            "review_mode": self.get_review_mode(),
            "remediate_settings": self.get_remediate_settings(),
            "summary_push": self.get_summary_push(),
            "scheduler_paused": self.get_scheduler_state()["paused"],
            "max_concurrent_running": self.get_scheduler_state()["max_concurrent_running"],
            "counts": counts,
            "summaries": summaries,
            "stats": {"tasks_total": len(tasks), "plans_total": len(plans),
                      "attempts_total": sum(len(t["attempts"]) for t in tasks),
                      "summaries_total": len(summaries)},
        }
