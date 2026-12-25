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


class ReviewerMixin:
    def _queue_auto_review(self, task_id: str, attempt_no: int, source: str = "bridge", delay_s: float = 0.0):
        """任务进入 needs_review 时入队；支持 busy 退避延迟，实际处理在 tick() 里做，避免持锁做网络调用。"""
        ready_at = time.monotonic() + max(0.0, float(delay_s or 0.0))
        with self._review_lock:
            for idx, x in enumerate(self._review_queue):
                if x[0] == task_id and x[1] == int(attempt_no):
                    if delay_s > 0:
                        self._review_queue[idx] = (task_id, int(attempt_no), source, ready_at)
                    return
            self._review_queue.append((task_id, int(attempt_no), source, ready_at))

    @staticmethod
    def _rule_file_exists(chk: dict) -> tuple:
        target = str(chk.get("path") or chk.get("target") or "").strip()
        if not target:
            return False, "path/target is required"
        try:
            p = os.path.expandvars(os.path.expanduser(target))
            if not os.path.isabs(p):
                p = os.path.join(str(Path(__file__).resolve().parent), p)
            if not os.path.exists(p):
                return False, "path not found: %s" % p
            size = os.path.getsize(p) if os.path.isfile(p) else 0
            min_bytes = int(chk.get("min_bytes") or 0)
            if size < min_bytes:
                return False, "file too small: %d < %d" % (size, min_bytes)
            return True, "exists%s" % (" (%d B)" % size if os.path.isfile(p) else " (dir)")
        except Exception as e:
            return False, "file_exists error: %s" % e

    @staticmethod
    def _rule_reply_contains(chk: dict, raw: str, summary: str) -> tuple:
        needle = str(chk.get("text") or chk.get("value") or chk.get("target") or "").strip()
        if not needle:
            return False, "text/value is required"
        hay = "%s\n%s" % (raw or "", summary or "")
        ok = needle in hay
        return ok, ("found in reply" if ok else "not found in reply")

    @staticmethod
    def _rule_http_ok(chk: dict) -> tuple:
        url = str(chk.get("url") or chk.get("target") or "").strip()
        if not url:
            return False, "url is required"
        try:
            timeout = float(chk.get("timeout_s") or 5)
        except Exception:
            timeout = 5.0
        expect = int(chk.get("expect_status") or 200)
        try:
            req = urllib.request.Request(url, method=str(chk.get("method") or "GET").upper())
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status = int(r.status)
                r.read(512)
            ok = (status == expect) if expect else (200 <= status < 300)
            return ok, "HTTP %d" % status
        except urllib.error.HTTPError as e:
            want = expect or 200
            return (int(e.code) == want), "HTTP %d" % e.code
        except Exception as e:
            return False, "http_ok error: %s" % e

    def _run_rule_checks(self, task: dict, attempt: dict) -> list:
        """逐条核对 acceptance 里的结构化断言（file_exists / reply_contains / http_ok）。"""
        result = attempt.get("result") or {}
        raw = str(result.get("raw_reply") or "")
        summary = str(result.get("summary") or "")
        checks = []
        for idx, item in enumerate(task.get("acceptance") or []):
            if not isinstance(item, dict):
                continue
            chk = item.get("check")
            if not isinstance(chk, dict):
                continue
            ctype = str(chk.get("type") or "").strip().lower()
            label = str(item.get("text") or ctype)
            if ctype == "file_exists":
                ok, detail = self._rule_file_exists(chk)
            elif ctype == "reply_contains":
                ok, detail = self._rule_reply_contains(chk, raw, summary)
            elif ctype == "http_ok":
                ok, detail = self._rule_http_ok(chk)
            else:
                ok, detail = False, "unsupported check type: %s" % ctype
            checks.append({"index": idx, "item": label, "type": ctype,
                           "ok": bool(ok), "detail": detail})
        return checks

    def _auto_decide_review(self, task_id: str, attempt_no: int, source: str):
        """按当前模式对进入 needs_review 的任务做自动验收（由 tick 调用）。"""
        settings = self.get_review_mode()
        mode = settings["mode"]
        with self.lock:
            t = self._task_row(task_id)
            if not t or t["status"] != "needs_review" or int(t["current_attempt"] or 0) != attempt_no:
                return
            att = self._attempt_row(task_id, attempt_no)
            if not att or not att.get("result"):
                return
            task = self._task_to_dict(t, with_attempts=False)
            attempt = self._attempt_to_dict(att)
        self.emit("review.auto.started", task_id=task_id, attempt_no=attempt_no, actor="system",
                  payload={"mode": mode, "source": source, "max_auto_retries": settings["max_auto_retries"]})
        if mode == "manual":
            # manual 模式：只记审计，不动任务状态，交操作员在前端验收
            return

        checks = self._run_rule_checks(task, attempt)
        rule_ok = bool(checks) and all(c["ok"] for c in checks)
        self.emit("review.auto.rule", task_id=task_id, attempt_no=attempt_no, actor="system",
                  payload={"checks": checks, "rule_ok": rule_ok, "check_count": len(checks)})

        # T-20261223-004：交卷后硬核验（ensures）——rule 与 coordinator 模式均先执行
        _reqs, ensures = self._resolve_contracts(task.get("contracts") or {})
        contract_res = self._run_contract_assertions(ensures, task=task, attempt=attempt, phase="ensures")
        contract_checks = contract_res["checks"]
        contract_ok = bool(contract_res["ok"])
        contract_failed = list(contract_res["failed_reasons"])
        self.emit("review.auto.contract", task_id=task_id, attempt_no=attempt_no, actor="system",
                  payload={"contract_ok": contract_ok, "check_count": len(contract_checks),
                           "failed": contract_failed, "checks": contract_checks})
        contract_extra = {"contract_checks": contract_checks, "contract_ok": contract_ok,
                          "contract_failed_reasons": contract_failed, "mode": mode}
        if not contract_ok:
            fail_notes = "硬契约失败：%s" % "; ".join(contract_failed[:5])
            if attempt_no <= settings["max_auto_retries"]:
                self._reject_auto_review(task_id, attempt_no, checks, mode=mode,
                                         notes=fail_notes, extra=contract_extra)
            else:
                self._defer_auto_review(
                    task_id, attempt_no, "max_auto_retries",
                    "%s（已达 max_auto_retries=%d，停在此轮交人工介入）"
                    % (fail_notes, settings["max_auto_retries"]),
                    checks=checks, mode=mode, extra=contract_extra)
            return

        if mode == "rule":
            if not checks and not contract_checks:
                self._defer_auto_review(task_id, attempt_no, "manual_required",
                                        "rule 模式未定义结构化断言，留待人工验收", checks=checks, mode=mode,
                                        extra=contract_extra)
                return
            if rule_ok or (contract_checks and not checks):
                self._accept_auto_review(task_id, attempt_no, checks, mode=mode,
                                         notes="rule 模式结构化断言全部通过", extra=contract_extra)
            else:
                failed = [c["item"] for c in checks if not c["ok"]]
                self._defer_auto_review(task_id, attempt_no, "manual_required",
                                        "rule 模式断言未全通过：%s" % ", ".join(failed[:5]),
                                        checks=checks, mode=mode, extra=contract_extra)
            return

        # coordinator 模式：规则 + 契约结果作为输入，再请当前在线最高指挥官做 JSON 评审
        coord = None
        with self.lock:
            cid = self.get_active_coordinator_id()
            row = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (cid,)).fetchone()
            if row:
                coord = dict(row)
        if not coord or not coord.get("enabled"):
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 模式：当前指挥者未启用（%s）" % (cid or "none"),
                                    checks=checks, mode=mode, extra=contract_extra)
            return
        health = self._coordinator_health(coord, fresh=True)
        busy_map = getattr(self, "_review_busy_retries", None)
        if busy_map is None:
            busy_map = {}
            self._review_busy_retries = busy_map
        rkey = (task_id, int(attempt_no))
        if not health.get("ok"):
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 模式：当前指挥者不可用（%s）" % str(health.get("detail"))[:160],
                                    checks=checks, mode=mode, extra=contract_extra)
            return
        if health.get("busy"):
            cnt = int(busy_map.get(rkey, 0)) + 1
            if cnt <= 60:
                busy_map[rkey] = cnt
                if cnt in (1, 6, 18, 36):
                    self.emit("review.auto.waiting_coordinator", task_id=task_id, attempt_no=attempt_no,
                              actor="system", payload={"coordinator_id": cid, "retry": cnt, "reason": "coordinator_busy"})
                self._queue_auto_review(task_id, attempt_no, source, delay_s=5.0)
                return
            busy_map.pop(rkey, None)
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 连续繁忙超时（已自动等待 %d 次），转交人工验收" % cnt,
                                    checks=checks, mode=mode, coordinator_id=cid, extra=contract_extra)
            return
        att_res = dict(attempt.get("result") or {})
        if att_res.get("raw_reply") and att_res.get("summary") and str(att_res["raw_reply"]).strip() == str(att_res["summary"]).strip():
            att_res.pop("raw_reply", None)
        for _k in ("summary", "raw_reply"):
            if isinstance(att_res.get(_k), str) and len(att_res[_k]) > 3500:
                att_res[_k] = att_res[_k][:3500] + "...(truncated)"
        prompt = (REVIEW_SYSTEM_PROMPT + "\n\n" + json.dumps({
            "task": {"id": task["id"], "title": task["title"], "brief": task["brief"],
                     "acceptance": task["acceptance"], "contracts": task.get("contracts") or {}},
            "attempt": {"attempt_no": attempt_no, "result": att_res},
            "rule_checks": checks, "rule_ok": rule_ok,
            "contract_checks": contract_checks, "contract_ok": contract_ok,
            "max_auto_retries": settings["max_auto_retries"],
        }, ensure_ascii=False))
        try:
            adapter = self._coord_adapter(coord)
            res = adapter.chat({"message": prompt})
            reply = str(res.get("reply") or "")
            obj = extract_json_object(reply)
        except Exception as e:
            err_s = "%s %s" % (str(e), str(getattr(e, "detail", "") or ""))
            is_busy_err = (
                (isinstance(e, CoordinatorError) and e.detail == "busy")
                or ("正在生成中" in err_s)
                or ("antigravity-generating" in err_s.lower())
                or ("busy" in err_s.lower())
            )
            if is_busy_err:
                cnt = int(busy_map.get(rkey, 0)) + 1
                if cnt <= 60:
                    busy_map[rkey] = cnt
                    if cnt in (1, 6, 18, 36):
                        self.emit("review.auto.waiting_coordinator", task_id=task_id, attempt_no=attempt_no,
                                  actor="system", payload={"coordinator_id": cid, "retry": cnt, "reason": "coordinator_busy"})
                    self._queue_auto_review(task_id, attempt_no, source, delay_s=5.0)
                    return
            busy_map.pop(rkey, None)
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 评审失败：%s" % e, checks=checks, mode=mode,
                                    coordinator_id=cid, extra=contract_extra)
            return
        busy_map.pop(rkey, None)
        decision = str(obj.get("decision") or "").strip().lower()
        notes = str(obj.get("notes") or "")[:1000]
        coord_checks = obj.get("checks")
        if not isinstance(coord_checks, list):
            coord_checks = []
        review_extra = {"coordinator_id": cid, "coordinator_checks": coord_checks,
                        "rule_checks": checks, "mode": mode, "auto": True,
                        "contract_checks": contract_checks, "contract_ok": contract_ok,
                        "contract_failed_reasons": contract_failed}
        if decision == "accept":
            self._accept_auto_review(task_id, attempt_no, checks, mode=mode,
                                     notes=notes or "coordinator 评审通过", extra=review_extra)
            return
        if decision != "reject":
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 返回未知 decision：%r" % decision,
                                    checks=checks, mode=mode, coordinator_id=cid, extra=contract_extra)
            return
        if attempt_no <= settings["max_auto_retries"]:
            self._reject_auto_review(task_id, attempt_no, checks, mode=mode,
                                     notes=notes or "coordinator 评审未通过，自动打回重派",
                                     extra=review_extra)
        else:
            self._defer_auto_review(task_id, attempt_no, "max_auto_retries",
                                    "coordinator 连续评审未通过，已达 max_auto_retries=%d，强制停在此轮交人工介入"
                                    % settings["max_auto_retries"],
                                    checks=checks, mode=mode, coordinator_id=cid, extra=contract_extra)

    def _accept_auto_review(self, task_id, attempt_no, checks, mode="rule", notes="", extra=None):
        now = now_iso()
        review = {"decision": "accept", "by": "auto:%s" % mode, "at": now,
                  "notes": notes, "checks": checks, "auto": True}
        if extra:
            review.update(extra)
        with self.lock:
            self.conn.execute(
                "UPDATE attempts SET state='accepted', review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(review), now, task_id, attempt_no))
            self.conn.execute("UPDATE tasks SET status='accepted', updated_at=? WHERE id=?", (now, task_id))
            self.conn.commit()
            self.emit("review.done", task_id=task_id, attempt_no=attempt_no, actor="auto:%s" % mode,
                      payload={"decision": "accept", "notes": notes, "auto": True})
            self.emit("review.auto.accepted", task_id=task_id, attempt_no=attempt_no, actor="system",
                      payload={"mode": mode, "checks": checks})
            self.conn.execute("UPDATE tasks SET status='done', updated_at=? WHERE id=?", (now, task_id))
            self.conn.commit()
            self.emit("task.done", task_id=task_id, attempt_no=attempt_no, actor="auto:%s" % mode,
                      payload={"auto": True})
            self._unblock_dependents(task_id)
            self._maybe_summarize(task_id)

    def _reject_auto_review(self, task_id, attempt_no, checks, mode="coordinator", notes="", extra=None):
        now = now_iso()
        review = {"decision": "reject", "by": "auto:%s" % mode, "at": now,
                  "notes": notes, "checks": checks, "auto": True}
        if extra:
            review.update(extra)
        with self.lock:
            t = self._task_row(task_id)
            if not t or t["status"] != "needs_review":
                return
            self.conn.execute(
                "UPDATE attempts SET state='rejected', review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(review), now, task_id, attempt_no))
            self.conn.execute("UPDATE tasks SET status='rejected', updated_at=? WHERE id=?", (now, task_id))
            self.conn.commit()
            self.emit("review.done", task_id=task_id, attempt_no=attempt_no, actor="auto:%s" % mode,
                      payload={"decision": "reject", "notes": notes, "auto": True})
            new_attempt = int(attempt_no) + 1
            deps = json.loads(t["deps"] or "[]")
            blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
            new_status = "blocked" if blocked else "queued"
            self.conn.execute(
                "UPDATE tasks SET status=?, current_attempt=?, reason=NULL, updated_at=? WHERE id=?",
                (new_status, new_attempt, now, task_id))
            self.conn.commit()
            self.emit("task.requeued", task_id=task_id, attempt_no=new_attempt, actor="auto:%s" % mode,
                      payload={"reason": "auto_review_rejected", "status": new_status,
                               "previous_attempt": attempt_no, "auto": True})
            self.emit("review.auto.rejected", task_id=task_id, attempt_no=attempt_no, actor="system",
                      payload={"mode": mode, "next_attempt": new_attempt, "next_status": new_status})

    def _defer_auto_review(self, task_id, attempt_no, state, notes, checks=None, mode="rule", coordinator_id=None, extra=None):
        """自动验收无法定论 → 写 attempts[].review 留痕，任务保持 needs_review 交人工。"""
        now = now_iso()
        review = {"decision": state, "by": "auto:%s" % mode, "at": now,
                  "notes": notes, "checks": checks or [], "auto": True,
                  "manual_required": True}
        if coordinator_id:
            review["coordinator_id"] = coordinator_id
        if extra:
            review.update(extra)
        with self.lock:
            self.conn.execute(
                "UPDATE attempts SET review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(review), now, task_id, attempt_no))
            self.conn.commit()
        self.emit("review.auto.deferred", task_id=task_id, attempt_no=attempt_no, actor="system",
                  payload={"state": state, "mode": mode, "notes": notes})

    def _scan_orphaned_reviews(self):
        """兜底自愈：重启或之前因指挥官繁忙短暂遗漏的 needs_review 自动重新入队。"""
        now_m = time.monotonic()
        last_scan = getattr(self, "_last_orphan_review_scan", 0.0)
        if now_m - last_scan < 6.0:
            return
        self._last_orphan_review_scan = now_m
        settings = self.get_review_mode()
        if settings.get("mode") == "manual":
            return
        to_queue = []
        with self.lock:
            rows = self.conn.execute(
                "SELECT id, current_attempt FROM tasks WHERE status='needs_review' ORDER BY id"
            ).fetchall()
            for r in rows:
                tid = r["id"]
                att_no = int(r["current_attempt"] or 0)
                if att_no <= 0:
                    continue
                att = self._attempt_row(tid, att_no)
                if not att or not att.get("result"):
                    continue
                raw_rev = att.get("review")
                if not raw_rev:
                    to_queue.append((tid, att_no, "recovery"))
                    continue
                try:
                    rv = json.loads(raw_rev) if isinstance(raw_rev, str) else raw_rev
                except Exception:
                    rv = None
                if isinstance(rv, dict) and rv.get("decision") == "manual_required":
                    notes = str(rv.get("notes") or "")
                    if ("正在生成中" in notes or "antigravity-generating" in notes.lower()) and self._attempt_age_s({"sent_at": rv.get("at")}) < 900:
                        to_queue.append((tid, att_no, "busy_recover"))
        for tid, att_no, src in to_queue:
            self._queue_auto_review(tid, att_no, src)

    def _tick_review(self):
        self._scan_orphaned_reviews()
        now_m = time.monotonic()
        ready = []
        with self._review_lock:
            kept = []
            for item in self._review_queue:
                if len(item) >= 4:
                    task_id, attempt_no, source, ready_at = item[0], item[1], item[2], float(item[3])
                else:
                    task_id, attempt_no, source, ready_at = item[0], item[1], item[2], 0.0
                if ready_at <= now_m:
                    ready.append((task_id, attempt_no, source))
                else:
                    kept.append((task_id, attempt_no, source, ready_at))
            self._review_queue[:] = kept
        for task_id, attempt_no, source in ready:
            try:
                self._auto_decide_review(task_id, attempt_no, source)
            except Exception as e:
                traceback.print_exc()
                try:
                    self._defer_auto_review(task_id, attempt_no, "manual_required",
                                            "auto review exception: %s" % e)
                except Exception:
                    pass

    def _unblock_dependents(self, done_task_id: str) -> list:
        unblocked = []
        with self.lock:
            rows = self.conn.execute("SELECT * FROM tasks WHERE status='blocked'").fetchall()
            for r in rows:
                deps = json.loads(r["deps"] or "[]")
                if done_task_id not in deps:
                    continue
                if all(_dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps):
                    now = now_iso()
                    self.conn.execute("UPDATE tasks SET status='queued', updated_at=? WHERE id=?", (now, r["id"]))
                    self.conn.commit()
                    unblocked.append(r["id"])
                    self.emit("task.unblocked", task_id=r["id"], actor="system",
                              payload={"reason": "deps_done", "deps": deps})
        return unblocked
