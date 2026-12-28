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
    DEFAULT_MAX_REMEDIATE_ROUNDS,
    DEFAULT_PROJECT_ID,
    DEFAULT_PROJECT_ROOT,
    DEFAULT_REMEDIATE_MODE,
    DEFAULT_REVIEW_MODE,
    EVENT_FIELDS,
    HANDOFF_HEAD_CHARS,
    HANDOFF_LEGACY_SUMMARY_CHARS,
    HANDOFF_TAIL_CHARS,
    LEGACY_AGENT_ID_MAP,
    MAX_AUTO_RETRIES_CAP,
    MAX_PLAN_TASKS,
    MAX_REMEDIATE_ROUNDS_CAP,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    PINNED_TOKEN_RE,
    PROJECT_ID_RE,
    REMEDIATE_BUSY_BACKOFF_S,
    REMEDIATE_BUSY_MAX_RETRIES,
    REMEDIATE_HARD_FAIL_TYPES,
    REMEDIATE_MODES,
    REMEDIATE_READONLY_PRESETS,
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
            failed_types = {str(c.get("type") or "") for c in contract_checks
                            if isinstance(c, dict) and c.get("ok") is False}
            # T-20261226-001 规则(b)：只读测试任务 ensures 硬契约失败按断言类型分流
            if self._is_readonly_test_task(task):
                hard_failed = bool(failed_types & set(REMEDIATE_HARD_FAIL_TYPES))
                res_text = "%s\n%s" % (
                    str((attempt.get("result") or {}).get("raw_reply") or ""),
                    str((attempt.get("result") or {}).get("summary") or ""))
                has_err_feature = bool(re.search(r"FAIL=|Traceback|AssertionError", res_text))
                pure_receipt_miss = bool(failed_types) and failed_types <= {"receipt_regex"}
                allow_rerun = (not hard_failed) and pure_receipt_miss and (not has_err_feature) and attempt_no <= 1
                if not allow_rerun:
                    rc = "只读测试任务硬契约失败(%s): %s" % (",".join(sorted(failed_types)) or "unknown",
                                                          "; ".join(contract_failed[:3]))
                    rem = self.trigger_remediate_for_task(
                        task_id, actor="auto:contract", attempt_no=attempt_no,
                        root_cause=rc, notes=fail_notes, checks=checks,
                        contract_checks=contract_checks, review_extra=contract_extra,
                        source="contract_ensures_failed")
                    if rem.get("handled"):
                        return
                    # remediate=off 档回落既有逻辑
            if attempt_no <= settings["max_auto_retries"]:
                self._reject_auto_review(task_id, attempt_no, checks, mode=mode,
                                         notes=fail_notes, extra=contract_extra)
            else:
                # 任意任务达 max_auto_retries 停摆 → 保留既有停摆态（needs_review/manual_required，
                # decision=max_auto_retries），再旁路触发补救方案生成（不改写既有 review decision/notes）
                self._defer_auto_review(
                    task_id, attempt_no, "max_auto_retries",
                    "%s（已达 max_auto_retries=%d，停在此轮交人工介入）"
                    % (fail_notes, settings["max_auto_retries"]),
                    checks=checks, mode=mode, extra=contract_extra)
                self.trigger_remediate_for_task(
                    task_id, actor="auto:contract", attempt_no=attempt_no,
                    root_cause="达 max_auto_retries=%d 停摆：%s" % (settings["max_auto_retries"], fail_notes),
                    notes=fail_notes, checks=checks, contract_checks=contract_checks,
                    review_extra=contract_extra, source="max_auto_retries", preserve_deferred=True)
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
        # T-20261226-001 规则(a)：只读测试任务被 coordinator 判 reject 时默认走 remediate_fix（不原地重派空转）；
        # 仅当评审显式返回 reject_kind="retry_same_task" 且 attempt_no <= 1 时才允许重跑 1 次，第 2 次仍不通过强制转补救
        reject_kind = str(obj.get("reject_kind") or "").strip().lower()
        remediate_needed = bool(obj.get("remediate_needed"))
        root_cause = str(obj.get("root_cause") or "").strip()[:400]
        if self._is_readonly_test_task(task):
            want_remediate = not (reject_kind == "retry_same_task" and not remediate_needed and attempt_no <= 1)
        else:
            want_remediate = remediate_needed or reject_kind == "remediate_fix"
        if want_remediate:
            rem = self.trigger_remediate_for_task(
                task_id, actor="auto:coordinator", attempt_no=attempt_no,
                root_cause=root_cause or notes or "coordinator 评审 reject，需生成补救方案",
                notes=notes, checks=checks, contract_checks=contract_checks,
                review_extra=review_extra, source="coordinator_reject")
            if rem.get("handled"):
                return
        if attempt_no <= settings["max_auto_retries"]:
            self._reject_auto_review(task_id, attempt_no, checks, mode=mode,
                                     notes=notes or "coordinator 评审未通过，自动打回重派",
                                     extra=review_extra)
        else:
            # 任意任务达 max_auto_retries 停摆 → 保留既有停摆态（needs_review/manual_required，
            # decision=max_auto_retries），再旁路触发补救方案生成（不改写既有 review decision/notes）
            self._defer_auto_review(task_id, attempt_no, "max_auto_retries",
                                    "coordinator 连续评审未通过，已达 max_auto_retries=%d，强制停在此轮交人工介入"
                                    % settings["max_auto_retries"],
                                    checks=checks, mode=mode, coordinator_id=cid, extra=contract_extra)
            self.trigger_remediate_for_task(
                task_id, actor="auto:coordinator", attempt_no=attempt_no,
                root_cause=root_cause or notes or "coordinator 连续评审未通过",
                notes=notes, checks=checks, contract_checks=contract_checks,
                review_extra=review_extra, source="max_auto_retries", preserve_deferred=True)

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

    # ------------------------------------------------------------------ auto-remediate engine (T-20261226-001)
    @staticmethod
    def _is_remediate_busy_error(e) -> bool:
        """判定补救方案生成失败是否属于指挥官繁忙/暂不可用（走 5s 退避重入队）。"""
        if isinstance(e, CoordinatorError) and str(e.detail or "").strip().lower() == "busy":
            return True
        msg = "%s %s" % (str(e), str(getattr(e, "detail", "") or ""))
        payload = getattr(e, "payload", None)
        if isinstance(payload, dict):
            try:
                msg += " " + json.dumps(payload, ensure_ascii=False)
            except Exception:
                pass
        low = msg.lower()
        for kw in ("busy", "正在生成中", "generating", "http 503", "503", "429", "rate limit",
                   "unavailable", "timed out", "timeout", "temporarily", "econnreset", "connection reset"):
            if kw in low:
                return True
        return False

    def _mark_remediate_pending(self, task_id, attempt_no, round_no, root_task_id, err=""):
        """指挥官繁忙等待重试期间写入 pending 标记，防止 orphan review 重扫造成重复评审。"""
        now = now_iso()
        review = {"decision": "remediate_pending", "by": "auto:remediate", "at": now,
                  "notes": "补救方案生成等待指挥官空闲（5s 退避重入队）", "auto": True,
                  "manual_required": False, "remediate_round": int(round_no),
                  "root_task_id": root_task_id, "remediate_error": str(err or "")[:200]}
        with self.lock:
            if self._attempt_row(task_id, attempt_no):
                self.conn.execute(
                    "UPDATE attempts SET review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                    (_dumps(review), now, task_id, attempt_no))
                self.conn.commit()

    def _ensure_attempt_for_review(self, task_id, attempt_no, state="needs_review"):
        """人工补救触发对象可能从未派发（无 attempt 行）→ 补建一行，保证 review 可挂回尝试。"""
        with self.lock:
            if self._attempt_row(task_id, int(attempt_no)):
                return
            now = now_iso()
            self.conn.execute(
                "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (task_id, int(attempt_no), None, "", "", now, state, now))
            self.conn.commit()

    def _mark_remediate_triggered(self, task_id, attempt_no, plan_id, round_no, root_task_id, root_cause,
                                  notes="", checks=None, mode="draft", plan_state="", auto_dispatched=False,
                                  dispatch_tasks=None, draft_reason="", review_extra=None, source="auto",
                                  preserve_deferred=False, preserve_failed=False):
        """触发补救后回写原任务/尝试：decision='remediate_triggered' + 关联 remediate_plan_id，原任务不再入队空转。

        preserve_deferred=True：任务已达 max_auto_retries 停摆（needs_review/manual_required，decision=max_auto_retries），
        保留既有 review 的 decision/notes 与任务状态，仅把补救关联字段并入 review 并推 remediate.triggered SSE。
        preserve_failed=True：failed 入口触发，保留任务 failed 状态/原因与尝试状态，仅在 attempt.review 写入
        decision='remediate_triggered' 与补救关联字段并推 SSE。
        """
        now = now_iso()
        review = {"decision": "remediate_triggered", "by": "auto:remediate", "at": now,
                  "notes": notes or ("已触发自动补救：%s" % plan_id), "checks": checks or [], "auto": True,
                  "remediate_plan_id": plan_id, "remediate_round": int(round_no),
                  "root_task_id": root_task_id, "root_cause": root_cause,
                  "remediate_mode": mode, "remediate_plan_state": plan_state,
                  "auto_dispatched": bool(auto_dispatched), "remediate_tasks": dispatch_tasks or [],
                  "remediate_draft_reason": draft_reason or "", "remediate_source": source}
        if isinstance(review_extra, dict):
            for k, v in review_extra.items():
                if k not in review:
                    review[k] = v
        remediate_fields = {k: v for k, v in review.items()
                            if k not in ("decision", "by", "at", "notes", "checks", "auto")}
        event_payload = {"decision": "remediate_triggered", "remediate_plan_id": plan_id,
                         "remediate_round": int(round_no), "root_task_id": root_task_id,
                         "root_cause": str(root_cause or "")[:400], "mode": mode,
                         "plan_state": plan_state, "auto_dispatched": bool(auto_dispatched),
                         "tasks": dispatch_tasks or [], "draft_reason": draft_reason or "",
                         "source": source}
        if preserve_deferred or preserve_failed:
            with self.lock:
                t = self._task_row(task_id)
                if not t:
                    return
                att = self._attempt_row(task_id, attempt_no)
                if preserve_deferred:
                    old = {}
                    if att:
                        raw_old = att.get("review")
                        try:
                            old = json.loads(raw_old) if isinstance(raw_old, str) else (raw_old or {})
                        except Exception:
                            old = {}
                        if not isinstance(old, dict):
                            old = {}
                    merged = dict(old)
                    for k, v in remediate_fields.items():
                        merged.setdefault(k, v)
                    merged["remediate_triggered"] = True
                    merged["remediate_triggered_at"] = now
                    if att:
                        self.conn.execute(
                            "UPDATE attempts SET review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                            (_dumps(merged), now, task_id, attempt_no))
                    else:
                        self.conn.execute(
                            "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,review,updated_at) "
                            "VALUES(?,?,?,?,?,?,?,?,?)",
                            (task_id, int(attempt_no), None, "", "", now, "needs_review", _dumps(merged), now))
                    self.conn.commit()
                    # 不覆盖 tasks.status/reason（保持 needs_review 停摆态），不重复推 review.done
                else:
                    # preserve_failed：仅在 attempt.review 挂回关联，不改 tasks.status/reason 与 attempts.state
                    failed_review = dict(review)
                    if att:
                        self.conn.execute(
                            "UPDATE attempts SET review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                            (_dumps(failed_review), now, task_id, attempt_no))
                    else:
                        self.conn.execute(
                            "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,review,updated_at) "
                            "VALUES(?,?,?,?,?,?,?,?,?)",
                            (task_id, int(attempt_no), None, "", "", now, "failed", _dumps(failed_review), now))
                    self.conn.commit()
                self.emit("remediate.triggered", task_id=task_id, attempt_no=attempt_no, plan_id=plan_id,
                          actor="auto:remediate", payload=event_payload)
            return
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                return
            if self._attempt_row(task_id, attempt_no):
                self.conn.execute(
                    "UPDATE attempts SET state='rejected', review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                    (_dumps(review), now, task_id, attempt_no))
            else:
                self.conn.execute(
                    "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,review,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?)",
                    (task_id, int(attempt_no), None, "", "", now, "rejected", _dumps(review), now))
            self.conn.execute("UPDATE tasks SET status='rejected', reason=?, updated_at=? WHERE id=?",
                              ("remediate_triggered: %s" % plan_id, now, task_id))
            self.conn.commit()
            self.emit("review.done", task_id=task_id, attempt_no=attempt_no, actor="auto:remediate",
                      payload={"decision": "remediate_triggered", "notes": review["notes"], "auto": True,
                               "remediate_plan_id": plan_id, "remediate_round": int(round_no)})
            self.emit("remediate.triggered", task_id=task_id, attempt_no=attempt_no, plan_id=plan_id,
                      actor="auto:remediate", payload=event_payload)

    def _merge_remediate_review_fields(self, task_id, attempt_no, fields):
        """把补救关联字段并入既有 attempt.review（不改 decision/notes/state）。"""
        now = now_iso()
        with self.lock:
            att = self._attempt_row(task_id, attempt_no)
            if not att:
                return
            raw_old = att.get("review")
            try:
                old = json.loads(raw_old) if isinstance(raw_old, str) else (raw_old or {})
            except Exception:
                old = {}
            if not isinstance(old, dict):
                old = {}
            merged = dict(old)
            for k, v in (fields or {}).items():
                merged.setdefault(k, v)
            self.conn.execute(
                "UPDATE attempts SET review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(merged), now, task_id, attempt_no))
            self.conn.commit()

    def trigger_remediate_for_task(self, task_id: str, actor: str = "system", manual: bool = False,
                                   attempt_no: int | None = None, root_cause: str = "", notes: str = "",
                                   checks=None, contract_checks=None, review_extra=None,
                                   source: str = "auto", _retry: bool = False,
                                   preserve_deferred: bool = False) -> dict:
        """Auto-Remediate 触发入口：幂等去重 → 预算熔断 → 故障上下文 → 指挥官补救方案 → 自动/草稿分档。

        返回 dict：handled=True 表示本轮失败已由补救引擎接管（triggered / deduped / pending /
        budget_exhausted / coordinator_failed），调用方不得再把原任务打回重派；
        handled=False 仅出现在 remediate=off（回落既有逻辑）或任务已终态。
        """
        settings = self.get_remediate_settings()
        mode = settings["mode"]
        max_rounds = int(settings["max_remediate_rounds"])
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            if attempt_no is None:
                attempt_no = int(t["current_attempt"] or 0) or 1
            attempt_no = int(attempt_no)
            att = self._attempt_row(task_id, attempt_no)
            task = self._task_to_dict(t, with_attempts=False)
            attempt = self._attempt_to_dict(att) if att else {"attempt_no": attempt_no}
        status = str(t["status"] or "")
        preserve_failed = bool(source == "task_failed" and status == "failed")
        preserve_mode = bool(preserve_deferred or preserve_failed)
        if manual and status in ("dispatching", "running"):
            raise WorkbenchError("task is running; wait for review/failure before manual remediation", 409)
        if manual and status in ("done", "accepted", "cancelled", "skipped"):
            raise WorkbenchError("task already terminal (%s); cannot remediate" % status, 409)
        if status in ("done", "accepted", "cancelled", "skipped") and not manual:
            return {"ok": True, "handled": True, "triggered": False, "reason": "task_terminal",
                    "task_id": task_id, "attempt_no": attempt_no, "mode": mode}
        if mode == "off" and not manual:
            self.emit("remediate.skipped", task_id=task_id, attempt_no=attempt_no, actor=actor,
                      payload={"reason": "remediate_off", "source": source})
            return {"ok": True, "handled": False, "triggered": False, "reason": "remediate_off",
                    "mode": mode, "task_id": task_id, "attempt_no": attempt_no}
        if manual and mode == "off":
            # 人工显式触发在 off 档下按 draft 处理：生成草稿方案，不自动派发
            mode = "draft"

        # ---- 护栏 2：同 (task_id, attempt_no) 幂等去重
        existing = None
        with self.lock:
            row = self.conn.execute(
                "SELECT id, state FROM plans WHERE source='auto_remediate' AND source_task_id=? "
                "AND remediate_attempt_no=? ORDER BY created_at ASC, id ASC LIMIT 1",
                (task_id, attempt_no)).fetchone()
            if row:
                existing = {"plan_id": row["id"], "plan_state": row["state"] or ""}
        rev = (attempt.get("review") if isinstance(attempt, dict) else None) or {}
        if not existing and isinstance(rev, dict) and rev.get("decision") == "remediate_triggered" \
                and rev.get("remediate_plan_id"):
            existing = {"plan_id": rev.get("remediate_plan_id"), "plan_state": ""}
        if existing:
            self.emit("remediate.deduped", task_id=task_id, attempt_no=attempt_no,
                      plan_id=existing["plan_id"], actor=actor,
                      payload={"source": source, "manual": bool(manual),
                               "remediate_plan_id": existing["plan_id"]})
            return {"ok": True, "handled": True, "triggered": False, "deduped": True, "reason": "dedup",
                    "plan_id": existing["plan_id"], "plan_state": existing.get("plan_state") or "",
                    "mode": mode, "task_id": task_id, "attempt_no": attempt_no}

        key = (task_id, attempt_no)
        with self._remediate_lock:
            if key in self._remediate_inflight:
                return {"ok": True, "handled": True, "triggered": False, "deduped": True, "pending": True,
                        "reason": "inflight", "task_id": task_id, "attempt_no": attempt_no, "mode": mode}
            self._remediate_inflight.add(key)
        try:
            # ---- 护栏 1：同一根任务链累计 remediate_round <= max_remediate_rounds
            root_task_id = self._remediate_chain_root(t)
            used_rounds = self._remediate_used_rounds(root_task_id)
            next_round = used_rounds + 1
            if next_round > max_rounds:
                self.emit("remediate.budget_exhausted", task_id=task_id, attempt_no=attempt_no, actor=actor,
                          payload={"root_task_id": root_task_id, "round": next_round,
                                   "used_rounds": used_rounds, "max_remediate_rounds": max_rounds,
                                   "source": source, "manual": bool(manual)})
                extra = dict(review_extra or {})
                extra.update({"remediate_budget_exhausted": True, "root_task_id": root_task_id,
                              "remediate_round": next_round, "max_remediate_rounds": max_rounds,
                              "remediate_source": source})
                if preserve_mode:
                    # 保留既有停摆/失败态与 review decision，仅并入预算耗尽标记
                    self._merge_remediate_review_fields(task_id, attempt_no, extra)
                else:
                    self._ensure_attempt_for_review(task_id, attempt_no)
                    self._defer_auto_review(
                        task_id, attempt_no, "max_auto_retries",
                        "自动补救预算耗尽（根任务链 %s 已用 %d/%d 轮，本次需第 %d 轮），转人工介入"
                        % (root_task_id, used_rounds, max_rounds, next_round),
                        checks=checks or [], mode="remediate", extra=extra)
                return {"ok": True, "handled": True, "triggered": False, "reason": "budget_exhausted",
                        "round": next_round, "used_rounds": used_rounds, "max_remediate_rounds": max_rounds,
                        "root_task_id": root_task_id, "task_id": task_id, "attempt_no": attempt_no, "mode": mode}

            # ---- 故障上下文 + 调用指挥官生成补救方案
            ctx = self._build_remediate_fault_context(task, attempt, root_cause=root_cause, notes=notes,
                                                      checks=checks, contract_checks=contract_checks)
            try:
                plan = self._create_remediate_plan(task, ctx, next_round, root_task_id, actor=actor)
            except Exception as e:
                if self._is_remediate_busy_error(e):
                    with self._remediate_lock:
                        cnt = int(self._remediate_busy.get(key, 0)) + 1
                        if cnt <= REMEDIATE_BUSY_MAX_RETRIES:
                            self._remediate_busy[key] = cnt
                            self._remediate_queue.append({
                                "task_id": task_id, "attempt_no": attempt_no, "actor": actor,
                                "manual": bool(manual), "root_cause": root_cause, "notes": notes,
                                "checks": checks, "contract_checks": contract_checks,
                                "review_extra": review_extra, "source": source,
                                "preserve_deferred": bool(preserve_deferred),
                                "preserve_failed": bool(preserve_failed),
                                "ready_at": time.monotonic() + REMEDIATE_BUSY_BACKOFF_S,
                            })
                        else:
                            self._remediate_busy.pop(key, None)
                    if cnt <= REMEDIATE_BUSY_MAX_RETRIES:
                        if cnt in (1, 6, 18, 36) or cnt <= 2:
                            self.emit("remediate.busy_backoff", task_id=task_id, attempt_no=attempt_no,
                                      actor="system",
                                      payload={"retry": cnt, "delay_s": REMEDIATE_BUSY_BACKOFF_S,
                                               "reason": "coordinator_busy", "round": next_round,
                                               "root_task_id": root_task_id, "error": str(e)[:200]})
                        if not preserve_mode:
                            self._mark_remediate_pending(task_id, attempt_no, next_round, root_task_id, str(e))
                        return {"ok": True, "handled": True, "triggered": False, "pending": True,
                                "reason": "coordinator_busy", "retry": cnt, "round": next_round,
                                "root_task_id": root_task_id, "task_id": task_id, "attempt_no": attempt_no,
                                "mode": mode}
                    # 护栏 3：繁忙退避超过 60 次 → 转人工
                    self.emit("remediate.failed", task_id=task_id, attempt_no=attempt_no, actor="system",
                              payload={"reason": "coordinator_busy_exhausted", "retry": cnt,
                                       "error": str(e)[:200], "source": source})
                    if not preserve_mode:
                        self._ensure_attempt_for_review(task_id, attempt_no)
                        self._defer_auto_review(
                            task_id, attempt_no, "max_auto_retries",
                            "补救方案生成失败：指挥官连续繁忙（已退避重试 %d 次），转人工介入" % cnt,
                            checks=checks or [], mode="remediate", extra=dict(review_extra or {}))
                    return {"ok": True, "handled": True, "triggered": False, "reason": "coordinator_failed",
                            "deferred": True, "task_id": task_id, "attempt_no": attempt_no, "mode": mode}
                self.emit("remediate.failed", task_id=task_id, attempt_no=attempt_no, actor="system",
                          payload={"reason": "coordinator_error", "error": str(e)[:300], "source": source})
                if not preserve_mode:
                    self._ensure_attempt_for_review(task_id, attempt_no)
                    self._defer_auto_review(
                        task_id, attempt_no, "max_auto_retries",
                        "补救方案生成失败：%s，转人工介入" % str(e)[:200],
                        checks=checks or [], mode="remediate", extra=dict(review_extra or {}))
                return {"ok": True, "handled": True, "triggered": False, "reason": "coordinator_failed",
                        "deferred": True, "task_id": task_id, "attempt_no": attempt_no, "mode": mode}
            with self._remediate_lock:
                self._remediate_busy.pop(key, None)

            # ---- 分档：auto 且通过 preflight → 自动 confirm_plan 派发；否则留 draft 草稿
            plan_id = plan.get("id")
            plan_state = str(plan.get("state") or "")
            auto_dispatched = False
            dispatch_tasks: list = []
            draft_reason = ""
            if plan_state == "proposed":
                if mode == "auto":
                    sched_paused = bool(self.get_scheduler_state().get("paused"))
                    questions = plan.get("questions") or []
                    preflight_blocked = False
                    preflight_info = None
                    if not sched_paused and not questions:
                        try:
                            preflight_info = self.preflight_plan(plan_id, {}, actor=actor)
                            preflight_blocked = self._remediate_preflight_blocked(preflight_info)
                        except Exception as e:
                            preflight_blocked = True
                            preflight_info = {"error": str(e)}
                    if sched_paused or questions or preflight_blocked:
                        draft_reason = ("scheduler_paused" if sched_paused
                                        else ("questions" if questions else "preflight_blocked"))
                        self.emit("remediate.downgraded", task_id=task_id, attempt_no=attempt_no,
                                  plan_id=plan_id, actor=actor,
                                  payload={"from": "auto", "to": "draft", "reason": draft_reason,
                                           "root_task_id": root_task_id, "round": next_round,
                                           "preflight": preflight_info if draft_reason == "preflight_blocked" else None})
                    else:
                        try:
                            conf = self.confirm_plan(
                                plan_id,
                                {"selected": [it["temp_id"] for it in (plan.get("items") or [])]},
                                actor="auto:remediate")
                            auto_dispatched = True
                            dispatch_tasks = [x["id"] for x in (conf.get("tasks") or [])]
                            self.emit("remediate.auto_dispatched", plan_id=plan_id, task_id=task_id,
                                      attempt_no=attempt_no, actor="auto:remediate",
                                      payload={"tasks": dispatch_tasks, "root_task_id": root_task_id,
                                               "round": next_round, "source_task_id": task_id})
                        except Exception as e:
                            draft_reason = "confirm_failed"
                            self.emit("remediate.downgraded", task_id=task_id, attempt_no=attempt_no,
                                      plan_id=plan_id, actor=actor,
                                      payload={"from": "auto", "to": "draft", "reason": "confirm_failed",
                                               "error": str(e)[:200], "root_task_id": root_task_id,
                                               "round": next_round})
                else:
                    draft_reason = "mode_draft"
            else:
                draft_reason = "plan_%s" % (plan_state or "unknown")
            if not auto_dispatched:
                self.emit("remediate.plan.draft", task_id=task_id, attempt_no=attempt_no, plan_id=plan_id,
                          actor=actor,
                          payload={"plan_state": plan_state, "reason": draft_reason, "mode": mode,
                                   "root_task_id": root_task_id, "round": next_round, "source": source})
            self._mark_remediate_triggered(
                task_id, attempt_no, plan_id=plan_id, round_no=next_round, root_task_id=root_task_id,
                root_cause=ctx.get("root_cause") or "", notes=notes or root_cause,
                checks=checks or [], mode=mode, plan_state=plan_state, auto_dispatched=auto_dispatched,
                dispatch_tasks=dispatch_tasks, draft_reason=draft_reason, review_extra=review_extra,
                source=source, preserve_deferred=bool(preserve_deferred),
                preserve_failed=bool(preserve_failed))
            return {"ok": True, "handled": True, "triggered": True, "plan_id": plan_id,
                    "plan_state": plan_state, "plan": plan, "mode": mode,
                    "auto_dispatched": auto_dispatched, "tasks": dispatch_tasks,
                    "round": next_round, "root_task_id": root_task_id, "task_id": task_id,
                    "attempt_no": attempt_no, "draft_reason": draft_reason, "deduped": False}
        finally:
            with self._remediate_lock:
                self._remediate_inflight.discard(key)

    def _tick_remediate(self):
        """处理因指挥官繁忙进入 5s 退避队列的补救触发（由 tick 调用）。"""
        q = getattr(self, "_remediate_queue", None)
        if not q:
            return
        now_m = time.monotonic()
        ready = []
        with self._remediate_lock:
            kept = []
            for item in q:
                if float(item.get("ready_at") or 0.0) <= now_m:
                    ready.append(item)
                else:
                    kept.append(item)
            q[:] = kept
        for item in ready:
            try:
                self.trigger_remediate_for_task(
                    item.get("task_id"), actor=item.get("actor") or "system",
                    manual=bool(item.get("manual")), attempt_no=item.get("attempt_no"),
                    root_cause=item.get("root_cause") or "", notes=item.get("notes") or "",
                    checks=item.get("checks"), contract_checks=item.get("contract_checks"),
                    review_extra=item.get("review_extra"), source=item.get("source") or "retry",
                    _retry=True, preserve_deferred=bool(item.get("preserve_deferred")))
            except Exception:
                traceback.print_exc()

    def _auto_remediate_failed_task(self, task_id: str, attempt_no: int, reason: str = "", detail: str = "") -> dict:
        """任务进入 failed 时的自动补救入口：排除取消/人工中止与纯桥断连类失败。"""
        rs = str(reason or "").strip().lower()
        if rs in ("send_failed", "service_restarted", "aborted", "cancelled"):
            return {"ok": True, "handled": False, "triggered": False,
                    "reason": "bridge_disconnect_excluded", "task_id": task_id}
        if rs == "bridge_error":
            det = str(detail or "").lower()
            for kw in ("disconnect", "connection", "reset", "refused", "econn", "socket",
                       "unreachable", "not connected", "closed", "broken pipe", "cdp", "bridge"):
                if kw in det:
                    return {"ok": True, "handled": False, "triggered": False,
                            "reason": "bridge_disconnect_excluded", "task_id": task_id}
        rc = "任务失败(%s)%s" % (rs or "failed", (": " + str(detail)[:200]) if detail else "")
        try:
            return self.trigger_remediate_for_task(task_id, actor="system", attempt_no=attempt_no,
                                                   root_cause=rc, source="task_failed")
        except Exception as e:
            traceback.print_exc()
            return {"ok": False, "handled": False, "triggered": False, "reason": "error",
                    "error": str(e)[:200], "task_id": task_id}
