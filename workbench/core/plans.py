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


class PlansMixin:
    @staticmethod
    def _md_cell(value) -> str:
        s = str(value if value is not None else "").replace("\r", " ").replace("\n", " ")
        return s.replace("|", "\\|")

    @staticmethod
    def _verifier_label(task: dict) -> str:
        if task.get("status") == "skipped":
            rsn = str(task.get("reason") or "")
            if rsn.startswith("resolved_by_remediate:"):
                return "自动补救放行(%s)" % rsn.split(":", 1)[1].strip()
            return "人工跳过(skip_unblock)"
        attempts = task.get("attempts") or []
        if not attempts:
            return "未知"
        last = attempts[-1]
        rev = last.get("review") or {}
        if rev.get("decision") == "accept":
            by = str(rev.get("by") or "")
            if by.startswith("auto:"):
                return "自动验收(%s)" % by[5:]
            return "人工验收(%s)" % (by or "user")
        res = last.get("result") or {}
        return "回执来源(%s)" % (str(res.get("source") or "") or "未知")

    @staticmethod
    def _receipt_digest(task: dict, limit: int = 200) -> str:
        attempts = task.get("attempts") or []
        if not attempts:
            return ""
        last = attempts[-1]
        res = last.get("result") or {}
        text = str(res.get("summary") or "").strip()
        if not text:
            text = str((last.get("review") or {}).get("notes") or "").strip()
        if not text and res.get("raw_reply"):
            text = str(res.get("raw_reply")).strip()
        text = text.replace("\r", " ").replace("\n", " ")
        return text[:limit] + ("…" if len(text) > limit else "")

    @staticmethod
    def _task_artifacts(task: dict) -> list:
        """提取最新一轮回执声明的去重产物路径（来自 result.evidence 或 receipt.artifacts）。"""
        attempts = task.get("attempts") or []
        if not attempts:
            return []
        res = attempts[-1].get("result") or {}
        ev = res.get("evidence")
        if isinstance(ev, list):
            parts = [str(x or "").strip() for x in ev]
        elif isinstance(ev, str) and ev.strip():
            parts = [x.strip() for x in re.split(r"[,，;；\n]", ev)]
        else:
            rec = res.get("receipt") if isinstance(res.get("receipt"), dict) else {}
            txt = str(rec.get("artifacts") or rec.get("artifact") or "")
            parts = [x.strip() for x in re.split(r"[,，;；\n]", txt)]
        out = []
        for p in parts:
            if p and p not in out:
                out.append(p)
        return out

    def _summarize_tasks(self, rows: list) -> list:
        """把任务行客观聚合成结构化明细（不臆造证据）。"""
        items = []
        for raw in rows:
            t = dict(raw)
            if "attempts" not in t or "acceptance" not in t:
                t = self._task_to_dict(t, with_attempts=True)
            items.append({
                "task_id": t["id"],
                "title": t["title"],
                "assignee": t["assignee"],
                "status": t.get("status"),
                "attempts": int(t.get("current_attempt") or 0),
                "verifier": self._verifier_label(t),
                "receipt_summary": self._receipt_digest(t),
                "artifacts": self._task_artifacts(t),
                "plan_id": t.get("plan_id"),
            })
        return items

    def _render_summary_markdown(self, scope_kind: str, scope_id: str, items: list,
                                 title: str, extra: dict | None = None) -> str:
        lines = [
            "# 结项总结 · %s" % title,
            "",
            "- 范围类型：%s" % ("方案（同草案）" if scope_kind == "plan" else "批次"),
            "- 范围标识：%s" % scope_id,
            "- 生成时间：%s" % now_iso(),
            "- 完成任务数：%d" % len(items),
        ]
        for k, v in (extra or {}).items():
            lines.append("- %s：%s" % (k, v))
        lines += ["", "| 任务 ID | 标题 | 执行者 | 状态 | 轮次 | 验收状态/方式 | 核心回执摘要 |",
                  "| --- | --- | --- | --- | --- | --- | --- |"]
        for it in items:
            lines.append("| %s | %s | %s | %s | %s | %s | %s |" % (
                self._md_cell(it["task_id"]), self._md_cell(it["title"]),
                self._md_cell(self._agent_name(it["assignee"]) if it.get("assignee") else "待分配"),
                self._md_cell(it.get("status") or "done"),
                self._md_cell(it["attempts"]), self._md_cell(it["verifier"]),
                self._md_cell(it["receipt_summary"])))
        lines += ["", "## 去重产物清单", ""]
        merged_arts = []
        for it in items:
            for a in (it.get("artifacts") or []):
                if a and a not in merged_arts:
                    merged_arts.append(a)
        if merged_arts:
            lines.extend("- %s" % a for a in merged_arts)
        else:
            lines.append("- （本范围暂无回执声明的产物路径）")
        lines.append("")
        return "\n".join(lines)

    def _ensure_summary_extra_columns(self):
        """幂等补齐 updated_at / items_json 兼容列（不改动 storage.py，兼容既有库）。"""
        cols = {r[1] for r in self.conn.execute("PRAGMA table_info(summaries)").fetchall()}
        if "updated_at" not in cols:
            self.conn.execute("ALTER TABLE summaries ADD COLUMN updated_at TEXT")
        if "items_json" not in cols:
            self.conn.execute("ALTER TABLE summaries ADD COLUMN items_json TEXT NOT NULL DEFAULT '[]'")
            self.conn.execute("UPDATE summaries SET items_json=tasks_json WHERE items_json IS NULL OR items_json='[]'")
        self.conn.commit()

    def _summary_to_dict(self, row) -> dict:
        r = dict(row)
        tasks = json.loads(r.get("tasks_json") or "[]")
        return {
            "id": r["id"], "scope_kind": r["scope_kind"], "scope_id": r["scope_id"],
            "project_id": r.get("project_id") or DEFAULT_PROJECT_ID,
            "title": r["title"], "markdown": r["markdown"],
            "tasks": tasks, "created_at": r["created_at"],
            "updated_at": r.get("updated_at") or r["created_at"],
        }

    def list_summaries(self, project_id: str | None = None) -> list:
        with self.lock:
            if project_id and project_id != "all":
                rows = self.conn.execute(
                    "SELECT * FROM summaries WHERE project_id=? ORDER BY created_at ASC, id ASC", (project_id,)
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM summaries ORDER BY created_at ASC, id ASC").fetchall()
            return [self._summary_to_dict(dict(r)) for r in rows]

    def _covered_batch_task_ids(self) -> set:
        covered = set()
        for r in self.conn.execute("SELECT tasks_json FROM summaries WHERE scope_kind='batch'").fetchall():
            try:
                for it in json.loads(r["tasks_json"] or "[]"):
                    if isinstance(it, dict) and it.get("task_id"):
                        covered.add(str(it["task_id"]))
            except Exception:
                pass
        return covered

    def _insert_summary(self, scope_kind: str, scope_id: str, items: list, title: str,
                        extra: dict | None = None, trigger_task_id: str | None = None,
                        project_id: str = DEFAULT_PROJECT_ID, actor: str = "system"):
        """INSERT OR IGNORE 去重；返回 (summary_dict, created_bool)。"""
        self._ensure_summary_extra_columns()
        sid = "SUM-" + uuid.uuid4().hex[:12]
        md = self._render_summary_markdown(scope_kind, scope_id, items, title, extra)
        now = now_iso()
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO summaries(id,scope_kind,scope_id,project_id,title,markdown,tasks_json,items_json,created_at,updated_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (sid, scope_kind, scope_id, project_id or DEFAULT_PROJECT_ID, title, md, _dumps(items), _dumps(items), now, now),
        )
        if cur.rowcount <= 0:
            return None, False
        self.conn.commit()
        row = self.conn.execute(
            "SELECT * FROM summaries WHERE scope_kind=? AND scope_id=?", (scope_kind, scope_id)).fetchone()
        summary = self._summary_to_dict(dict(row))
        self.emit("plan.summarized", task_id=trigger_task_id,
                  plan_id=(scope_id if scope_kind == "plan" else None), actor=actor,
                  payload={"scope_kind": scope_kind, "scope_id": scope_id, "project_id": project_id or DEFAULT_PROJECT_ID,
                           "title": title, "task_count": len(items), "task_ids": [i["task_id"] for i in items]})
        return summary, True

    def summarize_plan(self, plan_id: str, force: bool = False, actor: str = "user",
                       trigger_task_id: str | None = None) -> dict:
        """按需生成（或 force=True 强制重算更新）同草案结项总结。

        - 按 (scope_kind='plan', scope_id=plan_id) 唯一去重；
        - 幂等（force=False 且已存在）：直接返回 {"summary": 已有, "created": False}，不重写也不重复发 SSE；
        - 首次生成：返回 {"summary": 新建, "created": True} 并推送 plan.summarized；
        - 强制重算（force=True 且已存在）：更新 markdown / items_json(tasks_json) / updated_at，
          返回 {"summary": 更新后, "created": False} 并推送 plan.summarized；
        - 草案尚无任何任务：抛 WorkbenchError(409)；草案不存在：抛 WorkbenchError(404)。
        """
        pid = str(plan_id or "").strip()
        with self.lock:
            plan = self._plan_row(pid)
            if not plan:
                raise WorkbenchError("plan not found: %s" % pid, 404)
            rows = self.conn.execute(
                "SELECT * FROM tasks WHERE plan_id=? ORDER BY created_at ASC, id ASC", (pid,)
            ).fetchall()
            if not rows:
                raise WorkbenchError("plan has no tasks to summarize: %s" % pid, 409)
            existing = self.conn.execute(
                "SELECT * FROM summaries WHERE scope_kind='plan' AND scope_id=?", (pid,)
            ).fetchone()
            if existing is not None and not force:
                return {"summary": self._summary_to_dict(dict(existing)), "created": False}

            items = self._summarize_tasks([dict(r) for r in rows])
            statuses = [r["status"] for r in rows]
            n_done = sum(1 for s in statuses if s == "done")
            n_skip = sum(1 for s in statuses if s == "skipped")
            n_cancel = sum(1 for s in statuses if s == "cancelled")
            goal = str(plan.get("goal") or "").strip() or pid
            goal_flat = " ".join(goal.split())
            title = "同草案结项 · %s · %s" % (goal_flat, pid)
            extra = {
                "方案目标": goal_flat,
                "草案原始 goal": goal_flat,
                "任务完成统计": "done=%d / skipped=%d / cancelled=%d（终态合计 %d 项，子任务总数 %d）" % (
                    n_done, n_skip, n_cancel, n_done + n_skip + n_cancel, len(statuses)),
            }
            proj_id = plan.get("project_id") or DEFAULT_PROJECT_ID

            if existing is None:
                s, created = self._insert_summary(
                    "plan", pid, items, title, extra=extra,
                    trigger_task_id=trigger_task_id, project_id=proj_id, actor=actor)
                return {"summary": s, "created": bool(created)}

            self._ensure_summary_extra_columns()
            md = self._render_summary_markdown("plan", pid, items, title, extra)
            now = now_iso()
            self.conn.execute(
                "UPDATE summaries SET title=?, markdown=?, tasks_json=?, items_json=?, updated_at=? "
                "WHERE scope_kind='plan' AND scope_id=?",
                (title, md, _dumps(items), _dumps(items), now, pid),
            )
            self.conn.commit()
            row = self.conn.execute(
                "SELECT * FROM summaries WHERE scope_kind='plan' AND scope_id=?", (pid,)
            ).fetchone()
            s = self._summary_to_dict(dict(row))
            self.emit("plan.summarized", task_id=trigger_task_id, plan_id=pid, actor=actor,
                      payload={"scope_kind": "plan", "scope_id": pid, "project_id": proj_id,
                               "title": title, "task_count": len(items),
                               "task_ids": [i["task_id"] for i in items], "forced": True})
            return {"summary": s, "created": False}

    def _maybe_summarize(self, done_task_id: str):
        """终态统一钩子：plan 全终态（done/skipped/cancelled 且 ≥1 done）→ plan 总结（若为 auto_remediate 方案并自动放行原失败源任务）；无 plan_id 批次全清 → batch 总结。幂等。"""
        created_summary = None
        unblock_source_id = None
        try:
            with self.lock:
                t = self._task_row(done_task_id)
                if not t:
                    return
                plan_id = t.get("plan_id")
                if plan_id:
                    if t["status"] not in TERMINAL:
                        return
                elif not _dep_satisfied(t["status"]):
                    return
                if t["status"] == "done":
                    try:
                        self._auto_capture_project_memory(t)
                    except Exception:
                        pass
                proj_id = t.get("project_id") or DEFAULT_PROJECT_ID
                if plan_id:
                    rows = self.conn.execute(
                        "SELECT * FROM tasks WHERE plan_id=? ORDER BY created_at ASC, id ASC",
                        (plan_id,)).fetchall()
                    statuses = [r["status"] for r in rows]
                    has_resolved = ("done" in statuses) or any(
                        r["status"] == "skipped" and str(r["reason"] or "").startswith("resolved_by_remediate:")
                        for r in rows
                    )
                    if rows and all(s in TERMINAL for s in statuses) and has_resolved:
                        res = self.summarize_plan(plan_id, force=False, actor="system",
                                                  trigger_task_id=done_task_id)
                        if res.get("created") and res.get("summary"):
                            created_summary = res["summary"]
                        # 自动补救方案全部验收收口后，自动放行原失败/打回源任务以解锁下游 DAG
                        p_row = self._plan_row(plan_id)
                        if p_row and str(p_row.get("source") or "") == "auto_remediate":
                            src_id = str(p_row.get("source_task_id") or "").strip()
                            src = self._task_row(src_id) if src_id else None
                            if src and src["status"] in ("failed", "rejected", "needs_review"):
                                now = now_iso()
                                old_st = src["status"]
                                reason = "resolved_by_remediate: %s" % plan_id
                                self.conn.execute(
                                    "UPDATE tasks SET status='skipped', reason=?, updated_at=? WHERE id=?",
                                    (reason, now, src_id),
                                )
                                src_att = int(src.get("current_attempt") or 0)
                                if src_att > 0 and self._attempt_row(src_id, src_att):
                                    self.conn.execute(
                                        "UPDATE attempts SET state='skipped', updated_at=? WHERE task_id=? AND attempt_no=? "
                                        "AND state IN ('needs_review','failed','rejected')",
                                        (now, src_id, src_att),
                                    )
                                self.conn.commit()
                                self.emit("task.recovered", task_id=src_id, attempt_no=src_att, plan_id=plan_id, actor="system",
                                          payload={"action": "auto_remediate_unblock", "note": reason,
                                                   "from_status": old_st, "to_status": "skipped"})
                                self.emit("task.skipped", task_id=src_id, attempt_no=src_att, plan_id=plan_id, actor="system",
                                          payload={"note": reason, "from_status": old_st, "remediate_plan_id": plan_id})
                                self.emit("remediate.source_unblocked", task_id=src_id, plan_id=plan_id, actor="system",
                                          payload={"source_task_id": src_id, "remediate_plan_id": plan_id,
                                                   "from_status": old_st, "trigger_task_id": done_task_id})
                                unblock_source_id = src_id
                else:
                    # 无 plan_id：该项目内无在途任务才聚合本项目本批新完成的任务
                    active = self.conn.execute(
                        "SELECT COUNT(*) AS n FROM tasks WHERE project_id=? AND status IN "
                        "('queued','blocked','dispatching','running','needs_review')", (proj_id,)).fetchone()["n"]
                    if not active:
                        covered = self._covered_batch_task_ids()
                        rows = self.conn.execute(
                            "SELECT * FROM tasks WHERE project_id=? AND (plan_id IS NULL OR plan_id='') AND status='done' "
                            "ORDER BY created_at ASC, id ASC", (proj_id,)).fetchall()
                        fresh = [dict(r) for r in rows if r["id"] not in covered]
                        if fresh:
                            joined = "|".join(sorted(str(r["id"]) for r in fresh))
                            scope_id = "batch-" + hashlib.sha256(joined.encode("utf-8")).hexdigest()[:12]
                            s, created = self._insert_summary("batch", scope_id, self._summarize_tasks(fresh),
                                                              "批次结项 · %s" % scope_id, trigger_task_id=done_task_id,
                                                              project_id=proj_id)
                            if created and s:
                                created_summary = s
            if unblock_source_id:
                try:
                    self._unblock_dependents(unblock_source_id)
                except Exception:
                    pass
                try:
                    self._maybe_summarize(unblock_source_id)
                except Exception:
                    pass
            if created_summary is not None:
                push_mode = self.get_summary_push().get("mode", "off")
                if push_mode in ("coordinator", "agent-1", "both"):
                    delay_s = 1.5 if push_mode in ("coordinator", "both") else 0.2
                    threading.Thread(
                        target=self._deliver_summary_push,
                        args=(created_summary, push_mode, "system", delay_s),
                        daemon=True,
                    ).start()
        except Exception:
            traceback.print_exc()

    # ------------------------------------------------------------------ plans
    def _validate_plan_items(self, raw_items) -> tuple:
        """返回 (normalized_items, errors)。校验：数量上限 / schema / assignee / acceptance 非空 / deps 存在 / 无环。"""
        errors = []
        if not isinstance(raw_items, list):
            return [], ["tasks must be a list"]
        if len(raw_items) == 0:
            return [], ["tasks must not be empty"]
        if len(raw_items) > MAX_PLAN_TASKS:
            errors.append("too many tasks: %d > %d" % (len(raw_items), MAX_PLAN_TASKS))
        items = []
        seen = set()
        for idx, it in enumerate(raw_items):
            if not isinstance(it, dict):
                errors.append("item[%d]: must be an object" % idx)
                continue
            temp_id = str(it.get("temp_id") or ("t%d" % (idx + 1))).strip()
            if not temp_id:
                errors.append("item[%d]: empty temp_id" % idx)
                continue
            if temp_id in seen:
                errors.append("duplicate temp_id: %s" % temp_id)
                continue
            seen.add(temp_id)
            title = str(it.get("title") or "").strip()
            if not title:
                errors.append("%s: title is required" % temp_id)
            brief = str(it.get("brief") or "")
            try:
                acceptance = normalize_acceptance(it.get("acceptance"))
            except WorkbenchError as e:
                acceptance = []
                errors.append("%s: %s" % (temp_id, e.message))
            if not acceptance:
                errors.append("%s: acceptance must be non-empty" % temp_id)
            assignee = str(it.get("assignee") or "").strip()
            if not self.is_allowed_assignee(assignee):
                errors.append("%s: invalid assignee %r (allowed: %s or @capability)" % (temp_id, assignee, sorted(self.allowed_assignees())))
            deps = it.get("deps") or []
            if not isinstance(deps, list):
                errors.append("%s: deps must be a list" % temp_id)
                deps = []
            deps = [str(d).strip() for d in deps if str(d).strip()]
            try:
                priority = int(it.get("priority") or 0)
            except Exception:
                errors.append("%s: priority must be an integer" % temp_id)
                priority = 0
            try:
                locks = normalize_locks(it.get("locks"))
            except WorkbenchError as e:
                locks = []
                errors.append("%s: %s" % (temp_id, e.message))
            try:
                contracts = self._normalize_task_contracts(it.get("contracts"))
            except WorkbenchError as e:
                contracts = {}
                errors.append("%s: %s" % (temp_id, e.message))
            items.append({
                "temp_id": temp_id,
                "title": title,
                "brief": brief,
                "acceptance": acceptance,
                "assignee": assignee,
                "deps": deps,
                "priority": priority,
                "locks": locks,
                "contracts": contracts,
            })
        by_id = {it["temp_id"]: it for it in items}
        for it in items:
            for d in it["deps"]:
                if d == it["temp_id"]:
                    errors.append("%s: depends on itself" % it["temp_id"])
                elif d not in by_id:
                    errors.append("%s: unknown dep %s" % (it["temp_id"], d))
        # cycle detection
        color = {tid: 0 for tid in by_id}

        def dfs(tid, stack):
            color[tid] = 1
            stack.append(tid)
            for d in by_id[tid]["deps"]:
                if d not in by_id:
                    continue
                if color[d] == 1:
                    cyc = stack[stack.index(d):] + [d] if d in stack else [tid, d]
                    errors.append("dependency cycle: %s" % " -> ".join(cyc))
                elif color[d] == 0:
                    dfs(d, stack)
            stack.pop()
            color[tid] = 2

        for tid in list(by_id.keys()):
            if color[tid] == 0:
                dfs(tid, [])
        return items, errors

    # ------------------------------------------------------------------ coordinator helpers (phase D)
    def _board_snapshot(self, project_id: str | None = None) -> dict:
        """给协调者的任务板快照（任务板为唯一真相源，切换指挥官可无损接手）。"""
        with self.lock:
            if project_id and project_id != "all":
                rows = [dict(r) for r in self.conn.execute(
                    "SELECT * FROM tasks WHERE project_id=? ORDER BY created_at ASC, id ASC", (project_id,)).fetchall()]
            else:
                rows = [dict(r) for r in self.conn.execute(
                    "SELECT * FROM tasks ORDER BY created_at ASC, id ASC").fetchall()]
        tasks = []
        for r in rows:
            try:
                acc = json.loads(r.get("acceptance") or "[]")
            except Exception:
                acc = []
            try:
                deps = json.loads(r.get("deps") or "[]")
            except Exception:
                deps = []
            try:
                locks = json.loads(r.get("locks_json") or "[]")
            except Exception:
                locks = []
            try:
                contracts = json.loads(r.get("contracts_json") or "{}")
            except Exception:
                contracts = {}
            tasks.append({
                "id": r["id"], "title": r["title"], "brief": r.get("brief") or "",
                "acceptance": acc, "assignee": r.get("assignee") or "", "deps": deps, "locks": locks,
                "contracts": contracts if isinstance(contracts, dict) else {},
                "open_contract_goals_count": len(self._latest_contract_goals(r["id"])),
                "priority": r.get("priority") or 0, "status": r["status"],
                "current_attempt": r.get("current_attempt") or 0, "plan_id": r.get("plan_id"),
            })
        agents = {}
        for aid in self._agent_order:
            d = self._agent_defs.get(aid) or {}
            ad = self.adapters.get(aid)
            agents[aid] = {"id": aid, "name": d.get("name") or aid,
                           "channel": getattr(ad, "channel", ""),
                           "mode": d.get("mode") or "builtin",
                           "builtin": bool(d.get("builtin")),
                           "capabilities": list(d.get("capabilities") or [])}
        snap = {"tasks": tasks, "agents": agents}
        if project_id and project_id != "all" and project_id in self._project_defs:
            p = self._project_defs[project_id]
            snap["project"] = {"id": p["id"], "name": p["name"], "root_dir": p["root_dir"]}
            try:
                mem_snip = wb_memory.build_commander_memory_snippet(p.get("root_dir") or "")
                if mem_snip:
                    snap["project_memory"] = mem_snip
            except Exception:
                pass
        return snap

    def _ingest_coordinator_result(self, coord_id: str, res) -> tuple:
        """把协调者返回归一化为 (state, items, errors, questions, summary, thread_id)。"""
        if not isinstance(res, dict):
            return ("invalid", [], ["coordinator returned invalid response (not an object)"], [], "", None)
        summary = str(res.get("summary") or "").strip()
        thread_id = res.get("thread_id") or None
        raw_tasks = res.get("tasks")
        raw_questions = res.get("questions")
        questions = []
        if isinstance(raw_questions, list):
            questions = [str(q).strip() for q in raw_questions if str(q).strip()]
        elif isinstance(raw_questions, str) and raw_questions.strip():
            questions = [raw_questions.strip()]
        tasks = raw_tasks if isinstance(raw_tasks, list) else []
        if tasks:
            items, errors = self._validate_plan_items(tasks)
            state = "invalid" if errors else "proposed"
            if not summary:
                summary = "%s 草案：%d 项任务" % (coord_id, len(items))
            return (state, items, errors, [], summary, thread_id)
        if questions:
            if not summary:
                summary = "%s 请求澄清：%d 个问题" % (coord_id, len(questions))
            return ("clarifying", [], [], questions, summary, thread_id)
        return ("invalid", [], ["coordinator returned no tasks and no questions"], [], summary, thread_id)

    def _coordinator_request(self, coord: dict, req: dict) -> dict:
        adapter = self._coord_adapter(coord)
        try:
            res = adapter.plan(req)
        except CoordinatorError as e:
            raise WorkbenchError("coordinator_error: %s" % e.message, 502,
                                 {"coordinator_id": coord.get("id"), "detail": e.detail})
        except Exception as e:
            raise WorkbenchError("coordinator_error: %s" % e, 502, {"coordinator_id": coord.get("id")})
        if not isinstance(res, dict):
            raise WorkbenchError("coordinator returned invalid response", 502,
                                 {"coordinator_id": coord.get("id")})
        return res

    def _format_attachments_block(self, attachments) -> str:
        if not isinstance(attachments, list) or not attachments:
            return ""
        udir = self._uploads_dir().resolve()
        lines = []
        for idx, a in enumerate(attachments[:20], 1):
            if not isinstance(a, dict):
                continue
            resolved_path = ""
            uid = str(a.get("id") or "").strip()
            if uid:
                try:
                    resolved_path = str(self.get_upload_path(uid))
                except WorkbenchError:
                    continue
            else:
                raw_path = str(a.get("path") or "").strip()
                if not raw_path:
                    continue
                try:
                    cand = Path(raw_path).resolve()
                    if os.path.commonpath([str(udir), str(cand)]) != str(udir) or not cand.is_file():
                        continue
                    resolved_path = str(cand)
                except (ValueError, OSError):
                    continue
            clean_path = re.sub(r"[\x00-\x1f\x7f]+", " ", resolved_path).strip()
            raw_name = str(a.get("name") or os.path.basename(clean_path) or f"attachment-{idx}")
            clean_name = re.sub(r"[\x00-\x1f\x7f]+", " ", raw_name).strip()[:120] or f"attachment-{idx}"
            if not clean_path:
                continue
            ext = os.path.splitext(clean_path)[1].lower()
            is_img = bool(a.get("is_image")) and ext != ".svg"
            kind = "图片" if is_img else "文件"
            try:
                sz = int(a.get("size") or 0)
            except Exception:
                sz = 0
            sz_txt = (f"{sz / 1048576:.2f} MB" if sz >= 1048576 else (f"{sz / 1024:.1f} KB" if sz >= 1024 else f"{sz} B")) if sz > 0 else ""
            lines.append(f"{idx}) [{kind}] {clean_name}" + (f" ({sz_txt})" if sz_txt else "") + f" -> {clean_path}")
        if not lines:
            return ""
        return (
            "\n\n【操作员附带的本地附件（请直接读取以下绝对路径；若拆解方案请将路径透传给下游执行者）】\n"
            + "\n".join(lines)
        )

    def request_plan(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        attachments = body.get("attachments") if isinstance(body.get("attachments"), list) else []
        goal = str(body.get("goal") or "").strip()
        if not goal and attachments:
            goal = "请结合我上传的附件制定执行方案"
        if not goal:
            raise WorkbenchError("goal is required", 400)
        att_block = self._format_attachments_block(attachments)
        goal_for_coord = goal + att_block if att_block else goal
        project_id = self._resolve_project_id(body.get("project_id"), allow_all=False)
        coord_id = str(body.get("coordinator_id") or self.get_active_coordinator_id())
        with self.lock:
            coord = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (coord_id,)).fetchone()
            if not coord:
                raise WorkbenchError("coordinator not found: %s" % coord_id, 404)
            coord = dict(coord)
        if not coord.get("enabled"):
            raise WorkbenchError("coordinator disabled: %s" % coord_id, 503,
                                 {"coordinator_id": coord_id, "enabled": False})
        health = self._coordinator_health(coord, fresh=True)
        if not health.get("ok"):
            raise WorkbenchError("coordinator unavailable: %s" % coord_id, 503,
                                 {"coordinator_id": coord_id, "health": health})
        if coord.get("kind") == "manual":
            with self.lock:
                pid = self._next_ids("P", "plans", 1)[0]
                now = now_iso()
                created_by = "user"
                summary = str(body.get("summary") or "")
                thread_id = body.get("thread_id")
                tasks = body.get("tasks")
                if tasks is None or (isinstance(tasks, list) and len(tasks) == 0):
                    state = "clarifying"
                    items = []
                    errors = []
                    questions = ["manual 协调者：请在 tasks 中给出草案任务列表（可用 POST /api/plans/%s/clarify 提交）" % pid]
                    self.conn.execute(
                        "INSERT INTO plans(id,goal,state,coordinator_id,created_by,summary,items,questions,errors,task_map,thread_id,project_id,created_at,updated_at) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (pid, goal, state, coord_id, created_by, summary, _dumps(items), _dumps(questions), _dumps(errors), "{}", thread_id, project_id, now, now),
                    )
                    self.conn.commit()
                    self.emit("plan.clarifying", plan_id=pid, coordinator_id=coord_id, actor=actor,
                              payload={"goal": goal, "questions": questions})
                    return self.get_plan(pid)
                if not isinstance(tasks, list):
                    raise WorkbenchError("tasks must be a list", 400)
                items, errors = self._validate_plan_items(tasks)
                state = "invalid" if errors else "proposed"
                if not summary:
                    summary = "manual 草案：%d 项任务" % len(items)
                self.conn.execute(
                    "INSERT INTO plans(id,goal,state,coordinator_id,created_by,summary,items,questions,errors,task_map,thread_id,project_id,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, goal, state, coord_id, created_by, summary, _dumps(items), "[]", _dumps(errors), "{}", thread_id, project_id, now, now),
                )
                self.conn.commit()
                if errors:
                    self.emit("plan.invalid", plan_id=pid, coordinator_id=coord_id, actor=actor,
                              payload={"goal": goal, "errors": errors})
                else:
                    self.emit("plan.proposed", plan_id=pid, coordinator_id=coord_id, actor=actor,
                              payload={"goal": goal, "summary": summary, "items": len(items),
                                       "temp_ids": [it["temp_id"] for it in items]})
                return self.get_plan(pid)

        # 外部最高指挥官（http-json / openai-compatible / antigravity-sdk ...）
        req = {
            "protocol": COORDINATOR_PROTOCOL,
            "goal": goal_for_coord,
            "attachments": attachments,
            "thread_id": body.get("thread_id"),
            "clarifications": body.get("clarifications"),
            "board": self._board_snapshot(project_id=project_id),
            "constraints": self._dynamic_constraints(body.get("constraints")),
        }
        res = self._coordinator_request(coord, req)
        # 阶段 E：回复不是合法草案 → 按普通回复展示，不建 plan 行、不入队
        if isinstance(res, dict) and res.get("plain_reply"):
            plain = str(res.get("plain_reply") or "")
            self.emit("plan.plain_reply", coordinator_id=coord_id, actor=actor,
                      payload={"goal": goal, "reply": plain[:64000], "chars": len(plain)})
            return {"id": None, "state": "plain_reply", "reply": plain, "goal": goal,
                    "coordinator_id": coord_id, "coordinator_name": coord.get("name") or coord_id,
                    "thread_id": res.get("thread_id")}
        state, items, errors, questions, summary, thread_id = self._ingest_coordinator_result(coord_id, res)
        if not summary:
            summary = str(body.get("summary") or "")
        thread_id = thread_id or body.get("thread_id")
        with self.lock:
            pid = self._next_ids("P", "plans", 1)[0]
            now = now_iso()
            created_by = "coordinator:%s" % coord_id
            self.conn.execute(
                "INSERT INTO plans(id,goal,state,coordinator_id,created_by,summary,items,questions,errors,task_map,thread_id,project_id,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (pid, goal, state, coord_id, created_by, summary, _dumps(items), _dumps(questions),
                 _dumps(errors), "{}", thread_id, project_id, now, now),
            )
            self.conn.commit()
            if state == "clarifying":
                self.emit("plan.clarifying", plan_id=pid, coordinator_id=coord_id, actor=actor,
                          payload={"goal": goal, "questions": questions, "thread_id": thread_id})
            elif state == "invalid":
                self.emit("plan.invalid", plan_id=pid, coordinator_id=coord_id, actor=actor,
                          payload={"goal": goal, "errors": errors})
            else:
                self.emit("plan.proposed", plan_id=pid, coordinator_id=coord_id, actor=actor,
                          payload={"goal": goal, "summary": summary, "items": len(items),
                                   "temp_ids": [it["temp_id"] for it in items], "thread_id": thread_id})
            return self.get_plan(pid)

    def clarify_plan(self, plan_id: str, body: dict, actor: str = "user") -> dict:
        body = body or {}
        with self.lock:
            row = self._plan_row(plan_id)
            if not row:
                raise WorkbenchError("plan not found: %s" % plan_id, 404)
            if row["state"] not in ("clarifying", "invalid"):
                raise WorkbenchError("plan not in clarifying/invalid (state=%s)" % row["state"], 409)
            row = dict(row)
            coord = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (row["coordinator_id"],)).fetchone()
        if row["coordinator_id"] == "manual":
            with self.lock:
                if "tasks" in body and body.get("tasks") is not None:
                    tasks = body["tasks"]
                    if not isinstance(tasks, list) or not tasks:
                        raise WorkbenchError("tasks must be a non-empty list", 400)
                else:
                    tasks = json.loads(row["items"] or "[]")
                    if not tasks:
                        raise WorkbenchError("tasks required", 400)
                items, errors = self._validate_plan_items(tasks)
                state = "invalid" if errors else "proposed"
                now = now_iso()
                summary = str(body.get("summary") or row["summary"] or ("manual 草案：%d 项任务" % len(items)))
                self.conn.execute(
                    "UPDATE plans SET state=?, items=?, errors=?, questions='[]', summary=?, updated_at=? WHERE id=?",
                    (state, _dumps(items), _dumps(errors), summary, now, plan_id),
                )
                self.conn.commit()
                if errors:
                    self.emit("plan.invalid", plan_id=plan_id, coordinator_id=row["coordinator_id"], actor=actor,
                              payload={"errors": errors})
                else:
                    self.emit("plan.proposed", plan_id=plan_id, coordinator_id=row["coordinator_id"], actor=actor,
                              payload={"summary": summary, "items": len(items),
                                       "temp_ids": [it["temp_id"] for it in items]})
                return self.get_plan(plan_id)

        # 外部指挥官：携 thread_id + 澄清回答续接 /plan
        if not coord:
            raise WorkbenchError("coordinator not found: %s" % row["coordinator_id"], 404)
        coord = dict(coord)
        if not coord.get("enabled"):
            raise WorkbenchError("coordinator disabled: %s" % coord["id"], 503,
                                 {"coordinator_id": coord["id"], "enabled": False})
        answers = body.get("answers")
        if answers is None:
            answers = body.get("clarifications")
        if answers is None and "reply" in body:
            answers = body.get("reply")
        if answers is None and "message" in body:
            answers = body.get("message")
        if isinstance(answers, str):
            answers = [answers] if answers.strip() else []
        if not isinstance(answers, list) or not [a for a in answers if str(a).strip()]:
            raise WorkbenchError("answers (or clarifications) is required", 400)
        try:
            prev_questions = json.loads(row.get("questions") or "[]")
        except Exception:
            prev_questions = []
        req = {
            "protocol": COORDINATOR_PROTOCOL,
            "goal": row["goal"],
            "thread_id": row["thread_id"] or body.get("thread_id"),
            "clarifications": answers,
            "previous_questions": prev_questions,
            "previous_summary": row.get("summary") or "",
            "board": self._board_snapshot(project_id=row.get("project_id")),
            "constraints": self._dynamic_constraints(body.get("constraints")),
        }
        res = self._coordinator_request(coord, req)
        if isinstance(res, dict) and res.get("plain_reply"):
            plain = str(res.get("plain_reply") or "")
            self.emit("plan.plain_reply", plan_id=plan_id, coordinator_id=coord["id"], actor=actor,
                      payload={"reply": plain[:64000], "chars": len(plain), "from": "clarify"})
            return {"id": plan_id, "state": "plain_reply", "reply": plain,
                    "coordinator_id": coord["id"],
                    "thread_id": row.get("thread_id") or body.get("thread_id")}
        state, items, errors, questions, summary, thread_id = self._ingest_coordinator_result(coord["id"], res)
        thread_id = thread_id or row.get("thread_id")
        with self.lock:
            cur = self._plan_row(plan_id)
            if not cur or cur["state"] not in ("clarifying", "invalid"):
                raise WorkbenchError("plan state changed: %s" % ((cur or {}).get("state")), 409)
            now = now_iso()
            self.conn.execute(
                "UPDATE plans SET state=?, items=?, errors=?, questions=?, summary=?, thread_id=?, updated_at=? WHERE id=?",
                (state, _dumps(items), _dumps(errors), _dumps(questions), summary or row.get("summary") or "",
                 thread_id, now, plan_id),
            )
            self.conn.commit()
            if state == "clarifying":
                self.emit("plan.clarifying", plan_id=plan_id, coordinator_id=coord["id"], actor=actor,
                          payload={"questions": questions, "thread_id": thread_id})
            elif state == "invalid":
                self.emit("plan.invalid", plan_id=plan_id, coordinator_id=coord["id"], actor=actor,
                          payload={"errors": errors})
            else:
                self.emit("plan.proposed", plan_id=plan_id, coordinator_id=coord["id"], actor=actor,
                          payload={"summary": summary, "items": len(items),
                                   "temp_ids": [it["temp_id"] for it in items], "thread_id": thread_id})
            return self.get_plan(plan_id)

    # ------------------------------------------------------------------ chat (phase E)
    def chat(self, body: dict, actor: str = "user") -> dict:
        """普通对话：调当前（或指定）协调者的 chat()，只回文本，绝不建卡入队。"""
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        text = str(body.get("message") or body.get("text") or body.get("prompt") or "").strip()
        if not text:
            msgs = body.get("messages") or []
            for m in (reversed(msgs) if isinstance(msgs, list) else []):
                if isinstance(m, dict) and m.get("role") == "user":
                    c = m.get("content")
                    if isinstance(c, str):
                        text = c.strip()
                    elif isinstance(c, list):
                        parts = [str(p.get("text") or "") for p in c
                                 if isinstance(p, dict) and p.get("type") in ("text", "input_text")]
                        text = "".join(parts).strip()
                    break
        attachments = body.get("attachments") if isinstance(body.get("attachments"), list) else []
        if not text and attachments:
            text = "请查看我上传的附件并处理"
        if not text:
            raise WorkbenchError("message is required", 400)
        att_block = self._format_attachments_block(attachments)
        text_for_coord = text + att_block if att_block else text
        coord_id = str(body.get("coordinator_id") or self.get_active_coordinator_id())
        with self.lock:
            coord = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (coord_id,)).fetchone()
            if not coord:
                raise WorkbenchError("coordinator not found: %s" % coord_id, 404)
            coord = dict(coord)
        if not coord.get("enabled"):
            raise WorkbenchError("coordinator disabled: %s" % coord_id, 503,
                                 {"coordinator_id": coord_id, "enabled": False})
        health = self._coordinator_health(coord, fresh=True)
        if not health.get("ok"):
            raise WorkbenchError("coordinator unavailable: %s" % coord_id, 503,
                                 {"coordinator_id": coord_id, "health": health})
        adapter = self._coord_adapter(coord)
        req = {"message": text_for_coord, "attachments": attachments, "thread_id": body.get("thread_id"), "coordinator_id": coord_id,
               "messages": body.get("messages")}
        try:
            res = adapter.chat(req)
        except CoordinatorError as e:
            status = 409 if e.detail == "busy" else 502
            raise WorkbenchError("coordinator_chat_error: %s" % e.message, status,
                                 {"coordinator_id": coord_id, "detail": e.detail})
        except Exception as e:
            raise WorkbenchError("coordinator_chat_error: %s" % e, 502, {"coordinator_id": coord_id})
        if not isinstance(res, dict):
            raise WorkbenchError("coordinator returned invalid chat response", 502,
                                 {"coordinator_id": coord_id})
        reply = str(res.get("reply") or "")
        if not body.get("silent"):
            self.emit("chat.reply", coordinator_id=coord_id, actor=actor,
                      payload={"goal": text[:200], "reply_chars": len(reply), "reply_head": reply[:200]})
        return {"reply": reply, "coordinator_id": coord_id,
                "coordinator_name": coord.get("name") or coord_id,
                "thread_id": res.get("thread_id") or body.get("thread_id"),
                "meta": res.get("meta") or {}}

    def preflight_plan(self, plan_id: str, body: dict | None = None, actor: str = "user") -> dict:
        """T-20261223-001（v4 P0）：方案确认前预检（只读，不建任务）。

        返回 {parallel_layers, critical_path_len, offline_assignees, lock_serializations, warnings}。
        body 可选 selected / overrides（与 confirm 同形），便于前端按当前勾选/改派实时预检。
        """
        body = body if isinstance(body, dict) else {}
        with self.lock:
            row = self._plan_row(plan_id)
            if not row:
                raise WorkbenchError("plan not found: %s" % plan_id, 404)
            items = json.loads(row["items"] or "[]")
        selected = body.get("selected")
        if isinstance(selected, list) and selected:
            sset = {str(x) for x in selected}
            items = [it for it in items if isinstance(it, dict) and str(it.get("temp_id")) in sset]
        overrides = body.get("overrides") if isinstance(body.get("overrides"), dict) else {}
        work = []
        for it in items:
            if not isinstance(it, dict) or not it.get("temp_id"):
                continue
            it = dict(it)
            ov = overrides.get(it["temp_id"]) or {}
            if isinstance(ov, dict):
                for k in ("title", "assignee", "deps", "locks", "contracts"):
                    if k in ov:
                        it[k] = ov[k]
            work.append(it)
        order = [str(it["temp_id"]) for it in work]
        ids = set(order)
        deps_map = {}
        for it in work:
            tid = str(it["temp_id"])
            deps = it.get("deps") or []
            if not isinstance(deps, list):
                deps = []
            deps_map[tid] = [str(d) for d in deps if str(d) in ids and str(d) != tid]

        warnings = []
        # 拓扑分层（Kahn）：parallel_layers = 可并行执行的批次
        layers = []
        done = set()
        remaining = set(order)
        while remaining:
            layer = [tid for tid in order if tid in remaining and all(d in done for d in deps_map.get(tid, []))]
            if not layer:
                cyc = sorted(remaining)
                layers.append(cyc)
                warnings.append("依赖存在环，无法拓扑分层：%s" % ", ".join(cyc))
                break
            layers.append(layer)
            done.update(layer)
            remaining.difference_update(layer)
        depth = {}
        for layer in layers:
            for tid in layer:
                ds = [depth.get(d, 0) for d in deps_map.get(tid, [])]
                depth[tid] = 1 + (max(ds) if ds else 0)
        critical_path_len = max(depth.values()) if depth else 0

        # 离线执行者（直接 agent id 或 @capability 能力池）
        offline = []
        for it in work:
            tid = str(it["temp_id"])
            a = resolve_legacy_agent_id(str(it.get("assignee") or "").strip())
            if not a:
                warnings.append("任务 %s 未分配执行者（待分配）" % tid)
                continue
            if a.startswith("@"):
                cands = self._capability_candidates(a[1:])
                online = [c for c in cands if self._agent_health(c).get("ok")]
                if not cands:
                    if a not in offline:
                        offline.append(a)
                    warnings.append("能力池 %s 没有匹配的已注册 Agent（任务 %s）" % (a, tid))
                elif not online:
                    if a not in offline:
                        offline.append(a)
                    warnings.append("能力池 %s 当前无在线 Agent（候选：%s；任务 %s）" % (a, ", ".join(cands), tid))
            else:
                if a not in self.adapters:
                    if a not in offline:
                        offline.append(a)
                    warnings.append("执行者 %s 未注册（任务 %s）" % (a, tid))
                elif not self._agent_health(a).get("ok"):
                    if a not in offline:
                        offline.append(a)
                    warnings.append("执行者 %s 当前离线（任务 %s）" % (a, tid))

        # 路径锁串行化（两两冲突）
        lock_serializations = []
        for i in range(len(work)):
            for j in range(i + 1, len(work)):
                a, b = work[i], work[j]
                la = a.get("locks") or []
                lb = b.get("locks") or []
                if isinstance(la, str):
                    la = [la]
                if isinstance(lb, str):
                    lb = [lb]
                la = [normalize_lock_path(p) for p in la]
                lb = [normalize_lock_path(p) for p in lb]
                la = [p for p in la if p]
                lb = [p for p in lb if p]
                pairs = []
                for pa in la:
                    for pb in lb:
                        if lock_paths_conflict(pa, pb):
                            pair = [pa, pb]
                            if pair not in pairs:
                                pairs.append(pair)
                if pairs:
                    ta, tb = str(a["temp_id"]), str(b["temp_id"])
                    lock_serializations.append({"tasks": [ta, tb], "locks": pairs})
                    warnings.append("任务 %s 与 %s 路径锁冲突，将串行执行" % (ta, tb))

        return {
            "ok": True,
            "plan_id": plan_id,
            "plan_state": row["state"],
            "task_count": len(work),
            "parallel_layers": layers,
            "critical_path_len": critical_path_len,
            "offline_assignees": offline,
            "lock_serializations": lock_serializations,
            "warnings": warnings,
        }

    def confirm_plan(self, plan_id: str, body: dict, actor: str = "user") -> dict:
        """确认闸：校验勾选子集的依赖闭包 → 建卡入队。协调者无任何派发接口，只有这里能建卡。"""
        body = body or {}
        with self.lock:
            row = self._plan_row(plan_id)
            if not row:
                raise WorkbenchError("plan not found: %s" % plan_id, 404)
            if row["state"] != "proposed":
                raise WorkbenchError("plan not in proposed (state=%s)" % row["state"], 409)
            items = json.loads(row["items"] or "[]")
            by_temp = {it["temp_id"]: it for it in items}
            all_ids = [it["temp_id"] for it in items]
            selected = body.get("selected")
            if selected is None:
                selected = all_ids
            if not isinstance(selected, list) or not selected:
                raise WorkbenchError("selected must be a non-empty list", 400)
            sel = []
            for s in selected:
                s = str(s).strip()
                if s not in by_temp:
                    raise WorkbenchError("unknown temp_id in selected: %s" % s, 400)
                if s not in sel:
                    sel.append(s)
            sel_set = set(sel)
            overrides = body.get("overrides") or {}
            if not isinstance(overrides, dict):
                raise WorkbenchError("overrides must be an object", 400)
            work = {}
            for tid in sel:
                it = dict(by_temp[tid])
                it["deps"] = list(it.get("deps") or [])
                ov = overrides.get(tid) or {}
                if not isinstance(ov, dict):
                    raise WorkbenchError("override for %s must be an object" % tid, 400)
                for k in ("title", "brief", "acceptance", "assignee", "deps", "priority", "locks", "contracts"):
                    if k in ov:
                        it[k] = ov[k]
                work[tid] = it
            # detach_deps: "t2" → 解除 t2 对未勾选上游的全部依赖；"t2:t1"/"t2>t1" → 单对；{"task":"t2","dep":"t1"}
            detach = body.get("detach_deps") or []
            if not isinstance(detach, list):
                raise WorkbenchError("detach_deps must be a list", 400)
            detach_pairs = set()
            for d in detach:
                if isinstance(d, str):
                    d = d.strip()
                    if ":" in d or ">" in d:
                        a, b = re.split(r"[:>]", d, 1)
                        detach_pairs.add((a.strip(), b.strip()))
                    else:
                        if d not in work:
                            raise WorkbenchError("detach_deps refers to unselected/unknown task: %s" % d, 400)
                        for dep in work[d].get("deps") or []:
                            if str(dep) not in sel_set:
                                detach_pairs.add((d, str(dep)))
                elif isinstance(d, dict):
                    a = str(d.get("task") or "").strip()
                    b = str(d.get("dep") or "").strip()
                    if not a or not b:
                        raise WorkbenchError("detach_deps object needs task and dep", 400)
                    detach_pairs.add((a, b))
                else:
                    raise WorkbenchError("bad detach_deps item", 400)
            for a, b in detach_pairs:
                if a in work:
                    work[a]["deps"] = [x for x in (work[a].get("deps") or []) if str(x) != b]
            # 依赖闭包强校验：下游勾选而上游未勾选且未显式解除依赖 → 409
            violations = []
            for tid in sel:
                deps = work[tid].get("deps") or []
                if not isinstance(deps, list):
                    raise WorkbenchError("override deps for %s must be a list" % tid, 400)
                for dep in deps:
                    dep = str(dep)
                    if dep not in sel_set:
                        violations.append({"task": tid, "missing_dep": dep})
            if violations:
                raise WorkbenchError(
                    "dependency_closure_violation", 409,
                    {"violations": violations, "selected": sel,
                     "hint": "取消下游勾选，或在 detach_deps 中显式解除依赖"},
                )
            norm_items, errors = self._validate_plan_items([work[t] for t in sel])
            if errors:
                raise WorkbenchError("plan validation failed", 400, {"errors": errors})
            now = now_iso()
            plan_project_id = row.get("project_id") or DEFAULT_PROJECT_ID
            proj_def = self._project_defs.get(plan_project_id) or {}
            def_preset = str(proj_def.get("default_contract_preset") or "").strip()
            real_ids = self._next_ids("T", "tasks", len(norm_items))
            id_map = {it["temp_id"]: real_ids[i] for i, it in enumerate(norm_items)}
            created = []
            for it in norm_items:
                real_id = id_map[it["temp_id"]]
                real_deps = [id_map[str(d)] for d in it["deps"]]
                status = "blocked" if real_deps else "queued"
                resolved_locks = self._resolve_locks_for_project(it["locks"], plan_project_id)
                it["locks"] = resolved_locks
                c_spec = it.get("contracts") or {}
                if not c_spec and def_preset and def_preset in self._contract_defs:
                    c_spec = {"preset_id": def_preset, "from_project_default": True}
                    it["contracts"] = c_spec
                self.conn.execute(
                    "INSERT INTO tasks(id,title,brief,acceptance,locks_json,contracts_json,assignee,deps,priority,status,created_by,plan_id,project_id,current_attempt,reason,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (real_id, it["title"], it["brief"], _dumps(it["acceptance"]), _dumps(resolved_locks),
                     _dumps(c_spec), it["assignee"],
                     _dumps(real_deps), it["priority"], status, row["created_by"], plan_id, plan_project_id, 0, None, now, now),
                )
                created.append((real_id, status, real_deps, it))
            self.conn.execute(
                "UPDATE plans SET state='approved', task_map=?, confirmed_at=?, updated_at=? WHERE id=?",
                (_dumps(id_map), now, now, plan_id),
            )
            self.conn.commit()
            self.emit("plan.confirmed", plan_id=plan_id, coordinator_id=row["coordinator_id"], actor=actor,
                      payload={"selected": sel, "task_map": id_map,
                               "detached": sorted("%s>%s" % (a, b) for a, b in detach_pairs)})
            for real_id, status, real_deps, it in created:
                self.emit("task.created", task_id=real_id, plan_id=plan_id, actor=actor,
                          payload={"title": it["title"], "assignee": it["assignee"], "deps": real_deps,
                                   "locks": it["locks"], "contracts": it.get("contracts") or {},
                                   "status": status, "temp_id": it["temp_id"]})
                if status == "blocked":
                    self.emit("task.blocked", task_id=real_id, plan_id=plan_id, actor=actor,
                              payload={"deps": real_deps})
            return {"plan": self.get_plan(plan_id), "tasks": [self.get_task(c[0]) for c in created]}

    def reject_plan(self, plan_id: str, body: dict | None = None, actor: str = "user") -> dict:
        body = body or {}
        with self.lock:
            row = self._plan_row(plan_id)
            if not row:
                raise WorkbenchError("plan not found: %s" % plan_id, 404)
            if row["state"] not in ("proposed", "clarifying", "invalid"):
                raise WorkbenchError("plan cannot be rejected in state %s" % row["state"], 409)
            now = now_iso()
            reason = str(body.get("reason") or "")
            self.conn.execute(
                "UPDATE plans SET state='rejected', reason=?, rejected_at=?, updated_at=? WHERE id=?",
                (reason, now, now, plan_id),
            )
            self.conn.commit()
            self.emit("plan.rejected", plan_id=plan_id, coordinator_id=row["coordinator_id"], actor=actor,
                      payload={"reason": reason})
            return self.get_plan(plan_id)

    # ------------------------------------------------------------------ coordinators
    def get_active_coordinator_id(self) -> str:
        with self.lock:
            return self._meta_get("active_coordinator") or "manual"

    def _coord_adapter(self, row: dict):
        cfg_raw = row.get("config") or "{}"
        key = "%s|%s|%s" % (row.get("id") or "", row.get("kind") or "", cfg_raw)
        a = self._coord_adapters.get(key)
        if a is None:
            a = make_coordinator(row)
            self._coord_adapters[key] = a
        return a

    def _submit_bg_probe(self, key: str, fn):
        with self._probe_inflight_lock:
            if key in self._probe_inflight:
                return
            self._probe_inflight.add(key)
        def _run():
            try:
                fn()
            except Exception:
                pass
            finally:
                with self._probe_inflight_lock:
                    self._probe_inflight.discard(key)
        try:
            self._probe_pool.submit(_run)
        except Exception:
            with self._probe_inflight_lock:
                self._probe_inflight.discard(key)

    def _coordinator_health(self, row: dict, fresh: bool = False) -> dict:
        kind = row.get("kind")
        if kind == "manual":
            return {"ok": True, "latency_ms": 0, "detail": "manual mode", "implemented": True}
        cid = row.get("id") or ""
        cfg_sig = "%s|%s|%s" % (kind, row.get("config") or "", row.get("enabled"))
        now = time.monotonic()
        if not fresh:
            cached = self._coord_health_cache.get(cid)
            if cached and cached[1] == cfg_sig:
                if cached[0] > now:
                    return cached[2]
                if now - cached[0] < 30.0:
                    self._submit_bg_probe("coord:" + cid, lambda r=dict(row): self._coordinator_health(r, fresh=True))
                    return cached[2]
        try:
            adapter = self._coord_adapter(row)
            h = adapter.health()
            if not isinstance(h, dict):
                h = {"ok": False, "latency_ms": 0, "detail": "bad health result", "implemented": True}
        except Exception as e:
            h = {"ok": False, "latency_ms": 0, "detail": "health error: %s" % e, "implemented": True}
        self._coord_health_cache[cid] = (time.monotonic() + 3.0, cfg_sig, h)
        return h

    def _coord_public(self, row: dict) -> dict:
        try:
            state = json.loads(row.get("state") or "{}")
        except Exception:
            state = {}
        try:
            config = json.loads(row.get("config") or "{}")
        except Exception:
            config = {}
        return {
            "id": row["id"],
            "kind": row["kind"],
            "name": row["name"],
            "enabled": bool(row["enabled"]),
            "config": config,
            "state": state,
            "health": self._coordinator_health(row),
        }

    def get_coordinators(self) -> dict:
        with self.lock:
            rows = [dict(r) for r in self.conn.execute("SELECT * FROM coordinators ORDER BY rowid ASC").fetchall()]
            active = self.get_active_coordinator_id()
        return {"active": active, "coordinators": [self._coord_public(r) for r in rows]}

    def coordinator_status(self, coord_id: str | None = None) -> dict:
        with self.lock:
            cid = coord_id or self.get_active_coordinator_id()
            r = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (cid,)).fetchone()
            active = self.get_active_coordinator_id()
            row = dict(r) if r else None
        if not row:
            return {"active": active, "id": cid, "ok": False, "detail": "coordinator not found"}
        pub = self._coord_public(row)
        out = {"active": active}
        out.update(pub)
        out["ok"] = pub["health"]["ok"]
        return out

    def set_active_coordinator(self, body: dict, actor: str = "user") -> dict:
        body = body or {}
        cid = str(body.get("id") or body.get("coordinator_id") or "").strip()
        if not cid:
            raise WorkbenchError("id is required", 400)
        with self.lock:
            r = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (cid,)).fetchone()
            if not r:
                raise WorkbenchError("coordinator not found: %s" % cid, 404)
            row = dict(r)
            old = self.get_active_coordinator_id()
            self._meta_set("active_coordinator", cid)
            try:
                cfg = json.loads(self.coordinators_path.read_text(encoding="utf-8"))
                cfg["active"] = cid
                self._write_coordinators_json(cfg)
            except Exception:
                pass
        pub = self._coord_public(row)
        self.emit("coordinator.switched", coordinator_id=cid, actor=actor,
                  payload={"from": old, "to": cid, "health": pub["health"]})
        return {"active": cid, "coordinator": pub}

    def update_coordinator(self, coord_id: str, body: dict, actor: str = "user") -> dict:
        """热更新协调者档案（name / enabled / config / kind），同时落库与 coordinators.json。"""
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        with self.lock:
            r = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (coord_id,)).fetchone()
            if not r:
                raise WorkbenchError("coordinator not found: %s" % coord_id, 404)
            row = dict(r)
            name = str(body.get("name") or row["name"])
            enabled = int(bool(body["enabled"])) if "enabled" in body else int(row["enabled"])
            kind = str(body.get("kind") or row["kind"])
            try:
                config = json.loads(row.get("config") or "{}")
            except Exception:
                config = {}
            if "config" in body:
                if not isinstance(body["config"], dict):
                    raise WorkbenchError("config must be an object", 400)
                config.update(body["config"])
            now = now_iso()
            self.conn.execute(
                "UPDATE coordinators SET kind=?, name=?, enabled=?, config=?, updated_at=? WHERE id=?",
                (kind, name, enabled, _dumps(config), now, coord_id),
            )
            self.conn.commit()
            self._coord_health_cache.pop(coord_id, None)
            try:
                cfg = json.loads(self.coordinators_path.read_text(encoding="utf-8"))
                for c in cfg.get("coordinators") or []:
                    if c.get("id") == coord_id:
                        c["kind"] = kind
                        c["name"] = name
                        c["enabled"] = bool(enabled)
                        c["config"] = config
                self._write_coordinators_json(cfg)
            except Exception:
                pass
            row2 = dict(self.conn.execute("SELECT * FROM coordinators WHERE id=?", (coord_id,)).fetchone())
        pub = self._coord_public(row2)
        self.emit("coordinator.updated", coordinator_id=coord_id, actor=actor,
                  payload={"enabled": bool(enabled), "fields": sorted(body.keys())})
        return {"active": self.get_active_coordinator_id(), "coordinator": pub}

    # ------------------------------------------------------------------ auto-remediate (T-20261226-001)
    def get_remediate_settings(self) -> dict:
        """读取自动补救设置（meta 表持久化：mode / max_remediate_rounds，默认 draft / 2）。"""
        with self.lock:
            mode = str(self._meta_get("remediate_mode") or DEFAULT_REMEDIATE_MODE).strip().lower()
            raw_rounds = self._meta_get("max_remediate_rounds")
        if mode not in REMEDIATE_MODES:
            mode = DEFAULT_REMEDIATE_MODE
        try:
            rounds = int(raw_rounds) if raw_rounds is not None and str(raw_rounds).strip() != "" else DEFAULT_MAX_REMEDIATE_ROUNDS
        except Exception:
            rounds = DEFAULT_MAX_REMEDIATE_ROUNDS
        rounds = max(0, min(MAX_REMEDIATE_ROUNDS_CAP, rounds))
        return {"mode": mode, "max_remediate_rounds": rounds}

    def set_remediate_settings(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        old = self.get_remediate_settings()
        mode = str(body.get("mode") or old["mode"]).strip().lower()
        if mode not in REMEDIATE_MODES:
            raise WorkbenchError("invalid remediate mode: %r (allowed: %s)" % (mode, list(REMEDIATE_MODES)), 400)
        if "max_remediate_rounds" in body and body.get("max_remediate_rounds") is not None:
            try:
                rounds = int(body["max_remediate_rounds"])
            except Exception:
                raise WorkbenchError("max_remediate_rounds must be an integer", 400)
            if rounds < 0 or rounds > MAX_REMEDIATE_ROUNDS_CAP:
                raise WorkbenchError("max_remediate_rounds out of range 0..%d" % MAX_REMEDIATE_ROUNDS_CAP, 400)
        else:
            rounds = old["max_remediate_rounds"]
        with self.lock:
            self._meta_set("remediate_mode", mode)
            self._meta_set("max_remediate_rounds", str(rounds))
        new = self.get_remediate_settings()
        self.emit("remediate.settings.changed", actor=str(actor or "user"), payload={"from": old, "to": new})
        return new

    @staticmethod
    def _is_readonly_test_task(task) -> bool:
        """只读测试任务判定：无路径锁，且挂载 qa_tdd_verification_safe / readonly_probe 契约，或标题/说明属只读测试/回归/E2E。"""
        if not isinstance(task, dict):
            return False
        locks = task.get("locks")
        if locks is None and "locks_json" in task:
            try:
                locks = json.loads(task.get("locks_json") or "[]")
            except Exception:
                locks = []
        if isinstance(locks, str):
            locks = [locks] if locks.strip() else []
        if not isinstance(locks, (list, tuple)):
            locks = []
        if any(str(p or "").strip() for p in locks):
            return False
        spec = task.get("contracts")
        if spec is None and "contracts_json" in task:
            try:
                spec = json.loads(task.get("contracts_json") or "{}")
            except Exception:
                spec = {}
        if isinstance(spec, str):
            try:
                spec = json.loads(spec)
            except Exception:
                spec = {}
        spec = spec if isinstance(spec, dict) else {}
        preset = str(spec.get("preset_id") or "").strip().lower()
        if preset in REMEDIATE_READONLY_PRESETS:
            return True
        text = ("%s %s" % (str(task.get("title") or ""), str(task.get("brief") or ""))).lower()
        for kw in ("只读测试", "只读核验", "只读探测", "只读回归", "只读对账", "回归测试", "端到端测试", "e2e", "readonly", "read-only", "read_only", "readonly_probe"):
            if kw in text:
                return True
        return False

    def _remediate_chain_root(self, row) -> str:
        """定位同一根任务链的 root_task_id：若任务属于 auto_remediate 补救方案，沿用该方案记录的根任务。"""
        if not isinstance(row, dict):
            return ""
        pid = row.get("plan_id")
        if pid:
            with self.lock:
                p = self._plan_row(pid)
            if p and str(p.get("source") or "") == "auto_remediate" and p.get("root_task_id"):
                return str(p["root_task_id"])
        return str(row.get("id") or "")

    def _remediate_used_rounds(self, root_task_id: str) -> int:
        """同一根任务链已累计消耗的补救轮次（按已创建的 auto_remediate 方案最大轮次计）。"""
        if not root_task_id:
            return 0
        with self.lock:
            r = self.conn.execute(
                "SELECT MAX(remediate_round) AS m FROM plans WHERE source='auto_remediate' AND root_task_id=?",
                (root_task_id,),
            ).fetchone()
        try:
            return int(r["m"] or 0) if r else 0
        except Exception:
            return 0

    def _build_remediate_fault_context(self, task, attempt, root_cause="", notes="", checks=None, contract_checks=None) -> dict:
        """自动打包故障上下文：原任务书 + 失败回执/报错 + 契约与规则检查明细 + 评审 notes + 同草案上游改动路径。"""
        task = task if isinstance(task, dict) else {}
        attempt = attempt if isinstance(attempt, dict) else {}
        res = attempt.get("result") if isinstance(attempt.get("result"), dict) else {}
        raw_reply = str(res.get("raw_reply") or "")
        if len(raw_reply) > 3000:
            raw_reply = raw_reply[:3000] + "...(truncated)"
        summary = str(res.get("summary") or "")
        if len(summary) > 2000:
            summary = summary[:2000] + "...(truncated)"
        cchecks = contract_checks if isinstance(contract_checks, list) else []
        rchecks = checks if isinstance(checks, list) else []
        failed_contract = [c for c in cchecks if isinstance(c, dict) and c.get("ok") is False]
        failed_rules = [c for c in rchecks if isinstance(c, dict) and c.get("ok") is False]
        upstream = []
        pid = task.get("plan_id")
        try:
            with self.lock:
                if pid:
                    rows = [dict(r) for r in self.conn.execute(
                        "SELECT id,title,status,locks_json,assignee,plan_id FROM tasks "
                        "WHERE plan_id=? AND id<>? ORDER BY created_at ASC, id ASC",
                        (pid, task.get("id")),
                    ).fetchall()]
                else:
                    rows = []
                    for d in (task.get("deps") or []):
                        r = self._task_row(str(d))
                        if r:
                            rows.append({k: r.get(k) for k in ("id", "title", "status", "locks_json", "assignee", "plan_id")})
            for r in rows:
                try:
                    lk = json.loads(r.get("locks_json") or "[]")
                except Exception:
                    lk = []
                if lk or r.get("status") in ("done", "accepted"):
                    upstream.append({"task_id": r["id"], "title": r.get("title") or "",
                                     "status": r.get("status") or "", "assignee": r.get("assignee") or "",
                                     "changed_paths": lk})
        except Exception:
            upstream = []
        att_no = int(attempt.get("attempt_no") or 0) or 1
        rc = str(root_cause or "").strip() or str(notes or "").strip() or (
            "任务 %s 第 %d 轮未通过验收" % (task.get("id"), att_no))
        return {
            "task_id": task.get("id"),
            "attempt_no": att_no,
            "root_cause": rc[:400],
            "task": {
                "id": task.get("id"), "title": task.get("title") or "",
                "brief": str(task.get("brief") or "")[:4000],
                "acceptance": task.get("acceptance") or [],
                "contracts": task.get("contracts") or {},
                "locks": task.get("locks") or [],
                "assignee": task.get("assignee") or "",
                "project_id": task.get("project_id") or DEFAULT_PROJECT_ID,
                "plan_id": pid or "",
            },
            "failed_receipt": {
                "summary": summary, "raw_reply": raw_reply,
                "evidence": res.get("evidence") or [],
                "reason": task.get("reason") or "",
                "attempt_state": attempt.get("state") or "",
                "error": attempt.get("error") or "",
            },
            "failed_contract_checks": failed_contract,
            "failed_rule_checks": failed_rules,
            "contract_checks": cchecks,
            "rule_checks": rchecks,
            "review_notes": str(notes or "")[:1000],
            "upstream_changed_paths": upstream,
        }

    def _render_remediate_goal(self, ctx: dict, round_no: int) -> str:
        task = ctx.get("task") or {}
        fr = ctx.get("failed_receipt") or {}
        lines = [
            "【Auto-Remediate 自动补救 · 第 %d 轮】原任务 %s（第 %d 轮）未通过验收，请生成最小修复方案。"
            % (int(round_no), task.get("id"), int(ctx.get("attempt_no") or 1)),
            "根因摘要：%s" % (ctx.get("root_cause") or ""),
            "原任务标题：%s" % (task.get("title") or ""),
            "原任务说明：%s" % (task.get("brief") or "（无）"),
            "验收标准：%s" % json.dumps(task.get("acceptance") or [], ensure_ascii=False)[:1200],
            "挂载契约：%s" % json.dumps(task.get("contracts") or {}, ensure_ascii=False)[:800],
            "路径锁：%s" % json.dumps(task.get("locks") or [], ensure_ascii=False),
            "失败回执摘要：%s" % (fr.get("summary") or "（无）"),
            "失败回执原文（截断）：%s" % (fr.get("raw_reply") or "（无）"),
            "失败原因：%s" % (fr.get("reason") or "（无）"),
            "未通过的契约断言：%s" % json.dumps(
                [{k: c.get(k) for k in ("type", "detail", "target", "ok")} for c in (ctx.get("failed_contract_checks") or [])[:12]],
                ensure_ascii=False),
            "未通过的规则检查：%s" % json.dumps((ctx.get("failed_rule_checks") or [])[:12], ensure_ascii=False),
            "评审 notes：%s" % (ctx.get("review_notes") or "（无）"),
            "同草案上游改动路径：%s" % json.dumps((ctx.get("upstream_changed_paths") or [])[:12], ensure_ascii=False),
            "要求：只修复导致失败的产品/代码/契约缺陷，不修改既有契约断言与验收标准；"
            "输出可执行修复任务列表（tasks），每项给出 temp_id/title/brief/acceptance/assignee/locks/contracts。",
        ]
        return "\n".join(lines)

    @staticmethod
    def _remediate_preflight_blocked(pf) -> bool:
        """preflight 是否阻断自动派发：存在离线执行者 / 未分配执行者 / 依赖成环。"""
        if not isinstance(pf, dict):
            return True
        if not pf.get("ok", True):
            return True
        if pf.get("offline_assignees"):
            return True
        for w in (pf.get("warnings") or []):
            ws = str(w)
            if "环" in ws or "未分配执行者" in ws:
                return True
        return False

    def _create_remediate_plan(self, task: dict, ctx: dict, round_no: int, root_task_id: str, actor: str = "system") -> dict:
        """调用当前指挥官生成 source='auto_remediate' 的补救方案，并回写方案元数据。"""
        goal = self._render_remediate_goal(ctx, round_no)
        body = {
            "goal": goal,
            "project_id": task.get("project_id") or DEFAULT_PROJECT_ID,
            "constraints": {
                "auto_remediate": True,
                "source": "auto_remediate",
                "source_task_id": task.get("id"),
                "root_task_id": root_task_id,
                "remediate_round": int(round_no),
                "root_cause": ctx.get("root_cause") or "",
            },
        }
        plan = self.request_plan(body, actor=actor)
        if not isinstance(plan, dict) or not plan.get("id"):
            raise WorkbenchError("remediate plan not created", 502, {"result": plan})
        pid = plan["id"]
        now = now_iso()
        with self.lock:
            self.conn.execute(
                "UPDATE plans SET source='auto_remediate', source_task_id=?, root_task_id=?, remediate_round=?, "
                "remediate_attempt_no=?, root_cause=?, updated_at=? WHERE id=?",
                (task.get("id"), root_task_id, int(round_no), int(ctx.get("attempt_no") or 0),
                 str(ctx.get("root_cause") or "")[:400], now, pid),
            )
            self.conn.commit()
            plan = self._plan_to_dict(self._plan_row(pid))
        self.emit("remediate.plan.created", plan_id=pid, task_id=task.get("id"),
                  attempt_no=ctx.get("attempt_no"), actor=actor,
                  payload={"plan_state": plan.get("state"), "round": int(round_no),
                           "root_task_id": root_task_id, "source_task_id": task.get("id"),
                           "root_cause": str(ctx.get("root_cause") or "")[:400],
                           "items": len(plan.get("items") or []),
                           "questions": plan.get("questions") or [],
                           "coordinator_id": plan.get("coordinator_id")})
        return plan
