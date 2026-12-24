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


class TasksMixin:
    def create_task(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        title = str(body.get("title") or "").strip()
        if not title:
            raise WorkbenchError("title is required", 400)
        acceptance = normalize_acceptance(body.get("acceptance"))
        if not acceptance:
            raise WorkbenchError("acceptance must be a non-empty list", 400)
        assignee = resolve_legacy_agent_id(str(body.get("assignee") or "").strip())
        if not self.is_allowed_assignee(assignee):
            raise WorkbenchError("invalid assignee: %r (allowed: %s or @capability)" % (assignee, sorted(self.allowed_assignees())), 400)
        deps = body.get("deps") or []
        if not isinstance(deps, list):
            raise WorkbenchError("deps must be a list", 400)
        deps = [str(d).strip() for d in deps if str(d).strip()]
        project_id = self._resolve_project_id(body.get("project_id"), allow_all=False)
        locks = self._resolve_locks_for_project(body.get("locks"), project_id)
        raw_contracts = body.get("contracts")
        explicit_opt_out = isinstance(raw_contracts, dict) and (
            raw_contracts.get("disabled") is True
            or str(raw_contracts.get("preset_id") or "").strip().lower() == "none"
        )
        contracts = self._normalize_task_contracts(raw_contracts)
        if not contracts and not explicit_opt_out:
            proj = self._project_defs.get(project_id) or {}
            def_preset = str(proj.get("default_contract_preset") or "").strip()
            if def_preset and def_preset in self._contract_defs:
                contracts = {"preset_id": def_preset, "from_project_default": True}
            else:
                contracts = self._infer_default_contracts(locks)
        try:
            priority = int(body.get("priority") or 0)
        except Exception:
            raise WorkbenchError("priority must be an integer", 400)
        with self.lock:
            for d in deps:
                if d == "":
                    continue
                if not self._task_row(d):
                    raise WorkbenchError("unknown dep: %s" % d, 400)
            tid = self._next_ids("T", "tasks", 1)[0]
            now = now_iso()
            dep_states = [(d, (self._task_row(d) or {}).get("status")) for d in deps]
            pending = [d for d, s in dep_states if not _dep_satisfied(s)]
            blocked = bool(pending)
            status = "blocked" if blocked else "queued"
            created_by = str(body.get("created_by") or actor or "user")
            plan_id = body.get("plan_id")
            self.conn.execute(
                "INSERT INTO tasks(id,title,brief,acceptance,locks_json,contracts_json,assignee,deps,priority,status,created_by,plan_id,project_id,current_attempt,reason,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (tid, title, str(body.get("brief") or ""), _dumps(acceptance), _dumps(locks), _dumps(contracts), assignee, _dumps(deps),
                 priority, status, created_by, plan_id, project_id, 0, None, now, now),
            )
            self.conn.commit()
            self.emit("task.created", task_id=tid, plan_id=plan_id, actor=actor,
                      payload={"title": title, "assignee": assignee, "deps": deps, "locks": locks,
                               "contracts": contracts, "project_id": project_id, "status": status})
            if blocked:
                self.emit("task.blocked", task_id=tid, plan_id=plan_id, actor=actor,
                          payload={"deps": deps, "pending": pending})
            return self.get_task(tid)

    def patch_task(self, task_id: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            action = body.get("action")
            now = now_iso()
            if action == "cancel":
                if t["status"] in TERMINAL:
                    raise WorkbenchError("cannot cancel task in status %s" % t["status"], 409)
                self.conn.execute("UPDATE tasks SET status='cancelled', updated_at=? WHERE id=?", (now, task_id))
                self.conn.commit()
                self.emit("task.cancelled", task_id=task_id, attempt_no=t["current_attempt"], actor=actor,
                          payload={"from_status": t["status"]})
                return self.get_task(task_id)
            if action == "retry":
                if t["status"] != "failed":
                    raise WorkbenchError("retry only allowed from failed (current: %s)" % t["status"], 409)
                new_attempt = max(1, int(t["current_attempt"] or 0)) + 1
                deps = json.loads(t["deps"] or "[]")
                blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
                status = "blocked" if blocked else "queued"
                self.conn.execute(
                    "UPDATE tasks SET status=?, current_attempt=?, reason=NULL, updated_at=? WHERE id=?",
                    (status, new_attempt, now, task_id),
                )
                self.conn.commit()
                self.emit("task.retry", task_id=task_id, attempt_no=new_attempt, actor=actor,
                          payload={"from_status": "failed", "status": status, "reason": t["reason"]})
                return self.get_task(task_id)
            if action not in (None, ""):
                raise WorkbenchError("unknown action: %r (supported: cancel, retry)" % action, 400)

            if t["status"] in TERMINAL:
                raise WorkbenchError("task is terminal (%s); cannot modify" % t["status"], 409)

            updates: dict = {}
            if "title" in body:
                title = str(body["title"] or "").strip()
                if not title:
                    raise WorkbenchError("title must be non-empty", 400)
                updates["title"] = title
            if "brief" in body:
                updates["brief"] = str(body["brief"] or "")
            if "acceptance" in body:
                acc = normalize_acceptance(body["acceptance"])
                if not acc:
                    raise WorkbenchError("acceptance must be a non-empty list", 400)
                updates["acceptance"] = _dumps(acc)
            if "assignee" in body:
                if t["status"] not in ("blocked", "queued", "failed"):
                    raise WorkbenchError("assignee can only change in blocked/queued/failed (current: %s)" % t["status"], 409)
                assignee = str(body["assignee"] or "").strip()
                if not self.is_allowed_assignee(assignee):
                    raise WorkbenchError("invalid assignee: %r" % assignee, 400)
                updates["assignee"] = assignee
            if "priority" in body:
                try:
                    updates["priority"] = int(body["priority"])
                except Exception:
                    raise WorkbenchError("priority must be an integer", 400)
            if "deps" in body:
                if t["status"] not in ("blocked", "queued", "failed"):
                    raise WorkbenchError("deps can only change in blocked/queued/failed (current: %s)" % t["status"], 409)
                deps = body["deps"]
                if not isinstance(deps, list):
                    raise WorkbenchError("deps must be a list", 400)
                deps = [str(d).strip() for d in deps if str(d).strip()]
                for d in deps:
                    if d == task_id:
                        raise WorkbenchError("task cannot depend on itself", 400)
                    if not self._task_row(d):
                        raise WorkbenchError("unknown dep: %s" % d, 400)
                updates["deps"] = _dumps(deps)
            if "locks" in body:
                if t["status"] not in ("blocked", "queued", "failed"):
                    raise WorkbenchError("locks can only change in blocked/queued/failed (current: %s)" % t["status"], 409)
                updates["locks_json"] = _dumps(self._resolve_locks_for_project(body["locks"], t.get("project_id") or DEFAULT_PROJECT_ID))
            if "contracts" in body:
                updates["contracts_json"] = _dumps(self._normalize_task_contracts(body["contracts"]))
            if not updates:
                raise WorkbenchError("no updatable fields or action", 400)

            status_change = None
            if "deps" in updates and t["status"] in ("blocked", "queued"):
                deps = json.loads(updates["deps"])
                blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
                new_status = "blocked" if blocked else "queued"
                if new_status != t["status"]:
                    updates["status"] = new_status
                    status_change = (t["status"], new_status)
            updates["updated_at"] = now
            cols = ", ".join("%s=?" % k for k in updates)
            self.conn.execute("UPDATE tasks SET %s WHERE id=?" % cols, tuple(updates.values()) + (task_id,))
            self.conn.commit()
            self.emit("task.updated", task_id=task_id, actor=actor,
                      payload={"fields": sorted(k for k in updates if k != "updated_at")})
            if status_change:
                if status_change[1] == "blocked":
                    self.emit("task.blocked", task_id=task_id, actor=actor, payload={"deps": json.loads(updates["deps"])})
                else:
                    self.emit("task.unblocked", task_id=task_id, actor=actor, payload={"deps": json.loads(updates["deps"]), "manual": False})
            return self.get_task(task_id)

    def unblock_task(self, task_id: str, body: dict | None = None, actor: str = "user") -> dict:
        body = body or {}
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            if t["status"] != "blocked":
                raise WorkbenchError("unblock only for blocked tasks (current: %s)" % t["status"], 409)
            deps = json.loads(t["deps"] or "[]")
            remove = body.get("remove_deps")
            if remove is None:
                unresolved = [d for d in deps if not _dep_satisfied((self._task_row(d) or {}).get("status"))]
            else:
                if not isinstance(remove, list):
                    raise WorkbenchError("remove_deps must be a list", 400)
                rset = {str(x) for x in remove}
                unresolved = [d for d in deps if d in rset]
            if not unresolved:
                raise WorkbenchError("no unresolved deps to remove", 409)
            new_deps = [d for d in deps if d not in unresolved]
            still_blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in new_deps)
            new_status = "blocked" if still_blocked else "queued"
            now = now_iso()
            self.conn.execute(
                "UPDATE tasks SET deps=?, status=?, updated_at=? WHERE id=?",
                (_dumps(new_deps), new_status, now, task_id),
            )
            self.conn.commit()
            self.emit("task.unblocked", task_id=task_id, actor=actor,
                      payload={"removed_deps": unresolved, "remaining_deps": new_deps,
                               "status": new_status, "manual": True})
            return self.get_task(task_id)

    def recover_task(self, task_id: str, body: dict, actor: str = "user") -> dict:
        """T-20261223-001（v4 P0）：DAG 节点级自愈。

        action:
          - retry_with_note: 失败节点附带错误上下文与备注重跑（failed → queued/blocked，attempt+1）
          - reassign: 改派到另一个执行者（failed/blocked/queued → 重新入队或保持阻塞）
          - skip_unblock: 强制跳过该节点并解锁下游（→ skipped，依赖视为已满足，带审计）
        """
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        action = str(body.get("action") or "").strip().lower()
        if action not in ("retry_with_note", "reassign", "skip_unblock"):
            raise WorkbenchError("action must be one of retry_with_note | reassign | skip_unblock", 400)
        note = str(body.get("note") or body.get("notes") or "").strip()
        unblocked = []
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            status = t["status"]
            deps = json.loads(t["deps"] or "[]")
            if action == "retry_with_note":
                if status != "failed":
                    raise WorkbenchError("retry_with_note only allowed from failed (current: %s)" % status, 409)
                if not note:
                    raise WorkbenchError("note is required for retry_with_note", 400)
                new_attempt = max(1, int(t["current_attempt"] or 0)) + 1
                blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
                new_status = "blocked" if blocked else "queued"
                new_brief = (t["brief"] or "") + (
                    "\n\n【恢复备注】\n- 上一轮失败原因：%s\n- 恢复说明：%s" % (t["reason"] or "（无）", note))
                now = now_iso()
                self.conn.execute(
                    "UPDATE tasks SET status=?, current_attempt=?, reason=NULL, brief=?, updated_at=? WHERE id=?",
                    (new_status, new_attempt, new_brief, now, task_id))
                self.conn.commit()
                self.emit("task.recovered", task_id=task_id, attempt_no=new_attempt, actor=actor,
                          payload={"action": action, "note": note, "from_status": status,
                                   "to_status": new_status, "previous_reason": t["reason"]})
            elif action == "reassign":
                if status in ("dispatching", "running"):
                    raise WorkbenchError("cannot reassign while task is %s" % status, 409)
                if status in TERMINAL:
                    raise WorkbenchError("task is terminal (%s); cannot reassign" % status, 409)
                if status == "needs_review":
                    raise WorkbenchError("task is in needs_review; review it or reject before reassigning", 409)
                new_assignee = str(body.get("assignee") or "").strip()
                if not self.is_allowed_assignee(new_assignee):
                    raise WorkbenchError("invalid assignee: %r" % new_assignee, 400)
                if new_assignee == (t["assignee"] or ""):
                    raise WorkbenchError("assignee unchanged: %s" % new_assignee, 400)
                new_attempt = int(t["current_attempt"] or 0)
                if status == "failed":
                    new_attempt = max(1, new_attempt) + 1
                blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
                new_status = "blocked" if blocked else "queued"
                new_brief = t["brief"] or ""
                if note:
                    new_brief += "\n\n【改派备注】\n- 改派至：%s\n- 说明：%s" % (new_assignee, note)
                now = now_iso()
                self.conn.execute(
                    "UPDATE tasks SET assignee=?, status=?, current_attempt=?, reason=NULL, brief=?, updated_at=? WHERE id=?",
                    (new_assignee, new_status, new_attempt, new_brief, now, task_id))
                self.conn.commit()
                self.emit("task.recovered", task_id=task_id, attempt_no=new_attempt, actor=actor,
                          payload={"action": action, "note": note, "from_status": status,
                                   "to_status": new_status, "from_assignee": t["assignee"],
                                   "to_assignee": new_assignee})
            else:  # skip_unblock
                if status in ("dispatching", "running"):
                    raise WorkbenchError("cannot skip while task is %s" % status, 409)
                if status in TERMINAL:
                    raise WorkbenchError("task is terminal (%s); cannot skip" % status, 409)
                now = now_iso()
                reason = "skipped_by_recover" + (": " + note if note else "")
                self.conn.execute("UPDATE tasks SET status='skipped', reason=?, updated_at=? WHERE id=?",
                                  (reason, now, task_id))
                att_no = int(t["current_attempt"] or 0)
                if att_no > 0 and self._attempt_row(task_id, att_no):
                    self.conn.execute(
                        "UPDATE attempts SET state='skipped', updated_at=? WHERE task_id=? AND attempt_no=? "
                        "AND state IN ('dispatching','running','needs_review','failed','rejected','queued')",
                        (now, task_id, att_no))
                self.conn.commit()
                self.emit("task.recovered", task_id=task_id, attempt_no=att_no, actor=actor,
                          payload={"action": action, "note": note, "from_status": status,
                                   "to_status": "skipped"})
                self.emit("task.skipped", task_id=task_id, attempt_no=att_no, actor=actor,
                          payload={"note": note, "from_status": status})
        if action == "skip_unblock":
            unblocked = self._unblock_dependents(task_id)
            try:
                self._maybe_summarize(task_id)
            except Exception:
                pass
        return {"ok": True, "action": action, "note": note,
                "task": self.get_task(task_id), "unblocked": unblocked}

    def manual_receipt(self, task_id: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        summary = str(body.get("summary") or "").strip()
        raw_reply = str(body.get("raw_reply") or "")
        evidence = body.get("evidence") or []
        if isinstance(evidence, str):
            evidence = [evidence]
        if not isinstance(evidence, list):
            raise WorkbenchError("evidence must be a list", 400)
        evidence = [str(x).strip() for x in evidence if str(x).strip()]
        if not summary and not raw_reply.strip() and not evidence:
            raise WorkbenchError("manual receipt requires summary, raw_reply or evidence", 400)
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            if t["status"] not in ("running", "dispatching", "failed", "queued"):
                raise WorkbenchError("manual receipt not allowed in status %s" % t["status"], 409)
            now = now_iso()
            attempt_no = int(t["current_attempt"] or 0)
            if attempt_no <= 0:
                attempt_no = 1
            att = self._attempt_row(task_id, attempt_no)
            if not att:
                dispatch_id = "manual-" + uuid.uuid4().hex[:12]
                self.conn.execute(
                    "INSERT INTO attempts(task_id,attempt_no,dispatch_id,cursor_before,anchor,sent_at,state,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?)",
                    (task_id, attempt_no, dispatch_id, "", "", now, "running", now),
                )
            result = {
                "source": "manual",
                "summary": summary or (raw_reply.strip()[:4000] if raw_reply.strip() else "(manual evidence only)"),
                "raw_reply": raw_reply,
                "evidence": evidence,
                "received_at": now,
                "by": body.get("by") or actor,
            }
            self.conn.execute(
                "UPDATE attempts SET result=?, state='needs_review', updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(result), now, task_id, attempt_no),
            )
            self.conn.execute(
                "UPDATE tasks SET status='needs_review', current_attempt=?, updated_at=? WHERE id=?",
                (attempt_no, now, task_id),
            )
            self.conn.commit()
            self.emit("receipt.manual", task_id=task_id, attempt_no=attempt_no, actor=actor,
                      payload={"summary": result["summary"][:500], "evidence": evidence})
            self._queue_auto_review(task_id, attempt_no, "manual")
            return self.get_task(task_id)

    def review_task(self, task_id: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        decision = str(body.get("decision") or "").strip().lower()
        if decision not in ("accept", "reject"):
            raise WorkbenchError("decision must be 'accept' or 'reject'", 400)
        notes = str(body.get("notes") or "")
        by = str(body.get("by") or actor or "user")
        checks = body.get("checks")
        with self.lock:
            t = self._task_row(task_id)
            if not t:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            if t["status"] != "needs_review":
                raise WorkbenchError("task not in needs_review (current: %s)" % t["status"], 409)
            att = self._attempt_row(task_id, int(t["current_attempt"] or 0))
            if not att or not att.get("result"):
                raise WorkbenchError("latest attempt has no result", 409)
            attempt_no = att["attempt_no"]
            now = now_iso()
            review = {"decision": decision, "by": by, "at": now, "notes": notes}
            if checks is not None:
                review["checks"] = checks
            if decision == "accept":
                self.conn.execute(
                    "UPDATE attempts SET state='accepted', review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                    (_dumps(review), now, task_id, attempt_no),
                )
                self.conn.execute("UPDATE tasks SET status='accepted', updated_at=? WHERE id=?", (now, task_id))
                self.conn.commit()
                self.emit("review.done", task_id=task_id, attempt_no=attempt_no, actor=by,
                          payload={"decision": "accept", "notes": notes})
                self.conn.execute("UPDATE tasks SET status='done', updated_at=? WHERE id=?", (now, task_id))
                self.conn.commit()
                self.emit("task.done", task_id=task_id, attempt_no=attempt_no, actor=by, payload={})
                self._unblock_dependents(task_id)
                self._maybe_summarize(task_id)
                return {"task": self.get_task(task_id), "attempt": self._attempt_to_dict(self._attempt_row(task_id, attempt_no))}
            # reject → rejected → queued (attempt_no+1)
            self.conn.execute(
                "UPDATE attempts SET state='rejected', review=?, updated_at=? WHERE task_id=? AND attempt_no=?",
                (_dumps(review), now, task_id, attempt_no),
            )
            self.conn.execute("UPDATE tasks SET status='rejected', updated_at=? WHERE id=?", (now, task_id))
            self.conn.commit()
            self.emit("review.done", task_id=task_id, attempt_no=attempt_no, actor=by,
                      payload={"decision": "reject", "notes": notes})
            new_attempt = attempt_no + 1
            deps = json.loads(t["deps"] or "[]")
            blocked = any(not _dep_satisfied((self._task_row(d) or {}).get("status")) for d in deps)
            new_status = "blocked" if blocked else "queued"
            self.conn.execute(
                "UPDATE tasks SET status=?, current_attempt=?, updated_at=? WHERE id=?",
                (new_status, new_attempt, now, task_id),
            )
            self.conn.commit()
            self.emit("task.requeued", task_id=task_id, attempt_no=new_attempt, actor=by,
                      payload={"reason": "review_rejected", "status": new_status, "previous_attempt": attempt_no})
            return {"task": self.get_task(task_id), "attempt": self._attempt_to_dict(self._attempt_row(task_id, attempt_no))}

    # ------------------------------------------------------------------ scheduler pause & concurrency (T-20261222-009 + CLI P0)
    def _on_cli_log(self, task_id: str, dispatch_id: str, stream: str, line: str, ts: str):
        try:
            self.emit("task.log", task_id=task_id or None, actor="cli",
                      payload={"dispatch_id": dispatch_id, "stream": stream, "line": line, "ts": ts})
        except Exception:
            pass

    def get_task_logs(self, task_id: str, limit: int = 150) -> dict:
        t = self.get_task(task_id)
        atts = t.get("attempts") or []
        last = atts[-1] if atts else {}
        dispatch_id = str(last.get("dispatch_id") or "")
        aid = str(t.get("assignee") or "")
        adapter = self.adapters.get(aid)
        logs = []
        if adapter is not None and dispatch_id and hasattr(adapter, "get_logs"):
            try:
                logs = adapter.get_logs(dispatch_id, limit=limit)
            except Exception:
                logs = []
        return {
            "task_id": task_id,
            "dispatch_id": dispatch_id,
            "assignee": aid,
            "status": t.get("status"),
            "logs": logs,
        }

    def abort_task(self, task_id: str, actor: str = "user", reason: str = "") -> dict:
        reason_s = str(reason or "aborted by user").strip()[:300]
        with self.lock:
            row = self._task_row(task_id)
            if not row:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            if row["status"] not in ("running", "dispatching"):
                raise WorkbenchError("only running/dispatching task can be aborted (current: %s)" % row["status"], 409)
            aid = str(row["assignee"] or "")
            att = self.conn.execute(
                "SELECT * FROM attempts WHERE task_id=? ORDER BY attempt_no DESC LIMIT 1", (task_id,)
            ).fetchone()
            dispatch_id = str(att["dispatch_id"]) if att else ""
            att_id = att["id"] if att else None
            att_no = int(att["attempt_no"]) if att else 0
        adapter = self.adapters.get(aid)
        kill_info = {"killed": False}
        if adapter is not None and dispatch_id and hasattr(adapter, "abort"):
            try:
                kill_info = adapter.abort(dispatch_id, reason=reason_s)
            except Exception as e:
                kill_info = {"killed": False, "error": str(e)}
        now = now_iso()
        with self.lock:
            if att_id is not None:
                self.conn.execute(
                    "UPDATE attempts SET state='failed', error=?, finished_at=? WHERE id=?",
                    (reason_s, now, att_id),
                )
            self.conn.execute(
                "UPDATE tasks SET status='failed', updated_at=? WHERE id=?",
                (now, task_id),
            )
            self.conn.commit()
        self.emit("task.aborted", task_id=task_id, actor=str(actor or "user"),
                  payload={"attempt_no": att_no, "dispatch_id": dispatch_id, "reason": reason_s, "kill": kill_info})
        self.emit("task.failed", task_id=task_id, actor=str(actor or "user"),
                  payload={"attempt_no": att_no, "reason": reason_s})
        out = self.get_task(task_id)
        out["abort"] = kill_info
        return out

    def get_scheduler_state(self) -> dict:
        """读取全局调度暂停门控与最大并发上限（meta 表持久化）。"""
        with self.lock:
            raw = self._meta_get("scheduler_paused")
            actor = self._meta_get("scheduler_paused_by")
            updated_at = self._meta_get("scheduler_paused_at")
            raw_mc = self._meta_get("max_concurrent_running")
        paused = str(raw or "").strip().lower() in ("1", "true", "yes", "on")
        try:
            max_conc = int(raw_mc) if raw_mc is not None and str(raw_mc).strip() != "" else 4
        except Exception:
            max_conc = 4
        max_conc = max(0, min(16, max_conc))
        return {"paused": paused, "scheduler_paused": paused,
                "max_concurrent_running": max_conc,
                "actor": actor or "", "updated_at": updated_at or ""}

    def set_scheduler_settings(self, body: dict, actor: str = "user") -> dict:
        """同时支持热更新 paused 与 max_concurrent_running（兼容仅传 paused）。"""
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        has_paused = "paused" in body
        has_mc = "max_concurrent_running" in body
        if not has_paused and not has_mc:
            raise WorkbenchError("body must include 'paused' or 'max_concurrent_running'", 400)
        if has_paused:
            self.set_scheduler_paused(body.get("paused"), actor=actor)
        if has_mc:
            try:
                mc = int(body.get("max_concurrent_running"))
            except Exception:
                raise WorkbenchError("max_concurrent_running must be an integer (0..16)", 400)
            if mc < 0 or mc > 16:
                raise WorkbenchError("max_concurrent_running must be between 0 and 16", 400)
            now = now_iso()
            with self.lock:
                self._meta_set("max_concurrent_running", str(mc))
                self._meta_set("scheduler_paused_by", str(actor or "user"))
                self._meta_set("scheduler_paused_at", now)
            self.emit("scheduler.state.changed", actor=str(actor or "user"),
                      payload={"max_concurrent_running": mc, "actor": str(actor or "user"), "updated_at": now})
        return self.get_scheduler_state()

    def set_scheduler_paused(self, paused, actor: str = "user") -> dict:
        """设置全局暂停/恢复调度；暂停只拦 queued 派发，poll/review 照常。"""
        if isinstance(paused, str):
            low = paused.strip().lower()
            if low in ("1", "true", "yes", "on"):
                paused = True
            elif low in ("0", "false", "no", "off"):
                paused = False
            else:
                raise WorkbenchError("paused must be a boolean", 400)
        if not isinstance(paused, bool):
            raise WorkbenchError("paused must be a boolean", 400)
        old = self.get_scheduler_state()
        now = now_iso()
        with self.lock:
            self._meta_set("scheduler_paused", "true" if paused else "false")
            self._meta_set("scheduler_paused_by", str(actor or "user"))
            self._meta_set("scheduler_paused_at", now)
        new = self.get_scheduler_state()
        self.emit("scheduler.state.changed", actor=str(actor or "user"),
                  payload={"paused": paused, "from": old["paused"], "to": paused,
                           "actor": str(actor or "user"), "updated_at": now})
        return new

    # ------------------------------------------------------------------ auto review (T-20261221-004)
    def get_review_mode(self) -> dict:
        """读取自动验收设置（meta 表持久化，默认 manual）。"""
        with self.lock:
            mode = str(self._meta_get("review_mode") or DEFAULT_REVIEW_MODE)
            raw_max = self._meta_get("max_auto_retries")
        if mode not in REVIEW_MODES:
            mode = DEFAULT_REVIEW_MODE
        try:
            max_retries = int(raw_max) if raw_max is not None else DEFAULT_MAX_AUTO_RETRIES
        except Exception:
            max_retries = DEFAULT_MAX_AUTO_RETRIES
        max_retries = max(0, min(MAX_AUTO_RETRIES_CAP, max_retries))
        return {"mode": mode, "max_auto_retries": max_retries}

    def set_review_mode(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        old = self.get_review_mode()
        mode = str(body.get("mode") or old["mode"]).strip().lower()
        if mode not in REVIEW_MODES:
            raise WorkbenchError("invalid review mode: %r (allowed: %s)" % (mode, list(REVIEW_MODES)), 400)
        if "max_auto_retries" in body and body.get("max_auto_retries") is not None:
            try:
                max_retries = int(body["max_auto_retries"])
            except Exception:
                raise WorkbenchError("max_auto_retries must be an integer", 400)
            if max_retries < 0 or max_retries > MAX_AUTO_RETRIES_CAP:
                raise WorkbenchError("max_auto_retries out of range 0..%d" % MAX_AUTO_RETRIES_CAP, 400)
        else:
            max_retries = old["max_auto_retries"]
        with self.lock:
            self._meta_set("review_mode", mode)
            self._meta_set("max_auto_retries", str(max_retries))
        new = self.get_review_mode()
        self.emit("review.mode.changed", actor=actor,
                  payload={"from": old, "to": new})
        if mode in ("rule", "coordinator"):
            with self.lock:
                pending = self.conn.execute(
                    "SELECT id, current_attempt FROM tasks WHERE status='needs_review' ORDER BY id"
                ).fetchall()
            for row in pending:
                self._queue_auto_review(row["id"], int(row["current_attempt"] or 1), source="mode_switch")
        return new

    # ------------------------------------------------------------------ summary push
    def get_summary_push(self) -> dict:
        """读取结项战报自动推送设置（meta 持久化：off / coordinator / nizi / both，默认 off，仅在工作台内展示）。"""
        allowed = ("off", "coordinator", "agent-1", "both")
        with self.lock:
            mode = str(self._meta_get("summary_push_mode") or "off").strip().lower()
        if mode not in allowed:
            mode = "off"
        return {"mode": mode, "targets": list(allowed)}

    def set_summary_push(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        allowed = ("off", "coordinator", "agent-1", "both")
        old = self.get_summary_push()
        mode = str(body.get("mode") or old["mode"]).strip().lower()
        if mode not in allowed:
            raise WorkbenchError("invalid summary push mode: %r (allowed: %s)" % (mode, list(allowed)), 400)
        with self.lock:
            self._meta_set("summary_push_mode", mode)
        new = self.get_summary_push()
        self.emit("settings.summary_push.updated", actor=actor, payload={"from": old, "to": new})
        return new

    def _format_summary_push_text(self, summary: dict, compact: bool = False) -> str:
        title = str(summary.get("title") or "工作台结项总结")
        tasks = summary.get("tasks") or []
        if compact:
            items_txt = "；".join(
                "%s(%s)" % (t.get("task_id") or "", str(t.get("title") or "")[:24])
                for t in tasks[:6]
            )
            extra = (" 等共 %d 项" % len(tasks)) if len(tasks) > 6 else (" 共 %d 项" % len(tasks))
            return "【工作台结项播报 · 仅同步完成结果，无需执行新任务，回复收到即可】%s（%s）：%s" % (
                title, extra.strip(), items_txt or str(summary.get("markdown") or "")[:200]
            )
        md = str(summary.get("markdown") or "").strip()
        return "【工作台结项播报 · 仅作完成结果通知，无需执行任务或调用工具，简短回复「收到」即可】\n" + md

    def _deliver_summary_push(self, summary: dict, mode: str, actor: str = "system", delay_s: float = 0.0) -> dict:
        if delay_s and delay_s > 0:
            time.sleep(delay_s)
        targets = []
        if mode in ("coordinator", "both"):
            targets.append("coordinator")
        if mode in ("agent-1", "both"):
            targets.append("agent-1")
        results = {}
        if "coordinator" in targets:
            coord = None
            try:
                with self.lock:
                    cid = self.get_active_coordinator_id()
                    row = self.conn.execute("SELECT * FROM coordinators WHERE id=?", (cid,)).fetchone()
                    if row:
                        coord = dict(row)
            except sqlite3.ProgrammingError:
                return {"summary_id": summary.get("id"), "mode": mode, "ok": False, "error": "db_closed"}
            if not coord or not coord.get("enabled"):
                results["coordinator"] = {"ok": False, "error": "active coordinator disabled or missing"}
            elif coord.get("kind") == "manual":
                results["coordinator"] = {"ok": False, "error": "active coordinator is manual mode"}
            else:
                try:
                    adapter = self._coord_adapter(coord)
                    res = adapter.chat({"message": self._format_summary_push_text(summary, compact=False)})
                    results["coordinator"] = {
                        "ok": True, "coordinator_id": coord["id"],
                        "reply_head": str((res or {}).get("reply") or "")[:120],
                    }
                except Exception as e:
                    results["coordinator"] = {"ok": False, "coordinator_id": coord["id"], "error": str(e)[:240]}
        if "agent-1" in targets:
            nizi = self.adapters.get("agent-1")
            if nizi is None:
                results["agent-1"] = {"ok": False, "error": "nizi adapter not registered"}
            elif hasattr(nizi, "send_notice"):
                did = "wb-sum-%s-%s" % (summary.get("id") or "test", uuid.uuid4().hex[:6])
                try:
                    r = nizi.send_notice(self._format_summary_push_text(summary, compact=True), did)
                    results["agent-1"] = {"ok": bool(r.get("ok")), "status": r.get("status"), "error": r.get("error")}
                except Exception as e:
                    results["agent-1"] = {"ok": False, "error": str(e)[:240]}
            else:
                results["agent-1"] = {"ok": False, "error": "nizi adapter does not support send_notice"}
        overall_ok = bool(results) and all(bool(v.get("ok")) for v in results.values())
        payload = {
            "summary_id": summary.get("id"),
            "scope_kind": summary.get("scope_kind"),
            "scope_id": summary.get("scope_id"),
            "title": summary.get("title"),
            "mode": mode,
            "ok": overall_ok,
            "results": results,
        }
        self.emit("summary.pushed", plan_id=(summary.get("scope_id") if summary.get("scope_kind") == "plan" else None),
                  actor=actor, payload=payload)
        return payload

    def push_summary(self, summary_id: str | None = None, mode: str | None = None,
                     actor: str = "user", is_test: bool = False) -> dict:
        cfg = self.get_summary_push()
        eff_mode = str(mode or cfg["mode"]).strip().lower()
        if eff_mode == "off":
            raise WorkbenchError("summary push is off; please select coordinator / nizi / both first", 400)
        if eff_mode not in ("coordinator", "agent-1", "both"):
            raise WorkbenchError("invalid summary push mode: %r" % eff_mode, 400)
        summary = None
        with self.lock:
            if summary_id:
                row = self.conn.execute("SELECT * FROM summaries WHERE id=?", (summary_id,)).fetchone()
                if not row:
                    raise WorkbenchError("summary not found: %s" % summary_id, 404)
                summary = self._summary_to_dict(dict(row))
            else:
                row = self.conn.execute("SELECT * FROM summaries ORDER BY created_at DESC, id DESC LIMIT 1").fetchone()
                if row:
                    summary = self._summary_to_dict(dict(row))
        if summary is None:
            if not is_test:
                raise WorkbenchError("no summary available to push", 404)
            summary = {
                "id": "SUM-TEST-" + uuid.uuid4().hex[:6],
                "scope_kind": "test",
                "scope_id": "push-test",
                "title": "结项推送链路测试",
                "markdown": "### 结项推送链路测试\n- 状态：工作台 8096 推送通道测试正常。",
                "tasks": [],
            }
        return self._deliver_summary_push(summary, eff_mode, actor=actor, delay_s=0.0)
