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


class StorageMixin:
    def _init_schema(self):
        with self.lock:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                  id TEXT PRIMARY KEY,
                  title TEXT NOT NULL,
                  brief TEXT NOT NULL DEFAULT '',
                  acceptance TEXT NOT NULL DEFAULT '[]',
                  assignee TEXT NOT NULL DEFAULT '',
                  deps TEXT NOT NULL DEFAULT '[]',
                  priority INTEGER NOT NULL DEFAULT 0,
                  status TEXT NOT NULL,
                  created_by TEXT NOT NULL DEFAULT 'user',
                  plan_id TEXT,
                  current_attempt INTEGER NOT NULL DEFAULT 0,
                  reason TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS attempts (
                  task_id TEXT NOT NULL,
                  attempt_no INTEGER NOT NULL,
                  dispatch_id TEXT,
                  cursor_before TEXT,
                  anchor TEXT,
                  sent_at TEXT,
                  state TEXT NOT NULL DEFAULT 'dispatching',
                  result TEXT,
                  review TEXT,
                  updated_at TEXT,
                  PRIMARY KEY (task_id, attempt_no)
                );
                CREATE TABLE IF NOT EXISTS plans (
                  id TEXT PRIMARY KEY,
                  goal TEXT NOT NULL DEFAULT '',
                  state TEXT NOT NULL,
                  coordinator_id TEXT,
                  created_by TEXT,
                  summary TEXT,
                  items TEXT NOT NULL DEFAULT '[]',
                  questions TEXT NOT NULL DEFAULT '[]',
                  errors TEXT NOT NULL DEFAULT '[]',
                  task_map TEXT NOT NULL DEFAULT '{}',
                  reason TEXT,
                  thread_id TEXT,
                  source TEXT NOT NULL DEFAULT '',
                  source_task_id TEXT,
                  root_task_id TEXT,
                  remediate_round INTEGER NOT NULL DEFAULT 0,
                  remediate_attempt_no INTEGER NOT NULL DEFAULT 0,
                  root_cause TEXT,
                  created_at TEXT NOT NULL,
                  updated_at TEXT NOT NULL,
                  confirmed_at TEXT,
                  rejected_at TEXT
                );
                CREATE TABLE IF NOT EXISTS coordinators (
                  id TEXT PRIMARY KEY,
                  kind TEXT NOT NULL,
                  name TEXT NOT NULL,
                  enabled INTEGER NOT NULL DEFAULT 0,
                  config TEXT NOT NULL DEFAULT '{}',
                  state TEXT NOT NULL DEFAULT '{}',
                  updated_at TEXT
                );
                CREATE TABLE IF NOT EXISTS meta (
                  key TEXT PRIMARY KEY,
                  value TEXT
                );
                CREATE TABLE IF NOT EXISTS summaries (
                  id TEXT PRIMARY KEY,
                  scope_kind TEXT NOT NULL,
                  scope_id TEXT NOT NULL,
                  title TEXT NOT NULL,
                  markdown TEXT NOT NULL,
                  tasks_json TEXT NOT NULL DEFAULT '[]',
                  created_at TEXT NOT NULL,
                  UNIQUE(scope_kind, scope_id)
                );
                """
            )
            # T-007 / 多项目隔离：旧库自动兼容迁移，不丢存量任务
            cols = {r[1] for r in self.conn.execute("PRAGMA table_info(tasks)").fetchall()}
            if "locks_json" not in cols:
                self.conn.execute("ALTER TABLE tasks ADD COLUMN locks_json TEXT NOT NULL DEFAULT '[]'")
            if "contracts_json" not in cols:
                self.conn.execute("ALTER TABLE tasks ADD COLUMN contracts_json TEXT NOT NULL DEFAULT '{}'")
            if "project_id" not in cols:
                self.conn.execute("ALTER TABLE tasks ADD COLUMN project_id TEXT NOT NULL DEFAULT 'default'")
            pcols = {r[1] for r in self.conn.execute("PRAGMA table_info(plans)").fetchall()}
            if "project_id" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN project_id TEXT NOT NULL DEFAULT 'default'")
            # T-20261226-001：Auto-Remediate 自动补救方案元数据（旧库自动兼容迁移）
            if "source" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN source TEXT NOT NULL DEFAULT ''")
            if "source_task_id" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN source_task_id TEXT")
            if "root_task_id" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN root_task_id TEXT")
            if "remediate_round" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN remediate_round INTEGER NOT NULL DEFAULT 0")
            if "remediate_attempt_no" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN remediate_attempt_no INTEGER NOT NULL DEFAULT 0")
            if "root_cause" not in pcols:
                self.conn.execute("ALTER TABLE plans ADD COLUMN root_cause TEXT")
            scols = {r[1] for r in self.conn.execute("PRAGMA table_info(summaries)").fetchall()}
            if "project_id" not in scols:
                self.conn.execute("ALTER TABLE summaries ADD COLUMN project_id TEXT NOT NULL DEFAULT 'default'")
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_project_status ON tasks(project_id, status)")
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_status_prio ON tasks(status, priority DESC, created_at ASC)")
            self.conn.execute("CREATE INDEX IF NOT EXISTS idx_attempts_task_no ON attempts(task_id, attempt_no)")
            self.conn.commit()

    def _count_event_lines(self) -> int:
        try:
            with open(self.events_path, "r", encoding="utf-8") as f:
                return sum(1 for ln in f if ln.strip())
        except Exception:
            return 0

    def _init_coordinators(self):
        with self.lock:
            if not self.coordinators_path.exists():
                self._write_coordinators_json(DEFAULT_COORDINATORS)
            try:
                cfg = json.loads(self.coordinators_path.read_text(encoding="utf-8"))
            except Exception:
                cfg = None
            if not isinstance(cfg, dict):
                cfg = DEFAULT_COORDINATORS
                self._write_coordinators_json(cfg)
            items = cfg.get("coordinators")
            if not isinstance(items, list):
                items = []
            ids = set()
            now = now_iso()
            for c in items:
                if not isinstance(c, dict):
                    continue
                cid = str(c.get("id") or "").strip()
                if not cid:
                    continue
                ids.add(cid)
                self.conn.execute(
                    "INSERT INTO coordinators(id,kind,name,enabled,config,state,updated_at) VALUES(?,?,?,?,?,?,?) "
                    "ON CONFLICT(id) DO UPDATE SET kind=excluded.kind, name=excluded.name, enabled=excluded.enabled, config=excluded.config",
                    (cid, str(c.get("kind") or cid), str(c.get("name") or cid), 1 if c.get("enabled") else 0,
                     _dumps(c.get("config") or {}), "{}", now),
                )
            for row in self.conn.execute("SELECT id FROM coordinators").fetchall():
                if row["id"] not in ids:
                    self.conn.execute("DELETE FROM coordinators WHERE id=?", (row["id"],))
            self.conn.commit()
            active = self._meta_get("active_coordinator")
            if not active or active not in ids:
                want = str(cfg.get("active") or "manual")
                active = want if want in ids else ("manual" if "manual" in ids else (sorted(ids)[0] if ids else "manual"))
                self._meta_set("active_coordinator", active)

    def _write_coordinators_json(self, cfg: dict):
        tmp = str(self.coordinators_path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n")
        os.replace(tmp, str(self.coordinators_path))

    def _meta_get(self, key: str):
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def _meta_set(self, key: str, value: str):
        self.conn.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        self.conn.commit()

    def close(self):
        try:
            for ad in list((self.adapters or {}).values()):
                if hasattr(ad, "close"):
                    try:
                        ad.close()
                    except Exception:
                        pass
        except Exception:
            pass
        try:
            if getattr(self, "ltx", None):
                self.ltx.stop_litestream()
        except Exception:
            pass
        try:
            self._probe_pool.shutdown(wait=False)
        except Exception:
            pass
        try:
            self.conn.close()
        except Exception:
            pass

    def emit(self, kind: str, task_id=None, attempt_no=None, plan_id=None, coordinator_id=None,
             actor: str = "system", payload: dict | None = None) -> dict:
        ev = {
            "ts": now_iso(),
            "kind": kind,
            "task_id": task_id,
            "attempt_no": attempt_no,
            "plan_id": plan_id,
            "coordinator_id": coordinator_id,
            "actor": actor,
            "payload": payload or {},
        }
        with self._events_lock:
            with open(self.events_path, "a", encoding="utf-8") as f:
                f.write(_dumps(ev) + "\n")
                f.flush()
            self._event_seq += 1
            seq = self._event_seq
            ev2 = dict(ev)
            ev2["seq"] = seq
            with self._sub_lock:
                subs = list(self.subscribers)
            for q in subs:
                try:
                    q.put_nowait(ev2)
                except Exception:
                    pass
        try:
            self._fts_sync_on_event(kind, task_id=task_id, plan_id=plan_id, payload=payload or {})
        except Exception:
            pass
        return ev2

    def event_seq(self) -> int:
        with self._events_lock:
            return self._event_seq

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue()
        with self._sub_lock:
            self.subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue):
        with self._sub_lock:
            try:
                self.subscribers.remove(q)
            except ValueError:
                pass

    def read_events_since(self, since_seq: int) -> list:
        out = []
        try:
            with open(self.events_path, "r", encoding="utf-8") as f:
                for i, line in enumerate(f, 1):
                    if i <= since_seq:
                        continue
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = json.loads(line)
                    except Exception:
                        continue
                    ev["seq"] = i
                    out.append(ev)
        except Exception:
            pass
        return out

    # ------------------------------------------------------------------ helpers
    def allowed_assignees(self) -> set:
        # 动态注册表：当前已注册执行者（内置 + 自定义）+ ""（待分配）
        return set(self._agent_defs.keys()) | {""}

    def is_allowed_assignee(self, assignee: str) -> bool:
        """合法执行者：已注册 Agent id / ""（待分配）/ @capability 能力池标签。"""
        a = str(assignee or "").strip()
        if a in self.allowed_assignees():
            return True
        return bool(CAPABILITY_RE.match(a))

    def _all_capabilities(self) -> list:
        caps = set()
        for aid in self._agent_order:
            d = self._agent_defs.get(aid) or {}
            for c in (d.get("capabilities") or []):
                c = str(c or "").strip().lower()
                if c:
                    caps.add(c)
        return sorted(caps)

    def _capability_candidates(self, capability: str) -> list:
        """按能力标签筛选候选 Agent（保持注册顺序）。"""
        cap = str(capability or "").strip().lower().lstrip("@")
        if not cap:
            return []
        out = []
        for aid in self._agent_order:
            d = self._agent_defs.get(aid) or {}
            caps = [str(c or "").strip().lower() for c in (d.get("capabilities") or [])]
            if cap in caps and aid in self.adapters:
                out.append(aid)
        return out

    def _dynamic_constraints(self, base=None) -> dict:
        c = dict(COORDINATOR_CONSTRAINTS)
        if isinstance(base, dict):
            c.update(base)
        c["assignees"] = sorted(self._agent_defs.keys()) + ["@" + x for x in self._all_capabilities()] + [""]
        return c

    def _next_ids(self, prefix: str, table: str, n: int = 1) -> list:
        day = _dt.datetime.now().strftime("%Y%m%d")
        like = "%s-%s-%%" % (prefix, day)
        rows = self.conn.execute("SELECT id FROM %s WHERE id LIKE ?" % table, (like,)).fetchall()
        mx = 0
        for r in rows:
            m = re.search(r"-(\d+)$", r["id"])
            if m:
                mx = max(mx, int(m.group(1)))
        return ["%s-%s-%03d" % (prefix, day, mx + 1 + i) for i in range(n)]

    def _task_row(self, task_id: str):
        r = self.conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        return dict(r) if r else None

    def _attempt_row(self, task_id: str, attempt_no: int):
        r = self.conn.execute("SELECT * FROM attempts WHERE task_id=? AND attempt_no=?", (task_id, attempt_no)).fetchone()
        return dict(r) if r else None

    @staticmethod
    def _attempt_to_dict(r: dict) -> dict:
        return {
            "attempt_no": r["attempt_no"],
            "dispatch_id": r["dispatch_id"],
            "cursor_before": r["cursor_before"],
            "anchor": r["anchor"],
            "sent_at": r["sent_at"],
            "state": r["state"],
            "result": json.loads(r["result"]) if r["result"] else None,
            "review": json.loads(r["review"]) if r["review"] else None,
            "updated_at": r["updated_at"],
        }

    def _attempts_for(self, task_id: str) -> list:
        rows = self.conn.execute(
            "SELECT * FROM attempts WHERE task_id=? ORDER BY attempt_no ASC", (task_id,)
        ).fetchall()
        return [self._attempt_to_dict(dict(r)) for r in rows]

    def _load_attempts_map(self, task_ids: list) -> dict:
        """单次批量查询替代 board() 中 2N 次 N+1 attempts 查询。"""
        out: dict = {tid: [] for tid in task_ids}
        if not task_ids:
            return out
        # SQLite 参数上限保守按 400 分片
        for i in range(0, len(task_ids), 400):
            chunk = task_ids[i:i + 400]
            ph = ",".join("?" for _ in chunk)
            rows = self.conn.execute(
                "SELECT * FROM attempts WHERE task_id IN (%s) ORDER BY task_id ASC, attempt_no ASC" % ph,
                tuple(chunk),
            ).fetchall()
            for r in rows:
                d = self._attempt_to_dict(dict(r))
                out.setdefault(r["task_id"], []).append(d)
        return out

    @staticmethod
    def _open_goals_count_from_attempts(attempts: list) -> int:
        for a in reversed(attempts or []):
            rev = a.get("review")
            if not isinstance(rev, dict):
                continue
            checks = rev.get("contract_checks")
            if not isinstance(checks, list) or not checks:
                continue
            return sum(1 for c in checks if isinstance(c, dict) and c.get("ok") is False)
        return 0

    def _task_to_dict(self, row: dict, with_attempts: bool = True, preloaded_attempts: list | None = None) -> dict:
        if preloaded_attempts is not None:
            open_cnt = self._open_goals_count_from_attempts(preloaded_attempts)
        else:
            open_cnt = len(self._latest_contract_goals(row["id"]))
        t = {
            "id": row["id"],
            "title": row["title"],
            "brief": row["brief"],
            "acceptance": json.loads(row["acceptance"] or "[]"),
            "locks": json.loads(row["locks_json"] or "[]"),
            "contracts": json.loads(row.get("contracts_json") or "{}"),
            "assignee": row["assignee"],
            "deps": json.loads(row["deps"] or "[]"),
            "priority": row["priority"],
            "status": row["status"],
            "created_by": row["created_by"],
            "plan_id": row["plan_id"],
            "project_id": row.get("project_id") or DEFAULT_PROJECT_ID,
            "current_attempt": row["current_attempt"],
            "reason": row["reason"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "open_contract_goals_count": open_cnt,
        }
        if with_attempts:
            t["attempts"] = list(preloaded_attempts) if preloaded_attempts is not None else self._attempts_for(row["id"])
        return t

    def get_task(self, task_id: str):
        with self.lock:
            row = self._task_row(task_id)
            if not row:
                raise WorkbenchError("task not found: %s" % task_id, 404)
            return self._task_to_dict(row)

    def list_tasks(self, status: str | None = None) -> list:
        with self.lock:
            if status:
                rows = self.conn.execute("SELECT * FROM tasks WHERE status=? ORDER BY created_at ASC, id ASC", (status,)).fetchall()
            else:
                rows = self.conn.execute("SELECT * FROM tasks ORDER BY created_at ASC, id ASC").fetchall()
            return [self._task_to_dict(dict(r)) for r in rows]

    def _plan_to_dict(self, row: dict) -> dict:
        return {
            "id": row["id"],
            "goal": row["goal"],
            "state": row["state"],
            "coordinator_id": row["coordinator_id"],
            "created_by": row["created_by"],
            "summary": row["summary"],
            "items": json.loads(row["items"] or "[]"),
            "questions": json.loads(row["questions"] or "[]"),
            "errors": json.loads(row["errors"] or "[]"),
            "task_map": json.loads(row["task_map"] or "{}"),
            "reason": row["reason"],
            "thread_id": row["thread_id"],
            "project_id": row.get("project_id") or DEFAULT_PROJECT_ID,
            "source": row.get("source") or "",
            "source_task_id": row.get("source_task_id"),
            "root_task_id": row.get("root_task_id"),
            "remediate_round": int(row.get("remediate_round") or 0),
            "remediate_attempt_no": int(row.get("remediate_attempt_no") or 0),
            "root_cause": row.get("root_cause") or "",
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "confirmed_at": row["confirmed_at"],
            "rejected_at": row["rejected_at"],
        }

    def _plan_row(self, plan_id: str):
        r = self.conn.execute("SELECT * FROM plans WHERE id=?", (plan_id,)).fetchone()
        return dict(r) if r else None

    def get_plan(self, plan_id: str) -> dict:
        with self.lock:
            row = self._plan_row(plan_id)
            if not row:
                raise WorkbenchError("plan not found: %s" % plan_id, 404)
            return self._plan_to_dict(row)

    def list_plans(self, project_id: str | None = None) -> list:
        with self.lock:
            if project_id and project_id != "all":
                rows = self.conn.execute(
                    "SELECT * FROM plans WHERE project_id=? ORDER BY created_at DESC, id DESC", (project_id,)
                ).fetchall()
            else:
                rows = self.conn.execute("SELECT * FROM plans ORDER BY created_at DESC, id DESC").fetchall()
            return [self._plan_to_dict(dict(r)) for r in rows]

    # ------------------------------------------------------------------ Storage Stack (SQLite + FTS5 + LTX + S3 + DuckDB)
    def _collect_all_memory_pages_for_fts(self) -> list[dict]:
        out: list[dict] = []
        for pid in list(getattr(self, "_project_order", []) or [DEFAULT_PROJECT_ID]):
            proj = (getattr(self, "_project_defs", {}) or {}).get(pid) or {}
            root_dir = proj.get("root_dir") or DEFAULT_PROJECT_ROOT
            try:
                idx = wb_memory.load_index(root_dir)
                for p in idx.get("pages") or []:
                    slug = str(p.get("slug") or "").strip()
                    if not slug:
                        continue
                    content = ""
                    try:
                        full = wb_memory.get_page(root_dir, slug)
                        content = str((full or {}).get("content") or "")
                    except Exception:
                        pass
                    out.append(
                        {
                            "project_id": pid,
                            "slug": slug,
                            "title": p.get("title") or slug,
                            "summary": p.get("summary") or "",
                            "category": p.get("category") or "general",
                            "tags": p.get("tags") or [],
                            "pinned": bool(p.get("pinned")),
                            "updated_at": p.get("updated_at") or "",
                            "content": content,
                        }
                    )
            except Exception:
                continue
        return out

    def _fts_sync_on_event(self, kind: str, task_id=None, plan_id=None, payload: dict | None = None):
        fts = getattr(self, "fts", None)
        if not fts or not fts.available:
            return
        if kind in ("task.created", "task.updated", "task.done", "task.failed", "task.cancelled", "task.skipped", "review.done", "review.auto.accepted", "review.auto.rejected", "dispatch.reply", "receipt.manual") and task_id:
            with self.lock:
                r = self.conn.execute(
                    "SELECT id, project_id, title, brief, acceptance, assignee, status, locks_json, updated_at FROM tasks WHERE id=?",
                    (task_id,),
                ).fetchone()
                if not r:
                    return
                att_buf = []
                for ar in self.conn.execute(
                    "SELECT result, review FROM attempts WHERE task_id=? ORDER BY attempt_no DESC LIMIT 2",
                    (task_id,),
                ).fetchall():
                    for col in ("result", "review"):
                        raw = ar[col]
                        if not raw:
                            continue
                        try:
                            obj = json.loads(raw)
                            if isinstance(obj, dict):
                                txt = obj.get("summary") or obj.get("notes") or ""
                                if txt:
                                    att_buf.append(str(txt)[:3000])
                        except Exception:
                            pass
                tags = " ".join(filter(None, [r["id"], r["assignee"] or "", r["status"] or "", r["locks_json"] or ""]))
                fts.upsert_doc(
                    self.conn,
                    entity_type="task",
                    entity_id=r["id"],
                    project_id=r["project_id"] or DEFAULT_PROJECT_ID,
                    title=f"{r['id']} {r['title'] or ''}",
                    body="\n".join([r["brief"] or "", r["acceptance"] or ""] + att_buf),
                    tags=tags,
                    updated_at=r["updated_at"] or "",
                    meta={"status": r["status"], "assignee": r["assignee"]},
                )
        elif kind in ("plan.proposed", "plan.confirmed", "plan.rejected", "plan.clarifying") and plan_id:
            with self.lock:
                r = self.conn.execute(
                    "SELECT id, project_id, goal, summary, state, updated_at FROM plans WHERE id=?",
                    (plan_id,),
                ).fetchone()
                if r:
                    fts.upsert_doc(
                        self.conn,
                        entity_type="plan",
                        entity_id=r["id"],
                        project_id=r["project_id"] or DEFAULT_PROJECT_ID,
                        title=f"{r['id']} {r['goal'] or ''}",
                        body=r["summary"] or "",
                        tags=f"{r['id']} {r['state'] or ''}",
                        updated_at=r["updated_at"] or "",
                        meta={"state": r["state"]},
                    )
        elif kind == "plan.summarized":
            sid = (payload or {}).get("summary_id")
            with self.lock:
                if sid:
                    rows = self.conn.execute(
                        "SELECT id, project_id, scope_kind, scope_id, title, markdown, created_at FROM summaries WHERE id=?",
                        (sid,),
                    ).fetchall()
                else:
                    rows = self.conn.execute(
                        "SELECT id, project_id, scope_kind, scope_id, title, markdown, created_at FROM summaries ORDER BY created_at DESC LIMIT 2"
                    ).fetchall()
                for r in rows:
                    fts.upsert_doc(
                        self.conn,
                        entity_type="summary",
                        entity_id=r["id"],
                        project_id=r["project_id"] or DEFAULT_PROJECT_ID,
                        title=r["title"] or r["id"],
                        body=r["markdown"] or "",
                        tags=f"{r['id']} {r['scope_kind'] or ''} {r['scope_id'] or ''}",
                        updated_at=r["created_at"] or "",
                        meta={"scope_kind": r["scope_kind"], "scope_id": r["scope_id"]},
                    )
        elif kind in ("memory.updated", "memory.compiled"):
            self.rebuild_fts_index()

    def rebuild_fts_index(self) -> dict:
        with self.lock:
            return self.fts.rebuild_all(
                self.conn,
                memory_pages_fn=self._collect_all_memory_pages_for_fts,
                now_iso_fn=now_iso,
            )

    def fts_search(self, query: str, project_id: str | None = None, types: list[str] | None = None, limit: int = 25) -> dict:
        with self.lock:
            return self.fts.search(self.conn, query, project_id=project_id, types=types, limit=limit)

    def get_storage_status(self) -> dict:
        with self.lock:
            wal_mode = ""
            try:
                r = self.conn.execute("PRAGMA journal_mode").fetchone()
                wal_mode = str(r[0]) if r else ""
            except Exception:
                pass
            fts_stats = self.fts.stats(self.conn)
        db_size = self.db_path.stat().st_size if self.db_path.is_file() else 0
        wal_path = Path(str(self.db_path) + "-wal")
        wal_size = wal_path.stat().st_size if wal_path.is_file() else 0
        return {
            "ok": True,
            "stack": "sqlite+ltx+fts5+s3+duckdb",
            "sqlite": {
                "version": sqlite3.sqlite_version,
                "db_path": str(self.db_path),
                "db_size_bytes": db_size,
                "wal_size_bytes": wal_size,
                "journal_mode": wal_mode,
            },
            "fts5": fts_stats,
            "ltx": self.ltx.status(),
            "analytics": {
                "available": self.analytics.available,
                "engine": "duckdb",
                "version": self.analytics.version,
                "parquet": self.analytics.list_parquet_archives(),
            },
            "config": self.ltx.get_config(mask_secrets=True),
        }

    def update_storage_config(self, body: dict, actor: str = "user") -> dict:
        cfg = self.ltx.update_config(body or {})
        self.emit("storage.config.updated", actor=actor, payload={"s3_enabled": bool((cfg.get("s3") or {}).get("enabled")), "litestream_enabled": bool(cfg.get("litestream_enabled"))})
        return {"ok": True, "config": cfg, "status": self.get_storage_status()}

    def test_storage_s3(self, body: dict | None = None) -> dict:
        override = (body or {}).get("s3") if isinstance(body, dict) and isinstance(body.get("s3"), dict) else body
        return self.ltx.test_s3_connection(override=override if isinstance(override, dict) else None)

    def capture_ltx_snapshot(self, force_full: bool = False, sync_s3: bool = True, actor: str = "user") -> dict:
        res = self.ltx.capture_frame(force_full=force_full, sync_s3=sync_s3)
        if not res.get("skipped"):
            fr = res.get("frame") or {}
            self.emit("storage.ltx.captured", actor=actor, payload={"txid": fr.get("txid"), "kind": fr.get("kind"), "changed_pages": fr.get("changed_pages"), "s3_synced": fr.get("s3_synced")})
        return res

    def sync_ltx_to_s3(self, actor: str = "user") -> dict:
        res = self.ltx.sync_pending_to_s3()
        self.emit("storage.s3.synced", actor=actor, payload={"synced": res.get("synced", 0), "ok": res.get("ok", False)})
        return res

    def verify_ltx_pitr(self, max_txid: int | None = None) -> dict:
        fd, tmp = tempfile.mkstemp(prefix="wb_pitr_verify_", suffix=".db")
        os.close(fd)
        try:
            res = self.ltx.restore_pitr(tmp, max_txid=max_txid)
            res["verified_only"] = True
            return res
        except Exception as e:
            raise WorkbenchError(f"PITR 回放校验失败: {e}", 400)
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass

    def toggle_litestream(self, enabled: bool, actor: str = "user") -> dict:
        cfg = self.ltx.update_config({"litestream_enabled": bool(enabled)})
        st = self.ltx.status().get("litestream") or {}
        self.emit("storage.litestream.toggled", actor=actor, payload={"enabled": bool(enabled), "running": bool(st.get("running"))})
        return {"ok": True, "config": cfg, "litestream": st}

    def get_analytics_overview(self, project_id: str | None = None) -> dict:
        return self.analytics.overview(project_id=project_id)

    def export_parquet_archive(self, sync_s3: bool = True, day_tag: str | None = None, actor: str = "user") -> dict:
        cli = self.ltx.make_s3_client() if sync_s3 else None
        res = self.analytics.export_parquet(s3_client=cli, day_tag=day_tag)
        if res.get("ok"):
            self.emit("storage.parquet.exported", actor=actor, payload={"partition": res.get("partition"), "total_bytes": res.get("total_bytes"), "s3_synced_count": res.get("s3_synced_count")})
        return res

    def run_analytics_query(self, sql: str, project_id: str | None = None, max_rows: int = 200) -> dict:
        res = self.analytics.query_readonly(sql, project_id=project_id, max_rows=max_rows)
        if not res.get("ok"):
            raise WorkbenchError(res.get("error") or "DuckDB 查询失败", 400)
        return res

    # ------------------------------------------------------------------ Uploads / Attachments
    def _uploads_dir(self) -> Path:
        p = self.data_dir / "uploads"
        p.mkdir(parents=True, exist_ok=True)
        return p

    def save_upload(self, filename: str, content_bytes: bytes, content_type: str = "", actor: str = "user") -> dict:
        if not isinstance(content_bytes, (bytes, bytearray)) or len(content_bytes) == 0:
            raise WorkbenchError("上传文件内容不能为空", 400)
        max_size = 20 * 1024 * 1024
        if len(content_bytes) > max_size:
            raise WorkbenchError("单个附件不能超过 20 MB", 413)
        raw_name = os.path.basename(str(filename or "").replace("\\", "/"))
        raw_name = re.sub(r"[\x00-\x1f\x7f]+", "", raw_name).strip()
        if not raw_name:
            raw_name = "upload.bin"
        # Keep safe characters (Unicode letters/CJK, digits, dot, dash, underscore, space)
        safe_name = re.sub(r"[^\w\u3400-\u9fff.\- ()]+", "_", raw_name).strip(" .")
        if not safe_name:
            safe_name = "upload.bin"
        stem, ext_raw = os.path.splitext(safe_name)
        if re.fullmatch(r"(?i)(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])", stem):
            safe_name = f"_{stem}{ext_raw}"
        if len(safe_name) > 96:
            stem, ext = os.path.splitext(safe_name)
            safe_name = stem[: max(1, 96 - len(ext))] + ext
        udir = self._uploads_dir()
        max_total_bytes = 500 * 1024 * 1024
        try:
            used_bytes = sum(p.stat().st_size for p in udir.iterdir() if p.is_file())
        except OSError:
            used_bytes = 0
        if used_bytes + len(content_bytes) > max_total_bytes:
            raise WorkbenchError("附件目录总容量已达 500 MB 上限，请先清理旧附件", 413)
        ts_tag = _dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        uid = uuid.uuid4().hex[:8]
        stored_id = f"{ts_tag}-{uid}-{safe_name}"
        target = udir / stored_id
        target.write_bytes(bytes(content_bytes))
        ext = os.path.splitext(safe_name)[1].lower()
        ct = re.sub(r"[\x00-\x1f\x7f]+", "", str(content_type or "")).strip()
        if not ct:
            ct = {
                ".png": "image/png",
                ".jpg": "image/jpeg",
                ".jpeg": "image/jpeg",
                ".gif": "image/gif",
                ".webp": "image/webp",
                ".bmp": "image/bmp",
                ".pdf": "application/pdf",
                ".json": "application/json",
                ".md": "text/markdown; charset=utf-8",
                ".txt": "text/plain; charset=utf-8",
            }.get(ext, "application/octet-stream")
        safe_raster_exts = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp")
        safe_raster_mimes = ("image/png", "image/jpeg", "image/gif", "image/webp", "image/bmp")
        ct_base = ct.split(";", 1)[0].strip().lower()
        is_image = (ext in safe_raster_exts) or (ct_base in safe_raster_mimes and ext != ".svg")
        meta = {
            "id": stored_id,
            "name": raw_name,
            "size": len(content_bytes),
            "content_type": ct,
            "is_image": is_image,
            "path": str(target.resolve()),
            "url": "/api/uploads/" + urllib.parse.quote(stored_id, safe=""),
            "sha256": hashlib.sha256(content_bytes).hexdigest(),
            "created_at": now_iso(),
        }
        self.emit("upload.created", actor=actor, payload={"id": stored_id, "name": raw_name, "size": len(content_bytes), "is_image": is_image})
        return meta

    def get_upload_path(self, upload_id: str) -> Path:
        uid = str(upload_id or "").strip()
        if not uid or "/" in uid or "\\" in uid or ".." in uid:
            raise WorkbenchError("invalid upload id", 400)
        udir = self._uploads_dir().resolve()
        target = (udir / uid).resolve()
        try:
            if os.path.commonpath([str(udir), str(target)]) != str(udir) or not target.is_file():
                raise WorkbenchError("upload not found", 404)
        except ValueError:
            raise WorkbenchError("upload not found", 404)
        return target

    def delete_upload(self, upload_id: str, actor: str = "user") -> dict:
        target = self.get_upload_path(upload_id)
        try:
            target.unlink()
        except OSError as e:
            raise WorkbenchError(f"delete upload failed: {e}", 500)
        return {"ok": True, "id": upload_id}
