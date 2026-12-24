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


class ProjectsMixin:
    def _default_project_defs(self) -> list:
        now = now_iso()
        is_prod_data = os.path.normcase(os.path.abspath(str(self.data_dir))) == os.path.normcase(os.path.abspath(DEFAULT_DATA_DIR))
        if is_prod_data:
            root_dir = DEFAULT_PROJECT_ROOT
        else:
            ws = self.data_dir / "default_workspace"
            ws.mkdir(parents=True, exist_ok=True)
            root_dir = str(ws).replace("\\", "/")
        return [{
            "id": DEFAULT_PROJECT_ID,
            "name": "多agent工作台",
            "root_dir": root_dir,
            "description": "默认内置工作区（存量任务自动归属）",
            "default_contract_preset": "",
            "env": {},
            "paused": False,
            "builtin": True,
            "created_at": now,
            "updated_at": now,
        }]

    @staticmethod
    def _normalize_project_env(raw) -> dict:
        if raw is None or raw == "":
            return {}
        if not isinstance(raw, dict):
            raise WorkbenchError("project env must be an object", 400)
        out = {}
        for k, v in raw.items():
            ks = str(k or "").strip()
            if ks:
                out[ks] = str(v if v is not None else "")
        return out

    def _load_projects(self):
        defs = None
        if self.projects_path.exists():
            try:
                raw = json.loads(self.projects_path.read_text(encoding="utf-8"))
                items = raw.get("projects") if isinstance(raw, dict) else raw
                if isinstance(items, list):
                    defs = []
                    seen = set()
                    for it in items:
                        if not isinstance(it, dict):
                            continue
                        pid = str(it.get("id") or "").strip().lower()
                        if not pid or pid in seen or not PROJECT_ID_RE.match(pid):
                            continue
                        seen.add(pid)
                        now = now_iso()
                        defs.append({
                            "id": pid,
                            "name": str(it.get("name") or pid).strip() or pid,
                            "root_dir": str(it.get("root_dir") or "").strip().replace("\\", "/"),
                            "description": str(it.get("description") or "").strip(),
                            "default_contract_preset": str(it.get("default_contract_preset") or "").strip(),
                            "env": self._normalize_project_env(it.get("env") or {}),
                            "paused": bool(it.get("paused", False)),
                            "builtin": bool(it.get("builtin", pid == DEFAULT_PROJECT_ID)),
                            "created_at": str(it.get("created_at") or now),
                            "updated_at": str(it.get("updated_at") or now),
                        })
            except Exception:
                defs = None
        if not defs:
            defs = self._default_project_defs()
        if not any(d["id"] == DEFAULT_PROJECT_ID for d in defs):
            defs.insert(0, self._default_project_defs()[0])
        self._project_defs = {d["id"]: d for d in defs}
        self._project_order = [d["id"] for d in defs]
        if not self.projects_path.exists():
            self._save_projects_atomic()

    def _save_projects_atomic(self):
        payload = {"version": 1, "projects": [self._project_defs[pid] for pid in self._project_order]}
        tmp = self.projects_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(str(tmp), str(self.projects_path))

    def _resolve_project_id(self, raw_pid, allow_all: bool = False) -> str:
        s = str(raw_pid or "").strip().lower()
        if not s:
            return "all" if allow_all else DEFAULT_PROJECT_ID
        if allow_all and s == "all":
            return "all"
        if s not in self._project_defs:
            raise WorkbenchError("project not found: %s" % s, 404)
        return s

    def _resolve_locks_for_project(self, raw_locks, project_id: str) -> list:
        locks = normalize_locks(raw_locks)
        if not locks:
            return []
        proj = self._project_defs.get(project_id or DEFAULT_PROJECT_ID) or {}
        root_dir = str(proj.get("root_dir") or "").strip()
        if not root_dir:
            return locks
        out = []
        for p in locks:
            rp = resolve_lock_path_for_root(p, root_dir)
            if rp and rp not in out:
                out.append(rp)
        return out

    def list_projects(self) -> list:
        with self.lock:
            rows = self.conn.execute(
                "SELECT project_id, status, COUNT(*) AS n FROM tasks GROUP BY project_id, status"
            ).fetchall()
            counts_by_proj: dict = {}
            for r in rows:
                pid = str(r["project_id"] or DEFAULT_PROJECT_ID)
                counts_by_proj.setdefault(pid, {})[r["status"]] = int(r["n"])
            out = []
            for pid in self._project_order:
                d = dict(self._project_defs[pid])
                d["env"] = dict(d.get("env") or {})
                d["counts"] = counts_by_proj.get(pid, {})
                d["tasks_total"] = sum(d["counts"].values())
                out.append(d)
            return out

    def get_project(self, project_id: str) -> dict:
        pid = self._resolve_project_id(project_id, allow_all=False)
        for p in self.list_projects():
            if p["id"] == pid:
                return p
        raise WorkbenchError("project not found: %s" % pid, 404)

    def create_project(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        pid = str(body.get("id") or "").strip().lower()
        if not pid or pid == "all" or not PROJECT_ID_RE.match(pid):
            raise WorkbenchError("invalid project id (must match ^[a-z0-9][a-z0-9_-]{1,31}$ and not be 'all')", 400)
        name = str(body.get("name") or pid).strip() or pid
        root_dir = str(body.get("root_dir") or "").strip().replace("\\", "/")
        if not root_dir:
            raise WorkbenchError("root_dir is required", 400)
        desc = str(body.get("description") or "").strip()
        preset = str(body.get("default_contract_preset") or "").strip()
        if preset and preset not in self._contract_defs:
            raise WorkbenchError("unknown default_contract_preset: %s" % preset, 400)
        env = self._normalize_project_env(body.get("env"))
        paused = bool(body.get("paused", False))
        now = now_iso()
        with self.lock:
            if pid in self._project_defs:
                raise WorkbenchError("project already exists: %s" % pid, 409)
            self._project_defs[pid] = {
                "id": pid, "name": name, "root_dir": root_dir, "description": desc,
                "default_contract_preset": preset, "env": env, "paused": paused,
                "builtin": False, "created_at": now, "updated_at": now,
            }
            self._project_order.append(pid)
            self._save_projects_atomic()
        self.emit("project.created", actor=actor, payload={"project_id": pid, "name": name, "root_dir": root_dir})
        return self.get_project(pid)

    def update_project(self, project_id: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        with self.lock:
            pid = self._resolve_project_id(project_id, allow_all=False)
            cur = dict(self._project_defs[pid])
            if "name" in body:
                name = str(body["name"] or "").strip()
                if not name:
                    raise WorkbenchError("name must be non-empty", 400)
                cur["name"] = name
            if "root_dir" in body:
                rd = str(body["root_dir"] or "").strip().replace("\\", "/")
                if not rd:
                    raise WorkbenchError("root_dir must be non-empty", 400)
                cur["root_dir"] = rd
            if "description" in body:
                cur["description"] = str(body["description"] or "").strip()
            if "default_contract_preset" in body:
                preset = str(body["default_contract_preset"] or "").strip()
                if preset and preset not in self._contract_defs:
                    raise WorkbenchError("unknown default_contract_preset: %s" % preset, 400)
                cur["default_contract_preset"] = preset
            if "env" in body:
                cur["env"] = self._normalize_project_env(body["env"])
            if "paused" in body:
                if not isinstance(body["paused"], bool):
                    raise WorkbenchError("paused must be boolean", 400)
                cur["paused"] = body["paused"]
            cur["updated_at"] = now_iso()
            self._project_defs[pid] = cur
            self._save_projects_atomic()
        self.emit("project.updated", actor=actor, payload={"project_id": pid, "paused": cur["paused"], "root_dir": cur["root_dir"]})
        return self.get_project(pid)

    def delete_project(self, project_id: str, actor: str = "user") -> dict:
        with self.lock:
            pid = self._resolve_project_id(project_id, allow_all=False)
            cur = self._project_defs[pid]
            if cur.get("builtin") or pid == DEFAULT_PROJECT_ID:
                raise WorkbenchError("cannot delete builtin project: %s" % pid, 409)
            active = self.conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE project_id=? AND status IN "
                "('queued','blocked','dispatching','running','needs_review')", (pid,)
            ).fetchone()["n"]
            if active:
                raise WorkbenchError("project has %d active task(s); cancel or finish them first" % active, 409)
            del self._project_defs[pid]
            self._project_order = [x for x in self._project_order if x != pid]
            self._save_projects_atomic()
        self.emit("project.deleted", actor=actor, payload={"project_id": pid})
        return {"ok": True, "deleted": pid}
