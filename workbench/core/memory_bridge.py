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


class MemoryBridgeMixin:
    def _project_root_dir(self, project_id: str) -> tuple[str, str]:
        pid = self._resolve_project_id(project_id, allow_all=False)
        proj = self._project_defs.get(pid) or {}
        rd = str(proj.get("root_dir") or "").strip()
        if not rd or not os.path.isdir(rd):
            raise WorkbenchError("project root_dir not found on disk: %s" % (rd or "(empty)"), 400)
        return pid, rd

    def get_project_memory_index(self, project_id: str) -> dict:
        pid, rd = self._project_root_dir(project_id)
        res = wb_memory.get_index(rd)
        res["project_id"] = pid
        return res

    def get_project_memory_page(self, project_id: str, slug: str) -> dict:
        pid, rd = self._project_root_dir(project_id)
        try:
            page = wb_memory.get_page(rd, slug)
        except ValueError as e:
            raise WorkbenchError(str(e), 400)
        if not page:
            raise WorkbenchError("memory page not found: %s" % slug, 404)
        return {"ok": True, "project_id": pid, "page": page}

    def upsert_project_memory_page(self, project_id: str, body: dict, actor: str = "user") -> dict:
        pid, rd = self._project_root_dir(project_id)
        try:
            res = wb_memory.upsert_page(rd, body, action_note="manual edit by %s" % actor)
        except ValueError as e:
            raise WorkbenchError(str(e), 400)
        res["project_id"] = pid
        self.emit("memory.updated", actor=actor, payload={
            "project_id": pid, "slug": res["page"]["slug"], "created": res["created"]
        })
        return res

    def delete_project_memory_page(self, project_id: str, slug: str, actor: str = "user") -> dict:
        pid, rd = self._project_root_dir(project_id)
        try:
            res = wb_memory.delete_page(rd, slug)
        except ValueError as e:
            raise WorkbenchError(str(e), 400)
        if res.get("pinned") and not res.get("deleted"):
            raise WorkbenchError("memory page is pinned and cannot be deleted: %s" % slug, 403)
        if not res.get("deleted"):
            raise WorkbenchError("memory page not found: %s" % slug, 404)
        res["project_id"] = pid
        self.emit("memory.updated", actor=actor, payload={"project_id": pid, "slug": res["slug"], "deleted": True})
        return res

    def search_project_memory(self, project_id: str, query: str, limit: int = 8) -> dict:
        pid, rd = self._project_root_dir(project_id)
        hits = wb_memory.search_pages(rd, query, limit=limit)
        return {"ok": True, "project_id": pid, "query": query, "results": hits}

    def get_project_memory_log(self, project_id: str, limit: int = 50) -> dict:
        pid, rd = self._project_root_dir(project_id)
        lines = wb_memory.read_log(rd, limit=limit)
        return {"ok": True, "project_id": pid, "entries": lines}

    def lint_project_memory(self, project_id: str) -> dict:
        pid, rd = self._project_root_dir(project_id)
        res = wb_memory.lint_wiki(rd)
        res["project_id"] = pid
        return res

    def compile_project_memory(self, project_id: str, actor: str = "user") -> dict:
        pid, rd = self._project_root_dir(project_id)
        prompt = wb_memory.build_compile_prompt(rd)
        chat_res = self.chat({"message": prompt, "silent": True}, actor=actor)
        reply = str((chat_res or {}).get("reply") or "").strip()
        parsed = None
        m = re.search(r"```(?:json)?\s*(\{[\s\S]*?\})\s*```", reply)
        cand = m.group(1) if m else reply
        start = cand.find("{")
        end = cand.rfind("}")
        if start >= 0 and end > start:
            try:
                parsed = json.loads(cand[start:end + 1])
            except Exception:
                parsed = None
        if not isinstance(parsed, dict) or not isinstance(parsed.get("pages"), list):
            raise WorkbenchError("coordinator compile output is not valid wiki JSON", 502, {"reply": reply[:500]})
        res = wb_memory.apply_compiled_updates(rd, parsed)
        res["project_id"] = pid
        self.emit("memory.compiled", actor=actor, payload={
            "project_id": pid, "updated": res["updated"], "deleted": res["deleted"], "notes": res["notes"]
        })
        return res

    def _auto_capture_project_memory(self, task_row: dict):
        if not task_row or task_row.get("status") != "done":
            return
        proj_id = task_row.get("project_id") or DEFAULT_PROJECT_ID
        proj = self._project_defs.get(proj_id) or {}
        rd = str(proj.get("root_dir") or "").strip()
        if not rd or not os.path.isdir(rd):
            return
        task_dict = self._task_to_dict(task_row, with_attempts=False)
        atts = self._attempts_for(task_row["id"])
        latest_att = next((a for a in reversed(atts) if a.get("state") in ("accepted", "done") and a.get("result")), None)
        if not latest_att and atts:
            latest_att = atts[-1]
        res = wb_memory.record_accepted_task(rd, task_dict, latest_att)
        if res and not res.get("skipped"):
            self.emit("memory.updated", task_id=task_row["id"], actor="system", payload={
                "project_id": proj_id, "slug": (res.get("page") or {}).get("slug"), "auto": True
            })
