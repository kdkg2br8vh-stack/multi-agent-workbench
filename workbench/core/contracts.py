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


class ContractsMixin:
    def _load_contracts(self):
        """读取 contracts.json；损坏/缺失时回落内置 4 套模板，v1 旧内置模板自动迁移至 v2 全项目通用版。"""
        defaults = default_contract_templates()
        default_by_id = {t["id"]: t for t in defaults}
        loaded = []
        need_save = False
        file_ver = 1
        if self.contracts_path.exists():
            try:
                raw = json.loads(self.contracts_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and raw.get("version") is not None:
                    try:
                        file_ver = int(raw.get("version") or 1)
                    except Exception:
                        file_ver = 1
                items = raw.get("contracts") if isinstance(raw, dict) else raw
                if isinstance(items, list):
                    seen = set()
                    for it in items:
                        try:
                            tpl = normalize_contract_template(it)
                        except WorkbenchError:
                            continue
                        if tpl["id"] in seen:
                            continue
                        # v1 -> v2 自动迁移：将旧 3 套硬编码 8096 内置模板升级为全项目通用版（保留自定义模板与用户显式编辑）
                        if file_ver < 2 and tpl["id"] in ("backend_py_safe", "frontend_html_safe", "readonly_probe") and tpl.get("builtin"):
                            tpl = json.loads(_dumps(default_by_id[tpl["id"]]))
                            need_save = True
                        else:
                            raw_has_skill = isinstance(it, dict) and it.get("skill_prompt") is not None
                            if not raw_has_skill and tpl["id"] in default_by_id:
                                dflt_sp = default_by_id[tpl["id"]].get("skill_prompt") or ""
                                if dflt_sp:
                                    tpl["skill_prompt"] = dflt_sp
                            if not raw_has_skill:
                                need_save = True
                        seen.add(tpl["id"])
                        loaded.append(tpl)
            except Exception:
                loaded = []
        changed = need_save or (file_ver < 2)
        if not loaded:
            loaded = [json.loads(_dumps(t)) for t in defaults]
            changed = True
        else:
            have = {t["id"] for t in loaded}
            for d in defaults:
                if d["id"] not in have:
                    loaded.append(json.loads(_dumps(d)))
                    changed = True
        self._contract_defs = {t["id"]: t for t in loaded}
        self._contract_order = [t["id"] for t in loaded]
        if changed or not self.contracts_path.exists():
            self._save_contracts()

    def _save_contracts(self):
        payload = {"version": 2,
                   "contracts": [self._contract_defs[cid] for cid in self._contract_order if cid in self._contract_defs]}
        tmp = self.contracts_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(str(tmp), str(self.contracts_path))

    def _public_contract(self, cid: str) -> dict:
        c = self._contract_defs.get(cid) or {}
        return {
            "id": c.get("id") or cid,
            "name": c.get("name") or cid,
            "description": c.get("description") or "",
            "builtin": bool(c.get("builtin")),
            "skill_prompt": c.get("skill_prompt") or "",
            "requires": json.loads(_dumps(c.get("requires") or [])),
            "ensures": json.loads(_dumps(c.get("ensures") or [])),
        }

    def list_contracts(self) -> dict:
        with self.lock:
            items = [self._public_contract(cid) for cid in self._contract_order if cid in self._contract_defs]
        return {"contracts": items, "count": len(items)}

    def get_contract(self, cid: str) -> dict:
        cid = str(cid or "").strip().lower()
        with self.lock:
            if cid not in self._contract_defs:
                raise WorkbenchError("contract not found: %s" % cid, 404)
            return self._public_contract(cid)

    def create_contract(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        cid = str(body.get("id") or "").strip().lower()
        if not cid:
            cid = "c-" + uuid.uuid4().hex[:8]
        if not CONTRACT_ID_RE.match(cid):
            raise WorkbenchError(
                "invalid contract id: %r (must match %s)" % (cid, CONTRACT_ID_RE.pattern), 400)
        payload = dict(body)
        payload["id"] = cid
        payload["builtin"] = False
        tpl = normalize_contract_template(payload)
        with self.lock:
            if cid in self._contract_defs:
                raise WorkbenchError("contract already exists: %s" % cid, 409)
            self._contract_defs[cid] = tpl
            self._contract_order.append(cid)
            self._save_contracts()
        self.emit("contract.created", actor=actor,
                  payload={"id": cid, "name": tpl["name"],
                           "requires": len(tpl["requires"]), "ensures": len(tpl["ensures"])})
        return self._public_contract(cid)

    def update_contract(self, cid: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        cid = str(cid or "").strip().lower()
        with self.lock:
            old = self._contract_defs.get(cid)
            if not old:
                raise WorkbenchError("contract not found: %s" % cid, 404)
            merged = dict(old)
            if "name" in body:
                nm = str(body.get("name") or "").strip()
                if not nm:
                    raise WorkbenchError("name must be non-empty", 400)
                merged["name"] = nm
            if "description" in body:
                merged["description"] = str(body.get("description") or "")
            if "skill_prompt" in body:
                merged["skill_prompt"] = str(body.get("skill_prompt") or "")
            if "requires" in body:
                merged["requires"] = body.get("requires") if body.get("requires") is not None else []
            if "ensures" in body:
                merged["ensures"] = body.get("ensures") if body.get("ensures") is not None else []
            merged["id"] = cid
            merged["builtin"] = bool(old.get("builtin"))
            tpl = normalize_contract_template(merged)
            self._contract_defs[cid] = tpl
            self._save_contracts()
        self.emit("contract.updated", actor=actor,
                  payload={"id": cid, "fields": sorted(k for k in body.keys() if k not in ("by", "id"))})
        return self._public_contract(cid)

    def delete_contract(self, cid: str, actor: str = "user") -> dict:
        cid = str(cid or "").strip().lower()
        with self.lock:
            old = self._contract_defs.get(cid)
            if not old:
                raise WorkbenchError("contract not found: %s" % cid, 404)
            if old.get("builtin"):
                raise WorkbenchError(
                    "builtin contract cannot be deleted: %s (editable via PUT instead)" % cid, 409)
            self._contract_defs.pop(cid, None)
            self._contract_order = [x for x in self._contract_order if x != cid]
            self._save_contracts()
        self.emit("contract.deleted", actor=actor, payload={"id": cid})
        return {"ok": True, "deleted": cid}

    def test_contracts(self, body: dict, actor: str = "user") -> dict:
        """按需试跑契约集（不落盘、不改任务）：支持 preset_id / contracts / requires / ensures / assertions。"""
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        task = None
        attempt = None
        task_id = str(body.get("task_id") or "").strip()
        if task_id:
            with self.lock:
                row = self._task_row(task_id)
                if not row:
                    raise WorkbenchError("task not found: %s" % task_id, 404)
                task = self._task_to_dict(row, with_attempts=False)
                att_row = self._attempt_row(task_id, int(row["current_attempt"] or 0))
                if att_row:
                    attempt = self._attempt_to_dict(att_row)
        if attempt is None and (body.get("summary") is not None or body.get("raw_reply") is not None):
            attempt = {"result": {"summary": str(body.get("summary") or ""),
                                  "raw_reply": str(body.get("raw_reply") or "")}}
        phase = str(body.get("phase") or "").strip().lower()
        if phase not in ("", "requires", "ensures", "both"):
            raise WorkbenchError("phase must be requires | ensures | both", 400)
        requires, ensures = [], []
        if body.get("assertions") is not None:
            arr = normalize_assertion_list(body.get("assertions"), "assertions")
            if phase == "requires":
                requires = arr
            else:
                ensures = arr
        else:
            spec = {}
            if body.get("preset_id"):
                spec["preset_id"] = str(body.get("preset_id")).strip().lower()
            if body.get("contracts") is not None:
                if not isinstance(body.get("contracts"), dict):
                    raise WorkbenchError("contracts must be an object", 400)
                cspec = dict(body.get("contracts"))
                if spec.get("preset_id") and not cspec.get("preset_id"):
                    cspec["preset_id"] = spec["preset_id"]
                spec = self._normalize_task_contracts(cspec)
            elif spec.get("preset_id"):
                if spec["preset_id"] not in self._contract_defs:
                    raise WorkbenchError("unknown contract preset: %r" % spec["preset_id"], 400)
            if body.get("requires") is not None:
                spec["requires"] = normalize_assertion_list(body.get("requires"), "requires")
            if body.get("ensures") is not None:
                spec["ensures"] = normalize_assertion_list(body.get("ensures"), "ensures")
            requires, ensures = self._resolve_contracts(spec)
        results = []
        req_ok, ens_ok = True, True
        proj_id_arg = str(body.get("project_id") or "").strip() or None
        locks_arg = body.get("locks") if isinstance(body.get("locks"), list) else None
        ctx = self._contract_context_for(task=task, project_id=proj_id_arg, locks=locks_arg)
        if phase in ("", "both", "requires"):
            for i, a in enumerate(requires):
                r = self._run_contract_assertion(a, task=task, attempt=attempt, phase="requires", index=i, ctx=ctx)
                results.append(r)
                if not r["ok"]:
                    req_ok = False
        if phase in ("", "both", "ensures"):
            for i, a in enumerate(ensures):
                r = self._run_contract_assertion(a, task=task, attempt=attempt, phase="ensures", index=i, ctx=ctx)
                results.append(r)
                if not r["ok"]:
                    ens_ok = False
        passed = sum(1 for r in results if r["ok"])
        failed = len(results) - passed
        return {"ok": failed == 0, "passed": passed, "failed": failed, "total": len(results),
                "requires_ok": req_ok, "ensures_ok": ens_ok, "results": results}

    def _normalize_task_contracts(self, value) -> dict:
        """任务级契约规格：{preset_id?, requires?: [...], ensures?: [...]}；空值归一为 {}。"""
        if value is None or value == {}:
            return {}
        if not isinstance(value, dict):
            raise WorkbenchError("contracts must be an object {preset_id?, requires?, ensures?}", 400)
        if value.get("disabled") is True or str(value.get("preset_id") or "").strip().lower() == "none":
            return {}
        out = {}
        preset_id = str(value.get("preset_id") or "").strip().lower()
        if preset_id:
            with self.lock:
                known = preset_id in self._contract_defs
            if not known:
                raise WorkbenchError("unknown contract preset: %r" % preset_id, 400)
            out["preset_id"] = preset_id
        if value.get("requires") is not None:
            reqs = normalize_assertion_list(value.get("requires"), "contracts.requires")
            if reqs:
                out["requires"] = reqs
        if value.get("ensures") is not None:
            ens = normalize_assertion_list(value.get("ensures"), "contracts.ensures")
            if ens:
                out["ensures"] = ens
        if value.get("auto_inferred") is True and out:
            out["auto_inferred"] = True
        return out

    def _infer_default_contracts(self, locks: list) -> dict:
        """未显式指定契约时，按路径锁扩展名跨项目自动挂载通用契约模板（不绑死特定项目目录）。"""
        if not locks:
            return {}
        with self.lock:
            defs = set(self._contract_defs.keys())
        has_py = False
        has_html = False
        for p in locks:
            s = str(p or "").lower().replace("\\", "/")
            if s.endswith(".py"):
                has_py = True
            elif s.endswith(".html") or s.endswith(".htm"):
                has_html = True
        if has_py and "backend_py_safe" in defs:
            return {"preset_id": "backend_py_safe", "auto_inferred": True}
        if has_html and "frontend_html_safe" in defs:
            return {"preset_id": "frontend_html_safe", "auto_inferred": True}
        return {}

    def _resolve_contracts(self, spec) -> tuple:
        """展开任务契约：模板 requires/ensures 在前，任务显式追加的断言在后。"""
        spec = spec if isinstance(spec, dict) else {}
        requires, ensures = [], []
        pid = str(spec.get("preset_id") or "").strip().lower()
        if pid:
            with self.lock:
                tpl = self._contract_defs.get(pid)
            if tpl:
                requires.extend(json.loads(_dumps(tpl.get("requires") or [])))
                ensures.extend(json.loads(_dumps(tpl.get("ensures") or [])))
        for a in spec.get("requires") or []:
            if isinstance(a, dict):
                requires.append(a)
        for a in spec.get("ensures") or []:
            if isinstance(a, dict):
                ensures.append(a)
        return requires, ensures

    @staticmethod
    def _task_contracts_spec(row) -> dict:
        if not isinstance(row, dict):
            return {}
        raw = row.get("contracts_json")
        if not raw:
            return {}
        try:
            v = json.loads(raw)
        except Exception:
            return {}
        return v if isinstance(v, dict) else {}

    # ------------------------------------------------------------------ Spec-First 规程 & Open Goals (T-20261223-009)
    def _build_contract_discipline(self, task: dict):
        """组装派发用契约驱动规程：{preset_id, preset_name, skill_prompt, ensures_summary}；未挂载有效契约返回 None。"""
        if not isinstance(task, dict):
            return None
        spec = task.get("contracts") if isinstance(task.get("contracts"), dict) else {}
        preset_id = str(spec.get("preset_id") or "").strip().lower()
        requires, ensures = self._resolve_contracts(spec)
        if not preset_id and not requires and not ensures:
            return None
        tpl = None
        if preset_id:
            with self.lock:
                tpl = self._contract_defs.get(preset_id)
        if tpl:
            preset_name = str(tpl.get("name") or preset_id)
            skill_prompt = str(tpl.get("skill_prompt") or "").strip()
        else:
            preset_name = preset_id or "任务级契约"
            skill_prompt = ""
        if not skill_prompt:
            skill_prompt = CONTRACT_DEFAULT_SKILL_PROMPT
        ensures_summary = [contract_assertion_summary(a) for a in ensures if isinstance(a, dict)]
        return {"preset_id": preset_id, "preset_name": preset_name,
                "skill_prompt": skill_prompt, "ensures_summary": ensures_summary}

    def _latest_contract_goals(self, task_id: str) -> list:
        """从最近一次带 review.contract_checks 的轮次提取 ok=false 的未闭合契约目标。

        返回 [{type, target, reason, attempt_no}, ...]；最近一次评审无未通过项则返回 []。
        """
        if not task_id:
            return []
        with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM attempts WHERE task_id=? ORDER BY attempt_no DESC", (task_id,)
            ).fetchall()
        for r in rows:
            raw = r["review"] if "review" in r.keys() else None
            if not raw:
                continue
            try:
                rev = json.loads(raw)
            except Exception:
                continue
            if not isinstance(rev, dict):
                continue
            checks = rev.get("contract_checks")
            if not isinstance(checks, list) or not checks:
                continue
            failed = [c for c in checks if isinstance(c, dict) and c.get("ok") is False]
            if not failed:
                return []
            goals = []
            for c in failed:
                a = c.get("assertion") if isinstance(c.get("assertion"), dict) else {}
                ctype = str(c.get("type") or a.get("type") or "")
                target = contract_assertion_target(a) if a else ""
                reason = str(c.get("detail") or c.get("reason") or "")
                goals.append({"type": ctype, "target": target, "reason": reason,
                              "attempt_no": int(r["attempt_no"] or 0)})
            return goals
        return []

    def _contract_context_for(self, task=None, project_id: str | None = None, locks: list | None = None) -> dict:
        """构造契约动态占位符上下文：{project_root}, {locked_py_files}, {locked_html_files}。"""
        pid = project_id or (task.get("project_id") if isinstance(task, dict) else None) or DEFAULT_PROJECT_ID
        proj = (getattr(self, "_project_defs", None) or {}).get(pid) or (getattr(self, "_project_defs", None) or {}).get(DEFAULT_PROJECT_ID) or {}
        root_dir = str(proj.get("root_dir") or "").strip() or _CONTRACT_WB_DIR
        raw_locks = locks if locks is not None else ((task.get("locks") if isinstance(task, dict) else None) or [])
        py_files = []
        html_files = []
        for lk in raw_locks:
            p = self._contract_resolve_path(str(lk or ""), project_root=root_dir)
            if p and os.path.isfile(p):
                low = p.lower()
                if low.endswith(".py") and p not in py_files:
                    py_files.append(p)
                elif (low.endswith(".html") or low.endswith(".htm")) and p not in html_files:
                    html_files.append(p)
        if not py_files and os.path.isdir(root_dir):
            try:
                for name in sorted(os.listdir(root_dir)):
                    if name.lower().endswith(".py"):
                        fp = os.path.join(root_dir, name)
                        if os.path.isfile(fp):
                            py_files.append(fp)
                            if len(py_files) >= 30:
                                break
            except Exception:
                pass
        if not html_files and os.path.isdir(root_dir):
            try:
                for name in sorted(os.listdir(root_dir)):
                    low = name.lower()
                    if low.endswith(".html") or low.endswith(".htm"):
                        fp = os.path.join(root_dir, name)
                        if os.path.isfile(fp):
                            html_files.append(fp)
                            if len(html_files) >= 10:
                                break
            except Exception:
                pass
        return {
            "project_id": pid,
            "project_root": root_dir,
            "locked_py_files": py_files,
            "locked_html_files": html_files,
        }

    @staticmethod
    def _contract_resolve_path(target: str, project_root: str = "") -> str:
        s = str(target or "").strip()
        if project_root and "{project_root}" in s:
            s = s.replace("{project_root}", project_root.rstrip("/\\"))
        p = os.path.expandvars(os.path.expanduser(s))
        if p and not os.path.isabs(p):
            base = project_root if (project_root and os.path.isdir(project_root)) else str(Path(__file__).resolve().parent)
            p = os.path.join(base, p)
        return p

    @staticmethod
    def _find_node_exe() -> str:
        cands = []
        env_node = os.environ.get("WOEK_NODE_EXE")
        if env_node:
            cands.append(env_node)
        cands.append(resolve_node_exe())
        which = shutil.which("node")
        if which:
            cands.append(which)
        for pat in (
            os.path.join(os.path.expanduser("~"), ".workbuddy-ai", "binaries", "node", "versions", "*", "node.exe"),
            os.path.join(os.path.expanduser("~"), ".workbuddy-ai", "binaries", "node", "versions", "*", "node"),
            r"C:\Program Files\nodejs\node.exe",
            r"C:\Program Files (x86)\nodejs\node.exe",
        ):
            try:
                cands.extend(sorted(glob.glob(pat), reverse=True))
            except Exception:
                pass
        for c in cands:
            try:
                if c and os.path.isfile(c):
                    return c
            except Exception:
                continue
        return ""

    def _run_contract_assertion(self, assertion: dict, task=None, attempt=None,
                                phase: str = "ensures", index: int = 0, ctx: dict | None = None) -> dict:
        a = assertion if isinstance(assertion, dict) else {}
        ctype = str(a.get("type") or "").strip().lower()
        base = {"phase": phase, "index": index, "type": ctype, "assertion": a}
        c = ctx if isinstance(ctx, dict) else self._contract_context_for(task=task)
        try:
            if ctype == "file_exists":
                ok, detail = self._contract_check_file_exists(a, ctx=c)
            elif ctype == "file_sha256_fixed":
                ok, detail = self._contract_check_file_sha256_fixed(a, ctx=c)
            elif ctype == "http_assert":
                ok, detail = self._contract_check_http_assert(a)
            elif ctype == "py_compile":
                ok, detail = self._contract_check_py_compile(a, ctx=c)
            elif ctype == "html_inline_js_check":
                ok, detail = self._contract_check_html_inline_js(a, ctx=c)
            elif ctype == "receipt_regex":
                ok, detail = self._contract_check_receipt_regex(a, task=task, attempt=attempt)
            else:
                ok, detail = False, "unsupported assertion type: %s" % ctype
        except Exception as e:
            ok, detail = False, "assertion error: %s" % e
        base["ok"] = bool(ok)
        base["detail"] = str(detail)
        return base

    def _run_contract_assertions(self, assertions, task=None, attempt=None, phase: str = "ensures") -> dict:
        checks = []
        failed = []
        c = self._contract_context_for(task=task)
        for i, a in enumerate(assertions or []):
            r = self._run_contract_assertion(a, task=task, attempt=attempt, phase=phase, index=i, ctx=c)
            checks.append(r)
            if not r["ok"]:
                failed.append("%s[%d] %s: %s" % (phase, i, r["type"], r["detail"]))
        return {"checks": checks, "ok": len(failed) == 0, "failed_reasons": failed, "count": len(checks)}

    def _contract_check_file_exists(self, a: dict, ctx: dict | None = None) -> tuple:
        target = str(a.get("path") or "").strip()
        if not target:
            return False, "path is required"
        pr = str((ctx or {}).get("project_root") or "")
        p = self._contract_resolve_path(target, project_root=pr)
        if not p or not os.path.exists(p):
            return False, "path not found: %s" % p
        size = os.path.getsize(p) if os.path.isfile(p) else 0
        return True, "exists%s" % (" (%d B)" % size if os.path.isfile(p) else " (dir)")

    def _contract_check_file_sha256_fixed(self, a: dict, ctx: dict | None = None) -> tuple:
        target = str(a.get("path") or "").strip()
        want = str(a.get("sha256") or "").strip().lower()
        if not target or not _SHA256_RE.match(want):
            return False, "path and sha256(64 hex) are required"
        pr = str((ctx or {}).get("project_root") or "")
        p = self._contract_resolve_path(target, project_root=pr)
        if not p or not os.path.isfile(p):
            return False, "path not found: %s" % p
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        got = h.hexdigest()
        if got != want:
            return False, "sha256 mismatch: expected %s got %s (%s)" % (want, got, p)
        return True, "sha256 ok: %s" % got

    def _contract_check_http_assert(self, a: dict) -> tuple:
        url = str(a.get("url") or "").strip()
        if not url:
            return False, "url is required"
        try:
            sp = urllib.parse.urlsplit(url)
        except Exception as e:
            return False, "invalid url: %s" % e
        host = (sp.hostname or "").strip().lower()
        if sp.scheme not in ("http", "https") or host not in CONTRACT_HTTP_HOSTS:
            return False, "host not allowed: %r (only 127.0.0.1 / localhost)" % host
        try:
            expect = int(a.get("expect_status", 200))
        except Exception:
            expect = 200
        try:
            timeout = float(a.get("timeout_s") or CONTRACT_DEFAULT_HTTP_TIMEOUT_S)
        except Exception:
            timeout = CONTRACT_DEFAULT_HTTP_TIMEOUT_S
        timeout = max(0.1, min(CONTRACT_MAX_HTTP_TIMEOUT_S, timeout))
        status = None
        body = b""
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout) as r:
                status = int(getattr(r, "status", 0) or r.getcode())
                body = r.read(CONTRACT_MAX_HTTP_BODY_BYTES)
        except urllib.error.HTTPError as e:
            status = int(e.code)
            try:
                body = e.read(CONTRACT_MAX_HTTP_BODY_BYTES)
            except Exception:
                body = b""
        except Exception as e:
            return False, "http_assert error: %s" % e
        if status != expect:
            return False, "HTTP %s != expected %d (%s)" % (status, expect, url)
        json_eq = a.get("json_eq")
        if isinstance(json_eq, dict) and json_eq:
            try:
                obj = json.loads(body.decode("utf-8", errors="replace"))
            except Exception:
                return False, "HTTP %d but response is not valid JSON" % status
            if not isinstance(obj, dict):
                return False, "HTTP %d but response JSON is not an object" % status
            mismatches = []
            for k, v in json_eq.items():
                actual = obj.get(k)
                if isinstance(v, bool):
                    same = isinstance(actual, bool) and actual == v
                else:
                    same = actual == v
                if not same:
                    mismatches.append("%s expected %r got %r" % (k, v, actual))
            if mismatches:
                return False, "HTTP %d json_eq mismatch: %s" % (status, "; ".join(mismatches[:5]))
            return True, "HTTP %d json_eq ok (%s)" % (status, ", ".join(json_eq.keys()))
        return True, "HTTP %d" % status

    def _contract_check_py_compile(self, a: dict, ctx: dict | None = None) -> tuple:
        files = a.get("files")
        if not isinstance(files, list) or not files:
            return False, "files must be a non-empty list"
        pr = str((ctx or {}).get("project_root") or "")
        used_dynamic = False
        paths = []
        for f in files:
            s = str(f or "").strip()
            if not s:
                continue
            if s == "{locked_py_files}":
                used_dynamic = True
                for dp in (ctx or {}).get("locked_py_files") or []:
                    if dp not in paths:
                        paths.append(dp)
            else:
                rp = self._contract_resolve_path(s, project_root=pr)
                if rp and rp not in paths:
                    paths.append(rp)
        if not paths:
            if used_dynamic:
                return True, "no .py files to compile (skipped)"
            return False, "files must be a non-empty list"
        missing = [p for p in paths if not os.path.isfile(p)]
        if missing:
            return False, "file not found: %s" % missing[0]
        try:
            timeout = float(a.get("timeout_s") or CONTRACT_PY_COMPILE_TIMEOUT_S)
        except Exception:
            timeout = CONTRACT_PY_COMPILE_TIMEOUT_S
        cmd = [sys.executable, "-m", "py_compile", *paths]
        try:
            cp = subprocess.run(
                cmd, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=timeout, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired:
            return False, "py_compile timeout after %.1fs" % timeout
        except Exception as e:
            return False, "py_compile error: %s" % e
        if cp.returncode == 0:
            return True, "py_compile ok (%d files)" % len(paths)
        err = (cp.stderr or cp.stdout or "").strip()
        return False, "py_compile failed (rc=%d): %s" % (cp.returncode, err[-400:])

    def _contract_check_html_inline_js(self, a: dict, ctx: dict | None = None) -> tuple:
        target = str(a.get("path") or "").strip()
        if not target:
            return False, "path is required"
        pr = str((ctx or {}).get("project_root") or "")
        if target == "{locked_html_files}":
            targets = list((ctx or {}).get("locked_html_files") or [])
            if not targets:
                return True, "no .html files to check (skipped)"
        else:
            targets = [self._contract_resolve_path(target, project_root=pr)]
        total_blocks = 0
        checked_files = 0
        node_used = ""
        for p in targets:
            if not p or not os.path.isfile(p):
                return False, "path not found: %s" % p
            try:
                html = Path(p).read_text(encoding="utf-8", errors="replace")
            except Exception as e:
                return False, "read html error: %s" % e
            blocks = []
            for m in re.finditer(r"<script\b([^>]*)>(.*?)</script>", html, flags=re.S | re.I):
                attrs = m.group(1) or ""
                body = m.group(2) or ""
                if re.search(r"\bsrc\s*=", attrs, flags=re.I):
                    continue
                tm = re.search(r"\btype\s*=\s*[\"']?([^\"'\s>]+)", attrs, flags=re.I)
                if tm:
                    mime = tm.group(1).strip().lower()
                    if mime not in ("text/javascript", "application/javascript", "module",
                                    "application/ecmascript", "text/ecmascript"):
                        continue
                if not body.strip():
                    continue
                blocks.append(body)
            checked_files += 1
            if not blocks:
                ext_scripts = re.findall(r'''<script\b[^>]*\bsrc=["']([^"']+)["'][^>]*>''', html, flags=re.I)
                base_dir = os.path.dirname(os.path.abspath(p))
                for src_url in ext_scripts:
                    if src_url.startswith(("http://", "https://", "//")):
                        continue
                    rel = src_url.split("?", 1)[0].lstrip("/")
                    if rel.startswith("workbench/"):
                        rel = rel[len("workbench/"):]
                    cand = os.path.normpath(os.path.join(base_dir, rel))
                    if not os.path.isfile(cand):
                        continue
                    node = self._find_node_exe()
                    if not node:
                        return False, "node executable not found"
                    node_used = node
                    cp = subprocess.run(
                        [node, "--check", cand],
                        capture_output=True, text=True, encoding="utf-8", errors="replace",
                        timeout=CONTRACT_NODE_CHECK_TIMEOUT_S,
                        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                    )
                    if cp.returncode != 0:
                        err = (cp.stderr or cp.stdout or "").strip()
                        return False, "node --check failed in %s (rc=%d): %s" % (rel, cp.returncode, err[-360:])
                    total_blocks += 1
                continue
            node = self._find_node_exe()
            if not node:
                return False, "node executable not found (tried WOEK_NODE_EXE / D:\\node.exe / PATH / bundled)"
            node_used = node
            js = "\n;\n".join(blocks)
            tmp_path = ""
            try:
                with tempfile.NamedTemporaryFile("w", suffix=".js", encoding="utf-8", delete=False) as tf:
                    tf.write(js)
                    tmp_path = tf.name
                cp = subprocess.run(
                    [node, "--check", tmp_path],
                    capture_output=True, text=True, encoding="utf-8", errors="replace",
                    timeout=CONTRACT_NODE_CHECK_TIMEOUT_S,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
            except subprocess.TimeoutExpired:
                return False, "node --check timeout (%s)" % os.path.basename(p)
            except Exception as e:
                return False, "node --check error: %s" % e
            finally:
                if tmp_path:
                    try:
                        os.unlink(tmp_path)
                    except Exception:
                        pass
            if cp.returncode != 0:
                err = (cp.stderr or cp.stdout or "").strip()
                return False, "node --check failed in %s (rc=%d): %s" % (os.path.basename(p), cp.returncode, err[-360:])
            total_blocks += len(blocks)
        if total_blocks == 0:
            return True, "no inline <script> blocks to check (%d files)" % checked_files
        return True, "node --check ok (%d files, %d blocks, node=%s)" % (checked_files, total_blocks, node_used)

    @staticmethod
    def _contract_check_receipt_regex(a: dict, task=None, attempt=None) -> tuple:
        pattern = a.get("pattern")
        if not isinstance(pattern, str) or not pattern.strip():
            return False, "pattern is required"
        try:
            rx = re.compile(pattern)
        except re.error as e:
            return False, "invalid regex: %s" % e
        res = (attempt or {}).get("result") or {}
        hay = "%s\n%s" % (str(res.get("raw_reply") or ""), str(res.get("summary") or ""))
        m = rx.search(hay)
        if not m:
            return False, "pattern not matched: %s" % pattern
        return True, "pattern matched: %r" % (m.group(0)[:120])

    def _record_contract_blocked(self, task_id: str, reasons: list, checks: list):
        """同一失败签名只记一次审计，避免每 tick 刷屏。"""
        sig = _dumps(reasons)
        with self._contract_block_lock:
            if self._contract_block_sig.get(task_id) == sig:
                return
            self._contract_block_sig[task_id] = sig
        self.emit("task.contract_blocked", task_id=task_id, actor="scheduler",
                  payload={"phase": "requires", "reasons": reasons, "checks": checks})

    def _clear_contract_blocked(self, task_id: str):
        with self._contract_block_lock:
            self._contract_block_sig.pop(task_id, None)
