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


class AgentsMixin:
    def _default_agent_defs(self) -> list:
        return [
            {"id": "agent-1", "name": AGENTS["agent-1"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
            {"id": "agent-2", "name": AGENTS["agent-2"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
            {"id": "agent-3", "name": AGENTS["agent-3"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
        ]

    def _load_agents(self):
        defs = None
        if self.agents_path.exists():
            migrate_agents_json(str(self.agents_path))
            try:
                raw = json.loads(self.agents_path.read_text(encoding="utf-8"))
                items = raw.get("agents") if isinstance(raw, dict) else raw
                if isinstance(items, list):
                    defs = []
                    seen = set()
                    for it in items:
                        if not isinstance(it, dict):
                            continue
                        aid = str(it.get("id") or "").strip()
                        if not aid or aid in seen:
                            continue
                        seen.add(aid)
                        mode = str(it.get("mode") or ("builtin" if aid in BUILTIN_AGENT_IDS else "mcp")).strip().lower()
                        if aid in BUILTIN_AGENT_IDS:
                            mode = mode if mode in AGENT_MODES else "builtin"
                        elif mode not in ("cdp", "mcp", "cli"):
                            mode = "mcp"
                        try:
                            caps = normalize_capabilities(it.get("capabilities"))
                        except WorkbenchError:
                            caps = []
                        defs.append({
                            "id": aid,
                            "name": str(it.get("name") or aid),
                            "builtin": aid in BUILTIN_AGENT_IDS,
                            "mode": mode,
                            "config": it.get("config") if isinstance(it.get("config"), dict) else {},
                            "capabilities": caps,
                        })
            except Exception:
                defs = None
        if not defs:
            defs = self._default_agent_defs()
        have = {d["id"] for d in defs}
        for d in self._default_agent_defs():
            if d["id"] not in have:
                defs.append(d)
        self._set_agent_defs(defs)
        if not self.agents_path.exists():
            self._save_agents()

    def _set_agent_defs(self, defs: list):
        self._agent_defs = {d["id"]: d for d in defs}
        self._agent_order = [d["id"] for d in defs]

    def _save_agents(self):
        payload = {"version": 1, "agents": [self._agent_defs[aid] for aid in self._agent_order]}
        tmp = self.agents_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(str(tmp), str(self.agents_path))

    def _build_adapter_for(self, d: dict):
        aid = str(d.get("id") or "")
        mode = str(d.get("mode") or "builtin").strip().lower()
        cfg = d.get("config") if isinstance(d.get("config"), dict) else {}
        name = str(d.get("name") or aid)
        if mode == "builtin":
            if aid == "agent-3":
                return DSHAdapter()
            if aid == "agent-1":
                return NiziAdapter()
            if aid == "agent-2":
                return UnimplementedAdapter("agent-2", name, "qwenwork-cdp:9222")
            return UnimplementedAdapter(aid, name, str(cfg.get("channel") or ("builtin:" + aid)))
        if mode == "cdp":
            kw = {}
            for k in ("profile", "driver", "node", "timeout_s", "poll_timeout_s",
                      "send_timeout_s", "offload_threshold", "text_style"):
                if k in cfg:
                    kw[k] = cfg[k]
            cdp_url = str(cfg.get("cdp") or cfg.get("cdp_url") or "http://127.0.0.1:9223")
            return GenericCdpAdapter(
                cdp_url=cdp_url, id=aid, name=name,
                channel=str(cfg.get("channel") or ("cdp:" + cdp_url)), **kw)
        if mode == "mcp":
            kw = {}
            for k in ("transport", "command", "args", "env", "cwd", "url", "headers",
                      "tool_name", "prompt_arg", "extra_args", "timeout_s", "text_style"):
                if k in cfg:
                    kw[k] = cfg[k]
            transport = str(kw.get("transport") or (
                "http" if (cfg.get("url") and not cfg.get("command")) else "stdio")).strip().lower()
            kw["transport"] = transport
            return GenericMcpAdapter(
                id=aid, name=name, channel=str(cfg.get("channel") or ("mcp:" + transport)), **kw)
        if mode == "cli":
            kw = {}
            for k in ("command", "args", "prompt_mode", "cwd", "env", "timeout_s",
                      "version_args", "offload_threshold", "text_style"):
                if k in cfg:
                    kw[k] = cfg[k]
            return GenericCliAdapter(
                id=aid, name=name,
                channel=str(cfg.get("channel") or ("cli:" + str(cfg.get("command") or ""))),
                on_log=self._on_cli_log, **kw)
        return UnimplementedAdapter(aid, name, str(cfg.get("channel") or ("unknown:" + mode)))

    @staticmethod
    def _validate_agent_config(mode: str, cfg: dict):
        if mode == "mcp":
            transport = str(cfg.get("transport") or (
                "http" if (cfg.get("url") and not cfg.get("command")) else "stdio")).strip().lower()
            if transport not in ("stdio", "http"):
                raise WorkbenchError("mcp transport must be 'stdio' or 'http'", 400)
            if transport == "http" and not str(cfg.get("url") or "").strip():
                raise WorkbenchError("mcp http transport requires config.url", 400)
            if transport == "stdio" and not str(cfg.get("command") or "").strip():
                raise WorkbenchError("mcp stdio transport requires config.command", 400)
        elif mode == "cdp":
            p = cfg.get("profile")
            if p is not None and not isinstance(p, (dict, str)):
                raise WorkbenchError("cdp config.profile must be an object or path string", 400)
        elif mode == "cli":
            cmd = cfg.get("command")
            if not isinstance(cmd, str) or not cmd.strip():
                raise WorkbenchError("cli config.command is required (executable path or name)", 400)
            pm = str(cfg.get("prompt_mode") or "stdin").strip().lower()
            if pm not in ("stdin", "arg", "file"):
                raise WorkbenchError("cli config.prompt_mode must be 'stdin', 'arg' or 'file'", 400)
            args = cfg.get("args")
            if args is not None and (not isinstance(args, list) or any(not isinstance(a, str) for a in args)):
                raise WorkbenchError("cli config.args must be a list of strings", 400)
            if cfg.get("cwd") is not None and not isinstance(cfg.get("cwd"), str):
                raise WorkbenchError("cli config.cwd must be a string", 400)
            env = cfg.get("env")
            if env is not None and not isinstance(env, dict):
                raise WorkbenchError("cli config.env must be an object", 400)
            va = cfg.get("version_args")
            if va is not None and (not isinstance(va, list) or any(not isinstance(a, str) for a in va)):
                raise WorkbenchError("cli config.version_args must be a list of strings", 400)
            if cfg.get("timeout_s") is not None:
                try:
                    ts = float(cfg.get("timeout_s"))
                except Exception:
                    raise WorkbenchError("cli config.timeout_s must be a number", 400)
                if ts <= 0:
                    raise WorkbenchError("cli config.timeout_s must be > 0", 400)
            if cfg.get("offload_threshold") is not None:
                try:
                    int(cfg.get("offload_threshold"))
                except Exception:
                    raise WorkbenchError("cli config.offload_threshold must be an integer", 400)

    def _agent_name(self, aid: str) -> str:
        d = self._agent_defs.get(aid)
        if d:
            return str(d.get("name") or aid)
        return AGENTS.get(aid, aid or "待分配")

    def _public_agent(self, aid: str) -> dict:
        d = self._agent_defs.get(aid) or {}
        ad = self.adapters.get(aid)
        return {
            "id": aid,
            "name": str(d.get("name") or aid),
            "mode": str(d.get("mode") or "builtin"),
            "builtin": bool(d.get("builtin")),
            "channel": getattr(ad, "channel", ""),
            "capabilities": list(d.get("capabilities") or []),
            "config": mask_agent_config(d.get("config") or {}),
        }

    def list_agents(self) -> dict:
        with self.lock:
            return {"agents": [self._public_agent(aid) for aid in self._agent_order]}

    def create_agent(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        aid = str(body.get("id") or "").strip()
        if not AGENT_ID_RE.match(aid):
            raise WorkbenchError("invalid agent id: %r (must match ^[a-z0-9][a-z0-9_-]{1,23}$)" % aid, 400)
        mode = str(body.get("mode") or "").strip().lower()
        if mode not in ("cdp", "mcp", "cli"):
            raise WorkbenchError("mode must be 'cdp', 'mcp' or 'cli'", 400)
        cfg = body.get("config")
        if cfg is None:
            cfg = {}
        if not isinstance(cfg, dict):
            raise WorkbenchError("config must be an object", 400)
        self._validate_agent_config(mode, cfg)
        caps = normalize_capabilities(body.get("capabilities"))
        with self.lock:
            if aid in self._agent_defs:
                raise WorkbenchError("agent already exists: %s" % aid, 409)
            name = str(body.get("name") or aid).strip() or aid
            d = {"id": aid, "name": name, "builtin": False, "mode": mode, "config": cfg,
                 "capabilities": caps}
            defs = [self._agent_defs[a] for a in self._agent_order] + [d]
            self._set_agent_defs(defs)
            try:
                self.adapters[aid] = self._build_adapter_for(d)
            except Exception:
                self._set_agent_defs([x for x in defs if x["id"] != aid])
                self.adapters.pop(aid, None)
                raise
            self._save_agents()
            self.emit("agent.created", actor=actor, payload={"id": aid, "mode": mode, "name": name})
            return self._public_agent(aid)

    def update_agent(self, aid: str, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        with self.lock:
            old = self._agent_defs.get(aid)
            if not old:
                raise WorkbenchError("agent not found: %s" % aid, 404)
            new = {"id": aid, "name": old.get("name") or aid, "builtin": bool(old.get("builtin")),
                   "mode": old.get("mode") or "builtin", "config": dict(old.get("config") or {}),
                   "capabilities": list(old.get("capabilities") or [])}
            if "name" in body:
                nm = str(body["name"] or "").strip()
                if not nm:
                    raise WorkbenchError("name must be non-empty", 400)
                new["name"] = nm
            if "capabilities" in body:
                new["capabilities"] = normalize_capabilities(body.get("capabilities"))
            if "mode" in body:
                mode = str(body["mode"] or "").strip().lower()
                allowed = AGENT_MODES if new["builtin"] else ("cdp", "mcp", "cli")
                if mode not in allowed:
                    raise WorkbenchError("mode must be one of %s" % (list(allowed),), 400)
                new["mode"] = mode
            if "config" in body:
                cfg = body["config"]
                if not isinstance(cfg, dict):
                    raise WorkbenchError("config must be an object", 400)
                new["config"] = cfg
            self._validate_agent_config(new["mode"], new["config"])
            changed = (new["mode"] != old.get("mode")) or (new["config"] != (old.get("config") or {}))
            defs = [new if a == aid else self._agent_defs[a] for a in self._agent_order]
            self._set_agent_defs(defs)
            if changed:
                try:
                    self.adapters[aid] = self._build_adapter_for(new)
                except Exception:
                    self._set_agent_defs([old if a == aid else self._agent_defs[a] for a in self._agent_order])
                    raise
            else:
                ad = self.adapters.get(aid)
                if ad is not None:
                    try:
                        ad.name = new["name"]
                    except Exception:
                        pass
            self._save_agents()
            self.emit("agent.updated", actor=actor,
                      payload={"id": aid, "mode": new["mode"],
                               "fields": sorted(k for k in body.keys() if k != "by")})
            return self._public_agent(aid)

    def delete_agent(self, aid: str, actor: str = "user") -> dict:
        with self.lock:
            d = self._agent_defs.get(aid)
            if not d:
                raise WorkbenchError("agent not found: %s" % aid, 404)
            if d.get("builtin"):
                raise WorkbenchError("cannot delete builtin agent: %s" % aid, 400)
            defs = [self._agent_defs[a] for a in self._agent_order if a != aid]
            self._set_agent_defs(defs)
            ad = self.adapters.pop(aid, None)
            if ad is not None and hasattr(ad, "close"):
                try:
                    ad.close()
                except Exception:
                    pass
            self._save_agents()
            self.emit("agent.deleted", actor=actor, payload={"id": aid})
            return {"ok": True, "id": aid, "deleted": True,
                    "agents": [self._public_agent(a) for a in self._agent_order]}

    def probe_agent(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        mode = str(body.get("mode") or "").strip().lower()
        if mode not in ("cdp", "mcp", "cli"):
            raise WorkbenchError("mode must be 'cdp', 'mcp' or 'cli'", 400)
        cfg = body.get("config")
        if cfg is None:
            cfg = {k: v for k, v in body.items() if k not in ("mode", "by")}
        if not isinstance(cfg, dict):
            raise WorkbenchError("config must be an object", 400)
        self._validate_agent_config(mode, cfg)
        pid = str(body.get("id") or ("probe-" + mode))
        d = {"id": pid, "name": str(body.get("name") or pid), "builtin": False, "mode": mode, "config": cfg}
        try:
            ad = self._build_adapter_for(d)
        except Exception as e:
            return {"ok": False, "mode": mode, "error": str(e)[:300]}
        if mode == "cli":
            try:
                res = ad.probe_cli()
            except Exception as e:
                res = {"ok": False, "error": str(e)[:300]}
            if not isinstance(res, dict):
                res = {"ok": False, "error": "probe_cli returned non-object"}
            out = {"ok": bool(res.get("ok")), "mode": "cli",
                   "resolved_command": res.get("resolved_command"),
                   "returncode": res.get("returncode"),
                   "version_output": res.get("version_output") or "",
                   "latency_ms": res.get("latency_ms")}
            if not out["ok"]:
                out["error"] = res.get("error") or ("version probe exited with %s" % res.get("returncode"))
            return out
        if mode == "cdp":
            try:
                res = ad.inspect()
            except Exception as e:
                res = {"ok": False, "error": str(e)[:300]}
            if not isinstance(res, dict):
                res = {"ok": False, "error": "inspect returned non-object"}
            out = {"ok": bool(res.get("ok")), "mode": "cdp", "inspect": res,
                   "draft": res.get("draft") or {}, "title": res.get("title") or "",
                   "counts": res.get("counts") or {}}
            if not out["ok"]:
                out["error"] = res.get("error") or "inspect failed"
            return out
        try:
            res = ad.list_tools()
        except Exception as e:
            res = {"ok": False, "error": str(e)[:300]}
        try:
            if hasattr(ad, "close"):
                ad.close()
        except Exception:
            pass
        if not isinstance(res, dict) or not res.get("ok"):
            return {"ok": False, "mode": "mcp",
                    "error": (res or {}).get("error") or "list_tools failed"}
        tools_out = []
        for t in res.get("tools") or []:
            if not isinstance(t, dict):
                continue
            schema = t.get("inputSchema") if isinstance(t.get("inputSchema"), dict) else {}
            props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
            required = schema.get("required") if isinstance(schema.get("required"), list) else []
            fields = []
            for fname, fschema in props.items():
                fschema = fschema if isinstance(fschema, dict) else {}
                fields.append({"name": fname, "type": fschema.get("type"),
                               "required": fname in required,
                               "description": fschema.get("description") or ""})
            tools_out.append({"name": t.get("name"), "description": t.get("description") or "",
                              "input_fields": fields, "inputSchema": schema})
        return {"ok": True, "mode": "mcp", "transport": getattr(ad, "transport", ""),
                "tools": tools_out, "tool_count": len(tools_out),
                "tool_name": res.get("tool_name"), "tool_found": res.get("tool_found")}

    @staticmethod
    def _cli_probe_first_file(patterns) -> str:
        """纯文件存在性探测：按通配列表顺序返回首个真实存在的文件路径（无 shell、无子进程）。"""
        for pat in patterns:
            try:
                for hit in sorted(glob.glob(str(pat)), reverse=True):
                    if os.path.isfile(hit):
                        return os.path.abspath(hit)
            except Exception:
                continue
        return ""

    @staticmethod
    def _cli_probe_which(names) -> str:
        """shutil.which 探测：按顺序返回首个解析到的可执行绝对路径。"""
        for name in names:
            try:
                w = shutil.which(name)
                if w:
                    return os.path.abspath(w)
            except Exception:
                continue
        return ""

    def get_cli_presets(self, fresh: bool = False) -> list:
        """带 30s TTL 缓存的本地环境 CLI 预设探测（fresh=True 立即重扫；纯文件存在性/which，严禁 shell=True）。"""
        now = time.monotonic()
        cached = self._cli_presets_cache
        if not fresh and cached and cached[0] > now:
            return [dict(x) for x in cached[1]]
        presets = self._compute_cli_presets()
        self._cli_presets_cache = (time.monotonic() + 30.0, presets)
        return [dict(x) for x in presets]

    def _compute_cli_presets(self) -> list:
        """按本机实时环境动态生成 CLI 预设列表（纯文件存在性 / which / node.exe 探测，严禁 shell=True）。

        每项字段：{id, name, installed, command, resolved_command, args, prompt_mode, version_args, hint}
        - installed=True 时 command 与 resolved_command 均为本机真实存在的绝对路径；
        - installed=False 时 command 为推荐兜底命令名、resolved_command 为空串；
        - args 支持 {prompt}/{brief_file}/{task_id} 占位符；prompt_mode ∈ stdin|arg|file。
        """
        home = os.path.expanduser("~")
        local = os.environ.get("LOCALAPPDATA") or os.path.join(home, "AppData", "Local")
        roaming = os.environ.get("APPDATA") or os.path.join(home, "AppData", "Roaming")
        node_exe = self._find_node_exe()

        def _first(*paths):
            for p in paths:
                if p and os.path.isfile(p):
                    return os.path.abspath(p)
            return ""

        def _mk(pid, name, installed, command, resolved, args, prompt_mode, version_args, hint):
            cmd = os.path.abspath(command) if command and os.path.isfile(command) else str(command or "")
            res = os.path.abspath(resolved) if resolved and os.path.isfile(resolved) else str(resolved or "")
            return {
                "id": pid, "name": name, "installed": bool(installed),
                "command": str(cmd), "resolved_command": str(res),
                "args": list(args), "prompt_mode": prompt_mode,
                "version_args": list(version_args), "hint": str(hint or ""),
            }

        presets = []

        # 1) agy（Antigravity CLI：桌面端 language_server.exe agentapi）
        agy_ls = self._cli_probe_first_file((
            os.path.join(local, "Programs", "antigravity", "resources", "bin", "language_server.exe"),
        ))
        agy_node = self._cli_probe_first_file((
            os.path.join(roaming, "Antigravity", "bin", "agy-node.cmd"),
            os.path.join(home, ".gemini", "antigravity", "bin", "agentapi.bat"),
        ))
        agy_cmd = agy_ls or agy_node or self._cli_probe_which(("agy", "agentapi"))
        presets.append(_mk(
            "agy", "Antigravity CLI (agy)", bool(agy_cmd),
            agy_cmd or "agy", agy_cmd,
            ["agentapi", "new-conversation", "{prompt}"], "arg", ["agentapi", "--help"],
            "Antigravity language_server agentapi（需 ANTIGRAVITY_LS_ADDRESS）；agy-node.cmd 为 node 启动器"
        ))

        # 2) workbuddy_intl（WorkBuddy 国际版 WorkBuddyAI + 内置 agent-cli）
        wb_app = self._cli_probe_first_file((
            r"D:\cad\WorkBuddyAI\WorkBuddyAI.exe",
            os.path.join(local, "Programs", "WorkBuddyAI", "WorkBuddyAI.exe"),
        ))
        wb_cli = self._cli_probe_first_file((
            r"D:\cad\WorkBuddyAI\versions\*\resources\app.asar.unpacked\cli\bin\codebuddy",
            r"D:\cad\WorkBuddyAI\versions\*\resources\app.asar.unpacked\cli\dist\codebuddy-lite-wb.mjs",
        ))
        if wb_cli and node_exe:
            wb_intl_cmd = node_exe
            wb_intl_args = [wb_cli, "-p", "{prompt}"]
            wb_intl_ver = [wb_cli, "--version"]
        else:
            wb_intl_cmd = wb_app or wb_cli
            wb_intl_args = ["-p", "{prompt}"]
            wb_intl_ver = ["--version"]
        presets.append(_mk(
            "workbuddy_intl", "WorkBuddy 国际版 (WorkBuddyAI)", bool(wb_intl_cmd),
            wb_intl_cmd or "workbuddy", wb_intl_cmd,
            wb_intl_args, "arg", wb_intl_ver,
            "WorkBuddyAI 5.12.5 内置 @genie/agent-cli 2.181.0，-p/--print 非交互"
        ))

        # 3) workbuddy（本机 WorkBuddy 内置 CLI，workbuddy-ai 发行版）
        wb_local_cli = self._cli_probe_first_file((
            os.path.join(home, ".workbuddy-ai", "binaries", "cli", "*", "codebuddy"),
            os.path.join(home, ".workbuddy-cli", "codebuddy"),
        )) or self._cli_probe_which(("workbuddy", "wb", "codebuddy-code"))
        wb_local_cmd = wb_local_cli
        if wb_local_cli and node_exe and not wb_local_cli.lower().endswith(".exe"):
            wb_local_cmd = node_exe
        presets.append(_mk(
            "workbuddy", "WorkBuddy 本机版", bool(wb_local_cmd),
            wb_local_cmd or "workbuddy", wb_local_cmd,
            ([wb_local_cli, "-p", "{prompt}"] if wb_local_cli and wb_local_cmd == node_exe else ["-p", "{prompt}"]),
            "arg", ["--version"],
            "本机 WorkBuddy 内置 CLI；未检出独立入口时回退到 workbuddy_intl 或内置桥"
        ))

        # 4) qwenwork（千问办公 Qwen CLI）
        qwen_cli = self._cli_probe_first_file((
            r"D:\tool\qianwen-cli\qianwen.cmd",
            os.path.join(home, "qianwen-cli", "qianwen.cmd"),
        )) or self._cli_probe_which(("qianwen", "qwen"))
        presets.append(_mk(
            "qwenwork", "千问办公 (Qwen CLI)", bool(qwen_cli),
            qwen_cli or "qianwen", qwen_cli,
            ["chat", "create", "{prompt}"], "arg", ["--version"],
            "qianwen chat create [prompt]（Qwen CLI 1.9.0）；QwenWork 桌面端无独立 CLI"
        ))

        # 5) qoder（Qoder / qooder）
        qoder_cli = self._cli_probe_first_file((
            r"D:\Qoder CN IDE\bin\code.cmd",
            r"D:\Qoder CN\bin\code.cmd",
            os.path.join(home, ".qoder-cn", "entry", "qoder-cn.cmd"),
        )) or self._cli_probe_which(("qoder-cn", "qodercn", "qoder"))
        presets.append(_mk(
            "qoder", "Qoder (qooder)", bool(qoder_cli),
            qoder_cli or "qoder-cn", qoder_cli,
            ["{prompt}"], "stdin", ["--version"],
            "Qoder CN IDE CLI（VSCode 系，支持 stdin '-'）；qoder-cn.cmd 为 dispatcher"
        ))

        # 6) doubaowork（豆包工作 / Trae / Doubao）
        doubao_cli = self._cli_probe_which(("doubao", "trae", "doubaowork"))
        presets.append(_mk(
            "doubaowork", "豆包工作 (DoubaoWork / Trae)", bool(doubao_cli),
            doubao_cli or "doubao", doubao_cli,
            ["{prompt}"], "arg", ["--version"],
            "本机未检出独立 CLI（仅残留空目录与配置）；兜底命令名 doubao / trae，需自行安装"
        ))

        # 7) codebuddy（CodeBuddy CLI）
        cb_cli = self._cli_probe_first_file((
            r"D:\CodeBuddy\bin\buddy.cmd",
            os.path.join(local, "Programs", "CodeBuddy", "bin", "buddy.cmd"),
        )) or self._cli_probe_which(("buddy", "codebuddy"))
        presets.append(_mk(
            "codebuddy", "CodeBuddy CLI", bool(cb_cli),
            cb_cli or "buddy", cb_cli,
            ["{prompt}"], "stdin", ["--version"],
            "CodeBuddy 1.106.1（VSCode 系，支持 stdin '-'）；与 WorkBuddy 内置 codebuddy 非同一入口"
        ))

        # 8~11) 保留原有通用预设 claude / codex / gemini / custom
        claude = self._cli_probe_which(("claude",))
        presets.append(_mk("claude", "Claude Code CLI", bool(claude), claude or "claude", claude,
                           ["-p", "{prompt}"], "arg", ["--version"], 'claude -p "{prompt}"（非交互打印模式）'))
        codex = self._cli_probe_which(("codex",))
        presets.append(_mk("codex", "Codex CLI", bool(codex), codex or "codex", codex,
                           ["exec", "{prompt}"], "arg", ["--version"], 'codex exec "{prompt}"'))
        gemini = self._cli_probe_which(("gemini",))
        presets.append(_mk("gemini", "Gemini CLI", bool(gemini), gemini or "gemini", gemini,
                           ["-p", "{prompt}"], "arg", ["--version"], 'gemini -p "{prompt}"'))
        presets.append(_mk("custom", "自定义 CLI", False, "", "", [], "stdin", ["--version"],
                           "自行填写 command / args / prompt_mode"))
        return presets
