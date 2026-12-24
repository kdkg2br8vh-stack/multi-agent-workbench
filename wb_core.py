# -*- coding: utf-8 -*-
"""wb_core.py —— 多agent协作工作台 · 编排核心（阶段 B）

职责（设计稿 v2 §3/§4/§5/§6）：
- SQLite WAL 持久化：tasks / attempts / plans / coordinators / meta
- 不可变追加审计日志：events.jsonl（固定 8 字段 {ts, kind, task_id, attempt_no, plan_id, coordinator_id, actor, payload}）
- v2 状态机：blocked / queued / dispatching / running / needs_review / accepted -> done / rejected / failed / cancelled
- 轮次隔离：attempts[] 记录 attempt_no / dispatch_id / cursor_before / anchor / result / review；打回重派 attempt_no+1；验收只认最新轮次
- 崩溃恢复：启动时对残留 dispatching/running 只 poll() 对账一次，无法确认 → failed(reason=service_restarted)，绝不自动重发
- 硬编码确认闸：协调者无派发接口；/api/plans/{id}/confirm 校验勾选子集依赖闭包（下游勾选而上游未勾选且未显式解除依赖 → 拒绝）
- 单 agent 串行队列、跨 agent 并行；发送前落库 dispatching + dispatch_id + cursor_before
- T-007 路径写锁：tasks.locks_json 自动迁移；路径统一小写/正斜杠/去尾斜杠；完全相等或父子包含即冲突；派发前互斥、board 标 lock_waiting/lock_holders、审计去重
- 人工补录回执 manual-receipt、验收 review（accept/reject）、前置失败人工解除阻塞 unblock
- 协调者注册表：coordinators.json（manual 默认启用 + 其余适配器槽位）
- 自动结项总结：任务 done 时统一钩子；plan 全 done → plan 总结，无 plan_id 批次全清 → batch 总结；
  summaries 表按 (scope_kind, scope_id) 唯一去重，客观聚合 Markdown 落库 + SSE plan.summarized
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import queue
import glob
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

import wb_memory
from wb_adapters import (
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
from wb_coordinators import (
    CoordinatorError,
    DEFAULT_CONSTRAINTS as COORDINATOR_CONSTRAINTS,
    PROTOCOL as COORDINATOR_PROTOCOL,
    extract_json_object,
    make_coordinator,
)

DEFAULT_DATA_DIR = r"D:\woek\系统数据区\多agent工作台"

# 自动验收引擎（任务 T-20261221-004）：manual / rule / coordinator
REVIEW_MODES = ("manual", "rule", "coordinator")
DEFAULT_REVIEW_MODE = "manual"
DEFAULT_MAX_AUTO_RETRIES = 2
MAX_AUTO_RETRIES_CAP = 10
REVIEW_SYSTEM_PROMPT = """你是多 agent 协作工作台的自动验收评审员。只输出一个 JSON 对象，不要输出解释文字。
字段：
- decision: "accept" 或 "reject"
- checks: 数组，每项 {item: 验收标准原文, ok: true/false, reason: 简短理由}
- notes: 字符串，总体结论（≤200 字）
必须依据给出的任务说明、验收标准、本轮回执与规则校验结果做判断，不得臆造证据。"""

AGENTS = {
    "nizi": "逆子 · WorkBuddy",
    "shuzi": "竖子 · QwenWork",
    "wuer": "吾儿 · DSH",
}

# 动态 Agent 注册表（任务 T-20261222-007）：agents.json 持久化；内置泳道保留，支持动态新增/编辑/删除自定义 Agent
BUILTIN_AGENT_IDS = ("nizi", "shuzi", "wuer")
AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,23}$")
AGENT_MODES = ("builtin", "cdp", "mcp", "cli")

# T-20261223-001（v4 P0）：能力池路由 + 结构化接力信封
CAPABILITY_RE = re.compile(r"^@[a-z0-9][a-z0-9_-]{0,31}$")
CAPABILITY_TAG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
PINNED_TOKEN_RE = re.compile(r"[A-Z][A-Z0-9_-]{4,}")
HANDOFF_HEAD_CHARS = 220
HANDOFF_TAIL_CHARS = 220
HANDOFF_LEGACY_SUMMARY_CHARS = 400

# T-20261223-004（v4.2）：Rattle 式契约验收引擎 —— requires 派发前门禁 / ensures 交卷后硬核验
CONTRACT_ASSERT_TYPES = (
    "file_exists",
    "file_sha256_fixed",
    "http_assert",
    "py_compile",
    "html_inline_js_check",
    "receipt_regex",
)
CONTRACT_HTTP_HOSTS = ("127.0.0.1", "localhost")
CONTRACT_DEFAULT_HTTP_TIMEOUT_S = 5.0
CONTRACT_MAX_HTTP_TIMEOUT_S = 60.0
CONTRACT_PY_COMPILE_TIMEOUT_S = 30.0
CONTRACT_NODE_CHECK_TIMEOUT_S = 30.0
CONTRACT_MAX_ASSERTIONS = 64
CONTRACT_MAX_HTTP_BODY_BYTES = 256 * 1024
CONTRACT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,31}$")
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
PINNED_DRIVER_PATH = r"D:\woek\能力区\WorkBuddy桥\wb_cdp_drive.mjs"
PINNED_DRIVER_SHA256 = "80b9de1e96cca986cc9dc05334ed4959639bd21e7a122270aad2f250da8fad01"
_CONTRACT_WB_DIR = str(Path(__file__).resolve().parent)
CONTRACT_DEFAULT_SKILL_PROMPT = (
    "【Spec-First 契约驱动开发规程】先读清本轮机械核验清单（requires/ensures 每条断言与期望值）再动手；"
    "严格分离三段工作：①实现修改（只改目标文件，不动断言/核验配置）②契约断言核验（逐条核对 ensures 期望）"
    "③最小复现自测（独立跑真实命令/接口并保留原始输出）；严禁通过篡改、绕过、弱化断言或伪造输出凑通过；"
    "交卷前逐条确认零失败项，并在回执 verify 写明核验命令与结果。"
)


def default_contract_templates() -> list:
    """预置 4 套可编辑内置契约模板（3 套全项目通用 + 1 套 8096 工作台防篡改；v2 自动升级迁移）。"""
    return [
        {
            "id": "backend_py_safe",
            "name": "通用 Python 后端安全契约",
            "description": "跨项目通用：自动校验任务锁定的 .py 文件（或项目根 .py）语法编译 + 回执关键字核验",
            "builtin": True,
            "skill_prompt": CONTRACT_DEFAULT_SKILL_PROMPT + (
                " 本契约要点（跨项目通用）：实现修改只动目标 .py 文件；"
                "契约核验 = py_compile 目标 .py 文件 + 回执包含验证结论；"
                "最小复现自测 = 贴出 py_compile 与核心单测/接口原始输出。"
            ),
            "requires": [],
            "ensures": [
                {"type": "py_compile", "files": ["{locked_py_files}"]},
                {"type": "receipt_regex", "pattern": r"验收|回执|完成|PASS|OK"},
            ],
        },
        {
            "id": "frontend_html_safe",
            "name": "通用前端 HTML/JS 安全契约",
            "description": "跨项目通用：自动校验任务锁定的 .html 文件（或项目根 .html）内联 JS 语法 + 回执关键字核验",
            "builtin": True,
            "skill_prompt": CONTRACT_DEFAULT_SKILL_PROMPT + (
                " 本契约要点（跨项目通用）：实现修改只动目标前端页面且不破坏既有功能；"
                "契约核验 = 内联 JS node --check + 回执包含验证结论；"
                "最小复现自测 = 提取内联 JS 跑 node --check 并贴出结果。"
            ),
            "requires": [],
            "ensures": [
                {"type": "html_inline_js_check", "path": "{locked_html_files}"},
                {"type": "receipt_regex", "pattern": r"验收|回执|完成|PASS|OK"},
            ],
        },
        {
            "id": "readonly_probe",
            "name": "通用只读探针契约",
            "description": "跨项目通用：只读探测/巡检任务零写入约束 + 回执关键字核验（不绑定特定端口）",
            "builtin": True,
            "skill_prompt": CONTRACT_DEFAULT_SKILL_PROMPT + (
                " 本契约要点（跨项目通用）：只读任务禁止写入任何业务文件；"
                "契约核验 = 回执命中验证结论关键字；"
                "最小复现自测 = 贴出只读探测命令/接口原始返回与结论摘要。"
            ),
            "requires": [],
            "ensures": [
                {"type": "receipt_regex", "pattern": r"验收|回执|完成|PASS|OK"},
            ],
        },
        {
            "id": "workbench_8096_guard",
            "name": "8096 工作台防篡改契约",
            "description": "8096 专属红线：requires/ensures 校验钉版 wb_cdp_drive.mjs SHA-256 未变 + 8096/health 与 3000/workbench 200",
            "builtin": True,
            "skill_prompt": CONTRACT_DEFAULT_SKILL_PROMPT + (
                " 本契约要点（8096 专属）：严禁修改钉版 wb_cdp_drive.mjs；"
                "契约核验 = 钉版哈希未变 + 8096/health 200 ok=true + 3000/workbench 200。"
            ),
            "requires": [
                {"type": "file_sha256_fixed", "path": PINNED_DRIVER_PATH, "sha256": PINNED_DRIVER_SHA256},
            ],
            "ensures": [
                {"type": "file_sha256_fixed", "path": PINNED_DRIVER_PATH, "sha256": PINNED_DRIVER_SHA256},
                {"type": "http_assert", "url": "http://127.0.0.1:8096/health", "expect_status": 200,
                 "json_eq": {"ok": True}, "timeout_s": 5},
                {"type": "http_assert", "url": "http://127.0.0.1:3000/workbench", "expect_status": 200,
                 "timeout_s": 5},
            ],
        },
    ]


def normalize_contract_assertion(raw, where: str = "assertion") -> dict:
    """声明式断言白名单校验：仅 6 类机械断言，非法字段/越权主机一律 400。"""
    if not isinstance(raw, dict):
        raise WorkbenchError("%s must be an object" % where, 400)
    ctype = str(raw.get("type") or "").strip().lower()
    if ctype not in CONTRACT_ASSERT_TYPES:
        raise WorkbenchError(
            "%s: unsupported assertion type %r (allowed: %s)"
            % (where, ctype, ", ".join(CONTRACT_ASSERT_TYPES)), 400)
    if ctype == "file_exists":
        path = str(raw.get("path") or "").strip()
        if not path:
            raise WorkbenchError("%s: file_exists requires non-empty path" % where, 400)
        return {"type": ctype, "path": path}
    if ctype == "file_sha256_fixed":
        path = str(raw.get("path") or "").strip()
        sha = str(raw.get("sha256") or "").strip().lower()
        if not path:
            raise WorkbenchError("%s: file_sha256_fixed requires non-empty path" % where, 400)
        if not _SHA256_RE.match(sha):
            raise WorkbenchError("%s: file_sha256_fixed requires sha256 (64 hex chars)" % where, 400)
        return {"type": ctype, "path": path, "sha256": sha}
    if ctype == "http_assert":
        url = str(raw.get("url") or "").strip()
        if not url:
            raise WorkbenchError("%s: http_assert requires url" % where, 400)
        try:
            sp = urllib.parse.urlsplit(url)
        except Exception:
            raise WorkbenchError("%s: invalid url %r" % (where, url), 400)
        if sp.scheme not in ("http", "https"):
            raise WorkbenchError("%s: http_assert only allows http/https" % where, 400)
        host = (sp.hostname or "").strip().lower()
        if host not in CONTRACT_HTTP_HOSTS:
            raise WorkbenchError(
                "%s: http_assert only allows 127.0.0.1 / localhost (got %r)" % (where, host), 400)
        try:
            expect_status = int(raw.get("expect_status", 200))
        except Exception:
            raise WorkbenchError("%s: expect_status must be an integer" % where, 400)
        if expect_status < 100 or expect_status > 599:
            raise WorkbenchError("%s: expect_status out of range 100..599" % where, 400)
        out = {"type": ctype, "url": url, "expect_status": expect_status}
        if raw.get("json_eq") is not None:
            if not isinstance(raw.get("json_eq"), dict):
                raise WorkbenchError("%s: json_eq must be an object" % where, 400)
            out["json_eq"] = raw["json_eq"]
        timeout_s = raw.get("timeout_s")
        if timeout_s is not None:
            try:
                timeout_s = float(timeout_s)
            except Exception:
                raise WorkbenchError("%s: timeout_s must be a number" % where, 400)
            if not (0.1 <= timeout_s <= CONTRACT_MAX_HTTP_TIMEOUT_S):
                raise WorkbenchError(
                    "%s: timeout_s out of range 0.1..%s" % (where, CONTRACT_MAX_HTTP_TIMEOUT_S), 400)
            out["timeout_s"] = timeout_s
        return out
    if ctype == "py_compile":
        files = raw.get("files")
        if not isinstance(files, list) or not files:
            raise WorkbenchError("%s: py_compile requires a non-empty files list" % where, 400)
        norm_files = []
        for f in files:
            if not isinstance(f, str) or not f.strip():
                raise WorkbenchError("%s: py_compile files items must be non-empty strings" % where, 400)
            norm_files.append(f.strip())
        out = {"type": ctype, "files": norm_files}
        timeout_s = raw.get("timeout_s")
        if timeout_s is not None:
            try:
                timeout_s = float(timeout_s)
            except Exception:
                raise WorkbenchError("%s: timeout_s must be a number" % where, 400)
            if not (0.1 <= timeout_s <= 300.0):
                raise WorkbenchError("%s: timeout_s out of range 0.1..300" % where, 400)
            out["timeout_s"] = timeout_s
        return out
    if ctype == "html_inline_js_check":
        path = str(raw.get("path") or "").strip()
        if not path:
            raise WorkbenchError("%s: html_inline_js_check requires non-empty path" % where, 400)
        return {"type": ctype, "path": path}
    if ctype == "receipt_regex":
        pattern = raw.get("pattern")
        if not isinstance(pattern, str) or not pattern.strip():
            raise WorkbenchError("%s: receipt_regex requires non-empty pattern" % where, 400)
        try:
            re.compile(pattern)
        except re.error as e:
            raise WorkbenchError("%s: invalid receipt_regex pattern: %s" % (where, e), 400)
        return {"type": ctype, "pattern": pattern}
    raise WorkbenchError("%s: unsupported assertion type %r" % (where, ctype), 400)


def normalize_assertion_list(value, where: str = "assertions") -> list:
    if value is None:
        return []
    if not isinstance(value, list):
        raise WorkbenchError("%s must be a list" % where, 400)
    if len(value) > CONTRACT_MAX_ASSERTIONS:
        raise WorkbenchError(
            "%s: too many assertions (%d > %d)" % (where, len(value), CONTRACT_MAX_ASSERTIONS), 400)
    return [normalize_contract_assertion(a, "%s[%d]" % (where, i)) for i, a in enumerate(value)]


def normalize_contract_template(raw, where: str = "contract") -> dict:
    if not isinstance(raw, dict):
        raise WorkbenchError("%s must be an object" % where, 400)
    cid = str(raw.get("id") or "").strip().lower()
    if not CONTRACT_ID_RE.match(cid):
        raise WorkbenchError(
            "%s: invalid contract id %r (must match %s)" % (where, cid, CONTRACT_ID_RE.pattern), 400)
    name = str(raw.get("name") or cid).strip() or cid
    description = str(raw.get("description") or "")
    skill_prompt = str(raw.get("skill_prompt") or "")
    requires = normalize_assertion_list(raw.get("requires"), "%s.requires" % cid)
    ensures = normalize_assertion_list(raw.get("ensures"), "%s.ensures" % cid)
    return {"id": cid, "name": name, "description": description,
            "builtin": bool(raw.get("builtin")),
            "skill_prompt": skill_prompt,
            "requires": requires, "ensures": ensures}


def contract_assertion_target(a) -> str:
    """断言的目标描述（供 ensures_summary / open_contract_goals 使用）。"""
    if not isinstance(a, dict):
        return ""
    t = str(a.get("type") or "").strip().lower()
    if t in ("file_exists", "file_sha256_fixed", "html_inline_js_check"):
        return str(a.get("path") or "")
    if t == "http_assert":
        return str(a.get("url") or "")
    if t == "py_compile":
        files = a.get("files") or []
        return ", ".join(str(x) for x in files) if isinstance(files, list) else str(files)
    if t == "receipt_regex":
        return "receipt~ /%s/" % str(a.get("pattern") or "")
    return json.dumps(a, ensure_ascii=False, sort_keys=True)[:240]


def contract_assertion_expect(a) -> str:
    """断言的期望值描述。"""
    if not isinstance(a, dict):
        return ""
    t = str(a.get("type") or "").strip().lower()
    if t == "file_exists":
        return "file exists"
    if t == "file_sha256_fixed":
        return "sha256 == %s" % str(a.get("sha256") or "")
    if t == "http_assert":
        s = "HTTP %s" % a.get("expect_status", 200)
        if a.get("json_eq") is not None:
            s += " · json_eq=%s" % json.dumps(a["json_eq"], ensure_ascii=False, sort_keys=True)
        return s
    if t == "py_compile":
        return "py_compile pass"
    if t == "html_inline_js_check":
        return "inline JS node --check pass"
    if t == "receipt_regex":
        return "receipt matches /%s/" % str(a.get("pattern") or "")
    return ""


def contract_assertion_summary(a) -> str:
    """一行式断言摘要：type: target → expect。"""
    if not isinstance(a, dict):
        return str(a or "")
    t = str(a.get("type") or "").strip().lower()
    target = contract_assertion_target(a)
    expect = contract_assertion_expect(a)
    if expect:
        return "%s: %s → %s" % (t, target, expect)
    return "%s: %s" % (t, target)


_MASK_KEY_HINTS = ("token", "secret", "password", "passwd", "authorization", "cookie", "api_key", "apikey", "access_key")


def mask_agent_config(value):
    """脱敏 agent config：敏感键（token/secret/password/authorization/api_key/...）的值替换为 ***。"""
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            lk = str(k).lower()
            if any(h in lk for h in _MASK_KEY_HINTS):
                out[k] = "***" if v not in (None, "") else v
            elif lk in ("headers", "env") and isinstance(v, dict):
                out[k] = {
                    hk: ("***" if any(h in str(hk).lower() for h in _MASK_KEY_HINTS) else hv)
                    for hk, hv in v.items()
                }
            else:
                out[k] = mask_agent_config(v)
        return out
    if isinstance(value, list):
        return [mask_agent_config(v) for v in value]
    return value

STATUSES = (
    "blocked", "queued", "dispatching", "running", "needs_review",
    "accepted", "done", "rejected", "failed", "cancelled", "skipped",
)
TERMINAL = ("done", "cancelled", "skipped")
MAX_PLAN_TASKS = 50

EVENT_FIELDS = ("ts", "kind", "task_id", "attempt_no", "plan_id", "coordinator_id", "actor", "payload")

DEFAULT_COORDINATORS = {
    "version": 1,
    "active": "manual",
    "coordinators": [
        {"id": "manual", "kind": "manual", "name": "手动模式（父亲自拟草案）", "enabled": True, "config": {}},
        {"id": "antigravity-sdk", "kind": "antigravity-sdk", "name": "Google Antigravity SDK",
         "enabled": False, "config": {"model": "", "thinking_level": "", "api_key_env": ""}},
        {"id": "antigravity-cdp", "kind": "antigravity-cdp", "name": "Antigravity 桌面端（CDP 9224）",
         "enabled": False, "config": {"cdp": "http://127.0.0.1:9224", "timeout_s": 240, "type_ms": 12}},
        {"id": "openai-compatible", "kind": "openai-compatible", "name": "OpenAI 兼容 API",
         "enabled": False, "config": {"base_url": "", "api_key_env": "", "model": "", "timeout_s": 120}},
        {"id": "http-json", "kind": "http-json", "name": "HTTP JSON 规划服务",
         "enabled": False, "config": {"url": "", "headers": {}}},
        {"id": "ag-ui", "kind": "ag-ui", "name": "AG-UI 外部 agent",
         "enabled": False, "config": {"url": ""}},
        {"id": "mcp", "kind": "mcp", "name": "MCP plan 工具",
         "enabled": False, "config": {"command": "", "url": "", "tool": "plan"}},
        {"id": "antigravity-cli", "kind": "antigravity-cli", "name": "Antigravity CLI (agy -p)",
         "enabled": False, "config": {"agy_path": "", "scratch_dir": "", "model": ""}},
    ],
}


class WorkbenchError(Exception):
    def __init__(self, message: str, status: int = 400, payload: dict | None = None):
        super().__init__(message)
        self.message = message
        self.status = int(status)
        self.payload = payload or {}

    def to_dict(self) -> dict:
        d = {"error": self.message}
        d.update(self.payload)
        return d


def _dep_satisfied(status) -> bool:
    """依赖是否已满足：done，或人工 skip_unblock 的 skipped。"""
    return status in ("done", "skipped")


def normalize_capabilities(value) -> list:
    """能力标签归一化：小写、去重、校验格式；非法抛 WorkbenchError(400)。"""
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple)):
        raise WorkbenchError("capabilities must be a list of strings", 400)
    out = []
    for x in value:
        s = str(x or "").strip().lower()
        if not s:
            continue
        if not CAPABILITY_TAG_RE.match(s):
            raise WorkbenchError(
                "invalid capability tag: %r (must match ^[a-z0-9][a-z0-9_-]{0,31}$)" % x, 400)
        if s not in out:
            out.append(s)
    return out


def _dumps(obj) -> str:
    return json.dumps(obj, ensure_ascii=False)


DEFAULT_PROJECT_ID = "default"
DEFAULT_PROJECT_ROOT = "D:/woek/能力区/多agent工作台"
PROJECT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,31}$")


def normalize_lock_path(value) -> str:
    """路径锁统一化：小写、正斜杠、合并重复斜杠、去尾部斜杠（根 / 保留）。"""
    s = str(value or "").strip().replace("\\", "/")
    if not s:
        return ""
    s = re.sub(r"/+", "/", s)
    if s != "/":
        s = s.rstrip("/")
    return s.lower()


def is_absolute_lock_path(p: str) -> bool:
    """判断规范化后的路径锁是否已是绝对路径（Windows 盘符 / UNC / POSIX 根）。"""
    if not p:
        return False
    if p.startswith("/") or p.startswith("//"):
        return True
    return bool(re.match(r"^[a-z]:/", p))


def resolve_lock_path_for_root(value: str, root_dir: str) -> str:
    """将相对路径锁按项目 root_dir 归一为绝对路径；已是绝对路径则保持原样。"""
    import posixpath
    p = normalize_lock_path(value)
    if not p or is_absolute_lock_path(p):
        return p
    root = normalize_lock_path(root_dir)
    if not root:
        return p
    if re.match(r"^[a-z]:$", root):
        root = root + "/"
    # 剥离 Windows 盘符后再做 posixpath.normpath，防止 d:/a/../b 异常
    m = re.match(r"^([a-z]:)(/.*)?$", root)
    if m:
        drive, rest = m.group(1), (m.group(2) or "/")
        joined = posixpath.normpath(rest.rstrip("/") + "/" + p)
        if not joined.startswith("/"):
            joined = "/" + joined
        return normalize_lock_path(drive + joined)
    return normalize_lock_path(posixpath.normpath(root.rstrip("/") + "/" + p))


def lock_paths_conflict(a: str, b: str) -> bool:
    """两条规范化路径互斥：完全相等或互为父子目录包含。"""
    if not a or not b:
        return False
    if a == b:
        return True
    if a == "/":
        return b.startswith("/")
    if b == "/":
        return a.startswith("/")
    return b.startswith(a + "/") or a.startswith(b + "/")


def normalize_locks(value) -> list:
    """把可选 locks 输入归一化为去重后的路径字符串数组；空值→[]。"""
    if value is None:
        return []
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, list):
        raise WorkbenchError("locks must be a list of path strings", 400)
    out = []
    for it in value:
        if not isinstance(it, str):
            raise WorkbenchError("locks item must be a string", 400)
        p = normalize_lock_path(it)
        if p and p not in out:
            out.append(p)
    return out


def normalize_acceptance(value) -> list:
    if value is None:
        return []
    if isinstance(value, str):
        v = value.strip()
        return [v] if v else []
    if not isinstance(value, list):
        raise WorkbenchError("acceptance must be a list", 400)
    out = []
    for it in value:
        if isinstance(it, str):
            s = it.strip()
            if s:
                out.append(s)
        elif isinstance(it, dict):
            text = str(it.get("text") or "").strip()
            if not text:
                raise WorkbenchError("acceptance item missing text", 400)
            item = {"text": text}
            if it.get("check") is not None:
                item["check"] = it["check"]
            out.append(item)
        else:
            raise WorkbenchError("acceptance item must be string or object", 400)
    return out


class Core:
    def __init__(
        self,
        data_dir: str | None = None,
        adapters: dict | None = None,
        dispatch_timeout_s: float | None = None,
        poll_interval_s: float | None = None,
    ):
        self.data_dir = Path(data_dir or os.environ.get("WOEK_WB_DATA") or DEFAULT_DATA_DIR)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "workbench.db"
        self.events_path = self.data_dir / "events.jsonl"
        self.coordinators_path = self.data_dir / "coordinators.json"
        self.agents_path = self.data_dir / "agents.json"
        self.contracts_path = self.data_dir / "contracts.json"
        self.projects_path = self.data_dir / "projects.json"
        self.lock = threading.RLock()
        self._tick_lock = threading.Lock()
        self._events_lock = threading.Lock()
        self._sub_lock = threading.Lock()
        self.subscribers: list[queue.Queue] = []
        self.started_at = time.time()
        self.dispatch_timeout_s = float(
            dispatch_timeout_s if dispatch_timeout_s is not None
            else os.environ.get("WOEK_WB_DISPATCH_TIMEOUT_S", 900)
        )
        self.poll_interval_s = float(
            poll_interval_s if poll_interval_s is not None
            else os.environ.get("WOEK_WB_POLL_INTERVAL_S", 2.0)
        )
        self._last_poll: dict = {}
        self._coord_adapters: dict = {}
        self._coord_health_cache: dict = {}
        self._agent_health_cache: dict = {}
        self._agent_busy_cache: dict = {}
        self._cli_presets_cache = None
        self._probe_inflight: set = set()
        self._probe_inflight_lock = threading.Lock()
        self._probe_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="wb-probe")
        self._review_queue: list = []       # 自动验收待处理队列 (task_id, attempt_no, source)
        self._review_lock = threading.Lock()
        self._lock_wait_sig: dict = {}      # task_id → 上次审计的 lock_holders 签名（去重不刷屏）
        self._lock_wait_lock = threading.Lock()
        self._contract_block_sig: dict = {}  # task_id → 上次审计的 requires 失败签名（去重不刷屏）
        self._contract_block_lock = threading.Lock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=15)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()
        if not self.events_path.exists():
            self.events_path.write_text("", encoding="utf-8")
        self._event_seq = self._count_event_lines()
        self._agent_defs: dict = {}
        self._agent_order: list = []
        self._load_agents()
        self._contract_defs: dict = {}
        self._contract_order: list = []
        self._load_contracts()
        self._project_defs: dict = {}
        self._project_order: list = []
        self._load_projects()
        self.adapters = {}
        for aid in self._agent_order:
            d = self._agent_defs[aid]
            if adapters is not None and aid in adapters:
                self.adapters[aid] = adapters[aid]
            else:
                self.adapters[aid] = self._build_adapter_for(d)
        self._init_coordinators()

    # ------------------------------------------------------------------ setup
    def _default_adapters(self) -> dict:
        return {aid: self._build_adapter_for(d) for aid, d in self._agent_defs.items()}

    # ------------------------------------------------------------------ project registry (workspace isolation)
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

    # ------------------------------------------------------------------ project shared LLM Wiki (.wb-memory/)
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
        page = wb_memory.get_page(rd, slug)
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
        chat_res = self.chat({"message": prompt}, actor=actor)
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

    # ------------------------------------------------------------------ agent registry (T-20261222-007)
    def _default_agent_defs(self) -> list:
        return [
            {"id": "nizi", "name": AGENTS["nizi"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
            {"id": "shuzi", "name": AGENTS["shuzi"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
            {"id": "wuer", "name": AGENTS["wuer"], "builtin": True, "mode": "builtin", "config": {}, "capabilities": []},
        ]

    def _load_agents(self):
        defs = None
        if self.agents_path.exists():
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
            if aid == "wuer":
                return DSHAdapter()
            if aid == "nizi":
                return NiziAdapter()
            if aid == "shuzi":
                return UnimplementedAdapter("shuzi", name, "qwenwork-cdp:9222")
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
                cfg = DEFAULT_COORDINATORS
                self._write_coordinators_json(cfg)
            items = cfg.get("coordinators") or []
            ids = set()
            now = now_iso()
            for c in items:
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
            self._probe_pool.shutdown(wait=False)
        except Exception:
            pass
        try:
            self.conn.close()
        except Exception:
            pass

    # ------------------------------------------------------------------ contract engine (T-20261223-004)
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
        cands.append(r"D:\node.exe")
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

    # ------------------------------------------------------------------ events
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

    # ------------------------------------------------------------------ tasks
    def create_task(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        title = str(body.get("title") or "").strip()
        if not title:
            raise WorkbenchError("title is required", 400)
        acceptance = normalize_acceptance(body.get("acceptance"))
        if not acceptance:
            raise WorkbenchError("acceptance must be a non-empty list", 400)
        assignee = str(body.get("assignee") or "").strip()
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
        allowed = ("off", "coordinator", "nizi", "both")
        with self.lock:
            mode = str(self._meta_get("summary_push_mode") or "off").strip().lower()
        if mode not in allowed:
            mode = "off"
        return {"mode": mode, "targets": list(allowed)}

    def set_summary_push(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        allowed = ("off", "coordinator", "nizi", "both")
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
        if mode in ("nizi", "both"):
            targets.append("nizi")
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
        if "nizi" in targets:
            nizi = self.adapters.get("nizi")
            if nizi is None:
                results["nizi"] = {"ok": False, "error": "nizi adapter not registered"}
            elif hasattr(nizi, "send_notice"):
                did = "wb-sum-%s-%s" % (summary.get("id") or "test", uuid.uuid4().hex[:6])
                try:
                    r = nizi.send_notice(self._format_summary_push_text(summary, compact=True), did)
                    results["nizi"] = {"ok": bool(r.get("ok")), "status": r.get("status"), "error": r.get("error")}
                except Exception as e:
                    results["nizi"] = {"ok": False, "error": str(e)[:240]}
            else:
                results["nizi"] = {"ok": False, "error": "nizi adapter does not support send_notice"}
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
        if eff_mode not in ("coordinator", "nizi", "both"):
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

    def _queue_auto_review(self, task_id: str, attempt_no: int, source: str = "bridge"):
        """任务进入 needs_review 时入队；实际处理在 tick() 里做，避免持锁做网络调用。"""
        with self._review_lock:
            if any(x[0] == task_id and x[1] == attempt_no for x in self._review_queue):
                return
            self._review_queue.append((task_id, int(attempt_no), source))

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
            # manual 模式：只记审计，不动任务状态，交父亲在前端验收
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
        if not health.get("ok"):
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 模式：当前指挥者不可用（%s）" % str(health.get("detail"))[:160],
                                    checks=checks, mode=mode, extra=contract_extra)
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
            self._defer_auto_review(task_id, attempt_no, "manual_required",
                                    "coordinator 评审失败：%s" % e, checks=checks, mode=mode,
                                    coordinator_id=cid, extra=contract_extra)
            return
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

    def _tick_review(self):
        with self._review_lock:
            items = list(self._review_queue)
            self._review_queue.clear()
        for task_id, attempt_no, source in items:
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

    # ------------------------------------------------------------------ 自动结项总结
    @staticmethod
    def _md_cell(value) -> str:
        s = str(value if value is not None else "").replace("\r", " ").replace("\n", " ")
        return s.replace("|", "\\|")

    @staticmethod
    def _verifier_label(task: dict) -> str:
        if task.get("status") == "skipped":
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
                "attempts": int(t.get("current_attempt") or 0),
                "verifier": self._verifier_label(t),
                "receipt_summary": self._receipt_digest(t),
                "plan_id": t.get("plan_id"),
            })
        return items

    def _render_summary_markdown(self, scope_kind: str, scope_id: str, items: list,
                                 title: str, extra: dict | None = None) -> str:
        lines = [
            "# 结项总结 · %s" % title,
            "",
            "- 范围类型：%s" % ("方案" if scope_kind == "plan" else "批次"),
            "- 范围标识：%s" % scope_id,
            "- 生成时间：%s" % now_iso(),
            "- 完成任务数：%d" % len(items),
        ]
        for k, v in (extra or {}).items():
            lines.append("- %s：%s" % (k, v))
        lines += ["", "| 任务 ID | 标题 | 执行者 | 轮次 | 验收方式 | 核心回执摘要 |",
                  "| --- | --- | --- | --- | --- | --- |"]
        for it in items:
            lines.append("| %s | %s | %s | %s | %s | %s |" % (
                self._md_cell(it["task_id"]), self._md_cell(it["title"]),
                self._md_cell(self._agent_name(it["assignee"]) if it.get("assignee") else "待分配"),
                self._md_cell(it["attempts"]), self._md_cell(it["verifier"]),
                self._md_cell(it["receipt_summary"])))
        lines.append("")
        return "\n".join(lines)

    def _summary_to_dict(self, row) -> dict:
        return {
            "id": row["id"], "scope_kind": row["scope_kind"], "scope_id": row["scope_id"],
            "project_id": row.get("project_id") or DEFAULT_PROJECT_ID,
            "title": row["title"], "markdown": row["markdown"],
            "tasks": json.loads(row["tasks_json"] or "[]"), "created_at": row["created_at"],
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
                        project_id: str = DEFAULT_PROJECT_ID):
        """INSERT OR IGNORE 去重；返回 (summary_dict, created_bool)。"""
        sid = "SUM-" + uuid.uuid4().hex[:12]
        md = self._render_summary_markdown(scope_kind, scope_id, items, title, extra)
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO summaries(id,scope_kind,scope_id,project_id,title,markdown,tasks_json,created_at) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (sid, scope_kind, scope_id, project_id or DEFAULT_PROJECT_ID, title, md, _dumps(items), now_iso()),
        )
        if cur.rowcount <= 0:
            return None, False
        self.conn.commit()
        row = self.conn.execute(
            "SELECT * FROM summaries WHERE scope_kind=? AND scope_id=?", (scope_kind, scope_id)).fetchone()
        summary = self._summary_to_dict(dict(row))
        self.emit("plan.summarized", task_id=trigger_task_id,
                  plan_id=(scope_id if scope_kind == "plan" else None), actor="system",
                  payload={"scope_kind": scope_kind, "scope_id": scope_id, "project_id": project_id or DEFAULT_PROJECT_ID,
                           "title": title, "task_count": len(items), "task_ids": [i["task_id"] for i in items]})
        return summary, True

    def _maybe_summarize(self, done_task_id: str):
        """任务 done 后统一钩子：plan 全 done → plan 总结；无 plan_id 批次在本项目全清 → batch 总结。幂等。"""
        created_summary = None
        try:
            with self.lock:
                t = self._task_row(done_task_id)
                if not t or not _dep_satisfied(t["status"]):
                    return
                if t["status"] == "done":
                    try:
                        self._auto_capture_project_memory(t)
                    except Exception:
                        pass
                proj_id = t.get("project_id") or DEFAULT_PROJECT_ID
                plan_id = t["plan_id"]
                if plan_id:
                    rows = self.conn.execute(
                        "SELECT * FROM tasks WHERE plan_id=? ORDER BY created_at ASC, id ASC",
                        (plan_id,)).fetchall()
                    if rows and all(_dep_satisfied(r["status"]) for r in rows):
                        items = self._summarize_tasks([dict(r) for r in rows])
                        plan = self._plan_row(plan_id) or {}
                        extra = {"方案目标": plan["goal"]} if plan.get("goal") else None
                        s, created = self._insert_summary("plan", str(plan_id), items,
                                                          "方案结项 · %s" % plan_id, extra=extra,
                                                          trigger_task_id=done_task_id, project_id=proj_id)
                        if created and s:
                            created_summary = s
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
            if created_summary is not None:
                push_mode = self.get_summary_push().get("mode", "off")
                if push_mode in ("coordinator", "nizi", "both"):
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

    def request_plan(self, body: dict, actor: str = "user") -> dict:
        if not isinstance(body, dict):
            raise WorkbenchError("body must be an object", 400)
        goal = str(body.get("goal") or "").strip()
        if not goal:
            raise WorkbenchError("goal is required", 400)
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
            "goal": goal,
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
                      payload={"goal": goal, "reply": plain[:1000], "chars": len(plain)})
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
            "board": self._board_snapshot(),
            "constraints": self._dynamic_constraints(body.get("constraints")),
        }
        res = self._coordinator_request(coord, req)
        if isinstance(res, dict) and res.get("plain_reply"):
            plain = str(res.get("plain_reply") or "")
            self.emit("plan.plain_reply", plan_id=plan_id, coordinator_id=coord["id"], actor=actor,
                      payload={"reply": plain[:1000], "chars": len(plain), "from": "clarify"})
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
        if not text:
            raise WorkbenchError("message is required", 400)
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
        req = {"message": text, "thread_id": body.get("thread_id"), "coordinator_id": coord_id,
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
            a = str(it.get("assignee") or "").strip()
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

    # ------------------------------------------------------------------ scheduler / recovery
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
        """调度一拍：① 轮询 running 任务拿回执；② 对空闲泳道派发 queued 任务；③ 处理自动验收队列。"""
        with self._tick_lock:
            self._tick_poll()
            self._tick_dispatch()
            self._tick_review()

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
            with self.lock:
                t = self._task_row(tid)
                if not t or t["status"] != "running" or int(t["current_attempt"] or 0) != attempt_no:
                    continue
                if state == "done":
                    self._apply_poll_locked(t, attempt_no, r)
                    self._last_poll.pop(key, None)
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
                else:
                    if self._attempt_age_s(att) > self.dispatch_timeout_s:
                        now = now_iso()
                        self.conn.execute("UPDATE attempts SET state='failed', updated_at=? WHERE task_id=? AND attempt_no=?",
                                          (now, tid, attempt_no))
                        self.conn.execute("UPDATE tasks SET status='failed', reason='timeout', updated_at=? WHERE id=?",
                                          (now, tid))
                        self.conn.commit()
                        self.emit("dispatch.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                                  payload={"dispatch_id": att.get("dispatch_id"), "reason": "timeout"})
                        self.emit("task.failed", task_id=tid, attempt_no=attempt_no, actor="system",
                                  payload={"reason": "timeout"})
                        self._last_poll.pop(key, None)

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
            "summary_push": self.get_summary_push(),
            "scheduler_paused": self.get_scheduler_state()["paused"],
            "max_concurrent_running": self.get_scheduler_state()["max_concurrent_running"],
            "counts": counts,
            "summaries": summaries,
            "stats": {"tasks_total": len(tasks), "plans_total": len(plans),
                      "attempts_total": sum(len(t["attempts"]) for t in tasks),
                      "summaries_total": len(summaries)},
        }
