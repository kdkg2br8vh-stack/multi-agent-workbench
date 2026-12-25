# -*- coding: utf-8 -*-
"""workbench.models —— Exceptions, normalizers, lock path utilities, and contract template schemas."""
from __future__ import annotations

import json
import os
import re
import urllib.parse

from workbench.config import (
    CAPABILITY_TAG_RE,
    CONTRACT_ASSERT_TYPES,
    CONTRACT_DEFAULT_HTTP_TIMEOUT_S,
    CONTRACT_DEFAULT_SKILL_PROMPT,
    CONTRACT_HTTP_HOSTS,
    CONTRACT_ID_RE,
    CONTRACT_MAX_ASSERTIONS,
    CONTRACT_MAX_HTTP_TIMEOUT_S,
    DEFAULT_PROJECT_ID,
    DEFAULT_PROJECT_ROOT,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    REPO_ROOT,
    SHA256_RE,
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
            "description": "跨项目通用：自动校验任务锁定的 .html 文件（或项目根 .html）内联 JS 语法 + 前端反模板 UI 基准 + 回执关键字核验",
            "builtin": True,
            "skill_prompt": CONTRACT_DEFAULT_SKILL_PROMPT + (
                " 本契约要点（跨项目通用）：实现修改只动目标前端页面且不破坏既有功能；"
                "前端品质底线 = 优先复用项目既有 CSS Tokens / DESIGN.md，拒绝默认紫蓝渐变与卡片套卡片等 AI 模板味，"
                "保证暗/亮双主题对比度 ≥ 4.5:1、补齐空/加载/报错态且按钮用明确动词、兼顾宽屏与窄屏无横向溢出；"
                "契约核验 = 内联 JS node --check + 回执包含验证结论；"
                "最小复现自测 = 提取内联 JS 跑 node --check（及无头浏览器 0 console/网络报错）并贴出结果。"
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
        if not SHA256_RE.match(sha):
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
