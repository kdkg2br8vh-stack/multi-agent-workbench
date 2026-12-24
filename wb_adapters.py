# -*- coding: utf-8 -*-
r"""wb_adapters.py —— 多agent协作工作台 · 执行者适配器（阶段 B + 阶段 D）

接口（设计稿 v2 §5）：
    class AgentAdapter:
        id, name, channel
        health() -> {ok, latency_ms, detail}
        probe_busy() -> bool
        cursor() -> str
        send(task, anchor) -> {dispatch_id, ok, sent_at, ...}
        poll(dispatch_id, cursor_before, anchor) -> {state: running|done|error, summary, raw_reply, evidence[], finished_at}

已实现：
- DSHAdapter（吾儿 · DSH woek-dispatch 127.0.0.1:19391）：真实适配器；health 走 HTTP /health，
  probe_busy/cursor/poll 走 dsh_transcript_helper.py（经 能力区\AI对话归档\.venv 的 zstandard 解会话转录）。
- NiziAdapter（逆子 · WorkBuddy CDP 9223，阶段 D）：health 直接探 9223 /json/version + /json/list 并过滤
  windowKind/windowAppId=office 预览页，精准定位主对话框；probe_busy/cursor/poll 走只读助手 wb_nizi_cdp.mjs
  （读 DOM 的发送键/生成态与虚拟消息列表）；send 复用 WorkBuddy 桥 wb_mcp_server.py --send，并给它一个
  本地过滤代理（WB_CDP）让钉版 wb_cdp_drive.mjs 不改一行也只看主对话框。给逆子的派活正文是自然对话风格。
- GenericCdpAdapter（T-20261222-005）：通用 CDP 执行者适配器。页面结构差异全部由 profile 描述
  （dict / JSON 文件路径 / 内联 JSON），统一驱动 wb_generic_cdp.mjs 的 probe/state/send/poll/inspect
  五子命令；不改钉版 wb_cdp_drive.mjs。所有 subprocess.run 均带 CREATE_NO_WINDOW；超长正文落盘
  dispatch-briefs，只把极短提示送进输入框；busy 一律拒发。
- GenericMcpAdapter（T-20261222-006）：通用 MCP 执行者适配器（stdio / Streamable HTTP）。
  客户端走 wb_mcp_client.py（纯标准库 MCP JSON-RPC 2.0）；配置 transport(stdio|http) +
  command/args/url/headers + tool_name（接活工具）+ prompt_arg（默认 prompt）+ extra_args。
  health 实测初始化并核对工具存在；send 在后台守护线程异步 tools/call，记录 dispatch_id 状态、
  不阻塞调度器；probe_busy 反映在途调用；poll 复用 parse_receipt；list_tools 供接入向导发现工具与 schema。
- MockAdapter：自测用。
- UnimplementedAdapter：竖子（shuzi）占位（阶段 D 未接，health 如实报红，不可派发）。
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DSH_SESSION = "session-360bef2b-b224-405b-9968-5ec3e2bd8855"
DEFAULT_DSH_SESSIONS_DIR = os.path.join(os.path.expanduser("~"), ".dsh", "sessions", "--D-woek--")
DEFAULT_DSH_HELPER_PYTHON = r"D:\woek\能力区\AI对话归档\.venv\Scripts\python.exe"
HELPER_SCRIPT = os.path.join(HERE, "dsh_transcript_helper.py")

RECEIPT_START = "---WORKBENCH-RECEIPT---"
RECEIPT_END = "---END-RECEIPT---"


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="milliseconds")


def parse_receipt(raw: str) -> dict:
    """解析 `---WORKBENCH-RECEIPT---` 尾块；缺块则降级全文。

    返回 {receipt_found, summary, evidence[], receipt, fallback}
    """
    raw = raw or ""
    blocks = re.findall(
        re.escape(RECEIPT_START) + r"\s*(.*?)\s*" + re.escape(RECEIPT_END), raw, re.S
    )
    if not blocks:
        return {
            "receipt_found": False,
            "summary": raw.strip()[:4000],
            "evidence": [],
            "receipt": None,
            "fallback": True,
        }
    body = blocks[-1]
    fields: dict = {}
    for line in body.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
        elif "：" in line:
            k, v = line.split("：", 1)
        else:
            continue
        k = k.strip().lower()
        if k:
            fields[k] = v.strip()
    artifacts = fields.get("artifacts") or fields.get("artifact") or ""
    evidence = [x.strip() for x in re.split(r"[,，;；\n]", artifacts) if x.strip()]
    summary = fields.get("verify") or fields.get("summary") or fields.get("status") or raw.strip()[:4000]
    return {
        "receipt_found": True,
        "summary": summary,
        "evidence": evidence,
        "receipt": fields,
        "fallback": False,
    }


def _format_upstream_context(task: dict) -> list:
    """T-20261222-009 / T-20261223-001：把 task['upstream_context'] 渲染为清晰区块行（无则返回空列表）。

    兼容两种形态：
      - v4 结构化接力信封：head_summary(前220) + tail_summary(尾220) + pinned_tokens(永不截断)
      - 旧版回执：只有 summary（≤400 字），用 summary 充当首段
    """
    ctx = task.get("upstream_context") or []
    if not isinstance(ctx, list):
        return []
    items = [c for c in ctx if isinstance(c, dict) and (c.get("task_id") or c.get("title"))]
    if not items:
        return []
    lines = ["", "【上游已完成依赖产物与结论】",
             "以下上游依赖任务已完成并通过验收，请直接复用其产物与结论，不要重复已完成的工作："]
    for i, c in enumerate(items, 1):
        tid = str(c.get("task_id") or "")
        title = str(c.get("title") or "")
        assignee = str(c.get("assignee") or "")
        head = re.sub(r"\s+", " ", str(c.get("head_summary") or "").strip())
        tail = re.sub(r"\s+", " ", str(c.get("tail_summary") or "").strip())
        legacy = re.sub(r"\s+", " ", str(c.get("summary") or "").strip())
        tokens = c.get("pinned_tokens") or []
        if isinstance(tokens, str):
            tokens = [tokens]
        tokens = [str(t).strip() for t in tokens if str(t).strip()] if isinstance(tokens, list) else []
        if not head:
            # 兼容旧版回执（无 head_summary）：用 summary 充当首段，超长时补尾段
            src = legacy or tail
            if len(src) <= 440:
                head, tail = src, ""
            else:
                head, tail = src[:220], src[-220:]
        if len(head) > 440:
            head = head[:440]
        if len(tail) > 440:
            tail = tail[-440:]
        lines.append("%d) [%s] %s（执行者：%s）" % (i, tid, title, assignee or "?"))
        if tail:
            lines.append("   结论摘要·首段（前220字）：%s" % head)
            lines.append("   结论摘要·末段（后220字）：%s" % tail)
        else:
            lines.append("   结论摘要：%s" % (head or "（无）"))
        if tokens:
            lines.append("   关键暗号/标识（pinned_tokens，必达，勿截断）：%s" % "、".join(tokens))
        ev = c.get("evidence") or []
        if isinstance(ev, str):
            ev = [ev]
        evs = [str(x).strip() for x in ev if str(x).strip()] if isinstance(ev, list) else []
        lines.append("   证据/产物路径：%s" % ("；".join(evs) if evs else "（无）"))
    lines.append("")
    return lines


def _format_contract_discipline(task: dict) -> list:
    """T-20261223-009：把 task['contract_discipline'] 渲染为 Spec-First 契约驱动开发规程区块（无则返回空列表）。"""
    disc = task.get("contract_discipline")
    if not isinstance(disc, dict):
        return []
    pid = str(disc.get("preset_id") or "").strip()
    pname = str(disc.get("preset_name") or "").strip()
    skill = str(disc.get("skill_prompt") or "").strip()
    ensures = disc.get("ensures_summary") or []
    if isinstance(ensures, str):
        ensures = [ensures]
    ensures = [str(x).strip() for x in ensures if str(x).strip()] if isinstance(ensures, list) else []
    if not (pid or pname or skill or ensures):
        return []
    lines = ["", "【契约驱动开发规程（Spec-First）】"]
    if pid or pname:
        label = pname or pid
        if pid and pname and pname != pid:
            label = "%s（%s）" % (pname, pid)
        lines.append("挂载契约：%s" % label)
    if skill:
        lines.extend(skill.splitlines())
    else:
        lines.append("先读清本轮机械核验清单再动手；严格分离「实现修改 / 契约断言核验 / 最小复现自测」；"
                     "严禁通过篡改或绕过断言凑通过；交卷前逐条确认零失败项。")
    if ensures:
        lines.append("本轮机械核验清单（ensures · 交卷后逐条自动核验，任一失败即打回重做）：")
        for i, s in enumerate(ensures, 1):
            lines.append("%d) %s" % (i, s))
    lines.append("")
    return lines


def _format_open_contract_goals(task: dict) -> list:
    """T-20261223-009：把 task['open_contract_goals'] 渲染为未闭合契约目标区块（无则返回空列表）。"""
    goals = task.get("open_contract_goals") or []
    if not isinstance(goals, list):
        return []
    items = [g for g in goals if isinstance(g, dict)]
    if not items:
        return []
    lines = [
        "",
        "【未闭合契约目标（Open Goals · 逐条修复后再交卷）】",
        "上一轮交卷后的机械核验仍有未通过项。请按「逐条读取未闭合失败项 → 局部定点修复 → 增量复跑验证 → 零剩余再交卷」循环收敛，严禁篡改或绕过断言：",
    ]
    for i, g in enumerate(items, 1):
        gtype = str(g.get("type") or "?")
        target = str(g.get("target") or "")
        reason = str(g.get("reason") or "")
        ano = g.get("attempt_no")
        meta = "（第 %s 轮未闭合）" % ano if ano else ""
        lines.append("%d) [%s] %s%s" % (i, gtype, target or "（无目标）", meta))
        if reason:
            lines.append("   失败原因：%s" % reason)
    lines.append("")
    return lines


def _format_project_memory(task: dict) -> list:
    """项目共享 LLM Wiki 轻量目录注入（<=600 字 index + .wb-memory/ 路径，执行者按需读取词条全文）。"""
    pm = task.get("project_memory")
    if not isinstance(pm, dict):
        return []
    mdir = str(pm.get("memory_dir") or "").strip()
    idx = str(pm.get("index_text") or "").strip()
    if not mdir or not idx:
        return []
    lines = [
        "",
        "【项目共享记忆目录（.wb-memory · 按需读取）】",
        "目录路径：%s（共 %s 条词条；如需某条详情请直接读取 %s/pages/<slug>.md）"
        % (mdir, pm.get("page_count", "?"), mdir),
    ]
    lines.extend(idx.splitlines())
    lines.append("")
    return lines


def build_dispatch_text(task: dict, anchor: str) -> str:
    """按设计稿 v2 §5.1 生成派活正文（带 `[工作台任务 T-xxx ...]` 前缀 + 结构化回执尾块模板）。"""
    lines = [
        "[工作台任务 %s | 第 %s 轮 | 锚 %s]" % (task.get("id", ""), task.get("attempt_no", 1), anchor),
        "任务：%s" % (task.get("title", "") or ""),
    ]
    pcwd = str(task.get("project_cwd") or "").strip()
    if pcwd:
        pname = str(task.get("project_name") or task.get("project_id") or "").strip()
        lines.append("工作区根目录：%s%s" % (pcwd, ("（项目：%s）" % pname) if pname else ""))
    brief = task.get("brief") or ""
    if brief:
        lines.append("说明：%s" % brief)
    lines += _format_upstream_context(task)
    lines += _format_project_memory(task)
    lines += _format_contract_discipline(task)
    lines += _format_open_contract_goals(task)
    lines.append("验收标准：")
    acc = task.get("acceptance") or []
    for i, a in enumerate(acc, 1):
        if isinstance(a, dict):
            lines.append("%d) %s" % (i, a.get("text", "")))
        else:
            lines.append("%d) %s" % (i, a))
    lines += [
        "完成后请在回复末尾附如下回执块（路径与验证输出贴在其中）：",
        RECEIPT_START,
        "task_id: %s" % task.get("id", ""),
        "status: done",
        "artifacts: <产物路径，逗号分隔>",
        "verify: <关键验证命令及结果摘要>",
        RECEIPT_END,
    ]
    return "\n".join(lines)


class AgentAdapter:
    id = ""
    name = ""
    channel = ""

    def health(self) -> dict:
        raise NotImplementedError

    def probe_busy(self) -> bool:
        raise NotImplementedError

    def cursor(self) -> str:
        raise NotImplementedError

    def send(self, task: dict, anchor: str) -> dict:
        raise NotImplementedError

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        raise NotImplementedError


class UnimplementedAdapter(AgentAdapter):
    """阶段 B 占位：槽位存在但未接真实桥 ⇒ health 如实报红，调度器不会派发。"""

    def __init__(self, id: str, name: str, channel: str, note: str = "adapter not implemented in phase B (slot reserved)"):
        self.id = id
        self.name = name
        self.channel = channel
        self.note = note

    def health(self) -> dict:
        return {"ok": False, "latency_ms": 0, "detail": self.note, "implemented": False}

    def probe_busy(self) -> bool:
        raise RuntimeError(self.note)

    def cursor(self) -> str:
        raise RuntimeError(self.note)

    def send(self, task: dict, anchor: str) -> dict:
        return {"dispatch_id": task.get("dispatch_id"), "ok": False, "sent_at": now_iso(), "error": self.note}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        return {"state": "error", "detail": self.note}


class DSHAdapter(AgentAdapter):
    """吾儿 · DSH（woek-dispatch 127.0.0.1:19391）真实适配器。"""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:19391",
        session_id: str = DEFAULT_DSH_SESSION,
        sessions_dir: str = DEFAULT_DSH_SESSIONS_DIR,
        helper_python: str = DEFAULT_DSH_HELPER_PYTHON,
        helper_script: str = HELPER_SCRIPT,
        timeout_s: float = 0.4,
        token: str = "",
    ):
        self.id = "wuer"
        self.name = "吾儿 · DSH"
        self.channel = "woek-dispatch:19391"
        self.base_url = base_url.rstrip("/")
        self.session_id = session_id
        self.sessions_dir = sessions_dir
        self.helper_python = helper_python
        self.helper_script = helper_script
        self.timeout_s = timeout_s
        self.token = token or os.environ.get("DSH_MCP_TOKEN", "")

    # ---- HTTP helpers ----
    def _get_json(self, path: str, timeout: float):
        req = urllib.request.Request(self.base_url + path, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", errors="replace"))

    def _post_json(self, path: str, payload: dict, timeout: float):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json; charset=utf-8", "Accept": "application/json"}
        if self.token:
            headers["x-woek-token"] = self.token
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read().decode("utf-8", errors="replace"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(body)
            except Exception:
                return e.code, {"ok": False, "error": "http_%d" % e.code, "detail": body[:300]}

    # ---- transcript helper ----
    def _helper(self, op: str, **params) -> dict:
        req = {"op": op, "session_id": self.session_id, "sessions_dir": self.sessions_dir}
        req.update(params)
        try:
            p = subprocess.run(
                [self.helper_python, self.helper_script],
                input=json.dumps(req, ensure_ascii=False).encode("utf-8"),
                capture_output=True,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                timeout=20,
            )
        except Exception as e:
            return {"ok": False, "error": "helper_spawn_failed: %s" % e}
        out = (p.stdout or b"").decode("utf-8", errors="replace").strip()
        line = out.splitlines()[-1] if out else ""
        try:
            return json.loads(line)
        except Exception:
            return {"ok": False, "error": "helper_bad_output", "detail": (out or (p.stderr or b"").decode("utf-8", errors="replace"))[:300]}

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        try:
            data = self._get_json("/health", timeout=self.timeout_s)
        except Exception as e:
            return {
                "ok": False,
                "latency_ms": int((time.time() - t0) * 1000),
                "detail": "bridge unreachable: %s" % e,
                "bridge_up": False,
                "session_active": False,
            }
        ms = int((time.time() - t0) * 1000)
        agents = data.get("agents") or []
        session_active = self.session_id in agents
        code_rev = int(data.get("code_rev") or 0)
        bridge_up = bool(data.get("ok")) and code_rev >= 2 and data.get("agents_error") is None
        ok = bridge_up and session_active
        if ok:
            detail = "ok"
        elif not bridge_up:
            detail = "bridge_not_ready (code_rev=%s, agents_error=%s)" % (data.get("code_rev"), data.get("agents_error"))
        else:
            detail = "session_not_active: 目标会话未在 DSH 界面打开"
        return {
            "ok": ok,
            "latency_ms": ms,
            "detail": detail,
            "bridge_up": bridge_up,
            "session_active": session_active,
            "code_rev": data.get("code_rev"),
            "pid": data.get("pid"),
            "agents": agents,
            "agents_error": data.get("agents_error"),
        }

    def probe_busy(self) -> bool:
        r = self._helper("busy")
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "helper busy failed")
        return bool(r.get("busy", True))

    def cursor(self) -> str:
        r = self._helper("cursor")
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "helper cursor failed")
        return str(r.get("cursor", "0"))

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = build_dispatch_text(task, anchor)
        payload = {
            "text": text,
            "dispatch_id": dispatch_id,
            "session_id": self.session_id,
            "source": "woek-dispatch",
        }
        try:
            code, resp = self._post_json("/dispatch", payload, timeout=10)
        except Exception as e:
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(), "error": "send exception: %s" % e}
        ok = code == 200 and bool(resp.get("ok"))
        return {
            "dispatch_id": dispatch_id,
            "ok": ok,
            "sent_at": now_iso(),
            "http_status": code,
            "message_id": resp.get("message_id"),
            "duplicate": resp.get("duplicate"),
            "error": None if ok else (resp.get("error") or "http_%d" % code),
            "detail": resp,
        }

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        r = self._helper("poll", dispatch_id=dispatch_id, cursor_before=cursor_before, anchor=anchor)
        if not r.get("ok"):
            return {"state": "running", "detail": "helper_error: %s" % (r.get("error") or "unknown")}
        state = r.get("state")
        if state == "done":
            p = parse_receipt(r.get("raw_reply") or "")
            return {
                "state": "done",
                "summary": p["summary"],
                "raw_reply": r.get("raw_reply") or "",
                "evidence": p["evidence"],
                "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": r.get("finished_at"),
                "matched_by": r.get("matched_by"),
            }
        return {
            "state": state or "running",
            "detail": r.get("detail"),
            "raw_reply": r.get("raw_reply") or "",
            "finished_at": r.get("finished_at"),
        }


def build_natural_dispatch_text(task: dict, anchor: str) -> str:
    """阶段 D：给逆子（WorkBuddy）的自然对话风格派活正文（不走 `[工作台任务 ...]` 排单格式）。

    仍保留：任务 id / 轮次 / 锚 / 验收标准 / `---WORKBENCH-RECEIPT---` 回执尾块模板，
    供 poll 匹配与 parse_receipt 解析。
    """
    title = task.get("title") or ""
    brief = (task.get("brief") or "").strip()
    acc = task.get("acceptance") or []
    lines = [
        "逆子，父亲这边有个任务想请你帮忙处理一下（第 %s 轮，任务编号 %s，回执锚 %s）。"
        % (task.get("attempt_no", 1), task.get("id", ""), anchor),
        "要做的事：%s" % title,
    ]
    pcwd = str(task.get("project_cwd") or "").strip()
    if pcwd:
        pname = str(task.get("project_name") or task.get("project_id") or "").strip()
        lines.append("工作区根目录：%s%s" % (pcwd, ("（项目：%s）" % pname) if pname else ""))
    if brief:
        lines.append("具体情况：%s" % brief)
    lines += _format_upstream_context(task)
    lines += _format_project_memory(task)
    lines += _format_contract_discipline(task)
    lines += _format_open_contract_goals(task)
    if acc:
        lines.append("做完后请对照下面的验收标准自查：")
        for i, a in enumerate(acc, 1):
            text = a.get("text", "") if isinstance(a, dict) else a
            lines.append("%d. %s" % (i, text))
    lines.append("完成后直接回复结果和关键验证输出即可。")
    return "\n".join(lines)


def _url_kind(target: dict) -> str:
    try:
        q = parse_qs(urlparse(str(target.get("url") or "")).query)
        for k in ("windowKind", "windowAppId"):
            if q.get(k):
                return str(q[k][0]).strip().lower()
    except Exception:
        pass
    return ""


def is_office_preview_target(target: dict) -> bool:
    """WorkBuddy 独立窗口：URL 带 windowKind/windowAppId=office（或 target 自带 windowKind=office）。"""
    if str(target.get("windowKind") or "").strip().lower() == "office":
        return True
    if str(target.get("windowAppId") or "").strip().lower() == "office":
        return True
    return _url_kind(target) == "office"


def is_main_workbuddy_target(target: dict) -> bool:
    """只认主对话框：WorkBuddy/renderer index 页面，且不是 office 预览页或其它非 main 独立窗口。"""
    if not isinstance(target, dict) or target.get("type") != "page":
        return False
    url = str(target.get("url") or "")
    if url.lower().startswith("data:"):
        return False
    hay = str(target.get("title") or "") + " " + url
    if not re.search(r"WorkBuddy|renderer/index", hay, re.I):
        return False
    if is_office_preview_target(target):
        return False
    wk = str(target.get("windowKind") or "").strip().lower()
    if wk and wk != "main":
        return False
    uk = _url_kind(target)
    if uk and uk != "main":
        return False
    return True


def filter_cdp_targets(targets) -> list:
    """给钉版 wb_cdp_drive.mjs 的 /json/list 过滤：页面只保留主对话框，剔除 office 预览页与其它窗口。"""
    out = []
    for t in targets or []:
        if not isinstance(t, dict):
            continue
        if t.get("type") == "page":
            if is_main_workbuddy_target(t):
                out.append(t)
        else:
            out.append(t)
    return out


def find_node():
    """按 环境变量 > PATH > WorkBuddy 内置目录 顺序找 node；找不到返回 None。"""
    p = os.environ.get("WB_MCP_NODE")
    if p and os.path.isfile(p):
        return p
    p = shutil.which("node")
    if p:
        return p
    base = os.path.join(os.path.expanduser("~"), ".workbuddy-ai", "binaries", "node", "versions")
    if os.path.isdir(base):
        for d in sorted(os.listdir(base), reverse=True):
            for name in ("node.exe", "node"):
                cand = os.path.join(base, d, name)
                if os.path.isfile(cand):
                    return cand
    return None


class _CdpFilterProxy:
    """127.0.0.1 临时 HTTP 代理：/json/list 过滤掉 office 预览页，其余路径透传真实 9223。

    用途：wb_mcp_server.py --send 继承环境变量 WB_CDP 指向本代理 ⇒ 钉版 wb_cdp_drive.mjs
    的 connect() 从过滤后的列表里 find 主对话框，零改动即精准命中。
    """

    def __init__(self, cdp_url: str, host: str = "127.0.0.1", port: int = 0):
        self.cdp_url = cdp_url.rstrip("/")
        self.host = host
        self._port = port
        self._srv = None
        self._thread = None

    def start(self):
        if self._srv is not None:
            return self
        proxy = self

        class _H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):  # 安静
                pass

            def do_GET(self):
                try:
                    if self.path.startswith("/json/list"):
                        with urllib.request.urlopen(proxy.cdp_url + "/json/list", timeout=5) as r:
                            data = json.loads(r.read().decode("utf-8", errors="replace"))
                        body = json.dumps(filter_cdp_targets(data), ensure_ascii=False).encode("utf-8")
                        ctype = "application/json; charset=utf-8"
                        status = 200
                    else:
                        with urllib.request.urlopen(proxy.cdp_url + self.path, timeout=5) as r:
                            body = r.read()
                            ctype = r.headers.get("Content-Type", "application/json")
                            status = r.status
                    self.send_response(status)
                    self.send_header("Content-Type", ctype)
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except Exception as e:
                    body = json.dumps({"error": str(e)}).encode("utf-8")
                    try:
                        self.send_response(502)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    except Exception:
                        pass

        self._srv = ThreadingHTTPServer((self.host, self._port), _H)
        self._srv.daemon_threads = True
        self._port = self._srv.server_address[1]
        self._thread = threading.Thread(target=self._srv.serve_forever, kwargs={"poll_interval": 0.2}, daemon=True)
        self._thread.start()
        return self

    @property
    def url(self) -> str:
        return "http://%s:%d" % (self.host, self._port)

    def stop(self):
        try:
            if self._srv is not None:
                self._srv.shutdown()
                self._srv.server_close()
        except Exception:
            pass
        self._srv = None


class NiziAdapter(AgentAdapter):
    """逆子 · WorkBuddy（CDP 9223）真实适配器（阶段 D）。

    - health：只读探 9223 /json/version + /json/list，过滤 office 预览页后找主对话框；检查 node/driver/bridge。
    - probe_busy / cursor / poll：只读助手 wb_nizi_cdp.mjs（读页面 DOM，不发消息）。
    - send：复用 WorkBuddy 桥 wb_mcp_server.py --send（其内部调钉版 wb_cdp_drive.mjs 真发），
      通过 WB_CDP 指向本地过滤代理；派活正文为自然对话风格。
    """

    def __init__(
        self,
        cdp_url: str = "http://127.0.0.1:9223",
        bridge_dir: str = r"D:\woek\能力区\WorkBuddy桥",
        helper_script: str | None = None,
        python_exe: str | None = None,
        timeout_s: float = 1.5,
        send_timeout_s: float = 240.0,
        offload_threshold: int = 480,
        target_title: str | None = None,
        target_root: str | None = None,
    ):
        self.id = "nizi"
        self.name = "逆子 · WorkBuddy"
        self.channel = "workbuddy-cdp:9223"
        self.cdp_url = cdp_url.rstrip("/")
        self.bridge_dir = bridge_dir
        self.mcp_server = os.path.join(bridge_dir, "wb_mcp_server.py")
        self.driver = os.path.join(bridge_dir, "wb_cdp_drive.mjs")
        self.helper_script = helper_script or os.path.join(HERE, "wb_nizi_cdp.mjs")
        self.python_exe = python_exe or sys.executable
        self.timeout_s = timeout_s
        self.send_timeout_s = send_timeout_s
        self.offload_threshold = offload_threshold
        self.target_title = (
            os.environ.get("WOEK_NIZI_TITLE", "将快照周期改为一个月")
            if target_title is None else str(target_title)
        ).strip()
        self.target_root = (
            os.environ.get("WOEK_NIZI_ROOT", "e869b30a-5918-4f61-b14b-dc36089ca73b")
            if target_root is None else str(target_root)
        ).strip()
        self._node = None
        self._proxy = None

    def _get_node(self):
        if self._node is None:
            self._node = find_node()
        return self._node

    def _proxy_url(self) -> str:
        if self._proxy is None:
            self._proxy = _CdpFilterProxy(self.cdp_url).start()
        return self._proxy.url

    def _get_json(self, path: str, timeout: float):
        with urllib.request.urlopen(self.cdp_url + path, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", errors="replace"))

    def health(self) -> dict:
        t0 = time.time()
        try:
            self._get_json("/json/version", self.timeout_s)
            targets = self._get_json("/json/list", self.timeout_s)
        except Exception as e:
            return {
                "ok": False, "latency_ms": int((time.time() - t0) * 1000),
                "detail": "cdp unreachable: %s" % e, "bridge_up": False, "cdp": self.cdp_url,
            }
        pages = [t for t in (targets or []) if isinstance(t, dict) and t.get("type") == "page"]
        office = [t for t in pages if is_office_preview_target(t)]
        main = next((t for t in pages if is_main_workbuddy_target(t)), None)
        node = self._get_node()
        driver_ok = os.path.isfile(self.driver)
        server_ok = os.path.isfile(self.mcp_server)
        ok = bool(main) and bool(node) and driver_ok and server_ok
        if ok:
            detail = "ok (main dialog: %s; office preview filtered=%d)" % (main.get("title") or "WorkBuddy", len(office))
        elif not main:
            detail = "no main WorkBuddy page target (pages=%d, office preview filtered=%d)" % (len(pages), len(office))
        else:
            detail = "node/driver missing: node=%s driver=%s bridge=%s" % (bool(node), driver_ok, server_ok)
        return {
            "ok": ok, "latency_ms": int((time.time() - t0) * 1000), "detail": detail,
            "bridge_up": True, "cdp": self.cdp_url,
            "main_target": ({"id": main.get("id"), "title": main.get("title")} if main else None),
            "office_filtered": len(office), "page_count": len(pages),
            "node": node, "driver": self.driver if driver_ok else None, "mcp_server": server_ok,
        }

    def _helper(self, cmd: str, extra_args: list | None = None, timeout: float = 15.0) -> dict:
        node = self._get_node()
        if not node:
            return {"ok": False, "error": "node-not-found"}
        argv = [node, self.helper_script, cmd, "--cdp", self.cdp_url] + (extra_args or [])
        try:
            p = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except Exception as e:
            return {"ok": False, "error": "helper_spawn_failed: %s" % e}
        out = (p.stdout or "").strip().splitlines()
        line = out[-1] if out else ""
        try:
            return json.loads(line)
        except Exception:
            return {"ok": False, "error": "helper_bad_output",
                    "detail": ((p.stdout or "") + (p.stderr or ""))[:300]}

    def ensure_dialog(self) -> dict:
        """派送前自动核对并在需要时通过 CDP 切换到目标会话（默认「将快照周期改为一个月」）。"""
        if not self.target_title and not self.target_root:
            return {"ok": True, "status": "skipped"}
        extra = []
        if self.target_title:
            extra += ["--title", self.target_title]
        if self.target_root:
            extra += ["--root", self.target_root]
        return self._helper("select", extra, timeout=12)

    def probe_busy(self) -> bool:
        r = self._helper("probe", timeout=10)
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "nizi probe failed")
        return bool(r.get("busy"))

    def cursor(self) -> str:
        sel = self.ensure_dialog()
        if not sel.get("ok"):
            raise RuntimeError("target_dialog_not_selected: %s" % (sel.get("error") or sel.get("status") or "unknown"))
        if sel.get("busy"):
            raise RuntimeError("target_dialog_busy")
        r = self._helper("state", timeout=10)
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "nizi state failed")
        return "wbdom|%s|%s|%s" % (r.get("root") or "", r.get("maxIndex", -1), r.get("lastHash") or "")

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        sel = self.ensure_dialog()
        if not sel.get("ok"):
            return {
                "dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(),
                "error": "target_dialog_not_selected: %s" % (sel.get("error") or sel.get("status") or "unknown"),
                "detail": sel,
            }
        text = build_natural_dispatch_text(task, anchor)
        text_one_line = " ".join(str(text).splitlines()).strip()
        offloaded_path = None
        # 超长正文自动落盘为 md 文件，只往输入框发送极短自然提示，彻底杜绝逐字键入超时与气泡裁切
        if len(text_one_line) > self.offload_threshold:
            brief_dir = os.path.join(os.environ.get("WOEK_WB_DATA") or r"D:\woek\系统数据区\多agent工作台", "dispatch-briefs")
            os.makedirs(brief_dir, exist_ok=True)
            tid = re.sub(r"[^A-Za-z0-9_-]", "_", str(task.get("id") or "task"))
            att = int(task.get("attempt_no") or 1)
            offloaded_path = os.path.join(brief_dir, f"{tid}-r{att}.md")
            with open(offloaded_path, "w", encoding="utf-8") as bf:
                bf.write(text + "\n")
            title_short = str(task.get("title") or "").strip()[:60]
            text_one_line = f"逆子，任务 {task.get('id', '')}（第 {att} 轮：{title_short}）的完整说明已保存到 {offloaded_path} ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
        env = dict(os.environ)
        env["WB_CDP"] = self._proxy_url()
        env["PYTHONUTF8"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        node = self._get_node()
        if node:
            env["WB_MCP_NODE"] = node
        argv = [self.python_exe, self.mcp_server, "--send", text_one_line,
                "--dispatch-id", dispatch_id, "--source-kind", "woek-workbench"]
        try:
            p = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace",
                               timeout=self.send_timeout_s, env=env, cwd=self.bridge_dir,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except Exception as e:
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(), "error": "send exception: %s" % e}
        out = (p.stdout or "").strip()
        r = None
        try:
            r = json.loads(out)
        except Exception:
            r = None
        if not isinstance(r, dict):
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(),
                    "error": "bridge bad output rc=%s" % p.returncode,
                    "detail": ((out or "") + (p.stderr or ""))[-300:]}
        status = r.get("status")
        witnesses = r.get("witnesses") if isinstance(r.get("witnesses"), dict) else {}
        # WorkBuddy 长气泡折叠/滚动时，wb_cdp_drive 可能在发出后因尾部滚动出视口误报 truncated；
        # 只要正文已确证出现在对话框外（outside=True），说明消息已真发且逆子正在执行，继续转 running 轮询回执。
        ok = status in ("sent", "duplicate") or (status == "truncated" and bool(witnesses.get("outside")))
        err = None
        if not ok:
            err = "%s: %s" % (status, r.get("reason") or r.get("hint") or r.get("error") or "")
        return {
            "dispatch_id": dispatch_id, "ok": bool(ok), "sent_at": now_iso(),
            "status": status, "message_anchor": r.get("message_anchor"),
            "witnesses": r.get("witnesses"), "duplicate": status == "duplicate",
            "error": err, "detail": r,
        }

    def send_notice(self, text: str, dispatch_id: str) -> dict:
        """发送纯结项播报/通知到逆子目标对话框（不带派活模板，自动切目标会话）。"""
        sel = self.ensure_dialog()
        if not sel.get("ok"):
            return {
                "dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(),
                "error": "target_dialog_not_selected: %s" % (sel.get("error") or sel.get("status") or "unknown"),
                "detail": sel,
            }
        text_one_line = " ".join(str(text or "").splitlines()).strip()
        if len(text_one_line) > 420:
            text_one_line = text_one_line[:417] + "..."
        env = dict(os.environ)
        env["WB_CDP"] = self._proxy_url()
        env["PYTHONUTF8"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        node = self._get_node()
        if node:
            env["WB_MCP_NODE"] = node
        argv = [self.python_exe, self.mcp_server, "--send", text_one_line,
                "--dispatch-id", dispatch_id, "--source-kind", "woek-workbench-notice"]
        try:
            p = subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace",
                               timeout=min(float(self.send_timeout_s), 90.0), env=env, cwd=self.bridge_dir,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except Exception as e:
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(), "error": "notice send exception: %s" % e}
        out = (p.stdout or "").strip()
        try:
            r = json.loads(out)
        except Exception:
            r = None
        if not isinstance(r, dict):
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(),
                    "error": "bridge bad output rc=%s" % p.returncode,
                    "detail": ((out or "") + (p.stderr or ""))[-300:]}
        status = r.get("status")
        witnesses = r.get("witnesses") if isinstance(r.get("witnesses"), dict) else {}
        ok = status in ("sent", "duplicate") or (status == "truncated" and bool(witnesses.get("outside")))
        err = None if ok else ("%s: %s" % (status, r.get("reason") or r.get("hint") or r.get("error") or ""))
        return {"dispatch_id": dispatch_id, "ok": bool(ok), "sent_at": now_iso(), "status": status, "error": err, "detail": r}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        marker = "⟨wb:%s⟩" % hashlib.sha256(str(dispatch_id).encode("utf-8")).hexdigest()[:8]
        extra = ["--cursor", cursor_before or "", "--marker", marker, "--anchor", anchor or ""]
        m_tid = re.search(r"\b(T-\d{8}-\d+)\b", str(dispatch_id or ""))
        if m_tid:
            extra += ["--task-id", m_tid.group(1)]
        r = self._helper("poll", extra, timeout=15)
        if not r.get("ok"):
            return {"state": "running", "detail": "helper_error: %s" % (r.get("error") or "unknown")}
        st = r.get("state")
        if st == "done":
            raw = r.get("raw_reply") or ""
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": r.get("finished_at") or now_iso(),
                "matched_by": r.get("matched_by"),
            }
        if st == "error":
            return {"state": "error", "detail": r.get("detail") or "nizi poll error"}
        return {"state": "running", "detail": r.get("detail"), "raw_reply": r.get("raw_reply") or ""}


class GenericCdpAdapter(AgentAdapter):
    """T-20261222-005：通用 CDP 执行者适配器（profile 配置驱动）。

    - profile 支持三种形态：dict / JSON 文件路径 / 内联 JSON 字符串；统一转成 `--profile` 参数。
    - 所有真实 DOM 交互走 wb_generic_cdp.mjs 的 probe/state/send/poll/inspect 五子命令。
    - 页面结构差异全部由 profile 的选择器数组与 quirks 描述，不改钉版 wb_cdp_drive.mjs。
    - 所有 subprocess.run 均带 CREATE_NO_WINDOW；超长正文自动落盘 dispatch-briefs。
    - busy 一律拒发（mjs send exit 6 → status=busy），不点停止、不打断。
    """

    def __init__(
        self,
        cdp_url: str = "http://127.0.0.1:9223",
        profile: dict | str | None = None,
        driver: str | None = None,
        node: str | None = None,
        timeout_s: float = 10.0,
        poll_timeout_s: float = 30.0,
        send_timeout_s: float = 240.0,
        offload_threshold: int = 1200,
        id: str = "generic-cdp",
        name: str = "通用 CDP 执行者",
        channel: str = "generic-cdp",
        text_style: str = "structured",
    ):
        self.id = id
        self.name = name
        self.channel = channel
        self.cdp_url = str(cdp_url).rstrip("/")
        self.profile = profile
        self.driver = driver or os.path.join(HERE, "wb_generic_cdp.mjs")
        self._node = node
        self.timeout_s = timeout_s
        self.poll_timeout_s = poll_timeout_s
        self.send_timeout_s = send_timeout_s
        self.offload_threshold = int(offload_threshold)
        self.text_style = text_style

    # ---- helpers ----
    def _get_node(self):
        if self._node is None:
            self._node = find_node()
        return self._node

    def profile_arg(self) -> str:
        """把 profile 规范化成传给 mjs `--profile` 的字符串（内联 JSON 或文件路径）。"""
        p = self.profile
        if p is None:
            return ""
        if isinstance(p, dict):
            return json.dumps(p, ensure_ascii=False)
        s = str(p).strip()
        if not s:
            return ""
        if s.startswith("{"):
            # 内联 JSON：先校验可解析，避免把坏串透传到 node 侧
            json.loads(s)
            return s
        if not os.path.isfile(s):
            raise RuntimeError("profile file not found: %s" % s)
        return s

    def _get_json(self, path: str, timeout: float):
        with urllib.request.urlopen(self.cdp_url + path, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", errors="replace"))

    def _run(self, cmd: str, extra: list | None = None, timeout: float | None = None) -> dict:
        node = self._get_node()
        if not node:
            return {"ok": False, "error": "node-not-found"}
        if not os.path.isfile(self.driver):
            return {"ok": False, "error": "driver-not-found: %s" % self.driver}
        argv = [node, self.driver, cmd, "--cdp", self.cdp_url]
        try:
            pa = self.profile_arg()
        except Exception as e:
            return {"ok": False, "error": "profile_invalid: %s" % e}
        if pa:
            argv += ["--profile", pa]
        argv += list(extra or [])
        try:
            p = subprocess.run(
                argv, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=timeout or self.timeout_s,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except Exception as e:
            return {"ok": False, "error": "helper_spawn_failed: %s" % e}
        out = (p.stdout or "").strip().splitlines()
        line = out[-1] if out else ""
        try:
            return json.loads(line)
        except Exception:
            return {"ok": False, "error": "helper_bad_output",
                    "detail": ((p.stdout or "") + (p.stderr or ""))[:300], "returncode": p.returncode}

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        try:
            self._get_json("/json/version", min(float(self.timeout_s), 3.0))
        except Exception as e:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "cdp unreachable: %s" % e, "cdp": self.cdp_url, "implemented": True}
        r = self._run("probe", timeout=self.timeout_s)
        ms = int((time.time() - t0) * 1000)
        if not r.get("ok"):
            return {"ok": False, "latency_ms": ms, "detail": r.get("error") or "probe failed",
                    "cdp": self.cdp_url, "implemented": True, "probe": r}
        matched = r.get("matched") or {}
        ok = bool(matched.get("editor")) and bool(matched.get("sendBtn"))
        detail = "ok (target=%s, editor=%s, send=%s, busy=%s)" % (
            str(r.get("sessionTitle") or r.get("profile", {}).get("target") or "?")[:60],
            matched.get("editor"), matched.get("sendBtn"), r.get("busy"))
        return {"ok": ok, "latency_ms": ms, "detail": detail, "cdp": self.cdp_url,
                "implemented": True, "matched": matched, "busy": bool(r.get("busy")),
                "session_title": r.get("sessionTitle") or "", "probe": r}

    def probe_busy(self) -> bool:
        r = self._run("probe", timeout=self.timeout_s)
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "generic probe failed")
        return bool(r.get("busy"))

    def cursor(self) -> str:
        r = self._run("state", timeout=self.timeout_s)
        if not r.get("ok"):
            raise RuntimeError(r.get("error") or "generic state failed")
        return str(r.get("cursor") or "gen|0|0|0")

    def inspect(self) -> dict:
        """只读扫描目标页面，输出候选选择器草案（供填写 profile）。"""
        return self._run("inspect", timeout=self.timeout_s)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = (build_dispatch_text(task, anchor) if self.text_style == "structured"
                else build_natural_dispatch_text(task, anchor))
        offloaded_path = None
        payload = text
        # 超长正文：落盘 dispatch-briefs，只把极短提示送进输入框（避免逐字键入超时/气泡裁切）
        if len(str(text)) > self.offload_threshold:
            brief_dir = os.path.join(
                os.environ.get("WOEK_WB_DATA") or r"D:\woek\系统数据区\多agent工作台", "dispatch-briefs")
            os.makedirs(brief_dir, exist_ok=True)
            tid = re.sub(r"[^A-Za-z0-9_-]", "_", str(task.get("id") or "task"))
            att = int(task.get("attempt_no") or 1)
            offloaded_path = os.path.join(brief_dir, "%s-r%d-generic.md" % (tid, att))
            with open(offloaded_path, "w", encoding="utf-8") as bf:
                bf.write(text + "\n")
            title_short = str(task.get("title") or "").strip()[:60]
            payload = ("任务 %s（第 %d 轮：%s）的完整说明已保存到 %s ，请先读取该文件再执行，"
                       "完成后直接回复结果和关键验证输出。") % (
                           task.get("id", ""), att, title_short, offloaded_path)
        # 正文落临时文件，走 mjs `send <file>`，避免命令行长度与特殊字符问题
        tmp_path = None
        try:
            fd, tmp_path = tempfile.mkstemp(prefix="wb_generic_send_", suffix=".txt")
            with os.fdopen(fd, "w", encoding="utf-8") as tf:
                tf.write(payload)
            r = self._run("send", [tmp_path], timeout=self.send_timeout_s)
        finally:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass
        status = r.get("status")
        ok = bool(r.get("ok")) and status in ("sent", "duplicate")
        err = None
        if status == "busy":
            err = "target_busy: %s" % (r.get("reason") or "target-generating")
        elif not ok:
            err = "%s: %s" % (status or r.get("error") or "unknown", r.get("reason") or "")
        return {
            "dispatch_id": dispatch_id, "ok": ok, "sent_at": now_iso(),
            "status": status, "cursor_before": r.get("cursor_before"),
            "offloaded_path": offloaded_path, "error": err, "detail": r,
        }

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        marker = "⟨wb:%s⟩" % hashlib.sha256(str(dispatch_id).encode("utf-8")).hexdigest()[:8]
        r = self._run("poll", ["--cursor", cursor_before or "", "--marker", marker,
                               "--anchor", anchor or "", "--wait", str(int(self.poll_timeout_s * 1000))],
                      timeout=self.poll_timeout_s + 5)
        st = r.get("state")
        if st == "done":
            raw = r.get("raw_reply") or ""
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": r.get("finished_at") or now_iso(),
                "matched_by": r.get("matched_by"),
            }
        if st == "error":
            return {"state": "error", "detail": r.get("detail") or "generic poll error"}
        return {"state": "running", "detail": r.get("detail"), "raw_reply": r.get("raw_reply") or ""}


class GenericMcpAdapter(AgentAdapter):
    """T-20261222-006：通用 MCP 执行者适配器（stdio / Streamable HTTP）。

    配置：
      transport   'stdio' | 'http'
      stdio:      command / args / env / cwd
      http:       url / headers
      tool_name   接活工具名（health 会核对它存在）
      prompt_arg 该工具接收派活正文的入参字段名（默认 'prompt'）
      extra_args 额外固定入参 dict（会合并进 arguments，prompt_arg 优先）
      timeout_s  RPC 超时

    send 在后台守护线程异步 tools/call，用 dispatch_id 记录状态，绝不阻塞调度器；
    probe_busy 反映在途调用；poll 复用 parse_receipt 解析回执；list_tools 供接入向导发现工具与 schema。
    """

    def __init__(
        self,
        transport: str = "stdio",
        command: str | None = None,
        args: list | None = None,
        env: dict | None = None,
        cwd: str | None = None,
        url: str | None = None,
        headers: dict | None = None,
        tool_name: str = "submit_task",
        prompt_arg: str = "prompt",
        extra_args: dict | None = None,
        timeout_s: float = 30.0,
        id: str = "generic-mcp",
        name: str = "通用 MCP 执行者",
        channel: str = "generic-mcp",
        text_style: str = "structured",
    ):
        self.id = id
        self.name = name
        self.channel = channel
        self.transport = str(transport or "stdio").strip().lower()
        self.command = command
        self.args = args
        self.env = env
        self.cwd = cwd
        self.url = url
        self.headers = headers
        self.tool_name = tool_name
        self.prompt_arg = prompt_arg
        self.extra_args = dict(extra_args or {})
        self.timeout_s = float(timeout_s)
        self.text_style = text_style
        self._client = None
        self._client_lock = threading.Lock()
        self._calls: dict[str, dict] = {}
        self._calls_lock = threading.Lock()

    # ---- client ----
    def _get_client(self):
        with self._client_lock:
            if self._client is None:
                from wb_mcp_client import make_stdio_client, make_http_client
                if self.transport == "http":
                    if not self.url:
                        raise RuntimeError("http transport requires url")
                    self._client = make_http_client(self.url, headers=self.headers, timeout_s=self.timeout_s)
                elif self.transport == "stdio":
                    if not self.command:
                        raise RuntimeError("stdio transport requires command")
                    self._client = make_stdio_client(
                        self.command, args=self.args, env=self.env, cwd=self.cwd, timeout_s=self.timeout_s)
                else:
                    raise RuntimeError("unknown transport: %s" % self.transport)
            return self._client

    def list_tools(self) -> dict:
        """接入向导用：返回 {ok, tools:[{name, description, inputSchema}], tool_name, tool_found}。"""
        try:
            tools = self._get_client().list_tools(timeout=self.timeout_s)
        except Exception as e:
            return {"ok": False, "error": "list_tools failed: %s" % e, "tools": [], "tool_name": self.tool_name}
        found = any(isinstance(t, dict) and t.get("name") == self.tool_name for t in tools)
        return {"ok": True, "tools": tools, "tool_name": self.tool_name, "tool_found": found}

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        try:
            client = self._get_client()
            if not getattr(client, "initialized", False):
                client.initialize(timeout=self.timeout_s)
            tools = client.list_tools(timeout=self.timeout_s)
        except Exception as e:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "mcp connect failed: %s" % e,
                    "transport": self.transport, "implemented": True}
        names = [t.get("name") for t in tools if isinstance(t, dict)]
        target = next((t for t in tools if isinstance(t, dict) and t.get("name") == self.tool_name), None)
        ok = target is not None
        detail = ("ok (server=%s, tools=%d, target=%s)" % (
            str(client.server_info.get("name") or "?"), len(tools), self.tool_name)) if ok else (
            "tool '%s' not found (tools=%s)" % (self.tool_name, names))
        return {"ok": ok, "latency_ms": int((time.time() - t0) * 1000), "detail": detail,
                "transport": self.transport, "implemented": True,
                "server_info": client.server_info, "tools": names, "tool_schema": target}

    def probe_busy(self) -> bool:
        with self._calls_lock:
            return any(str(c.get("state")) == "running" for c in self._calls.values())

    def cursor(self) -> str:
        with self._calls_lock:
            done = sum(1 for c in self._calls.values() if str(c.get("state")) == "done")
            running = sum(1 for c in self._calls.values() if str(c.get("state")) == "running")
        return "mcp|%d|%d|%s" % (done, running, self.id)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = (build_dispatch_text(task, anchor) if self.text_style == "structured"
                else build_natural_dispatch_text(task, anchor))
        arguments = dict(self.extra_args)
        arguments[self.prompt_arg] = text
        with self._calls_lock:
            self._calls[dispatch_id] = {"state": "running", "sent_at": now_iso(), "result": None, "error": None}

        def _worker():
            try:
                result = self._get_client().call_tool(self.tool_name, arguments, timeout=self.timeout_s)
                if result.get("is_error"):
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": result,
                            "error": str(result.get("text") or "tool returned isError")[:300],
                        }
                else:
                    with self._calls_lock:
                        self._calls[dispatch_id] = {"state": "done", "sent_at": now_iso(), "result": result, "error": None}
            except Exception as e:
                with self._calls_lock:
                    self._calls[dispatch_id] = {"state": "error", "sent_at": now_iso(), "result": None, "error": str(e)[:300]}

        threading.Thread(target=_worker, daemon=True, name="mcp-send-%s" % dispatch_id[:12]).start()
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(),
                "status": "dispatched", "async": True, "tool": self.tool_name,
                "arguments": sorted(arguments.keys())}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        with self._calls_lock:
            state = dict(self._calls.get(dispatch_id) or {})
        st = state.get("state")
        if st == "done":
            result = state.get("result") or {}
            raw = str(result.get("text") or "")
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": now_iso(), "matched_by": "mcp_async_call",
            }
        if st == "error":
            return {"state": "error", "detail": state.get("error") or "mcp call error"}
        return {"state": "running", "detail": "mcp tool call in flight"}

    def close(self) -> None:
        with self._client_lock:
            c = self._client
            self._client = None
        if c is not None:
            try:
                c.close()
            except Exception:
                pass


class GenericCliAdapter(AgentAdapter):
    """T-20261223-011：通用 CLI 执行者适配器（命令驱动）。

    配置：
      command            必填，可执行文件路径或命令名（绝对路径存在或 shutil.which 命中）
      args               字符串列表，支持 {prompt} / {brief_file} / {task_id} 占位符
      prompt_mode        'stdin' | 'arg' | 'file'（默认 'stdin'）
      cwd                可选工作目录（提供时必须为有效目录）
      env                可选键值字典（叠加在当前进程环境之上）
      timeout_s          默认 300
      version_args       默认 ['--version']
      offload_threshold  默认 2000（arg 模式正文超长时落盘 dispatch-briefs/<tid>-r<n>-cli.md + 短提示兜底）

    安全纪律：全部子进程调用一律列表参数 + CREATE_NO_WINDOW，严禁 shell=True。
    send 在后台守护线程异步执行 CLI，不阻塞调度器；poll 返回 running / done / error（含 stderr 尾部）。
    """

    def __init__(
        self,
        command: str | None = None,
        args: list | None = None,
        prompt_mode: str = "stdin",
        cwd: str | None = None,
        env: dict | None = None,
        timeout_s: float = 300.0,
        version_args: list | None = None,
        offload_threshold: int = 2000,
        id: str = "generic-cli",
        name: str = "通用 CLI 执行者",
        channel: str = "generic-cli",
        text_style: str = "structured",
        on_log=None,
    ):
        self.id = id
        self.name = name
        self.channel = channel
        self.command = str(command or "").strip()
        self.args = [str(a) for a in args] if isinstance(args, (list, tuple)) else []
        self.prompt_mode = str(prompt_mode or "stdin").strip().lower()
        self.cwd = str(cwd).strip() if cwd else None
        self.env = {str(k): str(v) for k, v in env.items()} if isinstance(env, dict) else {}
        try:
            self.timeout_s = float(timeout_s if timeout_s is not None else 300.0)
        except Exception:
            self.timeout_s = 300.0
        if self.timeout_s <= 0:
            self.timeout_s = 300.0
        self.version_args = ([str(a) for a in version_args]
                             if isinstance(version_args, (list, tuple)) and version_args else ["--version"])
        try:
            self.offload_threshold = int(offload_threshold if offload_threshold is not None else 2000)
        except Exception:
            self.offload_threshold = 2000
        self.text_style = text_style
        self.on_log = on_log
        self._calls: dict[str, dict] = {}
        self._procs: dict[str, object] = {}
        self._logs: dict[str, list] = {}
        self._calls_lock = threading.Lock()

    def _kill_process_tree(self, proc) -> None:
        if proc is None:
            return
        pid = getattr(proc, "pid", None)
        if os.name == "nt" and pid:
            try:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(pid)],
                    capture_output=True, timeout=5,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
            except Exception:
                pass
        try:
            if getattr(proc, "poll", lambda: 0)() is None:
                proc.kill()
        except Exception:
            pass

    def get_logs(self, dispatch_id: str, limit: int = 150) -> list:
        with self._calls_lock:
            buf = list(self._logs.get(dispatch_id) or [])
        if limit and limit > 0:
            return buf[-int(limit):]
        return buf

    def abort(self, dispatch_id: str, reason: str = "aborted by user") -> dict:
        with self._calls_lock:
            proc = self._procs.get(dispatch_id)
            st = self._calls.get(dispatch_id)
            if st is not None:
                st["aborted"] = True
                st["abort_reason"] = reason
        if proc is not None:
            self._kill_process_tree(proc)
        with self._calls_lock:
            self._procs.pop(dispatch_id, None)
            if dispatch_id in self._calls:
                self._calls[dispatch_id]["state"] = "error"
                self._calls[dispatch_id]["error"] = reason
        return {"ok": True, "dispatch_id": dispatch_id, "killed": proc is not None, "reason": reason}

    # ---- helpers ----
    def resolve_command(self) -> str | None:
        """解析 command：绝对/带路径分隔符 → 必须存在文件；否则 shutil.which。"""
        cmd = self.command
        if not cmd:
            return None
        if os.path.isabs(cmd) or os.sep in cmd or "/" in cmd:
            return cmd if os.path.isfile(cmd) else None
        return shutil.which(cmd)

    def _env_full(self) -> dict:
        e = dict(os.environ)
        for k, v in self.env.items():
            e[k] = str(v)
        return e

    def _brief_path(self, task: dict) -> str:
        brief_dir = os.path.join(
            os.environ.get("WOEK_WB_DATA") or r"D:\woek\系统数据区\多agent工作台", "dispatch-briefs")
        os.makedirs(brief_dir, exist_ok=True)
        tid = re.sub(r"[^A-Za-z0-9_-]", "_", str(task.get("id") or "task"))
        att = int(task.get("attempt_no") or 1)
        return os.path.join(brief_dir, "%s-r%d-cli.md" % (tid, att))

    def _write_brief(self, task: dict, text: str) -> str:
        path = self._brief_path(task)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text + "\n")
        return path

    def _build_invocation(self, task: dict, text: str):
        """按 prompt_mode 组装 argv / stdin 正文 / 落盘任务书路径，返回 (argv, stdin_text, brief_file)。"""
        tid = str(task.get("id") or "")
        raw_args = [str(a) for a in self.args]
        argv = [a.replace("{task_id}", tid) for a in raw_args]
        mode = self.prompt_mode
        stdin_text = None
        brief_file = None
        need_file = (mode == "file") or any("{brief_file}" in a for a in raw_args)
        if need_file:
            brief_file = self._write_brief(task, text)
            argv = [a.replace("{brief_file}", brief_file) for a in argv]
        if mode == "stdin":
            stdin_text = text
            if any("{prompt}" in a for a in raw_args):
                if len(text) > self.offload_threshold:
                    if not brief_file:
                        brief_file = self._write_brief(task, text)
                    short = ("任务 %s 的完整说明已保存到 %s ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
                             % (tid, brief_file))
                    argv = [a.replace("{prompt}", short) for a in argv]
                else:
                    argv = [a.replace("{prompt}", text) for a in argv]
        elif mode == "arg":
            over = len(text) > self.offload_threshold
            if over and not brief_file:
                brief_file = self._write_brief(task, text)
            short = ("任务 %s 的完整说明已保存到 %s ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
                     % (tid, brief_file)) if over else text
            has_prompt_ph = any("{prompt}" in a for a in raw_args)
            if has_prompt_ph:
                argv = [a.replace("{prompt}", short) for a in argv]
            else:
                argv.append(short)
        elif mode == "file":
            if not any("{brief_file}" in a for a in raw_args):
                argv.append(brief_file)
        else:
            raise ValueError("unknown prompt_mode: %s" % mode)
        return argv, stdin_text, brief_file

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        rc = self.resolve_command()
        if not rc:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "command not found: %s" % (self.command or "(empty)"),
                    "resolved_command": None, "implemented": True}
        if self.cwd and not os.path.isdir(self.cwd):
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "cwd not a directory: %s" % self.cwd,
                    "resolved_command": rc, "implemented": True}
        return {"ok": True, "latency_ms": int((time.time() - t0) * 1000),
                "detail": "ok (%s, prompt_mode=%s)" % (os.path.basename(rc) or rc, self.prompt_mode),
                "resolved_command": rc, "implemented": True}

    def probe_cli(self) -> dict:
        """只读运行 [resolved_command, *version_args]（timeout=8s，CREATE_NO_WINDOW）。"""
        t0 = time.time()
        rc = self.resolve_command()
        if not rc:
            return {"ok": False, "resolved_command": None, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "command not found: %s" % (self.command or "(empty)")}
        if self.cwd and not os.path.isdir(self.cwd):
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "cwd not a directory: %s" % self.cwd}
        argv = [rc] + list(self.version_args)
        try:
            p = subprocess.run(
                argv, capture_output=True, text=True, encoding="utf-8", errors="replace",
                timeout=8, cwd=self.cwd or None, env=self._env_full(),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired:
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "version probe timeout (8s)"}
        except Exception as e:
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "spawn failed: %s" % e}
        out = ((p.stdout or "") + (("\n" + p.stderr) if p.stderr else "")).strip()
        return {"ok": p.returncode == 0, "resolved_command": rc, "returncode": p.returncode,
                "version_output": out[:2000], "latency_ms": int((time.time() - t0) * 1000)}

    def probe_busy(self) -> bool:
        with self._calls_lock:
            return any(str(c.get("state")) == "running" for c in self._calls.values())

    def cursor(self) -> str:
        with self._calls_lock:
            done = sum(1 for c in self._calls.values() if str(c.get("state")) == "done")
            running = sum(1 for c in self._calls.values() if str(c.get("state")) == "running")
        return "cli|%d|%d|%s" % (done, running, self.id)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = (build_dispatch_text(task, anchor) if self.text_style == "structured"
                else build_natural_dispatch_text(task, anchor))
        task_id = str(task.get("id") or "")
        with self._calls_lock:
            self._calls[dispatch_id] = {
                "state": "running", "sent_at": now_iso(), "result": None, "error": None,
                "brief_file": None, "returncode": None, "prompt_mode": self.prompt_mode,
                "pid": None, "last_output_at": now_iso(), "aborted": False,
            }
            self._logs[dispatch_id] = []

        def _append_log(stream_name: str, raw_line: str):
            line = raw_line.rstrip("\r\n")
            if len(line) > 1000:
                line = line[:999] + "…"
            entry = {"ts": now_iso(), "stream": stream_name, "text": line}
            with self._calls_lock:
                buf = self._logs.setdefault(dispatch_id, [])
                buf.append(entry)
                if len(buf) > 200:
                    del buf[:-200]
                if dispatch_id in self._calls:
                    self._calls[dispatch_id]["last_output_at"] = entry["ts"]
            cb = self.on_log
            if callable(cb):
                try:
                    cb(task_id, dispatch_id, stream_name, line, entry["ts"])
                except Exception:
                    pass

        def _worker():
            proc = None
            stdout_chunks = []
            stderr_chunks = []
            try:
                rc = self.resolve_command()
                if not rc:
                    raise RuntimeError("command not found: %s" % (self.command or "(empty)"))
                eff_cwd = str(task.get("project_cwd") or "").strip() or self.cwd or None
                if eff_cwd and not os.path.isdir(eff_cwd):
                    raise RuntimeError("cwd not a directory: %s" % eff_cwd)
                eff_env = self._env_full()
                proj_env = task.get("project_env")
                if isinstance(proj_env, dict) and proj_env:
                    eff_env = dict(eff_env)
                    for k, v in proj_env.items():
                        ks = str(k or "").strip()
                        if ks:
                            eff_env[ks] = str(v if v is not None else "")
                argv, stdin_text, brief_file = self._build_invocation(task, text)
                full_argv = [rc] + list(argv)
                proc = subprocess.Popen(
                    full_argv,
                    stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, encoding="utf-8", errors="replace", bufsize=1,
                    cwd=eff_cwd, env=eff_env,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
                with self._calls_lock:
                    self._procs[dispatch_id] = proc
                    if dispatch_id in self._calls:
                        self._calls[dispatch_id]["pid"] = proc.pid
                        self._calls[dispatch_id]["brief_file"] = brief_file

                def _pump(pipe, chunks, sname):
                    try:
                        for ln in iter(pipe.readline, ""):
                            chunks.append(ln)
                            _append_log(sname, ln)
                    except Exception:
                        pass
                    finally:
                        try:
                            pipe.close()
                        except Exception:
                            pass

                t_out = threading.Thread(target=_pump, args=(proc.stdout, stdout_chunks, "stdout"), daemon=True)
                t_err = threading.Thread(target=_pump, args=(proc.stderr, stderr_chunks, "stderr"), daemon=True)
                t_out.start()
                t_err.start()

                if stdin_text is not None and proc.stdin is not None:
                    try:
                        proc.stdin.write(stdin_text)
                        proc.stdin.flush()
                    except Exception:
                        pass
                    finally:
                        try:
                            proc.stdin.close()
                        except Exception:
                            pass

                try:
                    proc.wait(timeout=self.timeout_s)
                except subprocess.TimeoutExpired:
                    self._kill_process_tree(proc)
                    t_out.join(timeout=2)
                    t_err.join(timeout=2)
                    err = "".join(stderr_chunks)
                    tail = err.strip()[-800:]
                    msg = "cli timeout after %ss" % self.timeout_s
                    if tail:
                        msg += ": " + tail
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": None, "brief_file": brief_file,
                            "stderr_tail": tail, "error": msg[:1200],
                        }
                    return

                t_out.join(timeout=3)
                t_err.join(timeout=3)
                out = "".join(stdout_chunks)
                err = "".join(stderr_chunks)
                with self._calls_lock:
                    was_aborted = bool((self._calls.get(dispatch_id) or {}).get("aborted"))
                    abort_reason = (self._calls.get(dispatch_id) or {}).get("abort_reason") or "aborted by user"
                if was_aborted:
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": proc.returncode, "brief_file": brief_file,
                            "stderr_tail": err.strip()[-800:], "error": abort_reason,
                        }
                    return
                code = proc.returncode
                if code != 0:
                    tail = err.strip()[-800:] or out.strip()[-800:]
                    msg = "cli exited with code %s" % code
                    if tail:
                        msg += ": " + tail
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": code, "brief_file": brief_file,
                            "stderr_tail": tail, "error": msg[:1200],
                        }
                    return
                with self._calls_lock:
                    self._calls[dispatch_id] = {
                        "state": "done", "sent_at": now_iso(),
                        "result": {"stdout": out, "stderr": err},
                        "returncode": code, "brief_file": brief_file, "error": None,
                    }
            except Exception as e:
                with self._calls_lock:
                    self._calls[dispatch_id] = {
                        "state": "error", "sent_at": now_iso(), "result": None,
                        "returncode": None, "error": ("cli spawn failed: %s" % e)[:600],
                    }
            finally:
                with self._calls_lock:
                    self._procs.pop(dispatch_id, None)

        threading.Thread(target=_worker, daemon=True, name="cli-send-%s" % str(dispatch_id)[:12]).start()
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(),
                "status": "dispatched", "async": True, "prompt_mode": self.prompt_mode}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        with self._calls_lock:
            state = dict(self._calls.get(dispatch_id) or {})
        st = state.get("state")
        if st == "done":
            result = state.get("result") or {}
            raw = str(result.get("stdout") or "")
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"], "finished_at": now_iso(),
                "matched_by": "cli_async_exec", "returncode": state.get("returncode"),
                "stderr_tail": (str(result.get("stderr") or "")).strip()[-400:],
            }
        if st == "error":
            return {"state": "error", "detail": state.get("error") or "cli error",
                    "returncode": state.get("returncode"),
                    "stderr_tail": state.get("stderr_tail") or ""}
        return {
            "state": "running", "detail": "cli process in flight",
            "pid": state.get("pid"), "last_output_at": state.get("last_output_at"),
            "log_tail": self.get_logs(dispatch_id, limit=20),
        }

    def close(self) -> None:
        with self._calls_lock:
            procs = list(self._procs.values())
            self._procs.clear()
        for p in procs:
            self._kill_process_tree(p)


class MockAdapter(AgentAdapter):
    """自测用执行者：可编程在线/忙碌/发送失败/回复。"""

    def __init__(self, id: str = "wuer", name: str = "Mock · 吾儿", channel: str = "mock"):
        self.id = id
        self.name = name
        self.channel = channel
        self.online = True
        self.busy = False
        self.latency_ms = 0
        self.health_detail = "mock online"
        self.cursor_value = "0"
        self.sent: list = []
        self.notices: list = []
        self.replies: dict = {}
        self.poll_calls: list = []
        self.send_should_fail = None

    def health(self) -> dict:
        return {"ok": bool(self.online), "latency_ms": int(self.latency_ms or 0),
                "detail": self.health_detail if self.online else "mock offline"}

    def probe_busy(self) -> bool:
        return bool(self.busy)

    def cursor(self) -> str:
        return str(self.cursor_value)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        self.sent.append({
            "dispatch_id": dispatch_id,
            "task_id": task.get("id"),
            "attempt_no": task.get("attempt_no"),
            "anchor": anchor,
            "text": build_dispatch_text(task, anchor),
            "upstream_context": task.get("upstream_context") or [],
            "contract_discipline": task.get("contract_discipline"),
            "open_contract_goals": task.get("open_contract_goals") or [],
            "payload": task,
            "ts": now_iso(),
        })
        if self.send_should_fail:
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(), "error": str(self.send_should_fail)}
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(), "message_id": "mock-" + dispatch_id}

    def send_notice(self, text: str, dispatch_id: str) -> dict:
        self.notices.append({"dispatch_id": dispatch_id, "text": text, "ts": now_iso()})
        if self.send_should_fail:
            return {"dispatch_id": dispatch_id, "ok": False, "sent_at": now_iso(), "error": str(self.send_should_fail)}
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(), "status": "sent"}

    def set_reply(self, dispatch_id: str, raw: str, state: str = "done"):
        if state == "done":
            p = parse_receipt(raw)
            self.replies[dispatch_id] = {
                "state": "done",
                "raw_reply": raw,
                "summary": p["summary"],
                "evidence": p["evidence"],
                "receipt": p["receipt"],
                "receipt_found": p["receipt_found"],
                "finished_at": now_iso(),
            }
        else:
            self.replies[dispatch_id] = {"state": state, "raw_reply": raw, "detail": "mock_" + state}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        self.poll_calls.append({"dispatch_id": dispatch_id, "cursor_before": cursor_before, "anchor": anchor, "ts": now_iso()})
        r = self.replies.get(dispatch_id)
        if r is None:
            return {"state": "running", "detail": "mock pending"}
        return dict(r)
