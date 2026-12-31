# -*- coding: utf-8 -*-
"""workbench.adapters.cdp —— Generic CDP adapter and WorkBuddy CDP adapter."""
from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from workbench.adapters.base import (
    AgentAdapter,
    build_dispatch_text,
    find_node,
    now_iso,
    parse_receipt,
    _format_contract_discipline,
    _format_open_contract_goals,
    _format_project_memory,
    _format_upstream_context,
)
from workbench.config import (
    DEFAULT_DATA_DIR,
    REPO_ROOT,
    resolve_driver,
    resolve_workbuddy_bridge_server,
)

HERE = str(REPO_ROOT)

def build_natural_dispatch_text(task: dict, anchor: str) -> str:
    """阶段 D：给Agent-1（WorkBuddy）的自然对话风格派活正文（不走 `[工作台任务 ...]` 排单格式）。

    仍保留：任务 id / 轮次 / 锚 / 验收标准 / `---WORKBENCH-RECEIPT---` 回执尾块模板，
    供 poll 匹配与 parse_receipt 解析。
    """
    title = task.get("title") or ""
    brief = (task.get("brief") or "").strip()
    acc = task.get("acceptance") or []
    lines = [
        "Agent-1，操作员这边有个任务想请你帮忙处理一下（第 %s 轮，任务编号 %s，回执锚 %s）。"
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


_TRANSIENT_BANNER_PHRASES = (
    "网络连接失败",
    "持续检测网络状态中",
    "系统将在检测网络恢复后自动重试",
)
_MIDSTREAM_TAIL_LINES = (
    "思考中",
    "思考中...",
    "思考中…",
    "深度思考中",
    "正在思考",
    "正在生成",
    "生成中...",
    "生成中…",
    "运行命令",
    "查看文件",
    "搜索文件",
    "编辑文件",
    "工具调用中",
    "正在调用工具",
    "执行中",
    "执行中...",
    "执行中…",
    "处理中",
    "处理中...",
    "处理中…",
    "等待模型响应",
    "继续执行",
    "调用工具中",
)
_MIDSTREAM_TAIL_PREFIXES = (
    "调用工具中",
    "正在调用",
    "正在读取",
    "正在运行",
    "正在检查",
    "正在排查",
    "正在扫描",
    "正在探测",
    "正在执行",
    "正在测试",
    "正在核对",
    "正在比对",
    "正在验证",
    "正在同步",
    "正在推送",
    "正在导出",
    "正在编译",
    "正在重启",
    "正在重载",
    "正在等待",
    "等待模型响应",
    "等待后台",
    "后台任务",
)
_MIDSTREAM_SHORT_PROGRESS_RE = re.compile(
    r"(?:完成后(?:立即)?(?:回报|通知|输出|给出|告知)"
    r"|马上(?:回报|给你|出结果|确认|通知)"
    r"|正在[^。！？\n]{0,42}(?:检查|排查|扫描|探测|查询|读取|比对|核对|分析|定位|采集|收集|整理|启动|重启|等待|生成|重生成|升级|备份|修复|修改|更新|写入|提交|推送|同步|执行|运行|测试|拉取|编译|验证|复跑|刷新|重载|导出|构建|处理|安装|下载|校验)"
    r"|正在后台|等待.{0,20}(?:完成|通知|结束|返回|结果|确认|导出|探活)|后台任务.{0,16}(?:运行|执行))"
)
_MIDSTREAM_DONE_EXEMPT_RE = re.compile(r"---END-RECEIPT---|验收回执完成|OVERALL_PASS|```(?:json)?[\s\S]*```")
_MIDSTREAM_GRACE_S = 90.0


def _is_transient_network_banner(raw: str) -> bool:
    s = (raw or "").strip()
    if not s or len(s) > 320:
        return False
    return any(p in s for p in _TRANSIENT_BANNER_PHRASES)


def _incomplete_reply_reason(raw: str) -> str | None:
    """Return a wait reason if WorkBuddy/CDP captured a transient disconnect or mid-stream thinking/progress state."""
    if _is_transient_network_banner(raw):
        return "transient_network_banner_waiting"
    s = (raw or "").strip()
    if not s:
        return None
    if _MIDSTREAM_DONE_EXEMPT_RE.search(s):
        return None
    # Check standalone status lines near the tail (last 200 chars) to avoid false positives in prose
    tail_lines = [ln.strip() for ln in s[-200:].splitlines() if ln.strip()]
    if any(ln in _MIDSTREAM_TAIL_LINES or any(ln.startswith(px) for px in _MIDSTREAM_TAIL_PREFIXES) for ln in tail_lines):
        return "midstream_thinking_waiting"
    last_ln = tail_lines[-1] if tail_lines else ""
    if (len(s) < 280 and _MIDSTREAM_SHORT_PROGRESS_RE.search(s)) or (len(last_ln) < 160 and _MIDSTREAM_SHORT_PROGRESS_RE.search(last_ln)):
        return "midstream_progress_waiting"
    return None


class NiziAdapter(AgentAdapter):
    """Agent-1 · WorkBuddy（CDP 9223）真实适配器（阶段 D）。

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
        self.id = "agent-1"
        self.name = "Agent-1 · WorkBuddy"
        self.channel = "workbuddy-cdp:9223"
        self.cdp_url = cdp_url.rstrip("/")
        self.bridge_dir = bridge_dir
        self.mcp_server = os.path.join(bridge_dir, "wb_mcp_server.py")
        self.driver = os.path.join(bridge_dir, "wb_cdp_drive.mjs")
        self.helper_script = helper_script or resolve_driver("workbuddy_cdp.mjs", "wb_nizi_cdp.mjs")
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
        self._midstream_hold: dict[str, tuple[str, float]] = {}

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
            brief_dir = os.path.join(os.environ.get("WOEK_WB_DATA") or DEFAULT_DATA_DIR, "dispatch-briefs")
            os.makedirs(brief_dir, exist_ok=True)
            tid = re.sub(r"[^A-Za-z0-9_-]", "_", str(task.get("id") or "task"))
            att = int(task.get("attempt_no") or 1)
            offloaded_path = os.path.join(brief_dir, f"{tid}-r{att}.md")
            with open(offloaded_path, "w", encoding="utf-8") as bf:
                bf.write(text + "\n")
            title_short = str(task.get("title") or "").strip()[:60]
            text_one_line = f"Agent-1，任务 {task.get('id', '')}（第 {att} 轮：{title_short}）的完整说明已保存到 {offloaded_path} ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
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
        # 只要正文已确证出现在对话框外（outside=True），说明消息已真发且Agent-1正在执行，继续转 running 轮询回执。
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
        """发送纯结项播报/通知到Agent-1目标对话框（不带派活模板，自动切目标会话）。"""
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
            wait_reason = _incomplete_reply_reason(raw)
            if wait_reason:
                now_m = time.monotonic()
                prev_txt, since_m = self._midstream_hold.get(dispatch_id, ("", now_m))
                if prev_txt != raw:
                    self._midstream_hold[dispatch_id] = (raw, now_m)
                    return {"state": "running", "detail": wait_reason, "raw_reply": raw}
                if (now_m - since_m) < _MIDSTREAM_GRACE_S:
                    return {"state": "running", "detail": wait_reason, "raw_reply": raw}
            self._midstream_hold.pop(dispatch_id, None)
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
        return {
            "state": "running",
            "detail": r.get("detail"),
            "raw_reply": r.get("raw_reply") or "",
            "generating": bool(r.get("generating") or r.get("busy")),
        }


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
        poll_timeout_s: float = 4.0,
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
        self.driver = driver or resolve_driver("generic_cdp.mjs", "wb_generic_cdp.mjs")
        self._node = node
        self.timeout_s = timeout_s
        self.poll_timeout_s = poll_timeout_s
        self.send_timeout_s = send_timeout_s
        self.offload_threshold = int(offload_threshold)
        self.text_style = text_style
        self._midstream_hold: dict[str, tuple[str, float]] = {}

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
        quirks = (r.get("profile") or {}).get("quirks") or {}
        send_optional = bool(quirks.get("send_via_enter"))
        ok = bool(matched.get("editor")) and (send_optional or bool(matched.get("sendBtn")))
        detail = "ok (target=%s, editor=%s, send=%s, busy=%s)" % (
            str(r.get("sessionTitle") or r.get("profile", {}).get("target") or "?")[:60],
            matched.get("editor"), matched.get("sendBtn") if not send_optional else "enter", r.get("busy"))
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
                os.environ.get("WOEK_WB_DATA") or DEFAULT_DATA_DIR, "dispatch-briefs")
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
            wait_reason = _incomplete_reply_reason(raw)
            if wait_reason:
                now_m = time.monotonic()
                prev_txt, since_m = self._midstream_hold.get(dispatch_id, ("", now_m))
                if prev_txt != raw:
                    self._midstream_hold[dispatch_id] = (raw, now_m)
                    return {"state": "running", "detail": wait_reason, "raw_reply": raw}
                if (now_m - since_m) < _MIDSTREAM_GRACE_S:
                    return {"state": "running", "detail": wait_reason, "raw_reply": raw}
            self._midstream_hold.pop(dispatch_id, None)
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
        return {
            "state": "running",
            "detail": r.get("detail"),
            "raw_reply": r.get("raw_reply") or "",
            "generating": bool(r.get("generating") or r.get("busy")),
        }

WorkBuddyCdpAdapter = NiziAdapter
