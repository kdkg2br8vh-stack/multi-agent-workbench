# -*- coding: utf-8 -*-
"""wb_coordinators.py —— 多agent协作工作台 · 外部最高指挥官适配器（阶段 D）

协议 `woek-coordinator/1`（设计稿 v2 §4.1）：
    POST {base}/plan
      body: {protocol, goal, thread_id?, clarifications?, previous_questions?, board: {tasks, agents}, constraints}
      resp: {summary, tasks: [{temp_id, title, brief, acceptance, assignee, deps, priority, locks?}], questions?: [...], thread_id?}
    GET  {base}/health（可选） -> {ok, name?, model?}

已实现 kind：
  - http-json           任意自建 HTTP 规划服务（config: url, headers, timeout_s）
  - openai-compatible   OpenAI 兼容 /chat/completions（config: base_url, api_key_env, model, timeout_s）
  - antigravity-sdk     google-antigravity Python SDK 只读模式（config: model, thinking_level, api_key_env）
  - antigravity-cdp     Antigravity 桌面端 CDP（阶段 E，config: cdp, timeout_s, node）
                        chat=普通对话直传回复；plan=包 woek-coordinator/1 提示词，
                        解析成功进确认闸，解析失败按普通回复展示、不入队。
                        9224 未开时 health 如实报红并提示用 9224 启动；绝不强杀/重启客户端。
  其余（ag-ui / mcp / antigravity-cli）保留槽位，health 如实报红。
  manual 由 wb_core 内联处理，不在这里。

纪律：协调者只出草案，没有任何派发接口；确认闸硬编码在 wb_core.confirm_plan。
"""
from __future__ import annotations

from workbench.config import resolve_driver, resolve_node_exe

import asyncio
import inspect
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
import uuid

PROTOCOL = "woek-coordinator/1"

DEFAULT_CONSTRAINTS = {
    "no_dispatch": True,
    "note": "协调者只出草案，不得派发；确认闸在编排服务，须操作员确认后才建卡入队。",
    "assignees": ["agent-1", "agent-2", "agent-3", ""],
    "max_tasks": 50,
}

PLAN_SYSTEM_PROMPT = """你是「多 agent 协作工作台」的最高指挥官（规划层，只读、无派发权限）。
你只输出一份 JSON 草案，不执行任何任务、不调用任何工具。

只输出一个 JSON 对象（建议用 ```json 代码块包裹，不要输出解释文字），字段：
- summary: 字符串，简要说明拆解思路
- tasks: 数组，每个元素 {temp_id: "t1", title, brief, acceptance: [字符串...], assignee, deps: [temp_id...], priority: 整数, locks?: [路径字符串...], contracts?: {preset_id?: 字符串, requires?: [断言...], ensures?: [断言...]}}
  - assignee 只能是 "agent-1"(Agent-1·WorkBuddy) / "agent-2"(Agent-2·QwenWork) / "agent-3"(Agent-3·DSH) / ""(待分配)
  - deps 只能引用同一草案内的 temp_id；不得成环
  - locks 可选，声明本任务占用的文件路径/目录；空数组表示不占用。路径统一小写、正斜杠、去尾部斜杠；两条路径完全相等或互为父子目录（如 d:/a 与 d:/a/b.py）即视为互斥，后派发的任务会等待持有者结束
  - contracts 可选：任务级契约。preset_id 可引用策略库模板（如 backend_py_safe / frontend_html_safe / readonly_probe）；requires 为派发前门禁断言（任一失败则拦截派发），ensures 为交卷后硬核验断言（任一失败则自动打回）；断言仅限 file_exists / file_sha256_fixed / http_assert / py_compile / html_inline_js_check / receipt_regex 六类
  - 每个任务至少 1 条 acceptance；任务数 1~50
- questions: 字符串数组（仅当需要操作员澄清时给出，此时 tasks 可为空数组）
- thread_id: 可选字符串（续接同一会话时原样返回）

如果目标信息不足，优先返回 questions 让操作员澄清，而不是瞎猜。"""

_PLAN_ASSIGNEE_LINE = '  - assignee 只能是 "agent-1"(Agent-1·WorkBuddy) / "agent-2"(Agent-2·QwenWork) / "agent-3"(Agent-3·DSH) / ""(待分配)'


def build_plan_system_prompt(req: dict | None = None) -> str:
    """T-20261222-007：按 req.constraints.assignees / board.agents 动态列出当前可用执行者。"""
    req = req or {}
    constraints = req.get("constraints") if isinstance(req.get("constraints"), dict) else {}
    board = req.get("board") if isinstance(req.get("board"), dict) else {}
    board_agents = board.get("agents") if isinstance(board.get("agents"), dict) else {}
    assignees = constraints.get("assignees")
    if not isinstance(assignees, list) or not assignees:
        assignees = list(board_agents.keys()) + [""]
    parts = []
    seen = set()
    for a in assignees:
        a = str(a)
        if a in seen:
            continue
        seen.add(a)
        if a == "":
            parts.append('""(待分配)')
        elif a.startswith("@"):
            parts.append('"%s"(能力池，按在线/空闲/无锁冲突/低RTT自动选执行者)' % a)
        else:
            ent = board_agents.get(a) if isinstance(board_agents.get(a), dict) else {}
            nm = str(ent.get("name") or "")
            caps = ent.get("capabilities") if isinstance(ent.get("capabilities"), list) else []
            suffix = ""
            if nm:
                suffix += "(" + nm + ")"
            if caps:
                suffix += "[#" + " #".join(str(c) for c in caps) + "]"
            parts.append('"%s"%s' % (a, suffix))
    if not parts:
        parts = ['"agent-1"(Agent-1·WorkBuddy)', '"agent-2"(Agent-2·QwenWork)', '"agent-3"(Agent-3·DSH)', '""(待分配)']
    line = "  - assignee 只能是 " + " / ".join(parts)
    return PLAN_SYSTEM_PROMPT.replace(_PLAN_ASSIGNEE_LINE, line)


class CoordinatorError(Exception):
    def __init__(self, message: str, detail: str | None = None):
        super().__init__(message)
        self.message = str(message)
        self.detail = detail


def _try_loads_dict(raw: str):
    try:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    # 兼容桌面端 Markdown 渲染把 JSON 字符串里的 \\ 反转义成单个 \（如 Windows 路径 D:\woek\...）
    try:
        repaired = re.sub(r'\\(?!["\\/bfnrtu])', r'\\\\', raw)
        obj = json.loads(repaired)
        if isinstance(obj, dict):
            return obj
    except Exception:
        pass
    return None


def extract_json_object(text):
    """从模型输出里提取 JSON 对象（容忍 ```json 围栏、前后说明文字与 Markdown 反转义的 Windows 路径反斜杠）。"""
    if isinstance(text, dict):
        return text
    if not isinstance(text, str):
        raise ValueError("not text")
    s = text.strip()
    for m in re.finditer(r"```(?:json)?\s*(.*?)```", s, re.S):
        cand = m.group(1).strip()
        if cand:
            obj = _try_loads_dict(cand)
            if obj is not None:
                return obj
    obj = _try_loads_dict(s)
    if obj is not None:
        return obj
    i, j = s.find("{"), s.rfind("}")
    if i >= 0 and j > i:
        obj = _try_loads_dict(s[i:j + 1])
        if obj is not None:
            return obj
    # 平衡括号扫描
    depth = 0
    start = -1
    in_str = False
    esc = False
    for idx, ch in enumerate(s):
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
            continue
        if ch == '"':
            in_str = True
        elif ch == "{":
            if depth == 0:
                start = idx
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0 and start >= 0:
                try:
                    obj = json.loads(s[start:idx + 1])
                    if isinstance(obj, dict):
                        return obj
                except Exception:
                    start = -1
                depth = 0
    raise ValueError("no JSON object found in coordinator output")


def _http_request(method: str, url: str, payload=None, headers: dict | None = None, timeout: float = 10.0):
    data = None
    hdrs = {"Accept": "application/json"}
    if headers:
        hdrs.update({str(k): str(v) for k, v in headers.items()})
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", errors="replace")
            status = r.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        status = e.code
    try:
        obj = json.loads(raw) if raw.strip() else None
    except Exception:
        obj = raw
    return status, obj


def _norm_text_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [value] if value.strip() else []
    if isinstance(value, list):
        return [str(x) for x in value if str(x).strip()]
    return [str(value)]


def build_llm_user_prompt(req: dict) -> str:
    """把 woek-coordinator/1 请求压成给 LLM 的 user 文本。"""
    parts = []
    parts.append("目标：%s" % (req.get("goal") or ""))
    board = req.get("board") or {}
    proj = board.get("project") if isinstance(board.get("project"), dict) else None
    if proj:
        parts.append("当前项目：%s (%s) · 根目录：%s" % (
            proj.get("name") or proj.get("id") or "",
            proj.get("id") or "",
            proj.get("root_dir") or "",
        ))
    pm = board.get("project_memory") if isinstance(board.get("project_memory"), dict) else None
    if pm:
        mem_lines = [
            "【当前项目共享记忆库（.wb-memory · 规划时必须遵守置顶红线；可将相关词条路径写入下游任务 brief）】",
            "记忆目录：%s（共 %d 条词条）" % (pm.get("memory_dir") or "", int(pm.get("page_count") or 0)),
        ]
        pinned = pm.get("pinned_pages") if isinstance(pm.get("pinned_pages"), list) else []
        for pp in pinned:
            if not isinstance(pp, dict):
                continue
            body = str(pp.get("content") or "").strip()
            if body:
                mem_lines.append("【置顶红线：%s (%s)】\n%s" % (pp.get("title") or pp.get("slug") or "", pp.get("slug") or "", body))
        idx_text = str(pm.get("index_text") or "").strip()
        if idx_text:
            mem_lines.append("词条目录（全文位于 <记忆目录>/pages/<slug>.md）：\n" + idx_text)
        parts.append("\n".join(mem_lines))
    tasks = board.get("tasks") or []
    if tasks:
        lines = []
        for t in tasks[:50]:
            lines.append("- %s [%s] %s（执行者：%s）" % (
                t.get("id"), t.get("status"), t.get("title"), t.get("assignee") or "待分配"))
        parts.append("当前任务板快照（%d 条）：\n%s" % (len(tasks), "\n".join(lines)))
    else:
        parts.append("当前任务板为空。")
    prev_q = _norm_text_list(req.get("previous_questions"))
    if prev_q:
        parts.append("此前向操作员提出的澄清问题：\n" + "\n".join("- " + q for q in prev_q))
    clar = _norm_text_list(req.get("clarifications"))
    if clar:
        parts.append("操作员回答澄清：\n" + "\n".join("- " + c for c in clar))
    parts.append("请按系统要求只输出一个 JSON 对象（summary / tasks / questions / thread_id）。")
    return "\n\n".join(parts)


class CoordinatorAdapter:
    kind = ""

    def __init__(self, row: dict):
        self.id = str(row.get("id") or "")
        self.name = str(row.get("name") or self.id)
        cfg = row.get("config") or {}
        if isinstance(cfg, str):
            try:
                cfg = json.loads(cfg)
            except Exception:
                cfg = {}
        self.config = cfg if isinstance(cfg, dict) else {}

    def health(self) -> dict:
        raise NotImplementedError

    def plan(self, req: dict) -> dict:
        raise NotImplementedError

    def chat(self, req: dict) -> dict:
        """普通对话（POST /api/chat / AG-UI /agent）；未实现的协调者抛 CoordinatorError。"""
        raise CoordinatorError("chat not supported by coordinator kind %r" % self.kind)


class ManualCoordinator(CoordinatorAdapter):
    kind = "manual"

    def health(self) -> dict:
        return {"ok": True, "latency_ms": 0, "detail": "manual mode", "implemented": True}

    def plan(self, req: dict) -> dict:
        raise CoordinatorError("manual coordinator is handled inline by wb_core")


class HttpJsonCoordinator(CoordinatorAdapter):
    """任意自建 HTTP 规划服务：POST {base}/plan，GET {base}/health（可选）。"""

    kind = "http-json"

    def __init__(self, row: dict):
        super().__init__(row)
        self.url = str(self.config.get("url") or "").strip()
        self.headers = self.config.get("headers") or {}
        try:
            self.timeout_s = float(self.config.get("timeout_s") or 60)
        except Exception:
            self.timeout_s = 60.0

    def _base(self) -> str:
        u = self.url
        if u.endswith("/plan"):
            return u[:-5].rstrip("/")
        return u.rstrip("/")

    def _plan_url(self) -> str:
        return self.url if self.url.endswith("/plan") else (self.url.rstrip("/") + "/plan")

    def health(self) -> dict:
        t0 = time.time()
        if not self.url:
            return {"ok": False, "latency_ms": 0, "detail": "config.url 未配置", "implemented": True}
        try:
            status, data = _http_request("GET", self._base() + "/health", headers=self.headers,
                                         timeout=min(3.0, self.timeout_s))
        except Exception as e:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "health unreachable: %s" % e, "implemented": True}
        ms = int((time.time() - t0) * 1000)
        if status == 200 and isinstance(data, dict):
            ok = bool(data.get("ok", True))
            detail = data.get("detail") or data.get("name") or ("ok" if ok else "health ok=false")
            return {"ok": ok, "latency_ms": ms, "detail": str(detail), "name": data.get("name"),
                    "model": data.get("model"), "implemented": True}
        if status in (404, 405):
            return {"ok": True, "latency_ms": ms,
                    "detail": "health endpoint not provided (HTTP %d); plan endpoint assumed available" % status,
                    "implemented": True}
        return {"ok": False, "latency_ms": ms, "detail": "health HTTP %s" % status, "implemented": True}

    def plan(self, req: dict) -> dict:
        if not self.url:
            raise CoordinatorError("config.url 未配置")
        payload = dict(req)
        payload["protocol"] = PROTOCOL
        headers = {"Content-Type": "application/json; charset=utf-8"}
        headers.update({str(k): str(v) for k, v in self.headers.items()})
        try:
            status, data = _http_request("POST", self._plan_url(), payload, headers, self.timeout_s)
        except Exception as e:
            raise CoordinatorError("http-json request failed: %s" % e)
        if status < 200 or status >= 300:
            raise CoordinatorError("http-json HTTP %s" % status,
                                   data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)[:300])
        if not isinstance(data, dict):
            raise CoordinatorError("http-json response is not a JSON object",
                                   str(data)[:300])
        return data

    def chat(self, req: dict) -> dict:
        """可选 POST {base}/chat：返回 {reply, thread_id?}。"""
        if not self.url:
            raise CoordinatorError("config.url 未配置")
        payload = dict(req)
        payload["protocol"] = PROTOCOL
        headers = {"Content-Type": "application/json; charset=utf-8"}
        headers.update({str(k): str(v) for k, v in self.headers.items()})
        try:
            status, data = _http_request("POST", self._base() + "/chat", payload, headers, self.timeout_s)
        except Exception as e:
            raise CoordinatorError("http-json chat failed: %s" % e)
        if status == 404:
            raise CoordinatorError("http-json chat endpoint not provided (/chat 404)")
        if status < 200 or status >= 300:
            raise CoordinatorError("http-json chat HTTP %s" % status,
                                   data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)[:300])
        if not isinstance(data, dict):
            raise CoordinatorError("http-json chat response is not a JSON object")
        reply = data.get("reply")
        if reply is None:
            reply = data.get("text") if data.get("text") is not None else data.get("content", "")
        return {"reply": str(reply or ""), "thread_id": data.get("thread_id") or req.get("thread_id")}


class OpenAICompatibleCoordinator(CoordinatorAdapter):
    """OpenAI 兼容 /chat/completions（Ollama / vLLM / 云端兼容 API）。"""

    kind = "openai-compatible"

    def __init__(self, row: dict):
        super().__init__(row)
        self.base_url = str(self.config.get("base_url") or "").strip()
        self.api_key_env = str(self.config.get("api_key_env") or "").strip()
        self.model = str(self.config.get("model") or "").strip()
        try:
            self.timeout_s = float(self.config.get("timeout_s") or 120)
        except Exception:
            self.timeout_s = 120.0
        self._threads: dict = {}

    def _base(self) -> str:
        b = self.base_url.rstrip("/")
        if b.endswith("/chat/completions"):
            b = b[:-len("/chat/completions")]
        return b

    def _api_key(self) -> str:
        if self.api_key_env:
            return os.environ.get(self.api_key_env, "")
        return os.environ.get("OPENAI_API_KEY", "")

    def _headers(self) -> dict:
        h = {"Content-Type": "application/json; charset=utf-8"}
        key = self._api_key()
        if key:
            h["Authorization"] = "Bearer " + key
        return h

    def health(self) -> dict:
        t0 = time.time()
        if not self.base_url:
            return {"ok": False, "latency_ms": 0, "detail": "config.base_url 未配置", "implemented": True}
        try:
            status, data = _http_request("GET", self._base() + "/models", headers=self._headers(),
                                         timeout=min(3.0, self.timeout_s))
        except Exception as e:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "unreachable: %s" % e, "implemented": True}
        ms = int((time.time() - t0) * 1000)
        if status == 200:
            models = []
            if isinstance(data, dict):
                models = [str(m.get("id")) for m in (data.get("data") or []) if isinstance(m, dict) and m.get("id")]
            detail = "ok" + (" · models=%d" % len(models) if models else "")
            if self.model:
                detail += " · model=%s" % self.model
            return {"ok": True, "latency_ms": ms, "detail": detail, "models": models[:20],
                    "model": self.model or (models[0] if models else None), "implemented": True}
        return {"ok": False, "latency_ms": ms, "detail": "models HTTP %s" % status, "implemented": True}

    def plan(self, req: dict) -> dict:
        if not self.base_url:
            raise CoordinatorError("config.base_url 未配置")
        tid = str(req.get("thread_id") or "").strip()
        sys_prompt = build_plan_system_prompt(req)
        if tid and tid in self._threads:
            messages = [dict(m) for m in self._threads[tid]]
            if messages and messages[0].get("role") == "system":
                messages[0] = {"role": "system", "content": sys_prompt}
            else:
                messages.insert(0, {"role": "system", "content": sys_prompt})
        else:
            messages = [{"role": "system", "content": sys_prompt}]
            if not tid:
                tid = "oc-" + uuid.uuid4().hex[:12]
        user_text = build_llm_user_prompt(req)
        messages.append({"role": "user", "content": user_text})
        payload = {
            "model": self.model or "default",
            "messages": messages,
            "temperature": 0.2,
            "stream": False,
        }
        try:
            status, data = _http_request("POST", self._base() + "/chat/completions", payload,
                                         self._headers(), self.timeout_s)
        except Exception as e:
            raise CoordinatorError("openai-compatible request failed: %s" % e)
        if status < 200 or status >= 300:
            raise CoordinatorError("openai-compatible HTTP %s" % status,
                                   data if isinstance(data, str) else json.dumps(data, ensure_ascii=False)[:300])
        if not isinstance(data, dict):
            raise CoordinatorError("openai-compatible response is not a JSON object")
        choices = data.get("choices") or []
        if not choices or not isinstance(choices[0], dict):
            raise CoordinatorError("openai-compatible response has no choices")
        msg = choices[0].get("message") or {}
        content = msg.get("content")
        if isinstance(content, list):
            content = "".join(str(p.get("text") or "") for p in content if isinstance(p, dict))
        if not isinstance(content, str) or not content.strip():
            raise CoordinatorError("openai-compatible response content is empty")
        try:
            result = extract_json_object(content)
        except Exception as e:
            raise CoordinatorError("openai-compatible response is not valid JSON: %s" % e, content[:300])
        final_tid = str(result.get("thread_id") or tid)
        result["thread_id"] = final_tid
        # 保存会话（上限 20 条 thread）
        try:
            messages.append({"role": "assistant", "content": content})
            self._threads[final_tid] = messages[-12:]
            while len(self._threads) > 20:
                self._threads.pop(next(iter(self._threads)))
        except Exception:
            pass
        return result


class AntigravitySdkCoordinator(CoordinatorAdapter):
    """Google Antigravity Python SDK（google-antigravity）只读模式。

    - 包未安装：health 如实报红并提示 `pip install google-antigravity`，不抛异常；
    - 只读：LocalAgentConfig 默认安全策略拒绝 run_command（只读模式），协调者只出草案。
    """

    kind = "antigravity-sdk"

    def __init__(self, row: dict):
        super().__init__(row)
        self.model = str(self.config.get("model") or "").strip()
        self.thinking_level = str(self.config.get("thinking_level") or "").strip()
        self.api_key_env = str(self.config.get("api_key_env") or "").strip()
        try:
            self.timeout_s = float(self.config.get("timeout_s") or 180)
        except Exception:
            self.timeout_s = 180.0

    def _import_sdk(self):
        from google.antigravity import Agent, LocalAgentConfig  # noqa: F401
        return Agent, LocalAgentConfig

    def health(self) -> dict:
        t0 = time.time()
        try:
            self._import_sdk()
        except Exception as e:
            return {
                "ok": False, "latency_ms": int((time.time() - t0) * 1000),
                "detail": "google-antigravity SDK 未安装（请 pip install google-antigravity）",
                "implemented": True, "installed": False,
                "hint": "pip install google-antigravity", "error": str(e)[:200],
            }
        ms = int((time.time() - t0) * 1000)
        detail = "google-antigravity SDK 已安装（只读模式：默认策略禁止 run_command）"
        if self.model:
            detail += " · model=%s" % self.model
        return {"ok": True, "latency_ms": ms, "detail": detail, "implemented": True,
                "installed": True, "model": self.model or None}

    def _api_key(self) -> str:
        if self.api_key_env:
            return os.environ.get(self.api_key_env, "")
        return os.environ.get("GEMINI_API_KEY", "")

    def plan(self, req: dict) -> dict:
        try:
            Agent, LocalAgentConfig = self._import_sdk()
        except Exception as e:
            raise CoordinatorError("google-antigravity 未安装：请 pip install google-antigravity", str(e))
        prompt = build_plan_system_prompt(req) + "\n\n" + build_llm_user_prompt(req)

        def _run():
            async def _inner():
                kwargs = {"system_instructions": build_plan_system_prompt(req)}
                if self.model:
                    kwargs["model"] = self.model
                if self.thinking_level:
                    kwargs["thinking_level"] = self.thinking_level
                key = self._api_key()
                if key:
                    kwargs["api_key"] = key
                # 只传 LocalAgentConfig 真正接受的参数（不同版本字段可能不同）
                try:
                    sig = inspect.signature(LocalAgentConfig)
                    params = sig.parameters
                    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
                    if not has_varkw:
                        kwargs = {k: v for k, v in kwargs.items() if k in params}
                except Exception:
                    pass
                config = LocalAgentConfig(**kwargs)
                async with Agent(config) as agent:
                    response = await agent.chat(prompt)
                    return await response.text()
            return asyncio.run(_inner())

        import threading
        box = {}

        def target():
            try:
                box["text"] = _run()
            except Exception as e:  # noqa: BLE001
                box["error"] = e

        th = threading.Thread(target=target, daemon=True)
        th.start()
        th.join(self.timeout_s)
        if th.is_alive():
            raise CoordinatorError("antigravity-sdk timeout after %ss" % self.timeout_s)
        if "error" in box:
            raise CoordinatorError("antigravity-sdk failed: %s" % box["error"])
        text = box.get("text") or ""
        try:
            result = extract_json_object(text)
        except Exception as e:
            raise CoordinatorError("antigravity-sdk response is not valid JSON: %s" % e, str(text)[:300])
        result.setdefault("thread_id", req.get("thread_id") or ("ag-" + uuid.uuid4().hex[:12]))
        return result


def _chat_text(req: dict) -> str:
    """从 /api/chat 或 AG-UI RunAgentInput 里取最后一条用户文本。"""
    if not isinstance(req, dict):
        return ""
    for key in ("message", "text", "prompt", "content", "user_message", "goal"):
        v = req.get(key)
        if isinstance(v, str) and v.strip():
            return v.strip()
    msgs = req.get("messages") or []
    if isinstance(msgs, list):
        for m in reversed(msgs):
            if not isinstance(m, dict) or m.get("role") != "user":
                continue
            c = m.get("content")
            if isinstance(c, str) and c.strip():
                return c.strip()
            if isinstance(c, list):
                parts = [str(p.get("text") or "") for p in c
                         if isinstance(p, dict) and p.get("type") in ("text", "input_text")]
                if "".join(parts).strip():
                    return "".join(parts).strip()
            if c:
                return str(c)
    return ""


class AntigravityCdpCoordinator(CoordinatorAdapter):
    """Antigravity 桌面端 CDP 协调者（阶段 E）。

    - 默认 CDP http://127.0.0.1:9224（config.cdp 可覆盖），由 agy_cdp_drive.mjs 驱动；
    - health() 探活失败如实报红并给出手动启动提示；绝不强杀或自动重启正在运行的客户端；
    - chat() 普通对话：busy 一律拒发（不点停止/不打断），逐字 trusted 键入，游标后轮询新回复；
    - plan() 包 woek-coordinator/1 提示词，解析成功进确认闸；解析失败按普通回复展示、不入队。
    """

    kind = "antigravity-cdp"
    DEFAULT_CDP = "http://127.0.0.1:9224"

    def __init__(self, row: dict):
        super().__init__(row)
        self.cdp = str(self.config.get("cdp") or self.DEFAULT_CDP).strip().rstrip("/")
        self.node = str(self.config.get("node") or "").strip()
        self.target_match = str(self.config.get("target_match") or "").strip()
        try:
            self.timeout_s = float(self.config.get("timeout_s") or 360)
        except Exception:
            self.timeout_s = 360.0
        try:
            self.type_ms = int(self.config.get("type_ms") or 12)
        except Exception:
            self.type_ms = 12
        self.script = resolve_driver("agy_cdp_drive.mjs", "agy_cdp_drive.mjs")
        self._lock = threading.Lock()

    def _node_bin(self) -> str:
        if self.node and os.path.isfile(self.node):
            return self.node
        n = shutil.which("node")
        if n:
            return n
        for p in (
            os.path.expandvars(r"%USERPROFILE%\.workbuddy-ai\binaries\node\versions\22.23.4-6\node.exe"),
            r"C:\Program Files\nodejs\node.exe",
        ):
            if os.path.isfile(p):
                return p
        raise CoordinatorError("node 未找到（请安装 Node.js 或在 config.node 指定 node.exe）")

    def _start_hint(self) -> str:
        return ("请操作员手动关闭 Antigravity，再运行 能力区\\多agent工作台\\启动Antigravity-带调试口9224.cmd "
                "以 --remote-debugging-port=9224 重启；本服务不会强杀或自动重启客户端。")

    def _run(self, cmd_args, timeout: float | None = None):
        node = self._node_bin()
        if not os.path.isfile(self.script):
            raise CoordinatorError("agy_cdp_drive.mjs 缺失: %s" % self.script)
        argv = [node, self.script] + list(cmd_args) + ["--cdp", self.cdp, "--json"]
        env = dict(os.environ)
        env["AGY_TYPE_MS"] = str(self.type_ms)
        if self.target_match:
            env["AGY_TARGET_MATCH"] = self.target_match
        env["PYTHONIOENCODING"] = "utf-8"
        limit = float(timeout or self.timeout_s)
        try:
            p = subprocess.run(argv, capture_output=True, timeout=limit, env=env,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except subprocess.TimeoutExpired:
            raise CoordinatorError("antigravity-cdp timeout after %.0fs" % limit)
        except Exception as e:
            raise CoordinatorError("antigravity-cdp spawn failed: %s" % e)
        out = (p.stdout or b"").decode("utf-8", errors="replace")
        err = (p.stderr or b"").decode("utf-8", errors="replace")
        lines = [ln.strip() for ln in out.splitlines() if ln.strip()]
        if not lines:
            raise CoordinatorError("antigravity-cdp 无输出", (err or out)[:300])
        try:
            data = json.loads(lines[-1])
        except Exception:
            raise CoordinatorError("antigravity-cdp 输出非 JSON", lines[-1][:300])
        if not isinstance(data, dict):
            raise CoordinatorError("antigravity-cdp 输出不是对象", lines[-1][:300])
        return data, int(p.returncode)

    def health(self) -> dict:
        t0 = time.time()
        base = {"implemented": True, "cdp": self.cdp}
        try:
            data, _rc = self._run(["probe"], timeout=min(10.0, self.timeout_s))
        except CoordinatorError as e:
            return {**base, "ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "antigravity-cdp 不可用：%s" % e.message,
                    "hint": self._start_hint(), "error": str(e.detail or "")[:200]}
        except Exception as e:  # noqa: BLE001
            return {**base, "ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "antigravity-cdp health error: %s" % e, "hint": self._start_hint()}
        ms = int((time.time() - t0) * 1000)
        if not data.get("ok"):
            reason = data.get("detail") or data.get("reason") or "unknown"
            return {**base, "ok": False, "latency_ms": ms,
                    "detail": "antigravity-cdp CDP 未就绪：%s" % reason,
                    "hint": self._start_hint(), "error": str(reason)[:200]}
        st = data.get("state") or {}
        counts = st.get("counts") or {}
        detail = ("Antigravity CDP 就绪 · user=%s agent=%s · busy=%s" %
                  (counts.get("user"), counts.get("agent"), bool(st.get("busy"))))
        if st.get("conversation"):
            detail += " · %s" % str(st["conversation"])[:60]
        return {**base, "ok": True, "latency_ms": ms, "detail": detail,
                "busy": bool(st.get("busy")), "counts": counts,
                "cursor": st.get("cursor"), "target": data.get("target")}

    def chat(self, req: dict) -> dict:
        text = _chat_text(req)
        if not text:
            raise CoordinatorError("message is required")
        with self._lock:
            probe, _ = self._run(["probe"], timeout=min(10.0, self.timeout_s))
            if not probe.get("ok"):
                raise CoordinatorError("antigravity-cdp CDP 未就绪：%s" %
                                       (probe.get("detail") or probe.get("reason") or "unknown"),
                                       self._start_hint())
            st0 = probe.get("state") or {}
            if st0.get("busy"):
                raise CoordinatorError("Antigravity 正在生成中，已拒发（不点停止、不打断）；等空闲后再发", "busy")
            cursor = str(st0.get("cursor") or "")
            if not cursor:
                raise CoordinatorError("antigravity-cdp cursor 为空，无法定位本轮回复")
            fd, path = tempfile.mkstemp(prefix="agy-in-", suffix=".txt")
            try:
                with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
                    f.write(text)
                sent, _ = self._run(["send", path], timeout=min(max(45.0, self.timeout_s), 180.0))
                if not sent.get("ok"):
                    if sent.get("status") == "busy":
                        raise CoordinatorError("Antigravity 正在生成中，已拒发（不点停止、不打断）", "busy")
                    raise CoordinatorError("antigravity-cdp 发送失败：%s" %
                                           (sent.get("reason") or sent.get("detail") or "unknown"),
                                           json.dumps(sent, ensure_ascii=False)[:300])
                poll, _ = self._run(["poll", "--cursor", cursor, "--wait", str(int(self.timeout_s * 1000))],
                                    timeout=self.timeout_s + 30.0)
                if poll.get("status") != "done":
                    raise CoordinatorError("antigravity-cdp 等待回复超时：%s" %
                                           (poll.get("detail") or poll.get("status") or "unknown"),
                                           json.dumps(poll, ensure_ascii=False)[:300])
                reply = str(poll.get("reply") or "")
            finally:
                try:
                    os.unlink(path)
                except Exception:
                    pass
        return {
            "reply": reply,
            "thread_id": str(req.get("thread_id") or ("agy-" + uuid.uuid4().hex[:12])),
            "meta": {
                "cdp": self.cdp, "cursor_before": cursor, "cursor_after": poll.get("cursor_after"),
                "counts_before": sent.get("counts_before"), "counts_after": poll.get("counts"),
                "via": sent.get("via"), "chars": len(reply),
            },
        }

    def plan(self, req: dict) -> dict:
        prompt = (build_plan_system_prompt(req) + "\n\n" + build_llm_user_prompt(req) +
                  "\n\n再次强调：只输出一个符合上述字段的 JSON 对象，不要输出任何解释文字。")
        res = self.chat({"message": prompt, "thread_id": req.get("thread_id")})
        reply = res["reply"]
        try:
            obj = extract_json_object(reply)
        except Exception:
            obj = None
        ok_tasks = isinstance(obj, dict) and isinstance(obj.get("tasks"), list) and bool(obj["tasks"])
        ok_questions = isinstance(obj, dict) and isinstance(obj.get("questions"), list) and bool(obj["questions"])
        if ok_tasks or ok_questions:
            obj["thread_id"] = res["thread_id"]
            return obj
        # 解析失败：按普通回复展示，不入队（wb_core 返回 state=plain_reply，不建 plan 行）
        return {"plain_reply": reply,
                "summary": "普通回复（未解析为草案，不入队）：%s" % reply[:200],
                "tasks": [], "questions": [], "thread_id": res["thread_id"]}


class UnimplementedCoordinator(CoordinatorAdapter):
    def __init__(self, row: dict):
        super().__init__(row)
        self.kind = str(row.get("kind") or "unimplemented")

    def health(self) -> dict:
        return {"ok": False, "latency_ms": 0,
                "detail": "coordinator kind %r not implemented in phase D (slot reserved)" % self.kind,
                "implemented": False}

    def plan(self, req: dict) -> dict:
        raise CoordinatorError("coordinator kind %r not implemented" % self.kind)


_KINDS = {
    "manual": ManualCoordinator,
    "http-json": HttpJsonCoordinator,
    "openai-compatible": OpenAICompatibleCoordinator,
    "antigravity-sdk": AntigravitySdkCoordinator,
    "antigravity-cdp": AntigravityCdpCoordinator,
}


def make_coordinator(row: dict) -> CoordinatorAdapter:
    kind = str(row.get("kind") or "").strip()
    cls = _KINDS.get(kind)
    if cls is None:
        return UnimplementedCoordinator(row)
    return cls(row)
