# -*- coding: utf-8 -*-
"""wb_server.py —— 多agent协作工作台 · 编排服务（127.0.0.1:8096，REST + SSE）

启动：
    python wb_server.py [--host 127.0.0.1] [--port 8096] [--data-dir <dir>]

路由（阶段 B）：
    GET    /health
    GET    /api/board                       含 summaries 数组（自动结项总结）
    GET    /api/summaries                   自动结项总结列表
    GET    /api/events                      SSE（Last-Event-ID / ?since=N 可回放）
    GET    /api/tasks/{id}
    POST   /api/tasks
    PATCH  /api/tasks/{id}                  {action: cancel|retry} 或改字段
    POST   /api/tasks/{id}/unblock
    POST   /api/tasks/{id}/manual-receipt
    GET    /api/plans/{id}
    POST   /api/plans/request
    POST   /api/plans/{id}/clarify
    POST   /api/plans/{id}/confirm          ← 确认闸（依赖闭包强校验）
    POST   /api/plans/{id}/reject
    POST   /api/plans/{id}/summarize        按需生成/强制刷新同草案结项总结 {"force": bool} -> {"summary":..., "created": bool}
    POST   /api/review/{task_id}            {decision: accept|reject, notes?}
    GET    /api/settings/review-mode        自动验收设置（mode / max_auto_retries，meta 持久化）
    PUT    /api/settings/review-mode        热更新自动验收设置
    GET    /api/coordinators
    PUT    /api/coordinators/active         {id}
    PUT    /api/coordinators/{id}           热更新档案（阶段 D）
    GET    /api/agents                      动态 Agent 注册表（agents.json）
    POST   /api/agents                      新增自定义 Agent（mode=cdp|mcp|cli）
    PUT    /api/agents/{id}                 编辑 Agent（含内置泳道绑定 cdp/mcp/cli）
    DELETE /api/agents/{id}                 删除自定义 Agent（内置泳道禁删）
    POST   /api/agents/probe                未落盘前预探测（cdp→inspect；mcp→list_tools；cli→probe_cli）
    GET    /api/agents/cli-presets          本机环境自动探测 CLI 预设（纯文件存在性/which，无 shell）
    GET    /api/contracts                   契约策略库列表（contracts.json）
    POST   /api/contracts                   新增自定义契约模板
    PUT    /api/contracts/{id}              编辑契约模板（含内置模板）
    DELETE /api/contracts/{id}              删除自定义契约模板（内置禁删）
    POST   /api/contracts/test              按需试跑契约集（返回逐条断言结果）
    阶段 E：
    POST   /api/chat                        {message|text|prompt|messages, coordinator_id?, thread_id?}
    POST   /agent                           AG-UI RunAgentInput → SSE
                                            RUN_STARTED / TEXT_MESSAGE_START / TEXT_MESSAGE_CONTENT
                                            / TEXT_MESSAGE_END / RUN_FINISHED（失败 RUN_ERROR）
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import queue
import sys
import threading
import time
import traceback
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from workbench.config import DEFAULT_HOST, DEFAULT_PORT, WEB_ASSETS_DIR, WEB_DIR
from workbench.core import Core
from workbench.launchers import LauncherManager
from workbench.models import WorkbenchError
from workbench.adapters import now_iso


# 阶段 C：允许本地 Dojo（3000）与内置入口（8096）跨源访问
ALLOWED_ORIGINS = {
    "http://127.0.0.1:3000",
    "http://localhost:3000",
    "http://127.0.0.1:8096",
    "http://localhost:8096",
    "http://127.0.0.1:3001",
    "http://localhost:3001",
}

WORKBENCH_HTML = str(WEB_DIR / "index.html")
STATIC_MIME = {".css": "text/css; charset=utf-8", ".js": "application/javascript; charset=utf-8", ".svg": "image/svg+xml", ".json": "application/json; charset=utf-8", ".png": "image/png"}
_ASSET_CACHE: dict[str, tuple[tuple[int, int], bytes, bytes]] = {}


class WBHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, handler):
        super().__init__(addr, handler)
        self.core: Core | None = None

    def handle_error(self, request, client_address):
        # 阶段 C：客户端断开（SSE 关闭页面 / 浏览器刷新）属常态，不打印堆栈噪音
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)):
            return
        super().handle_error(request, client_address)


class WBHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "woek-workbench/0.3.0-phaseE"

    def handle(self):
        # 阶段 C：socket 读取阶段被对端重置同样静默
        try:
            super().handle()
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            self.close_connection = True

    def handle_one_request(self):
        try:
            super().handle_one_request()
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            self.close_connection = True

    # ------------------------------------------------------------------ util
    def log_message(self, fmt, *args):  # quieter logging
        try:
            sys.stderr.write("[wb-http] %s %s\n" % (now_iso(), fmt % args))
            sys.stderr.flush()
        except Exception:
            pass

    def _cors(self):
        origin = (self.headers.get("Origin") or "").strip()
        if origin and origin in ALLOWED_ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        elif not origin:
            self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,POST,PATCH,PUT,DELETE,OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Last-Event-ID, X-WB-Actor, Authorization, Accept")
        self.send_header("Access-Control-Max-Age", "600")

    def _send_bytes(self, status: int, ctype: str, buf: bytes, precompressed_gz: bytes | None = None):
        ae = (self.headers.get("Accept-Encoding") or "").lower()
        use_gz = ("gzip" in ae) and (precompressed_gz is not None or len(buf) > 1024)
        if use_gz:
            buf = precompressed_gz if precompressed_gz is not None else gzip.compress(buf, compresslevel=4)
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        if use_gz:
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Vary", "Accept-Encoding")
        self.send_header("Content-Length", str(len(buf)))
        self.send_header("Cache-Control", "no-store")
        self._cors()
        self.end_headers()
        self.wfile.write(buf)

    def _json(self, status: int, obj):
        buf = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, "application/json; charset=utf-8", buf)

    def _read_json(self) -> dict:
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0:
            return {}
        if n > 5 * 1024 * 1024:
            raise WorkbenchError("request body too large", 413)
        raw = self.rfile.read(n)
        try:
            body = json.loads(raw.decode("utf-8", errors="replace"))
        except Exception:
            raise WorkbenchError("invalid json body", 400)
        if body is None:
            return {}
        if not isinstance(body, dict):
            raise WorkbenchError("json body must be an object", 400)
        return body

    def _actor(self, body: dict | None = None) -> str:
        if isinstance(body, dict) and body.get("by"):
            return str(body["by"])
        return self.headers.get("X-WB-Actor") or "user"

    # ------------------------------------------------------------------ verbs
    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        try:
            self._route_get()
        except WorkbenchError as e:
            self._json(e.status, e.to_dict())
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            traceback.print_exc()
            self._json(500, {"error": "internal", "detail": str(e)})

    def do_POST(self):
        try:
            self._route_post()
        except WorkbenchError as e:
            self._json(e.status, e.to_dict())
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            traceback.print_exc()
            self._json(500, {"error": "internal", "detail": str(e)})

    def do_PATCH(self):
        try:
            self._route_patch()
        except WorkbenchError as e:
            self._json(e.status, e.to_dict())
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            traceback.print_exc()
            self._json(500, {"error": "internal", "detail": str(e)})

    def do_PUT(self):
        try:
            self._route_put()
        except WorkbenchError as e:
            self._json(e.status, e.to_dict())
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            traceback.print_exc()
            self._json(500, {"error": "internal", "detail": str(e)})

    def do_DELETE(self):
        try:
            self._route_delete()
        except WorkbenchError as e:
            self._json(e.status, e.to_dict())
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass
        except Exception as e:
            traceback.print_exc()
            self._json(500, {"error": "internal", "detail": str(e)})

    # ------------------------------------------------------------------ routing
    def _segments(self):
        p = urlparse(self.path)
        segs = [unquote(s) for s in p.path.split("/") if s]
        return p, segs

    _html_cache = {"sig": None, "raw": None, "gz": None}

    def _serve_static_asset(self, rel_path: str):
        rel = unquote(rel_path or "").replace("\\", "/").lstrip("/")
        if not rel or ".." in rel.split("/"):
            return self._json(403, {"error": "forbidden asset path"})
        base = os.path.abspath(str(WEB_ASSETS_DIR))
        target = os.path.abspath(os.path.join(base, rel))
        try:
            if os.path.commonpath([base, target]) != base or not os.path.isfile(target):
                return self._json(404, {"error": "asset not found"})
        except ValueError:
            return self._json(403, {"error": "forbidden asset path"})
        try:
            st = os.stat(target)
            key = (st.st_mtime_ns, st.st_size)
            cached = _ASSET_CACHE.get(target)
            if not cached or cached[0] != key:
                with open(target, "rb") as f:
                    raw = f.read()
                gz = gzip.compress(raw, compresslevel=6)
                _ASSET_CACHE[target] = (key, raw, gz)
            else:
                _, raw, gz = cached
        except FileNotFoundError:
            return self._json(404, {"error": "asset not found"})
        ext = os.path.splitext(target)[1].lower()
        ctype = STATIC_MIME.get(ext, "application/octet-stream")
        self._send_bytes(200, ctype, raw, precompressed_gz=gz)

    def _serve_workbench(self):
        try:
            st = os.stat(WORKBENCH_HTML)
            sig = (st.st_mtime_ns, st.st_size)
            c = self._html_cache
            if c["sig"] != sig or c["raw"] is None:
                with open(WORKBENCH_HTML, "rb") as f:
                    raw = f.read()
                c["raw"] = raw
                c["gz"] = gzip.compress(raw, compresslevel=6)
                c["sig"] = sig
            raw, gz = c["raw"], c["gz"]
        except FileNotFoundError:
            raise WorkbenchError("workbench.html not found", 404)
        self._send_bytes(200, "text/html; charset=utf-8", raw, precompressed_gz=gz)

    def _route_get(self):
        p, segs = self._segments()
        q = parse_qs(p.query or "")
        fresh = str((q.get("fresh") or ["0"])[0]).strip().lower() in ("1", "true", "yes")
        core = self.server.core
        if segs == ["favicon.ico"]:
            self.send_response(204)
            self._cors()
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if len(segs) >= 3 and segs[0] == "workbench" and segs[1] == "assets":
            return self._serve_static_asset("/".join(segs[2:]))
        if len(segs) >= 2 and segs[0] == "assets":
            return self._serve_static_asset("/".join(segs[1:]))
        if segs in ([], ["workbench"], ["workbench.html"]) or (p.path.rstrip("/") == "/workbench"):
            return self._serve_workbench()
        if segs == ["health"]:
            return self._json(200, core.health(fresh=fresh))
        if segs == ["api", "board"]:
            proj_q = str((q.get("project_id") or [""])[0]).strip() or None
            return self._json(200, core.board(fresh=fresh, project_id=proj_q))
        if segs == ["api", "projects"]:
            return self._json(200, {"projects": core.list_projects()})
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory":
            return self._json(200, core.get_project_memory_index(segs[2]))
        if len(segs) == 5 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "search":
            qstr = str((q.get("q") or [""])[0])
            lim = int((q.get("limit") or ["8"])[0]) if str((q.get("limit") or ["8"])[0]).isdigit() else 8
            return self._json(200, core.search_project_memory(segs[2], qstr, limit=lim))
        if len(segs) == 5 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "log":
            lim = int((q.get("limit") or ["50"])[0]) if str((q.get("limit") or ["50"])[0]).isdigit() else 50
            return self._json(200, core.get_project_memory_log(segs[2], limit=lim))
        if len(segs) == 5 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "lint":
            return self._json(200, core.lint_project_memory(segs[2]))
        if len(segs) == 6 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "pages":
            return self._json(200, core.get_project_memory_page(segs[2], segs[5]))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "projects":
            return self._json(200, core.get_project(segs[2]))
        if segs == ["api", "summaries"]:
            proj_q = str((q.get("project_id") or [""])[0]).strip() or None
            return self._json(200, {"summaries": core.list_summaries(project_id=proj_q)})
        if segs == ["api", "events"]:
            return self._handle_sse(p)
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "logs":
            lim = int((q.get("limit") or ["150"])[0]) if str((q.get("limit") or ["150"])[0]).isdigit() else 150
            return self._json(200, core.get_task_logs(segs[2], limit=lim))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "tasks":
            return self._json(200, core.get_task(segs[2]))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "plans":
            return self._json(200, core.get_plan(segs[2]))
        if segs == ["api", "coordinators"]:
            return self._json(200, core.get_coordinators())
        if segs == ["api", "agents"]:
            return self._json(200, core.list_agents())
        if segs == ["api", "agents", "cli-presets"]:
            return self._json(200, {"presets": core.get_cli_presets(fresh=fresh)})
        if segs == ["api", "contracts"]:
            return self._json(200, core.list_contracts())
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "contracts":
            return self._json(200, core.get_contract(segs[2]))
        if segs == ["api", "launchers"]:
            return self._json(200, self.server.launchers.list_status(fresh=fresh))
        if segs == ["api", "settings", "review-mode"]:
            return self._json(200, core.get_review_mode())
        if segs == ["api", "settings", "scheduler"]:
            return self._json(200, core.get_scheduler_state())
        if segs == ["api", "settings", "summary-push"]:
            return self._json(200, core.get_summary_push())
        raise WorkbenchError("not found: GET %s" % p.path, 404)

    def _route_post(self):
        p, segs = self._segments()
        core = self.server.core
        body = self._read_json()
        actor = self._actor(body)
        if segs == ["api", "projects"]:
            return self._json(201, core.create_project(body, actor=actor))
        if len(segs) == 5 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "pages":
            return self._json(200, core.upsert_project_memory_page(segs[2], body, actor=actor))
        if len(segs) == 5 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "compile":
            return self._json(200, core.compile_project_memory(segs[2], actor=actor))
        if segs == ["api", "contracts", "test"]:
            return self._json(200, core.test_contracts(body, actor=actor))
        if segs == ["api", "contracts"]:
            return self._json(201, core.create_contract(body, actor=actor))
        if segs == ["api", "agents", "probe"]:
            return self._json(200, core.probe_agent(body, actor=actor))
        if segs == ["api", "agents"]:
            return self._json(201, core.create_agent(body, actor=actor))
        if segs == ["api", "tasks"]:
            task = core.create_task(body, actor=actor)
            return self._json(201, task)
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "unblock":
            return self._json(200, core.unblock_task(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "abort":
            return self._json(200, core.abort_task(segs[2], actor=actor, reason=str((body or {}).get("reason") or "")))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "recover":
            return self._json(200, core.recover_task(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "manual-receipt":
            return self._json(200, core.manual_receipt(segs[2], body, actor=actor))
        if segs == ["api", "plans", "request"]:
            return self._json(200, core.request_plan(body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "plans" and segs[3] == "preflight":
            return self._json(200, core.preflight_plan(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "plans" and segs[3] == "confirm":
            return self._json(200, core.confirm_plan(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "plans" and segs[3] == "reject":
            return self._json(200, core.reject_plan(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "plans" and segs[3] == "clarify":
            return self._json(200, core.clarify_plan(segs[2], body, actor=actor))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "plans" and segs[3] == "summarize":
            return self._json(200, core.summarize_plan(
                segs[2], force=bool((body or {}).get("force", False)), actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "review":
            return self._json(200, core.review_task(segs[2], body, actor=actor))
        if segs == ["api", "chat"]:
            return self._json(200, core.chat(body, actor=actor))
        if segs == ["api", "settings", "summary-push", "test"]:
            return self._json(200, core.push_summary(summary_id=body.get("summary_id"), mode=body.get("mode"), actor=actor, is_test=True))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "summaries" and segs[3] == "push":
            return self._json(200, core.push_summary(summary_id=segs[2], mode=body.get("mode"), actor=actor, is_test=False))
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "agents" and segs[3] == "launch":
            code, res = self.server.launchers.launch(
                segs[2],
                allow_restart=bool(body.get("allow_restart", False)),
                wait_s=float(body.get("wait_s", 10.0)),
            )
            if res.get("ok"):
                try:
                    core.emit("agent.launched", actor=actor, payload={"agent": segs[2], "status": res.get("status"), "bridge_ready": res.get("bridge_ready")})
                except Exception:
                    pass
            return self._json(code, res)
        if segs == ["agent"]:
            return self._handle_agent(body)
        raise WorkbenchError("not found: POST %s" % p.path, 404)

    def _route_patch(self):
        p, segs = self._segments()
        core = self.server.core
        body = self._read_json()
        actor = self._actor(body)
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "tasks":
            res = core.patch_task(segs[2], body, actor=actor)
            if isinstance(body, dict) and body.get("action") == "cancel":
                try:
                    core._maybe_summarize(segs[2])
                except Exception:
                    pass
            return self._json(200, res)
        raise WorkbenchError("not found: PATCH %s" % p.path, 404)

    def _route_put(self):
        p, segs = self._segments()
        core = self.server.core
        body = self._read_json()
        actor = self._actor(body)
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "projects":
            return self._json(200, core.update_project(segs[2], body, actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "contracts":
            return self._json(200, core.update_contract(segs[2], body, actor=actor))
        if segs == ["api", "coordinators", "active"]:
            return self._json(200, core.set_active_coordinator(body, actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "coordinators":
            return self._json(200, core.update_coordinator(segs[2], body, actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "agents":
            return self._json(200, core.update_agent(segs[2], body, actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "launchers":
            res = self.server.launchers.update(segs[2], body)
            return self._json(200 if res.get("ok") else 404, res)
        if segs == ["api", "settings", "review-mode"]:
            return self._json(200, core.set_review_mode(body, actor=actor))
        if segs == ["api", "settings", "scheduler"]:
            return self._json(200, core.set_scheduler_settings(body, actor=actor))
        if segs == ["api", "settings", "summary-push"]:
            return self._json(200, core.set_summary_push(body, actor=actor))
        raise WorkbenchError("not found: PUT %s" % p.path, 404)

    def _route_delete(self):
        p, segs = self._segments()
        core = self.server.core
        body = self._read_json()
        actor = self._actor(body)
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "projects":
            return self._json(200, core.delete_project(segs[2], actor=actor))
        if len(segs) == 6 and segs[0] == "api" and segs[1] == "projects" and segs[3] == "memory" and segs[4] == "pages":
            return self._json(200, core.delete_project_memory_page(segs[2], segs[5], actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "contracts":
            return self._json(200, core.delete_contract(segs[2], actor=actor))
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "agents":
            return self._json(200, core.delete_agent(segs[2], actor=actor))
        raise WorkbenchError("not found: DELETE %s" % p.path, 404)

    # ------------------------------------------------------------------ AG-UI (phase E)
    def _handle_agent(self, body: dict):
        """标准 AG-UI 兼容 POST /agent：.RunAgentInput → SSE 生命周期 + 文本消息事件。

        参考 临时文件区/草稿/2026-12-17-workbuddy-agui/wb_agui_server.py，
        这里用内置 http.server 直出 same-shape 事件，不引入 starlette/ag_ui 依赖。
        """
        core = self.server.core
        thread_id = str(body.get("threadId") or body.get("thread_id") or ("t-" + uuid.uuid4().hex[:12]))
        run_id = str(body.get("runId") or body.get("run_id") or ("r-" + uuid.uuid4().hex[:12]))
        message_id = "msg_" + run_id
        self.close_connection = True
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-transform")
        self.send_header("Connection", "close")
        self.send_header("X-Accel-Buffering", "no")
        self._cors()
        self.end_headers()

        def emit(ev: dict):
            chunk = ("data: " + json.dumps(ev, ensure_ascii=False) + "\n\n").encode("utf-8")
            self.wfile.write(chunk)
            self.wfile.flush()

        try:
            emit({"type": "RUN_STARTED", "threadId": thread_id, "runId": run_id})
            emit({"type": "TEXT_MESSAGE_START", "messageId": message_id, "role": "assistant"})
            try:
                res = core.chat(body, actor=self._actor(body))
                reply = str(res.get("reply") or "")
                emit({"type": "TEXT_MESSAGE_CONTENT", "messageId": message_id, "delta": reply})
                emit({"type": "TEXT_MESSAGE_END", "messageId": message_id})
                emit({"type": "RUN_FINISHED", "threadId": thread_id, "runId": run_id})
            except WorkbenchError as e:
                emit({"type": "TEXT_MESSAGE_END", "messageId": message_id})
                emit({"type": "RUN_ERROR", "message": e.message, "code": "COORDINATOR_ERROR"})
            except Exception as e:  # noqa: BLE001
                emit({"type": "TEXT_MESSAGE_END", "messageId": message_id})
                emit({"type": "RUN_ERROR", "message": str(e), "code": "INTERNAL_ERROR"})
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass

    # ------------------------------------------------------------------ SSE
    def _sse_write(self, ev: dict):
        data = json.dumps(ev, ensure_ascii=False)
        chunk = ("id: %s\nevent: %s\ndata: %s\n\n" % (ev.get("seq", ""), ev.get("kind", "message"), data)).encode("utf-8")
        self.wfile.write(chunk)
        self.wfile.flush()

    def _handle_sse(self, p):
        core = self.server.core
        q = core.subscribe()
        self.close_connection = True
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self._cors()
            self.end_headers()
            self.wfile.write(b"retry: 3000\n\n")
            self.wfile.flush()

            qs = parse_qs(p.query)
            since = None
            if "since" in qs:
                try:
                    since = int(qs["since"][0])
                except Exception:
                    since = None
            if since is None and self.headers.get("Last-Event-ID"):
                try:
                    since = int(self.headers.get("Last-Event-ID"))
                except Exception:
                    since = None
            last_sent = core.event_seq() if since is None else since
            if since is not None:
                for ev in core.read_events_since(since):
                    self._sse_write(ev)
                    last_sent = max(last_sent, int(ev.get("seq") or 0))
            # initial ready comment (not an event)
            self.wfile.write((": connected %s\n\n" % now_iso()).encode("utf-8"))
            self.wfile.flush()
            while True:
                try:
                    ev = q.get(timeout=15.0)
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    continue
                seq = int(ev.get("seq") or 0)
                if seq <= last_sent:
                    continue
                self._sse_write(ev)
                last_sent = seq
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            core.unsubscribe(q)


class Scheduler(threading.Thread):
    def __init__(self, core: Core, interval: float = 0.5):
        super().__init__(daemon=True, name="wb-scheduler")
        self.core = core
        self.interval = float(interval)
        self._stop_evt = threading.Event()

    def run(self):
        while not self._stop_evt.is_set():
            try:
                self.core.tick()
            except Exception:
                traceback.print_exc()
            self._stop_evt.wait(self.interval)

    def stop(self):
        self._stop_evt.set()


def build_server(core: Core, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> WBHTTPServer:
    srv = WBHTTPServer((host, int(port)), WBHandler)
    srv.core = core
    srv.launchers = LauncherManager(core.data_dir)
    return srv


def main(argv=None):
    ap = argparse.ArgumentParser(description="多agent协作工作台 · 编排服务 (127.0.0.1:8096)")
    ap.add_argument("--host", default=os.environ.get("WOEK_WB_HOST", DEFAULT_HOST))
    ap.add_argument("--port", type=int, default=int(os.environ.get("WOEK_WB_PORT", DEFAULT_PORT)))
    ap.add_argument("--data-dir", default=os.environ.get("WOEK_WB_DATA") or None)
    ap.add_argument("--interval", type=float, default=float(os.environ.get("WOEK_WB_TICK_INTERVAL_S", 0.5)))
    ap.add_argument("--no-scheduler", action="store_true")
    ap.add_argument("--no-recover", action="store_true")
    args = ap.parse_args(argv)

    core = Core(data_dir=args.data_dir)
    if not args.no_recover:
        try:
            outcomes = core.recover()
            print("[workbench] recover outcomes: %s" % json.dumps(outcomes, ensure_ascii=False), flush=True)
        except Exception:
            traceback.print_exc()
    sched = Scheduler(core, interval=args.interval)
    if not args.no_scheduler:
        sched.start()
    srv = build_server(core, host=args.host, port=args.port)
    pid_file = core.data_dir / "server.pid"
    try:
        pid_file.write_text(str(os.getpid()), encoding="utf-8")
    except Exception:
        pass
    print("[workbench] listening on http://%s:%d data_dir=%s pid=%d" % (args.host, args.port, core.data_dir, os.getpid()), flush=True)
    try:
        srv.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        sched.stop()
        try:
            srv.server_close()
        except Exception:
            pass
        try:
            if pid_file.exists() and pid_file.read_text(encoding="utf-8").strip() == str(os.getpid()):
                pid_file.unlink()
        except Exception:
            pass
        core.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
