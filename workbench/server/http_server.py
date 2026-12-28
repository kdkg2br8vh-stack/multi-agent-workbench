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
    GET    /api/settings/remediate          Auto-Remediate 自动补救设置（mode / max_remediate_rounds）
    PUT    /api/settings/remediate          热更新自动补救设置
    POST   /api/tasks/{id}/remediate        人工触发自动补救（生成 source=auto_remediate 补救方案）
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
import base64
import gzip
import json
import mimetypes
import os
import queue
import subprocess
import sys
import tempfile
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
_DIR_PICKER_LOCK = threading.Lock()


def _resolve_picker_python() -> str:
    exe = sys.executable or "python"
    base = os.path.basename(exe).lower()
    if base == "pythonw.exe":
        sib = os.path.join(os.path.dirname(exe), "python.exe")
        if os.path.isfile(sib):
            return sib
    return exe


def _pick_local_directory(initial_dir: str = "", title: str = "选择工作目录") -> dict:
    """Invoke native OS folder chooser in an isolated child process (safe with ThreadingHTTPServer, no shell=True)."""
    if not _DIR_PICKER_LOCK.acquire(blocking=False):
        raise WorkbenchError("本地目录选择窗口已打开，请先完成或取消当前选择", 409)
    tmp_path = ""
    try:
        init = str(initial_dir or "").strip()
        if init:
            init = os.path.expandvars(os.path.expanduser(init))
            while init and not os.path.isdir(init):
                parent = os.path.dirname(init)
                if not parent or parent == init:
                    init = ""
                    break
                init = parent
        fd, tmp_path = tempfile.mkstemp(prefix="wb_pick_dir_", suffix=".json")
        os.close(fd)
        if os.name == "nt":
            script = (
                "import ctypes, json, os, sys\n"
                "from ctypes import wintypes\n"
                "out_file, init_dir, title = sys.argv[1], sys.argv[2], sys.argv[3]\n"
                "try:\n"
                "    ctypes.windll.shcore.SetProcessDpiAwareness(1)\n"
                "except Exception:\n"
                "    pass\n"
                "class GUID(ctypes.Structure):\n"
                "    _fields_ = [('Data1', wintypes.DWORD), ('Data2', wintypes.WORD), ('Data3', wintypes.WORD), ('Data4', ctypes.c_ubyte * 8)]\n"
                "ole32 = ctypes.windll.ole32\n"
                "shell32 = ctypes.windll.shell32\n"
                "ole32.CLSIDFromString.argtypes = [wintypes.LPCWSTR, ctypes.POINTER(GUID)]\n"
                "ole32.CoInitializeEx.argtypes = [ctypes.c_void_p, wintypes.DWORD]\n"
                "ole32.CoCreateInstance.argtypes = [ctypes.POINTER(GUID), ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(GUID), ctypes.POINTER(ctypes.c_void_p)]\n"
                "ole32.CoTaskMemFree.argtypes = [ctypes.c_void_p]\n"
                "shell32.SHCreateItemFromParsingName.argtypes = [wintypes.LPCWSTR, ctypes.c_void_p, ctypes.POINTER(GUID), ctypes.POINTER(ctypes.c_void_p)]\n"
                "def _guid(s):\n"
                "    g = GUID()\n"
                "    hr = ole32.CLSIDFromString(s, ctypes.byref(g))\n"
                "    if hr != 0: raise OSError(f'CLSIDFromString failed: {hr:#x}')\n"
                "    return g\n"
                "def _vtbl(ptr):\n"
                "    return ctypes.cast(ctypes.cast(ptr, ctypes.POINTER(ctypes.c_void_p)).contents, ctypes.POINTER(ctypes.c_void_p))\n"
                "def _vcall(obj, v, idx, restype, argtypes, *args):\n"
                "    return ctypes.WINFUNCTYPE(restype, ctypes.c_void_p, *argtypes)(v[idx])(obj, *args)\n"
                "chosen = ''\n"
                "ole32.CoInitializeEx(None, 0x2)\n"
                "pfd = ctypes.c_void_p()\n"
                "psi_init = ctypes.c_void_p()\n"
                "psi_res = ctypes.c_void_p()\n"
                "try:\n"
                "    clsid_fod = _guid('{DC1C5A9C-E88A-4DDE-A5A1-60F82A20AEF7}')\n"
                "    iid_fod = _guid('{D57C7288-D4AD-4768-BE02-9D969532D960}')\n"
                "    iid_si = _guid('{43826D1E-E718-42EE-BC55-A1E261C37BFE}')\n"
                "    hr = ole32.CoCreateInstance(ctypes.byref(clsid_fod), None, 0x1, ctypes.byref(iid_fod), ctypes.byref(pfd))\n"
                "    if hr != 0 or not pfd.value: raise OSError(f'CoCreateInstance failed: {hr:#x}')\n"
                "    v = _vtbl(pfd)\n"
                "    opts = wintypes.DWORD()\n"
                "    _vcall(pfd, v, 10, ctypes.c_long, [ctypes.POINTER(wintypes.DWORD)], ctypes.byref(opts))\n"
                "    _vcall(pfd, v, 9, ctypes.c_long, [wintypes.DWORD], opts.value | 0x20 | 0x40 | 0x800)\n"
                "    _vcall(pfd, v, 17, ctypes.c_long, [wintypes.LPCWSTR], title or '选择工作目录')\n"
                "    if init_dir and os.path.isdir(init_dir):\n"
                "        if shell32.SHCreateItemFromParsingName(init_dir, None, ctypes.byref(iid_si), ctypes.byref(psi_init)) == 0 and psi_init.value:\n"
                "            _vcall(pfd, v, 12, ctypes.c_long, [ctypes.c_void_p], psi_init)\n"
                "    hr_show = _vcall(pfd, v, 3, ctypes.c_long, [wintypes.HWND], 0)\n"
                "    if hr_show == 0:\n"
                "        if _vcall(pfd, v, 20, ctypes.c_long, [ctypes.POINTER(ctypes.c_void_p)], ctypes.byref(psi_res)) == 0 and psi_res.value:\n"
                "            sv = _vtbl(psi_res)\n"
                "            pstr = ctypes.c_void_p()\n"
                "            if _vcall(psi_res, sv, 5, ctypes.c_long, [wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p)], 0x80058000, ctypes.byref(pstr)) == 0 and pstr.value:\n"
                "                chosen = os.path.normpath(ctypes.wstring_at(pstr.value))\n"
                "                ole32.CoTaskMemFree(pstr)\n"
                "finally:\n"
                "    for ptr in (psi_res, psi_init, pfd):\n"
                "        if ptr.value:\n"
                "            try:\n"
                "                _vcall(ptr, _vtbl(ptr), 2, wintypes.ULONG, [])\n"
                "            except Exception:\n"
                "                pass\n"
                "    ole32.CoUninitialize()\n"
                "with open(out_file, 'w', encoding='utf-8') as f:\n"
                "    json.dump({'path': chosen}, f, ensure_ascii=False)\n"
            )
        else:
            script = (
                "import json, os, sys, tkinter as tk\n"
                "from tkinter import filedialog\n"
                "out_file, init_dir, title = sys.argv[1], sys.argv[2], sys.argv[3]\n"
                "root = tk.Tk()\n"
                "root.withdraw()\n"
                "kw = {'parent': root, 'title': title or '选择目录'}\n"
                "if init_dir and os.path.isdir(init_dir):\n"
                "    kw['initialdir'] = init_dir\n"
                "chosen = filedialog.askdirectory(**kw) or ''\n"
                "if chosen:\n"
                "    chosen = os.path.normpath(chosen)\n"
                "root.destroy()\n"
                "with open(out_file, 'w', encoding='utf-8') as f:\n"
                "    json.dump({'path': chosen}, f, ensure_ascii=False)\n"
            )
        kwargs = {
            "capture_output": True,
            "timeout": 180,
            "check": False,
        }
        if os.name == "nt":
            kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        proc = subprocess.run(
            [_resolve_picker_python(), "-c", script, tmp_path, init, str(title or "选择工作目录")],
            **kwargs,
        )
        if proc.returncode != 0:
            err = (proc.stderr or b"").decode("utf-8", errors="replace").strip()
            raise WorkbenchError(f"打开本地目录选择器失败: {err or ('exit ' + str(proc.returncode))}", 500)
        chosen = ""
        if os.path.isfile(tmp_path):
            with open(tmp_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            chosen = str((data or {}).get("path") or "").strip()
        return {"ok": True, "path": chosen, "cancelled": not bool(chosen)}
    except subprocess.TimeoutExpired:
        raise WorkbenchError("等待目录选择超时", 408)
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        _DIR_PICKER_LOCK.release()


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
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Last-Event-ID, X-WB-Actor, X-File-Name, Authorization, Accept")
        self.send_header("Access-Control-Max-Age", "600")

    def _send_bytes(self, status: int, ctype: str, buf: bytes, precompressed_gz: bytes | None = None, extra_headers: dict | None = None):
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
        for hk, hv in (extra_headers or {}).items():
            self.send_header(str(hk), str(hv))
        self._cors()
        self.end_headers()
        self.wfile.write(buf)

    def _json(self, status: int, obj):
        buf = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(status, "application/json; charset=utf-8", buf)

    def _read_json(self, max_bytes: int = 5 * 1024 * 1024) -> dict:
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if n <= 0:
            return {}
        if n > max_bytes:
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

    def _drain_request_body(self, max_bytes: int = 5 * 1024 * 1024):
        """拒绝请求（如 CSRF 403）前把已声明的请求体读净，避免服务端带未读数据关闭连接触发 RST（WinError 10053）。"""
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if 0 < n <= max_bytes:
            try:
                self.rfile.read(n)
            except Exception:
                pass

    def _check_origin(self):
        origin = (self.headers.get("Origin") or "").strip()
        if origin and origin not in ALLOWED_ORIGINS:
            self._drain_request_body()
            raise WorkbenchError("forbidden origin: %s" % origin, 403)

    def do_POST(self):
        try:
            self._check_origin()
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
            self._check_origin()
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
            self._check_origin()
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
            self._check_origin()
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
        if segs == ["api", "settings", "remediate"]:
            return self._json(200, core.get_remediate_settings())
        if segs == ["api", "settings", "scheduler"]:
            return self._json(200, core.get_scheduler_state())
        if segs == ["api", "settings", "summary-push"]:
            return self._json(200, core.get_summary_push())
        if segs == ["api", "search"]:
            qstr = str((q.get("q") or [""])[0])
            proj_q = str((q.get("project_id") or [""])[0]).strip() or None
            types_raw = str((q.get("types") or [""])[0]).strip()
            types = [t.strip() for t in types_raw.split(",") if t.strip()] if types_raw else None
            lim_raw = str((q.get("limit") or ["25"])[0])
            lim = int(lim_raw) if lim_raw.isdigit() else 25
            return self._json(200, core.fts_search(qstr, project_id=proj_q, types=types, limit=lim))
        if segs == ["api", "storage", "status"]:
            return self._json(200, core.get_storage_status())
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "uploads":
            target = core.get_upload_path(segs[2])
            raw = target.read_bytes()
            ext = target.suffix.lower()
            safe_inline = {
                ".png": "image/png",
                ".jpg": "image/jpeg",
                ".jpeg": "image/jpeg",
                ".gif": "image/gif",
                ".webp": "image/webp",
                ".bmp": "image/bmp",
                ".pdf": "application/pdf",
                ".txt": "text/plain; charset=utf-8",
            }
            sec_headers = {
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": "default-src 'none'; sandbox",
            }
            if ext in safe_inline:
                ctype = safe_inline[ext]
                sec_headers["Content-Disposition"] = "inline"
            else:
                ctype = "application/octet-stream"
                dl_name = "".join(ch if (32 <= ord(ch) < 127 and ch not in '"\\;') else "_" for ch in target.name)[:80] or "download.bin"
                sec_headers["Content-Disposition"] = f'attachment; filename="{dl_name}"'
            return self._send_bytes(200, ctype, raw, extra_headers=sec_headers)
        if segs == ["api", "analytics", "overview"]:
            proj_q = str((q.get("project_id") or [""])[0]).strip() or None
            return self._json(200, core.get_analytics_overview(project_id=proj_q))
        raise WorkbenchError("not found: GET %s" % p.path, 404)

    def _route_post(self):
        p, segs = self._segments()
        core = self.server.core
        if segs == ["api", "uploads"]:
            ctype = (self.headers.get("Content-Type") or "").lower()
            actor = self._actor(None)
            if "application/json" in ctype:
                body = self._read_json(max_bytes=30 * 1024 * 1024)
                actor = self._actor(body)
                b64 = str(body.get("data_base64") or "").strip()
                if "," in b64 and b64.startswith("data:"):
                    b64 = b64.split(",", 1)[1]
                try:
                    raw_bytes = base64.b64decode(b64, validate=False)
                except Exception:
                    raise WorkbenchError("invalid base64 payload", 400)
                return self._json(201, core.save_upload(
                    filename=str(body.get("filename") or "upload.bin"),
                    content_bytes=raw_bytes,
                    content_type=str(body.get("content_type") or ""),
                    actor=actor,
                ))
            try:
                n = int(self.headers.get("Content-Length") or 0)
            except Exception:
                n = 0
            if n <= 0:
                raise WorkbenchError("empty upload body", 400)
            if n > 20 * 1024 * 1024:
                raise WorkbenchError("upload exceeds 20 MB limit", 413)
            raw_bytes = self.rfile.read(n)
            fname = unquote(self.headers.get("X-File-Name") or "upload.bin")
            return self._json(201, core.save_upload(
                filename=fname,
                content_bytes=raw_bytes,
                content_type=self.headers.get("Content-Type") or "",
                actor=actor,
            ))
        body = self._read_json()
        actor = self._actor(body)
        if segs == ["api", "fs", "pick-dir"]:
            client_ip = str((self.client_address or ("",))[0] or "")
            if client_ip not in ("127.0.0.1", "::1", "localhost"):
                raise WorkbenchError("仅允许本机回环地址调用本地目录选择器", 403)
            return self._json(200, _pick_local_directory(
                initial_dir=str((body or {}).get("initial_dir") or ""),
                title=str((body or {}).get("title") or "选择工作目录"),
            ))
        if segs == ["api", "storage", "fts", "rebuild"]:
            return self._json(200, core.rebuild_fts_index())
        if segs == ["api", "storage", "ltx", "snapshot"]:
            return self._json(200, core.capture_ltx_snapshot(
                force_full=bool((body or {}).get("force_full", False)),
                sync_s3=bool((body or {}).get("sync_s3", True)),
                actor=actor,
            ))
        if segs == ["api", "storage", "ltx", "sync-s3"]:
            return self._json(200, core.sync_ltx_to_s3(actor=actor))
        if segs == ["api", "storage", "ltx", "verify-pitr"]:
            tx = (body or {}).get("max_txid")
            return self._json(200, core.verify_ltx_pitr(max_txid=int(tx) if tx is not None and str(tx).strip() else None))
        if segs == ["api", "storage", "litestream"]:
            return self._json(200, core.toggle_litestream(enabled=bool((body or {}).get("enabled", False)), actor=actor))
        if segs == ["api", "storage", "s3", "test"]:
            return self._json(200, core.test_storage_s3(body))
        if segs == ["api", "analytics", "parquet"]:
            return self._json(200, core.export_parquet_archive(
                sync_s3=bool((body or {}).get("sync_s3", True)),
                day_tag=str((body or {}).get("day_tag") or "").strip() or None,
                actor=actor,
            ))
        if segs == ["api", "analytics", "query"]:
            return self._json(200, core.run_analytics_query(
                sql=str((body or {}).get("sql") or ""),
                project_id=str((body or {}).get("project_id") or "").strip() or None,
                max_rows=int((body or {}).get("max_rows") or 200),
            ))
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
        if len(segs) == 4 and segs[0] == "api" and segs[1] == "tasks" and segs[3] == "remediate":
            # T-20261226-001：人工触发自动补救（POST /api/tasks/{id}/remediate）
            return self._json(200, core.trigger_remediate_for_task(
                segs[2], actor=actor, manual=True,
                root_cause=str((body or {}).get("root_cause") or (body or {}).get("reason") or ""),
                notes=str((body or {}).get("notes") or "")))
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
            wait_s = float(body.get("wait_s", 10.0))
            code, res = self.server.launchers.launch(
                segs[2],
                allow_restart=bool(body.get("allow_restart", False)),
                wait_s=wait_s,
            )
            if code == 404 and res.get("status") == "unknown_agent":
                ad = getattr(core, "_agent_defs", {}).get(segs[2])
                if isinstance(ad, dict) and str(ad.get("mode") or "").lower() == "cdp":
                    code, res = self.server.launchers.launch_custom_cdp(ad, wait_s=wait_s)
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
        if segs == ["api", "settings", "remediate"]:
            return self._json(200, core.set_remediate_settings(body, actor=actor))
        if segs == ["api", "settings", "scheduler"]:
            return self._json(200, core.set_scheduler_settings(body, actor=actor))
        if segs == ["api", "settings", "summary-push"]:
            return self._json(200, core.set_summary_push(body, actor=actor))
        if segs == ["api", "storage", "config"]:
            return self._json(200, core.update_storage_config(body, actor=actor))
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
        if len(segs) == 3 and segs[0] == "api" and segs[1] == "uploads":
            return self._json(200, core.delete_upload(segs[2], actor=actor))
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
