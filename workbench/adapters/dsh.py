# -*- coding: utf-8 -*-
"""workbench.adapters.dsh —— DSH (woek-dispatch HTTP + transcript) adapter."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

from workbench.adapters.base import AgentAdapter, build_dispatch_text, now_iso, parse_receipt
from workbench.config import REPO_ROOT, resolve_dsh_helper_python

DEFAULT_DSH_SESSION = os.environ.get("WORKBENCH_DSH_SESSION", "session-360bef2b-b224-405b-9968-5ec3e2bd8855")
DEFAULT_DSH_SESSIONS_DIR = os.environ.get(
    "WORKBENCH_DSH_SESSIONS_DIR",
    os.path.join(os.path.expanduser("~"), ".dsh", "sessions", "--D-woek--"),
)
DEFAULT_DSH_HELPER_PYTHON = resolve_dsh_helper_python() or sys.executable
HELPER_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dsh_transcript.py")

class DSHAdapter(AgentAdapter):
    """Agent-3 · DSH（woek-dispatch 127.0.0.1:19391）真实适配器。"""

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
        self.id = "agent-3"
        self.name = "Agent-3 · DSH"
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
