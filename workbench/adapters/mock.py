# -*- coding: utf-8 -*-
"""workbench.adapters.mock —— Deterministic MockAdapter for automated tests."""
from __future__ import annotations

import threading
import time

from workbench.adapters.base import AgentAdapter, build_dispatch_text, now_iso, parse_receipt

class MockAdapter(AgentAdapter):
    """自测用执行者：可编程在线/忙碌/发送失败/回复。"""

    def __init__(self, id: str = "wuer", name: str = "Mock · Agent-3", channel: str = "mock"):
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
