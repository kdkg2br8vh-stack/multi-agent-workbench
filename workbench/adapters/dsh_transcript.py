# -*- coding: utf-8 -*-
r"""dsh_transcript_helper.py —— DSH 会话转录（session.v4.jsonl.zstd）只读查询助手。

由 `能力区\AI对话归档\.venv\Scripts\python.exe`（3.12 + zstandard）执行，
主服务（3.13，无 zstandard）通过 subprocess 调它。

stdin : JSON 请求 {"op": "cursor"|"busy"|"poll", "session_id": ..., "sessions_dir": ..., ...}
stdout: 单行 JSON 结果（UTF-8）

设计要点（2026-12-21 按真实转录实测）：
- 跨帧解压必须用 `ZstdDecompressor().stream_reader(f)`（多帧拼接 + 尾部可能截断，读到哪算哪）。
- 事件时序（派活）：agent/inbox/spliced(next-turn) → turn/start → step/start → user/message(source.kind=woek-dispatch, dispatchId) → assistant/message → ... → turn/end(reason.kind=completed)。
- cursor = 当前最大 seq（字符串）；poll 只看 seq > cursor_before 的 user/message，按 dispatchId 优先、anchor 次之、dispatch_id 文本兜底匹配；其后到第一个 turn/end 之间的 assistant/message 文本即回复。
- busy：存在未结束的 turn（turn/start 晚于最后一个 turn/end），或最后一个 turn/end 之后仍有待消费的人类/派活消息（user/message 或 agent/inbox/spliced.inserted，source.kind ∈ user / woek-dispatch / 缺省）→ True。
- 本助手只读，不写任何文件。
"""
from __future__ import annotations

import glob
import io
import json
import os
import sys

try:
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HUMAN_KINDS = ("user", "woek-dispatch", "", None)


def _iso_from_ms(ms):
    if not ms:
        return None
    try:
        import datetime as _dt
        return _dt.datetime.fromtimestamp(int(ms) / 1000.0).astimezone().isoformat(timespec="milliseconds")
    except Exception:
        return None


def _msg_text(content):
    if isinstance(content, str):
        return content
    parts = []
    for b in content or []:
        if isinstance(b, dict) and b.get("type") == "text":
            t = b.get("text") or ""
            if t:
                parts.append(t)
    return "\n".join(parts)


def load_events(session_id, sessions_dir):
    """返回 (path, events, warn)。path=None 表示会话找不到。"""
    base = os.path.expanduser(str(sessions_dir or ""))
    cands = []
    if session_id:
        d = os.path.join(base, session_id)
        if os.path.isdir(d):
            cands.append(d)
        if not cands:
            for d in glob.glob(os.path.join(base, "*" + session_id + "*")):
                if os.path.isdir(d):
                    cands.append(d)
    if not cands:
        return None, [], "session_dir_not_found"
    sd = cands[0]
    files = sorted(glob.glob(os.path.join(sd, "session.v*.jsonl.zstd")))
    if not files:
        return None, [], "session_file_not_found"
    path = files[-1]
    try:
        import zstandard
    except Exception as e:  # pragma: no cover
        return path, [], "zstandard_missing: %s" % e

    events = []
    warn = None
    dec = zstandard.ZstdDecompressor()
    try:
        with open(path, "rb") as f:
            with io.TextIOWrapper(dec.stream_reader(f), encoding="utf-8", errors="replace") as tr:
                try:
                    for line in tr:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            o = json.loads(line)
                        except Exception:
                            continue
                        if o.get("type") == "session":
                            continue
                        events.append(o)
                except Exception as e:  # 尾部截断：保留已读部分
                    warn = "tail_incomplete: %s" % type(e).__name__
    except Exception as e:
        warn = "read_error: %s: %s" % (type(e).__name__, str(e)[:120])
    return path, events, warn


def op_cursor(events):
    max_seq = 0
    for e in events:
        try:
            s = int(e.get("seq") or 0)
        except Exception:
            s = 0
        if s > max_seq:
            max_seq = s
    return {"ok": True, "cursor": str(max_seq), "events": len(events)}


def op_busy(events):
    last_start = -1
    last_end = -1
    for i, e in enumerate(events):
        t = e.get("type")
        if t == "turn/start":
            last_start = i
        elif t == "turn/end":
            last_end = i
    open_turn = last_start > last_end
    pending = False
    for e in events[last_end + 1:]:
        t = e.get("type")
        if t == "user/message":
            src = (e.get("data") or {}).get("source") or {}
            if src.get("kind") in HUMAN_KINDS:
                pending = True
        elif t == "agent/inbox/spliced":
            for it in ((e.get("data") or {}).get("inserted") or []):
                if not isinstance(it, dict):
                    continue
                src = it.get("source") or {}
                if src.get("kind") in HUMAN_KINDS:
                    pending = True
    last_type = events[-1].get("type") if events else None
    return {
        "ok": True,
        "busy": bool(open_turn or pending),
        "open_turn": bool(open_turn),
        "pending_user": bool(pending),
        "last_event_type": last_type,
    }


def op_poll(events, dispatch_id, cursor_before, anchor):
    try:
        cb = int(str(cursor_before or "0"))
    except Exception:
        cb = 0
    idx = None
    matched_by = None
    for i, e in enumerate(events):
        if e.get("type") != "user/message":
            continue
        try:
            seq = int(e.get("seq") or 0)
        except Exception:
            seq = 0
        if seq <= cb:
            continue
        data = e.get("data") or {}
        src = data.get("source") or {}
        txt = _msg_text(data.get("content"))
        if dispatch_id and src.get("dispatchId") == dispatch_id:
            idx = i
            matched_by = "dispatchId"
            break
        if anchor and anchor in txt:
            idx = i
            matched_by = "anchor"
            break
        if dispatch_id and dispatch_id in txt:
            idx = i
            matched_by = "text"
            break
    if idx is None:
        return {"state": "running", "detail": "dispatch_not_found_after_cursor", "cursor_before": cb}

    texts = []
    end_idx = None
    end_reason = None
    for j in range(idx + 1, len(events)):
        e = events[j]
        t = e.get("type")
        if t == "turn/end":
            end_idx = j
            end_reason = ((e.get("data") or {}).get("reason") or {}).get("kind")
            break
        if t == "assistant/message":
            msg = (e.get("data") or {}).get("message") or {}
            txt = _msg_text(msg.get("content"))
            if txt.strip():
                texts.append(txt)
    raw = "\n".join(texts).strip()
    if end_idx is None:
        return {"state": "running", "detail": "turn_not_finished", "raw_reply": raw}
    finished_at = _iso_from_ms(events[end_idx].get("time"))
    if end_reason not in (None, "completed"):
        return {
            "state": "error",
            "detail": "turn_end_reason=%s" % end_reason,
            "raw_reply": raw,
            "finished_at": finished_at,
        }
    return {
        "state": "done",
        "raw_reply": raw,
        "finished_at": finished_at,
        "matched_by": matched_by,
        "seq": events[idx].get("seq"),
    }


def main():
    raw = sys.stdin.read()
    try:
        req = json.loads(raw or "{}")
    except Exception as e:
        print(json.dumps({"ok": False, "error": "invalid request json: %s" % e}, ensure_ascii=False))
        return 0
    op = req.get("op")
    path, events, warn = load_events(req.get("session_id"), req.get("sessions_dir"))
    if path is None:
        print(json.dumps({"ok": False, "error": warn or "session_not_found"}, ensure_ascii=False))
        return 0
    if op == "cursor":
        out = op_cursor(events)
    elif op == "busy":
        out = op_busy(events)
    elif op == "poll":
        out = op_poll(events, req.get("dispatch_id"), req.get("cursor_before"), req.get("anchor"))
        out["ok"] = True
    else:
        out = {"ok": False, "error": "unknown op: %s" % op}
    out["warn"] = warn
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
