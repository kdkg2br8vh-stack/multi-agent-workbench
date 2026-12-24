# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from workbench.adapters import (
    DSHAdapter,
    GenericCdpAdapter,
    GenericCliAdapter,
    GenericMcpAdapter,
    MockAdapter,
    NiziAdapter,
    RECEIPT_END,
    RECEIPT_START,
    UnimplementedAdapter,
    WorkBuddyCdpAdapter,
    build_dispatch_text,
    build_natural_dispatch_text,
    filter_cdp_targets,
    parse_receipt,
)
from workbench.config import (
    AGENTS,
    BUILTIN_AGENT_IDS,
    DEFAULT_PROJECT_ID,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    REPO_ROOT,
)
from workbench.coordinators import make_coordinator
from workbench.core import Core
from workbench.memory import wiki as wb_memory
from workbench.models import WorkbenchError
from workbench.server.http_server import WBHandler, WBHTTPServer, build_server
HERE = str(REPO_ROOT)
from tests.helpers import TMP_DIRS, _http_json_mock, _openai_mock, _start_mock_coord_server, make_core, mk_tmp, receipt_text


def test_dsh_real_transcript_helper():
    venv_py = r"D:\woek\能力区\AI对话归档\.venv\Scripts\python.exe"
    helper = os.path.join(HERE, "dsh_transcript_helper.py")
    sess_dir = os.path.join(os.path.expanduser("~"), ".dsh", "sessions", "--D-woek--")
    session_id = "session-360bef2b-b224-405b-9968-5ec3e2bd8855"
    if not (os.path.exists(venv_py) and os.path.isdir(os.path.join(sess_dir, session_id))):
        return "SKIP (venv 或 DSH 会话转录不存在)"

    def call(op, **kw):
        req = {"op": op, "session_id": session_id, "sessions_dir": sess_dir}
        req.update(kw)
        p = subprocess.run([venv_py, helper], input=json.dumps(req, ensure_ascii=False).encode("utf-8"),
                           capture_output=True, timeout=30)
        out = (p.stdout or b"").decode("utf-8", errors="replace").strip()
        return json.loads(out.splitlines()[-1])

    r = call("cursor")
    assert r.get("ok") and int(r["cursor"]) > 1000, r
    cur = r["cursor"]
    b = call("busy")
    assert b.get("ok") and isinstance(b.get("busy"), bool), b
    # 用真实历史派活验证 poll：bridge-e2e-20261114-001 的回执是 "OK"
    p = call("poll", dispatch_id="bridge-e2e-20261114-001", cursor_before="0", anchor="")
    assert p.get("state") == "done", p
    assert "OK" in (p.get("raw_reply") or ""), p
    # DSHAdapter 探活（19391 若未开 → ok:false，detail=bridge unreachable；如实返回）
    ad = DSHAdapter(sessions_dir=sess_dir, helper_python=venv_py)
    h = ad.health()
    assert "ok" in h and isinstance(h.get("latency_ms"), int), h
    return "cursor=%s events=%s busy=%s; poll(real dispatch)=done raw=%r; health ok=%s detail=%s" % (
        cur, r.get("events"), b.get("busy"), (p.get("raw_reply") or "")[:20], h.get("ok"), str(h.get("detail"))[:60])

def test_nizi_adapter_readonly():
    """阶段 D：nizi 适配器只读 health / probe_busy / cursor 实测（不发任何消息）+ 目标过滤与自然派活正文单测。"""
    from wb_adapters import NiziAdapter, filter_cdp_targets, build_natural_dispatch_text

    fake = [
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?locale=zh-CN"},
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?locale=zh-CN&windowKind=office"},
        {"type": "page", "title": "WorkBuddy",
         "url": "file:///D:/x/resources/app.asar/renderer/index.html?windowAppId=office"},
        {"type": "page", "title": "WorkBuddy", "url": "data:text/html,hi"},
        {"type": "page", "title": "Other", "url": "https://example.com"},
        {"type": "service_worker", "title": "sw", "url": "https://x/sw.js"},
    ]
    filtered = filter_cdp_targets(fake)
    pages = [t for t in filtered if t["type"] == "page"]
    assert len(pages) == 1 and "windowKind" not in pages[0]["url"], pages

    txt = build_natural_dispatch_text(
        {"id": "T-1", "attempt_no": 1, "title": "整理资料", "brief": "b", "acceptance": ["a1"]}, "⟨wb:abcd1234⟩")
    assert not txt.startswith("[工作台任务") and "整理资料" in txt and "---WORKBENCH-RECEIPT---" not in txt, txt[:100]

    ad = NiziAdapter()
    h = ad.health()
    assert isinstance(h, dict) and "ok" in h and isinstance(h.get("latency_ms"), int) and isinstance(h.get("detail"), str), h
    info = "health ok=%s detail=%s" % (h.get("ok"), str(h.get("detail"))[:70])
    if h.get("ok"):
        busy = ad.probe_busy()
        assert isinstance(busy, bool)
        cur = ad.cursor()
        assert isinstance(cur, str) and cur.startswith("wbdom|"), cur
        info += "; probe_busy=%s cursor=%s" % (busy, cur[:48])
    return info


# --------------------------------------------------------------------------- 11
def test_antigravity_cdp_probe():
    """阶段 E：antigravity-cdp 探活（9224 未开如实报红+启动提示；真实运行端口只读 probe），全程不发消息。"""
    from wb_coordinators import AntigravityCdpCoordinator, make_coordinator

    row = {"id": "agy", "kind": "antigravity-cdp", "name": "AGY",
           "config": {"cdp": "http://127.0.0.1:9224", "timeout_s": 15}}
    ad = make_coordinator(row)
    assert isinstance(ad, AntigravityCdpCoordinator)
    h = ad.health()
    assert isinstance(h, dict) and h.get("implemented") is True and isinstance(h.get("ok"), bool), h
    assert h.get("cdp") == "http://127.0.0.1:9224", h
    if not h.get("ok"):
        assert "9224" in (str(h.get("detail")) + str(h.get("hint"))), h
        assert "手动" in str(h.get("hint")), h.get("hint")
    info = "9224: ok=%s detail=%s" % (h.get("ok"), str(h.get("detail"))[:70])

    # 真实运行端口（DevToolsActivePort）只读 probe：验证适配器确能读到 Antigravity DOM
    port_file = os.path.join(os.environ.get("APPDATA", ""), "Antigravity", "DevToolsActivePort")
    if os.path.isfile(port_file):
        with open(port_file, encoding="utf-8", errors="replace") as f:
            first = f.readline().strip()
        if first.isdigit() and first != "9224":
            row2 = dict(row)
            row2["config"] = {"cdp": "http://127.0.0.1:%s" % first, "timeout_s": 15}
            h2 = make_coordinator(row2).health()
            if h2.get("ok"):
                assert h2.get("counts") and "user" in h2["counts"], h2
                assert str(h2.get("cursor") or "").startswith("agy|"), h2
                info += "; real=%s ok=True counts=%s cursor=%s" % (first, h2["counts"], h2["cursor"][:32])
            else:
                info += "; real=%s ok=False (client may have exited)" % first

    # 启动脚本：存在、带 9224 参数、且绝不强杀进程
    script = os.path.join(HERE, "scripts", "launch_antigravity_cdp.cmd")
    assert os.path.isfile(script), script
    with open(script, encoding="utf-8", errors="replace") as f:
        content = f.read()
    low = content.lower()
    assert "taskkill" not in low and "stop-process" not in low, "启动脚本不得强杀进程"
    assert "--remote-debugging-port=9224" in content, "启动脚本必须带固定调试口"
    assert "手动" in content, "启动脚本必须提示操作员手动关闭"
    return info

def test_generic_cdp_adapter():
    """T-20261222-005：GenericCdpAdapter 的 profile 解析 + 通用 driver 封装（mock 脚本不发真消息）
    + 超长正文落盘 + busy 拒发 + CREATE_NO_WINDOW + 真实 9223 inspect 只读。"""
    from wb_adapters import GenericCdpAdapter, find_node

    node = find_node()
    assert node and os.path.isfile(node), "node not found"
    prof = {
        "target_include": ["WorkBuddy"],
        "target_exclude": ["windowKind=office", "data:"],
        "editor": ["[contenteditable=true]", "textarea"],
        "send_btn": ["button[aria-label*=Send]"],
        "agent_msg": ["[data-message-author-role=assistant]"],
        "quirks": {"newline_mode": "collapse", "input_mode": "insertText", "stable_polls": 2},
    }

    # ---- A) profile 三种形态 + 坏输入 ----
    a = GenericCdpAdapter(profile=prof, node=node)
    assert json.loads(a.profile_arg()) == prof
    inline = json.dumps(prof, ensure_ascii=False)
    assert GenericCdpAdapter(profile=inline, node=node).profile_arg() == inline
    pf = os.path.join(mk_tmp(), "profile.json")
    with open(pf, "w", encoding="utf-8") as f:
        f.write(inline)
    assert GenericCdpAdapter(profile=pf, node=node).profile_arg() == pf
    bad = GenericCdpAdapter(profile=os.path.join(mk_tmp(), "nope.json"), node=node)
    assert "profile_invalid" in bad._run("inspect").get("error", "")
    bad2 = GenericCdpAdapter(profile="{not-json", node=node)
    assert "profile_invalid" in bad2._run("inspect").get("error", "")

    # ---- B) mock driver：验证五子命令封装，全程不发真消息 ----
    d = mk_tmp()
    mock_driver = os.path.join(d, "mock_driver.mjs")
    with open(mock_driver, "w", encoding="utf-8") as f:
        f.write(
            "import { appendFileSync } from 'node:fs';\n"
            "const argv = process.argv.slice(2);\n"
            "const cmd = argv[0] || '';\n"
            "const log = process.env.WB_MOCK_LOG;\n"
            "if (log) { try { appendFileSync(log, cmd + '\\n'); } catch {} }\n"
            "const key = 'WB_MOCK_' + cmd.toUpperCase() + '_JSON';\n"
            "const raw = process.env[key] || JSON.stringify({ok:false, error:'no mock for '+cmd});\n"
            "process.stdout.write(raw + '\\n');\n"
        )
    log_file = os.path.join(d, "driver_calls.txt")
    env_keys = ["WB_MOCK_LOG", "WB_MOCK_PROBE_JSON", "WB_MOCK_STATE_JSON",
                "WB_MOCK_SEND_JSON", "WB_MOCK_POLL_JSON", "WB_MOCK_INSPECT_JSON"]
    saved = {k: os.environ.get(k) for k in env_keys}
    os.environ["WB_MOCK_LOG"] = log_file
    os.environ["WB_MOCK_PROBE_JSON"] = json.dumps(
        {"ok": True, "matched": {"editor": True, "sendBtn": True}, "busy": False, "sessionTitle": "Mock"}, ensure_ascii=False)
    os.environ["WB_MOCK_STATE_JSON"] = json.dumps({"ok": True, "cursor": "gen|1|2|abc123", "busy": False})
    os.environ["WB_MOCK_SEND_JSON"] = json.dumps({"ok": True, "status": "sent", "cursor_before": "gen|1|2|0"})
    os.environ["WB_MOCK_POLL_JSON"] = json.dumps({"ok": True, "state": "done", "raw_reply": receipt_text(
        "T-G", "D:/g.txt", "通用CDP自测通过"), "matched_by": "cursor_growth"}, ensure_ascii=False)
    os.environ["WB_MOCK_INSPECT_JSON"] = json.dumps(
        {"ok": True, "draft": {"editor": ["div"], "send_btn": ["button"]}})

    def hv(method, path, body, headers):
        if method == "GET" and path == "/json/version":
            return 200, {"Browser": "mock"}
        return 404, {}

    srv, base = _start_mock_coord_server(hv)
    try:
        had = GenericCdpAdapter(cdp_url=base, profile=prof, node=node, driver=mock_driver)
        hh = had.health()
        assert hh["ok"] is True and hh["matched"]["editor"] is True and hh["busy"] is False, hh

        ad = GenericCdpAdapter(profile=prof, node=node, driver=mock_driver, offload_threshold=1200)
        assert ad.probe_busy() is False
        assert ad.cursor() == "gen|1|2|abc123"
        ins = ad.inspect()
        assert ins["ok"] and "draft" in ins
        send = ad.send({"id": "T-G", "attempt_no": 1, "title": "mock", "dispatch_id": "D-G",
                        "acceptance": ["a"]}, "⟨wb:abcd1234⟩")
        assert send["ok"] and send["status"] == "sent" and send["offloaded_path"] is None, send
        pr = ad.poll("D-G", "gen|1|2|abc123", "⟨wb:abcd1234⟩")
        assert pr["state"] == "done" and pr["receipt_found"] and pr["summary"] == "通用CDP自测通过", pr

        # CREATE_NO_WINDOW：捕获 subprocess.run 的 creationflags
        import workbench.adapters.cdp as wa
        orig_run = wa.subprocess.run
        captured = {}

        def spy_run(*args, **kwargs):
            captured["flags"] = kwargs.get("creationflags")
            captured["argv"] = args[0] if args else kwargs.get("args")
            return orig_run(*args, **kwargs)

        wa.subprocess.run = spy_run
        try:
            ad.probe_busy()
        finally:
            wa.subprocess.run = orig_run
        assert captured["flags"] == getattr(subprocess, "CREATE_NO_WINDOW", 0), captured
        assert captured["argv"][1] == mock_driver, captured["argv"]

        # 超长正文落盘：阈值 40，正文必落盘
        prev_wb = os.environ.get("WOEK_WB_DATA")
        os.environ["WOEK_WB_DATA"] = d
        ad2 = GenericCdpAdapter(profile=prof, node=node, driver=mock_driver, offload_threshold=40)
        send2 = ad2.send({"id": "T-LONG", "attempt_no": 1, "title": "超长", "dispatch_id": "D-L",
                          "brief": "很长的说明" * 30, "acceptance": ["a"]}, "⟨wb:long1234⟩")
        assert send2["ok"] and send2["offloaded_path"] and os.path.isfile(send2["offloaded_path"]), send2
        with open(send2["offloaded_path"], encoding="utf-8") as f:
            assert "很长的说明" in f.read()
        if prev_wb is None:
            os.environ.pop("WOEK_WB_DATA", None)
        else:
            os.environ["WOEK_WB_DATA"] = prev_wb

        # busy 拒发：driver 返回 status=busy
        os.environ["WB_MOCK_SEND_JSON"] = json.dumps(
            {"ok": False, "status": "busy", "reason": "target-generating"})
        bs = ad.send({"id": "T-B", "attempt_no": 1, "title": "busy", "dispatch_id": "D-B",
                      "acceptance": ["a"]}, "⟨wb:busy1234⟩")
        assert bs["ok"] is False and bs["status"] == "busy" and "target_busy" in bs["error"], bs

        # 所有命令确实都下到了 driver
        with open(log_file, encoding="utf-8") as f:
            called = [ln.strip() for ln in f if ln.strip()]
        for c in ("probe", "state", "send", "poll", "inspect"):
            assert c in called, (c, called)
    finally:
        srv.shutdown()
        for k in env_keys:
            if saved[k] is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = saved[k]

    # ---- C) 真实 9223 inspect 只读（不发消息）----
    info = "profile(dict/inline/file/bad) ok; mock driver 5 cmds ok; CREATE_NO_WINDOW ok; offload ok; busy reject ok"
    real = GenericCdpAdapter(profile=prof, node=node)
    try:
        ins2 = real.inspect()
        if ins2.get("ok"):
            dkeys = ("editor", "send_btn", "stop_btn", "busy", "user_msg", "agent_msg",
                     "session_title", "sidebar_item")
            assert all(k in ins2.get("draft", {}) for k in dkeys), ins2.get("draft", {}).keys()
            info += "; real 9223 inspect ok draft_keys=%d" % len(ins2["draft"])
        else:
            info += "; real 9223 inspect unavailable: %s" % str(ins2.get("error"))[:60]
    except Exception as e:
        info += "; real 9223 inspect raised %s" % type(e).__name__
    return info


# --------------------------------------------------------------------------- 18
_MOCK_MCP_SERVER_SRC = r'''# -*- coding: utf-8 -*-
import sys, json
sys.stdout.reconfigure(encoding="utf-8")
TOOLS = [
  {"name":"submit_task","description":"接收工作台任务并返回回执",
   "inputSchema":{"type":"object","properties":{"prompt":{"type":"string"},"dispatch_id":{"type":"string"}},"required":["prompt"]}},
  {"name":"echo","description":"原样回显","inputSchema":{"type":"object","properties":{"text":{"type":"string"}}}},
]
def reply(mid, result):
    sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":result}, ensure_ascii=False) + "\n")
    sys.stdout.flush()
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        m = json.loads(line)
    except Exception:
        continue
    method, mid = m.get("method"), m.get("id")
    if method == "initialize":
        reply(mid, {"protocolVersion":"2024-11-05","capabilities":{"tools":{}},
                    "serverInfo":{"name":"mock-mcp-stdio","version":"0.1"}})
    elif method == "notifications/initialized":
        continue
    elif method == "ping":
        reply(mid, {})
    elif method == "tools/list":
        reply(mid, {"tools":TOOLS})
    elif method == "tools/call":
        p = m.get("params") or {}
        name = p.get("name")
        args = p.get("arguments") or {}
        if name == "submit_task":
            text = ("已收到任务并异步执行。\n---WORKBENCH-RECEIPT---\n"
                    "task_id: T-MCP-TEST\nstatus: done\nartifacts: D:/mock-mcp.txt\n"
                    "verify: MCP stdio 全流程自测通过\n---END-RECEIPT---\n"
                    "# 派活摘要\n" + str(args.get("prompt") or "")[:200])
            reply(mid, {"content":[{"type":"text","text":text}],"isError":False})
        elif name == "echo":
            reply(mid, {"content":[{"type":"text","text":str(args.get("text") or "")}]})
        else:
            reply(mid, {"content":[{"type":"text","text":"unknown tool"}],"isError":True})
    elif mid is not None:
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,
            "error":{"code":-32601,"message":"method not found"}}, ensure_ascii=False) + "\n")
        sys.stdout.flush()
'''


def test_generic_mcp_adapter():
    """T-20261222-006：wb_mcp_client 双传输 + GenericMcpAdapter 异步全流程（mock stdio/HTTP，不发真消息）。"""
    import subprocess as _sp
    from wb_mcp_client import make_stdio_client, make_http_client
    from wb_adapters import GenericMcpAdapter

    d = mk_tmp()
    server = os.path.join(d, "mock_mcp_server.py")
    with open(server, "w", encoding="utf-8") as f:
        f.write(_MOCK_MCP_SERVER_SRC)

    # ---- A) stdio 客户端：握手 + 三方法 ----
    c = make_stdio_client(sys.executable, args=[server], timeout_s=8)
    try:
        init = c.initialize()
        assert init.get("serverInfo", {}).get("name") == "mock-mcp-stdio", init
        tools = c.list_tools()
        assert [t["name"] for t in tools] == ["submit_task", "echo"], tools
        r = c.call_tool("submit_task", {"prompt": "hi", "dispatch_id": "D1"})
        assert r["is_error"] is False and "WORKBENCH-RECEIPT" in r["text"], r
        assert c.ping() is True
    finally:
        c.close()

    # ---- B) HTTP 传输（JSON 响应，复用 mock server）+ 自定义 headers ----
    seen_headers = {}

    def h(method, path, body, headers):
        if method != "POST":
            return 404, {"error": "not found"}
        seen_headers.update(headers)
        m = body or {}
        mid = m.get("id")
        mn = m.get("method")
        if mn == "initialize":
            res = {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                   "serverInfo": {"name": "mock-mcp-http", "version": "0.1"}}
        elif mn == "tools/list":
            res = {"tools": [{"name": "submit_task", "description": "接活",
                              "inputSchema": {"type": "object"}}]}
        elif mn == "tools/call":
            res = {"content": [{"type": "text", "text": receipt_text(
                "T-HTTP", "D:/h.txt", "HTTP OK")}]}
        else:
            res = {}
        return 200, {"jsonrpc": "2.0", "id": mid, "result": res}

    srv, base = _start_mock_coord_server(h)
    try:
        hc = make_http_client(base + "/mcp", headers={"X-Test": "1"}, timeout_s=5)
        hi = hc.initialize()
        assert hi["serverInfo"]["name"] == "mock-mcp-http", hi
        ht = hc.list_tools()
        assert [t["name"] for t in ht] == ["submit_task"], ht
        hr = hc.call_tool("submit_task", {"prompt": "hi"})
        assert "WORKBENCH-RECEIPT" in hr["text"], hr
        assert seen_headers.get("X-Test") == "1", seen_headers
        hc.close()
    finally:
        srv.shutdown()

    # ---- C) CREATE_NO_WINDOW：捕获 Popen creationflags ----
    import wb_mcp_client as _wmc
    orig_popen = _sp.Popen
    captured = {}

    def spy_popen(argv, **kw):
        captured["flags"] = kw.get("creationflags")
        captured["argv"] = argv
        return orig_popen(argv, **kw)

    _wmc.subprocess.Popen = spy_popen
    try:
        c2 = make_stdio_client(sys.executable, args=[server], timeout_s=5)
        c2.initialize()
        c2.close()
    finally:
        _wmc.subprocess.Popen = orig_popen
    assert captured["flags"] == getattr(_sp, "CREATE_NO_WINDOW", 0), captured
    assert captured["argv"][1] == server, captured

    # ---- D) GenericMcpAdapter：list_tools / health / 异步 send / probe_busy / poll ----
    ad = GenericMcpAdapter(
        transport="stdio", command=sys.executable, args=[server],
        tool_name="submit_task", prompt_arg="prompt", extra_args={"dispatch_id": "D1"}, timeout_s=8)
    lt = ad.list_tools()
    assert lt["ok"] and lt["tool_found"] and [t["name"] for t in lt["tools"]] == ["submit_task", "echo"], lt
    hh = ad.health()
    assert hh["ok"] and hh["tool_schema"] and hh["server_info"]["name"] == "mock-mcp-stdio", hh
    task = {"id": "T-MCP-001", "attempt_no": 1, "title": "MCP 异步派活", "dispatch_id": "D-MCP-001",
            "brief": "test", "acceptance": ["a"], "assignee": "generic-mcp"}
    s = ad.send(task, "⟨wb:mcp1234⟩")
    assert s["ok"] and s["status"] == "dispatched" and s["async"] is True, s
    busy_observed = ad.probe_busy()
    cur = ad.cursor()
    assert cur.startswith("mcp|"), cur
    pr = {"state": "running"}
    deadline = time.time() + 8
    while time.time() < deadline:
        pr = ad.poll("D-MCP-001", cur, "⟨wb:mcp1234⟩")
        if pr["state"] != "running":
            break
        time.sleep(0.2)
    assert pr["state"] == "done" and pr["receipt_found"] and pr["summary"] == "MCP stdio 全流程自测通过", pr
    assert pr["evidence"] == ["D:/mock-mcp.txt"], pr

    # 错误路径：tool isError → error
    ad2 = GenericMcpAdapter(
        transport="stdio", command=sys.executable, args=[server],
        tool_name="no_such_tool", timeout_s=8)
    s2 = ad2.send({"id": "T-MCP-ERR", "dispatch_id": "D-MCP-ERR", "title": "x", "attempt_no": 1}, "⟨wb:e⟩")
    assert s2["ok"]  # 异步派发本身成功
    deadline = time.time() + 8
    pe = {"state": "running"}
    while time.time() < deadline:
        pe = ad2.poll("D-MCP-ERR", "mcp|0|0|generic-mcp", "⟨wb:e⟩")
        if pe["state"] != "running":
            break
        time.sleep(0.2)
    assert pe["state"] == "error", pe

    info = ("stdio handshake+3 methods ok; HTTP JSON+custom headers ok; CREATE_NO_WINDOW ok; "
            "adapter list_tools/health/async send/poll(done+error) ok; busy_observed=%s" % busy_observed)
    return info


# --------------------------------------------------------------------------- 19
def test_dynamic_agent_registry():
    """T-20261222-007：agents.json 动态注册表 + CDP/MCP 双模接入探测 + 动态派发与删除清理。"""
    from wb_adapters import GenericCdpAdapter, GenericMcpAdapter
    from wb_coordinators import build_plan_system_prompt

    d = mk_tmp()
    mock = MockAdapter("agent-3")
    adapters = {
        "agent-3": mock,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
    }
    core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
    srv = build_server(core, "127.0.0.1", 0)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def req(method, path, body=None):
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        r = urllib.request.Request(base + path, data=data, method=method,
                                   headers={"Content-Type": "application/json; charset=utf-8"})
        try:
            with urllib.request.urlopen(r, timeout=15) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw.strip() else None
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", errors="replace")
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw}

    mcp_script = os.path.join(d, "mock_mcp_server.py")
    with open(mcp_script, "w", encoding="utf-8") as f:
        f.write(_MOCK_MCP_SERVER_SRC)
    cdp_driver = os.path.join(d, "mock_cdp_driver.mjs")
    with open(cdp_driver, "w", encoding="utf-8") as f:
        f.write(
            "const out = {ok:true, title:'MockCdp', counts:{editors:1,buttons:2,containers:1},"
            "draft:{editor:['div[contenteditable]'],send_btn:['#send'],stop_btn:[],busy:[],"
            "user_msg:[],agent_msg:[],session_title:[],sidebar_item:[]}};\n"
            "process.stdout.write(JSON.stringify(out) + '\\n');\n"
        )
    apath = os.path.join(d, "agents.json")

    def disk_agents():
        with open(apath, encoding="utf-8") as f:
            return json.load(f)["agents"]

    try:
        # 1) 初始化：agents.json 落盘内置三泳道
        assert os.path.isfile(apath), "agents.json not created"
        assert [a["id"] for a in disk_agents()] == ["agent-1", "agent-2", "agent-3"]
        assert all(a["builtin"] and a["mode"] == "builtin" for a in disk_agents())
        code, la = req("GET", "/api/agents")
        assert code == 200 and [a["id"] for a in la["agents"]] == ["agent-1", "agent-2", "agent-3"], (code, la)
        assert la["agents"][0]["mode"] == "builtin" and la["agents"][0]["builtin"] is True

        # 2) 校验：ID 格式 / mode 合法性 / 重复 ID / mcp 必填
        code, _ = req("POST", "/api/agents", {"id": "Bad ID!", "mode": "mcp", "config": {"command": "x"}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "a1", "mode": "builtin", "config": {}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "mcp-agent", "mode": "mcp", "config": {"transport": "http"}})
        assert code == 400
        code, _ = req("POST", "/api/agents", {"id": "agent-1", "mode": "cdp", "config": {}})
        assert code == 409

        # 3) 预探测（未落盘）：MCP → 工具列表 + 入参字段
        code, pr = req("POST", "/api/agents/probe", {"mode": "mcp", "config": {
            "transport": "stdio", "command": sys.executable, "args": [mcp_script],
            "tool_name": "submit_task"}})
        assert code == 200 and pr["ok"] is True and pr["tool_count"] == 2, (code, pr)
        tmap = {t["name"]: t for t in pr["tools"]}
        assert "submit_task" in tmap and any(f["name"] == "prompt" for f in tmap["submit_task"]["input_fields"]), tmap
        assert [a["id"] for a in disk_agents()] == ["agent-1", "agent-2", "agent-3"], "probe must not persist"

        # 4) 预探测（未落盘）：CDP → 候选选择器草案
        code, pc = req("POST", "/api/agents/probe", {"mode": "cdp", "config": {
            "cdp": "http://127.0.0.1:9", "driver": cdp_driver,
            "profile": {"target_include": ["Mock"]}}})
        assert code == 200 and pc["ok"] is True and pc["draft"].get("editor") == ["div[contenteditable]"], (code, pc)

        # 5) 动态新增 MCP Agent（敏感 header 脱敏）
        code, ma = req("POST", "/api/agents", {
            "id": "mcp-agent", "name": "MCP 测试执行者", "mode": "mcp",
            "config": {"transport": "stdio", "command": sys.executable, "args": [mcp_script],
                       "tool_name": "submit_task", "prompt_arg": "prompt",
                       "headers": {"Authorization": "Bearer secret-xyz", "X-Trace": "1"}}})
        assert code == 201 and ma["id"] == "mcp-agent" and ma["mode"] == "mcp" and ma["builtin"] is False, (code, ma)
        assert ma["config"]["headers"]["Authorization"] == "***" and ma["config"]["headers"]["X-Trace"] == "1", ma
        assert "mcp-agent" in core.allowed_assignees() and isinstance(core.adapters["mcp-agent"], GenericMcpAdapter)
        assert "mcp-agent" in [a["id"] for a in disk_agents()]

        # 6) 动态新增 CDP Agent + PUT 编辑
        code, ca = req("POST", "/api/agents", {
            "id": "cdp-agent", "name": "CDP 测试执行者", "mode": "cdp",
            "config": {"cdp": "http://127.0.0.1:9", "driver": cdp_driver,
                       "profile": {"target_include": ["Mock"]}}})
        assert code == 201 and ca["mode"] == "cdp", (code, ca)
        assert isinstance(core.adapters["cdp-agent"], GenericCdpAdapter)
        code, ua = req("PUT", "/api/agents/cdp-agent", {"name": "CDP 改名"})
        assert code == 200 and ua["name"] == "CDP 改名" and ua["mode"] == "cdp", (code, ua)

        # 7) board 返回 mode / builtin / 脱敏 config
        code, board = req("GET", "/api/board")
        assert code == 200, code
        assert board["agents"]["mcp-agent"]["mode"] == "mcp" and board["agents"]["mcp-agent"]["builtin"] is False
        assert board["agents"]["mcp-agent"]["config"]["headers"]["Authorization"] == "***"
        assert board["agents"]["cdp-agent"]["mode"] == "cdp"
        assert board["agents"]["agent-3"]["mode"] == "builtin" and board["agents"]["agent-3"]["builtin"] is True

        # 8) 动态任务创建 → 派发 → 轮询回执（MCP 异步适配器）
        code, t = req("POST", "/api/tasks", {"title": "动态 MCP 任务", "brief": "mcp dispatch",
                                             "acceptance": ["收到回执"], "assignee": "mcp-agent"})
        assert code == 201 and t["status"] == "queued", (code, t)
        tid = t["id"]
        deadline = time.time() + 12
        tt = t
        while time.time() < deadline:
            core.tick()
            code, tt = req("GET", "/api/tasks/" + tid)
            if tt.get("status") in ("needs_review", "failed"):
                break
            time.sleep(0.08)
        assert tt["status"] == "needs_review", tt
        att = tt["attempts"][-1]
        assert att["result"] and att["result"].get("receipt_found") is True, att
        assert att["result"].get("summary") == "MCP stdio 全流程自测通过", att
        code, rv = req("POST", "/api/review/" + tid, {"decision": "accept", "notes": "ok"})
        assert code == 200 and rv["task"]["status"] == "done", (code, rv)

        # 9) 方案草案校验动态读取执行者集合
        code, plan = req("POST", "/api/plans/request", {"goal": "dynamic plan", "tasks": [
            {"temp_id": "t1", "title": "动态执行者", "acceptance": ["a"], "assignee": "mcp-agent"}]})
        assert code == 200 and plan["state"] == "proposed", (code, plan)
        code, plan2 = req("POST", "/api/plans/request", {"goal": "ghost plan", "tasks": [
            {"temp_id": "t1", "title": "未知执行者", "acceptance": ["a"], "assignee": "ghost-agent"}]})
        assert code == 200 and plan2["state"] == "invalid", (code, plan2)

        # 10) PLAN_SYSTEM_PROMPT 动态列出当前可用执行者
        prompt = build_plan_system_prompt({
            "constraints": {"assignees": ["agent-1", "mcp-agent", ""]},
            "board": {"agents": {"agent-1": {"name": "Agent-1 · WorkBuddy"},
                                 "mcp-agent": {"name": "MCP 测试执行者"}}},
        })
        assert '"mcp-agent"(MCP 测试执行者)' in prompt and '"agent-1"(Agent-1 · WorkBuddy)' in prompt, prompt
        assert "mcp-agent" in core._dynamic_constraints()["assignees"]

        # 11) 给内置占位泳道 shuzi 绑定 cdp 模式，再切回 builtin
        code, bs = req("PUT", "/api/agents/agent-2", {
            "mode": "cdp", "config": {"cdp": "http://127.0.0.1:9", "driver": cdp_driver,
                                      "profile": {"target_include": ["Mock"]}}})
        assert code == 200 and bs["mode"] == "cdp" and bs["builtin"] is True, (code, bs)
        assert isinstance(core.adapters["agent-2"], GenericCdpAdapter)
        code, bs2 = req("PUT", "/api/agents/agent-2", {"mode": "builtin"})
        assert code == 200 and bs2["mode"] == "builtin" and bs2["builtin"] is True, (code, bs2)
        assert isinstance(core.adapters["agent-2"], UnimplementedAdapter)

        # 12) 禁止删除内置泳道
        code, de = req("DELETE", "/api/agents/agent-2")
        assert code in (400, 403), (code, de)

        # 13) 删除自定义 Agent：适配器清理 + agents.json 落盘 + 任务校验失效
        code, dl = req("DELETE", "/api/agents/mcp-agent")
        assert code == 200 and dl.get("deleted") is True, (code, dl)
        assert "mcp-agent" not in core.allowed_assignees() and "mcp-agent" not in core.adapters
        assert "mcp-agent" not in [a["id"] for a in disk_agents()]
        code, de2 = req("POST", "/api/tasks", {"title": "x", "acceptance": ["a"], "assignee": "mcp-agent"})
        assert code == 400, (code, de2)
        code, dl2 = req("DELETE", "/api/agents/cdp-agent")
        assert code == 200, (code, dl2)
        code, dl3 = req("DELETE", "/api/agents/cdp-agent")
        assert code == 404, (code, dl3)

        # 14) 内置泳道行为不受影响
        code, t2 = req("POST", "/api/tasks", {"title": "内置 wuer 任务", "acceptance": ["a"], "assignee": "agent-3"})
        assert code == 201 and t2["assignee"] == "agent-3" and t2["status"] == "queued", (code, t2)
        req("PATCH", "/api/tasks/" + t2["id"], {"action": "cancel"})
    finally:
        try:
            srv.shutdown()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass
    return ("agents.json builtin3 + dynamic mcp/cdp create/update/delete; probe cdp inspect + mcp tools/input_fields; "
            "board mode/builtin/masked; dynamic task dispatch→needs_review receipt; plan validation dynamic; "
            "prompt dynamic; builtin shuzi bind cdp→builtin; builtin delete forbidden")

def test_generic_cli_adapter():
    """T-20261223-011：GenericCliAdapter（CLI 三模式异步执行 / probe_cli / mode=cli 注册探测 / 报错路径 / CREATE_NO_WINDOW）。"""
    import inspect as _inspect
    from wb_adapters import GenericCliAdapter

    d = mk_tmp()
    mock_cli = os.path.join(d, "mock_cli.py")
    log_path = os.path.join(d, "cli_calls.jsonl")
    with open(mock_cli, "w", encoding="utf-8") as f:
        f.write(
            "import sys, json, os, time, re\n"
            "args = sys.argv[1:]\n"
            "if '--version' in args:\n"
            "    print('mock-cli 1.2.3'); sys.exit(0)\n"
            "if '--fail' in args:\n"
            "    sys.stderr.write('boom-stderr\\n'); sys.exit(3)\n"
            "if '--sleep' in args:\n"
            "    time.sleep(float(args[args.index('--sleep') + 1]))\n"
            "stdin_data = sys.stdin.read() if '--read-stdin' in args else ''\n"
            "prompt_arg = args[args.index('--prompt') + 1] if '--prompt' in args else ''\n"
            "brief_file = args[args.index('--brief') + 1] if '--brief' in args else ''\n"
            "brief_content = ''\n"
            "if brief_file:\n"
            "    try:\n"
            "        with open(brief_file, encoding='utf-8') as bf: brief_content = bf.read()\n"
            "    except Exception as e: brief_content = 'ERR:' + str(e)\n"
            "log = os.environ.get('MOCK_CLI_LOG')\n"
            "if log:\n"
            "    with open(log, 'a', encoding='utf-8') as lf:\n"
            "        lf.write(json.dumps({'stdin_len': len(stdin_data), 'prompt_arg': prompt_arg, 'brief_file': brief_file, 'brief_len': len(brief_content), 'argv': args}, ensure_ascii=False) + '\\n')\n"
            "text = stdin_data or prompt_arg or brief_content\n"
            "m = re.search(r'task_id:\\s*(\\S+)', text) or re.search(r'任务\\s+(T-[0-9A-Za-z-]+)', text)\n"
            "tid = m.group(1) if m else 'unknown'\n"
            "print('---WORKBENCH-RECEIPT---')\n"
            "print('task_id: ' + tid)\n"
            "print('status: done')\n"
            "print('artifacts: D:/a.txt')\n"
            "print('verify: mock-cli 验收通过 stdin=%d arg=%d file=%d' % (len(stdin_data), len(prompt_arg), len(brief_content)))\n"
            "print('---END-RECEIPT---')\n"
        )

    old_wb_data = os.environ.get("WOEK_WB_DATA")
    os.environ["WOEK_WB_DATA"] = d

    def _wait_poll(ad, dispatch_id, timeout=12.0):
        deadline = time.time() + timeout
        res = {"state": "running"}
        while time.time() < deadline:
            res = ad.poll(dispatch_id, "0", "⟨wb:t⟩")
            if res.get("state") != "running":
                break
            time.sleep(0.05)
        return res

    def _read_log():
        if not os.path.isfile(log_path):
            return []
        with open(log_path, "r", encoding="utf-8") as lf:
            return [json.loads(x) for x in lf.read().splitlines() if x.strip()]

    try:
        # ---------- A. 安全纪律：AST 校验 subprocess 调用无 shell 参数且全部带 CREATE_NO_WINDOW ----------
        import ast as _ast
        import textwrap as _textwrap
        src = _inspect.getsource(GenericCliAdapter)
        cls_node = _ast.parse(_textwrap.dedent(src)).body[0]
        sub_calls = []
        for node in _ast.walk(cls_node):
            if isinstance(node, _ast.Call) and isinstance(node.func, _ast.Attribute) \
                    and isinstance(node.func.value, _ast.Name) and node.func.value.id == "subprocess":
                kw = {k.arg: k.value for k in node.keywords if k.arg}
                assert "shell" not in kw, "GenericCliAdapter must not pass shell kwarg: %s" % _ast.unparse(node)
                assert "creationflags" in kw and "CREATE_NO_WINDOW" in _ast.unparse(kw["creationflags"]), \
                    "subprocess call missing CREATE_NO_WINDOW: %s" % _ast.unparse(node)
                sub_calls.append(node.func.attr)
        assert sub_calls.count("Popen") >= 1 and sub_calls.count("run") >= 1, sub_calls

        # ---------- B. health / probe_cli 直接单测 ----------
        ad_bad = GenericCliAdapter(command="definitely-no-such-cli-xyz-009", id="cli-bad")
        hb = ad_bad.health()
        assert hb["ok"] is False and hb["resolved_command"] is None and "command not found" in hb["detail"], hb
        pb = ad_bad.probe_cli()
        assert pb["ok"] is False and pb["resolved_command"] is None and "command not found" in pb["error"], pb

        ad = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--read-stdin"],
                               prompt_mode="stdin", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-unit",
                               version_args=[mock_cli, "--version"])
        h = ad.health()
        assert h["ok"] is True and h["resolved_command"] == sys.executable and "prompt_mode=stdin" in h["detail"], h
        pr = ad.probe_cli()
        assert pr["ok"] is True and pr["returncode"] == 0 and pr["resolved_command"] == sys.executable, pr
        assert "mock-cli 1.2.3" in pr["version_output"], pr
        ad_badver = GenericCliAdapter(command=sys.executable, args=[mock_cli], version_args=[mock_cli, "--fail"], id="cli-badver")
        pbv = ad_badver.probe_cli()
        assert pbv["ok"] is False and pbv["returncode"] == 3 and "boom-stderr" in pbv["version_output"], pbv
        ad_badcwd = GenericCliAdapter(command=sys.executable, args=[mock_cli], cwd=os.path.join(d, "no_such_dir"), id="cli-cwd")
        hc = ad_badcwd.health()
        assert hc["ok"] is False and "cwd not a directory" in hc["detail"], hc

        # ---------- C. 三模式异步 send + poll ----------
        base_task = {"id": "T-CLI-1", "attempt_no": 1, "title": "CLI 测试任务", "brief": "clitest brief 正文",
                     "acceptance": ["收到回执"], "dispatch_id": "d-cli-stdin"}
        r = ad.send(base_task, "⟨wb:t1⟩")
        assert r["ok"] is True and r["async"] is True and r["prompt_mode"] == "stdin", r
        p = _wait_poll(ad, "d-cli-stdin")
        assert p["state"] == "done" and p["receipt_found"] is True and p["matched_by"] == "cli_async_exec", p
        assert "验收通过" in p["summary"] and p["evidence"] == ["D:/a.txt"] and "---WORKBENCH-RECEIPT---" in p["raw_reply"], p
        calls = _read_log()
        assert calls and calls[-1]["stdin_len"] > 50 and calls[-1]["prompt_arg"] == "" and calls[-1]["brief_len"] == 0, calls[-1]

        ad_arg = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--prompt", "{prompt}", "--tid", "{task_id}"],
                                   prompt_mode="arg", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-arg")
        t_arg = dict(base_task, dispatch_id="d-cli-arg")
        r2 = ad_arg.send(t_arg, "⟨wb:t2⟩")
        assert r2["ok"] is True and r2["prompt_mode"] == "arg", r2
        p2 = _wait_poll(ad_arg, "d-cli-arg")
        assert p2["state"] == "done" and p2["receipt_found"] is True and "验收通过" in p2["summary"], p2
        calls = _read_log()
        assert calls[-1]["stdin_len"] == 0 and "CLI 测试任务" in calls[-1]["prompt_arg"] and "T-CLI-1" in calls[-1]["argv"], calls[-1]

        # arg 模式超长正文 → 落盘 dispatch-briefs/T-CLI-1-r1-cli.md + 短提示兜底
        ad_short = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--prompt", "{prompt}"],
                                     prompt_mode="arg", env={"MOCK_CLI_LOG": log_path},
                                     timeout_s=20, offload_threshold=50, id="cli-arg-short")
        t_long = dict(base_task, dispatch_id="d-cli-arg-long", brief="超长正文 " + ("细节 " * 200))
        ad_short.send(t_long, "⟨wb:t3⟩")
        p3 = _wait_poll(ad_short, "d-cli-arg-long")
        assert p3["state"] == "done", p3
        calls = _read_log()
        brief_path = os.path.join(d, "dispatch-briefs", "T-CLI-1-r1-cli.md")
        assert os.path.isfile(brief_path), "brief file not written: %s" % brief_path
        with open(brief_path, "r", encoding="utf-8") as bf:
            brief_text = bf.read()
        assert "超长正文" in brief_text and "验收标准" in brief_text, brief_text[:120]
        assert len(calls[-1]["prompt_arg"]) < 400 and "已保存到" in calls[-1]["prompt_arg"] and brief_path in calls[-1]["prompt_arg"], calls[-1]["prompt_arg"]

        # file 模式 + {brief_file} / {task_id} 占位符
        ad_file = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--brief", "{brief_file}", "--tid", "{task_id}"],
                                    prompt_mode="file", env={"MOCK_CLI_LOG": log_path}, timeout_s=20, id="cli-file")
        t_file = dict(base_task, id="T-CLI-FILE", attempt_no=2, dispatch_id="d-cli-file")
        r4 = ad_file.send(t_file, "⟨wb:t4⟩")
        assert r4["ok"] is True and r4["prompt_mode"] == "file", r4
        p4 = _wait_poll(ad_file, "d-cli-file")
        assert p4["state"] == "done" and p4["receipt_found"] is True, p4
        calls = _read_log()
        file2 = os.path.join(d, "dispatch-briefs", "T-CLI-FILE-r2-cli.md")
        assert os.path.isfile(file2), file2
        assert calls[-1]["brief_file"] == file2 and calls[-1]["brief_len"] > 50 and "T-CLI-FILE" in calls[-1]["argv"], calls[-1]

        # ---------- D. 错误路径：非零退出码 / 超时 / 后台 busy ----------
        ad_fail = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--fail"],
                                    prompt_mode="stdin", timeout_s=10, id="cli-fail")
        ad_fail.send(dict(base_task, dispatch_id="d-cli-fail"), "⟨wb:t5⟩")
        pf = _wait_poll(ad_fail, "d-cli-fail")
        assert pf["state"] == "error" and pf.get("returncode") == 3, pf
        assert "cli exited with code 3" in pf["detail"] and "boom-stderr" in pf["detail"], pf
        assert "boom-stderr" in (pf.get("stderr_tail") or ""), pf

        ad_to = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--sleep", "5"],
                                  prompt_mode="stdin", timeout_s=0.5, id="cli-timeout")
        ad_to.send(dict(base_task, dispatch_id="d-cli-to"), "⟨wb:t6⟩")
        pt = _wait_poll(ad_to, "d-cli-to", timeout=8.0)
        assert pt["state"] == "error" and "timeout" in pt["detail"], pt

        ad_busy = GenericCliAdapter(command=sys.executable, args=[mock_cli, "--sleep", "0.8", "--read-stdin"],
                                    prompt_mode="stdin", timeout_s=10, id="cli-busy")
        assert ad_busy.probe_busy() is False
        ad_busy.send(dict(base_task, dispatch_id="d-cli-busy"), "⟨wb:t7⟩")
        deadline = time.time() + 3
        saw_busy = False
        while time.time() < deadline:
            if ad_busy.probe_busy():
                saw_busy = True
                break
            time.sleep(0.03)
        assert saw_busy is True, "probe_busy did not turn true during in-flight cli"
        pb2 = _wait_poll(ad_busy, "d-cli-busy", timeout=10)
        assert pb2["state"] == "done", pb2
        assert ad_busy.probe_busy() is False, "probe_busy should be false after done"
        assert ad_busy.cursor().startswith("cli|"), ad_busy.cursor()
        ad_busy.close()

        # ---------- E. 动态注册表 / API：mode=cli 注册、探测、脱敏、内置槽位绑定、删除清理 ----------
        mock = MockAdapter("agent-3")
        adapters = {
            "agent-3": mock,
            "agent-1": UnimplementedAdapter("agent-1", "Agent-1 · WorkBuddy", "workbuddy-cdp:9223"),
            "agent-2": UnimplementedAdapter("agent-2", "Agent-2 · QwenWork", "qwenwork-cdp:9222"),
        }
        core = Core(data_dir=d, adapters=adapters, poll_interval_s=0)
        srv = build_server(core, "127.0.0.1", 0)
        base = "http://127.0.0.1:%d" % srv.server_address[1]
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

        def req(method, path, body=None):
            data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
            rq = urllib.request.Request(base + path, data=data, method=method,
                                        headers={"Content-Type": "application/json; charset=utf-8"})
            try:
                with urllib.request.urlopen(rq, timeout=15) as resp:
                    raw = resp.read().decode("utf-8")
                    return resp.status, json.loads(raw) if raw.strip() else None
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8", errors="replace")
                try:
                    return e.code, json.loads(raw)
                except Exception:
                    return e.code, {"raw": raw}

        try:
            apath = os.path.join(d, "agents.json")

            def disk_agents():
                with open(apath, encoding="utf-8") as f:
                    return json.load(f)["agents"]

            # 预探测（不落盘）
            code, prc = req("POST", "/api/agents/probe", {"mode": "cli", "config": {
                "command": sys.executable, "args": [mock_cli], "version_args": [mock_cli, "--version"]}})
            assert code == 200 and prc["ok"] is True and prc["mode"] == "cli", (code, prc)
            assert prc["resolved_command"] == sys.executable and prc["returncode"] == 0, prc
            assert "mock-cli 1.2.3" in prc["version_output"], prc
            assert [a["id"] for a in disk_agents()] == ["agent-1", "agent-2", "agent-3"], "probe must not persist"
            code, prbad = req("POST", "/api/agents/probe", {"mode": "cli", "config": {"command": "no-such-cli-abc-999"}})
            assert code == 200 and prbad["ok"] is False and "command not found" in prbad["error"], (code, prbad)
            # 校验：缺 command / 非法 prompt_mode / 非法 args → 400
            code, _ = req("POST", "/api/agents", {"id": "cli-bad1", "mode": "cli", "config": {}})
            assert code == 400, code
            code, _ = req("POST", "/api/agents", {"id": "cli-bad2", "mode": "cli", "config": {
                "command": sys.executable, "prompt_mode": "weird"}})
            assert code == 400, code
            code, _ = req("POST", "/api/agents", {"id": "cli-bad3", "mode": "cli", "config": {
                "command": sys.executable, "args": "not-a-list"}})
            assert code == 400, code

            # 新增 mode=cli Agent（env 敏感键脱敏）
            code, ca = req("POST", "/api/agents", {
                "id": "cli-agent", "name": "CLI 测试执行者", "mode": "cli",
                "config": {"command": sys.executable, "args": [mock_cli, "--read-stdin"],
                           "prompt_mode": "stdin",
                           "env": {"MOCK_CLI_LOG": log_path, "API_TOKEN": "secret-xyz", "PLAIN": "1"},
                           "timeout_s": 20, "offload_threshold": 5000}})
            assert code == 201 and ca["id"] == "cli-agent" and ca["mode"] == "cli" and ca["builtin"] is False, (code, ca)
            assert ca["config"]["env"]["API_TOKEN"] == "***" and ca["config"]["env"]["PLAIN"] == "1", ca
            assert ca["config"]["env"]["MOCK_CLI_LOG"] == log_path, ca
            assert isinstance(core.adapters["cli-agent"], GenericCliAdapter), type(core.adapters["cli-agent"])
            assert "cli-agent" in core.allowed_assignees()
            da = {a["id"]: a for a in disk_agents()}
            assert "cli-agent" in da and da["cli-agent"]["mode"] == "cli", da.keys()

            # GET /api/agents + board health
            code, la = req("GET", "/api/agents")
            assert code == 200 and any(a["id"] == "cli-agent" and a["mode"] == "cli" for a in la["agents"]), (code, la)
            code, brd = req("GET", "/api/board")
            assert code == 200 and brd["agents"]["cli-agent"]["mode"] == "cli"
            assert brd["agents"]["cli-agent"]["online"] is True, brd["agents"]["cli-agent"]
            assert brd["agents"]["cli-agent"]["health"]["resolved_command"] == sys.executable, brd["agents"]["cli-agent"]["health"]

            # PUT 编辑 cli-agent
            code, ua = req("PUT", "/api/agents/cli-agent", {"name": "CLI 改名"})
            assert code == 200 and ua["name"] == "CLI 改名" and ua["mode"] == "cli", (code, ua)
            code, ua2 = req("PUT", "/api/agents/cli-agent", {"config": {
                "command": sys.executable, "args": [mock_cli, "--prompt", "{prompt}"], "prompt_mode": "arg",
                "env": {"MOCK_CLI_LOG": log_path}, "timeout_s": 20}})
            assert code == 200 and ua2["mode"] == "cli" and isinstance(core.adapters["cli-agent"], GenericCliAdapter), (code, ua2)

            # 内置占位泳道 shuzi 绑定 cli 模式 → 还原 builtin
            code, su = req("PUT", "/api/agents/agent-2", {"mode": "cli", "config": {
                "command": sys.executable, "args": [mock_cli, "--read-stdin"],
                "env": {"MOCK_CLI_LOG": log_path}, "timeout_s": 20}})
            assert code == 200 and su["mode"] == "cli" and isinstance(core.adapters["agent-2"], GenericCliAdapter), (code, su)
            code, su2 = req("PUT", "/api/agents/agent-2", {"mode": "builtin", "config": {}})
            assert code == 200 and su2["mode"] == "builtin" and isinstance(core.adapters["agent-2"], UnimplementedAdapter), (code, su2)

            # 真实调度：cli-agent 任务 → tick 派发 → 异步 CLI → poll 回执 → needs_review
            core.set_review_mode({"mode": "rule", "max_auto_retries": 1})
            code, t = req("POST", "/api/tasks", {"title": "CLI 调度任务", "brief": "cli dispatch e2e",
                                                 "acceptance": ["收到回执"], "assignee": "cli-agent"})
            assert code == 201 and t["status"] == "queued", (code, t)
            tid = t["id"]
            core.tick()
            assert core.get_task(tid)["status"] == "running", core.get_task(tid)["status"]
            deadline = time.time() + 15
            tt = None
            while time.time() < deadline:
                core.tick()
                tt = core.get_task(tid)
                if tt["status"] == "needs_review":
                    break
                time.sleep(0.08)
            assert tt and tt["status"] == "needs_review", (tt or {}).get("status")
            last_att = tt["attempts"][-1]
            assert last_att["result"] and "验收通过" in (last_att["result"].get("summary") or ""), last_att["result"]
            code, _ = req("PATCH", "/api/tasks/%s" % tid, {"action": "cancel"})
            assert code == 200, code

            # DELETE 清理
            code, de = req("DELETE", "/api/agents/cli-agent")
            assert code == 200 and de.get("ok") is True, (code, de)
            assert "cli-agent" not in core.adapters and "cli-agent" not in [a["id"] for a in disk_agents()]
            code, la2 = req("GET", "/api/agents")
            assert code == 200 and all(a["id"] != "cli-agent" for a in la2["agents"]), la2
            return ("probe_cli ok; health ok/bad-cmd/bad-cwd ok; stdin/arg/file+offload async ok; "
                    "nonzero+timeout error ok; busy ok; CREATE_NO_WINDOW ok; mode=cli CRUD/probe/mask/builtin-slot/dispatch/delete ok")
        finally:
            try:
                srv.shutdown()
                srv.server_close()
            except Exception:
                pass
            try:
                core.close()
            except Exception:
                pass
    finally:
        if old_wb_data is None:
            os.environ.pop("WOEK_WB_DATA", None)
        else:
            os.environ["WOEK_WB_DATA"] = old_wb_data

def test_cli_presets_env_probe():
    """GET /api/agents/cli-presets：目标预设全覆盖 + 必需字段 + 已检出项 command 为真实存在路径 + 无 shell=True。"""
    import inspect as _inspect
    import shutil as _shutil
    d = mk_tmp()
    core = Core(data_dir=d, adapters={
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp"),
        "agent-3": UnimplementedAdapter("agent-3", "Agent-3", "cdp"),
    }, poll_interval_s=0)
    srv = build_server(core, "127.0.0.1", 0)
    base = "http://127.0.0.1:%d" % srv.server_address[1]
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    def req(method, path):
        r = urllib.request.Request(base + path, method=method)
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    try:
        code, body = req("GET", "/api/agents/cli-presets")
        assert code == 200 and isinstance(body.get("presets"), list), (code, body)
        presets = body["presets"]
        by_id = {p["id"]: p for p in presets}
        targets = ("agy", "workbuddy_intl", "workbuddy", "qwenwork", "qoder",
                   "doubaowork", "codebuddy", "claude", "codex", "gemini", "custom")
        for pid in targets:
            assert pid in by_id, "missing preset: %s" % pid
        required = ("id", "name", "installed", "command", "resolved_command",
                    "args", "prompt_mode", "version_args", "hint")
        installed_cnt = 0
        for pid, p in by_id.items():
            for k in required:
                assert k in p, "%s missing field %s" % (pid, k)
            assert isinstance(p["installed"], bool), pid
            assert isinstance(p["args"], list) and isinstance(p["version_args"], list), pid
            assert p["prompt_mode"] in ("stdin", "arg", "file"), (pid, p["prompt_mode"])
            if p["installed"]:
                installed_cnt += 1
                cmd = p["command"]
                assert cmd and (os.path.isfile(cmd) or _shutil.which(cmd)), (pid, cmd)
                assert p["resolved_command"] and os.path.isfile(p["resolved_command"]), (pid, p["resolved_command"])
                assert p["resolved_command"] == os.path.abspath(cmd), (pid, cmd, p["resolved_command"])
            else:
                assert p["resolved_command"] == "", (pid, p["resolved_command"])
        # 本机 t1 实测的关键入口应被自动检出
        assert by_id["codebuddy"]["installed"] and by_id["codebuddy"]["resolved_command"].lower().endswith("buddy.cmd"), by_id["codebuddy"]
        assert by_id["qwenwork"]["installed"] and by_id["qwenwork"]["resolved_command"].lower().endswith("qianwen.cmd"), by_id["qwenwork"]
        assert by_id["qoder"]["installed"], by_id["qoder"]
        assert by_id["workbuddy_intl"]["installed"] and os.path.isfile(by_id["workbuddy_intl"]["command"]), by_id["workbuddy_intl"]
        assert by_id["agy"]["installed"] and by_id["agy"]["resolved_command"].lower().endswith("language_server.exe"), by_id["agy"]
        # 未安装项如实标注 installed=false
        assert by_id["doubaowork"]["installed"] is False and by_id["doubaowork"]["command"] == "doubao", by_id["doubaowork"]
        assert by_id["custom"]["installed"] is False and by_id["custom"]["command"] == "", by_id["custom"]
        # 源码级纪律：get_cli_presets 纯文件存在性/which，无 subprocess 调用 / shell 关键字实参（AST 级，注释不算）
        import ast as _ast
        import textwrap as _tw
        src = "\n".join(_tw.dedent(_inspect.getsource(fn))
                        for fn in (Core.get_cli_presets, Core._cli_probe_first_file, Core._cli_probe_which))
        tree = _ast.parse(src)
        for node in _ast.walk(tree):
            if isinstance(node, _ast.Call):
                kw = {k.arg for k in node.keywords if k.arg}
                assert "shell" not in kw, "shell=True keyword found"
                fn = node.func
                name = fn.id if isinstance(fn, _ast.Name) else (fn.attr if isinstance(fn, _ast.Attribute) else "")
                assert name not in ("Popen", "run", "check_output", "call", "check_call"), "subprocess call found: %s" % name
                assert not (isinstance(fn, _ast.Attribute) and isinstance(fn.value, _ast.Name) and fn.value.id == "subprocess"), "subprocess.* found"
        return "cli-presets 11 ids ok, installed=%d, all installed commands resolve to real files, no shell" % installed_cnt
    finally:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass
