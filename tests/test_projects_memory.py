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


def test_project_workspace_isolation():
    """多项目与工作区隔离：projects.json CRUD / DB 迁移 / 相对路径锁按项目根归一 / CLI 动态 cwd+env / 项目级暂停 / board 过滤。"""
    d = mk_tmp()
    root_a = os.path.join(d, "repo_a")
    root_b = os.path.join(d, "repo_b")
    os.makedirs(root_a, exist_ok=True)
    os.makedirs(root_b, exist_ok=True)
    core = Core(data_dir=d, adapters={
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp"),
        "agent-3": UnimplementedAdapter("agent-3", "Agent-3", "cdp"),
    }, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 1})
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

    try:
        # 1) 默认项目自动初始化且不可删除
        code, pr = req("GET", "/api/projects")
        assert code == 200 and any(p["id"] == "default" and p["builtin"] for p in pr["projects"]), (code, pr)
        code, _ = req("DELETE", "/api/projects/default")
        assert code == 409, code

        # 2) 创建两个独立项目 proj_a / proj_b，含独立 root_dir 与 env
        code, pa = req("POST", "/api/projects", {
            "id": "proj_a", "name": "项目 A", "root_dir": root_a, "env": {"WB_PROJ_MARK": "MARK_A"}
        })
        assert code == 201 and pa["id"] == "proj_a", (code, pa)
        code, pb = req("POST", "/api/projects", {
            "id": "proj_b", "name": "项目 B", "root_dir": root_b, "env": {"WB_PROJ_MARK": "MARK_B"}
        })
        assert code == 201 and pb["id"] == "proj_b", (code, pb)

        # 3) 注册两个 CLI Mock Agent（分别打印 os.getcwd() 与 WB_PROJ_MARK）
        cli_code = (
            "import os, sys; _ = sys.stdin.read(); "
            "print('CWD=' + os.getcwd().replace('\\\\', '/').lower()); "
            "print('MARK=' + os.environ.get('WB_PROJ_MARK', '')); "
            "print('---WORKBENCH-RECEIPT---'); "
            "print('status: done'); "
            "print('verify: CWD=' + os.getcwd().replace('\\\\', '/').lower() + ' MARK=' + os.environ.get('WB_PROJ_MARK', '')); "
            "print('---END-WORKBENCH-RECEIPT---')"
        )
        for aid in ("cli_a", "cli_b"):
            code, ca = req("POST", "/api/agents", {
                "id": aid, "name": aid, "mode": "cli",
                "config": {"command": sys.executable, "args": ["-c", cli_code], "prompt_mode": "stdin", "timeout_s": 15}
            })
            assert code == 201, (code, ca)

        # 4) 两个项目声明相同相对路径锁 src/app.py → 归一为不同绝对路径，可并发派发不误冲突
        code, ta = req("POST", "/api/tasks", {
            "title": "A 任务", "assignee": "cli_a", "project_id": "proj_a",
            "locks": ["src/app.py"], "acceptance": [{"text": "含 MARK_A", "check": {"type": "reply_contains", "text": "MARK_A"}}],
            "contracts": {"disabled": True},
        })
        code2, tb = req("POST", "/api/tasks", {
            "title": "B 任务", "assignee": "cli_b", "project_id": "proj_b",
            "locks": ["src/app.py"], "acceptance": [{"text": "含 MARK_B", "check": {"type": "reply_contains", "text": "MARK_B"}}],
            "contracts": {"disabled": True},
        })
        assert code == 201 and code2 == 201, (code, code2)
        assert ta["locks"][0].endswith("/repo_a/src/app.py") and tb["locks"][0].endswith("/repo_b/src/app.py"), (ta["locks"], tb["locks"])
        assert ta["locks"][0] != tb["locks"][0]

        # 5) 暂停 proj_a → 仅 proj_b 派发，proj_a 留在 queued
        code, upd = req("PUT", "/api/projects/proj_a", {"paused": True})
        assert code == 200 and upd["paused"] is True, (code, upd)
        core.tick()
        assert core.get_task(ta["id"])["status"] == "queued", core.get_task(ta["id"])["status"]
        assert core.get_task(tb["id"])["status"] in ("running", "done"), core.get_task(tb["id"])["status"]

        # 恢复 proj_a → 派发执行，等待两个任务都 done 并验证各自 cwd + env
        code, upd2 = req("PUT", "/api/projects/proj_a", {"paused": False})
        assert code == 200 and upd2["paused"] is False, (code, upd2)
        deadline = time.time() + 10.0
        while time.time() < deadline:
            core.tick()
            sa = core.get_task(ta["id"])["status"]
            sb = core.get_task(tb["id"])["status"]
            if sa == "done" and sb == "done":
                break
            time.sleep(0.08)
        ta_done = core.get_task(ta["id"])
        tb_done = core.get_task(tb["id"])
        assert ta_done["status"] == "done" and tb_done["status"] == "done", (ta_done["status"], tb_done["status"])
        sum_a = ta_done["attempts"][-1]["result"]["summary"]
        sum_b = tb_done["attempts"][-1]["result"]["summary"]
        assert root_a.replace("\\", "/").lower() in sum_a and "MARK_A" in sum_a, sum_a
        assert root_b.replace("\\", "/").lower() in sum_b and "MARK_B" in sum_b, sum_b

        # 6) /api/board?project_id=proj_a 严格隔离任务；project_id=all 返回全部
        code, ba = req("GET", "/api/board?project_id=proj_a")
        assert code == 200 and ba["active_project_id"] == "proj_a", (code, ba.get("active_project_id"))
        a_ids = [t["id"] for t in ba["tasks"]]
        assert ta["id"] in a_ids and tb["id"] not in a_ids, a_ids
        code, ball = req("GET", "/api/board?project_id=all")
        all_ids = [t["id"] for t in ball["tasks"]]
        assert ta["id"] in all_ids and tb["id"] in all_ids, all_ids

        # 7) 删除无活跃任务的项目成功
        code, del_res = req("DELETE", "/api/projects/proj_b")
        assert code == 200 and del_res["ok"] is True, (code, del_res)
        return "projects CRUD + default guard + relative lock resolution + CLI dynamic cwd/env + per-project pause + board filtering ok"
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


def test_project_memory_wiki():
    """项目共享 LLM Wiki (.wb-memory/)：自动 .gitignore / CRUD+search+log+lint / 验收后零 token 沉淀 / 派发 <=600 字目录注入 / 指挥官整理编译 / 跨项目隔离。"""
    coord_calls = []

    def coord_handler(method, path, body, headers):
        if method == "GET" and path == "/health":
            return 200, {"ok": True, "name": "wiki-compile-mock"}
        if method == "POST" and path == "/chat":
            coord_calls.append(body)
            return 200, {"reply": json.dumps({
                "pages": [{
                    "slug": "compiled-overview",
                    "title": "架构总览（指挥官整理）",
                    "category": "architecture",
                    "summary": "合并后的核心架构摘要",
                    "tags": ["arch", "compiled"],
                    "links": ["redlines"],
                    "pinned": False,
                    "content": "由指挥官整理归并的稳定架构说明。",
                }],
                "delete_slugs": ["draft-note"],
                "notes": "合并碎片词条并归档 draft-note",
            }, ensure_ascii=False)}
        return 404, {"error": "not found"}

    coord_srv, coord_base = _start_mock_coord_server(coord_handler)
    d = mk_tmp()
    repo_a = os.path.join(d, "git_repo_a")
    repo_b = os.path.join(d, "repo_b")
    os.makedirs(os.path.join(repo_a, ".git"), exist_ok=True)
    os.makedirs(repo_b, exist_ok=True)
    mock_wuer = MockAdapter("agent-3", "Mock · Agent-3", "mock-wuer")
    core = Core(data_dir=d, adapters={
        "agent-3": mock_wuer,
        "agent-1": UnimplementedAdapter("agent-1", "Agent-1", "cdp"),
        "agent-2": UnimplementedAdapter("agent-2", "Agent-2", "cdp"),
    }, poll_interval_s=0)
    core.set_review_mode({"mode": "rule", "max_auto_retries": 0})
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

    try:
        # 1) 创建两个项目（proj_a 带 .git，proj_b 无 .git）
        code, _ = req("POST", "/api/projects", {"id": "proj_a", "name": "项目 A", "root_dir": repo_a})
        assert code == 201
        code, _ = req("POST", "/api/projects", {"id": "proj_b", "name": "项目 B", "root_dir": repo_b})
        assert code == 201

        # 2) 初始化 .wb-memory/ 并自动写入 .gitignore（幂等）
        code, idx = req("GET", "/api/projects/proj_a/memory")
        assert code == 200 and idx["gitignore_applied"] is True and idx["page_count"] == 0, (code, idx)
        gi_text = open(os.path.join(repo_a, ".gitignore"), encoding="utf-8").read()
        assert ".wb-memory/" in gi_text, gi_text
        # 再次调用不重复追加
        req("GET", "/api/projects/proj_a/memory")
        assert open(os.path.join(repo_a, ".gitignore"), encoding="utf-8").read().count(".wb-memory/") == 1

        # 3) 词条 CRUD + 置顶红线 + 断链 Lint 检测 + 检索
        code, p1 = req("POST", "/api/projects/proj_a/memory/pages", {
            "slug": "redlines", "title": "项目红线", "category": "redline",
            "summary": "绝对禁止修改钉版驱动", "tags": ["redline", "pinned"],
            "pinned": True, "content": "钉版哈希必须固定。",
        })
        assert code == 200 and p1["created"] is True and p1["page"]["pinned"] is True, (code, p1)
        code, p2 = req("POST", "/api/projects/proj_a/memory/pages", {
            "slug": "draft-note", "title": "临时草稿", "category": "general",
            "summary": "待合并碎片", "links": ["missing-slug"], "content": "含断链测试。",
        })
        assert code == 200
        code, lint1 = req("GET", "/api/projects/proj_a/memory/lint")
        assert code == 200 and lint1["healthy"] is False and len(lint1["broken_links"]) == 1, (code, lint1)
        code, sr = req("GET", "/api/projects/proj_a/memory/search?q=redline")
        assert code == 200 and any(x["slug"] == "redlines" for x in sr["results"]), (code, sr)

        # 4) 失败/未验收轮次绝不写入 .wb-memory/；验收通过（done）后零 token 自动沉淀
        ACC = [{"text": "含通过", "check": {"type": "reply_contains", "text": "验收通过"}}]
        code, t_fail = req("POST", "/api/tasks", {
            "title": "会失败的任务", "assignee": "agent-3", "project_id": "proj_a",
            "locks": ["src/bad.py"], "acceptance": ACC, "contracts": {"disabled": True},
        })
        assert code == 201
        core.tick()
        last_d = mock_wuer.sent[-1]["dispatch_id"]
        # 验证派发正文收到 <=600 字项目记忆目录且置顶 redlines 排前
        sent_txt = mock_wuer.sent[-1]["text"]
        assert "【项目共享记忆目录（.wb-memory · 按需读取）】" in sent_txt, sent_txt
        assert "[置顶] redlines" in sent_txt, sent_txt
        assert len(mock_wuer.sent[-1]["payload"]["project_memory"]["index_text"]) <= 600
        # 交卷不满足验收 → needs_review（max_auto_retries=0），绝不写记忆
        mock_wuer.set_reply(last_d, receipt_text(t_fail["id"], verify="未达标"))
        core.tick()
        assert core.get_task(t_fail["id"])["status"] == "needs_review"
        code, idx_after_fail = req("GET", "/api/projects/proj_a/memory")
        assert not any("mod-bad" == x["slug"] for x in idx_after_fail["pages"]), idx_after_fail["pages"]
        # 人工打回并取消，释放泳道
        req("PATCH", "/api/tasks/%s" % t_fail["id"], {"action": "cancel"})

        # 5) 正常任务验收通过 → 自动零 token 沉淀到 mod-engine.md + log.md
        code, t_ok = req("POST", "/api/tasks", {
            "title": "实现核心引擎", "assignee": "agent-3", "project_id": "proj_a",
            "locks": ["src/engine.py"], "acceptance": ACC, "contracts": {"disabled": True},
        })
        assert code == 201
        core.tick()
        last_ok = mock_wuer.sent[-1]["dispatch_id"]
        mock_wuer.set_reply(last_ok, receipt_text(t_ok["id"], artifacts="src/engine.py", verify="验收通过 ENGINE_OK"))
        core.tick()
        assert core.get_task(t_ok["id"])["status"] == "done"
        code, pg = req("GET", "/api/projects/proj_a/memory/pages/mod-engine")
        assert code == 200 and t_ok["id"] in pg["page"]["source_tasks"] and "ENGINE_OK" in pg["page"]["content"], (code, pg)

        # 6) 跨项目严格隔离：proj_b 没有任何 proj_a 的词条，派发正文不注入 proj_a 记忆
        code, idx_b = req("GET", "/api/projects/proj_b/memory")
        assert code == 200 and idx_b["page_count"] == 0, idx_b
        code, tb = req("POST", "/api/tasks", {
            "title": "B 独立任务", "assignee": "agent-3", "project_id": "proj_b",
            "acceptance": ACC, "contracts": {"disabled": True},
        })
        core.tick()
        assert "【项目共享记忆目录" not in mock_wuer.sent[-1]["text"]
        mock_wuer.set_reply(mock_wuer.sent[-1]["dispatch_id"], receipt_text(tb["id"], verify="验收通过 B"))
        core.tick()

        # 7) 指挥官按需整理编译 Wiki
        code, _ = req("PUT", "/api/coordinators/http-json", {
            "enabled": True,
            "config": {"url": coord_base + "/plan", "chat_url": coord_base + "/chat", "health_url": coord_base + "/health"},
        })
        assert code == 200
        code, _ = req("PUT", "/api/coordinators/active", {"id": "http-json"})
        assert code == 200
        code, comp = req("POST", "/api/projects/proj_a/memory/compile", {})
        assert code == 200 and "compiled-overview" in comp["updated"] and "draft-note" in comp["deleted"], (code, comp)
        code, lint2 = req("GET", "/api/projects/proj_a/memory/lint")
        assert code == 200 and lint2["healthy"] is True, (code, lint2)
        code, log_res = req("GET", "/api/projects/proj_a/memory/log")
        assert code == 200 and any("compile" in x for x in log_res["entries"]), log_res

        # 8) 指挥官规划上下文自动注入当前项目置顶红线 + 词条目录（且跨项目严格隔离）
        from workbench.coordinators.registry import build_llm_user_prompt
        snap_a = core._board_snapshot(project_id="proj_a")
        pm_a = snap_a.get("project_memory") or {}
        assert pm_a.get("page_count", 0) >= 2 and "redlines" in (pm_a.get("index_text") or ""), snap_a
        assert any(p.get("slug") == "redlines" and "钉版哈希必须固定" in (p.get("content") or "") for p in (pm_a.get("pinned_pages") or [])), pm_a
        prompt_a = build_llm_user_prompt({"goal": "规划新报表", "board": snap_a})
        assert "【当前项目共享记忆库" in prompt_a and "钉版哈希必须固定" in prompt_a and "compiled-overview" in prompt_a, prompt_a
        snap_b = core._board_snapshot(project_id="proj_b")
        pm_b = snap_b.get("project_memory") or {}
        assert pm_b.get("pinned_pages") == [] and "redlines" not in (pm_b.get("index_text") or ""), snap_b
        prompt_b = build_llm_user_prompt({"goal": "规划B任务", "board": snap_b})
        assert "钉版哈希必须固定" not in prompt_b and "compiled-overview" not in prompt_b, prompt_b
        return "auto-.gitignore + CRUD/search/lint + post-acceptance zero-token capture + <=600-char dispatch index + commander memory injection + cross-project isolation + coordinator compile ok"
    finally:
        try:
            srv.shutdown()
            srv.server_close()
        except Exception:
            pass
        try:
            coord_srv.shutdown()
            coord_srv.server_close()
        except Exception:
            pass
        try:
            core.close()
        except Exception:
            pass
