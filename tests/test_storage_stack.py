# -*- coding: utf-8 -*-
"""tests.test_storage_stack —— Full verification of SQLite + FTS5 + LTX/Litestream + S3 + DuckDB."""
from __future__ import annotations

import json
import os
import threading
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

from tests.helpers import make_core
from workbench.launchers import LauncherManager
from workbench.models import WorkbenchError
from workbench.server.http_server import WBHandler, WBHTTPServer


def _start_test_server(core):
    srv = WBHTTPServer(("127.0.0.1", 0), WBHandler)
    srv.core = core
    srv.launchers = LauncherManager(core.data_dir)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def _http_json(method: str, url: str, body: dict | None = None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _start_mock_s3():
    store: dict[str, bytes] = {}
    auth_headers: list[str] = []

    class MockS3Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_HEAD(self):
            auth_headers.append(self.headers.get("Authorization") or "")
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PUT(self):
            auth_headers.append(self.headers.get("Authorization") or "")
            n = int(self.headers.get("Content-Length") or 0)
            data = self.rfile.read(n) if n else b""
            store[urllib.parse.unquote(self.path)] = data
            self.send_response(200)
            self.send_header("ETag", '"mock-etag-1"')
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            auth_headers.append(self.headers.get("Authorization") or "")
            if self.path in store:
                raw = store[self.path]
                self.send_response(200)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_response(404)
            self.end_headers()

    srv = HTTPServer(("127.0.0.1", 0), MockS3Handler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    return srv, store, auth_headers


def test_storage_stack_fts_ltx_s3_duckdb():
    td, core, _mock = make_core()
    mock_s3, s3_store, s3_auths = _start_mock_s3()
    srv = None
    try:
        # 1. SQLite FTS5: CJK + English search + auto-sync on task creation
        t1 = core.create_task({
            "title": "财务对账与供应链字段核验",
            "brief": "检查 ERPV9 与 V7 映射关系，埋入暗号 STACK_CANARY_99",
            "acceptance": ["字段映射无误"],
            "assignee": "agent-3",
        })
        core.create_task({
            "title": "前端页面性能压测",
            "brief": "验证 1440x900 无头浏览器零报错",
            "acceptance": ["零报错"],
            "assignee": "agent-3",
        })
        r_zh = core.fts_search("供应链")
        assert r_zh["available"] and r_zh["total"] >= 1, r_zh
        assert any(h["entity_id"] == t1["id"] for h in r_zh["hits"]), r_zh
        r_tok = core.fts_search("STACK_CANARY_99")
        assert any(h["entity_id"] == t1["id"] for h in r_tok["hits"]), r_tok

        # 2. LTX full + incremental frames + true PITR point-in-time restore
        f1 = core.capture_ltx_snapshot(force_full=True, sync_s3=False)
        assert f1["ok"] and not f1["skipped"] and f1["frame"]["kind"] == "full", f1
        tx1 = f1["frame"]["txid"]
        assert tx1 == 1

        core.create_task({
            "title": "TX2 新增任务用于验证增量 LTX 帧与 PITR 回放",
            "brief": "验证 PITR 回滚到 TX1 时不含此任务",
            "acceptance": ["回放正确"],
            "assignee": "agent-3",
        })
        f2 = core.capture_ltx_snapshot(force_full=False, sync_s3=False)
        assert f2["ok"] and not f2["skipped"] and f2["frame"]["kind"] == "incremental", f2
        tx2 = f2["frame"]["txid"]
        assert tx2 == 2
        assert f2["frame"]["changed_pages"] < f2["frame"]["commit_pages"], f2

        # Replay PITR at tx1 (should have 2 tasks, NOT t3)
        pitr1_path = os.path.join(td, "pitr_tx1.db")
        pitr1 = core.ltx.restore_pitr(pitr1_path, max_txid=tx1)
        assert pitr1["ok"] and pitr1["integrity"] == "ok" and pitr1["tasks_count"] == 2, pitr1

        # Replay PITR at tx2 (should have 3 tasks, including t3)
        pitr2_path = os.path.join(td, "pitr_tx2.db")
        pitr2 = core.ltx.restore_pitr(pitr2_path, max_txid=tx2)
        assert pitr2["ok"] and pitr2["integrity"] == "ok" and pitr2["tasks_count"] == 3, pitr2

        # 3. S3 SigV4 configuration, secret masking, connectivity test & LTX+Parquet upload
        s3_port = mock_s3.server_address[1]
        upd = core.update_storage_config({
            "s3": {
                "enabled": True,
                "provider": "minio",
                "endpoint_url": f"http://127.0.0.1:{s3_port}",
                "bucket": "wb-test-bucket",
                "region": "us-east-1",
                "prefix": "wb-unit",
                "access_key_id": "AKIA_TEST_KEY",
                "secret_access_key": "SUPER_SECRET_KEY_123",
                "force_path_style": True,
            }
        })
        assert upd["config"]["s3"]["secret_access_key"] == "***", upd["config"]["s3"]
        assert upd["config"]["s3"]["has_secret"] is True
        yml_txt = core.ltx.litestream_yml_path.read_text(encoding="utf-8")
        assert "type: s3" in yml_txt and "wb-test-bucket" in yml_txt

        t_conn = core.test_storage_s3()
        assert t_conn["ok"] and t_conn["status"] == 200, t_conn
        sync_res = core.sync_ltx_to_s3()
        assert sync_res["ok"] and sync_res["synced"] == 2, sync_res
        assert any("AWS4-HMAC-SHA256" in h for h in s3_auths), s3_auths
        assert any("/wb-test-bucket/wb-unit/ltx/" in k for k in s3_store), list(s3_store.keys())

        # 4. DuckDB OLAP overview, Parquet ZSTD export (+ S3 push), read-only SQL guard
        ov = core.get_analytics_overview()
        assert ov["ok"] and ov["available"] and ov["totals"]["tasks_total"] == 3, ov

        pq = core.export_parquet_archive(sync_s3=True, day_tag="2026-12-25")
        assert pq["ok"] and len(pq["files"]) == 5 and pq["s3_synced_count"] == 5, pq
        assert any("/wb-test-bucket/wb-unit/parquet/dt=2026-12-25/tasks.parquet" in k for k in s3_store), list(s3_store.keys())

        q_ok = core.run_analytics_query("SELECT COUNT(*) AS cnt FROM tasks")
        assert q_ok["ok"] and q_ok["rows"] == [[3]], q_ok

        blocked = False
        try:
            core.run_analytics_query("DROP TABLE tasks")
        except WorkbenchError as e:
            blocked = (e.status == 400)
        assert blocked, "non-readonly SQL must be blocked"

        # 5. HTTP REST endpoints end-to-end
        srv, base = _start_test_server(core)
        code, st = _http_json("GET", base + "/api/storage/status")
        assert code == 200 and st["stack"] == "sqlite+ltx+fts5+s3+duckdb", st
        assert st["config"]["s3"]["secret_access_key"] == "***"

        code, sr = _http_json("GET", base + "/api/search?q=STACK_CANARY_99")
        assert code == 200 and sr["total"] >= 1, sr

        code, pv = _http_json("POST", base + "/api/storage/ltx/verify-pitr", {})
        assert code == 200 and pv["ok"] and pv["integrity"] == "ok", pv

        code, dq = _http_json("POST", base + "/api/analytics/query", {"sql": "SELECT status, COUNT(*) FROM tasks GROUP BY status"})
        assert code == 200 and dq["ok"] and dq["row_count"] >= 1, dq

        return (
            f"FTS5={st['fts5']['total_docs']} LTX=2frames(inc={f2['frame']['changed_pages']}p) "
            f"PITR=ok S3={len(s3_store)}objs DuckDB={ov['version']}"
        )
    finally:
        if srv:
            srv.shutdown()
            srv.server_close()
        mock_s3.shutdown()
        mock_s3.server_close()
        core.close()
