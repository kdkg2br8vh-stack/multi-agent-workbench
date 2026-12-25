# -*- coding: utf-8 -*-
"""workbench.storage.analytics —— DuckDB OLAP analytics + ZSTD Parquet cold archive (local & S3)."""
from __future__ import annotations

import datetime as _dt
import json
import os
import re
import sqlite3
import time
from pathlib import Path

try:
    import duckdb  # type: ignore
except Exception:
    duckdb = None  # type: ignore

from workbench.storage.s3_client import S3Client, S3Error

_FORBIDDEN_SQL_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|REPLACE|TRUNCATE|ATTACH|DETACH|COPY|EXPORT|IMPORT|INSTALL|LOAD|PRAGMA|CALL|SET|RESET|CHECKPOINT|VACUUM|GRANT|REVOKE|READ_TEXT|READ_BLOB|READ_CSV|READ_CSV_AUTO|READ_PARQUET|READ_JSON|READ_JSON_AUTO|READ_NDJSON|READ_NDJSON_AUTO|READ_NDJSON_OBJECTS|READ_XLSX|GLOB|SNIFF_CSV|SQLITE_SCAN|SQLITE_ATTACH|GETENV|DUCKDB_SETTINGS|DUCKDB_SECRETS|DUCKDB_EXTENSIONS|HTTP_GET|PARSE_FILENAME|PARQUET_SCAN|PARQUET_METADATA|PARQUET_SCHEMA|ICEBERG_SCAN|DELTA_SCAN)\b",
    re.IGNORECASE,
)
_ALLOWED_START_RE = re.compile(r"^\s*(SELECT|WITH|DESCRIBE|SHOW|EXPLAIN|SUMMARIZE)\b", re.IGNORECASE)
_DAY_TAG_RE = re.compile(r"^[A-Za-z0-9._-]{1,32}$")


def _parse_iso_ts(s: str | None) -> float | None:
    if not s:
        return None
    raw = str(s).strip()
    if not raw:
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        return _dt.datetime.fromisoformat(raw).timestamp()
    except Exception:
        return None


def _sql_quote_path(p: str) -> str:
    return str(p).replace("\\", "/").replace("'", "''")


class DuckDbAnalytics:
    """Columnar OLAP engine powered by DuckDB reading SQLite state + exporting ZSTD Parquet archives."""

    def __init__(self, db_path: Path, events_path: Path, parquet_dir_fn, now_iso_fn):
        self.db_path = Path(db_path)
        self.events_path = Path(events_path)
        self._parquet_dir_fn = parquet_dir_fn
        self.now_iso = now_iso_fn
        self.available = duckdb is not None
        self.version = getattr(duckdb, "__version__", "") if duckdb is not None else ""

    def _open_mem_duck(self, project_id: str | None = None):
        if duckdb is None:
            raise RuntimeError("duckdb is not installed")
        con = duckdb.connect(":memory:")
        sconn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=10)
        sconn.row_factory = sqlite3.Row
        try:
            # 1. tasks
            t_rows = sconn.execute(
                "SELECT id, project_id, title, assignee, priority, status, plan_id, current_attempt, created_at, updated_at, locks_json, contracts_json FROM tasks"
            ).fetchall()
            con.execute(
                """
                CREATE TABLE tasks (
                    id VARCHAR, project_id VARCHAR, title VARCHAR, assignee VARCHAR,
                    priority INTEGER, status VARCHAR, plan_id VARCHAR, current_attempt INTEGER,
                    created_at VARCHAR, updated_at VARCHAR, created_day VARCHAR,
                    locks_count INTEGER, contract_preset VARCHAR
                )
                """
            )
            t_vals = []
            for r in t_rows:
                pid = r["project_id"] or "default"
                if project_id and project_id != "all" and pid != project_id:
                    continue
                try:
                    lks = json.loads(r["locks_json"] or "[]")
                    lcnt = len(lks) if isinstance(lks, list) else 0
                except Exception:
                    lcnt = 0
                try:
                    ct = json.loads(r["contracts_json"] or "{}")
                    cpre = str(ct.get("preset_id") or "") if isinstance(ct, dict) else ""
                except Exception:
                    cpre = ""
                cday = str(r["created_at"] or "")[:10]
                t_vals.append(
                    (
                        r["id"],
                        pid,
                        r["title"] or "",
                        r["assignee"] or "",
                        int(r["priority"] or 0),
                        r["status"] or "",
                        r["plan_id"] or "",
                        int(r["current_attempt"] or 0),
                        r["created_at"] or "",
                        r["updated_at"] or "",
                        cday,
                        lcnt,
                        cpre,
                    )
                )
            if t_vals:
                con.executemany("INSERT INTO tasks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", t_vals)
            task_proj = {v[0]: v[1] for v in t_vals}

            # 2. attempts
            a_rows = sconn.execute(
                "SELECT task_id, attempt_no, state, sent_at, updated_at, result, review FROM attempts"
            ).fetchall()
            con.execute(
                """
                CREATE TABLE attempts (
                    task_id VARCHAR, project_id VARCHAR, attempt_no INTEGER, state VARCHAR,
                    sent_at VARCHAR, updated_at VARCHAR, duration_s DOUBLE,
                    review_decision VARCHAR, contract_ok BOOLEAN
                )
                """
            )
            a_vals = []
            for r in a_rows:
                tid = r["task_id"]
                if project_id and project_id != "all" and tid not in task_proj:
                    continue
                t0 = _parse_iso_ts(r["sent_at"])
                t1 = None
                try:
                    res_obj = json.loads(r["result"] or "{}")
                    if isinstance(res_obj, dict):
                        t1 = _parse_iso_ts(res_obj.get("received_at") or res_obj.get("finished_at"))
                except Exception:
                    pass
                if t1 is None:
                    t1 = _parse_iso_ts(r["updated_at"])
                dur = round(max(0.0, t1 - t0), 2) if (t0 is not None and t1 is not None and t1 >= t0) else None
                dec = ""
                cok = None
                try:
                    rv_obj = json.loads(r["review"] or "{}")
                    if isinstance(rv_obj, dict):
                        dec = str(rv_obj.get("decision") or "")
                        if "contract_ok" in rv_obj:
                            cok = bool(rv_obj.get("contract_ok"))
                except Exception:
                    pass
                a_vals.append(
                    (
                        tid,
                        task_proj.get(tid, "default"),
                        int(r["attempt_no"] or 0),
                        r["state"] or "",
                        r["sent_at"] or "",
                        r["updated_at"] or "",
                        dur,
                        dec,
                        cok,
                    )
                )
            if a_vals:
                con.executemany("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?)", a_vals)

            # 3. plans
            p_rows = sconn.execute(
                "SELECT id, project_id, goal, state, coordinator_id, created_at, confirmed_at FROM plans"
            ).fetchall()
            con.execute(
                "CREATE TABLE plans (id VARCHAR, project_id VARCHAR, goal VARCHAR, state VARCHAR, coordinator_id VARCHAR, created_at VARCHAR, confirmed_at VARCHAR)"
            )
            p_vals = [
                (
                    r["id"],
                    r["project_id"] or "default",
                    r["goal"] or "",
                    r["state"] or "",
                    r["coordinator_id"] or "",
                    r["created_at"] or "",
                    r["confirmed_at"] or "",
                )
                for r in p_rows
                if not (project_id and project_id != "all" and (r["project_id"] or "default") != project_id)
            ]
            if p_vals:
                con.executemany("INSERT INTO plans VALUES (?,?,?,?,?,?,?)", p_vals)

            # 4. summaries
            s_rows = sconn.execute(
                "SELECT id, project_id, scope_kind, scope_id, title, created_at FROM summaries"
            ).fetchall()
            con.execute(
                "CREATE TABLE summaries (id VARCHAR, project_id VARCHAR, scope_kind VARCHAR, scope_id VARCHAR, title VARCHAR, created_at VARCHAR)"
            )
            s_vals = [
                (
                    r["id"],
                    r["project_id"] or "default",
                    r["scope_kind"] or "",
                    r["scope_id"] or "",
                    r["title"] or "",
                    r["created_at"] or "",
                )
                for r in s_rows
                if not (project_id and project_id != "all" and (r["project_id"] or "default") != project_id)
            ]
            if s_vals:
                con.executemany("INSERT INTO summaries VALUES (?,?,?,?,?,?)", s_vals)

            # 5. events (bounded tail 5000 lines for snappy OLAP)
            con.execute(
                "CREATE TABLE events (ts VARCHAR, day VARCHAR, kind VARCHAR, task_id VARCHAR, plan_id VARCHAR, actor VARCHAR)"
            )
            e_vals = []
            if self.events_path.is_file():
                try:
                    lines = self.events_path.read_text(encoding="utf-8", errors="replace").splitlines()[-5000:]
                    for ln in lines:
                        ln = ln.strip()
                        if not ln:
                            continue
                        try:
                            ev = json.loads(ln)
                        except Exception:
                            continue
                        ts = str(ev.get("ts") or "")
                        e_vals.append(
                            (
                                ts,
                                ts[:10],
                                str(ev.get("kind") or ""),
                                str(ev.get("task_id") or ""),
                                str(ev.get("plan_id") or ""),
                                str(ev.get("actor") or ""),
                            )
                        )
                except Exception:
                    pass
            if e_vals:
                con.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", e_vals)
        finally:
            sconn.close()
        return con

    def list_parquet_archives(self) -> dict:
        pdir = Path(self._parquet_dir_fn())
        if not pdir.is_dir():
            return {"dir": str(pdir), "files": [], "total_bytes": 0}
        files = []
        total = 0
        for fp in sorted(pdir.rglob("*.parquet")):
            st = fp.stat()
            total += st.st_size
            files.append(
                {
                    "rel_path": str(fp.relative_to(pdir)).replace("\\", "/"),
                    "size_bytes": st.st_size,
                    "mtime": _dt.datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds"),
                }
            )
        return {"dir": str(pdir), "files": files[-30:][::-1], "files_count": len(files), "total_bytes": total}

    def overview(self, project_id: str | None = None) -> dict:
        if not self.available:
            return {
                "ok": False,
                "available": False,
                "version": "",
                "error": "duckdb 未安装",
                "parquet": self.list_parquet_archives(),
            }
        t0 = time.perf_counter()
        con = self._open_mem_duck(project_id=project_id)
        try:
            tot_row = con.execute(
                """
                SELECT
                    COUNT(*) AS tasks_total,
                    SUM(CASE WHEN status IN ('done','accepted') THEN 1 ELSE 0 END) AS tasks_done,
                    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS tasks_failed,
                    SUM(CASE WHEN status IN ('running','dispatching','queued','blocked','needs_review') THEN 1 ELSE 0 END) AS tasks_active,
                    SUM(CASE WHEN status IN ('done','accepted') AND current_attempt = 1 THEN 1 ELSE 0 END) AS first_pass_done
                FROM tasks
                """
            ).fetchone()
            att_row = con.execute(
                """
                SELECT
                    COUNT(*) AS attempts_total,
                    ROUND(AVG(duration_s), 2) AS avg_duration_s,
                    ROUND(QUANTILE_CONT(duration_s, 0.50), 2) AS p50_duration_s,
                    ROUND(QUANTILE_CONT(duration_s, 0.95), 2) AS p95_duration_s,
                    SUM(CASE WHEN review_decision = 'reject' THEN 1 ELSE 0 END) AS rejected_attempts
                FROM attempts
                WHERE duration_s IS NOT NULL
                """
            ).fetchone()
            plans_total = int(con.execute("SELECT COUNT(*) FROM plans").fetchone()[0])
            summaries_total = int(con.execute("SELECT COUNT(*) FROM summaries").fetchone()[0])
            lock_waits = int(con.execute("SELECT COUNT(*) FROM events WHERE kind = 'task.lock_waiting'").fetchone()[0])

            by_status = [
                {"status": r[0], "count": int(r[1])}
                for r in con.execute(
                    "SELECT status, COUNT(*) AS cnt FROM tasks GROUP BY status ORDER BY cnt DESC"
                ).fetchall()
            ]
            by_agent = [
                {
                    "assignee": r[0] or "unassigned",
                    "tasks": int(r[1]),
                    "done": int(r[2]),
                    "avg_attempts": float(r[3] or 0.0),
                    "avg_duration_s": float(r[4]) if r[4] is not None else None,
                }
                for r in con.execute(
                    """
                    SELECT
                        t.assignee,
                        COUNT(DISTINCT t.id) AS tasks,
                        COUNT(DISTINCT CASE WHEN t.status IN ('done','accepted') THEN t.id END) AS done,
                        ROUND(AVG(t.current_attempt), 2) AS avg_attempts,
                        ROUND(AVG(a.duration_s), 2) AS avg_duration_s
                    FROM tasks t
                    LEFT JOIN attempts a ON a.task_id = t.id AND a.duration_s IS NOT NULL
                    GROUP BY t.assignee
                    ORDER BY tasks DESC
                    LIMIT 12
                    """
                ).fetchall()
            ]
            daily_trend = [
                {"day": r[0], "created": int(r[1]), "done": int(r[2])}
                for r in con.execute(
                    """
                    SELECT
                        created_day,
                        COUNT(*) AS created,
                        SUM(CASE WHEN status IN ('done','accepted') THEN 1 ELSE 0 END) AS done
                    FROM tasks
                    WHERE created_day <> ''
                    GROUP BY created_day
                    ORDER BY created_day DESC
                    LIMIT 14
                    """
                ).fetchall()
            ][::-1]
            by_contract = [
                {"preset": r[0] or "none", "count": int(r[1])}
                for r in con.execute(
                    "SELECT contract_preset, COUNT(*) AS cnt FROM tasks GROUP BY contract_preset ORDER BY cnt DESC LIMIT 10"
                ).fetchall()
            ]
        finally:
            con.close()

        tasks_total = int(tot_row[0] or 0)
        tasks_done = int(tot_row[1] or 0)
        first_pass = int(tot_row[4] or 0)
        return {
            "ok": True,
            "available": True,
            "engine": "duckdb",
            "version": self.version,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "project_id": project_id or "all",
            "totals": {
                "tasks_total": tasks_total,
                "tasks_done": tasks_done,
                "tasks_failed": int(tot_row[2] or 0),
                "tasks_active": int(tot_row[3] or 0),
                "completion_rate": round((tasks_done / tasks_total) * 100.0, 1) if tasks_total else 0.0,
                "first_pass_rate": round((first_pass / tasks_done) * 100.0, 1) if tasks_done else 0.0,
                "plans_total": plans_total,
                "summaries_total": summaries_total,
                "attempts_total": int(att_row[0] or 0),
                "rejected_attempts": int(att_row[4] or 0),
                "avg_duration_s": float(att_row[1]) if att_row[1] is not None else None,
                "p50_duration_s": float(att_row[2]) if att_row[2] is not None else None,
                "p95_duration_s": float(att_row[3]) if att_row[3] is not None else None,
                "lock_wait_events": lock_waits,
            },
            "by_status": by_status,
            "by_agent": by_agent,
            "by_contract": by_contract,
            "daily_trend": daily_trend,
            "parquet": self.list_parquet_archives(),
        }

    def export_parquet(self, s3_client: S3Client | None = None, day_tag: str | None = None) -> dict:
        if not self.available:
            return {"ok": False, "error": "duckdb 未安装"}
        t0 = time.perf_counter()
        dt_str = str(day_tag or _dt.datetime.now().strftime("%Y-%m-%d")).strip()
        if not _DAY_TAG_RE.fullmatch(dt_str) or ".." in dt_str:
            return {"ok": False, "error": f"非法 day_tag: {dt_str}"}
        base_dir = Path(self._parquet_dir_fn())
        part_dir = base_dir / f"dt={dt_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        con = self._open_mem_duck(project_id="all")
        exported = []
        s3_errors = []
        try:
            for tbl in ("tasks", "attempts", "plans", "summaries", "events"):
                out_path = part_dir / f"{tbl}.parquet"
                qpath = _sql_quote_path(str(out_path))
                con.execute(f"COPY {tbl} TO '{qpath}' (FORMAT PARQUET, COMPRESSION ZSTD)")
                row_cnt = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{qpath}')").fetchone()[0])
                size = out_path.stat().st_size
                rec = {
                    "table": tbl,
                    "path": str(out_path),
                    "rel_path": f"dt={dt_str}/{tbl}.parquet",
                    "rows": row_cnt,
                    "size_bytes": size,
                    "s3_synced": False,
                    "s3_key": "",
                }
                if s3_client and s3_client.configured():
                    try:
                        up = s3_client.put_object(
                            f"parquet/dt={dt_str}/{tbl}.parquet",
                            out_path.read_bytes(),
                            content_type="application/octet-stream",
                        )
                        rec["s3_synced"] = bool(up.get("ok"))
                        rec["s3_key"] = up.get("key", "")
                    except S3Error as e:
                        rec["s3_error"] = str(e)
                        s3_errors.append(f"{tbl}.parquet: {e}")
                exported.append(rec)
        finally:
            con.close()
        return {
            "ok": True,
            "partition": f"dt={dt_str}",
            "exported_at": self.now_iso(),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "files": exported,
            "total_bytes": sum(x["size_bytes"] for x in exported),
            "s3_synced_count": sum(1 for x in exported if x["s3_synced"]),
            "s3_errors": s3_errors,
        }

    def query_readonly(self, sql: str, project_id: str | None = None, max_rows: int = 200) -> dict:
        if not self.available:
            return {"ok": False, "error": "duckdb 未安装"}
        raw = str(sql or "").strip().rstrip(";").strip()
        if not raw:
            return {"ok": False, "error": "SQL 不能为空"}
        if ";" in raw:
            return {"ok": False, "error": "只允许执行单条只读 SQL 语句"}
        if "--" in raw or "/*" in raw:
            return {"ok": False, "error": "只读查询不允许包含 SQL 注释符号"}
        if not _ALLOWED_START_RE.match(raw):
            return {"ok": False, "error": "只允许 SELECT / WITH / DESCRIBE / SHOW / SUMMARIZE 只读查询"}
        if _FORBIDDEN_SQL_RE.search(raw):
            return {"ok": False, "error": "检测到非只读或高危关键字，已拦截"}
        lim = max(1, min(int(max_rows or 200), 500))
        t0 = time.perf_counter()
        con = self._open_mem_duck(project_id=project_id)
        try:
            con.execute("SET enable_external_access = false")
            cur = con.execute(raw)
            cols = [d[0] for d in (cur.description or [])]
            fetched = cur.fetchmany(lim + 1)
            truncated = len(fetched) > lim
            rows = [
                [v.isoformat() if hasattr(v, "isoformat") else v for v in row]
                for row in fetched[:lim]
            ]
            return {
                "ok": True,
                "engine": "duckdb",
                "version": self.version,
                "columns": cols,
                "rows": rows,
                "row_count": len(rows),
                "truncated": truncated,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }
        except Exception as e:
            return {"ok": False, "error": str(e)}
        finally:
            con.close()
