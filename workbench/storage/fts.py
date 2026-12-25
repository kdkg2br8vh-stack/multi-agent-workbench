# -*- coding: utf-8 -*-
"""workbench.storage.fts —— SQLite FTS5 full-text search engine (CJK + BM25 + snippet)."""
from __future__ import annotations

import json
import re
import sqlite3
from typing import Callable

_CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]+")
_TOKEN_CLEAN_RE = re.compile(r"[^\w\u3400-\u9fff\uf900-\ufaff-]+")


def _augment_cjk(text: str) -> str:
    """Append CJK 2-grams alongside original text so FTS5 unicode61 matches 2+ char Chinese queries natively."""
    raw = str(text or "")
    if not raw:
        return ""
    grams: list[str] = []
    seen: set[str] = set()
    for m in _CJK_RE.finditer(raw):
        seg = m.group(0)
        n = len(seg)
        if n == 1:
            if seg not in seen:
                seen.add(seg)
                grams.append(seg)
        else:
            for i in range(n - 1):
                bg = seg[i : i + 2]
                if bg not in seen:
                    seen.add(bg)
                    grams.append(bg)
    if not grams:
        return raw
    return raw + "\n" + " ".join(grams)


def _build_fts_query(q: str) -> str:
    """Build a safe FTS5 MATCH expression supporting Chinese 2-grams, identifiers, and multi-term AND queries."""
    s = str(q or "").strip()
    if not s:
        return ""
    parts = [p for p in _TOKEN_CLEAN_RE.split(s) if p]
    if not parts:
        return ""
    clauses: list[str] = []
    for p in parts[:10]:
        if _CJK_RE.search(p):
            sub_tokens: list[str] = []
            # Split mixed CJK / ASCII runs cleanly
            for seg in re.findall(r"[\u3400-\u9fff\uf900-\ufaff]+|[A-Za-z0-9_-]+", p):
                if _CJK_RE.fullmatch(seg):
                    if len(seg) <= 2:
                        sub_tokens.append(f'"{seg}"')
                    else:
                        for i in range(len(seg) - 1):
                            sub_tokens.append(f'"{seg[i:i+2]}"')
                else:
                    clean = seg.replace('"', "")
                    if clean:
                        sub_tokens.append(f'"{clean}"*')
            if sub_tokens:
                clauses.append("(" + " AND ".join(dict.fromkeys(sub_tokens)) + ")")
        else:
            clean = p.replace('"', "")
            if clean:
                clauses.append(f'"{clean}"*')
    return " AND ".join(clauses)


def _make_snippet(text: str, q: str, max_len: int = 160) -> str:
    src = re.sub(r"\s+", " ", str(text or "")).strip()
    if not src:
        return ""
    terms = [t for t in _TOKEN_CLEAN_RE.split(str(q or "").strip()) if t]
    pos = -1
    low = src.lower()
    for t in terms:
        i = low.find(t.lower())
        if i >= 0 and (pos < 0 or i < pos):
            pos = i
    if pos < 0:
        return src[:max_len] + ("…" if len(src) > max_len else "")
    start = max(0, pos - 40)
    end = min(len(src), start + max_len)
    out = src[start:end]
    if start > 0:
        out = "…" + out
    if end < len(src):
        out = out + "…"
    return out


class FtsIndex:
    """Manages SQLite FTS5 virtual table `wb_fts` inside workbench.db."""

    TABLE = "wb_fts"

    def __init__(self):
        self.available = False
        self.last_sync_at = ""
        self.doc_count = 0

    def init_schema(self, conn: sqlite3.Connection) -> bool:
        try:
            conn.execute(
                f"""
                CREATE VIRTUAL TABLE IF NOT EXISTS {self.TABLE} USING fts5(
                    entity_type UNINDEXED,
                    entity_id UNINDEXED,
                    project_id UNINDEXED,
                    updated_at UNINDEXED,
                    meta_json UNINDEXED,
                    title,
                    body,
                    tags,
                    title_raw UNINDEXED,
                    body_raw UNINDEXED,
                    tokenize='unicode61 remove_diacritics 0'
                )
                """
            )
            conn.commit()
            self.available = True
            self.doc_count = int(conn.execute(f"SELECT COUNT(*) FROM {self.TABLE}").fetchone()[0])
            return True
        except sqlite3.OperationalError:
            self.available = False
            return False

    def upsert_doc(
        self,
        conn: sqlite3.Connection,
        *,
        entity_type: str,
        entity_id: str,
        project_id: str,
        title: str,
        body: str,
        tags: str = "",
        updated_at: str = "",
        meta: dict | None = None,
        commit: bool = True,
    ) -> None:
        if not self.available:
            return
        et = str(entity_type or "").strip()
        eid = str(entity_id or "").strip()
        pid = str(project_id or "default").strip() or "default"
        if not et or not eid:
            return
        t_raw = str(title or "")
        b_raw = str(body or "")[:16000]
        tags_raw = str(tags or "")
        conn.execute(
            f"DELETE FROM {self.TABLE} WHERE entity_type=? AND entity_id=? AND project_id=?",
            (et, eid, pid),
        )
        conn.execute(
            f"""
            INSERT INTO {self.TABLE}(
                entity_type, entity_id, project_id, updated_at, meta_json,
                title, body, tags, title_raw, body_raw
            ) VALUES (?,?,?,?,?,?,?,?,?,?)
            """,
            (
                et,
                eid,
                pid,
                str(updated_at or ""),
                json.dumps(meta or {}, ensure_ascii=False),
                _augment_cjk(t_raw),
                _augment_cjk(b_raw),
                _augment_cjk(tags_raw),
                t_raw,
                b_raw[:2000],
            ),
        )
        if commit:
            conn.commit()

    def delete_doc(
        self,
        conn: sqlite3.Connection,
        *,
        entity_type: str,
        entity_id: str,
        project_id: str | None = None,
        commit: bool = True,
    ) -> None:
        if not self.available:
            return
        if project_id:
            conn.execute(
                f"DELETE FROM {self.TABLE} WHERE entity_type=? AND entity_id=? AND project_id=?",
                (entity_type, entity_id, project_id),
            )
        else:
            conn.execute(
                f"DELETE FROM {self.TABLE} WHERE entity_type=? AND entity_id=?",
                (entity_type, entity_id),
            )
        if commit:
            conn.commit()

    def rebuild_all(
        self,
        conn: sqlite3.Connection,
        memory_pages_fn: Callable[[], list[dict]] | None = None,
        now_iso_fn: Callable[[], str] | None = None,
    ) -> dict:
        if not self.available:
            return {"ok": False, "available": False, "indexed": 0}
        counts = {"task": 0, "plan": 0, "summary": 0, "memory": 0}
        conn.execute(f"DELETE FROM {self.TABLE}")

        # 1. Tasks + latest attempt summaries
        att_map: dict[str, list[str]] = {}
        for ar in conn.execute(
            "SELECT task_id, result, review FROM attempts ORDER BY task_id, attempt_no DESC"
        ).fetchall():
            tid = ar["task_id"]
            buf = att_map.setdefault(tid, [])
            if len(buf) >= 2:
                continue
            for col in ("result", "review"):
                raw = ar[col]
                if not raw:
                    continue
                try:
                    obj = json.loads(raw)
                    if isinstance(obj, dict):
                        txt = obj.get("summary") or obj.get("notes") or ""
                        if txt:
                            buf.append(str(txt)[:3000])
                except Exception:
                    pass

        for r in conn.execute(
            "SELECT id, project_id, title, brief, acceptance, assignee, status, locks_json, updated_at FROM tasks"
        ).fetchall():
            tid = r["id"]
            body_parts = [r["brief"] or "", r["acceptance"] or ""]
            body_parts.extend(att_map.get(tid, []))
            tags = " ".join(filter(None, [tid, r["assignee"] or "", r["status"] or "", r["locks_json"] or ""]))
            self.upsert_doc(
                conn,
                entity_type="task",
                entity_id=tid,
                project_id=r["project_id"] or "default",
                title=f"{tid} {r['title'] or ''}",
                body="\n".join(body_parts),
                tags=tags,
                updated_at=r["updated_at"] or "",
                meta={"status": r["status"], "assignee": r["assignee"]},
                commit=False,
            )
            counts["task"] += 1

        # 2. Plans
        for r in conn.execute(
            "SELECT id, project_id, goal, summary, state, updated_at FROM plans"
        ).fetchall():
            pid_id = r["id"]
            self.upsert_doc(
                conn,
                entity_type="plan",
                entity_id=pid_id,
                project_id=r["project_id"] or "default",
                title=f"{pid_id} {r['goal'] or ''}",
                body=r["summary"] or "",
                tags=f"{pid_id} {r['state'] or ''}",
                updated_at=r["updated_at"] or "",
                meta={"state": r["state"]},
                commit=False,
            )
            counts["plan"] += 1

        # 3. Summaries
        for r in conn.execute(
            "SELECT id, project_id, scope_kind, scope_id, title, markdown, created_at FROM summaries"
        ).fetchall():
            sid = r["id"]
            self.upsert_doc(
                conn,
                entity_type="summary",
                entity_id=sid,
                project_id=r["project_id"] or "default",
                title=r["title"] or sid,
                body=r["markdown"] or "",
                tags=f"{sid} {r['scope_kind'] or ''} {r['scope_id'] or ''}",
                updated_at=r["created_at"] or "",
                meta={"scope_kind": r["scope_kind"], "scope_id": r["scope_id"]},
                commit=False,
            )
            counts["summary"] += 1

        # 4. Project Wiki memory pages
        if memory_pages_fn:
            try:
                for p in memory_pages_fn() or []:
                    slug = str(p.get("slug") or "").strip()
                    if not slug:
                        continue
                    proj = str(p.get("project_id") or "default")
                    tags_val = p.get("tags") or []
                    tags_str = " ".join(tags_val) if isinstance(tags_val, list) else str(tags_val)
                    self.upsert_doc(
                        conn,
                        entity_type="memory",
                        entity_id=slug,
                        project_id=proj,
                        title=str(p.get("title") or slug),
                        body=f"{p.get('summary') or ''}\n{p.get('content') or ''}",
                        tags=f"{slug} {p.get('category') or ''} {tags_str}",
                        updated_at=str(p.get("updated_at") or ""),
                        meta={
                            "category": p.get("category") or "general",
                            "pinned": bool(p.get("pinned")),
                        },
                        commit=False,
                    )
                    counts["memory"] += 1
            except Exception:
                pass

        conn.commit()
        total = sum(counts.values())
        self.doc_count = total
        self.last_sync_at = now_iso_fn() if now_iso_fn else ""
        return {"ok": True, "available": True, "indexed": total, "counts": counts, "synced_at": self.last_sync_at}

    def search(
        self,
        conn: sqlite3.Connection,
        query: str,
        *,
        project_id: str | None = None,
        types: list[str] | None = None,
        limit: int = 25,
    ) -> dict:
        q = str(query or "").strip()
        lim = max(1, min(int(limit or 25), 100))
        if not self.available or not q:
            return {"query": q, "engine": "sqlite_fts5", "available": self.available, "total": 0, "hits": []}
        fts_q = _build_fts_query(q)
        if not fts_q:
            return {"query": q, "engine": "sqlite_fts5", "available": True, "total": 0, "hits": []}

        where = [f"{self.TABLE} MATCH ?"]
        params: list = [fts_q]
        if project_id and project_id != "all":
            where.append("project_id = ?")
            params.append(project_id)
        if types:
            clean_types = [t.strip() for t in types if t and t.strip() in ("task", "plan", "summary", "memory")]
            if clean_types:
                where.append(f"entity_type IN ({','.join('?' for _ in clean_types)})")
                params.extend(clean_types)
        params.append(lim)

        sql = f"""
            SELECT
                entity_type, entity_id, project_id, updated_at, meta_json,
                title_raw, body_raw,
                bm25({self.TABLE}, 0, 0, 0, 0, 0, 4.0, 1.0, 2.0, 0, 0) AS rank
            FROM {self.TABLE}
            WHERE {' AND '.join(where)}
            ORDER BY rank ASC, updated_at DESC
            LIMIT ?
        """
        try:
            rows = conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError as e:
            return {"query": q, "engine": "sqlite_fts5", "available": True, "total": 0, "hits": [], "error": str(e)}

        hits = []
        for r in rows:
            try:
                meta = json.loads(r["meta_json"] or "{}")
            except Exception:
                meta = {}
            hits.append(
                {
                    "entity_type": r["entity_type"],
                    "entity_id": r["entity_id"],
                    "project_id": r["project_id"],
                    "title": r["title_raw"] or r["entity_id"],
                    "snippet": _make_snippet(r["body_raw"] or r["title_raw"] or "", q),
                    "score": round(-float(r["rank"]), 4) if r["rank"] is not None else 0.0,
                    "updated_at": r["updated_at"] or "",
                    "meta": meta,
                }
            )
        return {
            "query": q,
            "fts_expr": fts_q,
            "engine": "sqlite_fts5",
            "available": True,
            "total": len(hits),
            "hits": hits,
        }

    def stats(self, conn: sqlite3.Connection) -> dict:
        if not self.available:
            return {"available": False, "total_docs": 0, "by_type": {}, "last_sync_at": self.last_sync_at}
        rows = conn.execute(
            f"SELECT entity_type, COUNT(*) AS cnt FROM {self.TABLE} GROUP BY entity_type"
        ).fetchall()
        by_type = {r["entity_type"]: int(r["cnt"]) for r in rows}
        total = sum(by_type.values())
        self.doc_count = total
        return {
            "available": True,
            "sqlite_version": sqlite3.sqlite_version,
            "total_docs": total,
            "by_type": by_type,
            "last_sync_at": self.last_sync_at,
        }
