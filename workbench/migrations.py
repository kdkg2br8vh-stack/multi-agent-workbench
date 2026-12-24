# -*- coding: utf-8 -*-
"""workbench.migrations —— Idempotent auto-migration from legacy agent IDs to generic IDs."""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
from typing import Any

from workbench.config import AGENTS, LEGACY_AGENT_ID_MAP


def resolve_legacy_agent_id(aid: str | None) -> str:
    """Map legacy agent IDs (nizi/shuzi/wuer) to generic IDs (agent-1/2/3)."""
    s = str(aid or "").strip()
    return LEGACY_AGENT_ID_MAP.get(s, s)


def _backup_once(path: str, suffix: str = ".bak-pre-v5") -> None:
    if not path or not os.path.isfile(path):
        return
    bak = path + suffix
    if not os.path.exists(bak):
        try:
            shutil.copy2(path, bak)
        except Exception:
            pass


def migrate_agents_json(agents_path: str) -> bool:
    """Migrate legacy agent IDs and personal display names in agents.json atomically."""
    if not agents_path or not os.path.isfile(agents_path):
        return False
    try:
        with open(agents_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception:
        return False

    items = raw.get("agents") if isinstance(raw, dict) else None
    if not isinstance(items, list):
        return False

    changed = False
    seen: set[str] = set()
    migrated: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        old_id = str(item.get("id") or "").strip()
        new_id = LEGACY_AGENT_ID_MAP.get(old_id, old_id)
        if not new_id or new_id in seen:
            if new_id in seen:
                changed = True
            continue
        seen.add(new_id)
        entry = dict(item)
        if new_id != old_id:
            entry["id"] = new_id
            changed = True
            # Replace legacy personal display names with generic defaults
            if new_id in AGENTS:
                entry["name"] = AGENTS[new_id]
        migrated.append(entry)

    if not changed:
        return False

    _backup_once(agents_path)
    out = dict(raw)
    out["agents"] = migrated
    tmp = agents_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)
    os.replace(tmp, agents_path)
    return True


def migrate_tasks_db(db: sqlite3.Connection, db_path: str, now_iso_fn) -> dict[str, int]:
    """Migrate legacy assignee IDs in SQLite tasks/attempts/plans tables once."""
    stats = {"tasks": 0, "attempts": 0, "plans": 0}
    row = db.execute("SELECT value FROM meta WHERE key='migration_v5_generic_ids'").fetchone()
    if row is not None:
        return stats

    legacy_ids = tuple(LEGACY_AGENT_ID_MAP.keys())
    placeholders = ",".join("?" for _ in legacy_ids)
    has_legacy_tasks = db.execute(
        f"SELECT COUNT(1) FROM tasks WHERE assignee IN ({placeholders})", legacy_ids
    ).fetchone()[0]
    att_cols = {r[1] for r in db.execute("PRAGMA table_info(attempts)").fetchall()}
    att_col = "assignee" if "assignee" in att_cols else ("agent_id" if "agent_id" in att_cols else "")
    has_legacy_attempts = (
        db.execute(
            f"SELECT COUNT(1) FROM attempts WHERE {att_col} IN ({placeholders})", legacy_ids
        ).fetchone()[0]
        if att_col
        else 0
    )
    plan_cols = {r[1] for r in db.execute("PRAGMA table_info(plans)").fetchall()}
    plan_json_col = "items_json" if "items_json" in plan_cols else ("draft_json" if "draft_json" in plan_cols else "")
    has_legacy_plans = 0
    plans_to_update: list[tuple[str, str]] = []
    if plan_json_col:
        plan_rows = db.execute(f"SELECT id, {plan_json_col} FROM plans").fetchall()
        for prow in plan_rows:
            try:
                parsed = json.loads(prow[plan_json_col] or "[]")
            except Exception:
                continue
            p_changed = False
            tasks_list = parsed if isinstance(parsed, list) else (parsed.get("tasks") if isinstance(parsed, dict) else None)
            if isinstance(tasks_list, list):
                for t in tasks_list:
                    if isinstance(t, dict) and t.get("assignee") in LEGACY_AGENT_ID_MAP:
                        t["assignee"] = LEGACY_AGENT_ID_MAP[t["assignee"]]
                        p_changed = True
            if p_changed:
                has_legacy_plans += 1
                plans_to_update.append((json.dumps(parsed, ensure_ascii=False), prow["id"]))

    if has_legacy_tasks or has_legacy_attempts or has_legacy_plans:
        _backup_once(db_path)
        for old_id, new_id in LEGACY_AGENT_ID_MAP.items():
            cur = db.execute("UPDATE tasks SET assignee=? WHERE assignee=?", (new_id, old_id))
            stats["tasks"] += cur.rowcount or 0
            if att_col:
                cur = db.execute(f"UPDATE attempts SET {att_col}=? WHERE {att_col}=?", (new_id, old_id))
                stats["attempts"] += cur.rowcount or 0
        for new_json, pid in plans_to_update:
            db.execute(f"UPDATE plans SET {plan_json_col}=? WHERE id=?", (new_json, pid))
            stats["plans"] += 1

    db.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES('migration_v5_generic_ids', ?)",
        (now_iso_fn(),),
    )
    db.commit()
    return stats
