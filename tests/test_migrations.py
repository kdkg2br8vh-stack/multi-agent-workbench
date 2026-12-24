# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import os
import shutil
import sqlite3

from workbench.core import Core
from tests.helpers import mk_tmp


def test_legacy_agent_id_migration():
    """Verify legacy nizi/shuzi/wuer IDs in workbench.db and agents.json auto-migrate to agent-1/2/3."""
    d = mk_tmp("mig_")
    try:
        # 1. Initialize real schema, create a task, then downgrade DB + agents.json to legacy pre-v5 state
        c0 = Core(data_dir=d, poll_interval_s=0)
        t0 = c0.create_task({"title": "Legacy Task", "brief": "brief", "acceptance": ["ok"], "assignee": "agent-1"})
        tid = t0["id"]
        c0.close()

        db_path = os.path.join(d, "workbench.db")
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE tasks SET assignee='nizi' WHERE id=?", (tid,))
        conn.execute("DELETE FROM meta WHERE key='migration_v5_generic_ids'")
        conn.commit()
        conn.close()

        agents_path = os.path.join(d, "agents.json")
        with open(agents_path, "w", encoding="utf-8") as f:
            json.dump({
                "version": 1,
                "agents": [
                    {"id": "nizi", "name": "Legacy-1", "mode": "builtin", "builtin": True, "capabilities": ["code"], "config": {}},
                    {"id": "shuzi", "name": "Legacy-2", "mode": "builtin", "builtin": True, "capabilities": [], "config": {}},
                    {"id": "wuer", "name": "Legacy-3", "mode": "builtin", "builtin": True, "capabilities": [], "config": {}},
                ],
            }, f)

        # 2. Boot Core -> auto-migration runs
        c = Core(data_dir=d, poll_interval_s=0)
        try:
            t = c.get_task(tid)
            assert t["assignee"] == "agent-1", f"expected agent-1, got {t['assignee']}"
            aids = [a["id"] for a in c.list_agents().get("agents", [])]
            assert "agent-1" in aids and "nizi" not in aids
            assert os.path.isfile(db_path + ".bak-pre-v5")
            assert os.path.isfile(agents_path + ".bak-pre-v5")
            t2 = c.create_task({"title": "Compat Task", "brief": "brief", "acceptance": ["ok"], "assignee": "nizi"})
            assert t2["assignee"] == "agent-1"
            return "legacy IDs migrated + backup created + alias resolved"
        finally:
            c.close()
    finally:
        shutil.rmtree(d, ignore_errors=True)
