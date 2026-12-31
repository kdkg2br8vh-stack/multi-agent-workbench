# -*- coding: utf-8 -*-
from __future__ import annotations

import datetime as _dt
import glob
import hashlib
import json
import os
import queue
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from workbench.adapters import (
    AgentAdapter,
    DSHAdapter,
    GenericCdpAdapter,
    GenericCliAdapter,
    GenericMcpAdapter,
    NiziAdapter,
    UnimplementedAdapter,
    now_iso,
    parse_receipt,
)
from workbench.config import (
    AGENTS,
    AGENT_ID_RE,
    AGENT_MODES,
    BUILTIN_AGENT_IDS,
    CAPABILITY_RE,
    CAPABILITY_TAG_RE,
    CONTRACT_ASSERT_TYPES,
    CONTRACT_DEFAULT_HTTP_TIMEOUT_S,
    CONTRACT_DEFAULT_SKILL_PROMPT,
    CONTRACT_HTTP_HOSTS,
    CONTRACT_ID_RE,
    CONTRACT_MAX_ASSERTIONS,
    CONTRACT_MAX_HTTP_BODY_BYTES,
    CONTRACT_MAX_HTTP_TIMEOUT_S,
    CONTRACT_NODE_CHECK_TIMEOUT_S,
    CONTRACT_PY_COMPILE_TIMEOUT_S,
    DEFAULT_COORDINATORS,
    DEFAULT_DATA_DIR,
    DEFAULT_MAX_AUTO_RETRIES,
    DEFAULT_PROJECT_ID,
    DEFAULT_PROJECT_ROOT,
    DEFAULT_REVIEW_MODE,
    EVENT_FIELDS,
    HANDOFF_HEAD_CHARS,
    HANDOFF_LEGACY_SUMMARY_CHARS,
    HANDOFF_TAIL_CHARS,
    LEGACY_AGENT_ID_MAP,
    MAX_AUTO_RETRIES_CAP,
    MAX_PLAN_TASKS,
    PINNED_DRIVER_PATH,
    PINNED_DRIVER_SHA256,
    PINNED_TOKEN_RE,
    PROJECT_ID_RE,
    REPO_ROOT,
    REVIEW_MODES,
    REVIEW_SYSTEM_PROMPT,
    SHA256_RE as _SHA256_RE,
    STATUSES,
    TERMINAL,
    resolve_node_exe,
)
from workbench.coordinators import (
    CoordinatorError,
    DEFAULT_CONSTRAINTS as COORDINATOR_CONSTRAINTS,
    PROTOCOL as COORDINATOR_PROTOCOL,
    extract_json_object,
    make_coordinator,
)
from workbench.memory import wiki as wb_memory
from workbench.migrations import migrate_agents_json, migrate_tasks_db, resolve_legacy_agent_id
from workbench.models import (
    WorkbenchError,
    _dep_satisfied,
    _dumps,
    contract_assertion_expect,
    contract_assertion_summary,
    contract_assertion_target,
    default_contract_templates,
    is_absolute_lock_path,
    lock_paths_conflict,
    mask_agent_config,
    normalize_acceptance,
    normalize_assertion_list,
    normalize_capabilities,
    normalize_contract_assertion,
    normalize_contract_template,
    normalize_lock_path,
    normalize_locks,
    resolve_lock_path_for_root,
)

_CONTRACT_WB_DIR = str(REPO_ROOT)

from workbench.core.agents import AgentsMixin
from workbench.core.contracts import ContractsMixin
from workbench.core.memory_bridge import MemoryBridgeMixin
from workbench.core.plans import PlansMixin
from workbench.core.projects import ProjectsMixin
from workbench.core.reviewer import ReviewerMixin
from workbench.core.scheduler import SchedulerMixin
from workbench.core.storage import StorageMixin
from workbench.core.tasks import TasksMixin
from workbench.storage import DuckDbAnalytics, FtsIndex, LtxManager


class Core(
    ProjectsMixin,
    MemoryBridgeMixin,
    AgentsMixin,
    StorageMixin,
    ContractsMixin,
    TasksMixin,
    ReviewerMixin,
    PlansMixin,
    SchedulerMixin,
):
    def __init__(
        self,
        data_dir: str | None = None,
        adapters: dict | None = None,
        dispatch_timeout_s: float | None = None,
        poll_interval_s: float | None = None,
    ):
        self.data_dir = Path(data_dir or os.environ.get("WOEK_WB_DATA") or DEFAULT_DATA_DIR)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "workbench.db"
        self.events_path = self.data_dir / "events.jsonl"
        self.coordinators_path = self.data_dir / "coordinators.json"
        self.agents_path = self.data_dir / "agents.json"
        self.contracts_path = self.data_dir / "contracts.json"
        self.projects_path = self.data_dir / "projects.json"
        self.lock = threading.RLock()
        self._tick_lock = threading.Lock()
        self._events_lock = threading.Lock()
        self._sub_lock = threading.Lock()
        self.subscribers: list[queue.Queue] = []
        self.started_at = time.time()
        self.dispatch_timeout_s = float(
            dispatch_timeout_s if dispatch_timeout_s is not None
            else os.environ.get("WOEK_WB_DISPATCH_TIMEOUT_S", 3600)
        )
        self.dispatch_idle_timeout_s = float(
            os.environ.get("WOEK_WB_DISPATCH_IDLE_TIMEOUT_S", 900)
        )
        self.poll_interval_s = float(
            poll_interval_s if poll_interval_s is not None
            else os.environ.get("WOEK_WB_POLL_INTERVAL_S", 2.0)
        )
        self._last_poll: dict = {}
        self._last_progress: dict = {}
        self._coord_adapters: dict = {}
        self._coord_health_cache: dict = {}
        self._agent_health_cache: dict = {}
        self._agent_busy_cache: dict = {}
        self._cli_presets_cache = None
        self._probe_inflight: set = set()
        self._probe_inflight_lock = threading.Lock()
        self._probe_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="wb-probe")
        self._review_queue: list = []       # 自动验收待处理队列 (task_id, attempt_no, source)
        self._review_lock = threading.Lock()
        self._remediate_queue: list = []    # T-20261226-001：补救方案生成待重试队列（指挥官繁忙 5s 退避）
        self._remediate_lock = threading.Lock()
        self._remediate_busy: dict = {}     # (task_id, attempt_no) → 连续繁忙退避次数（最多 60）
        self._remediate_inflight: set = set()
        self._lock_wait_sig: dict = {}      # task_id → 上次审计的 lock_holders 签名（去重不刷屏）
        self._lock_wait_lock = threading.Lock()
        self._contract_block_sig: dict = {}  # task_id → 上次审计的 requires 失败签名（去重不刷屏）
        self._contract_block_lock = threading.Lock()
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=15)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()
        migrate_tasks_db(self.conn, str(self.db_path), now_iso)
        if not self.events_path.exists():
            self.events_path.write_text("", encoding="utf-8")
        self._event_seq = self._count_event_lines()
        self._agent_defs: dict = {}
        self._agent_order: list = []
        self._load_agents()
        self._contract_defs: dict = {}
        self._contract_order: list = []
        self._load_contracts()
        self._project_defs: dict = {}
        self._project_order: list = []
        self._load_projects()
        self.adapters = {}
        for aid in self._agent_order:
            d = self._agent_defs[aid]
            if adapters is not None and aid in adapters:
                self.adapters[aid] = adapters[aid]
            else:
                self.adapters[aid] = self._build_adapter_for(d)
        self._init_coordinators()
        self.fts = FtsIndex()
        self.ltx = LtxManager(self.data_dir, self.db_path, now_iso)
        self.analytics = DuckDbAnalytics(
            self.db_path,
            self.events_path,
            lambda: self.ltx.get_config(mask_secrets=False).get("parquet_dir") or str(self.data_dir / "parquet"),
            now_iso,
        )
        with self.lock:
            self.fts.init_schema(self.conn)
            self.rebuild_fts_index()
        if self.ltx.get_config(mask_secrets=False).get("litestream_enabled"):
            self.ltx.start_litestream()

    # ------------------------------------------------------------------ setup
    def _default_adapters(self) -> dict:
        return {aid: self._build_adapter_for(d) for aid, d in self._agent_defs.items()}
