# -*- coding: utf-8 -*-
"""workbench.config —— Environment-driven paths, defaults, and constants."""
from __future__ import annotations

import os
import re
import shutil
from pathlib import Path


def _repo_root() -> Path:
    env = os.environ.get("WORKBENCH_ROOT", "").strip()
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parent.parent


REPO_ROOT: Path = _repo_root()
WEB_DIR: Path = REPO_ROOT / "web"
WEB_ASSETS_DIR: Path = WEB_DIR / "assets"
DRIVERS_DIR: Path = REPO_ROOT / "drivers"
SCRIPTS_DIR: Path = REPO_ROOT / "scripts"


def _default_data_dir() -> str:
    env = os.environ.get("WORKBENCH_DATA_DIR", "").strip()
    if env:
        return env
    # Preserve existing Windows production data directory when running locally
    legacy_local = Path(REPO_ROOT).parent.parent / "系统数据区" / "多agent工作台"
    if legacy_local.is_dir():
        return str(legacy_local)
    return str(REPO_ROOT / "data")


DEFAULT_DATA_DIR: str = _default_data_dir()
DEFAULT_HOST: str = os.environ.get("WORKBENCH_HOST", "127.0.0.1")
DEFAULT_PORT: int = int(os.environ.get("WORKBENCH_PORT", "8096"))
DEFAULT_GATEWAY_PORT: int = int(os.environ.get("WORKBENCH_GATEWAY_PORT", "3000"))
DEFAULT_UPSTREAM_PORT: int = int(os.environ.get("WORKBENCH_UPSTREAM_PORT", "3001"))

DEFAULT_PROJECT_ID: str = "default"
DEFAULT_PROJECT_ROOT: str = os.environ.get(
    "WORKBENCH_DEFAULT_PROJECT_ROOT",
    str(REPO_ROOT).replace("\\", "/"),
)


def resolve_node_exe() -> str:
    """Resolve Node.js executable via env var, PATH, or common install locations."""
    env_node = os.environ.get("WORKBENCH_NODE_EXE", "").strip()
    if env_node and os.path.isfile(env_node):
        return env_node
    found = shutil.which("node")
    if found:
        return found
    for cand in (
        os.path.join(os.environ.get("ProgramFiles", r"C:\Program Files"), "nodejs", "node.exe"),
        os.path.join(os.environ.get("LOCALAPPDATA", ""), "Programs", "nodejs", "node.exe"),
        r"D:\node.exe",
    ):
        if cand and os.path.isfile(cand):
            return cand
    return "node"


def resolve_pinned_driver_path() -> str:
    """Resolve optional external pinned WorkBuddy CDP driver path (never modified)."""
    env = os.environ.get("WORKBENCH_WORKBUDDY_DRIVER", "").strip() or os.environ.get("WORKBENCH_NIZI_DRIVER", "").strip()
    if env:
        return env
    sibling = REPO_ROOT.parent / "WorkBuddy桥" / "wb_cdp_drive.mjs"
    if sibling.is_file():
        return str(sibling)
    return ""


def resolve_workbuddy_bridge_server() -> str:
    env = os.environ.get("WORKBENCH_WORKBUDDY_BRIDGE", "").strip()
    if env:
        return env
    sibling = REPO_ROOT.parent / "WorkBuddy桥" / "wb_mcp_server.py"
    if sibling.is_file():
        return str(sibling)
    return ""


def resolve_dsh_helper_python() -> str:
    env = os.environ.get("WORKBENCH_DSH_PYTHON", "").strip()
    if env:
        return env
    sibling = REPO_ROOT.parent / "AI对话归档" / ".venv" / "Scripts" / "python.exe"
    if sibling.is_file():
        return str(sibling)
    return ""


def resolve_driver(filename: str, legacy_name: str = "") -> str:
    """Locate a CDP driver script under drivers/ with fallback to repo root."""
    p = DRIVERS_DIR / filename
    if p.is_file():
        return str(p)
    if legacy_name:
        lp = REPO_ROOT / legacy_name
        if lp.is_file():
            return str(lp)
    return str(p)


PINNED_DRIVER_PATH: str = resolve_pinned_driver_path()
PINNED_DRIVER_SHA256: str = os.environ.get(
    "WORKBENCH_PINNED_DRIVER_SHA256",
    "80b9de1e96cca986cc9dc05334ed4959639bd21e7a122270aad2f250da8fad01",
)

# Generic built-in agent IDs & display names (legacy IDs auto-migrated by workbench.migrations)
AGENTS: dict[str, str] = {
    "agent-1": "Agent-1 · WorkBuddy",
    "agent-2": "Agent-2 · QwenWork",
    "agent-3": "Agent-3 · DSH",
}
BUILTIN_AGENT_IDS: tuple[str, ...] = ("agent-1", "agent-2", "agent-3")
LEGACY_AGENT_ID_MAP: dict[str, str] = {
    "nizi": "agent-1",
    "shuzi": "agent-2",
    "wuer": "agent-3",
}

AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,23}$")
AGENT_MODES = ("builtin", "cdp", "mcp", "cli")
PROJECT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,31}$")
CAPABILITY_RE = re.compile(r"^@[a-z0-9][a-z0-9_-]{0,31}$")
CAPABILITY_TAG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
PINNED_TOKEN_RE = re.compile(r"[A-Z][A-Z0-9_-]{4,}")

HANDOFF_HEAD_CHARS = 220
HANDOFF_TAIL_CHARS = 220
HANDOFF_LEGACY_SUMMARY_CHARS = 400

REVIEW_MODES = ("manual", "rule", "coordinator")
DEFAULT_REVIEW_MODE = "manual"
DEFAULT_MAX_AUTO_RETRIES = 2
MAX_AUTO_RETRIES_CAP = 10
REVIEW_SYSTEM_PROMPT = """你是多 agent 协作工作台的自动验收评审员。只输出一个 JSON 对象，不要输出解释文字。
字段：
- decision: "accept" 或 "reject"
- checks: 数组，每项 {item: 验收标准原文, ok: true/false, reason: 简短理由}
- notes: 字符串，总体结论（≤200 字）
- reject_kind: 可选，仅 decision="reject" 时填写，取值 "remediate_fix" 或 "retry_same_task"；前者表示需要生成补救方案直接修缺陷，后者表示允许原地重跑同一任务一次
- remediate_needed: 可选布尔值；判定需要生成补救方案（而非原地重派）时为 true
- root_cause: 可选字符串（≤200 字）；remediate_needed=true 时必填，写明导致失败的根因
规则：
- 只读测试/回归/E2E 任务（无路径锁，或挂载 qa_tdd_verification_safe / readonly_probe 契约）发现产品/代码缺陷时应标 reject_kind="remediate_fix"（同时 remediate_needed=true 并填写 root_cause），由后端直接生成补救方案，不要要求原地重派空转；
- 仅当失败属于执行者偶发遗漏、原地重跑同一任务即可修正时，才标 reject_kind="retry_same_task"；
- 任何任务只要发现产品/代码/契约缺陷，均应置 remediate_needed=true 并给出 root_cause。
必须依据给出的任务说明、验收标准、本轮回执与规则校验结果做判断，不得臆造证据。"""

# T-20261226-001：Auto-Remediate 自动补救引擎
REMEDIATE_MODES = ("off", "draft", "auto")
DEFAULT_REMEDIATE_MODE = "draft"
DEFAULT_MAX_REMEDIATE_ROUNDS = 2
MAX_REMEDIATE_ROUNDS_CAP = 3
# 只读测试任务识别：无路径锁且挂载以下契约模板（或标题/说明含只读测试/回归/E2E 特征）
REMEDIATE_READONLY_PRESETS = ("qa_tdd_verification_safe", "readonly_probe")
# 硬契约 ensures 失败时直接触发补救（而非原地重跑）的断言类型
REMEDIATE_HARD_FAIL_TYPES = (
    "http_assert",
    "py_compile",
    "html_inline_js_check",
    "file_exists",
    "file_sha256_fixed",
)
REMEDIATE_BUSY_BACKOFF_S = 5.0
REMEDIATE_BUSY_MAX_RETRIES = 60

CONTRACT_ASSERT_TYPES = (
    "file_exists",
    "file_sha256_fixed",
    "http_assert",
    "py_compile",
    "html_inline_js_check",
    "receipt_regex",
)
CONTRACT_HTTP_HOSTS = ("127.0.0.1", "localhost")
CONTRACT_DEFAULT_HTTP_TIMEOUT_S = 5.0
CONTRACT_MAX_HTTP_TIMEOUT_S = 60.0
CONTRACT_PY_COMPILE_TIMEOUT_S = 30.0
CONTRACT_NODE_CHECK_TIMEOUT_S = 30.0
CONTRACT_MAX_ASSERTIONS = 64
CONTRACT_MAX_HTTP_BODY_BYTES = 256 * 1024
CONTRACT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,31}$")
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")

CONTRACT_DEFAULT_SKILL_PROMPT = (
    "【Spec-First 契约驱动开发规程】先读清本轮机械核验清单（requires/ensures 每条断言与期望值）再动手；"
    "严格分离三段工作：①实现修改（只改目标文件，不动断言/核验配置）②契约断言核验（逐条核对 ensures 期望）"
    "③最小复现自测（独立跑真实命令/接口并保留原始输出）；严禁通过篡改、绕过、弱化断言或伪造输出凑通过；"
    "交卷前逐条确认零失败项，并在回执 verify 写明核验命令与结果。"
)

STATUSES = (
    "blocked", "queued", "dispatching", "running", "needs_review",
    "accepted", "done", "rejected", "failed", "cancelled", "skipped",
)
TERMINAL = ("done", "cancelled", "skipped")
MAX_PLAN_TASKS = 50
EVENT_FIELDS = ("ts", "kind", "task_id", "attempt_no", "plan_id", "coordinator_id", "actor", "payload")

DEFAULT_COORDINATORS = {
    "version": 1,
    "active": "manual",
    "coordinators": [
        {"id": "manual", "kind": "manual", "name": "手动模式（操作员自拟草案）", "enabled": True, "config": {}},
        {"id": "antigravity-sdk", "kind": "antigravity-sdk", "name": "Google Antigravity SDK",
         "enabled": False, "config": {"model": "", "thinking_level": "", "api_key_env": ""}},
        {"id": "antigravity-cdp", "kind": "antigravity-cdp", "name": "Antigravity 桌面端（CDP 9224）",
         "enabled": False, "config": {"cdp": "http://127.0.0.1:9224", "timeout_s": 240, "type_ms": 12}},
        {"id": "openai-compatible", "kind": "openai-compatible", "name": "OpenAI 兼容 API",
         "enabled": False, "config": {"base_url": "", "api_key_env": "", "model": "", "timeout_s": 120}},
        {"id": "http-json", "kind": "http-json", "name": "HTTP JSON 规划服务",
         "enabled": False, "config": {"url": "", "headers": {}}},
        {"id": "ag-ui", "kind": "ag-ui", "name": "AG-UI 外部 agent",
         "enabled": False, "config": {"url": ""}},
        {"id": "mcp", "kind": "mcp", "name": "MCP plan 工具",
         "enabled": False, "config": {"command": "", "url": "", "tool": "plan"}},
        {"id": "antigravity-cli", "kind": "antigravity-cli", "name": "Antigravity CLI (agy -p)",
         "enabled": False, "config": {"agy_path": "", "scratch_dir": "", "model": ""}},
    ],
}
