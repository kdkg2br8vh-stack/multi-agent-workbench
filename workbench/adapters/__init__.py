# -*- coding: utf-8 -*-
"""workbench.adapters —— Unified execution adapter registry."""
from __future__ import annotations

from workbench.adapters.base import (
    AgentAdapter,
    RECEIPT_END,
    RECEIPT_START,
    UnimplementedAdapter,
    _format_contract_discipline,
    _format_open_contract_goals,
    _format_project_memory,
    _format_upstream_context,
    build_dispatch_text,
    find_node,
    now_iso,
    parse_receipt,
)
from workbench.adapters.cdp import (
    GenericCdpAdapter,
    NiziAdapter,
    WorkBuddyCdpAdapter,
    _CdpFilterProxy,
    build_natural_dispatch_text,
    filter_cdp_targets,
    is_main_workbuddy_target,
    is_office_preview_target,
)
from workbench.adapters.cli import GenericCliAdapter
from workbench.adapters.dsh import (
    DEFAULT_DSH_HELPER_PYTHON,
    DEFAULT_DSH_SESSION,
    DEFAULT_DSH_SESSIONS_DIR,
    DSHAdapter,
)
from workbench.adapters.mcp import GenericMcpAdapter
from workbench.adapters.mock import MockAdapter

__all__ = [
    "AgentAdapter",
    "UnimplementedAdapter",
    "DSHAdapter",
    "NiziAdapter",
    "WorkBuddyCdpAdapter",
    "GenericCdpAdapter",
    "GenericMcpAdapter",
    "GenericCliAdapter",
    "MockAdapter",
    "RECEIPT_START",
    "RECEIPT_END",
    "now_iso",
    "parse_receipt",
    "_format_contract_discipline",
    "_format_open_contract_goals",
    "_format_project_memory",
    "_format_upstream_context",
    "build_dispatch_text",
    "build_natural_dispatch_text",
    "find_node",
    "filter_cdp_targets",
    "is_main_workbuddy_target",
    "is_office_preview_target",
    "_CdpFilterProxy",
    "DEFAULT_DSH_SESSION",
    "DEFAULT_DSH_SESSIONS_DIR",
    "DEFAULT_DSH_HELPER_PYTHON",
]
