# -*- coding: utf-8 -*-
"""tests.runner —— Runs all modular workbench self-test suites."""
from __future__ import annotations

import sys
import time
import traceback

from tests.test_adapters import (
    test_antigravity_cdp_probe,
    test_cli_presets_env_probe,
    test_dsh_real_transcript_helper,
    test_dynamic_agent_registry,
    test_generic_cdp_adapter,
    test_generic_cli_adapter,
    test_generic_mcp_adapter,
    test_nizi_adapter_readonly,
)
from tests.test_auto_remediate import (
    test_remediate_busy_backoff_and_cap,
    test_remediate_contract_assertion_split,
    test_remediate_guards_budget_dedup_pause,
    test_remediate_manual_http_and_failed_entries,
    test_remediate_readonly_review_no_spin,
    test_remediate_retry_same_task_once_then_force,
    test_remediate_settings_and_modes,
)
from tests.test_contracts import (
    test_contract_verification_engine,
    test_generic_project_contracts,
    test_spec_first_contract_discipline,
)
from tests.test_coordinators_review import (
    test_capability_pool_routing,
    test_confirmation_gate_closure,
    test_coordinators_hot_switch_mock,
    test_plan_preflight_and_recover,
    test_review_busy_retry_and_midstream_guards,
    test_review_mode_coordinator_and_retry_cap,
    test_review_mode_settings_and_rule,
)
from tests.test_core_tasks import (
    test_auto_summary,
    test_dependency_block_unblock,
    test_lock_path_mutex_scheduling,
    test_manual_receipt_and_round_isolation,
    test_receipt_parse_unit,
    test_restart_recovery_no_resend,
    test_scheduler_pause_and_upstream_context,
    test_state_machine_flow,
    test_structured_handoff_envelope,
)
from tests.test_migrations import test_legacy_agent_id_migration
from tests.test_projects_memory import (
    test_project_memory_wiki,
    test_project_workspace_isolation,
)
from tests.test_server_http import (
    test_chat_and_agui_sse,
    test_http_api_sse,
)
from tests.test_storage_stack import (
    test_security_hardening,
    test_storage_stack_fts_ltx_s3_duckdb,
    test_uploads_and_attachments,
)

TESTS = [
    ("legacy_agent_id_migration", test_legacy_agent_id_migration),
    ("cli_presets_env_probe", test_cli_presets_env_probe),
    ("generic_project_contracts", test_generic_project_contracts),
    ("project_memory_wiki", test_project_memory_wiki),
    ("project_workspace_isolation", test_project_workspace_isolation),
    ("receipt_parse_unit", test_receipt_parse_unit),
    ("state_machine_flow", test_state_machine_flow),
    ("dependency_block_unblock", test_dependency_block_unblock),
    ("confirmation_gate_closure", test_confirmation_gate_closure),
    ("restart_recovery_no_resend", test_restart_recovery_no_resend),
    ("manual_receipt_and_round_isolation", test_manual_receipt_and_round_isolation),
    ("http_api_sse", test_http_api_sse),
    ("dsh_real_transcript_helper", test_dsh_real_transcript_helper),
    ("coordinators_hot_switch_mock", test_coordinators_hot_switch_mock),
    ("nizi_adapter_readonly", test_nizi_adapter_readonly),
    ("antigravity_cdp_probe", test_antigravity_cdp_probe),
    ("chat_and_agui_sse", test_chat_and_agui_sse),
    ("review_mode_settings_and_rule", test_review_mode_settings_and_rule),
    ("review_mode_coordinator_and_retry_cap", test_review_mode_coordinator_and_retry_cap),
    ("lock_path_mutex_scheduling", test_lock_path_mutex_scheduling),
    ("auto_summary", test_auto_summary),
    ("generic_cdp_adapter", test_generic_cdp_adapter),
    ("generic_mcp_adapter", test_generic_mcp_adapter),
    ("dynamic_agent_registry", test_dynamic_agent_registry),
    ("scheduler_pause_and_upstream_context", test_scheduler_pause_and_upstream_context),
    ("structured_handoff_envelope", test_structured_handoff_envelope),
    ("capability_pool_routing", test_capability_pool_routing),
    ("plan_preflight_and_recover", test_plan_preflight_and_recover),
    ("contract_verification_engine", test_contract_verification_engine),
    ("generic_cli_adapter", test_generic_cli_adapter),
    ("spec_first_contract_discipline", test_spec_first_contract_discipline),
    ("storage_stack_fts_ltx_s3_duckdb", test_storage_stack_fts_ltx_s3_duckdb),
    ("uploads_and_attachments", test_uploads_and_attachments),
    ("security_hardening", test_security_hardening),
    ("review_busy_retry_and_midstream_guards", test_review_busy_retry_and_midstream_guards),
    ("remediate_settings_and_modes", test_remediate_settings_and_modes),
    ("remediate_readonly_review_no_spin", test_remediate_readonly_review_no_spin),
    ("remediate_retry_same_task_once_then_force", test_remediate_retry_same_task_once_then_force),
    ("remediate_contract_assertion_split", test_remediate_contract_assertion_split),
    ("remediate_guards_budget_dedup_pause", test_remediate_guards_budget_dedup_pause),
    ("remediate_manual_http_and_failed_entries", test_remediate_manual_http_and_failed_entries),
    ("remediate_busy_backoff_and_cap", test_remediate_busy_backoff_and_cap),
]


def main(argv=None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    selected = set(args) if args else None
    passed = 0
    failed = 0
    for name, fn in TESTS:
        if selected and name not in selected:
            continue
        t0 = time.perf_counter()
        try:
            detail = fn()
            dt = (time.perf_counter() - t0) * 1000
            print(f"[PASS] {name:40s} ({dt:6.1f} ms)  {detail or ''}", flush=True)
            passed += 1
        except Exception as e:
            dt = (time.perf_counter() - t0) * 1000
            print(f"[FAIL] {name:40s} ({dt:6.1f} ms)  {e}", flush=True)
            traceback.print_exc()
            failed += 1
    print("\nSUMMARY PASS=%d FAIL=%d" % (passed, failed), flush=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
