"""Focused unit tests for decomposed provider directory coverage audit helpers."""

from __future__ import annotations

from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from scripts.research import provider_directory_coverage_audit as audit


class _SingleRowFakeConn:
    def __init__(self, row_by_metric: dict[str, Any]) -> None:
        self.row_by_metric = row_by_metric
        self.last_sql = ""

    async def fetchrow(self, sql: str, *_args: Any) -> dict[str, Any]:
        self.last_sql = sql
        return dict(self.row_by_metric)


class _AdvertisedGapFakeConn:
    async def fetchrow(self, _sql: str, resource_type: str) -> dict[str, Any]:
        if resource_type == "Location":
            return {
                "advertised_source_count": 3,
                "source_with_rows_count": 1,
                "advertised_without_rows_count": 2,
            }
        return {
            "advertised_source_count": 0,
            "source_with_rows_count": 0,
            "advertised_without_rows_count": 0,
        }

    async def fetch(self, sql: str, _resource_type: str, *_args: Any) -> list[dict[str, Any]]:
        if "LIMIT $2" in sql:
            return [
                {
                    "source_id": "src_1",
                    "org_name": "Alpha",
                    "plan_name": "Gold",
                    "canonical_api_base": "https://alpha.example/fhir",
                    "auth_type": "oauth",
                    "last_resource_import": '{"resources": {"Location": {"error": "http_401"}}}',
                }
            ]
        return [
            {"source_id": "src_1", "last_resource_import": {"resources": {"Location": {"error": "http_401"}}}},
            {"source_id": "src_2", "last_resource_import": {"resources": {"Location": {"error": "timeout"}}}},
            {"source_id": "src_3", "last_resource_import": {}},
        ]


@pytest.mark.asyncio
async def test_unified_summary_exact_overlay_and_entity_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    async def has_overlay(_conn: Any, _schema: str, table: str) -> bool:
        return table == "provider_directory_address_overlay"

    monkeypatch.setattr(audit, "_has_relation", has_overlay)
    overlay_conn = _SingleRowFakeConn(
        {
            "provider_directory_rows": 10,
            "provider_directory_keyed_rows": 8,
            "provider_directory_phone_rows": 5,
            "provider_directory_null_key_rows": 2,
            "provider_directory_source_record_id_rows": 10,
            "provider_directory_country_001_rows": 0,
            "provider_directory_country_us_rows": 10,
        }
    )
    overlay_summary = await audit._unified_summary(cast(Any, overlay_conn), "mrf", fast_probe=False)
    assert overlay_summary["summary_source"] == "provider_directory_address_overlay"
    assert overlay_summary["provider_directory_keyed_pct"] == 80.0

    async def has_unified(_conn: Any, _schema: str, table: str) -> bool:
        return table == "entity_address_unified"

    monkeypatch.setattr(audit, "_has_relation", has_unified)
    unified_conn = _SingleRowFakeConn(
        {
            "provider_directory_rows": 4,
            "provider_directory_keyed_rows": 2,
            "provider_directory_phone_rows": 1,
            "provider_directory_null_key_rows": 2,
            "provider_directory_source_record_id_rows": 3,
            "provider_directory_country_001_rows": 0,
            "provider_directory_country_us_rows": 4,
        }
    )
    unified_summary = await audit._unified_summary(cast(Any, unified_conn), "mrf", fast_probe=False)
    assert "summary_source" not in unified_summary
    assert unified_summary["provider_directory_keyed_pct"] == 50.0


@pytest.mark.asyncio
async def test_unified_summary_unavailable_when_relations_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    async def has_none(_conn: Any, _schema: str, _table: str) -> bool:
        return False

    monkeypatch.setattr(audit, "_has_relation", has_none)
    assert await audit._unified_summary(AsyncMock(), "mrf", fast_probe=False) == {"available": False}


@pytest.mark.asyncio
async def test_advertised_gap_summary_handles_missing_capability_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def is_relation_missing(_conn: Any, _schema: str, _table: str) -> bool:
        return False

    monkeypatch.setattr(audit, "_has_relation", is_relation_missing)
    assert await audit._advertised_resource_gap_summary(AsyncMock(), "mrf", sample_limit=5) == {
        "available": False,
        "resources": [],
    }

    async def has_capability(_conn: Any, _schema: str, table: str) -> bool:
        return table == "provider_directory_capability"

    async def is_column_missing(_conn: Any, _schema: str, _table: str, _col: str) -> bool:
        return False

    monkeypatch.setattr(audit, "_has_relation", has_capability)
    monkeypatch.setattr(audit, "_has_column", is_column_missing)
    assert await audit._advertised_resource_gap_summary(AsyncMock(), "mrf", sample_limit=5) == {
        "available": False,
        "resources": [],
    }


@pytest.mark.asyncio
async def test_advertised_gap_summary_counts_errors_and_parses_samples(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def has_tables(_conn: Any, _schema: str, table: str) -> bool:
        return table in {
            "provider_directory_capability",
            "provider_directory_source",
            "provider_directory_location",
        }

    async def has_column(_conn: Any, _schema: str, _table: str, _col: str) -> bool:
        return True

    monkeypatch.setattr(audit, "_has_relation", has_tables)
    monkeypatch.setattr(audit, "_has_column", has_column)
    summary = await audit._advertised_resource_gap_summary(cast(Any, _AdvertisedGapFakeConn()), "mrf", sample_limit=5)
    assert summary["available"] is True
    assert summary["advertised_source_resources"] == 3
    assert summary["advertised_without_rows"] == 2
    assert summary["advertised_auth_blocked_without_rows"] == 1
    location_entry = next(entry for entry in summary["resources"] if entry["resource_type"] == "Location")
    assert location_entry["resource_error_counts"] == {"http_401": 1, "timeout": 1}
    assert isinstance(location_entry["samples"][0]["last_resource_import"], dict)


@pytest.mark.asyncio
async def test_advertised_gap_entry_rechecks_relation_visibility_after_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    visibility_responses = iter([True, False])

    async def is_relation_visible(_conn: Any, _schema: str, _table: str) -> bool:
        return next(visibility_responses)

    captured_sqls: list[str] = []

    class RecordingGapConn:
        async def fetchrow(self, sql: str, _resource_type: str) -> dict[str, Any]:
            captured_sqls.append(sql)
            return {
                "advertised_source_count": 2,
                "source_with_rows_count": 1,
                "advertised_without_rows_count": 1,
            }

        async def fetch(self, sql: str, _resource_type: str, *_args: Any) -> list[dict[str, Any]]:
            captured_sqls.append(sql)
            return []

    monkeypatch.setattr(audit, "_has_relation", is_relation_visible)
    entry = await audit._advertised_resource_gap_entry(
        cast(Any, RecordingGapConn()),
        "mrf",
        "Location",
        "provider_directory_location",
        has_source_table=True,
        sample_limit=5,
    )
    assert entry["available"] is False
    assert len(captured_sqls) == 3
    assert captured_sqls[0].startswith("\n            WITH advertised AS (")
    assert captured_sqls[1].startswith("\n                WITH advertised AS (")
    assert captured_sqls[2].startswith("\n                WITH advertised AS (")


@pytest.mark.asyncio
async def test_build_report_respects_skip_flags_and_closes_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args = audit.parse_args(
        [
            "--pod-safe",
            "--skip-unified",
            "--skip-ptg",
            "--skip-network-resolution",
            "--skip-top-source-yield",
            "--skip-advertised-resource-gaps",
            "--skip-valid-zero-row-sources",
            "--skip-canonical-resource-summary",
            "--skip-practitioner-role-reimport-gap-summary",
        ]
    )
    closed_flags: list[bool] = []

    class FakeConn:
        async def close(self) -> None:
            closed_flags.append(True)

    monkeypatch.setattr(audit, "_connect", AsyncMock(return_value=FakeConn()))
    monkeypatch.setattr(audit, "_source_summary", AsyncMock(return_value={"available": False}))
    monkeypatch.setattr(audit, "_credential_onboarding_backlog", AsyncMock(return_value={"available": False}))
    monkeypatch.setattr(audit, "_probe_timeout_summary", AsyncMock(return_value={"available": False}))
    monkeypatch.setattr(audit, "_capability_status_counts", AsyncMock(return_value=[]))
    monkeypatch.setattr(audit, "_resource_summary", AsyncMock(return_value={}))
    monkeypatch.setattr(
        audit, "_source_catalog_retest_coverage_from_path", AsyncMock(return_value={"available": False})
    )

    report = await audit.build_report(args)
    assert closed_flags == [True]
    for skipped_key in (
        "source_resource_coverage_summary",
        "source_semantic_readiness_summary",
        "practitioner_role_reimport_gap_summary",
        "canonical_resource_summary",
        "unified_summary",
        "network_resolution_summary",
        "plan_network_context_summary",
        "network_catalog_summary",
        "alias_fanout_summary",
        "advertised_resource_gap_summary",
        "valid_sources_without_resource_rows",
    ):
        assert report[skipped_key]["skipped"] is True
    assert report["top_source_yield"] == []


def _credential_backlog_fixture() -> dict[str, Any]:
    groups = [
        {
            "source_host": f"host-{idx}.example",
            "probe_status": "auth_required",
            "auth_type": "oauth",
            "reason": "401",
            "source_count": 1,
            "credential_rule_candidate_source_count": 1,
            "endpoint_discovery_needed_source_count": 0,
            "sample_api_base_count": 1,
            "api_base_count": 1,
            "regulated_market_source_count": 1,
            "credential_configured_source_count": 1,
            "credential_secret_ready_source_count": 0,
            "credential_config_missing_source_count": 0,
            "credential_secret_missing_source_count": 1,
            "sample_payers": ["Payer"],
            "sample_missing_credential_payers": ["Payer"],
            "sample_missing_secret_env_vars": ["ENV_VAR"],
        }
        for idx in range(audit.CREDENTIAL_BACKLOG_MARKDOWN_GROUP_LIMIT + 2)
    ]
    return {
        "available": True,
        "blocked_source_count": 52,
        "group_count": 52,
        "credential_config_source": "env",
        "credential_configured_source_count": 52,
        "credential_config_missing_source_count": 0,
        "credential_rule_candidate_source_count": 52,
        "endpoint_discovery_needed_source_count": 0,
        "credential_secret_ready_source_count": 0,
        "credential_secret_missing_source_count": 52,
        "groups": groups,
    }


def _source_and_readiness_fixture() -> dict[str, Any]:
    return {
        "generated_at": "2027-01-01T00:00:00Z",
        "schema": "mrf",
        "ptg_plan_filter": "plan_1",
        "semantic_source_selection": {
            "selection_active": True,
            "source_count": 1,
            "manifest_path": "manifest.json",
            "selected_entry_ids": ["entry_a"],
            "source_ids": ["src_1"],
        },
        "source_summary": {
            "available": True,
            "source_count": 10,
            "live_valid_count": 8,
            "live_valid_pct": 80.0,
            "live_auth_required_count": 1,
            "auth_required_pct": 10.0,
            "live_timeout_count": 1,
            "timeout_pct": 10.0,
            "live_credential_or_gateway_non_fhir_count": 0,
            "live_valid_non_fhir_count": 0,
            "api_base_count": 10,
            "api_base_pct": 100.0,
        },
        "serving_readiness": {
            "status": "fail",
            "required_pass_count": 1,
            "required_fail_count": 1,
            "checks": [{"name": "chk", "status": "fail", "required": True, "reason": "gap", "metrics": {"a": 1}}],
        },
    }


def _retest_and_timeout_fixture() -> dict[str, Any]:
    return {
        "probe_timeout_summary": {
            "available": True,
            "timeout_source_count": 1,
            "host_count": 1,
            "groups": [
                {
                    "source_host": "slow.example",
                    "auth_type": "none",
                    "source_count": 1,
                    "sample_api_bases": ["https://slow.example"],
                    "sample_payers": ["Slow"],
                    "sample_errors": ["timeout"],
                }
            ],
        },
        "credential_onboarding_backlog": _credential_backlog_fixture(),
        "source_catalog_retest_coverage": {
            "available": True,
            "covered_count": 1,
            "checked_result_count": 2,
            "missing_result_count": 1,
            "importable_covered_count": 1,
            "importable_checked_result_count": 1,
            "credential_gated_covered_count": 0,
            "credential_gated_checked_result_count": 1,
            "unchecked_result_count": 1,
            "recovered_unchecked_result_count": 0,
            "uncovered_unchecked_result_count": 1,
            "uncovered_unchecked_clusters": [
                {
                    "source_host": "err.example",
                    "classification": "http_500",
                    "result_count": 1,
                    "sample_status_codes": [500],
                    "sample_api_bases": ["https://err.example"],
                    "sample_payers": ["Err"],
                }
            ],
        },
    }


def _source_coverage_fixture() -> dict[str, Any]:
    return {
        "source_resource_coverage_summary": {
            "available": True,
            "counts_are_sampled": True,
            "sources_with_resource_rows": 8,
            "source_count": 10,
            "resource_source_pct": 80.0,
            "sources_with_location_rows": 7,
            "location_source_pct": 70.0,
            "sources_with_valid_npi_organization_address_rows": 2,
            "valid_npi_organization_address_rows": 40,
            "unified_available": True,
            "projection_counts_exact": True,
            "sources_with_unified_rows": 6,
            "unified_source_pct": 60.0,
            "sources_with_keyed_unified_rows": 5,
            "keyed_unified_source_pct": 50.0,
            "catalog_only_source_count": 2,
            "catalog_only_samples": [{"org_name": "Cat", "last_probe_status": "valid"}],
            "sources_with_location_rows_without_unified_rows": 1,
            "location_without_unified_samples": [{"org_name": "Loc", "location_rows": 5, "keyed_location_rows": 0}],
            "sources_with_valid_npi_organization_address_rows_without_unified_rows": 1,
            "organization_address_without_unified_samples": [
                {"org_name": "Org", "organization_address_rows": 4, "valid_npi_organization_address_rows": 2}
            ],
        },
        "source_semantic_readiness_summary": {
            "summary_source": "bounded_per_source_exists_probes",
            "scope": "maintained_manifest_source_ids",
            "semantic_ready_source_count": 1,
            "sampled_source_count": 1,
            "source_row_limit": 500,
            "samples": [{"org_name": "Sem", "has_raw_resource_rows": True, "semantic_readiness_gaps": []}],
        },
    }


def _canonical_and_unified_fixture() -> dict[str, Any]:
    return {
        "canonical_resource_summary": {
            "available": True,
            "canonical_rows": 10,
            "source_edge_rows": 12,
            "edge_surplus_rows": 2,
            "resources": [
                {
                    "resource_type": "Location",
                    "canonical_rows": 10,
                    "source_edge_rows": 12,
                    "edge_surplus_rows": 2,
                    "source_count": 2,
                    "canonical_api_base_count": 2,
                }
            ],
        },
        "unified_summary": {
            "available": True,
            "counts_are_lower_bounds": True,
            "summary_source": "provider_directory_address_overlay_fast_probe",
            "provider_directory_rows": 1,
            "provider_directory_keyed_rows": 1,
            "provider_directory_phone_rows": 1,
            "provider_directory_source_record_id_rows": 1,
            "provider_directory_country_001_rows": 0,
        },
    }


def _network_and_gap_sections_fixture() -> dict[str, Any]:
    return {
        "ptg_summary": {
            "ptg_corroboration": {
                "available": True,
                "corroboration_rows": 5,
                "plan_context_match_rows": 3,
                "resolved_network_match_rows": 2,
            },
            "ptg_network_name_overlap": {
                "available": True,
                "matched_plan_network_names": 1,
                "provider_directory_plan_network_names": 2,
                "provider_directory_network_match_pct": 50.0,
                "matched_plan_pairs": 1,
                "plan_pairs_with_both_network_sets": 2,
                "plan_pair_match_pct": 50.0,
                "samples": [
                    {
                        "provider_directory_org_name": "Payer",
                        "provider_directory_network_name": "Net",
                        "plan_pair_count": 1,
                        "sample_ptg_network_names": ["PTG Net"],
                    }
                ],
            },
        },
        "network_resolution_summary": {
            "available": True,
            "resolved_network_refs": 1,
            "distinct_network_refs": 2,
            "resolved_network_ref_pct": 50.0,
            "top_unresolved_refs": [{"org_name": "U", "ref": "Organization/1", "reference_count": 2}],
        },
        "plan_network_context_summary": {
            "available": True,
            "sources_with_insurance_plans": 1,
            "insurance_plan_source_pct": 10.0,
            "sources_with_any_network_refs": 1,
            "network_ref_source_pct": 10.0,
            "resolved_network_refs": 1,
            "distinct_network_refs": 2,
            "resolved_network_ref_pct": 50.0,
            "samples": [{"org_name": "Plan", "insurance_plan_rows": 1, "sample_resolved_network_names": ["PPO"]}],
        },
        "network_catalog_summary": {
            "available": True,
            "network_catalog_rows": 2,
            "network_catalog_source_count": 1,
            "rows_with_issuer_network_match_key": 2,
            "issuer_network_match_key_pct": 100.0,
            "samples": [{"source_org_name": "Cat", "network_count": 2, "sample_network_names": ["HMO"]}],
        },
    }


def _tail_sections_fixture() -> dict[str, Any]:
    return {
        "advertised_resource_gap_summary": {
            "available": True,
            "advertised_without_rows": 1,
            "advertised_source_resources": 2,
            "advertised_with_rows_pct": 50.0,
            "advertised_auth_blocked_without_rows": 1,
            "resources": [
                {
                    "resource_type": "Location",
                    "advertised_source_count": 2,
                    "source_with_rows_count": 1,
                    "advertised_without_rows_count": 1,
                    "auth_blocked_without_rows_count": 1,
                    "resource_error_counts": {"http_401": 1},
                }
            ],
        },
        "alias_fanout_summary": {
            "available": True,
            "excess_source_resource_rows": 3,
            "resource_count": 1,
            "resources": [
                {
                    "resource_type": "Location",
                    "samples": [{"api_base": "https://fan.example", "source_count": 2, "sample_org_name": "Fan"}],
                }
            ],
        },
        "gaps": ["missing location projection"],
        "capability_status_counts": [{"probe_status": "valid", "count": 8}],
        "valid_sources_without_resource_rows": {
            "resource_auth_required_source_count": 1,
            "source_count": 1,
            "resource_error_counts": {"http_401": 1},
            "samples": [
                {"org_name": "Zero", "last_resource_import": {"resources": {"Location": {"error": "http_401"}}}}
            ],
        },
        "top_source_yield": [
            {"org_name": "Top", "last_probe_status": "valid", "resource_rows": 9, "resource_counts": {"Location": 9}}
        ],
    }


def test_render_markdown_covers_all_sections_and_skipped_variants() -> None:
    full_report = {
        **_source_and_readiness_fixture(),
        **_retest_and_timeout_fixture(),
        **_source_coverage_fixture(),
        **_canonical_and_unified_fixture(),
        **_network_and_gap_sections_fixture(),
        **_tail_sections_fixture(),
    }
    full_markdown = audit.render_markdown(full_report)
    for heading in (
        "## Summary",
        "## Gaps",
        "## Serving Readiness Gate",
        "## Capability Status",
        "## Credential/Onboarding Backlog",
        "## Retest Source Discovery Backlog",
        "## Probe Timeout Backlog",
        "## PTG/FHIR Network Name Overlap Gaps",
        "## Top Unresolved Network Refs",
        "## Provider Directory Plan/Network Context",
        "## Provider Directory Network Catalog",
        "## Advertised Resource Import Gaps",
        "## Valid Metadata With No Imported Rows",
        "## Per-Source Semantic Readiness",
        "## Source Resource/Search Coverage",
        "## Top Source Yield",
        "## Alias Fan-Out",
        "## Canonical Resource Storage",
    ):
        assert heading in full_markdown
    assert "2 additional credential/onboarding group(s) omitted" in full_markdown

    skipped_markdown = audit.render_markdown(
        {
            "generated_at": "2027-01-01T00:00:00Z",
            "schema": "mrf",
            "source_resource_coverage_summary": {"skipped": True, "reason": "pod-safe"},
            "canonical_resource_summary": {"available": False, "reason": "missing"},
            "unified_summary": {"skipped": True, "reason": "skip-unified"},
            "ptg_summary": {
                "ptg_corroboration": {"skipped": True, "reason": "skip-ptg"},
                "ptg_network_name_overlap": {"skipped": True, "reason": "skip-ptg"},
            },
            "network_resolution_summary": {"skipped": True, "reason": "skip-net"},
            "plan_network_context_summary": {"skipped": True, "reason": "skip-net"},
            "network_catalog_summary": {"skipped": True, "reason": "skip-net"},
            "advertised_resource_gap_summary": {"skipped": True, "reason": "skip-adv"},
            "alias_fanout_summary": {"skipped": True, "reason": "skip-yield"},
        }
    )
    assert "source/resource coverage: skipped (pod-safe)" in skipped_markdown
    assert "canonical resource storage: unavailable (missing)" in skipped_markdown
    assert "alias fan-out: skipped (skip-yield)" in skipped_markdown
