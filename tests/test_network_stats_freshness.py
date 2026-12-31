"""Tests for last_updated_at and last_update_check_at in source outcomes and NetworkStatsSummary."""

from __future__ import annotations

import datetime as dt
import subprocess
import sys
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_source_catalog_projection import current_outcome_summary
from api.provider_directory_source_outcomes import _CurrentPublishedDataset
from api.provider_specialty_static import PRIMARY_CARE_TAXONOMY_CODES
from process.network_stats_contract import PRIMARY_CARE_CODES, validate_network_stats_summary_document
from process.network_stats_freshness import (
    NETWORK_STATS_FRESHNESS_HEADER,
    FreshnessReadScope,
    empty_network_stats_freshness,
    is_stats_freshness_requested,
    resolve_network_stats_freshness,
)
from process.network_stats_read import (
    empty_network_stats_summary,
    parse_network_stats_http_query,
    parse_network_stats_post_query,
)


def test_source_outcome_summary_exposes_import_and_check_dates() -> None:
    """Verify current_outcome_summary emits last_updated_at and last_update_check_at when last_probed_at is present."""
    published_dt = dt.datetime(2026, 12, 1, 8, 0, tzinfo=dt.UTC)
    checked_dt = dt.datetime(2026, 12, 6, 12, 30, tzinfo=dt.UTC)
    probed_dataset = _CurrentPublishedDataset(
        source_ids=("synthetic-src",),
        endpoint_id="synthetic-ep",
        dataset_id="ds-1",
        acquisition_root_run_id="00000000-0000-4000-8000-000000000001",
        previous_dataset_id=None,
        dataset_hash="a" * 64,
        status="published",
        is_current=True,
        sealed_at=published_dt,
        validated_at=published_dt,
        published_at=published_dt,
        resource_count=42,
        publication_metadata={},
        last_probed_at=checked_dt,
    )
    probed_summary_by_field = current_outcome_summary(probed_dataset)
    assert probed_summary_by_field["published_at"] == "2026-12-01T08:00:00+00:00"
    assert probed_summary_by_field["last_updated_at"] == "2026-12-01T08:00:00+00:00"
    assert probed_summary_by_field["last_update_check_at"] == "2026-12-06T12:30:00+00:00"

    unprobed_dataset = _CurrentPublishedDataset(
        source_ids=("synthetic-src",),
        endpoint_id="synthetic-ep",
        dataset_id="ds-2",
        acquisition_root_run_id=None,
        previous_dataset_id=None,
        dataset_hash="b" * 64,
        status="published",
        is_current=True,
        sealed_at=published_dt,
        validated_at=published_dt,
        published_at=published_dt,
        resource_count=42,
        publication_metadata={},
        last_probed_at=None,
    )
    unprobed_summary_by_field = current_outcome_summary(unprobed_dataset)
    assert unprobed_summary_by_field["published_at"] == "2026-12-01T08:00:00+00:00"
    assert "last_updated_at" not in unprobed_summary_by_field
    assert "last_update_check_at" not in unprobed_summary_by_field


def test_network_stats_summary_contract_and_query_freshness_opt_in() -> None:
    """Verify 13-key default and 15-key freshness NetworkStatsSummary validation and query parsing."""
    legacy_summary_by_field = empty_network_stats_summary()
    assert len(legacy_summary_by_field) == 13
    validate_network_stats_summary_document(legacy_summary_by_field)

    fresh_summary_by_field = {**empty_network_stats_summary(), **empty_network_stats_freshness()}
    assert len(fresh_summary_by_field) == 15
    assert fresh_summary_by_field["last_updated_at"] is None
    assert fresh_summary_by_field["last_update_check_at"] is None
    validate_network_stats_summary_document(fresh_summary_by_field)

    populated_summary_by_field = {
        **fresh_summary_by_field,
        "last_updated_at": "2026-12-01T08:00:00Z",
        "last_update_check_at": "2026-12-06T12:30:00Z",
    }
    validate_network_stats_summary_document(populated_summary_by_field)

    with pytest.raises(ValueError):
        validate_network_stats_summary_document(
            {
                **fresh_summary_by_field,
                "last_updated_at": "2026-12-06T12:30:00Z",
                "last_update_check_at": "2026-12-01T08:00:00Z",
            }
        )

    fake_req = SimpleNamespace(
        body=b"",
        query_string="network_ids=42&include_freshness=true",
        headers={NETWORK_STATS_FRESHNESS_HEADER: "1"},
    )
    assert is_stats_freshness_requested(fake_req) is True
    parsed_get = parse_network_stats_http_query(fake_req)
    assert parsed_get.include_freshness is True
    parsed_post, _ = parse_network_stats_post_query({"network_ids": [42], "include_freshness": True})
    assert parsed_post.include_freshness is True
    default_post, _ = parse_network_stats_post_query({"network_ids": [42]}, default_include_freshness=True)
    assert default_post.include_freshness is True
    explicit_false_post, _ = parse_network_stats_post_query(
        {"network_ids": [42], "include_freshness": False}, default_include_freshness=True
    )
    assert explicit_false_post.include_freshness is False


@pytest.mark.asyncio
async def test_resolve_network_stats_freshness_aggregates_bindings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify resolve_network_stats_freshness computes max(last_updated_at) and max(last_update_check_at)."""
    t_import = dt.datetime(2026, 12, 2, 9, 0, tzinfo=dt.UTC)
    t_check = dt.datetime(2026, 12, 6, 14, 0, tzinfo=dt.UTC)
    monkeypatch.setattr(
        "process.network_stats_freshness._resolve_catalog_coordinates",
        AsyncMock(return_value=("fhir_cat_1", "gen_1", None)),
    )
    monkeypatch.setattr(
        "process.network_stats_freshness._fetch_network_binding_sources",
        AsyncMock(return_value=({42: ("synthetic-fhir",)}, {42: t_import})),
    )
    monkeypatch.setattr(
        "process.network_stats_freshness._fetch_live_source_freshness",
        AsyncMock(return_value=({"synthetic-fhir": t_check}, {"synthetic-fhir": t_import})),
    )
    fake_conn = SimpleNamespace(fetchval=AsyncMock(), fetch=AsyncMock())
    scope = FreshnessReadScope(
        control_schema="registry_ctrl",
        fhir_catalog_schema="fhir_cat_1",
        metadata_generation="gen_1",
        is_historical_pin=False,
    )
    freshness_by_net = await resolve_network_stats_freshness(fake_conn, (42, 99), scope)
    assert freshness_by_net[42] == {
        "last_updated_at": "2026-12-02T09:00:00Z",
        "last_update_check_at": "2026-12-06T14:00:00Z",
    }
    assert freshness_by_net[99] == {"last_updated_at": None, "last_update_check_at": None}


@pytest.mark.asyncio
async def test_source_probe_column_upgrade_is_idempotent() -> None:
    """Verify record_source_update_check_timestamp upgrades legacy tables once before updating."""
    from contextlib import asynccontextmanager

    from process.provider_directory_incremental_baseline import record_source_update_check_timestamp

    executed_statements: list[str] = []
    present_columns: set[str] = {"source_id", "endpoint_id"}

    @asynccontextmanager
    async def fake_transaction():
        yield None

    async def fake_all(sql_text: str, **_params: Any) -> list[dict[str, str]]:
        assert "information_schema.columns" in sql_text
        return [{"column_name": col_name} for col_name in sorted(present_columns)]

    async def fake_status(sql_text: str, **_params: Any) -> str:
        executed_statements.append(sql_text)
        if "ALTER TABLE" in sql_text:
            present_columns.update({"last_probed_at", "last_probe_run_id", "last_probe_error", "updated_at"})
        return "OK"

    fake_db = SimpleNamespace(all=fake_all, status=fake_status, transaction=fake_transaction)
    checked_dt = dt.datetime(2026, 12, 6, 16, 0, tzinfo=dt.UTC)
    await record_source_update_check_timestamp(
        fake_db,
        "synthetic_schema",
        ["synthetic-source"],
        run_id="00000000-0000-4000-8000-000000000099",
        checked_at=checked_dt,
    )
    alter_statements = [stmt for stmt in executed_statements if "ALTER TABLE" in stmt]
    update_statements = [stmt for stmt in executed_statements if "UPDATE " in stmt]
    assert len(alter_statements) == 1
    assert "ADD COLUMN IF NOT EXISTS last_probed_at timestamp" in alter_statements[0]
    assert len(update_statements) == 1

    executed_statements.clear()
    await record_source_update_check_timestamp(
        fake_db,
        "synthetic_schema",
        ["synthetic-source"],
        run_id="00000000-0000-4000-8000-000000000100",
        checked_at=checked_dt,
    )
    assert not [stmt for stmt in executed_statements if "ALTER TABLE" in stmt]
    assert len([stmt for stmt in executed_statements if "UPDATE " in stmt]) == 1


def test_network_stats_contract_imports_without_api_cycle() -> None:
    """Verify worker-first cold import of network_stats_contract does not trigger an api import cycle."""
    assert PRIMARY_CARE_CODES == PRIMARY_CARE_TAXONOMY_CODES

    worker_probe = (
        "import sys; "
        "from process.network_stats_contract import PRIMARY_CARE_CODES, SUMMARY_TABLE; "
        "assert SUMMARY_TABLE == 'network_stats_summary'; "
        "assert PRIMARY_CARE_CODES; "
        "assert 'api' not in sys.modules; "
        "assert 'sanic' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", worker_probe], check=True)

    api_probe = (
        "from api.provider_specialty_static import PRIMARY_CARE_TAXONOMY_CODES; "
        "from process.network_stats_contract import PRIMARY_CARE_CODES; "
        "assert PRIMARY_CARE_TAXONOMY_CODES == PRIMARY_CARE_CODES"
    )
    subprocess.run([sys.executable, "-c", api_probe], check=True)
