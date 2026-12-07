"""Tests for last_updated_at and last_update_check_at in source outcomes and NetworkStatsSummary."""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_source_catalog_projection import current_outcome_summary
from api.provider_directory_source_outcomes import _CurrentPublishedDataset
from process.network_stats_contract import validate_network_stats_summary_document
from process.network_stats_freshness import (
    NETWORK_STATS_FRESHNESS_HEADER,
    FreshnessReadScope,
    _fetch_live_source_freshness,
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


@pytest.mark.asyncio
async def test_fetch_live_source_freshness_restores_row_security() -> None:
    """Verify _fetch_live_source_freshness re-enables row_security inside row_security=off transactions."""
    checked_dt = dt.datetime(2026, 12, 6, 14, 0, tzinfo=dt.UTC)
    published_dt = dt.datetime(2026, 12, 2, 9, 0, tzinfo=dt.UTC)
    setting_by_name = {"row_security": "off"}
    executed_statements: list[str] = []

    async def fake_execute(sql_text: str) -> str:
        executed_statements.append(sql_text)
        if sql_text == "SET LOCAL row_security = on":
            setting_by_name["row_security"] = "on"
        elif sql_text == "SET LOCAL row_security = off":
            setting_by_name["row_security"] = "off"
        return "SET"

    async def fake_fetchval(sql_text: str, *_args: Any) -> Any:
        if sql_text == "SHOW row_security":
            return setting_by_name["row_security"]
        if "to_regnamespace" in sql_text:
            return True
        return None

    async def fake_fetch(sql_text: str, *_args: Any) -> list[dict[str, Any]]:
        assert setting_by_name["row_security"] == "on"
        if "provider_directory_source" in sql_text:
            return [{"source_id": "synthetic-src", "endpoint_id": "synthetic-ep", "last_probed_at": checked_dt}]
        if "provider_directory_endpoint_dataset" in sql_text:
            return [{"endpoint_id": "synthetic-ep", "max_pub": published_dt}]
        return []

    fake_conn = SimpleNamespace(
        execute=fake_execute,
        fetchval=fake_fetchval,
        fetch=fake_fetch,
        is_in_transaction=lambda: True,
    )
    probed_by_src, pub_by_src = await _fetch_live_source_freshness(fake_conn, ["synthetic-src"])
    assert probed_by_src == {"synthetic-src": checked_dt}
    assert pub_by_src == {"synthetic-src": published_dt}
    assert executed_statements == ["SET LOCAL row_security = on", "SET LOCAL row_security = off"]
    assert setting_by_name["row_security"] == "off"


@pytest.mark.asyncio
async def test_fetch_live_source_freshness_skips_when_enabled() -> None:
    """Verify no SET LOCAL is executed when row_security is already on."""
    executed_statements: list[str] = []

    async def fake_fetchval(sql_text: str, *_args: Any) -> Any:
        if sql_text == "SHOW row_security":
            return "on"
        return "to_regnamespace" in sql_text

    fake_conn = SimpleNamespace(
        execute=AsyncMock(side_effect=executed_statements.append),
        fetchval=fake_fetchval,
        fetch=AsyncMock(return_value=[]),
        is_in_transaction=lambda: True,
    )
    assert await _fetch_live_source_freshness(fake_conn, ["synthetic-src"]) == ({}, {})
    assert executed_statements == []


@pytest.mark.asyncio
async def test_fetch_live_source_freshness_preserves_query_errors() -> None:
    """Verify query failures are not masked if restoring row_security fails on an aborted transaction."""

    async def fake_execute(sql_text: str) -> str:
        if sql_text == "SET LOCAL row_security = off":
            raise RuntimeError("current transaction is aborted")
        return "SET"

    async def fake_fetchval(sql_text: str, *_args: Any) -> Any:
        if sql_text == "SHOW row_security":
            return "off"
        return "to_regnamespace" in sql_text

    fake_conn = SimpleNamespace(
        execute=fake_execute,
        fetchval=fake_fetchval,
        fetch=AsyncMock(side_effect=ValueError("synthetic query failure")),
        is_in_transaction=lambda: True,
    )
    with pytest.raises(ValueError, match="synthetic query failure"):
        await _fetch_live_source_freshness(fake_conn, ["synthetic-src"])
