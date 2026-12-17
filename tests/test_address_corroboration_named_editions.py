# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for named-edition FHIR dataset resolution in address corroboration."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import text
from sqlalchemy.dialects.postgresql import asyncpg as pg_asyncpg_dialect

from process import address_corroboration_phase as corr_phase
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_named_edition as named_editions


def _assert_zero_sqlalchemy_bind_params(sql_statement: str) -> None:
    compiled = text(sql_statement).compile(dialect=pg_asyncpg_dialect.dialect())
    assert compiled.params == {}, f"Unexpected SQLAlchemy bind params parsed: {compiled.params}"


def _sample_named_headers() -> tuple[scoring.EndpointDatasetHeader, ...]:
    plus_two = timezone(timedelta(hours=2))
    return (
        scoring.EndpointDatasetHeader(
            endpoint_id="ep-:colon:1",
            published_at=datetime(2026, 12, 15, 14, 30, 5, 123456, tzinfo=plus_two),
            acquisition_root_run_id="run-:root:1",
            import_run_id=None,
            dataset_id="pdds_1",
        ),
        scoring.EndpointDatasetHeader(
            endpoint_id="ep_plain",
            published_at="2026-12-16T08:00:00Z",
            acquisition_root_run_id="run_root_2",
            import_run_id="run_imp_2",
        ),
    )


def _dummy_callbacks(database: object | None = None) -> corr_phase.PayerCorroborationCallbacks:
    return corr_phase.PayerCorroborationCallbacks(
        is_env_enabled=lambda _k, d: d,
        env_int=lambda _k, d, **_kw: d,
        has_table=AsyncMock(return_value=True),
        has_table_column=AsyncMock(return_value=True),
        run_sql_phase=AsyncMock(return_value=0),
        record_phase_timing=lambda *_a: None,
        default_evidence_shards=4,
        default_evidence_concurrency=2,
        database=SimpleNamespace() if database is None else database,
    )


def test_empty_named_headers_preserve_exact_legacy_sql():
    """Verify empty named headers keep legacy dataset SQL unchanged."""
    sources_sql = scoring.copy_fhir_sources_export_sql(
        "mrf",
        has_dataset_table=True,
        has_eligible_column=True,
        named_dataset_headers=(),
    )
    assert "fhir_cur_ds" not in sources_sql
    assert "LEFT JOIN mrf.provider_directory_endpoint_dataset AS ds" in sources_sql

    overlay_sql = scoring.fhir_overlay_export_sql(
        "mrf",
        scoring.FhirOverlayExportConfig(
            has_dataset_table=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=True,
            named_dataset_headers=(),
        ),
    )
    assert "fhir_cur_ds" not in overlay_sql
    assert "JOIN mrf.provider_directory_endpoint_dataset AS ds" in overlay_sql


def test_named_headers_sources_export_sql_and_constant_group_by_guard():
    """Verify --fhir-sources uses typed VALUES CTE, UTC normalization, and omits constant GROUP BY."""
    headers = _sample_named_headers()
    sources_sql = scoring.copy_fhir_sources_export_sql(
        "mrf",
        has_dataset_table=True,
        has_eligible_column=False,
        named_dataset_headers=headers,
    )
    assert "fhir_cur_ds AS MATERIALIZED" in sources_sql
    assert "VALUES" in sources_sql
    assert "jsonb_to_recordset" not in sources_sql
    assert "'2026-12-15 12:30:05.123456'::timestamp" in sources_sql
    assert "'2026-12-16 08:00:00.000000'::timestamp" in sources_sql
    assert "NOT (legacy.endpoint_id = ANY(" in sources_sql
    assert "GROUP BY src.source_id, src.org_name, src.canonical_api_base, src.api_base\n" in sources_sql
    _assert_zero_sqlalchemy_bind_params(sources_sql)


def test_named_headers_overlay_and_sql_observations_cte_wiring():
    """Verify named-only overlay export and SQL observations share materialized CTE safely."""
    headers = _sample_named_headers()
    overlay_sql = scoring.fhir_overlay_export_sql(
        "mrf",
        scoring.FhirOverlayExportConfig(
            has_dataset_table=False,
            has_source_table=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=False,
            named_dataset_headers=headers,
        ),
    )
    assert "fhir_cur_ds AS MATERIALIZED" in overlay_sql
    assert "UNION ALL" not in overlay_sql
    assert "COALESCE(ds.acquisition_root_run_id, ds.import_run_id)" in overlay_sql
    assert "JOIN fhir_cur_ds AS ds" in overlay_sql
    _assert_zero_sqlalchemy_bind_params(overlay_sql)

    obs = scoring.fhir_observations(
        "mrf",
        scoring.FhirCorroborationSqlConfig(
            shards=4,
            has_source_table=True,
            has_dataset_table=True,
            has_eligible_column=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=False,
            named_dataset_headers=headers,
        ),
    )
    assert obs.ctes.count("fhir_cur_ds AS MATERIALIZED") == 1
    assert "FROM fhir_cur_ds" in obs.ctes
    assert "JOIN fhir_cur_ds AS ds" in obs.filters
    assert "COALESCE(ds.acquisition_root_run_id, ds.import_run_id)" in obs.filters
    assert "NULL::text AS acquisition_root_run_id" in obs.ctes
    _assert_zero_sqlalchemy_bind_params(obs.ctes + " SELECT 1 FROM " + obs.relations + " WHERE true " + obs.filters)


def test_missing_source_table_suppresses_named_dataset_and_superseded_sql():
    """Verify missing provider_directory_source disables dataset CTE and sibling SQL."""
    headers = (
        scoring.EndpointDatasetHeader(
            endpoint_id="ep_1",
            published_at=datetime(2026, 12, 15, 0, 0, 0, tzinfo=UTC),
            acquisition_root_run_id="run_1",
        ),
    )
    overlay_sql = scoring.fhir_overlay_export_sql(
        "mrf",
        scoring.FhirOverlayExportConfig(has_dataset_table=True, has_source_table=False, named_dataset_headers=headers),
    )
    assert "provider_directory_source" not in overlay_sql
    assert "fhir_cur_ds" not in overlay_sql

    obs = scoring.fhir_observations(
        "mrf",
        scoring.FhirCorroborationSqlConfig(
            shards=4, has_source_table=False, has_dataset_table=True, named_dataset_headers=headers
        ),
    )
    assert obs.ctes == ""
    assert "provider_directory_source" not in obs.filters


@pytest.mark.asyncio
async def test_resolve_named_headers_request_and_bound_precedence(monkeypatch):
    """Verify explicit request, stub filtering, and bound address_editions skip discovery."""
    edition = named_editions.NamedDirectoryEdition(
        catalog_schema="mrf",
        endpoint_id="ep_named",
        dataset_id="pdds_named",
        schema_name="directory_edition_abc",
        source_ids=("src_a", "src_b"),
        header={
            "endpoint_id": "ep_named",
            "dataset_id": "pdds_named",
            "status": "published",
            "is_current": True,
            "published_at": datetime(2026, 12, 15, 10, 0, 0),
            "superseded_at": None,
            "acquisition_root_run_id": "run_root_named",
            "import_run_id": "run_imp_named",
        },
    )
    discover_mock = AsyncMock(return_value=())
    monkeypatch.setattr(corr_phase, "_discover_named_headers", discover_mock)
    callbacks = _dummy_callbacks()

    req_empty = corr_phase.PayerCorroborationRequest("mrf", "stage", {}, None, {}, None, named_editions=())
    assert await corr_phase._resolve_named_headers(req_empty, True, callbacks) == ()

    req_mixed = corr_phase.PayerCorroborationRequest(
        "mrf", "stage", {}, None, {}, None, named_editions=(SimpleNamespace(schema_name="selected_edition"), edition)
    )
    resolved = await corr_phase._resolve_named_headers(req_mixed, True, callbacks)
    assert len(resolved) == 1 and resolved[0].endpoint_id == "ep_named"
    assert resolved[0].acquisition_root_run_id == "run_root_named"

    req_none = corr_phase.PayerCorroborationRequest("mrf", "stage", {}, None, {}, None)
    with named_editions.address_editions(()):
        assert await corr_phase._resolve_named_headers(req_none, True, callbacks) == ()
    with named_editions.address_editions((edition,)):
        bound_resolved = await corr_phase._resolve_named_headers(req_none, True, callbacks)
    assert len(bound_resolved) == 1 and bound_resolved[0].endpoint_id == "ep_named"
    assert await corr_phase._resolve_named_headers(req_mixed, False, callbacks) == ()
    discover_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_resolve_named_headers_preparation_and_fail_closed_checks(monkeypatch):
    """Verify candidate preparation, SOURCE mode, and broken/unreadable enrolled pointers."""
    edition = named_editions.NamedDirectoryEdition(
        catalog_schema="mrf",
        endpoint_id="ep_prep",
        dataset_id="pdds_prep",
        schema_name="directory_edition_prep",
        source_ids=("src_p",),
        header={
            "endpoint_id": "ep_prep",
            "dataset_id": "pdds_prep",
            "status": "published",
            "is_current": True,
            "published_at": datetime(2026, 12, 15, 10, 0, 0),
            "superseded_at": None,
            "acquisition_root_run_id": "run_prep",
        },
    )
    discover_mock = AsyncMock(return_value=())
    monkeypatch.setattr(corr_phase, "_discover_named_headers", discover_mock)
    req_none = corr_phase.PayerCorroborationRequest("mrf", "stage", {}, None, {}, None)

    monkeypatch.setattr(candidate_preparation, "current", lambda: object())
    token = candidate_preparation._NAMED_EDITIONS.set((edition,))
    try:
        prep_resolved = await corr_phase._resolve_named_headers(req_none, True, _dummy_callbacks())
    finally:
        candidate_preparation._NAMED_EDITIONS.reset(token)
    assert len(prep_resolved) == 1 and prep_resolved[0].endpoint_id == "ep_prep"

    monkeypatch.setattr(candidate_preparation, "current", lambda: None)
    monkeypatch.setattr(source_policy, "is_source_storage_required", lambda: True)
    assert await corr_phase._resolve_named_headers(req_none, True, _dummy_callbacks()) == ()
    discover_mock.assert_not_awaited()

    unreadable_db = SimpleNamespace(all=AsyncMock(return_value=[("ep_1", "pdds_1", "dir_ed_1", "unreadable", False)]))
    with pytest.raises(RuntimeError, match="cannot read named edition"):
        await corr_phase._fetch_discovered_headers("mrf", _dummy_callbacks(unreadable_db))

    missing_hdr_db = SimpleNamespace(
        all=AsyncMock(side_effect=[[("ep_1", "pdds_1", "dir_ed_1", "readable", False)], []])
    )
    with pytest.raises(RuntimeError, match="missing or mismatched published header"):
        await corr_phase._fetch_discovered_headers("mrf", _dummy_callbacks(missing_hdr_db))


@pytest.mark.asyncio
async def test_discover_named_headers_rejects_unreadable_pointer_table():
    """Return empty only for a missing pointer table; raise on unreadable or unexpected states."""
    missing_db = SimpleNamespace(scalar=AsyncMock(return_value="missing"), all=AsyncMock(return_value=[]))
    assert await corr_phase._discover_named_headers("mrf", _dummy_callbacks(missing_db)) == ()
    missing_db.all.assert_not_awaited()

    for bad_state in ("unreadable", None, "unexpected"):
        bad_db = SimpleNamespace(scalar=AsyncMock(return_value=bad_state), all=AsyncMock(return_value=[]))
        with pytest.raises(RuntimeError, match="cannot read named edition pointer"):
            await corr_phase._discover_named_headers("mrf", _dummy_callbacks(bad_db))
        bad_db.all.assert_not_awaited()
