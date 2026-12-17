# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL regression tests for named-edition dataset freshness and sibling filtering."""

from __future__ import annotations

import os
from datetime import datetime
from uuid import uuid4

import asyncpg
import pytest

from process import address_corroboration_phase as corr_phase
from process import address_corroboration_scoring as scoring
from process import provider_directory_named_edition as named_editions
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions


def _dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    return dsn


async def _create_named_edition_tables(
    pg_conn: asyncpg.Connection,
    catalog_schema: str,
    pointer_schema: str,
    edition_shared: str,
    edition_migrated: str,
) -> None:
    """Create isolated catalog, pointer, and per-edition header schemas for testing."""
    await pg_conn.execute(
        f"""
        CREATE SCHEMA "{catalog_schema}";
        CREATE SCHEMA "{pointer_schema}";
        CREATE SCHEMA "{edition_shared}";
        CREATE SCHEMA "{edition_migrated}";
        CREATE TABLE "{pointer_schema}".current_edition (
            catalog_schema text NOT NULL, endpoint_id text NOT NULL, dataset_id text NOT NULL,
            schema_name text NOT NULL, previous_dataset_id text, previous_schema_name text,
            PRIMARY KEY (catalog_schema, endpoint_id)
        );
        CREATE TABLE "{catalog_schema}".provider_directory_source (
            source_id text PRIMARY KEY, endpoint_id text NOT NULL, org_name text,
            api_base text, canonical_api_base text, corroboration_eligible boolean DEFAULT true
        );
        CREATE TABLE "{catalog_schema}".provider_directory_endpoint_dataset (
            dataset_id text PRIMARY KEY, endpoint_id text NOT NULL, import_run_id text,
            acquisition_root_run_id text, status text, is_current boolean,
            published_at timestamp, superseded_at timestamp
        );
        CREATE TABLE "{catalog_schema}".provider_directory_address_overlay (
            npi bigint NOT NULL, first_line text, second_line text, postal_code text,
            source_id text NOT NULL, last_seen_run_id text, premise_key uuid,
            address_key uuid, published_at timestamp
        );
        CREATE TABLE "{edition_shared}".provider_directory_endpoint_dataset (
            dataset_id text PRIMARY KEY, endpoint_id text NOT NULL, acquisition_root_run_id text,
            status text, is_current boolean, published_at timestamp, superseded_at timestamp
        );
        CREATE TABLE "{edition_migrated}".provider_directory_endpoint_dataset (
            dataset_id text PRIMARY KEY, endpoint_id text NOT NULL, import_run_id text,
            acquisition_root_run_id text, status text, is_current boolean,
            published_at timestamp, superseded_at timestamp
        );
        """
    )


async def _seed_named_edition_rows(
    pg_conn: asyncpg.Connection,
    catalog_schema: str,
    pointer_schema: str,
    edition_shared: str,
    edition_migrated: str,
) -> None:
    """Populate synthetic named, legacy-only, stale-sibling, and migrated-endpoint rows."""
    await pg_conn.execute(
        f"""
        INSERT INTO "{catalog_schema}".provider_directory_source VALUES
            ('sib_fresh', 'ep_shared', 'Org Alpha', 'https://shared.example/r4', NULL, true),
            ('sib_stale', 'ep_shared', 'Org Alpha Old', 'https://shared.example/r4', NULL, true),
            ('older_api_src', 'ep_older_api', 'Org Alpha Legacy', 'https://shared.example/r4', NULL, true),
            ('legacy_only_src', 'ep_legacy', 'Org Beta', 'https://beta.example/r4', NULL, true),
            ('migrated_src', 'ep_migrated_new', 'Org Gamma', 'https://gamma.example/r4', NULL, true),
            ('migrated_old_src', 'ep_migrated_old', 'Org Gamma Old', 'https://gamma.example/r4', NULL, true);
        INSERT INTO "{catalog_schema}".provider_directory_endpoint_dataset VALUES
            ('ds_shared_old', 'ep_shared', 'run_shared_old', 'run_shared_old', 'published', true, '2026-07-01 00:00:00', NULL),
            ('ds_older_api', 'ep_older_api', 'run_older_api', 'run_older_api', 'published', true, '2026-10-01 00:00:00', NULL),
            ('ds_legacy', 'ep_legacy', 'run_legacy_cur', 'run_legacy_cur', 'published', true, '2026-11-01 00:00:00', NULL),
            ('ds_migrated_old', 'ep_migrated_old', 'run_mig_old', 'run_mig_old', 'published', true, '2026-08-01 00:00:00', NULL);
        INSERT INTO "{edition_shared}".provider_directory_endpoint_dataset VALUES
            ('ds_shared_named', 'ep_shared', 'run_shared_new', 'published', true, '2026-12-15 12:30:00', NULL);
        INSERT INTO "{edition_migrated}".provider_directory_endpoint_dataset VALUES
            ('ds_migrated_named', 'ep_migrated_new', 'run_mig_new', 'run_mig_new', 'published', true, '2026-12-10 08:00:00', NULL);
        INSERT INTO "{pointer_schema}".current_edition VALUES
            ('{catalog_schema}', 'ep_shared', 'ds_shared_named', '{edition_shared}', NULL, NULL),
            ('{catalog_schema}', 'ep_migrated_new', 'ds_migrated_named', '{edition_migrated}', NULL, NULL);
        INSERT INTO "{catalog_schema}".provider_directory_address_overlay VALUES
            (100, '10 Fresh Named St', NULL, '48104', 'sib_fresh', 'run_shared_new', NULL, NULL, '2026-12-15 12:30:00'),
            (100, '20 Stale Sibling St', NULL, '48104', 'sib_stale', 'run_shared_old', NULL, NULL, '2026-07-01 00:00:00'),
            (100, '30 Older Api Base St', NULL, '48104', 'older_api_src', 'run_older_api', NULL, NULL, '2026-10-01 00:00:00'),
            (100, '40 Legacy Current St', NULL, '48104', 'legacy_only_src', 'run_legacy_cur', NULL, NULL, '2026-11-01 00:00:00'),
            (100, '50 Legacy Stale St', NULL, '48104', 'legacy_only_src', 'run_legacy_old', NULL, NULL, '2026-09-01 00:00:00'),
            (100, '60 Migrated Fresh St', NULL, '48104', 'migrated_src', 'run_mig_new', NULL, NULL, '2026-12-10 08:00:00'),
            (100, '70 Migrated Old Ep St', NULL, '48104', 'migrated_old_src', 'run_mig_old', NULL, NULL, '2026-08-01 00:00:00');
        """
    )


def _pg_callbacks(test_db) -> corr_phase.PayerCorroborationCallbacks:
    return corr_phase.PayerCorroborationCallbacks(
        is_env_enabled=lambda _k, d: d,
        env_int=lambda _k, d, **_kw: d,
        has_table=lambda s, t: test_db.scalar("SELECT to_regclass(:rel) IS NOT NULL", rel=f'"{s}"."{t}"'),
        has_table_column=lambda s, t, c: test_db.scalar(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = :s AND table_name = :t AND column_name = :c)",
            s=s,
            t=t,
            c=c,
        ),
        run_sql_phase=lambda stmt, **_kw: test_db.status(stmt),
        record_phase_timing=lambda *_a: None,
        default_evidence_shards=4,
        default_evidence_concurrency=2,
        database=test_db,
    )


async def _assert_rust_and_sql_named_parity(
    pg_conn: asyncpg.Connection,
    test_db,
    catalog: str,
    headers: tuple[scoring.EndpointDatasetHeader, ...],
) -> None:
    """Assert Rust COPY export SQL and SQL corroboration both resolve named editions consistently."""
    await pg_conn.execute("SET TIME ZONE 'UTC'")
    for has_elig in (True, False):
        sources_sql = scoring.copy_fhir_sources_export_sql(
            catalog, has_dataset_table=True, has_eligible_column=has_elig, named_dataset_headers=headers
        )
        pub_by_source = {export_row[0]: export_row[3] for export_row in await pg_conn.fetch(sources_sql)}
        assert pub_by_source["sib_fresh"] == "2026-12-15T12:30:00.000000"
        assert pub_by_source["older_api_src"] == "2026-10-01T00:00:00.000000"
        assert pub_by_source["legacy_only_src"] == "2026-11-01T00:00:00.000000"
        assert pub_by_source["migrated_src"] == "2026-12-10T08:00:00.000000"
        assert pub_by_source["migrated_old_src"] == "2026-08-01T00:00:00.000000"

    await pg_conn.execute("SET TIME ZONE 'America/New_York'")
    overlay_cfg = scoring.FhirOverlayExportConfig(
        has_dataset_table=True,
        has_source_table=True,
        has_overlay_published_at=True,
        has_dataset_acquisition_root=True,
        named_dataset_headers=headers,
    )
    exported_lines = {
        export_row["first_line"]
        for export_row in await pg_conn.fetch(scoring.fhir_overlay_export_sql(catalog, overlay_cfg))
    }
    assert {"10 Fresh Named St", "40 Legacy Current St", "60 Migrated Fresh St"}.issubset(exported_lines)
    assert "20 Stale Sibling St" not in exported_lines
    assert "50 Legacy Stale St" not in exported_lines

    await pg_conn.execute(scoring.prepare_payer_corroboration_table_sql(catalog, "pairs", unlogged=False))
    fhir_cfg = scoring.FhirCorroborationSqlConfig(
        shards=4,
        has_source_table=True,
        has_dataset_table=True,
        has_eligible_column=True,
        has_overlay_premise_key=True,
        has_overlay_published_at=True,
        has_dataset_acquisition_root=True,
        named_dataset_headers=headers,
    )
    await test_db.status(scoring.load_fhir_payer_corroboration_sql(catalog, "pairs", config=fhir_cfg))
    loaded_keys = {
        pair_row["building_key"] for pair_row in await pg_conn.fetch(f'SELECT building_key FROM "{catalog}".pairs')
    }
    assert loaded_keys == {"10|FRESH|48104", "40|LEGACY|48104", "60|MIGRATED|48104"}


async def _assert_bound_and_fallback_paths(
    pg_conn: asyncpg.Connection,
    monkeypatch,
    catalog: str,
    ed_shared: str,
    suffix: str,
    callbacks: corr_phase.PayerCorroborationCallbacks,
    discovered: tuple[scoring.EndpointDatasetHeader, ...],
) -> None:
    """Verify named-only mode, bound NamedDirectoryEdition context, and missing-pointer fallback."""
    named_only_sql = scoring.fhir_overlay_export_sql(
        catalog,
        scoring.FhirOverlayExportConfig(
            has_dataset_table=False,
            has_source_table=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=False,
            named_dataset_headers=discovered,
        ),
    )
    named_only_lines = {export_row["first_line"] for export_row in await pg_conn.fetch(named_only_sql)}
    assert "10 Fresh Named St" in named_only_lines and "20 Stale Sibling St" not in named_only_lines

    bound_edition = named_editions.NamedDirectoryEdition(
        catalog_schema=catalog,
        endpoint_id="ep_shared",
        dataset_id="ds_shared_named",
        schema_name=ed_shared,
        source_ids=("sib_fresh",),
        header={
            "endpoint_id": "ep_shared",
            "dataset_id": "ds_shared_named",
            "status": "published",
            "is_current": True,
            "published_at": datetime(2026, 12, 15, 12, 30, 0),
            "superseded_at": None,
            "acquisition_root_run_id": "run_shared_new",
        },
    )
    req = corr_phase.PayerCorroborationRequest(catalog, "stage", {}, None, {}, None)
    with named_editions.address_editions((bound_edition,)):
        bound_headers = await corr_phase._resolve_named_headers(req, True, callbacks)
    assert len(bound_headers) == 1 and bound_headers[0].endpoint_id == "ep_shared"

    monkeypatch.setattr(named_editions, "POINTER_SCHEMA", f"missing_ptr_{suffix}")
    assert await corr_phase._discover_named_headers(catalog, callbacks) == ()


@pytest.mark.asyncio
async def test_named_edition_freshness_and_superseded_sibling_postgres(monkeypatch):
    """Named editions beat stale legacy headers in Rust exports, SQL corroboration, and fallbacks."""
    dsn = _dsn()
    suffix = uuid4().hex[:10]
    catalog, ptr_schema = f"corrob_ne_cat_{suffix}", f"corrob_ne_ptr_{suffix}"
    ed_shared, ed_migrated = f"directory_edition_s_{suffix}", f"directory_edition_m_{suffix}"
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    test_db = database_for_dsn(dsn)
    try:
        await _create_named_edition_tables(pg_conn, catalog, ptr_schema, ed_shared, ed_migrated)
        await _seed_named_edition_rows(pg_conn, catalog, ptr_schema, ed_shared, ed_migrated)
        await _install_v9_canon_functions(pg_conn, catalog)
        monkeypatch.setattr(named_editions, "POINTER_SCHEMA", ptr_schema)
        callbacks = _pg_callbacks(test_db)
        discovered = await corr_phase._discover_named_headers(catalog, callbacks)
        assert {hdr.endpoint_id for hdr in discovered} == {"ep_shared", "ep_migrated_new"}
        await _assert_rust_and_sql_named_parity(pg_conn, test_db, catalog, discovered)
        await _assert_bound_and_fallback_paths(pg_conn, monkeypatch, catalog, ed_shared, suffix, callbacks, discovered)
    finally:
        await test_db.disconnect()
        for schema_name in (ed_migrated, ed_shared, ptr_schema, catalog):
            await pg_conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await pg_conn.close()
