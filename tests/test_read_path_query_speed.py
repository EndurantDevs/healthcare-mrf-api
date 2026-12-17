# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for non-blocking serving indexes and read-path SQL optimizations."""

from __future__ import annotations

import asyncio
import importlib.util
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from api import network_provider_read as provider_readers
from api import plan_member_read, provider_list_sql, reader_metadata_cache, serving_epochs
from api.endpoint import clinical, geo
from api.endpoint import npi as npi_endpoint
from api.network_compact_address import compact_address_native_sql, compact_address_relation_sql
from api.provider_geo_sql import (
    EXACT_GEO_PRECISION_CLAUSE,
    ImportedGeoQuery,
    NearbySqlQuery,
    _native_cursor_page,
    _native_eligible_geo_cte,
    build_imported_geo_statements,
)
from db.models.entity_address_unified import ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES, EntityAddressUnified
from db.models.system import ImportRun
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_serving_read import PinnedNetworkServingManifest
from tests.test_custom_import_provider_geo_sql import _context as _imported_geo_context
from tests.test_serving_epochs_and_sql_wave4 import _baseline_raw_inputs, _FakeEpochSession

_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic"
    / "versions"
    / "20261210010000_serving_read_path_concurrent_indexes.py"
)


def _load_migration_module():
    spec = importlib.util.spec_from_file_location("migration_20261210010000", _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _match_criteria(**overrides):
    criteria_by_name = {
        "address_site_key": None,
        "address_key": None,
        "lat": 40.75,
        "long": -73.98,
        "radius_miles": 10.0,
        "phone_digits": None,
        "entity_type_code": 1,
        "taxonomy_exact": (),
        "taxonomy_prefixes": (),
        "provider_type": None,
        "specialty_filter": None,
        "limit": 10,
        "_has_v5_address_scores": True,
        "min_address_score": 45,
        "min_address_score_explicit": False,
    }
    criteria_by_name.update(overrides)
    return criteria_by_name


def test_matched_npis_coalesced_index_prescope():
    stmt, params_by_name = npi_endpoint._match_candidate_query(
        _match_criteria(),
        "mrf.entity_address_unified",
        matched_npis=[1000000001, 1000000002],
    )
    sql = str(stmt)
    assert "COALESCE(a_scoped.npi, a_scoped.inferred_npi) = ANY(CAST(:matched_npis AS bigint[]))" in sql
    assert "inferred_npi = ANY" not in sql
    assert "OFFSET 0" in sql
    assert params_by_name["matched_npis"] == [1000000001, 1000000002]

    scoped_stmt, _ = npi_endpoint._match_candidate_query(
        _match_criteria(),
        "(SELECT * FROM mrf.entity_address_unified) AS entity_address_unified",
        matched_npis=[1000000001],
    )
    assert "a_scoped." not in str(scoped_stmt)

    legacy_stmt, _ = npi_endpoint._match_candidate_query(
        _match_criteria(),
        "mrf.npi_address",
        matched_npis=[1000000001],
    )
    assert "a_scoped." not in str(legacy_stmt)


def test_phone_and_plan_member_rewrites():
    phone_cte = provider_list_sql._address_phone_candidates_cte("mrf.entity_address_unified")
    assert phone_cte is not None
    assert "phone_address.phone_number = :phone_digits" in phone_cte
    assert (
        "regexp_replace(COALESCE(phone_digits_row.telephone_number, ''), '[^0-9]', '', 'g') = :phone_digits"
        in phone_cte
    )
    assert "(phone_address.phone_number IS NULL OR phone_address.phone_number = '')" in phone_cte
    assert "OFFSET 0" in phone_cte
    assert provider_list_sql._address_phone_candidates_cte("(SELECT * FROM mrf.entity_address_unified)") is None

    pm_query = plan_member_read.PlanMemberQuery(
        plan_release_id="rel-1",
        membership_level="confirming",
        limit=25,
        offset=0,
        location_id=None,
        lat=None,
        long=None,
        radius_miles=None,
        min_address_sources=0,
        min_address_score=0,
    )
    office_where = plan_member_read._office_where_sql(pm_query, alias="c")
    unified_sql = plan_member_read._hydrate_offices_sql("mrf.entity_address_unified", office_where)
    assert "WHERE COALESCE(c.npi, c.inferred_npi) = ANY(:page_npis)" in unified_sql
    assert "inferred_npi = ANY" not in unified_sql
    assert "coalesced_npi" in ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES
    assert "service_coalesced_npi" in ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES

    scoped_sql = plan_member_read._hydrate_offices_sql("(SELECT * FROM mrf.entity_address_unified)", office_where)
    assert "WHERE COALESCE(c.npi, c.inferred_npi) = ANY(:page_npis)" in scoped_sql


def test_compact_key_scoped_materialized_providers():
    cand_id = "11111111-1111-1111-1111-111111111111"
    cand_schema = "network_candidate_11111111111111111111111111111111"
    layout = CompactNetworkLayout(
        CompactAddressRelation(cand_schema, "network_slice_ref"),
        CompactAddressRelation("mrf", "entity_address_unified"),
        (CompactEdgeArtifact(cand_id, cand_schema),),
        CompactAddressRelation(cand_schema, "custom_address"),
    )
    object.__setattr__(layout, "_slice_contract_version", 2)
    object.__setattr__(layout, "_has_dict_network_ids", True)
    object.__setattr__(layout, "_geo_search", CompactAddressRelation(cand_schema, "network_geo_search"))
    object.__setattr__(layout, "_network_search", True)

    default_rel = compact_address_relation_sql(layout, network_ids=(11,))
    assert "office.location_key IN (" in default_rel

    key_scoped_sql, key_scoped_args = compact_address_native_sql(
        layout,
        first_parameter=13,
        network_ids=(11,),
        columns=provider_readers._PAGE_ADDRESS_COLUMNS,
        use_key_scope=True,
    )
    assert ") _selected_key JOIN (" in key_scoped_sql
    assert "VALUES (" not in key_scoped_sql
    assert len(key_scoped_args) == 2

    manifest = PinnedNetworkServingManifest(
        7, cand_id, cand_schema, 1, {}, 0, "a" * 64, CompactAddressRelation("mrf", "entity_address_unified")
    )
    object.__setattr__(manifest, "_compact_layout", layout)
    object.__setattr__(manifest, "_supports_membership_pages", True)
    object.__setattr__(manifest, "_supports_location_lookup", True)

    page_sql, _ = provider_readers._provider_query(manifest, (11,), (None, None), (None, 40.75, -73.98, 5.0), 2)
    assert page_sql.startswith("WITH selected_addresses AS NOT MATERIALIZED (")
    assert "materialized_addresses AS MATERIALIZED (\n  SELECT * FROM selected_addresses\n)" in page_sql
    assert page_sql.count("FROM selected_addresses") == 1
    assert "HAVING count(*)>1" in page_sql

    detail_sql, _ = provider_readers._provider_query(
        manifest, (11,), ("npi", "1000000004"), (None, None, None, None), 0
    )
    assert "materialized_addresses" not in detail_sql
    assert "LEFT JOIN LATERAL (SELECT * FROM selected_addresses address" in detail_sql


def test_geo_deferred_and_deduplicated_verification():
    search_sql = '(SELECT * FROM ONLY "cand"."network_geo_search" WHERE canonical_network_ids && ARRAY[11])'
    nearby = NearbySqlQuery(
        taxonomy_conditions="1=1",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause=EXACT_GEO_PRECISION_CLAUSE,
        geo_type_clause="AND a.type IN ('primary', 'secondary', 'practice', 'site')",
        search_table_sql=search_sql,
        search_provider_facts=False,
    )
    eligible_cte = _native_eligible_geo_cte(nearby, spatial_first=True)
    assert eligible_cte.startswith("spatial_eligible_geo AS MATERIALIZED (")
    assert "native_eligible_geo AS MATERIALIZED (" in eligible_cte
    assert "SELECT DISTINCT ON (a.npi, a.address_key)" in eligible_cte
    assert "FROM (SELECT DISTINCT npi_code FROM spatial_eligible_geo) AS u" in eligible_cte

    nearby_named = replace(nearby, ilike_clause="\n AND LOWER(COALESCE(d.provider_last_name, '')) LIKE :q")
    named_cte = _native_eligible_geo_cte(nearby_named, spatial_first=True)
    assert "matched_provider_npis AS MATERIALIZED" in named_cte
    cursor_sql = _native_cursor_page(nearby_named, cursor_clause="", cursor_bounded=False)
    assert "EXISTS (SELECT 1 FROM mrf.npi AS d WHERE d.npi = ordered.npi_code" in cursor_sql

    nearby_facts = replace(
        nearby,
        search_provider_facts=True,
        use_taxonomy_filter=True,
        primary_only=True,
        extra_clause="\n          AND d.entity_type_code = :entity_type_code",
    )
    facts_cursor_sql = _native_cursor_page(nearby_facts, cursor_clause="", cursor_bounded=False)
    assert "a.primary_taxonomy_codes && " in facts_cursor_sql
    assert (
        "FROM mrf.npi_taxonomy"
        not in facts_cursor_sql.split("page_geo AS MATERIALIZED", 1)[1].split("hydrated_geo AS", 1)[0]
    )

    imported_query = ImportedGeoQuery(
        nearby=nearby,
        native_parameters={"in_lat": 40.75, "in_long": -73.98, "radius": 25.0},
        limit=20,
        cursor_anchor=None,
    )
    deferred_stmts = build_imported_geo_statements(_imported_geo_context(require_match=True), imported_query)
    eligible_part, selected_part = str(deferred_stmts.page).split("custom_import_provider_relation AS", 1)
    assert "FROM mrf.npi" not in eligible_part
    assert "FROM mrf.npi" in selected_part

    unmatched_stmts = build_imported_geo_statements(_imported_geo_context(require_match=False), imported_query)
    unmatched_eligible = str(unmatched_stmts.page).split("custom_import_provider_relation AS", 1)[0]
    assert "FROM mrf.npi" in unmatched_eligible


@pytest.mark.asyncio
async def test_domain_serving_epoch_scoping_and_parity(monkeypatch):
    serving_epochs.clear_serving_epochs_cache()
    monkeypatch.setenv("HLTHPRT_PRICING_TAXONOMY_PUBLICATION_SCHEMA", "tax_pub")
    relation_by_key = serving_epochs._candidate_relations("mrf", "mrf", "tax_pub_control")
    raw_by_key = _baseline_raw_inputs()
    raw_by_key["tax_pub_state"] = '["rev-1", "mrf.procedure_taxonomy_signal", "rev-1"]'
    raw_by_key["hospital_price_attempts"] = (
        '[3, 0, 3, 0, "2026-01-08T00:00:00.000000Z", "2026-01-08T00:05:00.000000Z", ""]'
    )
    raw_by_key["clinical_area"] = '[24, "2026-01-08T00:00:00.000000"]'

    full_session = _FakeEpochSession(bind=object(), present_keys=relation_by_key.keys(), raw_by_key=raw_by_key)
    expected_by_domain = await serving_epochs.get_serving_epochs(full_session)

    for domain in serving_epochs.SERVING_EPOCH_DOMAINS:
        serving_epochs.clear_serving_epochs_cache()
        domain_session = _FakeEpochSession(bind=object(), present_keys=relation_by_key.keys(), raw_by_key=raw_by_key)
        digest = await serving_epochs.get_domain_serving_epoch(domain_session, domain)
        assert digest == expected_by_domain[domain]

    serving_epochs.clear_serving_epochs_cache()
    shared_engine = SimpleNamespace()
    conn_a = SimpleNamespace(engine=shared_engine)
    conn_b = SimpleNamespace(sync_engine=shared_engine)
    session_geo = _FakeEpochSession(bind=conn_a, present_keys=relation_by_key.keys(), raw_by_key=raw_by_key)
    session_peer = _FakeEpochSession(bind=conn_b, present_keys=relation_by_key.keys(), raw_by_key=raw_by_key)

    geo_digest = await serving_epochs.get_domain_serving_epoch(session_geo, "geo")
    assert geo_digest == expected_by_domain["geo"]
    assert len(session_geo.executed) == 2
    geo_fetch_sql = session_geo.executed[1][0]
    assert "entity_address_result_generation" in geo_fetch_sql
    assert "pricing_provider_rx_rollup" not in geo_fetch_sql
    assert "plan_search_summary" not in geo_fetch_sql
    assert "import_run" not in geo_fetch_sql

    # Connection-bound peer session sharing the same underlying engine hits the domain cache directly.
    assert await serving_epochs.get_domain_serving_epoch(session_peer, "geo") == geo_digest
    assert len(session_peer.executed) == 0

    # Subsequent codes lookup on the same engine probes only unprobed codes tables and uses LATERAL import_run.
    codes_digest = await serving_epochs.get_domain_serving_epoch(session_peer, "codes")
    assert codes_digest == expected_by_domain["codes"]
    assert len(session_peer.executed) == 2
    assert "CROSS JOIN LATERAL" in session_peer.executed[1][0]
    assert session_peer.executed[1][1]["tracked_importers"] == list(serving_epochs._CODES_IMPORTERS)

    # Full epoch lookup afterwards probes remaining unprobed tables and matches full digests.
    assert await serving_epochs.get_serving_epochs(session_peer) == expected_by_domain
    assert reader_metadata_cache._session_bind_id(session_geo) == reader_metadata_cache._session_bind_id(session_peer)


@pytest.mark.asyncio
async def test_domain_serving_epoch_singleflight():
    serving_epochs.clear_serving_epochs_cache()
    shared_bind = object()
    raw_by_key = _baseline_raw_inputs()
    started = asyncio.Event()
    release = asyncio.Event()
    execute_calls = [0]

    class _SlowGeoSession(_FakeEpochSession):
        async def execute(self, statement, params=None):
            execute_calls[0] += 1
            started.set()
            await release.wait()
            return await super().execute(statement, params)

    session_1 = _SlowGeoSession(
        bind=shared_bind, present_keys={"addr_gen", "addr_alias", "ref_family"}, raw_by_key=raw_by_key
    )
    session_2 = _SlowGeoSession(
        bind=shared_bind, present_keys={"addr_gen", "addr_alias", "ref_family"}, raw_by_key=raw_by_key
    )

    task_1 = asyncio.create_task(serving_epochs.get_domain_serving_epoch(session_1, "geo"))
    await started.wait()
    task_2 = asyncio.create_task(serving_epochs.get_domain_serving_epoch(session_2, "geo"))
    await asyncio.sleep(0.01)
    release.set()
    digest_1, digest_2 = await asyncio.gather(task_1, task_2)
    assert digest_1 == digest_2
    assert execute_calls == [2]
    assert len(session_2.executed) == 0
    assert geo._geo_session_bind_id(SimpleNamespace(get_bind=lambda: shared_bind)) is None
    assert clinical._relationship_count_bind_id(SimpleNamespace(get_bind=lambda: shared_bind)) is None


def test_concurrent_serving_index_migration_contract(monkeypatch):
    migration = _load_migration_module()
    assert migration.down_revision == "20261209173000_refresh_serving_zip5_visibility"
    assert "service_coalesced_npi" in ENTITY_ADDRESS_UNIFIED_SERVING_STAGE_INDEXES
    assert any(entry["name"] == "service_coalesced_npi" for entry in EntityAddressUnified.__my_additional_indexes__)
    assert any(
        entry["name"] == "import_run_succeeded_importer_finished_idx" for entry in ImportRun.__my_additional_indexes__
    )

    emitted_statements: list[str] = []

    @contextmanager
    def _autocommit():
        yield

    fake_context = SimpleNamespace(as_sql=True, autocommit_block=_autocommit)
    monkeypatch.setattr(migration.op, "get_context", lambda: fake_context)
    monkeypatch.setattr(migration.op, "execute", lambda sql: emitted_statements.append(str(sql)))

    migration.upgrade()
    assert len(emitted_statements) == len(migration._INDEXES)
    assert all(stmt.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ") for stmt in emitted_statements)

    emitted_statements.clear()
    migration.downgrade()
    assert len(emitted_statements) == len(migration._INDEXES) - len(migration._PREEXISTING_INDEX_NAMES)
    assert all(stmt.startswith("DROP INDEX CONCURRENTLY IF EXISTS ") for stmt in emitted_statements)
    assert not any(
        preexisting in stmt for preexisting in migration._PREEXISTING_INDEX_NAMES for stmt in emitted_statements
    )
