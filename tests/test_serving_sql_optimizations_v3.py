# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused SQL and caching contracts for match, metadata, signal, geo, and catalog reads."""

from __future__ import annotations

import json
from collections import OrderedDict
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import network_compact_address, reader_metadata_cache
from api.endpoint import npi as npi_module
from api.endpoint import pricing as pricing_module
from api.endpoint.npi_match_candidates_sql import (
    build_match_candidate_taxonomy_arms,
    build_match_candidate_taxonomy_filter_sql,
)
from process import registry_effective_network_catalog as effective_catalog
from process import registry_serving_organization_read as organization_read
from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout
from process.registry_catalog_policy import RegistryOrganizationVisibility
from tests.test_pricing_api import FakeResult, FakeSession


def test_match_candidate_taxonomy_prefixes_push_geo_taxonomy_array_filter():
    query_params_by_name: dict = {}
    taxonomy_arms = build_match_candidate_taxonomy_arms(
        {"taxonomy_exact": ("207Q00000X",), "taxonomy_prefixes": ("207R",)},
        query_params_by_name,
        taxonomy_table_sql="mrf.npi_taxonomy",
        nucc_table_sql="mrf.nucc_taxonomy",
        npi_sql="COALESCE(a.npi, a.inferred_npi)",
        use_taxonomy_array=True,
    )
    assert len(taxonomy_arms) == 2
    assert query_params_by_name["match_taxonomy_codes"] == ["207Q00000X"]
    assert query_params_by_name["match_taxonomy_prefix_0"] == "207R%"
    assert "NOT (" in taxonomy_arms[0]
    assert "a.taxonomy_array && (ARRAY[0] || COALESCE(" in taxonomy_arms[0]
    assert "nu.code LIKE :match_taxonomy_prefix_0" in taxonomy_arms[0]
    assert (
        "NOT EXISTS (SELECT 1 FROM mrf.nucc_taxonomy AS nu WHERE nu.code LIKE :match_taxonomy_prefix_0)"
        in taxonomy_arms[1]
    )
    assert "a.taxonomy_array &&" not in taxonomy_arms[1]

    single_clause = build_match_candidate_taxonomy_filter_sql(
        {"taxonomy_exact": ("207Q00000X",), "taxonomy_prefixes": ("207R",)},
        {},
        taxonomy_table_sql="mrf.npi_taxonomy",
        nucc_table_sql="mrf.nucc_taxonomy",
        npi_sql="COALESCE(a.npi, a.inferred_npi)",
        use_taxonomy_array=True,
    )
    assert "a.taxonomy_array && COALESCE(" in single_clause
    assert "a.entity_type = 'facility_anchor'" in single_clause


def test_compact_address_retains_canonical_network_ids_for_visible_membership_sql():
    layout = CompactNetworkLayout(
        ref_map=CompactAddressRelation("network_candidate_" + "a" * 32, "network_slice_ref"),
        base=CompactAddressRelation("mrf", "entity_address_unified"),
        artifacts=(),
    )
    visible_sql = network_compact_address.compact_address_relation_sql(
        layout,
        visible_membership_sql="canonical_network_ids && ARRAY[1]",
        columns=("location_key", "address_key"),
    )
    assert "AS canonical_network_ids" in visible_sql
    assert "FROM (" in visible_sql and "projected_office" in visible_sql
    assert visible_sql.startswith('(SELECT "location_key","address_key" FROM (')

    plain_sql = network_compact_address.compact_address_relation_sql(
        layout,
        columns=("location_key", "address_key"),
    )
    assert "AS canonical_network_ids" not in plain_sql


@pytest.mark.asyncio
async def test_reader_metadata_cache_memoizes_per_transaction_and_live_bind():
    reader_metadata_cache.clear_reader_metadata_cache()
    bind_object = object()
    execution_counts = [0]

    class _BoundReaderSession:
        def __init__(self):
            self.info = {"api_reader_verified": True}

        def get_bind(self):
            return bind_object

        async def execute(self, statement, params=None):
            execution_counts[0] += 1
            assert "pg_catalog.pg_attribute" in str(statement)
            assert params == {"table_ref": "mrf.entity_address_unified"}
            return SimpleNamespace(all=lambda: [("npi",), ("location_key",)])

    first_session = _BoundReaderSession()
    first_columns = await npi_module._table_columns("entity_address_unified", session=first_session)
    second_columns = await npi_module._table_columns("entity_address_unified", session=first_session)
    second_session = _BoundReaderSession()
    third_columns = await npi_module._table_columns("entity_address_unified", session=second_session)

    assert first_columns == second_columns == third_columns == {"npi", "location_key"}
    assert execution_counts == [1]
    assert reader_metadata_cache.READER_METADATA_SESSION_KEY in first_session.info
    reader_metadata_cache.clear_reader_metadata_cache()


@pytest.mark.asyncio
async def test_procedure_taxonomy_uses_local_signal_table_when_publication_unset(monkeypatch):
    monkeypatch.delenv("HLTHPRT_PRICING_TAXONOMY_PUBLICATION_SCHEMA", raising=False)
    monkeypatch.setattr(pricing_module, "_PROCEDURE_TAXONOMY_EVIDENCE_CACHE", OrderedDict())
    signal_row_by_field = {
        "evidence_source": "quality_or_nppes",
        "taxonomy_code": "207Q00000X",
        "classification": "Family Medicine",
        "specialization": None,
        "display_name": "Family Medicine",
        "distinct_npis": 150,
        "total_services": 1200.0,
        "total_beneficiaries": 900.0,
        "provider_types": ["Family Practice"],
    }

    class VerifiedFakeSession(FakeSession):
        def __init__(self, results):
            super().__init__(results)
            self.info = {"api_reader_verified": True}

    session = VerifiedFakeSession(
        [FakeResult(scalar="mrf.procedure_taxonomy_signal"), FakeResult(rows=[signal_row_by_field])]
    )

    evidence_rows = await pricing_module._load_procedure_taxonomy_evidence(
        session, year=2024, internal_codes=[99213], limit=10
    )

    assert len(evidence_rows) == 1
    assert evidence_rows[0]["taxonomy_code"] == "207Q00000X"
    assert len(session.executions) == 2
    assert '"mrf"."procedure_taxonomy_signal"' in str(session.executions[1][0][0])


@pytest.mark.asyncio
async def test_build_npi_details_skips_address_context_when_limit_is_zero(monkeypatch):
    context_mock = AsyncMock(side_effect=AssertionError("address context should not run"))
    monkeypatch.setattr(npi_module, "_npi_detail_address_context", context_mock)
    captured_queries: list[str] = []

    class _DetailSession:
        async def execute(self, statement, *_args, **_kwargs):
            captured_queries.append(str(statement))
            return SimpleNamespace(all=lambda: [])

    details = await npi_module._build_npi_details(
        1234567890,
        address_limit=0,
        include_address_total=False,
        session=_DetailSession(),
    )

    assert details == {}
    context_mock.assert_not_awaited()
    assert len(captured_queries) == 1
    assert "address_aggregate" not in captured_queries[0]


def test_directory_overlay_sql_defers_jsonb_cast_to_practitioner_roles():
    overlay_sql = npi_module._provider_directory_overlay_query_sql({"formatted_address", "lat", "long", "premise_key"})
    assert "WHEN overlay.resource_type = 'PractitionerRole' THEN resource.payload_json::jsonb" in overlay_sql
    assert "ELSE NULL::jsonb" in overlay_sql


@pytest.mark.asyncio
async def test_enrichment_summary_skips_ffs_query_when_no_provider_has_ffs(monkeypatch):
    monkeypatch.setattr(npi_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(
        npi_module,
        "_fetch_provider_enrichment_summary_rows",
        AsyncMock(return_value=[(1234567890,)]),
    )
    monkeypatch.setattr(
        npi_module,
        "_provider_enrichment_summary_from_row",
        lambda _row: {"has_ffs_enrollment": False},
    )
    ffs_loader = AsyncMock(side_effect=AssertionError("FFS enrollment query should be skipped"))
    monkeypatch.setattr(npi_module, "_fetch_provider_enrichment_ffs_rows", ffs_loader)

    summary_map = await npi_module._fetch_provider_enrichment_summary_map([1234567890])

    assert summary_map == {1234567890: {"has_ffs_enrollment": False}}
    ffs_loader.assert_not_awaited()


@pytest.mark.asyncio
async def test_effective_catalog_organizations_fast_path_and_company_pushdown():
    company_id = "11111111-1111-4111-8111-111111111111"
    manifest = SimpleNamespace(
        generation_id=12,
        approved_custom_revision=7,
        source_generations={"fhir_catalog": "a" * 64},
    )
    catalog_sql = await effective_catalog.effective_catalog_organizations_sql(
        SimpleNamespace(
            is_in_transaction=lambda: True,
            fetchrow=AsyncMock(
                return_value={"schema_name": "fhir_catalog_" + "b" * 32, "metadata_approved_revision": 1}
            ),
            fetchval=AsyncMock(return_value=False),
        ),
        manifest,
        "example_control",
        company_ids=(company_id,),
    )
    assert catalog_sql is not None
    assert "NOT EXISTS(SELECT FROM manual_keys)" in catalog_sql
    assert f"record_key IN ('{company_id}')" in catalog_sql
    assert f"n.company_id IN ('{company_id}')" in catalog_sql
    assert f"company->>'company_id' IN ('{company_id}')" not in catalog_sql


def _snapshot_fixture_rows(company_id: str, group_id: str, excluded_group_id: str) -> list[dict]:
    company_by_field = {
        "company_id": company_id,
        "display_name": "Example Health",
        "display_name_origin": None,
        "roles": ["issuer"],
        "aliases": None,
        "archived": False,
        "revision": 1,
        "role_assertions": [],
        "identifier_assertions": [],
        "group_assertions": [
            {"company_id": company_id, "group_id": group_id, "group_kind": "corporate_parent"},
            {"company_id": company_id, "group_id": excluded_group_id, "group_kind": "corporate_parent"},
            {"company_id": company_id, "group_id": None, "relationship_kind": "verified_no_affiliation"},
        ],
    }
    group_rows = [
        {
            "record_kind": "group",
            "record_key": gid,
            "record_json": {
                "group_id": gid,
                "group_kind": "corporate_parent",
                "display_name": label,
                "aliases": [],
                "archived": False,
                "revision": 1,
            },
            "doc_bytes": 128,
        }
        for gid, label in ((group_id, "Example Group"), (excluded_group_id, "Hidden Group"))
    ]
    return [
        {"record_kind": "company", "record_key": company_id, "record_json": company_by_field, "doc_bytes": 256},
        *group_rows,
    ]


@pytest.mark.asyncio
async def test_organization_snapshot_cache_projects_pages_with_exclusions(monkeypatch):
    organization_read._ORGANIZATION_READ_CACHE.clear()
    organization_read._ORGANIZATION_SNAPSHOT_CACHE.clear()
    company_id = "11111111-1111-4111-8111-111111111111"
    group_id = "22222222-2222-4222-8222-222222222222"
    excluded_group_id = "33333333-3333-4333-8333-333333333333"
    manifest = SimpleNamespace(
        generation_id=12, approved_custom_revision=7, source_generations={"fhir_catalog": "a" * 64}
    )
    snapshot_rows = _snapshot_fixture_rows(company_id, group_id, excluded_group_id)
    fetchrow = AsyncMock(return_value={"bounded": True, "rows_json": json.dumps(snapshot_rows)})
    connection = SimpleNamespace(fetchrow=fetchrow)
    monkeypatch.setattr(organization_read, "_catalog_manifest", AsyncMock(return_value=manifest))
    monkeypatch.setattr(organization_read, "effective_catalog_organizations_sql", AsyncMock(return_value="(SELECT 1)"))

    policy = RegistryOrganizationVisibility(excluded_group_ids=(excluded_group_id,))
    first_page = await organization_read.read_registry_serving_organizations(
        connection,
        organization_read.RegistryOrganizationCatalogQuery("company", limit=10, offset=0),
        organization_policy=policy,
        control_schema="example_control",
        manifest=manifest,
    )
    second_page = await organization_read.read_registry_serving_organizations(
        connection,
        organization_read.RegistryOrganizationCatalogQuery("group", (group_id,), limit=10, offset=0),
        organization_policy=policy,
        control_schema="example_control",
        manifest=manifest,
    )

    assert fetchrow.await_count == 1
    assert first_page["total"] == 1
    assert first_page["items"][0]["display_name_origin"] == "unknown"
    assert first_page["items"][0]["aliases"] == []
    assert [assertion["group_id"] for assertion in first_page["items"][0]["group_assertions"]] == [group_id, None]
    assert second_page["total"] == 1 and second_page["items"][0]["group_id"] == group_id
    organization_read._ORGANIZATION_READ_CACHE.clear()
    organization_read._ORGANIZATION_SNAPSHOT_CACHE.clear()
