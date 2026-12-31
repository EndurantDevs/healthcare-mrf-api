# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for telehealth API filter contract, headers, cache keys, and endpoint wiring."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic.exceptions import InvalidUsage
from sanic.request import Request
from sanic.request.parameters import RequestParameters

from api import (
    custom_import_provider_batch,
    custom_network_catalog_read,
    custom_network_read_scope,
    network_address_scope,
    network_canonical_office_promotion,
    npi_address_site_collapse,
    provider_batch,
    provider_geo_search,
    provider_geo_sql,
    provider_profile,
)
from api import network_provider_only_location_policy as po_policy
from api import network_provider_read as net_read
from api import plan_member_read as plan_read
from api import provider_collection_network_contract as collection_contract
from api import provider_detail_network_contract as detail_contract
from api import provider_profile_network_contract as profile_contract
from api.endpoint import network_providers as net_endpoint
from api.endpoint import npi as npi_endpoint
from api.npi import (
    detail_geocode,
    detail_handler,
    detail_hydration,
    list_providers_counts,
    list_providers_sql,
    match_candidates_query,
)
from api.npi import near_providers_query as near_query
from api.npi_address_score_helpers import (
    _ROOT_EMPTY_CLEAR_EXTRA_FIELDS,
    _ROOT_WINNER_SYNC_FIELDS,
    _append_nearby_score_and_ownership_filters,
    _attach_public_address_score,
    _merge_duplicate_address,
    _NearbyScoreFilterContext,
)
from api.telehealth_filter import (
    TELEHEALTH_FILTER_CONTRACT,
    TELEHEALTH_FILTER_HEADER,
    acknowledge_telehealth_filter,
    apply_detail_telehealth_and_score_filter,
    filter_addresses_with_telehealth_and_score,
    filter_telehealth_and_score_rows,
    is_modality_enforcing_path,
    is_telehealth_included,
    parse_include_telehealth_with_flag,
    reject_include_telehealth_param,
    spatial_telehealth_exclusion_sql,
    telehealth_modality_sql,
)
from tests.test_network_raw_provider_api_identity import _manifest


class _FakeHeaders(dict):
    def get_all(self, key: str) -> list[str]:
        val = self.get(key)
        if val is None:
            return []
        return list(val) if isinstance(val, list) else [str(val)]

    def popall(self, key: str, default=None):
        return self.pop(key, default)


def test_parse_include_telehealth_and_spatial_rejection():
    assert parse_include_telehealth_with_flag({}) == (False, False)
    assert parse_include_telehealth_with_flag({"include_telehealth": "true"}) == (True, True)
    assert parse_include_telehealth_with_flag({"include_telehealth": "1"}) == (True, True)
    assert parse_include_telehealth_with_flag({"include_telehealth": "false"}) == (False, True)
    assert parse_include_telehealth_with_flag({"include_telehealth": "0"}) == (False, True)
    assert parse_include_telehealth_with_flag({"include_telehealth": True}) == (True, True)
    assert parse_include_telehealth_with_flag({"include_telehealth": False}) == (False, True)
    assert is_telehealth_included({"include_telehealth": "yes"}) is True

    for bad_input in ("", "  ", "maybe", "2", 1, 0, ["true"]):
        with pytest.raises(InvalidUsage):
            parse_include_telehealth_with_flag({"include_telehealth": bad_input})

    for dup_vals in (["true", "false"], ["", "true"], ["true", ""]):
        dup_args = RequestParameters({"include_telehealth": dup_vals})
        with pytest.raises(InvalidUsage):
            parse_include_telehealth_with_flag(dup_args)

    reject_include_telehealth_param({})
    for spatial_val in ("true", "false", ""):
        with pytest.raises(InvalidUsage):
            reject_include_telehealth_param({"include_telehealth": spatial_val})


def test_modality_sql_helpers():
    assert telehealth_modality_sql("c", include_telehealth=False) == "NOT COALESCE(c.is_telehealth_only, false)"
    assert telehealth_modality_sql("c", include_telehealth=True) == "TRUE"
    assert (
        telehealth_modality_sql("c", include_telehealth=False, physical_score_sql="c.confidence_score >= 45")
        == "(NOT COALESCE(c.is_telehealth_only, false) AND (c.confidence_score >= 45))"
    )
    assert (
        telehealth_modality_sql("c", include_telehealth=True, physical_score_sql="c.confidence_score >= 45")
        == "((NOT COALESCE(c.is_telehealth_only, false) AND (c.confidence_score >= 45)) OR COALESCE(c.is_telehealth_only, false))"
    )
    assert (
        telehealth_modality_sql(
            "c", include_telehealth=False, physical_score_sql="c.confidence_score >= 45", has_telehealth_column=False
        )
        == "(c.confidence_score >= 45)"
    )
    assert (
        telehealth_modality_sql(
            "b",
            include_telehealth=False,
            physical_score_sql="b.confidence_score IS NULL OR b.confidence_score >= 45",
            has_telehealth_column=False,
        )
        == "(b.confidence_score IS NULL OR b.confidence_score >= 45)"
    )
    assert (
        spatial_telehealth_exclusion_sql("a", has_telehealth_column=True) == "NOT COALESCE(a.is_telehealth_only, false)"
    )
    assert spatial_telehealth_exclusion_sql("a", has_telehealth_column=False) == "TRUE"


def test_filter_addresses_default_exclusion_and_independent_physical_fallback():
    phys_high = {"first_line": "100 Main St", "address_score": 82, "is_telehealth_only": False}
    phys_mid = {"first_line": "200 Oak Ave", "address_score": 30, "is_telehealth_only": False}
    virt_zero = {"first_line": "300 Pine St PMB 10", "address_score": 0, "is_telehealth_only": True}

    # Default excludes telehealth even when min_address_score=0.
    zero_default = filter_addresses_with_telehealth_and_score([phys_mid, virt_zero], 0, include_telehealth=False)
    assert zero_default.addresses == [phys_mid]
    assert zero_default.fallback_applied is False

    # include_telehealth=True retains score-0 virtual alongside physical score>=45 without fallback.
    kept_high = filter_addresses_with_telehealth_and_score(
        [phys_high, phys_mid, virt_zero], 45, include_telehealth=True
    )
    assert kept_high.addresses == [phys_high, virt_zero]
    assert kept_high.fallback_applied is False

    # Independent 45->20 physical fallback: physical(30) triggers fallback even with virtual(0) present.
    fallback_pair = filter_addresses_with_telehealth_and_score([phys_mid, virt_zero], 45, include_telehealth=True)
    assert fallback_pair.addresses == [phys_mid, virt_zero]
    assert fallback_pair.fallback_applied is True
    assert fallback_pair.effective_min_address_score == 20

    # Virtual-only provider with include_telehealth=True returns virtual(0) WITHOUT triggering physical fallback.
    virtual_only_outcome = filter_addresses_with_telehealth_and_score([virt_zero], 45, include_telehealth=True)
    assert virtual_only_outcome.addresses == [virt_zero]
    assert virtual_only_outcome.fallback_applied is False

    detail_addrs, detail_floor = apply_detail_telehealth_and_score_filter(
        [phys_mid, virt_zero], 45, include_telehealth=True
    )
    assert detail_addrs == [phys_mid, virt_zero] and detail_floor == 20

    members: set[int] = set()
    floors: dict[int, int] = {}
    batch_filtered = filter_telehealth_and_score_rows(
        {1000000004: [virt_zero], 1000000012: [phys_mid, virt_zero]},
        0,
        include_telehealth=False,
        member_npis=members,
        fallback_floors_by_npi=floors,
    )
    assert batch_filtered[1000000004] == []
    assert batch_filtered[1000000012] == [phys_mid]
    assert members == {1000000004, 1000000012}


def test_telehealth_header_middleware_enforces_status_header_and_path():
    assert is_modality_enforcing_path("/api/v1/npi/all") is True
    assert is_modality_enforcing_path("/api/v1/registry/serving/providers") is True
    assert is_modality_enforcing_path("/api/v1/extensions/custom-import/providers") is True
    assert is_modality_enforcing_path("/api/v1/healthcheck") is False
    assert is_modality_enforcing_path(None) is False

    ok_req = SimpleNamespace(
        path="/api/v1/npi/all", headers=_FakeHeaders({TELEHEALTH_FILTER_HEADER: TELEHEALTH_FILTER_CONTRACT})
    )
    ok_resp = SimpleNamespace(status=200, headers=_FakeHeaders())
    acknowledge_telehealth_filter(ok_req, ok_resp)
    assert ok_resp.headers.get(TELEHEALTH_FILTER_HEADER) == TELEHEALTH_FILTER_CONTRACT

    non_modality_req = SimpleNamespace(
        path="/api/v1/healthcheck", headers=_FakeHeaders({TELEHEALTH_FILTER_HEADER: TELEHEALTH_FILTER_CONTRACT})
    )
    non_modality_resp = SimpleNamespace(status=200, headers=_FakeHeaders({TELEHEALTH_FILTER_HEADER: "spoof"}))
    acknowledge_telehealth_filter(non_modality_req, non_modality_resp)
    assert TELEHEALTH_FILTER_HEADER not in non_modality_resp.headers

    err_resp = SimpleNamespace(status=400, headers=_FakeHeaders())
    acknowledge_telehealth_filter(ok_req, err_resp)
    assert TELEHEALTH_FILTER_HEADER not in err_resp.headers

    wrong_ver_req = SimpleNamespace(path="/api/v1/npi/all", headers=_FakeHeaders({TELEHEALTH_FILTER_HEADER: "v2"}))
    wrong_ver_resp = SimpleNamespace(status=200, headers=_FakeHeaders())
    acknowledge_telehealth_filter(wrong_ver_req, wrong_ver_resp)
    assert TELEHEALTH_FILTER_HEADER not in wrong_ver_resp.headers


@pytest.mark.asyncio
async def test_detail_cache_key_isolates_include_telehealth(monkeypatch):
    monkeypatch.setattr(detail_handler, "_fetch_detail_cache_identities", AsyncMock(return_value=(True, "c1", "o1")))

    def _opts(include_flag: bool) -> detail_geocode.DetailRequestOptions:
        return detail_geocode.DetailRequestOptions(
            npi=1000000004,
            minimum=0,
            min_score=45,
            score_explicit=False,
            is_strict_score=False,
            network_scope=None,
            should_force_address_update=False,
            include_sources=False,
            include_evidence=False,
            include_profile=True,
            include_extra_info=False,
            should_sync_geocode=False,
            plan_release_id=None,
            should_lookup_stored_geocode=False,
            include_chain_enrichment=False,
            provider_enrichment_view="full",
            address_grouping="flat",
            address_limit=50,
            address_offset=0,
            include_address_total=True,
            address_key=None,
            address_site_key=None,
            include_telehealth=include_flag,
        )

    _en0, key0 = await detail_handler._resolve_detail_cache_state(None, _opts(False), (), None)
    _en1, key1 = await detail_handler._resolve_detail_cache_state(None, _opts(True), (), None)
    assert key0.endswith(":include_telehealth=0")
    assert key1.endswith(":include_telehealth=1")
    assert key0 != key1


def test_additive_response_field_exposure_and_physical_beats_virtual_merge():
    assert "is_telehealth_only" in npi_endpoint.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS
    assert "is_telehealth_only" in detail_hydration.NPI_LOCATION_CANDIDATE_COLUMNS
    assert "is_telehealth_only" in _ROOT_WINNER_SYNC_FIELDS
    assert "is_telehealth_only" in _ROOT_EMPTY_CLEAR_EXTRA_FIELDS

    merged = {"first_line": "100 Main St", "is_telehealth_only": True}
    _merge_duplicate_address(merged, {"first_line": "100 Main St", "is_telehealth_only": False})
    assert merged["is_telehealth_only"] is False

    both_virtual = {"first_line": "100 Main St PMB 9", "is_telehealth_only": True}
    _merge_duplicate_address(both_virtual, {"first_line": "100 Main St PMB 9", "is_telehealth_only": True})
    assert both_virtual["is_telehealth_only"] is True


@pytest.mark.asyncio
async def test_spatial_endpoints_enforce_modality_exclusion():
    with pytest.raises(InvalidUsage):
        near_query._parse_near_request_args(
            SimpleNamespace(args={}),
            {"lat": "42.1", "long": "-72.6", "include_telehealth": "true"},
            import_context=None,
        )
    spatial_filters: list[str] = []
    await _append_nearby_score_and_ownership_filters(
        spatial_filters,
        _NearbyScoreFilterContext(
            min_score=0,
            is_score_explicit=False,
            address_table_sql="mrf.entity_address_unified",
            is_unified_geo=True,
            has_network_projection=False,
            has_scoped_scores=False,
            active_network_scope=None,
            has_provider_projection=False,
            has_provider_scores=False,
            has_telehealth_only=True,
        ),
        {"is_telehealth_only"},
    )
    assert "NOT COALESCE(a.is_telehealth_only, false)" in spatial_filters


def test_network_and_plan_member_endpoints_enforce_modality_boundaries():
    ok_net = net_endpoint._parameters(
        SimpleNamespace(body=b"", headers={}, query_string="network_ids=7&include_telehealth=true"), is_detail=False
    )
    assert ok_net["office_filters"]["include_telehealth"] is True
    for bad_qs in (
        "network_ids=7&include_telehealth=true&lat=42&long=-72&radius_miles=5",
        "network_ids=7&membership_level=provider&include_telehealth=true",
        "network_ids=7&include_telehealth=maybe",
    ):
        with pytest.raises(ValueError):
            net_endpoint._parameters(SimpleNamespace(body=b"", headers={}, query_string=bad_qs), is_detail=False)

    manifest = _manifest(compact=True, artifacts=True)
    object.__setattr__(manifest, "_supports_membership_pages", True)
    object.__setattr__(manifest, "_address_columns", frozenset({"location_key", "is_telehealth_only"}))
    default_sql, _ = net_read._provider_query(manifest, (11,), (None, None), (None,) * 4, 0, include_telehealth=False)
    include_sql, _ = net_read._provider_query(manifest, (11,), (None, None), (None,) * 4, 0, include_telehealth=True)
    assert "NOT COALESCE(address.is_telehealth_only, false)" in default_sql
    assert "NOT COALESCE(address.is_telehealth_only, false)" not in include_sql
    assert "qualifying_addresses" not in include_sql

    rel_id = "hprelease_" + "1" * 26
    for bad_plan_qs in (
        f"plan_release_id={rel_id}&membership_level=provider&include_telehealth=true",
        f"plan_release_id={rel_id}&lat=42&long=-72&radius_miles=5&include_telehealth=true",
    ):
        with pytest.raises(plan_read.PlanMemberRequestError):
            plan_read._parse_query(SimpleNamespace(query_string=bad_plan_qs, body=b""), is_detail=False)
    plan_default_where = plan_read._office_where_sql(
        plan_read.PlanMemberQuery(
            plan_release_id=rel_id, membership_level="office", limit=10, offset=0, min_address_score=45
        )
    )
    plan_include_where = plan_read._office_where_sql(
        plan_read.PlanMemberQuery(
            plan_release_id=rel_id,
            membership_level="office",
            limit=10,
            offset=0,
            min_address_score=45,
            include_telehealth=True,
        )
    )
    assert (
        "(NOT COALESCE(c.is_telehealth_only, false) AND (c.confidence_score >= :min_address_score))"
        in plan_default_where
    )
    assert "OR COALESCE(c.is_telehealth_only, false))" in plan_include_where


def test_list_and_batch_wire_include_telehealth_clauses():
    batch_norm = provider_batch.normalize_native_batch_request({"npis": ["1000000004"], "include_telehealth": True})
    assert batch_norm["include_telehealth"] is True
    with pytest.raises(InvalidUsage):
        provider_batch.normalize_native_batch_request({"npis": ["1000000004"], "include_telehealth": "yes_bad"})

    list_ctx = SimpleNamespace(
        minimum=0,
        active_min_score=45,
        score_explicit=False,
        include_telehealth=False,
        network_scope=None,
        import_context=None,
        native_npis=None,
        procedure_filter_unresolved=False,
        medication_filter_unresolved=False,
        is_ordinary_provider_query=True,
    )
    addr_spec = {
        "address_table_sql": "mrf.entity_address_unified",
        "is_unified_search": True,
        "has_page_etype": True,
        "has_page_inferred": True,
        "has_page_telehealth_only": True,
    }
    tax_spec = {"use_taxonomy_filter": False, "use_location_first_taxonomy": False, "taxonomy_clauses": []}
    default_clauses = list_providers_sql._initial_page_address_clauses(list_ctx, {}, addr_spec, tax_spec)
    assert any("NOT COALESCE(c.is_telehealth_only, false)" in clause for clause in default_clauses)
    assert not any("OR COALESCE(c.is_telehealth_only, false)" in clause for clause in default_clauses)

    list_ctx.include_telehealth = True
    include_clauses = list_providers_sql._initial_page_address_clauses(list_ctx, {}, addr_spec, tax_spec)
    assert any("OR COALESCE(c.is_telehealth_only, false))" in clause for clause in include_clauses)

    list_ctx.active_min_score = 0
    list_ctx.include_telehealth = False
    zero_count_clauses = list_providers_counts._base_count_address_clauses(
        list_ctx,
        {},
        "mrf.entity_address_unified",
        include_service_locations=True,
        has_etype=True,
        has_inferred=True,
        has_telehealth_only=True,
    )
    assert "NOT COALESCE(c.is_telehealth_only, false)" in zero_count_clauses


def test_nearby_sql_query_accepts_search_has_telehealth_only():
    fake_search = provider_geo_search.ProviderGeoSearch(
        table_sql="mrf.net_geo_search",
        has_entity_type_code=True,
        has_address_score=True,
        has_npi_index=True,
        has_zip5_valid=True,
        has_source_count=True,
        has_office_key=True,
        has_telehealth_only=True,
    )
    fields_by_name = provider_geo_search.nearby_search_fields(None, fake_search)
    assert fields_by_name["search_has_telehealth_only"] is True
    nearby_query = provider_geo_sql.NearbySqlQuery(
        taxonomy_conditions="TRUE",
        extra_clause="",
        ilike_clause="",
        use_taxonomy_filter=False,
        primary_only=False,
        address_table_sql="mrf.entity_address_unified",
        geo_precision_clause="TRUE",
        geo_type_clause="TRUE",
        **fields_by_name,
    )
    assert "NOT COALESCE(a.is_telehealth_only, false)" in nearby_query.search_extra_clause


def test_managed_detail_profile_collection_and_custom_import_contracts():
    detail_true = detail_contract.parse_managed_detail_query({"npi": "1000000004", "include_telehealth": "true"})
    detail_false = detail_contract.parse_managed_detail_query({"npi": "1000000004", "include_telehealth": "false"})
    assert ("include_telehealth", "true") in detail_true.native_args
    assert ("include_telehealth", "false") in detail_false.native_args

    _npi_t, prof_true = profile_contract.parse_managed_profile_query(
        {"npi": "1000000004", "include_telehealth": "true"}
    )
    _npi_f, prof_false = profile_contract.parse_managed_profile_query(
        {"npi": "1000000004", "include_telehealth": "false"}
    )
    assert prof_true.include_telehealth is True and prof_false.include_telehealth is False

    batch_true = collection_contract.ProviderCollectionNativeBatch(
        npis=("1000000004",),
        address_limit=5,
        address_offset=0,
        include_sources=False,
        include_evidence=False,
        include_telehealth=True,
    )
    batch_false = collection_contract.ProviderCollectionNativeBatch(
        npis=("1000000004",),
        address_limit=5,
        address_offset=0,
        include_sources=False,
        include_evidence=False,
        include_telehealth=False,
    )
    batch_none = collection_contract.ProviderCollectionNativeBatch(
        npis=("1000000004",),
        address_limit=5,
        address_offset=0,
        include_sources=False,
        include_evidence=False,
    )
    assert batch_true.document()["include_telehealth"] is True
    assert batch_false.document()["include_telehealth"] is False
    assert "include_telehealth" not in batch_none.document()

    parsed_batch = collection_contract._native_batch(batch_false.document())
    assert parsed_batch.include_telehealth is False

    from tests import test_custom_import_provider_batch as signed_batch_fixtures

    raw_body = signed_batch_fixtures._body(native_batch=batch_true.document())
    parsed_signed = custom_import_provider_batch._parse_batch_request(raw_body)
    assert parsed_signed.native_batch["include_telehealth"] is True


def test_profile_composition_filters_telehealth_locations_and_isolates_generation():
    loc_phys = {
        "type": "practice_location",
        "display": "100 Main St, Example City, MA 01001",
        "value": {"address": {"first_line": "100 Main St"}, "is_telehealth_only": False},
        "public_default": True,
    }
    loc_virt = {
        "type": "practice_location",
        "display": "Virtual Visits Only",
        "value": {"address": {"first_line": "VIRTUAL VISITS ONLY"}, "is_telehealth_only": True},
        "public_default": True,
    }
    state_proj = {
        "generation_id": "1" * 64,
        "profile": {
            "schema_version": "provider-profile/v1",
            "npi": 1000000004,
            "generation_id": "1" * 64,
            "categories": {
                "locations": {"availability": "available", "items": [loc_phys, loc_virt]},
            },
            "sources": [],
            "important_context": [],
        },
    }
    phys_only_profile = provider_profile.compose_provider_profile(
        1000000004, state_projection=state_proj, fhir_profile=None
    )
    with_th_profile = provider_profile.compose_modality_filtered_profile(
        1000000004, include_telehealth=True, state_projection=state_proj, fhir_profile=None
    )
    assert phys_only_profile is not None and with_th_profile is not None
    assert len(phys_only_profile["categories"]["locations"]["items"]) == 1
    assert len(with_th_profile["categories"]["locations"]["items"]) == 2
    assert phys_only_profile["generation_id"] != with_th_profile["generation_id"]


def test_overlay_only_virtual_address_finalizer_emits_zero_score():
    virt_addr = {"first_line": "100 Main St PMB 9", "is_telehealth_only": True}
    _attach_public_address_score(virt_addr, virt_addr)
    assert virt_addr["address_score"] == 0
    assert virt_addr["address_score_tier"] == 1

    phys_unscored = {"first_line": "200 Oak St", "is_telehealth_only": False}
    _attach_public_address_score(phys_unscored, phys_unscored)
    assert "address_score" not in phys_unscored


def test_canonical_detail_compact_fallback_and_custom_db_modality_sql():
    base_detail_sql = (
        "WITH selected AS (SELECT * FROM mrf.compact_addr), "
        "eligible AS (SELECT * FROM selected WHERE ($9::uuid IS NULL OR selected.address_key=$9)), "
        "offices AS (SELECT * FROM eligible\n), "
        "identities AS (SELECT provider_system,provider_id,count(*) AS location_count,"
        "count(DISTINCT entity_name)<=1 AND count(DISTINCT npi)<=1 AS consistent\n"
        "  FROM offices GROUP BY provider_system,provider_id) SELECT * FROM identities"
    )
    detail_sql = net_read._source_filtered_provider_sql(
        base_detail_sql,
        minimum=0,
        detail=True,
        exclude_telehealth=True,
    )
    assert "NOT COALESCE(selected.is_telehealth_only, false)" in detail_sql
    assert "FROM offices GROUP BY provider_system,provider_id" in detail_sql

    manifest = _manifest(compact=True, artifacts=True)
    object.__setattr__(manifest, "_supports_membership_pages", True)
    object.__setattr__(manifest, "_address_columns", frozenset({"location_key", "is_telehealth_only"}))
    fallback_sql, _ = net_read._provider_query(
        manifest,
        (11,),
        ("11111111-1111-4111-8111-111111111111", None),
        (None,) * 4,
        1,
        include_telehealth=False,
    )
    assert '"is_telehealth_only"' in fallback_sql

    db_net = custom_network_read_scope.PinnedCustomNetwork(1500000001, 1, "db_plus_csv", 10, 0, "Synthetic Custom")
    custom_scope = custom_network_read_scope.CustomNetworkReadScope(
        client_id="client-synthetic",
        client_revision=1,
        selected_networks=(db_net,),
        unfiltered_networks=(),
        base_schema="mrf",
        base_table="entity_address_unified",
        has_inferred_npi=True,
        has_bbox_indexes=True,
        has_npi_score_index=True,
        has_npi_index=True,
        has_telehealth_only=True,
    )
    default_values: list[object] = []
    sql_default = custom_network_catalog_read._custom_db_office_branch_sql(
        custom_scope, (db_net,), 0, default_values, include_telehealth=False
    )
    include_values: list[object] = []
    sql_include = custom_network_catalog_read._custom_db_office_branch_sql(
        custom_scope, (db_net,), 0, include_values, include_telehealth=True
    )
    assert "NOT COALESCE(b.is_telehealth_only, false)" in sql_default
    assert "OR COALESCE(b.is_telehealth_only, false))" in sql_include


@pytest.mark.asyncio
async def test_plan_member_pagination_geo_bypass_and_zero_score_taxonomy_counts():
    rel_id = "hprelease_" + "1" * 26
    office_query = plan_read.PlanMemberQuery(plan_release_id=rel_id, membership_level="office", limit=25, offset=0)
    opted_in_office_query = plan_read.PlanMemberQuery(
        plan_release_id=rel_id, membership_level="office", limit=25, offset=0, include_telehealth=True
    )
    provider_query = plan_read.PlanMemberQuery(plan_release_id=rel_id, membership_level="provider", limit=25, offset=0)
    assert plan_read._is_unfiltered_plan_page(office_query) is False
    assert plan_read._is_unfiltered_plan_page(opted_in_office_query) is False
    assert plan_read._is_unfiltered_plan_page(provider_query) is True

    spatial_query = plan_read.PlanMemberQuery(
        plan_release_id=rel_id, membership_level="office", limit=25, offset=0, lat=42.1, long=-72.6, radius_miles=10.0
    )
    legacy_geo = SimpleNamespace(table_sql="mrf.legacy_geo", has_address_score=True, has_telehealth_only=False)
    bypass_sql = plan_read._spatial_page_npis_sql(
        spatial_query,
        "plan_members AS (SELECT 1 AS npi)",
        "mrf.entity_address_unified",
        legacy_geo,
        has_address_telehealth_only=True,
    )
    assert "mrf.legacy_geo" not in bypass_sql
    assert "NOT COALESCE(c.is_telehealth_only, false)" in bypass_sql

    both_legacy_sql = plan_read._spatial_page_npis_sql(
        spatial_query,
        "plan_members AS (SELECT 1 AS npi)",
        "mrf.entity_address_unified",
        legacy_geo,
        has_address_telehealth_only=False,
    )
    assert "mrf.legacy_geo" in both_legacy_sql
    assert "is_telehealth_only" not in both_legacy_sql

    zero_score_ctx = SimpleNamespace(
        minimum=0,
        active_min_score=0,
        score_explicit=True,
        include_telehealth=False,
        network_scope=None,
        filters_by_name={"min_address_score": 0, "include_telehealth": False},
        ordinary_address_sql="mrf.entity_address_unified",
        request_session=None,
    )
    assert await list_providers_counts._is_modality_sensitive_taxonomy_count(zero_score_ctx) is True


def test_po_qualification_site_collapse_promotion_and_match_candidates():
    premise_id = "11111111-1111-4111-8111-111111111111"
    phys_row = {
        "address_key": "22222222-2222-4222-8222-222222222222",
        "premise_key": premise_id,
        "first_line": "100 Main St",
        "state_name": "MA",
        "type": "practice",
        "address_precision": "street",
        "address_score": 90,
        "is_telehealth_only": False,
        "address_sources": ["payer_a"],
    }
    virt_in_region = {
        "address_key": "33333333-3333-4333-8333-333333333333",
        "premise_key": premise_id,
        "first_line": "100 Main St",
        "state_name": "MA",
        "type": "practice",
        "address_precision": "street",
        "address_score": 0,
        "is_telehealth_only": True,
        "address_sources": ["payer_b"],
    }
    virt_out_of_region = {**virt_in_region, "state_name": "CA"}
    policy = po_policy.ProviderOnlyLocationPolicy(
        service_area_states=frozenset({"MA"}),
        corroboration_payer_keys=frozenset({"payer_a"}),
        relative_score_band=20,
        collapse_by_premise=True,
    )
    qualified = po_policy.qualify_provider_only_addresses(
        [phys_row, virt_in_region, virt_out_of_region], policy=policy, min_score=45, score_explicit=False
    )
    assert len(qualified) == 2
    assert any(row["is_telehealth_only"] is True and row["state_name"] == "MA" for row in qualified)

    assert npi_address_site_collapse._site_collapse_identity(virt_in_region) is None
    assert network_canonical_office_promotion._is_public_base_street_row(virt_in_region) is False
    fake_scope = SimpleNamespace(
        manifest=SimpleNamespace(
            compact_layout=SimpleNamespace(base=SimpleNamespace(schema_name="mrf", table_name="base"), custom=None),
            address_columns=frozenset({"npi", "address_key", "premise_key", "is_telehealth_only"}),
        )
    )
    assert (
        "NOT COALESCE(a.is_telehealth_only, false)"
        in network_canonical_office_promotion._public_site_lookup_query_sql(fake_scope, "mrf.base")
    )

    match_preds, *_ = match_candidates_query._match_address_predicates(
        {"min_address_score": 0, "min_address_score_explicit": True, "_has_telehealth_only": True},
        "mrf.entity_address_unified",
        {"provider_npi": "COALESCE(a.npi, a.inferred_npi)"},
        {},
    )
    assert "NOT COALESCE(a.is_telehealth_only, false)" in match_preds


def test_sanic_request_blank_and_duplicate_include_telehealth_rejected():
    def _sanic_req(path: str, query_bytes: bytes) -> Request:
        return (
            Request(path.encode(), {}, "1.1", "GET", None, None)
            if not query_bytes
            else Request(path.encode() + b"?" + query_bytes, {}, "1.1", "GET", None, None)
        )

    blank_req = _sanic_req("/api/v1/npi/all", b"include_telehealth=")
    assert "include_telehealth" not in blank_req.args
    with pytest.raises(InvalidUsage):
        parse_include_telehealth_with_flag(blank_req.args, request=blank_req)

    dup_blank_req = _sanic_req("/api/v1/npi/all", b"include_telehealth=true&include_telehealth=")
    assert dup_blank_req.args.getlist("include_telehealth") == ["true"]
    with pytest.raises(InvalidUsage):
        parse_include_telehealth_with_flag(dup_blank_req.args, request=dup_blank_req)

    spatial_blank_req = _sanic_req("/api/v1/npi/near/", b"lat=42.1&long=-72.6&include_telehealth=")
    assert "include_telehealth" not in spatial_blank_req.args
    with pytest.raises(InvalidUsage):
        reject_include_telehealth_param(spatial_blank_req.args, request=spatial_blank_req)


def test_batch_contracts_require_strict_json_boolean_include_telehealth():
    from tests import test_custom_import_provider_batch as signed_batch_fixtures

    base_batch = {
        "npis": ["1000000004"],
        "address_limit": 5,
        "address_offset": 0,
        "include_sources": False,
        "include_evidence": False,
    }
    for invalid_val in (None, "yes", "false", "true", 1, 0):
        bad_doc = {**base_batch, "include_telehealth": invalid_val}
        with pytest.raises(InvalidUsage):
            provider_batch.normalize_native_batch_request(bad_doc)
        with pytest.raises(ValueError, match="managed_collection_query_invalid"):
            collection_contract._native_batch(bad_doc)
        with pytest.raises(Exception):
            custom_import_provider_batch._parse_batch_request(signed_batch_fixtures._body(native_batch=bad_doc))

    assert "include_telehealth" not in provider_batch.normalize_native_batch_request(base_batch)
    assert (
        provider_batch.normalize_native_batch_request({**base_batch, "include_telehealth": False})["include_telehealth"]
        is False
    )


def test_oregon_address_lines_profile_filtering():
    oregon_virt = {
        "type": "provider_address",
        "display": "VIRTUAL VISITS ONLY, Example City, OR 97201",
        "value": {"address_lines": ["VIRTUAL VISITS ONLY", "Example City, OR 97201"], "jurisdiction": "OR"},
        "public_default": True,
    }
    oregon_phys = {
        "type": "provider_address",
        "display": "100 Main St, Example City, OR 97201",
        "value": {"address_lines": ["100 Main St", "Example City, OR 97201"], "jurisdiction": "OR"},
        "public_default": True,
    }
    state_proj = {
        "generation_id": "2" * 64,
        "profile": {
            "schema_version": "provider-profile/v1",
            "npi": 1000000004,
            "generation_id": "2" * 64,
            "categories": {"locations": {"availability": "available", "items": [oregon_phys, oregon_virt]}},
            "sources": [],
            "important_context": [],
        },
    }
    default_prof = provider_profile.compose_provider_profile(1000000004, state_projection=state_proj, fhir_profile=None)
    opted_prof = provider_profile.compose_modality_filtered_profile(
        1000000004, include_telehealth=True, state_projection=state_proj, fhir_profile=None
    )
    assert default_prof is not None and opted_prof is not None
    assert len(default_prof["categories"]["locations"]["items"]) == 1
    assert len(opted_prof["categories"]["locations"]["items"]) == 2
    # Item 4: default physical-only and opted-in generation IDs are distinct from each other and pre-modality base.
    assert default_prof["generation_id"] != opted_prof["generation_id"]
    base_profile, _cats, _lang = provider_profile._initialize_composed_profile(1000000004, state_proj, None)
    assert default_prof["generation_id"] != base_profile["generation_id"]
    assert opted_prof["generation_id"] != base_profile["generation_id"]
    repeat_default = provider_profile.compose_provider_profile(
        1000000004, state_projection=state_proj, fhir_profile=None
    )
    assert repeat_default is not None and repeat_default["generation_id"] == default_prof["generation_id"]


def test_custom_db_office_branch_parenthesizes_legacy_modality_clause():
    """Verify legacy has_telehealth_only=False OR score predicate is parenthesized inside AND chain."""
    from api import custom_network_catalog_read
    from api.custom_network_read_scope import CustomNetworkReadScope, PinnedCustomNetwork

    pinned_net = PinnedCustomNetwork(
        network_id=1_500_000_501,
        version=1,
        address_mode="db_plus_csv",
        member_count=5,
        location_count=0,
        display_name="Synthetic Custom",
    )
    custom_scope = CustomNetworkReadScope(
        client_id="client_synth",
        client_revision=1,
        selected_networks=(pinned_net,),
        unfiltered_networks=(pinned_net,),
        base_schema="mrf",
        base_table="entity_address_unified",
        has_inferred_npi=True,
        has_telehealth_only=False,
    )
    sql = custom_network_catalog_read._custom_db_office_branch_sql(
        custom_scope, custom_scope.selected_networks, 0, [], include_telehealth=False
    )
    assert "AND ((b.confidence_score IS NULL OR b.confidence_score >= 45))" in sql


@pytest.mark.asyncio
async def test_cold_overlay_cache_phone_telehealth_fallback():
    """Cold overlay metadata excludes telehealth rows first and retries without the column on 42703."""
    from api import provider_directory_overlay_members as overlay_members

    seen_flags: list[tuple[bool, bool]] = []

    class _UndefinedTelehealthError(Exception):
        pgcode = "42703"

        def __str__(self) -> str:
            return "column overlay.is_telehealth_only does not exist [SQL: SELECT 1]"

    class _VerifiedSession:
        def __init__(self) -> None:
            self.info = {"api_reader_verified": True}

    session = _VerifiedSession()

    def _build_query(params_by_name, **_kw):
        seen_flags.append(
            (
                bool(params_by_name.get("_has_overlay_member_record_ids")),
                bool(params_by_name.get("_has_overlay_telehealth_only")),
            )
        )
        return "SELECT 1", {}

    async def _run_query(_query, _params, _session):
        if len(seen_flags) == 1:
            raise _UndefinedTelehealthError()
        return ["ok"]

    runner = overlay_members.MatchCandidateRunner(
        overlay_cache_key="mrf.provider_directory_address_overlay",
        fallback_columns=None,
        resolve_columns=lambda *_a: set(),
        build_query=_build_query,
        match_clinicians=AsyncMock(),
        execute_query=_run_query,
    )
    match_rows, _rules = await overlay_members.execute_match_candidates_with_overlay_fallback(
        {"phone_digits": "3125550100"}, runner, session=session
    )
    assert match_rows == ["ok"]
    assert seen_flags == [(True, True), (True, False)]
    assert (
        overlay_members.has_cached_overlay_telehealth_column("mrf.provider_directory_address_overlay", session) is False
    )

    cold_filter_by_name, _list_runner = overlay_members.make_list_phone_filter(
        {"phone_digits": "3125550100"},
        is_phone_query=True,
        overlay_cache_key="mrf.provider_directory_address_overlay",
        fallback_columns=None,
        resolve_columns=lambda *_a: set(),
        session=None,
    )
    assert cold_filter_by_name["has_overlay_telehealth_only"] is True


def _build_test_nearby_query(taxonomy_conditions, extra_clause, ilike_clause, **options):
    from api import provider_geo_search, provider_geo_sql

    return provider_geo_sql.NearbySqlQuery(
        address_table_sql=options["address_table_sql"],
        taxonomy_conditions=taxonomy_conditions,
        extra_clause=extra_clause,
        ilike_clause=ilike_clause,
        geo_precision_clause=options["geo_precision_clause"],
        geo_type_clause="",
        use_taxonomy_filter=options["use_taxonomy_filter"],
        primary_only=options["primary_only"],
        search_table_sql=provider_geo_search.provider_geo_search_sql(options["provider_search"], extra_clause),
    )


@pytest.mark.asyncio
async def test_legacy_provider_geo_projection_declined_in_po_branch(monkeypatch):
    """Decline layout-10 provider_geo_search lacking is_telehealth_only in combined PO geo branch."""
    from api import network_provider_only_npi as po_npi
    from api import provider_geo_search
    from api.npi import near_providers_query

    legacy_proj = provider_geo_search.ProviderGeoSearch(
        '"mrf".provider_geo_search_g50', layout=10, has_address_score=True, has_telehealth_only=False
    )
    unified_cols = {"npi", "address_key", "location_key", "is_telehealth_only"}
    assert provider_geo_search.usable_provider_geo_search_for_modality(legacy_proj, unified_cols) is None
    assert provider_geo_search.usable_provider_geo_search_for_modality(legacy_proj, set()) is None
    assert (
        provider_geo_search.usable_provider_geo_search_for_modality(legacy_proj, {"npi", "address_key"}) is legacy_proj
    )

    po_scope = SimpleNamespace(
        uses_live_base=True,
        mixed_network_ids=(),
        pure_provider_only_ids=(200,),
        pure_po_network_ids=(200,),
        evidence_relation_sql='"registry"."network_provider_evidence"',
        location_policy=SimpleNamespace(service_area_states=frozenset()),
        base_relation_sql="mrf.entity_address_unified",
        is_pure_provider_only=False,
        is_combined=True,
    )
    po_ctx = po_npi.CombinedPoGeoContext(
        po_scope=po_scope,
        base_extra_filters=[],
        base_plan_pos=0,
        provider_search=legacy_proj,
        minimum=0,
        score_and_geo=(0, True, 41.8, -87.6, 10.0, None),
        ilike_clause="",
        taxonomy_conditions="",
        query_flags=(False, False, False, False),
        unified_cols=unified_cols,
        claims_scope=None,
    )
    monkeypatch.setattr(po_npi, "scoped_public_base_address_relation_sql", lambda: "mrf.entity_address_unified")
    po_branch = await po_npi.build_combined_po_branch(
        po_ctx,
        score_ctx_cls=near_providers_query._NearbyScoreFilterContext,
        append_scores=near_providers_query._append_nearby_score_and_ownership_filters,
        build_nearby_query=_build_test_nearby_query,
        exact_geo_precision=lambda _rel: "",
    )
    assert po_branch is not None
    assert po_branch.search_table_sql is None
    assert "NOT COALESCE(a.is_telehealth_only, false)" in po_branch.extra_clause


@pytest.mark.asyncio
async def test_legacy_provider_geo_projection_declined_in_custom_db_branch():
    """Decline layout-10 provider_geo_search lacking is_telehealth_only in custom-network DB geo branch."""
    from api import custom_network_read_scope as custom_scope_mod
    from api import provider_geo_search
    from api.npi import near_providers_query

    legacy_proj = provider_geo_search.ProviderGeoSearch(
        '"mrf".provider_geo_search_g50', layout=10, has_address_score=True, has_telehealth_only=False
    )
    unified_cols = {"npi", "address_key", "location_key", "is_telehealth_only"}
    pinned_net = custom_scope_mod.PinnedCustomNetwork(
        network_id=1_500_000_501,
        version=1,
        address_mode="db_plus_csv",
        member_count=10,
        location_count=0,
        display_name="Synthetic DB",
    )
    custom_scope = custom_scope_mod.CustomNetworkReadScope(
        client_id="client_synth",
        client_revision=1,
        selected_networks=(pinned_net,),
        unfiltered_networks=(pinned_net,),
        base_schema="mrf",
        base_table="entity_address_unified",
        has_inferred_npi=False,
        has_telehealth_only=True,
    )
    custom_ctx = custom_scope_mod.CustomGeoBranchContext(
        base_extra_filters=[],
        base_plan_pos=0,
        provider_search=legacy_proj,
        minimum=0,
        min_score=0,
        score_explicit=True,
        in_lat=41.8,
        in_long=-87.6,
        radius=10.0,
        ilike_clause="",
        taxonomy_conditions="",
        use_taxonomy_filter=False,
        primary_only=False,
        use_resolved_taxonomy_arrays=False,
        name_has_trigram=False,
        unified_cols=unified_cols,
        claims_scope=None,
    )
    hooks = custom_scope_mod.CustomGeoBranchHooks(
        score_ctx_cls=near_providers_query._NearbyScoreFilterContext,
        append_scores=near_providers_query._append_nearby_score_and_ownership_filters,
        build_nearby_query=_build_test_nearby_query,
        exact_geo_precision=lambda _rel: "",
    )
    db_branch = await custom_scope_mod._build_custom_db_geo_branch(custom_scope, custom_ctx, hooks)
    assert db_branch.search_table_sql is None
    assert "NOT COALESCE(a.is_telehealth_only, false)" in db_branch.extra_clause


def test_legacy_network_geo_projection_bypassed_when_address_has_telehealth():
    from process.network_compact_layout import CompactAddressRelation

    manifest = _manifest(compact=True, artifacts=True)
    geo_rel = CompactAddressRelation(manifest.schema_name, "network_geo_search")
    object.__setattr__(manifest, "_supports_membership_pages", True)
    object.__setattr__(manifest, "_supports_location_lookup", True)
    object.__setattr__(manifest, "_address_columns", frozenset({"location_key", "is_telehealth_only"}))
    object.__setattr__(manifest.compact_layout, "_geo_search", geo_rel)
    object.__setattr__(manifest.compact_layout, "_network_search", True)
    object.__setattr__(manifest.compact_layout, "_geo_search_has_telehealth_only", False)

    legacy_sql, _ = net_read._provider_query(
        manifest, (11,), (None, None), (None, 42.1, -72.6, 5.0), 0, include_telehealth=False
    )
    assert "NOT COALESCE(selected.is_telehealth_only, false)" in legacy_sql
    assert "network_geo_search" not in legacy_sql
    with network_address_scope.network_address_read_scope(manifest, (11,), access_scope_sha256="a" * 64):
        scoped_rel = network_address_scope.scoped_address_relation_sql("mrf.entity_address_unified")
        assert network_address_scope.scoped_geo_search_relation_sql(scoped_rel, "a.lat IS NOT NULL") is None
        assert network_address_scope.scoped_geo_search_capabilities() == {}

    object.__setattr__(manifest.compact_layout, "_geo_search_has_telehealth_only", True)
    modern_sql, _ = net_read._provider_query(
        manifest, (11,), (None, None), (None, 42.1, -72.6, 5.0), 0, include_telehealth=False
    )
    assert "network_geo_search" in modern_sql
    assert "NOT COALESCE(g.is_telehealth_only, false)" in modern_sql
    with network_address_scope.network_address_read_scope(manifest, (11,), access_scope_sha256="a" * 64):
        scoped_rel = network_address_scope.scoped_address_relation_sql("mrf.entity_address_unified")
        assert network_address_scope.scoped_geo_search_relation_sql(scoped_rel, "a.lat IS NOT NULL") is not None
        assert network_address_scope.scoped_geo_search_capabilities().get("search_has_telehealth_only") is True
