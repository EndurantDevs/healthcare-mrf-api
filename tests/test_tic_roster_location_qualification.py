# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for rate-file provider-only location qualification and TiC TIN co-location."""

from __future__ import annotations

import gzip
import hashlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql

from api import network_address_scope as scope_module
from api import network_provider_only_npi as po_npi
from api import provider_geo_search as geo_search_module
from api.endpoint import npi as npi_endpoint
from api.network_provider_only_location_policy import (
    DEFAULT_PROVIDER_ONLY_LOCATION_POLICY,
    PO_FALLBACK_ROW_FLAG,
    PO_LOCATION_POLICIES_BY_SOURCE_KEY,
    ProviderOnlyLocationPolicy,
    combine_provider_only_location_policies,
    lookup_provider_only_location_policy,
    qualify_provider_only_addresses,
)
from api.network_provider_only_scope import (
    PO_DISCOVERY_VERSION,
    resolve_network_provider_only_scope,
    scoped_public_base_statement,
)
from api.npi_address_alias_hydration import ALIAS_ROW_IDENTITIES_FIELD, MERGED_ADDRESS_KEYS_FIELD
from db.models import EntityAddressUnified
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_serving_read import PinnedNetworkServingManifest
from process.provider_roster_directory_integration import ROSTER_ADAPTERS
from process.provider_roster_directory_normalization import _id as roster_resource_id
from process.registry_effective_network_catalog import effective_catalog_read_scope
from process.tic_network_roster import read_rated_provider_groups
from process.tic_roster_location_qualification import (
    CandidatePremise,
    load_public_candidate_premises,
    qualify_network_roster_premises,
)
from process.tic_roster_refresh import TIC_ROSTER_RECIPES

_CANDIDATE_ID = "00000000-0000-0000-0000-000000000042"
_SCHEMA = "network_candidate_00000000000000000000000000000042"
_CATALOG_GEN = "a" * 64
_CATALOG_SCHEMA = "fhir_catalog_" + "b" * 32
_NPI_1 = 1234567893
_NPI_2 = 1000000004
_NPI_3 = 1234567802
_NPI_ORG = 1999999984

_SITE_A = "11111111-1111-4111-8111-111111111111"
_SITE_B = "22222222-2222-4222-8222-222222222222"
_SITE_C = "33333333-3333-4333-8333-333333333333"
_AK_A1 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
_AK_A2 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
_AK_A3 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3"
_AK_B1 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1"
_AK_C1 = "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"


def _synthetic_address(
    address_key: str,
    premise_key: str,
    state_code: str,
    score: int,
    *,
    location_key: str,
    payer_logits: dict | None = None,
    fallback: bool = True,
) -> dict:
    """Build one synthetic candidate address mapping for provider-only policy tests."""
    address_by_field = {
        "npi": _NPI_1,
        "address_key": address_key,
        "premise_key": premise_key,
        "location_key": location_key,
        "_base_row_identities": [f"location:{location_key}"],
        "state_code": state_code,
        "state_name": state_code,
        "type": "primary",
        "address_precision": "street",
        "first_line": "100 Example Ave",
        "city_name": "Example City",
        "postal_code": "60601",
        "confidence_score": score,
        "address_score": score,
        "source_count": 3,
        "independent_source_count": 2,
        "multi_source_confirmed": True,
        "address_sources": ["nppes", "payer_fhir"],
        "location_status": "active",
    }
    if payer_logits is not None:
        address_by_field["payer_positive_logits"] = payer_logits
    if fallback:
        address_by_field[PO_FALLBACK_ROW_FLAG] = True
    return address_by_field


def _manifest_with_catalog() -> PinnedNetworkServingManifest:
    """Build a compact serving manifest carrying a pinned FHIR catalog generation."""
    base = CompactAddressRelation("mrf", "entity_address_unified")
    layout = CompactNetworkLayout(
        ref_map=CompactAddressRelation(_SCHEMA, "network_slice_ref"),
        base=base,
        artifacts=(CompactEdgeArtifact(_CANDIDATE_ID, _SCHEMA),),
        custom=CompactAddressRelation(_SCHEMA, "entity_address_unified"),
    )
    manifest = PinnedNetworkServingManifest(
        42,
        _CANDIDATE_ID,
        _SCHEMA,
        1,
        {"fhir_catalog": _CATALOG_GEN},
        5,
        "c" * 64,
        base,
    )
    object.__setattr__(manifest, "_compact_layout", layout)
    object.__setattr__(manifest, "_supports_location_lookup", True)
    object.__setattr__(manifest, "_factored_membership", True)
    return manifest


def test_deterministic_policy_registry_and_union_semantics():
    """Verify deterministic source-key policy bindings and multi-network union widening."""
    for recipe in TIC_ROSTER_RECIPES:
        for net in recipe.networks:
            org_id = roster_resource_id("network", net.network_id)
            policy = lookup_provider_only_location_policy(recipe.source_id, org_id)
            assert policy is not None
            assert (recipe.source_id, org_id) in PO_LOCATION_POLICIES_BY_SOURCE_KEY
            assert policy.service_area_states == net.service_area_states
            expected_payers = frozenset({net.corroboration_payer_key}) if net.corroboration_payer_key else frozenset()
            assert policy.corroboration_payer_keys == expected_payers

    bcbs_il = lookup_provider_only_location_policy(
        "bcbs-il-roster-directory", roster_resource_id("network", "blue-advantage-hmo")
    )
    uhc_nhp = lookup_provider_only_location_policy(
        "uhc-commercial-roster-directory", roster_resource_id("network", "uhc-nhp-hmo")
    )
    hs_pa = lookup_provider_only_location_policy(
        "healthsmart-roster-directory", roster_resource_id("network", "healthsmart-physician-ancillary-only")
    )
    hs_accel = lookup_provider_only_location_policy(
        "healthsmart-roster-directory", roster_resource_id("network", "healthsmart-accel")
    )
    assert bcbs_il is not None and uhc_nhp is not None and hs_pa is not None and hs_accel is not None
    assert bcbs_il.service_area_states == frozenset({"IL", "IN", "WI"})
    assert bcbs_il.corroboration_payer_keys == frozenset({"HCSC"})
    assert uhc_nhp.service_area_states == frozenset({"FL"})
    assert hs_pa.service_area_states == frozenset()
    assert hs_accel.service_area_states == frozenset()

    regional_union = combine_provider_only_location_policies([bcbs_il, uhc_nhp])
    assert regional_union.service_area_states == frozenset({"IL", "IN", "WI", "FL"})
    assert regional_union.corroboration_payer_keys == frozenset({"HCSC", "UNITEDHEALTH_GROUP"})

    mixed_national = combine_provider_only_location_policies([bcbs_il, hs_pa])
    assert mixed_national.service_area_states == frozenset()
    assert mixed_national.corroboration_payer_keys == frozenset()


def test_moved_provider_guard_regional_fence_and_raw_bypass():
    """Verify hard regional gate, moved-provider guard, and explicit min_address_score=0 raw bypass."""
    bcbs_policy = ProviderOnlyLocationPolicy(
        service_area_states=frozenset({"IL", "IN", "WI"}),
        corroboration_payer_keys=frozenset({"HCSC"}),
    )
    uhc_national_policy = ProviderOnlyLocationPolicy(
        service_area_states=frozenset(),
        corroboration_payer_keys=frozenset({"UNITEDHEALTH_GROUP"}),
    )
    stale_il = _synthetic_address(
        _AK_B1,
        _SITE_B,
        "IL",
        0,
        location_key="loc-stale-il",
        payer_logits={"HCSC": 2.4, "UNITEDHEALTH_GROUP": 1.9},
    )
    active_fl_variants = [
        _synthetic_address(_AK_A1, _SITE_A, "FL", 94, location_key="loc-fl-1", payer_logits={"CVS_AETNA": 2.1}),
        _synthetic_address(_AK_A2, _SITE_A, "FL", 90, location_key="loc-fl-2", payer_logits={"CVS_AETNA": 1.8}),
        _synthetic_address(_AK_A3, _SITE_A, "FL", 84, location_key="loc-fl-3", payer_logits={"CVS_AETNA": 1.2}),
    ]
    pre_score_rows = [*active_fl_variants, stale_il]

    assert (
        qualify_provider_only_addresses(
            active_fl_variants, pre_score_addresses=pre_score_rows, policy=bcbs_policy, min_score=45
        )
        == []
    )
    assert (
        qualify_provider_only_addresses(
            active_fl_variants, pre_score_addresses=pre_score_rows, policy=uhc_national_policy, min_score=45
        )
        == []
    )
    raw_rows = qualify_provider_only_addresses(
        active_fl_variants,
        pre_score_addresses=pre_score_rows,
        policy=bcbs_policy,
        min_score=0,
        score_explicit=True,
    )
    assert len(raw_rows) == 3


def test_same_payer_collapse_score_band_combined_isolation_and_non_leakage():
    """Verify same-payer collapse, score band fallback, combined-mode isolation, and field stripping."""
    bcbs_policy = ProviderOnlyLocationPolicy(
        service_area_states=frozenset({"IL", "IN", "WI"}),
        corroboration_payer_keys=frozenset({"HCSC"}),
    )
    active_il_v1 = _synthetic_address(_AK_A1, _SITE_A, "IL", 92, location_key="loc-a1", payer_logits={"HCSC": 2.5})
    active_il_v2 = _synthetic_address(_AK_A2, _SITE_A, "IL", 86, location_key="loc-a2", payer_logits={"HCSC": 2.0})
    active_il_other = _synthetic_address(
        _AK_B1, _SITE_B, "IL", 88, location_key="loc-b1", payer_logits={"CVS_AETNA": 2.2}
    )
    qualified_rows = qualify_provider_only_addresses(
        [active_il_v1, active_il_other, active_il_v2],
        policy=bcbs_policy,
        min_score=45,
        npi=_NPI_1,
    )
    assert len(qualified_rows) == 1
    assert qualified_rows[0]["address_key"] == _AK_A1
    assert qualified_rows[0][MERGED_ADDRESS_KEYS_FIELD] == (_AK_A1, _AK_A2)
    assert qualified_rows[0][ALIAS_ROW_IDENTITIES_FIELD] == ["location:loc-a2"]

    uncorroborated_rows = [
        _synthetic_address(_AK_A1, _SITE_A, "IL", 92, location_key="loc-u1"),
        _synthetic_address(_AK_A2, _SITE_A, "IL", 85, location_key="loc-u2"),
        _synthetic_address(_AK_B1, _SITE_B, "IL", 76, location_key="loc-u3"),
        _synthetic_address(_AK_C1, _SITE_C, "IL", 50, location_key="loc-u4"),
    ]
    banded_rows = qualify_provider_only_addresses(uncorroborated_rows, policy=bcbs_policy, min_score=45, npi=_NPI_1)
    assert [addr["address_key"] for addr in banded_rows] == [_AK_A1, _AK_B1]
    assert banded_rows[0][MERGED_ADDRESS_KEYS_FIELD] == (_AK_A1, _AK_A2)

    explicit_ca_office = _synthetic_address(_AK_C1, _SITE_C, "CA", 80, location_key="loc-office-ca", fallback=False)
    fl_fallback = _synthetic_address(_AK_A1, _SITE_A, "FL", 94, location_key="loc-fl-1", fallback=True)
    combined_rows = qualify_provider_only_addresses(
        [explicit_ca_office, fl_fallback],
        policy=bcbs_policy,
        is_pure_provider_only=False,
        min_score=45,
        npi=_NPI_1,
    )
    assert [addr["address_key"] for addr in combined_rows] == [_AK_C1]

    assert "payer_positive_logits" in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS
    assert PO_FALLBACK_ROW_FLAG in npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS
    finalized = npi_endpoint._finalize_public_provider_address(
        dict(active_il_v1), include_sources=True, include_evidence=True
    )
    assert "payer_positive_logits" not in finalized
    assert PO_FALLBACK_ROW_FLAG not in finalized


@pytest.mark.asyncio
async def test_scope_policy_resolution_and_geo_projection_compatibility():
    """Verify catalog-backed PO policy resolution and geo/list SQL regional state pushdown."""
    manifest = _manifest_with_catalog()
    bcbs_source_key = roster_resource_id("network", "blue-advantage-hmo")
    driver = SimpleNamespace(
        fetchrow=AsyncMock(
            side_effect=[
                {"evidence_ok": True, "stats_ok": False, "catalog_ok": False},
                {"schema_name": _CATALOG_SCHEMA},
            ]
        ),
        fetchval=AsyncMock(side_effect=[True, True]),
        fetch=AsyncMock(
            side_effect=[
                [{"network_id": 200, "has_office": False, "has_po": True}],
                [{"network_id": 200, "source_id": "bcbs-il-roster-directory", "source_key": bcbs_source_key}],
            ]
        ),
    )
    po_scope = await resolve_network_provider_only_scope(driver, manifest, (200,), approved_schema="registry")
    assert po_scope is not None
    assert po_scope.location_policy.service_area_states == frozenset({"IL", "IN", "WI"})
    assert po_scope.location_policy.corroboration_payer_keys == frozenset({"HCSC"})

    geo_filters: list[str] = []
    po_npi.prepare_nearby_po_filters(po_scope, geo_filters, None, SimpleNamespace(), min_score=45, score_explicit=False)
    assert any("_po_service_area_states" in clause for clause in geo_filters)
    fake_search = geo_search_module.ProviderGeoSearch("mrf.provider_geo_search_g55", has_address_score=True)
    assert (
        geo_search_module.provider_geo_search_sql(fake_search, " AND ".join(geo_filters))
        == "mrf.provider_geo_search_g55"
    )

    raw_geo_filters: list[str] = []
    po_npi.prepare_nearby_po_filters(
        po_scope, raw_geo_filters, None, SimpleNamespace(), min_score=0, score_explicit=True
    )
    assert not any("_po_service_area_states" in clause for clause in raw_geo_filters)


def test_scoped_parameters_cache_keys_and_payer_logits_statement():
    """Verify _po_service_area_states parameter binding, spoof rejection, cache isolation, and logits SQL."""
    manifest = _manifest_with_catalog()
    po_scope = po_npi.NetworkProviderOnlyScope if hasattr(po_npi, "NetworkProviderOnlyScope") else None
    assert po_scope is None
    from api.network_provider_only_scope import NetworkProviderOnlyScope

    bcbs_scope = NetworkProviderOnlyScope(
        schema_name=_SCHEMA,
        office_network_ids=(),
        pure_po_network_ids=(200,),
        mixed_network_ids=(),
        base_schema="mrf",
        base_table="entity_address_unified",
        custom_schema=_SCHEMA,
        custom_table="entity_address_unified",
        location_policy=ProviderOnlyLocationPolicy(
            service_area_states=frozenset({"IL", "IN", "WI"}),
            corroboration_payer_keys=frozenset({"HCSC"}),
        ),
    )
    with (
        effective_catalog_read_scope("(SELECT 1)", "(SELECT 1)"),
        scope_module.network_address_read_scope(manifest, (200,), provider_only=bcbs_scope) as scope,
    ):
        params_by_name = scope_module.scoped_address_parameters({"limit": 10})
        assert params_by_name["_po_service_area_states"] == ["IL", "IN", "WI"]
        assert scope_module.scoped_address_parameters({"_po_service_area_states": ["IL", "IN", "WI"]})[
            "_po_service_area_states"
        ] == ["IL", "IN", "WI"]
        with pytest.raises(ValueError, match="network_address_reserved_parameter"):
            scope_module.scoped_address_parameters({"_po_service_area_states": ["FL"]})
        cache_key = scope_module.scoped_address_cache_key("base")
        assert PO_DISCOVERY_VERSION in cache_key and "st=IL,IN,WI" in cache_key
        list_clause = po_npi.list_po_service_area_clause(
            scope, min_score=45, score_explicit=False, available_columns={"state_code", "state_name"}
        )
        assert list_clause is not None and "_po_service_area_states" in list_clause
        assert (
            po_npi.list_po_service_area_clause(
                scope, min_score=0, score_explicit=True, available_columns={"state_code"}
            )
            is None
        )

    stmt = select(EntityAddressUnified.npi, EntityAddressUnified.address_key).where(EntityAddressUnified.npi == _NPI_1)
    compiled = str(
        scoped_public_base_statement(stmt, bcbs_scope, include_payer_logits=True).compile(dialect=postgresql.dialect())
    )
    assert "payer_positive_logits" in compiled


def test_read_rated_provider_groups_hashes_tins_and_skips_placeholders(tmp_path):
    """Verify hashed TIN extraction and placeholder EIN rejection without storing raw TINs."""
    ein_a = "12-3456789"
    ein_b = "98-7654321"
    payload_by_field = {
        "provider_references": [
            {
                "provider_group_id": 1,
                "provider_groups": [
                    {"npi": [_NPI_1, _NPI_2, _NPI_ORG], "tin": {"type": "ein", "value": ein_a}},
                    {"npi": [_NPI_3], "tin": {"type": "ein", "value": ein_b}},
                ],
            },
            {
                "provider_group_id": 2,
                "provider_groups": [{"npi": [_NPI_1], "tin": {"type": "ein", "value": "00-0000000"}}],
            },
        ],
        "in_network": [{"negotiated_rates": [{"provider_references": [1, 2]}]}],
    }
    gz_path = tmp_path / "rates.json.gz"
    gz_path.write_bytes(gzip.compress(json.dumps(payload_by_field).encode("utf-8")))

    npis, npis_by_tin, counts_by_exclusion = read_rated_provider_groups(gz_path)
    assert npis == {str(_NPI_1), str(_NPI_2), str(_NPI_3), str(_NPI_ORG)}
    assert counts_by_exclusion == {"invalid_npis": 0, "excluded_network_npis": 0, "undefined_groups": 0}
    expected_digest_a = hashlib.sha256(b"ein:123456789").hexdigest()
    expected_digest_b = hashlib.sha256(b"ein:987654321").hexdigest()
    assert set(npis_by_tin) == {expected_digest_a, expected_digest_b}
    assert all(ein_a not in digest and "123456789" not in digest for digest in npis_by_tin)


def test_qualify_network_roster_premises_tin_colocation_and_fallback():
    """Verify TIN peer co-location and solo-TIN score-band fallback."""
    member_npis = {str(_NPI_1), str(_NPI_2), str(_NPI_3), str(_NPI_ORG)}
    npis_by_tin = {
        hashlib.sha256(b"ein:123456789").hexdigest(): {str(_NPI_1), str(_NPI_2), str(_NPI_ORG)},
        hashlib.sha256(b"ein:987654321").hexdigest(): {str(_NPI_3)},
    }
    candidates_by_npi = {
        str(_NPI_1): [
            CandidatePremise(str(_NPI_1), _SITE_A, "TX", 90, entity_type_code=1),
            CandidatePremise(str(_NPI_1), _SITE_B, "CA", 88, entity_type_code=1),
        ],
        str(_NPI_2): [CandidatePremise(str(_NPI_2), _SITE_A, "TX", 86, entity_type_code=1)],
        str(_NPI_ORG): [CandidatePremise(str(_NPI_ORG), _SITE_A, "TX", 95, entity_type_code=2)],
        str(_NPI_3): [
            CandidatePremise(str(_NPI_3), _SITE_A, "OH", 90, entity_type_code=1),
            CandidatePremise(str(_NPI_3), _SITE_C, "OH", 55, entity_type_code=1),
        ],
    }
    qualified_premises, qualification_report = qualify_network_roster_premises(
        "healthsmart-physician-ancillary-only",
        member_npis,
        npis_by_tin,
        candidates_by_npi,
        policy=DEFAULT_PROVIDER_ONLY_LOCATION_POLICY,
    )
    premises_by_npi = {
        npi: [premise_match for premise_match in qualified_premises if premise_match.npi == npi] for npi in member_npis
    }
    assert [(match.premise_key, match.qualification_basis) for match in premises_by_npi[str(_NPI_1)]] == [
        (_SITE_A, "tin_peer_colocation")
    ]
    assert [(match.premise_key, match.qualification_basis) for match in premises_by_npi[str(_NPI_3)]] == [
        (_SITE_A, "score_band_fallback")
    ]
    assert qualification_report.tin_peer_matched_npis == 3
    assert qualification_report.score_band_fallback_npis == 1
    assert qualification_report.premises_before == 6
    assert qualification_report.premises_after == 4


@pytest.mark.asyncio
async def test_load_public_candidate_premises_and_roster_corroboration_guard():
    """Verify read-only public candidate loading and corroboration_eligible=False across roster adapters."""
    conn = AsyncMock()
    conn.fetchval = AsyncMock(return_value=True)
    conn.fetch = AsyncMock(
        side_effect=[
            [{"npi": str(_NPI_1), "entity_type_code": 1}],
            [
                {
                    "npi": str(_NPI_1),
                    "premise_key": _SITE_A,
                    "state_code": "IL",
                    "state_name": "IL",
                    "confidence_score": 91,
                    "payer_positive_logits": {"HCSC": 2.3},
                }
            ],
        ]
    )
    candidates_by_npi, entity_types_by_npi = await load_public_candidate_premises(conn, {str(_NPI_1)})
    assert entity_types_by_npi == {str(_NPI_1): 1}
    assert len(candidates_by_npi[str(_NPI_1)]) == 1
    assert candidates_by_npi[str(_NPI_1)][0].state_code == "IL"
    assert candidates_by_npi[str(_NPI_1)][0].payer_positive_logits == {"HCSC": 2.3}
    assert "row_origin IN ('base', 'ptg_overlay')" in conn.fetch.await_args_list[1].args[0]

    for adapter in ROSTER_ADAPTERS:
        source_by_field = adapter.source_row(None)
        is_rate_file = adapter.COVERAGE_MODE == "published_rate_file_provider_network_roster"
        assert source_by_field["corroboration_eligible"] is (not is_rate_file)


@pytest.mark.asyncio
async def test_sync_source_corroboration_eligibility_handles_absent_and_present_column():
    """Verify optional corroboration_eligible persistence skips absent columns and updates present ones."""
    from contextlib import asynccontextmanager

    from process.provider_directory_incremental_baseline import sync_source_corroboration_eligibility

    class _FakeDb:
        def __init__(self, has_column: bool) -> None:
            self.has_column = has_column
            self.all_calls: list[tuple[str, dict]] = []
            self.status_calls: list[tuple[str, dict]] = []

        @asynccontextmanager
        async def transaction(self):
            yield

        async def all(self, sql: str, **params):
            self.all_calls.append((sql, params))
            return [{"column_name": "corroboration_eligible"}] if self.has_column else []

        async def status(self, sql: str, **params):
            self.status_calls.append((sql, params))
            return "UPDATE 1"

    noop_db = _FakeDb(has_column=True)
    await sync_source_corroboration_eligibility(noop_db, "mrf", [{"source_id": "fhir-1"}])
    assert noop_db.all_calls == []
    assert noop_db.status_calls == []

    absent_db = _FakeDb(has_column=False)
    await sync_source_corroboration_eligibility(
        absent_db, "mrf", [{"source_id": "bcbs-il-roster-directory", "corroboration_eligible": False}]
    )
    assert len(absent_db.all_calls) == 1
    assert absent_db.status_calls == []

    present_db = _FakeDb(has_column=True)
    await sync_source_corroboration_eligibility(
        present_db, "mrf", [{"source_id": "bcbs-il-roster-directory", "corroboration_eligible": False}]
    )
    assert len(present_db.all_calls) == 1
    assert any("SET corroboration_eligible = :eligible" in sql for sql, _ in present_db.status_calls)
    assert any(params.get("eligible") is False for _, params in present_db.status_calls)


def test_list_candidate_preserves_payer_logits_and_clears_rejected_po_root():
    """Verify list mapping retains payer_positive_logits for qualification and clears empty PO roots."""
    from api.npi_address_score_helpers import _build_search_location_from_mapping, _merge_payer_positive_logits

    mapped = _build_search_location_from_mapping(
        {
            "npi": _NPI_1,
            "address_key": "k1",
            "state_name": "IL",
            "confidence_score": 88,
            "payer_positive_logits": {"HCSC": 2.4},
        },
        address_column_keys=("npi", "address_key", "state_name"),
        excluded_columns=npi_endpoint.PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
        attribution_columns=frozenset({"confidence_score"}),
        is_unified=True,
        attach_site_key=lambda target, _row: target,
        add_contact_fields=lambda target: target,
    )
    assert mapped["payer_positive_logits"] == {"HCSC": 2.4}

    logits_by_field = {"payer_positive_logits": {"HCSC": True}}
    _merge_payer_positive_logits(logits_by_field, {"payer_positive_logits": {"HCSC": 0.0}})
    assert logits_by_field["payer_positive_logits"]["HCSC"] is True

    provider_by_field = {"npi": _NPI_1, "state_name": "FL", "address_key": "k-fl", "confidence_score": 30}
    po_scope = SimpleNamespace(has_provider_only=True)
    assert po_npi.is_fast_list_card_mode("card", None, po_scope) is False
    assert po_npi.is_fast_list_card_mode("card", None, None) is True
    po_npi.sync_list_root_address(provider_by_field, [], ("npi", "state_name", "address_key"), po_scope)
    assert provider_by_field == {"npi": _NPI_1}


@pytest.mark.asyncio
async def test_list_moved_guard_suppresses_unrelated_active_office(monkeypatch):
    """Verify list moved-provider lookup suppresses unrelated active offices for moved PO providers."""
    bcbs_policy = lookup_provider_only_location_policy(
        "bcbs-il-roster-directory", roster_resource_id("network", "blue-advantage-hmo")
    )
    assert bcbs_policy is not None
    po_inner = SimpleNamespace(location_policy=bcbs_policy, is_pure_provider_only=True, is_combined=False)
    po_scope = SimpleNamespace(has_provider_only=True, is_pure_provider_only=True, provider_only=po_inner)

    class _MovedResult:
        def all(self):
            return [{"provider_npi": _NPI_1, "payer_positive_logits": {"HCSC": 2.0}}]

    session = AsyncMock()
    session.execute = AsyncMock(return_value=_MovedResult())
    candidate = _synthetic_address(_AK_A1, _SITE_A, "IL", 90, location_key="loc-a1")
    provider_rows = [{"npi": _NPI_1, "_address_candidates": [candidate]}]
    monkeypatch.setattr(po_npi, "scoped_public_base_address_relation_sql", lambda **_kw: "mrf.entity_address_unified")
    monkeypatch.setattr(po_npi, "scoped_address_parameters", lambda params: dict(params))
    options_by_name = await po_npi.prepare_list_finalize_options(
        po_scope,
        {},
        provider_rows,
        session=session,
        available_columns={"npi", "payer_positive_logits"},
        score_and_mode=(0, 45, False, False, False),
    )
    assert _NPI_1 in options_by_name["moved_po_npis"]
    assert (
        po_npi.finalize_list_ranked_locations(
            [candidate], network_scope=po_scope, npi=_NPI_1, options_by_name=options_by_name
        )
        == []
    )


def test_detail_and_batch_fallback_floor_and_locator(monkeypatch):
    """Verify detail/batch keep fallback-admitted locations and reject out-of-region batch locators."""
    from api import provider_batch

    bcbs_policy = lookup_provider_only_location_policy(
        "bcbs-il-roster-directory", roster_resource_id("network", "blue-advantage-hmo")
    )
    assert bcbs_policy is not None
    po_inner = SimpleNamespace(location_policy=bcbs_policy, is_pure_provider_only=True, is_combined=False)
    po_scope = SimpleNamespace(has_provider_only=True, is_pure_provider_only=True, provider_only=po_inner)

    fallback_row = _synthetic_address(_AK_A1, _SITE_A, "IL", 35, location_key="loc-fb")
    qualified_detail, floor_after = po_npi.finalize_detail_locations(
        [fallback_row],
        [fallback_row],
        po_scope,
        _NPI_1,
        detail_flags=(True, 45, False, 0, 20),
    )
    assert [addr_entry["address_key"] for addr_entry in qualified_detail] == [_AK_A1]
    assert floor_after == 20

    fl_row = _synthetic_address(_AK_B1, _SITE_B, "FL", 80, location_key="loc-fl")
    monkeypatch.setattr(provider_batch.npi, "current_network_address_scope", lambda: po_scope)
    batch_state = provider_batch._NativeBatchState(
        details={_NPI_1: {"npi": _NPI_1}, _NPI_2: {"npi": _NPI_2}},
        addresses={_NPI_1: [fl_row], _NPI_2: [fallback_row]},
        address_members=frozenset({_NPI_1}),
        pre_score_addresses={_NPI_1: [fl_row], _NPI_2: [fallback_row]},
        score_fallback_floors={_NPI_2: 20},
    )
    qualified_state = provider_batch._qualify_native_batch_po_state(batch_state, {"address_key": _AK_B1})
    assert qualified_state.addresses[_NPI_1] == []
    assert _NPI_1 not in qualified_state.address_members
    assert [addr_entry["address_key"] for addr_entry in qualified_state.addresses[_NPI_2]] == [_AK_A1]
    assert qualified_state.score_fallback_floors == {_NPI_2: 20}


@pytest.mark.asyncio
async def test_ascii_guards_boolean_logit_merge_and_json_text_logits(tmp_path):
    """Verify ASCII TIN/NPI guards, order-independent bool/float logit merges, and JSON-text decoding."""
    from process.tic_roster_location_qualification import _merge_premise_logits

    payload_by_field = {
        "provider_references": [
            {
                "provider_group_id": 1,
                "provider_groups": [
                    {
                        "npi": [_NPI_1],
                        "tin": {"type": "ein", "value": "\uff11\uff12\uff13\uff14\uff15\uff16\uff17\uff18\uff19"},
                    }
                ],
            }
        ],
        "in_network": [{"negotiated_rates": [{"provider_references": [1]}]}],
    }
    gz_path = tmp_path / "fullwidth.json.gz"
    gz_path.write_bytes(gzip.compress(json.dumps(payload_by_field).encode("utf-8")))
    npis, npis_by_tin, _ = read_rated_provider_groups(gz_path)
    assert npis == {str(_NPI_1)}
    assert npis_by_tin == {}

    merged_by_payer: dict[str, object] = {"HCSC": True}
    _merge_premise_logits(merged_by_payer, {"HCSC": 0.0})
    assert merged_by_payer["HCSC"] is True

    conn = AsyncMock()
    conn.fetchval = AsyncMock(return_value=True)
    conn.fetch = AsyncMock(
        side_effect=[
            [{"npi": str(_NPI_1), "entity_type_code": 1}],
            [
                {
                    "npi": str(_NPI_1),
                    "premise_key": _SITE_A,
                    "state_code": "IL",
                    "state_name": "IL",
                    "confidence_score": 88,
                    "payer_positive_logits": '{"HCSC": 2.1}',
                }
            ],
        ]
    )
    candidates_by_npi, _ = await load_public_candidate_premises(conn, {str(_NPI_1), "\u00b9234567890"})
    assert list(candidates_by_npi) == [str(_NPI_1)]
    assert candidates_by_npi[str(_NPI_1)][0].payer_positive_logits == {"HCSC": 2.1}


def test_geo_query_outside_service_area_bounds():
    """Verify bounding-box disjointness for distant metros, border cities, and safety fallbacks."""
    from api.network_provider_only_location_policy import is_geo_query_outside_service_area

    il_states = frozenset({"IL", "IN", "WI"})
    fl_states = frozenset({"FL"})
    hi_states = frozenset({"HI"})

    assert is_geo_query_outside_service_area(il_states, lat=25.79, lon=-80.21, radius_miles=25.0) is True
    assert is_geo_query_outside_service_area(fl_states, lat=34.05, lon=-118.24, radius_miles=25.0) is True
    assert is_geo_query_outside_service_area(hi_states, lat=40.71, lon=-74.01, radius_miles=25.0) is True
    assert is_geo_query_outside_service_area(il_states, state_filter="FL") is True
    assert is_geo_query_outside_service_area(il_states, lat=41.88, lon=-87.63, radius_miles=10.0) is False
    assert is_geo_query_outside_service_area(il_states, lat=38.63, lon=-90.20, radius_miles=25.0) is False
    assert is_geo_query_outside_service_area(fl_states, lat=28.54, lon=-81.38, radius_miles=10.0) is False
    assert is_geo_query_outside_service_area(frozenset(), lat=25.79, lon=-80.21, radius_miles=25.0) is False
    assert is_geo_query_outside_service_area(frozenset({"AK"}), lat=25.79, lon=-80.21, radius_miles=25.0) is False
    assert is_geo_query_outside_service_area(il_states, lat=25.79, lon=-80.21, radius_miles=2500.0) is False


@pytest.mark.asyncio
async def test_po_geo_shortcircuit_pure_and_combined():
    """Verify out-of-region geo short-circuits pure and combined PO reads while honoring score=0 bypass."""
    bcbs_policy = lookup_provider_only_location_policy(
        "bcbs-il-roster-directory", roster_resource_id("network", "blue-advantage-hmo")
    )
    assert bcbs_policy is not None
    po_scope = SimpleNamespace(
        is_pure_provider_only=True,
        location_policy=bcbs_policy,
        custom_relation_sql=None,
        pure_po_network_ids=(901,),
        mixed_network_ids=(),
        schema_name=_SCHEMA,
        evidence_relation_sql=f'ONLY "{_SCHEMA}"."network_provider_only_evidence"',
    )
    miami_filters: list[str] = []
    plan_sql, _ = po_npi.prepare_nearby_po_filters(
        po_scope, miami_filters, "SELECT 1", None, score_filter=(45, False, 25.79, -80.21, 25.0, None)
    )
    assert plan_sql is None
    assert miami_filters == ["FALSE"]

    bypass_filters: list[str] = []
    po_npi.prepare_nearby_po_filters(
        po_scope, bypass_filters, "SELECT 1", None, score_filter=(0, True, 25.79, -80.21, 25.0, None)
    )
    assert "FALSE" not in bypass_filters

    combined_ctx = po_npi.CombinedPoGeoContext(
        po_scope,
        [],
        0,
        None,
        0,
        (45, False, 25.79, -80.21, 25.0, None),
        "",
        "",
        (False, False, False, False),
        set(),
    )
    branch = await po_npi.build_combined_po_branch(
        combined_ctx,
        score_ctx_cls=object,
        append_scores=AsyncMock(),
        build_nearby_query=lambda *args, **kwargs: None,
        exact_geo_precision=lambda _table: "TRUE",
    )
    assert branch is None
