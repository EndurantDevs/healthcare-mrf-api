# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused regressions for network canonical office promotion across geo, detail, batch, and list."""

from __future__ import annotations

import json
from collections import OrderedDict
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import network_address_scope, provider_geo_sql
from api import network_canonical_office_promotion as office_promotion
from api import network_provider_only_npi as po_npi
from api import provider_detail_network_metadata as metadata_module
from api.npi_address_alias_hydration import (
    ALIAS_IDENTITY_TARGETS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    MERGED_ADDRESS_KEYS_FIELD,
    PROMOTED_MATCHED_LOCATIONS_FIELD,
    PROMOTED_VERIFIED_MEMBERS_FIELD,
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    bind_merged_office_location_keys,
    current_merged_office_location_keys,
    record_merged_office_location_keys,
)
from api.npi_address_score_helpers import _fill_address_scalars
from api.npi_address_site_collapse import (
    bind_merged_office_address_keys,
    current_merged_office_address_keys,
)
from process.network_compact_layout import CompactAddressRelation, CompactEdgeArtifact, CompactNetworkLayout
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_network_catalog_read import RegistryNetworkCatalogError

_TEST_NPI = 1234567890
_SITE_KEY = "00000000-0000-4000-8000-000000000100"
_BARE_AK = "00000000-0000-4000-8000-000000000100"
_SUITE_D_AK = "00000000-0000-4000-8000-000000000101"
_SUITE_C_AK = "00000000-0000-4000-8000-000000000102"
_SUITE_A_AK = "00000000-0000-4000-8000-000000000103"
_OTHER_SITE_AK = "00000000-0000-4000-8000-000000000201"
_OTHER_SITE_2_AK = "00000000-0000-4000-8000-000000000301"


def _compact_scope(
    *,
    network_ids: tuple[int, ...] = (1177982,),
    with_custom: bool = False,
    has_provider_only: bool = False,
    is_pure_provider_only: bool = False,
    address_columns: tuple[str, ...] | None = None,
    compact: bool = True,
) -> SimpleNamespace:
    candidate_id = "11111111-1111-4111-8111-111111111111"
    candidate_schema = "network_candidate_" + candidate_id.replace("-", "")
    layout = (
        CompactNetworkLayout(
            ref_map=CompactAddressRelation(candidate_schema, "network_slice_ref"),
            base=CompactAddressRelation("mrf", "entity_address_unified"),
            artifacts=(CompactEdgeArtifact(candidate_id, candidate_schema),),
            custom=CompactAddressRelation(candidate_schema, "network_custom_address") if with_custom else None,
        )
        if compact
        else None
    )
    manifest = PinnedNetworkServingManifest(
        generation_id=42,
        candidate_id=candidate_id,
        schema_name=candidate_schema,
        schema_revision=1,
        source_generations={},
        approved_custom_revision=1,
        manifest_sha256="a" * 64,
        address_relation=CompactAddressRelation("mrf", "entity_address_unified"),
    )
    if layout is not None:
        object.__setattr__(manifest, "_compact_layout", layout)
    if address_columns is not None:
        object.__setattr__(manifest, "_address_columns", frozenset(address_columns))
    return SimpleNamespace(
        network_ids=network_ids,
        excluded_network_ids=(),
        legacy_checksums=None,
        access_scope_sha256="b" * 64,
        has_provider_only=has_provider_only,
        is_pure_provider_only=is_pure_provider_only,
        manifest=manifest,
    )


def _public_office_row(address_key: str, second_line: str | None, location_key: str, **overrides_by_field) -> dict:
    site_key = overrides_by_field.get("premise_key", _SITE_KEY)
    score = overrides_by_field.get("score", 92)
    address_sources = list(overrides_by_field.get("address_sources") or ["provider_directory_fhir"])
    formatted = (
        f"500 Example Pkwy {second_line}, Example City, FL 32566"
        if second_line
        else "500 Example Pkwy, Example City, FL 32566"
    )
    office_map = {
        "npi": overrides_by_field.get("npi", _TEST_NPI),
        "inferred_npi": overrides_by_field.get("inferred_npi"),
        "entity_type": overrides_by_field.get("entity_type", "npi"),
        "location_key": location_key,
        "row_origin": overrides_by_field.get("row_origin", "base"),
        "address_key": address_key,
        "premise_key": site_key,
        "address_site_key": site_key,
        "address_precision": "street",
        "checksum": 1001,
        "type": overrides_by_field.get("row_type", "practice"),
        "first_line": "500 Example Pkwy",
        "second_line": second_line,
        "city_name": "Example City",
        "state_name": "FL",
        "state_code": "FL",
        "postal_code": "32566",
        "country_code": "US",
        "telephone_number": overrides_by_field.get("telephone_number", "821-496-0108"),
        "phone_number": overrides_by_field.get("phone_number", "8214960108"),
        "phone_extension": None,
        "formatted_address": formatted,
        "lat": 30.40,
        "long": -86.86,
        "source_count": len(address_sources),
        "confidence_score": score,
        "address_score": score,
        "address_score_tier": 4,
        "address_sources": address_sources,
        "location_status": overrides_by_field.get("location_status", "active"),
        "_base_row_identities": [f"location:{location_key}"],
    }
    return office_map


class _FakeBaseConn:
    def __init__(self, rows: list[dict]):
        self.rows = rows
        self.queries: list[tuple[str, dict]] = []

    async def execute(self, statement, params):
        self.queries.append((str(statement), dict(params)))
        return SimpleNamespace(all=lambda: list(self.rows))


def test_scope_eligibility_rejects_flat_and_provider_only_scopes():
    assert office_promotion.is_eligible_promotion_scope(_compact_scope()) is True
    assert office_promotion.is_eligible_promotion_scope(_compact_scope(compact=False)) is False
    assert office_promotion.is_eligible_promotion_scope(_compact_scope(has_provider_only=True)) is False
    assert office_promotion.is_eligible_promotion_scope(_compact_scope(is_pure_provider_only=True)) is False
    assert office_promotion.is_eligible_promotion_scope(None) is False


def _sample_geo_bare_row() -> dict[str, object]:
    return {
        "npi": _TEST_NPI,
        "address_key": _BARE_AK,
        "address_site_key": _SITE_KEY,
        "premise_key": _SITE_KEY,
        "first_line": "500 EXAMPLE PKWY",
        "second_line": None,
        "telephone_number": "821-414-6194",
        "phone_number": "8214146194",
        "address_score": 70,
        "confidence_score": 70,
        "distance": 1.25,
        "lat": 30.401,
        "long": -86.861,
        "source_count": 2,
        "address_sources": ["mrf", "provider_directory_fhir"],
        "location_status": "active",
        "_geo_office_key": _SUITE_D_AK,
        "_geo_location_key": "loc-bare",
        "_cursor_distance_meters": 2011.0,
    }


@pytest.mark.asyncio
async def test_geo_promotion_promotes_bare_to_suite_preserves_loo_and_ownership():
    """Geo promotion adopts canonical suite/phone while preserving LOO score, coords, and provider ownership."""
    scope = _compact_scope(with_custom=True)
    suite_practice = _public_office_row(_SUITE_D_AK, "Ste D", "loc-suite-d", score=92, entity_type="npi")
    facility_anchor = _public_office_row(
        _SUITE_D_AK,
        "Ste D",
        "loc-facility",
        score=100,
        entity_type="facility_anchor",
        npi=None,
        inferred_npi=_TEST_NPI,
        phone_number="8214146194",
        telephone_number="821-414-6194",
    )
    conn = _FakeBaseConn([facility_anchor, suite_practice])
    geo_row_map = _sample_geo_bare_row()
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]] = {(_TEST_NPI, _BARE_AK): ("loc-bare",)}

    promoted = await office_promotion.promote_geo_page_canonical_offices(
        conn,
        [geo_row_map],
        scope=scope,
        merged_keys_by_office=merged_keys_by_office,
        allowed_lks_by_office=allowed_lks_by_office,
    )

    assert (geo_row_map["address_key"], geo_row_map["second_line"], geo_row_map["phone_number"]) == (
        _SUITE_D_AK,
        "Ste D",
        "8214960108",
    )
    assert (geo_row_map["address_score"], geo_row_map["distance"], geo_row_map["lat"], geo_row_map["long"]) == (
        70,
        1.25,
        30.401,
        -86.861,
    )
    assert geo_row_map[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] == [_SUITE_D_AK, _BARE_AK]
    assert promoted == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)}
    assert merged_keys_by_office == {(_TEST_NPI, _SUITE_D_AK): (_SUITE_D_AK, _BARE_AK)}
    assert "NOT EXISTS (SELECT 1 FROM ONLY" in conn.queries[0][0]


@pytest.mark.asyncio
async def test_geo_promotion_preserves_canonical_membership_when_both_a_and_b_matched():
    scope = _compact_scope()
    suite_row = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d")
    conn = _FakeBaseConn([suite_row])
    geo_row_map = {
        "npi": _TEST_NPI,
        "address_key": _BARE_AK,
        "address_site_key": _SITE_KEY,
        "premise_key": _SITE_KEY,
        "address_score": 88,
        "location_status": "active",
        "_geo_office_key": _SUITE_D_AK,
        "_geo_location_key": "loc-bare",
    }
    merged_keys_by_office = {(_TEST_NPI, _BARE_AK): (_BARE_AK, _SUITE_D_AK)}
    allowed_lks_by_office = {(_TEST_NPI, _BARE_AK): ("loc-bare",), (_TEST_NPI, _SUITE_D_AK): ("loc-d",)}

    promoted = await office_promotion.promote_geo_page_canonical_offices(
        conn,
        [geo_row_map],
        scope=scope,
        merged_keys_by_office=merged_keys_by_office,
        allowed_lks_by_office=allowed_lks_by_office,
    )

    assert promoted == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK, _SUITE_D_AK)}
    assert geo_row_map[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] == [_SUITE_D_AK, _BARE_AK]


@pytest.mark.asyncio
async def test_geo_promotion_unmanaged_preserves_all_merged_siblings_and_respects_min_score():
    scope = _compact_scope()
    suite_row = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=55)
    conn = _FakeBaseConn([suite_row])
    geo_row_map = {
        "npi": _TEST_NPI,
        "address_key": _BARE_AK,
        "address_site_key": _SITE_KEY,
        "premise_key": _SITE_KEY,
        "address_score": 80,
        "location_status": "active",
        "_geo_office_key": _SUITE_D_AK,
        PUBLIC_MERGED_ADDRESS_KEYS_FIELD: [_BARE_AK, _SUITE_C_AK],
    }

    skipped = await office_promotion.promote_geo_page_canonical_offices(
        conn, [geo_row_map], scope=scope, merged_keys_by_office={}, allowed_lks_by_office={}, min_score=70
    )
    assert skipped == {} and geo_row_map["address_key"] == _BARE_AK

    promoted = await office_promotion.promote_geo_page_canonical_offices(
        conn, [geo_row_map], scope=scope, merged_keys_by_office={}, allowed_lks_by_office={}, min_score=45
    )
    assert promoted == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK, _SUITE_C_AK)}
    assert geo_row_map[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] == [_SUITE_D_AK, _BARE_AK, _SUITE_C_AK]


@pytest.mark.asyncio
async def test_detail_promotion_flattens_nested_collapse_and_vetoes_ambiguous_inferred_suite():
    scope = _compact_scope()
    public_bare = _public_office_row(
        _BARE_AK, None, "loc-b", phone_number="8214146194", telephone_number="821-414-6194"
    )
    public_suite_d = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d")
    matched_nested_map = {
        **public_bare,
        "address_score": 76,
        MERGED_ADDRESS_KEYS_FIELD: (_BARE_AK, _SUITE_C_AK),
        ALIAS_ROW_IDENTITIES_FIELD: ["location:loc-c"],
        ALIAS_IDENTITY_TARGETS_FIELD: {"location:loc-c": (_TEST_NPI, _SUITE_C_AK)},
    }
    conn = _FakeBaseConn([public_bare, public_suite_d])
    promoted_map = await office_promotion.promote_network_addresses_map(
        conn, {_TEST_NPI: [matched_nested_map]}, scope=scope, min_score=45, dedupe_and_rank=lambda rows: list(rows)
    )

    winner = promoted_map[_TEST_NPI][0]
    assert (winner["address_key"], winner["phone_number"], winner["address_score"]) == (_SUITE_D_AK, "8214960108", 76)
    assert winner[PROMOTED_VERIFIED_MEMBERS_FIELD] == (_BARE_AK, _SUITE_C_AK)
    assert winner[PROMOTED_MATCHED_LOCATIONS_FIELD] == {_BARE_AK: ("loc-b",), _SUITE_C_AK: ("loc-c",)}
    assert "a.premise_key = req.premise_key AND a.npi = req.npi" in conn.queries[0][0]
    assert "a.npi IS NULL AND a.inferred_npi = req.npi" in conn.queries[0][0]

    inferred_conflict = _public_office_row(_SUITE_A_AK, "Ste A", "loc-a", npi=None, inferred_npi=_TEST_NPI)
    ambiguous_conn = _FakeBaseConn([public_bare, public_suite_d, inferred_conflict])
    unpromoted = await office_promotion.promote_network_addresses_map(
        ambiguous_conn, {_TEST_NPI: [public_bare]}, scope=scope, min_score=45, dedupe_and_rank=lambda rows: list(rows)
    )
    assert unpromoted[_TEST_NPI][0]["address_key"] == _BARE_AK


@pytest.mark.asyncio
async def test_custom_origin_isolation_and_retained_heap_columns():
    minimal_cols = (
        "npi",
        "entity_type",
        "location_key",
        "row_origin",
        "address_key",
        "premise_key",
        "address_precision",
        "checksum",
        "type",
        "first_line",
        "second_line",
        "city_name",
        "state_name",
        "postal_code",
        "country_code",
        "telephone_number",
        "phone_number",
        "phone_extension",
        "formatted_address",
        "confidence_score",
        "source_count",
    )
    scope = _compact_scope(address_columns=minimal_cols)
    public_bare = _public_office_row(
        _BARE_AK, None, "loc-b", phone_number="8214146194", telephone_number="821-414-6194"
    )
    public_suite = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d")
    custom_bare_map = {**public_bare, "row_origin": "network_custom"}
    custom_suite_map = {**public_suite, "row_origin": "network_custom"}

    conn = _FakeBaseConn([public_bare, public_suite])
    custom_only = await office_promotion.promote_network_addresses_map(
        conn, {_TEST_NPI: [custom_bare_map]}, scope=scope, min_score=45, dedupe_and_rank=lambda rows: list(rows)
    )
    assert custom_only[_TEST_NPI][0]["address_key"] == _BARE_AK and conn.queries == []

    collision_conn = _FakeBaseConn([public_bare, public_suite])
    collided = await office_promotion.promote_network_addresses_map(
        collision_conn,
        {_TEST_NPI: [public_bare, custom_suite_map]},
        scope=scope,
        min_score=45,
        dedupe_and_rank=lambda rows: list(rows),
    )
    assert [entry["address_key"] for entry in collided[_TEST_NPI]] == [_BARE_AK, _SUITE_D_AK]
    assert "global_logit" not in collision_conn.queries[0][0]
    assert "a.npi = req.npi" in collision_conn.queries[0][0]


def _fake_metadata_session(fact_doc: str, captured_params: list[dict] | None = None):
    async def _execute(_stmt, params):
        if captured_params is not None:
            captured_params.append(dict(params))
        return SimpleNamespace(
            mappings=lambda: SimpleNamespace(one_or_none=lambda: {"bounded": True, "facts_json": fact_doc})
        )

    return SimpleNamespace(in_transaction=lambda: True, execute=_execute)


@pytest.mark.asyncio
async def test_managed_metadata_verifies_promoted_member_and_fails_closed(monkeypatch):
    """Managed metadata verifies promoted physical members and fails closed when evidence is empty."""
    scope = _compact_scope(network_ids=(1177982,))
    monkeypatch.setattr(network_address_scope, "current_network_address_scope", lambda: scope)
    monkeypatch.setattr(metadata_module, "current_network_address_scope", lambda: scope)
    monkeypatch.setattr(metadata_module, "current_catalog_networks_sql", lambda: None)
    fact_doc = json.dumps(
        [
            {
                "npi": _TEST_NPI,
                "address_key": _BARE_AK,
                "location_key": "loc-bare",
                "network_id": 1177982,
                "provider_system": "npi",
                "provider_id": f"{_TEST_NPI:010d}",
                "location_id": _BARE_AK,
                "evidence_id": "ev-1",
            }
        ]
    )
    captured_params: list[dict] = []
    provider_map = {
        "npi": _TEST_NPI,
        "address_list": [{"address_key": _SUITE_D_AK, "first_line": "500 Example Pkwy", "second_line": "Ste D"}],
    }
    with (
        bind_merged_office_address_keys(),
        bind_merged_office_location_keys(),
        office_promotion.bind_promoted_office_members(),
    ):
        office_promotion.record_promoted_office_members({(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)})
        record_merged_office_location_keys({(_TEST_NPI, _BARE_AK): ("loc-bare",)})
        projected = await metadata_module.project_managed_collection_metadata(
            _fake_metadata_session(fact_doc, captured_params),
            scope.manifest,
            [provider_map],
            include_sources=False,
            include_evidence=False,
        )
        assert captured_params[0]["metadata_address_keys"] == [_BARE_AK]
        assert captured_params[0]["metadata_location_keys"] == ["loc-bare"]
        assert projected[0]["address_list"][0]["network_memberships"] == [
            {
                "network_id": 1177982,
                "provider_system": "npi",
                "provider_id": f"{_TEST_NPI:010d}",
                "location_id": _BARE_AK,
            }
        ]
        with pytest.raises(RegistryNetworkCatalogError):
            await metadata_module.project_managed_collection_metadata(
                _fake_metadata_session("[]"),
                scope.manifest,
                [provider_map],
                include_sources=False,
                include_evidence=False,
            )


@pytest.mark.asyncio
async def test_list_promotion_runs_before_limit_slicing_and_preserves_total():
    scope = _compact_scope()
    bare_a = _public_office_row(_BARE_AK, None, "loc-bare", phone_number="8214146194", telephone_number="821-414-6194")
    suite_d = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d")
    office_2 = _public_office_row(_OTHER_SITE_AK, None, "loc-2", premise_key=_OTHER_SITE_AK)
    office_3 = _public_office_row(_OTHER_SITE_2_AK, None, "loc-3", premise_key=_OTHER_SITE_2_AK)
    conn = _FakeBaseConn([bare_a, suite_d])
    provider_result_map = {
        "npi": _TEST_NPI,
        "_address_candidates": [bare_a, suite_d, office_2, office_3],
        "_address_candidates_complete": True,
        "_address_total": 4,
    }

    await po_npi.finalize_list_page_candidates(
        [provider_result_map],
        scope,
        {},
        session_and_cols=(conn, None),
        score_and_mode=(0, 45, False, False, False, 3),
        rank_candidates=lambda candidates: list(candidates),
    )

    assert len(provider_result_map["_selected_locations"]) == 3
    assert provider_result_map["_selected_location_total"] == 3
    assert provider_result_map["_selected_locations"][0]["address_key"] == _SUITE_D_AK


def _build_list_search_candidate(raw_row: dict[str, object]) -> dict[str, object]:
    from api.endpoint.npi import (
        PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
        PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
        _add_canonical_contact_fields_to_address,
        _attach_public_address_site_key,
    )
    from api.npi_address_score_helpers import _build_search_location_from_mapping
    from db.models import NPIAddress

    return _build_search_location_from_mapping(
        raw_row,
        address_column_keys=tuple(column.key for column in NPIAddress.__table__.columns),
        excluded_columns=PUBLIC_ADDRESS_EXCLUDED_COLUMNS,
        attribution_columns=PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS,
        is_unified=True,
        attach_site_key=_attach_public_address_site_key,
        add_contact_fields=_add_canonical_contact_fields_to_address,
    )


@pytest.mark.asyncio
async def test_list_search_mapping_promotes_and_hydrates_site_key_row():
    from api.npi_address_score_helpers import merge_hydrated_list_locations

    scope = _compact_scope()
    bare_raw = _public_office_row(
        _BARE_AK, None, "loc-bare", phone_number="8214146194", telephone_number="821-414-6194"
    )
    suite_raw = _public_office_row(
        _SUITE_D_AK, "Ste D", "loc-d", phone_number="8214960108", telephone_number="821-496-0108"
    )
    built_bare = _build_list_search_candidate(bare_raw)
    assert "premise_key" not in built_bare and built_bare["address_site_key"] == _SITE_KEY
    assert built_bare["row_origin"] == "base"

    provider_result_map = {
        "npi": _TEST_NPI,
        "_address_candidates": [built_bare],
        "_address_candidates_complete": True,
        "_address_total": 1,
    }
    await po_npi.finalize_list_page_candidates(
        [provider_result_map],
        scope,
        {},
        session_and_cols=(_FakeBaseConn([bare_raw, suite_raw]), None),
        score_and_mode=(0, 45, False, False, False, 3),
        rank_candidates=lambda candidates: list(candidates),
    )
    merged = merge_hydrated_list_locations(
        provider_result_map["_selected_locations"],
        {"loc-bare": dict(bare_raw)},
        require_complete_alias_hydration=True,
    )
    assert len(merged) == 1
    assert merged[0]["address_key"] == _SUITE_D_AK
    assert merged[0]["phone_number"] == "8214960108"
    assert merged[0]["merged_address_keys"] == [_SUITE_D_AK, _BARE_AK]


@pytest.mark.asyncio
async def test_list_promotion_guards_custom_and_filters():
    scope = _compact_scope()
    bare_raw = _public_office_row(
        _BARE_AK, None, "loc-bare", phone_number="8214146194", telephone_number="821-414-6194"
    )
    suite_raw = _public_office_row(
        _SUITE_D_AK, "Ste D", "loc-d", phone_number="8214960108", telephone_number="821-496-0108"
    )
    custom_bare = _build_list_search_candidate({**bare_raw, "row_origin": "network_custom"})
    assert custom_bare["row_origin"] == "network_custom"
    cases = [
        (custom_bare, {}, False),
        (_build_list_search_candidate(bare_raw), {"phone_digits": "8214146194"}, True),
        (_build_list_search_candidate(bare_raw), {"plan_release_id": "rel-1"}, True),
    ]
    for candidate_map, filters_map, has_narrowed in cases:
        provider_map = {
            "npi": _TEST_NPI,
            "_address_candidates": [candidate_map],
            "_address_candidates_complete": True,
            "_address_total": 1,
        }
        await po_npi.finalize_list_page_candidates(
            [provider_map],
            scope,
            filters_map,
            session_and_cols=(_FakeBaseConn([bare_raw, suite_raw]), None),
            score_and_mode=(0, 45, False, False, has_narrowed, 3),
            rank_candidates=lambda candidates: list(candidates),
        )
        assert provider_map["_selected_locations"][0]["address_key"] == _BARE_AK


@pytest.mark.asyncio
async def test_list_promotion_respects_inactive_suite_status():
    scope = _compact_scope()
    bare_raw = _public_office_row(
        _BARE_AK, None, "loc-bare", phone_number="8214146194", telephone_number="821-414-6194"
    )
    suite_raw = _public_office_row(
        _SUITE_D_AK, "Ste D", "loc-d", phone_number="8214960108", telephone_number="821-496-0108"
    )
    active_bare = _build_list_search_candidate(bare_raw)
    active_bare["location_status"] = "active"
    status_provider_map = {
        "npi": _TEST_NPI,
        "_address_candidates": [active_bare],
        "_address_candidates_complete": True,
        "_address_total": 1,
    }

    async def _mark_suite_inactive(rows):
        for row in rows:
            row["location_status"] = "inactive" if row.get("address_key") == _SUITE_D_AK else "active"

    await po_npi.finalize_list_page_candidates(
        [status_provider_map],
        scope,
        {},
        session_and_cols=(_FakeBaseConn([bare_raw, suite_raw]), None),
        score_and_mode=(0, 45, False, False, False, 3),
        rank_candidates=lambda candidates: list(candidates),
        apply_statuses=_mark_suite_inactive,
    )
    assert status_provider_map["_selected_locations"][0]["address_key"] == _BARE_AK


@pytest.mark.asyncio
async def test_exact_promoted_detail_respects_score_fallback_and_strict_explicit_floor():
    scope = _compact_scope()
    low_bare = _public_office_row(
        _BARE_AK, None, "loc-b", score=35, phone_number="8214146194", telephone_number="821-414-6194"
    )
    low_suite = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=35)

    async def fetch_site(_site_key):
        return [low_bare]

    conn = _FakeBaseConn([low_bare, low_suite])
    matched_default, winner_default = await office_promotion.resolve_exact_promoted_detail(
        _TEST_NPI,
        _SUITE_D_AK,
        eligibility_and_score=(True, 45, False),
        session=conn,
        scope=scope,
        fetch_site_candidates=fetch_site,
        dedupe_and_rank=lambda rows: list(rows),
    )
    assert len(matched_default) == 1 and winner_default is not None and winner_default["address_key"] == _SUITE_D_AK

    matched_explicit, winner_explicit = await office_promotion.resolve_exact_promoted_detail(
        _TEST_NPI,
        _SUITE_D_AK,
        eligibility_and_score=(True, 45, True),
        session=conn,
        scope=scope,
        fetch_site_candidates=fetch_site,
        dedupe_and_rank=lambda rows: list(rows),
    )
    assert matched_explicit == [] and winner_explicit is None


def test_imported_geo_anchor_sql_warm_cache_and_atomic_scalar_merge():
    office_anchor = provider_geo_sql._anchor_ctes(SimpleNamespace(use_office_identity=True))
    assert "_geo_office_key = CAST(:__custom_import_geo_cursor_address_key AS uuid)" in office_anchor
    plain_anchor = provider_geo_sql._anchor_ctes(SimpleNamespace(use_office_identity=False))
    assert "_geo_office_key" not in plain_anchor

    caches = (OrderedDict(), {}, {}, {})
    office_promotion.detail_cache_set(
        caches,
        "k1",
        b"{}",
        (
            {(_TEST_NPI, _SUITE_D_AK): (_SUITE_D_AK, _BARE_AK)},
            {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)},
            {(_TEST_NPI, _BARE_AK): ("loc-b",)},
        ),
        ttl_seconds=60.0,
        max_keys=4,
        now_monotonic=10.0,
    )
    with (
        bind_merged_office_address_keys(),
        bind_merged_office_location_keys(),
        office_promotion.bind_promoted_office_members(),
    ):
        hit = office_promotion.detail_cache_get(caches, "k1", ttl_seconds=60.0, max_keys=4, now_monotonic=20.0)
        assert hit == b"{}"
        assert current_merged_office_address_keys() == {(_TEST_NPI, _SUITE_D_AK): (_SUITE_D_AK, _BARE_AK)}
        assert office_promotion.current_promoted_office_members() == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)}
        assert current_merged_office_location_keys() == {(_TEST_NPI, _BARE_AK): ("loc-b",)}

    base_addr_map = {"telephone_number": "821-496-0108", "phone_number": "8214960108", "phone_extension": None}
    other_addr_map = {
        "telephone_number": "821-414-6194 ext 204",
        "phone_number": "8214146194",
        "phone_extension": "204",
    }
    _fill_address_scalars(base_addr_map, other_addr_map)
    assert base_addr_map["phone_number"] == "8214960108"
    assert base_addr_map["phone_extension"] is None


@pytest.mark.asyncio
async def test_geo_status_guard_rejects_inactive_winner_without_mutating_row():
    scope = _compact_scope()
    suite_row = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d")
    bare_row = _public_office_row(_BARE_AK, None, "loc-bare")
    conn = _FakeBaseConn([bare_row, suite_row])
    geo_row_map = {field: value for field, value in _sample_geo_bare_row().items() if field != "location_status"}

    async def _mark_suite_inactive(rows):
        for row in rows:
            row["location_status"] = "inactive" if row.get("address_key") == _SUITE_D_AK else "active"

    promoted = await office_promotion.promote_geo_page_canonical_offices(
        conn,
        [geo_row_map],
        scope=scope,
        merged_keys_by_office={},
        allowed_lks_by_office={},
        apply_statuses=_mark_suite_inactive,
    )
    assert promoted == {}
    assert geo_row_map["address_key"] == _BARE_AK
    assert "location_status" not in geo_row_map


@pytest.mark.asyncio
async def test_already_matched_canonical_copies_full_score_bundle_and_keeps_incompatible_separate():
    scope = _compact_scope()
    public_suite_row = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=90)
    public_bare_row = _public_office_row(_BARE_AK, None, "loc-b", score=90)
    active_suite_map = {
        **public_suite_row,
        "address_score": 70,
        "confidence_score": 70,
        "location_status": "active",
        "distinct_payer_count": 1,
        "fhir_payer_credit": 1.0,
    }
    active_bare_map = {
        **public_bare_row,
        "address_score": 95,
        "confidence_score": 95,
        "location_status": "active",
        "distinct_payer_count": 6,
        "fhir_payer_credit": 5.0,
    }
    conn = _FakeBaseConn([public_bare_row, public_suite_row])

    merged_by_npi = await office_promotion.promote_network_addresses_map(
        conn,
        {_TEST_NPI: [dict(active_bare_map), dict(active_suite_map)]},
        scope=scope,
        min_score=45,
        dedupe_and_rank=lambda candidates: list(candidates),
    )
    assert len(merged_by_npi[_TEST_NPI]) == 1
    assert merged_by_npi[_TEST_NPI][0]["address_key"] == _SUITE_D_AK
    assert merged_by_npi[_TEST_NPI][0]["confidence_score"] == 95
    assert merged_by_npi[_TEST_NPI][0]["distinct_payer_count"] == 6
    assert merged_by_npi[_TEST_NPI][0]["fhir_payer_credit"] == 5.0

    inactive_bare_map = {**active_bare_map, "location_status": "inactive"}
    split_by_npi = await office_promotion.promote_network_addresses_map(
        _FakeBaseConn([public_bare_row, public_suite_row]),
        {_TEST_NPI: [inactive_bare_map, dict(active_suite_map)]},
        scope=scope,
        min_score=45,
        dedupe_and_rank=lambda candidates: list(candidates),
    )
    assert sorted(entry["address_key"] for entry in split_by_npi[_TEST_NPI]) == sorted([_BARE_AK, _SUITE_D_AK])


@pytest.mark.asyncio
async def test_geo_site_fallback_promotes_unrepresented_canonical_suite():
    """Singleton geo bare rows whose canonical suite is absent from network_geo_search promote via site fallback."""
    scope = _compact_scope()
    bare_public = _public_office_row(
        _BARE_AK, None, "loc-bare", score=94, phone_number="8214146194", telephone_number="821-414-6194"
    )
    suite_public = _public_office_row(
        _SUITE_D_AK, "Ste D", "loc-suite-d", score=94, phone_number="8214960108", telephone_number="821-496-0108"
    )
    geo_row_map = {
        **_sample_geo_bare_row(),
        "address_score": 72,
        "confidence_score": 72,
        "distance": 0.85,
        "_geo_office_key": _BARE_AK,
        "_cursor_office_key": _BARE_AK,
        "_geo_shares_office": False,
    }
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]] = {(_TEST_NPI, _BARE_AK): ("loc-bare",)}

    promoted = await office_promotion.promote_geo_page_canonical_offices(
        _FakeBaseConn([bare_public, suite_public]),
        [geo_row_map],
        scope=scope,
        merged_keys_by_office=merged_keys_by_office,
        allowed_lks_by_office=allowed_lks_by_office,
    )
    assert (geo_row_map["address_key"], geo_row_map["second_line"], geo_row_map["phone_number"]) == (
        _SUITE_D_AK,
        "Ste D",
        "8214960108",
    )
    assert (geo_row_map["address_score"], geo_row_map["distance"], geo_row_map["_cursor_office_key"]) == (
        72,
        0.85,
        _BARE_AK,
    )
    assert geo_row_map[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] == [_SUITE_D_AK, _BARE_AK]
    assert promoted == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)}
    assert merged_keys_by_office == {(_TEST_NPI, _SUITE_D_AK): (_SUITE_D_AK, _BARE_AK)}
    assert allowed_lks_by_office == {(_TEST_NPI, _BARE_AK): ("loc-bare",)}


@pytest.mark.asyncio
async def test_geo_site_fallback_keeps_matched_phone_and_guards_duplicates():
    """Site fallback retains matched bare phone when canonical has none and avoids duplicate page offices."""
    scope = _compact_scope()
    bare_public = _public_office_row(
        _BARE_AK, None, "loc-bare", score=94, phone_number="8214146194", telephone_number="821-414-6194"
    )
    suite_public = _public_office_row(
        _SUITE_D_AK, "Ste D", "loc-suite-d", score=94, phone_number=None, telephone_number=None
    )
    phoneless_geo_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}
    promoted = await office_promotion.promote_geo_page_canonical_offices(
        _FakeBaseConn([bare_public, suite_public]),
        [phoneless_geo_map],
        scope=scope,
        merged_keys_by_office={},
        allowed_lks_by_office={},
    )
    assert promoted == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)}
    assert (phoneless_geo_map["address_key"], phoneless_geo_map["phone_number"]) == (_SUITE_D_AK, "8214146194")

    existing_suite_map = {
        **_sample_geo_bare_row(),
        "address_key": _SUITE_D_AK,
        "second_line": "Ste D",
        "_geo_office_key": _SUITE_D_AK,
        "_geo_location_key": "loc-suite-d",
        "_geo_shares_office": False,
    }
    sibling_bare_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}
    blocked = await office_promotion.promote_geo_page_canonical_offices(
        _FakeBaseConn([bare_public, suite_public]),
        [existing_suite_map, sibling_bare_map],
        scope=scope,
        merged_keys_by_office={},
        allowed_lks_by_office={},
    )
    assert blocked == {} and sibling_bare_map["address_key"] == _BARE_AK


@pytest.mark.asyncio
async def test_geo_site_fallback_vetoes_ambiguous_and_inactive_winners():
    """Site fallback enforces multi-suite ambiguity and status-compatibility vetoes."""
    scope = _compact_scope()
    bare_public = _public_office_row(_BARE_AK, None, "loc-bare", score=92)
    suite_d = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=92)
    suite_a = _public_office_row(_SUITE_A_AK, "Ste A", "loc-a", score=92)

    ambiguous_row_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}
    assert (
        await office_promotion.promote_geo_page_canonical_offices(
            _FakeBaseConn([bare_public, suite_d, suite_a]),
            [ambiguous_row_map],
            scope=scope,
            merged_keys_by_office={},
            allowed_lks_by_office={},
        )
        == {}
    )
    assert ambiguous_row_map["address_key"] == _BARE_AK

    status_row_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}

    async def _mark_suite_inactive(rows):
        for entry in rows:
            entry["location_status"] = "inactive" if entry.get("address_key") == _SUITE_D_AK else "active"

    assert (
        await office_promotion.promote_geo_page_canonical_offices(
            _FakeBaseConn([bare_public, suite_d]),
            [status_row_map],
            scope=scope,
            merged_keys_by_office={},
            allowed_lks_by_office={},
            apply_statuses=_mark_suite_inactive,
        )
        == {}
    )
    assert status_row_map["address_key"] == _BARE_AK


@pytest.mark.asyncio
async def test_geo_site_fallback_vetoes_low_score_and_custom_origin_rows():
    """Site fallback enforces min_score floors and skips network_custom rows without querying base."""
    scope = _compact_scope()
    low_bare = _public_office_row(_BARE_AK, None, "loc-bare", score=65)
    low_suite = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=65)
    floor_row_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}
    assert (
        await office_promotion.promote_geo_page_canonical_offices(
            _FakeBaseConn([low_bare, low_suite]),
            [floor_row_map],
            scope=scope,
            merged_keys_by_office={},
            allowed_lks_by_office={},
            min_score=80,
        )
        == {}
    )
    assert floor_row_map["address_key"] == _BARE_AK

    custom_conn = _FakeBaseConn([low_bare, low_suite])
    custom_row_map = {
        **_sample_geo_bare_row(),
        "row_origin": "network_custom",
        "_geo_office_key": _BARE_AK,
        "_geo_shares_office": False,
    }
    assert (
        await office_promotion.promote_geo_page_canonical_offices(
            custom_conn,
            [custom_row_map],
            scope=scope,
            merged_keys_by_office={},
            allowed_lks_by_office={},
        )
        == {}
    )
    assert custom_conn.queries == []


@pytest.mark.asyncio
async def test_geo_hydration_runs_site_fallback_and_skips_card():
    """Geo office hydration invokes site fallback for singleton managed rows except in card view."""
    from contextlib import asynccontextmanager

    from api import provider_geo_office as geo_office

    scope = _compact_scope()
    bare_public = _public_office_row(_BARE_AK, None, "loc-bare", score=92)
    suite_public = _public_office_row(_SUITE_D_AK, "Ste D", "loc-d", score=92)
    conn = _FakeBaseConn([bare_public, suite_public])
    opened_calls: list[int] = []

    @asynccontextmanager
    async def _conn_factory():
        opened_calls.append(1)
        yield conn

    nearby = SimpleNamespace(use_office_identity=True, search_table_sql="network_candidate.network_geo_search")
    full_row_map = {**_sample_geo_bare_row(), "_geo_office_key": _BARE_AK, "_geo_shares_office": False}
    card_row_map = dict(full_row_map)

    with network_address_scope.network_address_read_scope(scope.manifest, scope.network_ids):
        card_plan = await geo_office.prepare_near_office_page_hydration(
            [card_row_map],
            nearby=nearby,
            query_parameters_by_name={},
            connection_factory=_conn_factory,
            populate_row=lambda *_args: None,
            view_mode="card",
            min_score=45,
        )
        assert not opened_calls and card_row_map["address_key"] == _BARE_AK
        assert card_plan.promoted_members_by_office == {}

        full_plan = await geo_office.prepare_near_office_page_hydration(
            [full_row_map],
            nearby=nearby,
            query_parameters_by_name={},
            connection_factory=_conn_factory,
            populate_row=lambda *_args: None,
            view_mode="",
            min_score=45,
        )
        assert len(opened_calls) == 1
        assert (full_row_map["address_key"], full_row_map["second_line"]) == (_SUITE_D_AK, "Ste D")
        assert full_plan.promoted_members_by_office == {(_TEST_NPI, _SUITE_D_AK): (_BARE_AK,)}
        assert full_plan.merged_keys_by_office == {(_TEST_NPI, _SUITE_D_AK): (_SUITE_D_AK, _BARE_AK)}
        assert full_plan.allowed_location_keys_by_office == {(_TEST_NPI, _BARE_AK): ("loc-bare",)}
