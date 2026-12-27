# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for per-network preservation policy, threshold classification, and receipts."""

from __future__ import annotations

import json

import pytest

from process.registry_network_preservation_policy import (
    DEFAULT_MAX_CONSECUTIVE_GENERATIONS,
    MAX_RECEIPT_DECISIONS,
    SUMMARY_KEY,
    CarriedNetworkDecision,
    NetworkBaselineCounts,
    NetworkCandidateCounts,
    NetworkPreservationCounters,
    NetworkPreservationError,
    NetworkPreservationPolicy,
    build_network_preservation_receipt,
    classify_network_preservation,
    is_coarse_suspect_network,
    load_network_preservation_policy,
    network_preservation_sha256,
    validate_network_preservation_receipt,
    verify_network_preservation_receipt,
)


def test_load_policy_defaults_and_env_override(monkeypatch):
    monkeypatch.delenv("HLTHPRT_NETWORK_PRESERVATION_POLICY", raising=False)
    default_policy = load_network_preservation_policy()
    assert default_policy.enabled is True
    assert default_policy.min_missing_npi == 1
    assert default_policy.min_blank_npi == 5
    assert default_policy.min_blank_office_npi == 10
    assert default_policy.drop_tiers == ((500, 0.40), (50, 0.20))
    assert default_policy.max_consecutive_generations == DEFAULT_MAX_CONSECUTIVE_GENERATIONS

    unbounded = load_network_preservation_policy(json.dumps({"max_consecutive_generations": None}))
    assert unbounded.max_consecutive_generations is None

    custom_json = json.dumps(
        {
            "enabled": True,
            "min_missing_npi": 2,
            "min_blank_npi": 8,
            "min_blank_office_npi": 12,
            "drop_tiers": [[100, 0.25], [1000, 0.50]],
            "office_drop_min_prev_npi": 80,
            "office_drop_min_keep_ratio": 0.30,
            "max_consecutive_generations": 3,
            "retired_network_ids": [10, 20],
            "accept_drop_network_ids": [30],
            "accept_drop_source_ids": ["aca:99999:2025"],
        }
    )
    monkeypatch.setenv("HLTHPRT_NETWORK_PRESERVATION_POLICY", custom_json)
    loaded = load_network_preservation_policy()
    assert loaded.drop_tiers == ((1000, 0.50), (100, 0.25))
    assert loaded.max_consecutive_generations == 3
    assert loaded.retired_network_ids == frozenset({10, 20})
    assert loaded.accept_drop_network_ids == frozenset({30})
    assert loaded.accept_drop_source_ids == frozenset({"aca:99999:2025"})


@pytest.mark.parametrize(
    "bad_raw",
    [
        "{not-json",
        "[]",
        json.dumps({"unknown_key": 1}),
        json.dumps({"enabled": "yes"}),
        json.dumps({"min_blank_npi": -1}),
        json.dumps({"drop_tiers": [[50, 1.5]]}),
        json.dumps({"drop_tiers": [[50, 0.2], [50, 0.3]]}),
        json.dumps({"office_drop_min_keep_ratio": -0.1}),
        json.dumps({"max_consecutive_generations": 0}),
        json.dumps({"retired_network_ids": [0]}),
        json.dumps({"accept_drop_source_ids": [""]}),
    ],
)
def test_load_policy_rejects_invalid_inputs(bad_raw):
    with pytest.raises(NetworkPreservationError):
        load_network_preservation_policy(bad_raw)


def test_classify_missing_blank_and_office_wipeout():
    policy = NetworkPreservationPolicy()

    # Disappeared completely from catalog (even 1 provider) -> missing
    missing_decision = classify_network_preservation(
        NetworkBaselineCounts(
            1, total_npi_count=1, office_npi_count=1, provider_only_npi_count=0, unique_location_count=1
        ),
        NetworkCandidateCounts(1, 0, 0, 0, 0, 0, is_in_catalog=False),
        policy,
        predecessor_generation=10,
    )
    assert missing_decision is not None and missing_decision.reason == "missing"

    # Present in catalog, tiny 1-provider clinic goes 1 -> 0 -> NOT carried
    tiny_blank = classify_network_preservation(
        NetworkBaselineCounts(
            2, total_npi_count=1, office_npi_count=1, provider_only_npi_count=0, unique_location_count=1
        ),
        NetworkCandidateCounts(2, 0, 0, 0, 0, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert tiny_blank is None

    # Present in catalog, working 5-provider network goes blank -> blank
    blank_decision = classify_network_preservation(
        NetworkBaselineCounts(
            3, total_npi_count=5, office_npi_count=5, provider_only_npi_count=0, unique_location_count=8
        ),
        NetworkCandidateCounts(3, 0, 0, 0, 0, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert blank_decision is not None and blank_decision.reason == "blank"

    # Office wipeout while provider-only survives -> blank_offices
    office_wipeout = classify_network_preservation(
        NetworkBaselineCounts(
            4, total_npi_count=20, office_npi_count=12, provider_only_npi_count=8, unique_location_count=25
        ),
        NetworkCandidateCounts(4, 8, 0, 8, 0, 8, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert office_wipeout is not None and office_wipeout.reason == "blank_offices"


def test_classify_drop_tiers_and_office_drop():
    policy = NetworkPreservationPolicy()

    # Medium tier (>= 50): 19% kept -> drop_threshold; 25% kept -> healthy
    med_drop = classify_network_preservation(
        NetworkBaselineCounts(
            5, total_npi_count=100, office_npi_count=100, provider_only_npi_count=0, unique_location_count=150
        ),
        NetworkCandidateCounts(5, 19, 19, 0, 25, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert med_drop is not None and med_drop.reason == "drop_threshold"

    med_healthy = classify_network_preservation(
        NetworkBaselineCounts(
            6, total_npi_count=100, office_npi_count=100, provider_only_npi_count=0, unique_location_count=150
        ),
        NetworkCandidateCounts(6, 25, 25, 0, 35, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert med_healthy is None

    # Large tier (>= 500): 35% kept -> drop_threshold; 45% kept -> healthy
    large_drop = classify_network_preservation(
        NetworkBaselineCounts(
            7, total_npi_count=1000, office_npi_count=1000, provider_only_npi_count=0, unique_location_count=1200
        ),
        NetworkCandidateCounts(7, 350, 350, 0, 400, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert large_drop is not None and large_drop.reason == "drop_threshold"

    large_healthy = classify_network_preservation(
        NetworkBaselineCounts(
            8, total_npi_count=2000, office_npi_count=2000, provider_only_npi_count=0, unique_location_count=7000
        ),
        NetworkCandidateCounts(8, 1800, 1800, 0, 3400, 0, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert large_healthy is None

    # Severe office-provider collapse while provider-only surged -> office_drop_threshold
    office_drop = classify_network_preservation(
        NetworkBaselineCounts(
            9, total_npi_count=100, office_npi_count=80, provider_only_npi_count=20, unique_location_count=100
        ),
        NetworkCandidateCounts(9, 80, 10, 70, 12, 70, is_in_catalog=True),
        policy,
        predecessor_generation=10,
    )
    assert office_drop is not None and office_drop.reason == "office_drop_threshold"


def test_classify_overrides_consecutive_cap_and_provenance():
    policy = NetworkPreservationPolicy(
        max_consecutive_generations=2,
        retired_network_ids=frozenset({11}),
        accept_drop_network_ids=frozenset({12}),
    )
    base = NetworkBaselineCounts(10, 100, 100, 0, 100)
    empty = NetworkCandidateCounts(10, 0, 0, 0, 0, 0, is_in_catalog=False)

    # Multi-gen provenance increments from prior carry
    second = classify_network_preservation(
        base,
        empty,
        policy,
        predecessor_generation=11,
        prior_decision={"origin_generation_id": 10, "carried_since_generation": 10, "consecutive_generations": 1},
    )
    assert second is not None
    assert (second.origin_generation_id, second.carried_since_generation, second.consecutive_generations) == (10, 10, 2)

    # Capped at max_consecutive_generations == 2
    third = classify_network_preservation(
        base,
        empty,
        policy,
        predecessor_generation=12,
        prior_decision=second.to_dict(),
    )
    assert third is None

    # Retired, accept_drop, and archived exclusions
    for nid, excluded in ((11, False), (12, False), (13, True)):
        decision = classify_network_preservation(
            NetworkBaselineCounts(nid, 100, 100, 0, 100),
            NetworkCandidateCounts(nid, 0, 0, 0, 0, 0, is_in_catalog=False),
            policy,
            predecessor_generation=10,
            is_excluded=excluded,
        )
        assert decision is None


def test_coarse_suspect_filter_catches_drops_and_skips_healthy():
    policy = NetworkPreservationPolicy()
    large_base = NetworkBaselineCounts(100, 1000, 900, 100, 1500)
    assert is_coarse_suspect_network(large_base, 1400, 100, True, policy) is False
    assert is_coarse_suspect_network(large_base, 0, 0, True, policy) is True
    assert is_coarse_suspect_network(large_base, 0, 100, True, policy) is True
    assert is_coarse_suspect_network(large_base, 300, 50, True, policy) is True
    assert is_coarse_suspect_network(large_base, 1400, 100, True, NetworkPreservationPolicy(enabled=False)) is False


def test_receipt_build_truncation_and_verification():
    policy = NetworkPreservationPolicy()
    decisions = tuple(
        CarriedNetworkDecision(
            network_id=idx + 1,
            reason="missing",
            prev_total_npi=100 + idx,
            new_total_npi=0,
            prev_office_npi=100 + idx,
            new_office_npi=0,
            prev_po_npi=0,
            new_po_npi=0,
            prev_locations=120 + idx,
            origin_generation_id=10,
            carried_since_generation=10,
            consecutive_generations=1,
        )
        for idx in range(MAX_RECEIPT_DECISIONS + 5)
    )
    receipt_doc = build_network_preservation_receipt(
        predecessor_generation=10,
        predecessor_schema="network_candidate_00000000000000000000000000000001",
        decisions=decisions,
        counters=NetworkPreservationCounters(
            broken_network_count=2,
            removed_office_rows=10,
            carried_office_rows=500,
            carried_binding_rows=400,
            removed_provider_only_rows=0,
            carried_provider_only_rows=50,
            carried_address_rows=0,
        ),
        policy=policy,
    )
    assert receipt_doc["carried_network_count"] == MAX_RECEIPT_DECISIONS + 5
    assert len(receipt_doc["decisions"]) == MAX_RECEIPT_DECISIONS
    assert receipt_doc["truncated_decisions"] == 5
    assert validate_network_preservation_receipt(receipt_doc) == receipt_doc

    digest_sha = network_preservation_sha256(receipt_doc)
    candidate_by_field = {
        "validation_json": {SUMMARY_KEY: receipt_doc},
        "source_generations": {SUMMARY_KEY: digest_sha},
    }
    assert verify_network_preservation_receipt(candidate_by_field) == receipt_doc
    assert verify_network_preservation_receipt({"validation_json": {}, "source_generations": {}}) is None

    # Mismatched hash or missing pair fails closed
    with pytest.raises(NetworkPreservationError):
        verify_network_preservation_receipt(
            {"validation_json": {SUMMARY_KEY: receipt_doc}, "source_generations": {SUMMARY_KEY: "0" * 64}}
        )
    with pytest.raises(NetworkPreservationError):
        verify_network_preservation_receipt({"validation_json": {SUMMARY_KEY: receipt_doc}, "source_generations": {}})


@pytest.mark.asyncio
async def test_legacy_non_typed_stage_is_skipped_without_queries():
    from types import SimpleNamespace

    from process.registry_network_preservation import apply_network_generation_preservation
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage

    legacy_stage = RegistrySourceRecipeStage(
        table_name="registry_source_page_" + "0" * 32,
        membership_rows=5,
        omitted_rows=0,
        generation_sha256="a" * 64,
        contribution_revision=3,
        office_matches=SimpleNamespace(bindings=()),
    )
    after = await apply_network_generation_preservation(
        None,
        SimpleNamespace(generation_id=10, candidate_id="00000000-0000-0000-0000-000000000001", schema_name="prev"),
        legacy_stage,
        approved_revision=1,
        catalog_bindings=None,
        control_schema="registry",
    )
    assert after is legacy_stage


class _RetireStubConnection:
    def __init__(self, carried_generations: tuple[str, ...]):
        self.carried_generations = carried_generations
        self.fetch_calls: list[tuple[str, tuple]] = []
        self.execute_calls: list[tuple[str, tuple]] = []

    async def fetch(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        if "SELECT DISTINCT generation FROM" in sql:
            return [{"generation": generation} for generation in self.carried_generations]
        return [{"network_id": 401}]

    async def execute(self, sql: str, *args):
        self.execute_calls.append((sql, args))
        return "DELETE 1"


@pytest.mark.asyncio
async def test_retire_replaced_catalog_sources_retires_carried_prior_generations():
    from types import SimpleNamespace

    from process.registry_imported_catalog_preparation import retire_replaced_catalog_sources

    surviving_gen, carried_gen = "a" * 64, "b" * 64
    connection = _RetireStubConnection((carried_gen,))
    snapshot_by_field = {
        "metadata_approved_revision": 7,
        "source_vector_json": [{"source_generation": surviving_gen}],
    }
    previous_by_field = {"source_vector_json": [{"source_generation": surviving_gen}]}

    await retire_replaced_catalog_sources(
        connection,
        SimpleNamespace(schema_name="fhir_catalog_" + "1" * 32),
        snapshot_by_field,
        previous_by_field,
        "registry",
    )

    assert len(connection.fetch_calls) == 2
    assert "NOT (document_json->'source_scope' ? 'insurance_plan_id')" in connection.fetch_calls[0][0]
    assert connection.fetch_calls[0][1] == ([surviving_gen],)
    assert connection.fetch_calls[1][1] == ([carried_gen],)
    rel_delete_sql, rel_delete_args = connection.execute_calls[0]
    assert "source_id<>'registry-manual'" in rel_delete_sql
    assert rel_delete_args == ([carried_gen],)


@pytest.mark.asyncio
async def test_retire_skips_carried_prior_when_source_companies_only():
    from types import SimpleNamespace

    from process.registry_imported_catalog_preparation import retire_replaced_catalog_sources

    surviving_gen, carried_gen = "a" * 64, "b" * 64
    connection = _RetireStubConnection((carried_gen,))
    snapshot_by_field = {
        "metadata_approved_revision": 7,
        "source_vector_json": [{"source_generation": surviving_gen}],
    }
    previous_by_field = {"source_vector_json": [{"source_generation": surviving_gen}]}

    await retire_replaced_catalog_sources(
        connection,
        SimpleNamespace(schema_name="fhir_catalog_" + "2" * 32),
        snapshot_by_field,
        previous_by_field,
        "registry",
        source_companies_only=True,
    )

    assert connection.fetch_calls == []
    assert connection.execute_calls == []


@pytest.mark.asyncio
async def test_standalone_catalog_sync_preserves_disappeared_networks(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from process import registry_fhir_catalog_sync as sync
    from process import registry_network_preservation as preservation

    preserved_by_kind = {"preserved_networks": 2, "preserved_bindings": 4, "preserved_relationships": 6}
    preserve_mock = AsyncMock(return_value=preserved_by_kind)
    monkeypatch.setattr(preservation, "preserve_disappeared_catalog_networks", preserve_mock)
    monkeypatch.setattr(sync, "hygiene_reprojected_generations", lambda _current: ("c" * 64,))

    loader = object()
    copy_target = SimpleNamespace(schema_name="fhir_catalog_" + "3" * 32)
    snapshot_by_field = {"metadata_generation": "a" * 64}
    previous_by_field = {"metadata_generation": "b" * 64, "schema_name": "fhir_catalog_" + "4" * 32}

    assert (
        await sync._preserve_disappeared_catalog_if_needed(
            loader, copy_target, snapshot_by_field, None, {}, "registry", source_companies_only=False
        )
        is None
    )
    assert (
        await sync._preserve_disappeared_catalog_if_needed(
            loader, copy_target, snapshot_by_field, previous_by_field, {}, "registry", source_companies_only=True
        )
        is None
    )
    preserve_mock.assert_not_awaited()

    report = await sync._preserve_disappeared_catalog_if_needed(
        loader, copy_target, snapshot_by_field, previous_by_field, {}, "registry", source_companies_only=False
    )
    assert report == preserved_by_kind
    preserve_mock.assert_awaited_once_with(
        loader,
        copy_target,
        snapshot_by_field,
        previous_by_field,
        control_schema="registry",
        skip_generations=("c" * 64,),
    )
