# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for plan-scoped directory Core primitives: top-networks, membership, and office_only."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sanic import Sanic
from sanic.exceptions import InvalidUsage

from api import network_address_scope as scope_mod
from api.endpoint import network_catalog as catalog_ep
from api.provider_collection_network_contract import parse_managed_collection_query
from api.provider_collection_network_read import _validated_inputs
from api.provider_detail_network_contract import parse_managed_detail_query
from api.provider_detail_network_read import _native_args
from process.registry_catalog_policy import POLICY_V2, RegistryOrganizationVisibility
from process.registry_company_top_networks import (
    CompanyTopNetworksQuery,
    TopNetworkCandidate,
    is_top_network_candidate_eligible,
    parse_company_top_networks_query,
    read_company_top_networks,
)
from process.registry_network_catalog_read import RegistryNetworkCatalogError
from process.registry_provider_network_membership import (
    parse_provider_network_membership_query,
    read_provider_network_membership,
)

COMPANY_UUID = "11111111-1111-4111-8111-111111111111"

_FIXTURE_NETWORKS = (
    {"network_id": 10, "display_name": "Choice Plus", "benefit_codes": ["medical"]},
    {"network_id": 20, "display_name": "Options PPO", "benefit_codes": ["medical"]},
    {"network_id": 30, "display_name": "Choice Tier 1", "benefit_codes": ["medical"]},
    {"network_id": 40, "display_name": "PTG Only Net", "benefit_codes": ["medical"]},
    {"network_id": 50, "display_name": "Medicare Advantage", "benefit_codes": ["medical"]},
    {"network_id": 60, "display_name": "Zero Office Net", "benefit_codes": ["medical"]},
)

_FIXTURE_BINDINGS = (
    {"network_id": 10, "source_system": "fhir", "scope_json": {}},
    {"network_id": 20, "source_system": "fhir", "scope_json": {}},
    {"network_id": 30, "source_system": "fhir", "scope_json": {"kind": "uhc_plan_tier_v1"}},
    {"network_id": 40, "source_system": "ptg", "scope_json": {}},
    {"network_id": 50, "source_system": "fhir", "scope_json": {}},
    {"network_id": 60, "source_system": "fhir", "scope_json": {}},
)

_FIXTURE_STATS = (
    {
        "network_id": 10,
        "total_npi_count": 300,
        "office_npi_count": 200,
        "unique_location_count": 150,
        "state_count": 2,
        "states": ["CA", "TX"],
    },
    {
        "network_id": 20,
        "total_npi_count": 500,
        "office_npi_count": 450,
        "unique_location_count": 400,
        "state_count": 3,
        "states": ["CA", "NY", "TX"],
    },
    {
        "network_id": 30,
        "total_npi_count": 400,
        "office_npi_count": 400,
        "unique_location_count": 300,
        "state_count": 1,
        "states": ["CA"],
    },
    {
        "network_id": 40,
        "total_npi_count": 800,
        "office_npi_count": 0,
        "unique_location_count": 0,
        "state_count": 0,
        "states": [],
    },
    {
        "network_id": 50,
        "total_npi_count": 900,
        "office_npi_count": 900,
        "unique_location_count": 700,
        "state_count": 50,
        "states": ["CA"],
    },
    {
        "network_id": 60,
        "total_npi_count": 50,
        "office_npi_count": 0,
        "unique_location_count": 0,
        "state_count": 0,
        "states": [],
    },
)


class _FakeHeaders(dict):
    def getall(self, key, default=None):
        if key not in self:
            return [] if default is None else default
        val = self[key]
        return val if isinstance(val, list) else [val]

    def get(self, key, default=None):
        if key not in self:
            return default
        val = self[key]
        return val[0] if isinstance(val, list) else val


class _FakeTopNetworksConn:
    """Stub asyncpg connection returning synthetic company, binding, and stats fixtures."""

    async def fetchval(self, sql, *args):
        """Return whether the query asks for the fixture company record."""
        return 1 if "record_kind='company'" in sql else 0

    async def fetchrow(self, sql, *args):
        """Return synthetic company_links JSON with assertions for network 20."""
        if "record_kind='company_links'" in sql:
            return {
                "record_json": {
                    "network_ids": [10, 20, 30, 40, 50, 60],
                    "network_assertions": [
                        {
                            "network_id": 20,
                            "benefit_domain": "medical",
                            "benefit_plan_ids": ["hpplan_demo_1"],
                        }
                    ],
                }
            }
        return None

    async def fetch(self, sql, *args):
        """Return synthetic network, binding, or stats rows matching the SQL probe."""
        if "record_kind='network'" in sql and "record_kind='network_binding'" not in sql:
            return list(_FIXTURE_NETWORKS)
        if "record_kind='network_binding'" in sql:
            return list(_FIXTURE_BINDINGS)
        if "net_stats_12" in sql:
            return list(_FIXTURE_STATS)
        return []


def _v2_policy_body(query: dict, *, client_id: str = "client-1", excluded_companies: list[str] | None = None) -> bytes:
    """Serialize a POLICY_V2 serving envelope with a valid access_scope_sha256 digest."""
    normalized_by_field = {
        "client_id": client_id,
        "contract_version": POLICY_V2,
        "excluded_company_ids": excluded_companies or [],
        "excluded_group_ids": [],
        "excluded_network_ids": [],
        "organization_visibility_default": "system_wide",
        "policy_revision": 7,
    }
    digest = hashlib.sha256(
        json.dumps(normalized_by_field, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()
    envelope_by_field = {
        **normalized_by_field,
        "policy_revision": "7",
        "access_scope_sha256": digest,
        "query": query,
    }
    return json.dumps(envelope_by_field).encode("utf-8")


def test_parse_company_top_networks_query_validation():
    """Validate defaults, state parsing, generation parsing, and invalid field rejection."""
    query, generation = parse_company_top_networks_query({"company_id": COMPANY_UUID})
    assert query.company_id == COMPANY_UUID
    assert query.benefit_domain == "medical"
    assert query.exclude_medicare_medicaid is True
    assert query.limit == 50
    assert query.states == ()
    assert generation is None

    dental, gen = parse_company_top_networks_query(
        {
            "company_id": COMPANY_UUID,
            "benefit_domain": "dental",
            "state": "ca, ny",
            "limit": 15,
            "network_generation": "42",
        }
    )
    assert dental.benefit_domain == "dental"
    assert dental.exclude_medicare_medicaid is False
    assert dental.states == ("CA", "NY")
    assert dental.limit == 15
    assert gen == 42

    with pytest.raises(RegistryNetworkCatalogError):
        parse_company_top_networks_query({"company_id": "not-a-uuid"})
    with pytest.raises(RegistryNetworkCatalogError):
        parse_company_top_networks_query({"company_id": COMPANY_UUID, "limit": 51})
    with pytest.raises(RegistryNetworkCatalogError):
        parse_company_top_networks_query({"company_id": COMPANY_UUID, "benefit_domain": "pharmacy"})
    with pytest.raises(RegistryNetworkCatalogError):
        parse_company_top_networks_query({"company_id": COMPANY_UUID, "unknown": True})


def test_is_top_network_candidate_eligible_filters():
    """Verify structural, office-backed, benefit-domain, state, and gov-program eligibility filters."""
    base_candidate = TopNetworkCandidate(
        display_name="Open Access Plus",
        benefit_codes=("medical",),
        has_root_binding=True,
        office_npi_count=250_000,
        has_stats=True,
        assertion_domains=frozenset(),
        states=("CA", "NY"),
    )
    base_query = CompanyTopNetworksQuery(company_id=COMPANY_UUID)

    assert is_top_network_candidate_eligible(base_candidate, base_query) is True
    assert is_top_network_candidate_eligible(replace(base_candidate, has_root_binding=False), base_query) is False
    assert is_top_network_candidate_eligible(replace(base_candidate, office_npi_count=0), base_query) is False
    assert is_top_network_candidate_eligible(replace(base_candidate, benefit_codes=("dental",)), base_query) is False
    assert (
        is_top_network_candidate_eligible(
            replace(base_candidate, benefit_codes=(), display_name="DPPO Dental"), base_query
        )
        is False
    )
    assert (
        is_top_network_candidate_eligible(
            replace(base_candidate, display_name="UnitedHealthcare Medicare Advantage"), base_query
        )
        is False
    )
    assert (
        is_top_network_candidate_eligible(replace(base_candidate, display_name="Community Plan Medicaid"), base_query)
        is False
    )
    assert (
        is_top_network_candidate_eligible(
            replace(base_candidate, display_name="Medicare Advantage PPO"),
            replace(base_query, exclude_medicare_medicaid=False),
        )
        is True
    )
    assert is_top_network_candidate_eligible(base_candidate, replace(base_query, states=("TX",))) is False
    assert is_top_network_candidate_eligible(base_candidate, replace(base_query, states=("NY",))) is True
    assert (
        is_top_network_candidate_eligible(
            replace(base_candidate, benefit_codes=("dental",), display_name="Cigna DPPO"),
            replace(base_query, benefit_domain="dental"),
        )
        is True
    )


@pytest.mark.asyncio
async def test_read_company_top_networks_filters_and_ranks():
    """Verify ranking by office NPI count, structural filtering, and company exclusion denial."""
    manifest = SimpleNamespace(
        generation_id=12,
        approved_custom_revision=99,
        source_generations={},
        compact_layout=SimpleNamespace(network_stats_schema="net_stats_12"),
    )
    query, _ = parse_company_top_networks_query({"company_id": COMPANY_UUID})
    response_body = await read_company_top_networks(
        _FakeTopNetworksConn(),
        query,
        excluded_network_ids=(),
        organization_policy=RegistryOrganizationVisibility((), ()),
        control_schema="mrf_registry",
        manifest=manifest,
    )
    assert response_body["total_candidates"] == 2
    assert [entry["network_id"] for entry in response_body["items"]] == [20, 10]
    assert response_body["items"][0]["suggested_for_plan_ids"] == ["hpplan_demo_1"]

    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        await read_company_top_networks(
            _FakeTopNetworksConn(),
            query,
            excluded_network_ids=(),
            organization_policy=RegistryOrganizationVisibility((COMPANY_UUID,), ()),
            control_schema="mrf_registry",
            manifest=manifest,
        )


@pytest.mark.asyncio
async def test_provider_network_membership_query_and_read():
    """Verify membership query validation, visibility exclusion, and office-backed lookup."""
    query, gen = parse_provider_network_membership_query(
        {"npi": "1234567890", "network_ids": [30, 10, 20], "office_only": True, "network_generation": "5"}
    )
    assert query.npi == "1234567890"
    assert query.network_ids == (10, 20, 30)
    assert gen == 5

    with pytest.raises(RegistryNetworkCatalogError):
        parse_provider_network_membership_query({"npi": "bad", "network_ids": [10]})
    with pytest.raises(RegistryNetworkCatalogError):
        parse_provider_network_membership_query({"npi": "1234567890", "network_ids": []})
    with pytest.raises(RegistryNetworkCatalogError):
        parse_provider_network_membership_query({"npi": "1234567890", "network_ids": list(range(1, 102))})

    manifest = SimpleNamespace(
        generation_id=5,
        approved_custom_revision=10,
        schema_name="net_serve_5",
        source_generations={},
        compact_layout=None,
    )

    class _FakeConn:
        async def fetch(self, sql, *args):
            if "registry_approved_record" in sql:
                assert args[1] == ["10", "20"]
                return [{"network_id": 10}, {"network_id": 20}]
            if "entity_address_unified" in sql:
                assert args[0] == 1234567890
                assert args[1] == [10, 20]
                return [{"network_id": 20}]
            return []

    membership_response = await read_provider_network_membership(
        _FakeConn(),
        query,
        excluded_network_ids=(30,),
        control_schema="mrf_registry",
        manifest=manifest,
    )
    assert membership_response["matched_network_ids"] == [20]
    assert membership_response["generation"] == "5"


def test_office_only_contracts_and_headers(monkeypatch):
    """Verify office_only validation on detail/collection contracts and trusted request headers."""
    detail_q = parse_managed_detail_query(
        {
            "npi": "1234567890",
            "include": ["taxonomy"],
            "selector": {"namespace": "canonical", "values": [10, 20]},
            "office_only": True,
        }
    )
    assert detail_q.office_only is True
    assert _native_args(detail_q)["sync_geocode"] == "false"

    with pytest.raises(ValueError):
        parse_managed_detail_query({"npi": "1234567890", "include": ["taxonomy"], "office_only": "true"})

    coll_q = parse_managed_collection_query(
        {
            "kind": "geo",
            "native_query": {"lat": "40.7", "long": "-74.0", "radius": "10"},
            "selector": {"namespace": "canonical", "values": [10]},
            "office_only": True,
        }
    )
    assert coll_q.office_only is True
    _validated_inputs(coll_q)

    with pytest.raises(ValueError):
        parse_managed_collection_query(
            {
                "kind": "geo",
                "native_query": {"lat": "40.7", "long": "-74.0", "radius": "10"},
                "office_only": 1,
            }
        )

    monkeypatch.setattr("api.control_auth.require_control_auth", lambda _req: None)
    req_ok = SimpleNamespace(headers=_FakeHeaders({"X-Network-Office-Only": "true"}))
    assert scope_mod._is_office_only_request(req_ok) is True
    assert len(scope_mod._network_scope_claim(req_ok, {"network_ids": "10,20"})) == 4

    req_bad = SimpleNamespace(headers=_FakeHeaders({"X-Network-Office-Only": "false"}))
    with pytest.raises(InvalidUsage):
        scope_mod._network_scope_claim(req_bad, {"network_ids": "10"})


@pytest.mark.asyncio
async def test_bound_address_read_session_scope_skips_provider_only_when_office_only(monkeypatch):
    """Verify _bound_address_read_session_scope skips provider-only fallback when office_only=True."""
    po_calls: list[bool] = []

    async def _fail_po(*_args, **_kwargs):
        po_calls.append(True)
        raise AssertionError("provider_only resolver must not run when office_only=True")

    monkeypatch.setattr("api.network_provider_only_scope.resolve_network_provider_only_scope", _fail_po)
    monkeypatch.setattr(scope_mod, "effective_catalog_sql", AsyncMock(return_value=None))
    monkeypatch.setattr(scope_mod, "effective_catalog_networks_sql", AsyncMock(return_value=None))

    captured_by_key = {}

    @contextmanager
    def _fake_address_scope(manifest, network_ids, **kwargs):
        captured_by_key["provider_only"] = kwargs.get("provider_only")
        yield SimpleNamespace(
            manifest=manifest,
            network_ids=network_ids,
            provider_only=kwargs.get("provider_only"),
            legacy_checksums=kwargs.get("legacy_checksums"),
        )

    monkeypatch.setattr(scope_mod, "network_address_read_scope", _fake_address_scope)

    txn = object()
    session = SimpleNamespace(get_transaction=lambda: txn)
    manifest = SimpleNamespace(generation_id=1, approved_custom_revision=1, compact_layout=None)
    approved_relation = SimpleNamespace(schema_name="mrf_registry")

    async with scope_mod._bound_address_read_session_scope(
        session,
        txn,
        driver=object(),
        manifest=manifest,
        approved_relation=approved_relation,
        network_ids=(10, 20),
        office_only=True,
    ) as active:
        assert active.provider_only is None
    assert po_calls == []
    assert captured_by_key["provider_only"] is None


def test_network_catalog_routes_wire_top_networks_endpoint(monkeypatch):
    """Verify POST /v1/registry/serving/companies/top-networks enforces POLICY_V2 and returns items."""
    assert "/api/v1/registry/serving/companies/top-networks" in catalog_ep._CATALOG_PATHS

    app = Sanic("test_plan_directory_core_top_networks")
    app.blueprint(catalog_ep.blueprint)

    monkeypatch.setattr(catalog_ep, "require_registry_auth", lambda _req: None)
    monkeypatch.setattr(
        catalog_ep,
        "_read_catalog_snapshot",
        AsyncMock(
            return_value={
                "generation": "7",
                "approved_custom_revision": "3",
                "company_id": COMPANY_UUID,
                "benefit_domain": "medical",
                "total_candidates": 1,
                "items": [{"network_id": 10, "display_name": "PPO"}],
            }
        ),
    )

    v1_body = json.dumps(
        {
            "client_id": "client-1",
            "policy_revision": "1",
            "excluded_network_ids": [],
            "query": {"company_id": COMPANY_UUID},
        }
    ).encode()
    _, v1_resp = app.test_client.post("/v1/registry/serving/companies/top-networks", content=v1_body)
    assert v1_resp.status == 400

    _, ok_resp = app.test_client.post(
        "/v1/registry/serving/companies/top-networks",
        content=_v2_policy_body({"company_id": COMPANY_UUID}),
    )
    assert ok_resp.status == 200
    assert ok_resp.json["items"][0]["network_id"] == 10
    assert ok_resp.headers["X-Network-Generation"] == "7"


def test_network_catalog_routes_wire_membership_endpoint(monkeypatch):
    """Verify POST /v1/registry/serving/providers/network-membership requires POLICY_V2 and returns matches."""
    assert "/api/v1/registry/serving/providers/network-membership" in catalog_ep._CATALOG_PATHS

    app = Sanic("test_plan_directory_core_membership")
    app.blueprint(catalog_ep.blueprint)

    monkeypatch.setattr(catalog_ep, "require_registry_auth", lambda _req: None)
    monkeypatch.setattr(
        catalog_ep,
        "_read_catalog_snapshot",
        AsyncMock(
            return_value={
                "generation": "7",
                "approved_custom_revision": "3",
                "npi": "1234567890",
                "matched_network_ids": [10],
            }
        ),
    )
    _, mem_resp = app.test_client.post(
        "/v1/registry/serving/providers/network-membership",
        content=_v2_policy_body({"npi": "1234567890", "network_ids": [10, 20]}),
    )
    assert mem_resp.status == 200
    assert mem_resp.json["matched_network_ids"] == [10]


@pytest.mark.asyncio
async def test_company_top_networks_query_validation_and_eligibility():
    """Cover list states, empty domain, invalid options, and domain eligibility edge cases."""
    parsed_list, _ = parse_company_top_networks_query(
        {"company_id": COMPANY_UUID, "state": ["ny", "ca"], "benefit_domain": ""}
    )
    assert parsed_list.states == ("CA", "NY")
    assert parsed_list.benefit_domain is None
    assert parsed_list.exclude_medicare_medicaid is True

    for invalid_query in (
        {"company_id": COMPANY_UUID, "exclude_medicare_medicaid": "yes"},
        {"company_id": COMPANY_UUID, "network_generation": "0"},
        {"company_id": COMPANY_UUID, "state": 123},
        {"company_id": COMPANY_UUID, "state": ["CA", "CA"]},
        {"company_id": COMPANY_UUID, "state": ["bad-state!"]},
    ):
        with pytest.raises(RegistryNetworkCatalogError):
            parse_company_top_networks_query(invalid_query)

    base_cand = TopNetworkCandidate(
        display_name="Standard Plan",
        benefit_codes=(),
        has_root_binding=True,
        office_npi_count=100,
        has_stats=True,
        assertion_domains=frozenset(),
        states=("CA",),
    )
    assert (
        is_top_network_candidate_eligible(
            replace(base_cand, benefit_codes=("medical",)),
            CompanyTopNetworksQuery(company_id=COMPANY_UUID, benefit_domain="dental"),
        )
        is False
    )
    assert (
        is_top_network_candidate_eligible(
            base_cand, CompanyTopNetworksQuery(company_id=COMPANY_UUID, benefit_domain="vision")
        )
        is False
    )
    assert (
        is_top_network_candidate_eligible(
            replace(base_cand, display_name="Vision Plus"),
            CompanyTopNetworksQuery(company_id=COMPANY_UUID, benefit_domain="vision"),
        )
        is True
    )
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_source_changed"):
        await read_company_top_networks(_FakeTopNetworksConn(), parsed_list, manifest=None)


class _FhirCatalogConn:
    """Stub asyncpg connection exercising FHIR catalog company, network, and binding tables."""

    def __init__(self, *, has_company=True, has_links=True, has_networks=True):
        self.has_company = has_company
        self.has_links = has_links
        self.has_networks = has_networks

    async def fetchval(self, sql, *_args):
        """Return FHIR company existence when manual company lookup is false."""
        if "record_kind='company'" in sql:
            return False
        if "registry_fhir_catalog_relationship" in sql:
            return self.has_company
        return False

    async def fetchrow(self, sql, *_args):
        """Return JSON-encoded company links containing valid and skipped assertion entries."""
        if "record_kind='company_links'" in sql and self.has_links:
            return {
                "record_json": json.dumps(
                    {
                        "network_ids": [101],
                        "network_assertions": ["ignored", {"network_id": 0}, {"network_id": 102}],
                    }
                )
            }
        return None

    async def fetch(self, sql, *_args):
        """Return FHIR catalog relationships, active networks, and scope bindings."""
        if "registry_fhir_catalog_relationship" in sql:
            return [{"network_id": 103}] if self.has_links else []
        if "registry_fhir_catalog_network" in sql:
            if not self.has_networks:
                return []
            return [
                {"network_id": 101, "display_name": "Manual Only Net", "benefit_codes": ["medical"]},
                {"network_id": 102, "display_name": "Catalog Root Net", "benefit_codes": ["medical"]},
                {"network_id": 103, "display_name": "Plan Scoped Net", "benefit_codes": ["medical"]},
            ]
        if "registry_fhir_catalog_binding" in sql:
            return [
                {"network_id": 102, "source_system": "fhir", "scope_json": "{bad-json"},
                {"network_id": 103, "source_system": "fhir", "scope_json": {"insurance_plan_id": "p1"}},
            ]
        return []


@pytest.mark.asyncio
async def test_company_top_networks_fhir_catalog_paths(monkeypatch):
    """Cover FHIR catalog coordinates, missing stats, empty results, and denied companies."""
    monkeypatch.setattr(
        "process.registry_company_top_networks._catalog_coordinates",
        AsyncMock(return_value=("cat", "fhir_cat_1", 9, "hash")),
    )
    manifest_no_stats = SimpleNamespace(
        generation_id=15,
        approved_custom_revision=4,
        source_generations={},
        compact_layout=None,
    )
    query = CompanyTopNetworksQuery(company_id=COMPANY_UUID)
    res_fhir = await read_company_top_networks(
        _FhirCatalogConn(), query, control_schema="mrf_registry", manifest=manifest_no_stats
    )
    assert [entry["network_id"] for entry in res_fhir["items"]] == [101, 102]
    assert (
        await read_company_top_networks(
            _FhirCatalogConn(has_links=False), query, control_schema="mrf_registry", manifest=manifest_no_stats
        )
    )["items"] == []
    assert (
        await read_company_top_networks(
            _FhirCatalogConn(has_networks=False), query, control_schema="mrf_registry", manifest=manifest_no_stats
        )
    )["items"] == []

    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        await read_company_top_networks(
            _FhirCatalogConn(has_company=False), query, control_schema="mrf_registry", manifest=manifest_no_stats
        )

    monkeypatch.setattr("process.registry_company_top_networks._catalog_coordinates", AsyncMock(return_value=None))
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_detail_denied"):
        await read_company_top_networks(
            _FhirCatalogConn(has_company=False), query, control_schema="mrf_registry", manifest=manifest_no_stats
        )


class _CompactMembershipConn:
    """Stub asyncpg connection recording SQL for compact-layout membership queries."""

    def __init__(self, active_rows, match_rows):
        self.active_rows = active_rows
        self.match_rows = match_rows
        self.seen_sql: list[str] = []

    async def fetch(self, sql, *_args):
        """Return active networks or matched office network IDs."""
        self.seen_sql.append(sql)
        if "effective_nets" in sql:
            return self.active_rows
        return self.match_rows


@pytest.mark.asyncio
async def test_provider_network_membership_validation_and_empty_paths(monkeypatch):
    """Cover invalid query shapes, missing manifest, full exclusion, and inactive networks."""
    for invalid_doc in (
        "bad",
        {"npi": "1234567890", "network_ids": ["10"]},
        {"npi": "1234567890", "network_ids": [10], "office_only": "true"},
        {"npi": "1234567890", "network_ids": [10], "network_generation": "0"},
    ):
        with pytest.raises(RegistryNetworkCatalogError):
            parse_provider_network_membership_query(invalid_doc)

    query, _ = parse_provider_network_membership_query({"npi": "1234567890", "network_ids": [10, 20]})
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_source_changed"):
        await read_provider_network_membership(object(), query, manifest=None)

    base_manifest = SimpleNamespace(
        generation_id=8,
        approved_custom_revision=2,
        schema_name="net_serve_8",
        source_generations={},
        compact_layout=None,
    )
    excluded_all = await read_provider_network_membership(
        object(), query, excluded_network_ids=(10, 20), control_schema="mrf_registry", manifest=base_manifest
    )
    assert excluded_all["matched_network_ids"] == []

    monkeypatch.setattr(
        "process.registry_provider_network_membership.effective_catalog_networks_sql",
        AsyncMock(return_value="mrf_registry.effective_nets"),
    )
    inactive_conn = _CompactMembershipConn([], [])
    assert (
        await read_provider_network_membership(
            inactive_conn, query, control_schema="mrf_registry", manifest=base_manifest
        )
    )["matched_network_ids"] == []


@pytest.mark.asyncio
async def test_provider_network_membership_compact_layouts(monkeypatch):
    """Cover compact layout v1/v2 artifact queries with base and custom office tables."""
    query, _ = parse_provider_network_membership_query({"npi": "1234567890", "network_ids": [10, 20]})
    monkeypatch.setattr(
        "process.registry_provider_network_membership.effective_catalog_networks_sql",
        AsyncMock(return_value="mrf_registry.effective_nets"),
    )
    artifact = SimpleNamespace(schema_name="art_1", candidate_id="22222222-2222-4222-8222-222222222222")
    base_rel = SimpleNamespace(schema_name="base_s", table_name="base_t")
    custom_rel = SimpleNamespace(schema_name="cust_s", table_name="cust_t")
    ref_map = SimpleNamespace(schema_name="ref_s", table_name="ref_t")

    for slice_version, has_dict_ids, expected_marker in (
        (2, True, "d.network_ids"),
        (2, False, "office_bucket"),
        (1, False, "edge_t"),
    ):
        layout = SimpleNamespace(
            slice_contract_version=slice_version,
            has_dict_network_ids=has_dict_ids,
            edge_table_name="edge_t",
            base=base_rel,
            custom=custom_rel,
            ref_map=ref_map,
            artifacts=(artifact,),
        )
        manifest = SimpleNamespace(
            generation_id=9,
            approved_custom_revision=3,
            schema_name="net_serve_9",
            source_generations={},
            compact_layout=layout,
        )
        conn = _CompactMembershipConn([{"network_id": 10}, {"network_id": 20}], [{"network_id": 20}])
        membership_result = await read_provider_network_membership(
            conn, query, control_schema="mrf_registry", manifest=manifest
        )
        assert membership_result["matched_network_ids"] == [20]
        assert any(expected_marker in sql for sql in conn.seen_sql)
        assert any("UNION" in sql for sql in conn.seen_sql)


class _ProviderOnlyMembershipConn:
    """Stub asyncpg connection exercising PK-first provider-only evidence probe and binding verification."""

    def __init__(self, *, has_evidence: bool = True, has_inventory: bool = True, fail_evidence: bool = False):
        self.has_evidence = has_evidence
        self.has_inventory = has_inventory
        self.fail_evidence = fail_evidence
        self.seen_sql: list[str] = []

    async def fetchrow(self, sql, *args):
        """Return synthetic table-presence metadata for provider-only evidence and inventory."""
        self.seen_sql.append(sql)
        return {"has_evidence": self.has_evidence, "has_inventory": self.has_inventory}

    async def fetch(self, sql, *args):
        """Return active networks, office hits, PK evidence hits, or binding-verified network IDs."""
        self.seen_sql.append(sql)
        if "effective_nets" in sql:
            return [{"network_id": 10}, {"network_id": 20}, {"network_id": 30}]
        if "selected_bindings" in sql:
            assert "network_source_inventory" in sql and args == (4, [30], "npi", "1234567890")
            return [{"network_id": 30}]
        if "network_provider_only_evidence" in sql:
            if self.fail_evidence:
                raise PermissionError("permission denied for table network_provider_only_evidence")
            assert args == ([10, 30], "npi", "1234567890")
            return [{"network_id": 30}]
        return [{"network_id": 20}]


@pytest.mark.asyncio
async def test_provider_network_membership_office_only_false_unions_provider_only_evidence(monkeypatch):
    """Honor office_only=False via PK-first probe + binding verification and fail closed on anomalies."""
    from process.registry_source_contribution_store import SUMMARY_KEY

    query, _ = parse_provider_network_membership_query(
        {"npi": "1234567890", "network_ids": [10, 20, 30], "office_only": False}
    )
    monkeypatch.setattr(
        "process.registry_provider_network_membership.effective_catalog_networks_sql",
        AsyncMock(return_value="mrf_registry.effective_nets"),
    )
    monkeypatch.setattr(
        "process.registry_provider_network_membership.effective_catalog_bindings_sql",
        AsyncMock(return_value=None),
    )

    manifest = SimpleNamespace(
        generation_id=10,
        approved_custom_revision=4,
        schema_name="net_serve_10",
        source_generations={},
        compact_layout=None,
    )
    conn = _ProviderOnlyMembershipConn()
    membership_doc = await read_provider_network_membership(
        conn, query, control_schema="mrf_registry", manifest=manifest
    )
    assert membership_doc["matched_network_ids"] == [20, 30]
    assert any("selected_bindings" in sql for sql in conn.seen_sql)

    missing_conn = _ProviderOnlyMembershipConn(has_evidence=False, has_inventory=False)
    fallback_doc = await read_provider_network_membership(
        missing_conn, query, control_schema="mrf_registry", manifest=manifest
    )
    assert fallback_doc["matched_network_ids"] == [20]

    unprojected_manifest = SimpleNamespace(**vars(manifest) | {"source_generations": {SUMMARY_KEY: "abc"}})
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_source_changed"):
        await read_provider_network_membership(
            missing_conn, query, control_schema="mrf_registry", manifest=unprojected_manifest
        )
    with pytest.raises(RegistryNetworkCatalogError, match="registry_network_catalog_source_changed"):
        await read_provider_network_membership(
            _ProviderOnlyMembershipConn(has_evidence=True, has_inventory=False),
            query,
            control_schema="mrf_registry",
            manifest=manifest,
        )
    with pytest.raises(PermissionError, match="permission denied"):
        await read_provider_network_membership(
            _ProviderOnlyMembershipConn(fail_evidence=True), query, control_schema="mrf_registry", manifest=manifest
        )


def test_network_providers_detail_accepts_opt_in_membership_level_all():
    """Allow membership_level=all on detail requests without location filters; reject on list or filtered detail."""
    from api.endpoint.network_providers import _parameters

    detail_req = SimpleNamespace(body=b"", query_string="network_ids=10&membership_level=all", headers={})
    parsed = _parameters(detail_req, is_detail=True)
    assert parsed["membership_level"] == "all" and parsed["network_ids"] == (10,)

    list_req = SimpleNamespace(body=b"", query_string="network_ids=10&membership_level=all", headers={})
    with pytest.raises(ValueError, match="network_provider_request_invalid"):
        _parameters(list_req, is_detail=False)

    for bad_qs in (
        "network_ids=10&membership_level=all&min_address_sources=1",
        "network_ids=10&membership_level=all&lat=40.7&long=-74.0&radius_miles=10",
        "network_ids=10&membership_level=all&location_id=11111111-1111-4111-8111-111111111111",
    ):
        bad_req = SimpleNamespace(body=b"", query_string=bad_qs, headers={})
        with pytest.raises(ValueError, match="network_provider_request_invalid"):
            _parameters(bad_req, is_detail=True)
