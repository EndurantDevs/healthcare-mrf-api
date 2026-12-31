# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for extracted api/pricing service modules and OpenAPI param contracts."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from sanic.exceptions import InvalidUsage
from sqlalchemy import Column, Float, Integer, MetaData, String, Table

from api.endpoint import pricing as pricing_endpoint
from api.pricing import (
    allowed_amount_sql,
    allowed_amounts,
    autocomplete,
    prescriptions,
    provider_procedures,
    quality_profiles,
    quality_scoring,
    taxonomy_evidence,
)
from api.pricing.parsing import INTERNAL_CODE_SYSTEM


def _make_fake_request(args: dict[str, str] | None = None, session: object | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        args=dict(args or {}),
        ctx=SimpleNamespace(sa_session=session or SimpleNamespace()),
    )


def _synthetic_rx_table(table_name: str, *, with_fingerprint: bool = False) -> Table:
    metadata = MetaData()
    columns: list[Column[Any]] = [
        Column("npi", Integer),
        Column("year", Integer),
        Column("provider_name", String),
        Column("provider_type", String),
        Column("city", String),
        Column("state", String),
        Column("zip5", String),
        Column("rx_code_system", String),
        Column("rx_code", String),
        Column("rx_name", String),
        Column("generic_name", String),
        Column("brand_name", String),
        Column("total_claims", Float),
        Column("total_drug_cost", Float),
        Column("total_benes", Float),
    ]
    if with_fingerprint:
        columns.append(Column("source_relation_fingerprint", String))
    return Table(table_name, metadata, *columns)


def test_allowed_amount_scope_and_network_semantics() -> None:
    """Verify allowed-amount scope parsing, fallback gating, and network status derivation."""

    scope = allowed_amount_sql.allowed_amount_scope_from_args(
        {"plan_id": "PLAN-100", "code": "99213", "npi": "1234567890"}
    )
    assert scope == ("PLAN-100", "99213", "CPT", 1234567890)
    assert allowed_amount_sql.supports_allowed_amount_fallback({"plan_id": "PLAN-100", "code": "99213"}) is True
    assert allowed_amount_sql.supports_allowed_amount_fallback({"plan_id": "PLAN-100", "rate": "50"}) is False

    in_network_by_field = allowed_amounts.allowed_amount_network_context(
        [{"network_status": "in_network", "network_semantics": "in_network_historical_allowed_amounts"}]
    )
    assert in_network_by_field["network_status"] == allowed_amount_sql.ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    assert in_network_by_field["network_semantics"] == allowed_amount_sql.ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK

    mixed_by_field = allowed_amounts.allowed_amount_network_context(
        [
            {"network_status": "in_network", "network_semantics": "in_network_historical_allowed_amounts"},
            {
                "network_status": "not_confirmed_in_network",
                "network_semantics": "out_of_network_historical_allowed_amounts",
            },
        ]
    )
    assert mixed_by_field["network_status"] == allowed_amount_sql.ALLOWED_AMOUNT_NETWORK_STATUS_MIXED
    assert mixed_by_field["network_semantics"] == allowed_amount_sql.ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED


def _sample_allowed_amount_rows() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    provider_rows = [
        {
            "npi": 1000000001,
            "provider_name": "UNVERIFIED CLINIC",
            "location_verified": False,
            "city": "Chicago",
            "state": "IL",
            "zip5": "60601",
            "allowed_amount_min": 80.0,
            "allowed_amount_max": 120.0,
            "allowed_amount_avg": 100.0,
            "evidence_count": 1,
            "network_statuses": ["not_confirmed_in_network"],
            "network_semantics_values": ["out_of_network_historical_allowed_amounts"],
        },
        {
            "npi": 1000000002,
            "provider_name": "VERIFIED CLINIC",
            "location_verified": True,
            "city": "Chicago",
            "state": "IL",
            "zip5": "60601",
            "allowed_amount_min": 90.0,
            "allowed_amount_max": 90.0,
            "allowed_amount_avg": 90.0,
            "evidence_count": 1,
            "network_statuses": ["in_network"],
            "network_semantics_values": ["in_network_historical_allowed_amounts"],
        },
    ]
    detail_rows = [
        {
            "npi": 1000000001,
            "allowed_amount": 80.0,
            "billed_charge": 150.0,
            "network_status": "not_confirmed_in_network",
        },
        {"npi": 1000000002, "allowed_amount": 90.0, "billed_charge": 160.0, "network_status": "in_network"},
    ]
    return provider_rows, detail_rows


def test_allowed_amount_provider_list_strips_unverified_addresses() -> None:
    """Verify allowed-amount provider items strip unverified location fields and preserve pricing."""

    provider_rows, detail_rows = _sample_allowed_amount_rows()
    provider_items = allowed_amounts.build_allowed_amount_provider_list(
        provider_rows,
        detail_rows,
        code="99213",
        code_system="CPT",
    )
    assert len(provider_items) == 2
    for provider_item in provider_items:
        assert "city" not in provider_item
        assert "state" not in provider_item
        assert "zip5" not in provider_item
        assert "location" not in provider_item["confidence"]
    assert provider_items[0]["allowed_amount_min"] == 80.0
    assert provider_items[1]["network_status"] == allowed_amount_sql.ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK
    assert provider_items[1]["prices"][0]["allowed_amount"] == 90.0


def test_quality_profiles_and_taxonomy_helpers() -> None:
    """Verify extracted quality threshold and taxonomy preference/classification math."""

    assert quality_profiles.estimated_cost_level_from_rr(0.75) == "$"
    assert quality_profiles.estimated_cost_level_from_rr(1.0) == "$$$"
    assert quality_profiles.estimated_cost_level_from_rr(1.30) == "$$$$$"
    assert quality_scoring.live_confidence_band(85.0) == "high"
    assert quality_scoring.live_confidence_band(60.0) == "medium"
    assert quality_scoring.live_confidence_band(10.0) == "low"
    assert quality_scoring.live_confidence_band(0.0) == "none"
    assert quality_scoring.live_score_method(has_claims=True, has_qpp=True, has_rx=False) == "direct"
    assert quality_scoring.live_score_method(has_claims=False, has_qpp=False, has_rx=False) == "unavailable"

    prescription_items = [
        {"rx_code": "RX1", "prescription_code_system": "HP_RX_CODE", "prescription_code": "RX1"},
        {"rx_code": "RX2", "prescription_code_system": "HP_RX_CODE", "prescription_code": "RX2"},
    ]
    taxonomy_evidence.apply_prescription_code_preferences(
        prescription_items,
        {
            "RX1": {"NDC": ["0001-0002"], "RXNORM": ["11111"]},
            "RX2": {"NDC": [], "RXNORM": ["22222"]},
        },
    )
    assert prescription_items[0]["preferred_prescription_code_system"] == "NDC"
    assert prescription_items[0]["preferred_prescription_code"] == "0001-0002"
    assert prescription_items[1]["preferred_prescription_code_system"] == "RXNORM"
    assert prescription_items[1]["preferred_prescription_code"] == "22222"

    em_resolution = taxonomy_evidence.classify_procedure_taxonomy_resolution(
        reported_code="99213",
        clinical_intent="",
        evidence_items=[],
        allow_hard_filter=False,
    )
    assert em_resolution["needs_intent"] is True
    assert em_resolution["recommended_mode"] == "ambiguous"

    pcp_resolution = taxonomy_evidence.classify_procedure_taxonomy_resolution(
        reported_code="99213",
        clinical_intent="annual wellness checkup",
        evidence_items=[],
        allow_hard_filter=False,
    )
    assert pcp_resolution["taxonomy_source"] == "primary_care_intent"
    assert pcp_resolution["recommended_mode"] == "soft_boost"


@pytest.mark.asyncio
async def test_provider_procedures_ptg2_empty_and_unavailable_geo_benchmarks() -> None:
    """Verify PTG2 empty-route status and unavailable geographic benchmarks payload."""

    geo_table = Table("pricing_procedure_geo_benchmark", MetaData(), Column("year", Integer))
    deps = provider_procedures.ProviderProceduresDeps(
        provider_procedure_table=geo_table,
        provider_table=geo_table,
        procedure_table=geo_table,
        location_table=geo_table,
        procedure_geo_benchmark_table=geo_table,
        search_ptg2_provider_procedures=AsyncMock(return_value=None),
        is_table_available=AsyncMock(return_value=False),
        resolve_year=AsyncMock(return_value=(2024, "request")),
        resolve_internal_codes_for_request=AsyncMock(return_value=([1], {})),
        provider_type_filter_clause=AsyncMock(return_value=(None, None)),
    )
    ptg2_request = _make_fake_request({"plan_id": "PLAN-1", "year": "2024"})
    ptg2_reply = await provider_procedures.execute_list_provider_procedures(ptg2_request, "1234567890", deps=deps)
    ptg2_body = json.loads(ptg2_reply.body)
    assert ptg2_body["pricing_scope"] == "plan_scoped_ptg"
    assert ptg2_body["resolved"] is False
    assert ptg2_body["query"]["status"] == "no_route"
    assert ptg2_body["query"]["ignored_params"] == ["year"]

    geo_request = _make_fake_request({"year": "2024", "state": "il"})
    geo_reply = await provider_procedures.execute_procedure_geo_benchmarks(geo_request, "CPT", "99213", deps=deps)
    geo_body = json.loads(geo_reply.body)
    assert geo_body["query"]["data_status"] == "unavailable"
    assert geo_body["query"]["state"] == "IL"
    assert geo_body["benchmarks"] == {"national": None, "state": None}


def _fake_autocomplete_deps() -> autocomplete.AutocompleteDeps:
    rx_table = _synthetic_rx_table("pricing_provider_prescription")
    rollup_table = _synthetic_rx_table("pricing_provider_prescription_autocomplete", with_fingerprint=True)
    return autocomplete.AutocompleteDeps(
        default_year=2024,
        provider_table=rx_table,
        provider_procedure_table=rx_table,
        provider_prescription_table=rx_table,
        provider_prescription_autocomplete_table=rollup_table,
        prescription_autocomplete_fingerprint_sql="'fp'",
        is_table_available=AsyncMock(return_value=False),
        resolve_year=AsyncMock(return_value=(2024, "request")),
        query_terminology=AsyncMock(return_value=[]),
        resolve_provider_type_terms=AsyncMock(return_value={"matches": [], "provider_types": []}),
        provider_type_filter_clause=AsyncMock(return_value=(None, None)),
        internal_procedure_codes_from_terminology=AsyncMock(return_value=[]),
        internal_rx_codes_from_terminology=AsyncMock(return_value=[]),
        query_procedure_autocomplete_catalog=AsyncMock(
            return_value=[
                {"display_name": "Office visit", "code_system": "CPT", "code": "99213", "source": "catalog"},
                {
                    "display_name": "Office visit",
                    "code_system": INTERNAL_CODE_SYSTEM,
                    "code": "42",
                    "source": "catalog",
                },
            ]
        ),
        query_procedure_autocomplete_terminology=AsyncMock(
            return_value=[
                {
                    "canonical_term": "Office visit",
                    "term": "office visit",
                    "target_system": "CPT",
                    "target_code": "99214",
                    "source": "curated",
                },
                {
                    "canonical_term": "Dropped catalog dup",
                    "term": "dup",
                    "target_system": "CPT",
                    "target_code": "99215",
                    "source": "healthporta_code_catalog",
                },
            ]
        ),
        resolve_internal_codes_for_request=AsyncMock(return_value=([42], {})),
        load_procedure_taxonomy_evidence=AsyncMock(return_value=[]),
        resolve_external_rx_codes_for_internal=AsyncMock(return_value={}),
        zip_radius_rows=AsyncMock(return_value=[]),
    )


@pytest.mark.asyncio
async def test_autocomplete_procedures_and_prescriptions_edge_paths() -> None:
    """Verify procedure autocomplete dedupe/cap semantics and prescription unavailable fallback."""

    deps = _fake_autocomplete_deps()
    proc_reply = await autocomplete.execute_autocomplete_procedures(
        _make_fake_request({"q": "office", "max_codes_per_term": "99"}),
        deps=deps,
    )
    proc_body = json.loads(proc_reply.body)
    assert proc_body["query"]["max_codes_per_term"] == 25
    assert proc_body["query"]["year_source"] == "env"
    assert len(proc_body["items"]) == 1
    assert proc_body["items"][0]["internal_codes"] == ["42"]
    assert {item["code"] for item in proc_body["items"][0]["codes"]} == {"99213", "99214", "42"}

    rx_reply = await autocomplete.execute_autocomplete_prescriptions(_make_fake_request({"q": "metformin"}), deps=deps)
    rx_body = json.loads(rx_reply.body)
    assert rx_body["query"]["data_status"] == "unavailable"
    assert rx_body["items"] == []


@pytest.mark.asyncio
async def test_prescriptions_validation_and_unavailable_paths() -> None:
    """Verify prescription search validates required terms and handles missing tables cleanly."""

    rx_table = _synthetic_rx_table("pricing_provider_prescription")
    deps = prescriptions.PrescriptionsDeps(
        provider_prescription_table=rx_table,
        is_table_available=AsyncMock(return_value=False),
        resolve_year=AsyncMock(return_value=(2024, "request")),
        provider_type_filter_clause=AsyncMock(return_value=(None, None)),
        query_terminology=AsyncMock(return_value=[]),
        internal_rx_codes_from_terminology=AsyncMock(return_value=[]),
        resolve_internal_rx_codes_for_request=AsyncMock(return_value=(["RX1"], {})),
        resolve_external_rx_codes_for_internal=AsyncMock(return_value={}),
    )

    with pytest.raises(InvalidUsage, match="Provide at least one of 'q' or 'code'"):
        await prescriptions.execute_providers_by_prescription(_make_fake_request({}), deps=deps)

    unavailable_reply = await prescriptions.execute_providers_by_prescription(
        _make_fake_request({"q": "metformin", "year": "2024"}),
        deps=deps,
    )
    unavailable_body = json.loads(unavailable_reply.body)
    assert unavailable_body["query"]["data_status"] == "unavailable"
    assert unavailable_body["items"] == []

    benchmark_payload = prescriptions.prescription_benchmark_payload(
        {"matched_rows": 3, "provider_count": 2, "total_claims": 25, "total_drug_cost": 500.0},
        {"p20": 100.0, "p40": 200.0, "p60": 300.0, "p80": 400.0},
    )
    assert benchmark_payload["total_prescriptions"] == 25.0
    assert benchmark_payload["estimated_cost_level_thresholds"]["$$$$$"] == {"min_total_allowed_amount": 400.0}


def test_pricing_route_handlers_use_openapi_query_params_without_dead_noop_gets() -> None:
    """Verify the 4 address-source delegating routes use @openapi_query_params instead of dead args.get()."""

    target_handlers = (
        pricing_endpoint.list_provider_procedure_locations,
        pricing_endpoint.list_physician_service_locations,
        pricing_endpoint.get_provider_prescription,
        pricing_endpoint.get_physician_prescription,
    )
    for handler in target_handlers:
        assert "min_address_sources" in getattr(handler, "__openapi_query_params__", ())

    pricing_path = Path(pricing_endpoint.__file__)
    pricing_tree = ast.parse(pricing_path.read_text())
    target_names = {getattr(handler, "__name__", "") for handler in target_handlers}
    for node in pricing_tree.body:
        if isinstance(node, ast.AsyncFunctionDef) and node.name in target_names:
            for statement in node.body:
                if isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call):
                    func_node = statement.value.func
                    assert not (isinstance(func_node, ast.Attribute) and func_node.attr == "get"), (
                        f"Dead no-op args.get() found in {node.name}"
                    )


@pytest.mark.asyncio
async def test_wrapped_procedure_search_and_validation_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify wrapped list_providers_by_procedure keeps 58 raw keys and provider_procedures preserves validation order."""

    pricing_api: Any = pricing_endpoint
    captured_keys: list[str] = []

    async def _capture_search(search_input: Any, *, deps: Any) -> str:
        captured_keys.extend(sorted(search_input.raw_query_by_name.keys()))
        return "ok"

    monkeypatch.setattr(pricing_api, "execute_providers_by_procedure", _capture_search)
    wrapped_request = _make_fake_request({"code": "99213", "code_system": "CPT"})
    with patch.object(
        pricing_api,
        "list_providers_by_procedure",
        wraps=pricing_api.list_providers_by_procedure,
    ):
        outcome = await pricing_api.list_providers_by_procedure(wrapped_request)
    assert outcome == "ok"
    assert len(captured_keys) == 58
    assert "code" in captured_keys

    with pytest.raises(InvalidUsage, match="year"):
        await pricing_api.list_provider_procedures(
            _make_fake_request({"year": "abc", "plan_id_type": "bad"}),
            "1234567890",
        )


@pytest.mark.asyncio
async def test_pricing_endpoint_schema_and_hook_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PTG2_SCHEMA and retained endpoint monkeypatch hooks propagate into pricing services."""

    pricing_api: Any = pricing_endpoint
    monkeypatch.setattr(pricing_api, "PTG2_SCHEMA", "custom_schema")
    filter_param_map: dict[str, Any] = {}
    filter_sql = pricing_api._allowed_amount_provider_filter_sql(
        {"taxonomy_classification": "Internal Medicine"},
        filter_param_map,
    )
    assert "custom_schema.npi_taxonomy" in filter_sql

    spatial_param_map: dict[str, Any] = {}
    _distance_sql, spatial_clauses = pricing_api._allowed_amount_spatial_filter_sql(
        {"zip5": "60601"},
        uses_unified_addresses=True,
        parameter_map=spatial_param_map,
    )
    assert any("custom_schema.geo_zip_lookup" in clause for clause in spatial_clauses)

    geo_scope_spy = AsyncMock(return_value={"geography_scope": "national", "total_services": 10.0})
    monkeypatch.setattr(pricing_api, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(pricing_api, "_resolve_year", AsyncMock(return_value=(2024, "request")))
    monkeypatch.setattr(
        pricing_api,
        "_resolve_internal_codes_for_request",
        AsyncMock(return_value=([1], {"input_code": {}, "resolved_codes": [], "matched_via": []})),
    )
    monkeypatch.setattr(pricing_api, "_procedure_geo_scope_benchmark", geo_scope_spy)
    geo_reply = await pricing_api.get_procedure_geo_benchmarks(_make_fake_request({"year": "2024"}), "CPT", "99213")
    assert json.loads(geo_reply.body)["benchmarks"]["national"] == {
        "geography_scope": "national",
        "total_services": 10.0,
    }
    geo_scope_spy.assert_awaited_once()

    edge_spy = AsyncMock(return_value=[])
    monkeypatch.setattr(pricing_api, "_query_crosswalk_edges", edge_spy)
    code_context = await pricing_api._resolve_code_context(object(), "CPT", "99213", expand_codes=False)
    assert code_context["internal_codes"] == []
    edge_spy.assert_awaited_once()
