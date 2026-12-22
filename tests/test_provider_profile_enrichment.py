# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for nationwide CMS provider profile enrichment."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import DBAPIError

from api import provider_profile as profile_api
from api import provider_profile_enrichment as enrichment_api
from api import provider_profile_snapshot as snapshot_api
from tests import provider_profile_detail_load_postgres_support as detail_support

NPI = 1234567893
FACILITY_NPI = 1679576722


def _sample_pecos_summary() -> dict[str, object]:
    return {
        "latest_reporting_year": 2026,
        "has_any_enrollment": True,
        "has_ffs_enrollment": True,
        "has_hospital_enrollment": False,
        "has_hha_enrollment": False,
        "has_hospice_enrollment": False,
        "has_fqhc_enrollment": False,
        "has_rhc_enrollment": False,
        "has_snf_enrollment": False,
        "has_medicare_claims": True,
        "medicare_claim_year_min": 2023,
        "medicare_claim_year_max": 2024,
        "primary_provider_type_code": "14-11",
        "primary_provider_type_text": "PRACTITIONER - INTERNAL MEDICINE",
        "provider_type_codes": ["14-11", "12-C1"],
        "provider_type_texts": ["PRACTITIONER - INTERNAL MEDICINE", "CHAIN SUPPLIER"],
        "ffs_secondary_provider_type_codes": ["14-06"],
        "ffs_secondary_provider_type_texts": ["PRACTITIONER - CARDIOLOGY"],
        "ffs_reassignment_out_count": 2,
        "ffs_reassignment_in_count": 0,
        "status": "active",
        "updated_at": datetime(2026, 12, 18, 9, 30, 0),
    }


def _sample_partb_summary() -> dict[str, object]:
    return {
        "year": 2024,
        "provider_type": "Internal Medicine",
        "total_services": 1420.0,
        "total_distinct_hcpcs_codes": 28.0,
        "total_beneficiaries": 410.0,
        "total_allowed_amount": 184520.45,
        "bene_avg_risk_score": 1.624,
        "bene_avg_age": 74.2,
    }


def _sample_partb_procedures(count: int = 2) -> list[dict[str, object]]:
    return [
        {
            "year": 2024,
            "procedure_code": 99214 + idx,
            "reported_code": f"992{14 + idx:02d}",
            "service_description": f"Example office visit level {idx + 1}",
            "total_services": float(500 - idx * 10),
            "total_beneficiaries": float(220 - idx * 5),
            "total_allowed_amount": float(55000 - idx * 1000),
        }
        for idx in range(count)
    ]


def _sample_partd_summary(drug_count: int = 2) -> dict[str, object]:
    drugs = [
        {
            "rx_code": f"RX{idx:04d}",
            "rx_name": f"Example Drug {idx}",
            "generic_name": f"examplemed-{idx}",
            "brand_name": f"ExampleBrand-{idx}" if idx == 0 else f"examplemed-{idx}",
            "total_claims": float(320 - idx * 15),
            "total_30day_fills": float(640 - idx * 20),
            "total_day_supply": float(19200 - idx * 500),
            "total_drug_cost": float(14200.5 - idx * 400),
            "total_benes": float(140 - idx * 8),
        }
        for idx in range(drug_count)
    ]
    return {
        "year": 2024,
        "distinct_drugs": 42,
        "total_claims": 1950.0,
        "total_drug_cost": 128450.75,
        "top_drugs": drugs,
    }


def _sample_qpp_row() -> dict[str, object]:
    return {
        "year": 2024,
        "final_score": 92.4,
        "quality_score": 88.5,
        "cost_score": 76.2,
        "attribution_type": "group",
        "org_member_count": 14,
        "source": "cms_qpp_ec_score",
        "updated_at": datetime(2026, 12, 19, 8, 0, 0),
    }


def _sample_care_compare_rows(count: int = 1) -> list[dict[str, object]]:
    return [
        {
            "facility_type": "hospital",
            "medicare_ccn": f"9900{idx + 1:02d}",
            "match_method": "pecos_ccn_exact",
            "match_confidence": 0.99,
            "is_primary": idx == 0,
            "facility_name": f"EXAMPLE COMMUNITY HOSPITAL {idx + 1}",
            "facility_subtype": "Acute Care Hospitals",
            "ownership_type": "Voluntary non-profit - Private",
            "emergency_services": True,
            "birthing_friendly": True,
            "certified_beds": 240,
            "overall_star_rating": 4.0,
            "patient_experience_star_rating": 4.0,
            "health_inspection_star_rating": None,
            "staffing_star_rating": None,
            "quality_measure_star_rating": None,
            "measures_total": 14,
            "measures_better": 3,
            "measures_same": 10,
            "measures_worse": 1,
            "source_dataset_id": "xubh-q36u",
            "source_modified": "2026-10-01",
            "updated_at": datetime(2026, 12, 17, 12, 0, 0),
        }
        for idx in range(count)
    ]


class _FakeQueryResult:
    def __init__(self, row_by_col: dict[str, object] | None):
        self._row_by_col = row_by_col

    def mappings(self) -> _FakeQueryResult:
        return self

    def first(self) -> dict[str, object] | None:
        return self._row_by_col


class _FakeSession:
    def __init__(self, *responses: object):
        self._responses = list(responses)
        self.statements: list[tuple[str, dict[str, object] | None]] = []

    async def execute(self, statement: object, params: dict[str, object] | None = None) -> _FakeQueryResult:
        self.statements.append((str(statement), params))
        response_item = self._responses.pop(0)
        if isinstance(response_item, BaseException):
            raise response_item
        assert response_item is None or isinstance(response_item, dict)
        return _FakeQueryResult(response_item)


def _use_session(monkeypatch: pytest.MonkeyPatch, session: _FakeSession) -> None:
    @asynccontextmanager
    async def transaction():
        yield session

    monkeypatch.setattr(enrichment_api, "db", SimpleNamespace(transaction=transaction))


def _pg_error(sqlstate: str) -> DBAPIError:
    orig = type("PgError", (Exception,), {"sqlstate": sqlstate})()
    return DBAPIError("SELECT 1", {}, orig)


def test_pecos_enrollment_projection_and_chain_exclusion():
    projection = enrichment_api.pecos_enrollment_projection(NPI, _sample_pecos_summary())
    assert projection is not None
    assert projection["source"]["source_key"] == enrichment_api.PECOS_SOURCE_KEY
    assert projection["generation_id"] == "cms-pecos-enrollment:2026"
    (enrollment_fact,) = projection["categories"]["network_participation"]["items"]
    assert enrollment_fact["type"] == "pecos_medicare_enrollment"
    assert enrollment_fact["value"]["enrolled"] is True
    assert enrollment_fact["value"]["enrollment_types"] == ["ffs"]
    assert enrollment_fact["value"]["reassignment_out_count"] == 2
    assert "ffs_practice_cities" not in enrollment_fact["value"]
    specialty_items = projection["categories"]["specialties"]["items"]
    assert len(specialty_items) == 2
    assert [entry["value"]["code"] for entry in specialty_items] == ["14-11", "14-06"]
    assert all(entry["type"] == "medicare_specialty" for entry in specialty_items)

    assert enrichment_api.pecos_enrollment_projection(NPI, {"has_any_enrollment": False}) is None


def test_partb_projection_caps_procedures_and_formats_summary():
    projection = enrichment_api.medicare_partb_projection(
        NPI,
        _sample_partb_summary(),
        _sample_partb_procedures(count=20),
    )
    assert projection is not None
    assert projection["generation_id"] == "cms-medicare-partb:2024"
    (summary_fact,) = projection["categories"]["program_reports"]["items"]
    assert summary_fact["type"] == "medicare_part_b_summary"
    assert "1,420 services" in summary_fact["display"]
    assert summary_fact["value"]["total_allowed_amount"] == 184520.45
    service_items = projection["categories"]["services"]["items"]
    assert len(service_items) == enrichment_api.PARTB_PROCEDURE_LIMIT
    assert service_items[0]["type"] == "medicare_part_b_procedure"
    assert service_items[0]["value"]["hcpcs_code"] == "99214"

    # Cross-year Part B summary + procedures encodes all contributing years in generation_id.
    split_year_procs = [{**_sample_partb_procedures(count=1)[0], "year": 2023}]
    split_projection = enrichment_api.medicare_partb_projection(NPI, _sample_partb_summary(), split_year_procs)
    assert split_projection is not None
    assert split_projection["generation_id"] == "cms-medicare-partb:2023-2024"
    assert split_projection["source"]["year"] == 2024

    assert enrichment_api.medicare_partb_projection(NPI, None, []) is None


def test_partd_projection_maps_only_to_program_reports():
    projection = enrichment_api.medicare_partd_projection(NPI, _sample_partd_summary(drug_count=14))
    assert projection is not None
    assert set(projection["categories"]) == {"program_reports"}
    assert "pharmacy_relationships" not in projection["categories"]
    (prescriber_fact,) = projection["categories"]["program_reports"]["items"]
    assert prescriber_fact["type"] == "medicare_part_d_prescriber"
    assert prescriber_fact["value"]["rx_code_system"] == "HP_RX_CODE"
    assert prescriber_fact["value"]["distinct_drugs"] == 42
    assert len(prescriber_fact["value"]["top_medications"]) == enrichment_api.PARTD_DRUG_LIMIT
    assert prescriber_fact["value"]["top_medications"][0]["label"] == "examplemed-0 (ExampleBrand-0)"
    assert prescriber_fact["value"]["top_medications"][1]["label"] == "examplemed-1"

    assert enrichment_api.medicare_partd_projection(NPI, {"year": 2024, "distinct_drugs": 0}) is None


def test_qpp_and_care_compare_projections():
    qpp_projection = enrichment_api.cms_qpp_projection(NPI, _sample_qpp_row())
    assert qpp_projection is not None
    assert qpp_projection["generation_id"] == "cms_qpp_ec_score:2024"
    (qpp_fact,) = qpp_projection["categories"]["program_reports"]["items"]
    assert qpp_fact["type"] == "cms_qpp_performance"
    assert "92.4/100" in qpp_fact["display"]
    assert qpp_fact["value"]["attribution_type"] == "group"
    assert enrichment_api.cms_qpp_projection(NPI, {"year": 2024, "final_score": None}) is None

    cc_projection = enrichment_api.cms_care_compare_projection(FACILITY_NPI, _sample_care_compare_rows(count=12))
    assert cc_projection is not None
    cc_items = cc_projection["categories"]["program_reports"]["items"]
    assert len(cc_items) == enrichment_api.CARE_COMPARE_LIMIT
    assert cc_items[0]["type"] == "cms_care_compare_rating"
    assert "4.0/5 overall stars" in cc_items[0]["display"]
    assert cc_items[0]["value"]["measures_better"] == 3
    assert "address_line1" not in cc_items[0]["value"]
    assert "not represent personal clinical outcomes" in cc_projection["important_context"]
    low_confidence_by_field = {**_sample_care_compare_rows(count=1)[0], "match_confidence": 0.72}
    assert enrichment_api.cms_care_compare_projection(FACILITY_NPI, [low_confidence_by_field]) is None
    assert enrichment_api.cms_care_compare_projection(FACILITY_NPI, []) is None


def test_build_enrichment_query_uses_availability_and_hp_rx_code():
    available_by_table = dict.fromkeys(enrichment_api.ENRICHMENT_TABLES, True)
    built = enrichment_api.build_enrichment_query("mrf", available_by_table, NPI)
    assert built is not None
    sql_text, params_by_name = built
    assert "rx_code_system = :rx_code_system" in sql_text
    assert params_by_name["rx_code_system"] == "HP_RX_CODE"
    assert params_by_name["partb_limit"] == 15
    assert params_by_name["partd_limit"] == 10
    assert params_by_name["care_compare_limit"] == 10
    assert params_by_name["care_compare_min_confidence"] == enrichment_api.CARE_COMPARE_MIN_CONFIDENCE
    assert "l.match_confidence >= :care_compare_min_confidence" in sql_text
    assert "ORDER BY p.year DESC, p.total_services DESC NULLS LAST, p.provider_key ASC LIMIT 1" in sql_text
    assert "cms_care_compare_measure" not in sql_text
    assert "pricing_provider_quality_score" not in sql_text

    partial_by_table = {
        **dict.fromkeys(enrichment_api.ENRICHMENT_TABLES, False),
        "pricing_qpp_provider": True,
        "cms_care_compare_npi_link": True,
    }
    partial_built = enrichment_api.build_enrichment_query("mrf", partial_by_table, NPI)
    assert partial_built is not None
    partial_sql, _ = partial_built
    assert "pricing_qpp_provider" in partial_sql
    assert "cms_care_compare_npi_link" not in partial_sql
    assert "pricing_provider_prescription" not in partial_sql

    empty_by_table = dict.fromkeys(enrichment_api.ENRICHMENT_TABLES, False)
    assert enrichment_api.build_enrichment_query("mrf", empty_by_table, NPI) is None


def _merged_enrichment_and_fhir() -> tuple[dict[str, object], dict[str, object]]:
    enrichment_by_section = {
        "pecos_summary": _sample_pecos_summary(),
        "partb_summary": _sample_partb_summary(),
        "partb_procedures": _sample_partb_procedures(count=2),
        "partd_prescribing": _sample_partd_summary(drug_count=2),
        "qpp_score": _sample_qpp_row(),
        "care_compare_ratings": _sample_care_compare_rows(count=1),
    }
    enrichment_projections = enrichment_api.build_enrichment_projections(NPI, enrichment_by_section)
    assert len(enrichment_projections) == 5
    merged = enrichment_api.merge_nationwide_enrichment_projections(NPI, None, enrichment_projections)
    assert merged is not None
    fhir_profile_by_field = {
        "generation_id": "fhir-gen-1",
        "sources": [{"source_id": "example-fhir", "org_name": "Example Payer"}],
        "facts": {
            "service": {
                "total": 1,
                "truncated": False,
                "items": [{"value": {"name": "Cardiology Consultation"}, "source_ids": ["example-fhir"]}],
            },
            "medicare_enrollment": {
                "total": 1,
                "truncated": False,
                "items": [{"value": {"enrolled": True}, "source_ids": ["example-fhir"]}],
            },
        },
    }
    return merged, fhir_profile_by_field


def test_composition_merges_fhir_without_state_misattribution():
    merged, fhir_profile_by_field = _merged_enrichment_and_fhir()
    profile = profile_api.compose_provider_profile(
        NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
    )
    assert profile is not None
    assert profile["categories"]["program_reports"]["total"] == 4
    assert profile["categories"]["services"]["total"] == 3
    assert profile["categories"]["network_participation"]["total"] == 1
    enrollment_item = profile["categories"]["network_participation"]["items"][0]
    assert enrollment_item["type"] == "pecos_medicare_enrollment"
    assert enrollment_item["assertion_count"] == 2
    assert enrollment_item["source_kinds"] == ["cms_pecos_enrollment", "provider_directory_fhir"]
    assert enrollment_item["corroborated_fields"] == ["enrolled"]
    assert profile["categories"]["specialties"]["total"] == 2
    assert profile["categories"]["pharmacy_relationships"]["availability"] == "unavailable"

    for category in ("services", "network_participation", "specialties", "program_reports"):
        for fact_item in profile["categories"][category]["items"]:
            assert "state_regulator" not in fact_item.get("source_kinds", [])


def test_composition_evidence_source_filter_and_pagination_invariance():
    merged, fhir_profile_by_field = _merged_enrichment_and_fhir()
    profile = profile_api.compose_provider_profile(NPI, state_projection=merged, fhir_profile=fhir_profile_by_field)
    subset_profile = profile_api.compose_provider_profile(
        NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["program_reports"],
    )
    paged_profile = profile_api.compose_provider_profile(
        NPI,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["services"],
        page_category="services",
        page_limit=1,
        page_offset=0,
    )
    assert profile is not None and subset_profile is not None and paged_profile is not None
    assert subset_profile["generation_id"] == profile["generation_id"]
    assert paged_profile["generation_id"] == profile["generation_id"]

    full_evidence = profile_api.compose_provider_profile_evidence(
        state_projection=merged,
        fhir_evidence=None,
        provider_profile=profile,
    )
    assert full_evidence is not None
    assert set(full_evidence["sources"]) == {
        enrichment_api.PECOS_SOURCE_KEY,
        enrichment_api.PARTB_SOURCE_KEY,
        enrichment_api.PARTD_SOURCE_KEY,
        enrichment_api.QPP_SOURCE_KEY,
        enrichment_api.CARE_COMPARE_SOURCE_KEY,
    }
    subset_evidence = profile_api.compose_provider_profile_evidence(
        state_projection=merged,
        fhir_evidence=None,
        provider_profile=subset_profile,
    )
    assert subset_evidence is not None
    assert subset_evidence["sources"][enrichment_api.PECOS_SOURCE_KEY]["records"] == []
    assert len(subset_evidence["sources"][enrichment_api.PARTB_SOURCE_KEY]["records"]) == 1

    filtered = profile_api.compose_source_filtered_profile(
        NPI,
        2,
        state_projection=merged,
        fhir_profile=fhir_profile_by_field,
    )
    assert filtered is not None
    assert filtered["categories"]["program_reports"]["total"] == 4
    assert filtered["categories"]["services"]["total"] == 3
    assert filtered["categories"]["network_participation"]["total"] == 1
    assert filtered["categories"]["specialties"]["total"] == 2


@pytest.mark.asyncio
async def test_fetch_uses_snapshot_context_single_query(monkeypatch):
    absent_by_table = {f"mrf.{name}": False for name in enrichment_api.ENRICHMENT_TABLES}
    monkeypatch.setattr(enrichment_api, "snapshot_relation_available", absent_by_table.get)
    empty_session = _FakeSession()
    _use_session(monkeypatch, empty_session)
    assert await enrichment_api.fetch_nationwide_enrichment_projections(NPI) == []
    assert empty_session.statements == []

    subset_by_table = {
        **absent_by_table,
        "mrf.pricing_qpp_provider": True,
        "mrf.pricing_provider_prescription": True,
    }
    monkeypatch.setattr(enrichment_api, "snapshot_relation_available", subset_by_table.get)
    session = _FakeSession(
        {
            "qpp_score": json.dumps({**_sample_qpp_row(), "updated_at": "2026-12-19T08:00:00"}),
            "partd_prescribing": json.dumps(_sample_partd_summary(drug_count=1)),
        }
    )
    _use_session(monkeypatch, session)
    projections = await enrichment_api.fetch_nationwide_enrichment_projections(NPI)
    assert len(session.statements) == 1
    assert "to_regclass" not in session.statements[0][0]
    assert [proj["source"]["source_key"] for proj in projections] == [
        enrichment_api.PARTD_SOURCE_KEY,
        enrichment_api.QPP_SOURCE_KEY,
    ]


@pytest.mark.asyncio
async def test_fetch_discovers_outside_snapshot_and_handles_sqlstates(monkeypatch):
    monkeypatch.setattr(enrichment_api, "snapshot_relation_available", lambda _table_ref: None)
    discovery_by_table = {
        **dict.fromkeys(enrichment_api.ENRICHMENT_TABLES, False),
        "pricing_qpp_provider": True,
    }
    discovery_session = _FakeSession(
        discovery_by_table,
        {"qpp_score": json.dumps({**_sample_qpp_row(), "updated_at": "2026-12-19T08:00:00"})},
    )
    _use_session(monkeypatch, discovery_session)
    discovered = await enrichment_api.fetch_nationwide_enrichment_projections(NPI)
    assert len(discovery_session.statements) == 2
    assert "to_regclass" in discovery_session.statements[0][0]
    assert "has_table_privilege" in discovery_session.statements[0][0]
    assert [proj["source"]["source_key"] for proj in discovered] == [enrichment_api.QPP_SOURCE_KEY]

    for sqlstate in ("42P01", "3F000", "42501"):
        _use_session(monkeypatch, _FakeSession(_pg_error(sqlstate)))
        assert await enrichment_api.fetch_nationwide_enrichment_projections(NPI) == []

    _use_session(monkeypatch, _FakeSession(_pg_error("40001")))
    with pytest.raises(DBAPIError):
        await enrichment_api.fetch_nationwide_enrichment_projections(NPI)


@pytest.mark.asyncio
async def test_fetch_provider_profile_projection_wires_nationwide_enrichment(monkeypatch):
    monkeypatch.setattr(profile_api, "fetch_state_profile_projection", AsyncMock(return_value=None))
    monkeypatch.setattr(profile_api, "fetch_cms_education_projection", AsyncMock(return_value=None))
    monkeypatch.setattr(profile_api, "fetch_additional_state_profile_projections", AsyncMock(return_value=[]))
    monkeypatch.setattr(profile_api, "fetch_cms_npd_projection", AsyncMock(return_value=None))
    monkeypatch.setattr(profile_api, "fetch_cms_facility_affiliation_projection", AsyncMock(return_value=None))
    projections = enrichment_api.build_enrichment_projections(
        NPI,
        {"pecos_summary": _sample_pecos_summary(), "partd_prescribing": _sample_partd_summary(drug_count=1)},
    )
    monkeypatch.setattr(profile_api, "fetch_nationwide_enrichment_projections", AsyncMock(return_value=projections))

    merged = await profile_api.fetch_provider_profile_projection(NPI)
    assert merged is not None
    profile = profile_api.compose_provider_profile(NPI, state_projection=merged, fhir_profile=None)
    assert profile is not None
    assert profile["categories"]["network_participation"]["total"] == 1
    assert profile["categories"]["program_reports"]["total"] == 1
    assert profile["categories"]["specialties"]["total"] == 2


def test_snapshot_relation_inventory_and_detail_count_match():
    for table_name in enrichment_api.ENRICHMENT_TABLES:
        assert table_name in snapshot_api._PROFILE_TABLES
        assert table_name in snapshot_api._OPTIONAL_DENIED_TABLES
    assert len(detail_support.RELATIONS) == detail_support.DETAIL_RELATION_COUNT


def test_merge_preserves_caller_projection_and_returns_early_when_empty():
    base_projection_by_field = {
        "generation_id": "fl-gen-1",
        "profile": {
            "categories": {"identity": {"availability": "available", "items": []}},
            "sources": [{"source_key": "florida-mqa", "source_kind": "state_regulator"}],
            "important_context": [],
        },
    }
    unchanged = enrichment_api.merge_nationwide_enrichment_projections(NPI, base_projection_by_field, [])
    assert unchanged == base_projection_by_field
    assert enrichment_api.merge_nationwide_enrichment_projections(NPI, None, []) is None

    enrichment_projections = enrichment_api.build_enrichment_projections(
        NPI,
        {"pecos_summary": _sample_pecos_summary(), "qpp_score": _sample_qpp_row()},
    )
    merged = enrichment_api.merge_nationwide_enrichment_projections(
        NPI, base_projection_by_field, enrichment_projections
    )
    assert merged is not None
    assert len(base_projection_by_field["profile"]["sources"]) == 1
    assert set(merged["source_generations"]) == {
        "state_regulator",
        enrichment_api.PECOS_SOURCE_KEY,
        enrichment_api.QPP_SOURCE_KEY,
    }
