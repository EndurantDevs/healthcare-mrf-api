# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Compose already-imported nationwide CMS datasets into provider-profile/v1."""

from __future__ import annotations

import copy
import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from api.provider_profile_composer_parts import _empty_profile, _source_generation_ids
from api.provider_profile_snapshot import snapshot_relation_available
from db.models import db
from process.entity_address_cutover_contract import postgres_sqlstate
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION

PECOS_SOURCE_KEY = "cms-pecos-enrollment"
PECOS_SOURCE_KIND = "cms_pecos_enrollment"
PARTB_SOURCE_KEY = "cms-medicare-partb"
PARTB_SOURCE_KIND = "cms_medicare_partb"
PARTD_SOURCE_KEY = "cms-medicare-partd"
PARTD_SOURCE_KIND = "cms_medicare_partd"
QPP_SOURCE_KEY = "cms-qpp"
QPP_SOURCE_KIND = "cms_qpp"
CARE_COMPARE_SOURCE_KEY = "cms-care-compare"
CARE_COMPARE_SOURCE_KIND = "cms_care_compare"

PARTB_PROCEDURE_LIMIT = 15
PARTD_DRUG_LIMIT = 10
CARE_COMPARE_LIMIT = 10
CARE_COMPARE_MIN_CONFIDENCE = 0.78
PARTD_RX_CODE_SYSTEM = "HP_RX_CODE"
_CHAIN_PROVIDER_TYPE_CODE = "12-C1"
_MISSING_RELATION_STATES = frozenset({"42P01", "3F000", "42501"})

ENRICHMENT_TABLES = (
    "cms_care_compare_facility",
    "cms_care_compare_npi_link",
    "pricing_provider",
    "pricing_provider_prescription",
    "pricing_provider_procedure",
    "pricing_qpp_provider",
    "provider_enrichment_summary",
)

ENRICHMENT_CONTEXT_BY_SOURCE: dict[str, str] = {
    PECOS_SOURCE_KEY: (
        "CMS PECOS Medicare enrollment records reflect public fee-for-service enrollment filings; "
        "they do not establish commercial payer participation, current employment, or board certification."
    ),
    PARTB_SOURCE_KEY: (
        "CMS Medicare Part B utilization and top billed HCPCS services reflect fee-for-service Medicare claims "
        "for the reported calendar year and exclude commercial, Medicaid, and Medicare Advantage encounters."
    ),
    PARTD_SOURCE_KEY: (
        "CMS Medicare Part D prescribing reports reflect Part D claims for medications meeting CMS reporting "
        "thresholds in the listed year and do not represent prescribing authorizations or complete prescribing history."
    ),
    QPP_SOURCE_KEY: (
        "CMS Quality Payment Program (QPP/MIPS) scores reflect official Medicare performance reporting for the "
        "listed year and attribution level (individual, group, or APM), not a comprehensive measure of quality."
    ),
    CARE_COMPARE_SOURCE_KEY: (
        "CMS Care Compare star ratings and measure comparison counts describe the linked Medicare-certified "
        "facility as reported by CMS and do not represent personal clinical outcomes for an individual clinician."
    ),
}

_FACILITY_TYPE_LABELS: dict[str, str] = {
    "asc": "Ambulatory Surgical Center",
    "dialysis": "Dialysis Facility",
    "home_health": "Home Health Agency",
    "hospital": "Hospital",
    "nursing_home": "Nursing Home",
}

_ENROLLMENT_FLAG_LABELS: tuple[tuple[str, str], ...] = (
    ("has_ffs_enrollment", "ffs"),
    ("has_hospital_enrollment", "hospital"),
    ("has_hha_enrollment", "home_health"),
    ("has_hospice_enrollment", "hospice"),
    ("has_fqhc_enrollment", "fqhc"),
    ("has_rhc_enrollment", "rhc"),
    ("has_snf_enrollment", "snf"),
)


def _runtime_schema() -> str:
    from db.models import CMSDoctorEducation

    schema = CMSDoctorEducation.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    return schema


def _finite_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _optional_int(raw_value: Any) -> int | None:
    parsed = _finite_float(raw_value)
    return int(round(parsed)) if parsed is not None else None


def _clean_text(raw_value: Any) -> str:
    if raw_value is None or isinstance(raw_value, (bool, Mapping, list, tuple, set)):
        return ""
    return str(raw_value).strip()


def _iso_timestamp(raw_value: Any) -> str | None:
    if isinstance(raw_value, datetime):
        return raw_value.isoformat()
    cleaned = _clean_text(raw_value)
    return cleaned or None


def _decode_json_mapping(raw_value: Any) -> Mapping[str, Any] | None:
    if isinstance(raw_value, str):
        try:
            decoded = json.loads(raw_value)
        except json.JSONDecodeError:
            return None
        return decoded if isinstance(decoded, Mapping) else None
    return raw_value if isinstance(raw_value, Mapping) else None


def _decode_json_rows(raw_value: Any) -> list[Mapping[str, Any]]:
    decoded_value = raw_value
    if isinstance(raw_value, str):
        try:
            decoded_value = json.loads(raw_value)
        except json.JSONDecodeError:
            return []
    if not isinstance(decoded_value, list):
        return []
    return [entry for entry in decoded_value if isinstance(entry, Mapping)]


def _compact_mapping(raw_by_field: Mapping[str, Any]) -> dict[str, Any]:
    return {
        field_name: field_value
        for field_name, field_value in raw_by_field.items()
        if field_value not in (None, "", [], {})
    }


def _reported_fact(
    fact_type: str,
    display: str,
    value_by_field: Mapping[str, Any],
    record_id: str,
    source_kind: str,
) -> dict[str, Any]:
    assertion_by_field = {
        "source_kind": source_kind,
        "assertion_type": "cms_reported",
        "verification_status": "not_independently_verified",
    }
    return {
        "type": fact_type,
        "display": display,
        "value": dict(value_by_field),
        "source_record_id": record_id,
        "source_record_ids": [record_id],
        "source_kinds": [source_kind],
        "assertion_type": assertion_by_field["assertion_type"],
        "verification_status": assertion_by_field["verification_status"],
        "assertions": [assertion_by_field],
        "assertion_count": 1,
        "quality_flags": [],
        "sensitive": False,
        "public_default": True,
    }


def _snapshot_table_availability(schema: str) -> dict[str, bool] | None:
    availability_by_table: dict[str, bool] = {}
    for table_name in ENRICHMENT_TABLES:
        status = snapshot_relation_available(f"{schema}.{table_name}")
        if status is None:
            return None
        availability_by_table[table_name] = bool(status)
    return availability_by_table


async def _discover_table_availability(session: Any, schema: str) -> dict[str, bool]:
    clauses = [
        f"(to_regclass('{schema}.{table_name}') IS NOT NULL "
        f"AND COALESCE(has_table_privilege(to_regclass('{schema}.{table_name}'), 'SELECT'), false)) AS {table_name}"
        for table_name in ENRICHMENT_TABLES
    ]
    query_result = await session.execute(text("SELECT " + ", ".join(clauses)))
    mapping = query_result.mappings().first()
    if mapping is None:
        return dict.fromkeys(ENRICHMENT_TABLES, False)
    return {table_name: bool(mapping.get(table_name)) for table_name in ENRICHMENT_TABLES}


def _pecos_subquery(schema: str) -> str:
    return (
        "(SELECT jsonb_build_object("
        "'latest_reporting_year', e.latest_reporting_year,"
        "'has_any_enrollment', e.has_any_enrollment,"
        "'has_ffs_enrollment', e.has_ffs_enrollment,"
        "'has_hospital_enrollment', e.has_hospital_enrollment,"
        "'has_hha_enrollment', e.has_hha_enrollment,"
        "'has_hospice_enrollment', e.has_hospice_enrollment,"
        "'has_fqhc_enrollment', e.has_fqhc_enrollment,"
        "'has_rhc_enrollment', e.has_rhc_enrollment,"
        "'has_snf_enrollment', e.has_snf_enrollment,"
        "'has_medicare_claims', e.has_medicare_claims,"
        "'medicare_claim_year_min', e.medicare_claim_year_min,"
        "'medicare_claim_year_max', e.medicare_claim_year_max,"
        "'primary_provider_type_code', e.primary_provider_type_code,"
        "'primary_provider_type_text', e.primary_provider_type_text,"
        "'provider_type_codes', e.provider_type_codes,"
        "'provider_type_texts', e.provider_type_texts,"
        "'ffs_secondary_provider_type_codes', e.ffs_secondary_provider_type_codes,"
        "'ffs_secondary_provider_type_texts', e.ffs_secondary_provider_type_texts,"
        "'ffs_reassignment_out_count', e.ffs_reassignment_out_count,"
        "'ffs_reassignment_in_count', e.ffs_reassignment_in_count,"
        "'status', e.status,"
        "'updated_at', e.updated_at"
        f") FROM {schema}.provider_enrichment_summary e WHERE e.npi = :npi) AS pecos_summary"
    )


def _partb_summary_subquery(schema: str) -> str:
    return (
        "(SELECT jsonb_build_object("
        "'year', p.year,"
        "'provider_type', p.provider_type,"
        "'total_services', p.total_services,"
        "'total_distinct_hcpcs_codes', p.total_distinct_hcpcs_codes,"
        "'total_beneficiaries', p.total_beneficiaries,"
        "'total_allowed_amount', p.total_allowed_amount,"
        "'bene_avg_risk_score', p.bene_avg_risk_score,"
        "'bene_avg_age', p.bene_avg_age"
        f") FROM {schema}.pricing_provider p WHERE p.npi = :npi "
        "ORDER BY p.year DESC, p.total_services DESC NULLS LAST, p.provider_key ASC LIMIT 1) AS partb_summary"
    )


def _partb_procedures_subquery(schema: str) -> str:
    return (
        "(SELECT jsonb_agg("
        "sub ORDER BY sub.total_services DESC NULLS LAST, sub.total_allowed_amount DESC NULLS LAST, sub.procedure_code ASC"
        ") FROM ("
        "SELECT pr.year, pr.procedure_code, pr.reported_code, pr.service_description,"
        " pr.total_services, pr.total_beneficiaries, pr.total_allowed_amount "
        f"FROM {schema}.pricing_provider_procedure pr "
        "WHERE pr.npi = :npi "
        f"AND pr.year = (SELECT max(y.year) FROM {schema}.pricing_provider_procedure y WHERE y.npi = :npi) "
        "ORDER BY pr.total_services DESC NULLS LAST, pr.total_allowed_amount DESC NULLS LAST, pr.procedure_code ASC "
        "LIMIT :partb_limit) sub) AS partb_procedures"
    )


def _partd_cte_and_subquery(schema: str) -> tuple[str, str]:
    cte_sql = (
        "WITH partd_latest AS ("
        f"SELECT max(year) AS max_year FROM {schema}.pricing_provider_prescription "
        "WHERE npi = :npi AND rx_code_system = :rx_code_system"
        "), partd_rows AS MATERIALIZED ("
        "SELECT r.year, r.rx_code, r.rx_name, r.generic_name, r.brand_name,"
        " r.total_claims, r.total_30day_fills, r.total_day_supply, r.total_drug_cost, r.total_benes "
        f"FROM {schema}.pricing_provider_prescription r "
        "JOIN partd_latest l ON r.year = l.max_year "
        "WHERE r.npi = :npi AND r.rx_code_system = :rx_code_system"
        ")"
    )
    select_sql = (
        "(SELECT jsonb_build_object("
        "'year', max(r.year),"
        "'distinct_drugs', count(*),"
        "'total_claims', sum(r.total_claims),"
        "'total_drug_cost', sum(r.total_drug_cost),"
        "'top_drugs', ("
        "SELECT jsonb_agg(top_rx ORDER BY top_rx.total_claims DESC NULLS LAST, top_rx.total_drug_cost DESC NULLS LAST, top_rx.rx_code ASC) "
        "FROM ("
        "SELECT rx_code, rx_name, generic_name, brand_name,"
        " total_claims, total_30day_fills, total_day_supply, total_drug_cost, total_benes "
        "FROM partd_rows "
        "ORDER BY total_claims DESC NULLS LAST, total_drug_cost DESC NULLS LAST, rx_code ASC "
        "LIMIT :partd_limit"
        ") top_rx)"
        ") FROM partd_rows r HAVING count(*) > 0) AS partd_prescribing"
    )
    return cte_sql, select_sql


def _qpp_subquery(schema: str) -> str:
    return (
        "(SELECT jsonb_build_object("
        "'year', q.year,"
        "'final_score', q.final_score,"
        "'quality_score', q.quality_score,"
        "'cost_score', q.cost_score,"
        "'attribution_type', q.attribution_type,"
        "'org_member_count', q.org_member_count,"
        "'source', q.source,"
        "'updated_at', q.updated_at"
        f") FROM {schema}.pricing_qpp_provider q WHERE q.npi = :npi "
        "ORDER BY q.year DESC LIMIT 1) AS qpp_score"
    )


def _care_compare_subquery(schema: str) -> str:
    return (
        "(SELECT jsonb_agg("
        "cc ORDER BY cc.is_primary DESC, cc.match_confidence DESC, cc.facility_type ASC, cc.medicare_ccn ASC"
        ") FROM ("
        "SELECT l.facility_type, l.medicare_ccn, l.match_method, l.match_confidence, l.is_primary,"
        " f.facility_name, f.facility_subtype, f.ownership_type, f.emergency_services,"
        " f.birthing_friendly, f.certified_beds, f.overall_star_rating,"
        " f.patient_experience_star_rating, f.health_inspection_star_rating,"
        " f.staffing_star_rating, f.quality_measure_star_rating,"
        " f.measures_total, f.measures_better, f.measures_same, f.measures_worse,"
        " f.source_dataset_id, f.source_modified, f.updated_at "
        f"FROM {schema}.cms_care_compare_npi_link l "
        f"JOIN {schema}.cms_care_compare_facility f "
        "ON f.facility_type = l.facility_type AND f.medicare_ccn = l.medicare_ccn "
        "WHERE l.npi = :npi AND l.match_confidence >= :care_compare_min_confidence "
        "ORDER BY l.is_primary DESC, l.match_confidence DESC, f.facility_type ASC, f.medicare_ccn ASC "
        "LIMIT :care_compare_limit) cc) AS care_compare_ratings"
    )


def build_enrichment_query(
    schema: str,
    availability_by_table: Mapping[str, bool],
    npi: int,
) -> tuple[str, dict[str, Any]] | None:
    """Build one consolidated single-roundtrip SQL query for available enrichment tables."""
    select_clauses: list[str] = []
    params_by_name: dict[str, Any] = {"npi": npi}
    cte_prefix = ""
    if availability_by_table.get("provider_enrichment_summary"):
        select_clauses.append(_pecos_subquery(schema))
    if availability_by_table.get("pricing_provider"):
        select_clauses.append(_partb_summary_subquery(schema))
    if availability_by_table.get("pricing_provider_procedure"):
        select_clauses.append(_partb_procedures_subquery(schema))
        params_by_name["partb_limit"] = PARTB_PROCEDURE_LIMIT
    if availability_by_table.get("pricing_provider_prescription"):
        cte_prefix, partd_select = _partd_cte_and_subquery(schema)
        select_clauses.append(partd_select)
        params_by_name["rx_code_system"] = PARTD_RX_CODE_SYSTEM
        params_by_name["partd_limit"] = PARTD_DRUG_LIMIT
    if availability_by_table.get("pricing_qpp_provider"):
        select_clauses.append(_qpp_subquery(schema))
    if availability_by_table.get("cms_care_compare_npi_link") and availability_by_table.get(
        "cms_care_compare_facility"
    ):
        select_clauses.append(_care_compare_subquery(schema))
        params_by_name["care_compare_limit"] = CARE_COMPARE_LIMIT
        params_by_name["care_compare_min_confidence"] = CARE_COMPARE_MIN_CONFIDENCE
    if not select_clauses:
        return None
    prefix = f"{cte_prefix} " if cte_prefix else ""
    return f"{prefix}SELECT " + ", ".join(select_clauses), params_by_name


def _pecos_specialty_entries(summary_by_field: Mapping[str, Any]) -> list[tuple[str, str, str]]:
    seen_keys: set[tuple[str, str]] = set()
    specialties: list[tuple[str, str, str]] = []

    def _add(raw_code: Any, raw_text: Any, role: str) -> None:
        code = _clean_text(raw_code).upper()
        label = _clean_text(raw_text)
        if not label or code == _CHAIN_PROVIDER_TYPE_CODE:
            return
        dedupe_key = (code, label.casefold())
        if dedupe_key in seen_keys:
            return
        seen_keys.add(dedupe_key)
        specialties.append((code, label, role))

    _add(
        summary_by_field.get("primary_provider_type_code"),
        summary_by_field.get("primary_provider_type_text"),
        "primary",
    )
    primary_codes = list(summary_by_field.get("provider_type_codes") or [])
    primary_texts = list(summary_by_field.get("provider_type_texts") or [])
    for idx, label in enumerate(primary_texts):
        code = primary_codes[idx] if idx < len(primary_codes) else ""
        _add(code, label, "primary")
    secondary_codes = list(summary_by_field.get("ffs_secondary_provider_type_codes") or [])
    secondary_texts = list(summary_by_field.get("ffs_secondary_provider_type_texts") or [])
    for idx, label in enumerate(secondary_texts):
        code = secondary_codes[idx] if idx < len(secondary_codes) else ""
        _add(code, label, "secondary")
    return specialties


def _pecos_enrollment_display(
    reporting_year: int | None,
    primary_type_text: str,
    enrollment_types: Sequence[str],
) -> str:
    year_suffix = f" ({reporting_year})" if reporting_year is not None else ""
    type_label = ", ".join(
        entry.upper() if entry in {"ffs", "fqhc", "rhc", "snf"} else entry.replace("_", " ").title()
        for entry in enrollment_types
    )
    if primary_type_text and type_label:
        return f"Medicare PECOS enrollment{year_suffix}: {primary_type_text} ({type_label})"
    if primary_type_text:
        return f"Medicare PECOS enrollment{year_suffix}: {primary_type_text}"
    if type_label:
        return f"Medicare PECOS enrollment{year_suffix}: {type_label}"
    return f"Medicare PECOS enrollment{year_suffix}"


def _enrichment_envelope(
    npi: int,
    *,
    source_key: str,
    source_kind: str,
    source_name: str,
    generation_id: str,
    categories_by_name: Mapping[str, Mapping[str, Any]],
    evidence_records: Sequence[Mapping[str, Any]],
    source_extra_by_field: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble one normalized nationwide CMS enrichment projection envelope."""
    source_by_field = _compact_mapping(
        {
            "source_key": source_key,
            "source_kind": source_kind,
            "name": source_name,
            "agency": "Centers for Medicare & Medicaid Services",
            "jurisdiction": "US",
            **(dict(source_extra_by_field) if source_extra_by_field else {}),
        }
    )
    return {
        "generation_id": generation_id,
        "categories": {category: dict(group) for category, group in categories_by_name.items()},
        "important_context": ENRICHMENT_CONTEXT_BY_SOURCE[source_key],
        "source": source_by_field,
        "evidence": {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "npi": npi,
            "generation_id": generation_id,
            "records": [dict(entry) for entry in evidence_records],
        },
    }


def _pecos_specialty_items(
    summary_by_field: Mapping[str, Any],
    year_token: str,
    reporting_year: int | None,
    published_at: str | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    specialty_items: list[dict[str, Any]] = []
    evidence_records: list[dict[str, Any]] = []
    for idx, (code, label, role) in enumerate(_pecos_specialty_entries(summary_by_field)):
        spec_record_id = f"{PECOS_SOURCE_KEY}:{year_token}:specialty:{code or idx}"
        spec_value_by_field = _compact_mapping({"code": code or None, "name": label, "role": role})
        spec_display = f"{label} ({code})" if code else label
        specialty_items.append(
            _reported_fact("medicare_specialty", spec_display, spec_value_by_field, spec_record_id, PECOS_SOURCE_KIND)
        )
        evidence_records.append(
            {
                "source_record_id": spec_record_id,
                "source_key": PECOS_SOURCE_KEY,
                "provider_type_code": code or None,
                "reporting_year": reporting_year,
                "published_at": published_at,
            }
        )
    return specialty_items, evidence_records


def _pecos_enrollment_value(
    summary_by_field: Mapping[str, Any],
    reporting_year: int | None,
    enrollment_types: Sequence[str],
    safe_primary_code: str,
    primary_text: str,
) -> dict[str, Any]:
    return _compact_mapping(
        {
            "enrolled": True,
            "reporting_year": reporting_year,
            "enrollment_types": list(enrollment_types),
            "status": _clean_text(summary_by_field.get("status")) or None,
            "primary_provider_type_code": safe_primary_code or None,
            "primary_provider_type_text": primary_text or None,
            "reassignment_out_count": _optional_int(summary_by_field.get("ffs_reassignment_out_count")),
            "reassignment_in_count": _optional_int(summary_by_field.get("ffs_reassignment_in_count")),
            "has_medicare_claims": summary_by_field.get("has_medicare_claims"),
            "medicare_claim_year_min": _optional_int(summary_by_field.get("medicare_claim_year_min")),
            "medicare_claim_year_max": _optional_int(summary_by_field.get("medicare_claim_year_max")),
        }
    )


def pecos_enrollment_projection(
    npi: int,
    summary_by_field: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Project one provider_enrichment_summary row into PECOS enrollment and specialty facts."""
    if not summary_by_field:
        return None
    enrollment_types = [
        label for flag_name, label in _ENROLLMENT_FLAG_LABELS if summary_by_field.get(flag_name) is True
    ]
    if summary_by_field.get("has_any_enrollment") is not True and not enrollment_types:
        return None
    reporting_year = _optional_int(summary_by_field.get("latest_reporting_year"))
    year_token = str(reporting_year) if reporting_year is not None else "current"
    published_at = _iso_timestamp(summary_by_field.get("updated_at"))
    primary_code = _clean_text(summary_by_field.get("primary_provider_type_code")).upper()
    is_chain_code = primary_code == _CHAIN_PROVIDER_TYPE_CODE
    primary_text = "" if is_chain_code else _clean_text(summary_by_field.get("primary_provider_type_text"))
    safe_primary_code = "" if is_chain_code else primary_code
    enrollment_value_by_field = _pecos_enrollment_value(
        summary_by_field, reporting_year, enrollment_types, safe_primary_code, primary_text
    )
    enrollment_record_id = f"{PECOS_SOURCE_KEY}:{year_token}:enrollment:{npi}"
    enrollment_item = _reported_fact(
        "pecos_medicare_enrollment",
        _pecos_enrollment_display(reporting_year, primary_text, enrollment_types),
        enrollment_value_by_field,
        enrollment_record_id,
        PECOS_SOURCE_KIND,
    )
    specialty_items, specialty_evidence = _pecos_specialty_items(
        summary_by_field, year_token, reporting_year, published_at
    )
    categories_by_name: dict[str, dict[str, Any]] = {
        "network_participation": {"availability": "available", "items": [enrollment_item]},
    }
    if specialty_items:
        categories_by_name["specialties"] = {"availability": "available", "items": specialty_items}
    evidence_records = [
        {
            "source_record_id": enrollment_record_id,
            "source_key": PECOS_SOURCE_KEY,
            "reporting_year": reporting_year,
            "enrollment_types": enrollment_types,
            "published_at": published_at,
        },
        *specialty_evidence,
    ]
    return _enrichment_envelope(
        npi,
        source_key=PECOS_SOURCE_KEY,
        source_kind=PECOS_SOURCE_KIND,
        source_name="CMS PECOS Medicare Provider Enrollment",
        generation_id=f"{PECOS_SOURCE_KEY}:{year_token}",
        categories_by_name=categories_by_name,
        evidence_records=evidence_records,
        source_extra_by_field={"year": reporting_year, "published_at": published_at},
    )


def _partb_summary_item(
    npi: int,
    summary_by_field: Mapping[str, Any],
) -> tuple[int, dict[str, Any], dict[str, Any]] | None:
    year = _optional_int(summary_by_field.get("year"))
    if year is None:
        return None
    total_services = _optional_int(summary_by_field.get("total_services"))
    total_beneficiaries = _optional_int(summary_by_field.get("total_beneficiaries"))
    distinct_codes = _optional_int(summary_by_field.get("total_distinct_hcpcs_codes"))
    allowed_amount = _finite_float(summary_by_field.get("total_allowed_amount"))
    avg_risk = _finite_float(summary_by_field.get("bene_avg_risk_score"))
    avg_age = _finite_float(summary_by_field.get("bene_avg_age"))
    value_by_field = _compact_mapping(
        {
            "year": year,
            "provider_type": _clean_text(summary_by_field.get("provider_type")) or None,
            "total_services": total_services,
            "total_beneficiaries": total_beneficiaries,
            "total_distinct_hcpcs_codes": distinct_codes,
            "total_allowed_amount": round(allowed_amount, 2) if allowed_amount is not None else None,
            "bene_avg_risk_score": round(avg_risk, 3) if avg_risk is not None else None,
            "bene_avg_age": round(avg_age, 1) if avg_age is not None else None,
        }
    )
    metric_parts: list[str] = []
    if total_services is not None:
        metric_parts.append(f"{total_services:,} services")
    if total_beneficiaries is not None:
        metric_parts.append(f"{total_beneficiaries:,} beneficiaries")
    if distinct_codes is not None:
        metric_parts.append(f"{distinct_codes:,} distinct HCPCS codes")
    display = f"Medicare Part B ({year}): {', '.join(metric_parts)}" if metric_parts else f"Medicare Part B ({year})"
    record_id = f"{PARTB_SOURCE_KEY}:{year}:summary:{npi}"
    fact_by_field = _reported_fact("medicare_part_b_summary", display, value_by_field, record_id, PARTB_SOURCE_KIND)
    evidence_by_field = {
        "source_record_id": record_id,
        "source_key": PARTB_SOURCE_KEY,
        "year": year,
    }
    return year, fact_by_field, evidence_by_field


def _partb_procedure_item(
    procedure_row: Mapping[str, Any],
) -> tuple[int, dict[str, Any], dict[str, Any]] | None:
    year = _optional_int(procedure_row.get("year"))
    hcpcs_code = _clean_text(procedure_row.get("reported_code"))
    description = _clean_text(procedure_row.get("service_description"))
    if year is None or (not hcpcs_code and not description):
        return None
    total_services = _optional_int(procedure_row.get("total_services"))
    total_beneficiaries = _optional_int(procedure_row.get("total_beneficiaries"))
    allowed_amount = _finite_float(procedure_row.get("total_allowed_amount"))
    value_by_field = _compact_mapping(
        {
            "year": year,
            "hcpcs_code": hcpcs_code or None,
            "description": description or None,
            "total_services": total_services,
            "total_beneficiaries": total_beneficiaries,
            "total_allowed_amount": round(allowed_amount, 2) if allowed_amount is not None else None,
        }
    )
    label = f"HCPCS {hcpcs_code}: {description}" if (hcpcs_code and description) else (hcpcs_code or description)
    detail_suffix = f" ({total_services:,} Medicare services, {year})" if total_services is not None else f" ({year})"
    code_key = hcpcs_code or str(procedure_row.get("procedure_code") or description)
    record_id = f"{PARTB_SOURCE_KEY}:{year}:hcpcs:{code_key}"
    fact_by_field = _reported_fact(
        "medicare_part_b_procedure",
        f"Medicare Part B {label}{detail_suffix}",
        value_by_field,
        record_id,
        PARTB_SOURCE_KIND,
    )
    evidence_by_field = {
        "source_record_id": record_id,
        "source_key": PARTB_SOURCE_KEY,
        "hcpcs_code": hcpcs_code or None,
        "year": year,
    }
    return year, fact_by_field, evidence_by_field


def medicare_partb_projection(
    npi: int,
    summary_by_field: Mapping[str, Any] | None,
    procedure_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Project Medicare Part B summary utilization and top billed HCPCS procedures."""
    categories_by_name: dict[str, dict[str, Any]] = {}
    evidence_records: list[dict[str, Any]] = []
    years: list[int] = []
    if summary_by_field:
        built_summary = _partb_summary_item(npi, summary_by_field)
        if built_summary is not None:
            summary_year, summary_fact, summary_evidence = built_summary
            years.append(summary_year)
            categories_by_name["program_reports"] = {"availability": "available", "items": [summary_fact]}
            evidence_records.append(summary_evidence)
    service_items: list[dict[str, Any]] = []
    for procedure_row in procedure_rows[:PARTB_PROCEDURE_LIMIT]:
        built_proc = _partb_procedure_item(procedure_row)
        if built_proc is None:
            continue
        proc_year, proc_fact, proc_evidence = built_proc
        years.append(proc_year)
        service_items.append(proc_fact)
        evidence_records.append(proc_evidence)
    if service_items:
        categories_by_name["services"] = {"availability": "available", "items": service_items}
    if not categories_by_name:
        return None
    latest_year = max(years)
    years_token = "-".join(str(year_value) for year_value in sorted(set(years)))
    return _enrichment_envelope(
        npi,
        source_key=PARTB_SOURCE_KEY,
        source_kind=PARTB_SOURCE_KIND,
        source_name="CMS Medicare Physician & Other Practitioners",
        generation_id=f"{PARTB_SOURCE_KEY}:{years_token}",
        categories_by_name=categories_by_name,
        evidence_records=evidence_records,
        source_extra_by_field={"year": latest_year},
    )


def _drug_display_label(drug_row: Mapping[str, Any]) -> str:
    generic = _clean_text(drug_row.get("generic_name"))
    brand = _clean_text(drug_row.get("brand_name"))
    rx_name = _clean_text(drug_row.get("rx_name"))
    if generic and brand and generic.casefold() != brand.casefold():
        return f"{generic} ({brand})"
    return generic or brand or rx_name or _clean_text(drug_row.get("rx_code"))


def _normalized_partd_drug(drug_row: Mapping[str, Any]) -> dict[str, Any] | None:
    label = _drug_display_label(drug_row)
    if not label:
        return None
    drug_cost = _finite_float(drug_row.get("total_drug_cost"))
    return _compact_mapping(
        {
            "label": label,
            "rx_code": _clean_text(drug_row.get("rx_code")) or None,
            "rx_name": _clean_text(drug_row.get("rx_name")) or None,
            "generic_name": _clean_text(drug_row.get("generic_name")) or None,
            "brand_name": _clean_text(drug_row.get("brand_name")) or None,
            "total_claims": _optional_int(drug_row.get("total_claims")),
            "total_30day_fills": _finite_float(drug_row.get("total_30day_fills")),
            "total_day_supply": _optional_int(drug_row.get("total_day_supply")),
            "total_drug_cost": round(drug_cost, 2) if drug_cost is not None else None,
            "total_beneficiaries": _optional_int(drug_row.get("total_benes")),
        }
    )


def medicare_partd_projection(
    npi: int,
    partd_by_field: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Project latest-year HP_RX_CODE Medicare Part D prescribing totals and top medications."""
    if not partd_by_field:
        return None
    year = _optional_int(partd_by_field.get("year"))
    distinct_drugs = _optional_int(partd_by_field.get("distinct_drugs"))
    if year is None or not distinct_drugs:
        return None
    total_claims = _optional_int(partd_by_field.get("total_claims"))
    total_drug_cost = _finite_float(partd_by_field.get("total_drug_cost"))
    raw_drugs = _decode_json_rows(partd_by_field.get("top_drugs"))
    top_medications = [
        normalized
        for drug_row in raw_drugs[:PARTD_DRUG_LIMIT]
        if (normalized := _normalized_partd_drug(drug_row)) is not None
    ]
    value_by_field = _compact_mapping(
        {
            "year": year,
            "rx_code_system": PARTD_RX_CODE_SYSTEM,
            "distinct_drugs": distinct_drugs,
            "total_claims": total_claims,
            "total_drug_cost": round(total_drug_cost, 2) if total_drug_cost is not None else None,
            "top_medications": top_medications,
        }
    )
    claims_text = f"{total_claims:,} claims across " if total_claims is not None else ""
    top_names = [str(med["label"]) for med in top_medications[:3]]
    top_suffix = f" (top: {', '.join(top_names)})" if top_names else ""
    display = f"Medicare Part D prescribing ({year}): {claims_text}{distinct_drugs:,} reported medications{top_suffix}"
    record_id = f"{PARTD_SOURCE_KEY}:{year}:prescriber:{npi}"
    fact_by_field = _reported_fact("medicare_part_d_prescriber", display, value_by_field, record_id, PARTD_SOURCE_KIND)
    return _enrichment_envelope(
        npi,
        source_key=PARTD_SOURCE_KEY,
        source_kind=PARTD_SOURCE_KIND,
        source_name="CMS Medicare Part D Prescribers",
        generation_id=f"{PARTD_SOURCE_KEY}:{year}",
        categories_by_name={"program_reports": {"availability": "available", "items": [fact_by_field]}},
        evidence_records=[
            {
                "source_record_id": record_id,
                "source_key": PARTD_SOURCE_KEY,
                "rx_code_system": PARTD_RX_CODE_SYSTEM,
                "distinct_drugs": distinct_drugs,
                "year": year,
            }
        ],
        source_extra_by_field={"year": year},
    )


def _qpp_display(
    year: int,
    attribution_type: str | None,
    final_score: float | None,
    quality_score: float | None,
    cost_score: float | None,
) -> str:
    score_parts: list[str] = []
    if final_score is not None:
        score_parts.append(f"final score {final_score:.1f}/100")
    sub_parts = [
        f"{label} {score:.1f}"
        for label, score in (("quality", quality_score), ("cost", cost_score))
        if score is not None
    ]
    if sub_parts:
        score_parts.append(f"({', '.join(sub_parts)})")
    scope_suffix = f", {attribution_type}" if attribution_type else ""
    return f"CMS QPP/MIPS ({year}{scope_suffix}): {' '.join(score_parts)}"


def cms_qpp_projection(
    npi: int,
    qpp_by_field: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Project official CMS QPP/MIPS performance scores into program_reports."""
    if not qpp_by_field:
        return None
    year = _optional_int(qpp_by_field.get("year"))
    final_score = _finite_float(qpp_by_field.get("final_score"))
    quality_score = _finite_float(qpp_by_field.get("quality_score"))
    cost_score = _finite_float(qpp_by_field.get("cost_score"))
    if year is None or (final_score is None and quality_score is None and cost_score is None):
        return None
    attribution_type = _clean_text(qpp_by_field.get("attribution_type")).lower() or None
    source_tag = _clean_text(qpp_by_field.get("source")) or "cms_qpp_ec_score"
    published_at = _iso_timestamp(qpp_by_field.get("updated_at"))
    value_by_field = _compact_mapping(
        {
            "year": year,
            "final_score": round(final_score, 2) if final_score is not None else None,
            "quality_score": round(quality_score, 2) if quality_score is not None else None,
            "cost_score": round(cost_score, 2) if cost_score is not None else None,
            "attribution_type": attribution_type,
            "org_member_count": _optional_int(qpp_by_field.get("org_member_count")),
        }
    )
    display = _qpp_display(year, attribution_type, final_score, quality_score, cost_score)
    record_id = f"{QPP_SOURCE_KEY}:{year}:{npi}"
    fact_by_field = _reported_fact("cms_qpp_performance", display, value_by_field, record_id, QPP_SOURCE_KIND)
    return _enrichment_envelope(
        npi,
        source_key=QPP_SOURCE_KEY,
        source_kind=QPP_SOURCE_KIND,
        source_name="CMS Quality Payment Program (QPP/MIPS)",
        generation_id=f"{source_tag}:{year}",
        categories_by_name={"program_reports": {"availability": "available", "items": [fact_by_field]}},
        evidence_records=[
            {
                "source_record_id": record_id,
                "source_key": QPP_SOURCE_KEY,
                "dataset_id": source_tag,
                "attribution_type": attribution_type,
                "year": year,
                "published_at": published_at,
            }
        ],
        source_extra_by_field={"dataset_id": source_tag, "year": year, "published_at": published_at},
    )


def _care_compare_display(
    facility_type: str,
    facility_name: str,
    medicare_ccn: str,
    overall_stars: float | None,
    measure_counts: tuple[int, int, int, int],
) -> str:
    type_label = _FACILITY_TYPE_LABELS.get(facility_type, facility_type.replace("_", " ").title())
    name_label = f"{facility_name} (CCN {medicare_ccn})" if facility_name else f"CCN {medicare_ccn}"
    detail_parts: list[str] = []
    if overall_stars is not None:
        detail_parts.append(f"{overall_stars:.1f}/5 overall stars")
    total_measures, better, same, worse = measure_counts
    if total_measures > 0:
        detail_parts.append(f"{better} better, {same} same, {worse} worse vs. national")
    suffix = f" — {'; '.join(detail_parts)}" if detail_parts else ""
    return f"CMS Care Compare ({type_label}): {name_label}{suffix}"


def _care_compare_value(
    facility_row: Mapping[str, Any],
    facility_type: str,
    medicare_ccn: str,
    facility_name: str,
    overall_stars: float | None,
    measure_counts: tuple[int, int, int, int],
) -> dict[str, Any]:
    total_measures, better, same, worse = measure_counts
    return _compact_mapping(
        {
            "facility_type": facility_type,
            "medicare_ccn": medicare_ccn,
            "facility_name": facility_name or None,
            "facility_subtype": _clean_text(facility_row.get("facility_subtype")) or None,
            "ownership_type": _clean_text(facility_row.get("ownership_type")) or None,
            "emergency_services": facility_row.get("emergency_services"),
            "birthing_friendly": facility_row.get("birthing_friendly"),
            "certified_beds": _optional_int(facility_row.get("certified_beds")),
            "overall_star_rating": overall_stars,
            "patient_experience_star_rating": _finite_float(facility_row.get("patient_experience_star_rating")),
            "health_inspection_star_rating": _finite_float(facility_row.get("health_inspection_star_rating")),
            "staffing_star_rating": _finite_float(facility_row.get("staffing_star_rating")),
            "quality_measure_star_rating": _finite_float(facility_row.get("quality_measure_star_rating")),
            "measures_total": total_measures,
            "measures_better": better,
            "measures_same": same,
            "measures_worse": worse,
            "is_primary_link": bool(facility_row.get("is_primary")),
            "match_method": _clean_text(facility_row.get("match_method")) or None,
            "match_confidence": _finite_float(facility_row.get("match_confidence")),
        }
    )


def _care_compare_item(
    facility_row: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """Build one Care Compare facility rating fact and evidence entry without postal fields."""
    facility_type = _clean_text(facility_row.get("facility_type")).lower()
    medicare_ccn = _clean_text(facility_row.get("medicare_ccn"))
    match_confidence = _finite_float(facility_row.get("match_confidence"))
    if not facility_type or not medicare_ccn:
        return None
    if match_confidence is not None and match_confidence < CARE_COMPARE_MIN_CONFIDENCE:
        return None
    facility_name = _clean_text(facility_row.get("facility_name"))
    overall_stars = _finite_float(facility_row.get("overall_star_rating"))
    measure_counts = (
        _optional_int(facility_row.get("measures_total")) or 0,
        _optional_int(facility_row.get("measures_better")) or 0,
        _optional_int(facility_row.get("measures_same")) or 0,
        _optional_int(facility_row.get("measures_worse")) or 0,
    )
    value_by_field = _care_compare_value(
        facility_row, facility_type, medicare_ccn, facility_name, overall_stars, measure_counts
    )
    record_id = f"{CARE_COMPARE_SOURCE_KEY}:{facility_type}:{medicare_ccn}"
    display = _care_compare_display(facility_type, facility_name, medicare_ccn, overall_stars, measure_counts)
    fact_by_field = _reported_fact(
        "cms_care_compare_rating", display, value_by_field, record_id, CARE_COMPARE_SOURCE_KIND
    )
    evidence_by_field = _compact_mapping(
        {
            "source_record_id": record_id,
            "source_key": CARE_COMPARE_SOURCE_KEY,
            "facility_type": facility_type,
            "medicare_ccn": medicare_ccn,
            "dataset_id": _clean_text(facility_row.get("source_dataset_id")) or None,
            "published_at": _clean_text(facility_row.get("source_modified"))
            or _iso_timestamp(facility_row.get("updated_at")),
        }
    )
    return fact_by_field, evidence_by_field


def cms_care_compare_projection(
    npi: int,
    facility_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Project linked CMS Care Compare facility star ratings and measure comparison counts."""
    if not facility_rows:
        return None
    profile_items: list[dict[str, Any]] = []
    evidence_records: list[dict[str, Any]] = []
    for facility_row in facility_rows[:CARE_COMPARE_LIMIT]:
        built_pair = _care_compare_item(facility_row)
        if built_pair is None:
            continue
        fact_by_field, evidence_by_field = built_pair
        profile_items.append(fact_by_field)
        evidence_records.append(evidence_by_field)
    if not profile_items:
        return None
    dataset_ids = sorted(
        {
            dataset_id
            for facility_row in facility_rows[:CARE_COMPARE_LIMIT]
            if (dataset_id := _clean_text(facility_row.get("source_dataset_id")))
        }
    )
    modified_values = sorted(
        {
            modified
            for facility_row in facility_rows[:CARE_COMPARE_LIMIT]
            if (
                modified := _clean_text(facility_row.get("source_modified"))
                or _iso_timestamp(facility_row.get("updated_at"))
            )
        }
    )
    dataset_token = ",".join(dataset_ids) if dataset_ids else "care-compare"
    published_at = modified_values[-1] if modified_values else None
    return _enrichment_envelope(
        npi,
        source_key=CARE_COMPARE_SOURCE_KEY,
        source_kind=CARE_COMPARE_SOURCE_KIND,
        source_name="CMS Care Compare Facility Quality",
        generation_id=f"{CARE_COMPARE_SOURCE_KEY}:{dataset_token}:{published_at or 'current'}",
        categories_by_name={"program_reports": {"availability": "available", "items": profile_items}},
        evidence_records=evidence_records,
        source_extra_by_field={"dataset_id": dataset_token, "published_at": published_at},
    )


def build_enrichment_projections(
    npi: int,
    enrichment_by_section: Mapping[str, Any] | None,
) -> list[dict[str, Any]]:
    """Build deterministic nationwide enrichment projections from one consolidated row."""
    if not enrichment_by_section:
        return []
    candidates = (
        pecos_enrollment_projection(npi, _decode_json_mapping(enrichment_by_section.get("pecos_summary"))),
        medicare_partb_projection(
            npi,
            _decode_json_mapping(enrichment_by_section.get("partb_summary")),
            _decode_json_rows(enrichment_by_section.get("partb_procedures")),
        ),
        medicare_partd_projection(npi, _decode_json_mapping(enrichment_by_section.get("partd_prescribing"))),
        cms_qpp_projection(npi, _decode_json_mapping(enrichment_by_section.get("qpp_score"))),
        cms_care_compare_projection(npi, _decode_json_rows(enrichment_by_section.get("care_compare_ratings"))),
    )
    return [projection for projection in candidates if projection is not None]


async def read_nationwide_enrichment_row(
    session: Any,
    npi: int,
    schema: str,
    availability_by_table: Mapping[str, bool] | None = None,
) -> Mapping[str, Any] | None:
    """Run one consolidated indexed read across available nationwide enrichment tables."""
    resolved_availability = (
        dict(availability_by_table)
        if availability_by_table is not None
        else await _discover_table_availability(session, schema)
    )
    built_query = build_enrichment_query(schema, resolved_availability, npi)
    if built_query is None:
        return None
    statement_sql, params_by_name = built_query
    query_result = await session.execute(text(statement_sql), params_by_name)
    return query_result.mappings().first()


async def fetch_nationwide_enrichment_projections(npi: int) -> list[dict[str, Any]]:
    """Return nationwide CMS enrichment projections in one snapshot-pinned roundtrip."""
    schema = _runtime_schema()
    availability_by_table = _snapshot_table_availability(schema)
    if availability_by_table is not None and not any(availability_by_table.values()):
        return []
    try:
        async with db.transaction() as session:
            enrichment_by_section = await read_nationwide_enrichment_row(
                session,
                npi,
                schema,
                availability_by_table=availability_by_table,
            )
    except DBAPIError as error:
        if postgres_sqlstate(error) not in _MISSING_RELATION_STATES:
            raise
        return []
    return build_enrichment_projections(npi, enrichment_by_section)


def _merge_one_enrichment_projection(
    merged_by_field: dict[str, Any],
    enrichment_projection: Mapping[str, Any],
) -> None:
    profile_by_field = merged_by_field["profile"]
    for category, source_group in enrichment_projection["categories"].items():
        group = profile_by_field.setdefault("categories", {}).setdefault(
            category,
            {"availability": "unavailable", "items": []},
        )
        group["items"].extend(copy.deepcopy(source_group["items"]))
        if group["items"]:
            group["availability"] = "available"
        elif group["availability"] == "unavailable":
            group["availability"] = source_group["availability"]
    profile_by_field.setdefault("sources", []).append(copy.deepcopy(enrichment_projection["source"]))
    source_key = str(enrichment_projection["source"]["source_key"])
    context_text = str(
        enrichment_projection.get("important_context") or ENRICHMENT_CONTEXT_BY_SOURCE.get(source_key) or ""
    ).strip()
    if context_text:
        context_list = profile_by_field.setdefault("important_context", [])
        if context_text not in context_list:
            context_list.append(context_text)
    merged_by_field["source_generations"][source_key] = enrichment_projection["generation_id"]
    merged_by_field.setdefault("additional_state_evidence", {})[source_key] = copy.deepcopy(
        enrichment_projection["evidence"]
    )


def merge_nationwide_enrichment_projections(
    npi: int,
    projection: Mapping[str, Any] | None,
    enrichment_projections: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Merge nationwide enrichment projections into the composed provider projection."""
    if not enrichment_projections:
        return dict(projection) if projection is not None else None
    merged_by_field: dict[str, Any] = (
        copy.deepcopy(dict(projection)) if projection is not None else {"profile": _empty_profile(npi)}
    )
    if not isinstance(merged_by_field.get("profile"), Mapping):
        merged_by_field["profile"] = _empty_profile(npi)
    merged_by_field["source_generations"] = _source_generation_ids(
        projection,
        projection.get("profile") if projection is not None else None,
        None,
    )
    for enrichment_projection in enrichment_projections:
        _merge_one_enrichment_projection(merged_by_field, enrichment_projection)
    return merged_by_field
