# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read-only serving layer for CMS Care Compare ratings, clinical outcomes, and price-quality comparisons."""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import statistics
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from sqlalchemy import text

from process.cms_care_compare_catalog import (
    FACILITY_TYPES,
    MEASURE_DOMAINS,
    PERFORMANCE_TIERS,
    normalize_ccn,
)
from process.hospital_hpt_registry import hospital_hpt_group_ids

try:
    import ptg2_address_canon as _NATIVE
except ImportError:
    _NATIVE = None

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_STATE_RE = re.compile(r"^[A-Z]{2}$")
_ZIP5_RE = re.compile(r"^[0-9]{5}$")
_NPI_RE = re.compile(r"^[0-9]{10}$")
_HOSPITAL_ID_RE = re.compile(r"^hospital-[0-9]{6}$")
_CODE_TYPES = frozenset({"CPT", "HCPCS", "MS-DRG", "DRG", "APC", "RC"})
CMS_STAR_RATINGS_CONTROL_ADAPTER: dict[str, Any] = {
    "queue": "arq:CMSStarRatings",
    "function": "control_single_job_start",
    "payload": "control_wrapped",
    "target_module": "process.cms_star_ratings",
    "target_function": "process_data",
    "run_shutdown": True,
}

_CONDITION_GROUPS = frozenset(
    {
        "hip_knee",
        "cabg",
        "ami",
        "heart_failure",
        "copd",
        "pneumonia",
        "sepsis",
        "stroke",
        "colonoscopy",
        "cataract",
        "imaging",
        "emergency",
        "orthopedic",
        "urology",
        "patient_safety",
        "readmission_general",
        "maternal",
        "infection",
        "renal",
        "patient_experience",
        "other",
    }
)
_FACILITY_SORTS = frozenset({"stars_desc", "stars_asc", "patient_experience_desc", "better_measures_desc", "name_asc"})
_COMPARE_SORTS = frozenset({"value", "cash_price_asc", "stars_desc", "min_negotiated_asc"})
_COMPARE_SORT_ALIASES = {"cash_asc": "cash_price_asc", "negotiated_asc": "min_negotiated_asc"}

# Auto-map common shoppable CPT/MS-DRG codes to their clinically relevant Care Compare condition group.
_PROCEDURE_CONDITION_HINTS: Mapping[tuple[str, str], str] = {
    ("CPT", "27447"): "hip_knee",  # Total knee arthroplasty
    ("CPT", "27130"): "hip_knee",  # Total hip arthroplasty
    ("MS-DRG", "470"): "hip_knee",
    ("MS-DRG", "469"): "hip_knee",
    ("CPT", "45378"): "colonoscopy",
    ("CPT", "45380"): "colonoscopy",
    ("CPT", "45385"): "colonoscopy",
    ("CPT", "66984"): "cataract",
    ("CPT", "66982"): "cataract",
    ("CPT", "33533"): "cabg",
    ("CPT", "33534"): "cabg",
    ("CPT", "33535"): "cabg",
    ("CPT", "33536"): "cabg",
    ("CPT", "70551"): "imaging",
    ("CPT", "70553"): "imaging",
    ("CPT", "72148"): "imaging",
    ("CPT", "74177"): "imaging",
    ("CPT", "71250"): "imaging",
    ("CPT", "77067"): "imaging",
    ("CPT", "99284"): "emergency",
    ("CPT", "99285"): "emergency",
    ("CPT", "59400"): "maternal",
    ("CPT", "59510"): "maternal",
}


class CareCompareInvalidRequestError(ValueError):
    """Raised when a Care Compare API request has invalid parameters."""


class CareCompareNotFoundError(LookupError):
    """Raised when a requested Care Compare facility or mapping does not exist."""


class CareCompareUnavailableError(RuntimeError):
    """Raised when Care Compare tables are uninstalled or temporarily unreadable."""


def _db_schema() -> str:
    schema = (os.getenv("HLTHPRT_DB_SCHEMA") or os.getenv("DB_SCHEMA") or "mrf").strip()
    if not _IDENTIFIER_RE.fullmatch(schema):
        raise CareCompareUnavailableError("database schema identifier is invalid")
    return schema


def _qt(schema: str, table: str) -> str:
    if not _IDENTIFIER_RE.fullmatch(schema) or not _IDENTIFIER_RE.fullmatch(table):
        raise CareCompareUnavailableError("relation identifier is invalid")
    return f'"{schema}"."{table}"'


def _num(val: Any) -> float | None:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, (int, float)):
        return float(val)
    return None


def _iso(val: Any) -> str | None:
    if isinstance(val, (dt.date, dt.datetime)):
        return val.isoformat()
    return str(val) if val is not None else None


async def _has_table(session: Any, schema: str, table: str) -> bool:
    result = await session.execute(
        text("SELECT to_regclass(:rel) IS NOT NULL"),
        {"rel": f"{schema}.{table}"},
    )
    return bool(result.scalar())


async def _require_care_compare_tables(session: Any, schema: str) -> None:
    if not await _has_table(session, schema, "cms_care_compare_facility"):
        raise CareCompareUnavailableError("Care Compare tables are not installed")


def _serialize_star_ratings(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "overall": _num(row.get("overall_star_rating")),
        "overall_footnote": row.get("overall_rating_footnote"),
        "patient_experience": _num(row.get("patient_experience_star_rating")),
        "health_inspection": _num(row.get("health_inspection_star_rating")),
        "staffing": _num(row.get("staffing_star_rating")),
        "quality_measure": _num(row.get("quality_measure_star_rating")),
        "long_stay_qm": _num(row.get("long_stay_qm_star_rating")),
        "short_stay_qm": _num(row.get("short_stay_qm_star_rating")),
    }


def _serialize_facility_summary(
    facility_record: Mapping[str, Any],
    *,
    linked_npis: Sequence[dict[str, Any]] = (),
    hospital_prices: Sequence[dict[str, Any]] = (),
    matching_measures: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    summary_by_field: dict[str, Any] = {
        "facility_type": facility_record["facility_type"],
        "medicare_ccn": facility_record["medicare_ccn"],
        "facility_name": facility_record["facility_name"],
        "address": {
            "line1": facility_record.get("address_line1"),
            "line2": facility_record.get("address_line2"),
            "city": facility_record.get("city"),
            "state": facility_record.get("state"),
            "zip_code": facility_record.get("zip_code"),
            "county": facility_record.get("county_name"),
            "latitude": _num(facility_record.get("latitude")),
            "longitude": _num(facility_record.get("longitude")),
        },
        "telephone_number": facility_record.get("telephone_number"),
        "facility_subtype": facility_record.get("facility_subtype"),
        "ownership_type": facility_record.get("ownership_type"),
        "emergency_services": facility_record.get("emergency_services"),
        "birthing_friendly": facility_record.get("birthing_friendly"),
        "chain_name": facility_record.get("chain_name"),
        "certified_beds": facility_record.get("certified_beds"),
        "star_ratings": _serialize_star_ratings(facility_record),
        "outcomes_summary": {
            "measures_total": int(facility_record.get("measures_total") or 0),
            "measures_better": int(facility_record.get("measures_better") or 0),
            "measures_same": int(facility_record.get("measures_same") or 0),
            "measures_worse": int(facility_record.get("measures_worse") or 0),
        },
        "survey": {
            "completed_count": facility_record.get("survey_completed_count"),
            "response_rate_pct": _num(facility_record.get("survey_response_rate_pct")),
            "start_date": _iso(facility_record.get("survey_start_date")),
            "end_date": _iso(facility_record.get("survey_end_date")),
        },
        "linked_npis": list(linked_npis),
        "hospital_prices": list(hospital_prices),
        "source": {
            "dataset_id": facility_record.get("source_dataset_id"),
            "modified": facility_record.get("source_modified"),
            "updated_at": _iso(facility_record.get("updated_at")),
        },
    }
    if matching_measures is not None:
        summary_by_field["matching_measures"] = list(matching_measures)
    return summary_by_field


def _serialize_measure(measure_record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "measure_domain": measure_record["measure_domain"],
        "measure_id": measure_record["measure_id"],
        "measure_name": measure_record["measure_name"],
        "condition_group": measure_record.get("condition_group"),
        "source_condition": measure_record.get("source_condition"),
        "compared_to_national": measure_record.get("compared_to_national"),
        "performance_tier": measure_record.get("performance_tier"),
        "score_numeric": _num(measure_record.get("score_numeric")),
        "score_text": measure_record.get("score_text"),
        "star_rating": _num(measure_record.get("star_rating")),
        "denominator": measure_record.get("denominator"),
        "lower_estimate": _num(measure_record.get("lower_estimate")),
        "higher_estimate": _num(measure_record.get("higher_estimate")),
        "patient_count": measure_record.get("patient_count"),
        "patients_returned": measure_record.get("patients_returned"),
        "footnote": measure_record.get("footnote"),
        "start_date": _iso(measure_record.get("start_date")),
        "end_date": _iso(measure_record.get("end_date")),
        "reporting_year": measure_record.get("reporting_year"),
        "source_dataset_id": measure_record.get("source_dataset_id"),
    }


async def _load_npi_links_by_facility(
    session: Any,
    schema: str,
    ccns: Sequence[str],
    key_set: set[tuple[str, str]],
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    npis_by_fac: dict[tuple[str, str], list[dict[str, Any]]] = {}
    if not await _has_table(session, schema, "cms_care_compare_npi_link"):
        return npis_by_fac
    npi_records = (
        (
            await session.execute(
                text(
                    f"SELECT facility_type, medicare_ccn, npi, match_method, match_confidence, is_primary "
                    f"FROM {_qt(schema, 'cms_care_compare_npi_link')} "
                    "WHERE medicare_ccn = ANY(CAST(:ccns AS varchar[])) "
                    "ORDER BY is_primary DESC, match_confidence DESC, npi ASC"
                ),
                {"ccns": list(ccns)},
            )
        )
        .mappings()
        .all()
    )
    for link_entry in npi_records:
        fac_key = (str(link_entry["facility_type"]), str(link_entry["medicare_ccn"]))
        if fac_key in key_set:
            npis_by_fac.setdefault(fac_key, []).append(
                {
                    "npi": str(link_entry["npi"]).zfill(10),
                    "match_method": link_entry["match_method"],
                    "match_confidence": _num(link_entry["match_confidence"]),
                    "is_primary": bool(link_entry["is_primary"]),
                }
            )
    return npis_by_fac


async def _load_hospital_price_links_by_facility(
    session: Any,
    schema: str,
    ccns: Sequence[str],
    key_set: set[tuple[str, str]],
) -> dict[tuple[str, str], list[dict[str, Any]]]:
    hp_by_fac: dict[tuple[str, str], list[dict[str, Any]]] = {}
    if not await _has_table(session, schema, "cms_care_compare_hospital_price_link"):
        return hp_by_fac
    if await _has_table(session, schema, "hospital_price_current"):
        hp_sql = (
            f"SELECT l.facility_type, l.medicare_ccn, l.hospital_id, l.match_method, "
            f"       l.match_confidence, l.is_primary, l.matched_npi, "
            f"       (c.version_id IS NOT NULL) AS has_published_prices, "
            f"       c.service_count, c.charge_count, c.payer_charge_count, c.last_success_at "
            f"FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} AS l "
            f"LEFT JOIN {_qt(schema, 'hospital_price_current')} AS c ON c.hospital_id = l.hospital_id "
            "WHERE l.medicare_ccn = ANY(CAST(:ccns AS varchar[])) "
            "ORDER BY (c.version_id IS NOT NULL) DESC, l.is_primary DESC, l.match_confidence DESC, l.hospital_id ASC"
        )
    else:
        hp_sql = (
            f"SELECT l.facility_type, l.medicare_ccn, l.hospital_id, l.match_method, "
            f"       l.match_confidence, l.is_primary, l.matched_npi, false AS has_published_prices, "
            f"       NULL::bigint AS service_count, NULL::bigint AS charge_count, "
            f"       NULL::bigint AS payer_charge_count, NULL::timestamptz AS last_success_at "
            f"FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} AS l "
            "WHERE l.medicare_ccn = ANY(CAST(:ccns AS varchar[])) "
            "ORDER BY l.is_primary DESC, l.match_confidence DESC, l.hospital_id ASC"
        )
    hp_records = (await session.execute(text(hp_sql), {"ccns": list(ccns)})).mappings().all()
    for link_entry in hp_records:
        fac_key = (str(link_entry["facility_type"]), str(link_entry["medicare_ccn"]))
        if fac_key not in key_set:
            continue
        hid = str(link_entry["hospital_id"])
        hp_by_fac.setdefault(fac_key, []).append(
            {
                "hospital_id": hid,
                "has_published_prices": bool(link_entry.get("has_published_prices")),
                "service_count": link_entry.get("service_count"),
                "charge_count": link_entry.get("charge_count"),
                "payer_charge_count": link_entry.get("payer_charge_count"),
                "last_success_at": _iso(link_entry.get("last_success_at")),
                "match_method": link_entry["match_method"],
                "match_confidence": _num(link_entry["match_confidence"]),
                "is_primary": bool(link_entry["is_primary"]),
                "prices_endpoint": f"/api/v1/hospital-prices/facilities/{hid}/prices",
            }
        )
    return hp_by_fac


async def _hydrate_links_for_facilities(
    session: Any,
    schema: str,
    facility_keys: Sequence[tuple[str, str]],
) -> tuple[dict[tuple[str, str], list[dict[str, Any]]], dict[tuple[str, str], list[dict[str, Any]]]]:
    """Batch-load linked NPIs and hospital-price mappings for a page of Care Compare facilities."""
    if not facility_keys:
        return ({}, {})
    ccns = sorted({ccn for _ftype, ccn in facility_keys})
    key_set = set(facility_keys)
    npis_by_fac = await _load_npi_links_by_facility(session, schema, ccns, key_set)
    hp_by_fac = await _load_hospital_price_links_by_facility(session, schema, ccns, key_set)
    return (npis_by_fac, hp_by_fac)


def _parse_star_bound(raw: str | None, name: str) -> float | None:
    if raw is None or raw == "":
        return None
    try:
        bound_val = float(raw)
    except ValueError as exc:
        raise CareCompareInvalidRequestError(f"{name} must be a number between 1 and 5") from exc
    if not (1.0 <= bound_val <= 5.0):
        raise CareCompareInvalidRequestError(f"{name} must be between 1 and 5")
    return bound_val


def _parse_bool_param(raw: str | None, name: str) -> bool | None:
    if raw is None or raw == "":
        return None
    low = raw.strip().lower()
    if low == "true":
        return True
    if low == "false":
        return False
    raise CareCompareInvalidRequestError(f"{name} must be 'true' or 'false'")


def _parse_int_bound(raw: str | None, *, default: int, minimum: int, maximum: int, name: str) -> int:
    if raw is None or raw == "":
        return default
    try:
        val = int(raw)
    except ValueError as exc:
        raise CareCompareInvalidRequestError(f"{name} must be an integer") from exc
    if val < minimum or val > maximum:
        raise CareCompareInvalidRequestError(f"{name} must be between {minimum} and {maximum}")
    return val


def _parse_facility_search_params(params: Mapping[str, str]) -> dict[str, Any]:
    search_text = (params.get("q") or "").strip()
    if len(search_text) > 128:
        raise CareCompareInvalidRequestError("q exceeds maximum length")
    facility_type = (params.get("facility_type") or "").strip().lower() or None
    if facility_type and facility_type not in FACILITY_TYPES:
        raise CareCompareInvalidRequestError("facility_type is invalid")
    state = (params.get("state") or "").strip().upper() or None
    if state and not _STATE_RE.fullmatch(state):
        raise CareCompareInvalidRequestError("state must be a 2-letter code")
    zip5 = (params.get("zip") or "").strip() or None
    if zip5 and not _ZIP5_RE.fullmatch(zip5):
        raise CareCompareInvalidRequestError("zip must be a 5-digit ZIP code")
    city = (params.get("city") or "").strip() or None
    if city and len(city) > 128:
        raise CareCompareInvalidRequestError("city exceeds maximum length")
    min_stars = _parse_star_bound(params.get("min_stars"), "min_stars")
    max_stars = _parse_star_bound(params.get("max_stars"), "max_stars")
    if min_stars is not None and max_stars is not None and min_stars > max_stars:
        raise CareCompareInvalidRequestError("min_stars cannot exceed max_stars")
    condition = (params.get("condition") or "").strip().lower() or None
    if condition and condition not in _CONDITION_GROUPS:
        raise CareCompareInvalidRequestError("condition is invalid")
    measure_id = (params.get("measure_id") or "").strip().upper() or None
    if measure_id and len(measure_id) > 64:
        raise CareCompareInvalidRequestError("measure_id exceeds maximum length")
    perf_tier = (params.get("performance_tier") or "").strip().lower() or None
    if perf_tier and perf_tier not in PERFORMANCE_TIERS:
        raise CareCompareInvalidRequestError("performance_tier is invalid")
    if perf_tier and not (condition or measure_id):
        raise CareCompareInvalidRequestError("performance_tier requires condition or measure_id")
    sort = (params.get("sort") or "stars_desc").strip().lower()
    if sort not in _FACILITY_SORTS:
        raise CareCompareInvalidRequestError("sort is invalid")
    return {
        "search_text": search_text,
        "facility_type": facility_type,
        "state": state,
        "zip5": zip5,
        "city": city,
        "min_stars": min_stars,
        "max_stars": max_stars,
        "min_pt_exp": _parse_star_bound(params.get("min_patient_experience_stars"), "min_patient_experience_stars"),
        "has_hospital_prices": _parse_bool_param(params.get("has_hospital_prices"), "has_hospital_prices"),
        "condition": condition,
        "measure_id": measure_id,
        "perf_tier": perf_tier,
        "sort": sort,
        "limit": _parse_int_bound(params.get("limit"), default=25, minimum=1, maximum=100, name="limit"),
        "offset": _parse_int_bound(params.get("offset"), default=0, minimum=0, maximum=10000, name="offset"),
    }


async def _build_facility_search_where(
    session: Any,
    schema: str,
    filters_by_name: Mapping[str, Any],
) -> tuple[str, dict[str, Any]]:
    where_clauses: list[str] = []
    params_by_name: dict[str, Any] = {"limit": filters_by_name["limit"], "offset": filters_by_name["offset"]}
    simple_specs = (
        ("facility_type", "f.facility_type = :facility_type"),
        ("state", "f.state = :state"),
        ("zip5", "f.zip_code = :zip5"),
        ("city", "LOWER(f.city) = LOWER(:city)"),
        ("min_stars", "f.overall_star_rating >= :min_stars"),
        ("max_stars", "f.overall_star_rating <= :max_stars"),
        ("min_pt_exp", "f.patient_experience_star_rating >= :min_pt_exp"),
    )
    for key, clause in simple_specs:
        if filters_by_name[key] is not None:
            where_clauses.append(clause)
            params_by_name[key] = filters_by_name[key]
    if filters_by_name["search_text"]:
        where_clauses.append(
            "(f.facility_name ILIKE :q_like OR f.medicare_ccn ILIKE :q_like OR COALESCE(f.city, '') ILIKE :q_like)"
        )
        params_by_name["q_like"] = f"%{filters_by_name['search_text']}%"
    if filters_by_name["has_hospital_prices"] is not None:
        has_links = await _has_table(session, schema, "cms_care_compare_hospital_price_link")
        has_cur = await _has_table(session, schema, "hospital_price_current")
        if has_links and has_cur:
            exists_sql = (
                f"EXISTS (SELECT 1 FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} AS hpl "
                f"JOIN {_qt(schema, 'hospital_price_current')} AS hpc ON hpc.hospital_id = hpl.hospital_id "
                "WHERE hpl.facility_type = f.facility_type AND hpl.medicare_ccn = f.medicare_ccn "
                "AND hpc.version_id IS NOT NULL)"
            )
            where_clauses.append(exists_sql if filters_by_name["has_hospital_prices"] else f"NOT {exists_sql}")
        elif filters_by_name["has_hospital_prices"]:
            where_clauses.append("FALSE")
    if filters_by_name["condition"] or filters_by_name["measure_id"]:
        meas_filters = ["m.facility_type = f.facility_type", "m.medicare_ccn = f.medicare_ccn"]
        for key, clause in (
            ("condition", "m.condition_group = :condition"),
            ("measure_id", "UPPER(m.measure_id) = :measure_id"),
            ("perf_tier", "m.performance_tier = :perf_tier"),
        ):
            if filters_by_name[key]:
                meas_filters.append(clause)
                params_by_name[key] = filters_by_name[key]
        where_clauses.append(
            f"EXISTS (SELECT 1 FROM {_qt(schema, 'cms_care_compare_measure')} AS m WHERE {' AND '.join(meas_filters)})"
        )
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    return (where_sql, params_by_name)


async def _load_matching_measures_by_facility(
    session: Any,
    schema: str,
    fac_keys: Sequence[tuple[str, str]],
    *,
    condition: str | None,
    measure_id: str | None,
    perf_tier: str | None,
) -> dict[tuple[str, str], list[dict[str, Any]]] | None:
    if not (condition or measure_id) or not fac_keys:
        return None
    ccns = sorted({ccn for _ft, ccn in fac_keys})
    clauses = ["medicare_ccn = ANY(CAST(:ccns AS varchar[]))"]
    params_by_name: dict[str, Any] = {"ccns": ccns}
    if condition:
        clauses.append("condition_group = :condition")
        params_by_name["condition"] = condition
    if measure_id:
        clauses.append("UPPER(measure_id) = :measure_id")
        params_by_name["measure_id"] = measure_id
    if perf_tier:
        clauses.append("performance_tier = :perf_tier")
        params_by_name["perf_tier"] = perf_tier
    measure_records = (
        (
            await session.execute(
                text(
                    f"SELECT * FROM {_qt(schema, 'cms_care_compare_measure')} "
                    f"WHERE {' AND '.join(clauses)} ORDER BY measure_domain, measure_id"
                ),
                params_by_name,
            )
        )
        .mappings()
        .all()
    )
    key_set = set(fac_keys)
    measures_by_fac: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for measure_entry in measure_records:
        fac_key = (str(measure_entry["facility_type"]), str(measure_entry["medicare_ccn"]))
        if fac_key in key_set:
            measures_by_fac.setdefault(fac_key, []).append(_serialize_measure(measure_entry))
    return measures_by_fac


_FACILITY_ORDER_SQL_MAP: Mapping[str, str] = {
    "stars_desc": "f.overall_star_rating DESC NULLS LAST, f.patient_experience_star_rating DESC NULLS LAST, f.measures_better DESC, f.facility_name ASC",
    "stars_asc": "f.overall_star_rating ASC NULLS LAST, f.facility_name ASC",
    "patient_experience_desc": "f.patient_experience_star_rating DESC NULLS LAST, f.overall_star_rating DESC NULLS LAST, f.facility_name ASC",
    "better_measures_desc": "f.measures_better DESC, f.overall_star_rating DESC NULLS LAST, f.facility_name ASC",
    "name_asc": "f.facility_name ASC, f.medicare_ccn ASC",
}


async def search_care_compare_facilities(
    session: Any,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Search and filter rated Care Compare facilities with clinical outcomes and hospital-price joins."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    filters_by_name = _parse_facility_search_params(params)
    where_sql, params_by_name = await _build_facility_search_where(session, schema, filters_by_name)
    fac_table = _qt(schema, "cms_care_compare_facility")
    total = int(
        (await session.execute(text(f"SELECT COUNT(*) FROM {fac_table} AS f {where_sql}"), params_by_name)).scalar()
        or 0
    )
    facility_records = (
        (
            await session.execute(
                text(
                    f"SELECT f.* FROM {fac_table} AS f {where_sql} "
                    f"ORDER BY {_FACILITY_ORDER_SQL_MAP[filters_by_name['sort']]} LIMIT :limit OFFSET :offset"
                ),
                params_by_name,
            )
        )
        .mappings()
        .all()
    )
    fac_keys = [(str(entry["facility_type"]), str(entry["medicare_ccn"])) for entry in facility_records]
    npis_by_fac, hp_by_fac = await _hydrate_links_for_facilities(session, schema, fac_keys)
    matching_by_fac = await _load_matching_measures_by_facility(
        session,
        schema,
        fac_keys,
        condition=filters_by_name["condition"],
        measure_id=filters_by_name["measure_id"],
        perf_tier=filters_by_name["perf_tier"],
    )
    facility_summaries = [
        _serialize_facility_summary(
            entry,
            linked_npis=npis_by_fac.get((str(entry["facility_type"]), str(entry["medicare_ccn"])), ()),
            hospital_prices=hp_by_fac.get((str(entry["facility_type"]), str(entry["medicare_ccn"])), ()),
            matching_measures=(
                matching_by_fac.get((str(entry["facility_type"]), str(entry["medicare_ccn"])), [])
                if matching_by_fac is not None
                else None
            ),
        )
        for entry in facility_records
    ]
    return {
        "total": total,
        "limit": filters_by_name["limit"],
        "offset": filters_by_name["offset"],
        "has_more": (filters_by_name["offset"] + len(facility_summaries)) < total,
        "items": facility_summaries,
    }


async def _load_measures_grouped(
    session: Any,
    schema: str,
    facility_type: str,
    medicare_ccn: str,
    *,
    domain: str | None = None,
    condition: str | None = None,
    measure_id: str | None = None,
    performance_tier: str | None = None,
) -> dict[str, list[dict[str, Any]]]:
    clauses = ["facility_type = :ft", "medicare_ccn = :ccn"]
    params_by_name: dict[str, Any] = {"ft": facility_type, "ccn": medicare_ccn}
    if domain:
        clauses.append("measure_domain = :domain")
        params_by_name["domain"] = domain
    if condition:
        clauses.append("condition_group = :condition")
        params_by_name["condition"] = condition
    if measure_id:
        clauses.append("UPPER(measure_id) = :measure_id")
        params_by_name["measure_id"] = measure_id
    if performance_tier:
        clauses.append("performance_tier = :tier")
        params_by_name["tier"] = performance_tier
    measure_records = (
        (
            await session.execute(
                text(
                    f"SELECT * FROM {_qt(schema, 'cms_care_compare_measure')} "
                    f"WHERE {' AND '.join(clauses)} "
                    "ORDER BY measure_domain ASC, condition_group ASC NULLS LAST, measure_id ASC"
                ),
                params_by_name,
            )
        )
        .mappings()
        .all()
    )
    measures_by_domain: dict[str, list[dict[str, Any]]] = {}
    for measure_entry in measure_records:
        measures_by_domain.setdefault(str(measure_entry["measure_domain"]), []).append(
            _serialize_measure(measure_entry)
        )
    return measures_by_domain


def _parse_measure_filter_params(
    params: Mapping[str, str],
) -> tuple[str | None, str | None, str | None, str | None, str | None]:
    facility_type = (params.get("facility_type") or "").strip().lower() or None
    if facility_type and facility_type not in FACILITY_TYPES:
        raise CareCompareInvalidRequestError("facility_type is invalid")
    domain = (params.get("domain") or "").strip().lower() or None
    if domain and domain not in MEASURE_DOMAINS:
        raise CareCompareInvalidRequestError("domain is invalid")
    condition = (params.get("condition") or "").strip().lower() or None
    if condition and condition not in _CONDITION_GROUPS:
        raise CareCompareInvalidRequestError("condition is invalid")
    measure_id = (params.get("measure_id") or "").strip().upper() or None
    perf_tier = (params.get("performance_tier") or "").strip().lower() or None
    if perf_tier and perf_tier not in PERFORMANCE_TIERS:
        raise CareCompareInvalidRequestError("performance_tier is invalid")
    return (facility_type, domain, condition, measure_id, perf_tier)


async def get_care_compare_facility_detail(
    session: Any,
    raw_ccn: str,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Return full star ratings, rating details, clinical outcomes, NPIs, and hospital-price links for one CCN."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    ccn = normalize_ccn(raw_ccn)
    if not ccn:
        raise CareCompareInvalidRequestError("medicare_ccn is invalid")
    facility_type, domain, condition, measure_id, perf_tier = _parse_measure_filter_params(params)

    clauses = ["medicare_ccn = :ccn"]
    params_by_name: dict[str, Any] = {"ccn": ccn}
    if facility_type:
        clauses.append("facility_type = :ft")
        params_by_name["ft"] = facility_type
    facility_records = (
        (
            await session.execute(
                text(
                    f"SELECT * FROM {_qt(schema, 'cms_care_compare_facility')} "
                    f"WHERE {' AND '.join(clauses)} "
                    "ORDER BY CASE facility_type "
                    "WHEN 'hospital' THEN 0 WHEN 'asc' THEN 1 WHEN 'nursing_home' THEN 2 "
                    "WHEN 'home_health' THEN 3 ELSE 4 END"
                ),
                params_by_name,
            )
        )
        .mappings()
        .all()
    )
    if not facility_records:
        raise CareCompareNotFoundError("Care Compare facility not found")

    fac = facility_records[0]
    fac_type = str(fac["facility_type"])
    npis_by_fac, hp_by_fac = await _hydrate_links_for_facilities(session, schema, [(fac_type, ccn)])
    measures_by_domain = await _load_measures_grouped(
        session,
        schema,
        fac_type,
        ccn,
        domain=domain,
        condition=condition,
        measure_id=measure_id,
        performance_tier=perf_tier,
    )
    detail_by_field = _serialize_facility_summary(
        fac,
        linked_npis=npis_by_fac.get((fac_type, ccn), ()),
        hospital_prices=hp_by_fac.get((fac_type, ccn), ()),
    )
    detail_by_field["rating_details"] = dict(fac.get("rating_details") or {})
    detail_by_field["measures_by_domain"] = measures_by_domain
    if len(facility_records) > 1:
        detail_by_field["additional_facility_types"] = [str(entry["facility_type"]) for entry in facility_records[1:]]
    return detail_by_field


async def _serialize_npi_linked_facility(
    session: Any,
    schema: str,
    linked_entry: Mapping[str, Any],
    npis_by_fac: Mapping[tuple[str, str], list[dict[str, Any]]],
    hp_by_fac: Mapping[tuple[str, str], list[dict[str, Any]]],
    *,
    include_measures: bool,
    domain: str | None,
    condition: str | None,
) -> dict[str, Any]:
    fac_type, ccn = str(linked_entry["facility_type"]), str(linked_entry["medicare_ccn"])
    facility_summary = _serialize_facility_summary(
        linked_entry,
        linked_npis=npis_by_fac.get((fac_type, ccn), ()),
        hospital_prices=hp_by_fac.get((fac_type, ccn), ()),
    )
    facility_summary["rating_details"] = dict(linked_entry.get("rating_details") or {})
    facility_summary["npi_link"] = {
        "match_method": linked_entry["link_method"],
        "match_confidence": _num(linked_entry["link_confidence"]),
        "is_primary": bool(linked_entry["link_is_primary"]),
        "evidence": dict(linked_entry.get("link_evidence") or {}),
    }
    if include_measures:
        facility_summary["measures_by_domain"] = await _load_measures_grouped(
            session, schema, fac_type, ccn, domain=domain, condition=condition
        )
    return facility_summary


async def get_care_compare_by_npi(
    session: Any,
    raw_npi: str,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Return Care Compare ratings & clinical outcomes linked to a 10-digit NPI."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    npi_str = (raw_npi or "").strip()
    if not _NPI_RE.fullmatch(npi_str):
        raise CareCompareInvalidRequestError("npi must be a 10-digit number")
    facility_type, domain, condition, _measure_id, _perf_tier = _parse_measure_filter_params(params)
    include_measures = _parse_bool_param(params.get("include_measures"), "include_measures")
    include_measures = True if include_measures is None else include_measures

    clauses = ["l.npi = :npi"]
    params_by_name: dict[str, Any] = {"npi": int(npi_str)}
    if facility_type:
        clauses.append("l.facility_type = :ft")
        params_by_name["ft"] = facility_type
    sql = (
        f"SELECT f.*, l.match_method AS link_method, l.match_confidence AS link_confidence, "
        f"       l.is_primary AS link_is_primary, l.evidence AS link_evidence "
        f"FROM {_qt(schema, 'cms_care_compare_npi_link')} AS l "
        f"JOIN {_qt(schema, 'cms_care_compare_facility')} AS f "
        f"  ON f.facility_type = l.facility_type AND f.medicare_ccn = l.medicare_ccn "
        f"WHERE {' AND '.join(clauses)} "
        "ORDER BY l.is_primary DESC, l.match_confidence DESC, f.facility_type ASC, f.medicare_ccn ASC"
    )
    linked_records = (await session.execute(text(sql), params_by_name)).mappings().all()
    if not linked_records:
        raise CareCompareNotFoundError("No Care Compare facility linked to this NPI")

    fac_keys = [(str(entry["facility_type"]), str(entry["medicare_ccn"])) for entry in linked_records]
    npis_by_fac, hp_by_fac = await _hydrate_links_for_facilities(session, schema, fac_keys)
    facilities = [
        await _serialize_npi_linked_facility(
            session,
            schema,
            linked_entry,
            npis_by_fac,
            hp_by_fac,
            include_measures=include_measures,
            domain=domain,
            condition=condition,
        )
        for linked_entry in linked_records
    ]
    return {"npi": npi_str, "facility_count": len(facilities), "facilities": facilities}


def _serialize_measure_catalog_entry(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "facility_type": entry["facility_type"],
        "measure_domain": entry["measure_domain"],
        "measure_id": entry["measure_id"],
        "measure_name": entry["measure_name"],
        "condition_group": entry["condition_group"],
        "facilities_reporting": int(entry["facilities_reporting"] or 0),
        "better_count": int(entry["better_count"] or 0),
        "same_count": int(entry["same_count"] or 0),
        "worse_count": int(entry["worse_count"] or 0),
        "latest_end_date": _iso(entry.get("latest_end_date")),
    }


async def list_care_compare_measures(
    session: Any,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Return a discoverable catalog of Care Compare clinical quality measures with national tier counts."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    facility_type, domain, condition, _measure_id, _perf_tier = _parse_measure_filter_params(params)
    search_text = (params.get("q") or "").strip()
    if len(search_text) > 128:
        raise CareCompareInvalidRequestError("q exceeds maximum length")
    limit = _parse_int_bound(params.get("limit"), default=50, minimum=1, maximum=200, name="limit")

    clauses: list[str] = []
    params_by_name: dict[str, Any] = {"limit": limit}
    for key, val, clause in (
        ("ft", facility_type, "facility_type = :ft"),
        ("domain", domain, "measure_domain = :domain"),
        ("condition", condition, "condition_group = :condition"),
    ):
        if val:
            clauses.append(clause)
            params_by_name[key] = val
    if search_text:
        clauses.append("(measure_id ILIKE :q_like OR measure_name ILIKE :q_like)")
        params_by_name["q_like"] = f"%{search_text}%"

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        f"SELECT facility_type, measure_domain, measure_id, MAX(measure_name) AS measure_name, "
        f"       MAX(condition_group) AS condition_group, COUNT(*) AS facilities_reporting, "
        f"       COUNT(*) FILTER (WHERE performance_tier = 'better') AS better_count, "
        f"       COUNT(*) FILTER (WHERE performance_tier = 'same') AS same_count, "
        f"       COUNT(*) FILTER (WHERE performance_tier = 'worse') AS worse_count, "
        f"       MAX(end_date) AS latest_end_date "
        f"FROM {_qt(schema, 'cms_care_compare_measure')} {where_sql} "
        "GROUP BY facility_type, measure_domain, measure_id "
        "ORDER BY facility_type ASC, measure_domain ASC, measure_id ASC LIMIT :limit"
    )
    measure_records = (await session.execute(text(sql), params_by_name)).mappings().all()
    return {
        "count": len(measure_records),
        "items": [_serialize_measure_catalog_entry(entry) for entry in measure_records],
    }


async def get_hospital_price_facility_quality(
    session: Any,
    hospital_id: str,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Return the full CMS Care Compare scorecard for one hospital_price hospital_id."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    if not _HOSPITAL_ID_RE.fullmatch(hospital_id or ""):
        raise CareCompareNotFoundError("hospital_id is invalid")

    group_ids = list(hospital_hpt_group_ids(hospital_id) or (hospital_id,))
    link_records = (
        (
            await session.execute(
                text(
                    f"SELECT hospital_id, medicare_ccn, facility_type, match_method, "
                    f"       match_confidence, is_primary, matched_npi, evidence "
                    f"FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} "
                    "WHERE hospital_id = ANY(CAST(:hids AS varchar[])) "
                    "ORDER BY (hospital_id = :requested) DESC, is_primary DESC, match_confidence DESC"
                ),
                {"hids": group_ids, "requested": hospital_id},
            )
        )
        .mappings()
        .all()
    )
    if not link_records:
        raise CareCompareNotFoundError("No CMS Care Compare rating linked to this hospital")

    link = link_records[0]
    detail = await get_care_compare_facility_detail(
        session,
        str(link["medicare_ccn"]),
        {**dict(params), "facility_type": str(link["facility_type"])},
    )
    detail["hospital_price_link"] = {
        "requested_hospital_id": hospital_id,
        "matched_hospital_id": str(link["hospital_id"]),
        "match_method": link["match_method"],
        "match_confidence": _num(link["match_confidence"]),
        "matched_npi": str(link["matched_npi"]).zfill(10) if link.get("matched_npi") else None,
        "evidence": dict(link.get("evidence") or {}),
    }
    return detail


async def fetch_compact_quality_by_hospital_ids(
    session: Any,
    hospital_ids: Sequence[str],
) -> dict[str, dict[str, Any]]:
    """Batch-hydrate compact Care Compare star summaries for /hospital-prices/facilities?include_quality=true."""
    if not hospital_ids:
        return {}
    schema = _db_schema()
    if not (
        await _has_table(session, schema, "cms_care_compare_hospital_price_link")
        and await _has_table(session, schema, "cms_care_compare_facility")
    ):
        return {}
    quality_records = (
        (
            await session.execute(
                text(
                    f"SELECT DISTINCT ON (l.hospital_id) "
                    f"       l.hospital_id, l.medicare_ccn, l.match_method, l.match_confidence, "
                    f"       f.overall_star_rating, f.patient_experience_star_rating, "
                    f"       f.measures_total, f.measures_better, f.measures_same, f.measures_worse, "
                    f"       f.facility_subtype, f.ownership_type, f.emergency_services "
                    f"FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} AS l "
                    f"JOIN {_qt(schema, 'cms_care_compare_facility')} AS f "
                    f"  ON f.facility_type = l.facility_type AND f.medicare_ccn = l.medicare_ccn "
                    "WHERE l.hospital_id = ANY(CAST(:hids AS varchar[])) "
                    "ORDER BY l.hospital_id, l.is_primary DESC, l.match_confidence DESC"
                ),
                {"hids": sorted(set(hospital_ids))},
            )
        )
        .mappings()
        .all()
    )
    return {
        str(entry["hospital_id"]): {
            "medicare_ccn": entry["medicare_ccn"],
            "match_method": entry["match_method"],
            "match_confidence": _num(entry["match_confidence"]),
            "overall_star_rating": _num(entry.get("overall_star_rating")),
            "patient_experience_star_rating": _num(entry.get("patient_experience_star_rating")),
            "measures_total": int(entry.get("measures_total") or 0),
            "measures_better": int(entry.get("measures_better") or 0),
            "measures_same": int(entry.get("measures_same") or 0),
            "measures_worse": int(entry.get("measures_worse") or 0),
            "hospital_type": entry.get("facility_subtype"),
            "ownership_type": entry.get("ownership_type"),
            "emergency_services": entry.get("emergency_services"),
        }
        for entry in quality_records
    }


def _extract_standard_charge_summary(
    decoded_services: Sequence[Mapping[str, Any]],
) -> dict[str, float | None] | None:
    """Summarize gross, discounted cash, and min/max negotiated charges from decoded hospital service items."""
    gross_vals: list[float] = []
    cash_vals: list[float] = []
    min_vals: list[float] = []
    max_vals: list[float] = []
    for svc in decoded_services:
        for chg in svc.get("charges") or ():
            for key, bucket in (
                ("gross_charge", gross_vals),
                ("discounted_cash", cash_vals),
                ("minimum", min_vals),
                ("maximum", max_vals),
            ):
                raw = chg.get(key)
                if raw is None:
                    continue
                try:
                    val = float(raw)
                except TypeError, ValueError:
                    continue
                if 0 < val <= 1_000_000:
                    bucket.append(val)
    if not (gross_vals or cash_vals or min_vals or max_vals):
        return None
    return {
        "gross_charge": round(statistics.median(gross_vals), 2) if gross_vals else None,
        "discounted_cash": round(statistics.median(cash_vals), 2) if cash_vals else None,
        "min_negotiated": round(statistics.median(min_vals), 2) if min_vals else None,
        "max_negotiated": round(statistics.median(max_vals), 2) if max_vals else None,
    }


def _selector_page_refs(decoded: Mapping[str, Any], max_refs: int) -> list[int]:
    """Validate and extract bounded charge keys from one decoded selector page."""
    if not decoded.get("found"):
        return []
    refs = decoded.get("refs")
    if not isinstance(refs, (list, tuple)):
        return []
    return [
        int(ref_id)
        for ref_id in refs[:max_refs]
        if isinstance(ref_id, int) and not isinstance(ref_id, bool) and ref_id >= 0
    ]


async def _find_charge_keys_for_code(
    session: Any, schema: str, version_id: str, code_type: str, code: str
) -> list[int]:
    """Resolve up to 64 charge keys for one (version_id, code_type, code) from packed data blocks."""
    key_sha256 = bytes(_NATIVE.hospital_price_selector_sha256("code", code_type, code))
    packed_root = _qt(schema, "hospital_price_packed_root")
    data_block = _qt(schema, "hospital_price_data_block")
    sel_records = (
        (
            await session.execute(
                text(
                    f"WITH selector_format AS ("
                    f"  SELECT format_version FROM {packed_root} WHERE version_id = :vid"
                    f"), predecessor AS ("
                    f"  SELECT block.logical_first, block.parent_sha256, root.format_version "
                    f"  FROM {data_block} AS block "
                    f"  CROSS JOIN selector_format AS root "
                    f"  WHERE block.version_id = :vid AND block.block_kind = 3 "
                    f"    AND ((root.format_version = 1 AND block.key_sha256 = :k) "
                    f"      OR (root.format_version = 2 AND block.key_sha256 <= :k)) "
                    f"  ORDER BY block.key_sha256 DESC, block.logical_first ASC LIMIT 1"
                    f"), key_owner AS ("
                    f"  SELECT logical_first FROM predecessor "
                    f"  WHERE format_version = 1 OR parent_sha256 >= :k"
                    f") "
                    f"SELECT block.payload, block.page_index, block.page_count "
                    f"FROM {data_block} AS block "
                    f"JOIN key_owner AS owner USING (logical_first) "
                    f"WHERE block.version_id = :vid AND block.block_kind = 3 "
                    f"ORDER BY block.secondary_first ASC LIMIT 4"
                ),
                {"vid": version_id, "k": key_sha256},
            )
        )
        .mappings()
        .all()
    )
    charge_keys: list[int] = []
    for sel_entry in sel_records:
        remaining = 64 - len(charge_keys)
        if remaining <= 0:
            break
        decoded = await asyncio.to_thread(
            _NATIVE.hospital_price_decode_selector_page,
            bytes(sel_entry["payload"]),
            "code",
            code_type,
            code,
            [(0, 1 << 32)],
            remaining,
        )
        charge_keys.extend(_selector_page_refs(decoded, remaining))
    return sorted(set(charge_keys))[:64]


def _has_matching_service_code(service_entry: Mapping[str, Any], code_type: str, code: str) -> bool:
    """Confirm a decoded service entry carries the requested (code_type, code) pair."""
    return any(
        isinstance(item, Mapping) and item.get("code_type") == code_type and item.get("code") == code
        for item in (service_entry.get("codes") or ())
    )


async def _decode_compare_service_block(
    block_entry: Mapping[str, Any],
    charge_key_set: set[int],
) -> list[Mapping[str, Any]]:
    """Decode matching charges from one packed service block using selective decoding when available."""
    payload = bytes(block_entry["payload"])
    if hasattr(_NATIVE, "hospital_price_decode_selected_service_block"):
        bounds = (
            int(block_entry["logical_first"]),
            int(block_entry["logical_count"]),
            int(block_entry["secondary_first"]),
            int(block_entry["secondary_count"]),
        )
        selected = await asyncio.to_thread(
            _NATIVE.hospital_price_decode_selected_service_block,
            payload,
            bounds,
            sorted(charge_key_set),
        )
        return list(selected or ())
    decoded_all = await asyncio.to_thread(_NATIVE.hospital_price_decode_service_block, payload)
    return [
        {
            **service_entry,
            "charges": [chg for chg in (service_entry.get("charges") or ()) if chg.get("charge_key") in charge_key_set],
        }
        for service_entry in (decoded_all or ())
    ]


async def _read_version_code_prices(
    session: Any,
    schema: str,
    version_id: str,
    code_type: str,
    code: str,
) -> dict[str, float | None] | None:
    """Decode matching standard charge summary for one (version_id, code_type, code) from packed blocks."""
    if _NATIVE is None or not hasattr(_NATIVE, "hospital_price_selector_sha256"):
        return None
    charge_keys = await _find_charge_keys_for_code(session, schema, version_id, code_type, code)
    if not charge_keys:
        return None
    data_block = _qt(schema, "hospital_price_data_block")
    block_records = (
        (
            await session.execute(
                text(
                    f"WITH selected AS ("
                    f"  SELECT DISTINCT block.block_ordinal "
                    f"  FROM unnest(CAST(:charge_keys AS bigint[])) AS wanted(charge_key) "
                    f"  CROSS JOIN LATERAL ("
                    f"    SELECT candidate.block_ordinal, candidate.secondary_first, candidate.secondary_count "
                    f"    FROM {data_block} AS candidate "
                    f"    WHERE candidate.version_id = :vid AND candidate.block_kind = 1 "
                    f"      AND candidate.secondary_first <= wanted.charge_key "
                    f"    ORDER BY candidate.secondary_first DESC LIMIT 1"
                    f"  ) AS block "
                    f"  WHERE wanted.charge_key < block.secondary_first + block.secondary_count"
                    f") "
                    f"SELECT block.block_ordinal, block.logical_first, block.logical_count, "
                    f"       block.secondary_first, block.secondary_count, block.payload "
                    f"FROM selected "
                    f"JOIN {data_block} AS block "
                    f"  ON block.version_id = :vid AND block.block_kind = 1 "
                    f" AND block.block_ordinal = selected.block_ordinal "
                    f"ORDER BY block.block_ordinal ASC"
                ),
                {"vid": version_id, "charge_keys": charge_keys},
            )
        )
        .mappings()
        .all()
    )
    matched_services: list[Mapping[str, Any]] = []
    charge_key_set = set(charge_keys)
    for block_entry in block_records:
        decoded_services = await _decode_compare_service_block(block_entry, charge_key_set)
        for service_entry in decoded_services:
            if service_entry.get("charges") and _has_matching_service_code(service_entry, code_type, code):
                matched_services.append(service_entry)
    return _extract_standard_charge_summary(matched_services)


def _parse_compare_params(params: Mapping[str, str]) -> dict[str, Any]:
    code_type = (params.get("code_type") or "CPT").strip().upper()
    if code_type not in _CODE_TYPES:
        raise CareCompareInvalidRequestError("code_type is invalid")
    code = (params.get("code") or "").strip().upper()
    if not code or len(code) > 32:
        raise CareCompareInvalidRequestError("code is required")
    state = (params.get("state") or "").strip().upper() or None
    if state and not _STATE_RE.fullmatch(state):
        raise CareCompareInvalidRequestError("state must be a 2-letter code")
    zip5 = (params.get("zip") or "").strip() or None
    if zip5 and not _ZIP5_RE.fullmatch(zip5):
        raise CareCompareInvalidRequestError("zip must be a 5-digit ZIP code")
    condition = (params.get("condition") or "").strip().lower() or _PROCEDURE_CONDITION_HINTS.get((code_type, code))
    if condition and condition not in _CONDITION_GROUPS:
        raise CareCompareInvalidRequestError("condition is invalid")
    raw_sort = (params.get("sort") or "value").strip().lower()
    sort = _COMPARE_SORT_ALIASES.get(raw_sort, raw_sort)
    if sort not in _COMPARE_SORTS:
        raise CareCompareInvalidRequestError("sort is invalid")
    return {
        "code_type": code_type,
        "code": code,
        "state": state,
        "zip5": zip5,
        "min_stars": _parse_star_bound(params.get("min_stars"), "min_stars"),
        "condition": condition,
        "sort": sort,
        "limit": _parse_int_bound(params.get("limit"), default=20, minimum=1, maximum=50, name="limit"),
    }


def _compare_selector_exists_sql(schema: str) -> str:
    """Build correlated EXISTS predicate matching packed code selector blocks for format versions 1 and 2."""
    packed_root = _qt(schema, "hospital_price_packed_root")
    data_block = _qt(schema, "hospital_price_data_block")
    return (
        f"WHERE EXISTS ("
        f"  SELECT 1 FROM {packed_root} AS pr "
        f"  CROSS JOIN LATERAL ("
        f"    SELECT sp.parent_sha256 FROM {data_block} AS sp "
        f"    WHERE sp.version_id = pr.version_id AND sp.block_kind = 3 "
        f"      AND ((pr.format_version = 1 AND sp.key_sha256 = :selector_key) "
        f"        OR (pr.format_version = 2 AND sp.key_sha256 <= :selector_key)) "
        f"    ORDER BY sp.key_sha256 DESC, sp.logical_first ASC LIMIT 1"
        f"  ) AS pred "
        f"  WHERE pr.version_id = ol.version_id "
        f"    AND (pr.format_version = 1 OR pred.parent_sha256 >= :selector_key)"
        f") "
    )


async def _load_compare_outcomes(
    session: Any,
    schema: str,
    ccns: Sequence[str],
    condition: str | None,
) -> dict[str, list[dict[str, Any]]]:
    """Load condition-scoped hospital outcome measures for compare candidates."""
    outcomes_by_ccn: dict[str, list[dict[str, Any]]] = {}
    if not (ccns and condition):
        return outcomes_by_ccn
    measure_records = (
        (
            await session.execute(
                text(
                    f"SELECT * FROM {_qt(schema, 'cms_care_compare_measure')} "
                    "WHERE facility_type = 'hospital' AND medicare_ccn = ANY(CAST(:ccns AS varchar[])) "
                    "  AND condition_group = :condition ORDER BY measure_domain, measure_id"
                ),
                {"ccns": list(ccns), "condition": condition},
            )
        )
        .mappings()
        .all()
    )
    for measure_entry in measure_records:
        outcomes_by_ccn.setdefault(str(measure_entry["medicare_ccn"]), []).append(_serialize_measure(measure_entry))
    return outcomes_by_ccn


async def _load_compare_candidates_and_outcomes(
    session: Any,
    schema: str,
    query_by_name: Mapping[str, Any],
) -> tuple[Sequence[Mapping[str, Any]], dict[str, list[dict[str, Any]]]]:
    """Select bounded hospital candidates with packed code selector matches and load relevant outcomes."""
    clauses = ["f.facility_type = 'hospital'", "c.version_id IS NOT NULL"]
    params_by_name: dict[str, Any] = {"max_candidates": min(200, max(int(query_by_name["limit"]) * 4, 80))}
    for key, clause in (
        ("state", "f.state = :state"),
        ("zip5", "f.zip_code = :zip5"),
        ("min_stars", "f.overall_star_rating >= :min_stars"),
    ):
        if query_by_name[key] is not None:
            clauses.append(clause)
            params_by_name[key] = query_by_name[key]
    selector_where = ""
    if _NATIVE is not None and hasattr(_NATIVE, "hospital_price_selector_sha256"):
        params_by_name["selector_key"] = bytes(
            _NATIVE.hospital_price_selector_sha256("code", query_by_name["code_type"], query_by_name["code"])
        )
        selector_where = _compare_selector_exists_sql(schema)
    sql = (
        f"WITH ordered_links AS MATERIALIZED ("
        f"  SELECT f.*, l.hospital_id, l.match_method, l.match_confidence, l.is_primary, "
        f"         c.version_id, c.service_count, c.charge_count, c.payer_charge_count, c.last_success_at "
        f"  FROM {_qt(schema, 'cms_care_compare_hospital_price_link')} AS l "
        f"  JOIN {_qt(schema, 'cms_care_compare_facility')} AS f "
        f"    ON f.facility_type = l.facility_type AND f.medicare_ccn = l.medicare_ccn "
        f"  JOIN {_qt(schema, 'hospital_price_current')} AS c ON c.hospital_id = l.hospital_id "
        f"  WHERE {' AND '.join(clauses)} "
        f"  ORDER BY f.overall_star_rating DESC NULLS LAST, f.medicare_ccn ASC, "
        f"           l.is_primary DESC, l.match_confidence DESC, c.last_success_at DESC NULLS LAST"
        f") "
        f"SELECT DISTINCT ON (ol.overall_star_rating, ol.medicare_ccn) ol.* "
        f"FROM ordered_links AS ol "
        f"{selector_where}"
        f"ORDER BY ol.overall_star_rating DESC NULLS LAST, ol.medicare_ccn ASC, "
        f"         ol.is_primary DESC, ol.match_confidence DESC, ol.last_success_at DESC NULLS LAST "
        f"LIMIT :max_candidates"
    )
    candidates = (await session.execute(text(sql), params_by_name)).mappings().all()
    outcomes_by_ccn = await _load_compare_outcomes(
        session, schema, [str(cand["medicare_ccn"]) for cand in candidates], query_by_name["condition"]
    )
    return (candidates, outcomes_by_ccn)


def _sort_compared_entries(compared_entries: list[dict[str, Any]], sort: str) -> None:
    if sort == "cash_price_asc":
        compared_entries.sort(key=lambda entry: (entry["_sort_cash"], -entry["_sort_stars"], entry["facility_name"]))
    elif sort == "min_negotiated_asc":
        compared_entries.sort(key=lambda entry: (entry["_sort_min_neg"], -entry["_sort_stars"], entry["facility_name"]))
    elif sort == "stars_desc":
        compared_entries.sort(key=lambda entry: (-entry["_sort_stars"], entry["_sort_cash"], entry["facility_name"]))
    else:
        compared_entries.sort(
            key=lambda entry: (
                -(entry["_sort_stars"] if entry["_sort_stars"] > 0 else 0.0),
                entry["_sort_cash"],
                entry["_sort_min_neg"],
                entry["facility_name"],
            )
        )


def _build_compared_entry(
    cand: Mapping[str, Any],
    price_summary: Mapping[str, float | None],
    outcomes: Sequence[dict[str, Any]],
    code_type: str,
    code: str,
) -> dict[str, Any]:
    ccn = str(cand["medicare_ccn"])
    hid = str(cand["hospital_id"])
    stars = _num(cand.get("overall_star_rating"))
    cash = price_summary.get("discounted_cash")
    min_neg = price_summary.get("min_negotiated")
    return {
        "hospital_id": hid,
        "medicare_ccn": ccn,
        "facility_name": cand["facility_name"],
        "city": cand.get("city"),
        "state": cand.get("state"),
        "zip_code": cand.get("zip_code"),
        "star_ratings": _serialize_star_ratings(cand),
        "outcomes_summary": {
            "measures_total": int(cand.get("measures_total") or 0),
            "measures_better": int(cand.get("measures_better") or 0),
            "measures_same": int(cand.get("measures_same") or 0),
            "measures_worse": int(cand.get("measures_worse") or 0),
        },
        "relevant_outcomes": list(outcomes),
        "prices": dict(price_summary),
        "match": {"method": cand["match_method"], "confidence": _num(cand["match_confidence"])},
        "prices_endpoint": f"/api/v1/hospital-prices/facilities/{hid}/prices?code_type={code_type}&code={code}",
        "_sort_stars": stars if stars is not None else -1.0,
        "_sort_cash": cash if cash is not None else float("inf"),
        "_sort_min_neg": min_neg if min_neg is not None else float("inf"),
    }


def _build_compare_response(
    query_by_name: Mapping[str, Any],
    candidates_count: int,
    compared_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    _sort_compared_entries(compared_entries, query_by_name["sort"])
    sliced_entries = compared_entries[: query_by_name["limit"]]
    cash_values = [
        entry["prices"]["discounted_cash"]
        for entry in sliced_entries
        if entry["prices"].get("discounted_cash") is not None
    ]
    star_values = [
        entry["star_ratings"]["overall"] for entry in sliced_entries if entry["star_ratings"].get("overall") is not None
    ]
    for entry in sliced_entries:
        entry.pop("_sort_stars", None)
        entry.pop("_sort_cash", None)
        entry.pop("_sort_min_neg", None)
    return {
        "query": {
            "code_type": query_by_name["code_type"],
            "code": query_by_name["code"],
            "condition": query_by_name["condition"],
            "state": query_by_name["state"],
            "zip": query_by_name["zip5"],
            "min_stars": query_by_name["min_stars"],
            "sort": query_by_name["sort"],
            "limit": query_by_name["limit"],
        },
        "summary": {
            "hospitals_evaluated": candidates_count,
            "hospitals_with_prices": len(compared_entries),
            "returned": len(sliced_entries),
            "median_discounted_cash": round(statistics.median(cash_values), 2) if cash_values else None,
            "median_overall_stars": round(statistics.median(star_values), 2) if star_values else None,
        },
        "items": sliced_entries,
    }


async def compare_hospital_prices_and_quality(
    session: Any,
    params: Mapping[str, str],
) -> dict[str, Any]:
    """Compare hospital standard charges side-by-side with CMS star ratings and relevant clinical outcomes."""
    schema = _db_schema()
    await _require_care_compare_tables(session, schema)
    query_by_name = _parse_compare_params(params)
    if not (
        await _has_table(session, schema, "cms_care_compare_hospital_price_link")
        and await _has_table(session, schema, "hospital_price_current")
        and await _has_table(session, schema, "hospital_price_packed_root")
        and await _has_table(session, schema, "hospital_price_data_block")
    ):
        raise CareCompareUnavailableError("Hospital price linkage tables are unavailable")

    candidates, outcomes_by_ccn = await _load_compare_candidates_and_outcomes(session, schema, query_by_name)
    compared_entries: list[dict[str, Any]] = []
    for cand in candidates:
        try:
            price_summary = await _read_version_code_prices(
                session, schema, str(cand["version_id"]), query_by_name["code_type"], query_by_name["code"]
            )
        except ValueError, RuntimeError:
            continue
        if price_summary is None:
            continue
        compared_entries.append(
            _build_compared_entry(
                cand,
                price_summary,
                outcomes_by_ccn.get(str(cand["medicare_ccn"]), ()),
                query_by_name["code_type"],
                query_by_name["code"],
            )
        )
    return _build_compare_response(query_by_name, len(candidates), compared_entries)
