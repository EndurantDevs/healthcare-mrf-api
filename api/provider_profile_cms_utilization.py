# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Project CMS Doctors & Clinicians procedure utilization (n0yb-util) for one clinician."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from db.models import db
from process.entity_address_cutover_contract import postgres_sqlstate
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION

SOURCE_KEY = "cms-doctors-utilization"
SOURCE_KIND = "cms_doctors_utilization"
PUBLIC_MEASURE_TABLE = "pricing_cms_public_measure"
UTILIZATION_LIMIT = 50
UTILIZATION_WINDOW = "12_month_medicare_ffs_and_ma_lookback_with_3_month_lag"
IMPORTANT_CONTEXT = (
    "CMS Medicare Doctors & Clinicians procedure utilization counts and national percentiles reflect a "
    "12-month Medicare fee-for-service and Medicare Advantage lookback window with a 3-month claims lag. "
    "Counts below 11 are suppressed literally as '1-10' without a percentile, and missing percentiles are "
    "unknown rather than zero. Medicare utilization does not measure total clinical volume or board certification."
)
_MISSING_RELATION_STATES = frozenset({"42P01", "3F000", "42501"})
_EXACT_INT_RE = re.compile(r"^[0-9]+$")
_RANGE_COUNT_RE = re.compile(r"^([0-9]+)\s*-\s*([0-9]+)$")
_SCIENTIFIC_COUNT_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+$")

_UTILIZATION_SQL = """
WITH latest AS (
  SELECT max(year) AS max_year
    FROM {table}
   WHERE entity_type = 'util'
     AND entity_id = CAST(:npi AS text)
)
SELECT m.year, m.measure_cd, m.count_display, m.prf_rate, m.source, m.updated_at
  FROM {table} m
  JOIN latest ON m.year = latest.max_year
 WHERE m.entity_type = 'util'
   AND m.entity_id = CAST(:npi AS text)
 ORDER BY m.measure_cd
 LIMIT :limit
"""


def _runtime_schema() -> str:
    from db.models import PricingCmsPublicMeasure

    schema = PricingCmsPublicMeasure.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    return schema


async def read_cms_utilization_rows(session: Any, npi: int, schema: str) -> Sequence[Mapping[str, Any]]:
    """Run a bounded PK-indexed read of the latest CMS utilization rows for one NPI."""
    table = f"{schema}.{PUBLIC_MEASURE_TABLE}"
    statement = text(_UTILIZATION_SQL.format(table=table))
    query_result = await session.execute(statement, {"npi": npi, "limit": UTILIZATION_LIMIT})
    return query_result.mappings().all()


async def fetch_cms_utilization_projection(npi: int) -> dict[str, Any] | None:
    """Return CMS procedure utilization facts for one clinician, or None when unavailable."""
    schema = _runtime_schema()
    try:
        async with db.transaction() as session:
            utilization_rows = await read_cms_utilization_rows(session, npi, schema)
    except DBAPIError as error:
        if postgres_sqlstate(error) not in _MISSING_RELATION_STATES:
            raise
        return None
    return cms_utilization_projection(npi, utilization_rows)


def _ordinal_percentile(percentile_value: int | float) -> str:
    if isinstance(percentile_value, float) and not percentile_value.is_integer():
        return f"{percentile_value:g}th"
    number = int(percentile_value)
    if 11 <= (number % 100) <= 13:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(number % 10, "th")
    return f"{number}{suffix}"


def _parse_percentile(raw_rate: Any) -> int | float | None:
    if raw_rate is None or isinstance(raw_rate, bool):
        return None
    try:
        numeric = float(raw_rate)
    except TypeError, ValueError:
        return None
    if not math.isfinite(numeric) or numeric < 0.0 or numeric > 100.0:
        return None
    return int(numeric) if numeric.is_integer() else round(numeric, 2)


def _parse_scientific_approx(cleaned: str) -> int | None:
    try:
        approx_val = Decimal(cleaned)
    except InvalidOperation, ValueError:
        return None
    if approx_val.is_finite() and approx_val >= 0:
        return int(approx_val)
    return None


def parse_cms_utilization_count(raw_count: Any) -> tuple[dict[str, Any], list[str]]:
    """Parse CMS procedure count without fabricating exact integers from suppressed or rounded strings."""
    cleaned = str(raw_count or "").strip()
    if not cleaned:
        return {"precision": "not_reported"}, []
    range_match = _RANGE_COUNT_RE.fullmatch(cleaned)
    if range_match is not None:
        lower = int(range_match.group(1))
        upper = int(range_match.group(2))
        if lower <= upper:
            return (
                {
                    "count_display": cleaned,
                    "count_min": lower,
                    "count_max": upper,
                    "precision": "suppressed_range",
                },
                ["cms_low_volume_suppressed"],
            )
    if _EXACT_INT_RE.fullmatch(cleaned):
        return (
            {
                "count_display": cleaned,
                "count_exact": int(cleaned),
                "precision": "exact",
            },
            [],
        )
    if _SCIENTIFIC_COUNT_RE.fullmatch(cleaned):
        sci_fields_by_name: dict[str, Any] = {
            "count_display": cleaned,
            "is_scientific_approx": True,
            "precision": "scientific_rounded",
        }
        approx_count = _parse_scientific_approx(cleaned)
        if approx_count is not None:
            sci_fields_by_name["count_approx"] = approx_count
        return sci_fields_by_name, ["cms_scientific_count_notation"]
    return (
        {
            "count_display": cleaned,
            "precision": "unparsed",
        },
        ["cms_count_unparsed"],
    )


def _utilization_display(
    procedure_category: str,
    count_fields_by_name: Mapping[str, Any],
    national_percentile: int | float | None,
) -> str:
    count_display = str(count_fields_by_name.get("count_display") or "").strip()
    precision = count_fields_by_name.get("precision")
    if count_display and precision == "suppressed_range":
        summary = f"{procedure_category}: {count_display} Medicare procedures (suppressed low volume)"
    elif count_display:
        summary = f"{procedure_category}: {count_display} Medicare procedures"
    else:
        summary = f"{procedure_category}: Medicare procedure activity reported"
    if national_percentile is not None:
        return f"{summary} ({_ordinal_percentile(national_percentile)} national percentile)"
    return summary


def _utilization_item_and_evidence(
    measure_row: Mapping[str, Any],
    year: int,
    source_tag: str,
    published_at: str | None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    procedure_category = str(measure_row.get("measure_cd") or "").strip()
    if not procedure_category:
        return None
    count_fields_by_name, quality_flags = parse_cms_utilization_count(measure_row.get("count_display"))
    national_percentile = _parse_percentile(measure_row.get("prf_rate"))
    category_digest = hashlib.sha256(procedure_category.encode("utf-8")).hexdigest()[:16]
    record_id = f"{SOURCE_KEY}:{year}:{category_digest}"
    value_by_field: dict[str, Any] = {
        "procedure_category": procedure_category,
        **count_fields_by_name,
        "utilization_period": {
            "window": UTILIZATION_WINDOW,
            "reporting_year": year,
        },
        "dataset_id": source_tag,
    }
    if national_percentile is not None:
        value_by_field["national_percentile"] = national_percentile
    assertion_by_field = {
        "source_kind": SOURCE_KIND,
        "assertion_type": "cms_reported",
        "verification_status": "not_independently_verified",
        "quality_flags": quality_flags,
    }
    profile_item_by_field = {
        "type": "cms_procedure_utilization",
        "display": _utilization_display(procedure_category, count_fields_by_name, national_percentile),
        "value": value_by_field,
        "source_record_id": record_id,
        "source_record_ids": [record_id],
        "source_kinds": [SOURCE_KIND],
        "assertion_type": assertion_by_field["assertion_type"],
        "verification_status": assertion_by_field["verification_status"],
        "assertions": [assertion_by_field],
        "assertion_count": 1,
        "quality_flags": quality_flags,
        "sensitive": False,
        "public_default": True,
    }
    evidence_by_field = {
        "source_record_id": record_id,
        "source_key": SOURCE_KEY,
        "dataset_id": source_tag,
        "procedure_category": procedure_category,
        "count_display": measure_row.get("count_display"),
        "national_percentile": national_percentile,
        "year": year,
        "published_at": published_at,
        "quality_flags": quality_flags,
    }
    return profile_item_by_field, evidence_by_field


def cms_utilization_projection(
    npi: int,
    utilization_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Shape CMS n0yb-util rows into an additional provider profile projection."""
    if not utilization_rows:
        return None
    year = int(utilization_rows[0]["year"])
    source_tag = str(utilization_rows[0].get("source") or "cms_n0yb-util")
    updated_timestamps = [
        measure_row["updated_at"] for measure_row in utilization_rows if measure_row.get("updated_at") is not None
    ]
    published_at = max(updated_timestamps).isoformat() if updated_timestamps else None
    generation_id = f"{source_tag}:{year}"
    profile_items: list[dict[str, Any]] = []
    evidence_records: list[dict[str, Any]] = []
    for measure_row in utilization_rows:
        built_pair = _utilization_item_and_evidence(measure_row, year, source_tag, published_at)
        if built_pair is None:
            continue
        profile_item_by_field, evidence_by_field = built_pair
        profile_items.append(profile_item_by_field)
        evidence_records.append(evidence_by_field)
    if not profile_items:
        return None
    return {
        "generation_id": generation_id,
        "categories": {"services": {"availability": "available", "items": profile_items}},
        "important_context": IMPORTANT_CONTEXT,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": SOURCE_KIND,
            "name": "CMS Doctors & Clinicians Procedure Utilization",
            "agency": "Centers for Medicare & Medicaid Services",
            "jurisdiction": "US",
            "dataset_id": source_tag,
            "year": year,
            "published_at": published_at,
        },
        "evidence": {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "npi": npi,
            "generation_id": generation_id,
            "records": evidence_records,
        },
    }
