# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Read CMS Medicare facility affiliations for one clinician from the published quality table."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from db.models import db
from process.entity_address_cutover_contract import postgres_sqlstate
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION

SOURCE_KEY = "cms-facility-affiliation"
SOURCE_KIND = "cms_facility_affiliation"
FACILITY_AFFILIATION_TABLE = "pricing_provider_facility_affiliation"
AFFILIATION_LIMIT = 50
_MISSING_RELATION_STATES = frozenset({"42P01", "3F000", "42501"})

_FACILITY_AFFILIATION_SQL = """
WITH latest AS (
  SELECT max(year) AS max_year
    FROM {table}
   WHERE npi = :npi
)
SELECT a.year, a.medicare_ccn, a.facility_type, a.affiliation_rank,
       a.facility_name, a.city, a.state, a.overall_star_rating,
       a.source, a.updated_at
  FROM {table} a
  JOIN latest ON a.year = latest.max_year
 WHERE a.npi = :npi
 ORDER BY a.affiliation_rank, a.medicare_ccn, a.facility_type
 LIMIT :limit
"""


def _runtime_schema() -> str:
    from db.models import CMSDoctorEducation

    schema = CMSDoctorEducation.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    return schema


async def read_cms_facility_affiliations(session: Any, npi: int, schema: str) -> Sequence[Mapping[str, Any]]:
    """Bounded PK-indexed read of the latest year's CMS facility affiliations for one NPI."""
    table = f"{schema}.{FACILITY_AFFILIATION_TABLE}"
    statement = text(_FACILITY_AFFILIATION_SQL.format(table=table))
    query_result = await session.execute(statement, {"npi": npi, "limit": AFFILIATION_LIMIT})
    return query_result.mappings().all()


async def fetch_cms_facility_affiliation_projection(npi: int) -> dict[str, Any] | None:
    """Return CMS hospital/facility affiliation facts, or None when unavailable."""
    schema = _runtime_schema()
    try:
        async with db.transaction() as session:
            affiliation_rows = await read_cms_facility_affiliations(session, npi, schema)
    except DBAPIError as error:
        if postgres_sqlstate(error) not in _MISSING_RELATION_STATES:
            raise
        return None
    return cms_facility_affiliation_projection(npi, affiliation_rows)


def _affiliation_display(affiliation_row: Mapping[str, Any]) -> str:
    facility_name = str(affiliation_row.get("facility_name") or "").strip()
    ccn = str(affiliation_row.get("medicare_ccn") or "").strip()
    city = str(affiliation_row.get("city") or "").strip()
    state = str(affiliation_row.get("state") or "").strip()
    label = facility_name or (f"Facility CCN {ccn}" if ccn else "Facility affiliation")
    location = ", ".join(part for part in (city, state) if part)
    return f"{label} ({location})" if location else label


def _affiliation_item_and_evidence(
    affiliation_row: Mapping[str, Any],
    year: int,
    source_tag: str,
    published_at: str | None,
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    ccn = str(affiliation_row.get("medicare_ccn") or "").strip()
    facility_type = str(affiliation_row.get("facility_type") or "").strip()
    if not ccn:
        return None
    record_id = f"{SOURCE_KEY}:{year}:{ccn}:{facility_type or 'facility'}"
    raw_fields_by_name: dict[str, Any] = {
        "medicare_ccn": ccn,
        "facility_type": facility_type or None,
        "facility_name": str(affiliation_row.get("facility_name") or "").strip() or None,
        "city": str(affiliation_row.get("city") or "").strip() or None,
        "state": str(affiliation_row.get("state") or "").strip() or None,
        "overall_star_rating": affiliation_row.get("overall_star_rating"),
        "year": year,
    }
    value_by_field = {
        field_name: field_value for field_name, field_value in raw_fields_by_name.items() if field_value is not None
    }
    assertion_by_field = {
        "source_kind": SOURCE_KIND,
        "assertion_type": "cms_reported",
        "verification_status": "not_independently_verified",
    }
    profile_item_by_field = {
        "type": "facility_affiliation",
        "display": _affiliation_display(affiliation_row),
        "value": value_by_field,
        "source_record_id": record_id,
        "source_record_ids": [record_id],
        "source_kinds": [SOURCE_KIND],
        "assertion_type": assertion_by_field["assertion_type"],
        "verification_status": assertion_by_field["verification_status"],
        "assertions": [assertion_by_field],
        "assertion_count": 1,
        "quality_flags": [],
        "sensitive": False,
        "public_default": True,
    }
    evidence_by_field = {
        "source_record_id": record_id,
        "source_key": SOURCE_KEY,
        "dataset_id": source_tag,
        "medicare_ccn": ccn,
        "facility_type": facility_type,
        "year": year,
        "published_at": published_at,
    }
    return profile_item_by_field, evidence_by_field


def cms_facility_affiliation_projection(
    npi: int,
    affiliation_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Shape CMS Facility Affiliation rows into an additional profile projection."""
    if not affiliation_rows:
        return None
    year = int(affiliation_rows[0]["year"])
    source_tag = str(affiliation_rows[0].get("source") or "cms_27ea-46a8")
    updated_timestamps = [
        affiliation_row["updated_at"]
        for affiliation_row in affiliation_rows
        if affiliation_row.get("updated_at") is not None
    ]
    published_at = max(updated_timestamps).isoformat() if updated_timestamps else None
    generation_id = f"{source_tag}:{year}"
    profile_items: list[dict[str, Any]] = []
    evidence_records: list[dict[str, Any]] = []
    for affiliation_row in affiliation_rows:
        built_pair = _affiliation_item_and_evidence(affiliation_row, year, source_tag, published_at)
        if built_pair is None:
            continue
        profile_item_by_field, evidence_by_field = built_pair
        profile_items.append(profile_item_by_field)
        evidence_records.append(evidence_by_field)
    if not profile_items:
        return None
    return {
        "generation_id": generation_id,
        "categories": {"affiliations": {"availability": "available", "items": profile_items}},
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": SOURCE_KIND,
            "name": "CMS Facility Affiliation Data",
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
