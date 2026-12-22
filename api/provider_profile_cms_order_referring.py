# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Project published CMS Medicare Order and Referring eligibility facts for one clinician."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from api.provider_education import _source_assertions
from db.models import (
    ProviderProfileFact,
    ProviderProfileImportRun,
    ProviderProfileSourcePublication,
    db,
)
from process.cms_order_referring_rows import (
    AGENCY,
    CATEGORIES,
    COVERAGE_SCOPE,
    FACT_TYPE,
    JURISDICTION,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_KIND,
)
from process.entity_address_cutover_contract import postgres_sqlstate
from process.florida_mqa_profile import PROFILE_SCHEMA_VERSION, _profile_categories

IMPORTANT_CONTEXT = (
    "CMS Medicare Order and Referring eligibility reflects current Medicare fee-for-service PECOS enrollment "
    "authority to order or refer Part B, DME, HHA, PMD, and Hospice services. Eligibility does not establish "
    "commercial network participation, state controlled-substance prescribing authority, or patient acceptance."
)
_MISSING_RELATION_STATES = frozenset({"42P01", "3F000", "42501"})
_SOURCE_DESCRIPTOR_FIELDS = (
    "source_key",
    "source_kind",
    "agency",
    "jurisdiction",
    "coverage_scope",
    "registry_generation",
)
_ORDER_REFERRING_SQL = """
SELECT publication.source_key AS publication_source_key,
       publication.current_run_id AS generation_id,
       publication.published_at AS source_published_at,
       run.status AS run_status,
       run.schema_version AS run_schema_version,
       run.jurisdiction AS run_jurisdiction,
       run.source_manifest,
       fact.*
  FROM {publication_table} publication
  JOIN {run_table} run ON run.run_id = publication.current_run_id
                      AND run.source_key = publication.source_key
  JOIN {fact_table} fact ON fact.run_id = publication.current_run_id
                        AND fact.npi = :npi
 WHERE publication.source_key = :source_key
 ORDER BY fact.fact_id
"""


def _runtime_schema() -> str:
    schema = ProviderProfileSourcePublication.__table__.schema or "mrf"
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
        raise RuntimeError("provider_profile_schema_invalid")
    return schema


def validate_cms_order_referring_publication(
    fact_rows: Sequence[Mapping[str, Any]],
    descriptor: Mapping[str, Any],
    categories: list[str],
) -> None:
    """Validate CMS Order and Referring publication metadata before projection or archiving."""
    if categories != list(CATEGORIES):
        raise RuntimeError("cms_order_referring_categories_invalid")
    snapshot_sha256 = fact_rows[0]["source_manifest"].get("snapshot_sha256")
    if (
        descriptor.get("source_key") != SOURCE_KEY
        or descriptor.get("source_kind") != SOURCE_KIND
        or descriptor.get("agency") != AGENCY
        or descriptor.get("jurisdiction") != JURISDICTION
        or descriptor.get("coverage_scope") != COVERAGE_SCOPE
        or not isinstance(snapshot_sha256, str)
        or not re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256)
        or descriptor.get("registry_generation") != snapshot_sha256
        or any(fact_row.get("publication_source_key") != SOURCE_KEY for fact_row in fact_rows)
        or any(fact_row.get("run_schema_version") != SCHEMA_VERSION for fact_row in fact_rows)
        or any(fact_row.get("run_jurisdiction") != JURISDICTION for fact_row in fact_rows)
    ):
        raise RuntimeError("cms_order_referring_source_mismatch")


def _validate_fact(npi: int, generation_id: str, fact_row: Mapping[str, Any]) -> None:
    if (fact_row["category"], fact_row["fact_type"]) != (CATEGORIES[0], FACT_TYPE):
        raise RuntimeError("cms_order_referring_categories_invalid")
    if fact_row["run_id"] != generation_id or fact_row["npi"] != npi:
        raise RuntimeError("cms_order_referring_publication_invalid")
    evidence = fact_row["source_json"]
    if (
        evidence.get("source_key") != SOURCE_KEY
        or evidence.get("source_record_id") != fact_row["source_record_id"]
        or evidence.get("schema_version") != SCHEMA_VERSION
        or evidence.get("run_id") != generation_id
        or evidence.get("agency") != AGENCY
        or evidence.get("jurisdiction") != JURISDICTION
    ):
        raise RuntimeError("cms_order_referring_source_mismatch")


def _build_profile_item(fact_row: Mapping[str, Any], public_record_id: str) -> dict[str, Any]:
    effective_period_by_field = {
        field_name: field_value
        for field_name, field_value in (
            ("start", fact_row.get("effective_start")),
            ("end", fact_row.get("effective_end")),
        )
        if field_value
    }
    evidence = fact_row["source_json"]
    profile_item_by_field: dict[str, Any] = {
        "type": fact_row["fact_type"],
        "logical_fact_key": str(fact_row["logical_fact_key"]),
        "display": fact_row["display"],
        "value": fact_row["value_json"],
        "assertion_type": fact_row["assertion_type"],
        "verification_status": fact_row["verification_status"],
        "sensitive": bool(fact_row["sensitive"]),
        "public_default": bool(fact_row["public_default"]),
        "source_record_id": public_record_id,
        "source_record_ids": [public_record_id],
        "source_ids": [SOURCE_KEY],
        "source_kinds": [SOURCE_KIND],
        "assertions": [
            {
                "source_kind": SOURCE_KIND,
                "assertion_type": fact_row["assertion_type"],
                "verification_status": fact_row["verification_status"],
            }
        ],
        "assertion_count": 1,
        "quality_flags": list(evidence.get("quality_flags") or []),
    }
    if effective_period_by_field:
        profile_item_by_field["effective_period"] = effective_period_by_field
    return _source_assertions(profile_item_by_field)


async def read_cms_order_referring_rows(session: Any, npi: int, schema: str) -> Sequence[Mapping[str, Any]]:
    """Run one bounded indexed lookup for published CMS Order and Referring facts."""
    statement = text(
        _ORDER_REFERRING_SQL.format(
            publication_table=f"{schema}.{ProviderProfileSourcePublication.__tablename__}",
            run_table=f"{schema}.{ProviderProfileImportRun.__tablename__}",
            fact_table=f"{schema}.{ProviderProfileFact.__tablename__}",
        )
    )
    query_result = await session.execute(statement, {"npi": npi, "source_key": SOURCE_KEY})
    return query_result.mappings().all()


async def fetch_cms_order_referring_projection(npi: int) -> dict[str, Any] | None:
    """Return CMS Order and Referring eligibility facts for one clinician, or None when unavailable."""
    schema = _runtime_schema()
    try:
        async with db.transaction() as session:
            fact_rows = await read_cms_order_referring_rows(session, npi, schema)
    except DBAPIError as error:
        if postgres_sqlstate(error) not in _MISSING_RELATION_STATES:
            raise
        return None
    return cms_order_referring_projection(npi, fact_rows)


def cms_order_referring_projection(
    npi: int,
    fact_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Shape published CMS Order and Referring rows into an additional provider profile projection."""
    if not fact_rows:
        return None
    generation_ids = {fact_row["generation_id"] for fact_row in fact_rows}
    if len(generation_ids) != 1 or any(fact_row["run_status"] != "completed" for fact_row in fact_rows):
        raise RuntimeError("cms_order_referring_publication_invalid")
    generation_id = next(iter(generation_ids))
    manifest = fact_rows[0]["source_manifest"]
    descriptor = manifest["source"]
    validate_cms_order_referring_publication(fact_rows, descriptor, manifest["categories"])
    loaded_categories = set(manifest["categories"])
    source_by_field = {field: descriptor[field] for field in _SOURCE_DESCRIPTOR_FIELDS}
    for optional_field in ("dataset_id", "catalog_modified", "source_url"):
        if descriptor.get(optional_field):
            source_by_field[optional_field] = descriptor[optional_field]
    grouped_by_category: dict[str, dict[str, dict[str, Any]]] = {}
    evidence_records: list[dict[str, Any]] = []
    for fact_row in fact_rows:
        if (
            not fact_row.get("fact_id")
            or fact_row["sensitive"]
            or not fact_row["public_default"]
            or fact_row["availability"] != "available"
        ):
            continue
        _validate_fact(npi, generation_id, fact_row)
        public_record_id = f"{SOURCE_KEY}:{fact_row['fact_id']}"
        grouped_by_category.setdefault(fact_row["category"], {})[fact_row["fact_id"]] = _build_profile_item(
            fact_row,
            public_record_id,
        )
        evidence_records.append(
            {
                **copy.deepcopy(fact_row["source_json"]),
                "source_record_id": public_record_id,
                "profile_source_record_id": fact_row["source_record_id"],
                "fact_id": fact_row["fact_id"],
            }
        )
    if not evidence_records:
        return None
    return {
        "generation_id": generation_id,
        "source": source_by_field,
        "important_context": IMPORTANT_CONTEXT,
        "categories": _profile_categories(grouped_by_category, loaded_categories),
        "evidence": {
            "schema_version": PROFILE_SCHEMA_VERSION,
            "npi": npi,
            "generation_id": generation_id,
            "records": evidence_records,
        },
    }
