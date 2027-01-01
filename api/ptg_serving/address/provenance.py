# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Address provenance SQL hydration, source redaction, and lineage helpers."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import (
    Iterable,
    Mapping,
)
from dataclasses import replace as replace
from datetime import (
    date,
    datetime,
)
from typing import Any

from sqlalchemy import text

from api import ptg2_geo_policy as geo_policy
from api import ptg2_geo_projection as geo_projection
from api.plan_pricing_projection_contract import address_provenance_sql
from api.ptg2_address_assurance_sql import (
    _ZCTA_ZIP5_MAX_RADIUS_MILES,
    build_unified_located_scan_sql,
    trim_unpaged_assured_location_sql,
)
from api.ptg2_address_assurance_sql import UNIFIED_ASSURED_LOCATION_CTES_SQL as _UNIFIED_ASSURED_LOCATION_CTES_SQL
from api.ptg2_address_policy import address_display_rank_sql
from api.ptg2_response import _coerce_json_payload
from api.ptg2_serving_utils import _row_mapping
from api.ptg_serving.address.contact import (
    _coerce_int_payload,
    _coerce_str_list_payload,
    _first_payload_value,
)
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _geo_evidence_level_case_sql,
    _geo_evidence_source_id_sql,
    _is_relation_available,
    _is_unified_address_table,
    _ptg2_address_location_hash_sql,
    _ptg2_address_zip5_sql,
    _ptg2_geo_dwithin_sql,
    _ptg2_geo_evidence_level_sql,
    _ptg2_independent_issuer_sql,
    _ptg2_mrf_lineage_complete_sql,
    _ptg2_nonblank_array_value_sql,
    _ptg2_nullish_text_sql,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.membership_templates import (
    _MEMBERSHIP_CANDIDATE_NPI_SQL,
    _MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT,
    _MEMBERSHIP_LOCATION_KNN_SQL,
    _MEMBERSHIP_LOCATION_SQL,
    _MEMBERSHIP_NPI_SQL,
    _MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL,
    _MEMBERSHIP_ZCTA_FILTERED_DEFAULT_ASSURANCE_CTES_SQL,
    _MEMBERSHIP_ZCTA_FILTERED_NPI_SQL,
    _MEMBERSHIP_ZCTA_FILTERED_PROJECTED_ASSURANCE_CTES_SQL,
    _MEMBERSHIP_ZCTA_NPI_SQL,
    _enable_serial_knn_planning,
    _MembershipLocationQuery,
    _restore_knn_planning,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_ADDRESS_DATASET_ID_BY_SOURCE_ID = {
    1: "cms_nppes_registry",
    2: "marketplace_provider_directory",
    3: "cms_doctors_and_clinicians",
    4: "cms_provider_enrollment_ffs",
    5: "cms_provider_enrollment_facility",
    6: "facility_reference",
    7: "payer_transparency_in_coverage",
    8: "payer_provider_directory_fhir",
}


def _coerce_provenance_id_list(value: Any) -> list[str]:
    """Preserve scalar run/snapshot IDs without JSON numeric coercion."""

    if value in (None, "", []):
        return []
    payload: Any = value
    if isinstance(value, str):
        stripped_value = value.strip()
        if not stripped_value:
            return []
        decoded_value = _coerce_json_payload(stripped_value, None)
        payload = decoded_value if isinstance(decoded_value, list) else [stripped_value]
    elif not isinstance(value, (list, tuple, set)):
        payload = [value]
    values: list[str] = []
    for item in payload:
        item_text = str(item or "").strip()
        if item_text and item_text not in values:
            values.append(item_text)
    return values


def _provenance_run_retrieved_at(value: Any) -> str | None:
    """Convert only an unambiguous date-like import run ID to retrieval time."""

    run_id = str(value or "").strip()
    if not run_id:
        return None
    try:
        if re.fullmatch(r"\d{8}", run_id):
            return date(int(run_id[0:4]), int(run_id[4:6]), int(run_id[6:8])).isoformat()
        normalized_run_id = run_id[:-1] + "+00:00" if run_id.endswith("Z") else run_id
        if "T" in normalized_run_id or " " in normalized_run_id:
            return datetime.fromisoformat(normalized_run_id).isoformat()
        return date.fromisoformat(normalized_run_id).isoformat()
    except ValueError:
        return None


def _valid_compact_run_date_sql(value_sql: str) -> str:
    """Validate a compact YYYYMMDD run ID without raising in PostgreSQL."""

    run_id_sql = f"NULLIF(BTRIM({value_sql}), '')"
    year_sql = f"SUBSTRING({run_id_sql} FROM 1 FOR 4)::int"
    month_sql = f"SUBSTRING({run_id_sql} FROM 5 FOR 2)::int"
    day_sql = f"SUBSTRING({run_id_sql} FROM 7 FOR 2)::int"
    days_in_month_sql = (
        "CASE "
        f"WHEN {month_sql} = 2 THEN CASE "
        f"WHEN ({year_sql} % 400 = 0 OR ({year_sql} % 4 = 0 AND {year_sql} % 100 <> 0)) "
        "THEN 29 ELSE 28 END "
        f"WHEN {month_sql} IN (4, 6, 9, 11) THEN 30 "
        "ELSE 31 END"
    )
    return (
        "(CASE "
        f"WHEN {run_id_sql} ~ '^[0-9]{{8}}$' THEN "
        f"{year_sql} BETWEEN 1 AND 9999 "
        f"AND {month_sql} BETWEEN 1 AND 12 "
        f"AND {day_sql} BETWEEN 1 AND ({days_in_month_sql}) "
        "ELSE FALSE END)"
    )


def _ptg2_provenance_retrieval_time_sql(alias: str) -> str:
    """Return one sortable retrieval time for a stored provenance tuple."""

    run_id_sql = f"{alias}.source_run_id"
    return (
        f"COALESCE({alias}.last_seen_at, {alias}.observed_at, "
        f"CASE WHEN {_valid_compact_run_date_sql(run_id_sql)} "
        f"THEN TO_TIMESTAMP(BTRIM({run_id_sql}), 'YYYYMMDD') END)"
    )


def _isoformat_provenance_value(value: Any) -> str | None:
    if value in (None, ""):
        return None
    isoformat = getattr(value, "isoformat", None)
    return str(isoformat()) if callable(isoformat) else str(value)


def _address_provenance_entry(row_by_field: Mapping[str, Any]) -> dict[str, Any]:
    source_id = int(row_by_field.get("source_id") or 0)
    version_ids = _coerce_provenance_id_list(row_by_field.get("source_import_ids"))
    if not version_ids:
        version_ids = _coerce_provenance_id_list(row_by_field.get("source_snapshot_id"))
    if not version_ids:
        version_ids = _coerce_provenance_id_list(row_by_field.get("source_run_id"))
    source_import_dates = row_by_field.get("source_import_dates")
    retrieval_values = (
        list(source_import_dates)
        if isinstance(source_import_dates, (list, tuple, set))
        else ([source_import_dates] if source_import_dates not in (None, "") else [])
    )
    if not retrieval_values:
        retrieval_values = [
            _first_payload_value(
                row_by_field.get("nppes_date_added"),
                row_by_field.get("doctor_updated_at"),
                row_by_field.get("last_seen_at"),
                row_by_field.get("observed_at"),
            )
        ]
    if not any(retrieval_value not in (None, "") for retrieval_value in retrieval_values):
        retrieval_values = [_provenance_run_retrieved_at(row_by_field.get("source_run_id"))]
    retrieval_timestamps = sorted(
        {
            timestamp
            for timestamp in (_isoformat_provenance_value(retrieval_value) for retrieval_value in retrieval_values)
            if timestamp
        }
    )
    provenance_payload_by_field = {
        "dataset_id": _ADDRESS_DATASET_ID_BY_SOURCE_ID.get(source_id, f"entity_address_source_{source_id}"),
        "source_id": source_id,
        "source_record_id": row_by_field.get("source_record_key"),
        "record_version_id": version_ids[-1] if version_ids else None,
        "record_version_ids": version_ids,
        "retrieved_at": retrieval_timestamps[-1] if retrieval_timestamps else None,
        "issuer_names": _coerce_str_list_payload(row_by_field.get("source_issuer_names")),
        "source_urls": _coerce_str_list_payload(row_by_field.get("source_urls")),
    }
    return {
        field_name: field_value
        for field_name, field_value in provenance_payload_by_field.items()
        if field_value not in (None, "", [])
    }


def _is_complete_address_provenance_entry(entry: Mapping[str, Any]) -> bool:
    """Return whether one public entry proves an originating source tuple."""

    return _coerce_int_payload(entry.get("source_id")) not in (None, 0) and all(
        entry.get(field_name) not in (None, "", [])
        for field_name in (
            "dataset_id",
            "source_record_id",
            "record_version_id",
            "retrieved_at",
        )
    )


_ADDRESS_PROVENANCE_SQL_TEMPLATE = f"""
WITH requested(location_key, admitted_source_id) AS (
    SELECT *
      FROM UNNEST(
          CAST(:location_keys AS varchar[]),
          CAST(:admitted_source_ids AS smallint[])
      )
), selected_unified AS MATERIALIZED (
    SELECT unified.location_key,
           unified.address_key,
           unified.premise_key,
           unified.npi,
           unified.address_sources,
           requested.admitted_source_id
      FROM requested
      JOIN $unified_relation AS unified
        ON unified.location_key = requested.location_key
), stored_evidence AS MATERIALIZED (
    SELECT stored.evidence_id,
           stored.location_key,
           stored.address_key,
           stored.premise_key,
           stored.npi,
           stored.source_id,
           stored.source_record_key,
           stored.source_run_id,
           stored.source_snapshot_id,
           stored.observed_at,
           stored.last_seen_at,
           stored.retired_at
      FROM requested
      JOIN $evidence_relation AS stored
        ON stored.location_key = requested.location_key
     WHERE stored.retired_at IS NULL
), source_members AS MATERIALIZED (
    SELECT unified.location_key,
           unified.address_key,
           unified.premise_key,
           unified.npi,
           unified.admitted_source_id,
           sources.source_name,
           CASE
               WHEN sources.source_name = 'nppes' THEN 1
               WHEN sources.source_name = 'mrf' THEN 2
               WHEN sources.source_name = 'cms_doctors' THEN 3
               WHEN sources.source_name = 'provider_enrollment_ffs' THEN 4
               WHEN sources.source_name = 'provider_enrollment_ffs_address' THEN 5
               WHEN STARTS_WITH(sources.source_name, 'facility_anchor:') THEN 6
               WHEN sources.source_name = 'ptg' THEN 7
               WHEN sources.source_name = 'provider_directory_fhir' THEN 8 WHEN sources.source_name = 'cms_npd' THEN 9
               ELSE 0
           END::smallint AS source_id,
           CASE
               WHEN STARTS_WITH(sources.source_name, 'facility_anchor:')
                   THEN 'facility_anchor:'
               ELSE sources.source_name || ':'
           END::varchar AS source_record_prefix
      FROM selected_unified AS unified
     CROSS JOIN LATERAL (
         SELECT LOWER(BTRIM(listed.source_name)) AS source_name
           FROM UNNEST(COALESCE(unified.address_sources, ARRAY[]::varchar[]))
                AS listed(source_name)
         UNION
         SELECT CASE unified.admitted_source_id
                    WHEN 1 THEN 'nppes'
                    WHEN 2 THEN 'mrf'
                    WHEN 3 THEN 'cms_doctors'
                END::varchar
          WHERE unified.admitted_source_id IN (1, 2, 3)
     ) AS sources
     WHERE NULLIF(BTRIM(sources.source_name), '') IS NOT NULL
), stored_specific AS MATERIALIZED (
    SELECT DISTINCT ON (stored.location_key, stored.source_id) stored.*
      FROM source_members AS source
      JOIN stored_evidence AS stored
       ON stored.location_key = source.location_key
       AND stored.source_id = source.source_id
       AND (
           NOT CAST(:strict_stored_identity AS boolean)
           OR stored.npi IS NULL
           OR stored.npi = source.npi
       )
       AND (
           NOT CAST(:strict_stored_identity AS boolean)
           OR stored.address_key IS NULL
           OR stored.address_key = source.address_key
       )
       AND (
           NOT CAST(:strict_stored_identity AS boolean)
           OR stored.premise_key IS NULL
           OR stored.premise_key = source.premise_key
       )
     WHERE stored.source_id <> 0
       AND NULLIF(BTRIM(stored.source_record_key), '') IS NOT NULL
       AND STARTS_WITH(stored.source_record_key, source.source_record_prefix)
       AND (
           NULLIF(BTRIM(stored.source_snapshot_id), '') IS NOT NULL
           OR NULLIF(BTRIM(stored.source_run_id), '') IS NOT NULL
       )
       AND (
           stored.last_seen_at IS NOT NULL
           OR stored.observed_at IS NOT NULL
           OR {_valid_compact_run_date_sql("stored.source_run_id")}
       )
     ORDER BY stored.location_key,
           stored.source_id,
           {_ptg2_provenance_retrieval_time_sql("stored")} DESC,
           stored.evidence_id DESC
), live_mrf AS MATERIALIZED (
    SELECT source.location_key,
           2::smallint AS source_id,
           CONCAT(
               'mrf:', mrf.npi::varchar, ':', COALESCE(mrf.type, ''), ':',
               COALESCE(mrf.checksum::varchar, '0')
           )::varchar AS source_record_key,
           mrf.date_added::text AS source_run_id,
           NULL::varchar AS source_snapshot_id,
           mrf.date_added::timestamptz AS observed_at,
           mrf.date_added::timestamptz AS last_seen_at,
           mrf.source_import_ids,
           CASE
               WHEN {_ptg2_nonblank_array_value_sql("mrf.source_import_dates")}
               THEN ARRAY(
                   SELECT source_import_date::text
                     FROM UNNEST(mrf.source_import_dates)
                          AS import_dates(source_import_date)
               )::varchar[]
               ELSE ARRAY[mrf.date_added::text]::varchar[]
           END AS source_import_dates,
           mrf.source_issuer_names,
           mrf.source_urls,
           NULL::varchar AS nppes_date_added,
           NULL::varchar AS doctor_updated_at,
           0::smallint AS candidate_priority
      FROM source_members AS source
     CROSS JOIN LATERAL (
         SELECT candidate.*
           FROM $mrf_relation AS candidate
          WHERE source.source_id = 2
            AND candidate.npi = source.npi
            AND candidate.address_key = source.address_key
            AND (
                source.admitted_source_id <> 2
                OR {_ptg2_independent_issuer_sql("candidate.source_issuer_names")}
            )
            AND {_ptg2_mrf_lineage_complete_sql("candidate")}
          ORDER BY
                ({_ptg2_independent_issuer_sql("candidate.source_issuer_names")}) DESC,
                candidate.date_added DESC NULLS LAST,
                candidate.checksum
          LIMIT 1
     ) AS mrf
     WHERE NOT CAST(:stored_only AS boolean)
), live_nppes AS MATERIALIZED (
    SELECT source.location_key,
           1::smallint AS source_id,
           CONCAT(
               'nppes:', nppes.npi::varchar, ':', COALESCE(nppes.type, ''), ':',
               COALESCE(nppes.checksum::varchar, '0')
           )::varchar AS source_record_key,
           nppes.date_added::text AS source_run_id,
           NULL::varchar AS source_snapshot_id,
           nppes.date_added::timestamptz AS observed_at,
           nppes.date_added::timestamptz AS last_seen_at,
           NULL::varchar[] AS source_import_ids,
           NULL::varchar[] AS source_import_dates,
           NULL::varchar[] AS source_issuer_names,
           NULL::varchar[] AS source_urls,
           nppes.date_added::text AS nppes_date_added,
           NULL::varchar AS doctor_updated_at,
           0::smallint AS candidate_priority
      FROM source_members AS source
     CROSS JOIN LATERAL (
         SELECT candidate.*
           FROM $npi_relation AS candidate
          WHERE source.source_id = 1
            AND candidate.npi = source.npi
            AND candidate.address_key = source.address_key
            AND candidate.date_added IS NOT NULL
          ORDER BY candidate.date_added DESC, candidate.checksum
          LIMIT 1
     ) AS nppes
     WHERE NOT CAST(:stored_only AS boolean)
), live_cms_doctors AS MATERIALIZED (
    SELECT source.location_key,
           3::smallint AS source_id,
           CONCAT(
               'cms_doctors:', doctor.npi::varchar, ':',
               COALESCE(doctor.address_checksum::varchar, '0')
           )::varchar AS source_record_key,
           doctor.updated_at::text AS source_run_id,
           NULL::varchar AS source_snapshot_id,
           doctor.updated_at::timestamptz AS observed_at,
           doctor.updated_at::timestamptz AS last_seen_at,
           NULL::varchar[] AS source_import_ids,
           NULL::varchar[] AS source_import_dates,
           NULL::varchar[] AS source_issuer_names,
           NULL::varchar[] AS source_urls,
           NULL::varchar AS nppes_date_added,
           doctor.updated_at::text AS doctor_updated_at,
           0::smallint AS candidate_priority
      FROM source_members AS source
     CROSS JOIN LATERAL (
         SELECT candidate.*
           FROM $doctor_relation AS candidate
          WHERE source.source_id = 3
            AND candidate.npi = source.npi
            AND candidate.address_key = source.address_key
            AND candidate.updated_at IS NOT NULL
          ORDER BY candidate.updated_at DESC, candidate.address_checksum
          LIMIT 1
     ) AS doctor
     WHERE NOT CAST(:stored_only AS boolean)
), specific_candidates AS MATERIALIZED (
    SELECT * FROM live_mrf
    UNION ALL
    SELECT * FROM live_nppes
    UNION ALL
    SELECT * FROM live_cms_doctors
    UNION ALL
    SELECT stored.location_key,
           stored.source_id,
           stored.source_record_key,
           stored.source_run_id,
           stored.source_snapshot_id,
           stored.observed_at,
           stored.last_seen_at,
           NULL::varchar[] AS source_import_ids,
           NULL::varchar[] AS source_import_dates,
           NULL::varchar[] AS source_issuer_names,
           NULL::varchar[] AS source_urls,
           NULL::varchar AS nppes_date_added,
           NULL::varchar AS doctor_updated_at,
           1::smallint AS candidate_priority
      FROM stored_specific AS stored
), specific_evidence AS MATERIALIZED (
    SELECT DISTINCT ON (candidate.location_key, candidate.source_id)
           candidate.location_key,
           candidate.source_id,
           candidate.source_record_key,
           candidate.source_run_id,
           candidate.source_snapshot_id,
           candidate.observed_at,
           candidate.last_seen_at,
           candidate.source_import_ids,
           candidate.source_import_dates,
           candidate.source_issuer_names,
           candidate.source_urls,
           candidate.nppes_date_added,
           candidate.doctor_updated_at
      FROM specific_candidates AS candidate
     WHERE NULLIF(BTRIM(candidate.source_record_key), '') IS NOT NULL
       AND (
           {_ptg2_nonblank_array_value_sql("candidate.source_import_ids")}
           OR NULLIF(BTRIM(candidate.source_snapshot_id), '') IS NOT NULL
           OR NULLIF(BTRIM(candidate.source_run_id), '') IS NOT NULL
       )
       AND (
           {_ptg2_nonblank_array_value_sql("candidate.source_import_dates")}
           OR candidate.nppes_date_added IS NOT NULL
           OR candidate.doctor_updated_at IS NOT NULL
           OR candidate.last_seen_at IS NOT NULL
           OR candidate.observed_at IS NOT NULL
           OR {_valid_compact_run_date_sql("candidate.source_run_id")}
       )
     ORDER BY candidate.location_key,
           candidate.source_id,
           candidate.candidate_priority,
           {_ptg2_provenance_retrieval_time_sql("candidate")} DESC NULLS LAST,
           candidate.source_record_key
)
SELECT *
  FROM specific_evidence
 ORDER BY location_key, source_id, source_record_key
"""


def _address_provenance_sql(candidate_inputs=None):
    """Use the same lineage query with exact publisher-selected dependencies."""
    return address_provenance_sql(
        serving_override("_ADDRESS_PROVENANCE_SQL_TEMPLATE", _ADDRESS_PROVENANCE_SQL_TEMPLATE),
        serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
        candidate_inputs,
    )


_ADDRESS_PROVENANCE_SQL = _address_provenance_sql()


def _selected_location_requests(
    location_rows: list[dict[str, Any]],
) -> list[tuple[str, int]]:
    """Collect selected locations and the exact source that admitted each one."""

    admitted_source_by_location_key: dict[str, int] = {}
    for location_row in location_rows:
        address_payload = _coerce_json_payload(location_row.get("address_payload"), {})
        if not isinstance(address_payload, dict):
            continue
        location_key = str(address_payload.get("location_key") or "")
        if not location_key:
            continue
        admitted_source_id = _coerce_int_payload(location_row.get("_geo_evidence_source_id"))
        admitted_source_by_location_key[location_key] = admitted_source_id if admitted_source_id in {1, 2, 3} else 0
    return sorted(admitted_source_by_location_key.items())


def _index_address_provenance(
    provenance_rows: Iterable[Any],
) -> dict[str, list[dict[str, Any]]]:
    """Index source lineage by canonical location."""

    provenance_by_location_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_entries: set[tuple[str, int, str]] = set()
    for provenance_row in provenance_rows:
        provenance_by_field = _row_mapping(provenance_row)
        location_key = str(provenance_by_field["location_key"])
        dedupe_key = (
            location_key,
            int(provenance_by_field.get("source_id") or 0),
            str(provenance_by_field.get("source_record_key") or ""),
        )
        if dedupe_key not in seen_entries:
            provenance_entry = _address_provenance_entry(provenance_by_field)
            if _is_complete_address_provenance_entry(provenance_entry):
                provenance_by_location_key[location_key].append(provenance_entry)
                seen_entries.add(dedupe_key)
    return provenance_by_location_key


_PTG_UNPROVEN_ADDRESS_MARKER = "_ptg_unproven_address"


_PTG_LOCATION_CONTACT_FIELDS = (
    "telephone_number",
    "fax_number",
    "phone_number",
    "phone_extension",
    "fax_number_digits",
    "fax_extension",
)


def _redact_unproven_location_address(location_row: dict[str, Any]) -> None:
    """Keep the provider/rate candidate while suppressing an unproven address."""

    location_row[_PTG_UNPROVEN_ADDRESS_MARKER] = True
    for field_name in ("state", "city", "zip5", *_PTG_LOCATION_CONTACT_FIELDS):
        location_row.pop(field_name, None)
    location_row["address_payload"] = json.dumps({})


def _backfill_admitted_source_record_ids(
    address_payload: dict[str, Any],
    provenance_entries: list[dict[str, Any]],
    admitted_source_id: int | None,
) -> None:
    if address_payload.get("source_record_ids") != []:
        return
    address_payload["source_record_ids"] = sorted(
        {
            str(entry["source_record_id"]).strip()
            for entry in provenance_entries
            if _coerce_int_payload(entry.get("source_id")) == admitted_source_id
        }
    )


def _apply_address_provenance(
    location_rows: list[dict[str, Any]],
    provenance_by_location_key: Mapping[str, list[dict[str, Any]]],
    *,
    include_response_evidence: bool = True,
    backfill_admitted_source_record_ids: bool = False,
) -> None:
    """Validate every address and optionally expose its source lineage."""

    retained_location_rows: list[dict[str, Any]] = []
    for location_row in location_rows:
        evidence_level = location_row.pop("_geo_evidence_level", None)
        admitted_source_id = _coerce_int_payload(location_row.pop("_geo_evidence_source_id", None))
        address_payload = _coerce_json_payload(location_row.get("address_payload"), {})
        if not isinstance(address_payload, dict):
            if evidence_level:
                continue
            _redact_unproven_location_address(location_row)
            retained_location_rows.append(location_row)
            continue
        address_payload.pop("address_provenance", None)
        address_payload.pop("geo_evidence_level", None)
        location_key = str(address_payload.get("location_key") or "")
        provenance_entries = [
            entry
            for entry in provenance_by_location_key.get(location_key, [])
            if _is_complete_address_provenance_entry(entry)
        ]
        has_complete_admitted_lineage = any(
            admitted_source_id in {1, 2, 3}
            and _coerce_int_payload(entry.get("source_id")) == admitted_source_id
            and _is_complete_address_provenance_entry(entry)
            for entry in provenance_entries
        )
        if evidence_level and not has_complete_admitted_lineage:
            continue
        if not provenance_entries:
            _redact_unproven_location_address(location_row)
            retained_location_rows.append(location_row)
            continue
        if backfill_admitted_source_record_ids:
            _backfill_admitted_source_record_ids(address_payload, provenance_entries, admitted_source_id)
        if include_response_evidence:
            address_payload["address_provenance"] = provenance_entries
        if evidence_level and include_response_evidence:
            address_payload["geo_evidence_level"] = str(evidence_level)
        location_row["address_payload"] = json.dumps(address_payload, default=str)
        retained_location_rows.append(location_row)
    location_rows[:] = retained_location_rows


async def _hydrate_address_provenance(
    session: Any,
    location_rows: list[dict[str, Any]],
    *,
    include_response_evidence: bool = True,
    use_stored_only: bool = False,
    strict_stored_identity: bool = False,
    backfill_admitted_source_record_ids: bool = False,
    candidate_inputs=None,
) -> str:
    """Validate selected unified addresses with one set-based lineage query."""

    location_requests = _selected_location_requests(location_rows)
    provenance_by_location_key: Mapping[str, list[dict[str, Any]]] = {}
    is_evidence_relation_available = True
    if use_stored_only or location_requests:
        schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
        evidence_relation = (
            f"{schema}.entity_address_evidence"
            if candidate_inputs is None
            else candidate_inputs.relation("entity_address_evidence")
        )
        is_evidence_relation_available = await serving_override("_is_relation_available", _is_relation_available)(
            session, evidence_relation
        )
    if use_stored_only and not is_evidence_relation_available:
        return "unavailable"
    if location_requests and is_evidence_relation_available:
        provenance_result = await session.execute(
            text(
                serving_override("_ADDRESS_PROVENANCE_SQL", _ADDRESS_PROVENANCE_SQL)
                if candidate_inputs is None
                else _address_provenance_sql(candidate_inputs)
            ),
            {
                "location_keys": [request[0] for request in location_requests],
                "admitted_source_ids": [request[1] for request in location_requests],
                "stored_only": use_stored_only,
                "strict_stored_identity": use_stored_only or strict_stored_identity,
            },
        )
        provenance_by_location_key = _index_address_provenance(provenance_result)
    _apply_address_provenance(
        location_rows,
        provenance_by_location_key,
        include_response_evidence=include_response_evidence,
        backfill_admitted_source_record_ids=backfill_admitted_source_record_ids,
    )
    return "available"


def _membership_provenance_sql(address_table: str) -> dict[str, str]:
    """Return unified and legacy address columns under one SQL contract."""

    uses_unified_addresses = _is_unified_address_table(address_table)
    return {
        "location_key_sql": "addr.location_key" if uses_unified_addresses else "NULL::varchar",
        "address_sources_sql": ("addr.address_sources" if uses_unified_addresses else "ARRAY['nppes']::varchar[]"),
        "source_record_ids_sql": ("addr.source_record_ids" if uses_unified_addresses else "ARRAY[]::varchar[]"),
        "source_count_sql": "addr.source_count" if uses_unified_addresses else "1::int",
        "multi_source_sql": "addr.multi_source_confirmed" if uses_unified_addresses else "false",
        "source_mask_sql": "addr.source_mask" if uses_unified_addresses else "1::bigint",
        "address_source_mask_sql": ("addr.address_source_mask" if uses_unified_addresses else "1::bigint"),
        "location_confidence_sql": ("addr.location_confidence_id" if uses_unified_addresses else "2::smallint"),
    }


def _membership_site_key_pair_sql(
    *,
    include_address_site_key: bool,
    uses_unified_addresses: bool,
) -> str:
    """Return the complete billing-only JSON pair for a premise key."""

    if include_address_site_key and uses_unified_addresses:
        return "'address_site_key', addr.premise_key::text,"
    return ""


def _membership_tiebreak_sql(*, uses_unified_addresses: bool) -> str:
    """Return the stable location tiebreak for the selected address table."""

    if uses_unified_addresses:
        return "addr.location_key"
    return "COALESCE(addr.address_key::text, ''), COALESCE(addr.type, '')"


def _membership_geo_sql_values(
    *,
    uses_unified_addresses: bool,
    address_assurance_sql: str,
) -> dict[str, str]:
    """Return projected geo evidence values for the location SQL templates."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    geo_evidence_level_sql = (
        serving_override("_ptg2_geo_evidence_level_sql", _ptg2_geo_evidence_level_sql)("addr")
        if uses_unified_addresses and address_assurance_sql != "TRUE"
        else "NULL::varchar"
    )
    legacy_evidence_level_sql = _geo_evidence_level_case_sql(
        nppes_condition_sql=("(located.address_source_mask & 1) <> 0 AND nppes.npi IS NOT NULL"),
        mrf_condition_sql="mrf.npi IS NOT NULL",
        cms_condition_sql=("(located.address_source_mask & 4) <> 0 AND cms.npi IS NOT NULL"),
    )
    return {
        "geo_evidence_level_sql": geo_evidence_level_sql,
        "selected_geo_evidence_source_id_sql": _geo_evidence_source_id_sql("selected.geo_evidence_level"),
        "knn_geo_evidence_source_id_sql": _geo_evidence_source_id_sql("addr.geo_evidence_level"),
        "mrf_issuer_assurance_sql": _ptg2_independent_issuer_sql("mrf.source_issuer_names"),
        "mrf_lineage_complete_sql": _ptg2_mrf_lineage_complete_sql("mrf"),
        "assured_geo_evidence_level_sql": geo_projection.projected_evidence_level_sql(
            "located",
            schema_name=schema,
            legacy_level_sql=legacy_evidence_level_sql,
        ),
        "legacy_geo_evidence_required_sql": "("
        + geo_projection.projected_evidence_available_sql(
            "located",
            schema_name=schema,
        )
        + ") IS NOT TRUE",
    }


def _complete_unified_address_assurance_ctes_sql(located_scan_sql: str) -> str:
    """Classify every supplied address without applying provider ranking or paging."""
    return _UNIFIED_ASSURED_LOCATION_CTES_SQL.format(
        located_scan_sql=located_scan_sql,
        ptg2_schema=serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
        **_membership_geo_sql_values(uses_unified_addresses=True, address_assurance_sql="required"),
    )


def _membership_sql_values(
    query_context: _MembershipLocationQuery,
    *,
    include_address_site_key: bool = False,
) -> tuple[dict[str, str], bool]:
    """Build location-template values and report unified-address use."""

    location_hash_sql = _ptg2_address_location_hash_sql("addr", query_context.address_table)
    uses_unified_addresses = _is_unified_address_table(query_context.address_table)
    format_values_by_name = {
        "location_hash_sql": location_hash_sql,
        "telephone_sql": _ptg2_nullish_text_sql("addr.telephone_number"),
        "fax_sql": _ptg2_nullish_text_sql("addr.fax_number"),
        "address_site_key_json_pair_sql": _membership_site_key_pair_sql(
            include_address_site_key=include_address_site_key,
            uses_unified_addresses=uses_unified_addresses,
        ),
        **_membership_provenance_sql(query_context.address_table),
        "distance_sql": query_context.distance_sql,
        "address_table": query_context.address_table,
        "npi_scope_table": query_context.npi_scope_table,
        "ptg2_schema": serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
        "filter_sql": query_context.filter_sql,
        "address_assurance_sql": query_context.address_assurance_sql,
        "located_scan_sql": _membership_unified_located_scan_sql(query_context),
        "postal_box_rank_sql": address_display_rank_sql("addr"),
        "location_tiebreak_sql": _membership_tiebreak_sql(uses_unified_addresses=uses_unified_addresses),
        **_membership_geo_sql_values(
            uses_unified_addresses=uses_unified_addresses,
            address_assurance_sql=query_context.address_assurance_sql,
        ),
    }
    return format_values_by_name, uses_unified_addresses


def _membership_unified_located_scan_sql(
    query_context: _MembershipLocationQuery,
) -> str:
    """Render an indexed taxonomy branch plus its exact mismatch fallback."""

    return build_unified_located_scan_sql(
        query_context,
        dwithin_sql=_ptg2_geo_dwithin_sql("addr.lat", "addr.long"),
    )


def _membership_location_sql(
    query_context: _MembershipLocationQuery,
    *,
    limit: int,
    offset: int,
    include_address_site_key: bool = False,
) -> str:
    """Render the bounded location SQL for the chosen address source."""

    format_values_by_name, uses_unified_addresses = _membership_sql_values(
        query_context,
        include_address_site_key=include_address_site_key,
    )
    if query_context.knn_order_sql is None or offset != 0:
        if uses_unified_addresses and query_context.address_assurance_sql != "TRUE":
            return serving_override(
                "_MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL",
                _MEMBERSHIP_UNIFIED_ASSURED_LOCATION_SQL,
            ).format(**format_values_by_name)
        return _MEMBERSHIP_LOCATION_SQL.format(**format_values_by_name)
    requested_limit = max(int(limit), 1)
    probe_limit = requested_limit + max(requested_limit // 2, 64)
    query_context.parameter_map["raw_probe_limit"] = probe_limit + 1
    exact_zip_candidate_filter_sql = "FALSE"
    if query_context.parameter_map.get("zip5") is not None:
        exact_zip_candidate_filter_sql = (
            f"{_ptg2_address_zip5_sql('addr', unified=True)} = :zip5 AND addr.lat IS NULL AND addr.long IS NULL"
        )
    return serving_override("_MEMBERSHIP_LOCATION_KNN_SQL", _MEMBERSHIP_LOCATION_KNN_SQL).format(
        **format_values_by_name,
        knn_order_sql=query_context.knn_order_sql,
        knn_prefilter_sql=query_context.knn_prefilter_sql,
        raw_geo_radius_sql=_ptg2_geo_dwithin_sql("addr.lat", "addr.long"),
        scope_probe_limit=_MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT + 1,
        exact_zip_candidate_filter_sql=exact_zip_candidate_filter_sql,
    )


def _unpaged_membership_location_sql(query_context: _MembershipLocationQuery) -> str:
    """Retain exact native address eligibility before imported global ordering."""
    complete_context = replace(query_context, knn_order_sql=None)
    sql = serving_override("_membership_location_sql", _membership_location_sql)(complete_context, limit=1, offset=0)
    window = "LIMIT :limit OFFSET :offset"
    if sql.count(window) != 1:
        raise PTG2ManifestArtifactError("PTG2 location relation has an invalid page window")
    return trim_unpaged_assured_location_sql(
        sql.replace(window, ""),
        uses_unified=_is_unified_address_table(complete_context.address_table),
        location_hash_sql=_ptg2_address_location_hash_sql("ranked", complete_context.address_table),
    )


def _fenced_bbox_address_filter_sql(query_context: _MembershipLocationQuery) -> str:
    """Fence PostGIS ST_DWithin and prepend a SubPlan-free top-level bbox conjunct."""
    filter_sql = query_context.address_only_filter_sql or query_context.address_filter_sql or "TRUE"
    filter_sql = filter_sql.replace("addr.npi = ANY(CAST(:candidate_npis AS bigint[]))", "TRUE")
    dwithin_sql = _ptg2_geo_dwithin_sql("addr.lat", "addr.long")
    if dwithin_sql in filter_sql:
        top_prefilter: str | None = None
        if "geo_min_lat" in query_context.parameter_map:
            bbox_sql = (
                "addr.lat::double precision BETWEEN CAST(:geo_min_lat AS double precision) "
                "AND CAST(:geo_max_lat AS double precision) "
                "AND addr.long::double precision BETWEEN CAST(:geo_min_long AS double precision) "
                "AND CAST(:geo_max_long AS double precision)"
            )
            replacement = f"({bbox_sql} AND (SELECT {dwithin_sql} OFFSET 0))"
            bbox_branch = f"(addr.lat IS NOT NULL AND addr.long IS NOT NULL AND {bbox_sql})"
            if "zip5" in query_context.parameter_map and _is_unified_address_table(query_context.address_table):
                zip5_sql = _ptg2_address_zip5_sql("addr", unified=True)
                top_prefilter = f"(({zip5_sql} = :zip5 AND addr.lat IS NULL AND addr.long IS NULL) OR {bbox_branch})"
            else:
                top_prefilter = bbox_branch
        else:
            replacement = f"(SELECT {dwithin_sql} OFFSET 0)"
        filter_sql = filter_sql.replace(dwithin_sql, replacement, 1)
        if top_prefilter is not None:
            filter_sql = f"({top_prefilter} AND ({filter_sql}))"
    return filter_sql


def _rebound_provider_filter_sql(query_context: _MembershipLocationQuery, alias: str) -> str:
    """Rebind NPI-only provider predicates onto the chosen CTE alias."""
    provider_filter_sql = query_context.provider_filter_sql or "TRUE"
    if provider_filter_sql == "TRUE":
        return "TRUE"
    return provider_filter_sql.replace("addr.npi", f"{alias}.npi")


def _sc_provider_filter_sql(query_context: _MembershipLocationQuery) -> str:
    """Rebind NPI-only provider predicates onto the snapshot scope alias."""
    return _rebound_provider_filter_sql(query_context, "sc")


def _membership_candidate_npi_sql(query_context: _MembershipLocationQuery) -> str:
    """Render a lightweight fenced EXISTS semi-join for candidate NPI eligibility."""
    return _MEMBERSHIP_CANDIDATE_NPI_SQL.format(
        address_table=query_context.address_table,
        npi_scope_table=query_context.npi_scope_table,
        sc_provider_filter_sql=_sc_provider_filter_sql(query_context),
        fenced_address_filter_sql=_fenced_bbox_address_filter_sql(query_context),
        address_assurance_sql=query_context.address_assurance_sql,
    )


def _can_use_zcta_reverse_npi_scan(query_context: _MembershipLocationQuery) -> bool:
    """Return whether bounded reverse-geo NPI lookup can use the non-KNN ZCTA plan."""
    if (
        not query_context.zcta_relation_sql
        or query_context.address_filter_sql is None
        or query_context.address_assurance_sql == "TRUE"
        or not _is_unified_address_table(query_context.address_table)
        or "geo_min_lat" not in query_context.parameter_map
        or "candidate_npis" in query_context.parameter_map
    ):
        return False
    try:
        radius_miles = float(query_context.parameter_map.get("geo_radius_miles") or 0.0)
    except TypeError, ValueError:
        return False
    return (
        0.0 < radius_miles <= _ZCTA_ZIP5_MAX_RADIUS_MILES
        and query_context.has_spatial_identity_coherence
        and "addr.type IN ('primary', 'secondary', 'practice', 'site')" in query_context.address_filter_sql
    )


def _zcta_zip_state_map_sql(fenced_filter_sql: str) -> tuple[str, str]:
    """Pre-materialize live postal-state pairs for eligible ZCTAs to replace per-row lookups."""
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    canonical_zip_sql = geo_policy._canonical_zip_state_sql("addr", schema)
    if canonical_zip_sql not in fenced_filter_sql:
        return "", fenced_filter_sql
    bindings = geo_policy._reference_bindings(schema)
    geo_zip_relation = geo_projection.projection_dependency_relation_sql(
        schema, f"{schema}.geo_zip_lookup", dependency_bindings=bindings
    )
    zip_state_relation = geo_policy._reference_relation(schema, "zip_state")
    cte_sql = f"""eligible_zip_state_map AS MATERIALIZED (
    SELECT COALESCE(jsonb_object_agg(valid_key, true), '{{}}'::jsonb) AS keys
    FROM (
        SELECT BTRIM(az.zip_code) || '|' || UPPER(BTRIM(COALESCE(az.state, ''))) || '|' || UPPER(BTRIM(COALESCE(az.state, ''))) AS valid_key
        FROM eligible_zips ez JOIN {geo_zip_relation} az ON az.zip_code = ez.zip5
        UNION
        SELECT BTRIM(az.zip_code) || '|' || UPPER(BTRIM(COALESCE(az.state, ''))) || '|' || UPPER(BTRIM(COALESCE(az.state_name, ''))) AS valid_key
        FROM eligible_zips ez JOIN {geo_zip_relation} az ON az.zip_code = ez.zip5
        UNION
        SELECT BTRIM(azs.zip) || '|' || UPPER(BTRIM(COALESCE(azs.stusps, ''))) || '|' || UPPER(BTRIM(COALESCE(azs.stusps, ''))) AS valid_key
        FROM eligible_zips ez JOIN {zip_state_relation} azs ON azs.zip = ez.zip5
    ) pairs
), """
    lookup_sql = (
        "((SELECT keys FROM eligible_zip_state_map) ? ("
        "BTRIM(COALESCE(addr.zip5, '')) || '|' || "
        "UPPER(BTRIM(COALESCE(addr.state_code, ''))) || '|' || "
        "UPPER(BTRIM(COALESCE(addr.state_name, '')))))"
    )
    return cte_sql, fenced_filter_sql.replace(canonical_zip_sql, lookup_sql)


def _zcta_filtered_assurance_ctes_sql(
    query_context: _MembershipLocationQuery,
    fenced_filter_sql: str,
) -> str:
    """Split NPPES-projected assurance before deduplicated live MRF/CMS checks."""
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    expected_projected = geo_projection.projected_assured_address_sql("addr", schema_name=schema)
    fallback_assurance_sql = geo_projection.projected_non_nppes_assurance_sql("addr", schema_name=schema)
    if (
        expected_projected is not None
        and fallback_assurance_sql is not None
        and query_context.address_assurance_sql == expected_projected
    ):
        return _MEMBERSHIP_ZCTA_FILTERED_PROJECTED_ASSURANCE_CTES_SQL.format(
            address_table=query_context.address_table,
            fenced_address_filter_sql=fenced_filter_sql,
            fallback_assurance_sql=fallback_assurance_sql,
            geo_assurance_version=geo_projection.GEO_ASSURANCE_VERSION,
            geo_evidence_nppes=geo_projection.GEO_EVIDENCE_NPPES,
        )
    return _MEMBERSHIP_ZCTA_FILTERED_DEFAULT_ASSURANCE_CTES_SQL.format(
        address_table=query_context.address_table,
        fenced_address_filter_sql=fenced_filter_sql,
        address_assurance_sql=query_context.address_assurance_sql,
    )


def _membership_zcta_npi_sql(query_context: _MembershipLocationQuery) -> str:
    """Render a ZCTA-driven distinct-NPI reverse-geo scan without KNN or JSONB."""
    exact_zip_union_sql = (
        "\n        UNION ALL\n        SELECT CAST(:zip5 AS varchar) AS zip5, 0.0::double precision AS zip_dist_sq"
        if "zip5" in query_context.parameter_map
        else ""
    )
    fenced_filter_sql = _fenced_bbox_address_filter_sql(query_context)
    eligible_zip_state_map_cte_sql, fenced_filter_sql = _zcta_zip_state_map_sql(fenced_filter_sql)
    sc_provider_filter_sql = _sc_provider_filter_sql(query_context)
    if sc_provider_filter_sql != "TRUE":
        return _MEMBERSHIP_ZCTA_FILTERED_NPI_SQL.format(
            zcta_relation_sql=query_context.zcta_relation_sql,
            exact_zip_union_sql=exact_zip_union_sql,
            eligible_zip_state_map_cte_sql=eligible_zip_state_map_cte_sql,
            address_table=query_context.address_table,
            npi_scope_table=query_context.npi_scope_table,
            zin_provider_filter_sql=_rebound_provider_filter_sql(query_context, "zin"),
            filtered_assurance_ctes_sql=_zcta_filtered_assurance_ctes_sql(query_context, fenced_filter_sql),
        )
    return _MEMBERSHIP_ZCTA_NPI_SQL.format(
        zcta_relation_sql=query_context.zcta_relation_sql,
        exact_zip_union_sql=exact_zip_union_sql,
        eligible_zip_state_map_cte_sql=eligible_zip_state_map_cte_sql,
        address_table=query_context.address_table,
        npi_scope_table=query_context.npi_scope_table,
        sc_provider_filter_sql=sc_provider_filter_sql,
        fenced_address_filter_sql=fenced_filter_sql,
        address_assurance_sql=query_context.address_assurance_sql,
    )


def _membership_npi_sql(query_context: _MembershipLocationQuery) -> str:
    """Render the correlated source-assured NPI eligibility lookup."""

    return _MEMBERSHIP_NPI_SQL.format(
        address_table=query_context.address_table,
        npi_scope_table=query_context.npi_scope_table,
        address_filter_sql=query_context.address_filter_sql,
        address_assurance_sql=query_context.address_assurance_sql,
        distance_sql=query_context.distance_sql,
    )


async def _execute_membership_location_sql(
    session: Any,
    query_context: _MembershipLocationQuery,
    location_sql: str,
    *,
    offset: int,
) -> list[dict[str, Any]]:
    """Execute location SQL while containing temporary KNN planner settings."""

    prior_planner_settings = None
    candidate_npis = query_context.parameter_map.get("candidate_npis") or ()
    uses_large_npi_scope = len(candidate_npis) > _MEMBERSHIP_KNN_SPARSE_SCOPE_LIMIT
    if offset == 0 and (query_context.knn_order_sql is not None or uses_large_npi_scope):
        prior_planner_settings = await serving_override("_enable_serial_knn_planning", _enable_serial_knn_planning)(
            session
        )
    query_result = await session.execute(text(location_sql), query_context.parameter_map)
    try:
        return [_row_mapping(query_row) for query_row in query_result]
    finally:
        if prior_planner_settings is not None:
            await serving_override("_restore_knn_planning", _restore_knn_planning)(session, prior_planner_settings)
