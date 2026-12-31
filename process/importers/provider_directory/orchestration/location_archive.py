# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory location archive staging, OpenAddresses backfill, and publication."""

from __future__ import annotations

import hashlib
import os
import time
from typing import Any

from db.models import db
from process.ext.address_canon import resolve_into_archive
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount

__all__ = (
    "_backfill_archive_openaddresses_coordinates",
    "_location_archive_stage_table_name",
    "_provider_directory_location_archive_scope_sql",
    "_provider_directory_openaddresses_archive_backfill_sql",
    "provider_directory_location_archive_stage_sql",
    "publish_provider_directory_location_archive",
)


def _location_archive_stage_table_name(run_id: str | None = None) -> str:
    raw = run_id or f"{monolith_override('os', os).getpid()}_{monolith_override('time', time).time_ns()}"
    digest = monolith_override("hashlib", hashlib).sha1(raw.encode("utf-8", errors="ignore")).hexdigest()[:16]
    return f"{monolith_attr('PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_STAGE_PREFIX')}_{digest}"


def _provider_directory_location_archive_scope_sql(
    schema: str,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> tuple[str, str]:
    """Build the optional Location and Organization archive scopes."""

    location_scope_clauses: list[str] = []
    organization_scope_clauses: list[str] = []
    if seen_table:
        seen_ref = monolith_attr("_qt")(schema, seen_table)
        seen_run_filter = "AND seen.run_id = CAST(:run_id AS varchar)" if run_id is not None else ""
        location_scope_clauses.append(f"""EXISTS (
                SELECT 1
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = 'Location'
                   {seen_run_filter}
                   AND seen.source_id = loc.source_id
                   AND seen.resource_id = loc.resource_id
            )""")
        organization_scope_clauses.append(f"""EXISTS (
                SELECT 1
                  FROM {seen_ref} AS seen
                 WHERE seen.resource_type = 'Organization'
                   {seen_run_filter}
                   AND seen.source_id = organization.source_id
                   AND seen.resource_id = organization.resource_id
            )""")
    elif run_id is not None:
        location_scope_clauses.append("loc.last_seen_run_id = CAST(:run_id AS varchar)")
        organization_scope_clauses.append("organization.last_seen_run_id = CAST(:run_id AS varchar)")
    if source_ids:
        location_scope_clauses.append("loc.source_id = ANY(CAST(:source_ids AS varchar[]))")
        organization_scope_clauses.append("organization.source_id = ANY(CAST(:source_ids AS varchar[]))")
    return (
        "".join(f"\n           AND {clause}" for clause in location_scope_clauses),
        "".join(f"\n           AND {clause}" for clause in organization_scope_clauses),
    )


def provider_directory_location_archive_stage_sql(
    db_schema: str | None = None,
    stage_table: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    seen_table: str | None = None,
) -> str:
    """Build SQL for provider directory location archive stage."""

    schema = db_schema or monolith_attr("_schema")()
    stage = stage_table or monolith_override("_location_archive_stage_table_name", _location_archive_stage_table_name)()
    location_scope_sql, organization_scope_sql = monolith_override(
        "_provider_directory_location_archive_scope_sql", _provider_directory_location_archive_scope_sql
    )(
        schema,
        run_id=run_id,
        source_ids=source_ids,
        seen_table=seen_table,
    )
    return monolith_attr("_render_provider_directory_sql")(
        "provider_directory_location_archive_stage.sql",
        {
            "STAGE_REF": monolith_attr("_qt")(schema, stage),
            "LOCATION_REF": monolith_attr("_qt")(schema, "provider_directory_location"),
            "UUID_RE": r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
            "LOCATION_SCOPE_SQL": location_scope_sql,
            "SCHEMA_REF": monolith_attr("_q")(schema),
            "ORGANIZATION_REF": monolith_attr("_qt")(schema, "provider_directory_organization"),
            "ORGANIZATION_SCOPE_SQL": organization_scope_sql,
        },
    )


def _provider_directory_openaddresses_archive_backfill_sql(
    schema: str,
    stage_table: str,
    *,
    archive_table: str | None = None,
) -> str:
    """Build an exact-key, ambiguity-guarded OpenAddresses archive update."""
    archive_ref = monolith_attr("_qt")(schema, archive_table or "address_archive_v2")
    openaddresses_ref = monolith_attr("_qt")(schema, monolith_attr("PROVIDER_DIRECTORY_OPENADDRESSES_TABLE"))
    stage_ref = monolith_attr("_qt")(schema, stage_table)
    geo_source_type = monolith_attr("_qt")(schema, "address_archive_geo_source")
    return f"""
        WITH target_keys AS MATERIALIZED (
            SELECT archive.address_key
              FROM {stage_ref} AS stage_row
              JOIN {archive_ref} AS archive
                ON archive.address_key = stage_row.address_key
             WHERE archive.merged_into IS NULL
               AND archive.lat IS NULL
               AND archive.long IS NULL
        ),
        winners AS (
            SELECT target.address_key, candidate.*
              FROM target_keys AS target
              JOIN LATERAL (
                    SELECT avg(oa.lat)::numeric(11,8) AS lat,
                           avg(oa.long)::numeric(11,8) AS long,
                           min(oa.feature_id) AS place_id,
                           NULLIF(max(NULLIF(oa.accuracy, '')), '') AS accuracy
                      FROM {openaddresses_ref} AS oa
                     WHERE oa.address_key = target.address_key
                       AND ((oa.lat BETWEEN 24 AND 50 AND oa.long BETWEEN -125 AND -66)
                         OR (oa.lat BETWEEN 51 AND 72 AND oa.long BETWEEN -180 AND -129)
                         OR (oa.lat BETWEEN 18 AND 23 AND oa.long BETWEEN -161 AND -154)
                         OR (oa.lat BETWEEN 17 AND 19 AND oa.long BETWEEN -68 AND -64)
                         OR (oa.lat BETWEEN 13 AND 16 AND oa.long BETWEEN 144 AND 146)
                         OR (oa.lat BETWEEN -15 AND -10 AND oa.long BETWEEN -171 AND -168))
                    HAVING count(*) > 0
                       AND (count(*) = 1 OR (
                            max(oa.lat) - min(oa.lat) <= :coord_tolerance
                        AND max(oa.long) - min(oa.long) <= :coord_tolerance
                       ))
              ) AS candidate ON TRUE
        )
        UPDATE {archive_ref} AS archive
           SET lat = winners.lat,
               long = winners.long,
               place_id = COALESCE(archive.place_id, winners.place_id),
               geo_source = 'openaddresses'::{geo_source_type},
               geocode_source = 'openaddresses_address_key',
               geocode_quality = COALESCE(winners.accuracy, 'address_key_exact'),
               geocoded_at = now()
          FROM winners
         WHERE archive.address_key = winners.address_key
           AND archive.merged_into IS NULL
           AND archive.lat IS NULL
           AND archive.long IS NULL;
    """


async def _backfill_archive_openaddresses_coordinates(
    schema: str,
    stage_table: str,
    *,
    archive_table: str | None = None,
) -> int:
    """Fill null archive coordinates for staged FHIR keys from safe OA matches."""
    if not await monolith_attr("_is_table_present")(schema, monolith_attr("PROVIDER_DIRECTORY_OPENADDRESSES_TABLE")):
        return 0
    parsed_tolerance = monolith_attr("_parse_coordinate_number")(
        monolith_override("os", os).getenv("HLTHPRT_OPENADDRESSES_DUPLICATE_COORD_TOLERANCE")
    )
    coordinate_tolerance = (
        parsed_tolerance
        if parsed_tolerance is not None and parsed_tolerance >= 0
        else monolith_attr("DEFAULT_PROVIDER_DIRECTORY_OPENADDRESSES_COORD_TOLERANCE")
    )
    return monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            monolith_override(
                "_provider_directory_openaddresses_archive_backfill_sql",
                _provider_directory_openaddresses_archive_backfill_sql,
            )(schema, stage_table, archive_table=archive_table),
            coord_tolerance=coordinate_tolerance,
        )
    )


async def publish_provider_directory_location_archive(
    db_schema: str | None = None,
    *,
    run_id: str | None = None,
    source_ids: list[str] | tuple[str, ...] | None = None,
    stage_table: str | None = None,
    seen_table: str | None = None,
) -> dict[str, Any]:
    """Publish provider directory location archive for provider-directory serving."""
    schema = db_schema or monolith_attr("_schema")()
    if not await monolith_attr("_has_address_canon_functions")(schema):
        return {"skipped": True, "reason": "canonical_functions_unavailable"}
    if not await monolith_attr("_is_table_present")(schema, "address_archive_v2"):
        return {"skipped": True, "reason": "address_archive_v2_unavailable"}
    if not await monolith_attr("_is_table_present")(schema, "provider_directory_location"):
        return {"skipped": True, "reason": "provider_directory_location_unavailable"}
    stage = stage_table or monolith_override("_location_archive_stage_table_name", _location_archive_stage_table_name)(
        run_id
    )
    await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {monolith_attr('_qt')(schema, stage)};")
    try:
        await monolith_override("db", db).status(
            monolith_override(
                "provider_directory_location_archive_stage_sql", provider_directory_location_archive_stage_sql
            )(schema, stage, run_id=run_id, source_ids=source_ids, seen_table=seen_table),
            **(
                ({"run_id": run_id} if run_id is not None else {})
                | ({"source_ids": list(source_ids)} if source_ids else {})
            ),
        )
        await monolith_override("db", db).status(f"ANALYZE {monolith_attr('_qt')(schema, stage)};")
        async with monolith_attr("_provider_directory_active_artifact_dataset_transaction")():
            stats = await monolith_override("resolve_into_archive", resolve_into_archive)(
                stage,
                {
                    "first_line": "first_line",
                    "second_line": "second_line",
                    "city": "city_name",
                    "state": "state_name",
                    "zip": "postal_code",
                    "country": "COALESCE(NULLIF(country_code, ''), 'US')",
                },
                source_bit=monolith_attr("PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_SOURCE_BIT"),
                priority=monolith_attr("PROVIDER_DIRECTORY_ADDRESS_ARCHIVE_PRIORITY"),
                schema=schema,
                # The stage SQL requires a source-observed postal code for
                # every admitted row, so this path can attest strict lineage.
                strict_source_predicate="TRUE",
            )
            archive_metric_dict = dict(stats.__dict__)
            archive_metric_dict["openaddresses_coordinate_backfill_rows"] = await monolith_override(
                "_backfill_archive_openaddresses_coordinates", _backfill_archive_openaddresses_coordinates
            )(schema, stage)
        return archive_metric_dict
    finally:
        await monolith_override("db", db).status(f"DROP TABLE IF EXISTS {monolith_attr('_qt')(schema, stage)};")
