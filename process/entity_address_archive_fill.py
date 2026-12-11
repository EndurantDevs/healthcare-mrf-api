# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Archive the addresses a refresh keys, so every source's rows can move to their current key."""

from __future__ import annotations

import logging

from db.plan_release_storage import storage_relation
from process import entity_address_batch as batches
from process import entity_address_candidate_preparation as candidate_preparation
from process.ext import address_batch_stage as stage
from process.ext.address_alias_sql import ADDRESS_ALIAS_TABLE
from process.ext.address_canon import _is_env_enabled, resolve_into_archive
from process.provider_directory_address_overlay_archive import (
    ADDRESS_COLUMNS_BY_FIELD,
    ARCHIVE_TABLE,
    JUNK_STATES_SQL,
    RESOLVE_TIMEOUT,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

PHASE = "entity-address-unified archiving missing addresses"
# Source bit and display priority each importer uses itself: a row added here reads as if its import had added it.
SOURCE_BIT_AND_PRIORITY = {
    "nppes": (1, 0),
    "cms_doctors": (2, 1),
    "provider_enrollment_ffs": (4, 2),
    "provider_enrollment_ffs_address": (4, 2),
    "facility_anchor": (8, 4),
    "mrf": (16, 5),
    "provider_directory_fhir": (128, 6),
    "cms_npd": (256, 7),
}


def is_stored_key_preferred() -> bool:
    """Tell whether a row's stored key wins over the key computed from its address."""
    return _is_env_enabled("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", True)


def publish_metrics(context):
    """Report what the refresh changed in the address archive."""
    counter_names = (
        "archive_coordinate_backfill_rows",
        "archive_coordinate_same_key_backfill_rows",
        "archive_coordinate_inherited_rows",
        "archive_coordinate_ambiguous_rows",
    )
    metrics_by_name = {name: int(context.get(name) or 0) for name in counter_names}
    return metrics_by_name | {"address_archive_fill": context.get("address_archive_fill") or {}}


def _wanted_sql(wanted_ref, cache, archive_ref, alias_ref):
    """Select computed keys whose archive row is absent, or present without coordinates."""
    return f"""
        CREATE UNLOGGED TABLE {wanted_ref} AS
        SELECT cached.lookup_key, cached.computed_key, archived.address_key IS NULL AS is_missing
          FROM (
                SELECT lookup_key, (native_fields->>'address_key')::uuid AS computed_key FROM {cache} AS cache_rows
          ) AS cached
          LEFT JOIN {archive_ref} AS archived ON archived.address_key = cached.computed_key
         WHERE cached.computed_key IS NOT NULL
           AND (archived.address_key IS NULL OR (archived.merged_into IS NULL AND archived.lat IS NULL))
           AND NOT EXISTS (
                SELECT 1 FROM {alias_ref} AS active_alias
                 WHERE active_alias.source_address_key = cached.computed_key AND active_alias.revoked_at IS NULL
           );
    """


def _gaps_sql(gaps_ref, wanted_ref, raw_ref):
    """Attach the source and stored key of the raw rows that carry each wanted address."""
    fields = ",".join(f"raw.{field}" for field in stage.ADDRESS_FIELDS)
    lookup = stage.lookup_key_sql([f"raw.{field}" for field in stage.ADDRESS_FIELDS])
    return f"""
        CREATE UNLOGGED TABLE {gaps_ref} AS
        SELECT DISTINCT split_part(raw.address_source, ':', 1) AS address_source, {fields},
               raw.address_key AS stored_key, wanted.computed_key, wanted.is_missing
          FROM {raw_ref} AS raw
          JOIN {wanted_ref} AS wanted ON wanted.lookup_key = {lookup}
         WHERE raw.address_source <> 'ptg'
           AND UPPER(BTRIM(COALESCE(raw.state_name, ''))) NOT IN ({JUNK_STATES_SQL})
           AND (wanted.is_missing OR raw.address_key <> wanted.computed_key);
    """


def _copy_coordinates_sql(gaps_ref, archive_ref):
    """Keep a re-keyed address on the map: its old key's row holds the same place's coordinates."""
    columns = "lat,long,place_id,geo_source,geocode_source,geocode_quality,geocoded_at".split(",")
    return f"""
        UPDATE {archive_ref} AS target
           SET {",".join(f"{column} = donor.{column}" for column in columns)}
          FROM (
                SELECT DISTINCT ON (gap.computed_key) gap.computed_key, archived.zip5, archived.state_code,
                       {",".join(f"archived.{column}" for column in columns)}
                  FROM {gaps_ref} AS gap
                  JOIN {archive_ref} AS archived ON archived.address_key = gap.stored_key
                 WHERE archived.lat IS NOT NULL AND archived.long IS NOT NULL
                 ORDER BY gap.computed_key, archived.geocoded_at DESC NULLS LAST, archived.address_key
          ) AS donor
         WHERE target.address_key = donor.computed_key
           AND target.zip5 = donor.zip5
           AND target.state_code = donor.state_code
           AND target.merged_into IS NULL
           AND target.lat IS NULL
           AND target.long IS NULL;
    """


async def _missing_by_source(sql, gaps_ref, archive_ref):
    """Count the distinct addresses of each source that have no archive row at this moment."""
    counted_rows = await sql.db.all(
        f"""
        SELECT gap.address_source, count(DISTINCT gap.computed_key)
          FROM {gaps_ref} AS gap
         WHERE gap.is_missing
           AND NOT EXISTS (SELECT 1 FROM {archive_ref} AS archived WHERE archived.address_key = gap.computed_key)
         GROUP BY gap.address_source;
        """
    )
    return {str(counted_row[0]): int(counted_row[1]) for counted_row in counted_rows}


async def _archive_source(sql, schema, gaps_ref, source_name, scratch_name):
    """Resolve one source's missing addresses; the empty key makes the resolver compute the current one."""
    source_bit, priority = SOURCE_BIT_AND_PRIORITY[source_name]
    fields = ",".join(stage.ADDRESS_FIELDS)
    await sql.db.status(
        f"CREATE UNLOGGED TABLE {storage_relation(schema, scratch_name)} AS "
        f"SELECT DISTINCT NULL::uuid AS address_key,{fields} FROM {gaps_ref} "
        f"WHERE is_missing AND address_source = '{source_name}';"
    )
    return await resolve_into_archive(
        scratch_name,
        ADDRESS_COLUMNS_BY_FIELD,
        source_bit=source_bit,
        priority=priority,
        schema=schema,
        archive_table=ARCHIVE_TABLE,
        timeout=RESOLVE_TIMEOUT,
        gate_sample_limit=0,
        zip_restore_complete=True,
    )


async def _skip_reason(sql, schema, cache):
    if is_stored_key_preferred():
        return "stored_keys_preferred"
    if batches._is_admitted_scope() or candidate_preparation.table_name(ARCHIVE_TABLE) != ARCHIVE_TABLE:
        return "archive_not_writable"
    if not await sql._has_table(schema, ARCHIVE_TABLE):
        return "archive_absent"
    return "no_native_keys" if cache is None else None


async def _fill(sql, schema, gaps_ref, take_scratch, *, phase_options):
    archive_ref = storage_relation(schema, ARCHIVE_TABLE)
    missing_by_source = await _missing_by_source(sql, gaps_ref, archive_ref)
    inserted_by_source = {}
    failed_sources = []
    sql_keyed_sources = []
    for source_name in SOURCE_BIT_AND_PRIORITY:
        if source_name not in missing_by_source:
            continue
        try:
            stats = await _archive_source(sql, schema, gaps_ref, source_name, take_scratch())
        except Exception:
            # The rows keep their stored key and are counted below: one bad address must not stop the refresh.
            logger.exception("Could not archive the missing %s addresses", source_name)
            failed_sources.append(source_name)
            continue
        inserted_by_source[source_name] = stats.inserted
        # Without a current native canonicalizer the resolver falls back to the SQL rules with only a log line.
        if not stats.reason_buckets.get("canonical_materializer_rust"):
            sql_keyed_sources.append(source_name)
    coordinates_copied = await sql._run_sql_phase(_copy_coordinates_sql(gaps_ref, archive_ref), **phase_options)
    return {
        "missing": missing_by_source,
        "inserted": inserted_by_source,
        "coordinates_copied": int(coordinates_copied or 0),
        "still_missing": await _missing_by_source(sql, gaps_ref, archive_ref),
        "failed_sources": failed_sources,
        "sql_keyed_sources": sql_keyed_sources,
    }


async def archive_missing_addresses(sql, schema, raw_table, *, context, run_id):
    """Archive every current key the raw rows need, before those rows look up their archive address."""
    cache = batches._TABLE.get()
    if reason := await _skip_reason(sql, schema, cache):
        context["address_archive_fill"] = {"skipped": reason}
        return
    scratch_names = []

    def take_scratch():
        """Name a scratch table that the terminal-run reaper also finds."""
        scratch_names.append(batches.scratch_name(sql, raw_table, "_archive_fill"))
        return scratch_names[-1]

    phase_options_map = dict(context=context, run_id=run_id, phase=PHASE, emit_start=True)
    wanted_ref = storage_relation(schema, take_scratch())
    gaps_ref = storage_relation(schema, take_scratch())
    archive_ref = storage_relation(schema, ARCHIVE_TABLE)
    alias_ref = storage_relation(schema, ADDRESS_ALIAS_TABLE)
    try:
        await sql._run_sql_phase(_wanted_sql(wanted_ref, cache, archive_ref, alias_ref), **phase_options_map)
        await sql.db.status(f"ANALYZE {wanted_ref};")
        raw_ref = storage_relation(schema, raw_table)
        await sql._run_sql_phase(_gaps_sql(gaps_ref, wanted_ref, raw_ref), **phase_options_map)
        await sql.db.status(f"ANALYZE {gaps_ref};")
        metrics = await _fill(sql, schema, gaps_ref, take_scratch, phase_options=phase_options_map)
        metrics["unchecked"] = int(
            await sql.db.scalar(f"SELECT count(*) FROM {cache} AS cache_rows WHERE native_fields IS NULL;") or 0
        )
    finally:
        for name in scratch_names:
            await drain_operation(
                batches._drop_live(sql.db, storage_relation(schema, name)), preserve_cancellation=True
            )
    context["address_archive_fill"] = metrics
    logger.info("EntityAddressUnified address archive fill: %s", metrics)
    if metrics["still_missing"]:
        message = f"addresses without a current archive row: {metrics['still_missing']}"
        logger.warning("EntityAddressUnified %s", message)
        if run_id:
            sql.enqueue_live_progress(
                run_id=run_id,
                importer="entity-address-unified",
                status="warning",
                phase=PHASE,
                unit="addresses",
                message=message,
            )
