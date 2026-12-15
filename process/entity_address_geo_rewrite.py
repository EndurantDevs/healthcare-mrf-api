# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Write a fully reclassified private address stage directly into its durable heap."""

from __future__ import annotations

import re
from dataclasses import dataclass

from api import ptg2_geo_projection as geo_projection
from api.ptg2_geo_policy import (
    provider_address_identity_coherence_sql,
    provider_address_identity_reference_joins_sql,
    provider_address_point_coherence_sql,
    provider_address_point_reference_join_sql,
)
from db.models.entity_address_unified import has_supported_address_storage_columns


def _geo_projection_reference_sql(db_schema: str, *, dependency_bindings=None) -> tuple[str, str, str]:
    """Build the exact legacy identity predicate and point join for projection."""

    identity_joins_sql = provider_address_identity_reference_joins_sql(
        "target",
        schema_name=db_schema,
        geo_zip_alias="projection_geo_zip",
        zip_state_alias="projection_zip_state",
        dependency_bindings=dependency_bindings,
    )
    identity_predicate_sql = provider_address_identity_coherence_sql(
        "target",
        schema_name=db_schema,
        use_projection=False,
        reference_aliases=("projection_geo_zip", "projection_zip_state"),
    )
    point_join_sql = provider_address_point_reference_join_sql(
        "target",
        zcta_alias="projection_zcta",
        schema_name=db_schema,
        dependency_bindings=dependency_bindings,
    )
    point_predicate_sql = provider_address_point_coherence_sql(
        "target",
        use_projection=False,
        zcta_alias="projection_zcta",
    )
    return identity_joins_sql, identity_predicate_sql, f"LEFT {point_join_sql} AND {point_predicate_sql}"


def _geo_projection_filter_sql(*, force: bool) -> str:
    """Select every row for reused stages, otherwise only stale projections."""

    valid_source_ids = ", ".join(str(source_id) for source_id in geo_projection.GEO_EVIDENCE_SOURCE_IDS)
    return (
        "TRUE"
        if force
        else f"""(
                target.geo_assurance_version = {geo_projection.GEO_ASSURANCE_VERSION}
            AND target.geo_evidence_source_id IN ({valid_source_ids})
            AND target.geo_identity_coherent IS NOT NULL
            AND target.geo_point_coherent IS NOT NULL
         ) IS NOT TRUE"""
    )


_MIN_TID_CHUNK_PAGES = 4_096
_MAX_TID_CHUNK_PAGES = 65_536
_DEFAULT_TID_CHUNK_PAGES = 40_000
_TID_CHUNK_REFERENCE_WORK_MEM_BYTES = 256 * 1024 * 1024


def projection_targets_cte_sql(db_schema: str, stage_table: str, *, force: bool, dependency_bindings) -> str:
    """Read each selected stage row once with its spatial coherence and stored projection."""

    identity_joins_sql, identity_predicate_sql, point_join_sql = _geo_projection_reference_sql(
        db_schema, dependency_bindings=dependency_bindings
    )
    return f"""projection_targets AS MATERIALIZED (
        SELECT
            target.ctid AS stage_ctid,
            target.location_key,
            target.npi,
            target.address_key,
            target.premise_key,
            target.address_source_mask,
            target.geo_evidence_source_id AS stored_evidence_source_id,
            target.geo_identity_coherent AS stored_identity_coherent,
            target.geo_point_coherent AS stored_point_coherent,
            target.geo_assurance_version AS stored_assurance_version,
            COALESCE({identity_predicate_sql}, FALSE) AS geo_identity_coherent,
            (projection_zcta.zcta5ce IS NOT NULL) AS geo_point_coherent
          FROM {db_schema}.{stage_table} AS target
          {identity_joins_sql}
          {point_join_sql}
         WHERE {_geo_projection_filter_sql(force=force)}
    )"""


def is_fresh_stage(stage: str, context: dict | None) -> bool:
    """Only ordinary full builds create an expendable, unlogged main stage."""
    return bool(
        context
        and context.get("refresh_mode") == "full"
        and context.get("stage_prepared")
        and context.get("unlogged_stage")
        and not context.get("stage_reused")
        and stage != "entity_address_unified_old"
        and re.fullmatch(r"entity_address_unified_[a-z0-9]{1,32}", stage)
    )


@dataclass(frozen=True)
class _GeoCopyPlan:
    """Validated identifiers and column projection for one isolated geo stage rewrite."""

    schema: str
    stage: str
    compact: str
    changes: str
    select_sql: str


async def _has_stage_ctid(database, changes: str) -> bool:
    """Return True when the temporary classification table carries stage_ctid."""
    return bool(
        await database.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass(format('pg_temp.%I', CAST(:changes AS text)))
                   AND attname = 'stage_ctid'
                   AND attnum > 0
                   AND NOT attisdropped
            )
            """,
            changes=changes,
        )
    )


async def _tid_chunk_page_size(database) -> int:
    """Size sequential TID chunks so each hash table fits comfortably inside work_mem."""
    work_mem_bytes = await database.scalar("SELECT pg_size_bytes(current_setting('work_mem'))")
    if not work_mem_bytes or int(work_mem_bytes) <= 0:
        return _DEFAULT_TID_CHUNK_PAGES
    scaled_pages = (_DEFAULT_TID_CHUNK_PAGES * int(work_mem_bytes)) // _TID_CHUNK_REFERENCE_WORK_MEM_BYTES
    return max(_MIN_TID_CHUNK_PAGES, min(_MAX_TID_CHUNK_PAGES, int(scaled_pages)))


def _tid_chunk_insert_sql(copy_plan: _GeoCopyPlan, start_page: int, end_page: int | None) -> str:
    """Build one sequential TID-range chunk insert that avoids random stage index scans."""
    start_tid = f"'({start_page},0)'::tid"
    if end_page is not None:
        end_tid = f"'({end_page},0)'::tid"
        bounds_sql = (
            f"s.ctid >= {start_tid} AND s.ctid < {end_tid} AND c.stage_ctid >= {start_tid} AND c.stage_ctid < {end_tid}"
        )
    else:
        bounds_sql = f"s.ctid >= {start_tid} AND c.stage_ctid >= {start_tid}"
    return (
        f"INSERT INTO {copy_plan.schema}.{copy_plan.compact} SELECT {copy_plan.select_sql} "
        f"FROM {copy_plan.schema}.{copy_plan.stage} s JOIN pg_temp.{copy_plan.changes} c "
        "ON s.ctid = c.stage_ctid AND s.location_key = c.location_key "
        f"WHERE {bounds_sql}"
    )


async def _copy_by_tid_ranges(
    database,
    copy_plan: _GeoCopyPlan,
    *,
    pages_per_chunk: int | None = None,
) -> int:
    """Copy the locked stage sequentially in bounded TID ranges without temp spill."""
    await database.status(f"ANALYZE {copy_plan.schema}.{copy_plan.stage}")
    total_pages = int(
        await database.scalar(
            "SELECT GREATEST(1, pg_relation_size(to_regclass(format('%I.%I', CAST(:schema AS text), CAST(:stage AS text)))) "
            "/ current_setting('block_size')::bigint)",
            schema=copy_plan.schema,
            stage=copy_plan.stage,
        )
        or 1
    )
    chunk_pages = pages_per_chunk if pages_per_chunk and pages_per_chunk > 0 else await _tid_chunk_page_size(database)
    if total_pages > chunk_pages:
        await database.status(
            f"CREATE INDEX ON pg_temp.{copy_plan.changes} USING brin (stage_ctid) WITH (pages_per_range = 32)"
        )
    await database.status(f"ANALYZE pg_temp.{copy_plan.changes}")
    await database.status("SET LOCAL enable_nestloop = off")
    inserted_rows = 0
    for start_page in range(0, total_pages, chunk_pages):
        end_page = start_page + chunk_pages if start_page + chunk_pages < total_pages else None
        chunk_sql = _tid_chunk_insert_sql(copy_plan, start_page, end_page)
        inserted_rows += int(await database.status(chunk_sql) or 0)
    await database.status("SET LOCAL enable_nestloop TO DEFAULT")
    return inserted_rows


async def _copy_by_location_key(database, copy_plan: _GeoCopyPlan) -> int:
    """Fallback sequential hash-join copy for callers without stage_ctid."""
    await database.status(f"ANALYZE pg_temp.{copy_plan.changes}")
    for flag in ("enable_nestloop", "enable_indexscan", "enable_bitmapscan"):
        await database.status(f"SET LOCAL {flag} = off")
    inserted_rows = int(
        await database.status(
            f"INSERT INTO {copy_plan.schema}.{copy_plan.compact} SELECT {copy_plan.select_sql} "
            f"FROM {copy_plan.schema}.{copy_plan.stage} s JOIN pg_temp.{copy_plan.changes} c USING (location_key)"
        )
        or 0
    )
    for flag in ("enable_nestloop", "enable_indexscan", "enable_bitmapscan"):
        await database.status(f"SET LOCAL {flag} TO DEFAULT")
    return inserted_rows


async def copy_if_complete(
    database,
    schema,
    stage,
    compact,
    changes,
    *,
    pages_per_chunk: int | None = None,
) -> int | None:
    """Load an isolated unindexed heap sequentially, then validate and build the primary key."""
    columns = await database.scalar(
        """
        SELECT array_agg(column_name::text ORDER BY ordinal_position)
          FROM information_schema.columns
         WHERE table_schema = :schema AND table_name = :stage
           AND (SELECT count(*) FROM pg_indexes WHERE schemaname = :schema AND tablename = :stage) = 1
        """,
        schema=schema,
        stage=stage,
    )
    if not has_supported_address_storage_columns(columns or ()):
        return None
    changed = await database.scalar(f"SELECT count(*) FROM pg_temp.{changes}")
    if not changed or changed != await database.scalar(f"SELECT count(*) FROM {schema}.{stage}"):
        return None

    await database.status(
        f"CREATE TABLE {schema}.{compact} (LIKE {schema}.{stage} INCLUDING ALL EXCLUDING INDEXES) "
        "WITH (autovacuum_enabled = false, toast.autovacuum_enabled = false)"
    )
    replacement_by_column = {
        "geo_assurance_version": str(geo_projection.GEO_ASSURANCE_VERSION),
        "geo_evidence_source_id": "c.geo_evidence_source_id",
        "geo_identity_coherent": "c.geo_identity_coherent",
        "geo_point_coherent": "c.geo_point_coherent",
    }
    select_sql = ", ".join(replacement_by_column.get(name, f's."{name}"') for name in columns)
    copy_plan = _GeoCopyPlan(schema=schema, stage=stage, compact=compact, changes=changes, select_sql=select_sql)
    if await _has_stage_ctid(database, changes):
        inserted = await _copy_by_tid_ranges(database, copy_plan, pages_per_chunk=pages_per_chunk)
    else:
        inserted = await _copy_by_location_key(database, copy_plan)
    if inserted != changed:
        raise RuntimeError("Geo assurance copy did not cover the full stage")
    # Building the PK after bulk heap load rejects duplicates while avoiding random B-tree writes.
    await database.status(f"ALTER TABLE {schema}.{compact} ADD PRIMARY KEY (location_key)")
    return inserted


async def replace_stage(database, schema, stage, compact):
    """Switch only the private candidate, inside the projection and receipt transaction."""
    await database.status(f"LOCK TABLE {schema}.{stage} IN ACCESS EXCLUSIVE MODE NOWAIT")
    await database.status(f"DROP TABLE {schema}.{stage} RESTRICT")
    await database.status(f"ALTER TABLE {schema}.{compact} RENAME TO {stage}")
