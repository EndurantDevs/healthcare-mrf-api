# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pruned, compact-v2-aware, bounded-parallel scratch staging for address_overlay builds."""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from db.plan_release_storage import storage_relation
from process import provider_directory_artifact_scope_projection as scope_projection
from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_named_edition as named_edition

DEFAULT_STAGING_CONCURRENCY = 6
MAX_STAGING_CONCURRENCY = 12
CTID_CHUNK_MIN_PAGES = 16_384
MAX_CTID_CHUNKS_PER_DATASET = 32

# Exact columns read by address_overlay SQL templates, native address batch staging,
# overlay location fallback, and NPI backfill repair.
OVERLAY_USED_COLUMNS_BY_TABLE: dict[str, frozenset[str]] = {
    "provider_directory_practitioner_role": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "npi",
            "active",
            "practitioner_ref",
            "location_refs",
            "healthcare_service_refs",
            "telecom",
            "updated_at",
        }
    ),
    "provider_directory_organization_affiliation": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "active",
            "organization_ref",
            "participating_organization_ref",
            "location_refs",
            "healthcare_service_refs",
            "telecom",
            "updated_at",
        }
    ),
    "provider_directory_healthcare_service": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "active",
            "location_refs",
        }
    ),
    "provider_directory_location": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "status",
            "mode",
            "first_line",
            "second_line",
            "city_name",
            "state_name",
            "state_code",
            "postal_code",
            "country_code",
            "telephone_number",
            "phone_number",
            "fax_number",
            "fax_number_digits",
            "addresses",
            "latitude",
            "longitude",
            "address_key",
            "updated_at",
        }
    ),
    "provider_directory_practitioner": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "npi",
            "active",
            "telecom",
            "addresses",
            "updated_at",
        }
    ),
    "provider_directory_organization": frozenset(
        {
            "source_id",
            "resource_id",
            "last_seen_run_id",
            "npi",
            "active",
            "telecom",
            "address_json",
            "updated_at",
        }
    ),
}

# Overlay component SQL scans role and affiliation heaps sequentially without PK lookups.
OVERLAY_SCAN_ONLY_TABLES: frozenset[str] = frozenset(
    {
        "provider_directory_practitioner_role",
        "provider_directory_organization_affiliation",
    }
)

_SERVICE_FALLBACK_TABLES: frozenset[str] = frozenset(
    {
        "provider_directory_practitioner_role",
        "provider_directory_organization_affiliation",
    }
)


@dataclass(frozen=True)
class DatasetStoragePlan:
    """Resolved physical storage layout for one published dataset during overlay staging."""

    is_compact_v2: bool
    heap_pages: int | None


def _compiled_column_type(column: Any) -> str:
    return str(column.type.compile(dialect=postgresql.dialect()))


def _null_column_sql(column: Any) -> str:
    return f"CAST(NULL AS {_compiled_column_type(column)})"


def _direct_locations_present_sql(payload_sql: str) -> str:
    return (
        f"(jsonb_typeof({payload_sql} -> 'location_refs') = 'array' "
        f"AND jsonb_array_length({payload_sql} -> 'location_refs') > 0)"
    )


def _needs_service_fallback_sql(payload_sql: str) -> str:
    return (
        f"(jsonb_typeof({payload_sql} -> 'location_refs') IS DISTINCT FROM 'array' "
        f"OR jsonb_array_length({payload_sql} -> 'location_refs') = 0)"
    )


def _compact_v2_updated_at_sql(base_json_sql: str, prov_json_sql: str) -> str:
    """Match compact_v2_resource_sql precedence where provenance fhir_meta overrides shared body."""
    raw_last_updated = (
        "TRIM("
        f"CASE WHEN {prov_json_sql} IS NOT NULL AND {prov_json_sql} ? 'fhir_meta' "
        f"THEN {prov_json_sql} #>> '{{fhir_meta,lastUpdated}}' "
        f"ELSE {base_json_sql} #>> '{{fhir_meta,lastUpdated}}' END)"
    )
    return (
        "COALESCE("
        f"CASE WHEN {raw_last_updated} ~ '{scope_projection._FHIR_INSTANT_RE}' "
        f"AND pg_catalog.pg_input_is_valid({raw_last_updated}, 'timestamp with time zone') "
        f"THEN (CAST({raw_last_updated} AS timestamptz) AT TIME ZONE 'UTC') END, "
        "dataset.published_at, dataset.validated_at, dataset.created_at)"
    )


def overlay_ordinary_resource_select_sql(
    directory: Any,
    model: Any,
    schema: str,
    dataset: Any = None,
    *,
    ctid_predicate: str = "",
) -> str:
    """Select only overlay-relevant columns from an ordinary dataset resource relation."""
    used_columns = OVERLAY_USED_COLUMNS_BY_TABLE.get(model.__tablename__)
    if used_columns is None:
        return directory._provider_directory_artifact_resource_select_sql(model, schema, dataset=dataset)
    should_prune_service_refs = model.__tablename__ in _SERVICE_FALLBACK_TABLES
    selected_expressions: list[str] = []
    for column in model.__table__.columns:
        column_name = str(column.name)
        quoted = directory._q(column_name)
        if column_name not in used_columns:
            selected_expressions.append(f"{_null_column_sql(column)} AS {quoted}")
        elif should_prune_service_refs and column_name == "healthcare_service_refs":
            selected_expressions.append(
                f"CASE WHEN {_direct_locations_present_sql(scope_projection.PARSED_PAYLOAD_SQL)} "
                f"THEN NULL::json "
                f"ELSE CAST({scope_projection.PARSED_PAYLOAD_SQL} -> 'healthcare_service_refs' AS json) "
                f"END AS {quoted}"
            )
        else:
            expr = scope_projection.payload_column_sql(column, scope_projection.PARSED_PAYLOAD_SQL)
            selected_expressions.append(f"{expr} AS {quoted}")
    header_ref = named_edition.artifact_resource_header_relation(directory, schema, dataset)
    resource_ref = named_edition.artifact_resource_input_relation(directory, schema, dataset)
    ctid_clause = f"\n           AND {ctid_predicate}" if ctid_predicate else ""
    return f"""
        WITH selected(source_id, dataset_id, evidence_run_id) AS (
            SELECT *
              FROM unnest(
                    CAST(:source_ids AS varchar[]),
                    CAST(:dataset_ids AS varchar[]),
                    CAST(:evidence_run_ids AS varchar[])
              )
        )
        SELECT {", ".join(selected_expressions)}
          FROM selected
          JOIN {header_ref} AS dataset
            ON dataset.dataset_id = selected.dataset_id
          JOIN {resource_ref} AS resource
            ON resource.dataset_id = selected.dataset_id
           AND resource.resource_type = :resource_type{ctid_clause}
          {scope_projection.PARSED_PAYLOAD_JOIN}
    """.strip()


def _compact_v2_column_expressions(
    directory: Any,
    model: Any,
    used_columns: frozenset[str],
    *,
    needs_service_fallback: bool,
) -> list[str]:
    """Build projected column expressions for one compact-v2 overlay staging query."""
    expressions: list[str] = []
    for column in model.__table__.columns:
        column_name = str(column.name)
        quoted = directory._q(column_name)
        if column_name not in used_columns:
            expressions.append(f"{_null_column_sql(column)} AS {quoted}")
        elif column_name == "updated_at":
            expressions.append(f"{_compact_v2_updated_at_sql('base_parsed.j', 'prov_parsed.j')} AS {quoted}")
        elif needs_service_fallback and column_name == "healthcare_service_refs":
            expressions.append(
                "CASE "
                "WHEN NOT base_parsed.needs_svc THEN NULL::json "
                "WHEN resource.service_field_state = 2 THEN to_json(svc.refs) "
                "WHEN resource.service_field_state = 1 THEN NULL::json "
                "ELSE CAST(base_parsed.j -> 'healthcare_service_refs' AS json) "
                f"END AS {quoted}"
            )
        else:
            expr = scope_projection.payload_column_sql(column, "base_parsed.j")
            expressions.append(f"{expr} AS {quoted}")
    return expressions


def _compact_v2_optional_joins(
    storage_schema: str,
    *,
    needs_updated_at: bool,
    needs_service_fallback: bool,
) -> tuple[str, list[str]]:
    """Build optional provenance and lazy service-reference joins plus integrity predicates."""
    blocks_ref = storage_relation(storage_schema, compact_edition.BODY_BLOCKS)
    ref_sets_ref = storage_relation(storage_schema, compact_edition.REFERENCE_SETS)
    tokens_ref = storage_relation(storage_schema, compact_edition.REFERENCE_TOKENS)
    join_clauses: list[str] = []
    where_predicates = ["sb.bodies[resource.shared_body_ordinal + 1] IS NOT NULL"]
    if needs_updated_at:
        join_clauses.append(
            f"""
          LEFT JOIN {blocks_ref} AS pb
            ON resource.block_ordinal >= 0
           AND (pb.dataset_id, pb.batch_ordinal, pb.block_ordinal)
               = (resource.dataset_id, resource.batch_ordinal, resource.block_ordinal)
         CROSS JOIN LATERAL (
            SELECT CASE WHEN resource.block_ordinal < 0 THEN NULL::jsonb
                        ELSE pb.bodies[resource.body_ordinal + 1]::jsonb END AS j
            OFFSET 0
         ) AS prov_parsed"""
        )
        where_predicates.append(
            "(resource.block_ordinal < 0 OR "
            "(pb.block_ordinal IS NOT NULL AND pb.bodies[resource.body_ordinal + 1] IS NOT NULL))"
        )
    if needs_service_fallback:
        join_clauses.append(
            f"""
          LEFT JOIN LATERAL (
            SELECT coalesce(
                     array_agg(t.reference_text ORDER BY e.ordinal) FILTER (WHERE e.ordinal IS NOT NULL),
                     ARRAY[]::text[]
                   ) AS refs,
                   count(t.token_id) AS matched,
                   cardinality(ss.token_ids) AS expected_count,
                   array_position(ss.token_ids, NULL) IS NULL AS has_no_nulls
              FROM {ref_sets_ref} AS ss
              LEFT JOIN LATERAL unnest(ss.token_ids) WITH ORDINALITY AS e(token_id, ordinal) ON TRUE
              LEFT JOIN {tokens_ref} AS t
                ON (t.dataset_id, t.token_id) = (ss.dataset_id, e.token_id)
             WHERE resource.service_field_state = 2
               AND base_parsed.needs_svc
               AND (ss.dataset_id, ss.set_id) = (resource.dataset_id, resource.service_set_id)
             GROUP BY ss.set_id, ss.token_ids
          ) AS svc ON TRUE"""
        )
        where_predicates.append(
            "(resource.service_field_state <> 2 OR NOT base_parsed.needs_svc "
            "OR (svc.expected_count IS NOT NULL AND svc.matched = svc.expected_count AND svc.has_no_nulls))"
        )
    return "".join(join_clauses), where_predicates


def compact_v2_overlay_select_sql(
    directory: Any,
    model: Any,
    schema: str,
    dataset: Any,
    *,
    ctid_predicate: str = "",
) -> str:
    """Read compact-v2 tables directly for address_overlay without expanding unused ref arrays."""
    storage_schema = getattr(dataset, "storage_schema", None)
    used_columns = OVERLAY_USED_COLUMNS_BY_TABLE.get(model.__tablename__)
    if not storage_schema or used_columns is None:
        return overlay_ordinary_resource_select_sql(directory, model, schema, dataset, ctid_predicate=ctid_predicate)
    needs_updated_at = "updated_at" in used_columns
    needs_service_fallback = model.__tablename__ in _SERVICE_FALLBACK_TABLES
    selected_expressions = _compact_v2_column_expressions(
        directory, model, used_columns, needs_service_fallback=needs_service_fallback
    )
    optional_joins, where_predicates = _compact_v2_optional_joins(
        storage_schema,
        needs_updated_at=needs_updated_at,
        needs_service_fallback=needs_service_fallback,
    )
    header_ref = named_edition.artifact_resource_header_relation(directory, schema, dataset)
    aliases_ref = storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES)
    shared_ref = storage_relation(storage_schema, compact_edition.SHARED_BODIES)
    base_select = (
        f"SELECT j, {_needs_service_fallback_sql('j')} AS needs_svc "
        "FROM (SELECT sb.bodies[resource.shared_body_ordinal + 1]::jsonb AS j) AS raw_base OFFSET 0"
        if needs_service_fallback
        else "SELECT sb.bodies[resource.shared_body_ordinal + 1]::jsonb AS j OFFSET 0"
    )
    ctid_clause = f"\n           AND {ctid_predicate}" if ctid_predicate else ""
    return f"""
        WITH selected(source_id, dataset_id, evidence_run_id) AS (
            SELECT *
              FROM unnest(
                    CAST(:source_ids AS varchar[]),
                    CAST(:dataset_ids AS varchar[]),
                    CAST(:evidence_run_ids AS varchar[])
              )
        )
        SELECT {", ".join(selected_expressions)}
          FROM selected
          JOIN {header_ref} AS dataset
            ON dataset.dataset_id = selected.dataset_id
          JOIN {aliases_ref} AS resource
            ON resource.dataset_id = selected.dataset_id
           AND resource.resource_type = :resource_type{ctid_clause}
          JOIN {shared_ref} AS sb
            ON (sb.dataset_id, sb.shared_block_ordinal) = (resource.dataset_id, resource.shared_block_ordinal)
         CROSS JOIN LATERAL ({base_select}) AS base_parsed{optional_joins}
         WHERE {" AND ".join(where_predicates)}
    """.strip()


async def inspect_dataset_storage(
    session: Any,
    directory: Any,
    schema: str,
    dataset: Any,
) -> DatasetStoragePlan:
    """Inspect whether a dataset uses compact-v2 storage and how many heap pages its table has."""
    if not hasattr(session, "execute"):
        return DatasetStoragePlan(is_compact_v2=False, heap_pages=None)
    storage_schema = getattr(dataset, "storage_schema", None)
    is_v2 = False
    if storage_schema is not None:
        format_ref = storage_relation(storage_schema, compact_edition.FORMAT_TABLE)
        aliases_ref = storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES)
        shared_ref = storage_relation(storage_schema, compact_edition.SHARED_BODIES)
        blocks_ref = storage_relation(storage_schema, compact_edition.BODY_BLOCKS)
        sets_ref = storage_relation(storage_schema, compact_edition.REFERENCE_SETS)
        tokens_ref = storage_relation(storage_schema, compact_edition.REFERENCE_TOKENS)
        presence = (
            await session.execute(
                text(
                    "SELECT to_regclass(:fmt) IS NOT NULL AS has_fmt, "
                    "to_regclass(:aliases) IS NOT NULL AS has_aliases, "
                    "to_regclass(:shared) IS NOT NULL AS has_shared, "
                    "to_regclass(:blocks) IS NOT NULL AS has_blocks, "
                    "to_regclass(:sets) IS NOT NULL AS has_sets, "
                    "to_regclass(:tokens) IS NOT NULL AS has_tokens"
                ),
                {
                    "fmt": format_ref,
                    "aliases": aliases_ref,
                    "shared": shared_ref,
                    "blocks": blocks_ref,
                    "sets": sets_ref,
                    "tokens": tokens_ref,
                },
            )
        ).first()
        if presence is not None and all(presence):
            fmt_rows = (await session.execute(text(f"SELECT format_id FROM {format_ref} LIMIT 2"))).all()
            is_v2 = len(fmt_rows) == 1 and fmt_rows[0][0] == compact_v2.COMPACT_V2_FORMAT

    target_relation = (
        storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES)
        if is_v2 and storage_schema is not None
        else named_edition.artifact_resource_input_relation(directory, schema, dataset)
    )
    meta = (
        await session.execute(
            text(
                "SELECT c.relkind::text, "
                "(pg_catalog.pg_relation_size(c.oid) / current_setting('block_size')::bigint)::bigint "
                "FROM pg_catalog.pg_class c WHERE c.oid = to_regclass(:relation)"
            ),
            {"relation": target_relation},
        )
    ).first()
    if meta is None or meta[0] != "r" or meta[1] is None:
        return DatasetStoragePlan(is_compact_v2=is_v2, heap_pages=None)
    return DatasetStoragePlan(is_compact_v2=is_v2, heap_pages=int(meta[1]))


def ctid_predicates_for_pages(
    heap_pages: int | None,
    *,
    alias: str = "resource",
    concurrency: int = DEFAULT_STAGING_CONCURRENCY,
    min_pages: int = CTID_CHUNK_MIN_PAGES,
) -> tuple[str, ...]:
    """Split a large physical heap into contiguous, exhaustive Tid Range Scan predicates."""
    if heap_pages is None or heap_pages < min_pages * 2 or concurrency <= 1:
        return ("",)
    desired_chunks = min(MAX_CTID_CHUNKS_PER_DATASET, max(concurrency * 4, 2), heap_pages // min_pages)
    if desired_chunks <= 1:
        return ("",)
    step = (heap_pages + desired_chunks - 1) // desired_chunks
    predicates: list[str] = []
    start = 0
    while start < heap_pages:
        end = start + step
        if start == 0:
            predicates.append(f"{alias}.ctid < '({end},0)'::tid")
        elif end >= heap_pages:
            # Leave the final chunk open-ended so no tail page can ever be omitted.
            predicates.append(f"{alias}.ctid >= '({start},0)'::tid")
            break
        else:
            predicates.append(f"({alias}.ctid >= '({start},0)'::tid AND {alias}.ctid < '({end},0)'::tid)")
        start = end
    return tuple(predicates) if len(predicates) > 1 else ("",)


def staging_concurrency(directory: Any) -> int:
    """Return bounded worker concurrency respecting the configured SQLAlchemy pool size."""
    raw = os.getenv("HLTHPRT_OVERLAY_STAGING_CONCURRENCY", str(DEFAULT_STAGING_CONCURRENCY))
    try:
        requested = int(raw)
    except ValueError:
        requested = DEFAULT_STAGING_CONCURRENCY
    requested = max(1, min(MAX_STAGING_CONCURRENCY, requested))
    engine = getattr(directory.db, "engine", None)
    pool = getattr(engine, "pool", None) if engine is not None else None
    if pool is None or not callable(getattr(pool, "size", None)):
        return 1
    pool_size = int(pool.size())
    max_overflow = max(0, int(getattr(pool, "_max_overflow", 0)))
    total_capacity = pool_size + max_overflow
    if total_capacity <= 1:
        return 1
    # Reserve one connection for worker heartbeats and control bookkeeping.
    return max(1, min(requested, total_capacity - 1))


async def run_parallel_inserts(
    directory: Any,
    work_items: list[tuple[str, str, dict[str, Any], str | None]],
    *,
    model: Any,
    name: str,
    enrichment: dict[str, Any],
    insert_fn: Any,
    concurrency: int,
) -> None:
    """Execute independent chunked INSERT statements concurrently across bounded transactions."""
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async def _run_one(item: tuple[str, str, dict[str, Any], str | None]) -> None:
        repair_inputs, expected, params_by_name, kind = item
        async with semaphore:
            async with directory.db.transaction():
                await insert_fn(
                    directory,
                    model,
                    name,
                    repair_inputs,
                    expected,
                    params_by_name,
                    kind,
                    enrichment,
                )

    await asyncio.gather(*(_run_one(item) for item in work_items))
