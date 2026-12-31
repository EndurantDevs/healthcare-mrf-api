# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pruned, compact-v2-aware, bounded-parallel scratch staging for address_overlay builds."""

from __future__ import annotations

import asyncio
import math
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
COMPACT_V2_CTID_CHUNK_PAGES = 4_096
COMPACT_V2_CTID_ACTIVATION_PAGES = 8_192
SPARSE_INDEX_MIN_HEAP_PAGES = 16_384
SPARSE_INDEX_MAX_SHARE = 0.15
SPARSE_INDEX_SHARE_TOLERANCE = 1e-6
SPARSE_KEYSET_STRIDE_ROWS = 50_000
CHUNK_RESOURCE_ID_MIN_PARAM = "chunk_resource_id_min"
CHUNK_RESOURCE_ID_MAX_PARAM = "chunk_resource_id_max"
_NON_BODY_OVERLAY_COLUMNS: frozenset[str] = frozenset(
    {"source_id", "resource_id", "last_seen_run_id", "observed_at", "updated_at"}
)
_DONE_SENTINEL = object()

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
            "telehealth",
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
            "name",
            "description",
            "physical_type_codes",
            "type_codes",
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
    has_type_resource_index: bool = False
    estimated_total_rows: int = 0
    has_mcv_stats: bool = False
    resource_type_shares: tuple[tuple[str, float], ...] = ()


@dataclass(frozen=True)
class OverlayChunkSlice:
    """Mutually exclusive CTID or resource_id keyset chunk filter for one staging insert."""

    ctid_predicate: str = ""
    resource_id_min: str | None = None
    resource_id_max: str | None = None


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
        f"CASE WHEN jsonb_typeof({payload_sql} -> 'location_refs') = 'array' "
        f"THEN jsonb_array_length({payload_sql} -> 'location_refs') = 0 "
        "ELSE TRUE END"
    )


def _parsed_fhir_timestamp_sql(raw_ts_sql: str) -> str:
    """Parse a trimmed FHIR instant into naive UTC timestamp without raising on invalid text."""
    return (
        f"CASE WHEN {raw_ts_sql} ~ '{scope_projection._FHIR_INSTANT_RE}' "
        f"AND pg_catalog.pg_input_is_valid({raw_ts_sql}, 'timestamp with time zone') "
        f"THEN (CAST({raw_ts_sql} AS timestamptz) AT TIME ZONE 'UTC') END"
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


def _compact_v2_chunk_predicates(
    *,
    ctid_predicate: str,
    resource_id_min_param: str | None,
    resource_id_max_param: str | None,
) -> list[str]:
    if ctid_predicate and (resource_id_min_param or resource_id_max_param):
        raise ValueError("ctid_predicate and resource_id range params are mutually exclusive")
    predicates = [
        "resource.dataset_id = ANY(CAST(:dataset_ids AS varchar[]))",
        "resource.resource_type = :resource_type",
    ]
    if ctid_predicate:
        predicates.append(ctid_predicate)
    if resource_id_min_param:
        predicates.append(f"resource.resource_id >= CAST(:{resource_id_min_param} AS varchar)")
    if resource_id_max_param:
        predicates.append(f"resource.resource_id < CAST(:{resource_id_max_param} AS varchar)")
    return predicates


def _compact_v2_sb_slot_expressions(
    directory: Any,
    model: Any,
    used_columns: frozenset[str],
    *,
    needs_updated_at: bool,
    needs_service_fallback: bool,
) -> list[str]:
    """Build projected column and helper expressions for shared-body slot unpacking."""
    body_columns = used_columns - _NON_BODY_OVERLAY_COLUMNS
    if needs_service_fallback:
        body_columns -= {"healthcare_service_refs"}
    slot_expressions = [
        "sb.dataset_id",
        "sb.shared_block_ordinal",
        "(e.ord - 1)::smallint AS shared_body_ordinal",
        *(
            f"{scope_projection.payload_column_sql(column, 'p.j')} AS {directory._q(str(column.name))}"
            for column in model.__table__.columns
            if str(column.name) in body_columns
        ),
    ]
    if needs_service_fallback:
        needs_svc_sql = _needs_service_fallback_sql("p.j")
        slot_expressions.extend(
            (
                f"({needs_svc_sql}) AS needs_svc",
                f"CASE WHEN {needs_svc_sql} THEN CAST(p.j -> 'healthcare_service_refs' AS json) ELSE NULL::json END "
                "AS base_svc_refs",
            )
        )
    if needs_updated_at:
        slot_expressions.append(f"{_parsed_fhir_timestamp_sql('raw_ts.val')} AS base_updated_at")
    return slot_expressions


def _compact_v2_sb_slots_cte(
    directory: Any,
    model: Any,
    used_columns: frozenset[str],
    shared_ref: str,
    *,
    needs_updated_at: bool,
    needs_service_fallback: bool,
) -> str:
    """Build the block-once narrow shared-body unpacking CTE."""
    slot_expressions = _compact_v2_sb_slot_expressions(
        directory,
        model,
        used_columns,
        needs_updated_at=needs_updated_at,
        needs_service_fallback=needs_service_fallback,
    )
    raw_ts_join = (
        "\n             CROSS JOIN LATERAL (SELECT TRIM(p.j #>> '{fhir_meta,lastUpdated}') AS val OFFSET 0) AS raw_ts"
        if needs_updated_at
        else ""
    )
    return f"""sb_slots AS MATERIALIZED (
            SELECT {", ".join(slot_expressions)}
              FROM (
                SELECT dataset_id, shared_block_ordinal,
                       array_agg(DISTINCT shared_body_ordinal) AS needed_ords
                  FROM chunk_aliases
                 GROUP BY dataset_id, shared_block_ordinal
              ) AS sb_keys
             CROSS JOIN LATERAL (
                SELECT sb.dataset_id, sb.shared_block_ordinal, sb.bodies
                  FROM {shared_ref} AS sb
                 WHERE sb.dataset_id = sb_keys.dataset_id
                   AND sb.shared_block_ordinal = sb_keys.shared_block_ordinal
                 LIMIT 1
             ) AS sb
             CROSS JOIN LATERAL (
                SELECT e.body_text, e.ord
                  FROM unnest(sb.bodies) WITH ORDINALITY AS e(body_text, ord)
                 WHERE e.body_text IS NOT NULL
                   AND (e.ord - 1) = ANY(sb_keys.needed_ords)
             ) AS e
             CROSS JOIN LATERAL (SELECT e.body_text::jsonb AS j OFFSET 0) AS p{raw_ts_join}
        )"""


def _compact_v2_pb_slots_cte(blocks_ref: str) -> str:
    """Build the block-once provenance metadata unpacking CTE."""
    prov_updated_sql = _parsed_fhir_timestamp_sql("raw_ts.val")
    return f"""pb_slots AS MATERIALIZED (
            SELECT pb.dataset_id,
                   pb.batch_ordinal,
                   pb.block_ordinal,
                   (e.ord - 1)::integer AS body_ordinal,
                   (p.j ? 'fhir_meta') AS has_fhir_meta,
                   {prov_updated_sql} AS prov_updated_at
              FROM (
                SELECT dataset_id, batch_ordinal, block_ordinal,
                       array_agg(DISTINCT body_ordinal) AS needed_ords
                  FROM chunk_aliases
                 WHERE block_ordinal >= 0
                 GROUP BY dataset_id, batch_ordinal, block_ordinal
              ) AS pb_keys
             CROSS JOIN LATERAL (
                SELECT pb.dataset_id, pb.batch_ordinal, pb.block_ordinal, pb.bodies
                  FROM {blocks_ref} AS pb
                 WHERE pb.dataset_id = pb_keys.dataset_id
                   AND pb.batch_ordinal = pb_keys.batch_ordinal
                   AND pb.block_ordinal = pb_keys.block_ordinal
                 LIMIT 1
             ) AS pb
             CROSS JOIN LATERAL (
                SELECT e.body_text, e.ord
                  FROM unnest(pb.bodies) WITH ORDINALITY AS e(body_text, ord)
                 WHERE e.body_text IS NOT NULL
                   AND (e.ord - 1) = ANY(pb_keys.needed_ords)
             ) AS e
             CROSS JOIN LATERAL (SELECT e.body_text::jsonb AS j OFFSET 0) AS p
             CROSS JOIN LATERAL (SELECT TRIM(p.j #>> '{{fhir_meta,lastUpdated}}') AS val OFFSET 0) AS raw_ts
        )"""


def _compact_v2_outer_column_expr(
    directory: Any,
    column: Any,
    used_columns: frozenset[str],
    *,
    needs_service_fallback: bool,
) -> str:
    column_name = str(column.name)
    quoted = directory._q(column_name)
    direct_columns = ("source_id", "resource_id", "last_seen_run_id", "observed_at")
    if column_name not in used_columns:
        return f"{_null_column_sql(column)} AS {quoted}"
    if column_name in direct_columns:
        return f"{scope_projection.payload_column_sql(column, 'sb')} AS {quoted}"
    if column_name == "updated_at":
        return (
            "COALESCE(CASE WHEN pb.body_ordinal IS NOT NULL AND pb.has_fhir_meta "
            "THEN pb.prov_updated_at ELSE sb.base_updated_at END, "
            f"dataset.published_at, dataset.validated_at, dataset.created_at) AS {quoted}"
        )
    if needs_service_fallback and column_name == "healthcare_service_refs":
        return (
            "CASE "
            "WHEN NOT sb.needs_svc THEN NULL::json "
            "WHEN resource.service_field_state = 2 THEN to_json(svc.refs) "
            "WHEN resource.service_field_state = 1 THEN NULL::json "
            f"ELSE sb.base_svc_refs END AS {quoted}"
        )
    return f"sb.{quoted} AS {quoted}"


def _compact_v2_column_expressions(
    directory: Any,
    model: Any,
    used_columns: frozenset[str],
    *,
    needs_service_fallback: bool,
) -> list[str]:
    """Build outer projected column expressions over materialized slot CTEs."""
    return [
        _compact_v2_outer_column_expr(directory, column, used_columns, needs_service_fallback=needs_service_fallback)
        for column in model.__table__.columns
    ]


def _compact_v2_optional_joins(
    storage_schema: str,
    *,
    needs_updated_at: bool,
    needs_service_fallback: bool,
) -> tuple[str, list[str]]:
    """Build optional provenance join and lazy service-reference join plus integrity filters."""
    ref_sets_ref = storage_relation(storage_schema, compact_edition.REFERENCE_SETS)
    tokens_ref = storage_relation(storage_schema, compact_edition.REFERENCE_TOKENS)
    join_clauses: list[str] = []
    where_predicates: list[str] = []
    if needs_updated_at:
        join_clauses.append(
            "\n          LEFT JOIN pb_slots AS pb"
            "\n            ON resource.block_ordinal >= 0"
            "\n           AND (pb.dataset_id, pb.batch_ordinal, pb.block_ordinal, pb.body_ordinal)"
            "\n               = (resource.dataset_id, resource.batch_ordinal, resource.block_ordinal, resource.body_ordinal)"
        )
        where_predicates.append("(resource.block_ordinal < 0 OR pb.body_ordinal IS NOT NULL)")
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
               AND sb.needs_svc
               AND (ss.dataset_id, ss.set_id) = (resource.dataset_id, resource.service_set_id)
             GROUP BY ss.set_id, ss.token_ids
          ) AS svc ON TRUE"""
        )
        where_predicates.append(
            "(resource.service_field_state <> 2 OR NOT sb.needs_svc "
            "OR (svc.expected_count IS NOT NULL AND svc.matched = svc.expected_count AND svc.has_no_nulls))"
        )
    return "".join(join_clauses), where_predicates


def _compact_v2_alias_columns(*, needs_updated_at: bool, needs_service_fallback: bool) -> list[str]:
    alias_columns = [
        "resource.dataset_id",
        "resource.resource_id",
        "resource.shared_block_ordinal",
        "resource.shared_body_ordinal",
    ]
    if needs_updated_at:
        alias_columns.extend(("resource.batch_ordinal", "resource.block_ordinal", "resource.body_ordinal"))
    if needs_service_fallback:
        alias_columns.extend(("resource.service_field_state", "resource.service_set_id"))
    return alias_columns


def _compact_v2_cte_parts(
    directory: Any,
    model: Any,
    storage_schema: str,
    used_columns: frozenset[str],
    *,
    chunk_predicates: list[str],
    needs_updated_at: bool,
    needs_service_fallback: bool,
) -> list[str]:
    """Assemble the compact-v2 WITH CTE clauses for one chunked overlay read."""
    alias_columns = _compact_v2_alias_columns(
        needs_updated_at=needs_updated_at, needs_service_fallback=needs_service_fallback
    )
    aliases_ref = storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES)
    shared_ref = storage_relation(storage_schema, compact_edition.SHARED_BODIES)
    cte_parts = [
        "selected(source_id, dataset_id, evidence_run_id) AS NOT MATERIALIZED ("
        "SELECT * FROM unnest(CAST(:source_ids AS varchar[]), CAST(:dataset_ids AS varchar[]), "
        "CAST(:evidence_run_ids AS varchar[])))",
        f"chunk_aliases AS MATERIALIZED (SELECT {', '.join(alias_columns)} FROM {aliases_ref} AS resource "
        f"WHERE {' AND '.join(chunk_predicates)})",
        _compact_v2_sb_slots_cte(
            directory,
            model,
            used_columns,
            shared_ref,
            needs_updated_at=needs_updated_at,
            needs_service_fallback=needs_service_fallback,
        ),
    ]
    if needs_updated_at:
        cte_parts.append(_compact_v2_pb_slots_cte(storage_relation(storage_schema, compact_edition.BODY_BLOCKS)))
    return cte_parts


def compact_v2_overlay_select_sql(
    directory: Any,
    model: Any,
    schema: str,
    dataset: Any,
    *,
    ctid_predicate: str = "",
    resource_id_min_param: str | None = None,
    resource_id_max_param: str | None = None,
) -> str:
    """Read compact-v2 tables with block-once narrow slot unpacking and exact overlay parity."""
    storage_schema = getattr(dataset, "storage_schema", None)
    used_columns = OVERLAY_USED_COLUMNS_BY_TABLE.get(model.__tablename__)
    if not storage_schema or used_columns is None:
        return overlay_ordinary_resource_select_sql(directory, model, schema, dataset, ctid_predicate=ctid_predicate)
    needs_updated_at = "updated_at" in used_columns
    needs_service_fallback = model.__tablename__ in _SERVICE_FALLBACK_TABLES
    chunk_predicates = _compact_v2_chunk_predicates(
        ctid_predicate=ctid_predicate,
        resource_id_min_param=resource_id_min_param,
        resource_id_max_param=resource_id_max_param,
    )
    selected_expressions = _compact_v2_column_expressions(
        directory, model, used_columns, needs_service_fallback=needs_service_fallback
    )
    optional_joins, where_predicates = _compact_v2_optional_joins(
        storage_schema, needs_updated_at=needs_updated_at, needs_service_fallback=needs_service_fallback
    )
    cte_parts = _compact_v2_cte_parts(
        directory,
        model,
        storage_schema,
        used_columns,
        chunk_predicates=chunk_predicates,
        needs_updated_at=needs_updated_at,
        needs_service_fallback=needs_service_fallback,
    )
    header_ref = named_edition.artifact_resource_header_relation(directory, schema, dataset)
    where_clause = f"\n         WHERE {' AND '.join(where_predicates)}" if where_predicates else ""
    return (
        f"WITH {', '.join(cte_parts)}\n"
        f"        SELECT {', '.join(selected_expressions)}\n"
        "          FROM chunk_aliases AS resource\n"
        "          JOIN selected ON selected.dataset_id = resource.dataset_id\n"
        f"          JOIN {header_ref} AS dataset ON dataset.dataset_id = selected.dataset_id\n"
        "          JOIN sb_slots AS sb ON (sb.dataset_id, sb.shared_block_ordinal, sb.shared_body_ordinal)"
        f" = (resource.dataset_id, resource.shared_block_ordinal, resource.shared_body_ordinal)"
        f"{optional_joins}{where_clause}"
    )


async def _has_type_resource_keyset_index(session: Any, aliases_ref: str) -> bool:
    """Return True when output_aliases has a usable unique default-collation (dataset_id, resource_type, resource_id) B-tree."""
    row_match = (
        await session.execute(
            text(
                """
                SELECT EXISTS (
                    SELECT 1
                      FROM pg_catalog.pg_index AS idx
                      JOIN pg_catalog.pg_class AS idx_cls ON idx_cls.oid = idx.indexrelid
                      JOIN pg_catalog.pg_am AS am ON am.oid = idx_cls.relam
                     WHERE idx.indrelid = to_regclass(:aliases_ref)
                       AND am.amname = 'btree'
                       AND idx.indisunique
                       AND idx.indisvalid
                       AND idx.indisready
                       AND idx.indislive
                       AND idx.indpred IS NULL
                       AND idx.indexprs IS NULL
                       AND idx.indnkeyatts = 3
                       AND (
                           SELECT bool_and(
                               att.attname = expected.expected_name
                               AND key_col.ind_coll = att.attcollation
                               AND opc.opcdefault
                               AND (key_col.ind_opt & 3) = 0
                           ) AND count(*) = 3
                             FROM unnest(
                                 idx.indkey::int2[],
                                 idx.indcollation::oid[],
                                 idx.indclass::oid[],
                                 idx.indoption::int2[]
                             ) WITH ORDINALITY AS key_col(attnum, ind_coll, ind_class, ind_opt, ord)
                             JOIN (VALUES (1, 'dataset_id'), (2, 'resource_type'), (3, 'resource_id'))
                                  AS expected(ord, expected_name)
                               ON expected.ord = key_col.ord
                             JOIN pg_catalog.pg_attribute AS att
                               ON att.attrelid = idx.indrelid
                              AND att.attnum = key_col.attnum
                             JOIN pg_catalog.pg_opclass AS opc
                               ON opc.oid = key_col.ind_class
                       )
                )
                """
            ),
            {"aliases_ref": aliases_ref},
        )
    ).first()
    return bool(row_match is not None and row_match[0])


async def _load_resource_type_mcv_shares(
    session: Any,
    storage_schema: str,
    table_name: str,
) -> tuple[bool, tuple[tuple[str, float], ...]]:
    """Read non-inherited resource_type MCV frequencies from pg_catalog.pg_stats."""
    stats_tuple = (
        await session.execute(
            text(
                """
                SELECT most_common_vals::text::text[],
                       most_common_freqs::float8[]
                  FROM pg_catalog.pg_stats
                 WHERE schemaname = :storage_schema
                   AND tablename = :table_name
                   AND attname = 'resource_type'
                   AND inherited = FALSE
                """
            ),
            {"storage_schema": storage_schema, "table_name": table_name},
        )
    ).first()
    if stats_tuple is None:
        return False, ()
    mcv_vals, mcv_freqs = stats_tuple[0], stats_tuple[1]
    if not mcv_vals or not mcv_freqs or len(mcv_vals) != len(mcv_freqs):
        return False, ()
    pairs: list[tuple[str, float]] = []
    for raw_name, raw_freq in zip(mcv_vals, mcv_freqs, strict=True):
        if raw_name is None or raw_freq is None:
            return False, ()
        freq = float(raw_freq)
        if not math.isfinite(freq) or freq < 0.0 or freq > 1.0:
            return False, ()
        pairs.append((str(raw_name), freq))
    return True, tuple(pairs)


async def _has_compact_v2_format(session: Any, storage_schema: str) -> bool:
    format_ref = storage_relation(storage_schema, compact_edition.FORMAT_TABLE)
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
                "aliases": storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES),
                "shared": storage_relation(storage_schema, compact_edition.SHARED_BODIES),
                "blocks": storage_relation(storage_schema, compact_edition.BODY_BLOCKS),
                "sets": storage_relation(storage_schema, compact_edition.REFERENCE_SETS),
                "tokens": storage_relation(storage_schema, compact_edition.REFERENCE_TOKENS),
            },
        )
    ).first()
    if presence is None or not all(presence):
        return False
    fmt_rows = (await session.execute(text(f"SELECT format_id FROM {format_ref} LIMIT 2"))).all()
    return len(fmt_rows) == 1 and fmt_rows[0][0] == compact_v2.COMPACT_V2_FORMAT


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
    is_v2 = await _has_compact_v2_format(session, storage_schema) if storage_schema is not None else False
    target_relation = (
        storage_relation(storage_schema, compact_edition.OUTPUT_ALIASES)
        if is_v2 and storage_schema is not None
        else named_edition.artifact_resource_input_relation(directory, schema, dataset)
    )
    meta = (
        await session.execute(
            text(
                "SELECT c.relkind::text, "
                "(pg_catalog.pg_relation_size(c.oid) / current_setting('block_size')::bigint)::bigint, "
                "GREATEST(COALESCE(c.reltuples, 0), 0)::bigint "
                "FROM pg_catalog.pg_class c WHERE c.oid = to_regclass(:relation)"
            ),
            {"relation": target_relation},
        )
    ).first()
    if meta is None or meta[0] != "r" or meta[1] is None:
        return DatasetStoragePlan(is_compact_v2=is_v2, heap_pages=None)
    heap_pages = int(meta[1])
    estimated_rows = int(meta[2]) if len(meta) > 2 and meta[2] is not None else 0
    if not (is_v2 and storage_schema is not None):
        return DatasetStoragePlan(is_compact_v2=is_v2, heap_pages=heap_pages, estimated_total_rows=estimated_rows)
    has_keyset_index = await _has_type_resource_keyset_index(session, target_relation)
    has_mcv_stats, type_shares = await _load_resource_type_mcv_shares(
        session, storage_schema, compact_edition.OUTPUT_ALIASES
    )
    return DatasetStoragePlan(
        is_compact_v2=True,
        heap_pages=heap_pages,
        has_type_resource_index=has_keyset_index,
        estimated_total_rows=estimated_rows,
        has_mcv_stats=has_mcv_stats,
        resource_type_shares=type_shares,
    )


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


def staging_concurrency(directory: Any, *, requested: int | None = None) -> int:
    """Return bounded worker concurrency respecting the configured SQLAlchemy pool size."""
    resolved = max(
        1,
        min(
            MAX_STAGING_CONCURRENCY,
            DEFAULT_STAGING_CONCURRENCY if requested is None else requested,
        ),
    )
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
    return max(1, min(resolved, total_capacity - 1))


def compact_ctid_predicates(
    heap_pages: int | None,
    *,
    alias: str = "resource",
    chunk_pages: int = COMPACT_V2_CTID_CHUNK_PAGES,
    activation_pages: int = COMPACT_V2_CTID_ACTIVATION_PAGES,
) -> tuple[str, ...]:
    """Split a compact-v2 heap into bounded fixed-size Tid Range Scan chunks with no chunk cap."""
    if heap_pages is None or heap_pages < activation_pages or chunk_pages <= 0:
        return ("",)
    predicates: list[str] = []
    start = 0
    while start < heap_pages:
        end = start + chunk_pages
        if start == 0:
            predicates.append(f"{alias}.ctid < '({end},0)'::tid")
        elif end >= heap_pages:
            predicates.append(f"{alias}.ctid >= '({start},0)'::tid")
            break
        else:
            predicates.append(f"({alias}.ctid >= '({start},0)'::tid AND {alias}.ctid < '({end},0)'::tid)")
        start = end
    return tuple(predicates) if len(predicates) > 1 else ("",)


def should_use_sparse_keyset_chunks(plan: DatasetStoragePlan, resource_type: str) -> bool:
    """Return True when a resource type is provably sparse on an indexed analyzed compact-v2 heap."""
    if (
        not plan.is_compact_v2
        or not plan.has_type_resource_index
        or plan.heap_pages is None
        or plan.heap_pages < SPARSE_INDEX_MIN_HEAP_PAGES
        or not plan.has_mcv_stats
    ):
        return False
    shares_by_type = dict(plan.resource_type_shares)
    threshold = SPARSE_INDEX_MAX_SHARE + SPARSE_INDEX_SHARE_TOLERANCE
    if resource_type in shares_by_type:
        return shares_by_type[resource_type] <= threshold
    unaccounted_mass = max(0.0, 1.0 - sum(shares_by_type.values()))
    return unaccounted_mass <= threshold


def build_keyset_slices_from_boundaries(raw_boundaries: list[str] | tuple[str, ...]) -> tuple[OverlayChunkSlice, ...]:
    """Convert PG-ordered boundary strings into exhaustive disjoint ranges without re-sorting in Python."""
    deduped_bounds: list[str] = []
    for raw_bound in raw_boundaries:
        if not deduped_bounds or raw_bound != deduped_bounds[-1]:
            deduped_bounds.append(raw_bound)
    if not deduped_bounds:
        return (OverlayChunkSlice(),)
    slices: list[OverlayChunkSlice] = [OverlayChunkSlice(resource_id_max=deduped_bounds[0])]
    for prev_bound, next_bound in zip(deduped_bounds, deduped_bounds[1:], strict=False):
        slices.append(OverlayChunkSlice(resource_id_min=prev_bound, resource_id_max=next_bound))
    slices.append(OverlayChunkSlice(resource_id_min=deduped_bounds[-1]))
    return tuple(slices)


async def sparse_resource_id_slices(
    session: Any,
    aliases_ref: str,
    dataset_id: str,
    resource_type: str,
    *,
    stride: int = SPARSE_KEYSET_STRIDE_ROWS,
) -> tuple[OverlayChunkSlice, ...]:
    """Compute ordered resource_id split boundaries via the unique (dataset_id, resource_type, resource_id) index."""
    if not hasattr(session, "execute") or stride <= 0:
        return (OverlayChunkSlice(),)
    boundary_tuples = (
        await session.execute(
            text(
                f"""
                SELECT resource_id
                  FROM (
                    SELECT resource_id,
                           row_number() OVER (ORDER BY resource_id) AS rn
                      FROM {aliases_ref}
                     WHERE dataset_id = :dataset_id
                       AND resource_type = :resource_type
                  ) AS ranked
                 WHERE rn > 1
                   AND (rn - 1) % :stride = 0
                 ORDER BY rn
                """
            ),
            {"dataset_id": dataset_id, "resource_type": resource_type, "stride": stride},
        )
    ).all()
    boundary_texts = [str(boundary_tuple[0]) for boundary_tuple in boundary_tuples if boundary_tuple[0] is not None]
    return build_keyset_slices_from_boundaries(boundary_texts)


def _flatten_exception_group(exc_group: BaseExceptionGroup[Any]) -> list[BaseException]:
    leaves: list[BaseException] = []
    for nested_exc in exc_group.exceptions:
        if isinstance(nested_exc, BaseExceptionGroup):
            leaves.extend(_flatten_exception_group(nested_exc))
        else:
            leaves.append(nested_exc)
    return leaves


@dataclass(slots=True)
class _InsertWorkerState:
    directory: Any
    model: Any
    name: str
    enrichment: dict[str, Any]
    insert_fn: Any
    work_iter: Any
    tasks: list[asyncio.Task[None]]
    is_stopping: bool = False
    has_child_cancel: bool = False

    def request_cancel(self) -> None:
        """Stop future chunk claims and cancel live sibling tasks once."""
        if not self.is_stopping:
            self.is_stopping = True
            self.has_child_cancel = True
            current = asyncio.current_task()
            for sibling in self.tasks:
                if sibling is not current and not sibling.done() and not sibling.cancelling():
                    sibling.cancel()


async def _run_insert_chunk(
    state: _InsertWorkerState,
    work_chunk: tuple[str, str, dict[str, Any], str | None],
) -> None:
    repair_inputs, expected, params_by_name, kind = work_chunk
    async with state.directory.db.transaction():
        try:
            await state.insert_fn(
                state.directory,
                state.model,
                state.name,
                repair_inputs,
                expected,
                params_by_name,
                kind,
                state.enrichment,
            )
        except asyncio.CancelledError:
            state.request_cancel()
            raise
        except BaseException:
            state.is_stopping = True
            raise


async def _run_insert_worker(state: _InsertWorkerState) -> None:
    try:
        while not state.is_stopping:
            next_chunk = next(state.work_iter, _DONE_SENTINEL)
            if next_chunk is _DONE_SENTINEL:
                return
            await _run_insert_chunk(state, next_chunk)
    except asyncio.CancelledError:
        state.request_cancel()
        raise
    except BaseException:
        state.is_stopping = True
        raise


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
    """Execute independent chunked INSERT statements across bounded TaskGroup workers."""
    if not work_items:
        return
    work_iter = iter(work_items)
    worker_count = min(max(1, concurrency), len(work_items))
    worker_state = _InsertWorkerState(
        directory=directory,
        model=model,
        name=name,
        enrichment=enrichment,
        insert_fn=insert_fn,
        work_iter=work_iter,
        tasks=[],
    )
    try:
        async with asyncio.TaskGroup() as group:
            worker_state.tasks.extend(group.create_task(_run_insert_worker(worker_state)) for _ in range(worker_count))
    except ExceptionGroup as exc_group:
        leaf_errors = _flatten_exception_group(exc_group)
        if len(leaf_errors) == 1:
            raise leaf_errors[0] from None
        raise
    for worker_task in worker_state.tasks:
        worker_task.result()
    if worker_state.has_child_cancel:
        raise asyncio.CancelledError
    if next(work_iter, _DONE_SENTINEL) is not _DONE_SENTINEL:
        raise RuntimeError("overlay_staging_workers_incomplete")
