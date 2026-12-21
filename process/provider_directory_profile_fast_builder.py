# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Fast zero-custody single-pass rebuild of mrf.provider_directory_profile across all current named editions."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import asyncpg

from db.plan_release_storage import storage_relation
from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_named_edition as named_edition
from process import provider_directory_profile as profile_artifact
from process.provider_directory_profile_fast_extract import (
    EditionMetadata,
    SourceDescriptor,
    assemble_npi_profile_row,
    clean_str,
    extract_practitioner_facts,
    extract_role_facts,
    fast_json_dumps,
    fast_json_loads,
    normalize_fhir_ref,
    parse_fhir_observed_at,
    parse_valid_npi,
)
from process.provider_directory_profile_fast_workers import (
    _bucket_worker_entry,
    _edition_worker_entry,
    run_tasks_in_process_pool,
)

LOGGER = logging.getLogger(__name__)

PROFILE_REBUILD_TARGET = "profile_rebuild"
PROFILE_FAST_STRATEGY_VERSION = "fast-edition-hash32-v2"
BUCKET_COUNT = 32
DEFAULT_EDITION_WORKERS = 4
DEFAULT_BUCKET_WORKERS = 4
ORDINARY_CTID_CHUNK_PAGES = 16_384
MAX_EDITION_FACT_CACHE = 1_500_000
MAX_VALUE_INTERN_CACHE = 250_000
COPY_BATCH_ROWS = 20_000
CUTOVER_LOCK_TIMEOUT = "250ms"
CUTOVER_MAX_ATTEMPTS = 10
EXCLUDED_SOURCE_IDS = frozenset({"cms-npd"})
_RESOURCE_TYPE_TO_CODE = {"Practitioner": 0, "PractitionerRole": 1}
_CODE_TO_RESOURCE_TYPE = ("Practitioner", "PractitionerRole")

_EXPECTED_STATIC_PARAMS: dict[str, Any] = {
    "publish_artifacts_only": True,
    "publish_corroboration": False,
    "probe": False,
    "import_resources": False,
}
_RUNTIME_KEYS = frozenset({"test_mode", "run_id", "retry_of_run_id"})

_BUCKET_COLUMNS = (
    "npi",
    "fact_type",
    "fact_key",
    "value_json",
    "edition_idx",
    "resource_type",
    "resource_id",
    "evidence_count",
    "observed_at",
)
_PROFILE_COLUMNS = (
    "npi",
    "profile_json",
    "evidence_json",
    "source_ids",
    "endpoint_ids",
    "dataset_ids",
    "source_count",
    "independent_source_count",
    "fact_count",
    "generation_id",
    "published_at",
)


@dataclass(frozen=True)
class _StagedFact:
    npi: int
    fact_type: str
    fact_key: str
    value_by_field: dict[str, Any]
    resource_type: str
    resource_id: str
    count_delta: int
    observed_at: datetime | None


@dataclass(frozen=True)
class _EditionScanContext:
    edition: EditionMetadata
    profile_as_of: str
    schema: str
    bucket_names: list[str]
    facts_by_key: dict[tuple[int, str, str], tuple[str, int, str, int, datetime | None]]
    interned_value_json: dict[str, str]


def _is_nonempty_text(raw_value: Any) -> bool:
    return type(raw_value) is str and bool(raw_value) and raw_value == raw_value.strip()


def is_ordinary_profile_rebuild_request(
    params: Any,
    *,
    allow_runtime_keys: bool = False,
) -> bool:
    """Recognize only the closed zero-custody ordinary profile_rebuild control contract."""
    if type(params) is not dict:
        return False
    if params.get("publish_artifacts_targets") != PROFILE_REBUILD_TARGET:
        return False
    allowed_extra = _RUNTIME_KEYS if allow_runtime_keys else frozenset()
    expected_keys = set(_EXPECTED_STATIC_PARAMS) | {"publish_artifacts_targets"}
    if set(params) - allowed_extra != expected_keys:
        return False
    if not all(
        type(params.get(key)) is type(expected) and params.get(key) == expected
        for key, expected in _EXPECTED_STATIC_PARAMS.items()
    ):
        return False
    if not allow_runtime_keys:
        return True
    if "test_mode" in params and params["test_mode"] is not False:
        return False
    if "run_id" in params and not _is_nonempty_text(params["run_id"]):
        return False
    if "retry_of_run_id" in params and params["retry_of_run_id"] is not None:
        return _is_nonempty_text(params["retry_of_run_id"])
    return True


def ordinary_rebuild_or_rekey_operation(
    params: Any,
    scoped_artifact_kind: str,
) -> tuple[str, frozenset[str], str | None] | None:
    """Classify closed ordinary profile_rebuild and overlay_rekey control requests."""
    from process.provider_directory_address_overlay_rekey import is_ordinary_overlay_rekey_request

    if is_ordinary_profile_rebuild_request(params):
        return "profile_rebuild", frozenset(), None
    if is_ordinary_overlay_rekey_request(params):
        return scoped_artifact_kind, frozenset(), None
    return None


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _qual(schema: str, table: str) -> str:
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def _asyncpg_pool_kwargs(dsn: str | None) -> dict[str, Any]:
    explicit = dsn or os.getenv("HLTHPRT_DB_URL") or os.getenv("DATABASE_URL")
    if explicit:
        return {"dsn": explicit.replace("postgresql+asyncpg://", "postgresql://", 1)}
    pool_kwargs_by_name: dict[str, Any] = {
        "host": os.getenv("HLTHPRT_DB_HOST", "127.0.0.1"),
        "port": int(os.getenv("HLTHPRT_DB_PORT", "5432")),
        "user": os.getenv("HLTHPRT_DB_USER", "postgres"),
        "database": os.getenv("HLTHPRT_DB_DATABASE", "healthporta"),
    }
    password = os.getenv("HLTHPRT_DB_PASSWORD", "")
    if password:
        pool_kwargs_by_name["password"] = password
    return pool_kwargs_by_name


@dataclass(frozen=True)
class _ReduceSpec:
    db_schema: str
    bucket_names: list[str]
    stage_table: str
    editions_by_idx: dict[int, EditionMetadata]
    generation_id: str
    published_at_naive: datetime


_UPSERT_SERVING_GENERATION_SQL = """
INSERT INTO {serving_rel} (
    singleton_key, status, operation, control_generation, generation_id,
    selection_proof_id, authority_revision, profile_schema_version,
    profile_strategy_version, source_vector_hash, source_vector_json,
    source_context_vector_hash, source_context_vector_json,
    executable_plan_hash, capacity_geometry_status, capacity_geometry_hash,
    capacity_geometry_json, cutover_forecast_hash, evidence_rows,
    profile_rows, profile_as_of, published_at, targets_json
) VALUES (
    'global', 'published', 'publish', 1, $1,
    $2, 1, $3,
    $4, $5, $6::jsonb,
    $7, $8::jsonb,
    $9, 'legacy_unavailable', NULL,
    NULL, NULL, 0,
    $10, $11, $12, $13::jsonb
)
ON CONFLICT (singleton_key) DO UPDATE SET
    status = 'published', operation = 'publish',
    control_generation = {serving_rel}.control_generation + 1,
    generation_id = EXCLUDED.generation_id,
    selection_proof_id = EXCLUDED.selection_proof_id,
    authority_revision = {serving_rel}.authority_revision + 1,
    profile_schema_version = EXCLUDED.profile_schema_version,
    profile_strategy_version = EXCLUDED.profile_strategy_version,
    source_vector_hash = EXCLUDED.source_vector_hash,
    source_vector_json = EXCLUDED.source_vector_json,
    source_context_vector_hash = EXCLUDED.source_context_vector_hash,
    source_context_vector_json = EXCLUDED.source_context_vector_json,
    executable_plan_hash = EXCLUDED.executable_plan_hash,
    capacity_geometry_status = 'legacy_unavailable',
    capacity_geometry_hash = NULL, capacity_geometry_json = NULL, cutover_forecast_hash = NULL,
    evidence_rows = 0, profile_rows = EXCLUDED.profile_rows,
    profile_as_of = EXCLUDED.profile_as_of, published_at = EXCLUDED.published_at,
    updated_at = now(), targets_json = EXCLUDED.targets_json
"""


async def _is_compact_v2_edition(conn: asyncpg.Connection, schema_name: str) -> bool:
    fmt_rel = storage_relation(schema_name, compact_edition.FORMAT_TABLE)
    has_fmt = await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", fmt_rel)
    if not has_fmt:
        return False
    format_row = await conn.fetchrow(f"SELECT format_id FROM {fmt_rel} LIMIT 1")
    return format_row is not None and format_row["format_id"] == compact_v2.COMPACT_V2_FORMAT


def _source_descriptors_for_edition(
    raw_ed: Any,
    kept_source_ids: tuple[str, ...],
    source_meta_by_id: dict[str, dict[str, Any]],
) -> tuple[SourceDescriptor, ...]:
    return tuple(
        SourceDescriptor(
            source_id=source_id,
            endpoint_id=raw_ed.endpoint_id,
            dataset_id=raw_ed.dataset_id,
            api_base=clean_str((source_meta_by_id.get(source_id) or {}).get("api_base")),
            org_name=clean_str((source_meta_by_id.get(source_id) or {}).get("org_name")),
            plan_name=clean_str((source_meta_by_id.get(source_id) or {}).get("plan_name")),
        )
        for source_id in kept_source_ids
    )


async def _discover_editions(conn: asyncpg.Connection, catalog_schema: str) -> list[EditionMetadata]:
    """Resolve all current named editions excluding live-served CMS NPD, ordered largest-first."""
    raw_editions = await named_edition.named_current_editions(conn, catalog_schema, include_full_header=False)
    if not raw_editions:
        return []
    source_rel = _qual(catalog_schema, "provider_directory_source")
    source_rows = await conn.fetch(
        f"SELECT source_id, endpoint_id, COALESCE(canonical_api_base, api_base) AS api_base, "
        f"org_name, plan_name FROM {source_rel}"
    )
    source_meta_by_id = {str(source_row["source_id"]): dict(source_row) for source_row in source_rows}
    sized_editions: list[tuple[int, EditionMetadata]] = []
    for raw_ed in raw_editions:
        kept_source_ids = tuple(sid for sid in raw_ed.source_ids if sid not in EXCLUDED_SOURCE_IDS)
        if not kept_source_ids:
            continue
        is_compact_v2 = await _is_compact_v2_edition(conn, raw_ed.schema_name)
        published_at = raw_ed.header.get("published_at")
        if isinstance(published_at, datetime) and published_at.tzinfo is not None:
            published_at = published_at.astimezone(timezone.utc).replace(tzinfo=None)
        est_count = int(raw_ed.header.get("resource_count") or 0)
        sized_editions.append(
            (
                est_count,
                EditionMetadata(
                    edition_idx=0,
                    endpoint_id=raw_ed.endpoint_id,
                    dataset_id=raw_ed.dataset_id,
                    schema_name=raw_ed.schema_name,
                    source_ids=kept_source_ids,
                    sources=_source_descriptors_for_edition(raw_ed, kept_source_ids, source_meta_by_id),
                    published_at=published_at,
                    is_compact_v2=is_compact_v2,
                ),
            )
        )
    sized_editions.sort(key=lambda pair: (-pair[0], pair[1].dataset_id))
    return [
        EditionMetadata(
            edition_idx=idx,
            endpoint_id=meta.endpoint_id,
            dataset_id=meta.dataset_id,
            schema_name=meta.schema_name,
            source_ids=meta.source_ids,
            sources=meta.sources,
            published_at=meta.published_at,
            is_compact_v2=meta.is_compact_v2,
        )
        for idx, (_est, meta) in enumerate(sized_editions)
    ]


async def _create_bucket_tables(conn: asyncpg.Connection, schema: str, stage_prefix: str) -> list[str]:
    bucket_names = [f"{stage_prefix}_b{idx:02d}" for idx in range(BUCKET_COUNT)]
    for table_name in bucket_names:
        rel = _qual(schema, table_name)
        await conn.execute(f"DROP TABLE IF EXISTS {rel}")
        await conn.execute(
            f"""
            CREATE UNLOGGED TABLE {rel} (
                npi bigint NOT NULL,
                fact_type varchar(32) COLLATE "C" NOT NULL,
                fact_key varchar(64) COLLATE "C" NOT NULL,
                value_json text NOT NULL,
                edition_idx smallint NOT NULL,
                resource_type smallint NOT NULL,
                resource_id varchar(256) NOT NULL,
                evidence_count integer NOT NULL,
                observed_at timestamp without time zone
            )
            """
        )
    return bucket_names


async def _drop_tables_best_effort(pool: asyncpg.Pool, schema: str, table_names: list[str]) -> None:
    if not table_names:
        return
    async with pool.acquire() as conn:
        for table_name in table_names:
            with suppress(Exception):
                await conn.execute(f"DROP TABLE IF EXISTS {_qual(schema, table_name)}")


async def _flush_edition_facts(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
) -> int:
    if not scan_ctx.facts_by_key:
        return 0
    bucket_row_groups: list[list[tuple[Any, ...]]] = [[] for _ in range(BUCKET_COUNT)]
    flushed_total = 0
    for (npi, fact_type, fact_key), stored_tuple in scan_ctx.facts_by_key.items():
        value_json, resource_type_code, resource_id, evidence_count, observed_at = stored_tuple
        bucket_row_groups[npi % BUCKET_COUNT].append(
            (
                npi,
                fact_type,
                fact_key,
                value_json,
                scan_ctx.edition.edition_idx,
                resource_type_code,
                resource_id,
                evidence_count,
                observed_at,
            )
        )
        flushed_total += 1
    scan_ctx.facts_by_key.clear()
    for bucket_idx, bucket_rows in enumerate(bucket_row_groups):
        if not bucket_rows:
            continue
        await conn.copy_records_to_table(
            scan_ctx.bucket_names[bucket_idx],
            schema_name=scan_ctx.schema,
            records=bucket_rows,
            columns=_BUCKET_COLUMNS,
        )
    return flushed_total


def _intern_value_json(interned_value_json: dict[str, str], value_by_field: dict[str, Any]) -> str:
    serialized = fast_json_dumps(value_by_field)
    cached = interned_value_json.get(serialized)
    if cached is not None:
        return cached
    if len(interned_value_json) < MAX_VALUE_INTERN_CACHE:
        interned_value_json[serialized] = serialized
    return serialized


def _accumulate_fact(
    scan_ctx: _EditionScanContext,
    staged_fact: _StagedFact,
) -> None:
    dedup_key = (staged_fact.npi, staged_fact.fact_type, staged_fact.fact_key)
    rtype_code = _RESOURCE_TYPE_TO_CODE[staged_fact.resource_type]
    previous = scan_ctx.facts_by_key.get(dedup_key)
    if previous is None:
        scan_ctx.facts_by_key[dedup_key] = (
            _intern_value_json(scan_ctx.interned_value_json, staged_fact.value_by_field),
            rtype_code,
            staged_fact.resource_id,
            staged_fact.count_delta,
            staged_fact.observed_at,
        )
        return
    prev_value_json, prev_rtype_code, prev_rid, prev_count, prev_obs = previous
    prev_obs_rank = (prev_obs is not None, prev_obs or datetime.min)
    new_obs_rank = (staged_fact.observed_at is not None, staged_fact.observed_at or datetime.min)
    if new_obs_rank > prev_obs_rank or (
        new_obs_rank == prev_obs_rank and (rtype_code, staged_fact.resource_id) < (prev_rtype_code, prev_rid)
    ):
        best_rtype_code, best_rid, best_obs = rtype_code, staged_fact.resource_id, staged_fact.observed_at
    else:
        best_rtype_code, best_rid, best_obs = prev_rtype_code, prev_rid, prev_obs
    scan_ctx.facts_by_key[dedup_key] = (
        prev_value_json,
        best_rtype_code,
        best_rid,
        prev_count + staged_fact.count_delta,
        best_obs,
    )


async def _ordinary_ctid_ranges(conn: asyncpg.Connection, rel: str) -> list[tuple[int, int | None]]:
    pages = int(
        await conn.fetchval(
            "SELECT GREATEST(relpages, (pg_relation_size(oid) / current_setting('block_size')::bigint)::int, 1) "
            "FROM pg_class WHERE oid = to_regclass($1)",
            rel,
        )
        or 1
    )
    if pages <= ORDINARY_CTID_CHUNK_PAGES:
        return [(0, None)]
    return [
        (start, None if start + ORDINARY_CTID_CHUNK_PAGES >= pages else start + ORDINARY_CTID_CHUNK_PAGES)
        for start in range(0, pages, ORDINARY_CTID_CHUNK_PAGES)
    ]


def _ctid_predicate(alias: str, start_page: int, end_page: int | None) -> str:
    prefix = f"{alias}." if alias else ""
    if end_page is None:
        return f"{prefix}ctid >= '({start_page},0)'::tid"
    return f"{prefix}ctid >= '({start_page},0)'::tid AND {prefix}ctid < '({end_page},0)'::tid"


def _parse_optional_bool(raw_value: Any) -> bool | None:
    if isinstance(raw_value, bool):
        return raw_value
    cleaned = clean_str(raw_value)
    if cleaned is None:
        return None
    lowered = cleaned.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    return None


def _ingest_practitioner_payload(
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
    resource_id: str,
    payload_by_field: dict[str, Any],
    npi_hint: Any = None,
) -> None:
    npi = parse_valid_npi(npi_hint) or parse_valid_npi(payload_by_field.get("npi"))
    if npi is None:
        return
    if payload_by_field.get("active") is not False:
        prac_npi_by_id[resource_id] = npi
    observed_at = parse_fhir_observed_at(payload_by_field, scan_ctx.edition.published_at)
    for fact_type, fact_key, value_by_field in extract_practitioner_facts(payload_by_field, scan_ctx.profile_as_of):
        _accumulate_fact(
            scan_ctx,
            _StagedFact(npi, fact_type, fact_key, value_by_field, "Practitioner", resource_id, 1, observed_at),
        )


async def _scan_compact_v2_practitioners(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
) -> tuple[int, int]:
    aliases_rel = storage_relation(scan_ctx.edition.schema_name, compact_edition.OUTPUT_ALIASES)
    shared_rel = storage_relation(scan_ctx.edition.schema_name, compact_edition.SHARED_BODIES)
    rows_seen = 0
    flushed_facts = 0
    for start_page, end_page in await _ordinary_ctid_ranges(conn, aliases_rel):
        ctid_sql = _ctid_predicate("", start_page, end_page)
        sql = f"""
            WITH block_pracs AS (
                SELECT shared_block_ordinal,
                       array_agg(shared_body_ordinal) AS body_ords,
                       array_agg(resource_id) AS res_ids,
                       array_agg(npi_text) AS npi_texts
                  FROM {aliases_rel}
                 WHERE dataset_id = $1 AND resource_type = 'Practitioner' AND {ctid_sql}
                 GROUP BY shared_block_ordinal
            )
            SELECT matched.resource_id, matched.npi_text, matched.body_text
              FROM block_pracs bp
              JOIN {shared_rel} sb
                ON sb.dataset_id = $1 AND sb.shared_block_ordinal = bp.shared_block_ordinal
              CROSS JOIN LATERAL (
                  SELECT u.resource_id, u.npi_text, e.body_text
                    FROM unnest(sb.bodies) WITH ORDINALITY AS e(body_text, ord)
                    JOIN unnest(bp.body_ords, bp.res_ids, bp.npi_texts) AS u(body_ord, resource_id, npi_text)
                      ON (e.ord - 1)::smallint = u.body_ord
                   WHERE e.body_text IS NOT NULL
              ) AS matched
        """
        async with conn.transaction():
            async for prac_row in conn.cursor(sql, scan_ctx.edition.dataset_id, prefetch=5000):
                rows_seen += 1
                payload_by_field = fast_json_loads(prac_row["body_text"])
                _ingest_practitioner_payload(
                    scan_ctx, prac_npi_by_id, str(prac_row["resource_id"]), payload_by_field, prac_row["npi_text"]
                )
                if len(scan_ctx.facts_by_key) >= MAX_EDITION_FACT_CACHE:
                    flushed_facts += await _flush_edition_facts(conn, scan_ctx)
    return rows_seen, flushed_facts


async def _scan_ordinary_practitioners(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
) -> tuple[int, int]:
    res_rel = _qual(scan_ctx.edition.schema_name, "provider_directory_dataset_resource")
    rows_seen = 0
    flushed_facts = 0
    for start_page, end_page in await _ordinary_ctid_ranges(conn, res_rel):
        ctid_sql = _ctid_predicate("", start_page, end_page)
        sql = (
            f"SELECT resource_id, payload_json FROM {res_rel} "
            f"WHERE dataset_id = $1 AND resource_type = 'Practitioner' AND {ctid_sql}"
        )
        async with conn.transaction():
            async for prac_row in conn.cursor(sql, scan_ctx.edition.dataset_id, prefetch=5000):
                rows_seen += 1
                raw_payload = prac_row["payload_json"]
                payload_by_field = fast_json_loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
                if isinstance(payload_by_field, dict):
                    _ingest_practitioner_payload(
                        scan_ctx, prac_npi_by_id, str(prac_row["resource_id"]), payload_by_field
                    )
                if len(scan_ctx.facts_by_key) >= MAX_EDITION_FACT_CACHE:
                    flushed_facts += await _flush_edition_facts(conn, scan_ctx)
    return rows_seen, flushed_facts


async def _scan_edition_practitioners(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
) -> tuple[dict[str, int], int, int]:
    """Scan Practitioner rows in one edition, returning (prac_npi_by_id, rows_seen, flushed_facts)."""
    prac_npi_by_id: dict[str, int] = {}
    scanner = _scan_compact_v2_practitioners if scan_ctx.edition.is_compact_v2 else _scan_ordinary_practitioners
    rows_seen, flushed_facts = await scanner(conn, scan_ctx, prac_npi_by_id)
    return prac_npi_by_id, rows_seen, flushed_facts


async def _load_compact_v2_organizations(
    conn: asyncpg.Connection,
    edition: EditionMetadata,
) -> dict[str, tuple[str, Any, Any]]:
    org_by_id: dict[str, tuple[str, Any, Any]] = {}
    aliases_rel = storage_relation(edition.schema_name, compact_edition.OUTPUT_ALIASES)
    shared_rel = storage_relation(edition.schema_name, compact_edition.SHARED_BODIES)
    for start_page, end_page in await _ordinary_ctid_ranges(conn, aliases_rel):
        ctid_sql = _ctid_predicate("", start_page, end_page)
        sql = f"""
            WITH block_orgs AS (
                SELECT shared_block_ordinal,
                       array_agg(shared_body_ordinal) AS body_ords,
                       array_agg(resource_id) AS res_ids
                  FROM {aliases_rel}
                 WHERE dataset_id = $1 AND resource_type = 'Organization' AND {ctid_sql}
                 GROUP BY shared_block_ordinal
            )
            SELECT matched.resource_id, matched.body_text
              FROM block_orgs bo
              JOIN {shared_rel} sb
                ON sb.dataset_id = $1 AND sb.shared_block_ordinal = bo.shared_block_ordinal
              CROSS JOIN LATERAL (
                  SELECT u.resource_id, e.body_text
                    FROM unnest(sb.bodies) WITH ORDINALITY AS e(body_text, ord)
                    JOIN unnest(bo.body_ords, bo.res_ids) AS u(body_ord, resource_id)
                      ON (e.ord - 1)::smallint = u.body_ord
                   WHERE e.body_text IS NOT NULL
              ) AS matched
        """
        async with conn.transaction():
            async for org_row in conn.cursor(sql, edition.dataset_id, prefetch=5000):
                payload_by_field = fast_json_loads(org_row["body_text"])
                org_name = clean_str(payload_by_field.get("name"))
                if org_name and payload_by_field.get("tin_status") != "unavailable_from_uhc_source":
                    org_by_id[str(org_row["resource_id"])] = (
                        org_name,
                        payload_by_field.get("active"),
                        payload_by_field.get("type_codes"),
                    )
    return org_by_id


async def _load_ordinary_organizations(
    conn: asyncpg.Connection,
    edition: EditionMetadata,
) -> dict[str, tuple[str, Any, Any]]:
    org_by_id: dict[str, tuple[str, Any, Any]] = {}
    res_rel = _qual(edition.schema_name, "provider_directory_dataset_resource")
    sql = (
        f"SELECT resource_id, payload_json::jsonb ->> 'name' AS name, "
        f"payload_json::jsonb ->> 'active' AS active_text, "
        f"payload_json::jsonb -> 'type_codes' AS type_codes, "
        f"payload_json::jsonb ->> 'tin_status' AS tin_status "
        f"FROM {res_rel} WHERE dataset_id = $1 AND resource_type = 'Organization'"
    )
    async with conn.transaction():
        async for org_row in conn.cursor(sql, edition.dataset_id, prefetch=5000):
            org_name = clean_str(org_row["name"])
            if org_name and org_row["tin_status"] != "unavailable_from_uhc_source":
                raw_types = org_row["type_codes"]
                org_types = fast_json_loads(raw_types) if isinstance(raw_types, str) else raw_types
                org_by_id[str(org_row["resource_id"])] = (
                    org_name,
                    _parse_optional_bool(org_row["active_text"]),
                    org_types,
                )
    return org_by_id


async def _load_edition_organizations(
    conn: asyncpg.Connection,
    edition: EditionMetadata,
) -> dict[str, tuple[str, Any, Any]]:
    """Build compact {org_resource_id: (name, active, type_codes)} map for one edition."""
    loader = _load_compact_v2_organizations if edition.is_compact_v2 else _load_ordinary_organizations
    return await loader(conn, edition)


def _ingest_role_payload(
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
    org_by_id: dict[str, tuple[str, Any, Any]],
    resource_id: str,
    role_count: int,
    payload_by_field: dict[str, Any],
) -> None:
    npi = parse_valid_npi(payload_by_field.get("npi"))
    if npi is None:
        prac_id = normalize_fhir_ref(payload_by_field.get("practitioner_ref"), "Practitioner")
        npi = prac_npi_by_id.get(prac_id) if prac_id else None
    if npi is None:
        return
    observed_at = parse_fhir_observed_at(payload_by_field, scan_ctx.edition.published_at)
    for fact_type, fact_key, value_by_field in extract_role_facts(payload_by_field, org_by_id, scan_ctx.profile_as_of):
        _accumulate_fact(
            scan_ctx,
            _StagedFact(
                npi, fact_type, fact_key, value_by_field, "PractitionerRole", resource_id, role_count, observed_at
            ),
        )


async def _scan_compact_v2_roles(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
    org_by_id: dict[str, tuple[str, Any, Any]],
) -> tuple[int, int]:
    aliases_rel = storage_relation(scan_ctx.edition.schema_name, compact_edition.OUTPUT_ALIASES)
    shared_rel = storage_relation(scan_ctx.edition.schema_name, compact_edition.SHARED_BODIES)
    rows_seen = 0
    flushed_facts = 0
    for start_page, end_page in await _ordinary_ctid_ranges(conn, aliases_rel):
        ctid_sql = _ctid_predicate("", start_page, end_page)
        sql = f"""
            WITH block_roles AS (
                SELECT shared_block_ordinal,
                       array_agg(shared_body_ordinal) AS body_ords,
                       array_agg(role_count) AS role_counts,
                       array_agg(rep_resource_id) AS rep_ids
                  FROM (
                      SELECT shared_block_ordinal,
                             shared_body_ordinal,
                             count(*)::integer AS role_count,
                             min(resource_id COLLATE "C") AS rep_resource_id
                        FROM {aliases_rel}
                       WHERE dataset_id = $1 AND resource_type = 'PractitionerRole' AND {ctid_sql}
                       GROUP BY shared_block_ordinal, shared_body_ordinal
                  ) AS role_groups
                 GROUP BY shared_block_ordinal
            )
            SELECT matched.rep_resource_id, matched.role_count, matched.body_text
              FROM block_roles br
              JOIN {shared_rel} sb
                ON sb.dataset_id = $1 AND sb.shared_block_ordinal = br.shared_block_ordinal
              CROSS JOIN LATERAL (
                  SELECT u.rep_resource_id, u.role_count, e.body_text
                    FROM unnest(sb.bodies) WITH ORDINALITY AS e(body_text, ord)
                    JOIN unnest(br.body_ords, br.role_counts, br.rep_ids) AS u(body_ord, role_count, rep_resource_id)
                      ON (e.ord - 1)::smallint = u.body_ord
                   WHERE e.body_text IS NOT NULL
              ) AS matched
        """
        async with conn.transaction():
            async for role_row in conn.cursor(sql, scan_ctx.edition.dataset_id, prefetch=5000):
                role_count = int(role_row["role_count"] or 1)
                rows_seen += role_count
                _ingest_role_payload(
                    scan_ctx,
                    prac_npi_by_id,
                    org_by_id,
                    str(role_row["rep_resource_id"]),
                    role_count,
                    fast_json_loads(role_row["body_text"]),
                )
                if len(scan_ctx.facts_by_key) >= MAX_EDITION_FACT_CACHE:
                    flushed_facts += await _flush_edition_facts(conn, scan_ctx)
    return rows_seen, flushed_facts


async def _scan_ordinary_roles(
    conn: asyncpg.Connection,
    scan_ctx: _EditionScanContext,
    prac_npi_by_id: dict[str, int],
    org_by_id: dict[str, tuple[str, Any, Any]],
) -> tuple[int, int]:
    res_rel = _qual(scan_ctx.edition.schema_name, "provider_directory_dataset_resource")
    rows_seen = 0
    flushed_facts = 0
    for start_page, end_page in await _ordinary_ctid_ranges(conn, res_rel):
        ctid_sql = _ctid_predicate("resource", start_page, end_page)
        sql = f"""
            WITH projected AS (
                SELECT resource.resource_id,
                       jsonb_build_object(
                           'npi', p.j -> 'npi', 'active', p.j -> 'active',
                           'period_start', p.j -> 'period_start', 'period_end', p.j -> 'period_end',
                           'practitioner_ref', p.j -> 'practitioner_ref', 'organization_ref', p.j -> 'organization_ref',
                           'specialty_codes', p.j -> 'specialty_codes', 'code_codes', p.j -> 'code_codes',
                           'new_patient_acceptance', p.j -> 'new_patient_acceptance',
                           'accepting_patients', p.j -> 'accepting_patients',
                           'telehealth', p.j -> 'telehealth', 'accepting_medicaid', p.j -> 'accepting_medicaid',
                           'fhir_meta', p.j -> 'fhir_meta'
                       )::text AS role_json
                  FROM {res_rel} AS resource
                  JOIN LATERAL (SELECT resource.payload_json::jsonb AS j OFFSET 0) AS p ON TRUE
                 WHERE resource.dataset_id = $1
                   AND resource.resource_type = 'PractitionerRole'
                   AND {ctid_sql}
                   AND LOWER(COALESCE(p.j ->> 'active', 'true')) <> 'false'
            )
            SELECT min(resource_id COLLATE "C") AS rep_resource_id,
                   count(*)::integer AS role_count,
                   role_json
              FROM projected
             GROUP BY role_json
        """
        async with conn.transaction():
            async for role_row in conn.cursor(sql, scan_ctx.edition.dataset_id, prefetch=5000):
                role_count = int(role_row["role_count"] or 1)
                rows_seen += role_count
                _ingest_role_payload(
                    scan_ctx,
                    prac_npi_by_id,
                    org_by_id,
                    str(role_row["rep_resource_id"]),
                    role_count,
                    fast_json_loads(role_row["role_json"]),
                )
                if len(scan_ctx.facts_by_key) >= MAX_EDITION_FACT_CACHE:
                    flushed_facts += await _flush_edition_facts(conn, scan_ctx)
    return rows_seen, flushed_facts


async def _process_one_edition_on_conn(
    conn: asyncpg.Connection,
    edition: EditionMetadata,
    profile_as_of: str,
    schema: str,
    bucket_names: list[str],
) -> dict[str, int]:
    """Scan Practitioner, Organization, and PractitionerRole rows on one connection."""
    scan_ctx = _EditionScanContext(edition, profile_as_of, schema, bucket_names, {}, {})
    await conn.execute("SET work_mem = '256MB'")
    prac_npi_by_id, prac_rows, flushed_prac = await _scan_edition_practitioners(conn, scan_ctx)
    flushed_prac += await _flush_edition_facts(conn, scan_ctx)
    scan_ctx.interned_value_json.clear()
    org_by_id = await _load_edition_organizations(conn, edition)
    role_scanner = _scan_compact_v2_roles if edition.is_compact_v2 else _scan_ordinary_roles
    role_rows, flushed_roles = await role_scanner(conn, scan_ctx, prac_npi_by_id, org_by_id)
    prac_npi_by_id.clear()
    org_by_id.clear()
    flushed_tail = await _flush_edition_facts(conn, scan_ctx)
    scan_ctx.interned_value_json.clear()
    return {
        "practitioner_rows": prac_rows,
        "role_rows": role_rows,
        "staged_fact_rows": flushed_prac + flushed_roles + flushed_tail,
    }


async def _process_one_edition(
    pool: asyncpg.Pool,
    edition: EditionMetadata,
    profile_as_of: str,
    schema: str,
    bucket_names: list[str],
    cancel_check: Callable[[], Awaitable[None]] | None,
) -> dict[str, int]:
    """Scan Practitioner, Organization, and PractitionerRole rows in one edition into hash buckets."""
    if cancel_check is not None:
        await cancel_check()
    async with pool.acquire() as conn:
        return await _process_one_edition_on_conn(conn, edition, profile_as_of, schema, bucket_names)


async def _flush_profile_batch(
    write_conn: asyncpg.Connection,
    schema: str,
    stage_table: str,
    profile_batch: list[tuple[Any, ...]],
) -> int:
    if not profile_batch:
        return 0
    written_count = len(profile_batch)
    await write_conn.copy_records_to_table(
        stage_table, schema_name=schema, records=profile_batch, columns=_PROFILE_COLUMNS
    )
    profile_batch.clear()
    return written_count


def _append_assembled_npi(
    npi: int,
    npi_fact_rows: list[tuple[str, str, dict[str, Any], int, str, str, int, datetime | None]],
    spec: _ReduceSpec,
    profile_rows: list[tuple[Any, ...]],
) -> None:
    assembled = assemble_npi_profile_row(
        npi, npi_fact_rows, spec.editions_by_idx, spec.generation_id, spec.published_at_naive
    )
    if assembled is not None:
        profile_rows.append(assembled)
    npi_fact_rows.clear()


def _staged_fact_tuple(staged_row: Any) -> tuple[str, str, dict[str, Any], int, str, str, int, datetime | None]:
    return (
        str(staged_row["fact_type"]),
        str(staged_row["fact_key"]),
        fast_json_loads(staged_row["value_json"]),
        int(staged_row["edition_idx"]),
        _CODE_TO_RESOURCE_TYPE[int(staged_row["resource_type"])],
        str(staged_row["resource_id"]),
        int(staged_row["evidence_count"]),
        staged_row["observed_at"],
    )


async def _stream_bucket_to_stage(
    read_conn: asyncpg.Connection,
    write_conn: asyncpg.Connection,
    sql: str,
    spec: _ReduceSpec,
) -> int:
    written_total = 0
    profile_rows: list[tuple[Any, ...]] = []
    current_npi: int | None = None
    npi_fact_rows: list[tuple[str, str, dict[str, Any], int, str, str, int, datetime | None]] = []
    async with read_conn.transaction():
        async for staged_row in read_conn.cursor(sql, prefetch=10000):
            npi = int(staged_row["npi"])
            if current_npi is not None and npi != current_npi:
                _append_assembled_npi(current_npi, npi_fact_rows, spec, profile_rows)
                if len(profile_rows) >= COPY_BATCH_ROWS:
                    written_total += await _flush_profile_batch(
                        write_conn, spec.db_schema, spec.stage_table, profile_rows
                    )
            current_npi = npi
            npi_fact_rows.append(_staged_fact_tuple(staged_row))
    if current_npi is not None and npi_fact_rows:
        _append_assembled_npi(current_npi, npi_fact_rows, spec, profile_rows)
    return written_total + await _flush_profile_batch(write_conn, spec.db_schema, spec.stage_table, profile_rows)


async def _reduce_one_bucket_on_conns(
    read_conn: asyncpg.Connection,
    write_conn: asyncpg.Connection,
    bucket_table: str,
    spec: _ReduceSpec,
) -> int:
    """Aggregate one NPI-hash bucket using caller-provided read and write connections."""
    bucket_rel = _qual(spec.db_schema, bucket_table)
    sql = (
        f"SELECT npi, fact_type, fact_key, value_json, edition_idx, "
        f"resource_type, resource_id, evidence_count, observed_at "
        f'FROM {bucket_rel} ORDER BY npi, fact_type COLLATE "C", fact_key COLLATE "C"'
    )
    await read_conn.execute("SET work_mem = '512MB'")
    written_rows = await _stream_bucket_to_stage(read_conn, write_conn, sql, spec)
    await write_conn.execute(f"DROP TABLE IF EXISTS {bucket_rel}")
    return written_rows


async def _reduce_one_bucket(
    pool: asyncpg.Pool,
    bucket_table: str,
    spec: _ReduceSpec,
    cancel_check: Callable[[], Awaitable[None]] | None,
) -> int:
    """Aggregate one NPI-hash bucket into compact profile_json and evidence_json rows."""
    if cancel_check is not None:
        await cancel_check()
    async with pool.acquire() as read_conn, pool.acquire() as write_conn:
        return await _reduce_one_bucket_on_conns(read_conn, write_conn, bucket_table, spec)


async def _create_profile_stage_table(conn: asyncpg.Connection, schema: str, stage_table: str) -> None:
    stage_rel = _qual(schema, stage_table)
    await conn.execute(f"DROP TABLE IF EXISTS {stage_rel}")
    await conn.execute(
        f"""
        CREATE TABLE {stage_rel} (
            npi bigint NOT NULL,
            profile_json jsonb NOT NULL,
            evidence_json jsonb NOT NULL,
            source_ids character varying[] NOT NULL,
            endpoint_ids character varying[] NOT NULL,
            dataset_ids character varying[] NOT NULL,
            source_count integer NOT NULL,
            independent_source_count integer NOT NULL,
            fact_count integer NOT NULL,
            generation_id character varying(64) NOT NULL,
            published_at timestamp without time zone NOT NULL
        )
        """
    )


async def _index_and_verify_stage(
    conn: asyncpg.Connection,
    schema: str,
    stage_table: str,
    expected_generation_id: str,
) -> dict[str, int]:
    stage_rel = _qual(schema, stage_table)
    await conn.execute("SET maintenance_work_mem = '1GB'")
    await conn.execute("SET max_parallel_maintenance_workers = 4")
    await conn.execute(
        f"ALTER TABLE {stage_rel} ADD CONSTRAINT {_quote_ident(f'{stage_table}_pkey')} PRIMARY KEY (npi)"
    )
    await conn.execute(f"CREATE INDEX {_quote_ident(f'{stage_table}_generation_idx')} ON {stage_rel} (generation_id)")
    await conn.execute(f"ANALYZE {stage_rel}")
    stats_row = await conn.fetchrow(
        f"""
        SELECT count(*)::bigint AS profile_rows,
               count(*) FILTER (WHERE profile_json -> 'facts' ? 'language')::bigint AS language_rows,
               count(*) FILTER (WHERE source_count < 1 OR independent_source_count < 1
                                   OR independent_source_count > source_count
                                   OR fact_count < 1
                                   OR generation_id <> $1)::bigint AS invalid_rows
          FROM {stage_rel}
        """,
        expected_generation_id,
    )
    profile_rows = int(stats_row["profile_rows"])
    invalid_rows = int(stats_row["invalid_rows"])
    if profile_rows <= 0 or invalid_rows != 0:
        raise RuntimeError(
            f"provider_directory_profile_rebuild_validation_failed:rows={profile_rows}:invalid={invalid_rows}"
        )
    return {"profile_rows": profile_rows, "language_rows": int(stats_row["language_rows"])}


async def _grant_incumbent_readers(conn: asyncpg.Connection, schema: str, stage_table: str) -> None:
    grantees = await conn.fetch(
        """
        SELECT DISTINCT grantee
          FROM information_schema.role_table_grants
         WHERE table_schema = $1 AND table_name = $2
           AND privilege_type = 'SELECT' AND grantee <> current_user
        """,
        schema,
        profile_artifact.PROFILE_TABLE,
    )
    stage_rel = _qual(schema, stage_table)
    for grantee_row in grantees:
        await conn.execute(f"GRANT SELECT ON TABLE {stage_rel} TO {_quote_ident(str(grantee_row['grantee']))}")


def _serving_generation_payload(
    schema: str,
    editions: list[EditionMetadata],
    generation_id: str,
    profile_rows: int,
    profile_as_of: str,
) -> dict[str, Any]:
    source_vector_items = sorted(
        (
            {"source_id": src.source_id, "dataset_id": src.dataset_id, "endpoint_id": src.endpoint_id}
            for ed in editions
            for src in ed.sources
        ),
        key=lambda descriptor: (descriptor["source_id"], descriptor["dataset_id"]),
    )
    context_vector_items = sorted(
        (
            {"source_id": src.source_id, "api_base": src.api_base, "org_name": src.org_name, "plan_name": src.plan_name}
            for ed in editions
            for src in ed.sources
        ),
        key=lambda descriptor: str(descriptor["source_id"] or ""),
    )
    source_vector_json = json.dumps(source_vector_items, sort_keys=True, separators=(",", ":"))
    context_vector_json = json.dumps(context_vector_items, sort_keys=True, separators=(",", ":"))
    source_vector_hash = hashlib.sha256(source_vector_json.encode("utf-8")).hexdigest()
    context_vector_hash = hashlib.sha256(context_vector_json.encode("utf-8")).hexdigest()
    plan_hash = hashlib.sha256(
        f"{PROFILE_FAST_STRATEGY_VERSION}:{source_vector_hash}:{profile_as_of}".encode("utf-8")
    ).hexdigest()
    proof_id = hashlib.sha256(f"{generation_id}:{source_vector_hash}".encode("utf-8")).hexdigest()
    targets_json = json.dumps(
        {
            "profile": {"schema": schema, "name": profile_artifact.PROFILE_TABLE},
            "evidence": {"schema": schema, "name": profile_artifact.PROFILE_EVIDENCE_TABLE},
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return {
        "generation_id": generation_id,
        "selection_proof_id": proof_id,
        "source_vector_hash": source_vector_hash,
        "source_vector_json": source_vector_json,
        "source_context_vector_hash": context_vector_hash,
        "source_context_vector_json": context_vector_json,
        "executable_plan_hash": plan_hash,
        "targets_json": targets_json,
        "profile_rows": profile_rows,
        "profile_as_of": profile_as_of,
    }


async def _rename_profile_indexes(
    conn: asyncpg.Connection,
    schema: str,
    from_prefix: str,
    to_prefix: str,
) -> None:
    for suffix in ("pkey", "generation_idx"):
        source_idx = _qual(schema, f"{from_prefix}_{suffix}")
        if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", source_idx):
            await conn.execute(f"ALTER INDEX {source_idx} RENAME TO {_quote_ident(f'{to_prefix}_{suffix}')}")


async def _upsert_serving_generation(
    conn: asyncpg.Connection,
    schema: str,
    serving_by_field: dict[str, Any],
    published_at_utc: datetime,
) -> None:
    """Upsert singleton_key='global' metadata row for serving_epochs cache invalidation."""
    serving_rel = _qual(schema, "provider_directory_profile_serving_generation")
    if not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", serving_rel):
        return
    await conn.execute(
        _UPSERT_SERVING_GENERATION_SQL.format(serving_rel=serving_rel),
        serving_by_field["generation_id"],
        serving_by_field["selection_proof_id"],
        profile_artifact.PROFILE_SCHEMA_VERSION,
        PROFILE_FAST_STRATEGY_VERSION,
        serving_by_field["source_vector_hash"],
        serving_by_field["source_vector_json"],
        serving_by_field["source_context_vector_hash"],
        serving_by_field["source_context_vector_json"],
        serving_by_field["executable_plan_hash"],
        serving_by_field["profile_rows"],
        serving_by_field["profile_as_of"],
        published_at_utc,
        serving_by_field["targets_json"],
    )


async def _atomic_cutover(
    conn: asyncpg.Connection,
    schema: str,
    stage_table: str,
    serving_by_field: dict[str, Any],
    published_at_utc: datetime,
) -> None:
    """Swap staged profile table into live slot under bounded 250ms lock_timeout with retry."""
    live_table = profile_artifact.PROFILE_TABLE
    prev_table = f"{live_table}_prev"
    live_rel = _qual(schema, live_table)
    await conn.execute(f"DROP TABLE IF EXISTS {_qual(schema, prev_table)}")
    for attempt in range(1, CUTOVER_MAX_ATTEMPTS + 1):
        try:
            async with conn.transaction():
                await conn.execute(f"SET LOCAL lock_timeout = '{CUTOVER_LOCK_TIMEOUT}'")
                if await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", live_rel):
                    await conn.execute(f"ALTER TABLE {live_rel} RENAME TO {_quote_ident(prev_table)}")
                    await _rename_profile_indexes(conn, schema, live_table, prev_table)
                await conn.execute(f"ALTER TABLE {_qual(schema, stage_table)} RENAME TO {_quote_ident(live_table)}")
                await _rename_profile_indexes(conn, schema, stage_table, live_table)
                await _upsert_serving_generation(conn, schema, serving_by_field, published_at_utc)
            return
        except asyncpg.LockNotAvailableError:
            if attempt >= CUTOVER_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(0.2 * attempt)


@dataclass(frozen=True)
class _RebuildHooks:
    pool_kwargs: dict[str, Any]
    edition_workers: int
    bucket_workers: int
    cancel_check: Callable[[], Awaitable[None]] | None
    progress_callback: Callable[[str, dict[str, Any]], Awaitable[None]] | None


async def _report_edition_done(
    edition: EditionMetadata,
    done_count: int,
    total_editions: int,
    edition_counts: dict[str, int],
    progress_callback: Callable[[str, dict[str, Any]], Awaitable[None]] | None,
) -> None:
    LOGGER.info(
        "profile_rebuild extracted edition %d/%d (%s, compact=%s): prac=%d role=%d facts=%d",
        done_count,
        total_editions,
        edition.schema_name,
        edition.is_compact_v2,
        edition_counts["practitioner_rows"],
        edition_counts["role_rows"],
        edition_counts["staged_fact_rows"],
    )
    if progress_callback is not None:
        await progress_callback(
            f"extracted {done_count}/{total_editions} directory editions",
            {
                "done": done_count,
                "total": total_editions,
                "editions_done": done_count,
                "editions_total": total_editions,
            },
        )


async def _extract_all_editions(
    pool: asyncpg.Pool,
    editions: list[EditionMetadata],
    profile_as_of: str,
    reduce_spec: _ReduceSpec,
    hooks: _RebuildHooks,
) -> dict[str, int]:
    """Run bounded-parallel extraction across all current editions and aggregate counts."""
    total_editions = len(editions)
    completed_counts = [0]
    if hooks.progress_callback is not None:
        await hooks.progress_callback(
            f"extracting 0/{total_editions} directory editions",
            {"done": 0, "total": total_editions, "editions_done": 0, "editions_total": total_editions},
        )

    async def _on_done(item_idx: int, edition_counts: dict[str, int]) -> None:
        completed_counts[0] += 1
        await _report_edition_done(
            editions[item_idx], completed_counts[0], total_editions, edition_counts, hooks.progress_callback
        )

    if hooks.edition_workers > 1 and total_editions > 1:
        work_items = [
            (hooks.pool_kwargs, edition, profile_as_of, reduce_spec.db_schema, reduce_spec.bucket_names)
            for edition in editions
        ]
        edition_results = await run_tasks_in_process_pool(
            min(hooks.edition_workers, total_editions),
            _edition_worker_entry,
            work_items,
            cancel_check=hooks.cancel_check,
            on_item_complete=_on_done,
        )
    else:
        edition_results = []
        for idx, edition in enumerate(editions):
            edition_counts = await _process_one_edition(
                pool, edition, profile_as_of, reduce_spec.db_schema, reduce_spec.bucket_names, hooks.cancel_check
            )
            edition_results.append(edition_counts)
            await _on_done(idx, edition_counts)
    return {
        "practitioner_rows": sum(counts["practitioner_rows"] for counts in edition_results),
        "role_rows": sum(counts["role_rows"] for counts in edition_results),
        "staged_fact_rows": sum(counts["staged_fact_rows"] for counts in edition_results),
    }


async def _reduce_all_buckets(
    pool: asyncpg.Pool,
    spec: _ReduceSpec,
    hooks: _RebuildHooks,
) -> int:
    """Run bounded-parallel reduction over all 32 NPI-hash buckets into the logged stage table."""
    completed_counts = [0]
    if hooks.progress_callback is not None:
        await hooks.progress_callback(
            f"reducing 0/{BUCKET_COUNT} profile buckets",
            {"done": 0, "total": BUCKET_COUNT, "buckets_done": 0, "buckets_total": BUCKET_COUNT},
        )

    async def _record_bucket_done(bucket_idx: int, written_rows: int) -> None:
        completed_counts[0] += 1
        done_count = completed_counts[0]
        LOGGER.info(
            "profile_rebuild reduced bucket %d/%d (b%02d): npis=%d",
            done_count,
            BUCKET_COUNT,
            bucket_idx,
            written_rows,
        )
        if hooks.progress_callback is not None:
            await hooks.progress_callback(
                f"reduced {done_count}/{BUCKET_COUNT} profile buckets",
                {
                    "done": done_count,
                    "total": BUCKET_COUNT,
                    "buckets_done": done_count,
                    "buckets_total": BUCKET_COUNT,
                },
            )

    if hooks.bucket_workers > 1:
        work_items = [(hooks.pool_kwargs, spec.bucket_names[idx], spec) for idx in range(BUCKET_COUNT)]
        bucket_counts = await run_tasks_in_process_pool(
            min(hooks.bucket_workers, BUCKET_COUNT),
            _bucket_worker_entry,
            work_items,
            cancel_check=hooks.cancel_check,
            on_item_complete=_record_bucket_done,
        )
    else:
        bucket_counts = []
        for idx in range(BUCKET_COUNT):
            written_rows = await _reduce_one_bucket(pool, spec.bucket_names[idx], spec, hooks.cancel_check)
            bucket_counts.append(written_rows)
            await _record_bucket_done(idx, written_rows)
    return sum(bucket_counts)


async def _finalize_and_swap_stage(
    pool: asyncpg.Pool,
    spec: _ReduceSpec,
    editions: list[EditionMetadata],
    profile_as_of: str,
    now_utc: datetime,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
) -> dict[str, int]:
    """Index, analyze, validate, grant readers, and atomically cut over the staged table."""
    async with pool.acquire() as conn:
        verified_by_name = await _index_and_verify_stage(conn, spec.db_schema, spec.stage_table, spec.generation_id)
        await _grant_incumbent_readers(conn, spec.db_schema, spec.stage_table)
        serving_by_field = _serving_generation_payload(
            spec.db_schema, editions, spec.generation_id, verified_by_name["profile_rows"], profile_as_of
        )
        if cancel_check is not None:
            await cancel_check()
        await _atomic_cutover(conn, spec.db_schema, spec.stage_table, serving_by_field, now_utc)
    return verified_by_name


async def _execute_rebuild_phases(
    pool: asyncpg.Pool,
    editions: list[EditionMetadata],
    reduce_spec: _ReduceSpec,
    now_utc: datetime,
    hooks: _RebuildHooks,
) -> dict[str, Any]:
    started = time.monotonic()
    profile_as_of = now_utc.strftime("%Y-%m-%d")
    extract_counts_by_name = await _extract_all_editions(pool, editions, profile_as_of, reduce_spec, hooks)
    phase1_seconds = round(time.monotonic() - started, 2)
    phase2_started = time.monotonic()
    bucket_rows_written = await _reduce_all_buckets(pool, reduce_spec, hooks)
    phase2_seconds = round(time.monotonic() - phase2_started, 2)
    phase3_started = time.monotonic()
    verified_by_name = await _finalize_and_swap_stage(
        pool, reduce_spec, editions, profile_as_of, now_utc, cancel_check=hooks.cancel_check
    )
    return {
        "generation_id": reduce_spec.generation_id,
        "strategy_version": PROFILE_FAST_STRATEGY_VERSION,
        "editions_processed": len(editions),
        "source_count": sum(len(edition.source_ids) for edition in editions),
        **extract_counts_by_name,
        **verified_by_name,
        "bucket_rows_written": bucket_rows_written,
        "phase1_extract_seconds": phase1_seconds,
        "phase2_reduce_seconds": phase2_seconds,
        "phase3_index_swap_seconds": round(time.monotonic() - phase3_started, 2),
        "total_seconds": round(time.monotonic() - started, 2),
    }


async def rebuild_provider_directory_profile_fast(
    db_schema: str,
    *,
    dsn: str | None = None,
    run_id: str | None = None,
    edition_workers: int = DEFAULT_EDITION_WORKERS,
    bucket_workers: int = DEFAULT_BUCKET_WORKERS,
    cancel_check: Callable[[], Awaitable[None]] | None = None,
    progress_callback: Callable[[str, dict[str, Any]], Awaitable[None]] | None = None,
) -> dict[str, Any]:
    """Build and atomically publish mrf.provider_directory_profile across all current named editions."""
    now_utc = datetime.now(timezone.utc)
    gen_hex = hashlib.sha256(f"{run_id or os.getpid()}:{time.time_ns()}".encode("utf-8")).hexdigest()[:32]
    stage_table = f"{profile_artifact.PROFILE_STAGE_PREFIX}_{gen_hex[:16]}"
    pool_kwargs = _asyncpg_pool_kwargs(dsn)
    pool = await asyncpg.create_pool(**pool_kwargs, min_size=2, max_size=4)
    bucket_names: list[str] = []
    has_swapped = False
    try:
        async with pool.acquire() as conn:
            editions = await _discover_editions(conn, db_schema)
            if not editions:
                return {"skipped": True, "reason": "no_current_named_editions"}
            bucket_names = await _create_bucket_tables(conn, db_schema, f"pd_prof_bkt_{gen_hex[:12]}")
            await _create_profile_stage_table(conn, db_schema, stage_table)
        reduce_spec = _ReduceSpec(
            db_schema,
            bucket_names,
            stage_table,
            {edition.edition_idx: edition for edition in editions},
            f"pdprofile_{gen_hex}",
            now_utc.replace(tzinfo=None),
        )
        hooks = _RebuildHooks(pool_kwargs, edition_workers, bucket_workers, cancel_check, progress_callback)
        metrics_by_name = await _execute_rebuild_phases(pool, editions, reduce_spec, now_utc, hooks)
        has_swapped = True
        return metrics_by_name
    finally:
        await _drop_tables_best_effort(pool, db_schema, bucket_names)
        if not has_swapped:
            await _drop_tables_best_effort(pool, db_schema, [stage_table])
        await pool.close()


async def maybe_rebuild_profile(
    directory: Any,
    ctx: dict[str, Any],
    task: dict[str, Any],
    *,
    run_id: str | None,
) -> dict[str, Any] | None:
    """Dispatch the closed ordinary profile_rebuild action without legacy custody gates."""
    if not isinstance(task, dict) or task.get("publish_artifacts_targets") != PROFILE_REBUILD_TARGET:
        return None
    if source_policy.is_source_storage_required() or not is_ordinary_profile_rebuild_request(
        task, allow_runtime_keys=True
    ):
        raise ValueError("ordinary_profile_rebuild_request_invalid")
    await directory._raise_if_resource_import_cancelled(ctx, task)
    await directory.ensure_database(False)
    schema = directory._schema()
    publish_metrics_by_name: dict[str, Any] = {
        "publish_artifacts": True,
        "publish_artifacts_only": True,
        "publish_artifacts_targets": [PROFILE_REBUILD_TARGET],
        "source_ids": [],
    }

    async def _cancel() -> None:
        await directory._raise_if_resource_import_cancelled(ctx, task)

    async def _progress(message: str, details: dict[str, Any]) -> None:
        await directory._mark_provider_directory_progress(
            run_id,
            phase="provider-directory rebuilding profiles",
            details=details,
            done=details.get("done", details.get("editions_done", 0)),
            total=details.get("total", details.get("editions_total", 1)),
            message=message,
            metrics=publish_metrics_by_name,
        )

    publish_metrics_by_name["profile"] = await rebuild_provider_directory_profile_fast(
        schema,
        run_id=run_id,
        cancel_check=_cancel,
        progress_callback=_progress,
    )
    ctx.setdefault("context", {})["audit"] = publish_metrics_by_name
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    print(
        "PROVIDER_DIRECTORY_ARTIFACT_PUBLISH_DONE\t" + json.dumps(publish_metrics_by_name, sort_keys=True, default=str)
    )
    return publish_metrics_by_name
