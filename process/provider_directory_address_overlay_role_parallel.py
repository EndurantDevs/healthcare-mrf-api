# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded-memory two-stage parallel insert for the PractitionerRole address overlay."""

from __future__ import annotations

import asyncio
import os
import re
import time
from dataclasses import dataclass
from typing import Any

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_collapse as overlay_collapse
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_overlay_compact_staging as compact_staging

DEFAULT_ROLE_MIN_PAGES = 16_384
ROLE_CTID_MAX_CHUNK_PAGES = 100_000
ROLE_CTID_MIN_CHUNK_PAGES = 8_192
DEFAULT_ROLE_WORK_MEM = "256MB"
_WORK_MEM_RE = re.compile(r"^[1-9][0-9]{0,5}(?:kB|MB|GB)$")
_ROLE_TABLE_NAME = "provider_directory_practitioner_role"
_ROLE_UNIQUE_KEY_COLUMNS = frozenset({"source_id", "resource_id"})

_STAGE1_INSERT_SQL_TEMPLATE = """
INSERT INTO {partition_table_ref} (
    part_id,
    source_id,
    last_seen_run_id,
    npi,
    loc_res_id,
    role_phone,
    role_fax,
    prac_phone,
    prac_fax,
    singleton_guard,
    role_ids,
    max_role_updated_at,
    has_null_role_updated_at,
    max_prac_updated_at
)
WITH raw_slice AS MATERIALIZED (
    SELECT
        role.source_id::varchar AS source_id,
        role.last_seen_run_id::varchar AS last_seen_run_id,
        role.resource_id::varchar AS resource_id,
        role.npi AS role_npi,
        NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '') AS prac_res_id,
        role.location_refs,
        role.healthcare_service_refs,
        {role_phone_expr} AS role_phone,
        {role_fax_expr} AS role_fax,
        role.updated_at AS role_updated_at
      FROM {practitioner_role_table} AS role
     WHERE role.active IS DISTINCT FROM false
       AND (role.source_id <> 'cms-npd' OR role.practitioner_ref ~ '^Practitioner/[A-Za-z0-9.-]{{1,64}}$')
       AND NULLIF(regexp_replace(COALESCE(role.practitioner_ref, ''), '^.*/', ''), '') IS NOT NULL{ctid_clause}{component_scope}
),
distinct_pracs AS MATERIALIZED (
    SELECT DISTINCT source_id, prac_res_id
      FROM raw_slice
),
prac_lookup AS MATERIALIZED (
    SELECT
        practitioner.source_id::varchar AS source_id,
        practitioner.resource_id::varchar AS prac_res_id,
        practitioner.npi AS prac_npi,
        practitioner.updated_at AS prac_updated_at,
        {prac_phone_expr} AS prac_phone,
        {prac_fax_expr} AS prac_fax
      FROM distinct_pracs AS dp
      JOIN {practitioner_table} AS practitioner
        ON practitioner.source_id = dp.source_id
       AND practitioner.resource_id = dp.prac_res_id
       AND practitioner.active IS DISTINCT FROM false
),
expanded AS (
    SELECT
        role.source_id,
        role.last_seen_run_id,
        COALESCE(prac.prac_npi, role.role_npi)::bigint AS npi,
        lref.loc_res_id::varchar AS loc_res_id,
        role.role_phone,
        role.role_fax,
        prac.prac_phone,
        prac.prac_fax,
        CASE
            WHEN NULLIF(split_part({member_id_expr}, ':', 4), '') IS DISTINCT FROM role.resource_id
            THEN {member_id_expr}::varchar
            ELSE ''::varchar
        END AS singleton_guard,
        role.resource_id,
        role.role_updated_at,
        prac.prac_updated_at
      FROM raw_slice AS role
      JOIN prac_lookup AS prac
        ON prac.source_id = role.source_id
       AND prac.prac_res_id = role.prac_res_id
      CROSS JOIN LATERAL (
          SELECT DISTINCT NULLIF(regexp_replace(location_ref.value, '^.*/', ''), '') AS loc_res_id
            FROM (
                {component_role_location_refs_sql}
            ) AS location_ref(value)
           WHERE (role.source_id <> 'cms-npd' OR location_ref.value ~ '^Location/[A-Za-z0-9.-]{{1,64}}$')
      ) AS lref
     WHERE COALESCE(prac.prac_npi, role.role_npi) BETWEEN 1000000000 AND 9999999999
       AND lref.loc_res_id IS NOT NULL
)
SELECT
    (npi % {partition_count})::smallint AS part_id,
    source_id,
    last_seen_run_id,
    npi,
    loc_res_id,
    role_phone,
    role_fax,
    prac_phone,
    prac_fax,
    singleton_guard,
    array_agg(DISTINCT resource_id)::varchar[] AS role_ids,
    max(role_updated_at) AS max_role_updated_at,
    bool_or(role_updated_at IS NULL) AS has_null_role_updated_at,
    max(CASE WHEN role_updated_at IS NULL THEN prac_updated_at END) AS max_prac_updated_at
  FROM expanded
 GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10;
""".strip()

_STAGE2_SELECT_SQL_TEMPLATE = """
WITH merged_part AS MATERIALIZED (
    SELECT
        part_row.source_id,
        part_row.last_seen_run_id,
        part_row.npi,
        part_row.loc_res_id,
        part_row.role_phone,
        part_row.role_fax,
        part_row.prac_phone,
        part_row.prac_fax,
        part_row.singleton_guard,
        array_agg(DISTINCT expanded_rid.role_id)::varchar[] AS role_ids,
        max(part_row.max_role_updated_at) AS max_role_updated_at,
        bool_or(part_row.has_null_role_updated_at) AS has_null_role_updated_at,
        max(part_row.max_prac_updated_at) AS max_prac_updated_at
      FROM {child_partition_ref} AS part_row
      CROSS JOIN LATERAL unnest(part_row.role_ids) AS expanded_rid(role_id)
     GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
),
distinct_locs AS MATERIALIZED (
    SELECT DISTINCT source_id, loc_res_id
      FROM merged_part
),
loc_lookup AS MATERIALIZED (
    SELECT
        loc.source_id::varchar AS source_id,
        loc.resource_id::varchar AS loc_res_id,
        CASE
            WHEN loc.address_key ~* '{uuid_re}' THEN loc.address_key::uuid
            WHEN keyed.address_key IS NOT NULL THEN keyed.address_key::uuid
            ELSE {qschema}.addr_key_v1(
                loc.first_line,
                loc.second_line,
                loc.city_name,
                COALESCE(NULLIF(loc.state_name, ''), loc.state_code),
                loc.postal_code,
                {location_country_expr}
            )
        END AS address_key,
        loc.first_line::varchar AS first_line,
        loc.second_line::varchar AS second_line,
        loc.city_name::varchar AS city_name,
        COALESCE(NULLIF(loc.state_name, ''), loc.state_code)::varchar AS state_name,
        loc.state_code::varchar AS state_code,
        loc.postal_code::varchar AS postal_code,
        {location_country_expr}::varchar AS country_code,
        loc.telephone_number::varchar AS telephone_number,
        loc.fax_number::varchar AS fax_number,
        loc.phone_number::varchar AS phone_number,
        loc.fax_number_digits::varchar AS fax_number_digits,
        {location_lat_expr} AS lat,
        {location_long_expr} AS long,
        loc.updated_at AS loc_updated_at
      FROM distinct_locs AS dl
      JOIN {location_table} AS loc
        ON loc.source_id = dl.source_id
       AND loc.resource_id = dl.loc_res_id
      LEFT JOIN {location_key_table} AS keyed
        ON keyed.source_id = loc.source_id
       AND keyed.resource_id = loc.resource_id
       {loc_key_row_version}
     WHERE (loc.status IS NULL OR lower(loc.status) <> 'inactive')
       AND NULLIF(TRIM(loc.first_line), '') IS NOT NULL
       AND NULLIF(TRIM(loc.city_name), '') IS NOT NULL
       AND NULLIF(TRIM(loc.postal_code), '') IS NOT NULL
       AND (loc.source_id <> 'cms-npd' OR (
            lower(COALESCE(loc.mode, '')) <> 'kind' AND EXISTS (
            SELECT 1 FROM jsonb_array_elements(COALESCE(loc.addresses::jsonb, '[]'::jsonb)) AS physical_address(value)
             WHERE lower(physical_address.value->>'use') = 'work'
               AND lower(physical_address.value->>'type') IN ('physical', 'both')
            )
       ))
),
loc_joined AS (
    SELECT
        merged.source_id,
        merged.last_seen_run_id,
        'PractitionerRole'::varchar AS resource_type,
        merged.npi,
        merged.loc_res_id,
        merged.singleton_guard,
        merged.role_ids,
        loc.address_key,
        loc.first_line,
        loc.second_line,
        loc.city_name,
        loc.state_name,
        loc.state_code,
        loc.postal_code,
        loc.country_code,
        COALESCE(
            CASE WHEN loc.phone_number IS NOT NULL THEN loc.telephone_number END,
            merged.role_phone,
            merged.prac_phone
        )::varchar AS telephone_number,
        COALESCE(
            merged.role_fax,
            loc.fax_number,
            merged.prac_fax
        )::varchar AS fax_number,
        COALESCE(
            loc.phone_number,
            {role_phone_number_expr},
            {practitioner_phone_number_expr}
        )::varchar AS phone_number,
        COALESCE(
            {role_fax_number_expr},
            loc.fax_number_digits,
            {practitioner_fax_number_expr}
        )::varchar AS fax_number_digits,
        loc.lat,
        loc.long,
        'street'::varchar AS address_precision,
        GREATEST(
            merged.max_role_updated_at,
            CASE
                WHEN merged.has_null_role_updated_at
                THEN COALESCE(loc.loc_updated_at, merged.max_prac_updated_at)
            END
        ) AS source_updated_at
      FROM merged_part AS merged
      JOIN loc_lookup AS loc
        ON loc.source_id = merged.source_id
       AND loc.loc_res_id = merged.loc_res_id
     WHERE loc.address_key IS NOT NULL
)
SELECT
    MIN({member_id_expr})::varchar AS source_record_id,
    loc_joined.source_id,
    loc_joined.last_seen_run_id,
    loc_joined.resource_type,
    (MIN(ARRAY[{member_id_expr}, member_rid.role_id]))[2]::varchar AS resource_id,
    loc_joined.npi,
    loc_joined.address_key,
    loc_joined.first_line,
    loc_joined.second_line,
    loc_joined.city_name,
    loc_joined.state_name,
    loc_joined.state_code,
    loc_joined.postal_code,
    loc_joined.country_code,
    loc_joined.telephone_number,
    loc_joined.fax_number,
    loc_joined.phone_number,
    loc_joined.fax_number_digits,
    loc_joined.lat,
    loc_joined.long,
    loc_joined.address_precision,
    MAX(loc_joined.source_updated_at) AS source_updated_at,
    now() AS published_at,
    CASE
        WHEN COUNT(DISTINCT {member_id_expr}) > 1
        THEN ARRAY_AGG(DISTINCT {member_id_expr} ORDER BY {member_id_expr})::varchar[]
        ELSE NULL::varchar[]
    END AS {member_column}
  FROM loc_joined
  CROSS JOIN LATERAL unnest(loc_joined.role_ids) AS member_rid(role_id)
 GROUP BY {group_by_columns}
""".strip()


@dataclass(frozen=True)
class ParallelRolePlan:
    """Resolved chunking, partitioning, and concurrency settings for PractitionerRole."""

    heap_pages: int
    concurrency: int
    partition_count: int
    ctid_predicates: tuple[str, ...]
    work_mem: str
    use_separate_transactions: bool


def _env_non_negative_int(env_name: str, default: int) -> int:
    raw_value = os.getenv(env_name)
    if raw_value is None:
        return default
    try:
        parsed = int(raw_value.strip())
    except ValueError:
        return default
    return max(0, parsed)


def configured_role_work_mem() -> str:
    """Return a validated PostgreSQL work_mem setting for parallel role workers."""
    raw_value = (os.getenv("HLTHPRT_OVERLAY_ROLE_WORK_MEM") or "").strip()
    return raw_value if _WORK_MEM_RE.fullmatch(raw_value) else DEFAULT_ROLE_WORK_MEM


def partition_count_for_pages(heap_pages: int) -> int:
    """Select Stage 2 hash partition count proportional to the staged role heap."""
    if heap_pages >= 1_000_000:
        return 32
    if heap_pages >= 100_000:
        return 16
    return 8


def role_ctid_predicates(heap_pages: int, *, concurrency: int) -> tuple[str, ...]:
    """Split the PractitionerRole heap into contiguous, exhaustive Tid Range Scan chunks."""
    if heap_pages < ROLE_CTID_MIN_CHUNK_PAGES * 2:
        return ("",)
    target_chunks = max(concurrency * 4, 2)
    step = min(
        ROLE_CTID_MAX_CHUNK_PAGES,
        max(ROLE_CTID_MIN_CHUNK_PAGES, (heap_pages + target_chunks - 1) // target_chunks),
    )
    if step >= heap_pages:
        return ("",)
    predicates: list[str] = []
    start = 0
    while start < heap_pages:
        end = start + step
        if start == 0:
            predicates.append(f"role.ctid < '({end},0)'::tid")
        elif end >= heap_pages:
            predicates.append(f"role.ctid >= '({start},0)'::tid")
            break
        else:
            predicates.append(f"(role.ctid >= '({start},0)'::tid AND role.ctid < '({end},0)'::tid)")
        start = end
    return tuple(predicates) if len(predicates) > 1 else ("",)


def _is_staged_role_override(fhir: Any) -> bool:
    """Return True when PractitionerRole resolves to a unique edition-staged scratch heap."""
    overrides = getattr(fhir, "_PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES", None)
    if overrides is None:
        return False
    scoped_relation = overrides.get().get(_ROLE_TABLE_NAME)
    return isinstance(scoped_relation, str) and scoped_relation != _ROLE_TABLE_NAME


def _is_admitted_overlay_build(fhir: Any) -> bool:
    """Return True for admitted CMS or Profile builds whose scratch tables are pre-accounted."""
    from process.provider_directory_cms_preparation import _ACTIVE as nonprofile_admission

    return nonprofile_admission.get() is not None or fhir._provider_directory_profile_capacity_admission() is not None


async def _has_unique_source_resource_index(fhir: Any, relation_ref: str) -> bool:
    """Return True when the physical role table enforces unique (source_id, resource_id)."""
    index_rows = await fhir.db.all(
        """
        SELECT ARRAY(
            SELECT att.attname::text
              FROM unnest(idx.indkey) WITH ORDINALITY AS key_col(attnum, ordinal)
              JOIN pg_catalog.pg_attribute AS att
                ON att.attrelid = idx.indrelid
               AND att.attnum = key_col.attnum
             WHERE key_col.ordinal <= idx.indnkeyatts
             ORDER BY key_col.ordinal
        ) AS key_columns
          FROM pg_catalog.pg_index AS idx
         WHERE idx.indrelid = to_regclass(:relation_ref)
           AND idx.indisunique
           AND idx.indisvalid
           AND NOT idx.indisexclusion
           AND idx.indexprs IS NULL
           AND idx.indpred IS NULL
        """,
        relation_ref=relation_ref,
    )
    for index_row in index_rows:
        key_columns = index_row[0] if index_row else None
        if key_columns and set(key_columns) == _ROLE_UNIQUE_KEY_COLUMNS and len(key_columns) == 2:
            return True
    return False


def _is_parallel_role_enabled(fhir: Any) -> bool:
    """Return True when the native overlay path is active and the build is not admitted."""
    return overlay_keys._native_location_batch(fhir) is not None and not _is_admitted_overlay_build(fhir)


async def inspect_parallel_role_plan(fhir: Any, schema: str) -> ParallelRolePlan | None:
    """Return an execution plan when PractitionerRole qualifies for two-stage parallel insert."""
    if not _is_parallel_role_enabled(fhir) or getattr(fhir.db, "engine", None) is None:
        return None
    role_relation = fhir._qt(schema, _ROLE_TABLE_NAME)
    if not role_relation or role_relation.lstrip().startswith("("):
        return None
    meta_row = await fhir.db.first(
        """
        SELECT cls.relkind::text,
               (pg_catalog.pg_relation_size(cls.oid) / current_setting('block_size')::bigint)::bigint
          FROM pg_catalog.pg_class AS cls
         WHERE cls.oid = to_regclass(:relation_ref)
        """,
        relation_ref=role_relation,
    )
    if meta_row is None or meta_row[0] != "r" or meta_row[1] is None:
        return None
    heap_pages = int(meta_row[1])
    min_pages = _env_non_negative_int("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", DEFAULT_ROLE_MIN_PAGES)
    if heap_pages < min_pages:
        return None
    if not _is_staged_role_override(fhir) and not await _has_unique_source_resource_index(fhir, role_relation):
        return None
    has_outer_tx = hasattr(fhir.db, "_transaction_binding") and fhir.db._transaction_binding() is not None
    concurrency = 1 if has_outer_tx else compact_staging.staging_concurrency(fhir)
    return ParallelRolePlan(
        heap_pages=heap_pages,
        concurrency=concurrency,
        partition_count=partition_count_for_pages(heap_pages),
        ctid_predicates=role_ctid_predicates(heap_pages, concurrency=concurrency),
        work_mem=configured_role_work_mem(),
        use_separate_transactions=not has_outer_tx,
    )


def _telecom_lookup_sql(column_expr: str, system: str) -> str:
    """Extract the first non-blank phone or fax value only when a JSON array is non-empty."""
    return (
        f"CASE WHEN {column_expr} IS NOT NULL "
        f"AND jsonb_typeof({column_expr}::jsonb) = 'array' "
        f"AND jsonb_array_length({column_expr}::jsonb) > 0 "
        "THEN ("
        "SELECT telecom.value->>'value' "
        f"FROM jsonb_array_elements({column_expr}::jsonb) AS telecom(value) "
        f"WHERE telecom.value->>'system' = '{system}' "
        "AND NULLIF(TRIM(telecom.value->>'value'), '') IS NOT NULL "
        "LIMIT 1"
        ") END"
    )


def build_stage1_insert_sql(
    context_by_name: dict[str, str],
    *,
    partition_table_ref: str,
    partition_count: int,
    ctid_predicate: str,
) -> str:
    """Build one bounded Stage 1 map+pre-collapse INSERT for a single PractitionerRole ctid slice."""
    ctid_clause = f"\n       AND {ctid_predicate}" if ctid_predicate else ""
    member_id_expr = (
        "('provider_directory_fhir:practitioner_role:' || role.source_id || ':' || "
        "role.resource_id || ':' || lref.loc_res_id)"
    )
    return _STAGE1_INSERT_SQL_TEMPLATE.format(
        **context_by_name,
        partition_table_ref=partition_table_ref,
        partition_count=partition_count,
        ctid_clause=ctid_clause,
        role_phone_expr=_telecom_lookup_sql("role.telecom", "phone"),
        role_fax_expr=_telecom_lookup_sql("role.telecom", "fax"),
        prac_phone_expr=_telecom_lookup_sql("practitioner.telecom", "phone"),
        prac_fax_expr=_telecom_lookup_sql("practitioner.telecom", "fax"),
        member_id_expr=member_id_expr,
    )


def build_stage2_select_sql(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    child_partition_ref: str,
) -> str:
    """Build the Stage 2 reduce+location-join+collapse SELECT for one NPI hash partition."""
    contact_by_name = {
        **fhir._contact_pair_sql_context("role", "merged.role_phone", "merged.role_fax", "loc.country_code"),
        **fhir._contact_pair_sql_context("practitioner", "merged.prac_phone", "merged.prac_fax", "loc.country_code"),
    }
    member_id_expr = (
        "('provider_directory_fhir:practitioner_role:' || loc_joined.source_id || ':' || "
        "member_rid.role_id || ':' || loc_joined.loc_res_id)::varchar"
    )
    group_by_columns = ", ".join(
        (
            *(f"loc_joined.{col}" for col in overlay_collapse.OVERLAY_CONTENT_KEY_COLUMNS),
            "loc_joined.singleton_guard",
        )
    )
    render_by_name = {
        **context_by_name,
        **contact_by_name,
        "child_partition_ref": child_partition_ref,
        "member_id_expr": member_id_expr,
        "member_column": overlay_collapse.OVERLAY_MEMBER_COLUMN,
        "group_by_columns": group_by_columns,
    }
    return _STAGE2_SELECT_SQL_TEMPLATE.format(**render_by_name)


async def _create_partitioned_scratch(
    fhir: Any,
    schema: str,
    owner_run_id: str | None,
    partition_count: int,
) -> tuple[str, tuple[str, ...]]:
    """Create an owner-tagged partitioned scratch table with UNLOGGED child partitions."""
    parent_name = fhir._address_overlay_stage_table_name(owner_run_id)
    parent_ref = fhir._unscoped_qt(schema, parent_name)
    await fhir.db.status(
        f"""
        CREATE TABLE {parent_ref} (
            part_id smallint NOT NULL,
            source_id varchar NOT NULL,
            last_seen_run_id varchar,
            npi bigint NOT NULL,
            loc_res_id varchar NOT NULL,
            role_phone text,
            role_fax text,
            prac_phone text,
            prac_fax text,
            singleton_guard varchar NOT NULL,
            role_ids varchar[] NOT NULL,
            max_role_updated_at timestamp without time zone,
            has_null_role_updated_at boolean NOT NULL,
            max_prac_updated_at timestamp without time zone
        ) PARTITION BY LIST (part_id);
        """
    )
    child_refs: list[str] = []
    try:
        for part_id in range(partition_count):
            child_name = fhir._address_overlay_stage_table_name(owner_run_id)
            child_ref = fhir._unscoped_qt(schema, child_name)
            await fhir.db.status(
                f"CREATE UNLOGGED TABLE {child_ref} PARTITION OF {parent_ref} FOR VALUES IN ({part_id});"
            )
            child_refs.append(child_ref)
    except Exception:
        await fhir._drop_address_overlay_stage_best_effort(parent_ref)
        raise
    return parent_ref, tuple(child_refs)


async def _execute_worker_statement(
    fhir: Any,
    sql_text: str,
    query_param_dict: dict[str, Any],
    *,
    plan: ParallelRolePlan,
    truncate_ref: str | None = None,
) -> int:
    """Run one Stage 1 or Stage 2 statement with scoped memory and optional partition cleanup."""

    async def _run_body() -> int:
        await fhir.db.status(f"SET LOCAL work_mem = '{plan.work_mem}';")
        if plan.concurrency > 1:
            await fhir.db.status("SET LOCAL max_parallel_workers_per_gather = 0;")
        inserted_count = fhir._coerce_rowcount(await fhir.db.status(sql_text, **query_param_dict))
        if truncate_ref is not None:
            await fhir.db.status(f"TRUNCATE {truncate_ref};")
        return inserted_count

    if plan.use_separate_transactions:
        async with fhir.db.transaction():
            return await _run_body()
    return await _run_body()


async def _run_bounded(work_coros: list[Any], concurrency: int) -> list[int]:
    """Execute worker coroutines with bounded concurrency and return row counts."""
    if concurrency <= 1:
        counts: list[int] = []
        for work_coro in work_coros:
            counts.append(await work_coro())
        return counts
    semaphore = asyncio.Semaphore(concurrency)

    async def _guarded(work_coro: Any) -> int:
        async with semaphore:
            return await work_coro()

    return list(await asyncio.gather(*(_guarded(work_coro) for work_coro in work_coros)))


def _build_role_context(
    fhir: Any,
    schema: str,
    stage_table: str,
    *,
    run_id: str | None,
    source_ids: list[str],
    location_key_table: str | None,
) -> dict[str, str]:
    """Assemble the exact SQL context dictionary shared with the standard overlay template."""
    context_by_name = fhir._address_overlay_sql_context(schema, stage_table, run_id)
    if location_key_table:
        context_by_name["location_key_table"] = fhir._unscoped_qt(schema, location_key_table)
        context_by_name.update(overlay_keys.ROW_VERSION_MATCH_SQL_BY_NAME)
    context_by_name["component_scope"] = fhir._provider_directory_overlay_scope_filter(
        "role",
        run_id=run_id,
        source_ids=source_ids,
    )
    return context_by_name


async def _run_stage1_map(
    fhir: Any,
    context_by_name: dict[str, str],
    query_param_dict: dict[str, Any],
    *,
    parent_ref: str,
    plan: ParallelRolePlan,
) -> int:
    """Populate the NPI-partitioned scratch table across bounded ctid chunks."""
    started = time.monotonic()
    stage1_jobs = [
        lambda ctid_predicate=ctid_predicate: _execute_worker_statement(
            fhir,
            build_stage1_insert_sql(
                context_by_name,
                partition_table_ref=parent_ref,
                partition_count=plan.partition_count,
                ctid_predicate=ctid_predicate,
            ),
            query_param_dict,
            plan=plan,
        )
        for ctid_predicate in plan.ctid_predicates
    ]
    stage1_total = sum(await _run_bounded(stage1_jobs, plan.concurrency))
    await overlay_keys.report_step(
        f"practitioner_role stage1 chunks={len(plan.ctid_predicates)} "
        f"rows={stage1_total} seconds={time.monotonic() - started:.0f}"
    )
    return stage1_total


async def _run_stage2_reduce(
    fhir: Any,
    context_by_name: dict[str, str],
    *,
    child_refs: tuple[str, ...],
    plan: ParallelRolePlan,
) -> int:
    """Reduce each NPI partition, join locations and archive fields, and insert into stage."""
    stage2_jobs = [
        lambda child_ref=child_ref: _execute_worker_statement(
            fhir,
            overlay_batch.component_insert_sql(
                fhir,
                context_by_name,
                build_stage2_select_sql(fhir, context_by_name, child_partition_ref=child_ref),
            ),
            {},
            plan=plan,
            truncate_ref=child_ref,
        )
        for child_ref in child_refs
    ]
    return sum(await _run_bounded(stage2_jobs, plan.concurrency))


async def insert_practitioner_role_parallel(
    fhir: Any,
    schema: str,
    stage_table: str,
    *,
    run_id: str | None,
    source_ids: list[str],
    query_param_dict: dict[str, Any],
    location_key_table: str | None,
) -> int | None:
    """Insert collapsed PractitionerRole rows via two-stage parallel map-reduce when eligible."""
    plan = await inspect_parallel_role_plan(fhir, schema)
    if plan is None:
        return None
    context_by_name = _build_role_context(
        fhir,
        schema,
        stage_table,
        run_id=run_id,
        source_ids=source_ids,
        location_key_table=location_key_table,
    )
    owner_run_id = overlay_keys._BUILD_SCOPE.get()[0] or run_id
    parent_ref, child_refs = await _create_partitioned_scratch(fhir, schema, owner_run_id, plan.partition_count)
    try:
        await _run_stage1_map(fhir, context_by_name, query_param_dict, parent_ref=parent_ref, plan=plan)
        return await _run_stage2_reduce(fhir, context_by_name, child_refs=child_refs, plan=plan)
    finally:
        await fhir._drop_address_overlay_stage_best_effort(parent_ref)
