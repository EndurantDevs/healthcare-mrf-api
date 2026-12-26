# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cutover-safe parallel CTID-wave extraction for network_geo_search office planning."""

from __future__ import annotations

import re
import time
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, replace_compact_layout_base
from process.network_ctid_waves import (
    CtidWaveConfig,
    heap_page_count,
    is_transaction_read_only,
    qualified_relation,
    run_address_ctid_wave_rows,
    wave_timing_metrics,
)
from process.network_geo_search_office_sql import (
    OfficeExtractStageRelations,
    create_conflict_witnesses_table_sql,
    create_site_rows_table_sql,
    render_base_extract_sql,
    render_custom_extract_sql,
    split_extract_writable_cte_sql,
)
from process.network_phase_transactions import (
    build_settings_scope,
    can_commit_phase,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    optional_build_settings_scope,
    phase_address_heap,
)
from process.registry_network_import_progress import log_substep_elapsed

OFFICE_EXTRACT_WAVE_CONFIG = CtidWaveConfig(
    worker_count=6,
    wave_shards=12,
    min_pages=64,
    work_mem="512MB",
    extra_worker_settings=(("enable_nestloop", "off"),),
    target_blocks_per_shard=131_072,
    commit_interval_seconds=15.0,
)
_SERIAL_EXTRACT_SETTINGS: tuple[tuple[str, str], ...] = (
    ("enable_nestloop", "off"),
    ("hash_mem_multiplier", "4.0"),
)
_INDEX_PROBE_MAX_RAW_NPIS = 300_000
_INDEX_PROBE_PAGE_RATIO = 16
_PARALLEL_PROBE_MIN_RAW_NPIS = 4_096
_PARALLEL_PROBE_SHARDS = 24
_PARALLEL_PROBE_WORKERS = 6
_PARALLEL_PROBE_COMMIT_INTERVAL_S = 15.0


@dataclass(frozen=True, slots=True)
class OfficeExtractRelations:
    """Qualified stage relation names consumed and produced by office source extraction."""

    raw_npis: str
    raw_sites: str
    vis_aks: str
    visible_on_raw: str
    sv_dedup: str
    site_rows: str
    conflict_witnesses: str


@dataclass(frozen=True, slots=True)
class OfficeExtractInputs:
    """Source layout and probed column metadata for office source extraction."""

    layout: CompactNetworkLayout
    base_cols: frozenset[str]
    custom_cols: frozenset[str]
    has_nonempty_custom: bool


async def _prepare_extract_targets(connection: Any, relations: OfficeExtractRelations) -> None:
    """Materialize deduplicated visibility flags once and create empty output heaps."""
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {relations.sv_dedup} WITH (autovacuum_enabled = false) AS
SELECT location_key, bool_or(is_multi_vis_ak) AS is_multi_vis_ak
  FROM {relations.visible_on_raw}
 GROUP BY location_key"""
    )
    await connection.execute(f"ANALYZE {relations.sv_dedup}")
    await connection.execute(create_site_rows_table_sql(relations.site_rows))
    await connection.execute(create_conflict_witnesses_table_sql(relations.conflict_witnesses))


def _stage_relations_for_extract(
    relations: OfficeExtractRelations, *, base_rel_override: str | None = None
) -> OfficeExtractStageRelations:
    return OfficeExtractStageRelations(
        raw_npis=relations.raw_npis,
        raw_sites=relations.raw_sites,
        vis_aks=relations.vis_aks,
        sv_dedup=relations.sv_dedup,
        base_rel_override=base_rel_override,
    )


def _base_split_cte_sql(
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    base_rel_override: str | None = None,
    ctid_clause: str = "",
    raw_npis_clause: str = "",
) -> str:
    stage_rels = _stage_relations_for_extract(relations, base_rel_override=base_rel_override)
    extract_sql = render_base_extract_sql(
        inputs.layout,
        inputs.base_cols,
        stage_rels,
        has_nonempty_custom=inputs.has_nonempty_custom,
        ctid_clause=ctid_clause,
        raw_npis_clause=raw_npis_clause,
    )
    return split_extract_writable_cte_sql(
        extract_sql,
        site_rows_rel=relations.site_rows,
        conflict_witnesses_rel=relations.conflict_witnesses,
    )


def _custom_split_cte_sql(
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    base_rel_override: str | None = None,
) -> str:
    stage_rels = _stage_relations_for_extract(relations, base_rel_override=base_rel_override)
    extract_sql = render_custom_extract_sql(inputs.layout, inputs.base_cols, inputs.custom_cols, stage_rels)
    return split_extract_writable_cte_sql(
        extract_sql,
        site_rows_rel=relations.site_rows,
        conflict_witnesses_rel=relations.conflict_witnesses,
    )


def _parse_split_counts(row: Any, *, label: str) -> tuple[int, int]:
    if row is None:
        raise RuntimeError(f"Office source extraction ({label}) returned no accounting row")
    site_rows = int(row["site_rows"])
    conflict_rows = int(row["conflict_rows"])
    if site_rows < 0 or conflict_rows < 0:
        raise RuntimeError(f"Office source extraction ({label}) returned negative row counts")
    return site_rows, conflict_rows


def _sum_shard_split_counts(wave_outcome: Any, shard_rows: list[dict[str, Any]]) -> tuple[int, int]:
    """Validate complete shard accounting and return summed (site_rows, conflict_rows)."""
    if len(shard_rows) != len(wave_outcome.shard_counts) or any(count != 1 for count in wave_outcome.shard_counts):
        raise RuntimeError("Parallel office source extraction ended with incomplete shard accounting")
    expected_site_rows = 0
    expected_conflict_rows = 0
    for idx, shard_row in enumerate(shard_rows):
        s_cnt, c_cnt = _parse_split_counts(shard_row, label=f"shard-{idx}")
        expected_site_rows += s_cnt
        expected_conflict_rows += c_cnt
    return expected_site_rows, expected_conflict_rows


async def _run_custom_extract_pass(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    pinned_base: CompactAddressRelation,
) -> tuple[int, int]:
    """Run PK-probe-friendly custom extraction once against an already-pinned base edition."""
    custom_cte = _custom_split_cte_sql(inputs, relations, base_rel_override=qualified_relation(pinned_base))
    await connection.execute("SET LOCAL enable_nestloop = on")
    try:
        row = await connection.fetchrow(custom_cte)
    except BaseException:
        if not (hasattr(connection, "is_closed") and connection.is_closed()):
            with suppress(Exception):
                await connection.execute("SET LOCAL enable_nestloop = off")
        raise
    await connection.execute("SET LOCAL enable_nestloop = off")
    return _parse_split_counts(row, label="custom")


async def _verify_parallel_extract_counts(
    connection: Any,
    relations: OfficeExtractRelations,
    *,
    expected_site_rows: int,
    expected_conflict_rows: int,
) -> tuple[int, int]:
    """Confirm committed site_rows and conflict_witnesses counts match summed shard accounting."""
    await disable_coordinator_timeouts(connection)
    async with optional_build_settings_scope(connection):
        actual_site_rows = int(
            await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {relations.site_rows}") or 0
        )
        actual_conflict_rows = int(
            await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {relations.conflict_witnesses}")
            or 0
        )
    if actual_site_rows != expected_site_rows or actual_conflict_rows != expected_conflict_rows:
        raise RuntimeError(
            "Parallel office source extraction count mismatch: "
            f"site_rows={actual_site_rows}/{expected_site_rows}, "
            f"conflict_witnesses={actual_conflict_rows}/{expected_conflict_rows}"
        )
    return actual_site_rows, actual_conflict_rows


async def _finish_parallel_extract(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    wave_outcome: Any,
    shard_rows: list[dict[str, Any]],
    *,
    started: float,
) -> None:
    """Run optional repinned custom pass, verify committed counts, and log wave timings."""
    expected_site_rows, expected_conflict_rows = _sum_shard_split_counts(wave_outcome, shard_rows)
    if inputs.has_nonempty_custom:
        await disable_coordinator_timeouts(connection)
        pinned_base = await phase_address_heap(connection, wave_outcome.final_base)
        async with optional_build_settings_scope(connection, extra_settings=_SERIAL_EXTRACT_SETTINGS):
            custom_site, custom_conflict = await _run_custom_extract_pass(
                connection, inputs, relations, pinned_base=pinned_base
            )
        await commit_phase(connection)
        expected_site_rows += custom_site
        expected_conflict_rows += custom_conflict
    actual_site, actual_conflict = await _verify_parallel_extract_counts(
        connection,
        relations,
        expected_site_rows=expected_site_rows,
        expected_conflict_rows=expected_conflict_rows,
    )
    log_substep_elapsed(
        "office_source_extract",
        time.monotonic() - started,
        metrics={
            **wave_timing_metrics(wave_outcome),
            "parallel": 1,
            "site_rows": actual_site,
            "conflict_witnesses": actual_conflict,
        },
    )


async def _has_extracted_parallel_waves(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    started: float,
) -> bool:
    """Attempt cutover-safe parallel CTID-wave extraction; return False only before any shard runs."""
    pool_factory = current_worker_pool_factory()
    if pool_factory is None or not can_commit_phase(connection) or await is_transaction_read_only(connection):
        return False
    await disable_coordinator_timeouts(connection)
    initial_base = await phase_address_heap(connection, inputs.layout.base)
    if await heap_page_count(connection, qualified_relation(initial_base)) < OFFICE_EXTRACT_WAVE_CONFIG.min_pages:
        return False
    if not await commit_phase_delta(connection):
        return False
    wave_outcome, shard_rows = await run_address_ctid_wave_rows(
        connection,
        initial_base,
        shard_sql_builder=lambda resolved_base, ctid_clause: _base_split_cte_sql(
            inputs, relations, base_rel_override=resolved_base, ctid_clause=ctid_clause
        ),
        pool_factory=pool_factory,
        config=OFFICE_EXTRACT_WAVE_CONFIG,
    )
    if not wave_outcome.used_parallel:
        if shard_rows or wave_outcome.shard_counts:
            raise RuntimeError("Parallel office source extraction returned partial shard state")
        return False
    await _finish_parallel_extract(connection, inputs, relations, wave_outcome, shard_rows, started=started)
    return True


_REQUIRED_SERVICE_TYPES = frozenset({"'primary'", "'secondary'", "'practice'", "'site'"})
_SERVICE_ARRAY_RE = re.compile(r"type=anyarray\[([^\]]+)\]")


def _is_implied_service_npi_predicate(predicate: str | None, *, uses_coalesce: bool) -> bool:
    """Return True when a partial index predicate is strictly implied by render_base_extract_sql's WHERE."""
    if predicate is None:
        return True
    cleaned = re.sub(r"('(?:''|[^'])*')::(?:character varying|text)\b", r"\1", predicate, flags=re.IGNORECASE)
    cleaned = re.sub(r"(\]\s*\)*)::(?:character varying|text)\[\]", r"\1", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(
        r'(\(\s*"?type"?\s*\)|(?<![A-Za-z0-9_])"?type"?)::(?:character varying|text)\b',
        "type",
        cleaned,
        flags=re.IGNORECASE,
    )
    cleaned = re.sub(r'[()\s"]+', "", cleaned.lower())
    service_match = _SERVICE_ARRAY_RE.search(cleaned)
    if service_match is not None:
        array_values = {item.strip() for item in service_match.group(1).split(",") if item.strip()}
        if not (_REQUIRED_SERVICE_TYPES <= array_values):
            return False
        cleaned = f"{cleaned[: service_match.start()]}__svc_ok__{cleaned[service_match.end() :]}"
    npi_preds = {"coalescenpi,inferred_npiisnotnull"} if uses_coalesce else {"npiisnotnull"}
    allowed_predicates = {"__svc_ok__", *npi_preds}
    for npi_pred in npi_preds:
        allowed_predicates.add(f"__svc_ok__and{npi_pred}")
        allowed_predicates.add(f"{npi_pred}and__svc_ok__")
    return cleaned in allowed_predicates


async def _has_effective_npi_btree_index(connection: Any, qualified_base: str, base_cols: frozenset[str]) -> bool:
    """Return True when base has a valid B-tree index leading on effective-NPI usable by extract queries."""
    uses_coalesce = "inferred_npi" in base_cols
    index_rows = await connection.fetch(
        """
        SELECT pg_get_indexdef(i.indexrelid) AS definition,
               pg_get_expr(i.indpred, i.indrelid) AS predicate
          FROM pg_catalog.pg_index i
          JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
          JOIN pg_catalog.pg_am am ON am.oid = ic.relam
         WHERE i.indrelid = to_regclass($1::text)
           AND i.indisvalid
           AND i.indisready
           AND i.indislive
           AND am.amname = 'btree'
        """,
        qualified_base,
    )
    for index_row in index_rows:
        if not _is_implied_service_npi_predicate(index_row["predicate"], uses_coalesce=uses_coalesce):
            continue
        index_def = re.sub(r"\s+", " ", str(index_row["definition"]).lower().replace('"', ""))
        index_def = index_def.replace("( ", "(").replace(" )", ")")
        if uses_coalesce:
            if (
                "using btree (coalesce(npi, inferred_npi))" in index_def
                or "using btree (coalesce(npi, inferred_npi)," in index_def
                or "using btree ((coalesce(npi, inferred_npi)))" in index_def
                or "using btree ((coalesce(npi, inferred_npi))," in index_def
            ):
                return True
        elif "using btree (npi)" in index_def or "using btree (npi," in index_def:
            return True
    return False


async def _index_probe_stage_tables(connection: Any, relations: OfficeExtractRelations) -> None:
    """Add point-lookup B-tree indexes on bounded probe stage tables so nested-loop joins stay O(1)."""
    await connection.execute(f"CREATE UNIQUE INDEX ON {relations.raw_sites} (npi, premise_key)")
    await connection.execute(f"CREATE UNIQUE INDEX ON {relations.vis_aks} (npi, address_key)")
    await connection.execute(f"CREATE UNIQUE INDEX ON {relations.sv_dedup} (location_key)")
    await connection.execute(f"ANALYZE {relations.raw_sites}")
    await connection.execute(f"ANALYZE {relations.vis_aks}")
    await connection.execute(f"ANALYZE {relations.sv_dedup}")


async def _run_probe_shard_on_worker(
    pool: Any,
    base_sql: str,
    shard_cte: str,
    shard_idx: int,
) -> tuple[int, int]:
    async with pool.acquire() as worker_conn:
        async with worker_conn.transaction(isolation="repeatable_read"):
            await worker_conn.execute("SET LOCAL client_connection_check_interval = '1s'")
            await disable_coordinator_timeouts(worker_conn)
            await worker_conn.execute(f"LOCK TABLE ONLY {base_sql} IN ACCESS SHARE MODE")
            await worker_conn.execute("SET LOCAL work_mem = '256MB'")
            await worker_conn.execute("SET LOCAL enable_nestloop = on")
            await worker_conn.execute("SET LOCAL enable_hashjoin = off")
            await worker_conn.execute("SET LOCAL enable_mergejoin = off")
            row = await worker_conn.fetchrow(shard_cte)
            return _parse_split_counts(row, label=f"probe-shard-{shard_idx}")


def _unwrap_first_group_error(exc_group: ExceptionGroup) -> BaseException:
    current: BaseException = exc_group
    while isinstance(current, BaseExceptionGroup) and current.exceptions:
        current = current.exceptions[0]
    return current


async def _run_npi_probe_wave(
    pool: Any,
    base_sql: str,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    wave_slice: list[tuple[int, int]],
    wave_start: int,
) -> tuple[int, int, BaseException | None]:
    import asyncio

    tasks: list[asyncio.Task[tuple[int, int]]] = []
    try:
        async with asyncio.TaskGroup() as group:
            for offset, (lo_npi, hi_npi) in enumerate(wave_slice):
                clause = f"rn.npi >= {int(lo_npi)} AND rn.npi <= {int(hi_npi)}"
                shard_cte = _base_split_cte_sql(inputs, relations, base_rel_override=base_sql, raw_npis_clause=clause)
                tasks.append(
                    group.create_task(_run_probe_shard_on_worker(pool, base_sql, shard_cte, wave_start + offset))
                )
    except ExceptionGroup as exc_group:
        return 0, 0, _unwrap_first_group_error(exc_group)
    wave_site = 0
    wave_conflict = 0
    for task in tasks:
        s_cnt, c_cnt = task.result()
        wave_site += s_cnt
        wave_conflict += c_cnt
    return wave_site, wave_conflict, None


async def _run_parallel_npi_probe_waves(
    connection: Any,
    pool_factory: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    npi_ranges: list[tuple[int, int]],
) -> tuple[CompactAddressRelation, int, int]:
    from process.network_ctid_waves import clamped_pool_workers

    pinned_base = await phase_address_heap(connection, inputs.layout.base)
    expected_site = 0
    expected_conflict = 0
    selected_error: BaseException | None = None
    requested_workers = min(_PARALLEL_PROBE_WORKERS, len(npi_ranges))
    async with pool_factory(max_workers=requested_workers) as pool:
        worker_count = min(clamped_pool_workers(requested_workers, pool), len(npi_ranges))
        for wave_start in range(0, len(npi_ranges), worker_count):
            if wave_start > 0 and await commit_phase_delta(connection, after_seconds=_PARALLEL_PROBE_COMMIT_INTERVAL_S):
                pinned_base = await phase_address_heap(connection, pinned_base)
            base_sql = qualified_relation(pinned_base)
            wave_slice = npi_ranges[wave_start : wave_start + worker_count]
            wave_site, wave_conflict, selected_error = await _run_npi_probe_wave(
                pool, base_sql, inputs, relations, wave_slice, wave_start
            )
            if selected_error is not None:
                break
            expected_site += wave_site
            expected_conflict += wave_conflict
    if selected_error is not None:
        raise selected_error
    return pinned_base, expected_site, expected_conflict


async def _finish_parallel_probe_extract(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    pinned_base: CompactAddressRelation,
    counts: tuple[int, int, int, int],
    *,
    started: float,
) -> None:
    expected_site, expected_conflict, shard_count, raw_npi_count = counts
    if inputs.has_nonempty_custom:
        await disable_coordinator_timeouts(connection)
        pinned_base = await phase_address_heap(connection, pinned_base)
        async with optional_build_settings_scope(connection, extra_settings=_SERIAL_EXTRACT_SETTINGS):
            custom_site, custom_conflict = await _run_custom_extract_pass(
                connection, inputs, relations, pinned_base=pinned_base
            )
        await commit_phase(connection)
        expected_site += custom_site
        expected_conflict += custom_conflict
    else:
        await commit_phase(connection)
    actual_site, actual_conflict = await _verify_parallel_extract_counts(
        connection,
        relations,
        expected_site_rows=expected_site,
        expected_conflict_rows=expected_conflict,
    )
    log_substep_elapsed(
        "office_source_extract",
        time.monotonic() - started,
        metrics={
            "parallel": 1,
            "index_probe": 1,
            "shards": shard_count,
            "raw_npis": raw_npi_count,
            "site_rows": actual_site,
            "conflict_witnesses": actual_conflict,
        },
    )


async def _has_extracted_parallel_index_probe(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    raw_npi_count: int,
    started: float,
) -> bool:
    """Probe base in parallel across sorted disjoint NPI ranges under cutover-safe wave commits."""
    pool_factory = current_worker_pool_factory()
    if (
        raw_npi_count < _PARALLEL_PROBE_MIN_RAW_NPIS
        or pool_factory is None
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
    ):
        return False
    range_rows = await connection.fetch(
        f"SELECT min(npi)::bigint AS lo_npi, max(npi)::bigint AS hi_npi "
        f"FROM (SELECT npi, ntile($1::integer) OVER (ORDER BY npi) AS bucket FROM ONLY {relations.raw_npis}) b "
        f"GROUP BY bucket ORDER BY bucket",
        min(_PARALLEL_PROBE_SHARDS, raw_npi_count),
    )
    npi_ranges = [(int(entry["lo_npi"]), int(entry["hi_npi"])) for entry in range_rows]
    if len(npi_ranges) <= 1 or not await commit_phase_delta(connection):
        return False
    await disable_coordinator_timeouts(connection)
    pinned_base, expected_site, expected_conflict = await _run_parallel_npi_probe_waves(
        connection, pool_factory, inputs, relations, npi_ranges
    )
    await _finish_parallel_probe_extract(
        connection,
        inputs,
        relations,
        pinned_base,
        (expected_site, expected_conflict, len(npi_ranges), raw_npi_count),
        started=started,
    )
    return True


async def _run_serial_index_probe_extract(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    pinned_base: CompactAddressRelation,
    base_sql: str,
) -> tuple[int, int]:
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        await disable_coordinator_timeouts(connection)
    total_site = 0
    total_conflict = 0
    async with build_settings_scope(
        connection, extra_settings=(("enable_nestloop", "on"), ("hash_mem_multiplier", "4.0"))
    ):
        base_cte = _base_split_cte_sql(inputs, relations, base_rel_override=base_sql)
        base_site, base_conflict = _parse_split_counts(await connection.fetchrow(base_cte), label="index-probe-base")
        total_site += base_site
        total_conflict += base_conflict
        if inputs.has_nonempty_custom:
            custom_site, custom_conflict = await _run_custom_extract_pass(
                connection, inputs, relations, pinned_base=pinned_base
            )
            total_site += custom_site
            total_conflict += custom_conflict
    if can_commit_phase(connection):
        await commit_phase(connection)
    return total_site, total_conflict


async def _has_extracted_by_index_probe(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
    *,
    started: float,
) -> bool:
    """Short-circuit empty or selective raw_npis extracts via serial or parallel B-tree index probe."""
    raw_npi_count = int(await connection.fetchval(f"SELECT count(*)::bigint FROM ONLY {relations.raw_npis}") or 0)
    if raw_npi_count == 0:
        log_substep_elapsed(
            "office_source_extract",
            time.monotonic() - started,
            metrics={"parallel": 0, "index_probe": 1, "raw_npis": 0, "site_rows": 0, "conflict_witnesses": 0},
        )
        return True
    if raw_npi_count > _INDEX_PROBE_MAX_RAW_NPIS:
        return False
    pinned_base = await phase_address_heap(connection, inputs.layout.base)
    base_sql = qualified_relation(pinned_base)
    base_pages = await heap_page_count(connection, base_sql)
    if base_pages >= OFFICE_EXTRACT_WAVE_CONFIG.min_pages and raw_npi_count * _INDEX_PROBE_PAGE_RATIO > base_pages:
        return False
    if not await _has_effective_npi_btree_index(connection, base_sql, inputs.base_cols):
        return False
    await _index_probe_stage_tables(connection, relations)
    if await _has_extracted_parallel_index_probe(
        connection, inputs, relations, raw_npi_count=raw_npi_count, started=started
    ):
        return True
    total_site, total_conflict = await _run_serial_index_probe_extract(
        connection, inputs, relations, pinned_base, base_sql
    )
    log_substep_elapsed(
        "office_source_extract",
        time.monotonic() - started,
        metrics={
            "parallel": 0,
            "index_probe": 1,
            "raw_npis": raw_npi_count,
            "site_rows": total_site,
            "conflict_witnesses": total_conflict,
        },
    )
    return True


async def extract_office_sources(
    connection: Any,
    inputs: OfficeExtractInputs,
    relations: OfficeExtractRelations,
) -> None:
    """Populate site_rows and narrow conflict_witnesses via index probe, parallel CTID waves, or serial fallback."""
    started = time.monotonic()
    async with build_settings_scope(connection, extra_settings=_SERIAL_EXTRACT_SETTINGS):
        await _prepare_extract_targets(connection, relations)
    if await _has_extracted_by_index_probe(connection, inputs, relations, started=started):
        return
    if await _has_extracted_parallel_waves(connection, inputs, relations, started=started):
        return
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        await disable_coordinator_timeouts(connection)
    async with build_settings_scope(connection, extra_settings=_SERIAL_EXTRACT_SETTINGS):
        serial_base = await phase_address_heap(connection, inputs.layout.base)
        serial_inputs = OfficeExtractInputs(
            layout=replace_compact_layout_base(inputs.layout, serial_base),
            base_cols=inputs.base_cols,
            custom_cols=inputs.custom_cols,
            has_nonempty_custom=inputs.has_nonempty_custom,
        )
        total_site = 0
        total_conflict = 0
        if serial_inputs.has_nonempty_custom:
            custom_site, custom_conflict = await _run_custom_extract_pass(
                connection, serial_inputs, relations, pinned_base=serial_base
            )
            total_site += custom_site
            total_conflict += custom_conflict
        base_cte = _base_split_cte_sql(serial_inputs, relations, base_rel_override=qualified_relation(serial_base))
        base_site, base_conflict = _parse_split_counts(await connection.fetchrow(base_cte), label="serial-base")
        total_site += base_site
        total_conflict += base_conflict
    log_substep_elapsed(
        "office_source_extract",
        time.monotonic() - started,
        metrics={"parallel": 0, "site_rows": total_site, "conflict_witnesses": total_conflict},
    )
