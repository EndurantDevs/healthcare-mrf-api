# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synchronized cutover-safe ctid-wave staging for network_geo_search_staged."""

from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_ctid_waves import (
    CtidWaveConfig,
    drop_tables_via_pool,
    has_matching_location_key_btree,
    has_unique_location_key_index,
    heap_page_count,
    is_transaction_read_only,
    qualified_relation,
    run_address_ctid_waves,
    wave_timing_metrics,
)
from process.network_geo_search_parallel import (
    _LOO_SOURCE_CASTS,
    LOO_CARRY_COLUMNS,
    OFFICE_STAGED_CARRY_COLUMNS,
    _scoped_address_arm_sql,
    _scoped_base_score_fallback_sql,
    _with_optional_score_defaults,
)
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    commit_phase_delta,
    current_worker_pool_factory,
    disable_coordinator_timeouts,
    fetch_parallel_row,
    fetch_parallel_val,
    optional_build_settings_scope,
    phase_address_heap,
)
from process.registry_network_import_progress import log_substep_elapsed

NET_AGG_TABLE = "network_geo_search_net_agg"
_STAGED_WAVE_CONFIG = CtidWaveConfig(
    worker_count=6,
    wave_shards=24,
    min_pages=64,
    work_mem="256MB",
    extra_worker_settings=(("enable_hashjoin", "off"), ("enable_mergejoin", "off")),
    target_blocks_per_shard=131_072,
    commit_interval_seconds=15.0,
)


class StagedGeoSearchCount(int):
    """Row count returned by parallel staging carrying read-only fused score and legacy-logit flags."""

    def __new__(
        cls,
        value: int,
        *,
        has_populated_scores: bool | None = None,
        has_legacy_null_logits: bool | None = None,
    ) -> StagedGeoSearchCount:
        instance = super().__new__(cls, value)
        object.__setattr__(instance, "_has_populated_scores", has_populated_scores)
        object.__setattr__(instance, "_has_legacy_null_logits", has_legacy_null_logits)
        return instance

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError(f"StagedGeoSearchCount is immutable; cannot set {name!r}")

    @property
    def has_populated_scores(self) -> bool | None:
        """Whether staged rows carry populated v5 confidence scores (or staged is empty)."""
        return self._has_populated_scores

    @property
    def has_legacy_null_logits(self) -> bool | None:
        """Whether any staged row requires legacy credit-table LOO fallback."""
        return self._has_legacy_null_logits


@dataclass(frozen=True, slots=True)
class _StagedProjectionSpec:
    staged_table: str
    net_source: str
    networks_col: str
    custom_rel: str | None
    required_cols_sql: str
    display_cols: tuple[str, ...]
    staged_columns: tuple[str, ...]
    geo_expr: str


def _multi_artifact_net_agg_sql(net_agg: str, layout: CompactNetworkLayout) -> str:
    """Build one deduplicated (location_key, canonical_network_ids) relation across all artifacts."""
    arms: list[str] = []
    ref_table = qualified_relation(layout.ref_map)
    for index, artifact in enumerate(layout.artifacts, 1):
        if layout.slice_contract_version == 2:
            dict_table = compact_identifier(artifact.schema_name) + ".network_office_dict"
            if layout.has_dict_network_ids:
                arms.append(
                    f"SELECT d.location_key, n.network_id FROM ONLY {dict_table} d "
                    f"CROSS JOIN LATERAL unnest(d.network_ids) AS n(network_id) WHERE ${index}::uuid IS NOT NULL"
                )
            else:
                arms.append(
                    f"SELECT d.location_key, r.network_id FROM ONLY {ref_table} r "
                    f"CROSS JOIN LATERAL unnest(r.office_ids) AS o(office_id) "
                    f"JOIN ONLY {dict_table} d ON d.office_id = o.office_id "
                    f"AND r.office_bucket = (get_byte(sha256(convert_to(d.location_key,'UTF8')),0)&63)::integer "
                    f"WHERE r.artifact_candidate_id = ${index}::uuid"
                )
        else:
            edge_table = compact_identifier(artifact.schema_name) + ".network_office_edge"
            bucket_filter = (
                ""
                if len(layout.artifacts) == 1
                else " AND r.office_bucket = (get_byte(sha256(convert_to(e.location_key,'UTF8')),0)&63)::integer"
            )
            arms.append(
                f"SELECT e.location_key, r.network_id FROM ONLY {edge_table} e "
                f"JOIN ONLY {ref_table} r ON r.slice_id = e.slice_id "
                f"AND r.artifact_candidate_id = ${index}::uuid{bucket_filter}"
            )
    union_sql = " UNION ALL ".join(arms)
    return (
        f"CREATE UNLOGGED TABLE {net_agg} WITH (autovacuum_enabled = false) AS "
        f"SELECT location_key, array_agg(DISTINCT network_id ORDER BY network_id) AS canonical_network_ids "
        f"FROM ({union_sql}) combined GROUP BY location_key"
    )


def _base_wave_shard_insert_sql(spec: _StagedProjectionSpec, resolved_base_sql: str, ctid_clause: str) -> str:
    """Render one Tid Range Scan shard inserting matched non-custom base offices into staged."""
    required_names = {"npi", "inferred_npi", "type"}
    loo_selects = ",".join(
        f"{'a.' + src_col if src_col in required_names else src_col}::{pg_type} AS {compact_identifier(carry_col)}"
        for carry_col, src_col, pg_type in _LOO_SOURCE_CASTS
    )
    custom_shadow = (
        f" AND NOT EXISTS(SELECT FROM ONLY {spec.custom_rel} custom WHERE custom.location_key = a.location_key)"
        if spec.custom_rel is not None
        else ""
    )
    has_office_carry = OFFICE_STAGED_CARRY_COLUMNS[0] in spec.staged_columns
    office_inner = (
        f",premise_key::uuid AS {compact_identifier(OFFICE_STAGED_CARRY_COLUMNS[0])}" if has_office_carry else ""
    )
    inner = (
        f"SELECT {spec.required_cols_sql},county_fips::text AS county_fips,source_count::integer AS source_count,"
        f"COALESCE(is_telehealth_only,false)::boolean AS is_telehealth_only,"
        f"{loo_selects}{office_inner},n.{spec.networks_col} AS canonical_network_ids "
        f"FROM ONLY {resolved_base_sql} a "
        f"CROSS JOIN LATERAL ("
        f"SELECT n.{spec.networks_col} FROM {spec.net_source} n WHERE n.location_key = a.location_key OFFSET 0"
        f") n "
        f"WHERE {ctid_clause} AND a.row_origin <> 'network_custom'{custom_shadow}"
    )
    arm_sql = _with_optional_score_defaults(inner, include_display_optionals=True)
    target_cols = ",".join(compact_identifier(col) for col in spec.staged_columns)
    display_select = ",".join(f"a.{compact_identifier(col)}" for col in spec.display_cols)
    carry_cols = (*LOO_CARRY_COLUMNS, *(OFFICE_STAGED_CARRY_COLUMNS if has_office_carry else ()))
    loo_carry_select = ",".join(f"a.{compact_identifier(col)}" for col in carry_cols)
    return (
        f"INSERT INTO {spec.staged_table} ({target_cols}) "
        f"SELECT {display_select},{spec.geo_expr} AS geo,a.canonical_network_ids,"
        "COALESCE(a.confidence_score,0)::smallint AS max_network_score,"
        "array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(a.canonical_network_ids)]) AS network_scores,"
        f"{loo_carry_select} "
        f"FROM ({arm_sql}) a"
    )


def _custom_pass_insert_sql(spec: _StagedProjectionSpec, custom_rel: str, resolved_base_sql: str) -> str:
    """Insert matched custom carrier rows with exact all-or-nothing base score provenance fallback."""
    custom_raw = _scoped_address_arm_sql(custom_rel, spec.required_cols_sql, "TRUE")
    base_fallback = _scoped_base_score_fallback_sql(resolved_base_sql)
    target_cols = ",".join(compact_identifier(col) for col in spec.staged_columns)
    display_select = ",".join(f"c.{compact_identifier(col)}" for col in spec.display_cols)
    loo_select = ",".join(
        f"CASE WHEN c._loo_payer_positive_logits IS NOT NULL THEN c.{compact_identifier(carry_col)} "
        f"ELSE sb.{compact_identifier(src_col)} END AS {compact_identifier(carry_col)}"
        for carry_col, src_col, _pg_type in _LOO_SOURCE_CASTS
    )
    has_office_carry = OFFICE_STAGED_CARRY_COLUMNS[0] in spec.staged_columns
    office_select = (
        f",COALESCE(c.{compact_identifier(OFFICE_STAGED_CARRY_COLUMNS[0])},sb.premise_key)::uuid "
        f"AS {compact_identifier(OFFICE_STAGED_CARRY_COLUMNS[0])}"
        if has_office_carry
        else ""
    )
    custom_geo = spec.geo_expr.replace("a.lat", "c.lat").replace("a.long", "c.long")
    return (
        f"INSERT INTO {spec.staged_table} ({target_cols}) "
        f"SELECT {display_select},{custom_geo} AS geo,n.{spec.networks_col} AS canonical_network_ids,"
        "COALESCE(c.confidence_score,0)::smallint AS max_network_score,"
        f"array_fill(COALESCE(c.confidence_score,0)::smallint,ARRAY[cardinality(n.{spec.networks_col})]) AS network_scores,"
        f"{loo_select}{office_select} "
        f"FROM ({custom_raw}) c "
        f"JOIN {spec.net_source} n ON n.location_key = c.location_key "
        f"LEFT JOIN LATERAL ({base_fallback}) sb ON true"
    )


async def _prepare_net_source(
    connection, target_schema: str, layout: CompactNetworkLayout
) -> tuple[str, str, str, bool]:
    """Return (net_source_sql, net_table_regclass, networks_col, owns_net_agg)."""
    if len(layout.artifacts) == 1 and layout.has_dict_network_ids:
        dict_table = compact_identifier(layout.artifacts[0].schema_name) + ".network_office_dict"
        return f"ONLY {dict_table}", dict_table, "network_ids", False
    net_agg = compact_identifier(target_schema) + "." + compact_identifier(NET_AGG_TABLE)
    await connection.execute(f"DROP TABLE IF EXISTS {net_agg}")
    artifact_uuids = tuple(UUID(artifact.candidate_id) for artifact in layout.artifacts)
    async with optional_build_settings_scope(
        connection,
        extra_settings=(
            ("work_mem", "512MB"),
            ("maintenance_work_mem", "1GB"),
            ("max_parallel_maintenance_workers", "4"),
        ),
    ):
        net_agg_started = time.monotonic()
        await connection.execute(_multi_artifact_net_agg_sql(net_agg, layout), *artifact_uuids)
        await connection.execute(f"ALTER TABLE {net_agg} ADD PRIMARY KEY (location_key)")
    await connection.execute(f"ANALYZE {net_agg}")
    log_substep_elapsed("geo_net_agg", time.monotonic() - net_agg_started)
    return net_agg, net_agg, "canonical_network_ids", True


async def _check_wave_prerequisites(
    connection, layout: CompactNetworkLayout
) -> tuple[CompactAddressRelation, str | None] | None:
    """Verify heap size and unique location_key indexes on base and custom relations before staging waves."""
    await disable_coordinator_timeouts(connection)
    current_base = await phase_address_heap(connection, layout.base)
    base_sql = qualified_relation(current_base)
    if await heap_page_count(connection, base_sql) < _STAGED_WAVE_CONFIG.min_pages:
        return None
    if not await has_unique_location_key_index(connection, base_sql):
        return None
    custom_rel = qualified_relation(layout.custom) if layout.custom is not None else None
    if custom_rel is not None and not await has_unique_location_key_index(connection, custom_rel):
        return None
    return current_base, custom_rel


async def _verify_staged_count_and_probes(
    connection,
    spec: _StagedProjectionSpec,
    total_inserted: int,
) -> StagedGeoSearchCount:
    """Verify total staged row count while fusing score and legacy-logit presence checks."""
    count_started = time.monotonic()
    has_probe_columns = set(LOO_CARRY_COLUMNS) <= set(spec.staged_columns) and "confidence_score" in spec.staged_columns
    has_populated_scores: bool | None = None
    has_legacy_null_logits: bool | None = None
    async with optional_build_settings_scope(connection):
        if has_probe_columns:
            probe_row = await fetch_parallel_row(
                connection,
                f"SELECT count(*)::bigint AS actual_rows,"
                " COALESCE(bool_or(_loo_global_logit IS NOT NULL AND confidence_score IS NOT NULL), false)"
                " AS has_populated_scores,"
                " COALESCE(bool_or(_loo_global_logit IS NOT NULL AND _loo_building_key IS NOT NULL"
                " AND _loo_payer_positive_logits IS NULL), false) AS has_legacy_null_logits"
                f" FROM ONLY {spec.staged_table}",
            )
            actual_rows = int(probe_row["actual_rows"] or 0) if probe_row is not None else 0
            has_populated_scores = actual_rows == 0 or bool(probe_row is not None and probe_row["has_populated_scores"])
            has_legacy_null_logits = bool(probe_row is not None and probe_row["has_legacy_null_logits"])
        else:
            actual_rows = int(
                await fetch_parallel_val(connection, f"SELECT count(*)::bigint FROM ONLY {spec.staged_table}") or 0
            )
    log_substep_elapsed("geo_staged_count", time.monotonic() - count_started, metrics={"rows": actual_rows})
    if actual_rows != total_inserted:
        raise RuntimeError(f"Parallel geo staging row count mismatch: expected {total_inserted}, found {actual_rows}")
    return StagedGeoSearchCount(
        total_inserted,
        has_populated_scores=has_populated_scores,
        has_legacy_null_logits=has_legacy_null_logits,
    )


async def _execute_staged_waves_and_custom(
    connection,
    current_base: CompactAddressRelation,
    spec: _StagedProjectionSpec,
    pool_factory,
) -> StagedGeoSearchCount | None:
    """Run synchronized base waves, optional custom pass, and verify total staged row count."""
    waves_started = time.monotonic()
    wave_outcome = await run_address_ctid_waves(
        connection,
        current_base,
        shard_sql_builder=lambda resolved_base, ctid_clause: _base_wave_shard_insert_sql(
            spec, resolved_base, ctid_clause
        ),
        pool_factory=pool_factory,
        config=_STAGED_WAVE_CONFIG,
    )
    if not wave_outcome.used_parallel:
        return None
    log_substep_elapsed(
        "geo_staged_waves",
        time.monotonic() - waves_started,
        metrics={**wave_timing_metrics(wave_outcome), "rows": wave_outcome.total_rows},
    )
    custom_inserted = 0
    if spec.custom_rel is not None:
        custom_started = time.monotonic()
        await disable_coordinator_timeouts(connection)
        custom_base = await phase_address_heap(connection, wave_outcome.final_base)
        status = await connection.execute(
            _custom_pass_insert_sql(spec, spec.custom_rel, qualified_relation(custom_base))
        )
        custom_inserted = int(status.rsplit(" ", 1)[-1])
        await commit_phase(connection)
        log_substep_elapsed("geo_staged_custom", time.monotonic() - custom_started, metrics={"rows": custom_inserted})
    return await _verify_staged_count_and_probes(connection, spec, wave_outcome.total_rows + custom_inserted)


async def populate_staged_geo_search_parallel(
    connection,
    target_schema: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    required_cols_sql: str,
    display_cols: Sequence[str],
    staged_columns: Sequence[str],
    geo_expr: str,
) -> StagedGeoSearchCount | None:
    """Populate network_geo_search_staged in cutover-safe ctid waves, or return None to fall back."""
    pool_factory = current_worker_pool_factory()
    if (
        pool_factory is None
        or not layout.artifacts
        or not can_commit_phase(connection)
        or await is_transaction_read_only(connection)
    ):
        return None
    prereq = await _check_wave_prerequisites(connection, layout)
    if prereq is None:
        return None
    current_base, custom_rel = prereq
    net_source, net_table, networks_col, owns_net_agg = await _prepare_net_source(connection, target_schema, layout)
    has_matching_index = await has_matching_location_key_btree(connection, qualified_relation(current_base), net_table)
    if not has_matching_index or not await commit_phase_delta(connection):
        if owns_net_agg:
            await connection.execute(f"DROP TABLE IF EXISTS {net_table}")
        return None

    spec = _StagedProjectionSpec(
        staged_table=staged_table,
        net_source=net_source,
        networks_col=networks_col,
        custom_rel=custom_rel,
        required_cols_sql=required_cols_sql,
        display_cols=tuple(display_cols),
        staged_columns=tuple(staged_columns),
        geo_expr=geo_expr,
    )
    try:
        total_inserted = await _execute_staged_waves_and_custom(connection, current_base, spec, pool_factory)
        if owns_net_agg:
            await connection.execute(f"DROP TABLE IF EXISTS {net_table}")
        return total_inserted
    except BaseException:
        if owns_net_agg:
            await drop_tables_via_pool(pool_factory, (net_table,))
        raise
