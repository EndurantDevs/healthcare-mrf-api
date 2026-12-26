# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build and verify precomputed network statistics inside an open candidate schema."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import io
import json
import time
from dataclasses import asdict
from uuid import UUID

from process.network_compact_layout import CompactNetworkLayout, compact_identifier, with_optional_address_county
from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer
from process.network_geo_search import TABLE as GEO_SEARCH_TABLE
from process.network_membership_copy import MembershipCopyTarget
from process.network_phase_transactions import (
    commit_phase_delta,
    disable_coordinator_timeouts,
    fetch_parallel_val,
    has_transaction_timeout_guc,
    phase_address_heap,
    phase_commit_tracker,
    register_phase_rollback_cleanup,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_TABLE
from process.network_stats_contract import (
    CONTRACT,
    DIM_TABLE,
    PRIMARY_CARE_CODES,
    ROLLUP_SPECS,
    SPECIALTY_TABLE,
    STATE_SPECIALTY_TABLE,
    STATE_TABLE,
    STATS_TABLE_ORDER,
    SUMMARY_TABLE,
    fetch_network_stats_index_records,
    require_network_stats_index_records,
    require_stats_condition,
    stats_digest,
)
from process.network_stats_sql import (
    BATCH_NETWORKS_STAGE,
    BATCH_OFFICES_STAGE,
    BATCH_STATES_STAGE,
    DISTINCT_NPI_STAGE,
    NPI_STAGE,
    OFFICE_STAGE,
    PO_NPI_STAGE,
    SPECIALTY_COLUMNS,
    STAGE_TABLES,
    STATE_COLUMNS,
    STATE_SPECIALTY_COLUMNS,
    SUMMARY_COLUMNS,
    TAX_MAP_STAGE,
    batch_specialty_inserts_sql,
    batch_state_insert_sql,
    batch_summary_insert_sql,
    create_stats_indexes_sql,
    create_stats_tables_sql,
    fallback_dim_and_map_sql,
    invariant_anti_join_sql,
    missing_fallback_taxonomy_codes_sql,
    nucc_dim_and_map_sql,
    office_stage_sql,
    office_stream_query_sql,
    stats_index_plan,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_BATCH_EDGE_BUDGET = 2_500_000
_LEGACY_NATIVE_BATCH_EDGE_BUDGET = 25_000_000
_NATIVE_BATCH_EDGE_BUDGET = 125_000_000
_SCOPE_FIELDS = ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
_OVERLAP_STATS_BUILD_SETTINGS: tuple[tuple[str, str], ...] = (
    ("work_mem", "256MB"),
    ("maintenance_work_mem", "1GB"),
    ("max_parallel_workers_per_gather", "3"),
    ("max_parallel_maintenance_workers", "2"),
)


def _qualified(schema_name: str, table_name: str) -> str:
    return compact_identifier(schema_name) + "." + compact_identifier(table_name)


def _effective_native_edge_budget(aggregator_cls) -> int:
    from process.network_stats_native import has_single_pass_native_methods

    if has_single_pass_native_methods(aggregator_cls):
        return _NATIVE_BATCH_EDGE_BUDGET
    return min(_NATIVE_BATCH_EDGE_BUDGET, _LEGACY_NATIVE_BATCH_EDGE_BUDGET)


def _network_batches(
    network_edge_pairs: list[tuple[int, int]], *, edge_budget: int = _BATCH_EDGE_BUDGET
) -> list[tuple[int, int]]:
    """Partition ordered network IDs into inclusive ranges bounded by edge_budget."""
    if not network_edge_pairs:
        return []
    ranges: list[tuple[int, int]] = []
    range_min = network_edge_pairs[0][0]
    range_max = range_min
    accumulated_edges = 0
    for network_id, edge_count in network_edge_pairs:
        if accumulated_edges > 0 and accumulated_edges + edge_count > edge_budget:
            ranges.append((range_min, range_max))
            range_min = network_id
            accumulated_edges = 0
        range_max = network_id
        accumulated_edges += edge_count
    ranges.append((range_min, range_max))
    return ranges


async def _resolve_reference_relation(connection, layout: CompactNetworkLayout, table_name: str) -> str | None:
    """Locate an optional NPPES/NUCC vocabulary table without crossing synthetic test boundaries."""
    candidate_schemas = [layout.base.schema_name]
    if layout.base.schema_name.startswith("network_composition_"):
        candidate_schemas.append("mrf")
    for schema_name in candidate_schemas:
        qualified = _qualified(schema_name, table_name)
        is_readable = await connection.fetchval(
            "SELECT to_regclass($1::text) IS NOT NULL AND has_table_privilege(current_user, to_regclass($1::text), 'SELECT')",
            qualified,
        )
        if is_readable is True:
            return qualified
    return None


async def _has_column(connection, qualified_table: str, column_name: str) -> bool:
    return bool(
        await connection.fetchval(
            """SELECT EXISTS (
                SELECT 1 FROM pg_attribute
                WHERE attrelid = to_regclass($1::text)
                  AND attnum > 0 AND NOT attisdropped AND attname = $2::text
            )""",
            qualified_table,
            column_name,
        )
    )


async def _populate_specialty_dimension(connection, schema_name: str, layout: CompactNetworkLayout) -> None:
    """Populate network_stats_specialty_dim and the unlogged taxonomy mapping stage."""
    tax_map = _qualified(schema_name, TAX_MAP_STAGE)
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {tax_map} (
            int_code integer,
            code_key text COLLATE "C" NOT NULL,
            specialty_ids integer[] NOT NULL
        )"""
    )
    await connection.copy_records_to_table(
        DIM_TABLE,
        schema_name=schema_name,
        columns=("specialty_id", "specialty_kind", "specialty_key", "display_name", "taxonomy_int_code"),
        records=[(spec_id, "rollup", spec_key, label, None) for spec_id, spec_key, label in ROLLUP_SPECS],
    )
    nucc_relation = await _resolve_reference_relation(connection, layout, "nucc_taxonomy")
    if nucc_relation is not None:
        insert_tax, insert_cls, populate_map = nucc_dim_and_map_sql(schema_name, nucc_relation)
        await connection.execute(insert_tax)
        await connection.execute(insert_cls)
        await connection.execute(populate_map, list(PRIMARY_CARE_CODES))
    _insert_fallback, insert_fallback_map = fallback_dim_and_map_sql(schema_name, geo_table)
    # Run the heavy geo_search taxonomy scan as a parallel read-only SELECT instead of top-level INSERT.
    missing_rows = await connection.fetch(missing_fallback_taxonomy_codes_sql(schema_name, geo_table))
    if missing_rows:
        dim_table = _qualified(schema_name, DIM_TABLE)
        max_tax_id = int(
            await connection.fetchval(
                f"SELECT COALESCE(max(specialty_id), 0) FROM {dim_table} WHERE specialty_kind = 'taxonomy'"
            )
            or 0
        )
        fallback_records = [
            (max_tax_id + offset, "taxonomy", str(code_int), f"Taxonomy {code_int}", code_int)
            for offset, code_int in enumerate((int(entry["code_int"]) for entry in missing_rows), 1)
        ]
        await connection.copy_records_to_table(
            DIM_TABLE,
            schema_name=schema_name,
            columns=("specialty_id", "specialty_kind", "specialty_key", "display_name", "taxonomy_int_code"),
            records=fallback_records,
        )
    await connection.execute(insert_fallback_map)
    await connection.execute(f"CREATE INDEX ON {tax_map} (int_code) WHERE int_code IS NOT NULL")
    await connection.execute(f"CREATE UNIQUE INDEX ON {tax_map} (code_key)")
    await connection.execute(f"ANALYZE {tax_map}")


async def _has_prepared_provider_only_stage(
    connection, schema_name: str, layout: CompactNetworkLayout, *, is_native_mode: bool = False
) -> bool:
    """Stage deduplicated NPI attributes and optional SQL office stage; report provider-only presence."""
    po_source = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    has_provider_only = bool(await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", po_source))
    po_stage = _qualified(schema_name, PO_NPI_STAGE)
    if has_provider_only:
        await connection.execute(
            f"""CREATE UNLOGGED TABLE {po_stage} AS
                SELECT network_id, (provider_id::bigint) AS npi
                FROM ONLY {po_source}
                WHERE provider_system = 'npi' AND provider_id ~ '^[0-9]{{1,18}}$'
                GROUP BY network_id, provider_id"""
        )
        if not is_native_mode:
            await connection.execute(f"CREATE INDEX ON {po_stage} (network_id)")
            await connection.execute(f"ANALYZE {po_stage}")
    await _build_npi_stage(
        connection,
        schema_name,
        layout,
        has_provider_only=has_provider_only,
        should_index=not is_native_mode,
    )
    if not is_native_mode:
        await _build_office_stage(connection, schema_name, layout)
    return has_provider_only


def _npi_taxonomy_join_sql(
    npi_tax_relation: str | None, distinct_npis: str, tax_map: str, *, should_index: bool
) -> str:
    """Build the optional NPI-to-specialty aggregation subquery (sorted DISTINCT in SQL mode)."""
    if npi_tax_relation is None:
        return ""
    agg_expr = "array_agg(DISTINCT s.sid ORDER BY s.sid)" if should_index else "array_agg(s.sid)"
    return (
        f"LEFT JOIN ("
        f"SELECT nt.npi, COALESCE({agg_expr}, '{{}}'::integer[]) AS npi_specialty_ids, "
        f"COALESCE({agg_expr} FILTER (WHERE upper(btrim(COALESCE(nt.healthcare_provider_primary_taxonomy_switch, ''))) = 'Y'), "
        f"'{{}}'::integer[]) AS primary_specialty_ids "
        f"FROM ONLY {npi_tax_relation} nt "
        f"JOIN {distinct_npis} d ON d.npi = nt.npi "
        f"JOIN {tax_map} tm ON tm.code_key = btrim(nt.healthcare_provider_taxonomy_code) "
        f"CROSS JOIN LATERAL unnest(tm.specialty_ids) AS s(sid) GROUP BY nt.npi"
        f") nt_specs ON nt_specs.npi = d.npi"
    )


async def _build_npi_stage(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    *,
    has_provider_only: bool,
    should_index: bool = True,
) -> None:
    """Stage entity types and primary/any specialty ID arrays per distinct NPI."""
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    distinct_npis = _qualified(schema_name, DISTINCT_NPI_STAGE)
    npi_stage = _qualified(schema_name, NPI_STAGE)
    npi_relation = await _resolve_reference_relation(connection, layout, "npi")
    npi_tax_relation = await _resolve_reference_relation(connection, layout, "npi_taxonomy")
    po_union = f"UNION SELECT npi FROM {_qualified(schema_name, PO_NPI_STAGE)}" if has_provider_only else ""
    await connection.execute(f"DROP TABLE IF EXISTS {distinct_npis}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {distinct_npis} AS "
        f"SELECT DISTINCT COALESCE(npi, inferred_npi) AS npi "
        f"FROM ONLY {geo_table} WHERE COALESCE(npi, inferred_npi) IS NOT NULL {po_union}"
    )
    await connection.execute(f"ANALYZE {distinct_npis}")
    entity_join = f"LEFT JOIN ONLY {npi_relation} nr ON nr.npi = d.npi" if npi_relation is not None else ""
    entity_expr = (
        "CASE WHEN nr.entity_type_code IN (1, 2) THEN nr.entity_type_code::smallint ELSE 0::smallint END"
        if npi_relation is not None
        else "0::smallint"
    )
    tax_join = _npi_taxonomy_join_sql(
        npi_tax_relation, distinct_npis, _qualified(schema_name, TAX_MAP_STAGE), should_index=should_index
    )
    npi_specs_expr = "COALESCE(nt_specs.npi_specialty_ids, '{}'::integer[])" if npi_tax_relation else "'{}'::integer[]"
    prim_specs_expr = (
        "COALESCE(nt_specs.primary_specialty_ids, '{}'::integer[])" if npi_tax_relation else "'{}'::integer[]"
    )
    await connection.execute(
        f"CREATE UNLOGGED TABLE {npi_stage} AS "
        f"SELECT d.npi, {entity_expr} AS entity_type, "
        f"{npi_specs_expr} AS npi_specialty_ids, {prim_specs_expr} AS primary_specialty_ids "
        f"FROM {distinct_npis} d {entity_join} {tax_join}"
    )
    await connection.execute(f"DROP TABLE IF EXISTS {distinct_npis}")
    if should_index:
        await connection.execute(f"ALTER TABLE {npi_stage} ADD PRIMARY KEY (npi)")
        await connection.execute(f"ANALYZE {npi_stage}")


def _valid_county(column):
    return f"""CASE WHEN btrim({column}) ~ '^[0-9]{{5}}$' THEN btrim({column}) COLLATE "C" END"""


async def _office_county_projection(connection, schema_name: str, layout: CompactNetworkLayout) -> tuple[str, str]:
    """Use the materialized county or look it up for a historical geo table."""
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    if await _has_column(connection, geo_table, "county_fips"):
        return _valid_county("g.county_fips"), ""
    pinned_base = await phase_address_heap(connection, layout.base)
    base = _qualified(pinned_base.schema_name, pinned_base.table_name)
    custom = _qualified(layout.custom.schema_name, layout.custom.table_name) if layout.custom is not None else None
    if await _has_column(connection, base, "county_fips"):
        base_join = f"LEFT JOIN ONLY {base} ba ON ba.location_key = g.location_key"
        if custom is None:
            return _valid_county("ba.county_fips"), base_join
        custom_rows = with_optional_address_county(f"SELECT location_key,county_fips FROM ONLY {custom}")
        join = (
            f"LEFT JOIN ({custom_rows}) cu ON cu.location_key = g.location_key {base_join} AND cu.location_key IS NULL"
        )
        return _valid_county("COALESCE(cu.county_fips,ba.county_fips)"), join
    if custom is not None and await _has_column(connection, custom, "county_fips"):
        return _valid_county("cu.county_fips"), f"LEFT JOIN ONLY {custom} cu ON cu.location_key = g.location_key"
    return 'NULL::text COLLATE "C"', ""


async def _build_office_stage(connection, schema_name: str, layout: CompactNetworkLayout) -> None:
    """Stage practice office coordinates, county FIPS and deduplicated specialty IDs."""
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    county_expr, county_join = await _office_county_projection(connection, schema_name, layout)
    await connection.execute(office_stage_sql(schema_name, geo_table, county_expr, county_join))
    office_stage = _qualified(schema_name, OFFICE_STAGE)
    await connection.execute(f"ALTER TABLE {office_stage} ADD PRIMARY KEY (location_key)")
    await connection.execute(f"ANALYZE {office_stage}")


def _native_stats_aggregator_cls():
    """Return the compiled Rust NetworkStatsAggregator class when installed, else None."""
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(native_module, "NetworkStatsAggregator", None)


def _select_native_stats_aggregator(connection):
    """Enable native binary COPY stats aggregation only when the connection supports binary COPY."""
    aggregator_cls = _native_stats_aggregator_cls()
    if aggregator_cls is not None and hasattr(connection, "copy_from_query") and hasattr(connection, "copy_to_table"):
        return aggregator_cls
    return None


async def _copy_stats_binary_table(
    connection,
    schema_name: str,
    table_name: str,
    columns: tuple[str, ...],
    blob: bytes,
    *,
    should_freeze: bool = False,
):
    """Bulk-load one PostgreSQL binary COPY buffer into its candidate statistics table."""
    import asyncpg

    copy_kwargs = (
        {"freeze": True}
        if should_freeze and isinstance(connection, asyncpg.Connection) and connection.is_in_transaction()
        else {}
    )
    with io.BytesIO(blob) as copy_stream:
        await drain_operation(
            connection.copy_to_table(
                table_name,
                schema_name=schema_name,
                columns=columns,
                source=copy_stream,
                format="binary",
                **copy_kwargs,
            ),
            preserve_cancellation=True,
        )


async def _stream_native_reference_inputs(
    connection, schema_name: str, layout: CompactNetworkLayout, aggregator
) -> None:
    """Stream shared taxonomy, NPI and office reference tables once into NetworkStatsAggregator."""
    tax_map = _qualified(schema_name, TAX_MAP_STAGE)
    npi_stage = _qualified(schema_name, NPI_STAGE)
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    county_expr, county_join = await _office_county_projection(connection, schema_name, layout)
    await copy_from_query_to_consumer(
        connection,
        f"SELECT int_code, specialty_ids FROM {tax_map} WHERE int_code IS NOT NULL",
        consume=aggregator.feed_tax_map_copy_bytes,
    )
    await copy_from_query_to_consumer(
        connection,
        f"SELECT npi, entity_type, npi_specialty_ids, primary_specialty_ids FROM {npi_stage}",
        consume=aggregator.feed_npi_copy_bytes,
    )
    await copy_from_query_to_consumer(
        connection,
        office_stream_query_sql(geo_table, county_expr, county_join),
        consume=aggregator.feed_office_copy_bytes,
    )
    if layout.slice_contract_version == 2:
        dict_table = _qualified(schema_name, "network_office_dict")
        await copy_from_query_to_consumer(
            connection,
            f"SELECT office_id, location_key FROM ONLY {dict_table}",
            consume=aggregator.feed_office_dict_copy_bytes,
        )


async def _stream_native_batch_inputs(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator,
    *,
    has_provider_only: bool,
    net_range: tuple[int, int] | None = None,
) -> None:
    """Stream slice references, provider-only NPIs and artifact edges for all or one network range."""
    ref_table = _qualified(schema_name, "network_slice_ref")
    po_stage = _qualified(schema_name, PO_NPI_STAGE)
    range_filter = "" if net_range is None else f" WHERE network_id BETWEEN {int(net_range[0])} AND {int(net_range[1])}"
    if has_provider_only:
        await copy_from_query_to_consumer(
            connection,
            f"SELECT network_id, npi FROM {po_stage}{range_filter}",
            consume=aggregator.feed_po_copy_bytes,
        )
    if layout.slice_contract_version == 2:
        await copy_from_query_to_consumer(
            connection,
            f"SELECT network_id, office_ids FROM ONLY {ref_table}{range_filter}",
            consume=aggregator.feed_slice_v2_copy_bytes,
        )
        return
    await copy_from_query_to_consumer(
        connection,
        f"SELECT network_id, artifact_candidate_id, slice_id FROM ONLY {ref_table}{range_filter}",
        consume=aggregator.feed_slice_ref_copy_bytes,
    )
    for artifact_idx, artifact in enumerate(layout.artifacts):
        artifact_edges = _qualified(artifact.schema_name, "network_office_edge")
        if net_range is None:
            edge_query = f"SELECT slice_id, location_key FROM ONLY {artifact_edges}"
        else:
            artifact_uuid = str(UUID(artifact.candidate_id))
            edge_query = (
                f"SELECT edge.slice_id, edge.location_key FROM ("
                f"SELECT DISTINCT slice_id FROM ONLY {ref_table} "
                f"WHERE artifact_candidate_id = '{artifact_uuid}'::uuid "
                f"AND network_id BETWEEN {int(net_range[0])} AND {int(net_range[1])}"
                f") batch_slices JOIN ONLY {artifact_edges} edge ON edge.slice_id = batch_slices.slice_id"
            )
        aggregator.begin_edge_artifact(artifact_idx)
        await copy_from_query_to_consumer(
            connection,
            edge_query,
            consume=aggregator.feed_edge_copy_bytes,
        )
        aggregator.finish_edge_artifact()


_EMPTY_BINARY_COPY_BLOB = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff"


async def _copy_native_stats_outputs(
    connection, schema_name: str, outputs: tuple[bytes, bytes, bytes, bytes], *, should_freeze: bool = False
) -> None:
    """Copy all non-empty encoded stats tables for one native aggregation batch."""
    summary_copy, state_copy, spec_copy, state_spec_copy = outputs
    for table_name, columns, copy_blob in (
        (SUMMARY_TABLE, SUMMARY_COLUMNS, summary_copy),
        (STATE_TABLE, STATE_COLUMNS, state_copy),
        (SPECIALTY_TABLE, SPECIALTY_COLUMNS, spec_copy),
        (STATE_SPECIALTY_TABLE, STATE_SPECIALTY_COLUMNS, state_spec_copy),
    ):
        if copy_blob == _EMPTY_BINARY_COPY_BLOB:
            continue
        await _copy_stats_binary_table(
            connection, schema_name, table_name, columns, copy_blob, should_freeze=should_freeze
        )


async def _aggregate_native_stats(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator_cls,
    *,
    has_provider_only: bool,
    check_abort=None,
) -> None:
    """Stream reference and edge tables through the Rust parallel stats aggregator in bounded batches."""
    network_edge_pairs = await _load_network_edge_counts(connection, schema_name, has_provider_only=has_provider_only)
    batches = _network_batches(network_edge_pairs, edge_budget=_effective_native_edge_budget(aggregator_cls))
    if not batches:
        return
    if check_abort is not None:
        check_abort()
    aggregator = aggregator_cls([artifact.candidate_id for artifact in layout.artifacts])
    ref_started = time.monotonic()
    await _stream_native_reference_inputs(connection, schema_name, layout, aggregator)
    log_substep_elapsed(
        "stats_ref_stream",
        time.monotonic() - ref_started,
        metrics={"batches": len(batches), "networks": len(network_edge_pairs)},
    )
    if len(batches) == 1:
        await _run_native_stats_batches(
            connection,
            schema_name,
            layout,
            aggregator,
            batches,
            has_provider_only=has_provider_only,
            single_batch=True,
            check_abort=check_abort,
        )
        return
    if has_provider_only:
        po_stage = _qualified(schema_name, PO_NPI_STAGE)
        await connection.execute(f"CREATE INDEX IF NOT EXISTS _stats_po_net_idx ON {po_stage} (network_id)")
        await connection.execute(f"ANALYZE {po_stage}")
    await _run_native_stats_batches(
        connection,
        schema_name,
        layout,
        aggregator,
        batches,
        has_provider_only=has_provider_only,
        single_batch=False,
        check_abort=check_abort,
    )


async def _run_native_stats_batches(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator,
    batches,
    *,
    has_provider_only: bool,
    single_batch: bool,
    check_abort=None,
) -> None:
    from process.network_stats_native import has_truncated_stats_tables_for_freeze

    stream_s = 0.0
    agg_s = 0.0
    copy_s = 0.0
    can_freeze = await has_truncated_stats_tables_for_freeze(connection, schema_name) if batches else False
    for net_range in batches:
        if check_abort is not None:
            check_abort()
        effective_range = None if single_batch else net_range
        step_started = time.monotonic()
        await _stream_native_batch_inputs(
            connection, schema_name, layout, aggregator, has_provider_only=has_provider_only, net_range=effective_range
        )
        stream_s += time.monotonic() - step_started
        step_started = time.monotonic()
        finalize_fn = aggregator.finish if single_batch else aggregator.finish_batch
        outputs = await drain_operation(asyncio.to_thread(finalize_fn), preserve_cancellation=True)
        agg_s += time.monotonic() - step_started
        step_started = time.monotonic()
        await _copy_native_stats_outputs(connection, schema_name, outputs, should_freeze=can_freeze)
        copy_s += time.monotonic() - step_started
    timing_by_field = {"batches": len(batches)}
    log_substep_elapsed("stats_slice_stream", stream_s, metrics=timing_by_field)
    log_substep_elapsed("stats_rust_agg", agg_s, metrics=timing_by_field)
    log_substep_elapsed("stats_output_copy", copy_s, metrics=timing_by_field)


async def _create_batch_scratch_tables(connection, schema_name: str) -> None:
    """Create reusable unlogged scratch tables truncated across network batches."""
    batch_nets = _qualified(schema_name, BATCH_NETWORKS_STAGE)
    batch_offices = _qualified(schema_name, BATCH_OFFICES_STAGE)
    batch_states = _qualified(schema_name, BATCH_STATES_STAGE)
    await connection.execute(f"CREATE UNLOGGED TABLE {batch_nets} (network_id integer PRIMARY KEY)")
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {batch_offices} (
            network_id integer NOT NULL,
            location_key text COLLATE "C" NOT NULL,
            effective_npi bigint,
            address_key uuid,
            state_code text COLLATE "C",
            zip5 text COLLATE "C",
            county_fips text COLLATE "C",
            entity_type smallint NOT NULL,
            any_specialty_ids integer[] NOT NULL,
            primary_specialty_ids integer[] NOT NULL
        )"""
    )
    await connection.execute(
        f"""CREATE UNLOGGED TABLE {batch_states} (
            network_id integer NOT NULL,
            state_code text COLLATE "C" NOT NULL,
            is_core_state boolean NOT NULL,
            office_npi_count integer NOT NULL,
            individual_npi_count integer NOT NULL,
            organization_npi_count integer NOT NULL,
            unique_address_count integer NOT NULL,
            unique_location_count integer NOT NULL,
            county_count integer NOT NULL,
            zip5_count integer NOT NULL
        )"""
    )


async def _load_network_edge_counts(connection, schema_name: str, *, has_provider_only: bool) -> list[tuple[int, int]]:
    """Count office edges per active network ID across slices and provider-only evidence."""
    ref_table = _qualified(schema_name, "network_slice_ref")
    po_stage = _qualified(schema_name, PO_NPI_STAGE)
    po_arm = (
        f"UNION ALL SELECT network_id, count(*)::bigint AS edge_rows FROM {po_stage} GROUP BY network_id"
        if has_provider_only
        else ""
    )
    entries = await connection.fetch(
        f"""SELECT network_id, sum(edge_rows)::bigint AS edge_rows
            FROM (
                SELECT network_id, sum(row_count)::bigint AS edge_rows FROM ONLY {ref_table} GROUP BY network_id
                {po_arm}
            ) net_edges
            GROUP BY network_id ORDER BY network_id"""
    )
    return [(int(entry["network_id"]), int(entry["edge_rows"])) for entry in entries]


async def _populate_network_batch(
    connection,
    schema_name: str,
    sql_by_step: dict[str, str | None],
    artifact_uuids: tuple[UUID, ...],
    min_net_id: int,
    max_net_id: int,
    *,
    has_provider_only: bool,
) -> None:
    """Populate state, summary and specialty statistics for one bounded network range."""
    batch_nets = _qualified(schema_name, BATCH_NETWORKS_STAGE)
    batch_offices = _qualified(schema_name, BATCH_OFFICES_STAGE)
    batch_states = _qualified(schema_name, BATCH_STATES_STAGE)
    await connection.execute(f"TRUNCATE {batch_nets}, {batch_offices}, {batch_states}")
    await connection.execute(sql_by_step["insert_nets"], min_net_id, max_net_id)
    insert_offices_sql = sql_by_step["insert_offices"]
    if insert_offices_sql is not None:
        await connection.execute(insert_offices_sql, min_net_id, max_net_id, *artifact_uuids)
    await connection.execute(f"ANALYZE {batch_nets}, {batch_offices}")
    await connection.execute(sql_by_step["compute_states"])
    await connection.execute(sql_by_step["flush_states"])
    await connection.execute(f"ANALYZE {batch_states}")
    if has_provider_only:
        await connection.execute(sql_by_step["summary"], min_net_id, max_net_id)
    else:
        await connection.execute(sql_by_step["summary"])
    await connection.execute(sql_by_step["state_spec"])
    if has_provider_only:
        await connection.execute(sql_by_step["net_spec"], min_net_id, max_net_id)
    else:
        await connection.execute(sql_by_step["net_spec"])


def _batch_edge_arms_sql(ref_table: str, layout: CompactNetworkLayout) -> str:
    if layout.slice_contract_version == 2:
        return " UNION ALL ".join(
            f"""SELECT r.network_id, d.location_key FROM ONLY {ref_table} r
                CROSS JOIN LATERAL unnest(r.office_ids) AS o(office_id)
                JOIN ONLY {_qualified(artifact.schema_name, "network_office_dict")} d ON d.office_id = o.office_id
                WHERE r.artifact_candidate_id = ${idx}::uuid AND r.network_id BETWEEN $1::integer AND $2::integer"""
            for idx, artifact in enumerate(layout.artifacts, 3)
        )
    return " UNION ALL ".join(
        f"""SELECT r.network_id, e.location_key FROM ONLY {ref_table} r
            JOIN ONLY {_qualified(artifact.schema_name, "network_office_edge")} e ON e.slice_id = r.slice_id
            WHERE r.artifact_candidate_id = ${idx}::uuid AND r.network_id BETWEEN $1::integer AND $2::integer"""
        for idx, artifact in enumerate(layout.artifacts, 3)
    )


async def _aggregate_all_network_batches(
    connection, schema_name: str, layout: CompactNetworkLayout, *, has_provider_only: bool, check_abort=None
) -> None:
    """Aggregate all candidate networks in bounded edge-count batches."""
    network_edge_pairs = await _load_network_edge_counts(connection, schema_name, has_provider_only=has_provider_only)
    batches = _network_batches(network_edge_pairs)
    if not batches:
        return
    if check_abort is not None:
        check_abort()
    await _create_batch_scratch_tables(connection, schema_name)
    ref_table = _qualified(schema_name, "network_slice_ref")
    po_stage = _qualified(schema_name, PO_NPI_STAGE)
    office_stage = _qualified(schema_name, OFFICE_STAGE)
    batch_nets = _qualified(schema_name, BATCH_NETWORKS_STAGE)
    batch_offices = _qualified(schema_name, BATCH_OFFICES_STAGE)
    edge_arms = _batch_edge_arms_sql(ref_table, layout)
    po_net_union = (
        f"UNION SELECT DISTINCT network_id FROM {po_stage} WHERE network_id BETWEEN $1::integer AND $2::integer"
        if has_provider_only
        else ""
    )
    compute_states_sql, flush_states_sql = batch_state_insert_sql(schema_name)
    state_spec_sql, net_spec_sql = batch_specialty_inserts_sql(schema_name, has_provider_only=has_provider_only)
    insert_offices_sql = (
        f"""INSERT INTO {batch_offices}
            SELECT edges.network_id, os.location_key, os.effective_npi, os.address_key,
                   os.state_code, os.zip5, os.county_fips, os.entity_type,
                   os.any_specialty_ids, os.primary_specialty_ids
            FROM ({edge_arms}) edges JOIN {office_stage} os ON os.location_key = edges.location_key"""
        if layout.artifacts
        else None
    )
    sql_by_step = {
        "insert_nets": f"""INSERT INTO {batch_nets} (network_id)
            SELECT DISTINCT network_id FROM ONLY {ref_table}
            WHERE network_id BETWEEN $1::integer AND $2::integer {po_net_union}""",
        "insert_offices": insert_offices_sql,
        "compute_states": compute_states_sql,
        "flush_states": flush_states_sql,
        "summary": batch_summary_insert_sql(schema_name, has_provider_only=has_provider_only),
        "state_spec": state_spec_sql,
        "net_spec": net_spec_sql,
    }
    artifact_uuids = tuple(UUID(artifact.candidate_id) for artifact in layout.artifacts)
    for min_net_id, max_net_id in batches:
        if check_abort is not None:
            check_abort()
        await _populate_network_batch(
            connection,
            schema_name,
            sql_by_step,
            artifact_uuids,
            min_net_id,
            max_net_id,
            has_provider_only=has_provider_only,
        )


async def _drop_stage_tables(connection, schema_name: str) -> None:
    relations = ", ".join(_qualified(schema_name, stage_name) for stage_name in STAGE_TABLES)
    await connection.execute(f"DROP TABLE IF EXISTS {relations}")


_STATE_SPECIALTY_INDEX_SETTINGS = (
    ("maintenance_work_mem", "4GB"),
    ("max_parallel_maintenance_workers", "4"),
)
_DEFAULT_STATS_INDEX_SETTINGS = (
    ("maintenance_work_mem", "1GB"),
    ("max_parallel_maintenance_workers", "2"),
)
_STATS_INDEX_WORKER_COUNT = 4


def stats_index_jobs(schema_name: str):
    """Return LPT-ordered GeoIndexJob entries for candidate network_stats tables."""
    from process.network_geo_search_parallel import GeoIndexJob

    index_specs, _pk_attaches = stats_index_plan(schema_name)
    state_spec_prefix = f"{STATE_SPECIALTY_TABLE}_"
    return tuple(
        GeoIndexJob(
            name=name,
            statement=statement,
            extra_settings=(
                _STATE_SPECIALTY_INDEX_SETTINGS if name.startswith(state_spec_prefix) else _DEFAULT_STATS_INDEX_SETTINGS
            ),
        )
        for name, statement in index_specs
    )


async def _index_and_verify(connection, schema_name: str, *, has_prebuilt_indexes: bool = False) -> dict[str, int]:
    """Create serving indexes in parallel when phased and verify all set-based anti-joins before sealing."""
    from process.network_geo_search_parallel import parallel_index_job_count

    _index_specs, pk_attaches = stats_index_plan(schema_name)
    jobs = stats_index_jobs(schema_name)
    idx_started = time.monotonic()
    if has_prebuilt_indexes or await parallel_index_job_count(connection, jobs, max_workers=_STATS_INDEX_WORKER_COUNT):
        for attach_sql in pk_attaches:
            await connection.execute(attach_sql)
    else:
        for index_sql in create_stats_indexes_sql(schema_name):
            await connection.execute(index_sql)
    await connection.execute(
        "ANALYZE " + ", ".join(_qualified(schema_name, table_name) for table_name in STATS_TABLE_ORDER)
    )
    log_substep_elapsed("stats_indexes", time.monotonic() - idx_started)
    verify_started = time.monotonic()
    try:
        verification_json = await fetch_parallel_val(connection, invariant_anti_join_sql(schema_name), schema_name)
        checks_by_name = json.loads(verification_json)
        boolean_flags = (
            "orphan_specialty_rows",
            "orphan_state_specialty_rows",
            "orphan_state_networks",
            "orphan_specialty_networks",
            "orphan_state_specialty_states",
            "state_count_mismatch",
            "leftover_stage_tables",
        )
        require_stats_condition(all(checks_by_name[flag] is False for flag in boolean_flags))
        counts_by_name = {
            key: int(checks_by_name[key])
            for key in (
                "specialty_dim_rows",
                "summary_rows",
                "state_rows",
                "specialty_rows",
                "state_specialty_rows",
            )
        }
    except BaseException:
        log_substep_elapsed("stats_verify", time.monotonic() - verify_started, outcome="failed")
        raise
    log_substep_elapsed("stats_verify", time.monotonic() - verify_started)
    return counts_by_name


async def _cleanup_stats_stage_tables(connection, schema_name: str) -> None:
    """Drop committed unlogged stats stage tables after an interrupted phased build."""
    if connection is None:
        return
    if hasattr(connection, "is_closed") and connection.is_closed():
        return
    if hasattr(connection, "is_in_transaction") and connection.is_in_transaction():
        return
    relations = ", ".join(_qualified(schema_name, stage_name) for stage_name in STAGE_TABLES)
    with contextlib.suppress(Exception):
        async with connection.transaction():
            await connection.execute("SET LOCAL lock_timeout = '5s'")
            await connection.execute(f"DROP TABLE IF EXISTS {relations}")


async def _populate_staged_or_sql_stats(
    connection, schema_name: str, layout: CompactNetworkLayout, native_aggregator_cls, *, check_abort=None
) -> None:
    """Populate candidate stats tables via staged native or pure SQL aggregation."""
    await _populate_specialty_dimension(connection, schema_name, layout)
    if check_abort is not None:
        check_abort()
    has_provider_only = await _has_prepared_provider_only_stage(
        connection, schema_name, layout, is_native_mode=native_aggregator_cls is not None
    )
    # Release any shared reference table locks before heavy aggregation and index builds.
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)
    if check_abort is not None:
        check_abort()
    if native_aggregator_cls is not None:
        await _aggregate_native_stats(
            connection,
            schema_name,
            layout,
            native_aggregator_cls,
            has_provider_only=has_provider_only,
            check_abort=check_abort,
        )
    else:
        await _aggregate_all_network_batches(
            connection, schema_name, layout, has_provider_only=has_provider_only, check_abort=check_abort
        )


def _overlap_stats_build_settings(connection) -> tuple[tuple[str, str], ...]:
    settings = list(_OVERLAP_STATS_BUILD_SETTINGS)
    settings.append(("idle_in_transaction_session_timeout", "0"))
    if has_transaction_timeout_guc(connection):
        settings.append(("transaction_timeout", "0"))
    return tuple(settings)


async def _record_full_build_readiness_extras(
    connection,
    layout: CompactNetworkLayout,
    readiness_extras: dict[str, object] | None,
    ref_state_before,
    npi_snapshots: list[tuple[list[bool], dict[str, object] | None]],
) -> None:
    """Record depth=0 and verified reference generation markers after a full network_stats build."""
    if readiness_extras is None or ref_state_before is None:
        return
    from process.network_stats_delta import read_stats_ref_state, record_stats_readiness_extras

    ref_state_after = await read_stats_ref_state(connection, layout, _resolve_reference_relation)
    has_consistent_presence = ref_state_after.ref_presence == ref_state_before.ref_presence
    if npi_snapshots and npi_snapshots[0][0] != ref_state_before.ref_presence[:2]:
        has_consistent_presence = False
    if not has_consistent_presence:
        readiness_extras["network_stats_delta_chain_depth"] = 0
        return
    has_consistent_nucc = ref_state_after.nucc_refs_by_importer == ref_state_before.nucc_refs_by_importer
    verified_npi: dict[str, object] | None = None
    if ref_state_before.ref_presence[0] or ref_state_before.ref_presence[1]:
        observed_npi = npi_snapshots[0][1] if npi_snapshots else ref_state_before.npi_input
        if observed_npi is not None and observed_npi == ref_state_after.npi_input:
            verified_npi = observed_npi
    has_po_table = bool(
        await connection.fetchval(
            "SELECT to_regclass($1::text) IS NOT NULL", _qualified(layout.ref_map.schema_name, PROVIDER_ONLY_TABLE)
        )
    )
    record_stats_readiness_extras(
        readiness_extras,
        chain_depth=0,
        ref_state=ref_state_before,
        verified_npi_input=verified_npi,
        has_consistent_nucc_refs=has_consistent_nucc,
        has_provider_only_table=has_po_table,
    )


async def _run_full_stats_build(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    native_aggregator_cls,
    *,
    readiness_extras: dict[str, object] | None,
    check_abort=None,
) -> None:
    """Run a full direct-native or staged/SQL network_stats build and record readiness metadata."""
    from process.network_geo_search_loo import _read_npi_generation_key
    from process.network_stats_delta import read_stats_ref_state
    from process.network_stats_native import (
        DirectStatsHooks,
        has_direct_native_methods,
        is_direct_po_within_budget,
        run_direct_native_stats,
    )

    ref_state_before = (
        await read_stats_ref_state(connection, layout, _resolve_reference_relation)
        if readiness_extras is not None
        else None
    )
    npi_snapshots: list[tuple[list[bool], dict[str, object] | None]] = []

    async def _capture_npi_snapshot(npi_rel: str | None, tax_rel: str | None) -> None:
        if ref_state_before is None:
            return
        observed_presence_flags = [npi_rel is not None, tax_rel is not None]
        observed_npi = (
            await _read_npi_generation_key(connection, ref_state_before.npi_generation_table)
            if (npi_rel is not None or tax_rel is not None)
            else None
        )
        npi_snapshots.append((observed_presence_flags, observed_npi))

    if has_direct_native_methods(native_aggregator_cls) and await is_direct_po_within_budget(connection, schema_name):
        direct_hooks = DirectStatsHooks(
            resolve_reference_relation=_resolve_reference_relation,
            has_column=_has_column,
            network_batches=_network_batches,
            copy_outputs=_copy_native_stats_outputs,
            check_abort=check_abort,
            on_npi_snapshot_check=_capture_npi_snapshot if readiness_extras is not None else None,
        )
        await run_direct_native_stats(
            connection,
            schema_name,
            layout,
            native_aggregator_cls,
            edge_budget=_effective_native_edge_budget(native_aggregator_cls),
            hooks=direct_hooks,
        )
    else:
        await _populate_staged_or_sql_stats(
            connection, schema_name, layout, native_aggregator_cls, check_abort=check_abort
        )
    await _record_full_build_readiness_extras(connection, layout, readiness_extras, ref_state_before, npi_snapshots)


async def _attempt_incremental_stats_populate(
    connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    native_aggregator_cls,
    *,
    predecessor_context,
    readiness_extras: dict[str, object] | None,
    check_abort,
) -> int | None:
    """Attempt incremental carry-forward when predecessor metadata and direct native support are present."""
    from process.network_stats_delta import StatsDeltaOptions, try_populate_incremental_network_stats
    from process.network_stats_native import DirectStatsHooks, has_direct_native_methods, is_direct_po_within_budget

    if (
        predecessor_context is None
        or not has_direct_native_methods(native_aggregator_cls)
        or not await is_direct_po_within_budget(connection, copy_target.schema_name)
    ):
        return None
    delta_hooks = DirectStatsHooks(
        resolve_reference_relation=_resolve_reference_relation,
        has_column=_has_column,
        network_batches=_network_batches,
        copy_outputs=_copy_native_stats_outputs,
        check_abort=check_abort,
    )
    return await try_populate_incremental_network_stats(
        connection,
        copy_target,
        layout,
        native_aggregator_cls,
        options=StatsDeltaOptions(
            predecessor_context=predecessor_context,
            readiness_extras=readiness_extras,
            edge_budget=_effective_native_edge_budget(native_aggregator_cls),
            hooks=delta_hooks,
        ),
    )


async def _populate_stats_tables(
    connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    native_aggregator_cls,
    *,
    is_overlapped: bool = False,
    check_abort=None,
    predecessor_context=None,
    readiness_extras: dict[str, object] | None = None,
) -> None:
    """Create and populate candidate stats tables, dropping temporary stage tables before returning."""
    from process.network_phase_transactions import build_settings_scope

    schema_name = copy_target.schema_name
    has_committed_since_start = phase_commit_tracker(connection)
    if has_committed_since_start is not None:

        async def _drop_stage_after_rollback() -> None:
            if has_committed_since_start():
                await _cleanup_stats_stage_tables(connection, schema_name)

        register_phase_rollback_cleanup(connection, _drop_stage_after_rollback)
    extra_settings = _overlap_stats_build_settings(connection) if is_overlapped else ()
    async with build_settings_scope(connection, extra_settings=extra_settings):
        # Partial stats and stage tables from an interrupted phased build are rebuilt from scratch.
        await connection.execute(
            "DROP TABLE IF EXISTS "
            + ",".join(_qualified(schema_name, name) for name in (*STATS_TABLE_ORDER, *STAGE_TABLES))
        )
        for table_sql in create_stats_tables_sql(schema_name):
            await connection.execute(table_sql)
        delta_depth = await _attempt_incremental_stats_populate(
            connection,
            copy_target,
            layout,
            native_aggregator_cls,
            predecessor_context=predecessor_context,
            readiness_extras=readiness_extras,
            check_abort=check_abort,
        )
        if delta_depth is None:
            await _run_full_stats_build(
                connection,
                schema_name,
                layout,
                native_aggregator_cls,
                readiness_extras=readiness_extras,
                check_abort=check_abort,
            )
        await _drop_stage_tables(connection, schema_name)


def _selected_native_aggregator_cls(connection, layout: CompactNetworkLayout):
    native_aggregator_cls = _select_native_stats_aggregator(connection)
    if (
        native_aggregator_cls is not None
        and layout.slice_contract_version == 2
        and not hasattr(native_aggregator_cls, "feed_office_dict_copy_bytes")
    ):
        return None
    return native_aggregator_cls


async def populate_network_stats_tables(
    connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    *,
    is_overlapped: bool = False,
    check_abort=None,
    predecessor_context=None,
    readiness_extras: dict[str, object] | None = None,
) -> None:
    """Populate candidate network statistics tables without building serving indexes yet."""
    from process.registry_network_import_progress import network_publication_step

    require_stats_condition(
        type(copy_target) is MembershipCopyTarget
        and type(layout) is CompactNetworkLayout
        and connection.is_in_transaction()
        and layout.ref_map.schema_name == copy_target.schema_name
    )
    schema_name = copy_target.schema_name
    has_geo = bool(
        await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", _qualified(schema_name, GEO_SEARCH_TABLE))
    )
    require_stats_condition(has_geo, "network_geo_search is required before preparing network_stats")
    if not is_overlapped:
        await network_publication_step("Building network statistics")
    started = time.monotonic()
    native_aggregator_cls = _selected_native_aggregator_cls(connection, layout)
    await _populate_stats_tables(
        connection,
        copy_target,
        layout,
        native_aggregator_cls,
        is_overlapped=is_overlapped,
        check_abort=check_abort,
        predecessor_context=predecessor_context,
        readiness_extras=readiness_extras,
    )
    if is_overlapped:
        log_substep_elapsed("network_stats_populate_overlapped", time.monotonic() - started)


async def finalize_network_stats(
    connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    *,
    is_overlapped: bool = False,
    has_prebuilt_indexes: bool = False,
) -> dict:
    """Build serving indexes, verify invariants, and seal the candidate network_stats receipt."""
    from process.network_geo_search_parallel import current_index_job_submitter
    from process.network_phase_transactions import build_settings_scope, phase_savepoint
    from process.registry_network_import_progress import network_publication_step

    require_stats_condition(
        type(copy_target) is MembershipCopyTarget
        and type(layout) is CompactNetworkLayout
        and connection.is_in_transaction()
        and layout.ref_map.schema_name == copy_target.schema_name
    )
    is_inside_geo_overlap = is_overlapped and current_index_job_submitter() is not None
    if is_overlapped and not is_inside_geo_overlap:
        await network_publication_step("Building network statistics")
    schema_name = copy_target.schema_name
    extra_settings = _overlap_stats_build_settings(connection) if is_inside_geo_overlap else ()
    async with phase_savepoint(connection):
        async with build_settings_scope(connection, extra_settings=extra_settings):
            counts_by_name = await (
                _index_and_verify(connection, schema_name, has_prebuilt_indexes=True)
                if has_prebuilt_indexes
                else _index_and_verify(connection, schema_name)
            )
        index_entries = await fetch_network_stats_index_records(connection, schema_name)
        descriptor_by_field = {
            "contract": CONTRACT,
            "scope": {field: getattr(copy_target, field) for field in _SCOPE_FIELDS},
            "tables": list(STATS_TABLE_ORDER),
            "counts": counts_by_name,
            "input_layout": json.loads(json.dumps(asdict(layout))),
            "indexes": [
                {field: entry[field] for field in ("table_name", "name", "definition")} for entry in index_entries
            ],
        }
        descriptor_by_field["sha256"] = stats_digest(descriptor_by_field)
        require_network_stats_index_records(index_entries, descriptor_by_field, require_state_gin=True)
        return descriptor_by_field


async def prepare_network_stats(
    connection,
    copy_target: MembershipCopyTarget,
    layout: CompactNetworkLayout,
    *,
    predecessor_context=None,
    readiness_extras: dict[str, object] | None = None,
) -> dict:
    """Build precomputed per-network statistics inside the caller's open candidate transaction."""
    from process.network_phase_transactions import phase_savepoint

    require_stats_condition(
        type(copy_target) is MembershipCopyTarget
        and type(layout) is CompactNetworkLayout
        and connection.is_in_transaction()
        and layout.ref_map.schema_name == copy_target.schema_name
    )
    async with phase_savepoint(connection):
        await populate_network_stats_tables(
            connection,
            copy_target,
            layout,
            predecessor_context=predecessor_context,
            readiness_extras=readiness_extras,
        )
        return await finalize_network_stats(connection, copy_target, layout)
