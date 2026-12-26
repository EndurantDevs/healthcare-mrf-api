# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct zero-staging binary COPY orchestration for native Rust network statistics."""

from __future__ import annotations

import asyncio
import contextlib
import time
from dataclasses import dataclass
from typing import Any
from uuid import UUID

import asyncpg

from process.network_compact_layout import CompactNetworkLayout, compact_identifier, with_optional_address_county
from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer
from process.network_geo_search import TABLE as GEO_SEARCH_TABLE
from process.network_phase_transactions import (
    commit_phase_delta,
    disable_coordinator_timeouts,
    optional_build_settings_scope,
    phase_address_heap,
)
from process.network_provider_only_projection import TABLE_NAME as PROVIDER_ONLY_TABLE
from process.network_stats_contract import DIM_TABLE, PRIMARY_CARE_CODES, ROLLUP_SPECS, require_stats_condition
from process.network_stats_sql import (
    TAX_MAP_STAGE,
    canonical_us_state_code_sql,
    fallback_dim_and_map_sql,
    nucc_dim_and_map_sql,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.uhc_flex_practitioner_async_safety import drain_operation

_DIRECT_NATIVE_METHODS = (
    "feed_tax_full_bytes",
    "feed_office_raw_bytes",
    "feed_po_text_bytes",
    "finalize_po_inputs",
    "distinct_npi_count",
    "feed_npi_entity_bytes",
    "feed_npi_tax_bytes",
    "finalize_npi_refs",
    "load_po_batch",
    "remaining_po_entries",
)
_SINGLE_PASS_NATIVE_METHODS = (
    *_DIRECT_NATIVE_METHODS,
    "feed_office_raw_v2_bytes",
    "missing_geo_tax_codes",
    "apply_fallback_tax_specs",
    "feed_npi_tax_raw_bytes",
)
_INDEXED_V2_NATIVE_METHODS = (
    *_SINGLE_PASS_NATIVE_METHODS,
    "feed_office_indexed_v2_bytes",
    "distinct_npis_sorted",
    "distinct_po_npis_sorted",
    "feed_npi_tax_primary_bytes",
    "feed_npi_tax_nonprimary_po_bytes",
    "reserve_capacities",
    "reserve_network_edges",
)
_OFFICE_TYPE_PREDICATE = "g.type IN ('primary', 'secondary', 'practice', 'site')"
_DIRECT_PO_MAX_BYTES = 24 * 1024 * 1024 * 1024
_SINGLE_BATCH_MAX_NET_ID = 2_147_483_647
_STATS_COPY_BUFFER_BYTES = 4 * 1024 * 1024
_NPI_PK_PROBE_MAX_NPIS = 300_000
_NPI_PROBE_TEMP_TABLE = "pg_temp._stats_npi_probe"
_NPI_PROBE_SETTINGS: tuple[tuple[str, str], ...] = (
    ("enable_seqscan", "off"),
    ("enable_hashjoin", "off"),
    ("enable_mergejoin", "off"),
)


@dataclass(frozen=True, slots=True)
class DirectStatsHooks:
    """Callback bundle connecting direct native orchestration to shared network_stats helpers."""

    resolve_reference_relation: Any
    has_column: Any
    network_batches: Any
    copy_outputs: Any
    check_abort: Any = None
    on_npi_snapshot_check: Any = None


@dataclass(frozen=True, slots=True)
class DirectBatchOptions:
    """Optional batch controls for direct full or dirty-network native stats aggregation."""

    has_provider_only: bool
    slice_counts_by_net: dict[int, int] | None = None
    dirty_networks_table: str | None = None


def _check_abort(hooks: DirectStatsHooks) -> None:
    if hooks.check_abort is not None:
        hooks.check_abort()


def _qualified(schema_name: str, table_name: str) -> str:
    return compact_identifier(schema_name) + "." + compact_identifier(table_name)


async def copy_stats_stream(connection, query: str, *, consume) -> None:
    """Stream one binary COPY stats query off the event loop using a 4 MiB batch buffer."""
    await copy_from_query_to_consumer(connection, query, consume=consume, buffer_bytes=_STATS_COPY_BUFFER_BYTES)


def has_direct_native_methods(aggregator_cls) -> bool:
    """Return True when the installed Rust NetworkStatsAggregator exposes direct streaming methods."""
    return aggregator_cls is not None and all(hasattr(aggregator_cls, name) for name in _DIRECT_NATIVE_METHODS)


def has_single_pass_native_methods(aggregator_cls) -> bool:
    """Return True when NetworkStatsAggregator supports single-pass geo streaming and raw switch parsing."""
    return has_direct_native_methods(aggregator_cls) and all(
        hasattr(aggregator_cls, name) for name in _SINGLE_PASS_NATIVE_METHODS
    )


def has_indexed_v2_native_methods(aggregator_cls) -> bool:
    """Return True when NetworkStatsAggregator supports indexed office v2 and split NPI taxonomy streams."""
    return has_single_pass_native_methods(aggregator_cls) and all(
        hasattr(aggregator_cls, name) for name in _INDEXED_V2_NATIVE_METHODS
    )


async def is_direct_po_within_budget(connection, schema_name: str) -> bool:
    """Guard against unbounded in-memory PO storage on extreme future provider-only heaps."""
    po_source = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    size_bytes = await connection.fetchval("SELECT pg_relation_size(to_regclass($1::text))", po_source)
    return size_bytes is None or int(size_bytes) <= _DIRECT_PO_MAX_BYTES


def geo_distinct_taxonomy_codes_sql(geo_table: str) -> str:
    """Read-only parallel SELECT collecting all nonzero integer taxonomy codes in geo_table."""
    return f"""SELECT DISTINCT code_int
        FROM ONLY {geo_table} g
        CROSS JOIN LATERAL unnest(g.taxonomy_array) AS u(code_int)
        WHERE g.taxonomy_array IS NOT NULL
          AND cardinality(g.taxonomy_array) > 0
          AND code_int IS NOT NULL
          AND code_int <> 0
        ORDER BY code_int"""


def office_raw_stream_query_sql(geo_table: str, county_expr: str, county_join: str) -> str:
    """SQL streaming raw office postal/county columns for regex-free Rust validation."""
    return f"""SELECT
            g.location_key COLLATE "C" AS location_key,
            COALESCE(g.npi, g.inferred_npi) AS effective_npi,
            g.address_key,
            {canonical_us_state_code_sql("g.state_name")} AS state_code,
            g.zip5::text AS zip5_raw,
            g.postal_code::text AS postal_raw,
            {county_expr} AS county_raw,
            g.taxonomy_array
        FROM ONLY {geo_table} g
        {county_join}
        WHERE g.type IN ('primary', 'secondary', 'practice', 'site')"""


def office_raw_v2_stream_sql(geo_table: str, county_expr: str, county_join: str) -> str:
    """Single-pass SQL streaming practice offices and non-office taxonomy arrays for Rust parsing."""
    return f"""SELECT
            COALESCE({_OFFICE_TYPE_PREDICATE}, false) AS is_office_type,
            g.location_key COLLATE "C" AS location_key,
            COALESCE(g.npi, g.inferred_npi) AS effective_npi,
            g.address_key,
            g.state_name::text AS state_raw,
            g.zip5::text AS zip5_raw,
            g.postal_code::text AS postal_raw,
            {county_expr} AS county_raw,
            g.taxonomy_array
        FROM ONLY {geo_table} g
        {county_join}
        WHERE {_OFFICE_TYPE_PREDICATE}
           OR (g.taxonomy_array IS NOT NULL AND cardinality(g.taxonomy_array) > 0)"""


def office_indexed_v2_stream_sql(
    geo_table: str,
    county_expr: str,
    county_join: str,
    *,
    dirty_offices_table: str,
) -> str:
    """Single-pass SQL projecting v2 office_id directly for a bounded dirty-office table."""
    return f"""SELECT
            COALESCE({_OFFICE_TYPE_PREDICATE}, false) AS is_office_type,
            o.office_id::integer AS office_id,
            COALESCE(g.npi, g.inferred_npi) AS effective_npi,
            g.address_key,
            g.state_name::text AS state_raw,
            g.zip5::text AS zip5_raw,
            g.postal_code::text AS postal_raw,
            {county_expr} AS county_raw,
            g.taxonomy_array
        FROM ONLY {dirty_offices_table} o
        JOIN ONLY {geo_table} g ON g.location_key = o.location_key
        {county_join}
        WHERE {_OFFICE_TYPE_PREDICATE}
           OR (g.taxonomy_array IS NOT NULL AND cardinality(g.taxonomy_array) > 0)"""


def npi_entity_stream_sql(npi_relation: str) -> str:
    """SQL streaming valid NPPES entity types for lookup-only candidate NPI enrichment."""
    return (
        f"SELECT npi::bigint, entity_type_code::smallint "
        f"FROM ONLY {npi_relation} "
        f"WHERE npi IS NOT NULL AND entity_type_code IN (1, 2)"
    )


def npi_entity_probe_stream_sql(probe_table: str, npi_relation: str) -> str:
    """SQL probing NPPES entity types via a sorted temp NPI table."""
    return (
        f"SELECT nr.npi::bigint, nr.entity_type_code::smallint "
        f"FROM {probe_table} p "
        f"JOIN ONLY {npi_relation} nr ON nr.npi = p.npi "
        f"WHERE nr.entity_type_code IN (1, 2)"
    )


def npi_tax_stream_sql(npi_tax_relation: str) -> str:
    """SQL streaming NPPES taxonomy rows for lookup-only candidate NPI enrichment."""
    return (
        f"SELECT npi::bigint, healthcare_provider_taxonomy_code::text, "
        f"(upper(btrim(COALESCE(healthcare_provider_primary_taxonomy_switch, ''))) = 'Y') "
        f"FROM ONLY {npi_tax_relation} "
        f"WHERE npi IS NOT NULL AND healthcare_provider_taxonomy_code IS NOT NULL"
    )


def npi_tax_raw_stream_sql(npi_tax_relation: str) -> str:
    """SQL streaming raw NPPES taxonomy switch text for zero-SQL-expression Rust parsing."""
    return (
        f"SELECT npi::bigint, healthcare_provider_taxonomy_code::text, "
        f"healthcare_provider_primary_taxonomy_switch::text "
        f"FROM ONLY {npi_tax_relation} "
        f"WHERE npi IS NOT NULL AND healthcare_provider_taxonomy_code IS NOT NULL"
    )


def npi_tax_raw_probe_stream_sql(probe_table: str, npi_tax_relation: str) -> str:
    """SQL probing raw NPPES taxonomy rows via a sorted temp NPI table."""
    return (
        f"SELECT nt.npi::bigint, nt.healthcare_provider_taxonomy_code::text, "
        f"nt.healthcare_provider_primary_taxonomy_switch::text "
        f"FROM {probe_table} p "
        f"JOIN ONLY {npi_tax_relation} nt ON nt.npi = p.npi "
        f"WHERE nt.healthcare_provider_taxonomy_code IS NOT NULL"
    )


def npi_tax_primary_stream_sql(npi_tax_relation: str) -> str:
    """SQL streaming only primary ('Y'/'y') NPPES taxonomy rows for large candidate NPI sets."""
    return (
        f"SELECT npi::bigint, healthcare_provider_taxonomy_code::text "
        f"FROM ONLY {npi_tax_relation} "
        f"WHERE npi IS NOT NULL "
        f"AND healthcare_provider_taxonomy_code IS NOT NULL "
        f"AND pg_catalog.btrim(healthcare_provider_primary_taxonomy_switch, ' ') IN ('Y', 'y')"
    )


def npi_tax_po_probe_sql(probe_table: str, npi_tax_relation: str) -> str:
    """SQL probing non-primary NPPES taxonomy rows strictly for provider-only NPIs."""
    return (
        f"SELECT nt.npi::bigint, nt.healthcare_provider_taxonomy_code::text "
        f"FROM {probe_table} p "
        f"JOIN ONLY {npi_tax_relation} nt ON nt.npi = p.npi "
        f"WHERE nt.healthcare_provider_taxonomy_code IS NOT NULL "
        f"AND COALESCE(pg_catalog.btrim(nt.healthcare_provider_primary_taxonomy_switch, ' '), '') NOT IN ('Y', 'y')"
    )


async def has_leading_npi_btree_index(connection, qualified_table: str) -> bool:
    """Return True when qualified_table has a valid plain B-tree index leading on bigint (npi)."""
    return bool(
        await connection.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_index i
                  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
                  JOIN pg_catalog.pg_am am ON am.oid = ic.relam
                  JOIN pg_catalog.pg_attribute a
                    ON a.attrelid = i.indrelid
                   AND a.attnum = (i.indkey::smallint[])[0]
                 WHERE i.indrelid = to_regclass($1::text)
                   AND i.indisvalid
                   AND i.indisready
                   AND i.indislive
                   AND i.indpred IS NULL
                   AND am.amname = 'btree'
                   AND a.attname = 'npi'
                   AND a.atttypid = 'bigint'::regtype
                   AND NOT a.attisdropped
            )
            """,
            qualified_table,
        )
    )


async def _populate_npi_probe_table(connection, sorted_npis: list[int]) -> str:
    """Load sorted distinct NPIs into a transaction-scoped temp table for monotonic index probes."""
    await connection.execute(f"DROP TABLE IF EXISTS {_NPI_PROBE_TEMP_TABLE}")
    commit_clause = (
        " ON COMMIT DROP" if hasattr(connection, "is_in_transaction") and connection.is_in_transaction() else ""
    )
    await connection.execute(f"CREATE TEMP TABLE {_NPI_PROBE_TEMP_TABLE} (npi bigint NOT NULL){commit_clause}")
    await connection.execute(
        f"INSERT INTO {_NPI_PROBE_TEMP_TABLE} (npi) SELECT u.npi FROM unnest($1::bigint[]) AS u(npi)",
        sorted_npis,
    )
    await connection.execute(f"ANALYZE {_NPI_PROBE_TEMP_TABLE}")
    return _NPI_PROBE_TEMP_TABLE


async def _drop_npi_probe_table(connection, probe_table: str | None, *, has_failed: bool) -> None:
    """Drop the temporary NPI probe table without masking an active SQL or cancellation error."""
    if probe_table is None:
        return
    if hasattr(connection, "is_closed") and connection.is_closed():
        return
    if has_failed:
        with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {probe_table}"), preserve_cancellation=True)
        return
    await drain_operation(connection.execute(f"DROP TABLE IF EXISTS {probe_table}"), preserve_cancellation=True)


async def insert_missing_fallback_dim(connection, schema_name: str, geo_tax_codes: list[int]) -> list[tuple[int, int]]:
    """Insert fallback taxonomy dimension rows for geo integer codes absent from NUCC."""
    if not geo_tax_codes:
        return []
    dim_table = _qualified(schema_name, DIM_TABLE)
    known_entries = await connection.fetch(
        f"SELECT taxonomy_int_code, specialty_id FROM {dim_table} "
        f"WHERE specialty_kind = 'taxonomy' AND taxonomy_int_code IS NOT NULL"
    )
    known_by_code = {int(entry["taxonomy_int_code"]): int(entry["specialty_id"]) for entry in known_entries}
    missing_codes = [code_int for code_int in geo_tax_codes if code_int not in known_by_code]
    if missing_codes:
        max_tax_id = int(
            await connection.fetchval(
                f"SELECT COALESCE(max(specialty_id), 0) FROM {dim_table} WHERE specialty_kind = 'taxonomy'"
            )
            or 0
        )
        fallback_entries = [
            (max_tax_id + offset, "taxonomy", str(code_int), f"Taxonomy {code_int}", code_int)
            for offset, code_int in enumerate(missing_codes, 1)
        ]
        await connection.copy_records_to_table(
            DIM_TABLE,
            schema_name=schema_name,
            columns=("specialty_id", "specialty_kind", "specialty_key", "display_name", "taxonomy_int_code"),
            records=fallback_entries,
        )
        for spec_id, _kind, _key, _label, code_int in fallback_entries:
            known_by_code[code_int] = spec_id
    return [(code_int, known_by_code[code_int]) for code_int in geo_tax_codes]


async def _commit_stats_phase(connection) -> None:
    """Commit the active phase and re-disable transaction timeouts when a restart occurred."""
    if await commit_phase_delta(connection):
        await disable_coordinator_timeouts(connection)


async def populate_specialty_dim_nucc_only(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    resolve_reference_relation,
) -> str | None:
    """Populate NUCC/rollup specialty dimension rows and tax_map stage, returning resolved nucc relation."""
    tax_map = _qualified(schema_name, TAX_MAP_STAGE)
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
    nucc_relation = await resolve_reference_relation(connection, layout, "nucc_taxonomy")
    if nucc_relation is not None:
        insert_tax, insert_cls, populate_map = nucc_dim_and_map_sql(schema_name, nucc_relation)
        await connection.execute(insert_tax)
        await connection.execute(insert_cls)
        await connection.execute(populate_map, list(PRIMARY_CARE_CODES))
    return nucc_relation


async def _populate_specialty_dim_direct(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    resolve_reference_relation,
    *,
    defer_geo_fallbacks: bool = False,
) -> None:
    """Populate NUCC dimension rows and release the NUCC lock before scanning large candidate tables."""
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    geo_tax_codes: list[int] = []
    if not defer_geo_fallbacks:
        geo_code_entries = await connection.fetch(geo_distinct_taxonomy_codes_sql(geo_table))
        geo_tax_codes = [int(entry["code_int"]) for entry in geo_code_entries]
    await populate_specialty_dim_nucc_only(connection, schema_name, layout, resolve_reference_relation)
    if not defer_geo_fallbacks:
        await insert_missing_fallback_dim(connection, schema_name, geo_tax_codes)
        _insert_fallback, insert_fallback_map = fallback_dim_and_map_sql(schema_name, geo_table)
        await connection.execute(insert_fallback_map)
    await _commit_stats_phase(connection)


async def _has_any_network_inputs(connection, schema_name: str, *, has_provider_only: bool) -> bool:
    """Return False immediately on empty candidates without scanning candidate or NPPES tables."""
    ref_table = _qualified(schema_name, "network_slice_ref")
    if await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM ONLY {ref_table})"):
        return True
    if not has_provider_only:
        return False
    po_source = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    return bool(
        await connection.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM ONLY {po_source} WHERE provider_system = 'npi' AND provider_id IS NOT NULL)"
        )
    )


async def _raw_county_projection(
    connection, schema_name: str, layout: CompactNetworkLayout, has_column
) -> tuple[str, str, bool]:
    """Return raw county_fips SQL, optional historical join, and whether base heap was repinned."""
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    if await has_column(connection, geo_table, "county_fips"):
        return "g.county_fips::text", "", False
    pinned_base = await phase_address_heap(connection, layout.base)
    base = _qualified(pinned_base.schema_name, pinned_base.table_name)
    custom = _qualified(layout.custom.schema_name, layout.custom.table_name) if layout.custom is not None else None
    if await has_column(connection, base, "county_fips"):
        base_join = f"LEFT JOIN ONLY {base} ba ON ba.location_key = g.location_key"
        if custom is None:
            return "ba.county_fips::text", base_join, True
        custom_rows = with_optional_address_county(f"SELECT location_key,county_fips FROM ONLY {custom}")
        join = (
            f"LEFT JOIN ({custom_rows}) cu ON cu.location_key = g.location_key {base_join} AND cu.location_key IS NULL"
        )
        return "COALESCE(cu.county_fips,ba.county_fips)::text", join, True
    if custom is not None and await has_column(connection, custom, "county_fips"):
        return "cu.county_fips::text", f"LEFT JOIN ONLY {custom} cu ON cu.location_key = g.location_key", True
    return "NULL::text", "", True


async def _estimate_relation_tuples(connection, qualified_table: str) -> int:
    """Read catalog reltuples estimate (zero scan) to pre-size Rust dictionaries."""
    raw = await connection.fetchval(
        "SELECT GREATEST(COALESCE(reltuples, 0), 0)::bigint FROM pg_catalog.pg_class WHERE oid = to_regclass($1::text)",
        qualified_table,
    )
    return int(raw or 0)


async def _apply_missing_geo_fallbacks(connection, schema_name: str, aggregator) -> None:
    missing_codes = aggregator.missing_geo_tax_codes()
    if missing_codes:
        fallback_pairs = await insert_missing_fallback_dim(connection, schema_name, missing_codes)
        await drain_operation(
            asyncio.to_thread(aggregator.apply_fallback_tax_specs, fallback_pairs),
            preserve_cancellation=True,
        )


async def _stream_offices_and_dict(
    connection, schema_name: str, layout: CompactNetworkLayout, aggregator, has_column
) -> None:
    """Stream tax_map, candidate offices, and optional v2 dictionary into NetworkStatsAggregator."""
    office_started = time.monotonic()
    tax_map = _qualified(schema_name, TAX_MAP_STAGE)
    await copy_stats_stream(
        connection, f"SELECT int_code, code_key, specialty_ids FROM {tax_map}", consume=aggregator.feed_tax_full_bytes
    )
    geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
    dict_table = _qualified(schema_name, "network_office_dict")
    county_expr, county_join, did_pin_base = await _raw_county_projection(connection, schema_name, layout, has_column)
    if has_indexed_v2_native_methods(type(aggregator)):
        est_offices = await _estimate_relation_tuples(
            connection, dict_table if layout.slice_contract_version == 2 else geo_table
        )
        if est_offices > 0:
            aggregator.reserve_capacities(est_offices, max(1, est_offices // 3), keyed=True)
    if has_single_pass_native_methods(type(aggregator)):
        await copy_stats_stream(
            connection,
            office_raw_v2_stream_sql(geo_table, county_expr, county_join),
            consume=aggregator.feed_office_raw_v2_bytes,
        )
        await _apply_missing_geo_fallbacks(connection, schema_name, aggregator)
    else:
        await copy_stats_stream(
            connection,
            office_raw_stream_query_sql(geo_table, county_expr, county_join),
            consume=aggregator.feed_office_raw_bytes,
        )
    if county_join or did_pin_base:
        await _commit_stats_phase(connection)
    if layout.slice_contract_version == 2:
        await copy_stats_stream(
            connection,
            f"SELECT office_id, location_key FROM ONLY {dict_table}",
            consume=aggregator.feed_office_dict_copy_bytes,
        )
    log_substep_elapsed("stats_office_stream", time.monotonic() - office_started)


async def _stream_po_and_compute_batches(
    connection,
    schema_name: str,
    aggregator,
    *,
    has_provider_only: bool,
    edge_budget: int,
    network_batches_fn,
) -> tuple[list[tuple[int, int]], dict[int, int]]:
    """Stream provider-only evidence once into Rust and compute disjoint network ID batches."""
    po_started = time.monotonic()
    po_pairs: list[tuple[int, int]] = []
    if has_provider_only:
        po_source = _qualified(schema_name, PROVIDER_ONLY_TABLE)
        await copy_stats_stream(
            connection,
            f"SELECT network_id, provider_id FROM ONLY {po_source} WHERE provider_system = 'npi' AND provider_id IS NOT NULL",
            consume=aggregator.feed_po_text_bytes,
        )
        po_pairs = await drain_operation(asyncio.to_thread(aggregator.finalize_po_inputs), preserve_cancellation=True)
    log_substep_elapsed("stats_po_stream", time.monotonic() - po_started, metrics={"po_networks": len(po_pairs)})
    ref_table = _qualified(schema_name, "network_slice_ref")
    slice_entries = await connection.fetch(
        f"SELECT network_id, sum(row_count)::bigint AS edge_rows FROM ONLY {ref_table} GROUP BY network_id"
    )
    slice_counts_by_net: dict[int, int] = {int(entry["network_id"]): int(entry["edge_rows"]) for entry in slice_entries}
    total_counts_by_net = dict(slice_counts_by_net)
    for net_id, po_count in po_pairs:
        total_counts_by_net[int(net_id)] = total_counts_by_net.get(int(net_id), 0) + int(po_count)
    return network_batches_fn(sorted(total_counts_by_net.items()), edge_budget=edge_budget), slice_counts_by_net


async def _stream_npi_tier1_probed(
    connection, aggregator, npi_relation: str | None, npi_tax_relation: str | None
) -> str:
    """Enrich small/medium candidate NPI sets via monotonic sorted temp-table PK probes."""
    npi_has_idx = npi_relation is not None and await has_leading_npi_btree_index(connection, npi_relation)
    tax_has_idx = npi_tax_relation is not None and await has_leading_npi_btree_index(connection, npi_tax_relation)
    probe_table: str | None = None
    if npi_has_idx or tax_has_idx:
        sorted_npis = await drain_operation(
            asyncio.to_thread(aggregator.distinct_npis_sorted), preserve_cancellation=True
        )
        probe_table = await _populate_npi_probe_table(connection, sorted_npis)
    has_failed = False
    try:
        if npi_relation is not None:
            if probe_table is not None and npi_has_idx:
                async with optional_build_settings_scope(connection, extra_settings=_NPI_PROBE_SETTINGS):
                    await copy_stats_stream(
                        connection,
                        npi_entity_probe_stream_sql(probe_table, npi_relation),
                        consume=aggregator.feed_npi_entity_bytes,
                    )
            else:
                await copy_stats_stream(
                    connection, npi_entity_stream_sql(npi_relation), consume=aggregator.feed_npi_entity_bytes
                )
        if npi_tax_relation is not None:
            if probe_table is not None and tax_has_idx:
                async with optional_build_settings_scope(connection, extra_settings=_NPI_PROBE_SETTINGS):
                    await copy_stats_stream(
                        connection,
                        npi_tax_raw_probe_stream_sql(probe_table, npi_tax_relation),
                        consume=aggregator.feed_npi_tax_raw_bytes,
                    )
            else:
                await copy_stats_stream(
                    connection, npi_tax_raw_stream_sql(npi_tax_relation), consume=aggregator.feed_npi_tax_raw_bytes
                )
    except BaseException:
        has_failed = True
        raise
    finally:
        await _drop_npi_probe_table(connection, probe_table, has_failed=has_failed)
    if (npi_relation is None or npi_has_idx) and (npi_tax_relation is None or tax_has_idx):
        return "pk_probe"
    return "mixed_probe"


async def _stream_npi_tax_primary_and_po(connection, aggregator, npi_tax_relation: str, po_npis: list[int]) -> None:
    """Stream primary NPPES taxonomy rows plus PO-scoped non-primary taxonomy rows."""
    await copy_stats_stream(
        connection, npi_tax_primary_stream_sql(npi_tax_relation), consume=aggregator.feed_npi_tax_primary_bytes
    )
    if not po_npis:
        return
    probe_table = await _populate_npi_probe_table(connection, po_npis)
    has_failed = False
    try:
        async with optional_build_settings_scope(connection, extra_settings=_NPI_PROBE_SETTINGS):
            await copy_stats_stream(
                connection,
                npi_tax_po_probe_sql(probe_table, npi_tax_relation),
                consume=aggregator.feed_npi_tax_nonprimary_po_bytes,
            )
    except BaseException:
        has_failed = True
        raise
    finally:
        await _drop_npi_probe_table(connection, probe_table, has_failed=has_failed)


async def _stream_npi_tier2_split(
    connection, aggregator, npi_relation: str | None, npi_tax_relation: str | None
) -> str:
    """Enrich large candidate NPI sets via primary-only taxonomy scan plus PO-scoped non-primary probe."""
    if npi_relation is not None:
        await copy_stats_stream(
            connection, npi_entity_stream_sql(npi_relation), consume=aggregator.feed_npi_entity_bytes
        )
    if npi_tax_relation is None:
        return "entity_only"
    if has_indexed_v2_native_methods(type(aggregator)):
        po_npis = await drain_operation(
            asyncio.to_thread(aggregator.distinct_po_npis_sorted), preserve_cancellation=True
        )
        can_probe_po = not po_npis or (
            len(po_npis) <= _NPI_PK_PROBE_MAX_NPIS and await has_leading_npi_btree_index(connection, npi_tax_relation)
        )
        if can_probe_po:
            await _stream_npi_tax_primary_and_po(connection, aggregator, npi_tax_relation, po_npis)
            return "primary_split"
    if has_single_pass_native_methods(type(aggregator)):
        await copy_stats_stream(
            connection, npi_tax_raw_stream_sql(npi_tax_relation), consume=aggregator.feed_npi_tax_raw_bytes
        )
    else:
        await copy_stats_stream(connection, npi_tax_stream_sql(npi_tax_relation), consume=aggregator.feed_npi_tax_bytes)
    return "full_scan"


async def enrich_candidate_npis(
    connection,
    layout: CompactNetworkLayout,
    aggregator,
    resolve_reference_relation,
    *,
    on_npi_snapshot_check=None,
) -> None:
    """Enrich already-interned candidate NPIs from NPPES using two-tier scoping, then release locks."""
    ref_started = time.monotonic()
    candidate_npi_count = aggregator.distinct_npi_count()
    mode = "none"
    if candidate_npi_count > 0:
        npi_relation = await resolve_reference_relation(connection, layout, "npi")
        npi_tax_relation = await resolve_reference_relation(connection, layout, "npi_taxonomy")
        if npi_relation is not None or npi_tax_relation is not None:
            if candidate_npi_count <= _NPI_PK_PROBE_MAX_NPIS and has_indexed_v2_native_methods(type(aggregator)):
                mode = await _stream_npi_tier1_probed(connection, aggregator, npi_relation, npi_tax_relation)
            else:
                mode = await _stream_npi_tier2_split(connection, aggregator, npi_relation, npi_tax_relation)
        if on_npi_snapshot_check is not None:
            await on_npi_snapshot_check(npi_relation, npi_tax_relation)
        if npi_relation is not None or npi_tax_relation is not None:
            await _commit_stats_phase(connection)
    await drain_operation(asyncio.to_thread(aggregator.finalize_npi_refs), preserve_cancellation=True)
    log_substep_elapsed(
        "stats_ref_stream",
        time.monotonic() - ref_started,
        metrics={
            "candidate_npis": candidate_npi_count,
            "pk_probe": int(mode == "pk_probe"),
            "primary_split": int(mode == "primary_split"),
        },
    )


async def _stream_slice_batch(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator,
    net_range: tuple[int, int] | None,
    *,
    dirty_networks_table: str | None = None,
) -> None:
    """Stream v2 or v1 slice membership for one batch or the complete candidate."""
    ref_table = _qualified(schema_name, "network_slice_ref")
    if layout.slice_contract_version == 2:
        if dirty_networks_table is not None:
            range_pred = (
                "" if net_range is None else f" WHERE r.network_id BETWEEN {int(net_range[0])} AND {int(net_range[1])}"
            )
            query = (
                f"SELECT r.network_id, r.office_ids FROM ONLY {ref_table} r "
                f"JOIN ONLY {dirty_networks_table} dn ON dn.network_id = r.network_id{range_pred}"
            )
        else:
            range_filter = (
                "" if net_range is None else f" WHERE network_id BETWEEN {int(net_range[0])} AND {int(net_range[1])}"
            )
            query = f"SELECT network_id, office_ids FROM ONLY {ref_table}{range_filter}"
        await copy_stats_stream(connection, query, consume=aggregator.feed_slice_v2_copy_bytes)
        return
    range_filter = "" if net_range is None else f" WHERE network_id BETWEEN {int(net_range[0])} AND {int(net_range[1])}"
    await copy_stats_stream(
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
        await copy_stats_stream(connection, edge_query, consume=aggregator.feed_edge_copy_bytes)
        aggregator.finish_edge_artifact()


def _reserve_batch_edges(aggregator, slice_counts_by_net: dict[int, int] | None, net_range: tuple[int, int] | None):
    if not slice_counts_by_net or not hasattr(aggregator, "reserve_network_edges"):
        return
    if net_range is None:
        batch_pairs = [(net_id, cnt) for net_id, cnt in slice_counts_by_net.items() if cnt > 0]
    else:
        lo_net, hi_net = net_range
        batch_pairs = [
            (net_id, cnt) for net_id, cnt in slice_counts_by_net.items() if cnt > 0 and lo_net <= net_id <= hi_net
        ]
    if batch_pairs:
        aggregator.reserve_network_edges(batch_pairs)


async def has_truncated_stats_tables_for_freeze(connection, schema_name: str) -> bool:
    """Truncate the four stats output tables in the current subtransaction when COPY FREEZE is legal."""
    from process.network_phase_transactions import has_truncated_for_copy_freeze
    from process.network_stats_contract import SPECIALTY_TABLE, STATE_SPECIALTY_TABLE, STATE_TABLE, SUMMARY_TABLE
    from process.network_stats_sql import SUMMARY_COLUMNS

    return await has_truncated_for_copy_freeze(
        connection,
        schema_name,
        (SUMMARY_TABLE, STATE_TABLE, SPECIALTY_TABLE, STATE_SPECIALTY_TABLE),
        SUMMARY_COLUMNS,
    )


async def run_direct_native_batches(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator,
    batches: list[tuple[int, int]],
    *,
    options: DirectBatchOptions,
    hooks: DirectStatsHooks,
) -> None:
    """Execute slice streaming, Rust aggregation, and output COPY across network batches."""
    is_single_batch = len(batches) == 1
    can_freeze = (
        await has_truncated_stats_tables_for_freeze(connection, schema_name)
        if options.dirty_networks_table is None and batches
        else False
    )
    stream_s, agg_s, copy_s = 0.0, 0.0, 0.0
    for net_range in batches:
        _check_abort(hooks)
        effective_range = None if is_single_batch else net_range
        step_started = time.monotonic()
        if options.has_provider_only:
            lo_net, hi_net = (1, _SINGLE_BATCH_MAX_NET_ID) if is_single_batch else net_range
            await drain_operation(
                asyncio.to_thread(aggregator.load_po_batch, int(lo_net), int(hi_net)), preserve_cancellation=True
            )
        _reserve_batch_edges(aggregator, options.slice_counts_by_net, effective_range)
        slice_kwargs = (
            {"dirty_networks_table": options.dirty_networks_table} if options.dirty_networks_table is not None else {}
        )
        await _stream_slice_batch(connection, schema_name, layout, aggregator, effective_range, **slice_kwargs)
        stream_s += time.monotonic() - step_started
        step_started = time.monotonic()
        finalize_fn = aggregator.finish if is_single_batch else aggregator.finish_batch
        outputs = await drain_operation(asyncio.to_thread(finalize_fn), preserve_cancellation=True)
        agg_s += time.monotonic() - step_started
        step_started = time.monotonic()
        if can_freeze:
            await hooks.copy_outputs(connection, schema_name, outputs, should_freeze=True)
        else:
            await hooks.copy_outputs(connection, schema_name, outputs)
        copy_s += time.monotonic() - step_started
    require_stats_condition(aggregator.remaining_po_entries() == 0, "unconsumed provider-only stats entries remain")
    metrics_by_name = {"batches": len(batches)}
    log_substep_elapsed("stats_slice_stream", stream_s, metrics=metrics_by_name)
    log_substep_elapsed("stats_rust_agg", agg_s, metrics=metrics_by_name)
    log_substep_elapsed("stats_output_copy", copy_s, metrics=metrics_by_name)


async def run_direct_native_stats(
    connection,
    schema_name: str,
    layout: CompactNetworkLayout,
    aggregator_cls,
    *,
    edge_budget: int,
    hooks: DirectStatsHooks,
) -> None:
    """Build all candidate network statistics directly via Rust COPY without NPI/PO staging tables."""
    uses_single_pass = has_single_pass_native_methods(aggregator_cls)
    await _populate_specialty_dim_direct(
        connection,
        schema_name,
        layout,
        hooks.resolve_reference_relation,
        defer_geo_fallbacks=uses_single_pass,
    )
    _check_abort(hooks)
    po_source = _qualified(schema_name, PROVIDER_ONLY_TABLE)
    has_provider_only = bool(await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", po_source))
    if not await _has_any_network_inputs(connection, schema_name, has_provider_only=has_provider_only):
        if uses_single_pass:
            geo_table = _qualified(schema_name, GEO_SEARCH_TABLE)
            geo_code_entries = await connection.fetch(geo_distinct_taxonomy_codes_sql(geo_table))
            await insert_missing_fallback_dim(
                connection, schema_name, [int(entry["code_int"]) for entry in geo_code_entries]
            )
        return
    aggregator = aggregator_cls([artifact.candidate_id for artifact in layout.artifacts])
    await _stream_offices_and_dict(connection, schema_name, layout, aggregator, hooks.has_column)
    _check_abort(hooks)
    batches, slice_counts_by_net = await _stream_po_and_compute_batches(
        connection,
        schema_name,
        aggregator,
        has_provider_only=has_provider_only,
        edge_budget=edge_budget,
        network_batches_fn=hooks.network_batches,
    )
    if not batches:
        return
    _check_abort(hooks)
    await enrich_candidate_npis(
        connection,
        layout,
        aggregator,
        hooks.resolve_reference_relation,
        on_npi_snapshot_check=hooks.on_npi_snapshot_check,
    )
    await run_direct_native_batches(
        connection,
        schema_name,
        layout,
        aggregator,
        batches,
        options=DirectBatchOptions(has_provider_only=has_provider_only, slice_counts_by_net=slice_counts_by_net),
        hooks=hooks,
    )
