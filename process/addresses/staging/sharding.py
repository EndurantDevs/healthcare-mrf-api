# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded integer range and source-query sharding helpers."""

from __future__ import annotations

from db.models import db
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_source_sharding as source_sharding
from process.addresses.compat import unified_module, unified_override

__all__ = (
    "expand_source_shards",
    "integer_ranges",
    "npi_table_ranges",
    "shard_source_selects",
    "source_shard_specs",
)


def integer_ranges(min_value: int | None, max_value: int | None, shards: int) -> list[tuple[int, int]]:
    """Partition an inclusive integer span into half-open [start, stop) ranges."""
    if min_value is None or max_value is None or shards <= 1 or min_value > max_value:
        return []
    span = max_value - min_value + 1
    step = max(1, (span + shards - 1) // shards)
    ranges: list[tuple[int, int]] = []
    start = min_value
    while start <= max_value:
        stop = min(start + step, max_value + 1)
        ranges.append((start, stop))
        start = stop
    return ranges


def source_shard_specs(
    db_schema: str,
    npi_address_ranges: list[tuple[int, int]],
    mrf_address_ranges: list[tuple[int, int]],
    doctor_address_ranges: list[tuple[int, int]],
    enrollment_ranges: list[tuple[int, int]],
    cms_npd_ranges: list[tuple[int, int]] | None = None,
) -> list[tuple[str, str, str, str, list[tuple[int, int]]]]:
    """Return table, provenance, predicate, alias, and range shard specs."""
    return source_sharding.source_shard_specs(
        unified_module(),
        db_schema,
        npi_address_ranges,
        mrf_address_ranges,
        doctor_address_ranges,
        enrollment_ranges,
        cms_npd_ranges,
    )


def expand_source_shards(
    select_sql: str,
    shard_specs: list[tuple[str, str, str, str, list[tuple[int, int]]]],
    overlay_ranges: list[tuple[int, int]] | None = None,
) -> list[str]:
    """Expand one eligible source query into its bounded NPI ranges."""
    return source_sharding.expand_source_shards(select_sql, shard_specs, overlay_ranges)


def shard_source_selects(
    db_schema: str,
    source_selects: list[str],
    *,
    npi_address_ranges: list[tuple[int, int]] | None = None,
    mrf_address_ranges: list[tuple[int, int]] | None = None,
    doctor_clinician_address_ranges: list[tuple[int, int]] | None = None,
    provider_enrollment_ffs_ranges: list[tuple[int, int]] | None = None,
    cms_npd_address_ranges: list[tuple[int, int]] | None = None,
    provider_directory_overlay_ranges: list[tuple[int, int]] | None = None,
) -> list[str]:
    """Split eligible NPI-backed source queries into bounded ranges."""
    shard_specs = source_shard_specs(
        db_schema,
        npi_address_ranges or [],
        mrf_address_ranges or [],
        doctor_clinician_address_ranges or [],
        provider_enrollment_ffs_ranges or [],
        cms_npd_address_ranges or [],
    )
    return [
        sharded_select
        for select_sql in source_selects
        for sharded_select in expand_source_shards(select_sql, shard_specs, provider_directory_overlay_ranges)
    ]


async def npi_table_ranges(
    db_schema: str,
    table_name: str,
    shards: int,
    *,
    column_name: str = "npi",
    use_override: bool = True,
) -> list[tuple[int, int]]:
    """Query minimum and maximum NPI bounds for range sharding."""
    if shards <= 1:
        return []
    cand_prep = unified_override("candidate_preparation", candidate_preparation)
    admission = unified_override("preparation_admission", preparation_admission)
    active_db = unified_override("db", db)
    resolved_table = cand_prep.table_name(table_name) if use_override else table_name
    bounds_row = await admission.read_first(
        active_db,
        f"SELECT MIN({column_name})::bigint AS min_npi, MAX({column_name})::bigint AS max_npi "
        f"FROM {db_schema}.{resolved_table} WHERE {column_name} IS NOT NULL;",
    )
    if not bounds_row:
        return []
    bounds_by_name = bounds_row._mapping
    return integer_ranges(bounds_by_name.get("min_npi"), bounds_by_name.get("max_npi"), shards)
