# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Overlapped NPI enrichment execution scoped around post-extract office map planning."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any

from process import network_geo_search_office as geo_office
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process.network_compact_layout import CompactNetworkLayout, compact_identifier
from process.network_ctid_waves import is_transaction_read_only
from process.uhc_flex_practitioner_async_safety import drain_operation


async def _uses_temp_enrichment_tables(connection, enrichment: Any, *, npi_filter_table: str | None = None) -> bool:
    import re

    strip_only = lambda name: re.sub(r"^\s*ONLY\s+", "", name, flags=re.IGNORECASE).strip()
    table_names = [
        strip_only(table)
        for table in (
            enrichment.npi_table,
            enrichment.npi_taxonomy_table,
            enrichment.nucc_table,
            enrichment.npi_generation_table,
            npi_filter_table,
        )
        if table
    ]
    if any("pg_temp" in table.lower() for table in table_names):
        return True
    if not table_names or not hasattr(connection, "fetchval"):
        return False
    return bool(
        await connection.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_catalog.pg_class "
            "WHERE oid = ANY(ARRAY(SELECT to_regclass(name) FROM unnest($1::text[]) AS names(name))) "
            "AND relpersistence = 't'"
            ")",
            table_names,
        )
    )


async def _can_overlap_npi_enrichment(
    connection, schema_name: str | None, enrichment: Any, *, npi_filter_table: str | None = None
) -> bool:
    return (
        bool(schema_name)
        and enrichment is not None
        and enrichment.has_provider_facts
        and phases.current_worker_pool_factory() is not None
        and phases.can_commit_phase(connection)
        and not await _uses_temp_enrichment_tables(connection, enrichment, npi_filter_table=npi_filter_table)
        and not await is_transaction_read_only(connection)
    )


def _create_enrichment_overlap_controller(
    pool_factory, schema_name: str, enrichment: Any, *, npi_filter_table: str | None = None
):
    """Build scoped post-extract overlap hooks and task cancellation handler for one enrichment run."""
    enrichment_tasks: list[asyncio.Task[tuple[str, dict[str, object] | None]]] = []

    def _start_enrichment() -> None:
        if not enrichment_tasks:
            worker_kwargs = {"npi_filter_table": npi_filter_table} if npi_filter_table else {}
            enrichment_tasks.append(
                asyncio.create_task(
                    geo_parallel.materialize_npi_enrichment_on_worker(
                        pool_factory, schema_name, enrichment, **worker_kwargs
                    )
                )
            )

    def _check_enrichment_abort() -> None:
        if not enrichment_tasks or not enrichment_tasks[0].done():
            return
        if enrichment_tasks[0].cancelled():
            raise RuntimeError("Overlapped NPI enrichment worker was cancelled")
        enrichment_tasks[0].result()

    async def _cancel_enrichment() -> None:
        if not enrichment_tasks:
            return
        if not enrichment_tasks[0].done():
            enrichment_tasks[0].cancel()
        with suppress(Exception, asyncio.CancelledError):
            await enrichment_tasks[0]

    hooks = geo_office.OfficeOverlapHooks(
        on_post_extract=_start_enrichment, check_overlap_abort=_check_enrichment_abort
    )
    return hooks, enrichment_tasks, _cancel_enrichment


async def _setup_enrichment_overlap(
    connection, schema_name: str, enrichment: Any, *, npi_filter_table: str | None = None
):
    """Prepare optional post-extract enrichment overlap and drop stale scratch under coordinator lock."""
    if not await _can_overlap_npi_enrichment(connection, schema_name, enrichment, npi_filter_table=npi_filter_table):
        return None, [], None
    pool_factory = phases.current_worker_pool_factory()
    assert pool_factory is not None and enrichment is not None
    enrichment_table = compact_identifier(schema_name) + "." + compact_identifier(geo_parallel.NPI_ENRICHMENT_TABLE)
    # Drop any stale enrichment table under the coordinator's session lock before extraction commits.
    await connection.execute(f"DROP TABLE IF EXISTS {enrichment_table}")
    return _create_enrichment_overlap_controller(
        pool_factory, schema_name, enrichment, npi_filter_table=npi_filter_table
    )


async def run_office_map_with_overlapped_enrichment(
    connection,
    layout: CompactNetworkLayout,
    staged_table: str,
    loo_context: tuple[tuple[str, ...], bool, bool, Any, str | None],
    *,
    loo_scores_table: str | None,
    enrichment: Any,
) -> tuple[str, tuple[str, dict[str, object] | None] | None]:
    """Run office map planning while optionally overlapping NPI enrichment after source extraction."""
    _staged_cols, has_carried_loo, has_staged_premise_key, loo_plan, _initial_loo_table = loo_context
    schema_name = layout.ref_map.schema_name
    overlap_hooks, enrichment_tasks, cancel_enrichment = await _setup_enrichment_overlap(
        connection, schema_name, enrichment, npi_filter_table=staged_table
    )
    try:
        with geo_office.office_overlap_hooks_scope(overlap_hooks):
            office_map_table = await geo_office.build_network_geo_office_map(
                connection,
                schema_name,
                staged_table,
                layout,
                loo_scores_table=loo_scores_table,
                loo_plan=loo_plan,
                has_carried_loo=has_carried_loo,
                has_staged_premise_key=has_staged_premise_key,
            )
        prebuilt_enrichment = await enrichment_tasks[0] if enrichment_tasks else None
    except BaseException as exc:
        enrichment_was_cancelled = bool(enrichment_tasks and enrichment_tasks[0].cancelled())
        if cancel_enrichment is not None:
            await drain_operation(cancel_enrichment(), preserve_cancellation=True)
        if isinstance(exc, asyncio.CancelledError) and enrichment_was_cancelled:
            current_task = asyncio.current_task()
            if current_task is None or current_task.cancelling() == 0:
                raise RuntimeError("Overlapped NPI enrichment worker was cancelled") from None
        raise
    if prebuilt_enrichment is not None:
        if not await phases.commit_phase_delta(connection):
            raise RuntimeError("Overlapped NPI enrichment requires a refreshed coordinator snapshot")
        await phases.disable_coordinator_timeouts(connection)
    return office_map_table, prebuilt_enrichment
