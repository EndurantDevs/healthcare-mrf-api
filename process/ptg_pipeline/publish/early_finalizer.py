# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Early finalizer overlap pipeline and independent publication lane orchestration."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Mapping
from pathlib import Path
from typing import Any

from process.ptg_parts.ptg2_shared_finalize import (
    PTG2_V3_EPHEMERAL_SCRATCH_DURABILITY,
    OwnedServingRunInputs,
    observe_v3_finalizer_progress,
    run_v3_direct_finalizer,
)
from process.ptg_parts.ptg2_shared_price import (
    PreparedSharedPriceArtifacts,
    PreparedSharedPriceKeyMap,
    _await_cleanup_task,
    cleanup_prepared_shared_price_artifacts,
    export_shared_price_key_map,
    prepare_shared_price_artifacts,
)
from process.ptg_parts.ptg2_shared_reuse import SharedPhysicalArtifactIdentity
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _EarlyFinalizerInputs,
    _EarlyFinalizerResult,
    _PreparedFinalizer,
    _PreparedPriceKeyFuture,
    _PreparedPricePublication,
)


def _completed_prepared_price(
    prepare_task: asyncio.Task[tuple[PreparedSharedPriceArtifacts, float]],
) -> PreparedSharedPriceArtifacts | None:
    """Return a successful completed preparation without masking its caller's error."""
    if not prepare_task.done() or prepare_task.cancelled():
        return None
    try:
        return prepare_task.result()[0]
    except BaseException:
        return None


async def _run_independent_publication_lanes(
    *,
    finalizer_blocks: Callable[[], Coroutine[Any, Any, Any]],
    provider_graph: Callable[[], Awaitable[Any]],
    price: Callable[[], Coroutine[Any, Any, Any]],
    source_witness: Callable[[], Awaitable[Any]],
    serialize_price_before_finalizer: bool = False,
) -> tuple[Any, Any, Any, Any]:
    """Publish the witness first and gate finalizer and price on the graph."""
    source_witness_result = await source_witness()
    provider_graph_result = await provider_graph()
    if serialize_price_before_finalizer:
        price_result = await price()
        finalizer_block_result = await finalizer_blocks()
    else:
        async with asyncio.TaskGroup() as task_group:
            finalizer_block_task = task_group.create_task(finalizer_blocks())
            price_task = task_group.create_task(price())
        finalizer_block_result = finalizer_block_task.result()
        price_result = price_task.result()
    return (
        finalizer_block_result,
        provider_graph_result,
        price_result,
        source_witness_result,
    )


async def _export_price_map_and_run_finalizer(
    *,
    prepared_price_key: PreparedSharedPriceKeyMap,
    raw_work_directory: str | Path,
    serving_run_entries: Iterable[Mapping[str, Any]],
    code_dictionary_entries: Iterable[Mapping[str, Any]],
    provider_set_metadata_entries: Iterable[Mapping[str, Any]],
    expected_source_identities: Iterable[Mapping[str, Any] | SharedPhysicalArtifactIdentity],
    progress_callback: Callable[[str, int], None] | None = None,
    consume_serving_inputs: bool = False,
) -> _PreparedFinalizer:
    """Export and finalize as soon as the independent price-key map is ready."""
    active_time = publish_override("time", time)
    export_key_map = publish_override("export_shared_price_key_map", export_shared_price_key_map)
    observe_progress = publish_override("observe_v3_finalizer_progress", observe_v3_finalizer_progress)
    run_finalizer = publish_override("run_v3_direct_finalizer", run_v3_direct_finalizer)

    overlap_started_at = active_time.monotonic()
    stage_started_at = active_time.monotonic()
    price_key_map_path = await export_key_map(
        prepared_price_key,
        Path(raw_work_directory) / "price-key-map.copy",
    )
    price_key_map_export_seconds = active_time.monotonic() - stage_started_at
    stage_started_at = active_time.monotonic()
    with observe_progress(progress_callback):
        finalizer_summary = await run_finalizer(
            work_directory=raw_work_directory,
            serving_run_entries=(
                OwnedServingRunInputs(serving_run_entries) if consume_serving_inputs is True else serving_run_entries
            ),
            code_dictionary_entries=code_dictionary_entries,
            provider_set_metadata_entries=provider_set_metadata_entries,
            expected_source_identities=expected_source_identities,
            price_key_map_input=price_key_map_path,
            price_key_map_row_count=prepared_price_key.price_set_count,
            scratch_durability=PTG2_V3_EPHEMERAL_SCRATCH_DURABILITY,
        )
    return _PreparedFinalizer(
        summary=dict(finalizer_summary),
        price_key_map_export_seconds=price_key_map_export_seconds,
        finalizer_seconds=active_time.monotonic() - stage_started_at,
        overlap_wall_seconds=active_time.monotonic() - overlap_started_at,
    )


async def _cancel_price_pipeline_tasks(
    prepare_task: asyncio.Task[tuple[PreparedSharedPriceArtifacts, float]],
    *tasks: asyncio.Task[Any],
) -> None:
    """Cancel one price pipeline and clean any completed prepared artifacts."""
    cleanup_artifacts = publish_override(
        "cleanup_prepared_shared_price_artifacts",
        cleanup_prepared_shared_price_artifacts,
    )
    await_cleanup = publish_override("_await_cleanup_task", _await_cleanup_task)
    completed_price = publish_override("_completed_prepared_price", _completed_prepared_price)
    active_tasks = (prepare_task, *tasks)
    for task in active_tasks:
        task.cancel()
    await await_cleanup(asyncio.gather(*active_tasks, return_exceptions=True))
    prepared = completed_price(prepare_task)
    if prepared is not None:
        await await_cleanup(asyncio.create_task(cleanup_artifacts(prepared)))


async def _publish_prepared_price_with_timing(
    prepare_task: asyncio.Task[tuple[PreparedSharedPriceArtifacts, float]],
    publisher: Callable[[PreparedSharedPriceArtifacts], Awaitable[Any]],
) -> _PreparedPricePublication:
    """Publish prepared price blocks while retaining measured wall time."""
    active_time = publish_override("time", time)
    prepared, _price_prepare_seconds = await prepare_task
    started_at = active_time.monotonic()
    return _PreparedPricePublication(
        publication=await publisher(prepared),
        publish_seconds=active_time.monotonic() - started_at,
    )


async def _complete_price_without_finalizer(
    prepare_task: asyncio.Task[tuple[PreparedSharedPriceArtifacts, float]],
    publisher: Callable[[PreparedSharedPriceArtifacts], Awaitable[Any]] | None,
) -> _EarlyFinalizerResult:
    """Finish price preparation when no early key was announced."""
    publish_with_timing = publish_override(
        "_publish_prepared_price_with_timing",
        _publish_prepared_price_with_timing,
    )
    prepared, elapsed_seconds = await prepare_task
    publication = await publish_with_timing(prepare_task, publisher) if publisher is not None else None
    return prepared, elapsed_seconds, None, publication


async def _complete_early_finalizer_pipeline(
    *,
    prepare_task: asyncio.Task[tuple[PreparedSharedPriceArtifacts, float]],
    prepared_price_key: PreparedSharedPriceKeyMap,
    finalizer_inputs: _EarlyFinalizerInputs,
    publish_prepared_price: Callable[[PreparedSharedPriceArtifacts], Awaitable[Any]] | None,
    progress_callback: Callable[[str, int], None] | None,
) -> _EarlyFinalizerResult:
    """Finish the overlapped finalizer and optional price-publication lanes."""
    export_and_finalize = publish_override("_export_price_map_and_run_finalizer", _export_price_map_and_run_finalizer)
    publish_with_timing = publish_override("_publish_prepared_price_with_timing", _publish_prepared_price_with_timing)
    cancel_tasks = publish_override("_cancel_price_pipeline_tasks", _cancel_price_pipeline_tasks)

    finalizer_task = asyncio.create_task(
        export_and_finalize(
            prepared_price_key=prepared_price_key,
            raw_work_directory=finalizer_inputs.raw_work_directory,
            serving_run_entries=finalizer_inputs.serving_run_entries,
            code_dictionary_entries=finalizer_inputs.code_dictionary_entries,
            provider_set_metadata_entries=finalizer_inputs.provider_set_metadata_entries,
            expected_source_identities=finalizer_inputs.expected_source_identities,
            consume_serving_inputs=finalizer_inputs.consume_serving_inputs,
            progress_callback=progress_callback,
        )
    )
    price_task = (
        asyncio.create_task(publish_with_timing(prepare_task, publish_prepared_price))
        if publish_prepared_price is not None
        else None
    )
    try:
        if price_task is not None:
            prepared_outcome, finalizer_outcome, price_outcome = await asyncio.gather(
                prepare_task, finalizer_task, price_task
            )
        else:
            prepared_outcome, finalizer_outcome = await asyncio.gather(prepare_task, finalizer_task)
            price_outcome = None
    except BaseException:
        await cancel_tasks(prepare_task, finalizer_task, *([price_task] if price_task is not None else []))
        raise
    prepared, price_prepare_seconds = prepared_outcome
    return prepared, price_prepare_seconds, finalizer_outcome, price_outcome


async def _prepare_price_with_early_finalizer(
    *,
    schema_name: str,
    manifest_stage_table: str,
    price_set_summary_source_count: int | None,
    finalizer_inputs: _EarlyFinalizerInputs,
    publish_prepared_price: Callable[[PreparedSharedPriceArtifacts], Awaitable[Any]] | None = None,
    finalizer_progress_callback: Callable[[str, int], None] | None = None,
) -> _EarlyFinalizerResult:
    """Prepare price stages and overlap the finalizer when early readiness exists."""
    active_time = publish_override("time", time)
    prepare_artifacts = publish_override("prepare_shared_price_artifacts", prepare_shared_price_artifacts)
    cancel_tasks = publish_override("_cancel_price_pipeline_tasks", _cancel_price_pipeline_tasks)
    complete_without_finalizer = publish_override(
        "_complete_price_without_finalizer",
        _complete_price_without_finalizer,
    )
    complete_early = publish_override(
        "_complete_early_finalizer_pipeline",
        _complete_early_finalizer_pipeline,
    )

    price_key_ready: _PreparedPriceKeyFuture = asyncio.get_running_loop().create_future()

    def _notify_price_key_ready(prepared_key: PreparedSharedPriceKeyMap) -> None:
        if price_key_ready.done():
            raise RuntimeError("strict V3 price-key stage reported readiness twice")
        price_key_ready.set_result(prepared_key)

    started_at = active_time.monotonic()

    async def _prepare_price() -> tuple[PreparedSharedPriceArtifacts, float]:
        prepared = await prepare_artifacts(
            schema_name=schema_name,
            manifest_stage_table=manifest_stage_table,
            price_set_summary_source_count=price_set_summary_source_count,
            price_key_ready=_notify_price_key_ready,
        )
        return prepared, active_time.monotonic() - started_at

    prepare_task = asyncio.create_task(_prepare_price())
    try:
        completed, _pending = await asyncio.wait(
            (prepare_task, price_key_ready),
            return_when=asyncio.FIRST_COMPLETED,
        )
    except BaseException:
        await cancel_tasks(prepare_task)
        if not price_key_ready.done():
            price_key_ready.cancel()
        raise
    if price_key_ready not in completed:
        return await complete_without_finalizer(prepare_task, publish_prepared_price)
    return await complete_early(
        prepare_task=prepare_task,
        prepared_price_key=price_key_ready.result(),
        finalizer_inputs=finalizer_inputs,
        publish_prepared_price=publish_prepared_price,
        progress_callback=finalizer_progress_callback,
    )
