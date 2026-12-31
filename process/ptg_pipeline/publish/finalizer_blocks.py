# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Finalizer block staging, packed V4 finalizer publication, and native V3 graph conversion."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import AsyncGenerator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_shared_graph import SharedGraphConversionResult
from process.ptg_parts.ptg2_shared_price import _await_cleanup_task
from process.ptg_parts.ptg2_shared_publish import (
    SharedBlockCopyMetrics,
    copy_shared_block_binary_file,
    create_shared_block_stage,
    publish_shared_block_stage,
    shared_block_stage_name,
    shared_graph_bundles_from_artifacts,
)
from process.ptg_parts.rust_scanner import convert_membership_shards_to_shared_graph_rust
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _FINALIZER_STAGE_NAME_DOMAIN,
    _FinalizerBlockPublicationResult,
    _FinalizerBlockStageRequest,
    _progress_callback_kwargs,
)


def _mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise RuntimeError(f"strict V3 finalizer summary is missing {name}")
    return dict(value)


def _integer(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise RuntimeError(f"strict V3 finalizer summary has invalid {name}")
    try:
        normalized = int(value)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"strict V3 finalizer summary has invalid {name}") from exc
    if normalized < 0:
        raise RuntimeError(f"strict V3 finalizer summary has negative {name}")
    return normalized


def _output_file(summary: Mapping[str, Any], section: Mapping[str, Any]) -> Path:
    root = Path(str(summary.get("output_directory") or "")).resolve()
    path = (root / str(section.get("path") or "")).resolve()
    try:
        path.relative_to(root)
    except ValueError as exc:
        raise RuntimeError("strict V3 finalizer block path escapes its output directory") from exc
    if not path.is_file() or path.stat().st_size <= 0:
        raise RuntimeError(f"strict V3 finalizer block output is missing or empty: {path}")
    return path


async def _export_provider_set_key_map(
    *,
    schema_name: str,
    snapshot_key: int,
    output_path: Path,
) -> Path:
    """Stream the authoritative dense map without materializing database rows."""
    active_db = publish_override("db", db)
    schema = _quote_ident(schema_name)
    query = f"""
        SELECT encode(provider_set_global_id_128, 'hex'), provider_set_key
          FROM {schema}.ptg2_v3_provider_set
         WHERE snapshot_key = {int(snapshot_key)}
         ORDER BY provider_set_global_id_128
    """
    async with active_db.acquire() as conn:
        raw_conn = conn.raw_connection
        driver_conn = getattr(raw_conn, "driver_connection", raw_conn)
        copy_from_query = getattr(driver_conn, "copy_from_query", None)
        if copy_from_query is None:
            raise NotImplementedError("active database driver does not expose COPY TO")
        with output_path.open("wb") as output:
            await copy_from_query(
                query,
                output=output,
                format="text",
                delimiter="\t",
                null="\\N",
            )
    return output_path


async def _copy_finalizer_block(
    finalizer_summary: Mapping[str, Any],
    block_summary: Mapping[str, Any],
    *,
    schema_name: str,
    stage_table: str,
    progress_callback: Callable[[str, int], None] | None,
) -> SharedBlockCopyMetrics | None:
    """Copy one authenticated finalizer block while preserving selective reuse."""
    copy_block = publish_override("copy_shared_block_binary_file", copy_shared_block_binary_file)
    output_file_loader = publish_override("_output_file", _output_file)
    return await copy_block(
        output_file_loader(finalizer_summary, block_summary),
        schema_name=schema_name,
        stage_table=stage_table,
        expected_copy_bytes=_integer(block_summary.get("copy_bytes"), "finalizer block COPY bytes"),
        expected_copy_sha256=str(block_summary.get("copy_sha256") or ""),
        reuse_existing=True,
        **_progress_callback_kwargs(progress_callback),
    )


async def _copy_finalizer_lane(
    request: _FinalizerBlockStageRequest,
    block_summary: Mapping[str, Any],
) -> SharedBlockCopyMetrics:
    """Copy one relational finalizer lane with selective reuse proof."""
    copy_block = publish_override("_copy_finalizer_block", _copy_finalizer_block)
    metrics = await copy_block(
        request.finalizer_summary,
        block_summary,
        schema_name=request.schema_name,
        stage_table=request.stage_table,
        progress_callback=request.progress_callback,
    )
    if metrics is None:
        raise RuntimeError("strict V3 finalizer block COPY omitted selective proof")
    return metrics


async def _publish_finalizer_stage_mappings(
    request: _FinalizerBlockStageRequest,
) -> Any:
    """Attach relational mappings for the legacy finalizer path."""
    publish_stage = publish_override("publish_shared_block_stage", publish_shared_block_stage)
    return await publish_stage(
        schema_name=request.schema_name,
        stage_table=request.stage_table,
        snapshot_key=request.snapshot_key,
        build_token=request.build_token,
        expected_generation=request.expected_generation,
        **_progress_callback_kwargs(request.progress_callback),
    )


def _finalizer_block_stage_name(snapshot_key: int, build_token: str) -> str:
    """Bind one reclaimable stage name to the exact layout attempt."""
    stage_name_builder = publish_override("shared_block_stage_name", shared_block_stage_name)
    stage_digest = hashlib.sha256(
        _FINALIZER_STAGE_NAME_DOMAIN + str(int(snapshot_key)).encode("ascii") + b":" + str(build_token).encode("utf-8")
    ).hexdigest()
    return stage_name_builder(stage_digest)


@asynccontextmanager
async def _finalizer_block_stage_guard(
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
) -> AsyncGenerator[None]:
    """Serialize duplicate calls until their deterministic stages are removed."""
    active_db = publish_override("db", db)
    await_cleanup = publish_override("_await_cleanup_task", _await_cleanup_task)
    engine_factory = publish_override("create_async_engine", create_async_engine)
    if active_db.engine is None:
        await active_db.connect()
    if active_db.engine is None:
        raise RuntimeError("packed finalizer stage guard requires a database engine")
    lock_engine = engine_factory(active_db.engine.url, poolclass=NullPool)
    lock_name = f"ptg2-v4-finalizer-stage:{schema_name}:{int(snapshot_key)}:{build_token}"
    try:
        async with lock_engine.begin() as connection:
            await connection.scalar(
                active_db.text("SELECT pg_advisory_xact_lock(hashtextextended(:lock_name, 0))"),
                {"lock_name": lock_name},
            )
            await connection.execute(
                active_db.text(
                    "SELECT set_config('idle_in_transaction_session_timeout', '0', true), "
                    "CASE WHEN current_setting('transaction_timeout', true) IS NOT NULL "
                    "THEN set_config('transaction_timeout', '0', true) END"
                )
            )
            yield
    finally:
        cleanup_task = asyncio.create_task(lock_engine.dispose())
        await await_cleanup(cleanup_task, propagate_cancellation=True)


async def _drop_finalizer_block_stage(request: _FinalizerBlockStageRequest) -> None:
    active_db = publish_override("db", db)
    await active_db.status(
        f"DROP TABLE IF EXISTS {_quote_ident(request.schema_name)}.{_quote_ident(request.stage_table)};"
    )


async def _publish_packed_finalizer_block_stage(
    request: _FinalizerBlockStageRequest,
) -> _FinalizerBlockPublicationResult:
    """Pack, attach, and clean one attempt-bound finalizer stage."""
    from process.ptg_parts.ptg2_v4_finalizer_native import pack_v4_finalizer_copies
    from process.ptg_parts.ptg2_v4_finalizer_publish import publish_v4_finalizer_maps

    stage_name_fn = publish_override("_finalizer_block_stage_name", _finalizer_block_stage_name)
    stage_guard = publish_override("_finalizer_block_stage_guard", _finalizer_block_stage_guard)
    create_stage = publish_override("create_shared_block_stage", create_shared_block_stage)
    drop_stage = publish_override("_drop_finalizer_block_stage", _drop_finalizer_block_stage)
    await_cleanup = publish_override("_await_cleanup_task", _await_cleanup_task)

    expected_stage_table = stage_name_fn(request.snapshot_key, request.build_token)
    if request.stage_table != expected_stage_table:
        raise RuntimeError("packed finalizer stage is not bound to its build token")
    async with stage_guard(
        schema_name=request.schema_name,
        snapshot_key=request.snapshot_key,
        build_token=request.build_token,
    ):
        native_receipt = await pack_v4_finalizer_copies(
            request.finalizer_summary,
            work_directory=request.work_directory,
        )
        try:
            await create_stage(
                schema_name=request.schema_name,
                stage_table=request.stage_table,
            )
            publication = await publish_v4_finalizer_maps(
                native_receipt,
                schema_name=request.schema_name,
                stage_table=request.stage_table,
                snapshot_key=request.snapshot_key,
                build_token=request.build_token,
                **_progress_callback_kwargs(request.progress_callback),
            )
            return _FinalizerBlockPublicationResult(
                publication=publication,
                native_receipt=native_receipt,
            )
        finally:
            try:
                native_receipt.cleanup()
            finally:
                cleanup_task = asyncio.create_task(drop_stage(request))
                await await_cleanup(cleanup_task, propagate_cancellation=True)


async def _publish_finalizer_block_stage(
    request: _FinalizerBlockStageRequest,
) -> _FinalizerBlockPublicationResult:
    """Publish both finalizer lanes and clean their exact temporary state."""
    if request.packed:
        packed_publisher = publish_override(
            "_publish_packed_finalizer_block_stage",
            _publish_packed_finalizer_block_stage,
        )
        return await packed_publisher(request)

    create_stage = publish_override("create_shared_block_stage", create_shared_block_stage)
    copy_lane = publish_override("_copy_finalizer_lane", _copy_finalizer_lane)
    publish_mappings = publish_override("_publish_finalizer_stage_mappings", _publish_finalizer_stage_mappings)
    drop_stage = publish_override("_drop_finalizer_block_stage", _drop_finalizer_block_stage)
    await_cleanup = publish_override("_await_cleanup_task", _await_cleanup_task)

    await create_stage(
        schema_name=request.schema_name,
        stage_table=request.stage_table,
    )
    try:
        serving_metrics = await copy_lane(request, request.serving_summary)
        price_metrics = await copy_lane(request, request.price_summary)
        publication = await publish_mappings(request)
        return _FinalizerBlockPublicationResult(
            publication=publication,
            serving_copy=serving_metrics,
            price_dictionary_copy=price_metrics,
        )
    finally:
        cleanup_task = asyncio.create_task(drop_stage(request))
        await await_cleanup(cleanup_task, propagate_cancellation=True)


async def _convert_shared_graph_natively(
    *,
    graph_artifact_entries: Iterable[dict[str, Any]],
    provider_set_key_map_path: Path,
    work_directory: Path,
) -> SharedGraphConversionResult:
    bundle_builder = publish_override("shared_graph_bundles_from_artifacts", shared_graph_bundles_from_artifacts)
    native_converter = publish_override(
        "convert_membership_shards_to_shared_graph_rust",
        convert_membership_shards_to_shared_graph_rust,
    )
    graph_bundles = bundle_builder(graph_artifact_entries)
    return await native_converter(
        shards=graph_bundles,
        provider_set_key_map_path=Path(provider_set_key_map_path),
        output_directory=Path(work_directory) / "provider-graph-native",
    )
