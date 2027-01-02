# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""ARQ start job and chunk-ingestion handlers for provider-quality imports."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)


def _validated_removable_work_dir(raw_work_dir: Any) -> Path | None:
    """Return a validated run work_dir strictly inside PROVIDER_QUALITY_WORKDIR."""
    pq = provider_quality_facade()
    text_dir = str(raw_work_dir or "").strip()
    if not text_dir:
        return None
    candidate = Path(text_dir).resolve()
    base_dir = Path(pq.PROVIDER_QUALITY_WORKDIR).resolve()
    cwd = Path.cwd().resolve()
    if candidate in {cwd, Path("/"), base_dir}:
        return None
    if not candidate.is_relative_to(base_dir):
        return None
    return candidate if candidate.exists() and candidate.is_dir() else None


async def _enqueue_split_chunks_for_source(
    redis: Any,
    *,
    split_chunks: list[dict[str, Any]],
    import_id_val: str,
    run_id: str,
    stage_suffix: str,
    schema: str,
    test_mode: bool,
) -> None:
    """Enqueue chunk-processing ARQ jobs for every split CSV chunk of one source."""
    pq = provider_quality_facade()
    for chunk in split_chunks:
        reporting_year = max(pq._safe_int(chunk.get("reporting_year"), pq.PROVIDER_QUALITY_MIN_YEAR), 2013)
        source_index = max(pq._safe_int(chunk.get("source_index"), 0), 0)
        chunk_index = max(pq._safe_int(chunk.get("chunk_index"), 0), 0)
        unique_chunk_id = f"{chunk['dataset_key']}:{reporting_year}:{source_index}:{chunk_index}"
        chunk_task_map: dict[str, Any] = {
            "import_id": import_id_val,
            "run_id": run_id,
            "stage_suffix": stage_suffix,
            "schema": schema,
            "test_mode": test_mode,
            "dataset_key": chunk["dataset_key"],
            "chunk_id": unique_chunk_id,
            "chunk_path": chunk["chunk_path"],
            "reporting_year": reporting_year,
        }
        if chunk.get("release_year") is not None:
            chunk_task_map["release_year"] = int(chunk["release_year"])
        if chunk.get("test_row_limit") is not None:
            chunk_task_map["test_row_limit"] = int(chunk["test_row_limit"])
        await redis.enqueue_job(
            "provider_quality_process_chunk",
            chunk_task_map,
            _queue_name=pq.PROVIDER_QUALITY_QUEUE_NAME,
            _job_id=pq._chunk_job_id(run_id, chunk["dataset_key"], source_index, reporting_year, chunk_index),
        )


async def _record_start_source_failure(
    schema: str,
    run_id: str,
    import_id_val: str,
    source_specs_by_dataset: dict[str, list[dict[str, Any]]],
) -> None:
    """Persist failed_source run metadata when source download or splitting fails."""
    pq = provider_quality_facade()
    logger = facade_logger()
    failure_manifest_map = {
        "year": max(pq.PROVIDER_QUALITY_YEAR_WINDOW)
        if pq.PROVIDER_QUALITY_YEAR_WINDOW
        else pq.PROVIDER_QUALITY_MIN_YEAR,
        "model_version": pq.PROVIDER_QUALITY_MODEL_VERSION,
        "sources": source_specs_by_dataset,
    }
    try:
        await pq._insert_run_metadata(
            schema,
            run_id,
            import_id_val,
            failure_manifest_map,
            status="failed_source",
        )
    except Exception as metadata_exc:
        logger.warning("Failed to write provider-quality failed_source metadata: %r", metadata_exc)


@dataclass(frozen=True)
class _StartRunSpec:
    """Validated run identity and overrides parsed from a start job payload."""

    import_id_val: str
    run_id: str
    stage_suffix: str
    is_test_mode: bool
    test_caps_by_name: dict[str, int | None]
    source_overrides_by_dataset: dict[str, dict[str, Any]]


def _parse_start_run_spec(task: dict[str, Any] | None) -> _StartRunSpec:
    """Validate and normalize start-job identity, test caps, and source overrides."""
    pq = provider_quality_facade()
    task_map = task or {}
    is_test_mode = bool(task_map.get("test_mode", False))
    test_caps_by_name = pq._parse_provider_quality_test_overrides(task_map, test_mode=is_test_mode)
    source_overrides_by_dataset = pq._parse_provider_quality_source_overrides(task_map)
    import_id_val = pq._normalize_import_id(task_map.get("import_id"))
    run_id = pq._normalize_run_id(task_map.get("run_id"))
    stage_suffix = pq._build_stage_suffix(import_id_val, run_id)
    return _StartRunSpec(
        import_id_val=import_id_val,
        run_id=run_id,
        stage_suffix=stage_suffix,
        is_test_mode=is_test_mode,
        test_caps_by_name=test_caps_by_name,
        source_overrides_by_dataset=source_overrides_by_dataset,
    )


async def _download_and_split_one_source(
    semaphore: Any,
    spec: _StartRunSpec,
    downloads_dir: Path,
    chunks_root: Path,
    dataset_key: str,
    source_spec: dict[str, Any],
    source_index: int,
) -> tuple[str, str, list[dict[str, Any]], bool, int]:
    """Download one source artifact under concurrency limits and split it into chunks."""
    pq = provider_quality_facade()
    async with semaphore:
        reporting_year = max(pq._safe_int(source_spec.get("reporting_year"), pq.PROVIDER_QUALITY_MIN_YEAR), 2013)
        step = pq._step_start(f"download+split {dataset_key} year={reporting_year}")
        row_limit_override = (
            spec.test_caps_by_name["test_svi_rows"]
            if dataset_key == "svi_zcta"
            else spec.test_caps_by_name["test_qpp_rows"]
        )
        download_kwargs = (
            {"max_download_bytes": spec.test_caps_by_name["test_max_download_bytes"]}
            if spec.test_caps_by_name["test_max_download_bytes"] is not None
            else {}
        )
        split_kwargs = {"row_limit_override": row_limit_override} if row_limit_override is not None else {}
        try:
            local_path, is_degraded = await pq._download_source_file(
                dataset_key, source_spec, str(downloads_dir), spec.is_test_mode, **download_kwargs
            )
            split_chunks = await pq._split_source_into_chunks(
                dataset_key=dataset_key,
                source_path=local_path,
                chunks_dir=chunks_root / dataset_key / f"{reporting_year}_{source_index:04d}",
                test_mode=spec.is_test_mode,
                **split_kwargs,
            )
            for chunk in split_chunks:
                chunk["reporting_year"] = reporting_year
                chunk["source_index"] = source_index
                if source_spec.get("release_year") is not None:
                    chunk["release_year"] = int(source_spec["release_year"])
                if row_limit_override is not None:
                    chunk["test_row_limit"] = row_limit_override
            return dataset_key, local_path, split_chunks, is_degraded, reporting_year
        finally:
            pq._step_end(f"download+split {dataset_key} year={reporting_year}", step)


async def _stream_sources_and_enqueue(
    redis: Any,
    spec: _StartRunSpec,
    schema: str,
    work_dir: Path,
    source_specs_by_dataset: dict[str, list[dict[str, Any]]],
) -> tuple[list[dict[str, Any]], dict[str, list[str]], list[dict[str, Any]]]:
    """Download, split, and enqueue chunks across all datasets as each finishes."""
    pq = provider_quality_facade()
    downloads_dir = work_dir / "downloads"
    chunks_root = work_dir / "chunks"
    chunks_root.mkdir(parents=True, exist_ok=True)
    chunks: list[dict[str, Any]] = []
    local_paths_by_dataset: dict[str, list[str]] = {}
    degraded_sources: list[dict[str, Any]] = []
    await pq._init_run_state(redis, spec.run_id, 0)
    semaphore = pq.asyncio.Semaphore(pq.PROVIDER_QUALITY_DOWNLOAD_CONCURRENCY)
    dataset_tasks = [
        pq.asyncio.create_task(
            _download_and_split_one_source(semaphore, spec, downloads_dir, chunks_root, dataset.key, source_spec, idx)
        )
        for dataset in pq.DATASETS
        for idx, source_spec in enumerate(source_specs_by_dataset.get(dataset.key, []))
    ]
    step_started_at = pq._step_start("download+split+enqueue chunks (streaming)")
    try:
        for completed in pq.asyncio.as_completed(dataset_tasks):
            dataset_key, local_path, split_chunks, is_degraded, reporting_year = await completed
            local_paths_by_dataset.setdefault(dataset_key, []).append(local_path)
            if is_degraded:
                degraded_sources.append({"dataset_key": dataset_key, "reporting_year": reporting_year})
            await _enqueue_split_chunks_for_source(
                redis,
                split_chunks=split_chunks,
                import_id_val=spec.import_id_val,
                run_id=spec.run_id,
                stage_suffix=spec.stage_suffix,
                schema=schema,
                test_mode=spec.is_test_mode,
            )
            if split_chunks:
                await pq._increment_total_chunks(redis, spec.run_id, len(split_chunks))
                chunks.extend(split_chunks)
    except Exception:
        await _record_start_source_failure(schema, spec.run_id, spec.import_id_val, source_specs_by_dataset)
        raise
    finally:
        for task_ref in dataset_tasks:
            if not task_ref.done():
                task_ref.cancel()
    pq._step_end("download+split+enqueue chunks (streaming)", step_started_at)
    return chunks, local_paths_by_dataset, degraded_sources


def _build_start_run_manifest(
    spec: _StartRunSpec,
    schema: str,
    work_dir: Path,
    source_specs_by_dataset: dict[str, list[dict[str, Any]]],
    local_paths_by_dataset: dict[str, list[str]],
    degraded_sources: list[dict[str, Any]],
    chunks: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble the run manifest recorded before enqueueing finalization."""
    pq = provider_quality_facade()
    year_window = pq.PROVIDER_QUALITY_YEAR_WINDOW
    return {
        "import_id": spec.import_id_val,
        "run_id": spec.run_id,
        "stage_suffix": spec.stage_suffix,
        "schema": schema,
        "test_mode": spec.is_test_mode,
        "model_version": pq.PROVIDER_QUALITY_MODEL_VERSION,
        "sources": source_specs_by_dataset,
        "local_paths": local_paths_by_dataset,
        "degraded_sources": degraded_sources,
        "chunks": chunks,
        "total_chunks": len(chunks),
        "total_rows": 0,
        "year": max(year_window) if year_window else pq.PROVIDER_QUALITY_MIN_YEAR,
        "published_years": [max(year_window)] if spec.is_test_mode and year_window else list(year_window),
        "created_at": datetime.datetime.now(datetime.UTC).replace(tzinfo=None).isoformat(),
        "work_dir": str(work_dir),
    }


async def _write_manifest_and_enqueue_finalize(
    redis: Any,
    spec: _StartRunSpec,
    schema: str,
    work_dir: Path,
    run_manifest_map: dict[str, Any],
) -> Path:
    """Persist the start manifest, cache its path in Redis, and enqueue finalization."""
    pq = provider_quality_facade()
    manifest_path = pq._manifest_path(work_dir)
    pq._write_manifest(manifest_path, run_manifest_map)
    if hasattr(redis, "set"):
        await redis.set(
            pq._state_key(spec.run_id, "manifest_path"),
            str(manifest_path),
            ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS,
        )
    await redis.enqueue_job(
        "provider_quality_finalize",
        {
            "import_id": spec.import_id_val,
            "run_id": spec.run_id,
            "stage_suffix": spec.stage_suffix,
            "schema": schema,
            "manifest_path": str(manifest_path),
            "test_mode": spec.is_test_mode,
        },
        _queue_name=pq.PROVIDER_QUALITY_FINISH_QUEUE_NAME,
        _job_id=f"provider_quality_finalize_{spec.run_id}",
    )
    return manifest_path


async def _mark_start_chunks_queued(spec: _StartRunSpec, total_chunks: int) -> None:
    """Update control-run progress once all start chunks and finalization are queued."""
    pq = provider_quality_facade()
    await pq.mark_control_run(
        spec.run_id,
        status="running",
        phase_detail="provider-quality chunks queued",
        progress_message="chunks queued",
        metrics={"total_chunks": total_chunks, "stage_suffix": spec.stage_suffix},
        progress={
            "unit": "chunks",
            "total": total_chunks,
            "done": 0,
            "pct": 0,
            "message": "chunks queued",
            "phase": "provider-quality chunks queued",
        },
    )


async def provider_quality_start(ctx: Any, task: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
    """Prepare a provider-quality run and enqueue its source chunks."""
    pq = provider_quality_facade()
    spec = _parse_start_run_spec(task)
    redis = ctx.get("redis")
    if redis is None:
        raise RuntimeError("ARQ redis context is unavailable for provider quality start job.")
    label = (
        "provider-quality enqueue+split "
        f"(test_mode={spec.is_test_mode}, import_id={spec.import_id_val}, "
        f"run_id={spec.run_id}, stage={spec.stage_suffix})"
    )
    total_start = pq._step_start(label)
    await pq.mark_control_run(
        spec.run_id,
        status="running",
        phase_detail="provider-quality split running",
        progress_message="splitting source files",
    )
    async with pq.control_run_failure_guard(spec.run_id, "provider-quality start failed"):
        await pq.ensure_database(spec.is_test_mode)
        step_started_at = pq._step_start("prepare staging tables")
        _classes, schema = await pq._prepare_tables(spec.stage_suffix, spec.is_test_mode)
        pq._step_end("prepare staging tables", step_started_at)
        step_started_at = pq._step_start("resolve provider quality sources")
        source_specs_by_dataset = (
            await pq._resolve_sources_async(
                test_mode=spec.is_test_mode, source_overrides=spec.source_overrides_by_dataset
            )
            if spec.source_overrides_by_dataset
            else await pq._resolve_sources_async(test_mode=spec.is_test_mode)
        )
        pq._step_end("resolve provider quality sources", step_started_at)
        work_dir = pq._run_dir(spec.import_id_val, spec.run_id)
        chunks, local_paths_by_dataset, degraded_sources = await _stream_sources_and_enqueue(
            redis, spec, schema, work_dir, source_specs_by_dataset
        )
        run_manifest_map = _build_start_run_manifest(
            spec, schema, work_dir, source_specs_by_dataset, local_paths_by_dataset, degraded_sources, chunks
        )
        manifest_path = await _write_manifest_and_enqueue_finalize(redis, spec, schema, work_dir, run_manifest_map)
    pq._step_end(label, total_start)
    await _mark_start_chunks_queued(spec, len(chunks))
    return {
        "ok": True,
        "queued": True,
        "import_id": spec.import_id_val,
        "run_id": spec.run_id,
        "stage_suffix": spec.stage_suffix,
        "total_chunks": len(chunks),
        "manifest_path": str(manifest_path),
    }


async def _load_raw_qpp_chunk_attempt(
    chunk_path: str,
    chunk_id: str,
    raw_table: str,
    schema: str,
    year: int,
    test_mode: bool,
    *,
    test_row_limit: int | None = None,
) -> None:
    """Append a QPP chunk under an attempt token and atomically replace prior rows for chunk_id."""
    pq = provider_quality_facade()
    attempt_chunk_id = f"__attempt:{pq.secrets.token_hex(8)}:{chunk_id}"[:128]
    stale_attempt_pattern = f"__attempt:%:{chunk_id}"
    raw_cls = pq._qpp_raw_stage_model(raw_table, schema)
    row_limit_kwargs = {"test_row_limit": test_row_limit} if test_row_limit is not None else {}
    try:
        await pq._load_qpp_rows(
            chunk_path,
            raw_cls,
            year,
            test_mode=test_mode,
            is_raw_append=True,
            chunk_id=attempt_chunk_id,
            **row_limit_kwargs,
        )
        async with pq.db.transaction():
            await pq.db.status(
                f"DELETE FROM {schema}.{raw_table} "
                f"WHERE chunk_id = :chunk_id "
                f"OR (chunk_id LIKE :stale_pattern AND chunk_id <> :attempt_id)",
                chunk_id=chunk_id,
                stale_pattern=stale_attempt_pattern,
                attempt_id=attempt_chunk_id,
            )
            await pq.db.status(
                f"UPDATE {schema}.{raw_table} SET chunk_id = :chunk_id WHERE chunk_id = :attempt_id",
                chunk_id=chunk_id,
                attempt_id=attempt_chunk_id,
            )
    except Exception:
        await pq.db.status(
            f"DELETE FROM {schema}.{raw_table} WHERE chunk_id = :attempt_id", attempt_id=attempt_chunk_id
        )
        raise


@dataclass(frozen=True)
class _QualityChunkLoadRequest:
    """Validated parameters for loading one provider-quality source chunk into staging."""

    dataset_key: str
    chunk_id: str
    chunk_path: str
    classes: dict[str, Any]
    schema: str
    year: int
    test_mode: bool
    release_year: int | None
    test_row_limit: int | None = None


async def _load_quality_chunk_into_stage(request: _QualityChunkLoadRequest) -> None:
    """Dispatch one provider-quality source chunk into its target staging table."""
    pq = provider_quality_facade()
    row_limit_by_name = {"test_row_limit": request.test_row_limit} if request.test_row_limit is not None else {}
    if request.dataset_key == "qpp_provider":
        qpp_stage_model = request.classes["PricingQppProvider"]
        raw_table = pq._provider_quality_qpp_raw_table(request.classes)
        is_staged_qpp = getattr(qpp_stage_model, "__tablename__", "").startswith("pricing_qpp_provider_")
        if is_staged_qpp and await pq._is_table_available(request.schema, raw_table):
            await _load_raw_qpp_chunk_attempt(
                request.chunk_path,
                request.chunk_id,
                raw_table,
                request.schema,
                request.year,
                request.test_mode,
                **row_limit_by_name,
            )
        else:
            await pq._load_qpp_rows(
                request.chunk_path,
                qpp_stage_model,
                request.year,
                test_mode=request.test_mode,
                **row_limit_by_name,
            )
    elif request.dataset_key == "svi_zcta":
        if request.release_year is not None:
            await pq._load_svi_rows(
                request.chunk_path,
                request.classes["PricingSviZcta"],
                request.year,
                test_mode=request.test_mode,
                release_year=request.release_year,
                **row_limit_by_name,
            )
        else:
            await pq._load_svi_rows(
                request.chunk_path,
                request.classes["PricingSviZcta"],
                request.year,
                test_mode=request.test_mode,
                **row_limit_by_name,
            )
    elif request.dataset_key in pq.V50_DATASET_KEYS:
        await pq.load_v50_chunk_into_stage(
            dataset_key=request.dataset_key,
            chunk_id=request.chunk_id,
            chunk_path=request.chunk_path,
            classes=request.classes,
            schema=request.schema,
            year=request.year,
            test_mode=request.test_mode,
            **row_limit_by_name,
        )
    else:
        raise RuntimeError(f"Unsupported dataset_key for chunk processing: {request.dataset_key}")


def _parse_chunk_test_row_limit(task_map: dict[str, Any], *, is_test_mode: bool) -> int | None:
    """Validate optional per-chunk test_row_limit override and reject it outside test mode."""
    raw_test_row_limit = task_map.get("test_row_limit")
    if raw_test_row_limit is None:
        return None
    if not is_test_mode:
        raise ValueError("Provider quality chunk override 'test_row_limit' requires test_mode=True.")
    pq = provider_quality_facade()
    return int(pq._parse_positive_test_cap(raw_test_row_limit, field_name="test_row_limit", minimum=10))


async def provider_quality_process_chunk(
    ctx: Any, task: dict[str, Any] | None = None, **_kwargs: Any
) -> dict[str, Any]:
    """Load one provider-quality source chunk into staging tables."""
    pq = provider_quality_facade()
    task_map = task or {}
    dataset_key = str(task_map.get("dataset_key") or "")
    chunk_id = str(task_map.get("chunk_id") or "")
    chunk_path = str(task_map.get("chunk_path") or "")
    if not dataset_key or not chunk_id or not chunk_path:
        raise RuntimeError("Chunk payload is missing required fields: dataset_key/chunk_id/chunk_path.")
    if not Path(chunk_path).exists():
        raise RuntimeError(f"Chunk file does not exist: {chunk_path}")

    import_id_val = pq._normalize_import_id(task_map.get("import_id"))
    run_id = str(task_map.get("run_id") or "")
    is_test_mode = bool(task_map.get("test_mode", False))
    test_row_limit = _parse_chunk_test_row_limit(task_map, is_test_mode=is_test_mode)
    stage_suffix = str(task_map.get("stage_suffix") or pq._build_stage_suffix(import_id_val, run_id))
    schema = str(task_map.get("schema") or pq.get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", is_test_mode))
    year = max(pq._safe_int(task_map.get("reporting_year"), pq.PROVIDER_QUALITY_MIN_YEAR), 2013)

    await pq.ensure_database(is_test_mode)
    classes = pq._staging_classes(stage_suffix, schema)
    await pq._load_quality_chunk_into_stage(
        _QualityChunkLoadRequest(
            dataset_key=dataset_key,
            chunk_id=chunk_id,
            chunk_path=chunk_path,
            classes=classes,
            schema=schema,
            year=year,
            test_mode=is_test_mode,
            release_year=pq._to_int(task_map.get("release_year")),
            test_row_limit=test_row_limit,
        )
    )
    redis = ctx.get("redis")
    if redis is not None and run_id:
        await pq._mark_chunk_done_with_retry(redis, run_id, chunk_id)
        total_chunks, done_chunks = await pq._get_run_progress(redis, run_id, 0)
        pq.enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="running",
            phase="provider-quality chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"processed {done_chunks}/{total_chunks} chunks",
        )
    return {"ok": True, "chunk_id": chunk_id, "dataset_key": dataset_key}
