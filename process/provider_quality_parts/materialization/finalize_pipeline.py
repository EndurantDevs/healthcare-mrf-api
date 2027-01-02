# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Finalization locks, stage validation, atomic publication, and run cleanup."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from typing import Any

from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)


async def _acquire_finalize_locks_or_retry(
    redis: Any,
    run_id: str,
    expected_chunks: int,
    global_lock_owner: str,
) -> tuple[bool, int, int, float | None]:
    """Wait for chunk completion and acquire per-run and global finalize locks, or raise Retry."""
    if redis is None or not run_id:
        return False, expected_chunks, expected_chunks, None
    pq = provider_quality_facade()
    if await redis.get(pq._state_key(run_id, "finalized")):
        return True, 0, 0, None
    total_chunks, done_chunks = await pq._get_run_progress(redis, run_id, expected_chunks)
    if done_chunks < total_chunks:
        pq.enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="running",
            phase="provider-quality chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"waiting for chunks {done_chunks}/{total_chunks}",
        )
        print(f"[finalize] waiting for chunks: done={done_chunks}/{total_chunks} run_id={run_id}", flush=True)
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    if not await pq._has_finalize_lock(redis, run_id):
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    lock_started_at = pq.asyncio.get_running_loop().time()
    if not await pq._has_global_finalize_lock(redis, global_lock_owner):
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    return False, total_chunks, done_chunks, lock_started_at


@dataclass(frozen=True)
class _FinalizeExecutionContext:
    """Immutable run parameters passed into finalize materialization and publication."""

    classes: dict[str, Any]
    schema: str
    run_id: str
    import_id_val: str
    stage_suffix: str
    is_test_mode: bool
    manifest: dict[str, Any]
    is_degraded_run: bool
    is_test_or_degraded: bool
    total_chunks: int
    done_chunks: int


@dataclass(frozen=True)
class _FinalizeOutcome:
    """Result of executing finalize materialization and optional live publication."""

    is_published: bool


@dataclass(frozen=True)
class _FinalizeInputs:
    """Resolved and identity-verified inputs for one provider_quality_finalize invocation."""

    import_id_val: str
    run_id: str
    stage_suffix: str
    schema: str
    is_test_mode: bool
    manifest: dict[str, Any]
    expected_chunks: int
    is_degraded_run: bool
    is_test_or_degraded: bool


def _validate_manifest_identity(
    manifest: dict[str, Any],
    *,
    run_id: str,
    stage_suffix: str,
    context: str,
) -> None:
    """Require manifest run_id and stage_suffix to be non-empty exact matches without padding."""
    expected_stage = stage_suffix if isinstance(stage_suffix, str) else ""
    manifest_stage_raw = manifest.get("stage_suffix")
    manifest_stage = manifest_stage_raw if isinstance(manifest_stage_raw, str) else ""
    if (
        not manifest_stage.strip()
        or not expected_stage.strip()
        or manifest_stage != manifest_stage.strip()
        or manifest_stage != expected_stage
    ):
        raise RuntimeError(f"Manifest stage_suffix {manifest_stage!r} does not match {expected_stage!r} {context}.")
    expected_run_id = run_id if isinstance(run_id, str) else ""
    manifest_run_id_raw = manifest.get("run_id")
    manifest_run_id = manifest_run_id_raw if isinstance(manifest_run_id_raw, str) else ""
    if (
        not manifest_run_id.strip()
        or not expected_run_id.strip()
        or manifest_run_id != manifest_run_id.strip()
        or manifest_run_id != expected_run_id
    ):
        raise RuntimeError(f"Manifest run_id {manifest_run_id!r} does not match {expected_run_id!r} {context}.")


def _validate_optional_manifest_identity(exec_ctx: _FinalizeExecutionContext, context: str) -> None:
    """Validate manifest identity when present, even on test or degraded runs."""
    if exec_ctx.manifest:
        _validate_manifest_identity(
            exec_ctx.manifest,
            run_id=exec_ctx.run_id,
            stage_suffix=exec_ctx.stage_suffix,
            context=context,
        )


def _validate_sharded_finalize_preconditions(exec_ctx: _FinalizeExecutionContext) -> None:
    """Validate finalized manifest identity and chunk completion before sharded phase checkpoints."""
    pq = provider_quality_facade()
    _validate_optional_manifest_identity(exec_ctx, "before sharded materialization")
    if exec_ctx.is_test_or_degraded:
        return
    if not exec_ctx.manifest:
        raise RuntimeError(
            "Missing finalized provider-quality run manifest before sharded materialization; "
            "refusing to checkpoint incomplete stage."
        )
    manifest_chunks = pq._safe_int(exec_ctx.manifest.get("total_chunks"), 0)
    required_chunks = max(exec_ctx.total_chunks, manifest_chunks)
    if required_chunks > 0 and exec_ctx.done_chunks < required_chunks:
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)


async def _run_finalize_materialization(
    redis: Any,
    exec_ctx: _FinalizeExecutionContext,
    staged_years: tuple[int, ...],
) -> None:
    """Dispatch sharded or unsharded materialization for finalize stage preparation."""
    pq = provider_quality_facade()
    use_sharded = (
        pq.PROVIDER_QUALITY_COHORT_ENABLED
        and pq.PROVIDER_QUALITY_MATERIALIZE_SHARDED_ENABLED
        and pq._cohort_models_present(exec_ctx.classes)
    )
    if use_sharded:
        if redis is None or not exec_ctx.run_id:
            raise RuntimeError("Sharded provider-quality materialization requires redis and run_id.")
        pq._validate_sharded_finalize_preconditions(exec_ctx)
        await pq._materialize_quality_rows_sharded(
            redis,
            classes=exec_ctx.classes,
            schema=exec_ctx.schema,
            run_id=exec_ctx.run_id,
            stage_suffix=exec_ctx.stage_suffix,
            test_mode=exec_ctx.is_test_mode,
            manifest=exec_ctx.manifest,
        )
    else:
        await pq._materialize_quality_rows(
            exec_ctx.classes, exec_ctx.schema, exec_ctx.run_id, reporting_years=staged_years
        )


async def _materialize_and_prepare_finalize_stage(redis: Any, exec_ctx: _FinalizeExecutionContext) -> tuple[int, ...]:
    """Materialize staged provider-quality tables, preserve prior years if enabled, and build indexes."""
    pq = provider_quality_facade()
    _validate_optional_manifest_identity(exec_ctx, "before materialization")
    staged_years = pq._materialize_reporting_years(exec_ctx.manifest)
    if redis is not None and exec_ctx.run_id:
        await pq.mark_control_run(
            exec_ctx.run_id,
            status="finalizing",
            phase_detail="provider-quality finalizing",
            progress_message="finalizing",
            progress={
                "unit": "chunks",
                "total": exec_ctx.total_chunks,
                "done": exec_ctx.done_chunks,
                "pct": 99,
                "message": "finalizing",
                "phase": "provider-quality finalizing",
            },
        )
    step_started_at = pq._step_start("materialize provider quality rows")
    await _run_finalize_materialization(redis, exec_ctx, staged_years)
    pq._step_end("materialize provider quality rows", step_started_at)
    if pq.PROVIDER_QUALITY_PRESERVE_PRIOR_YEARS and not exec_ctx.is_test_or_degraded and exec_ctx.classes:
        step_started_at = pq._step_start("preserve prior serving years in staging")
        is_cohort_run = bool(pq.PROVIDER_QUALITY_COHORT_ENABLED and pq._cohort_models_present(exec_ctx.classes))
        await pq._preserve_prior_years_in_stage(
            exec_ctx.classes,
            exec_ctx.schema,
            staged_years,
            target_model_version=pq.PROVIDER_QUALITY_MODEL_VERSION if is_cohort_run else "v2.0_legacy",
        )
        pq._step_end("preserve prior serving years in staging", step_started_at)
    if pq.PROVIDER_QUALITY_DEFER_STAGE_INDEXES:
        step_started_at = pq._step_start("build provider quality staging indexes")
        await pq._build_staging_indexes(exec_ctx.classes, exec_ctx.schema)
        pq._step_end("build provider quality staging indexes", step_started_at)
    return staged_years


async def _assert_stage_table_covers_years(
    schema: str,
    model_cls: Any,
    staged_years: tuple[int, ...],
    label: str,
) -> None:
    """Require at least one staged row per target reporting year in a source table."""
    if model_cls is None or not staged_years:
        return
    pq = provider_quality_facade()
    year_list_sql = ", ".join(str(int(year)) for year in staged_years)
    year_rows = await pq.db.all(
        f"SELECT year, COUNT(*) AS cnt FROM {schema}.{model_cls.__tablename__} "
        f"WHERE year IN ({year_list_sql}) GROUP BY year"
    )
    covered_years = {
        int(year_val)
        for row_entry in year_rows
        if (year_val := pq._row_value(row_entry, "year")) is not None
        and pq._safe_int(pq._row_value(row_entry, "cnt"), 0) > 0
    }
    missing_years = [year for year in staged_years if year not in covered_years]
    if missing_years:
        raise RuntimeError(f"Staged {label} source rows missing target years {missing_years}; refusing publish.")


async def _validate_stage_source_coverage(
    exec_ctx: _FinalizeExecutionContext,
    stage_counts_by_metric: dict[str, int],
    staged_years: tuple[int, ...],
) -> None:
    """Verify QPP and SVI staging tables cover every target reporting year before live swap."""
    raw_sources = exec_ctx.manifest.get("sources")
    sources_by_key: dict[str, Any] = raw_sources if isinstance(raw_sources, dict) else {}
    qpp_specs = sources_by_key.get("qpp_provider")
    if not isinstance(qpp_specs, list) or not qpp_specs or int(stage_counts_by_metric.get("qpp_rows") or 0) <= 0:
        raise RuntimeError("Staged QPP source table or manifest QPP provenance is empty; refusing publish.")
    svi_specs = sources_by_key.get("svi_zcta")
    if not isinstance(svi_specs, list) or not svi_specs or int(stage_counts_by_metric.get("svi_rows") or 0) <= 0:
        raise RuntimeError("Staged SVI source table or manifest SVI provenance is empty; refusing publish.")
    await _assert_stage_table_covers_years(
        exec_ctx.schema, exec_ctx.classes.get("PricingQppProvider"), staged_years, "QPP"
    )
    await _assert_stage_table_covers_years(exec_ctx.schema, exec_ctx.classes.get("PricingSviZcta"), staged_years, "SVI")


async def _validate_stage_ready_for_publish(
    exec_ctx: _FinalizeExecutionContext,
    stage_counts_by_metric: dict[str, int] | None,
    staged_years: tuple[int, ...],
) -> None:
    """Reject missing manifests, empty/unavailable candidates, or incomplete chunks before swap."""
    pq = provider_quality_facade()
    live_schema = pq.get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", False)
    if (exec_ctx.is_test_mode or bool(exec_ctx.manifest.get("test_mode"))) and exec_ctx.schema == live_schema:
        raise RuntimeError(f"Refusing to publish test-mode provider-quality run into live schema {live_schema!r}.")
    if not exec_ctx.manifest:
        raise RuntimeError("Missing provider-quality run manifest; refusing to publish without provenance.")
    _validate_manifest_identity(
        exec_ctx.manifest,
        run_id=exec_ctx.run_id,
        stage_suffix=exec_ctx.stage_suffix,
        context="before publish",
    )
    manifest_chunks = pq._safe_int(exec_ctx.manifest.get("total_chunks"), 0)
    required_chunks = max(exec_ctx.total_chunks, manifest_chunks)
    if required_chunks > 0 and exec_ctx.done_chunks < required_chunks:
        raise RuntimeError(
            f"Incomplete provider-quality chunks ({exec_ctx.done_chunks}/{required_chunks}); refusing publish."
        )
    if stage_counts_by_metric is None:
        return
    if not staged_years:
        raise RuntimeError("Provider-quality run manifest has no target years; refusing publish.")
    for metric_key in ("score_rows", "measure_rows", "domain_rows"):
        if int(stage_counts_by_metric.get(metric_key) or 0) <= 0:
            raise RuntimeError(f"Staged provider quality {metric_key} is empty; refusing to replace live tables.")
    await _validate_stage_source_coverage(exec_ctx, stage_counts_by_metric, staged_years)
    score_model = exec_ctx.classes.get("PricingProviderQualityScore")
    if score_model is None:
        return
    year_list_sql = ", ".join(str(int(year)) for year in staged_years)
    year_rows = await pq.db.all(
        f"SELECT year, COUNT(*) AS cnt FROM {exec_ctx.schema}.{score_model.__tablename__} "
        f"WHERE year IN ({year_list_sql}) AND score_0_100 IS NOT NULL "
        f"AND COALESCE(score_method, 'direct') <> 'unavailable' GROUP BY year"
    )
    covered_years = {
        int(year_val)
        for row_entry in year_rows
        if (year_val := pq._row_value(row_entry, "year")) is not None
        and pq._safe_int(pq._row_value(row_entry, "cnt"), 0) > 0
    }
    missing_years = [year for year in staged_years if year not in covered_years]
    if missing_years:
        raise RuntimeError(f"Staged provider quality scores missing target years {missing_years}; refusing publish.")


async def _load_published_stage_counts(redis: Any, run_id: str) -> tuple[bool, dict[str, int] | None]:
    """Return whether this run already committed its table swap plus cached stage row counts."""
    if redis is None or not run_id or not hasattr(redis, "get"):
        return False, None
    pq = provider_quality_facade()
    if not await redis.get(pq._state_key(run_id, "published")):
        return False, None
    raw_counts = pq._decode_redis_str(await redis.get(pq._state_key(run_id, "published_counts"))).strip()
    if not raw_counts:
        return True, None
    try:
        parsed_counts = json.loads(raw_counts)
    except ValueError:
        return True, None
    if not isinstance(parsed_counts, dict):
        return True, None
    return True, {str(metric_key): pq._safe_int(metric_val, 0) for metric_key, metric_val in parsed_counts.items()}


async def _record_published_state(
    redis: Any,
    run_id: str,
    stage_counts_by_metric: dict[str, int] | None,
) -> None:
    """Persist post-swap marker so retries after a metadata write failure skip re-swapping."""
    if redis is None or not run_id or not hasattr(redis, "set"):
        return
    pq = provider_quality_facade()
    await redis.set(pq._state_key(run_id, "published"), "1", ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    if stage_counts_by_metric is not None:
        await redis.set(
            pq._state_key(run_id, "published_counts"),
            json.dumps(stage_counts_by_metric, sort_keys=True),
            ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS,
        )


async def _materialize_and_publish_stage(
    redis: Any,
    exec_ctx: _FinalizeExecutionContext,
) -> tuple[bool, str, dict[str, int] | None]:
    """Materialize staged tables and atomically swap them unless already published on an earlier attempt."""
    pq = provider_quality_facade()
    logger = facade_logger()
    is_already_published, recovered_counts = await _load_published_stage_counts(redis, exec_ctx.run_id)
    if is_already_published:
        logger.info("Recovering post-swap metadata finalization for already-published run_id=%s", exec_ctx.run_id)
        return True, "published", recovered_counts
    staged_years = await pq._materialize_and_prepare_finalize_stage(redis, exec_ctx)
    stage_counts_by_metric = (
        await pq._collect_stage_row_counts(exec_ctx.classes, exec_ctx.schema, staged_years)
        if exec_ctx.classes and "PricingQppProvider" in exec_ctx.classes
        else None
    )
    if exec_ctx.is_test_or_degraded:
        logger.warning(
            "Skipping live table publish for test/degraded run run_id=%s test_mode=%s degraded=%s",
            exec_ctx.run_id,
            exec_ctx.is_test_mode,
            exec_ctx.is_degraded_run,
        )
        run_status = "degraded_test" if exec_ctx.is_degraded_run else "test_staged"
        return False, run_status, stage_counts_by_metric
    await pq._validate_stage_ready_for_publish(exec_ctx, stage_counts_by_metric, staged_years)
    step_started_at = pq._step_start("publish provider quality staging -> final")
    await pq._publish_by_table_rename(exec_ctx.classes, exec_ctx.schema)
    pq._step_end("publish provider quality staging -> final", step_started_at)
    await _record_published_state(redis, exec_ctx.run_id, stage_counts_by_metric)
    return True, "published", stage_counts_by_metric


async def _execute_finalize_body(redis: Any, exec_ctx: _FinalizeExecutionContext) -> _FinalizeOutcome:
    """Materialize staged tables, publish non-degraded runs, and record run metadata."""
    pq = provider_quality_facade()
    is_published, run_status, stage_counts_by_metric = await _materialize_and_publish_stage(redis, exec_ctx)

    is_cohort_run = bool(pq.PROVIDER_QUALITY_COHORT_ENABLED and pq._cohort_models_present(exec_ctx.classes))
    effective_manifest = (
        exec_ctx.manifest
        if is_cohort_run or not exec_ctx.manifest
        else {**exec_ctx.manifest, "model_version": "v2.0_legacy"}
    )
    step_started_at = pq._step_start("write provider quality run metadata")
    if stage_counts_by_metric is not None:
        await pq._insert_run_metadata(
            exec_ctx.schema,
            exec_ctx.run_id,
            exec_ctx.import_id_val,
            effective_manifest,
            status=run_status,
            row_counts_by_metric=stage_counts_by_metric,
        )
    else:
        await pq._insert_run_metadata(
            exec_ctx.schema, exec_ctx.run_id, exec_ctx.import_id_val, effective_manifest, status=run_status
        )
    pq._step_end("write provider quality run metadata", step_started_at)
    await pq._cleanup_temp_tables(exec_ctx.classes, exec_ctx.schema)
    if redis is not None and exec_ctx.run_id:
        await redis.set(pq._state_key(exec_ctx.run_id, "finalized"), "1", ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        await redis.expire(pq._state_key(exec_ctx.run_id, "finalized"), pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    return _FinalizeOutcome(is_published=is_published)


async def _validate_finalize_manifest_or_fail(
    manifest: dict[str, Any],
    *,
    run_id: str,
    import_id_val: str,
    stage_suffix: str,
) -> None:
    """Validate manifest identity before honoring manifest flags or locks; mark run failed on mismatch."""
    if not manifest:
        return
    pq = provider_quality_facade()
    try:
        _validate_manifest_identity(
            manifest,
            run_id=run_id,
            stage_suffix=stage_suffix,
            context="before finalization",
        )
    except Exception as exc:
        facade_logger().exception(
            "provider quality finalize manifest rejected run_id=%s import_id=%s", run_id, import_id_val
        )
        await pq._mark_provider_quality_finalize_failed(run_id, exc)
        raise


async def _resolve_finalize_inputs(redis: Any, task_map: dict[str, Any], import_id_val: str) -> _FinalizeInputs:
    """Load the run manifest from task or Redis, backfill identity fields, and verify identity."""
    pq = provider_quality_facade()
    run_id = str(task_map.get("run_id") or "")
    is_test_mode = bool(task_map.get("test_mode", False))
    manifest_path = str(task_map.get("manifest_path") or "")
    schema = str(task_map.get("schema") or pq.get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", is_test_mode))
    stage_suffix = str(task_map.get("stage_suffix") or "")
    if not manifest_path and redis is not None and run_id and hasattr(redis, "get"):
        manifest_path = pq._decode_redis_str(await redis.get(pq._state_key(run_id, "manifest_path"))).strip()
    manifest = pq._read_manifest(manifest_path) if manifest_path else {}
    if not run_id:
        run_id = str(manifest.get("run_id") or "")
    if not stage_suffix:
        stage_suffix = str(manifest.get("stage_suffix") or pq._build_stage_suffix(import_id_val, run_id))
    await _validate_finalize_manifest_or_fail(
        manifest,
        run_id=run_id,
        import_id_val=import_id_val,
        stage_suffix=stage_suffix,
    )
    expected_chunks = pq._safe_int(manifest.get("total_chunks"), pq._safe_int(task_map.get("total_chunks"), 0))
    is_degraded_run = bool(manifest.get("degraded_sources"))
    is_test_or_degraded = bool(is_test_mode or manifest.get("test_mode") or is_degraded_run)
    return _FinalizeInputs(
        import_id_val=import_id_val,
        run_id=run_id,
        stage_suffix=stage_suffix,
        schema=schema,
        is_test_mode=is_test_mode,
        manifest=manifest,
        expected_chunks=expected_chunks,
        is_degraded_run=is_degraded_run,
        is_test_or_degraded=is_test_or_degraded,
    )


async def _run_finalize_under_lock(
    redis: Any,
    inputs: _FinalizeInputs,
    total_chunks: int,
    done_chunks: int,
    lock_started_at: float | None,
    global_lock_owner: str,
) -> _FinalizeOutcome:
    """Execute finalize body under the renewed global lock and release lock safely on exit."""
    pq = provider_quality_facade()
    has_global_lock = lock_started_at is not None
    try:
        classes = pq._staging_classes(inputs.stage_suffix, inputs.schema)
        async with pq._maintain_global_finalize_lock(redis, global_lock_owner, lease_started_at=lock_started_at):
            return await pq._execute_finalize_body(
                redis,
                _FinalizeExecutionContext(
                    classes=classes,
                    schema=inputs.schema,
                    run_id=inputs.run_id,
                    import_id_val=inputs.import_id_val,
                    stage_suffix=inputs.stage_suffix,
                    is_test_mode=inputs.is_test_mode,
                    manifest=inputs.manifest,
                    is_degraded_run=inputs.is_degraded_run,
                    is_test_or_degraded=inputs.is_test_or_degraded,
                    total_chunks=total_chunks,
                    done_chunks=done_chunks,
                ),
            )
    except pq.Retry:
        raise
    except Exception as exc:
        facade_logger().exception(
            "provider quality finalize failed run_id=%s import_id=%s", inputs.run_id, inputs.import_id_val
        )
        await pq._mark_provider_quality_finalize_failed(inputs.run_id, exc)
        raise
    finally:
        if redis is not None and inputs.run_id and has_global_lock:
            await pq._release_global_finalize_lock_safely(redis, global_lock_owner)


def _cleanup_finalize_workdir(manifest: dict[str, Any]) -> None:
    """Remove the run scratch directory after finalization unless retention is enabled."""
    pq = provider_quality_facade()
    if manifest and not pq.PROVIDER_QUALITY_KEEP_WORKDIR:
        removable_work_dir = pq._validated_removable_work_dir(manifest.get("work_dir"))
        if removable_work_dir is not None:
            shutil.rmtree(removable_work_dir, ignore_errors=True)


async def provider_quality_finalize(ctx: Any, task: dict[str, Any] | None = None, **_kwargs: Any) -> dict[str, Any]:
    """Finalize, validate, and publish a provider-quality run."""
    pq = provider_quality_facade()
    task_map = task or {}
    import_id_val = pq._normalize_import_id(task_map.get("import_id"))
    run_id = str(task_map.get("run_id") or "")
    is_test_mode = bool(task_map.get("test_mode", False))
    redis = ctx.get("redis")

    await pq.ensure_database(is_test_mode)
    if redis is not None and run_id and hasattr(redis, "get") and await redis.get(pq._state_key(run_id, "finalized")):
        return {"ok": True, "already_finalized": True, "run_id": run_id, "import_id": import_id_val}

    inputs = await _resolve_finalize_inputs(redis, task_map, import_id_val)
    global_lock_owner = f"provider_quality:{inputs.run_id}:{pq.secrets.token_hex(16)}"
    is_already_finalized, total_chunks, done_chunks, lock_started_at = await pq._acquire_finalize_locks_or_retry(
        redis, inputs.run_id, inputs.expected_chunks, global_lock_owner
    )
    if is_already_finalized:
        return {"ok": True, "already_finalized": True, "run_id": inputs.run_id, "import_id": inputs.import_id_val}

    finalize_outcome = await _run_finalize_under_lock(
        redis, inputs, total_chunks, done_chunks, lock_started_at, global_lock_owner
    )
    _cleanup_finalize_workdir(inputs.manifest)
    facade_logger().info(
        "provider quality import finalized: test_mode=%s published=%s import_id=%s run_id=%s",
        inputs.is_test_mode,
        finalize_outcome.is_published,
        inputs.import_id_val,
        inputs.run_id,
    )
    await pq.mark_control_run(
        inputs.run_id,
        status="succeeded",
        phase_detail="provider-quality finalized",
        progress_message="succeeded",
        metrics={
            "stage_suffix": inputs.stage_suffix,
            "schema": inputs.schema,
            "published": finalize_outcome.is_published,
        },
    )
    return {
        "ok": True,
        "published": finalize_outcome.is_published,
        "import_id": inputs.import_id_val,
        "run_id": inputs.run_id,
        "stage_suffix": inputs.stage_suffix,
        "schema": inputs.schema,
    }
