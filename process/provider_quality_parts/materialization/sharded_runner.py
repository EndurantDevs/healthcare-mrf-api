# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable sharded materialization state machine and NPI range planning."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)


async def _compute_npi_shard_ranges(
    schema: str,
    feature_table: str,
    years: tuple[int, ...],
    shard_count: int,
) -> dict[int, list[tuple[int, int]]]:
    """Compute disjoint contiguous NPI ranges per year for O(N/K) PK range scans."""
    pq = provider_quality_facade()
    if shard_count <= 1 or not await pq._is_table_available(schema, feature_table):
        return {}
    ranges_by_year: dict[int, list[tuple[int, int]]] = {}
    fractions_sql = ", ".join(f"{idx / shard_count:.8f}" for idx in range(1, shard_count))
    for year in years:
        try:
            bounds_rows = await pq.db.all(
                f"""
                SELECT
                    MIN(npi)::bigint AS min_npi,
                    MAX(npi)::bigint AS max_npi,
                    PERCENTILE_DISC(ARRAY[{fractions_sql}]::float8[]) WITHIN GROUP (ORDER BY npi) AS cuts
                FROM {schema}.{feature_table}
                WHERE year = :year
                """,
                year=year,
            )
        except Exception as exc:
            facade_logger().warning(
                "provider quality NPI shard range probe failed year=%s error=%s", year, type(exc).__name__
            )
            continue
        if not bounds_rows:
            continue
        first_bound = bounds_rows[0]
        min_npi = pq._row_value(first_bound, "min_npi")
        max_npi = pq._row_value(first_bound, "max_npi")
        if min_npi is None or max_npi is None:
            continue
        raw_cuts = list(pq._row_value(first_bound, "cuts") or [])
        boundaries = [int(min_npi)]
        for cut in raw_cuts:
            if cut is not None:
                boundaries.append(max(int(cut), boundaries[-1]))
        while len(boundaries) < shard_count:
            boundaries.append(int(max_npi) + 1)
        boundaries.append(int(max_npi) + 1)
        ranges_by_year[year] = [(boundaries[idx], boundaries[idx + 1]) for idx in range(shard_count)]
    return ranges_by_year


@dataclass(frozen=True)
class _ShardEnqueueSpec:
    """Parameters for scheduling sharded materialization jobs with optional NPI bounds."""

    run_id: str
    phase: str
    years: tuple[int, ...]
    shard_count: int
    stage_suffix: str
    schema: str
    is_test_mode: bool
    npi_ranges_by_year: dict[int, list[tuple[int, int]]] | None = None


@dataclass(frozen=True)
class _ShardedRunState:
    """Shared context for one resumable sharded materialization pass."""

    classes: dict[str, Any]
    schema: str
    run_id: str
    stage_suffix: str
    is_test_mode: bool
    years: tuple[int, ...]
    context: dict[str, Any]


def _parse_persisted_phase_plan(
    raw_plan: Any, fallback_shard_count: int
) -> tuple[int, dict[int, list[tuple[int, int]]] | None]:
    """Decode a persisted Redis shard plan into (shard_count, year->ranges or None)."""
    pq = provider_quality_facade()
    plan_text = pq._decode_redis_str(raw_plan).strip()
    if not plan_text:
        return fallback_shard_count, None
    payload_by_key = json.loads(plan_text)
    persisted_count = max(pq._safe_int(payload_by_key.get("shard_count"), fallback_shard_count), 1)
    if payload_by_key.get("mode") != "range":
        return persisted_count, None
    raw_ranges_by_year = payload_by_key.get("ranges") or {}
    ranges_by_year = {
        int(year_key): [(int(bounds[0]), int(bounds[1])) for bounds in year_bounds]
        for year_key, year_bounds in raw_ranges_by_year.items()
    }
    return persisted_count, ranges_by_year


async def _resolve_persisted_phase_plan(
    redis: Any,
    spec: _ShardEnqueueSpec,
) -> tuple[int, dict[int, list[tuple[int, int]]] | None]:
    """Persist shard_count and partition mode once per phase so retries stay identical."""
    pq = provider_quality_facade()
    plan_key = pq._mat_phase_plan_key(spec.run_id, spec.phase)
    has_complete_ranges = bool(
        spec.npi_ranges_by_year
        and all(
            year in spec.npi_ranges_by_year and len(spec.npi_ranges_by_year[year]) == spec.shard_count
            for year in spec.years
        )
    )
    desired_plan = (
        {
            "mode": "range",
            "shard_count": spec.shard_count,
            "ranges": {str(year): [list(bounds) for bounds in spec.npi_ranges_by_year[year]] for year in spec.years},
        }
        if has_complete_ranges and spec.npi_ranges_by_year is not None
        else {"mode": "modulo", "shard_count": spec.shard_count}
    )
    if hasattr(redis, "get") and hasattr(redis, "set"):
        existing_raw = await redis.get(plan_key)
        if existing_raw:
            return _parse_persisted_phase_plan(existing_raw, spec.shard_count)
        try:
            await redis.set(plan_key, json.dumps(desired_plan), ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS, nx=True)
        except TypeError:
            await redis.set(plan_key, json.dumps(desired_plan), ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        stored_raw = await redis.get(plan_key)
        if stored_raw:
            return _parse_persisted_phase_plan(stored_raw, spec.shard_count)
    return spec.shard_count, (spec.npi_ranges_by_year if has_complete_ranges else None)


async def _resolve_persisted_phase_npi_ranges(
    redis: Any,
    spec: _ShardEnqueueSpec,
) -> dict[int, list[tuple[int, int]]] | None:
    """Return only the persisted NPI ranges from a phase partition plan."""
    _shard_count, ranges_by_year = await _resolve_persisted_phase_plan(redis, spec)
    return ranges_by_year


def _build_materialize_shard_tasks(
    spec: _ShardEnqueueSpec,
    effective_shard_count: int,
    persisted_ranges_by_year: dict[int, list[tuple[int, int]]] | None,
) -> list[dict[str, Any]]:
    """Construct the ordered shard task payloads for one sharded materialization phase."""
    shard_tasks: list[dict[str, Any]] = []
    for year in spec.years:
        year_ranges = (persisted_ranges_by_year or {}).get(year)
        for shard_id in range(effective_shard_count):
            shard_task_map: dict[str, Any] = {
                "run_id": spec.run_id,
                "stage_suffix": spec.stage_suffix,
                "schema": spec.schema,
                "test_mode": bool(spec.is_test_mode),
                "year": year,
                "shard_id": shard_id,
                "shard_count": effective_shard_count,
            }
            if year_ranges and shard_id < len(year_ranges):
                shard_task_map["npi_lower"] = year_ranges[shard_id][0]
                shard_task_map["npi_upper"] = year_ranges[shard_id][1]
            shard_tasks.append(shard_task_map)
    return shard_tasks


async def _dispatch_materialize_shard_tasks(
    redis: Any,
    spec: _ShardEnqueueSpec,
) -> int:
    """Persist the phase plan, initialize once, enqueue all shards, and publish phase metadata."""
    pq = provider_quality_facade()
    logger = facade_logger()
    job_name = {
        pq.MAT_PHASE_2_BUILD_LSH_SHARDED: "provider_quality_materialize_lsh_shard",
        pq.MAT_PHASE_5_BUILD_MEASURE_SHARDED: "provider_quality_materialize_measure_shard",
        pq.MAT_PHASE_6_BUILD_DOMAIN_SHARDED: "provider_quality_materialize_domain_shard",
        pq.MAT_PHASE_7_BUILD_SCORE_SHARDED: "provider_quality_materialize_score_shard",
    }[spec.phase]
    effective_shard_count, persisted_ranges_by_year = await pq._resolve_persisted_phase_plan(redis, spec)
    shard_tasks = pq._build_materialize_shard_tasks(spec, effective_shard_count, persisted_ranges_by_year)
    logger.info(
        "provider quality materialize enqueue run_id=%s phase=%s shards=%s years=%s job=%s",
        spec.run_id,
        spec.phase,
        len(shard_tasks),
        ",".join(str(year) for year in spec.years),
        job_name,
    )
    init_key = pq._state_key(spec.run_id, f"mat_init:{spec.phase}")
    is_first_init = True
    if hasattr(redis, "set"):
        try:
            is_first_init = bool(await redis.set(init_key, "1", ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS, nx=True))
        except TypeError:
            is_first_init = True
    if is_first_init:
        await redis.delete(
            pq._mat_phase_duration_key(spec.run_id, spec.phase), pq._mat_phase_done_set_key(spec.run_id, spec.phase)
        )
        await redis.set(pq._mat_done_key(spec.run_id), 0, ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
        await redis.set(pq._mat_failed_key(spec.run_id), 0, ex=pq.PROVIDER_QUALITY_REDIS_TTL_SECONDS)
    for shard_task_map in shard_tasks:
        year = pq._safe_int(shard_task_map.get("year"), pq.PROVIDER_QUALITY_MIN_YEAR)
        shard_id = pq._safe_int(shard_task_map.get("shard_id"), 0)
        await redis.enqueue_job(
            job_name,
            shard_task_map,
            _queue_name=pq.PROVIDER_QUALITY_MATERIALIZE_SHARD_QUEUE_NAME,
            _job_id=pq._materialize_shard_job_id(spec.run_id, spec.phase, year, shard_id),
        )
    await pq._set_materialize_phase(redis, spec.run_id, spec.phase, total=len(shard_tasks), clear_done_set=False)
    return len(shard_tasks)


async def _enqueue_materialize_phase_shards(
    redis: Any,
    *,
    run_id: str,
    phase: str,
    years: tuple[int, ...],
    shard_count: int,
    stage_suffix: str,
    schema: str,
    test_mode: bool,
) -> int:
    """Enqueue all modulo-partitioned shards for one materialization phase."""
    pq = provider_quality_facade()
    return int(
        await pq._dispatch_materialize_shard_tasks(
            redis,
            _ShardEnqueueSpec(
                run_id=run_id,
                phase=phase,
                years=years,
                shard_count=shard_count,
                stage_suffix=stage_suffix,
                schema=schema,
                is_test_mode=test_mode,
            ),
        )
    )


async def _enqueue_next_sharded_phase(
    redis: Any,
    spec: _ShardEnqueueSpec,
) -> None:
    """Dispatch the next sharded phase using range bounds when present, else modulo shards."""
    pq = provider_quality_facade()
    if spec.npi_ranges_by_year:
        await pq._dispatch_materialize_shard_tasks(redis, spec)
    else:
        await pq._enqueue_materialize_phase_shards(
            redis,
            run_id=spec.run_id,
            phase=spec.phase,
            years=spec.years,
            shard_count=spec.shard_count,
            stage_suffix=spec.stage_suffix,
            schema=spec.schema,
            test_mode=spec.is_test_mode,
        )


async def _resolve_effective_phase_total(
    redis: Any,
    run_id: str,
    phase: str,
    total: int,
    *,
    expected_total: int | None,
    year_count: int | None,
) -> int:
    """Resolve the active shard total from live counter, persisted phase plan, or fallback."""
    if total > 0:
        return total
    pq = provider_quality_facade()
    if year_count and year_count > 0 and hasattr(redis, "get"):
        plan_raw = await redis.get(pq._mat_phase_plan_key(run_id, phase))
        if plan_raw:
            persisted_shards, _ = _parse_persisted_phase_plan(plan_raw, 0)
            if persisted_shards > 0:
                return int(year_count) * persisted_shards
    return int(expected_total or 0)


async def _wait_for_materialize_phase_completion(
    redis: Any,
    run_id: str,
    phase: str,
    *,
    expected_total: int | None = None,
    year_count: int | None = None,
) -> None:
    """Block until every expected shard in the active phase finishes or fails."""
    pq = provider_quality_facade()
    total, done, failed = await pq._get_materialize_progress(redis, run_id)
    effective_total = await _resolve_effective_phase_total(
        redis, run_id, phase, total, expected_total=expected_total, year_count=year_count
    )
    elapsed_sec = await pq._get_materialize_phase_elapsed_seconds(redis, run_id)
    pending = max(effective_total - done - failed, 0)
    progress_pct = (float(done) * 100.0 / float(effective_total)) if effective_total > 0 else 0.0
    shards_per_sec = (float(done) / elapsed_sec) if elapsed_sec > 0.0 else 0.0
    eta_sec = (float(pending) / shards_per_sec) if shards_per_sec > 0.0 else 0.0
    eta_text = pq._format_duration_compact(eta_sec) if shards_per_sec > 0.0 else "n/a"
    elapsed_text = pq._format_duration_compact(elapsed_sec)
    if failed > 0:
        raise RuntimeError(
            "Provider quality materialization failed in "
            f"{phase}: failed_shards={failed} total={effective_total} done={done} "
            f"elapsed={elapsed_text}"
        )
    if effective_total <= 0:
        raise RuntimeError(f"Provider quality materialization in {phase} has zero total shards; refusing completion.")
    if done < effective_total:
        pq.enqueue_live_progress(
            run_id=run_id,
            importer="provider-quality",
            status="finalizing",
            phase=f"provider-quality materialize {phase}",
            unit="shards",
            done=done,
            total=effective_total,
            eta_seconds=eta_sec if shards_per_sec > 0.0 else None,
            message=f"materializing {phase} {done}/{effective_total} shards",
        )
        print(
            f"[finalize] materialize progress phase={phase} done={done}/{effective_total} "
            f"pending={pending} failed={failed} pct={progress_pct:.1f}% "
            f"elapsed={elapsed_text} rate={shards_per_sec:.4f}/s eta={eta_text} run_id={run_id}",
            flush=True,
        )
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
    await pq._log_materialize_phase_summary(redis, run_id, phase, total=effective_total, done=done, failed=failed)


async def _analyze_or_index_stage_model(classes: dict[str, Any], schema: str, model_name: str) -> None:
    """Analyze a staged model directly when indexes are deferred, else ensure its indexes."""
    pq = provider_quality_facade()
    if pq.PROVIDER_QUALITY_DEFER_STAGE_INDEXES and classes.get(model_name) is not None:
        await pq.db.status(f"ANALYZE {schema}.{classes[model_name].__tablename__};")
        return
    await pq._ensure_materialize_indexes(classes, schema, model_name)


async def _run_sharded_phase_features(redis: Any, state: _ShardedRunState) -> str:
    """Execute Phase 1 feature build, truncate staged outputs, and advance to Phase 4."""
    pq = provider_quality_facade()
    facade_logger().info(
        "provider quality materialize phase start run_id=%s phase=%s", state.run_id, pq.MAT_PHASE_1_BUILD_FEATURES
    )
    await pq._deduplicate_qpp_stage_if_present(state.classes, state.schema)
    for table_key in (
        "feature_table",
        "lsh_table",
        "peer_target_table",
        "measure_table",
        "domain_table",
        "score_table",
    ):
        await pq.db.status(f"TRUNCATE TABLE {state.schema}.{state.context[table_key]};")
    await pq._execute_shard_sql(pq._cohort_sql_phase_1_build_features(state.context))
    await pq._analyze_or_index_stage_model(state.classes, state.schema, "PricingProviderQualityFeature")
    await pq._set_materialize_phase(redis, state.run_id, pq.MAT_PHASE_4_BUILD_PEER_TARGETS, total=0)
    return str(pq.MAT_PHASE_4_BUILD_PEER_TARGETS)


async def _enqueue_phase_with_npi_ranges(
    redis: Any,
    state: _ShardedRunState,
    *,
    next_phase: str,
    shard_count: int,
) -> None:
    """Compute NPI shard ranges from features, enqueue the next sharded phase, and retry."""
    pq = provider_quality_facade()
    npi_ranges_by_year = await pq._compute_npi_shard_ranges(
        state.schema, state.context["feature_table"], state.years, shard_count
    )
    await _enqueue_next_sharded_phase(
        redis,
        _ShardEnqueueSpec(
            state.run_id,
            next_phase,
            state.years,
            shard_count,
            state.stage_suffix,
            state.schema,
            state.is_test_mode,
            npi_ranges_by_year or None,
        ),
    )
    raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)


async def _run_sharded_phase_targets(redis: Any, state: _ShardedRunState) -> None:
    """Execute Phase 4 peer targets + v5.0 enrichment and enqueue Phase 5 measure shards."""
    pq = provider_quality_facade()
    facade_logger().info(
        "provider quality materialize phase start run_id=%s phase=%s", state.run_id, pq.MAT_PHASE_4_BUILD_PEER_TARGETS
    )
    await pq._execute_shard_sql(pq._cohort_sql_phase_4_peer_targets(state.context))
    await pq._analyze_or_index_stage_model(state.classes, state.schema, "PricingProviderQualityPeerTarget")
    await pq._materialize_v50_enrichment(state.classes, state.schema, state.context)
    await _enqueue_phase_with_npi_ranges(
        redis,
        state,
        next_phase=pq.MAT_PHASE_5_BUILD_MEASURE_SHARDED,
        shard_count=pq.PROVIDER_QUALITY_MEASURE_SHARDS,
    )


async def _advance_sharded_wait_phase(
    redis: Any,
    state: _ShardedRunState,
    *,
    current_phase: str,
    current_shards: int,
    model_name: str,
    next_phase: str,
    next_shards: int,
) -> None:
    """Wait for an active sharded phase, refresh stats/indexes, and enqueue the next phase."""
    pq = provider_quality_facade()
    facade_logger().info("provider quality materialize phase wait run_id=%s phase=%s", state.run_id, current_phase)
    await pq._wait_for_materialize_phase_completion(
        redis,
        state.run_id,
        current_phase,
        expected_total=len(state.years) * current_shards,
        year_count=len(state.years),
    )
    await pq._analyze_or_index_stage_model(state.classes, state.schema, model_name)
    await _enqueue_phase_with_npi_ranges(redis, state, next_phase=next_phase, shard_count=next_shards)


async def _finish_sharded_score_phase(redis: Any, state: _ShardedRunState) -> None:
    """Wait for Phase 7 score shards, precompute peer estimates, and mark materialization done."""
    pq = provider_quality_facade()
    phase = pq.MAT_PHASE_7_BUILD_SCORE_SHARDED
    facade_logger().info("provider quality materialize phase wait run_id=%s phase=%s", state.run_id, phase)
    await pq._wait_for_materialize_phase_completion(
        redis,
        state.run_id,
        phase,
        expected_total=len(state.years) * pq.PROVIDER_QUALITY_SCORE_SHARDS,
        year_count=len(state.years),
    )
    await pq._analyze_or_index_stage_model(state.classes, state.schema, "PricingProviderQualityScore")
    precompute_est_sql = pq._precompute_peer_estimates_sql(state.context)
    if precompute_est_sql:
        await pq._execute_shard_sql(precompute_est_sql)
        await pq.db.status(f"ANALYZE {state.schema}.{state.context['peer_target_table']};")
    await pq._set_materialize_phase(redis, state.run_id, pq.MAT_PHASE_DONE, total=0)


async def _materialize_quality_rows_sharded(
    redis: Any,
    *,
    classes: dict[str, Any],
    schema: str,
    run_id: str,
    stage_suffix: str,
    test_mode: bool,
    manifest: dict[str, Any],
) -> None:
    """Materialize provider-quality rows through resumable shard phases."""
    pq = provider_quality_facade()
    years = pq._materialize_reporting_years(manifest)
    await pq._ensure_provider_quality_rx_agg_table(classes, schema, years)
    context = await pq._build_cohort_materialization_context(classes, schema)
    context["reporting_years"] = years
    state = _ShardedRunState(classes, schema, run_id, stage_suffix, test_mode, years, context)

    phase = await pq._get_materialize_phase(redis, run_id)
    if phase and phase not in pq.MAT_PHASE_SEQUENCE:
        await pq._reset_materialize_state(redis, run_id)
        phase = ""
    if not phase:
        await pq._set_materialize_phase(redis, run_id, pq.MAT_PHASE_1_BUILD_FEATURES, total=0)
        phase = pq.MAT_PHASE_1_BUILD_FEATURES

    if phase == pq.MAT_PHASE_1_BUILD_FEATURES:
        phase = await _run_sharded_phase_features(redis, state)
    if phase in {pq.MAT_PHASE_2_BUILD_LSH_SHARDED, pq.MAT_PHASE_3_UPDATE_PROCEDURE_BUCKET}:
        await pq._set_materialize_phase(redis, run_id, pq.MAT_PHASE_4_BUILD_PEER_TARGETS, total=0)
        phase = pq.MAT_PHASE_4_BUILD_PEER_TARGETS
    if phase == pq.MAT_PHASE_4_BUILD_PEER_TARGETS:
        await _run_sharded_phase_targets(redis, state)
    if phase == pq.MAT_PHASE_5_BUILD_MEASURE_SHARDED:
        await _advance_sharded_wait_phase(
            redis,
            state,
            current_phase=phase,
            current_shards=pq.PROVIDER_QUALITY_MEASURE_SHARDS,
            model_name="PricingProviderQualityMeasure",
            next_phase=pq.MAT_PHASE_6_BUILD_DOMAIN_SHARDED,
            next_shards=pq.PROVIDER_QUALITY_DOMAIN_SHARDS,
        )
    if phase == pq.MAT_PHASE_6_BUILD_DOMAIN_SHARDED:
        await _advance_sharded_wait_phase(
            redis,
            state,
            current_phase=phase,
            current_shards=pq.PROVIDER_QUALITY_DOMAIN_SHARDS,
            model_name="PricingProviderQualityDomain",
            next_phase=pq.MAT_PHASE_7_BUILD_SCORE_SHARDED,
            next_shards=pq.PROVIDER_QUALITY_SCORE_SHARDS,
        )
    if phase == pq.MAT_PHASE_7_BUILD_SCORE_SHARDED:
        await _finish_sharded_score_phase(redis, state)
        return
    if phase != pq.MAT_PHASE_DONE:
        raise pq.Retry(defer=pq.PROVIDER_QUALITY_FINISH_RETRY_SECONDS)
