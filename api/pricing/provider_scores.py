# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider quality score service extracted from ``api.endpoint.pricing``."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import text

from api.pricing.parsing import (
    PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    QUALITY_BENCHMARK_MODE_ORDER,
    SCORE_VARIANTS_SCOPE_PROVIDER,
    get_session,
    parse_benchmark_mode,
    parse_code_list_query_param,
    parse_int,
    parse_probability_clamped,
    parse_procedure_override_code_system,
    parse_score_variants_scope,
    parse_specialty_key,
    row_to_dict,
    validate_removed_variants_param,
)
from api.provider_quality_commercial import (
    resolve_commercial_requested_codes,
    validate_score_plan_release_args,
)
from api.provider_quality_scoring import _is_operational_db_error
from api.provider_quality_split import (
    FallbackSplitRequest,
    ProviderQualityResponseIdentity,
    ScoreResponseBuildSpec,
    UnavailableScoreSpec,
    build_unavailable_score_row_and_context,
)
from api.provider_quality_values import (
    first_stored_model_version,
    is_live_mode_payload_available,
    provider_quality_unavailable_reasons,
    resolve_unavailable_mode_and_geography,
)


@dataclass(frozen=True)
class ProviderScoreDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    schema: str
    quality_score_table_name: str
    quality_domain_table_name: str
    provider_table: Any
    default_model_version: str
    is_table_available: Callable[..., Awaitable[bool]]
    resolve_year: Callable[..., Awaitable[tuple[int, str]]]
    resolve_quality_year: Callable[..., Awaitable[tuple[int, str]]]
    resolve_active_quality_model_version: Callable[..., Awaitable[str]]
    split_enrichment_context: Callable[[], Any]
    load_provider_quality_profile: Callable[..., Awaitable[dict[str, Any] | None]]
    load_estimated_quality_modes: Callable[..., Awaitable[dict[str, dict[str, Any] | None]]]
    load_provider_quality_observed: Callable[..., Awaitable[dict[str, Any] | None]]
    resolve_procedure_override_codes: Callable[..., Awaitable[set[str]]]
    load_quality_peer_targets: Callable[..., Awaitable[list[dict[str, Any]]]]
    build_live_mode_payload: Callable[..., dict[str, Any]]
    build_live_variant_payload: Callable[..., dict[str, Any]]
    variant_scope_inputs_from_mode_payload: Callable[..., tuple[str | None, str | None, set[str]]]
    collect_peer_target_candidates: Callable[..., list[dict[str, Any]]]
    collect_provider_scope_variant_candidates: Callable[..., list[dict[str, Any]]]
    cohort_context_from_score_row: Callable[..., dict[str, Any] | None]
    build_quality_mode_payload: Callable[..., dict[str, Any]]
    empty_domain_payloads_by_name: Callable[[], dict[str, dict[str, Any]]]
    selected_geography_label: Callable[..., str | None]
    estimated_data_coverage_score: Callable[[dict[str, Any]], float | None]
    enrich_fallback_or_live_score_modes: Callable[..., Awaitable[None]]
    enrich_materialized_score_modes: Callable[..., Awaitable[None]]
    load_materialized_quality_domains: Callable[..., Awaitable[tuple[dict[str, Any], dict[str, Any]]]]
    finalize_provider_quality_response_payload: Callable[..., Awaitable[dict[str, Any]]]


@dataclass(frozen=True)
class _ProviderScoreQuery:
    provider_npi: int
    year: int | None
    benchmark_mode: str | None
    specialty_key: str | None
    taxonomy_code: str | None
    procedure_codes: list[str]
    procedure_code_system: str
    procedure_match_threshold: float
    variants_scope: str | None
    plan_release_id: str | None


@dataclass(frozen=True)
class _ScoreFallbackContext:
    session: Any
    parsed: _ProviderScoreQuery
    base_identity: ProviderQualityResponseIdentity
    deps: ProviderScoreDeps


def _parse_provider_score_args(
    args: Mapping[str, Any],
    raw_query_by_name: Mapping[str, Any],
) -> tuple[int | None, str | None, str | None, str | None, list[str], str, float, str | None, str | None]:
    year = parse_int(raw_query_by_name["year"], "year", minimum=2013)
    benchmark_mode = parse_benchmark_mode(raw_query_by_name["benchmark_mode"], "benchmark_mode")
    specialty_key = parse_specialty_key(raw_query_by_name["specialty"])
    taxonomy_code = str(raw_query_by_name["taxonomy_code"] or "").strip().upper() or None
    procedure_codes = parse_code_list_query_param(args, "procedure_codes")
    procedure_codes_raw = raw_query_by_name["procedure_codes"]
    if not procedure_codes and procedure_codes_raw not in (None, ""):
        procedure_codes = parse_code_list_query_param({"procedure_codes": procedure_codes_raw}, "procedure_codes")
    procedure_code_system = parse_procedure_override_code_system(
        raw_query_by_name["procedure_code_system"],
        "procedure_code_system",
    )
    procedure_match_threshold = parse_probability_clamped(
        raw_query_by_name["procedure_match_threshold"],
        "procedure_match_threshold",
        PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    )
    validate_removed_variants_param(raw_query_by_name["variants"], "variants")
    variants_scope = parse_score_variants_scope(raw_query_by_name["variants_scope"], "variants_scope")
    plan_release_id = validate_score_plan_release_args(
        args,
        raw_plan_release_id=raw_query_by_name["plan_release_id"],
    )
    return (
        year,
        benchmark_mode,
        specialty_key,
        taxonomy_code,
        procedure_codes,
        procedure_code_system,
        procedure_match_threshold,
        variants_scope,
        plan_release_id,
    )


@dataclass(frozen=True)
class _FallbackRenderSpec:
    year_used: int
    year_source_value: str
    mode_name: str
    mode_doc: dict[str, Any]
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None]
    profile: dict[str, Any] | None
    requested_mode: str | None
    restrict_selected: bool
    allow_estimated_fallback: bool
    resolved_model_version: str


async def _finish_score_fallback(
    fallback_ctx: _ScoreFallbackContext,
    render_spec: _FallbackRenderSpec,
) -> Any:
    await fallback_ctx.deps.enrich_fallback_or_live_score_modes(
        fallback_ctx.session,
        request=FallbackSplitRequest(
            npi=fallback_ctx.parsed.provider_npi,
            year=render_spec.year_used,
            selected_mode=render_spec.mode_name,
            selected_payload=render_spec.mode_doc,
            scores_by_benchmark_mode=render_spec.scores_by_benchmark_mode,
            profile=render_spec.profile,
            allow_estimated_fallback=render_spec.allow_estimated_fallback,
            active_model_version=render_spec.resolved_model_version,
        ),
        ctx=fallback_ctx.deps.split_enrichment_context(),
    )
    finalized = await fallback_ctx.deps.finalize_provider_quality_response_payload(
        fallback_ctx.session,
        identity=fallback_ctx.base_identity._replace(
            year_used=render_spec.year_used,
            year_source=render_spec.year_source_value,
        ),
        spec=ScoreResponseBuildSpec(
            selected_payload=render_spec.mode_doc,
            selected_mode=render_spec.mode_name,
            scores_by_benchmark_mode=render_spec.scores_by_benchmark_mode,
            benchmark_mode=render_spec.requested_mode,
            restrict_available_to_selected=render_spec.restrict_selected,
        ),
    )
    return response.json(finalized)


def _select_estimated_fallback_mode(
    benchmark_mode: str | None,
    scores_by_benchmark_mode: Mapping[str, dict[str, Any] | None],
    reasons: list[str],
) -> tuple[str, dict[str, Any], str | None, bool] | None:
    available_modes = [mode for mode in QUALITY_BENCHMARK_MODE_ORDER if scores_by_benchmark_mode.get(mode) is not None]
    if benchmark_mode is not None:
        selected_doc = scores_by_benchmark_mode.get(benchmark_mode)
        if selected_doc is not None:
            return benchmark_mode, selected_doc, benchmark_mode, True
        reasons.append(f"benchmark_mode_{benchmark_mode}_estimate_unavailable")
        return None
    if available_modes:
        selected_mode = available_modes[0]
        selected_doc = scores_by_benchmark_mode[selected_mode]
        assert selected_doc is not None
        return selected_mode, selected_doc, None, False
    reasons.append("no_matching_peer_cohort")
    return None


async def _load_estimated_fallback_modes(
    fallback_ctx: _ScoreFallbackContext,
    profile: dict[str, Any],
    year_used: int,
    resolved_model_version: str,
) -> dict[str, dict[str, Any] | None]:
    try:
        return await fallback_ctx.deps.load_estimated_quality_modes(
            fallback_ctx.session,
            profile=profile,
            year=year_used,
            benchmark_mode=fallback_ctx.parsed.benchmark_mode,
            taxonomy_code_override=fallback_ctx.parsed.taxonomy_code,
            specialty_key_override=fallback_ctx.parsed.specialty_key,
            model_version=resolved_model_version,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if _is_operational_db_error(error):
            raise
        return {mode: None for mode in QUALITY_BENCHMARK_MODE_ORDER}


def _build_unavailable_score_payload(
    fallback_ctx: _ScoreFallbackContext,
    profile: dict[str, Any] | None,
    reasons: list[str],
    resolved_model_version: str,
) -> tuple[str, dict[str, Any]]:
    deps = fallback_ctx.deps
    parsed = fallback_ctx.parsed
    selected_mode, selected_geography = resolve_unavailable_mode_and_geography(
        profile, parsed.benchmark_mode, deps.selected_geography_label
    )
    unavailable_row, unavailable_context = build_unavailable_score_row_and_context(
        UnavailableScoreSpec(
            model_version=resolved_model_version,
            selected_mode=selected_mode,
            profile=profile,
            data_coverage=deps.estimated_data_coverage_score(profile or {}) if profile else None,
            reasons=reasons,
            selected_geography=selected_geography,
            specialty_override=parsed.specialty_key,
            taxonomy_override=parsed.taxonomy_code,
        )
    )
    selected_doc = deps.build_quality_mode_payload(
        unavailable_row, deps.empty_domain_payloads_by_name(), cohort_context=unavailable_context
    )
    return selected_mode, selected_doc


async def _try_estimated_fallback_response(
    fallback_ctx: _ScoreFallbackContext,
    profile: dict[str, Any],
    reasons: list[str],
    year_used: int,
    year_source_value: str,
    allow_estimated_fallback: bool,
    resolved_model_version: str,
) -> tuple[dict[str, dict[str, Any] | None], Any | None]:
    scores_by_benchmark_mode = await _load_estimated_fallback_modes(
        fallback_ctx, profile, year_used, resolved_model_version
    )
    matched = _select_estimated_fallback_mode(fallback_ctx.parsed.benchmark_mode, scores_by_benchmark_mode, reasons)
    if matched is None:
        return scores_by_benchmark_mode, None
    mode_name, mode_doc, requested_mode, restrict_selected = matched
    reply = await _finish_score_fallback(
        fallback_ctx,
        _FallbackRenderSpec(
            year_used,
            year_source_value,
            mode_name,
            mode_doc,
            scores_by_benchmark_mode,
            profile,
            requested_mode,
            restrict_selected,
            allow_estimated_fallback,
            resolved_model_version,
        ),
    )
    return scores_by_benchmark_mode, reply


async def _build_fallback_score_response(
    fallback_ctx: _ScoreFallbackContext,
    *,
    year_used: int,
    year_source_value: str,
    allow_estimated_fallback: bool = True,
    active_model_version: str | None = None,
) -> Any:
    deps = fallback_ctx.deps
    parsed = fallback_ctx.parsed
    resolved_model_version = active_model_version or await deps.resolve_active_quality_model_version(
        fallback_ctx.session,
        year=year_used,
        ctx=deps.split_enrichment_context(),
        default_version=deps.default_model_version,
    )
    profile = await deps.load_provider_quality_profile(fallback_ctx.session, npi=parsed.provider_npi, year=year_used)
    reasons = provider_quality_unavailable_reasons(profile, benchmark_mode=parsed.benchmark_mode)
    if not allow_estimated_fallback:
        reasons.append("procedure_match_threshold_unmet")
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None] = {mode: None for mode in QUALITY_BENCHMARK_MODE_ORDER}
    if not reasons and profile is not None:
        scores_by_benchmark_mode, estimated_reply = await _try_estimated_fallback_response(
            fallback_ctx,
            profile,
            reasons,
            year_used,
            year_source_value,
            allow_estimated_fallback,
            resolved_model_version,
        )
        if estimated_reply is not None:
            return estimated_reply
    selected_mode, selected_doc = _build_unavailable_score_payload(
        fallback_ctx, profile, reasons, resolved_model_version
    )
    return await _finish_score_fallback(
        fallback_ctx,
        _FallbackRenderSpec(
            year_used,
            year_source_value,
            selected_mode,
            selected_doc,
            scores_by_benchmark_mode,
            profile,
            parsed.benchmark_mode,
            True,
            allow_estimated_fallback,
            resolved_model_version,
        ),
    )


async def _resolve_override_year(
    session: Any,
    requested_year: int | None,
    deps: ProviderScoreDeps,
) -> tuple[int, str]:
    if requested_year is None and await deps.is_table_available(session, deps.quality_score_table_name):
        try:
            return await deps.resolve_quality_year(session, requested_year)
        except sanic.exceptions.NotFound:
            return await deps.resolve_year(session, deps.provider_table, requested_year)
    return await deps.resolve_year(session, deps.provider_table, requested_year)


def _compute_override_mode_variants(
    mode: str,
    mode_doc: dict[str, Any],
    observed_by_field: Mapping[str, Any],
    peer_target_entries: list[dict[str, Any]],
    parsed: _ProviderScoreQuery,
    requested_procedure_codes: set[str],
    active_model_version: str,
    deps: ProviderScoreDeps,
) -> list[dict[str, Any]]:
    provider_specialty_key, provider_taxonomy_code, provider_procedure_codes = (
        deps.variant_scope_inputs_from_mode_payload(
            mode_doc,
            fallback_specialty_key=parsed.specialty_key or observed_by_field.get("feature_specialty_key"),
            fallback_taxonomy_code=parsed.taxonomy_code or observed_by_field.get("feature_taxonomy_code"),
            fallback_procedure_codes=requested_procedure_codes,
        )
    )
    if parsed.procedure_codes:
        provider_procedure_codes = set(requested_procedure_codes)
    mode_candidates = deps.collect_peer_target_candidates(
        peer_target_entries,
        benchmark_mode=mode,
        state_key=observed_by_field.get("state_key"),
        zip5=observed_by_field.get("zip5"),
        specialty_key=provider_specialty_key,
        taxonomy_code=provider_taxonomy_code,
        requested_procedure_codes=provider_procedure_codes,
        provider_class=observed_by_field.get("provider_class"),
    )
    filtered_candidates = deps.collect_provider_scope_variant_candidates(
        mode_candidates,
        provider_specialty_key=provider_specialty_key,
        provider_taxonomy_code=provider_taxonomy_code,
        provider_procedure_codes=provider_procedure_codes,
        procedure_match_threshold=parsed.procedure_match_threshold,
        enforce_procedure_threshold=bool(parsed.procedure_codes),
    )
    return [
        deps.build_live_variant_payload(
            benchmark_mode=mode,
            observed_data=observed_by_field,
            specialty_key=provider_specialty_key,
            taxonomy_code=provider_taxonomy_code,
            procedure_match_threshold=parsed.procedure_match_threshold,
            candidate=candidate,
            model_version=active_model_version,
        )
        for candidate in filtered_candidates
    ]


def _compute_override_mode_scores(
    modes_to_compute: list[str],
    observed_by_field: Mapping[str, Any],
    peer_target_entries: list[dict[str, Any]],
    parsed: _ProviderScoreQuery,
    requested_procedure_codes: set[str],
    active_model_version: str,
    deps: ProviderScoreDeps,
) -> tuple[dict[str, dict[str, Any] | None], dict[str, list[dict[str, Any]]]]:
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None] = {mode: None for mode in QUALITY_BENCHMARK_MODE_ORDER}
    variants_by_benchmark_mode: dict[str, list[dict[str, Any]]] = {mode: [] for mode in QUALITY_BENCHMARK_MODE_ORDER}
    for mode in modes_to_compute:
        mode_doc = deps.build_live_mode_payload(
            benchmark_mode=mode,
            observed_data=observed_by_field,
            peer_target_rows=peer_target_entries,
            specialty_key=parsed.specialty_key,
            taxonomy_code=parsed.taxonomy_code,
            requested_procedure_codes=requested_procedure_codes,
            procedure_match_threshold=parsed.procedure_match_threshold,
            model_version=active_model_version,
        )
        if is_live_mode_payload_available(mode_doc):
            scores_by_benchmark_mode[mode] = mode_doc
        if parsed.variants_scope == SCORE_VARIANTS_SCOPE_PROVIDER:
            variants_by_benchmark_mode[mode] = _compute_override_mode_variants(
                mode,
                mode_doc,
                observed_by_field,
                peer_target_entries,
                parsed,
                requested_procedure_codes,
                active_model_version,
                deps,
            )
    return scores_by_benchmark_mode, variants_by_benchmark_mode


async def _serve_override_provider_score(fallback_ctx: _ScoreFallbackContext) -> Any:
    session = fallback_ctx.session
    parsed = fallback_ctx.parsed
    deps = fallback_ctx.deps
    year, year_source = await _resolve_override_year(session, parsed.year, deps)
    active_model_version = await deps.resolve_active_quality_model_version(
        session, year=year, ctx=deps.split_enrichment_context(), default_version=deps.default_model_version
    )
    observed_by_field = await deps.load_provider_quality_observed(session, npi=parsed.provider_npi, year=year)
    if observed_by_field is None:
        return await _build_fallback_score_response(
            fallback_ctx,
            year_used=year,
            year_source_value=year_source,
            allow_estimated_fallback=not bool(parsed.procedure_codes),
            active_model_version=active_model_version,
        )
    requested_procedure_codes = await deps.resolve_procedure_override_codes(
        session, parsed.procedure_codes, parsed.procedure_code_system
    )
    modes_to_compute = (
        [parsed.benchmark_mode] if parsed.benchmark_mode is not None else list(QUALITY_BENCHMARK_MODE_ORDER)
    )
    peer_target_entries = await deps.load_quality_peer_targets(
        session,
        year=year,
        benchmark_modes=modes_to_compute,
        state_key=observed_by_field.get("state_key"),
        zip5=observed_by_field.get("zip5"),
    )
    scores_by_benchmark_mode, variants_by_benchmark_mode = _compute_override_mode_scores(
        modes_to_compute,
        observed_by_field,
        peer_target_entries,
        parsed,
        requested_procedure_codes,
        active_model_version,
        deps,
    )
    return await _finalize_override_score_response(
        fallback_ctx,
        year,
        year_source,
        observed_by_field,
        scores_by_benchmark_mode,
        variants_by_benchmark_mode,
        active_model_version,
    )


async def _finalize_override_score_response(
    fallback_ctx: _ScoreFallbackContext,
    year: int,
    year_source: str,
    observed_by_field: Mapping[str, Any],
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None],
    variants_by_benchmark_mode: dict[str, list[dict[str, Any]]],
    active_model_version: str,
) -> Any:
    parsed = fallback_ctx.parsed
    deps = fallback_ctx.deps
    available_modes = [mode for mode in QUALITY_BENCHMARK_MODE_ORDER if scores_by_benchmark_mode.get(mode)]
    should_allow_estimated_fallback = not bool(parsed.procedure_codes)
    if parsed.benchmark_mode is not None:
        selected_mode = parsed.benchmark_mode
        selected_doc = scores_by_benchmark_mode.get(selected_mode)
    elif available_modes:
        selected_mode = available_modes[0]
        selected_doc = scores_by_benchmark_mode[selected_mode]
    else:
        selected_mode = ""
        selected_doc = None
    if selected_doc is None:
        return await _build_fallback_score_response(
            fallback_ctx,
            year_used=year,
            year_source_value=year_source,
            allow_estimated_fallback=should_allow_estimated_fallback,
            active_model_version=active_model_version,
        )
    await deps.enrich_fallback_or_live_score_modes(
        fallback_ctx.session,
        request=FallbackSplitRequest(
            npi=parsed.provider_npi,
            year=year,
            selected_mode=selected_mode,
            selected_payload=selected_doc,
            scores_by_benchmark_mode=scores_by_benchmark_mode,
            profile=observed_by_field,
            allow_estimated_fallback=should_allow_estimated_fallback,
            variants_by_benchmark_mode=variants_by_benchmark_mode,
            active_model_version=active_model_version,
        ),
        ctx=deps.split_enrichment_context(),
    )
    finalized = await deps.finalize_provider_quality_response_payload(
        fallback_ctx.session,
        identity=fallback_ctx.base_identity._replace(year_used=year, year_source=year_source),
        spec=ScoreResponseBuildSpec(
            selected_payload=selected_doc,
            selected_mode=selected_mode,
            scores_by_benchmark_mode=scores_by_benchmark_mode,
            benchmark_mode=parsed.benchmark_mode,
            restrict_available_to_selected=parsed.benchmark_mode is not None,
            variants_scope=parsed.variants_scope,
            variants_by_benchmark_mode=variants_by_benchmark_mode,
        ),
    )
    return response.json(finalized)


def _select_materialized_score_entry(
    benchmark_mode: str | None,
    score_entries: list[dict[str, Any]],
    usable_score_entries: list[dict[str, Any]],
    scores_by_mode_raw: Mapping[str, dict[str, Any]],
) -> tuple[str, dict[str, Any]] | None:
    if benchmark_mode is not None:
        selected_doc = scores_by_mode_raw.get(benchmark_mode)
        if selected_doc is not None:
            return benchmark_mode, selected_doc
        if any(str(entry.get("benchmark_mode") or "").strip().lower() == benchmark_mode for entry in score_entries):
            return None
        raise sanic.exceptions.NotFound(f"Provider quality score not found for benchmark_mode='{benchmark_mode}'")
    for mode in QUALITY_BENCHMARK_MODE_ORDER:
        if mode in scores_by_mode_raw:
            return mode, scores_by_mode_raw[mode]
    fallback_entry = usable_score_entries[0]
    return str(fallback_entry.get("benchmark_mode") or "national"), fallback_entry


async def _serve_materialized_provider_score(fallback_ctx: _ScoreFallbackContext) -> Any:
    session = fallback_ctx.session
    parsed = fallback_ctx.parsed
    deps = fallback_ctx.deps
    if not await deps.is_table_available(session, deps.quality_score_table_name):
        raise sanic.exceptions.NotFound("Provider quality score table not found")
    if not await deps.is_table_available(session, deps.quality_domain_table_name):
        raise sanic.exceptions.NotFound("Provider quality domain table not found")
    year, year_source = await deps.resolve_quality_year(session, parsed.year)
    score_query = text(f"SELECT * FROM {deps.schema}.{deps.quality_score_table_name} WHERE npi = :npi AND year = :year")
    score_entries = [
        row_to_dict(score_entry)
        for score_entry in await session.execute(score_query, {"npi": parsed.provider_npi, "year": year})
    ]
    if not score_entries:
        return await _build_fallback_score_response(fallback_ctx, year_used=year, year_source_value=year_source)
    usable_score_entries = [
        entry
        for entry in score_entries
        if entry.get("score_0_100") is not None
        and str(entry.get("score_method") or "direct").strip().lower() != "unavailable"
    ]
    if not usable_score_entries:
        return await _build_fallback_score_response(
            fallback_ctx,
            year_used=year,
            year_source_value=year_source,
            active_model_version=first_stored_model_version(score_entries),
        )
    scores_by_mode_raw: dict[str, dict[str, Any]] = {}
    for score_entry in usable_score_entries:
        mode = str(score_entry.get("benchmark_mode") or "").strip().lower()
        if mode in QUALITY_BENCHMARK_MODE_ORDER and mode not in scores_by_mode_raw:
            scores_by_mode_raw[mode] = score_entry
    selected_pair = _select_materialized_score_entry(
        parsed.benchmark_mode, score_entries, usable_score_entries, scores_by_mode_raw
    )
    if selected_pair is None:
        return await _build_fallback_score_response(
            fallback_ctx,
            year_used=year,
            year_source_value=year_source,
            active_model_version=first_stored_model_version(score_entries),
        )
    selected_mode, selected_score_by_field = selected_pair
    return await _finalize_materialized_score_response(
        fallback_ctx, year, year_source, selected_mode, selected_score_by_field, scores_by_mode_raw
    )


def _build_materialized_scores_by_mode(
    scores_by_mode_raw: Mapping[str, dict[str, Any]],
    domains_by_mode: Mapping[str, Any],
    procedure_match_threshold: float,
    deps: ProviderScoreDeps,
) -> dict[str, dict[str, Any] | None]:
    scores_by_benchmark_mode: dict[str, dict[str, Any] | None] = {}
    for mode in QUALITY_BENCHMARK_MODE_ORDER:
        mode_score = scores_by_mode_raw.get(mode)
        if mode_score is None:
            scores_by_benchmark_mode[mode] = None
            continue
        cohort_context = deps.cohort_context_from_score_row(
            mode_score, computed_live=False, procedure_match_threshold=procedure_match_threshold
        )
        scores_by_benchmark_mode[mode] = deps.build_quality_mode_payload(
            mode_score,
            domains_by_mode.get(mode, deps.empty_domain_payloads_by_name()),
            cohort_context=cohort_context,
        )
    return scores_by_benchmark_mode


async def _finalize_materialized_score_response(
    fallback_ctx: _ScoreFallbackContext,
    year: int,
    year_source: str,
    selected_mode: str,
    selected_score_by_field: dict[str, Any],
    scores_by_mode_raw: Mapping[str, dict[str, Any]],
) -> Any:
    session = fallback_ctx.session
    parsed = fallback_ctx.parsed
    deps = fallback_ctx.deps
    selected_cohort_context = deps.cohort_context_from_score_row(
        selected_score_by_field, computed_live=False, procedure_match_threshold=parsed.procedure_match_threshold
    )
    domains_by_mode, raw_domains_by_mode = await deps.load_materialized_quality_domains(
        session, npi=parsed.provider_npi, year=year, ctx=deps.split_enrichment_context()
    )
    selected_doc = deps.build_quality_mode_payload(
        selected_score_by_field,
        domains_by_mode.get(selected_mode, deps.empty_domain_payloads_by_name()),
        cohort_context=selected_cohort_context,
    )
    scores_by_benchmark_mode = _build_materialized_scores_by_mode(
        scores_by_mode_raw, domains_by_mode, parsed.procedure_match_threshold, deps
    )
    await deps.enrich_materialized_score_modes(
        session,
        npi=parsed.provider_npi,
        year=year,
        selected_mode=selected_mode,
        selected_payload=selected_doc,
        scores_by_benchmark_mode=scores_by_benchmark_mode,
        raw_domains_by_mode=raw_domains_by_mode,
        ctx=deps.split_enrichment_context(),
    )
    finalized = await deps.finalize_provider_quality_response_payload(
        session,
        identity=fallback_ctx.base_identity._replace(year_used=year, year_source=year_source),
        spec=ScoreResponseBuildSpec(
            selected_payload=selected_doc,
            selected_mode=selected_mode,
            scores_by_benchmark_mode=scores_by_benchmark_mode,
            benchmark_mode=parsed.benchmark_mode,
        ),
    )
    return response.json(finalized)


async def _resolve_provider_score_query(
    session: Any,
    npi: str,
    args: Mapping[str, Any],
    raw_query_by_name: Mapping[str, Any],
    schema: str,
) -> tuple[_ProviderScoreQuery, tuple[tuple[str, str], ...]]:
    provider_npi = parse_int(npi, "npi", minimum=1)
    (
        year,
        benchmark_mode,
        specialty_key,
        taxonomy_code,
        procedure_codes,
        procedure_code_system,
        procedure_match_threshold,
        variants_scope,
        plan_release_id,
    ) = _parse_provider_score_args(args, raw_query_by_name)
    commercial_codes = (
        await resolve_commercial_requested_codes(
            session,
            procedure_codes,
            procedure_code_system,
            schema=schema,
        )
        if plan_release_id and procedure_codes
        else ()
    )
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")
    return (
        _ProviderScoreQuery(
            provider_npi=provider_npi,
            year=year,
            benchmark_mode=benchmark_mode,
            specialty_key=specialty_key,
            taxonomy_code=taxonomy_code,
            procedure_codes=procedure_codes,
            procedure_code_system=procedure_code_system,
            procedure_match_threshold=procedure_match_threshold,
            variants_scope=variants_scope,
            plan_release_id=plan_release_id,
        ),
        tuple(commercial_codes),
    )


async def execute_pricing_provider_score(
    request: Any,
    npi: str,
    raw_query_by_name: Mapping[str, Any],
    *,
    deps: ProviderScoreDeps,
) -> Any:
    """Return provider quality scores, including estimated data when observed scores are unavailable."""
    session = get_session(request)
    parsed, commercial_codes = await _resolve_provider_score_query(
        session, npi, request.args, raw_query_by_name, deps.schema
    )
    base_identity = ProviderQualityResponseIdentity(
        parsed.provider_npi,
        0,
        "",
        parsed.plan_release_id,
        commercial_codes,
        deps.schema,
        tuple(parsed.procedure_codes),
        parsed.procedure_code_system,
    )
    fallback_ctx = _ScoreFallbackContext(
        session=session,
        parsed=parsed,
        base_identity=base_identity,
        deps=deps,
    )
    has_override_requested = bool(
        parsed.specialty_key or parsed.taxonomy_code or parsed.procedure_codes or parsed.variants_scope is not None
    )
    if has_override_requested:
        return await _serve_override_provider_score(fallback_ctx)
    return await _serve_materialized_provider_score(fallback_ctx)
