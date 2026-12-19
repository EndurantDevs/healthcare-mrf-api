# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Online commercial PTG cost-efficiency lookup, caching, and overlay composition."""

from __future__ import annotations

import logging
import re
import time
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import sanic.exceptions
from sqlalchemy import and_, func, select, text, union

from api.plan_release_serving import (
    PlanReleaseServingSelection,
    annotate_plan_release_response,
)
from api.plan_release_serving_resolution import (
    PLAN_RELEASE_RESOLUTION_NOT_FOUND,
    PLAN_RELEASE_RESOLUTION_READY,
    resolve_plan_release_serving_resolution,
)
from api.provider_quality_scoring import _is_missing_schema_object_error
from api.provider_quality_split import _optional_query_savepoint
from api.reference_family_reads import claims_dictionary_tables
from process.provider_quality_parts.commercial_cost_scoring import (
    COMMERCIAL_MODEL_VERSION,
    MAX_REQUESTED_CODES,
    MIN_DEFAULT_BASKET_CODES,
    MIN_DEFAULT_WEIGHT_COVERAGE,
    MIN_PEER_N,
    CommercialBasketInputs,
    CommercialPlanStatusRequest,
    aggregate_commercial_basket,
    attach_commercial_plan_fallback,
    canonical_cpt_hcpcs_system,
    compute_commercial_cost_efficiency,
    effective_commercial_as_of_date,
    is_cpt_or_hcpcs_code,
    resolve_canonical_billing_class,
)

logger = logging.getLogger(__name__)

GENERATION_TABLE = "plan_cost_efficiency_generation"
POINTER_TABLE = "plan_cost_efficiency_pointer"
NPI_TABLE = "npi"

CONFLICTING_PLAN_RELEASE_SELECTORS = (
    "snapshot_id",
    "source_key",
    "plan_id",
    "plan_external_id",
    "plan_id_type",
    "market_type",
    "plan_market_type",
    "healthporta_plan_id",
    "healthporta_plan_ids",
)
_PLAN_RELEASE_ID_RE = re.compile(r"^hprelease_[0-9A-HJKMNP-TV-Z]{26}$")
_SAFE_SCHEMA_RE = re.compile(r"^plan_cost_gen_[0-9a-f]{16,32}$")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_BENCHMARK_CACHE_MAX_ENTRIES = 64
_LOOKUP_BUDGET_SECONDS = 1.5
_MIN_STEP_TIMEOUT_MS = 50
_CROSSWALK_SOURCE_SYSTEMS = ("CPT", "HCPCS")


@dataclass(frozen=True)
class BenchmarkEntry:
    """In-memory benchmark row cached per immutable commercial generation."""

    code_index: int
    code_system: str
    code: str
    billing_class: str
    is_eligible: bool
    peer_n: int
    p50_cents: int


@dataclass(frozen=True)
class GenerationBenchmarkCache:
    """Lookup tables for one immutable plan_cost_gen_* generation."""

    by_index: Mapping[int, BenchmarkEntry]
    by_class_system_code: Mapping[tuple[str, str, str], BenchmarkEntry]


@dataclass(frozen=True)
class ResolvedGeneration:
    """Verified ready commercial generation resolved from plan_cost_efficiency_pointer."""

    generation_id: str
    generation_schema: str
    binding_set_digest: str
    anchor_year: int
    rates_as_of: date
    valid_until: date | None


@dataclass(frozen=True)
class CommercialOverlayRequest:
    """Inputs for attaching commercial PTG cost-efficiency overlay to a score payload."""

    npi: int
    plan_release_id: str
    requested_procedure_codes: tuple[tuple[str, str] | str, ...]
    schema: str = "mrf"
    entity_type_code: int | None = None
    provider_class: str | None = None
    has_care_compare: bool = False
    as_of_date: date | None = None


_BENCHMARK_CACHE: OrderedDict[str, GenerationBenchmarkCache] = OrderedDict()


def clear_benchmark_cache() -> None:
    """Clear the process-local benchmark LRU cache (used by tests and maintenance)."""
    _BENCHMARK_CACHE.clear()


def _quote_ident(ident: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def _cents_from_numeric(value: Any) -> int:
    if value is None:
        return 0
    dec = Decimal(str(value))
    return int((dec * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def validate_score_plan_release_args(
    args: Mapping[str, Any],
    *,
    raw_plan_release_id: Any = None,
) -> str | None:
    """Validate optional plan_release_id and reject conflicting physical/plan selectors."""
    raw_value = raw_plan_release_id if raw_plan_release_id is not None else args.get("plan_release_id")
    if isinstance(raw_value, (list, tuple)):
        non_empty_values = [str(item).strip() for item in raw_value if str(item or "").strip()]
        if len(non_empty_values) > 1:
            raise sanic.exceptions.InvalidUsage("Parameter 'plan_release_id' must be a single value")
        normalized = non_empty_values[0] if non_empty_values else ""
    else:
        normalized = str(raw_value or "").strip()
    if not normalized:
        return None
    if not _PLAN_RELEASE_ID_RE.fullmatch(normalized):
        raise sanic.exceptions.InvalidUsage("Parameter 'plan_release_id' must be a valid canonical release ID")
    for selector in CONFLICTING_PLAN_RELEASE_SELECTORS:
        if str(args.get(selector) or "").strip():
            raise sanic.exceptions.InvalidUsage(f"Parameter 'plan_release_id' cannot be combined with '{selector}'")
    return normalized


def _normalize_code_identity(item: tuple[str, str] | str) -> tuple[str, str] | None:
    if isinstance(item, tuple) and len(item) == 2:
        raw_sys, raw_code = item
        code = str(raw_code or "").strip().upper()
        if not code:
            return None
        code_sys = canonical_cpt_hcpcs_system(code, str(raw_sys or "CPT").strip().upper())
        return code_sys, code
    code = str(item or "").strip().upper()
    if not code:
        return None
    return canonical_cpt_hcpcs_system(code), code


def normalize_requested_commercial_codes(
    raw_codes: Sequence[tuple[str, str] | str],
    *,
    code_system: str = "CPT",
    enforce_limit: bool = True,
) -> tuple[tuple[str, str], ...]:
    """Normalize, deduplicate, and optionally bound explicit procedure codes."""
    deduped_codes: list[tuple[str, str]] = []
    seen_codes: set[tuple[str, str]] = set()
    for raw_item in raw_codes:
        pair = (
            _normalize_code_identity(raw_item)
            if isinstance(raw_item, tuple)
            else _normalize_code_identity((code_system, str(raw_item)))
        )
        if pair is None or pair in seen_codes:
            continue
        seen_codes.add(pair)
        deduped_codes.append(pair)
    if enforce_limit and len(deduped_codes) > MAX_REQUESTED_CODES:
        raise sanic.exceptions.InvalidUsage(
            f"Parameter 'procedure_codes' supports at most {MAX_REQUESTED_CODES} unique codes with 'plan_release_id'"
        )
    return tuple(deduped_codes)


def _build_hp_crosswalk_union(code_crosswalk_table: Any, upper_codes: tuple[str, ...]) -> Any:
    upper_targets = tuple(_CROSSWALK_SOURCE_SYSTEMS)
    forward_stmt = select(
        func.upper(code_crosswalk_table.c.from_code).label("source_code"),
        func.upper(code_crosswalk_table.c.to_system).label("target_system"),
        func.upper(code_crosswalk_table.c.to_code).label("target_code"),
    ).where(
        and_(
            func.upper(code_crosswalk_table.c.from_system) == "HP_PROCEDURE_CODE",
            func.upper(code_crosswalk_table.c.from_code).in_(upper_codes),
            func.upper(code_crosswalk_table.c.to_system).in_(upper_targets),
        )
    )
    reverse_stmt = select(
        func.upper(code_crosswalk_table.c.to_code).label("source_code"),
        func.upper(code_crosswalk_table.c.from_system).label("target_system"),
        func.upper(code_crosswalk_table.c.from_code).label("target_code"),
    ).where(
        and_(
            func.upper(code_crosswalk_table.c.to_system) == "HP_PROCEDURE_CODE",
            func.upper(code_crosswalk_table.c.to_code).in_(upper_codes),
            func.upper(code_crosswalk_table.c.from_system).in_(upper_targets),
        )
    )
    return union(forward_stmt, reverse_stmt)


async def resolve_commercial_requested_codes(
    session: Any,
    procedure_codes: Sequence[str],
    procedure_code_system: str,
    *,
    schema: str = "mrf",
    enforce_limit: bool = True,
) -> tuple[tuple[str, str], ...]:
    """Resolve procedure_codes respecting procedure_code_system, mapping HP_PROCEDURE_CODE via code_crosswalk."""
    _ = schema
    clean_codes = [str(code or "").strip().upper() for code in procedure_codes if str(code or "").strip()]
    if not clean_codes:
        return ()
    norm_sys = str(procedure_code_system or "HP_PROCEDURE_CODE").strip().upper()
    if norm_sys != "HP_PROCEDURE_CODE":
        return normalize_requested_commercial_codes(clean_codes, code_system=norm_sys, enforce_limit=enforce_limit)

    code_crosswalk_table = claims_dictionary_tables(session)[1]
    mapped_by_input: dict[str, list[tuple[str, str]]] = {}
    xwalk_result = await _exec_optional(session, _build_hp_crosswalk_union(code_crosswalk_table, tuple(clean_codes)))
    if xwalk_result is not None:
        for xwalk_row in xwalk_result.mappings():
            src_code = str(xwalk_row["source_code"]).strip().upper()
            tgt_code = str(xwalk_row["target_code"]).strip().upper()
            tgt_sys = canonical_cpt_hcpcs_system(tgt_code, str(xwalk_row["target_system"]).strip().upper())
            mapped_by_input.setdefault(src_code, []).append((tgt_sys, tgt_code))

    resolved_pairs: list[tuple[str, str]] = []
    for code in clean_codes:
        mapped = mapped_by_input.get(code)
        if mapped:
            resolved_pairs.extend(sorted(set(mapped)))
        elif is_cpt_or_hcpcs_code(code):
            resolved_pairs.append((canonical_cpt_hcpcs_system(code), code))
        else:
            resolved_pairs.append(("HP_PROCEDURE_CODE", code))
    return normalize_requested_commercial_codes(resolved_pairs, enforce_limit=enforce_limit)


def _is_missing_commercial_schema_error(error: BaseException) -> bool:
    if _is_missing_schema_object_error(error):
        return True
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "3F000":
            return True
        msg = str(candidate).lower()
        if "invalidschemaname" in msg or ("schema " in msg and "does not exist" in msg):
            return True
    return False


async def _exec_optional(
    session: Any,
    statement: Any,
    params: Mapping[str, Any] | None = None,
) -> Any | None:
    """Execute one optional commercial query inside a savepoint, returning None only on missing schema objects."""
    try:
        async with _optional_query_savepoint(session):
            if params:
                return await session.execute(statement, dict(params))
            return await session.execute(statement)
    except Exception as error:
        if _is_missing_commercial_schema_error(error):
            return None
        raise


def _is_statement_timeout_error(error: BaseException) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "57014":
            return True
    msg = str(error).lower()
    return "statement timeout" in msg or "querycanceled" in msg


class _CommercialLookupBudget:
    """Aggregate deadline enforcing bounded PostgreSQL statement_timeout across lookup queries."""

    def __init__(self, session: Any, budget_seconds: float = _LOOKUP_BUDGET_SECONDS) -> None:
        self._session = session
        self._deadline = time.monotonic() + budget_seconds

    async def apply_remaining_timeout(self) -> None:
        """Apply remaining aggregate lookup budget as local PostgreSQL statement_timeout."""
        remaining_ms = int((self._deadline - time.monotonic()) * 1000.0)
        if remaining_ms < _MIN_STEP_TIMEOUT_MS:
            raise TimeoutError("canceling statement due to statement timeout")
        await self._session.execute(
            text("SELECT set_config('statement_timeout', :timeout_ms, true)"),
            {"timeout_ms": f"{remaining_ms}ms"},
        )


def _validate_resolved_generation_row(
    mapping: Mapping[str, Any] | None,
    selection: PlanReleaseServingSelection,
    *,
    as_of_date: date | None = None,
) -> ResolvedGeneration | None:
    if mapping is None:
        return None
    gen_schema = str(mapping.get("generation_schema") or "").strip()
    if not _SAFE_SCHEMA_RE.fullmatch(gen_schema):
        return None
    try:
        effective_as_of = effective_commercial_as_of_date(
            selection.release_month,
            selection.serving_revision_published_at,
            reference_date=as_of_date,
        )
    except ValueError:
        return None
    valid_until = mapping.get("valid_until")
    if isinstance(valid_until, date) and valid_until < effective_as_of:
        return None
    rates_as_of = mapping.get("rates_as_of")
    if isinstance(rates_as_of, date) and rates_as_of > effective_as_of:
        return None
    return ResolvedGeneration(
        generation_id=str(mapping["generation_id"]),
        generation_schema=gen_schema,
        binding_set_digest=str(mapping["binding_set_digest"]),
        anchor_year=int(mapping["anchor_year"]),
        rates_as_of=rates_as_of if isinstance(rates_as_of, date) else effective_as_of,
        valid_until=valid_until if isinstance(valid_until, date) else None,
    )


async def _load_resolved_generation(
    session: Any,
    *,
    schema: str,
    selection: PlanReleaseServingSelection,
    budget: _CommercialLookupBudget,
    as_of_date: date | None = None,
) -> ResolvedGeneration | None:
    """Resolve and validate the active commercial generation pointer for one serving revision."""
    await budget.apply_remaining_timeout()
    q_schema = _quote_ident(schema)
    sql = text(
        f"""
        SELECT g.generation_id, g.generation_schema, g.binding_set_digest,
               g.anchor_year, g.rates_as_of, g.valid_until
        FROM {q_schema}.{_quote_ident(POINTER_TABLE)} AS p
        JOIN {q_schema}.{_quote_ident(GENERATION_TABLE)} AS g
          ON g.generation_id = p.generation_id
        WHERE p.serving_revision_id = :serving_revision_id
          AND p.plan_release_id = :plan_release_id
          AND p.binding_set_digest = :binding_set_digest
          AND p.generation_schema = g.generation_schema
          AND g.binding_set_digest = :binding_set_digest
          AND g.model_version = :model_version
          AND g.status = 'ready'
        LIMIT 1
        """
    )
    pointer_result = await _exec_optional(
        session,
        sql,
        {
            "serving_revision_id": selection.serving_revision_id,
            "plan_release_id": selection.plan_release_id,
            "binding_set_digest": selection.binding_set_digest,
            "model_version": COMMERCIAL_MODEL_VERSION,
        },
    )
    if pointer_result is None:
        return None
    return _validate_resolved_generation_row(
        pointer_result.mappings().one_or_none(),
        selection,
        as_of_date=as_of_date,
    )


def _benchmark_precedence(entry: BenchmarkEntry) -> tuple[bool, int, bool]:
    return (entry.is_eligible, entry.peer_n, entry.code_system == "CPT")


async def _load_benchmark_cache(
    session: Any,
    generation: ResolvedGeneration,
    budget: _CommercialLookupBudget,
) -> GenerationBenchmarkCache | None:
    cached = _BENCHMARK_CACHE.get(generation.generation_id)
    if cached is not None:
        _BENCHMARK_CACHE.move_to_end(generation.generation_id)
        return cached
    await budget.apply_remaining_timeout()
    q_gen = _quote_ident(generation.generation_schema)
    sql = text(
        f"""
        SELECT code_index, code_system, code, billing_class, is_eligible, peer_n, p50
        FROM {q_gen}."benchmark"
        ORDER BY code_index ASC
        """
    )
    benchmark_result = await _exec_optional(session, sql)
    if benchmark_result is None:
        return None
    by_index: dict[int, BenchmarkEntry] = {}
    by_class_system_code: dict[tuple[str, str, str], BenchmarkEntry] = {}
    for benchmark_row in benchmark_result.mappings():
        code = str(benchmark_row["code"]).strip().upper()
        code_system = canonical_cpt_hcpcs_system(code, str(benchmark_row["code_system"]).strip().upper())
        entry = BenchmarkEntry(
            code_index=int(benchmark_row["code_index"]),
            code_system=code_system,
            code=code,
            billing_class=str(benchmark_row["billing_class"]).strip().lower(),
            is_eligible=bool(benchmark_row["is_eligible"]),
            peer_n=int(benchmark_row["peer_n"]),
            p50_cents=_cents_from_numeric(benchmark_row["p50"]),
        )
        by_index[entry.code_index] = entry
        lookup_key = (entry.billing_class, entry.code_system, entry.code)
        existing = by_class_system_code.get(lookup_key)
        if existing is None or _benchmark_precedence(entry) > _benchmark_precedence(existing):
            by_class_system_code[lookup_key] = entry
    cache = GenerationBenchmarkCache(by_index=by_index, by_class_system_code=by_class_system_code)
    _BENCHMARK_CACHE[generation.generation_id] = cache
    while len(_BENCHMARK_CACHE) > _BENCHMARK_CACHE_MAX_ENTRIES:
        _BENCHMARK_CACHE.popitem(last=False)
    return cache


async def _load_provider_commercial_rows(
    session: Any,
    generation: ResolvedGeneration,
    npi: int,
    budget: _CommercialLookupBudget,
) -> dict[str, dict[str, Any]]:
    await budget.apply_remaining_timeout()
    q_gen = _quote_ident(generation.generation_schema)
    sql = text(
        f"""
        SELECT npi, billing_class, basket_kind, log_rr, log_rr_mad,
               effective_code_n, weight_coverage, codes_considered,
               codes_matched, min_peer_n, code_indices, rate_cents
        FROM {q_gen}."provider"
        WHERE npi = :npi
        """
    )
    result = await _exec_optional(session, sql, {"npi": int(npi)})
    if result is None:
        return {}
    rows_by_class: dict[str, dict[str, Any]] = {}
    for row in result.mappings():
        bclass = str(row["billing_class"]).strip().lower()
        rows_by_class[bclass] = dict(row)
    return rows_by_class


async def _load_npi_entity_type(
    session: Any,
    schema: str,
    npi: int,
    budget: _CommercialLookupBudget,
) -> int | None:
    await budget.apply_remaining_timeout()
    sql = text(
        f"SELECT entity_type_code FROM {_quote_ident(schema)}.{_quote_ident(NPI_TABLE)} WHERE npi = :npi LIMIT 1"
    )
    result = await _exec_optional(session, sql, {"npi": int(npi)})
    if result is None:
        return None
    val = result.scalar_one_or_none()
    return int(val) if val is not None else None


def _match_requested_benchmark_entries(
    rate_by_index: Mapping[int, int],
    *,
    billing_class: str,
    requested_codes: Sequence[tuple[str, str]],
    benchmark_cache: GenerationBenchmarkCache,
) -> tuple[list[tuple[int, int, float, int]], bool, bool]:
    """Match explicit requested (code_system, code) pairs against provider rates and cached benchmarks."""
    matched_entries: list[tuple[int, int, float, int]] = []
    has_catalog_match = False
    has_insufficient_comparators = False
    for code_system, req_code in requested_codes:
        bench = benchmark_cache.by_class_system_code.get((billing_class, code_system, req_code))
        if bench is None:
            continue
        has_catalog_match = True
        prov_cents = rate_by_index.get(bench.code_index)
        if prov_cents is None:
            continue
        if not bench.is_eligible or bench.peer_n < MIN_PEER_N or bench.p50_cents <= 0:
            has_insufficient_comparators = True
            continue
        matched_entries.append((prov_cents, bench.p50_cents, 1.0, bench.peer_n))
    return matched_entries, has_catalog_match, has_insufficient_comparators


def _evaluate_requested_codes(
    provider_row: Mapping[str, Any],
    *,
    billing_class: str,
    requested_codes: Sequence[tuple[str, str]],
    benchmark_cache: GenerationBenchmarkCache,
    release_month: str | None,
) -> tuple[CommercialBasketInputs | None, CommercialPlanStatusRequest | None]:
    """Score explicit requested procedure codes or return the exact fallback plan status."""
    indices = provider_row.get("code_indices") or ()
    rates = provider_row.get("rate_cents") or ()
    rate_by_index = {int(idx): int(cents) for idx, cents in zip(indices, rates) if int(cents) > 0}
    matched_entries, has_catalog_match, has_insufficient_comparators = _match_requested_benchmark_entries(
        rate_by_index,
        billing_class=billing_class,
        requested_codes=requested_codes,
        benchmark_cache=benchmark_cache,
    )
    if matched_entries:
        basket = aggregate_commercial_basket(
            matched_entries,
            basket_kind="requested",
            billing_class=billing_class,
            codes_considered=len(requested_codes),
        )
        if basket is not None:
            return basket, None

    if has_insufficient_comparators:
        return None, CommercialPlanStatusRequest(
            release_month=release_month,
            status="insufficient_comparators",
            billing_class=billing_class,
            basket_kind="requested",
            codes_considered=len(requested_codes),
            codes_matched=0,
            extra_reasons=("commercial_insufficient_comparators",),
        )
    reason = (
        "provider_missing_requested_commercial_codes"
        if has_catalog_match
        else "requested_codes_not_in_commercial_catalog"
    )
    return None, CommercialPlanStatusRequest(
        release_month=release_month,
        status="no_requested_code_match",
        billing_class=billing_class,
        basket_kind="requested",
        codes_considered=len(requested_codes),
        codes_matched=0,
        extra_reasons=(reason,),
    )


def _evaluate_default_basket(
    provider_row: Mapping[str, Any],
    *,
    billing_class: str,
    release_month: str | None,
) -> tuple[CommercialBasketInputs | None, CommercialPlanStatusRequest | None]:
    codes_matched = int(provider_row.get("codes_matched") or 0)
    log_rr = provider_row.get("log_rr")
    min_peer_n = int(provider_row.get("min_peer_n") or 0)
    weight_coverage = float(provider_row.get("weight_coverage") or 0.0)
    if (
        codes_matched >= MIN_DEFAULT_BASKET_CODES
        and weight_coverage >= MIN_DEFAULT_WEIGHT_COVERAGE
        and log_rr is not None
        and min_peer_n >= MIN_PEER_N
    ):
        return (
            CommercialBasketInputs(
                basket_kind=str(provider_row.get("basket_kind") or "provider_commercial"),
                billing_class=billing_class,
                log_rr=float(log_rr),
                log_rr_mad=float(provider_row.get("log_rr_mad") or 0.0),
                effective_code_n=float(provider_row.get("effective_code_n") or codes_matched),
                weight_coverage=weight_coverage,
                codes_considered=int(provider_row.get("codes_considered") or codes_matched),
                codes_matched=codes_matched,
                min_peer_n=min_peer_n,
            ),
            None,
        )
    return None, CommercialPlanStatusRequest(
        release_month=release_month,
        status="insufficient_comparators" if provider_row.get("code_indices") else "no_eligible_rate",
        billing_class=billing_class,
        basket_kind=provider_row.get("basket_kind"),
        codes_considered=int(provider_row.get("codes_considered") or 0),
        codes_matched=0,
        extra_reasons=("commercial_no_eligible_rate",),
    )


def _overlay_target_document(
    doc: dict[str, Any],
    *,
    basket_inputs: CommercialBasketInputs | None,
    fallback_status: CommercialPlanStatusRequest | None,
    release_month: str | None,
) -> None:
    existing_ce = doc.get("cost_efficiency")
    if basket_inputs is not None:
        doc["cost_efficiency"] = compute_commercial_cost_efficiency(
            basket_inputs,
            release_month=release_month,
            medicare_cost_efficiency=existing_ce if isinstance(existing_ce, Mapping) else None,
        )
    elif fallback_status is not None:
        doc["cost_efficiency"] = attach_commercial_plan_fallback(
            existing_ce if isinstance(existing_ce, Mapping) else None,
            fallback_status,
        )


def _iter_response_score_documents(response_payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Collect top-level, mode, and variant score dictionaries for uniform overlay application."""
    target_docs: list[dict[str, Any]] = [response_payload]
    scores_by_mode = response_payload.get("scores_by_benchmark_mode")
    if isinstance(scores_by_mode, Mapping):
        target_docs.extend(doc for doc in scores_by_mode.values() if isinstance(doc, dict))
    variants_by_mode = response_payload.get("variants_by_benchmark_mode")
    if isinstance(variants_by_mode, Mapping):
        for variant_list in variants_by_mode.values():
            if isinstance(variant_list, list):
                target_docs.extend(doc for doc in variant_list if isinstance(doc, dict))
    return target_docs


def _apply_overlay_to_response_tree(
    response_payload: dict[str, Any],
    *,
    basket_inputs: CommercialBasketInputs | None,
    fallback_status: CommercialPlanStatusRequest | None,
    release_month: str | None,
) -> None:
    for score_doc in _iter_response_score_documents(response_payload):
        _overlay_target_document(
            score_doc,
            basket_inputs=basket_inputs,
            fallback_status=fallback_status,
            release_month=release_month,
        )


def _has_care_compare_payload(response_payload: Mapping[str, Any]) -> bool:
    clinical = response_payload.get("clinical_quality")
    if not isinstance(clinical, Mapping):
        return False
    return clinical.get("source") == "cms_care_compare" or bool(clinical.get("facility") or clinical.get("facilities"))


def _plan_status_result(
    selection: PlanReleaseServingSelection,
    *,
    status: str,
    codes_considered: int,
    reason: str,
) -> tuple[None, CommercialPlanStatusRequest]:
    return None, CommercialPlanStatusRequest(
        release_month=selection.release_month,
        status=status,
        codes_considered=codes_considered,
        extra_reasons=(reason,),
    )


async def _evaluate_requested_with_cache(
    session: Any,
    *,
    selection: PlanReleaseServingSelection,
    generation: ResolvedGeneration,
    provider_row: Mapping[str, Any],
    billing_class: str,
    requested_codes: Sequence[tuple[str, str]],
    budget: _CommercialLookupBudget,
) -> tuple[CommercialBasketInputs | None, CommercialPlanStatusRequest | None]:
    """Load benchmark cache lazily for explicit procedure_codes requests and evaluate them."""
    benchmark_cache = await _load_benchmark_cache(session, generation, budget)
    if benchmark_cache is None:
        return _plan_status_result(
            selection,
            status="not_ready",
            codes_considered=len(requested_codes),
            reason="commercial_plan_generation_not_ready",
        )
    return _evaluate_requested_codes(
        provider_row,
        billing_class=billing_class,
        requested_codes=requested_codes,
        benchmark_cache=benchmark_cache,
        release_month=selection.release_month,
    )


async def _resolve_commercial_evaluation(
    session: Any,
    *,
    selection: PlanReleaseServingSelection,
    request: CommercialOverlayRequest,
    has_care_compare: bool,
    budget: _CommercialLookupBudget,
) -> tuple[CommercialBasketInputs | None, CommercialPlanStatusRequest | None]:
    """Load active plan generation and evaluate commercial cost efficiency for one provider."""
    normalized_requested = normalize_requested_commercial_codes(request.requested_procedure_codes)
    generation = await _load_resolved_generation(
        session, schema=request.schema, selection=selection, budget=budget, as_of_date=request.as_of_date
    )
    if generation is None:
        return _plan_status_result(
            selection,
            status="not_ready",
            codes_considered=len(normalized_requested),
            reason="commercial_plan_generation_not_ready",
        )
    rows_by_class = await _load_provider_commercial_rows(session, generation, request.npi, budget)
    entity_type = request.entity_type_code
    if rows_by_class and entity_type is None:
        entity_type = await _load_npi_entity_type(session, request.schema, request.npi, budget)
    canonical_class = resolve_canonical_billing_class(
        entity_type_code=entity_type,
        provider_class=request.provider_class,
        has_care_compare=has_care_compare,
        available_classes=tuple(rows_by_class.keys()),
    )
    if canonical_class is None or canonical_class not in rows_by_class:
        return _plan_status_result(
            selection,
            status="no_eligible_rate",
            codes_considered=len(normalized_requested),
            reason="commercial_no_eligible_rate",
        )
    provider_row = rows_by_class[canonical_class]
    if normalized_requested:
        return await _evaluate_requested_with_cache(
            session,
            selection=selection,
            generation=generation,
            provider_row=provider_row,
            billing_class=canonical_class,
            requested_codes=normalized_requested,
            budget=budget,
        )
    return _evaluate_default_basket(provider_row, billing_class=canonical_class, release_month=selection.release_month)


async def _run_with_bounded_db_timeout(session: Any, coro_factory: Any) -> Any:
    """Run commercial DB reads inside a savepoint with an aggregate deadline and restored timeout."""
    budget = _CommercialLookupBudget(session)
    begin_nested = getattr(session, "begin_nested", None)
    if not callable(begin_nested):
        return await coro_factory(budget)
    prev_result = await session.execute(text("SELECT current_setting('statement_timeout')"))
    previous_timeout = prev_result.scalar_one_or_none() if hasattr(prev_result, "scalar_one_or_none") else None
    try:
        async with begin_nested():
            return await coro_factory(budget)
    finally:
        if previous_timeout is not None:
            await session.execute(
                text("SELECT set_config('statement_timeout', :prev_timeout, true)"),
                {"prev_timeout": str(previous_timeout)},
            )


async def apply_commercial_cost_overlay(
    session: Any,
    response_payload: dict[str, Any],
    *,
    request: CommercialOverlayRequest,
) -> dict[str, Any]:
    """Resolve canonical plan release and attach commercial PTG cost_efficiency overlay."""
    resolution = await resolve_plan_release_serving_resolution(
        session,
        request.plan_release_id,
        projection_only=True,
    )
    if resolution.state == PLAN_RELEASE_RESOLUTION_NOT_FOUND:
        raise sanic.exceptions.NotFound("Published plan release was not found")
    if resolution.state != PLAN_RELEASE_RESOLUTION_READY or resolution.selection is None:
        raise sanic.exceptions.ServiceUnavailable("Canonical plan release is temporarily unavailable")

    selection = resolution.selection
    annotate_plan_release_response(response_payload, selection)
    has_care_compare = request.has_care_compare or _has_care_compare_payload(response_payload)
    provider_class = request.provider_class or response_payload.get("provider_class")
    effective_req = CommercialOverlayRequest(
        npi=request.npi,
        plan_release_id=request.plan_release_id,
        requested_procedure_codes=request.requested_procedure_codes,
        schema=request.schema,
        entity_type_code=request.entity_type_code,
        provider_class=str(provider_class) if provider_class else None,
        has_care_compare=has_care_compare,
        as_of_date=request.as_of_date,
    )
    try:
        basket_inputs, fallback_status = await _run_with_bounded_db_timeout(
            session,
            lambda budget: _resolve_commercial_evaluation(
                session,
                selection=selection,
                request=effective_req,
                has_care_compare=has_care_compare,
                budget=budget,
            ),
        )
    except Exception as error:
        if not _is_statement_timeout_error(error):
            raise
        basket_inputs = None
        fallback_status = CommercialPlanStatusRequest(
            release_month=selection.release_month,
            status="timeout",
            codes_considered=len(request.requested_procedure_codes),
            extra_reasons=("commercial_lookup_timeout",),
        )
    _apply_overlay_to_response_tree(
        response_payload,
        basket_inputs=basket_inputs,
        fallback_status=fallback_status,
        release_month=selection.release_month,
    )
    return response_payload
