# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pricing statistics, provider catalog listing/detail, and PTG2 candidate audit handlers."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import cache
from typing import Any

import sanic.exceptions
from sanic import response
from sanic.exceptions import InvalidUsage
from sqlalchemy import String, and_, case, cast, func, literal, or_, select

from api.address_source_filter import parse_min_address_sources
from api.endpoint.pagination import parse_pagination
from api.pricing.parsing import (
    MAX_LIMIT,
    apply_ordering,
    get_session,
    is_boolean_arg_enabled,
    normalize_order,
    normalize_provider_payload,
    parse_benchmark_mode,
    parse_float,
    parse_int,
    row_to_dict,
)
from api.pricing.responses import json_response
from api.provider_service_code_coverage import add_provider_service_summary
from api.ptg2_candidate_audit import PTG2_CANDIDATE_AUDIT_HEADER
from api.ptg2_candidate_audit_capacity import (
    PTG2_CANDIDATE_AUDIT_PARTITION_MAX_RETAINED_DECODED_BYTES,
    CandidateAuditProcessAdmission,
    CandidateAuditProcessAdmissionError,
    CandidateAuditProcessConfigurationError,
)
from api.ptg2_shared_blocks import PTG2SharedBlockError
from process.ptg_parts.ptg2_candidate_audit_batch_contract import (
    PTG2_AUDIT_BATCH_RESPONSE_CONTRACT,
    matched_audit_batch_digest,
    parse_audit_batch_request,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_partitioned_candidate_audit_contract import (
    PTG2_PARTITIONED_CANDIDATE_AUDIT_MAX_REQUEST_BYTES,
    PTG2_PARTITIONED_CANDIDATE_AUDIT_REQUEST_CONTRACT,
    build_partitioned_candidate_audit_result,
    parse_partitioned_candidate_audit_request,
)


@dataclass(frozen=True)
class ProviderCatalogDeps:
    """Runtime dependencies injected from ``api.endpoint.pricing``."""

    db: Any
    gather_reader_calls: Callable[..., Awaitable[Any]]
    provider_table: Any
    provider_procedure_table: Any
    location_table: Any
    provider_enrichment_summary_table: Any
    npi_data_table: Any
    quality_score_table: Any
    quality_score_table_name: str
    is_table_available: Callable[..., Awaitable[bool]]
    resolve_year: Callable[..., Awaitable[tuple[int, str]]]
    resolve_quality_benchmark_mode: Callable[..., Awaitable[tuple[str, str]]]
    provider_type_filter_clause: Callable[..., Awaitable[tuple[Any | None, dict[str, Any] | None]]]
    pricing_provider_list_where: Callable[..., Awaitable[tuple[Any, dict[str, Any] | None]]]
    pricing_provider_list_query: Callable[..., Awaitable[tuple[Any, str, str, str | None, str | None]]]
    pricing_provider_list_total: Callable[..., Awaitable[int]]
    pricing_provider_list_page: Callable[..., Awaitable[dict[str, Any]]]
    pricing_provider_list_document: Callable[..., dict[str, Any]]
    split_enrichment_context: Callable[[], Any]
    enrich_provider_list_split_pillars: Callable[..., Awaitable[Any]]
    attach_candidate_audit_access: Callable[..., Any]
    audit_occurrences_payload: Callable[..., Awaitable[Any]]
    candidate_audit_batch_raw_limit: Callable[[], int]
    candidate_audit_process_admission: Callable[[], CandidateAuditProcessAdmission]
    candidate_audit_partition_weight: Callable[[int], int]
    read_once_block_io_map: Callable[[Any], dict[str, int]]
    candidate_audit_batch_access: Callable[[Any, Any], Any]
    require_candidate_audit_batch_auth: Callable[[Any], None]
    validate_candidate_audit_batch_counts: Callable[[Any, Any], None]
    candidate_audit_batch_response_map: Callable[..., dict[str, Any]]
    partitioned_candidate_audit_response: Callable[..., Awaitable[dict[str, Any]]]
    candidate_audit_access_from_verified_request: Callable[..., Any]
    require_control_auth: Callable[[Any], Any]
    shared_block_read_once_scope: Callable[..., Any]
    audit_candidate_partition: Callable[..., Awaitable[Any]]
    audit_candidate_source_witness_batch: Callable[..., Awaitable[Any]]
    get_session: Callable[[Any], Any] = get_session
    json_response: Callable[..., Any] = json_response


async def execute_pricing_statistics(request: Any, *, deps: ProviderCatalogDeps) -> Any:
    """Return aggregate provider and pricing statistics for the selected dataset."""
    session = deps.get_session(request)
    enrichment_table = deps.provider_enrichment_summary_table
    npi_table = deps.npi_data_table
    provider_proc_table = deps.provider_procedure_table
    proc_location_table = deps.location_table
    medicare_individuals_stmt = (
        select(func.count())
        .select_from(enrichment_table.join(npi_table, npi_table.c.npi == enrichment_table.c.npi))
        .where(
            enrichment_table.c.has_medicare_claims.is_(True),
            npi_table.c.entity_type_code == 1,
        )
    )
    providers_with_procedures_stmt = select(func.count(func.distinct(provider_proc_table.c.npi)))
    procedure_codes_stmt = select(func.count(func.distinct(provider_proc_table.c.procedure_code)))
    procedure_zip_codes_stmt = select(func.count(func.distinct(proc_location_table.c.zip5))).where(
        proc_location_table.c.zip5.is_not(None),
        func.length(func.trim(proc_location_table.c.zip5)) > 0,
    )

    (
        medicare_individuals_result,
        providers_with_procedures_result,
        procedure_codes_result,
        procedure_zip_codes_result,
    ) = await deps.gather_reader_calls(
        deps.db,
        session.execute(medicare_individuals_stmt),
        session.execute(providers_with_procedures_stmt),
        session.execute(procedure_codes_stmt),
        session.execute(procedure_zip_codes_stmt),
    )

    medicare_individuals = medicare_individuals_result.scalar()
    providers_with_procedures = providers_with_procedures_result.scalar()
    procedure_codes = procedure_codes_result.scalar()
    procedure_zip_codes = procedure_zip_codes_result.scalar()

    return response.json(
        {
            "medicare_individual_providers": int(medicare_individuals or 0),
            "providers_with_procedure_history": int(providers_with_procedures or 0),
            "procedure_codes_tracked": int(procedure_codes or 0),
            "procedure_zip_codes": int(procedure_zip_codes or 0),
        }
    )


async def pricing_provider_list_where(
    session: Any,
    args: Any,
    year: int,
    list_values_by_name: Mapping[str, Any],
    *,
    deps: ProviderCatalogDeps,
) -> tuple[Any, dict[str, Any] | None]:
    """Assemble the SQLAlchemy filter expression and provider-type resolution for provider listing."""
    providers_table = deps.provider_table
    filters = [providers_table.c.year == year]
    if parse_min_address_sources(args):
        filters.append(literal(False))
    if list_values_by_name["npi"] is not None:
        filters.append(providers_table.c.npi == list_values_by_name["npi"])
    if list_values_by_name["state"]:
        filters.append(func.upper(providers_table.c.state) == list_values_by_name["state"])
    if list_values_by_name["city"]:
        filters.append(func.lower(providers_table.c.city).like(f"%{list_values_by_name['city']}%"))
    provider_type_clause, provider_type_resolution = await deps.provider_type_filter_clause(
        session,
        args,
        providers_table.c.provider_type,
        list_values_by_name["specialty"],
    )
    if provider_type_clause is not None:
        filters.append(provider_type_clause)
    if list_values_by_name["query_text"]:
        query_like = f"%{list_values_by_name['query_text'].lower()}%"
        filters.append(
            or_(
                func.lower(providers_table.c.provider_name).like(query_like),
                func.lower(providers_table.c.provider_type).like(query_like),
                cast(providers_table.c.npi, String).like(f"%{list_values_by_name['query_text']}%"),
            )
        )
    if list_values_by_name["min_claims"] is not None:
        filters.append(providers_table.c.total_services >= list_values_by_name["min_claims"])
    if list_values_by_name["min_total_cost"] is not None:
        filters.append(providers_table.c.total_allowed_amount >= list_values_by_name["min_total_cost"])
    return and_(*filters), provider_type_resolution


def _quality_ordered_provider_query(
    providers_table: Any,
    scores_table: Any,
    where_clause: Any,
    benchmark_mode_used: str,
) -> Any:
    provider_with_scores = providers_table.outerjoin(
        scores_table,
        and_(
            scores_table.c.npi == providers_table.c.npi,
            scores_table.c.year == providers_table.c.year,
            scores_table.c.benchmark_mode == benchmark_mode_used,
        ),
    )
    tier_rank = case(
        (scores_table.c.tier == "high", 0),
        (scores_table.c.tier == "acceptable", 1),
        (scores_table.c.tier == "low", 2),
        else_=3,
    )
    return (
        select(providers_table)
        .select_from(provider_with_scores)
        .where(where_clause)
        .order_by(
            tier_rank.asc(),
            scores_table.c.score_0_100.desc().nulls_last(),
            scores_table.c.confidence_0_100.desc().nulls_last(),
            providers_table.c.npi.asc(),
        )
    )


async def pricing_provider_list_query(
    session: Any,
    year: int,
    where_clause: Any,
    benchmark_mode: str | None,
    order_by: str,
    order: str,
    *,
    deps: ProviderCatalogDeps,
) -> tuple[Any, str, str, str | None, str | None]:
    """Build the ordered provider listing query with optional quality tier-relevance join."""
    providers_table = deps.provider_table
    benchmark_mode_used = benchmark_mode
    benchmark_mode_source = "request" if benchmark_mode else None
    quality_order_available = order_by == "tier_relevance" and await deps.is_table_available(
        session, deps.quality_score_table_name
    )
    if quality_order_available:
        benchmark_mode_used, benchmark_mode_source = await deps.resolve_quality_benchmark_mode(
            session, year, benchmark_mode
        )
        query = _quality_ordered_provider_query(
            providers_table,
            deps.quality_score_table,
            where_clause,
            benchmark_mode_used,
        )
    else:
        if order_by == "tier_relevance":
            order_by = "total_allowed_amount"
        query = apply_ordering(
            select(providers_table).where(where_clause),
            order_by,
            order,
            {
                "npi": providers_table.c.npi,
                "provider_name": providers_table.c.provider_name,
                "total_services": providers_table.c.total_services,
                "total_allowed_amount": providers_table.c.total_allowed_amount,
                "total_beneficiaries": providers_table.c.total_beneficiaries,
                "total_claims": providers_table.c.total_services,
                "total_30day_fills": providers_table.c.total_distinct_hcpcs_codes,
                "total_day_supply": providers_table.c.total_submitted_charges,
                "total_drug_cost": providers_table.c.total_allowed_amount,
                "total_benes": providers_table.c.total_beneficiaries,
            },
        )
    return query, order_by, order, benchmark_mode_used, benchmark_mode_source


async def pricing_provider_list_total(session: Any, where_clause: Any, *, provider_table: Any) -> int:
    """Count total providers matching a provider listing predicate."""
    count_result = await session.execute(select(func.count()).select_from(provider_table).where(where_clause))
    return int(count_result.scalar() or 0)


async def pricing_provider_list_page(
    session: Any,
    query: Any,
    total: int,
    pagination: Any,
    include_legacy_fields: bool,
) -> dict[str, Any]:
    """Fetch and normalize one paginated slice of pricing providers."""
    query_result = await session.execute(query.limit(pagination.limit).offset(pagination.offset))
    return {
        "total": total,
        "items": [
            normalize_provider_payload(
                row_to_dict(provider_record),
                include_legacy=include_legacy_fields,
            )
            for provider_record in query_result
        ],
    }


def pricing_provider_list_document(
    page: Mapping[str, Any],
    pagination: Any,
    year: int,
    year_source: str,
    list_values_by_name: Mapping[str, Any],
    provider_type_resolution: dict[str, Any] | None,
    query_details: tuple[Any, str, str, str | None, str | None],
) -> dict[str, Any]:
    """Shape the paginated provider listing response envelope."""
    _query, order_by, order, benchmark_mode_used, benchmark_mode_source = query_details
    return {
        "items": page["items"],
        "pagination": {
            "total": page["total"],
            "limit": pagination.limit,
            "offset": pagination.offset,
            "page": pagination.page,
        },
        "query": {
            "year": year,
            "year_used": year,
            "year_source": year_source,
            "benchmark_mode": benchmark_mode_used,
            "benchmark_mode_source": benchmark_mode_source,
            "npi": list_values_by_name["npi"],
            "state": list_values_by_name["state"] or None,
            "city": list_values_by_name["city"] or None,
            "specialty": list_values_by_name["specialty"] or None,
            "provider_type_resolution": provider_type_resolution,
            "q": list_values_by_name["query_text"] or None,
            "min_claims": list_values_by_name["min_claims"],
            "min_total_cost": list_values_by_name["min_total_cost"],
            "include_legacy_fields": list_values_by_name["include_legacy_fields"],
            "order_by": order_by,
            "order": order,
        },
    }


def _parse_provider_list_filters(args: Any) -> dict[str, Any]:
    return {
        "npi": parse_int(args.get("npi") or None, "npi", minimum=1),
        "min_claims": parse_float(args.get("min_claims"), "min_claims", minimum=0),
        "min_total_cost": parse_float(args.get("min_total_cost"), "min_total_cost", minimum=0),
        "include_legacy_fields": is_boolean_arg_enabled(
            args.get("include_legacy_fields"), "include_legacy_fields", default=False
        ),
        "benchmark_mode": parse_benchmark_mode(args.get("benchmark_mode"), "benchmark_mode"),
        "query_text": str(args.get("q", "")).strip(),
        "state": str(args.get("state", "")).strip().upper(),
        "city": str(args.get("city", "")).strip().lower(),
        "specialty": str(args.get("specialty", "")).strip().lower(),
    }


async def execute_list_pricing_providers(request: Any, *, deps: ProviderCatalogDeps) -> Any:
    """List providers matching pricing filters, quality ordering, and pagination parameters."""
    session = deps.get_session(request)
    args = request.args
    parse_min_address_sources(args)
    pagination = parse_pagination(args, default_limit=25, max_limit=MAX_LIMIT)
    list_values_by_name = _parse_provider_list_filters(args)
    order = normalize_order(args.get("order"))
    order_by = str(args.get("order_by") or "total_allowed_amount")
    year, year_source = await deps.resolve_year(
        session, deps.provider_table, parse_int(args.get("year"), "year", minimum=2013)
    )
    where_clause, provider_type_resolution = await deps.pricing_provider_list_where(
        session, args, year, list_values_by_name
    )
    total = await deps.pricing_provider_list_total(session, where_clause)
    query_details = await deps.pricing_provider_list_query(
        session,
        year,
        where_clause,
        list_values_by_name["benchmark_mode"],
        order_by,
        order,
    )
    query = query_details[0]
    page = await deps.pricing_provider_list_page(
        session,
        query,
        total,
        pagination,
        list_values_by_name["include_legacy_fields"],
    )
    await deps.enrich_provider_list_split_pillars(
        session,
        provider_items=page["items"],
        year=year,
        benchmark_mode=list_values_by_name["benchmark_mode"],
        ctx=deps.split_enrichment_context(),
    )
    return response.json(
        deps.pricing_provider_list_document(
            page,
            pagination,
            year,
            year_source,
            list_values_by_name,
            provider_type_resolution,
            query_details,
        )
    )


async def execute_get_pricing_provider(request: Any, npi: str, *, deps: ProviderCatalogDeps) -> Any:
    """Return one provider's pricing summary, service count, and location count."""
    session = deps.get_session(request)
    args = request.args
    minimum_sources = parse_min_address_sources(args)

    provider_npi = parse_int(npi, "npi", minimum=1)
    year = parse_int(args.get("year"), "year", minimum=2013)
    include_legacy_fields = is_boolean_arg_enabled(
        args.get("include_legacy_fields"), "include_legacy_fields", default=False
    )
    if provider_npi is None:
        raise InvalidUsage("Path parameter 'npi' must be provided")

    providers_table = deps.provider_table
    provider_proc_table = deps.provider_procedure_table
    proc_location_table = deps.location_table
    year, year_source = await deps.resolve_year(session, providers_table, year)
    provider_result = await session.execute(
        select(providers_table).where(and_(providers_table.c.npi == provider_npi, providers_table.c.year == year))
    )
    provider_row = provider_result.first()
    if provider_row is None:
        raise sanic.exceptions.NotFound("Provider not found")

    service_count_result = await session.execute(
        select(func.count())
        .select_from(provider_proc_table)
        .where(and_(provider_proc_table.c.npi == provider_npi, provider_proc_table.c.year == year)),
    )
    location_count_result = await session.execute(
        select(func.count(func.distinct(proc_location_table.c.location_key)))
        .select_from(proc_location_table)
        .where(
            and_(
                proc_location_table.c.npi == provider_npi,
                proc_location_table.c.year == year,
                *([literal(False)] if minimum_sources else []),
            )
        ),
    )
    provider_payload = normalize_provider_payload(
        row_to_dict(provider_row),
        include_legacy=include_legacy_fields,
    )
    if minimum_sources:
        for field in ("city", "state", "zip5", "country"):
            provider_payload.pop(field, None)
        provider_payload["locations"] = []
    provider_payload["year_used"] = year
    provider_payload["year_source"] = year_source
    add_provider_service_summary(provider_payload, service_count_result.scalar(), location_count_result.scalar())
    return response.json(provider_payload)


async def execute_list_audit_occurrences(request: Any, *, deps: ProviderCatalogDeps) -> Any:
    """Page a persisted, deterministic exact-source audit sample."""
    args = request.args
    audit_arg_map = {
        "plan_id": args.get("plan_id"),
        "snapshot_id": args.get("snapshot_id"),
        "mode": args.get("mode"),
        "order_by": args.get("order_by"),
        "order": args.get("order"),
        "limit": args.get("limit"),
        "offset": args.get("offset"),
        "plan_market_type": args.get("plan_market_type"),
        "source_key": args.get("source_key"),
    }
    deps.attach_candidate_audit_access(request, audit_arg_map)
    audit_payload = await deps.audit_occurrences_payload(deps.get_session(request), audit_arg_map)
    return deps.json_response(audit_payload)


def candidate_audit_batch_raw_limit(configured_limit: int) -> int:
    """Validate and cap the per-request candidate audit raw-byte limit."""
    if configured_limit < 1:
        raise PTG2SharedBlockError("candidate audit batch raw-byte limit must be positive")
    return min(configured_limit, 2 * 1024 * 1024 * 1024)


def candidate_audit_process_limit(configured_limit: int) -> int:
    """Return the configured process-wide concurrent audit allowance."""
    try:
        CandidateAuditProcessAdmission(configured_limit)
    except (TypeError, ValueError) as exc:
        raise CandidateAuditProcessConfigurationError("candidate audit process-byte limit is invalid") from exc
    return configured_limit


@cache
def candidate_audit_process_admission_for_limit(
    maximum_bytes: int,
) -> CandidateAuditProcessAdmission:
    """Share one weighted gate for each process configuration."""
    return CandidateAuditProcessAdmission(maximum_bytes)


def candidate_audit_partition_weight(raw_limit: int) -> int:
    """Reserve both independent raw and decoded request allowances."""
    return raw_limit + PTG2_CANDIDATE_AUDIT_PARTITION_MAX_RETAINED_DECODED_BYTES


def read_once_block_io_map(read_once_scope: Any) -> dict[str, int]:
    """Assert single-pass block execution and return the recorded I/O ledger."""
    read_once_scope.assert_processed_once()
    return read_once_scope.ledger


def candidate_audit_batch_access(request: Any, raw_request: Any, *, deps: ProviderCatalogDeps) -> Any:
    """Resolve verified candidate audit access from a JSON batch request body."""
    if not isinstance(raw_request, Mapping):
        raise InvalidUsage("audit_batch_request_fields_invalid")
    audit_arg_map = {
        "snapshot_id": raw_request.get("snapshot_id"),
        "source_key": raw_request.get("source_key"),
        "plan_id": raw_request.get("plan_id"),
        "plan_market_type": raw_request.get("plan_market_type"),
    }
    candidate_access = deps.candidate_audit_access_from_verified_request(
        request,
        audit_arg_map,
    )
    if candidate_access is None:
        raise sanic.exceptions.Forbidden("candidate audit access is required")
    return candidate_access


def require_candidate_audit_batch_auth(request: Any, *, deps: ProviderCatalogDeps) -> None:
    """Require candidate audit header presence and control-plane authentication."""
    headers = getattr(request, "headers", {}) or {}
    if not str(headers.get(PTG2_CANDIDATE_AUDIT_HEADER) or "").strip():
        raise sanic.exceptions.Forbidden("candidate audit access is required")
    deps.require_control_auth(request)


def validate_candidate_audit_batch_counts(batch_result: Any, audit_request: Any) -> None:
    """Require complete witness and persisted-coordinate validation counts."""
    if batch_result.matched_challenge_count != audit_request.challenge_count:
        raise PTG2ManifestArtifactError("PTG2 candidate audit returned an incomplete match count")
    if batch_result.validated_persisted_audit_occurrence_count != batch_result.persisted_audit_occurrence_count:
        raise PTG2ManifestArtifactError("PTG2 candidate audit returned an incomplete persisted occurrence count")


def candidate_audit_batch_response_map(
    audit_request: Any,
    batch_result: Any,
    block_io_map: Mapping[str, int],
    duration_ms: float,
) -> dict[str, Any]:
    """Build the redacted aggregate response for one completed candidate audit."""
    return {
        "contract": PTG2_AUDIT_BATCH_RESPONSE_CONTRACT,
        "request_digest": audit_request.request_digest,
        "challenge_count": audit_request.challenge_count,
        "unique_challenge_count": batch_result.unique_challenge_count,
        "matched_challenge_count": batch_result.matched_challenge_count,
        "persisted_audit_occurrence_count": batch_result.persisted_audit_occurrence_count,
        "validated_persisted_audit_occurrence_count": batch_result.validated_persisted_audit_occurrence_count,
        "matched_challenge_digest": matched_audit_batch_digest(
            audit_request.request_digest,
            batch_result.matched_challenge_count,
        ),
        "duration_ms": duration_ms,
        "block_io": block_io_map,
        "witness_io": dict(batch_result.witness_io),
        "candidate_processing_io": dict(batch_result.candidate_processing_io),
    }


async def partitioned_candidate_audit_response(
    request: Any,
    raw_request: Mapping[str, Any],
    candidate_access: Any,
    *,
    deps: ProviderCatalogDeps,
) -> dict[str, Any]:
    """Evaluate one explicit max-100 partition and return its bound proof."""
    try:
        audit_request = parse_partitioned_candidate_audit_request(raw_request)
    except ValueError as exc:
        raise InvalidUsage(str(exc)) from exc
    started_at = time.perf_counter()
    admission_lease = None
    try:
        raw_limit = deps.candidate_audit_batch_raw_limit()
        admission_lease = await deps.candidate_audit_process_admission().acquire(
            deps.candidate_audit_partition_weight(raw_limit)
        )
        with deps.shared_block_read_once_scope(
            max_retained_raw_bytes=raw_limit,
        ) as read_once_scope:
            batch_result = await deps.audit_candidate_partition(
                deps.get_session(request),
                audit_request,
                candidate_access,
            )
            block_io_map = deps.read_once_block_io_map(read_once_scope)
    except (
        CandidateAuditProcessAdmissionError,
        CandidateAuditProcessConfigurationError,
    ) as exc:
        raise sanic.exceptions.ServiceUnavailable(str(exc)) from exc
    except (PTG2ManifestArtifactError, PTG2SharedBlockError) as exc:
        raise InvalidUsage(str(exc)) from exc
    finally:
        if admission_lease is not None:
            admission_lease.release()
    partition_result = build_partitioned_candidate_audit_result(
        request=audit_request,
        matched_source_occurrence_count=batch_result.matched_challenge_count,
        validated_persisted_occurrence_count=batch_result.validated_persisted_audit_occurrence_count,
        duration_ms=round((time.perf_counter() - started_at) * 1_000, 3),
        block_io=block_io_map,
        candidate_processing_io=batch_result.candidate_processing_io,
    )
    return partition_result.payload


async def execute_audit_source_witness_batch(request: Any, *, deps: ProviderCatalogDeps) -> Any:
    """Verify one legacy witness batch or one explicit bounded audit partition."""
    request_body_bytes = len(request.body or b"")
    if request_body_bytes > PTG2_PARTITIONED_CANDIDATE_AUDIT_MAX_REQUEST_BYTES:
        raise InvalidUsage("candidate audit batch request is too large")
    deps.require_candidate_audit_batch_auth(request)
    raw_request = request.json
    is_partitioned = (
        isinstance(raw_request, Mapping)
        and raw_request.get("contract") == PTG2_PARTITIONED_CANDIDATE_AUDIT_REQUEST_CONTRACT
    )
    if not is_partitioned and request_body_bytes > 64 * 1024:
        raise InvalidUsage("candidate audit batch request is too large")
    candidate_access = deps.candidate_audit_batch_access(request, raw_request)
    if is_partitioned:
        return deps.json_response(
            await deps.partitioned_candidate_audit_response(
                request,
                raw_request,
                candidate_access,
            )
        )
    try:
        audit_request = parse_audit_batch_request(raw_request)
    except ValueError as exc:
        raise InvalidUsage(str(exc)) from exc
    started_at = time.perf_counter()
    try:
        with deps.shared_block_read_once_scope(
            max_retained_raw_bytes=deps.candidate_audit_batch_raw_limit(),
        ) as read_once_scope:
            batch_result = await deps.audit_candidate_source_witness_batch(
                deps.get_session(request),
                audit_request,
                candidate_access,
            )
            deps.validate_candidate_audit_batch_counts(batch_result, audit_request)
            block_io_map = deps.read_once_block_io_map(read_once_scope)
    except (PTG2ManifestArtifactError, PTG2SharedBlockError) as exc:
        raise InvalidUsage(str(exc)) from exc
    duration_ms = round((time.perf_counter() - started_at) * 1_000, 3)
    return deps.json_response(
        deps.candidate_audit_batch_response_map(
            audit_request,
            batch_result,
            block_io_map,
            duration_ms,
        )
    )
