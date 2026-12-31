# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider profile, taxonomy, observations, plans-by-NPI, and batch boundary helpers."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sanic import response
from sqlalchemy import select

import api.plan_scope_selection as plan_scope_selection
from api.address_score_filter import is_strict_address_score, parse_min_address_score_with_flag
from api.address_source_filter import parse_min_address_sources
from api.npi import npi_endpoint
from api.npi_address_score_helpers import _provider_profile_query_args
from api.provider_profile import _without_uncounted_postal_addresses
from api.provider_profile_composer_parts import profile_query_flags
from api.telehealth_filter import is_telehealth_included, parse_include_telehealth_with_flag
from db.models import Issuer, NPIDataTaxonomy, NUCCTaxonomy, PlanNPIRaw
from process.florida_mqa_profile import STANDARD_CATEGORIES


async def run_full_taxonomy_list(_request: Any, npi: Any) -> Any:
    """Return all NUCC taxonomy details attached to one NPI."""
    ep = npi_endpoint()
    taxonomy_rows: list[dict[str, Any]] = []
    normalized_npi = int(npi)
    stmt = (
        select(NPIDataTaxonomy, NUCCTaxonomy)
        .where(NPIDataTaxonomy.npi == normalized_npi)
        .where(NUCCTaxonomy.code == NPIDataTaxonomy.healthcare_provider_taxonomy_code)
    )
    query_result = await ep.db.execute(stmt)
    for taxonomy, nucc in query_result.all():
        taxonomy_entry = taxonomy.to_json_dict()
        taxonomy_entry["nucc_taxonomy"] = nucc.to_json_dict()
        taxonomy_rows.append(taxonomy_entry)
    return response.json(taxonomy_rows)


@dataclass(frozen=True)
class _ProviderProfileQuery:
    include_evidence: bool
    include_sensitive: bool
    page_category: str | None
    requested_generation_id: str | None
    page_limit: int
    page_offset: int
    requested_categories: tuple[str, ...]
    min_address_sources: int = 0
    min_address_score: int = 0
    strict_address_score: bool = False
    include_telehealth: bool = False
    include_sources: bool = False
    debug: bool = False
    has_explicit_category_filter: bool = False


class _ProviderProfileQueryError(ValueError):
    def __init__(
        self,
        error_code: str,
        message: str,
        *,
        status: int = 400,
        **details_by_key: Any,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.response_by_key = {
            "error": error_code,
            "message": message,
            **details_by_key,
        }


def _provider_profile_error_response(
    error_code: str,
    message: str,
    *,
    status: int = 400,
    **details_by_key: Any,
) -> Any:
    return response.json(
        {"error": error_code, "message": message, **details_by_key},
        status=status,
    )


def _provider_profile_generation_id(request_args: Any) -> str | None:
    generation_id = npi_endpoint()._normalize_text_filter(
        request_args.get("generation_id"),
        param_name="generation_id",
        max_length=64,
    )
    if generation_id is None:
        return None
    generation_id = generation_id.lower()
    if re.fullmatch(r"[0-9a-f]{64}", generation_id) is None:
        raise _ProviderProfileQueryError(
            "invalid_profile_generation_id",
            "generation_id must be a 64-character hexadecimal value",
        )
    return generation_id


def _assert_provider_profile_query_scope(
    request_args: Any,
    page_category: str | None,
    requested_generation_id: str | None,
    raw_categories: Any,
) -> None:
    if page_category and raw_categories:
        raise _ProviderProfileQueryError(
            "conflicting_profile_parameters",
            "category and categories cannot be used together",
        )
    has_page_window = any(
        request_args.get(parameter_name) not in (None, "", "null") for parameter_name in ("limit", "offset")
    )
    if has_page_window and page_category is None:
        raise _ProviderProfileQueryError(
            "profile_category_required",
            "limit and offset require the category parameter",
        )
    if requested_generation_id and page_category is None:
        raise _ProviderProfileQueryError(
            "profile_category_required",
            "generation_id requires the category parameter",
        )


def _provider_profile_requested_categories(
    raw_categories: Any,
    page_category: str | None,
) -> tuple[str, ...]:
    requested_categories = (
        (page_category,)
        if page_category
        else tuple(field_value.strip() for field_value in str(raw_categories).split(",") if field_value.strip())
        if raw_categories
        else tuple(STANDARD_CATEGORIES)
    )
    unknown_categories = sorted(set(requested_categories) - set(STANDARD_CATEGORIES))
    if unknown_categories:
        raise _ProviderProfileQueryError(
            "invalid_profile_categories",
            "unknown provider profile categories",
            unknown_categories=unknown_categories,
            allowed_categories=list(STANDARD_CATEGORIES),
        )
    return requested_categories


def _provider_profile_query_from_args(request_args: Any) -> _ProviderProfileQuery:
    ep = npi_endpoint()
    page_category = ep._normalize_text_filter(request_args.get("category"), param_name="category", max_length=64)
    requested_generation_id = _provider_profile_generation_id(request_args)
    raw_categories = request_args.get("categories")
    _assert_provider_profile_query_scope(request_args, page_category, requested_generation_id, raw_categories)
    include_evidence, include_sources, is_debug, has_explicit_category_filter = profile_query_flags(
        request_args,
        page_category,
        raw_categories,
        ep._is_truthy_arg,
    )
    return _ProviderProfileQuery(
        min_address_sources=parse_min_address_sources(request_args),
        min_address_score=parse_min_address_score_with_flag(request_args)[0],
        strict_address_score=is_strict_address_score(request_args),
        include_telehealth=is_telehealth_included(request_args),
        include_evidence=include_evidence,
        include_sources=include_sources,
        debug=is_debug,
        has_explicit_category_filter=has_explicit_category_filter,
        include_sensitive=ep._is_truthy_arg(request_args.get("include_sensitive"), default=False),
        page_category=page_category,
        requested_generation_id=requested_generation_id,
        page_limit=ep._parse_bounded_int(
            request_args.get("limit"), param_name="limit", default=25, minimum=1, maximum=50
        ),
        page_offset=ep._parse_bounded_int(
            request_args.get("offset"), param_name="offset", default=0, minimum=0, maximum=1_000_000
        ),
        requested_categories=_provider_profile_requested_categories(raw_categories, page_category),
    )


def _compose_requested_provider_profile(
    normalized_npi: int,
    state_projection: Mapping[str, Any] | None,
    fhir_record_by_key: Mapping[str, Any] | None,
    query: _ProviderProfileQuery,
) -> dict[str, Any] | None:
    ep = npi_endpoint()
    compose_kwargs: dict[str, Any] = {
        "state_projection": state_projection,
        "fhir_profile": (fhir_record_by_key.get("profile") if fhir_record_by_key else None),
        "requested_categories": list(query.requested_categories),
        "include_sensitive": query.include_sensitive,
        "page_category": query.page_category,
        "page_limit": query.page_limit,
        "page_offset": query.page_offset,
    }
    if query.min_address_sources:
        profile_by_key = ep.compose_source_filtered_profile(
            normalized_npi,
            min_address_sources=query.min_address_sources,
            include_telehealth=query.include_telehealth,
            **compose_kwargs,
        )
    elif query.include_telehealth:
        profile_by_key = ep.compose_modality_filtered_profile(normalized_npi, include_telehealth=True, **compose_kwargs)
    else:
        profile_by_key = ep.compose_provider_profile(normalized_npi, **compose_kwargs)
    if profile_by_key is None:
        return None
    fhir_profile_by_key = (
        fhir_record_by_key.get("profile")
        if fhir_record_by_key and isinstance(fhir_record_by_key.get("profile"), Mapping)
        else None
    )
    if isinstance(fhir_profile_by_key, Mapping) and "profile_as_of" in fhir_profile_by_key:
        profile_by_key = dict(profile_by_key)
        profile_by_key["profile_as_of"] = ep._serialize_provider_directory_profile_as_of(
            fhir_profile_by_key.get("profile_as_of")
        )
    return profile_by_key


def _provider_profile_generation_error(
    profile_by_key: Mapping[str, Any],
    requested_generation_id: str | None,
) -> Any | None:
    if requested_generation_id is None or profile_by_key["generation_id"] == requested_generation_id:
        return None
    return _provider_profile_error_response(
        "provider_profile_generation_changed",
        "The provider profile changed; restart category pagination.",
        status=409,
        requested_generation_id=requested_generation_id,
        current_generation_id=profile_by_key["generation_id"],
    )


def _provider_profile_response_by_key(
    normalized_npi: int,
    state_projection: Mapping[str, Any] | None,
    fhir_record_by_key: Mapping[str, Any] | None,
    profile_by_key: dict[str, Any],
    query: _ProviderProfileQuery,
) -> dict[str, Any]:
    ep = npi_endpoint()
    returned_profile_by_key = (
        profile_by_key
        if query.include_sources
        else ep.project_lean_provider_profile(
            profile_by_key,
            preserve_empty_categories=query.has_explicit_category_filter,
        )
    )
    response_by_key: dict[str, Any] = {"npi": normalized_npi, "provider_profile": returned_profile_by_key}
    if not query.include_evidence:
        return response_by_key
    evidence_by_key = ep.compose_provider_profile_evidence(
        state_projection=state_projection,
        fhir_evidence=(fhir_record_by_key.get("evidence") if fhir_record_by_key else None),
        provider_profile=profile_by_key,
        page_category=query.page_category,
    )
    if evidence_by_key is None:
        return response_by_key
    if query.min_address_sources:
        evidence_by_key = _without_uncounted_postal_addresses(evidence_by_key)
    if "profile_as_of" in profile_by_key:
        evidence_by_key = dict(evidence_by_key)
        evidence_by_key["profile_as_of"] = profile_by_key["profile_as_of"]
    response_by_key["provider_profile_evidence"] = evidence_by_key
    return response_by_key


async def run_provider_profile(request: Any, npi: Any) -> Any:
    """Return one categorized profile composed across reviewed public sources."""
    ep = npi_endpoint()
    if not ep.profile_artifact.is_valid_npi(npi):
        return _provider_profile_error_response(
            "invalid_npi",
            "npi must be a valid 10-digit National Provider Identifier",
        )
    parse_include_telehealth_with_flag(request.args, request=request)
    query_args_by_name = _provider_profile_query_args(request.args)
    try:
        query = ep._provider_profile_query_from_args(query_args_by_name)
    except _ProviderProfileQueryError as exc:
        return response.json(exc.response_by_key, status=exc.status)
    normalized_npi = int(npi)
    async with ep.provider_profile_read_snapshot(ep.db, ep._runtime_db_schema()) as session:
        await ep.warm_profile_specialty_cache(session)
        state_projection = await ep.fetch_provider_profile_projection(normalized_npi)
        fhir_profile_map = await ep._fetch_provider_directory_profile_map(
            [normalized_npi],
            include_evidence=query.include_evidence,
        )
    fhir_record_by_key = fhir_profile_map.get(normalized_npi)
    profile_by_key = ep._compose_requested_provider_profile(
        normalized_npi,
        state_projection,
        fhir_record_by_key,
        query,
    )
    if profile_by_key is None:
        return _provider_profile_error_response(
            "provider_profile_not_found",
            "No reviewed provider profile facts are available for this NPI.",
            status=404,
            npi=normalized_npi,
        )
    generation_error = ep._provider_profile_generation_error(
        profile_by_key,
        query.requested_generation_id,
    )
    if generation_error is not None:
        return generation_error
    return response.json(
        ep._provider_profile_response_by_key(
            normalized_npi,
            state_projection,
            fhir_record_by_key,
            profile_by_key,
            query,
        )
    )


async def run_provider_directory_observations(request: Any, npi: Any) -> Any:
    """Return retained, non-certified Provider Directory observations for one NPI."""
    ep = npi_endpoint()
    if not ep.profile_artifact.is_valid_npi(npi):
        return response.json(
            {
                "error": "invalid_npi",
                "message": "npi must be a valid 10-digit National Provider Identifier",
            },
            status=400,
        )
    normalized_npi = int(npi)
    return response.json(
        {
            "npi": normalized_npi,
            "completeness": "best_effort",
            "certified": False,
            "observations": await ep._fetch_provider_directory_observations(
                normalized_npi,
                session=ep._request_session(request),
            ),
        },
        default=str,
    )


async def run_plans_by_npi(request: Any, npi: Any) -> Any:
    """Return issuer plan links or scoped canonical plan releases recorded for one NPI."""
    ep = npi_endpoint()
    if plan_scope_selection.has_plan_scope_args(getattr(request, "args", None)):
        return await plan_scope_selection.serve_scoped_plans_by_npi(request, npi)
    npi_plan_rows: list[dict[str, Any]] = []
    plan_rows: list[Any] = []
    issuer_rows: list[Any] = []
    normalized_npi = int(npi)
    query = (
        ep.db.select(PlanNPIRaw, Issuer)
        .where(Issuer.issuer_id == PlanNPIRaw.issuer_id)
        .where(PlanNPIRaw.npi == normalized_npi)
        .order_by(PlanNPIRaw.issuer_id.desc())
    )
    for plan_raw, issuer in await query.all():
        npi_plan_rows.append({"npi_info": plan_raw.to_json_dict(), "issuer_info": issuer.to_json_dict()})
    return response.json({"npi_data": npi_plan_rows, "plan_data": plan_rows, "issuer_data": issuer_rows})


def _normalize_npi_batch_npis(raw_npis: Any) -> list[int]:
    """Validate the shared native batch identity list."""
    from api.provider_batch import normalize_batch_npis

    return normalize_batch_npis(raw_npis)


def _bounded_npi_batch_integer(
    raw_body: Mapping[str, Any],
    field_name: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    """Read one bounded integer option without accepting booleans."""
    field_value = raw_body.get(field_name, default)
    if isinstance(field_value, bool) or not isinstance(field_value, int) or not minimum <= field_value <= maximum:
        raise sanic.exceptions.InvalidUsage(f"{field_name} must be an integer between {minimum} and {maximum}")
    return field_value


def _npi_batch_boolean_map(raw_body: Mapping[str, Any]) -> dict[str, bool]:
    boolean_option_map: dict[str, bool] = {}
    for option_name in ("include_sources", "include_evidence"):
        option_value = raw_body.get(option_name, False)
        if not isinstance(option_value, bool):
            raise sanic.exceptions.InvalidUsage(f"{option_name} must be a boolean")
        boolean_option_map[option_name] = option_value
    return boolean_option_map


def _normalize_npi_batch_request(raw_body: Any) -> dict[str, Any]:
    """Validate the shared finite native batch request."""
    from api.provider_batch import normalize_native_batch_request

    return normalize_native_batch_request(raw_body)


async def _rank_npi_batch_addresses(
    npis: Sequence[int],
    *,
    session: Any,
    **options: Any,
) -> dict[int, list[dict[str, Any]]]:
    """Use shared batch logic while retaining the endpoint compatibility boundary."""
    from api.provider_batch import rank_batch_addresses

    return await rank_batch_addresses(npis, session, **options)


async def _hydrate_npi_batch_addresses(
    npis: Sequence[int],
    ranked_addresses_by_npi: Mapping[int, Sequence[Mapping[str, Any]]],
    *,
    address_limit: int,
    address_offset: int,
    include_sources: bool,
    include_evidence: bool,
    session: Any,
) -> dict[int, list[dict[str, Any]]]:
    """Use shared batch logic while retaining the endpoint compatibility boundary."""
    from api.provider_batch import hydrate_batch_addresses

    return await hydrate_batch_addresses(
        npis,
        ranked_addresses_by_npi,
        address_limit,
        address_offset,
        include_sources,
        include_evidence,
        session,
    )


def _npi_batch_dba_names(
    provider_detail_map: Mapping[str, Any],
    other_names: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Use the shared native batch name projection."""
    from api.provider_batch import native_batch_dba_names

    return native_batch_dba_names(provider_detail_map, other_names)


def _npi_batch_provider_result(
    npi: int,
    provider_detail_map: Mapping[str, Any] | None,
    ranked_addresses: Sequence[Mapping[str, Any]],
    selected_addresses: Sequence[Mapping[str, Any]],
    other_names: Sequence[Mapping[str, Any]],
    enrichment: Mapping[str, Any] | None,
    batch_params: Mapping[str, Any],
    *,
    authorized_without_addresses: bool = False,
) -> tuple[dict[str, Any], bool]:
    """Use shared batch logic while retaining the endpoint compatibility boundary."""
    from api.provider_batch import batch_provider_result

    return batch_provider_result(
        npi,
        provider_detail_map,
        ranked_addresses,
        selected_addresses,
        other_names,
        enrichment,
        batch_params,
        authorized_without_addresses,
    )


async def _build_npi_batch_payload(batch_params: Mapping[str, Any], *, session: Any = None) -> dict[str, Any]:
    """Assemble summaries through the existing set-based native pipeline."""
    from api.provider_batch import build_native_batch_payload

    return await build_native_batch_payload(batch_params, session=session)
