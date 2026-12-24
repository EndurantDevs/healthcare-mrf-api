# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Public boundary for source-hidden packed hospital prices."""

from __future__ import annotations

import logging
import re
from typing import Any
from urllib.parse import parse_qsl

import meteorjson as orjson
from sanic import Blueprint, response
from sanic.exceptions import InvalidUsage

from api.address_source_filter import parse_min_address_sources
from api.care_compare_serving import (
    CareCompareInvalidRequestError,
    CareCompareNotFoundError,
    CareCompareUnavailableError,
    fetch_compact_quality_by_hospital_ids,
    get_hospital_price_facility_quality,
)
from api.control_auth import require_registry_auth
from api.hospital_price_payer_plans import read_hospital_payer_plan_page
from api.hospital_price_request import validate_hospital_payer_plan_query, validate_hospital_price_plan
from api.hospital_price_serving import (
    HOSPITAL_PRICE_CACHE_CONTROL,
    MAX_HOSPITAL_PRICE_PUBLIC_BYTES,
    HospitalPriceCursorStaleError,
    HospitalPriceInvalidRequestError,
    HospitalPriceNotFoundError,
    HospitalPriceServingUnavailableError,
    read_hospital_price_page,
    validate_hospital_price_query,
)
from api.hospital_price_status import FacilityLocationFilter, list_hospital_price_status_page
from api.hospital_pricing_analytics_serving import (
    clear_hospital_pricing_analytics_cache,
    read_pricing_report_with_epoch,
    read_procedure_summary_with_epoch,
    validate_procedure_analytics_query,
)
from process.hospital_pricing_analytics import (
    REPORT_BENCHMARKS_KEY,
    REPORT_METRO_DISPERSION_KEY,
    REPORT_RATE_QUALITY_KEY,
    refresh_hospital_pricing_analytics,
)
from process.hospital_pricing_quality import DEFAULT_MAX_FACT_BLOCKS_PER_VERSION

blueprint = Blueprint(
    "hospital_prices",
    url_prefix="/hospital-prices",
    version=1,
)
logger = logging.getLogger(__name__)
_QUERY_FIELDS = frozenset(
    {"code_type", "code", "payer_name", "plan_name", "plan_missing", "version_id", "cursor", "limit"}
)
_FACILITY_QUERY_FIELDS = frozenset(
    {
        "q",
        "state",
        "city",
        "zip_code",
        "published",
        "cursor",
        "limit",
        "include_metadata",
        "include_quality",
        "min_address_sources",
    }
)
_FACILITY_STATE_PATTERN = re.compile(r"[A-Za-z]{2}\Z")
_FACILITY_ZIP_PATTERN = re.compile(r"[0-9]{5}\Z")
_FACILITY_QUALITY_QUERY_FIELDS = frozenset({"domain", "condition", "measure_id", "performance_tier"})
_PAYER_PLAN_QUERY_FIELDS = frozenset({"version_id", "cursor", "limit", "payer_name", "plan_name"})
_ANALYTICS_PROCEDURE_QUERY_FIELDS = frozenset({"code_type", "code", "state"})
_ANALYTICS_REFRESH_BODY_FIELDS = frozenset({"max_fact_blocks_per_version", "extra_top_claims_codes"})
_MAX_REFRESH_FACT_BLOCKS = 1024
_MAX_REFRESH_EXTRA_CODES = 500
_FACILITY_CURSOR_PATTERN = re.compile(r"hospital-[0-9]{6}\Z")
_FACILITY_LIMIT_PATTERN = re.compile(r"[1-9][0-9]{0,2}\Z")
_MAX_FACILITY_LIMIT = 200
_DEFAULT_FACILITY_LIMIT = 50
_ERROR_BY_STATUS = {
    400: ("hospital_price_invalid_request", "Hospital price request is invalid."),
    404: ("hospital_price_not_found", "Hospital price resource not found."),
    409: ("hospital_price_cursor_stale", "Hospital price pagination must restart."),
    503: (
        "hospital_price_serving_unavailable",
        "Hospital price serving is temporarily unavailable.",
    ),
}


def _get_session(request: Any) -> Any:
    session = getattr(getattr(request, "ctx", None), "sa_session", None)
    if session is None:
        raise HospitalPriceServingUnavailableError("SQLAlchemy session is unavailable")
    return session


def _query_values(
    request: Any,
    allowed_fields: frozenset[str] = _QUERY_FIELDS,
    *,
    reject_blank: bool = False,
) -> dict[str, str]:
    raw_query = getattr(request, "query_string", None)
    if reject_blank and isinstance(raw_query, str) and raw_query:
        try:
            raw_pairs = parse_qsl(raw_query, keep_blank_values=True, errors="strict")
        except UnicodeDecodeError:
            raise HospitalPriceInvalidRequestError("hospital price query is invalid") from None
        if any(field_name not in allowed_fields or not field_value for field_name, field_value in raw_pairs):
            raise HospitalPriceInvalidRequestError("hospital price query is invalid")
    args = getattr(request, "args", None)
    if args is None:
        return {}
    try:
        supplied_fields = set(args.keys())
    except AttributeError, TypeError:
        raise HospitalPriceInvalidRequestError("hospital price query is invalid") from None
    if not supplied_fields.issubset(allowed_fields):
        raise HospitalPriceInvalidRequestError("hospital price query is invalid")
    values_by_field: dict[str, str] = {}
    for field_name in sorted(supplied_fields):
        raw_values = list(args.getlist(field_name)) if hasattr(args, "getlist") else [args.get(field_name)]
        if len(raw_values) != 1 or type(raw_values[0]) is not str:
            raise HospitalPriceInvalidRequestError("hospital price query is invalid")
        values_by_field[field_name] = raw_values[0]
    return values_by_field


def _facility_search_query(values_by_field: dict[str, str]) -> dict[str, object]:
    if values_by_field.get("include_metadata") not in {None, "true", "false"}:
        raise HospitalPriceInvalidRequestError("hospital facility metadata selector is invalid")
    if values_by_field.get("include_quality") not in {None, "true", "false"}:
        raise HospitalPriceInvalidRequestError("hospital facility quality selector is invalid")
    query = values_by_field.get("q")
    if query is not None and (not query or query != query.strip() or len(query) > 256):
        raise HospitalPriceInvalidRequestError("hospital facility query is invalid")
    state = values_by_field.get("state")
    if state is not None:
        if _FACILITY_STATE_PATTERN.fullmatch(state) is None:
            raise HospitalPriceInvalidRequestError("hospital facility state is invalid")
        state = state.upper()
    city = values_by_field.get("city")
    if city is not None and (not city or city != city.strip() or len(city) > 80):
        raise HospitalPriceInvalidRequestError("hospital facility city is invalid")
    zip_code = values_by_field.get("zip_code")
    if zip_code is not None and _FACILITY_ZIP_PATTERN.fullmatch(zip_code) is None:
        raise HospitalPriceInvalidRequestError("hospital facility zip_code is invalid")
    published_text = values_by_field.get("published")
    if published_text not in {None, "true", "false"}:
        raise HospitalPriceInvalidRequestError("hospital facility publication filter is invalid")
    cursor = values_by_field.get("cursor")
    if cursor is not None and _FACILITY_CURSOR_PATTERN.fullmatch(cursor) is None:
        raise HospitalPriceInvalidRequestError("hospital facility cursor is invalid")
    limit_text = values_by_field.get("limit")
    if limit_text is None:
        limit = _DEFAULT_FACILITY_LIMIT
    elif _FACILITY_LIMIT_PATTERN.fullmatch(limit_text):
        limit = int(limit_text)
    else:
        raise HospitalPriceInvalidRequestError("hospital facility limit is invalid")
    if limit > _MAX_FACILITY_LIMIT:
        raise HospitalPriceInvalidRequestError("hospital facility limit is invalid")
    search_by_field: dict[str, object] = {
        "query": query,
        "status": ("succeeded" if published_text == "true" else "unpublished" if published_text == "false" else None),
        "cursor": cursor,
        "limit": limit,
    }
    location = FacilityLocationFilter.from_raw(state=state, city=city, zip_code=zip_code)
    if location is not None:
        search_by_field["location"] = location
    if values_by_field.get("include_metadata") == "true":
        search_by_field["include_metadata"] = True
    return search_by_field


def _public_facility_item(status_item: dict[str, Any]) -> dict[str, object]:
    publication = status_item.get("publication")
    publication_by_field = None
    if isinstance(publication, dict):
        publication_by_field = {
            "version_id": publication.get("version_id"),
            "source_format": publication.get("source_format"),
            "schema_version": publication.get("template_version"),
            "detected_schema_profile": publication.get("detected_schema_profile"),
            "last_updated_on": publication.get("last_updated_on"),
            "last_success_at": publication.get("last_success_at"),
            "service_count": publication.get("service_count"),
            "charge_count": publication.get("charge_count"),
            "payer_charge_count": publication.get("payer_charge_count"),
        }
    public_by_field = {
        "hospital_id": status_item["hospital_id"],
        "alias_hospital_ids": status_item["alias_hospital_ids"],
        "name": status_item["name"],
        "publication": publication_by_field,
    }
    if "metadata" in status_item:
        public_by_field["metadata"] = status_item["metadata"]
    if "quality" in status_item:
        public_by_field["quality"] = status_item["quality"]
    return public_by_field


def _json_response(payload: dict[str, object], *, status: int):
    encoded = orjson.dumps(payload)
    if status < 400 and len(encoded) > MAX_HOSPITAL_PRICE_PUBLIC_BYTES:
        raise HospitalPriceServingUnavailableError("hospital price response exceeds its bound")
    return response.raw(
        encoded,
        status=status,
        headers={"Cache-Control": HOSPITAL_PRICE_CACHE_CONTROL},
        content_type="application/json",
    )


def _error_response(status: int):
    code, message = _ERROR_BY_STATUS[status]
    return _json_response(
        {"error": {"code": code, "message": message}},
        status=status,
    )


def _failure_response(failure: Exception):
    if isinstance(failure, (HospitalPriceInvalidRequestError, CareCompareInvalidRequestError, InvalidUsage)):
        return _error_response(400)
    if isinstance(failure, (HospitalPriceNotFoundError, CareCompareNotFoundError)):
        return _error_response(404)
    if isinstance(failure, HospitalPriceCursorStaleError):
        return _error_response(409)
    if isinstance(failure, CareCompareUnavailableError):
        return _error_response(503)
    logger.warning(
        "hospital price request failed",
        extra={"hospital_price_failure_class": type(failure).__name__},
    )
    return _error_response(503)


async def _attach_facility_quality_summaries(request: Any, status_entries: list[dict[str, Any]]) -> None:
    """Attach compact CMS Care Compare summaries onto facility search entries when requested."""
    all_hospital_ids = [
        hospital_id
        for entry in status_entries
        for hospital_id in (entry["hospital_id"], *entry.get("alias_hospital_ids", ()))
    ]
    quality_by_id = await fetch_compact_quality_by_hospital_ids(_get_session(request), all_hospital_ids)
    for entry in status_entries:
        entry["quality"] = next(
            (
                quality_by_id[hospital_id]
                for hospital_id in (entry["hospital_id"], *entry.get("alias_hospital_ids", ()))
                if hospital_id in quality_by_id
            ),
            None,
        )


@blueprint.get("/facilities", name="hospital_prices.facilities")
async def search_hospital_price_facilities(request: Any):
    """Return source-hidden canonical facility identities for price discovery."""

    try:
        query_by_field = _query_values(request, _FACILITY_QUERY_FIELDS)
        min_address_sources = parse_min_address_sources(query_by_field)
        query_by_field.pop("min_address_sources", None)
        search_by_field = _facility_search_query(query_by_field)
        # Source metadata has no canonical office correspondence or stored count.
        if min_address_sources:
            return _json_response({"items": [], "next_cursor": None}, status=200)
        include_quality = query_by_field.get("include_quality") == "true"
        search_by_field["identity_query_only"] = True
        status_page = await list_hospital_price_status_page(**search_by_field)
        status_entries = list(status_page["items"])
        if include_quality and status_entries:
            await _attach_facility_quality_summaries(request, status_entries)
        return _json_response(
            {
                "items": [_public_facility_item(entry) for entry in status_entries],
                "next_cursor": status_page["next_cursor"],
            },
            status=200,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get(
    "/facilities/<hospital_id>/prices",
    name="hospital_prices.facility_prices",
)
async def get_hospital_prices(request: Any, hospital_id: str):
    """Return one exact code's charge page and optional matching payer facts."""

    try:
        values = _query_values(request)
        query = validate_hospital_price_query(
            hospital_id,
            code_type=values.get("code_type"),
            code=values.get("code"),
            payer_name=values.get("payer_name"),
            plan_name=validate_hospital_price_plan(values.get("plan_name"), values.get("plan_missing")),
            version_id=values.get("version_id"),
            cursor=values.get("cursor"),
            limit=values.get("limit"),
        )
        return _json_response(
            await read_hospital_price_page(_get_session(request), query),
            status=200,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get("/facilities/<hospital_id>/payer-plans", name="hospital_prices.payer_plans")
async def get_hospital_payer_plans(request: Any, hospital_id: str):
    """Discover observed exact payer/plan pairs in one published version."""

    try:
        query = validate_hospital_payer_plan_query(
            hospital_id, **_query_values(request, _PAYER_PLAN_QUERY_FIELDS, reject_blank=True)
        )
        return _json_response(await read_hospital_payer_plan_page(_get_session(request), query), status=200)
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get("/facilities/<hospital_id>/quality", name="hospital_prices.facility_quality")
async def get_hospital_facility_quality(request: Any, hospital_id: str):
    """Return CMS Care Compare star ratings and clinical outcomes mapped to one hospital price facility."""

    try:
        values = _query_values(request, _FACILITY_QUALITY_QUERY_FIELDS)
        payload = await get_hospital_price_facility_quality(_get_session(request), hospital_id, values)
        return _json_response(payload, status=200)
    except Exception as failure:
        return _failure_response(failure)


def _analytics_json_response(
    document_by_field: dict[str, Any],
    *,
    status: int = 200,
    cache_control: str,
    analytics_epoch: str | None = None,
):
    headers_by_name = {"Cache-Control": cache_control}
    if document_by_field.get("materialized") is True and analytics_epoch and analytics_epoch != "unmaterialized":
        headers_by_name["X-HealthPorta-Analytics-Epoch"] = analytics_epoch
    return response.raw(
        orjson.dumps(document_by_field),
        status=status,
        headers=headers_by_name,
        content_type="application/json",
    )


def _analytics_cache_header(document_by_field: dict[str, Any]) -> str:
    max_age = 60 if document_by_field.get("materialized") is True else 15
    return f"public, max-age={max_age}"


def _parse_refresh_options(request: Any) -> tuple[int, int]:
    raw_body = getattr(request, "body", b"") or b""
    if not raw_body:
        return DEFAULT_MAX_FACT_BLOCKS_PER_VERSION, 0
    try:
        parsed_by_field = orjson.loads(raw_body)
    except Exception:
        raise HospitalPriceInvalidRequestError("hospital pricing analytics refresh body is invalid") from None
    if type(parsed_by_field) is not dict or not set(parsed_by_field).issubset(_ANALYTICS_REFRESH_BODY_FIELDS):
        raise HospitalPriceInvalidRequestError("hospital pricing analytics refresh body is invalid")
    max_blocks = parsed_by_field.get("max_fact_blocks_per_version", DEFAULT_MAX_FACT_BLOCKS_PER_VERSION)
    extra_codes = parsed_by_field.get("extra_top_claims_codes", 0)
    if (
        type(max_blocks) is not int
        or not 0 <= max_blocks <= _MAX_REFRESH_FACT_BLOCKS
        or type(extra_codes) is not int
        or not 0 <= extra_codes <= _MAX_REFRESH_EXTRA_CODES
    ):
        raise HospitalPriceInvalidRequestError("hospital pricing analytics refresh options are invalid")
    return max_blocks, extra_codes


@blueprint.get("/analytics/benchmarks", name="hospital_prices.analytics_benchmarks")
async def get_hospital_pricing_benchmarks(request: Any):
    """Return precomputed national and state hospital pricing benchmarks."""

    try:
        _query_values(request, frozenset())
        report_by_field, analytics_epoch = await read_pricing_report_with_epoch(
            _get_session(request), REPORT_BENCHMARKS_KEY
        )
        return _analytics_json_response(
            report_by_field,
            cache_control=_analytics_cache_header(report_by_field),
            analytics_epoch=analytics_epoch,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get("/analytics/metro-dispersion", name="hospital_prices.analytics_metro_dispersion")
async def get_hospital_pricing_metro_dispersion(request: Any):
    """Return precomputed within-metro hospital cash-price dispersion across Top 25 CBSAs."""

    try:
        _query_values(request, frozenset())
        report_by_field, analytics_epoch = await read_pricing_report_with_epoch(
            _get_session(request), REPORT_METRO_DISPERSION_KEY
        )
        return _analytics_json_response(
            report_by_field,
            cache_control=_analytics_cache_header(report_by_field),
            analytics_epoch=analytics_epoch,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get("/analytics/rate-quality", name="hospital_prices.analytics_rate_quality")
async def get_hospital_pricing_rate_quality(request: Any):
    """Return precomputed population-weighted hospital negotiated rate quality metrics."""

    try:
        _query_values(request, frozenset())
        report_by_field, analytics_epoch = await read_pricing_report_with_epoch(
            _get_session(request), REPORT_RATE_QUALITY_KEY
        )
        return _analytics_json_response(
            report_by_field,
            cache_control=_analytics_cache_header(report_by_field),
            analytics_epoch=analytics_epoch,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.get("/analytics/procedures", name="hospital_prices.analytics_procedures")
async def get_hospital_pricing_procedure_summary(request: Any):
    """Return precomputed national and optional state hospital price distributions for one code."""

    try:
        query = validate_procedure_analytics_query(_query_values(request, _ANALYTICS_PROCEDURE_QUERY_FIELDS))
        summary_by_field, analytics_epoch = await read_procedure_summary_with_epoch(_get_session(request), query)
        return _analytics_json_response(
            summary_by_field,
            cache_control=_analytics_cache_header(summary_by_field),
            analytics_epoch=analytics_epoch,
        )
    except Exception as failure:
        return _failure_response(failure)


@blueprint.post("/analytics/refresh", name="hospital_prices.analytics_refresh")
async def refresh_hospital_pricing_analytics_endpoint(request: Any):
    """Recompute and persist all pre-aggregated hospital pricing analytics summaries."""

    require_registry_auth(request)
    try:
        _query_values(request, frozenset())
        max_blocks, extra_codes = _parse_refresh_options(request)
        session = _get_session(request)
        receipt_by_field = await refresh_hospital_pricing_analytics(
            session,
            max_fact_blocks_per_version=max_blocks,
            extra_top_claims_codes=extra_codes,
        )
        await session.commit()
        clear_hospital_pricing_analytics_cache()
        return _analytics_json_response(receipt_by_field, status=200, cache_control=HOSPITAL_PRICE_CACHE_CONTROL)
    except Exception as failure:
        return _failure_response(failure)
