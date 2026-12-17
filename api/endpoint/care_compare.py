# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public REST endpoints for CMS Care Compare star ratings, clinical outcomes, and price-quality comparison."""

from __future__ import annotations

import logging
from typing import Any

import meteorjson as orjson
from sanic import Blueprint, response

from api.care_compare_serving import (
    CareCompareInvalidRequestError,
    CareCompareNotFoundError,
    CareCompareUnavailableError,
    compare_hospital_prices_and_quality,
    get_care_compare_by_npi,
    get_care_compare_facility_detail,
    list_care_compare_measures,
    search_care_compare_facilities,
)

blueprint = Blueprint("care_compare", url_prefix="/care-compare", version=1)
logger = logging.getLogger(__name__)

_CACHE_CONTROL = "public, max-age=300"
_MAX_PUBLIC_BYTES = 2 * 1024 * 1024

_FACILITY_SEARCH_FIELDS = frozenset(
    {
        "q",
        "facility_type",
        "state",
        "zip",
        "city",
        "min_stars",
        "max_stars",
        "min_patient_experience_stars",
        "has_hospital_prices",
        "condition",
        "measure_id",
        "performance_tier",
        "sort",
        "limit",
        "offset",
    }
)
_FACILITY_DETAIL_FIELDS = frozenset({"facility_type", "domain", "condition", "measure_id", "performance_tier"})
_BY_NPI_FIELDS = frozenset({"facility_type", "domain", "condition", "include_measures"})
_MEASURES_FIELDS = frozenset({"facility_type", "domain", "condition", "q", "limit"})
_COMPARE_FIELDS = frozenset({"code_type", "code", "state", "zip", "min_stars", "condition", "sort", "limit"})


def _get_session(request: Any) -> Any:
    session = getattr(getattr(request, "ctx", None), "sa_session", None)
    if session is None:
        raise CareCompareUnavailableError("SQLAlchemy session is unavailable")
    return session


def _query_values(request: Any, allowed_fields: frozenset[str]) -> dict[str, str]:
    args = getattr(request, "args", None)
    if args is None:
        return {}
    supplied_fields = set(args.keys())
    unknown_fields = supplied_fields - allowed_fields
    if unknown_fields:
        raise CareCompareInvalidRequestError(f"unsupported query parameter(s): {', '.join(sorted(unknown_fields))}")
    values_by_field: dict[str, str] = {}
    for key in sorted(supplied_fields):
        raw_list = list(args.getlist(key)) if hasattr(args, "getlist") else [args.get(key)]
        if len(raw_list) != 1 or not isinstance(raw_list[0], str):
            raise CareCompareInvalidRequestError(f"query parameter {key!r} must be supplied once")
        values_by_field[key] = raw_list[0]
    return values_by_field


def _json_response(payload: dict[str, Any], *, status: int = 200):
    encoded = orjson.dumps(payload)
    if status < 400 and len(encoded) > _MAX_PUBLIC_BYTES:
        raise CareCompareUnavailableError("Care Compare response exceeds maximum bound")
    return response.raw(
        encoded,
        status=status,
        headers={"Cache-Control": _CACHE_CONTROL if status < 400 else "private, no-store"},
        content_type="application/json",
    )


def _error_response(exc: Exception):
    if isinstance(exc, CareCompareInvalidRequestError):
        return _json_response(
            {"error": {"code": "care_compare_invalid_request", "message": str(exc)}},
            status=400,
        )
    if isinstance(exc, CareCompareNotFoundError):
        return _json_response(
            {"error": {"code": "care_compare_not_found", "message": str(exc)}},
            status=404,
        )
    logger.warning("Care Compare API request failed: %s", type(exc).__name__)
    return _json_response(
        {
            "error": {
                "code": "care_compare_unavailable",
                "message": "CMS Care Compare data is temporarily unavailable.",
            }
        },
        status=503,
    )


@blueprint.get("/facilities", name="care_compare.facilities")
async def search_facilities(request: Any):
    """Search and filter CMS Care Compare facilities by star ratings, clinical outcomes, and price coverage."""
    try:
        values = _query_values(request, _FACILITY_SEARCH_FIELDS)
        payload = await search_care_compare_facilities(_get_session(request), values)
        return _json_response(payload)
    except Exception as exc:
        return _error_response(exc)


@blueprint.get("/facilities/<medicare_ccn>", name="care_compare.facility_detail")
async def get_facility_detail(request: Any, medicare_ccn: str):
    """Return complete CMS Care Compare star ratings, clinical outcomes, NPIs, and hospital-price links for a CCN."""
    try:
        values = _query_values(request, _FACILITY_DETAIL_FIELDS)
        payload = await get_care_compare_facility_detail(_get_session(request), medicare_ccn, values)
        return _json_response(payload)
    except Exception as exc:
        return _error_response(exc)


@blueprint.get("/by-npi/<npi>", name="care_compare.by_npi")
async def get_by_npi(request: Any, npi: str):
    """Return CMS Care Compare ratings and clinical outcomes linked to a 10-digit facility NPI."""
    try:
        values = _query_values(request, _BY_NPI_FIELDS)
        payload = await get_care_compare_by_npi(_get_session(request), npi, values)
        return _json_response(payload)
    except Exception as exc:
        return _error_response(exc)


@blueprint.get("/measures", name="care_compare.measures")
async def list_measures(request: Any):
    """List available CMS Care Compare clinical quality measures with national performance counts."""
    try:
        values = _query_values(request, _MEASURES_FIELDS)
        payload = await list_care_compare_measures(_get_session(request), values)
        return _json_response(payload)
    except Exception as exc:
        return _error_response(exc)


@blueprint.get("/compare", name="care_compare.compare")
async def compare_prices_and_quality(request: Any):
    """Compare hospital standard charges side-by-side with CMS star ratings and procedure-relevant outcomes."""
    try:
        values = _query_values(request, _COMPARE_FIELDS)
        payload = await compare_hospital_prices_and_quality(_get_session(request), values)
        return _json_response(payload)
    except Exception as exc:
        return _error_response(exc)
