# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Query parameter parsing, normalization, and filter-code resolution for NPI endpoints."""

from __future__ import annotations

import os
import re
import uuid
from collections.abc import Sequence
from typing import Any

import sanic.exceptions
from sqlalchemy.sql import text

from api.network_read_execution import qualified_relation_sql
from api.npi import npi_endpoint


def _is_environment_flag_enabled(*names: str, default: bool = False) -> bool:
    for name in names:
        raw = os.getenv(name)
        if raw is None:
            continue
        text_value = str(raw).strip()
        if not text_value:
            continue
        return text_value.lower() in {"1", "true", "yes", "on"}
    return default


def _parse_bounded_int(
    raw_value: Any,
    *,
    param_name: str,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    if raw_value in (None, "", "null"):
        return default
    try:
        parsed = int(str(raw_value).strip())
    except ValueError as exc:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be an integer") from exc
    if parsed < minimum or parsed > maximum:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be between {minimum} and {maximum}")
    return parsed


def _parse_optional_bounded_int(
    raw_value: Any,
    *,
    param_name: str,
    minimum: int,
    maximum: int,
) -> int | None:
    if raw_value in (None, "", "null"):
        return None
    try:
        parsed = int(str(raw_value).strip())
    except ValueError as exc:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be an integer") from exc
    if parsed < minimum or parsed > maximum:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be between {minimum} and {maximum}")
    return parsed


def _is_truthy_arg(raw_value: Any, *, default: bool) -> bool:
    if raw_value in (None, "", "null"):
        return default
    return str(raw_value).strip().lower() in {"1", "true", "yes", "on", "y"}


def _is_boolean_query_arg(raw_value: Any, param_name: str, *, default: bool) -> bool:
    if raw_value in (None, "", "null"):
        return default
    normalized = str(raw_value).strip().lower()
    if normalized in {"1", "true", "yes", "on", "y"}:
        return True
    if normalized in {"0", "false", "no", "off", "n"}:
        return False
    raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' must be boolean")


def _normalize_text_filter(raw_value: Any, *, param_name: str, max_length: int = 128) -> str | None:
    if raw_value in (None, "", "null"):
        return None
    text_value = str(raw_value).strip()
    if not text_value:
        return None
    if len(text_value) > max_length:
        raise sanic.exceptions.InvalidUsage(f"Parameter '{param_name}' is too long (max {max_length} chars)")
    return text_value


def _normalize_ccn_filter(raw_value: Any) -> str | None:
    ep = npi_endpoint()
    ccn_value = ep._normalize_text_filter(raw_value, param_name="ccn", max_length=32)
    if ccn_value is None:
        return None
    normalized = re.sub(r"\s+", "", ccn_value.upper())
    if not re.fullmatch(r"[A-Z0-9-]+", normalized):
        raise sanic.exceptions.InvalidUsage("Parameter 'ccn' must be alphanumeric")
    return normalized


def _normalize_provider_enrichment_show_mode(raw_value: Any) -> str:
    return "chain" if str(raw_value or "").strip().lower() == "chain" else "default"


def _include_chain_provider_enrichment(raw_value: Any) -> bool:
    ep = npi_endpoint()
    return ep._normalize_provider_enrichment_show_mode(raw_value) == "chain"


def _normalize_provider_enrichment_view(raw_value: Any) -> str:
    normalized_view = str(raw_value or "").strip().lower()
    if not normalized_view:
        return "full"
    if normalized_view in {"full", "summary"}:
        return normalized_view
    raise sanic.exceptions.InvalidUsage("view must be one of: full, summary")


def _exact_geo_precision_clause(address_table_sql: str) -> str:
    ep = npi_endpoint()
    return ep.EXACT_GEO_PRECISION_CLAUSE if ep._is_unified_address_table(address_table_sql) else ""


def _names_like_filter_clause(
    alias: str,
    names: Sequence[str],
    base_param: str = "name_like",
) -> tuple[str, dict[str, Any]]:
    ep = npi_endpoint()
    return ep._build_names_like_filter_clause(
        alias,
        names,
        base_param=base_param,
        enable_trgm_fuzzy=ep.ENABLE_TRGM_FUZZY_NAME_SEARCH,
    )


def _normalize_zip_code(raw: str | None, param_name: str) -> str | None:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    digits = "".join(ch for ch in text_value if ch.isdigit())
    if len(digits) < 5:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must contain at least 5 digits")
    return digits[:5]


def _normalize_phone_digits(raw: str | None) -> str | None:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    digits = "".join(ch for ch in text_value if ch.isdigit())
    if len(digits) < 7 or len(digits) > 15:
        raise sanic.exceptions.InvalidUsage("phone must contain between 7 and 15 digits")
    return digits


def _normalize_uuid_key(raw: str | None, param_name: str) -> str | None:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    try:
        return str(uuid.UUID(text_value))
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be a valid UUID") from exc


def _normalize_address_key(raw: str | None) -> str | None:
    ep = npi_endpoint()
    return ep._normalize_uuid_key(raw, "address_key")


def _normalize_exact_npi(raw: str | None) -> int | None:
    if raw is None:
        return None
    text_value = str(raw).strip()
    if not text_value:
        return None
    if not re.fullmatch(r"[1-9][0-9]{9}", text_value):
        raise sanic.exceptions.InvalidUsage("npi must be exactly 10 digits and cannot start with zero")
    return int(text_value)


def _normalize_code_system(raw: str | None, param_name: str, allowed: set[str]) -> str:
    code_system = str(raw or "").strip().upper()
    if not code_system:
        raise sanic.exceptions.InvalidUsage(f"{param_name} is required when codes are provided")
    if code_system not in allowed:
        allowed_values = ", ".join(sorted(allowed))
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be one of: {allowed_values}")
    return code_system


def _parse_code_tokens(raw: str | None, param_name: str) -> list[str]:
    ep = npi_endpoint()
    if raw is None:
        return []
    tokens: list[str] = []
    seen_tokens: set[str] = set()
    for raw_token in str(raw).split(","):
        token = raw_token.strip().upper()
        if not token:
            continue
        if not ep.CODE_TOKEN_PATTERN.fullmatch(token):
            raise sanic.exceptions.InvalidUsage(f"{param_name} contains invalid code token: {raw_token!r}")
        if token in seen_tokens:
            continue
        seen_tokens.add(token)
        tokens.append(token)
    return tokens


def _to_int_codes(values: Sequence[str], param_name: str) -> list[int]:
    ep = npi_endpoint()
    parsed_codes: list[int] = []
    seen_codes: set[int] = set()
    for raw_code in values:
        if not ep.INT_CODE_PATTERN.fullmatch(str(raw_code)):
            raise sanic.exceptions.InvalidUsage(f"{param_name} must contain numeric codes for internal matching")
        parsed = int(raw_code)
        if parsed in seen_codes:
            continue
        seen_codes.add(parsed)
        parsed_codes.append(parsed)
    return parsed_codes


def _parse_optional_year(raw: str | None, param_name: str = "year") -> int | None:
    if raw in (None, ""):
        return None
    try:
        year = int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be an integer >= 2013") from exc
    if year < 2013:
        raise sanic.exceptions.InvalidUsage(f"{param_name} must be >= 2013")
    return year


async def _resolve_filter_year(
    requested_year: int | None,
    include_procedures: bool,
    include_medications: bool,
    *,
    session: Any = None,
) -> tuple[int | None, str]:
    ep = npi_endpoint()
    if requested_year is not None:
        return requested_year, "request"

    year_queries: list[str] = []
    if include_procedures and await ep._is_table_available("pricing_provider_procedure", session=session):
        relation = "mrf.pricing_provider_procedure"
        if getattr(session, "info", {}).get("api_reader_verified") is True:
            relation = qualified_relation_sql("mrf", "pricing_provider_procedure")
        year_queries.append(f"SELECT MAX(year)::INTEGER AS y FROM {relation}")
    if include_medications and await ep._is_table_available("pricing_provider_prescription", session=session):
        relation = "mrf.pricing_provider_prescription"
        if getattr(session, "info", {}).get("api_reader_verified") is True:
            relation = qualified_relation_sql("mrf", "pricing_provider_prescription")
        year_queries.append(f"SELECT MAX(year)::INTEGER AS y FROM {relation}")
    if not year_queries:
        return None, "none"

    sql = "SELECT MAX(y) FROM (" + " UNION ALL ".join(year_queries) + ") AS years;"
    year_result = await ep._execute_stmt(text(sql), session=session)
    year_rows = year_result.all()
    year = year_rows[0][0] if year_rows and year_rows[0] else None
    return (int(year), "data") if year is not None else (None, "none")


async def _resolve_internal_filter_codes(
    codes: list[str],
    input_system: str,
    target_system: str,
    param_name: str,
    *,
    session: Any = None,
) -> tuple[list[int], str]:
    ep = npi_endpoint()
    if not codes:
        return [], "none"

    if input_system == target_system:
        return ep._to_int_codes(codes, param_name), "direct"

    if not await ep._is_table_available("code_crosswalk", session=session):
        return [], "none"

    from api.reference_family_reads import claims_filter_crosswalk_query

    sql = claims_filter_crosswalk_query(session)
    crosswalk_query_result = await ep._execute_stmt(
        sql,
        session=session,
        params={
            "from_system": input_system,
            "target_system": target_system,
            "input_codes": codes,
        },
    )
    crosswalk_rows = crosswalk_query_result.all()
    mapped_codes = [
        str(crosswalk_row[0]) for crosswalk_row in crosswalk_rows if crosswalk_row and crosswalk_row[0] is not None
    ]
    return ep._to_int_codes(mapped_codes, param_name), ("crosswalk" if mapped_codes else "none")


def _build_npi_where_clause(
    alias: str,
    names_like: Sequence[str],
    first_name: str | None,
    last_name: str | None,
    organization_name: str | None,
    entity_type_code: int | None,
    *,
    parsed_q: Any = None,
) -> tuple[str, dict[str, Any]]:
    ep = npi_endpoint()
    prefix = alias if not alias or alias.endswith(".") else f"{alias}."
    name_clauses: list[str] = []
    name_params_by_name: dict[str, Any] = {}
    if parsed_q is not None and parsed_q.exact_npi is None and parsed_q.tokens:
        q_clause, q_params = ep._parsed_query_filter_clause(alias, parsed_q, "q")
        name_clauses.append(q_clause)
        name_params_by_name.update(q_params)
    if names_like:
        legacy_clause, legacy_params = ep._names_like_filter_clause(alias, names_like)
        if legacy_clause:
            name_clauses.append(legacy_clause)
            name_params_by_name.update(legacy_params)
    return ep.provider_search_sql.build_provider_name_where(
        prefix=prefix,
        name_clause=" AND ".join(name_clauses),
        name_parameters=name_params_by_name,
        first_name=first_name,
        last_name=last_name,
        organization_name=organization_name,
        organization_expression=ep.ORGANIZATION_LIKE_TEMPLATE.format(alias=prefix),
        entity_type_code=entity_type_code,
    )


def _validate_section_filters(
    section: str | None,
    classification: str | None,
    codes: list[str] | None,
) -> None:
    """Disallow section-only lookups; they fan out to all NUCC codes and are not meaningful."""
    if section and not classification and not codes:
        raise sanic.exceptions.InvalidUsage("section requires classification or codes")


def _should_include_npi_all_total(args: object, count_only: bool) -> bool:
    ep = npi_endpoint()
    if count_only:
        return True
    getter = getattr(args, "get", None)
    if not callable(getter) or getter("include_total") is not None:
        return True
    return not any(
        str(getter(key) or "").strip() for key in ("phone", "address_key", ep.PUBLIC_ADDRESS_SITE_KEY, "npi")
    )
