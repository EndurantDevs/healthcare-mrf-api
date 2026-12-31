# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Filter unified and projected addresses by telehealth-only location modality.

Telehealth-only locations (``is_telehealth_only = true``) are excluded by default
on every endpoint, even when ``min_address_score=0``. Non-spatial provider roster
and detail endpoints accept ``include_telehealth=true`` to retain telehealth-only
locations alongside physical locations that still obey ``min_address_score`` and
independent physical hybrid fallback. Spatial endpoints reject ``include_telehealth``
and always exclude telehealth-only locations.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from sanic.exceptions import InvalidUsage

from api.address_score_filter import (
    AddressScoreFilterResult,
    filter_address_score_with_meta,
    parse_min_address_score,
)

TELEHEALTH_FILTER_HEADER = "X-HealthPorta-Telehealth-Filter"
TELEHEALTH_FILTER_CONTRACT = "v1"

_TRUTHY_TOKENS = frozenset({"1", "true", "yes", "on"})
_FALSY_TOKENS = frozenset({"0", "false", "no", "off"})
_MODALITY_PATH_PREFIXES = (
    "/api/v1/npi",
    "/v1/npi",
    "/api/v1/providers",
    "/api/v1/registry/serving",
    "/api/v1/extensions/custom-import/providers",
)


def is_modality_enforcing_path(path: str | None) -> bool:
    """Return True when the request path belongs to a modality-enforcing API surface."""
    if not isinstance(path, str):
        return False
    normalized = path.strip().lower()
    if not normalized:
        return False
    return any(normalized == prefix or normalized.startswith(f"{prefix}/") for prefix in _MODALITY_PATH_PREFIXES)


def acknowledge_telehealth_filter(request: Any, response: Any) -> None:
    """Confirm negotiated ``include_telehealth`` contract on 2xx modality-enforcing responses."""
    response.headers.popall(TELEHEALTH_FILTER_HEADER, None)
    request_path = getattr(request, "path", None)
    if (
        200 <= response.status < 300
        and request.headers.get_all(TELEHEALTH_FILTER_HEADER) == [TELEHEALTH_FILTER_CONTRACT]
        and is_modality_enforcing_path(request_path)
    ):
        response.headers[TELEHEALTH_FILTER_HEADER] = TELEHEALTH_FILTER_CONTRACT


def _raw_telehealth_param_values(args: Mapping[str, Any], request: Any = None) -> list[Any]:
    """Extract raw ``include_telehealth`` values while preserving blank query parameters on Sanic requests."""
    param_name = "include_telehealth"
    if request is not None:
        get_args = getattr(request, "get_args", None)
        if callable(get_args):
            raw_args = get_args(keep_blank_values=True)
            raw_getlist = getattr(raw_args, "getlist", None)
            if callable(raw_getlist):
                return list(raw_getlist(param_name))
        query_string = getattr(request, "query_string", None)
        if isinstance(query_string, str) and param_name in query_string:
            from urllib.parse import parse_qs

            parsed_qs = parse_qs(query_string, keep_blank_values=True)
            if param_name in parsed_qs:
                return list(parsed_qs[param_name])
    args_getlist = getattr(args, "getlist", None)
    if callable(args_getlist):
        return list(args_getlist(param_name))
    missing_sentinel = object()
    raw_flag = args.get(param_name, missing_sentinel)
    if raw_flag is missing_sentinel or raw_flag is None:
        return []
    return [raw_flag]


def parse_include_telehealth_with_flag(args: Mapping[str, Any], *, request: Any = None) -> tuple[bool, bool]:
    """Return ``(include_telehealth, was_explicit)`` validated as a strict boolean."""
    param_name = "include_telehealth"
    raw_values = _raw_telehealth_param_values(args, request=request)
    if not raw_values:
        return False, False
    if len(raw_values) != 1:
        raise InvalidUsage(f"{param_name} must be supplied once")
    raw_flag = raw_values[0]
    if isinstance(raw_flag, bool):
        return raw_flag, True
    if isinstance(raw_flag, str):
        cleaned = raw_flag.strip().lower()
        if cleaned in _TRUTHY_TOKENS:
            return True, True
        if cleaned in _FALSY_TOKENS:
            return False, True
    raise InvalidUsage(f"{param_name} must be a boolean")


def is_telehealth_included(args: Mapping[str, Any], *, request: Any = None) -> bool:
    """Return validated boolean ``include_telehealth`` defaulting to ``False``."""
    include_flag, _was_explicit = parse_include_telehealth_with_flag(args, request=request)
    return include_flag


def reject_include_telehealth_param(args: Mapping[str, Any], *, request: Any = None) -> None:
    """Reject ``include_telehealth`` on spatial endpoints regardless of value."""
    if _raw_telehealth_param_values(args, request=request):
        raise InvalidUsage("include_telehealth is not supported on spatial endpoints")


def telehealth_modality_sql(
    alias: str,
    *,
    include_telehealth: bool,
    physical_score_sql: str = "TRUE",
    has_telehealth_column: bool = True,
) -> str:
    """Compose exact modality and physical-score SQL eligibility for non-spatial queries."""
    if not has_telehealth_column:
        return "TRUE" if physical_score_sql == "TRUE" else f"({physical_score_sql})"
    is_physical_sql = f"NOT COALESCE({alias}.is_telehealth_only, false)"
    is_virtual_sql = f"COALESCE({alias}.is_telehealth_only, false)"
    if not include_telehealth:
        if physical_score_sql == "TRUE":
            return is_physical_sql
        return f"({is_physical_sql} AND ({physical_score_sql}))"
    if physical_score_sql == "TRUE":
        return "TRUE"
    return f"(({is_physical_sql} AND ({physical_score_sql})) OR {is_virtual_sql})"


def spatial_telehealth_exclusion_sql(alias: str, *, has_telehealth_column: bool = True) -> str:
    """Return unconditional physical-only predicate for spatial queries."""
    if not has_telehealth_column:
        return "TRUE"
    return f"NOT COALESCE({alias}.is_telehealth_only, false)"


def split_telehealth_exclude_clause(clauses: Sequence[str], *, alias: str = "c") -> tuple[list[str], bool]:
    """Separate the standalone telehealth exclusion predicate from core SQL filter clauses."""
    target = spatial_telehealth_exclusion_sql(alias, has_telehealth_column=True)
    core_clauses: list[str] = []
    has_telehealth_exclusion = False
    for clause in clauses:
        if clause.strip() == target:
            has_telehealth_exclusion = True
        else:
            core_clauses.append(clause)
    return core_clauses, has_telehealth_exclusion


def is_telehealth_only_address(address: Mapping[str, Any]) -> bool:
    """Return True when an address mapping is flagged as telehealth-only."""
    return bool(address.get("is_telehealth_only"))


def filter_addresses_with_telehealth_and_score(
    addresses: Sequence[dict[str, Any]],
    minimum: int,
    *,
    include_telehealth: bool = False,
    explicit: bool = False,
    fallback_floor: int | None = None,
    strict: bool = False,
) -> AddressScoreFilterResult:
    """Apply modality and calibrated physical-score filtering with independent physical fallback.

    When ``include_telehealth`` is ``False``, telehealth-only addresses are removed before
    score filtering (even when ``minimum == 0``). When ``include_telehealth`` is ``True``,
    calibrated score filtering and omitted-default 45->20 hybrid fallback evaluate strictly
    over physical addresses so score-0 telehealth-only rows neither trigger nor suppress
    physical fallback.
    """
    physical_addresses = [addr for addr in addresses if not is_telehealth_only_address(addr)]
    physical_outcome = filter_address_score_with_meta(
        physical_addresses,
        minimum,
        explicit=explicit,
        fallback_floor=fallback_floor,
        strict=strict,
    )
    if not include_telehealth:
        return physical_outcome
    kept_physical_ids = {id(addr) for addr in physical_outcome.addresses}
    merged_addresses = [addr for addr in addresses if is_telehealth_only_address(addr) or id(addr) in kept_physical_ids]
    return AddressScoreFilterResult(
        merged_addresses,
        physical_outcome.fallback_applied,
        physical_outcome.effective_min_address_score,
    )


def apply_detail_telehealth_and_score_filter(
    addresses: Sequence[dict[str, Any]],
    minimum: int,
    *,
    include_telehealth: bool = False,
    explicit: bool = False,
    strict: bool = False,
) -> tuple[list[dict[str, Any]], int | None]:
    """Filter detail addresses by modality and score, returning ``(addresses, fallback_floor)``."""
    outcome = filter_addresses_with_telehealth_and_score(
        addresses,
        minimum,
        include_telehealth=include_telehealth,
        explicit=explicit,
        strict=strict,
    )
    return outcome.addresses, (outcome.effective_min_address_score if outcome.fallback_applied else None)


def filter_telehealth_and_score_rows(
    addresses_by_npi: Mapping[Any, Sequence[dict[str, Any]]],
    minimum: int,
    *,
    include_telehealth: bool = False,
    explicit: bool = False,
    fallback_floor: int | None = None,
    strict: bool = False,
    member_npis: set[Any] | None = None,
    fallback_floors_by_npi: dict[Any, int] | None = None,
) -> dict[Any, list[dict[str, Any]]]:
    """Filter per-NPI address rows by modality and score, recording membership and fallback floors."""
    validated = parse_min_address_score({"min_address_score": minimum}, use_default=False)
    filtered_by_npi: dict[Any, list[dict[str, Any]]] = {}
    for npi_key, candidate_addresses in addresses_by_npi.items():
        outcome = filter_addresses_with_telehealth_and_score(
            candidate_addresses,
            validated,
            include_telehealth=include_telehealth,
            explicit=explicit,
            fallback_floor=fallback_floor,
            strict=strict,
        )
        kept_addresses = outcome.addresses
        if (
            member_npis is not None
            and candidate_addresses
            and ((bool(validated) and explicit) or len(kept_addresses) < len(candidate_addresses))
        ):
            member_npis.add(npi_key)
        if fallback_floors_by_npi is not None and outcome.fallback_applied:
            fallback_floors_by_npi[npi_key] = outcome.effective_min_address_score
        filtered_by_npi[npi_key] = kept_addresses
    return filtered_by_npi


def merge_batch_address_filter_args(
    params_by_field: Mapping[str, Any],
    native_args: Any,
    request_parameters_cls: type[Any],
) -> Any:
    """Propagate batch-level source, score, and telehealth options into native_args."""
    merged = dict(native_args)
    for key in ("min_address_sources", "min_address_score"):
        if key in params_by_field and key not in merged:
            merged[key] = [str(params_by_field[key])]
    for bool_key in ("strict_address_score", "include_telehealth"):
        if bool_key in params_by_field and bool_key not in merged:
            merged[bool_key] = ["true" if params_by_field[bool_key] else "false"]
    return native_args if len(merged) == len(native_args) else request_parameters_cls(merged)


def is_batch_telehealth_included(batch_params: Mapping[str, Any], native_args: Mapping[str, Any]) -> bool:
    """Validate and return native-batch ``include_telehealth`` agreement."""
    include_telehealth = is_telehealth_included(native_args)
    if "include_telehealth" in batch_params and include_telehealth != bool(batch_params["include_telehealth"]):
        raise InvalidUsage("native batch telehealth options must agree")
    return include_telehealth


def is_batch_json_telehealth_included(raw_body: Mapping[str, Any]) -> bool:
    """Parse strict JSON boolean ``include_telehealth`` from a batch request body."""
    raw_telehealth = raw_body["include_telehealth"]
    if type(raw_telehealth) is not bool:
        raise InvalidUsage("include_telehealth must be a boolean")
    return raw_telehealth
