# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Canonical single- and multi-plan selector parsing and serving resolution."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Callable, Mapping, Sequence

import sanic.exceptions
from sanic import response
from sqlalchemy import text

from api.plan_release_serving import (
    PTG2_SCHEMA,
    PlanReleaseServingSelection,
    normalize_plan_release_id,
    resolve_plan_release_serving,
)
from api.ptg2_serving import _ptg2_npi_scope_table

HEALTHPORTA_PLAN_ID_PATTERN = re.compile(r"^hpplan_[0-9A-HJKMNP-TV-Z]{26}$")
MAX_MEMBER_PLAN_IDS = 50
MAX_SEARCH_PLAN_IDS = 60
PLAN_RELEASE_PARAM_NAMES = ("plan_release_id", "plan_release_ids")
HEALTHPORTA_PLAN_PARAM_NAMES = ("healthporta_plan_id", "healthporta_plan_ids")
ALL_PLAN_SCOPE_PARAM_NAMES = PLAN_RELEASE_PARAM_NAMES + HEALTHPORTA_PLAN_PARAM_NAMES
_PRIVATE_HEADERS = {"Cache-Control": "private, no-store"}

_CURRENT_RELEASES_FOR_PLANS_SQL = f"""
SELECT healthporta_plan_id,
       plan_release_id
  FROM {PTG2_SCHEMA}.plan_release_serving_revision
 WHERE healthporta_plan_id = ANY(:healthporta_plan_ids)
   AND serving_status = 'published'
   AND release_status = 'published'
   AND is_current = TRUE
"""


class PlanScopeNotFoundError(LookupError):
    """One or more requested logical plans have no active published release."""


def normalize_healthporta_plan_id(raw_identifier: Any) -> str | None:
    """Return a syntactically valid logical plan ID without case folding."""
    if not isinstance(raw_identifier, str) and raw_identifier is not None:
        raw_identifier = str(raw_identifier)
    normalized = (raw_identifier or "").strip()
    if not normalized or not HEALTHPORTA_PLAN_ID_PATTERN.fullmatch(normalized):
        return None
    return normalized


def _invalid_plan_selector(param_name: str, expected_format: str) -> sanic.exceptions.InvalidUsage:
    return sanic.exceptions.InvalidUsage(f"{param_name} must contain unique {expected_format} identifiers")


def _iter_raw_selector_segments(raw_selector: Any, param_name: str, expected_format: str) -> list[str]:
    if raw_selector is None:
        return []
    if isinstance(raw_selector, str):
        stripped = raw_selector.strip()
        return [stripped] if stripped else []
    if isinstance(raw_selector, (list, tuple)):
        if not raw_selector:
            raise _invalid_plan_selector(param_name, expected_format)
        segments: list[str] = []
        for entry in raw_selector:
            if not isinstance(entry, str) or not entry.strip():
                raise _invalid_plan_selector(param_name, expected_format)
            segments.append(entry)
        return segments
    raise _invalid_plan_selector(param_name, expected_format)


def parse_plan_selector_tokens(
    raw_selector: Any,
    *,
    normalizer: Callable[[Any], str | None],
    param_name: str,
    expected_format: str,
    max_items: int = MAX_SEARCH_PLAN_IDS,
) -> tuple[str, ...]:
    """Parse CSV and/or repeated plan selector strings into sorted unique IDs."""
    segments = _iter_raw_selector_segments(raw_selector, param_name, expected_format)
    if not segments:
        return ()
    parsed_identifiers: list[str] = []
    for segment in segments:
        for raw_token in segment.split(","):
            normalized_token = normalizer(raw_token)
            if normalized_token is None:
                raise _invalid_plan_selector(param_name, expected_format)
            parsed_identifiers.append(normalized_token)
    if len(parsed_identifiers) > max_items or len(set(parsed_identifiers)) != len(parsed_identifiers):
        raise _invalid_plan_selector(param_name, expected_format)
    return tuple(sorted(parsed_identifiers))


def parse_plan_release_ids(
    raw_selector: Any,
    *,
    max_items: int = MAX_SEARCH_PLAN_IDS,
    param_name: str = "plan_release_id",
) -> tuple[str, ...]:
    """Validate 0..max_items unique hprelease_... identifiers."""
    return parse_plan_selector_tokens(
        raw_selector,
        normalizer=normalize_plan_release_id,
        param_name=param_name,
        expected_format="hprelease_ followed by 26 uppercase Crockford base32",
        max_items=max_items,
    )


def parse_healthporta_plan_ids(
    raw_selector: Any,
    *,
    max_items: int = MAX_SEARCH_PLAN_IDS,
    param_name: str = "healthporta_plan_id",
) -> tuple[str, ...]:
    """Validate 0..max_items unique hpplan_... identifiers."""
    return parse_plan_selector_tokens(
        raw_selector,
        normalizer=normalize_healthporta_plan_id,
        param_name=param_name,
        expected_format="hpplan_ followed by 26 uppercase Crockford base32",
        max_items=max_items,
    )


def parse_mixed_plan_scope_tokens(
    raw_selector: Any,
    *,
    max_items: int = MAX_SEARCH_PLAN_IDS,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Classify a canonical string or sequence into release IDs or logical plan IDs."""
    if raw_selector is None or (isinstance(raw_selector, str) and not raw_selector.strip()):
        return (), ()
    probe_text = raw_selector[0] if isinstance(raw_selector, (list, tuple)) and raw_selector else raw_selector
    if isinstance(probe_text, str) and probe_text.strip().startswith("hpplan_"):
        return (), parse_healthporta_plan_ids(raw_selector, max_items=max_items)
    return parse_plan_release_ids(raw_selector, max_items=max_items), ()


def _arg_values_for_key(args: Any, param_name: str) -> Any:
    if args is None:
        return None
    getlist_fn = getattr(args, "getlist", None)
    if callable(getlist_fn):
        raw_entries = getlist_fn(param_name)
        if not raw_entries:
            return None
        if len(raw_entries) == 1 and not str(raw_entries[0] or "").strip():
            return ""
        return list(raw_entries)
    get_fn = getattr(args, "get", None)
    if callable(get_fn):
        return get_fn(param_name)
    return args[param_name] if param_name in args else None


def _merge_singular_and_plural(
    singular_ids: tuple[str, ...],
    plural_ids: tuple[str, ...],
    singular_name: str,
    plural_name: str,
) -> tuple[str, ...]:
    if singular_ids and plural_ids and singular_ids != plural_ids:
        raise sanic.exceptions.InvalidUsage(f"{singular_name} and {plural_name} must match when both are supplied")
    return plural_ids or singular_ids


def extract_args_plan_selectors(
    args: Any,
    *,
    max_items: int = MAX_SEARCH_PLAN_IDS,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Extract validated (plan_release_ids, healthporta_plan_ids) from request args."""
    singular_releases = parse_plan_release_ids(
        _arg_values_for_key(args, "plan_release_id"),
        max_items=max_items,
        param_name="plan_release_id",
    )
    plural_releases = parse_plan_release_ids(
        _arg_values_for_key(args, "plan_release_ids"),
        max_items=max_items,
        param_name="plan_release_ids",
    )
    release_ids = _merge_singular_and_plural(singular_releases, plural_releases, "plan_release_id", "plan_release_ids")
    singular_plans = parse_healthporta_plan_ids(
        _arg_values_for_key(args, "healthporta_plan_id"),
        max_items=max_items,
        param_name="healthporta_plan_id",
    )
    plural_plans = parse_healthporta_plan_ids(
        _arg_values_for_key(args, "healthporta_plan_ids"),
        max_items=max_items,
        param_name="healthporta_plan_ids",
    )
    plan_ids = _merge_singular_and_plural(singular_plans, plural_plans, "healthporta_plan_id", "healthporta_plan_ids")
    if release_ids and plan_ids:
        raise sanic.exceptions.InvalidUsage("plan_release_id cannot be combined with healthporta_plan_id")
    return release_ids, plan_ids


def has_plan_scope_args(args: Any) -> bool:
    """Return whether any plan-release or logical-plan selector key is present and non-blank."""
    if args is None:
        return False
    for param_name in ALL_PLAN_SCOPE_PARAM_NAMES:
        raw_entry = _arg_values_for_key(args, param_name)
        if isinstance(raw_entry, list) and any(str(token or "").strip() for token in raw_entry):
            return True
        if isinstance(raw_entry, str) and raw_entry.strip():
            return True
        if raw_entry not in (None, "", []):
            return True
    return False


def canonical_plan_scope_key(canonical_scope: str) -> str:
    """Return the canonical parameter key preserving release vs logical-plan selector kind."""
    return "healthporta_plan_id" if canonical_scope.startswith("hpplan_") else "plan_release_id"


def canonical_plan_scope_arg(args: Any, *, max_items: int = MAX_SEARCH_PLAN_IDS) -> str | None:
    """Normalize any supported plan selector query fields into one canonical CSV string."""
    release_ids, plan_ids = extract_args_plan_selectors(args, max_items=max_items)
    if release_ids:
        return ",".join(release_ids)
    if plan_ids:
        return ",".join(plan_ids)
    return None


def cursor_scope_arg_entries(args: Mapping[str, Any], ignored_params: frozenset[str]) -> list[tuple[str, str]]:
    """Serialize query parameters for cursor hashing while preserving repeated plan selectors."""
    keys = sorted(str(param_key) for param_key in args)
    getlist_fn = getattr(args, "getlist", None)
    entries: list[tuple[str, str]] = []
    for param_key in keys:
        if param_key in ignored_params:
            continue
        if callable(getlist_fn) and param_key in ALL_PLAN_SCOPE_PARAM_NAMES:
            raw_list = getlist_fn(param_key) or []
            entries.append((param_key, ",".join(str(token or "") for token in raw_list)))
        else:
            entries.append((param_key, str(args.get(param_key) or "")))
    return entries


async def resolve_current_plan_release_ids(
    session: Any,
    healthporta_plan_ids: Sequence[str],
    *,
    strict_not_found: bool = True,
) -> tuple[str, ...]:
    """Resolve active current published plan_release_id values for logical hpplan_... IDs."""
    if not healthporta_plan_ids:
        return ()
    query_result = await session.execute(
        text(_CURRENT_RELEASES_FOR_PLANS_SQL),
        {"healthporta_plan_ids": list(healthporta_plan_ids)},
    )
    releases_by_plan_id: dict[str, set[str]] = defaultdict(set)
    for mapping in query_result.mappings().all():
        plan_id = normalize_healthporta_plan_id(mapping.get("healthporta_plan_id"))
        release_id = normalize_plan_release_id(mapping.get("plan_release_id"))
        if plan_id is not None and release_id is not None:
            releases_by_plan_id[plan_id].add(release_id)
    resolved_release_ids: set[str] = set()
    for requested_plan_id in healthporta_plan_ids:
        matching_releases = releases_by_plan_id.get(requested_plan_id, set())
        if len(matching_releases) > 1:
            raise RuntimeError("multiple active current serving revisions matched logical plan")
        if not matching_releases:
            if strict_not_found:
                raise PlanScopeNotFoundError(requested_plan_id)
            continue
        resolved_release_ids.update(matching_releases)
    return tuple(sorted(resolved_release_ids))


def extract_batch_plan_scope(request_args: Any, raw_body: Any, native_query: Any) -> str | None:
    """Validate and reconcile optional plan selectors across batch query, body, and native_query."""
    query_scope = canonical_plan_scope_arg(request_args, max_items=MAX_MEMBER_PLAN_IDS)
    body_scope = None
    if isinstance(raw_body, Mapping):
        body_selectors_by_key = {key: raw_body[key] for key in ALL_PLAN_SCOPE_PARAM_NAMES if key in raw_body}
        if body_selectors_by_key:
            for key, raw_val in body_selectors_by_key.items():
                if raw_val is None or (isinstance(raw_val, str) and not raw_val.strip()):
                    raise sanic.exceptions.InvalidUsage(f"{key} must not be empty")
            body_scope = canonical_plan_scope_arg(body_selectors_by_key, max_items=MAX_MEMBER_PLAN_IDS)
    native_scope = None
    if isinstance(native_query, Mapping):
        native_selectors_by_key = {key: native_query[key] for key in ALL_PLAN_SCOPE_PARAM_NAMES if key in native_query}
        if native_selectors_by_key:
            native_scope = canonical_plan_scope_arg(native_selectors_by_key, max_items=MAX_MEMBER_PLAN_IDS)
    distinct_scopes = {scope for scope in (query_scope, body_scope, native_scope) if scope is not None}
    if len(distinct_scopes) > 1:
        raise sanic.exceptions.InvalidUsage("conflicting plan selectors across batch request")
    return next(iter(distinct_scopes), None)


def _selection_plan_entry(selection: PlanReleaseServingSelection) -> dict[str, Any]:
    release_year = int(selection.release_month[:4]) if selection.release_month[:4].isdigit() else None
    return {
        "healthporta_plan_id": selection.healthporta_plan_id,
        "plan_release_id": selection.plan_release_id,
        "plan_version_id": selection.plan_version_id,
        "release_month": selection.release_month,
        "year": release_year,
        "release_status": selection.release_status,
    }


async def _matched_snapshot_keys_for_npi(
    session: Any,
    npi_number: int,
    snapshot_keys_by_table: Mapping[str, set[int]],
) -> set[tuple[str, int]]:
    matched_pairs: set[tuple[str, int]] = set()
    for table_name, snapshot_keys in sorted(snapshot_keys_by_table.items()):
        probe_sql = text(
            f"SELECT DISTINCT snapshot_key FROM {table_name} WHERE npi = :npi AND snapshot_key = ANY(:snapshot_keys)"
        )
        probe_result = await session.execute(
            probe_sql,
            {"npi": npi_number, "snapshot_keys": sorted(snapshot_keys)},
        )
        for matched_key in probe_result.scalars().all():
            matched_pairs.add((table_name, int(matched_key)))
    return matched_pairs


async def _matching_plan_entries_for_npi(
    session: Any,
    npi_number: int,
    release_ids: Sequence[str],
    requested_year: int | None,
) -> list[dict[str, Any]]:
    selections: list[PlanReleaseServingSelection] = []
    snapshot_keys_by_table: dict[str, set[int]] = defaultdict(set)
    release_pairs_by_id: dict[str, set[tuple[str, int]]] = defaultdict(set)
    for release_id in release_ids:
        selection = await resolve_plan_release_serving(session, release_id)
        if selection is None:
            raise sanic.exceptions.NotFound("plan release was not found")
        tables_by_snapshot = selection.network_tables_by_snapshot()
        if tables_by_snapshot is None:
            raise sanic.exceptions.ServiceUnavailable("published plan release has incomplete network bindings")
        selections.append(selection)
        for binding in selection.in_network_bindings:
            serving_tables = tables_by_snapshot[binding.snapshot_id]
            if serving_tables.shared_snapshot_key is None:
                raise sanic.exceptions.ServiceUnavailable("published plan snapshot lacks shared-block storage")
            table_name = _ptg2_npi_scope_table(serving_tables)
            key_int = int(serving_tables.shared_snapshot_key)
            snapshot_keys_by_table[table_name].add(key_int)
            release_pairs_by_id[release_id].add((table_name, key_int))
    if not snapshot_keys_by_table:
        return []
    matched_pairs = await _matched_snapshot_keys_for_npi(session, npi_number, snapshot_keys_by_table)
    plan_entries = [
        _selection_plan_entry(selection)
        for selection in selections
        if release_pairs_by_id[selection.plan_release_id] & matched_pairs
    ]
    if requested_year is not None:
        plan_entries = [entry for entry in plan_entries if entry["year"] == requested_year]
    plan_entries.sort(key=lambda entry: (entry["healthporta_plan_id"], entry["plan_release_id"]))
    return plan_entries


async def serve_scoped_plans_by_npi(request: Any, raw_npi: str):
    """Return plan_data participation entries for an NPI across requested canonical plans."""
    from api.endpoint import npi as provider
    from api.provider_profile_snapshot import provider_directory_read_snapshot
    from db.connection import has_reader_session

    if type(raw_npi) is not str or re.fullmatch(r"[0-9]{10}", raw_npi) is None:
        raise sanic.exceptions.InvalidUsage("npi must be a 10-digit numeric string")
    npi_number = int(raw_npi)
    allowed_names = set(ALL_PLAN_SCOPE_PARAM_NAMES) | {"year"}
    unknown_names = sorted(set(request.args) - allowed_names)
    if unknown_names:
        raise sanic.exceptions.InvalidUsage(f"unsupported parameter: {unknown_names[0]}")
    requested_year = provider._parse_optional_year(request.args.get("year"), "year")
    release_ids, plan_ids = extract_args_plan_selectors(request.args, max_items=MAX_MEMBER_PLAN_IDS)
    schema_name = provider._runtime_db_schema()
    if has_reader_session(request):
        session = provider._request_session(request)
        return await _build_scoped_plans_response(
            session, schema_name, npi_number, release_ids, plan_ids, requested_year
        )
    async with provider_directory_read_snapshot(provider.db, schema_name) as session:
        return await _build_scoped_plans_response(
            session, schema_name, npi_number, release_ids, plan_ids, requested_year
        )


async def _build_scoped_plans_response(
    session: Any,
    schema_name: str,
    npi_number: int,
    release_ids: tuple[str, ...],
    plan_ids: tuple[str, ...],
    requested_year: int | None,
):
    npi_exists = (
        await session.execute(
            text(f"SELECT EXISTS (SELECT 1 FROM {schema_name}.npi WHERE npi = :npi)"), {"npi": npi_number}
        )
    ).scalar()
    if not bool(npi_exists):
        raise sanic.exceptions.NotFound("provider was not found")
    if plan_ids:
        try:
            release_ids = await resolve_current_plan_release_ids(session, plan_ids, strict_not_found=True)
        except PlanScopeNotFoundError as exc:
            raise sanic.exceptions.NotFound("plan was not found") from exc
    plan_entries = await _matching_plan_entries_for_npi(session, npi_number, release_ids, requested_year)
    return response.json(
        {"npi_data": [], "plan_data": plan_entries, "issuer_data": []},
        headers=_PRIVATE_HEADERS,
    )
