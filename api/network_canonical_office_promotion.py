# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Promote matched network-scoped offices to their proven public canonical display office."""

from __future__ import annotations

import contextlib
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextvars import ContextVar
from typing import Any

from sqlalchemy import text

from api.npi_address_alias_hydration import (
    _FAX_TUPLE_FIELDS,
    _PHONE_TUPLE_FIELDS,
    ALIAS_IDENTITY_TARGETS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    MERGED_ADDRESS_KEYS_FIELD,
    PROMOTED_INTERNAL_FIELDS,
    PROMOTED_MATCHED_LOCATIONS_FIELD,
    PROMOTED_VERIFIED_MEMBERS_FIELD,
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    STATUS_RANK,
    _canonical_uuid,
    _merge_collapsed_source_counts,
    _merge_contact_tuple,
    _merge_unique_list_values,
    can_merge_status,
    resolved_row_npi,
)
from api.npi_address_site_collapse import collapse_same_site_addresses
from db.models import EntityAddressUnified
from process.network_compact_layout import compact_identifier

_PUBLIC_ORIGINS = frozenset({"base", "ptg_overlay"})
_SERVICE_TYPES = frozenset({"primary", "secondary", "practice", "site"})
_TYPE_RANK_BY_NAME = {"primary": 0, "practice": 1, "site": 2, "secondary": 3}
_PUBLIC_OFFICE_FLOOR = 45
_DISPLAY_SCALAR_FIELDS: tuple[str, ...] = (
    "address_key",
    "checksum",
    "type",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
    "formatted_address",
    "lat",
    "long",
    "place_id",
    "date_added",
    "updated_at",
    "last_seen_at",
)
_GEO_PRESERVED_FIELDS: tuple[str, ...] = (
    "lat",
    "long",
    "distance",
    "_cursor_distance_meters",
    "_geo_office_key",
    "_cursor_office_key",
    "_geo_shares_office",
)
_PROMOTED_SELECT_COLUMNS: tuple[str, ...] = (
    "npi",
    "inferred_npi",
    "entity_type",
    "location_key",
    "row_origin",
    "address_key",
    "premise_key",
    "building_key",
    "address_precision",
    "checksum",
    "type",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
    "telephone_number",
    "phone_number",
    "phone_extension",
    "fax_number",
    "fax_number_digits",
    "fax_extension",
    "formatted_address",
    "lat",
    "long",
    "place_id",
    "source_count",
    "independent_source_count",
    "multi_source_confirmed",
    "confidence_score",
    "confidence_tier",
    "global_logit",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "address_sources",
    "source_record_ids",
    "date_added",
    "updated_at",
    "last_seen_at",
)

_PROMOTED_OFFICE_MEMBERS: ContextVar[dict[tuple[int, str], tuple[str, ...]] | None] = ContextVar(
    "promoted_office_verified_members",
    default=None,
)


@contextlib.contextmanager
def bind_promoted_office_members() -> Generator[dict[tuple[int, str], tuple[str, ...]]]:
    """Bind an isolated per-request map from promoted (npi, winner_key) to verified matched member keys."""
    members_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    token = _PROMOTED_OFFICE_MEMBERS.set(members_by_office)
    try:
        yield members_by_office
    finally:
        _PROMOTED_OFFICE_MEMBERS.reset(token)


def current_promoted_office_members() -> dict[tuple[int, str], tuple[str, ...]]:
    """Return active request-scoped promoted office verified-member mappings, or an empty dict."""
    current = _PROMOTED_OFFICE_MEMBERS.get()
    return current if current is not None else {}


def record_promoted_office_members(members_by_office: Mapping[tuple[int, str], Sequence[str]]) -> None:
    """Record promoted winner -> verified member address keys in the active request context."""
    current = _PROMOTED_OFFICE_MEMBERS.get()
    if current is None or not members_by_office:
        return
    for office_key, member_keys in members_by_office.items():
        clean_keys = tuple(dict.fromkeys(key for raw in member_keys if (key := _canonical_uuid(raw))))
        if clean_keys:
            current[office_key] = clean_keys


def snapshot_promoted_office_members(
    members_by_office: Mapping[tuple[int, str], Sequence[str]] | None = None,
) -> tuple[tuple[int, str, tuple[str, ...]], ...]:
    """Build an immutable sorted snapshot of promoted office verified members for cache storage."""
    source_map = members_by_office if members_by_office is not None else _PROMOTED_OFFICE_MEMBERS.get()
    if not source_map:
        return ()
    return tuple(
        (int(office_npi), str(winner_key), tuple(member_keys))
        for (office_npi, winner_key), member_keys in sorted(source_map.items())
        if member_keys
    )


def restore_promoted_office_members(snapshot: Sequence[tuple[int, str, tuple[str, ...]]] | None) -> None:
    """Restore cached promoted office verified members into the active request context."""
    current = _PROMOTED_OFFICE_MEMBERS.get()
    if current is None or not snapshot:
        return
    for office_npi, winner_key, member_keys in snapshot:
        if member_keys:
            current[(int(office_npi), str(winner_key))] = tuple(member_keys)


def extract_promoted_office_members(
    addresses: Sequence[Mapping[str, Any]],
    *,
    default_npi: int | None = None,
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Extract promoted winner -> verified member address keys from visible addresses."""
    promoted_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for address in addresses:
        if not isinstance(address, Mapping):
            continue
        raw_members = address.get(PROMOTED_VERIFIED_MEMBERS_FIELD)
        if not isinstance(raw_members, (list, tuple)) or not raw_members:
            continue
        winner_key = _canonical_uuid(address.get("address_key"))
        provider_npi = resolved_row_npi(address, default_npi)
        if not winner_key or provider_npi is None:
            continue
        clean_members = tuple(dict.fromkeys(key for raw in raw_members if (key := _canonical_uuid(raw))))
        if clean_members:
            promoted_by_office[(provider_npi, winner_key)] = clean_members
    return promoted_by_office


def extract_promoted_office_locations(
    addresses: Sequence[Mapping[str, Any]],
    *,
    default_npi: int | None = None,
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Extract matched physical location_key restrictions for promoted offices."""
    locations_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for address in addresses:
        if not isinstance(address, Mapping):
            continue
        raw_locations_by_ak = address.get(PROMOTED_MATCHED_LOCATIONS_FIELD)
        if not isinstance(raw_locations_by_ak, Mapping):
            continue
        provider_npi = resolved_row_npi(address, default_npi)
        if provider_npi is None:
            continue
        for member_ak, raw_lks in raw_locations_by_ak.items():
            clean_ak = _canonical_uuid(member_ak)
            if not clean_ak or not isinstance(raw_lks, (list, tuple)):
                continue
            clean_lks = tuple(dict.fromkeys(str(lk).strip() for lk in raw_lks if str(lk or "").strip()))
            if clean_lks:
                locations_by_office[(provider_npi, clean_ak)] = clean_lks
    return locations_by_office


def is_eligible_promotion_scope(scope: Any) -> bool:
    """Return True when canonical display promotion applies to this compact non-PO network scope."""
    if (
        scope is None
        or getattr(scope, "network_ids", None) is None
        or getattr(scope, "legacy_checksums", None) is not None
        or getattr(scope, "has_provider_only", False)
        or getattr(scope, "is_pure_provider_only", False)
    ):
        return False
    manifest = getattr(scope, "manifest", None)
    compact_layout = getattr(manifest, "compact_layout", None)
    return compact_layout is not None and getattr(compact_layout, "base", None) is not None


def public_base_relation_sql(scope: Any) -> str | None:
    """Return the pinned compact public base relation (excluding network_custom), or None if ineligible."""
    if not is_eligible_promotion_scope(scope):
        return None
    base_ref = scope.manifest.compact_layout.base
    return f"ONLY {compact_identifier(base_ref.schema_name)}.{compact_identifier(base_ref.table_name)}"


def _custom_shadow_exclusion_sql(scope: Any, alias: str = "a") -> str:
    compact_layout = getattr(getattr(scope, "manifest", None), "compact_layout", None)
    custom_ref = getattr(compact_layout, "custom", None)
    if custom_ref is None:
        return ""
    custom_rel = f"ONLY {compact_identifier(custom_ref.schema_name)}.{compact_identifier(custom_ref.table_name)}"
    return f" AND NOT EXISTS (SELECT 1 FROM {custom_rel} AS c WHERE c.location_key = {alias}.location_key)"


def _available_base_columns(scope: Any) -> frozenset[str]:
    manifest_cols = getattr(getattr(scope, "manifest", None), "address_columns", None)
    if manifest_cols is not None:
        return frozenset(str(col) for col in manifest_cols)
    return frozenset(col.name for col in EntityAddressUnified.__table__.columns)


def _model_select_columns_sql(scope: Any, alias: str = "a") -> str:
    available_cols = _available_base_columns(scope)
    selected_cols = [f'{alias}."{col}"' for col in _PROMOTED_SELECT_COLUMNS if col in available_cols]
    return ", ".join(selected_cols)


def _has_inferred_npi_column(scope: Any) -> bool:
    return "inferred_npi" in _available_base_columns(scope)


def _base_origin_predicate_sql(scope: Any, alias: str = "a") -> str:
    if "row_origin" not in _available_base_columns(scope):
        return ""
    return f" AND COALESCE({alias}.row_origin, 'base') IN ('base', 'ptg_overlay')"


def _is_custom_origin(address: Mapping[str, Any]) -> bool:
    return str(address.get("row_origin") or "").strip().lower() == "network_custom"


def _is_public_base_street_row(address: Mapping[str, Any]) -> bool:
    origin = str(address.get("row_origin") or "base").strip().lower()
    if origin not in _PUBLIC_ORIGINS:
        return False
    row_type = str(address.get("type") or "").strip().lower()
    if row_type and row_type not in _SERVICE_TYPES:
        return False
    precision = str(address.get("address_precision") or "").strip().lower()
    if precision and precision != "street":
        return False
    return bool(
        _canonical_uuid(address.get("address_key"))
        and _canonical_uuid(address.get("premise_key") or address.get("address_site_key"))
    )


def _resolved_score(address: Mapping[str, Any]) -> int | None:
    raw_score = address.get("address_score")
    if raw_score is None:
        raw_score = address.get("confidence_score")
    if raw_score is None or isinstance(raw_score, bool):
        return None
    try:
        return int(round(float(raw_score)))
    except TypeError, ValueError:
        return None


def _normalized_status(address: Mapping[str, Any]) -> str:
    raw_status = str(address.get("location_status") or "unknown").strip().lower()
    return raw_status if raw_status in STATUS_RANK else "unknown"


def _has_contact_text(entry: Mapping[str, Any], field_name: str) -> bool:
    raw = entry.get(field_name)
    return isinstance(raw, str) and bool(raw.strip())


def _is_direct_provider_owned(address: Mapping[str, Any]) -> bool:
    if address.get("_is_inferred_npi"):
        return False
    entity_type = str(address.get("_address_entity_type") or address.get("entity_type") or "npi").strip().lower()
    return entity_type == "npi"


def _public_row_sort_key(address: Mapping[str, Any]) -> tuple[int, int, int, int, int, int, str]:
    score = _resolved_score(address)
    row_type = str(address.get("type") or "").strip().lower()
    has_phone = _has_contact_text(address, "phone_number") or _has_contact_text(address, "telephone_number")
    has_formatted = _has_contact_text(address, "formatted_address")
    return (
        0 if _is_direct_provider_owned(address) else 1,
        STATUS_RANK.get(_normalized_status(address), 1),
        -(score if score is not None else -1),
        _TYPE_RANK_BY_NAME.get(row_type, 9),
        0 if has_phone else 1,
        0 if has_formatted else 1,
        str(address.get("location_key") or ""),
    )


def _normalize_public_record(mapping: Mapping[str, Any]) -> dict[str, Any]:
    normalized_map = dict(mapping)
    raw_npi = normalized_map.get("npi")
    raw_inferred = normalized_map.get("inferred_npi")
    provider_npi = raw_npi if raw_npi is not None else raw_inferred
    if provider_npi is not None:
        normalized_map["npi"] = int(provider_npi)
    normalized_map["_is_inferred_npi"] = raw_npi is None and raw_inferred is not None
    entity_type = normalized_map.pop("entity_type", None)
    if entity_type not in (None, ""):
        normalized_map["_address_entity_type"] = str(entity_type).strip().lower()
    site_key = _canonical_uuid(normalized_map.get("premise_key") or normalized_map.get("address_site_key"))
    if site_key:
        normalized_map["premise_key"] = site_key
        normalized_map["address_site_key"] = site_key
    address_key = _canonical_uuid(normalized_map.get("address_key"))
    if address_key:
        normalized_map["address_key"] = address_key
    return normalized_map


def _dedupe_public_rows_by_pair(raw_rows: Sequence[Mapping[str, Any]]) -> dict[tuple[int, str], dict[str, Any]]:
    grouped_by_pair: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for raw_row in raw_rows:
        mapping = getattr(raw_row, "_mapping", raw_row)
        if not isinstance(mapping, Mapping):
            continue
        normalized_map = _normalize_public_record(mapping)
        if not _is_public_base_street_row(normalized_map):
            continue
        provider_npi = resolved_row_npi(normalized_map)
        address_key = _canonical_uuid(normalized_map.get("address_key"))
        if provider_npi is not None and address_key:
            grouped_by_pair.setdefault((provider_npi, address_key), []).append(normalized_map)
    winner_by_pair: dict[tuple[int, str], dict[str, Any]] = {}
    for pair, members in grouped_by_pair.items():
        members.sort(key=_public_row_sort_key)
        winner_map = dict(members[0])
        winner_status = _normalized_status(winner_map)
        for sibling in members[1:]:
            if not can_merge_status(winner_status, _normalized_status(sibling)):
                continue
            _merge_contact_tuple(winner_map, sibling, _PHONE_TUPLE_FIELDS)
            _merge_contact_tuple(winner_map, sibling, _FAX_TUPLE_FIELDS)
            _merge_collapsed_source_counts(winner_map, sibling)
        winner_by_pair[pair] = winner_map
    return winner_by_pair


def _overlay_contact_with_fallback(
    target_by_field: dict[str, Any],
    canonical_winner: Mapping[str, Any],
    matched_backup: Mapping[str, Any],
    field_tuple: tuple[str, str, str],
) -> None:
    has_winner_contact = any(_has_contact_text(canonical_winner, name) for name in field_tuple[:2])
    source_map = canonical_winner if has_winner_contact else matched_backup
    for field_name in field_tuple:
        if field_name in source_map:
            target_by_field[field_name] = source_map.get(field_name)
        else:
            target_by_field.pop(field_name, None)


def _apply_promoted_display_fields(
    target_by_field: dict[str, Any],
    canonical_winner: Mapping[str, Any],
    matched_members: Sequence[Mapping[str, Any]],
    *,
    canonical_ak: str,
    matched_aks: Sequence[str],
    preserve_geo_distance: bool = False,
) -> None:
    """Apply canonical display fields while preserving matched LOO scores, coords, and conservative evidence."""
    matched_backup_map = dict(target_by_field)
    geo_preserved_by_field = (
        {name: target_by_field[name] for name in _GEO_PRESERVED_FIELDS if name in target_by_field}
        if preserve_geo_distance
        else {}
    )
    for field_name in _DISPLAY_SCALAR_FIELDS:
        if field_name in canonical_winner:
            target_by_field[field_name] = canonical_winner.get(field_name)
    target_by_field["address_key"] = canonical_ak
    winner_site = _canonical_uuid(canonical_winner.get("premise_key") or canonical_winner.get("address_site_key"))
    if winner_site:
        target_by_field["premise_key"] = winner_site
        target_by_field["address_site_key"] = winner_site
    _overlay_contact_with_fallback(target_by_field, canonical_winner, matched_backup_map, _PHONE_TUPLE_FIELDS)
    _overlay_contact_with_fallback(target_by_field, canonical_winner, matched_backup_map, _FAX_TUPLE_FIELDS)

    for member in matched_members:
        if member.get("address_sources"):
            target_by_field["address_sources"] = _merge_unique_list_values(
                target_by_field.get("address_sources"), member.get("address_sources")
            )
        _merge_collapsed_source_counts(target_by_field, member)
        if _normalized_status(member) == "active":
            target_by_field["location_status"] = "active"

    ordered_merged_keys = [canonical_ak, *(ak for ak in matched_aks if ak != canonical_ak)]
    target_by_field[MERGED_ADDRESS_KEYS_FIELD] = tuple(ordered_merged_keys)
    target_by_field[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] = ordered_merged_keys
    target_by_field[PROMOTED_VERIFIED_MEMBERS_FIELD] = tuple(matched_aks)
    if preserve_geo_distance:
        target_by_field.update(geo_preserved_by_field)
        target_by_field["_cursor_address_key"] = canonical_ak


async def _execute_read_rows(connection: Any, query_sql: str, params_by_name: Mapping[str, Any]) -> list[Any]:
    statement = text(query_sql)
    if hasattr(connection, "all"):
        return list(await connection.all(statement, **params_by_name))
    result_cursor = await connection.execute(statement, dict(params_by_name))
    return list(result_cursor.all())


async def _fetch_public_base_by_keys(
    connection: Any,
    scope: Any,
    pairs: Sequence[tuple[int, str]],
) -> dict[tuple[int, str], dict[str, Any]]:
    base_rel_sql = public_base_relation_sql(scope)
    if not pairs or base_rel_sql is None:
        return {}
    select_cols = _model_select_columns_sql(scope, "a")
    origin_pred = _base_origin_predicate_sql(scope, "a")
    shadow_excl = _custom_shadow_exclusion_sql(scope, "a")
    common_tail = (
        " AND a.type IN ('primary', 'secondary', 'practice', 'site')"
        " AND (a.address_precision IS NULL OR LOWER(BTRIM(a.address_precision)) = 'street')"
        f"{origin_pred}{shadow_excl}"
    )
    branches = [
        f"SELECT {select_cols} FROM {base_rel_sql} AS a"
        f" WHERE a.address_key = req.address_key AND a.npi = req.npi{common_tail}"
    ]
    if _has_inferred_npi_column(scope):
        branches.append(
            f"SELECT {select_cols} FROM {base_rel_sql} AS a"
            f" WHERE a.npi IS NULL AND a.inferred_npi = req.npi AND a.address_key = req.address_key{common_tail}"
        )
    lateral_sql = " UNION ALL ".join(branches)
    query_sql = (
        "WITH req AS ("
        " SELECT DISTINCT t.npi, t.address_key"
        " FROM unnest(CAST(:_promo_npis AS bigint[]), CAST(:_promo_aks AS uuid[])) AS t(npi, address_key)"
        ") "
        f"SELECT {select_cols} FROM req CROSS JOIN LATERAL ({lateral_sql}) AS a"
    )
    unique_pairs = sorted(set(pairs))
    params_by_name = {"_promo_npis": [npi for npi, _ in unique_pairs], "_promo_aks": [ak for _, ak in unique_pairs]}
    raw_rows = await _execute_read_rows(connection, query_sql, params_by_name)
    return _dedupe_public_rows_by_pair(raw_rows)


def _public_site_lookup_query_sql(scope: Any, base_rel_sql: str) -> str:
    """Build an index-driven UNION ALL lateral lookup for public site and fallback key rows."""
    select_cols = _model_select_columns_sql(scope, "a")
    common_tail = (
        " AND a.type IN ('primary', 'secondary', 'practice', 'site')"
        " AND (a.address_precision IS NULL OR LOWER(BTRIM(a.address_precision)) = 'street')"
        f"{_base_origin_predicate_sql(scope, 'a')}{_custom_shadow_exclusion_sql(scope, 'a')}"
    )
    branches = [
        f"SELECT {select_cols} FROM {base_rel_sql} AS a"
        f" WHERE a.premise_key = req.premise_key AND a.npi = req.npi{common_tail}",
        f"SELECT {select_cols} FROM {base_rel_sql} AS a"
        " WHERE a.address_key = req.address_key AND a.npi = req.npi"
        f" AND a.premise_key IS DISTINCT FROM req.premise_key{common_tail}",
    ]
    if _has_inferred_npi_column(scope):
        branches.append(
            f"SELECT {select_cols} FROM {base_rel_sql} AS a"
            " WHERE a.npi IS NULL AND a.inferred_npi = req.npi"
            f" AND (a.premise_key = req.premise_key OR a.address_key = req.address_key){common_tail}"
        )
    lateral_sql = " UNION ALL ".join(branches)
    return (
        "WITH req AS ("
        " SELECT DISTINCT t.npi, t.premise_key, t.address_key"
        " FROM unnest("
        " CAST(:_promo_npis AS bigint[]),"
        " CAST(:_promo_premises AS uuid[]),"
        " CAST(:_promo_aks AS uuid[])"
        " ) AS t(npi, premise_key, address_key)"
        ") "
        f"SELECT {select_cols} FROM req CROSS JOIN LATERAL ({lateral_sql}) AS a"
    )


async def _fetch_public_base_by_sites(
    connection: Any,
    scope: Any,
    request_triples: Sequence[tuple[int, str, str]],
) -> dict[int, list[dict[str, Any]]]:
    """Fetch public street rows for requested (npi, premise_key, address_key) triples."""
    base_rel_sql = public_base_relation_sql(scope)
    if not request_triples or base_rel_sql is None:
        return {}
    unique_triples = sorted(set(request_triples))
    params_by_name = {
        "_promo_npis": [entry[0] for entry in unique_triples],
        "_promo_premises": [entry[1] for entry in unique_triples],
        "_promo_aks": [entry[2] for entry in unique_triples],
    }
    raw_rows = await _execute_read_rows(connection, _public_site_lookup_query_sql(scope, base_rel_sql), params_by_name)
    by_npi: dict[int, list[dict[str, Any]]] = {}
    seen_by_npi: dict[int, set[str]] = {}
    for raw_row in raw_rows:
        mapping = getattr(raw_row, "_mapping", raw_row)
        if not isinstance(mapping, Mapping):
            continue
        normalized_map = _normalize_public_record(mapping)
        if not _is_public_base_street_row(normalized_map):
            continue
        provider_npi = resolved_row_npi(normalized_map)
        if provider_npi is None:
            continue
        loc_key = str(normalized_map.get("location_key") or "")
        if loc_key:
            seen_locs = seen_by_npi.setdefault(provider_npi, set())
            if loc_key in seen_locs:
                continue
            seen_locs.add(loc_key)
        by_npi.setdefault(provider_npi, []).append(normalized_map)
    return by_npi


def _collect_geo_promotion_targets(
    provider_results: Sequence[dict[str, Any]],
) -> list[tuple[dict[str, Any], int, str, str]]:
    promotion_entries: list[tuple[dict[str, Any], int, str, str]] = []
    for provider_row in provider_results:
        if not isinstance(provider_row, dict) or _is_custom_origin(provider_row):
            continue
        raw_npi = resolved_row_npi(provider_row)
        shown_ak = _canonical_uuid(provider_row.get("address_key"))
        office_key = _canonical_uuid(provider_row.get("_geo_office_key"))
        if raw_npi is None or not shown_ak or not office_key or shown_ak == office_key:
            continue
        promotion_entries.append((provider_row, raw_npi, shown_ak, office_key))
    return promotion_entries


def _resolved_geo_matched_keys(
    provider_row: Mapping[str, Any],
    provider_npi: int,
    shown_ak: str,
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]],
) -> tuple[str, ...]:
    prior_merged = merged_keys_by_office.pop((provider_npi, shown_ak), None)
    if prior_merged is None:
        raw_public = provider_row.get(PUBLIC_MERGED_ADDRESS_KEYS_FIELD)
        prior_merged = tuple(raw_public) if isinstance(raw_public, (list, tuple)) and raw_public else (shown_ak,)
    return tuple(dict.fromkeys(ak for raw in prior_merged if (ak := _canonical_uuid(raw))))


async def _fetch_geo_base_and_statuses(
    connection: Any,
    scope: Any,
    promotion_entries: Sequence[tuple[dict[str, Any], int, str, str]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None,
) -> tuple[dict[tuple[int, str], dict[str, Any]], dict[tuple[int, str], str]]:
    """Fetch public base winners and resolve real location statuses without mutating geo rows."""
    lookup_pairs = {(provider_npi, office_key) for _, provider_npi, _, office_key in promotion_entries}
    if apply_statuses is not None:
        lookup_pairs.update(
            (provider_npi, shown_ak)
            for provider_row, provider_npi, shown_ak, _ in promotion_entries
            if "location_status" not in provider_row
        )
    base_by_pair = await _fetch_public_base_by_keys(connection, scope, sorted(lookup_pairs))
    if apply_statuses is None:
        return base_by_pair, {}
    probe_by_pair: dict[tuple[int, str], dict[str, Any]] = {}
    for provider_row, provider_npi, shown_ak, office_key in promotion_entries:
        winner_map = base_by_pair.get((provider_npi, office_key))
        if winner_map is None:
            continue
        probe_by_pair[(provider_npi, office_key)] = winner_map
        if "location_status" not in provider_row:
            matched_base = base_by_pair.get((provider_npi, shown_ak))
            probe_by_pair[(provider_npi, shown_ak)] = (
                dict(matched_base) if matched_base is not None else dict(provider_row)
            )
    if not probe_by_pair:
        return base_by_pair, {}
    await apply_statuses(list(probe_by_pair.values()))
    return base_by_pair, {pair: _normalized_status(probe) for pair, probe in probe_by_pair.items()}


async def promote_geo_page_canonical_offices(
    connection: Any,
    provider_results: Sequence[dict[str, Any]],
    *,
    scope: Any,
    merged_keys_by_office: dict[tuple[int, str], tuple[str, ...]],
    allowed_lks_by_office: dict[tuple[int, str], tuple[str, ...]],
    min_score: int = _PUBLIC_OFFICE_FLOOR,
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Promote matched network geo rows to their precomputed public canonical office winner."""
    if public_base_relation_sql(scope) is None:
        return {}
    promotion_entries = _collect_geo_promotion_targets(provider_results)
    if not promotion_entries:
        return {}
    base_by_pair, status_by_pair = await _fetch_geo_base_and_statuses(
        connection, scope, promotion_entries, apply_statuses
    )
    effective_floor = max(_PUBLIC_OFFICE_FLOOR, int(min_score or 0))
    promoted_members_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for provider_row, provider_npi, shown_ak, office_key in promotion_entries:
        winner_map = base_by_pair.get((provider_npi, office_key))
        if winner_map is None:
            continue
        matched_site = _canonical_uuid(provider_row.get("premise_key") or provider_row.get("address_site_key"))
        winner_site = _canonical_uuid(winner_map.get("premise_key") or winner_map.get("address_site_key"))
        winner_score = _resolved_score(winner_map)
        if not matched_site or matched_site != winner_site or winner_score is None or winner_score < effective_floor:
            continue
        matched_status = (
            _normalized_status(provider_row)
            if "location_status" in provider_row
            else status_by_pair.get((provider_npi, shown_ak), "unknown")
        )
        winner_status = status_by_pair.get((provider_npi, office_key), _normalized_status(winner_map))
        if not can_merge_status(matched_status, winner_status):
            continue
        matched_aks = _resolved_geo_matched_keys(provider_row, provider_npi, shown_ak, merged_keys_by_office)
        if not matched_aks:
            continue
        _apply_promoted_display_fields(
            provider_row,
            winner_map,
            (dict(provider_row),),
            canonical_ak=office_key,
            matched_aks=matched_aks,
            preserve_geo_distance=True,
        )
        merged_keys_by_office[(provider_npi, office_key)] = (
            office_key,
            *(ak for ak in matched_aks if ak != office_key),
        )
        promoted_members_by_office[(provider_npi, office_key)] = matched_aks
        raw_loc = str(provider_row.get("_geo_location_key") or provider_row.get("location_key") or "").strip()
        if raw_loc and (provider_npi, shown_ak) not in allowed_lks_by_office:
            allowed_lks_by_office[(provider_npi, shown_ak)] = (raw_loc,)
    return promoted_members_by_office


def _plan_public_clusters_for_npi(
    provider_npi: int,
    public_rows: Sequence[dict[str, Any]],
    *,
    min_score: int,
    dedupe_and_rank: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """Run unfiltered same-site collapse on public base rows to obtain canonical winner mappings."""
    ranked_public = dedupe_and_rank(public_rows)
    if len(ranked_public) <= 1:
        return {}, {}
    public_floor = max(int(min_score), 0)
    visible_public_rows: list[dict[str, Any]] = []
    ambiguity_public_rows: list[dict[str, Any]] = []
    for public_row in ranked_public:
        score = _resolved_score(public_row)
        if public_floor == 0 or score is None or score >= public_floor:
            visible_public_rows.append(public_row)
        else:
            ambiguity_public_rows.append(public_row)
    collapsed_public, merged_by_office = collapse_same_site_addresses(
        visible_public_rows,
        npi=provider_npi,
        allow_specificity_fold=True,
        ambiguity_rows=ambiguity_public_rows or None,
        is_ranked=True,
    )
    if not merged_by_office:
        return {}, {}
    winner_row_by_ak = {
        ak: collapsed_row
        for collapsed_row in collapsed_public
        if (ak := _canonical_uuid(collapsed_row.get("address_key")))
    }
    winner_ak_by_member: dict[str, str] = {}
    for (_office_npi, winner_ak), member_aks in merged_by_office.items():
        if winner_ak not in winner_row_by_ak:
            continue
        for member_ak in member_aks:
            winner_ak_by_member[member_ak] = winner_ak
    return winner_ak_by_member, winner_row_by_ak


def _record_identity_binding(
    identity_text: str,
    target_pair: tuple[int, str],
    alias_identities: list[str],
    alias_targets_by_id: dict[str, tuple[int, str]],
    lks_by_ak: dict[str, list[str]],
) -> None:
    if identity_text not in alias_targets_by_id:
        alias_identities.append(identity_text)
        alias_targets_by_id[identity_text] = target_pair
    if identity_text.startswith("location:") and (lk := identity_text.removeprefix("location:")):
        lks_by_ak.setdefault(target_pair[1], []).append(lk)


def _collect_matched_row_identities(
    matched_group: Sequence[Mapping[str, Any]],
    provider_npi: int,
) -> tuple[list[str], dict[str, tuple[int, str]], dict[str, tuple[str, ...]], tuple[str, ...]] | None:
    """Flatten nested physical identities and attribute each location_key to its exact member address_key."""
    alias_identities: list[str] = []
    alias_targets_by_id: dict[str, tuple[int, str]] = {}
    lks_by_ak: dict[str, list[str]] = {}
    verified_aks: list[str] = []
    for matched_row in matched_group:
        matched_ak = _canonical_uuid(matched_row.get("address_key"))
        if not matched_ak:
            return None
        verified_aks.append(matched_ak)
        raw_lk = str(matched_row.get("location_key") or "").strip()
        if raw_lk:
            lks_by_ak.setdefault(matched_ak, []).append(raw_lk)
        for base_id in matched_row.get("_base_row_identities") or ():
            if base_text := str(base_id or "").strip():
                _record_identity_binding(
                    base_text, (provider_npi, matched_ak), alias_identities, alias_targets_by_id, lks_by_ak
                )
        existing_targets = matched_row.get(ALIAS_IDENTITY_TARGETS_FIELD) or {}
        for alias_id in matched_row.get(ALIAS_ROW_IDENTITIES_FIELD) or ():
            alias_text = str(alias_id or "").strip()
            if not alias_text:
                continue
            target_pair = existing_targets.get(alias_text)
            if not isinstance(target_pair, tuple) or len(target_pair) != 2:
                return None
            target_ak = _canonical_uuid(target_pair[1])
            if not target_ak:
                return None
            verified_aks.append(target_ak)
            _record_identity_binding(
                alias_text, (int(target_pair[0]), target_ak), alias_identities, alias_targets_by_id, lks_by_ak
            )
        for merged_ak in matched_row.get(MERGED_ADDRESS_KEYS_FIELD) or ():
            if clean_ak := _canonical_uuid(merged_ak):
                verified_aks.append(clean_ak)
    unique_aks = tuple(dict.fromkeys(verified_aks))
    clean_lks_by_ak = {ak: tuple(dict.fromkeys(lks)) for ak, lks in lks_by_ak.items() if lks}
    if clean_lks_by_ak and any(ak not in clean_lks_by_ak for ak in unique_aks):
        return None
    return alias_identities, alias_targets_by_id, clean_lks_by_ak, unique_aks


def _build_promoted_candidate(
    provider_npi: int,
    canonical_ak: str,
    canonical_winner: Mapping[str, Any],
    matched_group: Sequence[dict[str, Any]],
) -> dict[str, Any] | None:
    """Promote one or more matched network rows into their public canonical display office."""
    collected = _collect_matched_row_identities(matched_group, provider_npi)
    if collected is None:
        return None
    alias_identities, alias_targets_by_id, lks_by_ak, matched_aks = collected
    primary_matched_map = dict(matched_group[0])
    _apply_promoted_display_fields(
        primary_matched_map,
        canonical_winner,
        matched_group,
        canonical_ak=canonical_ak,
        matched_aks=matched_aks,
    )
    primary_matched_map["_base_row_identities"] = []
    primary_matched_map.pop("location_key", None)
    if alias_identities:
        primary_matched_map[ALIAS_ROW_IDENTITIES_FIELD] = alias_identities
        primary_matched_map[ALIAS_IDENTITY_TARGETS_FIELD] = alias_targets_by_id
    if lks_by_ak:
        primary_matched_map[PROMOTED_MATCHED_LOCATIONS_FIELD] = lks_by_ak
    return primary_matched_map


def _merge_matched_same_office(
    provider_npi: int,
    canonical_ak: str,
    matched_group: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """Collapse multiple matched network rows when the canonical winner itself is already matched."""
    ordered = sorted(
        matched_group,
        key=lambda entry: 0 if _canonical_uuid(entry.get("address_key")) == canonical_ak else 1,
    )
    from api.npi_address_alias_hydration import merge_ordered_collapsed_members

    merged_row, _ = merge_ordered_collapsed_members(
        [(entry, _canonical_uuid(entry.get("address_key"))) for entry in ordered],
        default_npi=provider_npi,
    )
    best_score_owner = max(matched_group, key=lambda entry: _resolved_score(entry) or -1)
    if (_resolved_score(best_score_owner) or -1) > (_resolved_score(merged_row) or -1):
        from api.npi_address_score_helpers import _apply_score_bundle

        _apply_score_bundle(merged_row, best_score_owner)
    collected = _collect_matched_row_identities(matched_group, provider_npi)
    if collected is not None and collected[2]:
        merged_row[PROMOTED_MATCHED_LOCATIONS_FIELD] = collected[2]
    return merged_row


def _resolve_matched_canonical_group(
    provider_npi: int,
    canonical_ak: str,
    group: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Merge only premise- and status-compatible matched siblings into an already-matched canonical row."""
    if len(group) <= 1:
        return list(group)
    canonical_rows = [entry for entry in group if _canonical_uuid(entry.get("address_key")) == canonical_ak]
    canonical_anchor = canonical_rows[0]
    compatible_rows = list(canonical_rows)
    incompatible_rows: list[dict[str, Any]] = []
    for entry in group:
        if _canonical_uuid(entry.get("address_key")) == canonical_ak:
            continue
        if _can_promote_group_to_winner((entry,), canonical_anchor):
            compatible_rows.append(entry)
        else:
            incompatible_rows.append(entry)
    merged_canonical = (
        compatible_rows[0]
        if len(compatible_rows) == 1
        else _merge_matched_same_office(provider_npi, canonical_ak, compatible_rows)
    )
    return [merged_canonical, *incompatible_rows]


def _can_promote_group_to_winner(
    matched_group: Sequence[Mapping[str, Any]],
    canonical_winner: Mapping[str, Any],
) -> bool:
    winner_site = _canonical_uuid(canonical_winner.get("premise_key") or canonical_winner.get("address_site_key"))
    winner_status = _normalized_status(canonical_winner)
    if not winner_site:
        return False
    for member in matched_group:
        member_site = _canonical_uuid(member.get("premise_key") or member.get("address_site_key"))
        if member_site != winner_site or not can_merge_status(_normalized_status(member), winner_status):
            return False
    return True


def _apply_npi_canonical_promotions(
    provider_npi: int,
    matched_rows: Sequence[dict[str, Any]],
    public_rows: Sequence[dict[str, Any]],
    *,
    min_score: int,
    dedupe_and_rank: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    winner_ak_by_member, winner_row_by_ak = _plan_public_clusters_for_npi(
        provider_npi, public_rows, min_score=min_score, dedupe_and_rank=dedupe_and_rank
    )
    if not winner_ak_by_member:
        return list(matched_rows)
    custom_aks = {
        ak
        for matched_item in matched_rows
        if _is_custom_origin(matched_item) and (ak := _canonical_uuid(matched_item.get("address_key")))
    }
    grouped_rows_by_office: dict[str, list[dict[str, Any]]] = {}
    ordered_slots: list[tuple[str, dict[str, Any] | None]] = []
    for matched_row in matched_rows:
        matched_ak = _canonical_uuid(matched_row.get("address_key"))
        canonical_ak = winner_ak_by_member.get(matched_ak or "")
        if (
            _is_custom_origin(matched_row)
            or not _is_public_base_street_row(matched_row)
            or not canonical_ak
            or canonical_ak in custom_aks
        ):
            ordered_slots.append(("direct", matched_row))
            continue
        if canonical_ak not in grouped_rows_by_office:
            grouped_rows_by_office[canonical_ak] = []
            ordered_slots.append((canonical_ak, None))
        grouped_rows_by_office[canonical_ak].append(matched_row)

    promoted_rows: list[dict[str, Any]] = []
    for slot_kind, direct_row in ordered_slots:
        if slot_kind == "direct":
            assert direct_row is not None
            promoted_rows.append(direct_row)
            continue
        group = grouped_rows_by_office[slot_kind]
        matched_ak_set = {_canonical_uuid(entry.get("address_key")) for entry in group}
        if slot_kind in matched_ak_set:
            promoted_rows.extend(_resolve_matched_canonical_group(provider_npi, slot_kind, group))
            continue
        canonical_winner = winner_row_by_ak.get(slot_kind)
        promoted_entry = (
            _build_promoted_candidate(provider_npi, slot_kind, canonical_winner, group)
            if canonical_winner is not None and _can_promote_group_to_winner(group, canonical_winner)
            else None
        )
        promoted_rows.extend([promoted_entry] if promoted_entry is not None else group)
    return promoted_rows


async def promote_network_addresses_map(
    connection: Any,
    addresses_by_npi: Mapping[int, Sequence[dict[str, Any]]],
    *,
    scope: Any,
    min_score: int | Mapping[int, int],
    dedupe_and_rank: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> dict[int, list[dict[str, Any]]]:
    """Promote matched network rows across one or many NPIs to their proven public canonical office."""
    if public_base_relation_sql(scope) is None or connection is None:
        return {provider_npi: list(address_rows) for provider_npi, address_rows in addresses_by_npi.items()}
    request_triples: list[tuple[int, str, str]] = []
    for provider_npi, address_rows in addresses_by_npi.items():
        for address in address_rows:
            if _is_custom_origin(address) or not _is_public_base_street_row(address):
                continue
            site_key = _canonical_uuid(address.get("premise_key") or address.get("address_site_key"))
            address_key = _canonical_uuid(address.get("address_key"))
            if site_key and address_key:
                request_triples.append((int(provider_npi), site_key, address_key))
    if not request_triples:
        return {provider_npi: list(address_rows) for provider_npi, address_rows in addresses_by_npi.items()}
    public_by_npi = await _fetch_public_base_by_sites(connection, scope, request_triples)
    if not public_by_npi:
        return {provider_npi: list(address_rows) for provider_npi, address_rows in addresses_by_npi.items()}
    if apply_statuses is not None:
        all_public_rows = [public_row for public_rows in public_by_npi.values() for public_row in public_rows]
        if all_public_rows:
            await apply_statuses(all_public_rows)
    floor_lookup = min_score if isinstance(min_score, Mapping) else None
    default_floor = 0 if isinstance(min_score, Mapping) else int(min_score)
    return {
        provider_npi: (
            _apply_npi_canonical_promotions(
                provider_npi,
                address_rows,
                public_by_npi[provider_npi],
                min_score=int(floor_lookup.get(provider_npi, default_floor))
                if floor_lookup is not None
                else default_floor,
                dedupe_and_rank=dedupe_and_rank,
            )
            if provider_npi in public_by_npi and address_rows
            else list(address_rows)
        )
        for provider_npi, address_rows in addresses_by_npi.items()
    }


def build_promoted_address_key_candidate(
    provider_npi: int,
    canonical_ak: str,
    canonical_winner: Mapping[str, Any],
    matched_group: Sequence[dict[str, Any]],
) -> dict[str, Any] | None:
    """Build one promoted candidate for an exact canonical address_key network lookup."""
    if not _can_promote_group_to_winner(matched_group, canonical_winner):
        return None
    return _build_promoted_candidate(provider_npi, canonical_ak, canonical_winner, matched_group)


def sync_detail_cache_promoted_entry(
    cache_map: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]],
    response_cache: Mapping[str, Any],
    cache_key: str,
    members_by_office: Mapping[tuple[int, str], Sequence[str]] | None,
) -> None:
    """Keep cached promoted-office snapshots aligned with the detail response cache in O(1)."""
    if not response_cache:
        cache_map.clear()
    snapshot = snapshot_promoted_office_members(members_by_office) if members_by_office else ()
    if snapshot:
        cache_map[cache_key] = snapshot
    else:
        cache_map.pop(cache_key, None)


def snapshot_merged_office_locations(
    locations_by_office: Mapping[tuple[int, str], Sequence[str]] | None,
) -> tuple[tuple[int, str, tuple[str, ...]], ...]:
    """Build an immutable sorted snapshot of location_key bounds for cache storage."""
    if not locations_by_office:
        return ()
    return tuple(
        (int(office_npi), str(member_ak), tuple(location_keys))
        for (office_npi, member_ak), location_keys in sorted(locations_by_office.items())
        if location_keys
    )


def restore_merged_office_locations(snapshot: Sequence[tuple[int, str, tuple[str, ...]]] | None) -> None:
    """Restore cached location_key bounds into the active request context."""
    if not snapshot:
        return
    from api.npi_address_alias_hydration import record_merged_office_location_keys

    record_merged_office_location_keys({(int(npi), str(ak)): tuple(lks) for npi, ak, lks in snapshot if lks})


def sync_detail_cache_locations_entry(
    cache_map: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]],
    response_cache: Mapping[str, Any],
    cache_key: str,
    locations_by_office: Mapping[tuple[int, str], Sequence[str]] | None,
) -> None:
    """Keep cached location-bound snapshots aligned with the detail response cache in O(1)."""
    if not response_cache:
        cache_map.clear()
    snapshot = snapshot_merged_office_locations(locations_by_office) if locations_by_office else ()
    if snapshot:
        cache_map[cache_key] = snapshot
    else:
        cache_map.pop(cache_key, None)


async def resolve_promoted_address_key_members(
    connection: Any,
    provider_npi: int,
    address_key: str,
    *,
    scope: Any,
    min_score: int,
    dedupe_and_rank: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> tuple[tuple[str, ...], dict[str, Any] | None]:
    """Resolve absorbed member keys when an exact network lookup asks for a promoted canonical key."""
    canonical_ak = _canonical_uuid(address_key)
    if public_base_relation_sql(scope) is None or connection is None or not canonical_ak:
        return (), None
    winner_by_pair = await _fetch_public_base_by_keys(connection, scope, [(int(provider_npi), canonical_ak)])
    public_target = winner_by_pair.get((int(provider_npi), canonical_ak))
    if public_target is None:
        return (), None
    site_key = _canonical_uuid(public_target.get("premise_key") or public_target.get("address_site_key"))
    if not site_key:
        return (), None
    public_by_npi = await _fetch_public_base_by_sites(connection, scope, [(int(provider_npi), site_key, canonical_ak)])
    public_rows = public_by_npi.get(int(provider_npi), [])
    if len(public_rows) <= 1:
        return (), None
    if apply_statuses is not None:
        await apply_statuses(public_rows)
    winner_ak_by_member, winner_row_by_ak = _plan_public_clusters_for_npi(
        int(provider_npi), public_rows, min_score=min_score, dedupe_and_rank=dedupe_and_rank
    )
    member_aks = tuple(
        sorted(
            member_ak
            for member_ak, resolved_ak in winner_ak_by_member.items()
            if resolved_ak == canonical_ak and member_ak != canonical_ak
        )
    )
    if not member_aks:
        return (), None
    return member_aks, winner_row_by_ak.get(canonical_ak) or public_target


async def resolve_exact_promoted_detail(
    provider_npi: int,
    address_key: str | None,
    *,
    eligibility_and_score: tuple[bool, int, bool],
    session: Any,
    scope: Any,
    fetch_site_candidates: Callable[[str], Any],
    dedupe_and_rank: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
    apply_statuses: Callable[[list[dict[str, Any]]], Awaitable[Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Fetch matched network rows backing an exact promoted canonical address_key detail lookup."""
    is_eligible, min_score, is_score_explicit = eligibility_and_score
    if not is_eligible or not address_key or session is None or not is_eligible_promotion_scope(scope):
        return [], None
    floors_to_try = [min_score] + ([0] if min_score > 0 and not is_score_explicit else [])
    for candidate_floor in floors_to_try:
        member_aks, candidate_winner = await resolve_promoted_address_key_members(
            session,
            provider_npi,
            address_key,
            scope=scope,
            min_score=candidate_floor,
            dedupe_and_rank=dedupe_and_rank,
            apply_statuses=apply_statuses,
        )
        if not member_aks or candidate_winner is None:
            continue
        winner_site_key = str(candidate_winner.get("premise_key") or candidate_winner.get("address_site_key") or "")
        site_candidates = await fetch_site_candidates(winner_site_key) if winner_site_key else []
        member_ak_set = set(member_aks)
        matched_candidates = [
            candidate
            for candidate in site_candidates
            if str(candidate.get("address_key") or "").lower() in member_ak_set
            and not _is_custom_origin(candidate)
            and _is_public_base_street_row(candidate)
        ]
        if matched_candidates:
            if candidate_floor == 0 and min_score > 0:
                if any((_resolved_score(matched_entry) or 0) >= min_score for matched_entry in matched_candidates):
                    continue
            return matched_candidates, candidate_winner
    return [], None


async def promote_detail_addresses(
    provider_npi: int,
    addresses: list[dict[str, Any]],
    *,
    exact_target: tuple[str | None, Mapping[str, Any] | None],
    can_promote_flat: bool,
    session: Any,
    scope: Any,
    min_score: int,
    callbacks: tuple[
        Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
        Callable[[list[dict[str, Any]]], Awaitable[Any]] | None,
    ],
) -> list[dict[str, Any]]:
    """Apply either exact-key or flat unkeyed canonical display promotion to detail candidates."""
    if not addresses:
        return addresses
    address_key, promoted_exact_winner = exact_target
    if promoted_exact_winner is not None and address_key is not None:
        promoted_entry = build_promoted_address_key_candidate(
            provider_npi, address_key, promoted_exact_winner, addresses
        )
        return [promoted_entry] if promoted_entry is not None else []
    if not can_promote_flat or session is None or not is_eligible_promotion_scope(scope):
        return addresses
    dedupe_and_rank, apply_statuses = callbacks
    promoted_by_npi = await promote_network_addresses_map(
        session,
        {provider_npi: addresses},
        scope=scope,
        min_score=min_score,
        dedupe_and_rank=dedupe_and_rank,
        apply_statuses=apply_statuses,
    )
    return promoted_by_npi.get(provider_npi, addresses)


async def project_with_promoted_bindings(
    provider_rows: Sequence[dict[str, Any]],
    *,
    project_fn: Callable[..., Any],
    project_options_by_name: Mapping[str, Any],
    promoted_members: Mapping[tuple[int, str], Sequence[str]] | None,
    promoted_locations: Mapping[tuple[int, str], Sequence[str]] | None,
) -> Any:
    """Bind promoted office members and matched location bounds around managed metadata projection."""
    if not promoted_members and not promoted_locations:
        return await project_fn(provider_rows, **project_options_by_name)
    from api.npi_address_alias_hydration import bind_merged_office_location_keys, record_merged_office_location_keys

    with bind_promoted_office_members(), bind_merged_office_location_keys():
        if promoted_members:
            record_promoted_office_members(promoted_members)
        if promoted_locations:
            record_merged_office_location_keys(promoted_locations)
        return await project_fn(provider_rows, **project_options_by_name)


def record_detail_office_bindings(
    selected_candidates: Sequence[Mapping[str, Any]],
    *,
    provider_npi: int,
    is_flat: bool,
) -> tuple[
    dict[tuple[int, str], tuple[str, ...]],
    dict[tuple[int, str], tuple[str, ...]],
    dict[tuple[int, str], tuple[str, ...]],
]:
    """Extract and record merged, promoted, and location-bound office mappings for detail projection."""
    from api.npi_address_alias_hydration import record_merged_office_location_keys
    from api.npi_address_site_collapse import extract_merged_office_address_keys, record_merged_office_address_keys

    if not is_flat or not selected_candidates:
        return {}, {}, {}
    merged_by_office = extract_merged_office_address_keys(selected_candidates, default_npi=provider_npi)
    promoted_by_office = extract_promoted_office_members(selected_candidates, default_npi=provider_npi)
    locations_by_office = extract_promoted_office_locations(selected_candidates, default_npi=provider_npi)
    record_merged_office_address_keys(merged_by_office)
    record_promoted_office_members(promoted_by_office)
    record_merged_office_location_keys(locations_by_office)
    return merged_by_office, promoted_by_office, locations_by_office


def detail_cache_get(
    caches: tuple[Any, dict[str, Any], dict[str, Any], dict[str, Any]],
    cache_key: str,
    *,
    ttl_seconds: float,
    max_keys: int,
    now_monotonic: float,
) -> bytes | None:
    """Read a cached detail payload and restore its merged, promoted, and location office bindings."""
    from api.npi_address_site_collapse import restore_merged_office_address_keys

    response_cache, merged_cache, promoted_cache, locations_cache = caches
    if ttl_seconds <= 0 or max_keys <= 0:
        return None
    entry = response_cache.get(cache_key)
    if entry is None:
        return None
    cached_at, response_bytes = entry
    if (now_monotonic - cached_at) > ttl_seconds:
        response_cache.pop(cache_key, None)
        merged_cache.pop(cache_key, None)
        promoted_cache.pop(cache_key, None)
        locations_cache.pop(cache_key, None)
        return None
    response_cache.move_to_end(cache_key)
    restore_merged_office_address_keys(merged_cache.get(cache_key))
    restore_promoted_office_members(promoted_cache.get(cache_key))
    restore_merged_office_locations(locations_cache.get(cache_key))
    return response_bytes


def detail_cache_set(
    caches: tuple[Any, dict[str, Any], dict[str, Any], dict[str, Any]],
    cache_key: str,
    response_bytes: bytes,
    office_bindings: tuple[
        Mapping[tuple[int, str], tuple[str, ...]] | None,
        Mapping[tuple[int, str], tuple[str, ...]] | None,
        Mapping[tuple[int, str], tuple[str, ...]] | None,
    ],
    *,
    ttl_seconds: float,
    max_keys: int,
    now_monotonic: float,
) -> bytes:
    """Write a cached detail payload and synchronize merged, promoted, and location snapshots."""
    from api.npi_address_site_collapse import sync_detail_cache_merged_entry

    response_cache, merged_cache, promoted_cache, locations_cache = caches
    if ttl_seconds <= 0 or max_keys <= 0:
        return response_bytes
    merged_keys, promoted_members, promoted_locations = office_bindings
    sync_detail_cache_merged_entry(merged_cache, response_cache, cache_key, merged_keys)
    sync_detail_cache_promoted_entry(promoted_cache, response_cache, cache_key, promoted_members)
    sync_detail_cache_locations_entry(locations_cache, response_cache, cache_key, promoted_locations)
    response_cache[cache_key] = (now_monotonic, response_bytes)
    response_cache.move_to_end(cache_key)
    while len(response_cache) > max_keys:
        evicted_key, _ = response_cache.popitem(last=False)
        merged_cache.pop(evicted_key, None)
        promoted_cache.pop(evicted_key, None)
        locations_cache.pop(evicted_key, None)
    return response_bytes
