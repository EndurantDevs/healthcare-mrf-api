# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Cohesive address-score, merge, ranking, and overlay SQL helpers for NPI endpoints."""

from __future__ import annotations

import contextlib
import json
import logging
import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

from api.address_score_filter import (
    address_score_filter_sql,
    is_strict_address_score,
    network_geo_score_filter_sql,
    parse_min_address_score_with_flag,
)
from api.address_source_filter import parse_min_address_sources
from api.network_address_scope import current_network_address_scope

_NPI_LOGGER = logging.getLogger("api.endpoint.npi")

PUBLIC_ADDRESS_SITE_KEY = "address_site_key"
PUBLIC_ADDRESS_SCORE_KEY = "address_score"
PUBLIC_ADDRESS_SCORE_TIER_KEY = "address_score_tier"
PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY = "provider_directory_sources"
UHC_PROVIDER_FILE_ADDRESS_STATUS = "payer_directory_candidate"

_INTEGER_SCORE_FIELDS = (
    "address_score",
    "address_score_tier",
    "confidence_score",
    "confidence_tier",
)

HYDRATED_IDENTITY_SCALAR_FIELDS = (
    "archive_identity_version",
    "base_address_version",
    "confidence_score",
    "confidence_tier",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "entity_id",
    "entity_name",
    "entity_subtype",
    "entity_type",
    "freshness_score",
    "inference_confidence",
    "inference_method",
    "location_confidence_id",
    "location_key",
    "row_origin",
    "source_mask",
    "address_source_mask",
    "city_norm",
    "county_fips",
    "state_code",
    "zip5",
    "inferred_npi",
)


def _attach_public_address_score(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    score = source.get(PUBLIC_ADDRESS_SCORE_KEY)
    if score is None:
        score = source.get("confidence_score")
    if score is not None and not isinstance(score, bool):
        with contextlib.suppress(TypeError, ValueError):
            target[PUBLIC_ADDRESS_SCORE_KEY] = int(round(float(score)))
    tier = source.get(PUBLIC_ADDRESS_SCORE_TIER_KEY)
    if tier is None:
        tier = source.get("confidence_tier")
    if tier is not None and not isinstance(tier, bool):
        with contextlib.suppress(TypeError, ValueError):
            target[PUBLIC_ADDRESS_SCORE_TIER_KEY] = int(round(float(tier)))


def _is_public_street_level_address(address: Any) -> bool:
    if not isinstance(address, dict):
        return False
    precision = address.get("address_precision")
    if precision is None:
        return True
    return str(precision).strip().lower() == "street"


def _address_type_rank(address: Mapping[str, Any]) -> int:
    return {
        "primary": 0,
        "practice": 1,
        "site": 2,
        "secondary": 3,
        "mail": 4,
    }.get(str(address.get("type") or "").strip().lower(), 9)


def _json_merge_identity_marker(raw_value: Any) -> str:
    if type(raw_value) is str:
        return json.encoder.encode_basestring_ascii(raw_value)
    if type(raw_value) is bool:
        return "true" if raw_value else "false"
    if type(raw_value) is int:
        return str(raw_value)
    return json.dumps(raw_value, sort_keys=True, default=str)


def _merge_unique_list_values(first: Any, second: Any) -> list[Any]:
    merged_values: list[Any] = []
    seen_markers: set[str] = set()
    for raw_group in (first, second):
        if raw_group is None:
            continue
        candidates = raw_group if isinstance(raw_group, list) else [raw_group]
        for entry in candidates:
            if entry in (None, ""):
                continue
            marker = _json_merge_identity_marker(entry)
            if marker in seen_markers:
                continue
            seen_markers.add(marker)
            merged_values.append(entry)
    return merged_values


def _merge_address_lists(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    for key in (
        "address_sources",
        "source_record_ids",
        PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY,
        "_base_row_identities",
        "aca_plan_array",
        "aca_network_array",
        "ptg_plan_array",
        "ptg_source_array",
        "group_plan_array",
        "taxonomy_array",
        "plans_network_array",
        "procedures_array",
        "medications_array",
    ):
        merged_entries = _merge_unique_list_values(base.get(key), duplicate.get(key))
        if merged_entries:
            base[key] = merged_entries


def _fill_address_scalars(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    for key in (
        "telephone_number",
        "phone_number",
        "phone_extension",
        "fax_number",
        "fax_number_digits",
        "fax_extension",
        "formatted_address",
        "lat",
        "long",
        "date_added",
        "last_seen_at",
        "place_id",
        "premise_key",
        PUBLIC_ADDRESS_SITE_KEY,
    ):
        if base.get(key) in (None, "") and duplicate.get(key) not in (None, ""):
            base[key] = duplicate.get(key)


def _fill_hydrated_identity_scalars(
    location_map: dict[str, Any],
    hydrated_identity_map: Mapping[str, Any],
) -> None:
    """Fill row-specific evidence only from the selected base identity."""
    for field_name in HYDRATED_IDENTITY_SCALAR_FIELDS:
        if location_map.get(field_name) in (None, "") and hydrated_identity_map.get(field_name) not in (None, ""):
            location_map[field_name] = hydrated_identity_map.get(field_name)


def _merge_address_score_fields(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    for max_int_field in (
        "distinct_payer_count",
        "distinct_fhir_payer_count",
        "distinct_mrf_only_payer_count",
    ):
        base_val = base.get(max_int_field)
        dup_val = duplicate.get(max_int_field)
        if base_val is not None or dup_val is not None:
            base[max_int_field] = max(int(base_val or 0), int(dup_val or 0))
    for max_num_field in (
        *_INTEGER_SCORE_FIELDS,
        "fhir_payer_credit",
        "mrf_only_payer_credit",
    ):
        base_num = _address_number(base, max_num_field)
        dup_num = _address_number(duplicate, max_num_field)
        if base_num is not None or dup_num is not None:
            winner = dup_num if base_num is None else (base_num if dup_num is None else max(base_num, dup_num))
            base[max_num_field] = (
                int(winner) if max_num_field in _INTEGER_SCORE_FIELDS and float(winner).is_integer() else winner
            )
    if base.get("is_hospital_facility") is not None or duplicate.get("is_hospital_facility") is not None:
        base["is_hospital_facility"] = bool(base.get("is_hospital_facility") or duplicate.get("is_hospital_facility"))
    base_min_loc = base.get("min_payer_npi_location_count")
    dup_min_loc = duplicate.get("min_payer_npi_location_count")
    min_loc_candidates = [int(count) for count in (base_min_loc, dup_min_loc) if count is not None and int(count) > 0]
    if min_loc_candidates:
        base["min_payer_npi_location_count"] = min(min_loc_candidates)


def _merge_duplicate_address(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    """Merge corroborating rows without crossing canonical location identities."""
    _merge_address_lists(base, duplicate)
    _fill_address_scalars(base, duplicate)
    if duplicate.get("address_status") == UHC_PROVIDER_FILE_ADDRESS_STATUS:
        base["address_status"] = UHC_PROVIDER_FILE_ADDRESS_STATUS

    merged_statuses = {
        str(status).strip().lower()
        for status in (base.get("location_status"), duplicate.get("location_status"))
        if status not in (None, "")
    }
    if "active" in merged_statuses:
        base["location_status"] = "active"
    elif "unknown" in merged_statuses:
        base["location_status"] = "unknown"
    elif "inactive" in merged_statuses:
        base["location_status"] = "inactive"

    merged_sources = base.get("address_sources") or []
    if isinstance(merged_sources, list):
        base["source_count"] = max(
            int(base.get("source_count") or 0),
            int(duplicate.get("source_count") or 0),
            len(merged_sources),
        )
        base["independent_source_count"] = max(
            int(base.get("independent_source_count") or 0),
            int(duplicate.get("independent_source_count") or 0),
            len(merged_sources),
        )
        base["multi_source_confirmed"] = bool(
            base.get("multi_source_confirmed")
            or duplicate.get("multi_source_confirmed")
            or base["independent_source_count"] > 1
            or len(merged_sources) > 1
        )
    _merge_address_score_fields(base, duplicate)


def _has_contact_value(raw_value: Any) -> bool:
    if raw_value is None:
        return False
    if isinstance(raw_value, str):
        return bool(raw_value.strip())
    return True


def _normalized_address_identity(raw_value: Any) -> str:
    return str(raw_value or "").strip().lower()


def _address_key_and_site_key(address: Mapping[str, Any]) -> tuple[str, str]:
    address_key = _normalized_address_identity(address.get("address_key"))
    site_key = _normalized_address_identity(address.get(PUBLIC_ADDRESS_SITE_KEY) or address.get("premise_key"))
    if site_key == address_key:
        site_key = ""
    return address_key, site_key


def _base_address_row_identity(address: Mapping[str, Any]) -> str:
    location_key = _normalized_address_identity(address.get("location_key"))
    if location_key:
        return f"location:{location_key}"
    checksum = address.get("checksum")
    if checksum in (None, ""):
        return ""
    npi = address.get("npi")
    address_type = str(address.get("type") or "").strip().lower()
    return f"legacy:{npi}:{address_type}:{checksum}"


def _merge_address_key_group(ranked_group: list[dict[str, Any]]) -> dict[str, Any]:
    """Merge one canonical key, using the incoming location rank to break ties."""
    site_keys = sorted({key for address in ranked_group for key in _address_site_keys(address)})
    if len(site_keys) > 1:
        _NPI_LOGGER.warning(
            "Canonical address_key %s maps to %d conflicting non-null site keys",
            _address_key_and_site_key(ranked_group[-1])[0],
            len(site_keys),
        )
    if len(ranked_group) > 1:
        ranked_group.sort(key=lambda address: (_address_type_rank(address), not _address_key_and_site_key(address)[1]))
    merged_address = ranked_group[0]
    for duplicate in ranked_group[1:]:
        _merge_duplicate_address(merged_address, duplicate)
    if site_keys:
        merged_address["_address_site_keys"] = site_keys
    merged_address["_address_site_key_status"] = (
        "available" if len(site_keys) == 1 else "conflicting" if len(site_keys) > 1 else "missing"
    )
    return merged_address


def _subsume_bare_premise_duplicates(deduped_addresses: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fold an unambiguous bare street-precision row into its single unit-qualified sibling on the same premise."""
    member_count_by_site_key: dict[str, int] = {}
    indices_by_site_key: dict[str, list[int]] = {}
    for index, address in enumerate(deduped_addresses):
        if not _is_public_street_level_address(address):
            continue
        site_keys = _address_site_keys(address)
        for site_key in site_keys:
            member_count_by_site_key[site_key] = member_count_by_site_key.get(site_key, 0) + 1
        if address.get("_address_site_key_status") == "conflicting" or len(site_keys) != 1:
            continue
        indices_by_site_key.setdefault(site_keys[0], []).append(index)

    dropped_indices: set[int] = set()
    for site_key, member_indices in indices_by_site_key.items():
        if member_count_by_site_key.get(site_key, 0) != 2 or len(member_indices) != 2:
            continue
        first_addr = deduped_addresses[member_indices[0]]
        second_addr = deduped_addresses[member_indices[1]]
        first_key = _normalized_address_identity(first_addr.get("address_key"))
        second_key = _normalized_address_identity(second_addr.get("address_key"))
        if first_key == site_key and second_key and second_key != site_key:
            bare_idx, unit_idx = member_indices[0], member_indices[1]
        elif second_key == site_key and first_key and first_key != site_key:
            bare_idx, unit_idx = member_indices[1], member_indices[0]
        else:
            continue
        bare_addr = deduped_addresses[bare_idx]
        unit_addr = deduped_addresses[unit_idx]
        bare_status = str(bare_addr.get("location_status") or "").strip().lower()
        unit_status = str(unit_addr.get("location_status") or "").strip().lower()
        if unit_status == "inactive" and bare_status != "inactive":
            continue
        _merge_duplicate_address(unit_addr, bare_addr)
        dropped_indices.add(bare_idx)

    if not dropped_indices:
        return deduped_addresses
    return [address for index, address in enumerate(deduped_addresses) if index not in dropped_indices]


def _dedupe_keyed_addresses(
    addresses: Sequence[Any],
    *,
    subsume_bare_premise: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Group and merge keyed addresses, optionally folding unambiguous bare premise duplicates."""
    addresses_by_key: dict[str, list[dict[str, Any]]] = {}
    unkeyed_addresses: list[dict[str, Any]] = []
    for address in sorted(
        (entry for entry in addresses if isinstance(entry, dict)),
        key=_provider_location_sort_key,
    ):
        address_key, _site_key = _address_key_and_site_key(address)
        base_row_identities = address.get("_base_row_identities") or []
        if not address_key and base_row_identities:
            address_key = f"base:{base_row_identities[0]}"
        if not address_key:
            unkeyed_addresses.append(address)
            continue
        addresses_by_key.setdefault(address_key, []).append(address)
    deduped_addresses = [_merge_address_key_group(group) for group in addresses_by_key.values()]
    if subsume_bare_premise and current_network_address_scope() is None:
        deduped_addresses = _subsume_bare_premise_duplicates(deduped_addresses)
    return deduped_addresses, unkeyed_addresses


def _address_number(address: Mapping[str, Any], key: str) -> float | None:
    raw_value = address.get(key)
    if raw_value is None:
        return None
    try:
        numeric_value = float(raw_value)
    except TypeError, ValueError:
        return None
    return numeric_value if math.isfinite(numeric_value) else None


def _parse_address_datetime(raw_value: Any) -> datetime | None:
    if isinstance(raw_value, datetime):
        return raw_value
    if isinstance(raw_value, date):
        return datetime.combine(raw_value, datetime.min.time(), tzinfo=UTC)
    if not isinstance(raw_value, str) or not raw_value.strip():
        return None
    try:
        return datetime.fromisoformat(raw_value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None


def _address_freshness_timestamp(address: Mapping[str, Any]) -> float:
    for key in ("updated_at", "last_seen_at", "date_added"):
        raw_value = address.get(key)
        if raw_value is None:
            continue
        parsed_value = _parse_address_datetime(raw_value)
        if parsed_value is None:
            continue
        if parsed_value.tzinfo is None:
            parsed_value = parsed_value.replace(tzinfo=UTC)
        return parsed_value.timestamp()
    return 0.0


def _provider_location_sort_key(address: Mapping[str, Any]) -> tuple[Any, ...]:
    distance = _address_number(address, "distance_miles")
    status_rank = {"active": 0, "unknown": 1, "inactive": 2}.get(
        str(address.get("location_status") or "unknown").strip().lower(),
        1,
    )
    independent_source_count = int(address.get("independent_source_count") or 0)
    distinct_payer_count = int(address.get("distinct_payer_count") or 0)
    confidence_score = _address_number(address, PUBLIC_ADDRESS_SCORE_KEY)
    if confidence_score is None:
        confidence_score = _address_number(address, "confidence_score")
    is_multi_source = bool(address.get("multi_source_confirmed") or independent_source_count > 1)
    has_complete_street = bool(
        address.get("first_line")
        and address.get("city_name")
        and (address.get("state_code") or address.get("state_name"))
    )
    has_coordinates = _address_number(address, "lat") is not None and _address_number(address, "long") is not None
    has_contact = _has_contact_value(address.get("telephone_number") or address.get("phone_number"))
    address_key, site_key = _address_key_and_site_key(address)
    return (
        distance is None,
        distance if distance is not None else 0.0,
        status_rank,
        confidence_score is None,
        -(confidence_score if confidence_score is not None else 0.0),
        not is_multi_source,
        not has_complete_street,
        not has_coordinates,
        not has_contact,
        _address_type_rank(address),
        -distinct_payer_count,
        -independent_source_count,
        -_address_freshness_timestamp(address),
        address_key,
        site_key,
        str(address.get("first_line") or ""),
        str(address.get("city_name") or ""),
        str(address.get("state_code") or address.get("state_name") or ""),
        str(address.get("postal_code") or ""),
        tuple(sorted(str(identity_value) for identity_value in (address.get("_base_row_identities") or []))),
    )


def _rank_provider_locations(addresses: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(addresses, key=_provider_location_sort_key)


def _address_site_keys(address: Mapping[str, Any]) -> list[str]:
    """Return every known exact premise key for one delivery-point member."""
    raw_site_keys: list[Any] = []
    stored_site_keys = address.get("_address_site_keys")
    if isinstance(stored_site_keys, (list, tuple, set)):
        raw_site_keys.extend(stored_site_keys)
    raw_site_keys.extend((address.get(PUBLIC_ADDRESS_SITE_KEY), address.get("premise_key")))
    return sorted(
        {
            normalized_site_key
            for raw_site_key in raw_site_keys
            if (normalized_site_key := _normalized_address_identity(raw_site_key))
        }
    )


def _is_address_site_key_match(
    address: Mapping[str, Any],
    address_site_key: str,
) -> bool:
    return address_site_key in _address_site_keys(address)


def _overlay_unified_watermark_filter_sql(schema: str, *, exclude_superseded_by_unified: bool) -> str:
    """Suppress overlay datasets already superseded by the published unified address generation."""
    if not exclude_superseded_by_unified:
        return ""
    return (
        f"\n               AND NOT EXISTS (\n"
        f"                   SELECT 1\n"
        f"                     FROM {schema}.entity_address_result_generation AS unified_gen\n"
        f"                    WHERE unified_gen.singleton IS TRUE\n"
        f"                      AND unified_gen.published_at IS NOT NULL\n"
        f"                      AND (dataset.published_at AT TIME ZONE 'UTC') <= unified_gen.published_at\n"
        f"               )"
    )


@dataclass(frozen=True, slots=True)
class _NearbyScoreFilterContext:
    """Resolved nearby-search projection state used to emit the score filter SQL."""

    min_score: int
    is_score_explicit: bool
    address_table_sql: str
    is_unified_geo: bool
    has_network_projection: bool
    has_scoped_scores: bool
    active_network_scope: Any
    has_provider_projection: bool
    has_provider_scores: bool


def _exists_unified_score_filter_sql(address_table_sql: str, min_score: int, *, is_unified_geo: bool) -> str:
    if not is_unified_geo:
        return "FALSE"
    predicate = address_score_filter_sql("score_address", min_score, explicit=True)
    return (
        f"EXISTS (SELECT 1 FROM {address_table_sql} score_address "
        f"WHERE score_address.location_key = a.location_key AND {predicate})"
    )


async def _nearby_address_score_filter_sql(
    context: _NearbyScoreFilterContext,
    load_unified_columns: Callable[[], Awaitable[set[str]]],
) -> str | None:
    """Build the nearby-search calibrated V5 address-score SQL predicate."""
    if context.has_network_projection:
        if context.has_scoped_scores:
            network_ids = context.active_network_scope.network_ids if context.active_network_scope is not None else None
            return network_geo_score_filter_sql(
                "a", context.min_score, network_ids, has_network_scores=True, explicit=context.is_score_explicit
            )
        if context.is_score_explicit:
            return _exists_unified_score_filter_sql(
                context.address_table_sql, context.min_score, is_unified_geo=context.is_unified_geo
            )
        return None
    if context.has_provider_projection:
        if context.has_provider_scores:
            return address_score_filter_sql(
                "a",
                context.min_score,
                score_column="confidence_score",
                has_score_column=True,
                explicit=context.is_score_explicit,
            )
        if context.is_score_explicit:
            return _exists_unified_score_filter_sql(
                context.address_table_sql, context.min_score, is_unified_geo=context.is_unified_geo
            )
        return None
    if context.is_unified_geo:
        has_v5_geo_scores = context.is_score_explicit or ("global_logit" in await load_unified_columns())
        if not has_v5_geo_scores:
            return None
        return address_score_filter_sql(
            "a",
            context.min_score,
            score_column="confidence_score",
            has_score_column=True,
            explicit=context.is_score_explicit,
            allow_null=not context.is_score_explicit,
        )
    return "FALSE" if context.is_score_explicit else None


def _provider_profile_query_args(request_args: Mapping[str, Any]) -> dict[str, Any]:
    """Extract provider-profile query parameters including optional address filters."""
    query_args_by_name = {
        key: request_args.get(key)
        for key in (
            "categories",
            "category",
            "generation_id",
            "include_evidence",
            "include_sensitive",
            "limit",
            "offset",
        )
    }
    if "min_address_sources" in request_args:
        query_args_by_name["min_address_sources"] = parse_min_address_sources(request_args)
    if "min_address_score" in request_args:
        query_args_by_name["min_address_score"] = parse_min_address_score_with_flag(request_args)[0]
    if "strict_address_score" in request_args:
        query_args_by_name["strict_address_score"] = is_strict_address_score(request_args)
    return query_args_by_name


_OBSERVED_TABLE_COLUMNS: ContextVar[dict[str, frozenset[str]] | None] = ContextVar(
    "_OBSERVED_TABLE_COLUMNS", default=None
)


def record_observed_table_columns(cache_key: str, columns: set[str] | frozenset[str]) -> set[str]:
    """Record table columns observed during the current request without cross-task state."""
    observed_by_key = _OBSERVED_TABLE_COLUMNS.get() or {}
    _OBSERVED_TABLE_COLUMNS.set({**observed_by_key, cache_key: frozenset(columns)})
    return set(columns)


def get_observed_table_columns(cache_key: str) -> set[str]:
    """Return request-observed columns for ``cache_key`` if previously fetched in this task."""
    observed_by_key = _OBSERVED_TABLE_COLUMNS.get()
    if observed_by_key is not None and cache_key in observed_by_key:
        return set(observed_by_key[cache_key])
    return set()


def resolve_cached_table_columns(
    cache_key: str,
    session: Any,
    reader_get: Callable[[Any, str, str], tuple[bool, Any]],
    cached_columns: set[str] | None,
) -> set[str]:
    """Return already-cached or request-observed columns for ``cache_key`` without issuing SQL."""
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        hit, cached_cols = reader_get(session, "npi_columns", cache_key)
        return set(cached_cols) if hit else set()
    return set(cached_columns) if cached_columns is not None else get_observed_table_columns(cache_key)


_SELECTIVE_UNIFIED_SCORE_FILTERS = ("zip_code", "phone_digits", "address_key", PUBLIC_ADDRESS_SITE_KEY, "npi")


def _list_address_score_filter_sql(
    alias: str,
    minimum: int,
    filters_by_name: Mapping[str, Any],
    *,
    has_score_column: bool,
    explicit: bool,
) -> str:
    """Emit the list/count unified address-score SQL predicate with index-fence protection."""
    has_selective_filter = has_score_column and any(
        filters_by_name.get(key) not in (None, "") for key in _SELECTIVE_UNIFIED_SCORE_FILTERS
    )
    return address_score_filter_sql(
        alias,
        minimum,
        has_score_column=has_score_column,
        explicit=explicit,
        allow_null=not explicit,
        suppress_index=has_selective_filter,
    )
