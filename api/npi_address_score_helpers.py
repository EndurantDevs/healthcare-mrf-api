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
from api.npi_address_alias_hydration import (
    _FAX_TUPLE_FIELDS,
    _PHONE_TUPLE_FIELDS,
    ALIAS_IDENTITY_TARGETS_FIELD,
    ALIAS_ROW_IDENTITIES_FIELD,
    DEDUPED_LINE_VARIANTS_FIELD,
    MERGED_ADDRESS_KEYS_FIELD,
    PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY,
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    CollapsedAliasHydrationError,
    _is_alias_row_compatible,
    _is_hydrated_key_compatible,
    _json_merge_identity_marker,
    _merge_alias_hydrated_evidence,
    _merge_contact_tuple,
    _merge_unique_list_values,
    _preserve_collapsed_counts,
    attach_public_merged_address_keys,
    merge_collapsed_alias_hydrations,
    record_deduped_line_variants,
    verify_list_hydrated_rows,
)
from api.telehealth_filter import is_telehealth_included, spatial_telehealth_exclusion_sql
from process.address_corroboration_scoring import confidence_tier_for_score

_NPI_LOGGER = logging.getLogger("api.endpoint.npi")

PUBLIC_ADDRESS_SITE_KEY = "address_site_key"
PUBLIC_ADDRESS_SCORE_KEY = "address_score"
PUBLIC_ADDRESS_SCORE_TIER_KEY = "address_score_tier"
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


UNIFIED_HYDRATION_EXTRA_COLUMNS = frozenset(
    {
        "entity_type",
        "inferred_npi",
        "premise_key",
        "source_record_ids",
        "location_key",
        "confidence_tier",
        "distinct_payer_count",
        "distinct_fhir_payer_count",
        "distinct_mrf_only_payer_count",
        "fhir_payer_credit",
        "mrf_only_payer_credit",
        "is_hospital_facility",
        "is_telehealth_only",
        "min_payer_npi_location_count",
        "global_logit",
        "building_key",
    }
)


def _address_entity_type(address: Mapping[str, Any]) -> str:
    raw_value = address.get("_address_entity_type")
    if raw_value in (None, ""):
        raw_value = address.get("entity_type")
    return str(raw_value or "").strip().lower()


def _is_facility_completeness_row(address: Mapping[str, Any]) -> bool:
    """Return True for uncalibrated facility_anchor rows whose score measures address completeness."""
    entity_type = _address_entity_type(address)
    if entity_type == "facility_anchor":
        return True
    if entity_type == "npi":
        return False
    has_calibrated_signal = (
        address.get("global_logit") is not None
        or address.get("confidence_tier") is not None
        or address.get(PUBLIC_ADDRESS_SCORE_TIER_KEY) is not None
        or int(address.get("distinct_payer_count") or 0) > 0
    )
    return bool(address.get("_is_inferred_npi") and not has_calibrated_signal)


def _has_calibrated_practice_score(address: Mapping[str, Any]) -> bool:
    """Return True when the row carries a calibrated NPI corroboration practice score."""
    if _is_facility_completeness_row(address):
        return False
    return _effective_score_number(address) is not None


def _effective_score_number(address: Mapping[str, Any]) -> float | None:
    score = _address_number(address, PUBLIC_ADDRESS_SCORE_KEY)
    if score is None:
        score = _address_number(address, "confidence_score")
    return score


def _is_direct_npi_practice_row(address: Mapping[str, Any]) -> bool:
    """Return True when the row represents a direct NPI practice owning its address score."""
    if _is_facility_completeness_row(address):
        return False
    entity_type = str(address.get("_address_entity_type") or address.get("entity_type") or "").strip().lower()
    if entity_type == "npi":
        return True
    if entity_type:
        return False
    if address.get("_is_inferred_npi"):
        return False
    row_type = str(address.get("type") or "").strip().lower()
    return row_type in {"primary", "secondary", "practice", "site"}


def _attach_public_address_score(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    score = _effective_score_number(source)
    if score is not None:
        int_score = int(round(float(score)))
        target[PUBLIC_ADDRESS_SCORE_KEY] = int_score
        if _is_facility_completeness_row(source):
            target.pop(PUBLIC_ADDRESS_SCORE_TIER_KEY, None)
            target.pop("confidence_tier", None)
        else:
            derived_tier = confidence_tier_for_score(int_score)
            if derived_tier is not None:
                target[PUBLIC_ADDRESS_SCORE_TIER_KEY] = derived_tier
        return
    if _is_facility_completeness_row(source):
        target.pop(PUBLIC_ADDRESS_SCORE_TIER_KEY, None)
        target.pop("confidence_tier", None)
        return
    if bool(source.get("is_telehealth_only")):
        target[PUBLIC_ADDRESS_SCORE_KEY] = 0
        target[PUBLIC_ADDRESS_SCORE_TIER_KEY] = 1
        return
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
    _merge_contact_tuple(base, duplicate, _PHONE_TUPLE_FIELDS)
    _merge_contact_tuple(base, duplicate, _FAX_TUPLE_FIELDS)
    for key in (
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


_SCORE_BUNDLE_FIELDS: tuple[str, ...] = (
    "confidence_score",
    "confidence_tier",
    PUBLIC_ADDRESS_SCORE_KEY,
    PUBLIC_ADDRESS_SCORE_TIER_KEY,
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "min_payer_npi_location_count",
    "global_logit",
    "building_key",
    "_address_entity_type",
    "_is_inferred_npi",
)


def _score_bundle_key(address: Mapping[str, Any]) -> tuple[Any, ...]:
    """Lower-is-better deterministic key selecting one coherent winning score bundle."""
    score = _effective_score_number(address)
    type_rank = (
        int(address["_score_winner_type_rank"])
        if address.get("_score_winner_type_rank") is not None
        else _address_type_rank(address)
    )
    identity = (
        str(address["_score_winner_identity"])
        if address.get("_score_winner_identity") not in (None, "")
        else _base_address_row_identity(address)
    )
    if score is None:
        owner_rank = 1 if _is_direct_npi_practice_row(address) else 3
        return (owner_rank, 0 if owner_rank == 1 else 1, 0.0, 0, type_rank, identity)
    is_calibrated = _has_calibrated_practice_score(address)
    is_direct = not bool(address.get("_is_inferred_npi"))
    payer_count = int(address.get("distinct_payer_count") or 0)
    return (0 if is_calibrated else 2, 0 if is_direct else 1, -float(score), -payer_count, type_rank, identity)


def _apply_score_bundle(merged_address: dict[str, Any], winner: Mapping[str, Any]) -> None:
    """Copy one winning row's score, tier, and corroboration evidence atomically."""
    snapshot_by_field = dict(winner)
    for field_name in _SCORE_BUNDLE_FIELDS:
        if field_name in snapshot_by_field and snapshot_by_field[field_name] is not None:
            merged_address[field_name] = snapshot_by_field[field_name]
        else:
            merged_address.pop(field_name, None)
    merged_address["_score_winner_type_rank"] = (
        int(snapshot_by_field["_score_winner_type_rank"])
        if snapshot_by_field.get("_score_winner_type_rank") is not None
        else _address_type_rank(snapshot_by_field)
    )
    merged_address["_score_winner_identity"] = (
        str(snapshot_by_field["_score_winner_identity"])
        if snapshot_by_field.get("_score_winner_identity") not in (None, "")
        else _base_address_row_identity(snapshot_by_field)
    )
    score = _effective_score_number(snapshot_by_field)
    if score is None:
        return
    int_score = int(round(float(score)))
    merged_address["confidence_score"] = int_score
    merged_address[PUBLIC_ADDRESS_SCORE_KEY] = int_score
    if _is_facility_completeness_row(snapshot_by_field):
        merged_address.pop("confidence_tier", None)
        merged_address.pop(PUBLIC_ADDRESS_SCORE_TIER_KEY, None)
    else:
        derived_tier = confidence_tier_for_score(int_score)
        if derived_tier is not None:
            merged_address["confidence_tier"] = derived_tier
            merged_address[PUBLIC_ADDRESS_SCORE_TIER_KEY] = derived_tier


def _merge_address_score_fields(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    """Merge corroboration score fields coherently; calibrated NPI practice scores beat facility completeness."""
    base_score = _effective_score_number(base)
    dup_score = _effective_score_number(duplicate)
    is_base_calibrated = _has_calibrated_practice_score(base)
    is_dup_calibrated = _has_calibrated_practice_score(duplicate)
    if (
        is_base_calibrated
        and is_dup_calibrated
        and base_score is not None
        and dup_score is not None
        and int(round(base_score)) != int(round(dup_score))
    ):
        base["_score_conflict"] = True
    elif duplicate.get("_score_conflict"):
        base["_score_conflict"] = True

    winner: Mapping[str, Any] = duplicate if _score_bundle_key(duplicate) < _score_bundle_key(base) else base
    if _effective_score_number(winner) is not None or _is_direct_npi_practice_row(winner):
        _apply_score_bundle(base, winner)
    else:
        for int_field in (
            "distinct_payer_count",
            "distinct_fhir_payer_count",
            "distinct_mrf_only_payer_count",
        ):
            base_val = base.get(int_field)
            dup_val = duplicate.get(int_field)
            if base_val is not None or dup_val is not None:
                base[int_field] = max(int(base_val or 0), int(dup_val or 0))
    if base.get("is_hospital_facility") is not None or duplicate.get("is_hospital_facility") is not None:
        base["is_hospital_facility"] = bool(base.get("is_hospital_facility") or duplicate.get("is_hospital_facility"))
    if "is_telehealth_only" in base or "is_telehealth_only" in duplicate:
        base["is_telehealth_only"] = bool(base.get("is_telehealth_only")) and bool(duplicate.get("is_telehealth_only"))


def _merge_positive_logit_value(existing: Any, incoming: Any) -> Any:
    """Merge payer corroboration evidence without letting zero overwrite positive Boolean evidence."""
    is_inc_num = isinstance(incoming, (int, float)) and not isinstance(incoming, bool)
    is_ex_num = isinstance(existing, (int, float)) and not isinstance(existing, bool)
    if is_inc_num and is_ex_num:
        return max(float(existing), float(incoming))
    if incoming is True:
        return existing if (is_ex_num and float(existing) > 0.0) else True
    if existing is True:
        return incoming if (is_inc_num and float(incoming) > 0.0) else True
    if existing is None:
        return incoming
    return incoming if (is_inc_num and float(incoming) > 0.0) else existing


def _merge_payer_positive_logits(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    """Union positive payer corroboration weights across merged rows sharing an address_key."""
    dup_logits_by_payer = duplicate.get("payer_positive_logits")
    if isinstance(dup_logits_by_payer, Mapping) and dup_logits_by_payer:
        base_logits = base.get("payer_positive_logits")
        merged_by_payer = dict(base_logits) if isinstance(base_logits, Mapping) else {}
        for payer_key, logit_val in dup_logits_by_payer.items():
            merged_by_payer[payer_key] = _merge_positive_logit_value(merged_by_payer.get(payer_key), logit_val)
        base["payer_positive_logits"] = merged_by_payer
    if "_po_fallback_row" in base or "_po_fallback_row" in duplicate:
        base["_po_fallback_row"] = bool(base.get("_po_fallback_row") and duplicate.get("_po_fallback_row"))


def _merge_duplicate_address(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    """Merge corroborating rows without crossing canonical location identities."""
    record_deduped_line_variants(base, duplicate)
    _merge_address_lists(base, duplicate)
    _fill_address_scalars(base, duplicate)
    if duplicate.get("address_status") == UHC_PROVIDER_FILE_ADDRESS_STATUS:
        base["address_status"] = UHC_PROVIDER_FILE_ADDRESS_STATUS
    if duplicate.get("_has_missing_collapsed_member"):
        base["_has_missing_collapsed_member"] = True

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
    _merge_payer_positive_logits(base, duplicate)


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
        ranked_group.sort(
            key=lambda address: (
                not _has_calibrated_practice_score(address),
                _is_facility_completeness_row(address),
                _address_type_rank(address),
                not _address_key_and_site_key(address)[1],
                _score_bundle_key(address),
                _base_address_row_identity(address),
            )
        )
    merged_address = ranked_group[0]
    for duplicate in ranked_group[1:]:
        _merge_duplicate_address(merged_address, duplicate)
    if site_keys:
        merged_address["_address_site_keys"] = site_keys
    merged_address["_address_site_key_status"] = (
        "available" if len(site_keys) == 1 else "conflicting" if len(site_keys) > 1 else "missing"
    )
    return merged_address


def _dedupe_keyed_addresses(
    addresses: Sequence[Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Merge each exact key once. A shared site groups members without sharing their evidence."""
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
    has_facility_ownership: bool = True
    has_telehealth_only: bool = False


def _non_overlapping_facility_ownership_sql(
    alias: str,
    address_table_sql: str,
    *,
    has_inferred_npi: bool = True,
) -> str:
    """Block overlapping facility_anchor rows from satisfying score thresholds owned by an npi row."""
    owner_npi = f"COALESCE({alias}.npi, {alias}.inferred_npi)" if has_inferred_npi else f"{alias}.npi"
    coalesced_match = f"AND COALESCE(_own.npi, _own.inferred_npi) = {owner_npi} " if has_inferred_npi else ""
    return (
        f"(COALESCE({alias}.entity_type, 'npi') <> 'facility_anchor' "
        f"OR NOT EXISTS ("
        f"SELECT 1 FROM {address_table_sql} AS _own "
        f"WHERE _own.npi = {owner_npi} "
        f"{coalesced_match}"
        f"AND _own.address_key = {alias}.address_key "
        f"AND _own.entity_type = 'npi' "
        f"AND _own.type IN ('primary', 'secondary', 'practice', 'site')"
        f"))"
    )


def _network_facility_lookup_sql(active_network_scope: Any) -> str | None:
    """Return the direct physical retained base table for facility_anchor checks on compact network scopes."""
    if active_network_scope is None or not getattr(active_network_scope, "is_compact_network_selection", False):
        return None
    manifest = getattr(active_network_scope, "manifest", None)
    layout = getattr(manifest, "compact_layout", None)
    if layout is None or getattr(layout, "custom", None) is not None:
        return None
    base = getattr(layout, "base", None)
    if base is None:
        return None
    from process.network_compact_layout import compact_identifier

    return f"ONLY {compact_identifier(base.schema_name)}.{compact_identifier(base.table_name)}"


def _projection_facility_ownership_guard_sql(
    alias: str,
    address_table_sql: str,
    *,
    has_inferred_npi: bool = True,
    facility_lookup_sql: str | None = None,
    is_site_only: bool = False,
) -> str:
    """Exclude projection rows backed by a facility_anchor whose (npi, address_key) has an npi row."""
    fac_npi = "COALESCE(_fac.npi, _fac.inferred_npi)" if has_inferred_npi else "_fac.npi"
    coalesced_match = f"AND COALESCE(_own.npi, _own.inferred_npi) = {fac_npi} " if has_inferred_npi else ""
    fac_table_sql = facility_lookup_sql or address_table_sql
    fac_origin_filter = "AND _fac.row_origin <> 'network_custom' " if facility_lookup_sql else ""
    not_exists_sql = (
        f"NOT EXISTS ("
        f"SELECT 1 FROM {fac_table_sql} AS _fac "
        f"WHERE _fac.location_key = {alias}.location_key "
        f"{fac_origin_filter}"
        f"AND _fac.entity_type = 'facility_anchor' "
        f"AND EXISTS ("
        f"SELECT 1 FROM {address_table_sql} AS _own "
        f"WHERE _own.npi = {fac_npi} "
        f"{coalesced_match}"
        f"AND _own.address_key = _fac.address_key "
        f"AND _own.entity_type = 'npi' "
        f"AND _own.type IN ('primary', 'secondary', 'practice', 'site')"
        f"))"
    )
    if is_site_only or facility_lookup_sql:
        return f"(COALESCE({alias}.type, '') <> 'site' OR {not_exists_sql})"
    return not_exists_sql


def _exists_unified_score_filter_sql(
    address_table_sql: str,
    min_score: int,
    *,
    is_unified_geo: bool,
    has_entity_type: bool = False,
    has_inferred_npi: bool = True,
) -> str:
    if not is_unified_geo:
        return "FALSE"
    predicate = address_score_filter_sql("score_address", min_score, explicit=True)
    if has_entity_type:
        guard = _non_overlapping_facility_ownership_sql(
            "score_address", address_table_sql, has_inferred_npi=has_inferred_npi
        )
        predicate = f"({predicate} AND {guard})"
    return (
        f"EXISTS (SELECT 1 FROM {address_table_sql} score_address "
        f"WHERE score_address.location_key = a.location_key AND {predicate})"
    )


def _with_projection_ownership_guard(
    predicate: str,
    address_table_sql: str,
    *,
    needs_guard: bool,
    has_inferred_npi: bool,
    facility_lookup_sql: str | None = None,
    is_site_only: bool = False,
) -> str:
    if not needs_guard:
        return predicate
    guard = _projection_facility_ownership_guard_sql(
        "a",
        address_table_sql,
        has_inferred_npi=has_inferred_npi,
        facility_lookup_sql=facility_lookup_sql,
        is_site_only=is_site_only,
    )
    return f"({predicate} AND {guard})"


def _projection_nearby_score_filter_sql(
    context: _NearbyScoreFilterContext,
    *,
    has_entity_type: bool,
    has_inferred_npi: bool,
) -> str | None:
    if context.has_network_projection:
        if context.has_scoped_scores:
            network_ids = context.active_network_scope.network_ids if context.active_network_scope is not None else None
            base_net = network_geo_score_filter_sql(
                "a", context.min_score, network_ids, has_network_scores=True, explicit=context.is_score_explicit
            )
            return _with_projection_ownership_guard(
                base_net,
                context.address_table_sql,
                needs_guard=has_entity_type,
                has_inferred_npi=has_inferred_npi,
                facility_lookup_sql=_network_facility_lookup_sql(context.active_network_scope),
                is_site_only=True,
            )
    elif context.has_provider_projection and context.has_provider_scores:
        needs_proj_guard = has_entity_type and not context.has_facility_ownership
        base_prov = address_score_filter_sql(
            "a",
            context.min_score,
            score_column="confidence_score",
            has_score_column=True,
            explicit=context.is_score_explicit,
        )
        return _with_projection_ownership_guard(
            base_prov, context.address_table_sql, needs_guard=needs_proj_guard, has_inferred_npi=has_inferred_npi
        )
    if context.is_score_explicit:
        return _exists_unified_score_filter_sql(
            context.address_table_sql,
            context.min_score,
            is_unified_geo=context.is_unified_geo,
            has_entity_type=has_entity_type,
            has_inferred_npi=has_inferred_npi,
        )
    return None


async def _nearby_address_score_filter_sql(
    context: _NearbyScoreFilterContext,
    load_unified_columns: Callable[[], Awaitable[set[str]]],
) -> str | None:
    """Build the nearby-search calibrated V5 address-score SQL predicate."""
    unified_cols = await load_unified_columns() if context.is_unified_geo else set()
    has_entity_type = bool(context.is_unified_geo and (not unified_cols or "entity_type" in unified_cols))
    has_inferred_npi = (not unified_cols) or ("inferred_npi" in unified_cols)
    if context.has_network_projection or context.has_provider_projection:
        return _projection_nearby_score_filter_sql(
            context, has_entity_type=has_entity_type, has_inferred_npi=has_inferred_npi
        )
    if context.is_unified_geo:
        if not (context.is_score_explicit or ("global_logit" in unified_cols)):
            return None
        base_filter = address_score_filter_sql(
            "a",
            context.min_score,
            score_column="confidence_score",
            has_score_column=True,
            explicit=context.is_score_explicit,
            allow_null=not context.is_score_explicit,
        )
        if not has_entity_type:
            return base_filter
        guard = _non_overlapping_facility_ownership_sql(
            "a", context.address_table_sql, has_inferred_npi=has_inferred_npi
        )
        return f"({base_filter} AND {guard})"
    return "FALSE" if context.is_score_explicit else None


def _provider_profile_query_args(request_args: Mapping[str, Any]) -> dict[str, Any]:
    """Extract provider-profile query parameters including optional address filters."""
    query_args_by_name = {
        key: request_args.get(key)
        for key in (
            "categories",
            "category",
            "debug",
            "generation_id",
            "include_evidence",
            "include_sensitive",
            "include_sources",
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
    if "include_telehealth" in request_args:
        query_args_by_name["include_telehealth"] = is_telehealth_included(request_args)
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
        return record_observed_table_columns(cache_key, cached_cols) if hit else set()
    observed = get_observed_table_columns(cache_key)
    if observed:
        return observed
    return set(cached_columns) if cached_columns is not None else set()


def has_list_implicit_v5_scores(
    is_list_unified: bool,
    list_unified_cols: set[str],
    network_scope: Any,
) -> bool:
    """Match nearby implicit V5 score gating across flat, compact, and scored/unscored geo-search scopes."""
    if not is_list_unified:
        return False
    compact_layout = getattr(getattr(network_scope, "manifest", None), "compact_layout", None)
    if (
        network_scope is not None
        and network_scope.network_ids is not None
        and not getattr(network_scope, "is_pure_provider_only", False)
        and getattr(network_scope, "legacy_checksums", None) is None
        and compact_layout is not None
        and getattr(compact_layout, "geo_search", None) is not None
    ):
        return bool(getattr(compact_layout, "has_geo_search_address_scores", False))
    return "global_logit" in list_unified_cols


def _compact_layout_effective_columns(
    model_columns: set[str],
    layout: Any,
    base_columns: set[str],
    *,
    require_physical_base_scores: bool = False,
) -> set[str]:
    """Return selectable compact-layout columns without falsely advertising synthesized global_logit."""
    columns = set(model_columns)
    has_scores = (
        "global_logit" in base_columns
        if require_physical_base_scores
        else (bool(getattr(layout, "has_geo_search_address_scores", False)) or "global_logit" in base_columns)
    )
    if not has_scores:
        columns.discard("global_logit")
    return columns


def _pinned_manifest_columns(scope: Any) -> set[str] | None:
    cols = getattr(scope.manifest, "address_columns", None)
    return set(cols) if cols else None


def needs_scoped_column_warm(scope: Any) -> bool:
    """Return True when scoped queries need a catalog lookup for physical base columns."""
    if scope is None or _pinned_manifest_columns(scope) is not None:
        return False
    if getattr(scope.manifest, "compact_layout", None) is not None:
        return (
            scope.network_ids is None
            or getattr(scope, "legacy_checksums", None) is not None
            or getattr(scope, "is_pure_provider_only", False)
        )
    return False


async def resolve_scoped_unified_columns_async(
    scope: Any,
    session: Any,
    model_columns: set[str],
    fetch_table_cols: Callable[..., Any],
) -> set[str] | None:
    """Resolve scoped unified address columns without issuing metadata queries on network-filtered pins."""
    if scope is None:
        return None
    pinned_cols = _pinned_manifest_columns(scope)
    compact_layout = getattr(scope.manifest, "compact_layout", None)
    if compact_layout is not None:
        needs_physical_base = (
            scope.network_ids is None
            or getattr(scope, "legacy_checksums", None) is not None
            or getattr(scope, "is_pure_provider_only", False)
        )
        if pinned_cols is not None:
            return _compact_layout_effective_columns(
                pinned_cols, compact_layout, pinned_cols, require_physical_base_scores=needs_physical_base
            )
        base = getattr(compact_layout, "base", None)
        base_cols = (
            await fetch_table_cols(
                base.table_name, session=session, cache_key_override=f"{base.schema_name}.{base.table_name}"
            )
            if (needs_physical_base and session is not None and base is not None)
            else set()
        )
        return _compact_layout_effective_columns(
            model_columns, compact_layout, base_cols, require_physical_base_scores=needs_physical_base
        )
    if pinned_cols is not None:
        return pinned_cols
    return set(model_columns)


def resolve_scoped_unified_columns_sync(
    scope: Any,
    session: Any,
    model_columns: set[str],
    reader_get: Callable[[Any, str, str], tuple[bool, Any]],
    cache_lookup: Callable[[str], set[str] | None],
) -> set[str] | None:
    """Return cached scoped unified columns without issuing SQL."""
    if scope is None:
        return None
    pinned_cols = _pinned_manifest_columns(scope)
    compact_layout = getattr(scope.manifest, "compact_layout", None)
    if compact_layout is not None:
        needs_physical_base = (
            scope.network_ids is None
            or getattr(scope, "legacy_checksums", None) is not None
            or getattr(scope, "is_pure_provider_only", False)
        )
        if pinned_cols is not None:
            return _compact_layout_effective_columns(
                pinned_cols, compact_layout, pinned_cols, require_physical_base_scores=needs_physical_base
            )
        base = getattr(compact_layout, "base", None)
        if needs_physical_base and base is not None:
            base_key = f"{base.schema_name}.{base.table_name}"
            base_cols = resolve_cached_table_columns(base_key, session, reader_get, cache_lookup(base_key))
        else:
            base_cols = set()
        return _compact_layout_effective_columns(
            model_columns, compact_layout, base_cols, require_physical_base_scores=needs_physical_base
        )
    if pinned_cols is not None:
        return pinned_cols
    return set(model_columns)


def _match_candidate_column_sql_for_unified(is_unified: bool, *, has_inferred_npi: bool = True) -> dict[str, str]:
    """Return column projection expressions for provider match-candidate queries."""
    return {
        "provider_npi": "COALESCE(a.npi, a.inferred_npi)" if (is_unified and has_inferred_npi) else "a.npi",
        "premise_key": "a.premise_key::text" if is_unified else "NULL::text",
        "address_precision": "a.address_precision" if is_unified else "NULL::text",
        "address_sources": "a.address_sources" if is_unified else "ARRAY[]::varchar[]",
        "source_record_ids": "a.source_record_ids" if is_unified else "ARRAY[]::varchar[]",
        "source_count": "a.source_count" if is_unified else "0",
        "confidence_score": "a.confidence_score" if is_unified else "NULL::smallint",
        "independent_source_count": "a.independent_source_count" if is_unified else "0",
        "multi_source_confirmed": "a.multi_source_confirmed" if is_unified else "false",
        "entity_name": "a.entity_name" if is_unified else "NULL::text",
        "location_key": "a.location_key" if is_unified else "a.checksum::text",
        "updated_at": "a.updated_at" if is_unified else "a.date_added::timestamp",
    }


def _provider_directory_profile_json(value: Any) -> dict[str, Any] | None:
    """Decode one JSON or mapping provider-directory profile payload."""
    decoded = value
    if isinstance(decoded, str):
        try:
            decoded = json.loads(decoded)
        except json.JSONDecodeError:
            return None
    return dict(decoded) if isinstance(decoded, Mapping) else None


_SELECTIVE_UNIFIED_SCORE_FILTERS = ("zip_code", "phone_digits", "address_key", PUBLIC_ADDRESS_SITE_KEY, "npi")


def _list_address_score_filter_sql(
    alias: str,
    minimum: int,
    filters_by_name: Mapping[str, Any],
    *,
    has_score_column: bool,
    explicit: bool,
    address_table_sql: str | None = None,
    has_entity_type: bool = True,
    has_inferred_npi: bool = True,
) -> str:
    """Emit the list/count unified address-score SQL predicate with index-fence protection."""
    has_selective_filter = has_score_column and any(
        filters_by_name.get(key) not in (None, "") for key in _SELECTIVE_UNIFIED_SCORE_FILTERS
    )
    score_sql = address_score_filter_sql(
        alias,
        minimum,
        has_score_column=has_score_column,
        explicit=explicit,
        allow_null=not explicit,
        suppress_index=has_selective_filter,
    )
    if has_score_column and address_table_sql and has_entity_type:
        ownership_guard = _non_overlapping_facility_ownership_sql(
            alias, address_table_sql, has_inferred_npi=has_inferred_npi
        )
        return f"({score_sql} AND {ownership_guard})"
    return score_sql


_ROOT_WINNER_SYNC_FIELDS = (
    "location_key",
    "source_record_ids",
    "phone_source_record_ids",
    "address_sources",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "building_key",
    "global_logit",
    "min_payer_npi_location_count",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "confidence_score",
    "confidence_tier",
    "is_telehealth_only",
    PUBLIC_ADDRESS_SITE_KEY,
    PUBLIC_MERGED_ADDRESS_KEYS_FIELD,
    PUBLIC_ADDRESS_SCORE_KEY,
    PUBLIC_ADDRESS_SCORE_TIER_KEY,
)


def _sync_root_winner_address_fields(provider_result: dict[str, Any], winner: Mapping[str, Any]) -> None:
    """Apply the winning address onto the provider root without retaining stale losing attribution."""
    provider_entity_type = provider_result.get("entity_type")
    for field_name in _ROOT_WINNER_SYNC_FIELDS:
        if field_name not in winner:
            provider_result.pop(field_name, None)
    provider_result.update(winner)
    if provider_entity_type is not None:
        provider_result["entity_type"] = provider_entity_type


_ROOT_EMPTY_CLEAR_EXTRA_FIELDS = (
    "address_key",
    "formatted_address",
    "phone",
    "fax",
    "phone_numbers",
    "fax_numbers",
    "telephone_number",
    "fax_number",
    "address_status",
    "is_telehealth_only",
    "payer_positive_logits",
)


def _clear_root_address_fields(
    provider_result: dict[str, Any],
    address_column_keys: Sequence[str],
) -> None:
    """Clear stale root address and attribution fields when qualification removes every location."""
    for field_name in (*address_column_keys, *_ROOT_WINNER_SYNC_FIELDS, *_ROOT_EMPTY_CLEAR_EXTRA_FIELDS):
        if field_name not in {"npi", "entity_type"}:
            provider_result.pop(field_name, None)


def _group_npi_location_candidates(
    query_result: Any,
    candidate_columns: Sequence[Any],
) -> dict[int, list[dict[str, Any]]]:
    """Group candidate address rows by resolved provider NPI while preserving row ownership."""
    candidates_by_npi: dict[int, list[dict[str, Any]]] = {}
    for address_record in query_result.all():
        row_mapping = getattr(address_record, "_mapping", address_record)
        candidate_map = {column.key: row_mapping[column.key] for column in candidate_columns}
        if "payer_positive_logits" in row_mapping and "payer_positive_logits" not in candidate_map:
            candidate_map["payer_positive_logits"] = row_mapping["payer_positive_logits"]
        raw_npi = candidate_map.get("npi")
        raw_inferred_npi = candidate_map.get("inferred_npi")
        provider_npi = raw_npi or raw_inferred_npi
        if provider_npi is None:
            continue
        provider_npi = int(provider_npi)
        candidate_map["_is_inferred_npi"] = raw_npi is None and raw_inferred_npi is not None
        row_entity_type = candidate_map.pop("entity_type", None)
        if row_entity_type not in (None, ""):
            candidate_map["_address_entity_type"] = str(row_entity_type).strip().lower()
        candidate_map["npi"] = provider_npi
        base_identity = _base_address_row_identity(candidate_map)
        if base_identity:
            candidate_map["_base_row_identities"] = [base_identity]
        candidates_by_npi.setdefault(provider_npi, []).append(candidate_map)
    return candidates_by_npi


def _selected_base_identity_list(
    selected_locations: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Return stable base and alias row identities for a selected location page."""
    return sorted(
        {
            str(identity_value)
            for location_map in selected_locations
            for identity_value in (
                list(location_map.get("_base_row_identities") or [])
                + list(location_map.get(ALIAS_ROW_IDENTITIES_FIELD) or [])
            )
            if identity_value not in (None, "")
        }
    )


def _merge_hydrated_location_candidates(
    selected_locations: Sequence[Mapping[str, Any]],
    hydrated_locations: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Merge hydrated evidence into ranked candidate scalars deterministically."""
    hydrated_by_identity = {
        str(identity_value): hydrated_location
        for hydrated_location in hydrated_locations
        for identity_value in (hydrated_location.get("_base_row_identities") or [])
        if identity_value not in (None, "")
    }
    merged_locations: list[dict[str, Any]] = []
    for selected_location in selected_locations:
        merged_location_map = dict(selected_location)
        selected_address_key = _normalized_address_identity(selected_location.get("address_key"))
        identity_list = sorted(
            str(identity_value)
            for identity_value in (selected_location.get("_base_row_identities") or [])
            if identity_value not in (None, "")
        )
        has_collapsed_aliases = bool(
            selected_location.get(ALIAS_ROW_IDENTITIES_FIELD)
            or len(selected_location.get("_merged_address_keys") or ()) > 1
        )
        raw_winner_npi = selected_location.get("npi")
        if raw_winner_npi is None:
            raw_winner_npi = selected_location.get("inferred_npi")
        winner_target = (int(raw_winner_npi) if raw_winner_npi not in (None, "") else None, selected_address_key)
        compatible_hydrated_rows: list[Mapping[str, Any]] = []
        for identity_value in identity_list:
            hydrated_location = hydrated_by_identity.get(identity_value)
            if has_collapsed_aliases and (
                hydrated_location is None or not _is_alias_row_compatible(hydrated_location, winner_target)
            ):
                raise CollapsedAliasHydrationError(f"missing or incompatible winner hydration row: {identity_value}")
            if hydrated_location is not None and _is_hydrated_key_compatible(selected_address_key, hydrated_location):
                _merge_duplicate_address(merged_location_map, hydrated_location)
                compatible_hydrated_rows.append(hydrated_location)
        if has_collapsed_aliases:
            _preserve_collapsed_counts(merged_location_map, selected_location, compatible_hydrated_rows)
        primary_identity = _base_address_row_identity(selected_location) or (
            identity_list[0] if len(identity_list) == 1 else ""
        )
        primary_hydrated_location = hydrated_by_identity.get(primary_identity)
        if primary_hydrated_location is not None and _is_hydrated_key_compatible(
            selected_address_key, primary_hydrated_location
        ):
            _fill_hydrated_identity_scalars(merged_location_map, primary_hydrated_location)
        merge_collapsed_alias_hydrations(merged_location_map, selected_location, hydrated_by_identity)
        merged_locations.append(merged_location_map)
    return merged_locations


def _strip_public_address_debug_fields(
    address: dict[str, Any],
    *,
    excluded_columns: set[str] | frozenset[str],
    source_debug_only_columns: set[str] | frozenset[str],
    evidence_debug_columns: set[str] | frozenset[str],
    include_sources: bool,
    include_evidence: bool,
) -> None:
    """Remove internal and opt-in debug columns according to the request's include flags."""
    attach_public_merged_address_keys(address, address)
    for key in excluded_columns:
        address.pop(key, None)
    address.pop("_base_row_identities", None)
    address.pop(ALIAS_ROW_IDENTITIES_FIELD, None)
    address.pop(ALIAS_IDENTITY_TARGETS_FIELD, None)
    address.pop(DEDUPED_LINE_VARIANTS_FIELD, None)
    if not (include_sources or include_evidence):
        for key in source_debug_only_columns:
            address.pop(key, None)
    if not include_evidence:
        for key in evidence_debug_columns:
            address.pop(key, None)


def _hydrate_address_query_rows_map(
    query_result: Any,
    selected_columns: Sequence[Any],
    selected_identity_set: set[str],
    *,
    attach_site_key: Callable[[dict[str, Any], Mapping[str, Any]], None],
    add_contact_fields: Callable[[dict[str, Any]], dict[str, Any]],
    preserve_entity_type: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Group hydrated address rows by their resolved provider NPI."""
    hydrated_by_npi: dict[int, list[dict[str, Any]]] = {}
    for address_record in query_result.all():
        mapping = getattr(address_record, "_mapping", address_record)
        address_by_field = {column.key: mapping[column.key] for column in selected_columns}
        raw_npi = address_by_field.get("npi")
        raw_inferred_npi = address_by_field.get("inferred_npi")
        provider_npi = raw_npi or raw_inferred_npi
        if provider_npi is None:
            continue
        provider_npi = int(provider_npi)
        address_by_field["_is_inferred_npi"] = raw_npi is None and raw_inferred_npi is not None
        row_entity_type = (
            address_by_field.get("entity_type") if preserve_entity_type else address_by_field.pop("entity_type", None)
        )
        if row_entity_type not in (None, ""):
            address_by_field["_address_entity_type"] = str(row_entity_type).strip().lower()
        address_by_field["npi"] = provider_npi
        identity = _base_address_row_identity(address_by_field)
        if selected_identity_set and identity not in selected_identity_set:
            continue
        if identity:
            address_by_field["_base_row_identities"] = [identity]
        attach_site_key(address_by_field, address_by_field)
        hydrated_address = add_contact_fields(address_by_field)
        hydrated_by_npi.setdefault(provider_npi, []).append(hydrated_address)
    return hydrated_by_npi


def _unified_list_candidate_projection(
    candidate_columns: Sequence[str],
    available_columns: set[str] | frozenset[str],
) -> tuple[str, tuple[str, ...]]:
    """Build positional SQL projection for unified list search, tolerating older generations."""
    from process.network_compact_layout import OPTIONAL_ADDRESS_COLUMN_DEFAULTS

    default_by_column = dict(OPTIONAL_ADDRESS_COLUMN_DEFAULTS)
    projected_names = tuple(col for col in candidate_columns if col not in ("npi", "entity_type")) + (
        "_address_entity_type",
        "_is_inferred_npi",
    )
    has_known = bool(available_columns)
    exprs: list[str] = []
    for col in candidate_columns:
        if col in ("npi", "entity_type"):
            continue
        if has_known and col not in available_columns:
            exprs.append(f"{default_by_column.get(col, 'NULL')} AS {col}")
        else:
            exprs.append(f"c.{col}")
    entity_expr = (
        "c.entity_type AS _address_entity_type"
        if (not has_known or "entity_type" in available_columns)
        else "NULL::text AS _address_entity_type"
    )
    inferred_expr = (
        "(c.npi IS NULL AND c.inferred_npi IS NOT NULL) AS _is_inferred_npi"
        if (not has_known or "inferred_npi" in available_columns)
        else "false AS _is_inferred_npi"
    )
    exprs.extend((entity_expr, inferred_expr))
    return ", ".join(exprs), projected_names


def _attach_unified_score_internals(
    target_by_field: dict[str, Any],
    source_mapping: Mapping[str, Any],
    *,
    include_evidence_fields: bool = False,
) -> None:
    """Copy internal unified score ownership metadata onto an address mapping."""
    raw_entity = source_mapping.get("_address_entity_type")
    if raw_entity in (None, ""):
        raw_entity = source_mapping.get("entity_type")
    if raw_entity not in (None, ""):
        target_by_field["_address_entity_type"] = str(raw_entity).strip().lower()
    if "_is_inferred_npi" in source_mapping:
        target_by_field["_is_inferred_npi"] = bool(source_mapping.get("_is_inferred_npi"))
    elif "npi" in source_mapping or "inferred_npi" in source_mapping:
        target_by_field["_is_inferred_npi"] = (
            source_mapping.get("npi") is None and source_mapping.get("inferred_npi") is not None
        )
    if source_mapping.get("global_logit") is not None:
        target_by_field["global_logit"] = source_mapping.get("global_logit")
    if include_evidence_fields:
        for score_key in (
            "fhir_payer_credit",
            "mrf_only_payer_credit",
            "min_payer_npi_location_count",
            "building_key",
            "payer_positive_logits",
        ):
            if source_mapping.get(score_key) is not None:
                target_by_field[score_key] = source_mapping.get(score_key)


def _build_search_location_from_mapping(
    row_mapping: Mapping[str, Any],
    *,
    address_column_keys: Sequence[str],
    excluded_columns: set[str] | frozenset[str],
    attribution_columns: set[str] | frozenset[str],
    is_unified: bool,
    attach_site_key: Callable[[dict[str, Any], Mapping[str, Any]], Any],
    add_contact_fields: Callable[[dict[str, Any]], dict[str, Any]],
) -> dict[str, Any]:
    """Project one list-search candidate mapping into a normalized address dictionary."""
    location_by_field: dict[str, Any] = {
        key: row_mapping.get(key) for key in address_column_keys if key not in excluded_columns and key in row_mapping
    }
    if location_by_field.get("npi") is None and row_mapping.get("inferred_npi") is not None:
        location_by_field["npi"] = row_mapping.get("inferred_npi")
    if location_by_field.get("npi") is None:
        location_by_field["npi"] = row_mapping.get("npi_code")
    if row_mapping.get("location_key") not in (None, ""):
        location_by_field["location_key"] = row_mapping.get("location_key")
    attach_site_key(location_by_field, row_mapping)
    if is_unified:
        for key in attribution_columns:
            if key in row_mapping and key not in excluded_columns:
                location_by_field[key] = row_mapping.get(key)
        if "source_record_ids" in row_mapping:
            location_by_field["source_record_ids"] = row_mapping.get("source_record_ids")
        if "row_origin" in row_mapping:
            location_by_field["row_origin"] = row_mapping.get("row_origin")
        _attach_unified_score_internals(location_by_field, row_mapping, include_evidence_fields=True)
    base_identity = _base_address_row_identity(location_by_field)
    if base_identity:
        location_by_field["_base_row_identities"] = [base_identity]
    location_by_field["location_status"] = "unknown"
    return add_contact_fields(location_by_field)


def _populate_near_provider_fields(
    provider_by_field: dict[str, Any],
    row_mapping: Mapping[str, Any],
    npi_value: int,
    address_key_value: Any,
    column_sets: tuple[Sequence[str], Sequence[str], Sequence[str]],
    is_unified: bool,
) -> None:
    """Populate scalar address, attribution, and provider fields for one geo result."""
    address_keys, npi_keys, attribution_keys = column_sets
    if row_mapping.get("distance") is not None:
        provider_by_field["distance"] = row_mapping.get("distance")
    provider_by_field["_cursor_distance_meters"] = row_mapping.get("cursor_distance_meters")
    provider_by_field["_cursor_npi"] = npi_value
    provider_by_field["_cursor_address_key"] = str(address_key_value)
    for key in address_keys:
        if key in row_mapping:
            provider_by_field[key] = row_mapping[key]
    if is_unified:
        for key in attribution_keys:
            if key in row_mapping:
                provider_by_field[key] = row_mapping[key]
        _attach_unified_score_internals(provider_by_field, row_mapping)
    for key in npi_keys:
        if key in row_mapping:
            provider_by_field[key] = row_mapping[key]
    provider_by_field["npi"] = npi_value


def _near_provider_column_sets(
    address_model: Any,
    npi_model: Any,
    excluded_address: set[str] | frozenset[str],
    excluded_npi: set[str] | frozenset[str],
    attribution_columns: Sequence[str],
) -> tuple[list[str], list[str], list[str]]:
    """Compute public scalar column lists for near-provider result mapping."""
    excluded_npi_set = {"npi", "checksum", "do_business_as_text", *excluded_npi}
    return (
        [col.key for col in address_model.__table__.columns if col.key not in excluded_address],
        [col.key for col in npi_model.__table__.columns if col.key not in excluded_npi_set],
        [col for col in attribution_columns if col not in excluded_address],
    )


def _unified_npi_column_flags(is_unified: bool, columns: set[str]) -> tuple[str, bool, bool]:
    """Return ``(provider_npi_sql, has_inferred, has_entity_type)`` for a unified list table."""
    has_inferred = not columns or "inferred_npi" in columns
    has_entity_type = not columns or "entity_type" in columns
    provider_npi_sql = "COALESCE(c.npi, c.inferred_npi)" if (is_unified and has_inferred) else "c.npi"
    return provider_npi_sql, has_inferred, has_entity_type


def _optional_projection_ownership_guard_sql(
    *,
    is_unified_geo: bool,
    has_network_projection: bool,
    has_provider_projection: bool,
    has_facility_ownership: bool,
    score_predicate: str | None,
    address_table_sql: str,
    unified_columns: set[str],
) -> str | None:
    """Return a non-overlapping facility ownership guard for unified or unowned projection reads."""
    if not is_unified_geo:
        return None
    if has_provider_projection and has_facility_ownership:
        return None
    if score_predicate and "facility_anchor" in score_predicate:
        return None
    if unified_columns and "entity_type" not in unified_columns:
        return None
    has_inferred = not unified_columns or "inferred_npi" in unified_columns
    if has_network_projection or has_provider_projection:
        return _projection_facility_ownership_guard_sql("a", address_table_sql, has_inferred_npi=has_inferred)
    return _non_overlapping_facility_ownership_sql("a", address_table_sql, has_inferred_npi=has_inferred)


def _resolve_nearby_ownership_guard_sql(
    context: _NearbyScoreFilterContext,
    score_predicate: str | None,
    unified_columns: set[str],
) -> str | None:
    """Resolve ownership guard using site short-circuit and direct base lookup on network projections."""
    if (
        context.has_network_projection
        and context.is_unified_geo
        and not (score_predicate and "facility_anchor" in score_predicate)
        and (not unified_columns or "entity_type" in unified_columns)
    ):
        has_inferred = not unified_columns or "inferred_npi" in unified_columns
        return _projection_facility_ownership_guard_sql(
            "a",
            context.address_table_sql,
            has_inferred_npi=has_inferred,
            facility_lookup_sql=_network_facility_lookup_sql(context.active_network_scope),
            is_site_only=True,
        )
    return _optional_projection_ownership_guard_sql(
        is_unified_geo=context.is_unified_geo,
        has_network_projection=context.has_network_projection,
        has_provider_projection=context.has_provider_projection,
        has_facility_ownership=context.has_facility_ownership,
        score_predicate=score_predicate,
        address_table_sql=context.address_table_sql,
        unified_columns=unified_columns,
    )


async def _append_nearby_score_and_ownership_filters(
    extra_filters: list[str],
    context: _NearbyScoreFilterContext,
    unified_columns: set[str],
) -> None:
    """Append nearby address-score and facility-ownership predicates in one cohesive step."""
    score_predicate: str | None = None
    if context.min_score:

        async def _load_cached_unified_columns() -> set[str]:
            return unified_columns

        score_predicate = await _nearby_address_score_filter_sql(context, _load_cached_unified_columns)
        if score_predicate:
            extra_filters.append(score_predicate)
    ownership_guard = _resolve_nearby_ownership_guard_sql(context, score_predicate, unified_columns)
    if ownership_guard:
        extra_filters.append(ownership_guard)
    if context.has_telehealth_only:
        extra_filters.append(spatial_telehealth_exclusion_sql("a", has_telehealth_column=True))


def _project_sitemap_provider_rows(rows: Sequence[Any]) -> list[dict[str, Any]]:
    """Return the narrow Pharmacy sitemap row shape for DB rows and filtered provider results."""
    projected_rows: list[dict[str, Any]] = []
    for row in rows:
        mapping = row if isinstance(row, Mapping) else getattr(row, "_mapping", None)
        if not isinstance(mapping, Mapping):
            continue
        projected_rows.append(
            {
                "npi": mapping.get("npi"),
                "provider_organization_name": mapping.get("provider_organization_name"),
                "provider_other_organization_name": mapping.get("provider_other_organization_name"),
                "last_update_date": mapping.get("last_update_date"),
                "date_added": mapping.get("date_added"),
                "postal_code": mapping.get("postal_code"),
                "formatted_address": mapping.get("formatted_address"),
                "do_business_as": [],
                "procedures_array": [],
                "medications_array": [],
            }
        )
    return projected_rows


def merge_hydrated_list_locations(
    selected_locations: Sequence[dict[str, Any]],
    hydrated_by_location_key: Mapping[str, dict[str, Any]],
    *,
    require_complete_alias_hydration: bool = True,
) -> list[dict[str, Any]]:
    """Merge same-key hydrated rows and fail-closed verified alias evidence into selected list locations."""
    locations: list[dict[str, Any]] = []
    for selected_location in selected_locations:
        has_collapsed_aliases = bool(
            selected_location.get(ALIAS_ROW_IDENTITIES_FIELD)
            or len(selected_location.get(MERGED_ADDRESS_KEYS_FIELD) or ()) > 1
        )
        hydrated_locations, hydrated_alias_rows = verify_list_hydrated_rows(
            selected_location,
            hydrated_by_location_key,
            has_collapsed_aliases=has_collapsed_aliases,
            require_complete_alias_hydration=require_complete_alias_hydration,
        )
        if not hydrated_locations and not hydrated_alias_rows:
            locations.append(selected_location)
            continue
        merged_location_map = dict(selected_location)
        selected_address_key = _normalized_address_identity(selected_location.get("address_key"))
        compatible_hydrated_rows: list[Mapping[str, Any]] = []
        for hydrated_location in hydrated_locations:
            if _is_hydrated_key_compatible(selected_address_key, hydrated_location):
                _merge_duplicate_address(merged_location_map, hydrated_location)
                compatible_hydrated_rows.append(hydrated_location)
        if has_collapsed_aliases:
            _preserve_collapsed_counts(merged_location_map, selected_location, compatible_hydrated_rows)
        for alias_location in hydrated_alias_rows:
            _merge_alias_hydrated_evidence(merged_location_map, alias_location)
        merged_location_map["location_status"] = selected_location.get("location_status", "unknown")
        locations.append(merged_location_map)
    return locations
