# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure alias-hydration and list-merge helpers shared by NPI score and site-collapse modules."""

from __future__ import annotations

import contextlib
import json
from collections.abc import Generator, Mapping, Sequence
from contextvars import ContextVar
from typing import Any
from uuid import UUID

PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY = "provider_directory_sources"
MERGED_ADDRESS_KEYS_FIELD = "_merged_address_keys"
PUBLIC_MERGED_ADDRESS_KEYS_FIELD = "merged_address_keys"
ALIAS_ROW_IDENTITIES_FIELD = "_alias_row_identities"
ALIAS_IDENTITY_TARGETS_FIELD = "_alias_identity_targets"
DEDUPED_LINE_VARIANTS_FIELD = "_deduped_line_variants"
PROMOTED_VERIFIED_MEMBERS_FIELD = "_promoted_verified_member_keys"
PROMOTED_MATCHED_LOCATIONS_FIELD = "_promoted_matched_location_keys"
PROMOTED_INTERNAL_FIELDS = frozenset({PROMOTED_VERIFIED_MEMBERS_FIELD, PROMOTED_MATCHED_LOCATIONS_FIELD})
_MERGED_OFFICE_ADDRESS_KEYS: ContextVar[dict[tuple[int, str], tuple[str, ...]] | None] = ContextVar(
    "merged_office_address_keys",
    default=None,
)
_MERGED_OFFICE_LOCATION_KEYS: ContextVar[dict[tuple[int, str], tuple[str, ...]] | None] = ContextVar(
    "merged_office_location_keys",
    default=None,
)


class CollapsedAliasHydrationError(RuntimeError):
    """Raised when a collapsed office cannot verify or hydrate all alias rows."""


def record_deduped_line_variants(base: dict[str, Any], duplicate: Mapping[str, Any]) -> None:
    """Preserve distinct raw line pairs merged under one canonical address_key."""
    base_lines = (str(base.get("first_line") or ""), str(base.get("second_line") or ""))
    dup_lines = (str(duplicate.get("first_line") or ""), str(duplicate.get("second_line") or ""))
    extra_variants: list[tuple[str, str]] = list(base.get(DEDUPED_LINE_VARIANTS_FIELD) or ())
    if dup_lines != base_lines and dup_lines not in extra_variants:
        extra_variants.append(dup_lines)
    for variant in duplicate.get(DEDUPED_LINE_VARIANTS_FIELD) or ():
        if variant != base_lines and variant not in extra_variants:
            extra_variants.append(variant)
    if extra_variants:
        base[DEDUPED_LINE_VARIANTS_FIELD] = extra_variants


_ALIAS_HYDRATION_ARRAY_FIELDS = (
    "address_sources",
    "source_record_ids",
    "phone_source_record_ids",
    PROVIDER_DIRECTORY_SOURCE_DETAIL_KEY,
    "aca_plan_array",
    "aca_network_array",
    "ptg_plan_array",
    "ptg_source_array",
    "group_plan_array",
    "taxonomy_array",
    "plans_network_array",
    "procedures_array",
    "medications_array",
)
_PHONE_TUPLE_FIELDS = ("telephone_number", "phone_number", "phone_extension")
_FAX_TUPLE_FIELDS = ("fax_number", "fax_number_digits", "fax_extension")


def _digits_only(raw_value: Any) -> str:
    if raw_value in (None, ""):
        return ""
    digits = "".join(ch for ch in str(raw_value) if ch.isdigit())
    if len(digits) == 11 and digits.startswith("1"):
        return digits[1:]
    return digits


def _merge_contact_tuple(
    target_by_field: dict[str, Any],
    alias_row: Mapping[str, Any],
    fields: tuple[str, str, str],
) -> None:
    """Copy a phone/fax tuple atomically, or fill companion fields only when normalized numbers match."""
    primary_field, canonical_field, ext_field = fields
    target_digits = _digits_only(target_by_field.get(canonical_field) or target_by_field.get(primary_field))
    alias_digits = _digits_only(alias_row.get(canonical_field) or alias_row.get(primary_field))
    if not alias_digits:
        return
    if not target_digits:
        for field_name in fields:
            if alias_row.get(field_name) not in (None, ""):
                target_by_field[field_name] = alias_row[field_name]
            else:
                target_by_field.pop(field_name, None)
        return
    if target_digits != alias_digits:
        return
    for field_name in (primary_field, canonical_field, ext_field):
        if target_by_field.get(field_name) in (None, "") and alias_row.get(field_name) not in (None, ""):
            target_by_field[field_name] = alias_row[field_name]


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


def _merge_collapsed_source_counts(target_by_field: dict[str, Any], source_row: Mapping[str, Any]) -> None:
    """Preserve the highest stored source-confirmation counts across collapsed members without summing."""
    for field_name in ("source_count", "independent_source_count"):
        source_count = source_row.get(field_name)
        if source_count is not None and not isinstance(source_count, bool):
            target_count = target_by_field.get(field_name)
            base_count = int(target_count) if target_count is not None and not isinstance(target_count, bool) else 0
            target_by_field[field_name] = max(base_count, int(source_count))
    if source_row.get("multi_source_confirmed") is True:
        target_by_field["multi_source_confirmed"] = True
    elif "multi_source_confirmed" not in target_by_field and "multi_source_confirmed" in source_row:
        target_by_field["multi_source_confirmed"] = bool(source_row["multi_source_confirmed"])


def _merge_alias_hydrated_evidence(target_by_field: dict[str, Any], alias_row: Mapping[str, Any]) -> None:
    """Union permitted association arrays and compatible contact/geo fields from an alias row only."""
    for field_name in _ALIAS_HYDRATION_ARRAY_FIELDS:
        if alias_row.get(field_name):
            union_values = _merge_unique_list_values(target_by_field.get(field_name), alias_row.get(field_name))
            if union_values:
                target_by_field[field_name] = union_values
    _merge_contact_tuple(target_by_field, alias_row, _PHONE_TUPLE_FIELDS)
    _merge_contact_tuple(target_by_field, alias_row, _FAX_TUPLE_FIELDS)
    if (
        (target_by_field.get("lat") is None or target_by_field.get("long") is None)
        and alias_row.get("lat") is not None
        and alias_row.get("long") is not None
    ):
        target_by_field["lat"] = alias_row["lat"]
        target_by_field["long"] = alias_row["long"]
    target_status = str(target_by_field.get("location_status") or "").strip().lower()
    alias_status = str(alias_row.get("location_status") or "").strip().lower()
    if alias_status == "active" and target_status in ("", "unknown"):
        target_by_field["location_status"] = "active"
    _merge_collapsed_source_counts(target_by_field, alias_row)


def _is_hydrated_key_compatible(selected_address_key: str, hydrated_location: Mapping[str, Any]) -> bool:
    if not selected_address_key:
        return True
    hydrated_address_key = str(hydrated_location.get("address_key") or "").strip().lower()
    return not hydrated_address_key or hydrated_address_key == selected_address_key


def _is_alias_row_compatible(
    alias_row: Mapping[str, Any],
    expected_target: tuple[int | None, str] | None,
) -> bool:
    """Verify a hydrated alias row matches its expected NPI and canonical address key."""
    if expected_target is None:
        return False
    expected_npi, expected_address_key = expected_target
    hydrated_key = str(alias_row.get("address_key") or "").strip().lower()
    if not expected_address_key or hydrated_key != expected_address_key:
        return False
    if expected_npi is None:
        return True
    raw_npi = alias_row.get("npi")
    if raw_npi is None:
        raw_npi = alias_row.get("inferred_npi")
    if raw_npi is None:
        return False
    try:
        return int(raw_npi) == int(expected_npi)
    except TypeError, ValueError:
        return False


def _preserve_collapsed_counts(
    merged_by_field: dict[str, Any],
    selected_by_field: Mapping[str, Any],
    compatible_rows: Sequence[Mapping[str, Any]],
) -> None:
    """Keep the highest stored source counts across collapsed members without inflating from unioned arrays."""
    for field_name in ("source_count", "independent_source_count"):
        counts = [
            int(entry[field_name])
            for entry in (selected_by_field, *compatible_rows)
            if entry.get(field_name) is not None and not isinstance(entry[field_name], bool)
        ]
        if counts:
            merged_by_field[field_name] = max(counts)
    flags = [
        bool(entry["multi_source_confirmed"])
        for entry in (selected_by_field, *compatible_rows)
        if "multi_source_confirmed" in entry
    ]
    if flags:
        merged_by_field["multi_source_confirmed"] = any(flags)


def resolved_row_npi(address_row: Mapping[str, Any], default_npi: int | None = None) -> int | None:
    """Resolve an integer NPI from a location row, falling back to inferred_npi or default_npi."""
    raw_npi = address_row.get("npi")
    if raw_npi is None:
        raw_npi = address_row.get("inferred_npi")
    if raw_npi in (None, ""):
        return default_npi
    try:
        return int(raw_npi)
    except TypeError, ValueError:
        return default_npi


def _resolved_alias_npi(address_row: Mapping[str, Any]) -> int | None:
    return resolved_row_npi(address_row)


def collect_list_selected_location_keys(provider_results: Sequence[Mapping[str, Any]]) -> list[str]:
    """Return sorted unified location_keys needed to hydrate selected list rows and collapsed aliases."""
    location_keys: set[str] = set()
    for provider_result in provider_results:
        for location in provider_result.get("_selected_locations", ()):
            for identity in (
                *(location.get("_base_row_identities") or ()),
                *(location.get(ALIAS_ROW_IDENTITIES_FIELD) or ()),
            ):
                identity_text = str(identity)
                if identity_text.startswith("location:") and (key := identity_text.removeprefix("location:")):
                    location_keys.add(key)
            if (own_key := location.get("location_key")) not in (None, ""):
                location_keys.add(str(own_key))
    return sorted(location_keys)


def verify_list_hydrated_rows(
    selected_location: Mapping[str, Any],
    hydrated_by_location_key: Mapping[str, dict[str, Any]],
    *,
    has_collapsed_aliases: bool,
    require_complete_alias_hydration: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Verify winner and collapsed-alias hydrated rows for one selected list location."""
    selected_keys = {
        key
        for identity in (selected_location.get("_base_row_identities") or ())
        if str(identity).startswith("location:") and (key := str(identity).removeprefix("location:"))
    }
    if (own_key := selected_location.get("location_key")) not in (None, ""):
        selected_keys.add(str(own_key))
    selected_address_key = str(selected_location.get("address_key") or "").strip().lower()
    winner_target = (_resolved_alias_npi(selected_location), selected_address_key)
    hydrated_locations: list[dict[str, Any]] = []
    for key in sorted(selected_keys):
        hydrated_row = hydrated_by_location_key.get(key)
        if has_collapsed_aliases and require_complete_alias_hydration:
            if hydrated_row is None or not _is_alias_row_compatible(hydrated_row, winner_target):
                raise CollapsedAliasHydrationError(f"missing or incompatible list winner hydration: location:{key}")
        if hydrated_row is not None:
            hydrated_locations.append(hydrated_row)
    alias_identities = sorted(
        {
            str(identity)
            for identity in (selected_location.get(ALIAS_ROW_IDENTITIES_FIELD) or ())
            if str(identity).startswith("location:") and str(identity).removeprefix("location:")
        }
    )
    alias_targets_by_id = selected_location.get(ALIAS_IDENTITY_TARGETS_FIELD) or {}
    hydrated_alias_rows: list[dict[str, Any]] = []
    for alias_identity in alias_identities:
        alias_row = hydrated_by_location_key.get(alias_identity.removeprefix("location:"))
        if alias_row is None or not _is_alias_row_compatible(alias_row, alias_targets_by_id.get(alias_identity)):
            if require_complete_alias_hydration:
                raise CollapsedAliasHydrationError(f"missing or incompatible list alias hydration: {alias_identity}")
            continue
        hydrated_alias_rows.append(alias_row)
    return hydrated_locations, hydrated_alias_rows


def merge_collapsed_alias_hydrations(
    merged_location_map: dict[str, Any],
    selected_location: Mapping[str, Any],
    hydrated_by_identity: Mapping[str, Mapping[str, Any]],
) -> None:
    """Verify and merge all collapsed alias hydrated rows onto one selected location."""
    alias_targets_by_id = selected_location.get(ALIAS_IDENTITY_TARGETS_FIELD) or {}
    for alias_identity in sorted(
        str(identity_value)
        for identity_value in (selected_location.get(ALIAS_ROW_IDENTITIES_FIELD) or [])
        if identity_value not in (None, "")
    ):
        alias_hydrated = hydrated_by_identity.get(alias_identity)
        if alias_hydrated is None or not _is_alias_row_compatible(
            alias_hydrated, alias_targets_by_id.get(alias_identity)
        ):
            raise CollapsedAliasHydrationError(f"missing or incompatible alias hydration row: {alias_identity}")
        _merge_alias_hydrated_evidence(merged_location_map, alias_hydrated)


def merge_mrf_source_detail_entries(entries: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Merge issuer-level MRF provenance rows across collapsed address keys deterministically."""
    buckets_by_issuer: dict[str, dict[str, Any]] = {}
    for source_entry in entries:
        issuer_name = str(source_entry.get("issuer_name") or "").strip()
        if not issuer_name:
            continue
        issuer_key = issuer_name.casefold()
        bucket = buckets_by_issuer.get(issuer_key)
        if bucket is None:
            buckets_by_issuer[issuer_key] = {
                "issuer_name": issuer_name,
                "issuer_ids": set(source_entry.get("issuer_ids") or ()),
                "source_urls": set(source_entry.get("source_urls") or ()),
            }
            continue
        if issuer_name < bucket["issuer_name"]:
            bucket["issuer_name"] = issuer_name
        bucket["issuer_ids"].update(source_entry.get("issuer_ids") or ())
        bucket["source_urls"].update(source_entry.get("source_urls") or ())
    merged_details: list[dict[str, Any]] = []
    for bucket in buckets_by_issuer.values():
        issuer_name = bucket["issuer_name"]
        issuer_ids = sorted(bucket["issuer_ids"])
        if len(issuer_ids) == 1:
            source_name = f"{issuer_name} (issuer {issuer_ids[0]})"
        elif issuer_ids:
            source_name = f"{issuer_name} (issuers {', '.join(map(str, issuer_ids))})"
        else:
            source_name = issuer_name
        merged_details.append(
            {
                "source": "mrf",
                "issuer_name": issuer_name,
                "source_name": source_name,
                "issuer_ids": issuer_ids,
                "source_urls": sorted(bucket["source_urls"]),
            }
        )
    return sorted(
        merged_details, key=lambda source: (str(source["source_name"]).casefold(), tuple(source["issuer_ids"]))
    )


def mrf_source_pair(source_row: Mapping[str, Any]) -> tuple[int, str] | None:
    """Return one valid evidence address identity."""
    address_key = str(source_row.get("address_key") or "").strip().lower()
    if not address_key:
        return None
    npi_value = source_row.get("npi") or source_row.get("inferred_npi")
    if npi_value is None:
        return None
    try:
        return int(npi_value), address_key
    except TypeError, ValueError:
        return None


def build_mrf_source_detail(source_row: Mapping[str, Any], *, public_url_filter: Any) -> dict[str, Any] | None:
    """Build one public issuer-level MRF source detail."""
    issuer_name = str(source_row.get("issuer_name") or "").strip()
    if not issuer_name:
        return None
    issuer_ids: list[int] = []
    for raw_issuer_id in source_row.get("issuer_ids") or []:
        try:
            issuer_ids.append(int(raw_issuer_id))
        except TypeError, ValueError:
            continue
    issuer_ids = sorted(set(issuer_ids))
    if len(issuer_ids) == 1:
        source_name = f"{issuer_name} (issuer {issuer_ids[0]})"
    elif issuer_ids:
        source_name = f"{issuer_name} (issuers {', '.join(map(str, issuer_ids))})"
    else:
        source_name = issuer_name
    return {
        "source": "mrf",
        "issuer_name": issuer_name,
        "source_name": source_name,
        "issuer_ids": issuer_ids,
        "source_urls": sorted(
            {
                public_url
                for source_url in (source_row.get("source_urls") or [])
                if (public_url := public_url_filter(source_url))
            }
        ),
    }


def group_mrf_source_details_by_pair(
    source_rows: Sequence[Any],
    selected_pairs: set[tuple[int, str]],
    *,
    public_url_filter: Any,
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Group valid MRF source details by exact selected address."""
    details_by_pair: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for result_row in source_rows:
        source_row = getattr(result_row, "_mapping", result_row)
        source_pair = mrf_source_pair(source_row)
        if source_pair not in selected_pairs:
            continue
        source_detail = build_mrf_source_detail(source_row, public_url_filter=public_url_filter)
        if source_detail:
            details_by_pair.setdefault(source_pair, []).append(source_detail)
    return details_by_pair


def rollup_merged_office_memberships(
    raw_memberships_by_office: Mapping[tuple[int, str], list[dict[str, Any]]],
    copies_by_office: Mapping[tuple[int, str], int],
    merged_by_office: Mapping[tuple[int, str], tuple[str, ...]],
    *,
    include_evidence: bool,
) -> dict[tuple[int, str], list[dict[str, Any]]]:
    """Union exact membership tuples across collapsed keys onto each winning office."""
    rolled_up_by_office: dict[tuple[int, str], list[dict[str, Any]]] = {}
    for winner_office in copies_by_office:
        provider_npi, _winner_key = winner_office
        merged_keys = merged_by_office.get(winner_office)
        if not merged_keys or len(merged_keys) <= 1:
            existing = raw_memberships_by_office.get(winner_office)
            if existing:
                rolled_up_by_office[winner_office] = existing
            continue
        evidence_by_membership: dict[tuple[int, str, str, str], set[str]] = {}
        for alias_key in merged_keys:
            for membership_entry in raw_memberships_by_office.get((provider_npi, alias_key), ()):
                membership_key = (
                    membership_entry["network_id"],
                    membership_entry["provider_system"],
                    membership_entry["provider_id"],
                    membership_entry["location_id"],
                )
                evidence_ids = evidence_by_membership.setdefault(membership_key, set())
                if include_evidence:
                    evidence_ids.update(membership_entry.get("evidence_ids") or ())
        if evidence_by_membership:
            rolled_up_by_office[winner_office] = [
                {
                    "network_id": membership_key[0],
                    "provider_system": membership_key[1],
                    "provider_id": membership_key[2],
                    "location_id": membership_key[3],
                    **({"evidence_ids": sorted(evidence_ids)} if include_evidence else {}),
                }
                for membership_key, evidence_ids in sorted(evidence_by_membership.items())
            ]
    return rolled_up_by_office


def _canonical_uuid(raw_value: Any) -> str:
    if isinstance(raw_value, UUID):
        return str(raw_value) if raw_value.int else ""
    if not isinstance(raw_value, str):
        return ""
    stripped = raw_value.strip().lower()
    if len(stripped) != 36:
        return ""
    try:
        parsed = UUID(stripped)
    except ValueError:
        return ""
    return str(parsed) if parsed.int else ""


@contextlib.contextmanager
def bind_merged_office_address_keys() -> Generator[dict[tuple[int, str], tuple[str, ...]]]:
    """Bind an isolated per-request mapping from winning offices to collapsed address keys."""
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    token = _MERGED_OFFICE_ADDRESS_KEYS.set(merged_by_office)
    try:
        yield merged_by_office
    finally:
        _MERGED_OFFICE_ADDRESS_KEYS.reset(token)


def current_merged_office_address_keys() -> dict[tuple[int, str], tuple[str, ...]]:
    """Return the active request-scoped merged office mapping, or an empty dict."""
    current = _MERGED_OFFICE_ADDRESS_KEYS.get()
    return current if current is not None else {}


def record_merged_office_address_keys(mapping: Mapping[tuple[int, str], tuple[str, ...]]) -> None:
    """Record collapsed winner->member address keys in the active request context."""
    current = _MERGED_OFFICE_ADDRESS_KEYS.get()
    if current is None or not mapping:
        return
    for office_key, address_keys in mapping.items():
        if len(address_keys) > 1:
            current[office_key] = tuple(address_keys)


@contextlib.contextmanager
def bind_merged_office_location_keys() -> Generator[dict[tuple[int, str], tuple[str, ...]]]:
    """Bind an isolated per-request mapping from (npi, address_key) to eligible physical location_keys."""
    locations_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    token = _MERGED_OFFICE_LOCATION_KEYS.set(locations_by_office)
    try:
        yield locations_by_office
    finally:
        _MERGED_OFFICE_LOCATION_KEYS.reset(token)


def current_merged_office_location_keys() -> dict[tuple[int, str], tuple[str, ...]]:
    """Return active request-scoped physical location_key restrictions, or an empty dict."""
    current = _MERGED_OFFICE_LOCATION_KEYS.get()
    return current if current is not None else {}


def record_merged_office_location_keys(mapping: Mapping[tuple[int, str], tuple[str, ...]]) -> None:
    """Record eligible physical location_keys for nearby collapsed offices in the active request context."""
    current = _MERGED_OFFICE_LOCATION_KEYS.get()
    if current is None or not mapping:
        return
    for office_key, location_keys in mapping.items():
        clean_location_keys = tuple(dict.fromkeys(str(lk).strip() for lk in location_keys if str(lk or "").strip()))
        if clean_location_keys:
            current[office_key] = clean_location_keys


def snapshot_merged_office_address_keys(
    mapping: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
) -> tuple[tuple[int, str, tuple[str, ...]], ...]:
    """Build an immutable sorted snapshot for response-cache storage."""
    source = mapping if mapping is not None else _MERGED_OFFICE_ADDRESS_KEYS.get()
    if not source:
        return ()
    return tuple(
        (office_npi, winner_key, tuple(merged_keys))
        for (office_npi, winner_key), merged_keys in sorted(source.items())
        if len(merged_keys) > 1
    )


def restore_merged_office_address_keys(snapshot: Sequence[tuple[int, str, tuple[str, ...]]] | None) -> None:
    """Restore a cached merged-office snapshot into the active request context."""
    current = _MERGED_OFFICE_ADDRESS_KEYS.get()
    if current is None or not snapshot:
        return
    for office_npi, winner_key, merged_keys in snapshot:
        if len(merged_keys) > 1:
            current[(int(office_npi), str(winner_key))] = tuple(merged_keys)


def extract_merged_office_address_keys(
    addresses: Sequence[Mapping[str, Any]],
    *,
    default_npi: int | None = None,
) -> dict[tuple[int, str], tuple[str, ...]]:
    """Extract winner->merged-key mappings for the visible selected addresses."""
    merged_by_office: dict[tuple[int, str], tuple[str, ...]] = {}
    for address in addresses:
        if not isinstance(address, Mapping):
            continue
        merged_keys = address.get(MERGED_ADDRESS_KEYS_FIELD)
        if not isinstance(merged_keys, (list, tuple)) or len(merged_keys) <= 1:
            continue
        winner_key = _canonical_uuid(address.get("address_key"))
        raw_npi = address.get("npi") or address.get("inferred_npi") or default_npi
        if not winner_key or raw_npi in (None, ""):
            continue
        try:
            provider_npi = int(raw_npi)
        except TypeError, ValueError:
            continue
        clean_keys = tuple(dict.fromkeys(key for raw in merged_keys if (key := _canonical_uuid(raw))))
        if len(clean_keys) > 1 and clean_keys[0] == winner_key:
            merged_by_office[(provider_npi, winner_key)] = clean_keys
    return merged_by_office


def attach_public_merged_address_keys(target: dict[str, Any], source: Mapping[str, Any]) -> None:
    """Expose canonical collapsed address keys when two or more keys merged into one flat row."""
    raw_keys = source.get(MERGED_ADDRESS_KEYS_FIELD)
    if raw_keys is None:
        raw_keys = source.get(PUBLIC_MERGED_ADDRESS_KEYS_FIELD)
    if not isinstance(raw_keys, (list, tuple)) or len(raw_keys) <= 1:
        target.pop(PUBLIC_MERGED_ADDRESS_KEYS_FIELD, None)
        return
    winner_key = _canonical_uuid(target.get("address_key") or source.get("address_key"))
    clean_keys = list(
        dict.fromkeys(([winner_key] if winner_key else []) + [key for raw in raw_keys if (key := _canonical_uuid(raw))])
    )
    if len(clean_keys) > 1:
        target[PUBLIC_MERGED_ADDRESS_KEYS_FIELD] = clean_keys
    else:
        target.pop(PUBLIC_MERGED_ADDRESS_KEYS_FIELD, None)


def merged_address_keys_for_row(
    address: Mapping[str, Any],
    provider_npi: int,
    address_key: str,
    merged_by_office: Mapping[tuple[int, str], tuple[str, ...]] | None = None,
) -> tuple[str, ...]:
    """Return all canonical address keys represented by one address row."""
    raw_keys = address.get(MERGED_ADDRESS_KEYS_FIELD)
    if not isinstance(raw_keys, (list, tuple)) or len(raw_keys) <= 1:
        lookup_map = merged_by_office if merged_by_office is not None else current_merged_office_address_keys()
        raw_keys = lookup_map.get((provider_npi, address_key))
    if not raw_keys or len(raw_keys) <= 1:
        return (address_key,)
    clean_keys = tuple(dict.fromkeys([address_key] + [key for raw in raw_keys if (key := _canonical_uuid(raw))]))
    return clean_keys if clean_keys else (address_key,)


def mrf_source_address_pairs(addresses: Sequence[Any], *, json_array_value: Any) -> list[tuple[int, str]]:
    """Return exact and site-collapsed MRF-backed address identities."""
    selected_pairs: set[tuple[int, str]] = set()
    for address in addresses:
        if not isinstance(address, Mapping) or "mrf" not in json_array_value(address.get("address_sources")):
            continue
        source_pair = mrf_source_pair(address)
        if source_pair is None:
            continue
        provider_npi, address_key = source_pair
        for member_key in merged_address_keys_for_row(address, provider_npi, address_key):
            selected_pairs.add((provider_npi, member_key))
    return sorted(selected_pairs)


def apply_collapsed_mrf_source_details(
    addresses: Sequence[Any],
    details_by_pair: Mapping[tuple[int, str], list[dict[str, Any]]],
    *,
    detail_key: str,
    count_key: str,
) -> None:
    """Attach issuer-level MRF provenance onto exact or site-collapsed addresses."""
    for address in addresses:
        if not isinstance(address, dict):
            continue
        source_pair = mrf_source_pair(address)
        if not source_pair:
            continue
        provider_npi, address_key = source_pair
        member_keys = merged_address_keys_for_row(address, provider_npi, address_key)
        if len(member_keys) == 1:
            source_details = details_by_pair.get(source_pair)
            if not source_details:
                continue
            sorted_details = sorted(
                source_details,
                key=lambda source: (str(source["source_name"]).casefold(), tuple(source["issuer_ids"])),
            )
        else:
            combined_entries = [
                entry for member_key in member_keys for entry in details_by_pair.get((provider_npi, member_key), ())
            ]
            if not combined_entries:
                continue
            sorted_details = merge_mrf_source_detail_entries(combined_entries)
        address[detail_key] = sorted_details
        address[count_key] = len(sorted_details)


def sync_detail_cache_merged_entry(
    merged_cache_by_key: dict[str, tuple[tuple[int, str, tuple[str, ...]], ...]],
    response_cache_by_key: Mapping[str, Any],
    cache_key: str,
    merged_keys: Mapping[tuple[int, str], tuple[str, ...]] | None,
) -> None:
    """Keep the detail response cache sidecar aligned with response cache writes."""
    if not response_cache_by_key:
        merged_cache_by_key.clear()
    merged_snapshot = snapshot_merged_office_address_keys(merged_keys)
    if merged_snapshot:
        merged_cache_by_key[cache_key] = merged_snapshot
    else:
        merged_cache_by_key.pop(cache_key, None)


def extract_fhir_source_token(record_id: str) -> str | None:
    """Extract the provider-directory FHIR source identifier from a source_record_id token."""
    if record_id.startswith("provider_directory_fhir:"):
        parts = record_id.split(":", 3)
        return parts[2] if len(parts) >= 3 and parts[2] else None
    if record_id.startswith("fhir:"):
        parts = record_id.split(":", 2)
        return parts[1] if len(parts) >= 2 and parts[1] else None
    return None


def distinct_variant_fhir_payers(row: Mapping[str, Any]) -> int:
    """Count distinct FHIR payer sources supporting one concrete address spelling."""
    source_record_ids = row.get("source_record_ids")
    if isinstance(source_record_ids, list) and source_record_ids:
        sources = {
            token
            for record_id in source_record_ids
            if isinstance(record_id, str) and (token := extract_fhir_source_token(record_id))
        }
        if sources:
            return len(sources)
    return int(row.get("distinct_fhir_payer_count") or 0)


def merge_ordered_collapsed_members(
    ordered_rows_and_keys: Sequence[tuple[dict[str, Any], str]],
    *,
    default_npi: int | None = None,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Merge sorted cluster members into the winning row while tracking alias hydration identities."""
    winner_row = ordered_rows_and_keys[0][0]
    merged_by_field = dict(winner_row)
    merged_keys = tuple(dict.fromkeys(address_key for _, address_key in ordered_rows_and_keys))
    merged_by_field[MERGED_ADDRESS_KEYS_FIELD] = merged_keys
    winner_identities = {
        str(identity) for identity in (winner_row.get("_base_row_identities") or ()) if identity not in (None, "")
    }
    alias_identities: list[str] = []
    alias_targets_by_id: dict[str, tuple[int | None, str]] = {}
    for loser_row, loser_key in ordered_rows_and_keys[1:]:
        loser_npi = resolved_row_npi(loser_row, default_npi)
        _merge_alias_hydrated_evidence(merged_by_field, loser_row)
        for identity in loser_row.get("_base_row_identities") or ():
            identity_text = str(identity)
            if identity_text and identity_text not in winner_identities and identity_text not in alias_targets_by_id:
                alias_identities.append(identity_text)
                alias_targets_by_id[identity_text] = (loser_npi, loser_key)
    if alias_identities:
        merged_by_field[ALIAS_ROW_IDENTITIES_FIELD] = sorted(alias_identities)
        merged_by_field[ALIAS_IDENTITY_TARGETS_FIELD] = alias_targets_by_id
    return merged_by_field, merged_keys


STATUS_RANK = {"active": 0, "unknown": 1, "inactive": 2}


def can_merge_status(target_status: str, source_status: str) -> bool:
    """Allow inactive only with inactive; active and unknown merge cleanly because active is promoted."""
    if target_status == "inactive" or source_status == "inactive":
        return target_status == source_status
    return True


def can_symmetrically_merge_status(first_status: str, second_status: str) -> bool:
    """Allow symmetric status merges only when inactive rows stay isolated."""
    if first_status == "inactive" or second_status == "inactive":
        return first_status == second_status
    return True


def _normalized_group_identity(raw_value: Any) -> str:
    return str(raw_value or "").strip().lower()


def _group_address_site_keys(address: Mapping[str, Any]) -> list[str]:
    raw_site_keys: list[Any] = []
    stored_site_keys = address.get("_address_site_keys")
    if isinstance(stored_site_keys, (list, tuple, set)):
        raw_site_keys.extend(stored_site_keys)
    raw_site_keys.extend((address.get("address_site_key"), address.get("premise_key")))
    return sorted(
        {
            normalized_key
            for raw_site_key in raw_site_keys
            if (normalized_key := _normalized_group_identity(raw_site_key))
        }
    )


def premise_group_identity(
    address: Mapping[str, Any],
    singleton_index: int,
) -> tuple[tuple[str, str], dict[str, Any]]:
    """Choose a strict stored-key grouping identity without fuzzy inference."""
    site_keys = _group_address_site_keys(address)
    address_key = _normalized_group_identity(address.get("address_key"))
    if len(site_keys) == 1:
        site_key = site_keys[0]
        return ("site", site_key), {
            "group_key": site_key,
            "grouping_basis": "address_site_key",
            "address_site_key": site_key,
            "address_site_key_status": "available",
        }
    if address_key:
        return ("address", address_key), {
            "group_key": address_key,
            "grouping_basis": "address_key_fallback",
            "address_site_key": None,
            "address_site_key_status": ("conflicting" if len(site_keys) > 1 else "missing"),
        }
    singleton_key = f"singleton:{singleton_index}"
    return ("singleton", singleton_key), {
        "group_key": None,
        "grouping_basis": "singleton",
        "address_site_key": None,
        "address_site_key_status": ("conflicting" if len(site_keys) > 1 else "missing"),
    }


def group_provider_locations_by_premise(addresses: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group ranked members by exact stored premise keys, preserving all units."""
    group_by_identity: dict[tuple[str, str], dict[str, Any]] = {}
    for singleton_index, address in enumerate(addresses):
        group_identity, group_fields = premise_group_identity(address, singleton_index)
        group_map = group_by_identity.get(group_identity)
        if group_map is None:
            group_map = {**group_fields, "members": []}
            group_by_identity[group_identity] = group_map
        group_map["members"].append(address)
    return list(group_by_identity.values())


def premise_member_pagination(total: int, returned: int, *, member_limit: int = 5) -> dict[str, Any]:
    """Build member pagination metadata for one premise group."""
    has_more = returned < total
    return {
        "limit": member_limit,
        "offset": 0,
        "returned": returned,
        "total": total,
        "has_more": has_more,
        "next_offset": returned if has_more else None,
    }


def premise_group_pagination(*, limit: int, offset: int, returned: int, total: int) -> dict[str, Any]:
    """Build group pagination metadata for premise-grouped address responses."""
    next_offset = offset + returned
    has_more = next_offset < total
    return {
        "limit": limit,
        "offset": offset,
        "returned": returned,
        "total": total,
        "has_more": has_more,
        "next_offset": next_offset if has_more else None,
    }
