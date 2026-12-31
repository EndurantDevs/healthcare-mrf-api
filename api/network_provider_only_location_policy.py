# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read-time location qualification policies for provider-only canonical networks.

Rate-file networks provide NPI-level membership with zero service locations. When
discovering public offices for a provider-only network, this module qualifies
candidate rows strictly at read time (never mutating ``entity_address_unified`` or
``address_score``) using deterministic bindings derived from ``TIC_ROSTER_RECIPES``:

1. Hard regional service-area state fence (when declared by every selected PO network).
2. Same-payer FHIR corroboration (via ``payer_positive_logits``) with moved-provider
   guard: when the payer corroborates only stale rows and zero active rows, suppress
   unrelated active offices instead of fanning out across them.
3. Relative-to-best score band (default ``max_score - 20``) in non-explicit score mode.
4. Premise-level deduplication collapsing same-building suite/unit duplicates into the
   top-ranked representative while preserving merged address keys for fail-closed
   metadata verification.

Explicit ``?min_address_score=0`` requests bypass qualification to preserve raw
unfiltered inspection semantics.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from api.address_score_filter import extract_address_score
from api.npi_address_alias_hydration import merge_ordered_collapsed_members
from api.npi_address_score_helpers import _address_site_keys
from api.npi_address_site_collapse_native import fast_canonical_uuid
from process.provider_roster_directory_normalization import _id as _roster_resource_id
from process.tic_roster_refresh import TIC_ROSTER_RECIPES

DEFAULT_RELATIVE_SCORE_BAND = 20
PO_FALLBACK_ROW_FLAG = "_po_fallback_row"
_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")


@dataclass(frozen=True, slots=True)
class ProviderOnlyLocationPolicy:
    """Qualification rules applied to public fallback addresses of provider-only networks."""

    service_area_states: frozenset[str] = frozenset()
    corroboration_payer_keys: frozenset[str] = frozenset()
    moved_provider_guard: bool = True
    relative_score_band: int = DEFAULT_RELATIVE_SCORE_BAND
    collapse_by_premise: bool = True

    def __post_init__(self) -> None:
        for state in self.service_area_states:
            if not isinstance(state, str) or not _STATE_CODE_RE.fullmatch(state):
                raise ValueError(f"invalid_service_area_state:{state!r}")
        for payer_key in self.corroboration_payer_keys:
            if not isinstance(payer_key, str) or not payer_key.strip():
                raise ValueError(f"invalid_corroboration_payer_key:{payer_key!r}")
        if self.relative_score_band < 0:
            raise ValueError("invalid_relative_score_band")

    def fingerprint(self) -> str:
        """Return a deterministic compact fingerprint for cursor and cache isolation."""
        states = ",".join(sorted(self.service_area_states))
        payers = ",".join(sorted(self.corroboration_payer_keys))
        return (
            f"st={states}|py={payers}|mg={int(self.moved_provider_guard)}"
            f"|rb={self.relative_score_band}|cp={int(self.collapse_by_premise)}"
        )


DEFAULT_PROVIDER_ONLY_LOCATION_POLICY = ProviderOnlyLocationPolicy()


def _build_policies_by_source_key() -> Mapping[tuple[str, str], ProviderOnlyLocationPolicy]:
    policies_by_key: dict[tuple[str, str], ProviderOnlyLocationPolicy] = {}
    for recipe in TIC_ROSTER_RECIPES:
        for net in recipe.networks:
            org_resource_id = _roster_resource_id("network", net.network_id)
            payer_keys = frozenset({net.corroboration_payer_key}) if net.corroboration_payer_key else frozenset()
            policies_by_key[(recipe.source_id, org_resource_id)] = ProviderOnlyLocationPolicy(
                service_area_states=frozenset(net.service_area_states),
                corroboration_payer_keys=payer_keys,
            )
    return MappingProxyType(policies_by_key)


PO_LOCATION_POLICIES_BY_SOURCE_KEY: Mapping[tuple[str, str], ProviderOnlyLocationPolicy] = (
    _build_policies_by_source_key()
)


def lookup_provider_only_location_policy(
    source_id: str | None,
    source_key: str | None,
) -> ProviderOnlyLocationPolicy | None:
    """Resolve the declared location policy for one deterministic ``(source_id, source_key)`` binding."""
    if not source_id or not source_key:
        return None
    return PO_LOCATION_POLICIES_BY_SOURCE_KEY.get((str(source_id).strip(), str(source_key).strip()))


def combine_provider_only_location_policies(
    policies: Sequence[ProviderOnlyLocationPolicy],
) -> ProviderOnlyLocationPolicy:
    """Combine multiple selected PO network policies using sound union semantics.

    A regional state fence or payer corroboration requirement applies only when
    every selected PO network declares one; mixing a regional network with a
    national network widens to the unbounded union rather than clipping the
    national network.
    """
    if not policies:
        return DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    if len(policies) == 1:
        return policies[0]
    if all(policy.service_area_states for policy in policies):
        states = frozenset().union(*(policy.service_area_states for policy in policies))
    else:
        states = frozenset()
    if all(policy.corroboration_payer_keys for policy in policies):
        payers = frozenset().union(*(policy.corroboration_payer_keys for policy in policies))
    else:
        payers = frozenset()
    bands = [policy.relative_score_band for policy in policies]
    relative_band = max(bands) if all(band > 0 for band in bands) else 0
    return ProviderOnlyLocationPolicy(
        service_area_states=states,
        corroboration_payer_keys=payers,
        moved_provider_guard=all(policy.moved_provider_guard for policy in policies),
        relative_score_band=relative_band,
        collapse_by_premise=all(policy.collapse_by_premise for policy in policies),
    )


def normalized_address_state(address: Mapping[str, Any]) -> str | None:
    """Return clean 2-letter US state code preferring ``state_code`` over raw ``state_name``."""
    for field_name in ("state_code", "state_name"):
        raw = address.get(field_name)
        if not isinstance(raw, str):
            continue
        cleaned = raw.strip().upper()
        if _STATE_CODE_RE.fullmatch(cleaned):
            return cleaned
    return None


def _parse_payer_logits(raw_logits: Any) -> Mapping[str, Any] | None:
    if isinstance(raw_logits, Mapping):
        return raw_logits
    if isinstance(raw_logits, str) and raw_logits.strip():
        try:
            decoded = json.loads(raw_logits)
        except ValueError:
            return None
        return decoded if isinstance(decoded, Mapping) else None
    return None


def has_payer_corroboration(address: Mapping[str, Any], payer_keys: AbstractSet[str]) -> bool:
    """Return True when ``address`` carries positive corroboration from any payer in ``payer_keys``."""
    if not payer_keys:
        return False
    logits = _parse_payer_logits(address.get("payer_positive_logits"))
    if not logits:
        return False
    for payer_key in payer_keys:
        val = logits.get(payer_key)
        if val is True:
            return True
        if isinstance(val, (int, float)) and not isinstance(val, bool) and float(val) > 0.0:
            return True
    return False


def _premise_collapse_key(address: Mapping[str, Any], index: int) -> tuple[str, str]:
    if address.get("_address_site_key_status") != "conflicting":
        site_keys = _address_site_keys(address)
        if len(site_keys) == 1:
            canonical_site = fast_canonical_uuid(site_keys[0])
            if canonical_site:
                return ("premise", canonical_site)
    canonical_addr = fast_canonical_uuid(address.get("address_key"))
    if canonical_addr:
        return ("address", canonical_addr)
    return ("row", str(index))


def collapse_po_addresses_by_premise(
    addresses: Sequence[dict[str, Any]],
    *,
    npi: int | None = None,
) -> list[dict[str, Any]]:
    """Collapse ranked provider-only address rows to one top-ranked representative per premise.

    Rate-file rosters provide NPI-level membership without suite granularity. Grouping
    ranked variants by ``premise_key`` keeps the highest-ranked representative while
    tracking all collapsed ``address_key``s and row identities via
    ``merge_ordered_collapsed_members`` so hydration and fail-closed PO metadata checks
    verify every merged office alias.
    """
    if len(addresses) <= 1:
        return list(addresses)
    members_by_premise: dict[tuple[str, str], list[tuple[dict[str, Any], str]]] = {}
    ordered_premise_keys: list[tuple[str, str]] = []
    for index, address_row in enumerate(addresses):
        premise_group_key = _premise_collapse_key(address_row, index)
        addr_key = fast_canonical_uuid(address_row.get("address_key")) or ""
        if premise_group_key not in members_by_premise:
            members_by_premise[premise_group_key] = []
            ordered_premise_keys.append(premise_group_key)
        members_by_premise[premise_group_key].append((address_row, addr_key))

    collapsed_rows: list[dict[str, Any]] = []
    for premise_group_key in ordered_premise_keys:
        member_pairs = members_by_premise[premise_group_key]
        if len(member_pairs) == 1:
            collapsed_rows.append(member_pairs[0][0])
            continue
        valid_member_pairs = [(member_row, member_key) for member_row, member_key in member_pairs if member_key]
        if len(valid_member_pairs) <= 1:
            collapsed_rows.append(member_pairs[0][0])
            continue
        merged_address, _merged_keys = merge_ordered_collapsed_members(valid_member_pairs, default_npi=npi)
        collapsed_rows.append(merged_address)
    return collapsed_rows


def _apply_relative_score_band(
    addresses: Sequence[dict[str, Any]],
    *,
    min_score: int,
    band: int,
) -> list[dict[str, Any]]:
    if not addresses or band <= 0 or min_score <= 0:
        return list(addresses)
    scored_pairs = [(address_row, extract_address_score(address_row)) for address_row in addresses]
    numeric_scores = [score for _, score in scored_pairs if score is not None]
    if not numeric_scores:
        return list(addresses)
    cutoff = max(int(min_score), max(numeric_scores) - int(band))
    return [address_row for address_row, score in scored_pairs if score is not None and score >= cutoff]


def _qualify_physical_po_rows(
    physical_rows: list[dict[str, Any]],
    *,
    pre_score_fallback_rows: Sequence[dict[str, Any]] | None,
    policy: ProviderOnlyLocationPolicy,
    min_score: int,
    score_explicit: bool,
    npi: int | None,
    allow_premise_collapse: bool,
) -> list[dict[str, Any]]:
    # Rule 2: Same-payer FHIR corroboration + moved-provider guard (physical rows only).
    if policy.corroboration_payer_keys:
        payer_matched_rows = [
            address_row
            for address_row in physical_rows
            if has_payer_corroboration(address_row, policy.corroboration_payer_keys)
        ]
        if payer_matched_rows:
            physical_rows = payer_matched_rows
        elif policy.moved_provider_guard and pre_score_fallback_rows:
            has_payer_on_any_row = any(
                not address_row.get("is_telehealth_only")
                and has_payer_corroboration(address_row, policy.corroboration_payer_keys)
                for address_row in pre_score_fallback_rows
            )
            if has_payer_on_any_row:
                return []

    # Rule 4: Relative-to-best score band in default (non-explicit) score mode.
    if not score_explicit and min_score > 0 and policy.relative_score_band > 0:
        physical_rows = _apply_relative_score_band(physical_rows, min_score=min_score, band=policy.relative_score_band)
        if not physical_rows:
            return []

    # Rule 5: Premise-level collapse removing same-building duplicate variants.
    if allow_premise_collapse and policy.collapse_by_premise:
        physical_rows = collapse_po_addresses_by_premise(physical_rows, npi=npi)
    return physical_rows


def _qualify_po_fallback_subset(
    fallback_rows: Sequence[dict[str, Any]],
    *,
    pre_score_fallback_rows: Sequence[dict[str, Any]] | None,
    policy: ProviderOnlyLocationPolicy,
    min_score: int,
    score_explicit: bool,
    npi: int | None,
    allow_premise_collapse: bool,
) -> list[dict[str, Any]]:
    qualified_rows = list(fallback_rows)
    if not qualified_rows:
        return []

    # Rule 1: Hard regional service-area state gate (no out-of-region fallback).
    if policy.service_area_states:
        qualified_rows = [
            address_row
            for address_row in qualified_rows
            if normalized_address_state(address_row) in policy.service_area_states
        ]
        if not qualified_rows:
            return []

    physical_rows = [address_row for address_row in qualified_rows if not address_row.get("is_telehealth_only")]
    telehealth_rows = [address_row for address_row in qualified_rows if address_row.get("is_telehealth_only")]
    if not physical_rows:
        return telehealth_rows

    qualified_physical = _qualify_physical_po_rows(
        physical_rows,
        pre_score_fallback_rows=pre_score_fallback_rows,
        policy=policy,
        min_score=min_score,
        score_explicit=score_explicit,
        npi=npi,
        allow_premise_collapse=allow_premise_collapse,
    )
    return [*qualified_physical, *telehealth_rows]


def qualify_provider_only_addresses(
    addresses: Sequence[dict[str, Any]],
    *,
    pre_score_addresses: Sequence[dict[str, Any]] | None = None,
    policy: ProviderOnlyLocationPolicy | None = None,
    is_pure_provider_only: bool = True,
    min_score: int = 45,
    score_explicit: bool = False,
    npi: int | None = None,
    allow_premise_collapse: bool = True,
) -> list[dict[str, Any]]:
    """Qualify ranked address rows for a provider-only or combined canonical network scope.

    Explicit ``min_address_score=0`` bypasses location qualification to preserve
    raw unfiltered reads. In combined (office + provider-only) scopes, explicit
    office rows are preserved untouched and only tagged provider-only fallback rows
    are qualified.
    """
    if not addresses:
        return []
    if score_explicit and int(min_score) == 0:
        return list(addresses)
    active_policy = policy or DEFAULT_PROVIDER_ONLY_LOCATION_POLICY
    if is_pure_provider_only:
        return _qualify_po_fallback_subset(
            addresses,
            pre_score_fallback_rows=pre_score_addresses,
            policy=active_policy,
            min_score=min_score,
            score_explicit=score_explicit,
            npi=npi,
            allow_premise_collapse=allow_premise_collapse,
        )

    explicit_office_rows = [address_row for address_row in addresses if not address_row.get(PO_FALLBACK_ROW_FLAG)]
    po_fallback_rows = [address_row for address_row in addresses if address_row.get(PO_FALLBACK_ROW_FLAG)]
    if not po_fallback_rows:
        return explicit_office_rows
    pre_score_po_rows = (
        [address_row for address_row in pre_score_addresses if address_row.get(PO_FALLBACK_ROW_FLAG)]
        if pre_score_addresses is not None
        else None
    )
    qualified_po_rows = _qualify_po_fallback_subset(
        po_fallback_rows,
        pre_score_fallback_rows=pre_score_po_rows,
        policy=active_policy,
        min_score=min_score,
        score_explicit=score_explicit,
        npi=npi,
        allow_premise_collapse=allow_premise_collapse,
    )
    return [*explicit_office_rows, *qualified_po_rows]


def service_area_state_sql(
    alias: str,
    *,
    has_state_code: bool = False,
    param_name: str = "_po_service_area_states",
) -> str:
    """Return a SQL predicate restricting ``alias`` to the bound PO service-area states."""
    if has_state_code:
        return (
            f"COALESCE(NULLIF(UPPER(BTRIM({alias}.state_code)), ''), "
            f"NULLIF(UPPER(BTRIM({alias}.state_name)), '')) = ANY(CAST(:{param_name} AS text[]))"
        )
    return f"{alias}.state_name = ANY(CAST(:{param_name} AS text[]))"


_EARTH_RADIUS_MILES = 3958.7613
_GEO_BBOX_PAD_DEGREES = 0.5
_GEO_DISJOINT_MARGIN_MILES = 50.0
_MAX_GEO_SHORTCIRCUIT_RADIUS_MILES = 2000.0

# Exact US Census WGS84 (min_lat, max_lat, min_lon, max_lon) bounds for CONUS, DC, HI, PR, VI.
# AK and Pacific territories spanning the antimeridian are intentionally omitted so they never short-circuit.
US_STATE_BBOX_BY_CODE: Mapping[str, tuple[float, float, float, float]] = {
    "AL": (30.14, 35.01, -88.48, -84.88),
    "AR": (33.00, 36.50, -94.62, -89.64),
    "AZ": (31.33, 37.01, -114.82, -109.04),
    "CA": (32.53, 42.01, -124.48, -114.13),
    "CO": (36.99, 41.01, -109.06, -102.04),
    "CT": (40.95, 42.05, -73.73, -71.78),
    "DC": (38.79, 39.00, -77.12, -76.90),
    "DE": (38.45, 39.84, -75.79, -75.04),
    "FL": (24.39, 31.01, -87.64, -79.97),
    "GA": (30.35, 35.01, -85.61, -80.75),
    "HI": (18.91, 22.24, -160.25, -154.80),
    "IA": (40.37, 43.51, -96.64, -90.14),
    "ID": (41.98, 49.01, -117.25, -111.04),
    "IL": (36.97, 42.51, -91.52, -87.01),
    "IN": (37.77, 41.77, -88.10, -84.78),
    "KS": (36.99, 40.01, -102.06, -94.58),
    "KY": (36.49, 39.15, -89.58, -81.96),
    "LA": (28.92, 33.02, -94.05, -88.75),
    "MA": (41.18, 42.89, -73.51, -69.85),
    "MD": (37.88, 39.73, -79.49, -74.98),
    "ME": (42.97, 47.46, -71.09, -66.94),
    "MI": (41.69, 48.31, -90.42, -82.12),
    "MN": (43.49, 49.39, -97.24, -89.48),
    "MO": (35.99, 40.62, -95.78, -89.09),
    "MS": (30.14, 35.01, -91.66, -88.09),
    "MT": (44.35, 49.01, -116.05, -104.03),
    "NC": (33.75, 36.59, -84.33, -75.40),
    "ND": (45.93, 49.01, -104.05, -96.55),
    "NE": (39.99, 43.01, -104.06, -95.30),
    "NH": (42.69, 45.31, -72.56, -70.61),
    "NJ": (38.78, 41.36, -75.57, -73.89),
    "NM": (31.33, 37.01, -109.05, -103.00),
    "NV": (35.00, 42.01, -120.01, -114.03),
    "NY": (40.47, 45.02, -79.77, -71.77),
    "OH": (38.40, 42.33, -84.83, -80.51),
    "OK": (33.61, 37.01, -103.01, -94.43),
    "OR": (41.99, 46.30, -124.71, -116.46),
    "PA": (39.71, 42.52, -80.52, -74.68),
    "PR": (17.88, 18.52, -67.95, -65.22),
    "RI": (41.14, 42.02, -71.91, -71.12),
    "SC": (32.03, 35.22, -83.36, -78.49),
    "SD": (42.47, 45.95, -104.06, -96.43),
    "TN": (34.98, 36.68, -90.32, -81.64),
    "TX": (25.83, 36.51, -106.65, -93.50),
    "UT": (36.99, 42.01, -114.06, -109.04),
    "VA": (36.54, 39.47, -83.68, -75.16),
    "VI": (17.67, 18.42, -65.10, -64.56),
    "VT": (42.72, 45.02, -73.44, -71.46),
    "WA": (45.54, 49.01, -124.85, -116.91),
    "WI": (42.49, 47.31, -92.89, -86.24),
    "WV": (37.20, 40.64, -82.65, -77.71),
    "WY": (40.99, 45.01, -111.06, -104.05),
}


def _haversine_miles(lat_a: float, lon_a: float, lat_b: float, lon_b: float) -> float:
    lat_a_rad, lat_b_rad = math.radians(lat_a), math.radians(lat_b)
    delta_lat = math.radians(lat_b - lat_a)
    delta_lon = math.radians(lon_b - lon_a)
    half_chord = (
        math.sin(delta_lat / 2.0) ** 2 + math.cos(lat_a_rad) * math.cos(lat_b_rad) * math.sin(delta_lon / 2.0) ** 2
    )
    return 2.0 * _EARTH_RADIUS_MILES * math.asin(min(1.0, math.sqrt(half_chord)))


def is_geo_query_outside_service_area(
    service_area_states: AbstractSet[str],
    *,
    lat: float | None = None,
    lon: float | None = None,
    radius_miles: float | None = None,
    state_filter: str | None = None,
) -> bool:
    """Return True only when a geo query is provably disjoint from every state in ``service_area_states``."""
    if not service_area_states:
        return False
    if state_filter:
        normalized_filter = normalized_address_state({"state_code": state_filter, "state_name": state_filter})
        if normalized_filter and normalized_filter not in service_area_states:
            return True
    if lat is None or lon is None or radius_miles is None:
        return False
    if not (math.isfinite(lat) and math.isfinite(lon) and math.isfinite(radius_miles)):
        return False
    if radius_miles < 0.0 or radius_miles >= _MAX_GEO_SHORTCIRCUIT_RADIUS_MILES:
        return False
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return False
    if any(state_code not in US_STATE_BBOX_BY_CODE for state_code in service_area_states):
        return False
    threshold_miles = float(radius_miles) + _GEO_DISJOINT_MARGIN_MILES
    for state_code in service_area_states:
        min_lat, max_lat, min_lon, max_lon = US_STATE_BBOX_BY_CODE[state_code]
        clamped_lat = min(
            max(lat, max(-90.0, min_lat - _GEO_BBOX_PAD_DEGREES)), min(90.0, max_lat + _GEO_BBOX_PAD_DEGREES)
        )
        clamped_lon = min(max(lon, min_lon - _GEO_BBOX_PAD_DEGREES), max_lon + _GEO_BBOX_PAD_DEGREES)
        if _haversine_miles(lat, lon, clamped_lat, clamped_lon) <= threshold_miles:
            return False
    return True
