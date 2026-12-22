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

    # Rule 2: Same-payer FHIR corroboration + moved-provider guard.
    if policy.corroboration_payer_keys:
        payer_matched_rows = [
            address_row
            for address_row in qualified_rows
            if has_payer_corroboration(address_row, policy.corroboration_payer_keys)
        ]
        if payer_matched_rows:
            qualified_rows = payer_matched_rows
        elif policy.moved_provider_guard and pre_score_fallback_rows:
            has_payer_on_any_row = any(
                has_payer_corroboration(address_row, policy.corroboration_payer_keys)
                for address_row in pre_score_fallback_rows
            )
            if has_payer_on_any_row:
                return []

    # Rule 4: Relative-to-best score band in default (non-explicit) score mode.
    if not score_explicit and min_score > 0 and policy.relative_score_band > 0:
        qualified_rows = _apply_relative_score_band(
            qualified_rows, min_score=min_score, band=policy.relative_score_band
        )
        if not qualified_rows:
            return []

    # Rule 5: Premise-level collapse removing same-building duplicate variants.
    if allow_premise_collapse and policy.collapse_by_premise:
        qualified_rows = collapse_po_addresses_by_premise(qualified_rows, npi=npi)
    return qualified_rows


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
