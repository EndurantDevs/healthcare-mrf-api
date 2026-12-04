# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Threshold policy, classification, and bounded audit receipts for per-network carry-forward."""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

SUMMARY_KEY = "registry_network_preservation"
POLICY_ENV = "HLTHPRT_NETWORK_PRESERVATION_POLICY"
DEFAULT_DROP_TIERS: tuple[tuple[int, float], ...] = ((500, 0.40), (50, 0.20))
DEFAULT_MAX_CONSECUTIVE_GENERATIONS = 3
MAX_RECEIPT_DECISIONS = 256
MAX_RECEIPT_BYTES = 131_072
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_VALID_REASONS = frozenset(
    {
        "missing",
        "blank",
        "blank_offices",
        "drop_threshold",
        "office_drop_threshold",
    }
)
_RECEIPT_FIELDS = frozenset(
    {
        "component",
        "revision",
        "predecessor_generation",
        "predecessor_schema",
        "carried_network_count",
        "broken_network_count",
        "removed_office_rows",
        "carried_office_rows",
        "carried_binding_rows",
        "removed_provider_only_rows",
        "carried_provider_only_rows",
        "carried_address_rows",
        "policy",
        "decisions",
        "truncated_decisions",
    }
)


class NetworkPreservationError(ValueError):
    """Raised when preservation policy or receipt structure is invalid."""


@dataclass(frozen=True)
class NetworkPreservationPolicy:
    """Configurable thresholds and operator overrides for automatic per-network carry-forward."""

    enabled: bool = True
    min_missing_npi: int = 1
    min_blank_npi: int = 5
    min_blank_office_npi: int = 10
    drop_tiers: tuple[tuple[int, float], ...] = DEFAULT_DROP_TIERS
    office_drop_min_prev_npi: int = 50
    office_drop_min_keep_ratio: float = 0.20
    max_consecutive_generations: int | None = DEFAULT_MAX_CONSECUTIVE_GENERATIONS
    retired_network_ids: frozenset[int] = frozenset()
    accept_drop_network_ids: frozenset[int] = frozenset()
    accept_drop_source_ids: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise NetworkPreservationError("network_preservation_policy_enabled_invalid")
        for field_name in ("min_missing_npi", "min_blank_npi", "min_blank_office_npi", "office_drop_min_prev_npi"):
            limit_count = getattr(self, field_name)
            if type(limit_count) is not int or limit_count < 0:
                raise NetworkPreservationError(f"network_preservation_policy_{field_name}_invalid")
        if not isinstance(self.office_drop_min_keep_ratio, (int, float)) or not (
            0.0 <= float(self.office_drop_min_keep_ratio) <= 1.0
        ):
            raise NetworkPreservationError("network_preservation_policy_office_ratio_invalid")
        if self.max_consecutive_generations is not None and (
            type(self.max_consecutive_generations) is not int or self.max_consecutive_generations < 1
        ):
            raise NetworkPreservationError("network_preservation_policy_max_generations_invalid")
        normalized_tiers = _normalize_drop_tiers(self.drop_tiers)
        object.__setattr__(self, "drop_tiers", normalized_tiers)
        object.__setattr__(self, "office_drop_min_keep_ratio", float(self.office_drop_min_keep_ratio))

    def to_summary_dict(self) -> dict:
        """Return compact JSON-serializable summary of active threshold settings."""
        return {
            "enabled": self.enabled,
            "min_missing_npi": self.min_missing_npi,
            "min_blank_npi": self.min_blank_npi,
            "min_blank_office_npi": self.min_blank_office_npi,
            "drop_tiers": [[min_npi, ratio] for min_npi, ratio in self.drop_tiers],
            "office_drop_min_prev_npi": self.office_drop_min_prev_npi,
            "office_drop_min_keep_ratio": self.office_drop_min_keep_ratio,
            "max_consecutive_generations": self.max_consecutive_generations,
        }


@dataclass(frozen=True)
class NetworkBaselineCounts:
    """Per-network provider and office baseline counts from the previous published generation."""

    network_id: int
    total_npi_count: int
    office_npi_count: int
    provider_only_npi_count: int
    unique_location_count: int


@dataclass(frozen=True)
class NetworkCandidateCounts:
    """Per-network counts observed in the staged replacement candidate before carry-forward."""

    network_id: int
    total_npi_count: int
    office_npi_count: int
    provider_only_npi_count: int
    office_rows: int
    provider_only_rows: int
    is_in_catalog: bool = True


@dataclass(frozen=True)
class CarriedNetworkDecision:
    """Auditable carry-forward decision for one broken or missing network."""

    network_id: int
    reason: str
    prev_total_npi: int
    new_total_npi: int
    prev_office_npi: int
    new_office_npi: int
    prev_po_npi: int
    new_po_npi: int
    prev_locations: int
    origin_generation_id: int
    carried_since_generation: int
    consecutive_generations: int

    def to_dict(self) -> dict:
        """Encode decision into a flat JSON-safe mapping."""
        return {
            "network_id": self.network_id,
            "reason": self.reason,
            "prev_total_npi": self.prev_total_npi,
            "new_total_npi": self.new_total_npi,
            "prev_office_npi": self.prev_office_npi,
            "new_office_npi": self.new_office_npi,
            "prev_po_npi": self.prev_po_npi,
            "new_po_npi": self.new_po_npi,
            "prev_locations": self.prev_locations,
            "origin_generation_id": self.origin_generation_id,
            "carried_since_generation": self.carried_since_generation,
            "consecutive_generations": self.consecutive_generations,
        }


def _normalize_drop_tiers(raw_tiers: tuple[tuple[int, float], ...]) -> tuple[tuple[int, float], ...]:
    if not isinstance(raw_tiers, (tuple, list)):
        raise NetworkPreservationError("network_preservation_policy_tiers_invalid")
    parsed_tiers: list[tuple[int, float]] = []
    seen_mins: set[int] = set()
    for tier_entry in raw_tiers:
        if not isinstance(tier_entry, (tuple, list)) or len(tier_entry) != 2:
            raise NetworkPreservationError("network_preservation_policy_tiers_invalid")
        min_npi, keep_ratio = tier_entry
        if type(min_npi) is not int or min_npi < 1 or min_npi in seen_mins:
            raise NetworkPreservationError("network_preservation_policy_tiers_invalid")
        if (
            type(keep_ratio) is bool
            or not isinstance(keep_ratio, (int, float))
            or not (0.0 <= float(keep_ratio) <= 1.0)
        ):
            raise NetworkPreservationError("network_preservation_policy_tiers_invalid")
        seen_mins.add(min_npi)
        parsed_tiers.append((min_npi, float(keep_ratio)))
    parsed_tiers.sort(key=lambda tier_pair: tier_pair[0], reverse=True)
    return tuple(parsed_tiers)


def _parse_int_id_set(raw_ids, field_name: str) -> frozenset[int]:
    if raw_ids is None:
        return frozenset()
    if not isinstance(raw_ids, list) or any(type(nid) is not int or nid <= 0 for nid in raw_ids):
        raise NetworkPreservationError(f"network_preservation_policy_{field_name}_invalid")
    return frozenset(raw_ids)


def _parse_source_id_set(raw_source_ids) -> frozenset[str]:
    if raw_source_ids is None:
        return frozenset()
    if not isinstance(raw_source_ids, list) or any(
        type(sid) is not str or not sid.strip() or len(sid) > 128 for sid in raw_source_ids
    ):
        raise NetworkPreservationError("network_preservation_policy_accept_drop_source_ids_invalid")
    return frozenset(raw_source_ids)


def load_network_preservation_policy(raw_json: str | None = None) -> NetworkPreservationPolicy:
    """Parse optional JSON policy from argument or environment; default policy is active when unset."""
    encoded = os.environ.get(POLICY_ENV) if raw_json is None else raw_json
    if encoded is None or not encoded.strip():
        return NetworkPreservationPolicy()
    try:
        parsed_doc = json.loads(encoded)
    except ValueError as error:
        raise NetworkPreservationError("network_preservation_policy_json_invalid") from error
    if type(parsed_doc) is not dict:
        raise NetworkPreservationError("network_preservation_policy_json_invalid")
    allowed_keys = {
        "enabled",
        "min_missing_npi",
        "min_blank_npi",
        "min_blank_office_npi",
        "drop_tiers",
        "office_drop_min_prev_npi",
        "office_drop_min_keep_ratio",
        "max_consecutive_generations",
        "retired_network_ids",
        "accept_drop_network_ids",
        "accept_drop_source_ids",
    }
    if not set(parsed_doc) <= allowed_keys:
        raise NetworkPreservationError("network_preservation_policy_unknown_keys")
    raw_tiers = parsed_doc.get("drop_tiers", DEFAULT_DROP_TIERS)
    return NetworkPreservationPolicy(
        enabled=parsed_doc.get("enabled", True),
        min_missing_npi=parsed_doc.get("min_missing_npi", 1),
        min_blank_npi=parsed_doc.get("min_blank_npi", 5),
        min_blank_office_npi=parsed_doc.get("min_blank_office_npi", 10),
        drop_tiers=tuple((tier[0], tier[1]) for tier in raw_tiers) if isinstance(raw_tiers, list) else raw_tiers,
        office_drop_min_prev_npi=parsed_doc.get("office_drop_min_prev_npi", 50),
        office_drop_min_keep_ratio=parsed_doc.get("office_drop_min_keep_ratio", 0.20),
        max_consecutive_generations=parsed_doc.get("max_consecutive_generations", DEFAULT_MAX_CONSECUTIVE_GENERATIONS),
        retired_network_ids=_parse_int_id_set(parsed_doc.get("retired_network_ids"), "retired_network_ids"),
        accept_drop_network_ids=_parse_int_id_set(parsed_doc.get("accept_drop_network_ids"), "accept_drop_network_ids"),
        accept_drop_source_ids=_parse_source_id_set(parsed_doc.get("accept_drop_source_ids")),
    )


def _select_drop_reason(
    baseline: NetworkBaselineCounts,
    candidate: NetworkCandidateCounts,
    policy: NetworkPreservationPolicy,
) -> str | None:
    has_no_memberships = candidate.office_rows == 0 and candidate.provider_only_rows == 0
    if has_no_memberships:
        if not candidate.is_in_catalog:
            if (
                baseline.total_npi_count >= policy.min_missing_npi
                or baseline.unique_location_count >= policy.min_missing_npi
            ):
                return "missing"
            return None
        if baseline.total_npi_count >= policy.min_blank_npi:
            return "blank"
        return None
    if candidate.office_rows == 0 and baseline.office_npi_count >= policy.min_blank_office_npi:
        return "blank_offices"
    for min_prev_npi, min_keep_ratio in policy.drop_tiers:
        if baseline.total_npi_count >= min_prev_npi:
            if candidate.total_npi_count < baseline.total_npi_count * min_keep_ratio:
                return "drop_threshold"
            break
    if (
        baseline.office_npi_count >= policy.office_drop_min_prev_npi
        and candidate.office_npi_count < baseline.office_npi_count * policy.office_drop_min_keep_ratio
    ):
        return "office_drop_threshold"
    return None


def is_coarse_suspect_network(
    baseline: NetworkBaselineCounts,
    cand_office_rows: int,
    cand_po_rows: int,
    is_in_catalog: bool,
    policy: NetworkPreservationPolicy,
) -> bool:
    """Fast Stage-1 filter: return True if exact distinct-NPI verification is needed for this network."""
    if not policy.enabled:
        return False
    if cand_office_rows == 0 and cand_po_rows == 0:
        min_needed = policy.min_blank_npi if is_in_catalog else policy.min_missing_npi
        return baseline.total_npi_count >= min_needed or (
            not is_in_catalog and baseline.unique_location_count >= policy.min_missing_npi
        )
    if cand_office_rows == 0 and baseline.office_npi_count >= policy.min_blank_office_npi:
        return True
    # Use a 1.25x safety margin on coarse row counts so multi-location providers do not mask NPI drops.
    safety_margin = 1.25
    max_possible_total = cand_office_rows + cand_po_rows
    for min_prev_npi, min_keep_ratio in policy.drop_tiers:
        if baseline.total_npi_count >= min_prev_npi:
            if max_possible_total < baseline.total_npi_count * min_keep_ratio * safety_margin:
                return True
            if (
                baseline.unique_location_count >= min_prev_npi
                and cand_office_rows < baseline.unique_location_count * min_keep_ratio * safety_margin
                and cand_po_rows < baseline.total_npi_count * min_keep_ratio
            ):
                return True
            break
    if baseline.office_npi_count >= policy.office_drop_min_prev_npi:
        office_floor = max(baseline.office_npi_count, baseline.unique_location_count)
        if cand_office_rows < office_floor * policy.office_drop_min_keep_ratio * safety_margin:
            return True
    return False


def classify_network_preservation(
    baseline: NetworkBaselineCounts,
    candidate: NetworkCandidateCounts,
    policy: NetworkPreservationPolicy,
    *,
    predecessor_generation: int,
    prior_decision: Mapping | None = None,
    is_excluded: bool = False,
) -> CarriedNetworkDecision | None:
    """Decide whether one network should be copied from predecessor_generation."""
    if (
        not policy.enabled
        or is_excluded
        or baseline.network_id in policy.retired_network_ids
        or baseline.network_id in policy.accept_drop_network_ids
    ):
        return None
    prior_consecutive = int(prior_decision.get("consecutive_generations", 0)) if prior_decision else 0
    if policy.max_consecutive_generations is not None and prior_consecutive >= policy.max_consecutive_generations:
        return None
    reason = _select_drop_reason(baseline, candidate, policy)
    if reason is None:
        return None
    if prior_decision is not None:
        origin_generation = int(prior_decision.get("origin_generation_id", predecessor_generation))
        carried_since = int(prior_decision.get("carried_since_generation", predecessor_generation))
        consecutive = prior_consecutive + 1
    else:
        origin_generation = predecessor_generation
        carried_since = predecessor_generation
        consecutive = 1
    return CarriedNetworkDecision(
        network_id=baseline.network_id,
        reason=reason,
        prev_total_npi=baseline.total_npi_count,
        new_total_npi=candidate.total_npi_count,
        prev_office_npi=baseline.office_npi_count,
        new_office_npi=candidate.office_npi_count,
        prev_po_npi=baseline.provider_only_npi_count,
        new_po_npi=candidate.provider_only_npi_count,
        prev_locations=baseline.unique_location_count,
        origin_generation_id=origin_generation,
        carried_since_generation=carried_since,
        consecutive_generations=consecutive,
    )


@dataclass(frozen=True)
class NetworkPreservationCounters:
    """Exact row and network counts produced by one carry-forward execution."""

    broken_network_count: int
    removed_office_rows: int
    carried_office_rows: int
    carried_binding_rows: int
    removed_provider_only_rows: int
    carried_provider_only_rows: int
    carried_address_rows: int


def build_network_preservation_receipt(
    *,
    predecessor_generation: int,
    predecessor_schema: str,
    decisions: tuple[CarriedNetworkDecision, ...],
    counters: NetworkPreservationCounters,
    policy: NetworkPreservationPolicy,
) -> dict:
    """Build a compact, bounded JSON summary of carried networks and exact row deltas."""
    ordered_decisions = sorted(decisions, key=lambda entry: (-entry.prev_total_npi, entry.network_id))
    kept_decisions = [entry.to_dict() for entry in ordered_decisions[:MAX_RECEIPT_DECISIONS]]
    truncated_count = max(0, len(ordered_decisions) - len(kept_decisions))
    receipt_by_field = {
        "component": SUMMARY_KEY,
        "revision": 1,
        "predecessor_generation": predecessor_generation,
        "predecessor_schema": predecessor_schema,
        "carried_network_count": len(ordered_decisions),
        "broken_network_count": counters.broken_network_count,
        "removed_office_rows": counters.removed_office_rows,
        "carried_office_rows": counters.carried_office_rows,
        "carried_binding_rows": counters.carried_binding_rows,
        "removed_provider_only_rows": counters.removed_provider_only_rows,
        "carried_provider_only_rows": counters.carried_provider_only_rows,
        "carried_address_rows": counters.carried_address_rows,
        "policy": policy.to_summary_dict(),
        "decisions": kept_decisions,
        "truncated_decisions": truncated_count,
    }
    return validate_network_preservation_receipt(receipt_by_field)


def _canonical_receipt(receipt_doc: Mapping) -> str:
    return json.dumps(receipt_doc, sort_keys=True, separators=(",", ":"), allow_nan=False)


def network_preservation_sha256(receipt_doc: Mapping) -> str:
    """Compute a deterministic digest over the validated preservation summary."""
    validated = validate_network_preservation_receipt(receipt_doc)
    return hashlib.sha256(_canonical_receipt(validated).encode()).hexdigest()


def validate_network_preservation_receipt(receipt_doc) -> dict:
    """Validate the closed preservation summary stored in candidate validation_json."""
    if type(receipt_doc) is not dict or set(receipt_doc) != _RECEIPT_FIELDS:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if receipt_doc["component"] != SUMMARY_KEY or receipt_doc["revision"] != 1:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if type(receipt_doc["predecessor_generation"]) is not int or receipt_doc["predecessor_generation"] <= 0:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if type(receipt_doc["predecessor_schema"]) is not str or not receipt_doc["predecessor_schema"].strip():
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    counter_fields = (
        "carried_network_count",
        "broken_network_count",
        "removed_office_rows",
        "carried_office_rows",
        "carried_binding_rows",
        "removed_provider_only_rows",
        "carried_provider_only_rows",
        "carried_address_rows",
        "truncated_decisions",
    )
    for field_name in counter_fields:
        counter_val = receipt_doc[field_name]
        if type(counter_val) is not int or not 0 <= counter_val < 2**63:
            raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if type(receipt_doc["policy"]) is not dict or type(receipt_doc["decisions"]) is not list:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if len(receipt_doc["decisions"]) > MAX_RECEIPT_DECISIONS:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    for decision_entry in receipt_doc["decisions"]:
        if (
            type(decision_entry) is not dict
            or type(decision_entry.get("network_id")) is not int
            or decision_entry["network_id"] <= 0
            or decision_entry.get("reason") not in _VALID_REASONS
        ):
            raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    if len(_canonical_receipt(receipt_doc).encode()) > MAX_RECEIPT_BYTES:
        raise NetworkPreservationError("registry_network_preservation_receipt_too_large")
    return dict(receipt_doc)


def verify_network_preservation_receipt(candidate: Mapping) -> dict | None:
    """Read and verify paired preservation metadata on a candidate row, if present."""
    report = candidate.get("validation_json") or {}
    generations = candidate["source_generations"]
    report_map = json.loads(report) if type(report) is str else report
    generations_map = json.loads(generations) if type(generations) is str else generations
    if type(report_map) is not dict or type(generations_map) is not dict:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    has_report = SUMMARY_KEY in report_map
    has_gen = SUMMARY_KEY in generations_map
    if not has_report and not has_gen:
        return None
    if not has_report or not has_gen:
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    receipt_doc = validate_network_preservation_receipt(report_map[SUMMARY_KEY])
    recorded_sha = generations_map[SUMMARY_KEY]
    if (
        type(recorded_sha) is not str
        or _SHA256_RE.fullmatch(recorded_sha) is None
        or recorded_sha != network_preservation_sha256(receipt_doc)
    ):
        raise NetworkPreservationError("registry_network_preservation_receipt_invalid")
    return receipt_doc
