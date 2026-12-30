# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Admission and reference policy for targeted source snapshot control."""

from __future__ import annotations

import json
from typing import Any

from process.ptg_parts.snapshot_cleanup import (
    _is_ptg2_snapshot_in_flight,
    is_shared_snapshot_control_manifest,
)

SUPPORTED_SHARED_SNAPSHOT_CONTROL_MESSAGE = (
    "only postgres_binary_v3/shared_blocks_v3 or postgres_binary_v3/shared_blocks_v4 snapshots"
)
ALLOWED_EXPECTED_GENERATIONS = frozenset({"shared_blocks_v3", "shared_blocks_v4"})


def normalize_expected_generation(expected_generation: str | None) -> str | None:
    """Validate an optional expected shared storage generation filter."""

    normalized = str(expected_generation or "").strip().lower() or None
    if normalized is not None and normalized not in ALLOWED_EXPECTED_GENERATIONS:
        raise ValueError(f"expected_generation must be one of {sorted(ALLOWED_EXPECTED_GENERATIONS)}")
    return normalized


def _successor_manifest_reasons(
    expected_active_v4_successor: str,
    target_source_key: str,
    successor_snapshot: dict[str, Any],
) -> list[str]:
    reasons: list[str] = []
    successor_status = str(successor_snapshot.get("status") or "").strip().lower()
    if successor_status != "published":
        reasons.append(
            f"expected_active_v4_successor ({expected_active_v4_successor}) is not published "
            f"(status: {successor_status or 'unknown'})"
        )
    successor_manifest = manifest_dict(successor_snapshot.get("manifest"))
    raw_index = successor_manifest.get("serving_index")
    successor_index = raw_index if isinstance(raw_index, dict) else {}
    successor_generation = str(successor_index.get("storage_generation") or "").strip().lower()
    successor_source_key = str(successor_index.get("source_key") or "").strip() or None
    if not is_shared_snapshot_control_manifest(successor_index) or successor_generation != "shared_blocks_v4":
        reasons.append(
            f"expected_active_v4_successor ({expected_active_v4_successor}) is not a valid shared_blocks_v4 snapshot"
        )
    if successor_source_key != target_source_key:
        reasons.append(
            f"expected_active_v4_successor ({expected_active_v4_successor}) belongs to "
            f"source_key {successor_source_key or 'unknown'}, expected {target_source_key}"
        )
    return reasons


def successor_removal_reasons(
    *,
    snapshot_id: str,
    target_source_key: str | None,
    storage_generation: str,
    expected_generation: str | None,
    expected_active_v4_successor: str | None,
    active_snapshot_id: str | None,
    successor_snapshot: dict[str, Any] | None,
) -> list[str]:
    """Validate optional generation and active V4 successor migration guards."""

    reasons: list[str] = []
    if expected_generation is not None and storage_generation != expected_generation:
        reasons.append(
            f"snapshot storage_generation ({storage_generation or 'unknown'}) "
            f"does not match expected_generation ({expected_generation})"
        )
    if expected_active_v4_successor is None:
        return reasons
    if expected_active_v4_successor == snapshot_id:
        return [*reasons, "expected_active_v4_successor must differ from snapshot_id"]
    if not target_source_key:
        return [*reasons, "expected_active_v4_successor requires a resolved source_key"]
    if active_snapshot_id != expected_active_v4_successor:
        reasons.append(
            f"current active snapshot for {target_source_key} ({active_snapshot_id or 'none'}) "
            f"does not match expected_active_v4_successor ({expected_active_v4_successor})"
        )
    if not successor_snapshot:
        return [*reasons, f"expected_active_v4_successor ({expected_active_v4_successor}) was not found"]
    reasons.extend(_successor_manifest_reasons(expected_active_v4_successor, target_source_key, successor_snapshot))
    return reasons


def manifest_dict(value: Any) -> dict[str, Any]:
    """Decode a stored manifest while treating malformed values as empty."""

    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _is_remove_blocked(snapshot_status: Any) -> bool:
    """Allow explicit cleanup of validated candidates while builds stay protected."""

    normalized_status = str(snapshot_status or "").strip().lower()
    return _is_ptg2_snapshot_in_flight(normalized_status) and normalized_status != "validated"


def strict_shared_snapshot_key(value: Any) -> int:
    """Return one exact positive manifest layout coordinate."""

    if isinstance(value, bool):
        raise ValueError("snapshot manifest is missing its shared snapshot key")
    if isinstance(value, int):
        snapshot_key = value
    elif isinstance(value, str) and value.isascii() and value.isdecimal() and not value.startswith("0"):
        snapshot_key = int(value)
    else:
        raise ValueError("snapshot manifest is missing its shared snapshot key")
    if snapshot_key <= 0:
        raise ValueError("snapshot manifest is missing its shared snapshot key")
    return snapshot_key


def snapshot_remove_reasons(
    *,
    source_key: str | None,
    manifest_source_key: str | None,
    manifest_snapshot_key: Any,
    snapshot_status: str,
    references: dict[str, list[str]],
) -> list[str]:
    """Describe every current or rollback reference that prevents removal."""

    reasons: list[str] = []
    if not source_key:
        reasons.append("requested source_key is required")
    if not manifest_source_key:
        reasons.append("snapshot manifest is missing source_key")
    elif source_key and source_key != manifest_source_key:
        reasons.append("snapshot source_key does not match requested source_key")
    try:
        strict_shared_snapshot_key(manifest_snapshot_key)
    except ValueError as exc:
        reasons.append(str(exc))
    if _is_remove_blocked(snapshot_status):
        reasons.append(f"snapshot is in-flight (status: {snapshot_status})")
    label_by_reference_name = {
        "global_slots": "current global",
        "source_keys": "current source",
        "plan_source_keys": "current plan",
        "previous_global_slots": "previous global",
        "previous_source_keys": "previous source",
        "previous_plan_source_keys": "previous plan",
        "plan_release_pins": "plan release pin",
        "plan_release_bindings": "plan release binding",
        "control_snapshot_pins": "control-plane snapshot pin",
    }
    reasons.extend(
        f"snapshot is referenced by {label} pointer"
        for reference_name, label in label_by_reference_name.items()
        if references.get(reference_name)
    )
    return reasons


def retirement_manifest_source_key(
    snapshot: dict[str, Any],
    requested_source_key: str | None,
) -> str | None:
    """Validate a snapshot's immutable identity before retiring its pointers."""

    if not snapshot:
        return None
    manifest_by_field = manifest_dict(snapshot.get("manifest"))
    serving_index_by_field = (
        manifest_by_field.get("serving_index") if isinstance(manifest_by_field.get("serving_index"), dict) else {}
    )
    manifest_source_key = str(serving_index_by_field.get("source_key") or "").strip() or None
    if not is_shared_snapshot_control_manifest(serving_index_by_field):
        raise ValueError(f"{SUPPORTED_SHARED_SNAPSHOT_CONTROL_MESSAGE} can be retired")
    snapshot_status = str(snapshot.get("status") or "").strip().lower()
    if _is_ptg2_snapshot_in_flight(snapshot_status):
        raise ValueError(f"snapshot is in-flight (status: {snapshot_status})")
    strict_shared_snapshot_key(serving_index_by_field.get("shared_snapshot_key"))
    if not requested_source_key:
        raise ValueError("requested source_key is required")
    if not manifest_source_key:
        raise ValueError("snapshot manifest is missing source_key")
    if requested_source_key != manifest_source_key:
        raise ValueError("snapshot source_key does not match requested source_key")
    return manifest_source_key
