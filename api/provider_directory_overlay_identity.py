# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Logical publication identity resolution for address-serving response caches."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy import text


def _serialize_nonnegative_int(raw_value: Any, relation_name: str) -> int:
    if isinstance(raw_value, bool):
        raise RuntimeError(f"{relation_name}_identity_invalid")
    try:
        normalized = int(raw_value)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{relation_name}_identity_invalid") from exc
    if normalized < 0:
        raise RuntimeError(f"{relation_name}_identity_invalid")
    return normalized


def _format_overlay_identity(raw_generation: Any, raw_updated_at: Any) -> str:
    if raw_generation is None and raw_updated_at is None:
        return "absent"
    if raw_generation is None or not isinstance(raw_updated_at, str) or not raw_updated_at.strip():
        raise RuntimeError("provider_directory_address_overlay_identity_invalid")
    generation = _serialize_nonnegative_int(raw_generation, "provider_directory_address_overlay")
    return f"gen:{generation}:at:{raw_updated_at.strip()}"


def _format_unified_identity(
    raw_lineage: Any,
    raw_generation: Any,
    raw_origin_lineage: Any = None,
    raw_origin_generation: Any = None,
    raw_published_at: Any = None,
) -> str:
    origin_values = (raw_origin_lineage, raw_origin_generation, raw_published_at)
    has_any_origin = any(value is not None for value in origin_values)
    if raw_lineage is None and raw_generation is None:
        if has_any_origin:
            raise RuntimeError("entity_address_unified_identity_invalid")
        return "absent"
    if not isinstance(raw_lineage, str) or not raw_lineage.strip() or raw_generation is None:
        raise RuntimeError("entity_address_unified_identity_invalid")
    generation = _serialize_nonnegative_int(raw_generation, "entity_address_unified")
    local_identity = f"lin:{raw_lineage.strip()}:gen:{generation}"
    if not has_any_origin:
        return local_identity
    if (
        not isinstance(raw_origin_lineage, str)
        or not raw_origin_lineage.strip()
        or raw_origin_generation is None
        or not isinstance(raw_published_at, str)
        or not raw_published_at.strip()
    ):
        raise RuntimeError("entity_address_unified_identity_invalid")
    origin_generation = _serialize_nonnegative_int(raw_origin_generation, "entity_address_unified")
    return f"{local_identity}:orig:{raw_origin_lineage.strip()}:ogen:{origin_generation}:pub:{raw_published_at.strip()}"


async def read_address_overlay_serving_identity(
    *,
    execute_stmt: Callable[..., Awaitable[Any]],
    schema_cache_key: Callable[[str], str],
    overlay_artifact_name: str,
    overlay_available: bool | None = None,
    unified_available: bool | None = None,
    overlay_state_available: bool | None = None,
    session: Any = None,
) -> str | None:
    """Return logical publication identities for both address-serving families used by caches."""
    if overlay_state_available is False:
        return None
    overlay_state_ref = schema_cache_key("address_alias_artifact_state_v1")
    unified_state_ref = schema_cache_key("entity_address_result_generation")
    identity_result = await execute_stmt(
        text(
            "SELECT "
            "overlay_state.generation AS overlay_generation, "
            "to_char(overlay_state.updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS overlay_updated_at, "
            "unified_state.local_lineage_id::text AS unified_lineage_id, "
            "unified_state.local_generation AS unified_generation, "
            "unified_state.origin_lineage_id::text AS unified_origin_lineage_id, "
            "unified_state.origin_generation AS unified_origin_generation, "
            "to_char(unified_state.published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS unified_published_at "
            "FROM (SELECT 1) AS anchor "
            f"LEFT JOIN {overlay_state_ref} AS overlay_state ON overlay_state.artifact_name = :overlay_artifact_name "
            f"LEFT JOIN {unified_state_ref} AS unified_state ON unified_state.singleton IS TRUE;"
        ),
        session=session,
        params={"overlay_artifact_name": overlay_artifact_name},
    )
    identity_row = identity_result.first()
    if identity_row is None:
        raise RuntimeError("address_serving_identity_missing")

    overlay_identity = (
        "absent"
        if overlay_available is False
        else _format_overlay_identity(identity_row.overlay_generation, identity_row.overlay_updated_at)
    )
    if overlay_available is True and identity_row.overlay_generation is None:
        return None
    unified_identity = (
        "absent"
        if unified_available is False
        else _format_unified_identity(
            identity_row.unified_lineage_id,
            identity_row.unified_generation,
            getattr(identity_row, "unified_origin_lineage_id", None),
            getattr(identity_row, "unified_origin_generation", None),
            getattr(identity_row, "unified_published_at", None),
        )
    )
    return f"overlay:{overlay_identity}|unified:{unified_identity}"
