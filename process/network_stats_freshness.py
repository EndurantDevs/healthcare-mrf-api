# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Per-network dataset import and upstream update-check freshness timestamps."""

from __future__ import annotations

import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from db.plan_release_storage import storage_identifier, storage_relation
from db.registry_schema import registry_schema

NETWORK_STATS_FRESHNESS_HEADER = "x-network-stats-freshness"
_SAFE_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}\Z")


@dataclass(frozen=True)
class FreshnessReadScope:
    """Snapshot coordinates used to resolve per-network freshness timestamps."""

    manifest: Any = None
    control_schema: str | None = None
    fhir_catalog_schema: str | None = None
    metadata_generation: str | None = None
    is_historical_pin: bool = False
    populated_network_ids: frozenset[int] = frozenset()


def is_stats_freshness_requested(request: Any) -> bool:
    """Return whether the caller negotiated freshness fields via X-Network-Stats-Freshness: 1."""
    headers_obj = getattr(request, "headers", None)
    if headers_obj is None:
        return False
    raw_header = headers_obj.get(NETWORK_STATS_FRESHNESS_HEADER) or headers_obj.get("X-Network-Stats-Freshness")
    return str(raw_header or "").strip() == "1"


def empty_network_stats_freshness() -> dict[str, str | None]:
    """Return null freshness fields when no source dataset timestamps are available."""
    return {"last_updated_at": None, "last_update_check_at": None}


def parse_freshness_utc_instant(raw_timestamp: Any) -> datetime | None:
    """Parse a strict canonical UTC Z ISO-8601 timestamp, returning None when invalid."""
    if type(raw_timestamp) is not str or not raw_timestamp.endswith("Z") or len(raw_timestamp) > 40:
        return None
    try:
        parsed_dt = datetime.fromisoformat(raw_timestamp[:-1] + "+00:00")
    except ValueError:
        return None
    offset = parsed_dt.utcoffset()
    if offset is None or offset.total_seconds() != 0:
        return None
    return parsed_dt.astimezone(timezone.utc)


def is_valid_freshness_pair(summary_by_field: dict[str, Any]) -> bool:
    """Validate last_updated_at and last_update_check_at on a summary document."""
    raw_updated = summary_by_field.get("last_updated_at")
    raw_checked = summary_by_field.get("last_update_check_at")
    updated_dt = None if raw_updated is None else parse_freshness_utc_instant(raw_updated)
    checked_dt = None if raw_checked is None else parse_freshness_utc_instant(raw_checked)
    if (raw_updated is not None and updated_dt is None) or (raw_checked is not None and checked_dt is None):
        return False
    if updated_dt is not None and checked_dt is not None and checked_dt < updated_dt:
        return False
    return True


def _utc_dt(raw_value: Any) -> datetime | None:
    if isinstance(raw_value, datetime):
        return (
            raw_value.replace(tzinfo=timezone.utc) if raw_value.tzinfo is None else raw_value.astimezone(timezone.utc)
        )
    if isinstance(raw_value, str):
        return parse_freshness_utc_instant(raw_value.strip())
    return None


def _format_utc(instant: datetime | None) -> str | None:
    if instant is None:
        return None
    return instant.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


async def _can_select_relation(connection: Any, schema_name: str, table_name: str) -> bool:
    if not _SAFE_IDENT_RE.fullmatch(schema_name) or not _SAFE_IDENT_RE.fullmatch(table_name):
        return False
    qualified = storage_relation(schema_name, table_name)
    can_read = await connection.fetchval(
        "SELECT to_regnamespace($1) IS NOT NULL "
        "AND has_schema_privilege($1, 'USAGE') "
        "AND to_regclass($2) IS NOT NULL "
        "AND has_table_privilege($2, 'SELECT')",
        schema_name,
        qualified,
    )
    return can_read is True


async def _resolve_catalog_coordinates(
    connection: Any,
    scope: FreshnessReadScope,
    effective_control_schema: str,
) -> tuple[str | None, str | None, datetime | None]:
    manifest_published_dt: datetime | None = None
    if scope.manifest is not None and await _can_select_relation(
        connection, effective_control_schema, "network_serving_manifest"
    ):
        manifest_rel = storage_relation(effective_control_schema, "network_serving_manifest")
        raw_manifest_pub = await connection.fetchval(
            f"SELECT created_at FROM ONLY {manifest_rel} WHERE generation_id = $1",
            scope.manifest.generation_id,
        )
        manifest_published_dt = _utc_dt(raw_manifest_pub)
    if scope.fhir_catalog_schema and scope.metadata_generation:
        return scope.fhir_catalog_schema, scope.metadata_generation, manifest_published_dt
    source_gens_by_key = getattr(scope.manifest, "source_generations", None) or {}
    fhir_gen = source_gens_by_key.get("fhir_catalog")
    if not isinstance(fhir_gen, str) or not fhir_gen:
        return None, None, manifest_published_dt
    if not await _can_select_relation(connection, effective_control_schema, "registry_fhir_catalog_snapshot"):
        return None, None, manifest_published_dt
    snap_rel = storage_relation(effective_control_schema, "registry_fhir_catalog_snapshot")
    snap_record = await connection.fetchrow(
        f"SELECT schema_name, published_at FROM ONLY {snap_rel} WHERE metadata_generation = $1",
        fhir_gen,
    )
    if snap_record is None:
        return None, None, manifest_published_dt
    snap_schema = str(snap_record["schema_name"] or "")
    if not _SAFE_IDENT_RE.fullmatch(snap_schema):
        return None, None, manifest_published_dt
    if manifest_published_dt is None:
        manifest_published_dt = _utc_dt(snap_record["published_at"])
    return snap_schema, fhir_gen, manifest_published_dt


def _collect_binding_rows(
    binding_records: Any,
) -> tuple[dict[int, tuple[str, ...]], dict[int, datetime]]:
    sources_by_network: dict[int, tuple[str, ...]] = {}
    accepted_by_network: dict[int, datetime] = {}
    for binding_rec in binding_records:
        net_id = int(binding_rec["network_id"])
        raw_sources = binding_rec["source_ids"] or ()
        cleaned_sources = tuple(sorted({str(src_id) for src_id in raw_sources if isinstance(src_id, str) and src_id}))
        sources_by_network[net_id] = cleaned_sources
        accepted_dt = _utc_dt(binding_rec["max_accepted_at"])
        if accepted_dt is not None:
            accepted_by_network[net_id] = accepted_dt
    return sources_by_network, accepted_by_network


async def _try_fetch_effective_binding_sources(
    connection: Any,
    scope: FreshnessReadScope,
    effective_control_schema: str,
    network_ids: tuple[int, ...],
) -> tuple[dict[int, tuple[str, ...]], dict[int, datetime]] | None:
    from process.registry_effective_network_catalog import effective_catalog_bindings_sql

    if (
        scope.manifest is None
        or not hasattr(connection, "is_in_transaction")
        or not connection.is_in_transaction()
        or not await _can_select_relation(connection, effective_control_schema, "registry_approved_record")
        or not await _can_select_relation(connection, effective_control_schema, "registry_fhir_catalog_snapshot")
    ):
        return None
    try:
        bindings_sql = await effective_catalog_bindings_sql(
            connection, scope.manifest, effective_control_schema, selected_networks="$1::integer[]"
        )
    except Exception:
        return None
    if not bindings_sql:
        return None
    binding_records = await connection.fetch(
        "SELECT (record_json->>'network_id')::integer AS network_id, "
        "array_agg(DISTINCT (record_json->>'source_id')) FILTER ("
        "WHERE jsonb_typeof(record_json->'source_id') = 'string'"
        ") AS source_ids, "
        "max((record_json->>'accepted_at')::timestamptz) FILTER ("
        "WHERE jsonb_typeof(record_json->'accepted_at') = 'string'"
        ") AS max_accepted_at "
        f"FROM {bindings_sql} effective "
        "WHERE record_kind = 'network_binding' "
        "AND coalesce((record_json->>'archived')::boolean, false) = false "
        "AND (record_json->>'network_id')::integer = ANY($1::integer[]) "
        "GROUP BY (record_json->>'network_id')::integer",
        list(network_ids),
    )
    return _collect_binding_rows(binding_records)


async def _fetch_network_binding_sources(
    connection: Any,
    fhir_schema: str | None,
    metadata_generation: str | None,
    network_ids: tuple[int, ...],
    *,
    scope: FreshnessReadScope | None = None,
    effective_control_schema: str | None = None,
) -> tuple[dict[int, tuple[str, ...]], dict[int, datetime]]:
    if scope is not None and effective_control_schema is not None:
        effective_pair = await _try_fetch_effective_binding_sources(
            connection, scope, effective_control_schema, network_ids
        )
        if effective_pair is not None:
            return effective_pair
    if not fhir_schema or not metadata_generation:
        return {}, {}
    if not await _can_select_relation(connection, fhir_schema, "registry_fhir_catalog_binding"):
        return {}, {}
    binding_rel = f"{storage_identifier(fhir_schema)}.{storage_identifier('registry_fhir_catalog_binding')}"
    binding_records = await connection.fetch(
        f"SELECT network_id, array_agg(DISTINCT source_id) AS source_ids, "
        "max((document_json->>'accepted_at')::timestamptz) FILTER ("
        "WHERE jsonb_typeof(document_json->'accepted_at') = 'string'"
        ") AS max_accepted_at "
        f"FROM ONLY {binding_rel} "
        "WHERE metadata_generation = $1 AND network_id = ANY($2::integer[]) "
        "GROUP BY network_id",
        metadata_generation,
        list(network_ids),
    )
    return _collect_binding_rows(binding_records)


@asynccontextmanager
async def _row_security_enabled(connection: Any) -> AsyncIterator[None]:
    """Re-enable transaction-local row_security while reading RLS-managed metadata tables."""
    if not hasattr(connection, "execute") or (
        hasattr(connection, "is_in_transaction") and not connection.is_in_transaction()
    ):
        yield
        return
    raw_setting = await connection.fetchval("SHOW row_security")
    if not isinstance(raw_setting, str) or raw_setting.strip().lower() != "off":
        yield
        return
    await connection.execute("SET LOCAL row_security = on")
    is_completed = False
    try:
        yield
        is_completed = True
    finally:
        if is_completed:
            await connection.execute("SET LOCAL row_security = off")
        else:
            with suppress(Exception):
                await connection.execute("SET LOCAL row_security = off")


async def _fetch_live_source_freshness(
    connection: Any,
    source_ids: list[str],
) -> tuple[dict[str, datetime], dict[str, datetime]]:
    probed_by_source: dict[str, datetime] = {}
    published_by_source: dict[str, datetime] = {}
    if not source_ids:
        return probed_by_source, published_by_source
    mrf_schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf").strip() or "mrf"
    if not await _can_select_relation(connection, mrf_schema, "provider_directory_source"):
        return probed_by_source, published_by_source
    source_rel = storage_relation(mrf_schema, "provider_directory_source")
    async with _row_security_enabled(connection):
        source_records = await connection.fetch(
            "SELECT source_row.source_id, source_row.endpoint_id, "
            "nullif(to_jsonb(source_row)->>'last_probed_at', '')::timestamp AS last_probed_at "
            f"FROM {source_rel} AS source_row WHERE source_row.source_id = ANY($1::text[])",
            source_ids,
        )
        endpoint_by_source: dict[str, str] = {}
        for src_rec in source_records:
            src_id = str(src_rec["source_id"])
            probed_dt = _utc_dt(src_rec["last_probed_at"])
            if probed_dt is not None:
                probed_by_source[src_id] = probed_dt
            ep_id = src_rec["endpoint_id"]
            if isinstance(ep_id, str) and ep_id:
                endpoint_by_source[src_id] = ep_id
        endpoint_pub_by_id = await _fetch_live_endpoint_published_at(
            connection, mrf_schema, sorted(set(endpoint_by_source.values()))
        )
    for src_id, ep_id in endpoint_by_source.items():
        if ep_id in endpoint_pub_by_id:
            published_by_source[src_id] = endpoint_pub_by_id[ep_id]
    return probed_by_source, published_by_source


async def _fetch_live_endpoint_published_at(
    connection: Any,
    mrf_schema: str,
    endpoint_ids: list[str],
) -> dict[str, datetime]:
    published_by_endpoint: dict[str, datetime] = {}
    if not endpoint_ids:
        return published_by_endpoint
    if await _can_select_relation(connection, mrf_schema, "provider_directory_endpoint_dataset"):
        ds_rel = storage_relation(mrf_schema, "provider_directory_endpoint_dataset")
        ds_records = await connection.fetch(
            f"SELECT endpoint_id, max(published_at) AS max_pub FROM {ds_rel} "
            "WHERE endpoint_id = ANY($1::text[]) AND status = 'published' AND is_current = true "
            "GROUP BY endpoint_id",
            endpoint_ids,
        )
        for ds_rec in ds_records:
            pub_dt = _utc_dt(ds_rec["max_pub"])
            if pub_dt is not None:
                published_by_endpoint[str(ds_rec["endpoint_id"])] = pub_dt
    if await _can_select_relation(connection, "provider_directory_editions", "current_edition"):
        ptr_rel = storage_relation("provider_directory_editions", "current_edition")
        ptr_records = await connection.fetch(
            f"SELECT endpoint_id, dataset_id, schema_name FROM {ptr_rel} "
            "WHERE catalog_schema = $1 AND endpoint_id = ANY($2::text[])",
            mrf_schema,
            endpoint_ids,
        )
        for ptr_rec in ptr_records:
            ed_schema = str(ptr_rec["schema_name"] or "")
            if not await _can_select_relation(connection, ed_schema, "provider_directory_endpoint_dataset"):
                continue
            hdr_rel = storage_relation(ed_schema, "provider_directory_endpoint_dataset")
            raw_pub = await connection.fetchval(
                f"SELECT published_at FROM {hdr_rel} WHERE dataset_id = $1 AND status = 'published'",
                ptr_rec["dataset_id"],
            )
            pub_dt = _utc_dt(raw_pub)
            ep_id = str(ptr_rec["endpoint_id"])
            if pub_dt is not None:
                published_by_endpoint[ep_id] = pub_dt
    return published_by_endpoint


async def resolve_network_stats_freshness(
    connection: Any,
    network_ids: tuple[int, ...],
    scope: FreshnessReadScope,
) -> dict[int, dict[str, str | None]]:
    """Resolve last_updated_at and last_update_check_at for each requested network_id."""
    if not network_ids or not hasattr(connection, "fetchval") or not hasattr(connection, "fetch"):
        return {net_id: empty_network_stats_freshness() for net_id in network_ids}
    effective_control = scope.control_schema or registry_schema()
    fhir_schema, metadata_gen, manifest_pub_dt = await _resolve_catalog_coordinates(
        connection, scope, effective_control
    )
    sources_by_net, accepted_by_net = await _fetch_network_binding_sources(
        connection,
        fhir_schema,
        metadata_gen,
        network_ids,
        scope=scope,
        effective_control_schema=effective_control,
    )
    all_source_ids = sorted({src_id for src_tuple in sources_by_net.values() for src_id in src_tuple})
    probed_by_src, pub_by_src = (
        ({}, {}) if scope.is_historical_pin else await _fetch_live_source_freshness(connection, all_source_ids)
    )
    freshness_by_network: dict[int, dict[str, str | None]] = {}
    for net_id in network_ids:
        bound_sources = sources_by_net.get(net_id, ())
        updated_candidates = [
            cand_dt
            for cand_dt in (
                accepted_by_net.get(net_id),
                *(pub_by_src.get(src_id) for src_id in bound_sources),
            )
            if cand_dt is not None
        ]
        if not updated_candidates and net_id in scope.populated_network_ids and manifest_pub_dt is not None:
            updated_candidates.append(manifest_pub_dt)
        updated_dt = max(updated_candidates) if updated_candidates else None
        check_candidates = [
            cand_dt
            for cand_dt in (
                updated_dt,
                *(probed_by_src.get(src_id) for src_id in bound_sources),
            )
            if cand_dt is not None
        ]
        check_dt = max(check_candidates) if check_candidates else None
        freshness_by_network[net_id] = {
            "last_updated_at": _format_utc(updated_dt),
            "last_update_check_at": _format_utc(check_dt),
        }
    return freshness_by_network
