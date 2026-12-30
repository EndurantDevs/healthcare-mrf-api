# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Lifecycle cleanup for immutable PTG V3 shared layouts and blocks."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import os
import re
import time
from dataclasses import dataclass, replace
from typing import Any, Callable, Iterable, Sequence

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_code_dict import (
    PTG2_CODE_DICT_ALL_TABLES,
    PTG2_CODE_DICT_SNAPSHOT_TABLES,
)
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_lifecycle_lock,
    acquire_ptg2_source_lifecycle_lock,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_blocks import (
    PTG2_V3_CLEANUP_GENERATIONS,
    PTG2_V3_DENSE_LAYOUT_TABLES,
    PTG2_V3_SHARED_FORMAT_VERSION,
    PTG2_V3_SHARED_GENERATION,
    shared_block_hash,
)
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    PTG2_V4_FINALIZER_MAP_PACK_TABLE,
    PTG2_V4_FINALIZER_MAP_ROOT_TABLE,
    PTG2_V4_FINALIZER_MAP_TARGET_TABLE,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_MAP_BLOCK_KIND,
    PTG2_V4_SHARED_GENERATION,
    decode_v4_snapshot_map_pack,
    v4_layout_advisory_lock_key,
)

PTG2_V3_BLOCK_GC_GRACE_SECONDS_ENV = "HLTHPRT_PTG2_V3_BLOCK_GC_GRACE_SECONDS"

PTG2_V3_BUILDING_MAX_AGE_SECONDS_DEFAULT = 21_600
PTG2_V3_BLOCK_GC_GRACE_SECONDS_DEFAULT = 21_600
PTG2_V3_BLOCK_GC_MAX_BYTES_DEFAULT = 80 * 1024 * 1024 * 1024
PTG2_V3_LAYOUT_GC_BATCH_ROWS_DEFAULT = 400
PTG2_V3_BLOCK_GC_MAX_ROWS_DEFAULT = 1_000
PTG2_V4_GC_MAP_PACK_BATCH_ROWS = 128
PTG2_V4_ABANDONMENT_BATCH_ROWS_DEFAULT = 4_096
PTG2_V4_ABANDONMENT_TIMEOUT_SECONDS_DEFAULT = 30.0
PTG2_V4_ABANDONMENT_STATEMENT_TIMEOUT_SECONDS_DEFAULT = 5.0
PTG2_V4_ABANDONMENT_MAX_BATCH_ROWS = 65_536
PTG2_V4_ABANDONMENT_TOKEN_DOMAIN = b"PTG2V4ABANDON\x01"
PTG2_V4_GC_TABLE_NAMES = (
    "ptg2_v4_snapshot_map_root",
    "ptg2_v4_snapshot_map_pack",
)
PTG2_V4_NON_MAP_DENSE_TABLES = (
    "ptg2_v4_npi_scope",
    "ptg2_v4_provider_set_npi_prefix",
    "ptg2_v4_provider_component",
    "ptg2_v4_pattern",
)
PTG2_V4_DENSE_GRAPH_TABLES = (
    *PTG2_V4_NON_MAP_DENSE_TABLES,
    "ptg2_v4_snapshot_map_pack",
)
PTG2_V4_DENSE_FINALIZER_TABLES = (PTG2_V4_FINALIZER_MAP_TARGET_TABLE,)
PTG2_V4_DENSE_LAYOUT_TABLES = (
    *PTG2_V4_NON_MAP_DENSE_TABLES,
    *PTG2_V4_DENSE_FINALIZER_TABLES,
    "ptg2_v4_snapshot_map_pack",
)
PTG2_V4_FINALIZER_GC_TABLE_NAMES = (
    PTG2_V4_FINALIZER_MAP_ROOT_TABLE,
    PTG2_V4_FINALIZER_MAP_PACK_TABLE,
    PTG2_V4_FINALIZER_MAP_TARGET_TABLE,
)
PTG2_PROVIDER_TAX_IDENTITY_BASE_TABLE_NAMES = (
    "ptg2_provider_tax_identity_legacy_layout",
    "ptg2_provider_tax_identity_manifest",
    "ptg2_provider_tax_identity",
    "ptg2_provider_group_tax_identity",
)
PTG2_PROVIDER_TAX_IDENTITY_SOURCE_TABLE_NAMES = (
    "ptg2_provider_tax_identity_source_manifest",
    "ptg2_provider_tax_identity_source_binding",
    "ptg2_provider_group_tax_identity_source",
)
PTG2_PROVIDER_TAX_IDENTITY_TABLE_NAMES = (
    PTG2_PROVIDER_TAX_IDENTITY_BASE_TABLE_NAMES + PTG2_PROVIDER_TAX_IDENTITY_SOURCE_TABLE_NAMES
)

PTG2_V3_MIGRATION_OWNED_TABLE_NAMES = (
    "ptg2_v3_snapshot_layout",
    "ptg2_v3_layout_fingerprint",
    "ptg2_layout_build_candidate",
    "ptg2_block_build_pin",
    "ptg2_v3_snapshot_binding",
    "ptg2_v3_snapshot_scope",
    "ptg2_v3_snapshot_plan_scope",
    "ptg2_v3_snapshot_source",
    "ptg2_v3_block",
    "ptg2_v3_snapshot_block",
    "ptg2_v3_graph_owner",
    "ptg2_v3_code",
    "ptg2_v3_provider_group",
    "ptg2_v3_provider_set",
    "ptg2_v3_price_attr",
    "ptg2_v3_npi_scope",
    "ptg2_v3_audit_occurrence",
    "ptg2_v3_source_audit_witness_part",
    "ptg2_v3_source_audit_witness",
    "ptg2_v3_candidate_audit_attestation",
    "ptg2_v3_gc_candidate",
)

# Compatibility for cleanup callers and tests that predate explicit ownership.
_SHARED_TABLE_NAMES = PTG2_V3_MIGRATION_OWNED_TABLE_NAMES


@dataclass(frozen=True)
class PTG2SharedLayoutGCStats:
    logical_layout_count: int = 0
    candidate_hash_count: int = 0
    stored_bytes: int = 0
    tables_available: bool = True


class PTG2SharedLayoutAbandonmentDeferred(RuntimeError):
    """Bounded failed-layout cleanup stopped safely for a later retry."""


@dataclass(frozen=True)
class PTG2V4AbandonmentOptions:
    """Bound testable execution controls for failed V4 layout cleanup."""

    batch_rows: int | None = None
    timeout_seconds: float | None = None
    statement_timeout_seconds: float | None = None
    monotonic: Callable[[], float] = time.monotonic


@dataclass(frozen=True)
class PTG2V4AbandonmentCallbacks:
    """Bind recovery-only guards to the shared cleanup engine."""

    step_guard: Callable[[Any], Any] | None = None
    finalize: Callable[[Any, PTG2SharedLayoutGCStats], Any] | None = None


@dataclass(frozen=True)
class _OwnedV4AbandonmentContext:
    schema_name: str
    snapshot_key: int
    build_token: str
    batch_rows: int
    deadline: float
    statement_timeout_seconds: float
    monotonic: Callable[[], float]
    grace_seconds: int
    finalizer_tables_available: bool = True
    code_dict_tables_available: bool = False


@dataclass(frozen=True)
class _OwnedV4AbandonmentInventory:
    block_hashes: tuple[bytes, ...]
    stored_bytes: int
    abandonment_token: str
    build_pin_token: str | None = None
    finalizer_tables_available: bool = True
    code_dict_tables_available: bool = False


@dataclass(frozen=True)
class PTG2SharedBlockSweepPlan:
    selected_hashes: tuple[bytes, ...] = ()
    stored_bytes: int = 0
    tables_available: bool = True

    @property
    def selected_hash_count(self) -> int:
        """Return the number of block hashes selected for deletion."""

        return len(self.selected_hashes)


@dataclass(frozen=True)
class PTG2SharedGCPlan:
    layouts: PTG2SharedLayoutGCStats
    sweep: PTG2SharedBlockSweepPlan

    @property
    def logical_layout_count(self) -> int:
        """Return the number of layouts released by the layout phase."""

        return self.layouts.logical_layout_count

    @property
    def candidate_hash_count(self) -> int:
        """Return the number of block hashes queued by layout release."""

        return self.layouts.candidate_hash_count

    @property
    def stored_bytes(self) -> int:
        """Return stored bytes referenced by the released layouts."""

        return self.layouts.stored_bytes

    @property
    def selected_hashes(self) -> tuple[bytes, ...]:
        """Return block hashes selected by the sweep phase."""

        return self.sweep.selected_hashes

    @property
    def selected_hash_count(self) -> int:
        """Return the number of block hashes selected by the sweep phase."""

        return self.sweep.selected_hash_count


def _row_mapping(row: Any) -> dict[str, Any]:
    if row is None:
        return {}
    if isinstance(row, dict):
        return row
    return dict(getattr(row, "_mapping", row))


async def missing_migration_owned_tables(
    executor: Any,
    schema_name: str,
) -> tuple[str, ...]:
    """Return strict V3 tables that must have been created by Alembic."""

    table_records = await executor.all(
        """
        SELECT table_name
          FROM information_schema.tables
         WHERE table_schema = :schema_name
           AND table_name = ANY(CAST(:table_names AS text[]))
        """,
        schema_name=schema_name,
        table_names=list(PTG2_V3_MIGRATION_OWNED_TABLE_NAMES),
    )
    present_table_names = {
        str(_row_mapping(table_record).get("table_name") or "")
        for table_record in table_records
        if _row_mapping(table_record).get("table_name")
    }
    return tuple(sorted(set(PTG2_V3_MIGRATION_OWNED_TABLE_NAMES) - present_table_names))


async def require_migration_owned_tables(
    executor: Any,
    schema_name: str,
) -> None:
    """Fail before runtime DDL or cleanup when the V3 migration is absent."""

    missing = await missing_migration_owned_tables(
        executor,
        schema_name,
    )
    if missing:
        raise RuntimeError(
            "PTG V3 migration-owned tables are missing from schema "
            f"{schema_name}: {', '.join(missing)}; run alembic upgrade head"
        )


def _env_non_negative_int(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        return max(int(str(raw_value).strip()), 0)
    except ValueError:
        return default


def _building_max_age_seconds(value: int | None = None) -> int:
    resolved = PTG2_V3_BUILDING_MAX_AGE_SECONDS_DEFAULT if value is None else value
    return max(int(resolved), 0)


def _block_gc_grace_seconds(value: int | None = None) -> int:
    if value is not None:
        return max(int(value), 0)
    return _env_non_negative_int(
        PTG2_V3_BLOCK_GC_GRACE_SECONDS_ENV,
        PTG2_V3_BLOCK_GC_GRACE_SECONDS_DEFAULT,
    )


def _block_gc_max_bytes(value: int | None = None) -> int:
    if value is None:
        return PTG2_V3_BLOCK_GC_MAX_BYTES_DEFAULT
    parsed = int(value)
    if parsed < 0:
        raise ValueError("max_bytes must be non-negative")
    return parsed


def _layout_batch_rows(value: int | None = None) -> int:
    if value is None:
        return PTG2_V3_LAYOUT_GC_BATCH_ROWS_DEFAULT
    parsed = int(value)
    if parsed < 0:
        raise ValueError("max_layouts must be non-negative")
    return parsed


def _block_gc_max_rows(value: int | None = None) -> int:
    if value is None:
        return PTG2_V3_BLOCK_GC_MAX_ROWS_DEFAULT
    parsed = int(value)
    if parsed < 0:
        raise ValueError("max_rows must be non-negative")
    return parsed


def _v4_abandonment_batch_rows(value: int | None = None) -> int:
    configured = PTG2_V4_ABANDONMENT_BATCH_ROWS_DEFAULT if value is None else value
    return min(max(int(configured), 1), PTG2_V4_ABANDONMENT_MAX_BATCH_ROWS)


def _v4_abandonment_timeout_seconds(value: float | None = None) -> float:
    resolved = PTG2_V4_ABANDONMENT_TIMEOUT_SECONDS_DEFAULT if value is None else value
    return max(float(resolved), 0.001)


def _v4_abandonment_statement_timeout_seconds(
    value: float | None = None,
) -> float:
    resolved = PTG2_V4_ABANDONMENT_STATEMENT_TIMEOUT_SECONDS_DEFAULT if value is None else value
    return max(float(resolved), 0.001)


def is_shared_blocks_cleanup_manifest(serving_index: dict[str, Any] | None) -> bool:
    """Return whether a serving index names a shared-block cleanup generation."""

    if not isinstance(serving_index, dict):
        return False
    return any(
        str(serving_index.get(field_name) or "").strip().lower() in PTG2_V3_CLEANUP_GENERATIONS
        for field_name in ("storage_generation", "generation", "storage")
    )


def is_shared_blocks_v1_manifest(serving_index: dict[str, Any] | None) -> bool:
    """Compatibility name used only by cleanup callers; V1 is never serveable."""

    return is_shared_blocks_cleanup_manifest(serving_index)


async def _has_shared_manifest(executor: Any, schema_name: str) -> bool:
    existence_records = await executor.all(
        f"""
        SELECT EXISTS (
            SELECT 1
              FROM {_quote_ident(schema_name)}.ptg2_snapshot
             WHERE lower(COALESCE(manifest->'serving_index'->>'storage_generation', ''))
                       = ANY(CAST(:cleanup_generations AS text[]))
                OR lower(COALESCE(manifest->'serving_index'->>'generation', ''))
                       = ANY(CAST(:cleanup_generations AS text[]))
                OR lower(COALESCE(manifest->'serving_index'->>'storage', ''))
                       = ANY(CAST(:cleanup_generations AS text[]))
        ) AS involved
        """,
        cleanup_generations=list(PTG2_V3_CLEANUP_GENERATIONS),
    )
    return bool(_row_mapping(existence_records[0]).get("involved")) if existence_records else False


async def _has_shared_binding(executor: Any, schema_name: str) -> bool:
    existence_records = await executor.all(
        f"""
        SELECT EXISTS (
            SELECT 1
              FROM {_quote_ident(schema_name)}.ptg2_v3_snapshot_binding
        ) AS involved
        """
    )
    return bool(_row_mapping(existence_records[0]).get("involved")) if existence_records else False


async def _has_shared_scope(executor: Any, schema_name: str) -> bool:
    existence_records = await executor.all(
        f"""
        SELECT EXISTS (
            SELECT 1
              FROM {_quote_ident(schema_name)}.ptg2_v3_snapshot_scope
        ) AS involved
        """
    )
    return bool(_row_mapping(existence_records[0]).get("involved")) if existence_records else False


async def _has_shared_tables(
    executor: Any,
    schema_name: str,
    *,
    require_shared: bool,
) -> bool:
    await _has_provider_tax_identity_tables(executor, schema_name)
    table_names = ["ptg2_snapshot", *_SHARED_TABLE_NAMES]
    table_records = await executor.all(
        """
        SELECT table_name
          FROM information_schema.tables
         WHERE table_schema = :schema_name
           AND table_name = ANY(CAST(:table_names AS text[]))
        """,
        schema_name=schema_name,
        table_names=table_names,
    )
    present_table_names = {
        str(_row_mapping(table_record).get("table_name") or "")
        for table_record in table_records
        if _row_mapping(table_record).get("table_name")
    }
    missing = sorted(set(_SHARED_TABLE_NAMES) - present_table_names)
    if not missing:
        return True

    manifest_involved = require_shared
    if not manifest_involved and "ptg2_snapshot" in present_table_names:
        manifest_involved = await _has_shared_manifest(executor, schema_name)
    has_shared_binding = False
    if "ptg2_v3_snapshot_binding" in present_table_names:
        has_shared_binding = await _has_shared_binding(executor, schema_name)
    has_shared_scope = False
    if "ptg2_v3_snapshot_scope" in present_table_names:
        has_shared_scope = await _has_shared_scope(executor, schema_name)
    if manifest_involved or has_shared_binding or has_shared_scope:
        raise RuntimeError(
            f"shared-block cleanup requires the complete shared schema; missing tables: {', '.join(missing)}"
        )
    return False


async def _has_provider_tax_identity_tables(
    executor: Any,
    schema_name: str,
) -> bool:
    """Reject partial installation of the additive shared tax sidecar."""

    table_records = await executor.all(
        """
        SELECT table_name
          FROM information_schema.tables
         WHERE table_schema = :schema_name
           AND table_name = ANY(CAST(:table_names AS text[]))
        """,
        schema_name=schema_name,
        table_names=list(PTG2_PROVIDER_TAX_IDENTITY_TABLE_NAMES),
    )
    present_names = {
        str(_row_mapping(table_record).get("table_name") or "")
        for table_record in table_records
        if _row_mapping(table_record).get("table_name")
    }
    base_names = set(PTG2_PROVIDER_TAX_IDENTITY_BASE_TABLE_NAMES)
    source_names = set(PTG2_PROVIDER_TAX_IDENTITY_SOURCE_TABLE_NAMES)
    installed_base_names = base_names & present_names
    installed_source_names = source_names & present_names
    has_incomplete_base = bool(installed_base_names) and (installed_base_names != base_names)
    has_incomplete_source = bool(installed_source_names) and (installed_source_names != source_names)
    has_source_without_base = bool(installed_source_names) and (installed_base_names != base_names)
    if has_incomplete_base or has_incomplete_source or has_source_without_base:
        expected_names = base_names | source_names if installed_source_names else base_names
        missing = ", ".join(sorted(expected_names - present_names))
        raise RuntimeError(
            "PTG provider tax-identity cleanup requires the complete "
            f"additive schema; missing tables: {missing}; "
            "run alembic upgrade head"
        )
    return installed_base_names == base_names


async def _has_v4_map_tables(executor: Any, schema_name: str) -> bool:
    """Return whether the base V4 map migration is fully installed."""

    return await _has_complete_v4_table_group(
        executor,
        schema_name,
        table_names=PTG2_V4_GC_TABLE_NAMES,
        label="map",
    )


async def _has_v4_finalizer_map_tables(executor: Any, schema_name: str) -> bool:
    """Return whether the additive V4 finalizer-map extension is installed."""

    return await _has_complete_v4_table_group(
        executor,
        schema_name,
        table_names=PTG2_V4_FINALIZER_GC_TABLE_NAMES,
        label="finalizer map",
    )


async def _has_code_dict_tables(executor: Any, schema_name: str) -> bool:
    """Return whether the additive global code dictionary schema is installed."""

    return await _has_complete_v4_table_group(
        executor,
        schema_name,
        table_names=PTG2_CODE_DICT_ALL_TABLES,
        label="code dictionary",
    )


async def _has_complete_v4_table_group(
    executor: Any,
    schema_name: str,
    *,
    table_names: Sequence[str],
    label: str,
) -> bool:
    """Accept one complete additive table group or its clean absence."""

    table_records = await executor.all(
        """
        SELECT table_name
          FROM information_schema.tables
         WHERE table_schema = :schema_name
           AND table_name = ANY(CAST(:table_names AS text[]))
        """,
        schema_name=schema_name,
        table_names=list(table_names),
    )
    present_names = {
        str(_row_mapping(table_record).get("table_name") or "")
        for table_record in table_records
        if _row_mapping(table_record).get("table_name")
    }
    expected_names = set(table_names)
    installed_names = expected_names & present_names
    if installed_names and installed_names != expected_names:
        missing = ", ".join(sorted(expected_names - present_names))
        raise RuntimeError(
            f"PTG V4 {label} GC requires the complete additive schema; "
            f"missing tables: {missing}; run alembic upgrade head"
        )
    return installed_names == expected_names


_V4_REACHABLE_PACK_SQL_TEMPLATE = """
            SELECT pack.snapshot_key, pack.object_kind, pack.pack_no,
                   pack.first_block_key, pack.first_fragment_no,
                   pack.last_block_key, pack.last_fragment_no,
                   pack.coordinate_count, pack.entry_count,
                   pack.map_block_hash,
                   block.format_version, block.object_kind AS map_object_kind,
                   block.codec, block.entry_count AS map_entry_count,
                   block.raw_byte_count, block.stored_byte_count, block.payload
              FROM {schema}.ptg2_v4_snapshot_map_pack AS pack
              JOIN {schema}.ptg2_v4_snapshot_map_root AS root
                ON root.snapshot_key = pack.snapshot_key
              JOIN {schema}.ptg2_v3_snapshot_layout AS layout
                ON layout.snapshot_key = pack.snapshot_key
              JOIN {schema}.ptg2_v3_block AS block
                ON block.block_hash = pack.map_block_hash
             WHERE root.state IN ('building', 'complete')
               AND layout.generation = :v4_generation
               AND (
                    NOT :restrict_snapshot_keys
                    OR pack.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
               )
               AND (
                    pack.snapshot_key > :last_snapshot_key
                    OR (
                        pack.snapshot_key = :last_snapshot_key
                        AND pack.object_kind > :last_object_kind
                    )
                    OR (
                        pack.snapshot_key = :last_snapshot_key
                        AND pack.object_kind = :last_object_kind
                        AND pack.pack_no > :last_pack_no
                    )
               )
             ORDER BY pack.snapshot_key, pack.object_kind, pack.pack_no
             LIMIT :batch_rows
"""


async def _v4_map_pack_batch(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None,
    last_coordinate: tuple[int, str, int],
) -> Sequence[Any]:
    """Read one ordered batch of persisted V4 map packs."""

    return await executor.all(
        _V4_REACHABLE_PACK_SQL_TEMPLATE.format(schema=_quote_ident(schema_name)),
        v4_generation=PTG2_V4_SHARED_GENERATION,
        restrict_snapshot_keys=snapshot_keys is not None,
        snapshot_keys=[int(snapshot_key) for snapshot_key in (snapshot_keys or ())],
        last_snapshot_key=last_coordinate[0],
        last_object_kind=last_coordinate[1],
        last_pack_no=last_coordinate[2],
        batch_rows=PTG2_V4_GC_MAP_PACK_BATCH_ROWS,
    )


def _authenticated_v4_map_payload(
    map_pack_by_field: dict[str, Any],
) -> tuple[bytes, bytes]:
    """Validate one persisted map block and return its hash and payload."""

    map_block_hash = bytes(map_pack_by_field.get("map_block_hash") or b"")
    map_payload = bytes(map_pack_by_field.get("payload") or b"")
    if (
        len(map_block_hash) != 32
        or int(map_pack_by_field.get("format_version") or -1) != PTG2_V3_SHARED_FORMAT_VERSION
        or map_pack_by_field.get("map_object_kind") != PTG2_V4_MAP_BLOCK_KIND
        or map_pack_by_field.get("codec") != "none"
        or int(map_pack_by_field.get("raw_byte_count") or -1) != len(map_payload)
        or int(map_pack_by_field.get("stored_byte_count") or -1) != len(map_payload)
        or shared_block_hash(
            format_version=PTG2_V3_SHARED_FORMAT_VERSION,
            object_kind=PTG2_V4_MAP_BLOCK_KIND,
            codec="none",
            payload=map_payload,
        )
        != map_block_hash
    ):
        raise RuntimeError("PTG V4 GC found an unauthenticated map block")
    return map_block_hash, map_payload


def _validated_v4_map_coordinates(
    map_pack_by_field: dict[str, Any],
    *,
    object_kind: str,
    map_payload: bytes,
):
    """Decode one map pack and require its relational metadata to match."""

    map_coordinates = decode_v4_snapshot_map_pack(
        map_payload,
        expected_object_kind=object_kind,
    )
    if not map_coordinates:
        raise RuntimeError("PTG V4 GC found an empty persisted map pack")
    if (
        int(map_pack_by_field.get("coordinate_count") or -1) != len(map_coordinates)
        or int(map_pack_by_field.get("map_entry_count") or -1) != len(map_coordinates)
        or int(map_pack_by_field.get("entry_count") or -1)
        != sum(int(map_coordinate.entry_count) for map_coordinate in map_coordinates)
        or (map_coordinates[0].block_key, map_coordinates[0].fragment_no)
        != (
            int(map_pack_by_field.get("first_block_key")),
            int(map_pack_by_field.get("first_fragment_no")),
        )
        or (map_coordinates[-1].block_key, map_coordinates[-1].fragment_no)
        != (
            int(map_pack_by_field.get("last_block_key")),
            int(map_pack_by_field.get("last_fragment_no")),
        )
    ):
        raise RuntimeError("PTG V4 GC map metadata does not match its payload")
    return map_coordinates


def _v4_map_pack_hashes(
    raw_record: Any,
    *,
    last_coordinate: tuple[int, str, int],
) -> tuple[tuple[int, str, int], set[bytes]]:
    """Authenticate one ordered map-pack record and return reachable hashes."""

    map_pack_by_field = _row_mapping(raw_record)
    coordinate = (
        int(map_pack_by_field.get("snapshot_key")),
        str(map_pack_by_field.get("object_kind") or ""),
        int(map_pack_by_field.get("pack_no")),
    )
    if coordinate <= last_coordinate:
        raise RuntimeError("PTG V4 GC map-pack ordering is not strict")
    map_block_hash, map_payload = _authenticated_v4_map_payload(map_pack_by_field)
    map_coordinates = _validated_v4_map_coordinates(
        map_pack_by_field,
        object_kind=coordinate[1],
        map_payload=map_payload,
    )
    return coordinate, {
        map_block_hash,
        *(map_coordinate.block_hash for map_coordinate in map_coordinates),
    }


_V4_REACHABLE_FINALIZER_PACK_SQL_TEMPLATE = """
            SELECT pack.snapshot_key, pack.object_kind, pack.pack_no,
                   pack.first_block_key, pack.first_fragment_no,
                   pack.last_block_key, pack.last_fragment_no,
                   pack.coordinate_count, pack.entry_count,
                   pack.map_block_hash,
                   block.format_version, block.object_kind AS map_object_kind,
                   block.codec, block.entry_count AS map_entry_count,
                   block.raw_byte_count, block.stored_byte_count, block.payload
              FROM {schema}.{pack_table} AS pack
              JOIN {schema}.{root_table} AS root
                ON root.snapshot_key = pack.snapshot_key
              JOIN {schema}.ptg2_v3_snapshot_layout AS layout
                ON layout.snapshot_key = pack.snapshot_key
              JOIN {schema}.ptg2_v3_block AS block
                ON block.block_hash = pack.map_block_hash
             WHERE root.state IN ('building', 'complete')
               AND layout.generation = :v4_generation
               AND (
                    NOT :restrict_snapshot_keys
                    OR pack.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
               )
               AND (
                    pack.snapshot_key > :last_snapshot_key
                    OR (
                        pack.snapshot_key = :last_snapshot_key
                        AND pack.object_kind > :last_object_kind
                    )
                    OR (
                        pack.snapshot_key = :last_snapshot_key
                        AND pack.object_kind = :last_object_kind
                        AND pack.pack_no > :last_pack_no
                    )
               )
             ORDER BY pack.snapshot_key, pack.object_kind, pack.pack_no
             LIMIT :batch_rows
"""


async def _v4_finalizer_map_pack_batch(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None,
    last_coordinate: tuple[int, str, int],
) -> Sequence[Any]:
    """Read one ordered batch of persisted V4 finalizer map packs."""

    return await executor.all(
        _V4_REACHABLE_FINALIZER_PACK_SQL_TEMPLATE.format(
            schema=_quote_ident(schema_name),
            pack_table=_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE),
            root_table=_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE),
        ),
        v4_generation=PTG2_V4_SHARED_GENERATION,
        restrict_snapshot_keys=snapshot_keys is not None,
        snapshot_keys=[int(snapshot_key) for snapshot_key in (snapshot_keys or ())],
        last_snapshot_key=last_coordinate[0],
        last_object_kind=last_coordinate[1],
        last_pack_no=last_coordinate[2],
        batch_rows=PTG2_V4_GC_MAP_PACK_BATCH_ROWS,
    )


async def _v4_legacy_finalizer_target_hashes(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None,
) -> set[bytes]:
    """Read legacy finalizer target-table hashes for dual-read compatibility."""

    schema = _quote_ident(schema_name)
    hash_records = await executor.all(
        f"""
        SELECT DISTINCT target.block_hash
          FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS target
          JOIN {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE)} AS root
            ON root.snapshot_key = target.snapshot_key
          JOIN {schema}.ptg2_v3_snapshot_layout AS layout
            ON layout.snapshot_key = target.snapshot_key
         WHERE root.state IN ('building', 'complete')
           AND layout.generation = :v4_generation
           AND (
                NOT :restrict_snapshot_keys
                OR target.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
           )
         ORDER BY target.block_hash
        """,
        v4_generation=PTG2_V4_SHARED_GENERATION,
        restrict_snapshot_keys=snapshot_keys is not None,
        snapshot_keys=[int(snapshot_key) for snapshot_key in (snapshot_keys or ())],
    )
    legacy_hashes = {bytes(_row_mapping(hash_record).get("block_hash") or b"") for hash_record in hash_records}
    if any(len(block_hash) != 32 for block_hash in legacy_hashes):
        raise RuntimeError("PTG V4 GC finalizer reachability is invalid")
    return legacy_hashes


async def _v4_finalizer_candidate_hashes(
    executor: Any,
    *,
    schema_name: str,
    candidate_hashes: set[bytes],
    snapshot_keys: Sequence[int] | None,
) -> set[bytes]:
    """Resolve a bounded candidate set against explicit finalizer anchors."""

    if not candidate_hashes:
        return set()
    schema = _quote_ident(schema_name)
    hash_records = await executor.all(
        f"""
        WITH referenced AS (
            SELECT pack.map_block_hash AS block_hash
              FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE)} AS pack
              JOIN {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE)} AS root
                ON root.snapshot_key = pack.snapshot_key
              JOIN {schema}.ptg2_v3_snapshot_layout AS layout
                ON layout.snapshot_key = pack.snapshot_key
             WHERE root.state IN ('building', 'complete')
               AND layout.generation = :v4_generation
               AND (
                    NOT :restrict_snapshot_keys
                    OR pack.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
               )
            UNION
            SELECT target.block_hash
              FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS target
              JOIN {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE)} AS root
                ON root.snapshot_key = target.snapshot_key
              JOIN {schema}.ptg2_v3_snapshot_layout AS layout
                ON layout.snapshot_key = target.snapshot_key
             WHERE root.state IN ('building', 'complete')
               AND layout.generation = :v4_generation
               AND (
                    NOT :restrict_snapshot_keys
                    OR target.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
               )
        )
        SELECT referenced.block_hash
          FROM referenced
         WHERE referenced.block_hash = ANY(CAST(:candidate_hashes AS bytea[]))
         ORDER BY referenced.block_hash
        """,
        v4_generation=PTG2_V4_SHARED_GENERATION,
        restrict_snapshot_keys=snapshot_keys is not None,
        snapshot_keys=[int(snapshot_key) for snapshot_key in (snapshot_keys or ())],
        candidate_hashes=sorted(candidate_hashes),
    )
    reachable_hashes = {bytes(_row_mapping(hash_record).get("block_hash") or b"") for hash_record in hash_records}
    if any(len(block_hash) != 32 for block_hash in reachable_hashes) or not (reachable_hashes <= candidate_hashes):
        raise RuntimeError("PTG V4 GC finalizer reachability is invalid")
    return reachable_hashes


async def _v4_reachable_hashes_counted(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None = None,
    candidate_hashes: Iterable[bytes] | None = None,
) -> tuple[set[bytes], int]:
    """Decode base and finalizer packs, returning reachable hashes and decoded pack count."""

    if snapshot_keys is not None and not snapshot_keys:
        return set(), 0
    v4_tables_available = await _has_v4_map_tables(executor, schema_name)
    finalizer_tables_available = await _has_v4_finalizer_map_tables(executor, schema_name)
    if finalizer_tables_available and not v4_tables_available:
        raise RuntimeError("PTG V4 finalizer map GC requires base V4 map tables")
    if not v4_tables_available:
        return set(), 0
    candidate_filter = {bytes(block_hash) for block_hash in candidate_hashes} if candidate_hashes is not None else None
    if candidate_filter is not None and not candidate_filter:
        return set(), 0
    reachable_hashes: set[bytes] = set()
    packs_decoded = 0
    last_coordinate = (-1, "", -1)
    while True:
        map_pack_records = await _v4_map_pack_batch(
            executor,
            schema_name=schema_name,
            snapshot_keys=snapshot_keys,
            last_coordinate=last_coordinate,
        )
        if not map_pack_records:
            break
        for map_pack_record in map_pack_records:
            last_coordinate, pack_hashes = _v4_map_pack_hashes(
                map_pack_record,
                last_coordinate=last_coordinate,
            )
            packs_decoded += 1
            if candidate_filter is None:
                reachable_hashes.update(pack_hashes)
            else:
                reachable_hashes.update(candidate_filter & pack_hashes)
                if reachable_hashes == candidate_filter:
                    return reachable_hashes, packs_decoded
        if len(map_pack_records) < PTG2_V4_GC_MAP_PACK_BATCH_ROWS:
            break
    finalizer_packs = await _include_v4_finalizer_hashes(
        executor,
        schema_name=schema_name,
        snapshot_keys=snapshot_keys,
        candidate_filter=candidate_filter,
        reachable_hashes=reachable_hashes,
        finalizer_tables_available=finalizer_tables_available,
    )
    return reachable_hashes, packs_decoded + finalizer_packs


async def _v4_pack_pairs_from_loader(
    loader: Callable[..., Any],
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int],
    hashes_by_snapshot: dict[int, set[bytes]],
) -> None:
    last_coordinate = (-1, "", -1)
    while True:
        pack_records = await loader(
            executor,
            schema_name=schema_name,
            snapshot_keys=snapshot_keys,
            last_coordinate=last_coordinate,
        )
        if not pack_records:
            break
        for pack_record in pack_records:
            last_coordinate, pack_hashes = _v4_map_pack_hashes(pack_record, last_coordinate=last_coordinate)
            hashes_by_snapshot.setdefault(last_coordinate[0], set()).update(pack_hashes)
        if len(pack_records) < PTG2_V4_GC_MAP_PACK_BATCH_ROWS:
            break


async def _v4_reachable_pairs_for_layouts(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int],
    v4_tables_available: bool,
    finalizer_tables_available: bool,
) -> tuple[list[int], list[bytes]]:
    """Return parallel (snapshot_key, block_hash) lists for per-layout V4 queuing."""

    if not v4_tables_available or not snapshot_keys:
        return [], []
    hashes_by_snapshot: dict[int, set[bytes]] = {}
    await _v4_pack_pairs_from_loader(
        _v4_map_pack_batch,
        executor,
        schema_name=schema_name,
        snapshot_keys=snapshot_keys,
        hashes_by_snapshot=hashes_by_snapshot,
    )
    if finalizer_tables_available:
        await _v4_pack_pairs_from_loader(
            _v4_finalizer_map_pack_batch,
            executor,
            schema_name=schema_name,
            snapshot_keys=snapshot_keys,
            hashes_by_snapshot=hashes_by_snapshot,
        )
    pair_keys: list[int] = []
    pair_hashes: list[bytes] = []
    for snapshot_key in sorted(hashes_by_snapshot):
        for block_hash in sorted(hashes_by_snapshot[snapshot_key]):
            pair_keys.append(snapshot_key)
            pair_hashes.append(block_hash)
    return pair_keys, pair_hashes


async def _v4_reachable_hashes(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None = None,
    candidate_hashes: Iterable[bytes] | None = None,
) -> set[bytes]:
    """Decode base packs; unfiltered callers add finalizer hashes separately."""

    reachable_hashes, _packs_decoded = await _v4_reachable_hashes_counted(
        executor,
        schema_name=schema_name,
        snapshot_keys=snapshot_keys,
        candidate_hashes=candidate_hashes,
    )
    return reachable_hashes


async def _include_v4_finalizer_hashes(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int] | None,
    candidate_filter: set[bytes] | None,
    reachable_hashes: set[bytes],
    finalizer_tables_available: bool,
) -> int:
    """Decode PTG4MAP1 finalizer packs and union legacy target-table anchors."""

    if not finalizer_tables_available or (candidate_filter is not None and reachable_hashes == candidate_filter):
        return 0
    packs_decoded = 0
    last_coordinate = (-1, "", -1)
    while True:
        pack_records = await _v4_finalizer_map_pack_batch(
            executor,
            schema_name=schema_name,
            snapshot_keys=snapshot_keys,
            last_coordinate=last_coordinate,
        )
        if not pack_records:
            break
        for pack_record in pack_records:
            last_coordinate, pack_hashes = _v4_map_pack_hashes(
                pack_record,
                last_coordinate=last_coordinate,
            )
            packs_decoded += 1
            if candidate_filter is None:
                reachable_hashes.update(pack_hashes)
            else:
                reachable_hashes.update(candidate_filter & pack_hashes)
                if reachable_hashes == candidate_filter:
                    return packs_decoded
        if len(pack_records) < PTG2_V4_GC_MAP_PACK_BATCH_ROWS:
            break
    if candidate_filter is None:
        reachable_hashes.update(
            await _v4_legacy_finalizer_target_hashes(
                executor,
                schema_name=schema_name,
                snapshot_keys=snapshot_keys,
            )
        )
        return packs_decoded
    if reachable_hashes != candidate_filter:
        reachable_hashes.update(
            await _v4_finalizer_candidate_hashes(
                executor,
                schema_name=schema_name,
                candidate_hashes=candidate_filter - reachable_hashes,
                snapshot_keys=snapshot_keys,
            )
        )
    return packs_decoded


async def _owned_v4_layout_fingerprint(
    executor: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> bytes | None:
    """Load the unique fingerprint that serializes one V4 reservation."""

    schema = _quote_ident(schema_name)
    fingerprint_rows = await executor.all(
        f"""
        SELECT owned.semantic_fingerprint
          FROM (
                SELECT candidate.semantic_fingerprint
                  FROM {schema}.ptg2_layout_build_candidate AS candidate
                 WHERE candidate.snapshot_key = :snapshot_key
                UNION ALL
                SELECT fingerprint.semantic_fingerprint
                  FROM {schema}.ptg2_v3_layout_fingerprint AS fingerprint
                 WHERE fingerprint.snapshot_key = :snapshot_key
                   AND NOT EXISTS (
                        SELECT 1
                          FROM {schema}.ptg2_layout_build_candidate AS candidate
                         WHERE candidate.snapshot_key = :snapshot_key
                   )
          ) AS owned
         ORDER BY semantic_fingerprint
         LIMIT 2
        """,
        snapshot_key=int(snapshot_key),
    )
    if not fingerprint_rows:
        return None
    if len(fingerprint_rows) != 1:
        raise RuntimeError("owned PTG V4 layout has multiple fingerprints")
    fingerprint = bytes(_row_mapping(fingerprint_rows[0]).get("semantic_fingerprint") or b"")
    if len(fingerprint) != 32:
        raise RuntimeError("owned PTG V4 layout fingerprint is invalid")
    return fingerprint


_OWNED_V4_LAYOUT_LOCK_SQL_TEMPLATE = """
        SELECT layout.snapshot_key, layout.build_token,
               (
                   SELECT root.state
                     FROM {schema}.ptg2_v4_snapshot_map_root AS root
                    WHERE root.snapshot_key = layout.snapshot_key
               ) AS root_state,
{finalizer_root_state_sql}
               EXISTS (
                   SELECT 1
                     FROM {schema}.ptg2_v3_snapshot_binding AS binding
                    WHERE binding.snapshot_key = layout.snapshot_key
               ) AS is_bound
          FROM {schema}.ptg2_v3_snapshot_layout AS layout
         WHERE layout.snapshot_key = :snapshot_key
           AND layout.generation = :generation
           AND layout.state = 'building'
           AND layout.build_token = ANY(CAST(:owner_tokens AS varchar[]))
           AND COALESCE(
                (
                    SELECT candidate.semantic_fingerprint
                      FROM {schema}.ptg2_layout_build_candidate AS candidate
                     WHERE candidate.snapshot_key = layout.snapshot_key
                ),
                (
                    SELECT fingerprint.semantic_fingerprint
                      FROM {schema}.ptg2_v3_layout_fingerprint AS fingerprint
                     WHERE fingerprint.snapshot_key = layout.snapshot_key
                     ORDER BY fingerprint.semantic_fingerprint
                     LIMIT 1
                )
           ) = :semantic_fingerprint
           AND (
                SELECT COUNT(*)
                  FROM (
                        SELECT candidate.semantic_fingerprint
                          FROM {schema}.ptg2_layout_build_candidate AS candidate
                         WHERE candidate.snapshot_key = layout.snapshot_key
                        UNION ALL
                        SELECT fingerprint.semantic_fingerprint
                          FROM {schema}.ptg2_v3_layout_fingerprint AS fingerprint
                         WHERE fingerprint.snapshot_key = layout.snapshot_key
                           AND NOT EXISTS (
                                SELECT 1
                                  FROM {schema}.ptg2_layout_build_candidate AS candidate
                                 WHERE candidate.snapshot_key = layout.snapshot_key
                           )
                  ) AS owned_fingerprint
           ) = 1
         FOR UPDATE OF layout
    """


def _owned_v4_layout_lock_sql(schema: str, *, finalizer_tables_available: bool = True) -> str:
    """Build the ownership lock query for the installed V4 table set."""

    finalizer_root_state_sql = (
        """
               (
                   SELECT root.state
                     FROM {schema}.{finalizer_root} AS root
                    WHERE root.snapshot_key = layout.snapshot_key
               ) AS finalizer_root_state,
        """
        if finalizer_tables_available
        else "               NULL::text AS finalizer_root_state,\n"
    )
    return _OWNED_V4_LAYOUT_LOCK_SQL_TEMPLATE.format(
        schema=schema,
        finalizer_root_state_sql=finalizer_root_state_sql.format(
            schema=schema,
            finalizer_root=_quote_ident(PTG2_V4_FINALIZER_MAP_ROOT_TABLE),
        ),
    )


def _owned_v4_abandonment_token(build_token: str) -> str:
    """Derive the durable owner marker that prevents failed-build resumption."""

    normalized_token = str(build_token)
    if re.fullmatch(r"abandon-[0-9a-f]{64}", normalized_token):
        return normalized_token
    digest = hashlib.sha256(PTG2_V4_ABANDONMENT_TOKEN_DOMAIN + normalized_token.encode("utf-8")).hexdigest()
    return f"abandon-{digest}"


async def _claim_owned_v4_abandonment(
    executor: Any,
    *,
    schema: str,
    snapshot_key: int,
    build_token: str,
    abandonment_token: str,
    observed_token: str,
) -> None:
    """Claim an exact building layout or accept its own durable marker."""

    if observed_token == build_token:
        changed = await executor.status(
            f"""
            UPDATE {schema}.ptg2_v3_snapshot_layout
               SET build_token = :abandonment_token
             WHERE snapshot_key = :snapshot_key
               AND generation = :generation
               AND state = 'building'
               AND build_token = :build_token
            """,
            abandonment_token=abandonment_token,
            snapshot_key=snapshot_key,
            generation=PTG2_V4_SHARED_GENERATION,
            build_token=build_token,
        )
        if int(changed or 0) != 1:
            raise RuntimeError("owned PTG V4 layout changed during abandonment")
    elif observed_token != abandonment_token:
        raise RuntimeError("owned PTG V4 abandonment marker is invalid")


async def _is_owned_v4_layout_locked(
    executor: Any,
    *,
    schema_name: str,
    snapshot_key: int,
    build_token: str,
    claim_abandonment: bool = False,
    finalizer_tables_available: bool = True,
) -> bool:
    """Fence an exact unpublished V4 build against reservation and publication."""

    abandonment_token = _owned_v4_abandonment_token(build_token)
    fingerprint = await _owned_v4_layout_fingerprint(
        executor,
        schema_name=schema_name,
        snapshot_key=int(snapshot_key),
    )
    if fingerprint is None:
        return False
    await executor.status(
        "SELECT pg_advisory_xact_lock(:lock_key)",
        lock_key=v4_layout_advisory_lock_key(fingerprint),
    )
    schema = _quote_ident(schema_name)
    owner_rows = await executor.all(
        _owned_v4_layout_lock_sql(
            schema,
            finalizer_tables_available=finalizer_tables_available,
        ),
        semantic_fingerprint=fingerprint,
        snapshot_key=int(snapshot_key),
        generation=PTG2_V4_SHARED_GENERATION,
        owner_tokens=([str(build_token), abandonment_token] if claim_abandonment else [str(build_token)]),
    )
    if not owner_rows:
        return False
    owner = _row_mapping(owner_rows[0])
    if bool(owner.get("is_bound")):
        raise RuntimeError("refusing to abandon a bound PTG V4 layout")
    if owner.get("root_state") not in (None, "building"):
        raise RuntimeError("refusing to abandon a completed PTG V4 map root")
    if owner.get("finalizer_root_state") not in (None, "building", "complete"):
        raise RuntimeError("refusing to abandon an invalid PTG V4 finalizer map root")
    if not claim_abandonment:
        return True
    await _claim_owned_v4_abandonment(
        executor,
        schema=schema,
        snapshot_key=int(snapshot_key),
        build_token=str(build_token),
        abandonment_token=abandonment_token,
        observed_token=str(owner.get("build_token") or ""),
    )
    return True


_ADDITIONAL_V4_LAYOUT_STATS_SQL = """
    WITH requested AS MATERIALIZED (
        SELECT DISTINCT unnest(CAST(:block_hashes AS bytea[])) AS block_hash
    ),
    directly_mapped AS MATERIALIZED (
        SELECT mapping.block_hash
          FROM {schema}.ptg2_v3_snapshot_block AS mapping
         WHERE mapping.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
        {finalizer_mapping_unions}
    )
    SELECT COUNT(*)::bigint AS requested_count,
           COUNT(block.block_hash)::bigint AS resolved_count,
           COUNT(*) FILTER (
               WHERE block.block_hash IS NOT NULL
                 AND NOT EXISTS (
                     SELECT 1
                       FROM directly_mapped AS mapping
                      WHERE mapping.block_hash = requested.block_hash
                 )
           )::bigint AS additional_count,
           COALESCE(SUM(block.stored_byte_count) FILTER (
               WHERE NOT EXISTS (
                     SELECT 1
                       FROM directly_mapped AS mapping
                      WHERE mapping.block_hash = requested.block_hash
               )
           ), 0)::bigint AS additional_stored_bytes
      FROM requested
      LEFT JOIN {schema}.ptg2_v3_block AS block
        ON block.block_hash = requested.block_hash
"""


async def _additional_v4_layout_stats(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int],
    v4_hashes: Iterable[bytes],
    finalizer_tables_available: bool = True,
) -> PTG2SharedLayoutGCStats:
    """Count V4 hashes not already represented by selected V3 mappings."""

    normalized_hashes = sorted({bytes(block_hash) for block_hash in v4_hashes})
    if not normalized_hashes:
        return PTG2SharedLayoutGCStats()
    schema = _quote_ident(schema_name)
    finalizer_mapping_unions = (
        f"""
        UNION
        SELECT pack.map_block_hash
          FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE)} AS pack
         WHERE pack.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
        UNION
        SELECT target.block_hash
          FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS target
         WHERE target.snapshot_key = ANY(CAST(:snapshot_keys AS bigint[]))
        """
        if finalizer_tables_available
        else ""
    )
    stat_rows = await executor.all(
        _ADDITIONAL_V4_LAYOUT_STATS_SQL.format(
            schema=schema,
            finalizer_mapping_unions=finalizer_mapping_unions,
        ),
        block_hashes=normalized_hashes,
        snapshot_keys=[int(snapshot_key) for snapshot_key in snapshot_keys],
    )
    stat_row = _row_mapping(stat_rows[0]) if stat_rows else {}
    if int(stat_row.get("requested_count") or 0) != int(stat_row.get("resolved_count") or 0):
        raise RuntimeError("PTG V4 layout references a missing CAS block")
    return PTG2SharedLayoutGCStats(
        candidate_hash_count=int(stat_row.get("additional_count") or 0),
        stored_bytes=int(stat_row.get("additional_stored_bytes") or 0),
    )


def _layout_eligibility_where_sql(schema: str) -> str:
    """Return the unified sealed and abandoned-building layout eligibility predicate."""

    return f"""(
                    (
                        layout.state = 'sealed'
                        AND COALESCE(layout.lease_until, '-infinity'::timestamptz)
                            <= transaction_timestamp()
                    )
                    OR (
                        layout.state = 'building'
                        AND (
                            EXISTS (
                                SELECT 1
                                  FROM {schema}.ptg2_layout_build_candidate AS candidate
                                 WHERE candidate.snapshot_key = layout.snapshot_key
                                   AND candidate.cleanup_pending_at IS NOT NULL
                            )
                            AND NOT EXISTS (
                                SELECT 1
                                  FROM {schema}.ptg2_v3_layout_fingerprint AS fingerprint
                                 WHERE fingerprint.snapshot_key = layout.snapshot_key
                            )
                            OR (
                                layout.heartbeat_at
                                    < transaction_timestamp()
                                      - (:building_max_age_seconds * INTERVAL '1 second')
                                AND COALESCE(
                                        layout.lease_until,
                                        '-infinity'::timestamptz
                                    ) <= transaction_timestamp()
                            )
                        )
                    )
               )"""


_LAYOUT_PLAN_SQL_TEMPLATE = """
        WITH eligible_layouts AS MATERIALIZED (
            SELECT layout.snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout AS layout
             WHERE layout.generation = ANY(CAST(:cleanup_generations AS text[]))
               AND {eligibility_where}
               AND NOT EXISTS (
                    SELECT 1
                      FROM {schema}.ptg2_v3_snapshot_binding AS binding
                     WHERE binding.snapshot_key = layout.snapshot_key
                       AND NOT (
                            binding.snapshot_id = ANY(
                                CAST(:removing_snapshot_ids AS varchar[])
                            )
                       )
               )
               AND (
                    cardinality(CAST(:removing_snapshot_ids AS varchar[])) = 0
                    OR EXISTS (
                        SELECT 1
                          FROM {schema}.ptg2_v3_snapshot_binding AS candidate_binding
                         WHERE candidate_binding.snapshot_key = layout.snapshot_key
                           AND candidate_binding.snapshot_id = ANY(
                                CAST(:removing_snapshot_ids AS varchar[])
                           )
                    )
               )
             ORDER BY layout.created_at, layout.snapshot_key
             LIMIT :layout_limit
        ),
        mapped_blocks AS MATERIALIZED (
            SELECT DISTINCT mapping.block_hash
              FROM {schema}.ptg2_v3_snapshot_block AS mapping
              JOIN eligible_layouts AS layout
                ON layout.snapshot_key = mapping.snapshot_key
            {finalizer_mapping_unions}
        )
        SELECT (SELECT COUNT(*) FROM eligible_layouts) AS logical_layout_count,
               ARRAY(
                   SELECT snapshot_key
                     FROM eligible_layouts
                    ORDER BY snapshot_key
               ) AS eligible_layout_keys,
               COUNT(block.block_hash) AS candidate_hash_count,
               COALESCE(SUM(block.stored_byte_count), 0) AS stored_bytes
          FROM mapped_blocks AS mapped
          JOIN {schema}.ptg2_v3_block AS block
            ON block.block_hash = mapped.block_hash
"""


def _finalizer_mapping_unions(schema: str, layout_cte: str) -> str:
    return f"""
            UNION
            SELECT pack.map_block_hash
              FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE)} AS pack
              JOIN {layout_cte} AS layout ON layout.snapshot_key = pack.snapshot_key
            UNION
            SELECT target.block_hash
              FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS target
              JOIN {layout_cte} AS layout ON layout.snapshot_key = target.snapshot_key
    """


def _layout_plan_sql(schema_name: str, *, finalizer_tables_available: bool = True) -> str:
    """Return bounded read-only SQL for eligible shared-layout accounting."""

    schema = _quote_ident(schema_name)
    return _LAYOUT_PLAN_SQL_TEMPLATE.format(
        schema=schema,
        eligibility_where=_layout_eligibility_where_sql(schema),
        finalizer_mapping_unions=(
            _finalizer_mapping_unions(schema, "eligible_layouts") if finalizer_tables_available else ""
        ),
    )


async def _build_layout_release_plan_ready(
    executor: Any,
    *,
    schema_name: str,
    removing_snapshot_ids: Sequence[str],
    building_max_age_seconds: int,
    layout_limit: int | None,
) -> PTG2SharedLayoutGCStats:
    v4_tables_available = await _has_v4_map_tables(executor, schema_name)
    finalizer_tables_available = await _has_v4_finalizer_map_tables(executor, schema_name)
    if finalizer_tables_available and not v4_tables_available:
        raise RuntimeError("PTG V4 finalizer map GC requires base V4 map tables")
    aggregate_records = await executor.all(
        _layout_plan_sql(
            schema_name,
            finalizer_tables_available=finalizer_tables_available,
        ),
        cleanup_generations=list(PTG2_V3_CLEANUP_GENERATIONS),
        removing_snapshot_ids=list(dict.fromkeys(str(snapshot_id) for snapshot_id in removing_snapshot_ids)),
        building_max_age_seconds=building_max_age_seconds,
        layout_limit=layout_limit,
    )
    aggregate_record = _row_mapping(aggregate_records[0]) if aggregate_records else {}
    eligible_layout_keys = tuple(int(layout_key) for layout_key in (aggregate_record.get("eligible_layout_keys") or ()))
    v4_hashes = (
        await _v4_reachable_hashes(
            executor,
            schema_name=schema_name,
            snapshot_keys=eligible_layout_keys,
        )
        if v4_tables_available
        else set()
    )
    v4_stats = await _additional_v4_layout_stats(
        executor,
        schema_name=schema_name,
        snapshot_keys=eligible_layout_keys,
        v4_hashes=v4_hashes,
        finalizer_tables_available=finalizer_tables_available,
    )
    return PTG2SharedLayoutGCStats(
        logical_layout_count=int(aggregate_record.get("logical_layout_count") or 0),
        candidate_hash_count=(int(aggregate_record.get("candidate_hash_count") or 0) + v4_stats.candidate_hash_count),
        stored_bytes=(int(aggregate_record.get("stored_bytes") or 0) + v4_stats.stored_bytes),
    )


async def build_shared_layout_release_plan(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    removing_snapshot_ids: Sequence[str] = (),
    building_max_age_seconds: int | None = None,
    max_layouts: int | None = None,
    all_eligible_layouts: bool = False,
    require_shared: bool = False,
) -> PTG2SharedLayoutGCStats:
    """Plan layout release without reading block payloads or changing state."""

    schema_name = resolve_ptg2_schema(schema_name)
    executor = executor or db
    layout_limit = None if all_eligible_layouts else _layout_batch_rows(max_layouts)
    if not await _has_shared_tables(
        executor,
        schema_name,
        require_shared=require_shared,
    ):
        return PTG2SharedLayoutGCStats(tables_available=False)
    if layout_limit == 0:
        return PTG2SharedLayoutGCStats()
    return await _build_layout_release_plan_ready(
        executor,
        schema_name=schema_name,
        removing_snapshot_ids=removing_snapshot_ids,
        building_max_age_seconds=_building_max_age_seconds(building_max_age_seconds),
        layout_limit=layout_limit,
    )


def _lock_layouts_sql(schema_name: str) -> str:
    schema = _quote_ident(schema_name)
    return f"""
        SELECT layout.snapshot_key
          FROM {schema}.ptg2_v3_snapshot_layout AS layout
         WHERE layout.generation = ANY(CAST(:cleanup_generations AS text[]))
           AND (
                NOT :restrict_layout_keys
                OR layout.snapshot_key = ANY(CAST(:layout_keys AS bigint[]))
           )
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v3_snapshot_binding AS binding
                 WHERE binding.snapshot_key = layout.snapshot_key
           )
           AND {_layout_eligibility_where_sql(schema)}
         ORDER BY layout.created_at, layout.snapshot_key
         LIMIT :layout_limit
           FOR UPDATE OF layout SKIP LOCKED
    """


def _effective_dense_layout_tables(
    code_dict_tables_available: bool,
    v4_dense_tables: Sequence[str] = (),
) -> tuple[str, ...]:
    """Include global code dictionary and unpartitioned V4 dense tables when installed."""

    base_tables: list[str] = list(PTG2_V3_DENSE_LAYOUT_TABLES)
    if code_dict_tables_available:
        base_tables.extend(PTG2_CODE_DICT_SNAPSHOT_TABLES)
    for table_name in v4_dense_tables:
        if table_name not in base_tables:
            base_tables.append(table_name)
    return tuple(base_tables)


def _dense_table_suffix(table_name: str) -> str:
    return table_name.removeprefix("ptg2_v3_").removeprefix("ptg2_")


def _dense_table_delete_cte(
    schema: str,
    table_name: str,
    *,
    selected_layout_cte: str,
) -> tuple[str, str, str, str]:
    suffix = _dense_table_suffix(table_name)
    selected_cte = f"selected_{suffix}"
    deleted_cte = f"deleted_{suffix}"
    returning_cols = (
        "payload.snapshot_key, payload.block_hash"
        if table_name == PTG2_V4_FINALIZER_MAP_TARGET_TABLE
        else "payload.snapshot_key"
    )
    cte_sql = f"""
        {selected_cte} AS MATERIALIZED (
            SELECT bounded.snapshot_key, bounded.tableoid, bounded.ctid
              FROM {selected_layout_cte} AS selected
              CROSS JOIN LATERAL (
                    SELECT payload.snapshot_key, payload.tableoid, payload.ctid
                      FROM {schema}.{_quote_ident(table_name)} AS payload
                     WHERE payload.snapshot_key = selected.snapshot_key
                     ORDER BY payload.ctid
                     LIMIT :dense_batch_rows
                       FOR UPDATE OF payload SKIP LOCKED
              ) AS bounded
        ),
        {deleted_cte} AS (
             DELETE FROM {schema}.{_quote_ident(table_name)} AS payload
             USING {selected_cte} AS bounded
             WHERE payload.snapshot_key = bounded.snapshot_key
               AND payload.tableoid = bounded.tableoid
               AND payload.ctid = bounded.ctid
            RETURNING {returning_cols}
        ),"""
    dependency_sql = f"AND (SELECT COUNT(*) FROM {deleted_cte}) >= 0"
    empty_guard_sql = f"""AND NOT EXISTS (
                    SELECT 1
                      FROM {schema}.{_quote_ident(table_name)} AS remaining
                     WHERE remaining.snapshot_key = layout.snapshot_key
                       AND NOT EXISTS (
                            SELECT 1
                              FROM {selected_cte} AS selected_row
                             WHERE selected_row.snapshot_key = remaining.snapshot_key
                               AND selected_row.tableoid = remaining.tableoid
                               AND selected_row.ctid = remaining.ctid
                       )
               )"""
    return cte_sql, dependency_sql, empty_guard_sql, f"(SELECT COUNT(*) FROM {deleted_cte})"


_V4_REACHABILITY_DENSE_TABLES = frozenset({PTG2_V4_FINALIZER_MAP_TARGET_TABLE, "ptg2_v4_snapshot_map_pack"})


def _dense_layout_delete_fragments(
    schema: str,
    *,
    selected_layout_cte: str = "layout_batch",
    code_dict_tables_available: bool = False,
    v4_dense_tables: Sequence[str] = (),
) -> tuple[str, str, str, str]:
    """Return CTEs, dependencies, empty guards, and deleted-row count SQL for dense tables."""

    dense_delete_ctes: list[str] = []
    dense_delete_dependencies: list[str] = []
    dense_empty_guards: list[str] = []
    dense_count_terms: list[str] = []
    all_tables = _effective_dense_layout_tables(code_dict_tables_available, v4_dense_tables)
    non_map_tables = [table for table in all_tables if table not in _V4_REACHABILITY_DENSE_TABLES]
    map_tables = [table for table in all_tables if table in _V4_REACHABILITY_DENSE_TABLES]
    for table_name in non_map_tables:
        cte_sql, dep_sql, empty_sql, count_term = _dense_table_delete_cte(
            schema, table_name, selected_layout_cte=selected_layout_cte
        )
        dense_delete_ctes.append(cte_sql)
        dense_delete_dependencies.append(dep_sql)
        dense_empty_guards.append(empty_sql)
        dense_count_terms.append(count_term)
    if map_tables:
        non_map_guards = "\n               ".join(dense_empty_guards)
        dense_delete_ctes.append(
            f"""
        map_ready_layouts AS MATERIALIZED (
            SELECT layout.snapshot_key
              FROM {selected_layout_cte} AS layout
             WHERE TRUE
               {non_map_guards}
        ),"""
        )
        for table_name in map_tables:
            cte_sql, dep_sql, empty_sql, count_term = _dense_table_delete_cte(
                schema, table_name, selected_layout_cte="map_ready_layouts"
            )
            dense_delete_ctes.append(cte_sql)
            dense_delete_dependencies.append(dep_sql)
            dense_empty_guards.append(empty_sql)
            dense_count_terms.append(count_term)
    deleted_count_expr = " + ".join(dense_count_terms) if dense_count_terms else "0"
    return (
        "\n".join(dense_delete_ctes),
        "\n               ".join(dense_delete_dependencies),
        "\n               ".join(dense_empty_guards),
        deleted_count_expr,
    )


_RELEASE_LAYOUTS_SQL_TEMPLATE = """
        WITH layout_batch AS MATERIALIZED (
            SELECT layout.snapshot_key
              FROM {schema}.ptg2_v3_snapshot_layout AS layout
             WHERE layout.snapshot_key = ANY(CAST(:layout_keys AS bigint[]))
               AND layout.generation = ANY(CAST(:cleanup_generations AS text[]))
               AND NOT EXISTS (
                    SELECT 1
                      FROM {schema}.ptg2_v3_snapshot_binding AS binding
                     WHERE binding.snapshot_key = layout.snapshot_key
               )
               AND {eligibility_where}
        ),
        {dense_delete_sql}
        ready_layouts AS MATERIALIZED (
            SELECT layout.snapshot_key
              FROM layout_batch AS layout
             WHERE NOT EXISTS (
                    SELECT 1
                      FROM {schema}.ptg2_v3_snapshot_binding AS binding
                     WHERE binding.snapshot_key = layout.snapshot_key
               )
               {dense_dependency_sql}
               {dense_empty_guard_sql}
        ),
        mapped_blocks AS MATERIALIZED (
            SELECT DISTINCT mapping.block_hash
              FROM {schema}.ptg2_v3_snapshot_block AS mapping
              JOIN ready_layouts AS layout
                ON layout.snapshot_key = mapping.snapshot_key
            {finalizer_mapping_unions}
            {deleted_target_union}
            UNION
            SELECT DISTINCT v4_hash.block_hash
              FROM unnest(
                       CAST(:v4_block_snapshot_keys AS bigint[]),
                       CAST(:v4_block_hashes AS bytea[])
                   ) AS v4_hash(snapshot_key, block_hash)
             WHERE {v4_hashes_gate}
        ),
        queued_candidates AS (
            INSERT INTO {schema}.ptg2_v3_gc_candidate AS candidate
                (block_hash, eligible_at, queued_at)
            SELECT mapped.block_hash,
                   transaction_timestamp()
                       + (:grace_seconds * INTERVAL '1 second'),
                   transaction_timestamp()
              FROM mapped_blocks AS mapped
            ON CONFLICT (block_hash) DO UPDATE
                SET eligible_at = GREATEST(
                    candidate.eligible_at,
                    EXCLUDED.eligible_at
                )
            RETURNING block_hash
        ),
        deleted_layouts AS (
            DELETE FROM {schema}.ptg2_v3_snapshot_layout AS layout
             USING ready_layouts AS selected
             WHERE layout.snapshot_key = selected.snapshot_key
               AND NOT EXISTS (
                    SELECT 1
                      FROM {schema}.ptg2_v3_snapshot_binding AS binding
                     WHERE binding.snapshot_key = layout.snapshot_key
               )
               AND (SELECT COUNT(*) FROM queued_candidates) >= 0
            RETURNING layout.snapshot_key
        )
        SELECT (SELECT COUNT(*) FROM deleted_layouts) AS logical_layout_count,
               (SELECT COUNT(*) FROM mapped_blocks) AS candidate_hash_count,
               COALESCE((
                   SELECT SUM(block.stored_byte_count)
                     FROM mapped_blocks AS mapped
                     JOIN {schema}.ptg2_v3_block AS block
                       ON block.block_hash = mapped.block_hash
               ), 0) AS stored_bytes,
               ({dense_deleted_count_expr}) AS dense_deleted_count
"""


def _release_layouts_sql(
    schema_name: str,
    *,
    finalizer_tables_available: bool = True,
    code_dict_tables_available: bool = False,
    v4_dense_tables: Sequence[str] = (),
) -> str:
    """Build guarded SQL that batch-deletes dense rows, queues CAS on ready layouts, and deletes layouts."""

    schema = _quote_ident(schema_name)
    (
        dense_delete_sql,
        dense_dependency_sql,
        dense_empty_guard_sql,
        dense_deleted_count_expr,
    ) = _dense_layout_delete_fragments(
        schema,
        code_dict_tables_available=code_dict_tables_available,
        v4_dense_tables=v4_dense_tables,
    )
    deleted_target_union = (
        """
            UNION
            SELECT deleted_target.block_hash
              FROM deleted_v4_finalizer_map_target AS deleted_target
        """
        if PTG2_V4_FINALIZER_MAP_TARGET_TABLE in v4_dense_tables
        else ""
    )
    v4_hashes_gate = (
        "v4_hash.snapshot_key IN ("
        "SELECT snapshot_key FROM ready_layouts UNION SELECT snapshot_key FROM deleted_v4_snapshot_map_pack)"
        if "ptg2_v4_snapshot_map_pack" in v4_dense_tables
        else "v4_hash.snapshot_key IN (SELECT snapshot_key FROM ready_layouts)"
    )
    return _RELEASE_LAYOUTS_SQL_TEMPLATE.format(
        schema=schema,
        eligibility_where=_layout_eligibility_where_sql(schema),
        finalizer_mapping_unions=(
            _finalizer_mapping_unions(schema, "ready_layouts") if finalizer_tables_available else ""
        ),
        deleted_target_union=deleted_target_union,
        v4_hashes_gate=v4_hashes_gate,
        dense_delete_sql=dense_delete_sql,
        dense_dependency_sql=dense_dependency_sql,
        dense_empty_guard_sql=dense_empty_guard_sql,
        dense_deleted_count_expr=dense_deleted_count_expr,
    )


async def _empty_snapshot_history_keys(
    executor: Any,
    *,
    schema_name: str,
    snapshot_keys: Sequence[int],
    batch_rows: int,
    building_max_age_seconds: int,
    abandonment_token: str | None = None,
) -> list[int]:
    """Delete one bounded legacy batch, retaining layouts with remaining rows."""

    catalog_rows = await executor.all(
        "SELECT to_regclass(:relation) IS NOT NULL AS installed",
        relation=f"{_quote_ident(schema_name)}.ptg2_snapshot_lifecycle_writer",
    )
    if not _row_mapping(catalog_rows[0])["installed"]:
        return list(snapshot_keys)
    selected_keys = list(snapshot_keys[:batch_rows])
    if not selected_keys:
        return []
    history_results = await executor.all(
        f"""
        SELECT snapshot_key,
               {_quote_ident(schema_name)}.delete_ptg_snapshot_history(
                   snapshot_key, :batch_rows, :building_max_age_seconds,
                   :abandonment_token
               ) AS empty
          FROM unnest(CAST(:snapshot_keys AS bigint[])) AS selected(snapshot_key)
        """,
        snapshot_keys=selected_keys,
        batch_rows=max(1, batch_rows // len(selected_keys)),
        building_max_age_seconds=building_max_age_seconds,
        abandonment_token=abandonment_token,
    )
    return [
        int(_row_mapping(history_result)["snapshot_key"])
        for history_result in history_results
        if _row_mapping(history_result)["empty"]
    ]


def _v4_abandonment_chunks(
    values: Sequence[bytes],
    batch_rows: int,
) -> Iterable[tuple[bytes, ...]]:
    for offset in range(0, len(values), batch_rows):
        yield tuple(values[offset : offset + batch_rows])


def _v4_abandonment_remaining_seconds(
    deadline: float,
    monotonic: Callable[[], float],
) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise PTG2SharedLayoutAbandonmentDeferred("bounded PTG V4 abandonment reached its time budget")
    return remaining


async def _set_v4_abandonment_statement_timeout(
    executor: Any,
    *,
    deadline: float,
    monotonic: Callable[[], float],
    statement_timeout_seconds: float,
) -> None:
    remaining = _v4_abandonment_remaining_seconds(deadline, monotonic)
    timeout_milliseconds = max(
        int(min(remaining, statement_timeout_seconds) * 1_000),
        1,
    )
    await executor.all(
        "SELECT set_config('statement_timeout', :timeout_value, true)",
        timeout_value=f"{timeout_milliseconds}ms",
    )


def _is_v4_abandonment_statement_timeout(error: BaseException) -> bool:
    error_names = {
        type(error).__name__,
        type(getattr(error, "orig", None)).__name__,
        type(getattr(getattr(error, "orig", None), "__cause__", None)).__name__,
    }
    return (
        bool(error_names & {"QueryCanceledError", "QueryCanceled", "OperationalError"})
        and "statement timeout" in str(error).lower()
    )


async def _owned_v4_mapping_hashes(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
) -> set[bytes]:
    """Read exact mapping hashes in deterministic bounded keyset batches."""

    schema = _quote_ident(context.schema_name)
    finalizer_mapping_unions = (
        f"""
                    UNION
                    SELECT pack.map_block_hash
                      FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE)} AS pack
                     WHERE pack.snapshot_key = :snapshot_key
                    UNION
                    SELECT target.block_hash
                      FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS target
                     WHERE target.snapshot_key = :snapshot_key
        """
        if context.finalizer_tables_available
        else ""
    )
    block_hashes: set[bytes] = set()
    last_hash = b""
    while True:
        _v4_abandonment_remaining_seconds(context.deadline, context.monotonic)
        mapping_records = await executor.all(
            f"""
            SELECT owned.block_hash
              FROM (
                    SELECT mapping.block_hash
                      FROM {schema}.ptg2_v3_snapshot_block AS mapping
                     WHERE mapping.snapshot_key = :snapshot_key
                    {finalizer_mapping_unions}
              ) AS owned
             WHERE owned.block_hash > :last_hash
            ORDER BY owned.block_hash
             LIMIT :batch_rows
            """,
            snapshot_key=context.snapshot_key,
            last_hash=last_hash,
            batch_rows=context.batch_rows,
        )
        if not mapping_records:
            break
        batch_hashes = tuple(
            bytes(_row_mapping(mapping_record).get("block_hash") or b"") for mapping_record in mapping_records
        )
        if (
            any(len(block_hash) != 32 for block_hash in batch_hashes)
            or tuple(sorted(set(batch_hashes))) != batch_hashes
            or batch_hashes[0] <= last_hash
        ):
            raise RuntimeError("owned PTG V4 mapping hash order is invalid")
        block_hashes.update(batch_hashes)
        last_hash = batch_hashes[-1]
        if len(mapping_records) < context.batch_rows:
            break
    return block_hashes


async def _owned_v4_stored_bytes(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    block_hashes: Sequence[bytes],
) -> int:
    """Resolve referenced CAS bytes under the aggregate lifecycle fence."""

    schema = _quote_ident(context.schema_name)
    stored_bytes = 0
    for hash_batch in _v4_abandonment_chunks(
        block_hashes,
        context.batch_rows,
    ):
        _v4_abandonment_remaining_seconds(
            context.deadline,
            context.monotonic,
        )
        block_records = await executor.all(
            f"""
            SELECT block_hash, stored_byte_count
              FROM {schema}.ptg2_v3_block
             WHERE block_hash = ANY(CAST(:block_hashes AS bytea[]))
             ORDER BY block_hash
            """,
            block_hashes=list(hash_batch),
        )
        if len(block_records) != len(hash_batch):
            raise RuntimeError("PTG V4 layout references a missing CAS block")
        stored_bytes += sum(
            int(_row_mapping(block_record).get("stored_byte_count") or 0) for block_record in block_records
        )
    return stored_bytes


async def _owned_v4_build_pin_token(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
) -> str | None:
    """Return the sole exact build-pin owner or reject ambiguous ownership."""

    schema = _quote_ident(context.schema_name)
    owner_records = await executor.all(
        f"""
        SELECT DISTINCT pin.build_token
          FROM {schema}.ptg2_block_build_pin AS pin
         WHERE pin.snapshot_key = :snapshot_key
         ORDER BY pin.build_token
         LIMIT 2
        """,
        snapshot_key=context.snapshot_key,
    )
    if len(owner_records) > 1:
        raise RuntimeError("owned PTG V4 build-pin ownership is ambiguous")
    if not owner_records:
        return None
    build_pin_token = str(_row_mapping(owner_records[0]).get("build_token") or "")
    if not build_pin_token or _owned_v4_abandonment_token(build_pin_token) != _owned_v4_abandonment_token(
        context.build_token
    ):
        raise RuntimeError("owned PTG V4 build-pin owner changed")
    return build_pin_token


async def _owned_v4_inventory(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
) -> _OwnedV4AbandonmentInventory | None:
    """Inventory one still-owned building layout without reading payloads."""

    await _set_v4_abandonment_statement_timeout(
        executor,
        deadline=context.deadline,
        monotonic=context.monotonic,
        statement_timeout_seconds=context.statement_timeout_seconds,
    )
    if not await _is_owned_v4_layout_locked(
        executor,
        schema_name=context.schema_name,
        snapshot_key=context.snapshot_key,
        build_token=context.build_token,
        claim_abandonment=True,
        finalizer_tables_available=context.finalizer_tables_available,
    ):
        return None
    block_hashes = await _owned_v4_mapping_hashes(
        executor,
        context=context,
    )
    block_hashes.update(
        await _v4_reachable_hashes(
            executor,
            schema_name=context.schema_name,
            snapshot_keys=(context.snapshot_key,),
        )
    )
    ordered_hashes = tuple(sorted(block_hashes))
    return _OwnedV4AbandonmentInventory(
        block_hashes=ordered_hashes,
        stored_bytes=await _owned_v4_stored_bytes(
            executor,
            context=context,
            block_hashes=ordered_hashes,
        ),
        abandonment_token=_owned_v4_abandonment_token(context.build_token),
        build_pin_token=await _owned_v4_build_pin_token(
            executor,
            context=context,
        ),
        finalizer_tables_available=context.finalizer_tables_available,
        code_dict_tables_available=context.code_dict_tables_available,
    )


async def _queue_owned_v4_candidate_batch(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    block_hashes: Sequence[bytes],
) -> int:
    """Queue one checked hash batch under the aggregate lifecycle fence."""

    await _set_v4_abandonment_statement_timeout(
        executor,
        deadline=context.deadline,
        monotonic=context.monotonic,
        statement_timeout_seconds=context.statement_timeout_seconds,
    )
    if not await _is_owned_v4_layout_locked(
        executor,
        schema_name=context.schema_name,
        snapshot_key=context.snapshot_key,
        build_token=context.build_token,
        claim_abandonment=True,
        finalizer_tables_available=context.finalizer_tables_available,
    ):
        raise RuntimeError("owned PTG V4 layout changed during abandonment")
    schema = _quote_ident(context.schema_name)
    locked_rows = await executor.all(
        f"""
        SELECT block_hash
          FROM {schema}.ptg2_v3_block
         WHERE block_hash = ANY(CAST(:block_hashes AS bytea[]))
         ORDER BY block_hash
        """,
        block_hashes=list(block_hashes),
    )
    if len(locked_rows) != len(block_hashes):
        raise RuntimeError("PTG V4 layout references a missing CAS block")
    await executor.status(
        f"""
        INSERT INTO {schema}.ptg2_v3_gc_candidate AS candidate
            (block_hash, eligible_at, queued_at)
        SELECT requested.block_hash,
               transaction_timestamp()
                   + (:grace_seconds * INTERVAL '1 second'),
               transaction_timestamp()
          FROM unnest(CAST(:block_hashes AS bytea[]))
                   AS requested(block_hash)
        ON CONFLICT (block_hash) DO UPDATE
            SET eligible_at = GREATEST(
                candidate.eligible_at,
                EXCLUDED.eligible_at
            )
        """,
        block_hashes=list(block_hashes),
        grace_seconds=context.grace_seconds,
    )
    return len(block_hashes)


async def _delete_owned_v4_dense_batch(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    table_name: str,
) -> int:
    """Delete one bounded dense-table batch while ownership remains exact."""

    await _set_v4_abandonment_statement_timeout(
        executor,
        deadline=context.deadline,
        monotonic=context.monotonic,
        statement_timeout_seconds=context.statement_timeout_seconds,
    )
    if not await _is_owned_v4_layout_locked(
        executor,
        schema_name=context.schema_name,
        snapshot_key=context.snapshot_key,
        build_token=context.build_token,
        claim_abandonment=True,
        finalizer_tables_available=context.finalizer_tables_available,
    ):
        raise RuntimeError("owned PTG V4 layout changed during abandonment")
    schema = _quote_ident(context.schema_name)
    table = _quote_ident(table_name)
    deleted_rows = await executor.all(
        f"""
        WITH selected AS MATERIALIZED (
            SELECT tableoid,
                   ctid
              FROM {schema}.{table}
             WHERE snapshot_key = :snapshot_key
             ORDER BY ctid
             LIMIT :batch_rows
             FOR UPDATE
        )
        DELETE FROM {schema}.{table} AS payload
         USING selected
         WHERE payload.snapshot_key = :snapshot_key
           AND payload.tableoid = selected.tableoid
           AND payload.ctid = selected.ctid
        RETURNING 1
        """,
        snapshot_key=context.snapshot_key,
        batch_rows=context.batch_rows,
    )
    return len(deleted_rows)


def _delete_v4_pin_batch_sql(schema: str) -> str:
    """Return the atomic exact-owner pin queue/delete statement."""

    return f"""
        WITH selected AS MATERIALIZED (
            SELECT pin.pin_token, pin.block_hash
              FROM {schema}.ptg2_block_build_pin AS pin
             WHERE pin.snapshot_key = :snapshot_key
               AND pin.build_token = :build_pin_token
             ORDER BY pin.pin_token, pin.block_hash
             LIMIT :batch_rows
             FOR UPDATE
        ),
        locked_blocks AS MATERIALIZED (
            SELECT block.block_hash
              FROM {schema}.ptg2_v3_block AS block
             WHERE block.block_hash IN (
                    SELECT DISTINCT selected.block_hash FROM selected
             )
             ORDER BY block.block_hash
        ),
        queued AS (
            INSERT INTO {schema}.ptg2_v3_gc_candidate AS candidate
                (block_hash, eligible_at, queued_at)
            SELECT locked.block_hash,
                   transaction_timestamp()
                       + (:grace_seconds * INTERVAL '1 second'),
                   transaction_timestamp()
              FROM locked_blocks AS locked
            ON CONFLICT (block_hash) DO UPDATE
                SET eligible_at = GREATEST(
                    candidate.eligible_at,
                    EXCLUDED.eligible_at
                )
            RETURNING block_hash
        ),
        deleted AS (
            DELETE FROM {schema}.ptg2_block_build_pin AS pin
             USING selected
             WHERE pin.snapshot_key = :snapshot_key
               AND pin.build_token = :build_pin_token
               AND pin.pin_token = selected.pin_token
               AND pin.block_hash = selected.block_hash
               AND (SELECT COUNT(*) FROM locked_blocks) =
                   (SELECT COUNT(DISTINCT block_hash) FROM selected)
               AND (SELECT COUNT(*) FROM queued) =
                   (SELECT COUNT(*) FROM locked_blocks)
            RETURNING 1
        )
        SELECT (SELECT COUNT(*) FROM selected) AS selected_rows,
               (SELECT COUNT(DISTINCT block_hash) FROM selected)
                   AS selected_hashes,
               (SELECT COUNT(*) FROM locked_blocks) AS resolved_hashes,
               (SELECT COUNT(*) FROM queued) AS queued_hashes,
               (SELECT COUNT(*) FROM deleted) AS deleted_rows
    """


async def _delete_v4_pin_batch(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    build_pin_token: str,
) -> int:
    """Queue and delete one exact-owner build-pin batch atomically."""

    await _set_v4_abandonment_statement_timeout(
        executor,
        deadline=context.deadline,
        monotonic=context.monotonic,
        statement_timeout_seconds=context.statement_timeout_seconds,
    )
    if not await _is_owned_v4_layout_locked(
        executor,
        schema_name=context.schema_name,
        snapshot_key=context.snapshot_key,
        build_token=context.build_token,
        claim_abandonment=True,
        finalizer_tables_available=context.finalizer_tables_available,
    ):
        raise RuntimeError("owned PTG V4 layout changed during abandonment")
    if _owned_v4_abandonment_token(build_pin_token) != _owned_v4_abandonment_token(context.build_token):
        raise RuntimeError("owned PTG V4 build-pin owner changed")
    schema = _quote_ident(context.schema_name)
    result_records = await executor.all(
        _delete_v4_pin_batch_sql(schema),
        snapshot_key=context.snapshot_key,
        build_pin_token=build_pin_token,
        batch_rows=context.batch_rows,
        grace_seconds=context.grace_seconds,
    )
    result_by_field = _row_mapping(result_records[0] if result_records else None)
    selected_rows = int(result_by_field.get("selected_rows") or 0)
    selected_hashes = int(result_by_field.get("selected_hashes") or 0)
    if int(result_by_field.get("resolved_hashes") or 0) != selected_hashes:
        raise RuntimeError("PTG V4 build pin references a missing CAS block")
    if int(result_by_field.get("queued_hashes") or 0) != selected_hashes:
        raise RuntimeError("owned PTG V4 build-pin candidate queue is incomplete")
    deleted_rows = int(result_by_field.get("deleted_rows") or 0)
    if deleted_rows != selected_rows:
        raise RuntimeError("owned PTG V4 build-pin cleanup changed")
    return deleted_rows


async def _current_owned_v4_hashes(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
) -> tuple[bytes, ...]:
    """Return the current exact relational and packed-map reachability."""

    current_hashes = await _owned_v4_mapping_hashes(
        executor,
        context=context,
    )
    current_hashes.update(
        await _v4_reachable_hashes(
            executor,
            schema_name=context.schema_name,
            snapshot_keys=(context.snapshot_key,),
        )
    )
    return tuple(sorted(current_hashes))


async def _assert_owned_v4_candidates_complete(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    block_hashes: Sequence[bytes],
) -> None:
    """Require every inventory hash to remain present and queued."""

    schema = _quote_ident(context.schema_name)
    for hash_batch in _v4_abandonment_chunks(
        block_hashes,
        context.batch_rows,
    ):
        candidate_rows = await executor.all(
            f"""
            SELECT candidate.block_hash
              FROM {schema}.ptg2_v3_gc_candidate AS candidate
              JOIN {schema}.ptg2_v3_block AS block
                ON block.block_hash = candidate.block_hash
             WHERE candidate.block_hash = ANY(CAST(:block_hashes AS bytea[]))
             ORDER BY candidate.block_hash
             FOR UPDATE OF candidate
            """,
            block_hashes=list(hash_batch),
        )
        if len(candidate_rows) != len(hash_batch):
            raise RuntimeError("owned PTG V4 abandonment candidate queue is incomplete")


async def _require_owned_v4_dense_cleanup(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
) -> None:
    """Require every snapshot-local dense table to be empty."""

    schema = _quote_ident(context.schema_name)
    dense_tables = (
        (*PTG2_V3_DENSE_LAYOUT_TABLES, *PTG2_CODE_DICT_SNAPSHOT_TABLES)
        if context.code_dict_tables_available
        else PTG2_V3_DENSE_LAYOUT_TABLES
    )
    dense_counts = await executor.all(
        f"""
        SELECT table_name, row_count
          FROM (
                {
            " UNION ALL ".join(
                f"SELECT '{table_name}'::text AS table_name, "
                f"COUNT(*)::bigint AS row_count "
                f"FROM {schema}.{_quote_ident(table_name)} "
                f"WHERE snapshot_key = :snapshot_key"
                for table_name in dense_tables
            )
        }
          ) AS dense_counts
         WHERE row_count <> 0
        """,
        snapshot_key=context.snapshot_key,
    )
    if dense_counts:
        raise RuntimeError("owned PTG V4 dense cleanup is incomplete")


async def _delete_owned_v4_layout(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    abandonment_token: str,
) -> None:
    """Delete the exact empty layout while its durable owner token matches."""

    schema = _quote_ident(context.schema_name)
    deleted = await executor.status(
        f"""
        DELETE FROM {schema}.ptg2_v3_snapshot_layout AS layout
         WHERE layout.snapshot_key = :snapshot_key
           AND layout.generation = :generation
           AND layout.state = 'building'
           AND layout.build_token = :abandonment_token
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v3_snapshot_binding AS binding
                 WHERE binding.snapshot_key = layout.snapshot_key
           )
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_block_build_pin AS pin
                 WHERE pin.snapshot_key = layout.snapshot_key
           )
        """,
        snapshot_key=context.snapshot_key,
        generation=PTG2_V4_SHARED_GENERATION,
        abandonment_token=abandonment_token,
    )
    if int(deleted or 0) != 1:
        raise RuntimeError("owned PTG V4 layout changed during abandonment")


async def _finalize_owned_v4_abandonment(
    executor: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    inventory: _OwnedV4AbandonmentInventory,
) -> PTG2SharedLayoutGCStats:
    """Fence reachability, candidates, dense rows, and exact layout deletion."""

    await _set_v4_abandonment_statement_timeout(
        executor,
        deadline=context.deadline,
        monotonic=context.monotonic,
        statement_timeout_seconds=context.statement_timeout_seconds,
    )
    if not await _is_owned_v4_layout_locked(
        executor,
        schema_name=context.schema_name,
        snapshot_key=context.snapshot_key,
        build_token=context.build_token,
        claim_abandonment=True,
        finalizer_tables_available=context.finalizer_tables_available,
    ):
        raise RuntimeError("owned PTG V4 layout changed during abandonment")
    if (
        await _current_owned_v4_hashes(
            executor,
            context=context,
        )
        != inventory.block_hashes
    ):
        raise RuntimeError("owned PTG V4 layout reachability changed during abandonment")
    await _assert_owned_v4_candidates_complete(
        executor,
        context=context,
        block_hashes=inventory.block_hashes,
    )
    await _require_owned_v4_dense_cleanup(
        executor,
        context=context,
    )
    empty_keys = await _empty_snapshot_history_keys(
        executor,
        schema_name=context.schema_name,
        snapshot_keys=(context.snapshot_key,),
        batch_rows=context.batch_rows,
        building_max_age_seconds=PTG2_V3_BUILDING_MAX_AGE_SECONDS_DEFAULT,
        abandonment_token=inventory.abandonment_token,
    )
    if not empty_keys:
        return PTG2SharedLayoutGCStats()
    await _delete_owned_v4_layout(
        executor,
        context=context,
        abandonment_token=inventory.abandonment_token,
    )
    return PTG2SharedLayoutGCStats(
        logical_layout_count=1,
        candidate_hash_count=len(inventory.block_hashes),
        stored_bytes=inventory.stored_bytes,
    )


async def _run_owned_v4_abandonment_step(
    operation: Callable[[Any], Any],
    step_guard: Callable[[Any], Any] | None = None,
) -> Any:
    """Run one independently committable failed-layout cleanup step."""

    async with db.acquire() as connection:
        if step_guard is not None:
            await step_guard(connection)
        return await operation(connection)


def _owned_v4_abandonment_context(
    *,
    schema_name: str | None,
    snapshot_key: int,
    build_token: str,
    grace_seconds: int | None,
    options: PTG2V4AbandonmentOptions | None,
) -> _OwnedV4AbandonmentContext:
    """Normalize public cleanup controls into one immutable execution context."""

    controls = options or PTG2V4AbandonmentOptions()
    monotonic = controls.monotonic
    return _OwnedV4AbandonmentContext(
        schema_name=resolve_ptg2_schema(schema_name),
        snapshot_key=int(snapshot_key),
        build_token=str(build_token),
        batch_rows=_v4_abandonment_batch_rows(controls.batch_rows),
        deadline=(monotonic() + _v4_abandonment_timeout_seconds(controls.timeout_seconds)),
        statement_timeout_seconds=(_v4_abandonment_statement_timeout_seconds(controls.statement_timeout_seconds)),
        monotonic=monotonic,
        grace_seconds=_block_gc_grace_seconds(grace_seconds),
    )


async def _checked_owned_v4_inventory(
    connection: Any,
    context: _OwnedV4AbandonmentContext,
) -> _OwnedV4AbandonmentInventory | None:
    """Validate migrations before inventorying the exact owned layout."""

    if not await _has_shared_tables(
        connection,
        context.schema_name,
        require_shared=True,
    ):
        raise RuntimeError("owned PTG V4 abandonment requires shared tables")
    if not await _has_v4_map_tables(connection, context.schema_name):
        raise RuntimeError("owned PTG V4 abandonment requires V4 map tables")
    finalizer_tables_available = await _has_v4_finalizer_map_tables(connection, context.schema_name)
    code_dict_tables_available = await _has_code_dict_tables(connection, context.schema_name)
    return await _owned_v4_inventory(
        connection,
        context=replace(
            context,
            finalizer_tables_available=finalizer_tables_available,
            code_dict_tables_available=code_dict_tables_available,
        ),
    )


async def _run_owned_v4_step(
    operation: Callable[[Any], Any],
    *,
    context: _OwnedV4AbandonmentContext,
    executor: Any | None,
    step_guard: Callable[[Any], Any] | None,
) -> Any:
    """Run a bounded step on the caller transaction or a fresh connection."""

    _v4_abandonment_remaining_seconds(
        context.deadline,
        context.monotonic,
    )

    async def fenced_step(connection: Any) -> Any:
        """Keep CAS stable until the exact-owner cleanup step commits."""
        timeout = min(
            _v4_abandonment_remaining_seconds(context.deadline, context.monotonic),
            context.statement_timeout_seconds,
        )
        await acquire_ptg2_source_lifecycle_lock(
            connection,
            source_key=f"layout_{context.build_token}",
            statement_timeout=f"{max(1, int(timeout * 1000))}ms",
        )
        if step_guard is not None:
            await step_guard(connection)
        return await operation(connection)

    if executor is not None:
        return await fenced_step(executor)
    return await _run_owned_v4_abandonment_step(fenced_step)


async def _queue_owned_v4_candidates(
    *,
    context: _OwnedV4AbandonmentContext,
    inventory: _OwnedV4AbandonmentInventory,
    executor: Any | None,
    progress_callback: Callable[[str, int], None] | None,
    step_guard: Callable[[Any], Any] | None,
) -> None:
    """Queue every inventory hash in independently committable batches."""

    for hash_batch in _v4_abandonment_chunks(
        inventory.block_hashes,
        context.batch_rows,
    ):
        queued = await _run_owned_v4_step(
            lambda connection, hash_batch=hash_batch: _queue_owned_v4_candidate_batch(
                connection,
                context=context,
                block_hashes=hash_batch,
            ),
            context=context,
            executor=executor,
            step_guard=step_guard,
        )
        if progress_callback is not None:
            progress_callback("candidate_hashes", int(queued))


async def _delete_owned_v4_dense_rows(
    *,
    context: _OwnedV4AbandonmentContext,
    executor: Any | None,
    progress_callback: Callable[[str, int], None] | None,
    step_guard: Callable[[Any], Any] | None,
) -> None:
    """Delete every dense layout table in restartable bounded batches."""

    dense_tables = (
        (*PTG2_V3_DENSE_LAYOUT_TABLES, *PTG2_CODE_DICT_SNAPSHOT_TABLES)
        if context.code_dict_tables_available
        else PTG2_V3_DENSE_LAYOUT_TABLES
    )
    for table_name in dense_tables:
        while True:
            deleted = await _run_owned_v4_step(
                lambda connection, table_name=table_name: _delete_owned_v4_dense_batch(
                    connection,
                    context=context,
                    table_name=table_name,
                ),
                context=context,
                executor=executor,
                step_guard=step_guard,
            )
            if progress_callback is not None and deleted:
                progress_callback("dense_rows", int(deleted))
            if deleted < context.batch_rows:
                break
        if progress_callback is not None:
            progress_callback("dense_tables", 1)


async def _delete_owned_v4_build_pins(
    *,
    context: _OwnedV4AbandonmentContext,
    inventory: _OwnedV4AbandonmentInventory,
    executor: Any | None,
    progress_callback: Callable[[str, int], None] | None,
    step_guard: Callable[[Any], Any] | None,
) -> None:
    """Delete every exact-owner build pin in restartable bounded batches."""

    if inventory.build_pin_token is None:
        return
    while True:
        deleted = await _run_owned_v4_step(
            lambda connection: _delete_v4_pin_batch(
                connection,
                context=context,
                build_pin_token=inventory.build_pin_token or "",
            ),
            context=context,
            executor=executor,
            step_guard=step_guard,
        )
        if progress_callback is not None and deleted:
            progress_callback("build_pins", int(deleted))
        if deleted < context.batch_rows:
            return


async def _finalize_owned_v4_step(
    connection: Any,
    *,
    context: _OwnedV4AbandonmentContext,
    inventory: _OwnedV4AbandonmentInventory,
    finalize_callback: Callable[[Any, PTG2SharedLayoutGCStats], Any] | None,
) -> PTG2SharedLayoutGCStats:
    stats = await _finalize_owned_v4_abandonment(
        connection,
        context=context,
        inventory=inventory,
    )
    if finalize_callback is not None and stats.logical_layout_count:
        await finalize_callback(connection, stats)
    return stats


async def _execute_owned_v4_abandonment(
    *,
    context: _OwnedV4AbandonmentContext,
    executor: Any | None,
    progress_callback: Callable[[str, int], None] | None,
    callbacks: PTG2V4AbandonmentCallbacks,
) -> PTG2SharedLayoutGCStats:
    """Execute the bounded candidate, pin, dense-row, and layout steps."""

    inventory = await _run_owned_v4_step(
        lambda connection: _checked_owned_v4_inventory(connection, context),
        context=context,
        executor=executor,
        step_guard=callbacks.step_guard,
    )
    if inventory is None:
        return PTG2SharedLayoutGCStats()
    context = replace(
        context,
        finalizer_tables_available=inventory.finalizer_tables_available,
        code_dict_tables_available=inventory.code_dict_tables_available,
    )
    await _queue_owned_v4_candidates(
        context=context,
        inventory=inventory,
        executor=executor,
        progress_callback=progress_callback,
        step_guard=callbacks.step_guard,
    )
    await _delete_owned_v4_build_pins(
        context=context,
        inventory=inventory,
        executor=executor,
        progress_callback=progress_callback,
        step_guard=callbacks.step_guard,
    )
    await _delete_owned_v4_dense_rows(
        context=context,
        executor=executor,
        progress_callback=progress_callback,
        step_guard=callbacks.step_guard,
    )
    stats = await _run_owned_v4_step(
        lambda connection: _finalize_owned_v4_step(
            connection,
            context=context,
            inventory=inventory,
            finalize_callback=callbacks.finalize,
        ),
        context=context,
        executor=executor,
        step_guard=callbacks.step_guard,
    )
    if not stats.logical_layout_count:
        raise PTG2SharedLayoutAbandonmentDeferred("bounded PTG V4 history cleanup committed; resume the remaining rows")
    if progress_callback is not None:
        progress_callback("layouts", stats.logical_layout_count)
    return stats


async def abandon_owned_v4_layout(
    *,
    schema_name: str | None = None,
    snapshot_key: int,
    build_token: str,
    executor: Any | None = None,
    grace_seconds: int | None = None,
    progress_callback: Callable[[str, int], None] | None = None,
    options: PTG2V4AbandonmentOptions | None = None,
    callbacks: PTG2V4AbandonmentCallbacks | None = None,
) -> PTG2SharedLayoutGCStats:
    """Bound and resume exact failed V4 cleanup without deleting CAS payloads."""

    context = _owned_v4_abandonment_context(
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
        grace_seconds=grace_seconds,
        options=options,
    )
    try:
        return await _execute_owned_v4_abandonment(
            context=context,
            executor=executor,
            progress_callback=progress_callback,
            callbacks=callbacks or PTG2V4AbandonmentCallbacks(),
        )
    except Exception as error:
        if _is_v4_abandonment_statement_timeout(error):
            raise PTG2SharedLayoutAbandonmentDeferred("bounded PTG V4 abandonment statement timed out") from error
        raise


async def _lock_cleanup_layout_keys(
    executor: Any,
    *,
    schema_name: str,
    building_max_age_seconds: int,
    max_layouts: int,
    layout_keys: Sequence[int] | None,
) -> list[int]:
    """Lock one bounded eligible layout set before removing snapshot payloads."""

    locked_rows = await executor.all(
        _lock_layouts_sql(schema_name),
        cleanup_generations=list(PTG2_V3_CLEANUP_GENERATIONS),
        building_max_age_seconds=building_max_age_seconds,
        layout_limit=max_layouts,
        restrict_layout_keys=layout_keys is not None,
        layout_keys=list(layout_keys or ()),
    )
    return [
        int(_row_mapping(locked_layout_row).get("snapshot_key"))
        for locked_layout_row in locked_rows
        if _row_mapping(locked_layout_row).get("snapshot_key") is not None
    ]


async def _unpartitioned_v4_dense_tables(
    executor: Any,
    schema_name: str,
    *,
    v4_tables_available: bool,
    finalizer_tables_available: bool,
) -> tuple[str, ...]:
    """Return installed unpartitioned V4 dense child tables safe for direct batch DELETE."""

    candidate_tables: list[str] = []
    if v4_tables_available:
        candidate_tables.extend(PTG2_V4_DENSE_GRAPH_TABLES)
    if finalizer_tables_available:
        candidate_tables.extend(PTG2_V4_DENSE_FINALIZER_TABLES)
    if not candidate_tables:
        return ()
    catalog_rows = await executor.all(
        """
        SELECT cls.relname AS table_name
          FROM pg_catalog.pg_class AS cls
          JOIN pg_catalog.pg_namespace AS ns
            ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relname = ANY(CAST(:table_names AS text[]))
           AND cls.relkind = 'r'
           AND NOT EXISTS (
                SELECT 1
                  FROM information_schema.triggers AS trg
                 WHERE trg.trigger_schema = :schema_name
                   AND trg.event_object_table = cls.relname
                   AND trg.event_manipulation = 'DELETE'
                   AND trg.action_timing = 'BEFORE'
                   AND trg.trigger_name IN (
                       'ptg2_v4_finalizer_map_target_mutation_guard',
                       'ptg2_v4_npi_scope_guard',
                       'ptg2_v4_provider_set_npi_prefix_guard',
                       'ptg2_v4_provider_component_guard',
                       'ptg2_v4_pattern_guard',
                       'ptg2_v4_snapshot_map_pack_guard'
                   )
           )
        """,
        schema_name=schema_name,
        table_names=candidate_tables,
    )
    present_tables = {
        str(_row_mapping(catalog_row).get("table_name") or "")
        for catalog_row in catalog_rows
        if _row_mapping(catalog_row).get("table_name")
    }
    return tuple(table_name for table_name in PTG2_V4_DENSE_LAYOUT_TABLES if table_name in present_tables)


async def _resolve_release_layout_inputs(
    executor: Any,
    schema_name: str,
    layout_keys: Sequence[int],
) -> tuple[bool, bool, tuple[str, ...], list[int], list[bytes]]:
    """Inspect installed V4/code-dict tables and resolve per-layout V4 block hashes."""

    v4_tables_available = await _has_v4_map_tables(executor, schema_name)
    finalizer_tables_available = await _has_v4_finalizer_map_tables(executor, schema_name)
    code_dict_tables_available = await _has_code_dict_tables(executor, schema_name)
    if finalizer_tables_available and not v4_tables_available:
        raise RuntimeError("PTG V4 finalizer map GC requires base V4 map tables")
    v4_dense_tables = await _unpartitioned_v4_dense_tables(
        executor,
        schema_name,
        v4_tables_available=v4_tables_available,
        finalizer_tables_available=finalizer_tables_available,
    )
    v4_keys, v4_hashes = await _v4_reachable_pairs_for_layouts(
        executor,
        schema_name=schema_name,
        snapshot_keys=layout_keys,
        v4_tables_available=v4_tables_available,
        finalizer_tables_available=finalizer_tables_available,
    )
    return finalizer_tables_available, code_dict_tables_available, v4_dense_tables, v4_keys, v4_hashes


def _release_layout_step_result(
    aggregate_records: Sequence[Any],
    *,
    locked_count: int,
    empty_count: int,
    max_layouts: int,
) -> tuple[PTG2SharedLayoutGCStats, bool]:
    aggregate_record = _row_mapping(aggregate_records[0]) if aggregate_records else {}
    released_count = int(aggregate_record.get("logical_layout_count") or 0)
    dense_deleted_count = int(aggregate_record.get("dense_deleted_count") or 0)
    stats = PTG2SharedLayoutGCStats(
        logical_layout_count=released_count,
        candidate_hash_count=int(aggregate_record.get("candidate_hash_count") or 0),
        stored_bytes=int(aggregate_record.get("stored_bytes") or 0),
    )
    has_more_work = (
        empty_count < locked_count
        or (released_count < empty_count and dense_deleted_count > 0)
        or (released_count > 0 and locked_count >= max_layouts)
    )
    return stats, has_more_work


async def _release_layouts_ready_step(
    executor: Any,
    *,
    schema_name: str,
    building_max_age_seconds: int,
    grace_seconds: int,
    max_layouts: int,
    layout_keys: Sequence[int] | None,
    dense_batch_rows: int | None = None,
) -> tuple[PTG2SharedLayoutGCStats, bool]:
    """Run one bounded layout release step and report whether more layout work remains."""

    locked_keys = await _lock_cleanup_layout_keys(
        executor,
        schema_name=schema_name,
        building_max_age_seconds=building_max_age_seconds,
        max_layouts=max_layouts,
        layout_keys=layout_keys,
    )
    if not locked_keys:
        return PTG2SharedLayoutGCStats(), False
    batch_rows = _v4_abandonment_batch_rows(dense_batch_rows)
    empty_history_keys = await _empty_snapshot_history_keys(
        executor,
        schema_name=schema_name,
        snapshot_keys=locked_keys,
        batch_rows=batch_rows,
        building_max_age_seconds=building_max_age_seconds,
    )
    if not empty_history_keys:
        return PTG2SharedLayoutGCStats(), True
    finalizer_ok, code_dict_ok, v4_dense_tables, v4_keys, v4_hashes = await _resolve_release_layout_inputs(
        executor, schema_name, empty_history_keys
    )
    aggregate_records = await executor.all(
        _release_layouts_sql(
            schema_name,
            finalizer_tables_available=finalizer_ok,
            code_dict_tables_available=code_dict_ok,
            v4_dense_tables=v4_dense_tables,
        ),
        layout_keys=empty_history_keys,
        cleanup_generations=list(PTG2_V3_CLEANUP_GENERATIONS),
        building_max_age_seconds=building_max_age_seconds,
        grace_seconds=grace_seconds,
        v4_block_snapshot_keys=v4_keys,
        v4_block_hashes=v4_hashes,
        dense_batch_rows=batch_rows,
    )
    return _release_layout_step_result(
        aggregate_records,
        locked_count=len(locked_keys),
        empty_count=len(empty_history_keys),
        max_layouts=max_layouts,
    )


async def _release_layouts_ready(
    executor: Any,
    *,
    schema_name: str,
    building_max_age_seconds: int,
    grace_seconds: int,
    max_layouts: int,
    layout_keys: Sequence[int] | None,
    dense_batch_rows: int | None = None,
) -> PTG2SharedLayoutGCStats:
    """Queue reachable CAS and release only layouts whose payload batches are empty."""

    stats, _has_more = await _release_layouts_ready_step(
        executor,
        schema_name=schema_name,
        building_max_age_seconds=building_max_age_seconds,
        grace_seconds=grace_seconds,
        max_layouts=max_layouts,
        layout_keys=layout_keys,
        dense_batch_rows=dense_batch_rows,
    )
    return stats


async def _release_unbound_layouts_step(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    building_max_age_seconds: int | None = None,
    grace_seconds: int | None = None,
    max_layouts: int | None = None,
    require_shared: bool = False,
    layout_keys: Sequence[int] | None = None,
) -> tuple[PTG2SharedLayoutGCStats, bool]:
    """Run one transactionally fenced layout release step for single or drain callers."""

    schema_name = resolve_ptg2_schema(schema_name)
    building_age = _building_max_age_seconds(building_max_age_seconds)
    grace = _block_gc_grace_seconds(grace_seconds)
    layout_limit = _layout_batch_rows(max_layouts)

    async def _run(connection: Any) -> tuple[PTG2SharedLayoutGCStats, bool]:
        if not await _has_shared_tables(
            connection,
            schema_name,
            require_shared=require_shared,
        ):
            return PTG2SharedLayoutGCStats(tables_available=False), False
        if layout_limit == 0:
            return PTG2SharedLayoutGCStats(), False
        return await _release_layouts_ready_step(
            connection,
            schema_name=schema_name,
            building_max_age_seconds=building_age,
            grace_seconds=grace,
            max_layouts=layout_limit,
            layout_keys=layout_keys,
        )

    if executor is not None and executor is not db:
        return await _run(executor)
    async with db.acquire() as connection:
        await acquire_ptg2_lifecycle_lock(connection)
        return await _run(connection)


async def release_unbound_ptg2_shared_layouts(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    building_max_age_seconds: int | None = None,
    grace_seconds: int | None = None,
    max_layouts: int | None = None,
    require_shared: bool = False,
    layout_keys: Sequence[int] | None = None,
) -> PTG2SharedLayoutGCStats:
    """Queue hashes and delete one bounded batch of eligible unbound layouts."""

    stats, _has_more = await _release_unbound_layouts_step(
        schema_name=schema_name,
        executor=executor,
        building_max_age_seconds=building_max_age_seconds,
        grace_seconds=grace_seconds,
        max_layouts=max_layouts,
        require_shared=require_shared,
        layout_keys=layout_keys,
    )
    return stats


def _eligible_blocks_sql(schema_name: str, *, lock_rows: bool) -> str:
    schema = _quote_ident(schema_name)
    lock_clause = "FOR UPDATE OF candidate, block SKIP LOCKED" if lock_rows else ""
    return f"""
        SELECT candidate.block_hash,
               block.stored_byte_count,
               candidate.eligible_at
          FROM {schema}.ptg2_v3_gc_candidate AS candidate
          JOIN {schema}.ptg2_v3_block AS block
            ON block.block_hash = candidate.block_hash
         WHERE candidate.eligible_at <= transaction_timestamp()
           AND block.stored_byte_count <= :max_bytes
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v3_snapshot_block AS mapping
                 WHERE mapping.block_hash = candidate.block_hash
           )
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_block_build_pin AS pin
                 WHERE pin.block_hash = candidate.block_hash
                   AND EXISTS (
                        SELECT 1
                          FROM {schema}.ptg2_block_build_pin AS live_pin
                         WHERE live_pin.snapshot_key = pin.snapshot_key
                           AND live_pin.build_token = pin.build_token
                           AND live_pin.pin_token = pin.pin_token
                           AND live_pin.lease_until > transaction_timestamp()
                   )
           )
         ORDER BY candidate.eligible_at, candidate.block_hash
         LIMIT :max_rows
         {lock_clause}
    """


def _select_hashes_under_byte_cap(
    rows: Iterable[Any],
    *,
    max_bytes: int,
) -> PTG2SharedBlockSweepPlan:
    selected_hashes: list[bytes] = []
    selected_bytes = 0
    for raw_row in rows:
        row = _row_mapping(raw_row)
        stored_bytes = max(int(row.get("stored_byte_count") or 0), 0)
        if selected_bytes + stored_bytes > max_bytes:
            continue
        block_hash = bytes(row.get("block_hash") or b"")
        if not block_hash:
            continue
        selected_hashes.append(block_hash)
        selected_bytes += stored_bytes
    return PTG2SharedBlockSweepPlan(
        selected_hashes=tuple(selected_hashes),
        stored_bytes=selected_bytes,
    )


async def _build_sweep_plan_ready(
    executor: Any,
    *,
    schema_name: str,
    max_bytes: int,
    max_rows: int,
    lock_rows: bool,
) -> PTG2SharedBlockSweepPlan:
    candidate_rows = await executor.all(
        _eligible_blocks_sql(schema_name, lock_rows=lock_rows),
        max_bytes=max_bytes,
        max_rows=max_rows,
    )
    candidate_hashes = {bytes(_row_mapping(candidate_row).get("block_hash") or b"") for candidate_row in candidate_rows}
    v4_reachable = await _v4_reachable_hashes(
        executor,
        schema_name=schema_name,
        candidate_hashes=candidate_hashes,
    )
    if lock_rows and v4_reachable:
        schema = _quote_ident(schema_name)
        await executor.status(
            f"""
            DELETE FROM {schema}.ptg2_v3_gc_candidate AS candidate
             WHERE candidate.block_hash = ANY(CAST(:block_hashes AS bytea[]))
            """,
            block_hashes=sorted(v4_reachable),
        )
    filtered_rows = [
        candidate_row
        for candidate_row in candidate_rows
        if bytes(_row_mapping(candidate_row).get("block_hash") or b"") not in v4_reachable
    ]
    return _select_hashes_under_byte_cap(filtered_rows, max_bytes=max_bytes)


async def build_shared_block_sweep_plan(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    max_bytes: int | None = None,
    max_rows: int | None = None,
    require_shared: bool = False,
) -> PTG2SharedBlockSweepPlan:
    """Select the exact eligible block hashes a bounded sweep would delete."""

    schema_name = resolve_ptg2_schema(schema_name)
    executor = executor or db
    byte_limit = _block_gc_max_bytes(max_bytes)
    row_limit = _block_gc_max_rows(max_rows)
    if not await _has_shared_tables(
        executor,
        schema_name,
        require_shared=require_shared,
    ):
        return PTG2SharedBlockSweepPlan(tables_available=False)
    if row_limit == 0 or byte_limit == 0:
        return PTG2SharedBlockSweepPlan()
    return await _build_sweep_plan_ready(
        executor,
        schema_name=schema_name,
        max_bytes=byte_limit,
        max_rows=row_limit,
        lock_rows=False,
    )


def _delete_blocks_sql(
    schema_name: str,
    *,
    v4_tables_available: bool,
    finalizer_tables_available: bool,
) -> str:
    schema = _quote_ident(schema_name)
    v4_guard = (
        f"""
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v4_snapshot_map_pack AS v4_mapping
                 WHERE v4_mapping.map_block_hash = block.block_hash
           )
        """
        if v4_tables_available
        else ""
    )
    finalizer_guard = (
        f"""
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_PACK_TABLE)} AS finalizer_pack
                 WHERE finalizer_pack.map_block_hash = block.block_hash
           )
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.{_quote_ident(PTG2_V4_FINALIZER_MAP_TARGET_TABLE)} AS finalizer_target
                 WHERE finalizer_target.block_hash = block.block_hash
           )
        """
        if finalizer_tables_available
        else ""
    )
    return f"""
        DELETE FROM {schema}.ptg2_v3_block AS block
         WHERE block.block_hash = ANY(CAST(:block_hashes AS bytea[]))
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v3_snapshot_block AS mapping
                 WHERE mapping.block_hash = block.block_hash
           )
           AND NOT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_block_build_pin AS pin
                 WHERE pin.block_hash = block.block_hash
                   AND EXISTS (
                        SELECT 1
                          FROM {schema}.ptg2_block_build_pin AS live_pin
                         WHERE live_pin.snapshot_key = pin.snapshot_key
                           AND live_pin.build_token = pin.build_token
                           AND live_pin.pin_token = pin.pin_token
                           AND live_pin.lease_until > transaction_timestamp()
                   )
           )
           {v4_guard}
           {finalizer_guard}
        RETURNING block.block_hash, block.stored_byte_count
    """


def _remove_orphan_candidates_sql(schema_name: str) -> str:
    schema = _quote_ident(schema_name)
    return f"""
        WITH orphaned AS (
            SELECT candidate.block_hash
              FROM {schema}.ptg2_v3_gc_candidate AS candidate
             WHERE NOT EXISTS (
                    SELECT 1
                      FROM {schema}.ptg2_v3_block AS block
                     WHERE block.block_hash = candidate.block_hash
             )
             ORDER BY candidate.block_hash
             LIMIT :max_rows
        )
        DELETE FROM {schema}.ptg2_v3_gc_candidate AS candidate
         USING orphaned
         WHERE candidate.block_hash = orphaned.block_hash
    """


async def _sweep_ready(
    executor: Any,
    *,
    schema_name: str,
    max_bytes: int,
    max_rows: int,
) -> PTG2SharedBlockSweepPlan:
    selected = await _build_sweep_plan_ready(
        executor,
        schema_name=schema_name,
        max_bytes=max_bytes,
        max_rows=max_rows,
        lock_rows=True,
    )
    deleted_rows: list[Any] = []
    if selected.selected_hashes:
        v4_tables_available = await _has_v4_map_tables(executor, schema_name)
        finalizer_tables_available = await _has_v4_finalizer_map_tables(executor, schema_name)
        if finalizer_tables_available and not v4_tables_available:
            raise RuntimeError("PTG V4 finalizer map GC requires base V4 map tables")
        deleted_rows = await executor.all(
            _delete_blocks_sql(
                schema_name,
                v4_tables_available=v4_tables_available,
                finalizer_tables_available=finalizer_tables_available,
            ),
            block_hashes=list(selected.selected_hashes),
        )
    await executor.status(
        _remove_orphan_candidates_sql(schema_name),
        max_rows=max_rows,
    )
    deleted_bytes_by_hash = {
        bytes(_row_mapping(deleted_block_row).get("block_hash") or b""): int(
            _row_mapping(deleted_block_row).get("stored_byte_count") or 0
        )
        for deleted_block_row in deleted_rows
        if _row_mapping(deleted_block_row).get("block_hash")
    }
    deleted_hashes = tuple(block_hash for block_hash in selected.selected_hashes if block_hash in deleted_bytes_by_hash)
    return PTG2SharedBlockSweepPlan(
        selected_hashes=deleted_hashes,
        stored_bytes=sum(deleted_bytes_by_hash[block_hash] for block_hash in deleted_hashes),
    )


async def sweep_ptg2_shared_blocks(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    max_bytes: int | None = None,
    max_rows: int | None = None,
    require_shared: bool = False,
) -> PTG2SharedBlockSweepPlan:
    """Delete one eligible, byte-bounded block batch after a final mapping check."""

    schema_name = resolve_ptg2_schema(schema_name)
    byte_limit = _block_gc_max_bytes(max_bytes)
    row_limit = _block_gc_max_rows(max_rows)

    async def _run(connection: Any) -> PTG2SharedBlockSweepPlan:
        if not await _has_shared_tables(
            connection,
            schema_name,
            require_shared=require_shared,
        ):
            return PTG2SharedBlockSweepPlan(tables_available=False)
        if row_limit == 0 or byte_limit == 0:
            return PTG2SharedBlockSweepPlan()
        return await _sweep_ready(
            connection,
            schema_name=schema_name,
            max_bytes=byte_limit,
            max_rows=row_limit,
        )

    if executor is not None and executor is not db:
        return await _run(executor)
    async with db.acquire() as connection:
        await acquire_ptg2_lifecycle_lock(connection)
        return await _run(connection)


async def build_ptg2_shared_gc_plan(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    removing_snapshot_ids: Sequence[str] = (),
    building_max_age_seconds: int | None = None,
    max_layouts: int | None = None,
    max_bytes: int | None = None,
    max_rows: int | None = None,
    require_shared: bool = False,
) -> PTG2SharedGCPlan:
    """Build a metadata-only dry-run plan for layout release and block sweep."""

    schema_name = resolve_ptg2_schema(schema_name)
    executor = executor or db
    layout_limit = _layout_batch_rows(max_layouts)
    byte_limit = _block_gc_max_bytes(max_bytes)
    row_limit = _block_gc_max_rows(max_rows)
    if not await _has_shared_tables(
        executor,
        schema_name,
        require_shared=require_shared,
    ):
        return PTG2SharedGCPlan(
            layouts=PTG2SharedLayoutGCStats(tables_available=False),
            sweep=PTG2SharedBlockSweepPlan(tables_available=False),
        )
    layouts = (
        PTG2SharedLayoutGCStats()
        if layout_limit == 0
        else await _build_layout_release_plan_ready(
            executor,
            schema_name=schema_name,
            removing_snapshot_ids=removing_snapshot_ids,
            building_max_age_seconds=_building_max_age_seconds(building_max_age_seconds),
            layout_limit=layout_limit,
        )
    )
    sweep = (
        PTG2SharedBlockSweepPlan()
        if row_limit == 0 or byte_limit == 0
        else await _build_sweep_plan_ready(
            executor,
            schema_name=schema_name,
            max_bytes=byte_limit,
            max_rows=row_limit,
            lock_rows=False,
        )
    )
    return PTG2SharedGCPlan(layouts=layouts, sweep=sweep)


missing_ptg2_v3_migration_owned_tables = missing_migration_owned_tables
require_ptg2_v3_migration_owned_tables = require_migration_owned_tables
build_ptg2_shared_layout_release_plan = build_shared_layout_release_plan
build_ptg2_shared_block_sweep_plan = build_shared_block_sweep_plan


def _print_plan(plan: PTG2SharedGCPlan) -> None:
    print(f"shared_tables_available={str(plan.layouts.tables_available).lower()}")
    print(f"logical_layouts={plan.logical_layout_count}")
    print(f"candidate_hashes={plan.candidate_hash_count}")
    print(f"candidate_stored_bytes={plan.stored_bytes}")
    print(f"selected_hashes={plan.selected_hash_count}")
    print(f"selected_stored_bytes={plan.sweep.stored_bytes}")
    for block_hash in plan.selected_hashes:
        print(f"  selected_hash={block_hash.hex()}")


def _non_negative_int(value: str) -> int:
    parsed = int(value)
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must be non-negative")
    return parsed


def _build_gc_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Clean PTG shared layouts and CAS blocks.")
    parser.add_argument("--schema", default=os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    parser.add_argument("--execute", action="store_true", help="Apply cleanup. Default is dry-run.")
    parser.add_argument("--drain", action="store_true", help="Drain bounded batches until complete or budgeted.")
    parser.add_argument("--grace-seconds", type=_non_negative_int, default=None)
    parser.add_argument("--max-layouts", type=_non_negative_int, default=None)
    parser.add_argument("--max-rows", type=_non_negative_int, default=None)
    parser.add_argument("--max-bytes", type=_non_negative_int, default=None)
    parser.add_argument("--max-batches", type=int, default=10_000)
    parser.add_argument("--max-seconds", type=float, default=None)
    parser.add_argument("--reachability-window-rows", type=int, default=None)
    return parser


def _print_drain_metrics(drain_stats: Any) -> None:
    print(f"layout_batches={drain_stats.layout_batches}")
    print(f"sweep_batches={drain_stats.sweep_batches}")
    print(f"reachability_scans={drain_stats.reachability_scans}")
    print(f"packs_decoded={drain_stats.packs_decoded}")
    print(f"drain_complete={str(drain_stats.is_complete).lower()}")


async def _amain(argv: Iterable[str] | None = None) -> None:
    from process.ptg_parts.ptg2_shared_gc_drain import (
        PTG2SharedGCDrainOptions,
        drain_ptg2_shared_gc,
    )

    parser = _build_gc_cli_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.drain and not args.execute:
        parser.error("--drain requires --execute")
    if not args.execute:
        plan = await build_ptg2_shared_gc_plan(
            schema_name=args.schema,
            max_layouts=args.max_layouts,
            max_rows=args.max_rows,
            max_bytes=args.max_bytes,
        )
        _print_plan(plan)
        print("cleanup_executed=false")
        return
    if args.drain:
        drain_stats = await drain_ptg2_shared_gc(
            schema_name=args.schema,
            options=PTG2SharedGCDrainOptions(
                grace_seconds=args.grace_seconds,
                max_layouts=args.max_layouts,
                max_rows=args.max_rows,
                max_bytes=args.max_bytes,
                max_batches=args.max_batches,
                max_seconds=args.max_seconds,
                reachability_window_rows=args.reachability_window_rows,
            ),
        )
        _print_plan(PTG2SharedGCPlan(layouts=drain_stats.layouts, sweep=drain_stats.sweep))
        _print_drain_metrics(drain_stats)
        print("cleanup_executed=true")
        return
    release_kwargs: dict[str, Any] = {
        "schema_name": args.schema,
        "max_layouts": args.max_layouts,
    }
    if args.grace_seconds is not None:
        release_kwargs["grace_seconds"] = args.grace_seconds
    layouts = await release_unbound_ptg2_shared_layouts(**release_kwargs)
    sweep = await sweep_ptg2_shared_blocks(
        schema_name=args.schema,
        max_rows=args.max_rows,
        max_bytes=args.max_bytes,
    )
    _print_plan(PTG2SharedGCPlan(layouts=layouts, sweep=sweep))
    print("cleanup_executed=true")


if __name__ == "__main__":
    asyncio.run(_amain())
