# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared logical block assembly and physical-identity deduplication helpers."""

from __future__ import annotations

from collections.abc import (
    Iterable,
    Mapping,
)
from dataclasses import dataclass
from typing import Any

from api.ptg2_shared_blocks import (
    claim_shared_logical_payload_processing,
    prepare_shared_block_payload,
    register_shared_logical_payload,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.shards import _shared_serving_binary_payload_rows_for_keys
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


@dataclass(frozen=True)
class _SharedLogicalBlock:
    """One assembled logical block bound to its ordered physical identity."""

    payload: bytes
    entry_count: int
    physical_hashes: tuple[bytes, ...]


def _logical_block_physical_hashes(
    fragments_by_number: Mapping[int, Mapping[str, Any]],
    *,
    artifact_kind: str,
    block_key: int,
) -> tuple[bytes, ...]:
    """Return the required ordered physical identities for one logical block."""

    block_numbers = tuple(sorted(fragments_by_number))
    if block_numbers != tuple(range(len(block_numbers))):
        raise PTG2ManifestArtifactError(f"PTG2 v3 {artifact_kind} block {block_key} has non-contiguous block fragments")
    physical_hashes: list[bytes] = []
    for block_number in block_numbers:
        raw_block_hash = fragments_by_number[block_number].get("_block_hash")
        if not isinstance(raw_block_hash, (bytes, bytearray, memoryview)):
            raise PTG2ManifestArtifactError(
                f"PTG2 v3 {artifact_kind} block {block_key} is missing its physical block identity"
            )
        block_hash = bytes(raw_block_hash)
        if not block_hash:
            raise PTG2ManifestArtifactError(
                f"PTG2 v3 {artifact_kind} block {block_key} is missing its physical block identity"
            )
        physical_hashes.append(block_hash)
    return tuple(physical_hashes)


def _claim_logical_block_processing(
    logical_block: _SharedLogicalBlock,
    *,
    schema_name: str,
) -> None:
    """Claim one distinct ordered logical payload before semantic parsing."""

    sidecars_override("claim_shared_logical_payload_processing", claim_shared_logical_payload_processing)(
        schema_name=schema_name,
        physical_hashes=logical_block.physical_hashes,
    )


def _prepare_logical_block_fragments(
    logical_blocks: Mapping[int, _SharedLogicalBlock],
    *,
    schema_name: str,
) -> None:
    """Prepare each unique physical fragment once across all logical blocks."""

    register_payload_fn = sidecars_override("register_shared_logical_payload", register_shared_logical_payload)
    for logical_block in logical_blocks.values():
        register_payload_fn(
            schema_name=schema_name,
            physical_hashes=logical_block.physical_hashes,
        )
    prepare_payload_fn = sidecars_override("prepare_shared_block_payload", prepare_shared_block_payload)
    prepared_hashes: set[bytes] = set()
    for logical_block in logical_blocks.values():
        for block_hash in logical_block.physical_hashes:
            if block_hash in prepared_hashes:
                continue
            prepare_payload_fn(
                schema_name=schema_name,
                block_hash=block_hash,
            )
            prepared_hashes.add(block_hash)


def _logical_blocks_by_physical_identity(
    logical_blocks: Mapping[int, _SharedLogicalBlock],
) -> dict[tuple[bytes, ...], list[tuple[int, _SharedLogicalBlock]]]:
    """Group complete physical aliases for one parse followed by logical fan-out."""

    blocks_by_identity: dict[
        tuple[bytes, ...],
        list[tuple[int, _SharedLogicalBlock]],
    ] = {}
    for block_key, logical_block in logical_blocks.items():
        blocks_by_identity.setdefault(logical_block.physical_hashes, []).append((block_key, logical_block))
    return blocks_by_identity


async def _shared_logical_blocks_by_key(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    artifact_kind: str,
    block_keys: Iterable[int],
) -> dict[int, _SharedLogicalBlock]:
    """Assemble requested shared fragments with the strict V3 block validator."""

    requested_keys = tuple(sorted({int(block_key) for block_key in block_keys}))
    fragment_rows = await sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys",
        _shared_serving_binary_payload_rows_for_keys,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=artifact_kind,
        block_keys=requested_keys,
    )
    fragments_by_key = _fragments_by_logical_key(fragment_rows, requested_keys)
    logical_block_by_key = _assembled_logical_blocks(
        fragments_by_key,
        artifact_kind=artifact_kind,
    )
    _prepare_logical_block_fragments(
        logical_block_by_key,
        schema_name=schema_name,
    )
    return logical_block_by_key


def _fragments_by_logical_key(
    fragment_rows: Iterable[Mapping[str, Any]],
    requested_keys: tuple[int, ...],
) -> dict[int, dict[int, Mapping[str, Any]]]:
    """Index unique returned fragments under the exact requested logical keys."""

    fragments_by_key: dict[int, dict[int, Mapping[str, Any]]] = {block_key: {} for block_key in requested_keys}
    for fragment_row in fragment_rows:
        block_key = int(fragment_row.get("block_key") or 0)
        fragment_no = int(fragment_row.get("block_no") or 0)
        fragments = fragments_by_key.get(block_key)
        if fragments is None or fragment_no < 0 or fragment_no in fragments:
            raise PTG2ManifestArtifactError("PTG2 shared V3 query returned an invalid block fragment")
        fragments[fragment_no] = fragment_row
    return fragments_by_key


def _assembled_logical_blocks(
    fragments_by_key: Mapping[int, Mapping[int, Mapping[str, Any]]],
    *,
    artifact_kind: str,
) -> dict[int, _SharedLogicalBlock]:
    """Assemble each complete physical identity once and reuse full aliases."""

    from api.ptg2_db_serving_v3 import _logical_block_bytes

    logical_block_by_key: dict[int, _SharedLogicalBlock] = {}
    assembled_by_identity: dict[tuple[bytes, ...], _SharedLogicalBlock] = {}
    for block_key, fragments in fragments_by_key.items():
        if not fragments:
            continue
        physical_hashes = _logical_block_physical_hashes(
            fragments,
            artifact_kind=artifact_kind,
            block_key=block_key,
        )
        logical_block = assembled_by_identity.get(physical_hashes)
        if logical_block is None:
            block_bytes, entry_count = _logical_block_bytes(
                fragments,
                artifact_kind=artifact_kind,
                block_key=block_key,
            )
            logical_block = _SharedLogicalBlock(
                payload=block_bytes,
                entry_count=entry_count,
                physical_hashes=physical_hashes,
            )
            assembled_by_identity[physical_hashes] = logical_block
        else:
            alias_entry_count = int(fragments[0].get("entry_count") or 0)
            if alias_entry_count != logical_block.entry_count or any(
                int(fragments[block_number].get("entry_count") or 0) != 0
                for block_number in tuple(sorted(fragments))[1:]
            ):
                raise PTG2ManifestArtifactError(
                    f"PTG2 v3 {artifact_kind} block {block_key} has invalid fragment entry counts"
                )
        logical_block_by_key[block_key] = logical_block
    return logical_block_by_key
