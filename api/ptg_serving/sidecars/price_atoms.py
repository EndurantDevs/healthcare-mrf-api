# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Price-membership alias preflight, membership lookups, and price-atom readers."""

from __future__ import annotations

import hashlib
from collections.abc import (
    Callable,
    Iterable,
    Mapping,
)
from collections.abc import Set as AbstractSet
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from api.ptg2_candidate_audit_capacity import CandidateAuditDecodedRetentionBudget
from api.ptg2_shared_blocks import (
    _SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES,
    PTG2SharedBlockError,
    SharedMappingReadLimitError,
    _require_complete_shared_mapping,
    _shared_block_read_request,
    _SharedMappingAccumulator,
    _stream_shared_mapping_records,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.logical_blocks import (
    _claim_logical_block_processing,
    _logical_blocks_by_physical_identity,
    _shared_logical_blocks_by_key,
    _SharedLogicalBlock,
)
from api.ptg_serving.sidecars.models import (
    _PRICE_ATOM_RETAINED_BYTES,
    _PRICE_MEMBERSHIP_OWNER_RETAINED_BYTES,
    _PRICE_MEMBERSHIP_PHYSICAL_IDENTITY_DOMAIN,
    _PRICE_MEMBERSHIP_RETAINED_BYTES,
    MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES,
    MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS,
    MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS,
    PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK,
    PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT,
)
from process.ptg_parts.ptg2_manifest_artifacts import (
    ManifestReadLimitError,
    PTG2ManifestArtifactError,
)


def _price_keys_for_membership_aliases(
    physical_aliases: Iterable[tuple[int, _SharedLogicalBlock]],
    requested_key_set: AbstractSet[int],
    block_span: int,
) -> set[int]:
    """Select requested price keys covered by one physical alias group."""

    return {
        price_key
        for block_key, _alias_block in physical_aliases
        for price_key in requested_key_set
        if block_key * block_span <= price_key < (block_key + 1) * block_span
    }


def _claim_price_membership_retention(
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    atom_keys: tuple[int, ...],
) -> int:
    """Claim and return the retained bytes for one decoded membership."""

    if retention_budget is None:
        return 0
    membership_bytes = _PRICE_MEMBERSHIP_OWNER_RETAINED_BYTES + len(atom_keys) * _PRICE_MEMBERSHIP_RETAINED_BYTES
    retention_budget.claim(
        membership_bytes,
        category="a decoded price-to-atom membership",
    )
    return membership_bytes


@dataclass(frozen=True)
class _PriceMembershipReadPlan:
    requested_keys: tuple[int, ...]
    block_keys: tuple[int, ...]
    effective_span: int
    expected_bits: int | None
    artifact_kind: str
    decode_membership_block: Callable[..., dict[int, tuple[int, ...]]]


_PriceMembershipBlockKey = tuple[str, int, str, int]


_PriceMembershipBlockIdentity = tuple[bytes, int, int]


_PriceMembershipAliasKey = tuple[str, int, str, bytes]


_PriceMembershipAliasOwner = tuple[_PriceMembershipBlockKey, int]


@dataclass
class _PriceMembershipAliasCache:
    identity_by_block: dict[_PriceMembershipBlockKey, _PriceMembershipBlockIdentity] = field(default_factory=dict)
    owner_by_identity: dict[_PriceMembershipAliasKey, _PriceMembershipAliasOwner] = field(default_factory=dict)
    metadata_record_count: int = 0
    maximum_fragment_count: int = 0


def _price_membership_read_plan(
    price_keys: Iterable[int],
    atom_key_bits: int | None,
    block_span: int | None,
    maximum_selected_atom_count: int | None,
) -> _PriceMembershipReadPlan:
    from api.ptg2_db_serving_v3 import (
        PTG2_SERVING_BINARY_V3_PRICE_KEY_BLOCK_SPAN,
        PTG2_SERVING_BINARY_V3_PRICE_MEMBERSHIPS_KIND,
        _block_keys_for,
        _decode_price_membership_block,
        _effective_block_span,
        _expected_atom_key_bits,
        _requested_keys,
    )

    if maximum_selected_atom_count is not None and (
        type(maximum_selected_atom_count) is not int or maximum_selected_atom_count < 0
    ):
        raise PTG2ManifestArtifactError("PTG2 v3 price hydration has an invalid atom limit")
    requested_keys = _requested_keys(price_keys)
    effective_span = _effective_block_span(
        block_span,
        PTG2_SERVING_BINARY_V3_PRICE_KEY_BLOCK_SPAN,
    )
    return _PriceMembershipReadPlan(
        requested_keys=requested_keys,
        block_keys=_block_keys_for(requested_keys, effective_span),
        effective_span=effective_span,
        expected_bits=_expected_atom_key_bits(atom_key_bits),
        artifact_kind=PTG2_SERVING_BINARY_V3_PRICE_MEMBERSHIPS_KIND,
        decode_membership_block=_decode_price_membership_block,
    )


async def _preflight_price_membership_aliases_from_db(
    session: Any,
    shared_snapshot_key: int,
    price_keys: Iterable[int],
    *,
    block_span: int | None = None,
    schema_name: str = "mrf",
    cache: _PriceMembershipAliasCache | None = None,
) -> _PriceMembershipAliasCache:
    """Reject nonempty physical aliases before bounded batch reads."""

    read_plan = _price_membership_read_plan(
        price_keys,
        atom_key_bits=None,
        block_span=block_span,
        maximum_selected_atom_count=None,
    )
    active_cache = cache or _PriceMembershipAliasCache()
    if active_cache.metadata_record_count < 0 or active_cache.maximum_fragment_count < 0:
        raise ValueError("price-membership metadata count is invalid")
    cache_keys = tuple(
        (
            str(schema_name),
            int(shared_snapshot_key),
            read_plan.artifact_kind,
            block_key,
        )
        for block_key in read_plan.block_keys
    )
    missing_cache_keys = tuple(cache_key for cache_key in cache_keys if cache_key not in active_cache.identity_by_block)
    if missing_cache_keys:
        await _retain_missing_price_membership_identities(
            session,
            shared_snapshot_key,
            read_plan.artifact_kind,
            schema_name,
            missing_cache_keys,
            active_cache,
        )
    return active_cache


async def _retain_missing_price_membership_identities(
    session: Any,
    shared_snapshot_key: int,
    artifact_kind: str,
    schema_name: str,
    missing_cache_keys: tuple[_PriceMembershipBlockKey, ...],
    cache: _PriceMembershipAliasCache,
) -> None:
    maximum_records = _price_membership_read_record_limit(
        len(cache.identity_by_block),
        len(missing_cache_keys),
        cache.maximum_fragment_count,
    )
    pending_batches = [missing_cache_keys]
    while pending_batches:
        batch = pending_batches.pop()
        try:
            fresh_identity_by_block = await sidecars_override(
                "_price_membership_block_identities",
                _price_membership_block_identities,
            )(
                session,
                shared_snapshot_key,
                artifact_kind,
                tuple(cache_key[3] for cache_key in batch),
                schema_name,
                maximum_records,
            )
        except ManifestReadLimitError:
            if len(batch) == 1:
                raise
            midpoint = len(batch) // 2
            pending_batches.extend((batch[midpoint:], batch[:midpoint]))
            continue
        _retain_price_membership_identities(
            fresh_identity_by_block,
            batch,
            cache,
        )


def _price_membership_read_record_limit(
    cached_block_count: int,
    missing_block_count: int,
    maximum_fragment_count: int = 0,
) -> int:
    """Reserve the final compact index before one bounded metadata read."""

    index_bytes_per_block = sidecars_override(
        "PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK",
        PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK,
    )
    max_alias_bytes = sidecars_override(
        "MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES",
        MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES,
    )
    transient_bytes_per_fragment = sidecars_override(
        "PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT",
        PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT,
    )
    max_cached_blocks = sidecars_override(
        "MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS",
        MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS,
    )
    final_block_count = cached_block_count + missing_block_count
    retained_index_bytes = final_block_count * index_bytes_per_block
    remaining_bytes = max_alias_bytes * 4 // 5 - retained_index_bytes
    maximum_records = remaining_bytes // transient_bytes_per_fragment
    if (
        final_block_count > max_cached_blocks
        or (missing_block_count > 0 and maximum_records < 1)
        or maximum_fragment_count > maximum_records
    ):
        raise ManifestReadLimitError("price-membership identity index exceeds its bounded limit")
    return maximum_records


def _retain_price_membership_identities(
    fresh_identity_by_block: dict[int, _PriceMembershipBlockIdentity],
    cache_keys: tuple[_PriceMembershipBlockKey, ...],
    cache: _PriceMembershipAliasCache,
) -> None:
    """Validate and incrementally retain fresh block identities."""

    max_cached_fragments = sidecars_override(
        "MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS",
        MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS,
    )
    fresh_record_count = sum(fresh_identity_by_block[cache_key[3]][2] for cache_key in cache_keys)
    if cache.metadata_record_count + fresh_record_count > max_cached_fragments:
        raise ManifestReadLimitError("price-membership metadata exceeds its bounded limit")
    pending_owner_by_identity: dict[_PriceMembershipAliasKey, _PriceMembershipAliasOwner] = {}
    for cache_key in cache_keys:
        cached_identity = fresh_identity_by_block[cache_key[3]]
        physical_identity, entry_count, _record_count = cached_identity
        alias_identity = (*cache_key[:3], physical_identity)
        existing_owner = cache.owner_by_identity.get(alias_identity) or pending_owner_by_identity.get(alias_identity)
        if existing_owner is not None and existing_owner[0] != cache_key and (entry_count or existing_owner[1]):
            raise PTG2ManifestArtifactError("PTG2 v3 price-membership block has an incompatible physical alias")
        pending_owner_by_identity[alias_identity] = (cache_key, entry_count)
    for cache_key in cache_keys:
        cached_identity = fresh_identity_by_block[cache_key[3]]
        physical_identity, entry_count, record_count = cached_identity
        alias_identity = (*cache_key[:3], physical_identity)
        cache.identity_by_block[cache_key] = cached_identity
        cache.owner_by_identity[alias_identity] = (cache_key, entry_count)
        cache.metadata_record_count += record_count
        cache.maximum_fragment_count = max(cache.maximum_fragment_count, record_count)


async def _price_membership_block_identities(
    session: Any,
    shared_snapshot_key: int,
    artifact_kind: str,
    block_keys: tuple[int, ...],
    schema_name: str,
    maximum_records: int,
) -> dict[int, _PriceMembershipBlockIdentity]:
    """Read and release complete bounded metadata for requested blocks."""

    if maximum_records < 1:
        raise ManifestReadLimitError("shared PTG snapshot fragment metadata exceeds its bounded limit")
    request = _shared_block_read_request(
        schema_name=schema_name,
        snapshot_key=shared_snapshot_key,
        object_kind=artifact_kind,
        block_keys=block_keys,
        fragment_nos=None,
        require_all=True,
    )
    retention_budget_cls = sidecars_override(
        "CandidateAuditDecodedRetentionBudget",
        CandidateAuditDecodedRetentionBudget,
    )
    retention_budget = retention_budget_cls(maximum_bytes=_SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES)
    accumulator = _SharedMappingAccumulator(request, set(), retention_budget)
    try:
        async for raw_mapping_record in sidecars_override(
            "_stream_shared_mapping_records",
            _stream_shared_mapping_records,
        )(
            session,
            request,
            row_limit=maximum_records + 1,
        ):
            accumulator.append(raw_mapping_record, maximum_records)
        selection = accumulator.selection()
        _require_complete_shared_mapping(request, selection)
        records_by_block: dict[int, list[dict[str, Any]]] = {block_key: [] for block_key in block_keys}
        for mapping_record in selection.mapping_records:
            records_by_block[int(mapping_record["block_key"])].append(mapping_record)
        return {
            block_key: (
                *_validated_price_membership_identity(tuple(records_by_block[block_key]), artifact_kind, block_key),
                len(records_by_block[block_key]),
            )
            for block_key in block_keys
        }
    except SharedMappingReadLimitError as exc:
        raise ManifestReadLimitError(str(exc)) from exc
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc
    finally:
        accumulator.release()


def _validated_price_membership_identity(
    mapping_records: tuple[dict[str, Any], ...],
    artifact_kind: str,
    block_key: int,
) -> tuple[bytes, int]:
    """Validate one ordered fragment sequence and copy its compact identity."""

    fragment_nos = tuple(int(mapping_record["fragment_no"]) for mapping_record in mapping_records)
    if fragment_nos != tuple(range(len(fragment_nos))):
        raise PTG2ManifestArtifactError(f"PTG2 v3 {artifact_kind} block {block_key} has non-contiguous fragments")
    entry_count = int(mapping_records[0].get("mapping_entry_count") or 0)
    if entry_count < 0 or any(
        int(mapping_record.get("mapping_entry_count") or 0) != 0 for mapping_record in mapping_records[1:]
    ):
        raise PTG2ManifestArtifactError(f"PTG2 v3 {artifact_kind} block {block_key} has invalid fragment entry counts")
    physical_hashes = tuple(memoryview(mapping_record["block_hash"]).tobytes() for mapping_record in mapping_records)
    if any(len(physical_hash) != 32 for physical_hash in physical_hashes):
        raise PTG2ManifestArtifactError(f"PTG2 v3 {artifact_kind} block {block_key} has an invalid physical identity")
    physical_identity = hashlib.sha256()
    physical_identity.update(_PRICE_MEMBERSHIP_PHYSICAL_IDENTITY_DOMAIN)
    physical_identity.update(len(physical_hashes).to_bytes(8, "big"))
    for physical_hash in physical_hashes:
        physical_identity.update(physical_hash)
    return physical_identity.digest(), entry_count


async def _price_membership_blocks(
    session: Any,
    shared_snapshot_key: int,
    schema_name: str,
    read_plan: _PriceMembershipReadPlan,
) -> dict[int, _SharedLogicalBlock]:
    return await sidecars_override("_shared_logical_blocks_by_key", _shared_logical_blocks_by_key)(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=read_plan.artifact_kind,
        block_keys=read_plan.block_keys,
    )


def _decode_price_membership_alias_group(
    physical_aliases: list[tuple[int, _SharedLogicalBlock]],
    requested_key_set: AbstractSet[int],
    effective_span: int,
    expected_bits: int | None,
    schema_name: str,
    remaining_selected_atom_count: int | None,
    decode_membership_block: Callable[..., dict[int, tuple[int, ...]]],
) -> tuple[dict[int, tuple[int, ...]], int]:
    representative_key, logical_block = physical_aliases[0]
    group_requested_keys = _price_keys_for_membership_aliases(
        physical_aliases,
        requested_key_set,
        effective_span,
    )
    sidecars_override("_claim_logical_block_processing", _claim_logical_block_processing)(
        logical_block,
        schema_name=schema_name,
    )
    decode_arguments_by_name: dict[str, Any] = {
        "block_key": representative_key,
        "entry_count": logical_block.entry_count,
        "atom_key_bits": expected_bits,
        "block_span": effective_span,
        "requested_price_keys": group_requested_keys,
    }
    if remaining_selected_atom_count is not None:
        decode_arguments_by_name["maximum_selected_atom_count"] = remaining_selected_atom_count
    decoded_memberships = decode_membership_block(
        logical_block.payload,
        **decode_arguments_by_name,
    )
    if len(physical_aliases) > 1 and logical_block.entry_count:
        raise PTG2ManifestArtifactError("PTG2 v3 price-membership block has an incompatible physical alias")
    decoded_atom_count = sum(len(atom_keys) for atom_keys in decoded_memberships.values())
    if remaining_selected_atom_count is not None and decoded_atom_count > remaining_selected_atom_count:
        raise ManifestReadLimitError("PTG2 v3 price hydration exceeds its atom limit")
    return decoded_memberships, decoded_atom_count


def _retained_price_memberships(
    logical_blocks: Mapping[int, _SharedLogicalBlock],
    read_plan: _PriceMembershipReadPlan,
    schema_name: str,
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
    maximum_selected_atom_count: int | None,
) -> dict[int, tuple[int, ...]]:
    requested_key_set = set(read_plan.requested_keys)
    memberships_by_price_key: dict[int, tuple[int, ...]] = {}
    retained_membership_bytes = 0
    remaining_selected_atom_count = maximum_selected_atom_count
    try:
        for physical_aliases in sidecars_override(
            "_logical_blocks_by_physical_identity",
            _logical_blocks_by_physical_identity,
        )(logical_blocks).values():
            decoded_memberships, decoded_atom_count = _decode_price_membership_alias_group(
                physical_aliases,
                requested_key_set,
                read_plan.effective_span,
                read_plan.expected_bits,
                schema_name,
                remaining_selected_atom_count,
                read_plan.decode_membership_block,
            )
            if remaining_selected_atom_count is not None:
                remaining_selected_atom_count -= decoded_atom_count
            for price_key, atom_keys in decoded_memberships.items():
                if price_key in memberships_by_price_key:
                    raise PTG2ManifestArtifactError("PTG2 v3 price-membership artifact contains a duplicate key")
                retained_membership_bytes += _claim_price_membership_retention(
                    retention_budget,
                    atom_keys,
                )
                memberships_by_price_key[price_key] = atom_keys
    except BaseException:
        if retention_budget is not None:
            retention_budget.release(retained_membership_bytes)
        raise
    return memberships_by_price_key


async def lookup_price_atom_memberships_from_db(
    session: Any,
    shared_snapshot_key: int,
    price_keys: Iterable[int],
    *,
    atom_key_bits: int | None = None,
    block_span: int | None = None,
    schema_name: str = "mrf",
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    maximum_selected_atom_count: int | None = None,
) -> dict[int, tuple[int, ...]]:
    """Read requested price-to-atom memberships from fresh shared blocks."""

    read_plan = _price_membership_read_plan(
        price_keys,
        atom_key_bits,
        block_span,
        maximum_selected_atom_count,
    )
    logical_blocks = await _price_membership_blocks(
        session,
        shared_snapshot_key,
        schema_name,
        read_plan,
    )
    return _retained_price_memberships(
        logical_blocks,
        read_plan,
        schema_name,
        retention_budget,
        maximum_selected_atom_count,
    )


lookup_shared_price_atom_memberships_from_db = lookup_price_atom_memberships_from_db


def _decode_price_atom_block(
    atom_block_bytes: bytes,
    *,
    block_key: int,
    entry_count: int,
    block_span: int,
    requested_keys: set[int],
) -> dict[int, Any]:
    """Decode selected atom offsets and restore their dense global keys."""

    from api.ptg2_db_serving_v3 import _is_key_in_block
    from process.ptg_parts.ptg2_serving_binary_v3 import (
        decode_price_atoms_for_offsets,
    )

    try:
        first_atom_key = block_key * block_span
        requested_offsets = {
            atom_key - first_atom_key
            for atom_key in requested_keys
            if _is_key_in_block(atom_key, block_key, block_span)
        }
        atoms_by_offset = decode_price_atoms_for_offsets(
            atom_block_bytes,
            requested_offsets,
            expected_entry_count=entry_count,
            maximum_entry_count=block_span,
        )
    except Exception as exc:
        raise PTG2ManifestArtifactError(f"PTG2 v3 price-atom block {block_key} is corrupt") from exc
    return {first_atom_key + atom_offset: price_atom for atom_offset, price_atom in atoms_by_offset.items()}


async def lookup_shared_price_atoms_from_db(
    session: Any,
    shared_snapshot_key: int,
    atom_keys: Iterable[int],
    *,
    atom_key_bits: int | None = None,
    block_span: int | None = None,
    schema_name: str = "mrf",
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, Any]:
    """Decode requested price atoms from fresh shared payload blocks."""

    from api.ptg2_db_serving_v3 import (
        PTG2_SERVING_BINARY_V3_ATOM_KEY_BLOCK_SPAN,
        PTG2_SERVING_BINARY_V3_ATOM_PAYLOAD_KIND,
        _block_keys_for,
        _effective_block_span,
        _expected_atom_key_bits,
        _requested_keys,
    )

    requested_keys = _requested_keys(atom_keys)
    expected_bits = _expected_atom_key_bits(atom_key_bits)
    if expected_bits is not None and requested_keys and requested_keys[-1] >= 1 << expected_bits:
        raise PTG2ManifestArtifactError("PTG2 v3 atom key exceeds the manifest atom-key width")
    effective_span = _effective_block_span(block_span, PTG2_SERVING_BINARY_V3_ATOM_KEY_BLOCK_SPAN)
    logical_blocks = await sidecars_override("_shared_logical_blocks_by_key", _shared_logical_blocks_by_key)(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=PTG2_SERVING_BINARY_V3_ATOM_PAYLOAD_KIND,
        block_keys=_block_keys_for(requested_keys, effective_span),
    )
    return _price_atoms_from_aliases(
        logical_blocks,
        requested_key_set=set(requested_keys),
        block_span=effective_span,
        schema_name=schema_name,
        retention_budget=retention_budget,
    )


@dataclass
class _RetainedPriceAtoms:
    retention_budget: CandidateAuditDecodedRetentionBudget | None
    atoms_by_key: dict[int, Any]
    retained_bytes: int = 0

    def add(self, atom_key: int, price_atom: Any) -> None:
        """Claim and retain one unique rebased atom."""

        if atom_key in self.atoms_by_key:
            raise PTG2ManifestArtifactError("PTG2 v3 price-atom artifact contains a duplicate key")
        if self.retention_budget is not None:
            self.retention_budget.claim(
                _PRICE_ATOM_RETAINED_BYTES,
                category="a decoded price atom",
            )
            self.retained_bytes += _PRICE_ATOM_RETAINED_BYTES
        self.atoms_by_key[atom_key] = price_atom

    def release(self) -> None:
        """Release all atom claims after a failed alias decode."""

        if self.retention_budget is not None:
            self.retention_budget.release(self.retained_bytes)
        self.retained_bytes = 0


def _retain_price_atom_alias_group(
    retained_atoms: _RetainedPriceAtoms,
    physical_aliases: list[tuple[int, _SharedLogicalBlock]],
    requested_key_set: set[int],
    block_span: int,
    schema_name: str,
) -> None:
    representative_key, logical_block = physical_aliases[0]
    requested_offsets = {
        atom_key - block_key * block_span
        for block_key, _alias_block in physical_aliases
        for atom_key in requested_key_set
        if block_key * block_span <= atom_key < (block_key + 1) * block_span
    }
    representative_start = representative_key * block_span
    sidecars_override("_claim_logical_block_processing", _claim_logical_block_processing)(
        logical_block,
        schema_name=schema_name,
    )
    decoded_by_representative_key = sidecars_override("_decode_price_atom_block", _decode_price_atom_block)(
        logical_block.payload,
        block_key=representative_key,
        entry_count=logical_block.entry_count,
        block_span=block_span,
        requested_keys={representative_start + requested_offset for requested_offset in requested_offsets},
    )
    atoms_by_offset = {
        atom_key - representative_start: price_atom for atom_key, price_atom in decoded_by_representative_key.items()
    }
    for block_key, _alias_block in physical_aliases:
        block_start = block_key * block_span
        for atom_offset, price_atom in atoms_by_offset.items():
            atom_key = block_start + atom_offset
            if atom_key in requested_key_set:
                retained_atoms.add(atom_key, price_atom)


def _price_atoms_from_aliases(
    logical_blocks: Mapping[int, _SharedLogicalBlock],
    *,
    requested_key_set: set[int],
    block_span: int,
    schema_name: str,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, Any]:
    """Parse each distinct logical atom payload once and rebase its offsets."""

    retained_atoms = _RetainedPriceAtoms(retention_budget, {})
    logical_blocks_by_identity_fn = sidecars_override(
        "_logical_blocks_by_physical_identity",
        _logical_blocks_by_physical_identity,
    )
    retain_alias_group_fn = sidecars_override("_retain_price_atom_alias_group", _retain_price_atom_alias_group)
    try:
        for physical_aliases in logical_blocks_by_identity_fn(logical_blocks).values():
            retain_alias_group_fn(
                retained_atoms,
                physical_aliases,
                requested_key_set,
                block_span,
                schema_name,
            )
    except BaseException:
        retained_atoms.release()
        raise
    return retained_atoms.atoms_by_key
