# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-to-code set, intersection, and prepared code map sidecar readers."""

from __future__ import annotations

from collections.abc import (
    Callable,
    Iterable,
    Mapping,
)
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from api.ptg2_candidate_audit_capacity import (
    CandidateAuditDecodedRetentionBudget,
    retain_unique_integer_key_set,
)
from api.ptg2_candidate_audit_maps import INTEGER_MAP_BUCKET_BYTES as _AUDIT_INTEGER_MAP_BUCKET_BYTES
from api.ptg2_candidate_audit_maps import INTEGER_MAP_BYTES as _AUDIT_INTEGER_MAP_BYTES
from api.ptg2_candidate_audit_maps import INTEGER_SET_MEMBERSHIP_BYTES as _AUDIT_INTEGER_SET_MEMBERSHIP_BYTES
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.logical_blocks import (
    _claim_logical_block_processing,
    _logical_blocks_by_physical_identity,
    _shared_logical_blocks_by_key,
    _SharedLogicalBlock,
)
from api.ptg_serving.sidecars.models import (
    _PROVIDER_CODE_DECODED_BUCKET_BYTES,
    _PROVIDER_CODE_DECODED_MAP_BYTES,
    _PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES,
    _ProviderCodeRequests,
    _ValidatedProviderCodeRequests,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def lookup_provider_code_keys_from_db(
    session: Any,
    shared_snapshot_key: int,
    provider_set_keys: Iterable[int],
    *,
    schema_name: str = "mrf",
) -> dict[int, tuple[int, ...]]:
    """Read requested provider-set code memberships from fresh shared blocks."""

    from api.ptg2_db_serving_v3 import _requested_keys

    requested_keys = _requested_keys(provider_set_keys)
    return await sidecars_override("_lookup_provider_code_keys_from_db", _lookup_provider_code_keys_from_db)(
        session,
        shared_snapshot_key,
        requested_keys,
        schema_name=schema_name,
    )


async def lookup_provider_code_intersections_from_db(
    session: Any,
    shared_snapshot_key: int,
    provider_set_keys: Iterable[int],
    requested_code_keys: Iterable[int],
    *,
    max_retained_memberships: int | None = None,
    schema_name: str = "mrf",
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    inputs_are_normalized: bool = False,
) -> dict[int, tuple[int, ...]]:
    """Validate memberships while retaining only the requested code keys."""

    from api.ptg2_db_serving_v3 import _requested_keys

    if inputs_are_normalized:
        normalized_provider_keys = _validated_prepared_keys(
            provider_set_keys,
            category="provider",
        )
        normalized_code_keys = _validated_prepared_keys(
            requested_code_keys,
            category="code",
        )
    else:
        normalized_provider_keys = _requested_keys(provider_set_keys)
        normalized_code_keys = _requested_keys(requested_code_keys)
    requested_code_key_set, retained_code_set_bytes = sidecars_override(
        "retain_unique_integer_key_set", retain_unique_integer_key_set
    )(
        normalized_code_keys,
        decoded_retention_budget,
        category="provider-code intersection",
    )
    try:
        return await sidecars_override("_lookup_provider_code_keys_from_db", _lookup_provider_code_keys_from_db)(
            session,
            shared_snapshot_key,
            normalized_provider_keys,
            requested_code_key_set=requested_code_key_set,
            max_retained_memberships=max_retained_memberships,
            schema_name=schema_name,
            decoded_retention_budget=decoded_retention_budget,
        )
    finally:
        if decoded_retention_budget is not None:
            decoded_retention_budget.release(retained_code_set_bytes)


def _validated_prepared_keys(
    integer_keys: Iterable[int],
    *,
    category: str,
) -> tuple[int, ...]:
    """Accept one already normalized dimension without copying it."""

    if not isinstance(integer_keys, tuple):
        raise PTG2ManifestArtifactError(f"PTG2 prepared {category} keys must be an immutable tuple")
    previous_key: int | None = None
    for integer_key in integer_keys:
        if (
            type(integer_key) is not int
            or integer_key < 0
            or (previous_key is not None and integer_key <= previous_key)
        ):
            raise PTG2ManifestArtifactError(f"PTG2 prepared {category} keys must be unique sorted nonnegative integers")
        previous_key = integer_key
    return integer_keys


async def lookup_provider_code_map_from_db(
    session: Any,
    shared_snapshot_key: int,
    requested_code_keys_by_provider_set: Mapping[int, Iterable[int]],
    *,
    max_retained_memberships: int | None = None,
    schema_name: str = "mrf",
) -> dict[int, tuple[int, ...]]:
    """Validate provider code sets against their exact requested coordinates."""

    requests = _normalize_provider_code_requests(
        requested_code_keys_by_provider_set,
        max_memberships=max_retained_memberships,
    )
    if not requests.provider_set_keys:
        return {}
    return await _lookup_prepared_code_map_from_db(
        session,
        shared_snapshot_key,
        requests,
        max_retained_memberships=max_retained_memberships,
        schema_name=schema_name,
    )


def _freeze_provider_code_requests(
    code_keys_by_provider_set: Mapping[int, AbstractSet[int]],
    *,
    membership_count: int,
) -> _ValidatedProviderCodeRequests:
    """Freeze one already-deduplicated request map without rebuilding it."""

    from api.ptg2_db_serving_v3 import _requested_keys

    requested_keys = _requested_keys(code_keys_by_provider_set)
    if requested_keys and requested_keys[-1] > 0x7FFFFFFF:
        raise PTG2ManifestArtifactError("PTG2 v3 serving keys must fit in signed PostgreSQL integers")
    normalized_code_keys_by_provider_set: dict[int, tuple[int, ...]] = {}
    observed_membership_count = 0
    for provider_set_key in requested_keys:
        normalized_code_keys = tuple(sorted(code_keys_by_provider_set[provider_set_key]))
        if normalized_code_keys and normalized_code_keys[0] < 0:
            raise PTG2ManifestArtifactError("PTG2 v3 serving keys cannot be negative")
        if normalized_code_keys and normalized_code_keys[-1] > 0x7FFFFFFF:
            raise PTG2ManifestArtifactError("PTG2 v3 serving keys must fit in signed PostgreSQL integers")
        observed_membership_count += len(normalized_code_keys)
        normalized_code_keys_by_provider_set[provider_set_key] = normalized_code_keys
    if observed_membership_count != membership_count:
        raise PTG2ManifestArtifactError("PTG2 provider-code request membership count is inconsistent")
    return _ValidatedProviderCodeRequests(
        provider_set_keys=requested_keys,
        code_keys_by_provider_set=MappingProxyType(normalized_code_keys_by_provider_set),
        membership_count=membership_count,
    )


def _postgres_integer_key(source_key: int) -> int:
    """Normalize one key within PostgreSQL's signed integer range."""

    normalized_key = int(source_key)
    if normalized_key < 0:
        raise PTG2ManifestArtifactError("PTG2 v3 serving keys cannot be negative")
    if normalized_key > 0x7FFFFFFF:
        raise PTG2ManifestArtifactError("PTG2 v3 serving keys must fit in signed PostgreSQL integers")
    return normalized_key


def _validate_provider_code_request_capacity(
    code_key: int,
    distinct_code_keys: set[int] | None,
    membership_count: int,
    *,
    max_memberships: int | None,
    membership_limit_error_message: str | None,
    max_distinct_code_keys: int | None,
    distinct_code_limit_error_message: str | None,
) -> None:
    """Reject one new exact membership before retaining it."""

    if (
        distinct_code_keys is not None
        and max_distinct_code_keys is not None
        and code_key not in distinct_code_keys
        and len(distinct_code_keys) >= max_distinct_code_keys
    ):
        raise PTG2ManifestArtifactError(
            distinct_code_limit_error_message or "PTG2 provider-code requested key scope exceeds its limit"
        )
    if max_memberships is not None and membership_count >= max_memberships:
        raise PTG2ManifestArtifactError(
            membership_limit_error_message or "PTG2 provider-code intersections exceed their retention limit"
        )


def _normalize_provider_code_requests(
    requested_code_keys_by_provider_set: Mapping[int, Iterable[int]],
    *,
    max_memberships: int | None,
    membership_limit_error_message: str | None = None,
    max_distinct_code_keys: int | None = None,
    distinct_code_limit_error_message: str | None = None,
) -> _ValidatedProviderCodeRequests:
    """Normalize an untrusted provider-to-code request map exactly once."""

    if max_memberships is not None and max_memberships < 1:
        raise PTG2ManifestArtifactError("PTG2 provider-code retention limit must be positive")
    code_keys_by_provider_set: dict[int, set[int]] = {}
    distinct_code_keys = set() if max_distinct_code_keys is not None else None
    membership_count = 0
    for source_provider_set_key, source_code_keys in requested_code_keys_by_provider_set.items():
        provider_set_key = _postgres_integer_key(source_provider_set_key)
        normalized_code_keys = code_keys_by_provider_set.get(provider_set_key)
        for source_code_key in source_code_keys:
            code_key = _postgres_integer_key(source_code_key)
            if normalized_code_keys is not None and code_key in normalized_code_keys:
                continue
            _validate_provider_code_request_capacity(
                code_key,
                distinct_code_keys,
                membership_count,
                max_memberships=max_memberships,
                membership_limit_error_message=membership_limit_error_message,
                max_distinct_code_keys=max_distinct_code_keys,
                distinct_code_limit_error_message=(distinct_code_limit_error_message),
            )
            if normalized_code_keys is None:
                normalized_code_keys = set()
                code_keys_by_provider_set[provider_set_key] = normalized_code_keys
            normalized_code_keys.add(code_key)
            if distinct_code_keys is not None:
                distinct_code_keys.add(code_key)
            membership_count += 1
    return _freeze_provider_code_requests(
        code_keys_by_provider_set,
        membership_count=membership_count,
    )


async def _lookup_prepared_code_map_from_db(
    session: Any,
    shared_snapshot_key: int,
    requests: _ValidatedProviderCodeRequests,
    *,
    max_retained_memberships: int | None,
    schema_name: str,
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, tuple[int, ...]]:
    """Read one validated exact request map without normalizing it again."""

    if max_retained_memberships is not None:
        request_budget = _ProviderCodeRetentionBudget(max_retained_memberships)
        request_budget.claim(requests.membership_count)
    return await sidecars_override("_lookup_provider_code_keys_from_db", _lookup_provider_code_keys_from_db)(
        session,
        shared_snapshot_key,
        requests.provider_set_keys,
        requested_code_keys_by_provider_set=requests.code_keys_by_provider_set,
        max_retained_memberships=None,
        schema_name=schema_name,
        decoded_retention_budget=decoded_retention_budget,
    )


async def _lookup_provider_code_keys_from_db(
    session: Any,
    shared_snapshot_key: int,
    requested_keys: tuple[int, ...],
    *,
    requested_code_key_set: set[int] | None = None,
    requested_code_keys_by_provider_set: _ProviderCodeRequests | None = None,
    max_retained_memberships: int | None = None,
    schema_name: str,
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, tuple[int, ...]]:
    """Read each requested provider-code block with one retention policy."""

    from api.ptg2_db_serving_v3 import (
        PTG2_SERVING_BINARY_V3_PROVIDER_SET_CODES_KIND,
        PTG2_SERVING_BINARY_V3_PROVIDER_SET_KEY_BLOCK_SPAN,
        _block_keys_for,
    )
    from process.ptg_parts.ptg2_serving_binary_v3_code_intersection import (
        provider_code_selection,
    )

    if requested_code_key_set is not None and requested_code_keys_by_provider_set is not None:
        raise PTG2ManifestArtifactError("PTG2 provider-code selection modes are mutually exclusive")
    requested_code_selection = (
        provider_code_selection(requested_code_key_set) if requested_code_key_set is not None else None
    )
    retention_budget = (
        _ProviderCodeRetentionBudget(max_retained_memberships) if max_retained_memberships is not None else None
    )
    logical_blocks = await sidecars_override("_shared_logical_blocks_by_key", _shared_logical_blocks_by_key)(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=PTG2_SERVING_BINARY_V3_PROVIDER_SET_CODES_KIND,
        block_keys=_block_keys_for(requested_keys, PTG2_SERVING_BINARY_V3_PROVIDER_SET_KEY_BLOCK_SPAN),
    )
    return _provider_code_keys_from_aliases(
        logical_blocks,
        requested_key_set=requested_keys,
        requested_code_selection=requested_code_selection,
        requested_code_keys_by_provider_set=requested_code_keys_by_provider_set,
        retention_budget=retention_budget,
        decoded_retention_budget=decoded_retention_budget,
        schema_name=schema_name,
    )


def _requested_offsets_by_block(
    requested_key_set: Iterable[int],
    *,
    block_span: int,
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> tuple[dict[int, set[int]], int]:
    """Partition requested provider offsets once by their logical block."""

    retained_bytes = 0
    if decoded_retention_budget is not None:
        decoded_retention_budget.claim(
            _AUDIT_INTEGER_MAP_BYTES,
            category="the provider-code offset map",
        )
        retained_bytes = _AUDIT_INTEGER_MAP_BYTES
    offsets_by_block: dict[int, set[int]] = {}
    try:
        for provider_set_key in requested_key_set:
            block_key, requested_offset = divmod(provider_set_key, block_span)
            requested_offsets = offsets_by_block.get(block_key)
            if requested_offsets is None:
                if decoded_retention_budget is not None:
                    decoded_retention_budget.claim(
                        _AUDIT_INTEGER_MAP_BUCKET_BYTES,
                        category="a provider-code offset bucket",
                    )
                    retained_bytes += _AUDIT_INTEGER_MAP_BUCKET_BYTES
                requested_offsets = set()
                offsets_by_block[block_key] = requested_offsets
            if requested_offset in requested_offsets:
                continue
            if decoded_retention_budget is not None:
                decoded_retention_budget.claim(
                    _AUDIT_INTEGER_SET_MEMBERSHIP_BYTES,
                    category="a provider-code requested offset",
                )
                retained_bytes += _AUDIT_INTEGER_SET_MEMBERSHIP_BYTES
            requested_offsets.add(requested_offset)
    except BaseException:
        if decoded_retention_budget is not None:
            decoded_retention_budget.release(retained_bytes)
        raise
    return offsets_by_block, retained_bytes


@dataclass
class _ProviderCodeRetentionBudget:
    """Cumulative logical-membership cap shared across decoded blocks."""

    maximum_memberships: int
    retained_memberships: int = 0

    def __post_init__(self) -> None:
        if self.maximum_memberships < 1:
            raise PTG2ManifestArtifactError("PTG2 provider-code retention limit must be positive")

    def claim(self, membership_count: int) -> None:
        """Claim final logical memberships before retaining decoded tuples."""

        self.retained_memberships += membership_count
        if self.retained_memberships > self.maximum_memberships:
            raise PTG2ManifestArtifactError("PTG2 provider-code intersections exceed their retention limit")


def _requested_alias_counts(
    physical_aliases: Iterable[tuple[int, _SharedLogicalBlock]],
    requested_offsets_by_block: Mapping[int, AbstractSet[int]],
) -> dict[int, int]:
    """Count final logical deliveries for each decoded representative offset."""

    alias_count_by_offset: dict[int, int] = {}
    for block_key, _alias_block in physical_aliases:
        for requested_offset in requested_offsets_by_block.get(block_key, ()):
            alias_count_by_offset[requested_offset] = alias_count_by_offset.get(requested_offset, 0) + 1
    return alias_count_by_offset


def _requested_code_keys_by_representative_offset(
    physical_aliases: Iterable[tuple[int, _SharedLogicalBlock]],
    requested_offsets_by_block: Mapping[int, AbstractSet[int]],
    requested_code_keys_by_provider_set: _ProviderCodeRequests,
    *,
    block_span: int,
) -> dict[int, set[int]]:
    """Union only alias requests that address the same physical provider."""

    requested_code_keys_by_offset: dict[int, set[int]] = {}
    for block_key, _alias_block in physical_aliases:
        block_start = block_key * block_span
        for requested_offset in requested_offsets_by_block.get(block_key, ()):
            provider_set_key = block_start + requested_offset
            requested_code_keys_by_offset.setdefault(requested_offset, set()).update(
                requested_code_keys_by_provider_set[provider_set_key]
            )
    return requested_code_keys_by_offset


def _ordered_code_intersection(
    code_keys: tuple[int, ...],
    requested_code_keys: tuple[int, ...],
) -> tuple[int, ...]:
    """Filter two normalized key tuples without allocating lookup sets."""

    retained_code_keys: list[int] = []
    code_index = 0
    requested_index = 0
    while code_index < len(code_keys) and requested_index < len(requested_code_keys):
        code_key = code_keys[code_index]
        requested_code_key = requested_code_keys[requested_index]
        if code_key == requested_code_key:
            retained_code_keys.append(code_key)
            code_index += 1
            requested_index += 1
        elif code_key < requested_code_key:
            code_index += 1
        else:
            requested_index += 1
    return tuple(retained_code_keys)


@dataclass(frozen=True)
class _ProviderCodeDecodePlan:
    """Selections and retention callback for one physical alias group."""

    selections_by_provider_set: Mapping[int, Any] | None
    retention_callback: Callable[[int, tuple[int, ...]], None] | None


@dataclass(frozen=True)
class _ProviderCodeAliasContext:
    requested_offsets_by_block: Mapping[int, AbstractSet[int]]
    requested_code_selection: Any | None
    requested_code_keys_by_provider_set: _ProviderCodeRequests | None
    retention_budget: _ProviderCodeRetentionBudget | None
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None
    schema_name: str
    block_span: int


def _provider_code_decode_plan(
    physical_aliases: Iterable[tuple[int, _SharedLogicalBlock]],
    requested_offsets_by_block: Mapping[int, AbstractSet[int]],
    requested_code_keys_by_provider_set: _ProviderCodeRequests | None,
    retention_budget: _ProviderCodeRetentionBudget | None,
    representative_start: int,
    alias_count_by_offset: Mapping[int, int],
    *,
    block_span: int,
) -> _ProviderCodeDecodePlan:
    """Build request-local selections without caching decoded block contents."""

    if requested_code_keys_by_provider_set is None:
        return _ProviderCodeDecodePlan(
            None,
            _provider_retention_callback(
                retention_budget,
                representative_start,
                alias_count_by_offset,
            ),
        )
    from process.ptg_parts.ptg2_serving_binary_v3_code_intersection import (
        provider_code_selection,
    )

    code_keys_by_offset = _requested_code_keys_by_representative_offset(
        physical_aliases,
        requested_offsets_by_block,
        requested_code_keys_by_provider_set,
        block_span=block_span,
    )
    selection_by_code_keys = {}
    selections_by_provider_set = {}
    for requested_offset, requested_code_keys in code_keys_by_offset.items():
        normalized_code_keys = tuple(sorted(requested_code_keys))
        selection = selection_by_code_keys.get(normalized_code_keys)
        if selection is None:
            selection = provider_code_selection(normalized_code_keys)
            selection_by_code_keys[normalized_code_keys] = selection
        selections_by_provider_set[representative_start + requested_offset] = selection
    return _ProviderCodeDecodePlan(
        selections_by_provider_set,
        None,
    )


def _provider_retention_callback(
    retention_budget: _ProviderCodeRetentionBudget | None,
    representative_start: int,
    alias_count_by_offset: Mapping[int, int],
) -> Callable[[int, tuple[int, ...]], None] | None:
    """Return an in-decoder claim that budgets all logical alias deliveries."""

    if retention_budget is None:
        return None

    def claim_retained_code_keys(
        provider_set_key: int,
        code_keys: tuple[int, ...],
    ) -> None:
        """Charge one decoded representative across its requested aliases."""

        requested_offset = provider_set_key - representative_start
        retention_budget.claim(len(code_keys) * alias_count_by_offset[requested_offset])

    return claim_retained_code_keys


def _retain_provider_aliases(
    code_keys_by_provider: dict[int, tuple[int, ...]],
    physical_aliases: Iterable[tuple[int, _SharedLogicalBlock]],
    code_keys_by_offset: Mapping[int, tuple[int, ...]],
    requested_offsets_by_block: Mapping[int, AbstractSet[int]],
    *,
    block_span: int,
    requested_code_keys_by_provider_set: _ProviderCodeRequests | None = None,
    retention_budget: _ProviderCodeRetentionBudget | None = None,
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> None:
    """Fan out decoded aliases, filtering and budgeting exact requests once."""

    ordered_intersection_fn = sidecars_override("_ordered_code_intersection", _ordered_code_intersection)
    for block_key, _alias_block in physical_aliases:
        block_start = block_key * block_span
        for requested_offset in requested_offsets_by_block.get(block_key, ()):
            code_keys = code_keys_by_offset.get(requested_offset)
            if code_keys is None:
                continue
            provider_set_key = block_start + requested_offset
            if requested_code_keys_by_provider_set is None:
                _claim_decoded_provider_code_bucket(
                    code_keys_by_provider,
                    provider_set_key,
                    code_keys,
                    decoded_retention_budget,
                )
                code_keys_by_provider[provider_set_key] = code_keys
                continue
            filtered_code_keys = ordered_intersection_fn(
                code_keys,
                requested_code_keys_by_provider_set[provider_set_key],
            )
            if retention_budget is not None:
                retention_budget.claim(len(filtered_code_keys))
            _claim_decoded_provider_code_bucket(
                code_keys_by_provider,
                provider_set_key,
                filtered_code_keys,
                decoded_retention_budget,
            )
            code_keys_by_provider[provider_set_key] = filtered_code_keys


def _claim_decoded_provider_code_bucket(
    code_keys_by_provider: Mapping[int, tuple[int, ...]],
    provider_set_key: int,
    code_keys: tuple[int, ...],
    retention_budget: CandidateAuditDecodedRetentionBudget | None,
) -> None:
    """Claim one provider/code bucket before inserting it in the result."""

    if provider_set_key in code_keys_by_provider:
        raise PTG2ManifestArtifactError("PTG2 provider-code artifact contains a duplicate provider key")
    if retention_budget is not None:
        retention_budget.claim(
            _PROVIDER_CODE_DECODED_BUCKET_BYTES + len(code_keys) * _PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES,
            category="a decoded provider/code bucket",
        )


def _decoded_provider_code_offsets(
    logical_block: _SharedLogicalBlock,
    representative_key: int,
    representative_start: int,
    alias_count_by_offset: Mapping[int, int],
    requested_code_selection: Any | None,
    decode_plan: _ProviderCodeDecodePlan,
    schema_name: str,
) -> dict[int, tuple[int, ...]]:
    """Decode one physical provider-code identity into relative offsets."""

    from api.ptg2_db_serving_v3 import _decode_provider_code_block

    sidecars_override("_claim_logical_block_processing", _claim_logical_block_processing)(
        logical_block,
        schema_name=schema_name,
    )
    decoded_by_representative_key = _decode_provider_code_block(
        logical_block.payload,
        block_key=representative_key,
        entry_count=logical_block.entry_count,
        requested_provider_set_keys={representative_start + offset for offset in alias_count_by_offset},
        requested_code_selection=requested_code_selection,
        requested_code_selections_by_provider_set=(decode_plan.selections_by_provider_set),
        claim_retained_code_keys=decode_plan.retention_callback,
    )
    return {
        provider_set_key - representative_start: code_keys
        for provider_set_key, code_keys in decoded_by_representative_key.items()
    }


def _retain_provider_code_alias_group(
    code_keys_by_provider: dict[int, tuple[int, ...]],
    physical_aliases: list[tuple[int, _SharedLogicalBlock]],
    context: _ProviderCodeAliasContext,
) -> None:
    representative_key, logical_block = physical_aliases[0]
    representative_start = representative_key * context.block_span
    alias_count_by_offset = _requested_alias_counts(
        physical_aliases,
        context.requested_offsets_by_block,
    )
    decode_plan = _provider_code_decode_plan(
        physical_aliases,
        context.requested_offsets_by_block,
        context.requested_code_keys_by_provider_set,
        context.retention_budget,
        representative_start,
        alias_count_by_offset,
        block_span=context.block_span,
    )
    code_keys_by_offset = _decoded_provider_code_offsets(
        logical_block,
        representative_key,
        representative_start,
        alias_count_by_offset,
        context.requested_code_selection,
        decode_plan,
        context.schema_name,
    )
    _retain_provider_aliases(
        code_keys_by_provider,
        physical_aliases,
        code_keys_by_offset,
        context.requested_offsets_by_block,
        block_span=context.block_span,
        requested_code_keys_by_provider_set=(context.requested_code_keys_by_provider_set),
        retention_budget=context.retention_budget,
        decoded_retention_budget=context.decoded_retention_budget,
    )


def _provider_code_keys_from_aliases(
    logical_blocks: Mapping[int, _SharedLogicalBlock],
    *,
    requested_key_set: AbstractSet[int] | tuple[int, ...],
    requested_code_selection: Any | None = None,
    requested_code_keys_by_provider_set: _ProviderCodeRequests | None = None,
    retention_budget: _ProviderCodeRetentionBudget | None = None,
    decoded_retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
    schema_name: str,
) -> dict[int, tuple[int, ...]]:
    """Parse each distinct logical provider-code payload once and rebase it."""
    from api.ptg2_db_serving_v3 import PTG2_SERVING_BINARY_V3_PROVIDER_SET_KEY_BLOCK_SPAN

    block_span = PTG2_SERVING_BINARY_V3_PROVIDER_SET_KEY_BLOCK_SPAN
    offsets_fn = sidecars_override("_requested_offsets_by_block", _requested_offsets_by_block)
    requested_offsets_by_block, retained_offset_bytes = offsets_fn(
        requested_key_set, block_span=block_span, decoded_retention_budget=decoded_retention_budget
    )
    code_keys_by_provider: dict[int, tuple[int, ...]] = {}
    is_decoded_map_claimed = False
    try:
        if decoded_retention_budget is not None:
            decoded_retention_budget.claim(_PROVIDER_CODE_DECODED_MAP_BYTES, category="the decoded provider/code map")
            is_decoded_map_claimed = True
        alias_context = _ProviderCodeAliasContext(
            requested_offsets_by_block=requested_offsets_by_block,
            requested_code_selection=requested_code_selection,
            requested_code_keys_by_provider_set=requested_code_keys_by_provider_set,
            retention_budget=retention_budget,
            decoded_retention_budget=decoded_retention_budget,
            schema_name=schema_name,
            block_span=block_span,
        )
        _retain_provider_code_groups(code_keys_by_provider, logical_blocks, alias_context)
    except BaseException:
        if decoded_retention_budget is not None and is_decoded_map_claimed:
            decoded_retention_budget.release(
                _PROVIDER_CODE_DECODED_MAP_BYTES
                + sum(
                    _PROVIDER_CODE_DECODED_BUCKET_BYTES + len(code_keys) * _PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES
                    for code_keys in code_keys_by_provider.values()
                )
            )
        raise
    finally:
        if decoded_retention_budget is not None:
            decoded_retention_budget.release(retained_offset_bytes)
    return code_keys_by_provider


def _retain_provider_code_groups(
    code_keys_by_provider: dict[int, tuple[int, ...]],
    logical_blocks: Mapping[int, _SharedLogicalBlock],
    alias_context: _ProviderCodeAliasContext,
) -> None:
    """Decode and retain every distinct provider-code alias group."""

    physical_alias_groups = sidecars_override(
        "_logical_blocks_by_physical_identity",
        _logical_blocks_by_physical_identity,
    )(logical_blocks).values()
    retain_alias_group_fn = sidecars_override("_retain_provider_code_alias_group", _retain_provider_code_alias_group)
    for physical_aliases in physical_alias_groups:
        retain_alias_group_fn(
            code_keys_by_provider,
            physical_aliases,
            alias_context,
        )


lookup_shared_provider_code_keys_from_db = lookup_provider_code_keys_from_db


lookup_shared_provider_code_intersections_from_db = lookup_provider_code_intersections_from_db


lookup_shared_provider_code_map_from_db = lookup_provider_code_map_from_db
