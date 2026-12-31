# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Retention constants, budget trackers, and data models for PTG sidecar readers."""

from __future__ import annotations

import re
from collections.abc import (
    Iterable,
    Mapping,
)
from dataclasses import dataclass
from typing import Any

from api.ptg2_candidate_audit_capacity import (
    INTEGER_KEY_ORDERING_BYTES,
    INTEGER_KEY_ORDERING_MEMBERSHIP_BYTES,
    INTEGER_KEY_SET_BYTES,
    INTEGER_KEY_SET_MEMBERSHIP_BYTES,
    INTEGER_KEY_TUPLE_BYTES,
    INTEGER_KEY_TUPLE_MEMBERSHIP_BYTES,
    CandidateAuditDecodedRetentionBudget,
)
from api.ptg2_shared_blocks import (
    _SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES,
    _SHARED_MAPPING_RECORD_RETAINED_BYTES,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_ProviderCodeRequests = Mapping[int, tuple[int, ...]]


_FORWARD_OCCURRENCE_RETAINED_BYTES = 256


_FORWARD_PRICE_KEY_RETAINED_BYTES = 48


_FORWARD_RESULT_MAP_RETAINED_BYTES = 224


_FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES = 144


_FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES = 8


_FORWARD_OCCURRENCE_BATCH_MAP_RETAINED_BYTES = 224


_FORWARD_OCCURRENCE_BATCH_MUTABLE_CODE_RETAINED_BYTES = 256


_FORWARD_OCCURRENCE_BATCH_FROZEN_CODE_RETAINED_BYTES = 144


_FORWARD_OCCURRENCE_BATCH_FROZEN_ROW_RETAINED_BYTES = 8


# CPython 3.14 retains three non-cached integers (3 * 32 allocator bytes), a
# three-slot tuple (72, rounded to 80), worst-case list growth attributed per
# row (32), and a transient three-slot coordinate tuple (also rounded to 80).
_FORWARD_FANOUT_ROW_RETAINED_BYTES = 288


_FORWARD_OCCURRENCE_BATCH_ROW_RETAINED_BYTES = _FORWARD_FANOUT_ROW_RETAINED_BYTES


# The compact logical-block index and one transient mapping read share the
# existing 64 MiB price-membership envelope. The per-block allowance covers
# both persistent dictionaries, compact digests, and one incoming identity.
PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK = 512


MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES = _SHARED_MAPPING_DEFAULT_MAX_RETAINED_BYTES


MAX_PRICE_MEMBERSHIP_CACHED_BLOCKS = (
    MAX_PRICE_MEMBERSHIP_ALIAS_RETAINED_BYTES // PRICE_MEMBERSHIP_ALIAS_INDEX_RETAINED_BYTES_PER_BLOCK
)


MAX_PRICE_MEMBERSHIP_CACHED_FRAGMENTS = 131_072


PRICE_MEMBERSHIP_TRANSIENT_BYTES_PER_FRAGMENT = 3 * _SHARED_MAPPING_RECORD_RETAINED_BYTES


_PRICE_MEMBERSHIP_PHYSICAL_IDENTITY_DOMAIN = b"healthporta.ptg2.price-membership-physical.v1\x00"


# The coordinate index retains a resize-safe dict base, then one dict slot,
# three-slot key tuple, and empty list for every logical fragment coordinate.
_FORWARD_COORDINATE_MAP_RETAINED_BYTES = 224


_FORWARD_COORDINATE_RETAINED_BYTES = 64 + 64 + 64


# A budgeted forward request keeps several normalized maps and indexes alive
# together. These allowances deliberately cover each newly-created copy rather
# than caller-owned candidate maps, which have already been claimed upstream.
_FORWARD_REQUEST_BASE_RETAINED_BYTES = 4096


_FORWARD_REQUEST_CODE_RETAINED_BYTES = 4096


# Covers a normalized dict entry, copied integer key, and insertion peak.
_FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES = 256


_FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES = 512


_FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES = 512


_FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES = 2048


_FORWARD_DISCOVERED_SHARD_RETAINED_BYTES = 1024


_FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES = 4096


_PRICE_MEMBERSHIP_OWNER_RETAINED_BYTES = 272


_PRICE_MEMBERSHIP_RETAINED_BYTES = 40


_PRICE_ATOM_RETAINED_BYTES = 2048


_PROVIDER_CODE_DECODED_MAP_BYTES = 224


_PROVIDER_CODE_DECODED_BUCKET_BYTES = 160


_PROVIDER_CODE_DECODED_MEMBERSHIP_BYTES = 16


def _retention_constant(name: str, default: int) -> int:
    return int(sidecars_override(name, default))


def forward_price_row_retention_upper_bound(rate_count: int) -> int:
    """Bound broad forward row/index retention from sealed cardinality."""

    if type(rate_count) is not int or rate_count < 0:
        raise ValueError("forward rate count must not be negative")
    fanout_row_bytes = _retention_constant("_FORWARD_FANOUT_ROW_RETAINED_BYTES", _FORWARD_FANOUT_ROW_RETAINED_BYTES)
    occurrence_bytes = _retention_constant("_FORWARD_OCCURRENCE_RETAINED_BYTES", _FORWARD_OCCURRENCE_RETAINED_BYTES)
    price_key_bytes = _retention_constant("_FORWARD_PRICE_KEY_RETAINED_BYTES", _FORWARD_PRICE_KEY_RETAINED_BYTES)
    result_map_bytes = _retention_constant("_FORWARD_RESULT_MAP_RETAINED_BYTES", _FORWARD_RESULT_MAP_RETAINED_BYTES)
    result_occ_bytes = _retention_constant(
        "_FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES", _FORWARD_RESULT_OCCURRENCE_RETAINED_BYTES
    )
    result_price_bytes = _retention_constant(
        "_FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES", _FORWARD_RESULT_PRICE_KEY_RETAINED_BYTES
    )
    parse_and_mutable_bytes = fanout_row_bytes + occurrence_bytes + price_key_bytes
    frozen_peak_bytes = occurrence_bytes + price_key_bytes + result_occ_bytes + result_price_bytes
    return result_map_bytes + rate_count * max(parse_and_mutable_bytes, frozen_peak_bytes)


def _forward_code_key_retention_peaks(
    code_count: int,
) -> tuple[int, int]:
    """Return normalization and retained-tuple code-key peaks."""

    normalized_peak_bytes = (
        INTEGER_KEY_SET_BYTES
        + code_count * INTEGER_KEY_SET_MEMBERSHIP_BYTES
        + INTEGER_KEY_ORDERING_BYTES
        + code_count * INTEGER_KEY_ORDERING_MEMBERSHIP_BYTES
    )
    retained_tuple_bytes = INTEGER_KEY_TUPLE_BYTES + code_count * INTEGER_KEY_TUPLE_MEMBERSHIP_BYTES
    return normalized_peak_bytes, retained_tuple_bytes


def _forward_visit_retention_upper_bound(
    rate_count: int,
    code_count: int,
    filter_coordinate_count: int,
    retained_code_tuple_bytes: int,
) -> int:
    """Bound request, physical-fragment, and mutable-row workspace."""

    request_workspace_bytes = _retention_constant(
        "_FORWARD_REQUEST_BASE_RETAINED_BYTES", _FORWARD_REQUEST_BASE_RETAINED_BYTES
    ) + code_count * (
        _retention_constant("_FORWARD_REQUEST_CODE_RETAINED_BYTES", _FORWARD_REQUEST_CODE_RETAINED_BYTES)
        + 2 * _retention_constant("_FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES", _FORWARD_FILTER_MAP_ENTRY_RETAINED_BYTES)
    )
    physical_row_workspace_bytes = rate_count * (
        _retention_constant("_FORWARD_DISCOVERED_SHARD_RETAINED_BYTES", _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES)
        + _retention_constant("_FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES", _FORWARD_FRAGMENT_WORKSPACE_RETAINED_BYTES)
        + _retention_constant("_FORWARD_COORDINATE_RETAINED_BYTES", _FORWARD_COORDINATE_RETAINED_BYTES)
        + _retention_constant("_FORWARD_FANOUT_ROW_RETAINED_BYTES", _FORWARD_FANOUT_ROW_RETAINED_BYTES)
        + _retention_constant("_FORWARD_OCCURRENCE_RETAINED_BYTES", _FORWARD_OCCURRENCE_RETAINED_BYTES)
        + _retention_constant("_FORWARD_PRICE_KEY_RETAINED_BYTES", _FORWARD_PRICE_KEY_RETAINED_BYTES)
    )
    filter_workspace_bytes = filter_coordinate_count * (
        _retention_constant(
            "_FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES", _FORWARD_PROVIDER_FILTER_COPY_RETAINED_BYTES
        )
        + _retention_constant("_FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES", _FORWARD_SOURCE_FILTER_COPY_RETAINED_BYTES)
        + _retention_constant(
            "_FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES", _FORWARD_OCCURRENCE_WORKSPACE_RETAINED_BYTES
        )
    )
    return (
        retained_code_tuple_bytes
        + request_workspace_bytes
        + _retention_constant("_FORWARD_COORDINATE_MAP_RETAINED_BYTES", _FORWARD_COORDINATE_MAP_RETAINED_BYTES)
        + _retention_constant("_FORWARD_RESULT_MAP_RETAINED_BYTES", _FORWARD_RESULT_MAP_RETAINED_BYTES)
        + physical_row_workspace_bytes
        + filter_workspace_bytes
    )


def forward_price_index_retention_upper_bound(
    rate_count: int,
    code_count: int,
    *,
    filter_coordinate_count: int | None = None,
) -> int:
    """Bound the complete decoded peak of one broad forward price index."""

    if type(code_count) is not int or code_count < 0:
        raise ValueError("forward code count must not be negative")
    row_bound_fn = sidecars_override("forward_price_row_retention_upper_bound", forward_price_row_retention_upper_bound)
    retained_row_bytes = row_bound_fn(rate_count)
    if filter_coordinate_count is None:
        filter_coordinate_count = rate_count
    if type(filter_coordinate_count) is not int or filter_coordinate_count < 0:
        raise ValueError("forward filter coordinate count must not be negative")
    filter_coordinate_count = max(rate_count, filter_coordinate_count)
    normalized_code_peak_bytes, retained_code_tuple_bytes = _forward_code_key_retention_peaks(code_count)
    visit_peak_bytes = _forward_visit_retention_upper_bound(
        rate_count,
        code_count,
        filter_coordinate_count,
        retained_code_tuple_bytes,
    )
    return max(
        normalized_code_peak_bytes,
        retained_code_tuple_bytes + retained_row_bytes,
        visit_peak_bytes,
    )


@dataclass(frozen=True)
class _ValidatedProviderCodeRequests:
    """One normalized, bounded provider-to-code request map."""

    provider_set_keys: tuple[int, ...]
    code_keys_by_provider_set: _ProviderCodeRequests
    membership_count: int


@dataclass(frozen=True)
class PTG2ServingBinaryRow:
    """One strict V3 forward row with its dense price key."""

    code_key: int
    provider_set_key: int
    provider_count: int | None
    price_set_global_id_128: str
    source_key: int
    price_key: int | None = None


class ForwardReadBudgetExceeded(RuntimeError):
    """One valid forward read exceeded its request-scoped physical cap."""


@dataclass
class ForwardReadBudget:
    """Bound cumulative physical work across related forward reads."""

    maximum_fragments: int
    maximum_raw_payload_bytes: int
    maximum_row_capacity: int | None = None
    fragment_count: int = 0
    raw_payload_bytes: int = 0
    active_read_row_capacity: int = 0
    active_result_row_capacity: int = 0
    peak_read_row_capacity: int = 0
    peak_result_row_capacity: int = 0

    def __post_init__(self) -> None:
        limits = (self.maximum_fragments, self.maximum_raw_payload_bytes)
        if any(isinstance(limit, bool) or int(limit) <= 0 for limit in limits):
            raise PTG2ManifestArtifactError("PTG2 forward physical scan budget is invalid")
        self.maximum_fragments = int(self.maximum_fragments)
        self.maximum_raw_payload_bytes = int(self.maximum_raw_payload_bytes)
        if self.maximum_row_capacity is not None:
            if isinstance(self.maximum_row_capacity, bool) or int(self.maximum_row_capacity) <= 0:
                raise PTG2ManifestArtifactError("PTG2 forward row-capacity budget is invalid")
            self.maximum_row_capacity = int(self.maximum_row_capacity)

    def claim(self, raw_payload_bytes: int) -> None:
        """Charge one authenticated fragment before decoding it."""

        normalized_raw_bytes = int(raw_payload_bytes)
        next_fragment_count = self.fragment_count + 1
        next_raw_payload_bytes = self.raw_payload_bytes + normalized_raw_bytes
        if (
            normalized_raw_bytes < 0
            or next_fragment_count > self.maximum_fragments
            or next_raw_payload_bytes > self.maximum_raw_payload_bytes
        ):
            raise ForwardReadBudgetExceeded("PTG2 forward read exceeds its sealed physical scan budget")
        self.fragment_count = next_fragment_count
        self.raw_payload_bytes = next_raw_payload_bytes

    def claim_page_capacity(
        self,
        *,
        page_count: int,
        raw_payload_bytes: int,
    ) -> None:
        """Charge bounded page probes before issuing any of their reads."""

        normalized_page_count = int(page_count)
        normalized_raw_bytes = int(raw_payload_bytes)
        next_fragment_count = self.fragment_count + normalized_page_count
        next_raw_payload_bytes = self.raw_payload_bytes + normalized_raw_bytes
        if (
            normalized_page_count < 0
            or normalized_raw_bytes < 0
            or next_fragment_count > self.maximum_fragments
            or next_raw_payload_bytes > self.maximum_raw_payload_bytes
        ):
            raise ForwardReadBudgetExceeded("PTG2 forward read exceeds its sealed physical scan budget")
        self.fragment_count = next_fragment_count
        self.raw_payload_bytes = next_raw_payload_bytes

    def reserve_row_capacity(
        self,
        *,
        read_rows: int,
        result_rows: int,
    ) -> None:
        """Charge worst-case physical and logical rows before code I/O."""

        normalized_read_rows = int(read_rows)
        normalized_result_rows = int(result_rows)
        next_read_capacity = self.active_read_row_capacity + normalized_read_rows
        next_result_capacity = self.active_result_row_capacity + normalized_result_rows
        if (
            normalized_read_rows < 0
            or normalized_result_rows < 0
            or self.maximum_row_capacity is None
            or next_read_capacity > self.maximum_row_capacity
            or next_result_capacity > self.maximum_row_capacity
        ):
            raise ForwardReadBudgetExceeded("PTG2 forward read exceeds its sealed row-capacity budget")
        self.active_read_row_capacity = next_read_capacity
        self.active_result_row_capacity = next_result_capacity
        self.peak_read_row_capacity = max(
            self.peak_read_row_capacity,
            next_read_capacity,
        )
        self.peak_result_row_capacity = max(
            self.peak_result_row_capacity,
            next_result_capacity,
        )

    def release_row_capacity(
        self,
        *,
        read_rows: int,
        result_rows: int,
    ) -> None:
        """Release one merge's temporary row reservation."""

        normalized_read_rows = int(read_rows)
        normalized_result_rows = int(result_rows)
        if (
            normalized_read_rows < 0
            or normalized_result_rows < 0
            or normalized_read_rows > self.active_read_row_capacity
            or normalized_result_rows > self.active_result_row_capacity
        ):
            raise RuntimeError("PTG2 forward row-capacity release is invalid")
        self.active_read_row_capacity -= normalized_read_rows
        self.active_result_row_capacity -= normalized_result_rows


@dataclass(frozen=True)
class _ForwardLookupOptions:
    """Options for one strict V3 forward-block read."""

    shared_snapshot_key: int
    price_dictionary_item_count: int
    price_dictionary_block_bytes: int
    provider_shard_span: int | None = None
    provider_set_keys: Iterable[int] | None = None
    provider_counts_by_key: Mapping[int, int] | None = None
    source_count: int | None = None
    schema_name: str = "mrf"
    scan_budget: ForwardReadBudget | None = None


@dataclass(frozen=True)
class _ForwardBatchOptions:
    """Options for a strict V3 forward-block batch read."""

    shared_snapshot_key: int
    source_count: int
    price_dictionary_item_count: int
    price_dictionary_block_bytes: int
    provider_shard_span: int | None = None
    provider_set_keys: Iterable[int] | None = None
    provider_set_keys_by_code: Mapping[int, Iterable[int]] | None = None
    source_keys_by_code: Mapping[int, Iterable[int]] | None = None
    occurrence_keys: Iterable[tuple[int, int, int]] | None = None
    provider_counts_by_key: Mapping[int, int] | None = None
    schema_name: str = "mrf"


@dataclass
class _ForwardTemporaryRetention:
    """Own every temporary decoded claim made by one forward visit."""

    budget: CandidateAuditDecodedRetentionBudget | None
    retained_bytes: int = 0

    def claim(self, byte_count: int, *, category: str) -> None:
        """Claim before allocation and remember the exact cleanup amount."""

        if self.budget is None or not byte_count:
            return
        self.budget.claim(byte_count, category=category)
        self.retained_bytes += byte_count

    def release(self) -> None:
        """Release the complete workspace once, including on cancellation."""

        if self.budget is not None and self.retained_bytes:
            retained_bytes = self.retained_bytes
            self.retained_bytes = 0
            self.budget.release(retained_bytes)


@dataclass(frozen=True)
class _ForwardFragmentCursor:
    """Ordering state carried across adjacent physical fragments."""

    provider_set_key: int | None = None
    occurrence: tuple[int, int] | None = None


@dataclass(frozen=True)
class _ForwardFragmentValidation:
    """Bounds required to validate one authoritative forward fragment."""

    expected_source_count: int | None
    price_item_count: int | None = None
    provider_key_min: int | None = None
    provider_key_max: int | None = None
    source_filter: frozenset[int] | None = None
    prefix_bound: tuple[int, bool] | None = None
    allow_unbounded_native: bool = False


@dataclass(frozen=True)
class _ForwardShardVisitOptions:
    code_key: int
    expected_block_keys: Iterable[int]
    provider_set_keys: Iterable[int] | None
    expected_source_count: int | None
    price_item_count: int
    provider_shard_span: int | None = None
    source_keys: Iterable[int] | None = None


@dataclass(frozen=True)
class _PreparedProviderSetFilter:
    """Validated immutable provider-set filter shared by shard visits."""

    keys: frozenset[int] | None


@dataclass(frozen=True)
class _ForwardBatchFragmentView:
    """One logical consumer of a request-local physical forward fragment."""

    code_key: int
    block_key: int
    fragment_no: int
    provider_key_min: int
    provider_key_max: int
    provider_filter: frozenset[int] | None
    source_filter: frozenset[int] | None
    occurrence_filter: frozenset[tuple[int, int]] | None
    fragment_row: Mapping[str, Any]


@dataclass(frozen=True)
class _ParsedForwardFragment:
    """Ordering metadata produced by one physical forward payload parse."""

    first_provider_set_key: int
    first_occurrence: tuple[int, int]
    last_cursor: _ForwardFragmentCursor
    source_count: int


@dataclass
class _ForwardFanoutCapture:
    """Retain one physical fragment's first row and logical deliveries."""

    exact_views_by_occurrence: Mapping[
        tuple[int, int],
        tuple[_ForwardBatchFragmentView, ...],
    ]
    fallback_views: tuple[_ForwardBatchFragmentView, ...]
    provider_filter_set: frozenset[int] | None
    retained_by_coordinate: dict[
        tuple[int, int, int],
        list[tuple[int, int, int]],
    ]
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None
    first_provider_set_key: int | None = None
    first_occurrence: tuple[int, int] | None = None

    def __call__(
        self,
        provider_set_key: int,
        price_key: int,
        source_key: int,
    ) -> None:
        if self.first_provider_set_key is None:
            self.capture_first(provider_set_key, price_key, source_key)
        exact_views = self.exact_views_by_occurrence.get(
            (provider_set_key, source_key),
            (),
        )
        for view in exact_views:
            self._retain(view, provider_set_key, price_key, source_key)
        for view in self.fallback_views:
            is_provider_match = view.provider_filter is None or provider_set_key in view.provider_filter
            is_source_match = view.source_filter is None or source_key in view.source_filter
            if is_provider_match and is_source_match:
                self._retain(view, provider_set_key, price_key, source_key)

    def capture_first(
        self,
        provider_set_key: int,
        price_key: int,
        source_key: int,
    ) -> None:
        """Record physical ordering state without retaining an unmatched row."""

        if self.first_provider_set_key is None:
            self.first_provider_set_key = provider_set_key
            self.first_occurrence = (price_key, source_key)

    def _retain(
        self,
        view: _ForwardBatchFragmentView,
        provider_set_key: int,
        price_key: int,
        source_key: int,
    ) -> None:
        if self.retention_budget is not None:
            self.retention_budget.claim(
                _FORWARD_FANOUT_ROW_RETAINED_BYTES,
                category="a decoded forward fanout row",
            )
        try:
            coordinate = (view.code_key, view.block_key, view.fragment_no)
            self.retained_by_coordinate[coordinate].append((provider_set_key, price_key, source_key))
        except BaseException:
            if self.retention_budget is not None:
                self.retention_budget.release(_FORWARD_FANOUT_ROW_RETAINED_BYTES)
            raise


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND = "by_code_provider_shard_v1"


_SERVING_BINARY_BY_CODE_DICTIONARY_KIND = "by_code_price_dictionary"


_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN_DEFAULT = 1024


_SERVING_BINARY_BY_CODE_BLOCK_SPAN = 1 << 31


_SERVING_BINARY_MAX_DENSE_KEY = 2**31 - 1
