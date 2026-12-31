# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded forward prefix collection, price ID lookups, and block presence checks."""

from __future__ import annotations

import heapq
from collections.abc import Iterable
from dataclasses import (
    dataclass,
    field,
)
from typing import Any

from sqlalchemy import text

from api.ptg2_shared_blocks import (
    PTG2_SHARED_PROJECTION_GENERATIONS,
    PTG2SharedBlockError,
    stream_shared_blocks,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.forward_decode import _visit_serving_binary_by_code_record
from api.ptg_serving.sidecars.forward_rows import (
    _lookup_forward_references,
    _materialize_forward_rows,
)
from api.ptg_serving.sidecars.models import (
    _SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
    PTG2ServingBinaryRow,
    _ForwardFragmentCursor,
    _ForwardFragmentValidation,
    _ForwardLookupOptions,
)
from api.ptg_serving.sidecars.shards import (
    _forward_code_block_bounds,
    _forward_provider_range_for_block,
    _normalized_code_key,
    _normalized_price_item_count,
    _packed_finalizer_block_keys_by_range,
    _required_shared_snapshot_key,
    _serving_binary_dictionary_values_for_keys,
)
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


def _forward_prefix_rank(
    provider_set_key: int,
    price_key: int,
    source_key: int,
    *,
    descending: bool,
) -> tuple[int, int, int]:
    return (
        -int(price_key) if descending else int(price_key),
        int(provider_set_key),
        int(source_key),
    )


_RetainedForwardPrefixOccurrence = tuple[
    tuple[int, int, int, int],
    int,
    int,
    int,
    int,
]


@dataclass
class _ForwardPrefixCollector:
    code_key: int
    provider_filter: set[int] | None
    source_count: int | None
    price_item_count: int
    provider_shard_span: int | None
    descending: bool
    limit: int
    expected_block_keys: set[int]
    retained_occurrences: list[_RetainedForwardPrefixOccurrence] = field(default_factory=list)
    occurrence_ordinal: int = 0
    current_block_key: int | None = None
    previous_provider_set_key: int | None = None
    previous_occurrence: tuple[int, int] | None = None
    provider_key_min: int = 0
    provider_key_max: int = 0
    observed_source_count: int | None = None
    expected_fragment_no: int = 0

    def retain(self, provider_set_key: int, price_key: int, source_key: int) -> None:
        """Retain one occurrence only when it crosses the bounded heap."""

        ordinal = self.occurrence_ordinal
        self.occurrence_ordinal += 1
        rank = _forward_prefix_rank(
            provider_set_key,
            price_key,
            source_key,
            descending=self.descending,
        )
        candidate = (
            (-rank[0], -rank[1], -rank[2], -ordinal),
            int(provider_set_key),
            int(price_key),
            int(source_key),
            ordinal,
        )
        if len(self.retained_occurrences) < self.limit:
            heapq.heappush(self.retained_occurrences, candidate)
        elif candidate > self.retained_occurrences[0]:
            heapq.heapreplace(self.retained_occurrences, candidate)

    def _start_block(self, block_key: int) -> None:
        if self.current_block_key is not None and block_key <= self.current_block_key:
            raise PTG2ManifestArtifactError("PTG2 v3 forward shard blocks are not ordered")
        self.current_block_key = block_key
        self.expected_fragment_no = 0
        self.previous_provider_set_key = None
        self.previous_occurrence = None
        self.provider_key_min, self.provider_key_max = sidecars_override(
            "_forward_provider_range_for_block",
            _forward_provider_range_for_block,
        )(
            self.code_key,
            block_key,
            self.provider_shard_span,
        )

    def consume(self, fragment: Any) -> None:
        """Validate and visit one ordered streamed forward fragment."""

        if fragment.block_key not in self.expected_block_keys:
            raise PTG2ManifestArtifactError("PTG2 v3 forward stream returned an unexpected shard block")
        if fragment.block_key != self.current_block_key:
            self._start_block(fragment.block_key)
        if fragment.fragment_no != self.expected_fragment_no:
            raise PTG2ManifestArtifactError("PTG2 v3 provider-shard fragments are not contiguous")
        self.expected_fragment_no += 1
        fragment_cursor, fragment_source_count = sidecars_override(
            "_visit_serving_binary_by_code_record",
            _visit_serving_binary_by_code_record,
        )(
            {
                "block_no": fragment.fragment_no,
                "entry_count": fragment.entry_count,
                "_decoded_payload": fragment.payload,
            },
            provider_filter=self.provider_filter,
            fragment_cursor=_ForwardFragmentCursor(
                provider_set_key=self.previous_provider_set_key,
                occurrence=self.previous_occurrence,
            ),
            validation=_ForwardFragmentValidation(
                expected_source_count=self.source_count,
                price_item_count=self.price_item_count,
                provider_key_min=self.provider_key_min,
                provider_key_max=self.provider_key_max,
                prefix_bound=(self.limit, self.descending),
            ),
            occurrence_consumer=self.retain,
        )
        self.previous_provider_set_key = fragment_cursor.provider_set_key
        self.previous_occurrence = fragment_cursor.occurrence
        if self.observed_source_count not in (None, fragment_source_count):
            raise PTG2ManifestArtifactError("PTG2 v3 grouped by-code fragments disagree on source_count")
        self.observed_source_count = fragment_source_count

    def selected_keys(self) -> list[tuple[int, int, int]]:
        """Return retained occurrences in the exact public response order."""

        selected = sorted(
            (
                (provider_set_key, price_key, source_key, ordinal)
                for (
                    _heap_rank,
                    provider_set_key,
                    price_key,
                    source_key,
                    ordinal,
                ) in self.retained_occurrences
            ),
            key=lambda item: (
                _forward_prefix_rank(item[0], item[1], item[2], descending=self.descending),
                item[3],
            ),
        )
        return [
            (provider_set_key, price_key, source_key) for provider_set_key, price_key, source_key, _ordinal in selected
        ]


async def _collect_forward_prefix(
    session: Any,
    options: _ForwardLookupOptions,
    block_keys: Iterable[int],
    require_all: bool,
    collector: _ForwardPrefixCollector,
) -> None:
    try:
        async for fragment in sidecars_override("stream_shared_blocks", stream_shared_blocks)(
            session,
            schema_name=options.schema_name,
            snapshot_key=_required_shared_snapshot_key(options.shared_snapshot_key),
            object_kind=_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
            block_keys=block_keys,
            require_all=require_all,
        ):
            if options.scan_budget is not None:
                options.scan_budget.claim(len(fragment.payload))
            collector.consume(fragment)
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc


def _forward_response_rank(
    row: PTG2ServingBinaryRow,
    *,
    descending: bool,
) -> tuple[int, int, int, int]:
    if row.price_key is None or row.provider_count is None:
        raise PTG2ManifestArtifactError("PTG2 bounded forward row is missing a dense rank field")
    return (
        -row.price_key if descending else row.price_key,
        row.provider_set_key,
        row.source_key,
        row.provider_count,
    )


def _forward_prefix_collector(
    options: _ForwardLookupOptions,
    code_key: int,
    provider_filter: Iterable[int] | None,
    block_keys: Iterable[int],
    descending: bool,
    limit: int,
) -> _ForwardPrefixCollector:
    return _ForwardPrefixCollector(
        code_key=code_key,
        provider_filter=(set(provider_filter) if provider_filter is not None else None),
        source_count=options.source_count,
        price_item_count=_normalized_price_item_count(options.price_dictionary_item_count),
        provider_shard_span=options.provider_shard_span,
        descending=descending,
        limit=limit,
        expected_block_keys=set(block_keys),
    )


async def _materialize_forward_prefix(
    session: Any,
    options: _ForwardLookupOptions,
    code_key: int,
    decoded_keys: list[tuple[int, int, int]],
    descending: bool,
) -> tuple[PTG2ServingBinaryRow, ...]:
    provider_counts_by_key, price_ids_by_key = await sidecars_override(
        "_lookup_forward_references",
        _lookup_forward_references,
    )(
        session,
        options,
        decoded_keys,
    )
    # provider_count is functionally dependent on provider_set_key, so adding it
    # cannot change which occurrences crossed the bounded heap boundary.
    response_rows = sidecars_override("_materialize_forward_rows", _materialize_forward_rows)(
        code_key,
        decoded_keys,
        provider_counts_by_key,
        price_ids_by_key,
    )
    return tuple(
        sorted(
            response_rows,
            key=lambda row: _forward_response_rank(
                row,
                descending=descending,
            ),
        )
    )


async def lookup_code_prefix_occurrences_from_db(
    session: Any,
    code_key: int,
    *,
    limit: int,
    descending: bool = False,
    **read_options: Any,
) -> list[tuple[int, int, int]]:
    """Return dense occurrences while validating every complete forward fragment."""
    from api.ptg2_forward_prefix import collect_dense_code_prefix

    return await collect_dense_code_prefix(session, code_key, limit=limit, descending=descending, **read_options)


async def lookup_code_prefix_rows_from_db(
    session: Any,
    code_key: int,
    *,
    limit: int,
    descending: bool = False,
    **read_options: Any,
) -> tuple[PTG2ServingBinaryRow, ...]:
    """Return the exact best bounded prefix while validating the full code block."""

    from api.ptg2_forward_prefix import materialize_code_prefix_rows

    return await materialize_code_prefix_rows(session, code_key, limit=limit, descending=descending, **read_options)


async def lookup_price_ids_from_db(
    session: Any,
    price_keys: Iterable[int],
    *,
    shared_snapshot_key: int,
    price_dictionary_item_count: int,
    price_dictionary_block_bytes: int,
    source_count: int | None = None,
    schema_name: str = "mrf",
) -> dict[int, str]:
    """Read selected dense price IDs from fresh shared dictionary fragments."""

    normalized_price_keys = {int(price_key) for price_key in price_keys}
    if not normalized_price_keys:
        return {}
    return await sidecars_override(
        "_serving_binary_dictionary_values_for_keys",
        _serving_binary_dictionary_values_for_keys,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        artifact_kind=_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        item_keys=normalized_price_keys,
        item_count=price_dictionary_item_count,
        block_bytes=price_dictionary_block_bytes,
        schema_name=schema_name,
    )


async def has_serving_binary_code_block(
    session: Any,
    code_key: int,
    *,
    shared_snapshot_key: int,
    schema_name: str = "mrf",
) -> bool:
    """Return whether a sealed layout has a shard in the code-key range."""

    normalized_code_key = _normalized_code_key(code_key)
    lower_bound, upper_bound = _forward_code_block_bounds(normalized_code_key)
    packed_keys = await sidecars_override(
        "_packed_finalizer_block_keys_by_range",
        _packed_finalizer_block_keys_by_range,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        object_kind=_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        ranges=((normalized_code_key, lower_bound, upper_bound - 1),),
        maximum_pack_rows=1,
    )
    if packed_keys is not None:
        return bool(packed_keys[normalized_code_key])
    schema = _quote_ident(schema_name)
    block_exists_result = await session.execute(
        text(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {schema}.ptg2_v3_snapshot_layout layout
                  JOIN {schema}.ptg2_v3_snapshot_block mapping
                    ON mapping.snapshot_key = layout.snapshot_key
                 WHERE layout.snapshot_key = :snapshot_key
                   AND layout.state = 'sealed'
                   AND layout.generation = ANY(
                       CAST(:shared_projection_generations AS text[])
                   )
                   AND mapping.object_kind = :object_kind
                   AND mapping.block_key >= :lower_bound
                   AND mapping.block_key < :upper_bound
                 LIMIT 1
            )
            """
        ),
        {
            "snapshot_key": _required_shared_snapshot_key(shared_snapshot_key),
            "shared_projection_generations": PTG2_SHARED_PROJECTION_GENERATIONS,
            "object_kind": _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
            "lower_bound": lower_bound,
            "upper_bound": upper_bound,
        },
    )
    return bool(block_exists_result.scalar())


serving_binary_code_block_exists = has_serving_binary_code_block


# Compatibility for callers that imported the pre-readability-ratchet name.
lookup_serving_binary_by_code_prefix_from_db = lookup_code_prefix_rows_from_db
