# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shard discovery, key normalization, and shared payload/dictionary readers."""

from __future__ import annotations

import zlib
from collections.abc import (
    Iterable,
    Mapping,
)
from typing import Any

from sqlalchemy import text

from api.ptg2_shared_blocks import (
    PTG2_SHARED_PROJECTION_GENERATIONS,
    PTG2SharedBlockError,
    claim_shared_block_processing,
    fetch_shared_blocks,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.models import (
    _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES,
    _IDENTIFIER_RE,
    _SERVING_BINARY_BY_CODE_BLOCK_SPAN,
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN_DEFAULT,
    _SERVING_BINARY_MAX_DENSE_KEY,
    _ForwardBatchOptions,
    _ForwardLookupOptions,
    _ForwardTemporaryRetention,
    _PreparedProviderSetFilter,
)
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError
from process.ptg_parts.ptg2_v4_finalizer_maps import FinalizerMapError
from process.ptg_parts.ptg2_v4_finalizer_range_reader import load_v4_finalizer_range_keys


def _required_shared_snapshot_key(shared_snapshot_key: int | None) -> int:
    if isinstance(shared_snapshot_key, bool) or shared_snapshot_key is None:
        raise PTG2ManifestArtifactError("PTG2 shared snapshot key is missing")
    try:
        normalized_key = int(shared_snapshot_key)
    except (TypeError, ValueError) as exc:
        raise PTG2ManifestArtifactError("PTG2 shared snapshot key is missing") from exc
    if normalized_key <= 0:
        raise PTG2ManifestArtifactError("PTG2 shared snapshot key must be positive")
    return normalized_key


def _safe_qualified_table_name(value: str) -> str:
    """Validate names used by out-of-slice V3 decoder modules."""

    parts = str(value or "").split(".", 1)
    if len(parts) != 2 or not _IDENTIFIER_RE.fullmatch(parts[0]) or not _IDENTIFIER_RE.fullmatch(parts[1]):
        raise PTG2ManifestArtifactError(f"unsafe PTG2 serving binary table name: {value!r}")
    return f"{_quote_ident(parts[0])}.{_quote_ident(parts[1])}"


def _row_mapping(row: Any) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, Mapping):
        return dict(row)
    return dict(row or {})


def _normalized_code_key(code_key: int) -> int:
    if isinstance(code_key, bool):
        raise PTG2ManifestArtifactError("PTG2 v3 code key is out of range")
    normalized = int(code_key)
    if normalized < 0 or normalized > _SERVING_BINARY_MAX_DENSE_KEY:
        raise PTG2ManifestArtifactError("PTG2 v3 code key is out of range")
    return normalized


def _normalized_price_item_count(item_count: int) -> int:
    if isinstance(item_count, bool) or int(item_count) < 0:
        raise PTG2ManifestArtifactError("PTG2 shared price dictionary item count is invalid")
    return int(item_count)


def _normalized_provider_set_filter(
    provider_set_keys: Iterable[int] | None,
) -> tuple[int, ...] | None:
    if provider_set_keys is None:
        return None
    normalized_keys: set[int] = set()
    for provider_set_key in provider_set_keys:
        if isinstance(provider_set_key, bool):
            raise PTG2ManifestArtifactError("PTG2 v3 provider-set key is out of range")
        normalized_key = int(provider_set_key)
        if normalized_key < 0 or normalized_key > _SERVING_BINARY_MAX_DENSE_KEY:
            raise PTG2ManifestArtifactError("PTG2 v3 provider-set key is out of range")
        normalized_keys.add(normalized_key)
    return tuple(sorted(normalized_keys))


def _prepare_provider_set_filter(
    provider_set_keys: Iterable[int] | None,
) -> _PreparedProviderSetFilter:
    normalize_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)
    normalized_keys = normalize_filter(provider_set_keys)
    return _PreparedProviderSetFilter(keys=(None if normalized_keys is None else frozenset(normalized_keys)))


def _normalized_provider_shard_span(provider_shard_span: int | None) -> int:
    normalized_span = (
        _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_SPAN_DEFAULT if provider_shard_span is None else int(provider_shard_span)
    )
    if (
        isinstance(provider_shard_span, bool)
        or normalized_span <= 0
        or normalized_span > 1 << 24
        or normalized_span & (normalized_span - 1)
    ):
        raise PTG2ManifestArtifactError("PTG2 v3 provider shard span must be a bounded power of two")
    return normalized_span


def _forward_code_block_bounds(code_key: int) -> tuple[int, int]:
    normalized_code_key = _normalized_code_key(code_key)
    lower_bound = normalized_code_key * _SERVING_BINARY_BY_CODE_BLOCK_SPAN
    return lower_bound, lower_bound + _SERVING_BINARY_BY_CODE_BLOCK_SPAN


def _forward_provider_shard_block_key(
    code_key: int,
    provider_set_key: int,
    provider_shard_span: int | None = None,
) -> int:
    normalize_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)
    normalized_provider_keys = normalize_filter((provider_set_key,))
    assert normalized_provider_keys is not None
    normalized_span = _normalized_provider_shard_span(provider_shard_span)
    lower_bound, _upper_bound = _forward_code_block_bounds(code_key)
    return lower_bound + (normalized_provider_keys[0] // normalized_span)


def _forward_provider_range_for_block(
    code_key: int,
    block_key: int,
    provider_shard_span: int | None = None,
) -> tuple[int, int]:
    lower_bound, upper_bound = _forward_code_block_bounds(code_key)
    normalized_block_key = int(block_key)
    if normalized_block_key < lower_bound or normalized_block_key >= upper_bound:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-shard block key is outside its code range")
    shard_no = normalized_block_key - lower_bound
    normalized_span = _normalized_provider_shard_span(provider_shard_span)
    if shard_no > _SERVING_BINARY_MAX_DENSE_KEY // normalized_span:
        raise PTG2ManifestArtifactError("PTG2 v3 provider-shard block key has an invalid shard number")
    provider_key_min = shard_no * normalized_span
    return (
        provider_key_min,
        provider_key_min + normalized_span,
    )


def _computed_forward_shard_keys(
    code_keys: Iterable[int],
    provider_set_keys: tuple[int, ...],
    provider_shard_span: int | None = None,
) -> dict[int, tuple[int, ...]]:
    normalized_span = _normalized_provider_shard_span(provider_shard_span)
    normalize_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)
    shard_numbers = tuple(sorted({provider_set_key // normalized_span for provider_set_key in provider_set_keys}))
    shard_offsets = tuple(
        normalized_provider_keys[0] // normalized_span
        for shard_no in shard_numbers
        if (normalized_provider_keys := normalize_filter((shard_no * normalized_span,))) is not None
    )
    shard_keys_by_code: dict[int, tuple[int, ...]] = {}
    for code_key in code_keys:
        normalized_code_key = _normalized_code_key(code_key)
        lower_bound, _upper_bound = _forward_code_block_bounds(normalized_code_key)
        shard_keys_by_code[normalized_code_key] = tuple(lower_bound + shard_offset for shard_offset in shard_offsets)
    return shard_keys_by_code


async def _packed_finalizer_block_keys_by_range(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    object_kind: str,
    ranges: Iterable[tuple[int, int, int]],
    maximum_pack_rows: int | None = None,
    temporary_retention: _ForwardTemporaryRetention | None = None,
) -> dict[int, tuple[int, ...]] | None:
    """Return authenticated packed block keys in inclusive integer ranges."""

    def retain_block_key(_range_key: int, _block_key: int) -> None:
        """Claim the fixed retained-byte cost for one discovered key."""

        if temporary_retention is not None:
            temporary_retention.claim(
                _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES,
                category="a decoded discovered forward shard",
            )

    claim_block_key = (
        retain_block_key if temporary_retention is not None and temporary_retention.budget is not None else None
    )
    try:
        return await sidecars_override("load_v4_finalizer_range_keys", load_v4_finalizer_range_keys)(
            session,
            schema_name=schema_name,
            snapshot_key=_required_shared_snapshot_key(shared_snapshot_key),
            object_kind=object_kind,
            ranges=ranges,
            maximum_pack_rows=maximum_pack_rows,
            claim_block_key=claim_block_key,
        )
    except FinalizerMapError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc


async def _legacy_forward_shard_rows(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    normalized_code_keys: tuple[int, ...],
) -> Any:
    """Return the legacy relational shard-range query result."""

    schema = _quote_ident(schema_name)
    statement = text(
        f"""
            WITH requested_code(code_key) AS (
                SELECT unnest(CAST(:code_keys AS bigint[]))
            )
            SELECT DISTINCT requested_code.code_key, mapping.block_key
              FROM requested_code
              JOIN {schema}.ptg2_v3_snapshot_layout layout
                ON layout.snapshot_key = :snapshot_key
               AND layout.state = 'sealed'
               AND layout.generation = ANY(
                   CAST(:shared_projection_generations AS text[])
               )
              JOIN {schema}.ptg2_v3_snapshot_block mapping
                ON mapping.snapshot_key = layout.snapshot_key
               AND mapping.object_kind = :object_kind
               AND mapping.block_key >=
                   requested_code.code_key * :code_block_span
               AND mapping.block_key <
                   (requested_code.code_key + 1) * :code_block_span
             ORDER BY requested_code.code_key, mapping.block_key
        """
    )
    params_by_name = {
        "snapshot_key": _required_shared_snapshot_key(shared_snapshot_key),
        "shared_projection_generations": PTG2_SHARED_PROJECTION_GENERATIONS,
        "object_kind": _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        "code_keys": normalized_code_keys,
        "code_block_span": _SERVING_BINARY_BY_CODE_BLOCK_SPAN,
    }
    stream = getattr(session, "stream", None)
    return (
        await stream(statement, params_by_name)
        if callable(stream)
        else await session.execute(statement, params_by_name)
    )


async def _collect_forward_shard_keys(
    shard_query_result: Any,
    *,
    normalized_code_keys: tuple[int, ...],
    provider_shard_span: int | None,
    temporary_retention: _ForwardTemporaryRetention | None,
) -> dict[int, tuple[int, ...]]:
    """Validate and group streamed relational shard coordinates."""

    requested_code_set = set(normalized_code_keys)
    shard_keys_by_code: dict[int, list[int]] = {code_key: [] for code_key in normalized_code_keys}
    observed_pairs: set[tuple[int, int]] = set()
    provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
    async for raw_row in _iterate_forward_query_rows(shard_query_result):
        if temporary_retention is not None and temporary_retention.budget is not None:
            temporary_retention.claim(
                _FORWARD_DISCOVERED_SHARD_RETAINED_BYTES,
                category="a decoded discovered forward shard",
            )
        shard_row = _row_mapping(raw_row)
        raw_code_key = shard_row.get("code_key")
        if raw_code_key is None:
            raise TypeError("int() argument must be a string, a bytes-like object or a real number, not 'NoneType'")
        code_key = int(raw_code_key)
        raw_block_key = shard_row.get("block_key")
        if raw_block_key is None:
            raise TypeError("int() argument must be a string, a bytes-like object or a real number, not 'NoneType'")
        block_key = int(raw_block_key)
        if code_key not in requested_code_set:
            raise PTG2ManifestArtifactError("PTG2 v3 shard discovery returned an unexpected code key")
        provider_range_fn(
            code_key,
            block_key,
            provider_shard_span,
        )
        pair = (code_key, block_key)
        if pair in observed_pairs:
            raise PTG2ManifestArtifactError("PTG2 v3 shard discovery returned a duplicate block key")
        observed_pairs.add(pair)
        shard_keys_by_code[code_key].append(block_key)
    return {code_key: tuple(block_keys) for code_key, block_keys in shard_keys_by_code.items()}


async def _discover_forward_shard_keys(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    code_keys: Iterable[int],
    provider_shard_span: int | None = None,
    temporary_retention: _ForwardTemporaryRetention | None = None,
) -> dict[int, tuple[int, ...]]:
    """Discover every immutable provider shard in exact code-key ranges."""

    normalized_code_keys = tuple(sorted({_normalized_code_key(code_key) for code_key in code_keys}))
    if not normalized_code_keys:
        return {}
    packed_keys = await sidecars_override(
        "_packed_finalizer_block_keys_by_range",
        _packed_finalizer_block_keys_by_range,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        object_kind=_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        ranges=(
            (
                code_key,
                code_key * _SERVING_BINARY_BY_CODE_BLOCK_SPAN,
                (code_key + 1) * _SERVING_BINARY_BY_CODE_BLOCK_SPAN - 1,
            )
            for code_key in normalized_code_keys
        ),
        temporary_retention=temporary_retention,
    )
    if packed_keys is not None:
        provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
        for code_key, block_keys in packed_keys.items():
            for block_key in block_keys:
                provider_range_fn(
                    code_key,
                    block_key,
                    provider_shard_span,
                )
        return packed_keys
    shard_query_result = await _legacy_forward_shard_rows(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        normalized_code_keys=normalized_code_keys,
    )
    return await _collect_forward_shard_keys(
        shard_query_result,
        normalized_code_keys=normalized_code_keys,
        provider_shard_span=provider_shard_span,
        temporary_retention=temporary_retention,
    )


async def _iterate_forward_query_rows(query_result: Any):
    """Iterate SQLAlchemy streaming results and execute-only test doubles."""

    if hasattr(query_result, "__aiter__"):
        async for row in query_result:
            yield row
        return
    for row in query_result:
        yield row


async def _forward_shard_keys_for_read(
    session: Any,
    options: _ForwardLookupOptions | _ForwardBatchOptions,
    code_keys: Iterable[int],
) -> tuple[dict[int, tuple[int, ...]], tuple[int, ...] | None, bool]:
    normalized_code_keys = tuple(sorted({_normalized_code_key(code_key) for code_key in code_keys}))
    provider_filter = sidecars_override("_normalized_provider_set_filter", _normalized_provider_set_filter)(
        options.provider_set_keys
    )
    provider_shard_span = _normalized_provider_shard_span(options.provider_shard_span)
    if provider_filter is not None:
        return (
            _computed_forward_shard_keys(
                normalized_code_keys,
                provider_filter,
                provider_shard_span,
            ),
            provider_filter,
            False,
        )
    return (
        await sidecars_override("_discover_forward_shard_keys", _discover_forward_shard_keys)(
            session,
            shared_snapshot_key=options.shared_snapshot_key,
            schema_name=options.schema_name,
            code_keys=normalized_code_keys,
            provider_shard_span=provider_shard_span,
        ),
        None,
        True,
    )


def _id_text(raw: bytes | bytearray | memoryview) -> str:
    value = bytes(raw)
    if len(value) != 16:
        raise PTG2ManifestArtifactError(f"128-bit ids must be 16 bytes; got {len(value)}")
    return value.hex()


def _read_uvarint(payload: bytes | bytearray | memoryview, offset: int) -> tuple[int, int]:
    cursor = int(offset)
    result = 0
    shift = 0
    while True:
        if cursor >= len(payload):
            raise PTG2ManifestArtifactError("serving block ended inside a uvarint")
        byte = int(payload[cursor])
        cursor += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, cursor
        shift += 7
        if shift > 63:
            raise PTG2ManifestArtifactError("serving block uvarint is too large")


def _decode_serving_binary_payload(record: Mapping[str, Any]) -> bytes:
    decoded_payload = record.get("_decoded_payload")
    if decoded_payload is not None:
        return bytes(decoded_payload)
    payload = bytes(record.get("payload") or b"")
    compression = str(record.get("payload_compression") or "none").strip().lower()
    if compression in {"", "none"}:
        raw_payload = payload
    elif compression == "zlib":
        try:
            raw_payload = zlib.decompress(payload)
        except zlib.error as exc:
            raise PTG2ManifestArtifactError("PTG2 serving block payload is corrupt") from exc
    else:
        raise PTG2ManifestArtifactError(f"unsupported PTG2 serving block payload compression: {compression}")
    expected_raw_bytes = record.get("raw_payload_bytes")
    if expected_raw_bytes is not None and int(expected_raw_bytes) >= 0 and len(raw_payload) != int(expected_raw_bytes):
        raise PTG2ManifestArtifactError("PTG2 serving block raw payload byte count mismatch")
    return raw_payload


async def _fetch_shared_block_fragments(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    artifact_kind: str,
    block_keys: Iterable[int],
    fragment_nos: Iterable[int] | None = None,
    require_all: bool = False,
) -> list[dict[str, Any]]:
    """Read selected immutable fragments without retaining them in process memory."""

    try:
        payloads_by_key = await sidecars_override("fetch_shared_blocks", fetch_shared_blocks)(
            session,
            schema_name=schema_name,
            snapshot_key=_required_shared_snapshot_key(shared_snapshot_key),
            object_kind=artifact_kind,
            block_keys=block_keys,
            fragment_nos=fragment_nos,
            require_all=require_all or fragment_nos is not None,
        )
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc
    fragment_rows: list[dict[str, Any]] = []
    for block_key in sorted(payloads_by_key):
        for fragment in payloads_by_key[block_key]:
            fragment_rows.append(
                {
                    "block_key": block_key,
                    "block_no": fragment.fragment_no,
                    "entry_count": fragment.entry_count,
                    "payload": fragment.payload,
                    "payload_compression": "none",
                    "raw_payload_bytes": len(fragment.payload),
                    "_decoded_payload": fragment.payload,
                    "_block_hash": fragment.block_hash,
                }
            )
    return fragment_rows


_shared_serving_binary_payload_rows_for_keys = _fetch_shared_block_fragments


async def _serving_binary_payload_rows(
    session: Any,
    *,
    shared_snapshot_key: int,
    artifact_kind: str,
    block_key: int,
    schema_name: str = "mrf",
) -> list[dict[str, Any]]:
    return await sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys",
        _shared_serving_binary_payload_rows_for_keys,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=artifact_kind,
        block_keys=(int(block_key),),
    )


async def _serving_binary_payload_rows_for_keys(
    session: Any,
    _unsupported_table_name: str | None = None,
    *,
    artifact_kind: str,
    block_keys: Iterable[int],
    shared_snapshot_key: int | None = None,
    schema_name: str = "mrf",
) -> list[dict[str, Any]]:
    """Shared-only adapter retained for the decoder modules outside this slice."""

    if _unsupported_table_name:
        raise PTG2ManifestArtifactError("per-snapshot serving binary tables are unsupported; reimport the snapshot")
    return await sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys",
        _shared_serving_binary_payload_rows_for_keys,
    )(
        session,
        shared_snapshot_key=_required_shared_snapshot_key(shared_snapshot_key),
        schema_name=schema_name,
        artifact_kind=artifact_kind,
        block_keys=block_keys,
    )


def _validate_dictionary_keys(item_keys: Iterable[int], item_count: int) -> None:
    if any(item_key < 0 or item_key >= item_count for item_key in item_keys):
        raise PTG2ManifestArtifactError("PTG2 serving dictionary key is out of range")


def _shared_dictionary_values_for_keys(
    fragment_rows: Iterable[Mapping[str, Any]],
    requested_keys: tuple[int, ...],
    *,
    item_count: int,
    entries_per_fragment: int,
    schema_name: str,
) -> dict[int, str]:
    """Decode each selected physical dictionary fragment once and fan aliases out."""

    fragment_rows = tuple(fragment_rows)
    ordered_fragments = sorted(
        fragment_rows,
        key=lambda fragment_row: int(fragment_row.get("block_no") or 0),
    )
    if not ordered_fragments:
        raise PTG2ManifestArtifactError("PTG2 shared serving dictionary is missing")
    _validate_dictionary_keys(requested_keys, item_count)
    keys_by_fragment: dict[int, list[int]] = {}
    for item_key in requested_keys:
        keys_by_fragment.setdefault(item_key // entries_per_fragment, []).append(item_key)
    required_fragments = set(keys_by_fragment)
    values_by_key: dict[int, str] = {}
    observed_fragments: set[int] = set()
    dictionary_alias_values_fn = sidecars_override("_dictionary_alias_values", _dictionary_alias_values)
    for block_hash, physical_aliases in _dictionary_fragments_by_hash(ordered_fragments).items():
        alias_values, alias_fragment_nos = dictionary_alias_values_fn(
            block_hash,
            physical_aliases,
            keys_by_fragment,
            required_fragments,
            item_count=item_count,
            entries_per_fragment=entries_per_fragment,
            schema_name=schema_name,
        )
        if observed_fragments.intersection(alias_fragment_nos):
            raise PTG2ManifestArtifactError("PTG2 shared serving dictionary returned an unexpected fragment")
        observed_fragments.update(alias_fragment_nos)
        values_by_key.update(alias_values)
    if observed_fragments != required_fragments:
        raise PTG2ManifestArtifactError("PTG2 shared serving dictionary is missing a requested fragment")
    if set(values_by_key) != set(requested_keys):
        raise PTG2ManifestArtifactError("PTG2 serving dictionary key is out of range")
    return values_by_key


def _dictionary_fragments_by_hash(
    ordered_fragments: Iterable[Mapping[str, Any]],
) -> dict[bytes, list[Mapping[str, Any]]]:
    """Require and group physical identities before dictionary interpretation."""

    fragments_by_hash: dict[bytes, list[Mapping[str, Any]]] = {}
    for fragment_row in ordered_fragments:
        raw_block_hash = fragment_row.get("_block_hash")
        if not isinstance(raw_block_hash, (bytes, bytearray, memoryview)):
            raise PTG2ManifestArtifactError(
                "PTG2 shared serving dictionary fragment is missing its physical block identity"
            )
        block_hash = bytes(raw_block_hash)
        if not block_hash:
            raise PTG2ManifestArtifactError(
                "PTG2 shared serving dictionary fragment is missing its physical block identity"
            )
        fragments_by_hash.setdefault(block_hash, []).append(fragment_row)
    return fragments_by_hash


def _dictionary_alias_values(
    block_hash: bytes,
    physical_aliases: list[Mapping[str, Any]],
    keys_by_fragment: Mapping[int, list[int]],
    required_fragments: set[int],
    *,
    item_count: int,
    entries_per_fragment: int,
    schema_name: str,
) -> tuple[dict[int, str], set[int]]:
    """Decode one physical dictionary payload and rebase all logical aliases."""

    sidecars_override("claim_shared_block_processing", claim_shared_block_processing)(
        schema_name=schema_name,
        block_hash=block_hash,
    )
    representative = physical_aliases[0]
    fragment_bytes = sidecars_override("_decode_serving_binary_payload", _decode_serving_binary_payload)(representative)
    entry_count = int(representative.get("entry_count") or 0)
    if any(int(alias.get("entry_count") or 0) != entry_count for alias in physical_aliases[1:]):
        raise PTG2ManifestArtifactError("PTG2 shared serving dictionary fragment is malformed")
    requested_offsets = {
        item_key % entries_per_fragment
        for fragment_row in physical_aliases
        for item_key in keys_by_fragment.get(int(fragment_row.get("block_no") or 0), ())
    }
    value_by_offset = {
        item_offset: _id_text(fragment_bytes[item_offset * 16 : (item_offset + 1) * 16])
        for item_offset in requested_offsets
    }
    values_by_key: dict[int, str] = {}
    fragment_nos: set[int] = set()
    for fragment_row in physical_aliases:
        fragment_no = int(fragment_row.get("block_no") or 0)
        if fragment_no in fragment_nos or fragment_no not in required_fragments:
            raise PTG2ManifestArtifactError("PTG2 shared serving dictionary returned an unexpected fragment")
        fragment_nos.add(fragment_no)
        item_offset = fragment_no * entries_per_fragment
        expected_entry_count = min(entries_per_fragment, item_count - item_offset)
        if expected_entry_count <= 0 or entry_count != expected_entry_count or len(fragment_bytes) != entry_count * 16:
            raise PTG2ManifestArtifactError("PTG2 shared serving dictionary fragment is malformed")
        for item_key in keys_by_fragment[fragment_no]:
            if item_offset <= item_key < item_offset + entry_count:
                values_by_key[item_key] = value_by_offset[item_key - item_offset]
    return values_by_key, fragment_nos


async def _serving_binary_dictionary_values_for_keys(
    session: Any,
    *,
    shared_snapshot_key: int,
    artifact_kind: str,
    item_keys: Iterable[int],
    item_count: int,
    block_bytes: int,
    schema_name: str = "mrf",
) -> dict[int, str]:
    requested_keys = tuple(sorted({int(item_key) for item_key in item_keys}))
    if not requested_keys:
        return {}
    if isinstance(item_count, bool) or int(item_count) < 0:
        raise PTG2ManifestArtifactError("PTG2 shared price dictionary item count is invalid")
    if isinstance(block_bytes, bool) or int(block_bytes) < 16 or int(block_bytes) % 16 != 0:
        raise PTG2ManifestArtifactError("PTG2 shared price dictionary block size is invalid")
    normalized_item_count = int(item_count)
    entries_per_fragment = int(block_bytes) // 16
    _validate_dictionary_keys(requested_keys, normalized_item_count)
    requested_fragments = tuple(sorted({item_key // entries_per_fragment for item_key in requested_keys}))
    fragment_rows = await sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys",
        _shared_serving_binary_payload_rows_for_keys,
    )(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=artifact_kind,
        block_keys=(0,),
        fragment_nos=requested_fragments,
    )
    return _shared_dictionary_values_for_keys(
        fragment_rows,
        requested_keys,
        item_count=normalized_item_count,
        entries_per_fragment=entries_per_fragment,
        schema_name=schema_name,
    )
