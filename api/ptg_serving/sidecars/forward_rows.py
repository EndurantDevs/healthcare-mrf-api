# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Forward provider counts, reference lookups, and strict V3 row materialization."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from sqlalchemy import text

from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.forward_decode import _decode_forward_shards_for_code
from api.ptg_serving.sidecars.models import (
    _SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
    _SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
    PTG2ServingBinaryRow,
    _ForwardBatchOptions,
    _ForwardLookupOptions,
)
from api.ptg_serving.sidecars.shards import (
    _forward_provider_range_for_block,
    _forward_shard_keys_for_read,
    _normalized_code_key,
    _normalized_price_item_count,
    _required_shared_snapshot_key,
    _row_mapping,
    _serving_binary_dictionary_values_for_keys,
    _shared_serving_binary_payload_rows_for_keys,
)
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError


async def _shared_provider_counts_for_keys(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    provider_set_keys: Iterable[int],
) -> dict[int, int]:
    requested_keys = tuple(sorted({int(provider_set_key) for provider_set_key in provider_set_keys}))
    if not requested_keys:
        return {}
    schema = _quote_ident(schema_name)
    query_result = await session.execute(
        text(
            f"""
            SELECT provider_set_key, provider_count
              FROM {schema}.ptg2_v3_provider_set
             WHERE snapshot_key = :snapshot_key
               AND provider_set_key = ANY(CAST(:provider_set_keys AS integer[]))
            """
        ),
        {
            "snapshot_key": _required_shared_snapshot_key(shared_snapshot_key),
            "provider_set_keys": requested_keys,
        },
    )
    provider_counts_by_key = {
        int(count_row["provider_set_key"]): int(count_row["provider_count"])
        for count_row in (_row_mapping(raw_row) for raw_row in query_result)
        if count_row.get("provider_set_key") is not None and count_row.get("provider_count") is not None
    }
    if set(provider_counts_by_key) != set(requested_keys):
        raise PTG2ManifestArtifactError("PTG2 shared provider-set dictionary key is missing")
    return provider_counts_by_key


async def _provider_counts_for_decoded_keys(
    session: Any,
    *,
    shared_snapshot_key: int,
    schema_name: str,
    decoded_keys: Iterable[tuple[int, int, int]],
    provider_counts_by_key: Mapping[int, int] | None,
) -> dict[int, int]:
    needed_keys = {provider_set_key for provider_set_key, _price_key, _source_key in decoded_keys}
    if provider_counts_by_key is None:
        return await sidecars_override("_shared_provider_counts_for_keys", _shared_provider_counts_for_keys)(
            session,
            shared_snapshot_key=shared_snapshot_key,
            schema_name=schema_name,
            provider_set_keys=needed_keys,
        )
    filtered_counts_by_key = {
        int(provider_set_key): int(provider_count)
        for provider_set_key, provider_count in provider_counts_by_key.items()
        if int(provider_set_key) in needed_keys
    }
    if set(filtered_counts_by_key) != needed_keys:
        raise PTG2ManifestArtifactError("PTG2 shared provider-set dictionary key is missing")
    return filtered_counts_by_key


async def _lookup_forward_references(
    session: Any,
    options: _ForwardLookupOptions | _ForwardBatchOptions,
    decoded_keys: list[tuple[int, int, int]],
) -> tuple[dict[int, int], dict[int, str]]:
    """Read provider counts and only the referenced price dictionary entries."""

    provider_counts_by_key = await sidecars_override(
        "_provider_counts_for_decoded_keys",
        _provider_counts_for_decoded_keys,
    )(
        session,
        shared_snapshot_key=options.shared_snapshot_key,
        schema_name=options.schema_name,
        decoded_keys=decoded_keys,
        provider_counts_by_key=options.provider_counts_by_key,
    )
    needed_price_keys = {price_key for _provider_set_key, price_key, _source_key in decoded_keys}
    price_ids_by_key = await sidecars_override(
        "_serving_binary_dictionary_values_for_keys",
        _serving_binary_dictionary_values_for_keys,
    )(
        session,
        shared_snapshot_key=options.shared_snapshot_key,
        artifact_kind=_SERVING_BINARY_BY_CODE_DICTIONARY_KIND,
        item_keys=needed_price_keys,
        item_count=options.price_dictionary_item_count,
        block_bytes=options.price_dictionary_block_bytes,
        schema_name=options.schema_name,
    )
    return provider_counts_by_key, price_ids_by_key


def _materialize_forward_rows(
    code_key: int,
    decoded_keys: Iterable[tuple[int, int, int]],
    provider_counts_by_key: Mapping[int, int],
    price_ids_by_key: Mapping[int, str],
) -> tuple[PTG2ServingBinaryRow, ...]:
    """Build strict V3 response rows without altering occurrence order."""

    return tuple(
        PTG2ServingBinaryRow(
            code_key=code_key,
            provider_set_key=provider_set_key,
            provider_count=provider_counts_by_key[provider_set_key],
            price_set_global_id_128=price_ids_by_key[price_key],
            source_key=source_key,
            price_key=price_key,
        )
        for provider_set_key, price_key, source_key in decoded_keys
    )


def _flatten_forward_shard_keys(
    shard_keys_by_code: Mapping[int, Iterable[int]],
) -> tuple[int, ...]:
    return tuple(sorted({int(block_key) for block_keys in shard_keys_by_code.values() for block_key in block_keys}))


def _group_forward_fragments_by_code(
    fragment_rows: Iterable[Mapping[str, Any]],
    shard_keys_by_code: Mapping[int, Iterable[int]],
    provider_shard_span: int | None = None,
) -> dict[int, list[Mapping[str, Any]]]:
    code_by_block: dict[int, int] = {}
    fragments_by_code: dict[int, list[Mapping[str, Any]]] = {int(code_key): [] for code_key in shard_keys_by_code}
    provider_range_fn = sidecars_override("_forward_provider_range_for_block", _forward_provider_range_for_block)
    for code_key, block_keys in shard_keys_by_code.items():
        normalized_code_key = _normalized_code_key(code_key)
        for block_key in block_keys:
            normalized_block_key = int(block_key)
            provider_range_fn(
                normalized_code_key,
                normalized_block_key,
                provider_shard_span,
            )
            previous_code_key = code_by_block.setdefault(
                normalized_block_key,
                normalized_code_key,
            )
            if previous_code_key != normalized_code_key:
                raise PTG2ManifestArtifactError("PTG2 v3 forward shard is assigned to multiple codes")
    for fragment_row in fragment_rows:
        block_key = int(fragment_row.get("block_key") or 0)
        code_key = code_by_block.get(block_key)
        if code_key is None:
            raise PTG2ManifestArtifactError("PTG2 v3 forward read returned an unexpected shard block")
        fragments_by_code[code_key].append(fragment_row)
    return fragments_by_code


async def lookup_code_rows_from_db(
    session: Any,
    code_key: int,
    **read_options: Any,
) -> tuple[PTG2ServingBinaryRow, ...]:
    """Read all strict provider shards needed for one code lookup."""

    options = _ForwardLookupOptions(**read_options)
    price_item_count = _normalized_price_item_count(options.price_dictionary_item_count)
    normalized_code_key = _normalized_code_key(code_key)
    shard_keys_by_code, provider_filter, require_all = await sidecars_override(
        "_forward_shard_keys_for_read",
        _forward_shard_keys_for_read,
    )(
        session,
        options,
        (normalized_code_key,),
    )
    block_keys = shard_keys_by_code[normalized_code_key]
    if not block_keys:
        return ()
    fragment_rows = await sidecars_override(
        "_shared_serving_binary_payload_rows_for_keys",
        _shared_serving_binary_payload_rows_for_keys,
    )(
        session,
        shared_snapshot_key=options.shared_snapshot_key,
        schema_name=options.schema_name,
        artifact_kind=_SERVING_BINARY_BY_CODE_PROVIDER_SHARD_KIND,
        block_keys=block_keys,
        require_all=require_all,
    )
    if not fragment_rows:
        return ()
    if options.scan_budget is not None:
        for fragment_row in fragment_rows:
            decoded_payload = fragment_row.get("_decoded_payload")
            raw_payload_bytes = (
                len(decoded_payload) if decoded_payload is not None else int(fragment_row.get("raw_payload_bytes") or 0)
            )
            options.scan_budget.claim(raw_payload_bytes)
    decoded_keys = sidecars_override("_decode_forward_shards_for_code", _decode_forward_shards_for_code)(
        fragment_rows,
        code_key=normalized_code_key,
        expected_block_keys=block_keys,
        provider_set_keys=provider_filter,
        expected_source_count=options.source_count,
        price_item_count=price_item_count,
        provider_shard_span=options.provider_shard_span,
    )
    provider_counts_by_key, price_ids_by_key = await sidecars_override(
        "_lookup_forward_references",
        _lookup_forward_references,
    )(session, options, decoded_keys)
    return sidecars_override("_materialize_forward_rows", _materialize_forward_rows)(
        normalized_code_key,
        decoded_keys,
        provider_counts_by_key,
        price_ids_by_key,
    )


lookup_serving_binary_by_code_from_db = lookup_code_rows_from_db
