# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared code pages, provider pages, and graph membership sidecar readers."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from sqlalchemy import text

from api.ptg2_candidate_audit_capacity import CandidateAuditDecodedRetentionBudget
from api.ptg2_shared_blocks import (
    PTG2_SHARED_PROJECTION_GENERATIONS,
    PTG2SharedBlockError,
    SharedGraphReadLimitError,
    fetch_shared_graph_members,
)
from api.ptg_serving.sidecars.compat import sidecars_override
from api.ptg_serving.sidecars.logical_blocks import (
    _claim_logical_block_processing,
    _logical_blocks_by_physical_identity,
    _shared_logical_blocks_by_key,
)
from api.ptg_serving.sidecars.shards import _required_shared_snapshot_key
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_manifest_artifacts import (
    ManifestReadLimitError,
    PTG2ManifestArtifactError,
)
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    FinalizerMapError,
    has_complete_v4_finalizer_map,
)


async def lookup_shared_code_page_from_db(
    session: Any,
    shared_snapshot_key: int,
    code_key: int,
    *,
    source_count: int | None = None,
    schema_name: str = "mrf",
) -> Any:
    """Read and decode one shared forward page for a code key."""

    from api.ptg2_db_serving_v3_pages import (
        PTG2_SERVING_BINARY_V3_BY_CODE_PAGE_KIND,
        _decode_code_page_block,
    )

    normalized_key = int(code_key)
    logical_blocks = await sidecars_override("_shared_logical_blocks_by_key", _shared_logical_blocks_by_key)(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=PTG2_SERVING_BINARY_V3_BY_CODE_PAGE_KIND,
        block_keys=(normalized_key,),
    )
    block = logical_blocks.get(normalized_key)
    if block is None:
        return None
    sidecars_override("_claim_logical_block_processing", _claim_logical_block_processing)(
        block,
        schema_name=schema_name,
    )
    return _decode_code_page_block(
        block.payload,
        code_key=normalized_key,
        entry_count=block.entry_count,
        expected_source_count=source_count,
    )


def _provider_page_for_alias(representative_page: Any, block_key: int) -> Any:
    """Copy one decoded provider page under an authenticated logical alias."""
    return type(representative_page)(
        entries=tuple(
            type(page_entry)(
                code_key=page_entry.code_key,
                provider_set_key=block_key,
                provider_count=page_entry.provider_count,
                price_key=page_entry.price_key,
                source_key=page_entry.source_key,
            )
            for page_entry in representative_page.entries
        ),
        total_row_count=representative_page.total_row_count,
    )


async def lookup_shared_provider_pages_from_db(
    session: Any,
    shared_snapshot_key: int,
    provider_set_keys: Iterable[int],
    *,
    source_count: int | None = None,
    schema_name: str = "mrf",
) -> dict[int, Any] | None:
    """Read and decode provider pages for the requested dense keys."""

    from api.ptg2_db_serving_v3 import _block_keys_for, _requested_keys
    from api.ptg2_db_serving_v3_pages import (
        PTG2_SERVING_BINARY_V3_PROVIDER_PAGE_BLOCK_SPAN,
        PTG2_SERVING_BINARY_V3_PROVIDER_SET_PAGE_KIND,
        _decode_provider_page_block,
    )

    requested_keys = _requested_keys(provider_set_keys)
    logical_blocks = await sidecars_override("_shared_logical_blocks_by_key", _shared_logical_blocks_by_key)(
        session,
        shared_snapshot_key=shared_snapshot_key,
        schema_name=schema_name,
        artifact_kind=PTG2_SERVING_BINARY_V3_PROVIDER_SET_PAGE_KIND,
        block_keys=_block_keys_for(requested_keys, PTG2_SERVING_BINARY_V3_PROVIDER_PAGE_BLOCK_SPAN),
    )
    if not logical_blocks:
        return None
    requested_key_set = set(requested_keys)
    pages_by_provider_key: dict[int, Any] = {}
    claim_processing_fn = sidecars_override("_claim_logical_block_processing", _claim_logical_block_processing)
    logical_blocks_by_identity_fn = sidecars_override(
        "_logical_blocks_by_physical_identity",
        _logical_blocks_by_physical_identity,
    )
    for physical_aliases in logical_blocks_by_identity_fn(logical_blocks).values():
        representative_key, logical_block = physical_aliases[0]
        claim_processing_fn(
            logical_block,
            schema_name=schema_name,
        )
        representative_pages = _decode_provider_page_block(
            logical_block.payload,
            block_key=representative_key,
            entry_count=logical_block.entry_count,
            requested_provider_set_keys={representative_key},
            expected_source_count=source_count,
        )
        representative_page = representative_pages.get(representative_key)
        if representative_page is None:
            continue
        for block_key, _alias_block in physical_aliases:
            if block_key not in requested_key_set:
                continue
            pages_by_provider_key[block_key] = _provider_page_for_alias(
                representative_page,
                block_key,
            )
    return pages_by_provider_key


async def has_shared_provider_pages_in_db(
    session: Any,
    shared_snapshot_key: int,
    *,
    schema_name: str = "mrf",
) -> bool:
    """Return whether the sealed shared layout contains provider-page blocks."""

    from api.ptg2_db_serving_v3_pages import (
        PTG2_SERVING_BINARY_V3_PROVIDER_SET_PAGE_KIND,
    )

    try:
        if await sidecars_override("has_complete_v4_finalizer_map", has_complete_v4_finalizer_map)(
            session,
            schema_name=schema_name,
            snapshot_key=_required_shared_snapshot_key(shared_snapshot_key),
        ):
            return True
    except FinalizerMapError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc
    schema = _quote_ident(schema_name)
    query_result = await session.execute(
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
                 LIMIT 1
            )
            """
        ),
        {
            "snapshot_key": _required_shared_snapshot_key(shared_snapshot_key),
            "object_kind": PTG2_SERVING_BINARY_V3_PROVIDER_SET_PAGE_KIND,
            "shared_projection_generations": PTG2_SHARED_PROJECTION_GENERATIONS,
        },
    )
    return bool(query_result.scalar())


async def lookup_shared_graph_members_from_db(
    session: Any,
    shared_snapshot_key: int,
    direction: int,
    owner_keys: Iterable[int],
    *,
    schema_name: str = "mrf",
    max_members: int | None = None,
    max_total_members: int | None = None,
    retention_budget: CandidateAuditDecodedRetentionBudget | None = None,
) -> dict[int, tuple[int, ...]]:
    """Read graph members with optional per-owner and aggregate bounds."""

    fetch_options_by_name: dict[str, Any] = {}
    if max_members is not None:
        fetch_options_by_name["max_members"] = max_members
    if max_total_members is not None:
        fetch_options_by_name["max_total_members"] = max_total_members
    if retention_budget is not None:
        fetch_options_by_name["retention_budget"] = retention_budget
    try:
        return await sidecars_override("fetch_shared_graph_members", fetch_shared_graph_members)(
            session,
            schema_name=schema_name,
            snapshot_key=_required_shared_snapshot_key(shared_snapshot_key),
            direction=int(direction),
            owner_keys=owner_keys,
            **fetch_options_by_name,
        )
    except SharedGraphReadLimitError as exc:
        raise ManifestReadLimitError(str(exc)) from exc
    except PTG2SharedBlockError as exc:
        raise PTG2ManifestArtifactError(str(exc)) from exc
