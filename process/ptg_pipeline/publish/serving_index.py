# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Serving-index assembly, sealed serving-index reload, and seal retry helpers."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_lifecycle_lock import run_with_ptg2_lifecycle_retry
from process.ptg_parts.ptg2_shared_audit import (
    sealed_audit_sample_metadata,
    sealed_or_published_audit_metadata,
)
from process.ptg_parts.ptg2_shared_blocks import (
    PTG2_V3_COLD_LOOKUP_CONTRACT,
    PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS,
    PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS,
    PTG2_V3_SHARED_BLOCK_LAYOUT,
    PTG2_V3_SHARED_GENERATION,
)
from process.ptg_parts.ptg2_shared_reuse import normalized_full_rebuild_scope_digest
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.finalizer_blocks import _integer, _mapping


async def _sealed_shared_serving_index(
    *,
    schema_name: str,
    snapshot_key: int,
    expected_generation: str,
) -> dict[str, Any]:
    """Read back the exact serving index committed by the physical seal."""
    active_db: Any = publish_override("db", db)
    schema = _quote_ident(schema_name)
    async with active_db.transaction() as session:
        manifest_result = await session.execute(
            active_db.text(
                f"""
                SELECT layout_manifest
                  FROM {schema}.ptg2_v3_snapshot_layout
                 WHERE snapshot_key = :snapshot_key
                   AND state = 'sealed'
                   AND generation = :generation
                """
            ),
            {
                "snapshot_key": int(snapshot_key),
                "generation": str(expected_generation),
            },
        )
        manifest = manifest_result.scalar()
    serving_index = manifest.get("serving_index") if isinstance(manifest, Mapping) else None
    if not isinstance(serving_index, Mapping):
        raise RuntimeError("sealed shared PTG layout is missing its serving index")
    return dict(serving_index)


def _attach_v4_dictionary_publication_contract(
    serving_index: dict[str, Any],
    graph_publication: Any,
) -> None:
    """Attach the non-semantic adaptive policy only when V4 supplied it."""
    publication_contract = getattr(graph_publication, "dictionary_publication", None)
    if isinstance(publication_contract, Mapping) and publication_contract:
        serving_index["provider_graph"]["dictionary_publication"] = dict(publication_contract)


def _physical_finalizer_fields(
    finalizer_summary: Mapping[str, Any],
    price_publication: Any,
) -> dict[str, Any]:
    """Build serving fields owned by finalizer and price publication."""
    blocks = _mapping(finalizer_summary.get("blocks"), "blocks")
    dense_keys = _mapping(finalizer_summary.get("dense_keys"), "dense_keys")
    price_dense = _mapping(dense_keys.get("price"), "dense price keys")
    price_encoder = _mapping(blocks.get("price_dictionary_encoder"), "price dictionary encoder")
    assigned_encoder = _mapping(blocks.get("assigned_encoder"), "assigned encoder")
    membership_summary_map = dict(price_publication.stream_summaries["price_set_atom_memberships_v3"])
    atom_summary_map = dict(price_publication.stream_summaries["price_atoms_v3"])
    serving_rate_count = _integer(
        _mapping(finalizer_summary.get("preservation"), "preservation").get("encoded_records"),
        "encoded_records",
    )
    source_count = _integer(finalizer_summary.get("source_count"), "source_count")
    if source_count <= 0:
        raise RuntimeError("strict V3 source_count must be positive")
    price_dictionary = {
        **price_encoder,
        "price_set_count": _integer(price_dense.get("count"), "price key count"),
    }
    return {
        "source_count": source_count,
        "serving_rates": serving_rate_count,
        "rate_count": serving_rate_count,
        "atom_key_bits": int(price_publication.atom_key_bits),
        "price_atom_constant_keys": dict(price_publication.price_atom_constant_keys),
        "price_atom_constant_values": dict(price_publication.price_atom_constant_values),
        "price_stage": dict(price_publication.stage_metrics),
        "serving_binary": {
            "format": "postgres_binary_v3",
            "price_dictionary": price_dictionary,
            "price_set_atom_memberships_v3": membership_summary_map,
            "price_atoms_v3": atom_summary_map,
            "assigned_encoder": assigned_encoder,
        },
        "timings": dict(finalizer_summary.get("timings") or {}),
    }


def _physical_provider_graph(graph_publication: Any) -> dict[str, Any]:
    """Build provider-graph fields owned by graph publication."""
    return {
        "owner_count": int(graph_publication.owner_count),
        "provider_group_count": int(graph_publication.provider_group_count),
        "npi_count": int(graph_publication.npi_count),
        "block_count": int(graph_publication.block_count),
        "representation": str(getattr(graph_publication, "representation", "")),
        "adaptive_layout": dict(getattr(graph_publication, "adaptive_layout", {})),
        "inferred_taxonomy_candidates": dict(getattr(graph_publication, "inferred_taxonomy_candidates", {})),
        "provider_tax_identity": dict(getattr(graph_publication, "provider_tax_identity", {})),
        "provider_tax_identity_source": dict(getattr(graph_publication, "provider_tax_identity_source", {})),
    }


def _physical_serving_index(
    *,
    snapshot_key: int,
    coverage_scope_id: bytes,
    finalizer_summary: Mapping[str, Any],
    price_publication: Any,
    graph_publication: Any,
    code_count: int,
    full_rebuild_scope_digest: str | None = None,
) -> dict[str, Any]:
    """Build the physical serving index from validated publication summaries."""
    finalizer_fields_fn = publish_override("_physical_finalizer_fields", _physical_finalizer_fields)
    provider_graph_fn = publish_override("_physical_provider_graph", _physical_provider_graph)
    attach_dict_contract = publish_override(
        "_attach_v4_dictionary_publication_contract",
        _attach_v4_dictionary_publication_contract,
    )
    normalize_rebuild = publish_override(
        "normalized_full_rebuild_scope_digest",
        normalized_full_rebuild_scope_digest,
    )
    serving_index = {
        "storage": "manifest_snapshot",
        "type": "ptg2_shared_blocks_v3",
        "snapshot_scoped": True,
        "arch_version": "postgres_binary_v3",
        "storage_generation": PTG2_V3_SHARED_GENERATION,
        "cold_lookup_contract": PTG2_V3_COLD_LOOKUP_CONTRACT,
        "price_membership_semantics": PTG2_V3_PRICE_MEMBERSHIP_SEMANTICS,
        "serving_multiplicity_semantics": PTG2_V3_SERVING_MULTIPLICITY_SEMANTICS,
        "shared_snapshot_key": int(snapshot_key),
        "coverage_scope_id": coverage_scope_id.hex(),
        "serving_binary_table": None,
        "table": None,
        "materialized_tables": {},
        "provider_scope_strategy": "postgres_shared_graph",
        "id_storage": "binary128",
        "serving_table_layout": "lean_provider_key_v1",
        "shared_block_layout": PTG2_V3_SHARED_BLOCK_LAYOUT,
        "code_count": int(code_count),
        **finalizer_fields_fn(finalizer_summary, price_publication),
        "provider_graph": provider_graph_fn(graph_publication),
    }
    attach_dict_contract(serving_index, graph_publication)
    normalized_rebuild_digest = normalize_rebuild(full_rebuild_scope_digest)
    if normalized_rebuild_digest is not None:
        serving_index["full_rebuild_scope_digest"] = normalized_rebuild_digest
    return serving_index


async def _sealed_or_published_audit_metadata(session: Any, **metadata_by_field: Any) -> dict[str, Any]:
    audit_loader = publish_override("sealed_or_published_audit_metadata", sealed_or_published_audit_metadata)
    sealed_loader = publish_override("sealed_audit_sample_metadata", sealed_audit_sample_metadata)
    return await audit_loader(
        session,
        sealed_metadata_loader=sealed_loader,
        **metadata_by_field,
    )


async def _seal_with_retry(seal_tx: Callable[[], Any]) -> Any:
    """Retry sealed-layout transactions across bounded lifecycle/digest lock contention."""
    retry_runner = publish_override("run_with_ptg2_lifecycle_retry", run_with_ptg2_lifecycle_retry)
    return await retry_runner(seal_tx, max_attempts=24, base_delay_seconds=0.25, max_delay_seconds=2.5)
