# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Atomic V4 graph CAS, dictionary, metadata, taxonomy, and packed-map publication."""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_block_build_pins import (
    SharedBlockBuildPinLease,
    delete_shared_block_build_pins,
)
from process.ptg_parts.ptg2_shared_blocks import shared_support_digest
from process.ptg_parts.ptg2_shared_publish import (
    V4CASBlockStagePublication,
    _publish_v4_cas_in_session,
    copy_shared_block_binary_file,
    create_shared_block_stage,
    prepare_v4_cas_block_stage,
    shared_block_stage_name,
)
from process.ptg_parts.ptg2_snapshot_candidates import (
    attach_snapshot_candidates,
    snapshot_candidate_reads,
)
from process.ptg_parts.ptg2_tax_identity_source_artifact import (
    prepare_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_tax_identity_source_projection import (
    TaxIdentitySourcePublication,
)
from process.ptg_parts.ptg2_tax_identity_source_publish import (
    publish_staged_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_tax_identity_source_stage import (
    stage_tax_identity_source_projection,
)
from process.ptg_parts.ptg2_v4_graph_compiler import (
    V4GraphCompilationResult,
    v4_adaptive_layout_decision_from_summary,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    V4SnapshotMapSummary,
    lock_v4_shared_layout_for_map_write,
    publish_v4_snapshot_maps,
)
from process.ptg_parts.ptg2_v4_taxonomy_candidates import (
    V4InferredTaxonomyPublication,
    stage_v4_inferred_taxonomy_compiler_copy,
)
from process.ptg_pipeline.publish.compat import publish_override
from process.ptg_pipeline.publish.models import (
    _V4_DICTIONARY_BATCH_CONTRACT,
    _progress_callback_kwargs,
    _V4AtomicPublishContext,
    _V4GraphCoordinates,
    _V4GraphPublication,
    _V4TaxIdentityPublication,
)
from process.ptg_pipeline.publish.v4_dictionaries import (
    _await_v4_dictionary_statement,
    _cleanup_v4_dictionary_attempt,
    _publish_v4_dictionary_stage_ranges,
    _validate_v4_dictionary_stage,
)
from process.ptg_pipeline.publish.v4_graph_stages import (
    _build_v4_stage_plan,
    _copy_v4_dictionary_stages,
    _create_v4_dictionary_stages,
    _publish_v4_graph_diagnostics,
    _publish_v4_graph_metadata,
    _V4DictionaryStagePlan,
    _V4PinLeaseHolder,
    _V4ResourceEvidence,
)
from process.ptg_pipeline.publish.v4_references import (
    _iter_v4_block_references,
    _queue_failed_v4_graph_blocks,
    _require_v4_atomic_map_publication,
    _require_v4_compilation_layout_selection,
    _v4_compiler_artifact,
)
from process.ptg_pipeline.publish.v4_tax_identity import (
    _publish_v4_tax_group_ranges,
    _publish_v4_tax_identity_manifest,
    _validate_v4_tax_identity_stages,
)

_V4AtomicPublishResult = tuple[
    V4CASBlockStagePublication,
    V4SnapshotMapSummary,
    V4InferredTaxonomyPublication,
    _V4TaxIdentityPublication,
    TaxIdentitySourcePublication | None,
]


async def _validate_v4_transaction_stages(
    session: Any,
    *,
    stage_plan: _V4DictionaryStagePlan,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None,
) -> None:
    """Validate every dense/sparse dictionary and tax-identity stage in session."""
    validate_dict = publish_override("_validate_v4_dictionary_stage", _validate_v4_dictionary_stage)
    validate_tax_stages = publish_override("_validate_v4_tax_identity_stages", _validate_v4_tax_identity_stages)
    for dictionary_stage in stage_plan.dictionary_stages:
        await validate_dict(
            session,
            schema=stage_plan.schema,
            stage=dictionary_stage,
            progress_callback=progress_callback,
            heartbeat_callback=heartbeat_callback,
        )
    await validate_dict(
        session,
        schema=stage_plan.schema,
        stage=stage_plan.tax_dictionary_stage,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
    )
    await validate_tax_stages(
        session,
        schema=stage_plan.schema,
        group_dictionary_stage=stage_plan.group_stage,
        tax_identity_stage=stage_plan.tax_identity_stage,
        group_tax_identity_stage=stage_plan.group_tax_identity_stage,
        contract=stage_plan.tax_identity_contract,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
    )


async def _publish_v4_transaction_dictionaries(
    session: Any,
    *,
    snapshot_key: int,
    build_token: str,
    stage_plan: _V4DictionaryStagePlan,
    progress_callback: Callable[[str, int], None] | None,
    heartbeat_callback: Callable[[], None] | None,
) -> Mapping[str, Any]:
    """Publish tax manifest, all V4 dictionaries, and provider-group tax rows."""
    publish_tax_manifest = publish_override("_publish_v4_tax_identity_manifest", _publish_v4_tax_identity_manifest)
    publish_stage_ranges = publish_override("_publish_v4_dictionary_stage_ranges", _publish_v4_dictionary_stage_ranges)
    publish_tax_groups = publish_override("_publish_v4_tax_group_ranges", _publish_v4_tax_group_ranges)

    tax_identity_manifest = await publish_tax_manifest(
        session,
        schema=stage_plan.schema,
        snapshot_key=int(snapshot_key),
        contract=stage_plan.tax_identity_contract,
    )
    if progress_callback is not None:
        progress_callback("published_dictionary_rows", 1)
        progress_callback("publish_batches", 1)

    for dictionary_stage in stage_plan.dictionary_stages:
        await publish_stage_ranges(
            session,
            schema=stage_plan.schema,
            snapshot_key=int(snapshot_key),
            stage=dictionary_stage,
            progress_callback=progress_callback,
            heartbeat_callback=heartbeat_callback,
            build_token=build_token,
        )
    await publish_stage_ranges(
        session,
        schema=stage_plan.schema,
        snapshot_key=int(snapshot_key),
        stage=stage_plan.tax_dictionary_stage,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
        build_token=build_token,
    )
    await publish_tax_groups(
        session,
        schema=stage_plan.schema,
        snapshot_key=int(snapshot_key),
        stage_table=stage_plan.group_tax_identity_stage,
        expected_count=stage_plan.tax_identity_contract.provider_group_count,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
        build_token=build_token,
    )
    return tax_identity_manifest


async def _publish_v4_source_and_pins(
    session: Any,
    *,
    publication_context: _V4AtomicPublishContext,
    cas_publication: V4CASBlockStagePublication,
    pin_holder: _V4PinLeaseHolder,
    prepared_tax_source: Any,
    tax_source_stage: Any,
    heartbeat_callback: Callable[[], None] | None,
) -> TaxIdentitySourcePublication | None:
    """Publish tax-identity source projection, retire build pins, and attach candidates."""
    candidate_reads = publish_override("snapshot_candidate_reads", snapshot_candidate_reads)
    await_statement = publish_override("_await_v4_dictionary_statement", _await_v4_dictionary_statement)
    publish_tax_source = publish_override(
        "publish_staged_tax_identity_source_projection",
        publish_staged_tax_identity_source_projection,
    )
    delete_pins = publish_override("delete_shared_block_build_pins", delete_shared_block_build_pins)
    attach_candidates = publish_override("attach_snapshot_candidates", attach_snapshot_candidates)
    schema_name = publication_context.schema_name
    snapshot_key = int(publication_context.snapshot_key)
    build_token = publication_context.build_token

    async with candidate_reads(session, schema_name, snapshot_key, build_token):
        tax_identity_source_publication = (
            (
                await await_statement(
                    publish_tax_source(
                        session,
                        schema_name=schema_name,
                        logical_snapshot_id=publication_context.logical_snapshot_id,
                        snapshot_key=snapshot_key,
                        staged=tax_source_stage,
                        prepared=prepared_tax_source,
                        heartbeat_callback=heartbeat_callback,
                    ),
                    heartbeat_callback=heartbeat_callback,
                )
            )[0]
            if prepared_tax_source is not None and tax_source_stage is not None
            else None
        )
    pin_holder.lease.require_live()
    deleted_pin_count = await delete_pins(
        session,
        schema_name=schema_name,
        snapshot_key=snapshot_key,
        build_token=build_token,
        pin_token=publication_context.block_stage,
    )
    await pin_holder.lease.close()
    pin_holder.closed = True
    if deleted_pin_count != cas_publication.unique_block_count:
        raise RuntimeError("PTG V4 block pin set changed before map attach")
    await attach_candidates(session, schema_name, snapshot_key, build_token)
    return tax_identity_source_publication


async def _publish_v4_packed_maps(
    session: Any,
    *,
    compilation: V4GraphCompilationResult,
    publication_context: _V4AtomicPublishContext,
    stage_plan: _V4DictionaryStagePlan,
    cas_publication: V4CASBlockStagePublication,
    progress_callback: Callable[[str, int], None] | None,
) -> V4SnapshotMapSummary:
    """Publish packed V4 maps and verify atomic CAS/map parity."""
    publish_maps = publish_override("publish_v4_snapshot_maps", publish_v4_snapshot_maps)
    iter_refs = publish_override("_iter_v4_block_references", _iter_v4_block_references)
    require_atomic_map = publish_override("_require_v4_atomic_map_publication", _require_v4_atomic_map_publication)
    references = iter_refs(
        compilation.reference_manifest_path,
        expected_byte_count=int(stage_plan.reference_artifact.byte_count),
        expected_sha256=str(stage_plan.reference_artifact.sha256),
        expected_row_count=int(stage_plan.reference_artifact.row_count),
    )
    map_summary = await publish_maps(
        session,
        schema_name=publication_context.schema_name,
        snapshot_key=int(publication_context.snapshot_key),
        build_token=publication_context.build_token,
        representation=stage_plan.root_representation,
        references=references,
        **_progress_callback_kwargs(progress_callback),
    )
    require_atomic_map(compilation, cas_publication, map_summary)
    return map_summary


async def _stage_and_validate_v4_tx(
    session: Any,
    *,
    compilation: V4GraphCompilationResult,
    publication_context: _V4AtomicPublishContext,
    stage_plan: _V4DictionaryStagePlan,
    prepared_tax_source: Any,
    callbacks: tuple[Callable[[str, int], None] | None, Callable[[], None] | None],
) -> tuple[Any, V4CASBlockStagePublication, Any]:
    """Lock the layout, validate CAS blocks, stage taxonomy, and validate dictionaries."""
    progress_callback, heartbeat_callback = callbacks
    stage_tax_source = publish_override("stage_tax_identity_source_projection", stage_tax_identity_source_projection)
    lock_map_write = publish_override("lock_v4_shared_layout_for_map_write", lock_v4_shared_layout_for_map_write)
    publish_cas = publish_override("_publish_v4_cas_in_session", _publish_v4_cas_in_session)
    stage_taxonomy = publish_override(
        "stage_v4_inferred_taxonomy_compiler_copy",
        stage_v4_inferred_taxonomy_compiler_copy,
    )
    tax_source_stage = await stage_tax_source(session, prepared_tax_source) if prepared_tax_source is not None else None
    await lock_map_write(
        session,
        schema_name=publication_context.schema_name,
        snapshot_key=int(publication_context.snapshot_key),
        build_token=publication_context.build_token,
    )
    cas_publication = await publish_cas(
        session,
        schema_name=publication_context.schema_name,
        stage_table=publication_context.block_stage,
        progress_callback=progress_callback,
    )
    taxonomy_stage = await stage_taxonomy(
        session,
        copy_path=compilation.inferred_taxonomy_copy_path,
        expected_byte_count=stage_plan.taxonomy_artifact.byte_count,
        expected_sha256=stage_plan.taxonomy_artifact.sha256,
    )
    await _validate_v4_transaction_stages(
        session,
        stage_plan=stage_plan,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
    )
    return tax_source_stage, cas_publication, taxonomy_stage


async def _publish_v4_tail_records(
    session: Any,
    *,
    compilation: V4GraphCompilationResult,
    publication_context: _V4AtomicPublishContext,
    stage_plan: _V4DictionaryStagePlan,
    resource_evidence: _V4ResourceEvidence,
    taxonomy_stage: Any,
    progress_callback: Callable[[str, int], None] | None,
) -> V4InferredTaxonomyPublication:
    """Publish diagnostics, pattern check, relation manifests, heavy owners, and taxonomy."""
    await _publish_v4_graph_diagnostics(
        session,
        snapshot_key=int(publication_context.snapshot_key),
        compilation=compilation,
        stage_plan=stage_plan,
        resource_evidence=resource_evidence,
    )
    return await _publish_v4_graph_metadata(
        session,
        publication_context=publication_context,
        compilation=compilation,
        stage_plan=stage_plan,
        taxonomy_stage=taxonomy_stage,
        progress_callback=progress_callback,
    )


async def _publish_v4_transaction_body(
    session: Any,
    *,
    compilation: V4GraphCompilationResult,
    publication_context: _V4AtomicPublishContext,
    stage_plan: _V4DictionaryStagePlan,
    resource_evidence: _V4ResourceEvidence,
    prepared_tax_source: Any,
    pin_holder: _V4PinLeaseHolder,
    callbacks: tuple[Callable[[str, int], None] | None, Callable[[], None] | None],
) -> _V4AtomicPublishResult:
    """Execute the atomic V4 map, dictionary, diagnostic, taxonomy, and pin transaction."""
    progress_callback, heartbeat_callback = callbacks
    tax_source_stage, cas_publication, taxonomy_stage = await _stage_and_validate_v4_tx(
        session,
        compilation=compilation,
        publication_context=publication_context,
        stage_plan=stage_plan,
        prepared_tax_source=prepared_tax_source,
        callbacks=callbacks,
    )
    map_summary = await _publish_v4_packed_maps(
        session,
        compilation=compilation,
        publication_context=publication_context,
        stage_plan=stage_plan,
        cas_publication=cas_publication,
        progress_callback=progress_callback,
    )
    tax_manifest = await _publish_v4_transaction_dictionaries(
        session,
        snapshot_key=int(publication_context.snapshot_key),
        build_token=publication_context.build_token,
        stage_plan=stage_plan,
        progress_callback=progress_callback,
        heartbeat_callback=heartbeat_callback,
    )
    taxonomy_pub = await _publish_v4_tail_records(
        session,
        compilation=compilation,
        publication_context=publication_context,
        stage_plan=stage_plan,
        resource_evidence=resource_evidence,
        taxonomy_stage=taxonomy_stage,
        progress_callback=progress_callback,
    )
    tax_source_pub = await _publish_v4_source_and_pins(
        session,
        publication_context=publication_context,
        cas_publication=cas_publication,
        pin_holder=pin_holder,
        prepared_tax_source=prepared_tax_source,
        tax_source_stage=tax_source_stage,
        heartbeat_callback=heartbeat_callback,
    )
    tax_pub = _build_v4_tax_publication(tax_manifest, stage_plan)
    return cas_publication, map_summary, taxonomy_pub, tax_pub, tax_source_pub


def _build_v4_tax_publication(
    tax_manifest: Mapping[str, Any],
    stage_plan: _V4DictionaryStagePlan,
) -> _V4TaxIdentityPublication:
    return _V4TaxIdentityPublication(
        manifest={**dict(tax_manifest), "artifact_byte_count": stage_plan.tax_identity_artifact_bytes},
        provider_group_count=stage_plan.tax_identity_contract.provider_group_count,
        tax_identity_count=stage_plan.tax_identity_contract.tax_identity_count,
        artifact_byte_count=stage_plan.tax_identity_artifact_bytes,
    )


def _prepare_v4_tax_source(
    compilation: V4GraphCompilationResult,
    stage_plan: _V4DictionaryStagePlan,
    source_artifacts: tuple[Mapping[str, Any], ...],
) -> Any:
    if not source_artifacts:
        return None
    prepare_tax_source = publish_override(
        "prepare_tax_identity_source_projection",
        prepare_tax_identity_source_projection,
    )
    contract = stage_plan.tax_identity_contract
    return prepare_tax_source(
        source_artifacts,
        scratch_parent=compilation.provider_group_tax_identity_copy_path.parent,
        token_policy_id=contract.token_policy_id,
        token_policy_descriptor_sha256=contract.token_policy_descriptor_sha256,
        source_ordinal_map=contract.source_ordinal_map,
        source_ordinal_map_digest=contract.source_ordinal_map_digest,
        aggregate_tax_content_digest=contract.content_digest,
    )


async def _start_v4_cas_pin_lease(
    publication_context: _V4AtomicPublishContext,
    progress_callback: Callable[[str, int], None] | None,
) -> _V4PinLeaseHolder:
    prepare_cas_stage = publish_override("prepare_v4_cas_block_stage", prepare_v4_cas_block_stage)
    pin_lease_cls = publish_override("SharedBlockBuildPinLease", SharedBlockBuildPinLease)
    await prepare_cas_stage(
        schema_name=publication_context.schema_name,
        stage_table=publication_context.block_stage,
        snapshot_key=int(publication_context.snapshot_key),
        build_token=publication_context.build_token,
        progress_callback=progress_callback,
    )
    pin_lease = pin_lease_cls(
        schema_name=publication_context.schema_name,
        snapshot_key=int(publication_context.snapshot_key),
        build_token=publication_context.build_token,
        pin_token=publication_context.block_stage,
    )
    await pin_lease.start()
    return _V4PinLeaseHolder(lease=pin_lease)


async def _finalize_v4_dictionary_attempt(
    *,
    stage_plan: _V4DictionaryStagePlan,
    pin_holder: _V4PinLeaseHolder | None,
    prepared_tax_source: Any,
    has_primary_error: bool,
) -> None:
    cleanup_attempt = publish_override("_cleanup_v4_dictionary_attempt", _cleanup_v4_dictionary_attempt)
    if pin_holder is not None and not pin_holder.closed:
        try:
            await pin_holder.lease.close()
        except BaseException:
            if not has_primary_error:
                raise
    await cleanup_attempt(
        schema=stage_plan.schema,
        stages=stage_plan.stages,
        prepared_tax_identity_source=prepared_tax_source,
        preserve_primary_error=has_primary_error,
    )


async def _publish_v4_dictionaries_and_maps(
    compilation: V4GraphCompilationResult,
    *,
    publication_context: _V4AtomicPublishContext,
    compressed_acquisition_bytes: int,
    empty_npi_tin_only_normalization_count: int,
    tax_identity_source_artifacts: Iterable[Mapping[str, Any]] | None = None,
    progress_callback: Callable[[str, int], None] | None = None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> _V4AtomicPublishResult:
    """Atomically publish CAS reachability, dictionaries, metadata, and maps."""
    if int(compressed_acquisition_bytes) <= 0:
        raise RuntimeError("PTG V4 compressed acquisition bytes must be positive")
    if int(empty_npi_tin_only_normalization_count) < 0:
        raise RuntimeError("PTG V4 empty-NPI TIN-only normalization count cannot be negative")
    active_db = publish_override("db", db)
    stage_plan = _build_v4_stage_plan(compilation, publication_context.schema_name)
    prepared_tax_source = _prepare_v4_tax_source(compilation, stage_plan, tuple(tax_identity_source_artifacts or ()))
    await _create_v4_dictionary_stages(
        stage_plan,
        prepared_tax_identity_source=prepared_tax_source,
        progress_callback=progress_callback,
    )
    pin_holder: _V4PinLeaseHolder | None = None
    try:
        await _copy_v4_dictionary_stages(
            compilation,
            schema_name=publication_context.schema_name,
            stage_plan=stage_plan,
            progress_callback=progress_callback,
        )
        pin_holder = await _start_v4_cas_pin_lease(publication_context, progress_callback)
        async with active_db.transaction() as session:
            return await _publish_v4_transaction_body(
                session,
                compilation=compilation,
                publication_context=publication_context,
                stage_plan=stage_plan,
                resource_evidence=_V4ResourceEvidence(
                    compressed_acquisition_bytes=int(compressed_acquisition_bytes),
                    empty_npi_tin_only_normalization_count=int(empty_npi_tin_only_normalization_count),
                ),
                prepared_tax_source=prepared_tax_source,
                pin_holder=pin_holder,
                callbacks=(progress_callback, heartbeat_callback),
            )
    finally:
        await _finalize_v4_dictionary_attempt(
            stage_plan=stage_plan,
            pin_holder=pin_holder,
            prepared_tax_source=prepared_tax_source,
            has_primary_error=sys.exc_info()[0] is not None,
        )


def _v4_graph_support_digest(
    compilation: V4GraphCompilationResult,
    *,
    adaptive_layout: Mapping[str, Any],
    map_summary: V4SnapshotMapSummary,
    taxonomy_publication: V4InferredTaxonomyPublication,
    tax_identity_publication: _V4TaxIdentityPublication,
    source_dict: Mapping[str, Any],
    resource_evidence: _V4ResourceEvidence,
) -> bytes:
    support_digest_fn = publish_override("shared_support_digest", shared_support_digest)
    artifact_contracts = tuple(
        {
            "name": artifact.name,
            "sha256": artifact.sha256,
            "row_count": int(artifact.row_count),
            "byte_count": int(artifact.byte_count),
        }
        for artifact in compilation.output_artifacts
    )
    return support_digest_fn(
        {
            "contract_version": 2,
            "compiler_format": compilation.summary.get("format"),
            "selected_layout": compilation.selected_layout,
            "adaptive_layout": adaptive_layout,
            "map_digest": map_summary.map_digest.hex(),
            "artifacts": artifact_contracts,
            "relation_summaries": tuple(compilation.relation_summaries),
            "heavy_bitmaps": tuple(compilation.heavy_bitmaps),
            "inferred_taxonomy_candidates": dict(taxonomy_publication.manifest),
            "provider_tax_identity": dict(tax_identity_publication.manifest),
            "provider_tax_identity_source": source_dict,
            "observe": dict(compilation.observe),
            "resource_admission": {
                "compressed_acquisition_bytes": int(resource_evidence.compressed_acquisition_bytes),
                "empty_npi_tin_only_normalization_count": int(resource_evidence.empty_npi_tin_only_normalization_count),
                **dict(compilation.resource_admission),
            },
        }
    )


def _build_v4_graph_publication(
    compilation: V4GraphCompilationResult,
    *,
    atomic_result: _V4AtomicPublishResult,
    resource_evidence: _V4ResourceEvidence,
) -> _V4GraphPublication:
    """Compute the V4 support digest and assemble the immutable graph publication."""
    (
        cas_publication,
        map_summary,
        taxonomy_publication,
        tax_identity_publication,
        tax_identity_source_publication,
    ) = atomic_result
    decision_loader = publish_override(
        "v4_adaptive_layout_decision_from_summary",
        v4_adaptive_layout_decision_from_summary,
    )
    batch_contract = publish_override("_V4_DICTIONARY_BATCH_CONTRACT", _V4_DICTIONARY_BATCH_CONTRACT)
    adaptive_layout = decision_loader(compilation.summary)
    source_dict = tax_identity_source_publication.as_dict() if tax_identity_source_publication is not None else {}
    support_digest = _v4_graph_support_digest(
        compilation,
        adaptive_layout=adaptive_layout,
        map_summary=map_summary,
        taxonomy_publication=taxonomy_publication,
        tax_identity_publication=tax_identity_publication,
        source_dict=source_dict,
        resource_evidence=resource_evidence,
    )
    auxiliary_bytes = (
        int(taxonomy_publication.packed_byte_count)
        + int(taxonomy_publication.pattern_member_bytes)
        + int(tax_identity_publication.artifact_byte_count)
        + int(tax_identity_source_publication.artifact_byte_count if tax_identity_source_publication is not None else 0)
    )
    return _V4GraphPublication(
        object_kinds=map_summary.object_kinds,
        mapping_count=map_summary.coordinate_count,
        unique_block_count=int(cas_publication.unique_block_count),
        block_count=int(compilation.block_count),
        owner_count=sum(int(relation.get("owner_count") or 0) for relation in compilation.relation_summaries),
        provider_group_count=int(compilation.observe.get("group_count") or 0),
        npi_count=int(compilation.observe.get("npi_count") or 0),
        support_digest=support_digest,
        logical_byte_count=int(cas_publication.logical_byte_count) + auxiliary_bytes,
        stored_byte_count=(
            int(cas_publication.stored_byte_count) + int(map_summary.stored_map_byte_count) + auxiliary_bytes
        ),
        map_summary=map_summary,
        representation="pattern_v1" if compilation.selected_layout == "pattern" else "direct_v1",
        adaptive_layout=adaptive_layout,
        compiler_summary=dict(compilation.summary),
        dictionary_publication=batch_contract.as_dict(),
        inferred_taxonomy_candidates=dict(taxonomy_publication.manifest),
        provider_tax_identity=dict(tax_identity_publication.manifest),
        provider_tax_identity_source=source_dict,
        audit_witness_path=compilation.provider_set_audit_npi_copy_path,
    )


async def _stage_and_publish_v4_graph(
    compilation: V4GraphCompilationResult,
    *,
    publication_context: _V4GraphCoordinates,
    block_artifact: Any,
    block_stage: str,
    resource_evidence: _V4ResourceEvidence,
    tax_identity_source_artifacts: Iterable[Mapping[str, Any]] | None,
    callbacks: tuple[Callable[[str, int], None] | None, Callable[[], None] | None],
) -> _V4AtomicPublishResult:
    progress_callback, heartbeat_callback = callbacks
    copy_blocks = publish_override("copy_shared_block_binary_file", copy_shared_block_binary_file)
    publish_dicts_and_maps = publish_override(
        "_publish_v4_dictionaries_and_maps",
        _publish_v4_dictionaries_and_maps,
    )
    await copy_blocks(
        compilation.block_copy_path,
        schema_name=publication_context.schema_name,
        stage_table=block_stage,
        expected_copy_bytes=int(block_artifact.byte_count),
        expected_copy_sha256=str(block_artifact.sha256),
        reuse_existing=True,
        **_progress_callback_kwargs(progress_callback),
    )
    return await publish_dicts_and_maps(
        compilation,
        publication_context=_V4AtomicPublishContext(
            schema_name=publication_context.schema_name,
            block_stage=block_stage,
            logical_snapshot_id=publication_context.logical_snapshot_id,
            snapshot_key=int(publication_context.snapshot_key),
            build_token=publication_context.build_token,
        ),
        compressed_acquisition_bytes=resource_evidence.compressed_acquisition_bytes,
        empty_npi_tin_only_normalization_count=resource_evidence.empty_npi_tin_only_normalization_count,
        tax_identity_source_artifacts=tax_identity_source_artifacts,
        **_progress_callback_kwargs(progress_callback),
        heartbeat_callback=heartbeat_callback,
    )


async def _publish_v4_graph(
    compilation: V4GraphCompilationResult,
    *,
    publication_context: _V4GraphCoordinates,
    compressed_acquisition_bytes: int,
    empty_npi_tin_only_normalization_count: int,
    tax_identity_source_artifacts: Iterable[Mapping[str, Any]] | None = None,
    progress_callback: Callable[[str, int], None] | None = None,
    heartbeat_callback: Callable[[], None] | None = None,
) -> _V4GraphPublication:
    """Publish graph blocks only to CAS, then make packed maps authoritative."""
    active_db = publish_override("db", db)
    require_layout = publish_override(
        "_require_v4_compilation_layout_selection",
        _require_v4_compilation_layout_selection,
    )
    compiler_artifact = publish_override("_v4_compiler_artifact", _v4_compiler_artifact)
    stage_name_builder = publish_override("shared_block_stage_name", shared_block_stage_name)
    create_stage = publish_override("create_shared_block_stage", create_shared_block_stage)
    queue_failed_blocks = publish_override("_queue_failed_v4_graph_blocks", _queue_failed_v4_graph_blocks)
    schema_name = publication_context.schema_name
    resource_evidence = _V4ResourceEvidence(
        compressed_acquisition_bytes=int(compressed_acquisition_bytes),
        empty_npi_tin_only_normalization_count=int(empty_npi_tin_only_normalization_count),
    )
    require_layout(compilation)
    block_artifact = compiler_artifact(compilation, "graph_blocks")
    block_stage = stage_name_builder(f"v4-graph-{publication_context.snapshot_key}")
    await create_stage(schema_name=schema_name, stage_table=block_stage)
    try:
        atomic_result = await _stage_and_publish_v4_graph(
            compilation,
            publication_context=publication_context,
            block_artifact=block_artifact,
            block_stage=block_stage,
            resource_evidence=resource_evidence,
            tax_identity_source_artifacts=tax_identity_source_artifacts,
            callbacks=(progress_callback, heartbeat_callback),
        )
    except BaseException:
        await queue_failed_blocks(
            schema_name=schema_name,
            reference_manifest_path=compilation.reference_manifest_path,
        )
        raise
    finally:
        await active_db.status(f"DROP TABLE IF EXISTS {_quote_ident(schema_name)}.{_quote_ident(block_stage)};")
    return _build_v4_graph_publication(
        compilation,
        atomic_result=atomic_result,
        resource_evidence=resource_evidence,
    )
