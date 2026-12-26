# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare compact membership storage against an existing protected address result."""

import json
from dataclasses import asdict, replace
from uuid import UUID

from process.network_address_projection import _identifier
from process.network_compact_custom_preparation import prepare_compact_custom_contribution
from process.network_compact_dependencies import (
    capture_compact_edge_artifacts,
    compact_slice_ref_digest,
    independent_network_storage_metadata,
)
from process.network_compact_layout import is_independent_network_candidate
from process.network_compact_readiness import COMPONENT, _require, compact_index_digest, has_named_compact_index_proof
from process.network_membership_candidate_lifecycle import _locked_candidate
from process.network_membership_slices import PinnedMembershipSlices, _prepare_slices
from process.network_membership_validation import _scope_report, validate_network_candidate_work
from process.network_phase_transactions import (
    can_commit_phase,
    commit_phase,
    current_worker_pool_factory,
    phase_address_heap,
    pin_phase_address,
)
from process.registry_network_import_progress import network_publication_step
from process.registry_typed_membership_parity import is_typed_candidate


async def _previous_slices(connection, candidate, control_schema):
    if is_independent_network_candidate(candidate):
        return None
    from process.network_serving_read import resolve_network_serving_manifest

    if candidate["expected_head"]:
        head = await resolve_network_serving_manifest(
            connection, generation_id=candidate["expected_head"], control_schema=control_schema
        )
        if head.compact_layout is not None:
            return PinnedMembershipSlices(head.candidate_id, head.schema_name)
    return None


def _slice_readiness(scope, report, slices):
    return {
        "component": "compact_office_slices",
        "readiness_revision": 1,
        "ready": True,
        "scope": scope,
        **{
            field: report[field]
            for field in ("membership_rows", "distinct_memberships", "projected_locations", "orphan_bindings")
        },
        "ref_map": asdict(slices.ref_map),
        "edge_heap": asdict(slices.edge_heap),
        "slices": asdict(slices),
    }


def _require_address_origin(candidate, artifact):
    generations = candidate["source_generations"]
    generations = json.loads(generations) if type(generations) is str else generations
    if generations.get("network_address_origin", artifact["descriptor_sha256"]) != artifact["descriptor_sha256"]:
        raise ValueError("registry_compact_address_origin_changed")


async def _save_address_artifact(connection, copy_target, candidate, artifact, control_schema):
    """Name the pinned edition on the unfinished candidate so retention keeps its retained heap."""
    from process.network_membership_validation import _json_object

    if "serving_readiness" in (_json_object(candidate["validation_json"]) or {}):
        return
    await connection.execute(
        f"UPDATE {_identifier(control_schema)}.network_membership_candidate "
        "SET validation_json=coalesce(validation_json,'{}'::jsonb)||jsonb_build_object('serving_readiness',"
        "jsonb_build_object('address_artifact',$2::jsonb)) WHERE candidate_id=$1",
        UUID(copy_target.candidate_id),
        json.dumps(artifact, sort_keys=True),
    )


# Built after validation; a build that failed after a later phase commit leaves them partly built.
_UNFINISHED_OUTPUTS = (
    "network_slice_ref",
    "network_office_edge",
    "network_office_dict",
    "network_slice_ref_stage",
    "network_geo_search",
    "network_geo_search_staged",
    "network_geo_search_net_agg",
    "network_geo_search_loo_scores",
    "network_geo_search_npi_enrichment",
    "network_geo_search_office_map",
    "network_geo_search_office_candidates",
    "network_geo_search_office_visible",
    "network_geo_search_office_raw_sites",
    "network_geo_search_office_raw_npis",
    "network_geo_search_office_vis_aks",
    "network_geo_search_office_visible_on_raw",
    "network_geo_search_office_sv_dedup",
    "network_geo_search_office_custom_resolved",
    "network_geo_search_office_site_rows",
    "network_geo_search_office_conflict_witnesses",
    "network_geo_search_office_cand_aks",
    "network_geo_search_office_conflicts",
    "network_geo_search_office_eligible",
    "network_geo_search_office_cand_sites",
    "network_geo_search_office_unmapped",
    "network_geo_search_office_member_keys",
    "network_geo_search_office_expanded_ak",
    "network_geo_search_office_expanded",
    "_geo_delta_seed_lks",
    "_geo_delta_dirty_npis",
    "_geo_delta_recompute",
    "_geo_delta_exclude_pred",
    "_binding_audit_targets",
    "_binding_audit_hits",
    "_binding_audit_delta",
)


async def _drop_unfinished_outputs(connection, copy_target):
    """Rebuild the post-validation outputs of an unfinished candidate from scratch."""
    from process.network_membership_serving_indexes import _serving_plan
    from process.network_stats_contract import STATS_TABLE_ORDER
    from process.network_stats_sql import STAGE_TABLES

    schema = _identifier(copy_target.schema_name)
    names = (*_UNFINISHED_OUTPUTS, *STATS_TABLE_ORDER, *STAGE_TABLES)
    await connection.execute("DROP TABLE IF EXISTS " + ",".join(schema + "." + _identifier(name) for name in names))
    orphan_audit_rows = await connection.fetch(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') "
        "AND c.relname ~ '^_binding_audit_(targets|hits)_[0-9a-f]{12}$'",
        copy_target.schema_name,
    )
    if orphan_audit_rows:
        await connection.execute(
            "DROP TABLE IF EXISTS " + ",".join(schema + "." + _identifier(row["relname"]) for row in orphan_audit_rows)
        )
    custom_indexes = [schema + "." + _identifier(name) for name, _ in _serving_plan(copy_target.schema_name)]
    await connection.execute("DROP INDEX IF EXISTS " + ",".join(custom_indexes))


async def _validated_slices(
    connection,
    copy_target,
    address_source,
    candidate,
    control_schema,
    offices,
    *,
    rollback_guards=None,
    slice_digest_sink: list[str] | None = None,
):
    """Validate, commit the validated state, then build slices from the session's prepared work.

    Slices read no addresses, so a phased owner releases the address locks before them.
    A resumed build replays the validated report and rebuilds the work inside the slice step.
    """
    from process.network_factored_slice_parallel import precreate_parallel_v2_slice_tables

    offices = replace(offices, physical_base=await phase_address_heap(connection, offices.physical_base))
    report, prepared_work = await validate_network_candidate_work(
        connection, copy_target, address_source, control_schema=control_schema, office_sources=offices
    )
    await commit_phase(connection)
    if prepared_work is None:
        # Without prepared work the slices match addresses again; prepared work needs none.
        offices = replace(offices, physical_base=await phase_address_heap(connection, offices.physical_base))
    await _drop_unfinished_outputs(connection, copy_target)
    await network_publication_step("Building serving slices")
    rollback_guard = await precreate_parallel_v2_slice_tables(connection, copy_target, candidate, prepared_work)
    if rollback_guard is not None and rollback_guards is not None:
        rollback_guards.append(rollback_guard)
    slices = await _prepare_slices(
        connection,
        copy_target,
        address_source,
        await _previous_slices(connection, candidate, control_schema),
        None,
        control_schema,
        offices,
        prepared_work,
    )
    if slice_digest_sink is not None and isinstance(prepared_work, tuple) and prepared_work:
        precomputed_digest = getattr(prepared_work[0], "slice_ref_sha256", None)
        if isinstance(precomputed_digest, str):
            slice_digest_sink.append(precomputed_digest)
    return report, slices


def _delta_options_by_name(predecessor_context, readiness_extras) -> dict[str, object]:
    options_by_name: dict[str, object] = {}
    if predecessor_context is not None:
        options_by_name["predecessor_context"] = predecessor_context
    if readiness_extras is not None:
        options_by_name["readiness_extras"] = readiness_extras
    return options_by_name


async def _finalize_overlapped_stats_if_ready(
    connection, copy_target, layout, submitted_batch, check_abort, receipts_out
) -> None:
    from process.network_phase_transactions import commit_phase_delta, disable_coordinator_timeouts
    from process.network_stats import finalize_network_stats

    if not await submitted_batch.has_completed_batch():
        return
    if not await commit_phase_delta(connection):
        return
    await disable_coordinator_timeouts(connection)
    check_abort()
    receipts_out.append(
        await finalize_network_stats(
            connection,
            copy_target,
            layout,
            is_overlapped=True,
            has_prebuilt_indexes=True,
        )
    )


async def _prepare_geo_search_and_stats(
    connection,
    copy_target,
    layout,
    *,
    control_schema,
    has_independent_stats,
    predecessor_context=None,
    readiness_extras=None,
):
    """Build geo-search projection and independent stats, overlapping stats population and indexes with geo indexing."""
    from process.network_geo_search import prepare_network_geo_search

    overlapped_stats_layouts = []
    overlapped_stats_batches = []
    overlapped_stats_receipts = []
    delta_options_by_name = _delta_options_by_name(predecessor_context, readiness_extras)
    geo_options_by_name = {"control_schema": control_schema, **delta_options_by_name}
    if has_independent_stats and current_worker_pool_factory() is not None and can_commit_phase(connection):

        async def _populate_overlapped_stats(check_abort) -> None:
            from process.network_geo_search_parallel import current_index_job_submitter
            from process.network_stats import populate_network_stats_tables, stats_index_jobs

            await populate_network_stats_tables(
                connection, copy_target, layout, is_overlapped=True, check_abort=check_abort, **delta_options_by_name
            )
            overlapped_stats_layouts.append(layout)
            submit_jobs = current_index_job_submitter()
            if submit_jobs is not None:
                submitted_batch = await submit_jobs(stats_index_jobs(copy_target.schema_name))
                if submitted_batch is not None:
                    overlapped_stats_batches.append(submitted_batch)
                    await _finalize_overlapped_stats_if_ready(
                        connection, copy_target, layout, submitted_batch, check_abort, overlapped_stats_receipts
                    )

        geo_options_by_name["concurrent_index_work"] = _populate_overlapped_stats
    geo_search = await prepare_network_geo_search(connection, copy_target, layout, **geo_options_by_name)
    network_stats = None
    if geo_search is not None and has_independent_stats:
        from process.network_stats import finalize_network_stats, prepare_network_stats

        if overlapped_stats_receipts:
            from process.registry_network_import_progress import network_publication_step

            await network_publication_step("Building network statistics")
            network_stats = overlapped_stats_receipts[0]
        elif overlapped_stats_layouts:
            has_prebuilt_indexes = bool(overlapped_stats_batches and overlapped_stats_batches[0].is_completed())
            network_stats = await finalize_network_stats(
                connection,
                copy_target,
                overlapped_stats_layouts[0],
                is_overlapped=True,
                **({"has_prebuilt_indexes": True} if has_prebuilt_indexes else {}),
            )
        else:
            network_stats = await prepare_network_stats(connection, copy_target, layout, **delta_options_by_name)
    return geo_search, network_stats


async def _prepare_address_search(
    connection,
    copy_target,
    offices,
    slices,
    control_schema,
    *,
    candidate=None,
    address_artifact=None,
    geo_readiness_extras=None,
):
    """Prepare custom hydration indexes, exact search projection and independent network statistics."""
    if offices.custom is not None:
        from process.network_membership_serving_indexes import (
            _build_serving_indexes,
            _require_address_search_indexes,
            _serving_plan,
        )

        await _build_serving_indexes(connection, copy_target.schema_name, _serving_plan(copy_target.schema_name))
        await _require_address_search_indexes(connection, offices.custom)
    from process.network_compact_layout import (
        CompactAddressRelation,
        CompactEdgeArtifact,
        CompactNetworkLayout,
        bind_compact_slice_contract,
    )
    from process.network_geo_search_delta import build_geo_delta_predecessor_context

    edge_artifacts = await capture_compact_edge_artifacts(connection, copy_target, control_schema=control_schema)
    slice_ver = getattr(slices, "slice_contract_version", 1)
    layout = bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
            offices.physical_base,
            tuple(CompactEdgeArtifact(entry["candidate_id"], entry["schema_name"]) for entry in edge_artifacts),
            offices.custom,
        ),
        slice_ver,
        has_dict_network_ids=(slice_ver == 2),
    )
    has_independent_stats = candidate is not None and is_independent_network_candidate(candidate)
    predecessor_context = build_geo_delta_predecessor_context(candidate, address_artifact, control_schema)
    geo_search, network_stats = await _prepare_geo_search_and_stats(
        connection,
        copy_target,
        layout,
        control_schema=control_schema,
        has_independent_stats=has_independent_stats,
        predecessor_context=predecessor_context,
        readiness_extras=geo_readiness_extras,
    )
    return edge_artifacts, geo_search, network_stats


async def _serving_readiness_document(
    connection,
    copy_target,
    candidate,
    readiness_inputs,
    control_schema,
    *,
    slice_version=1,
    geo_readiness_extras=None,
    precomputed_slice_ref_sha256: str | None = None,
):
    scope, artifact, search_outputs, physical = readiness_inputs
    edge_artifacts, geo_search, network_stats = search_outputs
    has_typed_memberships = is_typed_candidate(candidate)
    has_office_key = False
    if geo_search is not None and geo_search.get("scores_populated") is not False:
        from process.network_geo_search_office import has_validated_geo_search_office_columns

        has_office_key = await has_validated_geo_search_office_columns(connection, copy_target.schema_name)
    slice_ref_sha256 = (
        precomputed_slice_ref_sha256
        if has_typed_memberships and slice_version == 2 and precomputed_slice_ref_sha256 is not None
        else await compact_slice_ref_digest(
            connection, copy_target.schema_name, include_reuse_keys=has_typed_memberships
        )
    )
    return {
        "component": COMPONENT,
        "readiness_revision": 1,
        "ready": True,
        "scope": scope,
        "index_profile": "compact_membership",
        "index_definition_revision": 2,
        "index_definition_sha256": await compact_index_digest(
            connection, copy_target.schema_name, candidate=candidate, slice_version=slice_version
        ),
        "address_artifact": artifact,
        "edge_artifacts": edge_artifacts,
        "slice_ref_sha256": slice_ref_sha256,
        **({"slice_contract_version": 2, "office_dict_network_ids": True} if slice_version == 2 else {}),
        **({"slice_ref_revision": 2} if has_typed_memberships else {}),
        **(
            {
                "geo_search": geo_search,
                "city_search": True,
                "network_search": True,
                **({"geo_search_office_key": True} if has_office_key else {}),
                **(geo_readiness_extras or {}),
            }
            if geo_search is not None
            else {}
        ),
        **({"network_stats": network_stats} if network_stats is not None else {}),
        **await independent_network_storage_metadata(connection, candidate, physical, control_schema=control_schema),
    }


async def _persist_ready_candidate(
    connection, copy_target, control_schema, report, canonical_readiness, serving_readiness
):
    import asyncpg

    await connection.execute(
        f"UPDATE {_identifier(control_schema)}.network_membership_candidate "
        "SET state='ready',index_ready=true,validation_json=$2::jsonb WHERE candidate_id=$1",
        UUID(copy_target.candidate_id),
        json.dumps(
            {
                **report,
                "candidate_readiness": canonical_readiness,
                "serving_readiness": serving_readiness,
            },
            sort_keys=True,
        ),
    )
    if isinstance(connection, asyncpg.Connection) and connection.get_server_version().major >= 15:
        await connection.execute(
            "SELECT CASE WHEN pg_catalog.has_function_privilege("
            "'pg_catalog.pg_stat_force_next_flush()'::regprocedure, 'EXECUTE') "
            "THEN pg_catalog.pg_stat_force_next_flush() END"
        )


async def _finalize_compact_readiness_documents(
    connection,
    copy_target,
    candidate,
    address_source,
    offices,
    validated_bundle,
    *,
    control_schema,
):
    report, slices, artifact, precomputed_slice_ref_sha256 = validated_bundle
    offices = replace(offices, physical_base=await phase_address_heap(connection, offices.physical_base))
    geo_readiness_extras_by_key: dict[str, object] = {}
    search_outputs = await _prepare_address_search(
        connection,
        copy_target,
        offices,
        slices,
        control_schema,
        candidate=candidate,
        address_artifact=artifact,
        geo_readiness_extras=geo_readiness_extras_by_key,
    )
    scope = _scope_report(candidate, address_source)
    canonical_readiness_by_field = _slice_readiness(scope, report, slices)
    serving_readiness_by_field = await _serving_readiness_document(
        connection,
        copy_target,
        candidate,
        (scope, artifact, search_outputs, offices.physical_base),
        control_schema,
        slice_version=slices.slice_contract_version,
        geo_readiness_extras=geo_readiness_extras_by_key,
        precomputed_slice_ref_sha256=precomputed_slice_ref_sha256,
    )
    await _persist_ready_candidate(
        connection, copy_target, control_schema, report, canonical_readiness_by_field, serving_readiness_by_field
    )
    return serving_readiness_by_field


async def prepare_compact_network_readiness(
    connection, copy_target, address_source, *, runtime_roles, control_schema, office_authority=None, **source_options
):
    """The caller closes raw writers, owns the transaction and freezes final storage."""
    if set(source_options) - {"source_witness_runtime"}:
        raise ValueError("registry_source_runtime_options_invalid")
    from process.network_compact_address_origin import resolve_compact_address_origin

    candidate = await _locked_candidate(connection, copy_target, _identifier(control_schema))
    artifact, physical = await resolve_compact_address_origin(
        connection, candidate, address_source, runtime_roles=runtime_roles, control_schema=control_schema
    )
    _require_address_origin(candidate, artifact)
    pin_phase_address(connection, artifact)
    await _save_address_artifact(connection, copy_target, candidate, artifact, control_schema)
    office_options_by_name = dict(
        runtime_roles=runtime_roles, control_schema=control_schema, office_authority=office_authority, **source_options
    )
    offices = await prepare_compact_custom_contribution(
        connection, copy_target, candidate, address_source, **office_options_by_name
    )
    offices = replace(offices, physical_base=physical)
    # The origin and custom offices are durable; a resumed build verifies them instead of redoing them.
    await commit_phase(connection)
    candidate = await _locked_candidate(connection, copy_target, _identifier(control_schema))
    rollback_guards = []
    slice_digests: list[str] = []
    report, slices = await _validated_slices(
        connection,
        copy_target,
        address_source,
        candidate,
        control_schema,
        offices,
        rollback_guards=rollback_guards,
        slice_digest_sink=slice_digests,
    )
    serving_readiness_by_field = await _finalize_compact_readiness_documents(
        connection,
        copy_target,
        candidate,
        address_source,
        offices,
        (report, slices, artifact, slice_digests[0] if slice_digests else None),
        control_schema=control_schema,
    )
    for guard in rollback_guards:
        guard.disarm()
    return serving_readiness_by_field


async def rebuild_legacy_compact_readiness(connection, copy_target, candidate, *, control_schema, **source_options):
    """Rebuild the named index proof only after complete native validation in the locked ready phase."""
    from process.network_compact_dependencies import capture_compact_dependencies
    from process.network_compact_validation import verify_compact_final_proof
    from process.network_membership_serving_indexes import verify_network_search_indexes
    from process.network_membership_validation import _json_object

    report = _json_object(candidate["validation_json"])
    serving = report["serving_readiness"]
    if has_named_compact_index_proof(serving):
        return
    _require(candidate["state"] == "ready" and "legacy_serving_readiness" not in report)
    rebuilt_by_field = {
        **serving,
        "index_definition_revision": 2,
        "index_definition_sha256": await compact_index_digest(connection, copy_target.schema_name, candidate=candidate),
    }
    prospective_by_field = {**candidate, "validation_json": {**report, "serving_readiness": rebuilt_by_field}}
    await verify_compact_final_proof(
        connection, copy_target, prospective_by_field, control_schema=control_schema, **source_options
    )
    layout = await capture_compact_dependencies(connection, prospective_by_field, control_schema=control_schema)
    await verify_network_search_indexes(connection, prospective_by_field, compact_layout=layout)
    status = await connection.execute(
        f"UPDATE {_identifier(control_schema)}.network_membership_candidate "
        "SET validation_json=$2::jsonb WHERE candidate_id=$1 AND state='ready'",
        UUID(copy_target.candidate_id),
        json.dumps(
            {**report, "legacy_serving_readiness": serving, "serving_readiness": rebuilt_by_field}, sort_keys=True
        ),
    )
    _require(status == "UPDATE 1")
