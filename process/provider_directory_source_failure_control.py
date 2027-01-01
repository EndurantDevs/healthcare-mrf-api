# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Failure metadata belongs to the exact committed isolated SOURCE candidate."""

import json

from db.plan_release_storage import storage_relation
from process import ameritas_directory_capture as ameritas
from process import apn_namci_directory_capture as apn_namci
from process import beam_directory_capture as beam
from process import canopy_dental_directory_capture as canopy_dental
from process import careplus_dental_directory_capture as careplus_dental
from process import cec_vision_directory_capture as cec_vision
from process import cofinity_directory_capture as cofinity
from process import community_health_options_directory_capture as community_health_options
from process import davis_vision_directory_capture as davis_vision
from process import eyemed_directory_capture as eyemed
from process import first_health_directory_capture as first_health
from process import guardian_directory_capture as guardian
from process import henry_ford_directory_capture as henry_ford
from process import hps_directory_capture as hps
from process import motivhealth_directory_capture as motivhealth
from process import mpcn_directory_capture as mpcn
from process import nomi_directory_capture as nomi
from process import nysdoh_pnds_directory_capture as nysdoh_pnds
from process import ohio_health_choice_directory_capture as ohio_health_choice
from process import ohio_ppo_connect_directory_capture as ohio_ppo_connect
from process import parkview_signature_care_directory_capture as parkview_signature_care
from process import phpkc_directory_capture as phpkc
from process import primary_health_partners_directory_capture as primary_health_partners
from process import prime_health_services_directory_capture as prime_health_services
from process import principal_directory_capture as principal
from process import provider_directory_generic_source_storage as storage
from process import sunlife_dental_directory_capture as sunlife_dental
from process import superior_vision_directory_capture as superior_vision
from process import three_rivers_preferred_directory_capture as three_rivers_preferred
from process import trilogy_directory_capture as trilogy
from process import trinity_health_michigan_directory_capture as trinity_health_michigan
from process import truassure_dental_directory_capture as truassure_dental
from process import uha_directory_capture as uha
from process import united_concordia_dental_directory_capture as united_concordia_dental
from process import valenz_health_directory_capture as valenz_health
from process import vba_vision_directory_capture as vba_vision
from process import vision_care_direct_directory_capture as vision_care_direct
from process import willamette_dental_directory_capture as willamette_dental
from process import zelis_directory_capture as zelis
from process.clover_health_directory_integration import CLOVER_ADAPTERS
from process.importers.provider_directory.unum_vision import capture as unum_vision
from process.provider_directory_fetch_types import empty_capture_retry_matches
from process.provider_directory_generic_source_policy import bound_publisher, source_transaction
from process.provider_directory_source_storage_binding import require_storage_schema
from process.provider_roster_directory_integration import ROSTER_ADAPTERS
from process.vsp_directory_integration import is_failed_capture_retry, is_rearmed_capture_retry
from process.vsp_directory_store import is_artifact_root_failure, is_artifact_tmp_permission_failure


def retry_locator(checkpoint):
    """Resolve a retained locator only for its own selected source and scope."""
    for adapter in (
        nomi,
        eyemed,
        guardian,
        beam,
        ameritas,
        careplus_dental,
        *CLOVER_ADAPTERS,
        community_health_options,
        davis_vision,
        sunlife_dental,
        superior_vision,
        united_concordia_dental,
        unum_vision,
        truassure_dental,
        canopy_dental,
        cofinity,
        first_health,
        principal,
        nysdoh_pnds,
        cec_vision,
        willamette_dental,
        vba_vision,
        vision_care_direct,
        mpcn,
        motivhealth,
        parkview_signature_care,
        prime_health_services,
        hps,
        three_rivers_preferred,
        trilogy,
        phpkc,
        uha,
        apn_namci,
        zelis,
        ohio_health_choice,
        ohio_ppo_connect,
        trinity_health_michigan,
        henry_ford,
        valenz_health,
        primary_health_partners,
        *ROSTER_ADAPTERS,
    ):
        if (
            getattr(checkpoint, "source_ids", ()) == (adapter.SOURCE_ID,)
            and checkpoint.canonical_api_base == adapter.ENDPOINT_SCOPE
            and checkpoint.retry_of_run_id
        ):
            return adapter
    return None


def _is_unpublished_locator_header(existing_by_field, checkpoint, statuses):
    return bool(
        retry_locator(checkpoint) is not None
        and checkpoint.owner_run_id not in (checkpoint.retry_of_run_id, checkpoint.acquisition_root_run_id)
        and existing_by_field.get("acquisition_root_run_id") == checkpoint.acquisition_root_run_id
        and bool(existing_by_field.get("import_run_id"))
        and existing_by_field.get("import_run_id") != checkpoint.owner_run_id
        and existing_by_field.get("status") in statuses
        and existing_by_field.get("is_current") is False
        and type(existing_by_field.get("resource_count")) is int
        and existing_by_field.get("resource_count") >= 0
        and all(
            existing_by_field.get(field) is None
            for field in (
                "published_at",
                "validated_at",
                "dataset_hash",
                "completion_proof_json",
                "completion_proof_sha256",
            )
        )
    )


def is_failed_locator_capture_retry(existing_by_field, checkpoint):
    """Select only a stopped unpublished locator candidate belonging to the immediate parent."""
    return (
        _is_unpublished_locator_header(existing_by_field, checkpoint, ("failed",))
        and existing_by_field.get("import_run_id") == checkpoint.retry_of_run_id
    )


async def _read_failed_locator_ancestors(directory, checkpoint):
    """Return verified stopped ancestor run IDs when no sibling run in the root is active."""
    from sqlalchemy import text

    from process.provider_directory_projection_stage import _copy_driver

    session_factory = getattr(directory.db, "session_factory", None)
    if not callable(session_factory):
        return ()
    async with session_factory() as session, session.begin():
        await session.execute(text("SET TRANSACTION READ ONLY"))
        reader = await _copy_driver(session)
        run_rows = await storage._read_transition_runs(reader, directory._schema(), checkpoint.acquisition_root_run_id)
    prior_rows = [row for row in run_rows if row["run_id"] != checkpoint.owner_run_id]
    is_settled_stopped = bool(prior_rows) and all(
        row["status"] in {"failed", "canceled", "cancelled"}
        and row["finished_at"] is not None
        and storage._json(row["source_ids"]) == list(checkpoint.source_ids)
        for row in prior_rows
    )
    if not is_settled_stopped:
        return ()
    try:
        return storage._transition_run_ancestors(
            prior_rows, checkpoint.acquisition_root_run_id, checkpoint.retry_of_run_id
        )
    except ValueError, RuntimeError, storage.GenericCandidateError:
        return ()


async def _validated_stopped_locator_binding(connection, policy, raw_binding, dataset_id, endpoint_id, root_run_id):
    binding = storage._binding_json(raw_binding, policy.schema)
    identity_by_field = binding.get("identity") if type(binding) is dict else None
    storage._require(
        type(binding) is dict
        and binding.get("contract") in storage.NAMED_CONTRACTS
        and type(identity_by_field) is dict
        and identity_by_field.get("dataset_id") == dataset_id
        and identity_by_field.get("endpoint_id") == endpoint_id
        and identity_by_field.get("acquisition_root_run_id") == root_run_id,
        "locator_reconcile_contract_invalid",
    )
    storage._validate_binding(binding, identity_by_field, phases=("loading", "prepared"))
    await storage._verify_tables(connection, policy, binding)
    return await _committed_resource_count(connection, policy, binding)


async def _has_marked_stopped_locator_header(directory, dataset_id, endpoint_id, checkpoint, ancestor_run_ids):
    """Transition an interrupted unpublished locator header to failed on the verified parent."""
    async with source_transaction(directory.db):
        publisher = bound_publisher()
        connection, policy = publisher.connection, publisher.policy
        require_storage_schema(publisher, directory._schema())
        header = storage_relation(policy.schema, storage.HEADER)
        previous = await connection.fetchrow(
            f"SELECT endpoint_id,acquisition_root_run_id,import_run_id,status,is_current,resource_count,"
            f"published_at,validated_at,dataset_hash,completion_proof_json,completion_proof_sha256,"
            f"candidate_storage_json FROM {header} WHERE dataset_id=$1 FOR UPDATE",
            dataset_id,
        )
        if (
            previous is None
            or previous["endpoint_id"] != endpoint_id
            or previous["import_run_id"] not in ancestor_run_ids
            or not _is_unpublished_locator_header(dict(previous), checkpoint, ("acquiring", "failed"))
        ):
            return False
        resource_count = await _validated_stopped_locator_binding(
            connection,
            policy,
            previous["candidate_storage_json"],
            dataset_id,
            endpoint_id,
            checkpoint.acquisition_root_run_id,
        )
        updated = await connection.execute(
            f"UPDATE {header} SET status='failed',import_run_id=$2,resource_count=$3 "
            "WHERE dataset_id=$1 AND endpoint_id=$4 AND acquisition_root_run_id=$5 "
            "AND import_run_id=$6 AND status=$7 AND NOT is_current "
            "AND published_at IS NULL AND validated_at IS NULL AND dataset_hash IS NULL "
            "AND completion_proof_json IS NULL AND completion_proof_sha256 IS NULL",
            dataset_id,
            checkpoint.retry_of_run_id,
            resource_count,
            endpoint_id,
            checkpoint.acquisition_root_run_id,
            previous["import_run_id"],
            previous["status"],
        )
        storage._require(updated == "UPDATE 1", "locator_reconcile_header_changed")
        return True


async def reconcile_stopped_locator_candidate(directory, existing_by_field, dataset_id, endpoint_id, checkpoint):
    """Reconcile an interrupted unpublished locator header after proving all prior root runs stopped."""
    if (
        not existing_by_field
        or directory._clean_text(existing_by_field.get("endpoint_id")) != endpoint_id
        or not _is_unpublished_locator_header(existing_by_field, checkpoint, ("acquiring", "failed"))
        or is_failed_locator_capture_retry(existing_by_field, checkpoint)
    ):
        return existing_by_field
    ancestor_run_ids = await _read_failed_locator_ancestors(directory, checkpoint)
    if existing_by_field.get("import_run_id") not in ancestor_run_ids:
        return existing_by_field
    if await _has_marked_stopped_locator_header(directory, dataset_id, endpoint_id, checkpoint, ancestor_run_ids):
        return await directory._endpoint_dataset_state(dataset_id)
    return existing_by_field


def _requires_failed_locator_reclaim(existing_by_field):
    binding = storage._json(existing_by_field.get("candidate_storage_json"))
    return bool(
        (existing_by_field.get("resource_count") or 0) > 0
        or (type(binding) is dict and (binding.get("phase") == "prepared" or (binding.get("ordinal") or 0) > 0))
    )


def allows_initial_nomi_capture(existing_by_field, checkpoint):
    """Recognize the original worker's artifact failure before origin access."""
    metadata = existing_by_field.get("publication_metadata_json")
    error_code = metadata.get("error") if isinstance(metadata, dict) else None
    return (
        retry_locator(checkpoint) is not None
        and empty_capture_retry_matches(existing_by_field, checkpoint, checkpoint.retry_of_run_id, "failed")
        and checkpoint.retry_of_run_id == checkpoint.acquisition_root_run_id
        and isinstance(metadata, dict)
        and (
            is_artifact_tmp_permission_failure(error_code, checkpoint.source_ids[0])
            or (
                checkpoint.source_ids == (united_concordia_dental.SOURCE_ID,)
                and error_code == "ucci_dental_artifact_root_invalid"
            )
        )
    )


def should_repair_empty_orphan(
    directory, existing_by_field, endpoint_id, root_id, checkpoint_id, parent_id, checkpoint
):
    """Refuse an unrelated or finalized candidate before checking its inputs."""
    if existing_by_field and directory._clean_text(existing_by_field.get("endpoint_id")) != endpoint_id:
        raise RuntimeError("provider_directory_endpoint_dataset_identity_collision")
    if existing_by_field and directory._clean_text(existing_by_field.get("acquisition_root_run_id")) != root_id:
        raise RuntimeError("provider_directory_endpoint_dataset_root_mismatch")
    status = directory._clean_text(existing_by_field.get("status"))
    if existing_by_field.get("is_current") is True or status in directory.IMMUTABLE_ENDPOINT_DATASET_STATUSES:
        raise RuntimeError("provider_directory_endpoint_dataset_root_already_finalized")
    if existing_by_field and retry_locator(checkpoint):
        if checkpoint_id is not None or not is_failed_locator_capture_retry(existing_by_field, checkpoint):
            raise RuntimeError("provider_directory_endpoint_dataset_uncheckpointed_candidate_exists")
        return True
    if existing_by_field and checkpoint_id is None:
        if status != directory.ENDPOINT_DATASET_ACQUIRING and not is_failed_capture_retry(
            existing_by_field, checkpoint
        ):
            raise RuntimeError("provider_directory_endpoint_dataset_uncheckpointed_candidate_exists")
        return True
    if parent_id and checkpoint is not None and not existing_by_field:
        raise RuntimeError("provider_directory_endpoint_dataset_retry_candidate_missing")
    return False


def capture_retry_flags(existing_by_field, checkpoint, should_repair):
    """Carry the verified retry mode to the matching acquisition adapter."""
    if not should_repair:
        return {}
    return {
        "require_retained_vsp_capture": is_failed_capture_retry(existing_by_field, checkpoint),
        "allow_initial_nomi_capture": allows_initial_nomi_capture(existing_by_field, checkpoint),
    }


def is_retained_vsp_capture_retry(candidate):
    """Identify a candidate admitted for a retained capture rather than a reset."""
    context = candidate.checkpoint_context
    return bool(candidate.repair_empty_orphan and context and context.require_retained_vsp_capture)


async def orphan_candidate_status(directory, existing_by_field, candidate):
    """Return the expected status and whether the isolated empty proof passed."""
    checkpoint = candidate.checkpoint_context
    if adapter := retry_locator(checkpoint):
        if (
            not is_failed_locator_capture_retry(existing_by_field, checkpoint)
            or allows_initial_nomi_capture(existing_by_field, checkpoint) != checkpoint.allow_initial_nomi_capture
            or candidate.selected_resources != adapter.RESOURCE_TYPES
            or candidate.expected_resources != adapter.RESOURCE_TYPES
        ):
            raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
        storage_proof = (
            storage.has_reclaimable_failed_locator_storage
            if _requires_failed_locator_reclaim(existing_by_field)
            else storage.has_empty_named_root_storage
        )
        if not await storage_proof(directory, candidate, existing_by_field):
            raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
        return directory.ENDPOINT_DATASET_FAILED, True
    if is_retained_vsp_capture_retry(candidate):
        if not is_failed_capture_retry(existing_by_field, checkpoint):
            raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
        return directory.ENDPOINT_DATASET_FAILED, await storage.has_empty_isolated_vsp_storage(
            directory, candidate, existing_by_field
        )
    metadata = existing_by_field.get("publication_metadata_json")
    if isinstance(metadata, dict) and (
        metadata.get("error") == "vsp_prepared_candidate_required" or is_artifact_root_failure(metadata.get("error"))
    ):
        if not is_rearmed_capture_retry(existing_by_field, checkpoint):
            raise RuntimeError("provider_directory_endpoint_dataset_candidate_stale")
        return directory.ENDPOINT_DATASET_ACQUIRING, await storage.has_empty_isolated_vsp_storage(
            directory, candidate, existing_by_field
        )
    run_id = existing_by_field.get("import_run_id")
    if checkpoint and run_id and run_id == checkpoint.retry_of_run_id == checkpoint.acquisition_root_run_id:
        return directory.ENDPOINT_DATASET_ACQUIRING, await storage.has_empty_named_root_storage(
            directory, candidate, existing_by_field
        )
    return directory.ENDPOINT_DATASET_ACQUIRING, False


async def has_verified_empty_orphan(directory, existing_by_field, candidate):
    """Check the orphan's identity and return whether its isolated storage was proved empty."""
    if not candidate.repair_empty_orphan:
        return False
    status, has_empty_isolated_storage = await orphan_candidate_status(directory, existing_by_field, candidate)
    directory._assert_empty_orphan_candidate_identity(existing_by_field, candidate, expected_status=status)
    if (
        has_empty_isolated_storage
        and retry_locator(candidate.checkpoint_context) is not None
        and _requires_failed_locator_reclaim(existing_by_field)
    ):
        await storage.reclaim_failed_locator_storage(directory, candidate)
    return has_empty_isolated_storage


def should_prepare_candidate(directory, candidate, has_empty_isolated_storage):
    """Preserve the storage of finalized candidates and verified retries."""
    return not (
        directory._is_finalized_endpoint_dataset_candidate(candidate)
        or has_empty_isolated_storage
        or is_retained_vsp_capture_retry(candidate)
    )


def assert_empty_orphan_candidate_identity(directory, existing_by_field, candidate, expected_status):
    """Require an empty orphan row to retain its exact acquisition identity."""
    expected_metadata_by_field = directory._empty_orphan_expected_metadata(candidate)
    existing_metadata = existing_by_field.get("publication_metadata_json")
    has_exact_metadata = isinstance(existing_metadata, dict) and all(
        existing_metadata.get(key) == expected_field_value
        for key, expected_field_value in expected_metadata_by_field.items()
    )
    if (
        candidate.reviewed_root_policy is not None
        and not candidate.reviewed_root_policy.is_twin_root_required
        and isinstance(existing_metadata, dict)
        and any(
            field_name in existing_metadata
            for field_name in (
                directory.TWIN_ROOT_VERIFICATION_ROLE_KEY,
                directory.TWIN_ROOT_VERIFICATION_BASELINE_DATASET_KEY,
                directory.TWIN_ROOT_VERIFICATION_METADATA_KEY,
            )
        )
    ):
        has_exact_metadata = False
    if (
        not existing_by_field
        or directory._clean_text(existing_by_field.get("endpoint_id")) != candidate.endpoint_id
        or directory._clean_text(existing_by_field.get("status")) != expected_status
        or not has_exact_metadata
        or directory._dataset_resource_hash_contract(existing_by_field) != candidate.resource_hash_contract
    ):
        raise RuntimeError("provider_directory_endpoint_dataset_orphan_identity_mismatch")


async def mark_source_candidate(directory, candidate, status, metadata):
    """Keep historical no-op/immutability rules without completing or publishing payloads."""
    identity = storage.candidate_identity(directory, candidate)
    async with source_transaction(directory.db):
        publisher = bound_publisher()
        connection, policy = publisher.connection, publisher.policy
        require_storage_schema(publisher, directory._schema())
        header = storage_relation(policy.schema, storage.HEADER)
        previous = await connection.fetchrow(
            f"SELECT endpoint_id,acquisition_root_run_id,status,is_current,publication_metadata_json,"
            f"candidate_storage_json FROM {header} WHERE dataset_id=$1 FOR UPDATE",
            candidate.dataset_id,
        )
        if not _is_mutable_header(previous, identity, directory.IMMUTABLE_ENDPOINT_DATASET_STATUSES):
            return
        binding = storage._json(previous["candidate_storage_json"])
        storage._validate_binding(binding, identity, phases=("loading", "prepared"))
        previous_metadata = storage._json(previous["publication_metadata_json"])
        storage._require(
            type(previous_metadata) is dict
            and all(
                previous_metadata.get(key) == expected_value for key, expected_value in identity["metadata"].items()
            ),
            "acquisition_changed",
        )
        await storage._verify_tables(connection, policy, binding)
        resource_count = await _committed_resource_count(connection, policy, binding)
        updated = await connection.execute(
            f"UPDATE {header} SET status=$2,resource_count=$3,publication_metadata_json=$4::jsonb "
            "WHERE dataset_id=$1 AND endpoint_id=$5 AND acquisition_root_run_id IS NOT DISTINCT FROM $6 "
            "AND status=$7 AND NOT is_current AND candidate_storage_json IS NOT DISTINCT FROM $8::jsonb "
            "AND publication_metadata_json::jsonb IS NOT DISTINCT FROM $9::jsonb",
            candidate.dataset_id,
            status,
            resource_count,
            json.dumps(metadata, sort_keys=True, default=directory._json_default),
            identity["endpoint_id"],
            identity["acquisition_root_run_id"],
            previous["status"],
            storage._encoded(binding),
            storage._encoded(previous_metadata),
        )
        storage._require(updated == "UPDATE 1", "failure_header_compare_failed")


def _is_mutable_header(previous, identity, immutable_statuses):
    return (
        previous is not None
        and previous["endpoint_id"] == identity["endpoint_id"]
        and previous["acquisition_root_run_id"] == identity["acquisition_root_run_id"]
        and previous["is_current"] is False
        and previous["status"] not in immutable_statuses
    )


async def _committed_resource_count(connection, policy, binding):
    """Fold complete keys with the same cutoffs as completion, in one aggregate."""
    tables = binding["tables"]
    if binding["phase"] == "prepared":
        root = "resource_output_aliases" if "resource_output_aliases" in tables else storage.RESOURCE
        table = storage_relation(policy.schema, tables[root]["name"])
        count = await connection.fetchval(
            f"SELECT count(*) FROM {table} WHERE dataset_id=$1 AND resource_type NOT LIKE 'LU:%:pass:%'",
            binding["identity"]["dataset_id"],
        )
    else:
        root = "resource_aliases" if "resource_aliases" in tables else "resource_input"
        table = storage_relation(policy.schema, tables[root]["name"])
        count = await connection.fetchval(
            f'SELECT count(*) FROM (SELECT DISTINCT ON (resource_type COLLATE "C",resource_id COLLATE "C") '
            f"resource_type,resource_id FROM {table} WHERE dataset_id=$1 AND batch_ordinal<= $4 "
            "AND batch_ordinal>greatest($2::bigint,coalesce(($3::jsonb->>resource_type)::bigint,0)) "
            "AND resource_type NOT LIKE 'LU:%:pass:%' "
            'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal DESC,row_ordinal DESC) latest',
            binding["identity"]["dataset_id"],
            binding["resets"].get("*", 0),
            storage._encoded(binding["resets"]),
            binding["ordinal"],
        )
    storage._require(type(count) is int and count >= 0, "failure_resource_count_invalid")
    return count
