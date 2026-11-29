# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Preserve ordinary REST ownership across failed retained-only completion attempts."""

import asyncio
from importlib import import_module
from types import SimpleNamespace

from db.models import ProviderDirectoryAPIEndpoint
from db.plan_release_storage import storage_relation
from process import provider_directory_import_completion as completion
from process.import_completion_policy import validate_completion_request
from process.provider_directory_generic_candidate import GenericCandidateError
from process.provider_directory_generic_source_storage import (
    _conversion_checkpoint_owner,
    _json,
    _require,
    _require_rest_transition_checkpoints,
)


def _checkpoint_candidate(directory, candidate, checkpoints):
    metadata = candidate["identity"]["metadata"]
    bases = {checkpoint["canonical_api_base"] for checkpoint in checkpoints}
    _require(
        len(bases) == 1
        and all(_json(checkpoint.get("source_ids")) == metadata["source_ids"] for checkpoint in checkpoints),
        "transition_checkpoint_changed",
    )
    base = next(iter(bases))
    _require(type(base) is str and directory._canonical_base(base) == base, "transition_checkpoint_changed")
    return SimpleNamespace(
        dataset_id=candidate["identity"]["dataset_id"],
        acquisition_root_run_id=candidate["identity"]["acquisition_root_run_id"],
        source_ids=tuple(metadata["source_ids"]),
        selected_resources=tuple(metadata["selected_resources"]),
        checkpoint_context=SimpleNamespace(canonical_api_base=base),
    )


async def _ordinary_checkpoint_owner(
    connection, directory, candidate, identity, run_evidence, relation, *, allow_canceled_parent=False
):
    parent_id = identity["failed_run_id"]
    observed_ids = set()
    request = None
    allowed_parent_statuses = {"failed", "canceled", "cancelled"} if allow_canceled_parent else {"failed"}
    for _ in range(64):
        _require(
            parent_id in run_evidence["ancestor_run_ids"] and parent_id not in observed_ids,
            "transition_completion_lineage_changed",
        )
        previous_row = await connection.fetchrow(
            "SELECT run_id,retry_of_run_id,status,finished_at,params,metrics FROM "
            + relation
            + " WHERE run_id=$1 AND engine='healthcare-mrf-api' AND importer='provider-directory-fhir' "
            "FOR SHARE NOWAIT",
            parent_id,
        )
        previous, params, metrics = completion._settled_attempt(directory, candidate, previous_row, parent_id)
        observed_ids.add(parent_id)
        if request is None:
            request = validate_completion_request(params.get("import_completion"))
            _require(
                request["candidate_id"] == candidate.dataset_id
                and request["acquisition_root_run_id"] == candidate.acquisition_root_run_id
                and request["retained_counts"].keys() == set(candidate.selected_resources),
                "transition_completion_lineage_changed",
            )
        if "import_completion" not in params:
            _require(previous["status"] in allowed_parent_statuses, "transition_run_changed")
            return parent_id
        _require(not metrics.get("source_candidate_handoffs"), "transition_completion_lineage_changed")
        parent_id = completion._failed_completion_parent(previous, params, metrics, request)
    _require(False, "transition_completion_lineage_changed")


async def checkpoint_owner(
    connection,
    candidate_by_field,
    identity,
    checkpoints,
    run_evidence,
    *,
    allow_canceled_parent=False,
    require_completion_lineage=False,
):
    """Resolve only a differing unanimous ordinary owner through exact no-fetch ancestors."""
    owners = {checkpoint["owner_run_id"] for checkpoint in checkpoints}
    conversion_owner = _conversion_checkpoint_owner(candidate_by_field, checkpoints, identity, run_evidence)
    if not require_completion_lineage:
        if owners == {identity["failed_run_id"]}:
            return identity["failed_run_id"]
        if owners == {conversion_owner}:
            return conversion_owner
    _require(len(owners) == 1 and bool(checkpoints), "transition_checkpoint_changed")
    directory = import_module("process.provider_directory_fhir")
    candidate = _checkpoint_candidate(directory, candidate_by_field, checkpoints)
    catalog_schema = candidate_by_field["storage"]["catalog_schema"]
    base = await connection.fetchval(
        "SELECT canonical_api_base FROM "
        + storage_relation(catalog_schema, ProviderDirectoryAPIEndpoint.__tablename__)
        + " WHERE endpoint_id=$1 FOR SHARE NOWAIT",
        identity["endpoint_id"],
    )
    _require(base == candidate.checkpoint_context.canonical_api_base, "transition_checkpoint_changed")
    try:
        async with asyncio.timeout(10):
            owner = await _ordinary_checkpoint_owner(
                connection,
                directory,
                candidate,
                identity,
                run_evidence,
                storage_relation(catalog_schema, "import_run"),
                allow_canceled_parent=allow_canceled_parent,
            )
    except ValueError as error:
        raise GenericCandidateError(
            "provider_directory_generic_source_transition_completion_lineage_changed"
        ) from error
    allowed_owners = {owner}
    if require_completion_lineage and conversion_owner != identity["failed_run_id"]:
        allowed_owners.add(conversion_owner)
    _require(owners <= allowed_owners, "transition_checkpoint_changed")
    return next(iter(owners))


async def require_rest(connection, candidate_by_field, identity, checkpoints, expected_counts, run_evidence):
    """Check ordinary REST observations using only the proven acquisition owner."""
    owner = await checkpoint_owner(connection, candidate_by_field, identity, checkpoints, run_evidence)
    _require_rest_transition_checkpoints(
        checkpoints, identity, expected_counts, run_evidence["status"], owner_run_id=owner
    )
    return [], []


def is_pre_takeover_postal_owner(header, stored_identity, *, is_empty_vsp_failure, has_changed_header_owner):
    """Recognize an untouched postal header before validating the stopped retry lineage."""
    source_ids = stored_identity["metadata"].get("source_ids")
    return (
        has_changed_header_owner
        and not is_empty_vsp_failure
        and header["status"] in {"acquiring", "failed"}
        and header["import_run_id"] is not None
        and len(source_ids or ()) == 1
        and set(stored_identity["metadata"].get("selected_resources", ()))
        == set(import_module("process.provider_directory_fhir").UHC_SUPPORTED_RESOURCES)
    )


def _verify_pre_takeover_postal_completion(
    directory, runs, ancestor_ids, header_owner_run_id, header_status, *, is_postal_completion_tail
):
    """Allow transition when postal completion retries failed before mutating the parent header."""
    _require(
        header_status in {"acquiring", "failed"}
        and header_owner_run_id is not None
        and header_owner_run_id in ancestor_ids
        and is_postal_completion_tail(directory, runs, ancestor_ids),
        "transition_run_changed",
    )
    run_by_id = {run_record["run_id"]: run_record for run_record in runs}
    cursor_id = runs[0]["run_id"]
    has_reached_owner = False
    while cursor_id is not None and run_by_id[cursor_id].get("has_import_completion") is True:
        current_run = run_by_id[cursor_id]
        if cursor_id == header_owner_run_id:
            has_reached_owner = True
            break
        _require(
            current_run["status"] == "failed"
            and current_run["finished_at"] is not None
            and current_run.get("postal_error_code") in ("import_failed", "import_interrupted"),
            "transition_run_changed",
        )
        cursor_id = current_run.get("retry_of_run_id")
    if cursor_id == header_owner_run_id:
        has_reached_owner = True
    parent_run = run_by_id.get(header_owner_run_id)
    allowed_owner_statuses = {"failed"} if header_status == "failed" else {"failed", "canceled", "cancelled"}
    _require(
        has_reached_owner
        and parent_run is not None
        and parent_run["finished_at"] is not None
        and parent_run["status"] in allowed_owner_statuses,
        "transition_run_changed",
    )


def is_pre_takeover_postal_acquisition(
    directory,
    runs,
    ancestor_ids,
    failed_ancestor_ids,
    header_owner,
    *,
    has_postal_stop_result,
    is_postal_completion_tail,
):
    """Validate pre-takeover postal acquisition or completion retries; return True for acquisition."""
    header_owner_run_id, header_status = header_owner
    leaf = runs[0]
    if leaf.get("has_import_completion") is True:
        _verify_pre_takeover_postal_completion(
            directory,
            runs,
            ancestor_ids,
            header_owner_run_id,
            header_status,
            is_postal_completion_tail=is_postal_completion_tail,
        )
        return False
    endpoint = directory.UHC_PROVIDER_DIRECTORY_BASE
    parent = next((run for run in runs if run["run_id"] == header_owner_run_id), None)
    _require(
        header_status == "acquiring"
        and header_owner_run_id is not None
        and header_owner_run_id == leaf.get("retry_of_run_id")
        and header_owner_run_id in failed_ancestor_ids
        and parent is not None
        and has_postal_stop_result(directory, parent)
        and leaf.get("postal_error_code") in ("import_failed", "import_interrupted")
        and len(runs) == len(ancestor_ids)
        and all(
            run["status"] == "failed"
            and run["finished_at"] is not None
            and run.get("postal_endpoint_scope") == endpoint
            and run.get("postal_reset_disabled") is True
            for run in runs
        ),
        "transition_run_changed",
    )
    return True
