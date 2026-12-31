# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile serving generation adoption and legacy target attestation."""

from __future__ import annotations

import copy
import datetime
import json
import re
from collections.abc import Mapping
from typing import Any

from db.models import ImportRun, db
from process import provider_directory_profile as profile_artifact
from process.importers.provider_directory.capacity.catalog import _require_provider_directory_profile_stage_oid
from process.importers.provider_directory.capacity.serving_state import (
    _provider_directory_profile_adopted_plan_hash,
    _provider_directory_profile_serving_generation_ref,
    _provider_directory_profile_serving_state,
    _provider_directory_profile_source_context_vector,
    _provider_directory_profile_source_vector,
    _provider_directory_profile_source_vector_hash,
    _provider_directory_profile_source_vector_json,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    _ProfileAdoptionCandidate,
    _ProfileAdoptionTargets,
    _ProviderDirectoryProfileServingState,
    _stable_identity_json,
)
from process.provider_directory_profile_selection import (
    PROFILE_SELECTION_ATTESTATION_CONTRACT_ID,
    PROFILE_SELECTION_RESULT_CONTRACT_ID,
    PROFILE_SELECTION_RESULT_METRIC,
    ProviderDirectoryProfileExecution,
    ProviderDirectoryProfileSelectionError,
    profile_selection_result,
    validated_profile_selection_attestation,
)

__all__ = (
    "_INSERT_PROFILE_ADOPTION_SQL",
    "_PROFILE_ADOPTION_ATTESTATION_FIELDS",
    "_adopt_provider_directory_profile_serving_generation",
    "_canonical_profile_adoption_result",
    "_insert_profile_adoption",
    "_locked_profile_adoption_target_oids",
    "_profile_adoption_as_of",
    "_profile_adoption_attestation",
    "_profile_adoption_attested_row_counts",
    "_profile_adoption_candidate",
    "_profile_adoption_candidate_from_legacy",
    "_profile_adoption_candidate_serving_state",
    "_profile_adoption_result_row",
    "_profile_adoption_target_presence",
    "_profile_adoption_targets",
    "_profile_adoption_vectors",
    "_provider_directory_profile_adoption_result",
    "_validate_profile_adoption_serving",
)


_PROFILE_ADOPTION_ATTESTATION_FIELDS = (
    "proof_id",
    "node_id",
    "catalog_digest",
    "selection_fingerprint",
    "authority_revision",
    "profile_schema_version",
    "profile_strategy_version",
    "source_context_digest",
    "profile_input_digest",
    "operation",
    "pairs",
)


def _profile_adoption_attestation(
    adoption_result_by_name: Mapping[str, Any],
) -> Any:
    """Revalidate the selection proof embedded in a terminal result."""
    return monolith_override("validated_profile_selection_attestation", validated_profile_selection_attestation)(
        {
            "contract_id": monolith_override(
                "PROFILE_SELECTION_ATTESTATION_CONTRACT_ID",
                PROFILE_SELECTION_ATTESTATION_CONTRACT_ID,
            ),
            **{
                name: adoption_result_by_name.get(name)
                for name in monolith_override(
                    "_PROFILE_ADOPTION_ATTESTATION_FIELDS", _PROFILE_ADOPTION_ATTESTATION_FIELDS
                )
            },
        }
    )


def _canonical_profile_adoption_result(
    adoption_result_by_name: Mapping[str, Any],
    generation_id: str,
) -> dict[str, Any]:
    """Reconstruct the exact terminal result through its producer."""
    row_counts = adoption_result_by_name.get("row_counts")
    generation = adoption_result_by_name.get("generation")
    if (
        not isinstance(row_counts, Mapping)
        or not isinstance(generation, int)
        or isinstance(generation, bool)
        or generation < 1
    ):
        raise ProviderDirectoryProfileSelectionError("Profile adoption result coordinates are invalid")
    return monolith_override("profile_selection_result", profile_selection_result)(
        ProviderDirectoryProfileExecution(
            attestation=monolith_override("_profile_adoption_attestation", _profile_adoption_attestation)(
                adoption_result_by_name
            ),
            generation=generation,
        ),
        profile_generation_id=generation_id,
        profile_as_of=adoption_result_by_name.get("profile_as_of"),
        profile_rows=row_counts.get("profile_rows"),
        profile_source_evidence_rows=row_counts.get("profile_source_evidence_rows"),
    )


def _provider_directory_profile_adoption_result(
    raw_result: Any,
    *,
    generation_id: str,
) -> dict[str, Any]:
    """Validate one canonical producer result for legacy adoption."""
    if isinstance(raw_result, str):
        raw_result = monolith_override("json", json).loads(raw_result)
    if not isinstance(raw_result, Mapping):
        raise RuntimeError("provider_directory_profile_serving_adoption_missing")
    adoption_result_by_name = dict(raw_result)
    try:
        canonical_result_by_field = monolith_override(
            "_canonical_profile_adoption_result", _canonical_profile_adoption_result
        )(
            adoption_result_by_name,
            generation_id,
        )
    except (ProviderDirectoryProfileSelectionError, TypeError) as exc:
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid") from exc
    if (
        adoption_result_by_name.get("contract_id")
        != monolith_override("PROFILE_SELECTION_RESULT_CONTRACT_ID", PROFILE_SELECTION_RESULT_CONTRACT_ID)
        or adoption_result_by_name != canonical_result_by_field
        or adoption_result_by_name.get("status") != "published"
        or adoption_result_by_name.get("operation") != "publish"
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid")
    return adoption_result_by_name


async def _locked_profile_adoption_target_oids(
    schema: str,
    profile_ref: str,
    evidence_ref: str,
) -> tuple[int, int]:
    """Lock named targets, returning transient numeric measurement operands."""
    await monolith_override("db", db).status(f"LOCK TABLE {profile_ref}, {evidence_ref} IN ACCESS SHARE MODE NOWAIT;")
    return (
        await monolith_override(
            "_require_provider_directory_profile_stage_oid", _require_provider_directory_profile_stage_oid
        )(schema, monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE),
        await monolith_override(
            "_require_provider_directory_profile_stage_oid", _require_provider_directory_profile_stage_oid
        )(schema, monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE),
    )


async def _profile_adoption_target_presence(
    profile_ref: str,
    evidence_ref: str,
    generation_id: str,
) -> Mapping[str, Any]:
    """Return bounded current-target and generation witnesses."""
    presence_row = await monolith_override("db", db).first(
        f"""
        SELECT EXISTS (
                   SELECT 1 FROM {profile_ref} LIMIT 1
               ) AS has_profile_rows,
               EXISTS (
                   SELECT 1 FROM {profile_ref}
                    WHERE generation_id = :generation_id
                    LIMIT 1
               ) AS has_profile_generation,
               EXISTS (
                   SELECT 1 FROM {evidence_ref} LIMIT 1
               ) AS has_evidence_rows;
        """,
        generation_id=generation_id,
    )
    return monolith_attr("_pagination_checkpoint_row_mapping")(presence_row)


async def _profile_adoption_targets(
    schema: str,
    *,
    generation_id: str,
    profile_rows: int,
    evidence_rows: int,
) -> _ProfileAdoptionTargets:
    """Lock and bind exact serving targets to terminal publication lineage."""
    profile_ref = monolith_attr("_unscoped_qt")(
        schema, monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE
    )
    evidence_ref = monolith_attr("_unscoped_qt")(
        schema,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    )
    await monolith_override("_locked_profile_adoption_target_oids", _locked_profile_adoption_target_oids)(
        schema,
        profile_ref,
        evidence_ref,
    )
    presence_by_name = await monolith_override("_profile_adoption_target_presence", _profile_adoption_target_presence)(
        profile_ref,
        evidence_ref,
        generation_id,
    )
    has_expected_profile_rows = profile_rows > 0
    has_expected_evidence_rows = evidence_rows > 0
    if (
        bool(presence_by_name.get("has_profile_rows")) != has_expected_profile_rows
        or bool(presence_by_name.get("has_profile_generation")) != has_expected_profile_rows
        or bool(presence_by_name.get("has_evidence_rows")) != has_expected_evidence_rows
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_target_invalid")
    return _ProfileAdoptionTargets(
        profile_ref=profile_ref,
        evidence_ref=evidence_ref,
        targets=monolith_attr("_provider_directory_profile_target_coordinates")(schema),
        generation_id=generation_id,
    )


async def _profile_adoption_result_row(
    schema: str,
) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """Load and validate the newest terminal publication result."""
    import_run_table = monolith_override("ImportRun", ImportRun).__tablename__
    result_row = await monolith_override("db", db).first(
        f"""
        SELECT metrics::jsonb -> :result_key AS selection_result,
               started_at, finished_at
          FROM {monolith_attr("_unscoped_qt")(schema, import_run_table)}
         WHERE importer = 'provider-directory-fhir'
           AND status = 'succeeded'
           AND metrics::jsonb -> :result_key IS NOT NULL
         ORDER BY finished_at DESC NULLS LAST, run_id DESC
         LIMIT 1;
        """,
        result_key=monolith_override("PROFILE_SELECTION_RESULT_METRIC", PROFILE_SELECTION_RESULT_METRIC),
    )
    if result_row is None:
        raise RuntimeError("provider_directory_profile_serving_adoption_missing")
    result_map = monolith_attr("_pagination_checkpoint_row_mapping")(result_row)
    raw_selection_result = result_map.get("selection_result")
    if isinstance(raw_selection_result, str):
        raw_selection_result = monolith_override("json", json).loads(raw_selection_result)
    generation_id = (
        monolith_attr("_clean_text")(raw_selection_result.get("profile_generation_id"))
        if isinstance(raw_selection_result, Mapping)
        else None
    )
    if (
        generation_id is None
        or monolith_override("re", re).fullmatch(r"pdprofile_[0-9a-f]{32}", generation_id) is None
        or result_map.get("finished_at") is None
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid")
    selection_result = monolith_override(
        "_provider_directory_profile_adoption_result", _provider_directory_profile_adoption_result
    )(
        raw_selection_result,
        generation_id=generation_id,
    )
    return result_map, selection_result


async def _profile_adoption_vectors(
    schema: str,
    selection_result: Mapping[str, Any],
) -> tuple[
    tuple[tuple[str, str], ...],
    tuple[tuple[str, str], ...],
]:
    """Resolve exact source and source-context vectors for adoption."""
    source_vector = monolith_override(
        "_provider_directory_profile_source_vector", _provider_directory_profile_source_vector
    )(
        (
            str(pair_map.get("source_id") or ""),
            str(pair_map.get("dataset_id") or ""),
        )
        for pair_map in selection_result["pairs"]
        if isinstance(pair_map, Mapping)
    )
    if len(source_vector) != len(selection_result["pairs"]):
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid")
    source_context_digest = monolith_attr("_clean_text")(selection_result.get("source_context_digest"))
    if (
        source_context_digest is None
        or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", source_context_digest) is None
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid")
    (
        _selected_source_ids,
        _retained_source_ids,
        source_contexts,
    ) = await monolith_attr("_provider_directory_profile_scope_source_ids")(
        schema,
        {source_id for source_id, _dataset_id in source_vector},
        expected_source_context_digest=source_context_digest,
    )
    source_context_vector = monolith_override(
        "_provider_directory_profile_source_context_vector", _provider_directory_profile_source_context_vector
    )(source_contexts)
    return source_vector, source_context_vector


def _profile_adoption_as_of(
    selection_result: Mapping[str, Any],
) -> str:
    """Return the canonical terminal publication as-of date."""
    profile_as_of = monolith_attr("_clean_text")(selection_result.get("profile_as_of"))
    try:
        if profile_as_of is None:
            raise ValueError
        parsed_profile_as_of = monolith_override("datetime", datetime).date.fromisoformat(profile_as_of)
        if parsed_profile_as_of.isoformat() != profile_as_of:
            raise ValueError
    except ValueError as exc:
        raise RuntimeError("provider_directory_profile_serving_adoption_as_of_ambiguous") from exc
    return profile_as_of


def _profile_adoption_attested_row_counts(
    selection_result: Mapping[str, Any],
) -> tuple[int, int]:
    """Return canonical row counts from the terminal selection result."""
    row_counts = selection_result["row_counts"]
    profile_row_count = row_counts.get("profile_rows")
    evidence_row_count = row_counts.get("profile_source_evidence_rows")
    if (
        not isinstance(profile_row_count, int)
        or isinstance(profile_row_count, bool)
        or profile_row_count < 0
        or not isinstance(evidence_row_count, int)
        or isinstance(evidence_row_count, bool)
        or evidence_row_count < 0
        or int(selection_result.get("generation") or 0) < 1
        or monolith_attr("_clean_text")(selection_result.get("proof_id")) is None
        or int(selection_result.get("authority_revision") or 0) < 1
        or int(selection_result.get("profile_schema_version") or 0) < 1
        or monolith_attr("_clean_text")(selection_result.get("profile_strategy_version")) is None
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_invalid")
    return int(profile_row_count), int(evidence_row_count)


def _profile_adoption_candidate(
    adoption_targets: _ProfileAdoptionTargets,
    result_map: Mapping[str, Any],
    selection_result: Mapping[str, Any],
    source_vector: tuple[tuple[str, str], ...],
    source_context_vector: tuple[tuple[str, str], ...],
    profile_as_of: str,
    row_counts: tuple[int, int],
) -> _ProfileAdoptionCandidate:
    """Return the complete legacy serving-generation adoption candidate."""
    return _ProfileAdoptionCandidate(
        generation_id=adoption_targets.generation_id,
        selection_result=selection_result,
        source_vector=source_vector,
        source_context_vector=source_context_vector,
        profile_as_of=profile_as_of,
        targets=monolith_override("copy", copy).deepcopy(adoption_targets.targets),
        profile_rows=row_counts[0],
        evidence_rows=row_counts[1],
        published_at=result_map["finished_at"],
        executable_plan_hash=(
            monolith_override(
                "_provider_directory_profile_adopted_plan_hash", _provider_directory_profile_adopted_plan_hash
            )(selection_result)
        ),
    )


def _profile_adoption_candidate_serving_state(
    candidate: _ProfileAdoptionCandidate,
) -> _ProviderDirectoryProfileServingState:
    """Project the exact row an atomic legacy adoption would insert."""

    selection_result = candidate.selection_result
    return _ProviderDirectoryProfileServingState(
        status="published",
        operation="publish",
        control_generation=int(selection_result["generation"]),
        generation_id=candidate.generation_id,
        selection_proof_id=str(selection_result["proof_id"]),
        authority_revision=int(selection_result["authority_revision"]),
        profile_schema_version=int(selection_result["profile_schema_version"]),
        profile_strategy_version=str(selection_result["profile_strategy_version"]),
        source_vector=candidate.source_vector,
        source_vector_hash=(
            monolith_override(
                "_provider_directory_profile_source_vector_hash", _provider_directory_profile_source_vector_hash
            )(candidate.source_vector)
        ),
        source_context_vector=candidate.source_context_vector,
        source_context_vector_hash=(
            monolith_attr("_provider_directory_profile_source_context_vector_hash")(candidate.source_context_vector)
        ),
        executable_plan_hash=candidate.executable_plan_hash,
        capacity_geometry_status="legacy_unavailable",
        capacity_geometry_hash=None,
        capacity_geometry_json=None,
        cutover_forecast_hash=None,
        targets=monolith_override("copy", copy).deepcopy(candidate.targets),
        evidence_rows=candidate.evidence_rows,
        profile_rows=candidate.profile_rows,
        profile_as_of=candidate.profile_as_of,
        published_at=str(candidate.published_at),
    )


async def _profile_adoption_candidate_from_legacy(
    schema: str,
) -> _ProfileAdoptionCandidate:
    """Resolve the one successful legacy serving state without inserting it."""

    result_map, selection_result = await monolith_override(
        "_profile_adoption_result_row", _profile_adoption_result_row
    )(schema)
    row_counts = monolith_override("_profile_adoption_attested_row_counts", _profile_adoption_attested_row_counts)(
        selection_result
    )
    generation_id = str(selection_result["profile_generation_id"])
    adoption_targets = await monolith_override("_profile_adoption_targets", _profile_adoption_targets)(
        schema,
        generation_id=generation_id,
        profile_rows=row_counts[0],
        evidence_rows=row_counts[1],
    )
    source_vector, source_context_vector = await monolith_override(
        "_profile_adoption_vectors", _profile_adoption_vectors
    )(
        schema,
        selection_result,
    )
    return monolith_override("_profile_adoption_candidate", _profile_adoption_candidate)(
        adoption_targets,
        result_map,
        selection_result,
        source_vector,
        source_context_vector,
        monolith_override("_profile_adoption_as_of", _profile_adoption_as_of)(selection_result),
        row_counts,
    )


_INSERT_PROFILE_ADOPTION_SQL = """
        INSERT INTO __SERVING_GENERATION__ (
            singleton_key, status, operation, control_generation,
            generation_id, selection_proof_id,
            authority_revision, profile_schema_version,
            profile_strategy_version, source_vector_hash,
            source_vector_json, source_context_vector_hash,
            source_context_vector_json, executable_plan_hash,
            capacity_geometry_status, capacity_geometry_hash,
            capacity_geometry_json,
            targets_json,
            evidence_rows, profile_rows, profile_as_of, published_at,
            created_at, updated_at
        ) VALUES (
            'global', 'published', :operation, :control_generation,
            :generation_id, :selection_proof_id,
            :authority_revision, :profile_schema_version,
            :profile_strategy_version, :source_vector_hash,
            CAST(:source_vector_json AS jsonb),
            :source_context_vector_hash,
            CAST(:source_context_vector_json AS jsonb),
            :executable_plan_hash,
            'legacy_unavailable', NULL, NULL,
            CAST(:targets_json AS jsonb),
            :evidence_rows, :profile_rows, :profile_as_of, :published_at,
            now(), now()
        )
        ON CONFLICT (singleton_key) DO NOTHING;
        """


async def _insert_profile_adoption(
    schema: str,
    candidate: _ProfileAdoptionCandidate,
) -> None:
    """Insert one legacy-unavailable serving generation if absent."""
    selection_result = candidate.selection_result
    await monolith_override("db", db).status(
        monolith_override("_INSERT_PROFILE_ADOPTION_SQL", _INSERT_PROFILE_ADOPTION_SQL).replace(
            "__SERVING_GENERATION__",
            monolith_override(
                "_provider_directory_profile_serving_generation_ref", _provider_directory_profile_serving_generation_ref
            )(schema),
        ),
        generation_id=candidate.generation_id,
        operation=selection_result["operation"],
        control_generation=int(selection_result["generation"]),
        selection_proof_id=selection_result["proof_id"],
        authority_revision=int(selection_result["authority_revision"]),
        profile_schema_version=int(selection_result["profile_schema_version"]),
        profile_strategy_version=selection_result["profile_strategy_version"],
        source_vector_hash=(
            monolith_override(
                "_provider_directory_profile_source_vector_hash", _provider_directory_profile_source_vector_hash
            )(candidate.source_vector)
        ),
        source_vector_json=monolith_override("json", json).dumps(
            monolith_override(
                "_provider_directory_profile_source_vector_json", _provider_directory_profile_source_vector_json
            )(candidate.source_vector)
        ),
        source_context_vector_hash=(
            monolith_attr("_provider_directory_profile_source_context_vector_hash")(candidate.source_context_vector)
        ),
        source_context_vector_json=monolith_override("json", json).dumps(
            monolith_attr("_provider_directory_profile_source_context_vector_json")(candidate.source_context_vector)
        ),
        executable_plan_hash=candidate.executable_plan_hash,
        targets_json=monolith_override("_stable_identity_json", _stable_identity_json)(candidate.targets),
        evidence_rows=candidate.evidence_rows,
        profile_rows=candidate.profile_rows,
        profile_as_of=candidate.profile_as_of,
        published_at=candidate.published_at,
    )


def _validate_profile_adoption_serving(
    serving_state: _ProviderDirectoryProfileServingState | None,
    candidate: _ProfileAdoptionCandidate,
) -> _ProviderDirectoryProfileServingState:
    """Require an inserted or incumbent serving row to match adoption."""
    selection_result = candidate.selection_result
    if (
        serving_state is None
        or serving_state.status != "published"
        or serving_state.operation != "publish"
        or serving_state.control_generation != int(selection_result["generation"])
        or serving_state.generation_id != candidate.generation_id
        or serving_state.selection_proof_id != selection_result["proof_id"]
        or serving_state.authority_revision != int(selection_result["authority_revision"])
        or serving_state.profile_schema_version != int(selection_result["profile_schema_version"])
        or serving_state.profile_strategy_version != selection_result["profile_strategy_version"]
        or serving_state.source_vector != candidate.source_vector
        or serving_state.source_context_vector != candidate.source_context_vector
        or serving_state.executable_plan_hash != candidate.executable_plan_hash
        or serving_state.capacity_geometry_status != "legacy_unavailable"
        or serving_state.capacity_geometry_hash is not None
        or serving_state.capacity_geometry_json is not None
        or serving_state.targets != candidate.targets
        or serving_state.evidence_rows != candidate.evidence_rows
        or serving_state.profile_rows != candidate.profile_rows
        or serving_state.profile_as_of != candidate.profile_as_of
    ):
        raise RuntimeError("provider_directory_profile_serving_adoption_conflict")
    return serving_state


async def _adopt_provider_directory_profile_serving_generation(
    schema: str,
) -> _ProviderDirectoryProfileServingState:
    """Adopt the exact last successful full-swap result without scanning it."""
    candidate = await monolith_override(
        "_profile_adoption_candidate_from_legacy", _profile_adoption_candidate_from_legacy
    )(schema)
    monolith_override("_validate_profile_adoption_serving", _validate_profile_adoption_serving)(
        monolith_override("_profile_adoption_candidate_serving_state", _profile_adoption_candidate_serving_state)(
            candidate
        ),
        candidate,
    )
    await monolith_override("_insert_profile_adoption", _insert_profile_adoption)(schema, candidate)
    serving_state = await monolith_override(
        "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
    )(
        schema,
        for_update=True,
    )
    return monolith_override("_validate_profile_adoption_serving", _validate_profile_adoption_serving)(
        serving_state,
        candidate,
    )
