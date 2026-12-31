# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile batch window sizing, SQL contract hashes, and plan builders."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from typing import Any

from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_batch_geometry as profile_batch_geometry
from process import provider_directory_profile_compact_inventory as profile_compact_inventory
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    _identity_hash,
    _ProviderDirectoryProfileBatchExecution,
    _ProviderDirectoryProfileBatchPlan,
    _ProviderDirectoryProfileBatchPlanOptions,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileCompactBatch,
    _ProviderDirectoryProfileEvidenceBatch,
)

__all__ = (
    "_PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME",
    "_PROFILE_COMPACT_PROGRESS_PHASE",
    "_PROFILE_EVIDENCE_PROGRESS_PHASE",
    "_PROFILE_PARENT_PROGRESS_DONE",
    "_PROFILE_PARENT_PROGRESS_TOTAL",
    "_PROFILE_ROLE_RESOURCE_BUCKET_SCHEME",
    "_PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE",
    "_PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES",
    "_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES",
    "_is_profile_copy_batch_required",
    "_mark_provider_directory_profile_batch_progress",
    "_profile_batch_detail_by_name",
    "_profile_batch_execution",
    "_profile_batch_plan_payload",
    "_profile_batch_plan_result",
    "_profile_batch_window_sizes",
    "_profile_compact_sql_contracts",
    "_profile_evidence_sql_contracts",
    "_provider_directory_profile_batch_plan",
    "_provider_directory_profile_build_id",
    "_provider_directory_profile_build_plan",
    "_provider_directory_profile_compact_batches",
    "_provider_directory_profile_compact_plan",
    "_provider_directory_profile_compact_window_size",
    "_provider_directory_profile_evidence_batches",
    "_provider_directory_profile_evidence_plan",
    "_provider_directory_profile_evidence_window_size",
    "_provider_directory_profile_npi_ranges",
    "_provider_directory_profile_overall_pct",
    "_provider_directory_profile_plan_waves",
    "_provider_directory_profile_sql_contract_hashes",
    "_provider_directory_profile_window_size",
    "_validate_profile_batch_plan_options",
    "_validate_provider_directory_profile_batch_scope",
)


_PROFILE_EVIDENCE_PROGRESS_PHASE = "provider-directory profile evidence batches"

_PROFILE_COMPACT_PROGRESS_PHASE = "provider-directory profile compact NPI batches"

_PROFILE_PARENT_PROGRESS_DONE = 4

_PROFILE_PARENT_PROGRESS_TOTAL = 7

_PROFILE_ROLE_RESOURCE_BUCKET_SCHEME = "hashtextextended-role-resource-id-seed0-positive-mod-v1"

_PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME = "hashtextextended-affiliation-resource-id-seed0-positive-mod-v1"

_PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE = {
    "affiliation": (_PROFILE_ROLE_RESOURCE_BUCKET_SCHEME,),
    "organization": (
        _PROFILE_ROLE_RESOURCE_BUCKET_SCHEME,
        _PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME,
    ),
    "plan_membership": (_PROFILE_AFFILIATION_RESOURCE_BUCKET_SCHEME,),
}

_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES = tuple(_PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE)

_PROVIDER_DIRECTORY_PROFILE_DELTA_COMPATIBLE_STRATEGIES = frozenset(
    {
        "source-fact-role32-npi5m-v1",
        "source-fact-role32-org32-npi5m-v3",
        "source-fact-role32-org32-membership32-npi5m-v4",
        "source-fact-role32-org32-member32-dataset-pract-auth-npi5m-v5",
        profile_artifact.PROFILE_BUILD_STRATEGY_VERSION,
    }
)


def _provider_directory_profile_window_size(
    setting_label: str,
    default_value: int,
    *,
    override: int | None = None,
) -> int:
    is_explicitly_configured = override is not None
    requested_workers = default_value if override is None else override
    if requested_workers < 1:
        raise RuntimeError("provider_directory_positive_config_invalid:" + setting_label)
    admitted_workers = min(
        monolith_attr("MAX_PROVIDER_DIRECTORY_PROFILE_WINDOW_SIZE"),
        monolith_attr("_provider_directory_database_pool_capacity")() - 4,
    )
    if admitted_workers < 1 or (is_explicitly_configured and requested_workers > admitted_workers):
        raise RuntimeError("provider_directory_profile_worker_capacity_exceeded:" + setting_label)
    return min(requested_workers, admitted_workers)


def _provider_directory_profile_evidence_window_size() -> int:
    return monolith_override("_provider_directory_profile_window_size", _provider_directory_profile_window_size)(
        "profile_evidence_workers",
        monolith_attr("DEFAULT_PROVIDER_DIRECTORY_PROFILE_EVIDENCE_WINDOW_SIZE"),
        override=monolith_attr("PROFILE_EVIDENCE_WORKERS_OVERRIDE"),
    )


def _provider_directory_profile_compact_window_size() -> int:
    return monolith_override("_provider_directory_profile_window_size", _provider_directory_profile_window_size)(
        "profile_compact_workers",
        monolith_attr("DEFAULT_PROVIDER_DIRECTORY_PROFILE_COMPACT_WINDOW_SIZE"),
        override=monolith_attr("PROFILE_COMPACT_WORKERS_OVERRIDE"),
    )


def _profile_batch_detail_by_name(
    batch: (_ProviderDirectoryProfileEvidenceBatch | _ProviderDirectoryProfileCompactBatch | None),
) -> dict[str, Any]:
    if isinstance(batch, _ProviderDirectoryProfileEvidenceBatch):
        bucket_schemes = monolith_override(
            "_PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE",
            _PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE,
        ).get(
            str(batch.fact_type or ""),
            (),
        )
        return {
            "batch_kind": batch.kind,
            "source_id": batch.source_id,
            "fact_type": batch.fact_type,
            "role_bucket": batch.role_bucket,
            "role_bucket_count": batch.role_bucket_count,
            "resource_bucket": batch.role_bucket,
            "resource_bucket_count": batch.role_bucket_count,
            "bucket_schemes": list(bucket_schemes),
        }
    if isinstance(batch, _ProviderDirectoryProfileCompactBatch):
        return {
            "batch_kind": batch.kind,
            "npi_start": batch.npi_start,
            "npi_end": batch.npi_end,
        }
    return {}


def _provider_directory_profile_build_id(
    build: _ProviderDirectoryProfileBuild,
) -> str:
    return build.build_id or build.generation_id


def _provider_directory_profile_overall_pct(
    build: _ProviderDirectoryProfileBuild,
    *,
    phase: str,
    completed_batches: int,
    total_batches: int,
) -> float:
    """Map nested profile batches into publishing-artifact step four."""

    if build.batch_plan is not None:
        evidence_total = len(build.batch_plan.evidence_batches)
        profile_total = len(build.batch_plan.compact_batches)
    else:
        evidence_total = total_batches
        profile_total = total_batches
    combined_total = max(evidence_total + profile_total, 1)
    if phase == "evidence":
        combined_done = min(completed_batches, evidence_total)
    elif phase == "profile":
        combined_done = evidence_total + min(
            completed_batches,
            profile_total,
        )
    else:
        raise ValueError(f"unsupported profile progress phase: {phase}")
    nested_fraction = combined_done / combined_total
    overall_done = monolith_override("_PROFILE_PARENT_PROGRESS_DONE", _PROFILE_PARENT_PROGRESS_DONE) + nested_fraction
    return round(
        (overall_done / monolith_override("_PROFILE_PARENT_PROGRESS_TOTAL", _PROFILE_PARENT_PROGRESS_TOTAL)) * 100,
        2,
    )


async def _mark_provider_directory_profile_batch_progress(
    build: _ProviderDirectoryProfileBuild,
    *,
    phase: str,
    completed_batches: int,
    total_batches: int,
    resumed_from_batch: int,
    batch: (_ProviderDirectoryProfileEvidenceBatch | _ProviderDirectoryProfileCompactBatch | None) = None,
) -> None:
    """Project one checkpoint boundary through the existing run status path."""

    phase_labels_by_name = {
        "evidence": monolith_override("_PROFILE_EVIDENCE_PROGRESS_PHASE", _PROFILE_EVIDENCE_PROGRESS_PHASE),
        "profile": monolith_override("_PROFILE_COMPACT_PROGRESS_PHASE", _PROFILE_COMPACT_PROGRESS_PHASE),
    }
    phase_label = phase_labels_by_name.get(phase)
    if phase_label is None:
        raise ValueError(f"unsupported profile progress phase: {phase}")
    details_by_name: dict[str, Any] = {
        "_progress_unit": "batches",
        "profile_build_id": monolith_override(
            "_provider_directory_profile_build_id", _provider_directory_profile_build_id
        )(build),
        "profile_generation_id": build.generation_id,
        "profile_batch_phase": phase,
        "completed_batches": completed_batches,
        "total_batches": total_batches,
        "resumed_from_batch": resumed_from_batch,
        "stage_pct": round(
            (completed_batches / max(total_batches, 1)) * 100,
            2,
        ),
        "overall_parent_done": monolith_override("_PROFILE_PARENT_PROGRESS_DONE", _PROFILE_PARENT_PROGRESS_DONE),
        "overall_parent_total": monolith_override("_PROFILE_PARENT_PROGRESS_TOTAL", _PROFILE_PARENT_PROGRESS_TOTAL),
    }
    details_by_name.update(monolith_override("_profile_batch_detail_by_name", _profile_batch_detail_by_name)(batch))
    await monolith_attr("_mark_provider_directory_progress")(
        build.owner_run_id,
        phase=phase_label,
        details=monolith_attr("_provider_directory_progress_details")(
            details_by_name, stage_ordinal=monolith_attr("PROVIDER_DIRECTORY_PROGRESS_STAGE_PUBLISH")
        ),
        done=completed_batches,
        total=total_batches,
        overall_pct=monolith_override(
            "_provider_directory_profile_overall_pct", _provider_directory_profile_overall_pct
        )(
            build,
            phase=phase,
            completed_batches=completed_batches,
            total_batches=total_batches,
        ),
        message=(f"{phase_label}; {completed_batches} of {total_batches} complete"),
    )


def _provider_directory_profile_evidence_batches(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
) -> tuple[_ProviderDirectoryProfileEvidenceBatch, ...]:
    return monolith_override("_provider_directory_profile_build_plan", _provider_directory_profile_build_plan)(
        build,
        has_existing_artifacts=has_existing_artifacts,
    ).evidence_batches


def _provider_directory_profile_compact_batches(
    *,
    source_ids: Iterable[str],
    retained_source_ids: Iterable[str],
    dataset_ids: Iterable[str],
    has_existing_artifacts: bool,
    npi_batch_size: int,
) -> tuple[_ProviderDirectoryProfileCompactBatch, ...]:
    return monolith_override("_provider_directory_profile_batch_plan", _provider_directory_profile_batch_plan)(
        source_ids,
        retained_source_ids,
        dataset_ids,
        has_existing_artifacts=has_existing_artifacts,
        npi_batch_size=npi_batch_size,
    ).compact_batches


def _provider_directory_profile_npi_ranges(
    npi_batch_size: int,
) -> tuple[tuple[int, int], ...]:
    if npi_batch_size < 1:
        raise ValueError("profile NPI batch size must be positive")
    if npi_batch_size < monolith_override("profile_artifact", profile_artifact).PROFILE_NPI_BATCH_SIZE:
        raise ValueError("profile NPI batch size is below the bounded minimum")
    return tuple(
        (
            npi_start,
            min(npi_start + npi_batch_size, monolith_override("profile_artifact", profile_artifact).NPI_MAX + 1),
        )
        for npi_start in range(
            monolith_override("profile_artifact", profile_artifact).NPI_MIN,
            monolith_override("profile_artifact", profile_artifact).NPI_MAX + 1,
            npi_batch_size,
        )
    )


def _is_profile_copy_batch_required(
    *,
    source_ids: Iterable[str],
    retained_source_ids: Iterable[str],
    has_existing_artifacts: bool,
) -> bool:
    return has_existing_artifacts and bool(set(retained_source_ids) - set(source_ids))


def _provider_directory_profile_evidence_plan(
    source_ids: tuple[str, ...],
    dataset_ids: tuple[str, ...],
    *,
    include_copy_batch: bool,
) -> tuple[_ProviderDirectoryProfileEvidenceBatch, ...]:
    batches: list[_ProviderDirectoryProfileEvidenceBatch] = []
    if include_copy_batch:
        batches.append(_ProviderDirectoryProfileEvidenceBatch(kind="copy"))
    for source_id, dataset_id in zip(source_ids, dataset_ids, strict=True):
        for fact_type in monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_FACT_TYPES:
            role_bucket_count = (
                monolith_override("profile_artifact", profile_artifact).PROFILE_AFFILIATION_ROLE_BUCKETS
                if fact_type
                in monolith_override(
                    "_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES",
                    _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES,
                )
                else 1
            )
            batches.extend(
                _ProviderDirectoryProfileEvidenceBatch(
                    kind="fact",
                    source_id=source_id,
                    dataset_id=dataset_id,
                    fact_type=fact_type,
                    role_bucket_count=role_bucket_count,
                    role_bucket=role_bucket,
                )
                for role_bucket in range(role_bucket_count)
            )
    return tuple(batches)


def _provider_directory_profile_compact_plan(
    npi_batch_size: int,
    *,
    include_copy_batch: bool,
    compact_ranges: tuple[tuple[int, int], ...] | None = None,
) -> tuple[_ProviderDirectoryProfileCompactBatch, ...]:
    return monolith_override("profile_batch_geometry", profile_batch_geometry).compact_plan(
        monolith_module(), npi_batch_size, include_copy_batch=include_copy_batch, compact_ranges=compact_ranges
    )


def _provider_directory_profile_plan_waves(
    batches: tuple[_ProviderDirectoryProfileEvidenceBatch | _ProviderDirectoryProfileCompactBatch, ...],
    *,
    window_size: int,
    source_bounded: bool,
) -> tuple[tuple[int, int], ...]:
    return monolith_override("profile_batch_geometry", profile_batch_geometry).plan_waves(
        monolith_module(), batches, window_size=window_size, source_bounded=source_bounded
    )


def _profile_evidence_sql_contracts() -> dict[str, str]:
    """Return evidence insert and count SQL for every frozen fact type."""
    evidence_refs_by_name = {
        "target_ref": "profile_delta_target",
        "source_ref": "profile_source",
        "practitioner_ref": "profile_practitioner",
        "role_ref": "profile_role",
        "organization_ref": "profile_organization",
        "affiliation_ref": "profile_affiliation",
        "affiliation_organization_ref": "profile_affiliation_edge",
        "service_ref": "profile_service",
        "endpoint_ref": "profile_endpoint",
    }
    evidence_sql_by_name = {
        "evidence_" + fact_type: (
            monolith_attr("_PROFILE_EVIDENCE_INSERT_SQL_CONTRACT")(
                **evidence_refs_by_name,
                fact_type=fact_type,
                role_bucket_count=(
                    monolith_override("profile_artifact", profile_artifact).PROFILE_AFFILIATION_ROLE_BUCKETS
                    if fact_type
                    in monolith_override(
                        "_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES",
                        _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES,
                    )
                    else 1
                ),
                role_bucket=0,
            )
        )
        for fact_type in monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_FACT_TYPES
    }
    evidence_sql_by_name.update(
        {
            "evidence_count_" + fact_type: (
                monolith_attr("_PROFILE_EVIDENCE_COUNT_SQL_CONTRACT")(
                    **evidence_refs_by_name,
                    fact_type=fact_type,
                    role_bucket_count=(
                        monolith_override("profile_artifact", profile_artifact).PROFILE_AFFILIATION_ROLE_BUCKETS
                        if fact_type
                        in monolith_override(
                            "_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES",
                            _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES,
                        )
                        else 1
                    ),
                    role_bucket=0,
                )
            )
            for fact_type in monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_FACT_TYPES
        }
    )
    return evidence_sql_by_name


def _profile_compact_sql_contracts() -> dict[str, str]:
    """Return compact, copy, and affected-NPI SQL identity inputs."""
    return {
        "compact_delta": monolith_attr("_PROFILE_INSERT_SQL_CONTRACT")(
            evidence_ref="profile_combined_evidence",
            target_ref="profile_delta",
            old_evidence_ref="profile_evidence",
            rebuild_all=False,
            npi_start=monolith_override("profile_artifact", profile_artifact).NPI_MIN,
            npi_end=(
                monolith_override("profile_artifact", profile_artifact).NPI_MIN
                + monolith_override("profile_artifact", profile_artifact).PROFILE_NPI_BATCH_SIZE
            ),
        ),
        "compact_source_delta": monolith_attr("_PROFILE_DELTA_INSERT_SQL_CONTRACT")(
            current_evidence_ref="profile_evidence",
            delta_evidence_ref="profile_delta_evidence",
            affected_npi_ref="profile_affected_npi",
            target_ref="profile_delta",
            npi_start=monolith_override("profile_artifact", profile_artifact).NPI_MIN,
            npi_end=(
                monolith_override("profile_artifact", profile_artifact).NPI_MIN
                + monolith_override("profile_artifact", profile_artifact).PROFILE_NPI_BATCH_SIZE
            ),
        ),
        "copy_evidence": monolith_attr("_PROFILE_COPY_EVIDENCE_SQL_CONTRACT")(
            source_ref="profile_evidence",
            target_ref="profile_evidence_stage",
        ),
        "copy_profile": monolith_attr("_PROFILE_COPY_PROFILES_SQL_CONTRACT")(
            profile_source_ref="profile",
            evidence_source_ref="profile_evidence",
            evidence_stage_ref="profile_evidence_stage",
            profile_stage_ref="profile_stage",
        ),
        "affected_npi_source": (
            monolith_attr("_PROFILE_AFFECTED_NPI_SOURCE_SQL_CONTRACT")(
                evidence_ref="profile_evidence",
                affected_npi_ref="profile_affected_npi",
            )
        ),
        "affected_npi_delta": (
            monolith_attr("_PROFILE_AFFECTED_NPI_DELTA_SQL_CONTRACT")(
                evidence_stage_ref="profile_delta_evidence",
                affected_npi_ref="profile_affected_npi",
            )
        ),
    }


def _provider_directory_profile_sql_contract_hashes() -> dict[str, str]:
    """Return hashes for every SQL contract bound into profile identity."""
    sql_by_name = monolith_override("_profile_evidence_sql_contracts", _profile_evidence_sql_contracts)()
    sql_by_name.update(monolith_override("_profile_compact_sql_contracts", _profile_compact_sql_contracts)())
    sql_by_name.update(monolith_override("profile_compact_inventory", profile_compact_inventory).sql_contracts())
    from process.provider_directory_profile_control_maintenance import SQL_CONTRACT

    sql_by_name["control_maintenance_fence"] = SQL_CONTRACT
    return {
        sql_name: monolith_override("hashlib", hashlib).sha256(sql_text.encode("utf-8")).hexdigest()
        for sql_name, sql_text in sorted(sql_by_name.items())
    }


def _validate_provider_directory_profile_batch_scope(
    selected_sources: tuple[str, ...],
    retained_sources: tuple[str, ...],
    selected_datasets: tuple[str, ...],
) -> None:
    if len(selected_sources) != len(selected_datasets):
        raise RuntimeError("provider_directory_profile_source_dataset_cardinality_changed")
    if len(set(selected_sources)) != len(selected_sources):
        raise RuntimeError("provider_directory_profile_selected_source_ids_not_unique")
    if len(set(retained_sources)) != len(retained_sources):
        raise RuntimeError("provider_directory_profile_retained_source_ids_not_unique")
    if len(set(selected_datasets)) != len(selected_datasets):
        raise RuntimeError("provider_directory_profile_selected_dataset_ids_not_unique")
    if not set(selected_sources).issubset(retained_sources):
        raise RuntimeError("provider_directory_profile_selected_sources_not_retained")


def _validate_profile_batch_plan_options(
    options: _ProviderDirectoryProfileBatchPlanOptions,
) -> None:
    """Require a supported materialization mode and complete delta hashes."""
    monolith_override("profile_batch_geometry", profile_batch_geometry).validate_compact_ranges(
        monolith_module(), options.npi_batch_size, options.compact_ranges
    )
    if options.materialization_mode not in {"full_swap", "source_delta"}:
        raise ValueError("unsupported Provider Directory Profile materialization mode")
    if options.materialization_mode == "source_delta" and (
        options.current_source_vector_hash is None
        or options.desired_source_vector_hash is None
        or options.current_source_context_vector_hash is None
        or options.desired_source_context_vector_hash is None
    ):
        raise ValueError("profile source delta requires source and context-vector hashes")


def _profile_batch_window_sizes(
    options: _ProviderDirectoryProfileBatchPlanOptions,
) -> tuple[int, int]:
    """Resolve and validate evidence and compact wave sizes."""
    evidence_window_size = (
        options.evidence_window_size
        if options.evidence_window_size is not None
        else monolith_override(
            "_provider_directory_profile_evidence_window_size", _provider_directory_profile_evidence_window_size
        )()
    )
    compact_window_size = (
        options.compact_window_size
        if options.compact_window_size is not None
        else monolith_override(
            "_provider_directory_profile_compact_window_size", _provider_directory_profile_compact_window_size
        )()
    )
    for phase_name, window_size in (
        ("evidence", evidence_window_size),
        ("compact", compact_window_size),
    ):
        if not 1 <= window_size <= (monolith_attr("MAX_PROVIDER_DIRECTORY_PROFILE_WINDOW_SIZE")):
            raise ValueError(f"profile {phase_name} window size is outside the configured range")
    return evidence_window_size, compact_window_size


def _profile_batch_execution(
    selected_sources: tuple[str, ...],
    retained_sources: tuple[str, ...],
    selected_datasets: tuple[str, ...],
    has_existing_artifacts: bool,
    options: _ProviderDirectoryProfileBatchPlanOptions,
) -> _ProviderDirectoryProfileBatchExecution:
    """Build bounded batch series and their immutable execution waves."""
    monolith_override("_validate_profile_batch_plan_options", _validate_profile_batch_plan_options)(options)
    normalized_removed_source_ids = tuple(sorted(set(options.removed_source_ids)))
    include_copy_batch = options.materialization_mode == "full_swap" and monolith_override(
        "_is_profile_copy_batch_required", _is_profile_copy_batch_required
    )(
        source_ids=selected_sources,
        retained_source_ids=retained_sources,
        has_existing_artifacts=has_existing_artifacts,
    )
    evidence_batches = monolith_override(
        "_provider_directory_profile_evidence_plan", _provider_directory_profile_evidence_plan
    )(
        selected_sources,
        selected_datasets,
        include_copy_batch=include_copy_batch,
    )
    compact_batches = (
        ()
        if (
            options.materialization_mode == "source_delta"
            and not selected_sources
            and not normalized_removed_source_ids
        )
        else monolith_override("_provider_directory_profile_compact_plan", _provider_directory_profile_compact_plan)(
            options.npi_batch_size,
            include_copy_batch=include_copy_batch,
            compact_ranges=options.compact_ranges,
        )
    )
    evidence_window_size, compact_window_size = monolith_override(
        "_profile_batch_window_sizes", _profile_batch_window_sizes
    )(options)
    plan_waves = monolith_override("_provider_directory_profile_plan_waves", _provider_directory_profile_plan_waves)
    return _ProviderDirectoryProfileBatchExecution(
        include_copy_batch=include_copy_batch,
        evidence_batches=evidence_batches,
        compact_batches=compact_batches,
        evidence_window_size=evidence_window_size,
        compact_window_size=compact_window_size,
        evidence_waves=plan_waves(evidence_batches, window_size=evidence_window_size, source_bounded=True),
        compact_waves=plan_waves(compact_batches, window_size=compact_window_size, source_bounded=False),
        removed_source_ids=normalized_removed_source_ids,
    )


def _profile_batch_plan_payload(
    selected_sources: tuple[str, ...],
    retained_sources: tuple[str, ...],
    selected_datasets: tuple[str, ...],
    has_existing_artifacts: bool,
    options: _ProviderDirectoryProfileBatchPlanOptions,
    execution: _ProviderDirectoryProfileBatchExecution,
) -> dict[str, Any]:
    """Return the canonical executable-plan identity payload."""
    return {
        "contract": "provider-directory-profile-executable-plan-v3",
        "materialization_mode": options.materialization_mode,
        "has_existing_artifacts": has_existing_artifacts,
        "include_copy_batch": execution.include_copy_batch,
        "evidence_window_size": execution.evidence_window_size,
        "compact_window_size": execution.compact_window_size,
        "evidence_waves": execution.evidence_waves,
        "compact_waves": execution.compact_waves,
        "current_source_vector_hash": options.current_source_vector_hash,
        "desired_source_vector_hash": options.desired_source_vector_hash,
        "current_source_context_vector_hash": (options.current_source_context_vector_hash),
        "desired_source_context_vector_hash": (options.desired_source_context_vector_hash),
        "removed_source_ids": execution.removed_source_ids,
        "sql_contract_hashes": (
            monolith_override(
                "_provider_directory_profile_sql_contract_hashes", _provider_directory_profile_sql_contract_hashes
            )()
        ),
        "bucket_schemes_by_fact_type": (
            monolith_override(
                "_PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE",
                _PROVIDER_DIRECTORY_PROFILE_BUCKET_SCHEMES_BY_FACT_TYPE,
            )
        ),
        "role_bucket_fact_types": (
            monolith_override(
                "_PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES", _PROVIDER_DIRECTORY_PROFILE_ROLE_BUCKET_FACT_TYPES
            )
        ),
        "selected_source_dataset_pairs": [
            {"source_id": source_id, "dataset_id": dataset_id}
            for source_id, dataset_id in zip(
                selected_sources,
                selected_datasets,
                strict=True,
            )
        ],
        "retained_source_ids": retained_sources,
        "evidence_batches": [monolith_override("asdict", asdict)(batch) for batch in execution.evidence_batches],
        "compact_batches": [monolith_override("asdict", asdict)(batch) for batch in execution.compact_batches],
    }


def _profile_batch_plan_result(
    has_existing_artifacts: bool,
    options: _ProviderDirectoryProfileBatchPlanOptions,
    execution: _ProviderDirectoryProfileBatchExecution,
    payload_by_name: Mapping[str, Any],
) -> _ProviderDirectoryProfileBatchPlan:
    """Return the immutable plan from its execution series and payload."""
    return _ProviderDirectoryProfileBatchPlan(
        has_existing_artifacts=has_existing_artifacts,
        include_copy_batch=execution.include_copy_batch,
        evidence_batches=execution.evidence_batches,
        compact_batches=execution.compact_batches,
        fingerprint=monolith_override("_identity_hash", _identity_hash)(payload_by_name),
        evidence_window_size=execution.evidence_window_size,
        compact_window_size=execution.compact_window_size,
        evidence_waves=execution.evidence_waves,
        compact_waves=execution.compact_waves,
        materialization_mode=options.materialization_mode,
        current_source_vector_hash=options.current_source_vector_hash,
        desired_source_vector_hash=options.desired_source_vector_hash,
        current_source_context_vector_hash=(options.current_source_context_vector_hash),
        desired_source_context_vector_hash=(options.desired_source_context_vector_hash),
        removed_source_ids=execution.removed_source_ids,
    )


def _provider_directory_profile_batch_plan(
    source_ids: Iterable[str],
    retained_source_ids: Iterable[str],
    dataset_ids: Iterable[str],
    *,
    has_existing_artifacts: bool,
    **plan_options: Any,
) -> _ProviderDirectoryProfileBatchPlan:
    """Build the immutable bounded evidence and compact execution plan."""
    selected_sources = tuple(source_ids)
    retained_sources = tuple(retained_source_ids)
    selected_datasets = tuple(dataset_ids)
    monolith_override(
        "_validate_provider_directory_profile_batch_scope", _validate_provider_directory_profile_batch_scope
    )(
        selected_sources,
        retained_sources,
        selected_datasets,
    )
    options = _ProviderDirectoryProfileBatchPlanOptions(**plan_options)
    execution = monolith_override("_profile_batch_execution", _profile_batch_execution)(
        selected_sources,
        retained_sources,
        selected_datasets,
        has_existing_artifacts,
        options,
    )
    payload_by_name = monolith_override("_profile_batch_plan_payload", _profile_batch_plan_payload)(
        selected_sources,
        retained_sources,
        selected_datasets,
        has_existing_artifacts,
        options,
        execution,
    )
    return monolith_override("_profile_batch_plan_result", _profile_batch_plan_result)(
        has_existing_artifacts,
        options,
        execution,
        payload_by_name,
    )


def _provider_directory_profile_build_plan(
    build: _ProviderDirectoryProfileBuild,
    *,
    has_existing_artifacts: bool,
    npi_batch_size: int = profile_artifact.PROFILE_NPI_BATCH_SIZE,
) -> _ProviderDirectoryProfileBatchPlan:
    if (
        build.batch_plan is not None
        and npi_batch_size == monolith_override("profile_artifact", profile_artifact).PROFILE_NPI_BATCH_SIZE
    ):
        if build.batch_plan.has_existing_artifacts is not has_existing_artifacts:
            raise RuntimeError("provider_directory_profile_artifact_presence_changed")
        return build.batch_plan
    return monolith_override("_provider_directory_profile_batch_plan", _provider_directory_profile_batch_plan)(
        build.source_ids,
        build.retained_source_ids,
        build.dataset_ids,
        has_existing_artifacts=has_existing_artifacts,
        npi_batch_size=npi_batch_size,
        materialization_mode=build.materialization_mode,
        current_source_vector_hash=build.current_source_vector_hash,
        desired_source_vector_hash=build.desired_source_vector_hash,
        current_source_context_vector_hash=(build.current_source_context_vector_hash),
        desired_source_context_vector_hash=(build.desired_source_context_vector_hash),
        removed_source_ids=build.removed_source_ids,
    )
