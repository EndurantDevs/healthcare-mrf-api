# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Resumable verify-only repository synchronization for UHC drug artifacts."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.models import db
from process.formulary_fhir.async_safety import cancellable_to_thread
from process.formulary_fhir.edition_copy import (
    NamedEditionBuilder,
    NamedEditionBuildResult,
    NamedEditionCoverage,
    NamedEditionSpec,
)
from process.formulary_fhir.repository import CurrentSnapshot, DatasetRef, FHIRFormularyRepository
from process.formulary_fhir.repository_admission_proof import (
    require_full_checkpoints,
)
from process.formulary_fhir.repository_shared import PublicationIntent, configured_schema, stable_id, utc_timestamp
from process.formulary_fhir.source import EnabledSourceBinding, require_source_unchanged
from process.formulary_fhir.source_artifact_contract import (
    VerifiedSourceArtifactSet,
)
from process.formulary_fhir.sync_lifecycle import record_synchronization_failure
from process.formulary_fhir.synchronizer import NamedSyncOptions
from process.formulary_fhir.uhc_drug_parser import (
    load_spooled_uhc_plan,
    spooled_uhc_plan_keys,
    verify_spooled_uhc_evidence,
)
from process.formulary_fhir.uhc_drug_parser_contract import (
    UHCDrugPlanKey,
    UHCDrugPlanMaterialization,
    UHCDrugSpoolEvidence,
)
from process.formulary_fhir.uhc_drug_repository_writer import (
    require_exact_uhc_dataset,
    write_or_resume_uhc_plan,
)
from process.formulary_fhir.uhc_drug_spool_reader import (
    PinnedUHCDrugSpool,
    _VerifiedUHCDrugSpool,
    pin_uhc_drug_spool,
    verify_and_bind_uhc_drug_spool,
)
from process.formulary_fhir.uhc_drug_sync_contract import (
    UHCDrugSynchronizationResult,
    require_exact_predecessor,
    require_exact_verification,
    uhc_drug_sync_contract_hash,
    validate_uhc_drug_run_id,
)


@dataclass(frozen=True, slots=True)
class _SyncRequest:
    binding: EnabledSourceBinding
    artifacts: VerifiedSourceArtifactSet
    spool_path: Path | str
    evidence: UHCDrugSpoolEvidence
    run_id: str
    cutoff_at: dt.datetime
    intent: PublicationIntent
    database: Any
    repository: Any | None


@dataclass(frozen=True, slots=True)
class _SyncContext:
    binding: EnabledSourceBinding
    artifacts: VerifiedSourceArtifactSet
    spool_path: Path | str
    evidence: UHCDrugSpoolEvidence
    run_id: str
    cutoff_at: dt.datetime
    intent: PublicationIntent
    contract_hash: str
    database: Any
    repository: Any


@dataclass(slots=True)
class _WriteCensus:
    plan_count: int = 0
    medication_count: int = 0
    resumed_alias_count: int = 0

    def observe(self, medication_count: int, *, resumed: bool) -> None:
        """Accumulate one complete full-alias outcome."""

        self.plan_count += 1
        self.medication_count += medication_count
        self.resumed_alias_count += int(resumed)


async def _drained_to_thread(operation: Any, *args: Any, **kwargs: Any) -> Any:
    return await cancellable_to_thread(operation, *args, **kwargs)


async def _spool_keys(
    spool_path: _VerifiedUHCDrugSpool,
    evidence: UHCDrugSpoolEvidence,
) -> tuple[UHCDrugPlanKey, ...]:
    if type(spool_path) is not _VerifiedUHCDrugSpool:
        raise ValueError("UHC drug spool snapshot is invalid")
    plan_keys = await _drained_to_thread(spooled_uhc_plan_keys, spool_path)
    if len(plan_keys) != evidence.plan_count:
        raise RuntimeError("UHC drug spool plan census is inconsistent")
    return plan_keys


async def _reverified_spool_keys(
    spool_path: _VerifiedUHCDrugSpool,
    evidence: UHCDrugSpoolEvidence,
    artifacts: VerifiedSourceArtifactSet,
) -> tuple[UHCDrugPlanKey, ...]:
    await _drained_to_thread(
        verify_spooled_uhc_evidence,
        spool_path,
        evidence,
        artifacts,
    )
    return await _spool_keys(spool_path, evidence)


async def _verified_spool_snapshot(
    spool_path: PinnedUHCDrugSpool,
    evidence: UHCDrugSpoolEvidence,
    artifacts: VerifiedSourceArtifactSet,
) -> _VerifiedUHCDrugSpool:
    return await _drained_to_thread(
        verify_and_bind_uhc_drug_spool,
        spool_path,
        evidence,
        artifacts,
    )


async def _materialized_plan(
    spool_path: _VerifiedUHCDrugSpool,
    plan_key: UHCDrugPlanKey,
    binding: EnabledSourceBinding,
    evidence: UHCDrugSpoolEvidence,
) -> UHCDrugPlanMaterialization:
    return await _drained_to_thread(
        load_spooled_uhc_plan,
        spool_path,
        plan_key,
        source_id=binding.source_id,
        canonical_base=binding.config.canonical_base,
        evidence=evidence,
    )


async def _begin_exact_dataset(
    context: _SyncContext,
) -> DatasetRef:
    dataset = await context.repository.begin_dataset(
        run_id=context.run_id,
        cutoff_at=context.cutoff_at,
        acquisition_contract_hash=context.contract_hash,
        intent=context.intent,
    )
    require_exact_uhc_dataset(
        dataset,
        binding=context.binding,
        run_id=context.run_id,
        cutoff_at=context.cutoff_at,
        contract_hash=context.contract_hash,
        intent=context.intent,
    )
    return dataset


async def _reload_verified_dataset(
    context: _SyncContext,
) -> DatasetRef:
    verified_dataset = await _begin_exact_dataset(context)
    if verified_dataset.status != "verified":
        raise RuntimeError("UHC drug repository verification did not persist")
    return verified_dataset


async def _finish_verified_dataset(
    context: _SyncContext,
    dataset: DatasetRef,
    spool_snapshot: _VerifiedUHCDrugSpool,
    expected_plan_keys: tuple[UHCDrugPlanKey, ...],
    *,
    resumed_alias_count: int,
) -> UHCDrugSynchronizationResult:
    await require_full_checkpoints(
        context.database,
        dataset,
        context.evidence.plan_count,
    )
    verification = await context.repository.verify_dataset(dataset=dataset)
    require_exact_verification(dataset, context.evidence, verification)
    final_plan_keys = await _reverified_spool_keys(
        spool_snapshot,
        context.evidence,
        context.artifacts,
    )
    if final_plan_keys != expected_plan_keys:
        raise RuntimeError("UHC drug spool changed during synchronization")
    await require_source_unchanged(
        context.binding,
        database=context.database,
    )
    verified_dataset = await _reload_verified_dataset(context)
    return UHCDrugSynchronizationResult(
        dataset=verified_dataset,
        verification=verification,
        evidence=context.evidence,
        full_alias_count=context.evidence.plan_count,
        resumed_alias_count=resumed_alias_count,
    )


async def _finish_replayed_dataset(
    context: _SyncContext,
    dataset: DatasetRef,
    spool_snapshot: _VerifiedUHCDrugSpool,
    plan_keys: tuple[UHCDrugPlanKey, ...],
) -> UHCDrugSynchronizationResult:
    await require_source_unchanged(
        context.binding,
        database=context.database,
    )
    return await _finish_verified_dataset(
        context,
        dataset,
        spool_snapshot,
        plan_keys,
        resumed_alias_count=context.evidence.plan_count,
    )


async def _build_and_finish_dataset(
    context: _SyncContext,
    dataset: DatasetRef,
    plan_keys: tuple[UHCDrugPlanKey, ...],
    spool_snapshot: _VerifiedUHCDrugSpool,
) -> UHCDrugSynchronizationResult:
    current_snapshot = await context.repository.current_snapshot()
    if type(current_snapshot) is not CurrentSnapshot:
        raise RuntimeError("UHC drug current snapshot is invalid")
    require_exact_predecessor(dataset, current_snapshot.dataset)
    write_census = _WriteCensus()
    for plan_key in plan_keys:
        materialized_plan = await _materialized_plan(
            spool_snapshot,
            plan_key,
            context.binding,
            context.evidence,
        )
        write_outcome = await write_or_resume_uhc_plan(
            context.repository,
            dataset,
            materialized_plan,
        )
        write_census.observe(
            len(materialized_plan.medications),
            resumed=write_outcome == "resumed",
        )
    if (
        write_census.plan_count != context.evidence.plan_count
        or write_census.medication_count != context.evidence.medication_membership_count
    ):
        raise RuntimeError("UHC drug repository write census is inconsistent")
    await require_source_unchanged(
        context.binding,
        database=context.database,
    )
    return await _finish_verified_dataset(
        context,
        dataset,
        spool_snapshot,
        plan_keys,
        resumed_alias_count=write_census.resumed_alias_count,
    )


async def _run_uhc_drug_sync(
    context: _SyncContext,
) -> UHCDrugSynchronizationResult:
    """Build or replay one exact verify-only UHC formulary dataset."""

    with pin_uhc_drug_spool(context.spool_path) as pinned_spool:
        spool_snapshot = await _verified_spool_snapshot(
            pinned_spool,
            context.evidence,
            context.artifacts,
        )
        plan_keys = await _spool_keys(
            spool_snapshot,
            context.evidence,
        )
        await require_source_unchanged(
            context.binding,
            database=context.database,
        )
        dataset = await _begin_exact_dataset(context)
        try:
            if dataset.status == "verified":
                return await _finish_replayed_dataset(
                    context,
                    dataset,
                    spool_snapshot,
                    plan_keys,
                )
            return await _build_and_finish_dataset(
                context,
                dataset,
                plan_keys,
                spool_snapshot,
            )
        except BaseException as error:
            await record_synchronization_failure(
                context.repository,
                dataset,
                error,
            )
            raise


async def _synchronize_request(
    request: _SyncRequest,
) -> UHCDrugSynchronizationResult:
    selected_repository = (
        request.repository
        if request.repository is not None
        else FHIRFormularyRepository(
            source_id=request.binding.source_id,
            database=request.database,
        )
    )
    normalized_run_id = validate_uhc_drug_run_id(request.run_id)
    normalized_cutoff = utc_timestamp(request.cutoff_at, "UHC drug cutoff")
    contract_hash = uhc_drug_sync_contract_hash(
        request.binding,
        request.artifacts,
        request.evidence,
        normalized_cutoff,
    )
    context = _SyncContext(
        binding=request.binding,
        artifacts=request.artifacts,
        spool_path=request.spool_path,
        evidence=request.evidence,
        run_id=normalized_run_id,
        cutoff_at=normalized_cutoff,
        intent=request.intent,
        contract_hash=contract_hash,
        database=request.database,
        repository=selected_repository,
    )
    return await _run_uhc_drug_sync(context)


async def _synchronize_requested_uhc_drug_dataset(
    *,
    binding: EnabledSourceBinding,
    artifacts: VerifiedSourceArtifactSet,
    spool_path: Path | str,
    evidence: UHCDrugSpoolEvidence,
    run_id: str,
    cutoff_at: dt.datetime,
    database: Any = db,
    repository: Any | None = None,
) -> UHCDrugSynchronizationResult:
    """Build the requested twin candidate without admitting or publishing it."""

    return await _synchronize_request(
        _SyncRequest(
            binding=binding,
            artifacts=artifacts,
            spool_path=spool_path,
            evidence=evidence,
            run_id=run_id,
            cutoff_at=cutoff_at,
            intent="requested",
            database=database,
            repository=repository,
        )
    )


async def synchronize_uhc_drug_dataset(
    *,
    binding: EnabledSourceBinding,
    artifacts: VerifiedSourceArtifactSet,
    spool_path: Path | str,
    evidence: UHCDrugSpoolEvidence,
    run_id: str,
    cutoff_at: dt.datetime,
    database: Any = db,
    repository: Any | None = None,
) -> UHCDrugSynchronizationResult:
    """Build and verify one non-publishable full UHC repository candidate."""

    return await _synchronize_request(
        _SyncRequest(
            binding=binding,
            artifacts=artifacts,
            spool_path=spool_path,
            evidence=evidence,
            run_id=run_id,
            cutoff_at=cutoff_at,
            intent="none",
            database=database,
            repository=repository,
        )
    )


@dataclass(frozen=True, slots=True)
class UHCDrugNamedSyncResult:
    """Verified named-edition COPY build result for one UHC drug spool."""

    build: NamedEditionBuildResult
    evidence: UHCDrugSpoolEvidence
    acquisition_contract_hash: str
    cutoff_at: dt.datetime
    previous_dataset_id: str | None


async def _stream_uhc_spool_to_edition(
    *,
    database: Any,
    spec: NamedEditionSpec,
    binding: EnabledSourceBinding,
    spool_snapshot: _VerifiedUHCDrugSpool,
    plan_keys: tuple[UHCDrugPlanKey, ...],
    evidence: UHCDrugSpoolEvidence,
    options: NamedSyncOptions,
) -> NamedEditionBuildResult:
    async with database.acquire_driver() as connection:
        builder = NamedEditionBuilder(connection, spec)
        await builder.begin()
        try:
            for plan_key in plan_keys:
                materialized_plan = await _materialized_plan(spool_snapshot, plan_key, binding, evidence)
                await builder.add_coverage_plan(materialized_plan.coverage_plan)
                await builder.add_alias_medications(
                    materialized_plan.coverage_plan.public_id,
                    materialized_plan.key.source_plan_identifier,
                    materialized_plan.medications,
                    acquisition_mode="full",
                )
            return await builder.finalize(
                should_vacuum=options.should_vacuum,
                should_lockdown=options.should_lockdown,
            )
        finally:
            await builder.close()


def _uhc_named_spec(
    *,
    binding: EnabledSourceBinding,
    evidence: UHCDrugSpoolEvidence,
    run_id: str,
    cutoff_at: dt.datetime,
    contract_hash: str,
    options: NamedSyncOptions,
) -> NamedEditionSpec:
    resolved_catalog = options.catalog_schema or configured_schema()
    return NamedEditionSpec(
        catalog_schema=resolved_catalog,
        source_id=binding.source_id,
        dataset_id=stable_id("ffd_", binding.source_id, run_id),
        run_id=run_id,
        previous_dataset_id=options.previous_dataset_id,
        cutoff_at=cutoff_at,
        acquisition_contract_hash=contract_hash,
        intent=options.intent,
        coverage=NamedEditionCoverage(
            expected_artifact_count=evidence.expected_file_count,
            included_artifact_count=evidence.file_count,
            missing_artifact_count=evidence.excluded_file_count,
        ),
        summary_extra_by_field={
            "artifact_set_sha256": evidence.artifact_set_sha256,
            "source_file_set_sha256": evidence.source_file_set_sha256,
            "spool_content_sha256": evidence.spool_content_sha256,
        },
    )


async def synchronize_uhc_named_edition(
    *,
    binding: EnabledSourceBinding,
    artifacts: VerifiedSourceArtifactSet,
    spool_path: Path | str,
    evidence: UHCDrugSpoolEvidence,
    run_id: str,
    cutoff_at: dt.datetime,
    database: Any = db,
    options: NamedSyncOptions | None = None,
) -> UHCDrugNamedSyncResult:
    """Stream a verified UHC drug spool into an isolated named edition via bounded COPY."""
    resolved = options if options is not None else NamedSyncOptions()
    normalized_run_id = validate_uhc_drug_run_id(run_id)
    normalized_cutoff = utc_timestamp(cutoff_at, "UHC drug cutoff")
    contract_hash = uhc_drug_sync_contract_hash(binding, artifacts, evidence, normalized_cutoff)
    spec = _uhc_named_spec(
        binding=binding,
        evidence=evidence,
        run_id=normalized_run_id,
        cutoff_at=normalized_cutoff,
        contract_hash=contract_hash,
        options=resolved,
    )
    with pin_uhc_drug_spool(spool_path) as pinned_spool:
        spool_snapshot = await _verified_spool_snapshot(pinned_spool, evidence, artifacts)
        plan_keys = await _spool_keys(spool_snapshot, evidence)
        await require_source_unchanged(binding, database=database)
        build_outcome = await _stream_uhc_spool_to_edition(
            database=database,
            spec=spec,
            binding=binding,
            spool_snapshot=spool_snapshot,
            plan_keys=plan_keys,
            evidence=evidence,
            options=resolved,
        )
        if await _reverified_spool_keys(spool_snapshot, evidence, artifacts) != plan_keys:
            raise RuntimeError("UHC drug spool changed during synchronization")
        if (
            build_outcome.list_count != evidence.plan_count
            or build_outcome.alias_count != evidence.plan_count
            or build_outcome.medication_count != evidence.medication_membership_count
            or build_outcome.alternative_count != 0
        ):
            raise RuntimeError("UHC drug named edition census is inconsistent")
        await require_source_unchanged(binding, database=database)
    return UHCDrugNamedSyncResult(
        build=build_outcome,
        evidence=evidence,
        acquisition_contract_hash=contract_hash,
        cutoff_at=normalized_cutoff,
        previous_dataset_id=resolved.previous_dataset_id,
    )


__all__ = (
    "UHCDrugNamedSyncResult",
    "UHCDrugSynchronizationResult",
    "synchronize_uhc_drug_dataset",
    "synchronize_uhc_named_edition",
)
