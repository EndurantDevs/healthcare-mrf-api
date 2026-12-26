# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Fixed library-only twin verification for the reviewed formulary source."""

from __future__ import annotations

import asyncio
import datetime as dt
from dataclasses import dataclass
from typing import Any

import process.formulary_fhir.manual_lock as manual_lock
from db.models import db
from process.formulary_fhir.client import FHIRFormularyClient
from process.formulary_fhir.edition_copy import NamedEditionBuildResult
from process.formulary_fhir.edition_publish import authorize_named_edition_publication, retire_edition_schema
from process.formulary_fhir.repository import DatasetRef, FHIRFormularyRepository
from process.formulary_fhir.repository_admission import TwinAdmissionResult, admit_verified_twins
from process.formulary_fhir.repository_shared import configured_schema, row_mapping, table_name
from process.formulary_fhir.reviewed_source import (
    CANDIDATE_TIMEOUT_SECONDS,
    LOCK_RETRY_SECONDS,
    LOCK_WAIT_SECONDS,
    ReviewedSourceError,
    ReviewedSourceManifest,
    _candidate_request,
    _current_pointer,
    _is_exact_source,
    _matching_source_rows,
    _register_manifest,
    reviewed_source_manifest,
)
from process.formulary_fhir.source import EnabledSourceBinding, require_source_unchanged
from process.formulary_fhir.synchronizer import (
    ClientFactory,
    NamedSynchronizationResult,
    NamedSyncOptions,
    SynchronizationResult,
    _current_named_dataset_id,
    _run_named_sync,
    _run_verified_sync,
)


@dataclass(frozen=True, slots=True)
class _TwinContext:
    database: Any
    binding: EnabledSourceBinding
    repository: FHIRFormularyRepository
    client_factory: ClientFactory
    manifest: ReviewedSourceManifest
    previous_pointer: str | None


def _twin_request(
    baseline_run_id: object,
    candidate_run_id: object,
    cutoff: object,
) -> tuple[str, str, dt.datetime]:
    baseline_id, baseline_cutoff = _candidate_request(
        baseline_run_id,
        cutoff,
    )
    candidate_id, candidate_cutoff = _candidate_request(
        candidate_run_id,
        cutoff,
    )
    if baseline_id == candidate_id:
        raise ReviewedSourceError("invalid_request")
    return baseline_id, candidate_id, baseline_cutoff


async def _synchronize_candidate(
    database: Any,
    binding: EnabledSourceBinding,
    repository: FHIRFormularyRepository,
    client_factory: ClientFactory,
    run_id: str,
    cutoff_at: dt.datetime,
    *,
    publish_requested: bool,
) -> SynchronizationResult:
    await require_source_unchanged(binding, database=database)
    intent = "requested" if publish_requested else "none"
    async with client_factory(binding.config) as client:
        return await _run_verified_sync(
            binding=binding,
            client=client,
            repository=repository,
            database=database,
            run_id=run_id,
            cutoff_at=cutoff_at,
            intent=intent,
            force_full=True,
        )


async def _require_candidate_state(
    database: Any,
    manifest: ReviewedSourceManifest,
    synchronization: SynchronizationResult,
    previous_pointer: str | None,
    *,
    publish_requested: bool,
) -> None:
    source_table = table_name("fhir_formulary_source")
    async with database.transaction():
        await database.status(f"LOCK TABLE {source_table} IN SHARE ROW EXCLUSIVE MODE;")
        source_rows = await _matching_source_rows(database, manifest)
        if len(source_rows) != 1 or not _is_exact_source(
            source_rows[0],
            manifest,
        ):
            raise ReviewedSourceError("catalog")
        dataset_by_field = row_mapping(
            await database.first(
                f"SELECT status, publish_requested, seed_eligible FROM "
                f"{table_name('fhir_formulary_dataset')} WHERE "
                "source_id = :source_id AND dataset_id = :dataset_id;",
                source_id=manifest.source_id,
                dataset_id=synchronization.dataset_id,
            )
        )
        expected_dataset_by_field = {
            "status": "verified",
            "publish_requested": publish_requested,
            "seed_eligible": False,
        }
        current_pointer = await _current_pointer(database, manifest.source_id)
        if dataset_by_field != expected_dataset_by_field or current_pointer != previous_pointer:
            raise ReviewedSourceError("source")
        return None


async def _verified_dataset_ref(
    repository: FHIRFormularyRepository,
    synchronization: SynchronizationResult,
    run_id: str,
    cutoff_at: dt.datetime,
    *,
    publish_requested: bool,
) -> DatasetRef:
    intent = "requested" if publish_requested else "none"
    dataset = await repository.begin_dataset(
        run_id=run_id,
        cutoff_at=cutoff_at,
        acquisition_contract_hash=synchronization.acquisition_contract_hash,
        intent=intent,
    )
    if dataset.dataset_id != synchronization.dataset_id or dataset.status != "verified":
        raise ReviewedSourceError("source")
    return dataset


async def _verified_candidate(
    context: _TwinContext,
    run_id: str,
    cutoff_at: dt.datetime,
    *,
    publish_requested: bool,
) -> tuple[SynchronizationResult, DatasetRef]:
    synchronization = await _synchronize_candidate(
        context.database,
        context.binding,
        context.repository,
        context.client_factory,
        run_id,
        cutoff_at,
        publish_requested=publish_requested,
    )
    await _require_candidate_state(
        context.database,
        context.manifest,
        synchronization,
        context.previous_pointer,
        publish_requested=publish_requested,
    )
    dataset = await _verified_dataset_ref(
        context.repository,
        synchronization,
        run_id,
        cutoff_at,
        publish_requested=publish_requested,
    )
    return synchronization, dataset


async def _verify_twins(
    database: Any,
    client_factory: ClientFactory,
    baseline_run_id: str,
    candidate_run_id: str,
    cutoff_at: dt.datetime,
) -> TwinAdmissionResult:
    manifest = reviewed_source_manifest()
    binding = await _register_manifest(database, manifest)
    context = _TwinContext(
        database=database,
        binding=binding,
        repository=FHIRFormularyRepository(
            source_id=manifest.source_id,
            database=database,
        ),
        client_factory=client_factory,
        manifest=manifest,
        previous_pointer=await _current_pointer(database, manifest.source_id),
    )
    _baseline_result, baseline = await _verified_candidate(
        context,
        baseline_run_id,
        cutoff_at,
        publish_requested=False,
    )
    candidate_result, candidate = await _verified_candidate(
        context,
        candidate_run_id,
        cutoff_at,
        publish_requested=True,
    )
    admission = await admit_verified_twins(
        database=database,
        binding=binding,
        baseline=baseline,
        candidate=candidate,
    )
    await _require_candidate_state(
        database,
        manifest,
        candidate_result,
        context.previous_pointer,
        publish_requested=True,
    )
    return admission


async def verify_reviewed_source_twins(
    *,
    baseline_run_id: str,
    candidate_run_id: str,
    cutoff: dt.datetime,
    database: Any = db,
    client_factory: ClientFactory = FHIRFormularyClient,
) -> TwinAdmissionResult:
    """Verify and admit two fixed-source acquisitions without publication."""

    normalized_baseline, normalized_candidate, cutoff_at = _twin_request(
        baseline_run_id,
        candidate_run_id,
        cutoff,
    )
    manifest = reviewed_source_manifest()
    try:
        async with manual_lock.manual_source_lease(
            database,
            manifest.source_id,
            wait_seconds=LOCK_WAIT_SECONDS,
            retry_seconds=LOCK_RETRY_SECONDS,
        ):
            async with asyncio.timeout(CANDIDATE_TIMEOUT_SECONDS):
                return await _verify_twins(
                    database,
                    client_factory,
                    normalized_baseline,
                    normalized_candidate,
                    cutoff_at,
                )
    except manual_lock.ManualSourceLockError as error:
        raise ReviewedSourceError(error.code) from None


@dataclass(frozen=True, slots=True)
class ReviewedNamedTwinResult:
    """Expose a verified named-edition candidate backed by independent twin parity."""

    source_id: str
    catalog_schema: str
    baseline_run_id: str
    candidate_run_id: str
    baseline_dataset_id: str
    candidate_dataset_id: str
    candidate_schema_name: str
    previous_dataset_id: str | None
    cutoff_at: dt.datetime
    source_configuration_hash: str
    acquisition_contract_hash: str
    build: NamedEditionBuildResult


def _named_proof_signature(sync_outcome: NamedSynchronizationResult) -> tuple[object, ...]:
    edition = sync_outcome.build
    return (
        sync_outcome.acquisition_contract_hash,
        edition.list_count,
        edition.alias_count,
        edition.medication_count,
        edition.alternative_count,
        edition.coverage_hash,
        edition.membership_hash,
        edition.alternative_hash,
    )


async def _run_named_twin_leg(
    *,
    database: Any,
    binding: EnabledSourceBinding,
    client_factory: ClientFactory,
    run_id: str,
    cutoff_at: dt.datetime,
    options: NamedSyncOptions,
) -> NamedSynchronizationResult:
    async with client_factory(binding.config) as client:
        return await _run_named_sync(
            binding=binding,
            client=client,
            database=database,
            run_id=run_id,
            cutoff_at=cutoff_at,
            options=options,
        )


async def _finalize_named_twins(
    *,
    database: Any,
    resolved_catalog: str,
    source_id: str,
    previous_dataset_id: str | None,
    baseline: NamedSynchronizationResult,
    candidate: NamedSynchronizationResult,
) -> None:
    """Drop baseline edition and validate candidate twin parity and unchanged current pointer."""
    is_nonempty = (
        candidate.build.list_count > 0 and candidate.build.alias_count > 0 and candidate.build.medication_count > 0
    )
    has_match = _named_proof_signature(baseline) == _named_proof_signature(candidate)
    async with database.acquire_driver() as connection:
        await retire_edition_schema(connection, baseline.build.schema_name, should_drop=True)
        if not (is_nonempty and has_match):
            await retire_edition_schema(connection, candidate.build.schema_name, should_drop=True)
            raise ReviewedSourceError("mismatch" if is_nonempty else "evidence")
        current_after = await _current_named_dataset_id(connection, resolved_catalog, source_id)
        if current_after != previous_dataset_id:
            await retire_edition_schema(connection, candidate.build.schema_name, should_drop=True)
            raise ReviewedSourceError("source")
        await authorize_named_edition_publication(
            connection,
            candidate.build.schema_name,
            source_id=source_id,
            dataset_id=candidate.build.dataset_id,
        )


async def _verify_named_twins(
    database: Any,
    client_factory: ClientFactory,
    baseline_run_id: str,
    candidate_run_id: str,
    cutoff_at: dt.datetime,
    catalog_schema: str | None,
) -> ReviewedNamedTwinResult:
    """Execute baseline and candidate named-edition COPY builds and verify exact parity."""
    manifest = reviewed_source_manifest()
    binding = await _register_manifest(database, manifest)
    resolved_catalog = catalog_schema or configured_schema()
    async with database.acquire_driver() as connection:
        previous_dataset_id = await _current_named_dataset_id(connection, resolved_catalog, manifest.source_id)

    baseline = await _run_named_twin_leg(
        database=database,
        binding=binding,
        client_factory=client_factory,
        run_id=baseline_run_id,
        cutoff_at=cutoff_at,
        options=NamedSyncOptions("none", resolved_catalog, previous_dataset_id, should_vacuum=False),
    )
    candidate = await _run_named_twin_leg(
        database=database,
        binding=binding,
        client_factory=client_factory,
        run_id=candidate_run_id,
        cutoff_at=cutoff_at,
        options=NamedSyncOptions("none", resolved_catalog, previous_dataset_id, should_vacuum=True),
    )
    await _finalize_named_twins(
        database=database,
        resolved_catalog=resolved_catalog,
        source_id=manifest.source_id,
        previous_dataset_id=previous_dataset_id,
        baseline=baseline,
        candidate=candidate,
    )
    return ReviewedNamedTwinResult(
        source_id=manifest.source_id,
        catalog_schema=resolved_catalog,
        baseline_run_id=baseline_run_id,
        candidate_run_id=candidate_run_id,
        baseline_dataset_id=baseline.build.dataset_id,
        candidate_dataset_id=candidate.build.dataset_id,
        candidate_schema_name=candidate.build.schema_name,
        previous_dataset_id=previous_dataset_id,
        cutoff_at=cutoff_at,
        source_configuration_hash=binding.configuration_hash,
        acquisition_contract_hash=candidate.acquisition_contract_hash,
        build=candidate.build,
    )


async def verify_reviewed_named_edition_twins(
    *,
    baseline_run_id: str,
    candidate_run_id: str,
    cutoff: dt.datetime,
    database: Any = db,
    client_factory: ClientFactory = FHIRFormularyClient,
    catalog_schema: str | None = None,
) -> ReviewedNamedTwinResult:
    """Build two independent named editions via COPY and retain only the matching candidate."""
    normalized_baseline, normalized_candidate, cutoff_at = _twin_request(
        baseline_run_id,
        candidate_run_id,
        cutoff,
    )
    manifest = reviewed_source_manifest()
    try:
        async with manual_lock.manual_source_lease(
            database,
            manifest.source_id,
            wait_seconds=LOCK_WAIT_SECONDS,
            retry_seconds=LOCK_RETRY_SECONDS,
        ):
            async with asyncio.timeout(CANDIDATE_TIMEOUT_SECONDS):
                return await _verify_named_twins(
                    database,
                    client_factory,
                    normalized_baseline,
                    normalized_candidate,
                    cutoff_at,
                    catalog_schema,
                )
    except manual_lock.ManualSourceLockError as error:
        raise ReviewedSourceError(error.code) from None


__all__ = (
    "ReviewedNamedTwinResult",
    "verify_reviewed_named_edition_twins",
    "verify_reviewed_source_twins",
)
