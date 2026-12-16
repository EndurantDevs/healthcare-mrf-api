# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Disposable-PostgreSQL rooted graph twin and publication lifecycle proof."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import create_async_engine

from db.connection import Database
from process.provider_directory_dataset_scoped_publication import (
    exact_uhc_dataset_pair,
)
from process.provider_directory_rooted_graph_publication import (
    publish_provider_directory_rooted_graph_dataset,
)
from process.provider_directory_rooted_graph_registration import (
    register_provider_directory_rooted_graph_source,
)
from process.provider_directory_rooted_graph_store import (
    claim_provider_directory_rooted_graph_census,
    claim_provider_directory_rooted_graph_work,
    complete_provider_directory_rooted_graph_error,
    complete_provider_directory_rooted_graph_result,
    initialize_provider_directory_rooted_graph_acquisition,
    seal_provider_directory_rooted_graph_acquisition,
)
from process.provider_directory_rooted_graph_store_contract import (
    ProviderDirectoryRootedGraphStoreError,
)
from process.provider_directory_rooted_graph_twin_store import (
    ProviderDirectoryRootedGraphTwinError,
    admit_provider_directory_rooted_graph_twins,
)
from tests.formulary_fhir_twin_admission_pg_support import (
    connect,
    database_url,
    drop_schema,
    load_migration,
    quoted,
    run_migration,
)
from tests.provider_directory_profile_uhc_flex_test_support import (
    patch_legacy_flex_profile_spec,
)
from tests.provider_directory_rooted_graph_pg_assertions import (
    assert_missing_terminal_witnesses,
    assert_witness_immutability,
)
from tests.provider_directory_rooted_graph_rotation_pg_support import (
    locked_exact_current as _locked_exact_current,
)
from tests.provider_directory_rooted_graph_rotation_pg_support import (
    prove_stale_legacy_replacement,
)
from tests.provider_directory_rooted_graph_rotation_pg_support import (
    publish_legacy_root as _publish_legacy_root,
)
from tests.provider_directory_rooted_graph_runtime_test_support import rooted_generation_fixture
from tests.test_provider_directory_rooted_graph_acquisition_postgres import (
    LEGACY_ACQUISITION_PATH,
    LEGACY_COHORT_PATH,
    LEGACY_PUBLICATION_PATH,
    LEGACY_TWIN_PATH,
    MIGRATION_PATH,
    SINGLE_ROOT_MIGRATION_PATH,
    _complete_success,
    _configure_database,
    _extend_publication_foundation,
    _identity,
    _load_legacy_migrations,
    _query_result_for_work,
    _work_rows,
)
from tests.test_provider_directory_uhc_flex_practitioner_publication_postgres import (
    _prepare_publication_schema,
)


@pytest.fixture(autouse=True)
def _use_legacy_flex_profile_spec(monkeypatch):
    patch_legacy_flex_profile_spec(monkeypatch)


async def _install_candidate_migrations(engine, set_validation, dataset_candidates):
    """Install current storage APIs after the original schema contract."""
    if set_validation:
        bulk = load_migration(
            MIGRATION_PATH.with_name("20261005100000_rooted_graph_set_validation.py"),
            "rooted_graph_set_validation",
        )
        await run_migration(engine, bulk, "upgrade")
    if dataset_candidates:
        publication_candidates = load_migration(
            MIGRATION_PATH.with_name("20261005130000_provider_dataset_candidates.py"),
            "rooted_graph_publication_candidates",
        )
        await run_migration(engine, publication_candidates, "upgrade")


@asynccontextmanager
async def _lifecycle_scope(monkeypatch, *, request_failure_budget=True, set_validation=True, dataset_candidates=True):
    """Use isolated rooted inputs beside the selected genuine catalog migration edition."""
    if request_failure_budget and set_validation and dataset_candidates:
        async with _current_lifecycle_scope(monkeypatch) as context:
            async with rooted_generation_fixture(context, monkeypatch):
                yield context
        return
    url = database_url()
    schema_name = f"fhir_twin_test_{uuid.uuid4().hex}"
    schema = quoted(schema_name)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema_name)
    monkeypatch.setenv("DB_SCHEMA", schema_name)
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    migration = load_migration(MIGRATION_PATH, "rooted_graph_lifecycle_migration")
    single_root_migration = load_migration(
        SINGLE_ROOT_MIGRATION_PATH,
        "rooted_graph_lifecycle_single_root",
    )
    legacy_migrations = _load_legacy_migrations("rooted_graph_lifecycle_legacy")
    database = _configure_database(monkeypatch, url)
    connection = None
    try:
        await _prepare_publication_schema(engine, url, schema_name, schema, legacy_migrations)
        connection = await connect(url)
        await _extend_publication_foundation(connection, schema_name)
        await database.connect()
        registration = await register_provider_directory_rooted_graph_source(database=database)
        assert registration.endpoint_created and registration.source_created
        await run_migration(engine, migration, "upgrade")
        await run_migration(engine, single_root_migration, "upgrade")
        await _install_candidate_migrations(engine, set_validation, dataset_candidates)
        if request_failure_budget:
            from tests.provider_directory_fhir_failure_pg_support import install_request_failure_budget

            await install_request_failure_budget(engine, schema_name)
        replay = await register_provider_directory_rooted_graph_source(database=database)
        assert not replay.endpoint_created and not replay.source_created
        from tests.provider_directory_historical_publication_pg_support import historical_publication_scope

        with historical_publication_scope(monkeypatch):
            context = SimpleNamespace(
                database=database,
                connection=connection,
                engine=engine,
                migration=migration,
                schema=schema,
                schema_name=schema_name,
            )
            async with rooted_generation_fixture(context, monkeypatch):
                yield context
    finally:
        await database.disconnect()
        if connection is not None:
            await connection.close()
        await drop_schema(engine, schema_name)
        await engine.dispose()


@asynccontextmanager
async def _current_lifecycle_scope(monkeypatch):
    from process.uhc_flex_practitioner_registration import register_uhc_flex_practitioner_source
    from tests.provider_directory_specialized_source_postgres_support import specialized_source_scope
    from tests.test_provider_directory_uhc_flex_practitioner_publication_postgres import administrator_database

    async with specialized_source_scope(monkeypatch) as context:
        # Registration runs as the administrator, as the operator path does; the Source owner only reads it.
        administrator = administrator_database(context.engine)
        await register_uhc_flex_practitioner_source(database=administrator)
        registration = await register_provider_directory_rooted_graph_source(database=administrator)
        assert registration.endpoint_created and registration.source_created
        replay = await register_provider_directory_rooted_graph_source(database=administrator)
        assert not replay.endpoint_created and not replay.source_created
        context.migration = load_migration(MIGRATION_PATH, "rooted_graph_lifecycle_migration")
        yield context


async def _complete_error_acquisition(database: Database, current) -> None:
    error_identity = _identity(current, "baseline", "6", "7")
    await initialize_provider_directory_rooted_graph_acquisition(error_identity, database=database)
    work_records = await _work_rows(database, error_identity.acquisition_id)
    for work_index, work_record in enumerate(work_records):
        active_claim = await claim_provider_directory_rooted_graph_work(
            error_identity.acquisition_id,
            query_id=work_record.query_id,
            database=database,
        )
        assert active_claim is not None
        if work_index == 0:
            await complete_provider_directory_rooted_graph_error(
                active_claim, error_code="response_invalid", database=database
            )
        else:
            await complete_provider_directory_rooted_graph_result(
                active_claim,
                _query_result_for_work(active_claim, work_record.kind),
                database=database,
            )
    with pytest.raises(ProviderDirectoryRootedGraphStoreError):
        await claim_provider_directory_rooted_graph_census(error_identity, database=database)
    with pytest.raises(ProviderDirectoryRootedGraphStoreError):
        await seal_provider_directory_rooted_graph_acquisition(error_identity, database=database)


def _assert_matching_roots(baseline_summary, candidate_summary) -> None:
    assert candidate_summary.rooted_graph_sha256 == baseline_summary.rooted_graph_sha256
    assert candidate_summary.terminal_set_sha256 == baseline_summary.terminal_set_sha256
    assert baseline_summary.rooted_graph_complete is True
    assert baseline_summary.endpoint_collection_complete is False
    assert baseline_summary.endpoint_complete is False


async def _prove_mismatch(context, current) -> None:
    mismatch_baseline = _identity(current, "baseline", "4", "6")
    mismatch_candidate = _identity(current, "candidate", "5", "6")
    await _complete_success(context.database, mismatch_baseline)
    await _complete_success(context.database, mismatch_candidate, missing_http_status=410)
    with pytest.raises(ProviderDirectoryRootedGraphTwinError) as mismatch:
        await admit_provider_directory_rooted_graph_twins(
            mismatch_baseline.acquisition_id,
            mismatch_candidate.acquisition_id,
            database=context.database,
        )
    assert mismatch.value.code == "mismatch"
    assert (
        await context.database.scalar(
            f'SELECT count(*) FROM "{context.rooted_input_schema}".provider_directory_rooted_graph_twin_attempt WHERE matched IS FALSE'
        )
        == 1
    )
    assert (
        await context.database.scalar(
            f'SELECT count(*) FROM "{context.rooted_input_schema}".'
            "provider_directory_rooted_graph_twin_admission WHERE "
            "publication_acquisition_id = :acquisition_id",
            acquisition_id=mismatch_candidate.acquisition_id,
        )
        == 0
    )


async def _publish_generation(context, current, run_digits, intent_digit):
    baseline = _identity(current, "baseline", run_digits[0], intent_digit)
    candidate = _identity(current, "candidate", run_digits[1], intent_digit)
    baseline_summary = await _complete_success(context.database, baseline)
    candidate_summary = await _complete_success(context.database, candidate)
    _assert_matching_roots(baseline_summary, candidate_summary)
    admission = await admit_provider_directory_rooted_graph_twins(
        baseline.acquisition_id,
        candidate.acquisition_id,
        database=context.database,
    )
    assert admission.publication_acquisition_id == candidate.acquisition_id
    published = await publish_provider_directory_rooted_graph_dataset(
        candidate.acquisition_id, database=context.database, batch_size=4
    )
    assert published.replayed is False
    assert published.readiness.previous_dataset_id == current.dataset_id
    return baseline, baseline_summary, candidate, published


async def _prove_first_generation(context, current):
    baseline = _identity(current, "baseline", "1", "3")
    candidate = _identity(current, "candidate", "2", "3")
    baseline_summary = await _complete_success(
        context.database,
        baseline,
        reclaim_connection=context.connection,
        schema_name=context.schema_name,
    )
    candidate_summary = await _complete_success(context.database, candidate)
    _assert_matching_roots(baseline_summary, candidate_summary)
    await assert_missing_terminal_witnesses(context.connection, context.schema_name)
    await assert_witness_immutability(context.connection, context.schema_name)
    await _complete_error_acquisition(context.database, current)
    await _prove_mismatch(context, current)
    admission = await admit_provider_directory_rooted_graph_twins(
        baseline.acquisition_id,
        candidate.acquisition_id,
        database=context.database,
    )
    published = await publish_provider_directory_rooted_graph_dataset(
        admission.publication_acquisition_id,
        database=context.database,
        batch_size=4,
    )
    assert published.readiness.resource_counts == {
        "Practitioner": 1,
        "PractitionerRole": 1,
        "OrganizationAffiliation": 0,
        "Organization": 1,
        "Location": 0,
        "HealthcareService": 0,
        "InsurancePlan": 1,
        "Endpoint": 0,
    }
    replay = await publish_provider_directory_rooted_graph_dataset(candidate.acquisition_id, database=context.database)
    assert replay.replayed and replay.readiness == published.readiness
    return baseline, baseline_summary, published


async def _prove_stale_and_legacy(context, rooted_current, previous_ids) -> None:
    stale_baseline = _identity(rooted_current, "baseline", "a", "5")
    stale_candidate = _identity(rooted_current, "candidate", "b", "5")
    await _complete_success(context.database, stale_baseline)
    await _complete_success(context.database, stale_candidate)
    legacy_current = await _publish_legacy_root(context.database, "2" * 64)
    assert legacy_current.variant == "uhc_flex_practitioner"
    assert legacy_current.dataset_id not in previous_ids
    with pytest.raises(ProviderDirectoryRootedGraphTwinError) as stale:
        await admit_provider_directory_rooted_graph_twins(
            stale_baseline.acquisition_id,
            stale_candidate.acquisition_id,
            database=context.database,
        )
    assert stale.value.code == "stale"
    assert (
        await context.database.scalar(
            f'SELECT count(*) FROM "{context.rooted_input_schema}".'
            "provider_directory_rooted_graph_twin_admission WHERE "
            "publication_acquisition_id = :acquisition_id",
            acquisition_id=stale_candidate.acquisition_id,
        )
        == 0
    )


async def _admit_fixture_twins(context, current):
    """Validate real matching acquisitions before the unsupported direct-publication attempt."""
    baseline = _identity(current, "baseline", "1", "3")
    candidate = _identity(current, "candidate", "2", "3")
    baseline_summary = await _complete_success(context.database, baseline)
    candidate_summary = await _complete_success(context.database, candidate)
    _assert_matching_roots(baseline_summary, candidate_summary)
    admission = await admit_provider_directory_rooted_graph_twins(
        baseline.acquisition_id, candidate.acquisition_id, database=context.database
    )
    assert admission.publication_acquisition_id == candidate.acquisition_id
    return baseline, baseline_summary, candidate


async def _canonical_header_snapshot(context):
    """Capture logical header data independently of the refused publication entry point."""
    return [
        await context.connection.fetchval(
            f"SELECT jsonb_agg(to_jsonb(header) ORDER BY dataset_id) FROM {context.schema}.{table} header"
        )
        for table in (
            "provider_directory_endpoint_dataset",
            "provider_directory_rooted_graph_dataset",
            "provider_directory_uhc_flex_practitioner_dataset",
        )
    ]


async def _assert_direct_publication_refused(context, acquisition_id):
    before = await _canonical_header_snapshot(context)
    with pytest.raises(RuntimeError, match="prepared named generation through the Source operator"):
        await publish_provider_directory_rooted_graph_dataset(acquisition_id, database=context.database, batch_size=4)
    assert await _canonical_header_snapshot(context) == before
    assert (
        await context.connection.fetchval(
            f"SELECT count(*) FROM {context.schema}.provider_directory_endpoint_dataset WHERE is_current "
            "AND endpoint_id IN ($1,$2)",
            exact_uhc_dataset_pair().legacy_endpoint_id,
            exact_uhc_dataset_pair().rooted_endpoint_id,
        )
        == 1
    )


@pytest.mark.asyncio
async def test_rooted_direct_publication_refuses_after_validated_twins(monkeypatch):
    """Retain native acquisition validation while direct publication leaves the current pointer unchanged."""
    async with _lifecycle_scope(monkeypatch) as context:
        current = await _publish_legacy_root(context.database)
        baseline, baseline_summary, candidate = await _admit_fixture_twins(context, current)
        await assert_missing_terminal_witnesses(context.connection, context.rooted_input_schema)
        await _complete_error_acquisition(context.database, current)
        await _prove_mismatch(context, current)
        await _assert_direct_publication_refused(context, candidate.acquisition_id)
        assert await _locked_exact_current(context.database) == current
        assert await initialize_provider_directory_rooted_graph_acquisition(baseline, database=context.database) == 0
        replayed = await seal_provider_directory_rooted_graph_acquisition(baseline, database=context.database)
        assert replayed.rooted_graph_sha256 == baseline_summary.rooted_graph_sha256


@pytest.mark.asyncio
async def test_official_rotation_allows_stale_legacy_replacement(
    monkeypatch,
) -> None:
    async with _current_lifecycle_scope(monkeypatch) as context:
        await prove_stale_legacy_replacement(context)


@pytest.mark.asyncio
async def test_rooted_direct_publication_refusal_preserves_rotated_parent(monkeypatch):
    """Reject stale native admission and unsupported direct publication without replacing the new parent."""
    async with _lifecycle_scope(monkeypatch) as context:
        current = await _publish_legacy_root(context.database)
        baseline, _, candidate = await _admit_fixture_twins(context, current)
        replacement = await _publish_legacy_root(context.database, "2" * 64)
        assert replacement.dataset_id != current.dataset_id
        with pytest.raises(ProviderDirectoryRootedGraphTwinError) as refused:
            await admit_provider_directory_rooted_graph_twins(
                baseline.acquisition_id, candidate.acquisition_id, database=context.database
            )
        assert refused.value.code == "stale"
        await _assert_direct_publication_refused(context, candidate.acquisition_id)
        assert await _locked_exact_current(context.database) == replacement
