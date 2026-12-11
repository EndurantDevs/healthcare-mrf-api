# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native logical artifact revisions, candidate closure and batched address follow-ups in disposable storage."""

import asyncio
import importlib
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from db.connection import Database
from process import provider_directory_artifact_bundle_preparation as artifacts
from process import provider_directory_generic_source_artifacts as source_artifacts
from process.entity_address_cutover_contract import postgres_sqlstate
from tests.provider_directory_entities_postgres_support import _database_url
from tests.test_entity_address_named_edition_postgres import _hold_named_source_on_its_endpoint, _named_edition
from tests.test_provider_directory_published_replacement_recipe_postgres import (
    _assert_addresses,
    _recipe_case,
    _rows,
)

fhir = importlib.import_module("process.provider_directory_fhir")
native = importlib.import_module("process.entity_address_unified")


def _database(url):
    engine = create_async_engine(url, pool_size=1, max_overflow=0)
    return Database(engine=engine, session_factory=async_sessionmaker(engine, expire_on_commit=False))


async def _create_accounts(administrator, schema, account_by_purpose):
    async with administrator.begin() as connection:
        for role, credential, _database in account_by_purpose.values():
            await connection.execute(
                text(f"CREATE ROLE \"{role}\" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{credential}'")
            )
        owner = account_by_purpose["owner"][0]
        await connection.execute(text(f'CREATE SCHEMA "{schema}" AUTHORIZATION "{owner}"'))
        for role, _password, _database in account_by_purpose.values():
            await connection.execute(text(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role}"'))


async def _remove_accounts(administrator, schema, account_by_purpose):
    for _role, _password, database in account_by_purpose.values():
        await database.disconnect()
    roles = [role for role, _password, _database in account_by_purpose.values()]
    async with administrator.begin() as connection:
        await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        for role in roles:
            await connection.execute(text(f'DROP ROLE IF EXISTS "{role}"'))
        assert not await connection.scalar(
            text("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=ANY(CAST(:roles AS text[])))"), {"roles": roles}
        )
        assert await connection.scalar(text("SELECT to_regnamespace(:schema)"), {"schema": schema}) is None


@asynccontextmanager
async def _artifact_case(monkeypatch):
    url = _database_url()
    token = uuid4().hex
    schema = "artifact_revision_" + token
    administrator = create_async_engine(url)
    account_by_purpose = {}
    for purpose in ("owner", "writer", "reader"):
        role, credential = "artifact_" + purpose + "_" + token[:16], uuid4().hex
        account_by_purpose[purpose] = (role, credential, _database(url.set(username=role, password=credential)))
    try:
        await _create_accounts(administrator, schema, account_by_purpose)
        database = account_by_purpose["owner"][2]
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        monkeypatch.setenv("DB_SCHEMA", schema)
        await _create_revision_state(database, schema)
        yield SimpleNamespace(schema=schema, database=database, accounts=account_by_purpose)
    finally:
        try:
            await _remove_accounts(administrator, schema, account_by_purpose)
        finally:
            await administrator.dispose()


async def _create_revision_state(database, schema):
    await database.status(
        f'CREATE TABLE "{schema}".address_alias_artifact_state_v1 '
        "(artifact_name text PRIMARY KEY,generation bigint NOT NULL,updated_at timestamptz NOT NULL)"
    )
    await database.status(
        f'CREATE TABLE "{schema}".address_alias_state_v1 '
        "(singleton boolean PRIMARY KEY,schema_version smallint,active_ruleset_version smallint,generation bigint)"
    )
    await database.status(
        f'INSERT INTO "{schema}".address_alias_state_v1 VALUES (true,:schema_version,:ruleset,0)',
        schema_version=fhir.address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION,
        ruleset=fhir.address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION,
    )


async def _no_indexes(_schema, _stage):
    return None


async def _stage(case, target, alias_generation=None):
    publication = await artifacts.artifact_publication(fhir, case.schema, target)
    return fhir.ProviderDirectoryPreparedArtifactStage(
        schema=case.schema,
        stage_table="candidate",
        target_relation=target,
        rename_stage_indexes=_no_indexes,
        build_fence=fhir.ProviderDirectoryArtifactBuildFence(
            target_name=(case.schema, target), target_publication=publication, alias_generation=alias_generation
        ),
    )


async def _create_target(case, target, alias_generation=None):
    for name, marker in ((target, "original"), ("candidate", "replacement")):
        await case.database.status(f'CREATE TABLE "{case.schema}"."{name}" (marker text PRIMARY KEY)')
        await case.database.status(f'INSERT INTO "{case.schema}"."{name}" VALUES (:marker)', marker=marker)
    stage = await _stage(case, target, alias_generation)
    async with case.database.transaction():
        await fhir._record_address_alias_artifact_generation(stage)
    return await _stage(case, target, alias_generation)


async def _publish(case, stage):
    await artifacts.assert_artifact_build_fence(fhir, stage)
    await case.database.status(f'ALTER TABLE "{case.schema}"."{stage.target_relation}" RENAME TO previous')
    await case.database.status(f'ALTER TABLE "{case.schema}".candidate RENAME TO "{stage.target_relation}"')
    await fhir._record_address_alias_artifact_generation(stage)


@pytest.mark.asyncio
@pytest.mark.parametrize("alias_generation", [0, 7])
async def test_same_name_same_alias_republication_rejects_stale_fence(monkeypatch, alias_generation):
    async with _artifact_case(monkeypatch) as case:
        await case.database.status(
            f'UPDATE "{case.schema}".address_alias_state_v1 SET generation=:generation', generation=alias_generation
        )
        target = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        stage = await _create_target(case, target, alias_generation)
        before = await artifacts.address_overlay_publication(fhir, case.schema)
        async with case.database.transaction():
            await _publish(case, stage)
        after = await artifacts.address_overlay_publication(fhir, case.schema)
        assert before[0] == after[0] == alias_generation and after[1] > before[1]
        assert await case.database.scalar(f'SELECT marker FROM "{case.schema}"."{target}"') == "replacement"
        with pytest.raises(fhir.ProviderDirectoryArtifactBuildStale):
            async with case.database.transaction():
                await artifacts.assert_artifact_build_fence(fhir, stage)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["alias", "published_overlay", "scratch_overlay"])
async def test_corroboration_refuses_changed_overlay_inputs_and_keeps_serving(monkeypatch, change):
    async with _artifact_case(monkeypatch) as case:
        database, schema = case.database, case.schema
        target_relation = fhir.PROVIDER_DIRECTORY_ADDRESS_CORROBORATION_VIEW
        stage = await _create_target(case, target_relation, 0)
        overlay = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        dependency = "prepared_overlay" if change == "scratch_overlay" else overlay
        await database.status(f'CREATE TABLE "{schema}"."{dependency}" (marker text)')
        if change != "scratch_overlay":
            async with database.transaction():
                await fhir._record_address_alias_artifact_generation(await _stage(case, overlay, 0))
        token = fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.set({overlay: dependency})
        try:
            build_fence = await artifacts.capture_address_corroboration_fence(
                fhir, schema, target_relation, ["source_example"], stage.build_fence
            )
        finally:
            fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.reset(token)
        stage = replace(stage, build_fence=build_fence)
        async with database.transaction():
            await artifacts.assert_artifact_build_fence(fhir, stage)
        if change == "alias":
            await database.status(f'UPDATE "{schema}".address_alias_state_v1 SET generation=1')
            expected = "address_alias_generation"
        elif change == "published_overlay":
            async with database.transaction():
                await fhir._record_address_alias_artifact_generation(await _stage(case, overlay, 0))
            expected = "dependency_relation"
        else:
            await database.status(f'DROP TABLE "{schema}"."{dependency}" RESTRICT')
            expected = "dependency_relation"
        with pytest.raises(fhir.ProviderDirectoryArtifactBuildStale, match=expected):
            async with database.transaction():
                await artifacts.assert_artifact_build_fence(fhir, stage)
        assert await database.scalar(f'SELECT marker FROM "{schema}"."{target_relation}"') == "original"
        assert await database.scalar(f'SELECT marker FROM "{schema}".candidate') == "replacement"


@pytest.mark.asyncio
async def test_rollback_restores_publication_revision_and_prior_fence(monkeypatch):
    async with _artifact_case(monkeypatch) as case:
        stage = await _create_target(case, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, 0)
        before = stage.build_fence.target_publication
        with pytest.raises(RuntimeError, match="rollback"):
            async with case.database.transaction():
                await _publish(case, stage)
                assert await artifacts.artifact_publication(fhir, case.schema, stage.target_relation) != before
                raise RuntimeError("rollback")
        assert await artifacts.artifact_publication(fhir, case.schema, stage.target_relation) == before
        assert await case.database.scalar(f'SELECT marker FROM "{case.schema}"."{stage.target_relation}"') == "original"
        async with case.database.transaction():
            await artifacts.assert_artifact_build_fence(fhir, stage)


@pytest.mark.asyncio
@pytest.mark.parametrize("alias_generation", [None, 0])
async def test_nonaligned_artifact_publication_advances_monotonic_revision(monkeypatch, alias_generation):
    async with _artifact_case(monkeypatch) as case:
        stage = await _create_target(case, "provider_directory_network", alias_generation)
        await case.database.status(
            f"UPDATE \"{case.schema}\".address_alias_artifact_state_v1 SET updated_at='2100-01-01 00:00:00+00'"
        )
        before = await artifacts.artifact_publication(fhir, case.schema, stage.target_relation)
        stage = replace(stage, build_fence=replace(stage.build_fence, target_publication=before))
        async with case.database.transaction():
            await _publish(case, stage)
        after = await artifacts.artifact_publication(fhir, case.schema, stage.target_relation)
        assert before[0] is after[0] is True
        assert after[1][0] == before[1][0] == "0" and after[1][1] > before[1][1]


@pytest.mark.asyncio
@pytest.mark.parametrize("target", [fhir.profile_artifact.PROFILE_TABLE, fhir.profile_artifact.PROFILE_EVIDENCE_TABLE])
async def test_profile_publication_uses_profile_generation_without_alias_revision(monkeypatch, target):
    async with _artifact_case(monkeypatch) as case:
        await case.database.status(f'CREATE TABLE "{case.schema}"."{target}" (marker text)')
        state = fhir._provider_directory_profile_serving_generation_ref(case.schema)
        await case.database.status(
            f"CREATE TABLE {state} (singleton_key text PRIMARY KEY,generation_id text NOT NULL,updated_at timestamptz)"
        )
        await case.database.status(
            f"INSERT INTO {state} VALUES ('global',:generation,clock_timestamp())", generation="a" * 64
        )
        stage = await _stage(case, target)
        async with case.database.transaction():
            await fhir._record_address_alias_artifact_generation(stage)
            await artifacts.assert_artifact_build_fence(fhir, stage)
        assert not await case.database.scalar(
            f'SELECT EXISTS(SELECT FROM "{case.schema}".address_alias_artifact_state_v1)'
        )
        await case.database.status(f"UPDATE {state} SET generation_id=:generation", generation="b" * 64)
        current = await artifacts.artifact_publication(fhir, case.schema, target)
        assert current[1][0] == "b" * 64
        with pytest.raises(fhir.ProviderDirectoryArtifactBuildStale):
            async with case.database.transaction():
                await artifacts.assert_artifact_build_fence(fhir, stage)


async def _denied(database, statement):
    with pytest.raises(DBAPIError) as failure:
        async with database.transaction():
            await database.status(statement)
    assert postgres_sqlstate(failure.value) == "42501"


@pytest.mark.asyncio
async def test_frozen_candidate_denies_native_writes_while_live_reader_stays_pinned(monkeypatch):
    async with _artifact_case(monkeypatch) as case:
        database, schema = case.database, case.schema
        writer_role, _password, writer = case.accounts["writer"]
        reader_role, _password, reader = case.accounts["reader"]
        await _create_target(case, "provider_directory_network")
        await database.status(f'GRANT SELECT ON "{schema}".provider_directory_network TO "{reader_role}"')
        await database.status(f'GRANT SELECT,INSERT,UPDATE,DELETE,TRUNCATE ON "{schema}".candidate TO "{writer_role}"')
        await writer.status(f"UPDATE \"{schema}\".candidate SET marker='prepared'")
        async with reader.transaction():
            await reader.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"
            async with asyncio.timeout(2):
                await artifacts.freeze_artifact_stage(fhir, schema, "candidate")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"
        for account in (database, writer):
            for statement in (
                f"INSERT INTO \"{schema}\".candidate VALUES ('late')",
                f"UPDATE \"{schema}\".candidate SET marker='late'",
                f'DELETE FROM "{schema}".candidate',
                f'TRUNCATE "{schema}".candidate',
            ):
                await _denied(account, statement)
        assert await database.scalar(f'SELECT marker FROM "{schema}".candidate') == "prepared"


async def _require_pending_writer_refusal(case):
    database, schema = case.database, case.schema
    async with asyncio.timeout(1):
        with pytest.raises(DBAPIError) as failure:
            await artifacts.freeze_artifact_stage(fhir, schema, "candidate")
    assert postgres_sqlstate(failure.value) == "55P03"
    await database.status(f"INSERT INTO \"{schema}\".candidate VALUES ('not_frozen')")
    await database.status(f"DELETE FROM \"{schema}\".candidate WHERE marker='not_frozen'")


@pytest.mark.asyncio
async def test_pending_writer_refuses_freeze_without_partial_revocation_then_rolls_back(monkeypatch):
    async with _artifact_case(monkeypatch) as case:
        database, schema = case.database, case.schema
        writer_role, _credential, writer = case.accounts["writer"]
        reader_role, _credential, reader = case.accounts["reader"]
        await _create_target(case, "provider_directory_network")
        await database.status(f'GRANT SELECT ON "{schema}".provider_directory_network TO "{reader_role}"')
        await database.status(f'GRANT SELECT,INSERT,UPDATE,DELETE,TRUNCATE ON "{schema}".candidate TO "{writer_role}"')
        async with reader.transaction():
            await reader.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"
            with pytest.raises(RuntimeError, match="writer rollback"):
                async with writer.transaction():
                    await writer.status(f"UPDATE \"{schema}\".candidate SET marker='pending'")
                    await _require_pending_writer_refusal(case)
                    await writer.status(f"INSERT INTO \"{schema}\".candidate VALUES ('still_writable')")
                    await writer.status(f"DELETE FROM \"{schema}\".candidate WHERE marker='still_writable'")
                    await writer.status(f'TRUNCATE "{schema}".candidate')
                    raise RuntimeError("writer rollback")
            assert await database.scalar(f'SELECT marker FROM "{schema}".candidate') == "replacement"
            await artifacts.freeze_artifact_stage(fhir, schema, "candidate")
            await _denied(database, f"UPDATE \"{schema}\".candidate SET marker='late'")
            await _denied(writer, f"INSERT INTO \"{schema}\".candidate VALUES ('late')")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"


@pytest.mark.asyncio
async def test_native_owner_can_lock_and_publish_frozen_candidate_without_reopening_writes(monkeypatch):
    async with _artifact_case(monkeypatch) as case:
        database, schema = case.database, case.schema
        reader_role, _credential, reader = case.accounts["reader"]
        stage = await _create_target(case, "provider_directory_network")
        await database.status(f'GRANT SELECT ON "{schema}".provider_directory_network TO "{reader_role}"')
        async with reader.transaction():
            await reader.status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"
            await artifacts.freeze_artifact_stage(fhir, schema, "candidate")
            assert await reader.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "original"
        await _denied(database, f"INSERT INTO \"{schema}\".candidate VALUES ('late')")
        await _denied(database, f"UPDATE \"{schema}\".candidate SET marker='late'")
        async with database.transaction():
            await database.status(f'LOCK TABLE "{schema}".candidate IN ACCESS EXCLUSIVE MODE NOWAIT')
            await _publish(case, stage)
            assert await database.scalar(f'SELECT marker FROM "{schema}".provider_directory_network') == "replacement"
        assert await database.scalar(f'SELECT marker FROM "{schema}".previous') == "original"
        await _denied(database, f"UPDATE \"{schema}\".provider_directory_network SET marker='late'")


_FOLLOWUP_PREFIX = "provider_directory_dataset_followup_"
_PUBLICATION_FIELDS = ("source_id", "endpoint_id", "dataset_id", "dataset_hash", "parent_run_id")
_PUBLICATIONS = [
    dict(zip(_PUBLICATION_FIELDS, identity, strict=True))
    for identity in (
        ("source_no_current", "endpoint_unpublished", "dataset_unpublished", "c" * 64, "peer_location_by_field-root"),
        ("source_primary", "endpoint_shared", "dataset_shared", "b" * 64, "root-shared"),
    )
]
_SOURCE_IDS = [publication["source_id"] for publication in _PUBLICATIONS]


def _batch(stage, publications=_PUBLICATIONS):
    return {
        _FOLLOWUP_PREFIX + "version": 1,
        _FOLLOWUP_PREFIX + "stage": stage,
        _FOLLOWUP_PREFIX + "attempt": 1,
        _FOLLOWUP_PREFIX + "publications": publications,
    }


def _refresh_task():
    return {
        **_batch(
            "entity_address_unified",
            [{**publication, "overlay_run_id": "overlay-batch"} for publication in _PUBLICATIONS],
        ),
        "refresh_mode": "provider-directory-partial",
        "provider_directory_source_ids": _SOURCE_IDS,
        "provider_directory_partial_scope": "latest-run",
        "serving_only_refresh": True,
        "publish": True,
        "test_mode": False,
        "run_id": "address-batch",
    }


async def _publish_batch(case):
    return await case.directory._publish_provider_directory_dataset_artifacts(
        run_id=None,
        metrics=_batch("address_overlay"),
        source_ids=_SOURCE_IDS,
        publish_corroboration=False,
        publish_artifacts_targets={"address_overlay"},
    )


async def _overlay_runs_by_source(case):
    return await case.database.scalar(
        "SELECT jsonb_object_agg(source_id,runs) FROM (SELECT source_id,array_agg(DISTINCT last_seen_run_id) runs "
        f"FROM {case.schema}.provider_directory_address_overlay GROUP BY source_id) sources"
    )


async def _refresh_batch(case):
    job_by_field = {}
    await native.startup(job_by_field)
    job_by_field["import_date"] = "pdn" + uuid4().hex[:20]
    await native.process_entity_address_unified_data(job_by_field, _refresh_task())
    return job_by_field


async def _bind_second_publication(case):
    """Describe the peer dataset as its own source's publication, ready to move into an edition."""
    resource_types = ["Location", "Organization", "Practitioner", "PractitionerRole"]
    metadata = dict(
        source_ids=["source_no_current"], selected_resources=resource_types, expected_resources=resource_types
    )
    await case.database.status(
        f"UPDATE {case.schema}.provider_directory_endpoint_dataset SET is_current=true,"
        "publication_metadata_json=CAST(:metadata AS json) WHERE dataset_id='dataset_unpublished'",
        metadata=json.dumps(metadata),
    )
    await case.database.status(
        f"UPDATE {case.schema}.provider_directory_source SET metadata_json=(metadata_json::jsonb || "
        "CAST(:metadata AS jsonb))::json WHERE source_id='source_no_current'",
        metadata=json.dumps(
            dict(
                provider_directory_supported_resources=resource_types,
                provider_directory_fully_enumerable_resources=resource_types,
            )
        ),
    )
    # A stale serving row proves that the second source is rebuilt too, not only carried over.
    await case.database.status(
        f"UPDATE {case.schema}.provider_directory_address_overlay SET last_seen_run_id='superseded-root' "
        "WHERE source_id='source_no_current'"
    )


@pytest.mark.asyncio
async def test_two_publications_share_one_overlay_and_one_refresh(monkeypatch):
    """Both sources are rebuilt, and the refresh holds each one's publication until its commit."""
    async with _recipe_case(monkeypatch, archive_complete=True) as case:
        served_rows = await _rows(case, "entity_address_unified")
        unrelated = next(address for address in served_rows if address["npi"] == 1000000004)
        await _hold_named_source_on_its_endpoint(case)
        await _bind_second_publication(case)
        async with (
            _named_edition(case, "dataset_shared", "endpoint_shared", legacy_dataset_id="dataset_serving"),
            _named_edition(case, "dataset_unpublished", "endpoint_unpublished", legacy_dataset_id="none"),
        ):
            metrics = await _publish_batch(case)
            assert metrics["address_overlay"]["source_ids"] == _SOURCE_IDS
            assert metrics["artifact_dataset_ids"] == ["dataset_shared", "dataset_unpublished"]
            assert metrics["artifact_dataset_evidence_run_ids"] == ["peer_location_by_field-root", "root-shared"]
            assert await _overlay_runs_by_source(case) == {
                "source_primary": ["root-shared"],
                "source_no_current": ["peer_location_by_field-root"],
            }

            job_by_field = await _refresh_batch(case)
            context = job_by_field["context"]
            publications = context["partial_provider_directory_publications"]
            assert [publication["dataset_id"] for publication in publications] == [
                "dataset_unpublished",
                "dataset_shared",
            ]
            changed_publications = [dict(publications[0], dataset_id="dataset_serving"), publications[1]]
            with pytest.raises(RuntimeError, match="address_source_fence_changed"):
                async with case.database.transaction():
                    await source_artifacts.lock_address_source_fence(
                        case.directory,
                        case.database,
                        case.schema,
                        {**context, "partial_provider_directory_publications": changed_publications},
                    )
            await native.publish_entity_address_unified_generation(job_by_field)
            await _assert_addresses(case, unrelated)


@pytest.mark.asyncio
async def test_one_superseded_publication_stops_the_whole_batch(monkeypatch):
    """A batch never publishes when one of its sources has moved on; the overlay stays as it was."""
    async with _recipe_case(monkeypatch, archive_complete=True) as case:
        await _hold_named_source_on_its_endpoint(case)
        await _bind_second_publication(case)
        before = await _rows(case, "provider_directory_address_overlay")
        stale_publications = [dict(_PUBLICATIONS[0], dataset_hash="d" * 64), _PUBLICATIONS[1]]
        async with (
            _named_edition(case, "dataset_shared", "endpoint_shared", legacy_dataset_id="dataset_serving"),
            _named_edition(case, "dataset_unpublished", "endpoint_unpublished", legacy_dataset_id="none"),
        ):
            with pytest.raises(case.directory.ProviderDirectoryArtifactBuildStale, match="selection_changed"):
                await case.directory._publish_provider_directory_dataset_artifacts(
                    run_id=None,
                    metrics=_batch("address_overlay", stale_publications),
                    source_ids=_SOURCE_IDS,
                    publish_corroboration=False,
                    publish_artifacts_targets={"address_overlay"},
                )
        assert await _rows(case, "provider_directory_address_overlay") == before
