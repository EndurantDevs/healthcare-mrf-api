# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Run each staging/publication contract with PostgreSQL enforcing the published grants."""

import asyncio
import runpy
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, text
from sqlalchemy.exc import DBAPIError

from alembic import migration, operations
from api import serving_epochs
from db.models import CodeCatalog, CodeCrosswalk, PricingProcedure
from process import reference_family_archive as native
from process import scoped_catalog_named_storage as storage
from process import shared_catalog_writer_handoff as handoffs
from process import shared_catalog_writer_publication as writer_publication
from process import shared_catalog_writer_stage as stage
from process.ext.utils import make_class
from process.scoped_catalog_named_cutover import rollback
from process.scoped_catalog_publisher import ManagedAttempt, run_publisher
from tests.test_named_scoped_catalog_postgres import _resources


def install_companion_generation(sync):
    """Install the normal migration on the disposable source schema."""
    module = runpy.run_path("alembic/versions/20261210040000_catalog_writer_generation.py")
    with operations.Operations.context(migration.MigrationContext.configure(sync)):
        module["upgrade"]()


async def _install_slot(actors, schema):
    """Apply the migration and ordinary PostgreSQL grants used by these workers."""
    async with actors.engine.begin() as conn:
        await conn.execute(text(f'GRANT CREATE ON SCHEMA "{schema}" TO "{actors.roles["builder"]}"'))
        slot = f'"{schema}".catalog_writer_generation'

        await conn.run_sync(install_companion_generation)
        await conn.run_sync(install_companion_generation)
        await conn.execute(
            text(
                f'CREATE INDEX "custom reading index" ON "{schema}".code_catalog (lower(code) DESC) '
                "INCLUDE (display_name) WHERE source IS NOT NULL"
            )
        )
        await conn.execute(text(f'GRANT SELECT ON {slot} TO "{actors.roles["builder"]}"'))
        await conn.execute(text(f'GRANT SELECT, UPDATE (generation) ON {slot} TO "{actors.roles["publisher"]}"'))
        metadata = MetaData()
        CodeCrosswalk.__table__.to_metadata(metadata, schema=schema)
        await conn.run_sync(metadata.create_all)
        await conn.execute(text(f'ALTER TABLE "{schema}".code_crosswalk OWNER TO "{actors.roles["owner"]}"'))
        await conn.execute(text(f'GRANT SELECT ON "{schema}".code_crosswalk TO "{actors.roles["builder"]}"'))


async def _seed_input(actors, importer, schema, stages):
    """Create the producer's normal staged models and a representative contribution."""
    async with actors.builder.begin() as session:
        raw = await session.connection()
        metadata = MetaData()
        for model in stages:
            model.__table__.to_metadata(metadata, schema=schema, name=stages[model].__tablename__)
        await raw.run_sync(metadata.create_all)
        if importer in {"claims-pricing", "claims-procedures"}:
            await session.execute(
                text(
                    f'INSERT INTO "{schema}"."{stages[PricingProcedure].__tablename__}" '
                    "(procedure_code,reported_code,service_description) VALUES (10,'D1234','Dental')"
                )
            )
        if importer == "clinical-reference":
            await session.execute(
                text(
                    f'INSERT INTO "{schema}"."{stages[CodeCatalog].__tablename__}" '
                    "(code_system,code,source) VALUES ('RXNORM','X1','nlm_rxnorm')"
                )
            )


async def _create_run(actors, schema, run_id, importer):
    """Register one managed run that will prepare a handoff."""
    async with actors.publisher.begin() as session:
        await session.execute(
            text(
                f'INSERT INTO "{schema}".import_run (run_id,engine,importer,node_id,status,progress,params,metrics) '
                "VALUES (:run,'healthcare-mrf-api',:importer,'local','running',"
                """'{"attempt_id":"sample","attempt_started_at":"2026-01-01T00:00:00+00:00"}','{}','{}')"""
            ),
            {"run": run_id, "importer": importer},
        )


async def _prepare(actors, schema, run_id, importer, stages, source_schema):
    """Exercise recovery when acquisition loses its commit response."""

    async def materialize(session, target):
        if importer == "drug-claims":
            await session.execute(
                text(
                    f'INSERT INTO "{target}".code_catalog (code_system,code,source) '
                    "VALUES ('HP_RX','RX1','cms_partd_provider_drug')"
                )
            )
        return {"import_id": "sample"}

    pending_failures = [ConnectionResetError("lost commit response")]

    @asynccontextmanager
    async def transaction():
        """Lose the first commit response and permit a normal outcome reread."""
        async with actors.builder.begin() as session:
            yield session
        if pending_failures:
            raise pending_failures.pop()

    database = SimpleNamespace(transaction=transaction)
    pending = await stage.prepare_source(
        database, schema, run_id, {importer}, stages, materialize, source_schema=source_schema
    )
    handoff = pending[handoffs.METRIC]
    assert not pending_failures
    async with actors.builder.begin() as session:
        assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) == 1
    return handoff


async def _replay_source_finalizer(monkeypatch, actors, importer, handoff):
    """Retry the real finalizer after its input manifest has been cleaned."""
    from importlib import import_module

    if importer == "clinical-reference":
        return
    name = "drug_claims" if importer == "drug-claims" else "claims_pricing"
    module = import_module("process." + name)
    finalize = getattr(module, name + "_finalize")
    task_by_field = {
        "run_id": handoff["run_id"],
        "schema": handoff["schema_name"],
        "manifest_path": "/removed/manifest.json",
    }
    with monkeypatch.context() as patch:
        patch.setattr(module, "db", SimpleNamespace(transaction=actors.builder.begin))
        patch.setattr(module, "ensure_database", AsyncMock())
        replay = await finalize({}, task_by_field)
    assert replay[handoffs.METRIC] == handoff
    assert replay["status"] == "finalizing"


def _attempt(handoff):
    """Prepare the same fixed logical selectors as the worker launcher."""
    gen = handoffs.job_generation(handoff)
    return ManagedAttempt(
        handoff["run_id"],
        handoff["attempt_id"],
        handoff["attempt_started_at"],
        "local",
        gen["local_lineage_id"],
        gen["local_generation"],
    )


async def _assert_published(actors, schema, groups, handoff):
    """Prove the published heaps serve through the ordinary read-only account."""
    async with actors.builder.begin() as session:
        assert await session.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) > 1
        for name in ("code_catalog", *(model.__tablename__ for model in groups)):
            assert await session.scalar(
                text(
                    "SELECT has_table_privilege(current_user,:rel,'SELECT') AND "
                    "NOT has_table_privilege(current_user,:rel,'INSERT,UPDATE,DELETE,TRUNCATE')"
                ),
                {"rel": f'"{schema}"."{name}"'},
            )
        assert await session.scalar(text("SELECT to_regnamespace(:name) IS NULL"), {"name": handoff["input_schema"]})

    async with actors.publisher.begin() as session:
        for name in ("code_catalog", *(model.__tablename__ for model in groups)):
            relation = f'"{schema}"."{name}"'
            assert await session.scalar(
                text(
                    "SELECT has_table_privilege(current_user,:rel,'MAINTAIN') AND "
                    "NOT has_table_privilege(current_user,:rel,'INSERT,UPDATE,DELETE,TRUNCATE')"
                ),
                {"rel": relation},
            )
            await session.execute(text(f"LOCK TABLE {relation} IN ACCESS EXCLUSIVE MODE NOWAIT"))

    with pytest.raises(DBAPIError) as denied:
        async with actors.builder.begin() as session:
            await session.execute(text(f'DELETE FROM "{schema}".code_catalog WHERE false'))
    assert denied.value.orig.sqlstate == "42501"


def observe_cutover_conflict(monkeypatch):
    """Signal only after PostgreSQL refuses the real cutover lock."""
    attempted = asyncio.Event()
    real_retry = storage.wait_for_publication_lock

    async def observe_retry(error, *args, **kwargs):
        if error.orig.sqlstate == "55P03":
            attempted.set()
        await real_retry(error, *args, **kwargs)

    monkeypatch.setattr(storage, "wait_for_publication_lock", observe_retry)
    return attempted


async def _verify_rollback(actors, settings, run_id, monkeypatch):
    """Reject an intervening archive and let a reader finish before restoring the predecessor."""
    schema = settings.schema
    async with actors.publisher.begin() as session:
        run = await handoffs.current_run(session, schema, run_id)
        publication = run["metrics"]["scoped_catalog_publication"]
    with pytest.raises(RuntimeError, match="companion generation"):
        async with actors.publisher.begin() as session:
            await session.execute(
                text(f'UPDATE "{schema}".catalog_writer_generation SET generation=:gen'), {"gen": uuid4()}
            )
            await rollback(session, publication, settings)

    async def restore_previous():
        """Use the operator's ordinary rollback entry point on a separate connection."""
        async with actors.publisher.begin() as session:
            return await rollback(session, publication, settings)

    attempted = observe_cutover_conflict(monkeypatch)
    async with asyncio.TaskGroup() as tasks:
        async with actors.builder.begin() as reader:
            assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) > 1
            tasks.create_task(restore_previous())
            await asyncio.wait_for(attempted.wait(), 10)
            assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) > 1
    async with actors.builder.begin() as reader:
        assert await reader.scalar(text(f'SELECT count(*) FROM "{schema}".code_catalog')) == 1


async def _publish_drug_claims(actors, settings):
    """Publish one more complete run and name the copy it retained."""
    importer, run_id = "drug-claims", "run_" + uuid4().hex
    source_schema, suffix = stage.working_schema(importer, run_id), uuid4().hex[:8]
    async with actors.builder.begin() as writer:
        await writer.execute(text(f'CREATE SCHEMA "{source_schema}"'))
    stages_by_model = {
        model: make_class(model, suffix, schema_override=source_schema) for model in stage.companion_models(importer)
    }
    await _seed_input(actors, importer, source_schema, stages_by_model)
    await _create_run(actors, settings.schema, run_id, importer)

    async def materialize(session, target):
        await session.execute(
            text(
                f'INSERT INTO "{target}".code_catalog (code_system,code,source) '
                "VALUES ('HP_RX','RX1','cms_partd_provider_drug')"
            )
        )
        return {"import_id": "sample"}

    database = SimpleNamespace(transaction=actors.builder.begin)
    pending = await stage.prepare_source(
        database, settings.schema, run_id, {importer}, stages_by_model, materialize, source_schema=source_schema
    )
    attempt = _attempt(pending[handoffs.METRIC])
    assert (await run_publisher(settings, attempt))["status"] == "succeeded"
    return attempt, native.reference_family_predecessor_schema(handoffs.dataset_id(importer, run_id))


async def _existing_schemas(actors, *names):
    async with actors.publisher.begin() as session:
        found = await session.execute(
            text("SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname=ANY(CAST(:names AS text[]))"),
            {"names": list(names)},
        )
        return set(found.scalars())


async def _writer_epochs(actors, importer):
    """Read the advertised and domain-specific keys through the ordinary reader."""
    from api.serving_epochs import get_domain_serving_epoch, get_serving_epochs

    domains = {"codes"}
    if importer in {"claims-pricing", "claims-procedures"}:
        domains.update(("pricing_claims", "site_intelligence"))
    elif importer == "drug-claims":
        domains.add("drug_claims")
    async with actors.builder.begin() as reader:
        full = await get_serving_epochs(reader)
        digest_by_domain = {domain: await get_domain_serving_epoch(reader, domain) for domain in domains}
    assert digest_by_domain == {domain: full[domain] for domain in domains}
    return digest_by_domain


class TestCatalogWriters:
    """Exercise all protected writers using the code catalog PostgreSQL test database."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("importer", sorted(handoffs.IMPORTERS))
    async def test_writer_handoff_switches_companions_and_dictionary(self, monkeypatch, importer):
        """Each real role can finish, replay and reverse its own run under concurrent reads."""
        async with _resources(monkeypatch, separate_writer_owners=True) as (actors, base_settings):
            settings = replace(base_settings, companion_owner=actors.roles["companion_owner"])
            schema = settings.schema
            groups = stage.companion_models(importer)
            models = (*groups, *stage.CLINICAL_DICTIONARY) if importer == "clinical-reference" else groups
            suffix = uuid4().hex[:8]
            run_id = "run_" + uuid4().hex
            # The alias exercises completion of a split started before private loads were enabled.
            source_schema = schema if importer == "claims-procedures" else stage.working_schema(importer, run_id)
            if source_schema != schema:
                async with actors.builder.begin() as writer:
                    await writer.execute(text(f'CREATE SCHEMA "{source_schema}"'))
            stages_by_model = {model: make_class(model, suffix, schema_override=source_schema) for model in models}
            await _install_slot(actors, schema)
            await _seed_input(actors, importer, source_schema, stages_by_model)
            await _create_run(actors, schema, run_id, importer)
            monkeypatch.setenv("HLTHPRT_SHARED_CATALOG_INPUT_OWNER", actors.roles["input_owner"])
            handoff = await _prepare(actors, schema, run_id, importer, stages_by_model, source_schema)
            if source_schema != schema:
                async with actors.builder.begin() as reader:
                    assert await reader.scalar(text("SELECT to_regnamespace(:name) IS NULL"), {"name": source_schema})
            await _replay_source_finalizer(monkeypatch, actors, importer, handoff)
            attempt = _attempt(handoff)
            assert (await run_publisher(settings, attempt))["status"] == "succeeded"
            assert (await run_publisher(settings, attempt))["replayed"]
            await _assert_published(actors, schema, groups, handoff)
            monkeypatch.setattr(serving_epochs, "_DEFAULT_CACHE_TTL_SECONDS", 0.0)
            published = await _writer_epochs(actors, importer)
            await _verify_rollback(actors, settings, run_id, monkeypatch)
            restored = await _writer_epochs(actors, importer)
            assert all(restored[domain] != digest for domain, digest in published.items())

    @pytest.mark.asyncio
    async def test_publication_drops_only_copies_a_newer_run_replaced(self, monkeypatch):
        """A reader or a failure delays the cleanup; the newest copy stays restorable and unnamed ones are kept."""
        async with _resources(monkeypatch, separate_writer_owners=True) as (actors, base_settings):
            settings = replace(base_settings, companion_owner=actors.roles["companion_owner"])
            monkeypatch.setenv("HLTHPRT_SHARED_CATALOG_INPUT_OWNER", actors.roles["input_owner"])
            await _install_slot(actors, settings.schema)
            unnamed = native.reference_family_predecessor_schema(uuid4())
            async with actors.engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{unnamed}" AUTHORIZATION "{actors.roles["owner"]}"'))
            try:
                _, first = await _publish_drug_claims(actors, settings)
                assert await _existing_schemas(actors, first, unnamed) == {first, unnamed}
                async with actors.builder.begin() as reader:
                    assert await reader.scalar(text(f'SELECT count(*) FROM "{first}".code_catalog')) == 1
                    attempt, second = await _publish_drug_claims(actors, settings)
                    assert await _existing_schemas(actors, first, second) == {first, second}
                with monkeypatch.context() as patch:
                    patch.setattr(writer_publication, "drop_replaced_copies", AsyncMock(side_effect=OSError("lost")))
                    assert (await run_publisher(settings, attempt))["replayed"]
                assert await _existing_schemas(actors, first) == {first}
                assert (await run_publisher(settings, attempt))["replayed"]
                assert await _existing_schemas(actors, first, second, unnamed) == {second, unnamed}
                async with actors.publisher.begin() as session:
                    run = await handoffs.current_run(session, settings.schema, attempt.run_id)
                    await rollback(session, run["metrics"]["scoped_catalog_publication"], settings)
            finally:
                async with actors.engine.begin() as connection:
                    await connection.execute(text(f'DROP SCHEMA IF EXISTS "{unnamed}" CASCADE'))

    @pytest.mark.asyncio
    async def test_partial_split_cannot_publish_shared_tables(self, monkeypatch):
        """The protected source refuses sampled runs before touching their workspaces."""
        monkeypatch.setenv("HLTHPRT_SHARED_CATALOG_INPUT_OWNER", "sample_input_owner")
        with pytest.raises(ValueError, match="complete import"):
            await stage.prior_split_result(None, {"test_mode": True}, {"drug-claims"})

    @pytest.mark.asyncio
    async def test_two_writers_recover_one_preparation(self, monkeypatch):
        """Two deliveries of one finalize task converge on the first committed input."""
        async with _resources(monkeypatch, separate_writer_owners=True) as (actors, settings):
            schema = settings.schema
            await _install_slot(actors, schema)
            monkeypatch.setenv("HLTHPRT_SHARED_CATALOG_INPUT_OWNER", actors.roles["input_owner"])
            run_id = "run_" + uuid4().hex
            await _create_run(actors, schema, run_id, "drug-claims")
            entered, competing = asyncio.Event(), asyncio.Event()
            begin = stage.begin_input

            async def begin_again(session, live, row):
                if entered.is_set():
                    competing.set()
                return await begin(session, live, row)

            async def prepare(_session, _target):
                entered.set()
                await asyncio.wait_for(competing.wait(), 10)
                return {"import_id": "shared"}

            monkeypatch.setattr(stage, "begin_input", begin_again)
            database = SimpleNamespace(transaction=actors.builder.begin)

            async def deliver():
                return await stage.prepare_source(database, schema, run_id, {"drug-claims"}, {}, prepare)

            first = asyncio.create_task(deliver())
            try:
                await asyncio.wait_for(entered.wait(), 10)
                assert await deliver() == await first
            finally:
                competing.set()
                await asyncio.gather(first, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_claims_archive_receives_shared_dictionary_and_companions_together(self, monkeypatch):
        from tests.test_named_catalog_dictionary_postgres import (
            verify_claims_archive_exchange,
        )

        await verify_claims_archive_exchange(monkeypatch)

    @pytest.mark.asyncio
    async def test_drug_archive_restores_dictionary_companions_and_generations(self, monkeypatch):
        from tests.test_named_catalog_dictionary_postgres import verify_drug_archive_exchange

        await verify_drug_archive_exchange(monkeypatch)

    @pytest.mark.asyncio
    async def test_standalone_archive_keeps_manual_activation_without_managed_rollback(self, monkeypatch):
        from tests.test_named_catalog_dictionary_postgres import (
            verify_standalone_archive_activation,
        )

        await verify_standalone_archive_activation(monkeypatch)

    @pytest.mark.asyncio
    async def test_composed_catalog_comparison_rejects_extra_missing_and_changed_rows(self, monkeypatch):
        from process.reference_family_composition import _is_model_projection_equal

        async with _resources(monkeypatch) as (actors, settings), actors.builder.begin() as session:
            live = f'"{settings.schema}".code_catalog'
            await session.execute(text(f"CREATE TEMP TABLE candidate ON COMMIT DROP AS SELECT * FROM {live}"))
            source = f"(SELECT * FROM {live} WHERE code='1' UNION ALL SELECT * FROM {live} WHERE code<>'1')"

            async def matches():
                return await _is_model_projection_equal(
                    session, CodeCatalog, source, "pg_temp.candidate", {}, use_key_difference=True
                )

            assert await matches()
            await session.execute(text("INSERT INTO pg_temp.candidate (code_system,code) VALUES ('OTHER','extra')"))
            assert not await matches()
            await session.execute(text("DELETE FROM pg_temp.candidate WHERE code='extra'"))
            await session.execute(text("UPDATE pg_temp.candidate SET display_name='Changed' WHERE code='1'"))
            assert not await matches()
            await session.execute(text("DELETE FROM pg_temp.candidate"))
            assert not await matches()
