# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL proof for atomic publish, rollback, zero-blocking reads, RBAC, and portability."""

from __future__ import annotations

import asyncio
import datetime as dt
import secrets
import uuid
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api.formulary_fhir_serving import FHIR_FORMULARY_SERVING_ENABLED_ENV, read_current_fhir_formulary
from db.models import FHIRFormularyDataset, db
from db.plan_release_storage import storage_relation
from process.formulary_fhir import uhc_drug_spool, uhc_drug_twin
from process.formulary_fhir.edition_copy import (
    EditionBuildOptions,
    EditionPlanBundle,
    NamedEditionBuilder,
    NamedEditionSpec,
    build_named_edition,
)
from process.formulary_fhir.edition_publish import (
    EditionPublishOptions,
    NamedEditionPublishError,
    authorize_named_edition_publication,
    publish_named_edition,
    retire_edition_schema,
    rollback_named_edition,
)
from process.formulary_fhir.edition_schema import discover_api_reader_roles, lockdown_edition_privileges
from process.formulary_fhir.identity import canonical_list_identity, fhir_content_hash, public_formulary_id
from process.formulary_fhir.repository_shared import stable_id
from process.formulary_fhir.reviewed_operation import PUBLICATION_ENABLED_ENV, reviewed_run_identities
from process.formulary_fhir.reviewed_publication import publish_reviewed_named_edition
from process.formulary_fhir.reviewed_twin import verify_reviewed_named_edition_twins
from process.formulary_fhir.types import CoveragePlanRecord, FHIRCoding, MedicationRecord
from process.formulary_fhir.uhc_drug_release import publish_uhc_named_edition
from process.formulary_fhir.uhc_drug_twin import verify_uhc_named_edition_twins
from process.storage_retention_sweep import _sweep_formulary_editions
from tests.formulary_fhir_twin_admission_pg_support import (
    database_url,
    drop_schema,
    load_migration,
    quoted,
    run_migration,
)
from tests.test_formulary_fhir_reviewed_source_postgres import _ClientFactory
from tests.test_formulary_fhir_twin_repository_postgres import _prepare_schema
from tests.uhc_drug_parser_test_support import artifact_set, install_artifact_reader

VERSIONS_DIR = Path(__file__).resolve().parents[1] / "alembic" / "versions"
POINTER_MIGRATION_PATH = VERSIONS_DIR / "20261226120000_fhir_formulary_named_edition_pointer.py"
BASE_URL = "https://publish-proof.example.invalid/fhir"
UPDATED_AT = dt.datetime(2026, 12, 1, 9, 0, tzinfo=dt.UTC)
CUTOFF_GEN1 = dt.datetime(2026, 12, 2, 9, 0, tzinfo=dt.UTC)
CUTOFF_GEN2 = dt.datetime(2026, 12, 3, 9, 0, tzinfo=dt.UTC)


@dataclass(frozen=True, slots=True)
class _ReaderCredentials:
    role: str
    password: str


async def _connect_raw(url, *, username: str | None = None, password: str | None = None):
    return await asyncpg.connect(
        user=username or url.username,
        password=password if username is not None else url.password,
        host=url.host,
        port=url.port,
        database=url.database,
    )


def _bundle(list_id: str, title: str, med_id: str, rxnorm_id: str) -> tuple[EditionPlanBundle, ...]:
    canonical = canonical_list_identity(BASE_URL, list_id)
    plan = CoveragePlanRecord(
        upstream_list_id=list_id,
        public_id=public_formulary_id(BASE_URL, list_id),
        canonical_identity=canonical,
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="current",
        title=title,
        name=f"Formulary {title}",
        upstream_date=UPDATED_AT,
        period_start=None,
        period_end=None,
        source_plan_identifiers=("ALIAS-1",),
        raw_identifiers=({"value": list_id},),
        raw_extensions=(),
        content_hash=fhir_content_hash({"list_id": list_id, "title": title}),
    )
    med = MedicationRecord(
        upstream_medication_id=med_id,
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="active",
        drug_name=f"Drug {med_id}",
        rxnorm_id=rxnorm_id,
        ndc11="00093005801",
        codings=(FHIRCoding("http://www.nlm.nih.gov/research/umls/rxnorm", rxnorm_id, f"Drug {med_id}"),),
        raw_extensions=(),
        source_plan_identifiers=("ALIAS-1",),
        drug_tier="GENERIC",
        prior_authorization=False,
        step_therapy=False,
        quantity_limit=False,
        alternative_references=(),
        content_hash=fhir_content_hash({"med_id": med_id, "rx": rxnorm_id}),
    )
    return (EditionPlanBundle(plan, {"ALIAS-1": (med,)}),)


async def _build_generation(
    conn,
    catalog_schema: str,
    source_id: str,
    run_id: str,
    previous_dataset_id: str | None,
    cutoff_at: dt.datetime,
    title: str,
):
    dataset_id = stable_id("ffd_", source_id, run_id)
    spec = NamedEditionSpec(
        catalog_schema=catalog_schema,
        source_id=source_id,
        dataset_id=dataset_id,
        run_id=run_id,
        previous_dataset_id=previous_dataset_id,
        cutoff_at=cutoff_at,
        acquisition_contract_hash="a" * 64,
        intent="requested",
    )
    bundles = _bundle("list-one", title, f"med-{run_id}", "1049502")
    return await build_named_edition(conn, spec, bundles, options=EditionBuildOptions(should_vacuum=True))


async def _assert_select_only_reader(url, reader: _ReaderCredentials, schema_name: str) -> None:
    reader_conn = await _connect_raw(url, username=reader.role, password=reader.password)
    try:
        plan_rel = storage_relation(schema_name, "coverage_plan")
        entries = await reader_conn.fetch(f"SELECT public_id, title FROM {plan_rel}")
        assert len(entries) == 1
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader_conn.execute(f"DELETE FROM {plan_rel}")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader_conn.execute(f"UPDATE {plan_rel} SET title = 'tampered'")
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await reader_conn.execute(f'CREATE TABLE "{schema_name}".sneaky (id int)')
    finally:
        await reader_conn.close()


async def _assert_concurrent_reader_zero_blocking(
    url,
    conn,
    *,
    catalog_schema: str,
    source_id: str,
    gen1_build,
    gen2_build,
    reader: _ReaderCredentials,
) -> None:
    """Hold a REPEATABLE READ reader on gen 1 while gen 2 builds/vacuums/publishes and sweeps."""
    reader_conn = await _connect_raw(url, username=reader.role, password=reader.password)
    try:
        async with reader_conn.transaction(isolation="repeatable_read", readonly=True):
            gen1_plan_rel = storage_relation(gen1_build.schema_name, "coverage_plan")
            first_title = await reader_conn.fetchval(f"SELECT title FROM {gen1_plan_rel}")
            assert first_title == "Generation One"

            # Publish gen 2 concurrently while reader holds AccessShareLock on gen 1!
            pub2 = await asyncio.wait_for(
                publish_named_edition(
                    conn,
                    catalog_schema=catalog_schema,
                    source_id=source_id,
                    dataset_id=gen2_build.dataset_id,
                    expected_previous_dataset_id=gen1_build.dataset_id,
                    options=EditionPublishOptions(reader_roles=(reader.role,)),
                ),
                timeout=5.0,
            )
            assert pub2.generation == 2
            assert pub2.previous_dataset_id == gen1_build.dataset_id
            assert pub2.previous_schema_name == gen1_build.schema_name

            # In-flight reader still reads gen 1 cleanly with zero blocking!
            still_title = await reader_conn.fetchval(f"SELECT title FROM {gen1_plan_rel}")
            assert still_title == "Generation One"

            # Sweeping gen 1 is protected because it is previous_schema_name AND locked.
            assert await retire_edition_schema(conn, gen1_build.schema_name, should_drop=True) == "referenced"
    finally:
        await reader_conn.close()


async def _assert_first_publish_and_stale_guards(
    url,
    conn,
    *,
    catalog_a: str,
    source_id: str,
    gen1,
    gen2,
    reader: _ReaderCredentials,
) -> None:
    """Assert stale predecessor rejection, idempotent publish, and read-only RBAC on gen1."""
    with pytest.raises(NamedEditionPublishError, match="stale_predecessor"):
        await publish_named_edition(
            conn,
            catalog_schema=catalog_a,
            source_id=source_id,
            dataset_id=gen1.dataset_id,
            expected_previous_dataset_id="ffd_" + "0" * 48,
        )
    pub1 = await publish_named_edition(
        conn,
        catalog_schema=catalog_a,
        source_id=source_id,
        dataset_id=gen1.dataset_id,
        options=EditionPublishOptions(reader_roles=(reader.role,)),
    )
    assert (pub1.generation, pub1.previous_dataset_id) == (1, None)
    replay = await publish_named_edition(
        conn,
        catalog_schema=catalog_a,
        source_id=source_id,
        dataset_id=gen1.dataset_id,
        options=EditionPublishOptions(reader_roles=(reader.role,), should_lockdown=False),
    )
    assert replay == pub1
    await _assert_select_only_reader(url, reader, gen1.schema_name)
    with pytest.raises(NamedEditionPublishError, match="stale_predecessor"):
        await publish_named_edition(
            conn,
            catalog_schema=catalog_a,
            source_id=source_id,
            dataset_id=gen2.dataset_id,
            expected_previous_dataset_id=None,
        )


async def _assert_locked_sweep_defers_then_drops(url, conn, reader: _ReaderCredentials, retired_schema: str) -> None:
    """Assert sweeping defers while an active reader holds AccessShareLock, then drops once released."""
    lock_holder = await _connect_raw(url, username=reader.role, password=reader.password)
    try:
        async with lock_holder.transaction(isolation="repeatable_read", readonly=True):
            await lock_holder.fetchval(f"SELECT count(*) FROM {storage_relation(retired_schema, 'coverage_plan')}")
            deferred_report = await _sweep_formulary_editions(conn, timedelta(hours=1), should_execute=True)
            assert retired_schema in deferred_report["deferred"]
    finally:
        await lock_holder.close()
    dropped_report = await _sweep_formulary_editions(conn, timedelta(hours=1), should_execute=True)
    assert retired_schema in dropped_report["schemas"]


async def _assert_rollback_portability_and_sweep(
    url,
    conn,
    *,
    catalog_a: str,
    catalog_b: str,
    source_id: str,
    gen1,
    gen2,
    reader: _ReaderCredentials,
) -> None:
    """Assert exact rollback, zero-rewrite portability into catalog_b, and non-blocking sweep."""
    rolled_back = await rollback_named_edition(
        conn, catalog_schema=catalog_a, source_id=source_id, expected_current_dataset_id=gen2.dataset_id
    )
    assert (
        rolled_back.dataset_id,
        rolled_back.schema_name,
        rolled_back.generation,
        rolled_back.previous_dataset_id,
    ) == (
        gen1.dataset_id,
        gen1.schema_name,
        1,
        None,
    )
    with pytest.raises(NamedEditionPublishError, match="no_previous_edition"):
        await rollback_named_edition(conn, catalog_schema=catalog_a, source_id=source_id)

    pub_b = await publish_named_edition(
        conn,
        catalog_schema=catalog_b,
        source_id=source_id,
        dataset_id=gen1.dataset_id,
        schema_name=gen1.schema_name,
        options=EditionPublishOptions(should_verify=True, should_lockdown=False),
    )
    assert pub_b.schema_name == gen1.schema_name

    serving_engine_b = create_async_engine(
        url.set(drivername="postgresql+asyncpg"),
        execution_options={"schema_translate_map": {FHIRFormularyDataset.__table__.schema: catalog_b}},
    )
    try:
        session_factory_b = async_sessionmaker(serving_engine_b, expire_on_commit=False)
        public_id = public_formulary_id(BASE_URL, "list-one")
        async with session_factory_b() as session:
            detail = await read_current_fhir_formulary(
                session, public_id, environment={FHIR_FORMULARY_SERVING_ENABLED_ENV: "true"}
            )
            assert (detail.formulary_id, detail.title) == (public_id, "Generation One")
    finally:
        await serving_engine_b.dispose()

    await _assert_locked_sweep_defers_then_drops(url, conn, reader, gen2.schema_name)


async def _cleanup_publish_proof_state(
    conn,
    catalogs: tuple[str, ...],
    created_schemas: list[str],
    reader_role: str,
) -> None:
    """Drop disposable test editions, pointer rows, and reader role after proof completion."""
    await conn.execute(
        "DELETE FROM formulary_editions.current_edition WHERE catalog_schema = ANY($1::text[])",
        list(catalogs),
    )
    await conn.execute(
        "DELETE FROM formulary_editions.edition_build WHERE catalog_schema = ANY($1::text[])",
        list(catalogs),
    )
    for schema_name in created_schemas:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
    await conn.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA formulary_editions FROM "{reader_role}"')
    await conn.execute(f'REVOKE ALL ON SCHEMA formulary_editions FROM "{reader_role}"')
    await conn.execute(f'DROP ROLE IF EXISTS "{reader_role}"')


@pytest.mark.asyncio
async def test_atomic_publish_rollback_rbac_concurrency_and_portability(monkeypatch) -> None:
    """Prove compare-and-switch, stale rejection, rollback, zero-blocking reads, RBAC, and portability."""
    url = database_url()
    suffix = uuid.uuid4().hex[:12]
    catalog_a, catalog_b = f"fhir_pub_a_{suffix}", f"fhir_pub_b_{suffix}"
    reader = _ReaderCredentials(f"fhir_pub_reader_{suffix}", f"pw_{secrets.token_hex(16)}")
    source_id = f"src-pub-{suffix}"
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_a)
    monkeypatch.setenv("DB_SCHEMA", catalog_a)
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", reader.role)
    conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await conn.execute(
            f"CREATE ROLE \"{reader.role}\" LOGIN PASSWORD '{reader.password}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
        )
        await run_migration(engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_p_{suffix}"), "upgrade")
        gen1 = await _build_generation(conn, catalog_a, source_id, "run-1", None, CUTOFF_GEN1, "Generation One")
        gen2 = await _build_generation(
            conn, catalog_a, source_id, "run-2", gen1.dataset_id, CUTOFF_GEN2, "Generation Two"
        )
        created_schemas.extend((gen1.schema_name, gen2.schema_name))

        await _assert_first_publish_and_stale_guards(
            url, conn, catalog_a=catalog_a, source_id=source_id, gen1=gen1, gen2=gen2, reader=reader
        )
        await _assert_concurrent_reader_zero_blocking(
            url, conn, catalog_schema=catalog_a, source_id=source_id, gen1_build=gen1, gen2_build=gen2, reader=reader
        )
        await _assert_rollback_portability_and_sweep(
            url,
            conn,
            catalog_a=catalog_a,
            catalog_b=catalog_b,
            source_id=source_id,
            gen1=gen1,
            gen2=gen2,
            reader=reader,
        )
    finally:
        await _cleanup_publish_proof_state(conn, (catalog_a, catalog_b), created_schemas, reader.role)
        await conn.close()
        await engine.dispose()


async def _assert_active_build_defers_sweep(
    conn,
    sweep_conn,
    *,
    catalog_schema: str,
    source_id: str,
    created_schemas: list[str],
) -> None:
    """Assert an active NamedEditionBuilder's advisory lock defers stale-build sweeping."""
    active_spec = NamedEditionSpec(
        catalog_schema,
        source_id,
        stable_id("ffd_", source_id, "active-build"),
        "active-build",
        None,
        CUTOFF_GEN2,
        "b" * 64,
        "none",
    )
    builder = NamedEditionBuilder(conn, active_spec)
    active_schema = await builder.begin()
    created_schemas.append(active_schema)
    try:
        await sweep_conn.execute(
            "UPDATE formulary_editions.edition_build "
            "SET created_at = clock_timestamp() - interval '72 hours', "
            "updated_at = clock_timestamp() - interval '72 hours' WHERE schema_name = $1",
            active_schema,
        )
        swept = await _sweep_formulary_editions(sweep_conn, timedelta(hours=1), should_execute=True)
        assert active_schema in swept["deferred"]
        assert active_schema not in swept["schemas"]
    finally:
        await builder.close()


@pytest.mark.asyncio
async def test_formulary_named_edition_security_admission_and_sweep_locks(monkeypatch) -> None:
    """Prove pg-prefix role discovery, default-ACL revoke, deferred admission, and active-build sweep lock."""
    url = database_url()
    suffix = uuid.uuid4().hex[:10]
    catalog_schema = f"fhir_sec_{suffix}"
    reader = _ReaderCredentials(f"pgreader_{suffix}", f"pw_{secrets.token_hex(16)}")
    source_id = f"src-sec-{suffix}"
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    conn = await _connect_raw(url)
    sweep_conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await conn.execute(
            f"CREATE ROLE \"{reader.role}\" LOGIN PASSWORD '{reader.password}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
        )
        await run_migration(engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_s_{suffix}"), "upgrade")
        await conn.execute(f'GRANT USAGE ON SCHEMA formulary_editions TO "{reader.role}"')
        await conn.execute(f'GRANT SELECT ON TABLE formulary_editions.current_edition TO "{reader.role}"')
        assert reader.role in await discover_api_reader_roles(conn, catalog_schema)

        unadmitted_id = stable_id("ffd_", source_id, "unadmitted-1")
        unadmitted = await build_named_edition(
            conn,
            NamedEditionSpec(
                catalog_schema, source_id, unadmitted_id, "unadmitted-1", None, CUTOFF_GEN1, "a" * 64, "none"
            ),
            _bundle("list-sec", "Sec Plan", "med-sec", "1049502"),
            options=EditionBuildOptions(should_vacuum=False),
        )
        created_schemas.append(unadmitted.schema_name)
        await conn.execute(f'GRANT ALL ON ALL TABLES IN SCHEMA "{unadmitted.schema_name}" TO "{reader.role}"')
        await lockdown_edition_privileges(conn, unadmitted.schema_name, catalog_schema, reader_roles=(reader.role,))
        await _assert_select_only_reader(url, reader, unadmitted.schema_name)

        with pytest.raises(NamedEditionPublishError, match="edition_not_publishable"):
            await publish_named_edition(
                conn, catalog_schema=catalog_schema, source_id=source_id, dataset_id=unadmitted_id
            )
        await authorize_named_edition_publication(
            conn, unadmitted.schema_name, source_id=source_id, dataset_id=unadmitted_id
        )
        pub = await publish_named_edition(
            conn,
            catalog_schema=catalog_schema,
            source_id=source_id,
            dataset_id=unadmitted_id,
            options=EditionPublishOptions(should_lockdown=False),
        )
        assert pub.generation == 1
        await _assert_active_build_defers_sweep(
            conn, sweep_conn, catalog_schema=catalog_schema, source_id=source_id, created_schemas=created_schemas
        )
    finally:
        await _cleanup_publish_proof_state(conn, (catalog_schema,), created_schemas, reader.role)
        await sweep_conn.close()
        await conn.close()
        await engine.dispose()


@pytest.mark.asyncio
async def test_reviewed_named_edition_twin_and_publish_workflow(monkeypatch) -> None:
    """Prove reviewed named-edition twin COPY build + atomic publish with zero legacy current rows."""
    url = database_url()
    suffix = uuid.uuid4().hex
    catalog_schema = f"fhir_twin_test_{suffix}"
    migration_engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    conn = await _connect_raw(url)
    candidate_schema: str | None = None
    try:
        await _prepare_schema(monkeypatch, url, catalog_schema, migration_engine)
        await run_migration(migration_engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_r_{suffix}"), "upgrade")
        cutoff = dt.datetime(2026, 8, 7, 1, tzinfo=dt.UTC)
        identities = reviewed_run_identities(cutoff)
        twin = await verify_reviewed_named_edition_twins(
            baseline_run_id=identities.baseline_run_id,
            candidate_run_id=identities.candidate_run_id,
            cutoff=cutoff,
            database=db,
            client_factory=_ClientFactory(),
            catalog_schema=catalog_schema,
        )
        candidate_schema = twin.candidate_schema_name
        assert twin.build.list_count == 1
        assert twin.build.alias_count == 2
        assert twin.build.medication_count == 4
        # Baseline schema was retired & dropped immediately after twin parity check.
        legacy_current_count = await conn.fetchval(
            f"SELECT count(*) FROM {quoted(catalog_schema)}.fhir_formulary_current"
        )
        assert legacy_current_count == 0

        monkeypatch.setenv(PUBLICATION_ENABLED_ENV, "true")
        published = await publish_reviewed_named_edition(
            cutoff=cutoff,
            database=db,
            catalog_schema=catalog_schema,
        )
        assert published.dataset_id == twin.candidate_dataset_id
        assert published.schema_name == twin.candidate_schema_name
        assert published.generation == 1
    finally:
        await db.disconnect()
        await conn.execute("DELETE FROM formulary_editions.current_edition WHERE catalog_schema = $1", catalog_schema)
        await conn.execute("DELETE FROM formulary_editions.edition_build WHERE catalog_schema = $1", catalog_schema)
        if candidate_schema is not None:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{candidate_schema}" CASCADE')
        await conn.close()
        await drop_schema(migration_engine, catalog_schema)
        await migration_engine.dispose()


@pytest.mark.asyncio
async def test_uhc_named_edition_twin_and_publish_workflow(monkeypatch, tmp_path) -> None:
    """Prove UHC named-edition twin spool+COPY build and atomic publish with zero legacy current rows."""
    url = database_url()
    suffix = uuid.uuid4().hex
    catalog_schema = f"fhir_twin_test_{suffix}"
    migration_engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    conn = await _connect_raw(url)
    candidate_schema: str | None = None
    try:
        await _prepare_schema(monkeypatch, url, catalog_schema, migration_engine)
        await run_migration(migration_engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_u_{suffix}"), "upgrade")
        artifacts, bodies_by_name = artifact_set()
        install_artifact_reader(monkeypatch, uhc_drug_spool, bodies_by_name)
        monkeypatch.setattr(
            uhc_drug_twin,
            "load_source_artifact_identities",
            lambda *_args, **_kwargs: asyncio.sleep(0, result=tuple(a.identity for a in artifacts.artifacts)),
        )
        monkeypatch.setattr(
            uhc_drug_twin,
            "load_selected_source_artifact_set",
            lambda *_args, **_kwargs: asyncio.sleep(0, result=artifacts),
        )
        work_dir = tmp_path / "uhc-work"
        work_dir.mkdir(mode=0o700)
        twin = await verify_uhc_named_edition_twins(
            artifacts=artifacts,
            baseline_run_id="uhc-named-base-1",
            candidate_run_id="uhc-named-cand-1",
            cutoff=dt.datetime(2026, 8, 10, 12, tzinfo=dt.UTC),
            work_directory=work_dir,
            database=db,
            catalog_schema=catalog_schema,
        )
        candidate_schema = twin.candidate_schema_name
        assert twin.build.list_count > 0
        assert twin.build.medication_count > 0
        assert await conn.fetchval(f"SELECT count(*) FROM {quoted(catalog_schema)}.fhir_formulary_current") == 0

        published = await publish_uhc_named_edition(
            dataset_id=twin.candidate_dataset_id,
            database=db,
            catalog_schema=catalog_schema,
        )
        assert (published.dataset_id, published.schema_name, published.generation) == (
            twin.candidate_dataset_id,
            twin.candidate_schema_name,
            1,
        )
    finally:
        await db.disconnect()
        await conn.execute("DELETE FROM formulary_editions.current_edition WHERE catalog_schema = $1", catalog_schema)
        await conn.execute("DELETE FROM formulary_editions.edition_build WHERE catalog_schema = $1", catalog_schema)
        if candidate_schema is not None:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{candidate_schema}" CASCADE')
        await conn.close()
        await drop_schema(migration_engine, catalog_schema)
        await migration_engine.dispose()
