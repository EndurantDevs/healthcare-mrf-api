# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL proof for dual-mode serving across legacy-only, named-only, and mixed sources."""

from __future__ import annotations

import base64
import datetime as dt
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from api import serving_epochs
from api.formulary_fhir_catalog import read_current_fhir_formularies, read_current_fhir_formulary_aliases
from api.formulary_fhir_cursor import FHIR_FORMULARY_CURSOR_KEY_ENV
from api.formulary_fhir_drug_values import FHIRFormularyDrugFilters, public_fhir_formulary_drug_payload
from api.formulary_fhir_drugs import read_current_fhir_formulary_drug, read_current_fhir_formulary_drug_page
from api.formulary_fhir_serving import (
    FHIR_FORMULARY_SERVING_ENABLED_ENV,
    FHIRFormularyCursorConflictError,
    FHIRFormularyNotFoundError,
    public_fhir_formulary_payload,
    read_current_fhir_formulary,
)
from api.serving_epochs import clear_serving_epochs_cache, get_domain_serving_epoch
from db.models import FHIRFormularyDataset
from process.formulary_fhir.edition_copy import (
    EditionBuildOptions,
    EditionPlanBundle,
    NamedEditionCoverage,
    NamedEditionSpec,
    build_named_edition,
)
from process.formulary_fhir.edition_publish import publish_named_edition, rollback_named_edition
from process.formulary_fhir.identity import canonical_list_identity, fhir_content_hash, public_formulary_id
from process.formulary_fhir.repository_batch import medication_version_id
from process.formulary_fhir.repository_shared import stable_id
from process.formulary_fhir.types import CoveragePlanRecord, FHIRCoding, MedicationRecord
from process.formulary_fhir.uhc_source import UHC_FORMULARY_SOURCE_ID
from process.platform_coverage_summary import _formularies_section
from tests.formulary_fhir_twin_admission_pg_support import (
    ADMISSION_PATH,
    ATTEMPT_PATH,
    FOUNDATION_PATH,
    database_url,
    drop_schema,
    load_migration,
    quoted,
    run_migration,
)

VERSIONS_DIR = Path(__file__).resolve().parents[1] / "alembic" / "versions"
POINTER_MIGRATION_PATH = VERSIONS_DIR / "20261226120000_fhir_formulary_named_edition_pointer.py"
LEGACY_MIGRATION_PATHS = (
    FOUNDATION_PATH,
    ATTEMPT_PATH,
    ADMISSION_PATH,
    VERSIONS_DIR / "20260810030000_fhir_formulary_source_artifact.py",
    VERSIONS_DIR / "20260810040000_fhir_formulary_uhc_admission_receipt.py",
    VERSIONS_DIR / "20260814010000_fhir_formulary_uhc_selected_receipt.py",
)
SERVING_ENV = {
    FHIR_FORMULARY_SERVING_ENABLED_ENV: "true",
    FHIR_FORMULARY_CURSOR_KEY_ENV: base64.urlsafe_b64encode(b"dual-serving-formulary-key-32byt")
    .decode("ascii")
    .rstrip("="),
}
UPDATED_AT = dt.datetime(2026, 12, 1, 10, 0, tzinfo=dt.UTC)
CUTOFF_AT = dt.datetime(2026, 12, 2, 10, 0, tzinfo=dt.UTC)
PUBLISHED_AT = dt.datetime(2026, 12, 2, 11, 0, tzinfo=dt.UTC)
NAMED_BASE = "https://named-source.example.invalid/fhir"
UHC_BASE = "https://providermrf.uhc.com"
LEGACY_BASE = "https://legacy-source.example.invalid/fhir"


async def _connect_raw(url):
    return await asyncpg.connect(
        user=url.username,
        password=url.password,
        host=url.host,
        port=url.port,
        database=url.database,
    )


def _plan_record(base_url: str, list_id: str, title: str, aliases: tuple[str, ...]) -> CoveragePlanRecord:
    return CoveragePlanRecord(
        upstream_list_id=list_id,
        public_id=public_formulary_id(base_url, list_id),
        canonical_identity=canonical_list_identity(base_url, list_id),
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="current",
        title=title,
        name=f"Name {title}",
        upstream_date=UPDATED_AT,
        period_start=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        period_end=None,
        source_plan_identifiers=aliases,
        raw_identifiers=({"value": list_id},),
        raw_extensions=(),
        content_hash=fhir_content_hash({"base": base_url, "list": list_id, "title": title}),
    )


def _med_record(
    med_id: str,
    *,
    rxnorm_id: str,
    ndc11: str | None,
    tier: str,
    prior_auth: bool,
    aliases: tuple[str, ...],
    alt_refs: tuple[str, ...] = (),
) -> MedicationRecord:
    return MedicationRecord(
        upstream_medication_id=med_id,
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="active",
        drug_name=f"Drug {med_id}",
        rxnorm_id=rxnorm_id,
        ndc11=ndc11,
        codings=(FHIRCoding("http://www.nlm.nih.gov/research/umls/rxnorm", rxnorm_id, f"Drug {med_id}"),),
        raw_extensions=(),
        source_plan_identifiers=aliases,
        drug_tier=tier,
        prior_authorization=prior_auth,
        step_therapy=False,
        quantity_limit=False,
        alternative_references=alt_refs,
        content_hash=fhir_content_hash({"med": med_id, "rx": rxnorm_id, "ndc": ndc11, "tier": tier}),
    )


@dataclass(frozen=True, slots=True)
class _NamedFixtureSpec:
    catalog_schema: str
    source_id: str
    run_id: str
    base_url: str
    list_id: str
    title: str
    previous_dataset_id: str | None = None
    coverage: NamedEditionCoverage | None = None


async def _insert_legacy_plan_rows(
    conn, schema: str, source_id: str, dataset_id: str, plan: CoveragePlanRecord
) -> None:
    """Insert legacy source, dataset, and coverage plan rows for one synthetic formulary."""
    cov_ver = stable_id("ffcv_", source_id, plan.public_id, plan.content_hash)
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_source (source_id, canonical_base, display_name, enabled, runtime_config_json, metadata_json) "
        "VALUES ($1, $2, $3, false, '{}'::jsonb, '{}'::jsonb) ON CONFLICT DO NOTHING",
        source_id,
        LEGACY_BASE if source_id == "legacy-only-src" else NAMED_BASE,
        f"Legacy {source_id}",
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_dataset "
        "(dataset_id, source_id, run_id, cutoff_at, status, publish_requested, seed_eligible, "
        "list_count, alias_count, medication_count, coverage_hash, membership_hash, verified_at, published_at) "
        "VALUES ($1, $2, $3, $4, 'published', true, false, 1, 1, 1, $5, $6, $7, $8)",
        dataset_id,
        source_id,
        f"legacy-run-{plan.upstream_list_id}",
        CUTOFF_AT,
        "a" * 64,
        "b" * 64,
        CUTOFF_AT,
        PUBLISHED_AT,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_coverage_plan (public_id, source_id, upstream_list_id, canonical_identity) "
        "VALUES ($1, $2, $3, $4)",
        plan.public_id,
        source_id,
        plan.upstream_list_id,
        plan.canonical_identity,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_coverage_plan_version "
        "(coverage_version_id, public_id, upstream_last_updated, status, title, name, period_start, content_hash, metadata_json) "
        "VALUES ($1, $2, $3, 'current', $4, $5, $6, $7, '{}'::jsonb)",
        cov_ver,
        plan.public_id,
        UPDATED_AT,
        plan.title,
        plan.name,
        plan.period_start,
        plan.content_hash,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_dataset_coverage_plan (source_id, dataset_id, public_id, coverage_version_id) "
        "VALUES ($1, $2, $3, $4)",
        source_id,
        dataset_id,
        plan.public_id,
        cov_ver,
    )


async def _insert_legacy_alias_rows(
    conn,
    schema: str,
    source_id: str,
    dataset_id: str,
    plan: CoveragePlanRecord,
) -> tuple[str, str]:
    """Insert legacy drug-plan alias, alias version, and dataset-alias rows."""
    alias_id = stable_id("ffa_", source_id, plan.public_id, "LEG-ALIAS-1")
    alias_ver = stable_id("ffav_", source_id, alias_id, "1" * 64)
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_drug_plan_alias (alias_id, source_id, public_id, source_plan_identifier) "
        "VALUES ($1, $2, $3, 'LEG-ALIAS-1')",
        alias_id,
        source_id,
        plan.public_id,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_drug_plan_alias_version "
        "(alias_version_id, source_id, alias_id, expected_count, membership_count, membership_hash, cutoff_at, acquisition_mode, summary_json) "
        "VALUES ($1, $2, $3, 1, 1, $4, $5, 'full', '{}'::jsonb)",
        alias_ver,
        source_id,
        alias_id,
        "1" * 64,
        CUTOFF_AT,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_dataset_alias (source_id, dataset_id, alias_id, alias_version_id) "
        "VALUES ($1, $2, $3, $4)",
        source_id,
        dataset_id,
        alias_id,
        alias_ver,
    )
    return alias_id, alias_ver


async def _insert_legacy_med_and_current_rows(
    conn,
    schema: str,
    source_id: str,
    dataset_id: str,
    alias_ver: str,
    med: MedicationRecord,
) -> str:
    """Insert legacy medication, alias membership, and current pointer rows."""
    med_ver = medication_version_id(source_id, med)
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_medication "
        "(medication_version_id, source_id, upstream_medication_id, upstream_last_updated, status, drug_name, "
        "rxnorm_id, ndc11, codings_json, content_hash, metadata_json) "
        "VALUES ($1, $2, $3, $4, 'active', $5, $6, $7, '[]'::jsonb, $8, '{}'::jsonb)",
        med_ver,
        source_id,
        med.upstream_medication_id,
        UPDATED_AT,
        med.drug_name,
        med.rxnorm_id,
        med.ndc11,
        med.content_hash,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_alias_membership "
        "(source_id, alias_version_id, upstream_medication_id, medication_version_id, rxnorm_id, drug_tier, "
        "prior_authorization, step_therapy, quantity_limit, variant_hash) "
        "VALUES ($1, $2, $3, $4, $5, $6, false, false, false, $7)",
        source_id,
        alias_ver,
        med.upstream_medication_id,
        med_ver,
        med.rxnorm_id,
        med.drug_tier,
        "2" * 64,
    )
    await conn.execute(
        f"INSERT INTO {schema}.fhir_formulary_current (source_id, dataset_id, generation, published_at) "
        "VALUES ($1, $2, 1, $3)",
        source_id,
        dataset_id,
        PUBLISHED_AT,
    )
    return med_ver


async def _seed_legacy_source(conn, catalog_schema: str, source_id: str, list_id: str, title: str) -> dict[str, str]:
    """Seed one published legacy formulary source into catalog_schema and return its IDs."""
    schema = quoted(catalog_schema)
    plan = _plan_record(LEGACY_BASE, list_id, title, ("LEG-ALIAS-1",))
    med = _med_record(
        "leg-med-1", rxnorm_id="197361", ndc11="00093005809", tier="GENERIC", prior_auth=False, aliases=("LEG-ALIAS-1",)
    )
    dataset_id = stable_id("ffd_", source_id, f"legacy-run-{list_id}")
    async with conn.transaction():
        await _insert_legacy_plan_rows(conn, schema, source_id, dataset_id, plan)
        alias_id, alias_ver = await _insert_legacy_alias_rows(conn, schema, source_id, dataset_id, plan)
        med_ver = await _insert_legacy_med_and_current_rows(conn, schema, source_id, dataset_id, alias_ver, med)
    return {"formulary_id": plan.public_id, "alias_id": alias_id, "drug_id": med_ver}


async def _publish_named_fixture(conn, fixture: _NamedFixtureSpec) -> dict[str, Any]:
    """Build and atomically publish one synthetic named formulary edition and return its IDs."""
    plan = _plan_record(fixture.base_url, fixture.list_id, fixture.title, ("NAMED-A", "NAMED-B"))
    med_a = _med_record(
        "med-a",
        rxnorm_id="1049502",
        ndc11="00093005801",
        tier="PREFERRED",
        prior_auth=True,
        aliases=("NAMED-A", "NAMED-B"),
        alt_refs=("MedicationKnowledge/med-b", "MedicationKnowledge/unresolved-x"),
    )
    med_b = _med_record(
        "med-b",
        rxnorm_id="860975",
        ndc11="00093005802",
        tier="GENERIC",
        prior_auth=False,
        aliases=("NAMED-A", "NAMED-B"),
    )
    dataset_id = stable_id("ffd_", fixture.source_id, fixture.run_id)
    spec = NamedEditionSpec(
        catalog_schema=fixture.catalog_schema,
        source_id=fixture.source_id,
        dataset_id=dataset_id,
        run_id=fixture.run_id,
        previous_dataset_id=fixture.previous_dataset_id,
        cutoff_at=CUTOFF_AT,
        acquisition_contract_hash="c" * 64,
        intent="requested",
        coverage=fixture.coverage,
    )
    bundle = EditionPlanBundle(plan, {"NAMED-A": (med_a, med_b), "NAMED-B": (med_a,)})
    build = await build_named_edition(conn, spec, (bundle,), options=EditionBuildOptions(should_vacuum=False))
    pub = await publish_named_edition(
        conn,
        catalog_schema=fixture.catalog_schema,
        source_id=fixture.source_id,
        dataset_id=dataset_id,
        expected_previous_dataset_id=fixture.previous_dataset_id,
    )
    return {
        "build": build,
        "pub": pub,
        "formulary_id": plan.public_id,
        "alias_a": stable_id("ffa_", fixture.source_id, plan.public_id, "NAMED-A"),
        "alias_b": stable_id("ffa_", fixture.source_id, plan.public_id, "NAMED-B"),
        "drug_a": medication_version_id(fixture.source_id, med_a),
        "drug_b": medication_version_id(fixture.source_id, med_b),
    }


async def _assert_all_five_endpoints_and_filters(
    session_factory, named_info: dict[str, Any], expected_ids: set[str]
) -> str:
    async with session_factory() as session:
        page1 = await read_current_fhir_formularies(session, limit=1, environment=SERVING_ENV)
        assert page1.next_cursor is not None
        seen_ids = [entry.formulary_id for entry in page1.items]
        next_cursor = page1.next_cursor
        while next_cursor is not None:
            next_page = await read_current_fhir_formularies(
                session, limit=1, cursor=next_cursor, environment=SERVING_ENV
            )
            seen_ids.extend(entry.formulary_id for entry in next_page.items)
            next_cursor = next_page.next_cursor
        assert set(seen_ids) == expected_ids
        assert seen_ids == sorted(seen_ids)

        detail = await read_current_fhir_formulary(session, named_info["formulary_id"], environment=SERVING_ENV)
        detail_by_field = public_fhir_formulary_payload(detail)
        assert detail_by_field["formulary_id"] == named_info["formulary_id"]
        assert detail_by_field["coverage"] is None

        alias_page = await read_current_fhir_formulary_aliases(
            session, named_info["formulary_id"], limit=1, environment=SERVING_ENV
        )
        assert len(alias_page.items) == 1
        assert alias_page.next_cursor is not None
        alias_page2 = await read_current_fhir_formulary_aliases(
            session, named_info["formulary_id"], limit=1, cursor=alias_page.next_cursor, environment=SERVING_ENV
        )
        assert {entry.alias_id for entry in (*alias_page.items, *alias_page2.items)} == {
            named_info["alias_a"],
            named_info["alias_b"],
        }

        filtered_page = await read_current_fhir_formulary_drug_page(
            session,
            named_info["formulary_id"],
            named_info["alias_a"],
            filters=FHIRFormularyDrugFilters(
                rxnorm_id="1049502", ndc11="00093005801", tier="PREFERRED", prior_authorization=True
            ),
            limit=10,
            environment=SERVING_ENV,
        )
        assert len(filtered_page.items) == 1
        drug_payload = public_fhir_formulary_drug_payload(filtered_page.items[0])
        assert drug_payload["drug_id"] == named_info["drug_a"]
        assert drug_payload["alternatives"] == {"resolved_drug_ids": [named_info["drug_b"]], "unresolved_count": 1}

        exact_drug = await read_current_fhir_formulary_drug(
            session, named_info["formulary_id"], named_info["alias_a"], named_info["drug_a"], environment=SERVING_ENV
        )
        assert exact_drug == filtered_page.items[0]
        return page1.next_cursor


async def _read_formulary_epoch(session_factory) -> str | None:
    """Fetch uncached fhir_formulary serving epoch in its own session."""
    clear_serving_epochs_cache()
    async with session_factory() as session:
        return await get_domain_serving_epoch(session, "fhir_formulary")


async def _assert_mixed_supersession_and_summary(
    session_factory,
    catalog_schema: str,
    overlapped_id: str,
    uhc_formulary_id: str,
) -> None:
    """Verify named edition supersedes legacy overlap, exposes UHC coverage, and sums metrics."""
    async with session_factory() as session:
        with pytest.raises(FHIRFormularyNotFoundError):
            await read_current_fhir_formulary(session, overlapped_id, environment=SERVING_ENV)
        uhc_detail = await read_current_fhir_formulary(session, uhc_formulary_id, environment=SERVING_ENV)
        assert public_fhir_formulary_payload(uhc_detail)["coverage"] == {
            "status": "partial",
            "expected_artifact_count": 48,
            "included_artifact_count": 45,
            "missing_artifact_count": 3,
        }
    async with session_factory() as session:
        summary_by_field = await _formularies_section(session, catalog_schema, include_heavy_counts=False)
        assert summary_by_field["fhir_formulary_sources_count"] == 3
        assert summary_by_field["fhir_formularies_count"] == 3
        assert summary_by_field["drug_coverage_rows_count"] == 7


async def _assert_advance_cursor_conflict_and_rollback(
    conn,
    session_factory,
    catalog_schema: str,
    named_v1: dict[str, Any],
    stale_cursor: str,
    epoch_v1: str | None,
) -> str:
    """Publish gen 2, verify epoch change and cursor 409, then roll back cleanly to V1."""
    named_v2 = await _publish_named_fixture(
        conn,
        _NamedFixtureSpec(
            catalog_schema=catalog_schema,
            source_id="overlap-src",
            run_id="named-v2",
            base_url=NAMED_BASE,
            list_id="named-list-1",
            title="Named Plan V2",
            previous_dataset_id=named_v1["build"].dataset_id,
        ),
    )
    epoch_v2 = await _read_formulary_epoch(session_factory)
    assert epoch_v2 != epoch_v1
    async with session_factory() as session:
        with pytest.raises(FHIRFormularyCursorConflictError):
            await read_current_fhir_formularies(session, limit=1, cursor=stale_cursor, environment=SERVING_ENV)
        detail_v2 = await read_current_fhir_formulary(session, named_v2["formulary_id"], environment=SERVING_ENV)
        assert detail_v2.title == "Named Plan V2"

    await rollback_named_edition(conn, catalog_schema=catalog_schema, source_id="overlap-src")
    assert await _read_formulary_epoch(session_factory) == epoch_v1
    async with session_factory() as session:
        restored = await read_current_fhir_formulary(session, named_v1["formulary_id"], environment=SERVING_ENV)
        assert restored.title == "Named Plan V1"
    return named_v2["build"].schema_name


async def _setup_legacy_schema(migration_engine, catalog_schema: str, suffix: str) -> None:
    """Create catalog_schema and apply the legacy formulary migrations."""
    async with migration_engine.begin() as mig_conn:
        await mig_conn.exec_driver_sql(f"CREATE SCHEMA {quoted(catalog_schema)}")
    for index, migration_path in enumerate(LEGACY_MIGRATION_PATHS):
        await run_migration(migration_engine, load_migration(migration_path, f"dual_leg_{suffix}_{index}"), "upgrade")


async def _publish_mixed_named_editions(conn, catalog_schema: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Publish overlap-src and partial UHC named editions into catalog_schema."""
    named_v1 = await _publish_named_fixture(
        conn, _NamedFixtureSpec(catalog_schema, "overlap-src", "named-v1", NAMED_BASE, "named-list-1", "Named Plan V1")
    )
    uhc_named = await _publish_named_fixture(
        conn,
        _NamedFixtureSpec(
            catalog_schema,
            UHC_FORMULARY_SOURCE_ID,
            "uhc-v1",
            UHC_BASE,
            "uhc-list-1",
            "UHC Partial Plan",
            coverage=NamedEditionCoverage(48, 45, 3),
        ),
    )
    return named_v1, uhc_named


async def _cleanup_dual_serving_catalog(conn, catalog_schema: str, created_schemas: list[str]) -> None:
    build_schemas = [
        str(entry["schema_name"])
        for entry in await conn.fetch(
            "SELECT schema_name FROM formulary_editions.edition_build WHERE catalog_schema = $1",
            catalog_schema,
        )
    ]
    await conn.execute("DELETE FROM formulary_editions.current_edition WHERE catalog_schema = $1", catalog_schema)
    await conn.execute("DELETE FROM formulary_editions.edition_build WHERE catalog_schema = $1", catalog_schema)
    for schema_name in sorted(set(created_schemas) | set(build_schemas)):
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


@pytest.mark.asyncio
async def test_dual_serving_legacy_named_mixed_epochs_and_coverage(monkeypatch) -> None:
    """Prove all 5 endpoints, cursor 409, UHC coverage, serving_epochs, and coverage summary across modes."""
    url = database_url()
    suffix = uuid.uuid4().hex
    catalog_schema = f"fhir_twin_test_{suffix}"
    migration_engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    serving_engine = create_async_engine(
        url.set(drivername="postgresql+asyncpg"),
        execution_options={"schema_translate_map": {FHIRFormularyDataset.__table__.schema: catalog_schema}},
    )
    session_factory = async_sessionmaker(serving_engine, expire_on_commit=False)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    monkeypatch.setattr(serving_epochs, "_DEFAULT_CACHE_TTL_SECONDS", 0.0)
    conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await _setup_legacy_schema(migration_engine, catalog_schema, suffix)
        legacy_only = await _seed_legacy_source(conn, catalog_schema, "legacy-only-src", "legacy-list-1", "Legacy Plan")
        overlapped = await _seed_legacy_source(conn, catalog_schema, "overlap-src", "overlap-legacy", "Old Overlap")
        epoch_legacy = await _read_formulary_epoch(session_factory)
        async with session_factory() as session:
            assert (
                await read_current_fhir_formulary(session, legacy_only["formulary_id"], environment=SERVING_ENV)
            ).title == "Legacy Plan"

        await run_migration(migration_engine, load_migration(POINTER_MIGRATION_PATH, f"dual_ptr_{suffix}"), "upgrade")
        named_v1, uhc_named = await _publish_mixed_named_editions(conn, catalog_schema)
        created_schemas.extend((named_v1["build"].schema_name, uhc_named["build"].schema_name))

        await _assert_mixed_supersession_and_summary(
            session_factory, catalog_schema, overlapped["formulary_id"], uhc_named["formulary_id"]
        )
        stale_cursor = await _assert_all_five_endpoints_and_filters(
            session_factory,
            named_v1,
            {legacy_only["formulary_id"], named_v1["formulary_id"], uhc_named["formulary_id"]},
        )
        epoch_mixed_v1 = await _read_formulary_epoch(session_factory)
        assert epoch_mixed_v1 != epoch_legacy
        created_schemas.append(
            await _assert_advance_cursor_conflict_and_rollback(
                conn, session_factory, catalog_schema, named_v1, stale_cursor, epoch_mixed_v1
            )
        )
    finally:
        await _cleanup_dual_serving_catalog(conn, catalog_schema, created_schemas)
        await conn.close()
        await serving_engine.dispose()
        await drop_schema(migration_engine, catalog_schema)
        await migration_engine.dispose()


@pytest.mark.asyncio
async def test_named_only_serving_without_legacy_tables(monkeypatch) -> None:
    """Prove all 5 endpoints, serving_epochs, and coverage summary work with zero legacy tables."""
    url = database_url()
    suffix = uuid.uuid4().hex[:12]
    catalog_schema = f"fhir_named_only_{suffix}"
    migration_engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    serving_engine = create_async_engine(
        url.set(drivername="postgresql+asyncpg"),
        execution_options={"schema_translate_map": {FHIRFormularyDataset.__table__.schema: catalog_schema}},
    )
    session_factory = async_sessionmaker(serving_engine, expire_on_commit=False)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    monkeypatch.setattr(serving_epochs, "_DEFAULT_CACHE_TTL_SECONDS", 0.0)
    conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await run_migration(migration_engine, load_migration(POINTER_MIGRATION_PATH, f"named_only_{suffix}"), "upgrade")
        async with session_factory() as session:
            empty_page = await read_current_fhir_formularies(session, limit=10, environment=SERVING_ENV)
            assert empty_page.items == ()
            assert empty_page.next_cursor is None
            with pytest.raises(FHIRFormularyNotFoundError):
                await read_current_fhir_formulary(
                    session, public_formulary_id(NAMED_BASE, "missing-list"), environment=SERVING_ENV
                )
        first = await _publish_named_fixture(
            conn, _NamedFixtureSpec(catalog_schema, "named-only-1", "run-1", NAMED_BASE, "only-list-1", "Only One")
        )
        created_schemas.append(first["build"].schema_name)
        second = await _publish_named_fixture(
            conn, _NamedFixtureSpec(catalog_schema, "named-only-2", "run-1", NAMED_BASE, "only-list-2", "Only Two")
        )
        created_schemas.append(second["build"].schema_name)

        await _assert_all_five_endpoints_and_filters(
            session_factory, first, {first["formulary_id"], second["formulary_id"]}
        )
        assert await _read_formulary_epoch(session_factory) is not None
        async with session_factory() as session:
            summary_by_field = await _formularies_section(session, catalog_schema, include_heavy_counts=False)
            assert summary_by_field["fhir_formulary_sources_count"] == 2
            assert summary_by_field["fhir_formularies_count"] == 2
            assert summary_by_field["drug_coverage_rows_count"] == 6
    finally:
        await _cleanup_dual_serving_catalog(conn, catalog_schema, created_schemas)
        await conn.close()
        await serving_engine.dispose()
        await migration_engine.dispose()
