# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL proof for named-edition bounded COPY, dedup, and anti-join verification."""

from __future__ import annotations

import datetime as dt
import hashlib
import uuid
from datetime import timedelta
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from db.plan_release_storage import storage_relation
from process.formulary_fhir.edition_copy import (
    EditionBuildOptions,
    EditionPlanBundle,
    NamedEditionCoverage,
    NamedEditionSpec,
    NamedEditionVerificationError,
    build_named_edition,
    verify_named_edition,
)
from process.formulary_fhir.edition_publish import retire_edition_schema
from process.formulary_fhir.edition_schema import edition_schema_name, validate_edition_schema_name
from process.formulary_fhir.identity import canonical_list_identity, fhir_content_hash, public_formulary_id
from process.formulary_fhir.parser import resolve_alternative_references
from process.formulary_fhir.repository_admission_proof import ALTERNATIVE_EVIDENCE_DOMAIN
from process.formulary_fhir.repository_proof import source_medication_variant_hash
from process.formulary_fhir.repository_shared import aggregate_hash, json_text, membership_hash, stable_id
from process.formulary_fhir.types import AlternativeCorrection, CoveragePlanRecord, FHIRCoding, MedicationRecord
from process.storage_retention_sweep import _sweep_formulary_editions
from tests.formulary_fhir_twin_admission_pg_support import database_url, load_migration, run_migration

VERSIONS_DIR = Path(__file__).resolve().parents[1] / "alembic" / "versions"
POINTER_MIGRATION_PATH = VERSIONS_DIR / "20261226120000_fhir_formulary_named_edition_pointer.py"
BASE_URL = "https://synthetic-formulary.example.invalid/fhir"
UPDATED_AT = dt.datetime(2026, 12, 1, 8, 0, tzinfo=dt.UTC)
CUTOFF_AT = dt.datetime(2026, 12, 2, 8, 0, tzinfo=dt.UTC)


async def _connect_raw(url):
    return await asyncpg.connect(
        user=url.username,
        password=url.password,
        host=url.host,
        port=url.port,
        database=url.database,
    )


def _sample_plan(list_id: str, aliases: tuple[str, ...]) -> CoveragePlanRecord:
    canonical = canonical_list_identity(BASE_URL, list_id)
    content_hash = fhir_content_hash({"list_id": list_id, "aliases": list(aliases)})
    return CoveragePlanRecord(
        upstream_list_id=list_id,
        public_id=public_formulary_id(BASE_URL, list_id),
        canonical_identity=canonical,
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="current",
        title=f"Plan {list_id}",
        name=f"Formulary {list_id}",
        upstream_date=UPDATED_AT,
        period_start=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        period_end=None,
        source_plan_identifiers=aliases,
        raw_identifiers=({"value": list_id},),
        raw_extensions=({"url": "https://example.invalid/ext", "valueString": list_id},),
        content_hash=content_hash,
    )


def _sample_medication(
    med_id: str,
    *,
    rxnorm_id: str,
    ndc11: str | None,
    tier: str,
    aliases: tuple[str, ...],
    alt_refs: tuple[str, ...] = (),
    shared_ext: str = "common",
) -> MedicationRecord:
    codings = (FHIRCoding("http://www.nlm.nih.gov/research/umls/rxnorm", rxnorm_id, f"Drug {rxnorm_id}"),)
    raw_extensions = ({"url": "https://example.invalid/meta", "valueString": shared_ext},)
    content_hash = fhir_content_hash({"id": med_id, "rx": rxnorm_id, "ndc": ndc11, "ext": shared_ext})
    return MedicationRecord(
        upstream_medication_id=med_id,
        upstream_version_id="1",
        upstream_last_updated=UPDATED_AT,
        status="active",
        drug_name=f"Drug {med_id}",
        rxnorm_id=rxnorm_id,
        ndc11=ndc11,
        codings=codings,
        raw_extensions=raw_extensions,
        source_plan_identifiers=aliases,
        drug_tier=tier,
        prior_authorization=True,
        step_therapy=False,
        quantity_limit=None,
        alternative_references=alt_refs,
        content_hash=content_hash,
    )


def _sample_bundles() -> tuple[EditionPlanBundle, ...]:
    plan_one = _sample_plan("list-alpha", ("PLAN-A", "PLAN-B"))
    plan_two = _sample_plan("list-beta", ("PLAN-C",))
    med_shared = _sample_medication(
        "med-1",
        rxnorm_id="1049502",
        ndc11="00093005801",
        tier="GENERIC",
        aliases=("PLAN-A", "PLAN-B", "PLAN-C"),
        alt_refs=("MedicationKnowledge/med-2", "MedicationKnowledge/missing-9"),
    )
    med_two = _sample_medication(
        "med-2",
        rxnorm_id="1049502",
        ndc11="00093005802",
        tier="PREFERRED",
        aliases=("PLAN-A", "PLAN-B", "PLAN-C"),
    )
    med_three = _sample_medication(
        "med-3",
        rxnorm_id="860975",
        ndc11=None,
        tier="SPECIALTY",
        aliases=("PLAN-C",),
    )
    return (
        EditionPlanBundle(plan_one, {"PLAN-A": (med_shared, med_two), "PLAN-B": (med_shared, med_two)}),
        EditionPlanBundle(plan_two, {"PLAN-C": (med_shared, med_two, med_three)}),
    )


def _expected_hashes(source_id: str, bundles: tuple[EditionPlanBundle, ...], correction: AlternativeCorrection | None):
    cov_lines: list[str] = []
    mem_lines: list[str] = []
    alt_entries: list[tuple[tuple[str, str, str, str], str]] = []
    for bundle in bundles:
        cov_ver = stable_id("ffcv_", source_id, bundle.plan.public_id, bundle.plan.content_hash)
        cov_lines.append(
            "\x1f".join(
                (source_id, bundle.plan.public_id, bundle.plan.canonical_identity, cov_ver, bundle.plan.content_hash)
            )
        )
        for plan_alias in sorted(bundle.plan.source_plan_identifiers):
            alias_id = stable_id("ffa_", source_id, bundle.plan.public_id, plan_alias)
            meds = bundle.medications_by_alias[plan_alias]
            variants_by_id = {
                med.upstream_medication_id: source_medication_variant_hash(med, correction) for med in meds
            }
            alias_hash = membership_hash(variants_by_id)
            alias_ver = stable_id("ffav_", source_id, alias_id, alias_hash)
            mem_lines.append(
                "\x1f".join(
                    (source_id, bundle.plan.public_id, plan_alias, alias_id, alias_ver, str(len(meds)), alias_hash)
                )
            )
            for med in sorted(meds, key=lambda m: m.upstream_medication_id):
                for ev in resolve_alternative_references(
                    med.alternative_references, known_medication_ids=set(variants_by_id), correction=correction
                ):
                    proof_by_field = {
                        "alias_id": alias_id,
                        "alias_version_id": alias_ver,
                        "corrected_reference": ev.corrected_reference,
                        "evidence": {"same_alias": True},
                        "raw_reference": ev.raw_reference,
                        "resolved": ev.is_resolved,
                        "resolved_medication_id": ev.resolved_medication_id,
                        "rule_version": ev.rule_version,
                        "upstream_medication_id": med.upstream_medication_id,
                    }
                    alt_entries.append(
                        ((alias_id, alias_ver, med.upstream_medication_id, ev.raw_reference), json_text(proof_by_field))
                    )
    alt_digest = hashlib.sha256(f"{ALTERNATIVE_EVIDENCE_DOMAIN}\n".encode("ascii"))
    for _key, proof_line in sorted(alt_entries, key=lambda pair: pair[0]):
        alt_digest.update(proof_line.encode("utf-8") + b"\n")
    return (
        aggregate_hash("fhir-formulary-coverage-v1", cov_lines),
        aggregate_hash("fhir-formulary-membership-v1", mem_lines),
        alt_digest.hexdigest(),
    )


def test_edition_schema_naming_and_validation() -> None:
    schema_a = edition_schema_name("mrf", "source-a", "ffd_" + "1" * 48)
    schema_b = edition_schema_name("mrf_other", "source-a", "ffd_" + "1" * 48)
    assert schema_a != schema_b
    assert validate_edition_schema_name(schema_a) == schema_a
    with pytest.raises(ValueError):
        validate_edition_schema_name("mrf")
    with pytest.raises(ValueError):
        validate_edition_schema_name("formulary_edition_nothex")


async def _assert_dedup_and_roundtrip(conn, schema_name: str) -> None:
    """Assert codings and metadata tables deduplicate properly and round-trip losslessly."""
    med_count = await conn.fetchval(f"SELECT count(*) FROM {storage_relation(schema_name, 'medication')}")
    codings_count = await conn.fetchval(f"SELECT count(*) FROM {storage_relation(schema_name, 'medication_codings')}")
    metadata_count = await conn.fetchval(f"SELECT count(*) FROM {storage_relation(schema_name, 'medication_metadata')}")
    assert (med_count, codings_count, metadata_count) == (3, 2, 3)

    roundtrip = await conn.fetchrow(
        f"SELECT c.codings_json, md.metadata_json FROM {storage_relation(schema_name, 'medication')} m "
        f"JOIN {storage_relation(schema_name, 'medication_codings')} c ON c.codings_hash = m.codings_hash "
        f"JOIN {storage_relation(schema_name, 'medication_metadata')} md ON md.metadata_hash = m.metadata_hash "
        "WHERE m.upstream_medication_id = 'med-1'"
    )
    assert '"1049502"' in roundtrip["codings_json"]
    assert '"MedicationKnowledge/med-2"' in roundtrip["metadata_json"]


@pytest.mark.asyncio
async def test_bounded_copy_deduplication_hash_parity_and_resume(monkeypatch) -> None:
    """Verify bounded COPY, codings/metadata dedup, exact legacy hash parity, and rebuild resume."""
    url = database_url()
    suffix = uuid.uuid4().hex[:12]
    catalog_schema = f"fhir_copy_{suffix}"
    source_id = f"src-copy-{suffix}"
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await run_migration(engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_{suffix}"), "upgrade")
        bundles = _sample_bundles()
        correction = AlternativeCorrection(prefix="MI-", rule_version="rule-v1")
        spec = NamedEditionSpec(
            catalog_schema=catalog_schema,
            source_id=source_id,
            dataset_id=stable_id("ffd_", source_id, "run-1"),
            run_id="run-1",
            previous_dataset_id=None,
            cutoff_at=CUTOFF_AT,
            acquisition_contract_hash="a" * 64,
            intent="requested",
            alternative_correction=correction,
            coverage=NamedEditionCoverage(48, 46, 2),
        )
        options = EditionBuildOptions(copy_batch_rows=2, copy_batch_bytes=2048, max_dedup_cache_entries=1)
        created_schemas.append(edition_schema_name(catalog_schema, source_id, spec.dataset_id))
        outcome = await build_named_edition(conn, spec, bundles, options=options)

        expected_cov, expected_mem, expected_alt = _expected_hashes(source_id, bundles, correction)
        assert (outcome.list_count, outcome.alias_count, outcome.medication_count, outcome.alternative_count) == (
            2,
            3,
            7,
            6,
        )
        assert (outcome.coverage_hash, outcome.membership_hash, outcome.alternative_hash) == (
            expected_cov,
            expected_mem,
            expected_alt,
        )
        await _assert_dedup_and_roundtrip(conn, outcome.schema_name)
        rebuilt = await build_named_edition(conn, spec, bundles, options=EditionBuildOptions(should_vacuum=False))
        assert rebuilt == outcome
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.execute("DELETE FROM formulary_editions.edition_build WHERE catalog_schema = $1", catalog_schema)
        await conn.close()
        await engine.dispose()


_CORRUPTION_MUTATIONS = (
    (
        "orphan_alias_plan",
        lambda s: f"DELETE FROM {storage_relation(s, 'coverage_plan')} WHERE upstream_list_id = 'list-beta'",
    ),
    (
        "orphan_membership_alias",
        lambda s: f"DELETE FROM {storage_relation(s, 'drug_plan_alias')} WHERE source_plan_identifier = 'PLAN-C'",
    ),
    (
        "orphan_membership_medication",
        lambda s: f"DELETE FROM {storage_relation(s, 'medication')} WHERE upstream_medication_id = 'med-3'",
    ),
    (
        "orphan_medication_codings",
        lambda s: f"DELETE FROM {storage_relation(s, 'medication_codings')} WHERE codings_json::text LIKE '%860975%'",
    ),
    (
        "orphan_medication_metadata",
        lambda s: (
            f"DELETE FROM {storage_relation(s, 'medication_metadata')} WHERE metadata_json::text LIKE '%missing-9%'"
        ),
    ),
    (
        "orphan_alternative_owner",
        lambda s: f"DELETE FROM {storage_relation(s, 'alias_membership')} WHERE upstream_medication_id = 'med-1'",
    ),
    (
        "orphan_alternative_target",
        lambda s: f"DELETE FROM {storage_relation(s, 'alias_membership')} WHERE upstream_medication_id = 'med-2'",
    ),
    (
        "alias_membership_variant_hash_mismatch",
        lambda s: (
            f"UPDATE {storage_relation(s, 'alias_membership')} SET drug_tier = 'TAMPERED' WHERE upstream_medication_id = 'med-1'"
        ),
    ),
    (
        "alias_membership_hash_mismatch",
        lambda s: (
            f"UPDATE {storage_relation(s, 'drug_plan_alias')} SET membership_hash = repeat('0', 64) WHERE source_plan_identifier = 'PLAN-C'"
        ),
    ),
    (
        "coverage_hash_mismatch",
        lambda s: f"UPDATE {storage_relation(s, 'edition_header')} SET coverage_hash = repeat('0', 64)",
    ),
    (
        "membership_hash_mismatch",
        lambda s: f"UPDATE {storage_relation(s, 'edition_header')} SET membership_hash = repeat('0', 64)",
    ),
    (
        "alternative_hash_mismatch",
        lambda s: f"UPDATE {storage_relation(s, 'edition_header')} SET alternative_hash = repeat('0', 64)",
    ),
    ("aggregate_count_mismatch", lambda s: f"UPDATE {storage_relation(s, 'edition_header')} SET list_count = 99"),
)


async def _assert_corruption_detected(
    conn,
    *,
    catalog_schema: str,
    source_id: str,
    bundles: tuple[EditionPlanBundle, ...],
    index: int,
    expected_code: str,
    sql_builder,
    created_schemas: list[str],
) -> str:
    """Build a fresh edition, inject one corruption, assert verify fails, and retire the schema."""
    dataset_id = stable_id("ffd_", source_id, f"mut-{index}")
    created_schemas.append(edition_schema_name(catalog_schema, source_id, dataset_id))
    spec = NamedEditionSpec(
        catalog_schema=catalog_schema,
        source_id=source_id,
        dataset_id=dataset_id,
        run_id=f"mut-{index}",
        previous_dataset_id=None,
        cutoff_at=CUTOFF_AT,
        acquisition_contract_hash="b" * 64,
        intent="requested",
    )
    outcome = await build_named_edition(conn, spec, bundles, options=EditionBuildOptions(should_vacuum=False))
    await conn.execute(sql_builder(outcome.schema_name))
    with pytest.raises(NamedEditionVerificationError) as exc_info:
        await verify_named_edition(conn, outcome.schema_name, catalog_schema=catalog_schema)
    if expected_code in {"orphan_membership_alias", "orphan_alternative_owner", "orphan_alternative_target"}:
        assert exc_info.value.code in {expected_code, "plan_alias_set_mismatch", "alias_membership_count_mismatch"}
    else:
        assert exc_info.value.code == expected_code
    assert await retire_edition_schema(conn, outcome.schema_name, should_drop=False) == "retired"
    return outcome.schema_name


@pytest.mark.asyncio
async def test_set_based_anti_joins_catch_every_corruption_and_sweep_cleans_up(monkeypatch) -> None:
    """Prove verify_named_edition catches every orphan/mismatch case and retention sweeps retired schemas."""
    url = database_url()
    suffix = uuid.uuid4().hex[:12]
    catalog_schema = f"fhir_verify_{suffix}"
    source_id = f"src-verify-{suffix}"
    engine = create_async_engine(url.set(drivername="postgresql+asyncpg"))
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", catalog_schema)
    monkeypatch.setenv("DB_SCHEMA", catalog_schema)
    conn = await _connect_raw(url)
    created_schemas: list[str] = []
    try:
        await run_migration(engine, load_migration(POINTER_MIGRATION_PATH, f"ptr_v_{suffix}"), "upgrade")
        bundles = _sample_bundles()
        for index, (expected_code, sql_builder) in enumerate(_CORRUPTION_MUTATIONS):
            await _assert_corruption_detected(
                conn,
                catalog_schema=catalog_schema,
                source_id=source_id,
                bundles=bundles,
                index=index,
                expected_code=expected_code,
                sql_builder=sql_builder,
                created_schemas=created_schemas,
            )

        listed = await _sweep_formulary_editions(conn, timedelta(hours=1), should_execute=False)
        assert set(created_schemas).issubset(set(listed["schemas"]))
        executed = await _sweep_formulary_editions(conn, timedelta(hours=1), should_execute=True)
        assert set(created_schemas).issubset(set(executed["schemas"]))
        remaining = await conn.fetchval(
            "SELECT count(*) FROM pg_catalog.pg_namespace WHERE nspname = ANY($1::text[])",
            created_schemas,
        )
        assert remaining == 0
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.execute("DELETE FROM formulary_editions.edition_build WHERE catalog_schema = $1", catalog_schema)
        await conn.close()
        await engine.dispose()
