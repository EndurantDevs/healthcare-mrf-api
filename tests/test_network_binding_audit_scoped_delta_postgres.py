# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and fail-closed tests for scoped delta binding audits."""

from __future__ import annotations

import hashlib
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_binding_audit_delta as audit_delta
from process import network_binding_audit_parallel as audit_parallel
from process import network_binding_scratch_parallel as binding_scratch
from process import network_compact_preparation as compact_prep
from process import network_phase_transactions as phases
from process.network_address_artifact import CONTRACT as ADDR_ARTIFACT_CONTRACT
from process.network_address_projection import PinnedAddressSource
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_compact_offices import CompactOfficeSources, OfficeRepin, compact_bound_office_sql
from process.network_compact_readiness import COMPONENT as COMPACT_COMPONENT
from process.network_factored_membership import FACTORED_RETENTION_REVISION
from process.network_membership_copy import MembershipCopyTarget
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_source_retention import SUMMARY_KEY as RETENTION_KEY
from process.registry_source_retention import registry_source_retention_sha256
from tests.test_network_binding_scratch_parallel_postgres import _pin_test_phase
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn

pytestmark = pytest.mark.asyncio


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def _open(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return _open


def _sha(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


def _synthetic_address_artifact(base_schema: str, *, origin_generation: int = 1) -> dict:
    local_lineage = str(UUID(int=101))
    origin_lineage = str(UUID(int=202))
    authority_by_field = {
        "local_lineage_id": local_lineage,
        "local_generation": origin_generation,
        "origin_lineage_id": origin_lineage,
        "origin_generation": origin_generation,
        "published_at": "2026-10-01T00:00:00.000000Z",
    }
    gen_sha = hashlib.sha256(
        json.dumps(authority_by_field, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()
    body_by_field = {
        "contract": ADDR_ARTIFACT_CONTRACT,
        "revision": 2,
        "namespace": {"name": base_schema},
        "table": {"schema_name": base_schema, "table_name": "entity_address_unified"},
        "retained_table": {
            "schema_name": base_schema,
            "table_name": f"entity_address_unified_retained_{origin_generation}",
        },
        "authority": authority_by_field,
        "generation_id": gen_sha,
        "alias_generation": 0,
    }
    desc_sha = hashlib.sha256(
        json.dumps(body_by_field, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()
    return {**body_by_field, "descriptor_sha256": desc_sha}


@dataclass(frozen=True)
class _DeltaAuditFixture:
    control_schema: str
    base_schema: str
    pred_schema: str
    pred_candidate_id: str
    dataset_id: str
    schema_id: str
    producer_id: str
    address_source: PinnedAddressSource
    address_artifact: dict
    manifest: PinnedNetworkServingManifest


@dataclass(frozen=True)
class _FallbackCaseSpec:
    mutate_fn: object = None
    candidate_kwargs: dict | None = None
    should_use_scoped_delta: bool = False


async def _seed_predecessor_control_row(
    conn: asyncpg.Connection,
    control_schema: str,
    pred_schema: str,
    pred_cand_id: str,
    address_source: PinnedAddressSource,
    artifact_by_field: dict,
) -> tuple[str, str, str, dict]:
    """Create the control table and insert a clean published predecessor candidate row."""
    dataset_id, schema_id, producer_id = str(UUID(int=11)), str(UUID(int=12)), str(UUID(int=13))
    await conn.execute(
        f'CREATE TABLE "{control_schema}".network_membership_candidate ('
        "candidate_id uuid PRIMARY KEY, dataset_id uuid NOT NULL, schema_id uuid NOT NULL, "
        "producer_id uuid NOT NULL, schema_name text NOT NULL, state text NOT NULL, "
        "index_ready boolean NOT NULL DEFAULT false, approved_custom_revision integer NOT NULL DEFAULT 0, "
        "expected_head integer, source_generations jsonb NOT NULL, validation_json jsonb NOT NULL)"
    )
    pred_validation_by_field = {
        "valid": True,
        "orphan_bindings": 0,
        "address_source": {
            "schema_name": address_source.schema_name,
            "table_name": address_source.table_name,
            "generation_id": address_source.generation_id,
        },
        "serving_readiness": {
            "component": COMPACT_COMPONENT,
            "readiness_revision": 1,
            "ready": True,
            "address_artifact": artifact_by_field,
        },
    }
    pred_generations_by_source = {
        "unified_address": address_source.generation_id,
        INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
    }
    await conn.execute(
        f'INSERT INTO "{control_schema}".network_membership_candidate VALUES '
        "($1,$2,$3,$4,$5,'published',true,0,NULL,$6::jsonb,$7::jsonb)",
        UUID(pred_cand_id),
        UUID(dataset_id),
        UUID(schema_id),
        UUID(producer_id),
        pred_schema,
        json.dumps(pred_generations_by_source),
        json.dumps(pred_validation_by_field),
    )
    return dataset_id, schema_id, producer_id, pred_generations_by_source


async def _seed_base_and_control_tables(
    conn: asyncpg.Connection,
    control_schema: str,
    base_schema: str,
    pred_schema: str,
    pred_cand_id: str,
    address_source: PinnedAddressSource,
    artifact_by_field: dict,
) -> tuple[str, str, str, dict]:
    """Create fixture schemas, populate padded address rows, and seed the predecessor control row."""
    for schema_name in (control_schema, base_schema, pred_schema):
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f'CREATE TABLE "{base_schema}".entity_address_unified ('
        "location_key varchar(64) PRIMARY KEY, entity_type text NOT NULL, "
        "entity_id text NOT NULL, row_origin text NOT NULL DEFAULT 'cms', pad text NOT NULL)"
    )
    await conn.execute(
        f'INSERT INTO "{base_schema}".entity_address_unified '
        "SELECT 'lk-' || lpad(g::text, 4, '0'), 'npi', (1000000000 + g)::text, 'cms', repeat('x', 300) "
        "FROM generate_series(1, 2000) g"
    )
    await conn.execute(f'VACUUM ANALYZE "{base_schema}".entity_address_unified')
    return await _seed_predecessor_control_row(
        conn, control_schema, pred_schema, pred_cand_id, address_source, artifact_by_field
    )


async def _create_delta_audit_fixture(conn: asyncpg.Connection, tag: str) -> tuple[_DeltaAuditFixture, list[str]]:
    """Create isolated control, base address, and published predecessor schemas for delta audit tests."""
    control_schema = f"da_ctl_{tag}"
    base_schema = f"da_base_{tag}"
    pred_cand_id = str(uuid4())
    pred_schema = "network_candidate_" + UUID(pred_cand_id).hex
    artifact_by_field = _synthetic_address_artifact(base_schema, origin_generation=1)
    address_source = PinnedAddressSource(base_schema, "entity_address_unified", artifact_by_field["generation_id"])
    dataset_id, schema_id, producer_id, pred_generations_by_source = await _seed_base_and_control_tables(
        conn, control_schema, base_schema, pred_schema, pred_cand_id, address_source, artifact_by_field
    )
    manifest = PinnedNetworkServingManifest(
        generation_id=10,
        candidate_id=pred_cand_id,
        schema_name=pred_schema,
        schema_revision=1,
        source_generations=pred_generations_by_source,
        approved_custom_revision=0,
        manifest_sha256=_sha("manifest-10"),
        address_relation=CompactAddressRelation(base_schema, "entity_address_unified"),
    )
    object.__setattr__(
        manifest,
        "_compact_layout",
        bind_compact_slice_contract(
            CompactNetworkLayout(
                CompactAddressRelation(pred_schema, "network_slice_ref"),
                CompactAddressRelation(base_schema, "entity_address_unified"),
                (CompactEdgeArtifact(pred_cand_id, pred_schema),),
            ),
            2,
            has_dict_network_ids=True,
        ),
    )
    fx = _DeltaAuditFixture(
        control_schema=control_schema,
        base_schema=base_schema,
        pred_schema=pred_schema,
        pred_candidate_id=pred_cand_id,
        dataset_id=dataset_id,
        schema_id=schema_id,
        producer_id=producer_id,
        address_source=address_source,
        address_artifact=artifact_by_field,
        manifest=manifest,
    )
    return fx, [control_schema, base_schema, pred_schema]


def _candidate_dict(
    fx: _DeltaAuditFixture,
    cand_id: str,
    cand_schema: str,
    *,
    artifact_override: dict | None = None,
    preservation_by_field: dict | None = None,
    custom_pair_count: int = 0,
) -> dict:
    retention_by_field = {
        "component": "registry_source_retention",
        "revision": FACTORED_RETENTION_REVISION,
        "table_name": "network_office_membership",
        "source_generation_sha256": _sha("stage-gen"),
        "source_rows": 50,
        "suppressed_source_rows": 0,
        "add_rows": 0,
        "remove_rows": 0,
        "effective_rows": 50,
    }
    validation_by_field: dict[str, object] = {
        "serving_readiness": {"address_artifact": artifact_override or fx.address_artifact},
        RETENTION_KEY: retention_by_field,
    }
    if preservation_by_field is not None:
        validation_by_field["registry_network_preservation"] = preservation_by_field
    generations_by_source = {
        "unified_address": fx.address_source.generation_id,
        INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
        RETENTION_KEY: registry_source_retention_sha256(retention_by_field),
    }
    if custom_pair_count > 0:
        generations_by_source["custom_membership"] = _sha("custom")
    return {
        "candidate_id": cand_id,
        "dataset_id": fx.dataset_id,
        "schema_id": fx.schema_id,
        "producer_id": fx.producer_id,
        "schema_name": cand_schema,
        "state": "sealed",
        "index_ready": False,
        "approved_custom_revision": 1 if custom_pair_count > 0 else 0,
        "expected_head": fx.manifest.generation_id,
        "expected_rows": 50,
        "source_generations": generations_by_source,
        "validation_json": validation_by_field,
    }


async def _stage_and_adopt_bindings(
    conn: asyncpg.Connection,
    dsn: str,
    fx: _DeltaAuditFixture,
    cand_schema: str,
    cand_id: str,
    carried_bindings: list[tuple],
    delta_batches: list[list[tuple]],
) -> tuple[MembershipCopyTarget, binding_scratch.PrebuiltBindingScratch]:
    await conn.execute(f'CREATE SCHEMA "{cand_schema}"')
    copy_target = MembershipCopyTarget(fx.dataset_id, fx.schema_id, fx.producer_id, cand_id, cand_schema)
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn):
            _pin_test_phase(conn)
            prepop = await binding_scratch.acquire_empty_binding_scratch(conn)
            assert prepop is not None
            prepop_rel = await binding_scratch.create_binding_scratch_table(conn, prepop)
            await conn.executemany(f"INSERT INTO {prepop_rel} VALUES ($1,$2,$3,$4,$5,$6)", carried_bindings)
            prepop.carried_predecessor_generation = fx.manifest.generation_id
            prepop.carried_predecessor_candidate_id = fx.pred_candidate_id
            prepop.carried_predecessor_schema = fx.pred_schema

            delta_rels: list[str] = []
            for idx, batch in enumerate(delta_batches):
                tbl = f"delta_src_{idx}_{uuid4().hex[:8]}"
                await conn.execute(
                    f'CREATE TEMP TABLE "{tbl}"(provider_system text NOT NULL,provider_id text NOT NULL,'
                    "location_id uuid NOT NULL,location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
                )
                await conn.executemany(f'INSERT INTO pg_temp."{tbl}" VALUES ($1,$2,$3,$4,$5,$6)', batch)
                delta_rels.append(f'pg_temp."{tbl}"')

            built = await binding_scratch.build_scratch_typed_bindings(conn, delta_rels, prepopulated_scratch=prepop)
            assert built is prepop and built.has_delta_targets is True
            adopted = await binding_scratch.has_adopted_scratch_typed_bindings(
                conn, copy_target, SimpleNamespace(binding_scratch=built)
            )
            assert adopted is True
    return copy_target, built


async def _run_audit_in_phase(
    conn: asyncpg.Connection,
    dsn: str,
    fx: _DeltaAuditFixture,
    cand_schema: str,
    candidate_by_field: dict,
) -> tuple[int, bool] | None:
    office_sources = CompactOfficeSources(
        fx.address_source,
        physical_base=CompactAddressRelation(fx.base_schema, "entity_address_unified"),
    )
    bindings_sql = f'"{cand_schema}".provider_location_binding'
    addresses_sql = compact_bound_office_sql(office_sources)
    with phases.network_worker_pool_factory(_pool_factory(dsn)):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            repin = OfficeRepin(conn, office_sources)
            return await audit_parallel.audit_bindings_parallel_ctid(
                conn,
                bindings_sql,
                addresses_sql,
                repin,
                candidate=candidate_by_field,
                control_schema=fx.control_schema,
            )


def _patch_delta_env(monkeypatch, fx: _DeltaAuditFixture) -> None:
    monkeypatch.setattr(audit_delta, "resolve_network_serving_manifest", AsyncMock(return_value=fx.manifest))
    monkeypatch.setattr(audit_delta, "verify_fhir_serving_preservation", lambda _cand: None)
    monkeypatch.setattr(
        audit_delta,
        "verify_network_preservation_receipt",
        lambda cand: cand["validation_json"].get("registry_network_preservation"),
    )


def _parity_delta_cases() -> list[tuple[str, list[list[tuple]], tuple[int, bool], int]]:
    dup_orphan_loc = uuid4()
    return [
        ("zero", [], (0, False), 0),
        (
            "clean_overlap",
            [
                [
                    ("npi", "1000000001", uuid4(), "lk-0001", "npi", "1000000001"),
                    ("npi", "1000000050", uuid4(), "lk-0050", "npi", "1000000050"),
                ]
            ],
            (0, False),
            1,
        ),
        (
            "orphan_dup_rebuild",
            [
                [
                    ("npi", "1000000051", uuid4(), "lk-0051", "npi", "1000000051"),
                    ("npi", "1000000099", dup_orphan_loc, "lk-missing-dup", "npi", "1000000099"),
                    ("npi", "1000000098", uuid4(), "lk-missing-shared", "npi", "1000000098"),
                ],
                [
                    ("npi", "1000000099", dup_orphan_loc, "lk-missing-dup", "npi", "1000000099"),
                    ("npi", "1000000098", uuid4(), "lk-missing-shared", "npi", "1000000098"),
                ],
            ],
            (3, False),
            1,
        ),
    ]


async def test_scoped_delta_binding_audit_parity_zero_clean_and_orphans(caplog, monkeypatch):
    """Scoped delta audit matches full audit 0/0 across 0-delta, clean overlapping keys, and duplicate orphans."""
    dsn, tag = _test_dsn(), uuid4().hex[:8]
    conn = await asyncpg.connect(dsn)
    created_schemas: list[str] = []
    try:
        fx, created_schemas = await _create_delta_audit_fixture(conn, tag)
        _patch_delta_env(monkeypatch, fx)
        carried_bindings = [
            ("npi", f"{1000000000 + idx}", uuid4(), f"lk-{idx:04d}", "npi", f"{1000000000 + idx}")
            for idx in range(1, 41)
        ]
        for label, delta_batches, expected_pair, expected_probe in _parity_delta_cases():
            cand_id = str(uuid4())
            cand_schema = "network_candidate_" + UUID(cand_id).hex
            created_schemas.append(cand_schema)
            await _stage_and_adopt_bindings(conn, dsn, fx, cand_schema, cand_id, carried_bindings, delta_batches)
            assert await conn.fetchval(
                "SELECT to_regclass($1) IS NOT NULL", f'"{cand_schema}".{audit_delta.DELTA_AUDIT_TABLE}'
            )
            candidate_by_field = _candidate_dict(fx, cand_id, cand_schema)
            caplog.clear()
            with caplog.at_level(logging.INFO):
                delta_res = await _run_audit_in_phase(conn, dsn, fx, cand_schema, candidate_by_field)
            assert delta_res == expected_pair, f"Mismatch on {label}"
            assert any(
                "label='binding_audit_scoped_delta'" in msg and f"direct_probe={expected_probe}" in msg
                for msg in caplog.messages
            )
            assert await conn.fetchval(
                "SELECT to_regclass($1) IS NULL", f'"{cand_schema}".{audit_delta.DELTA_AUDIT_TABLE}'
            )
            assert await _run_audit_in_phase(conn, dsn, fx, cand_schema, candidate_by_field) == delta_res
    finally:
        for schema_name in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _run_fallback_case(
    conn: asyncpg.Connection,
    dsn: str,
    fx: _DeltaAuditFixture,
    created_schemas: list[str],
    carried_bindings: list[tuple],
    delta_batches: list[list[tuple]],
    spec: _FallbackCaseSpec,
    *,
    caplog,
) -> None:
    cand_id = str(uuid4())
    cand_schema = "network_candidate_" + UUID(cand_id).hex
    created_schemas.append(cand_schema)
    await _stage_and_adopt_bindings(conn, dsn, fx, cand_schema, cand_id, carried_bindings, delta_batches)
    if spec.mutate_fn is not None:
        await spec.mutate_fn(cand_schema)
    candidate_by_field = _candidate_dict(fx, cand_id, cand_schema, **(spec.candidate_kwargs or {}))
    caplog.clear()
    with caplog.at_level(logging.INFO):
        outcome = await _run_audit_in_phase(conn, dsn, fx, cand_schema, candidate_by_field)
    assert outcome == (0, False)
    has_scoped = any("label='binding_audit_scoped_delta'" in msg for msg in caplog.messages)
    assert has_scoped is spec.should_use_scoped_delta
    assert await conn.fetchval("SELECT to_regclass($1) IS NULL", f'"{cand_schema}".{audit_delta.DELTA_AUDIT_TABLE}')


def _fail_closed_case_specs(conn: asyncpg.Connection, fx: _DeltaAuditFixture) -> list[_FallbackCaseSpec]:
    clean_pres_by_field = {
        "broken_network_count": 0,
        "removed_office_rows": 0,
        "carried_address_rows": 0,
        "predecessor_generation": fx.manifest.generation_id,
        "predecessor_schema": fx.pred_schema,
    }
    return [
        _FallbackCaseSpec(
            candidate_kwargs={"preservation_by_field": clean_pres_by_field}, should_use_scoped_delta=True
        ),
        _FallbackCaseSpec(
            candidate_kwargs={"artifact_override": _synthetic_address_artifact(fx.base_schema, origin_generation=2)}
        ),
        _FallbackCaseSpec(
            mutate_fn=lambda sch: conn.execute(
                f"COMMENT ON TABLE \"{sch}\".{audit_delta.DELTA_AUDIT_TABLE} IS 'not-json'"
            )
        ),
        _FallbackCaseSpec(mutate_fn=lambda sch: conn.execute(f'DELETE FROM "{sch}".{audit_delta.DELTA_AUDIT_TABLE}')),
        _FallbackCaseSpec(candidate_kwargs={"custom_pair_count": 1}),
        _FallbackCaseSpec(
            candidate_kwargs={"preservation_by_field": {**clean_pres_by_field, "broken_network_count": 1}}
        ),
    ]


async def test_scoped_delta_binding_audit_fail_closed_gates_and_resume_cleanup(caplog, monkeypatch):
    """Rotated artifact, tampered delta/comment, bad preservation, and custom rows fall back and drop delta."""
    dsn, tag = _test_dsn(), uuid4().hex[:8]
    conn = await asyncpg.connect(dsn)
    created_schemas: list[str] = []
    try:
        fx, created_schemas = await _create_delta_audit_fixture(conn, tag)
        _patch_delta_env(monkeypatch, fx)
        carried_bindings = [
            ("npi", f"{1000000000 + idx}", uuid4(), f"lk-{idx:04d}", "npi", f"{1000000000 + idx}")
            for idx in range(1, 21)
        ]
        delta_batches = [[("npi", "1000000050", uuid4(), "lk-0050", "npi", "1000000050")]]
        for spec in _fail_closed_case_specs(conn, fx):
            await _run_fallback_case(
                conn, dsn, fx, created_schemas, carried_bindings, delta_batches, spec, caplog=caplog
            )

        stray_schema = f"da_stray_{tag}"
        created_schemas.append(stray_schema)
        await conn.execute(f'CREATE SCHEMA "{stray_schema}"')
        await conn.execute(f'CREATE TABLE "{stray_schema}".{audit_delta.DELTA_AUDIT_TABLE}(id int)')
        await compact_prep._drop_unfinished_outputs(conn, SimpleNamespace(schema_name=stray_schema))
        assert await conn.fetchval(
            "SELECT to_regclass($1) IS NULL", f'"{stray_schema}".{audit_delta.DELTA_AUDIT_TABLE}'
        )
    finally:
        for schema_name in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_scoped_delta_verification_sql_error_rolls_back_savepoint_and_falls_back(caplog, monkeypatch):
    """Real SQL errors inside verification (missing manifest table, NULL/overflow binding_rows) roll back cleanly."""
    dsn, tag = _test_dsn(), uuid4().hex[:8]
    conn = await asyncpg.connect(dsn)
    created_schemas: list[str] = []
    try:
        fx, created_schemas = await _create_delta_audit_fixture(conn, tag)
        carried_bindings = [
            ("npi", f"{1000000000 + idx}", uuid4(), f"lk-{idx:04d}", "npi", f"{1000000000 + idx}")
            for idx in range(1, 21)
        ]
        delta_batches = [[("npi", "1000000050", uuid4(), "lk-0050", "npi", "1000000050")]]

        # 1. Unmocked resolve_network_serving_manifest hits real UndefinedTableError (no network_serving_manifest).
        monkeypatch.setattr(audit_delta, "verify_fhir_serving_preservation", lambda _cand: None)
        monkeypatch.setattr(audit_delta, "verify_network_preservation_receipt", lambda _cand: None)
        await _run_fallback_case(
            conn, dsn, fx, created_schemas, carried_bindings, delta_batches, _FallbackCaseSpec(), caplog=caplog
        )

        # 2. Corrupted NULL binding_rows or int64 sum overflow rolls back savepoint and drops delta cleanly.
        _patch_delta_env(monkeypatch, fx)

        async def _inject_null_binding_rows(cand_schema: str) -> None:
            delta_rel = f'"{cand_schema}".{audit_delta.DELTA_AUDIT_TABLE}'
            await conn.execute(f"ALTER TABLE {delta_rel} ALTER COLUMN binding_rows DROP NOT NULL")
            await conn.execute(f"UPDATE {delta_rel} SET binding_rows = NULL")

        async def _inject_sum_overflow(cand_schema: str) -> None:
            delta_rel = f'"{cand_schema}".{audit_delta.DELTA_AUDIT_TABLE}'
            await conn.execute(f"UPDATE {delta_rel} SET binding_rows = 9223372036854775807")
            await conn.execute(f"INSERT INTO {delta_rel} VALUES ('lk-0051', 'npi', '1000000051', 10)")

        for mutate_fn in (_inject_null_binding_rows, _inject_sum_overflow):
            await _run_fallback_case(
                conn,
                dsn,
                fx,
                created_schemas,
                carried_bindings,
                delta_batches,
                _FallbackCaseSpec(mutate_fn=mutate_fn),
                caplog=caplog,
            )
    finally:
        for schema_name in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()
