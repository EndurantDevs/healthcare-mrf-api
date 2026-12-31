# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and fail-closed tests for parallel FHIR catalog copy, org reuse, extraction, and validation."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import network_phase_transactions as phases
from process import registry_fhir_catalog_identity as identity
from process import registry_fhir_catalog_parallel as cat_parallel
from process import registry_fhir_catalog_reference_rollup as ref_rollup
from process import registry_fhir_catalog_reuse as reuse
from process import registry_fhir_catalog_store as store
from process import registry_fhir_catalog_sync as sync
from process import registry_fhir_catalog_validation as validation
from process import registry_fhir_catalog_validation_parallel as val_parallel
from process import registry_imported_catalog_preparation as prep
from process.registry_fhir_catalog_sources import (
    FHIRCatalogSourceDisposition,
    fhir_catalog_source_generation,
    iter_fhir_catalog_sources,
)
from tests.test_registry_fhir_catalog_copy_and_reuse_postgres import (
    _assert_five_table_exact_parity,
    _create_candidate_target,
    _schema_catalog_signature,
)
from tests.test_registry_fhir_catalog_custody_postgres import metadata_custody as metadata_custody
from tests.test_registry_fhir_catalog_observed_source_postgres import observed_source_db as observed_source_db
from tests.test_registry_fhir_catalog_store_postgres import NEW, SOURCE, load, populate, register, target
from tests.test_registry_fhir_catalog_store_postgres import storage_database as storage_database
from tests.test_registry_fhir_catalog_sync_postgres import (
    _edition_descriptor,
    _initial_catalog,
    _new_catalog_target,
    _registry,
    _snapshot,
)


def _test_dsn() -> str:
    dsn = os.environ.get("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN is not configured")
    return dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


def _pool_factory(dsn: str, *, max_cap: int = 6):
    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, min(max_workers, max_cap)))
        try:
            yield pool
        finally:
            await pool.close()

    return _factory


def _binding_doc(org_id: str, gen: str) -> str:
    return json.dumps(
        {
            "source_system": "fhir",
            "source_scope": {"organization_id": org_id, "source_generation": gen},
            "evidence_id": f"{gen}:Organization/{org_id}",
            "status": "current",
        }
    )


async def _seed_filtered_retirement_sources_and_nets(fixture, previous, retiring_gen: str, surviving_gen: str) -> None:
    """Load source, observation, and network rows for filtered-copy retirement tests."""
    instant, meta_gen = datetime(2026, 1, 1, tzinfo=UTC), "0" * 64
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_source",
        [
            (retiring_gen, "src-retire", "{}", "published_normalized", 1, 1, instant, instant),
            (surviving_gen, "src-keep", "{}", "published_normalized", 1, 1, instant, instant),
        ],
    )
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_observation",
        [
            (retiring_gen, "Organization", "org-ret", "organization", 0, json.dumps({"resource_id": "org-ret"})),
            (surviving_gen, "Organization", "org-keep", "organization", 0, json.dumps({"resource_id": "org-keep"})),
        ],
    )
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_network",
        [
            (meta_gen, 101, "Retiring Net", "[]", False, 1, None, "retiring net"),
            (meta_gen, 102, "Manual Kept Net", "[]", False, 1, None, "manual kept net"),
            (meta_gen, 103, "Surviving Net", "[]", False, 1, None, "surviving net"),
            (meta_gen, 104, "Native NullGen Net", "[]", False, 1, None, "native net"),
        ],
    )


async def _seed_filtered_retirement_rows(fixture, previous, retiring_gen: str, surviving_gen: str) -> None:
    """Load retiring, manual, surviving, and native catalog rows into the predecessor snapshot."""
    await _seed_filtered_retirement_sources_and_nets(fixture, previous, retiring_gen, surviving_gen)
    meta_gen = "0" * 64
    b_ret, b_man, b_keep, b_null = uuid4(), uuid4(), uuid4(), uuid4()
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_binding",
        [
            (meta_gen, 101, b_ret, "src-retire", _binding_doc("org-ret", retiring_gen)),
            (meta_gen, 102, b_man, "src-retire", _binding_doc("org-man", retiring_gen)),
            (meta_gen, 103, b_keep, "src-keep", _binding_doc("org-keep", surviving_gen)),
            (
                meta_gen,
                104,
                b_null,
                "native-src",
                json.dumps({"source_system": "native", "source_scope": {"kind": "manual"}, "status": "current"}),
            ),
        ],
    )
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_relationship",
        [
            (meta_gen, "a" * 64, 101, "src-retire", retiring_gen, b_ret, None, None, "c", "p", "{}"),
            (meta_gen, "b" * 64, 102, "registry-manual", retiring_gen, None, None, None, "c", "p", "{}"),
            (meta_gen, "c" * 64, 103, "src-keep", surviving_gen, b_keep, None, None, "c", "p", "{}"),
        ],
    )


async def _seed_filtered_retirement_fixture(fixture, previous) -> tuple[str, str]:
    """Seed retiring, surviving, manual-network, and NULL-source-generation bindings on previous."""
    retiring_gen, surviving_gen = "1" * 64, "2" * 64
    await fixture.connection.execute(
        f'CREATE TABLE IF NOT EXISTS "{fixture.control}".registry_approved_record ('
        "approved_revision integer NOT NULL, record_kind text NOT NULL, record_key text NOT NULL, "
        "record_revision bigint NOT NULL, custom_revision bigint NOT NULL, record_json jsonb NOT NULL, "
        "PRIMARY KEY (approved_revision, record_kind, record_key))"
    )
    await _seed_filtered_retirement_rows(fixture, previous, retiring_gen, surviving_gen)
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.control}".registry_approved_record '
        "VALUES (1, 'network', '102', 1, 1, "
        '\'{"network_id": 102, "display_name": "Manual Kept Net", "archived": false, "revision": 1}\'::jsonb) '
        "ON CONFLICT DO NOTHING"
    )
    return retiring_gen, surviving_gen


def _filtered_copy_snapshots(snapshot: dict, retiring_gen: str, surviving_gen: str) -> tuple[dict, dict]:
    """Build previous and next snapshot descriptors for filtered-copy retirement parity tests."""
    next_snap_by_field = {
        "metadata_generation": NEW,
        "metadata_approved_revision": 1,
        "source_vector_json": [
            {"source_generation": SOURCE, "source_id": "src-0", "status": "current"},
            {"source_generation": surviving_gen, "source_id": "src-keep", "status": "current"},
        ],
    }
    prev_snap_by_field = {
        **snapshot,
        "source_vector_json": [
            {"source_generation": SOURCE, "source_id": "src-0", "status": "current"},
            {"source_generation": retiring_gen, "source_id": "src-retire", "status": "current"},
            {"source_generation": surviving_gen, "source_id": "src-keep", "status": "current"},
        ],
    }
    return prev_snap_by_field, next_snap_by_field


@pytest.mark.asyncio
@pytest.mark.parametrize("overlap_auto_skip", [False, True])
async def test_parallel_filtered_copy_parity_and_zero_dead_tuples(storage_database, monkeypatch, overlap_auto_skip):
    """6-worker filtered copy matches sequential copy+retire 0/0 (including overlapping skip+retire) with 0 dead tuples."""
    fixture = storage_database
    previous = await target(fixture)
    await populate(fixture, previous, count=4)
    retiring_gen, surviving_gen = await _seed_filtered_retirement_fixture(fixture, previous)
    snapshot = await register(fixture, previous)
    monkeypatch.setattr(store, "validate_fhir_catalog_snapshot_record", AsyncMock())
    prev_snap_by_field, next_snap_by_field = _filtered_copy_snapshots(snapshot, retiring_gen, surviving_gen)
    seq_target = await _create_candidate_target(fixture, defer_primary_keys=False)
    par_target = await _create_candidate_target(fixture, defer_primary_keys=True)
    auto_skip = (retiring_gen,) if overlap_auto_skip else ()
    async with fixture.connection.transaction():
        seq_acc = await store.copy_fhir_catalog_snapshot(
            fixture.connection,
            prev_snap_by_field,
            seq_target,
            NEW,
            loader_role=fixture.loader,
            control_schema=fixture.control,
            skip_automatic_binding_generations=auto_skip,
            current_status_generations=(SOURCE, surviving_gen),
        )
        await prep.retire_replaced_catalog_sources(
            fixture.connection, seq_target, next_snap_by_field, prev_snap_by_field, fixture.control
        )
    retired = await prep.compute_retired_catalog_generations(fixture.connection, prev_snap_by_field, next_snap_by_field)
    async with phases.phased_transaction(fixture.connection, isolation="repeatable_read"):
        par_acc = await store.copy_fhir_catalog_snapshot(
            fixture.connection,
            prev_snap_by_field,
            par_target,
            NEW,
            loader_role=fixture.loader,
            control_schema=fixture.control,
            skip_automatic_binding_generations=auto_skip,
            skip_source_generations=retired,
            approved_revision=1,
            current_status_generations=(SOURCE, surviving_gen),
            build_primary_keys=True,
            pool_factory=_pool_factory(_test_dsn()),
        )
    assert par_acc["input_rows"] == seq_acc["input_rows"] and par_acc["payload_bytes"] == seq_acc["payload_bytes"]
    assert await _schema_catalog_signature(fixture.connection, par_target.schema_name) == (
        await _schema_catalog_signature(fixture.connection, seq_target.schema_name)
    )
    await _assert_five_table_exact_parity(fixture.connection, seq_target.schema_name, par_target.schema_name)
    dead_tuples = await fixture.connection.fetchval(
        "SELECT coalesce(n_dead_tup, 0) FROM pg_stat_user_tables "
        "WHERE schemaname=$1 AND relname='registry_fhir_catalog_observation'",
        par_target.schema_name,
    )
    assert dead_tuples == 0


async def _org_reuse_request(disposition: FHIRCatalogSourceDisposition, generation: str) -> dict:
    from process.registry_fhir_catalog_observed_source import catalog_replacement_scope

    descriptor = disposition.descriptor
    coords = descriptor["coordinates"]
    return {
        "source_generation": generation,
        "endpoint_id": descriptor["endpoint_id"],
        "replacement_scope": catalog_replacement_scope(descriptor),
        "source_id": coords["source_id"],
        "dataset_schema": coords["dataset_schema"],
        "dataset_id": coords["dataset_id"],
        "producer_id": coords["producer_id"],
        "edition_id": coords["edition_id"],
        "source_aliases": list(descriptor["source_aliases"]),
        "expected_accepted_at": disposition.accepted_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
    }


async def _assert_org_reuse_fail_closed(conn, ctx_by_key: dict, mutations: list[tuple[str, tuple]]) -> None:
    try:
        async with conn.transaction():
            for mutation_sql, args in mutations:
                await conn.execute(mutation_sql, *args)
            res = await reuse.verify_reusable_candidate_organizations_batch(
                conn,
                ctx_by_key["cand_target"],
                ctx_by_key["prior_schema"],
                [ctx_by_key["req"]],
                metadata_generation=ctx_by_key["meta_gen"],
                approved_revision=ctx_by_key["rev"],
                control_schema=ctx_by_key["control"],
            )
            assert ctx_by_key["req"]["source_generation"] not in res
            raise RuntimeError("rollback_sp")
    except RuntimeError as exc:
        if str(exc) != "rollback_sp":
            raise


async def _setup_org_reuse_fixture(fixture):
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    descriptor = _edition_descriptor("edition-one")
    accepted_at = await fixture.connection.fetchval(
        f'SELECT accepted_at FROM "{first.sealed["schema_name"]}".registry_fhir_catalog_source '
        "WHERE source_generation=$1",
        first.generation,
    )
    disposition = FHIRCatalogSourceDisposition(
        descriptor["endpoint_id"],
        "edition-one",
        tuple(descriptor["source_aliases"]),
        len(descriptor["source_aliases"]),
        "accepted",
        None,
        descriptor,
        accepted_at,
    )
    cand_target = await _new_catalog_target(fixture)
    cand_snap = await _snapshot(fixture, cand_target, grant, first.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await store.copy_fhir_catalog_snapshot(
            fixture.connection,
            first.sealed,
            cand_target,
            cand_snap["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
            current_status_generations=(first.generation,),
        )
    return grant, first, descriptor, disposition, cand_target, cand_snap


async def _assert_org_reuse_hit_and_invalidation(fixture, setup_tuple, verified: dict, entry) -> None:
    """Confirm verified org reuse skips SQL projection, decrements budget, and invalidates by endpoint."""
    grant, first, descriptor, disposition, cand_target, cand_snap = setup_tuple
    with sync._catalog_projection_inputs(
        fixture.connection, cand_target, first.sealed, cand_snap, generations={first.generation}
    ):
        scope = sync._candidate_projection(fixture.connection, cand_target, cand_snap)
        scope["verified_reused_organizations"] = dict(verified)
        token = sync._AUTOMATIC_NETWORKS_REMAINING.set(100)
        try:
            counts = await sync._project_source_organizations(
                fixture.connection,
                cand_target,
                disposition,
                cand_snap,
                grant=grant,
                loader_role=fixture.roles["loader"],
            )
            assert counts == {
                "created_networks": 0,
                "networks": entry.networks,
                "batches": 1,
                "reused_organizations": True,
            }
            assert sync._AUTOMATIC_NETWORKS_REMAINING.get() == 100 - entry.networks
        finally:
            sync._AUTOMATIC_NETWORKS_REMAINING.reset(token)

        scope["verified_reused_organizations"] = dict(verified)
        sync._invalidate_verified_reused_organizations(
            fixture.connection, cand_target, cand_snap, endpoint_id=descriptor["endpoint_id"]
        )
        assert first.generation not in scope["verified_reused_organizations"]


@pytest.mark.asyncio
async def test_org_reuse_batch_parity_and_fail_closed(metadata_custody, monkeypatch):
    """verify_reusable_candidate_organizations_batch skips per-source SQL and fails closed on every drift class."""
    fixture = metadata_custody
    setup_tuple = await _setup_org_reuse_fixture(fixture)
    grant, first, descriptor, disposition, cand_target, cand_snap = setup_tuple
    meta_gen, rev, control = (
        cand_snap["metadata_generation"],
        cand_snap["metadata_approved_revision"],
        grant.control_schema,
    )
    req = await _org_reuse_request(disposition, first.generation)
    ctx_by_key = {
        "cand_target": cand_target,
        "prior_schema": first.sealed["schema_name"],
        "req": req,
        "meta_gen": meta_gen,
        "rev": rev,
        "control": control,
    }
    async with fixture.connection.transaction():
        verified = await reuse.verify_reusable_candidate_organizations_batch(
            fixture.connection,
            cand_target,
            first.sealed["schema_name"],
            [req],
            metadata_generation=meta_gen,
            approved_revision=rev,
            control_schema=control,
        )
        entry = verified[first.generation]
        assert entry.networks > 0 and entry.batches == 1
        monkeypatch.setattr(sync, "_prepare_network_targets", AsyncMock(side_effect=AssertionError("no query")))
        await _assert_org_reuse_hit_and_invalidation(fixture, setup_tuple, verified, entry)
        await _run_org_reuse_fail_closed_matrix(fixture.connection, ctx_by_key, descriptor, first.generation, entry)
        await _assert_zero_org_source_reuse(fixture.connection, ctx_by_key)


async def _assert_zero_org_source_reuse(conn, ctx_by_key: dict) -> None:
    """Confirm a copied source with zero automatic network organizations verifies with batches=0."""
    zero_desc = _edition_descriptor("edition-zero-orgs")
    zero_gen = fhir_catalog_source_generation(zero_desc)
    zero_disp = FHIRCatalogSourceDisposition(
        zero_desc["endpoint_id"],
        "edition-zero-orgs",
        tuple(zero_desc["source_aliases"]),
        len(zero_desc["source_aliases"]),
        "accepted",
        None,
        zero_desc,
        datetime(2026, 2, 1, tzinfo=UTC),
    )
    zero_req_by_field = await _org_reuse_request(zero_disp, zero_gen)
    cand_schema = ctx_by_key["cand_target"].schema_name
    try:
        async with conn.transaction():
            await conn.execute(
                f'INSERT INTO "{cand_schema}".registry_fhir_catalog_source '
                "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
                "VALUES($1,$2,$3::jsonb,'published_normalized',0,0,$4)",
                zero_gen,
                zero_desc["coordinates"]["source_id"],
                json.dumps(zero_desc),
                zero_disp.accepted_at,
            )
            verified_zero = await reuse.verify_reusable_candidate_organizations_batch(
                conn,
                ctx_by_key["cand_target"],
                ctx_by_key["prior_schema"],
                [zero_req_by_field],
                metadata_generation=ctx_by_key["meta_gen"],
                approved_revision=ctx_by_key["rev"],
                control_schema=ctx_by_key["control"],
            )
            assert verified_zero[zero_gen].networks == 0 and verified_zero[zero_gen].batches == 0
            assert verified_zero[zero_gen].network_ids == frozenset()
            raise RuntimeError("rollback_zero")
    except RuntimeError as exc:
        if str(exc) != "rollback_zero":
            raise


async def _assert_approved_reuse_fail_closed(conn, ctx_by_key: dict, net_id: int, org_id: str, generation: str) -> None:
    """Confirm malformed aliases, benefit_codes, and non-integer revisions fail closed without SQL errors."""
    cand_schema, control, rev = ctx_by_key["cand_target"].schema_name, ctx_by_key["control"], ctx_by_key["rev"]
    await _assert_org_reuse_fail_closed(
        conn,
        ctx_by_key,
        [
            (
                f'UPDATE "{cand_schema}".registry_fhir_catalog_observation '
                "SET document_json = jsonb_set(document_json, '{aliases}', 'null'::jsonb) "
                "WHERE source_generation=$1 AND resource_type='Organization' AND resource_id=$2",
                (generation, org_id),
            )
        ],
    )
    upsert_sql = (
        f'INSERT INTO "{control}".registry_approved_record '
        "(approved_revision, record_kind, record_key, record_revision, custom_revision, record_json) "
        "VALUES ($1, 'network', $2, 1, 1, $3::jsonb) "
        "ON CONFLICT (approved_revision, record_kind, record_key) DO UPDATE SET record_json=EXCLUDED.record_json"
    )
    bad_records = (
        {"network_id": net_id, "display_name": "Bad Rev", "aliases": [], "archived": False, "revision": "1"},
        {"network_id": net_id, "display_name": "Bad Rev Text", "aliases": [], "archived": False, "revision": "not-int"},
        {
            "network_id": net_id,
            "display_name": "Bad Benefit",
            "aliases": [],
            "archived": False,
            "revision": 1,
            "benefit_codes": 123,
        },
    )
    for bad_record_by_field in bad_records:
        await _assert_org_reuse_fail_closed(
            conn, ctx_by_key, [(upsert_sql, (rev, str(net_id), json.dumps(bad_record_by_field)))]
        )


async def _assert_identity_reuse_fail_closed(
    conn, ctx_by_key: dict, descriptor: dict, org_id: str, generation: str
) -> None:
    """Confirm manual binding overrides and allocation_key conflicts fail closed."""
    control, rev = ctx_by_key["control"], ctx_by_key["rev"]
    manual_binding_by_field = {
        "source_system": "fhir",
        "source_id": descriptor["source_aliases"][0],
        "source_key": org_id,
        "network_id": 999999,
        "archived": False,
    }
    await _assert_org_reuse_fail_closed(
        conn,
        ctx_by_key,
        [
            (
                f'INSERT INTO "{control}".registry_approved_record '
                "(approved_revision, record_kind, record_key, record_revision, custom_revision, record_json) "
                "VALUES ($1, 'network_binding', $2, 1, 1, $3::jsonb)",
                (rev, str(uuid4()), json.dumps(manual_binding_by_field)),
            )
        ],
    )
    alloc_key = identity._allocation_key(
        identity.FHIRNetworkIdentityInput(
            org_id,
            descriptor["endpoint_id"],
            tuple(descriptor["source_aliases"]),
            f"{generation}:Organization/{org_id}",
        ),
        "organization",
    )
    await _assert_org_reuse_fail_closed(
        conn,
        ctx_by_key,
        [
            (
                f'UPDATE "{control}".network_registry_identity SET allocation_key=$1 WHERE allocation_key=$2',
                (uuid4(), alloc_key),
            ),
            (
                f'INSERT INTO "{control}".network_registry_identity (network_id, allocation_key) '
                "OVERRIDING SYSTEM VALUE VALUES (999998, $1)",
                (alloc_key,),
            ),
        ],
    )


async def _run_org_reuse_fail_closed_matrix(conn, ctx_by_key: dict, descriptor: dict, generation: str, entry) -> None:
    """Verify accepted_at, legacy alias, manual binding, allocation_key, null aliases, and bad revision fail closed."""
    cand_schema, control, rev = ctx_by_key["cand_target"].schema_name, ctx_by_key["control"], ctx_by_key["rev"]
    bad_time_req_by_field = {**ctx_by_key["req"], "expected_accepted_at": "2020-01-01T00:00:00Z"}
    assert (
        await reuse.verify_reusable_candidate_organizations_batch(
            conn,
            ctx_by_key["cand_target"],
            ctx_by_key["prior_schema"],
            [bad_time_req_by_field],
            metadata_generation=ctx_by_key["meta_gen"],
            approved_revision=rev,
            control_schema=control,
        )
        == {}
    )
    net_id = next(iter(entry.network_ids))
    org_id = await conn.fetchval(
        f"SELECT document_json->>'source_key' FROM \"{cand_schema}\".registry_fhir_catalog_binding "
        "WHERE document_json->'source_scope'->>'source_generation'=$1 "
        "ORDER BY document_json->>'source_key' COLLATE \"C\" LIMIT 1",
        generation,
    )
    await _assert_org_reuse_fail_closed(
        conn,
        ctx_by_key,
        [
            (
                f'INSERT INTO "{control}".network_registry_alias '
                "(network_id, source_system, source_id, alias_type, alias_value, scope_key, evidence_id) "
                "VALUES ($1, 'fhir', $2, 'legacy_fhir_uuid', $3, 'scope-1', 'ev-legacy')",
                (net_id, descriptor["source_aliases"][0], str(uuid4())),
            )
        ],
    )
    await _assert_identity_reuse_fail_closed(conn, ctx_by_key, descriptor, org_id, generation)
    await _assert_approved_reuse_fail_closed(conn, ctx_by_key, net_id, org_id, generation)


async def _assert_corrupted_validation_and_indexes(fixture, grant, first) -> None:
    """Verify fused validation catches observation count corruption and parallel indexing succeeds."""
    cand_target = await _new_catalog_target(fixture)
    cand_snap = await _snapshot(fixture, cand_target, grant, first.snapshot["source_vector_json"])
    cand_ns = f'"{cand_target.schema_name}"'
    async with fixture.connection.transaction():
        await store.copy_fhir_catalog_snapshot(
            fixture.connection,
            first.sealed,
            cand_target,
            cand_snap["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
            current_status_generations=(first.generation,),
        )
    cand_specs = validation._validation_check_specs(
        cand_ns, cand_snap["metadata_generation"], validation.snapshot_inputs(cand_snap), grant.control_schema
    )
    await fixture.connection.execute(
        f"UPDATE {cand_ns}.registry_fhir_catalog_source SET observation_rows = observation_rows + 1"
    )
    with pytest.raises(ValueError, match="registry_fhir_catalog_set_validation_failed"):
        await val_parallel.run_parallel_catalog_validation(
            _pool_factory(_test_dsn()),
            cand_ns,
            cand_specs,
            account_fn=validation._account_tables,
            invalid_fn=validation._invalid,
            fused_observation_sql=validation._OBSERVATION_TOTALS_AND_ACCOUNTING_SQL.format(namespace=cand_ns),
            table_account_fn=validation._accounting,
        )
    await fixture.connection.execute(
        f"UPDATE {cand_ns}.registry_fhir_catalog_source SET observation_rows = observation_rows - 1"
    )
    with store.catalog_index_pool_factory(_pool_factory(_test_dsn())):
        assert (
            await store.create_fhir_catalog_indexes(
                fixture.connection,
                cand_target,
                loader_role=fixture.roles["loader"],
                control_schema=grant.control_schema,
            )
            > 0
        )


@pytest.mark.asyncio
async def test_fused_parallel_validation_and_parallel_indexes_parity(metadata_custody):
    """Fused observation+accounting parallel validation and 6-worker indexing match sequential results bit-for-bit."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    namespace, meta_gen = f'"{first.sealed["schema_name"]}"', first.sealed["metadata_generation"]
    inputs = validation.snapshot_inputs(first.sealed)
    check_specs = validation._validation_check_specs(namespace, meta_gen, inputs, grant.control_schema)

    async with fixture.connection.transaction():
        seq_tables = await validation._account_tables(fixture.connection, namespace)
        await validation._validate_sets(fixture.connection, namespace, meta_gen, inputs, grant.control_schema)

    par_tables = await val_parallel.run_parallel_catalog_validation(
        _pool_factory(_test_dsn()),
        namespace,
        check_specs,
        account_fn=validation._account_tables,
        invalid_fn=validation._invalid,
        fused_observation_sql=validation._OBSERVATION_TOTALS_AND_ACCOUNTING_SQL.format(namespace=namespace),
        table_account_fn=validation._accounting,
    )
    assert par_tables == seq_tables
    assert validation._content_digest(par_tables) == validation._content_digest(seq_tables)
    await _assert_corrupted_validation_and_indexes(fixture, grant, first)


def _synthetic_edge_doc(plan_id: str, org_id: str, *, plan_name: str | None = None) -> dict:
    """Build a canonical InsurancePlan-to-Organization edge observation document."""
    return {
        "owner_resource_type": "InsurancePlan",
        "owner_resource_id": plan_id,
        "scope_path": "/network/0",
        "network_ref": f"Organization/{org_id}",
        "network_resource_id": org_id,
        "resolution_reason": None,
        "plan_resource_id": plan_id,
        "plan_name": plan_name or f"Plan {plan_id}",
        "plan_aliases": [],
        "plan_identifiers": [],
        "owner_ref": None,
        "administrator_ref": None,
        "valid_from": None,
        "valid_to": None,
        "status": "active",
        "scope_identifiers": [],
        "scope_type_codes": [],
        "benefits": [],
        "geography": [],
        "source_hash": "b" * 64,
    }


async def _empty_legacy_bindings(_descriptor, _organization_ids):
    """Yield no legacy bindings for synthetic test source exports."""
    if False:
        yield []


def _synthetic_export_entries(count: int, accepted_at: datetime):
    entries = []
    for idx in range(count):
        desc = _edition_descriptor(f"edition-{idx}")
        gen = fhir_catalog_source_generation(desc)
        disp = FHIRCatalogSourceDisposition(
            desc["endpoint_id"],
            f"edition-{idx}",
            tuple(desc["source_aliases"]),
            len(desc["source_aliases"]),
            "accepted",
            None,
            desc,
            accepted_at,
        )

        async def _replay(descriptor, emit, *, source_gen=gen, source_idx=idx):
            org_doc_by_field = {
                "resource_id": f"org-{source_idx}",
                "name": f"Net {source_idx}",
                "aliases": [],
                "declared_network": True,
                "status": "active",
                "identifiers": [],
                "source_hash": "a" * 64,
            }
            edge_doc_by_field = _synthetic_edge_doc(f"plan-{source_idx}", f"org-{source_idx}")
            await emit(
                [
                    (source_gen, "Organization", f"org-{source_idx}", "organization", 0, json.dumps(org_doc_by_field)),
                    (source_gen, "InsurancePlan", f"plan-{source_idx}", "edge", 0, json.dumps(edge_doc_by_field)),
                ]
            )
            return 2

        entries.append((idx, gen, disp, {"replay": _replay, "legacy_bindings": _empty_legacy_bindings}))
    return entries


def _make_failing_spill_entry(accepted_at: datetime):
    """Build a >8 MiB replay entry that spills directly to a worker and fails mid-stream."""
    fail_desc = _edition_descriptor("edition-fail")
    fail_gen = fhir_catalog_source_generation(fail_desc)
    fail_disp = FHIRCatalogSourceDisposition(
        fail_desc["endpoint_id"],
        "edition-fail",
        tuple(fail_desc["source_aliases"]),
        len(fail_desc["source_aliases"]),
        "accepted",
        None,
        fail_desc,
        accepted_at,
    )

    async def _failing_replay(descriptor, emit):
        chunk_pad = "x" * (1024 * 1024)
        for row_idx in range(10):
            doc_by_field = {
                "resource_id": f"org-big-{row_idx}",
                "name": f"Big {row_idx}",
                "aliases": [],
                "pad": chunk_pad,
                "declared_network": True,
                "source_hash": "a" * 64,
            }
            await emit([(fail_gen, "Organization", f"org-big-{row_idx}", "organization", 0, json.dumps(doc_by_field))])
        raise RuntimeError("mid_stream_replay_boom")

    return fail_gen, (1, fail_gen, fail_disp, {"replay": _failing_replay})


@pytest.mark.asyncio
async def test_parallel_source_export_extraction_and_rollback(metadata_custody):
    """Producer-consumer source_export extraction writes cleanly, feeds prefetch, and rolls back spilled failures."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    target_ok = await _new_catalog_target(fixture)
    accepted_at = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
    entries = _synthetic_export_entries(4, accepted_at)

    extracted = await cat_parallel.extract_catalog_sources_parallel(
        None,
        None,
        _pool_factory(_test_dsn()),
        target_ok,
        entries,
        loader_role=fixture.roles["loader"],
        control_schema=grant.control_schema,
    )
    assert extracted is not None and set(extracted) == {0, 1, 2, 3}
    prefetched = await cat_parallel.prefetch_standard_network_organizations(
        fixture.connection, f'"{target_ok.schema_name}"', [entry[1] for entry in entries]
    )
    assert all(len(prefetched[entry[1]]) == 1 for entry in entries)

    target_fail = await _new_catalog_target(fixture)
    fail_gen, fail_entry = _make_failing_spill_entry(accepted_at)
    with pytest.raises(RuntimeError, match="mid_stream_replay_boom"):
        await cat_parallel.extract_catalog_sources_parallel(
            None,
            None,
            _pool_factory(_test_dsn()),
            target_fail,
            [entries[0], fail_entry],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
        )
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{target_fail.schema_name}".registry_fhir_catalog_observation WHERE source_generation=$1',
            fail_gen,
        )
        == 0
    )
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{target_fail.schema_name}".registry_fhir_catalog_source WHERE source_generation=$1',
            fail_gen,
        )
        == 0
    )


def _make_failing_parallel_entry(accepted_at):
    fail_desc = _edition_descriptor("edition-parallel-fail")
    fail_gen = fhir_catalog_source_generation(fail_desc)
    fail_disp = FHIRCatalogSourceDisposition(
        fail_desc["endpoint_id"],
        "edition-parallel-fail",
        tuple(fail_desc["source_aliases"]),
        len(fail_desc["source_aliases"]),
        "accepted",
        None,
        fail_desc,
        accepted_at,
    )

    async def _failing_replay_parallel(_descriptor, emit):
        chunk_pad = "x" * (1024 * 1024)
        for row_idx in range(10):
            doc_by_field = {
                "resource_id": f"org-big-{row_idx}",
                "name": f"Big {row_idx}",
                "aliases": [],
                "pad": chunk_pad,
                "declared_network": True,
                "source_hash": "a" * 64,
            }
            await emit([(fail_gen, "Organization", f"org-big-{row_idx}", "organization", 0, json.dumps(doc_by_field))])
        raise RuntimeError("parallel_stream_boom")

    fail_entry = (
        1,
        fail_gen,
        fail_disp,
        {"replay": _failing_replay_parallel, "replay_parallel": _failing_replay_parallel},
    )
    return fail_gen, fail_entry


@pytest.mark.asyncio
async def test_replay_parallel_rollback_after_flushed_copy_postgres(metadata_custody, monkeypatch):
    """A replay_parallel failure after a real flushed COPY rolls back all observations and source receipt in PostgreSQL."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    target_fail = await _new_catalog_target(fixture)
    accepted_at = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
    ok_entry = _synthetic_export_entries(1, accepted_at)[0]
    ok_parallel = (ok_entry[0], ok_entry[1], ok_entry[2], {**ok_entry[3], "replay_parallel": ok_entry[3]["replay"]})
    fail_gen, fail_entry = _make_failing_parallel_entry(accepted_at)

    flushed_fail_batches: list[int] = []
    real_write = cat_parallel.write_fhir_catalog_rows

    async def traced_write(connection, copy_target, table, rows, **kwargs):
        if table == "registry_fhir_catalog_observation" and any(row[0] == fail_gen for row in rows):
            flushed_fail_batches.append(len(rows))
        return await real_write(connection, copy_target, table, rows, **kwargs)

    monkeypatch.setattr(cat_parallel, "write_fhir_catalog_rows", traced_write)
    with pytest.raises(RuntimeError, match="parallel_stream_boom"):
        await cat_parallel.extract_catalog_sources_parallel(
            None,
            None,
            _pool_factory(_test_dsn()),
            target_fail,
            [ok_parallel, fail_entry],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
        )
    assert len(flushed_fail_batches) >= 1
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{target_fail.schema_name}".registry_fhir_catalog_observation WHERE source_generation=$1',
            fail_gen,
        )
        == 0
    )
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{target_fail.schema_name}".registry_fhir_catalog_source WHERE source_generation=$1',
            fail_gen,
        )
        == 0
    )


def _build_3stage_parity_inputs(entries):
    """Assemble deterministic vector, current map, and dataset replay map for 3-stage parallel parity tests."""
    current_by_gen = {gen: disp for _idx, gen, disp, _exp in entries}
    exports_by_dataset = {disp.descriptor["coordinates"]["dataset_id"]: exp for _i, _g, disp, exp in entries}
    vector = sorted(
        [
            {"source_generation": gen, "source_id": disp.descriptor["coordinates"]["source_id"], "status": "current"}
            for gen, disp in current_by_gen.items()
        ],
        key=lambda item: (item["source_id"], item["source_generation"]),
    )
    return current_by_gen, vector, (None, None, exports_by_dataset)


async def _assert_five_table_logical_parity(connection, left_schema: str, right_schema: str) -> None:
    """Compare all five catalog tables identically, ignoring non-deterministic source created_at timestamps."""
    for table, columns in sorted(store.TABLE_COLUMNS.items()):
        selected_cols = columns[:-1] if table == "registry_fhir_catalog_source" else columns
        col_sql = ",".join(selected_cols)
        diff = await connection.fetchval(
            "SELECT count(*) FROM ("
            f'(SELECT {col_sql} FROM "{left_schema}".{table} EXCEPT ALL SELECT {col_sql} FROM "{right_schema}".{table}) '
            "UNION ALL "
            f'(SELECT {col_sql} FROM "{right_schema}".{table} EXCEPT ALL SELECT {col_sql} FROM "{left_schema}".{table})'
            ") diffs"
        )
        assert diff == 0, f"Logical row mismatch in {table}"


def _make_shared_source_entry(base_entry, shared_from_entry, *, colliding_plan_name: str = "Plan edition-1-colliding"):
    """Create a second edition sharing source_id with shared_from_entry and colliding on the exact same relationship_id."""
    shared_desc = json.loads(json.dumps(base_entry[2].descriptor))
    shared_desc["endpoint_id"] = "endpoint-shared-two"
    shared_desc["coordinates"]["source_id"] = shared_from_entry[2].descriptor["coordinates"]["source_id"]
    shared_desc["source_aliases"] = list(shared_from_entry[2].descriptor["source_aliases"])
    shared_gen = fhir_catalog_source_generation(shared_desc)
    shared_disp = FHIRCatalogSourceDisposition(
        shared_desc["endpoint_id"],
        "edition-1",
        tuple(shared_desc["source_aliases"]),
        len(shared_desc["source_aliases"]),
        "accepted",
        None,
        shared_desc,
        base_entry[2].accepted_at,
    )

    async def _shared_replay(descriptor, emit):
        org_doc_by_field = {
            "resource_id": "org-0",
            "name": "Net 0 Shared",
            "aliases": [],
            "declared_network": True,
            "status": "active",
            "identifiers": [],
            "source_hash": "a" * 64,
        }
        colliding_edge = _synthetic_edge_doc("plan-0", "org-0", plan_name=colliding_plan_name)
        extra_edge = _synthetic_edge_doc("plan-shared-extra", "org-0")
        await emit(
            [
                (shared_gen, "Organization", "org-0", "organization", 0, json.dumps(org_doc_by_field)),
                (shared_gen, "InsurancePlan", "plan-0", "edge", 0, json.dumps(colliding_edge)),
                (shared_gen, "InsurancePlan", "plan-shared-extra", "edge", 0, json.dumps(extra_edge)),
            ]
        )
        return 3

    return (1, shared_gen, shared_disp, {"replay": _shared_replay, "legacy_bindings": _empty_legacy_bindings})


def _make_distinct_source_entry(base_entry, *, source_id: str, endpoint_id: str, min_generation: str = ""):
    """Assign an independent source_id/endpoint_id so parallel carried refresh exercises multiple source_id chains."""
    attempt = 0
    while True:
        edition_id = f"{base_entry[2].dataset_id}-{attempt}" if attempt else base_entry[2].dataset_id
        distinct_desc = json.loads(json.dumps(base_entry[2].descriptor))
        distinct_desc["endpoint_id"] = endpoint_id
        distinct_desc["coordinates"]["source_id"] = source_id
        distinct_desc["coordinates"]["dataset_id"] = edition_id
        distinct_desc["coordinates"]["edition_id"] = edition_id
        distinct_desc["accepted_receipt_id"] = distinct_desc["accepted_receipt_id"].rsplit(":", 1)[0] + ":" + edition_id
        distinct_desc["source_aliases"] = [source_id]
        distinct_gen = fhir_catalog_source_generation(distinct_desc)
        if not min_generation or distinct_gen > min_generation:
            break
        attempt += 1
    distinct_disp = FHIRCatalogSourceDisposition(
        distinct_desc["endpoint_id"],
        edition_id,
        tuple(distinct_desc["source_aliases"]),
        len(distinct_desc["source_aliases"]),
        "accepted",
        None,
        distinct_desc,
        base_entry[2].accepted_at,
    )

    async def _distinct_replay(descriptor, emit):
        org_doc_by_field = {
            "resource_id": "org-2",
            "name": "Net 2 Distinct",
            "aliases": [],
            "declared_network": True,
            "status": "active",
            "identifiers": [],
            "source_hash": "a" * 64,
        }
        edge_doc_by_field = _synthetic_edge_doc("plan-2", "org-2")
        await emit(
            [
                (distinct_gen, "Organization", "org-2", "organization", 0, json.dumps(org_doc_by_field)),
                (distinct_gen, "InsurancePlan", "plan-2", "edge", 0, json.dumps(edge_doc_by_field)),
            ]
        )
        return 2

    return (
        base_entry[0],
        distinct_gen,
        distinct_disp,
        {"replay": _distinct_replay, "legacy_bindings": _empty_legacy_bindings},
    )


@pytest.mark.asyncio
async def test_end_to_end_3stage_parallel_catalog_writes_parity(metadata_custody, monkeypatch):
    """End-to-end 3-stage has_run_parallel_catalog_writes matches sequential writes 0/0 across all 5 tables."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    entries = _synthetic_export_entries(3, datetime(2026, 2, 1, 12, 0, tzinfo=UTC))
    entries[1] = _make_shared_source_entry(entries[1], entries[0])
    current_by_gen, vector, source_reads = _build_3stage_parity_inputs(entries)
    monkeypatch.setattr(
        sync,
        "_source_catalog_export",
        lambda desc, exports: exports.get(desc["coordinates"]["dataset_id"]) if exports else None,
    )
    config = SimpleNamespace(loader_role=fixture.roles["loader"], grant=grant)
    options_by_name = {"loader_role": fixture.roles["loader"], "control_schema": grant.control_schema}
    seq_target, par_target = await _new_catalog_target(fixture), await _new_catalog_target(fixture)
    seq_snap = await _snapshot(fixture, seq_target, grant, vector)
    par_snap_by_field = {**seq_snap, "schema_name": par_target.schema_name}
    seq_acc_by_phase: dict = {}
    par_acc_by_phase: dict = {}

    async with fixture.connection.transaction(isolation="repeatable_read"):
        seq_spec = sync._CatalogCandidateWriteSpec(
            config, fixture.connection, source_reads, seq_target, seq_snap, None, current_by_gen, options_by_name, False
        )
        await sync._run_sequential_catalog_writes(seq_spec, set(), seq_acc_by_phase, needs_rel_staging_idx=False)

    async with phases.phased_transaction(fixture.connection, isolation="repeatable_read"):
        par_spec = sync._CatalogCandidateWriteSpec(
            config,
            fixture.connection,
            source_reads,
            par_target,
            par_snap_by_field,
            None,
            current_by_gen,
            options_by_name,
            False,
        )
        ran_parallel = await cat_parallel.has_run_parallel_catalog_writes(
            par_spec,
            set(),
            par_acc_by_phase,
            loader_pool_factory=_pool_factory(_test_dsn()),
            source_pool=None,
            needs_rel_staging_idx=False,
        )
    assert ran_parallel is True
    rel_count = await fixture.connection.fetchval(
        f'SELECT count(*) FROM "{par_target.schema_name}".registry_fhir_catalog_relationship'
    )
    assert rel_count >= 3
    await _assert_five_table_logical_parity(fixture.connection, seq_target.schema_name, par_target.schema_name)


@pytest.mark.asyncio
async def test_parallel_source_pool_observation_and_extraction_parity(metadata_custody, observed_source_db):
    """Snapshot-pinned observation_pool discovery and _extract_via_source_pool match serial execution 0/0."""
    fixture, src_fix = metadata_custody, observed_source_db
    grant = await _registry(fixture)
    await src_fix.admin.execute(
        f"INSERT INTO \"{src_fix.catalog}\".provider_directory_api_endpoint VALUES ('endpoint-two','https://example.test/fhir2');"
        f"INSERT INTO \"{src_fix.catalog}\".provider_directory_source VALUES ('alias-c','endpoint-two');"
        f'INSERT INTO "{src_fix.header_schema}".provider_directory_endpoint_dataset '
        "SELECT 'dataset-two','endpoint-two',acquisition_root_run_id,dataset_hash,status,is_current,published_at,"
        "resource_count,previous_dataset_id,publication_metadata_json,publication_metadata_sha256,"
        "content_proof_admission_version,content_proof_admission_kind,content_proof_admission_sha256,"
        "CASE WHEN candidate_storage_json IS NULL THEN NULL "
        "ELSE jsonb_set(candidate_storage_json, '{identity,dataset_id}', '\"dataset-two\"'::jsonb) END "
        f"FROM \"{src_fix.header_schema}\".provider_directory_endpoint_dataset WHERE dataset_id='dataset-one';"
        f'INSERT INTO "{src_fix.schema}".provider_directory_dataset_resource '
        "SELECT 'dataset-two',resource_type,resource_id,payload_hash,payload_json "
        f"FROM \"{src_fix.schema}\".provider_directory_dataset_resource WHERE dataset_id='dataset-one'"
    )
    async with (
        asyncpg.create_pool(_test_dsn(), min_size=1, max_size=4) as src_pool,
        src_pool.acquire() as conn,
        ref_rollup.fhir_catalog_reference_workspace(conn) as workspace,
        conn.transaction(isolation="repeatable_read", readonly=True),
    ):
        serial_pages = [page async for page in iter_fhir_catalog_sources(conn, src_fix.profile)]
        parallel_pages = [
            page async for page in iter_fhir_catalog_sources(conn, src_fix.profile, observation_pool=src_pool)
        ]
        assert parallel_pages == serial_pages and len(parallel_pages[0]) == 2
        pending_entries = [
            (idx, fhir_catalog_source_generation(disp.descriptor), disp, None)
            for idx, disp in enumerate(parallel_pages[0])
        ]
        par_target, seq_target = await _new_catalog_target(fixture), await _new_catalog_target(fixture)
        extracted = await cat_parallel.extract_catalog_sources_parallel(
            conn,
            src_pool,
            _pool_factory(_test_dsn()),
            par_target,
            pending_entries,
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
        )
        assert extracted is not None and set(extracted) == {0, 1}
        async with (
            fixture.connection.transaction(),
            store.fhir_catalog_copy_landings(fixture.connection, seq_target),
        ):
            for _idx, _gen, disp, _exp in pending_entries:
                await sync.stage_fhir_catalog_source(
                    conn,
                    fixture.connection,
                    seq_target,
                    disp,
                    loader_role=fixture.roles["loader"],
                    control_schema=grant.control_schema,
                    reference_workspace=workspace,
                )
    await _assert_five_table_logical_parity(fixture.connection, seq_target.schema_name, par_target.schema_name)


@pytest.mark.asyncio
async def test_observation_copy_bounds_equal_shards_and_prefetch_overflow_fallback(monkeypatch):
    """Equal-sized surviving generations yield four balanced shards; prefetch returns empty map on limit overflow."""
    from db import registry_fhir_catalog as catalog_limits
    from process import registry_fhir_catalog_copy_parallel as copy_par

    fake_rows = [{"source_generation": f"gen-{idx}", "observation_rows": 20_000} for idx in range(4)]
    fake_conn = SimpleNamespace(fetch=AsyncMock(return_value=fake_rows))
    bounds = await copy_par._observation_copy_bounds(fake_conn, '"prev"', ())
    assert bounds == [(None, "gen-1"), ("gen-1", "gen-2"), ("gen-2", "gen-3"), ("gen-3", None)]

    monkeypatch.setattr(catalog_limits, "AUTOMATIC_NETWORKS_PER_SOURCE", 2)
    overflow_rows = [{"source_generation": "gen-0", "resource_id": f"org-{idx}", "document": "{}"} for idx in range(3)]
    overflow_conn = SimpleNamespace(fetch=AsyncMock(return_value=overflow_rows))
    assert await cat_parallel.prefetch_standard_network_organizations(overflow_conn, '"cand"', ["gen-0"]) == {}


def _build_carried_collision_entries(accepted_at):
    entries = _synthetic_export_entries(3, accepted_at)
    entries[1] = _make_shared_source_entry(entries[1], entries[0], colliding_plan_name="Plan edition-1-colliding")
    gen0, gen1 = entries[0][1], entries[1][1]
    assert gen0 != gen1
    entries[2] = _make_distinct_source_entry(
        entries[2], source_id="alias-other", endpoint_id="endpoint-other", min_generation=max(gen0, gen1)
    )
    plan_name_by_gen = {gen0: "Plan plan-0", gen1: "Plan edition-1-colliding"}
    winning_gen = max(gen0, gen1)
    losing_gen = min(gen0, gen1)
    # Put the C-collated winner FIRST in initial current_by_gen so the initial build leaves losing_gen on disk,
    # proving carried refresh overwrites the colliding relationship_id in strict source_generation COLLATE "C" order.
    ordered_initial_entries = [
        entries[0] if gen0 == winning_gen else entries[1],
        entries[1] if gen0 == winning_gen else entries[0],
        entries[2],
    ]
    parallel_entries = [
        (idx, gen, disp, {**exp, "replay_parallel": exp["replay"]}) for idx, gen, disp, exp in ordered_initial_entries
    ]
    return parallel_entries, winning_gen, losing_gen, plan_name_by_gen


async def _run_seq_and_par_catalog_builds(fixture, config, source_reads, vector, current_by_gen, options_by_name):
    seq_target, par_target = await _new_catalog_target(fixture), await _new_catalog_target(fixture)
    seq_snap = await _snapshot(fixture, seq_target, config.grant, vector)
    par_snap = {**seq_snap, "schema_name": par_target.schema_name}
    async with fixture.connection.transaction(isolation="repeatable_read"):
        seq_spec = sync._CatalogCandidateWriteSpec(
            config, fixture.connection, source_reads, seq_target, seq_snap, None, current_by_gen, options_by_name, False
        )
        await sync._run_sequential_catalog_writes(seq_spec, set(), {}, needs_rel_staging_idx=False)
    async with phases.phased_transaction(fixture.connection, isolation="repeatable_read"):
        par_spec = sync._CatalogCandidateWriteSpec(
            config, fixture.connection, source_reads, par_target, par_snap, None, current_by_gen, options_by_name, False
        )
        assert await cat_parallel.has_run_parallel_catalog_writes(
            par_spec,
            set(),
            {},
            loader_pool_factory=_pool_factory(_test_dsn()),
            source_pool=None,
            needs_rel_staging_idx=False,
        )
    return seq_target, par_target, seq_snap, par_snap


async def _assert_colliding_plan_owner(
    connection, schema_name: str, expected_gen: str, expected_plan_name: str, *, relationship_id: str | None = None
):
    if relationship_id is None:
        query_rows = await connection.fetch(
            f"SELECT relationship_id,source_generation,document_json->'plan'->>'display_name' AS plan_name "
            f'FROM "{schema_name}".registry_fhir_catalog_relationship '
            "WHERE document_json->'plan'->>'resource_id'='plan-0'"
        )
    else:
        query_rows = await connection.fetch(
            f"SELECT relationship_id,source_generation,document_json->'plan'->>'display_name' AS plan_name "
            f'FROM "{schema_name}".registry_fhir_catalog_relationship WHERE relationship_id=$1',
            relationship_id,
        )
    assert len(query_rows) == 1
    assert query_rows[0]["source_generation"] == expected_gen
    assert query_rows[0]["plan_name"] == expected_plan_name
    return query_rows[0]["relationship_id"]


@pytest.mark.asyncio
async def test_parallel_carried_relationships_and_replay_parallel_postgres_parity(metadata_custody, monkeypatch):
    """Parallel carried refresh (including identical relationship_id collision chains) and replay_parallel match sequential 0/0."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    parallel_entries, winning_gen, losing_gen, plan_name_by_gen = _build_carried_collision_entries(
        datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
    )
    current_by_gen, vector, source_reads = _build_3stage_parity_inputs(parallel_entries)
    monkeypatch.setattr(
        sync,
        "_source_catalog_export",
        lambda desc, exports: exports.get(desc["coordinates"]["dataset_id"]) if exports else None,
    )
    config = SimpleNamespace(loader_role=fixture.roles["loader"], grant=grant)
    options_by_name = {"loader_role": fixture.roles["loader"], "control_schema": grant.control_schema}
    seq_target, par_target, seq_snap, par_snap = await _run_seq_and_par_catalog_builds(
        fixture, config, source_reads, vector, current_by_gen, options_by_name
    )
    await _assert_five_table_logical_parity(fixture.connection, seq_target.schema_name, par_target.schema_name)
    colliding_relationship_id = await _assert_colliding_plan_owner(
        fixture.connection, par_target.schema_name, losing_gen, plan_name_by_gen[losing_gen]
    )

    parallel_carried_calls: list[int] = []
    real_project_parallel = cat_parallel.project_relationships_parallel

    async def traced_project_parallel(*args, **kwargs):
        parallel_carried_calls.append(1)
        return await real_project_parallel(*args, **kwargs)

    monkeypatch.setattr(cat_parallel, "project_relationships_parallel", traced_project_parallel)
    seq_carried_acc: dict = {}
    par_carried_acc: dict = {}
    async with fixture.connection.transaction(isolation="repeatable_read"):
        seq_carried_acc["carried_relationships"] = await sync.refresh_carried_fhir_catalog_relationships(
            fixture.connection,
            seq_target,
            seq_snap,
            current_generations=(),
            grant=grant,
            loader_role=fixture.roles["loader"],
        )
    async with phases.phased_transaction(fixture.connection, isolation="repeatable_read"):
        tail_spec = sync._CatalogCandidateWriteSpec(
            config, fixture.connection, source_reads, par_target, par_snap, None, {}, options_by_name, False
        )
        await cat_parallel._run_parallel_tail_writes(
            tail_spec, set(), par_carried_acc, loader_pool_factory=_pool_factory(_test_dsn())
        )
    assert len(parallel_carried_calls) == 1
    assert par_carried_acc["carried_relationships"] == seq_carried_acc["carried_relationships"] >= 4
    await _assert_five_table_logical_parity(fixture.connection, seq_target.schema_name, par_target.schema_name)
    await _assert_colliding_plan_owner(
        fixture.connection,
        par_target.schema_name,
        winning_gen,
        plan_name_by_gen[winning_gen],
        relationship_id=colliding_relationship_id,
    )
