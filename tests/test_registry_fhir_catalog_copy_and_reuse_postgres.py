# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify deferred-PK catalog snapshot copy, set-based reuse verification, date-stable reuse, and shared stages."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from db.registry_fhir_catalog import table_sql
from process import registry_fhir_catalog_identity as identity
from process import registry_fhir_catalog_reuse as reuse
from process import registry_fhir_catalog_store as store
from process import registry_fhir_catalog_sync as sync
from process.registry_fhir_catalog_custody import PHYSICAL_TABLES, FHIRCatalogTarget
from process.registry_fhir_catalog_projection import FHIRCatalogProjectionBatch
from process.registry_fhir_catalog_sources import FHIRCatalogSourceDisposition
from tests.test_registry_fhir_catalog_custody_postgres import metadata_custody as metadata_custody
from tests.test_registry_fhir_catalog_store_postgres import (
    NEW,
    OLD,
    SOURCE,
    load,
    populate,
    register,
    target,
)
from tests.test_registry_fhir_catalog_store_postgres import (
    storage_database as storage_database,
)
from tests.test_registry_fhir_catalog_sync_postgres import (
    _copy_catalog,
    _edition_descriptor,
    _initial_catalog,
    _new_catalog_target,
    _project,
    _registry,
    _snapshot,
)


async def _schema_catalog_signature(connection, schema_name: str) -> dict:
    """Capture normalized constraints, indexes, NOT NULL attributes, and table/index owners."""
    constraints = await connection.fetch(
        "SELECT c.relname, con.conname, con.contype, pg_get_constraintdef(con.oid) AS def "
        "FROM pg_catalog.pg_constraint con "
        "JOIN pg_catalog.pg_class c ON c.oid=con.conrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relname=ANY($2::text[]) "
        "ORDER BY c.relname, con.conname, con.contype",
        schema_name,
        list(sorted(PHYSICAL_TABLES)),
    )
    indexes = await connection.fetch(
        "SELECT c.relname AS tablename, ic.relname AS indexname, "
        "replace(pg_get_indexdef(i.indexrelid), quote_ident(n.nspname) || '.', '') AS indexdef, "
        "(ic.relowner = c.relowner) AS same_owner "
        "FROM pg_catalog.pg_index i "
        "JOIN pg_catalog.pg_class c ON c.oid=i.indrelid "
        "JOIN pg_catalog.pg_class ic ON ic.oid=i.indexrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relname=ANY($2::text[]) "
        "ORDER BY c.relname, ic.relname",
        schema_name,
        list(sorted(PHYSICAL_TABLES)),
    )
    attrs = await connection.fetch(
        "SELECT c.relname, a.attname, a.attnotnull "
        "FROM pg_catalog.pg_attribute a "
        "JOIN pg_catalog.pg_class c ON c.oid=a.attrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relname=ANY($2::text[]) AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY c.relname, a.attnum",
        schema_name,
        list(sorted(PHYSICAL_TABLES)),
    )
    return {
        "constraints": [tuple(entry) for entry in constraints],
        "indexes": [tuple(entry) for entry in indexes],
        "attrs": [tuple(entry) for entry in attrs],
    }


def _make_target(schema_name: str) -> FHIRCatalogTarget:
    candidate_id = str(UUID(schema_name.removeprefix("fhir_catalog_")))
    return FHIRCatalogTarget(str(uuid4()), str(uuid4()), str(uuid4()), candidate_id, schema_name)


async def _create_candidate_target(fixture, *, defer_primary_keys: bool) -> FHIRCatalogTarget:
    candidate_id = uuid4()
    candidate = FHIRCatalogTarget(
        str(uuid4()), str(uuid4()), str(uuid4()), str(candidate_id), "fhir_catalog_" + candidate_id.hex
    )
    fixture.schemas.append(candidate.schema_name)
    async with fixture.connection.transaction():
        await store.create_fhir_catalog_candidate(
            fixture.connection,
            candidate,
            loader_role=fixture.loader,
            control_schema=fixture.control,
            defer_primary_keys=defer_primary_keys,
        )
    return candidate


async def _assert_five_table_exact_parity(connection, left_schema: str, right_schema: str) -> None:
    for table in sorted(PHYSICAL_TABLES):
        diff = await connection.fetchval(
            "SELECT count(*) FROM ("
            f'(SELECT * FROM "{left_schema}".{table} EXCEPT ALL SELECT * FROM "{right_schema}".{table}) '
            "UNION ALL "
            f'(SELECT * FROM "{right_schema}".{table} EXCEPT ALL SELECT * FROM "{left_schema}".{table})'
            ") diffs"
        )
        assert diff == 0, f"Row mismatch in {table}"


async def _seed_automatic_binding_filter_cases(fixture, previous) -> None:
    """Seed automatic bindings covering drop, retained-binding, and retained-relationship branches."""
    other_source = "e" * 64
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_source",
        [(other_source, "source-other", "{}", "raw_fhir", 1, 1, instant, instant)],
    )
    for network_id in (1, 2, 3):
        doc = json.dumps(
            {
                "source_system": "fhir",
                "source_scope": {"organization_id": f"org-{network_id}"},
                "evidence_id": f"{SOURCE}:auto-{network_id}",
                "status": "current",
            }
        )
        await fixture.connection.execute(
            f'UPDATE "{previous.schema_name}".registry_fhir_catalog_binding '
            "SET document_json=$1::jsonb WHERE network_id=$2",
            doc,
            network_id,
        )
    retained_binding_id = uuid4()
    retained_doc = json.dumps(
        {
            "source_system": "fhir",
            "source_scope": {"organization_id": "org-other"},
            "evidence_id": f"{other_source}:kept-2",
            "status": "current",
        }
    )
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_binding",
        [(OLD, 2, retained_binding_id, "source-other", retained_doc)],
    )
    await load(
        fixture,
        previous,
        "registry_fhir_catalog_relationship",
        [(OLD, "f" * 64, 3, "source-other", other_source, uuid4(), None, None, "", "example", "{}")],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("skip_generations", [(), (SOURCE,)])
async def test_deferred_pk_copy_matches_baseline_schema_constraints_indexes_and_rows(
    storage_database, monkeypatch, skip_generations
):
    """Deferred-PK bulk copy produces byte-identical constraints, indexes, rows, accounting, and settings."""
    fixture = storage_database
    previous = await target(fixture)
    await populate(fixture, previous, count=40)
    await _seed_automatic_binding_filter_cases(fixture, previous)
    snapshot = await register(fixture, previous)
    monkeypatch.setattr(store, "validate_fhir_catalog_snapshot_record", AsyncMock())

    baseline_target = await _create_candidate_target(fixture, defer_primary_keys=False)
    deferred_target = await _create_candidate_target(fixture, defer_primary_keys=True)
    options_by_name = {
        "loader_role": fixture.loader,
        "control_schema": fixture.control,
        "skip_automatic_binding_generations": skip_generations,
    }
    async with fixture.connection.transaction():
        prior_mem = await fixture.connection.fetchval("SELECT current_setting('maintenance_work_mem')")
        prior_workers = await fixture.connection.fetchval("SELECT current_setting('max_parallel_maintenance_workers')")
        baseline_acc = await store.copy_fhir_catalog_snapshot(
            fixture.connection, snapshot, baseline_target, NEW, **options_by_name
        )
        deferred_acc = await store.copy_fhir_catalog_snapshot(
            fixture.connection, snapshot, deferred_target, NEW, build_primary_keys=True, **options_by_name
        )
        after_mem = await fixture.connection.fetchval("SELECT current_setting('maintenance_work_mem')")
        after_workers = await fixture.connection.fetchval("SELECT current_setting('max_parallel_maintenance_workers')")
        retry_acc = await store.copy_fhir_catalog_snapshot(
            fixture.connection, snapshot, deferred_target, NEW, **options_by_name
        )

    assert after_mem == prior_mem and after_workers == prior_workers
    assert deferred_acc == baseline_acc
    assert retry_acc == {**deferred_acc, "affected_rows": 0}
    expected_ids = {2, 3} if skip_generations else {1, 2, 3}
    for schema_name in (baseline_target.schema_name, deferred_target.schema_name):
        kept_ids = {
            entry["network_id"]
            for entry in await fixture.connection.fetch(
                f'SELECT network_id FROM "{schema_name}".registry_fhir_catalog_network WHERE network_id IN (1, 2, 3)'
            )
        }
        assert kept_ids == expected_ids
    assert await _schema_catalog_signature(fixture.connection, deferred_target.schema_name) == (
        await _schema_catalog_signature(fixture.connection, baseline_target.schema_name)
    )
    await _assert_five_table_exact_parity(fixture.connection, baseline_target.schema_name, deferred_target.schema_name)


@pytest.mark.asyncio
async def test_deferred_pk_copy_fails_closed_on_invalid_targets(storage_database, monkeypatch):
    """Deferred-PK copy rejects indexed/non-empty targets and keeps source_generation NOT NULL before PK build."""
    fixture = storage_database
    previous = await target(fixture)
    await populate(fixture, previous, count=5)
    snapshot = await register(fixture, previous)
    monkeypatch.setattr(store, "validate_fhir_catalog_snapshot_record", AsyncMock())

    indexed_target = await _create_candidate_target(fixture, defer_primary_keys=False)
    async with fixture.connection.transaction():
        with pytest.raises(ValueError, match="registry_fhir_catalog_store_candidate_indexed"):
            await store.copy_fhir_catalog_snapshot(
                fixture.connection,
                snapshot,
                indexed_target,
                NEW,
                loader_role=fixture.loader,
                control_schema=fixture.control,
                build_primary_keys=True,
            )

    deferred_target = await _create_candidate_target(fixture, defer_primary_keys=True)
    namespace = f'"{deferred_target.schema_name}"'
    with pytest.raises(asyncpg.NotNullViolationError):
        await fixture.connection.execute(
            f"INSERT INTO {namespace}.registry_fhir_catalog_source"
            "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
            "VALUES (NULL,'src','{}'::jsonb,'published_normalized',0,0,now())"
        )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_source"
        "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
        "VALUES ($1,'src','{}'::jsonb,'published_normalized',0,0,now())",
        SOURCE,
    )
    async with fixture.connection.transaction():
        with pytest.raises(ValueError, match="registry_fhir_catalog_store_candidate_not_empty"):
            await store.copy_fhir_catalog_snapshot(
                fixture.connection,
                snapshot,
                deferred_target,
                NEW,
                loader_role=fixture.loader,
                control_schema=fixture.control,
                build_primary_keys=True,
            )
    with pytest.raises(ValueError, match="registry_fhir_catalog_table_invalid"):
        table_sql(namespace, "registry_fhir_catalog_snapshot", defer_primary_keys=True)


async def _insert_reuse_binding(connection, schema, meta, net_id, bid, sid, scope_gen) -> None:
    scope_by_field = {"organization_id": f"o{net_id}"}
    if scope_gen:
        scope_by_field["source_generation"] = scope_gen
    doc = json.dumps(
        {
            "source_system": "fhir",
            "status": "current",
            "evidence_id": f"{scope_gen or 'none'}:Organization/o{net_id}",
            "source_scope": scope_by_field,
        }
    )
    await connection.execute(
        f'INSERT INTO "{schema}".registry_fhir_catalog_binding VALUES ($1,$2,$3,$4,$5::jsonb)',
        meta,
        net_id,
        bid,
        sid,
        doc,
    )


async def _insert_reuse_relationship(connection, schema, meta, rid, binding_spec, plan_name="plan-a") -> None:
    net_id, sid, gen, bid = binding_spec
    doc = json.dumps({"relationship_id": rid, "source_id": sid, "plan": plan_name})
    await connection.execute(
        f'INSERT INTO "{schema}".registry_fhir_catalog_relationship '
        "VALUES ($1,$2,$3,$4,$5,$6,NULL,NULL,'co',$7,$8::jsonb)",
        meta,
        rid,
        net_id,
        sid,
        gen,
        bid,
        plan_name,
        doc,
    )


async def _seed_batch_reuse_case(connection, prior_schema: str, cand_schema: str) -> dict:
    """Seed five generations exercising matched, zero-row, binding-diff, rel-diff, and noise rows."""
    generation_by_case = {
        name: f"{idx:064x}" for idx, name in enumerate(("ok", "zero", "bad_bind", "bad_rel", "extra_sid"), 1)
    }
    meta_old, meta_new = "a" * 64, "b" * 64
    for schema in (prior_schema, cand_schema):
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        for table in ("registry_fhir_catalog_binding", "registry_fhir_catalog_relationship"):
            await connection.execute(table_sql(f'"{schema}"', table)[0])

    b_ok, b_bad, b_rel, b_noise, b_null = uuid4(), uuid4(), uuid4(), uuid4(), uuid4()
    r_ok_1, r_ok_2, r_bad_rel = "1" * 64, "2" * 64, "3" * 64
    for schema, meta in ((prior_schema, meta_old), (cand_schema, meta_new)):
        await _insert_reuse_binding(connection, schema, meta, 1, b_ok, "src_ok", generation_by_case["ok"])
        ok_spec = (1, "src_ok", generation_by_case["ok"], b_ok)
        await _insert_reuse_relationship(connection, schema, meta, r_ok_1, ok_spec)
        await _insert_reuse_relationship(connection, schema, meta, r_ok_2, ok_spec)
        moved_sid = "src_bad_bind" if schema == prior_schema else "src_moved"
        await _insert_reuse_binding(connection, schema, meta, 2, b_bad, moved_sid, generation_by_case["bad_bind"])
        await _insert_reuse_binding(connection, schema, meta, 3, b_rel, "src_bad_rel", generation_by_case["bad_rel"])
        plan_name = "plan-a" if schema == prior_schema else "plan-changed"
        bad_rel_spec = (3, "src_bad_rel", generation_by_case["bad_rel"], b_rel)
        await _insert_reuse_relationship(connection, schema, meta, r_bad_rel, bad_rel_spec, plan_name)
        await _insert_reuse_binding(connection, schema, meta, 99, b_null, "src_ok", None)
    await _insert_reuse_binding(
        connection, cand_schema, meta_new, 100, b_noise, "other_source_id", generation_by_case["ok"]
    )
    return {"generations": generation_by_case, "meta_new": meta_new}


@pytest.mark.asyncio
async def test_batch_reuse_verification_matches_single_source_and_handles_edge_cases(storage_database):
    """Set-based batch verification matches single-source reuse across zero-rel, changed source_id, and NULL gen."""
    fixture = storage_database
    prior_schema = "fhir_catalog_" + uuid4().hex
    cand_schema = "fhir_catalog_" + uuid4().hex
    fixture.schemas.extend((prior_schema, cand_schema))
    seeded = await _seed_batch_reuse_case(fixture.connection, prior_schema, cand_schema)
    generation_by_case, meta_new = seeded["generations"], seeded["meta_new"]
    cand_target = _make_target(cand_schema)
    pairs = [
        (generation_by_case["ok"], "src_ok"),
        (generation_by_case["zero"], "src_zero"),
        (generation_by_case["bad_bind"], "src_bad_bind"),
        (generation_by_case["bad_rel"], "src_bad_rel"),
    ]
    async with fixture.connection.transaction():
        prior_work_mem = await fixture.connection.fetchval("SELECT current_setting('work_mem')")
        batch_result = await reuse.verify_reusable_candidate_relationships_batch(
            fixture.connection, cand_target, prior_schema, pairs, meta_new
        )
        after_work_mem = await fixture.connection.fetchval("SELECT current_setting('work_mem')")
    assert after_work_mem == prior_work_mem
    assert batch_result == {generation_by_case["ok"]: 2, generation_by_case["zero"]: 0}
    with pytest.raises(ValueError, match="registry_fhir_catalog_reuse_duplicate_generation"):
        await reuse.verify_reusable_candidate_relationships_batch(
            fixture.connection,
            cand_target,
            prior_schema,
            [(generation_by_case["ok"], "src_ok"), (generation_by_case["ok"], "src_ok")],
            meta_new,
        )


@pytest.mark.asyncio
async def test_batch_reuse_cache_invalidates_on_binding_takeover_and_replace(storage_database):
    """Overwriting or deleting another generation's binding invalidates its cached batch verification count."""
    fixture = storage_database
    prior_schema = "fhir_catalog_" + uuid4().hex
    cand_schema = "fhir_catalog_" + uuid4().hex
    fixture.schemas.extend((prior_schema, cand_schema))
    seeded = await _seed_batch_reuse_case(fixture.connection, prior_schema, cand_schema)
    generation_by_case, meta_new = seeded["generations"], seeded["meta_new"]
    cand_target = _make_target(cand_schema)
    existing_bid = await fixture.connection.fetchval(
        f'SELECT binding_id FROM "{cand_schema}".registry_fhir_catalog_binding '
        "WHERE source_id=$1 AND document_json->'source_scope'->>'source_generation'=$2",
        "src_ok",
        generation_by_case["ok"],
    )
    snapshot_by_field = {"metadata_generation": meta_new, "source_vector_json": []}
    with sync._catalog_projection_inputs(
        fixture.connection,
        cand_target,
        {"schema_name": prior_schema},
        snapshot_by_field,
        generations={generation_by_case["ok"], generation_by_case["zero"]},
    ):
        scope = sync._candidate_projection(fixture.connection, cand_target, snapshot_by_field)
        scope["verified_reused_relationships"] = {generation_by_case["ok"]: 2, generation_by_case["zero"]: 0}
        takeover_doc = json.dumps(
            {"source_scope": {"source_generation": "c" * 64}, "evidence_id": "c" * 64 + ":Organization/o1"}
        )
        await sync._invalidate_overwritten_projection_owners(
            fixture.connection,
            cand_target,
            snapshot_by_field,
            [(meta_new, 1, existing_bid, "src_other", takeover_doc)],
            (),
        )
        assert generation_by_case["ok"] not in scope["verified_reused_relationships"]
        assert scope["verified_reused_relationships"] == {generation_by_case["zero"]: 0}


async def _seed_page_projection_case(fixture):
    cand = await target(fixture)
    namespace = f'"{cand.schema_name}"'
    bid = uuid4()
    descriptor_by_field = {
        "endpoint_id": "ep-1",
        "coordinates": {"source_id": "src-1", "dataset_schema": "schema-1"},
    }
    bind_doc = json.dumps(
        {
            "source_key": "org-1",
            "evidence_id": f"{SOURCE}:Organization/org-1",
            "source_scope": {"organization_id": "org-1", "source_generation": SOURCE},
            "status": "current",
        }
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_source"
        "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
        "VALUES ($1,'src-1',$2::jsonb,'published_normalized',1,1,now())",
        SOURCE,
        json.dumps(descriptor_by_field),
    )
    net_row = (NEW, 10, "Alpha Net", '["A"]', False, 1, ["medical"], "alpha net\na")
    bind_row = (NEW, 10, bid, "src-1", bind_doc)
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_network VALUES ($1,$2,$3,$4::jsonb,$5,$6,$7,$8)", *net_row
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_binding VALUES ($1,$2,$3,$4,$5::jsonb)", *bind_row
    )
    return namespace, descriptor_by_field, net_row, bind_row, bid, bind_doc


@pytest.mark.asyncio
async def test_fused_has_matching_copied_page_projection_detects_all_diff_modes(storage_database):
    """Fused single-query page match detects network diff, binding diff, extra binding, and exact match."""
    fixture = storage_database
    namespace, descriptor_by_field, net_row, bind_row, bid, bind_doc = await _seed_page_projection_case(fixture)
    batch = FHIRCatalogProjectionBatch((net_row,), (), (bind_row,), 0)
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection, namespace, descriptor_by_field, batch, ["org-1"], NEW
        )
        is True
    )
    bad_net = FHIRCatalogProjectionBatch(
        ((NEW, 10, "Renamed", '["A"]', False, 1, ["medical"], "renamed\na"),), (), (bind_row,), 0
    )
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection, namespace, descriptor_by_field, bad_net, ["org-1"], NEW
        )
        is False
    )
    bad_bind = FHIRCatalogProjectionBatch((net_row,), (), ((NEW, 11, bid, "src-1", bind_doc),), 0)
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection, namespace, descriptor_by_field, bad_bind, ["org-1"], NEW
        )
        is False
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_binding VALUES ($1,$2,$3,$4,$5::jsonb)",
        NEW,
        10,
        uuid4(),
        "src-1",
        bind_doc,
    )
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection, namespace, descriptor_by_field, batch, ["org-1"], NEW
        )
        is False
    )


async def _assert_as_of_advance_exact_parity(fixture, grant, first, next_as_of: date) -> None:
    """Confirm reused projection and full reprojection at the advanced date match row-for-row across all 5 tables."""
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
    reused_target = await _new_catalog_target(fixture)
    rebuilt_target = await _new_catalog_target(fixture)
    reused_snapshot_by_field = await _snapshot(
        fixture, reused_target, grant, first.snapshot["source_vector_json"], as_of=next_as_of
    )
    rebuilt_snapshot_by_field = {**reused_snapshot_by_field, "schema_name": rebuilt_target.schema_name}
    async with fixture.connection.transaction():
        await store.copy_fhir_catalog_snapshot(
            fixture.connection,
            first.sealed,
            reused_target,
            reused_snapshot_by_field["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
            current_status_generations=(first.generation,),
        )
    await _copy_catalog(fixture, first.sealed, rebuilt_target, rebuilt_snapshot_by_field)
    async with fixture.connection.transaction():
        resolved_gens = await sync._resolve_reusable_projection_generations(
            fixture.connection, grant.control_schema, first.sealed, reused_snapshot_by_field
        )
        assert resolved_gens == {first.generation}
        with sync._catalog_projection_inputs(
            fixture.connection, reused_target, first.sealed, reused_snapshot_by_field, generations=resolved_gens
        ):
            reused_proj = await sync.project_fhir_catalog_source(
                fixture.connection,
                reused_target,
                disposition,
                reused_snapshot_by_field,
                grant=grant,
                loader_role=fixture.roles["loader"],
            )
            assert reused_proj.get("reused_organizations") is True
            assert reused_proj.get("reused_relationships") == reused_proj["relationships"]
    await _project(fixture, rebuilt_target, disposition, rebuilt_snapshot_by_field, grant)
    await _assert_five_table_exact_parity(fixture.connection, reused_target.schema_name, rebuilt_target.schema_name)


async def _assert_period_boundary_blocks_reuse(fixture, grant, first, next_as_of, next_snapshot_by_field) -> None:
    """Confirm crossing either an approved company assertion or an org identifier bound disables reuse."""
    await fixture.connection.execute(
        f'UPDATE "{grant.control_schema}".registry_approved_record '
        "SET record_json = jsonb_set(record_json, '{group_assertions}', "
        "jsonb_build_array(jsonb_build_object('valid_from', $1::text))) "
        "WHERE approved_revision=$2 AND record_kind='company'",
        next_as_of.isoformat(),
        first.sealed["metadata_approved_revision"],
    )
    async with fixture.connection.transaction():
        assert (
            await sync._resolve_reusable_projection_generations(
                fixture.connection, grant.control_schema, first.sealed, next_snapshot_by_field
            )
            == set()
        )
    await fixture.connection.execute(
        f'UPDATE "{grant.control_schema}".registry_approved_record '
        "SET record_json = record_json - 'group_assertions' "
        "WHERE approved_revision=$1 AND record_kind='company'",
        first.sealed["metadata_approved_revision"],
    )
    await fixture.connection.execute(
        f'UPDATE "{first.sealed["schema_name"]}".registry_fhir_catalog_observation '
        "SET document_json = jsonb_set(document_json, '{identifiers}', "
        "jsonb_build_array(jsonb_build_object('system','urn:oid:test','value','123','period_end',$1::text))) "
        "WHERE observation_kind='organization'",
        first.snapshot["as_of"].isoformat(),
    )
    async with fixture.connection.transaction():
        assert (
            await sync._resolve_reusable_projection_generations(
                fixture.connection, grant.control_schema, first.sealed, next_snapshot_by_field
            )
            == set()
        )


@pytest.mark.asyncio
async def test_as_of_advance_reuses_when_stable_and_blocks_on_period_boundaries(metadata_custody):
    """Date advancement preserves unchanged-source reuse only when no company or org identifier bound crosses."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    prev_as_of = first.snapshot["as_of"]
    next_as_of = date(prev_as_of.year, prev_as_of.month, prev_as_of.day + 1)

    next_snapshot_by_field = {**first.snapshot, "as_of": next_as_of}
    async with fixture.connection.transaction():
        assert await sync._resolve_reusable_projection_generations(
            fixture.connection, grant.control_schema, first.sealed, next_snapshot_by_field
        ) == {first.generation}
        assert await sync._resolve_reusable_projection_generations(
            fixture.connection, grant.control_schema, first.sealed, {**first.snapshot, "as_of": prev_as_of.isoformat()}
        ) == {first.generation}
        assert await sync._resolve_reusable_projection_generations(
            fixture.connection,
            grant.control_schema,
            {**first.sealed, "as_of": prev_as_of.isoformat()},
            {**next_snapshot_by_field, "as_of": next_as_of.isoformat()},
        ) == {first.generation}

    await _assert_as_of_advance_exact_parity(fixture, grant, first, next_as_of)
    await _assert_period_boundary_blocks_reuse(fixture, grant, first, next_as_of, next_snapshot_by_field)


async def _assert_shared_network_targets_lifecycle(fixture, first) -> None:
    """Confirm nested network targets stage truncates cleanly and drops on normal exit inside an open transaction."""
    namespace = f'"{fixture.target.schema_name}"'
    async with sync._fhir_catalog_network_targets_stage(fixture.connection):
        async with sync._fhir_catalog_network_targets_stage(fixture.connection):
            await sync._create_network_targets(fixture.connection, namespace, first.generation)
            first_count = await fixture.connection.fetchval("SELECT count(*) FROM pg_temp.fhir_catalog_network_targets")
            await sync._create_network_targets(fixture.connection, namespace, "0" * 64)
            second_count = await fixture.connection.fetchval(
                "SELECT count(*) FROM pg_temp.fhir_catalog_network_targets"
            )
            assert first_count >= 0 and second_count == 0
    await sync._create_network_targets(fixture.connection, namespace, first.generation)
    await fixture.connection.execute("DROP TABLE pg_temp.fhir_catalog_network_targets")


@pytest.mark.asyncio
async def test_shared_identity_and_network_targets_stages_reuse_and_cleanup(metadata_custody):
    """Shared pg_temp stages reuse one table per transaction across allocate/resolve and targets without leaks."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    row_a = identity.FHIRNetworkIdentityInput("org-a", "ep-1", ("alias-a",), f"{SOURCE}:Organization/org-a")
    row_b = identity.FHIRNetworkIdentityInput("org-b", "ep-1", ("alias-a",), f"{SOURCE}:Organization/org-b")
    revision = first.snapshot["metadata_approved_revision"]

    async with fixture.connection.transaction():
        async with identity.fhir_catalog_identity_stage(fixture.connection):
            res_a = await identity.allocate_fhir_catalog_network_ids(
                fixture.connection, (row_a,), approved_revision=revision, control_schema=grant.control_schema
            )
            res_b = await identity.allocate_fhir_catalog_network_ids(
                fixture.connection, (row_b,), approved_revision=revision, control_schema=grant.control_schema
            )
            resolved = await identity.resolve_fhir_catalog_network_ids(
                fixture.connection, (row_a, row_b), approved_revision=revision, control_schema=grant.control_schema
            )
            stage_count = await fixture.connection.fetchval(
                "SELECT count(*) FROM pg_catalog.pg_class "
                "WHERE relpersistence='t' AND relkind='r' AND relname LIKE 'fhir_catalog_identity_%'"
            )
            assert stage_count == 1
            assert [entry["network_id"] for entry in resolved] == [
                res_a["rows"][0]["network_id"],
                res_b["rows"][0]["network_id"],
            ]
        await _assert_shared_network_targets_lifecycle(fixture, first)
        assert (
            await fixture.connection.fetchval(
                "SELECT count(*) FROM pg_catalog.pg_class "
                "WHERE relpersistence='t' AND relkind='r' AND relname LIKE 'fhir_catalog_identity_%'"
            )
            == 0
        )

    with pytest.raises(asyncpg.DivisionByZeroError):
        async with fixture.connection.transaction():
            async with identity.fhir_catalog_identity_stage(fixture.connection):
                await fixture.connection.execute("SELECT 1 / 0")
    assert identity._IDENTITY_STAGE.get() is None


@pytest.mark.asyncio
async def test_copy_options_validation_and_maintenance_settings_error_restore(storage_database, monkeypatch):
    """Invalid copy options fail closed and saved maintenance settings always restore after exceptions."""
    fixture = storage_database
    previous = await target(fixture)
    await populate(fixture, previous, count=2)
    snapshot = await register(fixture, previous)
    monkeypatch.setattr(store, "validate_fhir_catalog_snapshot_record", AsyncMock())
    candidate = await target(fixture)
    async with fixture.connection.transaction():
        for bad_opt in ("", None, 42, {"bad": 1}):
            with pytest.raises(ValueError, match="registry_fhir_catalog_store_options_invalid"):
                await store.copy_fhir_catalog_snapshot(
                    fixture.connection,
                    snapshot,
                    candidate,
                    NEW,
                    loader_role=fixture.loader,
                    control_schema=fixture.control,
                    skip_automatic_binding_generations=bad_opt,
                )
        prior_mem = await fixture.connection.fetchval("SELECT current_setting('maintenance_work_mem')")
        with pytest.raises(RuntimeError, match="synthetic_maint_err"):
            async with store.saved_catalog_maintenance_settings(fixture.connection):
                raise RuntimeError("synthetic_maint_err")
        assert await fixture.connection.fetchval("SELECT current_setting('maintenance_work_mem')") == prior_mem


@pytest.mark.asyncio
async def test_fused_page_projection_handles_empty_network_and_binding_batches(storage_database):
    """Empty network_rows, empty binding_rows, or both keep $1..$7 typed and bound cleanly."""
    fixture = storage_database
    namespace, descriptor_by_field, net_row, bind_row, _bid, _doc = await _seed_page_projection_case(fixture)
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection,
            namespace,
            descriptor_by_field,
            FHIRCatalogProjectionBatch((), (), (bind_row,), 0),
            ["org-1"],
            NEW,
        )
        is True
    )
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection,
            namespace,
            descriptor_by_field,
            FHIRCatalogProjectionBatch((net_row,), (), (), 0),
            ["org-1"],
            NEW,
        )
        is False
    )
    assert (
        await reuse.has_matching_copied_page_projection(
            fixture.connection,
            namespace,
            descriptor_by_field,
            FHIRCatalogProjectionBatch((), (), (), 0),
            ["unmatched"],
            NEW,
        )
        is True
    )
