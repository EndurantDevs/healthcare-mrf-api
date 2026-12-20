# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Lock-free generation retirement, capture schema cleanup, keep-K selection, and freeze hygiene."""

import asyncio
import json
import os
import time
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_generation_retirement as retirement
from process import registry_fhir_catalog_read as catalog_read
from process import registry_native_provider_source as native_providers
from process import registry_network_import_runtime as import_runtime
from process import storage_retention_sweep as retention_sweep
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_compact_layout import CompactAddressRelation
from process.network_compact_retention import (
    NetworkCompactRetentionError,
    require_network_compact_artifacts_unreferenced,
)
from process.network_fhir_membership_source import PinnedFHIRMembershipSource, with_fhir_successor
from process.network_fhir_retained_capture_contract import (
    PRODUCER as RETAINED_FHIR_PRODUCER,
)
from process.network_fhir_retained_capture_contract import (
    SEMANTIC_PROFILE,
    canonical,
    capture_digest,
)
from process.network_fhir_retained_capture_contract import (
    TABLES as RETAINED_TABLES,
)
from process.network_generation_retirement import (
    NetworkGenerationRetirementError,
    retire_network_generations,
    retire_superseded_network_generations,
    select_retirable_network_generations,
)
from process.network_published_api_pin import _is_retired_snapshot_error, read_published_api_pin
from process.network_serving_read import NetworkServingReadUnavailable, resolve_network_serving_manifest
from process.registry_fhir_catalog_grant import FHIRCatalogStandingGrant, parse_fhir_catalog_standing_grant
from process.registry_network_catalog_read import RegistryNetworkCatalogError
from process.registry_network_import_runtime import vacuum_freeze_handoff_tables
from process.registry_source_recipe_store import (
    RegistrySourceMembershipRecipe,
    canonical_registry_source_recipes,
    decode_registry_source_recipes,
)
from tests.test_network_compact_publication_postgres import _reader, _scoped_rows, compact_publication_db
from tests.test_network_fhir_retained_capture import retained as retained_fhir_capture_fixture
from tests.test_network_generation_retirement_postgres import (
    _catalog,
    _composed_generation,
    _generation,
    _pin_typed_recipes,
)
from tests.test_registry_native_provider_reuse import native_recipe


def _test_dsn():
    return os.environ["NETWORK_REGISTRY_TEST_DSN"].replace("postgresql+asyncpg://", "postgresql://")


async def _create_native_provider_fixture(connection, ordinal, *, created_schemas=None):
    recipe = native_recipe(ordinal)
    capture = recipe.source_pin.capture
    schema = capture["schema_name"]
    await connection.execute(f'CREATE SCHEMA "{schema}"')
    if created_schemas is not None:
        created_schemas.append(schema)
    await connection.execute(
        f'CREATE TABLE "{schema}".provider_fact(source_key text COLLATE "C" NOT NULL,npi bigint NOT NULL)'
    )
    comment = (native_providers.CONTRACT + ":" + json.dumps(capture, sort_keys=True, separators=(",", ":"))).replace(
        "'", "''"
    )
    await connection.execute(f"COMMENT ON SCHEMA \"{schema}\" IS '{comment}'")
    return recipe


async def _create_fhir_capture_fixture(connection, suffix, *, dataset_sha256=None, created_schemas=None):
    base = retained_fhir_capture_fixture()
    origin_by_field = {"source_id": "sample-fhir-" + suffix, "dataset_id": "dataset-" + suffix}
    if dataset_sha256 is not None:
        origin_by_field["dataset_sha256"] = dataset_sha256
    origin = replace(base.origin, **origin_by_field)
    capture_id = str(uuid4())
    schema = "registry_fhir_capture_" + UUID(capture_id).hex
    capture = replace(
        base,
        origin=origin,
        capture_id=capture_id,
        schema_name=schema,
        tables={name: {"schema": schema, "name": name} for name in RETAINED_TABLES},
    )
    capture = replace(capture, capture_sha256=capture_digest(capture))
    await connection.execute(f'CREATE SCHEMA "{schema}"')
    if created_schemas is not None:
        created_schemas.append(schema)
    for table_name in RETAINED_TABLES:
        await connection.execute(f'CREATE TABLE "{schema}"."{table_name}"(id integer PRIMARY KEY)')
    comment = ("retained-normalized-fhir-v1:" + canonical(capture.as_dict())).replace("'", "''")
    await connection.execute(f"COMMENT ON SCHEMA \"{schema}\" IS '{comment}'")
    source_pin = PinnedFHIRMembershipSource(
        schema_name=origin.schema_name,
        source_id=origin.source_id,
        endpoint_id=origin.endpoint_id,
        dataset_id=origin.dataset_id,
        dataset_sha256=origin.dataset_sha256,
        release_id=capture.release_id,
        resource_relation=origin.resource_relation,
        alias_scope="alias-" + suffix,
        as_of="2026-10-01",
        retained_capture=capture,
    )
    coordinates = RegistryNetworkSourceCoordinates(
        "fhir",
        origin.source_id,
        origin.schema_name,
        origin.dataset_id,
        RETAINED_FHIR_PRODUCER,
        origin.dataset_id,
    )
    return RegistrySourceMembershipRecipe(source_pin, coordinates), capture


async def _readable_catalog(fixture, manifest, generation):
    schema = await _catalog(fixture, manifest, generation)
    reader_role = fixture.reader_engine.url.username
    await fixture.connection.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO "{reader_role}"')
    await fixture.connection.execute(f'GRANT SELECT ON "{schema}".registry_fhir_catalog_source TO "{reader_role}"')
    return schema


async def _assert_control_locks_and_live_reads(fixture, control, first, current, current_catalog):
    lock_rows = await fixture.connection.fetch(
        """SELECT c.relname,l.mode FROM pg_locks l
        JOIN pg_class c ON c.oid=l.relation
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=$1 AND l.granted""",
        fixture.control_schema,
    )
    modes_by_table = {}
    for lock_row in lock_rows:
        modes_by_table.setdefault(lock_row["relname"], set()).add(lock_row["mode"])
    assert all("AccessExclusiveLock" not in modes for modes in modes_by_table.values())
    assert "ShareRowExclusiveLock" in modes_by_table["network_serving_manifest"]
    assert "ShareRowExclusiveLock" in modes_by_table["registry_fhir_catalog_snapshot"]

    # A brand-new live API reader on the current generation and catalog runs immediately without waiting.
    async with _reader(fixture) as (session, reader):
        pin = await asyncio.wait_for(
            resolve_network_serving_manifest(reader, api_read=True, control_schema=fixture.control_schema),
            timeout=5,
        )
        assert pin == current and await _scoped_rows(session, pin, (42,))
        catalog_pin = await asyncio.wait_for(
            catalog_read._metadata_pin(reader, SimpleNamespace(metadata_generation=None, generation_id=None), control),
            timeout=5,
        )
        assert catalog_pin["schema_name"] == current_catalog

    # Requesting the retiring generation under Phase 2's exclusive lock fails immediately without waiting for lock_timeout.
    async with _reader(fixture) as (_session, reader):
        await reader.execute("SET LOCAL lock_timeout = '1000ms'")
        started = time.monotonic()
        with pytest.raises(NetworkServingReadUnavailable):
            await asyncio.wait_for(
                resolve_network_serving_manifest(
                    reader,
                    generation_id=first.generation_id,
                    api_read=True,
                    control_schema=fixture.control_schema,
                ),
                timeout=5,
            )
        assert time.monotonic() - started < 0.5


async def test_retirement_never_blocks_concurrent_live_api_reads(compact_publication_db, monkeypatch):
    """Retiring an older generation takes zero ACCESS EXCLUSIVE locks on live API control tables."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    retired_catalog = await _readable_catalog(fixture, first, "a" * 64)
    current_catalog = await _readable_catalog(fixture, current, "b" * 64)
    control = f'"{fixture.control_schema}"'
    await fixture.connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)

    locked, resume = asyncio.Event(), asyncio.Event()
    original_retire = retirement._retire

    async def paused_retire(*args):
        locked.set()
        await resume.wait()
        return await original_retire(*args)

    monkeypatch.setattr(retirement, "_retire", paused_retire)
    monkeypatch.setattr(catalog_read, "_validated_snapshot", AsyncMock())
    retire_conn = await asyncpg.connect(_test_dsn())
    retirement_task = asyncio.create_task(
        retire_network_generations(
            retire_conn,
            generation_ids=[first.generation_id],
            expected_head=current.generation_id,
            control_schema=fixture.control_schema,
            execute=True,
        )
    )
    try:
        await asyncio.wait_for(locked.wait(), timeout=10)
        await _assert_control_locks_and_live_reads(fixture, control, first, current, current_catalog)
    finally:
        resume.set()
        try:
            report = await asyncio.wait_for(retirement_task, timeout=15)
        finally:
            await retire_conn.close()

    assert report["state"] == "retired"
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", first.schema_name)
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", retired_catalog)


async def test_pinned_catalog_read_prevents_retiring_its_generation(compact_publication_db, monkeypatch):
    """A reader pinned to a retiring catalog snapshot blocks retiring that generation until its tx ends."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    retired_catalog = await _readable_catalog(fixture, first, "a" * 64)
    await _readable_catalog(fixture, current, "b" * 64)
    control = f'"{fixture.control_schema}"'
    await fixture.connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)
    monkeypatch.setattr(catalog_read, "_validated_snapshot", AsyncMock())

    async with _reader(fixture) as (_session, reader):
        pinned = await catalog_read._metadata_pin(
            reader, SimpleNamespace(metadata_generation="a" * 64, generation_id=None), control
        )
        assert pinned["schema_name"] == retired_catalog
        with pytest.raises(NetworkGenerationRetirementError, match="pin_or_writer_active"):
            await retire_network_generations(
                fixture.connection,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )

    retired = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        execute=True,
    )
    assert retired["state"] == "retired"
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", retired_catalog)


async def _setup_capture_fixtures(fixture, created_schemas):
    shared_native = await _create_native_provider_fixture(fixture.connection, 1001, created_schemas=created_schemas)
    stale_native = await _create_native_provider_fixture(fixture.connection, 1002, created_schemas=created_schemas)
    reusable_native = await _create_native_provider_fixture(fixture.connection, 1003, created_schemas=created_schemas)
    shared_capture_recipe, shared_capture = await _create_fhir_capture_fixture(
        fixture.connection, "shared", created_schemas=created_schemas
    )
    stale_capture_recipe, stale_capture = await _create_fhir_capture_fixture(
        fixture.connection, "stale", created_schemas=created_schemas
    )
    reusable_capture_recipe, reusable_capture = await _create_fhir_capture_fixture(
        fixture.connection, "reusable", dataset_sha256="1" * 64, created_schemas=created_schemas
    )
    stale_hash_recipe, stale_hash_capture = await _create_fhir_capture_fixture(
        fixture.connection, "reusable", dataset_sha256="2" * 64, created_schemas=created_schemas
    )
    binding_recipe, binding_capture = await _create_fhir_capture_fixture(
        fixture.connection, "binding", created_schemas=created_schemas
    )
    grant_recipe, grant_capture = await _create_fhir_capture_fixture(
        fixture.connection, "grant", created_schemas=created_schemas
    )
    successor_recipe, successor_capture = await _create_fhir_capture_fixture(
        fixture.connection, "successor", created_schemas=created_schemas
    )
    return SimpleNamespace(
        shared_native=shared_native,
        stale_native=stale_native,
        reusable_native=reusable_native,
        shared_capture_recipe=shared_capture_recipe,
        shared_capture=shared_capture,
        stale_capture_recipe=stale_capture_recipe,
        stale_capture=stale_capture,
        reusable_capture_recipe=reusable_capture_recipe,
        reusable_capture=reusable_capture,
        stale_hash_recipe=stale_hash_recipe,
        stale_hash_capture=stale_hash_capture,
        binding_recipe=binding_recipe,
        binding_capture=binding_capture,
        grant_recipe=grant_recipe,
        grant_capture=grant_capture,
        successor_recipe=successor_recipe,
        successor_capture=successor_capture,
    )


async def _assert_capture_retirement(fixture, captures, first, current, retired_catalog, standing_grant):
    stale_native_schema = captures.stale_native.source_pin.capture["schema_name"]
    expected_retired_captures = sorted([captures.stale_capture.schema_name, captures.stale_hash_capture.schema_name])
    # Without enumerated standing grants, FHIR captures stay protected while stale native providers still retire.
    default_listed = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
    )
    assert "fhir_capture_schemas" not in default_listed
    assert default_listed["native_provider_schemas"] == [stale_native_schema]

    listed = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        standing_grants=(standing_grant,),
    )
    assert listed == {
        "state": "listed",
        "generation_ids": [first.generation_id],
        "network_schemas": [first.schema_name],
        "metadata_generations": ["a" * 64],
        "catalog_schemas": [retired_catalog],
        "native_provider_schemas": [stale_native_schema],
        "fhir_capture_schemas": expected_retired_captures,
    }
    retired = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        standing_grants=(standing_grant,),
        execute=True,
    )
    assert retired == {**listed, "state": "retired"}
    for dropped in (stale_native_schema, *expected_retired_captures):
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", dropped)
    for kept in (
        captures.shared_native.source_pin.capture["schema_name"],
        captures.reusable_native.source_pin.capture["schema_name"],
        captures.shared_capture.schema_name,
        captures.reusable_capture.schema_name,
        captures.binding_capture.schema_name,
        captures.grant_capture.schema_name,
        captures.successor_capture.schema_name,
    ):
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NOT NULL", kept)


async def _seed_capture_catalog_and_binding(fixture, control, current_catalog, captures):
    reusable_origin = captures.reusable_capture.origin
    await fixture.connection.execute(
        f'INSERT INTO "{current_catalog}".registry_fhir_catalog_source VALUES($1::jsonb),($2::jsonb),($3::jsonb)',
        json.dumps({"coordinates": captures.reusable_native.source_pin.capture["source_data"]["coordinates"]}),
        json.dumps(
            {
                "coordinates": {
                    "source_id": reusable_origin.source_id,
                    "dataset_schema": reusable_origin.schema_name,
                    "dataset_id": reusable_origin.dataset_id,
                },
                "dataset_sha256": reusable_origin.dataset_sha256,
            }
        ),
        json.dumps(
            {
                "coordinates": {
                    "source_id": "different-source",
                    "dataset_schema": "orig_schema",
                    "dataset_id": "orig-dataset",
                },
                "retained_capture": {"schema_name": captures.successor_capture.schema_name},
            }
        ),
    )
    binding_origin = captures.binding_capture.origin
    await fixture.connection.execute(
        f"UPDATE {control}.registry_revision_control SET draft_revision=2,approved_revision=2 WHERE id=1"
    )
    await fixture.connection.execute(
        f"INSERT INTO {control}.registry_approved_record"
        "(approved_revision,record_kind,record_key,record_revision,custom_revision,record_json) "
        "VALUES(2,'network_binding','binding-generic',1,1,$1::jsonb)",
        json.dumps(
            {
                "archived": False,
                "source_system": "fhir",
                "source_id": binding_origin.source_id,
                "dataset_schema": binding_origin.schema_name,
                "dataset_id": binding_origin.dataset_id,
                "producer_id": RETAINED_FHIR_PRODUCER,
                "edition_id": captures.binding_capture.capture_id,
            }
        ),
    )


async def test_retire_network_generations_manages_native_provider_and_fhir_capture_schemas(compact_publication_db):
    """Retire unreferenced capture schemas while protecting bindings, standing grants, and nested catalog refs."""
    fixture = compact_publication_db
    created_schemas = []
    try:
        captures = await _setup_capture_fixtures(fixture, created_schemas)
        first = await _generation(fixture, 0)
        current = await _generation(fixture, first.generation_id, networks=(88, 42))
        retired_catalog = await _catalog(fixture, first, "a" * 64)
        current_catalog = await _catalog(fixture, current, "b" * 64)
        control = f'"{fixture.control_schema}"'
        await fixture.connection.execute(
            f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64
        )
        await _pin_typed_recipes(
            fixture.connection,
            control,
            first.candidate_id,
            (
                captures.shared_native,
                captures.stale_native,
                captures.reusable_native,
                captures.shared_capture_recipe,
                captures.stale_capture_recipe,
                captures.reusable_capture_recipe,
                captures.stale_hash_recipe,
                captures.binding_recipe,
                captures.grant_recipe,
                captures.successor_recipe,
            ),
        )
        await _pin_typed_recipes(
            fixture.connection, control, current.candidate_id, (captures.shared_native, captures.shared_capture_recipe)
        )
        await _seed_capture_catalog_and_binding(fixture, control, current_catalog, captures)
        standing_grant = FHIRCatalogStandingGrant(
            grant_id="standing-capture-protection",
            version=1,
            control_schema=fixture.control_schema,
            source_profiles=(),
            retained_sources=(captures.grant_recipe,),
        )
        async with fixture.connection.transaction(isolation="read_committed"):
            with pytest.raises(NetworkCompactRetentionError, match="artifact_referenced"):
                await require_network_compact_artifacts_unreferenced(
                    fixture.connection,
                    [CompactAddressRelation(captures.shared_native.source_pin.capture["schema_name"], "provider_fact")],
                    control_schema=fixture.control_schema,
                )
        await _assert_capture_retirement(fixture, captures, first, current, retired_catalog, standing_grant)
    finally:
        for schema in created_schemas:
            await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_retire_superseded_network_generations_keeps_recent_window(compact_publication_db):
    """Automated keep-K retirement retains the newest K generations and retires older ones."""
    fixture = compact_publication_db
    g1 = await _generation(fixture, 0, networks=(42, 88))
    g2 = await _generation(fixture, g1.generation_id, networks=(88, 42))
    g3 = await _generation(fixture, g2.generation_id, networks=(42, 88))
    g4 = await _generation(fixture, g3.generation_id, networks=(88, 42))
    control = f'"{fixture.control_schema}"'

    head, retirable = await select_retirable_network_generations(
        fixture.connection, keep_recent=2, control_schema=fixture.control_schema
    )
    assert head == g4.generation_id
    assert retirable == [g1.generation_id, g2.generation_id]

    listed = await retire_superseded_network_generations(
        fixture.connection, keep_recent=2, control_schema=fixture.control_schema, execute=False
    )
    assert listed["state"] == "listed"
    assert listed["generation_ids"] == [g1.generation_id, g2.generation_id]

    retired = await retire_superseded_network_generations(
        fixture.connection, keep_recent=2, control_schema=fixture.control_schema, execute=True
    )
    assert retired["state"] == "retired"
    assert retired["generation_ids"] == [g1.generation_id, g2.generation_id]
    remaining = await fixture.connection.fetchval(
        f"SELECT array_agg(generation_id ORDER BY generation_id) FROM {control}.network_serving_manifest"
    )
    assert remaining == [g3.generation_id, g4.generation_id]

    noop = await retire_superseded_network_generations(
        fixture.connection, keep_recent=2, control_schema=fixture.control_schema, execute=True
    )
    assert noop["state"] == "noop" and noop["generation_ids"] == []


async def test_candidate_tables_disable_autovacuum_and_vacuum_freeze_handoff(compact_publication_db):
    """Immutable candidate tables disable autovacuum and support pre-freeze VACUUM (FREEZE, ANALYZE)."""
    fixture = compact_publication_db
    first, composition_source = await _composed_generation(fixture, 0)
    reloption_rows = await fixture.connection.fetch(
        """SELECT n.nspname,c.relname,c.reloptions FROM pg_class c
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE (n.nspname=$1 AND c.relname='network_membership')
           OR (n.nspname=$2 AND c.relname IN ('entity_address_unified','provider_location_binding'))
        ORDER BY n.nspname,c.relname""",
        first.schema_name,
        composition_source.schema_name,
    )
    assert len(reloption_rows) == 3
    for reloption_row in reloption_rows:
        assert reloption_row["reloptions"] is not None and "autovacuum_enabled=false" in reloption_row["reloptions"]

    scratch_schema = "freeze_vacuum_test_" + uuid4().hex
    await fixture.connection.execute(f'CREATE SCHEMA "{scratch_schema}"')
    try:
        await fixture.connection.execute(
            f'CREATE TABLE "{scratch_schema}".sample_rows(id integer PRIMARY KEY) WITH (autovacuum_enabled = false)'
        )
        await fixture.connection.execute(f'INSERT INTO "{scratch_schema}".sample_rows VALUES (1),(2),(3)')
        handoff_by_field = {"tables": [{"schema": scratch_schema, "name": "sample_rows"}]}
        async with fixture.connection.transaction():
            assert await vacuum_freeze_handoff_tables(fixture.connection, handoff_by_field) == ()
        frozen_targets = await vacuum_freeze_handoff_tables(fixture.connection, handoff_by_field)
        assert frozen_targets == ((scratch_schema, "sample_rows"),)
        vacuum_state = await fixture.connection.fetchrow(
            "SELECT reltuples = 3 AS has_stats, relallvisible >= 1 AS is_visible_frozen "
            "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname=$1 AND c.relname='sample_rows'",
            scratch_schema,
        )
        assert vacuum_state["has_stats"] is True and vacuum_state["is_visible_frozen"] is True
    finally:
        await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{scratch_schema}" CASCADE')


async def _assert_mixed_gen_rr_defers_retirement(fixture, control, first, current):
    """A mixed-generation pre-withdrawal REPEATABLE READ snapshot must defer retirement."""
    async with _reader(fixture) as (session_mixed, rr_mixed_reader):
        current_pin = await resolve_network_serving_manifest(
            rr_mixed_reader, api_read=True, control_schema=fixture.control_schema
        )
        assert current_pin == current and await _scoped_rows(session_mixed, current_pin, (42,))
        legacy_first = await _legacy_pin_row(rr_mixed_reader, control, first.generation_id)
        assert legacy_first is not None and legacy_first["schema_name"] == first.schema_name
        with pytest.raises(NetworkGenerationRetirementError, match="pin_or_writer_active"):
            await retire_network_generations(
                fixture.connection,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
        assert await _scoped_rows(session_mixed, first, (42,))


async def test_repeatable_read_historical_pin_after_retirement_returns_unavailable(compact_publication_db, monkeypatch):
    """Pre-withdrawal REPEATABLE READ snapshots defer retirement; upgraded stale snapshots still reject retired pins."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    await _readable_catalog(fixture, first, "a" * 64)
    await _readable_catalog(fixture, current, "b" * 64)
    control = f'"{fixture.control_schema}"'
    await fixture.connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)
    monkeypatch.setattr(catalog_read, "_validated_snapshot", AsyncMock())

    # An unpinned pre-withdrawal REPEATABLE READ snapshot defers retirement and preserves generation visibility.
    async with _reader(fixture) as (_session_pending, rr_pending_reader):
        await rr_pending_reader.fetchval("SELECT 1")
        with pytest.raises(NetworkGenerationRetirementError, match="pin_or_writer_active"):
            await retire_network_generations(
                fixture.connection,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
        assert await fixture.connection.fetchval(
            f"SELECT eligible FROM {control}.network_serving_manifest WHERE generation_id=$1", first.generation_id
        )

    await _assert_mixed_gen_rr_defers_retirement(fixture, control, first, current)

    # Once pre-withdrawal snapshots finish, retirement completes and post-retirement pins reject cleanly.
    retired = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        execute=True,
    )
    assert retired["state"] == "retired"
    async with _reader(fixture) as (_session_post, rr_post_reader):
        with pytest.raises(NetworkServingReadUnavailable):
            await resolve_network_serving_manifest(
                rr_post_reader,
                generation_id=first.generation_id,
                api_read=True,
                control_schema=fixture.control_schema,
            )
        with pytest.raises(NetworkServingReadUnavailable):
            await read_published_api_pin(rr_post_reader, first.generation_id, fixture.control_schema)
        with pytest.raises(RegistryNetworkCatalogError, match="source_changed"):
            await catalog_read._metadata_pin(
                rr_post_reader, SimpleNamespace(metadata_generation="a" * 64, generation_id=None), control
            )


async def _legacy_pin_row(reader, control, generation_id):
    return await reader.fetchrow(
        f"SELECT m.generation_id,c.schema_name FROM {control}.network_serving_manifest m "
        f"JOIN {control}.network_membership_candidate c USING(candidate_id) "
        "WHERE m.generation_id=$1 AND m.eligible AND c.state='published'",
        generation_id,
    )


async def _assert_pre_withdraw_race_defers(fixture, control, first, current, monkeypatch):
    phase1_paused, phase1_resume = asyncio.Event(), asyncio.Event()
    original_withdraw = retirement._withdraw_retiring_visibility

    async def paused_withdraw(*args):
        withdrawn = await original_withdraw(*args)
        phase1_paused.set()
        await phase1_resume.wait()
        return withdrawn

    monkeypatch.setattr(retirement, "_withdraw_retiring_visibility", paused_withdraw)
    retire_conn = await asyncpg.connect(_test_dsn())
    try:
        retire_task = asyncio.create_task(
            retire_network_generations(
                retire_conn,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
        )
        await asyncio.wait_for(phase1_paused.wait(), timeout=10)
        async with _reader(fixture) as (session, legacy_reader):
            manifest_row = await asyncio.wait_for(
                _legacy_pin_row(legacy_reader, control, first.generation_id), timeout=5
            )
            assert manifest_row is not None and manifest_row["schema_name"] == first.schema_name
            phase1_resume.set()
            with pytest.raises(NetworkGenerationRetirementError, match="pin_or_writer_active"):
                await asyncio.wait_for(retire_task, timeout=15)
            assert await asyncio.wait_for(_scoped_rows(session, first, (42,)), timeout=5)
    finally:
        phase1_resume.set()
        monkeypatch.setattr(retirement, "_withdraw_retiring_visibility", original_withdraw)
        await retire_conn.close()


async def _assert_post_withdraw_race_hides(fixture, control, first, current, monkeypatch):
    phase2_paused, phase2_resume = asyncio.Event(), asyncio.Event()
    original_retire = retirement._retire

    async def paused_retire(*args):
        await original_retire(*args)
        phase2_paused.set()
        await phase2_resume.wait()

    monkeypatch.setattr(retirement, "_retire", paused_retire)
    retire_conn = await asyncpg.connect(_test_dsn())
    try:
        retire_task = asyncio.create_task(
            retire_network_generations(
                retire_conn,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
        )
        await asyncio.wait_for(phase2_paused.wait(), timeout=10)
        async with _reader(fixture) as (session, legacy_reader):
            assert (
                await asyncio.wait_for(_legacy_pin_row(legacy_reader, control, first.generation_id), timeout=5) is None
            )
            current_pin = await asyncio.wait_for(
                resolve_network_serving_manifest(legacy_reader, api_read=True, control_schema=fixture.control_schema),
                timeout=5,
            )
            assert current_pin == current and await asyncio.wait_for(
                _scoped_rows(session, current_pin, (42,)), timeout=5
            )
        phase2_resume.set()
        retired = await asyncio.wait_for(retire_task, timeout=15)
        assert retired["state"] == "retired"
    finally:
        phase2_resume.set()
        await retire_conn.close()


async def test_previous_version_rolling_upgrade_races_never_drop_pinned_generation(compact_publication_db, monkeypatch):
    """Previous-version readers arriving before Phase 1 commit defer drop; those arriving after see zero rows."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    control = f'"{fixture.control_schema}"'
    await _assert_pre_withdraw_race_defers(fixture, control, first, current, monkeypatch)
    await _assert_post_withdraw_race_hides(fixture, control, first, current, monkeypatch)


async def _create_semantic_fhir_capture(
    connection, suffix, *, dataset_id, dataset_sha256, row_ids, created_schemas=None
):
    base = retained_fhir_capture_fixture()
    origin = replace(
        base.origin,
        source_id="semantic-fhir-" + suffix,
        dataset_id=dataset_id,
        dataset_sha256=dataset_sha256,
        original_admission_refusal=None,
        admission_profile=SEMANTIC_PROFILE,
        admission_metadata_sha256="9" * 64,
        semantic_projection_as_of="2026-10-01",
        descriptor_counts=base.origin.resource_counts,
    )
    capture_id = str(uuid4())
    schema = "registry_fhir_capture_" + UUID(capture_id).hex
    capture = replace(
        base,
        origin=origin,
        capture_id=capture_id,
        schema_name=schema,
        tables={name: {"schema": schema, "name": name} for name in RETAINED_TABLES},
    )
    capture = replace(capture, capture_sha256=capture_digest(capture))
    await connection.execute(f'CREATE SCHEMA "{schema}"')
    if created_schemas is not None:
        created_schemas.append(schema)
    for table_name in RETAINED_TABLES:
        await connection.execute(f'CREATE TABLE "{schema}"."{table_name}"(id integer PRIMARY KEY)')
    for row_id in row_ids:
        await connection.execute(f'INSERT INTO "{schema}".provider_directory_dataset_resource VALUES($1)', row_id)
    comment = ("retained-normalized-fhir-v1:" + canonical(capture.as_dict())).replace("'", "''")
    await connection.execute(f"COMMENT ON SCHEMA \"{schema}\" IS '{comment}'")
    pin = PinnedFHIRMembershipSource(
        schema_name=origin.schema_name,
        source_id=origin.source_id,
        endpoint_id=origin.endpoint_id,
        dataset_id=origin.dataset_id,
        dataset_sha256=origin.dataset_sha256,
        release_id=capture.release_id,
        resource_relation=origin.resource_relation,
        alias_scope="alias-semantic-" + suffix,
        as_of="2026-10-01",
        retained_capture=capture,
    )
    return pin, capture


async def _build_successor_standing_grant(fixture, created_schemas):
    orig_pin, orig_capture = await _create_semantic_fhir_capture(
        fixture.connection,
        "pair",
        dataset_id="ds-orig",
        dataset_sha256="3" * 64,
        row_ids=(1, 2),
        created_schemas=created_schemas,
    )
    succ_pin, succ_capture = await _create_semantic_fhir_capture(
        fixture.connection,
        "pair",
        dataset_id="ds-succ",
        dataset_sha256="4" * 64,
        row_ids=(10, 20, 30, 40),
        created_schemas=created_schemas,
    )
    stale_recipe, stale_capture = await _create_fhir_capture_fixture(
        fixture.connection, "grant-stale", created_schemas=created_schemas
    )
    paired_pin = with_fhir_successor(orig_pin, succ_pin)
    coordinates = RegistryNetworkSourceCoordinates(
        "fhir",
        orig_pin.source_id,
        orig_pin.schema_name,
        orig_pin.dataset_id,
        RETAINED_FHIR_PRODUCER,
        orig_pin.dataset_id,
    )
    paired_recipe = RegistrySourceMembershipRecipe(paired_pin, coordinates)
    standing_grant = FHIRCatalogStandingGrant(
        grant_id="standing-successor-grant",
        version=1,
        control_schema=fixture.control_schema,
        source_profiles=(),
        retained_sources=(paired_recipe,),
    )
    return SimpleNamespace(
        orig_capture=orig_capture,
        succ_capture=succ_capture,
        stale_recipe=stale_recipe,
        stale_capture=stale_capture,
        paired_recipe=paired_recipe,
        standing_grant=standing_grant,
    )


async def test_standing_grant_with_nested_successor_replays_after_retirement(compact_publication_db):
    """A validated standing grant naming both original and physical successor captures replays after retirement."""
    fixture = compact_publication_db
    created_schemas = []
    try:
        setup = await _build_successor_standing_grant(fixture, created_schemas)
        first = await _generation(fixture, 0)
        current = await _generation(fixture, first.generation_id, networks=(88, 42))
        control = f'"{fixture.control_schema}"'
        await _pin_typed_recipes(
            fixture.connection, control, first.candidate_id, (setup.paired_recipe, setup.stale_recipe)
        )
        retired = await retire_network_generations(
            fixture.connection,
            generation_ids=[first.generation_id],
            expected_head=current.generation_id,
            control_schema=fixture.control_schema,
            standing_grants=(setup.standing_grant,),
            execute=True,
        )
        assert retired["state"] == "retired"
        assert retired["fhir_capture_schemas"] == [setup.stale_capture.schema_name]
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", setup.stale_capture.schema_name)
        assert await fixture.connection.fetchval(
            "SELECT to_regnamespace($1) IS NOT NULL", setup.orig_capture.schema_name
        )
        assert await fixture.connection.fetchval(
            "SELECT to_regnamespace($1) IS NOT NULL", setup.succ_capture.schema_name
        )
        replayed_grant = parse_fhir_catalog_standing_grant(setup.standing_grant.document())
        replayed_recipe = decode_registry_source_recipes(
            canonical_registry_source_recipes(replayed_grant.retained_sources)
        )[0]
        replayed_target = replayed_recipe.source_pin.read_resource_relation
        assert replayed_target["schema"] == setup.succ_capture.schema_name
        after_entries = await fixture.connection.fetch(
            f'SELECT id FROM "{replayed_target["schema"]}"."{replayed_target["name"]}" ORDER BY id'
        )
        assert [entry["id"] for entry in after_entries] == [10, 20, 30, 40]
    finally:
        for schema in created_schemas:
            await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


async def test_vacuum_freeze_bounds_lock_wait_when_session_timeouts_are_zero(compact_publication_db, monkeypatch):
    """Optional pre-freeze VACUUM bounds its own lock wait even when lock_timeout and statement_timeout are 0."""
    fixture = compact_publication_db
    scratch_schema = "freeze_retry_test_" + uuid4().hex
    blocker = None
    vacuum_conn = None
    try:
        await fixture.connection.execute(f'CREATE SCHEMA "{scratch_schema}"')
        blocker = await asyncpg.connect(_test_dsn())
        vacuum_conn = await asyncpg.connect(_test_dsn())
        await fixture.connection.execute(
            f'CREATE TABLE "{scratch_schema}".sample_rows(id integer PRIMARY KEY) WITH (autovacuum_enabled = false)'
        )
        await fixture.connection.execute(f'INSERT INTO "{scratch_schema}".sample_rows VALUES (1),(2)')
        await vacuum_conn.execute("SET lock_timeout = '0'")
        await vacuum_conn.execute("SET statement_timeout = '0'")
        handoff_by_field = {"tables": [{"schema": scratch_schema, "name": "sample_rows"}]}
        monkeypatch.setattr(import_runtime, "VACUUM_LOCK_TIMEOUT_MS", 100)

        async with blocker.transaction():
            await blocker.execute(f'LOCK TABLE "{scratch_schema}".sample_rows IN SHARE UPDATE EXCLUSIVE MODE')
            started = time.monotonic()
            deferred = await asyncio.wait_for(vacuum_freeze_handoff_tables(vacuum_conn, handoff_by_field), timeout=5)
            elapsed = time.monotonic() - started
            assert deferred == ()
            assert elapsed < 1.5
        assert await vacuum_conn.fetchval("SELECT current_setting('lock_timeout')") == "0"
        assert await vacuum_conn.fetchval("SELECT 1") == 1

        frozen_targets = await vacuum_freeze_handoff_tables(vacuum_conn, handoff_by_field)
        assert frozen_targets == ((scratch_schema, "sample_rows"),)
        assert await vacuum_conn.fetchval("SELECT current_setting('lock_timeout')") == "0"
    finally:
        if vacuum_conn is not None:
            await vacuum_conn.close()
        if blocker is not None:
            await blocker.close()
        await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{scratch_schema}" CASCADE')


async def _interrupt_after_phase1(fixture, first, current, monkeypatch):
    original_finalize = retirement._finalize_withdrawn_retirement

    async def disconnect_before_phase2(connection, _plan, _withdrawn):
        await connection.close()
        raise asyncpg.ConnectionDoesNotExistError("simulated_disconnect")

    monkeypatch.setattr(retirement, "_finalize_withdrawn_retirement", disconnect_before_phase2)
    dropped_conn = await asyncpg.connect(_test_dsn())
    try:
        with pytest.raises(asyncpg.ConnectionDoesNotExistError):
            await retire_network_generations(
                dropped_conn,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
    finally:
        monkeypatch.setattr(retirement, "_finalize_withdrawn_retirement", original_finalize)
        if not dropped_conn.is_closed():
            await dropped_conn.close()


async def test_interrupted_phase1_withdrawal_resumes_and_preserves_unpublished_draft(
    compact_publication_db, monkeypatch
):
    """Retry after Phase 1 disconnect drops only withdrawn published catalogs and preserves unpublished drafts."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    retired_catalog = await _readable_catalog(fixture, first, "a" * 64)
    draft_catalog = await _readable_catalog(fixture, first, "c" * 64)
    await _readable_catalog(fixture, current, "b" * 64)
    control = f'"{fixture.control_schema}"'
    await fixture.connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)
    await fixture.connection.execute(
        f"UPDATE {control}.registry_fhir_catalog_snapshot SET published_at=NULL WHERE metadata_generation=$1", "c" * 64
    )

    listed = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        execute=False,
    )
    assert listed["catalog_schemas"] == [retired_catalog]

    await _interrupt_after_phase1(fixture, first, current, monkeypatch)
    resumed = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        execute=True,
    )
    assert resumed["state"] == "retired"
    assert resumed["catalog_schemas"] == [retired_catalog]
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", retired_catalog)
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NOT NULL", draft_catalog)
    assert await fixture.connection.fetchval(
        f"SELECT EXISTS(SELECT 1 FROM {control}.registry_fhir_catalog_snapshot WHERE metadata_generation=$1)",
        "c" * 64,
    )

    control_missing = asyncpg.UndefinedTableError('relation "mrf.network_membership_candidate" does not exist')
    snapshot_missing = asyncpg.UndefinedTableError(
        'relation "network_candidate_0123456789abcdef0123456789abcdef.network_membership" does not exist'
    )
    assert _is_retired_snapshot_error(control_missing) is False
    assert _is_retired_snapshot_error(snapshot_missing) is True


async def _freeze_schema_for_owner(connection, schema_name, owner_role, retention_role):
    """Transfer schema and table ownership to owner_role and revoke all table privileges like production freeze."""
    await connection.execute(f'ALTER SCHEMA "{schema_name}" OWNER TO "{owner_role}"')
    table_entries = await connection.fetch(
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind IN ('r','p')",
        schema_name,
    )
    for table_entry in table_entries:
        rel = f'"{schema_name}"."{table_entry["relname"]}"'
        await connection.execute(f'ALTER TABLE {rel} OWNER TO "{owner_role}"')
        await connection.execute(f'REVOKE ALL ON TABLE {rel} FROM PUBLIC, "{owner_role}", "{retention_role}"')


async def _grant_retention_role_privileges(connection, control_schema, retention_role, owner_role, current_catalog):
    """Mirror production catalog-retention-role.sql and storage-retention-role.sql least-privilege grants."""
    control = f'"{control_schema}"'
    await connection.execute(f'GRANT pg_read_all_stats, "{owner_role}" TO "{retention_role}"')
    await connection.execute(f'GRANT USAGE ON SCHEMA {control}, hp_snapshot_retention TO "{retention_role}"')
    await connection.execute(
        f"GRANT SELECT, UPDATE, DELETE ON {control}.network_serving_manifest, "
        f"{control}.network_membership_candidate, {control}.network_membership_batch, "
        f'{control}.network_candidate_custody TO "{retention_role}"'
    )
    await connection.execute(
        f"GRANT SELECT, DELETE, UPDATE (published_at, accounting_json) "
        f'ON {control}.registry_fhir_catalog_snapshot TO "{retention_role}"'
    )
    await connection.execute(
        f"GRANT SELECT, UPDATE ON {control}.network_serving_control, {control}.registry_publication_request, "
        f"{control}.registry_revision_control, {control}.registry_site_binding, "
        f"{control}.registry_approved_record, {control}.registry_network_binding, "
        f'{control}.registry_ptg_office_hold, {control}.registry_ptg_office_approval TO "{retention_role}"'
    )
    await connection.execute(
        "GRANT SELECT, DELETE ON hp_snapshot_retention.preparation, "
        f'hp_snapshot_retention.preparation_claim, hp_snapshot_retention.preparation_relation TO "{retention_role}"'
    )
    await connection.execute(f'GRANT SELECT, UPDATE ON hp_snapshot_retention.relation TO "{retention_role}"')
    await connection.execute(f'GRANT USAGE ON SCHEMA "{current_catalog}" TO "{retention_role}"')
    await connection.execute(f'GRANT SELECT ON "{current_catalog}".registry_fhir_catalog_source TO "{retention_role}"')


async def test_non_superuser_retention_role_drops_frozen_generation_and_catalog(compact_publication_db):
    """Non-superuser storage owner drops frozen read-only generations without requiring table UPDATE privileges."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    retired_catalog = await _readable_catalog(fixture, first, "a" * 64)
    current_catalog = await _readable_catalog(fixture, current, "b" * 64)
    control = f'"{fixture.control_schema}"'
    await fixture.connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)

    owner_role = "ret_owner_" + uuid4().hex[:16]
    retention_role = "ret_login_" + uuid4().hex[:16]
    retention_password = "pw_" + uuid4().hex
    retention_conn = None
    try:
        await fixture.connection.execute(f'CREATE ROLE "{owner_role}" NOLOGIN')
        await fixture.connection.execute(f"CREATE ROLE \"{retention_role}\" LOGIN PASSWORD '{retention_password}'")
        await _grant_retention_role_privileges(
            fixture.connection, fixture.control_schema, retention_role, owner_role, current_catalog
        )
        await _freeze_schema_for_owner(fixture.connection, first.schema_name, owner_role, retention_role)
        await _freeze_schema_for_owner(fixture.connection, retired_catalog, owner_role, retention_role)

        retention_dsn = fixture.address.reader_url.set(
            drivername="postgresql", username=retention_role, password=retention_password
        ).render_as_string(hide_password=False)
        retention_conn = await asyncpg.connect(retention_dsn)
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            async with retention_conn.transaction():
                await retention_conn.execute(
                    f'LOCK TABLE ONLY "{retired_catalog}".registry_fhir_catalog_source IN ACCESS EXCLUSIVE MODE NOWAIT'
                )

        retired = await retire_network_generations(
            retention_conn,
            generation_ids=[first.generation_id],
            expected_head=current.generation_id,
            control_schema=fixture.control_schema,
            execute=True,
        )
        assert retired["state"] == "retired"
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", first.schema_name)
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", retired_catalog)
    finally:
        if retention_conn is not None and not retention_conn.is_closed():
            await retention_conn.close()
        for role_name in (retention_role, owner_role):
            await fixture.connection.execute(f'DROP OWNED BY "{role_name}"')
            await fixture.connection.execute(f'DROP ROLE IF EXISTS "{role_name}"')


async def test_unrelated_writer_and_post_withdraw_reader_allow_retirement(compact_publication_db, monkeypatch):
    """Unrelated writers pinning RecentGlobalXmin and post-withdrawal readers never block retirement."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    control = f'"{fixture.control_schema}"'
    scratch_schema = "unrelated_writer_" + uuid4().hex[:16]
    writer_conn = None
    mixed_conn = None
    try:
        await fixture.connection.execute(f'CREATE SCHEMA "{scratch_schema}"')
        await fixture.connection.execute(f'CREATE TABLE "{scratch_schema}".stage_rows(id integer)')

        # A pre-withdrawal session touching both control_schema and an unrelated table must still defer retirement.
        mixed_conn = await asyncpg.connect(_test_dsn())
        async with mixed_conn.transaction(isolation="repeatable_read"):
            await mixed_conn.fetchval(f"SELECT count(*) FROM {control}.network_serving_manifest")
            await mixed_conn.execute(f'INSERT INTO "{scratch_schema}".stage_rows VALUES (1)')
            with pytest.raises(NetworkGenerationRetirementError, match="pin_or_writer_active"):
                await retire_network_generations(
                    fixture.connection,
                    generation_ids=[first.generation_id],
                    expected_head=current.generation_id,
                    control_schema=fixture.control_schema,
                    execute=True,
                )

        # An unrelated writer holding an active XID pins RecentGlobalXmin for new readers, yet retirement succeeds.
        writer_conn = await asyncpg.connect(_test_dsn())
        original_finalize = retirement._finalize_withdrawn_retirement

        async def finalize_with_post_withdraw_reader(connection, plan, withdrawn):
            async with _reader(fixture) as (_session, post_reader):
                await post_reader.fetchval("SELECT 1")
                return await original_finalize(connection, plan, withdrawn)

        monkeypatch.setattr(retirement, "_finalize_withdrawn_retirement", finalize_with_post_withdraw_reader)
        async with writer_conn.transaction():
            await writer_conn.execute(f'LOCK TABLE "{scratch_schema}".stage_rows IN ACCESS EXCLUSIVE MODE')
            await writer_conn.execute(f'INSERT INTO "{scratch_schema}".stage_rows VALUES (2)')
            retired = await retire_network_generations(
                fixture.connection,
                generation_ids=[first.generation_id],
                expected_head=current.generation_id,
                control_schema=fixture.control_schema,
                execute=True,
            )
        assert retired["state"] == "retired"
        assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", first.schema_name)
    finally:
        if mixed_conn is not None and not mixed_conn.is_closed():
            await mixed_conn.close()
        if writer_conn is not None and not writer_conn.is_closed():
            await writer_conn.close()
        await fixture.connection.execute(f'DROP SCHEMA IF EXISTS "{scratch_schema}" CASCADE')


async def test_bounded_drain_timeout_waits_for_short_pre_withdrawal_reader(compact_publication_db):
    """A bounded drain wait lets short pre-withdrawal readers finish naturally before Phase 2 drop."""
    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    reader_started = asyncio.Event()

    async def short_pre_withdrawal_reader():
        async with _reader(fixture) as (_session, pre_reader):
            await pre_reader.fetchval("SELECT 1")
            reader_started.set()
            await asyncio.sleep(0.25)

    reader_task = asyncio.create_task(short_pre_withdrawal_reader())
    await asyncio.wait_for(reader_started.wait(), timeout=5)
    retired = await retire_network_generations(
        fixture.connection,
        generation_ids=[first.generation_id],
        expected_head=current.generation_id,
        control_schema=fixture.control_schema,
        execute=True,
        drain_timeout_seconds=5.0,
    )
    await asyncio.wait_for(reader_task, timeout=5)
    assert retired["state"] == "retired"
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1) IS NULL", first.schema_name)


async def _enqueue_and_claim_reactivation(fixture, actor, target_gen, expected_gen, key):
    from process.registry_publication_queue import (
        RegistryReactivationCommand,
        claim_registry_publication_request,
        enqueue_registry_reactivation,
    )

    async with fixture.connection.transaction():
        receipt = await enqueue_registry_reactivation(
            fixture.connection,
            RegistryReactivationCommand(target_gen, expected_gen, 0, "fixture", key),
            actor,
            session_token_sha256="a" * 64,
            control_schema=fixture.control_schema,
        )
        claimed = await claim_registry_publication_request(
            fixture.connection, operation_family="publication", control_schema=fixture.control_schema
        )
    assert claimed is not None and str(claimed["request_id"]) == receipt["request_id"]
    return receipt["request_id"]


async def test_sweep_expired_publication_requests_unblocks_retirement(compact_publication_db):
    """Expired superseded running requests are rejected cleanly while fresh or current-head leases stay intact."""
    from process.registry_publication_queue import read_registry_publication_request
    from process.registry_record_store import RegistryActor

    fixture = compact_publication_db
    first = await _generation(fixture, 0)
    control = f'"{fixture.control_schema}"'
    actor = RegistryActor("platform_admin", uuid4(), "system")

    stale_superseded = await _enqueue_and_claim_reactivation(
        fixture, actor, first.generation_id, first.generation_id, "stale-old"
    )
    fresh_expired = await _enqueue_and_claim_reactivation(
        fixture, actor, first.generation_id, first.generation_id, "fresh-old"
    )
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    stale_rollback = await _enqueue_and_claim_reactivation(
        fixture, actor, first.generation_id, current.generation_id, "stale-head"
    )
    for request_id, expired_hours in ((stale_superseded, 72), (fresh_expired, 1), (stale_rollback, 72)):
        await fixture.connection.execute(
            f"UPDATE {control}.registry_publication_request "
            "SET lease_expires_at = clock_timestamp() - $2::interval WHERE request_id = $1",
            UUID(request_id),
            timedelta(hours=expired_hours),
        )

    listed = await retention_sweep._sweep_expired_publication_requests(
        fixture.connection, fixture.control_schema, timedelta(hours=48), should_execute=False
    )
    assert listed == {"state": "listed", "request_ids": [stale_superseded]}

    retired = await retention_sweep._sweep_expired_publication_requests(
        fixture.connection, fixture.control_schema, timedelta(hours=48), should_execute=True
    )
    assert retired == {"state": "retired", "request_ids": [stale_superseded], "rejected_candidate_schemas": []}

    status = await read_registry_publication_request(
        fixture.connection, UUID(stale_superseded), control_schema=fixture.control_schema
    )
    assert status["state"] == "rejected"
    assert status["result"] == {"error": {"code": "registry_publication_rejected"}}
    for preserved_id in (fresh_expired, stale_rollback):
        state = await fixture.connection.fetchval(
            f"SELECT state FROM {control}.registry_publication_request WHERE request_id=$1", UUID(preserved_id)
        )
        assert state == "running"

    await fixture.connection.execute(
        f"DELETE FROM {control}.registry_publication_request WHERE request_id = ANY($1::uuid[])",
        [UUID(fresh_expired), UUID(stale_rollback)],
    )
    gen_report = await retire_superseded_network_generations(
        fixture.connection, keep_recent=1, control_schema=fixture.control_schema, execute=True
    )
    assert gen_report["state"] == "retired" and gen_report["generation_ids"] == [first.generation_id]


async def _draft_catalog(fixture, manifest, generation, predecessor):
    """Leave one prepared catalog that was built to follow ``predecessor`` and never published."""
    schema = await _catalog(fixture, manifest, generation, published=False)
    await fixture.connection.execute(
        f'UPDATE "{fixture.control_schema}".registry_fhir_catalog_snapshot SET custody_json='
        "jsonb_build_object('preparation',jsonb_build_object('previous_metadata_generation',$2::text)) "
        "WHERE schema_name=$1",
        schema,
        predecessor,
    )
    await fixture.connection.execute(
        "INSERT INTO hp_snapshot_retention.preparation(preparation_id,node_id,importer_id,dataset_key,run_id,"
        "generation_id,publication_fence,admission_sha256,admission) "
        "VALUES($1,$2,'catalog','catalog',$3,$4,$5,$6,'{}')",
        UUID(schema.removeprefix("fhir_catalog_")),
        fixture.control_schema,
        schema,
        uuid4(),
        uuid4(),
        "d" * 64,
    )
    return schema


async def test_sweep_retires_generation_held_by_superseded_work(compact_publication_db):
    """A dead publication and its catalog stop holding a replaced generation after an hour, not two days."""
    from process.registry_record_store import RegistryActor

    fixture = compact_publication_db
    connection, control = fixture.connection, f'"{fixture.control_schema}"'
    first = await _generation(fixture, 0)
    first_catalog = await _catalog(fixture, first, "a" * 64)
    request_id = await _enqueue_and_claim_reactivation(
        fixture, RegistryActor("platform_admin", uuid4(), "system"), first.generation_id, first.generation_id, "dead"
    )
    current = await _generation(fixture, first.generation_id, networks=(88, 42))
    current_catalog = await _catalog(fixture, current, "b" * 64)
    await connection.execute(f"UPDATE {control}.network_serving_control SET metadata_generation=$1", "b" * 64)
    replaced_draft = await _draft_catalog(fixture, first, "c" * 64, "a" * 64)
    current_draft = await _draft_catalog(fixture, current, "e" * 64, "b" * 64)

    async def sweep_after(age):
        await connection.execute(
            f"UPDATE {control}.registry_publication_request SET lease_expires_at=clock_timestamp()-$1::interval", age
        )
        await connection.execute(
            "UPDATE hp_snapshot_retention.preparation SET updated_at=clock_timestamp()-$1::interval "
            "WHERE node_id=$2 AND importer_id='catalog'",
            age,
            fixture.control_schema,
        )
        report = await retention_sweep.run_storage_retention_sweep(
            connection, control_schema=fixture.control_schema, keep_recent=1, drain_seconds=0, should_execute=True
        )
        return report["steps"]

    early = await sweep_after(timedelta(minutes=30))
    assert early["expired_publication_requests"]["request_ids"] == []
    assert early["unpublished_fhir_catalogs"]["schemas"] == []
    assert early["network_generations"]["state"] == "deferred"

    late = await sweep_after(timedelta(hours=2))
    assert late["expired_publication_requests"]["request_ids"] == [request_id]
    assert late["unpublished_fhir_catalogs"]["schemas"] == [replaced_draft]
    assert late["network_generations"]["generation_ids"] == [first.generation_id]
    remaining = await connection.fetch(
        "SELECT nspname FROM pg_namespace WHERE nspname=ANY($1::text[])",
        [first.schema_name, first_catalog, replaced_draft, current.schema_name, current_catalog, current_draft],
    )
    assert {entry["nspname"] for entry in remaining} == {current.schema_name, current_catalog, current_draft}
