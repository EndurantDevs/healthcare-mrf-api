# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""A long ordinary import keeps one policy date while every Source head stays freshly observed."""

import json
import os
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncpg
import pytest

from process import registry_fhir_catalog_sync as sync
from process import registry_imported_catalog_preparation as catalog
from process import registry_imported_effective_date as periods
from process import registry_imported_source_inventory as inventory
from process import registry_imported_source_preparation as preparation
from process.network_fhir_source_witness_contract import OBSERVED_LEGACY_PROFILE, canonical, digest
from process.network_fhir_typed_capture import COMPONENT, validate_typed_capture
from tests.test_registry_fhir_catalog_grant import snapshot, standing_grant
from tests.test_registry_imported_source_inventory import inventory_case as inventory_case
from tests.test_registry_imported_source_inventory import observe
from tests.test_registry_imported_source_preparation import prepare, refresh_receipt
from tests.test_registry_imported_source_preparation import prepared_case as prepared_case


@pytest.fixture
def midnight_clock(monkeypatch):
    class Clock(datetime):
        current = datetime(2026, 11, 17, 23, 59, tzinfo=timezone.utc)

        @classmethod
        def now(cls, tz=None):
            return cls.current

    monkeypatch.setattr(inventory, "datetime", Clock)
    monkeypatch.setattr(sync, "datetime", Clock)
    return Clock


@pytest.mark.asyncio
async def test_runtime_pins_policy_date_and_heads_for_its_run(inventory_case, midnight_clock, monkeypatch):
    case = inventory_case

    @asynccontextmanager
    async def reader():
        yield case.connection

    monkeypatch.setattr(inventory, "native_imported_source_reader", reader)
    first_runtime = inventory.ImportedSourceInventoryRuntime(case.config, lambda: None, case.factory)
    with inventory.imported_source_inventory_runtime(first_runtime):
        before = await inventory.current_imported_source_inventory()
        midnight_clock.current = datetime(2026, 11, 18, 0, 5, tzinfo=timezone.utc)
        after = await inventory.current_imported_source_inventory()
        assert after.token == before.token and after.document["effective_date"] == "2026-11-17"
        case.ptg["edition_id"] = "snapshot-two"
        assert await inventory.current_imported_source_inventory() is before
    second_runtime = inventory.ImportedSourceInventoryRuntime(case.config, lambda: None, case.factory)
    with inventory.imported_source_inventory_runtime(second_runtime):
        next_run = await inventory.current_imported_source_inventory()
    assert next_run.document["effective_date"] == "2026-11-18" and next_run.token != before.token
    assert (await observe(case)).token == next_run.token
    assert case.connection.fetchrow.await_count == 3


async def catalogue_inputs(observed, monkeypatch):
    monkeypatch.setattr(
        sync, "_catalog_mapping_inputs", AsyncMock(return_value=(6, {"metadata": "a" * 64, "membership": "b" * 64}))
    )
    token = catalog._INVENTORY.set(observed)
    try:
        return await sync._catalog_snapshot_inputs(object(), SimpleNamespace(sha256="c" * 64), {}, None, None, [])
    finally:
        catalog._INVENTORY.reset(token)


def use_undated_origin(source_case):
    source_case.origin = replace(
        source_case.origin,
        admission_profile=OBSERVED_LEGACY_PROFILE,
        semantic_projection_as_of=None,
        proof_sha256=None,
        admission_metadata_sha256=None,
        descriptor_counts=None,
    )
    source_case.origins[source_case.origin.source_id] = source_case.origin


@pytest.mark.asyncio
async def test_catalogue_and_typed_fallback_share_pinned_date(
    inventory_case, prepared_case, midnight_clock, monkeypatch
):
    source_case = prepared_case
    source_runtime = inventory.ImportedSourceInventoryRuntime(
        inventory_case.config, lambda: None, inventory_case.factory
    )
    observed = await observe(inventory_case)
    use_undated_origin(source_case)
    source_case.connection.fetchval.return_value = datetime(2026, 11, 18, 0, 5, tzinfo=timezone.utc)
    midnight_clock.current = source_case.connection.fetchval.return_value
    with inventory.imported_source_inventory_runtime(source_runtime):
        snapshot, _sources = await catalogue_inputs(observed, monkeypatch)
        first = await prepare(source_case)
        capture = first.recipes[0].source_pin.capture
        assert snapshot["as_of"].isoformat() == capture["graph"]["membership_as_of"] == "2026-11-17"
        assert capture["observed_at"].startswith("2026-11-18T00:05:")
        monkeypatch.setattr(preparation, "predecessor_recipes", AsyncMock(return_value=first.recipes))
        repeated = await prepare(source_case)
    assert repeated.recipes[0] is first.recipes[0]
    assert validate_typed_capture(capture)["graph"]["membership_as_of"] == "2026-11-17"
    changed = deepcopy(capture)
    changed["graph"]["membership_as_of"] = "2026-11-16"
    changed["capture_sha256"] = digest(
        {field: field_value for field, field_value in changed.items() if field != "capture_sha256"}
    )
    with pytest.raises(ValueError, match="membership_date"):
        validate_typed_capture(changed)
    preparation.capture_typed_source_graph.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [False, True], ids=["same-edition", "new-edition"])
async def test_fresh_run_only_reuses_the_prior_date_for_an_exact_edition(inventory_case, prepared_case, changed):
    case = prepared_case
    use_undated_origin(case)
    case.connection.fetchval.return_value = datetime(2026, 11, 17, tzinfo=timezone.utc)
    first = await prepare(case)
    saved = first.recipes[0].source_pin.capture
    metadata = {"metadata": f"{COMPONENT}:{saved['descriptor_version']}:{canonical(saved)}"}
    case.connection.fetchrow.side_effect = lambda query, schema, limit: (
        metadata if schema == saved["schema_name"] else None
    )
    if changed:
        case.descriptors[0]["dataset_sha256"] = "f" * 64
        refresh_receipt(case.descriptors[0])
        case.origins[case.origin.source_id] = replace(case.origin, dataset_sha256="f" * 64)

    today = (await observe(inventory_case)).at_date("2026-11-18")
    observed = replace(today, checkpoint_date="2026-11-17")
    assert observed.token == today.token
    runtime = inventory.ImportedSourceInventoryRuntime(inventory_case.config, lambda: None, inventory_case.factory)
    runtime.observed.append(observed)
    case.connection.fetchval.side_effect = lambda sql, *args: (
        datetime(2026, 11, 18, tzinfo=timezone.utc) if "transaction_timestamp()" in sql else False
    )
    with inventory.imported_source_inventory_runtime(runtime):
        prepared = await prepare(case)

    capture = prepared.recipes[0].source_pin.capture
    if changed:
        assert prepared.created_schemas == (capture["schema_name"],) and not prepared.reused_schemas
        assert capture["graph"]["membership_as_of"] == "2026-11-18" and capture["schema_name"] != saved["schema_name"]
    else:
        assert prepared.reused_schemas == (saved["schema_name"],) and not prepared.created_schemas
        assert capture == saved


@pytest.fixture
async def period_database():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        await connection.execute(
            "CREATE TEMP TABLE registry_approved_record(approved_revision integer,record_kind text,record_json jsonb);"
            "CREATE TEMP TABLE registry_fhir_catalog_observation(observation_kind text,document_json jsonb);"
            "CREATE TEMP TABLE source_cells(resource_type text,period_start text,period_end text)"
        )
        yield connection
    finally:
        await connection.close()


@pytest.fixture
async def published_date_case(period_database, inventory_case, monkeypatch):
    from tests.test_registry_typed_source_recipe import _recipe

    today, yesterday = date(2026, 11, 18), date(2026, 11, 17)
    observed = (await observe(inventory_case)).at_date(today.isoformat())
    previous = snapshot(standing_grant(), observed.fhir_descriptors, as_of=yesterday)
    previous.update(
        schema_name="pg_temp",
        published_at=datetime(2026, 11, 17, tzinfo=timezone.utc),
        accounting_json=catalog.imported_catalog_accounting(observed.at_date(yesterday.isoformat())),
    )
    previous["metadata_generation"] = sync.metadata_generation(previous)
    expected_by_field = {**previous, "as_of": today, "accounting_json": catalog.imported_catalog_accounting(observed)}
    manifest = object()
    monkeypatch.setattr(periods, "fhir_catalog_registry_connection", AsyncMock(return_value=period_database))
    native_recipes = tuple(
        SimpleNamespace(
            binding_coordinates=periods.RegistryNetworkSourceCoordinates(
                **periods.native_catalog_descriptor(native_source)["coordinates"]
            )
        )
        for native_source in observed.native_sources
    )
    cohort = (_recipe(), *native_recipes)
    recipes = AsyncMock(return_value=cohort)
    monkeypatch.setattr(periods, "resolve_retained_registry_source_recipes", recipes)

    async def can_reuse(**changes):
        snapshot_by_field = {**expected_by_field, **changes}
        snapshot_by_field["metadata_generation"] = sync.metadata_generation(snapshot_by_field)
        async with period_database.transaction(isolation="repeatable_read"):
            result = await periods.published_date_accounting(
                period_database,
                SimpleNamespace(control_schema="pg_temp"),
                manifest,
                previous,
                snapshot_by_field,
                observed,
            )
        return result == {"resumed_snapshot_as_of": yesterday.isoformat()}

    return SimpleNamespace(
        can_reuse=can_reuse, recipes=recipes, cohort=cohort, observed=observed, manifest=manifest, today=today
    )


@pytest.mark.asyncio
async def test_published_date_requires_the_complete_current_and_carried_cohort(period_database, published_date_case):
    case = published_date_case
    assert await case.can_reuse()
    assert not await case.can_reuse(metadata_approved_revision=7)
    assert not await case.can_reuse(source_vector_json=[])
    case.recipes.return_value = ()
    assert not await case.can_reuse()
    case.recipes.return_value = (*case.cohort, case.cohort[0])
    assert not await case.can_reuse()
    case.recipes.return_value = case.cohort
    missing_edition = deepcopy(case.observed.fhir_descriptors[0])
    missing_edition["coordinates"]["dataset_id"] = missing_edition["coordinates"]["edition_id"] = "other-edition"
    carried = SimpleNamespace(
        fhir_descriptors=case.observed.fhir_descriptors,
        carried_fhir_descriptors=(missing_edition,),
        native_sources=case.observed.native_sources,
    )
    assert not await periods._has_stable_membership_periods(
        period_database, "pg_temp", case.manifest, carried, case.today
    )
    carried.fhir_descriptors, carried.carried_fhir_descriptors = (), case.observed.fhir_descriptors
    assert await periods._has_stable_membership_periods(period_database, "pg_temp", case.manifest, carried, case.today)


@pytest.mark.asyncio
async def test_published_date_requires_unchanged_manual_and_organization_periods(period_database, published_date_case):
    connection = period_database
    can_reuse = published_date_case.can_reuse
    await connection.execute(
        "INSERT INTO registry_approved_record VALUES(6,'company',$1::jsonb)",
        json.dumps(
            {
                "group_assertions": [{"valid_from": "2025-01-01", "valid_to": "2026-11-18"}],
                "identifier_assertions": [{"valid_from": "2026-11-17"}],
            }
        ),
    )
    assert await can_reuse()
    await connection.execute("""UPDATE registry_approved_record SET record_json=jsonb_set(record_json,
        '{group_assertions,0,valid_to}','"2026-11-17"')""")
    assert not await can_reuse()
    await connection.execute("TRUNCATE registry_approved_record")
    for identifier, expected_reuse in (
        ({"period": {"start": "2026-11-18T01:00:00+02:00"}}, False),
        ({"period_end": "2026-11-17T22:00:00Z"}, False),
        ({"period": {"end": "2026-11-18T00:00:00Z"}}, True),
        ({"period_start": "2027-01-01"}, True),
        ({"period_start": "2026-11-17T23:00:00." + "0" * 1000 + "Z"}, False),
    ):
        await connection.execute("TRUNCATE registry_fhir_catalog_observation")
        await connection.execute(
            "INSERT INTO registry_fhir_catalog_observation VALUES('organization',$1::jsonb)",
            json.dumps({"identifiers": [identifier]}),
        )
        assert await can_reuse() is expected_reuse


@pytest.mark.asyncio
async def test_undated_capture_requires_retained_role_period_evidence(period_database):
    capture_by_field = {
        "schema_name": "pg_temp",
        "graph": {"membership_as_of": "2026-11-17", "origin": {"semantic_projection_as_of": None}},
    }

    async def can_reuse():
        return await periods.can_reuse_imported_capture_date(period_database, capture_by_field, "2026-11-18")

    await period_database.execute(
        "INSERT INTO source_cells VALUES('PractitionerRole','2026-01-01','2026-11-18'),"
        "('Organization','2026-11-18',NULL)"
    )
    assert await can_reuse()
    await period_database.execute(
        "INSERT INTO source_cells VALUES('OrganizationAffiliation','2026-11-18T01:00:00-07:00',NULL)"
    )
    assert not await can_reuse()
    await period_database.execute("DELETE FROM source_cells WHERE resource_type='OrganizationAffiliation'")
    await period_database.execute(
        "UPDATE source_cells SET period_end='2026-11-17' WHERE resource_type='PractitionerRole'"
    )
    assert not await can_reuse()
    await period_database.execute("ALTER TABLE source_cells DROP COLUMN period_end")
    assert not await can_reuse()
    assert await period_database.fetchval("SELECT true")


@pytest.fixture
async def per_generation_period_database():
    from uuid import uuid4

    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    schema = "fhir_period_gen_" + uuid4().hex
    try:
        await connection.execute(f'CREATE SCHEMA "{schema}"')
        await connection.execute(
            f'CREATE TABLE "{schema}".registry_approved_record '
            "(approved_revision integer, record_kind text, record_json jsonb);"
            f'CREATE TABLE "{schema}".registry_fhir_catalog_observation ('
            'source_generation text COLLATE "C" NOT NULL,'
            'resource_type varchar(64) COLLATE "C" NOT NULL,'
            'resource_id varchar(256) COLLATE "C" NOT NULL,'
            'observation_kind text COLLATE "C" NOT NULL,'
            "ordinal integer NOT NULL,"
            "document_json jsonb NOT NULL,"
            "PRIMARY KEY(source_generation,resource_type,resource_id,observation_kind,ordinal))"
        )
        yield SimpleNamespace(connection=connection, schema=schema)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await connection.close()


async def _insert_period_observation(
    connection, schema, generation, resource_id, identifiers, *, resource_type="Organization", kind="organization"
):
    await connection.execute(
        f'INSERT INTO "{schema}".registry_fhir_catalog_observation VALUES($1,$2,$3,$4,0,$5::jsonb)',
        generation,
        resource_type,
        resource_id,
        kind,
        json.dumps({"identifiers": identifiers}),
    )


async def _seed_period_generation_cases(connection, schema):
    gen_stable = "1" * 64
    gen_crossing_start = "2" * 64
    gen_crossing_end = "3" * 64
    gen_crossing_tz = "4" * 64
    gen_malformed_naive = "5" * 64
    gen_malformed_calendar = "6" * 64
    gen_oversized = "7" * 64
    gen_unbounded = "8" * 64
    gen_outside_candidates = "9" * 64

    await _insert_period_observation(
        connection,
        schema,
        gen_stable,
        "org-dates",
        [
            {"period_start": "2026-11-17", "period_end": "2026-11-18"},
            {"period": {"start": "2027-01-01", "end": "2027-12-31"}},
            {"period_start": "2020-02-29", "period_end": "2026-11-16"},
            {"period": {"start": "2026-11-17T00:00:00Z", "end": "2026-11-18T00:00:00Z"}},
            {"period_start": "2020-01-01T12:34:56Z", "period_end": "2099-12-31T23:59:59Z"},
        ],
    )
    # Non-organization edge row with crossing bound must not disqualify Organization identifier stability.
    await _insert_period_observation(
        connection,
        schema,
        gen_stable,
        "plan-edge",
        [{"period_start": "2026-11-18"}],
        resource_type="InsurancePlan",
        kind="edge",
    )
    for generation, identifiers in (
        (gen_crossing_start, [{"period_start": "2026-11-18"}]),
        (gen_crossing_end, [{"period_end": "2026-11-17"}]),
        (gen_crossing_tz, [{"period": {"start": "2026-11-18T01:00:00+02:00"}}]),
        (gen_malformed_naive, [{"period_start": "2020-01-01T12:00:00"}]),
        (gen_malformed_calendar, [{"period_start": "2021-02-29"}]),
        (gen_oversized, [{"period_start": "2026-11-17T23:00:00." + "0" * 100 + "Z"}]),
        (gen_unbounded, [{"system": "urn:example", "value": "123456789"}]),
        (gen_outside_candidates, [{"period_start": "2026-11-18"}]),
    ):
        await _insert_period_observation(connection, schema, generation, "org-1", identifiers)

    candidates = {
        gen_stable,
        gen_crossing_start,
        gen_crossing_end,
        gen_crossing_tz,
        gen_malformed_naive,
        gen_malformed_calendar,
        gen_oversized,
        gen_unbounded,
    }
    return candidates, {gen_stable, gen_unbounded}, gen_stable, gen_crossing_start


@pytest.mark.asyncio
async def test_resolve_stable_catalog_period_generations_scopes_per_source_and_bounds(per_generation_period_database):
    """Only generations with crossing, malformed, or oversized organization bounds are excluded."""
    connection = per_generation_period_database.connection
    schema = per_generation_period_database.schema
    previous = {
        "as_of": date(2026, 11, 17),
        "schema_name": schema,
        "metadata_approved_revision": 6,
    }
    target_as_of = date(2026, 11, 18)
    candidates, expected_stable, gen_stable, _ = await _seed_period_generation_cases(connection, schema)

    stable = await periods.resolve_stable_catalog_period_generations(
        connection, schema, previous, target_as_of, candidates
    )
    assert stable == expected_stable

    # Verify UTC end-timestamp crossing and exact midnight start/end semantics individually.
    gen_utc_end = "a" * 64
    gen_midnight_start = "b" * 64
    gen_midnight_end = "c" * 64
    gen_garbage = "d" * 64
    for generation, identifiers in (
        (gen_utc_end, [{"period_end": "2026-11-17T22:00:00Z"}]),
        (gen_midnight_start, [{"period_start": "2026-11-18T00:00:00Z"}]),
        (gen_midnight_end, [{"period_end": "2026-11-17T00:00:00Z"}]),
        (gen_garbage, [{"period_start": "not-a-date"}]),
    ):
        await _insert_period_observation(connection, schema, generation, "org-1", identifiers)
    assert await periods.resolve_stable_catalog_period_generations(
        connection,
        schema,
        previous,
        target_as_of,
        {gen_stable, gen_utc_end, gen_midnight_start, gen_midnight_end, gen_garbage},
    ) == {gen_stable}


@pytest.mark.asyncio
async def test_stable_catalog_period_generations_handles_approved_assertions(per_generation_period_database):
    """Approved assertion crossings or malformed bounds exclude all candidate generations."""
    connection = per_generation_period_database.connection
    schema = per_generation_period_database.schema
    previous = {
        "as_of": date(2026, 11, 17),
        "schema_name": schema,
        "metadata_approved_revision": 6,
    }
    target_as_of = date(2026, 11, 18)
    candidates, expected_stable, _, _ = await _seed_period_generation_cases(connection, schema)

    await connection.execute(
        f"INSERT INTO \"{schema}\".registry_approved_record VALUES(6,'company',$1::jsonb)",
        json.dumps(
            {
                "group_assertions": [{"valid_from": "2025-01-01", "valid_to": "2026-11-18"}],
                "identifier_assertions": [{"valid_from": "2026-11-17"}],
            }
        ),
    )
    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, previous, target_as_of, candidates)
        == expected_stable
    )

    await connection.execute(
        f"""UPDATE "{schema}".registry_approved_record
            SET record_json=jsonb_set(record_json,'{{group_assertions,0,valid_to}}','"2026-11-17"')"""
    )
    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, previous, target_as_of, candidates)
        == set()
    )

    await connection.execute(
        f"""UPDATE "{schema}".registry_approved_record
            SET record_json=jsonb_set(record_json,'{{group_assertions,0,valid_to}}','"bad-date"')"""
    )
    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, previous, target_as_of, candidates)
        == set()
    )


@pytest.mark.asyncio
async def test_stable_catalog_period_generations_handles_edge_inputs(per_generation_period_database):
    """Empty candidates, missing previous, invalid dates, and unchanged dates behave deterministically."""
    connection = per_generation_period_database.connection
    schema = per_generation_period_database.schema
    previous = {
        "as_of": date(2026, 11, 17),
        "schema_name": schema,
        "metadata_approved_revision": 6,
    }
    target_as_of = date(2026, 11, 18)
    candidates, _, gen_stable, gen_crossing_start = await _seed_period_generation_cases(connection, schema)

    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, previous, target_as_of, set())
        == set()
    )
    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, None, target_as_of, candidates)
        == set()
    )
    assert (
        await periods.resolve_stable_catalog_period_generations(connection, schema, previous, "not-a-date", candidates)
        == set()
    )
    assert await periods.resolve_stable_catalog_period_generations(
        connection, schema, previous, date(2026, 11, 17), {gen_stable, gen_crossing_start}
    ) == {gen_stable, gen_crossing_start}
