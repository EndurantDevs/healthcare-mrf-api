# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare partial payer evidence from the native page loader and SQL in PostgreSQL."""

import importlib
from inspect import isbuiltin
from types import SimpleNamespace
from uuid import UUID

import pytest

from process import address_corroboration_partial as partial
from process import address_corroboration_phase as phase
from process import address_corroboration_scoring as scoring
from tests.address_batch_postgres_support import stamp_database

_INPUTS = f"""
    CREATE TABLE affected(entity_npi bigint);
    INSERT INTO affected VALUES (10),(10),(11),(NULL);
    CREATE TABLE aliases(npi bigint, legacy_key text, building_key text);
    INSERT INTO aliases VALUES (10,'77|1ST|01234','77|MAIN|01234');
    CREATE TABLE provider_directory_source(source_id text, endpoint_id text, org_name text,
        api_base text, canonical_api_base text, corroboration_eligible boolean);
    INSERT INTO provider_directory_source VALUES
        ('current','a','Example','https://ONE.example/',NULL,true),
        ('older','b','Other',NULL,'https://one.example',true),
        ('excluded','c','Excluded',NULL,NULL,false);
    CREATE TABLE provider_directory_endpoint_dataset(endpoint_id text, import_run_id text,
        is_current boolean, published_at timestamptz);
    INSERT INTO provider_directory_endpoint_dataset VALUES
        ('a','new',true,'2025-02-01 01:00:00.002+00'),('b','old',true,'2025-02-01 01:00:00.001+00');
    CREATE TABLE provider_directory_address_overlay(npi bigint, first_line text, postal_code text,
        source_id text, last_seen_run_id text, premise_key uuid, address_key uuid);
    INSERT INTO provider_directory_address_overlay VALUES
        (10,'77 N First St Suite 2','01234-2222','current','new',NULL,NULL),
        (10,'77 Main St','01234','current','new',NULL,NULL),
        (10,'Missing',NULL,'current','new','{UUID(int=1)}','{UUID(int=2)}'),
        (10,'12 Oak St','123','current','new',NULL,NULL),
        (10,'13 Oak St','01234','current','old',NULL,NULL),
        (10,'14 Oak St','01234','older','old',NULL,NULL),
        (10,'15 Oak St','01234','excluded','new',NULL,NULL),
        (11,'77 1st St','01234','current','new',NULL,NULL),
        (12,'16 Oak St','01234','current','new',NULL,NULL);
    CREATE TABLE mrf_address_evidence(npi bigint, first_line text, postal_code text,
        address_key uuid, type text, issuer_id int, issuer_name text, source_url text, year int);
    INSERT INTO mrf_address_evidence VALUES
        (10,'77 First St','01234',NULL,'practice',1,'Plan A',NULL,2025),
        (10,'77 1st St','01234',NULL,'practice',1,'Plan-A',NULL,2025),
        (10,NULL,NULL,'{UUID(int=2)}',NULL,1,'Plan A',NULL,NULL),
        (10,NULL,NULL,NULL,'practice',1,'Plan A',NULL,2025),
        (10,'17 Oak St','01234',NULL,'MAIL',1,'Plan A',NULL,2025),
        (10,'18 Oak St','01234',NULL,'practice',2,'Plan B',NULL,2024),
        (12,'19 Oak St','01234',NULL,'practice',2,'Plan B',NULL,2025),
        (11,'55 Pine Dr','01234',NULL,'practice',1,'Plan A','https://two.example',2025);
"""


@pytest.fixture
async def payer_inputs(monkeypatch):
    pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    native = importlib.import_module("process.entity_address_unified")
    async with stamp_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(native, "db", database)
        monkeypatch.setattr(partial, "_PAGE_ROWS", 1)
        async with database.transaction() as session:
            driver = await partial._copy_driver(session)
            await driver.execute(f"SET LOCAL search_path TO {schema};" + _INPUTS)
        await database.status(scoring.prepare_payer_corroboration_table_sql(schema, "pairs"))
        tables = (
            "provider_directory_address_overlay",
            "provider_directory_source",
            "provider_directory_endpoint_dataset",
        )
        request = phase.PayerCorroborationRequest(schema, "offices", dict.fromkeys(tables, True), "affected", {}, None)
        callbacks = phase.PayerCorroborationCallbacks.from_native(native)
        availability = await phase._resolve_corroboration_availability(request, callbacks)
        runtime = SimpleNamespace(corrob_table="pairs", alias_table="aliases", shards=4)

        async def load(enabled):
            monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PAYER_CORROBORATION_RUST", str(int(enabled)))
            await phase._load_corroboration_pairs(request, callbacks, availability, runtime)
            return sorted(map(tuple, await database.all(f"SELECT * FROM {schema}.pairs")))

        yield database, schema, load


@pytest.mark.asyncio
@pytest.mark.parametrize("oversized", [False, True])
async def test_native_pages_match_sql_after_aliases_and_eligibility(payer_inputs, monkeypatch, oversized):
    database, schema, load = payer_inputs
    stage, observed = partial._stage_channel, {}

    async def record_stage(driver, name, source, prepare):
        assert isbuiltin(prepare)
        staged = await stage(driver, name, source, prepare)
        assert await driver.fetchval(f"SELECT count(*) FROM pg_temp.{name}") > 0
        observed[name] = (source.channel, staged is not None)
        return staged

    monkeypatch.setattr(partial, "_stage_channel", record_stage)
    if oversized:
        # Force the oversized field after several successful pages. Truncation loses the street.
        original = partial._observation_sql
        monkeypatch.setattr(partial, "_observation_sql", lambda source: original(source) + " ORDER BY 1")
        await database.status(
            f"UPDATE {schema}.mrf_address_evidence SET first_line=repeat(' ',{partial._FIELD_LIMIT + 1}) || first_line "
            "WHERE npi=11"
        )
    expected = await load(False)
    assert not observed
    assert expected == [
        (2, 10, "77|MAIN|01234", "|N||MAIN|ST", "f", "HOST:one.example", None),
        (2, 10, "77|MAIN|01234", "|||MAIN|ST", "f", "HOST:one.example", None),
        (2, 10, "77|MAIN|01234", "|||MAIN|ST", "m", "ORG:PLAN_A", None),
        (2, 10, f"uuid:{UUID(int=1)}", "", "f", "HOST:one.example", UUID(int=2)),
        (2, 10, f"uuid:{UUID(int=2)}", "", "m", "ORG:PLAN_A", UUID(int=2)),
        (3, 11, "55|PINE|01234", "|||PINE|DR", "m", "HOST:two.example", None),
        (3, 11, "77|1ST|01234", "|||1ST|ST", "f", "HOST:one.example", None),
    ]
    await database.status(f"TRUNCATE {schema}.pairs")
    assert await load(True) == expected
    assert list(observed.values()) == [("f", True), ("m", not oversized)]
    for name in observed:
        assert not await database.scalar("SELECT EXISTS(SELECT FROM pg_class WHERE relname=:name)", name=name)


@pytest.mark.asyncio
async def test_native_channel_rolls_back_after_writing_pairs(payer_inputs, monkeypatch):
    database, schema, load = payer_inputs
    execute = partial.admission.tuned_status

    async def fail_after_insert(statement):
        assert "pg_temp.payer_page_" in statement
        await execute(statement)
        assert await database.scalar(f"SELECT count(*) FROM {schema}.pairs") == 4
        raise RuntimeError("interrupted channel")

    monkeypatch.setattr(partial.admission, "tuned_status", fail_after_insert)
    with pytest.raises(RuntimeError, match="interrupted channel"):
        await load(True)
    assert await database.scalar(f"SELECT count(*) FROM {schema}.pairs") == 0


@pytest.mark.asyncio
async def test_empty_affected_channel_respects_global_year(payer_inputs, monkeypatch):
    database, schema, load = payer_inputs
    await database.status(f"TRUNCATE {schema}.provider_directory_address_overlay")
    await database.status(f"UPDATE {schema}.mrf_address_evidence SET npi=12,year=2026 WHERE npi=12 OR year IS NULL")
    assert await load(False) == []
    statements = []
    execute = partial.admission.tuned_status

    async def record_insert(statement):
        statements.append(statement)
        return await execute(statement)

    monkeypatch.setattr(partial.admission, "tuned_status", record_insert)
    assert await load(True) == []
    assert len(statements) == 2 and all("pg_temp.payer_page_" in sql for sql in statements)
