# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Execute the confirmed-office alias and scoring queries against one PostgreSQL fixture."""

import importlib
import json
import os
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy.exc import IntegrityError

from process import address_corroboration_phase as phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import entity_address_ordinary_preparation as ordinary
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn


def _key(number):
    return UUID(int=number)


async def _create_inputs(conn):
    """Create temporary scorer inputs with redirect, conflicting-premise and mail cases."""
    await conn.execute("""
        SET LOCAL jit = off;
        CREATE TEMP TABLE archive_snapshot (address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid);
        CREATE TEMP TABLE overlay (npi bigint, first_line text, postal_code text, address_key uuid, source_id text);
        CREATE TEMP TABLE mrf_address_evidence
            (LIKE overlay, type text, issuer_id int, issuer_name text, source_url text);
        CREATE TEMP TABLE provider_enrollment_hospital(address_line_1 text,zip_code text);
        CREATE TEMP TABLE offices (location_key text, npi bigint, inferred_npi bigint, entity_type text,
            first_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid, type text,
            address_source_mask int, date_added date, state_name text, state_code text, lat float8, long float8,
            address_precision text, building_key text, distinct_payer_count int, distinct_fhir_payer_count int,
            distinct_mrf_only_payer_count int, fhir_payer_credit numeric, mrf_only_payer_credit numeric,
            is_hospital_facility boolean, min_payer_npi_location_count int, global_logit real,
            confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb);
        INSERT INTO provider_enrollment_hospital VALUES ('100 N CTR RD','10001');
        """)
    await conn.executemany(
        "INSERT INTO archive_snapshot VALUES ($1,$2,$3)",
        [
            (_key(1), _key(30), _key(2)),
            (_key(2), None, _key(3)),
            (_key(3), _key(40), None),
            (_key(4), _key(40), None),
            (_key(5), _key(50), None),
            (_key(6), None, _key(7)),
            (_key(7), None, _key(6)),
            (_key(8), None, _key(9)),
        ],
    )
    await _seed_office_evidence(conn)


async def _seed_office_evidence(conn):
    """Populate stage, FHIR and marketplace witnesses for eight candidate alias classes."""
    stages = []
    for npi in range(40, 48):
        for kind, line in (("primary", "100 NORTH CENTER RD"), ("practice", "100 N CTR RD")):
            stages.append((f"{npi}-{kind}", npi, line, _key(3), _key(40), kind))
    stages.extend(
        [
            ("40-mail", 40, "100 N CTR RD", _key(3), _key(40), "mail"),
            ("41-other-premise", 41, "100 SOUTH CENTER RD", _key(5), _key(50), "practice"),
            ("48-practice", 48, "100 N CTR RD", _key(3), _key(40), "practice"),
        ]
    )
    await conn.executemany(
        """INSERT INTO offices(location_key,entity_type,npi,first_line,zip5,
        address_key,premise_key,type,address_source_mask,address_precision)
        VALUES ($1,'npi',$2,$3,'10001',$4,$5,$6,0,'street')""",
        stages,
    )
    await conn.executemany(
        "INSERT INTO overlay VALUES ($1,$2,'10001',$3,'payer-one')",
        [
            (40, "100 NORTH CENTER RD", _key(1)),
            (40, "100 N CTR RD", _key(3)),
            (42, "100 NORTH CENTER RD", _key(4)),  # Separate suite at the same premise.
            (43, "100 N CTR RD", _key(6)),  # Cycle
            (44, "100 N CTR RD", _key(8)),  # Dangling redirect
            (45, "100 N CTR RD", None),  # Unidentified office
            (48, "100 NORTH CENTER RD", _key(3)),  # Source-only split, with no second stage witness
        ],
    )
    await conn.executemany(
        """
        INSERT INTO mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
        VALUES ($1,'100 N CTR RD','10001',$2,'practice','payer-two')""",
        [(40, _key(3)), (46, _key(4))],
    )
    await conn.execute("UPDATE offices SET premise_key=$1 WHERE location_key='47-practice'", _key(50))
    await _seed_two_office_provider(conn)
    await _seed_city_only_primary_provider(conn)
    await _seed_supported_offices(conn)


async def _seed_supported_offices(conn):
    """Each provider has a stronger primary and a second building with several suites."""
    offices = []
    for npi in range(51, 55):
        offices.extend(
            [
                (npi, "best", "600 MAIN RD", _key(70), _key(71), "primary", 5, "street"),
                (npi, "practice", "700 CENTER AVE", _key(72), _key(73), "practice", 4 if npi == 54 else 0, "street"),
                (npi, "other-suite", "700 CENTER AVE", _key(74), _key(73), "practice", 1, "street"),
            ]
        )
    offices.extend(
        [
            (51, "secondary", "700 CTR AVE", _key(72), _key(73), "secondary", 1, "street"),
            (52, "city", "700 CENTER AVE", _key(72), _key(73), "secondary", 1, "city_zip"),
            (52, "mail", "700 CENTER AVE", _key(72), _key(73), "mail", 4, "street"),
            (53, "secondary", "700 CENTER AVE", _key(72), _key(73), "secondary", 1, "street"),
            (54, "missing-key", "700 CENTER AVE", None, _key(73), "practice", 4, "street"),
        ]
    )
    await conn.executemany(
        """INSERT INTO offices(location_key,entity_type,npi,first_line,zip5,
        address_key,premise_key,type,address_source_mask,address_precision)
        VALUES ($1::bigint::text || '-' || $2,'npi',$1,$3,'10001',$4,$5,$6,$7,$8)""",
        offices,
    )
    await conn.execute("""
        INSERT INTO mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
        SELECT npi,first_line,zip5,address_key,'practice','plan-' || payer
          FROM offices CROSS JOIN generate_series(1,6) AS payer
         WHERE npi BETWEEN 51 AND 54 AND location_key IN (npi || '-best', npi || '-practice')
           AND (npi <> 53 OR payer <= 5)
        """)


def _assert_supported_offices(scores):
    # Six default marketplace votes leave a score above 85 after removing one. Five leave 82.
    assert scores["51-practice"] == 96  # Exact secondary address, different street spelling.
    assert scores["54-practice"] == 99  # CMS Doctors at this exact office.
    assert scores["52-practice"] == 44  # Matching key for another provider, city and mail only here.
    assert scores["53-practice"] == 44
    assert scores["54-missing-key"] == 44
    for npi in range(51, 55):
        assert scores[f"{npi}-other-suite"] == 44


async def _seed_two_office_provider(conn):
    """Provider 49: both payers list both offices; only the first is the registry primary."""
    await conn.execute(
        """INSERT INTO offices(location_key,entity_type,npi,first_line,zip5,
        address_key,premise_key,type,address_source_mask,address_precision)
        VALUES ('49-best','npi',49,'200 MAIN ST','10001',$1,$2,'primary',1,'street'),
               ('49-weaker','npi',49,'300 OAK AVE','10001',$3,$4,'practice',0,'street')""",
        _key(60),
        _key(61),
        _key(62),
        _key(63),
    )
    await conn.execute(
        """INSERT INTO overlay VALUES (49,'200 MAIN ST','10001',$1,'payer-one'),
                                      (49,'300 OAK AVE','10001',$2,'payer-one')""",
        _key(60),
        _key(62),
    )
    await conn.execute(
        """INSERT INTO mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
        VALUES (49,'200 MAIN ST','10001',$1,'practice','payer-two'),
               (49,'300 OAK AVE','10001',$2,'practice','payer-two')""",
        _key(60),
        _key(62),
    )


async def _seed_city_only_primary_provider(conn):
    """Provider 50: as provider 49, but the registry primary is known only to city precision."""
    await conn.execute(
        """INSERT INTO offices(location_key,entity_type,npi,first_line,zip5,
        address_key,premise_key,type,address_source_mask,address_precision)
        VALUES ('50-city','npi',50,'400 ELM ST','10001',$1,$2,'primary',1,'city_zip'),
               ('50-street','npi',50,'500 PINE RD','10001',$3,$4,'practice',0,'street')""",
        _key(64),
        _key(65),
        _key(66),
        _key(67),
    )
    await conn.execute(
        """INSERT INTO overlay VALUES (50,'400 ELM ST','10001',$1,'payer-one'),
                                      (50,'500 PINE RD','10001',$2,'payer-one')""",
        _key(64),
        _key(66),
    )
    await conn.execute(
        """INSERT INTO mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
        VALUES (50,'400 ELM ST','10001',$1,'practice','payer-two'),
               (50,'500 PINE RD','10001',$2,'practice','payer-two')""",
        _key(64),
        _key(66),
    )


async def _create_confirmed_aliases(conn, schema):
    alias_config = scoring.AliasSqlConfig(
        overlay_table="overlay",
        has_overlay_premise_key=False,
        has_mrf_evidence=True,
        archive_table="archive_snapshot",
    )
    await conn.execute("CREATE TEMP TABLE scope(entity_npi bigint); INSERT INTO scope VALUES (41)")
    scoped = scoring.score_aliases_sql(schema, "offices", config=replace(alias_config, affected_group_table="scope"))
    assert not await conn.fetch(scoped)
    await conn.execute("INSERT INTO scope VALUES (40)")
    alias_sql = scoring.score_aliases_sql(schema, "offices", config=alias_config)
    assert await conn.fetch(scoped) == await conn.fetch(alias_sql)
    await conn.execute(f"CREATE TEMP TABLE aliases AS {alias_sql}")
    assert [tuple(row) for row in await conn.fetch("SELECT * FROM aliases")] == [
        (40, "100|CTR|10001", "100|CENTER|10001")
    ]


async def _score_fixture(conn):
    schema = "pg_temp"
    await _create_confirmed_aliases(conn, schema)
    await conn.execute(scoring.prepare_payer_corroboration_table_sql(schema, "credits", unlogged=False))
    await conn.execute(
        scoring.load_fhir_payer_corroboration_sql(
            schema,
            "credits",
            config=scoring.FhirCorroborationSqlConfig(
                shards=1,
                has_source_table=False,
                has_dataset_table=False,
                overlay_table="overlay",
                has_overlay_premise_key=False,
                alias_table="aliases",
            ),
        )
    )
    await conn.execute(
        scoring.mrf_payer_evidence_insert_sql(
            schema,
            "credits",
            scoring.MrfCorroborationSqlConfig(
                shards=1, has_registry_tables=False, has_year_column=False, alias_table="aliases"
            ),
        )
    )
    await conn.execute(scoring.prepare_hospital_buildings_table_sql(schema, "hospitals", unlogged=False))
    await conn.execute(scoring.load_hospital_buildings_table_sql(schema, "hospitals"))
    shard_config = scoring.ShardCorroborationSqlConfig(
        shards=1, shard=0, hospital_table="hospitals", alias_table="aliases", has_payer_logits_column=True
    )
    await conn.execute(scoring.apply_payer_corroboration_shard_sql(schema, "offices", "credits", config=shard_config))
    return {office["location_key"]: office for office in await conn.fetch("SELECT * FROM offices")}


def _assert_office_below_best_is_capped(best_office, weaker_office):
    listed_twice = scoring.DEFAULT_FHIR_RELIABILITY.llr_pos + scoring.DEFAULT_MRF_RELIABILITY.llr_pos
    assert best_office["global_logit"] == pytest.approx(
        scoring.V5_LOGIT_BIAS + listed_twice + scoring.W_NPPES_PRIMARY, abs=1e-4
    )
    # Uncapped, the second office would sit above the default cut.
    assert scoring.V5_LOGIT_BIAS + listed_twice + scoring.W_NPPES_PRIMARY_ABSENT > scoring.BELOW_DEFAULT_LOGIT
    assert weaker_office["global_logit"] == pytest.approx(scoring.BELOW_DEFAULT_LOGIT, abs=1e-4)
    assert weaker_office["confidence_score"] == 44


def _assert_city_only_sets_no_bar(city_office, street_office):
    listed_twice = scoring.DEFAULT_FHIR_RELIABILITY.llr_pos + scoring.DEFAULT_MRF_RELIABILITY.llr_pos
    assert city_office["confidence_score"] == 10
    street_logit = scoring.V5_LOGIT_BIAS + listed_twice + scoring.W_NPPES_PRIMARY_ABSENT
    assert street_office["global_logit"] == pytest.approx(street_logit, abs=1e-4)
    assert street_office["confidence_score"] == scoring.score_from_logit(street_logit) >= 45


@pytest.mark.asyncio
async def test_exact_office_aliases_credit_and_exclusions():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        async with conn.transaction():
            await _create_inputs(conn)
            offices = await _score_fixture(conn)
            for tag in ("40-primary", "40-practice"):
                assert offices[tag]["building_key"] == "100|CENTER|10001"
                assert offices[tag]["distinct_payer_count"] == 2
                assert offices[tag]["distinct_fhir_payer_count"] == offices[tag]["distinct_mrf_only_payer_count"] == 1
                assert offices[tag]["is_hospital_facility"]
                assert json.loads(offices[tag]["payer_positive_logits"]) == pytest.approx(
                    {
                        "ORG:PAYER_ONE": scoring.DEFAULT_FHIR_RELIABILITY.llr_pos,
                        "ORG:PAYER_TWO": scoring.DEFAULT_MRF_RELIABILITY.llr_pos,
                    }
                )
            _assert_office_below_best_is_capped(offices["49-best"], offices["49-weaker"])
            _assert_city_only_sets_no_bar(offices["50-city"], offices["50-street"])
            _assert_supported_offices({key: office["confidence_score"] for key, office in offices.items()})
            assert offices["40-mail"]["building_key"] == "100|CTR|10001"
            assert offices["40-mail"]["confidence_score"] == 0
            assert json.loads(offices["40-mail"]["payer_positive_logits"]) == {}
            for npi in range(41, 49):
                assert offices[f"{npi}-practice"]["building_key"] == "100|CTR|10001"
    finally:
        await conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("versioned_table", [False, True])
async def test_source_calibration_visibility_and_rollback(versioned_table):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    writer = database_for_dsn(dsn)
    reader = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    schema = f"weights_{uuid4().hex}"
    table = f"{schema}.address_corroboration_source_stats"
    read = f"SELECT llr_pos FROM {table} WHERE parent_key = 'parent'"
    entries = [
        dict(channel="f", parent_key="parent", n_npis=7, avg_locs_per_npi=2.0, p=0.9, q=0.1, llr_pos=1.5, llr_neg=0.2)
    ]
    entries[0]["scoring_version"] = scoring.SCORING_VERSION
    entries.append(dict(entries[0], parent_key="added"))
    retired = f"SELECT count(*) FROM {table} WHERE parent_key='retired'"
    try:
        await reader.execute(f"""CREATE SCHEMA {schema};
            CREATE TABLE {table}(channel char(1),parent_key text,n_npis bigint,avg_locs_per_npi real,
            sensitivity_p real,false_positive_q real,llr_pos real,llr_neg real,updated_at timestamptz,
            PRIMARY KEY (channel,parent_key));
            INSERT INTO {table}(channel,parent_key,llr_pos) VALUES ('f','parent',0.5),('m','retired',1);
            """)
        if versioned_table:
            await reader.execute(f"ALTER TABLE {table} ADD COLUMN scoring_version smallint NOT NULL DEFAULT 5")
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, [])
            with pytest.raises(ValueError, match="Mixed scoring versions"):
                await rust_runner.publish_source_stats(writer, schema, entries + [{"scoring_version": 1}])
            if versioned_table:
                legacy = entries[0].copy()
                del legacy["scoring_version"]
                with pytest.raises(ValueError, match="Missing scoring version"):
                    await rust_runner.publish_source_stats(writer, schema, [legacy])
                assert await writer.scalar(read) == 0.5
                assert await writer.scalar(retired) == 1
        with pytest.raises(RuntimeError, match="publication failed"):
            async with writer.transaction():
                await rust_runner.publish_source_stats(writer, schema, entries)
                assert await writer.scalar(read) == 1.5
                assert await reader.fetchval(read) == 0.5
                assert await writer.scalar(retired) == 0
                assert await reader.fetchval(retired) == 1
                raise RuntimeError("publication failed")
        assert await reader.fetchval(read) == 0.5
        assert await reader.fetchval(retired) == 1
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, entries)
            assert await reader.fetchval(read) == 0.5
        assert await reader.fetchval(read) == 1.5
        assert await reader.fetchval(retired) == 0
        assert await reader.fetchval(f"SELECT count(*) FROM {table}") == 2
        if versioned_table:
            assert await reader.fetchval(f"SELECT bool_and(scoring_version=$1) FROM {table}", scoring.SCORING_VERSION)
    finally:
        try:
            await reader.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            await reader.close()
            await writer.disconnect()


@pytest.mark.asyncio
async def test_declared_alias_scratch_applies_sql_limits_and_cleans_up(monkeypatch):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    writer = database_for_dsn(dsn)
    schema = f"aliases_{uuid4().hex}"
    date = uuid4().hex[:12]
    native = importlib.import_module("process.entity_address_unified")
    stage = native.make_class(native.EntityAddressUnified, date).__tablename__
    name = scoring.corroboration_alias_table_name(stage)
    assert name in ordinary.declared_names(native, date)
    request = phase.PayerCorroborationRequest(schema, stage, {}, None, {}, None)
    runtime = SimpleNamespace(is_unlogged=True, alias_table=name)
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_STATEMENT_TIMEOUT", "7s")
    query = "SELECT 12, 'first', current_setting('statement_timeout')"
    monkeypatch.setattr(phase, "_office_alias_query", lambda *_: query)
    try:
        await writer.status(f"CREATE SCHEMA {schema}")
        async with phase._office_alias_table(request, None, runtime):
            assert await writer.scalar(f"SELECT building_key FROM {schema}.{name}") == "7s"
        assert await writer.scalar(f"SELECT to_regclass('{schema}.{name}')") is None
        query += " UNION ALL SELECT 12, 'first', 'other'"
        with pytest.raises(IntegrityError, match="duplicate key"):
            async with phase._office_alias_table(request, None, runtime):
                pytest.fail("Conflicting aliases reached scoring")
        assert await writer.scalar(f"SELECT to_regclass('{schema}.{name}')") is None
    finally:
        try:
            await writer.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            await writer.disconnect()


@pytest.mark.parametrize("owner", ["ordinary", "admitted", "transaction"])
def test_owned_full_preparation_uses_its_sql_scratch(monkeypatch, owner):
    monkeypatch.setattr(ordinary, "current", lambda: owner if owner == "ordinary" else None)
    admission = SimpleNamespace(get=lambda: owner if owner == "admitted" else None)
    monkeypatch.setattr(phase.preparation_admission, "_ADMISSION", admission)
    database = SimpleNamespace(_transaction_binding=lambda: owner if owner == "transaction" else None)
    callbacks = SimpleNamespace(database=database, is_env_enabled=lambda *_: True)
    availability = SimpleNamespace(has_building_key_col=True, has_global_logit_col=True)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: pytest.fail("Owned scratch selected Rust"))
    assert phase._resolve_rust_binary(callbacks, availability, None) is None


@pytest.mark.asyncio
async def test_stage_is_analyzed_before_the_first_scoring_shard(monkeypatch):
    """Autovacuum is off for the stage table, so only this step gives the shard plans row estimates."""
    statements = []

    async def record(statement, **_kwargs):
        statements.append(statement)

    monkeypatch.setattr(scoring, "apply_payer_corroboration_shard_sql", lambda *_args, **_kwargs: "SHARD")
    request = phase.PayerCorroborationRequest("mrf", "offices", {}, "affected", {}, None)
    callbacks = SimpleNamespace(run_sql_phase=record, database=SimpleNamespace(_transaction_binding=lambda: None))
    availability = SimpleNamespace(has_source_stats_table=True, has_global_logit_col=True, has_building_key_col=True)
    runtime = SimpleNamespace(shards=3, concurrency=2, corrob_table="pairs", alias_table=None)
    await phase._apply_corroboration_shards(request, callbacks, availability, runtime, None)
    assert statements == ["ANALYZE mrf.offices;", "SHARD", "SHARD", "SHARD"]


async def _seed_native_candidate(writer, schema):
    async with writer.acquire_driver() as conn, conn.transaction():
        await conn.execute(f"CREATE SCHEMA {schema}")
        await _create_inputs(conn)
        for name in ("offices", "mrf_address_evidence"):
            await conn.execute(f"CREATE TABLE {schema}.{name} AS TABLE pg_temp.{name}")
        await conn.execute(f"""
            CREATE TABLE {schema}.affected(entity_npi bigint);
            INSERT INTO {schema}.affected VALUES (40);
            CREATE TABLE {schema}.address_corroboration_source_stats(channel text,parent_key text,
                llr_pos float8,llr_neg float8);
            INSERT INTO {schema}.address_corroboration_source_stats VALUES ('m','ORG:PAYER_TWO',4.25,-0.5);
            -- Fit one separate source and leave the office boundary cases at their default weights.
            INSERT INTO {schema}.offices(location_key,npi,entity_type,first_line,zip5,type,address_precision)
            VALUES ('fit',100,'npi','900 OAK ST','10001','practice','street');
            INSERT INTO {schema}.mrf_address_evidence(npi,first_line,postal_code,type,issuer_name)
            VALUES (100,'900 OAK ST','10001','practice','sample source');
            -- A second listing lifts the weaker offices of providers 49 and 50 above the default cut.
            INSERT INTO {schema}.mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
            SELECT npi,first_line,postal_code,address_key,type,'payer-three'
              FROM {schema}.mrf_address_evidence WHERE npi IN (49,50);
            """)


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", [False, True])
async def test_native_full_candidate_and_partial_published_weights(monkeypatch, bound):
    """Use the caller's pool for native COPY and reuse published calibration on a partial refresh."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn or scoring.resolve_rust_scorer_binary() is None:
        pytest.skip("requires a PostgreSQL test DSN and address scorer")
    writer = database_for_dsn(dsn)
    schema = f"native_weights_{uuid4().hex}"
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_PAYER_CORROBORATION_RUST", "1")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_SAMPLE_MOD", "100")
    options_by_name = dict(available={}, is_address_canon_available=False, run_id=None)
    read_weight = f"""SELECT (payer_positive_logits->>'ORG:PAYER_TWO')::float8
                      FROM {schema}.offices WHERE location_key=:location"""
    try:
        await _seed_native_candidate(writer, schema)
        context_by_key = {}
        await native._run_payer_corroboration_phase(
            schema, "offices", context=context_by_key, affected_group_table=None, **options_by_name
        )
        assert context_by_key["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] > 0
        (fit,) = context_by_key["payer_source_stats"]
        assert fit["scoring_version"] == scoring.SCORING_VERSION
        published_weight = 4.25
        first_weight = await writer.scalar(read_weight, location="40-practice")
        other_weight = await writer.scalar(read_weight, location="46-practice")
        assert first_weight > 0 and first_weight != pytest.approx(published_weight)
        assert other_weight > 0
        # A city-only primary sets no bar, so this office keeps the logit its twin at provider 49 loses.
        read_logit = f"SELECT global_logit FROM {schema}.offices WHERE location_key=:location"
        street_logit = await writer.scalar(read_logit, location="50-street")
        assert street_logit > scoring.BELOW_DEFAULT_LOGIT
        assert await writer.scalar(read_logit, location="49-weaker") == pytest.approx(scoring.BELOW_DEFAULT_LOGIT)
        _assert_supported_offices(dict(await writer.all(f"SELECT location_key,confidence_score FROM {schema}.offices")))
        async with writer.transaction() if bound else nullcontext():
            await native._run_payer_corroboration_phase(
                schema, "offices", context={}, affected_group_table="affected", **options_by_name
            )
        assert await writer.scalar(read_weight, location="40-practice") == pytest.approx(published_weight)
        assert await writer.scalar(read_weight, location="46-practice") == other_weight
    finally:
        try:
            await writer.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            await writer.disconnect()


@pytest.mark.asyncio
async def test_multiple_candidate_offices_keep_clinician_scope_and_reject_shared_keys():
    """Disjoint offices for an NPI can both merge. A shared spelling disqualifies both candidates."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        async with conn.transaction():
            await _create_inputs(conn)
            await conn.execute("TRUNCATE offices")
            await conn.executemany(
                """INSERT INTO offices(npi, entity_type,type,address_precision,zip5,first_line,address_key,premise_key)
                   VALUES ($1,'npi','practice','street','10001',$2,$3,$4)""",
                [
                    (npi, spelling, _key(exact), _key(10 + exact))
                    for npi in (50, 51)
                    for exact, spellings in (
                        (1, ("100 FIRST RD", "100 FIRSTS RD")),
                        (2, ("100 CTR RD", "100 CENTER RD" if npi == 50 else "100 FIRST RD")),
                    )
                    for spelling in spellings
                ],
            )
            aliases = scoring.score_aliases_sql("pg_temp", "offices", config=scoring.AliasSqlConfig())
            assert [
                tuple(office) for office in await conn.fetch(f"SELECT * FROM ({aliases}) a ORDER BY legacy_key")
            ] == [
                (50, "100|CTR|10001", "100|CENTER|10001"),
                (50, "100|FIRSTS|10001", "100|1ST|10001"),
            ]
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_sql_legacy_keys_preserve_number_words_raw_streets_and_null_fallbacks():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    keys = [(f"100 N {word} ST STE 5", "00123-4567", None) for word, _ in scoring._NUMBER_WORD_MAP]
    keys.extend([("100 WEST MAIN RD", "00123", None), (None, None, "A-B"), ("PO BOX 1", "", None)])
    legacy_sql = scoring.building_key_sql("first_line", "postal", "fallback_key")
    sql = f"""SELECT {legacy_sql}
              FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS s(first_line,postal,fallback_key,ord)
              ORDER BY ord"""
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        actual_keys = [office[0] for office in await conn.fetch(sql, *zip(*keys))]
        assert actual_keys == [scoring.normalize_building_key(*spelling) for spelling in keys]
    finally:
        await conn.close()
