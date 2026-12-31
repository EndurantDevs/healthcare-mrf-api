# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Execute the confirmed-office alias and scoring queries against one PostgreSQL fixture."""

import importlib
import importlib.util
import json
import os
from contextlib import nullcontext
from dataclasses import replace
from functools import lru_cache
from pathlib import Path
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


@lru_cache(maxsize=1)
def _canon_foundation_module():
    mig_path = (
        Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20260611100000_address_canonical_foundation.py"
    )
    spec = importlib.util.spec_from_file_location("test_address_canon_foundation", mig_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def _install_v9_canon_functions(conn, schema: str) -> None:
    """Install canonical V9 SQL address functions in an isolated test schema."""
    await conn.execute(_canon_foundation_module()._create_functions_sql(schema, ruleset_version=9))


_OFFICES_DDL = """CREATE TEMP TABLE offices (location_key text, npi bigint, inferred_npi bigint, entity_type text,
            first_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid, type text,
            address_source_mask int, date_added date, state_name text, state_code text, lat float8, long float8,
            address_precision text, building_key text, distinct_payer_count int, distinct_fhir_payer_count int,
            distinct_mrf_only_payer_count int, fhir_payer_credit numeric, mrf_only_payer_credit numeric,
            is_hospital_facility boolean, min_payer_npi_location_count int, global_logit real,
            confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb);"""


async def _create_inputs(conn):
    """Create temporary scorer inputs with redirect, conflicting-premise and mail cases."""
    await _install_v9_canon_functions(conn, "pg_temp")
    await conn.execute(f"""
        SET LOCAL jit = off;
        CREATE TEMP TABLE archive_snapshot (address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid);
        CREATE TEMP TABLE overlay (npi bigint, first_line text, postal_code text, address_key uuid, source_id text);
        CREATE TEMP TABLE mrf_address_evidence
            (LIKE overlay, type text, issuer_id int, issuer_name text, source_url text);
        CREATE TEMP TABLE provider_enrollment_hospital(address_line_1 text,zip_code text);
        {_OFFICES_DDL}
        INSERT INTO provider_enrollment_hospital VALUES ('100 N PKVW RD','10001');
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
        for kind, line in (("primary", "100 NORTH PARKVIEW RD"), ("practice", "100 N PKVW RD")):
            stages.append((f"{npi}-{kind}", npi, line, _key(3), _key(40), kind))
    stages.extend(
        [
            ("40-mail", 40, "100 N PKVW RD", _key(3), _key(40), "mail"),
            ("41-other-premise", 41, "100 SOUTH PARKVIEW RD", _key(5), _key(50), "practice"),
            ("48-practice", 48, "100 N PKVW RD", _key(3), _key(40), "practice"),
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
            (40, "100 NORTH PARKVIEW RD", _key(1)),
            (40, "100 N PKVW RD", _key(3)),
            (42, "100 NORTH PARKVIEW RD", _key(4)),  # Separate suite at the same premise.
            (43, "100 N PKVW RD", _key(6)),  # Cycle
            (44, "100 N PKVW RD", _key(8)),  # Dangling redirect
            (45, "100 N PKVW RD", None),  # Unidentified office
            (48, "100 NORTH PARKVIEW RD", _key(3)),  # Source-only split, with no second stage witness
        ],
    )
    await conn.executemany(
        """
        INSERT INTO mrf_address_evidence(npi,first_line,postal_code,address_key,type,issuer_name)
        VALUES ($1,'100 N PKVW RD','10001',$2,'practice','payer-two')""",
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
                (
                    npi,
                    "practice",
                    "700 CENTER AVE STE 100",
                    _key(72),
                    _key(73),
                    "practice",
                    4 if npi == 54 else 0,
                    "street",
                ),
                (npi, "other-suite", "700 CENTER AVE STE 200", _key(74), _key(73), "practice", 1, "street"),
            ]
        )
    offices.extend(
        [
            (51, "secondary", "700 CTR AVE STE 100", _key(72), _key(73), "secondary", 1, "street"),
            (52, "city", "700 CENTER AVE STE 100", _key(72), _key(73), "secondary", 1, "city_zip"),
            (52, "mail", "700 CENTER AVE STE 100", _key(72), _key(73), "mail", 4, "street"),
            (53, "secondary", "700 CENTER AVE STE 100", _key(72), _key(73), "secondary", 1, "street"),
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
    # Six default marketplace votes under V11 GLS stay above the default 45 cutoff
    # while five default votes fall below it; conflicting suites stay dampened at 44.
    assert scores["51-practice"] >= 45  # Exact secondary address, different street spelling.
    assert scores["54-practice"] >= 90  # CMS Doctors at this exact office.
    assert scores["52-practice"] >= 45  # Six independent payers without hard building-gap cliff.
    assert scores["53-practice"] < 45  # Five independent payers drop below 45 against strong primary+CMS.
    assert scores["54-missing-key"] == scores["54-practice"]
    for npi in (51, 52, 54):
        assert scores[f"{npi}-other-suite"] == 44
    assert scores["53-other-suite"] < 45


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
        (40, "100|PKVW|10001", "100|PARKVIEW|10001")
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
    # Two independent single-member families under V11 GLS:
    # d_c = 1 - rho0 = 0.85, h_sum = 2/0.85, D_0 = 1 + rho0*2/0.85 = (1+rho0)/(1-rho0) => denom = 1 + rho0.
    listed_twice_gls = (scoring.DEFAULT_FHIR_RELIABILITY.llr_pos + scoring.DEFAULT_MRF_RELIABILITY.llr_pos) / (
        1.0 + scoring.GLS_RHO0
    )
    best_expected = scoring.V5_LOGIT_BIAS + listed_twice_gls + scoring.W_NPPES_PRIMARY
    assert best_office["global_logit"] == pytest.approx(best_expected, abs=1e-4)
    # Soft competition gap suppresses the weaker secondary office below the default cutoff.
    weaker_base = scoring.V5_LOGIT_BIAS + listed_twice_gls + scoring.W_NPPES_PRIMARY_ABSENT
    expected_gap = max(0.0, best_expected - weaker_base - scoring.COMPETITION_M0)
    weaker_expected = weaker_base - scoring.COMPETITION_GAMMA * expected_gap
    assert weaker_base > scoring.BELOW_DEFAULT_LOGIT
    assert weaker_office["global_logit"] == pytest.approx(weaker_expected, abs=1e-4)
    assert weaker_office["global_logit"] < weaker_base
    assert weaker_office["confidence_score"] < best_office["confidence_score"]


def _assert_city_only_sets_no_bar(city_office, street_office):
    listed_twice_gls = (scoring.DEFAULT_FHIR_RELIABILITY.llr_pos + scoring.DEFAULT_MRF_RELIABILITY.llr_pos) / (
        1.0 + scoring.GLS_RHO0
    )
    assert city_office["confidence_score"] == 10
    street_logit = scoring.V5_LOGIT_BIAS + listed_twice_gls + scoring.W_NPPES_PRIMARY_ABSENT
    assert street_office["global_logit"] == pytest.approx(street_logit, abs=1e-4)
    assert street_office["confidence_score"] == scoring.score_from_logit(street_logit) >= 45


@pytest.mark.asyncio
async def test_office_margin_matches_exact_and_just_over_boundary():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        best = 2.7 + scoring.W_CMS_DOCTORS
        nearby = 2.7 + scoring.W_CMS_DOCTORS_ABSENT + scoring.GEO_NEAR_BONUS
        rows = await conn.fetch(
            f"""WITH bldg_raw(npi, has_street_row, raw_logit) AS (
                    VALUES (1, true, $1::float8), (1, true, $2::float8), (1, true, $3::float8)
                ), {scoring._BEST_OFFICE_CAP_CTE_SQL.rstrip(",")}
                SELECT v5_logit FROM bldg_scored ORDER BY raw_logit DESC""",
            best,
            nearby,
            nearby - 1e-10,
        )
        assert [row["v5_logit"] for row in rows] == [best, nearby, scoring.BELOW_DEFAULT_LOGIT]
    finally:
        await conn.close()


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
                assert offices[tag]["building_key"] == "100|PARKVIEW|10001"
                assert offices[tag]["distinct_payer_count"] == 2
                assert offices[tag]["distinct_fhir_payer_count"] == offices[tag]["distinct_mrf_only_payer_count"] == 1
                assert offices[tag]["is_hospital_facility"]
                p1 = scoring.DEFAULT_FHIR_RELIABILITY.llr_pos
                p2 = scoring.DEFAULT_MRF_RELIABILITY.llr_pos
                d2 = 1.0 + scoring.GLS_RHO0
                assert json.loads(offices[tag]["payer_positive_logits"]) == pytest.approx(
                    {
                        "ORG:PAYER_ONE": (p1 + p2) / d2 - p2,
                        "ORG:PAYER_TWO": (p1 + p2) / d2 - p1,
                        "_complete_debit": 1,
                    },
                    abs=1e-5,
                )
            _assert_office_below_best_is_capped(offices["49-best"], offices["49-weaker"])
            _assert_city_only_sets_no_bar(offices["50-city"], offices["50-street"])
            _assert_supported_offices({key: office["confidence_score"] for key, office in offices.items()})
            assert offices["40-mail"]["building_key"] == "100|PKVW|10001"
            assert offices["40-mail"]["confidence_score"] == 0
            assert json.loads(offices["40-mail"]["payer_positive_logits"]) == {}
            for npi in range(41, 49):
                assert offices[f"{npi}-practice"]["building_key"] == "100|PKVW|10001"
    finally:
        await conn.close()


def _calibration_rollback_entries(versioned_table: bool) -> list[dict]:
    """Build synthetic calibration entries for legacy unversioned and V11 versioned table rollback tests."""
    version = scoring.SCORING_VERSION if versioned_table else 7
    return [
        {
            "channel": "f",
            "parent_key": parent,
            "n_npis": 7,
            "avg_locs_per_npi": 2.0,
            "p": 0.9,
            "q": 0.1,
            "llr_pos": 1.5,
            "llr_neg": 0.2,
            "scoring_version": version,
            **({"high_rho_peers": {"_family": parent}} if versioned_table else {}),
        }
        for parent in ("parent", "added")
    ]


async def _seed_calibration_rollback_table(reader, schema: str, table: str, versioned_table: bool) -> None:
    """Create and seed an isolated source_stats table for legacy unversioned or V11 versioned tests."""
    await reader.execute(f"""CREATE SCHEMA {schema};
        CREATE TABLE {table}(channel char(1),parent_key text,n_npis bigint,avg_locs_per_npi real,
        sensitivity_p real,false_positive_q real,llr_pos real,llr_neg real,updated_at timestamptz,
        PRIMARY KEY (channel,parent_key));
        INSERT INTO {table}(channel,parent_key,llr_pos) VALUES ('f','parent',0.5),('m','retired',1);
        """)
    if versioned_table:
        await reader.execute(
            f"ALTER TABLE {table} ADD COLUMN scoring_version smallint NOT NULL DEFAULT 5, "
            "ADD COLUMN canonical_parent_key varchar(128), ADD COLUMN covered_states varchar(2)[], "
            "ADD COLUMN high_rho_peers jsonb, ADD COLUMN source_avg_other_families real"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("versioned_table", [False, True])
async def test_source_calibration_visibility_and_rollback(versioned_table):
    """Verify transactional visibility, rollback, and version/metadata enforcement for publish_source_stats."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    writer = database_for_dsn(dsn)
    reader = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    schema = f"weights_{uuid4().hex}"
    table = f"{schema}.address_corroboration_source_stats"
    read = f"SELECT llr_pos FROM {table} WHERE parent_key = 'parent'"
    entries = _calibration_rollback_entries(versioned_table)
    retired = f"SELECT count(*) FROM {table} WHERE parent_key='retired'"
    try:
        await _seed_calibration_rollback_table(reader, schema, table, versioned_table)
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


@pytest.mark.parametrize(
    "owner",
    [
        "ordinary",
        "admitted",
        "candidate",
        "source_query",
        "source_factory",
        "source_publisher",
        "transaction",
        "reader",
        "no_driver",
    ],
)
def test_owned_full_preparation_uses_its_sql_scratch(monkeypatch, owner):
    """Managed preparations, source-policy scopes, bound sessions, and non-driver DBs stay on SQL."""
    monkeypatch.setattr(ordinary, "current", lambda: owner if owner == "ordinary" else None)
    monkeypatch.setattr(phase.candidate_preparation, "current", lambda: owner if owner == "candidate" else None)
    monkeypatch.setattr(phase.candidate_preparation, "has_source_query", lambda: owner == "source_query")
    monkeypatch.setattr(
        phase.source_policy, "_FACTORY", SimpleNamespace(get=lambda: owner if owner == "source_factory" else None)
    )
    monkeypatch.setattr(
        phase.source_policy, "_PUBLISHER", SimpleNamespace(get=lambda: owner if owner == "source_publisher" else None)
    )
    admission = SimpleNamespace(get=lambda: owner if owner == "admitted" else None)
    monkeypatch.setattr(phase.preparation_admission, "_ADMISSION", admission)
    database = SimpleNamespace(
        _transaction_binding=lambda: owner if owner == "transaction" else None,
        _reader_binding=lambda: owner if owner == "reader" else None,
        **({} if owner == "no_driver" else {"acquire_driver": lambda: None}),
    )
    callbacks = SimpleNamespace(database=database, is_env_enabled=lambda *_: True)
    availability = SimpleNamespace(has_building_key_col=True, has_global_logit_col=True)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: pytest.fail("Owned scratch selected Rust"))
    assert phase._resolve_rust_binary(callbacks, availability, None) is None
    assert phase._resolve_rust_binary(callbacks, availability, "affected") is None


def test_eligible_partial_preparation_selects_rust_binary(monkeypatch):
    """Unbound standalone partial refresh selects the compiled Rust scorer binary."""
    monkeypatch.setattr(ordinary, "current", lambda: None)
    monkeypatch.setattr(phase.candidate_preparation, "current", lambda: None)
    monkeypatch.setattr(phase.candidate_preparation, "has_source_query", lambda: False)
    monkeypatch.setattr(phase.source_policy, "_FACTORY", SimpleNamespace(get=lambda: None))
    monkeypatch.setattr(phase.source_policy, "_PUBLISHER", SimpleNamespace(get=lambda: None))
    monkeypatch.setattr(phase.preparation_admission, "_ADMISSION", SimpleNamespace(get=lambda: None))
    database = SimpleNamespace(
        _transaction_binding=lambda: None,
        _reader_binding=lambda: None,
        acquire_driver=lambda: None,
    )
    callbacks = SimpleNamespace(database=database, is_env_enabled=lambda *_: True)
    availability = SimpleNamespace(has_building_key_col=True, has_global_logit_col=True)
    monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: "fake-rust-bin")
    assert phase._resolve_rust_binary(callbacks, availability, "affected_npis") == "fake-rust-bin"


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
        await _install_v9_canon_functions(conn, schema)
        await _create_inputs(conn)
        for name in ("offices", "mrf_address_evidence"):
            await conn.execute(f"CREATE TABLE {schema}.{name} AS TABLE pg_temp.{name}")
        await conn.execute(f"""
            CREATE TABLE {schema}.affected(entity_npi bigint);
            INSERT INTO {schema}.affected VALUES (40);
            CREATE TABLE {schema}.address_corroboration_source_stats(channel text,parent_key text,
                n_npis bigint,llr_pos float8,llr_neg float8,scoring_version smallint,
                canonical_parent_key text,covered_states varchar(2)[],high_rho_peers jsonb,
                source_avg_other_families real);
            CREATE TABLE {schema}.address_corroboration_captive_buildings(
                scoring_version smallint NOT NULL, building_key varchar(128) NOT NULL,
                family_key varchar(128) NOT NULL, state_code varchar(2) NOT NULL DEFAULT '',
                n_family_npis int NOT NULL, n_solo_npis int NOT NULL, avg_other_families real NOT NULL,
                n_anchored int NOT NULL, enrichment_ratio real NOT NULL, kappa_bldg real NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (scoring_version, building_key, family_key));
            INSERT INTO {schema}.address_corroboration_source_stats
            VALUES ('m','ORG:PAYER_TWO',500,4.25,-0.5,{scoring.SCORING_VERSION},
                    NULL,NULL,'{{"_family": "ORG:PAYER_TWO"}}'::jsonb,NULL);
            -- Fit one separate source and leave the office boundary cases at their default weights.
            INSERT INTO {schema}.offices(location_key,npi,entity_type,first_line,zip5,type,address_precision)
            VALUES ('fit',100,'npi','900 OAK ST','10001','practice','street');
            INSERT INTO {schema}.mrf_address_evidence(npi,first_line,postal_code,type,issuer_name)
            VALUES (100,'900 OAK ST','10001','practice','sample source');
            -- A second listing lifts the weaker offices of providers 49 and 50 above the default cut.
            INSERT INTO {schema}.offices(location_key,npi,entity_type,first_line,zip5,type,address_source_mask,address_precision)
            SELECT 'cal-m-' || g, 200 + g, 'npi', g::text || ' CAL ST', '10001', 'primary', 5, 'street'
              FROM generate_series(1, 4) AS g
            UNION ALL
            SELECT 'cal-mn-' || g, 200 + g, 'npi', g::text || ' NOISE LN', '10001', 'practice', 0, 'street'
              FROM generate_series(1, 4) AS g;
            INSERT INTO {schema}.mrf_address_evidence(npi,first_line,postal_code,type,issuer_name)
            SELECT 200 + g, g::text || ' NOISE LN', '10001', 'practice', 'plan-' || payer
              FROM generate_series(1, 3) AS g CROSS JOIN generate_series(1, 6) AS payer;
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
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 100)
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
        assert context_by_key["payer_source_stats"]
        assert all(
            entry["scoring_version"] == scoring.SCORING_VERSION for entry in context_by_key["payer_source_stats"]
        )
        published_weight = 4.25
        first_weight = await writer.scalar(read_weight, location="40-practice")
        other_weight = await writer.scalar(read_weight, location="46-practice")
        assert first_weight > 0 and first_weight != pytest.approx(published_weight)
        assert other_weight > 0
        # A city-only primary sets no bar, so this office keeps the logit its twin at provider 49 loses.
        read_logit = f"SELECT global_logit FROM {schema}.offices WHERE location_key=:location"
        street_logit = await writer.scalar(read_logit, location="50-street")
        weaker_logit = await writer.scalar(read_logit, location="49-weaker")
        assert street_logit > scoring.BELOW_DEFAULT_LOGIT
        assert weaker_logit < scoring.BELOW_DEFAULT_LOGIT
        assert street_logit > weaker_logit
        _assert_supported_offices(dict(await writer.all(f"SELECT location_key,confidence_score FROM {schema}.offices")))
        partial_ctx_by_key: dict = {}
        async with writer.transaction() if bound else nullcontext():
            await native._run_payer_corroboration_phase(
                schema, "offices", context=partial_ctx_by_key, affected_group_table="affected", **options_by_name
            )
        is_rust_used = "entity-address-unified rust v5 payer corroboration" in partial_ctx_by_key.get(
            "phase_timings", {}
        )
        assert is_rust_used is (not bound)
        assert "payer_source_stats" not in partial_ctx_by_key
        assert "payer_source_stats_fitted" not in partial_ctx_by_key
        assert await writer.scalar(read_weight, location="40-practice") == pytest.approx(
            published_weight + 1.50, abs=1e-4
        )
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
                        (2, ("100 PKVW RD", "100 PARKVIEW RD" if npi == 50 else "100 FIRST RD")),
                    )
                    for spelling in spellings
                ],
            )
            aliases = scoring.score_aliases_sql("pg_temp", "offices", config=scoring.AliasSqlConfig())
            assert [
                tuple(office) for office in await conn.fetch(f"SELECT * FROM ({aliases}) a ORDER BY legacy_key")
            ] == [
                (50, "100|FIRSTS|10001", "100|1ST|10001"),
                (50, "100|PKVW|10001", "100|PARKVIEW|10001"),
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


def _correlated_anchor_ctes_sql(haversine_sql):
    """The per-building correlated lookup the shard query used before; kept here as the reference."""
    return f"""
    npi_anchors AS (
        SELECT
            npi,
            COUNT(*) FILTER (WHERE has_cms_doctors)::int AS n_doc_bldgs,
            COUNT(*) FILTER (WHERE has_pecos_ffs)::int AS n_pecos_bldgs,
            bool_or(has_nppes_primary) AS has_pri_any,
            bool_or(has_nppes_primary AND lat IS NOT NULL AND lon IS NOT NULL) AS has_pri_geo,
            bool_or(has_cms_doctors AND lat IS NOT NULL AND lon IS NOT NULL) AS has_doc_geo,
            bool_or(is_org) AS is_org
          FROM stage_buildings_raw
         GROUP BY npi
    ),
    anchor_geos AS (
        SELECT
            s.npi,
            s.lat AS alat,
            s.lon AS alon
          FROM stage_buildings_raw AS s
          JOIN npi_anchors AS na ON na.npi = s.npi
         WHERE s.lat IS NOT NULL AND s.lon IS NOT NULL
           AND ((na.has_pri_geo AND s.has_nppes_primary)
                OR (NOT na.has_pri_geo AND na.has_doc_geo AND s.has_cms_doctors)
                OR (NOT na.has_pri_geo AND NOT na.has_doc_geo AND s.has_pecos_ffs))
    ),
    stage_buildings AS (
        SELECT
            sb.*,
            CASE WHEN COALESCE(na.has_pri_geo, false) THEN sb.has_nppes_primary
                 WHEN COALESCE(na.has_doc_geo, false) THEN (sb.has_cms_doctors AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL)
                 ELSE (sb.has_pecos_ffs AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL) END AS is_anchor,
            (
                SELECT MIN({haversine_sql})
                  FROM anchor_geos AS ag
                 WHERE ag.npi = sb.npi
                   AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL
            ) AS min_dist_mi
          FROM stage_buildings_raw AS sb
          LEFT JOIN npi_anchors AS na ON na.npi = sb.npi
    ),
    npi_primary_states AS (
        SELECT
            npi,
            ARRAY_AGG(DISTINCT bldg_state) FILTER (WHERE bldg_state IS NOT NULL) AS primary_states
          FROM stage_buildings_raw
         WHERE has_nppes_primary
         GROUP BY npi
    ),"""


_PRIMARY, _DOCTORS = scoring.NPPES_SOURCE_BIT, scoring.CMS_DOCTORS_SOURCE_BIT
# One degree of latitude is about 69.09 miles; offsets put offices in every distance band.
_GEO_OFFICES = (
    # Provider 70: the registry primary has coordinates, so only it anchors distances.
    ("70-primary", 70, "1 MAIN ST", "primary", _PRIMARY, 40.0, -75.0, "PA"),
    ("70-near", 70, "2 MAIN ST", "practice", 0, 40.05, -75.0, "PA"),
    # No row has (40.05, -82). Resolve equal latitudes by longitude.
    ("70-cross", 70, "2 MAIN ST", "practice", 0, 41.5, -82.0, "NY"),
    ("70-tie", 70, "2 MAIN ST", "practice", 0, 40.05, -72.0, "PA"),
    ("70-mail-copy", 70, "2 MAIN ST", "mail", 0, 35.0, -90.0, "WY"),
    ("70-mid", 70, "3 MAIN ST", "practice", 0, 40.5, -75.0, "PA"),
    ("70-far", 70, "4 MAIN ST", "practice", _DOCTORS, 41.5, -75.0, "NY"),
    ("70-beyond", 70, "5 MAIN ST", "practice", 0, 43.0, -75.0, "NY"),
    ("70-no-coordinates", 70, "6 MAIN ST", "practice", 0, None, None, "NY"),
    ("70-mail", 70, "7 MAIN ST", "mail", 0, 40.0, -75.0, "PA"),
    # No complete point. Only valid non-mail states contribute to the fallback.
    ("70-lat", 70, "8 MAIN ST", "practice", 0, 41.0, None, "OH"),
    ("70-lon", 70, "8 MAIN ST", "practice", 0, None, -75.0, "pa"),
    ("70-outside-lat", 70, "8 MAIN ST", "practice", 0, -91.0, -75.0, "PA"),
    ("70-outside-lon", 70, "8 MAIN ST", "practice", 0, 40.0, 181.0, "PA"),
    ("70-not-a-point", 70, "8 MAIN ST", "practice", 0, float("nan"), -75.0, "PA"),
    ("70-invalid", 70, "8 MAIN ST", "practice", 0, None, None, "Z!"),
    ("70-blank", 70, "8 MAIN ST", "practice", 0, None, None, " "),
    ("70-state-mail", 70, "8 MAIN ST", "mail", 0, None, None, "WY"),
    ("70-no-state", 70, "9 MAIN ST", "practice", 0, None, None, None),
    ("70-short-state", 70, "9 MAIN ST", "practice", 0, None, None, "Z"),
    # Provider 71: the primary has no coordinates, so CMS doctors offices anchor instead.
    ("71-primary", 71, "10 OAK AVE", "primary", _PRIMARY, None, None, "OH"),
    ("71-doctors-a", 71, "11 OAK AVE", "practice", _DOCTORS, 39.0, -82.0, "OH"),
    ("71-doctors-b", 71, "12 OAK AVE", "practice", _DOCTORS, 39.8, -82.0, "OH"),
    ("71-other", 71, "13 OAK AVE", "practice", 0, 39.5, -82.0, "OH"),
    ("71-doctors-missing", 71, "14 OAK AVE", "practice", _DOCTORS, None, None, "NY"),
    # Provider 72: no anchor at all.
    ("72-a", 72, "20 ELM ST", "practice", 0, 35.0, -90.0, "TN"),
    ("72-b", 72, "21 ELM ST", "practice", 0, None, None, "TN"),
    # Provider 73: its only anchor is far away, while provider 70's anchor is next door.
    ("73-primary", 73, "30 PINE RD", "primary", _PRIMARY, 30.0, -100.0, "TX"),
    ("73-primary-copy", 73, "30 PINE RD", "practice", 0, None, None, "TX"),
    ("73-other", 73, "31 PINE RD", "practice", 0, 40.0, -75.01, "PA"),
)


def _stage_buildings_sql(anchor_ctes_sql):
    config = scoring.ShardCorroborationSqlConfig(shards=1, shard=0)
    haversine_sql, _geo_logit_sql = scoring._shard_geo_logit_sql()
    empty_payer_aggs = (
        " fhir_agg AS (SELECT NULL::bigint AS npi, NULL::varchar(128) AS building_key, "
        "0::int AS distinct_fhir_payer_count, 0::int AS positive_fhir_payer_count WHERE false), "
        "mrf_only_agg AS (SELECT NULL::bigint AS npi, NULL::varchar(128) AS building_key, "
        "0::int AS distinct_mrf_only_payer_count, 0::int AS positive_mrf_only_payer_count WHERE false), "
    )
    return (
        scoring._shard_stage_rows_cte_sql("pg_temp", "offices", config)
        + "stage_rows AS (SELECT *, base_building_key AS building_key FROM stage_rows_raw),"
        + scoring._shard_office_ctes_sql()
        + empty_payer_aggs
        + anchor_ctes_sql(haversine_sql)
        + " probe AS (SELECT 1) SELECT npi, building_key, is_anchor, min_dist_mi, lat, lon, bldg_state "
        + "FROM stage_buildings ORDER BY 1, 2"
    )


async def _load_geo_offices(conn, rows):
    await conn.executemany(
        """INSERT INTO offices(location_key,entity_type,npi,first_line,zip5,type,address_source_mask,
        lat,long,state_code,address_precision) VALUES ($1,'npi',$2,$3,'10001',$4,$5,$6,$7,$8,'street')""",
        rows,
    )


def _build_correlated_v10_anchors_sql(orig_builder, consts, haversine_sql):
    """Build correlated per-building distance lookup reference for the active V10 anchor CTE builder."""
    base = orig_builder(consts, haversine_sql)
    set_based = f"""
    building_distances AS (
        SELECT sb.npi, sb.building_key, MIN({haversine_sql}) AS min_dist_mi
          FROM stage_buildings_raw AS sb
          JOIN anchor_geos AS ag ON ag.npi = sb.npi
         WHERE sb.lat IS NOT NULL AND sb.lon IS NOT NULL
         GROUP BY sb.npi, sb.building_key
    ),"""
    correlated = f"""
    building_distances AS (
        SELECT sb.npi, sb.building_key,
               (
                   SELECT MIN({haversine_sql})
                     FROM anchor_geos AS ag
                    WHERE ag.npi = sb.npi
                      AND sb.lat IS NOT NULL AND sb.lon IS NOT NULL
               ) AS min_dist_mi
          FROM stage_buildings_raw AS sb
    ),"""
    assert set_based in base
    return base.replace(set_based, correlated, 1)


@pytest.mark.asyncio
async def test_set_based_anchor_distance_matches_correlated_reference(monkeypatch):
    """One grouped join per shard gives every office the distance the per-office lookup gave."""
    from process import address_corroboration_v11 as v11

    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    config = scoring.ShardCorroborationSqlConfig(shards=1, shard=0)
    update_sql = scoring.apply_payer_corroboration_shard_sql("pg_temp", "offices", "credits", config=config)
    orig_anchor_builder = v11._post_revocation_anchor_ctes_sql
    with monkeypatch.context() as patched:
        patched.setattr(
            v11,
            "_post_revocation_anchor_ctes_sql",
            lambda consts, haversine_sql: _build_correlated_v10_anchors_sql(orig_anchor_builder, consts, haversine_sql),
        )
        reference_sql = scoring.apply_payer_corroboration_shard_sql("pg_temp", "offices", "credits", config=config)
    assert update_sql != reference_sql
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        async with conn.transaction():
            await _install_v9_canon_functions(conn, "pg_temp")
            await conn.execute(_OFFICES_DDL)
            await _load_geo_offices(conn, _GEO_OFFICES)
            await conn.execute(scoring.prepare_payer_corroboration_table_sql("pg_temp", "credits", unlogged=False))
            buildings = await conn.fetch(_stage_buildings_sql(scoring._shard_anchor_ctes_sql))
            assert buildings == await conn.fetch(_stage_buildings_sql(_correlated_anchor_ctes_sql))
            distance_by_building = {building["building_key"]: building["min_dist_mi"] for building in buildings}
            by_key = {building["building_key"]: building for building in buildings}
            point = by_key["2|MAIN|10001"]
            assert (point["lat"], point["lon"]) == pytest.approx((40.05, -75.0))
            fallback = by_key["8|MAIN|10001"]
            assert (fallback["lat"], fallback["lon"], fallback["bldg_state"]) == (None, None, "PA")
            assert by_key["9|MAIN|10001"]["bldg_state"] is None
            assert by_key["14|OAK|10001"]["is_anchor"] is False
            assert sum(distance is None for distance in distance_by_building.values()) == 7
            assert distance_by_building["1|MAIN|10001"] == 0.0
            assert distance_by_building["13|OAK|10001"] == pytest.approx(0.3 * 69.09, rel=1e-3)
            assert distance_by_building["31|PINE|10001"] > 1000

            plan = "\n".join(line[0] for line in await conn.fetch("EXPLAIN (COSTS OFF) " + update_sql))
            ref_plan = "\n".join(line[0] for line in await conn.fetch("EXPLAIN (COSTS OFF) " + reference_sql))
            assert "SubPlan" not in plan
            assert "SubPlan" in ref_plan
            await conn.execute("CREATE TEMP TABLE unscored AS TABLE offices")
            await conn.execute(update_sql)
            await conn.execute("ALTER TABLE offices RENAME TO scored; CREATE TEMP TABLE offices AS TABLE unscored")
            await conn.execute(reference_sql)
            # Compare every column with PostgreSQL's equality for NaN inputs.
            assert not await conn.fetch(
                """(TABLE scored EXCEPT ALL TABLE offices)
                   UNION ALL (TABLE offices EXCEPT ALL TABLE scored)"""
            )
            assert await conn.fetchval("SELECT count(DISTINCT global_logit) FROM scored") > 5
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_geo_scores_match_rust_across_input_orders_and_shards(tmp_path):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    binary = scoring.resolve_rust_scorer_binary()
    if not dsn or binary is None:
        pytest.skip("requires a PostgreSQL test DSN and address scorer")
    await rust_runner._require_scorer_protocol(binary)
    config = scoring.ShardCorroborationSqlConfig(shards=1, shard=0)
    update = scoring.apply_payer_corroboration_shard_sql("pg_temp", "offices", "credits", config=config)
    export = scoring.copy_stage_export_sql("pg_temp", "offices")
    conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        async with conn.transaction():
            await _install_v9_canon_functions(conn, "pg_temp")
            await conn.execute(_OFFICES_DDL)
            await conn.execute(scoring.prepare_payer_corroboration_table_sql("pg_temp", "credits", unlogged=False))
            expected = None
            for order, shards in (("ASC", 1), ("DESC", 2)):
                await conn.execute("TRUNCATE offices")
                await _load_geo_offices(conn, sorted(_GEO_OFFICES, reverse=order == "DESC"))
                command = rust_runner.RustScorerCommandConfig(
                    stage_path=tmp_path / f"{order}.tsv",
                    work_dir=tmp_path / order,
                    scores_out=tmp_path / f"{order}-scores.tsv",
                    shards=shards,
                    threads=1,
                )
                await rust_runner._copy_query_to_file(
                    conn, f"{export} ORDER BY t.location_key {order}", command.stage_path
                )
                await rust_runner._execute_rust_scorer(rust_runner.build_rust_scorer_command(binary, command))
                await conn.execute(update)
                scores = await conn.fetch(
                    """SELECT location_key, building_key, confidence_score, confidence_tier, global_logit
                       FROM offices ORDER BY location_key COLLATE "C" """
                )
                if expected is not None:
                    assert scores == expected
                expected = scores
                lines = command.scores_out.read_text(encoding="utf-8").splitlines()
                for sql_score, line in zip(scores, sorted(lines), strict=True):
                    fields = line.split("\t")
                    assert (fields[0], fields[1], int(fields[10]), int(fields[11])) == tuple(sql_score)[:4]
                    assert float(fields[9]) == pytest.approx(sql_score["global_logit"], abs=1e-5)
    finally:
        await conn.close()
