# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import importlib
import json
import os
from pathlib import Path

import pytest

from db.models import EntityAddressUnified, db
from process import entity_address_archive_fill as archive_fill
from process.ext import address_batch_stage as stage
from process.ext import address_canon
from process.ext.address_canon import migrate_legacy_archive_to_v2, resolve_into_archive, stamp_address_keys
from process.ext.utils import make_class

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures"
entity_address_unified = importlib.import_module("process.entity_address_unified")
facility_anchors = importlib.import_module("process.facility_anchors")


def _requires_test_database():
    database = os.getenv("HLTHPRT_DB_DATABASE", "")
    if "test" not in database:
        pytest.skip("DB-backed address canonical test requires a disposable test database")


def _golden_cases():
    payload = json.loads((FIXTURE_DIR / "address_canonical_golden.json").read_text())
    return list(payload["explicit_cases"])


async def _archive_v2_rows(schema):
    rows = await db.all(
        f"""
        SELECT
            address_key::text AS address_key,
            identity_key,
            premise_key::text AS premise_key,
            line1_norm,
            unit_norm,
            city_norm,
            state_code,
            zip5,
            zip4,
            country_code,
            first_line,
            second_line,
            city_name,
            state_name,
            postal_code,
            source_bits,
            display_priority
        FROM {schema}.address_archive_v2
        ORDER BY address_key;
        """
    )
    return [dict(row._mapping) for row in rows]


def _resolve_stats_projection(stats):
    reason_counts_by_name = {
        key: value for key, value in stats.reason_buckets.items() if not key.startswith("canonical_materializer_")
    }
    return {
        "staged": stats.staged,
        "distinct_keys": stats.distinct_keys,
        "inserted": stats.inserted,
        "provenance_updates": stats.provenance_updates,
        "null_key_rows": stats.null_key_rows,
        "eligible_key_rows": stats.eligible_key_rows,
        "eligible_null_key_rows": stats.eligible_null_key_rows,
        "reason_buckets": reason_counts_by_name,
        "gate_violations": stats.gate_violations,
    }


def _canonical_stage_field_map():
    return {
        "first_line": "first_line",
        "second_line": "second_line",
        "city": "city",
        "state": "state",
        "zip": "zip_code",
        "country": "COALESCE(NULLIF(country, ''), 'US')",
    }


async def _reset_canonical_stage(schema, stage_table, values_sql):
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {schema};")
    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid,
            first_line text,
            second_line text,
            city text,
            state text,
            zip_code text,
            country text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table}
            (first_line, second_line, city, state, zip_code, country)
        VALUES
            {values_sql};
        """
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_checksum_bridge_primary_key_is_checksum_only():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")

    columns = await db.all(
        """
        SELECT a.attname
          FROM pg_index i
          JOIN pg_class t ON t.oid = i.indrelid
          JOIN pg_namespace n ON n.oid = t.relnamespace
          JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(i.indkey)
         WHERE n.nspname = :schema
           AND t.relname = 'address_checksum_map'
           AND i.indisprimary
         ORDER BY array_position(i.indkey, a.attnum);
        """,
        schema=schema,
    )

    assert [row[0] for row in columns] == ["checksum"]


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_is_parallel_safe():
    """Verify address canonical sql functions are immutable parallel safe and pub28 backed."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    source_rows = await db.all(
        """
        SELECT p.proname, p.provolatile::text AS provolatile, p.proparallel::text AS proparallel
          FROM pg_proc p
          JOIN pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = :schema
           AND p.proname = ANY(:names)
         ORDER BY p.proname;
        """,
        schema=schema,
        names=[
            "addr_key_from_identity_v1",
            "addr_space_norm_v1",
            "addr_state_code_v1",
            "addr_street_norm_v1",
            "addr_street_token_norm_v1",
            "addr_floor_value_norm_v1",
            "addr_strip_duplicate_tail_unit_v1",
            "addr_repeated_bare_line2_unit_v1",
            "addr_unit_norm_v1",
            "addr_unit_prefix_v1",
            "addr_unit_range_required_v1",
            "addr_unit_value_valid_v1",
        ],
    )
    function_flags_by_name = {
        source_row.proname: (source_row.provolatile, source_row.proparallel) for source_row in source_rows
    }

    assert function_flags_by_name
    assert all(canonical_value == ("i", "s") for canonical_value in function_flags_by_name.values())
    assert await db.scalar(f"SELECT {schema}.addr_state_code_v1('Puerto Rico');") == "PR"
    assert await db.scalar(f"SELECT {schema}.addr_state_code_v1('Armed Forces Pacific');") == "AP"
    assert await db.scalar(f"SELECT {schema}.addr_state_code_v1('calif');") is None
    assert await db.scalar(f"SELECT {schema}.addr_zip5_norm_v1('2138');") == "02138"
    assert await db.scalar(f"SELECT {schema}.addr_country_code_v1('canada');") == "CANADA"
    assert await db.scalar(f"SELECT {schema}.addr_country_code_v1('Usa');") == "US"


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_pub28_street_normalization():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('11 Noreste Turnpike', '');") == "11netpke"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('12 County Underpass', '');") == "12countyupas"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('100 Florida Ave Fl 2', '');") == "100floridaave"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('100 Fleet St Fl 2', '');") == "100fleetst"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('200 14 St', '');") == await db.scalar(
        f"SELECT {schema}.addr_street_norm_v1('200 14th St', '');"
    )
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('200 14h St', '');") == await db.scalar(
        f"SELECT {schema}.addr_street_norm_v1('200 14th St', '');"
    )
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('200 First Ave', '');") == await db.scalar(
        f"SELECT {schema}.addr_street_norm_v1('200 1st Ave', '');"
    )
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('1200 First Street, NE', '');") == await db.scalar(
        f"SELECT {schema}.addr_street_norm_v1('1200 1ST ST NE', '');"
    )
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('200 Saint Clair Ave', '');") == await db.scalar(
        f"SELECT {schema}.addr_street_norm_v1('200 St Clair Ave', '');"
    )
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St Ste 200', 'Apt 5');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St Ste 200', 'Suite');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St Ste 200', 'Suite');") == "ste200"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St Ste 200', 'West Wing');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St Ste 200', 'West Wing');") == "ste200"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St Suite 100', 'Suite 100');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St Suite 100', 'Suite 100');") == "ste100"
    assert await db.scalar(f"SELECT {schema}.addr_repeated_bare_line2_unit_v1('2227 HALTOM RD STE F', 'F');") == "stef"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('2227 HALTOM RD STE F', 'F');") == "2227haltomrd"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('2227 HALTOM RD STE F', 'F');") == "stef"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('209 S HOUSTON AVE DEPT', 'DEPARTMENT');") == ""
    assert (
        await db.scalar(f"SELECT {schema}.addr_street_norm_v1('209 S HOUSTON AVE DEPT', 'DEPARTMENT');")
        == "209shoustonavedept"
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_duplicate_unit_identity():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '2227 HALTOM RD STE F', 'F', 'HALTOM CITY', 'TX', '76117', 'US'
        );
        """
    ) == await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '2227 HALTOM RD STE F', '', 'HALTOM CITY', 'TX', '76117', 'US'
        );
        """
    )
    assert await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '123 Main St Suite 100',
            'Suite 100',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    ) == await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '123 Main St',
            'Suite 100',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    )
    assert (
        await db.scalar(
            f"SELECT {schema}.addr_identity_key_v1('123 Main St 1st Fl', '1st Floor', 'Austin', 'TX', '78701', 'US');"
        )
        == "v2|123mainst|fl1||TX|78701|US|street"
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_building_unit_identity():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '7281 E EARLL DR STE 1 BLDG A',
            'Ste 1 Bldg A',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    ) == await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '7281 E EARLL DR STE 1 BLDG A',
            '',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    )
    assert (
        await db.scalar(f"SELECT {schema}.addr_street_norm_v1('7281 E EARLL DR STE 1 BLDG A', 'Ste 1 Bldg A');")
        == "7281eearlldr"
    )
    assert (
        await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('7281 E EARLL DR STE 1 BLDG A', 'Ste 1 Bldg A');")
        == "bldgaste1"
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_office_unit_identity():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '1623 3rd Ave Ste 201 Ofc 5',
            'Ste 201 Ofc 5',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    ) == await db.scalar(
        f"""
        SELECT {schema}.addr_identity_key_v1(
            '1623 3rd Ave Ste 201 Ofc 5',
            '',
            'Austin',
            'TX',
            '78701',
            'US'
        );
        """
    )
    assert (
        await db.scalar(f"SELECT {schema}.addr_street_norm_v1('1623 3rd Ave Ste 201 Ofc 5', 'Ste 201 Ofc 5');")
        == "16233ave"
    )
    assert (
        await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('1623 3rd Ave Ste 201 Ofc 5', 'Ste 201 Ofc 5');")
        == "ofc5ste201"
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_unit_token_normalization():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('100 Main Street Basement', '');") == "bsmt"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('100 Main Street', 'Penthouse');") == "ph"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St Ste 200', 'Apt 5');") == "apt5ste200"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St', 'Suite E');") == "stee"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St', 'Suite E');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St', 'Suite 200 A');") == "ste200a"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St STE 310 D', '');") == "ste310d"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St', '2nd Floor');") == "fl2"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('123 Main St', 'Second Fl');") == "fl2"
    assert await db.scalar(f"SELECT {schema}.addr_street_norm_v1('123 Main St 1st Fl', '');") == "123mainst"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('100 Main Street', 'Suite Road');") == ""
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('100 Main Street', 'Unit 200 A');") == "unit200a"
    assert await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('100 Main Street', 'Dept 200 A');") == ""
    assert (
        await db.scalar(f"SELECT {schema}.addr_unit_norm_v1('27 Dr Mellichamp Dr' || chr(160) || 'Ste 100', '');")
        == "ste100"
    )
    assert (
        await db.scalar(f"SELECT {schema}.addr_street_norm_v1('27 Dr Mellichamp Dr' || chr(160) || 'Ste 100', '');")
        == "27drmellichampdr"
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_sql_identity_edge_cases():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    assert (
        await db.scalar(
            f"""
            SELECT {schema}.addr_identity_key_v1(
                '27 Dr Mellichamp Dr' || chr(160) || 'Ste 100',
                '',
                'BLUFFTON',
                'SC',
                '29910',
                'US'
            );
            """
        )
        == "v2|27drmellichampdr|ste100||SC|29910|US|street"
    )
    assert (
        await db.scalar(
            f"""
            SELECT {schema}.addr_identity_key_v1(
                'DEPARTMENT 1234',
                '',
                'KNOXVILLE',
                'TN',
                '37995',
                'US'
            );
            """
        )
        == "v2||dept1234|knoxville|TN|37995|US|city_zip"
    )
    assert (
        await db.scalar(
            f"""
            SELECT {schema}.addr_key_v1(
                '27 Dr Mellichamp Dr' || chr(160) || 'Ste 100',
                '',
                'BLUFFTON',
                'SC',
                '29910',
                'US'
            )::text;
            """
        )
        == "3e3ea29f-8c26-17ba-dcc8-74424e66fd32"
    )
    assert (
        await db.scalar(
            f"SELECT {schema}.addr_identity_key_v1('1 Burrard Street', '', 'Vancouver', 'British Columbia', 'V6B 2W9', 'canada');"
        )
        is None
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_address_archive_v2_state_code_rejects_unmapped_values():
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")

    max_length = await db.scalar(
        """
        SELECT character_maximum_length
          FROM information_schema.columns
         WHERE table_schema = :schema
           AND table_name = 'address_archive_v2'
           AND column_name = 'state_code';
        """,
        schema=schema,
    )

    assert int(max_length) >= 32
    assert await db.scalar(f"SELECT {schema}.addr_state_code_v1('CALIFORNIA (CA)');") is None


async def _prepare_stamp_resolve_fixture(schema, stage_table):
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {schema};")
    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid, first_line text, second_line text,
            city text, state text, zip_code text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table} (
            first_line, second_line, city, state, zip_code
        )
        VALUES
            ('123 Main Street', 'Suite 200', 'Miami', 'Florida', '33156-2814'),
            ('123 MAIN ST STE 200', NULL, 'MIAMI', 'FL', '33156'),
            ('123 Main Street', 'Suite 310', 'Miami', 'FL', '33156');
        """
    )


async def _assert_initial_archive_resolution(schema, stage_table, stamped, stats):
    archive_rows = int(await db.scalar(f"SELECT count(*) FROM {schema}.address_archive_v2;") or 0)
    stage_keys = int(await db.scalar(f"SELECT count(DISTINCT address_key) FROM {schema}.{stage_table};") or 0)
    source_bits = await db.all(f"SELECT DISTINCT source_bits FROM {schema}.address_archive_v2 ORDER BY source_bits;")
    assert (stamped, stage_keys, archive_rows) == (3, 2, 2)
    assert (stats.staged, stats.distinct_keys, stats.inserted) == (3, 2, 2)
    assert stats.null_key_rows == stats.eligible_null_key_rows == 0
    assert stats.eligible_key_rows == 3
    assert stats.gate_violations == ()
    assert stats.reason_buckets["missing_zip"] == 0
    assert stats.reason_buckets["missing_state"] == 0
    assert stats.reason_buckets["unit_conflicts"] == 1
    assert [source_row[0] for source_row in source_bits] == [2]
    premise_keys = int(
        await db.scalar(f"SELECT count(*) FROM {schema}.address_archive_v2 WHERE premise_key IS NOT NULL;") or 0
    )
    assert premise_keys == 2


async def _assert_existing_archive_rows_skip_formatting(
    schema,
    stage_table,
    monkeypatch,
):
    guard_function = "addr_formatted_address_existing_row_guard"
    await db.status(
        f"""
        CREATE FUNCTION {schema}.{guard_function}(
            first_line text,
            second_line text,
            city_name text,
            state_name text,
            postal_code text,
            country_code text
        )
        RETURNS text
        LANGUAGE plpgsql
        IMMUTABLE
        AS $function$
        BEGIN
            RAISE EXCEPTION 'existing archive row was formatted';
        END
        $function$;
        """
    )
    try:
        with monkeypatch.context() as patch:
            patch.setattr(address_canon, "ADDRESS_FORMAT_FUNCTION", guard_function)
            stats = await resolve_into_archive(
                stage_table,
                {**_canonical_stage_field_map(), "country": "'US'"},
                source_bit=2,
                priority=1,
                schema=schema,
            )
    finally:
        await db.status(f"DROP FUNCTION {schema}.{guard_function}(text, text, text, text, text, text);")
    assert stats.inserted == stats.provenance_updates == 0


async def _assert_archive_resolution_reruns(schema, stage_table, progress_events):
    field_map = {
        **_canonical_stage_field_map(),
        "country": "'US'",
    }
    same_source_stats = await resolve_into_archive(stage_table, field_map, source_bit=2, priority=1, schema=schema)
    assert same_source_stats.inserted == same_source_stats.provenance_updates == 0
    assert same_source_stats.gate_sample_rows == []
    rerun_stats = await resolve_into_archive(stage_table, field_map, source_bit=4, priority=0, schema=schema)
    source_bits_after = await db.all(
        f"SELECT DISTINCT source_bits FROM {schema}.address_archive_v2 ORDER BY source_bits;"
    )
    display_priority = int(await db.scalar(f"SELECT min(display_priority) FROM {schema}.address_archive_v2;"))
    assert rerun_stats.inserted == 0
    assert rerun_stats.provenance_updates == 2
    assert len(rerun_stats.gate_sample_rows) == 2
    assert {gate_sample["source_bits"] for gate_sample in rerun_stats.gate_sample_rows} == {6}
    assert {gate_sample["unit_norm"] for gate_sample in rerun_stats.gate_sample_rows} == {
        "ste200",
        "ste310",
    }
    assert [source_row[0] for source_row in source_bits_after] == [6]
    assert display_priority == 0
    phases = {event.get("phase") for event in progress_events}
    assert {"address key stamping", "address archive resolve"} <= phases
    assert any(
        event.get("source") == "address-canonical" and event.get("unit") == "shard" and event.get("total") == 2
        for event in progress_events
    )
    messages = {event.get("message") for event in progress_events}
    assert "canonical address archive resolved" in messages
    assert "canonical address gate passed" in messages


@pytest.mark.asyncio(loop_scope="session")
async def test_stamp_and_resolve_addresses_into_archive_v2(monkeypatch):
    """Verify stamp and resolve addresses into archive v2."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_test"
    progress_events = []
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress_events.append(payload))

    await _prepare_stamp_resolve_fixture(schema, stage_table)
    field_map = {**_canonical_stage_field_map(), "country": "'US'"}
    stamped = await stamp_address_keys(
        stage_table,
        field_map,
        schema=schema,
        shards=2,
    )
    stats = await resolve_into_archive(
        stage_table,
        field_map,
        source_bit=2,
        priority=1,
        schema=schema,
    )
    await _assert_initial_archive_resolution(schema, stage_table, stamped, stats)
    await _assert_existing_archive_rows_skip_formatting(schema, stage_table, monkeypatch)
    await _assert_archive_resolution_reruns(schema, stage_table, progress_events)


@pytest.mark.asyncio(loop_scope="session")
async def test_rust_materialized_resolve_matches_sql_resolve(monkeypatch):
    """Verify rust materialized resolve matches sql resolve."""
    _requires_test_database()
    if address_canon._ptg2_rust_scanner_binary() is None:
        pytest.skip("Rust ptg2_scanner binary is required for address materialization parity")

    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_rust_materialize_test"
    field_map = _canonical_stage_field_map()
    await _reset_canonical_stage(
        schema,
        stage_table,
        """
        ('27 Dr Mellichamp Dr' || chr(160) || 'Ste 100', NULL, 'BLUFFTON', 'SC', '29910', 'US'),
        ('123 Main Street', 'Suite 200', 'Miami', 'Florida', '33156-2814', 'US'),
        ('123 MAIN ST STE 200', NULL, 'MIAMI', 'FL', '33156', 'US'),
        ('123 Main Street', 'Suite 310', 'Miami', 'FL', '33156', 'US'),
        ('No State Road', NULL, 'Austin', NULL, '78701', 'US'),
        ('Foreign Road', NULL, 'Vancouver', 'British Columbia', 'V6B 2W9', 'Canada')
        """,
    )
    await stamp_address_keys(stage_table, field_map, schema=schema, shards=2)

    monkeypatch.setenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, "false")
    sql_stats = await resolve_into_archive(
        stage_table,
        field_map,
        source_bit=2,
        priority=1,
        schema=schema,
    )
    sql_rows = await _archive_v2_rows(schema)

    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    monkeypatch.setenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, "true")
    rust_stats = await resolve_into_archive(
        stage_table,
        field_map,
        source_bit=2,
        priority=1,
        schema=schema,
    )
    rust_rows = await _archive_v2_rows(schema)

    assert sql_stats.reason_buckets["canonical_materializer_rust"] == 0
    assert sql_stats.reason_buckets["canonical_materializer_sql"] == 1
    assert rust_stats.reason_buckets["canonical_materializer_rust"] == 1
    assert rust_stats.reason_buckets["canonical_materializer_sql"] == 0
    assert (
        rust_stats.reason_buckets["canonical_materialized_key_rows"]
        == sql_stats.reason_buckets["canonical_materialized_key_rows"]
        == 5
    )
    assert _resolve_stats_projection(rust_stats) == _resolve_stats_projection(sql_stats)
    assert rust_rows == sql_rows


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_aborts_when_stamped_key_disagrees_with_identity(monkeypatch):
    """Verify resolve aborts when stamped key disagrees with identity."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stale_stamp_test"
    progress_events = []
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress_events.append(payload))

    stale_key = address_canon.address_key_v1("999 Old Road", "", "Miami", "FL", "33156", "US")
    expected_key = address_canon.address_key_v1("123 Main Street", "Suite 200", "Miami", "FL", "33156", "US")

    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid,
            first_line text,
            second_line text,
            city text,
            state text,
            zip_code text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table} (address_key, first_line, second_line, city, state, zip_code)
        VALUES (:address_key, '123 Main Street', 'Suite 200', 'Miami', 'FL', '33156');
        """,
        address_key=stale_key,
    )

    with pytest.raises(RuntimeError, match="Stamped canonical address key does not match identity_key") as exc:
        await resolve_into_archive(
            stage_table,
            {
                "first_line": "first_line",
                "second_line": "second_line",
                "city": "city",
                "state": "state",
                "zip": "zip_code",
                "country": "'US'",
            },
            source_bit=2,
            priority=1,
            schema=schema,
        )
    assert str(stale_key) in str(exc.value)
    assert str(expected_key) in str(exc.value)
    assert int(await db.scalar(f"SELECT count(*) FROM {schema}.address_archive_v2;") or 0) == 0
    assert any(
        event.get("source") == "address-canonical"
        and event.get("status") == "failed"
        and event.get("message") == "stamped canonical address key mismatch"
        for event in progress_events
    )


async def _prepare_legacy_archive_fixture(schema: str, legacy_table: str) -> None:
    """Create the deterministic legacy archive migration fixture."""
    await db.status(f"DROP TABLE IF EXISTS {schema}.{legacy_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{legacy_table} (
            checksum bigint,
            first_line text,
            second_line text,
            city_name text,
            state_name text,
            postal_code text,
            country_code text,
            telephone_number text,
            fax_number text,
            formatted_address text,
            lat numeric(11,8),
            long numeric(11,8),
            date_added date,
            place_id text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{legacy_table} (
            checksum, first_line, second_line, city_name, state_name, postal_code,
            country_code, formatted_address, lat, long, date_added, place_id
        )
        VALUES
            (10, '123 Main Street', 'Suite 200', 'Miami', 'FL', '33156', 'US',
             'old geocode', 25.76100000, -80.19100000, '2024-01-01', NULL),
            (11, '123 MAIN ST STE 200', NULL, 'MIAMI', 'Florida', '33156-2814', 'US',
             'new geocode', 25.76200000, -80.19200000, '2025-01-01', 'place-new'),
            (20, '500 Collision Road', 'Suite 1', 'Austin', 'TX', '78701', 'US',
             'collision one', 30.27100000, -97.74100000, '2024-02-01', 'place-c1'),
            (20, '500 Collision Road', 'Suite 2', 'Austin', 'TX', '78701', 'US',
             'collision two', 30.27200000, -97.74200000, '2024-02-02', 'place-c2'),
            (30, 'No State Road', NULL, 'Austin', NULL, '78701', 'US',
             'non keyable', 30.27300000, -97.74300000, '2024-03-01', 'place-missing');
        """
    )


def _assert_legacy_archive_stats(stats) -> None:
    assert stats.legacy_rows == 5
    assert stats.keyable_rows == 4
    assert stats.non_keyable_rows == 1
    assert stats.upserted_rows == 3
    assert stats.inserted_rows == 3
    assert stats.updated_rows == 0
    assert stats.checksum_map_rows == 2
    assert stats.checksum_collision_rows == 2
    assert stats.checksum_collision_checksums == 1
    assert stats.represented_missing_keys == 0
    assert stats.legacy_geocoded_keys == 3
    assert stats.geocoded_missing_keys == 0
    assert stats.sample_rows


async def _assert_legacy_archive_output(schema: str) -> None:
    winner = await db.first(
        f"""
        SELECT formatted_address, formatted_address_version,
               formatted_address_source, lat, long, place_id,
               source_bits, display_priority
          FROM {schema}.address_archive_v2
         WHERE line1_norm = '123mainst'
           AND unit_norm = 'ste200';
        """
    )
    assert winner is not None
    assert winner.formatted_address == ("123 Main Street, Suite 200, Miami, Florida 33156-2814")
    assert int(winner.formatted_address_version) == 2
    assert winner.formatted_address_source == "canonical_v2"
    assert str(winner.place_id) == "place-new"
    assert int(winner.source_bits) & 1 == 1
    assert int(winner.display_priority) == 0
    map_rows = await db.all(f"SELECT checksum FROM {schema}.address_checksum_map ORDER BY checksum;")
    collision_rows = await db.all(
        f"SELECT checksum, count(*) AS n FROM {schema}.address_checksum_collision GROUP BY checksum;"
    )
    assert [int(source_row.checksum) for source_row in map_rows] == [10, 11]
    assert [(int(source_row.checksum), int(source_row.n)) for source_row in collision_rows] == [(20, 2)]


@pytest.mark.asyncio(loop_scope="session")
async def test_migrate_legacy_archive_to_v2_builds_bridge_and_verifies_geocodes():
    """Verify migrate legacy archive to v2 builds bridge and verifies geocodes."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    legacy_table = "address_archive_legacy_migrate_test"
    await _prepare_legacy_archive_fixture(schema, legacy_table)
    stats = await migrate_legacy_archive_to_v2(
        schema=schema,
        legacy_table=legacy_table,
        work_mem="64MB",
        timeout="2min",
        sample_limit=5,
    )
    _assert_legacy_archive_stats(stats)
    await _assert_legacy_archive_output(schema)
    rerun_stats = await migrate_legacy_archive_to_v2(
        schema=schema,
        legacy_table=legacy_table,
        work_mem="64MB",
        timeout="2min",
        sample_limit=1,
    )
    assert rerun_stats.represented_missing_keys == 0
    assert rerun_stats.geocoded_missing_keys == 0
    assert rerun_stats.checksum_map_rows == 2
    assert rerun_stats.checksum_collision_rows == 2


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_reports_gate_warning_for_eligible_unstamped_rows(monkeypatch):
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_gate_warning_test"
    progress_events = []
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress_events.append(payload))

    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid,
            first_line text,
            second_line text,
            city text,
            state text,
            zip_code text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table} (first_line, second_line, city, state, zip_code)
        VALUES ('500 Valid Street', 'Suite 10', 'Austin', 'TX', '78701');
        """
    )

    stats = await resolve_into_archive(
        stage_table,
        {
            "first_line": "first_line",
            "second_line": "second_line",
            "city": "city",
            "state": "state",
            "zip": "zip_code",
            "country": "'US'",
        },
        source_bit=2,
        priority=1,
        schema=schema,
    )

    assert stats.staged == 1
    assert stats.distinct_keys == 1
    assert stats.inserted == 1
    assert stats.eligible_key_rows == 1
    assert stats.eligible_null_key_rows == 1
    assert stats.gate_violations == ("eligible_rows_missing_address_key",)
    assert any(
        event.get("source") == "address-canonical"
        and event.get("status") == "warning"
        and event.get("message") == "canonical address gate warnings"
        and event.get("violations") == ["eligible_rows_missing_address_key"]
        for event in progress_events
    )


def _python_canonical_projection(case):
    values_by_field = {
        "first_line": case.get("first_line"),
        "second_line": case.get("second_line"),
        "city": case.get("city"),
        "state": case.get("state"),
        "zip": case.get("zip"),
        "country": case.get("country"),
    }
    arguments = tuple(values_by_field.values())
    identity = address_canon.identity_key_v1(*arguments)
    address_key = address_canon.address_key_v1(*arguments)
    premise_identity = address_canon.premise_identity_key_v1(*arguments)
    return (
        values_by_field,
        identity,
        address_key,
        premise_identity,
        address_canon.key_from_identity(premise_identity),
    )


async def _sql_canonical_projection(schema, values_by_field):
    source_row = await db.first(
        f"""
        SELECT
            {schema}.addr_identity_key_v1(
                :first_line, :second_line, :city, :state, :zip, :country
            ) AS identity_key,
            {schema}.addr_key_v1(
                :first_line, :second_line, :city, :state, :zip, :country
            )::text AS address_key,
            {schema}.addr_key_from_identity_v1(
                {schema}.addr_identity_key_v1(
                    :first_line, :second_line, :city, :state, :zip, :country
                )
            )::text AS address_key_from_identity,
            {schema}.addr_premise_identity_key_v1(
                :first_line, :second_line, :city, :state, :zip, :country
            ) AS premise_identity_key,
            {schema}.addr_premise_key_v1(
                :first_line, :second_line, :city, :state, :zip, :country
            )::text AS premise_key;
        """,
        **values_by_field,
    )
    return source_row._mapping


def _assert_canonical_projection(case, sql_values, python_values, group_key_by_name):
    _, identity, address_key, premise_identity, premise_key = python_values
    assert sql_values["identity_key"] == identity, case["id"]
    assert sql_values["address_key"] == (str(address_key) if address_key else None), case["id"]
    assert sql_values["address_key_from_identity"] == sql_values["address_key"], case["id"]
    assert sql_values["premise_identity_key"] == premise_identity, case["id"]
    assert sql_values["premise_key"] == (str(premise_key) if premise_key else None), case["id"]
    assert sql_values["identity_key"] == case["expected_identity_key"], case["id"]
    assert sql_values["address_key"] == case["expected_address_key"], case["id"]
    assert sql_values["premise_identity_key"] == case["expected_premise_identity_key"], case["id"]
    assert sql_values["premise_key"] == case["expected_premise_key"], case["id"]
    if group := case.get("equivalence_group"):
        current = (sql_values["identity_key"], sql_values["address_key"])
        group_key_by_name.setdefault(group, current)
        assert group_key_by_name[group] == current, case["id"]


async def _prepare_archive_collision_fixture(schema, stage_table):
    await _reset_canonical_stage(
        schema,
        stage_table,
        """
        ('99 Conflict Road', 'Suite 1', 'Austin', 'TX', '78701', 'US'),
        ('1 Missing Zip Road', NULL, 'Austin', 'TX', NULL, 'US'),
        ('2 Missing State Road', NULL, 'Austin', NULL, '78701', 'US'),
        (NULL, NULL, 'Austin', 'TX', '78701', 'US'),
        ('3 Foreign Road', NULL, 'Toronto', 'ON', 'M5V 2T6', 'CA'),
        ('4 Odd Unit Road', 'Desk near lobby', 'Austin', 'TX', '78701', 'US')
        """,
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await stamp_address_keys(
        stage_table,
        _canonical_stage_field_map(),
        schema=schema,
        shards=1,
    )
    collision_key = await db.scalar(
        f"""
        SELECT {schema}.addr_key_v1(
            '99 Conflict Road', 'Suite 1', 'Austin', 'TX', '78701', 'US'
        );
        """
    )
    await db.status(
        f"""
        INSERT INTO {schema}.address_archive_v2 (
            address_key, identity_key, precision, unit_norm, country_code
        )
        VALUES (
            :address_key, 'v2|differentstreet|ste1||TX|78701|US|street',
            'street', 'ste1', 'US'
        );
        """,
        address_key=collision_key,
    )


async def _resolve_archive_fixture(schema, stage_table):
    return await resolve_into_archive(
        stage_table,
        _canonical_stage_field_map(),
        source_bit=2,
        priority=1,
        schema=schema,
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_python_and_sql_address_canonical_golden_corpus_match():
    """Verify python and sql address canonical golden corpus match."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    cases = _golden_cases()
    assert len(cases) >= 200
    group_key_by_name: dict[str, tuple[str | None, str | None]] = {}
    for case in cases:
        python_values = _python_canonical_projection(case)
        sql_values = await _sql_canonical_projection(schema, python_values[0])
        _assert_canonical_projection(
            case,
            sql_values,
            python_values,
            group_key_by_name,
        )


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_reason_buckets_and_collision_abort(monkeypatch):
    """Verify resolve reason buckets and collision abort."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_collision_test"
    progress_events = []
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress_events.append(payload))

    await _prepare_archive_collision_fixture(schema, stage_table)

    with pytest.raises(RuntimeError, match="Canonical address key collision"):
        await _resolve_archive_fixture(schema, stage_table)
    assert any(
        event.get("status") == "failed"
        and event.get("source") == "address-canonical"
        and event.get("message") == "canonical address key collision"
        for event in progress_events
    )

    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    stats = await _resolve_archive_fixture(schema, stage_table)

    assert stats.reason_buckets["missing_zip"] == 1
    assert stats.reason_buckets["missing_state"] == 1
    assert stats.reason_buckets["missing_street"] == 1
    assert stats.reason_buckets["unsupported_country"] == 1
    assert stats.reason_buckets["ambiguous_unit"] == 1
    assert stats.inserted == 3


async def _completion_alias_keys(schema, stage_table):
    holcombe_target = await db.scalar(
        f"SELECT {schema}.addr_key_v1('10 Holcombe Blvd', NULL, 'Houston', 'TX', '77030', 'US');"
    )
    holcombe_alias = await db.scalar(
        f"SELECT address_key FROM {schema}.{stage_table} WHERE first_line = '10 Holcombe';"
    )
    directional_target = await db.scalar(
        f"SELECT {schema}.addr_key_v1('30 N Main St', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    directional_alias = await db.scalar(
        f"SELECT address_key FROM {schema}.{stage_table} WHERE first_line = '30 Main St';"
    )
    ambiguous_original = await db.scalar(
        f"SELECT {schema}.addr_key_v1('20 Ambiguous', NULL, 'Austin', 'TX', '78701', 'US');"
    )
    ambiguous_alias = await db.scalar(
        f"SELECT address_key FROM {schema}.{stage_table} WHERE first_line = '20 Ambiguous';"
    )
    ambiguous_archive_key = await db.scalar(
        f"""
        SELECT address_key
          FROM {schema}.address_archive_v2
         WHERE address_key = :address_key;
        """,
        address_key=ambiguous_original,
    )
    return (
        holcombe_target,
        holcombe_alias,
        directional_target,
        directional_alias,
        ambiguous_original,
        ambiguous_alias,
        ambiguous_archive_key,
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_does_not_apply_unreviewed_completion_aliases(monkeypatch):
    """Only reviewed persisted aliases may change an effective address key."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_completion_alias_test"
    monkeypatch.setenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, "false")
    await _reset_canonical_stage(
        schema,
        stage_table,
        """
        ('10 Holcombe Blvd', NULL, 'Houston', 'TX', '77030', 'US'),
        ('10 Holcombe', NULL, 'Houston', 'TX', '77030', 'US'),
        ('30 N Main St', NULL, 'Austin', 'TX', '78701', 'US'),
        ('30 Main St', NULL, 'Austin', 'TX', '78701', 'US'),
        ('20 Ambiguous Rd', NULL, 'Austin', 'TX', '78701', 'US'),
        ('20 Ambiguous Ave', NULL, 'Austin', 'TX', '78701', 'US'),
        ('20 Ambiguous', NULL, 'Austin', 'TX', '78701', 'US')
        """,
    )
    stats = await resolve_into_archive(
        stage_table,
        _canonical_stage_field_map(),
        source_bit=2,
        priority=1,
        schema=schema,
    )
    (
        holcombe_target,
        holcombe_alias,
        directional_target,
        directional_alias,
        ambiguous_original,
        ambiguous_alias,
        ambiguous_archive_key,
    ) = await _completion_alias_keys(schema, stage_table)
    assert holcombe_alias is None
    assert directional_alias is None
    assert ambiguous_alias is None
    assert ambiguous_archive_key == ambiguous_original
    assert "completion_aliases" not in stats.reason_buckets


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_leaves_missing_zip_unkeyed_without_coordinate_restore(monkeypatch):
    """Verify resolve leaves missing zip unkeyed without coordinate restore."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_missing_zip_repair_test"
    monkeypatch.setenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, "false")

    await _reset_canonical_stage(
        schema,
        stage_table,
        """
        ('10 Zip Repair Road', NULL, 'Austin', 'TX', '78701', 'US'),
        ('10 Zip Repair Road', NULL, 'Austin', 'TX', NULL, 'US'),
        ('20 Ambiguous Zip Road', NULL, 'Austin', 'TX', '78701', 'US'),
        ('20 Ambiguous Zip Road', NULL, 'Austin', 'TX', '78702', 'US'),
        ('20 Ambiguous Zip Road', NULL, 'Austin', 'TX', NULL, 'US')
        """,
    )

    stats = await resolve_into_archive(
        stage_table,
        _canonical_stage_field_map(),
        source_bit=2,
        priority=1,
        schema=schema,
    )

    missing_unique_key = await db.scalar(
        f"""
        SELECT address_key
          FROM {schema}.{stage_table}
         WHERE first_line = '10 Zip Repair Road'
           AND zip_code IS NULL;
        """
    )
    ambiguous_key = await db.scalar(
        f"""
        SELECT address_key
          FROM {schema}.{stage_table}
         WHERE first_line = '20 Ambiguous Zip Road'
           AND zip_code IS NULL;
        """
    )

    assert missing_unique_key is None
    assert ambiguous_key is None
    assert "zip_aliases" not in stats.reason_buckets
    assert "missing_zip_recovered" not in stats.reason_buckets
    assert stats.reason_buckets["missing_zip"] == 2


@pytest.mark.asyncio(loop_scope="session")
async def test_resolve_aborts_same_batch_identity_collision(monkeypatch):
    """Verify resolve aborts same batch identity collision."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_batch_collision_test"
    progress_events = []
    monkeypatch.setenv(address_canon.ADDRESS_CANON_RUST_MATERIALIZE_ENV, "false")
    monkeypatch.setattr(address_canon, "enqueue_live_progress", lambda **payload: progress_events.append(payload))

    await _reset_canonical_stage(
        schema,
        stage_table,
        """
        ('10 Collision Road', 'Suite 1', 'Austin', 'TX', '78701', 'US'),
        ('20 Collision Road', 'Suite 1', 'Austin', 'TX', '78701', 'US')
        """,
    )
    forged_key = "00000000-0000-0000-0000-000000000001"
    original_key_sql = address_canon._key_from_identity_sql

    def fake_key_from_identity_sql(schema_name, identity_expr):
        return (
            "CASE "
            f"WHEN {identity_expr} LIKE '%collisionrd%' THEN '{forged_key}'::uuid "
            f"ELSE {original_key_sql(schema_name, identity_expr)} "
            "END"
        )

    monkeypatch.setattr(address_canon, "_key_from_identity_sql", fake_key_from_identity_sql)

    with pytest.raises(RuntimeError, match="Canonical address key collision"):
        await resolve_into_archive(
            stage_table,
            _canonical_stage_field_map(),
            source_bit=2,
            priority=1,
            schema=schema,
        )

    archive_rows = int(await db.scalar(f"SELECT count(*) FROM {schema}.address_archive_v2;") or 0)
    assert archive_rows == 0
    assert any(
        event.get("status") == "failed"
        and event.get("source") == "address-canonical"
        and event.get("message") == "canonical address key collision"
        for event in progress_events
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("update_existing", [False, True])
async def test_native_stamp_matches_sql_with_duplicates_and_nulls(monkeypatch, update_existing):
    from tests.address_batch_postgres_support import assert_stamp_parity

    await assert_stamp_parity(monkeypatch, update_existing)


@pytest.mark.asyncio
async def test_native_stamp_cancellation_preserves_outer_transaction(monkeypatch):
    from tests.address_batch_postgres_support import assert_stamp_cancellation

    await assert_stamp_cancellation(monkeypatch)


@pytest.mark.asyncio
async def test_native_distinct_inputs_preserve_null_and_fallback(monkeypatch):
    from tests.address_batch_postgres_support import assert_distinct_native_nulls

    await assert_distinct_native_nulls(monkeypatch)


@pytest.mark.asyncio
async def test_native_committed_stage_supports_parallel_readers_and_cancellation(monkeypatch):
    from tests.address_batch_postgres_support import assert_committed_parallel_visibility

    await assert_committed_parallel_visibility(monkeypatch)


@pytest.mark.asyncio
async def test_native_unsupported_column_case_uses_sql_fallback(monkeypatch):
    from tests.address_batch_postgres_support import assert_unsupported_case_fallback

    await assert_unsupported_case_fallback(monkeypatch)


async def _prepare_facility_anchor_geocode_fixture(schema, stage_table):
    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid,
            address_line1 text,
            city text,
            state text,
            zip_code text,
            latitude numeric,
            longitude numeric,
            facility_type text
        );
        """
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table} (
            address_line1, city, state, zip_code, latitude, longitude, facility_type
        )
        VALUES (
            '777 Facility Audit Way', 'Austin', 'TX', '78702',
            30.26720000, -97.74310000, 'Hospital'
        );
        """
    )
    field_map = {
        "first_line": "address_line1",
        "second_line": "NULL",
        "city": "city",
        "state": "state",
        "zip": "zip_code",
        "country": "'US'",
    }
    await stamp_address_keys(stage_table, field_map, schema=schema)
    await resolve_into_archive(
        stage_table,
        field_map,
        source_bit=8,
        priority=4,
        schema=schema,
    )
    address_key = await db.scalar(f"SELECT address_key FROM {schema}.{stage_table};")
    await db.status(
        f"""
        UPDATE {schema}.address_archive_v2
           SET lat = NULL, long = NULL, geo_source = NULL,
               geocode_source = NULL, geocode_quality = NULL, geocoded_at = NULL
         WHERE address_key = :address_key;
        """,
        address_key=address_key,
    )
    return address_key


async def _assert_facility_anchor_geocode(schema, stage_table, address_key):
    source_row = await db.first(
        f"""
        SELECT lat, long, geo_source, geocode_source, geocode_quality
          FROM {schema}.address_archive_v2
         WHERE address_key = :address_key;
        """,
        address_key=address_key,
    )
    assert float(source_row.lat) == pytest.approx(30.2672)
    assert float(source_row.long) == pytest.approx(-97.7431)
    assert source_row.geo_source == "manual"
    assert source_row.geocode_source == "facility_anchor"
    assert source_row.geocode_quality == "facility_anchor"
    await db.status(f"UPDATE {schema}.{stage_table} SET latitude = 31.0, longitude = -98.0;")
    assert await facility_anchors._refresh_archive_geocodes_from_facility_anchors(stage_table, schema) == 0
    unchanged = await db.first(
        f"""
        SELECT lat, long
          FROM {schema}.address_archive_v2
         WHERE address_key = :address_key;
        """,
        address_key=address_key,
    )
    assert float(unchanged.lat) == pytest.approx(30.2672)
    assert float(unchanged.long) == pytest.approx(-97.7431)


@pytest.mark.asyncio(loop_scope="session")
async def test_facility_anchor_coordinates_refresh_archive_geocode_fields():
    """Verify facility anchor coordinates refresh archive geocode fields."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "facility_anchor_geocode_fixture"

    address_key = await _prepare_facility_anchor_geocode_fixture(schema, stage_table)

    updated = await facility_anchors._refresh_archive_geocodes_from_facility_anchors(stage_table, schema)
    assert updated == 1
    await _assert_facility_anchor_geocode(schema, stage_table, address_key)


async def _prepare_mrf_address_source(schema, stage_table):
    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(f"DROP TABLE IF EXISTS {schema}.mrf_address;")
    await db.status(
        f"""
        CREATE TABLE {schema}.mrf_address (
            npi bigint,
            type varchar,
            first_line varchar,
            second_line varchar,
            city_name varchar,
            state_name varchar,
            postal_code varchar,
            country_code varchar,
            telephone_number varchar,
            fax_number varchar,
            formatted_address varchar,
            lat numeric,
            long numeric,
            date_added date,
            place_id varchar,
            address_key uuid,
            checksum bigint
        );
        """
    )
    await db.status(
        f"""
        INSERT INTO {schema}.mrf_address (
            npi, type, first_line, second_line, city_name, state_name,
            postal_code, country_code, telephone_number, fax_number,
            formatted_address, lat, long, date_added, place_id, address_key, checksum
        )
        VALUES (
            1234567890, 'practice', '10 Market Street', 'Suite 5',
            'Boston', 'MA', '02108', 'US', '6175550101', NULL, NULL,
            NULL, NULL, CURRENT_DATE, NULL,
            {schema}.addr_key_v1('10 Market Street', 'Suite 5', 'Boston', 'MA', '02108', 'US'),
            1001
        );
        """
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_address_unified_rebuild_includes_mrf_source_with_address_key():
    """Verify entity address unified rebuild includes mrf source with address key."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_cls = make_class(EntityAddressUnified, "mrf_source_fixture")
    stage_table = stage_cls.__tablename__
    await _prepare_mrf_address_source(schema, stage_table)
    await db.create_table(stage_cls.__table__, checkfirst=True)

    source_selects = entity_address_unified._source_selects(
        schema,
        {
            "mrf_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )
    await db.status(
        entity_address_unified._materialize_sql(
            schema,
            stage_table,
            source_selects,
            is_address_canon_available=True,
        )
    )

    source_rows = await db.all(
        f"""
        SELECT entity_type, entity_id, type, address_sources, first_line,
               city_name, state_name, postal_code, address_key::text,
               formatted_address, formatted_address_version,
               formatted_address_source
          FROM {schema}.{stage_table}
         WHERE address_sources @> ARRAY['mrf']::varchar[];
        """
    )

    assert len(source_rows) == 1
    source_row = source_rows[0]._mapping
    assert source_row["entity_type"] == "npi"
    assert source_row["entity_id"] == "1234567890"
    assert source_row["type"] == "practice"
    assert source_row["first_line"] == "10 Market Street"
    assert source_row["city_name"] == "Boston"
    assert source_row["formatted_address"] == ("10 Market Street, Suite 5, Boston, MA 02108")
    assert source_row["formatted_address_version"] == 2
    assert source_row["formatted_address_source"] == "canonical_v2"
    assert source_row["address_key"] == str(
        address_canon.address_key_v1("10 Market Street", "Suite 5", "Boston", "MA", "02108", "US")
    )


@pytest.mark.asyncio(loop_scope="session")
async def test_chunked_raw_load_defers_formatted_address_rendering():
    """Verify raw loading defers display work until component aggregation."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    raw_table = "entity_address_unified_display_raw_fixture"
    await _prepare_mrf_address_source(schema, raw_table)
    await db.status(entity_address_unified._prepare_raw_stage_sql(schema, raw_table))
    source_selects = entity_address_unified._source_selects(
        schema,
        {
            "mrf_address": True,
            "npi": False,
            "npi_address": False,
            "geo_zip_lookup": False,
        },
    )

    for source_select in source_selects:
        await db.status(
            entity_address_unified._insert_raw_from_source_sql(
                schema,
                raw_table,
                source_select,
            )
        )
    raw_row = await db.first(
        f"""
        SELECT formatted_address, formatted_address_version,
               formatted_address_source
        FROM {schema}.{raw_table};
        """
    )

    assert raw_row.formatted_address is None
    assert raw_row.formatted_address_version is None
    assert raw_row.formatted_address_source is None


@pytest.mark.asyncio(loop_scope="session")
async def test_address_canonical_helpers_honor_cancel_before_writes():
    """Verify address canonical helpers honor cancel before writes."""
    _requires_test_database()
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    stage_table = "address_canon_stage_cancel_test"

    await db.status(f"DROP TABLE IF EXISTS {schema}.{stage_table};")
    await db.status(
        f"""
        CREATE TABLE {schema}.{stage_table} (
            address_key uuid,
            first_line text,
            second_line text,
            city text,
            state text,
            zip_code text
        );
        """
    )
    await db.status(
        f"TRUNCATE TABLE {schema}.address_checksum_map, "
        f"{schema}.address_checksum_collision, {schema}.address_archive_v2 CASCADE;"
    )
    await db.status(
        f"""
        INSERT INTO {schema}.{stage_table} (first_line, second_line, city, state, zip_code)
        VALUES ('1 Cancel Road', NULL, 'Austin', 'TX', '78701');
        """
    )

    async def cancel_check():
        raise RuntimeError("cancel requested")

    field_map = {
        "first_line": "first_line",
        "second_line": "second_line",
        "city": "city",
        "state": "state",
        "zip": "zip_code",
        "country": "'US'",
    }
    with pytest.raises(RuntimeError, match="cancel requested"):
        await stamp_address_keys(stage_table, field_map, schema=schema, cancel_check=cancel_check)
    keyed_rows = int(
        await db.scalar(f"SELECT count(*) FROM {schema}.{stage_table} WHERE address_key IS NOT NULL;") or 0
    )
    assert keyed_rows == 0
    await stamp_address_keys(stage_table, field_map, schema=schema)
    with pytest.raises(RuntimeError, match="cancel requested"):
        await resolve_into_archive(
            stage_table,
            field_map,
            source_bit=2,
            priority=1,
            schema=schema,
            cancel_check=cancel_check,
        )
    archive_rows = int(await db.scalar(f"SELECT count(*) FROM {schema}.address_archive_v2;") or 0)
    assert archive_rows == 0


@pytest.mark.asyncio(loop_scope="session")
async def test_archive_refresh_uses_current_tuple_after_row_lock(monkeypatch):
    from tests.address_batch_postgres_support import assert_archive_refresh_current_tuple

    await assert_archive_refresh_current_tuple(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("mode,mixed", [("raw", False), ("direct", False), ("direct", True)])
async def test_entity_shared_batch_builders_match_sql(monkeypatch, mode, mixed):
    """Keep ordinary raw/direct parity in the connected canonical CI selection."""
    from tests.entity_address_batch_postgres_support import compare_builders

    await compare_builders(monkeypatch, mode, mixed=mixed)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_physical_desired_groups(monkeypatch):
    """Cover real desired pins, group matching, cache extension and evidence parity."""
    from tests.entity_address_batch_group_support import assert_partial_groups

    await assert_partial_groups(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("locale,qualified", [("en", True), ("tr", False)])
async def test_entity_shared_batch_actual_collation(monkeypatch, locale, qualified):
    """Activate qualified ICU ASCII rows while retaining locale and Unicode SQL."""
    from tests.entity_address_batch_group_support import assert_source_case_parity

    await assert_source_case_parity(monkeypatch, locale, qualified)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("split", ["false", "true"])
async def test_entity_shared_batch_inline_evidence(monkeypatch, split):
    """Exercise raw evidence hashing and both final array aggregation paths."""
    from tests.entity_address_batch_postgres_support import compare_builders

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SPLIT_ARRAY_AGGREGATES", split)
    await compare_builders(monkeypatch, "raw_inline", mixed=True)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("failure", ["cancel", "collision"])
async def test_entity_shared_batch_partial_failure_cleanup(monkeypatch, failure):
    """Preserve existing relations and clean committed partial inputs on failure."""
    from tests.entity_address_batch_group_support import assert_partial_failure_cleanup

    await assert_partial_failure_cleanup(monkeypatch, failure)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("has_missing_tuple", [False, True])
async def test_entity_shared_batch_raw_collation_reuse(monkeypatch, has_missing_tuple):
    """Never reuse a previous cache across incompatible raw case behavior."""
    from tests.entity_address_batch_group_support import assert_cached_raw_collation

    await assert_cached_raw_collation(monkeypatch, has_missing_tuple)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_ordinary_owner_activation(monkeypatch):
    """Prove the actual ordinary owner activates and retires its native cache."""
    from tests.entity_address_batch_postgres_support import assert_ordinary_cache_activation

    await assert_ordinary_cache_activation(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("failure", ["alias", "direct"])
async def test_entity_shared_batch_failure_preserves_candidate(monkeypatch, failure):
    """Keep alias refusal and direct consumer rollback in required connected CI."""
    from tests.entity_address_batch_postgres_support import assert_alias_failure_cleanup, assert_direct_failure_rollback

    await (assert_alias_failure_cleanup if failure == "alias" else assert_direct_failure_rollback)(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("native", [False, True])
async def test_entity_shared_batch_alias_candidates(monkeypatch, native):
    """Preserve alias candidate sets, violations and bounded SQL fallback calls."""
    from tests.entity_address_batch_alias_support import assert_alias_candidate_equivalence

    await assert_alias_candidate_equivalence(monkeypatch, native=native)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_archive_key_reuse(monkeypatch):
    """Keep accepted native keys out of SQL enrichment and alias fallback arms."""
    from tests.entity_address_batch_alias_support import assert_native_archive_keys_skip_sql

    await assert_native_archive_keys_skip_sql(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize(
    "inline,split,composed",
    [
        (False, "false", True),
        (False, "true", True),
        (True, "false", True),
        (True, "true", True),
        (False, "false", False),
        (True, "true", False),
    ],
)
async def test_entity_shared_batch_final_aggregate_labels(monkeypatch, inline, split, composed):
    """Render composed tuples once across final shards without changing output."""
    from tests.entity_address_aggregation_batch_support import assert_composed_labels_once

    await assert_composed_labels_once(monkeypatch, inline=inline, split=split, composed=composed)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("failure", ["update", "cache", "accounting"])
async def test_entity_shared_batch_final_aggregate_cleanup(monkeypatch, failure):
    """Keep interrupted pending candidates unpublished and retire their caches."""
    from tests.entity_address_aggregation_batch_support import assert_aggregate_failure_cleanup

    await assert_aggregate_failure_cleanup(monkeypatch, failure)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_bound_aggregate_fallback(monkeypatch):
    """Preserve caller-owned execution without committed native preparation."""
    from tests.entity_address_aggregation_batch_support import assert_bound_aggregation_fallback

    await assert_bound_aggregation_fallback(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_accepted_null_label(monkeypatch):
    """Keep accepted NULL labels complete during counted INSERT and stage reuse."""
    from tests.entity_address_aggregation_batch_support import assert_native_null_label_is_complete

    await assert_native_null_label_is_complete(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("packet", [None, (16,), (16, 17)])
async def test_entity_shared_batch_invalid_insert_accounting(monkeypatch, packet):
    """Roll back the actual INSERT when its result packet cannot be accepted."""
    from tests.entity_address_aggregation_batch_support import assert_invalid_insert_packet_rolls_back

    await assert_invalid_insert_packet_rolls_back(monkeypatch, packet)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_pending_native_fallback(monkeypatch):
    """Complete final labels exactly when native preparation declines."""
    from tests.entity_address_aggregation_batch_support import assert_pending_preparation_fallback

    await assert_pending_preparation_fallback(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("failure", [False, True, "cache", "update"])
async def test_entity_shared_batch_direct_composed_labels(monkeypatch, failure):
    """Complete direct composed tuples in the original TEMP transaction."""
    from tests.entity_address_aggregation_batch_support import assert_direct_composed_labels

    await assert_direct_composed_labels(monkeypatch, failure)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("failure", ["consumer", "caller"])
async def test_entity_shared_batch_projection_readers_drain(monkeypatch, failure):
    """Keep SQL-only projection cleanup behind all source reader finalization."""
    from tests.entity_address_batch_group_support import assert_projection_reader_drain

    await assert_projection_reader_drain(monkeypatch, failure)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_run_named_scratch(monkeypatch):
    """Keep live inputs and both caches in the existing run-reaper naming family."""
    from tests.entity_address_batch_group_support import assert_run_named_entity_scratch

    await assert_run_named_entity_scratch(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
async def test_entity_shared_batch_counted_shard_failure_drains(monkeypatch):
    """Drain active counted INSERTs before rollback and exact cache cleanup."""
    from tests.entity_address_aggregation_batch_support import assert_counted_shard_failure_drains

    await assert_counted_shard_failure_drains(monkeypatch)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("bound", [False, True])
@pytest.mark.parametrize(
    "packet,error",
    [
        ((2, 1), None),
        ((0, 0), None),
        (None, "accounting is unavailable"),
        ((2,), "accounting is unavailable"),
        ((True, 0), "accounting is unavailable"),
        ((2, 1.0), "accounting is unavailable"),
        ((-1, 0), "accounting differs"),
        ((2, -1), "accounting differs"),
        ((2, 3), "accounting differs"),
    ],
)
async def test_entity_shared_batch_counted_packet_protocol(packet, error, bound):
    """Reject malformed counts before commit and never report failed work as done."""
    from tests.entity_address_aggregation_batch_support import assert_counted_packet_protocol

    await assert_counted_packet_protocol(packet, error, bound)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize(
    "packet,error",
    [
        ((0, 0, 0), None),
        ((2, 0, 0), None),
        (None, "accounting is unavailable"),
        ((2, 0), "accounting is unavailable"),
        ((2, 1, 0), "address alias generation changed"),
        ((2, 0, 1), "pending aggregate labels"),
        ((2, 1, 1), "pending aggregate labels"),
    ],
)
async def test_entity_shared_batch_reuse_packet_protocol(packet, error):
    """Reject interrupted and stale stage reuse before the publication path resumes."""
    from tests.entity_address_aggregation_batch_support import assert_reuse_packet_protocol

    await assert_reuse_packet_protocol(packet, error)


@pytest.mark.asyncio(loop_scope="session")
@pytest.mark.parametrize("active,admitted", [(False, False), (True, True), (True, False)])
async def test_entity_shared_batch_direct_completion_protocol(monkeypatch, active, admitted):
    """Keep admission fallback and skip final-cache work when every row is cached."""
    from tests.entity_address_aggregation_batch_support import assert_direct_completion_protocol

    await assert_direct_completion_protocol(monkeypatch, active=active, admitted=admitted)


async def _seed_overlay_archive_stage(schema, stage_table, directory):
    """Stage made-up offices: new, older-ruleset copy, junk state, and a copy sharing the key of a new office."""
    stage_ref = f"{schema}.{stage_table}"
    await db.status(f"DROP TABLE IF EXISTS {stage_ref};")
    await db.status(directory.provider_directory_address_overlay_table_sql(schema, stage_table))
    await db.status(f"DELETE FROM {schema}.address_archive_v2 WHERE first_line LIKE '%Overlay Archive Way';")
    await db.status(
        f"""
        INSERT INTO {stage_ref}
            (source_record_id, source_id, resource_type, resource_id, npi, address_key,
             first_line, second_line, city_name, state_name, state_code, postal_code, country_code)
        VALUES
            ('office-new', 'source-a', 'Location', 'location-1', 1000000001,
             {schema}.addr_key_v1('410 Overlay Archive Way', 'Suite 5', 'Austin', 'TX', '78701', 'US'),
             '410 Overlay Archive Way', 'Suite 5', 'Austin', 'TX', 'TX', '78701', 'US'),
            ('office-older-ruleset', 'source-b', 'Location', 'location-2', 1000000002,
             '00000000-0000-4000-8000-00000000000a',
             '520 Overlay Archive Way', NULL, 'Austin', 'TX', 'TX', '78702', 'US'),
            ('office-junk-state', 'source-b', 'Location', 'location-3', 1000000003,
             '00000000-0000-4000-8000-00000000000b',
             '630 Overlay Archive Way', NULL, 'Austin', 'ZZ', NULL, '78703', 'US'),
            ('office-shared-key-copy', 'source-b', 'Location', 'location-4', 1000000004,
             {schema}.addr_key_v1('740 Overlay Archive Way', NULL, 'Austin', 'TX', '78704', 'US'),
             '410 Overlay Archive Way', 'Suite 5', 'Austin', 'TX', 'TX', '78701', 'US'),
            ('office-shared-key-new', 'source-a', 'Location', 'location-5', 1000000005,
             {schema}.addr_key_v1('740 Overlay Archive Way', NULL, 'Austin', 'TX', '78704', 'US'),
             '740 Overlay Archive Way', NULL, 'Austin', 'TX', 'TX', '78704', 'US');
        """
    )
    return stage_ref


@pytest.mark.asyncio(loop_scope="session")
async def test_overlay_build_archives_keyed_addresses_the_archive_lacks(monkeypatch):
    """Serving drops an office key that has no archive row, so the overlay build must add the row."""
    _requires_test_database()
    # The rows must land in the archive serving reads even when the resolver's default is another table.
    monkeypatch.setenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_elsewhere")
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    directory = importlib.import_module("process.provider_directory_fhir")
    overlay_batch = importlib.import_module("process.provider_directory_address_batch")
    overlay_archive = importlib.import_module("process.provider_directory_address_overlay_archive")
    stage_table = "overlay_archive_stage_test"
    stage_ref = await _seed_overlay_archive_stage(schema, stage_table, directory)
    try:
        # Only source-a is in scope, yet the copied source-b rows must reach the archive as well.
        metrics = await overlay_batch._finish_stage(
            directory,
            schema,
            stage_table,
            stage_ref,
            ["source-a"],
            {"components": list(directory.ADDRESS_OVERLAY_COMPONENTS)},
        )
        archived_rows = await db.all(
            f"""
            SELECT archive.first_line, archive.source_bits, archive.premise_key IS NOT NULL AS has_premise_key,
                   stage_row.source_record_id, stage_row.premise_key = archive.premise_key AS is_stage_hydrated
              FROM {schema}.address_archive_v2 AS archive
              LEFT JOIN {stage_ref} AS stage_row ON stage_row.address_key = archive.address_key
             WHERE archive.first_line LIKE '%Overlay Archive Way'
             ORDER BY archive.first_line, stage_row.source_record_id;
            """
        )
        rerun_metrics = await overlay_archive.archive_missing(directory, schema, stage_ref)
    finally:
        await db.status(f"DROP TABLE IF EXISTS {stage_ref};")
        await db.status(f"DELETE FROM {schema}.address_archive_v2 WHERE first_line LIKE '%Overlay Archive Way';")

    assert metrics["archive_missing_addresses"]["staged"] == 4
    assert metrics["archive_missing_addresses"]["inserted"] == 3
    assert metrics["archive_missing_addresses"]["keys_computed_by"] in {"rust", "sql"}
    # The junk state stays out; the older-ruleset copy is archived under the key the current rules compute.
    # The office at 740 is archived although a copy that sorts first stores the same key for another address.
    assert [tuple(archived_row) for archived_row in archived_rows] == [
        ("410 Overlay Archive Way", 128, True, "office-new", True),
        ("520 Overlay Archive Way", 128, True, None, None),
        ("740 Overlay Archive Way", 128, True, "office-shared-key-copy", True),
        ("740 Overlay Archive Way", 128, True, "office-shared-key-new", True),
    ]
    # A copy keeps its old key until its own source is rebuilt, so it is staged again and changes nothing.
    assert (rerun_metrics["staged"], rerun_metrics["inserted"]) == (1, 0)


OLD_KEYS_BY_STREET = {
    "110 Refresh Fill Way": "00000000-0000-4000-8000-0000000000c1",
    "220 Refresh Fill Way": "00000000-0000-4000-8000-0000000000c2",
    "330 Refresh Fill Way": "00000000-0000-4000-8000-0000000000c3",
}


def _refresh_fill_key_sql(schema, street):
    return f"{schema}.addr_key_v1('{street}', NULL, 'Austin', 'TX', '78701', 'US')"


async def _seed_refresh_fill(schema, raw_table, cache_table):
    """Seed raw rows with outdated keys, their old archive rows, and the native key cache of the refresh."""
    await _drop_refresh_fill(schema, raw_table, cache_table)
    await db.status(entity_address_unified._prepare_raw_stage_sql(schema, raw_table))
    raw_rows = [
        ("nppes", "110 Refresh Fill Way", "TX", OLD_KEYS_BY_STREET["110 Refresh Fill Way"]),
        ("cms_doctors", "110 Refresh Fill Way", "TX", OLD_KEYS_BY_STREET["110 Refresh Fill Way"]),
        ("mrf", "220 Refresh Fill Way", "TX", OLD_KEYS_BY_STREET["220 Refresh Fill Way"]),
        ("facility_anchor:hospital", "330 Refresh Fill Way", "TX", OLD_KEYS_BY_STREET["330 Refresh Fill Way"]),
        ("ptg", "440 Refresh Fill Way", "TX", None),
        ("nppes", "550 Refresh Fill Way", "ZZ", None),
    ]
    for number, (source_name, street, state, stored_key) in enumerate(raw_rows):
        await db.status(
            f"""
            INSERT INTO {schema}.{raw_table}
                (entity_type, entity_id, npi, type, taxonomy_array, plans_network_array, procedures_array,
                 medications_array, first_line, city_name, state_name, postal_code, country_code,
                 source_priority, address_source, source_record_id, address_key, checksum)
            VALUES ('npi', '{number}', {1000000000 + number}, 'practice', '{{}}', '{{}}', '{{}}', '{{}}',
                    '{street}', 'Austin', '{state}', '78701', 'US', 1, '{source_name}', 'row-{number}',
                    {f"'{stored_key}'" if stored_key else "NULL"}, {number});
            """
        )
    # The 330 row's old archive entry lies in another ZIP code, so its point must not be copied.
    for street, old_key in OLD_KEYS_BY_STREET.items():
        await db.status(
            f"""
            INSERT INTO {schema}.address_archive_v2
                (address_key, identity_key, identity_version, precision, first_line, state_code, zip5,
                 country_code, lat, long, source_bits)
            VALUES ('{old_key}', 'refresh-fill-{old_key}', 2, 'street', '{street}', 'TX',
                    '{"78799" if street.startswith("330") else "78701"}', 'US', 30.25, -97.75, 1);
            """
        )
    # The current key of the 220 row is archived already, but without a point.
    await db.status(
        f"""
        INSERT INTO {schema}.address_archive_v2
            (address_key, identity_key, identity_version, precision, first_line, state_code, zip5,
             country_code, source_bits)
        VALUES ({_refresh_fill_key_sql(schema, "220 Refresh Fill Way")},
                {schema}.addr_identity_key_v1('220 Refresh Fill Way', NULL, 'Austin', 'TX', '78701', 'US'),
                2, 'street', '220 Refresh Fill Way', 'TX', '78701', 'US', 128);
        """
    )
    lookup = stage.lookup_key_sql(stage.ADDRESS_FIELDS)
    fields = ",".join(stage.ADDRESS_FIELDS)
    await db.status(
        f"CREATE UNLOGGED TABLE {schema}.{cache_table} AS SELECT DISTINCT {lookup} AS lookup_key, "
        f"jsonb_build_object('address_key', {schema}.addr_key_v1({fields})) AS native_fields "
        f"FROM {schema}.{raw_table};"
    )


async def _drop_refresh_fill(schema, raw_table, cache_table):
    await db.status(f"DROP TABLE IF EXISTS {schema}.{raw_table}, {schema}.{cache_table};")
    await db.status(f"DELETE FROM {schema}.address_archive_v2 WHERE first_line LIKE '%Refresh Fill Way';")


@pytest.mark.asyncio(loop_scope="session")
async def test_refresh_archives_current_keys_of_every_source(monkeypatch):
    """A row whose stored key is outdated must get its current key and keep its point, whatever its source."""
    _requires_test_database()
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", "false")
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    raw_table, cache_table = "refresh_fill_raw_test", "refresh_fill_cache_test"
    await _seed_refresh_fill(schema, raw_table, cache_table)
    token = archive_fill.batches._TABLE.set(f"{schema}.{cache_table}")
    context, rerun_context = {}, {}
    try:
        await archive_fill.archive_missing_addresses(
            entity_address_unified, schema, raw_table, context=context, run_id=None
        )
        await archive_fill.archive_missing_addresses(
            entity_address_unified, schema, raw_table, context=rerun_context, run_id=None
        )
        archive_fill.batches._TABLE.reset(token)
        token = None
        await db.status(entity_address_unified._enrich_raw_stage_sql(schema, raw_table))
        served_rows = await db.all(
            f"""
            SELECT raw.address_source, raw.lat::float, archived.source_bits, archived.strict_source_bits,
                   raw.address_key = {schema}.addr_key_v1(raw.first_line, NULL, 'Austin', 'TX', '78701', 'US')
              FROM {schema}.{raw_table} AS raw
              LEFT JOIN {schema}.address_archive_v2 AS archived ON archived.address_key = raw.address_key
             ORDER BY raw.entity_id;
            """
        )
        scratch_count = await db.scalar(
            "SELECT count(*) FROM pg_tables WHERE schemaname = :schema AND tablename LIKE '%archive_fill%';",
            schema=schema,
        )
    finally:
        if token is not None:
            archive_fill.batches._TABLE.reset(token)
        await _drop_refresh_fill(schema, raw_table, cache_table)

    # Whether the native canonicalizer is installed depends on the environment that runs this test.
    assert set(context["address_archive_fill"].pop("sql_keyed_sources")) <= {"nppes", "cms_doctors", "facility_anchor"}
    assert context["address_archive_fill"] == {
        "missing": {"cms_doctors": 1, "facility_anchor": 1, "nppes": 1},
        # The second source of an address only adds its source bit.
        "inserted": {"nppes": 1, "cms_doctors": 0, "facility_anchor": 1},
        "coordinates_copied": 2,
        "still_missing": {},
        "failed_sources": [],
        "unchecked": 0,
    }
    assert [tuple(served_row) for served_row in served_rows] == [
        ("nppes", 30.25, 3, 0, True),
        ("cms_doctors", 30.25, 3, 0, True),
        ("mrf", 30.25, 128, 0, True),
        ("facility_anchor:hospital", None, 8, 0, True),
        ("ptg", None, None, None, None),
        ("nppes", None, None, None, None),
    ]
    assert rerun_context["address_archive_fill"]["missing"] == {}
    assert rerun_context["address_archive_fill"]["coordinates_copied"] == 0
    assert scratch_count == 0


@pytest.mark.asyncio(loop_scope="session")
async def test_refresh_reports_a_source_it_cannot_archive(monkeypatch, caplog):
    """One bad address costs its source the current keys, not the whole refresh."""
    _requires_test_database()
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_TRUST_SOURCE_ADDRESS_KEY", "false")
    schema = os.getenv("HLTHPRT_DB_SCHEMA", "mrf")
    raw_table, cache_table = "refresh_fill_raw_test", "refresh_fill_cache_test"
    resolve = archive_fill.resolve_into_archive

    async def resolve_or_fail(*args, source_bit, **kwargs):
        if source_bit == 8:
            raise RuntimeError("Canonical address key collision")
        return await resolve(*args, source_bit=source_bit, **kwargs)

    monkeypatch.setattr(archive_fill, "resolve_into_archive", resolve_or_fail)
    await _seed_refresh_fill(schema, raw_table, cache_table)
    token = archive_fill.batches._TABLE.set(f"{schema}.{cache_table}")
    context_map = {}
    try:
        await archive_fill.archive_missing_addresses(
            entity_address_unified, schema, raw_table, context=context_map, run_id=None
        )
    finally:
        archive_fill.batches._TABLE.reset(token)
        await _drop_refresh_fill(schema, raw_table, cache_table)

    assert context_map["address_archive_fill"]["failed_sources"] == ["facility_anchor"]
    assert context_map["address_archive_fill"]["still_missing"] == {"facility_anchor": 1}
    assert context_map["address_archive_fill"]["inserted"] == {"nppes": 1, "cms_doctors": 0}
    assert "addresses without a current archive row" in caplog.text
