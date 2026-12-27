# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""PostgreSQL parity, planner, and parallel index helpers for overlay alias acceleration."""

from __future__ import annotations

import importlib
import json
from typing import Any

import pytest

from process import provider_directory_address_overlay_alias_fast as alias_fast
from process import provider_directory_address_overlay_keys as overlay_keys
from process.ext import address_alias_sql
from tests.provider_directory_profile_delta_test_support import _delta_database

fhir = importlib.import_module("process.provider_directory_fhir")

_EVID_SRC_KEY = "10000000-0000-4000-8000-000000000001"
_EVID_TGT_KEY = "10000000-0000-4000-8000-000000000002"
_EVID_TGT_PREMISE = "10000000-0000-4000-8000-000000000009"
_GRID_SRC_KEY = "20000000-0000-4000-8000-000000000001"
_GRID_TGT_KEY = "20000000-0000-4000-8000-000000000002"
_GRID_TGT_PREMISE = "20000000-0000-4000-8000-000000000009"
_UNTOUCHED_KEY = "30000000-0000-4000-8000-000000000001"
_MISSING_SRC_KEY = "40000000-0000-4000-8000-000000000001"
_MISSING_TGT_KEY = "40000000-0000-4000-8000-000000000002"
_MERGED_NEW_KEY = "40000000-0000-4000-8000-000000000003"

_IDENTITY_FN_SQL_TEMPLATE = """
CREATE OR REPLACE FUNCTION {qschema}.addr_identity_key_v1(
    first_line text,
    second_line text,
    city text,
    state text,
    zip text,
    country text
)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT concat_ws(
        '|',
        lower(btrim(COALESCE(first_line, ''))),
        lower(btrim(COALESCE(second_line, ''))),
        lower(btrim(COALESCE(city, ''))),
        upper(btrim(COALESCE(state, ''))),
        left(btrim(COALESCE(zip, '')), 5),
        upper(btrim(COALESCE(NULLIF(country, ''), 'US')))
    );
$$;
"""

_EVIDENCE_MATCH_FN_SQL_TEMPLATE = """
CREATE OR REPLACE FUNCTION {qschema}.addr_evidence_alias_match_v1(
    source_first_line text,
    source_second_line text,
    source_city text,
    source_state text,
    source_postal text,
    source_country text,
    target_first_line text,
    target_second_line text,
    target_city text,
    target_state text,
    target_postal text,
    target_country text,
    target_address_key uuid
)
RETURNS TABLE(
    match_rule text,
    effective_source_first_line text,
    street_relation text
)
LANGUAGE plpgsql
IMMUTABLE
PARALLEL SAFE
AS $$
BEGIN
    IF COALESCE(source_first_line, '') LIKE 'REJECT%' THEN
        RETURN;
    END IF;
    IF upper(COALESCE(source_state, '')) <> upper(COALESCE(target_state, '')) THEN
        RETURN;
    END IF;
    match_rule := 'synthetic_exact';
    effective_source_first_line := source_first_line;
    street_relation := 'exact';
    RETURN NEXT;
    RETURN;
END;
$$;
"""


async def _setup_alias_schema(database: Any, schema_name: str) -> tuple[str, str, str]:
    """Create synthetic archive, alias, state tables and helper functions in one test schema."""
    qschema = fhir._q(schema_name)
    await database.status(_IDENTITY_FN_SQL_TEMPLATE.format(qschema=qschema))
    await database.status(_EVIDENCE_MATCH_FN_SQL_TEMPLATE.format(qschema=qschema))
    archive_ref = f'{qschema}."address_archive_v2"'
    alias_ref = f'{qschema}."address_alias_v1"'
    state_ref = f'{qschema}."address_alias_state_v1"'
    for ddl in (
        f"""
        CREATE TABLE {archive_ref} (
            address_key uuid PRIMARY KEY,
            identity_key text NOT NULL,
            premise_key uuid,
            first_line text,
            second_line text,
            city_name text,
            state_name text,
            postal_code text,
            country_code text,
            lat double precision,
            long double precision,
            merged_into uuid
        );
        """,
        f"""
        CREATE TABLE {alias_ref} (
            alias_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            source_address_key uuid NOT NULL,
            source_identity_key text NOT NULL,
            target_address_key uuid NOT NULL,
            target_identity_key text NOT NULL,
            alias_kind varchar(64) NOT NULL,
            revoked_at timestamptz
        );
        """,
        f"CREATE UNIQUE INDEX ON {alias_ref} (source_address_key) WHERE revoked_at IS NULL;",
        f"""
        CREATE TABLE {state_ref} (
            singleton boolean PRIMARY KEY DEFAULT true,
            generation integer NOT NULL DEFAULT 1
        );
        """,
        f"INSERT INTO {state_ref} (singleton, generation) VALUES (true, 42);",
    ):
        await database.status(ddl)
    return alias_ref, archive_ref, state_ref


async def _create_stage_table(database: Any, schema_name: str, table_name: str) -> str:
    """Create one minimal overlay stage table for PostgreSQL rewrite and index tests."""
    stage_ref = fhir._unscoped_qt(schema_name, table_name)
    await database.status(
        f"""
        CREATE TABLE {stage_ref} (
            source_record_id varchar NOT NULL,
            source_id varchar NOT NULL,
            last_seen_run_id varchar,
            resource_type varchar,
            resource_id varchar,
            npi bigint,
            address_key uuid,
            premise_key uuid,
            first_line text,
            second_line text,
            city_name text,
            state_name text,
            state_code text,
            postal_code text,
            country_code text,
            phone_number text,
            lat double precision,
            long double precision
        );
        """
    )
    return stage_ref


async def _seed_archive_and_aliases(database: Any, schema_name: str, alias_ref: str, archive_ref: str) -> None:
    """Insert synthetic evidence-gated and numeric-grid archive targets and active aliases."""
    qschema = fhir._q(schema_name)
    await database.status(
        f"""
        INSERT INTO {archive_ref}
            (address_key, identity_key, premise_key, first_line, second_line,
             city_name, state_name, postal_code, country_code, lat, long, merged_into)
        VALUES
            ('{_EVID_TGT_KEY}', {qschema}.addr_identity_key_v1('100 Main St', 'Ste 200', 'Austin', 'TX', '78701', 'US'),
             '{_EVID_TGT_PREMISE}', '100 Main St', 'Ste 200', 'Austin', 'TX', '78701', 'US', 30.2672, -97.7431, NULL),
            ('{_GRID_TGT_KEY}', {qschema}.addr_identity_key_v1('500 N 4th Ave', NULL, 'Phoenix', 'AZ', '85004', 'US'),
             '{_GRID_TGT_PREMISE}', '500 N 4th Ave', NULL, 'Phoenix', 'AZ', '85004', 'US', 33.4484, -112.0740, NULL);
        """
    )
    await database.status(
        f"""
        INSERT INTO {alias_ref}
            (source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind, revoked_at)
        VALUES
            ('{_EVID_SRC_KEY}', {qschema}.addr_identity_key_v1('100 Main St', 'Suite 200', 'Austin', 'TX', '78701', 'US'),
             '{_EVID_TGT_KEY}', {qschema}.addr_identity_key_v1('100 Main St', 'Ste 200', 'Austin', 'TX', '78701', 'US'),
             '{address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}', NULL),
            ('{_GRID_SRC_KEY}', {qschema}.addr_identity_key_v1('500 4th Ave', NULL, 'Phoenix', 'AZ', '85004', 'US'),
             '{_GRID_TGT_KEY}', {qschema}.addr_identity_key_v1('500 N 4th Ave', NULL, 'Phoenix', 'AZ', '85004', 'US'),
             '{address_alias_sql.NUMERIC_GRID_ALIAS_KIND}', NULL);
        """
    )


async def _seed_stage_records(database: Any, stage_ref: str, *, duplicate_copies: int = 3) -> None:
    """Populate synthetic overlay stage rows covering NULL country, blank country, rejected, and grid rows."""
    await database.status(
        f"""
        INSERT INTO {stage_ref}
            (source_record_id, source_id, last_seen_run_id, resource_type, resource_id, npi,
             address_key, premise_key, first_line, second_line, city_name, state_name, state_code,
             postal_code, country_code, phone_number, lat, long)
        SELECT
            'evid-null-' || seq, 'src-a', 'run-1', 'PractitionerRole', 'pr-' || seq, 1000000000 + seq,
            '{_EVID_SRC_KEY}'::uuid, NULL::uuid, '100 Main St', 'Suite 200', 'Austin', 'TX', 'TX',
            '78701', NULL::text, '5125550100', CASE WHEN seq = 1 THEN 30.1111 ELSE NULL END::double precision, NULL::double precision
        FROM generate_series(1, :copies) AS seq
        UNION ALL
        SELECT
            'evid-blank-cc-' || seq, 'src-a', 'run-1', 'PractitionerRole', 'pr-cc-' || seq, 2000000000 + seq,
            '{_EVID_SRC_KEY}'::uuid, NULL::uuid, '100 Main St', 'Suite 200', 'Austin', 'TX', 'TX',
            '78701', '', '5125550101', NULL::double precision, -97.1111::double precision
        FROM generate_series(1, :copies) AS seq
        UNION ALL
        SELECT
            'evid-rejected-' || seq, 'src-a', 'run-1', 'PractitionerRole', 'pr-rej-' || seq, 3000000000 + seq,
            '{_EVID_SRC_KEY}'::uuid, NULL::uuid, 'REJECT 100 Main St', 'Suite 200', 'Austin', 'TX', 'TX',
            '78701', 'US', NULL::text, NULL::double precision, NULL::double precision
        FROM generate_series(1, 2) AS seq
        UNION ALL
        SELECT
            'grid-' || seq, 'src-b', 'run-2', 'Location', 'loc-' || seq, 4000000000 + seq,
            '{_GRID_SRC_KEY}'::uuid, NULL::uuid, '500 4th Ave', NULL::text, 'Phoenix', 'AZ', 'AZ',
            '85004', 'US', '6025550199', NULL::double precision, NULL::double precision
        FROM generate_series(1, :copies) AS seq
        UNION ALL
        SELECT
            'untouched-1', 'src-c', 'run-3', 'Location', 'loc-u', 5000000001,
            '{_UNTOUCHED_KEY}'::uuid, NULL::uuid, '900 Oak Blvd', NULL::text, 'Denver', 'CO', 'CO',
            '80202', 'US', NULL::text, 39.7392::double precision, -104.9903::double precision;
        """,
        copies=duplicate_copies,
    )


async def _snapshot_stage_state(database: Any, stage_ref: str) -> list[tuple[Any, ...]]:
    fetched = await database.all(
        f"""
        SELECT source_record_id, address_key::text, premise_key::text, lat, long
          FROM {stage_ref}
         ORDER BY source_record_id;
        """
    )
    return [tuple(entry) for entry in fetched]


async def _assert_no_leftover_scratch(database: Any, schema_name: str) -> None:
    leftover_scratch = await database.all(
        """
        SELECT cls.relname
          FROM pg_catalog.pg_class AS cls
          JOIN pg_catalog.pg_namespace AS ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relname LIKE 'provider_directory_address_overlay_stage_%';
        """,
        schema_name=schema_name,
    )
    assert leftover_scratch == []


def _has_node_under_gather(
    node: dict[str, Any],
    *,
    node_type: str,
    function_name: str | None = None,
    require_launched_workers: bool = False,
    under_gather: bool = False,
) -> bool:
    is_gather = node.get("Node Type") in {"Gather", "Gather Merge"}
    if is_gather and require_launched_workers:
        is_eligible_gather = int(node.get("Workers Launched", 0)) >= 1
    else:
        is_eligible_gather = is_gather
    inside_gather = under_gather or is_eligible_gather
    if inside_gather and node.get("Node Type") == node_type:
        if function_name is None or node.get("Function Name") == function_name:
            return True
    return any(
        _has_node_under_gather(
            child,
            node_type=node_type,
            function_name=function_name,
            require_launched_workers=require_launched_workers,
            under_gather=inside_gather,
        )
        for child in node.get("Plans", [])
        if isinstance(child, dict)
    )


async def run_parallel_ctas_parity_check(monkeypatch: Any) -> None:
    """Verify parallel CTAS rewrite matches single-statement rewrite row-for-row with zero scratch leak."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(alias_fast, "DEFAULT_ALIAS_PARALLEL_MIN_PAGES", 0)
        alias_ref, archive_ref, _state_ref = await _setup_alias_schema(database, schema_name)
        await _seed_archive_and_aliases(database, schema_name, alias_ref, archive_ref)

        parallel_stage = await _create_stage_table(database, schema_name, "overlay_stage_parallel")
        single_stage = await _create_stage_table(database, schema_name, "overlay_stage_single")
        await _seed_stage_records(database, parallel_stage, duplicate_copies=4)
        await _seed_stage_records(database, single_stage, duplicate_copies=4)

        with overlay_keys.build_scope("run-alias-fast", None):
            par_mat, par_res = await fhir._rewrite_address_overlay_alias_rows(
                parallel_stage, alias_ref, archive_ref, schema=schema_name
            )

        monkeypatch.setattr(alias_fast, "DEFAULT_ALIAS_PARALLEL_MIN_PAGES", 9999999)
        single_mat, single_res = await fhir._rewrite_address_overlay_alias_rows(
            single_stage, alias_ref, archive_ref, schema=schema_name
        )

        assert (par_mat, par_res) == (12, 0)
        assert (single_mat, single_res) == (12, 0)
        parallel_snapshot = await _snapshot_stage_state(database, parallel_stage)
        assert parallel_snapshot == await _snapshot_stage_state(database, single_stage)
        by_record = {entry[0]: entry for entry in parallel_snapshot}
        assert by_record["evid-null-1"] == ("evid-null-1", _EVID_TGT_KEY, _EVID_TGT_PREMISE, 30.1111, -97.7431)
        assert by_record["evid-null-2"] == ("evid-null-2", _EVID_TGT_KEY, _EVID_TGT_PREMISE, 30.2672, -97.7431)
        assert by_record["evid-blank-cc-1"] == ("evid-blank-cc-1", _EVID_TGT_KEY, _EVID_TGT_PREMISE, 30.2672, -97.1111)
        assert by_record["evid-rejected-1"][1] == _EVID_SRC_KEY
        assert by_record["grid-1"] == ("grid-1", _GRID_TGT_KEY, _GRID_TGT_PREMISE, 33.4484, -112.0740)
        assert by_record["untouched-1"][1] == _UNTOUCHED_KEY
        await _assert_no_leftover_scratch(database, schema_name)


async def run_violation_state_code_check(monkeypatch: Any) -> None:
    """Verify blank state_name with divergent state_code still triggers source_identity_mismatch."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        alias_ref, archive_ref, _state_ref = await _setup_alias_schema(database, schema_name)
        await _seed_archive_and_aliases(database, schema_name, alias_ref, archive_ref)
        state_stage = await _create_stage_table(database, schema_name, "overlay_stage_state_code")
        await database.status(
            f"""
            INSERT INTO {state_stage}
                (source_record_id, source_id, address_key, first_line, second_line,
                 city_name, state_name, state_code, postal_code, country_code)
            VALUES
                ('ok-state', 'src-a', '{_EVID_SRC_KEY}', '100 Main St', 'Suite 200', 'Austin', '', 'TX', '78701', 'US'),
                ('bad-state', 'src-a', '{_EVID_SRC_KEY}', '100 Main St', 'Suite 200', 'Austin', '', 'CA', '78701', 'US');
            """
        )
        violation = await fhir._address_overlay_alias_violation(schema_name, state_stage, alias_ref, archive_ref)
        assert violation is not None
        assert violation.violation_kind == "source_identity_mismatch"


async def run_merged_target_and_multiplicity_check(monkeypatch: Any) -> None:
    """Verify merged targets fail integrity checks and count every duplicate staged row in residuals."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        qschema = fhir._q(schema_name)
        alias_ref, archive_ref, _state_ref = await _setup_alias_schema(database, schema_name)
        await _seed_archive_and_aliases(database, schema_name, alias_ref, archive_ref)
        await database.status(
            f"""
            INSERT INTO {archive_ref}
                (address_key, identity_key, first_line, city_name, state_name, postal_code, country_code, merged_into)
            VALUES
                ('{_MISSING_TGT_KEY}', {qschema}.addr_identity_key_v1('200 Pine St', NULL, 'Dallas', 'TX', '75201', 'US'),
                 '200 Pine St', 'Dallas', 'TX', '75201', 'US', '{_MERGED_NEW_KEY}');
            """
        )
        await database.status(
            f"""
            INSERT INTO {alias_ref}
                (source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind, revoked_at)
            VALUES
                ('{_MISSING_SRC_KEY}', {qschema}.addr_identity_key_v1('200 Pine St', NULL, 'Dallas', 'TX', '75201', 'US'),
                 '{_MISSING_TGT_KEY}', {qschema}.addr_identity_key_v1('200 Pine St', NULL, 'Dallas', 'TX', '75201', 'US'),
                 '{address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}', NULL);
            """
        )
        merged_stage = await _create_stage_table(database, schema_name, "overlay_stage_merged_target")
        await database.status(
            f"""
            INSERT INTO {merged_stage}
                (source_record_id, source_id, address_key, first_line, city_name, state_name, state_code, postal_code, country_code)
            SELECT 'merged-' || seq, 'src-m', '{_MISSING_SRC_KEY}'::uuid, '200 Pine St', 'Dallas', 'TX', 'TX', '75201', 'US'
            FROM generate_series(1, 5) AS seq;
            """
        )
        merged_violation = await fhir._address_overlay_alias_violation(
            schema_name, merged_stage, alias_ref, archive_ref
        )
        assert merged_violation is not None
        assert merged_violation.violation_kind == "missing_or_merged_target"
        residual_sql = address_alias_sql.residual_alias_source_count_sql(
            schema=schema_name,
            stage_relation=merged_stage,
            archive_relation=archive_ref,
            alias_relation=alias_ref,
            has_evidence_match_fn=True,
            has_alias_kind=True,
        )
        assert int(await database.scalar(residual_sql) or 0) == 5


async def _seed_planner_stage_table(database: Any, stage_ref: str) -> None:
    """Seed enough distinct evidence candidates and padded untouched rows to trigger parallel workers and Tid Scan."""
    await database.status(
        f"""
        INSERT INTO {stage_ref}
            (source_record_id, source_id, address_key, first_line, second_line,
             city_name, state_name, state_code, postal_code, country_code)
        SELECT 'cand-' || seq, 'src-p', '{_EVID_SRC_KEY}'::uuid, '100 Main St', 'Ste ' || seq,
               'Austin', 'TX', 'TX', '78701', 'US'
        FROM generate_series(1, 250) AS seq
        UNION ALL
        SELECT 'pad-' || seq, 'src-pad', '{_UNTOUCHED_KEY}'::uuid, repeat('X', 300), NULL::text,
               'Denver', 'CO', 'CO', '80202', 'US'
        FROM generate_series(1, 20000) AS seq;
        """
    )
    await database.status(f"ANALYZE {stage_ref};")


async def run_parallel_planner_check(monkeypatch: Any) -> None:
    """Verify actual CTAS plans run parallel workers inside Gather and UPDATE picks Tid Scan naturally."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        alias_ref, archive_ref, _state_ref = await _setup_alias_schema(database, schema_name)
        await _seed_archive_and_aliases(database, schema_name, alias_ref, archive_ref)
        stage_ref = await _create_stage_table(database, schema_name, "overlay_stage_plan")
        await _seed_planner_stage_table(database, stage_ref)
        cand_ref = fhir._unscoped_qt(schema_name, "overlay_cand_plan")
        validated_ref = fhir._unscoped_qt(schema_name, "overlay_val_plan")

        async with database.transaction():
            await database.status("SET LOCAL max_parallel_workers_per_gather = 4;")
            await database.status("SET LOCAL min_parallel_table_scan_size = 0;")
            await database.status("SET LOCAL parallel_setup_cost = 0;")
            await database.status("SET LOCAL parallel_tuple_cost = 0;")
            cand_plan = await database.scalar(
                f"EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) {alias_fast._candidate_ctas_sql(cand_ref, stage_ref, alias_ref, archive_ref)}"
            )
        assert _has_node_under_gather(
            cand_plan[0]["Plan"], node_type="Hash Join", require_launched_workers=True
        ) or _has_node_under_gather(cand_plan[0]["Plan"], node_type="Nested Loop", require_launched_workers=True)

        await database.status(f"ALTER TABLE {cand_ref} SET (parallel_workers = 4);")
        await database.status(f"ANALYZE {cand_ref};")
        async with database.transaction():
            await database.status("SET LOCAL max_parallel_workers_per_gather = 4;")
            await database.status("SET LOCAL min_parallel_table_scan_size = 0;")
            await database.status("SET LOCAL parallel_setup_cost = 0;")
            await database.status("SET LOCAL parallel_tuple_cost = 0;")
            val_plan = await database.scalar(
                f"EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) {alias_fast._validated_ctas_sql(validated_ref, cand_ref, fhir._q(schema_name))}"
            )
        assert _has_node_under_gather(
            val_plan[0]["Plan"],
            node_type="Function Scan",
            function_name="addr_evidence_alias_match_v1",
            require_launched_workers=True,
        )

        await database.status(f"ANALYZE {validated_ref};")
        assignments = ", ".join(f"{col} = {expr}" for col, expr in fhir.address_overlay_alias_columns().items())
        update_plan = await database.scalar(
            f"EXPLAIN (FORMAT JSON) {alias_fast._tid_update_sql(stage_ref, validated_ref, assignments)}"
        )
        assert "Tid Scan" in json.dumps(update_plan)


async def run_parallel_stage_indexes_check(monkeypatch: Any) -> None:
    """Verify bounded parallel stage-only index builder creates all seven valid indexes."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(alias_fast, "DEFAULT_STAGE_INDEX_CONCURRENCY", 3)
        stage_table = "provider_directory_address_overlay_stage_idxtest"
        stage_ref = await _create_stage_table(database, schema_name, stage_table)
        await _seed_stage_records(database, stage_ref, duplicate_copies=5)
        await fhir._create_address_overlay_stage_indexes(schema_name, stage_table)

        index_rows = await database.all(
            """
            SELECT cls.relname, idx.indisvalid
              FROM pg_catalog.pg_index AS idx
              JOIN pg_catalog.pg_class AS cls ON cls.oid = idx.indexrelid
              JOIN pg_catalog.pg_class AS tbl ON tbl.oid = idx.indrelid
              JOIN pg_catalog.pg_namespace AS ns ON ns.oid = tbl.relnamespace
             WHERE ns.nspname = :schema_name
               AND tbl.relname = :table_name;
            """,
            schema_name=schema_name,
            table_name=stage_table,
        )
        index_status_by_name = {entry[0]: bool(entry[1]) for entry in index_rows}
        for suffix in (
            "source_record_idx",
            "source_run_resource_idx",
            "npi_premise_key_idx",
            "phone_idx",
            "npi_idx",
            "address_key_idx",
            "source_idx",
        ):
            assert index_status_by_name.get(fhir._address_overlay_index_name(stage_table, suffix)) is True


async def run_multi_hop_cleanup_check(monkeypatch: Any) -> None:
    """Verify frozen multi-hop alias chains fail closed and leave zero scratch tables."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(alias_fast, "DEFAULT_ALIAS_PARALLEL_MIN_PAGES", 0)
        qschema = fhir._q(schema_name)
        alias_ref, archive_ref, _state_ref = await _setup_alias_schema(database, schema_name)
        await _seed_archive_and_aliases(database, schema_name, alias_ref, archive_ref)
        await database.status(
            f"""
            INSERT INTO {alias_ref}
                (source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind, revoked_at)
            VALUES
                ('{_EVID_TGT_KEY}', {qschema}.addr_identity_key_v1('100 Main St', 'Ste 200', 'Austin', 'TX', '78701', 'US'),
                 '{_GRID_TGT_KEY}', {qschema}.addr_identity_key_v1('500 N 4th Ave', NULL, 'Phoenix', 'AZ', '85004', 'US'),
                 '{address_alias_sql.NUMERIC_GRID_ALIAS_KIND}', NULL);
            """
        )
        stage_ref = await _create_stage_table(database, schema_name, "overlay_stage_multihop")
        await database.status(
            f"""
            INSERT INTO {stage_ref}
                (source_record_id, source_id, address_key, first_line, second_line,
                 city_name, state_name, state_code, postal_code, country_code)
            VALUES
                ('hop-1', 'src-h', '{_EVID_SRC_KEY}', '100 Main St', 'Suite 200', 'Austin', 'TX', 'TX', '78701', 'US'),
                ('hop-2', 'src-h', '{_EVID_TGT_KEY}', '100 Main St', 'Ste 200', 'Austin', 'TX', 'TX', '78701', 'US');
            """
        )
        with pytest.raises(RuntimeError, match="frozen candidate multi-hop"):
            with overlay_keys.build_scope("run-multihop", None):
                await fhir._rewrite_address_overlay_alias_rows(stage_ref, alias_ref, archive_ref, schema=schema_name)
        await _assert_no_leftover_scratch(database, schema_name)


async def run_live_table_sequential_guard_check(monkeypatch: Any) -> None:
    """Verify live serving table index builds stay sequential even when parallel=True is passed."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        live_table = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
        await _create_stage_table(database, schema_name, live_table)
        parallel_calls = []

        async def _unexpected_bounded(factories, *, concurrency):
            parallel_calls.append((len(factories), concurrency))

        monkeypatch.setattr(alias_fast.role_parallel, "_run_bounded", _unexpected_bounded)
        await fhir._create_provider_directory_address_overlay_indexes(
            schema_name,
            live_table,
            include_premise_index=False,
            include_scope_index=False,
            parallel=True,
        )
        assert parallel_calls == []
