# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and PostgreSQL parity tests for two-stage parallel PractitionerRole overlay inserts."""

from __future__ import annotations

import importlib
import json
from datetime import datetime

import pytest

from process import provider_directory_address_batch as overlay_batch
from process import provider_directory_address_overlay_keys as overlay_keys
from process import provider_directory_address_overlay_role_parallel as role_parallel
from tests import provider_directory_address_batch_support as batch_support
from tests.provider_directory_profile_delta_test_support import _delta_database
from tests.test_address_format_db import _load_migration
from tests.test_provider_directory_practitioner_address_overlay_db import _install_canonical_functions

fhir = importlib.import_module("process.provider_directory_fhir")

COMPARE_COLUMNS_SQL = (
    "source_record_id, source_id, last_seen_run_id, resource_type, resource_id, npi, "
    "address_key::text, premise_key::text, first_line, second_line, city_name, state_name, state_code, "
    "postal_code, country_code, formatted_address, formatted_address_version, formatted_address_source, "
    "telephone_number, fax_number, phone_number, fax_number_digits, lat, long, address_precision, "
    "source_updated_at, member_record_ids"
)

_LOCATION_FIXTURE_ROWS = (
    (
        "src-a",
        "loc-1",
        "active",
        "instance",
        "100 Main St",
        "Ste 100",
        "Austin",
        "TX",
        "TX",
        "78701",
        "US",
        "(512) 555-0100",
        "5125550100",
        "(512) 555-0101",
        "5125550101",
        None,
        None,
        "[]",
        datetime(2026, 12, 2, 0, 0, 0),
    ),
    (
        "src-a",
        "loc-2",
        "active",
        "instance",
        "100 Main St",
        "Ste 100",
        "Austin",
        "TX",
        "TX",
        "78701",
        "US",
        "(512) 555-0100",
        "5125550100",
        "(512) 555-0101",
        "5125550101",
        None,
        None,
        "[]",
        datetime(2026, 12, 3, 0, 0, 0),
    ),
    (
        "src-a",
        "loc-no-phone",
        "active",
        "instance",
        "200 Oak Ave",
        None,
        "Austin",
        "TX",
        "TX",
        "78702",
        "US",
        "ignored-raw-phone",
        None,
        None,
        None,
        "30.2672",
        "-97.7431",
        "[]",
        None,
    ),
    (
        "src-a",
        "loc-svc",
        "active",
        "instance",
        "300 Pine Rd",
        None,
        "Dallas",
        "TX",
        "TX",
        "75201",
        "US",
        None,
        None,
        None,
        None,
        None,
        None,
        "[]",
        datetime(2026, 12, 6, 0, 0, 0),
    ),
    (
        "src-a",
        "loc-inactive",
        "inactive",
        "instance",
        "400 Elm St",
        None,
        "Austin",
        "TX",
        "TX",
        "78703",
        "US",
        None,
        None,
        None,
        None,
        None,
        None,
        "[]",
        datetime(2026, 12, 1, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-phys",
        "active",
        "instance",
        "500 Congress Ave",
        None,
        "Austin",
        "TX",
        "TX",
        "78701",
        "US",
        None,
        None,
        None,
        None,
        None,
        None,
        '[{"use":"work","type":"physical"}]',
        datetime(2026, 12, 5, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-kind",
        "active",
        "kind",
        "600 Kind Way",
        None,
        "Austin",
        "TX",
        "TX",
        "78701",
        "US",
        None,
        None,
        None,
        None,
        None,
        None,
        '[{"use":"work","type":"physical"}]',
        datetime(2026, 12, 5, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-postal",
        "active",
        "instance",
        "700 Mail Way",
        None,
        "Austin",
        "TX",
        "TX",
        "78701",
        "US",
        None,
        None,
        None,
        None,
        None,
        None,
        '[{"use":"work","type":"postal"}]',
        datetime(2026, 12, 5, 0, 0, 0),
    ),
)

_ROLE_FIXTURE_ROWS = (
    (
        "src-a",
        "role-b",
        "run-1",
        None,
        True,
        "Practitioner/prac-1",
        '["Location/loc-2", "loc-2"]',
        "[]",
        None,
        datetime(2026, 12, 5, 0, 0, 0),
    ),
    (
        "src-a",
        "role-a",
        "run-1",
        None,
        True,
        "Practitioner/prac-1",
        '["Location/loc-1", "Location/loc-inactive"]',
        "[]",
        "[]",
        None,
    ),
    (
        "src-a",
        "role-phone",
        "run-1",
        None,
        True,
        "Practitioner/prac-1",
        '["Location/loc-no-phone"]',
        "[]",
        json.dumps([{"system": "phone", "value": "(512) 555-0155"}, {"system": "fax", "value": "(512) 555-0156"}]),
        None,
    ),
    (
        "src-a",
        "role-prac-fallback",
        "run-1",
        None,
        True,
        "Practitioner/prac-1",
        '["Location/loc-no-phone"]',
        "[]",
        None,
        None,
    ),
    (
        "src-a",
        "role-svc",
        "run-1",
        None,
        True,
        "Practitioner/prac-2",
        "[]",
        '["HealthcareService/svc-1"]',
        None,
        datetime(2026, 12, 7, 0, 0, 0),
    ),
    (
        "src-a",
        "role:colon:1",
        "run-1",
        1999999999,
        True,
        "Practitioner/prac-null-npi",
        '["Location/loc-1"]',
        "[]",
        None,
        datetime(2026, 12, 8, 0, 0, 0),
    ),
    (
        "src-a",
        "role:colon:2",
        "run-1",
        1999999999,
        True,
        "Practitioner/prac-null-npi",
        '["Location/loc-2"]',
        "[]",
        None,
        datetime(2026, 12, 9, 0, 0, 0),
    ),
    (
        "src-a",
        "role-inactive-prac",
        "run-1",
        None,
        True,
        "Practitioner/prac-inactive",
        '["Location/loc-1"]',
        "[]",
        None,
        datetime(2026, 12, 1, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-role-ok",
        "run-1",
        None,
        True,
        "Practitioner/prac-cms",
        '["Location/cms-phys", "Location/cms-kind", "Location/cms-postal", "cms-phys"]',
        "[]",
        None,
        datetime(2026, 12, 6, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-role-svc",
        "run-1",
        None,
        True,
        "Practitioner/prac-cms",
        "[]",
        '["HealthcareService/svc-cms"]',
        None,
        datetime(2026, 12, 7, 0, 0, 0),
    ),
    (
        "cms-npd",
        "cms-role-bad-ref",
        "run-1",
        None,
        True,
        "prac-cms",
        '["Location/cms-phys"]',
        "[]",
        None,
        datetime(2026, 12, 6, 0, 0, 0),
    ),
)


def test_role_ctid_predicates_cover_heap_exhaustively():
    """Chunking produces contiguous, open-tailed Tid Range Scan predicates."""
    assert role_parallel.role_ctid_predicates(0, concurrency=6) == ("",)
    assert role_parallel.role_ctid_predicates(10_000, concurrency=6) == ("",)
    small_chunks = role_parallel.role_ctid_predicates(50_000, concurrency=6)
    assert len(small_chunks) == 7
    assert small_chunks[0] == "role.ctid < '(8192,0)'::tid"
    assert small_chunks[-1] == "role.ctid >= '(49152,0)'::tid"
    large_chunks = role_parallel.role_ctid_predicates(12_243_591, concurrency=6)
    assert len(large_chunks) == 123
    assert large_chunks[0] == "role.ctid < '(100000,0)'::tid"
    assert large_chunks[1] == "(role.ctid >= '(100000,0)'::tid AND role.ctid < '(200000,0)'::tid)"
    assert large_chunks[-1] == "role.ctid >= '(12200000,0)'::tid"


def test_partition_count_and_work_mem_validation(monkeypatch):
    """Partition counts scale with heap size and invalid work_mem falls back safely."""
    assert role_parallel.partition_count_for_pages(50_000) == 8
    assert role_parallel.partition_count_for_pages(250_000) == 16
    assert role_parallel.partition_count_for_pages(2_000_000) == 64
    assert role_parallel.final_partition_count_for_pages(50_000) == 8
    assert role_parallel.final_partition_count_for_pages(250_000) == 16
    assert role_parallel.final_partition_count_for_pages(2_000_000) == 128
    monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_WORK_MEM", "512MB")
    assert role_parallel.configured_role_work_mem() == "512MB"
    monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_WORK_MEM", "512MB; DROP TABLE users")
    assert role_parallel.configured_role_work_mem() == role_parallel.DEFAULT_ROLE_WORK_MEM


async def _create_parity_schema(database, schema_name: str) -> None:
    """Create canonical functions, typed FHIR resource tables, archive tables, and stages."""
    await _install_canonical_functions(database, schema_name)
    formatter = _load_migration()
    await database.status(formatter._humanize_component_function_sql(schema_name))
    await database.status(formatter._formatted_address_function_sql(schema_name))
    for resource_type in ("Practitioner", "Location", "HealthcareService", "PractitionerRole"):
        model = fhir.RESOURCE_MODELS_BY_TYPE[resource_type]
        await database.status(
            fhir._provider_directory_artifact_scope_table_sql(model, schema_name, model.__tablename__)
        )
        await database.status(
            f'ALTER TABLE "{schema_name}"."{model.__tablename__}" ADD PRIMARY KEY (source_id, resource_id);'
        )
    await database.status(
        f'CREATE TABLE "{schema_name}"."address_archive_v2" ('
        "address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid, lat numeric, long numeric);"
    )
    await database.status(
        f'CREATE TABLE "{schema_name}"."address_alias_v1" ('
        "source_address_key uuid PRIMARY KEY, target_address_key uuid, revoked_at timestamp);"
    )
    for stage_name in ("baseline_stage", "parallel_stage"):
        await database.status(fhir.provider_directory_address_overlay_table_sql(schema_name, stage_name))


async def _seed_practitioners_and_services(database, schema_name: str) -> None:
    """Seed practitioners (with phone/fax fallback, inactive, null NPI) and healthcare services."""
    prac_rows = [
        (
            "src-a",
            "prac-1",
            1234567890,
            True,
            json.dumps([{"system": "phone", "value": "(512) 555-0199"}, {"system": "fax", "value": "(512) 555-0198"}]),
            datetime(2026, 12, 10, 0, 0, 0),
        ),
        ("src-a", "prac-2", 1234567891, True, None, datetime(2026, 12, 1, 0, 0, 0)),
        ("src-a", "prac-inactive", 1234567892, False, "[]", datetime(2026, 12, 1, 0, 0, 0)),
        ("src-a", "prac-null-npi", None, True, "[]", datetime(2026, 12, 4, 0, 0, 0)),
        ("cms-npd", "prac-cms", 2234567890, True, "[]", datetime(2026, 12, 2, 0, 0, 0)),
    ]
    for source_id, resource_id, npi, is_active, telecom, updated_at in prac_rows:
        await database.status(
            f'INSERT INTO "{schema_name}"."provider_directory_practitioner" '
            "(source_id, resource_id, npi, active, telecom, updated_at) "
            "VALUES (:source_id, :resource_id, :npi, :is_active, CAST(:telecom AS jsonb), :updated_at)",
            source_id=source_id,
            resource_id=resource_id,
            npi=npi,
            is_active=is_active,
            telecom=telecom,
            updated_at=updated_at,
        )
    await database.status(
        f'INSERT INTO "{schema_name}"."provider_directory_healthcare_service" '
        "(source_id, resource_id, active, location_refs) VALUES "
        "('src-a', 'svc-1', true, '[\"Location/loc-svc\"]'::jsonb), "
        "('cms-npd', 'svc-cms', true, '[\"Location/cms-phys\"]'::jsonb)"
    )


async def _seed_locations(database, schema_name: str) -> None:
    """Seed standard, inactive, missing-phone, service-referenced, and CMS locations."""
    for location_row in _LOCATION_FIXTURE_ROWS:
        params_by_col = {f"v{col_idx}": field_value for col_idx, field_value in enumerate(location_row)}
        await database.status(
            f'INSERT INTO "{schema_name}"."provider_directory_location" '
            "(source_id, resource_id, status, mode, first_line, second_line, city_name, state_name, state_code, "
            "postal_code, country_code, telephone_number, phone_number, fax_number, fax_number_digits, "
            "latitude, longitude, addresses, updated_at) VALUES "
            "(:v0, :v1, :v2, :v3, :v4, :v5, :v6, :v7, :v8, :v9, :v10, :v11, :v12, :v13, :v14, :v15, :v16, "
            "CAST(:v17 AS jsonb), :v18)",
            **params_by_col,
        )


async def _seed_roles_and_archive(database, schema_name: str) -> None:
    """Seed practitioner roles covering collapse, fallback, colon guards, and archive coordinates."""
    for role_row in _ROLE_FIXTURE_ROWS:
        params_by_col = {f"v{col_idx}": field_value for col_idx, field_value in enumerate(role_row)}
        await database.status(
            f'INSERT INTO "{schema_name}"."provider_directory_practitioner_role" '
            "(source_id, resource_id, last_seen_run_id, npi, active, practitioner_ref, "
            "location_refs, healthcare_service_refs, telecom, updated_at) VALUES "
            "(:v0, :v1, :v2, :v3, :v4, :v5, CAST(:v6 AS jsonb), CAST(:v7 AS jsonb), CAST(:v8 AS jsonb), :v9)",
            **params_by_col,
        )
    archive_key = await database.scalar(
        f"SELECT \"{schema_name}\".addr_key_v1('100 Main St', 'Ste 100', 'Austin', 'TX', '78701', 'US')"
    )
    await database.status(
        f'INSERT INTO "{schema_name}"."address_archive_v2" (address_key, premise_key, merged_into, lat, long) '
        "VALUES (:key, :premise, NULL, 30.2700, -97.7400)",
        key=archive_key,
        premise="11111111-1111-1111-1111-111111111111",
    )


async def _run_role_insert_variant(
    schema_name: str,
    stage_table: str,
    owner_run_id: str,
    source_ids: list[str],
    *,
    reporter=None,
) -> dict[str, int]:
    """Run insert_components for practitioner_role inside archive and native-batch scopes."""
    params_by_name = {"source_ids": source_ids}
    with overlay_keys.build_scope(owner_run_id, reporter):
        async with (
            overlay_batch.archive_scope(fhir, schema_name),
            overlay_batch.scope(fhir, schema_name, None, source_ids, ("practitioner_role",)),
        ):
            counts_by_component, _ = await overlay_keys.insert_components(
                fhir,
                schema_name,
                stage_table,
                None,
                source_ids,
                params_by_name,
                ("practitioner_role",),
            )
    return counts_by_component


def _assert_collapsed_edge_cases(parallel_rows: list) -> None:
    """Verify cross-chunk collapse, archive hydration, and colon-guard singleton behavior."""
    rows_by_id = {entry._mapping["source_record_id"]: entry._mapping for entry in parallel_rows}
    role_a_key = "provider_directory_fhir:practitioner_role:src-a:role-a:loc-1"
    role_b_key = "provider_directory_fhir:practitioner_role:src-a:role-b:loc-2"
    assert rows_by_id[role_a_key]["member_record_ids"] == [role_a_key, role_b_key]
    assert rows_by_id[role_a_key]["resource_id"] == "role-a"
    assert str(rows_by_id[role_a_key]["source_updated_at"]) == "2026-12-05 00:00:00"
    assert str(rows_by_id[role_a_key]["premise_key"]) == "11111111-1111-1111-1111-111111111111"
    colon_1_key = "provider_directory_fhir:practitioner_role:src-a:role:colon:1:loc-1"
    colon_2_key = "provider_directory_fhir:practitioner_role:src-a:role:colon:2:loc-2"
    assert rows_by_id[colon_1_key]["member_record_ids"] is None
    assert rows_by_id[colon_2_key]["member_record_ids"] is None


@pytest.mark.asyncio
async def test_parallel_role_insert_matches_single_statement_bit_for_bit(monkeypatch):
    """Two-stage parallel PractitionerRole insert matches the baseline SQL across all edge cases."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _create_parity_schema(database, schema_name)
        await _seed_practitioners_and_services(database, schema_name)
        await _seed_locations(database, schema_name)
        await _seed_roles_and_archive(database, schema_name)
        source_ids = ["src-a", "cms-npd"]

        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "999999999")
        baseline_counts_by_component = await _run_role_insert_variant(
            schema_name, "baseline_stage", "run-baseline", source_ids
        )

        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_SCOPED_SMALL_MAX_ROWS", "0")
        monkeypatch.setenv("HLTHPRT_OVERLAY_STAGING_CONCURRENCY", "4")
        if overlay_keys._native_location_batch(fhir) is None:
            monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)
        monkeypatch.setattr(
            role_parallel,
            "role_ctid_predicates",
            lambda _pages, *, concurrency: ("role.ctid < '(0,5)'::tid", "role.ctid >= '(0,5)'::tid"),
        )
        created_tables: list[str] = []
        original_name_fn = fhir._address_overlay_stage_table_name

        def track_stage_name(run_id=None):
            stage_name = original_name_fn(run_id)
            created_tables.append(stage_name)
            return stage_name

        monkeypatch.setattr(fhir, "_address_overlay_stage_table_name", track_stage_name)
        recorded_steps: list[str] = []

        async def record_step(*, message: str) -> None:
            recorded_steps.append(message)

        parallel_counts_by_component = await _run_role_insert_variant(
            schema_name, "parallel_stage", "run-parallel", source_ids, reporter=record_step
        )

        assert parallel_counts_by_component == baseline_counts_by_component
        assert parallel_counts_by_component["practitioner_role"] == 7
        assert any("practitioner_role stage1 chunks=2" in msg for msg in recorded_steps)
        assert len(created_tables) >= 9
        baseline_rows = await database.all(
            f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."baseline_stage" ORDER BY source_record_id'
        )
        parallel_rows = await database.all(
            f'SELECT {COMPARE_COLUMNS_SQL} FROM "{schema_name}"."parallel_stage" ORDER BY source_record_id'
        )
        assert list(map(tuple, parallel_rows)) == list(map(tuple, baseline_rows))
        _assert_collapsed_edge_cases(parallel_rows)
        assert all(fhir._is_address_overlay_stage_table_name(stage_name) for stage_name in created_tables)
        assert await batch_support.remaining_batch_tables(database, schema_name) == 0


@pytest.mark.asyncio
async def test_parallel_role_skips_unindexed_nonstaged_table(monkeypatch):
    """Tables without staged override or unique (source_id, resource_id) fall back cleanly."""
    async with _delta_database(monkeypatch) as (database, schema_name):
        monkeypatch.setattr(fhir, "db", database)
        await _install_canonical_functions(database, schema_name)
        model = fhir.RESOURCE_MODELS_BY_TYPE["PractitionerRole"]
        await database.status(
            fhir._provider_directory_artifact_scope_table_sql(model, schema_name, model.__tablename__)
        )
        loc_model = fhir.RESOURCE_MODELS_BY_TYPE["Location"]
        await database.status(
            fhir._provider_directory_artifact_scope_table_sql(loc_model, schema_name, loc_model.__tablename__)
        )
        monkeypatch.setenv("HLTHPRT_OVERLAY_ROLE_PARALLEL_MIN_PAGES", "0")
        if overlay_keys._native_location_batch(fhir) is None:
            monkeypatch.setattr(role_parallel, "_is_parallel_role_enabled", lambda _fhir: True)
        plan = await role_parallel.inspect_parallel_role_plan(fhir, schema_name)
        assert plan is None

        staged_name = "pdra_staged_role_heap"
        await database.status(fhir._provider_directory_artifact_scope_table_sql(model, schema_name, staged_name))
        token = fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.set(
            {"provider_directory_practitioner_role": staged_name}
        )
        try:
            staged_plan = await role_parallel.inspect_parallel_role_plan(fhir, schema_name)
        finally:
            fhir._PROVIDER_DIRECTORY_ARTIFACT_RELATION_OVERRIDES.reset(token)
        assert staged_plan is not None
        assert staged_plan.partition_count == 8
        assert staged_plan.use_separate_transactions is True


@pytest.mark.asyncio
async def test_parallel_role_skips_db_query_without_native_batch(monkeypatch):
    """Disabling the native location batch skips parallel inspection without querying the DB."""
    monkeypatch.setattr(overlay_keys, "_native_location_batch", lambda _fhir: None)
    fake_db = type("FakeDB", (), {"engine": object()})()
    fake_fhir = type("FakeFhir", (), {"db": fake_db})()
    assert await role_parallel.inspect_parallel_role_plan(fake_fhir, "mrf") is None
