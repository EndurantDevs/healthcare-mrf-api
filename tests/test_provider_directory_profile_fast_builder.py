# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and PostgreSQL tests for fast zero-custody Provider Directory profile rebuilds."""

from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy import text as sa_text

from api import control_imports
from api.endpoint import npi as npi_endpoint
from api.provider_directory_source_worker import _is_ordinary_overlay_launch
from api.provider_profile import compose_provider_profile
from api.provider_profile_snapshot import PROFILE_CANONICAL_TARGETS_SQL
from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_named_edition as named_edition
from process import provider_directory_profile_fast_builder as fast_builder
from process.provider_directory_profile_fast_extract import (
    EditionMetadata,
    SourceDescriptor,
    assemble_npi_profile_row,
    extract_practitioner_facts,
    extract_role_facts,
    fast_json_dumps,
    normalize_fhir_ref,
    parse_valid_npi,
)
from process.provider_directory_profile_fast_workers import run_tasks_in_process_pool
from tests.provider_directory_entities_postgres_support import directory_database

VALID_NPI = 1000000004
INVALID_NPI = 9999999999


def _sleep_and_report_pid(pid_file: str, wait_for_file: str | None, duration_s: float) -> int:
    with open(pid_file, "w", encoding="utf-8") as handle:
        handle.write(str(os.getpid()))
    if wait_for_file is not None:
        deadline = time.monotonic() + 15.0
        while not os.path.exists(wait_for_file) and time.monotonic() < deadline:
            time.sleep(0.02)
    time.sleep(duration_s)
    return os.getpid()


@pytest.mark.asyncio
async def test_run_tasks_in_process_pool_terminates_active_workers_on_error(tmp_path):
    """Verify exceptional cleanup terminates and joins active spawn workers promptly."""
    pid_file = str(tmp_path / "worker.pid")
    cancel_times: list[float] = []

    async def fail_on_first_completion() -> None:
        cancel_times.append(time.monotonic())
        if len(cancel_times) >= 3:
            raise RuntimeError("cancelled")

    with pytest.raises(RuntimeError, match="cancelled"):
        await run_tasks_in_process_pool(
            2,
            _sleep_and_report_pid,
            [(str(tmp_path / "fast.pid"), pid_file, 0.02), (pid_file, None, 60.0)],
            cancel_check=fail_on_first_completion,
        )
    cleanup_elapsed_s = time.monotonic() - cancel_times[-1]
    assert cleanup_elapsed_s < 10.0
    assert os.path.exists(pid_file)
    worker_pid = int(open(pid_file, encoding="utf-8").read().strip())
    with pytest.raises(ProcessLookupError):
        os.kill(worker_pid, 0)


def test_profile_rebuild_contract_and_concurrency_isolation():
    """Verify closed contract admission and non-conflict with overlay operations."""
    valid_params_by_name = {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "profile_rebuild",
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
    }
    assert fast_builder.is_ordinary_profile_rebuild_request(valid_params_by_name) is True
    assert (
        fast_builder.is_ordinary_profile_rebuild_request(
            {**valid_params_by_name, "run_id": "run-1"}, allow_runtime_keys=True
        )
        is True
    )
    assert fast_builder.is_ordinary_profile_rebuild_request({**valid_params_by_name, "import_resources": True}) is False
    assert fast_builder.is_ordinary_profile_rebuild_request({**valid_params_by_name, "extra": 1}) is False
    assert _is_ordinary_overlay_launch(valid_params_by_name) is True

    rebuild_op = control_imports._provider_directory_operation(valid_params_by_name)
    assert rebuild_op == ("profile_rebuild", frozenset(), None)
    overlay_op = control_imports._provider_directory_operation(
        {**valid_params_by_name, "publish_artifacts_targets": "address_overlay_compact"}
    )
    assert control_imports._has_provider_directory_operation_conflict(rebuild_op, overlay_op) is False
    assert control_imports._has_provider_directory_operation_conflict(overlay_op, rebuild_op) is False
    assert control_imports._has_provider_directory_operation_conflict(rebuild_op, rebuild_op) is True


def test_reference_normalization_and_npi_validation():
    """Verify NPI Luhn filtering and FHIR reference normalization."""
    assert parse_valid_npi(VALID_NPI) == VALID_NPI
    assert parse_valid_npi(str(VALID_NPI)) == VALID_NPI
    assert parse_valid_npi(INVALID_NPI) is None
    assert parse_valid_npi("123") is None
    assert normalize_fhir_ref("Practitioner/abc-123/_history/7?foo=1", "Practitioner") == "abc-123"
    assert normalize_fhir_ref("https://example.test/fhir/Organization/#org_1/", "Organization") == "#org_1"
    assert normalize_fhir_ref("bare-id-1", "Practitioner") == "bare-id-1"
    assert normalize_fhir_ref("Location/loc-1", "Practitioner") is None


def test_extract_practitioner_and_role_facts_filters_junk_and_normalizes_languages():
    """Verify language normalization, junk coding filtering, and period currentness."""
    practitioner_by_field = {
        "npi": str(VALID_NPI),
        "active": True,
        "full_name": "Alex Example",
        "administrative_gender": "female",
        "age_years": 42,
        "age_as_of": "2026-12-20",
        "communication_codes": [
            {"system": "urn:ietf:bcp:47", "code": None, "display": None},
            {"system": "urn:ietf:bcp:47", "code": "en-US", "display": "English"},
            {"system": "urn:ietf:bcp:47", "code": None, "display": "Castilian"},
            {"system": "urn:ietf:bcp:47", "code": "FRO", "display": "French"},
            {"system": "urn:ietf:bcp:47", "code": "UNK", "display": "Unknown"},
        ],
        "qualifications": [
            {
                "code_codes": [
                    {"system": "http://terminology.hl7.org/CodeSystem/v2-0360", "code": "DO", "display": "DO"}
                ],
                "identifiers": [
                    {
                        "type_codes": [{"system": "http://terminology.hl7.org/CodeSystem/v2-0203", "code": "SL"}],
                        "value": "EX-LIC-42",
                    }
                ],
                "period_start": "2020-01-01",
                "period_end": "2030-01-01",
            },
            {"code_codes": [{"code": "MD"}], "period_end": "2020-01-01"},
        ],
        "telecom": [{"system": "phone", "value": "555-0100", "use": "work"}],
    }
    prac_facts = extract_practitioner_facts(practitioner_by_field, "2026-12-20")
    lang_codes = sorted(fact_val["codes"][0]["code"] for ftype, _fkey, fact_val in prac_facts if ftype == "language")
    assert lang_codes == ["en", "es", "fr"]
    assert any(ftype == "credential" and fact_val["coding"]["code"] == "DO" for ftype, _fkey, fact_val in prac_facts)
    assert not any(
        ftype == "credential" and fact_val["coding"]["code"] == "MD" for ftype, _fkey, fact_val in prac_facts
    )
    assert any(ftype == "qualification_detail" for ftype, _fkey, _fact_val in prac_facts)

    role_by_field = {
        "active": True,
        "organization_ref": "Organization/org-1/_history/2",
        "specialty_codes": [{"code": "208100000X", "display": "Physical Medicine & Rehabilitation"}],
        "new_patient_acceptance": [{"code": "existptfam"}],
        "telehealth": [{"supported": True}],
        "accepting_medicaid": True,
    }
    role_facts = extract_role_facts(role_by_field, {"org-1": ("Example Hospital", True, ["prov"])}, "2026-12-20")
    assert {ftype for ftype, _fkey, _fact_val in role_facts} == {
        "specialty",
        "new_patient_acceptance",
        "telehealth",
        "accepting_medicaid",
        "organization",
    }


def test_assemble_npi_profile_row_merges_multi_alias_and_counts_evidence():
    """Verify multi-alias endpoint counting and summed resource evidence counts."""
    src_a = SourceDescriptor("src-a", "ep-1", "ds-1", "https://a.example", "Payer A", "Plan A")
    src_b = SourceDescriptor("src-b", "ep-1", "ds-1", "https://a.example", "Payer A", "Plan B")
    src_c = SourceDescriptor("src-c", "ep-2", "ds-2", "https://c.example", "Payer C", None)
    ed1 = EditionMetadata(0, "ep-1", "ds-1", "ed_1", ("src-a", "src-b"), (src_a, src_b), None, False)
    ed2 = EditionMetadata(1, "ep-2", "ds-2", "ed_2", ("src-c",), (src_c,), None, True)
    observed = datetime(2026, 12, 20, 12, 0, 0)
    lang_by_field = {"codes": [{"system": "urn:ietf:bcp:47", "code": "es", "display": "Spanish"}]}
    assembled = assemble_npi_profile_row(
        VALID_NPI,
        [
            ("language", "k_es", lang_by_field, 0, "Practitioner", "p-1", 4, observed),
            ("language", "k_es", lang_by_field, 1, "Practitioner", "p-2", 3, observed),
        ],
        {0: ed1, 1: ed2},
        "pdprofile_" + "a" * 32,
        observed,
    )
    assert assembled is not None
    profile_by_field = json.loads(assembled[1])
    evidence_by_field = json.loads(assembled[2])
    assert assembled[6] == 3
    assert assembled[7] == 2
    lang_item = profile_by_field["facts"]["language"]["items"][0]
    assert lang_item["evidence_count"] == 7
    assert lang_item["source_count"] == 3
    assert lang_item["independent_source_count"] == 2
    ev_item = evidence_by_field["facts"]["language"]["items"][0]
    assert ev_item["evidence_truncated"] is True
    assert len(ev_item["evidence"]) == 3


def test_accumulate_fact_interns_serialized_values_and_preserves_tie_breaking():
    """Verify interned JSON storage, exact distinct values, and chunk-invariant accumulation."""
    edition = EditionMetadata(0, "ep-1", "ds-1", "ed_1", ("src-a",), (), None, True)
    scan_ctx = fast_builder._EditionScanContext(edition, "2026-12-21", "mrf", [], {}, {})
    earlier = datetime(2026, 12, 1, 0, 0, 0)
    later = datetime(2026, 12, 20, 0, 0, 0)
    shared_value_by_field = {"code": "newpt"}
    assert json.loads(fast_json_dumps(shared_value_by_field)) == shared_value_by_field

    fast_builder._accumulate_fact(
        scan_ctx,
        fast_builder._StagedFact(
            VALID_NPI, "new_patient_acceptance", "k1", shared_value_by_field, "PractitionerRole", "r-2", 2, earlier
        ),
    )
    fast_builder._accumulate_fact(
        scan_ctx,
        fast_builder._StagedFact(
            VALID_NPI, "new_patient_acceptance", "k1", {"code": "newpt"}, "PractitionerRole", "r-1", 3, earlier
        ),
    )
    fast_builder._accumulate_fact(
        scan_ctx,
        fast_builder._StagedFact(
            VALID_NPI, "new_patient_acceptance", "k1", {"code": "newpt"}, "PractitionerRole", "r-9", 4, later
        ),
    )
    fast_builder._accumulate_fact(
        scan_ctx,
        fast_builder._StagedFact(
            1000000012, "new_patient_acceptance", "k1", {"code": "newpt"}, "PractitionerRole", "r-3", 1, earlier
        ),
    )
    first_stored = scan_ctx.facts_by_key[(VALID_NPI, "new_patient_acceptance", "k1")]
    second_stored = scan_ctx.facts_by_key[(1000000012, "new_patient_acceptance", "k1")]
    assert first_stored[0] is second_stored[0]
    assert first_stored[1:] == (1, "r-9", 9, later)
    assert second_stored[1:] == (1, "r-3", 1, earlier)


async def _seed_control_tables(conn: asyncpg.Connection, control_schema: str, ids_by_name: dict[str, str]) -> None:
    await conn.execute(f"CREATE SCHEMA IF NOT EXISTS {named_edition.POINTER_SCHEMA}")
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {named_edition.POINTER_SCHEMA}.{named_edition.POINTER_TABLE} (
            catalog_schema text NOT NULL, endpoint_id text NOT NULL, dataset_id text NOT NULL,
            schema_name text NOT NULL, previous_dataset_id text, previous_schema_name text,
            PRIMARY KEY (catalog_schema, endpoint_id)
        )
        """
    )
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS "{control_schema}".provider_directory_source (
            source_id text PRIMARY KEY, endpoint_id text NOT NULL,
            canonical_api_base text, api_base text, org_name text, plan_name text
        )
        """
    )
    await conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS "{control_schema}".provider_directory_profile_serving_generation (
            singleton_key varchar(16) PRIMARY KEY, status varchar(16) NOT NULL, operation varchar(16) NOT NULL,
            control_generation bigint NOT NULL, generation_id varchar(64) NOT NULL,
            selection_proof_id varchar(64) NOT NULL, authority_revision bigint NOT NULL,
            profile_schema_version integer NOT NULL, profile_strategy_version varchar(128) NOT NULL,
            source_vector_hash varchar(64) NOT NULL, source_vector_json jsonb NOT NULL,
            source_context_vector_hash varchar(64) NOT NULL, source_context_vector_json jsonb NOT NULL,
            executable_plan_hash varchar(64) NOT NULL, capacity_geometry_status varchar(32) NOT NULL,
            capacity_geometry_hash varchar(64), capacity_geometry_json jsonb, cutover_forecast_hash varchar(64),
            evidence_rows bigint NOT NULL, profile_rows bigint NOT NULL, profile_as_of varchar(10) NOT NULL,
            published_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(), targets_json jsonb NOT NULL
        )
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{control_schema}".provider_directory_source
            (source_id, endpoint_id, canonical_api_base, api_base, org_name, plan_name)
        VALUES
            ($1, $2, 'https://ord.example/fhir', 'https://ord.example/fhir', 'Ord Payer', 'Ord Plan'),
            ($3, $4, 'https://v2.example/fhir', 'https://v2.example/fhir', 'V2 Payer', 'V2 Plan')
        """,
        ids_by_name["src_ord"],
        ids_by_name["ep_ord"],
        ids_by_name["src_v2"],
        ids_by_name["ep_v2"],
    )


async def _seed_ordinary_edition(conn: asyncpg.Connection, ids_by_name: dict[str, str], ds_hash: str) -> None:
    ord_schema = ids_by_name["ord_schema"]
    await conn.execute(f'CREATE SCHEMA "{ord_schema}"')
    await conn.execute(
        f"""
        CREATE TABLE "{ord_schema}".provider_directory_endpoint_dataset (
            endpoint_id text, dataset_id text, status text, is_current boolean,
            published_at timestamp, superseded_at timestamp, acquisition_root_run_id text,
            dataset_hash text, resource_count integer, publication_metadata_json jsonb
        )
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{ord_schema}".provider_directory_endpoint_dataset VALUES
        ($1, $2, 'published', true, now(), NULL, 'root-1', $3, 3, $4::jsonb)
        """,
        ids_by_name["ep_ord"],
        ids_by_name["ds_ord"],
        ds_hash,
        json.dumps({"source_ids": [ids_by_name["src_ord"]]}),
    )
    await conn.execute(
        f"""
        CREATE TABLE "{ord_schema}".provider_directory_dataset_resource (
            dataset_id text, resource_type text, resource_id text, payload_json text
        )
        """
    )
    await conn.execute(
        f"""
        INSERT INTO "{ord_schema}".provider_directory_dataset_resource VALUES
        ($1, 'Practitioner', 'prac-1', $2),
        ($1, 'Organization', 'org-1', $3),
        ($1, 'PractitionerRole', 'role-1', $4)
        """,
        ids_by_name["ds_ord"],
        json.dumps(
            {
                "resource_id": "prac-1",
                "npi": str(VALID_NPI),
                "active": True,
                "full_name": "Alex Example",
                "administrative_gender": "female",
                "communication_codes": [{"system": "urn:ietf:bcp:47", "code": "en-US", "display": "English"}],
            }
        ),
        json.dumps({"resource_id": "org-1", "name": "Example Clinic", "active": True}),
        json.dumps(
            {
                "resource_id": "role-1",
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "organization_ref": "Organization/org-1",
                "new_patient_acceptance": [{"code": "newpt"}],
                "telehealth": [{"supported": True}],
            }
        ),
    )


async def _create_compact_v2_tables(conn: asyncpg.Connection, v2_schema: str) -> None:
    await conn.execute(f'CREATE SCHEMA "{v2_schema}"')
    await conn.execute(
        f"""
        CREATE TABLE "{v2_schema}".provider_directory_endpoint_dataset (
            endpoint_id text, dataset_id text, status text, is_current boolean,
            published_at timestamp, superseded_at timestamp, acquisition_root_run_id text,
            dataset_hash text, resource_count integer, publication_metadata_json jsonb
        )
        """
    )
    await conn.execute(f'CREATE TABLE "{v2_schema}".{compact_edition.FORMAT_TABLE} (format_id text NOT NULL)')
    await conn.execute(
        f"""
        CREATE TABLE "{v2_schema}".{compact_edition.OUTPUT_ALIASES} (
            dataset_id text NOT NULL, resource_type text NOT NULL, resource_id text NOT NULL,
            npi_text text, shared_block_ordinal integer NOT NULL, shared_body_ordinal smallint NOT NULL
        )
        """
    )
    await conn.execute(
        f"""
        CREATE TABLE "{v2_schema}".{compact_edition.SHARED_BODIES} (
            dataset_id text NOT NULL, shared_block_ordinal integer NOT NULL, bodies text[] NOT NULL
        )
        """
    )


async def _seed_compact_v2_edition(conn: asyncpg.Connection, ids_by_name: dict[str, str], ds_hash: str) -> None:
    """Create a synthetic compact-v2 named edition with duplicate PractitionerRole shared bodies."""
    v2_schema = ids_by_name["v2_schema"]
    await _create_compact_v2_tables(conn, v2_schema)
    await conn.execute(
        f"""
        INSERT INTO "{v2_schema}".provider_directory_endpoint_dataset VALUES
        ($1, $2, 'published', true, now(), NULL, 'root-2', $3, 4, $4::jsonb)
        """,
        ids_by_name["ep_v2"],
        ids_by_name["ds_v2"],
        ds_hash,
        json.dumps({"source_ids": [ids_by_name["src_v2"]]}),
    )
    await conn.execute(
        f'INSERT INTO "{v2_schema}".{compact_edition.FORMAT_TABLE} VALUES ($1)', compact_v2.COMPACT_V2_FORMAT
    )
    bodies = [
        json.dumps({"npi": str(VALID_NPI), "active": True, "communication_codes": [{"display": "Castilian"}]}),
        json.dumps(
            {
                "active": True,
                "practitioner_ref": "Practitioner/v2-prac-1",
                "organization_ref": "Organization/v2-org-1",
                "accepting_medicaid": True,
            }
        ),
        json.dumps({"name": "Compact V2 Medical Group", "active": True, "type_codes": [{"code": "prov"}]}),
    ]
    await conn.execute(
        f'INSERT INTO "{v2_schema}".{compact_edition.SHARED_BODIES} VALUES ($1, 0, $2::text[])',
        ids_by_name["ds_v2"],
        bodies,
    )
    await conn.execute(
        f"""
        INSERT INTO "{v2_schema}".{compact_edition.OUTPUT_ALIASES} VALUES
        ($1, 'Practitioner', 'v2-prac-1', $2, 0, 0),
        ($1, 'Practitioner', 'v2-prac-2', $2, 0, 0),
        ($1, 'Organization', 'v2-org-1', NULL, 0, 2),
        ($1, 'PractitionerRole', 'v2-role-1', NULL, 0, 1),
        ($1, 'PractitionerRole', 'v2-role-2', NULL, 0, 1)
        """,
        ids_by_name["ds_v2"],
        str(VALID_NPI),
    )


async def _assert_rebuilt_profile_and_api_query(
    conn: asyncpg.Connection,
    sessions,
    control_schema: str,
    first_metrics: dict,
) -> None:
    """Assert rebuilt profile metadata, composed facts, and serving query output."""
    serving_row = await conn.fetchrow(
        f'SELECT * FROM "{control_schema}".provider_directory_profile_serving_generation WHERE singleton_key = $1',
        "global",
    )
    assert serving_row is not None
    assert serving_row["generation_id"] == first_metrics["generation_id"]
    assert serving_row["capacity_geometry_status"] == "legacy_unavailable"
    assert serving_row["capacity_geometry_json"] is None

    profile_row = await conn.fetchrow(
        f'SELECT * FROM "{control_schema}".provider_directory_profile WHERE npi = $1', VALID_NPI
    )
    assert profile_row is not None
    assert profile_row["source_count"] == 2
    assert profile_row["independent_source_count"] == 2
    prof_by_field = json.loads(profile_row["profile_json"])
    composed = compose_provider_profile(VALID_NPI, state_projection=None, fhir_profile=prof_by_field)
    assert composed is not None
    assert [lang_item["display"] for lang_item in composed["categories"]["languages"]["items"]] == [
        "English (en)",
        "Spanish (es)",
    ]
    assert composed["categories"]["telehealth"]["items"][0]["display"] == "Telehealth: Yes"
    org_names = sorted(org_item["display"] for org_item in composed["categories"]["organizations"]["items"])
    assert org_names == ["Compact V2 Medical Group", "Example Clinic"]
    assert prof_by_field["facts"]["accepting_medicaid"]["items"][0]["evidence_count"] == 2

    api_sql = npi_endpoint.PROVIDER_DIRECTORY_PROFILE_SERVING_QUERY_TEMPLATE.format(
        serving_generation_ref=f'"{control_schema}".provider_directory_profile_serving_generation',
        profile_table_ref=f'"{control_schema}".provider_directory_profile',
        evidence_select=", profile.evidence_json",
        serving_targets_select="targets_json",
        canonical_targets_sql=PROFILE_CANONICAL_TARGETS_SQL,
    )
    query_params_by_name = {
        "npis": [VALID_NPI],
        "profile_table_ref": f"{control_schema}.provider_directory_profile",
        "evidence_table_ref": f"{control_schema}.provider_directory_profile_evidence",
    }
    async with sessions() as session:
        api_rows = (await session.execute(sa_text(api_sql), query_params_by_name)).mappings().all()
    assert len(api_rows) == 1
    assert api_rows[0]["serving_generation_key"] == "global"
    assert api_rows[0]["generation_id"] == first_metrics["generation_id"]


async def _seed_and_register_editions(
    conn: asyncpg.Connection, control_schema: str, ids_by_name: dict[str, str]
) -> None:
    ds_hash = hashlib.sha256(b"fixture").hexdigest()
    await _seed_control_tables(conn, control_schema, ids_by_name)
    await _seed_ordinary_edition(conn, ids_by_name, ds_hash)
    await _seed_compact_v2_edition(conn, ids_by_name, ds_hash)
    await conn.execute(
        f"""
        INSERT INTO {named_edition.POINTER_SCHEMA}.{named_edition.POINTER_TABLE}
            (catalog_schema, endpoint_id, dataset_id, schema_name)
        VALUES ($1, $2, $3, $4), ($1, $5, $6, $7)
        """,
        control_schema,
        ids_by_name["ep_ord"],
        ids_by_name["ds_ord"],
        ids_by_name["ord_schema"],
        ids_by_name["ep_v2"],
        ids_by_name["ds_v2"],
        ids_by_name["v2_schema"],
    )


async def _assert_second_rebuild_advances_generation(
    conn: asyncpg.Connection, control_schema: str, db_dsn: str, suffix: str
) -> None:
    second_metrics = await fast_builder.rebuild_provider_directory_profile_fast(
        control_schema, dsn=db_dsn, run_id=f"test-second-{suffix}", edition_workers=2, bucket_workers=2
    )
    second_serving = await conn.fetchrow(
        f"SELECT control_generation, authority_revision, generation_id "
        f'FROM "{control_schema}".provider_directory_profile_serving_generation WHERE singleton_key = $1',
        "global",
    )
    assert second_serving["control_generation"] == 2
    assert second_serving["authority_revision"] == 2
    assert second_serving["generation_id"] == second_metrics["generation_id"]
    assert await conn.fetchval(f'SELECT count(*) FROM "{control_schema}".provider_directory_profile_prev') == 1


async def _run_first_rebuild_and_check_progress(control_schema: str, db_dsn: str, suffix: str) -> dict:
    progress_events: list[tuple[str, dict]] = []

    async def record_progress(message: str, details: dict) -> None:
        progress_events.append((message, details))

    first_metrics = await fast_builder.rebuild_provider_directory_profile_fast(
        control_schema,
        dsn=db_dsn,
        run_id=f"test-{suffix}",
        edition_workers=2,
        bucket_workers=2,
        progress_callback=record_progress,
    )
    assert any(details.get("editions_done") == 2 for _, details in progress_events)
    assert any(details.get("buckets_done") == fast_builder.BUCKET_COUNT for _, details in progress_events)
    return first_metrics


@pytest.mark.asyncio
async def test_fast_profile_rebuild_postgres_ordinary_and_compact_v2(monkeypatch):
    """Run end-to-end PostgreSQL fast rebuild over ordinary + compact-v2 editions and verify serving query and rollback."""
    async with directory_database(monkeypatch) as sessions:
        async with sessions() as session:
            control_schema = await session.scalar(sa_text("SELECT current_schema()"))
        db_dsn = os.environ["HLTHPRT_DIRECTORY_ENTITIES_TEST_DSN"].replace("postgresql+asyncpg://", "postgresql://", 1)
        suffix = uuid4().hex[:8]
        ids_by_name = {
            "ord_schema": f"directory_edition_ord_{suffix}",
            "v2_schema": f"directory_edition_v2_{suffix}",
            "ep_ord": f"ep-ord-{suffix}",
            "ep_v2": f"ep-v2-{suffix}",
            "ds_ord": f"ds-ord-{suffix}",
            "ds_v2": f"ds-v2-{suffix}",
            "src_ord": f"src-ord-{suffix}",
            "src_v2": f"src-v2-{suffix}",
        }
        conn = await asyncpg.connect(db_dsn)
        should_drop_pointer_schema = not bool(
            await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", named_edition.POINTER_SCHEMA
            )
        )
        try:
            await _seed_and_register_editions(conn, control_schema, ids_by_name)
            first_metrics = await _run_first_rebuild_and_check_progress(control_schema, db_dsn, suffix)
            assert (
                first_metrics["editions_processed"],
                first_metrics["profile_rows"],
                first_metrics["language_rows"],
                first_metrics["strategy_version"],
            ) == (
                2,
                1,
                1,
                fast_builder.PROFILE_FAST_STRATEGY_VERSION,
            )
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM pg_tables WHERE schemaname = $1 AND tablename LIKE 'pd_prof_bkt_%'",
                    control_schema,
                )
                == 0
            )
            await _assert_rebuilt_profile_and_api_query(conn, sessions, control_schema, first_metrics)
            await _assert_second_rebuild_advances_generation(conn, control_schema, db_dsn, suffix)
        finally:
            if should_drop_pointer_schema:
                await conn.execute(f"DROP SCHEMA IF EXISTS {named_edition.POINTER_SCHEMA} CASCADE")
            else:
                await conn.execute(
                    f"DELETE FROM {named_edition.POINTER_SCHEMA}.{named_edition.POINTER_TABLE} WHERE catalog_schema = $1",
                    control_schema,
                )
            await conn.execute(f'DROP SCHEMA IF EXISTS "{ids_by_name["ord_schema"]}" CASCADE')
            await conn.execute(f'DROP SCHEMA IF EXISTS "{ids_by_name["v2_schema"]}" CASCADE')
            await conn.close()
