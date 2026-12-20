# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity tests proving compact-v2 pruned overlay staging matches the view."""

from __future__ import annotations

import importlib
from datetime import datetime
from types import SimpleNamespace

import asyncpg
import pytest
from sqlalchemy import text

from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_source_artifacts as artifacts
from process import provider_directory_overlay_compact_staging as staging
from tests.cms_npd_admission_postgres_support import _database_url, _owned_database
from tests.test_provider_directory_compact_payload import resource

directory = importlib.import_module("process.provider_directory_fhir")
pytestmark = pytest.mark.asyncio

_BASE_URL = "https://api.example.test/fhir/r4"
_SVC_A = "HealthcareService/" + "a" * 32
_SVC_B = "HealthcareService/" + "b" * 32
_NET_REFS = [f"Organization/net-{index}" for index in range(15)]
_OVERLAY_RESOURCE_MODELS = (
    directory.ProviderDirectoryPractitionerRole,
    directory.ProviderDirectoryOrganizationAffiliation,
    directory.ProviderDirectoryHealthcareService,
    directory.ProviderDirectoryLocation,
    directory.ProviderDirectoryPractitioner,
    directory.ProviderDirectoryOrganization,
)


def _compact_v2_role_fixtures() -> list[dict]:
    """Return PractitionerRole fixtures covering direct locations, fallback, empty sets, and no provenance."""
    return [
        {
            **resource(
                "role-direct",
                active=True,
                npi=1111111111,
                practitioner_ref="Practitioner/prac-1",
                location_refs=["Location/loc-1"],
                healthcare_service_refs=[_SVC_A, _SVC_B],
                network_refs=_NET_REFS,
                telecom=[{"system": "phone", "value": "512-555-0100"}],
                available_time=[{"daysOfWeek": ["mon"]}],
                resource_url=f"{_BASE_URL}/PractitionerRole/role-direct",
                fhir_self_url=f"{_BASE_URL}/PractitionerRole/role-direct",
                fhir_meta={"lastUpdated": "2026-11-23T23:50:38.000-05:00"},
            ),
            "resource_type": "PractitionerRole",
        },
        {
            **resource(
                "role-fallback",
                active=True,
                npi=None,
                practitioner_ref="Practitioner/prac-1",
                location_refs=[],
                healthcare_service_refs=[_SVC_A, _SVC_B],
                network_refs=_NET_REFS,
                telecom=None,
                fhir_meta={"lastUpdated": "2026-11-24T10:00:00Z"},
            ),
            "resource_type": "PractitionerRole",
        },
        {
            **resource(
                "role-empty-svc",
                active=True,
                practitioner_ref="Practitioner/prac-1",
                location_refs=None,
                healthcare_service_refs=[],
                fhir_meta=None,
            ),
            "resource_type": "PractitionerRole",
        },
        {
            **resource(
                "role-no-prov",
                active=True,
                practitioner_ref="Practitioner/prac-1",
                location_refs=["Location/loc-1"],
                healthcare_service_refs=None,
            ),
            "resource_type": "PractitionerRole",
        },
    ]


def _compact_v2_supporting_fixtures() -> list[dict]:
    """Return Practitioner, Location, HealthcareService, Affiliation, and Organization fixtures."""
    return [
        {
            **resource(
                "1234567890",
                active=True,
                npi=None,
                names=[{"family": "Doe"}],
                telecom=[{"system": "phone", "value": "512-555-0199"}],
                addresses=[{"line": ["100 Main St"], "city": "Austin", "state": "TX", "postalCode": "78701"}],
                fhir_meta={"lastUpdated": "2026-11-25T12:00:00Z"},
            ),
            "resource_type": "Practitioner",
        },
        {
            **resource(
                "loc-1",
                status="active",
                first_line="100 Main St",
                city_name="Austin",
                state_code="TX",
                postal_code="78701",
                country_code="US",
                phone_number="5125550100",
                telephone_number="512-555-0100",
                description="Unused heavy description",
                fhir_meta={"lastUpdated": "2026-11-20T00:00:00Z"},
            ),
            "resource_type": "Location",
        },
        {
            **resource("a" * 32, active=True, location_refs=["Location/loc-1"], comment="Unused comment"),
            "resource_type": "HealthcareService",
        },
        {
            **resource(
                "aff-fallback",
                active=True,
                organization_ref="Organization/1987654321",
                participating_organization_ref="Organization/1987654321",
                location_refs=[],
                healthcare_service_refs=[_SVC_A],
                network_refs=_NET_REFS,
                fhir_meta={"lastUpdated": "2026-11-21T06:00:00Z"},
            ),
            "resource_type": "OrganizationAffiliation",
        },
        {
            **resource(
                "1987654321",
                active=True,
                npi=None,
                name="Clinic Alpha",
                address_json=[{"line": ["200 Oak Ave"], "city": "Austin", "state": "TX", "postalCode": "78702"}],
                telecom=[{"system": "fax", "value": "512-555-0200"}],
            ),
            "resource_type": "Organization",
        },
    ]


async def _setup_compact_v2_edition(conn: asyncpg.Connection, schema: str, dataset_id: str) -> None:
    """Create a compact-v2 named edition schema, compatibility view, and synthetic batch."""
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    tables = compact.CompactPayloadTables(
        schema,
        compact_edition.OUTPUT_ALIASES,
        compact_edition.REFERENCE_SETS,
        compact_edition.BODY_BLOCKS,
        compact_edition.SHARED_BODIES,
        compact_edition.REFERENCE_TOKENS,
        shared_body_index=compact_v2.SHARED_BODY_INDEX_ROOT,
        is_v2=True,
    )
    for stmt in compact.compact_payload_ddl(tables):
        await conn.execute(stmt)
    await conn.execute(f'CREATE TABLE "{schema}"."{compact_edition.FORMAT_TABLE}" (format_id text PRIMARY KEY)')
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.FORMAT_TABLE}" VALUES ($1)',
        compact_v2.COMPACT_V2_FORMAT,
    )
    await conn.execute(
        f"""
        CREATE TABLE "{schema}".provider_directory_endpoint_dataset (
            dataset_id varchar(96) PRIMARY KEY,
            published_at timestamp,
            validated_at timestamp,
            created_at timestamp
        )
        """
    )
    await conn.execute(
        f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
        dataset_id,
        datetime(2026, 12, 8, 4, 5, 25),
        datetime(2026, 12, 7, 1, 0, 0),
        datetime(2026, 12, 6, 0, 0, 0),
    )
    view_sql = compact_v2.compact_v2_resource_sql(tables)
    await conn.execute(f'CREATE VIEW "{schema}".provider_directory_dataset_resource AS {view_sql}')
    fixture_rows = _compact_v2_role_fixtures() + _compact_v2_supporting_fixtures()
    async with conn.transaction():
        await compact.append_compact_payload_batch(
            conn, tables, fixture_rows, dataset_id=dataset_id, batch_ordinal=1, format_id=compact_v2.COMPACT_V2_FORMAT
        )


async def _populate_view_reference_stage(model, dataset, view_name: str, decision_at: str) -> None:
    """Populate a reference stage table via the original unpruned compatibility view."""
    async with directory.db.transaction():
        await directory._create_provider_directory_artifact_scope_layout(
            model, "mrf", view_name, status_executor=directory.db.status
        )
        view_stmt = directory._provider_directory_artifact_resource_select_sql(model, "mrf", dataset=dataset)
        params_by_name = dict(
            source_ids=[dataset.source_id],
            dataset_ids=[dataset.dataset_id],
            evidence_run_ids=[dataset.evidence_run_id],
            resource_type=directory.RESOURCE_TYPES_BY_MODEL[model],
        )
        enrichment_by_key = dict(
            plan=dict(publish_targets=["address_overlay"], decision_at=decision_at),
            metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
        )
        rep, exp, rep_params, kind = artifacts._loading_projection(
            directory, model.__tablename__, view_stmt, params_by_name, enrichment_by_key
        )[:4]
        await artifacts._insert_projection(directory, model, view_name, rep, exp, rep_params, kind, enrichment_by_key)


def _parity_select_columns(model) -> str:
    """Return effective overlay-used column expressions for exact full-join parity."""
    expressions: list[str] = []
    for col_name in sorted(staging.OVERLAY_USED_COLUMNS_BY_TABLE[model.__tablename__]):
        if col_name == "healthcare_service_refs" and model.__tablename__ in staging.OVERLAY_SCAN_ONLY_TABLES:
            expressions.append(
                "CASE WHEN jsonb_typeof(location_refs::jsonb) = 'array' "
                "AND jsonb_array_length(location_refs::jsonb) > 0 "
                "THEN NULL::jsonb ELSE healthcare_service_refs::jsonb END AS healthcare_service_refs"
            )
        elif str(model.__table__.columns[col_name].type).upper() == "JSON":
            expressions.append(f'"{col_name}"::jsonb AS "{col_name}"')
        else:
            expressions.append(f'"{col_name}"')
    return ", ".join(expressions)


async def _assert_model_parity_and_indexes(model, fast_name: str, view_name: str) -> None:
    """Assert bidirectional EXCEPT ALL parity between fast and view stages plus index layout."""
    col_sql = _parity_select_columns(model)
    async with directory.db.transaction() as session:
        diff_count = (
            await session.execute(
                text(
                    f"""
                    WITH fast_rows AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM "mrf"."{fast_name}") AS r),
                         view_rows AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM "mrf"."{view_name}") AS r),
                         deltas AS (
                             (SELECT doc FROM fast_rows EXCEPT ALL SELECT doc FROM view_rows)
                             UNION ALL
                             (SELECT doc FROM view_rows EXCEPT ALL SELECT doc FROM fast_rows)
                         )
                    SELECT count(*) FROM deltas
                    """
                )
            )
        ).scalar_one()
        assert diff_count == 0, f"Mismatch found for {model.__tablename__}"
        idx_count = (
            await session.execute(
                text("SELECT count(*) FROM pg_indexes WHERE schemaname = 'mrf' AND tablename = :tbl"),
                {"tbl": fast_name},
            )
        ).scalar_one()
        expected_indexes = 0 if model.__tablename__ in staging.OVERLAY_SCAN_ONLY_TABLES else 1
        assert idx_count == expected_indexes


async def _assert_pruned_role_columns() -> None:
    """Verify direct-location roles prune service refs while fallback roles materialize them."""
    async with directory.db.transaction() as session:
        role_rows = (
            await session.execute(
                text(
                    "SELECT resource_id, healthcare_service_refs::jsonb, network_refs "
                    'FROM "mrf"."pdra_fast_provider_directory_practitioner_role" '
                    "ORDER BY resource_id"
                )
            )
        ).all()
    values_by_id = {role_row[0]: (role_row[1], role_row[2]) for role_row in role_rows}
    assert values_by_id["role-direct"] == (None, None)
    assert values_by_id["role-fallback"] == ([_SVC_A, _SVC_B], None)
    assert values_by_id["role-empty-svc"] == ([], None)
    assert values_by_id["role-no-prov"] == (None, None)


def _configure_test_db_env(monkeypatch, database_url) -> None:
    monkeypatch.setenv("HLTHPRT_DB_DATABASE", database_url.database)
    monkeypatch.setenv("HLTHPRT_DB_HOST", database_url.host or "127.0.0.1")
    monkeypatch.setenv("HLTHPRT_DB_PORT", str(database_url.port or 5432))
    monkeypatch.setenv("HLTHPRT_DB_USER", database_url.username or "postgres")
    monkeypatch.setenv("HLTHPRT_DB_PASSWORD", database_url.password or "")
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setenv("HLTHPRT_DB_POOL_MAX_SIZE", "5")


async def test_compact_v2_overlay_staging_matches_view_for_all_overlay_columns(monkeypatch):
    """Compare view-based full staging vs compact-v2 pruned staging across all 6 resource models."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
        edition_schema, dataset_id = "directory_edition_compact_v2_test", "dataset"
        try:
            await conn.execute("CREATE SCHEMA mrf")
            await _setup_compact_v2_edition(conn, edition_schema, dataset_id)
        finally:
            await conn.close()

        _configure_test_db_env(monkeypatch, database_url)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            dataset = SimpleNamespace(
                source_id="src_compact",
                dataset_id=dataset_id,
                evidence_run_id="run_evidence",
                storage_schema=edition_schema,
            )
            decision_at = "2026-12-17T00:00:00"
            admission = SimpleNamespace(
                factory=None,
                fence=SimpleNamespace(datasets=(dataset,)),
                resource_types=frozenset(
                    directory.RESOURCE_TYPES_BY_MODEL[model] for model in _OVERLAY_RESOURCE_MODELS
                ),
                prepared=dict(
                    plan=dict(publish_targets=["address_overlay"], decision_at=decision_at),
                    metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
                ),
            )
            monkeypatch.setattr(
                staging,
                "compact_ctid_predicates",
                lambda heap_pages, *, alias="resource", chunk_pages=4096, activation_pages=8192: (
                    (f"{alias}.ctid < '(1,0)'::tid", f"{alias}.ctid >= '(1,0)'::tid")
                    if heap_pages is not None
                    else ("",)
                ),
            )
            created_by_name: dict[str, tuple[str, str]] = {}
            for model in _OVERLAY_RESOURCE_MODELS:
                fast_name = f"pdra_fast_{model.__tablename__}"
                view_name = f"pdra_view_{model.__tablename__}"
                await artifacts._prepare_model(directory, admission, model, fast_name, created_by_name)
                await _populate_view_reference_stage(model, dataset, view_name, decision_at)
                await _assert_model_parity_and_indexes(model, fast_name, view_name)
            assert admission.prepared["overlay_storage_plans"][dataset_id].is_compact_v2 is True
            assert admission.prepared["metrics"]["resource_id_npis_backfilled"] == {
                "Organization": 1,
                "Practitioner": 1,
            }
            await _assert_pruned_role_columns()
        finally:
            await directory.db.disconnect()


async def _create_published_v2_schema(conn: asyncpg.Connection, schema: str) -> compact.CompactPayloadTables:
    """Create a compact-v2 schema with the published (dataset_id, resource_type, resource_id) PK."""
    await conn.execute(f'CREATE SCHEMA "{schema}"')
    tables = compact.CompactPayloadTables(
        schema,
        compact_edition.OUTPUT_ALIASES,
        compact_edition.REFERENCE_SETS,
        compact_edition.BODY_BLOCKS,
        compact_edition.SHARED_BODIES,
        compact_edition.REFERENCE_TOKENS,
        shared_body_index=compact_v2.SHARED_BODY_INDEX_ROOT,
        is_v2=True,
    )
    for stmt in compact.compact_payload_ddl(tables, defer_secondary_indexes=True):
        await conn.execute(stmt)
    aliases = tables.relation("aliases")
    await conn.execute(f"ALTER TABLE {aliases} DROP CONSTRAINT {compact_edition.OUTPUT_ALIASES}_pkey")
    await conn.execute(f"ALTER TABLE {aliases} ADD PRIMARY KEY(dataset_id, resource_type, resource_id)")
    await conn.execute(f'CREATE TABLE "{schema}"."{compact_edition.FORMAT_TABLE}" (format_id text PRIMARY KEY)')
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.FORMAT_TABLE}" VALUES ($1)', compact_v2.COMPACT_V2_FORMAT
    )
    await conn.execute(
        f'CREATE TABLE "{schema}".provider_directory_endpoint_dataset ('
        "dataset_id varchar(96) PRIMARY KEY, published_at timestamp, validated_at timestamp, created_at timestamp)"
    )
    view_sql = compact_v2.compact_v2_resource_sql(tables)
    await conn.execute(f'CREATE VIEW "{schema}".provider_directory_dataset_resource AS {view_sql}')
    return tables


def _b5_shared_and_prov_payloads() -> tuple[list[str], list[str], list[str]]:
    import json

    shared_slots = [
        json.dumps(
            {
                "active": True,
                "location_refs": [],
                "healthcare_service_refs": ["HealthcareService/raw-state-0"],
                "fhir_meta": {"lastUpdated": "2026-11-10T01:00:00Z"},
            }
        )
        if idx in (0, 63)
        else json.dumps(
            {
                "active": True,
                "location_refs": "scalar-loc" if idx == 1 else ({"bad": 1} if idx == 2 else None),
                "healthcare_service_refs": None,
                "fhir_meta": {"lastUpdated": "2026-11-10T01:00:00Z"},
            }
        )
        for idx in range(64)
    ]
    shared_tail_list = [
        json.dumps({"active": True, "location_refs": ["Location/loc-1"]}),
        json.dumps({"active": True, "location_refs": [], "fhir_meta": {"lastUpdated": "bad-ts"}}),
    ]
    prov_case_list = [
        "{}",
        '{"other": 1}',
        '{"fhir_meta": null}',
        '{"fhir_meta": {}}',
        '{"fhir_meta": {"lastUpdated": "not-a-date"}}',
        '{"fhir_meta": {"lastUpdated": "2026-02-30T00:00:00Z"}}',
        '{"fhir_meta": {"lastUpdated": "  2026-11-26T05:30:00-02:00  "}}',
        '{"fhir_meta": {"lastUpdated": "2026-11-27T08:00:00Z"}}',
    ]
    return shared_slots, shared_tail_list, prov_case_list


_B5_ALIAS_CASES = (
    ("ds_a", 1, 0, "ts-no-prov", -1, 0, 0, 0, None, 0),
    ("ds_a", 1, 1, "ts-empty-prov", 0, 0, 0, 0, None, 0),
    ("ds_a", 1, 2, "ts-no-meta-key", 0, 1, 0, 0, None, 0),
    ("ds_a", 1, 3, "ts-meta-null", 0, 2, 0, 0, None, 0),
    ("ds_a", 1, 4, "ts-meta-empty", 0, 3, 0, 0, None, 0),
    ("ds_a", 1, 5, "ts-meta-bad", 0, 4, 0, 0, None, 0),
    ("ds_a", 1, 6, "ts-meta-cal", 0, 5, 0, 0, None, 0),
    ("ds_a", 1, 7, "ts-meta-ws-tz", 0, 6, 0, 0, None, 0),
    ("ds_a", 1, 8, "ts-neither-valid", 0, 4, 1, 1, None, 0),
    ("ds_a", 1, 9, "slot-63-svc-state1", 0, 7, 0, 63, None, 1),
    ("ds_a", 1, 10, "svc-dup-tokens", 0, 7, 0, 1, 1, 2),
    ("ds_a", 1, 11, "svc-empty-set", 0, 7, 0, 2, 2, 2),
    ("ds_a", 1, 12, "svc-direct-loc", 0, 7, 1, 0, 3, 2),
    ("ds_a", 1, 13, "repeat-slot-a", 0, 7, 0, 0, None, 0),
    ("ds_a", 2, 0, "batch2-blk0", 0, 0, 0, 0, None, 0),
    ("ds_a", 1, 14, "missing-sb", -1, 0, 99, 0, None, 0),
    ("ds_a", 1, 15, "missing-pb", 99, 0, 0, 0, None, 0),
    ("ds_a", 1, 16, "oob-pb-slot", 0, 50, 0, 0, None, 0),
    ("ds_a", 1, 17, "missing-token", 0, 7, 0, 0, 3, 2),
    ("ds_a", 1, 18, "oob-sb-slot", -1, 0, 1, 50, None, 0),
    ("ds_a", 1, 19, "missing-svc-set", 0, 7, 0, 0, 999, 2),
    ("ds_a", 1, 20, "null-svc-token", 0, 7, 0, 0, 4, 2),
    ("ds_b", 1, 0, "ds-b-isolated", 0, 0, 0, 0, None, 0),
    ("ds_b", 1, 1, "ds-b-prov-svc", 0, 7, 0, 0, 1, 2),
)


async def _seed_b5_ds_b_distinct(conn: asyncpg.Connection, schema: str) -> None:
    """Seed distinct ds_b payloads, timestamps, and service tokens at identical slot keys."""
    import json

    shared_b_slots = [
        json.dumps(
            {
                "active": False,
                "location_refs": [],
                "healthcare_service_refs": ["HealthcareService/ds-b-raw-state-0"],
                "fhir_meta": {"lastUpdated": "2026-10-01T02:00:00Z"},
            }
        )
        for _ in range(64)
    ]
    prov_b_list = [
        '{"fhir_meta": {"lastUpdated": "2026-10-05T03:00:00Z"}}',
        *['{"fhir_meta": {"lastUpdated": "2026-10-06T04:00:00Z"}}'] * 7,
    ]
    await conn.execute(
        f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
        "ds_b",
        datetime(2026, 12, 9, 10, 0, 0),
        datetime(2026, 12, 7, 1, 0, 0),
        datetime(2026, 12, 6, 0, 0, 0),
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.SHARED_BODIES}" VALUES ($1, 0, $2::text[])',
        "ds_b",
        shared_b_slots,
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.BODY_BLOCKS}" VALUES ($1, 1, 0, $2::text[])',
        "ds_b",
        prov_b_list,
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.REFERENCE_TOKENS}" VALUES '
        "($1, 1, 'HealthcareService/ds-b-only', decode(repeat('33', 32), 'hex'))",
        "ds_b",
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.REFERENCE_SETS}" VALUES '
        "($1, 1, decode(repeat('ee', 32), 'hex'), ARRAY[1]::int[])",
        "ds_b",
    )


async def _seed_b5_edge_case_rows(conn: asyncpg.Connection, schema: str) -> None:
    """Seed slots 0 and 63, short tail block, 8 timestamp cases, service states 0/1/2, and two datasets."""
    pub_ts = datetime(2026, 12, 8, 4, 5, 25)
    shared_slots, shared_tail_list, prov_case_list = _b5_shared_and_prov_payloads()
    await conn.execute(
        f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
        "ds_a",
        pub_ts,
        datetime(2026, 12, 7, 1, 0, 0),
        datetime(2026, 12, 6, 0, 0, 0),
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.SHARED_BODIES}" VALUES ($1, 0, $2::text[]), ($1, 1, $3::text[])',
        "ds_a",
        shared_slots,
        shared_tail_list,
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.BODY_BLOCKS}" VALUES ($1, 1, 0, $2::text[]), ($1, 2, 0, $3::text[])',
        "ds_a",
        prov_case_list,
        ['{"fhir_meta": {"lastUpdated": "2026-11-28T09:00:00Z"}}'],
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.REFERENCE_TOKENS}" VALUES '
        "($1, 1, 'HealthcareService/dup', decode(repeat('11', 32), 'hex')), "
        "($1, 2, 'HealthcareService/second', decode(repeat('22', 32), 'hex'))",
        "ds_a",
    )
    await conn.execute(
        f'INSERT INTO "{schema}"."{compact_edition.REFERENCE_SETS}" VALUES '
        "($1, 1, decode(repeat('aa', 32), 'hex'), ARRAY[1, 2, 1]::int[]), "
        "($1, 2, decode(repeat('bb', 32), 'hex'), ARRAY[]::int[]), "
        "($1, 3, decode(repeat('cc', 32), 'hex'), ARRAY[1, 999]::int[]), "
        "($1, 4, decode(repeat('dd', 32), 'hex'), ARRAY[1, NULL]::int[])",
        "ds_a",
    )
    await _seed_b5_ds_b_distinct(conn, schema)
    digest = "a" * 64
    aliases_tbl = f'"{schema}"."{compact_edition.OUTPUT_ALIASES}"'
    for alias_case in _B5_ALIAS_CASES:
        await conn.execute(
            f"INSERT INTO {aliases_tbl} VALUES "
            "($1, $2, $3, 'PractitionerRole', $4, $5, NULL, $6, $7, $8, $9, $10, $11, NULL, 0, FALSE, NULL, 0, 10, NULL)",
            *alias_case[:4],
            digest,
            *alias_case[4:],
        )


def _assert_b5_edge_case_outputs(by_id: dict[str, tuple[object, object]]) -> None:
    for absent_id in (
        "missing-sb",
        "missing-pb",
        "oob-pb-slot",
        "missing-token",
        "oob-sb-slot",
        "missing-svc-set",
        "null-svc-token",
        "ds-b-isolated",
        "ds-b-prov-svc",
    ):
        assert absent_id not in by_id
    shared_ts = datetime(2026, 11, 10, 1, 0, 0)
    pub_ts = datetime(2026, 12, 8, 4, 5, 25)
    assert by_id["ts-no-prov"][0] == shared_ts
    assert by_id["ts-empty-prov"][0] == shared_ts
    assert by_id["ts-no-meta-key"][0] == shared_ts
    assert by_id["ts-meta-null"][0] == pub_ts
    assert by_id["ts-meta-empty"][0] == pub_ts
    assert by_id["ts-meta-bad"][0] == pub_ts
    assert by_id["ts-meta-cal"][0] == pub_ts
    assert by_id["ts-meta-ws-tz"][0] == datetime(2026, 11, 26, 7, 30, 0)
    assert by_id["ts-neither-valid"][0] == pub_ts
    assert by_id["batch2-blk0"][0] == datetime(2026, 11, 28, 9, 0, 0)
    assert by_id["ts-no-prov"][1] == ["HealthcareService/raw-state-0"]
    assert by_id["slot-63-svc-state1"][1] is None
    assert by_id["svc-dup-tokens"][1] == [
        "HealthcareService/dup",
        "HealthcareService/second",
        "HealthcareService/dup",
    ]
    assert by_id["svc-empty-set"][1] == []
    assert by_id["svc-direct-loc"][1] is None


async def _assert_b5_multi_dataset_parity(session, model, fast_sql: str, view_sql: str) -> None:
    """Verify simultaneous ds_a + ds_b selection keeps distinct slot payloads isolated."""
    both_params_by_name = dict(
        source_ids=["src_a", "src_b"],
        dataset_ids=["ds_a", "ds_b"],
        evidence_run_ids=["run_a", "run_b"],
        resource_type="PractitionerRole",
    )
    col_sql = _parity_select_columns(model)
    excluded = (
        "('missing-sb', 'missing-pb', 'oob-pb-slot', 'missing-token', "
        "'oob-sb-slot', 'missing-svc-set', 'null-svc-token', 'svc-direct-loc')"
    )
    diff_sql = (
        f"WITH f AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM ({fast_sql}) AS q) AS r "
        f"WHERE r.resource_id NOT IN {excluded}), "
        f"v AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM ({view_sql}) AS q) AS r) "
        "SELECT count(*) FROM ((SELECT doc FROM f EXCEPT ALL SELECT doc FROM v) "
        "UNION ALL (SELECT doc FROM v EXCEPT ALL SELECT doc FROM f)) AS d"
    )
    assert (await session.execute(text(diff_sql), both_params_by_name)).scalar_one() == 0
    pair_out = (
        await session.execute(
            text(
                f"SELECT source_id, resource_id, active, updated_at, healthcare_service_refs::jsonb "
                f"FROM ({fast_sql}) AS q WHERE resource_id IN ('ts-empty-prov', 'ds-b-isolated', 'ds-b-prov-svc')"
            ),
            both_params_by_name,
        )
    ).all()
    by_pair = {(rec[0], rec[1]): rec[2:] for rec in pair_out}
    assert by_pair[("src_a", "ts-empty-prov")] == (
        True,
        datetime(2026, 11, 10, 1, 0, 0),
        ["HealthcareService/raw-state-0"],
    )
    assert by_pair[("src_b", "ds-b-isolated")] == (
        False,
        datetime(2026, 10, 5, 3, 0, 0),
        ["HealthcareService/ds-b-raw-state-0"],
    )
    assert by_pair[("src_b", "ds-b-prov-svc")] == (
        False,
        datetime(2026, 10, 6, 4, 0, 0),
        ["HealthcareService/ds-b-only"],
    )


async def test_compact_v2_b5_slot_timestamp_service_and_dataset_isolation(monkeypatch):
    """Verify slots 0/63, all 8 timestamp cases, service states, missing slots, and two-dataset isolation."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
        schema = "directory_edition_edges_test"
        try:
            await conn.execute("CREATE SCHEMA mrf")
            await _create_published_v2_schema(conn, schema)
            await _seed_b5_edge_case_rows(conn, schema)
        finally:
            await conn.close()
        _configure_test_db_env(monkeypatch, database_url)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            ds_a = SimpleNamespace(source_id="src_a", dataset_id="ds_a", evidence_run_id="run_a", storage_schema=schema)
            model = directory.ProviderDirectoryPractitionerRole
            fast_sql = staging.compact_v2_overlay_select_sql(directory, model, "mrf", ds_a)
            view_sql = directory._provider_directory_artifact_resource_select_sql(model, "mrf", dataset=ds_a)
            dup_params_by_name = dict(
                source_ids=["src_a", "src_a"],
                dataset_ids=["ds_a", "ds_a"],
                evidence_run_ids=["run_a", "run_b"],
                resource_type="PractitionerRole",
            )
            single_params_by_name = dict(
                source_ids=["src_a"],
                dataset_ids=["ds_a"],
                evidence_run_ids=["run_a"],
                resource_type="PractitionerRole",
            )
            excluded = (
                "('missing-sb', 'missing-pb', 'oob-pb-slot', 'missing-token', "
                "'oob-sb-slot', 'missing-svc-set', 'null-svc-token', 'svc-direct-loc')"
            )
            async with directory.db.transaction() as session:
                col_sql = _parity_select_columns(model)
                diff_sql = (
                    f"WITH f AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM ({fast_sql}) AS q) AS r "
                    f"WHERE r.resource_id NOT IN {excluded}), "
                    f"v AS (SELECT to_jsonb(r) AS doc FROM (SELECT {col_sql} FROM ({view_sql}) AS q) AS r) "
                    "SELECT count(*) FROM ((SELECT doc FROM f EXCEPT ALL SELECT doc FROM v) "
                    "UNION ALL (SELECT doc FROM v EXCEPT ALL SELECT doc FROM f)) AS d"
                )
                assert (await session.execute(text(diff_sql), dup_params_by_name)).scalar_one() == 0
                out_rows = (
                    await session.execute(
                        text(
                            f"SELECT resource_id, updated_at, healthcare_service_refs::jsonb "
                            f"FROM ({fast_sql}) AS q ORDER BY resource_id"
                        ),
                        single_params_by_name,
                    )
                ).all()
                await _assert_b5_multi_dataset_parity(session, model, fast_sql, view_sql)
            _assert_b5_edge_case_outputs({rec[0]: (rec[1], rec[2]) for rec in out_rows})
        finally:
            await directory.db.disconnect()


async def _assert_invalid_keyset_indexes(session, schema: str, aliases: str, ds: SimpleNamespace) -> None:
    constraint_name = f"{compact_edition.OUTPUT_ALIASES}_pkey"
    await session.execute(text(f"ALTER TABLE {aliases} DROP CONSTRAINT {constraint_name}"))
    assert (await staging.inspect_dataset_storage(session, directory, "mrf", ds)).has_type_resource_index is False
    index_cases = (
        ("idx_c_only", '(dataset_id, resource_type COLLATE "C", resource_id COLLATE "C")'),
        ("idx_partial", "(dataset_id, resource_type, resource_id) WHERE resource_type <> 'X'"),
        ("idx_pattern", "(dataset_id, resource_type, resource_id varchar_pattern_ops)"),
        ("idx_asc_nulls_first", "(dataset_id, resource_type, resource_id ASC NULLS FIRST)"),
        ("idx_desc", "(dataset_id, resource_type, resource_id DESC)"),
    )
    for idx_name, idx_def in index_cases:
        await session.execute(text(f"CREATE UNIQUE INDEX {idx_name} ON {aliases} {idx_def}"))
        assert (await staging.inspect_dataset_storage(session, directory, "mrf", ds)).has_type_resource_index is False
        await session.execute(text(f'DROP INDEX "{schema}".{idx_name}'))


async def test_compact_v2_index_detection_and_mcv_inspection(monkeypatch):
    """Verify catalog detection rejects C-collation, partial, and pattern-ops indexes and unanalyzed tables."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
        schema = "directory_edition_idx_test"
        try:
            tables = await _create_published_v2_schema(conn, schema)
            aliases = tables.relation("aliases")
            await conn.execute(
                f"INSERT INTO {aliases} SELECT 'ds_a', 1, g, 'PractitionerRole', 'r' || g, repeat('a', 64), NULL, "
                "-1, 0, 0, 0, NULL, 0, NULL, 0, FALSE, NULL, 0, 10, NULL FROM generate_series(0, 19) AS g"
            )
            await conn.execute(
                f"INSERT INTO {aliases} VALUES "
                "('ds_a', 1, 100, 'Organization', 'org-1', repeat('a', 64), NULL, "
                "-1, 0, 0, 0, NULL, 0, NULL, 0, FALSE, NULL, 0, 10, NULL), "
                "('ds_a', 1, 101, 'Organization', 'org-2', repeat('a', 64), NULL, "
                "-1, 0, 0, 0, NULL, 0, NULL, 0, FALSE, NULL, 0, 10, NULL)"
            )
        finally:
            await conn.close()
        _configure_test_db_env(monkeypatch, database_url)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            ds = SimpleNamespace(source_id="src", dataset_id="ds_a", evidence_run_id="run", storage_schema=schema)
            async with directory.db.transaction() as session:
                unanalyzed_plan = await staging.inspect_dataset_storage(session, directory, "mrf", ds)
                assert unanalyzed_plan.is_compact_v2 is True
                assert unanalyzed_plan.has_type_resource_index is True
                assert unanalyzed_plan.has_mcv_stats is False
                await session.execute(text(f"ANALYZE {aliases}"))
                analyzed_plan = await staging.inspect_dataset_storage(session, directory, "mrf", ds)
                assert analyzed_plan.has_mcv_stats is True
                shares_by_type = dict(analyzed_plan.resource_type_shares)
                assert shares_by_type["PractitionerRole"] > 0.90
                assert shares_by_type["Organization"] < 0.15
                await _assert_invalid_keyset_indexes(session, schema, aliases, ds)
        finally:
            await directory.db.disconnect()


async def _collect_slice_ids(session, aliases_ref: str, res_type: str, stride: int) -> tuple[list[str], list[int]]:
    slices = await staging.sparse_resource_id_slices(session, aliases_ref, "dataset", res_type, stride=stride)
    collected_ids: list[str] = []
    chunk_sizes: list[int] = []
    for chunk in slices:
        clauses = ["dataset_id = :ds", "resource_type = :rt"]
        slice_params_by_name: dict[str, object] = {"ds": "dataset", "rt": res_type}
        if chunk.resource_id_min is not None:
            clauses.append("resource_id >= :rmin")
            slice_params_by_name["rmin"] = chunk.resource_id_min
        if chunk.resource_id_max is not None:
            clauses.append("resource_id < :rmax")
            slice_params_by_name["rmax"] = chunk.resource_id_max
        chunk_rows = (
            await session.execute(
                text(f"SELECT resource_id FROM {aliases_ref} WHERE {' AND '.join(clauses)}"),
                slice_params_by_name,
            )
        ).all()
        chunk_sizes.append(len(chunk_rows))
        collected_ids.extend(str(rec[0]) for rec in chunk_rows)
    return collected_ids, chunk_sizes


async def test_compact_v2_keyset_slices_parity_and_collation_order(monkeypatch):
    """Verify exact disjoint keyset chunk sizes for boundary counts and mixed-case hyphenated IDs."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
        schema = "directory_edition_keyset_test"
        try:
            tables = await _create_published_v2_schema(conn, schema)
            await conn.execute(
                f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
                "dataset",
                datetime(2026, 12, 8, 4, 5, 25),
                datetime(2026, 12, 7, 1, 0, 0),
                datetime(2026, 12, 6, 0, 0, 0),
            )
            mixed_ids = ["a-1", "A1", "a1", "b-2", "B2", "b2", "c-3", "C3", "c3"]
            fixtures = [
                {**resource(res_id, active=True, location_refs=["Location/l1"]), "resource_type": "HealthcareService"}
                for res_id in mixed_ids
            ]
            for idx, count in enumerate((1, 2, 3, 4, 6, 7)):
                fixtures.extend(
                    {**resource(f"id-{idx}-{pos}", active=True), "resource_type": f"Synthetic_{count}"}
                    for pos in range(count)
                )
            async with conn.transaction():
                await compact.append_compact_payload_batch(
                    conn,
                    tables,
                    fixtures,
                    dataset_id="dataset",
                    batch_ordinal=1,
                    format_id=compact_v2.COMPACT_V2_FORMAT,
                )
        finally:
            await conn.close()
        _configure_test_db_env(monkeypatch, database_url)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            aliases_ref = f'"{schema}"."{compact_edition.OUTPUT_ALIASES}"'
            expected_cases = (
                ("HealthcareService", [3, 3, 3]),
                ("Synthetic_0", [0]),
                ("Synthetic_1", [1]),
                ("Synthetic_2", [2]),
                ("Synthetic_3", [3]),
                ("Synthetic_4", [3, 1]),
                ("Synthetic_6", [3, 3]),
                ("Synthetic_7", [3, 3, 1]),
            )
            async with directory.db.transaction() as session:
                for res_type, expected_sizes in expected_cases:
                    collected_ids, chunk_sizes = await _collect_slice_ids(session, aliases_ref, res_type, stride=3)
                    assert chunk_sizes == expected_sizes
                    assert len(set(collected_ids)) == sum(expected_sizes)
        finally:
            await directory.db.disconnect()


async def _seed_sparse_prepare_model_edition(database_url, schema: str) -> None:
    conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        await conn.execute("CREATE SCHEMA mrf")
        tables = await _create_published_v2_schema(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
            "dataset",
            datetime(2026, 12, 8, 4, 5, 25),
            datetime(2026, 12, 7, 1, 0, 0),
            datetime(2026, 12, 6, 0, 0, 0),
        )
        mixed_ids = ["a-1", "A1", "a1", "b-2", "B2", "b2", "c-3", "C3", "c3"]
        fixtures = [
            {**resource(res_id, active=True, location_refs=["Location/l1"]), "resource_type": "HealthcareService"}
            for res_id in mixed_ids
        ]
        fixtures.extend(
            {**resource(f"role-{idx}", active=True, location_refs=["Location/l1"]), "resource_type": "PractitionerRole"}
            for idx in range(60)
        )
        async with conn.transaction():
            await compact.append_compact_payload_batch(
                conn, tables, fixtures, dataset_id="dataset", batch_ordinal=1, format_id=compact_v2.COMPACT_V2_FORMAT
            )
        await conn.execute(f"ANALYZE {tables.relation('aliases')}")
    finally:
        await conn.close()


async def test_compact_v2_prepare_model_sparse_keyset_dispatch_and_parity(monkeypatch):
    """Exercise _prepare_model end-to-end through compact_v2_keyset with exact bound params and parity."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        schema = "directory_edition_sparse_e2e"
        await _seed_sparse_prepare_model_edition(database_url, schema)
        _configure_test_db_env(monkeypatch, database_url)
        monkeypatch.setattr(staging, "SPARSE_INDEX_MIN_HEAP_PAGES", 0)
        real_slices = staging.sparse_resource_id_slices

        async def stride3_slices(session, aliases_ref, ds_id, res_type, *, stride=3):
            return await real_slices(session, aliases_ref, ds_id, res_type, stride=3)

        monkeypatch.setattr(staging, "sparse_resource_id_slices", stride3_slices)
        dispatched_params: list[dict[str, object]] = []
        real_insert = artifacts._insert_projection

        async def capture_insert(dir_obj, model, stage_name, rep, exp, bound_params, kind, enr):
            if stage_name == "pdra_fast_svc":
                dispatched_params.append(dict(bound_params))
            return await real_insert(dir_obj, model, stage_name, rep, exp, bound_params, kind, enr)

        monkeypatch.setattr(artifacts, "_insert_projection", capture_insert)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            dataset = SimpleNamespace(
                source_id="src_sparse", dataset_id="dataset", evidence_run_id="run_sparse", storage_schema=schema
            )
            decision_at = "2026-12-18T12:00:00"
            admission = SimpleNamespace(
                factory=None,
                fence=SimpleNamespace(datasets=(dataset,)),
                resource_types=frozenset({"HealthcareService"}),
                prepared=dict(
                    plan=dict(publish_targets=["address_overlay"], decision_at=decision_at),
                    metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
                ),
            )
            model = directory.ProviderDirectoryHealthcareService
            await artifacts._prepare_model(directory, admission, model, "pdra_fast_svc", {})
            await _populate_view_reference_stage(model, dataset, "pdra_view_svc", decision_at)
            assert admission.prepared["overlay_staging_strategies"][model.__tablename__] == "compact_v2_keyset"
            assert len(dispatched_params) == 3
            min_key, max_key = staging.CHUNK_RESOURCE_ID_MIN_PARAM, staging.CHUNK_RESOURCE_ID_MAX_PARAM
            shapes = [(min_key in bound_map, max_key in bound_map) for bound_map in dispatched_params]
            assert sorted(shapes) == [(False, True), (True, False), (True, True)]
            await _assert_model_parity_and_indexes(model, "pdra_fast_svc", "pdra_view_svc")
        finally:
            await directory.db.disconnect()


async def _assert_single_pass_npi_rollback(monkeypatch, model, admission, dataset, plan) -> None:
    async with directory.db.transaction():
        await directory._create_provider_directory_artifact_scope_layout(
            model, "mrf", "pdra_npi_rb", status_executor=directory.db.status
        )
    real_scalar = directory.db.scalar

    async def scalar_then_fail(sql, **kw):
        count_val = await real_scalar(sql, **kw)
        assert count_val == 1
        assert await real_scalar('SELECT count(*) FROM "mrf"."pdra_npi_rb"') == 3
        raise RuntimeError("rollback_after_single_pass")

    monkeypatch.setattr(directory.db, "scalar", scalar_then_fail)
    rep, exp, rep_params, kind = artifacts._resource_projection(directory, admission, model, dataset, storage_plan=plan)
    with pytest.raises(RuntimeError, match="rollback_after_single_pass"):
        async with directory.db.transaction():
            await artifacts._insert_projection(
                directory, model, "pdra_npi_rb", rep, exp, rep_params, kind, admission.prepared
            )
    monkeypatch.setattr(directory.db, "scalar", real_scalar)
    async with directory.db.transaction():
        assert await directory.db.scalar('SELECT count(*) FROM "mrf"."pdra_npi_rb"') == 0


async def _seed_npi_fixture_edition(database_url, schema: str) -> None:
    conn = await asyncpg.connect(database_url.set(drivername="postgresql").render_as_string(hide_password=False))
    try:
        await conn.execute("CREATE SCHEMA mrf")
        tables = await _create_published_v2_schema(conn, schema)
        await conn.execute(
            f'INSERT INTO "{schema}".provider_directory_endpoint_dataset VALUES ($1, $2, $3, $4)',
            "dataset",
            datetime(2026, 12, 8, 4, 5, 25),
            datetime(2026, 12, 7, 1, 0, 0),
            datetime(2026, 12, 6, 0, 0, 0),
        )
        fixtures = [
            {
                **resource("1234567890", active=True, npi=None, telecom=None, addresses=[]),
                "resource_type": "Practitioner",
            },
            {
                **resource("2345678901", active=True, npi=9999999999, telecom=None, addresses=[]),
                "resource_type": "Practitioner",
            },
            {
                **resource("non-numeric", active=True, npi=None, telecom=None, addresses=[]),
                "resource_type": "Practitioner",
            },
        ]
        async with conn.transaction():
            await compact.append_compact_payload_batch(
                conn, tables, fixtures, dataset_id="dataset", batch_ordinal=1, format_id=compact_v2.COMPACT_V2_FORMAT
            )
    finally:
        await conn.close()


async def test_compact_v2_npi_single_pass_repair_and_rollback(monkeypatch):
    """Verify single-pass compact-v2 NPI CTE repairs eligible rows, normalizes JSON nulls, and rolls back."""
    async with _owned_database(_database_url().set(database="postgres")) as (database_url, _admin):
        schema = "directory_edition_npi_test"
        await _seed_npi_fixture_edition(database_url, schema)
        _configure_test_db_env(monkeypatch, database_url)
        await directory.db.disconnect()
        await directory.db.connect()
        try:
            model = directory.ProviderDirectoryPractitioner
            dataset = SimpleNamespace(
                source_id="src_npi", dataset_id="dataset", evidence_run_id="run_npi", storage_schema=schema
            )
            cms_dataset = SimpleNamespace(
                source_id="cms-npd", dataset_id="dataset", evidence_run_id="run_npi", storage_schema=schema
            )
            admission = SimpleNamespace(
                factory=None,
                fence=SimpleNamespace(datasets=(dataset, cms_dataset)),
                resource_types=frozenset({"Practitioner"}),
                prepared=dict(
                    plan=dict(publish_targets=["address_overlay"], decision_at="2026-12-18T12:00:00"),
                    metrics=dict(resource_id_npis_backfilled=dict(Organization=0, Practitioner=0)),
                ),
            )
            plan = staging.DatasetStoragePlan(is_compact_v2=True, heap_pages=10)
            async with directory.db.transaction():
                await directory._create_provider_directory_artifact_scope_layout(
                    model, "mrf", "pdra_npi_ok", status_executor=directory.db.status
                )
                for ds in (dataset, cms_dataset):
                    rep, exp, rep_params, kind = artifacts._resource_projection(
                        directory, admission, model, ds, storage_plan=plan
                    )
                    assert kind == "npi_single_pass"
                    await artifacts._insert_projection(
                        directory, model, "pdra_npi_ok", rep, exp, rep_params, kind, admission.prepared
                    )
                stored = await directory.db.all(
                    "SELECT source_id, resource_id, npi, updated_at, telecom IS NULL, "
                    "jsonb_typeof(telecom::jsonb) = 'null', addresses::text "
                    'FROM "mrf"."pdra_npi_ok" ORDER BY source_id, resource_id'
                )
            assert admission.prepared["metrics"]["resource_id_npis_backfilled"]["Practitioner"] == 1
            by_key = {(rec[0], rec[1]): rec[2:] for rec in stored}
            assert by_key[("src_npi", "1234567890")] == (1234567890, datetime(2026, 12, 18, 12, 0, 0), True, None, "[]")
            assert by_key[("src_npi", "2345678901")][0] == 9999999999
            assert by_key[("src_npi", "non-numeric")][0] is None
            assert by_key[("cms-npd", "1234567890")][0] is None
            await _assert_single_pass_npi_rollback(monkeypatch, model, admission, dataset, plan)
        finally:
            await directory.db.disconnect()
