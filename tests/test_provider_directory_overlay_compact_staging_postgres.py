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
    """Assert zero row differences between fast and view stages plus expected index layout."""
    col_sql = _parity_select_columns(model)
    async with directory.db.transaction() as session:
        diff_count = (
            await session.execute(
                text(
                    f"""
                    WITH fast_rows AS (SELECT {col_sql} FROM "mrf"."{fast_name}"),
                         view_rows AS (SELECT {col_sql} FROM "mrf"."{view_name}")
                    SELECT count(*)
                      FROM fast_rows f
                      FULL JOIN view_rows v USING (source_id, resource_id)
                     WHERE to_jsonb(f) IS DISTINCT FROM to_jsonb(v)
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
                "ctid_predicates_for_pages",
                lambda heap_pages, *, alias="resource", concurrency=4, min_pages=16384: (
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
