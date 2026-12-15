# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""PostgreSQL integration proofs for lossless overlay collapse, rekey, API readers, and corroboration."""

from __future__ import annotations

import importlib
import json
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_dataset_sql as dataset_sql
from api import provider_directory_overlay_members as overlay_members
from api.endpoint import npi as npi_module
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_cms_overlay_projection as projection
from tests.provider_directory_profile_delta_test_support import _delta_database
from tests.test_address_format_db import _load_migration
from tests.test_provider_directory_practitioner_address_overlay_db import _install_canonical_functions

fhir = importlib.import_module("process.provider_directory_fhir")

ROLE_A_ID = "provider_directory_fhir:practitioner_role:src-a:role-a:loc-1"
ROLE_B_ID = "provider_directory_fhir:practitioner_role:src-a:role-b:loc-2"
ROLE_SOLO_ID = "provider_directory_fhir:practitioner_role:src-a:role-solo:loc-3"
AFF_1_ID = "provider_directory_fhir:organization_affiliation:src-a:aff-1:loc-1"
AFF_2_ID = "provider_directory_fhir:organization_affiliation:src-a:aff-2:loc-2"
ORG_1_ID = "provider_directory_fhir:organization_address:src-a:org-1:1"


async def _seed_collapse_schema(database, schema: str) -> None:
    """Create minimal overlay source tables and canonical functions in an isolated schema."""
    await _install_canonical_functions(database, schema)
    formatter = _load_migration()
    await database.status(formatter._humanize_component_function_sql(schema))
    await database.status(formatter._formatted_address_function_sql(schema))
    for resource_type in projection._INPUT_TYPES.values():
        model = fhir.RESOURCE_MODELS_BY_TYPE[resource_type]
        await database.status(fhir._provider_directory_artifact_scope_table_sql(model, schema, model.__tablename__))
    await database.status(fhir.provider_directory_address_overlay_table_sql(schema))
    for ddl in (
        f"CREATE TABLE {schema}.provider_directory_source ("
        "source_id varchar PRIMARY KEY, endpoint_id varchar, org_name varchar, "
        "plan_name varchar, canonical_api_base varchar)",
        f"CREATE TABLE {schema}.provider_directory_endpoint_dataset ("
        "dataset_id varchar PRIMARY KEY, endpoint_id varchar, acquisition_root_run_id varchar, "
        "import_run_id varchar, status varchar, is_current boolean, published_at timestamp, "
        "superseded_at timestamp, validated_at timestamp, created_at timestamp)",
        f"CREATE TABLE {schema}.provider_directory_dataset_resource ("
        "dataset_id varchar, resource_type varchar, resource_id varchar, payload_json jsonb)",
        f"CREATE TABLE {schema}.provider_directory_insurance_plan ("
        "source_id varchar, resource_id varchar, plan_identifier varchar, name varchar, network_refs jsonb)",
        f"CREATE TABLE {schema}.provider_directory_network_catalog ("
        "source_id varchar, network_resource_id varchar, provider_directory_network_name varchar, "
        "aliases jsonb, provider_directory_network_key varchar, source_org_name varchar, "
        "source_plan_name varchar, provider_directory_issuer_key varchar, "
        "provider_directory_issuer_network_match_key varchar)",
    ):
        await database.status(ddl)


async def _seed_entities_and_locations(database, schema: str) -> None:
    await database.status(
        f"INSERT INTO {schema}.provider_directory_source VALUES "
        "('src-a', 'ep-a', 'Demo Health', 'Demo Plan', 'https://demo.example/fhir')"
    )
    await database.status(
        f"INSERT INTO {schema}.provider_directory_endpoint_dataset VALUES "
        "('ds-a', 'ep-a', 'run-1', 'run-1', 'published', true, TIMESTAMP '2026-12-01 00:00:00', NULL, "
        "TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00')"
    )
    await database.status(
        f"INSERT INTO {schema}.provider_directory_practitioner "
        "(source_id, resource_id, npi, full_name, active, telecom, last_seen_run_id, updated_at, observed_at) VALUES "
        "('src-a', 'prac-1', 1234567890, 'Dr Demo', true, '[]'::jsonb, 'run-1', "
        "TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00')"
    )
    await database.status(
        f"INSERT INTO {schema}.provider_directory_organization "
        "(source_id, resource_id, npi, name, active, address_json, telecom, last_seen_run_id, updated_at, observed_at) VALUES "
        "('src-a', 'org-1', 1234567890, 'Demo Org', true, "
        '\'[{"line":["100 Main St"],"city":"Austin","state":"TX","postalCode":"78701"}]\'::jsonb, '
        "'[]'::jsonb, 'run-1', TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00')"
    )
    await database.status(
        f"INSERT INTO {schema}.provider_directory_dataset_resource VALUES "
        "('ds-a', 'Organization', 'org-1', '{\"active\": true}'::jsonb)"
    )
    for loc_id, first_line in (("loc-1", "100 Main St"), ("loc-2", "100 Main St"), ("loc-3", "200 Oak Ave")):
        await database.status(
            f"INSERT INTO {schema}.provider_directory_location "
            "(source_id, resource_id, name, status, first_line, city_name, state_name, state_code, postal_code, "
            "country_code, updated_at, observed_at) VALUES "
            "('src-a', :loc_id, :loc_name, 'active', :first_line, 'Austin', 'TX', 'TX', '78701', 'US', "
            "TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00')",
            loc_id=loc_id,
            loc_name=f"Site {loc_id}",
            first_line=first_line,
        )


async def _seed_roles_and_affiliations(database, schema: str) -> None:
    for role_id, loc_id, net_ref, plan_ref, updated, period_end in (
        ("role-b", "loc-2", "Organization/net-b", "InsurancePlan/plan-b", datetime(2026, 12, 5), None),
        ("role-a", "loc-1", "Organization/net-a", "InsurancePlan/plan-a", datetime(2026, 12, 2), "2020-01-01"),
        ("role-solo", "loc-3", "Organization/net-solo", "InsurancePlan/plan-solo", datetime(2026, 12, 3), None),
    ):
        await database.status(
            f"INSERT INTO {schema}.provider_directory_practitioner_role "
            "(source_id, resource_id, practitioner_ref, location_refs, healthcare_service_refs, telecom, "
            "network_refs, insurance_plan_refs, specialty_codes, code_codes, active, period_start, period_end, "
            "last_seen_run_id, updated_at, observed_at) VALUES "
            "('src-a', :role_id, 'Practitioner/prac-1', CAST(:locs AS jsonb), '[]'::jsonb, '[]'::jsonb, "
            "CAST(:nets AS jsonb), CAST(:plans AS jsonb), '[]'::jsonb, '[]'::jsonb, true, NULL, :period_end, "
            "'run-1', :updated, :updated)",
            role_id=role_id,
            locs=json.dumps([f"Location/{loc_id}"]),
            nets=json.dumps([net_ref]),
            plans=json.dumps([plan_ref]),
            period_end=period_end,
            updated=updated,
        )
        role_doc = {"active": True, "period": {"end": period_end}} if period_end else {"active": True}
        await database.status(
            f"INSERT INTO {schema}.provider_directory_dataset_resource VALUES "
            "('ds-a', 'PractitionerRole', :role_id, CAST(:role_doc AS jsonb))",
            role_id=role_id,
            role_doc=json.dumps(role_doc),
        )
    for aff_id, loc_id, net_ref in (("aff-2", "loc-2", "Organization/net-2"), ("aff-1", "loc-1", "Organization/net-1")):
        await database.status(
            f"INSERT INTO {schema}.provider_directory_organization_affiliation "
            "(source_id, resource_id, organization_ref, location_refs, healthcare_service_refs, telecom, "
            "network_refs, specialty_codes, code_codes, active, last_seen_run_id, updated_at, observed_at) VALUES "
            "('src-a', :aff_id, 'Organization/org-1', CAST(:locs AS jsonb), '[]'::jsonb, '[]'::jsonb, "
            "CAST(:nets AS jsonb), '[]'::jsonb, '[]'::jsonb, true, 'run-1', "
            "TIMESTAMP '2026-12-04 00:00:00', TIMESTAMP '2026-12-04 00:00:00')",
            aff_id=aff_id,
            locs=json.dumps([f"Location/{loc_id}"]),
            nets=json.dumps([net_ref]),
        )
        await database.status(
            f"INSERT INTO {schema}.provider_directory_dataset_resource VALUES "
            "('ds-a', 'OrganizationAffiliation', :aff_id, '{\"active\": true}'::jsonb)",
            aff_id=aff_id,
        )


async def _populate_collapsed_overlay(database, schema: str) -> None:
    for component in ("organization_address", "practitioner_role", "organization_affiliation"):
        await database.status(
            fhir._address_overlay_component_insert_sql(
                schema,
                fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
                component=component,
                source_ids=["src-a"],
            ),
            source_ids=["src-a"],
        )


async def _assert_collapsed_storage_and_membership(database, schema: str) -> None:
    overlay_entries = await database.all(
        f"SELECT source_record_id, resource_type, resource_id, source_updated_at, member_record_ids "
        f"FROM {schema}.provider_directory_address_overlay ORDER BY resource_type, source_record_id"
    )
    entries_by_id = {entry._mapping["source_record_id"]: entry._mapping for entry in overlay_entries}
    assert set(entries_by_id) == {ORG_1_ID, AFF_1_ID, ROLE_A_ID, ROLE_SOLO_ID}
    assert entries_by_id[ROLE_A_ID]["resource_id"] == "role-a"
    assert entries_by_id[ROLE_A_ID]["member_record_ids"] == [ROLE_A_ID, ROLE_B_ID]
    assert str(entries_by_id[ROLE_A_ID]["source_updated_at"]) == "2026-12-05 00:00:00"
    assert entries_by_id[ROLE_SOLO_ID]["member_record_ids"] is None
    assert entries_by_id[AFF_1_ID]["resource_id"] == "aff-1"
    assert entries_by_id[AFF_1_ID]["member_record_ids"] == [AFF_1_ID, AFF_2_ID]
    assert entries_by_id[ORG_1_ID]["member_record_ids"] is None

    missing_members = await database.scalar(
        f"""
        SELECT COUNT(*)
          FROM {schema}.provider_directory_address_overlay AS overlay
         CROSS JOIN LATERAL unnest(COALESCE(overlay.member_record_ids, ARRAY[overlay.source_record_id])) AS m(id)
         WHERE NOT EXISTS (
               SELECT 1 FROM {schema}.provider_directory_dataset_resource AS resource
                WHERE resource.dataset_id = 'ds-a'
                  AND resource.resource_type = overlay.resource_type
                  AND resource.resource_id = split_part(m.id, ':', 4)
         )
        """
    )
    assert missing_members == 0


async def _assert_api_readers(database, schema: str, monkeypatch) -> None:
    """Verify overlay detail, geo evidence, and shared member expansion on collapsed rows."""
    monkeypatch.setattr(npi_module, "_runtime_db_schema", lambda: schema)
    detail_sql = npi_module._provider_directory_overlay_query_sql(
        set(fhir._provider_directory_address_overlay_columns())
    )
    detail_entries = await database.all(detail_sql, npis=[1234567890], address_key=None, address_site_key=None)
    detail_by_line = {entry._mapping["first_line"]: entry._mapping for entry in detail_entries}
    assert detail_by_line["100 Main St"]["location_status"] == "active"
    assert detail_by_line["100 Main St"]["source_record_ids"] == sorted(
        [ORG_1_ID, AFF_1_ID, AFF_2_ID, ROLE_A_ID, ROLE_B_ID]
    )

    address_key = await database.scalar(
        f"SELECT address_key::text FROM {schema}.provider_directory_address_overlay WHERE source_record_id = :id",
        id=ROLE_A_ID,
    )
    geo_sql = dataset_sql.current_geo_evidence_sql(
        f"{schema}.provider_directory_source",
        f"{schema}.provider_directory_endpoint_dataset",
        f"{schema}.provider_directory_dataset_resource",
        f"{schema}.provider_directory_address_overlay",
        has_member_record_ids=True,
    )
    geo_entries = await database.all(geo_sql, candidate_npis=[1234567890], candidate_address_keys=[address_key])
    assert len(geo_entries) == 1
    assert geo_entries[0]._mapping["source_record_ids"] == sorted([ORG_1_ID, AFF_1_ID, AFF_2_ID, ROLE_A_ID, ROLE_B_ID])

    expand_addresses = [{"source_record_ids": [ROLE_A_ID, AFF_1_ID, ORG_1_ID]}]
    async with database.session() as lookup_session:
        expanded_by_rep = await overlay_members.expand_member_record_ids(
            expand_addresses,
            execute_stmt=lambda stmt, *, session=None, params=None: (session or lookup_session).execute(
                stmt, params or {}
            ),
            overlay_table_sql=f"{schema}.provider_directory_address_overlay",
            schema=schema,
            session=lookup_session,
        )
        # Requesting a collapsed member-only ID directly still resolves its active status.
        monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
        monkeypatch.setattr(
            npi_module,
            "_execute_stmt",
            lambda stmt, *, session=None, params=None: (session or lookup_session).execute(stmt, params or {}),
        )
        member_only_statuses = await npi_module._fetch_location_status_by_record_id(
            [
                ROLE_B_ID,
                "provider_directory_fhir:practitioner_role:src-a:role-b:loc-stale",
                "provider_directory_fhir:practitioner_role:src-a:missing-role:loc-9",
            ],
            session=lookup_session,
            use_request_session=True,
        )
    assert expanded_by_rep == {ROLE_A_ID: [ROLE_A_ID, ROLE_B_ID], AFF_1_ID: [AFF_1_ID, AFF_2_ID]}
    assert expand_addresses[0]["source_record_ids"] == [ROLE_A_ID, ROLE_B_ID, AFF_1_ID, AFF_2_ID, ORG_1_ID]
    assert member_only_statuses == {ROLE_B_ID: "active"}


async def _assert_corroboration_view(database, schema: str) -> None:
    """Verify PTG corroboration expands collapsed members and preserves per-member observed_at."""
    await database.status(fhir.provider_directory_address_corroboration_sql(schema))
    corrob_entries = await database.all(
        f"SELECT provider_directory_match_type, provider_directory_role_resource_id, "
        f"provider_directory_location_resource_id, provider_directory_network_refs, "
        f"provider_directory_insurance_plan_refs, provider_directory_observed_at "
        f"FROM {schema}.provider_directory_address_corroboration "
        "ORDER BY provider_directory_match_type, provider_directory_role_resource_id"
    )
    assert [
        (
            entry._mapping["provider_directory_match_type"],
            entry._mapping["provider_directory_role_resource_id"],
            entry._mapping["provider_directory_location_resource_id"],
            entry._mapping["provider_directory_network_refs"],
            entry._mapping["provider_directory_insurance_plan_refs"],
            str(entry._mapping["provider_directory_observed_at"]),
        )
        for entry in corrob_entries
    ] == [
        ("organization_affiliation", "aff-1", "loc-1", ["Organization/net-1"], [], "2026-12-04 00:00:00"),
        ("organization_affiliation", "aff-2", "loc-2", ["Organization/net-2"], [], "2026-12-04 00:00:00"),
        (
            "practitioner_role",
            "role-a",
            "loc-1",
            ["Organization/net-a"],
            ["InsurancePlan/plan-a"],
            "2026-12-02 00:00:00",
        ),
        (
            "practitioner_role",
            "role-b",
            "loc-2",
            ["Organization/net-b"],
            ["InsurancePlan/plan-b"],
            "2026-12-05 00:00:00",
        ),
        (
            "practitioner_role",
            "role-solo",
            "loc-3",
            ["Organization/net-solo"],
            ["InsurancePlan/plan-solo"],
            "2026-12-03 00:00:00",
        ),
    ]


async def _assert_missing_rep_with_inactive_sibling(database, schema: str, address_key: str, monkeypatch) -> None:
    """Missing representative + inactive sibling stays visible in evidence while status remains unknown."""
    await database.status(
        f"DELETE FROM {schema}.provider_directory_address_overlay "
        "WHERE resource_type <> 'PractitionerRole' AND source_record_id <> :solo",
        solo=ROLE_SOLO_ID,
    )
    detail_sql = npi_module._provider_directory_overlay_query_sql(
        set(fhir._provider_directory_address_overlay_columns())
    )
    detail_rows = await database.all(detail_sql, npis=[1234567890], address_key=address_key, address_site_key=None)
    assert len(detail_rows) == 1
    detail_by_field = dict(detail_rows[0]._mapping)
    assert detail_by_field["source_record_ids"] == [ROLE_B_ID]
    assert detail_by_field["source_count"] == 1
    assert detail_by_field["location_status"] == "unknown"
    assert detail_by_field["_has_missing_collapsed_member"] is True

    async with database.session() as read_session:
        monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
        monkeypatch.setattr(
            npi_module,
            "_execute_stmt",
            lambda stmt, *, session=None, params=None: (session or read_session).execute(stmt, params or {}),
        )
        await npi_module._apply_location_statuses([detail_by_field], session=read_session, use_request_session=True)
        assert detail_by_field["location_status"] == "unknown"
        fallback_statuses = await npi_module._fetch_location_status_by_record_id(
            [ROLE_B_ID, "provider_directory_fhir:practitioner_role:src-a:role-b:loc-moved"],
            session=read_session,
            use_request_session=True,
        )
        assert fallback_statuses == {ROLE_B_ID: "inactive"}


async def _assert_geo_membership_and_unknown(database, schema: str, monkeypatch) -> None:
    """Geo checks each member's current-dataset membership and status keeps missing members unknown."""
    address_key = await database.scalar(
        f"SELECT address_key::text FROM {schema}.provider_directory_address_overlay WHERE source_record_id = :id",
        id=ROLE_A_ID,
    )
    geo_sql = dataset_sql.current_geo_evidence_sql(
        f"{schema}.provider_directory_source",
        f"{schema}.provider_directory_endpoint_dataset",
        f"{schema}.provider_directory_dataset_resource",
        f"{schema}.provider_directory_address_overlay",
        has_member_record_ids=True,
    )
    await database.status(f"DELETE FROM {schema}.provider_directory_practitioner_role WHERE resource_id = 'role-b'")
    await database.status(f"DELETE FROM {schema}.provider_directory_dataset_resource WHERE resource_id = 'role-b'")
    geo_without_b = await database.all(geo_sql, candidate_npis=[1234567890], candidate_address_keys=[address_key])
    assert geo_without_b[0]._mapping["source_record_ids"] == sorted([ORG_1_ID, AFF_1_ID, AFF_2_ID, ROLE_A_ID])

    async with database.session() as read_session:
        monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))
        monkeypatch.setattr(
            npi_module,
            "_execute_stmt",
            lambda stmt, *, session=None, params=None: (session or read_session).execute(stmt, params or {}),
        )
        offices = [{"source_record_ids": [ROLE_A_ID], "address_sources": ["provider_directory_fhir"]}]
        await npi_module._apply_location_statuses(offices, session=read_session, use_request_session=True)
        assert offices[0]["source_record_ids"] == [ROLE_A_ID]
        assert offices[0]["location_status"] == "unknown"
        await npi_module._expand_overlay_member_record_ids(offices, session=read_session)
        assert offices[0]["source_record_ids"] == [ROLE_A_ID]

    await database.status(
        f"INSERT INTO {schema}.provider_directory_dataset_resource VALUES "
        "('ds-a', 'PractitionerRole', 'role-b', "
        '\'{"active": false, "location": [{"reference": "Location/loc-2"}]}\'::jsonb)'
    )
    await database.status(f"DELETE FROM {schema}.provider_directory_dataset_resource WHERE resource_id = 'role-a'")
    await database.status(f"DELETE FROM {schema}.provider_directory_practitioner_role WHERE resource_id = 'role-a'")
    geo_only_b = await database.all(geo_sql, candidate_npis=[1234567890], candidate_address_keys=[address_key])
    assert geo_only_b[0]._mapping["source_record_ids"] == sorted([ORG_1_ID, AFF_1_ID, AFF_2_ID, ROLE_B_ID])
    await _assert_missing_rep_with_inactive_sibling(database, schema, address_key, monkeypatch)


@pytest.mark.asyncio
async def test_collapse_roundtrip_readers_and_corroboration_in_postgres(monkeypatch):
    """Collapsed rows preserve exact output across overlay detail, status, geo, and PTG corroboration."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(overlay_archive, "archive_missing", AsyncMock(return_value={"skipped": True}))
        await _seed_collapse_schema(database, schema)
        await _seed_entities_and_locations(database, schema)
        await _seed_roles_and_affiliations(database, schema)
        await _populate_collapsed_overlay(database, schema)
        await _assert_collapsed_storage_and_membership(database, schema)
        await _assert_api_readers(database, schema, monkeypatch)
        await _assert_corroboration_view(database, schema)
        await _assert_geo_membership_and_unknown(database, schema, monkeypatch)


@pytest.mark.asyncio
async def test_pre_migration_readers_fallback_cleanly_without_member_column_in_postgres(monkeypatch):
    """Readers work inside a live read transaction even before member_record_ids is migrated."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_collapse_schema(database, schema)
        await _seed_entities_and_locations(database, schema)
        await _seed_roles_and_affiliations(database, schema)
        await _populate_collapsed_overlay(database, schema)
        await database.status(f"ALTER TABLE {schema}.provider_directory_address_overlay DROP COLUMN member_record_ids")

        monkeypatch.setattr(npi_module, "_runtime_db_schema", lambda: schema)
        monkeypatch.setattr(npi_module, "_named_directory_editions", AsyncMock(return_value=()))

        async with database.transaction() as read_session:
            monkeypatch.setattr(
                npi_module,
                "_execute_stmt",
                lambda stmt, *, session=None, params=None: (session or read_session).execute(stmt, params or {}),
            )
            offices = [{"source_record_ids": [ROLE_SOLO_ID], "address_sources": ["provider_directory_fhir"]}]
            await npi_module._apply_location_statuses(offices, session=read_session, use_request_session=True)
            assert offices[0]["location_status"] == "active"
            await npi_module._expand_overlay_member_record_ids(offices, session=read_session)
            assert offices[0]["source_record_ids"] == [ROLE_SOLO_ID]
            assert await read_session.scalar(npi_module.text("SELECT 1")) == 1

        # Corroboration view publish also works before member_record_ids exists on the overlay table.
        await fhir.publish_provider_directory_address_corroboration_view(schema)
        corrob_count = await database.scalar(f"SELECT COUNT(*) FROM {schema}.provider_directory_address_corroboration")
        assert int(corrob_count) >= 3


async def _seed_rekey_overlay_rows(database, schema: str, row_specs: tuple[tuple, ...]) -> None:
    """Insert synthetic incumbent overlay rows with mixed NULL and array member_record_ids."""
    for rec_id, res_type, res_id, first_line, updated, members in row_specs:
        await database.status(
            f"""
            INSERT INTO {schema}.provider_directory_address_overlay (
                source_record_id, source_id, last_seen_run_id, resource_type, resource_id,
                npi, address_key, first_line, city_name, state_name, state_code, postal_code,
                country_code, address_precision, source_updated_at, published_at, member_record_ids
            ) VALUES (
                :rec_id, 'src-a', 'run-1', :res_type, :res_id,
                1234567890, '00000000-0000-0000-0000-000000000099'::uuid, :first_line,
                'Austin', 'TX', 'TX', '78701', 'US', 'street',
                :updated, TIMESTAMP '2026-12-01 00:00:00',
                CAST(:members AS varchar[])
            )
            """,
            rec_id=rec_id,
            res_type=res_type,
            res_id=res_id,
            first_line=first_line,
            updated=updated,
            members=members,
        )


@pytest.mark.asyncio
async def test_rekey_stage_insert_collapses_incumbent_and_merges_existing_member_arrays(monkeypatch):
    """address_overlay_rekey collapses legacy NULL-member rows and merges already-collapsed arrays."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_collapse_schema(database, schema)
        await database.status(fhir.provider_directory_address_overlay_table_sql(schema, "rekey_stage"))

        rep_a = "provider_directory_fhir:practitioner_role:src-a:role-1:loc-1"
        rep_b = "provider_directory_fhir:practitioner_role:src-a:role-2:loc-1"
        rep_c = "provider_directory_fhir:practitioner_role:src-a:role-3:loc-1"
        rep_d = "provider_directory_fhir:practitioner_role:src-a:role-4:loc-1"
        solo_id = "provider_directory_fhir:practitioner_role:src-a:role-9:loc-9"
        aff_id = "provider_directory_fhir:organization_affiliation:src-a:aff-1:loc-1"
        await _seed_rekey_overlay_rows(
            database,
            schema,
            (
                (rep_b, "PractitionerRole", "role-2", "100 Main St", datetime(2026, 12, 2), None),
                (rep_a, "PractitionerRole", "role-1", "100 Main St", datetime(2026, 12, 1), None),
                (rep_c, "PractitionerRole", "role-3", "100 Main St", datetime(2026, 12, 6), [rep_b, rep_c, rep_d]),
                (solo_id, "PractitionerRole", "role-9", "500 Solo Blvd", datetime(2026, 12, 3), None),
                (aff_id, "OrganizationAffiliation", "aff-1", "100 Main St", datetime(2026, 12, 4), None),
            ),
        )
        stage_ref = f'"{schema}"."rekey_stage"'
        empty_counts = await overlay_rekey._rekey_stage_counts(fhir, stage_ref)
        assert empty_counts == overlay_rekey._RekeyStageCounts(
            stage_rows=0,
            collapsed_groups=0,
            expanded_member_rows=0,
        )
        rekey_sql = overlay_rekey.rekey_stage_insert_sql(
            fhir,
            schema,
            stage_ref,
            f'"{schema}"."provider_directory_address_overlay"',
            batch_relation=None,
            archive_refs=None,
        )
        await database.status(rekey_sql)
        staged_counts = await overlay_rekey._rekey_stage_counts(fhir, stage_ref)
        assert staged_counts == overlay_rekey._RekeyStageCounts(
            stage_rows=3,
            collapsed_groups=1,
            expanded_member_rows=6,
        )

        staged_entries = await database.all(
            f"SELECT source_record_id, resource_type, resource_id, source_updated_at, member_record_ids "
            f"FROM {schema}.rekey_stage ORDER BY resource_type, source_record_id"
        )
        staged_by_id = {entry._mapping["source_record_id"]: entry._mapping for entry in staged_entries}
        assert set(staged_by_id) == {aff_id, rep_a, solo_id}
        assert staged_by_id[rep_a]["resource_id"] == "role-1"
        assert staged_by_id[rep_a]["member_record_ids"] == [rep_a, rep_b, rep_c, rep_d]
        assert str(staged_by_id[rep_a]["source_updated_at"]) == "2026-12-06 00:00:00"
        assert staged_by_id[solo_id]["member_record_ids"] is None
        assert staged_by_id[aff_id]["member_record_ids"] is None


@pytest.mark.asyncio
async def test_duplicate_source_record_id_dedupes_before_collapse_in_postgres(monkeypatch):
    """DISTINCT ON (source_record_id) runs before GROUP BY so an affiliation ID never enters two groups."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_collapse_schema(database, schema)
        await _seed_entities_and_locations(database, schema)
        await database.status(
            f"INSERT INTO {schema}.provider_directory_organization "
            "(source_id, resource_id, npi, name, active, address_json, telecom, last_seen_run_id, updated_at, observed_at) "
            "VALUES ('src-a', 'org-2', 1234567891, 'Second Org', true, '[]'::jsonb, '[]'::jsonb, 'run-1', "
            "TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00')"
        )
        await database.status(
            f"INSERT INTO {schema}.provider_directory_organization_affiliation "
            "(source_id, resource_id, organization_ref, participating_organization_ref, location_refs, "
            "healthcare_service_refs, telecom, network_refs, specialty_codes, code_codes, active, "
            "last_seen_run_id, updated_at, observed_at) VALUES "
            "('src-a', 'aff-shared', 'Organization/org-2', 'Organization/org-1', '[\"Location/loc-1\"]'::jsonb, "
            "'[]'::jsonb, '[]'::jsonb, '[]'::jsonb, '[]'::jsonb, '[]'::jsonb, true, 'run-1', "
            "TIMESTAMP '2026-12-04 00:00:00', TIMESTAMP '2026-12-04 00:00:00'), "
            "('src-a', 'aff-other', 'Organization/org-2', NULL, '[\"Location/loc-1\"]'::jsonb, "
            "'[]'::jsonb, '[]'::jsonb, '[]'::jsonb, '[]'::jsonb, '[]'::jsonb, true, 'run-1', "
            "TIMESTAMP '2026-12-04 00:00:00', TIMESTAMP '2026-12-04 00:00:00')"
        )

        await database.status(
            fhir._address_overlay_component_insert_sql(
                schema,
                fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
                component="organization_affiliation",
                source_ids=["src-a"],
            ),
            source_ids=["src-a"],
        )

        overlay_entries = await database.all(
            f"SELECT source_record_id, npi, member_record_ids "
            f"FROM {schema}.provider_directory_address_overlay ORDER BY npi, source_record_id"
        )
        assert [
            (entry._mapping["source_record_id"], entry._mapping["npi"], entry._mapping["member_record_ids"])
            for entry in overlay_entries
        ] == [
            ("provider_directory_fhir:organization_affiliation:src-a:aff-shared:loc-1", 1234567890, None),
            ("provider_directory_fhir:organization_affiliation:src-a:aff-other:loc-1", 1234567891, None),
        ]


async def _member_column_type(database, schema: str) -> str | None:
    return await database.scalar(
        "SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
        "WHERE a.attrelid = to_regclass(:rel) AND a.attname = 'member_record_ids' AND NOT a.attisdropped",
        rel=f'"{schema}"."provider_directory_address_overlay"',
    )


async def _assert_downgrade_refuses_collapsed_row(database, schema: str, migration, run_step) -> None:
    await database.status(
        f"INSERT INTO {schema}.provider_directory_address_overlay ("
        "source_record_id, source_id, last_seen_run_id, resource_type, resource_id, "
        "npi, address_key, first_line, city_name, state_name, state_code, postal_code, "
        "country_code, address_precision, source_updated_at, published_at, member_record_ids"
        ") VALUES ("
        ":rep, 'src-a', 'run-1', 'PractitionerRole', 'role-a', 1234567890, "
        "'00000000-0000-0000-0000-000000000099'::uuid, '100 Main St', 'Austin', 'TX', 'TX', "
        "'78701', 'US', 'street', TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00', "
        "ARRAY[:rep, :sib]::varchar[])",
        rep=ROLE_A_ID,
        sib=ROLE_B_ID,
    )
    with pytest.raises(RuntimeError, match="cannot downgrade while collapsed member_record_ids rows exist"):
        async with database.engine.begin() as connection:
            await connection.run_sync(run_step, migration.downgrade)
    preserved_members = await database.scalar(
        f"SELECT member_record_ids FROM {schema}.provider_directory_address_overlay WHERE source_record_id = :rep",
        rep=ROLE_A_ID,
    )
    assert preserved_members == [ROLE_A_ID, ROLE_B_ID]


@pytest.mark.asyncio
async def test_member_ids_migration_upgrade_and_downgrade_on_postgres(monkeypatch):
    """Alembic upgrade/downgrade guards collapsed rows and drops cleanly once cleared."""
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    from tests.test_provider_directory_address_overlay_collapse import _load_member_ids_migration

    migration = _load_member_ids_migration()
    async with _delta_database(monkeypatch) as (database, schema):
        await database.status(fhir.provider_directory_address_overlay_table_sql(schema))
        await database.status(f"ALTER TABLE {schema}.provider_directory_address_overlay DROP COLUMN member_record_ids")
        monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
        monkeypatch.delenv("DB_SCHEMA", raising=False)

        def _run_step(connection, step_fn) -> None:
            previous_op = migration.op
            migration.op = Operations(MigrationContext.configure(connection))
            try:
                step_fn()
            finally:
                migration.op = previous_op

        async with database.engine.begin() as connection:
            await connection.run_sync(_run_step, migration.upgrade)
        assert await _member_column_type(database, schema) == "character varying[]"

        await _assert_downgrade_refuses_collapsed_row(database, schema, migration, _run_step)
        await database.status(f"UPDATE {schema}.provider_directory_address_overlay SET member_record_ids = NULL")
        async with database.engine.begin() as connection:
            await connection.run_sync(_run_step, migration.downgrade)
        assert await _member_column_type(database, schema) is None

        monkeypatch.setattr(fhir, "db", database)
        await fhir._ensure_provider_directory_address_overlay_table(schema)
        assert await _member_column_type(database, schema) == "character varying[]"
