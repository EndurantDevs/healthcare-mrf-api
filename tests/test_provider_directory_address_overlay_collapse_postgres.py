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
from api import provider_list_sql
from api.endpoint import npi as npi_module
from process import entity_address_candidate_preparation as candidate_prep
from process import entity_address_partial_projection as partial_proj
from process import provider_directory_address_overlay_archive as overlay_archive
from process import provider_directory_address_overlay_rekey as overlay_rekey
from process import provider_directory_address_overlay_verify as overlay_verify
from process import provider_directory_cms_overlay_projection as projection
from tests.provider_directory_profile_delta_test_support import _delta_database
from tests.test_address_format_db import _load_migration
from tests.test_provider_directory_practitioner_address_overlay_db import _install_canonical_functions

fhir = importlib.import_module("process.provider_directory_fhir")
unified_addr = importlib.import_module("process.entity_address_unified")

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
async def test_rekey_stage_ctas_preserves_schema_and_resets_settings(monkeypatch):
    """Parallel CTAS preserves exact overlay column metadata, resets SET LOCAL guards, and collapses both modes."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_collapse_schema(database, schema)

        rep_a = "provider_directory_fhir:practitioner_role:src-a:role-1:loc-1"
        rep_b = "provider_directory_fhir:practitioner_role:src-a:role-2:loc-1"
        solo_id = "provider_directory_fhir:practitioner_role:src-a:role-9:loc-9"
        await _seed_rekey_overlay_rows(
            database,
            schema,
            (
                (rep_b, "PractitionerRole", "role-2", "100 Main St", datetime(2026, 12, 2), None),
                (rep_a, "PractitionerRole", "role-1", "100 Main St", datetime(2026, 12, 1), None),
                (solo_id, "PractitionerRole", "role-9", "500 Solo Blvd", datetime(2026, 12, 3), None),
            ),
        )
        target_ref = f'"{schema}"."provider_directory_address_overlay"'
        assert await overlay_rekey._has_existing_collapsed_members(fhir, target_ref) is False

        legacy_stage_ref = f'"{schema}"."rekey_ctas_legacy"'
        legacy_sql = overlay_rekey.rekey_stage_create_sql(
            fhir,
            schema,
            legacy_stage_ref,
            target_ref,
            batch_relation=None,
            archive_refs=None,
            has_existing_members=False,
        )
        await overlay_rekey._create_rekey_stage_ctas(fhir, legacy_stage_ref, legacy_sql)
        assert await database.scalar("SHOW enable_indexscan") == "on"
        assert await database.scalar("SHOW enable_incremental_sort") == "on"
        assert await database.scalar("SHOW enable_nestloop") == "on"

        col_meta_sql = (
            "SELECT column_name, data_type, character_maximum_length, is_nullable, column_default "
            "FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position"
        )
        canonical_cols = await database.all(col_meta_sql, schema=schema, table="provider_directory_address_overlay")
        ctas_cols = await database.all(col_meta_sql, schema=schema, table="rekey_ctas_legacy")
        assert [tuple(col) for col in ctas_cols] == [tuple(col) for col in canonical_cols]
        expected_counts = overlay_rekey._RekeyStageCounts(stage_rows=2, collapsed_groups=1, expanded_member_rows=3)
        assert await overlay_rekey._rekey_stage_counts(fhir, legacy_stage_ref) == expected_counts
        assert await overlay_rekey._has_existing_collapsed_members(fhir, legacy_stage_ref) is True

        rerun_stage_ref = f'"{schema}"."rekey_ctas_rerun"'
        rerun_sql = overlay_rekey.rekey_stage_create_sql(
            fhir,
            schema,
            rerun_stage_ref,
            legacy_stage_ref,
            batch_relation=None,
            archive_refs=None,
            has_existing_members=True,
        )
        await overlay_rekey._create_rekey_stage_ctas(fhir, rerun_stage_ref, rerun_sql)
        assert await overlay_rekey._rekey_stage_counts(fhir, rerun_stage_ref) == expected_counts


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


async def _seed_missing_rep_reader_fixture(database, schema: str) -> None:
    await _seed_collapse_schema(database, schema)
    await _seed_entities_and_locations(database, schema)
    await _seed_roles_and_affiliations(database, schema)
    await _populate_collapsed_overlay(database, schema)
    await database.status(
        f"UPDATE {schema}.provider_directory_address_overlay "
        "SET phone_number = '5125550199', telephone_number = '512-555-0199' "
        "WHERE source_record_id = :rep",
        rep=ROLE_A_ID,
    )
    await database.status(
        f"DELETE FROM {schema}.provider_directory_address_overlay WHERE source_record_id <> :rep",
        rep=ROLE_A_ID,
    )
    await database.status(
        f"DELETE FROM {schema}.provider_directory_dataset_resource "
        "WHERE resource_type = 'PractitionerRole' AND resource_id = 'role-a'"
    )
    await database.status(
        f"CREATE TABLE {schema}.entity_address_unified ("
        "npi bigint, inferred_npi bigint, address_key uuid, phone_number varchar(15), "
        "telephone_number varchar, type varchar(32), source_count integer, is_primary boolean, "
        "address_score numeric, first_line varchar, postal_code varchar, entity_type text DEFAULT 'npi')"
    )


@pytest.mark.asyncio
async def test_missing_rep_visible_in_phone_and_unified_postgres(monkeypatch):
    """Phone search, candidate preparation, and partial projection stay valid when only a sibling member exists."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        monkeypatch.setattr(unified_addr, "db", database)
        await _seed_missing_rep_reader_fixture(database, schema)

        phone_ctes = provider_list_sql._address_phone_candidates_cte(
            f"{schema}.entity_address_unified",
            has_member_record_ids=True,
            schema=schema,
        )
        assert phone_ctes is not None
        phone_entries = await database.all(
            f"WITH {phone_ctes} SELECT provider_npi, source_id, source_record_id FROM phone_candidate_rows",
            phone_digits="5125550199",
            candidate_limit=20,
        )
        assert [(entry[0], entry[1], entry[2]) for entry in phone_entries] == [(1234567890, "src-a", ROLE_B_ID)]

        current_sql = candidate_prep.current_overlay_ctes(schema, has_member_record_ids=True)
        current_entries = await database.all(current_sql + " SELECT npi, source_record_id FROM current_overlay")
        assert [(entry[0], entry[1]) for entry in current_entries] == [(1234567890, ROLE_A_ID)]

        partial_sql = partial_proj._raw_sql(unified_addr, schema, source_ids=["src-a"], run_id="run-1")
        partial_entries = await database.all(partial_sql, source_ids=["src-a"], run_id="run-1")
        assert len(partial_entries) == 1
        assert partial_entries[0]._mapping["npi"] == 1234567890
        assert partial_entries[0]._mapping["source_record_id"] == ROLE_A_ID

        await database.status(
            f"DELETE FROM {schema}.provider_directory_dataset_resource "
            "WHERE resource_type = 'PractitionerRole' AND resource_id = 'role-b'"
        )
        assert (
            await database.all(
                f"WITH {phone_ctes} SELECT provider_npi FROM phone_candidate_rows",
                phone_digits="5125550199",
                candidate_limit=20,
            )
            == []
        )
        assert await database.all(current_sql + " SELECT npi FROM current_overlay") == []
        assert await database.all(partial_sql, source_ids=["src-a"], run_id="run-1") == []


async def _seed_alias_state_for_compaction(database, schema: str, *, alias_gen: int, artifact_gen: int) -> None:
    await database.status(
        f"CREATE TABLE {schema}.{fhir.address_alias_sql.ADDRESS_ALIAS_STATE_TABLE} ("
        "singleton boolean PRIMARY KEY, schema_version smallint NOT NULL, "
        "active_ruleset_version smallint NOT NULL, generation bigint NOT NULL)"
    )
    await database.status(
        f"INSERT INTO {schema}.{fhir.address_alias_sql.ADDRESS_ALIAS_STATE_TABLE} VALUES (true, :sv, :rv, :gen)",
        sv=fhir.address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION,
        rv=fhir.address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION,
        gen=alias_gen,
    )
    await database.status(
        f"CREATE TABLE {schema}.{fhir.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE} ("
        "artifact_name varchar(128) PRIMARY KEY, generation bigint NOT NULL DEFAULT 0, "
        "updated_at timestamptz NOT NULL DEFAULT now())"
    )
    await database.status(
        f"INSERT INTO {schema}.{fhir.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE} "
        "(artifact_name, generation) VALUES ('provider_directory_address_overlay', :gen)",
        gen=artifact_gen,
    )


_COMPACT_ADDR_KEY = "11111111-1111-1111-1111-111111111111"
_COMPACT_PREMISE_KEY = "22222222-2222-2222-2222-222222222222"
_COLON_ID_1 = "provider_directory_fhir:practitioner_role:src-a:184510-FNP:C-116754-186097-919:186097"
_COLON_ID_2 = "provider_directory_fhir:practitioner_role:src-a:184510-FNP:C-116754-186097-920:186097"
_COMPACT_REP_A = "provider_directory_fhir:practitioner_role:src-a:role-1:loc-1"
_COMPACT_REP_B = "provider_directory_fhir:practitioner_role:src-a:role-2:loc-1"
_COMPACT_REP_C = "provider_directory_fhir:practitioner_role:src-a:role-3:loc-1"
_COMPACT_SOLO = "provider_directory_fhir:practitioner_role:src-a:role-9:loc-9"


async def _seed_compaction_fixture_rows(database, schema: str) -> None:
    await _seed_collapse_schema(database, schema)
    await _seed_alias_state_for_compaction(database, schema, alias_gen=4, artifact_gen=4)
    await fhir._create_provider_directory_address_overlay_indexes(
        schema,
        fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        include_premise_index=True,
        include_scope_index=True,
    )
    for rec_id, res_id, first_line, updated, lat_text, long_text in (
        (_COMPACT_REP_B, "role-2", "100 Main St", datetime(2026, 12, 5), "30.267200", "-97.74310"),
        (_COMPACT_REP_A, "role-1", "100 Main St", datetime(2026, 12, 1), "30.2672", "-97.7431"),
        (_COMPACT_REP_C, "role-3", "100 Main St", datetime(2026, 12, 3), "30.26720", "-97.743100"),
        (_COLON_ID_1, "184510-FNP:C-116754-186097-919", "100 Main St", datetime(2026, 12, 2), "30.2672", "-97.7431"),
        (_COLON_ID_2, "184510-FNP:C-116754-186097-920", "100 Main St", datetime(2026, 12, 4), "30.2672", "-97.7431"),
        (_COMPACT_SOLO, "role-9", "500 Solo Blvd", datetime(2026, 12, 6), "30.2672", "-97.7431"),
    ):
        await database.status(
            f"""
            INSERT INTO {schema}.provider_directory_address_overlay (
                source_record_id, source_id, last_seen_run_id, resource_type, resource_id,
                npi, address_key, premise_key, first_line, city_name, state_name, state_code,
                postal_code, country_code, lat, long, formatted_address,
                formatted_address_version, formatted_address_source,
                address_precision, source_updated_at, published_at, member_record_ids
            ) VALUES (
                :rec_id, 'src-a', 'run-1', 'PractitionerRole', :res_id,
                1578591442, CAST(:addr_key AS uuid), CAST(:premise_key AS uuid),
                :first_line, 'Austin', 'TX', 'TX', '78701', 'US',
                CAST(:lat_text AS numeric), CAST(:long_text AS numeric), '100 Main St, Austin, TX 78701', 2, 'deterministic_v2',
                'street', :updated, TIMESTAMP '2026-12-01 00:00:00', NULL
            )
            """,
            rec_id=rec_id,
            res_id=res_id,
            addr_key=_COMPACT_ADDR_KEY,
            premise_key=_COMPACT_PREMISE_KEY,
            first_line=first_line,
            updated=updated,
            lat_text=lat_text,
            long_text=long_text,
        )


async def _assert_compacted_overlay_state(database, schema: str, compact_metrics: dict) -> None:
    assert compact_metrics["published"] is True and compact_metrics["operation"] == "address_overlay_compact"
    assert (compact_metrics["rows"], compact_metrics["collapsed_groups"], compact_metrics["expanded_member_rows"]) == (
        4,
        1,
        6,
    )
    assert compact_metrics["stage_verification"]["verified"] is True
    assert compact_metrics["post_swap_verification"]["verified"] is True
    pre_sample = compact_metrics["stage_verification"]["pre_cutover_sample_check"]
    assert (
        pre_sample["sampled_collapsed_groups"],
        pre_sample["member_mismatches"],
        pre_sample["timestamp_mismatches"],
    ) == (1, 0, 0)
    assert compact_metrics["post_swap_verification"]["sample_check"] == {"verified_pre_cutover": True}
    assert compact_metrics["storage_bytes"]["compacted"]["total_bytes"] > 0

    overlay_entries = await database.all(
        f"SELECT source_record_id, resource_id, address_key::text, premise_key::text, "
        f"source_updated_at, member_record_ids "
        f"FROM {schema}.provider_directory_address_overlay ORDER BY source_record_id"
    )
    entry_by_id = {entry._mapping["source_record_id"]: entry._mapping for entry in overlay_entries}
    assert set(entry_by_id) == {_COLON_ID_1, _COLON_ID_2, _COMPACT_REP_A, _COMPACT_SOLO}
    assert entry_by_id[_COLON_ID_1]["resource_id"] == "184510-FNP:C-116754-186097-919"
    assert entry_by_id[_COLON_ID_1]["member_record_ids"] is None
    assert entry_by_id[_COLON_ID_2]["resource_id"] == "184510-FNP:C-116754-186097-920"
    assert entry_by_id[_COLON_ID_2]["member_record_ids"] is None
    assert (
        entry_by_id[_COMPACT_REP_A]["resource_id"],
        entry_by_id[_COMPACT_REP_A]["address_key"],
        entry_by_id[_COMPACT_REP_A]["premise_key"],
    ) == (
        "role-1",
        _COMPACT_ADDR_KEY,
        _COMPACT_PREMISE_KEY,
    )
    assert str(entry_by_id[_COMPACT_REP_A]["source_updated_at"]) == "2026-12-05 00:00:00"
    assert entry_by_id[_COMPACT_REP_A]["member_record_ids"] == [_COMPACT_REP_A, _COMPACT_REP_B, _COMPACT_REP_C]
    relpersistence = await database.scalar(
        "SELECT c.relpersistence::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = :schema AND c.relname = 'provider_directory_address_overlay'",
        schema=schema,
    )
    assert relpersistence == "p"
    leftover_tables = await database.all(
        "SELECT tablename FROM pg_tables WHERE schemaname = :schema "
        "AND (tablename LIKE 'pd_addr_overlay_%' OR tablename LIKE 'provider_directory_address_overlay_stage_%')",
        schema=schema,
    )
    assert leftover_tables == []


@pytest.mark.asyncio
async def test_pure_compaction_colon_guard_and_rollback_postgres(monkeypatch):
    """End-to-end pure compaction preserves keys/premise/colon-IDs, verifies losslessly, and rolls back on failure."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_compaction_fixture_rows(database, schema)

        original_verify_post_swap = overlay_verify.verify_post_swap_against_rollback
        receipt_table = fhir.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE

        async def _fail_without_revision_bump(*_args, **_kwargs):
            raise RuntimeError("simulated_post_swap_failure")

        monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _fail_without_revision_bump)
        with pytest.raises(RuntimeError, match="simulated_post_swap_failure"):
            await overlay_rekey.compact_provider_directory_address_overlay(fhir, schema, run_id="run_rb_test")
        assert int(await database.scalar(f"SELECT COUNT(*) FROM {schema}.provider_directory_address_overlay")) == 6
        restored_gen = await database.scalar(
            f"SELECT generation FROM {schema}.{receipt_table} "
            "WHERE artifact_name = 'provider_directory_address_overlay'"
        )
        assert int(restored_gen) == 4
        restored_indexes = await database.all(
            "SELECT indexname FROM pg_indexes WHERE schemaname = :schema "
            "AND tablename = 'provider_directory_address_overlay' ORDER BY indexname",
            schema=schema,
        )
        restored_index_names = {entry[0] for entry in restored_indexes}
        expected_index_names = {
            fhir._address_overlay_index_name(fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, suffix)
            for suffix in fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES
        }
        assert expected_index_names.issubset(restored_index_names)

        monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", original_verify_post_swap)
        compact_metrics = await overlay_rekey.compact_provider_directory_address_overlay(
            fhir, schema, run_id="run_compact_ok"
        )
        await _assert_compacted_overlay_state(database, schema, compact_metrics)


@pytest.mark.asyncio
async def test_pure_compaction_refuses_rollback_after_revision_advance_postgres(monkeypatch):
    """Automatic rollback refuses to overwrite a newer overlay when the receipt revision advanced post-cutover."""
    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        await _seed_compaction_fixture_rows(database, schema)
        receipt_table = fhir.address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE

        async def _bump_receipt_then_fail(*_args, **_kwargs):
            await database.status(
                f"UPDATE {schema}.{receipt_table} SET generation = 99 "
                "WHERE artifact_name = 'provider_directory_address_overlay'"
            )
            raise RuntimeError("simulated_post_swap_failure")

        monkeypatch.setattr(overlay_verify, "verify_post_swap_against_rollback", _bump_receipt_then_fail)
        with pytest.raises(RuntimeError, match="address_overlay_rollback_refused_revision_changed"):
            await overlay_rekey.compact_provider_directory_address_overlay(fhir, schema, run_id="run_rb_refuse")
        assert int(await database.scalar(f"SELECT COUNT(*) FROM {schema}.provider_directory_address_overlay")) == 4
        observed_gen = await database.scalar(
            f"SELECT generation FROM {schema}.{receipt_table} "
            "WHERE artifact_name = 'provider_directory_address_overlay'"
        )
        assert int(observed_gen) == 99


async def _seed_union_membership_fixture(database, schema: str) -> tuple[str, str]:
    await _seed_collapse_schema(database, schema)
    ddl_statements = (
        f"CREATE TABLE {schema}.ed_res_a (dataset_id varchar NOT NULL, resource_type varchar NOT NULL, "
        "resource_id varchar NOT NULL, PRIMARY KEY (dataset_id, resource_type, resource_id))",
        f"CREATE TABLE {schema}.ed_res_b (dataset_id varchar NOT NULL, resource_type varchar NOT NULL, "
        "resource_id varchar NOT NULL, PRIMARY KEY (dataset_id, resource_type, resource_id))",
        f"INSERT INTO {schema}.ed_res_a (dataset_id, resource_type, resource_id) "
        "SELECT 'ds-a', 'PractitionerRole', 'filler-' || g::text FROM generate_series(1, 5000) AS g",
        f"INSERT INTO {schema}.ed_res_b (dataset_id, resource_type, resource_id) "
        "SELECT 'ds-b', 'PractitionerRole', 'filler-' || g::text FROM generate_series(1, 5000) AS g",
        f"INSERT INTO {schema}.ed_res_a (dataset_id, resource_type, resource_id) VALUES "
        "('ds-a', 'PractitionerRole', 'rep-live'), ('ds-a', 'PractitionerRole', 'sib-live')",
        f"ANALYZE {schema}.ed_res_a",
        f"ANALYZE {schema}.ed_res_b",
    )
    for statement in ddl_statements:
        await database.status(statement)
    rep_present = "provider_directory_fhir:practitioner_role:src-a:rep-live:loc-1"
    rep_missing = "provider_directory_fhir:practitioner_role:src-a:rep-gone:loc-2"
    sib_live = "provider_directory_fhir:practitioner_role:src-a:sib-live:loc-2"
    all_missing = "provider_directory_fhir:practitioner_role:src-a:none-a:loc-3"
    all_missing_b = "provider_directory_fhir:practitioner_role:src-a:none-b:loc-3"
    await _seed_rekey_overlay_rows(
        database,
        schema,
        (
            (rep_present, "PractitionerRole", "rep-live", "100 Main St", datetime(2026, 12, 1), None),
            (rep_missing, "PractitionerRole", "rep-gone", "200 Oak St", datetime(2026, 12, 1), [rep_missing, sib_live]),
            (
                all_missing,
                "PractitionerRole",
                "none-a",
                "300 Pine St",
                datetime(2026, 12, 1),
                [all_missing, all_missing_b],
            ),
        ),
    )
    return rep_present, rep_missing


def _collect_plan_nodes(plan_node: dict) -> list[dict]:
    plan_nodes = [plan_node]
    for child in plan_node.get("Plans") or ():
        plan_nodes.extend(_collect_plan_nodes(child))
    return plan_nodes


def _assert_union_index_pushdown(plan_root: dict) -> None:
    plan_nodes = _collect_plan_nodes(plan_root)
    assert all(node.get("Node Type") != "Hash Join" for node in plan_nodes), plan_root
    edition_scans = [node for node in plan_nodes if node.get("Relation Name") in {"ed_res_a", "ed_res_b"}]
    assert len(edition_scans) == 4, edition_scans
    for scan in edition_scans:
        assert scan.get("Node Type") in {"Index Only Scan", "Index Scan"}, scan
        assert "resource_id" in str(scan.get("Index Cond") or ""), scan


@pytest.mark.asyncio
async def test_member_dataset_exists_pushes_resource_id_into_union_indexes_postgres(monkeypatch):
    """Short-circuit EXISTS and lateral membership push resource_id into UNION ALL edition indexes."""
    from process import entity_address_partial_projection as partial_projection
    from process.provider_directory_address_overlay_collapse import member_dataset_exists_sql

    async with _delta_database(monkeypatch) as (database, schema):
        monkeypatch.setattr(fhir, "db", database)
        rep_present, rep_missing = await _seed_union_membership_fixture(database, schema)
        expected_ids = sorted([rep_present, rep_missing])
        union_ref = f"(SELECT * FROM {schema}.ed_res_a UNION ALL SELECT * FROM {schema}.ed_res_b)"

        exists_sql = member_dataset_exists_sql("overlay", union_ref, "'ds-a'::varchar", has_member_record_ids=True)
        exists_query = (
            f"SELECT overlay.source_record_id FROM {schema}.provider_directory_address_overlay AS overlay "
            f"WHERE {exists_sql} ORDER BY overlay.source_record_id"
        )
        matched_exists_ids = [entry[0] for entry in await database.all(exists_query)]
        assert matched_exists_ids == expected_ids
        exists_plan_json = await database.scalar(f"EXPLAIN (FORMAT JSON, COSTS OFF) {exists_query}")
        _assert_union_index_pushdown(exists_plan_json[0]["Plan"])

        lateral_sql = partial_projection._membership_lateral_sql(union_ref, has_member_record_ids=True)
        lateral_query = (
            f"SELECT overlay.source_record_id "
            f"FROM (SELECT 'ds-a'::varchar AS dataset_id) AS scope "
            f"JOIN {schema}.provider_directory_address_overlay AS overlay ON TRUE "
            f"{lateral_sql} ORDER BY overlay.source_record_id"
        )
        matched_lateral_ids = [entry[0] for entry in await database.all(lateral_query)]
        assert matched_lateral_ids == expected_ids
        lateral_plan_json = await database.scalar(f"EXPLAIN (FORMAT JSON, COSTS OFF) {lateral_query}")
        _assert_union_index_pushdown(lateral_plan_json[0]["Plan"])
