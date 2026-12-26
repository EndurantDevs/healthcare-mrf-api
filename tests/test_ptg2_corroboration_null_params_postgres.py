# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify PTG2 provider-directory corroboration SQL binds nullable optional parameters cleanly on PostgreSQL."""

from uuid import UUID

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from api import ptg2_serving as serving
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema

pytestmark = pytest.mark.asyncio

_CORROBORATION_TABLE_DDL = """
CREATE TABLE {table_name} (
    npi bigint NOT NULL,
    address_key uuid NOT NULL,
    source_key varchar(255),
    snapshot_id varchar(255),
    plan_id varchar(255),
    ptg_plan_id varchar(255),
    provider_directory_source_id varchar(255),
    provider_directory_org_name varchar(255),
    provider_directory_plan_name varchar(255),
    provider_directory_provider_resource_id varchar(255),
    provider_directory_provider_name varchar(255),
    provider_directory_role_resource_id varchar(255),
    provider_directory_location_resource_id varchar(255),
    provider_directory_location_name varchar(255),
    provider_directory_telephone_number varchar(64),
    provider_directory_phone_number varchar(64),
    provider_directory_phone_extension varchar(32),
    provider_directory_fax_number varchar(64),
    provider_directory_fax_number_digits varchar(64),
    provider_directory_fax_extension varchar(32),
    provider_directory_network_refs jsonb,
    provider_directory_insurance_plan_refs jsonb,
    provider_directory_network_names jsonb,
    provider_directory_network_matches boolean,
    provider_directory_plan_context_matched boolean,
    provider_directory_network_context_present boolean,
    provider_directory_insurance_plan_matches boolean,
    provider_directory_match_type varchar(64),
    provider_directory_observed_at timestamptz,
    address_network_binding varchar(64),
    address_verification_evidence jsonb,
    provider_directory_active_match boolean NOT NULL DEFAULT TRUE
)
"""

_CORROBORATION_INSERT_SQL = """
INSERT INTO {table_name} (
    npi, address_key, source_key, snapshot_id, plan_id,
    provider_directory_source_id, provider_directory_org_name,
    provider_directory_active_match
) VALUES (
    1000000012, CAST(:address_key AS uuid), 'source-a', 'snap-1', 'plan-1',
    'dir-src-1', 'Example Org', TRUE
)
"""


async def test_provider_directory_corroboration_accepts_null_optional_filters_on_postgres(serving_schema):
    """Nullable source_key, snapshot_id, and plan_id parameters must not fail asyncpg type inference."""
    _admin, control_schema, engine = serving_schema
    table_name = f"{control_schema}.provider_directory_address_corroboration"
    address_key = str(UUID("11111111-2222-4333-8444-555555555555"))
    async with async_sessionmaker(engine)() as session, session.begin():
        await session.execute(text(_CORROBORATION_TABLE_DDL.format(table_name=table_name)))
        await session.execute(
            text(_CORROBORATION_INSERT_SQL.format(table_name=table_name)),
            {"address_key": address_key},
        )
        unfiltered = await serving._provider_directory_corroboration_by_key(
            session, table_name, [(1000000012, address_key)], plan_id=None, snapshot_id=None, source_key=None
        )
        assert unfiltered is not None
        assert unfiltered[(1000000012, address_key)]["provider_directory_org_name"] == "Example Org"
        filtered = await serving._provider_directory_corroboration_by_key(
            session,
            table_name,
            [(1000000012, address_key)],
            plan_id="plan-1",
            snapshot_id="snap-1",
            source_key="source-a",
        )
        assert filtered is not None and (1000000012, address_key) in filtered
        mismatched = await serving._provider_directory_corroboration_by_key(
            session, table_name, [(1000000012, address_key)], plan_id="other-plan", snapshot_id=None, source_key=None
        )
        assert mismatched == {}
