# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native paged inventory SQL."""

import asyncio
import copy
import os
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import registry_fhir_catalog_observed_source as observed_source
from process import registry_fhir_catalog_sources as sources
from tests.test_registry_fhir_catalog_sources import descriptor, published_row, uhc_published_row


@pytest.fixture
async def source_database():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must select an isolated database")
    connections, schemas = [], []
    try:
        connections.append(await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://")))
        fixture = SimpleNamespace(connection=connections[0])
        for kind in ("catalog", "payload"):
            schema = "fc_sources_" + kind + "_" + uuid4().hex
            schemas.append(schema)
            await fixture.connection.execute(f'CREATE SCHEMA "{schema}"')
            setattr(fixture, kind, schema)
        fixture.profile = sources.FHIRCatalogSourceReadProfile(fixture.payload, fixture.catalog)
        yield fixture
    finally:
        for connection in connections:
            if not connection.is_closed() and connection.is_in_transaction():
                await connection.execute("ROLLBACK")
        cleanup_connection = next((connection for connection in connections if not connection.is_closed()), None)
        if cleanup_connection is not None:
            for schema in reversed(schemas):
                await cleanup_connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                assert await cleanup_connection.fetchval("SELECT to_regnamespace($1)", schema) is None
        for connection in connections:
            if not connection.is_closed():
                await connection.close()


async def _inventory_tables(fixture):
    catalog = '"' + fixture.catalog + '"'
    await fixture.connection.execute(
        f"CREATE TABLE {catalog}.provider_directory_api_endpoint(endpoint_id text PRIMARY KEY,canonical_api_base text)"
    )
    await fixture.connection.execute(
        f"CREATE TABLE {catalog}.provider_directory_source(source_id text PRIMARY KEY,endpoint_id text)"
    )
    await fixture.connection.execute(
        f"CREATE INDEX source_endpoint_idx ON {catalog}.provider_directory_source(endpoint_id)"
    )
    for schema in (fixture.catalog, fixture.payload):
        await fixture.connection.execute(f"""CREATE TABLE "{schema}".provider_directory_endpoint_dataset(
          dataset_id text PRIMARY KEY,endpoint_id text,dataset_hash text,status text,is_current boolean,
          published_at timestamptz,resource_count bigint,previous_dataset_id text,content_proof_admission_version integer,
          content_proof_admission_kind text,content_proof_admission_sha256 text,content_proof_resource_types text[],
          publication_metadata_sha256 text,publication_metadata_summary_json jsonb,completion_proof_required_version integer,
          completion_proof_json jsonb,completion_proof_sha256 text)""")
        await fixture.connection.execute(
            f'CREATE UNIQUE INDEX source_current_endpoint_idx ON "{schema}".provider_directory_endpoint_dataset(endpoint_id) WHERE is_current'
        )
    await fixture.connection.execute(f"""CREATE TABLE "{fixture.payload}".provider_directory_dataset_resource(
      dataset_id text,resource_type text,resource_id text,payload_hash text,payload_json jsonb) PARTITION BY LIST(dataset_id)""")
    await fixture.connection.execute(
        f'CREATE TABLE "{fixture.payload}".dataset_one PARTITION OF "{fixture.payload}".provider_directory_dataset_resource FOR VALUES IN (\'dataset-one\')'
    )


async def _insert_header(fixture, schema, row):
    fields = ("endpoint_id", *(field for field in sources._HEADER_FIELDS if field != "endpoint_id"))
    await fixture.connection.execute(
        f'INSERT INTO "{schema}".provider_directory_endpoint_dataset ({",".join(fields)}) '
        f"VALUES({','.join(f'${index}' for index in range(1, len(fields) + 1))})",
        *(row[field] for field in fields),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("row_factory", [published_row, uhc_published_row], ids=["generic", "uhc_canonical"])
async def test_native_inventory_groups_aliases_and_reports_legacy_and_missing_heads(
    source_database, monkeypatch, row_factory
):
    fixture = source_database
    published_header = row_factory()
    await _inventory_tables(fixture)
    for endpoint, aliases in (
        ("endpoint-one", published_header["source_aliases"]),
        ("endpoint-two", ("legacy-alias",)),
        ("endpoint-three", ("unavailable-alias",)),
    ):
        await fixture.connection.execute(
            f'INSERT INTO "{fixture.catalog}".provider_directory_api_endpoint VALUES($1,$2)',
            endpoint,
            "https://example.test/fhir",
        )
        await fixture.connection.executemany(
            f'INSERT INTO "{fixture.catalog}".provider_directory_source VALUES($1,$2)',
            [(alias, endpoint) for alias in aliases],
        )
    await _insert_header(fixture, fixture.catalog, published_header)
    await _insert_header(
        fixture,
        fixture.catalog,
        published_row(endpoint_id="endpoint-two", dataset_id="legacy-dataset", aliases=("legacy-alias",)),
    )

    async def observation(_connection, _profile, endpoint_id, dataset_id, require_current, header_schema, registration):
        # The observation boundary is replaced; inventory paging and refusal reasons stay native.
        assert (
            require_current
            and header_schema == fixture.catalog
            and registration["source_uri"] == "https://example.test/fhir"
        )
        if endpoint_id != "endpoint-one":
            raise ValueError("synthetic observation unavailable")
        return sources.FHIRCatalogSourceDisposition(
            endpoint_id, dataset_id, (), 0, "accepted", None, {"dataset_id": dataset_id}, None
        )

    monkeypatch.setattr(observed_source, "_observe_registered_edition", observation)
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        pages = [
            page async for page in sources.iter_fhir_catalog_sources(fixture.connection, fixture.profile, page_size=1)
        ]
    dispositions_by_endpoint = {page[0].endpoint_id: page[0] for page in pages}
    assert len(pages) == 3 and dispositions_by_endpoint["endpoint-one"].status == "accepted"
    assert dispositions_by_endpoint["endpoint-one"].descriptor == {"dataset_id": published_header["dataset_id"]}
    assert dispositions_by_endpoint["endpoint-two"].reason == "catalog_observation_unavailable"
    assert dispositions_by_endpoint["endpoint-three"].reason == "current_dataset_missing"
