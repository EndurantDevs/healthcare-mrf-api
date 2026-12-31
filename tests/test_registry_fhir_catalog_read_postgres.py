# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native metadata query parity, visibility, bounded paging and indexed search."""

import json
import os
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from db.registry_fhir_catalog import (
    MAX_CORE_BYTES,
    NETWORK_COMPANY_ROLLUP_TABLE,
    NETWORK_COMPANY_TABLE,
    network_company_sql,
    table_sql,
)
from process import registry_fhir_catalog_read as catalog
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.registry_catalog_policy import RegistryOrganizationVisibility
from tests.fhir_catalog_named_copy_support import assert_copied_fhir_view
from tests.test_network_compact_address_origin_postgres import indexed_api_db as indexed_api_db
from tests.test_network_compact_address_origin_postgres import indexed_db as indexed_db
from tests.test_network_custom_address_source_postgres import bootstrap_db as bootstrap_db
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema
from tests.test_registry_fhir_catalog_read import (
    COMPANY,
    GROUP,
    binding_document,
    catalog_binding_document,
    relationship_document,
)

SECOND_COMPANY = "22222222-2222-4222-8222-222222222222"
SECOND_GROUP = "55555555-5555-4555-8555-555555555555"
GENERATION = "a" * 64


@pytest.fixture
async def catalog_database(monkeypatch):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    suffix = uuid4().hex
    metadata, memberships = "fhir_read_metadata_" + suffix, "fhir_read_members_" + suffix
    manifest = SimpleNamespace(
        generation_id=9,
        manifest_sha256="f" * 64,
        approved_custom_revision=4,
        compact_layout=None,
        schema_name=memberships,
    )
    snapshot_by_field = {
        "metadata_generation": GENERATION,
        "metadata_approved_revision": 6,
        "schema_name": metadata,
        "network_generation": 9,
        "manifest_sha256": "f" * 64,
        "source_vector_json": [],
    }
    fixture = SimpleNamespace(
        connection=connection, metadata=metadata, memberships=memberships, snapshot=snapshot_by_field
    )
    fixture.original_metadata_pin = catalog._metadata_pin
    fixture.manifest = manifest
    monkeypatch.setattr(catalog, "read_published_api_pin", AsyncMock(return_value=(manifest, None, None)))
    monkeypatch.setattr(catalog, "_metadata_pin", AsyncMock(return_value=snapshot_by_field))
    monkeypatch.setattr(catalog, "_NETWORK_COMPANY_SCHEMAS", {})
    try:
        await connection.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        await connection.execute(f'CREATE SCHEMA "{metadata}"; CREATE SCHEMA "{memberships}"')
        for table in (
            "registry_fhir_catalog_observation",
            "registry_fhir_catalog_network",
            "registry_fhir_catalog_relationship",
            "registry_fhir_catalog_binding",
        ):
            for statement in table_sql('"' + metadata + '"', table):
                await connection.execute(statement)
        await _membership_tables(fixture)
        await _network(fixture, 7, "Example Network")
        await _network(fixture, 8, "Other Network")
        await _network(fixture, 9, "Unreferenced Network")
        await _binding(fixture, 7, binding_document())
        await _edge(fixture, 7, relationship_document())
        yield fixture
    finally:
        for schema in (metadata, memberships):
            await connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            assert await connection.fetchval("SELECT to_regnamespace($1)", schema) is None
        await connection.close()


async def _membership_tables(fixture):
    namespace = '"' + fixture.memberships + '"'
    await fixture.connection.execute(f"""
      CREATE TABLE {namespace}.network_membership(network_id integer,provider_system text,provider_id text,location_id text);
      CREATE TABLE {namespace}.provider_location_binding(provider_system text,provider_id text,location_id text,
        location_key text,entity_type text,entity_id text);
      CREATE TABLE {namespace}.entity_address_unified(location_key text,entity_type text,entity_id text);
      INSERT INTO {namespace}.network_membership VALUES(7,'npi','1234567890','one');
      INSERT INTO {namespace}.provider_location_binding VALUES('npi','1234567890','one','office','npi','1234567890');
      INSERT INTO {namespace}.entity_address_unified VALUES('office','npi','1234567890')""")


async def _network(fixture, network_id, name, aliases=()):
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.metadata}".registry_fhir_catalog_network '
        "(metadata_generation,network_id,display_name,aliases,archived,revision,benefit_codes,search_name) "
        "VALUES($1,$2,$3,$4::jsonb,false,1,NULL,$5)",
        GENERATION,
        network_id,
        name,
        json.dumps(list(aliases)),
        "\n".join((name, *aliases)).lower(),
    )


async def _edge(
    fixture, network_id, document, *, plan_search=None, company_search=None, binding_id=None, source_generation="e" * 64
):
    company, group = document["company"], document["group"]
    binding_id = binding_id or await _source_binding(fixture, network_id, document["source_id"])
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.metadata}".registry_fhir_catalog_relationship '
        "(metadata_generation,relationship_id,network_id,source_id,company_id,group_id,company_search,plan_search,document_json,source_generation,binding_id) "
        "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11)",
        GENERATION,
        document["relationship_id"],
        network_id,
        document["source_id"],
        UUID(company["company_id"]) if company else None,
        UUID(group["group_id"]) if group and group["group_id"] else None,
        (company_search or (company["display_name"] if company else "")).lower(),
        (plan_search or (document["plan"]["display_name"] if document["plan"] else "")).lower(),
        json.dumps(document),
        source_generation,
        binding_id,
    )


async def _binding(fixture, network_id, document):
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.metadata}".registry_fhir_catalog_binding '
        "(metadata_generation,network_id,binding_id,source_id,document_json) VALUES($1,$2,$3,$4,$5::jsonb)",
        GENERATION,
        network_id,
        UUID(document["binding_id"]),
        document["source_id"],
        json.dumps(document),
    )
    return UUID(document["binding_id"])


async def _source_binding(fixture, network_id, source_id):
    existing = await fixture.connection.fetchval(
        f'SELECT binding_id FROM "{fixture.metadata}".registry_fhir_catalog_binding WHERE network_id=$1 AND source_id=$2',
        network_id,
        source_id,
    )
    if existing is not None:
        return existing
    document = binding_document()
    document["binding_id"] = str(uuid4())
    document["source_id"] = source_id
    return await _binding(fixture, network_id, document)


async def _summarize(fixture):
    namespace = '"' + fixture.metadata + '"'
    await fixture.connection.execute(
        f"DROP TABLE IF EXISTS {namespace}.{NETWORK_COMPANY_TABLE},{namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}"
    )
    for statement in network_company_sql(namespace):
        await fixture.connection.execute(statement)


async def _read(fixture, query=None, policy=None, network_id=None, *, control_schema="sample_control"):
    """Read through the grouped and the summarized statement and require the same page."""
    await _summarize(fixture)
    pages = []
    for summary in ("", "plan", "rollup"):
        catalog._NETWORK_COMPANY_SCHEMAS[fixture.metadata] = summary
        async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
            pages.append(
                await catalog.read_fhir_catalog(
                    fixture.connection,
                    query or catalog.FHIRCatalogQuery(),
                    excluded_network_ids=(),
                    organization_policy=policy,
                    control_schema=control_schema,
                    network_id=network_id,
                )
            )
    assert pages[0] == pages[1] == pages[2]
    return pages[1]


def _registered_source(generation, source_id, name, *, status="current"):
    return {
        "source_generation": generation,
        "source_id": source_id,
        "status": status,
        "source_companies": [
            {
                "source_id": source_id,
                "endpoint_id": "endpoint-" + source_id,
                "display_name": name,
                "provenance": "source_registration",
            }
        ],
    }


async def _source_plan(fixture, network_id, generation, source_id, plan_name):
    document = catalog_binding_document()
    document.update(
        binding_id=str(uuid4()),
        source_id=source_id,
        dataset_id="dataset-" + source_id,
        edition_id="dataset-" + source_id,
        source_key="network-" + source_id,
        source_scope={"organization_id": "network-" + source_id, "source_generation": generation},
        evidence_id=generation + ":Organization/network-" + source_id,
    )
    binding_id = await _binding(fixture, network_id, document)
    relationship = relationship_document()
    relationship.update(
        relationship_id=uuid4().hex * 2,
        source_id=source_id,
        company=None,
        group=None,
        organization_reference=None,
        resolution_status="unresolved",
        resolution_reason="company_reference_missing",
    )
    relationship["plan"]["display_name"] = plan_name
    await _edge(fixture, network_id, relationship, binding_id=binding_id, source_generation=generation)


async def _plan_alias_observation(fixture, generation, aliases):
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.metadata}".registry_fhir_catalog_observation '
        "(source_generation,resource_type,resource_id,observation_kind,ordinal,document_json) "
        "VALUES($1,'InsurancePlan','plan-one','edge',0,$2::jsonb)",
        generation,
        json.dumps({"plan_aliases": aliases}),
    )


@pytest.mark.asyncio
async def test_plan_aliases_follow_the_published_source_generation(catalog_database):
    fixture = catalog_database
    await _source_plan(fixture, 8, "d" * 64, "source-beta", "Regional Plan")
    aliases = ["Regional PPO", "Régional Plan B"]
    await _plan_alias_observation(fixture, "d" * 64, aliases)
    await _plan_alias_observation(fixture, "e" * 64, [])
    page = await _read(fixture)
    plan_by_network = {
        row["network_id"]: row["matching_relationships"]["items"][0]["plan"]
        for row in page["items"]
        if row["matching_relationships"]["items"]
    }
    assert plan_by_network[8]["aliases"] == aliases
    assert plan_by_network[7]["aliases"] == []
    assert all(not row["aliases"] for row in page["items"])


@pytest.mark.asyncio
async def test_missing_plan_observation_and_manual_relationship_keep_their_shape(catalog_database):
    fixture = catalog_database
    manual_by_field = {
        **relationship_document(),
        "relationship_id": "f" * 64,
        "source_id": "registry-manual",
        "organization_reference": None,
        "company_role": None,
        "plan": None,
    }
    await _edge(fixture, 7, manual_by_field)
    page = await _read(fixture, network_id=7)
    relationships = page["items"][0]["matching_relationships"]
    assert relationships["total"] == 2
    first, second = relationships["items"]
    assert first["plan"] == {**relationship_document()["plan"], "aliases": []}
    assert second["plan"] is None


@pytest.mark.asyncio
async def test_registered_company_filters_share_the_actual_plan_binding(catalog_database, tmp_path):
    fixture = catalog_database
    await _network(fixture, 70, "National PPO Network")
    await _source_plan(fixture, 70, "c" * 64, "source-alpha", "Preferred PPO")
    await _source_plan(fixture, 70, "d" * 64, "source-beta", "Regional HMO")
    query = catalog.FHIRCatalogQuery(company_search="Example Carrier", plan_search="PPO", limit=1)
    assert (await _read(fixture, query))["total"] == 0
    fixture.snapshot["source_vector_json"] = [
        _registered_source("c" * 64, "source-alpha", "Example General Carrier"),
        _registered_source("d" * 64, "source-beta", "Other Carrier"),
    ]
    matched = await _read(fixture, query)
    assert matched["total"] == 1
    network = matched["items"][0]
    assert network["network_id"] == 70 and network["directory_available"] is False
    assert network["source_companies"][0]["display_name"] == "Example General Carrier"
    assert {edge["source_id"] for edge in network["matching_relationships"]["items"]} == {"source-alpha"}
    assert all(edge["company"] is None for edge in network["matching_relationships"]["items"])
    assert (await _read(fixture, replace(query, plan_search="HMO")))["total"] == 0
    assert (await _read(fixture, replace(query, company_search="Other", plan_search="HMO")))["total"] == 1
    assert (await _read(fixture, replace(query, company_id=COMPANY)))["total"] == 0
    assert (await _read(fixture, replace(query, group_id=GROUP)))["total"] == 0

    selected = RegistryNetworkSourceCoordinates(
        "fhir",
        "source-alpha",
        "sample_source",
        "dataset-source-alpha",
        "registry-fhir-catalog-v1",
        "dataset-source-alpha",
    )
    scoped = await _read(fixture, replace(query, source=selected))
    assert [company["source_id"] for company in scoped["items"][0]["source_companies"]] == ["source-alpha"]
    for policy in (RegistryOrganizationVisibility((COMPANY,), ()), RegistryOrganizationVisibility((), (GROUP,))):
        assert (await _read(fixture, query, policy))["total"] == 0
        unrestricted_text = await _read(fixture, catalog.FHIRCatalogQuery(search="National PPO"), policy)
        assert unrestricted_text["items"][0]["source_companies"] == []

    wire_by_field = {**matched, "client_id": "client_42", "policy_revision": "7"}
    (tmp_path / "source-company-core-page.json").write_text(json.dumps(wire_by_field, sort_keys=True) + "\n")


@pytest.mark.asyncio
async def test_source_only_names_keep_empty_edges_searchable_and_last_good(catalog_database):
    fixture = catalog_database
    await _network(fixture, 71, "Standalone PPO")
    binding = catalog_binding_document()
    binding["binding_id"] = str(uuid4())
    binding["status"] = "last_good"
    await _binding(fixture, 71, binding)
    fixture.snapshot["source_vector_json"] = [
        _registered_source("c" * 64, "sample-fhir", "Example General Carrier", status="last_good")
    ]
    query = catalog.FHIRCatalogQuery(company_search="Example Carrier", search="Standalone PPO")
    page = await _read(fixture, query)
    assert page["total"] == 1 and page["items"][0]["network_id"] == 71
    assert page["items"][0]["matching_relationships"]["total"] == 0
    assert page["items"][0]["source_companies"][0]["provenance"] == "source_registration"
    assert (await _read(fixture, replace(query, plan_search="PPO")))["total"] == 0
    assert (await _read(fixture, catalog.FHIRCatalogQuery(search="Example Carrier")))["total"] == 1


@pytest.mark.asyncio
async def test_registered_aliases_respect_source_and_network_exclusions(catalog_database):
    fixture = catalog_database
    await _network(fixture, 72, "Alias Network")
    await _source_plan(fixture, 72, "c" * 64, "source-alpha", "Preferred PPO")
    source_by_field = _registered_source("c" * 64, "source-alpha", "Example Carrier")
    source_by_field["source_companies"].append(
        {
            **source_by_field["source_companies"][0],
            "source_id": "source-alpha-alias",
            "display_name": "Registered Brand",
        }
    )
    fixture.snapshot["source_vector_json"] = [source_by_field]
    query = catalog.FHIRCatalogQuery(company_search="Registered Brand")
    unscoped = await _read(fixture, query)
    assert [company["source_id"] for company in unscoped["items"][0]["source_companies"]] == [
        "source-alpha",
        "source-alpha-alias",
    ]
    selected = RegistryNetworkSourceCoordinates(
        "fhir",
        "source-alpha",
        "sample_source",
        "dataset-source-alpha",
        "registry-fhir-catalog-v1",
        "dataset-source-alpha",
    )
    assert (await _read(fixture, replace(query, source=selected)))["total"] == 0
    scoped = await _read(fixture, replace(query, company_search="Example Carrier", source=selected))
    assert [company["source_id"] for company in scoped["items"][0]["source_companies"]] == ["source-alpha"]
    async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
        denied = await catalog.read_fhir_catalog(
            fixture.connection, query, excluded_network_ids=(72,), control_schema="sample_control"
        )
    assert denied["total"] == 0 and not denied["items"]


@pytest.mark.asyncio
async def test_source_company_order_uses_raw_identifiers(catalog_database):
    fixture = catalog_database
    await _network(fixture, 73, "Mixed Alias Network")
    await _source_plan(fixture, 73, "c" * 64, "Z", "Preferred PPO")
    await _source_plan(fixture, 73, "d" * 64, "a", "Preferred PPO")
    fixture.snapshot["source_vector_json"] = [
        _registered_source("c" * 64, "Z", "Upper Registered Carrier"),
        _registered_source("d" * 64, "a", "Lower Registered Carrier"),
    ]
    page = await _read(fixture, catalog.FHIRCatalogQuery(company_search="Registered Carrier"))
    assert page["total"] == 1
    assert [company["source_id"] for company in page["items"][0]["source_companies"]] == ["Z", "a"]


_COMPANY_COPY_COLUMNS = {
    "network": (
        "metadata_generation",
        "network_id",
        "display_name",
        "aliases",
        "archived",
        "revision",
        "benefit_codes",
        "search_name",
    ),
    "binding": ("metadata_generation", "network_id", "binding_id", "source_id", "document_json"),
    "relationship": (
        "metadata_generation",
        "relationship_id",
        "network_id",
        "source_id",
        "source_generation",
        "binding_id",
        "company_id",
        "group_id",
        "company_search",
        "plan_search",
        "document_json",
    ),
}


def _company_copy_rows(index, source_count):
    source_index = index % source_count
    generation, source_id = f"{source_index + 1:064x}", f"source-{source_index:02}"
    network_id, organization = 10000 + index, f"network-{index}"
    name = f"Network {index:04}"
    binding = catalog_binding_document()
    binding.update(
        binding_id=str(uuid4()),
        source_id=source_id,
        source_key=organization,
        source_scope={"organization_id": organization, "source_generation": generation},
        evidence_id=f"{generation}:Organization/{organization}",
    )
    edge = relationship_document()
    edge.update(
        relationship_id=f"{index + 1:064x}",
        source_id=source_id,
        company=None,
        group=None,
        organization_reference=None,
        resolution_status="unresolved",
        resolution_reason="company_reference_missing",
    )
    edge["plan"]["display_name"] = "Preferred PPO" if index % 2 == 0 else "Regional HMO"
    return {
        "network": (GENERATION, network_id, name, "[]", False, 1, None, name.lower()),
        "binding": (GENERATION, network_id, UUID(binding["binding_id"]), source_id, json.dumps(binding)),
        "relationship": (
            GENERATION,
            edge["relationship_id"],
            network_id,
            source_id,
            generation,
            UUID(binding["binding_id"]),
            None,
            None,
            "",
            edge["plan"]["display_name"].lower(),
            json.dumps(edge),
        ),
    }


async def _copy_company_population(fixture, source_count, network_count):
    copy_rows_by_table = {kind: [] for kind in _COMPANY_COPY_COLUMNS}
    for index in range(network_count):
        for kind, copy_row in _company_copy_rows(index, source_count).items():
            copy_rows_by_table[kind].append(copy_row)
    for kind, copy_rows in copy_rows_by_table.items():
        await fixture.connection.copy_records_to_table(
            "registry_fhir_catalog_" + kind,
            schema_name=fixture.metadata,
            columns=_COMPANY_COPY_COLUMNS[kind],
            records=copy_rows,
        )


async def _all_company_pages(fixture, monkeypatch):
    statements, original = [], asyncpg.Connection.fetchrow

    async def counted_read(connection, statement, *args, **kwargs):
        if " AS rows_json" in statement:
            statements.append(statement)
        return await original(connection, statement, *args, **kwargs)

    monkeypatch.setattr(asyncpg.Connection, "fetchrow", counted_read)
    page = await _read(fixture, catalog.FHIRCatalogQuery(limit=100))
    network_documents = list(page["items"])
    while page["next_offset"] is not None:
        page = await _read(
            fixture,
            catalog.FHIRCatalogQuery(
                limit=100,
                offset=page["next_offset"],
                metadata_generation=GENERATION,
                continuation_scope_sha256=page["continuation_scope_sha256"],
            ),
        )
        network_documents.extend(page["items"])
    return network_documents, statements


@pytest.mark.asyncio
async def test_company_projection_covers_every_network_with_batched_reads(catalog_database, monkeypatch):
    fixture = catalog_database
    source_count, network_count = 31, 3001
    fixture.snapshot["source_vector_json"] = [
        _registered_source(
            f"{source_index + 1:064x}", f"source-{source_index:02}", f"Example Carrier {source_index:02}"
        )
        for source_index in range(source_count)
    ]
    await _copy_company_population(fixture, source_count, network_count)
    network_documents, statements = await _all_company_pages(fixture, monkeypatch)
    imported_networks = [network for network in network_documents if network["network_id"] >= 10000]
    assert len(imported_networks) == len({network["network_id"] for network in imported_networks}) == network_count
    for network in imported_networks:
        source_index = (network["network_id"] - 10000) % source_count
        assert network["source_companies"] == fixture.snapshot["source_vector_json"][source_index]["source_companies"]
        assert network["directory_available"] is False
    # Each page is read through the grouped, the plan summary and the roll-up statement.
    assert len(statements) == 3 * ((network_count + 3 + 99) // 100)
    filtered_page = await _read(fixture, catalog.FHIRCatalogQuery(company_search="Carrier 07", plan_search="PPO"))
    expected_count = sum(index % source_count == 7 and index % 2 == 0 for index in range(network_count))
    assert filtered_page["total"] == expected_count


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["empty", "no_location", "no_address", "matching", "late_match"])
async def test_directory_availability_preserves_page_and_filtered_census(catalog_database, case):
    fixture = catalog_database
    namespace = '"' + fixture.memberships + '"'
    query = catalog.FHIRCatalogQuery(limit=1)
    if case == "empty":
        query = replace(query, search="absent network")
    elif case == "no_location":
        await fixture.connection.execute(
            f"DELETE FROM {namespace}.provider_location_binding WHERE location_id='one'; "
            f"INSERT INTO {namespace}.provider_location_binding "
            "VALUES('npi','1234567890','two','other-office','npi','1234567890'); "
            f"INSERT INTO {namespace}.entity_address_unified VALUES('other-office','npi','1234567890')"
        )
    elif case == "no_address":
        await fixture.connection.execute(
            f"DELETE FROM {namespace}.entity_address_unified WHERE location_key='office'; "
            f"INSERT INTO {namespace}.entity_address_unified VALUES('other-office','npi','1234567890')"
        )
    elif case == "late_match":
        await fixture.connection.execute(
            f"DELETE FROM {namespace}.network_membership; "
            f"INSERT INTO {namespace}.network_membership "
            "SELECT 7,'npi',lpad(value::text,10,'0'),'unmatched' FROM generate_series(1,100) value; "
            f"INSERT INTO {namespace}.network_membership VALUES(7,'npi','1234567890','one')"
        )
    page = await _read(fixture, query)
    assert page["total"] == (0 if case == "empty" else 3)
    assert len(page["items"]) == (0 if case == "empty" else 1)
    if page["items"]:
        assert page["items"][0]["network_id"] == 7
        assert page["items"][0]["directory_available"] is (case in {"matching", "late_match"})
    if case != "empty":
        availability_by_network_id = {
            network_document["network_id"]: network_document["directory_available"]
            for network_document in (await _read(fixture, replace(query, limit=3)))["items"]
        }
        assert availability_by_network_id[8] is False and availability_by_network_id[9] is False
    filtered = await _read(fixture, catalog.FHIRCatalogQuery(limit=1, company_id=COMPANY))
    assert filtered["total"] == len(filtered["items"]) == 1
    hidden = await _read(
        fixture,
        catalog.FHIRCatalogQuery(limit=1, company_id=COMPANY),
        RegistryOrganizationVisibility((COMPANY,), ()),
    )
    assert hidden["total"] == 0 and not hidden["items"]


@pytest.mark.asyncio
async def test_combined_filters_share_relationship(catalog_database):
    fixture = catalog_database
    second = relationship_document()
    second["relationship_id"] = "1" * 64
    second["company"] = {"company_id": SECOND_COMPANY, "display_name": "Other Insurance"}
    second["plan"]["display_name"] = "Silver Plan"
    second["group"]["group_id"] = SECOND_GROUP
    second["source_id"] = "other-fhir"
    await _edge(fixture, 7, second)
    assert (await _read(fixture, catalog.FHIRCatalogQuery(company_id=COMPANY, plan_search="Silver")))["total"] == 0
    assert (await _read(fixture, catalog.FHIRCatalogQuery(company_id=COMPANY, group_id=SECOND_GROUP)))["total"] == 0
    matched = await _read(fixture, catalog.FHIRCatalogQuery(company_id=SECOND_COMPANY, plan_search="Silver"))
    assert matched["total"] == 1 and len(matched["items"]) == 1
    assert matched["items"][0]["matching_relationships"]["items"][0]["company"]["company_id"] == SECOND_COMPANY
    source = RegistryNetworkSourceCoordinates(
        "fhir", "sample-fhir", "sample_source", "capture-one", "registry-retained-normalized-fhir-v1", "edition-one"
    )
    assert (await _read(fixture, catalog.FHIRCatalogQuery(source=source, plan_search="Silver")))["total"] == 0


@pytest.mark.asyncio
async def test_partial_plan_and_company_labels_find_networks_on_visible_relationships(catalog_database):
    fixture = catalog_database
    plan = relationship_document()
    plan["relationship_id"] = "5" * 64
    plan["plan"]["display_name"] = "Example Personal Alliance PPO"
    plan["company"] = {"company_id": SECOND_COMPANY, "display_name": "Sample Health Insurance"}
    await _edge(fixture, 8, plan)
    other = relationship_document()
    other["relationship_id"] = "6" * 64
    other["plan"]["display_name"] = "Basic HMO"
    await _edge(fixture, 8, other)

    for fields in (
        {"plan_search": "Example PPO"},
        {"search": "Example PPO"},
        {"company_search": "Sample Insurance"},
        {"search": "Sample Insurance"},
        {"search": "Other Network"},
    ):
        page = await _read(fixture, catalog.FHIRCatalogQuery(**fields))
        assert [network["network_id"] for network in page["items"]] == [8]
    for fields in (
        {"company_search": "Example Insurance", "plan_search": "Example PPO"},
        {"company_search": "Example Insurance", "search": "Example PPO"},
        {"plan_search": "Basic HMO", "search": "Sample Insurance"},
    ):
        assert (await _read(fixture, catalog.FHIRCatalogQuery(**fields)))["total"] == 0
    policy = RegistryOrganizationVisibility((SECOND_COMPANY,), ())
    for search in ("Example PPO", "Sample Insurance"):
        assert (await _read(fixture, catalog.FHIRCatalogQuery(search=search), policy))["total"] == 0


@pytest.mark.asyncio
async def test_visibility_precedes_counts(catalog_database):
    fixture = catalog_database
    second = relationship_document()
    second["relationship_id"] = "2" * 64
    second["group"]["group_id"] = SECOND_GROUP
    second["group"]["display_name"] = "Other Parent"
    await _edge(fixture, 7, second, source_generation="f" * 64)
    await _plan_alias_observation(fixture, "e" * 64, ["First Edition"])
    await _plan_alias_observation(fixture, "f" * 64, ["Second Edition"])
    assert (await _read(fixture))["items"][0]["matching_relationships"]["total"] == 2
    policy = RegistryOrganizationVisibility((), tuple(sorted((GROUP, SECOND_GROUP))))
    hidden = await _read(fixture, policy=policy)
    relationships = hidden["items"][0]["matching_relationships"]
    assert relationships["total"] == 1 and relationships["items"][0]["group"] is None
    assert relationships["items"][0]["plan"]["aliases"] == ["Second Edition"]
    assert (await _read(fixture, catalog.FHIRCatalogQuery(group_id=GROUP), policy))["total"] == 0
    policy = RegistryOrganizationVisibility((COMPANY,), ())
    assert (await _read(fixture, catalog.FHIRCatalogQuery(plan_search="Gold"), policy))["total"] == 0
    assert (await _read(fixture, policy=policy))["items"][0]["matching_relationships"]["total"] == 0


@pytest.mark.asyncio
async def test_unattached_catalog_has_no_directory_dependency_and_keeps_visibility(catalog_database, monkeypatch):
    fixture = catalog_database
    fixture.snapshot.update(network_generation=None, manifest_sha256=None)
    pinner = AsyncMock(side_effect=AssertionError("an unattached catalog has no directory parent"))
    monkeypatch.setattr(catalog, "read_published_api_pin", pinner)
    await fixture.connection.execute(f'DROP SCHEMA "{fixture.memberships}" CASCADE')
    page = await _read(fixture)
    assert page["generation"] is None and page["approved_custom_revision"] is None
    assert page["total"] == 3 and all(network["directory_available"] is False for network in page["items"])
    assert page["metadata_generation"] == GENERATION and page["metadata_approved_revision"] == "6"
    matching = await _read(fixture, catalog.FHIRCatalogQuery(company_id=COMPANY, plan_search="Gold"))
    assert [network["network_id"] for network in matching["items"]] == [7]
    hidden = await _read(
        fixture,
        catalog.FHIRCatalogQuery(company_id=COMPANY, plan_search="Gold"),
        RegistryOrganizationVisibility((COMPANY,), ()),
    )
    assert hidden["total"] == 0
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await _read(fixture, catalog.FHIRCatalogQuery(generation_id=9))
    pinner.assert_not_awaited()


@pytest.mark.parametrize(
    "transaction", [None, {"isolation": "read_committed", "readonly": True}, {"isolation": "repeatable_read"}]
)
@pytest.mark.asyncio
@pytest.mark.parametrize("attached", [False, True])
async def test_read_refuses_unpinned_transactions(catalog_database, transaction, attached):
    fixture = catalog_database
    if not attached:
        fixture.snapshot.update(network_generation=None, manifest_sha256=None)
    if transaction is None:
        with pytest.raises(catalog.RegistryNetworkCatalogError, match="transaction_required"):
            await catalog.read_fhir_catalog(fixture.connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())
    else:
        async with fixture.connection.transaction(**transaction):
            with pytest.raises(catalog.RegistryNetworkCatalogError, match="transaction_required"):
                await catalog.read_fhir_catalog(fixture.connection, catalog.FHIRCatalogQuery(), excluded_network_ids=())
    catalog.read_published_api_pin.assert_not_awaited()


@pytest.mark.asyncio
async def test_unattached_continuations_pin_metadata_scope_and_fresh_visibility(catalog_database, monkeypatch):
    fixture = catalog_database
    fixture.snapshot.update(network_generation=None, manifest_sha256=None)
    pinner = AsyncMock(side_effect=AssertionError("directory pin is not part of metadata continuation"))
    monkeypatch.setattr(catalog, "read_published_api_pin", pinner)
    first = await _read(fixture, catalog.FHIRCatalogQuery(limit=1))
    query = catalog.FHIRCatalogQuery(
        limit=1,
        offset=first["next_offset"],
        metadata_generation=GENERATION,
        continuation_scope_sha256=first["continuation_scope_sha256"],
    )
    second = await _read(fixture, query)
    assert {network["network_id"] for network in first["items"]}.isdisjoint(
        network["network_id"] for network in second["items"]
    )
    end = await _read(fixture, replace(query, offset=2_147_483_647))
    assert end["total"] == first["total"] and end["items"] == () and end["next_offset"] is None
    for changed in (
        replace(query, continuation_scope_sha256="f" * 64),
        replace(query, plan_search="Gold"),
        replace(query, generation_id=9),
    ):
        with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
            await _read(fixture, changed)
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await _read(fixture, query, RegistryOrganizationVisibility((COMPANY,), ()))
    pinner.assert_not_awaited()


@pytest.mark.asyncio
async def test_unattached_read_pins_published_metadata_instead_of_current_directory_head(catalog_database, monkeypatch):
    fixture = catalog_database
    verifier, namespace = await _prepare_metadata_pin_fixture(fixture, monkeypatch)
    await fixture.connection.execute(
        f"UPDATE {namespace}.registry_fhir_catalog_snapshot "
        "SET network_generation=NULL,manifest_sha256=NULL,published_at=clock_timestamp()"
    )
    pinner = AsyncMock(side_effect=AssertionError("the current directory head is not a metadata attachment"))
    monkeypatch.setattr(catalog, "read_published_api_pin", pinner)
    monkeypatch.setattr(catalog, "_metadata_pin", fixture.original_metadata_pin)
    page = await _read(fixture, control_schema=fixture.metadata)
    assert page["metadata_generation"] == GENERATION and page["metadata_approved_revision"] == "6"
    assert page["generation"] is None and page["approved_custom_revision"] is None
    assert all(network["directory_available"] is False for network in page["items"])
    verifier.assert_awaited_once()
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await _read(fixture, catalog.FHIRCatalogQuery(generation_id=10), control_schema=fixture.metadata)
    pinner.assert_not_awaited()


@pytest.mark.asyncio
async def test_literal_alias_unicode_and_last_good(catalog_database):
    fixture = catalog_database
    document = relationship_document()
    document["relationship_id"] = "3" * 64
    await _edge(
        fixture, 8, document, plan_search="Česká 100%_Gold\\Plan", company_search="Example Insurance\nOld Insurer"
    )
    query = catalog.FHIRCatalogQuery(plan_search="100%_", company_search="OLD INSURER")
    page = await _read(fixture, query)
    assert [network["network_id"] for network in page["items"]] == [8]
    assert (await _read(fixture, catalog.FHIRCatalogQuery(plan_search="ČESKÁ")))["total"] == 1
    assert (await _read(fixture, catalog.FHIRCatalogQuery(search="100%_Gold\\Plan")))["total"] == 1
    assert (await _read(fixture, catalog.FHIRCatalogQuery(plan_search="100_ Gold\\Plan")))["total"] == 0
    await fixture.connection.execute(
        f'UPDATE "{fixture.metadata}".registry_fhir_catalog_binding '
        "SET document_json=jsonb_set(document_json,'{status}','\"last_good\"')"
    )
    retained = await _read(fixture, network_id=7)
    assert retained["items"][0]["directory_available"] is True
    assert retained["items"][0]["source_bindings"]["items"][0]["status"] == "last_good"
    assert (await _read(fixture))["total"] == 3


@pytest.mark.asyncio
async def test_nested_and_byte_continuations(catalog_database):
    fixture = catalog_database
    for ordinal in range(6):
        document = relationship_document()
        document["relationship_id"] = f"{ordinal + 16:064x}"
        document["plan"]["resource_id"] = "plan-" + str(ordinal)
        await _edge(fixture, 7, document)
    page = await _read(fixture, network_id=7)
    assert page["items"][0]["matching_relationships"]["total"] == 7
    assert page["items"][0]["matching_relationships"]["next_offset"] == 5
    query = catalog.FHIRCatalogQuery(
        limit=1,
        generation_id=9,
        metadata_generation=GENERATION,
        relationship_offset=5,
        continuation_scope_sha256=page["continuation_scope_sha256"],
    )
    continued = await _read(fixture, query, network_id=7)
    assert await _read(fixture, replace(query, generation_id=None), network_id=7) == continued
    assert len(continued["items"][0]["matching_relationships"]["items"]) == 2
    assert continued["items"][0]["matching_relationships"]["next_offset"] is None
    for ordinal in range(30):
        aliases = tuple(f"Alias-{index:03d}-" + "x" * 490 for index in range(100))
        await _network(fixture, ordinal + 100, f"Fanout {ordinal:03d}", aliases)
    page = await _read(fixture, catalog.FHIRCatalogQuery(limit=100))
    assert 0 < len(page["items"]) < page["total"] and page["next_offset"] == len(page["items"])
    assert len(json.dumps(page).encode()) <= MAX_CORE_BYTES
    query = catalog.FHIRCatalogQuery(
        limit=100,
        offset=page["next_offset"],
        generation_id=9,
        metadata_generation=GENERATION,
        continuation_scope_sha256=page["continuation_scope_sha256"],
    )
    continued = await _read(fixture, query)
    assert not {network["network_id"] for network in page["items"]} & {
        network["network_id"] for network in continued["items"]
    }


def _plan_names(document):
    names = []
    for entry in document:
        if isinstance(entry, dict):
            if "Index Name" in entry:
                names.append(entry["Index Name"])
            names.extend(_plan_names(entry.values()))
        elif isinstance(entry, list):
            names.extend(_plan_names(entry))
    return names


@pytest.mark.asyncio
async def test_representative_query_uses_trigram(catalog_database):
    fixture = catalog_database
    binding_id = await _source_binding(fixture, 8, "sample-fhir")
    await fixture.connection.execute(
        f"""INSERT INTO "{fixture.metadata}".registry_fhir_catalog_relationship
      (metadata_generation,relationship_id,network_id,source_id,company_id,group_id,company_search,plan_search,document_json,
        source_generation,binding_id)
      SELECT $1,encode(sha256(convert_to(ordinal::text,'UTF8')),'hex'),8,'sample-fhir',NULL,NULL,
        CASE WHEN ordinal=12346 THEN 'needle precise insurer' ELSE '' END,
        CASE WHEN ordinal=12345 THEN 'needle precise plan' ELSE 'ordinary plan '||ordinal END,$2::jsonb,$3,$4
      FROM generate_series(1,30000) ordinal""",
        GENERATION,
        json.dumps(relationship_document()),
        "e" * 64,
        binding_id,
    )
    await fixture.connection.execute(f'ANALYZE "{fixture.metadata}".registry_fhir_catalog_relationship')
    sql, address_parameters = catalog._catalog_page_statement({"schema_name": fixture.metadata}, fixture.manifest)
    for fields, index in (
        ({"plan_search": "needle plan"}, "registry_fhir_catalog_plan_trgm"),
        ({"search": "needle plan"}, "registry_fhir_catalog_plan_trgm"),
        ({"search": "needle insurer"}, "registry_fhir_catalog_company_trgm"),
    ):
        parameters = catalog._query_parameters(
            catalog.FHIRCatalogQuery(**fields), GENERATION, (), RegistryOrganizationVisibility(), None
        )
        explained = await fixture.connection.fetchval(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + sql,
            *parameters,
            "[]",
            *address_parameters,
        )
        names = _plan_names(json.loads(explained))
        assert index in names, (fields, names)


@pytest.mark.asyncio
async def test_source_filter_binds_exact_capture(catalog_database):
    fixture = catalog_database
    binding = binding_document()
    binding["binding_id"] = str(uuid4())
    binding["dataset_id"] = "capture-two"
    binding["edition_id"] = "edition-two"
    binding_id = await _binding(fixture, 7, binding)
    relationship = relationship_document()
    relationship["relationship_id"] = "4" * 64
    relationship["plan"]["display_name"] = "Silver Plan"
    await _edge(fixture, 7, relationship, binding_id=binding_id)
    coordinates = RegistryNetworkSourceCoordinates(
        "fhir", "sample-fhir", "sample_source", "capture-one", "registry-retained-normalized-fhir-v1", "edition-one"
    )
    assert (await _read(fixture, catalog.FHIRCatalogQuery(source=coordinates, plan_search="Silver")))["total"] == 0
    coordinates = replace(coordinates, dataset_id="capture-two", edition_id="edition-two")
    assert (await _read(fixture, catalog.FHIRCatalogQuery(source=coordinates, plan_search="Silver")))["total"] == 1


@pytest.mark.asyncio
async def test_detail_preserves_archived_filter(catalog_database):
    fixture = catalog_database
    await fixture.connection.execute(
        f'UPDATE "{fixture.metadata}".registry_fhir_catalog_network SET archived=true WHERE network_id=7'
    )
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="detail_denied"):
        await _read(fixture, network_id=7)
    archived = await _read(fixture, catalog.FHIRCatalogQuery(archived=True), network_id=7)
    assert archived["limit"] == 1 and archived["items"][0]["archived"] is True
    unrestricted = await _read(fixture, catalog.FHIRCatalogQuery(archived=None), network_id=7)
    assert unrestricted["items"][0]["network_id"] == 7


async def _prepare_metadata_pin_fixture(fixture, monkeypatch):
    """Install an unpublished descriptor and its snapshot verifier for pin-state assertions."""
    from process import registry_fhir_catalog_custody as custody

    verifier = AsyncMock()
    monkeypatch.setattr(custody, "validate_fhir_catalog_snapshot_record", verifier)
    namespace = '"' + fixture.metadata + '"'
    await fixture.connection.execute(f"""CREATE TABLE {namespace}.network_serving_control
      (id integer PRIMARY KEY,metadata_generation text,generation_id bigint);
      CREATE TABLE {namespace}.registry_fhir_catalog_snapshot(metadata_generation text,network_generation bigint,
        manifest_sha256 text,metadata_approved_revision bigint,schema_name text,custody_json jsonb,published_at timestamptz,
        membership_mapping_sha256 text,mapping_sha256 text,standing_grant_sha256 text,source_vector_json jsonb,
        projector_version text,accounting_json jsonb,as_of date);
      INSERT INTO {namespace}.network_serving_control VALUES(1,'{"a" * 64}',10)""")
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_snapshot "
        "(metadata_generation,network_generation,manifest_sha256,metadata_approved_revision,schema_name,custody_json,"
        "published_at,source_vector_json) "
        "VALUES($1,9,$2,6,$3,'{}'::jsonb,NULL,'[]'::jsonb)",
        GENERATION,
        "f" * 64,
        fixture.metadata,
    )
    return verifier, namespace


@pytest.mark.asyncio
async def test_unpublished_and_changed_pin_refuse(catalog_database, monkeypatch):
    """Reject unpublished or ineligible pins while retaining valid published metadata generations."""
    fixture = catalog_database
    verifier, namespace = await _prepare_metadata_pin_fixture(fixture, monkeypatch)
    query = catalog.FHIRCatalogQuery()
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await fixture.original_metadata_pin(fixture.connection, query, namespace)
    verifier.assert_not_awaited()
    await fixture.connection.execute(
        f"UPDATE {namespace}.registry_fhir_catalog_snapshot SET published_at=clock_timestamp()"
    )
    pinned = await fixture.original_metadata_pin(fixture.connection, query, namespace)
    assert pinned["metadata_generation"] == GENERATION
    verifier.assert_awaited_once()
    monkeypatch.setattr(catalog, "_metadata_pin", fixture.original_metadata_pin)
    pinner = AsyncMock(return_value=(fixture.manifest, None, None))
    monkeypatch.setattr(catalog, "read_published_api_pin", pinner)

    page = await _read(fixture, control_schema=fixture.metadata)
    assert page["generation"] == "9"
    pinner.assert_awaited_with(fixture.connection, 9, fixture.metadata)
    hidden = await _read(
        fixture,
        catalog.FHIRCatalogQuery(company_id=COMPANY),
        policy=RegistryOrganizationVisibility(excluded_company_ids=(COMPANY,)),
        control_schema=fixture.metadata,
    )
    assert hidden["total"] == 0
    query = catalog.FHIRCatalogQuery(generation_id=10)
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await fixture.original_metadata_pin(fixture.connection, query, namespace)
    await fixture.connection.execute(f"UPDATE {namespace}.network_serving_control SET metadata_generation=$1", "c" * 64)
    query = catalog.FHIRCatalogQuery(generation_id=9, metadata_generation=GENERATION)
    retained = await fixture.original_metadata_pin(fixture.connection, query, namespace)
    assert retained["metadata_generation"] == GENERATION
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_snapshot "
        "(metadata_generation,network_generation,manifest_sha256,metadata_approved_revision,schema_name,custody_json,"
        "published_at,source_vector_json) "
        "VALUES($1,10,$2,6,$3,'{}'::jsonb,clock_timestamp(),'[]'::jsonb)",
        "c" * 64,
        "e" * 64,
        fixture.metadata,
    )
    successor = SimpleNamespace(**{**vars(fixture.manifest), "generation_id": 10, "manifest_sha256": "e" * 64})

    async def pin(_connection, generation, _schema):
        if generation != 10:
            raise ValueError("retained parent is ineligible")
        return successor, None, None

    pinner.side_effect = pin
    assert (await _read(fixture, control_schema=fixture.metadata))["generation"] == "10"
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="unavailable"):
        await _read(fixture, query, control_schema=fixture.metadata)


@pytest.mark.asyncio
async def test_explicit_directory_generation_uses_its_retained_catalog(catalog_database, monkeypatch):
    fixture = catalog_database
    _verifier, namespace = await _prepare_metadata_pin_fixture(fixture, monkeypatch)
    await fixture.connection.execute(
        f"UPDATE {namespace}.registry_fhir_catalog_snapshot SET published_at=clock_timestamp();"
        f"CREATE TABLE {namespace}.network_serving_manifest(generation_id bigint PRIMARY KEY,source_generations jsonb)"
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.network_serving_manifest VALUES "
        "(10,jsonb_build_object('fhir_catalog',$1::text)),(11,jsonb_build_object('fhir_catalog',$2::text))",
        GENERATION,
        "b" * 64,
    )
    monkeypatch.setattr(catalog, "_metadata_pin", fixture.original_metadata_pin)
    original = await _read(fixture, control_schema=fixture.metadata)
    successor = SimpleNamespace(
        **vars(fixture.manifest)
        | {"generation_id": 10, "approved_custom_revision": 6, "source_generations": {"fhir_catalog": GENERATION}}
    )
    pin = AsyncMock(return_value=(successor, None, None))
    monkeypatch.setattr(catalog, "read_published_api_pin", pin)

    query = catalog.FHIRCatalogQuery(generation_id=10, metadata_generation=GENERATION)
    page = await _read(fixture, query, control_schema=fixture.metadata)
    assert page["metadata_generation"] == original["metadata_generation"] == GENERATION
    assert page["generation"] == "10" and original["generation"] == "9"
    assert page["items"] == original["items"]
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await _read(fixture, replace(query, generation_id=11), control_schema=fixture.metadata)
    # Every statement variant pins the same directory generation; generation 11 is refused before pinning.
    assert pin.await_args_list == [((fixture.connection, 10, fixture.metadata),)] * 3


@pytest.mark.asyncio
async def test_copied_catalog_preserves_named_api_reader(indexed_api_db, monkeypatch):
    await assert_copied_fhir_view(indexed_api_db, monkeypatch)


@pytest.mark.asyncio
async def test_summary_keeps_grouped_rows_for_merged_documents(catalog_database):
    """A duplicate inside one edge key stays summarized; shared, redacted and offset documents read grouped rows."""
    fixture = catalog_database
    await _edge(
        fixture,
        7,
        relationship_document() | {"relationship_id": "c" * 64},
        binding_id=UUID(binding_document()["binding_id"]),
    )
    for ordinal in range(7):
        document = relationship_document() | {"relationship_id": f"{ordinal + 16:064x}"}
        document["plan"] = document["plan"] | {"resource_id": f"plan-{ordinal}"}
        await _edge(fixture, 8, document)
    await _edge(fixture, 8, relationship_document() | {"relationship_id": "d" * 64})
    second_binding = await _binding(fixture, 8, binding_document() | {"binding_id": str(uuid4())})
    await _edge(fixture, 8, relationship_document() | {"relationship_id": "e" * 64}, binding_id=second_binding)
    listed = await _read(fixture, catalog.FHIRCatalogQuery(company_search="Example Insurance"))
    relationships_by_network = {network["network_id"]: network["matching_relationships"] for network in listed["items"]}
    first, shared = relationships_by_network[7], relationships_by_network[8]
    assert first["total"] == 1 and [entry["relationship_id"] for entry in first["items"]] == ["b" * 64]
    assert shared["total"] == 8 and shared["next_offset"] == 5
    summaries = await fixture.connection.fetch(
        f'SELECT network_id,relationship_count,shared_documents FROM "{fixture.metadata}".{NETWORK_COMPANY_TABLE} '
        "ORDER BY network_id,relationship_count"
    )
    assert [tuple(summary) for summary in summaries] == [(7, 1, False), (8, 1, True), (8, 8, True)]
    redacted = await _read(fixture, policy=RegistryOrganizationVisibility((), (GROUP,)))
    assert {network["network_id"]: network["matching_relationships"]["total"] for network in redacted["items"]} == {
        7: 1,
        8: 8,
        9: 0,
    }
    continued = await _read(
        fixture,
        catalog.FHIRCatalogQuery(
            limit=1,
            metadata_generation=GENERATION,
            relationship_offset=5,
            continuation_scope_sha256=(await _read(fixture, network_id=8))["continuation_scope_sha256"],
        ),
        network_id=8,
    )
    assert len(continued["items"][0]["matching_relationships"]["items"]) == 3


@pytest.mark.asyncio
async def test_summary_first_relationships_merge_across_keys(catalog_database):
    """The first summarized ids come from several keys, including later ids of a key that does not start first."""
    fixture = catalog_database
    for ordinal, key in enumerate("bacaaadefg"):
        document = relationship_document() | {"relationship_id": f"{ordinal + 16:064x}"}
        document["plan"] = document["plan"] | {"resource_id": f"plan-{ordinal}"}
        await _edge(fixture, 8, document, company_search="carrier " + key)
    listed = await _read(fixture, catalog.FHIRCatalogQuery(company_search="carrier"))
    relationships = {network["network_id"]: network["matching_relationships"] for network in listed["items"]}[8]
    assert relationships["total"] == 10 and relationships["next_offset"] == 5
    assert [entry["relationship_id"] for entry in relationships["items"]] == [f"{n + 16:064x}" for n in range(5)]


@pytest.mark.asyncio
async def test_summary_lookup_follows_the_stored_columns(catalog_database):
    """A summary built before plan_search joined its key serves company reads; plan filters and search stay grouped."""
    fixture = catalog_database
    namespace = '"' + fixture.metadata + '"'

    async def lookup():
        catalog._NETWORK_COMPANY_SCHEMAS.clear()
        return await catalog._network_summary(fixture.connection, fixture.metadata)

    async def read(query):
        async with fixture.connection.transaction(isolation="repeatable_read", readonly=True):
            return await catalog.read_fhir_catalog(
                fixture.connection, query, excluded_network_ids=(), control_schema="sample_control"
            )

    assert await lookup() == ""
    queries = (
        catalog.FHIRCatalogQuery(company_search="Example Insurance"),
        catalog.FHIRCatalogQuery(plan_search="Gold"),
        catalog.FHIRCatalogQuery(search="Gold"),
    )
    grouped_pages = [await read(query) for query in queries]
    await _summarize(fixture)
    assert await lookup() == "rollup"
    assert [await read(query) for query in queries] == grouped_pages
    await fixture.connection.execute(f"DROP TABLE {namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}")
    assert await lookup() == "plan"
    await fixture.connection.execute(f"ALTER TABLE {namespace}.{NETWORK_COMPANY_TABLE} DROP COLUMN plan_search")
    assert await lookup() == "company"
    assert [await read(query) for query in queries] == grouped_pages
    assert grouped_pages[1]["total"] > 0 and grouped_pages[2]["total"] > 0


@pytest.mark.asyncio
async def test_rollup_merges_the_plan_variants_of_one_key(catalog_database):
    """Totals add up and the first ids merge across plan variants, so plan-free reads match the per-edge read."""
    fixture = catalog_database
    for ordinal, plan in enumerate("bacaaadefg"):
        document = relationship_document() | {"relationship_id": f"{ordinal + 16:064x}"}
        document["plan"] = document["plan"] | {"resource_id": f"plan-{ordinal}", "display_name": "Plan " + plan}
        await _edge(fixture, 8, document, company_search="carrier rollup")
    listed = await _read(fixture, catalog.FHIRCatalogQuery(company_search="carrier rollup"))
    relationships = {network["network_id"]: network["matching_relationships"] for network in listed["items"]}[8]
    assert relationships["total"] == 10 and relationships["next_offset"] == 5
    assert [entry["relationship_id"] for entry in relationships["items"]] == [f"{n + 16:064x}" for n in range(5)]
    rollup_rows = await fixture.connection.fetch(
        f'SELECT relationship_count FROM "{fixture.metadata}".{NETWORK_COMPANY_ROLLUP_TABLE} '
        "WHERE network_id=8 AND company_search='carrier rollup'"
    )
    assert [row["relationship_count"] for row in rollup_rows] == [10]


@pytest.mark.asyncio
async def test_summary_hash_prefilter_handles_numeric_equivalence_manual_sharing_and_empty(catalog_database):
    """Hash-prefiltered summary preserves JSONB numeric equality, manual-sourced sharing, and empty catalogs."""
    fixture = catalog_database
    binding_id = UUID(binding_document()["binding_id"])
    namespace = '"' + fixture.metadata + '"'
    # Valid manual edge sharing the seeded sourced document must mark both keys shared_documents=True.
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_relationship "
        "(metadata_generation,relationship_id,network_id,source_id,source_generation,binding_id,company_id,"
        "group_id,company_search,plan_search,document_json) "
        f"SELECT metadata_generation,$1,network_id,'registry-manual',source_generation,NULL,company_id,"
        "group_id,company_search,plan_search,(document_json - 'relationship_id') || jsonb_build_object('relationship_id',$1::text) "
        f"FROM {namespace}.registry_fhir_catalog_relationship WHERE network_id=7 ORDER BY relationship_id LIMIT 1",
        "3" * 64,
    )
    await _read(fixture, network_id=7)
    # Same-key duplicate with JSONB 1 vs 1.0 must collapse to 1 row keeping the minimum relationship_id.
    await _edge(
        fixture, 7, relationship_document() | {"relationship_id": "1" * 64, "tier_rank": 1}, binding_id=binding_id
    )
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_fhir_catalog_relationship "
        "(metadata_generation,relationship_id,network_id,source_id,source_generation,binding_id,company_id,"
        "group_id,company_search,plan_search,document_json) "
        f"SELECT metadata_generation,$1,network_id,source_id,source_generation,binding_id,company_id,"
        "group_id,company_search,plan_search,(document_json - 'relationship_id' - 'tier_rank') "
        "|| jsonb_build_object('relationship_id',$1::text) || '{\"tier_rank\":1.0}'::jsonb "
        f"FROM {namespace}.registry_fhir_catalog_relationship WHERE relationship_id=$2",
        "2" * 64,
        "1" * 64,
    )
    await _summarize(fixture)
    summary_rows = await fixture.connection.fetch(
        f"SELECT source_id,relationship_count,shared_documents,first_relationship_ids "
        f"FROM {namespace}.{NETWORK_COMPANY_TABLE} WHERE network_id=7 ORDER BY source_id"
    )
    assert [
        (summary["source_id"], summary["relationship_count"], summary["shared_documents"]) for summary in summary_rows
    ] == [
        ("registry-manual", 1, True),
        ("sample-fhir", 2, True),
    ]
    assert (
        "1" * 64 in summary_rows[1]["first_relationship_ids"]
        and "2" * 64 not in summary_rows[1]["first_relationship_ids"]
    )
    # Empty relationship table must produce empty summary and rollup cleanly without CHECK violations.
    await fixture.connection.execute(f"DELETE FROM {namespace}.registry_fhir_catalog_relationship")
    await _summarize(fixture)
    assert await fixture.connection.fetchval(f"SELECT count(*) FROM {namespace}.{NETWORK_COMPANY_TABLE}") == 0
    assert await fixture.connection.fetchval(f"SELECT count(*) FROM {namespace}.{NETWORK_COMPANY_ROLLUP_TABLE}") == 0


@pytest.mark.asyncio
async def test_standalone_metadata_snapshot_serves_against_native_manifest_pin(catalog_database, monkeypatch):
    """A standalone published catalog serves over a native-paired manifest, while imported snapshots do not."""
    fixture = catalog_database
    _verifier, namespace = await _prepare_metadata_pin_fixture(fixture, monkeypatch)
    await fixture.connection.execute(
        f"UPDATE {namespace}.registry_fhir_catalog_snapshot "
        "SET published_at=clock_timestamp(),accounting_json='{}'::jsonb"
    )
    monkeypatch.setattr(catalog, "_metadata_pin", fixture.original_metadata_pin)
    native_manifest = SimpleNamespace(**vars(fixture.manifest) | {"source_generations": {"fhir_catalog": "b" * 64}})
    monkeypatch.setattr(catalog, "read_published_api_pin", AsyncMock(return_value=(native_manifest, None, None)))

    page = await _read(fixture, control_schema=fixture.metadata)
    assert page["generation"] == "9"
    assert page["metadata_generation"] == GENERATION

    await fixture.connection.execute(
        f"UPDATE {namespace}.registry_fhir_catalog_snapshot "
        "SET accounting_json=jsonb_build_object('imported_source_inventory',jsonb_build_object('token',$1::text))",
        "c" * 64,
    )
    with pytest.raises(catalog.RegistryNetworkCatalogError, match="source_changed"):
        await _read(fixture, control_schema=fixture.metadata)
