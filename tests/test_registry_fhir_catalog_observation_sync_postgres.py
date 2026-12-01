# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Imported observations cross genuine Reader, Loader, Sealer and publication gates."""

import json
from contextlib import asynccontextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import asyncpg
import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from db.models.registry_publication_request import RegistryPublicationRequest
from process import registry_fhir_catalog_sync as sync
from process.registry_fhir_catalog_custody import FHIRCatalogTarget
from process.registry_fhir_catalog_grant import (
    FHIRCatalogStandingGrant,
    build_fhir_catalog_publication_runtime,
)
from process.registry_fhir_catalog_observation import CATALOG_OBSERVATION_CONTRACT
from process.registry_fhir_catalog_publication import (
    OPERATION,
    complete_queued_fhir_catalog_publication,
    enqueue_fhir_catalog_publication,
)
from process.registry_fhir_catalog_read import FHIRCatalogQuery, read_fhir_catalog
from process.registry_fhir_catalog_reference_rollup import fhir_catalog_reference_workspace
from process.registry_fhir_catalog_registry_reader import (
    fhir_catalog_registry_connection,
    fhir_catalog_registry_reads,
)
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation, iter_fhir_catalog_sources
from process.registry_fhir_catalog_store import (
    admit_catalog_preparation,
    catalog_snapshot_preparation,
    copy_fhir_catalog_snapshot,
    create_fhir_catalog_indexes,
)
from process.registry_fhir_catalog_sync import (
    prepare_fhir_catalog_snapshot,
    project_fhir_catalog_source,
    project_manual_fhir_catalog,
    stage_fhir_catalog_source,
)
from process.registry_fhir_catalog_validation import metadata_generation
from process.registry_publication_queue import claim_registry_publication_request
from tests.test_registry_fhir_catalog_custody_postgres import freeze_metadata, metadata_preparation_roles
from tests.test_registry_fhir_catalog_custody_postgres import metadata_custody as metadata_custody
from tests.test_registry_fhir_catalog_enrichment import COMPANY, GROUP
from tests.test_registry_fhir_catalog_observed_source_postgres import (
    _add_second_scope_entry,
    refresh_published_profile,
)
from tests.test_registry_fhir_catalog_observed_source_postgres import observed_source_db as observed_source_db
from tests.test_registry_fhir_catalog_sync_postgres import _new_catalog_target, _registry, _snapshot

pytestmark = pytest.mark.asyncio


async def _source_facts(source_fixture, *, edition="dataset-one", retain_old=True):
    networks = ("network-new", "network-old") if retain_old else ("network-new",)
    resources = [
        ("Organization", "insurer", {"name": "Example Insurance", "part_of_ref": "Organization/parent"}),
        ("Organization", "parent", {"name": "Example Parent"}),
    ]
    for identifier in networks:
        resources.extend(
            [
                ("Organization", identifier, {"name": "Imported " + identifier, "type_codes": ["ntwk"]}),
                (
                    "InsurancePlan",
                    "plan-" + identifier,
                    {
                        "name": "Gold " + identifier,
                        "owned_by_ref": "Organization/insurer",
                        "administered_by_ref": "Organization/insurer",
                        "network_refs": ["Organization/" + identifier],
                    },
                ),
            ]
        )
    resources.extend(
        [
            ("OrganizationAffiliation", "affiliation", {"network_refs": ["Organization/network-new"]}),
            ("PractitionerRole", "role", {"network_refs": ["Organization/network-new"]}),
        ]
    )
    await source_fixture.admin.execute(
        f'DELETE FROM "{source_fixture.schema}".provider_directory_dataset_resource WHERE dataset_id=$1', edition
    )
    await source_fixture.admin.copy_records_to_table(
        "provider_directory_dataset_resource",
        schema_name=source_fixture.schema,
        records=[(edition, kind, identity, "d" * 64, json.dumps(fields)) for kind, identity, fields in resources],
    )


async def _control_tables(fixture):
    control = '"' + fixture.control_schema + '"'
    await fixture.connection.execute(f"""CREATE TABLE {control}.registry_revision_control(id integer PRIMARY KEY,approved_revision bigint);
      INSERT INTO {control}.registry_revision_control VALUES(1,6);
      INSERT INTO {control}.network_serving_control VALUES(1,NULL,NULL)""")
    queue = RegistryPublicationRequest.__table__.to_metadata(MetaData(), schema=fixture.control_schema)
    await fixture.connection.execute(str(CreateTable(queue).compile(dialect=postgresql.dialect())))
    database = await fixture.connection.fetchval("SELECT quote_ident(current_database())")
    await fixture.connection.execute(f'GRANT CREATE ON DATABASE {database} TO "{fixture.roles["loader"]}"')
    for kind in ("loader", "reader", "publisher"):
        role = fixture.roles[kind]
        await fixture.connection.execute(f'GRANT USAGE ON SCHEMA {control} TO "{role}"')
        await fixture.connection.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA {control} TO "{role}"')
    await fixture.connection.execute(
        f'GRANT INSERT(allocation_key) ON {control}.network_registry_identity TO "{fixture.roles["loader"]}"'
    )
    await fixture.connection.execute(f'GRANT USAGE ON ALL SEQUENCES IN SCHEMA {control} TO "{fixture.roles["loader"]}"')
    await fixture.connection.execute(f'GRANT INSERT ON {control}.network_registry_alias TO "{fixture.roles["loader"]}"')
    await fixture.connection.execute(
        f'GRANT INSERT ON {control}.registry_fhir_catalog_snapshot TO "{fixture.roles["publisher"]}"'
    )


@pytest.fixture
async def observation_case(metadata_custody, observed_source_db):
    fixture, source_fixture = metadata_custody, observed_source_db
    await _registry(fixture)
    await _control_tables(fixture)
    await source_fixture.admin.execute(f'''ALTER TABLE "{source_fixture.header_schema}".provider_directory_endpoint_dataset
      ADD COLUMN content_proof_resource_types text[],ADD COLUMN publication_metadata_summary_json jsonb,
      ADD COLUMN completion_proof_required_version integer,ADD COLUMN completion_proof_json jsonb,
      ADD COLUMN completion_proof_sha256 text''')
    if source_fixture.layout != "SCOPED":
        await source_fixture.admin.execute(
            f'CREATE TABLE "{source_fixture.schema}".provider_directory_insurance_network_source_binding('
            f"source_id text,resource_id text,network_id uuid);"
            f'GRANT SELECT ON "{source_fixture.schema}".provider_directory_insurance_network_source_binding '
            f'TO "{source_fixture.roles_by_kind["reader"]}"'
        )
    await _source_facts(source_fixture)
    if source_fixture.layout == "SCOPED":
        await source_fixture.admin.execute(
            f'UPDATE "{source_fixture.schema}".provider_directory_insurance_network_source_binding '
            f"SET resource_id='network-old'"
        )
        await refresh_published_profile(source_fixture)
    grant = FHIRCatalogStandingGrant(
        "observed-metadata",
        1,
        fixture.control_schema,
        (source_fixture.profile,),
        (("alias-a", "insurer", COMPANY),),
        observation_contract=CATALOG_OBSERVATION_CONTRACT,
    )

    @asynccontextmanager
    async def source_reader():
        reader = await source_fixture.connect()
        try:
            yield reader
        finally:
            await reader.close()

    config = SimpleNamespace(
        grant=grant,
        loader_role=fixture.roles["loader"],
        reader_roles=tuple(sorted((fixture.roles["reader"], fixture.roles["loader"]))),
        consumer=SimpleNamespace(physical_owner_role=fixture.roles["owner"]),
        preparation_roles=metadata_preparation_roles(fixture),
    )
    return SimpleNamespace(
        fixture=fixture,
        source=source_fixture,
        grant=grant,
        config=config,
        source_pool=SimpleNamespace(acquire=source_reader),
        sealer_pool=fixture.sealer_pool,
    )


async def _prepare(case):
    prepared = await prepare_fhir_catalog_snapshot(case.config, case.fixture.loader, case.source_pool, case.sealer_pool)
    snapshot, previous, accounting = prepared
    if snapshot is not None and snapshot["schema_name"] not in case.fixture.schemas:
        case.fixture.schemas.append(snapshot["schema_name"])
    if snapshot is not None and accounting.get("preparation_state") == "handed_off":
        target = FHIRCatalogTarget(**catalog_snapshot_preparation(snapshot)["target"])
        await _freeze(case, target, snapshot)
        accounting["preparation_state"] = "validated"
    return prepared


async def _publish(case, snapshot, previous=None):
    connection, control = case.fixture.connection, case.fixture.control_schema
    runtime = replace(
        build_fhir_catalog_publication_runtime(case.grant, None), preparation_roles=case.config.preparation_roles
    )
    command_by_field = {
        "operation": OPERATION,
        "metadata_generation": snapshot["metadata_generation"],
        "expected_metadata_generation": previous["metadata_generation"] if previous else None,
        "expected_serving_generation": None,
        "expected_approved_revision": 6,
        "standing_grant_sha256": case.grant.sha256,
    }
    async with fhir_catalog_registry_reads(connection), connection.transaction():
        request = await enqueue_fhir_catalog_publication(
            connection, command_by_field, authorize_metadata=runtime.authorize_metadata, control_schema=control
        )
        claimed = await claim_registry_publication_request(
            connection, operation_family="publication", allow_metadata=True, control_schema=control
        )
        await fhir_catalog_registry_connection(connection)
    assert str(claimed["request_id"]) == request["request_id"]
    publication_result = await complete_queued_fhir_catalog_publication(
        connection,
        UUID(request["request_id"]),
        claimed["lease_id"],
        authorize_metadata=runtime.authorize_metadata,
        verify_sources=runtime.verify_sources,
        source_fence=runtime.source_fence,
        control_schema=control,
        preparation_roles=case.config.preparation_roles,
    )
    assert publication_result["canonical_entities_deleted"] == publication_result["canonical_entities_archived"] == 0
    return publication_result


async def _query(case):
    async with case.fixture.reader.transaction(isolation="repeatable_read", readonly=True):
        return await read_fhir_catalog(
            case.fixture.reader,
            FHIRCatalogQuery(limit=50),
            excluded_network_ids=(),
            control_schema=case.fixture.control_schema,
        )


def _manual_facts(page):
    return [
        (item["network_id"], relationship["relationship_id"], relationship["company"], relationship["group"])
        for item in page["items"]
        for relationship in item["matching_relationships"]["items"]
        if relationship["source_id"] == "registry-manual"
    ]


@pytest.mark.parametrize("observed_source_db", [("HASH", 2), ("HASH", 3), ("HASH", None)], indirect=True)
async def test_historical_observations_discover_seal_publish_query_and_replay(observation_case):
    case = observation_case
    snapshot, previous, accounting = await _prepare(case)
    assert previous is None and accounting["accepted_sources"] == 1 and accounting["unavailable_sources"] == 0
    await _publish(case, snapshot)
    page = await _query(case)
    assert page["generation"] is None and page["metadata_generation"] == snapshot["metadata_generation"]
    assert page["total"] == 2
    reviewed = next(item for item in page["items"] if item["network_id"] == 7)
    assert reviewed["display_name"] == "Reviewed network name" and reviewed["archived"] is False
    relationships = [relationship for item in page["items"] for relationship in item["matching_relationships"]["items"]]
    assert any(row["source_id"] == "registry-manual" for row in relationships)
    assert any(
        row["source_id"] == "alias-a" and row["company"]["company_id"] == COMPANY and row["group"]["group_id"] == GROUP
        for row in relationships
        if row["company"] and row["group"]
    )
    assert (
        await case.fixture.loader.fetchval(
            f"SELECT document_json->>'part_of_ref' FROM \"{snapshot['schema_name']}\".registry_fhir_catalog_observation "
            "WHERE resource_type='Organization' AND resource_id='insurer'"
        )
        == "Organization/parent"
    )
    replay, retained, replay_accounting = await _prepare(case)
    assert replay is None and retained["metadata_generation"] == snapshot["metadata_generation"]
    assert replay_accounting["accepted_sources"] == 1


async def test_relationship_pages_keep_all_surviving_bindings_and_skip_unresolved_networks(
    observation_case, monkeypatch
):
    case = observation_case
    monkeypatch.setattr(sync, "EDGE_PAGE_BYTES", 6000)
    groups = []
    edge_organizations = sync._edge_organizations

    async def traced(connection, namespace, generation, edges):
        groups.append(len(edges))
        return await edge_organizations(connection, namespace, generation, edges)

    monkeypatch.setattr(sync, "_edge_organizations", traced)
    plans = [f"page-plan-{number:03}" for number in range(165)]
    await case.source.admin.copy_records_to_table(
        "provider_directory_dataset_resource",
        schema_name=case.source.schema,
        records=[
            (
                "dataset-one",
                "InsurancePlan",
                plan,
                "d" * 64,
                json.dumps(
                    {
                        "name": plan,
                        "owned_by_ref": "Organization/insurer",
                        "network_refs": ["Organization/network-new", "Organization/not-observed"],
                    }
                ),
            )
            for plan in plans
        ],
    )
    snapshot, previous, accounting = await _prepare(case)
    assert previous is None and accounting["accepted_sources"] == 1
    assert groups[0] == 100 and 0 < groups[-1] <= 100
    namespace = '"' + snapshot["schema_name"] + '"'
    assert await case.fixture.loader.fetchval(
        f"SELECT count(*) FROM {namespace}.registry_fhir_catalog_observation "
        "WHERE observation_kind='edge' AND document_json->>'network_resource_id'='not-observed'"
    ) == len(plans)
    surviving = await case.fixture.loader.fetch(
        f"SELECT DISTINCT r.document_json->'plan'->>'resource_id' AS plan,b.document_json->>'source_key' AS network "
        f"FROM {namespace}.registry_fhir_catalog_relationship r "
        f"JOIN {namespace}.registry_fhir_catalog_binding b USING(binding_id) "
        "WHERE r.document_json->'plan'->>'resource_id' LIKE 'page-plan-%' ORDER BY plan,network"
    )
    assert [(relationship["plan"], relationship["network"]) for relationship in surviving] == [
        (plan, "network-new") for plan in plans
    ]
    await _publish(case, snapshot)
    repeated, retained, _accounting = await _prepare(case)
    assert repeated is None and retained["metadata_generation"] == snapshot["metadata_generation"]


@pytest.mark.parametrize("observed_source_db", [("SCOPED", 2)], indirect=True)
async def test_named_source_pipeline_freezes_publishes_and_replays_without_directory_change(observation_case):
    """Use the real named login through loading, validation and exact metadata publication."""
    case = observation_case
    connection, control = case.fixture.connection, '"' + case.fixture.control_schema + '"'
    original_identity = await case.source.admin.fetchval(
        f'SELECT network_id FROM "{case.source.schema}".provider_directory_insurance_network_source_binding'
    )
    original_control = await connection.fetchrow(
        f"SELECT c.generation_id,r.approved_revision FROM {control}.network_serving_control c "
        f"CROSS JOIN {control}.registry_revision_control r WHERE c.id=1 AND r.id=1"
    )
    snapshot, previous, accounting = await _prepare(case)
    assert previous is None and accounting["accepted_sources"] == 1 and accounting["unavailable_sources"] == 0
    assert snapshot["network_generation"] is snapshot["manifest_sha256"] is None
    await _publish(case, snapshot)
    page = await _query(case)
    assert page["generation"] is None and page["metadata_generation"] == snapshot["metadata_generation"]
    assert any(
        network["network_id"] == 7 and network["display_name"] == "Reviewed network name" for network in page["items"]
    )
    assert (
        await connection.fetchrow(
            f"SELECT c.generation_id,r.approved_revision FROM {control}.network_serving_control c "
            f"CROSS JOIN {control}.registry_revision_control r WHERE c.id=1 AND r.id=1"
        )
        == original_control
    )
    assert (
        await case.source.admin.fetchval(
            f'SELECT network_id FROM "{case.source.schema}".provider_directory_insurance_network_source_binding'
        )
        == original_identity
    )
    replay, retained, replay_accounting = await _prepare(case)
    assert replay is None and retained["metadata_generation"] == snapshot["metadata_generation"]
    assert replay_accounting["accepted_sources"] == 1
    reader = await case.source.connect()
    with pytest.raises(asyncpg.InsufficientPrivilegeError):
        await reader.fetch(f'SELECT * FROM "{case.source.schema}".resources_detached')


@pytest.mark.parametrize("observed_source_db", [("SCOPED", 2)], indirect=True)
async def test_named_pipeline_validates_each_observed_endpoint_against_real_data(observation_case):
    """Prepare and replay both actual dataset relations without metadata proof caches."""
    case = observation_case
    await _add_second_scope_entry(case.source, published=True)
    snapshot, previous, accounting = await _prepare(case)
    assert snapshot is not None and previous is None and accounting["accepted_sources"] == 2
    assert len(snapshot["source_vector_json"]) == 2
    assert accounting["preparation_state"] == "validated"


async def _replace_source(case):
    source = case.source
    if source.layout == "SCOPED":
        await source.admin.execute(
            f'CREATE TABLE "{source.schema}".resources_two PARTITION OF "{source.schema}".provider_directory_dataset_resource '
            "FOR VALUES IN ('dataset-two')"
        )
    await source.admin.execute(
        f'UPDATE "{source.header_schema}".provider_directory_endpoint_dataset '
        "SET status='superseded',is_current=false WHERE dataset_id='dataset-one'"
    )
    await source.admin.execute(f'''INSERT INTO "{source.header_schema}".provider_directory_endpoint_dataset
      (dataset_id,endpoint_id,acquisition_root_run_id,dataset_hash,status,is_current,published_at,resource_count,
       previous_dataset_id,publication_metadata_json,publication_metadata_sha256,content_proof_admission_version,
       content_proof_admission_kind,content_proof_admission_sha256,candidate_storage_json)
      SELECT 'dataset-two',endpoint_id,'second-publication',repeat('e',64),'published',true,published_at,resource_count,
       'dataset-one',publication_metadata_json,publication_metadata_sha256,content_proof_admission_version,
       content_proof_admission_kind,content_proof_admission_sha256,
       jsonb_set(candidate_storage_json,'{{identity,dataset_id}}','"dataset-two"') FROM "{source.header_schema}".provider_directory_endpoint_dataset WHERE dataset_id='dataset-one'
      ''')
    await _source_facts(source, edition="dataset-two", retain_old=False)


async def _observation_dispositions(case):
    async with case.source_pool.acquire() as reader, reader.transaction(isolation="repeatable_read", readonly=True):
        return {
            fhir_catalog_source_generation(disposition.descriptor): disposition
            async for page in iter_fhir_catalog_sources(
                reader, case.source.profile, observation_contract=CATALOG_OBSERVATION_CONTRACT
            )
            for disposition in page
        }


async def test_unpublished_observation_reuse_requires_completed_compatible_validation(observation_case):
    case = observation_case
    pending, _, accounting = await prepare_fhir_catalog_snapshot(
        case.config, case.fixture.loader, case.source_pool, case.sealer_pool
    )
    assert accounting["preparation_state"] == "handed_off"
    case.fixture.schemas.append(pending["schema_name"])
    copy_target = await _new_catalog_target(case.fixture)
    source_by_generation = await _observation_dispositions(case)

    async def copy(snapshot):
        async with case.fixture.loader.transaction():
            return await sync.copy_pending_fhir_observations(
                case.fixture.loader,
                copy_target,
                snapshot,
                None,
                source_by_generation,
                case.sealer_pool.acquire(),
                loader_role=case.config.loader_role,
                control_schema=case.grant.control_schema,
            )

    assert not await copy(pending)
    await _freeze(case, FHIRCatalogTarget(**catalog_snapshot_preparation(pending)["target"]), pending)
    for change in (
        {"metadata_approved_revision": pending["metadata_approved_revision"] + 1},
        {"standing_grant_sha256": "0" * 64},
        {"projector_version": "fhir-catalog/v1"},
        {"source_vector_json": [{**pending["source_vector_json"][0], "extraction_transform": sync.PROJECTOR_VERSION}]},
    ):
        assert not await copy({**pending, **change})
    generation, disposition = next(iter(source_by_generation.items()))
    for descriptor in (None, {**disposition.descriptor, "source_uri": "https://example.test/other"}):
        source_by_generation[generation] = replace(disposition, descriptor=descriptor)
        assert not await copy(pending)
    source_by_generation[generation] = disposition
    observation = f'"{pending["schema_name"]}".registry_fhir_catalog_observation'
    loader = '"' + case.config.loader_role + '"'
    await case.fixture.connection.execute(f"REVOKE SELECT ON {observation} FROM {loader}")
    assert not await copy(pending)
    await case.fixture.connection.execute(f"GRANT SELECT ON {observation} TO {loader}")
    assert await copy(pending) == {generation: pending["metadata_generation"]}
    async with case.fixture.publisher.transaction():
        store, preparation, claim = await admit_catalog_preparation(
            case.fixture.publisher,
            pending,
            control_schema=case.grant.control_schema,
            roles=case.config.preparation_roles,
        )
        assert preparation["state"] == "validated"
        await store.request_cancel(str(preparation["preparation_id"]), preparation["admission_sha256"])
    assert not await copy(pending)
    async with case.fixture.publisher.transaction():
        assert (await store.abandon(claim, reason_sha256="c" * 64))["state"] == "abandoned"
    assert not await copy(pending)
    assert await case.fixture.connection.fetchval("SELECT to_regclass($1)", observation) is not None


@pytest.mark.parametrize("observed_source_db", [("SCOPED", 2)], indirect=True)
async def test_reuses_only_matching_unpublished_observations_after_one_edition_changes(observation_case, monkeypatch):
    case = observation_case
    serving, _, _ = await _prepare(case)
    await _publish(case, serving)
    await _add_second_scope_entry(case.source, published=True)
    pending, _, _ = await _prepare(case)
    await _replace_source(case)
    async with case.fixture.reader.transaction(isolation="repeatable_read", readonly=True):
        before = await _query(case)
        with monkeypatch.context() as patch:
            created = AsyncMock(wraps=sync.create_fhir_catalog_candidate)
            patch.setattr(sync, "create_fhir_catalog_candidate", created)
            patch.setattr(
                sync, "stage_fhir_catalog_source", AsyncMock(side_effect=RuntimeError("interrupted source replay"))
            )
            with pytest.raises(RuntimeError, match="interrupted source replay"):
                await _prepare(case)
        created.assert_awaited_once()
        failed_schema = created.await_args.args[1].schema_name
        assert await case.fixture.connection.fetchval("SELECT to_regnamespace($1)::text", failed_schema) is None
        successor, previous, accounting = await _prepare(case)
        assert previous["metadata_generation"] == before["metadata_generation"] == serving["metadata_generation"]
        extractions = [receipt["extraction"] for receipt in accounting["sources"]]
        assert [extraction for extraction in extractions if extraction.get("reused_observations")] == [
            {"reused_observations": True, "reused_metadata_generation": pending["metadata_generation"]}
        ]
        assert len(extractions) == 2 and any(extraction.get("source_rows", 0) > 0 for extraction in extractions)
        retained = next(
            entry["source_generation"] for entry in pending["source_vector_json"] if entry["source_id"] == "alias-c"
        )
        original = (
            f'SELECT * FROM "{pending["schema_name"]}".registry_fhir_catalog_observation WHERE source_generation=$1'
        )
        copied = (
            f'SELECT * FROM "{successor["schema_name"]}".registry_fhir_catalog_observation WHERE source_generation=$1'
        )
        assert not await case.fixture.connection.fetchval(
            f"SELECT EXISTS(({original} EXCEPT ALL {copied}) UNION ALL ({copied} EXCEPT ALL {original}))", retained
        )
        await _publish(case, successor, previous)
        assert await _query(case) == before
    assert (await _query(case))["metadata_generation"] == successor["metadata_generation"]
    repeated, head, _ = await _prepare(case)
    assert repeated is None and head["metadata_generation"] == successor["metadata_generation"]


async def test_sealed_point_in_time_publication_survives_reimport_and_disappearance(observation_case):
    case = observation_case
    first, _, _ = await _prepare(case)
    await _replace_source(case)
    await _publish(case, first)
    before = await _query(case)
    network_ids_by_name = {item["display_name"]: item["network_id"] for item in before["items"]}
    assert _manual_facts(before)
    second, previous, _ = await _prepare(case)
    assert second["metadata_generation"] != first["metadata_generation"]
    await _publish(case, second, previous)
    after = await _query(case)
    assert {item["display_name"]: item["network_id"] for item in after["items"]} == network_ids_by_name
    assert _manual_facts(after) == _manual_facts(before)
    assert all(item["archived"] is False for item in after["items"])
    await case.source.admin.execute(f'DELETE FROM "{case.source.catalog}".provider_directory_api_endpoint')
    third, prior, accounting = await _prepare(case)
    assert accounting["accepted_sources"] == 0 and accounting["unavailable_sources"] == 0
    await _publish(case, third, prior)
    disappeared = await _query(case)
    assert {item["display_name"]: item["network_id"] for item in disappeared["items"]} == network_ids_by_name
    assert _manual_facts(disappeared) == _manual_facts(before)
    assert all(not item["archived"] for item in disappeared["items"])


async def _project(case, target, source, snapshot, reader=None):
    options_by_name = {"loader_role": case.fixture.roles["loader"], "control_schema": case.fixture.control_schema}
    await project_manual_fhir_catalog(case.fixture.loader, target, snapshot, **options_by_name)
    await project_fhir_catalog_source(
        case.fixture.loader,
        target,
        source,
        snapshot,
        grant=case.grant,
        loader_role=case.fixture.roles["loader"],
        source_connection=reader,
    )


async def _unsealed(case):
    catalog_target = await _new_catalog_target(case.fixture)
    async with (
        case.source_pool.acquire() as reader,
        fhir_catalog_reference_workspace(reader) as workspace,
        reader.transaction(isolation="repeatable_read", readonly=True),
    ):
        await reader.execute("SET LOCAL search_path=pg_catalog,pg_temp,public")
        dispositions = [
            disposition
            async for page in iter_fhir_catalog_sources(
                reader, case.source.profile, observation_contract=CATALOG_OBSERVATION_CONTRACT
            )
            for disposition in page
        ]
        assert len(dispositions) == 1 and dispositions[0].status == "accepted"
        disposition = dispositions[0]
        generation = fhir_catalog_source_generation(disposition.descriptor)
        snapshot = await _snapshot(
            case.fixture,
            catalog_target,
            case.grant,
            [{"source_generation": generation, "source_id": "alias-a", "status": "current"}],
        )
        snapshot.update(network_generation=None, manifest_sha256=None)
        snapshot["metadata_generation"] = metadata_generation(snapshot)
        async with case.fixture.loader.transaction():
            await stage_fhir_catalog_source(
                reader,
                case.fixture.loader,
                catalog_target,
                disposition,
                loader_role=case.fixture.roles["loader"],
                control_schema=case.fixture.control_schema,
                reference_workspace=workspace,
            )
    return catalog_target, disposition, snapshot


async def _freeze(case, target, snapshot):
    """Use the existing administrator freeze and set-based candidate validation."""
    await freeze_metadata(case.fixture, target, snapshot, standing_grant=case.grant)
    return snapshot["custody_json"]


async def test_carried_catalog_cannot_drop_a_published_network(observation_case):
    case = observation_case
    first, _, _ = await _prepare(case)
    await _publish(case, first)
    protected_page = await _query(case)
    target = await _new_catalog_target(case.fixture)
    source_entries = [{**entry, "status": "last_good"} for entry in first["source_vector_json"]]
    snapshot = await _snapshot(case.fixture, target, case.grant, source_entries)
    snapshot.update(network_generation=None, manifest_sha256=None)
    snapshot["metadata_generation"] = metadata_generation(snapshot)
    async with case.fixture.loader.transaction():
        await copy_fhir_catalog_snapshot(
            case.fixture.loader,
            first,
            target,
            snapshot["metadata_generation"],
            loader_role=case.fixture.roles["loader"],
            control_schema=case.fixture.control_schema,
        )
        await _drop_network(case, target)
        await create_fhir_catalog_indexes(
            case.fixture.loader,
            target,
            loader_role=case.fixture.roles["loader"],
            control_schema=case.fixture.control_schema,
        )
    with pytest.raises(ValueError, match="observation_history_changed"):
        await _freeze(case, target, snapshot)
    assert await _query(case) == protected_page


async def _drop_network(case, copy_target):
    namespace = '"' + copy_target.schema_name + '"'
    network_id = await case.fixture.loader.fetchval(
        f"SELECT network_id FROM {namespace}.registry_fhir_catalog_network WHERE display_name='Imported network-new'"
    )
    assert network_id is not None
    for table in ("relationship", "binding", "network"):
        changed = await case.fixture.loader.execute(
            f"DELETE FROM {namespace}.registry_fhir_catalog_{table} WHERE network_id=$1", network_id
        )
        assert int(changed.rsplit(" ", 1)[1]) > 0


async def test_projection_replay_preserves_frozen_loader_rows(observation_case):
    case = observation_case
    copy_target, disposition, snapshot = await _unsealed(case)
    relation = '"' + copy_target.schema_name + '".registry_fhir_catalog_network'
    contents = f"SELECT jsonb_agg(to_jsonb(network) ORDER BY network_id)::text FROM {relation} network"
    async with case.fixture.loader.transaction():
        await _project(case, copy_target, disposition, snapshot)
        await create_fhir_catalog_indexes(
            case.fixture.loader,
            copy_target,
            loader_role=case.fixture.roles["loader"],
            control_schema=case.fixture.control_schema,
        )
        original = await case.fixture.loader.fetchval(contents)
    validated = await _freeze(case, copy_target, snapshot)
    assert validated["metadata_generation"] == snapshot["metadata_generation"]
    assert validated["tables"]["registry_fhir_catalog_network"]["rows"] == 2
    assert await case.fixture.loader.fetchval(contents) == original
    for statement in (
        f"INSERT INTO {relation} SELECT * FROM {relation}",
        f"UPDATE {relation} SET display_name=display_name",
        f"DELETE FROM {relation}",
        f"TRUNCATE {relation}",
    ):
        with pytest.raises(asyncpg.InsufficientPrivilegeError):
            await case.fixture.publisher.execute(statement)
    assert await case.fixture.loader.fetchval(contents) == original
