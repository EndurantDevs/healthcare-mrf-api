# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Connected metadata projection, sealing, replay and retained-row regression."""

import json
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from db.models.network_registry import NetworkRegistryAlias, NetworkRegistryIdentity
from process import registry_fhir_catalog_sync as sync
from process.registry_fhir_catalog_custody import FHIRCatalogTarget
from process.registry_fhir_catalog_extraction import extract_fhir_catalog_batch
from process.registry_fhir_catalog_fingerprints import approved_fhir_catalog_fingerprints
from process.registry_fhir_catalog_grant import FHIRCatalogStandingGrant
from process.registry_fhir_catalog_sources import (
    FHIRCatalogSourceDisposition,
    fhir_catalog_source_digest,
    fhir_catalog_source_generation,
    validate_fhir_catalog_source_descriptor,
)
from process.registry_fhir_catalog_store import (
    copy_fhir_catalog_snapshot,
    create_fhir_catalog_candidate,
    create_fhir_catalog_indexes,
)
from process.registry_fhir_catalog_sync import (
    project_fhir_catalog_source,
    project_manual_fhir_catalog,
    refresh_carried_fhir_catalog_relationships,
)
from process.registry_fhir_catalog_validation import canonical_json, metadata_generation
from process.registry_imported_catalog_preparation import select_preparation_fhir_sources
from process.registry_imported_source_inventory import _catalog_observations, preferred_fhir_editions
from tests.test_delta_dental_directory_normalization import delta_positive_descriptor as delta_positive_descriptor
from tests.test_registry_fhir_catalog_custody_postgres import (
    expected_snapshot,
    freeze_metadata,
)
from tests.test_registry_fhir_catalog_custody_postgres import (
    metadata_custody as metadata_custody,
)
from tests.test_registry_fhir_catalog_enrichment import COMPANY, GROUP, context, source_row
from tests.test_registry_fhir_catalog_grant import descriptor
from tests.test_registry_fhir_catalog_sources import read_profile

ACCEPTED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_binding_status_refresh_updates_only_changed_documents(metadata_custody):
    fixture = metadata_custody
    active, retained = "a" * 64, "b" * 64
    dispositions_by_generation = {
        active: SimpleNamespace(descriptor={"profile": "published_normalized"}),
        retained: SimpleNamespace(descriptor={"profile": "retained_normalized"}),
    }
    cases = (
        ({"source_scope": {}, "status": "current"}, "current"),
        ({"source_scope": {}, "evidence_id": retained + ":Organization/1", "status": "last_good"}, "last_good"),
        ({"source_scope": {}, "status": "last_good"}, "current"),
        ({"source_scope": {"insurance_plan_id": "plan"}, "status": "current"}, "last_good"),
        ({"source_scope": {}}, "current"),
        ({"source_scope": {}, "status": None}, "current"),
        ({"source_scope": {}, "status": False}, "current"),
        ({"status": "current"}, "last_good"),
        ({"source_scope": None, "status": "last_good"}, "current"),
    )
    documents = [{"evidence_id": active + ":Organization/1", **fields} for fields, _ in cases]
    relation = f'"{fixture.target.schema_name}".registry_fhir_catalog_binding'
    await fixture.connection.executemany(
        f"INSERT INTO {relation} (metadata_generation,network_id,binding_id,source_id,document_json) "
        "VALUES ($1,$2,$3,$4,$5::jsonb)",
        [("c" * 64, index, uuid4(), "example", json.dumps(doc)) for index, doc in enumerate(documents, 1)],
    )

    assert (
        await sync._update_binding_statuses(fixture.connection, fixture.target, dispositions_by_generation)
        == "UPDATE 7"
    )
    stored_documents = await fixture.connection.fetch(f"SELECT document_json FROM {relation} ORDER BY network_id")
    assert [json.loads(stored["document_json"]) for stored in stored_documents] == [
        {**document, "status": expected} for document, (_, expected) in zip(documents, cases, strict=True)
    ]
    assert (
        await sync._update_binding_statuses(fixture.connection, fixture.target, dispositions_by_generation)
        == "UPDATE 0"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("source_kind", ["delta", "generic", "invalid_delta_receipt"])
async def test_catalog_admits_incomplete_editions_only_with_verified_delta_observations(
    metadata_custody, delta_positive_descriptor, source_kind
):
    fixture = metadata_custody
    selected = delta_positive_descriptor
    if source_kind == "generic":
        selected = descriptor()
        selected["complete"] = False
        selected["admission"]["selected_resources"] = selected["admission"]["resource_types"] = ["Organization"]
        selected["admission"]["resource_counts"] = {"Organization": 1}
        assert validate_fhir_catalog_source_descriptor(selected) == selected
    elif source_kind == "invalid_delta_receipt":
        selected["accepted_receipt_sha256"] = "f" * 64

    generation = fhir_catalog_source_digest(selected)
    source_id = selected["coordinates"]["source_id"]
    schema = fixture.target.schema_name
    admission = selected["admission"]
    source_rows = 1 if source_kind == "generic" else admission["publication"]["claimed_resource_count"]
    await fixture.connection.execute(
        f'INSERT INTO "{schema}".registry_fhir_catalog_source '
        "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
        "VALUES($1,$2,$3::jsonb,'published_normalized',$4,0,now())",
        generation,
        source_id,
        json.dumps(selected),
        source_rows,
    )
    snapshot = expected_snapshot(fixture)
    snapshot["source_vector_json"] = [{"source_generation": generation, "source_id": source_id, "status": "current"}]
    snapshot["metadata_generation"] = metadata_generation(snapshot)
    if source_kind == "invalid_delta_receipt":
        with pytest.raises(ValueError, match="observation_invalid"):
            await freeze_metadata(fixture, snapshot=snapshot)
        return

    disposition = SimpleNamespace(descriptor=selected)
    preferred = preferred_fhir_editions([selected])
    inventory = SimpleNamespace(fhir_descriptors=preferred, carried_fhir_descriptors=())
    if source_kind == "generic":
        assert preferred == []
        assert await _catalog_observations(fixture.connection, schema) == ()
        assert select_preparation_fhir_sources(inventory, [disposition]) == []
        with pytest.raises(ValueError, match="source_invalid"):
            await freeze_metadata(fixture, snapshot=snapshot)
    else:
        assert await _catalog_observations(fixture.connection, schema) == (selected,)
        assert select_preparation_fhir_sources(inventory, [disposition]) == [disposition]
        sealed = await freeze_metadata(fixture, snapshot=snapshot)
        assert sealed["accounting_json"]["registry_fhir_catalog_source"]["rows"] == 1


async def _named_replacement_rows(fixture, *, is_typed):
    """Stage predecessor bindings from distinct logical scopes in one isolated candidate."""
    schema = "catalog_replacement_" + uuid4().hex
    fixture.schemas.append(schema)
    namespace = '"' + schema + '"'
    relation_by_kind = {
        kind: namespace + ".registry_fhir_catalog_" + kind for kind in ("binding", "relationship", "source")
    }
    await fixture.connection.execute(
        f"CREATE SCHEMA {namespace}; CREATE TABLE {relation_by_kind['source']} (source_generation text,descriptor_json jsonb);"
        f"CREATE TABLE {relation_by_kind['binding']} (binding_id uuid PRIMARY KEY,document_json jsonb);"
        f"CREATE TABLE {relation_by_kind['relationship']} (binding_id uuid)"
    )
    replacement_key = "UHCPlanTier/key" if is_typed else "network"
    source_specs = (
        ("named-old", "catalog-a", "endpoint", "edition-old", replacement_key),
        ("legacy-old", None, "endpoint", "catalog-a", replacement_key),
        ("other-endpoint", "catalog-a", "other", "edition-old", replacement_key),
        ("other-scope", "catalog-b", "endpoint", "edition-old", replacement_key),
        ("absent", "catalog-a", "endpoint", "edition-old", "not-replaced"),
        ("mismatched-key", "catalog-a", "endpoint", "edition-old", replacement_key),
    )
    binding_id_by_generation = {}
    for generation, catalog, endpoint, payload_schema, source_key in source_specs:
        previous_descriptor_by_field = {"endpoint_id": endpoint, "coordinates": {"dataset_schema": payload_schema}}
        if generation == "named-old":
            previous_descriptor_by_field["tables"] = {
                "header": {"schema": catalog, "name": "provider_directory_endpoint_dataset"},
                "resource": {"schema": payload_schema, "name": "provider_directory_dataset_resource"},
            }
        elif catalog is not None:
            previous_descriptor_by_field["catalog_schema"] = catalog
        binding_id = uuid4()
        binding_id_by_generation[generation] = binding_id
        binding_by_field = {
            "source_id": "previous-alias",
            "source_key": "different-key" if generation == "mismatched-key" else source_key,
            "dataset_schema": payload_schema,
            "evidence_id": generation + ":Organization/" + source_key,
            "source_scope": {"kind": "uhc_plan_tier_v1", "source_generation": generation},
        }
        await fixture.connection.execute(
            f"INSERT INTO {relation_by_kind['source']} VALUES($1,$2::jsonb)",
            generation,
            json.dumps(previous_descriptor_by_field),
        )
        await fixture.connection.execute(
            f"INSERT INTO {relation_by_kind['binding']} VALUES($1,$2::jsonb)", binding_id, json.dumps(binding_by_field)
        )
        await fixture.connection.execute(f"INSERT INTO {relation_by_kind['relationship']} VALUES($1)", binding_id)
    return schema, relation_by_kind, replacement_key, binding_id_by_generation


@pytest.mark.asyncio
# The seal no longer replays bindings independently; the pinned "independent" case now uses the shared writer.
@pytest.mark.parametrize("path", ["observed", "independent", "typed"])
async def test_named_successor_retires_bindings_across_payload_schemas(metadata_custody, path):
    from process.registry_fhir_plan_tier_catalog import replace_plan_tier_bindings

    fixture = metadata_custody
    schema, relation_by_kind, replacement_key, binding_id_by_generation = await _named_replacement_rows(
        fixture, is_typed=path == "typed"
    )
    successor_descriptor_by_field = {
        "endpoint_id": "endpoint",
        "tables": {
            "header": {"schema": "catalog-a", "name": "provider_directory_endpoint_dataset"},
            "resource": {"schema": "edition-new", "name": "provider_directory_dataset_resource"},
        },
        "coordinates": {"source_id": "new-alias", "dataset_schema": "edition-new"},
    }
    if path == "typed":
        await replace_plan_tier_bindings(
            fixture.connection, relation_by_kind, successor_descriptor_by_field, [replacement_key]
        )
    else:
        await sync._replace_observed_bindings(
            fixture.connection, '"' + schema + '"', successor_descriptor_by_field, [replacement_key]
        )
    retained_binding_ids = {
        binding_id_by_generation[name] for name in ("other-endpoint", "other-scope", "absent", "mismatched-key")
    }
    for kind in ("binding", "relationship"):
        binding_rows = await fixture.connection.fetch(f"SELECT binding_id FROM {relation_by_kind[kind]}")
        assert {binding_row["binding_id"] for binding_row in binding_rows} == retained_binding_ids
    assert await fixture.connection.fetchval(f"SELECT count(*) FROM {relation_by_kind['source']}") == len(
        binding_id_by_generation
    )
    assert successor_descriptor_by_field["coordinates"]["dataset_schema"] == "edition-new"


async def _registry(fixture):
    connection, namespace = fixture.connection, '"' + fixture.control_schema + '"'
    await connection.execute(f"DROP TABLE {namespace}.network_registry_identity")
    for model in (NetworkRegistryIdentity, NetworkRegistryAlias):
        table = model.__table__.to_metadata(MetaData(), schema=fixture.control_schema)
        await connection.execute(str(CreateTable(table).compile(dialect=postgresql.dialect())))
    await connection.execute(
        f"INSERT INTO {namespace}.network_registry_identity(network_id,allocation_key) "
        "OVERRIDING SYSTEM VALUE VALUES(7,$1)",
        uuid4(),
    )
    await connection.execute(
        f"INSERT INTO {namespace}.network_registry_alias "
        "(source_system,source_id,alias_type,alias_value,scope_key,network_id,evidence_id) "
        "VALUES('fhir','alias-a','fhir_organization','network-old','fhir-catalog/v1',7,'existing-evidence')"
    )
    await connection.execute(
        f"INSERT INTO {namespace}.network_registry_alias "
        "(source_system,source_id,alias_type,alias_value,scope_key,network_id,evidence_id) "
        "VALUES('fhir','alias-a','fhir_organization','network-shadow','fhir-catalog/v1',7,'existing-evidence')"
    )
    maps = context()
    approved_records = [
        ("company", company["company_id"], {**company, "archived": False}) for company in maps.approved_companies
    ]
    approved_records += [("group", group["group_id"], {**group, "archived": False}) for group in maps.approved_groups]
    approved_records.append(
        (
            "network",
            "7",
            {
                "network_id": 7,
                "display_name": "Reviewed network name",
                "aliases": [],
                "archived": False,
                "revision": 2,
            },
        )
    )
    approved_records.append(("company_links", COMPANY, {"company_id": COMPANY, "archived": False, "network_ids": [7]}))
    await connection.copy_records_to_table(
        "registry_approved_record",
        schema_name=fixture.control_schema,
        records=[
            (6, kind, key, document.get("revision", 1), 1, canonical_json(document))
            for kind, key, document in approved_records
        ],
        columns=("approved_revision", "record_kind", "record_key", "record_revision", "custom_revision", "record_json"),
    )
    await connection.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA {namespace} TO "{fixture.roles["publisher"]}"')
    return FHIRCatalogStandingGrant(
        "metadata-regression", 1, fixture.control_schema, (read_profile(),), (("alias-a", "insurer", COMPANY),)
    )


def _edition_descriptor(edition):
    """Preserve the admitted receipt contract while selecting one synthetic edition."""
    source = descriptor()
    source["coordinates"].update(dataset_id=edition, edition_id=edition)
    source["accepted_receipt_id"] = descriptor()["accepted_receipt_id"].rsplit(":", 1)[0] + ":" + edition
    return source


def _catalog_resource_rows(network_names, reference_only, part_of_by_id=None):
    """Build Organization and InsurancePlan resources for the staged-source fixture."""
    part_of_lookup = part_of_by_id or {}
    resource_rows = [source_row("Organization", "insurer", {"name": "Example Insurance"})]
    for resource_id, name in network_names.items():
        type_codes = [] if resource_id in reference_only else [{"code": "ntwk"}]
        org_by_field = {"name": name, "type_codes": type_codes}
        if resource_id in part_of_lookup:
            org_by_field["part_of_ref"] = part_of_lookup[resource_id]
        resource_rows.append(source_row("Organization", resource_id, org_by_field))
        resource_rows.append(
            source_row(
                "InsurancePlan",
                "plan-" + resource_id,
                {
                    "name": "Gold " + resource_id,
                    "owned_by_ref": "Organization/insurer",
                    "network_refs": ["Organization/" + resource_id],
                },
            )
        )
    return resource_rows


async def _staged_source(
    fixture, catalog_target, edition, network_names, *, source_descriptor=None, reference_only=(), part_of_by_id=None
):
    """Use extraction output; native Source admission is covered by its own fixture."""
    source_descriptor = source_descriptor or _edition_descriptor(edition)
    generation = fhir_catalog_source_generation(source_descriptor)
    resource_rows = _catalog_resource_rows(network_names, reference_only, part_of_by_id)
    extracted = extract_fhir_catalog_batch(resource_rows, profile="published_normalized")
    observations = [
        (generation, "Organization", observation.resource_id, "organization", 0, canonical_json(asdict(observation)))
        for observation in extracted.organizations
    ]
    observations += [
        (
            generation,
            observation.owner_resource_type,
            observation.owner_resource_id,
            "edge",
            0,
            canonical_json(asdict(observation)),
        )
        for observation in extracted.edges
    ]
    await fixture.connection.copy_records_to_table(
        "registry_fhir_catalog_observation",
        schema_name=catalog_target.schema_name,
        records=observations,
        columns=("source_generation", "resource_type", "resource_id", "observation_kind", "ordinal", "document_json"),
    )
    await fixture.connection.execute(
        f'INSERT INTO "{catalog_target.schema_name}".registry_fhir_catalog_source '
        "(source_generation,source_id,descriptor_json,profile,source_rows,observation_rows,accepted_at) "
        "VALUES($1,$2,$3::jsonb,'published_normalized',$4,$5,$6)",
        generation,
        source_descriptor["coordinates"]["source_id"],
        canonical_json(source_descriptor),
        len(resource_rows),
        len(observations),
        ACCEPTED_AT,
    )
    return FHIRCatalogSourceDisposition(
        source_descriptor["endpoint_id"],
        edition,
        tuple(source_descriptor["source_aliases"]),
        len(source_descriptor["source_aliases"]),
        "accepted",
        None,
        source_descriptor,
        ACCEPTED_AT,
    )


async def _snapshot(fixture, target, grant, vector, *, revision=6, as_of=None):
    snapshot = expected_snapshot(fixture, target)
    async with fixture.connection.transaction():
        maps = (
            await approved_fhir_catalog_fingerprints(
                fixture.connection,
                (revision,),
                control_schema=fixture.control_schema,
            )
        )[revision]
    snapshot.update(
        standing_grant_sha256=grant.sha256,
        source_vector_json=sorted(vector, key=lambda row: row["source_generation"]),
        membership_mapping_sha256=maps["membership"],
        mapping_sha256=maps["metadata"],
        metadata_approved_revision=revision,
    )
    if as_of is not None:
        snapshot["as_of"] = as_of
    snapshot["metadata_generation"] = metadata_generation(snapshot)
    return snapshot


async def _project(fixture, target, source, snapshot, grant):
    async with fixture.connection.transaction():
        await project_manual_fhir_catalog(
            fixture.connection,
            target,
            snapshot,
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
        )
        return await project_fhir_catalog_source(
            fixture.connection,
            target,
            source,
            snapshot,
            grant=grant,
            loader_role=fixture.roles["loader"],
        )


async def _catalog_networks(fixture, catalog_target):
    """Read stable network fields for comparisons across sealed editions."""
    return await fixture.connection.fetch(
        f'SELECT network_id,display_name,archived FROM "{catalog_target.schema_name}".registry_fhir_catalog_network '
        "ORDER BY network_id"
    )


async def _catalog_bindings(fixture, catalog_target):
    """Read complete bindings to detect identity or acceptance changes."""
    return await fixture.connection.fetch(
        f'SELECT binding_id,network_id,document_json::text FROM "{catalog_target.schema_name}".registry_fhir_catalog_binding '
        "ORDER BY binding_id"
    )


async def _new_catalog_target(fixture):
    """Register exact candidate cleanup before creating its native heaps."""
    candidate = uuid4()
    catalog_target = FHIRCatalogTarget(
        str(uuid4()), str(uuid4()), str(uuid4()), str(candidate), "fhir_catalog_" + candidate.hex
    )
    fixture.schemas.append(catalog_target.schema_name)
    async with fixture.connection.transaction():
        await create_fhir_catalog_candidate(
            fixture.connection,
            catalog_target,
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
        )
    return catalog_target


async def _copy_catalog(fixture, previous, catalog_target, snapshot):
    """Carry immutable facts through the real bounded snapshot-copy path."""
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            previous,
            catalog_target,
            snapshot["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
        )


async def _seal_catalog(fixture, catalog_target, snapshot):
    """Prepare indexes and exercise the actual metadata sealing gate."""
    async with fixture.connection.transaction():
        await create_fhir_catalog_indexes(
            fixture.connection,
            catalog_target,
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
        )
    return await freeze_metadata(fixture, catalog_target, snapshot)


async def _initial_catalog(fixture, grant):
    """Project and replay the original source before any disappearance."""
    source_disposition = await _staged_source(
        fixture,
        fixture.target,
        "edition-one",
        {
            "network-old": "Imported name",
            "network-shadow": "Another source Organization for the same network",
            "network-new": "New network",
        },
    )
    generation = fhir_catalog_source_generation(source_disposition.descriptor)
    source_entries = [{"source_generation": generation, "source_id": "alias-a", "status": "current"}]
    snapshot = await _snapshot(fixture, fixture.target, grant, source_entries)
    projected = await _project(fixture, fixture.target, source_disposition, snapshot, grant)
    replay = await _project(fixture, fixture.target, source_disposition, snapshot, grant)
    assert projected["created_networks"] == 1 and replay["created_networks"] == 0
    assert projected["relationships"] == replay["relationships"] == 6
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{fixture.target.schema_name}".registry_fhir_catalog_relationship '
            "WHERE source_id='registry-manual' AND company_id=$1 AND group_id=$2 "
            "AND document_json->>'resolution_status'='resolved'",
            UUID(COMPANY),
            UUID(GROUP),
        )
        == 1
    )
    networks = await _catalog_networks(fixture, fixture.target)
    assert (
        next(network_row["display_name"] for network_row in networks if network_row["network_id"] == 7)
        == "Reviewed network name"
    )
    assert len(networks) == 2 and all(not network_row["archived"] for network_row in networks)
    sealed = await freeze_metadata(fixture, snapshot=snapshot)
    return SimpleNamespace(generation=generation, snapshot=snapshot, sealed=sealed, networks=networks)


@pytest.mark.asyncio
async def test_reuse_after_fresh_binding_resolution_matches_full_source_projection(metadata_custody):
    fixture = metadata_custody
    grant = await _registry(fixture)
    original = await _initial_catalog(fixture, grant)
    descriptor = _edition_descriptor("edition-one")
    disposition = FHIRCatalogSourceDisposition(
        descriptor["endpoint_id"],
        "edition-one",
        tuple(descriptor["source_aliases"]),
        len(descriptor["source_aliases"]),
        "accepted",
        None,
        descriptor,
        ACCEPTED_AT,
    )
    candidate = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, candidate, grant, original.snapshot["source_vector_json"])
    await _copy_catalog(fixture, original.sealed, candidate, snapshot)
    options_by_name = dict(grant=grant, loader_role=fixture.roles["loader"])
    async with fixture.connection.transaction():
        full = await project_fhir_catalog_source(
            fixture.connection, candidate, disposition, snapshot, **options_by_name
        )
        query = f"SELECT * FROM {candidate.schema_name}.registry_fhir_catalog_relationship ORDER BY relationship_id"
        expected = await fixture.connection.fetch(query)
        with sync._catalog_projection_inputs(fixture.connection, candidate, original.sealed, snapshot):
            reused = await project_fhir_catalog_source(
                fixture.connection, candidate, disposition, snapshot, **options_by_name
            )
        assert reused["reused_relationships"] == reused["relationships"] == full["relationships"] == 6
        assert await fixture.connection.fetch(query) == expected
        await fixture.connection.execute(
            f"UPDATE {candidate.schema_name}.registry_fhir_catalog_binding SET network_id=12345 "
            "WHERE document_json->>'source_key'='network-old'"
        )
        assert (
            await sync._copy_matching_source_relationships(
                fixture.connection,
                candidate,
                fixture.target.schema_name,
                descriptor,
                snapshot,
                grant,
                fixture.roles["loader"],
            )
            is None
        )
        assert await fixture.connection.fetch(query) == expected


async def _setup_in_place_reuse_case(fixture):
    """Build a sealed source catalog and matching disposition for in-place reuse tests."""
    grant = await _registry(fixture)
    original = await _initial_catalog(fixture, grant)
    descriptor = _edition_descriptor("edition-one")
    generation = fhir_catalog_source_generation(descriptor)
    disposition = FHIRCatalogSourceDisposition(
        descriptor["endpoint_id"],
        "edition-one",
        tuple(descriptor["source_aliases"]),
        len(descriptor["source_aliases"]),
        "accepted",
        None,
        descriptor,
        ACCEPTED_AT,
    )
    return grant, original, generation, disposition


async def _fetch_candidate_projection_tables(connection, schema_name: str):
    return (
        await connection.fetch(f"SELECT * FROM {schema_name}.registry_fhir_catalog_network ORDER BY network_id"),
        await connection.fetch(f"SELECT * FROM {schema_name}.registry_fhir_catalog_binding ORDER BY binding_id"),
        await connection.fetch(
            f"SELECT * FROM {schema_name}.registry_fhir_catalog_relationship ORDER BY relationship_id"
        ),
    )


@pytest.mark.asyncio
async def test_in_place_reuse_skips_rewrites_for_unchanged_source(metadata_custody, monkeypatch):
    """Unchanged published sources copied with current status reuse in place with zero rewrites."""
    fixture = metadata_custody
    grant, original, generation, disposition = await _setup_in_place_reuse_case(fixture)
    candidate = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, candidate, grant, original.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            original.sealed,
            candidate,
            snapshot["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
            current_status_generations=(generation,),
        )
        assert (
            await sync._update_binding_statuses(fixture.connection, candidate, {generation: disposition}) == "UPDATE 0"
        )
        with monkeypatch.context() as ctx:

            async def _forbid(*_args, **_kwargs):
                raise AssertionError("in-place reuse must not rewrite unchanged published source rows")

            ctx.setattr(sync, "_replace_observed_bindings", _forbid)
            ctx.setattr(sync, "_write_network_projection", _forbid)
            ctx.setattr(sync, "_copy_matching_source_relationships", _forbid)
            with sync._catalog_projection_inputs(fixture.connection, candidate, original.sealed, snapshot):
                reused = await project_fhir_catalog_source(
                    fixture.connection,
                    candidate,
                    disposition,
                    snapshot,
                    grant=grant,
                    loader_role=fixture.roles["loader"],
                )
        assert reused["reused_organizations"] is True
        assert reused["reused_relationships"] == reused["relationships"] == 6


@pytest.mark.asyncio
async def test_in_place_reuse_falls_back_on_network_and_relationship_drift(metadata_custody):
    """Network drift, missing relationships, and equal-count relationship column drift all fall back cleanly."""
    fixture = metadata_custody
    grant, original, generation, disposition = await _setup_in_place_reuse_case(fixture)
    options_by_name = dict(grant=grant, loader_role=fixture.roles["loader"])
    candidate = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, candidate, grant, original.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            original.sealed,
            candidate,
            snapshot["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
            current_status_generations=(generation,),
        )
        expected_tables = await _fetch_candidate_projection_tables(fixture.connection, candidate.schema_name)
        drift_cases = (
            (
                f"UPDATE {candidate.schema_name}.registry_fhir_catalog_network SET display_name='Stale Name' WHERE network_id=7",
                (),
                False,
            ),
            (
                f"UPDATE {candidate.schema_name}.registry_fhir_catalog_relationship SET company_search='stale' "
                f"WHERE relationship_id=(SELECT relationship_id FROM {candidate.schema_name}.registry_fhir_catalog_relationship "
                "WHERE source_generation=$1 ORDER BY relationship_id LIMIT 1)",
                (generation,),
                True,
            ),
            (
                f"DELETE FROM {candidate.schema_name}.registry_fhir_catalog_relationship "
                f"WHERE relationship_id=(SELECT relationship_id FROM {candidate.schema_name}.registry_fhir_catalog_relationship "
                "WHERE source_generation=$1 LIMIT 1)",
                (generation,),
                True,
            ),
        )
        for drift_sql, drift_args, should_reuse_orgs in drift_cases:
            await fixture.connection.execute(drift_sql, *drift_args)
            with sync._catalog_projection_inputs(fixture.connection, candidate, original.sealed, snapshot):
                repaired = await project_fhir_catalog_source(
                    fixture.connection, candidate, disposition, snapshot, **options_by_name
                )
            assert bool(repaired.get("reused_organizations")) is should_reuse_orgs
            assert repaired["reused_relationships"] == 6
            assert (
                await _fetch_candidate_projection_tables(fixture.connection, candidate.schema_name) == expected_tables
            )


@pytest.mark.asyncio
async def test_in_place_reuse_falls_back_on_partial_multipage_binding_drift(metadata_custody, monkeypatch):
    """Multi-page source reuses matching page 1 and rewrites only drifted page 2, then restores relationships."""
    fixture = metadata_custody
    grant, original, generation, disposition = await _setup_in_place_reuse_case(fixture)
    candidate = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, candidate, grant, original.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            original.sealed,
            candidate,
            snapshot["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
            current_status_generations=(generation,),
        )
        _, expected_bnds, expected_rels = await _fetch_candidate_projection_tables(
            fixture.connection, candidate.schema_name
        )
        monkeypatch.setattr(sync, "PAGE_ROWS", 1)
        original_replace = sync._replace_observed_bindings
        replace_calls: list[int] = []

        async def _counting_replace(*args, **kwargs):
            replace_calls.append(1)
            return await original_replace(*args, **kwargs)

        monkeypatch.setattr(sync, "_replace_observed_bindings", _counting_replace)
        await fixture.connection.execute(
            f"UPDATE {candidate.schema_name}.registry_fhir_catalog_binding SET network_id=99999 "
            "WHERE document_json->>'source_key'='network-old'"
        )
        with sync._catalog_projection_inputs(fixture.connection, candidate, original.sealed, snapshot):
            repaired_partial = await project_fhir_catalog_source(
                fixture.connection, candidate, disposition, snapshot, grant=grant, loader_role=fixture.roles["loader"]
            )
        assert not repaired_partial.get("reused_organizations")
        assert len(replace_calls) == 1
        _, actual_bnds, actual_rels = await _fetch_candidate_projection_tables(
            fixture.connection, candidate.schema_name
        )
        assert actual_bnds == expected_bnds
        assert actual_rels == expected_rels


@pytest.mark.asyncio
async def test_copy_snapshot_combines_skip_and_current_status_filters(metadata_custody):
    """Combined skip_automatic_binding_generations and current_status_generations binds $2 and $3 accurately."""
    fixture = metadata_custody
    grant, original, generation, disposition = await _setup_in_place_reuse_case(fixture)
    copy_options_by_name = dict(loader_role=fixture.roles["loader"], control_schema=fixture.control_schema)
    # Copy with an unrelated skip generation: keeps active generation's bindings with status='current'.
    keep_candidate = await _new_catalog_target(fixture)
    keep_snapshot = await _snapshot(fixture, keep_candidate, grant, original.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            original.sealed,
            keep_candidate,
            keep_snapshot["metadata_generation"],
            skip_automatic_binding_generations=("f" * 64,),
            current_status_generations=(generation,),
            **copy_options_by_name,
        )
        statuses = await fixture.connection.fetch(
            f"SELECT document_json->>'status' AS status FROM {keep_candidate.schema_name}.registry_fhir_catalog_binding "
            "WHERE document_json->'source_scope'->>'source_generation'=$1",
            generation,
        )
        assert len(statuses) == 3
        assert {entry["status"] for entry in statuses} == {"current"}
        assert (
            await sync._update_binding_statuses(fixture.connection, keep_candidate, {generation: disposition})
            == "UPDATE 0"
        )
    # Non-vacuous skip filter: skipping the active generation drops its automatic bindings cleanly.
    skip_candidate = await _new_catalog_target(fixture)
    skip_snapshot = await _snapshot(fixture, skip_candidate, grant, original.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            original.sealed,
            skip_candidate,
            skip_snapshot["metadata_generation"],
            skip_automatic_binding_generations=(generation,),
            current_status_generations=(generation,),
            **copy_options_by_name,
        )
        remaining = await fixture.connection.fetchval(
            f"SELECT count(*) FROM {skip_candidate.schema_name}.registry_fhir_catalog_binding "
            "WHERE document_json->'source_scope'->>'source_generation'=$1",
            generation,
        )
        assert remaining == 0


def test_derived_projection_reuse_requires_exact_inputs_and_an_exclusive_source_domain():
    entry_by_field = {"source_generation": "a" * 64, "source_id": "test", "status": "current"}
    previous_by_field = dict(
        as_of="2026-01-01",
        mapping_sha256="m",
        membership_mapping_sha256="n",
        metadata_approved_revision=1,
        projector_version="v",
        standing_grant_sha256="g",
    )
    snapshot = previous_by_field | {"source_vector_json": [entry_by_field]}
    assert sync._reusable_projection_generations(snapshot, snapshot) == {entry_by_field["source_generation"]}
    for pin in previous_by_field:
        assert not sync._reusable_projection_generations(snapshot, snapshot | {pin: None})
    for extra in ({"status": "last_good"}, {"network_hygiene": "policy"}, {"extraction_transform": "v"}):
        changed = snapshot | {"source_vector_json": [entry_by_field | extra]}
        assert not sync._reusable_projection_generations(snapshot, changed)
        assert not sync._reusable_projection_generations(changed, changed)
    overlapping = snapshot | {"source_vector_json": [entry_by_field, entry_by_field | {"source_generation": "b" * 64}]}
    assert not sync._reusable_projection_generations(snapshot, overlapping)
    assert not sync._reusable_projection_generations(overlapping, snapshot)


@pytest.mark.asyncio
async def test_automatic_network_limit_refuses_before_allocation(metadata_custody, monkeypatch):
    fixture = metadata_custody
    grant = await _registry(fixture)
    catalog_target = fixture.target
    disposition = await _staged_source(
        fixture,
        catalog_target,
        "edition-one",
        {"network-old": "Known network", "reference-only": "Referenced network"},
        reference_only=("reference-only",),
    )
    source_generation = fhir_catalog_source_generation(disposition.descriptor)
    snapshot = await _snapshot(
        fixture,
        catalog_target,
        grant,
        [{"source_generation": source_generation, "source_id": "alias-a", "status": "current"}],
    )
    observations = f'"{catalog_target.schema_name}".registry_fhir_catalog_observation'
    evidence = await fixture.connection.fetch(
        f"SELECT * FROM {observations} ORDER BY resource_type,resource_id,ordinal"
    )
    sequence = f'"{fixture.control_schema}".network_registry_identity_network_id_seq'
    identity_position = await fixture.connection.fetchrow(f"SELECT last_value,is_called FROM {sequence}")

    for source_limit, remaining_budget, limit_scope in ((1, None, "source alias-a"), (2, 1, "catalog")):
        monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_SOURCE", source_limit)
        expected_message = f"registry_fhir_catalog_automatic_network_limit_exceeded: {limit_scope}"
        with (
            sync._AUTOMATIC_NETWORKS_REMAINING.set(remaining_budget),
            pytest.raises(ValueError, match=expected_message),
        ):
            await _project(fixture, catalog_target, disposition, snapshot, grant)
        assert await fixture.connection.fetchrow(f"SELECT last_value,is_called FROM {sequence}") == identity_position
        assert await _catalog_bindings(fixture, catalog_target) == []
        assert (
            await fixture.connection.fetch(f"SELECT * FROM {observations} ORDER BY resource_type,resource_id,ordinal")
        ) == evidence

    with sync._AUTOMATIC_NETWORKS_REMAINING.set(2):
        projected = await _project(fixture, catalog_target, disposition, snapshot, grant)
        assert sync._AUTOMATIC_NETWORKS_REMAINING.get() == 0
    assert projected["networks"] == 2
    assert projected["created_networks"] == 1
    projected_bindings = await _catalog_bindings(fixture, catalog_target)
    assert {json.loads(binding["document_json"])["source_key"] for binding in projected_bindings} == {
        "network-old",
        "reference-only",
    }


@pytest.mark.asyncio
async def test_automatic_network_limits_check_copied_organization_bindings(metadata_custody, monkeypatch):
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    catalog_target = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, catalog_target, grant, first.snapshot["source_vector_json"])
    await _copy_catalog(fixture, first.sealed, catalog_target, snapshot)
    carried = await _catalog_bindings(fixture, catalog_target)
    assert len(carried) == 3
    relation = f'"{catalog_target.schema_name}".registry_fhir_catalog_binding'
    other_bindings = (
        ("fhir", {"organization_id": "other-network"}),
        ("fhir", {"kind": "uhc_plan_tier_v1"}),
        ("fhir", {"insurance_plan_id": "reviewed-plan"}),
        ("manual", {"organization_id": "approved-network"}),
        ("aca", {}),
    )
    await fixture.connection.executemany(
        f"INSERT INTO {relation} (metadata_generation,network_id,binding_id,source_id,document_json) "
        "VALUES ($1,7,$2,'other-source',$3::jsonb)",
        [
            (
                snapshot["metadata_generation"],
                uuid4(),
                json.dumps({"source_system": source_system, "source_scope": scope}),
            )
            for source_system, scope in other_bindings
        ],
    )

    monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_SOURCE", 3)
    monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_CATALOG", 4)
    await sync._require_automatic_binding_limits(fixture.connection, catalog_target.schema_name)
    monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_SOURCE", 2)
    await sync._require_automatic_binding_limits(
        fixture.connection, fixture.target.schema_name, surviving_generations=[]
    )

    successor_id = uuid4()
    successor = replace(catalog_target, candidate_id=str(successor_id), schema_name="fhir_catalog_" + successor_id.hex)
    fixture.schemas.append(successor.schema_name)
    config = SimpleNamespace(grant=grant, loader_role=fixture.roles["loader"])
    successor_snapshot_by_field = {**snapshot, "schema_name": successor.schema_name}
    with pytest.raises(ValueError, match="registry_fhir_catalog_automatic_network_limit_exceeded: source alias-a"):
        async with fixture.connection.transaction():
            await sync._build_source_catalog_candidate(
                config, fixture.connection, (None, None, None), successor, successor_snapshot_by_field, first.sealed, {}
            )
    assert await fixture.connection.fetchval("SELECT to_regnamespace($1)", successor.schema_name) is None

    monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_SOURCE", 3)
    monkeypatch.setattr(sync, "AUTOMATIC_NETWORKS_PER_CATALOG", 3)
    with pytest.raises(ValueError, match="registry_fhir_catalog_automatic_network_limit_exceeded: catalog"):
        await sync._require_automatic_binding_limits(fixture.connection, catalog_target.schema_name)
    assert len(await _catalog_bindings(fixture, catalog_target)) == len(carried) + len(other_bindings)
    assert len(await _catalog_bindings(fixture, fixture.target)) == len(carried)


async def _poisoned_hygiene_predecessor(
    fixture, grant, source_uri, edition, network_names, *, reference_only=(), part_of_by_id=None
):
    """Project all source Organizations without hygiene to emulate a pre-hygiene predecessor."""
    sequence = f'"{fixture.control_schema}".network_registry_identity_network_id_seq'
    await fixture.connection.execute(f"SELECT setval('{sequence}', 100)")
    feed_descriptor = _edition_descriptor(edition)
    feed_descriptor["source_uri"] = source_uri
    disposition = await _staged_source(
        fixture,
        fixture.target,
        edition,
        network_names,
        source_descriptor=feed_descriptor,
        reference_only=reference_only,
        part_of_by_id=part_of_by_id,
    )
    generation = fhir_catalog_source_generation(feed_descriptor)
    snapshot = await _snapshot(
        fixture,
        fixture.target,
        grant,
        [{"source_generation": generation, "source_id": "alias-a", "status": "current"}],
    )
    async with fixture.connection.transaction():
        await sync.project_manual_fhir_catalog(
            fixture.connection,
            fixture.target,
            snapshot,
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
        )
    original_hygiene = sync.automatic_network_hygiene_kind
    sync.automatic_network_hygiene_kind = lambda _descriptor: None
    try:
        await _project(fixture, fixture.target, disposition, snapshot, grant)
    finally:
        sync.automatic_network_hygiene_kind = original_hygiene
    sealed = await freeze_metadata(fixture, snapshot=snapshot)
    return SimpleNamespace(generation=generation, disposition=disposition, snapshot=snapshot, sealed=sealed)


async def _empty_source_fetch(*_args, **_kwargs):
    return []


async def _rebuild_hygiene_candidate(fixture, grant, previous, *, source_limit):
    candidate_id = uuid4()
    candidate_target = replace(
        fixture.target, candidate_id=str(candidate_id), schema_name="fhir_catalog_" + candidate_id.hex
    )
    fixture.schemas.append(candidate_target.schema_name)
    hygiene_policy = sync.automatic_network_hygiene_policy(previous.disposition.descriptor)
    successor_entries = [
        {**entry, "network_hygiene": hygiene_policy} if hygiene_policy is not None else dict(entry)
        for entry in previous.snapshot["source_vector_json"]
    ]
    successor_snapshot = await _snapshot(fixture, candidate_target, grant, successor_entries)
    config = SimpleNamespace(grant=grant, loader_role=fixture.roles["loader"])
    current_by_generation = {previous.generation: previous.disposition}
    source_reader = SimpleNamespace(fetch=_empty_source_fetch)
    original_limit = sync.AUTOMATIC_NETWORKS_PER_SOURCE
    sync.AUTOMATIC_NETWORKS_PER_SOURCE = source_limit
    try:
        async with fixture.connection.transaction():
            await sync._build_source_catalog_candidate(
                config,
                fixture.connection,
                (source_reader, None, None),
                candidate_target,
                successor_snapshot,
                previous.sealed,
                current_by_generation,
            )
    finally:
        sync.AUTOMATIC_NETWORKS_PER_SOURCE = original_limit
    return candidate_target, successor_snapshot


@pytest.mark.asyncio
async def test_highmark_hygiene_retires_prior_bindings(metadata_custody):
    fixture = metadata_custody
    grant = await _registry(fixture)
    names_by_id = {
        "MEDDIR-HMDE-N10": "Beebe Provider Network",
        "DAVVIS-HMDE-NCommercial": "Davis Vision Commercial Network",
        "CPRPrism-HMDE-Medicaid": "Highmark Delaware Medicaid",
        "UCD-HMDE-N-000000001-001": "Advantage",
        "ucd-hmde-n-000000002-001": "Elite Plus",
        "cprprismHMDE-00008860342204003030": "Clinic Example",
    }
    previous = await _poisoned_hygiene_predecessor(
        fixture,
        grant,
        "https://apicms.hmhs.com/fhir/v4/providers/HMDE",
        "hmde-edition-1",
        names_by_id,
        reference_only=("cprprismHMDE-00008860342204003030",),
    )
    assert len(await _catalog_bindings(fixture, fixture.target)) == 6

    candidate_target, successor_snapshot = await _rebuild_hygiene_candidate(fixture, grant, previous, source_limit=3)
    candidate_bindings = await _catalog_bindings(fixture, candidate_target)
    kept_keys = {json.loads(binding["document_json"])["source_key"] for binding in candidate_bindings}
    assert kept_keys == {"MEDDIR-HMDE-N10", "DAVVIS-HMDE-NCommercial", "CPRPrism-HMDE-Medicaid"}
    candidate_networks = await _catalog_networks(fixture, candidate_target)
    assert len(candidate_networks) == 4
    await freeze_metadata(fixture, target=candidate_target, snapshot=successor_snapshot)

    with pytest.raises(ValueError, match="registry_fhir_catalog_automatic_network_limit_exceeded: source alias-a"):
        await _rebuild_hygiene_candidate(fixture, grant, previous, source_limit=2)

    vector_by_generation, _ = await sync._catalog_source_vector(
        fixture.connection, previous.sealed, (previous.disposition,), None, False
    )
    assert vector_by_generation[previous.generation]["network_hygiene"] == sync.automatic_network_hygiene_policy(
        previous.disposition.descriptor
    )
    later_expected = await _snapshot(
        fixture,
        candidate_target,
        grant,
        successor_snapshot["source_vector_json"],
        as_of=previous.snapshot["as_of"] + timedelta(days=1),
    )
    assert sync._is_pending_catalog_reusable(previous.sealed, later_expected, None) is False
    assert sync._is_pending_catalog_reusable(successor_snapshot, later_expected, None) is True


@pytest.mark.asyncio
async def test_ibx_hygiene_retires_prior_bindings(metadata_custody):
    fixture = metadata_custody
    grant = await _registry(fixture)
    names_by_id = {
        "ibx-ppo-1": "Independence PPO",
        "ibx-davis-1": "Davis Vision Panel - Medicare",
        "ibx-parented-specialty": "Specialty",
        "ibx-pharm-1": "Retail Chain",
        "ibx-pharm-2": "Retail Chain-Non-Preferred",
        "ibx-pharm-3": "LTC-Non-Preferred",
        "ibx-pharm-4": "Home Infusion-Preferred",
        "ibx-pharm-5": "Specialty-Non-Preferred",
        "ibx-pharm-6": "Mail",
        "ibx-pharm-7": "Mail-Non-Preferred",
    }
    previous = await _poisoned_hygiene_predecessor(
        fixture,
        grant,
        "https://eapics.ibx.com/provider/v1/fhir",
        "ibx-edition-1",
        names_by_id,
        part_of_by_id={
            "ibx-ppo-1": "Organization/ibx-parent",
            "ibx-parented-specialty": "Organization/ibx-parent",
        },
    )
    assert len(await _catalog_bindings(fixture, fixture.target)) == 10

    candidate_target, successor_snapshot = await _rebuild_hygiene_candidate(fixture, grant, previous, source_limit=3)
    candidate_bindings = await _catalog_bindings(fixture, candidate_target)
    kept_keys = {json.loads(binding["document_json"])["source_key"] for binding in candidate_bindings}
    assert kept_keys == {"ibx-ppo-1", "ibx-davis-1", "ibx-parented-specialty"}
    candidate_networks = await _catalog_networks(fixture, candidate_target)
    assert len(candidate_networks) == 4
    await freeze_metadata(fixture, target=candidate_target, snapshot=successor_snapshot)

    with pytest.raises(ValueError, match="registry_fhir_catalog_automatic_network_limit_exceeded: source alias-a"):
        await _rebuild_hygiene_candidate(fixture, grant, previous, source_limit=2)

    vector_by_generation, _ = await sync._catalog_source_vector(
        fixture.connection, previous.sealed, (previous.disposition,), None, False
    )
    assert vector_by_generation[previous.generation]["network_hygiene"] == sync.automatic_network_hygiene_policy(
        previous.disposition.descriptor
    )
    later_expected = await _snapshot(
        fixture,
        candidate_target,
        grant,
        successor_snapshot["source_vector_json"],
        as_of=previous.snapshot["as_of"] + timedelta(days=1),
    )
    assert sync._is_pending_catalog_reusable(previous.sealed, later_expected, None) is False
    assert sync._is_pending_catalog_reusable(successor_snapshot, later_expected, None) is True


@pytest.mark.asyncio
async def test_skip_automatic_binding_copy_preserves_shared(metadata_custody):
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    copied_target = await _new_catalog_target(fixture)
    snapshot = await _snapshot(fixture, copied_target, grant, first.snapshot["source_vector_json"])
    async with fixture.connection.transaction():
        await copy_fhir_catalog_snapshot(
            fixture.connection,
            first.sealed,
            copied_target,
            snapshot["metadata_generation"],
            loader_role=fixture.roles["loader"],
            control_schema=grant.control_schema,
            skip_automatic_binding_generations=(first.generation,),
        )
    assert await _catalog_bindings(fixture, copied_target) == []
    kept_networks = await _catalog_networks(fixture, copied_target)
    assert {network_row["network_id"] for network_row in kept_networks} == {7}
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{copied_target.schema_name}".registry_fhir_catalog_observation '
            "WHERE source_generation=$1",
            first.generation,
        )
        > 0
    )
    with pytest.raises(ValueError, match="registry_fhir_catalog_store_generation_invalid"):
        async with fixture.connection.transaction():
            await copy_fhir_catalog_snapshot(
                fixture.connection,
                first.sealed,
                copied_target,
                snapshot["metadata_generation"],
                loader_role=fixture.roles["loader"],
                control_schema=grant.control_schema,
                skip_automatic_binding_generations=("not-a-digest",),
            )


async def _superseding_catalog(fixture, grant, first):
    """Replace two observed Organizations while retaining the missing original."""
    catalog_target = await _new_catalog_target(fixture)
    source_descriptor = _edition_descriptor("edition-two")
    generation = fhir_catalog_source_generation(source_descriptor)
    snapshot = await _snapshot(
        fixture,
        catalog_target,
        grant,
        [
            {**first.snapshot["source_vector_json"][0], "status": "last_good"},
            {"source_generation": generation, "source_id": "alias-a", "status": "current"},
        ],
    )
    await _copy_catalog(fixture, first.sealed, catalog_target, snapshot)
    source_disposition = await _staged_source(
        fixture,
        catalog_target,
        "edition-two",
        {"network-new": "Renamed network", "network-shadow": "Changed shadow name"},
    )
    projected = await _project(fixture, catalog_target, source_disposition, snapshot, grant)
    assert projected["created_networks"] == 0
    sealed = await _seal_catalog(fixture, catalog_target, snapshot)
    return SimpleNamespace(
        target=catalog_target,
        snapshot=snapshot,
        sealed=sealed,
        networks=await _catalog_networks(fixture, catalog_target),
    )


async def _assert_disappearance(fixture, first, second):
    """Check stable canonical IDs, manual names and last-good source metadata."""
    namespace = '"' + second.target.schema_name + '"'
    assert {network_row["network_id"] for network_row in first.networks} == {
        network_row["network_id"] for network_row in second.networks
    }
    assert next(network_row for network_row in second.networks if network_row["network_id"] == 7) == next(
        network_row for network_row in first.networks if network_row["network_id"] == 7
    )
    assert any(network_row["display_name"] == "Renamed network" for network_row in second.networks)
    assert (
        await fixture.connection.fetchval(
            f"SELECT document_json->>'status' FROM {namespace}.registry_fhir_catalog_binding "
            "WHERE network_id=7 AND document_json->>'source_key'='network-old'"
        )
        == "last_good"
    )
    assert (
        await fixture.connection.fetchval(
            f"SELECT count(*) FROM {namespace}.registry_fhir_catalog_relationship WHERE network_id=7 AND company_id=$1",
            UUID(COMPANY),
        )
        == 5
    )
    assert second.sealed["accounting_json"]["registry_fhir_catalog_network"]["rows"] == 2
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{fixture.control_schema}".registry_approved_record WHERE record_key=$1',
            GROUP,
        )
        == 1
    )


async def _change_organization_metadata(fixture, company_archived):
    """Create a new approved metadata revision without changing source membership."""
    await fixture.connection.execute(
        f'INSERT INTO "{fixture.control_schema}".registry_approved_record '
        "(approved_revision,record_kind,record_key,record_revision,custom_revision,record_json) "
        "SELECT 7,record_kind,record_key,record_revision,custom_revision,CASE "
        "WHEN record_kind='company' THEN jsonb_set("
        "jsonb_set(record_json,'{display_name}','\"Updated insurance\"'::jsonb),'{archived}',to_jsonb($1::boolean)) "
        "WHEN record_kind='group' THEN jsonb_set(record_json,'{display_name}','\"Updated parent\"'::jsonb) "
        "ELSE record_json END "
        f'FROM "{fixture.control_schema}".registry_approved_record WHERE approved_revision=6',
        company_archived,
    )


async def _refresh_cached_catalog(fixture, grant, second, company_archived):
    """Re-enrich only carried source relationships and seal the resulting snapshot."""
    await _change_organization_metadata(fixture, company_archived)
    catalog_target = await _new_catalog_target(fixture)
    snapshot = await _snapshot(
        fixture,
        catalog_target,
        grant,
        [{**entry, "status": "last_good"} for entry in second.snapshot["source_vector_json"]],
        revision=7,
    )
    await _copy_catalog(fixture, second.sealed, catalog_target, snapshot)
    async with fixture.connection.transaction():
        await project_manual_fhir_catalog(
            fixture.connection,
            catalog_target,
            snapshot,
            loader_role=fixture.roles["loader"],
            control_schema=fixture.control_schema,
        )
        refreshed_count = await refresh_carried_fhir_catalog_relationships(
            fixture.connection,
            catalog_target,
            snapshot,
            current_generations=(),
            grant=grant,
            loader_role=fixture.roles["loader"],
        )
    sealed = await _seal_catalog(fixture, catalog_target, snapshot)
    assert refreshed_count > 0
    assert sealed["accounting_json"]["registry_fhir_catalog_network"]["rows"] == 2
    return catalog_target


async def _assert_cached_identity(fixture, first, second, refreshed_target, bindings):
    """Detect binding resurrection, acceptance changes or canonical-name replacement."""
    updated = await _catalog_bindings(fixture, refreshed_target)
    assert [(row["binding_id"], row["network_id"]) for row in bindings] == [
        (row["binding_id"], row["network_id"]) for row in updated
    ]
    assert [{**json.loads(row["document_json"]), "status": "last_good"} for row in bindings] == [
        json.loads(row["document_json"]) for row in updated
    ]
    assert await _catalog_networks(fixture, refreshed_target) == second.networks
    assert (
        await fixture.connection.fetchval(
            f'SELECT count(*) FROM "{refreshed_target.schema_name}".registry_fhir_catalog_binding '
            "WHERE document_json->>'evidence_id'=$1",
            first.generation + ":Organization/network-shadow",
        )
        == 0
    )


async def _assert_cached_organizations(fixture, refreshed_target, company_archived):
    """Require current names or unresolved replacements for an archived company."""
    namespace = '"' + refreshed_target.schema_name + '"'
    if company_archived:
        assert (
            await fixture.connection.fetchval(
                f"SELECT count(*) FROM {namespace}.registry_fhir_catalog_relationship WHERE company_id=$1",
                UUID(COMPANY),
            )
            == 0
        )
        assert (
            await fixture.connection.fetchval(
                f"SELECT count(*) FROM {namespace}.registry_fhir_catalog_relationship "
                "WHERE source_id='alias-a' AND company_id IS NULL AND document_json->>'resolution_status'='unresolved'"
            )
            > 0
        )
    else:
        assert await fixture.connection.fetchval(
            f"SELECT bool_and(document_json->'company'->>'display_name'='Updated insurance' "
            "AND document_json->'group'->>'display_name'='Updated parent') "
            f"FROM {namespace}.registry_fhir_catalog_relationship "
            "WHERE source_id='alias-a' AND company_id=$1 AND group_id=$2",
            UUID(COMPANY),
            UUID(GROUP),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("company_archived", [False, True])
async def test_projection_sealing_replay_and_disappearance_preserve_identity(metadata_custody, company_archived):
    """Keep canonical identity while disappeared sources receive current organization metadata."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    first = await _initial_catalog(fixture, grant)
    second = await _superseding_catalog(fixture, grant, first)
    await _assert_disappearance(fixture, first, second)
    bindings = await _catalog_bindings(fixture, second.target)
    refreshed_target = await _refresh_cached_catalog(fixture, grant, second, company_archived)
    await _assert_cached_identity(fixture, first, second, refreshed_target, bindings)
    await _assert_cached_organizations(fixture, refreshed_target, company_archived)


async def _approve_pending_catalog_network(fixture, network_id):
    """Add a reviewed name and binding for a source identity already present in the sealed catalog."""
    pending_binding = str(uuid4())
    network_by_field = {
        "network_id": network_id,
        "display_name": "Pending approved name",
        "aliases": [],
        "archived": False,
        "revision": 1,
    }
    binding_by_field = {
        "binding_id": pending_binding,
        "binding_key": "b" * 64,
        "network_id": network_id,
        "archived": False,
        "revision": 1,
        "source_system": "fhir",
        "source_id": "alias-a",
        "source_key": "network-new",
        "producer_id": "registry-source-fhir-witness-v1",
        "source_scope_json": {"organization_id": "network-new", "capture_sha256": "c" * 64},
    }
    namespace = '"' + fixture.control_schema + '"'
    await fixture.connection.execute(
        f"INSERT INTO {namespace}.registry_approved_record "
        "SELECT 7,record_kind,record_key,record_revision,custom_revision,record_json "
        f"FROM {namespace}.registry_approved_record WHERE approved_revision=6"
    )
    await fixture.connection.copy_records_to_table(
        "registry_approved_record",
        schema_name=fixture.control_schema,
        columns=("approved_revision", "record_kind", "record_key", "record_revision", "custom_revision", "record_json"),
        records=[
            (7, "network", str(network_id), 1, 6, canonical_json(network_by_field)),
            (7, "network_binding", pending_binding, 1, 6, canonical_json(binding_by_field)),
        ],
    )
    assert (
        await fixture.connection.fetchval(
            f"SELECT network_id FROM {namespace}.network_registry_alias WHERE source_system='fhir' "
            "AND source_id='alias-a' AND alias_type='fhir_organization' AND alias_value='network-new' "
            "AND scope_key='fhir-catalog/v1'"
        )
        == network_id
    )
    return pending_binding


async def _unrelated_catalog_source(fixture, target):
    """Stage the same Organization key under a separate source and endpoint identity."""
    new_descriptor = _edition_descriptor("unrelated-edition")
    new_descriptor["coordinates"]["source_id"] = "alias-unrelated"
    new_descriptor.update(endpoint_id="endpoint-unrelated", source_aliases=["alias-unrelated"])
    return await _staged_source(
        fixture,
        target,
        "unrelated-edition",
        {"network-old": "Unrelated source network"},
        source_descriptor=new_descriptor,
    )


@pytest.mark.asyncio
async def test_pending_approved_maps_do_not_block_unrelated_source_projection(metadata_custody):
    """Exercise extraction through sealing; native Source admission remains the staged-source fixture boundary."""
    fixture = metadata_custody
    grant = await _registry(fixture)
    grant = replace(grant, company_crosswalks=(*grant.company_crosswalks, ("alias-unrelated", "insurer", COMPANY)))
    first = await _initial_catalog(fixture, grant)
    prior_bindings = await _catalog_bindings(fixture, fixture.target)
    pending_id = next(
        catalog_row["network_id"] for catalog_row in first.networks if catalog_row["display_name"] == "New network"
    )
    pending_binding = await _approve_pending_catalog_network(fixture, pending_id)
    catalog_target = await _new_catalog_target(fixture)
    source_disposition = await _unrelated_catalog_source(fixture, catalog_target)
    head_by_field = {"approved_revision": 7}
    manifest = SimpleNamespace(generation_id=9, manifest_sha256="f" * 64, approved_custom_revision=6)
    async with fixture.connection.transaction():
        snapshot, current = await sync._catalog_snapshot_inputs(
            fixture.connection, grant, head_by_field, manifest, first.sealed, [source_disposition]
        )
    snapshot["schema_name"] = catalog_target.schema_name
    assert snapshot["metadata_approved_revision"] == 6 and head_by_field["approved_revision"] == 7
    assert snapshot["network_generation"] == 9
    assert snapshot["mapping_sha256"] == first.snapshot["mapping_sha256"]
    assert snapshot["membership_mapping_sha256"] == first.snapshot["membership_mapping_sha256"]
    generation = fhir_catalog_source_generation(source_disposition.descriptor)
    assert list(current) == [generation]
    await _copy_catalog(fixture, first.sealed, catalog_target, snapshot)
    projected = await _project(fixture, catalog_target, source_disposition, snapshot, grant)
    assert (
        await fixture.connection.fetchval(
            f'SELECT bool_and(company_id=$1) FROM "{catalog_target.schema_name}".registry_fhir_catalog_relationship '
            "WHERE source_id='alias-unrelated'",
            UUID(COMPANY),
        )
        is True
    )
    sealed = await _seal_catalog(fixture, catalog_target, snapshot)
    assert projected["created_networks"] == 1
    networks = await _catalog_networks(fixture, catalog_target)
    assert all(catalog_row in networks for catalog_row in first.networks)
    assert any(
        catalog_row["display_name"] == "Unrelated source network" and catalog_row["network_id"] != 7
        for catalog_row in networks
    )
    assert all(catalog_row["display_name"] != "Pending approved name" for catalog_row in networks)
    bindings = await _catalog_bindings(fixture, catalog_target)
    assert {(catalog_row["binding_id"], catalog_row["network_id"]) for catalog_row in prior_bindings} <= {
        (catalog_row["binding_id"], catalog_row["network_id"]) for catalog_row in bindings
    }
    assert all(str(catalog_row["binding_id"]) != pending_binding for catalog_row in bindings)
    assert any(json.loads(catalog_row["document_json"])["source_id"] == "alias-unrelated" for catalog_row in bindings)
    assert sealed["metadata_approved_revision"] == 6
    assert sealed["accounting_json"]["registry_fhir_catalog_source"]["rows"] == 2
    assert sealed["accounting_json"]["registry_fhir_catalog_network"]["rows"] == 3
    assert await _catalog_networks(fixture, fixture.target) == first.networks
