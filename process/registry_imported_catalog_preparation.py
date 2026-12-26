# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare one native catalogue cohort without advancing a serving pointer."""

import json
from contextvars import ContextVar
from dataclasses import dataclass
from itertools import batched
from types import SimpleNamespace

from db.plan_release_storage import storage_identifier
from db.registry_fhir_catalog import SNAPSHOT_COLUMNS
from process.network_fhir_source_witness_contract import digest
from process.registry_fhir_catalog_sources import (
    fhir_catalog_source_generation,
    is_delta_positive_catalog_descriptor,
    validate_fhir_catalog_source_descriptor,
)
from process.registry_imported_source_inventory import (
    ImportedSourceInventory,
    fhir_feed,
    is_practitioner_enrichment,
    select_fhir_editions,
)
from process.registry_imported_source_reuse import compatible_source_edition, source_edition
from process.registry_native_network_catalog import (
    native_binding_key,
    native_catalog_descriptor,
    native_catalog_rows,
    native_network_definitions,
    native_network_ids,
    native_network_ids_batch,
)

_INVENTORY = ContextVar("registry_imported_catalog_preparation", default=None)
INPUT_KEY = "imported_source_inventory"


@dataclass(frozen=True)
class ImportedCatalogPreparation:
    inventory_token: str
    metadata_generation: str
    schema_name: str
    snapshot: dict
    previous: dict | None
    accounting: dict


def current_catalog_inventory():
    """Read the task-local input pinned by the native catalogue producer."""
    return _INVENTORY.get()


async def replaced_native_generations(connection, previous, accepted):
    """Retire superseded native inputs and old automatically discovered PTG provider sets."""
    if previous is None:
        return ()
    source_ids = [
        source.descriptor["coordinates"]["source_id"]
        for source in accepted
        if source.descriptor.get("contract") == "registry-native-network-source-v1"
    ]
    is_ordinary_import = current_catalog_inventory() is not None
    if not source_ids and not is_ordinary_import:
        return ()
    current_generations = [digest(source.descriptor) for source in accepted]
    rows = await connection.fetch(
        f"SELECT source_generation FROM {storage_identifier(previous['schema_name'])}.registry_fhir_catalog_source "
        "WHERE descriptor_json->>'contract'='registry-native-network-source-v1' "
        "AND (source_id=ANY($1::text[]) OR ($3 AND descriptor_json->'coordinates'->>'source_system'='ptg')) "
        "AND NOT(source_generation=ANY($2::text[]))",
        source_ids,
        current_generations,
        is_ordinary_import,
    )
    return tuple(row["source_generation"] for row in rows)


async def replaced_fhir_generations(connection, previous, accepted):
    """Omit older copies of current feeds from a new ordinary catalog."""
    inventory = current_catalog_inventory()
    if previous is None or inventory is None:
        return ()
    carried_by_feed = {
        fhir_feed(descriptor): compatible_source_edition(descriptor)
        for descriptor in inventory.carried_fhir_descriptors
    }
    descriptors = inventory.fhir_descriptors
    enrichment_feeds = {
        fhir_feed(descriptor)
        for descriptor in (*descriptors, *inventory.carried_fhir_descriptors)
        if is_practitioner_enrichment(descriptor)
    }
    feeds = {fhir_feed(descriptor) for descriptor in descriptors}
    endpoints = {descriptor["endpoint_id"] for descriptor in descriptors} | set(inventory.superseded_fhir_endpoints)
    selected_generations = [fhir_catalog_source_generation(disposition.descriptor) for disposition in accepted]
    prior_sources = await connection.fetch(
        f"SELECT source_generation,descriptor_json::text AS descriptor "
        f"FROM {storage_identifier(previous['schema_name'])}.registry_fhir_catalog_source "
        "WHERE profile='published_normalized' AND descriptor_json->'coordinates'->>'source_system'='fhir' "
        "AND NOT(source_generation=ANY($1::text[])) ORDER BY source_generation",
        selected_generations,
    )
    current_generations = {
        entry["source_generation"] for entry in previous["source_vector_json"] if entry["status"] == "current"
    }
    retained_feeds = set()
    generations = []
    for prior_source in sorted(prior_sources, key=lambda prior: prior["source_generation"] not in current_generations):
        descriptor = json.loads(prior_source["descriptor"])
        if descriptor.get("complete") is not True and not is_delta_positive_catalog_descriptor(descriptor):
            generations.append(prior_source["source_generation"])
            continue
        feed = fhir_feed(descriptor)
        if feed in enrichment_feeds and not is_practitioner_enrichment(descriptor):
            continue
        if (
            feed in carried_by_feed
            and feed not in retained_feeds
            and compatible_source_edition(validate_fhir_catalog_source_descriptor(descriptor)) == carried_by_feed[feed]
        ):
            retained_feeds.add(feed)
            continue
        if feed in feeds or feed in carried_by_feed or descriptor["endpoint_id"] in endpoints:
            generations.append(prior_source["source_generation"])
    return tuple(generations)


async def retire_catalog_source_rows(connection, relations, generations, *, control_schema, approved_revision):
    """Remove superseded metadata from this candidate while preserving shared/manual networks."""
    if not generations:
        return
    removed = await connection.fetch(
        f"DELETE FROM {relations['binding']} "
        "WHERE document_json->'source_scope'->>'source_generation'=ANY($1::text[]) "
        "OR split_part(document_json->>'evidence_id',':',1)=ANY($1::text[]) RETURNING network_id",
        list(generations),
    )
    await connection.execute(
        f"DELETE FROM {relations['relationship']} WHERE source_id<>'registry-manual' AND source_generation=ANY($1::text[])",
        list(generations),
    )
    await connection.execute(
        f"DELETE FROM {relations['network']} network WHERE network_id=ANY($1::integer[]) "
        f"AND NOT EXISTS(SELECT FROM {relations['binding']} binding WHERE binding.network_id=network.network_id) "
        f"AND NOT EXISTS(SELECT FROM {relations['relationship']} edge WHERE edge.network_id=network.network_id) "
        f"AND NOT EXISTS(SELECT FROM {storage_identifier(control_schema)}.registry_approved_record manual "
        "WHERE approved_revision=$2 AND record_kind='network' AND record_key=network.network_id::text)",
        sorted({row["network_id"] for row in removed}),
        approved_revision,
    )


async def _carried_prior_generations(connection, namespace: str, surviving_generations: set[str]) -> list[str]:
    """Return preserved last_good source generations absent from the selected source vector."""
    rows = await connection.fetch(
        f"""SELECT DISTINCT generation FROM (
            SELECT coalesce(
                nullif(document_json->'source_scope'->>'source_generation', ''),
                nullif(split_part(document_json->>'evidence_id', ':', 1), '')
            ) AS generation
            FROM {namespace}.registry_fhir_catalog_binding
            WHERE NOT (document_json->'source_scope' ? 'insurance_plan_id')
            UNION
            SELECT source_generation AS generation
            FROM {namespace}.registry_fhir_catalog_relationship
            WHERE source_id <> 'registry-manual'
        ) carried
        WHERE generation IS NOT NULL
          AND NOT (generation = ANY($1::text[]))
        ORDER BY generation""",
        sorted(surviving_generations),
    )
    return [row["generation"] for row in rows]


async def compute_retired_catalog_generations(
    connection, previous, snapshot, *, source_companies_only: bool = False
) -> tuple[str, ...]:
    """Compute exact source generations retired from previous before copying into a new candidate."""
    if previous is None:
        return ()
    surviving_generations = {entry["source_generation"] for entry in snapshot["source_vector_json"]}
    generations = [
        entry["source_generation"]
        for entry in previous["source_vector_json"]
        if entry["source_generation"] not in surviving_generations
    ]
    if not source_companies_only:
        previous_namespace = storage_identifier(previous["schema_name"])
        carried = await _carried_prior_generations(connection, previous_namespace, surviving_generations)
        generations = list(dict.fromkeys((*generations, *carried)))
    return tuple(generations)


async def retire_replaced_catalog_sources(
    connection, copy_target, snapshot, previous, control_schema, *, source_companies_only: bool = False
):
    """Remove replaced source data from the isolated candidate before projecting new rows."""
    if previous is None:
        return
    surviving_generations = {entry["source_generation"] for entry in snapshot["source_vector_json"]}
    generations = [
        entry["source_generation"]
        for entry in previous["source_vector_json"]
        if entry["source_generation"] not in surviving_generations
    ]
    namespace = storage_identifier(copy_target.schema_name)
    if not source_companies_only:
        carried = await _carried_prior_generations(connection, namespace, surviving_generations)
        generations = list(dict.fromkeys((*generations, *carried)))
    if not generations:
        return
    relations_by_kind = {
        kind: namespace + ".registry_fhir_catalog_" + kind for kind in ("network", "binding", "relationship")
    }
    await retire_catalog_source_rows(
        connection,
        relations_by_kind,
        generations,
        control_schema=control_schema,
        approved_revision=snapshot["metadata_approved_revision"],
    )
    await connection.execute(
        f"DELETE FROM {namespace}.registry_fhir_catalog_observation WHERE source_generation=ANY($1::text[])",
        generations,
    )
    await connection.execute(
        f"DELETE FROM {namespace}.registry_fhir_catalog_source WHERE source_generation=ANY($1::text[])",
        generations,
    )


def require_preparation_fhir_inventory(inventory, accepted):
    """Refuse discovery drift before creating a coupled catalogue candidate."""
    expected_generations = {digest(source_edition(source)) for source in inventory.fhir_descriptors}
    actual_generations = {
        digest(source_edition(source.descriptor))
        for source in accepted
        if source.descriptor["profile"] == "published_normalized"
    }
    if actual_generations != expected_generations:
        raise ValueError("registry_imported_catalog_sources_changed")


def select_preparation_fhir_sources(inventory, accepted):
    """Project only the recognized current edition of each directory feed."""
    published_sources = [
        source
        for source in accepted
        if source.descriptor["profile"] == "published_normalized"
        and (source.descriptor["complete"] is True or is_delta_positive_catalog_descriptor(source.descriptor))
    ]
    preferred, _ = select_fhir_editions(
        [source.descriptor for source in published_sources],
        inventory.carried_fhir_descriptors,
        include_practitioner_enrichment=True,
    )
    winners = {fhir_catalog_source_generation(descriptor) for descriptor in preferred}
    selected_sources = [
        source for source in published_sources if fhir_catalog_source_generation(source.descriptor) in winners
    ]
    require_preparation_fhir_inventory(inventory, selected_sources)
    return selected_sources + [source for source in accepted if source.descriptor["profile"] != "published_normalized"]


def native_catalog_sources(inventory, accepted_at):
    """Wrap native descriptors for the existing isolated batch preparation."""
    return [
        SimpleNamespace(
            descriptor=native_catalog_descriptor(source),
            accepted_at=accepted_at,
            endpoint_id="native:" + source["source_id"],
        )
        for source in inventory.native_sources
    ]


def imported_catalog_accounting(inventory):
    """Record compact source generations without duplicating plan arrays."""
    return {
        INPUT_KEY: {
            "contract": "registry-imported-catalog-inputs-v1",
            "token": inventory.token,
            "native_sources": [
                {"source_id": source["source_id"], "source_generation": digest(native_catalog_descriptor(source))}
                for source in inventory.native_sources
            ],
        }
    }


async def prepare_imported_catalog_snapshot(config, loader, source_pool, sealer_pool, *, source_export, inventory):
    """Use existing isolated preparation, native validation and freeze; publication remains with the caller."""
    from process.registry_fhir_catalog_sync import prepare_fhir_catalog_snapshot

    if type(inventory) is not ImportedSourceInventory:
        raise ValueError("registry_imported_catalog_inventory_invalid")
    token = _INVENTORY.set(inventory)
    try:
        snapshot, previous, accounting = await prepare_fhir_catalog_snapshot(
            config, loader, source_pool, sealer_pool, source_export=source_export
        )
    finally:
        _INVENTORY.reset(token)
    prepared = previous if snapshot is None else snapshot
    token = inventory.at_date(accounting.get("resumed_snapshot_as_of", inventory.effective_date)).token
    if prepared is None or prepared["accounting_json"].get(INPUT_KEY, {}).get("token") != token:
        raise ValueError("registry_imported_catalog_preparation_changed")
    return ImportedCatalogPreparation(
        token, prepared["metadata_generation"], prepared["schema_name"], prepared, previous, accounting
    )


async def resolve_imported_catalog_preparation(connection, inventory_token, approved_revision, *, control_schema):
    """Resolve only a completed prepared snapshot for this input token and exact manual pin."""
    control = storage_identifier(control_schema)
    rows = await connection.fetch(
        f"SELECT {','.join(SNAPSHOT_COLUMNS)} FROM {control}.registry_fhir_catalog_snapshot "
        "WHERE accounting_json->'imported_source_inventory'->>'token'=$1 AND metadata_approved_revision=$2 "
        "AND as_of=(SELECT max(as_of) FROM " + control + ".registry_fhir_catalog_snapshot "
        "WHERE accounting_json->'imported_source_inventory'->>'token'=$1 AND metadata_approved_revision=$2) LIMIT 2",
        inventory_token,
        approved_revision,
    )
    if len(rows) != 1:
        raise ValueError("registry_imported_catalog_preparation_unavailable")
    snapshot_by_field = dict(rows[0])
    for name in ("accounting_json", "source_vector_json", "custody_json"):
        if type(snapshot_by_field[name]) is str:
            snapshot_by_field[name] = json.loads(snapshot_by_field[name])
    from process.registry_fhir_catalog_custody import validate_fhir_catalog_snapshot_record

    await validate_fhir_catalog_snapshot_record(connection, snapshot_by_field)
    return ImportedCatalogPreparation(
        inventory_token,
        snapshot_by_field["metadata_generation"],
        snapshot_by_field["schema_name"],
        snapshot_by_field,
        None,
        snapshot_by_field["accounting_json"],
    )


async def stage_native_catalog_source(connection, copy_target, disposition, snapshot, *, loader_role, control_schema):
    """Write already frozen native metadata and deterministic definitions through ordinary batch storage."""
    from process.registry_fhir_catalog_store import TABLE_COLUMNS, write_fhir_catalog_rows
    from process.registry_fhir_catalog_validation import canonical_json

    descriptor = disposition.descriptor
    generation = digest(descriptor)
    accepted = (
        await connection.fetchval(
            f"SELECT accepted_at FROM {storage_identifier(copy_target.schema_name)}.registry_fhir_catalog_source WHERE source_generation=$1",
            generation,
        )
        or disposition.accepted_at
    )
    source_record = (
        generation,
        descriptor["coordinates"]["source_id"],
        canonical_json(descriptor),
        descriptor["profile"],
        len(descriptor["input"]["definitions"]),
        0,
        accepted,
    )
    await write_fhir_catalog_rows(
        connection,
        copy_target,
        "registry_fhir_catalog_source",
        (source_record,),
        columns=TABLE_COLUMNS["registry_fhir_catalog_source"][:-1],
        loader_role=loader_role,
        control_schema=control_schema,
    )
    networks = await native_network_ids(connection, descriptor, control_schema=control_schema, allocate=True)
    manual_network_ids = await native_manual_network_ids(connection, snapshot, networks, control_schema)
    projection = native_catalog_rows(
        descriptor,
        generation=generation,
        accepted_at=accepted,
        metadata_generation=snapshot["metadata_generation"],
        networks=networks,
        manual_network_ids=manual_network_ids,
    )
    for table, projection_rows in (
        ("registry_fhir_catalog_network", projection.network_rows),
        ("registry_fhir_catalog_binding", projection.binding_rows),
        ("registry_fhir_catalog_relationship", projection.relationship_rows),
    ):
        await write_fhir_catalog_rows(
            connection, copy_target, table, projection_rows, loader_role=loader_role, control_schema=control_schema
        )
    return {
        "native": True,
        "networks": len(projection.network_rows),
        "bindings": len(projection.binding_rows),
        "relationships": len(projection.relationship_rows),
    }


def _collect_native_catalog_batch_rows(
    dispositions, generations, accepted_by_generation, networks_by_disposition, snapshot, manual_ids, copied_receipts
):
    """Assemble bulk source, network, binding and relationship tuples plus per-source receipts."""
    from process.registry_fhir_catalog_validation import canonical_json

    table_batches_by_name = {
        "registry_fhir_catalog_source": [],
        "registry_fhir_catalog_network": [],
        "registry_fhir_catalog_binding": [],
        "registry_fhir_catalog_relationship": [],
    }
    receipts = []
    for disposition, generation, networks_map in zip(dispositions, generations, networks_by_disposition, strict=True):
        if generation in copied_receipts:
            receipts.append(copied_receipts[generation])
            continue
        descriptor = disposition.descriptor
        accepted = accepted_by_generation.get(generation) or disposition.accepted_at
        table_batches_by_name["registry_fhir_catalog_source"].append(
            (
                generation,
                descriptor["coordinates"]["source_id"],
                canonical_json(descriptor),
                descriptor["profile"],
                len(descriptor["input"]["definitions"]),
                0,
                accepted,
            )
        )
        projection = native_catalog_rows(
            descriptor,
            generation=generation,
            accepted_at=accepted,
            metadata_generation=snapshot["metadata_generation"],
            networks=networks_map,
            manual_network_ids=manual_ids,
        )
        table_batches_by_name["registry_fhir_catalog_network"].extend(projection.network_rows)
        table_batches_by_name["registry_fhir_catalog_binding"].extend(projection.binding_rows)
        table_batches_by_name["registry_fhir_catalog_relationship"].extend(projection.relationship_rows)
        receipts.append(
            {
                "native": True,
                "networks": len(projection.network_rows),
                "bindings": len(projection.binding_rows),
                "relationships": len(projection.relationship_rows),
            }
        )
    return table_batches_by_name, receipts


_NATIVE_RECEIPT_CHECK_BATCH_ROWS = 25_000


async def _copied_native_receipts(connection, namespace, snapshot, entries, reusable, manual_ids):
    """Check copied native binding assignments and name precedence against this candidate's resolved identities."""
    receipts_by_generation = {}

    def checks():
        """Stream exact source evidence keys and expected native network fields."""
        for generation, descriptor, networks in entries:
            if generation not in reusable:
                continue
            is_aca = descriptor["coordinates"]["source_system"] == "aca"
            counts_by_kind = dict(native=True, reused_projection=True, networks=0, bindings=0, relationships=0)
            receipts_by_generation[generation] = counts_by_kind
            for key, definition in native_network_definitions(descriptor).items():
                network_id = networks[key]
                name = None if network_id in manual_ids else definition["display_name"]
                counts_by_kind["networks"] += name is not None
                for plan in definition["plans"] if is_aca else (None,):
                    evidence = generation + ":" + native_binding_key(key, plan)
                    counts_by_kind["bindings"] += 1
                    counts_by_kind["relationships"] += is_aca
                    yield (
                        generation,
                        evidence,
                        network_id,
                        name,
                        name.casefold() if name is not None else None,
                    )

    failed_generations = set()
    for batch in batched(checks(), _NATIVE_RECEIPT_CHECK_BATCH_ROWS):
        generations, evidences, network_ids, names, searches = zip(*batch, strict=True)
        mismatches = await connection.fetch(
            "SELECT DISTINCT e.generation FROM unnest("
            "$1::text[],$2::text[],$3::integer[],$4::text[],$5::text[]) "
            "AS e(generation,evidence,network,name,search) "
            f"LEFT JOIN {namespace}.registry_fhir_catalog_network n ON n.metadata_generation=$6 AND n.network_id=e.network "
            "WHERE n.network_id IS NULL OR (e.name IS NOT NULL AND "
            "(n.display_name,n.aliases,n.archived,n.revision,n.benefit_codes,n.search_name) "
            "IS DISTINCT FROM (e.name,'[]'::jsonb,false,1::bigint,NULL::text[],e.search)) "
            f"OR NOT EXISTS (SELECT FROM {namespace}.registry_fhir_catalog_binding b "
            "WHERE (b.document_json->>'evidence_id') COLLATE \"C\"=e.evidence AND b.network_id=e.network)",
            list(generations),
            list(evidences),
            list(network_ids),
            list(names),
            list(searches),
            snapshot["metadata_generation"],
        )
        failed_generations.update(mismatch["generation"] for mismatch in mismatches)
    return {
        generation: counts_by_kind
        for generation, counts_by_kind in receipts_by_generation.items()
        if generation not in failed_generations
    }


async def stage_native_catalog_sources_batch(
    connection, copy_target, dispositions, snapshot, *, loader_role, control_schema, reusable_generations=()
):
    """Write a batch of frozen native catalog sources with bulk identity allocation and 4 COPY upserts."""
    if not dispositions:
        return []
    descriptors = [disposition.descriptor for disposition in dispositions]
    generations = [digest(descriptor) for descriptor in descriptors]
    accepted_entries = await connection.fetch(
        f"SELECT source_generation,accepted_at FROM {storage_identifier(copy_target.schema_name)}.registry_fhir_catalog_source "
        "WHERE source_generation=ANY($1::text[])",
        generations,
    )
    accepted_by_generation = {entry["source_generation"]: entry["accepted_at"] for entry in accepted_entries}
    networks_by_disposition = await native_network_ids_batch(
        connection, descriptors, control_schema=control_schema, allocate=True
    )
    all_network_ids = sorted(
        {network_id for networks_map in networks_by_disposition for network_id in networks_map.values()}
    )
    manual_ids = (
        set(await native_manual_network_ids(connection, snapshot, dict(enumerate(all_network_ids)), control_schema))
        if all_network_ids
        else set()
    )
    reusable = set(reusable_generations).intersection(accepted_by_generation)
    copied_receipts = (
        await _copied_native_receipts(
            connection,
            storage_identifier(copy_target.schema_name),
            snapshot,
            zip(generations, descriptors, networks_by_disposition, strict=True),
            reusable,
            manual_ids,
        )
        if reusable
        else {}
    )
    table_batches_by_name, receipts = _collect_native_catalog_batch_rows(
        dispositions,
        generations,
        accepted_by_generation,
        networks_by_disposition,
        snapshot,
        manual_ids,
        copied_receipts,
    )
    if not table_batches_by_name["registry_fhir_catalog_source"]:
        return receipts
    await _write_native_catalog_batch(connection, copy_target, table_batches_by_name, loader_role, control_schema)
    return receipts


async def _write_native_catalog_batch(connection, copy_target, table_batches_by_name, loader_role, control_schema):
    """Write changed native sources and their projected rows into the isolated catalog."""
    from process.registry_fhir_catalog_store import TABLE_COLUMNS, write_fhir_catalog_rows

    await write_fhir_catalog_rows(
        connection,
        copy_target,
        "registry_fhir_catalog_source",
        table_batches_by_name["registry_fhir_catalog_source"],
        columns=TABLE_COLUMNS["registry_fhir_catalog_source"][:-1],
        loader_role=loader_role,
        control_schema=control_schema,
    )
    for table_name in (
        "registry_fhir_catalog_network",
        "registry_fhir_catalog_binding",
        "registry_fhir_catalog_relationship",
    ):
        if table_batches_by_name[table_name]:
            await write_fhir_catalog_rows(
                connection,
                copy_target,
                table_name,
                table_batches_by_name[table_name],
                loader_role=loader_role,
                control_schema=control_schema,
            )


async def native_manual_network_ids(connection, snapshot, networks, control_schema):
    """Keep approved manual names and archives ahead of imported defaults."""
    rows = await connection.fetch(
        f"SELECT record_key FROM {storage_identifier(control_schema)}.registry_approved_record "
        "WHERE approved_revision=$1 AND record_kind='network' AND record_key=ANY($2::text[])",
        snapshot["metadata_approved_revision"],
        [str(network_id) for network_id in networks.values()],
    )
    return tuple(int(row["record_key"]) for row in rows)
