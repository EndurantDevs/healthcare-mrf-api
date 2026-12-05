# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Observe registered source data in a caller-owned read-only snapshot."""

import json
import re
from datetime import datetime, timezone

import asyncpg

from db.plan_release_storage import storage_relation
from process.provider_directory_source_storage_binding import dataset_source_relations
from process.registry_fhir_catalog_extraction import (
    RESOURCE_TYPES,
    fhir_catalog_text,
    fhir_source_uri,
)
from process.registry_fhir_catalog_observation import (
    CATALOG_OBSERVATION_CONTRACT,
    catalog_observation_descriptor_digest,
    validate_catalog_observation_receipt,
)
from process.registry_fhir_catalog_reporting import current_fhir_catalog_report

_MAX_CATALOG_ROWS = 1000
_HEADER = "provider_directory_endpoint_dataset"
_RESOURCE = "provider_directory_dataset_resource"
_SOURCE = "provider_directory_source"
_ENDPOINT = "provider_directory_api_endpoint"
FHIR_CATALOG_HEADER_TABLE = _HEADER
FHIR_CATALOG_RESOURCE_TABLE = _RESOURCE
FHIR_CATALOG_SOURCE_TABLE = _SOURCE
FHIR_CATALOG_ENDPOINT_TABLE = _ENDPOINT


class FHIRCatalogObservedSourceError(ValueError):
    """Refuse incomplete or inconsistent observed source data."""


def _fail(reason="invalid"):
    raise FHIRCatalogObservedSourceError("registry_fhir_catalog_observed_source_" + reason)


def _text(value, maximum):
    if not value or fhir_catalog_text(value, maximum, strip=False) != value or value.strip() != value:
        _fail()


async def catalog_observation_tables(connection, profile, dataset_id, header_schema=None):
    """Resolve the named header and resource relations in the selected catalog snapshot."""
    if header_schema not in (None, profile.catalog_schema):
        # A named edition holds its header and resources together.
        return {
            "header": {"schema": header_schema, "name": _HEADER},
            "resource": {"schema": header_schema, "name": _RESOURCE},
        }
    relations = await dataset_source_relations(connection, profile.catalog_schema, dataset_id, (_RESOURCE,))
    return {"header": {"schema": profile.catalog_schema, "name": _HEADER}, "resource": relations[_RESOURCE]}


async def _header(connection, profile, endpoint_id, dataset_id, require_current, header_schema=None):
    relation = storage_relation(header_schema or profile.catalog_schema, _HEADER)
    headers = await connection.fetch(
        f"SELECT dataset_id,endpoint_id,left(dataset_hash,65) AS dataset_hash,status,is_current,"
        "published_at,resource_count,left(previous_dataset_id,97) AS previous_dataset_id,"
        "left(acquisition_root_run_id,65) AS root_run_id,"
        "json_typeof((publication_metadata_json->'resource_hash_contract')::json) AS hash_contract_type,"
        "left(publication_metadata_json->>'resource_hash_contract',129) AS resource_hash_contract,"
        "left(publication_metadata_json->>'delta_positive_observation_v1',32769) AS delta_positive_observation_v1,"
        f"(SELECT count(*) FROM {relation} current_head WHERE current_head.endpoint_id=$1 AND current_head.is_current) "
        f"AS current_count FROM {relation} WHERE endpoint_id=$1 AND dataset_id=$2 LIMIT 2",
        endpoint_id,
        dataset_id,
    )
    if len(headers) != 1:
        _fail("publication_unavailable")
    header = headers[0]
    if (
        header["endpoint_id"] != endpoint_id
        or header["dataset_id"] != dataset_id
        or header["status"] not in {"published", "superseded"}
        or type(header["is_current"]) is not bool
        or type(header["published_at"]) is not datetime
        or header["hash_contract_type"] not in {None, "null", "string"}
        or (header["status"] == "superseded" and header["is_current"])
        or (
            require_current
            and (header["status"] != "published" or not header["is_current"] or header["current_count"] != 1)
        )
        or type(header["dataset_hash"]) is not str
        or re.fullmatch(r"[0-9a-f]{64}", header["dataset_hash"]) is None
    ):
        _fail("publication_invalid")
    if header["previous_dataset_id"] is not None:
        _text(header["previous_dataset_id"], 96)
    return header


async def _registration(connection, profile, endpoint_id):
    endpoints = await connection.fetch(
        "SELECT endpoint_id,left(canonical_api_base,2049) AS source_uri,"
        f"ARRAY(SELECT left(source_id,65) FROM {storage_relation(profile.catalog_schema, _SOURCE)} "
        'WHERE endpoint_id=$1 ORDER BY source_id COLLATE "C" LIMIT 1001) AS source_aliases '
        f"FROM {storage_relation(profile.catalog_schema, _ENDPOINT)} WHERE endpoint_id=$1 LIMIT 2",
        endpoint_id,
    )
    if len(endpoints) != 1 or endpoints[0]["endpoint_id"] != endpoint_id:
        _fail("registration_unavailable")
    return _registration_values(endpoints[0])


def _registration_values(record):
    source_aliases = record["source_aliases"]
    if not 1 <= len(source_aliases) <= _MAX_CATALOG_ROWS:
        _fail("registration_unavailable")
    for alias in source_aliases:
        _text(alias, 64)
    if source_aliases != sorted(set(source_aliases)):
        _fail("registration_invalid")
    source_uri = record["source_uri"]
    _text(source_uri, 2048)
    fhir_source_uri(source_uri)
    return source_uri, source_aliases


async def _facts(connection, profile, dataset_id, tables, source_uri=None):
    from process.provider_directory_compact_edition import compact_edition_tables

    report = current_fhir_catalog_report()
    if report:
        report.observation_progress(dataset_id, 0)
    resource_table = tables["resource"]
    compact_tables = (
        await compact_edition_tables(connection, resource_table["schema"])
        if resource_table["name"] == _RESOURCE
        else None
    )
    resource_relation = (
        compact_tables.relation("aliases")
        if compact_tables is not None
        else storage_relation(resource_table["schema"], resource_table["name"])
    )
    # A plain inherited heap's primary key covers only its parent. Historical tables and views can lack a key.
    counts = await connection.fetch(
        """WITH keyed AS MATERIALIZED (
          SELECT EXISTS(SELECT FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class t ON t.oid=k.conrelid
            JOIN pg_catalog.pg_index i ON i.indexrelid=k.conindid AND i.indisvalid AND i.indisready AND i.indislive
            WHERE k.conrelid=$3::regclass AND k.contype='p' AND k.convalidated AND NOT k.condeferrable
            AND (t.relkind='p' OR NOT t.relhassubclass)
            AND pg_catalog.pg_get_constraintdef(k.oid)='PRIMARY KEY (dataset_id, resource_type, resource_id)') AS yes
        ) SELECT family AS resource_type, n AS rows, n AS distinct_rows FROM unnest($2::text[]) family
        CROSS JOIN LATERAL (SELECT count(*) AS n FROM """
        + resource_relation
        + """ WHERE dataset_id=$1 AND resource_type=family) counted WHERE (SELECT yes FROM keyed)
        UNION ALL SELECT resource_type,count(*),count(DISTINCT resource_id) FROM """
        + resource_relation
        + " WHERE NOT (SELECT yes FROM keyed) AND dataset_id=$1 AND resource_type=ANY($2) GROUP BY resource_type",
        dataset_id,
        RESOURCE_TYPES,
        resource_relation,
    )
    families_by_type = {resource_type: {"rows": 0} for resource_type in RESOURCE_TYPES}
    for count in counts:
        distinct_rows = count.get("distinct_rows", count["rows"])
        if (
            count["resource_type"] not in RESOURCE_TYPES
            or type(count["rows"]) is not int
            or count["rows"] < 0
            or type(distinct_rows) is not int
            or distinct_rows != count["rows"]
        ):
            _fail("resource_count_changed")
        families_by_type[count["resource_type"]] = {"rows": count["rows"]}
    if report:
        report.observation_progress(dataset_id, sum(family["rows"] for family in families_by_type.values()))
        report.observation_progress(dataset_id, 0)
    return families_by_type


async def collect_fhir_catalog_observation(connection, profile, *, endpoint_id, dataset_id, require_current=True):
    """Collect bounded source content while preserving the caller's pinned transaction."""
    from process.registry_fhir_catalog_sources import (
        FHIRCatalogSourceReadProfile,
        fhir_catalog_header_schema,
        require_fhir_catalog_snapshot_transaction,
    )

    if type(profile) is not FHIRCatalogSourceReadProfile or type(require_current) is not bool:
        _fail()
    _text(endpoint_id, 64)
    _text(dataset_id, 96)
    try:
        await require_fhir_catalog_snapshot_transaction(connection)
        async with connection.transaction():
            header_schema = await fhir_catalog_header_schema(
                connection, profile, endpoint_id, dataset_id, require_current=require_current
            )
            return await _observe_registered_edition(
                connection, profile, endpoint_id, dataset_id, require_current, header_schema
            )
    except asyncpg.PostgresError as error:
        raise FHIRCatalogObservedSourceError("registry_fhir_catalog_observed_source_read_unavailable") from error


async def observe_pinned_fhir_catalog_edition(connection, descriptor):
    """Re-read the exact edition a descriptor names, whether or not a newer one is current."""
    from process.registry_fhir_catalog_sources import _profile, require_fhir_catalog_snapshot_transaction

    profile = _profile(descriptor["native_read_profile"])
    tables = descriptor["tables"]
    # A named edition keeps its header beside its resources; a legacy one reads the catalog header.
    edition_schema = tables["header"]["schema"] if tables["header"]["schema"] == tables["resource"]["schema"] else None
    try:
        await require_fhir_catalog_snapshot_transaction(connection)
        async with connection.transaction():
            if edition_schema is not None and await connection.fetchval(
                "SELECT to_regclass($1) IS NULL", storage_relation(edition_schema, _HEADER)
            ):
                _fail("pinned_edition_dropped")
            return await _observe_registered_edition(
                connection,
                profile,
                descriptor["endpoint_id"],
                descriptor["coordinates"]["dataset_id"],
                False,
                edition_schema,
            )
    except asyncpg.PostgresError as error:
        raise FHIRCatalogObservedSourceError("registry_fhir_catalog_observed_source_read_unavailable") from error


async def _observe_registered_edition(
    connection, profile, endpoint_id, dataset_id, require_current, header_schema, registration=None
):
    from process.registry_fhir_catalog_sources import (
        FHIRCatalogSourceDisposition,
        validate_fhir_catalog_source_descriptor,
    )

    _text(endpoint_id, 64)
    _text(dataset_id, 96)
    header = await _header(connection, profile, endpoint_id, dataset_id, require_current, header_schema)
    source_uri, aliases = (
        await _registration(connection, profile, endpoint_id)
        if registration is None
        else _registration_values(registration)
    )
    tables = await catalog_observation_tables(connection, profile, dataset_id, header_schema)
    families = await _facts(connection, profile, dataset_id, tables, source_uri)
    descriptor = validate_fhir_catalog_source_descriptor(
        _descriptor(profile, header, tables, (source_uri, aliases), families)
    )
    return FHIRCatalogSourceDisposition(
        endpoint_id,
        dataset_id,
        tuple(aliases),
        len(aliases),
        "accepted",
        None,
        descriptor,
        datetime.fromisoformat(descriptor["admission"]["publication"]["published_at"]),
    )


def _receipt(header, families):
    from process.delta_dental_directory_producer import METADATA_KEY

    observed_coverage = header.get(METADATA_KEY)
    if observed_coverage is not None and not 0 < len(observed_coverage) <= 32768:
        _fail("delta_observed_coverage_bounds")
    publication_by_field = {
        field: header[field]
        for field in (
            "root_run_id",
            "resource_hash_contract",
        )
    }
    published_at = header["published_at"]
    published_at = (
        published_at.replace(tzinfo=timezone.utc)
        if published_at.tzinfo is None
        else published_at.astimezone(timezone.utc)
    )
    publication_by_field.update(
        published_at=published_at.isoformat(),
        claimed_resource_count=header["resource_count"],
    )
    return validate_catalog_observation_receipt(
        {
            "version": 1,
            "kind": "catalog_observation",
            "contract": CATALOG_OBSERVATION_CONTRACT,
            "publication": publication_by_field,
            "families": families,
            **({METADATA_KEY: json.loads(observed_coverage)} if observed_coverage is not None else {}),
        }
    )


def catalog_replacement_scope(descriptor):
    """Replace one catalog source while retaining its separate payload edition names."""
    if "catalog_schema" in descriptor:
        return descriptor["catalog_schema"]
    if "tables" in descriptor:
        return descriptor["tables"]["header"]["schema"]
    return descriptor["coordinates"]["dataset_schema"]


def catalog_replacement_scope_sql(descriptor_sql):
    """Select the same logical replacement scope for named and legacy stored inputs."""
    return (
        f"COALESCE({descriptor_sql}->>'catalog_schema',"
        f"{descriptor_sql}->'tables'->'header'->>'schema',"
        f"{descriptor_sql}->'coordinates'->>'dataset_schema')"
    )


def _descriptor(profile, header, tables, registration, families):
    from process.delta_dental_directory_producer import METADATA_KEY
    from process.registry_fhir_catalog_sources import PRODUCER

    source_uri, aliases = registration
    dataset_id = header["dataset_id"]
    descriptor_by_field = {
        "coordinates": {
            "source_system": "fhir",
            "source_id": aliases[0],
            "dataset_schema": tables["resource"]["schema"],
            "dataset_id": dataset_id,
            "producer_id": PRODUCER,
            "edition_id": dataset_id,
        },
        "profile": "published_normalized",
        "endpoint_id": header["endpoint_id"],
        "dataset_sha256": header["dataset_hash"],
        "source_uri": source_uri,
        "complete": header.get(METADATA_KEY) is None,
        "previous_dataset_id": header["previous_dataset_id"],
        "source_aliases": aliases,
        "native_read_profile": profile.document(),
        "admission": _receipt(header, families),
        "tables": tables,
    }
    digest = catalog_observation_descriptor_digest(descriptor_by_field)
    descriptor_by_field.update(
        accepted_receipt_id=CATALOG_OBSERVATION_CONTRACT + ":" + digest,
        accepted_receipt_sha256=digest,
    )
    return descriptor_by_field


read_fhir_catalog_observation_header = _header
read_fhir_catalog_observation_registration = _registration
collect_fhir_catalog_observation_facts = _facts
build_fhir_catalog_observation_descriptor = _descriptor
