# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Imported bindings from a named published catalog, with current manual overrides."""

import json
import re
from dataclasses import dataclass
from uuid import uuid4

from db.plan_release_storage import storage_identifier
from process.network_approved_membership_source import ApprovedMembershipSource, pin_approved_membership_source
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.registry_fhir_catalog_sources import (
    fhir_catalog_source_generation,
    is_delta_positive_catalog_descriptor,
    validate_fhir_catalog_source_descriptor,
)

_BINDING_CHECK = """, binding_check AS MATERIALIZED (
      SELECT EXISTS(SELECT FROM effective_bindings WHERE conflicting
        OR (overridden AND NOT excluded AND manual_network_key IS NULL))
        OR EXISTS(SELECT FROM approved_network_bindings GROUP BY source_key HAVING count(*)>1) AS invalid
    )"""


@dataclass(frozen=True)
class PublishedFHIRCatalogBindingScope:
    """Select immutable catalog data; the controlled importer supplies authorization."""

    metadata_generation: str
    prepared_inventory_token: str | None = None

    def __post_init__(self):
        if type(self.metadata_generation) is not str or re.fullmatch(r"[0-9a-f]{64}", self.metadata_generation) is None:
            raise ValueError("registry_imported_catalog_scope_invalid")
        if self.prepared_inventory_token is not None and (
            type(self.prepared_inventory_token) is not str
            or re.fullmatch(r"[0-9a-f]{64}", self.prepared_inventory_token) is None
        ):
            raise ValueError("registry_imported_catalog_scope_invalid")


def _document(encoded):
    return json.loads(encoded) if type(encoded) is str else encoded


async def published_fhir_catalog_bindings_sql(connection, scope, approved, coordinates, descriptor, *, control_schema):
    """Resolve the source and reject any conflicting effective binding before returning its query."""
    control, catalog = await _published_catalog_scope(
        connection, scope, approved, coordinates, descriptor, control_schema=control_schema
    )
    typed = _binding_sql(
        control, catalog, scope.metadata_generation, source_system=coordinates.source_system, typed=True
    )
    invalid = await connection.fetchval(
        "WITH " + typed + " SELECT invalid FROM binding_check", approved.approved_revision, *coordinates.sql_parameters
    )
    require_valid_catalog_bindings(invalid)
    return _binding_sql(control, catalog, scope.metadata_generation, source_system=coordinates.source_system)


async def current_catalog_descriptor(connection, scope, approved, descriptor, *, control_schema):
    """Use the catalog's own descriptor when a retained capture recorded the same edition in an older form."""
    snapshot = await _catalog_snapshot(connection, scope, approved, storage_identifier(control_schema))
    catalog = storage_identifier(snapshot["schema_name"])
    stored_rows = await connection.fetch(
        "SELECT CASE WHEN octet_length(descriptor_json::text)<=8388608 THEN descriptor_json::text END AS descriptor "
        f"FROM {catalog}.registry_fhir_catalog_source "
        "WHERE profile='published_normalized' AND descriptor_json->'coordinates'=$1::jsonb",
        json.dumps(descriptor["coordinates"]),
    )
    return _compatible_catalog_descriptor(descriptor, stored_rows)


def _compatible_catalog_descriptor(descriptor, stored_rows):
    from process.registry_imported_source_reuse import compatible_source_edition

    wanted = compatible_source_edition(descriptor)
    candidates = [_document(stored["descriptor"]) for stored in stored_rows if stored["descriptor"] is not None]
    matches = [candidate for candidate in candidates if compatible_source_edition(candidate) == wanted]
    # Zero or several matches keep the recorded descriptor, so the exact catalog check still rejects it.
    if len(matches) != 1 or matches[0] == descriptor:
        return descriptor
    return matches[0]


def require_valid_catalog_bindings(invalid):
    """Reject a conflicting or incomplete imported binding scope before its mapping can be used."""
    if invalid is not False:
        raise ValueError("registry_imported_catalog_binding_conflict")


async def published_catalog_binding_query(connection, scope, approved, coordinates, descriptor, *, control_schema):
    """Authenticate one exact source and revision for an integrated typed mapping query."""
    control, catalog = await _published_catalog_scope(
        connection, scope, approved, coordinates, descriptor, control_schema=control_schema
    )
    return _binding_sql(
        control, catalog, scope.metadata_generation, source_system=coordinates.source_system, typed=True
    )


def _validate_catalog_entry_metadata(coordinates, descriptor, entries_by_generation, allowed_statuses):
    """Verify one descriptor's coordinates and source-vector membership against the cached snapshot."""
    validated = validate_fhir_catalog_source_descriptor(descriptor)
    expected_by_field = dict(zip(coordinates.__dataclass_fields__, coordinates.sql_parameters, strict=True))
    if (
        validated["profile"] != "published_normalized"
        or (validated.get("complete") is not True and not is_delta_positive_catalog_descriptor(validated))
        or validated["coordinates"] != expected_by_field
    ):
        raise ValueError("registry_imported_catalog_source_changed")
    generation = fhir_catalog_source_generation(validated)
    matches = entries_by_generation.get(generation, ())
    if (
        len(matches) != 1
        or matches[0].get("source_id") != coordinates.source_id
        or matches[0].get("status") not in allowed_statuses
    ):
        raise ValueError("registry_imported_catalog_source_changed")
    return generation, validated


async def _batch_snapshot(connection, scope, approved, coordinate_descriptors, control_schema):
    if (
        type(scope) is not PublishedFHIRCatalogBindingScope
        or type(approved) is not ApprovedMembershipSource
        or not connection.is_in_transaction()
    ):
        raise ValueError("registry_imported_catalog_scope_invalid")
    scope.__post_init__()
    for coordinates, _descriptor in coordinate_descriptors:
        if type(coordinates) is not RegistryNetworkSourceCoordinates:
            raise ValueError("registry_imported_catalog_scope_invalid")
    current = await pin_approved_membership_source(
        connection, approved_revision=approved.approved_revision, control_schema=control_schema
    )
    if current != approved:
        raise ValueError("registry_imported_catalog_manual_map_changed")
    control = storage_identifier(control_schema)
    snapshot = await _catalog_snapshot(connection, scope, approved, control)
    vector = _document(snapshot["source_vector"])
    entries_by_generation = {}
    if type(vector) is list:
        for entry in vector:
            if type(entry) is dict and type(entry.get("source_generation")) is str:
                entries_by_generation.setdefault(entry["source_generation"], []).append(entry)
    allowed_statuses = {"current", "last_good"} if scope.prepared_inventory_token is not None else {"current"}
    return control, storage_identifier(snapshot["schema_name"]), entries_by_generation, allowed_statuses


async def resolve_published_catalog_batch(connection, scope, approved, coordinate_descriptors, *, control_schema):
    """Authenticate a batch of native catalog sources with one revision pin, snapshot read and descriptor query."""
    coordinate_descriptors = tuple(coordinate_descriptors)
    control, catalog, entries_by_generation, allowed_statuses = await _batch_snapshot(
        connection, scope, approved, coordinate_descriptors, control_schema
    )
    validated_by_generation = {}
    for coordinates, descriptor in coordinate_descriptors:
        generation, validated = _validate_catalog_entry_metadata(
            coordinates, descriptor, entries_by_generation, allowed_statuses
        )
        validated_by_generation[generation] = validated
    if validated_by_generation:
        stored_entries = await connection.fetch(
            "SELECT source_generation,"
            "CASE WHEN octet_length(descriptor_json::text)<=8388608 THEN descriptor_json::text END AS descriptor "
            f"FROM {catalog}.registry_fhir_catalog_source "
            "WHERE source_generation=ANY($1::text[]) AND profile='published_normalized'",
            list(validated_by_generation),
        )
        stored_by_generation = {entry["source_generation"]: entry["descriptor"] for entry in stored_entries}
        for generation, expected_descriptor in validated_by_generation.items():
            encoded = stored_by_generation.get(generation)
            if encoded is None or _document(encoded) != expected_descriptor:
                raise ValueError("registry_imported_catalog_source_changed")
    return control, catalog


_BATCH_BINDINGS = """WITH src_inputs AS MATERIALIZED (
      SELECT slot,source_system,source_id,dataset_schema,dataset_id,producer_id,edition_id,source_generation
      FROM unnest($2::integer[],$3::text[],$4::text[],$5::text[],$6::text[],$7::text[],$8::text[],$9::text[])
        AS s(slot,source_system,source_id,dataset_schema,dataset_id,producer_id,edition_id,source_generation)
    ), catalog_bindings AS MATERIALIZED (
      SELECT src.slot,b.binding_id,b.network_id,b.document_json,n.archived AS catalog_network_archived,
        coalesce(s.descriptor_json->'source_aliases',jsonb_build_array(s.descriptor_json->'coordinates'->'source_id')) AS source_aliases
      FROM src_inputs src
      JOIN {catalog}.registry_fhir_catalog_binding b
        ON b.metadata_generation='{metadata_generation}'
       AND b.source_id=src.source_id
       AND b.document_json->>'source_id'=src.source_id
       AND b.document_json->>'source_system'=src.source_system
       AND b.document_json->>'dataset_schema'=src.dataset_schema
       AND b.document_json->>'dataset_id'=src.dataset_id
       AND b.document_json->>'producer_id'=src.producer_id
       AND b.document_json->>'edition_id'=src.edition_id
      CROSS JOIN LATERAL (SELECT n.archived FROM {catalog}.registry_fhir_catalog_network n
        WHERE n.metadata_generation=b.metadata_generation AND n.network_id=b.network_id OFFSET 0) n
      CROSS JOIN LATERAL (SELECT s.descriptor_json FROM {catalog}.registry_fhir_catalog_source s
        WHERE s.source_generation=b.document_json->'source_scope'->>'source_generation' OFFSET 0) s
    ), manual_matches AS (
      {manual_matches}
    ), manual_bindings AS MATERIALIZED (
      SELECT manual_matches.*,max(custom_revision) OVER(PARTITION BY slot,binding_id) AS latest FROM manual_matches
    ), overrides AS MATERIALIZED (
      SELECT slot,binding_id,min(manual_id::integer) AS network_id,
        bool_or(manual_archived::boolean) AS archived,
        count(DISTINCT (manual_id,manual_archived))>1 AS conflicting
      FROM manual_bindings WHERE custom_revision=latest GROUP BY slot,binding_id
    ), effective_bindings AS MATERIALIZED (
      SELECT c.slot,{effective_document}c.document_json->>'source_key' AS source_key,
        c.document_json->'source_scope' AS source_scope,c.catalog_network_archived,
        coalesce(o.network_id,c.network_id) AS effective_network_id,
        coalesce(o.archived,false) AS excluded,coalesce(o.conflicting,false) AS conflicting,
        o.binding_id IS NOT NULL AS overridden,n.record_key AS manual_network_key,
        n.record_json->>'archived' AS network_archived
      FROM catalog_bindings c LEFT JOIN overrides o USING(slot,binding_id)
      LEFT JOIN {control}.registry_approved_record n
        ON n.approved_revision=$1 AND n.record_kind='network'
       AND n.record_key=coalesce(o.network_id,c.network_id)::text
    ), approved_network_bindings AS MATERIALIZED (
      SELECT slot,{approved_document}source_key,source_scope,effective_network_id AS network_id
      FROM effective_bindings
      WHERE NOT excluded AND NOT coalesce(network_archived::boolean,catalog_network_archived) AND NOT conflicting
    ), binding_check AS MATERIALIZED (
      SELECT EXISTS(SELECT FROM effective_bindings WHERE conflicting
        OR (overridden AND NOT excluded AND manual_network_key IS NULL))
        OR EXISTS(SELECT FROM approved_network_bindings GROUP BY slot,source_key HAVING count(*)>1) AS invalid
    )"""

_BATCH_NATIVE_SELECTION = """, wanted_defs AS MATERIALIZED (
      SELECT slot,source_key,checksum,is_aca
      FROM unnest($10::integer[],$11::text[],$12::bigint[],$13::boolean[]) AS w(slot,source_key,checksum,is_aca)
    ), selected AS MATERIALIZED (
      SELECT DISTINCT src.slot,w.source_key,a.network_id
      FROM approved_network_bindings a
      JOIN src_inputs src ON src.slot=a.slot AND a.source_scope->>'source_generation'=src.source_generation
      JOIN wanted_defs w ON w.slot=a.slot
        AND ((w.is_aca AND (a.source_scope->>'checksum_network')::bigint=w.checksum) OR NOT w.is_aca)
      WHERE NOT (SELECT invalid FROM binding_check)
    ), mapping_hashes AS (
      SELECT slot,encode(sha256(convert_to(coalesce(jsonb_agg(DISTINCT jsonb_build_array(source_key,network_id)
        ORDER BY jsonb_build_array(source_key,network_id))::text,'[]'),'UTF8')),'hex') AS mapping_sha256
      FROM selected GROUP BY slot
    )
    SELECT (SELECT invalid FROM binding_check) AS invalid,
      coalesce((SELECT jsonb_agg(jsonb_build_array(slot,source_key,network_id)) FROM selected),'[]'::jsonb)::text AS selected_json,
      coalesce((SELECT jsonb_object_agg(slot::text,mapping_sha256) FROM mapping_hashes),'{{}}'::jsonb)::text AS hashes_json"""


def _batch_manual_matches(control, *, fhir_only):
    from process.registry_binding_override_sql import binding_override_join_arms

    exact, legacy = binding_override_join_arms("m.record_json", "c.document_json", "c.source_aliases")
    select = (
        "SELECT c.slot,c.binding_id,m.record_json->>'network_id' AS manual_id,"
        "m.record_json->>'archived' AS manual_archived,m.custom_revision "
        f"FROM catalog_bindings c JOIN {control}.registry_approved_record m ON "
        "m.approved_revision=$1 AND m.record_kind='network_binding' AND "
    )
    return select + exact if fhir_only else select + exact + " UNION ALL " + select + legacy


def batch_native_binding_sql(control, catalog, metadata_generation):
    """Build one set-based SQL query resolving bindings and mapping hashes for a batch of native sources."""
    return (_BATCH_BINDINGS + _BATCH_NATIVE_SELECTION).format(
        effective_document="",
        approved_document="",
        control=control,
        catalog=catalog,
        metadata_generation=metadata_generation,
        manual_matches=_batch_manual_matches(control, fhir_only=False),
    )


@dataclass(frozen=True)
class _FHIRBindingSlot:
    relation: str
    slot: int
    scope: PublishedFHIRCatalogBindingScope
    approved: ApprovedMembershipSource
    coordinates: RegistryNetworkSourceCoordinates
    control_schema: str
    recorded_descriptor: dict
    descriptor: dict
    generation: str | None = None
    binding_count: int | None = None
    is_typed_scope_valid: bool | None = None

    def binding_sql(self, *, typed):
        """Keep the input parameters and projected columns used by direct, sampled and plan-tier mapping."""
        coords = ("source_system", "source_id", "dataset_schema", "dataset_id", "producer_id", "edition_id")
        match = " AND ".join(f"document_json->>'{field}'=${offset}::text" for offset, field in enumerate(coords, 2))
        fields = _approved_fields(typed)
        return (
            f"approved_network_bindings AS MATERIALIZED (SELECT {fields} FROM {self.relation} "
            f"WHERE slot={self.slot} AND $1::bigint={self.approved.approved_revision} AND {match})"
            + (", binding_check AS (SELECT false AS invalid)" if typed else "")
        )


def require_fhir_binding_slot(slot, scope, approved, coordinates, descriptor, control_schema):
    """A prepared slot can supply bindings only for the exact published input that produced it."""
    if (
        type(slot) is not _FHIRBindingSlot
        or (scope, approved, coordinates, control_schema)
        != (slot.scope, slot.approved, slot.coordinates, slot.control_schema)
        or descriptor not in (slot.recorded_descriptor, slot.descriptor)
    ):
        raise ValueError("registry_imported_catalog_source_changed")


async def _batch_fhir_descriptors(connection, catalog, coordinate_descriptors, entries_by_generation, statuses):
    candidates = [[] for _ in coordinate_descriptors]
    rows = await connection.fetch(
        "SELECT (w.ordinal-1)::integer AS slot,s.source_generation,"
        "CASE WHEN octet_length(s.descriptor_json::text)<=8388608 THEN s.descriptor_json::text END AS descriptor "
        "FROM unnest($1::jsonb[]) WITH ORDINALITY w(coordinates,ordinal) "
        f"JOIN {catalog}.registry_fhir_catalog_source s ON s.profile='published_normalized' "
        "AND s.descriptor_json->'coordinates'=w.coordinates",
        [json.dumps(descriptor["coordinates"]) for _, descriptor in coordinate_descriptors],
    )
    for row in rows:
        candidates[row["slot"]].append(row)
    resolved_editions = []
    for (coordinates, recorded), stored in zip(coordinate_descriptors, candidates, strict=True):
        descriptor = _compatible_catalog_descriptor(recorded, stored)
        generation, validated = _validate_catalog_entry_metadata(
            coordinates, descriptor, entries_by_generation, statuses
        )
        matching_rows = [row for row in stored if row["source_generation"] == generation]
        if len(matching_rows) != 1 or _document(matching_rows[0]["descriptor"]) != validated:
            raise ValueError("registry_imported_catalog_source_changed")
        resolved_editions.append((generation, descriptor))
    return resolved_editions


async def _drop_binding_batch_when_idle(connection, relation: str) -> None:
    import logging

    import asyncpg

    if not isinstance(connection, asyncpg.Connection) or connection.is_closed():
        return
    if connection.is_in_transaction():
        logging.getLogger(__name__).warning("binding_batch_cleanup_skipped reason=connection_in_transaction")
        return
    await connection.execute("DROP TABLE IF EXISTS " + relation)


async def drop_published_fhir_binding_slots(connection, slots, *, suppress_errors: bool = False) -> None:
    """Drop the shared temporary binding batch relation backing prepared FHIR binding slots."""
    import contextlib

    import asyncpg

    from process.uhc_flex_practitioner_async_safety import drain_operation

    relations = {slot.relation for slot in slots if type(slot) is _FHIRBindingSlot}
    for relation in sorted(relations):
        if suppress_errors:
            with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
                await drain_operation(
                    connection.execute("DROP TABLE IF EXISTS " + relation), preserve_cancellation=True
                )
        else:
            await drain_operation(connection.execute("DROP TABLE IF EXISTS " + relation), preserve_cancellation=True)


async def _populate_binding_batch_table(
    connection, relation: str, sql: str, approved_revision: int, arguments, *, is_pinned: bool
):
    lifetime = "" if is_pinned else " ON COMMIT DROP"
    async with connection.transaction():
        await connection.execute(
            f"CREATE TEMP TABLE {relation}(slot integer,binding_id uuid,document_json jsonb,source_key text,"
            f"source_scope jsonb,source_generation text,effective_network_id integer){lifetime}"
        )
        counts = await connection.fetchrow(
            sql + f", stored AS (INSERT INTO {relation} "
            "SELECT slot,binding_id,document_json,source_key,source_scope,source_scope->>'source_generation',network_id "
            "FROM approved_network_bindings WHERE NOT (SELECT invalid FROM binding_check) RETURNING 1) "
            "SELECT invalid,(SELECT count(*) FROM stored) AS stored_rows,"
            "(SELECT count(*) FROM approved_network_bindings) AS approved_rows FROM binding_check",
            approved_revision,
            *arguments,
        )
        require_valid_catalog_bindings(counts["invalid"])
        if counts["stored_rows"] != counts["approved_rows"]:
            raise ValueError("registry_imported_catalog_binding_count")
        await connection.execute(f"CREATE INDEX ON {relation}(slot,source_key,source_generation)")
        await connection.execute(f"ANALYZE {relation}")
        slot_summaries = await connection.fetch(
            "SELECT s.slot,count(b.slot)::bigint AS binding_count,"
            "coalesce(bool_and(coalesce("
            "b.source_scope=jsonb_build_object('organization_id',b.source_key,'source_generation',s.expected_generation),"
            "false)) FILTER (WHERE b.slot IS NOT NULL),true) AS is_typed_scope_valid "
            "FROM unnest($1::integer[],$2::text[]) AS s(slot,expected_generation) "
            f"LEFT JOIN {relation} b ON b.slot=s.slot "
            "GROUP BY s.slot",
            arguments[0],
            arguments[7],
        )
    return {
        int(entry["slot"]): (int(entry["binding_count"]), bool(entry["is_typed_scope_valid"]))
        for entry in slot_summaries
    }


async def prepare_published_fhir_binding_slots(connection, scope, approved, coordinate_descriptors, *, control_schema):
    """Resolve compatible FHIR editions and their effective bindings once in the mapping transaction."""
    from process.network_phase_transactions import (
        is_phase_pinned,
        register_phase_rollback_cleanup,
        register_post_phase_cleanup,
    )

    coordinate_descriptors = tuple(coordinate_descriptors)
    control, catalog, entries, statuses = await _batch_snapshot(
        connection, scope, approved, coordinate_descriptors, control_schema
    )
    if any(coords.source_system != "fhir" for coords, _ in coordinate_descriptors):
        raise ValueError("registry_imported_catalog_scope_invalid")
    resolved = await _batch_fhir_descriptors(connection, catalog, coordinate_descriptors, entries, statuses)
    relation = "pg_temp." + storage_identifier("fhir_binding_batch_" + uuid4().hex)
    arguments = tuple([] for _ in range(8))
    for slot, ((coords, _recorded), (generation, _descriptor)) in enumerate(
        zip(coordinate_descriptors, resolved, strict=True)
    ):
        for column, field_value in zip(arguments, (slot, *coords.sql_parameters, generation), strict=True):
            column.append(field_value)
    sql = _BATCH_BINDINGS.format(
        control=control,
        catalog=catalog,
        metadata_generation=scope.metadata_generation,
        manual_matches=_batch_manual_matches(control, fhir_only=True),
        effective_document="c.binding_id,c.document_json,",
        approved_document="binding_id,document_json,",
    )
    is_pinned = is_phase_pinned(connection)
    summary_by_slot = await _populate_binding_batch_table(
        connection, relation, sql, approved.approved_revision, arguments, is_pinned=is_pinned
    )
    if is_pinned:

        async def _cleanup_batch_table() -> None:
            await _drop_binding_batch_when_idle(connection, relation)

        register_phase_rollback_cleanup(connection, _cleanup_batch_table)
        register_post_phase_cleanup(connection, _cleanup_batch_table)
    return [
        _FHIRBindingSlot(
            relation,
            slot,
            scope,
            approved,
            coords,
            control_schema,
            recorded,
            descriptor,
            generation=generation,
            binding_count=summary_by_slot[slot][0],
            is_typed_scope_valid=summary_by_slot[slot][1],
        )
        for slot, ((coords, recorded), (generation, descriptor)) in enumerate(
            zip(coordinate_descriptors, resolved, strict=True)
        )
    ]


async def _published_catalog_scope(connection, scope, approved, coordinates, descriptor, *, control_schema):
    if (
        type(scope) is not PublishedFHIRCatalogBindingScope
        or type(approved) is not ApprovedMembershipSource
        or type(coordinates) is not RegistryNetworkSourceCoordinates
        or not connection.is_in_transaction()
    ):
        raise ValueError("registry_imported_catalog_scope_invalid")
    scope.__post_init__()
    descriptor = validate_fhir_catalog_source_descriptor(descriptor)
    if (
        descriptor["profile"] != "published_normalized"
        or (descriptor.get("complete") is not True and not is_delta_positive_catalog_descriptor(descriptor))
        or descriptor["coordinates"]
        != dict(zip(coordinates.__dataclass_fields__, coordinates.sql_parameters, strict=True))
    ):
        raise ValueError("registry_imported_catalog_source_changed")
    current = await pin_approved_membership_source(
        connection, approved_revision=approved.approved_revision, control_schema=control_schema
    )
    if current != approved:
        raise ValueError("registry_imported_catalog_manual_map_changed")
    control = storage_identifier(control_schema)
    snapshot = await _catalog_snapshot(connection, scope, approved, control)
    generation = fhir_catalog_source_generation(descriptor)
    vector = _document(snapshot["source_vector"])
    matches = (
        [entry for entry in vector if type(entry) is dict and entry.get("source_generation") == generation]
        if type(vector) is list
        else []
    )
    statuses = {"current", "last_good"} if scope.prepared_inventory_token is not None else {"current"}
    if (
        len(matches) != 1
        or matches[0].get("source_id") != coordinates.source_id
        or matches[0].get("status") not in statuses
    ):
        raise ValueError("registry_imported_catalog_source_changed")
    catalog = storage_identifier(snapshot["schema_name"])
    native = await connection.fetchval(
        f"SELECT CASE WHEN octet_length(descriptor_json::text)<=8388608 THEN descriptor_json::text END "
        f"FROM {catalog}.registry_fhir_catalog_source WHERE source_generation=$1 AND profile='published_normalized'",
        generation,
    )
    if native is None or _document(native) != descriptor:
        raise ValueError("registry_imported_catalog_source_changed")
    return control, catalog


def _override_match(source_system):
    from process.registry_binding_override_sql import binding_override_identity_sql

    override_identity = binding_override_identity_sql("m.record_json", "c.document_json", "c.source_aliases")
    if source_system == "fhir":
        # FHIR exact and alias overrides both require the same key. Expose it as a hashable join condition.
        override_identity = "m.record_json->>'source_key'=c.document_json->>'source_key' AND " + override_identity
    return override_identity


def _approved_fields(typed):
    return (
        "source_key,source_scope,effective_network_id AS network_id"
        if typed
        else """binding_id::text AS record_key,(document_json->>'revision')::bigint AS record_revision,
        $1::bigint AS custom_revision,
        (document_json-'source_scope')||jsonb_build_object('network_id',effective_network_id,
          'source_scope_json',document_json->'source_scope','archived',false) AS record_json,
        effective_network_id AS network_id,effective_network_id::text AS approved_network_key"""
    )


def _binding_sql(control, catalog, metadata_generation, *, source_system=None, typed=False):
    """Resolve exact and alias overrides for one source, retaining full approved records for document readers."""
    catalog_fields = "b.binding_id,b.network_id,b.document_json" if typed else "b.*"
    manual_fields = (
        "m.record_json->>'network_id' AS manual_id,m.record_json->>'archived' AS manual_archived"
        if typed
        else "m.record_json"
    )
    manual_id = "manual_id" if typed else "(record_json->>'network_id')"
    manual_archived = "manual_archived" if typed else "(record_json->>'archived')"
    manual_network = "n.record_json->>'archived' AS network_archived" if typed else "n.record_json AS manual_network"
    network_archived = "network_archived" if typed else "(manual_network->>'archived')"
    effective_fields = (
        "c.document_json->>'source_key' AS source_key,c.document_json->'source_scope' AS source_scope,"
        "c.catalog_network_archived"
        if typed
        else "c.*"
    )
    # Keep catalog lookups keyed by each selected binding when the JSON scope predicates underestimate its size.
    override_identity = _override_match(source_system)
    approved_fields = _approved_fields(typed)
    bindings = f"""catalog_bindings AS MATERIALIZED (
      SELECT {catalog_fields},n.archived AS catalog_network_archived,coalesce(s.descriptor_json->'source_aliases',jsonb_build_array(s.descriptor_json->'coordinates'->'source_id')) AS source_aliases
      FROM {catalog}.registry_fhir_catalog_binding b
      CROSS JOIN LATERAL (SELECT n.archived FROM {catalog}.registry_fhir_catalog_network n
        WHERE n.metadata_generation=b.metadata_generation AND n.network_id=b.network_id OFFSET 0) n
      CROSS JOIN LATERAL (SELECT s.descriptor_json FROM {catalog}.registry_fhir_catalog_source s
        WHERE s.source_generation=b.document_json->'source_scope'->>'source_generation' OFFSET 0) s
      WHERE b.metadata_generation='{metadata_generation}'
        AND b.document_json->>'source_system'=$2 AND b.source_id=$3
        AND b.document_json->>'dataset_schema'=$4 AND b.document_json->>'dataset_id'=$5
        AND b.document_json->>'producer_id'=$6 AND b.document_json->>'edition_id'=$7
    ), manual_bindings AS MATERIALIZED (
      SELECT c.binding_id,{manual_fields},m.custom_revision,
        max(m.custom_revision) OVER(PARTITION BY c.binding_id) AS latest
      FROM catalog_bindings c JOIN {control}.registry_approved_record m
        ON m.approved_revision=$1 AND m.record_kind='network_binding'
        AND {override_identity}
    ), overrides AS MATERIALIZED (
      SELECT binding_id,min({manual_id}::integer) AS network_id,
        bool_or({manual_archived}::boolean) AS archived,
        count(DISTINCT ({manual_id},{manual_archived}))>1 AS conflicting
      FROM manual_bindings WHERE custom_revision=latest GROUP BY binding_id
    ), effective_bindings AS MATERIALIZED (
      SELECT {effective_fields},coalesce(o.network_id,c.network_id) AS effective_network_id,
        coalesce(o.archived,false) AS excluded,coalesce(o.conflicting,false) AS conflicting,
        o.binding_id IS NOT NULL AS overridden,
        n.record_key AS manual_network_key,{manual_network}
      FROM catalog_bindings c LEFT JOIN overrides o USING(binding_id)
      LEFT JOIN {control}.registry_approved_record n
        ON n.approved_revision=$1 AND n.record_kind='network'
        AND n.record_key=coalesce(o.network_id,c.network_id)::text
    ), approved_network_bindings AS MATERIALIZED (
      SELECT {approved_fields}
      FROM effective_bindings WHERE NOT excluded
        AND NOT coalesce({network_archived}::boolean,catalog_network_archived)
        AND NOT conflicting
    )"""
    return bindings + _BINDING_CHECK if typed else bindings


async def _catalog_snapshot(connection, scope, approved, control):
    prepared = scope.prepared_inventory_token
    publication = (
        "published_at IS NOT NULL" if prepared is None else "accounting_json->'imported_source_inventory'->>'token'=$2"
    )
    snapshot = await connection.fetchrow(
        f"SELECT schema_name,metadata_approved_revision,CASE WHEN octet_length(source_vector_json::text)<=1048576 "
        f"THEN source_vector_json::text END AS source_vector FROM {control}.registry_fhir_catalog_snapshot "
        "WHERE metadata_generation=$1 AND " + publication,
        scope.metadata_generation,
        *((prepared,) if prepared is not None else ()),
    )
    if (
        snapshot is None
        or type(snapshot["schema_name"]) is not str
        or re.fullmatch(r"fhir_catalog_[0-9a-f]{32}", snapshot["schema_name"]) is None
        or type(snapshot["metadata_approved_revision"]) is not int
        or not 0 <= snapshot["metadata_approved_revision"] <= approved.approved_revision
        or snapshot["source_vector"] is None
    ):
        raise ValueError("registry_imported_catalog_unpublished")
    return snapshot
