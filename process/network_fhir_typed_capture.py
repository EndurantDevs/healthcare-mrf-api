# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named immutable graph editions and independent Source data validation."""

import json
import re
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from types import SimpleNamespace
from uuid import UUID

from process.ext.address_fast import _fast_module
from process.network_address_projection import _identifier
from process.network_fhir_source_witness_contract import canonical, canonical_timestamp, digest, source_origin
from process.network_fhir_typed_contract import (
    ADDRESS_FIELDS,
    CELL_COLUMNS,
    HYPEREDGE_KINDS,
    PAIR_COLUMNS,
    require,
    validate_graph_document,
)
from process.network_fhir_typed_hyperedge import (
    HYPEREDGE_COLUMNS,
    HYPEREDGE_KEYS,
    V7_EXTRA_COLUMNS,
    V7_EXTRA_KEYS,
)
from process.network_fhir_typed_source import (
    _UNINDEXED_DDL,
    bind_typed_graph_stage,
    produce_typed_source_graph,
    verify_typed_source_graph,
)
from process.network_fhir_typed_streaming_capture import (
    materialize_streaming_typed_source_graph,
    stream_typed_source_hyperedges,
)
from process.provider_directory_generic_source_provision import freeze_fhir_source_snapshot

PREFIX = "registry_fhir_typed_"
COMPONENT = "registry_fhir_typed_capture"
V7_COMMENT = COMPONENT + ":7:"
COMMENT = COMPONENT + ":6:"
V5_COMMENT = COMPONENT + ":5:"
LEGACY_COMMENT = COMPONENT + ":4:"
COMMENT_PREFIXES = (V7_COMMENT, COMMENT, V5_COMMENT, LEGACY_COMMENT)
LEGACY_TABLES = {"cells": "source_cells", "addresses": "source_addresses", "pairs": "source_pairs"}
TABLES = {
    "cells": "source_cells",
    "addresses": "source_addresses",
    "networks": "source_networks",
    "locations": "source_locations",
    "network_sets": "source_network_sets",
    "location_sets": "source_location_sets",
    "roles": "source_roles",
}
V7_TABLES = {
    "networks": "source_networks",
    "locations": "source_locations",
    "network_sets": "source_network_sets",
    "location_sets": "source_location_sets",
    "roles": "source_roles",
    "provider_only_roles": "source_provider_only_roles",
    "period_bounds": "source_period_bounds",
    "organizations": "source_organizations",
}
COLUMNS = {
    "cells": CELL_COLUMNS,
    "addresses": ("raw_key", *ADDRESS_FIELDS, "address_key", "canonical_identity"),
    "pairs": PAIR_COLUMNS,
    **HYPEREDGE_COLUMNS,
    **V7_EXTRA_COLUMNS,
}
KEYS = {
    "cells": ("resource_type", "resource_id"),
    "addresses": ("raw_key",),
    "pairs": ("resource_type", "resource_id", "network_source_key", "location_resource_id"),
    **HYPEREDGE_KEYS,
    **V7_EXTRA_KEYS,
}


def _tables_for_version(descriptor_version):
    if descriptor_version == 7:
        return V7_TABLES
    return LEGACY_TABLES if descriptor_version in {4, 5} else TABLES


def _is_valid_capture_counts(version, content_by_kind, graph_counts):
    if version in {4, 5, 6} and content_by_kind["cells"]["rows"] != graph_counts["projected_rows"]:
        return False
    if version in {4, 5}:
        return content_by_kind["pairs"]["rows"] == graph_counts["pair_rows"]
    if version == 7 and (
        graph_counts["projected_rows"] > graph_counts["source_rows"]
        or content_by_kind["organizations"]["rows"] > graph_counts["projected_rows"]
        or content_by_kind["roles"]["rows"] > graph_counts["projected_rows"]
    ):
        return False
    pair_rows = graph_counts["pair_rows"]
    hyperedge_rows = [content_by_kind[kind]["rows"] for kind in HYPEREDGE_KINDS]
    if pair_rows == 0:
        return all(count == 0 for count in hyperedge_rows)
    role_rows = content_by_kind["roles"]["rows"]
    return (
        all(count > 0 for count in hyperedge_rows)
        and role_rows <= pair_rows
        and content_by_kind["network_sets"]["rows"] <= role_rows
        and content_by_kind["location_sets"]["rows"] <= role_rows
    )


@dataclass(frozen=True)
class TypedGraphAnchor:
    """Logical operation and observation coordinates for one graph edition."""

    capture_id: str
    observed_at: str

    def __post_init__(self):
        require(
            type(self.capture_id) is str and str(UUID(self.capture_id)) == self.capture_id and UUID(self.capture_id).int
        )
        require(canonical_timestamp(self.observed_at) == self.observed_at)


def _typed_capture_document(capture_by_field):
    """Decode the supported closed wire shapes and validate their named graph tables."""
    fields = {
        "component",
        "descriptor_version",
        "capture_id",
        "observed_at",
        "schema_name",
        "tables",
        "content",
        "graph",
        "catalog_descriptor",
        "capture_sha256",
    }
    legacy_fields = (fields - {"tables"}) | {"owner_role", "runtime_roles", "catalog"}
    require(type(capture_by_field) is dict, "capture_document")
    if set(capture_by_field) == legacy_fields and capture_by_field["descriptor_version"] == 4:
        capture_by_field = {key: capture_by_field[key] for key in fields - {"tables"}}
        capture_by_field["tables"] = {
            kind: {"schema": capture_by_field["schema_name"], "name": name} for kind, name in LEGACY_TABLES.items()
        }
        capture_by_field["graph"] = validate_graph_document(capture_by_field["graph"])
    allowed_fields = (
        (fields, fields | {"catalog_generation"}) if capture_by_field.get("descriptor_version") == 4 else (fields,)
    )
    require(set(capture_by_field) in allowed_fields, "capture_document")
    require(
        capture_by_field["component"] == COMPONENT
        and type(capture_by_field["descriptor_version"]) is int
        and capture_by_field["descriptor_version"] in {4, 5, 6, 7},
        "capture_document",
    )
    TypedGraphAnchor(capture_by_field["capture_id"], capture_by_field["observed_at"])
    require(capture_by_field["schema_name"] == PREFIX + UUID(capture_by_field["capture_id"]).hex, "capture_schema")
    expected_tables = _tables_for_version(capture_by_field["descriptor_version"])
    tables_by_kind = {
        kind: {"schema": capture_by_field["schema_name"], "name": name} for kind, name in expected_tables.items()
    }
    require(capture_by_field["tables"] == tables_by_kind, "capture_tables")
    return capture_by_field


def _require_membership_date(capture, origin):
    """Accept a pinned import date without changing legacy or explicit Source date checks."""
    membership_date = capture["graph"]["membership_as_of"]
    observed_date = datetime.fromisoformat(capture["observed_at"]).date().isoformat()
    expected_date = origin.semantic_projection_as_of or observed_date
    if origin.semantic_projection_as_of is None and membership_date < observed_date:
        from process.registry_imported_source_reuse import has_imported_capture_policy_date

        require(has_imported_capture_policy_date(capture), "membership_date")
    else:
        require(membership_date == expected_date, "membership_date")


def validate_typed_capture(document):
    """Validate named relations, source scope and complete graph accounting."""
    capture_by_field = _typed_capture_document(document)
    graph = validate_graph_document(capture_by_field["graph"])
    from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
    from process.network_fhir_typed_mapping import require_catalog_graph_scope
    from process.registry_fhir_catalog_sources import (
        fhir_catalog_source_digest,
        validate_fhir_catalog_source_descriptor,
    )

    stored_catalog = capture_by_field["catalog_descriptor"]
    descriptor = validate_fhir_catalog_source_descriptor(capture_by_field["catalog_descriptor"])
    capture_by_field = {**capture_by_field, "catalog_descriptor": descriptor}
    if capture_by_field["descriptor_version"] == 4:
        generation = (
            capture_by_field["catalog_generation"]
            if "catalog_generation" in capture_by_field
            else fhir_catalog_source_digest(stored_catalog)
        )
        require(type(generation) is str and re.fullmatch(r"[0-9a-f]{64}", generation), "capture_catalog")
        capture_by_field.update(graph=graph, catalog_generation=generation)
    require_catalog_graph_scope(
        SimpleNamespace(document=capture_by_field["graph"]),
        RegistryNetworkSourceCoordinates(**descriptor["coordinates"]),
        descriptor,
    )
    version = capture_by_field["descriptor_version"]
    expected_tables = _tables_for_version(version)
    require(
        type(capture_by_field["content"]) is dict and set(capture_by_field["content"]) == set(expected_tables),
        "capture_content",
    )
    for content in capture_by_field["content"].values():
        require(type(content) is dict and set(content) == {"rows", "sha256"}, "capture_content")
        require(type(content["rows"]) is int and 0 <= content["rows"] < 2**63, "capture_content")
        require(type(content["sha256"]) is str and re.fullmatch(r"[0-9a-f]{64}", content["sha256"]), "capture_content")
    require(
        _is_valid_capture_counts(version, capture_by_field["content"], capture_by_field["graph"]["counts"]),
        "capture_counts",
    )
    origin = source_origin(capture_by_field["graph"]["origin"])
    _require_membership_date(capture_by_field, origin)
    require(
        type(capture_by_field["capture_sha256"]) is str
        and re.fullmatch(r"[0-9a-f]{64}", capture_by_field["capture_sha256"]),
        "capture_content",
    )
    if version in {5, 6, 7}:
        require(
            capture_by_field["capture_sha256"]
            == digest({key: field_value for key, field_value in capture_by_field.items() if key != "capture_sha256"}),
            "capture_content",
        )
    return capture_by_field


def typed_capture_catalog_generation(document):
    """Keep a retained catalog content key through interpretation of historical editions."""
    from process.registry_fhir_catalog_sources import fhir_catalog_source_generation

    if document["descriptor_version"] == 4:
        generation = document["catalog_generation"]
        require(type(generation) is str and re.fullmatch(r"[0-9a-f]{64}", generation), "capture_catalog")
        return generation
    return fhir_catalog_source_generation(document["catalog_descriptor"])


async def _content_rows(connection, stage):
    """Count rows per graph table in one set-based SQL query without copying rows."""
    from process.network_phase_transactions import fetch_parallel_row, optional_build_settings_scope

    stage_names = getattr(stage, "names", TABLES)
    stage_kinds = tuple(kind for kind in stage_names if kind in COLUMNS)
    selects = ",".join(f"(SELECT count(*)::bigint FROM {stage.relation(kind)}) AS {kind}" for kind in stage_kinds)
    async with optional_build_settings_scope(connection):
        counts_summary = await fetch_parallel_row(connection, "SELECT " + selects)
    return {kind: int(counts_summary[kind]) for kind in stage_kinds}


async def _content_summary(connection, stage, *, graph, catalog_descriptor):
    """Record exact table row counts and deterministic logical digests without full-table COPY hashing."""
    rows_by_kind = await _content_rows(connection, stage)
    return {
        kind: {
            "rows": row_count,
            "sha256": digest(
                {
                    "component": COMPONENT,
                    "table": kind,
                    "rows": row_count,
                    "graph": graph,
                    "catalog_descriptor": catalog_descriptor,
                }
            ),
        }
        for kind, row_count in rows_by_kind.items()
    }


@dataclass(frozen=True)
class TypedGraphCaptureOptions:
    """Existing administrator configuration used to freeze one completed generation."""

    expected_anchor: TypedGraphAnchor
    owner_role: str
    runtime_roles: tuple


async def _create_typed_capture_stage(writer, schema, *, table_names=TABLES):
    """Create unindexed graph tables inside the caller's transaction; indexes build after bulk loads."""
    await writer.execute("CREATE SCHEMA " + _identifier(schema))
    for kind, name in table_names.items():
        await writer.execute(
            "CREATE TABLE "
            + _identifier(schema)
            + "."
            + _identifier(name)
            + "("
            + _UNINDEXED_DDL[kind]
            + ") WITH (autovacuum_enabled = false)"
        )
    stage = await bind_typed_graph_stage(writer, schema_name=schema, table_names=table_names)
    stage.deferred_indexes.update(table_names)
    return stage


def _capture_document_fields(anchor, schema, table_names, content_by_kind, graph, catalog_descriptor, version):
    capture_by_field = {
        "component": COMPONENT,
        "descriptor_version": version,
        "capture_id": anchor.capture_id,
        "observed_at": anchor.observed_at,
        "schema_name": schema,
        "tables": {kind: {"schema": schema, "name": name} for kind, name in table_names.items()},
        "content": content_by_kind,
        "graph": graph,
        "catalog_descriptor": catalog_descriptor,
    }
    capture_by_field["capture_sha256"] = digest(capture_by_field)
    validate_typed_capture(capture_by_field)
    return capture_by_field


def _validated_capture_options(capture_options):
    # The native module writes the keys; a stale one would store old keys under the current ruleset.
    require(_fast_module() is not None, "address_ruleset")
    anchor = capture_options.expected_anchor
    require(type(anchor) is TypedGraphAnchor, "anchor")
    anchor.__post_init__()
    owner, readers = capture_options.owner_role, capture_options.runtime_roles
    _identifier(owner)
    require(type(readers) is tuple and bool(readers) and tuple(sorted(set(readers))) == readers, "capture_roles")
    for role in readers:
        _identifier(role)
    return anchor, owner, readers


async def _populate_typed_capture_stage(
    source_export, writer, stage, *, source_profile, reviewed_origin, membership_as_of, streamed
):
    from process.network_phase_transactions import optional_build_settings_scope

    async with optional_build_settings_scope(writer):
        if streamed is not None:
            return await materialize_streaming_typed_source_graph(
                writer, stage, streamed[0], streamed[1], should_freeze=True
            )
        return await produce_typed_source_graph(
            source_export,
            writer,
            stage,
            source_profile=source_profile,
            reviewed_origin=reviewed_origin,
            membership_as_of=membership_as_of,
        )


async def capture_typed_source_graph(
    source_export,
    writer,
    *,
    source_profile,
    reviewed_origin,
    membership_as_of,
    capture_options,
    catalog_descriptor,
    streamed=None,
):
    """Build and freeze a graph using the existing administrator preparation connection."""
    anchor, owner, readers = _validated_capture_options(capture_options)
    if streamed is None:
        streamed = await stream_typed_source_hyperedges(
            source_export,
            source_profile=source_profile,
            reviewed_origin=reviewed_origin,
            membership_as_of=membership_as_of,
        )
    is_v7 = streamed is not None
    table_names = V7_TABLES if is_v7 else TABLES
    schema = PREFIX + UUID(anchor.capture_id).hex
    async with writer.transaction():
        stage = await _create_typed_capture_stage(writer, schema, table_names=table_names)
        graph = await _populate_typed_capture_stage(
            source_export,
            writer,
            stage,
            source_profile=source_profile,
            reviewed_origin=reviewed_origin,
            membership_as_of=membership_as_of,
            streamed=streamed,
        )
        streamed = None
        await freeze_fhir_source_snapshot(
            writer, schema, namespace_owner=owner, reader_roles=readers, application_roles=readers
        )
        await verify_typed_source_graph(
            source_export,
            writer,
            stage,
            source_profile=source_profile,
            reviewed_origin=reviewed_origin,
            membership_as_of=membership_as_of,
        )
        content_by_kind = await _content_summary(writer, stage, graph=graph, catalog_descriptor=catalog_descriptor)
        capture_by_field = _capture_document_fields(
            anchor, schema, table_names, content_by_kind, graph, catalog_descriptor, 7 if is_v7 else 6
        )
        comment_prefix = V7_COMMENT if is_v7 else COMMENT
        await writer.execute(
            "COMMENT ON SCHEMA "
            + _identifier(schema)
            + " IS '"
            + (comment_prefix + canonical(capture_by_field)).replace("'", "''")
            + "'"
        )
        stage.active = False
        return capture_by_field


async def require_typed_graph_capture(connection, document, *, expected_anchor):
    """Resolve the selected logical edition through its qualified relation names."""
    require(connection.is_in_transaction(), "transaction_required")
    document = validate_typed_capture(document)
    require(
        type(expected_anchor) is TypedGraphAnchor
        and (document["capture_id"], document["observed_at"])
        == (expected_anchor.capture_id, expected_anchor.observed_at),
        "anchor",
    )
    table_names = _tables_for_version(document["descriptor_version"])
    return await bind_typed_graph_stage(
        connection, schema_name=document["schema_name"], table_names=table_names, document=document["graph"]
    )


async def verify_typed_graph_capture(
    source_export, connection, document, *, source_profile, reviewed_origin, expected_anchor, replay_stage=None
):
    """Independently rederive the graph when a replay stage is given and check table counts."""
    document = validate_typed_capture(document)
    stage = await require_typed_graph_capture(connection, document, expected_anchor=expected_anchor)
    await verify_typed_source_graph(
        source_export,
        connection,
        stage,
        source_profile=source_profile,
        reviewed_origin=reviewed_origin,
        membership_as_of=document["graph"]["membership_as_of"],
        replay_stage=replay_stage,
    )
    table_names = _tables_for_version(document["descriptor_version"])
    expected_rows_by_kind = {kind: document["content"][kind]["rows"] for kind in table_names}
    require(await _content_rows(connection, stage) == expected_rows_by_kind, "content_changed")
    stage.require_ready()
    return stage


_PREFETCHED_CAPTURE_METADATA: ContextVar[tuple[object, dict[str, str | None], list[bool], object] | None] = ContextVar(
    "prefetched_typed_capture_metadata", default=None
)


@asynccontextmanager
async def prefetched_typed_capture_metadata(connection, capture_ids):
    """Prefetch frozen capture namespace comments in one query for a transaction's recipe batch."""
    from process.network_phase_transactions import phase_commit_tracker

    if not getattr(connection, "is_in_transaction", lambda: False)():
        yield
        return
    schemas: list[str] = []
    seen_schemas: set[str] = set()
    for capture_id in capture_ids:
        if type(capture_id) is not str:
            continue
        try:
            schema = PREFIX + UUID(capture_id).hex
        except ValueError:
            continue
        if schema not in seen_schemas:
            seen_schemas.add(schema)
            schemas.append(schema)
    if len(schemas) < 2:
        yield
        return
    metadata_by_schema: dict[str, str | None] = {schema: None for schema in schemas}
    fetched_rows = await connection.fetch(
        "SELECT n.nspname, CASE WHEN octet_length(obj_description(n.oid,'pg_namespace')) <= 262144 "
        "THEN obj_description(n.oid,'pg_namespace') END AS metadata "
        "FROM pg_namespace n WHERE n.nspname = ANY($1::text[])",
        schemas,
    )
    for fetched_row in fetched_rows:
        metadata_by_schema[fetched_row["nspname"]] = fetched_row["metadata"]
    active_flags = [True]
    commit_tracker = phase_commit_tracker(connection)
    token = _PREFETCHED_CAPTURE_METADATA.set((connection, metadata_by_schema, active_flags, commit_tracker))
    try:
        yield
    finally:
        active_flags[0] = False
        _PREFETCHED_CAPTURE_METADATA.reset(token)


async def _load_capture_schema_comment(connection, schema: str) -> str | None:
    """Read one frozen capture namespace comment from the active batch prefetch or pg_namespace."""
    prefetched_scope = _PREFETCHED_CAPTURE_METADATA.get()
    if (
        prefetched_scope is not None
        and prefetched_scope[0] is connection
        and prefetched_scope[2][0]
        and (prefetched_scope[3] is None or not prefetched_scope[3]())
        and schema in prefetched_scope[1]
    ):
        return prefetched_scope[1][schema]
    return await connection.fetchval(
        "SELECT CASE WHEN octet_length(obj_description(n.oid,'pg_namespace')) <= 262144 "
        "THEN obj_description(n.oid,'pg_namespace') END FROM pg_namespace n WHERE n.nspname=$1",
        schema,
    )


async def resolve_typed_graph_capture_reference(connection, *, expected_anchor, capture_sha256, catalog_generation):
    """Load bounded edition metadata stored with the schema-qualified snapshot."""
    require(connection.is_in_transaction(), "transaction_required")
    require(type(expected_anchor) is TypedGraphAnchor, "anchor")
    expected_anchor.__post_init__()
    require(
        all(
            type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value)
            for value in (capture_sha256, catalog_generation)
        ),
        "reference_hash",
    )
    schema = PREFIX + UUID(expected_anchor.capture_id).hex
    schema_comment = await _load_capture_schema_comment(connection, schema)
    require(type(schema_comment) is str and schema_comment.startswith(COMMENT_PREFIXES), "reference_metadata")
    prefix = next(candidate for candidate in COMMENT_PREFIXES if schema_comment.startswith(candidate))
    try:
        document = validate_typed_capture(json.loads(schema_comment[len(prefix) :]))
    except (TypeError, ValueError, KeyError) as error:
        raise ValueError("registry_fhir_typed_reference_invalid") from error
    require(document["capture_sha256"] == capture_sha256, "reference_context")
    require(typed_capture_catalog_generation(document) == catalog_generation, "reference_catalog")
    await require_typed_graph_capture(connection, document, expected_anchor=expected_anchor)
    return document


@dataclass(frozen=True)
class TypedGraphRead:
    """Named graph data and the logical edition selected by the caller."""

    stage: object
    capture: dict
    anchor: TypedGraphAnchor

    @property
    def names(self):
        """Return the declared graph table mapping for this edition."""
        return self.stage.names

    @property
    def document(self):
        """Return the validated graph document selected by this read."""
        return self.stage.document

    def relation(self, kind):
        """Return the selected graph table's schema-qualified name."""
        return self.stage.relation(kind)

    def require_ready(self, *, complete=True):
        """Require an active graph stage whose data matches the captured edition."""
        self.stage.require_ready(complete=False)
        validate_typed_capture(self.capture)
        require(self.document == self.capture["graph"], "capture_graph")


async def require_frozen_typed_capture(connection, document, expected_anchor):
    """Match the dated capture and its content metadata to the named frozen edition."""
    try:
        stored = await resolve_typed_graph_capture_reference(
            connection,
            expected_anchor=expected_anchor,
            capture_sha256=document["capture_sha256"],
            catalog_generation=typed_capture_catalog_generation(document),
        )
    except ValueError as error:
        if str(error) == "registry_fhir_typed_reference_metadata":
            raise RuntimeError("registry_fhir_typed_reference_unavailable") from error
        raise
    require(stored == document, "reference_context")


async def load_typed_graph_capture(connection, document, *, expected_anchor, frozen=False):
    """Open a pinned frozen edition, or verify table counts for an independent read."""
    document = validate_typed_capture(document)
    stage = await require_typed_graph_capture(connection, document, expected_anchor=expected_anchor)
    if frozen:
        await require_frozen_typed_capture(connection, document, expected_anchor)
    else:
        table_names = _tables_for_version(document["descriptor_version"])
        expected_rows_by_kind = {kind: document["content"][kind]["rows"] for kind in table_names}
        require(await _content_rows(connection, stage) == expected_rows_by_kind, "content_changed")
    return TypedGraphRead(stage, document, expected_anchor)
