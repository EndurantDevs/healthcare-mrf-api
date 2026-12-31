# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Map independently verified typed graph rows through approved bindings and pinned offices."""

import asyncio
import importlib
import re
import time
from collections import Counter
from contextlib import AsyncExitStack, suppress
from dataclasses import asdict, dataclass
from datetime import date
from uuid import UUID, uuid4

import asyncpg

from process.network_address_projection import _identifier
from process.network_approved_source_bindings import APPROVED_NETWORK_BINDINGS_SQL
from process.network_factored_membership import _inserted_row_count
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_contract import (
    ADDRESS_FIELDS,
    CANONICALIZER_VERSION,
    PLAN_TIER_CONTRACT,
    POLICY,
    require,
)
from process.network_fhir_typed_office_lookup import (
    VerifiedOfficeMatches,
    _parse_insert_count,
    _relation_block_count,
    copy_bytes_chunks,
    copy_from_query_to_consumer,
)
from process.network_fhir_typed_sql import (
    PLAN_TIER_SET_PROVIDER_ONLY_SQL,
    SET_PROVIDER_ONLY_SQL,
)
from process.network_membership_candidate_lifecycle import _control_namespace
from process.network_phase_transactions import (
    PAGE_COMMIT_SECONDS,
    commit_phase,
    is_phase_pinned,
    optional_build_settings_scope,
    phase_address_descriptor,
    phase_savepoint,
    phase_source_sql,
)
from process.registry_fhir_catalog_sources import (
    fhir_catalog_source_generation,
    validate_fhir_catalog_source_descriptor,
)
from process.registry_network_import_progress import network_source_mapped
from process.uhc_flex_practitioner_async_safety import drain_operation

MEMBER_COLUMNS = ("network_id", "provider_system", "provider_id", "location_id", "evidence_id")
BINDING_COLUMNS = ("provider_system", "provider_id", "location_id", "location_key", "entity_type", "entity_id")
_OFFICE_COLUMNS = ("provider_id", "location_id", "address_key", "canonical_identity")
_PAIR_KEYS = ("resource_type", "resource_id", "network_source_key", "location_resource_id")
_PAIR_PAGE_SIZE = 50_000
_PAIR_TID_CHUNK_BLOCKS = 32_768
_OFFICE_PAGE_BYTES = 8 * 1024**2


def _native_mapping_class(class_name):
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(native_module, class_name, None)


_MAPPING_DDL = {
    "provider_only": "network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,evidence_id text NOT NULL",
    "offices": "provider_id text NOT NULL,location_id uuid NOT NULL,address_key uuid NOT NULL,canonical_identity text NOT NULL,PRIMARY KEY(provider_id,location_id)",
    "memberships": "network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,evidence_id text NOT NULL",
    "bindings": "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,PRIMARY KEY(provider_system,provider_id,location_id)",
}


@dataclass
class TypedGraphMapping:
    source_stage: object
    table_names: dict
    metadata: dict
    provider_only_rows: int | None = None
    provider_only_counts_by_network: dict[int, int] | None = None
    is_provider_only_carry_skipped: bool = False
    provider_only_dirty_filter: tuple[int, ...] | None = None
    membership_schema: str = "pg_temp"
    is_carried_from_predecessor: bool = False
    is_factored_source_group_merged: bool = False
    preconsolidated_binding_scratch: object = None
    is_preconsolidated_bindings_shared: bool = False

    def relation(self, kind):
        """Resolve a declared mapping relation in the current temporary or staged scratch workspace."""
        if kind == "memberships":
            return _identifier(self.membership_schema) + "." + _identifier(self.table_names[kind])
        return "pg_temp." + _identifier(self.table_names[kind])

    def require_ready(self):
        """Require a validated Source edition and declared temporary mapping names."""
        self.source_stage.require_ready()
        require(
            type(self.table_names) is dict
            and set(self.table_names) == {*set(_MAPPING_DDL), "office_keys", "office_matches"},
            "mapping_tables",
        )
        for name in self.table_names.values():
            _identifier(name)


async def create_typed_mapping_tables(connection, *, membership_table=None, lookup_companions=True):
    """Precreate scratch before a read-only custodian snapshot, or in the producer transaction."""
    from process.network_fhir_typed_office_lookup import create_office_lookup_tables

    names_by_kind = {
        kind: "typed_map_" + kind + "_" + uuid4().hex
        for kind in _MAPPING_DDL
        if kind != "memberships" or membership_table is None
    }
    for kind, name in names_by_kind.items():
        await connection.execute("CREATE TEMP TABLE " + _identifier(name) + "(" + _MAPPING_DDL[kind] + ")")
    if membership_table is not None:
        names_by_kind["memberships"] = membership_table
    if lookup_companions:
        await create_office_lookup_tables(connection, names_by_kind["offices"])
    return names_by_kind


def require_catalog_graph_scope(stage, coordinates, descriptor):
    """The approved catalog generation and authenticated Source origin must identify the same edition."""
    descriptor = validate_fhir_catalog_source_descriptor(descriptor)
    origin = source_origin(stage.document["origin"])
    require(
        descriptor["profile"] == "published_normalized" and descriptor["coordinates"] == asdict(coordinates),
        "catalog_scope",
    )
    expected = (
        "fhir",
        origin.source_id,
        origin.schema_name,
        origin.dataset_id,
        "registry-fhir-catalog-v1",
        origin.dataset_id,
    )
    require(coordinates.sql_parameters == expected, "catalog_coordinates")
    require(
        (
            descriptor["endpoint_id"],
            descriptor["dataset_sha256"],
            descriptor["source_uri"],
            tuple(descriptor["source_aliases"]),
            descriptor["tables"]["header"],
            descriptor["tables"]["resource"],
        )
        == (
            origin.endpoint_id,
            origin.dataset_sha256,
            origin.source_uri,
            origin.source_aliases,
            origin.header_relation,
            origin.resource_relation,
        ),
        "catalog_origin",
    )
    admission = descriptor["admission"]
    if admission["kind"] == "catalog_observation":
        publication = admission["publication"]
        require(
            publication["root_run_id"] == origin.root_run_id
            and publication["claimed_resource_count"] == sum(dict(origin.resource_counts).values()),
            "catalog_publication",
        )
    else:
        require(
            admission["proof_sha256"] == origin.proof_sha256
            and admission["metadata_sha256"] == origin.admission_metadata_sha256
            and admission["resource_counts"] == dict(origin.resource_counts),
            "catalog_admission",
        )
    return fhir_catalog_source_generation(descriptor)


async def _approved_office_keys(connection, approved):
    if isinstance(approved, _PreparedBindingRows):
        if approved.count == 0:
            return []
        where_clause = f" WHERE {approved.slot_filter()}" if approved.slot is not None else ""
        return await connection.fetchval(
            f"SELECT coalesce(array_agg(DISTINCT source_key),ARRAY[]::text[]) FROM {approved.relation}{where_clause}"
        )
    return list(dict.fromkeys(approved))


async def _office_inputs_native(connection, stage, mapping, approved_keys, collector_cls):
    """Stream one parallel Hash-Joined office projection through Rust collision checks and binary COPY."""
    offices = mapping.relation("offices")
    collector = collector_cls()
    if await connection.fetchval(f"SELECT EXISTS(SELECT FROM {offices})"):
        await copy_from_query_to_consumer(
            connection,
            f"SELECT provider_id::text,location_id::uuid,address_key::uuid,canonical_identity::text FROM {offices}",
            consume=collector.feed_existing_copy_bytes,
        )
        collector.finish_existing()
    else:
        collector.mark_existing_empty()

    candidate_query = (
        "SELECT p.provider_id::text,p.location_id::uuid,p.address_key::uuid,p.canonical_identity::text "
        f"FROM {stage.relation('pairs')} p "
        'JOIN (SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k)) ak '
        'ON (p.network_source_key COLLATE "C")=ak.source_key '
        "GROUP BY p.provider_id,p.location_id,p.address_key,p.canonical_identity"
    )

    async with optional_build_settings_scope(connection):
        await copy_from_query_to_consumer(
            connection,
            candidate_query,
            approved_keys,
            consume=collector.feed_candidate_copy_bytes,
        )
    try:
        copy_bytes, new_count = await drain_operation(
            asyncio.to_thread(collector.finish_copy_bytes), preserve_cancellation=True
        )
    except ValueError as error:
        if str(error) == "office_collision":
            require(False, "office_collision")
        raise
    if new_count:
        copied = await drain_operation(
            connection.copy_to_table(
                mapping.table_names["offices"],
                schema_name="pg_temp",
                columns=_OFFICE_COLUMNS,
                source=copy_bytes_chunks(copy_bytes),
                format="binary",
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(new_count), "office_copy_counts")


async def _office_inputs_sql(connection, stage, mapping, approved):
    """Fallback SQL path using a hash-joined distinct key set instead of an unhashed array subplan."""
    if isinstance(approved, _PreparedBindingRows):
        if approved.count == 0:
            return
        where_clause = f" WHERE {approved.slot_filter()}" if approved.slot is not None else ""
        approved_subquery = (
            f'(SELECT DISTINCT source_key COLLATE "C" AS source_key FROM {approved.relation}{where_clause})'
        )
        arguments = ()
    else:
        approved_keys = list(dict.fromkeys(approved))
        if not approved_keys:
            return
        approved_subquery = '(SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k))'
        arguments = (approved_keys,)
    pairs = (
        f'{stage.relation("pairs")} p JOIN {approved_subquery} ak ON (p.network_source_key COLLATE "C")=ak.source_key'
    )
    offices = mapping.relation("offices")
    async with optional_build_settings_scope(connection):
        require(
            await connection.fetchval(
                f"""SELECT NOT EXISTS(SELECT FROM (
                  SELECT p.provider_id,p.location_id,
                    min(p.address_key::text) AS address_min,max(p.address_key::text) AS address_max,
                    min(p.canonical_identity) AS identity_min,max(p.canonical_identity) AS identity_max
                  FROM {pairs} GROUP BY p.provider_id,p.location_id
                ) g LEFT JOIN {offices} o USING(provider_id,location_id)
                WHERE g.address_min<>g.address_max OR g.identity_min<>g.identity_max
                  OR o.address_key::text<>g.address_min OR o.canonical_identity<>g.identity_min)""",
                *arguments,
            ),
            "office_collision",
        )
        await connection.execute(
            f"INSERT INTO {offices} (provider_id,location_id,address_key,canonical_identity) "
            f"SELECT DISTINCT p.provider_id,p.location_id,p.address_key,p.canonical_identity FROM {pairs} "
            "ON CONFLICT DO NOTHING",
            *arguments,
        )


async def _office_inputs(connection, stage, mapping, approved):
    """Group the approved pairs once per office, reject any office with two addresses, then add new offices."""
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    if "roles" in stage_names:
        from process.network_fhir_typed_hyperedge_mapping import (
            hyperedge_office_inputs_native,
            hyperedge_office_inputs_sql,
        )

        collector_cls = _native_mapping_class("TypedOfficeInputCollector")
        if collector_cls is not None and isinstance(connection, asyncpg.Connection):
            approved_keys = await _approved_office_keys(connection, approved)
            if not approved_keys:
                return
            await hyperedge_office_inputs_native(connection, stage, mapping, approved_keys, collector_cls)
            return
        await hyperedge_office_inputs_sql(connection, stage, mapping, approved, _PreparedBindingRows)
        return
    collector_cls = _native_mapping_class("TypedOfficeInputCollector")
    if collector_cls is not None and isinstance(connection, asyncpg.Connection):
        approved_keys = await _approved_office_keys(connection, approved)
        if not approved_keys:
            return
        await _office_inputs_native(connection, stage, mapping, approved_keys, collector_cls)
        return
    await _office_inputs_sql(connection, stage, mapping, approved)


def _single_office_matches(office_rows):
    counts_by_office = Counter((office_row["provider_id"], office_row["location_id"]) for office_row in office_rows)
    return [
        office_row
        for office_row in office_rows
        if office_row["matched_key"] is not None
        and counts_by_office[office_row["provider_id"], office_row["location_id"]] == 1
    ]


def _accepted_office_rows(matched_rows, canonical):
    accepted_rows = []
    for office_row, canonical_address in zip(matched_rows, canonical, strict=True):
        address_key, identity_key = (
            canonical_address
            if type(canonical_address) is tuple
            else (canonical_address["address_key"], canonical_address["identity_key"])
        )
        if (
            address_key is not None
            and identity_key is not None
            and UUID(address_key) == office_row["address_key"]
            and identity_key == office_row["canonical_identity"]
        ):
            accepted_rows.append((office_row["provider_id"], office_row["location_id"], office_row["matched_key"]))
    return accepted_rows


async def _drop_primary_key_constraint(connection, relation: str) -> None:
    constraint_name = await connection.fetchval(
        "SELECT conname FROM pg_catalog.pg_constraint WHERE conrelid = $1::regclass AND contype = 'p'",
        relation,
    )
    if constraint_name is not None:
        await connection.execute(f"ALTER TABLE {relation} DROP CONSTRAINT {_identifier(constraint_name)}")


def _build_verified_bindings_insert(
    bindings_relation: str, offices_relation: str, matches_relation: str, *, ordered: bool
) -> str:
    order_clause = " ORDER BY o.provider_id,o.location_id" if ordered else ""
    return (
        f"INSERT INTO {bindings_relation}({','.join(BINDING_COLUMNS)}) "
        "SELECT 'npi',o.provider_id,o.location_id,vm.location_key,'npi',o.provider_id "
        f"FROM {offices_relation} o "
        f"JOIN {matches_relation} vm "
        "ON vm.provider_id=o.provider_id AND vm.address_key=o.address_key "
        "AND vm.canonical_identity=o.canonical_identity"
        f"{order_clause}"
    )


async def _match_verified_offices(connection, mapping, matches, *, drop_bindings_pk: bool = False) -> int | None:
    """Join one graph's offices against batch-verified unique address matches."""
    bindings_relation = mapping.relation("bindings")
    async with optional_build_settings_scope(connection):
        can_drop_pk = (
            drop_bindings_pk
            and isinstance(connection, asyncpg.Connection)
            and await connection.fetchval(f"SELECT NOT EXISTS(SELECT FROM {bindings_relation})")
        )
        if can_drop_pk:
            await _drop_primary_key_constraint(connection, bindings_relation)
        status = await connection.execute(
            _build_verified_bindings_insert(
                bindings_relation, mapping.relation("offices"), matches.relation, ordered=not can_drop_pk
            )
        )
    if can_drop_pk and isinstance(status, str):
        return _parse_insert_count(status)
    return None


async def _match_offices(connection, mapping, address_source, matches, *, drop_bindings_pk: bool = False) -> int | None:
    """Match bounded office pages by approved NPI, address key and full canonical identity."""
    if isinstance(matches, VerifiedOfficeMatches):
        return await _match_verified_offices(connection, mapping, matches, drop_bindings_pk=drop_bindings_pk)
    import ptg2_address_canon as native

    address = await phase_source_sql(connection, address_source)
    fields = ",".join("a." + field for field in ADDRESS_FIELDS)
    query = (
        "WITH requested AS MATERIALIZED (SELECT * FROM "
        + mapping.relation("offices")
        + " WHERE (provider_id,location_id)>($1::text,$2::uuid) ORDER BY provider_id,location_id LIMIT $3), "
        + "page AS MATERIALIZED (SELECT o.*,a.location_key AS matched_key,"
        + fields
        + " FROM requested o LEFT JOIN LATERAL (SELECT a.* FROM "
        + matches
        + " matched JOIN LATERAL (SELECT * FROM "
        + address
        + " a WHERE a.location_key=matched.location_key OFFSET 0) a ON true WHERE (matched.provider_id,matched.address_key)=(o.provider_id,o.address_key) AND a.entity_type='npi' AND a.entity_id=o.provider_id AND a.npi=o.provider_id::bigint AND a.address_key=o.address_key AND a.type='practice' AND a.address_precision='street' AND a.inferred_npi IS NULL LIMIT 2) a ON true) "
        + "SELECT p.*,bounds.page_fits FROM (SELECT coalesce(sum(octet_length(record_send(p))),0)"
        + f"<={_OFFICE_PAGE_BYTES} AS page_fits FROM page p) bounds LEFT JOIN page p ON bounds.page_fits "
        + "ORDER BY p.provider_id,p.location_id"
    )
    after, limit = ("", UUID(int=0)), 8192
    while True:
        # An oversized or empty page returns only the bounds row.
        office_rows = await connection.fetch(query, *after, limit)
        if not office_rows[0]["page_fits"]:
            require(limit > 1, "office_bounds")
            limit = max(1, limit // 2)
            continue
        if office_rows[0]["provider_id"] is None:
            break
        after = office_rows[-1]["provider_id"], office_rows[-1]["location_id"]
        matched_rows = _single_office_matches(office_rows)
        address_values = [tuple(office_row[field] for field in ADDRESS_FIELDS) for office_row in matched_rows]
        canonicalizer = getattr(native, "canonicalize_address_keys_batch", native.canonicalize_batch)
        canonical = (
            await drain_operation(asyncio.to_thread(canonicalizer, address_values), preserve_cancellation=True)
            if address_values
            else []
        )
        accepted_rows = _accepted_office_rows(matched_rows, canonical)
        if accepted_rows:
            await connection.copy_records_to_table(
                mapping.table_names["bindings"],
                schema_name="pg_temp",
                records=[
                    ("npi", provider_id, location_id, location_key, "npi", provider_id)
                    for provider_id, location_id, location_key in accepted_rows
                ],
            )


async def _mapping_workspace(
    connection,
    stage,
    table_names,
    *,
    membership_table=None,
    shared_office=None,
    membership_schema="pg_temp",
    allow_prepopulated_memberships: bool = False,
):
    from process.network_fhir_typed_office_lookup import office_lookup_names

    require(table_names is None or membership_table is None, "mapping_tables")
    names_by_kind = (
        await create_typed_mapping_tables(
            connection, membership_table=membership_table, lookup_companions=shared_office is None
        )
        if table_names is None
        else table_names
    )
    require(type(names_by_kind) is dict and set(names_by_kind) == set(_MAPPING_DDL), "mapping_tables")
    names_by_kind = {**names_by_kind, **office_lookup_names(shared_office or names_by_kind["offices"])}
    mapping = TypedGraphMapping(stage, names_by_kind, {}, membership_schema=membership_schema)
    for kind, name in names_by_kind.items():
        _identifier(name)
        if kind == "memberships" and membership_table is not None and allow_prepopulated_memberships:
            continue
        require(
            await connection.fetchval("SELECT NOT EXISTS(SELECT FROM " + mapping.relation(kind) + ")"),
            "restart_from_zero",
        )
    return mapping


def _graph_scope_valid(allow_empty, plan_tiers, *, typed=False):
    source_key = "source_key" if typed else "record_json->>'source_key'"
    source_scope = "source_scope" if typed else "record_json->'source_scope_json'"
    tier_condition = (
        f" OR ({source_scope}->>'kind'='uhc_plan_tier_v1' AND {source_scope}->>'source_generation'=$8::text)"
        if plan_tiers
        else ""
    )
    return (
        ("" if allow_empty else "count(*)>0 AND ")
        + f"coalesce(bool_and(coalesce({source_scope}=jsonb_build_object('organization_id',{source_key},'source_generation',$8::text)"
        + tier_condition
        + ",false)),true)"
    )


async def _approved_graph_keys(connection, bindings, arguments, *, allow_empty=False, plan_tiers=False):
    if plan_tiers:
        from process.network_fhir_plan_tier_graph import validate_plan_tier_graph_bindings

        await validate_plan_tier_graph_bindings(connection, bindings, arguments)
    selected = await connection.fetchrow(
        "WITH " + bindings + " SELECT " + _graph_scope_valid(allow_empty, plan_tiers) + " AS valid,"
        "coalesce(array_agg(record_json->>'source_key' ORDER BY record_json->>'source_key') "
        "FILTER (WHERE $8::text IS NOT NULL),ARRAY[]::text[]) AS approved_keys FROM approved_network_bindings",
        *arguments,
    )
    require(selected["valid"] is True, "approved_catalog_scope")
    return selected["approved_keys"]


@dataclass(frozen=True)
class _PreparedBindingRows:
    relation: str
    count: int
    owned_table: str | None = None
    slot: int | None = None

    def projected_relation(self) -> str:
        """Return a 3-column `(source_key, source_generation, network_id)` relation scoped to this graph."""
        if self.slot is None:
            return self.relation
        return (
            "(SELECT source_key,source_generation,effective_network_id AS network_id "
            f"FROM {self.relation} WHERE slot={int(self.slot)})"
        )

    def network_id_column(self) -> str:
        """Return the network identifier column name in the backing relation."""
        return "network_id" if self.slot is None else "effective_network_id"

    def slot_filter(self) -> str:
        """Return the slot predicate when backed by a shared batch binding table."""
        return "" if self.slot is None else f"slot={int(self.slot)}"


def _reuse_prepared_binding_slot(arguments, catalog_slot):
    """Validate and return a direct shared-batch binding handle without creating a per-graph temp table."""
    from process.registry_imported_catalog_bindings import _FHIRBindingSlot

    if (
        type(catalog_slot) is not _FHIRBindingSlot
        or type(catalog_slot.slot) is not int
        or catalog_slot.slot < 0
        or catalog_slot.generation is None
        or catalog_slot.binding_count is None
        or catalog_slot.is_typed_scope_valid is None
    ):
        return None
    require(
        len(arguments) == 8
        and tuple(arguments[:7]) == (catalog_slot.approved.approved_revision, *catalog_slot.coordinates.sql_parameters)
        and catalog_slot.generation == arguments[-1]
        and catalog_slot.is_typed_scope_valid is True,
        "approved_catalog_scope",
    )
    return (
        _PreparedBindingRows(
            catalog_slot.relation, catalog_slot.binding_count, owned_table=None, slot=catalog_slot.slot
        ),
        (arguments[-1],),
    )


def _mapping_binding_rows(bindings):
    if isinstance(bindings, _PreparedBindingRows):
        return bindings.projected_relation()
    return (
        "(WITH " + bindings + " SELECT record_json->>'source_key' AS source_key, "
        "record_json->'source_scope_json'->>'source_generation' AS source_generation, network_id "
        "FROM approved_network_bindings)"
    )


def _binding_lifetime(connection):
    """A pinned build commits between graphs, so its bindings outlive commits until their graph is mapped."""
    return "" if is_phase_pinned(connection) else " ON COMMIT DROP"


async def _prepare_mapping_bindings(connection, bindings, arguments, *, typed, catalog_slot=None):
    """Validate and bind one graph's approved network keys, reusing a verified batch slot when available."""
    from process.registry_imported_catalog_bindings import require_valid_catalog_bindings

    if typed:
        reused = _reuse_prepared_binding_slot(arguments, catalog_slot)
        if reused is not None:
            return reused
    relation = "pg_temp." + _identifier("typed_network_bindings_" + uuid4().hex)
    async with optional_build_settings_scope(connection):
        if typed:
            await connection.execute(
                "CREATE TEMP TABLE "
                + relation
                + "(source_key text,source_generation text,network_id integer)"
                + _binding_lifetime(connection)
            )
            selected = await connection.fetchrow(
                "WITH "
                + bindings
                + ", stored AS (INSERT INTO "
                + relation
                + " SELECT source_key,source_scope->>'source_generation',network_id FROM approved_network_bindings "
                "WHERE NOT (SELECT invalid FROM binding_check)) SELECT (SELECT invalid FROM binding_check) AS invalid,"
                + _graph_scope_valid(True, False, typed=True)
                + " AS valid,count(*) AS binding_count FROM approved_network_bindings "
                "WHERE NOT (SELECT invalid FROM binding_check)",
                *arguments,
            )
            require_valid_catalog_bindings(selected["invalid"])
        else:
            from process.network_fhir_plan_tier_graph import validate_plan_tier_graph_bindings

            await validate_plan_tier_graph_bindings(connection, bindings, arguments)
            selected = await connection.fetchrow(
                "WITH "
                + bindings
                + " SELECT "
                + _graph_scope_valid(True, True)
                + " AS valid,count(*) AS binding_count FROM approved_network_bindings",
                *arguments,
            )
        require(selected["valid"] is True, "approved_catalog_scope")
        if not typed:
            await connection.execute(
                "CREATE TEMP TABLE "
                + relation
                + _binding_lifetime(connection)
                + " AS SELECT * FROM "
                + _mapping_binding_rows(bindings),
                *arguments[:-1],
            )
        await connection.execute("CREATE INDEX ON " + relation + "(source_key,source_generation)")
        await connection.execute("ANALYZE " + relation)
    return _PreparedBindingRows(relation, selected["binding_count"], owned_table=relation), (arguments[-1],)


async def _load_pair_mapper_inputs(connection, mapping, bindings, arguments, pair_mapper):
    """Load graph-scoped approved network bindings and matched office keys into Rust."""
    generation = arguments[-1]

    async with optional_build_settings_scope(connection):
        if isinstance(bindings, _PreparedBindingRows):
            if bindings.count > 0:
                slot_clause = f"{bindings.slot_filter()} AND " if bindings.slot is not None else ""
                net_col = bindings.network_id_column()
                await copy_from_query_to_consumer(
                    connection,
                    f"SELECT source_key::text,{net_col}::integer FROM {bindings.relation} "
                    f'WHERE {slot_clause}source_generation=$1::text ORDER BY source_key COLLATE "C",{net_col}',
                    generation,
                    consume=pair_mapper.feed_approved_copy_bytes,
                )
                pair_mapper.finish_approved()
        else:
            original = await connection.fetchval("SHOW enable_nestloop")
            await connection.execute("SET LOCAL enable_nestloop=off")
            generation_param = f"${len(arguments)}::text"
            await copy_from_query_to_consumer(
                connection,
                "SELECT source_key::text,network_id::integer FROM "
                + _mapping_binding_rows(bindings)
                + f' b WHERE b.source_generation={generation_param} ORDER BY b.source_key COLLATE "C",b.network_id',
                *arguments,
                consume=pair_mapper.feed_approved_copy_bytes,
            )
            await connection.execute("SELECT set_config('enable_nestloop',$1,true)", original)
            pair_mapper.finish_approved()

        await copy_from_query_to_consumer(
            connection,
            f"SELECT provider_id::text,location_id::uuid FROM {mapping.relation('bindings')} "
            "WHERE provider_system='npi' ORDER BY provider_id COLLATE \"C\",location_id",
            consume=pair_mapper.feed_office_bindings_copy_bytes,
        )
        pair_mapper.finish_office_bindings()


async def _unmatched_pair_totals(connection, stage, pair_mapper):
    """Count pairs in parallel PostgreSQL when a graph produces zero mapped memberships."""
    async with optional_build_settings_scope(connection):
        if pair_mapper.approved_count() == 0:
            summary = await connection.fetchrow(
                f"SELECT count(*)::bigint AS unapproved_pair_rows,"
                f"coalesce(sum(reference_rows),0)::bigint AS unapproved_reference_rows FROM {stage.relation('pairs')}"
            )
            return {
                "mapped_pair_rows": 0,
                "mapped_reference_rows": 0,
                "unapproved_pair_rows": int(summary["unapproved_pair_rows"]),
                "unapproved_reference_rows": int(summary["unapproved_reference_rows"]),
                "unmatched_office_pair_rows": 0,
                "unmatched_office_reference_rows": 0,
            }
        summary = await connection.fetchrow(
            f"""SELECT
              count(*) FILTER(WHERE ak.source_key IS NULL)::bigint AS unapproved_pair_rows,
              coalesce(sum(p.reference_rows) FILTER(WHERE ak.source_key IS NULL),0)::bigint AS unapproved_reference_rows,
              count(*) FILTER(WHERE ak.source_key IS NOT NULL)::bigint AS unmatched_office_pair_rows,
              coalesce(sum(p.reference_rows) FILTER(WHERE ak.source_key IS NOT NULL),0)::bigint AS unmatched_office_reference_rows
            FROM {stage.relation("pairs")} p
            LEFT JOIN (SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k)) ak
              ON (p.network_source_key COLLATE "C")=ak.source_key""",
            pair_mapper.approved_keys(),
        )
    return {
        "mapped_pair_rows": 0,
        "mapped_reference_rows": 0,
        **{counter_name: int(counter_value) for counter_name, counter_value in dict(summary).items()},
    }


async def _map_pair_rows_native(connection, stage, mapping, bindings, arguments, mapper_cls):
    """Stream source_pairs in bounded Tid Range chunks through Rust rayon hashing into pg_temp memberships."""
    pair_mapper = mapper_cls(arguments[-1])
    await _load_pair_mapper_inputs(connection, mapping, bindings, arguments, pair_mapper)
    if pair_mapper.approved_count() == 0 or (
        pair_mapper.office_binding_count() == 0 and not pair_mapper.has_duplicate_approved()
    ):
        return await _unmatched_pair_totals(connection, stage, pair_mapper)

    pairs_relation = stage.relation("pairs")
    total_blocks = await _relation_block_count(connection, pairs_relation)
    ranges = (
        [(None, None)]
        if total_blocks <= _PAIR_TID_CHUNK_BLOCKS
        else [
            (start, None if start + _PAIR_TID_CHUNK_BLOCKS >= total_blocks else start + _PAIR_TID_CHUNK_BLOCKS)
            for start in range(0, total_blocks, _PAIR_TID_CHUNK_BLOCKS)
        ]
    )
    select_columns = (
        "network_source_key::text,provider_system::text,provider_id::text,location_id::uuid,"
        "resource_type::text,resource_id::text,location_resource_id::text,evidence_basis::text,reference_rows::bigint"
    )
    for start_block, end_block in ranges:
        if start_block is None:
            tid_filter = ""
        elif end_block is None:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid"
        else:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid AND ctid<'({end_block},0)'::tid"
        pair_mapper.reset_chunk()
        await copy_from_query_to_consumer(
            connection,
            f"SELECT {select_columns} FROM {pairs_relation}{tid_filter}",
            consume=pair_mapper.feed_pairs_copy_bytes,
        )
        copy_bytes, mapped_count = await drain_operation(
            asyncio.to_thread(pair_mapper.finish_chunk_copy_bytes), preserve_cancellation=True
        )
        if mapped_count:
            copied = await drain_operation(
                connection.copy_to_table(
                    mapping.table_names["memberships"],
                    schema_name="pg_temp",
                    columns=MEMBER_COLUMNS,
                    source=copy_bytes_chunks(copy_bytes),
                    format="binary",
                ),
                preserve_cancellation=True,
            )
            require(copied == "COPY " + str(mapped_count), "mapping_counts")
    return pair_mapper.totals()


_FACTORED_OFFICE_COLUMNS = ("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows")


async def _copy_factored_pair_chunks(
    connection, pair_mapper, target_schema: str, target_table: str, office_count: int
) -> None:
    copied_total = 0
    next_task = asyncio.create_task(asyncio.to_thread(pair_mapper.take_factored_office_copy_chunk, 32 * 1024 * 1024))
    try:
        while True:
            chunk = await drain_operation(next_task, preserve_cancellation=True)
            next_task = None
            if chunk is None:
                break
            next_task = asyncio.create_task(
                asyncio.to_thread(pair_mapper.take_factored_office_copy_chunk, 32 * 1024 * 1024)
            )
            status = await drain_operation(
                connection.copy_to_table(
                    target_table,
                    schema_name=target_schema,
                    columns=_FACTORED_OFFICE_COLUMNS,
                    source=copy_bytes_chunks(chunk),
                    format="binary",
                ),
                preserve_cancellation=True,
            )
            chunk = None
            copied_total += int(status.removeprefix("COPY "))
    except BaseException:
        if next_task is not None:
            with suppress(Exception):
                await drain_operation(next_task, preserve_cancellation=True)
        raise
    require(copied_total == office_count, "mapping_counts")


async def _map_pair_rows_factored_native(
    connection,
    stage,
    mapping,
    bindings,
    arguments,
    mapper_cls,
    interner,
    *,
    factored_target: tuple[str, str] | None = None,
):
    """Stream legacy v5 source_pairs in Tid Range chunks directly into factored office sets."""
    pair_mapper = mapper_cls(arguments[-1])
    await _load_pair_mapper_inputs(connection, mapping, bindings, arguments, pair_mapper)
    if pair_mapper.approved_count() == 0 or (
        pair_mapper.office_binding_count() == 0 and not pair_mapper.has_duplicate_approved()
    ):
        return await _unmatched_pair_totals(connection, stage, pair_mapper)

    pairs_relation = stage.relation("pairs")
    total_blocks = await _relation_block_count(connection, pairs_relation)
    ranges = (
        [(None, None)]
        if total_blocks <= _PAIR_TID_CHUNK_BLOCKS
        else [
            (start, None if start + _PAIR_TID_CHUNK_BLOCKS >= total_blocks else start + _PAIR_TID_CHUNK_BLOCKS)
            for start in range(0, total_blocks, _PAIR_TID_CHUNK_BLOCKS)
        ]
    )
    select_columns = (
        "network_source_key::text,provider_system::text,provider_id::text,location_id::uuid,reference_rows::bigint"
    )
    for start_block, end_block in ranges:
        if start_block is None:
            tid_filter = ""
        elif end_block is None:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid"
        else:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid AND ctid<'({end_block},0)'::tid"
        await copy_from_query_to_consumer(
            connection,
            f"SELECT {select_columns} FROM {pairs_relation}{tid_filter}",
            consume=pair_mapper.feed_pairs_factored_copy_bytes,
        )
        pair_mapper.finish_pairs_factored_chunk()
    office_count = await drain_operation(
        asyncio.to_thread(pair_mapper.finish_factored, interner), preserve_cancellation=True
    )
    target_schema, target_table = (
        factored_target
        if factored_target is not None
        else (mapping.membership_schema, mapping.table_names["memberships"])
    )
    await _copy_factored_pair_chunks(connection, pair_mapper, target_schema, target_table, office_count)
    return dict(pair_mapper.totals())


async def _map_hyperedge_graph_rows(
    connection,
    stage,
    mapping,
    bindings,
    arguments,
    *,
    factored_interner=None,
    factored_target: tuple[str, str] | None = None,
):
    from process.network_fhir_typed_hyperedge_mapping import (
        map_hyperedge_rows_factored_native,
        map_hyperedge_rows_native,
        map_hyperedge_rows_sql,
    )

    async with connection.transaction():
        mapper_cls = _native_mapping_class("TypedHyperedgeMapper")
        if (
            factored_interner is not None
            and mapper_cls is not None
            and hasattr(mapper_cls, "finish_factored")
            and isinstance(connection, asyncpg.Connection)
        ):
            return await map_hyperedge_rows_factored_native(
                connection,
                mapping,
                bindings,
                arguments,
                mapper_cls,
                _load_pair_mapper_inputs,
                factored_interner,
                factored_target=factored_target,
            )
        if mapper_cls is not None and isinstance(connection, asyncpg.Connection):
            return await map_hyperedge_rows_native(
                connection, stage, mapping, bindings, arguments, mapper_cls, _load_pair_mapper_inputs
            )
        if isinstance(bindings, _PreparedBindingRows):
            return await map_hyperedge_rows_sql(connection, stage, mapping, bindings, arguments, _pair_binding_join)
        original = await connection.fetchval("SHOW enable_nestloop")
        await connection.execute("SET LOCAL enable_nestloop=off")
        totals = await map_hyperedge_rows_sql(connection, stage, mapping, bindings, arguments, _pair_binding_join)
        await connection.execute("SELECT set_config('enable_nestloop',$1,true)", original)
        return totals


async def _map_pair_rows(
    connection,
    stage,
    mapping,
    bindings,
    arguments,
    *,
    factored_interner=None,
    factored_target: tuple[str, str] | None = None,
):
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    if "roles" in stage_names:
        return await _map_hyperedge_graph_rows(
            connection,
            stage,
            mapping,
            bindings,
            arguments,
            factored_interner=factored_interner,
            factored_target=factored_target,
        )
    async with connection.transaction():
        mapper_cls = _native_mapping_class("TypedPairMapper")
        if (
            factored_interner is not None
            and mapper_cls is not None
            and hasattr(mapper_cls, "finish_factored")
            and isinstance(connection, asyncpg.Connection)
        ):
            return await _map_pair_rows_factored_native(
                connection,
                stage,
                mapping,
                bindings,
                arguments,
                mapper_cls,
                factored_interner,
                factored_target=factored_target,
            )
        if mapper_cls is not None and isinstance(connection, asyncpg.Connection):
            return await _map_pair_rows_native(connection, stage, mapping, bindings, arguments, mapper_cls)
        if isinstance(bindings, _PreparedBindingRows):
            return await _map_pair_pages(connection, stage, mapping, bindings, arguments)
        # Inline approval queries benefit from a hash join. The savepoint restores this setting on failure.
        original = await connection.fetchval("SHOW enable_nestloop")
        await connection.execute("SET LOCAL enable_nestloop=off")
        totals = await _map_pair_pages(connection, stage, mapping, bindings, arguments)
        await connection.execute("SELECT set_config('enable_nestloop',$1,true)", original)
        return totals


def _pair_binding_join(bindings, generation_parameter):
    # A hash over a small approval map is bounded by the page size.
    if isinstance(bindings, _PreparedBindingRows) and bindings.count > _PAIR_PAGE_SIZE:
        slot_clause = f"{bindings.slot_filter()} AND " if bindings.slot is not None else ""
        net_col = bindings.network_id_column()
        return (
            f" LEFT JOIN LATERAL (SELECT {net_col} AS network_id FROM "
            + bindings.relation
            + f" WHERE {slot_clause}source_key=p.network_source_key AND source_generation="
            + generation_parameter
            + " OFFSET 0) b ON true "
        )
    return (
        " LEFT JOIN "
        + _mapping_binding_rows(bindings)
        + " b ON b.source_key=p.network_source_key AND b.source_generation="
        + generation_parameter
    )


def _pair_page_sql(stage, mapping, bindings, arguments):
    generation_parameter = "$" + str(len(arguments)) + "::text"
    keys = ",".join(_PAIR_KEYS)
    descending = ",".join(key + " DESC" for key in _PAIR_KEYS)
    lower = ",".join(f"${len(arguments) + offset}::text" for offset in range(1, len(_PAIR_KEYS) + 1))
    evidence = (
        "encode(sha256(convert_to(jsonb_build_array('fhir-direct-network-office-v3',"
        + generation_parameter
        + ",resource_type,resource_id,network_source_key,location_resource_id,evidence_basis)::text,'UTF8')),'hex')"
    )
    joins = (
        " FROM page p"
        + _pair_binding_join(bindings, generation_parameter)
        + " LEFT JOIN LATERAL (SELECT location_key FROM "
        + mapping.relation("bindings")
        + " o WHERE b.network_id IS NOT NULL AND o.provider_system='npi' "
        + "AND (o.provider_id,o.location_id)=(p.provider_id,p.location_id) OFFSET 0) o ON true "
    )
    return (
        f"WITH page AS MATERIALIZED (SELECT {keys},provider_system,provider_id,location_id,evidence_basis,reference_rows "
        f"FROM {stage.relation('pairs')} WHERE ({keys})>({lower}) ORDER BY {keys} LIMIT {_PAIR_PAGE_SIZE}), "
        "resolved AS MATERIALIZED (SELECT p.*,b.network_id,o.location_key"
        + joins
        + "), mapped AS (INSERT INTO "
        + mapping.relation("memberships")
        + " SELECT network_id,provider_system,provider_id,location_id,"
        + evidence
        + f""" FROM resolved WHERE network_id IS NOT NULL AND location_key IS NOT NULL)
        SELECT (SELECT ARRAY[{keys}] FROM page ORDER BY {descending} LIMIT 1) AS last_keys,
          count(*) FILTER(WHERE network_id IS NOT NULL AND location_key IS NOT NULL) mapped_pair_rows,
          coalesce(sum(reference_rows) FILTER(WHERE network_id IS NOT NULL AND location_key IS NOT NULL),0)::bigint mapped_reference_rows,
          count(*) FILTER(WHERE network_id IS NULL) unapproved_pair_rows,
          coalesce(sum(reference_rows) FILTER(WHERE network_id IS NULL),0)::bigint unapproved_reference_rows,
          count(*) FILTER(WHERE network_id IS NOT NULL AND location_key IS NULL) unmatched_office_pair_rows,
          coalesce(sum(reference_rows) FILTER(WHERE network_id IS NOT NULL AND location_key IS NULL),0)::bigint unmatched_office_reference_rows
        FROM resolved"""
    )


async def _map_pair_pages(connection, stage, mapping, bindings, arguments):
    page_sql = _pair_page_sql(stage, mapping, bindings, arguments)
    after = ("", "", "", "")
    totals_by_kind = {}
    while True:
        counts_by_kind = dict(await connection.fetchrow(page_sql, *arguments, *after))
        after = counts_by_kind.pop("last_keys")
        for key, count_value in counts_by_kind.items():
            totals_by_kind[key] = totals_by_kind.get(key, 0) + count_value
        if after is None:
            return totals_by_kind


async def _map_v7_provider_only_rows(
    connection, stage, mapping, bindings, arguments, *, allowed_network_ids: tuple[int, ...] | None = None
) -> int:
    """Map v7 provider_only_roles into the temporary provider-only heap and record per-network counts."""
    generation_parameter = "$" + str(len(arguments)) + "::text"
    provider_only_relation = stage.relation("provider_only_roles")
    async with optional_build_settings_scope(connection):
        if not await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {provider_only_relation})"):
            mapping.provider_only_counts_by_network = {}
            return 0
        filter_clause = f" WHERE b.network_id = ANY(${len(arguments) + 1}::integer[])" if allowed_network_ids else ""
        extra_args = (list(allowed_network_ids),) if allowed_network_ids else ()
        insert_sql = (
            "INSERT INTO "
            + mapping.relation("provider_only")
            + " SELECT DISTINCT b.network_id,'npi',p.provider_id,encode(sha256(convert_to(jsonb_build_array('fhir-provider-only-v3',"
            + generation_parameter
            + ",CASE WHEN p.is_affiliation THEN 'OrganizationAffiliation' ELSE 'PractitionerRole' END,"
            + "p.resource_id,p.network_source_key)::text,'UTF8')),'hex') FROM "
            + provider_only_relation
            + " p JOIN "
            + _mapping_binding_rows(bindings)
            + " b ON b.source_key=p.network_source_key"
            + filter_clause
        )
        if not hasattr(connection, "fetch"):
            status = await connection.execute(insert_sql, *arguments, *extra_args)
            return _inserted_row_count(status)
        count_entries = await connection.fetch(
            f"WITH ins AS ({insert_sql} RETURNING network_id) "
            "SELECT network_id, count(*)::bigint AS cnt FROM ins GROUP BY network_id",
            *arguments,
            *extra_args,
        )
    counts_by_net = {int(entry["network_id"]): int(entry["cnt"]) for entry in count_entries}
    mapping.provider_only_counts_by_network = counts_by_net
    return sum(counts_by_net.values())


async def _map_cell_provider_only_rows(
    connection, stage, mapping, bindings, arguments, *, allowed_network_ids: tuple[int, ...] | None = None
) -> int:
    """Map v5/plan-tier source_cells provider-only rows into the temporary heap and record per-network counts."""
    generation_parameter = "$" + str(len(arguments)) + "::text"
    origin = source_origin(stage.document["origin"])
    cells_relation = stage.relation("cells")
    async with optional_build_settings_scope(connection):
        has_provider_only = await connection.fetchval(
            f"SELECT EXISTS(SELECT 1 FROM {cells_relation} "
            "WHERE resource_type IN ('PractitionerRole','OrganizationAffiliation') "
            "AND active IS DISTINCT FROM false AND cardinality(location_refs)=0 AND cardinality(network_refs)>0)"
        )
        if not has_provider_only:
            mapping.provider_only_counts_by_network = {}
            return 0
        provider_sql = (
            PLAN_TIER_SET_PROVIDER_ONLY_SQL
            if stage.document["contract"] == PLAN_TIER_CONTRACT
            else SET_PROVIDER_ONLY_SQL
        ).replace("{cells}", cells_relation)
        provider_sql = re.sub(r"\$(\d+)", lambda match: "$" + str(int(match[1]) + len(arguments)), provider_sql)
        base_args = (*arguments, origin.source_uri.rstrip("/"), date.fromisoformat(stage.document["membership_as_of"]))
        filter_clause = f" WHERE b.network_id = ANY(${len(base_args) + 1}::integer[])" if allowed_network_ids else ""
        extra_args = (list(allowed_network_ids),) if allowed_network_ids else ()
        insert_sql = (
            "INSERT INTO "
            + mapping.relation("provider_only")
            + " SELECT DISTINCT b.network_id,'npi',p.provider_id,encode(sha256(convert_to(jsonb_build_array('fhir-provider-only-v3',"
            + generation_parameter
            + ",p.resource_type,p.resource_id,p.network_source_key)::text,'UTF8')),'hex') FROM ("
            + provider_sql
            + ") p JOIN "
            + _mapping_binding_rows(bindings)
            + " b ON b.source_key=p.network_source_key"
            + filter_clause
        )
        if not hasattr(connection, "fetch"):
            status = await connection.execute(insert_sql, *base_args, *extra_args)
            return _inserted_row_count(status)
        count_entries = await connection.fetch(
            f"WITH ins AS ({insert_sql} RETURNING network_id) "
            "SELECT network_id, count(*)::bigint AS cnt FROM ins GROUP BY network_id",
            *base_args,
            *extra_args,
        )
    counts_by_net = {int(entry["network_id"]): int(entry["cnt"]) for entry in count_entries}
    mapping.provider_only_counts_by_network = counts_by_net
    return sum(counts_by_net.values())


async def _map_provider_rows(
    connection,
    stage,
    mapping,
    bindings,
    arguments,
    *,
    allowed_network_ids: tuple[int, ...] | None = None,
) -> int | None:
    """Insert graph provider-only rows into mapping's temp heap, optionally restricted to dirty network_ids."""
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    if "provider_only_roles" in stage_names:
        return await _map_v7_provider_only_rows(
            connection, stage, mapping, bindings, arguments, allowed_network_ids=allowed_network_ids
        )
    return await _map_cell_provider_only_rows(
        connection, stage, mapping, bindings, arguments, allowed_network_ids=allowed_network_ids
    )


async def _require_mapping_counts(
    connection,
    stage,
    mapping,
    totals,
    *,
    matched_office_count: int | None = None,
    missing_office_count: int | None = None,
):
    if matched_office_count is not None and missing_office_count is not None:
        office_count_by_field = {
            "matched_offices": matched_office_count,
            "missing_offices": missing_office_count,
        }
    elif matched_office_count is None:
        office_count_by_field = await connection.fetchrow(
            "SELECT matched_offices,(SELECT count(*) FROM "
            + mapping.relation("offices")
            + ")-matched_offices AS missing_offices FROM (SELECT count(*) AS matched_offices FROM "
            + mapping.relation("bindings")
            + ") matched"
        )
    else:
        total_offices = int(await connection.fetchval("SELECT count(*) FROM " + mapping.relation("offices")))
        office_count_by_field = {
            "matched_offices": matched_office_count,
            "missing_offices": total_offices - matched_office_count,
        }
    require(
        sum(totals[key] for key in ("mapped_pair_rows", "unapproved_pair_rows", "unmatched_office_pair_rows"))
        == stage.document["counts"]["pair_rows"],
        "mapping_counts",
    )
    require(
        sum(
            totals[key]
            for key in ("mapped_reference_rows", "unapproved_reference_rows", "unmatched_office_reference_rows")
        )
        == stage.document["counts"]["reference_rows"],
        "mapping_reference_counts",
    )
    return office_count_by_field


@dataclass(frozen=True)
class TypedGraphApproval:
    """Exact approved binding and catalog coordinates required by typed mapping."""

    approved_source: object
    binding_coordinates: object
    catalog_descriptor: dict
    catalog_generation: str | None = None
    catalog_bindings: object = None
    catalog_slot: object = None
    po_carry_directive: tuple[bool, tuple[int, ...] | None] | None = None


async def typed_graph_bindings(connection, approval, *, control_schema, typed=False):
    """Select explicit imported authority, preserving the legacy manual approval path."""
    if approval.catalog_bindings is None:
        from process import network_approved_source_bindings

        await network_approved_source_bindings.require_approved_network_source_bindings(
            connection, approval.approved_source, approval.binding_coordinates, control_schema=control_schema
        )
        return APPROVED_NETWORK_BINDINGS_SQL.format(namespace=_control_namespace(control_schema))
    from process.registry_imported_catalog_bindings import (
        published_catalog_binding_query,
        published_fhir_catalog_bindings_sql,
        require_fhir_binding_slot,
    )

    if approval.catalog_slot is not None:
        require_fhir_binding_slot(
            approval.catalog_slot,
            approval.catalog_bindings,
            approval.approved_source,
            approval.binding_coordinates,
            approval.catalog_descriptor,
            control_schema,
        )
        return approval.catalog_slot.binding_sql(typed=typed)
    query = published_catalog_binding_query if typed else published_fhir_catalog_bindings_sql
    return await query(
        connection,
        approval.catalog_bindings,
        approval.approved_source,
        approval.binding_coordinates,
        approval.catalog_descriptor,
        control_schema=control_schema,
    )


async def prepare_typed_graph_mapping(
    connection,
    stage,
    *,
    approval,
    address_source,
    runtime_roles,
    control_schema=None,
    table_names=None,
):
    """Prepare one graph through the same bounded lookup used by complete recipe batches."""
    mappings = await map_typed_graph_batch(
        connection,
        [(stage, approval, table_names)],
        address_source=address_source,
        runtime_roles=runtime_roles,
        control_schema=control_schema,
    )
    return mappings[0]


async def _prepare_mapping_workspace(
    connection,
    stage,
    approval,
    table_names,
    control_schema,
    *,
    membership_table=None,
    shared_office=None,
    membership_schema="pg_temp",
):
    """Prepare bindings, workspace temp tables, and approved keys for one graph."""
    approved_source = approval.approved_source
    binding_coordinates, catalog_descriptor = approval.binding_coordinates, approval.catalog_descriptor
    stage.require_ready()
    generation = require_catalog_graph_scope(stage, binding_coordinates, catalog_descriptor)
    if approval.catalog_generation is not None and approval.catalog_bindings is None:
        require(
            type(approval.catalog_generation) is str and re.fullmatch(r"[0-9a-f]{64}", approval.catalog_generation),
            "catalog_generation",
        )
        generation = approval.catalog_generation
    arguments = (approved_source.approved_revision, *binding_coordinates.sql_parameters, generation)
    is_plan_tier = stage.document["contract"] == PLAN_TIER_CONTRACT
    use_typed_rows = approval.catalog_bindings is not None and table_names is None and not is_plan_tier
    bindings = await typed_graph_bindings(connection, approval, control_schema=control_schema, typed=use_typed_rows)
    mapping = await _mapping_workspace(
        connection,
        stage,
        table_names,
        membership_table=membership_table,
        shared_office=shared_office,
        membership_schema=membership_schema,
        allow_prepopulated_memberships=membership_table is not None,
    )
    if approval.catalog_bindings is not None and table_names is None:
        bindings, arguments = await _prepare_mapping_bindings(
            connection, bindings, arguments, typed=use_typed_rows, catalog_slot=approval.catalog_slot
        )
        approved = bindings
    else:
        approved = await _approved_graph_keys(
            connection, bindings, arguments, allow_empty=approval.catalog_bindings is not None, plan_tiers=is_plan_tier
        )
    return (mapping, approval, generation, arguments, bindings), approved


async def _prepare_mapping_offices(
    connection,
    stage,
    approval,
    table_names,
    control_schema,
    *,
    membership_table=None,
    shared_office=None,
    membership_schema="pg_temp",
):
    if membership_table is not None:
        await _require_empty_membership_table(connection, membership_schema, membership_table)
    prepared, approved = await _prepare_mapping_workspace(
        connection,
        stage,
        approval,
        table_names,
        control_schema,
        membership_table=membership_table,
        shared_office=shared_office,
        membership_schema=membership_schema,
    )
    await _office_inputs(connection, stage, prepared[0], approved)
    return prepared


def _has_known_empty_provider_only_roles(stage) -> bool:
    """Return True when a verified frozen v7 capture proves zero provider_only_roles rows."""
    from process.network_fhir_typed_hyperedge_mapping import is_frozen_typed_capture_stage

    if not is_frozen_typed_capture_stage(stage):
        return False
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    if "provider_only_roles" not in stage_names:
        return False
    capture = getattr(stage, "capture", None)
    content = capture.get("content") if isinstance(capture, dict) else None
    provider_only = content.get("provider_only_roles") if isinstance(content, dict) else None
    return isinstance(provider_only, dict) and type(provider_only.get("rows")) is int and provider_only["rows"] == 0


async def _finalize_mapping_record(
    connection,
    prepared,
    totals,
    address_source,
    *,
    has_membership_stage,
    matched_office_count: int | None = None,
    missing_office_count: int | None = None,
):
    """Map provider-only rows, verify counters, build mapping metadata, and release office staging."""
    mapping, approval, generation, arguments, bindings = prepared
    stage, approved_source = mapping.source_stage, approval.approved_source
    po_carry_directive = getattr(approval, "po_carry_directive", None)
    should_skip_po, dirty_filter = po_carry_directive if po_carry_directive is not None else (False, None)
    if _has_known_empty_provider_only_roles(stage):
        mapping.provider_only_rows = 0
        mapping.provider_only_counts_by_network = {}
    elif should_skip_po:
        mapping.provider_only_rows = 0
        mapping.provider_only_counts_by_network = {}
        mapping.is_provider_only_carry_skipped = True
    else:
        mapping.provider_only_dirty_filter = dirty_filter
        mapping.provider_only_rows = await _map_provider_rows(
            connection, stage, mapping, bindings, arguments, allowed_network_ids=dirty_filter
        )
    if isinstance(bindings, _PreparedBindingRows) and bindings.owned_table is not None and is_phase_pinned(connection):
        await connection.execute("DROP TABLE IF EXISTS " + bindings.owned_table)
    office_counts = await _require_mapping_counts(
        connection,
        stage,
        mapping,
        totals,
        matched_office_count=matched_office_count,
        missing_office_count=missing_office_count,
    )
    mapping.metadata = {
        "office_policy": POLICY,
        "canonicalizer_version": CANONICALIZER_VERSION,
        "catalog_generation": generation,
        "approved_revision": approved_source.approved_revision,
        "approved_generation_sha256": approved_source.generation_id,
        "address_source": asdict(address_source),
        "counters": {**stage.document["counts"], **totals, **dict(office_counts)},
    }
    mapping.metadata["counters"]["strict_pair_rows"] = mapping.metadata["counters"].pop("pair_rows")
    mapping.metadata["mapping_sha256"] = digest(mapping.metadata)
    mapping.require_ready()
    if has_membership_stage and missing_office_count is None:
        # Truncate in the allocating savepoint to release the relation's storage now.
        await connection.execute("TRUNCATE " + mapping.relation("offices"))
    return mapping


async def _finish_mapping(
    connection,
    prepared,
    address_source,
    matches,
    control_schema,
    *,
    factored_interner=None,
    reused_counts=None,
    factored_target: tuple[str, str] | None = None,
):
    mapping, approval, generation, arguments, bindings = prepared
    stage = mapping.source_stage
    if reused_counts is None:
        await _match_offices(connection, mapping, address_source, matches)
        if (
            not isinstance(matches, VerifiedOfficeMatches)
            and phase_address_descriptor(connection, address_source) is not None
        ):
            # Pair and provider mapping read no addresses; a large graph must not hold their locks.
            await commit_phase(connection)
    totals = await _map_pair_rows(
        connection,
        stage,
        mapping,
        bindings,
        arguments,
        factored_interner=factored_interner,
        factored_target=factored_target,
    )
    matched_count, missing_count = reused_counts if reused_counts is not None else (None, None)
    return await _finalize_mapping_record(
        connection,
        prepared,
        totals,
        address_source,
        has_membership_stage=False,
        matched_office_count=matched_count,
        missing_office_count=missing_count,
    )


def _stage_origin_source_id(stage) -> str | None:
    document = getattr(stage, "document", None)
    origin = document.get("origin") if isinstance(document, dict) else None
    source_id = origin.get("source_id") if isinstance(origin, dict) else None
    return source_id if isinstance(source_id, str) and source_id else None


class _FactoredSourceGroupMerger:
    """Merge multi-recipe same-source_id factored rows per group before appending to stage storage."""

    def __init__(self, prepared_mappings, *, is_enabled: bool):
        self._sid_by_index: dict[int, str] = {}
        self._indices_by_sid: dict[str, tuple[int, ...]] = {}
        self._last_index_by_sid: dict[str, int] = {}
        self._temp_tables_by_sid: dict[str, str] = {}
        if not is_enabled:
            return
        grouped_indices_by_sid: dict[str, list[int]] = {}
        for idx, selected in enumerate(prepared_mappings):
            source_id = _stage_origin_source_id(selected[0].source_stage)
            if source_id is None:
                return
            grouped_indices_by_sid.setdefault(source_id, []).append(idx)
        for source_id, member_indices in grouped_indices_by_sid.items():
            if len(member_indices) > 1:
                self._indices_by_sid[source_id] = tuple(member_indices)
                self._last_index_by_sid[source_id] = member_indices[-1]
                for member_idx in member_indices:
                    self._sid_by_index[member_idx] = source_id

    async def target_for(self, connection, index: int) -> tuple[str, str] | None:
        """Return a pg_temp merge buffer target for multi-recipe source_ids, else None for direct writes."""
        source_id = self._sid_by_index.get(index)
        if source_id is None:
            return None
        table_name = self._temp_tables_by_sid.get(source_id)
        if table_name is None:
            table_name = "factored_src_grp_" + uuid4().hex
            await connection.execute(
                f"CREATE TEMP TABLE {_identifier(table_name)} ("
                "provider_system TEXT NOT NULL, provider_id TEXT NOT NULL, location_id UUID NOT NULL, "
                "network_set_id INTEGER NOT NULL, membership_rows BIGINT NOT NULL)"
            )
            self._temp_tables_by_sid[source_id] = table_name
        return ("pg_temp", table_name)

    async def flush_if_last(self, connection, index: int, prepared_mappings) -> None:
        """Aggregate and append a multi-recipe source_id buffer once its final member finishes."""
        source_id = self._sid_by_index.get(index)
        if source_id is None or self._last_index_by_sid.get(source_id) != index:
            return
        table_name = self._temp_tables_by_sid.pop(source_id, None)
        if table_name is not None:
            target_rel = prepared_mappings[index][0].relation("memberships")
            temp_rel = "pg_temp." + _identifier(table_name)
            async with optional_build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
                await connection.execute(
                    f"INSERT INTO {target_rel}(provider_system,provider_id,location_id,network_set_id,membership_rows) "
                    "SELECT provider_system,provider_id,location_id,network_set_id,sum(membership_rows)::bigint "
                    f"FROM {temp_rel} GROUP BY provider_system,provider_id,location_id,network_set_id"
                )
            await connection.execute(f"DROP TABLE IF EXISTS {temp_rel}")
        for member_idx in self._indices_by_sid[source_id]:
            prepared_mappings[member_idx][0].is_factored_source_group_merged = True

    async def cleanup(self, connection) -> None:
        """Drop any remaining group merge temp tables safely on unwind."""
        if getattr(connection, "is_closed", lambda: False)():
            self._temp_tables_by_sid.clear()
            return
        for table_name in list(self._temp_tables_by_sid.values()):
            with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                await drain_operation(
                    connection.execute("DROP TABLE IF EXISTS pg_temp." + _identifier(table_name)),
                    preserve_cancellation=True,
                )
        self._temp_tables_by_sid.clear()


from process.network_worker_resources import scaled_worker_count

_FROZEN_FACT_READERS = scaled_worker_count(4, cpu_divisor=1.5, minimum=4, maximum=8)
_OFFICE_INPUT_READERS = 4
# Delta collectors at or above 1M pair rows run solo; total concurrent in-flight pair rows stay bounded at 4M.
_OFFICE_PREFETCH_SOLO_PAIR_ROWS = 1_000_000
_OFFICE_PREFETCH_MAX_IN_FLIGHT_PAIR_ROWS = 4_000_000


async def _cancel_and_drain_tasks(pending_tasks):
    """Cancel outstanding prefetch tasks and wait for full unwind before teardown."""
    active_tasks = [task for task in pending_tasks if task is not None]
    for task in active_tasks:
        if not task.done():
            task.cancel()
    if active_tasks:

        async def _gather_pending():
            await asyncio.gather(*active_tasks, return_exceptions=True)

        await drain_operation(_gather_pending(), preserve_cancellation=True)


async def _cancel_and_drain_prefetch(in_flight_by_index):
    """Cancel outstanding frozen-graph prefetch tasks and wait for full unwind before teardown."""
    await _cancel_and_drain_tasks(entry[0] for entry in in_flight_by_index.values())


async def _admit_pipelined_graph(
    connection, pool, selected, address_source, matches, mapper_cls, *, reused_counts=None
):
    """Match offices on coordinator (unless pre-populated from predecessor) and launch frozen-graph streaming."""
    from process.network_fhir_typed_hyperedge_mapping import (
        has_streamed_frozen_graph_on_pool,
        is_frozen_typed_capture_stage,
    )

    mapping, _approval, _generation, arguments, bindings = selected
    stage = mapping.source_stage
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    is_native_frozen_hyperedge = "roles" in stage_names and is_frozen_typed_capture_stage(stage)
    if reused_counts is not None:
        matched_office_count, missing_office_count = reused_counts
    else:
        matched_office_count = await _match_offices(
            connection, mapping, address_source, matches, drop_bindings_pk=is_native_frozen_hyperedge
        )
        missing_office_count = None
    if not is_native_frozen_hyperedge:
        return None, None, selected, matched_office_count, missing_office_count
    mapper = mapper_cls(arguments[-1])
    await _load_pair_mapper_inputs(connection, mapping, bindings, arguments, mapper)
    if mapper.approved_count() == 0 or (mapper.office_binding_count() == 0 and not mapper.has_duplicate_approved()):
        return None, mapper, selected, matched_office_count, missing_office_count
    task = asyncio.create_task(has_streamed_frozen_graph_on_pool(pool, stage, mapper))
    return task, mapper, selected, matched_office_count, missing_office_count


async def _drain_pipelined_graph(
    connection, entry, factored_interner, *, factored_target: tuple[str, str] | None = None
):
    """Await one prefetched graph mapper in recipe order and finalize its factored memberships."""
    from process.network_fhir_typed_hyperedge_mapping import (
        finish_factored_hyperedge_mapper,
        stream_hyperedge_factored_inputs,
        unmatched_hyperedge_totals,
    )

    task, mapper, selected, _matched_office_count, _missing_office_count = entry
    mapping, _approval, _generation, arguments, bindings = selected
    stage = mapping.source_stage
    if task is not None:

        async def _await_stream():
            return await task

        is_streamed = await drain_operation(_await_stream(), preserve_cancellation=True)
        if not is_streamed:
            await stream_hyperedge_factored_inputs(connection, stage, mapper)
        return await finish_factored_hyperedge_mapper(
            connection, mapping, mapper, factored_interner, factored_target=factored_target
        )
    if mapper is not None:
        return await unmatched_hyperedge_totals(connection, stage, mapper)
    return await _map_pair_rows(
        connection,
        stage,
        mapping,
        bindings,
        arguments,
        factored_interner=factored_interner,
        factored_target=factored_target,
    )


@dataclass(frozen=True, slots=True)
class _PipelinedBatchOptions:
    has_membership_stage: bool
    factored_interner: object
    pool_factory: object
    mapper_cls: object
    reused_counts_by_index: dict[int, tuple[int, int]]
    group_merger: _FactoredSourceGroupMerger


async def _finish_mapping_batch_pipelined(
    connection, prepared_mappings, address_source, matches, options: _PipelinedBatchOptions
):
    """Overlap frozen hyperedge reads across workers while draining interning in exact recipe order."""
    from process.network_phase_transactions import disable_coordinator_timeouts

    await disable_coordinator_timeouts(connection)
    mappings = []
    in_flight_by_index = {}
    next_submit = 0
    async with options.pool_factory(max_workers=_FROZEN_FACT_READERS) as pool:
        try:
            for drain_idx in range(len(prepared_mappings)):
                while next_submit < len(prepared_mappings) and len(in_flight_by_index) < _FROZEN_FACT_READERS:
                    in_flight_by_index[next_submit] = await _admit_pipelined_graph(
                        connection,
                        pool,
                        prepared_mappings[next_submit],
                        address_source,
                        matches,
                        options.mapper_cls,
                        reused_counts=options.reused_counts_by_index.get(next_submit),
                    )
                    next_submit += 1
                entry = in_flight_by_index.pop(drain_idx)
                factored_target = await options.group_merger.target_for(connection, drain_idx)
                totals = await _drain_pipelined_graph(
                    connection, entry, options.factored_interner, factored_target=factored_target
                )
                await options.group_merger.flush_if_last(connection, drain_idx, prepared_mappings)
                mapped = await _finalize_mapping_record(
                    connection,
                    entry[2],
                    totals,
                    address_source,
                    has_membership_stage=options.has_membership_stage,
                    matched_office_count=entry[3],
                    missing_office_count=entry[4],
                )
                entry = None
                mappings.append(mapped)
                await network_source_mapped()
        except BaseException:
            await _cancel_and_drain_prefetch(in_flight_by_index)
            raise
    return mappings


@dataclass(frozen=True, slots=True)
class _SequentialBatchOptions:
    has_membership_stage: bool
    factored_interner: object
    is_batch_verified: bool
    reused_by_index: dict[int, tuple[int, int]]
    group_merger: _FactoredSourceGroupMerger


async def _finish_mapping_batch_sequential(
    connection,
    prepared_mappings,
    address_source,
    matches,
    control_schema,
    options: _SequentialBatchOptions,
):
    """Finish mapped graphs sequentially in recipe order, releasing address locks between non-verified graphs."""
    mappings = []
    for idx, selected in enumerate(prepared_mappings):
        reused_counts = options.reused_by_index.get(idx)
        factored_target = await options.group_merger.target_for(connection, idx)
        mapped = await _finish_mapping(
            connection,
            selected,
            address_source,
            matches,
            control_schema,
            factored_interner=options.factored_interner,
            reused_counts=reused_counts,
            factored_target=factored_target,
        )
        await options.group_merger.flush_if_last(connection, idx, prepared_mappings)
        if options.has_membership_stage and reused_counts is None:
            # Truncate in the allocating savepoint to release the relation's storage now.
            await connection.execute("TRUNCATE " + mapped.relation("offices"))
        mappings.append(mapped)
        await network_source_mapped()
        if (
            reused_counts is None
            and not options.is_batch_verified
            and phase_address_descriptor(connection, address_source) is not None
        ):
            # A pinned build releases the address tables between graphs; the next graph re-resolves them.
            await commit_phase(connection, after_seconds=PAGE_COMMIT_SECONDS)
    return mappings


def _can_pipeline_factored_batch(
    connection, prepared_mappings, *, factored_interner, is_batch_verified: bool, pool_factory, mapper_cls
) -> bool:
    return (
        factored_interner is not None
        and is_batch_verified
        and isinstance(connection, asyncpg.Connection)
        and pool_factory is not None
        and mapper_cls is not None
        and hasattr(mapper_cls, "finish_factored")
        and len(prepared_mappings) > 1
    )


async def _finish_mapping_batch(
    connection,
    prepared_mappings,
    address_source,
    matches,
    control_schema,
    *,
    has_membership_stage,
    factored_interner,
    reused_counts_by_index=None,
):
    """Finalize one prepared batch through either pipelined hyperedge workers or sequential mapping."""
    from process.network_phase_transactions import current_worker_pool_factory

    reused_by_index = reused_counts_by_index or {}
    is_batch_verified = isinstance(matches, VerifiedOfficeMatches) or len(reused_by_index) == len(prepared_mappings)
    if is_batch_verified and phase_address_descriptor(connection, address_source) is not None:
        # Batch verification already finished reading the address heap; release its locks before per-graph work.
        await commit_phase(connection)
    is_merge_enabled = (
        factored_interner is not None and has_membership_stage and isinstance(connection, asyncpg.Connection)
    )
    group_merger = _FactoredSourceGroupMerger(prepared_mappings, is_enabled=is_merge_enabled)
    pool_factory = current_worker_pool_factory()
    mapper_cls = _native_mapping_class("TypedHyperedgeMapper") if factored_interner is not None else None
    try:
        if _can_pipeline_factored_batch(
            connection,
            prepared_mappings,
            factored_interner=factored_interner,
            is_batch_verified=is_batch_verified,
            pool_factory=pool_factory,
            mapper_cls=mapper_cls,
        ):
            options = _PipelinedBatchOptions(
                has_membership_stage,
                factored_interner,
                pool_factory,
                mapper_cls,
                reused_by_index,
                group_merger,
            )
            return await _finish_mapping_batch_pipelined(
                connection, prepared_mappings, address_source, matches, options
            )
        seq_options = _SequentialBatchOptions(
            has_membership_stage, factored_interner, is_batch_verified, reused_by_index, group_merger
        )
        return await _finish_mapping_batch_sequential(
            connection, prepared_mappings, address_source, matches, control_schema, seq_options
        )
    finally:
        await group_merger.cleanup(connection)


def _split_membership_target(membership_table) -> tuple[str, object]:
    if isinstance(membership_table, tuple):
        return membership_table[0], membership_table[1]
    return "pg_temp", membership_table


@dataclass
class _OfficePrefetchContext:
    connection: object
    control_schema: object
    membership_table: object
    pool_factory: object
    collector_cls: object
    stack: AsyncExitStack
    predecessor_reuse: object | None = None
    membership_schema: str = "pg_temp"
    pool: object | None = None
    first_office_name: str | None = None


@dataclass(frozen=True)
class _OfficePrefetchEntry:
    task: object | None
    prepared: tuple
    approved_keys: list | None
    pair_rows: int = 0
    is_large_delta: bool = False
    is_reused: bool = False
    empty_reused_counts: tuple[int, int] | None = None


def _stage_pair_rows(stage) -> int:
    document = getattr(stage, "document", None)
    counts = document.get("counts") if isinstance(document, dict) else None
    pair_rows = counts.get("pair_rows", 0) if isinstance(counts, dict) else 0
    return pair_rows if isinstance(pair_rows, int) and pair_rows > 0 else 0


async def _ensure_prefetch_pool(context: _OfficePrefetchContext):
    """Open the auxiliary reader pool lazily on the first eligible frozen hyperedge graph."""
    if context.pool is None:
        from process.network_phase_transactions import disable_coordinator_timeouts

        await disable_coordinator_timeouts(context.connection)
        context.pool = await context.stack.enter_async_context(context.pool_factory(max_workers=_OFFICE_INPUT_READERS))
    return context.pool


async def _admit_office_input(context: _OfficePrefetchContext, mapping_input, index: int) -> _OfficePrefetchEntry:
    """Prepare one graph's workspace and prefetch frozen hyperedge office candidates or reused bindings on pool."""
    from process.network_fhir_typed_hyperedge_mapping import (
        is_frozen_typed_capture_stage,
        stream_hyperedge_office_inputs_on_pool,
    )
    from process.network_fhir_typed_predecessor_offices import stream_reused_hyperedge_bindings_on_pool

    stage, approval, names = mapping_input
    shared_office = context.first_office_name if names is None and index > 0 else None
    prepared, approved = await _prepare_mapping_workspace(
        context.connection,
        stage,
        approval,
        names,
        context.control_schema,
        membership_table=context.membership_table,
        shared_office=shared_office,
        **({"membership_schema": context.membership_schema} if context.membership_schema != "pg_temp" else {}),
    )
    if index == 0 and names is None:
        context.first_office_name = prepared[0].table_names["offices"]
    stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
    if names is None and "roles" in stage_names and is_frozen_typed_capture_stage(stage):
        approved_keys = await _approved_office_keys(context.connection, approved)
        predecessor = context.predecessor_reuse
        expected_counts = predecessor.expected_counts_by_index.get(index) if predecessor is not None else None
        if not approved_keys:
            empty_reused = (0, 0) if expected_counts == (0, 0) else None
            return _OfficePrefetchEntry(None, prepared, None, empty_reused_counts=empty_reused)
        pool = await _ensure_prefetch_pool(context)
        pair_rows = _stage_pair_rows(stage)
        if expected_counts is not None:
            task = asyncio.create_task(
                stream_reused_hyperedge_bindings_on_pool(pool, stage, approved_keys, predecessor, expected_counts)
            )
            return _OfficePrefetchEntry(task, prepared, approved_keys, pair_rows=pair_rows, is_reused=True)
        task = asyncio.create_task(
            stream_hyperedge_office_inputs_on_pool(pool, stage, approved_keys, context.collector_cls)
        )
        return _OfficePrefetchEntry(
            task,
            prepared,
            approved_keys,
            pair_rows=pair_rows,
            is_large_delta=pair_rows >= _OFFICE_PREFETCH_SOLO_PAIR_ROWS,
        )
    await _office_inputs(context.connection, stage, prepared[0], approved)
    return _OfficePrefetchEntry(None, prepared, None)


async def _drain_office_input(connection, entry: _OfficePrefetchEntry, collector_cls):
    """Await one prefetched office collector or reused binding stream and load rows onto coordinator."""
    from process.network_fhir_typed_hyperedge_mapping import (
        copy_office_inputs_bytes,
        hyperedge_office_inputs_native,
    )
    from process.network_fhir_typed_predecessor_offices import has_copied_reused_bindings_chunks

    if entry.task is None:
        return entry.prepared, entry.empty_reused_counts
    # Await directly so parent cancellation stops visibility checks before COPY or Rust finalization begins.
    streamed = await entry.task
    if entry.is_reused:
        if streamed is not None:
            copy_chunks, expected_matched, expected_missing = streamed
            if await has_copied_reused_bindings_chunks(
                connection,
                entry.prepared[0],
                copy_chunks,
                expected_matched,
                binding_columns=BINDING_COLUMNS,
                drop_pk_fn=_drop_primary_key_constraint,
            ):
                return entry.prepared, (expected_matched, expected_missing)
        await hyperedge_office_inputs_native(
            connection,
            entry.prepared[0].source_stage,
            entry.prepared[0],
            entry.approved_keys,
            collector_cls,
            known_empty=True,
        )
        return entry.prepared, None
    if streamed is None:
        await hyperedge_office_inputs_native(
            connection,
            entry.prepared[0].source_stage,
            entry.prepared[0],
            entry.approved_keys,
            collector_cls,
            known_empty=True,
        )
        return entry.prepared, None
    copy_bytes, new_count = streamed
    await copy_office_inputs_bytes(connection, entry.prepared[0], copy_bytes, new_count)
    return entry.prepared, None


def _can_admit_concurrent_office_prefetch(
    context: _OfficePrefetchContext,
    inputs,
    in_flight_by_index: dict[int, _OfficePrefetchEntry],
    next_submit: int,
) -> bool:
    if not in_flight_by_index:
        return True
    if any(entry.is_large_delta for entry in in_flight_by_index.values()):
        return False
    next_pair_rows = _stage_pair_rows(inputs[next_submit][0])
    is_next_reused = (
        context.predecessor_reuse is not None and next_submit in context.predecessor_reuse.expected_counts_by_index
    )
    if not is_next_reused and next_pair_rows >= _OFFICE_PREFETCH_SOLO_PAIR_ROWS:
        return False
    in_flight_pair_rows = sum(entry.pair_rows for entry in in_flight_by_index.values())
    return in_flight_pair_rows + next_pair_rows <= _OFFICE_PREFETCH_MAX_IN_FLIGHT_PAIR_ROWS


async def _fill_office_prefetch_window(
    context: _OfficePrefetchContext, inputs, in_flight_by_index: dict[int, _OfficePrefetchEntry], next_submit: int
) -> int:
    while next_submit < len(inputs) and len(in_flight_by_index) < _OFFICE_INPUT_READERS:
        if not _can_admit_concurrent_office_prefetch(context, inputs, in_flight_by_index, next_submit):
            break
        in_flight_by_index[next_submit] = await _admit_office_input(context, inputs[next_submit], next_submit)
        next_submit += 1
    return next_submit


async def _prepare_mapping_batch_pipelined(
    connection,
    inputs,
    control_schema,
    *,
    membership_table,
    pool_factory,
    collector_cls,
    predecessor_reuse=None,
    reused_counts_by_index: dict[int, tuple[int, int]] | None = None,
):
    """Overlap committed hyperedge office reads across workers while preserving recipe order."""
    membership_schema, membership_name = _split_membership_target(membership_table)
    prepared_mappings = []
    in_flight_by_index: dict[int, _OfficePrefetchEntry] = {}
    next_submit = 0
    async with AsyncExitStack() as stack:
        context = _OfficePrefetchContext(
            connection=connection,
            control_schema=control_schema,
            membership_table=membership_name,
            pool_factory=pool_factory,
            collector_cls=collector_cls,
            stack=stack,
            predecessor_reuse=predecessor_reuse,
            membership_schema=membership_schema,
        )
        try:
            for drain_idx in range(len(inputs)):
                next_submit = await _fill_office_prefetch_window(context, inputs, in_flight_by_index, next_submit)
                prepared_item, reused_counts = await _drain_office_input(
                    connection, in_flight_by_index[drain_idx], collector_cls
                )
                prepared_mappings.append(prepared_item)
                if reused_counts is not None and reused_counts_by_index is not None:
                    reused_counts_by_index[drain_idx] = reused_counts
                in_flight_by_index.pop(drain_idx)
        except BaseException:
            await _cancel_and_drain_tasks(entry.task for entry in in_flight_by_index.values())
            raise
    return prepared_mappings


async def _prepare_mapping_batch_sequential(
    connection,
    inputs,
    control_schema,
    *,
    membership_table,
    predecessor_reuse=None,
    reused_counts_by_index: dict[int, tuple[int, int]] | None = None,
):
    """Prepare mapping workspaces sequentially, reusing verified predecessor bindings when eligible."""
    from process.network_fhir_typed_hyperedge_mapping import is_frozen_typed_capture_stage
    from process.network_fhir_typed_predecessor_offices import has_inserted_reused_hyperedge_bindings

    membership_schema, membership_name = _split_membership_target(membership_table)
    prepared_mappings = []
    for idx, (stage, approval, names) in enumerate(inputs):
        shared_office = prepared_mappings[0][0].table_names["offices"] if names is None and prepared_mappings else None
        prepared_item, approved = await _prepare_mapping_workspace(
            connection,
            stage,
            approval,
            names,
            control_schema,
            membership_table=membership_name,
            shared_office=shared_office,
            **({"membership_schema": membership_schema} if membership_schema != "pg_temp" else {}),
        )
        expected_counts = (
            predecessor_reuse.expected_counts_by_index.get(idx)
            if predecessor_reuse is not None and names is None and isinstance(connection, asyncpg.Connection)
            else None
        )
        stage_names = getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {})
        if expected_counts is not None and "roles" in stage_names and is_frozen_typed_capture_stage(stage):
            approved_keys = await _approved_office_keys(connection, approved)
            if not approved_keys and expected_counts == (0, 0):
                if reused_counts_by_index is not None:
                    reused_counts_by_index[idx] = expected_counts
                prepared_mappings.append(prepared_item)
                continue
            if approved_keys and await has_inserted_reused_hyperedge_bindings(
                connection, stage, prepared_item[0], approved_keys, predecessor_reuse, expected_counts
            ):
                if reused_counts_by_index is not None:
                    reused_counts_by_index[idx] = expected_counts
                prepared_mappings.append(prepared_item)
                continue
        await _office_inputs(connection, stage, prepared_item[0], approved)
        prepared_mappings.append(prepared_item)
    return prepared_mappings


async def _prepare_mapping_batch_inputs(
    connection,
    inputs,
    control_schema,
    *,
    membership_table,
    predecessor_reuse=None,
    reused_counts_by_index: dict[int, tuple[int, int]] | None = None,
):
    """Prepare mapping workspaces and offices, overlapping frozen hyperedge reads when eligible."""
    from process.network_phase_transactions import current_worker_pool_factory

    has_membership_stage = membership_table is not None
    pool_factory = current_worker_pool_factory() if has_membership_stage else None
    collector_cls = _native_mapping_class("TypedOfficeInputCollector") if pool_factory is not None else None
    if (
        has_membership_stage
        and pool_factory is not None
        and collector_cls is not None
        and isinstance(connection, asyncpg.Connection)
        and (len(inputs) > 1 or predecessor_reuse is not None)
    ):
        return await _prepare_mapping_batch_pipelined(
            connection,
            inputs,
            control_schema,
            membership_table=membership_table,
            pool_factory=pool_factory,
            collector_cls=collector_cls,
            predecessor_reuse=predecessor_reuse,
            reused_counts_by_index=reused_counts_by_index,
        )
    return await _prepare_mapping_batch_sequential(
        connection,
        inputs,
        control_schema,
        membership_table=membership_table,
        predecessor_reuse=predecessor_reuse,
        reused_counts_by_index=reused_counts_by_index,
    )


async def _require_empty_membership_table(connection, membership_schema: str, membership_name: str) -> None:
    _identifier(membership_schema)
    _identifier(membership_name)
    mem_rel = (
        "pg_temp." + _identifier(membership_name)
        if membership_schema == "pg_temp"
        else _identifier(membership_schema) + "." + _identifier(membership_name)
    )
    require(await connection.fetchval("SELECT NOT EXISTS(SELECT FROM " + mem_rel + ")"), "restart_from_zero")


async def _try_map_typed_graph_batch_unified(
    connection, inputs, *, address_source, control_schema, membership_table, factored_interner, predecessor_reuse
):
    from process.network_fhir_typed_batch_resolver import (
        can_use_batch_office_resolver,
        map_typed_graph_batch_unified,
    )

    if not await can_use_batch_office_resolver(
        connection,
        inputs,
        membership_table=membership_table,
        factored_interner=factored_interner,
        predecessor_reuse=predecessor_reuse,
    ):
        return None
    return await map_typed_graph_batch_unified(
        connection,
        inputs,
        address_source=address_source,
        control_schema=control_schema,
        membership_table=membership_table,
        factored_interner=factored_interner,
    )


async def _map_typed_graph_batch_legacy(
    connection,
    inputs,
    *,
    address_source,
    control_schema,
    membership_table,
    factored_interner,
    predecessor_reuse,
):
    from process.network_fhir_typed_office_lookup import typed_office_lookup
    from process.network_fhir_typed_predecessor_offices import delta_lookup_office_names
    from process.registry_network_import_progress import log_substep_elapsed

    has_membership_stage = membership_table is not None
    async with phase_savepoint(connection):
        if has_membership_stage and not (factored_interner is not None and factored_interner.set_count() > 0):
            mem_schema, mem_name = _split_membership_target(membership_table)
            await _require_empty_membership_table(connection, mem_schema, mem_name)
        prep_started = time.monotonic()
        reused_counts_by_index: dict[int, tuple[int, int]] = {}
        prepared_mappings = await _prepare_mapping_batch_inputs(
            connection,
            inputs,
            control_schema,
            membership_table=membership_table,
            predecessor_reuse=predecessor_reuse,
            reused_counts_by_index=reused_counts_by_index,
        )
        lookup_office_names = delta_lookup_office_names(prepared_mappings, reused_counts_by_index)
        if reused_counts_by_index:
            log_substep_elapsed(
                "office_batch_prepare",
                time.monotonic() - prep_started,
                metrics={
                    "reused_graphs": len(reused_counts_by_index),
                    "delta_graphs": len(prepared_mappings) - len(reused_counts_by_index),
                },
            )
        finish_options_by_name = {
            "has_membership_stage": has_membership_stage,
            "factored_interner": factored_interner,
            "reused_counts_by_index": reused_counts_by_index,
        }
        if not lookup_office_names:
            return await _finish_mapping_batch(
                connection, prepared_mappings, address_source, None, control_schema, **finish_options_by_name
            )
        async with typed_office_lookup(
            connection, lookup_office_names, address_source, owned_workspace=has_membership_stage
        ) as matches:
            return await _finish_mapping_batch(
                connection, prepared_mappings, address_source, matches, control_schema, **finish_options_by_name
            )


async def map_typed_graph_batch(
    connection,
    inputs,
    *,
    address_source,
    runtime_roles,
    control_schema=None,
    membership_table=None,
    factored_interner=None,
    predecessor_reuse=None,
):
    """Resolve every approved office before scanning the pinned address snapshot once for this batch."""
    require(bool(inputs), "mapping_inputs")
    unified = await _try_map_typed_graph_batch_unified(
        connection,
        inputs,
        address_source=address_source,
        control_schema=control_schema,
        membership_table=membership_table,
        factored_interner=factored_interner,
        predecessor_reuse=predecessor_reuse,
    )
    if unified is not None:
        return unified
    return await _map_typed_graph_batch_legacy(
        connection,
        inputs,
        address_source=address_source,
        control_schema=control_schema,
        membership_table=membership_table,
        factored_interner=factored_interner,
        predecessor_reuse=predecessor_reuse,
    )
