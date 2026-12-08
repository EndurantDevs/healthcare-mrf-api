# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Reduce native identities while reusing unchanged compact payload storage."""

import asyncio
import hashlib
import json
import logging
import time
from uuid import uuid4

from db.plan_release_storage import storage_identifier, storage_relation
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_source_storage as layout
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_candidate as candidate_rows
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_policy as policy_scope
from process import provider_directory_generic_source_storage as storage
from process.native_copy_cleanup import cleanup_interrupted_copy
from process.provider_directory_stage2_parallel import has_frozen_reader_pool, run_source_reader_tasks
from process.provider_directory_stage2_progress import elapsed_seconds, emit_stage2_progress

_LOGGER = logging.getLogger(__name__)
_SHARED_BODY_VALIDATION_MAX_PAGES = 2048
_V1_ALIAS_POINTER_COLUMNS = (
    "block_ordinal",
    "body_ordinal",
    "service_set_hash",
    "service_field_state",
    "npi_text",
)
_V2_ALIAS_POINTER_COLUMNS = (
    "block_ordinal",
    "body_ordinal",
    "shared_block_ordinal",
    "shared_body_ordinal",
    "service_set_id",
    "service_field_state",
    "network_set_id",
    "network_field_state",
    "url_prefix_token_id",
    "url_restore_mask",
    "npi_text",
)


def _output_tables(policy, binding):
    tables = layout.payload_tables(policy, binding["tables"])
    return compact.CompactPayloadTables(
        policy.schema,
        binding["tables"]["resource_output_aliases"]["name"],
        tables.reference_sets,
        tables.body_blocks,
        tables.shared_bodies,
        tables.reference_tokens,
        shared_body_index=tables.shared_body_index,
        is_v2=tables.is_v2,
    )


async def _prepare_relations(connection, policy, previous):
    """Allocate only final alias metadata, a resource view and empty derived heaps."""
    tables_by_root = dict(previous["tables"])
    prefix = tables_by_root["resource_input"]["name"].removesuffix("_ri")
    aliases = storage_relation(policy.schema, tables_by_root["resource_aliases"]["name"])
    name = prefix + "_oa"
    output = storage_relation(policy.schema, name)
    await connection.execute(
        f"CREATE TABLE {output} (LIKE {aliases} INCLUDING CONSTRAINTS INCLUDING STORAGE)" + storage.PRIVATE_HEAP_OPTIONS
    )
    tables_by_root["resource_output_aliases"] = {"schema": policy.schema, "name": name}
    await storage._close_grants(connection, policy, name)
    for root in storage.RELATIONS[1:]:
        name = prefix + "_" + storage._SUFFIXES[root]
        relation = storage_relation(policy.schema, name)
        await connection.execute(
            f"CREATE TABLE {relation} (LIKE {storage_relation(policy.schema, root)} "
            "INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING CONSTRAINTS INCLUDING STORAGE)"
            + storage.PRIVATE_HEAP_OPTIONS
        )
        await storage._close_grants(connection, policy, name)
        tables_by_root[root] = {"schema": policy.schema, "name": name}
    name = prefix + "_r"
    tables_by_root[storage.RESOURCE] = {"schema": policy.schema, "name": name}
    output_tables = _output_tables(policy, {**previous, "tables": tables_by_root})
    await connection.execute(
        f"CREATE VIEW {storage_relation(policy.schema, name)} AS " + compact.compact_resource_sql(output_tables)
    )
    await storage._close_grants(connection, policy, name)
    return tables_by_root


_INDEX_ORDERED_GROUP = {
    "enable_sort": "off",
    "enable_hashagg": "off",
    "max_parallel_workers_per_gather": "0",
}
_COMPACT_OUTPUT_INDEXES = (
    '(dataset_id,resource_type COLLATE "C",resource_id COLLATE "C")',
    "(dataset_id,resource_id) WHERE resource_type='InsurancePlan'",
    "(npi_text,dataset_id,resource_type) WHERE resource_type IN('Practitioner','PractitionerRole')",
)


def _inserted_row_count(status):
    if isinstance(status, str) and status.startswith("INSERT "):
        parts = status.split()
        if len(parts) == 3 and parts[2].isdigit():
            return int(parts[2])
    return 1


async def _find_repeated_keys(connection, policy, binding):
    """Find keys with multiple active observations by streaming the alias key index."""
    name = "compact_repeated_" + uuid4().hex
    relation = storage_relation(policy.schema, name)
    await connection.execute(
        f"CREATE UNLOGGED TABLE {relation} (resource_type varchar(64),resource_id varchar(256),"
        "PRIMARY KEY(resource_type,resource_id))" + storage.PRIVATE_HEAP_OPTIONS
    )
    aliases = storage_relation(policy.schema, binding["tables"]["resource_aliases"]["name"])
    dataset_id = binding["identity"]["dataset_id"]
    async with compact_v2._local_settings(connection, **_INDEX_ORDERED_GROUP):
        status = await connection.execute(
            f'INSERT INTO {relation} SELECT resource_type COLLATE "C",resource_id COLLATE "C" FROM {aliases} '
            + completion._active_where("resource_input")
            + 'AND dataset_id=$3 GROUP BY resource_type COLLATE "C",resource_id COLLATE "C" HAVING count(*)>1',
            *completion._active_arguments(binding),
            dataset_id,
        )
    has_repeated = _inserted_row_count(status) > 0
    if has_repeated:
        await connection.execute(f"ANALYZE {relation}")
    return relation, has_repeated


def _repeated_match_sql(alias, repeated):
    return (
        f"EXISTS(SELECT 1 FROM {repeated} r "
        f'WHERE r.resource_type COLLATE "C"={alias}.resource_type COLLATE "C" '
        f'AND r.resource_id COLLATE "C"={alias}.resource_id COLLATE "C")'
    )


async def _select_latest_aliases(connection, policy, previous, tables_by_root, *, repeated=None, has_repeated=True):
    aliases = storage_relation(policy.schema, previous["tables"]["resource_aliases"]["name"])
    output = storage_relation(policy.schema, tables_by_root["resource_output_aliases"]["name"])
    tables = layout.payload_tables(policy, previous["tables"])
    columns = ",".join((*tables.alias_columns, "npi_text"))
    active_where = completion._active_where("resource_input")
    active_arguments = completion._active_arguments(previous)
    if repeated is None:
        await connection.execute(
            f"INSERT INTO {output} ({columns}) SELECT DISTINCT ON "
            f'(resource_type COLLATE "C",resource_id COLLATE "C") {columns} FROM {aliases} '
            + active_where
            + 'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal DESC,row_ordinal DESC',
            *active_arguments,
        )
        return
    dataset_id = previous["identity"]["dataset_id"]
    if not has_repeated:
        await connection.execute(
            f"INSERT INTO {output} ({columns}) SELECT {columns} FROM {aliases} {active_where}AND dataset_id=$3",
            *active_arguments,
            dataset_id,
        )
        return
    match_sql = _repeated_match_sql(aliases, repeated)
    await connection.execute(
        f"INSERT INTO {output} ({columns}) SELECT {columns} FROM {aliases} "
        f"{active_where}AND dataset_id=$3 AND NOT {match_sql}",
        *active_arguments,
        dataset_id,
    )
    await connection.execute(
        f"INSERT INTO {output} ({columns}) SELECT DISTINCT ON "
        f'(resource_type COLLATE "C",resource_id COLLATE "C") {columns} FROM {aliases} '
        f"{active_where}AND dataset_id=$3 AND {match_sql} "
        'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal DESC,row_ordinal DESC',
        *active_arguments,
        dataset_id,
    )


async def _insert_conflicts_from_repeated(connection, relation, resource, logical_sql, binding, repeated):
    active_where = completion._active_where("resource_input")
    active_arguments = completion._active_arguments(binding)
    dataset_id = binding["identity"]["dataset_id"]
    match_sql = _repeated_match_sql(resource, repeated)
    await connection.execute(
        f'INSERT INTO {relation} SELECT resource_type COLLATE "C",resource_id COLLATE "C" FROM {resource} '
        f"{active_where}AND dataset_id=$3 AND {match_sql} "
        'GROUP BY resource_type COLLATE "C",resource_id COLLATE "C" '
        "HAVING count(*)>1 AND count(DISTINCT (payload_hash,coalesce(acquired_resource_sha256,'')))>1",
        *active_arguments,
        dataset_id,
    )
    await connection.execute(
        f"WITH unchecked AS MATERIALIZED (SELECT r.resource_type,r.resource_id FROM {repeated} r "
        f"WHERE NOT EXISTS(SELECT FROM {relation} c "
        'WHERE c.resource_type COLLATE "C"=r.resource_type COLLATE "C" '
        'AND c.resource_id COLLATE "C"=r.resource_id COLLATE "C")),'
        f"selected AS MATERIALIZED (SELECT a.* FROM {resource} a "
        f"{active_where}AND a.dataset_id=$3 AND EXISTS(SELECT 1 FROM unchecked u "
        'WHERE u.resource_type COLLATE "C"=a.resource_type COLLATE "C" '
        'AND u.resource_id COLLATE "C"=a.resource_id COLLATE "C")) '
        f'INSERT INTO {relation} SELECT resource_type COLLATE "C",resource_id COLLATE "C" '
        f"FROM ({logical_sql}) logical "
        'GROUP BY resource_type COLLATE "C",resource_id COLLATE "C" '
        f"HAVING count(DISTINCT ({completion._DIVERGENCE_FIELDS['resource_input']}))>1",
        *active_arguments,
        dataset_id,
    )


async def _conflicting_keys(connection, policy, binding, *, repeated=None, has_repeated=True):
    """Find divergent repeated keys without expanding JSONB when hashes already differ."""
    name = "compact_conflicts_" + uuid4().hex
    relation = storage_relation(policy.schema, name)
    await connection.execute(
        f"CREATE UNLOGGED TABLE {relation} (resource_type varchar(64),resource_id varchar(256),"
        "PRIMARY KEY(resource_type,resource_id))" + storage.PRIVATE_HEAP_OPTIONS
    )
    if repeated is not None and not has_repeated:
        return relation
    tables = layout.payload_tables(policy, binding["tables"])
    resource = tables.relation("aliases")
    logical_sql = compact.compact_resource_sql(tables, observations=True, alias_cte="selected")
    if repeated is not None:
        await _insert_conflicts_from_repeated(connection, relation, resource, logical_sql, binding, repeated)
        return relation
    active_where = completion._active_where("resource_input")
    active_arguments = completion._active_arguments(binding)
    # Pass 1 avoids joining body tables for repeated keys whose hashes already diverge.
    await connection.execute(
        f'INSERT INTO {relation} SELECT resource_type COLLATE "C",resource_id COLLATE "C" FROM {resource} '
        + active_where
        + 'GROUP BY resource_type COLLATE "C",resource_id COLLATE "C" '
        + "HAVING count(*)>1 AND count(DISTINCT (payload_hash,coalesce(acquired_resource_sha256,'')))>1",
        *active_arguments,
    )
    # Pass 2 checks JSONB divergence only for repeated keys with identical hashes.
    await connection.execute(
        f'WITH repeated AS MATERIALIZED (SELECT r.resource_type COLLATE "C" AS resource_type,'
        f'r.resource_id COLLATE "C" AS resource_id FROM {resource} r '
        + active_where
        + 'GROUP BY r.resource_type COLLATE "C",r.resource_id COLLATE "C" HAVING count(*)>1),unchecked AS MATERIALIZED ('
        + f"SELECT r.resource_type,r.resource_id FROM repeated r WHERE NOT EXISTS("
        + f"SELECT FROM {relation} c WHERE (c.resource_type,c.resource_id)=(r.resource_type,r.resource_id))"
        + f"),selected AS MATERIALIZED (SELECT a.* FROM {resource} a JOIN unchecked USING(resource_type,resource_id) "
        + active_where
        + f') INSERT INTO {relation} SELECT resource_type COLLATE "C",resource_id COLLATE "C" '
        + f"FROM ({logical_sql}) logical "
        + 'GROUP BY resource_type COLLATE "C",resource_id COLLATE "C" '
        + f"HAVING count(DISTINCT ({completion._DIVERGENCE_FIELDS['resource_input']}))>1",
        *active_arguments,
    )
    return relation


async def _bounded_resources(connection, tables, dataset_id, query, *arguments, by_logical_key=False):
    """Fetch bounded locator pages before reconstructing their exact JSON payloads."""
    selected, charge = [], candidate_rows.COPY_FRAME_BYTES
    key_kwargs = {"by_logical_key": True} if by_logical_key else {}
    async for key in connection.cursor(query, *arguments, prefetch=candidate_rows.COPY_MAX_ROWS):
        if selected and (
            len(selected) == candidate_rows.COPY_MAX_ROWS or charge + key["read_bytes"] > candidate_rows.COPY_MAX_BYTES
        ):
            for resource in await compact.read_compact_payload_keys(
                connection, tables, dataset_id, selected, **key_kwargs
            ):
                yield dict(resource)
            selected, charge = [], candidate_rows.COPY_FRAME_BYTES
        selected.append(key)
        charge += key["read_bytes"]
    if selected:
        for resource in await compact.read_compact_payload_keys(connection, tables, dataset_id, selected, **key_kwargs):
            yield dict(resource)


async def _conflicting_rows(connection, policy, previous, conflicts):
    tables = layout.payload_tables(policy, previous["tables"])
    query = (
        f"SELECT a.batch_ordinal,a.row_ordinal,a.read_bytes FROM {tables.relation('aliases')} a "
        f"JOIN {conflicts} c USING(resource_type,resource_id) "
        + completion._active_where("resource_input")
        + 'ORDER BY resource_type COLLATE "C",resource_id COLLATE "C",batch_ordinal,row_ordinal'
    )
    async for resource in _bounded_resources(
        connection, tables, previous["identity"]["dataset_id"], query, *completion._active_arguments(previous)
    ):
        yield resource


async def _changed_resources(connection, policy, previous, candidate, directory, conflicts):
    """Reduce all observations of divergent keys with the unchanged pure callbacks."""
    prepare, merge = completion._resource_callbacks(directory, candidate)
    latest_by_key = {}

    async def observed_rows():
        """Retain at most the current and next complete key for exact provenance reuse."""
        async for resource in _conflicting_rows(connection, policy, previous, conflicts):
            latest_by_key[resource["resource_type"], resource["resource_id"]] = resource
            yield resource

    reduced = completion._reduced_rows(observed_rows(), dataset_id=candidate.dataset_id, prepare=prepare, merge=merge)
    async for resource in reduced:
        latest = prepare(latest_by_key.pop((resource["resource_type"], resource["resource_id"])))
        if storage._encoded(resource) != storage._encoded(latest):
            yield resource


async def _write_overrides(connection, policy, binding, resource_rows, *, session):
    tables = _output_tables(policy, binding)
    aliases = layout.payload_tables(policy, binding["tables"]).relation("aliases")
    await connection.execute(
        f"DELETE FROM {tables.relation('aliases')} WHERE dataset_id=$1 AND "
        "(resource_type,resource_id) IN(SELECT * FROM unnest($2::text[],$3::text[]))",
        binding["identity"]["dataset_id"],
        [resource["resource_type"] for resource in resource_rows],
        [resource["resource_id"] for resource in resource_rows],
    )
    matched = [] if tables.is_v2 else await _reusable_aliases(connection, policy, binding, resource_rows)
    if matched:
        try:
            await compact._copy(connection, tables, "aliases", (*tables.alias_columns, "npi_text"), matched)
        except (asyncio.CancelledError, TimeoutError) as interruption:
            await cleanup_interrupted_copy(session, connection, interruption)
            raise
    reused_keys = {(resource[3], resource[4]) for resource in matched}
    resource_rows = [
        resource
        for resource in resource_rows
        if (resource["resource_type"], resource["resource_id"]) not in reused_keys
    ]
    if not resource_rows:
        return 0
    ordinal = await connection.fetchval("SELECT nextval(pg_get_serial_sequence($1,'batch_ordinal'))", aliases)
    storage._require(type(ordinal) is int and binding["ordinal"] < ordinal < 2**63 - 1, "ordinal_exhausted")
    await storage._append_compact_resources(
        connection,
        policy,
        {**binding, "tables": {**binding["tables"], "resource_aliases": binding["tables"]["resource_output_aliases"]}},
        resource_rows,
        ordinal,
    )
    return len(resource_rows)


def _expected_bodies(rows, dataset_id, tables):
    aliases, blocks, _ = compact.prepare_compact_payload_batch(
        rows,
        dataset_id=dataset_id,
        batch_ordinal=1,
        format_id=tables.format,
        shared_bodies={} if tables.shared_bodies is not None else None,
        split_network_refs=tables.reference_tokens is not None,
    )
    bodies_by_block = {block[2]: json.loads(block[3]) for block in blocks}
    for alias in aliases:
        yield (
            alias[3],
            alias[4],
            alias[5],
            alias[6],
            compact._json(bodies_by_block[alias[7]][alias[8]]),
            alias[10],
            alias[9],
            alias[11],
        )


async def _reusable_aliases(connection, policy, binding, rows):
    """Reuse an earlier exact observation when reduction only selected its provenance."""
    tables = layout.payload_tables(policy, binding["tables"])
    matched_rows = []
    fields = ",".join("a." + name for name in (*compact._ALIAS_COLUMNS, "npi_text"))
    expected_bodies = _expected_bodies(rows, binding["identity"]["dataset_id"], tables)
    for batch in candidate_rows.copy_record_batches(expected_bodies):
        records = await connection.fetch(
            "WITH expected AS (SELECT * FROM unnest($3::text[],$4::text[],$5::text[],$6::text[],$7::jsonb[],"
            "$8::smallint[],$9::bytea[],$10::boolean[]) e(type,id,hash,acquired,body,state,refs,restore)) "
            f'SELECT DISTINCT ON (a.resource_type COLLATE "C",a.resource_id COLLATE "C") {fields} '
            f"FROM {tables.relation('aliases')} a JOIN expected e ON (a.resource_type,a.resource_id)=(e.type,e.id) "
            f"JOIN {tables.relation('body_blocks')} b "
            "ON (b.dataset_id,b.batch_ordinal,b.block_ordinal)=(a.dataset_id,a.batch_ordinal,a.block_ordinal) "
            "WHERE a.batch_ordinal>greatest($1::bigint,coalesce(($2::jsonb->>a.resource_type)::bigint,0)) "
            "AND a.resource_type NOT LIKE 'LU:%:pass:%' AND a.payload_hash=e.hash "
            "AND a.acquired_resource_sha256 IS NOT DISTINCT FROM e.acquired "
            "AND a.service_field_state=e.state AND a.service_set_hash IS NOT DISTINCT FROM e.refs "
            "AND a.restore_resource_id=e.restore AND b.bodies->a.body_ordinal=e.body "
            'ORDER BY a.resource_type COLLATE "C",a.resource_id COLLATE "C",a.batch_ordinal DESC,a.row_ordinal DESC',
            *completion._active_arguments(binding),
            *([record[column] for record in batch] for column in range(8)),
        )
        matched_rows.extend(tuple(record) for record in records)
    return matched_rows


async def _store_changed_resources(connection, policy, binding, rows, *, session):
    pending, charge, appended_count = [], candidate_rows.COPY_FRAME_BYTES, 0
    async for resource in rows:
        values = tuple(
            storage._encoded(resource[name]) if name == "payload_json" else resource[name]
            for name in candidate_rows.RESOURCE_COLUMNS
        )
        size = candidate_rows.copy_record_bytes(values)
        if pending and (len(pending) == candidate_rows.COPY_MAX_ROWS or charge + size > candidate_rows.COPY_MAX_BYTES):
            written = await _write_overrides(connection, policy, binding, pending, session=session)
            appended_count += int(written or 0)
            pending, charge = [], candidate_rows.COPY_FRAME_BYTES
        pending.append(resource)
        charge += size
    if pending:
        written = await _write_overrides(connection, policy, binding, pending, session=session)
        appended_count += int(written or 0)
    return appended_count


async def _finish_indexes(connection, policy, binding):
    output = _output_tables(policy, binding)
    relation = output.relation("aliases")
    await connection.execute(f"ALTER TABLE {relation} ADD PRIMARY KEY(dataset_id,resource_type,resource_id)")
    for index, definition in enumerate(_COMPACT_OUTPUT_INDEXES):
        await connection.execute(
            f"CREATE INDEX {storage_identifier(output.aliases + '_i' + str(index))} ON {relation} {definition}"
        )
    await completion._indexes(connection, policy, storage.WITNESS, binding["tables"][storage.WITNESS]["name"])
    await storage.refresh_statistics(
        connection,
        policy.schema,
        [
            table["name"]
            for root, table in binding["tables"].items()
            if root
            in {
                "resource_aliases",
                "resource_output_aliases",
                "resource_reference_sets",
                "resource_body_blocks",
                layout.SHARED_BODY_ROOT,
                layout.SHARED_BODY_INDEX_ROOT,
                layout.REFERENCE_TOKENS_ROOT,
            }
        ],
    )


def _all_aliases_sql(policy, binding):
    roots = ["resource_aliases"]
    if "resource_output_aliases" in binding["tables"]:
        roots.append("resource_output_aliases")
    return " UNION ALL ".join(
        "SELECT * FROM " + storage_relation(policy.schema, binding["tables"][root]["name"]) for root in roots
    )


async def _validate_observation_ordinals(connection, tables, binding, dataset_id):
    aliases = tables.relation("aliases")
    max_ordinal = await connection.fetchval(
        f"SELECT coalesce(max(batch_ordinal),0) FROM {aliases} WHERE dataset_id=$1",
        dataset_id,
    )
    storage._require(max_ordinal == binding["ordinal"], "compact_observation_ordinals_changed")
    invalid_ordinals = await connection.fetchval(
        f"SELECT count(*)>0 FROM (SELECT batch_ordinal FROM {aliases} GROUP BY batch_ordinal "
        "HAVING min(row_ordinal)<>0 OR max(row_ordinal)<>count(*)-1) bad"
    )
    storage._require(not invalid_ordinals, "compact_observation_ordinals_changed")


# Output and raw aliases are both indexed on (dataset_id, resource_type C, resource_id C[, batch, row]);
# joining on that full key lets each 200M-row check merge the two indexes in order instead of hashing
# or sorting a whole side to temp. A raw row at the same slot under another key counts as unmatched.
_RAW_SLOT_JOIN = (
    'a.dataset_id=o.dataset_id AND a.resource_type COLLATE "C"=o.resource_type COLLATE "C" '
    'AND a.resource_id COLLATE "C"=o.resource_id COLLATE "C" '
    "AND a.batch_ordinal=o.batch_ordinal AND a.row_ordinal=o.row_ordinal"
)
_INDEX_ORDERED_JOIN = {
    "enable_hashjoin": "off",
    "enable_sort": "off",
    "enable_material": "off",
    "max_parallel_workers_per_gather": "0",
}


async def _has_verified_output_alias_lineage(connection, policy, binding):
    """Verify reused output aliases against input aliases in one pass to avoid double scanning."""
    if "resource_output_aliases" not in binding["tables"]:
        return False, False
    raw_aliases_relation = storage_relation(policy.schema, binding["tables"]["resource_aliases"]["name"])
    output_tables = _output_tables(policy, binding)
    output_relation = output_tables.relation("aliases")
    pointer_columns = _V2_ALIAS_POINTER_COLUMNS if output_tables.is_v2 else _V1_ALIAS_POINTER_COLUMNS
    all_columns = (*output_tables.alias_columns, "npi_text")
    pointer_a = ",".join("a." + name for name in pointer_columns)
    pointer_o = ",".join("o." + name for name in pointer_columns)
    all_a = ",".join("a." + name for name in all_columns)
    all_o = ",".join("o." + name for name in all_columns)
    dataset_id = binding["identity"]["dataset_id"]
    async with compact_v2._local_settings(connection, **_INDEX_ORDERED_JOIN):
        lineage_counts = await connection.fetchrow(
            "SELECT count(*) FILTER (WHERE a.dataset_id IS NULL) AS unmatched, "
            "count(*) FILTER (WHERE o.dataset_id<>$1 OR o.resource_type='' "
            "OR o.resource_id='' OR o.payload_hash!~'^[0-9a-f]{64}$' "
            "OR (o.acquired_resource_sha256 IS NOT NULL AND o.acquired_resource_sha256!~'^[0-9a-f]{64}$') "
            f"OR (a.dataset_id IS NOT NULL AND ROW({pointer_o}) IS DISTINCT FROM ROW({pointer_a}))) AS alias_invalid, "
            f"count(*) FILTER (WHERE a.dataset_id IS NULL OR ROW({all_o}) IS DISTINCT FROM ROW({all_a})) "
            f"AS selected_invalid FROM {output_relation} o LEFT JOIN {raw_aliases_relation} a "
            f"ON {_RAW_SLOT_JOIN} WHERE o.batch_ordinal<=$2",
            dataset_id,
            binding["ordinal"],
        )
    if lineage_counts is None or lineage_counts["alias_invalid"] != 0 or lineage_counts["unmatched"] != 0:
        return False, False
    return True, lineage_counts["selected_invalid"] == 0


async def _validation_aliases_sql(connection, policy, binding):
    """Scan raw aliases plus only post-ordinal overrides when output aliases already match raw."""
    source = storage_relation(policy.schema, binding["tables"]["resource_aliases"]["name"])
    if "resource_output_aliases" not in binding["tables"]:
        return f"SELECT * FROM {source}"
    output = storage_relation(policy.schema, binding["tables"]["resource_output_aliases"]["name"])
    has_overrides = await connection.fetchval(
        f"SELECT EXISTS(SELECT 1 FROM {output} WHERE batch_ordinal>$1)",
        binding["ordinal"],
    )
    if has_overrides:
        return f"SELECT * FROM {source} UNION ALL SELECT * FROM {output} WHERE batch_ordinal>{int(binding['ordinal'])}"
    return f"SELECT * FROM {source}"


async def _validate_aliases(connection, tables, alias_sql, dataset_id):
    if tables.shared_bodies is not None:
        shared_join = (
            "LEFT JOIN (SELECT dataset_id,body_hash,payload->>'npi' AS expected_npi "
            f"FROM {tables.relation('shared_bodies')}) d ON {compact._SHARED_BODY_MATCH}"
        )
        npi_expression = "d.expected_npi"
        shared_invalid = " OR d.body_hash IS NULL"
    else:
        shared_join = ""
        npi_expression = compact._npi_expression_sql(tables)
        shared_invalid = ""
    invalid = await connection.fetchval(
        f"WITH aliases AS ({alias_sql}) SELECT count(*)>0 FROM aliases a "
        f"LEFT JOIN {tables.relation('body_blocks')} b "
        "ON (b.dataset_id,b.batch_ordinal,b.block_ordinal)=(a.dataset_id,a.batch_ordinal,a.block_ordinal) "
        f"LEFT JOIN {tables.relation('reference_sets')} s ON (s.dataset_id,s.set_hash)=(a.dataset_id,a.service_set_hash) "
        f"{shared_join} "
        "WHERE a.dataset_id<>$1 OR a.resource_type='' OR a.resource_id='' "
        "OR a.payload_hash!~'^[0-9a-f]{64}$' "
        "OR (a.acquired_resource_sha256 IS NOT NULL AND a.acquired_resource_sha256!~'^[0-9a-f]{64}$') "
        "OR b.dataset_id IS NULL OR a.body_ordinal>=jsonb_array_length(b.bodies) "
        "OR jsonb_typeof(b.bodies->a.body_ordinal) NOT IN('object','string') "
        "OR (a.service_field_state=2 AND s.set_hash IS NULL) "
        f"OR a.npi_text IS DISTINCT FROM {npi_expression}{shared_invalid}",
        dataset_id,
    )
    storage._require(not invalid, "compact_alias_changed")


async def _validate_blocks(connection, tables, alias_sql, dataset_id):
    invalid = await connection.fetchval(
        f"WITH aliases AS ({alias_sql}),"
        "distinct_slots AS (SELECT dataset_id,batch_ordinal,block_ordinal,body_ordinal FROM aliases "
        "GROUP BY dataset_id,batch_ordinal,block_ordinal,body_ordinal),"
        "uses AS (SELECT dataset_id,batch_ordinal,block_ordinal,count(*) AS used "
        "FROM distinct_slots GROUP BY dataset_id,batch_ordinal,block_ordinal) "
        f"SELECT count(*)>0 FROM {tables.relation('body_blocks')} b LEFT JOIN uses u "
        "USING(dataset_id,batch_ordinal,block_ordinal) WHERE b.dataset_id<>$1 "
        "OR u.used IS DISTINCT FROM jsonb_array_length(b.bodies)::bigint",
        dataset_id,
    )
    storage._require(not invalid, "compact_block_changed")


async def _validate_reference_sets(connection, tables, alias_sql, dataset_id):
    references = (
        "CASE WHEN s.canonical_refs IS NOT NULL THEN ARRAY(SELECT "
        "'HealthcareService/'||replace(e.reference::text,'-','') FROM unnest(s.canonical_refs) "
        "WITH ORDINALITY e(reference,ordinal) ORDER BY e.ordinal) ELSE s.fallback_refs END"
    )
    invalid = await connection.fetchval(
        f"WITH aliases AS ({alias_sql}),uses AS (SELECT dataset_id,service_set_hash FROM aliases "
        "WHERE service_set_hash IS NOT NULL GROUP BY dataset_id,service_set_hash) "
        f"SELECT count(*)>0 FROM {tables.relation('reference_sets')} s "
        "LEFT JOIN uses u ON (u.dataset_id,u.service_set_hash)=(s.dataset_id,s.set_hash) "
        "WHERE s.dataset_id<>$1 OR u.service_set_hash IS NULL "
        "OR coalesce(array_ndims(s.canonical_refs),1)<>1 OR coalesce(array_ndims(s.fallback_refs),1)<>1 "
        "OR array_position(s.canonical_refs,NULL) IS NOT NULL OR array_position(s.fallback_refs,NULL) IS NOT NULL "
        "OR s.set_hash<>sha256(convert_to('['||coalesce((SELECT string_agg(to_json(e.reference)::text,',' "
        f"ORDER BY e.ordinal) FROM unnest({references}) WITH ORDINALITY e(reference,ordinal)),'')||']','UTF8'))",
        dataset_id,
    )
    storage._require(not invalid, "compact_reference_changed")


_SHARED_BODY_VALIDATION_CHUNK_ROWS = 10000


def _tid_page_ranges(total_pages, pages_per_chunk):
    """Split a heap into exhaustive, disjoint ctid page intervals."""
    if total_pages <= pages_per_chunk:
        return [(None, None)]
    cutoffs = list(range(pages_per_chunk, total_pages, pages_per_chunk))
    ranges = [(None, cutoffs[0])]
    ranges.extend((cutoffs[index], cutoffs[index + 1]) for index in range(len(cutoffs) - 1))
    ranges.append((cutoffs[-1], None))
    return ranges


def _tid_range_predicate(lower_page, upper_page, start_param):
    clauses, params = [], []
    param_index = start_param
    if lower_page is not None:
        clauses.append(f"ctid>=${param_index}::text::tid")
        params.append(f"({lower_page},0)")
        param_index += 1
    if upper_page is not None:
        clauses.append(f"ctid<${param_index}::text::tid")
        params.append(f"({upper_page},0)")
    return (" AND " + " AND ".join(clauses)) if clauses else "", params


def _shared_body_tid_chunk_sql(tokens, shared, tid_predicate):
    """Validate one sequential Tid Range Scan chunk via relational joins without JSONB size limits."""
    return (
        "WITH chunk AS MATERIALIZED ("
        f"SELECT dataset_id,body_hash,payload,network_field_state,network_token_ids FROM {shared} "
        f"WHERE true{tid_predicate}), "
        "distinct_lists AS MATERIALIZED ("
        "SELECT row_number() OVER () AS list_id,network_token_ids "
        "FROM (SELECT DISTINCT network_token_ids FROM chunk WHERE network_field_state=2) lists), "
        "needed_tokens AS MATERIALIZED ("
        "SELECT t.token_id,to_jsonb(t.reference_text)::text AS ref_json "
        "FROM (SELECT DISTINCT token_id FROM distinct_lists,unnest(network_token_ids) AS token_id) nt "
        f"JOIN {tokens} t ON (t.dataset_id,t.token_id)=($1,nt.token_id)), "
        "list_encoded AS ("
        "SELECT l.list_id,count(nt.token_id) AS matched,"
        "convert_to('['||coalesce(string_agg(nt.ref_json,',' ORDER BY e.ordinal),'')||']','UTF8') AS net_bytes "
        "FROM distinct_lists l "
        "CROSS JOIN LATERAL unnest(l.network_token_ids) WITH ORDINALITY e(token_id,ordinal) "
        "LEFT JOIN needed_tokens nt ON nt.token_id=e.token_id "
        "GROUP BY l.list_id) "
        "SELECT count(*) FILTER (WHERE d.dataset_id<>$1 OR "
        "(d.network_field_state=0 AND d.body_hash<>sha256(convert_to(d.payload::text,'UTF8'))) "
        "OR (d.network_field_state=1 AND d.body_hash<>sha256(convert_to(d.payload::text,'UTF8')||decode('01','hex'))) "
        "OR (d.network_field_state=2 AND ("
        "coalesce(array_ndims(d.network_token_ids),1)<>1 "
        "OR array_position(d.network_token_ids,NULL) IS NOT NULL "
        "OR coalesce(le.matched,0) IS DISTINCT FROM cardinality(d.network_token_ids) "
        "OR d.body_hash<>sha256(convert_to(d.payload::text,'UTF8')||decode('02','hex')"
        "||coalesce(le.net_bytes,'[]'::bytea))))) "
        "AS invalid_count "
        "FROM chunk d LEFT JOIN distinct_lists dl "
        "ON d.network_field_state=2 AND dl.network_token_ids=d.network_token_ids "
        "LEFT JOIN list_encoded le ON le.list_id=dl.list_id"
    )


async def _shared_body_page_ranges(connection, shared):
    total_pages = await connection.fetchval(
        "SELECT (pg_relation_size($1::regclass) / current_setting('block_size')::bigint)::bigint",
        shared,
    )
    pages_per_chunk = max(1, min(_SHARED_BODY_VALIDATION_MAX_PAGES, _SHARED_BODY_VALIDATION_CHUNK_ROWS // 10 or 1))
    return _tid_page_ranges(int(total_pages or 0), pages_per_chunk)


async def _has_foreign_dataset(connection, relation, dataset_id):
    """Verify every row belongs to dataset_id using O(1) PK min/max index probes."""
    return bool(
        await connection.fetchval(
            f"SELECT coalesce(min(dataset_id)<>$1 OR max(dataset_id)<>$1,false) FROM {relation}",
            dataset_id,
        )
    )


async def _validate_shared_bodies(connection, tables, dataset_id, *, database=None, allow_parallel=False):
    if tables.shared_bodies is None:
        return
    shared = tables.relation("shared_bodies")
    storage._require(not await _has_foreign_dataset(connection, shared, dataset_id), "compact_shared_body_changed")
    page_ranges = await _shared_body_page_ranges(connection, shared)
    worker_database = database if allow_parallel else None
    if tables.reference_tokens is None:

        async def _check_plain_range(worker_connection, page_range):
            tid_predicate, params = _tid_range_predicate(page_range[0], page_range[1], 2)
            invalid_count = await worker_connection.fetchval(
                f"SELECT count(*) FROM {shared} WHERE true{tid_predicate} "
                "AND (dataset_id<>$1 OR body_hash<>sha256(convert_to(payload::text,'UTF8')))",
                dataset_id,
                *params,
            )
            storage._require(invalid_count == 0, "compact_shared_body_changed")

        await run_source_reader_tasks(
            worker_database,
            connection,
            page_ranges,
            _check_plain_range,
            include_primary=True,
            max_workers=None if allow_parallel else 1,
        )
        return
    tokens = tables.relation("reference_tokens")
    storage._require(not await _has_foreign_dataset(connection, tokens, dataset_id), "compact_shared_body_changed")

    async def _check_tokenized_range(worker_connection, page_range):
        tid_predicate, params = _tid_range_predicate(page_range[0], page_range[1], 2)
        chunk_sql = _shared_body_tid_chunk_sql(tokens, shared, tid_predicate)
        invalid_count = await worker_connection.fetchval(chunk_sql, dataset_id, *params)
        storage._require(invalid_count == 0, "compact_shared_body_changed")

    await run_source_reader_tasks(
        worker_database,
        connection,
        page_ranges,
        _check_tokenized_range,
        include_primary=True,
        max_workers=None if allow_parallel else 1,
    )


async def _validate_storage_internal(connection, policy, binding, *, database=None, has_appended_in_tx=False):
    """Exhaustively check logical identity, block coverage, ordered sets and NPI data."""
    tables = layout.payload_tables(policy, binding["tables"])
    dataset_id = binding["identity"]["dataset_id"]
    is_lineage_verified, is_selected_verified = await _has_verified_output_alias_lineage(connection, policy, binding)
    alias_sql = (
        await _validation_aliases_sql(connection, policy, binding)
        if is_lineage_verified
        else _all_aliases_sql(policy, binding)
    )
    can_parallelize = (database is not None or has_frozen_reader_pool()) and not has_appended_in_tx
    if tables.is_v2:
        from process.provider_directory_compact_v2 import validate_v2_storage

        await validate_v2_storage(connection, tables, alias_sql, dataset_id)
    else:
        await _validate_aliases(connection, tables, alias_sql, dataset_id)
        await _validate_blocks(connection, tables, alias_sql, dataset_id)
        await _validate_reference_sets(connection, tables, alias_sql, dataset_id)
        await _validate_shared_bodies(
            connection,
            tables,
            dataset_id,
            database=database,
            allow_parallel=can_parallelize,
        )
    await _validate_observation_ordinals(connection, tables, binding, dataset_id)
    witness = storage_relation(policy.schema, binding["tables"]["witness_input"]["name"])
    storage._require(
        not await connection.fetchval(f"SELECT EXISTS(SELECT FROM {witness})"), "compact_witness_unsupported"
    )
    return 1 if is_selected_verified else 0


async def validate_storage(connection, policy, binding):
    """Exhaustively check logical identity, block coverage, ordered sets and NPI data."""
    await _validate_storage_internal(connection, policy, binding)


_DEFAULT_VALIDATE_STORAGE = validate_storage


async def _call_validate_storage(connection, policy, binding, *, database=None, has_appended_in_tx=False):
    if validate_storage is _DEFAULT_VALIDATE_STORAGE:
        return await _validate_storage_internal(
            connection, policy, binding, database=database, has_appended_in_tx=has_appended_in_tx
        )
    await validate_storage(connection, policy, binding)
    return 0


async def _validate_output_keys(connection, policy, binding, *, selected_verified=False):
    raw_aliases_relation = storage_relation(policy.schema, binding["tables"]["resource_aliases"]["name"])
    output_relation = _output_tables(policy, binding).relation("aliases")
    dataset_id = binding["identity"]["dataset_id"]
    active_args = completion._active_arguments(binding)
    active_alias_where = (
        "a.batch_ordinal>greatest($2::bigint,coalesce(($3::jsonb->>a.resource_type)::bigint,0)) "
        "AND a.resource_type NOT LIKE 'LU:%:pass:%'"
    )
    key_match = 'o.resource_type COLLATE "C"=a.resource_type COLLATE "C" AND o.resource_id COLLATE "C"=a.resource_id COLLATE "C"'
    if await _has_foreign_dataset(connection, raw_aliases_relation, dataset_id):
        has_foreign_active = await connection.fetchval(
            f"SELECT EXISTS(SELECT 1 FROM {raw_aliases_relation} a WHERE a.dataset_id<>$1 AND {active_alias_where})",
            dataset_id,
            *active_args,
        )
        storage._require(not has_foreign_active, "compact_resource_keys_changed")
    # Hoisting dataset_id=$1 to the outer WHERE lets PostgreSQL merge-anti-join _ra_keys and _oa_i0 sequentially
    # instead of falling back to a Seq Scan + Nested Loop Anti Join with one index probe per alias row.
    async with compact_v2._local_settings(connection, **_INDEX_ORDERED_JOIN, enable_nestloop="off"):
        missing_in_output = await connection.fetchval(
            f"SELECT count(*)>0 FROM {raw_aliases_relation} a WHERE a.dataset_id=$1 AND {active_alias_where} "
            f"AND NOT EXISTS(SELECT 1 FROM {output_relation} o WHERE o.dataset_id=a.dataset_id AND {key_match})",
            dataset_id,
            *active_args,
        )
    storage._require(not missing_in_output, "compact_resource_keys_changed")
    output_filter = (
        "(o.batch_ordinal>$4 OR NOT ("
        "o.batch_ordinal>greatest($2::bigint,coalesce(($3::jsonb->>o.resource_type)::bigint,0)) "
        "AND o.resource_type NOT LIKE 'LU:%:pass:%')) AND "
        if selected_verified
        else ""
    )
    extra_args = (dataset_id, *active_args, binding["ordinal"]) if selected_verified else (dataset_id, *active_args)
    if await _has_foreign_dataset(connection, output_relation, dataset_id):
        if not selected_verified:
            storage._require(False, "compact_resource_keys_changed")
        has_foreign_output = await connection.fetchval(
            f"SELECT EXISTS(SELECT 1 FROM {output_relation} o WHERE {output_filter}o.dataset_id<>$1)",
            *extra_args,
        )
        storage._require(not has_foreign_output, "compact_resource_keys_changed")
    async with compact_v2._local_settings(connection, **_INDEX_ORDERED_JOIN, enable_nestloop="off"):
        extra_in_output = await connection.fetchval(
            f"SELECT count(*)>0 FROM {output_relation} o WHERE o.dataset_id=$1 AND {output_filter}NOT EXISTS("
            f"SELECT 1 FROM {raw_aliases_relation} a WHERE a.dataset_id=o.dataset_id "
            f"AND {active_alias_where} AND {key_match})",
            *extra_args,
        )
    storage._require(not extra_in_output, "compact_resource_keys_changed")


async def _validate_selected_aliases(connection, policy, binding):
    source = storage_relation(policy.schema, binding["tables"]["resource_aliases"]["name"])
    output_tables = _output_tables(policy, binding)
    output = output_tables.relation("aliases")
    columns = (*output_tables.alias_columns, "npi_text")
    expected = ",".join("a." + name for name in columns)
    selected = ",".join("o." + name for name in columns)
    async with compact_v2._local_settings(connection, **_INDEX_ORDERED_JOIN):
        invalid = await connection.fetchval(
            f"SELECT count(*)>0 FROM {output} o LEFT JOIN {source} a ON {_RAW_SLOT_JOIN} "
            f"WHERE o.batch_ordinal<=$1 AND ROW({expected}) IS DISTINCT FROM ROW({selected})",
            binding["ordinal"],
        )
    storage._require(not invalid, "compact_selected_observation_changed")


async def validate_output_structure(connection, policy, binding, *, selected_verified=False):
    """Check the complete final key set and metadata for reused observations."""
    await _validate_output_keys(connection, policy, binding, selected_verified=selected_verified)
    if not selected_verified:
        await _validate_selected_aliases(connection, policy, binding)


async def _validate_frozen_v2_sets(connection, tables, dataset_id):
    """Verify frozen v2 tokens and reference sets match their content hashes and shape."""
    rs, rt = tables.relation("reference_sets"), tables.relation("reference_tokens")
    invalid_tokens = await connection.fetchval(
        f"SELECT count(*)>0 FROM {rt} WHERE dataset_id<>$1 OR token_hash<>sha256(convert_to(reference_text,'UTF8'))",
        dataset_id,
    )
    storage._require(not invalid_tokens, "compact_reference_changed")
    invalid_shape = await connection.fetchval(
        f"SELECT count(*)>0 FROM {rs} "
        "WHERE dataset_id<>$1 OR coalesce(array_ndims(token_ids),1)<>1 "
        "OR array_position(token_ids,NULL) IS NOT NULL",
        dataset_id,
    )
    storage._require(not invalid_shape, "compact_reference_changed")
    invalid_hashes = await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {rs} s CROSS JOIN LATERAL ("
        "SELECT count(t.token_id) AS matched,"
        "convert_to('['||coalesce(string_agg(to_jsonb(t.reference_text)::text,',' ORDER BY e.ordinal),'')||']','UTF8') "
        "AS ref_bytes FROM unnest(s.token_ids) WITH ORDINALITY e(token_id,ordinal) "
        f"LEFT JOIN {rt} t ON t.dataset_id=$1 AND t.token_id=e.token_id) enc "
        "WHERE enc.matched IS DISTINCT FROM cardinality(s.token_ids) OR s.set_hash<>sha256(enc.ref_bytes))",
        dataset_id,
    )
    storage._require(not invalid_hashes, "compact_reference_changed")


def _v2_alias_check_sql(tables) -> str:
    """Build the set-based v2 alias anti-join with materialized block-count CTEs."""
    oa = tables.relation("aliases")
    sb, pb = tables.relation("shared_bodies"), tables.relation("body_blocks")
    rs, rt = tables.relation("reference_sets"), tables.relation("reference_tokens")
    return (
        f"WITH sb AS MATERIALIZED ("
        f"SELECT shared_block_ordinal,cardinality(bodies) AS body_count FROM {sb} WHERE dataset_id=$1"
        f"), pb AS MATERIALIZED ("
        f"SELECT batch_ordinal,block_ordinal,cardinality(bodies) AS body_count FROM {pb} WHERE dataset_id=$1"
        f") SELECT count(*)>0 FROM {oa} a "
        "LEFT JOIN sb ON sb.shared_block_ordinal=a.shared_block_ordinal "
        "LEFT JOIN pb ON a.block_ordinal>=0 AND (pb.batch_ordinal,pb.block_ordinal)=(a.batch_ordinal,a.block_ordinal) "
        f"LEFT JOIN (SELECT set_id FROM {rs} WHERE dataset_id=$1) ss "
        "ON a.service_field_state=2 AND ss.set_id=a.service_set_id "
        f"LEFT JOIN (SELECT set_id FROM {rs} WHERE dataset_id=$1) ns "
        "ON a.network_field_state=2 AND ns.set_id=a.network_set_id "
        f"LEFT JOIN (SELECT token_id FROM {rt} WHERE dataset_id=$1) up "
        "ON a.url_restore_mask>0 AND up.token_id=a.url_prefix_token_id "
        "WHERE a.dataset_id<>$1 OR a.resource_type='' OR a.resource_id='' "
        "OR a.payload_hash!~'^[0-9a-f]{64}$' "
        "OR (a.acquired_resource_sha256 IS NOT NULL AND a.acquired_resource_sha256!~'^[0-9a-f]{64}$') "
        "OR sb.shared_block_ordinal IS NULL OR a.shared_body_ordinal<0 OR a.shared_body_ordinal>=sb.body_count "
        "OR (a.block_ordinal>=0 AND (pb.block_ordinal IS NULL OR a.body_ordinal<0 OR a.body_ordinal>=pb.body_count)) "
        "OR (a.service_field_state=2 AND ss.set_id IS NULL) "
        "OR (a.network_field_state=2 AND ns.set_id IS NULL) "
        "OR (a.url_restore_mask>0 AND up.token_id IS NULL)"
    )


async def _validate_frozen_v2_aliases(connection, tables, dataset_id):
    """Verify every published v2 output alias points to valid body, provenance, set and token slots."""
    async with compact_v2._local_settings(
        connection,
        work_mem="256MB",
        enable_nestloop="off",
        enable_mergejoin="off",
        max_parallel_workers_per_gather="4",
    ):
        invalid_alias = await connection.fetchval(_v2_alias_check_sql(tables), dataset_id)
    storage._require(not invalid_alias, "compact_alias_changed")


async def _validate_frozen_v1_output(connection, tables, dataset_id):
    """Verify published v1 output aliases, set hashes, and shared-body content hashes."""
    output_alias_sql = f"SELECT * FROM {tables.relation('aliases')}"
    await _validate_aliases(connection, tables, output_alias_sql, dataset_id)
    references = (
        "CASE WHEN s.canonical_refs IS NOT NULL THEN ARRAY(SELECT "
        "'HealthcareService/'||replace(e.reference::text,'-','') FROM unnest(s.canonical_refs) "
        "WITH ORDINALITY e(reference,ordinal) ORDER BY e.ordinal) ELSE s.fallback_refs END"
    )
    invalid_sets = await connection.fetchval(
        f"SELECT count(*)>0 FROM {tables.relation('reference_sets')} s "
        "WHERE s.dataset_id<>$1 OR coalesce(array_ndims(s.canonical_refs),1)<>1 "
        "OR coalesce(array_ndims(s.fallback_refs),1)<>1 "
        "OR array_position(s.canonical_refs,NULL) IS NOT NULL OR array_position(s.fallback_refs,NULL) IS NOT NULL "
        "OR s.set_hash<>sha256(convert_to('['||coalesce((SELECT string_agg(to_json(e.reference)::text,',' "
        f"ORDER BY e.ordinal) FROM unnest({references}) WITH ORDINALITY e(reference,ordinal)),'')||']','UTF8'))",
        dataset_id,
    )
    storage._require(not invalid_sets, "compact_reference_changed")
    if tables.shared_bodies is None:
        return
    await _validate_shared_bodies(connection, tables, dataset_id, allow_parallel=has_frozen_reader_pool())


async def validate_frozen_output(connection, policy, binding):
    """Verify published compact tables and body-to-hash integrity without rescanning discarded raw inputs."""
    output_tables = _output_tables(policy, binding)
    dataset_id = binding["identity"]["dataset_id"]
    witness = storage_relation(policy.schema, binding["tables"]["witness_input"]["name"])
    storage._require(
        not await connection.fetchval(f"SELECT EXISTS(SELECT FROM {witness})"), "compact_witness_unsupported"
    )
    if output_tables.is_v2:
        await _validate_frozen_v2_sets(connection, output_tables, dataset_id)
        if output_tables.shared_body_index is not None:
            await compact_v2._validate_v2_shared_index(
                connection,
                output_tables.relation("shared_bodies"),
                output_tables.relation("shared_body_index"),
                dataset_id,
            )
        await _validate_frozen_v2_aliases(connection, output_tables, dataset_id)
        return
    await _validate_frozen_v1_output(connection, output_tables, dataset_id)


async def validate_output(connection, policy, binding, candidate, directory, *, selected_verified=False):
    """Validate every small result or a repeatable logical-key sample of a large one."""
    await validate_output_structure(connection, policy, binding, selected_verified=selected_verified)
    tables = _output_tables(policy, binding)
    population = await connection.fetchval(f"SELECT count(*) FROM {tables.relation('aliases')}")
    identity_by_field = {
        name: binding["identity"][name] for name in ("dataset_id", "endpoint_id", "acquisition_root_run_id")
    }
    seed = hashlib.sha256(storage._encoded(identity_by_field).encode()).hexdigest()
    query = (
        f"SELECT resource_type,resource_id,batch_ordinal,row_ordinal,read_bytes FROM {tables.relation('aliases')} "
        'ORDER BY md5(resource_type||chr(31)||resource_id||$1),resource_type COLLATE "C",resource_id COLLATE "C" LIMIT $2'
    )
    validate, _ = completion._resource_callbacks(directory, candidate)
    sampled = 0
    async for resource in _bounded_resources(
        connection, tables, candidate.dataset_id, query, seed, completion._RECHECK_ROWS, by_logical_key=True
    ):
        validate(resource)
        sampled += 1
    storage._require(sampled == min(population, completion._RECHECK_ROWS), "compact_validation_incomplete")
    _LOGGER.info("compact_completion_validation population=%s sampled=%s seed=%s", population, sampled, seed)


async def _emit_completion_step(dataset_id: str, step: str, started_monotonic: float) -> None:
    await emit_stage2_progress(
        f"compact_completion:{step}",
        is_forced=True,
        logger=_LOGGER,
        log_message=(
            f"Stage 2 compact_completion {step} dataset_id={dataset_id} "
            f"elapsed={elapsed_seconds(started_monotonic):.2f}s"
        ),
    )


async def _build_prepared_binding(
    connection, policy, previous, candidate, directory, *, uses_latest_postal: bool, started_monotonic: float
) -> tuple[dict, bool]:
    dataset_id = candidate.dataset_id
    await _emit_completion_step(dataset_id, "repeated_keys", started_monotonic)
    tables_by_root = await _prepare_relations(connection, policy, previous)
    binding_by_field = {**previous, "phase": "prepared", "tables": tables_by_root}
    repeated, has_repeated = await _find_repeated_keys(connection, policy, previous)
    await emit_stage2_progress("compact_completion:select_aliases", is_forced=True)
    await _select_latest_aliases(
        connection, policy, previous, tables_by_root, repeated=repeated, has_repeated=has_repeated
    )
    appended_override_count = 0
    if not uses_latest_postal and has_repeated:
        await emit_stage2_progress("compact_completion:resolve_conflicts", is_forced=True)
        conflicts = await _conflicting_keys(connection, policy, previous, repeated=repeated, has_repeated=has_repeated)
        changed = _changed_resources(connection, policy, previous, candidate, directory, conflicts)
        appended_override_count = await _store_changed_resources(
            connection, policy, binding_by_field, changed, session=policy_scope.source_copy_session()
        )
        await connection.execute(f"DROP TABLE {conflicts}")
    await connection.execute(f"DROP TABLE {repeated}")
    await _emit_completion_step(dataset_id, "indexes", started_monotonic)
    await _finish_indexes(connection, policy, binding_by_field)
    has_appended_in_tx = not isinstance(appended_override_count, int) or appended_override_count > 0
    return binding_by_field, has_appended_in_tx


async def _validate_and_maybe_rebuild(
    publisher, binding_by_field, candidate, directory, *, database=None, should_rebuild=False, has_appended_in_tx=False
) -> None:
    started_monotonic = time.monotonic()
    connection, policy = publisher.connection, publisher.policy
    dataset_id = candidate.dataset_id
    await _emit_completion_step(dataset_id, "validate_storage", started_monotonic)
    verified_flag = await _call_validate_storage(
        connection, policy, binding_by_field, database=database, has_appended_in_tx=has_appended_in_tx
    )
    await _emit_completion_step(dataset_id, "validate_output", started_monotonic)
    await validate_output(
        connection, policy, binding_by_field, candidate, directory, selected_verified=bool(verified_flag)
    )
    if should_rebuild:
        await completion.rebuild_latest_proof_shards_for_binding(publisher, binding_by_field, candidate, directory)


async def complete(publisher, previous, candidate, directory, *, database=None, rebuild_proof_shards=True):
    """Finish a closed native-ID projection without making a second payload heap."""
    connection, policy = publisher.connection, publisher.policy
    dataset_id = candidate.dataset_id
    started_monotonic = time.monotonic()
    uses_latest_postal = completion._uses_latest_observation_merge(directory, candidate)
    should_rebuild = uses_latest_postal and rebuild_proof_shards
    if previous["phase"] == "prepared":
        await _validate_and_maybe_rebuild(
            publisher, previous, candidate, directory, database=database, should_rebuild=should_rebuild
        )
        _LOGGER.info(
            "Stage 2 compact_completion prepared validation finished dataset_id=%s elapsed=%.2fs",
            dataset_id,
            elapsed_seconds(started_monotonic),
        )
        return previous
    binding_by_field, has_appended_in_tx = await _build_prepared_binding(
        connection,
        policy,
        previous,
        candidate,
        directory,
        uses_latest_postal=uses_latest_postal,
        started_monotonic=started_monotonic,
    )
    await _validate_and_maybe_rebuild(
        publisher,
        binding_by_field,
        candidate,
        directory,
        database=database,
        should_rebuild=should_rebuild,
        has_appended_in_tx=has_appended_in_tx,
    )
    storage._validate_binding(binding_by_field, previous["identity"], phases=("prepared",))
    await storage._store(connection, policy, previous["identity"], previous, binding_by_field)
    _LOGGER.info(
        "Stage 2 compact_completion finished dataset_id=%s elapsed=%.2fs",
        dataset_id,
        elapsed_seconds(started_monotonic),
    )
    return binding_by_field
