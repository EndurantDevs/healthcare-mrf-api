# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded native preparation and content checks for typed membership slices."""

import asyncio
import importlib
import io
from uuid import UUID, uuid4

from process.network_address_projection import _identifier
from process.network_phase_transactions import build_settings_scope, with_build_settings
from process.registry_typed_membership_parity import (
    COLUMNS,
    ORDER,
    _last_page_key,
    has_order_index,
    require_not_null_keys,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

_DOMAIN = b"network-office-slice-v1\0"
_METADATA_ROWS = 4096
_MATCH_ROWS = 100_000


def _parameters(start):
    types = ("integer", 'text COLLATE "C"', 'text COLLATE "C"', "uuid", 'text COLLATE "C"')
    return "(" + ",".join(f"${index}::{kind}" for index, kind in enumerate(types, start)) + ")"


def _page_range(after, upper):
    columns = "(" + ",".join("m." + term for term in ORDER.split(",")) + ")"
    if after is None:
        return columns + "<=" + _parameters(1), upper
    return columns + ">" + _parameters(1) + " AND " + columns + "<=" + _parameters(6), (*after, *upper)


def _matched_page_sql(tables, condition, affected, *, bindings_verified=False):
    membership, bindings, addresses, work, locations = tables
    affected_filter = (
        "TRUE"
        if affected is None
        else f"EXISTS(SELECT FROM {affected} changed WHERE changed.network_id=m.network_id AND changed.office_bucket=(get_byte(sha256(convert_to(b.location_key,'UTF8')),0)&63))"
    )
    if bindings_verified:
        key_expr = "b.location_key"
        address_join = ""
        binding_cols = "location_key"
    else:
        key_expr = "a.location_key"
        address_join = f"\n      LEFT JOIN {addresses} a ON a.location_key=b.location_key AND a.entity_type=b.entity_type AND a.entity_id=b.entity_id"
        binding_cols = "location_key,entity_type,entity_id"
    return f"""WITH subjects AS NOT MATERIALIZED (
      SELECT m.network_id,
        m.provider_system COLLATE "C" AS provider_system,
        m.provider_id COLLATE "C" AS provider_id,
        m.location_id,
        count(*)::bigint AS membership_rows
      FROM {membership} m WHERE {condition}
      GROUP BY m.network_id,m.provider_system COLLATE "C",m.provider_id COLLATE "C",m.location_id
    ), matched AS NOT MATERIALIZED (
      SELECT m.network_id,
        {key_expr}::text COLLATE "C" AS location_key,
        (get_byte(sha256(convert_to({key_expr},'UTF8')),0)&63)::integer AS office_bucket,
        m.membership_rows
      FROM subjects m LEFT JOIN LATERAL (
        SELECT {binding_cols} FROM {bindings} binding
        WHERE (binding.provider_system,binding.provider_id,binding.location_id)=(m.provider_system COLLATE "default",m.provider_id COLLATE "default",m.location_id)
        OFFSET 0
      ) b ON TRUE{address_join}
      WHERE {affected_filter}
    ), accumulated AS (
      INSERT INTO {work} AS prior
      SELECT network_id,location_key,office_bucket,sum(membership_rows)::bigint
      FROM matched
      GROUP BY network_id,office_bucket,location_key
      ORDER BY network_id,office_bucket,location_key
      ON CONFLICT(network_id,office_bucket,location_key) DO UPDATE SET membership_rows=prior.membership_rows+excluded.membership_rows
      RETURNING location_key
    ) INSERT INTO {locations} SELECT DISTINCT location_key FROM accumulated WHERE location_key IS NOT NULL ON CONFLICT DO NOTHING"""


async def _insert_matched_page(
    connection, tables, bounds, affected, *, statements_by_condition=None, bindings_verified=False
):
    condition, arguments = bounds
    statement = statements_by_condition.get(condition) if statements_by_condition is not None else None
    if statement is None:
        statement = await connection.prepare(
            _matched_page_sql(tables, condition, affected, bindings_verified=bindings_verified)
        )
        if statements_by_condition is not None:
            statements_by_condition[condition] = statement
    await statement.fetch(*arguments)


def _work_names(work):
    """Split a work relation into its optional schema and bare name; a bare name is a session table."""
    schema, _, name = work.rpartition(".")
    return (schema or None), name.strip('"')


def _sibling(work, suffix):
    schema, name = _work_names(work)
    relation = _identifier(name + suffix)
    return relation if schema is None else schema + "." + relation


async def ensure_work_index(connection, work):
    """Add the unique key that keyset readers page by; one-pass work is grouped and already unique."""
    _schema, name = _work_names(work)
    await with_build_settings(
        connection,
        f"CREATE UNIQUE INDEX IF NOT EXISTS {_identifier(name + '_key')} ON {work}"
        "(network_id,office_bucket,location_key) NULLS NOT DISTINCT",
    )


async def build_matched_facts(connection, schema, addresses, work, affected, *, bindings_verified=False):
    """Count every duplicate once; incremental or unverified passes aggregate one indexed key page at a time.

    A schema-qualified work relation is an unlogged candidate table built with parallel workers and shared
    buffers, and it survives phase commits; any leftover of a failed build is replaced. A bare name is a
    session table. Every consumer drops the work table when done.
    """
    membership = schema + ".network_membership"
    await require_not_null_keys(connection, membership)
    locations = _sibling(work, "_locations")
    kind = "TEMP" if _work_names(work)[0] is None else "UNLOGGED"
    await connection.execute(f"DROP TABLE IF EXISTS {work},{locations}")
    tables = (membership, schema + ".provider_location_binding", addresses, work, locations)
    is_one_pass = (affected is None and bindings_verified) or not await has_order_index(connection, membership)
    if is_one_pass:
        await _accumulate_in_one_pass(connection, tables, kind, affected=affected, bindings_verified=bindings_verified)
        if kind == "TEMP":
            # Session work is checked by keyset readers, possibly in read-only transactions.
            await ensure_work_index(connection, work)
        matched_locations_sql = (
            f"(SELECT count(*) FROM (SELECT location_key FROM {work} WHERE location_key IS NOT NULL "
            "GROUP BY location_key) distinct_locations)"
        )
    else:
        await connection.execute(f"""CREATE {kind} TABLE {work}(network_id integer,location_key text COLLATE "C",
          office_bucket integer,membership_rows bigint NOT NULL)""")
        await connection.execute(f'CREATE {kind} TABLE {locations}(location_key text COLLATE "C" PRIMARY KEY)')
        await ensure_work_index(connection, work)
        await _accumulate_page_by_page(connection, tables, affected, bindings_verified)
        matched_locations_sql = f"(SELECT count(*) FROM {locations})"
    async with build_settings_scope(connection):
        accounting_by_field = dict(
            await connection.fetchrow(f"""SELECT COALESCE(sum(membership_rows),0)::bigint AS membership_rows,
          COALESCE(sum(membership_rows) FILTER(WHERE network_id IS NULL OR network_id<=0 OR location_key IS NULL),0)::bigint AS invalid_memberships,
          COALESCE(sum(membership_rows) FILTER(WHERE length(location_key) NOT BETWEEN 1 AND 64),0)::bigint AS invalid_location_keys,
          count(*) FILTER(WHERE location_key IS NOT NULL) AS distinct_memberships,
          {matched_locations_sql} AS matched_locations FROM {work}""")
        )
        await connection.execute(f"ANALYZE {work}")
    if not is_one_pass:
        await connection.execute(f"DROP TABLE {locations}")
    return accounting_by_field


async def _accumulate_in_one_pass(connection, tables, kind, *, affected=None, bindings_verified=True):
    """Group every membership once with pre-hashed binding buckets and parallel Hash Left Join."""
    membership, bindings, addresses, work, _locations = tables
    binding_buckets = _sibling(work, "_buckets")
    address_join = (
        ""
        if bindings_verified
        else f"\n          JOIN {addresses} a ON a.location_key=b.location_key AND a.entity_type=b.entity_type AND a.entity_id=b.entity_id"
    )
    affected_where = (
        ""
        if affected is None
        else f"\n          WHERE EXISTS(SELECT FROM {affected} changed WHERE changed.network_id=m.network_id AND changed.office_bucket=b.office_bucket)"
    )
    await connection.execute(f"DROP TABLE IF EXISTS {binding_buckets}")
    try:
        # Hash each distinct location_key once instead of repeating per membership edge.
        await with_build_settings(
            connection,
            f"""CREATE {kind} TABLE {binding_buckets} AS
          SELECT b.provider_system,b.provider_id,b.location_id,
            b.location_key::text COLLATE "C" AS location_key,k.office_bucket
          FROM {bindings} b{address_join}
          JOIN (
            SELECT location_key,(get_byte(sha256(convert_to(location_key,'UTF8')),0)&63)::integer AS office_bucket
            FROM (SELECT DISTINCT location_key FROM {bindings}) distinct_keys
          ) k ON k.location_key=b.location_key""",
        )
        # Disabling mergejoin avoids a single-threaded index Merge Left Join over the membership order index.
        await with_build_settings(
            connection,
            f"""CREATE {kind} TABLE {work} AS
          SELECT m.network_id,b.location_key,b.office_bucket,count(*)::bigint AS membership_rows
          FROM {membership} m LEFT JOIN {binding_buckets} b
            ON (b.provider_system,b.provider_id,b.location_id)=(m.provider_system,m.provider_id,m.location_id){affected_where}
          GROUP BY 1,2,3""",
            extra_settings=(("enable_mergejoin", "off"),),
        )
    finally:
        await connection.execute(f"DROP TABLE IF EXISTS {binding_buckets}")


async def _accumulate_page_by_page(connection, tables, affected, bindings_verified):
    membership = tables[0]
    statements_by_condition = {}
    after = None
    while (
        endpoint := await _last_page_key(
            connection, "SELECT " + COLUMNS + " FROM " + membership, after, page_rows=_MATCH_ROWS
        )
    ) is not None:
        upper_keys = tuple(endpoint)
        await _insert_matched_page(
            connection,
            tables,
            _page_range(after, upper_keys),
            affected,
            statements_by_condition=statements_by_condition,
            bindings_verified=bindings_verified,
        )
        after = upper_keys


def require_complete_facts(accounting_by_field, candidate, affected):
    """Require exact bindings and complete closed-row accounting before slice reuse."""
    from process.network_membership_slices import NetworkMembershipSliceError

    if accounting_by_field["invalid_memberships"] or accounting_by_field["invalid_location_keys"]:
        raise NetworkMembershipSliceError("Selected memberships lack an exact provider/site/address binding")
    if candidate["accepted_rows"] != candidate["expected_rows"] or (
        affected is None and accounting_by_field["membership_rows"] != candidate["accepted_rows"]
    ):
        raise NetworkMembershipSliceError("Candidate membership accounting is incomplete")


async def matched_facts(connection, schema, addresses, work, candidate, affected):
    """Build exact native facts and enforce the complete selected-slice contract."""
    accounting_by_field = await build_matched_facts(connection, schema, addresses, work, affected)
    require_complete_facts(accounting_by_field, candidate, affected)
    return accounting_by_field


def _content_aggregate(key, domain_param="$3"):
    encoded = f"convert_to({key},'UTF8')"
    frame = f"int4send(octet_length({encoded}))||{encoded}"
    return f"encode(sha256({domain_param}::bytea||coalesce(string_agg({frame},''::bytea ORDER BY {key} COLLATE \"C\"),''::bytea)),'hex')"


async def _ref_metadata_page(connection, work, after):
    return await connection.fetch(
        f"""WITH keys AS MATERIALIZED (
          SELECT network_id,office_bucket FROM {work} WHERE (network_id,office_bucket)>($1,$2)
          GROUP BY network_id,office_bucket ORDER BY network_id,office_bucket LIMIT {_METADATA_ROWS})
          SELECT keys.network_id,keys.office_bucket,facts.row_count,facts.content_sha256 FROM keys CROSS JOIN LATERAL (
            SELECT count(*)::bigint AS row_count,{_content_aggregate("location_key")} AS content_sha256 FROM {work}
            WHERE network_id=keys.network_id AND office_bucket=keys.office_bucket) facts ORDER BY keys.network_id,keys.office_bucket""",
        *after,
        _DOMAIN,
    )


def _native_slice_ref_hasher_cls():
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(native_module, "NetworkSliceRefHasher", None)


async def _stream_work_to_slice_accumulator(connection, work, accumulator):
    from process.network_fhir_typed_office_lookup import copy_from_query_to_consumer

    await copy_from_query_to_consumer(
        connection,
        f"SELECT network_id::integer,office_bucket::integer,location_key::text FROM {work}",
        consume=accumulator.feed_copy_bytes,
    )


async def _prepare_refs_native(connection, copy_target, work, hasher_cls, previous=None):
    """Stream work rows sequentially into the Rust parallel bucket sorter/hasher and COPY refs back."""
    accumulator = hasher_cls()
    await _stream_work_to_slice_accumulator(connection, work, accumulator)
    hashed_refs = await drain_operation(asyncio.to_thread(accumulator.finish, _DOMAIN), preserve_cancellation=True)
    if not hashed_refs:
        return 0, 0
    if previous is not None:
        from process.network_membership_slices import _copy_ref_page

        reused = 0
        for offset in range(0, len(hashed_refs), _METADATA_ROWS):
            batch = hashed_refs[offset : offset + _METADATA_ROWS]
            reused += await _copy_ref_page(connection, copy_target, batch, previous)
        return len(hashed_refs), reused
    candidate_uuid = UUID(copy_target.candidate_id)
    ref_records = [
        (network_id, office_bucket, candidate_uuid, uuid4(), row_count, content_digest)
        for network_id, office_bucket, row_count, content_digest in hashed_refs
    ]
    copied = await drain_operation(
        connection.copy_records_to_table(
            "network_slice_ref",
            schema_name=copy_target.schema_name,
            columns=("network_id", "office_bucket", "artifact_candidate_id", "slice_id", "row_count", "content_sha256"),
            records=ref_records,
        ),
        preserve_cancellation=True,
    )
    return int(copied.removeprefix("COPY ")), 0


async def _prepare_new_refs_sql(connection, target, work):
    """Hash every slice of new work in SQL when the native slice hasher extension is unavailable."""
    schema = _identifier(target.schema_name)
    refs, stage = schema + ".network_slice_ref", schema + ".network_slice_ref_stage"
    await connection.execute(f"DROP TABLE IF EXISTS {stage}")
    # The hash definition is unchanged.
    domain = "'\\x" + _DOMAIN.hex() + "'::bytea"
    await with_build_settings(
        connection,
        f"""CREATE UNLOGGED TABLE {stage} AS
        SELECT network_id,office_bucket,count(*)::bigint AS row_count,
          {_content_aggregate("location_key", domain)} AS content_sha256
        FROM {work} GROUP BY network_id,office_bucket""",
    )
    status = await connection.execute(
        f"""INSERT INTO {refs}(network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256)
        SELECT network_id,office_bucket,$1::uuid,gen_random_uuid(),row_count,content_sha256
        FROM {stage} ORDER BY network_id,office_bucket""",
        UUID(target.candidate_id),
    )
    await connection.execute(f"DROP TABLE {stage}")
    return int(status.removeprefix("INSERT 0 ")), 0


def _native_slice_hasher_for_connection(connection):
    """Return the Rust slice hasher class when available and supported by the connection."""
    hasher_cls = _native_slice_ref_hasher_cls()
    if (
        hasher_cls is not None
        and hasattr(connection, "copy_from_query")
        and hasattr(connection, "copy_records_to_table")
    ):
        return hasher_cls
    return None


async def _prepare_new_refs(connection, copy_target, work):
    """Hash every slice of new work via the native streaming hasher when available, else SQL."""
    return await prepare_refs(connection, copy_target, work, None)


_V2_COPY_CHUNK_BYTES = 32 * 1024 * 1024


async def _copy_binary_blob(connection, schema_name, table_name, columns, blob, *, should_freeze: bool = False):
    import asyncpg

    copy_kwargs = (
        {"freeze": True}
        if should_freeze and isinstance(connection, asyncpg.Connection) and connection.is_in_transaction()
        else {}
    )
    with io.BytesIO(blob) as copy_stream:
        status = await drain_operation(
            connection.copy_to_table(
                table_name,
                schema_name=schema_name,
                columns=columns,
                source=copy_stream,
                format="binary",
                **copy_kwargs,
            ),
            preserve_cancellation=True,
        )
    return int(status.removeprefix("COPY "))


async def _prepare_v2_slices_native(connection, copy_target, work, hasher_cls):
    """Stream work rows into Rust v2 slice compiler and bulk-COPY office dict + int4[] slice refs."""
    from process.network_phase_transactions import has_truncated_for_copy_freeze

    accumulator = hasher_cls()
    await _stream_work_to_slice_accumulator(connection, work, accumulator)
    candidate_uuid = UUID(copy_target.candidate_id)
    total_slices, total_edges = await drain_operation(
        asyncio.to_thread(accumulator.finish_v2, _DOMAIN, candidate_uuid.bytes),
        preserve_cancellation=True,
    )
    dict_columns = ("office_id", "location_key", "network_ids")
    can_freeze = await has_truncated_for_copy_freeze(
        connection, copy_target.schema_name, ("network_office_dict", "network_slice_ref"), dict_columns
    )
    while (dict_chunk := accumulator.take_v2_dict_copy_chunk(_V2_COPY_CHUNK_BYTES)) is not None:
        await _copy_binary_blob(
            connection,
            copy_target.schema_name,
            "network_office_dict",
            dict_columns,
            dict_chunk,
            should_freeze=can_freeze,
        )
    ref_columns = (
        "network_id",
        "office_bucket",
        "artifact_candidate_id",
        "slice_id",
        "row_count",
        "content_sha256",
        "office_ids",
    )
    copied_slices = 0
    while (ref_chunk := accumulator.take_v2_ref_copy_chunk(_V2_COPY_CHUNK_BYTES)) is not None:
        copied_slices += await _copy_binary_blob(
            connection, copy_target.schema_name, "network_slice_ref", ref_columns, ref_chunk, should_freeze=can_freeze
        )
    if copied_slices != total_slices:
        from process.network_membership_slices import NetworkMembershipSliceError

        raise NetworkMembershipSliceError("Slice v2 COPY accounting differs")
    return total_slices, total_edges


async def _prepare_v2_slices_sql(connection, copy_target, work):
    """Build v2 office dictionary and int4[] slice references in SQL when native extension is unavailable."""
    schema = _identifier(copy_target.schema_name)
    dict_table = schema + ".network_office_dict"
    refs_table = schema + ".network_slice_ref"
    domain = "'\\x" + _DOMAIN.hex() + "'::bytea"
    async with build_settings_scope(connection):
        await connection.execute(
            f"""INSERT INTO {dict_table}(office_id,location_key,network_ids)
            SELECT row_number() OVER (ORDER BY location_key COLLATE "C")::integer,location_key,network_ids
            FROM (
              SELECT location_key,array_agg(DISTINCT network_id ORDER BY network_id) AS network_ids
              FROM {work} GROUP BY location_key
            ) distinct_offices"""
        )
        await connection.execute(f"ANALYZE {dict_table}")
        status = await connection.execute(
            f"""INSERT INTO {refs_table}(
              network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256,office_ids)
            SELECT w.network_id,w.office_bucket,$1::uuid,gen_random_uuid(),
              count(*)::bigint,
              {_content_aggregate("w.location_key", domain)},
              array_agg(d.office_id ORDER BY d.office_id)
            FROM {work} w
            JOIN {dict_table} d ON d.location_key=w.location_key
            GROUP BY w.network_id,w.office_bucket
            ORDER BY w.network_id,w.office_bucket""",
            UUID(copy_target.candidate_id),
        )
    total_slices = int(status.removeprefix("INSERT 0 "))
    total_edges = await connection.fetchval(f"SELECT COALESCE(sum(row_count),0)::bigint FROM {refs_table}")
    return total_slices, int(total_edges)


async def prepare_v2_slices(connection, copy_target, work):
    """Build v2 network_office_dict + network_slice_ref.office_ids via Rust streaming COPY or SQL fallback."""
    hasher_cls = _native_slice_hasher_for_connection(connection)
    if hasher_cls is not None and hasattr(hasher_cls, "finish_v2") and hasattr(connection, "copy_to_table"):
        return await _prepare_v2_slices_native(connection, copy_target, work, hasher_cls)
    return await _prepare_v2_slices_sql(connection, copy_target, work)


async def prepare_refs(connection, target, work, previous):
    """Hash C-ordered int4-framed keys via the native parallel hasher when available, else SQL."""
    hasher_cls = _native_slice_hasher_for_connection(connection)
    if hasher_cls is not None:
        return await _prepare_refs_native(connection, target, work, hasher_cls, previous=previous)
    if previous is None:
        return await _prepare_new_refs_sql(connection, target, work)
    await ensure_work_index(connection, work)
    from process.network_membership_slices import _copy_ref_page

    after, total, reused = (0, -1), 0, 0
    while True:
        page = await _ref_metadata_page(connection, work, after)
        if not page:
            return total, reused
        reused += await _copy_ref_page(connection, target, [tuple(entry) for entry in page], previous)
        total += len(page)
        after = page[-1]["network_id"], page[-1]["office_bucket"]


async def verify_work_refs(connection, target, work):
    """Compare independent full facts with content-verified refs, including extra keys."""
    from process.network_compact_readiness import _require

    refs = _identifier(target.schema_name) + ".network_slice_ref"
    after, total = (0, -1), 0
    while page := await _ref_metadata_page(connection, work, after):
        observed = await connection.fetch(
            f"""SELECT r.network_id,r.office_bucket,r.row_count,r.content_sha256 FROM {refs} r
            JOIN unnest($1::integer[],$2::integer[]) keys(network_id,office_bucket)
            USING(network_id,office_bucket) ORDER BY r.network_id,r.office_bucket""",
            [entry["network_id"] for entry in page],
            [entry["office_bucket"] for entry in page],
        )
        _require(list(map(tuple, page)) == list(map(tuple, observed)))
        total += len(page)
        after = page[-1]["network_id"], page[-1]["office_bucket"]
    _require(total == await connection.fetchval(f"SELECT count(*) FROM {refs}"))
