# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage 6A factored hyperedge office extraction and membership mapping."""

import asyncio

from process.network_fhir_typed_contract import require
from process.network_fhir_typed_hyperedge import hyperedge_pair_counts
from process.network_fhir_typed_office_lookup import (
    _relation_block_count,
    copy_bytes_chunks,
    copy_from_query_to_consumer,
)
from process.network_phase_transactions import optional_build_settings_scope
from process.uhc_flex_practitioner_async_safety import drain_operation

_ROLE_TID_CHUNK_BLOCKS = 32_768
_MEMBERSHIP_BATCH_ROWS = 250_000
_SQL_ROLE_PAGE_SIZE = 1_024
_OFFICE_COLUMNS = ("provider_id", "location_id", "address_key", "canonical_identity")
_MEMBER_COLUMNS = ("network_id", "provider_system", "provider_id", "location_id", "evidence_id")
_FACTORED_OFFICE_COLUMNS = ("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows")
_FACTORED_COPY_CHUNK_BYTES = 4 * 1024 * 1024


def _candidate_offices_sql(stage, approved_subquery):
    return f"""WITH approved_nets AS MATERIALIZED (
      SELECT n.network_seq
      FROM {stage.relation("networks")} n
      JOIN {approved_subquery} ak ON n.network_source_key=ak.source_key
    ),
    approved_net_sets AS MATERIALIZED (
      SELECT ns.network_set_id
      FROM {stage.relation("network_sets")} ns
      WHERE EXISTS (
        SELECT 1 FROM unnest(ns.network_seqs) AS seq(network_seq)
        JOIN approved_nets an ON an.network_seq=seq.network_seq
      )
    ),
    provider_loc_sets AS MATERIALIZED (
      SELECT DISTINCT r.provider_id,r.location_set_id
      FROM {stage.relation("roles")} r
      JOIN approved_net_sets ans ON ans.network_set_id=r.network_set_id
    ),
    provider_loc_seqs AS MATERIALIZED (
      SELECT DISTINCT pls.provider_id,unnest(ls.location_seqs) AS location_seq
      FROM provider_loc_sets pls
      JOIN {stage.relation("location_sets")} ls ON ls.location_set_id=pls.location_set_id
    )
    SELECT plq.provider_id::text AS provider_id,
           l.location_id::uuid AS location_id,
           l.address_key::uuid AS address_key,
           l.canonical_identity::text AS canonical_identity
    FROM provider_loc_seqs plq
    JOIN {stage.relation("locations")} l ON l.location_seq=plq.location_seq"""


async def copy_office_inputs_bytes(connection, mapping, copy_bytes, new_count) -> None:
    """Copy finalized unique office bytes into the workspace temporary offices table."""
    if not new_count:
        return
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


async def _finish_office_collector(collector):
    try:
        return await drain_operation(asyncio.to_thread(collector.finish_copy_bytes), preserve_cancellation=True)
    except ValueError as error:
        if str(error) == "office_collision":
            require(False, "office_collision")
        raise


async def stream_hyperedge_office_inputs_on_pool(pool, stage, approved_keys, collector_cls):
    """Stream committed frozen hyperedge office candidates on an auxiliary read-only worker."""
    from process.network_phase_transactions import disable_coordinator_timeouts

    roles_relation = stage.relation("roles")
    async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
        await disable_coordinator_timeouts(worker_conn)
        if not await worker_conn.fetchval("SELECT to_regclass($1::text) IS NOT NULL", roles_relation):
            return None
        collector = collector_cls()
        collector.mark_existing_empty()
        approved_subquery = '(SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k))'
        candidate_query = _candidate_offices_sql(stage, approved_subquery)
        async with optional_build_settings_scope(worker_conn):
            await copy_from_query_to_consumer(
                worker_conn, candidate_query, approved_keys, consume=collector.feed_candidate_copy_bytes
            )
    return await _finish_office_collector(collector)


async def hyperedge_office_inputs_native(
    connection, stage, mapping, approved_keys, collector_cls, *, known_empty: bool = False
):
    """Stream distinct approved `(provider_id, location_id)` tuples from factored sets into Rust."""
    offices = mapping.relation("offices")
    collector = collector_cls()
    if not known_empty and await connection.fetchval(f"SELECT EXISTS(SELECT FROM {offices})"):
        await copy_from_query_to_consumer(
            connection,
            f"SELECT provider_id::text,location_id::uuid,address_key::uuid,canonical_identity::text FROM {offices}",
            consume=collector.feed_existing_copy_bytes,
        )
        collector.finish_existing()
    else:
        collector.mark_existing_empty()

    approved_subquery = '(SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k))'
    candidate_query = _candidate_offices_sql(stage, approved_subquery)
    async with optional_build_settings_scope(connection):
        await copy_from_query_to_consumer(
            connection, candidate_query, approved_keys, consume=collector.feed_candidate_copy_bytes
        )
    copy_bytes, new_count = await _finish_office_collector(collector)
    await copy_office_inputs_bytes(connection, mapping, copy_bytes, new_count)


async def hyperedge_office_inputs_sql(connection, stage, mapping, approved, prepared_cls):
    """SQL fallback for extracting and collision-checking distinct approved offices on `v6` stages."""
    if isinstance(approved, prepared_cls):
        if approved.count == 0:
            return
        where_clause = f" WHERE {approved.slot_filter()}" if getattr(approved, "slot", None) is not None else ""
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
    candidates_cte = _candidate_offices_sql(stage, approved_subquery)
    offices = mapping.relation("offices")
    async with optional_build_settings_scope(connection):
        require(
            await connection.fetchval(
                f"""WITH candidates AS ({candidates_cte})
                SELECT NOT EXISTS(SELECT FROM (
                  SELECT c.provider_id,c.location_id,
                    min(c.address_key::text) AS address_min,max(c.address_key::text) AS address_max,
                    min(c.canonical_identity) AS identity_min,max(c.canonical_identity) AS identity_max
                  FROM candidates c GROUP BY c.provider_id,c.location_id
                ) g LEFT JOIN {offices} o USING(provider_id,location_id)
                WHERE g.address_min<>g.address_max OR g.identity_min<>g.identity_max
                  OR o.address_key::text<>g.address_min OR o.canonical_identity<>g.identity_min)""",
                *arguments,
            ),
            "office_collision",
        )
        await connection.execute(
            f"WITH candidates AS ({candidates_cte}) "
            f"INSERT INTO {offices} (provider_id,location_id,address_key,canonical_identity) "
            "SELECT DISTINCT provider_id,location_id,address_key,canonical_identity FROM candidates "
            "ON CONFLICT DO NOTHING",
            *arguments,
        )


async def unmatched_hyperedge_totals(connection, stage, mapper):
    """Compute exact unapproved/unmatched counters from set summaries when 0 memberships map."""
    async with optional_build_settings_scope(connection):
        if mapper.approved_count() == 0:
            counts = await hyperedge_pair_counts(connection, stage)
            return {
                "mapped_pair_rows": 0,
                "mapped_reference_rows": 0,
                "unapproved_pair_rows": int(counts["rows"]),
                "unapproved_reference_rows": int(counts["refs"]),
                "unmatched_office_pair_rows": 0,
                "unmatched_office_reference_rows": 0,
            }
        summary = await connection.fetchrow(
            f"""WITH approved_keys AS MATERIALIZED (
              SELECT DISTINCT k COLLATE "C" AS source_key FROM unnest($1::text[]) AS t(k)
            ),
            net_set_stats AS MATERIALIZED (
              SELECT ns.network_set_id,
                count(*) FILTER(WHERE ak.source_key IS NULL)::bigint AS unapp_cnt,
                coalesce(sum(elem.mult) FILTER(WHERE ak.source_key IS NULL),0)::bigint AS unapp_refs,
                count(*) FILTER(WHERE ak.source_key IS NOT NULL)::bigint AS app_cnt,
                coalesce(sum(elem.mult) FILTER(WHERE ak.source_key IS NOT NULL),0)::bigint AS app_refs
              FROM {stage.relation("network_sets")} ns
              CROSS JOIN LATERAL unnest(ns.network_seqs,ns.network_multiplicities) AS elem(seq,mult)
              JOIN {stage.relation("networks")} n ON n.network_seq=elem.seq
              LEFT JOIN approved_keys ak ON n.network_source_key=ak.source_key
              GROUP BY ns.network_set_id
            ),
            loc_set_stats AS MATERIALIZED (
              SELECT location_set_id,
                cardinality(location_seqs)::bigint AS loc_cnt,
                (SELECT sum(m)::bigint FROM unnest(location_multiplicities) AS m) AS loc_refs
              FROM {stage.relation("location_sets")}
            ),
            role_agg AS MATERIALIZED (
              SELECT network_set_id,location_set_id,count(*)::bigint AS role_cnt
              FROM {stage.relation("roles")}
              GROUP BY network_set_id,location_set_id
            )
            SELECT
              coalesce(sum(ra.role_cnt*ns.unapp_cnt*ls.loc_cnt),0)::bigint AS unapproved_pair_rows,
              coalesce(sum(ra.role_cnt*ns.unapp_refs*ls.loc_refs),0)::bigint AS unapproved_reference_rows,
              coalesce(sum(ra.role_cnt*ns.app_cnt*ls.loc_cnt),0)::bigint AS unmatched_office_pair_rows,
              coalesce(sum(ra.role_cnt*ns.app_refs*ls.loc_refs),0)::bigint AS unmatched_office_reference_rows
            FROM role_agg ra
            JOIN net_set_stats ns USING(network_set_id)
            JOIN loc_set_stats ls USING(location_set_id)""",
            mapper.approved_keys(),
        )
    return {
        "mapped_pair_rows": 0,
        "mapped_reference_rows": 0,
        **{key: int(val) for key, val in dict(summary).items()},
    }


async def _load_hyperedge_dictionaries(connection, stage, mapper):
    streams = (
        (
            "networks",
            f"SELECT network_seq::integer,network_source_key::text FROM {stage.relation('networks')} ORDER BY network_seq",
        ),
        (
            "locations",
            f"SELECT location_seq::integer,location_resource_id::text,location_id::uuid "
            f"FROM {stage.relation('locations')} ORDER BY location_seq",
        ),
        (
            "network_sets",
            f"SELECT network_set_id::integer,network_seqs::integer[],network_multiplicities::bigint[] "
            f"FROM {stage.relation('network_sets')} ORDER BY network_set_id",
        ),
        (
            "location_sets",
            f"SELECT location_set_id::integer,location_seqs::integer[],location_multiplicities::bigint[] "
            f"FROM {stage.relation('location_sets')} ORDER BY location_set_id",
        ),
    )
    async with optional_build_settings_scope(connection):
        for kind, query in streams:
            await copy_from_query_to_consumer(
                connection,
                query,
                consume=lambda chunk, table_kind=kind: mapper.feed_dictionary_copy_bytes(table_kind, chunk),
            )
    await drain_operation(asyncio.to_thread(mapper.finish_dictionaries), preserve_cancellation=True)


async def _drain_mapper_batches(connection, mapping, mapper):
    while True:
        copy_bytes, mapped_count = await drain_operation(
            asyncio.to_thread(mapper.next_membership_batch_copy_bytes, _MEMBERSHIP_BATCH_ROWS),
            preserve_cancellation=True,
        )
        if not mapped_count:
            return
        copied = await drain_operation(
            connection.copy_to_table(
                mapping.table_names["memberships"],
                schema_name="pg_temp",
                columns=_MEMBER_COLUMNS,
                source=copy_bytes_chunks(copy_bytes),
                format="binary",
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(mapped_count), "mapping_counts")


async def map_hyperedge_rows_native(connection, stage, mapping, bindings, arguments, mapper_cls, load_inputs_fn):
    """Map `v6` role hyperedges into `pg_temp` memberships via Rust `TypedHyperedgeMapper`."""
    mapper = mapper_cls(arguments[-1])
    await load_inputs_fn(connection, mapping, bindings, arguments, mapper)
    if mapper.approved_count() == 0 or (mapper.office_binding_count() == 0 and not mapper.has_duplicate_approved()):
        return await unmatched_hyperedge_totals(connection, stage, mapper)
    await _load_hyperedge_dictionaries(connection, stage, mapper)

    roles_relation = stage.relation("roles")
    total_blocks = await _relation_block_count(connection, roles_relation)
    ranges = (
        [(None, None)]
        if total_blocks <= _ROLE_TID_CHUNK_BLOCKS
        else [
            (start, None if start + _ROLE_TID_CHUNK_BLOCKS >= total_blocks else start + _ROLE_TID_CHUNK_BLOCKS)
            for start in range(0, total_blocks, _ROLE_TID_CHUNK_BLOCKS)
        ]
    )
    select_cols = (
        "provider_id::text,is_affiliation::boolean,resource_id::text,network_set_id::integer,location_set_id::integer"
    )
    for start_block, end_block in ranges:
        if start_block is None:
            tid_filter = ""
        elif end_block is None:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid"
        else:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid AND ctid<'({end_block},0)'::tid"
        mapper.reset_chunk()
        await copy_from_query_to_consumer(
            connection, f"SELECT {select_cols} FROM {roles_relation}{tid_filter}", consume=mapper.feed_roles_copy_bytes
        )
        mapper.finish_roles_chunk()
        await _drain_mapper_batches(connection, mapping, mapper)
    return dict(mapper.totals())


def is_frozen_typed_capture_stage(stage) -> bool:
    """Return True when stage reads from a named non-temporary frozen capture schema."""
    from process.network_fhir_typed_capture import TypedGraphRead

    if not isinstance(stage, TypedGraphRead):
        return False
    schema_name = getattr(stage.stage, "schema_name", "")
    return isinstance(schema_name, str) and bool(schema_name) and not schema_name.startswith("pg_temp")


async def stream_hyperedge_factored_inputs(connection, stage, mapper) -> None:
    """Stream frozen dictionaries and roles into a prepared TypedHyperedgeMapper."""
    await _load_hyperedge_dictionaries(connection, stage, mapper)

    roles_relation = stage.relation("roles")
    total_blocks = await _relation_block_count(connection, roles_relation)
    ranges = (
        [(None, None)]
        if total_blocks <= _ROLE_TID_CHUNK_BLOCKS
        else [
            (start, None if start + _ROLE_TID_CHUNK_BLOCKS >= total_blocks else start + _ROLE_TID_CHUNK_BLOCKS)
            for start in range(0, total_blocks, _ROLE_TID_CHUNK_BLOCKS)
        ]
    )
    use_compact = is_frozen_typed_capture_stage(stage) and hasattr(mapper, "feed_roles_factored_compact_copy_bytes")
    if use_compact:
        select_cols = "provider_id::text,network_set_id::integer,location_set_id::integer"
        consume_roles = mapper.feed_roles_factored_compact_copy_bytes
    else:
        select_cols = "provider_id::text,is_affiliation::boolean,resource_id::text,network_set_id::integer,location_set_id::integer"
        consume_roles = mapper.feed_roles_factored_copy_bytes
    for start_block, end_block in ranges:
        if start_block is None:
            tid_filter = ""
        elif end_block is None:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid"
        else:
            tid_filter = f" WHERE ctid>='({start_block},0)'::tid AND ctid<'({end_block},0)'::tid"
        await copy_from_query_to_consumer(
            connection,
            f"SELECT {select_cols} FROM {roles_relation}{tid_filter}",
            consume=consume_roles,
        )
        mapper.finish_roles_factored_chunk()


async def has_streamed_frozen_graph_on_pool(pool, stage, mapper) -> bool:
    """Stream one committed frozen hyperedge graph on a read-only worker, then prepare factored sets off-connection."""
    from process.network_phase_transactions import disable_coordinator_timeouts

    roles_relation = stage.relation("roles")
    async with pool.acquire() as worker_conn, worker_conn.transaction(isolation="repeatable_read", readonly=True):
        await disable_coordinator_timeouts(worker_conn)
        if not await worker_conn.fetchval("SELECT to_regclass($1::text) IS NOT NULL", roles_relation):
            return False
        async with optional_build_settings_scope(worker_conn):
            await stream_hyperedge_factored_inputs(worker_conn, stage, mapper)
    if hasattr(mapper, "prepare_factored_local"):
        await drain_operation(asyncio.to_thread(mapper.prepare_factored_local), preserve_cancellation=True)
    return True


async def _await_chunk_task(chunk_task):
    return await chunk_task


async def _drain_chunk_task(next_chunk_task) -> None:
    """Wait for an in-flight off-loop COPY chunk thread to finish and release mapper borrows."""
    if next_chunk_task is None:
        return
    try:
        await drain_operation(_await_chunk_task(next_chunk_task), preserve_cancellation=True)
    except Exception:
        return


async def finish_factored_hyperedge_mapper(
    connection, mapping, mapper, interner, *, factored_target: tuple[str, str] | None = None
) -> dict:
    """Finalize one populated TypedHyperedgeMapper in deterministic order and COPY into staged memberships."""
    is_prepared = getattr(mapper, "is_factored_locally_prepared", None)
    finalize_fn = mapper.intern_prepared_factored if callable(is_prepared) and is_prepared() else mapper.finish_factored
    office_count = await drain_operation(asyncio.to_thread(finalize_fn, interner), preserve_cancellation=True)
    copied_total = 0
    target_schema, target_table = (
        factored_target
        if factored_target is not None
        else (getattr(mapping, "membership_schema", "pg_temp"), mapping.table_names["memberships"])
    )
    if office_count > 0:
        next_chunk_task = asyncio.create_task(
            asyncio.to_thread(mapper.take_factored_office_copy_chunk, _FACTORED_COPY_CHUNK_BYTES)
        )
        try:
            while True:
                chunk = await drain_operation(_await_chunk_task(next_chunk_task), preserve_cancellation=True)
                next_chunk_task = None
                if chunk is None:
                    break
                next_chunk_task = asyncio.create_task(
                    asyncio.to_thread(mapper.take_factored_office_copy_chunk, _FACTORED_COPY_CHUNK_BYTES)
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
            await _drain_chunk_task(next_chunk_task)
            raise
    require(copied_total == office_count, "mapping_counts")
    return dict(mapper.totals())


async def map_hyperedge_rows_factored_native(
    connection,
    mapping,
    bindings,
    arguments,
    mapper_cls,
    load_inputs_fn,
    interner,
    *,
    factored_target: tuple[str, str] | None = None,
):
    """Map `v6`/`v7` role hyperedges into factored per-office network sets via Rust."""
    stage = mapping.source_stage
    mapper = mapper_cls(arguments[-1])
    await load_inputs_fn(connection, mapping, bindings, arguments, mapper)
    if mapper.approved_count() == 0 or (mapper.office_binding_count() == 0 and not mapper.has_duplicate_approved()):
        return await unmatched_hyperedge_totals(connection, stage, mapper)
    await stream_hyperedge_factored_inputs(connection, stage, mapper)
    return await finish_factored_hyperedge_mapper(
        connection, mapping, mapper, interner, factored_target=factored_target
    )


_PAIR_COUNTERS = (
    "mapped_pair_rows",
    "mapped_reference_rows",
    "unapproved_pair_rows",
    "unapproved_reference_rows",
    "unmatched_office_pair_rows",
    "unmatched_office_reference_rows",
)


def _factor_page_sql(stage, mapping, bindings, arguments, binding_join_fn):
    """Summarize each network set and each approved provider/location set independently."""
    parameter = len(arguments)
    after = f"(${parameter + 1}::text,${parameter + 2}::boolean,${parameter + 3}::text)"
    approved_join = binding_join_fn(bindings, f"${parameter}::text")
    return f"""WITH role_page AS MATERIALIZED (
      SELECT provider_id,is_affiliation,resource_id,network_set_id,location_set_id
      FROM {stage.relation("roles")}
      WHERE (provider_id,is_affiliation,resource_id)>{after}
      ORDER BY provider_id,is_affiliation,resource_id LIMIT {_SQL_ROLE_PAGE_SIZE}
    ), nets AS MATERIALIZED (
      SELECT ns.network_set_id,
        array_agg(p.network_source_key ORDER BY e.seq,b.network_id) FILTER (WHERE b.network_id IS NOT NULL) AS keys,
        array_agg(b.network_id ORDER BY e.seq,b.network_id) FILTER (WHERE b.network_id IS NOT NULL) AS ids,
        count(b.network_id) AS approved,coalesce(sum(e.mult) FILTER (WHERE b.network_id IS NOT NULL),0) AS approved_refs,
        count(*) FILTER (WHERE b.network_id IS NULL) AS unapproved,
        coalesce(sum(e.mult) FILTER (WHERE b.network_id IS NULL),0) AS unapproved_refs
      FROM (SELECT DISTINCT network_set_id FROM role_page) selected
      JOIN {stage.relation("network_sets")} ns USING(network_set_id)
      CROSS JOIN LATERAL unnest(ns.network_seqs,ns.network_multiplicities) e(seq,mult)
      JOIN {stage.relation("networks")} p ON p.network_seq=e.seq {approved_join}
      GROUP BY ns.network_set_id
    ), locs AS MATERIALIZED (
      SELECT ls.location_set_id,cardinality(ls.location_seqs)::bigint AS loc_count,
        (SELECT sum(mult) FROM unnest(ls.location_multiplicities) mult) AS loc_refs
      FROM (SELECT DISTINCT location_set_id FROM role_page) selected
      JOIN {stage.relation("location_sets")} ls USING(location_set_id)
    ), matched AS MATERIALIZED (
      SELECT selected.provider_id,ls.location_set_id,count(*) AS loc_count,sum(e.mult) AS refs,
        array_agg(l.location_resource_id ORDER BY e.seq) AS resource_ids,array_agg(l.location_id ORDER BY e.seq) AS ids
      FROM (SELECT DISTINCT r.provider_id,r.location_set_id FROM role_page r
            JOIN nets USING(network_set_id) WHERE nets.approved>0) selected
      JOIN {stage.relation("location_sets")} ls USING(location_set_id)
      CROSS JOIN LATERAL unnest(ls.location_seqs,ls.location_multiplicities) e(seq,mult)
      JOIN {stage.relation("locations")} l ON l.location_seq=e.seq
      JOIN {mapping.relation("bindings")} o ON o.provider_system='npi' AND o.provider_id=selected.provider_id
        AND o.location_id=l.location_id AND o.location_key IS NOT NULL
      GROUP BY selected.provider_id,ls.location_set_id
    ), roles AS (
      SELECT r.provider_id,r.is_affiliation,r.resource_id,n.keys AS net_keys,n.ids AS net_ids,
        m.resource_ids AS loc_keys,m.ids AS loc_ids,coalesce(m.loc_count,0) AS matched_locs,
        n.approved*coalesce(m.loc_count,0) AS mapped_pair_rows,
        n.approved_refs*coalesce(m.refs,0) AS mapped_reference_rows,
        n.unapproved*l.loc_count AS unapproved_pair_rows,n.unapproved_refs*l.loc_refs AS unapproved_reference_rows,
        n.approved*(l.loc_count-coalesce(m.loc_count,0)) AS unmatched_office_pair_rows,
        n.approved_refs*(l.loc_refs-coalesce(m.refs,0)) AS unmatched_office_reference_rows
      FROM role_page r JOIN nets n USING(network_set_id) JOIN locs l USING(location_set_id)
      LEFT JOIN matched m USING(provider_id,location_set_id)
    )
    SELECT roles.*,sum(mapped_pair_rows) OVER (
      ORDER BY provider_id,is_affiliation,resource_id ROWS UNBOUNDED PRECEDING)::bigint AS mapped_end
    FROM roles"""


def _bounded_membership_insert(factors, target, generation_parameter):
    # A shared ordinal interval also splits one role whose output exceeds a whole write.
    lower = f"${generation_parameter + 4}::bigint"
    upper = f"${generation_parameter + 5}::bigint"
    return f"""WITH factors AS MATERIALIZED ({factors}), ranges AS (
      SELECT r.*,greatest(0::bigint,{lower}-(mapped_end-mapped_pair_rows)) AS first_pair,
        least(mapped_pair_rows,{upper}-(mapped_end-mapped_pair_rows))-1 AS last_pair
      FROM factors r WHERE mapped_pair_rows>0 AND mapped_end>{lower} AND mapped_end-mapped_pair_rows<{upper}
    ), slices AS (
      SELECT ranges.*,(first_pair/nullif(matched_locs,0))::integer+1 AS first_net,
        (last_pair/nullif(matched_locs,0))::integer+1 AS last_net FROM ranges
    )
    INSERT INTO {target}(network_id,provider_system,provider_id,location_id,evidence_id)
      SELECT n.network_id,'npi',r.provider_id,l.location_id,
        encode(sha256(convert_to(jsonb_build_array('fhir-direct-network-office-v3',${generation_parameter}::text,
          CASE WHEN r.is_affiliation THEN 'OrganizationAffiliation' ELSE 'PractitionerRole' END,r.resource_id,
          n.source_key,l.resource_id,CASE WHEN r.is_affiliation THEN 'affiliation_network_participant_location'
          ELSE 'role_network_direct_location' END)::text,'UTF8')),'hex')
      FROM slices r
      CROSS JOIN LATERAL unnest(r.net_keys[r.first_net:r.last_net],r.net_ids[r.first_net:r.last_net])
        WITH ORDINALITY n(source_key,network_id,ordinal)
      CROSS JOIN LATERAL (SELECT
        CASE WHEN n.ordinal=1 THEN (r.first_pair%r.matched_locs)::integer+1 ELSE 1 END AS first_loc,
        CASE WHEN n.ordinal=r.last_net-r.first_net+1 THEN (r.last_pair%r.matched_locs)::integer+1
             ELSE r.matched_locs::integer END AS last_loc) bounds
      CROSS JOIN LATERAL unnest(r.loc_keys[bounds.first_loc:bounds.last_loc],r.loc_ids[bounds.first_loc:bounds.last_loc])
        l(resource_id,location_id)"""


async def map_hyperedge_rows_sql(connection, stage, mapping, bindings, arguments, binding_join_fn):
    """Classify compressed axes, expanding only bounded ranges of actual memberships in the pinned snapshot."""
    factors = _factor_page_sql(stage, mapping, bindings, arguments, binding_join_fn)
    write_members = _bounded_membership_insert(factors, mapping.relation("memberships"), len(arguments))
    sums = ",".join(f"sum({key})::bigint AS {key}" for key in _PAIR_COUNTERS)
    summary_sql = (
        f"WITH factors AS MATERIALIZED ({factors}) "
        "SELECT tail.*,totals.* FROM (SELECT provider_id,is_affiliation,resource_id FROM factors "
        f"ORDER BY provider_id DESC,is_affiliation DESC,resource_id DESC LIMIT 1) tail CROSS JOIN (SELECT {sums} FROM factors) totals"
    )
    totals_by_kind = dict.fromkeys(_PAIR_COUNTERS, 0)
    after = ("", False, "")
    while (summary := await connection.fetchrow(summary_sql, *arguments, *after)) is not None:
        for key in _PAIR_COUNTERS:
            totals_by_kind[key] += summary[key]
        mapped = summary["mapped_pair_rows"]
        for start in range(0, mapped, _MEMBERSHIP_BATCH_ROWS):
            end = min(start + _MEMBERSHIP_BATCH_ROWS, mapped)
            inserted = await connection.execute(write_members, *arguments, *after, start, end)
            require(inserted == f"INSERT 0 {end - start}", "mapping_counts")
        after = (summary["provider_id"], summary["is_affiliation"], summary["resource_id"])
    return totals_by_kind
