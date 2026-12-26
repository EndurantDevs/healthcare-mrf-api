# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare immutable office slices without copying the pinned address heap."""

import hashlib
from dataclasses import dataclass
from uuid import UUID, uuid4

from db.registry_schema import registry_schema
from process import registry_typed_membership_parity
from process.network_address_projection import PinnedAddressSource, _identifier, _lock_candidate
from process.network_compact_layout import CompactAddressRelation, is_independent_network_candidate
from process.network_membership_copy import MembershipCopyTarget

SLICE_CONTRACT_VERSION = 1
SLICE_CONTRACT_VERSION_V2 = 2
OFFICE_BUCKET_COUNT = 64
_BATCH_ROWS = 4096
_METADATA_BATCH_ROWS = 256
_COPY_BYTE_LIMIT = 16 * 1024 * 1024
_DIGEST_DOMAIN = b"network-office-slice-v1\0"


class NetworkMembershipSliceError(ValueError):
    """Compact preparation failed without publishing a generation."""


@dataclass(frozen=True)
class PinnedMembershipSlices:
    candidate_id: str
    schema_name: str
    slice_contract_version: int = SLICE_CONTRACT_VERSION

    def __post_init__(self):
        _identifier(self.schema_name)
        try:
            candidate_id = UUID(self.candidate_id) if type(self.candidate_id) is str else None
        except ValueError:
            candidate_id = None
        if (
            candidate_id is None
            or candidate_id.int == 0
            or str(candidate_id) != self.candidate_id
            or self.schema_name != "network_candidate_" + candidate_id.hex
            or type(self.slice_contract_version) is not int
            or self.slice_contract_version != SLICE_CONTRACT_VERSION
        ):
            raise NetworkMembershipSliceError("Pinned slice identity or contract is invalid")


@dataclass(frozen=True)
class AffectedMembershipBuckets:
    schema_name: str
    table_name: str

    def __post_init__(self):
        _identifier(self.schema_name)
        _identifier(self.table_name)


@dataclass(frozen=True)
class NetworkMembershipSliceReceipt:
    candidate_id: str
    source_generation: str
    slice_contract_version: int
    membership_rows: int
    distinct_memberships: int
    matched_locations: int
    total_slices: int
    reused_slices: int
    changed_slices: int
    removed_slices: int
    copied_edge_rows: int
    ref_map: CompactAddressRelation
    edge_heap: CompactAddressRelation


async def _pin_previous(connection, previous, copy_target):
    if previous is None:
        return None
    if type(previous) is not PinnedMembershipSlices or previous.candidate_id == copy_target.candidate_id:
        raise NetworkMembershipSliceError("Prior slices must identify a different immutable candidate")
    table = _identifier(previous.schema_name) + ".network_slice_ref"
    invalid = await connection.fetchval(f"""SELECT EXISTS(
        SELECT 1 FROM {table} WHERE network_id IS NULL OR network_id NOT BETWEEN 1 AND 2147483647
            OR office_bucket IS NULL OR office_bucket NOT BETWEEN 0 AND 63
            OR artifact_candidate_id IS NULL OR artifact_candidate_id='00000000-0000-0000-0000-000000000000'
            OR slice_id IS NULL OR slice_id='00000000-0000-0000-0000-000000000000'
            OR row_count IS NULL OR row_count<=0 OR content_sha256 IS NULL OR content_sha256!~'^[0-9a-f]{{64}}$'
        UNION ALL SELECT 1 FROM {table} GROUP BY network_id,office_bucket HAVING count(*)<>1)
    """)
    if invalid:
        raise NetworkMembershipSliceError("Pinned slice references are invalid")
    return table


async def _pin_affected(connection, affected, copy_target, previous):
    if affected is None:
        return None
    if (
        type(affected) is not AffectedMembershipBuckets
        or affected.schema_name != copy_target.schema_name
        or previous is None
    ):
        raise NetworkMembershipSliceError("Affected buckets require an owned relation and a prior generation")
    table = _identifier(affected.schema_name) + "." + _identifier(affected.table_name)
    if await connection.fetchval(f"""SELECT EXISTS(
        SELECT 1 FROM {table} WHERE network_id IS NULL OR network_id NOT BETWEEN 1 AND 2147483647
            OR office_bucket IS NULL OR office_bucket NOT BETWEEN 0 AND 63
        UNION ALL SELECT 1 FROM {table} GROUP BY network_id,office_bucket HAVING count(*)<>1)
    """):
        raise NetworkMembershipSliceError("Affected bucket keys are invalid")
    return table


async def _matched_facts(
    connection, candidate_schema, address_table, work_table, candidate, affected_table, office_relation=None
):
    indexed_address = await connection.fetchval(
        """SELECT EXISTS(
        SELECT 1 FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
        WHERE i.indrelid=to_regclass($1) AND i.indisprimary AND i.indisvalid AND i.indisready
            AND i.indnkeyatts=1 AND a.attname='location_key' AND a.attnotnull)
    """,
        address_table,
    )
    if not indexed_address:
        raise NetworkMembershipSliceError("Pinned addresses require the native location primary key")
    if registry_typed_membership_parity.is_typed_candidate(candidate):
        from process.network_typed_slice_native import matched_facts

        return await matched_facts(
            connection, candidate_schema, office_relation or address_table, work_table, candidate, affected_table
        )
    affected_filter = (
        ""
        if affected_table is None
        else (
            f"WHERE EXISTS(SELECT 1 FROM {affected_table} changed WHERE changed.network_id=m.network_id "
            "AND changed.office_bucket=(get_byte(sha256(convert_to(b.location_key,'UTF8')),0)&63))"
        )
    )
    await connection.execute(f"""CREATE TEMP TABLE {work_table} ON COMMIT DROP AS
        SELECT m.network_id,a.location_key,
            (get_byte(sha256(convert_to(a.location_key,'UTF8')),0)&63)::integer AS office_bucket,
            count(*)::bigint AS membership_rows
        FROM {candidate_schema}.network_membership m
        LEFT JOIN {candidate_schema}.provider_location_binding b
          ON b.provider_system=m.provider_system AND b.provider_id=m.provider_id AND b.location_id=m.location_id
        LEFT JOIN LATERAL (
            SELECT a.location_key FROM {office_relation or address_table} a WHERE a.location_key=b.location_key
                AND a.entity_type=b.entity_type AND a.entity_id=b.entity_id LIMIT 1
        ) a ON TRUE {affected_filter}
        GROUP BY m.network_id,a.location_key
    """)
    accounting = await connection.fetchrow(f"""SELECT COALESCE(sum(membership_rows),0)::bigint AS membership_rows,
        COALESCE(sum(membership_rows) FILTER (WHERE network_id IS NULL OR network_id NOT BETWEEN 1 AND 2147483647
            OR location_key IS NULL OR length(location_key) NOT BETWEEN 1 AND 64),0)::bigint AS invalid_memberships,
        count(*) AS distinct_memberships,count(DISTINCT location_key) AS matched_locations FROM {work_table}
    """)
    if accounting["invalid_memberships"]:
        raise NetworkMembershipSliceError("Selected memberships lack an exact provider/site/address binding")
    if candidate["accepted_rows"] != candidate["expected_rows"] or (
        affected_table is None and accounting["membership_rows"] != candidate["accepted_rows"]
    ):
        raise NetworkMembershipSliceError("Candidate membership accounting is incomplete")
    await connection.execute(f'CREATE UNIQUE INDEX ON {work_table}(network_id,office_bucket,location_key COLLATE "C")')
    await connection.execute(f"ANALYZE {work_table}")
    return accounting


async def _create_slice_relations(connection, candidate_schema, *, typed=False, independent=False):
    if independent:
        await connection.execute(f"""CREATE TABLE {candidate_schema}.network_slice_ref(
            network_id integer NOT NULL CHECK(network_id>0),
            office_bucket integer NOT NULL CHECK(office_bucket BETWEEN 0 AND 63),
            artifact_candidate_id uuid NOT NULL CHECK(artifact_candidate_id<>'00000000-0000-0000-0000-000000000000'),
            slice_id uuid NOT NULL CHECK(slice_id<>'00000000-0000-0000-0000-000000000000'),
            row_count bigint NOT NULL CHECK(row_count>0),
            content_sha256 varchar(64) NOT NULL CHECK(content_sha256~'^[0-9a-f]{{64}}$'),
            office_ids integer[] NOT NULL CHECK(cardinality(office_ids)=row_count AND array_position(office_ids,NULL) IS NULL))
            WITH (autovacuum_enabled = false)
        """)
        await connection.execute(f"""CREATE TABLE {candidate_schema}.network_office_dict(
            office_id integer NOT NULL CHECK(office_id>0),
            location_key varchar(64) NOT NULL CHECK(length(location_key)>0),
            network_ids integer[] NOT NULL CHECK(cardinality(network_ids)>0 AND array_position(network_ids,NULL) IS NULL))
            WITH (autovacuum_enabled = false)
        """)
        return
    await connection.execute(f"""CREATE TABLE {candidate_schema}.network_slice_ref(
        network_id integer NOT NULL CHECK(network_id>0),
        office_bucket integer NOT NULL CHECK(office_bucket BETWEEN 0 AND 63),
        artifact_candidate_id uuid NOT NULL CHECK(artifact_candidate_id<>'00000000-0000-0000-0000-000000000000'),
        slice_id uuid NOT NULL CHECK(slice_id<>'00000000-0000-0000-0000-000000000000'),
        row_count bigint NOT NULL CHECK(row_count>0),
        content_sha256 varchar(64) NOT NULL CHECK(content_sha256~'^[0-9a-f]{{64}}$'),
        PRIMARY KEY(network_id,office_bucket)) WITH (autovacuum_enabled = false)
    """)
    await connection.execute(f"""CREATE TABLE {candidate_schema}.network_office_edge(
        slice_id uuid NOT NULL CHECK(slice_id<>'00000000-0000-0000-0000-000000000000'),
        location_key varchar(64) NOT NULL CHECK(length(location_key)>0),
        PRIMARY KEY(slice_id,location_key)) WITH (autovacuum_enabled = false)
    """)
    await connection.execute(
        f"CREATE INDEX network_office_edge_location_idx ON {candidate_schema}.network_office_edge(location_key,slice_id)"
    )
    if typed:
        await connection.execute(
            f'CREATE INDEX network_office_edge_c_order_idx ON {candidate_schema}.network_office_edge(slice_id,location_key COLLATE "C")'
        )
        await connection.execute(
            f"CREATE INDEX network_slice_ref_slice_lookup_idx ON {candidate_schema}.network_slice_ref(slice_id,artifact_candidate_id) INCLUDE(network_id)"
        )


async def _copy_ref_page(connection, copy_target, page, previous_table):
    prior_by_key = {}
    if previous_table:
        prior_by_key = {
            (entry["network_id"], entry["office_bucket"]): entry
            for entry in await connection.fetch(
                f"SELECT p.* FROM {previous_table} p JOIN unnest($1::integer[],$2::integer[]) changed(network_id,office_bucket) "
                "USING(network_id,office_bucket)",
                [row[0] for row in page],
                [row[1] for row in page],
            )
        }
    records, reused = [], 0
    for network_id, bucket, row_count, digest in page:
        prior = prior_by_key.get((network_id, bucket))
        can_reuse = prior is not None and prior["row_count"] == row_count and prior["content_sha256"] == digest
        artifact = prior["artifact_candidate_id"] if can_reuse else UUID(copy_target.candidate_id)
        slice_id = prior["slice_id"] if can_reuse else uuid4()
        records.append((network_id, bucket, artifact, slice_id, row_count, digest))
        reused += int(can_reuse)
    await connection.copy_records_to_table("network_slice_ref", schema_name=copy_target.schema_name, records=records)
    return reused


async def _prepare_refs(connection, copy_target, work_table, previous_table):
    current_key, digest, row_count = None, None, 0
    page, total_slices, reused_slices = [], 0, 0
    query = f"""SELECT network_id,office_bucket,
        int4send(octet_length(convert_to(location_key,'UTF8')))||convert_to(location_key,'UTF8') AS frame
        FROM {work_table} ORDER BY network_id,office_bucket,location_key COLLATE "C"
    """
    async for entry in connection.cursor(query, prefetch=_BATCH_ROWS):
        key = (entry["network_id"], entry["office_bucket"])
        if key != current_key:
            if current_key is not None:
                page.append((*current_key, row_count, digest.hexdigest()))
            if len(page) == _METADATA_BATCH_ROWS:
                reused_slices += await _copy_ref_page(connection, copy_target, page, previous_table)
                total_slices += len(page)
                page.clear()
            current_key, digest, row_count = key, hashlib.sha256(_DIGEST_DOMAIN), 0
        digest.update(entry["frame"])
        row_count += 1
    if current_key is not None:
        page.append((*current_key, row_count, digest.hexdigest()))
    if page:
        reused_slices += await _copy_ref_page(connection, copy_target, page, previous_table)
        total_slices += len(page)
    return total_slices, reused_slices


async def _prepared_slice_refs(connection, copy_target, work_table, previous_table, is_typed):
    """Dispatch only the validated typed protocol to native slice digest aggregation."""
    if is_typed:
        from process.network_typed_slice_native import prepare_refs

        return await prepare_refs(connection, copy_target, work_table, previous_table)
    return await _prepare_refs(connection, copy_target, work_table, previous_table)


async def _copy_independent_edges(connection, schema, ref_table, work_table, candidate_id):
    """Copy every changed edge for an independent candidate without parallel Gather IPC ahead of INSERT."""
    from process.network_phase_transactions import build_settings_scope

    async with build_settings_scope(connection, extra_settings=(("max_parallel_workers_per_gather", "0"),)):
        status = await connection.execute(
            f"INSERT INTO {schema}.network_office_edge (slice_id,location_key) "
            f"SELECT r.slice_id,f.location_key FROM {ref_table} r "
            f"JOIN {work_table} f ON (f.network_id,f.office_bucket)=(r.network_id,r.office_bucket) "
            "WHERE r.artifact_candidate_id=$1",
            UUID(candidate_id),
        )
    return int(status.removeprefix("INSERT 0 "))


async def _copy_changed_edges(connection, copy_target, work_table, *, independent=False):
    from process.network_bootstrap_sources import NetworkBootstrapSourceError, _copy_native_batch

    schema = _identifier(copy_target.schema_name)
    ref_table = schema + ".network_slice_ref"
    await connection.execute(f"ANALYZE {ref_table}")
    if independent:
        return await _copy_independent_edges(connection, schema, ref_table, work_table, copy_target.candidate_id)
    if not await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {ref_table} WHERE artifact_candidate_id=$1)", UUID(copy_target.candidate_id)
    ):
        return 0
    from process.network_typed_slice_native import ensure_work_index

    await ensure_work_index(connection, work_table)
    last_network, last_bucket, last_key = 0, -1, ""
    copied_rows = 0
    while True:
        work_page = f"""SELECT network_id,office_bucket,location_key FROM {work_table}
            WHERE (network_id,office_bucket,location_key COLLATE "C")>($2,$3,$4 COLLATE "C")
            ORDER BY network_id,office_bucket,location_key COLLATE "C" LIMIT {_BATCH_ROWS}"""
        changed_page = f"""SELECT f.network_id,f.office_bucket,f.location_key,r.slice_id FROM page f
            JOIN {ref_table} r USING(network_id,office_bucket) WHERE r.artifact_candidate_id=$1"""
        arguments = (UUID(copy_target.candidate_id), last_network, last_bucket, last_key)
        bounds = await connection.fetchrow(
            f"WITH page AS MATERIALIZED ({work_page}) SELECT "
            f"(SELECT count(*) FROM ({changed_page}) changed) AS row_count,* FROM page "
            'ORDER BY network_id DESC,office_bucket DESC,location_key COLLATE "C" DESC LIMIT 1',
            *arguments,
        )
        if bounds is None:
            return copied_rows
        if bounds["row_count"]:
            try:
                await _copy_native_batch(
                    connection,
                    f"WITH page AS MATERIALIZED ({work_page}) SELECT slice_id,location_key "
                    f"FROM ({changed_page}) changed "
                    'ORDER BY network_id,office_bucket,location_key COLLATE "C"',
                    arguments,
                    copy_target.schema_name,
                    "network_office_edge",
                    bounds["row_count"],
                    byte_limit=_COPY_BYTE_LIMIT,
                )
            except NetworkBootstrapSourceError as error:
                raise NetworkMembershipSliceError(str(error)) from error
        copied_rows += bounds["row_count"]
        last_network, last_bucket, last_key = bounds["network_id"], bounds["office_bucket"], bounds["location_key"]


async def _office_relation(connection, copy_target, address_source, office_sources):
    if office_sources is None:
        return _identifier(address_source.schema_name) + "." + _identifier(address_source.table_name), None
    from process.network_compact_offices import (
        CompactOfficeSources,
        compact_base_relation_sql,
        pin_compact_office_sources,
    )

    if type(office_sources) is not CompactOfficeSources or office_sources.base != address_source:
        raise NetworkMembershipSliceError("Compact office source differs from the pinned addresses")
    relation = await pin_compact_office_sources(connection, copy_target, office_sources)
    return compact_base_relation_sql(office_sources), relation


async def _finish_slice_relations(
    connection, copy_target, work_table, *, typed=False, independent=False, has_external_writes=False
):
    """Index and analyze only the completed candidate before recording its relations."""
    from process.network_geo_search_parallel import GeoIndexJob, parallel_index_job_count
    from process.network_phase_transactions import build_settings_scope, commit_phase_delta

    schema = _identifier(copy_target.schema_name)
    if independent:
        dict_table = f"{schema}.network_office_dict"
        ref_table = f"{schema}.network_slice_ref"
        index_settings = (("maintenance_work_mem", "2GB"), ("max_parallel_maintenance_workers", "4"))
        dict_jobs = (
            GeoIndexJob(
                name="network_office_dict_pkey",
                statement=(
                    f"CREATE UNIQUE INDEX network_office_dict_pkey ON {dict_table} (office_id) WITH (fillfactor = 100)"
                ),
                extra_settings=index_settings,
            ),
            GeoIndexJob(
                name="network_office_dict_location_idx",
                statement=(
                    f"CREATE UNIQUE INDEX network_office_dict_location_idx "
                    f"ON {dict_table} (location_key) WITH (fillfactor = 100)"
                ),
                extra_settings=index_settings,
            ),
            GeoIndexJob(
                name="network_slice_ref_pkey",
                statement=(
                    f"CREATE UNIQUE INDEX network_slice_ref_pkey "
                    f"ON {ref_table} (network_id,office_bucket) WITH (fillfactor = 100)"
                ),
                extra_settings=index_settings,
            ),
        )
        if not await parallel_index_job_count(connection, dict_jobs, max_workers=3):
            if has_external_writes and not await commit_phase_delta(connection):
                raise NetworkMembershipSliceError("Coordinator snapshot refresh failed after parallel v2 slice COPY")
            async with build_settings_scope(connection, extra_settings=(("max_parallel_maintenance_workers", "4"),)):
                for job in dict_jobs:
                    await connection.execute(job.statement)
        await connection.execute(f"ALTER TABLE {dict_table} ADD PRIMARY KEY USING INDEX network_office_dict_pkey")
        await connection.execute(f"ALTER TABLE {ref_table} ADD PRIMARY KEY USING INDEX network_slice_ref_pkey")
        async with build_settings_scope(connection):
            await connection.execute(f"ANALYZE {ref_table}")
            await connection.execute(f"ANALYZE {dict_table}")
    else:
        extra = (("max_parallel_maintenance_workers", "4"),) if not typed else ()
        async with build_settings_scope(connection, extra_settings=extra):
            if not typed:
                await connection.execute(
                    f"CREATE INDEX IF NOT EXISTS network_slice_ref_slice_lookup_idx ON {schema}.network_slice_ref "
                    "(slice_id,artifact_candidate_id) INCLUDE(network_id)"
                )
            await connection.execute(f"ANALYZE {schema}.network_slice_ref")
            await connection.execute(f"ANALYZE {schema}.network_office_edge")
    if work_table is not None:
        await connection.execute(f"DROP TABLE {work_table}")


async def _slice_facts(connection, candidate, relations, affected, office_sources, prepared_work):
    """Reuse complete prepared facts, reading no addresses; otherwise build the selected work."""
    from process.network_factored_membership import (
        is_factored_membership_candidate,
        prepare_factored_accounting_work,
    )

    schema, copy_target, address_source = relations
    is_typed = registry_typed_membership_parity.is_typed_candidate(candidate)
    if is_factored_membership_candidate(candidate):
        from process.network_typed_slice_native import require_complete_facts

        if affected is not None:
            raise NetworkMembershipSliceError("Factored office slices require all facts in the candidate")
        if prepared_work is not None:
            prepared_slices, accounting = prepared_work
        else:
            if office_sources is None:
                from process.network_compact_offices import CompactOfficeSources

                office_sources = CompactOfficeSources(address_source)
            await _office_relation(connection, copy_target, address_source, office_sources)
            prepared_slices, accounting = await prepare_factored_accounting_work(
                connection, schema, office_sources, for_preparation=False
            )
        require_complete_facts(accounting, candidate, None)
        return prepared_slices, accounting, is_typed
    if prepared_work is not None:
        from process.network_typed_slice_native import require_complete_facts

        if not is_typed or affected is not None:
            raise NetworkMembershipSliceError("Prepared accounting requires a complete typed candidate")
        work_table, accounting = prepared_work
        require_complete_facts(accounting, candidate, None)
    else:
        address_table, office_relation = await _office_relation(connection, copy_target, address_source, office_sources)
        work_table = _identifier("network_slice_work_" + uuid4().hex)
        if is_typed:
            from process.network_typed_membership_accounting import PREPARED_WORK

            # Typed facts build in parallel as an unlogged candidate table; a failed build's leftover is replaced.
            work_table = schema + "." + _identifier(PREPARED_WORK)
        if is_typed and office_sources is not None:
            from process.network_compact_offices import compact_bound_office_sql

            office_relation = compact_bound_office_sql(office_sources)
        accounting = await _matched_facts(
            connection, schema, address_table, work_table, candidate, affected, office_relation
        )
    return work_table, accounting, is_typed


async def _carry_slice_refs(connection, schema, previous_table, affected_table):
    if affected_table is None:
        return 0
    await connection.execute(f"""INSERT INTO {schema}.network_slice_ref SELECT p.* FROM {previous_table} p
        WHERE NOT EXISTS(SELECT 1 FROM {affected_table} changed
            WHERE changed.network_id=p.network_id AND changed.office_bucket=p.office_bucket)""")
    return await connection.fetchval(f"SELECT count(*) FROM {schema}.network_slice_ref")


async def _populate_slice_storage(
    connection, copy_target, work_table, previous_table, *, affected_table, is_typed, is_independent
):
    schema = _identifier(copy_target.schema_name)
    await _create_slice_relations(connection, schema, typed=is_typed, independent=is_independent)
    if is_independent:
        from process.network_factored_membership import PreparedFactoredSlices, prepare_v2_slices_factored

        if isinstance(work_table, PreparedFactoredSlices):
            total_slices, copied_rows = await prepare_v2_slices_factored(connection, copy_target, work_table)
            return 0, total_slices, 0, copied_rows
        from process.network_typed_slice_native import prepare_v2_slices

        total_slices, copied_rows = await prepare_v2_slices(connection, copy_target, work_table)
        return 0, total_slices, 0, copied_rows
    carried_slices = await _carry_slice_refs(connection, schema, previous_table, affected_table)
    total_slices, reused_slices = await _prepared_slice_refs(
        connection, copy_target, work_table, previous_table, is_typed
    )
    copied_rows = await _copy_changed_edges(connection, copy_target, work_table, independent=False)
    return carried_slices, total_slices, reused_slices, copied_rows


async def _slice_accounting_summary(connection, schema, copy_target, previous_table, copied_rows):
    counts = await connection.fetchrow(
        "SELECT COALESCE(sum(row_count) FILTER(WHERE artifact_candidate_id=$1),0)::bigint AS changed_rows,"
        f"COALESCE(sum(row_count),0)::bigint AS distinct_memberships FROM {schema}.network_slice_ref",
        UUID(copy_target.candidate_id),
    )
    if copied_rows != counts["changed_rows"]:
        raise NetworkMembershipSliceError("Changed edge COPY accounting differs")
    removed_slices = (
        0
        if previous_table is None
        else await connection.fetchval(f"""SELECT count(*) FROM {previous_table} p
        WHERE NOT EXISTS(SELECT 1 FROM {schema}.network_slice_ref r
            WHERE r.network_id=p.network_id AND r.office_bucket=p.office_bucket)""")
    )
    return counts["distinct_memberships"], removed_slices


async def _lock_slice_inputs(connection, schema, candidate):
    from process.network_factored_membership import (
        FACTORED_MEMBERSHIP_TABLE,
        FACTORED_SET_DICT_TABLE,
        is_factored_membership_candidate,
    )

    if is_factored_membership_candidate(candidate):
        await connection.execute(
            f"LOCK TABLE {schema}.{FACTORED_MEMBERSHIP_TABLE},{schema}.{FACTORED_SET_DICT_TABLE},"
            f"{schema}.provider_location_binding IN SHARE MODE"
        )
        return
    await connection.execute(f"LOCK TABLE {schema}.network_membership,{schema}.provider_location_binding IN SHARE MODE")


@dataclass(frozen=True, slots=True)
class _SliceBuildCounts:
    carried_slices: int
    total_slices: int
    reused_slices: int
    copied_rows: int
    distinct_memberships: int
    removed_slices: int
    has_external_writes: bool


async def _populate_and_verify_slices(
    connection, copy_target, work_table, accounting, previous_table, *, affected_table, is_typed, is_independent
) -> _SliceBuildCounts:
    from process.network_factored_membership import PreparedFactoredSlices
    from process.network_factored_slice_parallel import prepare_v2_slices_factored_parallel

    schema = _identifier(copy_target.schema_name)
    if isinstance(work_table, PreparedFactoredSlices) and work_table.is_precreated_parallel_v2:
        if not is_independent or previous_table is not None or affected_table is not None:
            raise NetworkMembershipSliceError("Pre-created parallel v2 tables require independent factored facts")
        total_slices, copied_rows, distinct_memberships = await prepare_v2_slices_factored_parallel(
            connection,
            copy_target,
            work_table,
            expected_offices=int(accounting["matched_locations"]),
            expected_edges=int(accounting["distinct_memberships"]),
        )
        return _SliceBuildCounts(0, total_slices, 0, copied_rows, distinct_memberships, 0, True)
    carried_slices, total_slices, reused_slices, copied_rows = await _populate_slice_storage(
        connection,
        copy_target,
        work_table,
        previous_table,
        affected_table=affected_table,
        is_typed=is_typed,
        is_independent=is_independent,
    )
    distinct_memberships, removed_slices = await _slice_accounting_summary(
        connection, schema, copy_target, previous_table, copied_rows
    )
    return _SliceBuildCounts(
        carried_slices, total_slices, reused_slices, copied_rows, distinct_memberships, removed_slices, False
    )


async def _prepare_slices(
    connection, copy_target, address_source, previous, affected, control_schema, office_sources, prepared_work=None
):
    """Prepare one complete immutable slice payload and its named accounting."""
    from process.network_factored_membership import PreparedFactoredSlices
    from process.network_phase_transactions import phase_savepoint

    schema = _identifier(copy_target.schema_name)
    async with phase_savepoint(connection):
        candidate = await _lock_candidate(connection, copy_target, address_source, control_schema)
        is_independent = is_independent_network_candidate(candidate)
        if is_independent and (previous is not None or affected is not None):
            raise NetworkMembershipSliceError("Independent office slices require all facts in the candidate")
        await _lock_slice_inputs(connection, schema, candidate)
        previous_table = await _pin_previous(connection, previous, copy_target)
        affected_table = await _pin_affected(connection, affected, copy_target, previous)
        work_table, accounting, is_typed = await _slice_facts(
            connection, candidate, (schema, copy_target, address_source), affected_table, office_sources, prepared_work
        )
        counts = await _populate_and_verify_slices(
            connection,
            copy_target,
            work_table,
            accounting,
            previous_table,
            affected_table=affected_table,
            is_typed=is_typed,
            is_independent=is_independent,
        )
        drop_work = None if isinstance(work_table, PreparedFactoredSlices) else work_table
        await _finish_slice_relations(
            connection,
            copy_target,
            drop_work,
            typed=is_typed,
            independent=is_independent,
            has_external_writes=counts.has_external_writes,
        )
    contract_version = SLICE_CONTRACT_VERSION_V2 if is_independent else SLICE_CONTRACT_VERSION
    edge_table = "network_office_dict" if is_independent else "network_office_edge"
    return NetworkMembershipSliceReceipt(
        copy_target.candidate_id,
        address_source.generation_id,
        contract_version,
        candidate["accepted_rows"],
        counts.distinct_memberships,
        accounting["matched_locations"],
        counts.total_slices + counts.carried_slices,
        counts.reused_slices + counts.carried_slices,
        counts.total_slices - counts.reused_slices,
        counts.removed_slices,
        counts.copied_rows,
        CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
        CompactAddressRelation(copy_target.schema_name, edge_table),
    )


async def prepare_network_membership_slices(
    connection, copy_target, source, *, previous=None, affected_buckets=None, control_schema=None, office_sources=None
):
    """Prepare compact relations in the candidate using validated named inputs.

    Bucket version 1 uses the first SHA256 UTF-8 location-key byte masked with 63.
    Content version 1 hashes a domain and C-ordered, int32-length-framed UTF-8 keys.
    Affected buckets require complete change coverage and validated untouched facts.
    Matched locations count examined facts for selective preparation.
    """
    if type(copy_target) is not MembershipCopyTarget or type(source) is not PinnedAddressSource:
        raise NetworkMembershipSliceError("Trusted candidate and pinned address source are required")
    if not connection.is_in_transaction():
        raise NetworkMembershipSliceError("Slice preparation requires a caller-owned transaction")
    if source.schema_name == copy_target.schema_name:
        raise NetworkMembershipSliceError("Pinned addresses must be outside the slice candidate")
    return await _prepare_slices(
        connection, copy_target, source, previous, affected_buckets, control_schema or registry_schema(), office_sources
    )
