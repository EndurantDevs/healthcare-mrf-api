# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Stage 4 factored role hyperedge production, independent replay, and delta checks."""

import asyncio
from collections import Counter

import asyncpg

from process.network_address_projection import _identifier
from process.network_fhir_typed_contract import (
    ADDRESS_FIELDS,
    HYPEREDGE_KINDS,
    LOCATION_COLUMNS,
    LOCATION_SET_COLUMNS,
    NETWORK_COLUMNS,
    NETWORK_SET_COLUMNS,
    ORGANIZATION_COLUMNS,
    PERIOD_BOUND_COLUMNS,
    PROVIDER_ONLY_ROLE_COLUMNS,
    ROLE_COLUMNS,
    require,
)
from process.network_fhir_typed_office_lookup import copy_bytes_chunks, copy_from_query_to_consumer
from process.network_fhir_typed_sql import (
    LOCATION_STREAM_SQL,
    NETWORK_STREAM_SQL,
    PAIR_BULK_ROLE_PAGE_SIZE,
    PAIR_ROLE_PAGE_SIZE,
    ROLE_STREAM_SQL,
    SUBJECT_STREAM_SQL,
    _producer_role_cte_sql,
    reference_sql,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

NETWORK_UNINDEXED_DDL = (
    "network_seq integer NOT NULL CHECK(network_seq>=0),"
    'network_source_key text COLLATE "C" NOT NULL CHECK(length(network_source_key)>0)'
)
NETWORK_DDL = NETWORK_UNINDEXED_DDL + ",\nPRIMARY KEY(network_seq),\nUNIQUE(network_source_key)"

LOCATION_UNINDEXED_DDL = (
    "location_seq integer NOT NULL CHECK(location_seq>=0),"
    'location_resource_id text COLLATE "C" NOT NULL CHECK(length(location_resource_id)>0),'
    "location_id uuid NOT NULL,address_key uuid NOT NULL,"
    "canonical_identity text NOT NULL CHECK(canonical_identity LIKE '%|street')"
)
LOCATION_DDL = LOCATION_UNINDEXED_DDL + ",\nPRIMARY KEY(location_seq),\nUNIQUE(location_resource_id)"

NETWORK_SET_UNINDEXED_DDL = (
    "network_set_id integer NOT NULL CHECK(network_set_id>=0),"
    "network_seqs integer[] NOT NULL,network_multiplicities bigint[] NOT NULL,"
    "CHECK(cardinality(network_seqs)>0 AND cardinality(network_seqs)=cardinality(network_multiplicities))"
)
NETWORK_SET_DDL = NETWORK_SET_UNINDEXED_DDL + ",\nPRIMARY KEY(network_set_id)"

LOCATION_SET_UNINDEXED_DDL = (
    "location_set_id integer NOT NULL CHECK(location_set_id>=0),"
    "location_seqs integer[] NOT NULL,location_multiplicities bigint[] NOT NULL,"
    "CHECK(cardinality(location_seqs)>0 AND cardinality(location_seqs)=cardinality(location_multiplicities))"
)
LOCATION_SET_DDL = LOCATION_SET_UNINDEXED_DDL + ",\nPRIMARY KEY(location_set_id)"

ROLE_UNINDEXED_DDL = (
    'provider_id text COLLATE "C" NOT NULL,is_affiliation boolean NOT NULL,'
    'resource_id text COLLATE "C" NOT NULL,'
    "network_set_id integer NOT NULL CHECK(network_set_id>=0),"
    "location_set_id integer NOT NULL CHECK(location_set_id>=0)"
)
ROLE_DDL = (
    ROLE_UNINDEXED_DDL + ",\nPRIMARY KEY(provider_id,is_affiliation,resource_id),\nUNIQUE(is_affiliation,resource_id)"
)

HYPEREDGE_DDL = {
    "networks": NETWORK_DDL,
    "locations": LOCATION_DDL,
    "network_sets": NETWORK_SET_DDL,
    "location_sets": LOCATION_SET_DDL,
    "roles": ROLE_DDL,
}
HYPEREDGE_UNINDEXED_DDL = {
    "networks": NETWORK_UNINDEXED_DDL,
    "locations": LOCATION_UNINDEXED_DDL,
    "network_sets": NETWORK_SET_UNINDEXED_DDL,
    "location_sets": LOCATION_SET_UNINDEXED_DDL,
    "roles": ROLE_UNINDEXED_DDL,
}
HYPEREDGE_PRIMARY_KEYS = {
    "networks": "network_seq",
    "locations": "location_seq",
    "network_sets": "network_set_id",
    "location_sets": "location_set_id",
    "roles": "provider_id,is_affiliation,resource_id",
}
HYPEREDGE_UNIQUE_CONSTRAINTS = {
    "networks": "network_source_key",
    "locations": "location_resource_id",
    "roles": "is_affiliation,resource_id",
}
HYPEREDGE_COLUMNS = {
    "networks": NETWORK_COLUMNS,
    "locations": LOCATION_COLUMNS,
    "network_sets": NETWORK_SET_COLUMNS,
    "location_sets": LOCATION_SET_COLUMNS,
    "roles": ROLE_COLUMNS,
}
HYPEREDGE_KEYS = {
    "networks": ("network_seq",),
    "locations": ("location_seq",),
    "network_sets": ("network_set_id",),
    "location_sets": ("location_set_id",),
    "roles": ("provider_id", "is_affiliation", "resource_id"),
}

PROVIDER_ONLY_ROLE_UNINDEXED_DDL = (
    'network_source_key text COLLATE "C" NOT NULL CHECK(length(network_source_key)>0),'
    'provider_id text COLLATE "C" NOT NULL,'
    "is_affiliation boolean NOT NULL,"
    'resource_id text COLLATE "C" NOT NULL'
)
PROVIDER_ONLY_ROLE_DDL = (
    PROVIDER_ONLY_ROLE_UNINDEXED_DDL + ",\nPRIMARY KEY(network_source_key,provider_id,is_affiliation,resource_id)"
)
PERIOD_BOUND_UNINDEXED_DDL = (
    'bound_seq integer NOT NULL CHECK(bound_seq>=0),period_start_date text COLLATE "C",'
    'period_end_date text COLLATE "C",'
    "CHECK(period_start_date IS NOT NULL OR period_end_date IS NOT NULL)"
)
PERIOD_BOUND_DDL = PERIOD_BOUND_UNINDEXED_DDL + ",\nPRIMARY KEY(bound_seq)"
ORGANIZATION_UNINDEXED_DDL = (
    'resource_id text COLLATE "C" NOT NULL CHECK(length(resource_id)>0),payload_sha256 text NOT NULL'
)
ORGANIZATION_DDL = ORGANIZATION_UNINDEXED_DDL + ",\nPRIMARY KEY(resource_id)"

V7_EXTRA_DDL = {
    "provider_only_roles": PROVIDER_ONLY_ROLE_DDL,
    "period_bounds": PERIOD_BOUND_DDL,
    "organizations": ORGANIZATION_DDL,
}
V7_EXTRA_UNINDEXED_DDL = {
    "provider_only_roles": PROVIDER_ONLY_ROLE_UNINDEXED_DDL,
    "period_bounds": PERIOD_BOUND_UNINDEXED_DDL,
    "organizations": ORGANIZATION_UNINDEXED_DDL,
}
V7_EXTRA_PRIMARY_KEYS = {
    "provider_only_roles": "network_source_key,provider_id,is_affiliation,resource_id",
    "period_bounds": "bound_seq",
    "organizations": "resource_id",
}
V7_EXTRA_COLUMNS = {
    "provider_only_roles": PROVIDER_ONLY_ROLE_COLUMNS,
    "period_bounds": PERIOD_BOUND_COLUMNS,
    "organizations": ORGANIZATION_COLUMNS,
}
V7_EXTRA_KEYS = {
    "provider_only_roles": ("network_source_key", "provider_id", "is_affiliation", "resource_id"),
    "period_bounds": ("bound_seq",),
    "organizations": ("resource_id",),
}

_COPY_BATCH_ROWS = 250_000


def _bind_relations(sql_template, relation_by_kind):
    for kind, relation in relation_by_kind.items():
        placeholder = "{" + kind + "}"
        if placeholder in sql_template:
            sql_template = sql_template.replace(placeholder, relation)
    return sql_template


def _native_hyperedge_producer_cls():
    try:
        import ptg2_address_canon as native
    except ImportError:
        return None
    return getattr(native, "TypedHyperedgeProducer", None)


async def _has_hyperedge_inputs(connection, stage, producer, *, plan_tiers):
    relation_by_kind = {"cells": stage.relation("cells"), "addresses": stage.relation("addresses")}
    await copy_from_query_to_consumer(
        connection, _bind_relations(SUBJECT_STREAM_SQL, relation_by_kind), consume=producer.feed_subjects_copy_bytes
    )
    if producer.finish_subjects() == 0:
        return False
    await copy_from_query_to_consumer(
        connection, _bind_relations(NETWORK_STREAM_SQL, relation_by_kind), consume=producer.feed_networks_copy_bytes
    )
    if producer.finish_networks() == 0 and not plan_tiers:
        return False
    await copy_from_query_to_consumer(
        connection, _bind_relations(LOCATION_STREAM_SQL, relation_by_kind), consume=producer.feed_locations_copy_bytes
    )
    return producer.finish_locations() > 0


async def _copy_hyperedge_table(connection, stage, producer, kind):
    columns = HYPEREDGE_COLUMNS[kind]
    while True:
        copy_bytes, row_count = await drain_operation(
            asyncio.to_thread(producer.next_table_batch_copy_bytes, kind, _COPY_BATCH_ROWS),
            preserve_cancellation=True,
        )
        if not row_count:
            return
        copied = await drain_operation(
            connection.copy_to_table(
                stage.names[kind],
                schema_name=stage.schema_name,
                columns=columns,
                source=copy_bytes_chunks(copy_bytes),
                format="binary",
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(row_count), "hyperedge_copy_count")


async def _produce_hyperedges_native(connection, stage, origin, as_of, *, plan_tiers, producer_cls):
    producer = producer_cls(origin.source_uri.rstrip("/"), plan_tiers)
    if not await _has_hyperedge_inputs(connection, stage, producer, plan_tiers=plan_tiers):
        return
    cells_relation = stage.relation("cells")
    boundary_sql = (
        "SELECT max(resource_id) FROM (SELECT resource_id FROM "
        + cells_relation
        + f" WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT {PAIR_BULK_ROLE_PAGE_SIZE}) page"
    )
    role_stream = _bind_relations(ROLE_STREAM_SQL, {"cells": cells_relation})
    for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
        after_id = ""
        while (last_id := await connection.fetchval(boundary_sql, resource_type, after_id)) is not None:
            producer.reset_chunk()
            await copy_from_query_to_consumer(
                connection,
                role_stream,
                resource_type,
                as_of,
                after_id,
                last_id,
                consume=producer.feed_roles_copy_bytes,
            )
            await drain_operation(asyncio.to_thread(producer.finish_role_chunk), preserve_cancellation=True)
            after_id = last_id
    await drain_operation(asyncio.to_thread(producer.finalize), preserve_cancellation=True)
    for kind in HYPEREDGE_KINDS:
        await _copy_hyperedge_table(connection, stage, producer, kind)


def _canonical_set_tables(raw_sets, key_to_seq):
    canonical_entries = []
    for raw_idx, rle_pairs in enumerate(raw_sets):
        mapped = sorted((key_to_seq[key], mult) for key, mult in rle_pairs)
        seqs = [item[0] for item in mapped]
        mults = [item[1] for item in mapped]
        canonical_entries.append((seqs, mults, raw_idx))
    canonical_entries.sort(key=lambda item: (item[0], item[1]))
    raw_to_canon = [0] * len(raw_sets)
    records = []
    for set_id, (seqs, mults, raw_idx) in enumerate(canonical_entries):
        raw_to_canon[raw_idx] = set_id
        records.append((set_id, seqs, mults))
    return raw_to_canon, records


class _HyperedgeSetInterner:
    """Incrementally intern role network/location sets per page to bound Python memory."""

    def __init__(self):
        self.net_keys = set()
        self.loc_keys = set()
        self.net_id_by_rle = {}
        self.raw_net_list = []
        self.loc_id_by_rle = {}
        self.raw_loc_list = []
        self.indexed_roles = []

    def add_role(self, npi, is_affiliation, resource_id, net_rle, loc_rle):
        """Intern one role's network and location sets and append its compact role reference."""
        net_id = self.net_id_by_rle.get(net_rle)
        if net_id is None:
            net_id = len(self.raw_net_list)
            self.net_id_by_rle[net_rle] = net_id
            self.raw_net_list.append(net_rle)
            self.net_keys.update(key for key, _ in net_rle)
        loc_id = self.loc_id_by_rle.get(loc_rle)
        if loc_id is None:
            loc_id = len(self.raw_loc_list)
            self.loc_id_by_rle[loc_rle] = loc_id
            self.raw_loc_list.append(loc_rle)
            self.loc_keys.update(key for key, _ in loc_rle)
        self.indexed_roles.append((npi, is_affiliation, resource_id, net_id, loc_id))

    def build_canonical_batches(self, location_by_id):
        """Assign deterministic C-ordered sequence and set IDs across all interned roles."""
        sorted_nets = sorted(self.net_keys)
        sorted_locs = sorted(self.loc_keys)
        seq_by_net = {key: idx for idx, key in enumerate(sorted_nets)}
        seq_by_loc = {key: idx for idx, key in enumerate(sorted_locs)}
        net_set_remap, net_set_records = _canonical_set_tables(self.raw_net_list, seq_by_net)
        loc_set_remap, loc_set_records = _canonical_set_tables(self.raw_loc_list, seq_by_loc)
        role_records = sorted(
            (npi, is_aff, rid, net_set_remap[ns], loc_set_remap[ls]) for npi, is_aff, rid, ns, ls in self.indexed_roles
        )
        return (
            ("networks", [(seq, key) for seq, key in enumerate(sorted_nets)]),
            ("locations", [(seq, key, *location_by_id[key]) for seq, key in enumerate(sorted_locs)]),
            ("network_sets", net_set_records),
            ("location_sets", loc_set_records),
            ("roles", role_records),
        )


async def _compare_canonical_records(connection, captured, kind, expected):
    columns = ",".join(HYPEREDGE_COLUMNS[kind])
    order = ",".join(HYPEREDGE_KEYS[kind])
    cursor = await connection.cursor(f"SELECT {columns} FROM {captured.relation(kind)} ORDER BY {order}")
    for start in range(0, len(expected), 1024):
        batch = expected[start : start + 1024]
        actual = await cursor.fetch(len(batch))
        require([tuple(record) for record in actual] == batch, "raw_graph_differs")
    require(await cursor.fetchrow() is None, "raw_graph_differs")


async def _write_canonical_hyperedges(connection, stage, interner, location_by_id, *, compare_to=None):
    if not interner.indexed_roles and compare_to is None:
        return
    for kind, records in interner.build_canonical_batches(location_by_id):
        if compare_to is not None:
            await _compare_canonical_records(connection, compare_to, kind, records)
            continue
        copied = await drain_operation(
            connection.copy_records_to_table(
                stage.names[kind], schema_name=stage.schema_name, records=records, columns=HYPEREDGE_COLUMNS[kind]
            ),
            preserve_cancellation=True,
        )
        require(copied == "COPY " + str(len(records)), "hyperedge_copy_count")


def _fallback_role_sql(*, plan_tiers):
    raw_ref_expr = reference_sql("raw.ref")
    org_filter = " WHERE NOT (raw.ref ~ '^UHCPlanTier/[0-9a-f]{64}$')" if plan_tiers else ""
    tier_union = (
        " UNION ALL SELECT raw.ref,count(*)::bigint AS multiplicity"
        " FROM unnest(mr.network_refs) raw(ref)"
        " WHERE raw.ref ~ '^UHCPlanTier/[0-9a-f]{64}$' GROUP BY 1"
        if plan_tiers
        else ""
    )
    return (
        _producer_role_cte_sql()
        + "SELECT mr.npi,(mr.resource_type='OrganizationAffiliation') AS is_affiliation,mr.resource_id,"
        "nr.net_keys,nr.net_mults,lr.loc_keys,lr.loc_mults FROM matched_roles mr "
        'JOIN LATERAL (SELECT array_agg(matched_net.resource_id ORDER BY matched_net.resource_id COLLATE "C") AS net_keys,'
        'array_agg(matched_net.multiplicity ORDER BY matched_net.resource_id COLLATE "C") AS net_mults FROM ('
        "SELECT matched.resource_id,sum(matched.multiplicity)::bigint AS multiplicity FROM ("
        "SELECT net.resource_id,org_refs.multiplicity FROM (SELECT "
        + raw_ref_expr
        + ' COLLATE "C" AS ref,count(*)::bigint AS multiplicity FROM unnest(mr.network_refs) raw(ref)'
        + org_filter
        + " GROUP BY 1) org_refs JOIN {networks} net ON net.resource_id=split_part(org_refs.ref,'/',2) "
        "AND org_refs.ref='Organization/'||net.resource_id"
        + tier_union
        + ") matched GROUP BY matched.resource_id) matched_net WHERE matched_net.resource_id IS NOT NULL) nr "
        "ON nr.net_keys IS NOT NULL "
        'JOIN LATERAL (SELECT array_agg(l.resource_id ORDER BY l.resource_id COLLATE "C") AS loc_keys,'
        'array_agg(loc_refs.multiplicity ORDER BY l.resource_id COLLATE "C") AS loc_mults FROM (SELECT '
        + raw_ref_expr
        + ' COLLATE "C" AS ref,count(*)::bigint AS multiplicity FROM unnest(mr.location_refs) raw(ref) GROUP BY 1'
        ") loc_refs JOIN {locations} l ON l.resource_id=split_part(loc_refs.ref,'/',2) "
        "AND loc_refs.ref='Location/'||l.resource_id) lr ON lr.loc_keys IS NOT NULL"
    )


async def _produce_hyperedges_sql(connection, stage, origin, as_of, *, plan_tiers):
    from process.network_fhir_typed_source import _pair_lookup_tables

    arguments = (origin.source_uri.rstrip("/"), as_of)
    boundary = (
        "SELECT max(resource_id) FROM (SELECT resource_id FROM "
        + stage.relation("cells")
        + f" WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT {PAIR_ROLE_PAGE_SIZE}) page"
    )
    async with _pair_lookup_tables(connection, stage) as lookup_by_kind:
        loc_rows = await connection.fetch(
            "SELECT resource_id,site_id,address_key,canonical_identity FROM " + lookup_by_kind["locations"]
        )
        if not loc_rows:
            return
        location_by_id = {
            loc_row["resource_id"]: (loc_row["site_id"], loc_row["address_key"], loc_row["canonical_identity"])
            for loc_row in loc_rows
        }
        relation_by_kind = {"cells": stage.relation("cells"), **lookup_by_kind}
        query = _bind_relations(_fallback_role_sql(plan_tiers=plan_tiers), relation_by_kind)
        interner = _HyperedgeSetInterner()
        for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
            after_id = ""
            while (last_id := await connection.fetchval(boundary, resource_type, after_id)) is not None:
                role_rows = await connection.fetch(query, *arguments, resource_type, after_id, resource_type, last_id)
                for role_row in role_rows:
                    net_pairs = tuple(zip(role_row["net_keys"], role_row["net_mults"], strict=True))
                    loc_pairs = tuple(zip(role_row["loc_keys"], role_row["loc_mults"], strict=True))
                    interner.add_role(
                        role_row["npi"], role_row["is_affiliation"], role_row["resource_id"], net_pairs, loc_pairs
                    )
                after_id = last_id
    await _write_canonical_hyperedges(connection, stage, interner, location_by_id)


async def produce_stage_hyperedges(connection, stage, origin, as_of, *, plan_tiers=False):
    """Populate `v6` factored hyperedge tables via Rust binary COPY or SQL fallback."""
    producer_cls = _native_hyperedge_producer_cls()
    if producer_cls is not None and isinstance(connection, asyncpg.Connection):
        await _produce_hyperedges_native(
            connection, stage, origin, as_of, plan_tiers=plan_tiers, producer_cls=producer_cls
        )
        return
    await _produce_hyperedges_sql(connection, stage, origin, as_of, plan_tiers=plan_tiers)


async def _load_replay_entities(connection, replay):
    addr_join = (
        "a.raw_key=encode(sha256(convert_to(jsonb_build_array("
        + ",".join("l." + key for key in ADDRESS_FIELDS)
        + ")::text,'UTF8')),'hex') AND "
        + " AND ".join("l." + key + " IS NOT DISTINCT FROM a." + key for key in ADDRESS_FIELDS)
    )
    cells_rel, checks_rel, addr_rel = replay.relation("cells"), replay.relation("checks"), replay.relation("addresses")
    subject_rows = await connection.fetch(
        f"SELECT p.resource_type,p.resource_id,p.npi FROM {cells_rel} p "
        f"JOIN {checks_rel} px USING(resource_type,resource_id) "
        "WHERE p.resource_type IN ('Practitioner','Organization') AND px.eligible AND px.valid_npi"
    )
    npi_by_subject = {(sub_row["resource_type"], sub_row["resource_id"]): sub_row["npi"] for sub_row in subject_rows}
    net_rows = await connection.fetch(
        f"SELECT net.resource_id FROM {cells_rel} net JOIN {checks_rel} nx USING(resource_type,resource_id) "
        "WHERE net.resource_type='Organization' AND nx.eligible"
    )
    active_nets = {net_row["resource_id"] for net_row in net_rows}
    loc_rows = await connection.fetch(
        f"SELECT l.resource_id,l.site_id,a.address_key,a.canonical_identity FROM {cells_rel} l "
        f"JOIN {checks_rel} lx USING(resource_type,resource_id) JOIN {addr_rel} a ON {addr_join} "
        "WHERE l.resource_type='Location' AND lx.eligible AND a.canonical_identity LIKE '%|street'"
    )
    location_by_id = {
        loc_row["resource_id"]: (loc_row["site_id"], loc_row["address_key"], loc_row["canonical_identity"])
        for loc_row in loc_rows
    }
    return npi_by_subject, active_nets, location_by_id


async def check_hyperedges_in_replay(connection, replay, *, plan_tiers=False, compare_to=None):
    """Independently derive canonical `v6` hyperedge tables in a `READ ONLY`-safe replay pass."""
    npi_by_subject, active_nets, location_by_id = await _load_replay_entities(connection, replay)
    interner = _HyperedgeSetInterner()
    if not npi_by_subject or (not active_nets and not plan_tiers) or not location_by_id:
        if compare_to is not None:
            await _write_canonical_hyperedges(connection, replay, interner, location_by_id, compare_to=compare_to)
        return
    cells_rel, checks_rel = replay.relation("cells"), replay.relation("checks")
    boundary = (
        f"SELECT max(resource_id) FROM (SELECT resource_id FROM {cells_rel} "
        f"WHERE resource_type=$1 AND resource_id>$2 ORDER BY resource_id LIMIT {PAIR_ROLE_PAGE_SIZE}) page"
    )
    role_sql = (
        f"SELECT r.resource_type,r.resource_id,r.npi,x.subject_kind,x.subject_id,x.network_ids,x.location_ids "
        f"FROM {cells_rel} r JOIN {checks_rel} x USING(resource_type,resource_id) "
        "WHERE r.resource_type=$1 AND r.resource_id>$2 AND r.resource_id<=$3 AND x.eligible"
    )
    for resource_type in ("OrganizationAffiliation", "PractitionerRole"):
        after_id = ""
        while (last_id := await connection.fetchval(boundary, resource_type, after_id)) is not None:
            for role_row in await connection.fetch(role_sql, resource_type, after_id, last_id):
                subject_npi = npi_by_subject.get((role_row["subject_kind"], role_row["subject_id"]))
                if subject_npi is None or (role_row["npi"] is not None and role_row["npi"] != subject_npi):
                    continue
                loc_counts = Counter(loc_id for loc_id in role_row["location_ids"] if loc_id in location_by_id)
                if not loc_counts:
                    continue
                net_counts = Counter(
                    net_id
                    for net_id in role_row["network_ids"]
                    if net_id in active_nets or (plan_tiers and net_id.startswith("UHCPlanTier/"))
                )
                if not net_counts:
                    continue
                interner.add_role(
                    subject_npi,
                    resource_type == "OrganizationAffiliation",
                    role_row["resource_id"],
                    tuple(sorted(net_counts.items())),
                    tuple(sorted(loc_counts.items())),
                )
            after_id = last_id
    await _write_canonical_hyperedges(connection, replay, interner, location_by_id, compare_to=compare_to)


async def hyperedge_pair_counts(connection, stage):
    """Compute exact `pair_rows` and `reference_rows` from factored set cardinalities without unnesting pairs."""
    return await connection.fetchrow(
        f"""WITH net_stats AS (
          SELECT network_set_id,
                 cardinality(network_seqs)::bigint AS net_count,
                 (SELECT sum(m)::bigint FROM unnest(network_multiplicities) AS m) AS net_refs
          FROM {stage.relation("network_sets")}
        ),
        loc_stats AS (
          SELECT location_set_id,
                 cardinality(location_seqs)::bigint AS loc_count,
                 (SELECT sum(m)::bigint FROM unnest(location_multiplicities) AS m) AS loc_refs
          FROM {stage.relation("location_sets")}
        ),
        role_agg AS (
          SELECT network_set_id,location_set_id,count(*)::bigint AS role_count
          FROM {stage.relation("roles")}
          GROUP BY network_set_id,location_set_id
        )
        SELECT coalesce(sum(ra.role_count*ns.net_count*ls.loc_count),0)::bigint AS rows,
               coalesce(sum(ra.role_count*ns.net_refs*ls.loc_refs),0)::bigint AS refs
        FROM role_agg ra
        JOIN net_stats ns USING(network_set_id)
        JOIN loc_stats ls USING(location_set_id)"""
    )


def _stage_names(stage):
    return getattr(stage, "names", None) or getattr(getattr(stage, "stage", None), "names", {"pairs": "source_pairs"})


def _positive_edges_sql(stage):
    stage_names = _stage_names(stage)
    if "pairs" in stage_names:
        return (
            "SELECT resource_type,resource_id,network_source_key,location_resource_id,"
            f"provider_system,provider_id,address_key,canonical_identity FROM {stage.relation('pairs')}"
        )
    return f"""SELECT CASE WHEN r.is_affiliation THEN 'OrganizationAffiliation' ELSE 'PractitionerRole' END AS resource_type,
      r.resource_id,n.network_source_key,l.location_resource_id,
      'npi'::text AS provider_system,r.provider_id,l.address_key,l.canonical_identity
    FROM {stage.relation("roles")} r
    JOIN {stage.relation("network_sets")} ns USING(network_set_id)
    CROSS JOIN LATERAL unnest(ns.network_seqs) AS nseq(network_seq)
    JOIN {stage.relation("networks")} n ON n.network_seq=nseq.network_seq
    JOIN {stage.relation("location_sets")} ls USING(location_set_id)
    CROSS JOIN LATERAL unnest(ls.location_seqs) AS lseq(location_seq)
    JOIN {stage.relation("locations")} l ON l.location_seq=lseq.location_seq"""


def _office_keys_match_sql(old_stage, new_stage, old, new):
    """Compare office keys only between captures keyed by the same address ruleset."""
    rulesets = {(stage.document or {}).get("address_ruleset") for stage in (old_stage, new_stage)}
    if len(rulesets) > 1:
        return ""
    return f"AND ({new}.address_key,{new}.canonical_identity)=({old}.address_key,{old}.canonical_identity)"


async def has_lost_cumulative_delta_positives(connection, old_stage, new_stage):
    """Check whether any positive role-network-location tuple in `old_stage` is missing or altered in `new_stage`."""
    old_names = _stage_names(old_stage)
    new_names = _stage_names(new_stage)
    if "roles" in old_names and "roles" in new_names:
        return await connection.fetchval(
            f"""SELECT EXISTS (
              SELECT 1 FROM {old_stage.relation("roles")} old_r
              LEFT JOIN {new_stage.relation("roles")} new_r
                ON (new_r.is_affiliation,new_r.resource_id)=(old_r.is_affiliation,old_r.resource_id)
                AND new_r.provider_id=old_r.provider_id
              WHERE new_r.resource_id IS NULL
                 OR EXISTS (
                   SELECT 1 FROM {old_stage.relation("network_sets")} old_ns
                   CROSS JOIN LATERAL unnest(old_ns.network_seqs) AS onseq(network_seq)
                   JOIN {old_stage.relation("networks")} old_n ON old_n.network_seq=onseq.network_seq
                   WHERE old_ns.network_set_id=old_r.network_set_id
                     AND NOT EXISTS (
                       SELECT 1 FROM {new_stage.relation("network_sets")} new_ns
                       JOIN {new_stage.relation("networks")} new_n
                         ON new_n.network_source_key=old_n.network_source_key
                       WHERE new_ns.network_set_id=new_r.network_set_id
                         AND new_n.network_seq=ANY(new_ns.network_seqs)
                     )
                 )
                 OR EXISTS (
                   SELECT 1 FROM {old_stage.relation("location_sets")} old_ls
                   CROSS JOIN LATERAL unnest(old_ls.location_seqs) AS olseq(location_seq)
                   JOIN {old_stage.relation("locations")} old_l ON old_l.location_seq=olseq.location_seq
                   WHERE old_ls.location_set_id=old_r.location_set_id
                     AND NOT EXISTS (
                       SELECT 1 FROM {new_stage.relation("location_sets")} new_ls
                       JOIN {new_stage.relation("locations")} new_l
                         ON new_l.location_resource_id=old_l.location_resource_id
                       WHERE new_ls.location_set_id=new_r.location_set_id
                         AND new_l.location_seq=ANY(new_ls.location_seqs)
                         {_office_keys_match_sql(old_stage, new_stage, "old_l", "new_l")}
                     )
                 )
            )"""
        )
    before = _positive_edges_sql(old_stage)
    after = _positive_edges_sql(new_stage)
    return await connection.fetchval(
        f"""SELECT EXISTS (SELECT 1 FROM ({before}) AS old
            WHERE NOT EXISTS (SELECT 1 FROM ({after}) AS new
              WHERE (new.resource_type,new.resource_id,new.network_source_key,new.location_resource_id)
                  = (old.resource_type,old.resource_id,old.network_source_key,old.location_resource_id)
                AND (new.provider_system,new.provider_id)=(old.provider_system,old.provider_id)
                {_office_keys_match_sql(old_stage, new_stage, "old", "new")}))"""
    )
