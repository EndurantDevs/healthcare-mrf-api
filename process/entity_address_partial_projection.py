# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Read a partial refresh's current overlay once before NPI enrichment."""

import re
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

from db.plan_release_storage import storage_relation
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_preparation_admission as admission
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_named_edition as named_source_editions
from process.ext.address_batch_stage import lookup_key_sql
from process.provider_directory_address_overlay_collapse import OVERLAY_MEMBER_COLUMN
from process.uhc_flex_practitioner_async_safety import drain_operation

_ACTIVE = ContextVar("entity_address_partial_projection", default=None)
_FIELDS = (
    "source_record_id",
    "source_id",
    "last_seen_run_id",
    "resource_type",
    "resource_id",
    "npi",
    "address_key",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
    "telephone_number",
    "fax_number",
    "formatted_address",
    "lat",
    "long",
    "source_updated_at",
    "published_at",
    "is_telehealth_only",
)
_RAW_FIELDS = ("first_line", "second_line", "city_name", "state_name", "postal_code", "country_code")


@dataclass
class _Projection:
    relation: str
    scope_relation: str
    context_target: str
    source_ids: tuple[str, ...]
    run_id: str | None
    has_member_record_ids: bool = True
    has_telehealth_only: bool = True
    context_relation: str | None = None
    context_group_table: str | None = None
    created_relations: list[str] = field(default_factory=list)


def context_npi_relation(affected_group_table: str | None) -> str | None:
    """Return the indexed distinct-NPI relation when prepared for this group set."""
    projection = _ACTIVE.get()
    if (
        projection is None
        or projection.context_relation is None
        or not affected_group_table
        or projection.context_group_table != affected_group_table
    ):
        return None
    return projection.context_relation


def _desired_scope_sql(native, schema, inputs, source_ids, run_id):
    preparation = native.candidate_preparation
    selected = f"WHERE source_id=ANY({native._string_array_literal(list(source_ids))})" if source_ids else ""
    run_filter = f"WHERE dataset.run_id={native._sql_literal(run_id)}" if run_id else ""
    return f"""WITH {preparation._pins_cte(inputs)},desired_datasets AS MATERIALIZED (
        {preparation._desired_datasets_sql(schema, inputs.ordinary_serving_peer_pins, preparation._NAMED_EDITIONS.get())}
    ), requested_endpoints AS MATERIALIZED (
        SELECT DISTINCT endpoint_id FROM desired_dataset_pins {selected}
    ), datasets AS MATERIALIZED (
        SELECT DISTINCT endpoint_id,dataset_id,run_id FROM desired_datasets
    ) SELECT alias.source_id,dataset.endpoint_id,dataset.dataset_id,dataset.run_id
        FROM desired_dataset_pins alias JOIN requested_endpoints requested USING(endpoint_id)
        JOIN datasets dataset ON dataset.endpoint_id=alias.endpoint_id {run_filter}"""


def _scope_sql(native, schema, source_ids=None, run_id=None):
    inputs = native.candidate_preparation.current()
    if inputs is not None:
        return _desired_scope_sql(native, schema, inputs, source_ids, run_id)
    source_relation, datasets, _members = named_source_editions.address_source_relations(schema)
    selected = (
        f"source.source_id=ANY({native._string_array_literal(list(source_ids))})"
        if source_ids
        else "source.endpoint_id IS NOT NULL"
    )
    run_filter = (
        f"AND COALESCE(dataset.acquisition_root_run_id,dataset.import_run_id)={native._sql_literal(run_id)}"
        if run_id
        else ""
    )
    return f"""WITH requested_endpoints AS MATERIALIZED (
        SELECT DISTINCT source.endpoint_id FROM {source_relation} source
        WHERE {selected} AND source.endpoint_id IS NOT NULL
    ), current_endpoint_counts AS MATERIALIZED (
        SELECT endpoint_id FROM {datasets} WHERE is_current IS TRUE
        GROUP BY endpoint_id HAVING count(*)=1
    ) SELECT sibling.source_id,dataset.endpoint_id,dataset.dataset_id,
        COALESCE(dataset.acquisition_root_run_id,dataset.import_run_id) AS run_id
    FROM requested_endpoints requested JOIN {source_relation} sibling USING(endpoint_id)
    JOIN {datasets} dataset ON dataset.endpoint_id=requested.endpoint_id
    JOIN current_endpoint_counts unique_current ON unique_current.endpoint_id=dataset.endpoint_id
    WHERE dataset.is_current IS TRUE AND dataset.status='published'
        AND dataset.published_at IS NOT NULL AND dataset.superseded_at IS NULL
        AND COALESCE(dataset.acquisition_root_run_id,dataset.import_run_id) IS NOT NULL {run_filter}"""


def _projected_fields(alias, *, has_telehealth_only: bool = True):
    projection_by_field = {
        "city_name": f"COALESCE({alias}.city_name,'')::varchar",
        "state_name": f"COALESCE({alias}.state_name,{alias}.state_code,'')::varchar",
        "country_code": f"COALESCE(NULLIF({alias}.country_code,''),'US')::varchar",
        "is_telehealth_only": (
            f"COALESCE({alias}.is_telehealth_only,false)::boolean" if has_telehealth_only else "false::boolean"
        ),
    }
    return ",".join(f"{projection_by_field.get(field, alias + '.' + field)} AS {field}" for field in _FIELDS)


def _selected_scope(native, relation, source_ids, run_id):
    filters = []
    if source_ids:
        filters.append(
            f"scope.endpoint_id IN (SELECT endpoint_id FROM {relation} WHERE source_id=ANY({native._string_array_literal(list(source_ids))}))"
        )
    if run_id:
        filters.append(f"scope.run_id={native._sql_literal(run_id)}")
    return f"SELECT scope.* FROM {relation} scope" + (" WHERE " + " AND ".join(filters) if filters else "")


def _affected_npis_cte(schema, affected_group_table):
    npi_relation = context_npi_relation(affected_group_table)
    if npi_relation is not None:
        return (
            "affected_npis AS MATERIALIZED ("
            f"SELECT npi AS entity_npi FROM {npi_relation} WHERE npi IS NOT NULL ORDER BY npi)"
        )
    groups = storage_relation(schema, affected_group_table)
    return (
        "affected_npis AS MATERIALIZED ("
        f"SELECT DISTINCT entity_npi FROM {groups} WHERE entity_npi IS NOT NULL ORDER BY entity_npi)"
    )


def _initial_membership(native, schema, editions, dataset_ids):
    """Limit the indexed lookup to the pinned datasets, including the legacy relation."""
    if editions is None:
        editions = named_source_editions._ADDRESS_EDITIONS.get()
    members = named_source_editions.source_relation_sql(
        schema,
        "provider_directory_dataset_resource",
        tuple(edition for edition in editions if edition.dataset_id in dataset_ids),
        columns=("dataset_id", "resource_type", "resource_id"),
    )
    selected = f"member.dataset_id=ANY({native._string_array_literal(dataset_ids)})" if dataset_ids else "FALSE"
    return f"(SELECT dataset_id,resource_type,resource_id FROM {members} member WHERE {selected})"


def _scope_ctes(native, selected, exclude):
    """Remove only complete refreshed tuples before probing any resource memberships."""
    if exclude is None:
        return [f"dataset_scope AS MATERIALIZED ({selected})"]
    refreshed = _selected_scope(native, exclude.scope_relation, exclude.source_ids, exclude.run_id)
    return [
        f"refresh_scope AS MATERIALIZED ({refreshed})",
        f"""dataset_scope AS MATERIALIZED (
            SELECT s.* FROM ({selected}) s WHERE NOT EXISTS (
                SELECT FROM refresh_scope r WHERE r.source_id=s.source_id
                    AND r.run_id=s.run_id AND r.dataset_id=s.dataset_id
            )
        )""",
    ]


def _overlay_join(overlay, affected, *, has_member_record_ids: bool = True, has_telehealth_only: bool = True):
    """Let one scope hash serve the shard while preserving the parameterized index lookup."""
    scope_match = "overlay.source_id=scope.source_id AND overlay.last_seen_run_id=scope.run_id"
    driving = "affected_npis affected" if affected else "dataset_scope scope"
    lookup = "overlay.npi=affected.entity_npi" if affected else scope_match
    base_fields = _FIELDS if has_telehealth_only else tuple(f for f in _FIELDS if f != "is_telehealth_only")
    selected_fields = (*base_fields, OVERLAY_MEMBER_COLUMN) if has_member_record_ids else base_fields
    rows = f"""{driving} JOIN LATERAL (
        SELECT {",".join("overlay." + field for field in selected_fields)} FROM {overlay} overlay
        WHERE {lookup} AND overlay.npi BETWEEN 1000000000 AND 9999999999 OFFSET 0
    ) overlay ON TRUE"""
    if not affected:
        return rows
    # Keep the scope join outside the per-NPI loop without materializing the overlay.
    return f"(SELECT overlay.* FROM {rows} OFFSET 0) overlay JOIN dataset_scope scope ON {scope_match}"


def _membership_lateral_sql(members: str, *, has_member_record_ids: bool) -> str:
    representative_select = (
        f"SELECT 1 FROM {members} member "
        "WHERE member.dataset_id=scope.dataset_id AND member.resource_type=overlay.resource_type "
        "AND member.resource_id=overlay.resource_id"
    )
    if not has_member_record_ids:
        return f"JOIN LATERAL ({representative_select} LIMIT 1) membership ON TRUE"
    fallback_select = (
        f"SELECT 1 FROM {members} member "
        f"WHERE overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL "
        "AND member.dataset_id=scope.dataset_id AND member.resource_type=overlay.resource_type "
        "AND member.resource_id = ANY(ARRAY("
        "SELECT COALESCE(NULLIF(split_part(expanded.source_record_id, ':', 4), ''), overlay.resource_id) "
        f"FROM unnest(overlay.{OVERLAY_MEMBER_COLUMN}) AS expanded(source_record_id) "
        "WHERE expanded.source_record_id IS DISTINCT FROM overlay.source_record_id))"
    )
    return f"JOIN LATERAL ({representative_select} UNION ALL {fallback_select} LIMIT 1) membership ON TRUE"


def _raw_sql(
    native,
    schema,
    *,
    source_ids=None,
    run_id=None,
    affected_group_table=None,
    exclude=None,
    include_keyable_filter=False,
    initial_dataset_ids=None,
):
    overlay = storage_relation(schema, native.candidate_preparation.table_name("provider_directory_address_overlay"))
    preparation = native.candidate_preparation
    editions = preparation._NAMED_EDITIONS.get() if preparation.current() is not None else None
    active = _ACTIVE.get()
    has_members = active.has_member_record_ids if active is not None else True
    has_telehealth = active.has_telehealth_only if active is not None else True
    selected = (
        _selected_scope(native, active.scope_relation, source_ids, run_id)
        if active
        else _scope_sql(native, schema, source_ids, run_id)
    )
    ctes = _scope_ctes(native, selected, exclude)
    keyable_filter = ""
    if include_keyable_filter:
        keyable = native._address_source_keyable_predicate(
            first_line="overlay.first_line",
            city="overlay.city_name",
            state="COALESCE(overlay.state_name,overlay.state_code)",
            zip_code="overlay.postal_code",
            country="COALESCE(NULLIF(overlay.country_code,''),'US')",
        )
        keyable_filter = f"AND ({keyable})"
    if affected_group_table:
        ctes.append(_affected_npis_cte(schema, affected_group_table))
    projected = _projected_fields("overlay", has_telehealth_only=has_telehealth)
    joined = _overlay_join(
        overlay, affected_group_table, has_member_record_ids=has_members, has_telehealth_only=has_telehealth
    )
    statement = f"""WITH {",".join(ctes)} SELECT {projected},scope.dataset_id,scope.run_id AS dataset_run_id
        FROM {joined}"""
    if initial_dataset_ids is not None and not affected_group_table and exclude is None and not include_keyable_filter:
        members = _initial_membership(native, schema, editions, initial_dataset_ids)
    else:
        members = named_source_editions.address_source_relations(schema, editions)[2]
    # Keep lookups correlated. A bulk join can reconstruct every resource in a compact edition.
    membership_join = _membership_lateral_sql(members, has_member_record_ids=has_members)
    statement += f"""
        {membership_join}
        WHERE TRUE {keyable_filter}"""
    return native.candidate_preparation.source_sql(schema, statement)


def _can_prepare(native, available):
    return (
        admission._ADMISSION.get() is None
        and source_policy._FACTORY.get() is None
        and not native.candidate_preparation.has_source_query()
        and not native._missing_provider_directory_fence_relations(available)
        and all(callable(getattr(native.db, name, None)) for name in ("transaction", "status", "scalar"))
        and all(
            getattr(native.db, name, lambda: None)() is None for name in ("_transaction_binding", "_reader_binding")
        )
    )


async def _has_npi_index(native, schema):
    """Require an ordinary usable leading NPI index before parameterized lookups."""
    return bool(
        await native.db.scalar(
            """SELECT EXISTS(SELECT FROM pg_index indexed
        JOIN pg_class relation ON relation.oid=indexed.indrelid
        JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
        JOIN pg_class index_relation ON index_relation.oid=indexed.indexrelid
        JOIN pg_am method ON method.oid=index_relation.relam
        JOIN pg_attribute column_meta ON column_meta.attrelid=relation.oid AND column_meta.attnum=indexed.indkey[0]
        WHERE namespace.nspname=:schema AND relation.relname=:table AND indexed.indisvalid AND indexed.indisready
            AND indexed.indpred IS NULL AND method.amname='btree' AND column_meta.attname='npi')""",
            schema=schema,
            table=native.candidate_preparation.table_name("provider_directory_address_overlay"),
        )
    )


async def _drop(database, relations):
    async with database.transaction():
        await database.status("DROP TABLE IF EXISTS " + ",".join(reversed(relations)))


async def _has_overlay_column(native, schema, column_name: str) -> bool:
    """Return True when the active overlay table has ``column_name``."""
    return bool(
        await native.db.scalar(
            """SELECT EXISTS(SELECT 1 FROM pg_attribute a
        JOIN pg_class c ON c.oid=a.attrelid
        JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=:schema AND c.relname=:table
          AND a.attname=:column AND a.attnum>0 AND NOT a.attisdropped)""",
            schema=schema,
            table=native.candidate_preparation.table_name("provider_directory_address_overlay"),
            column=column_name,
        )
    )


async def _has_overlay_member_column(native, schema) -> bool:
    """Return True when the active overlay table has the collapsed member_record_ids column."""
    return await _has_overlay_column(native, schema, OVERLAY_MEMBER_COLUMN)


@asynccontextmanager
async def scoped_projection(native, schema, stage_table, available, *, source_ids, run_id):
    """Commit narrow inputs before group/load readers; retire them after readers drain."""
    if not _can_prepare(native, available) or not await _has_npi_index(native, schema):
        yield None
        return
    has_members = available.get("provider_directory_address_overlay.member_record_ids")
    if has_members is None:
        has_members = await _has_overlay_member_column(native, schema)
    has_telehealth = available.get("provider_directory_address_overlay.is_telehealth_only")
    if has_telehealth is None:
        has_telehealth = await _has_overlay_column(native, schema, "is_telehealth_only")
    relation = storage_relation(schema, native.address_batches.scratch_name(native, stage_table, "_pd_projection"))
    scope_relation = storage_relation(schema, native.address_batches.scratch_name(native, stage_table, "_pd_scope"))
    context_target = storage_relation(schema, native.address_batches.scratch_name(native, stage_table, "_pd_npi"))
    projection = _Projection(
        relation,
        scope_relation,
        context_target,
        tuple(source_ids or ()),
        run_id,
        has_member_record_ids=bool(has_members),
        has_telehealth_only=bool(has_telehealth),
    )
    token = _ACTIVE.set(projection)
    try:
        async with native.db.transaction():
            selected_scope = native.candidate_preparation.source_sql(schema, _scope_sql(native, schema))
            await native.db.status(f"CREATE UNLOGGED TABLE {scope_relation} AS {selected_scope}")
            projection.created_relations.append(scope_relation)
            await native.db.status(f"ANALYZE {scope_relation}")
            dataset_ids = None
            if source_ids or run_id:
                # Resolve siblings and run filters against the same pinned scope used by the projection.
                scope = _selected_scope(native, scope_relation, source_ids, run_id)
                dataset_ids = await native.db.scalar(
                    f"SELECT ARRAY(SELECT DISTINCT dataset_id FROM ({scope}) selected "
                    "WHERE dataset_id IS NOT NULL ORDER BY dataset_id)"
                )
            selected = _raw_sql(native, schema, source_ids=source_ids, run_id=run_id, initial_dataset_ids=dataset_ids)
            key = lookup_key_sql([f"projected.{field}" for field in _RAW_FIELDS])
            await native.db.status(
                f"CREATE UNLOGGED TABLE {relation} AS SELECT projected.*,{key} AS address_lookup_key FROM ({selected}) projected"
            )
            projection.created_relations.append(relation)
            await native.db.status(f"CREATE INDEX ON {relation}(npi)")
            await native.db.status(f"ANALYZE {relation}")
        yield relation
    finally:
        _ACTIVE.reset(token)
        if projection.created_relations:
            await drain_operation(_drop(native.db, projection.created_relations), preserve_cancellation=True)


async def prepare_load(native, schema, available, affected_group_table):
    """Look up names and primary-address arrays once per affected NPI after groups close."""
    projection = _ACTIVE.get()
    if projection is None or projection.context_relation is not None:
        return
    relation = projection.context_target
    groups = storage_relation(schema, affected_group_table)
    npi_join, primary_join, arrays = native._partial_overlay_npi_context_sql(schema, available)
    entity_name = native._npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = native._npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    fields = ",".join(
        f"{expression} AS {name}"
        for expression, name in zip(
            arrays, ("taxonomy_array", "plans_network_array", "procedures_array", "medications_array"), strict=True
        )
    )
    selected = f"SELECT overlay.npi,{entity_name} AS entity_name,{entity_subtype} AS entity_subtype,{fields} FROM (SELECT DISTINCT entity_npi AS npi FROM {groups} WHERE entity_npi IS NOT NULL ORDER BY 1) overlay {npi_join} {primary_join}"
    selected = native.candidate_preparation.source_sql(schema, selected)
    async with native.db.transaction():
        await native.db.status(f"CREATE UNLOGGED TABLE {relation} AS {selected}")
        projection.created_relations.append(relation)
        await native.db.status(f"CREATE UNIQUE INDEX ON {relation}(npi)")
        await native.db.status(f"ANALYZE {relation}")
    projection.context_relation = relation
    projection.context_group_table = affected_group_table


def group_input_sql(native, schema):
    """Expose only raw group inputs; NPI taxonomy/plan arrays are never read here."""
    projection = _ACTIVE.get()
    if projection is None:
        return None
    fields = ",".join("overlay." + field for field in _RAW_FIELDS)
    # The build kept member rows only, from the same pinned editions every reader uses.
    return (
        f"SELECT 'npi'::varchar AS entity_type,overlay.npi::varchar AS entity_id,overlay.address_key,"
        f"{fields},overlay.address_lookup_key FROM {projection.relation} AS overlay"
    )


def is_cached_source_sql(source_select):
    """Recognize only the active projection's exact qualified relation marker."""
    projection = _ACTIVE.get()
    return projection is not None and f"FROM {projection.relation} AS overlay" in source_select


def _current_rows(native, schema, affected_group_table):
    projection = _ACTIVE.get()
    fields = ",".join("overlay." + field for field in (*_FIELDS, "dataset_id", "dataset_run_id"))
    keyable_join = native.address_batches.keyable_join_sql("overlay", lookup_key="overlay.address_lookup_key")
    keyable_pred = native.address_batches.keyable_joined_sql(native, "overlay")
    cached = (
        f"SELECT {fields} FROM {projection.relation} AS overlay{keyable_join} "
        f"WHERE overlay.npi >= 1000000000 AND overlay.npi <= 9999999999 AND {keyable_pred}"
    )
    if affected_group_table:
        npi_relation = context_npi_relation(affected_group_table)
        if npi_relation is not None:
            cached += f" AND EXISTS(SELECT FROM {npi_relation} affected WHERE affected.npi=overlay.npi)"
        else:
            groups = storage_relation(schema, affected_group_table)
            cached += f" AND EXISTS(SELECT FROM {groups} affected WHERE affected.entity_npi=overlay.npi)"
        if projection.source_ids or projection.run_id:
            other = _raw_sql(
                native,
                schema,
                affected_group_table=affected_group_table,
                exclude=projection,
                include_keyable_filter=True,
            )
            return f"{cached} UNION ALL ({other})"
    return cached


def _full_overlay_shards(select_sql, npi_ranges):
    # OFFSET 0 prevents the planner from rescanning the NPI range for each source and run.
    return [
        select_sql.replace(
            candidate_preparation.FULL_OVERLAY_INPUT,
            f"AS overlay_rows WHERE npi >= {low} AND npi < {high} OFFSET 0)",
            1,
        )
        for low, high in npi_ranges
    ]


_SQL_SINGLE_QUOTED_LITERAL = re.compile(r"'(?:''|[^'])*'")


def _sanitize_partition_constraint_sql(constraint_sql: str) -> str:
    """Escape colons inside single-quoted literals while leaving type casts intact."""

    def _replace_literal(match: re.Match[str]) -> str:
        raw_literal = match.group(0)
        if ":" not in raw_literal:
            return raw_literal
        decoded = raw_literal[1:-1].replace("''", "'")
        return candidate_preparation._safe_sql_literal(decoded)

    return _SQL_SINGLE_QUOTED_LITERAL.sub(_replace_literal, constraint_sql)


def expand_overlay_ctid_shards(
    select_sql: str,
    ctid_ranges: list[tuple[int, int | None]],
    *,
    leaf_oid: int | None = None,
    partition_constraint: str | None = None,
) -> list[str]:
    """Split a scoped full-refresh overlay query into disjoint Tid Range Scan shards."""
    line_marker = candidate_preparation._FULL_OVERLAY_CTID_LINE
    if line_marker not in select_sql or select_sql.count(line_marker) != 1:
        return [select_sql]
    if leaf_oid is not None:
        leaf_clauses = [f"AND overlay.tableoid = {int(leaf_oid)}::oid"]
        trimmed_constraint = partition_constraint.strip() if partition_constraint else ""
        if trimmed_constraint:
            leaf_clauses.append(f"AND ({_sanitize_partition_constraint_sql(trimmed_constraint)})")
        leaf_predicate = " ".join(leaf_clauses)
        if not ctid_ranges:
            return [select_sql.replace(line_marker, f"\n               {leaf_predicate}\n", 1)]
        sharded_selects: list[str] = []
        for start_block, end_block in ctid_ranges:
            if end_block is None:
                predicate = f"\n               {leaf_predicate} AND overlay.ctid >= '({start_block},0)'::tid\n"
            else:
                predicate = (
                    f"\n               {leaf_predicate}"
                    f" AND overlay.ctid >= '({start_block},0)'::tid"
                    f" AND overlay.ctid < '({end_block},0)'::tid\n"
                )
            sharded_selects.append(select_sql.replace(line_marker, predicate, 1))
        return sharded_selects
    if not ctid_ranges:
        return [select_sql]
    sharded_selects = []
    for start_block, end_block in ctid_ranges:
        if end_block is None:
            predicate = f"\n               AND overlay.ctid >= '({start_block},0)'::tid\n"
        else:
            predicate = (
                f"\n               AND overlay.ctid >= '({start_block},0)'::tid"
                f" AND overlay.ctid < '({end_block},0)'::tid\n"
            )
        sharded_selects.append(select_sql.replace(line_marker, predicate, 1))
    return sharded_selects


def expand_overlay_shards(select_sql: str, npi_ranges: list[tuple[int, int]]) -> list[str]:
    """Split a cached or uncached Provider Directory overlay query across disjoint NPI ranges."""
    if not npi_ranges:
        return [select_sql]
    if (
        select_sql.lstrip().startswith(candidate_preparation.FULL_OVERLAY_PREFIX)
        and candidate_preparation.FULL_OVERLAY_INPUT in select_sql
    ):
        return _full_overlay_shards(select_sql, npi_ranges)
    sharded_selects: list[str] = []
    cached_marker = "WHERE overlay.npi >= 1000000000 AND overlay.npi <= 9999999999"
    context_marker = "WHERE npi IS NOT NULL ORDER BY npi"
    group_cte_marker = "WHERE entity_npi IS NOT NULL ORDER BY entity_npi"
    uncached_group_marker = "WHERE affected.entity_npi IS NOT NULL"
    uncached_run_marker = "WHERE overlay.last_seen_run_id = dataset.run_id"
    for low, high in npi_ranges:
        if cached_marker in select_sql:
            shard = select_sql.replace(
                cached_marker,
                f"{cached_marker} AND overlay.npi >= {low} AND overlay.npi < {high}",
                1,
            )
            for alias in ("affected", "npi_context"):
                lookup = f" {alias}.npi=overlay.npi"
                shard = shard.replace(lookup, f"{lookup} AND {alias}.npi >= {low} AND {alias}.npi < {high}", 1)
            if context_marker in shard:
                shard = shard.replace(
                    context_marker,
                    f"WHERE npi IS NOT NULL AND npi >= {low} AND npi < {high} ORDER BY npi",
                    1,
                )
            elif group_cte_marker in shard:
                shard = shard.replace(
                    group_cte_marker,
                    f"WHERE entity_npi IS NOT NULL AND entity_npi >= {low} AND entity_npi < {high} ORDER BY entity_npi",
                    1,
                )
            sharded_selects.append(shard)
        elif uncached_group_marker in select_sql:
            sharded_selects.append(
                select_sql.replace(
                    uncached_group_marker,
                    f"{uncached_group_marker} AND affected.entity_npi >= {low} AND affected.entity_npi < {high}",
                    1,
                )
            )
        elif uncached_run_marker in select_sql:
            sharded_selects.append(
                select_sql.replace(
                    uncached_run_marker,
                    f"WHERE overlay.npi >= {low} AND overlay.npi < {high} AND overlay.last_seen_run_id = dataset.run_id",
                    1,
                )
            )
        else:
            return [select_sql]
    return sharded_selects


def cached_overlay_source(native, schema, available, *, source_ids=None, run_id=None, affected_group_table=None):
    """Enrich cached refreshed rows and retain every other current affected source."""
    projection = _ACTIVE.get()
    if (
        projection is None
        or not affected_group_table
        and (tuple(source_ids or ()) != projection.source_ids or run_id != projection.run_id)
    ):
        return None
    npi_join, primary_join, arrays = native._partial_overlay_npi_context_sql(schema, available)
    entity_name = native._npi_entity_name_expr("n") if npi_join else "NULL::varchar"
    entity_subtype = native._npi_entity_subtype_expr("n") if npi_join else "NULL::varchar"
    cte_mode = "AS MATERIALIZED "
    if projection.context_relation is not None:
        npi_join = f"LEFT JOIN {projection.context_relation} npi_context ON npi_context.npi=overlay.npi"
        primary_join = ""
        cte_mode = "AS "
        arrays = tuple(
            "npi_context." + field
            for field in ("taxonomy_array", "plans_network_array", "procedures_array", "medications_array")
        )
        entity_name, entity_subtype = "npi_context.entity_name", "npi_context.entity_subtype"
    return native._PROVIDER_DIRECTORY_PARTIAL_OVERLAY_SOURCE_TEMPLATE.format(
        current_overlay_ctes=f"WITH current_overlay {cte_mode}({_current_rows(native, schema, affected_group_table)})",
        entity_name=entity_name,
        entity_subtype=entity_subtype,
        taxonomy_array=arrays[0],
        plans_network_array=arrays[1],
        procedures_array=arrays[2],
        medications_array=arrays[3],
        base_address_version=native.BASE_ADDRESS_VERSION,
        overlay_updated_at=native.candidate_preparation.overlay_updated_at_sql(),
        overlay_telehealth_only="COALESCE(overlay.is_telehealth_only, false)::boolean",
        npi_join=npi_join,
        primary_npi_address_join=primary_join,
        address_predicate="TRUE",
    )
