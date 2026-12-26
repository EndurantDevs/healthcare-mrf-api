# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Transaction-local accounting work for a complete typed compact candidate."""

from uuid import uuid4

from process.network_address_projection import NetworkAddressProjectionError, _identifier
from process.network_compact_offices import compact_bound_office_sql
from process.network_typed_slice_native import build_matched_facts
from process.registry_typed_office_parity import _KEYS, _has_pair_key_index, _upper_bound

_ORPHAN_KEY_PAGE_ROWS = 500_000
_BOUND_OFFICE_PREDICATE = "(a.location_key,a.entity_type,a.entity_id)=(b.location_key,b.entity_type,b.entity_id)"


def _keyset_office_probe_sql(addresses):
    """Scan all page location keys in one sorted B-tree pass instead of per-row lateral probes."""
    if addresses.lstrip().startswith("LATERAL"):
        if _BOUND_OFFICE_PREDICATE not in addresses:
            raise ValueError("registry_typed_binding_keyset_office_sql_invalid")
        return addresses.replace(_BOUND_OFFICE_PREDICATE, "a.location_key=ANY(ka.keys)")
    return (
        f"LATERAL (SELECT a.location_key,a.entity_type,a.entity_id FROM {addresses} a "
        "WHERE a.location_key=ANY(ka.keys) OFFSET 0)"
    )


PREPARED_WORK = "network_slice_work"


async def _has_location_key_btree(connection, bindings):
    """Check for a ready default-collation btree leading on location_key."""
    return (
        await connection.fetchval(
            """SELECT EXISTS(SELECT FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            JOIN pg_am am ON am.oid=c.relam JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
            WHERE i.indrelid=to_regclass($1) AND i.indisvalid AND i.indisready AND i.indislive
              AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname='btree'
              AND a.attname='location_key' AND i.indcollation[0]=a.attcollation AND i.indoption[0]=0)""",
            bindings,
        )
        is True
    )


async def _audit_statements(connection, bindings, addresses):
    keyset_addresses = _keyset_office_probe_sql(addresses)
    return [
        await connection.prepare(
            f"""WITH key_page AS MATERIALIZED (
              SELECT location_key FROM {bindings}
              WHERE {"location_key>$1::text" if has_after else "$1::text IS NULL"}
              GROUP BY location_key ORDER BY location_key LIMIT {_ORPHAN_KEY_PAGE_ROWS}
            ), bounds AS MATERIALIZED (
              SELECT min(location_key) AS first_key, max(location_key) AS last_key FROM key_page
            ), key_arr AS MATERIALIZED (
              SELECT coalesce(array_agg(location_key ORDER BY location_key),'{{}}'::text[]) AS keys FROM key_page
            ), grouped AS (
              SELECT b.location_key,b.entity_type,b.entity_id,count(*)::bigint AS binding_rows
              FROM bounds CROSS JOIN LATERAL (
                SELECT b.location_key,b.entity_type,b.entity_id FROM {bindings} b
                WHERE {"b.location_key>$1::text" if has_after else "$1::text IS NULL AND b.location_key>=bounds.first_key"}
                  AND b.location_key<=bounds.last_key
              ) b
              GROUP BY b.location_key,b.entity_type,b.entity_id
            ), matched_addresses AS (
              SELECT a.location_key,a.entity_type,a.entity_id,count(*)::bigint AS matches
              FROM key_arr ka CROSS JOIN {keyset_addresses} a
              GROUP BY a.location_key,a.entity_type,a.entity_id
            ), probed AS (
              SELECT b.binding_rows,coalesce(m.matches,0)::bigint AS matches
              FROM grouped b
              LEFT JOIN matched_addresses m USING (location_key,entity_type,entity_id)
            ) SELECT (SELECT last_key FROM bounds) AS last_key,
              coalesce(sum(binding_rows) FILTER(WHERE matches=0),0)::bigint AS orphans,
              coalesce(bool_or(matches>1),false) AS has_duplicates
            FROM probed"""
        )
        for has_after in (False, True)
    ]


async def _audit_bindings_by_location_key(
    connection, bindings, addresses, repin=None, *, candidate=None, control_schema=None
):
    """Group aliases in location_key order so address probes are sequential and check 1:1 multiplicity."""
    from dataclasses import replace

    from process.network_binding_audit_parallel import audit_bindings_parallel_ctid
    from process.network_compact_offices import OfficeRepin
    from process.network_phase_transactions import phase_address_heap

    has_repin_sql = isinstance(repin, OfficeRepin) and addresses == repin.sql
    parallel_result = await audit_bindings_parallel_ctid(
        connection, bindings, addresses, repin, candidate=candidate, control_schema=control_schema
    )
    if parallel_result is not None:
        return parallel_result
    if has_repin_sql:
        physical = await phase_address_heap(connection, repin.office_sources.physical_base)
        repin.office_sources = replace(repin.office_sources, physical_base=physical)
        addresses = repin.sql
    await connection.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
    statements = await _audit_statements(connection, bindings, addresses)
    after, total_orphans, has_duplicates = None, 0, False
    while True:
        page_summary = await statements[after is not None].fetchrow(after)
        if page_summary["last_key"] is None:
            return total_orphans, has_duplicates
        total_orphans += page_summary["orphans"]
        has_duplicates = has_duplicates or page_summary["has_duplicates"]
        after = page_summary["last_key"]
        if repin is not None and (rotated := await repin()) is not None:
            # A prepared plan would look the old name up again and read the new edition.
            await connection.execute("SET LOCAL plan_cache_mode = 'force_custom_plan'")
            statements = await _audit_statements(connection, bindings, rotated)


async def _orphan_bindings_audit(connection, bindings, addresses, repin=None, *, candidate=None, control_schema=None):
    """Check all binding keys, including unused aliases, and report exact 1:1 match safety.

    repin, when given, may commit between pages and returns new address SQL after a rotation.
    """
    from process.network_phase_transactions import optional_build_settings_scope

    if not await _has_pair_key_index(connection, bindings, primary=True):
        raise ValueError("registry_typed_binding_domain_index_required")
    async with optional_build_settings_scope(connection):
        if await _has_location_key_btree(connection, bindings):
            orphan_count, has_duplicates = await _audit_bindings_by_location_key(
                connection, bindings, addresses, repin, candidate=candidate, control_schema=control_schema
            )
            return orphan_count, orphan_count == 0 and not has_duplicates
        after, total = None, 0
        while (upper := await _upper_bound(connection, [f"SELECT {_KEYS} FROM {bindings}"], after)) is not None:
            low = "TRUE" if after is None else f"({_KEYS})>($1::text,$2::text,$3::uuid)"
            offset = 1 if after is None else 4
            scope = low + f" AND ({_KEYS})<=(${offset}::text,${offset + 1}::text,${offset + 2}::uuid)"
            total += await connection.fetchval(
                f"""WITH page AS MATERIALIZED (
                  SELECT location_key,entity_type,entity_id FROM {bindings}
                  WHERE {scope} ORDER BY {_KEYS})
                SELECT count(*) FROM page b WHERE NOT EXISTS(
                  SELECT FROM {addresses} a WHERE
                  (a.location_key,a.entity_type,a.entity_id)=(b.location_key,b.entity_type,b.entity_id))""",
                *((() if after is None else after) + upper),
            )
            after = upper
            if repin is not None and (rotated := await repin()) is not None:
                addresses = rotated
        return total, False


async def _orphan_bindings(connection, bindings, addresses, repin=None):
    """Check all binding keys, including unused aliases and the last partial page."""
    orphan_count, _ = await _orphan_bindings_audit(connection, bindings, addresses, repin)
    return orphan_count


async def prepare_accounting_work(connection, schema, office_sources, *, for_preparation=False):
    """The caller pins offices; its consumer drops the returned work table.

    During preparation the work is an unlogged candidate table that outlives phase commits, and a
    phased owner may commit between audit pages, which read only immutable data. Elsewhere it is a
    session table and nothing commits.
    """
    from process.network_compact_offices import OfficeRepin

    if for_preparation:
        work = schema + "." + _identifier(PREPARED_WORK)
    else:
        work = _identifier(PREPARED_WORK + "_" + uuid4().hex)
    repin = OfficeRepin(connection, office_sources) if for_preparation else None
    orphan_bindings, bindings_verified = await _orphan_bindings_audit(
        connection, schema + ".provider_location_binding", compact_bound_office_sql(office_sources), repin
    )
    if repin is not None:
        office_sources = await repin.release(needs_addresses=not bindings_verified)
    addresses = compact_bound_office_sql(office_sources)
    counts = await build_matched_facts(connection, schema, addresses, work, None, bindings_verified=bindings_verified)
    counts["projected_locations"] = counts["matched_locations"]
    counts["orphan_bindings"] = orphan_bindings
    if counts["invalid_memberships"]:
        raise NetworkAddressProjectionError("Selected memberships lack an exact provider/site/address binding")
    return work, counts
