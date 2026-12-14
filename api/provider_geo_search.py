# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Choose the published all-address geo search projection for one nearby read."""

from __future__ import annotations

import logging
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy import text

from db.plan_release_storage import storage_identifier, storage_relation
from process.provider_geo_search import (
    ADDRESS_SCORE_COLUMN,
    BUILD_LOCK_ID,
    ENTITY_TYPE_COLUMN,
    LAYOUT,
    LAYOUT_WITH_SCORE,
    LAYOUT_WITH_ZIP,
    LAYOUT_WITH_ZIP_VALID,
    LEGACY_LAYOUT,
    LEGACY_SEARCH_COLUMNS,
    RETIRE_LOCK_ID,
    SEARCH_COLUMNS,
    SOURCE_COUNT_COLUMN,
    STATE_TABLE,
    TABLE_NAME_PATTERN,
    ZIP5_VALID_COLUMN,
    geo_address_score_column_available,
    geo_entity_type_column_available,
    geo_npi_index_available,
    geo_source_count_column_available,
    geo_zip5_valid_column_available,
    input_keys_sql,
)

logger = logging.getLogger(__name__)
_COLUMN_REFERENCE = re.compile(r'(?<!\w)"?a"?\s*\.\s*(?:"([^"]+)"|([a-z_][a-z0-9_]*))', re.IGNORECASE)
_stale_tables_logged: set[str] = set()
# The builder holds its session lock for a whole rebuild; pg_locks shows the 64-bit key as two halves.
_REBUILDING = (
    "EXISTS (SELECT 1 FROM pg_catalog.pg_locks AS held "
    "WHERE held.locktype = 'advisory' AND held.granted AND held.objsubid = 1 "
    f"AND held.classid = CAST('{BUILD_LOCK_ID >> 32}' AS oid) "
    f"AND held.objid = CAST('{BUILD_LOCK_ID & 0xFFFFFFFF}' AS oid) "
    "AND held.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database()))"
)


@dataclass(frozen=True, slots=True)
class ProviderGeoSearch:
    """The published projection generation a read uses: built from the published inputs, or still serving
    while its replacement is being built."""

    table_sql: str
    layout: int = LAYOUT
    has_entity_type_code: bool = False
    has_address_score: bool = False
    has_npi_index: bool = False
    has_zip5_valid: bool = False
    has_source_count: bool = False


def _provider_geo_search_from_record(schema: str, state_record) -> ProviderGeoSearch | None:
    table_name, layout, is_servable, has_entity_type_code = state_record[:4]
    has_address_score = bool(state_record[4]) if len(state_record) > 4 else False
    if not is_servable:
        if table_name not in _stale_tables_logged:
            _stale_tables_logged.add(table_name)
            logger.warning(
                "Provider geo search %s is not readable for the published inputs; reading addresses", table_name
            )
        return None
    if not isinstance(table_name, str) or not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError("provider_geo_search_table_invalid")
    return ProviderGeoSearch(
        f"{storage_identifier(schema)}.{table_name}",
        layout,
        layout in (LAYOUT, LAYOUT_WITH_ZIP_VALID, LAYOUT_WITH_SCORE, LAYOUT_WITH_ZIP) and bool(has_entity_type_code),
        layout in (LAYOUT, LAYOUT_WITH_ZIP_VALID, LAYOUT_WITH_SCORE) and has_address_score,
        len(state_record) > 5 and bool(state_record[5]),
        layout in (LAYOUT, LAYOUT_WITH_ZIP_VALID) and len(state_record) > 6 and bool(state_record[6]),
        layout == LAYOUT and len(state_record) > 7 and bool(state_record[7]),
    )


async def current_provider_geo_search(connection, schema: str, *, include_service_locations: bool):
    """Return the current generation while it matches the published inputs or its replacement is being built.

    During a rebuild the previous generation lags the newly published addresses or providers by that one
    publication. Without a running rebuild a generation that no longer matches is not used (address table).
    """
    state = storage_relation(schema, STATE_TABLE)
    # The pin comes first and is held for the read's transaction, so no table checked below can be retired before
    # the read uses it. A missing table or grant must fall back here: an error would abort the transaction.
    readable_rows = await connection.all(
        text(
            "SELECT pg_try_advisory_xact_lock_shared(:retire_lock) "
            "AND COALESCE(has_table_privilege(to_regclass(:state), 'SELECT') "
            "AND has_table_privilege(to_regclass(:address_generation), 'SELECT') "
            "AND has_table_privilege(to_regclass(:npi_generation), 'SELECT'), false)"
        ),
        retire_lock=RETIRE_LOCK_ID,
        state=state,
        address_generation=storage_relation(schema, "entity_address_result_generation"),
        npi_generation=storage_relation(schema, "npi_result_generation"),
    )
    if not readable_rows or readable_rows[0][0] is not True:
        return None
    address_sql, npi_sql = input_keys_sql(schema)
    relation = "to_regclass(format('%I.%I', CAST(:schema AS text), s.table_name))"
    current_rows = await connection.all(
        text(
            f"""SELECT s.table_name, s.layout,
                       s.layout IN (:layout, :layout_with_zip_valid, :layout_with_score, :layout_with_zip, :legacy_layout)
                       AND s.include_service_locations = :include_service_locations
                       AND COALESCE(has_table_privilege({relation}, 'SELECT'), false)
                       AND ((s.address_input = ({address_sql}) AND s.npi_input = ({npi_sql}))
                            OR (({address_sql}) IS NOT NULL AND ({npi_sql}) IS NOT NULL AND {_REBUILDING}))
                       AS is_servable,
                       {geo_entity_type_column_available(relation)} AS has_entity_type_code,
                       {geo_address_score_column_available(relation)} AS has_address_score,
                       {geo_npi_index_available(relation)} AS has_npi_index,
                       {geo_zip5_valid_column_available(relation)} AS has_zip5_valid,
                       {geo_source_count_column_available(relation)} AS has_source_count
                  FROM {state} AS s
                 WHERE s.is_current"""
        ),
        include_service_locations=include_service_locations,
        schema=schema,
        layout=LAYOUT,
        layout_with_zip_valid=LAYOUT_WITH_ZIP_VALID,
        layout_with_score=LAYOUT_WITH_SCORE,
        layout_with_zip=LAYOUT_WITH_ZIP,
        legacy_layout=LEGACY_LAYOUT,
    )
    return _provider_geo_search_from_record(schema, current_rows[0]) if current_rows else None


def provider_geo_search_sql(search: ProviderGeoSearch | None, *clauses: str) -> str | None:
    """Use the projection only when every address-column predicate is one of its columns."""
    if search is None:
        return None
    used_columns = {quoted or unquoted.lower() for quoted, unquoted in _COLUMN_REFERENCE.findall(" ".join(clauses))}
    available_columns = (
        set(SEARCH_COLUMNS)
        if search.layout in (LAYOUT, LAYOUT_WITH_ZIP_VALID, LAYOUT_WITH_SCORE, LAYOUT_WITH_ZIP)
        else set(LEGACY_SEARCH_COLUMNS)
    )
    if search.has_entity_type_code:
        available_columns.add(ENTITY_TYPE_COLUMN)
    if search.has_address_score:
        available_columns.add(ADDRESS_SCORE_COLUMN)
        available_columns.add("confidence_score")
    if search.has_zip5_valid:
        available_columns.add(ZIP5_VALID_COLUMN)
    if search.has_source_count:
        available_columns.add(SOURCE_COUNT_COLUMN)
    return search.table_sql if used_columns <= available_columns else None


def nearby_source_filter_sql(
    minimum: int,
    address_table_sql: str,
    *,
    is_unified_geo: bool,
    use_inline_column: bool,
) -> str:
    """Filter min_address_sources inline when the active relation carries source_count."""
    from api.address_source_filter import address_source_filter_sql

    if not is_unified_geo:
        return "FALSE"
    if use_inline_column:
        return address_source_filter_sql("a", minimum)
    return (
        f"EXISTS (SELECT 1 FROM {address_table_sql} source_address "
        "WHERE source_address.location_key = a.location_key "
        f"AND {address_source_filter_sql('source_address', minimum)})"
    )


def canonical_cursor_extra_clause(
    extra_clause: str,
    minimum: int,
    address_table_sql: str,
    *,
    is_unified_geo: bool,
) -> str:
    """Keep custom-import cursor fingerprints stable across inline and EXISTS source-count filters."""
    if not minimum or not is_unified_geo:
        return extra_clause
    inline_prefix = "\n          AND " + nearby_source_filter_sql(
        minimum, address_table_sql, is_unified_geo=True, use_inline_column=True
    )
    if not extra_clause.startswith(inline_prefix):
        return extra_clause
    tail = extra_clause[len(inline_prefix) :]
    if tail and not tail.startswith("\n"):
        return extra_clause
    legacy_prefix = "\n          AND " + nearby_source_filter_sql(
        minimum, address_table_sql, is_unified_geo=True, use_inline_column=False
    )
    return legacy_prefix + tail


def prepare_nearby_projection_filters(
    extra_filters: list[str],
    address_table_sql: str,
    provider_search: ProviderGeoSearch | None,
    query_context: dict[str, object],
    callbacks_by_name: dict[str, object],
) -> tuple[bool, bool, int]:
    """Resolve active geo projections and prepend an inline or fallback min_address_sources clause."""
    minimum = int(query_context["minimum"])
    min_score = int(query_context["min_score"])
    if not minimum and not min_score:
        return False, False, 0
    scoped_relation_fn = callbacks_by_name["scoped_relation"]
    pre_extra = str(query_context["pre_extra_clause"])
    ilike_clause = str(query_context["ilike_clause"])
    has_network = scoped_relation_fn(address_table_sql, pre_extra, ilike_clause) is not None
    has_provider = not has_network and provider_geo_search_sql(provider_search, pre_extra, ilike_clause) is not None
    if not minimum:
        return has_network, has_provider, 0
    has_network_source = bool(callbacks_by_name["has_network_source_count"]()) if has_network else False
    use_inline = (
        has_network_source
        if has_network
        else (not has_provider or bool(provider_search and provider_search.has_source_count))
    )
    extra_filters.insert(
        0,
        nearby_source_filter_sql(
            minimum,
            address_table_sql,
            is_unified_geo=bool(query_context["is_unified_geo"]),
            use_inline_column=use_inline,
        ),
    )
    return has_network, has_provider, 1


async def request_geo_search(connection_scope, address_table_sql: str, **lookup):
    """Look up the projection for a read without a network scope on the unified address table."""
    from api.network_address_scope import current_network_address_scope
    from api.provider_list_sql import _is_unified_address_table

    if current_network_address_scope() is not None or not _is_unified_address_table(address_table_sql):
        return None
    async with connection_scope as connection:
        return await current_provider_geo_search(connection, **lookup)


async def resolve_nearby_taxonomy_arrays(
    session,
    taxonomy_conditions: str,
    parameters_by_name,
) -> tuple[list[int], list[str]] | None:
    """Resolve NUCC taxonomy predicates once in the active read snapshot for literal array planning."""
    if session is None or not callable(getattr(session, "execute", None)):
        return None
    statement = text(f"SELECT int_code, CAST(code AS text) AS code FROM mrf.nucc_taxonomy WHERE {taxonomy_conditions}")
    taxonomy_rows = (await session.execute(statement, dict(parameters_by_name))).all()
    int_codes = sorted({int(taxonomy_row[0]) for taxonomy_row in taxonomy_rows if taxonomy_row[0] is not None})
    codes = sorted({str(taxonomy_row[1]) for taxonomy_row in taxonomy_rows if taxonomy_row[1] is not None})
    return int_codes, codes


def nearby_candidate_limit(target_identities: int, *, is_projected_search: bool, is_continuation: bool) -> int:
    """Choose the initial candidate limit without over-hydrating projected geo pages."""
    if is_projected_search:
        return target_identities + min(max(target_identities // 10, 4), 16)
    return max((target_identities + 1) * 4, 16)


async def collect_nearby_page_rows(
    connection,
    nearby_query,
    query_parameters_by_name,
    initial_cursor,
    target_identities: int,
    options_by_name: dict[str, object],
    cursor_filter_fn,
    fetch_batch_fn,
) -> list[object]:
    """Collect enough KNN rows for one page with adaptive batch sizing on projected tables."""
    from dataclasses import replace

    from api.provider_geo_sql import nearby_batch_identities

    use_search_page = bool(options_by_name["use_search_page"])
    is_projected_search = bool(use_search_page and nearby_query.search_table_sql)
    candidate_limit = nearby_candidate_limit(
        target_identities,
        is_projected_search=is_projected_search,
        is_continuation=initial_cursor is not None,
    )
    query_for_batch = nearby_query if use_search_page else replace(nearby_query, search_table_sql=None)
    batch_cursor = initial_cursor
    collected_rows: list[object] = []
    collected_identities: set[tuple[int, str]] = set()
    for batch_number in range(100):
        remaining_identities = max(target_identities - len(collected_identities), 1)
        batch_limit = (
            candidate_limit
            if batch_number == 0 or not is_projected_search
            else nearby_candidate_limit(remaining_identities, is_projected_search=True, is_continuation=True)
        )
        cursor_clause, cursor_parameters_by_name = cursor_filter_fn(batch_cursor)
        batch_rows = await fetch_batch_fn(
            connection,
            query_for_batch,
            cursor_clause,
            {**query_parameters_by_name, **cursor_parameters_by_name, "limit": batch_limit},
            options_by_name,
            is_requested_continuation=initial_cursor is not None,
        )
        if not batch_rows:
            break
        collected_rows.extend(batch_rows)
        batch_identities, last_cursor = nearby_batch_identities(batch_rows)
        collected_identities.update(batch_identities)
        if len(collected_identities) >= target_identities:
            break
        if last_cursor is None or last_cursor == batch_cursor:
            break
        batch_cursor = last_cursor
    return collected_rows


def nearby_search_fields(
    network_search_sql,
    search: ProviderGeoSearch | None,
    *clauses: str,
    network_capabilities: dict[str, bool] | None = None,
) -> dict[str, object]:
    """Prefer the selected-network projection, then the all-address projection, else the address table."""
    search_table_sql = None if network_search_sql else provider_geo_search_sql(search, *clauses)
    if search is None or search_table_sql is None:
        field_by_name: dict[str, object] = {"search_table_sql": network_search_sql}
        if network_search_sql and network_capabilities:
            field_by_name.update(network_capabilities)
        return field_by_name
    return {
        "search_table_sql": search_table_sql,
        "search_provider_facts": True,
        "search_has_entity_type_code": search.has_entity_type_code,
        "search_has_address_score": search.has_address_score,
        "search_has_npi_index": search.has_npi_index,
        "search_has_zip5_valid": search.has_zip5_valid,
    }


@asynccontextmanager
async def nearest_first_pages(connection, search: ProviderGeoSearch | bool | None):
    """Read pages nearest-first; underestimated radius rows make a bitmap scan plus sort look cheaper."""
    if not search:
        yield
        return
    previous = (await connection.all(text("SELECT current_setting('enable_bitmapscan')")))[0][0]
    await connection.all(text("SELECT set_config('enable_bitmapscan', 'off', true)"))
    try:
        yield
    finally:
        await connection.all(text("SELECT set_config('enable_bitmapscan', :previous, true)"), previous=previous)
