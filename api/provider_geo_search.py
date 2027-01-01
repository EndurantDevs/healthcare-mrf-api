# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Choose the published all-address geo search projection for one nearby read."""

from __future__ import annotations

import logging
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any

from sqlalchemy import text

from db.plan_release_storage import storage_identifier, storage_relation
from process.provider_geo_search import (
    ADDRESS_SCORE_COLUMN,
    BUILD_LOCK_ID,
    ENTITY_TYPE_COLUMN,
    LAYOUT,
    LAYOUT_WITH_FACILITY_OWNERSHIP,
    LAYOUT_WITH_PRICING_INDEXES,
    LAYOUT_WITH_PUBLIC_ORIGIN,
    LAYOUT_WITH_SCORE,
    LAYOUT_WITH_SOURCE_COUNT,
    LAYOUT_WITH_ZIP,
    LAYOUT_WITH_ZIP_VALID,
    LEGACY_LAYOUT,
    LEGACY_SEARCH_COLUMNS,
    RETIRE_LOCK_ID,
    SEARCH_COLUMNS,
    SOURCE_COUNT_COLUMN,
    STATE_INDEX_SUFFIX,
    STATE_TABLE,
    TABLE_NAME_PATTERN,
    TELEHEALTH_ONLY_COLUMN,
    ZIP5_VALID_COLUMN,
    ZIP_INDEX_SUFFIX,
    geo_address_score_column_available,
    geo_entity_type_column_available,
    geo_npi_index_available,
    geo_office_key_columns_available,
    geo_source_count_column_available,
    geo_telehealth_only_column_available,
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
    has_zip_index: bool = False
    has_state_index: bool = False
    has_office_key: bool = False
    has_telehealth_only: bool = False

    @property
    def has_facility_ownership(self) -> bool:
        """Return True when the projection already suppresses overlapping facility_anchor rows."""
        return self.layout >= LAYOUT_WITH_FACILITY_OWNERSHIP

    @property
    def has_public_origin(self) -> bool:
        """Return True when the projection structurally excludes non-public row_origin rows."""
        return self.layout >= LAYOUT_WITH_PUBLIC_ORIGIN


def _provider_geo_search_from_record(schema: str, state_record) -> ProviderGeoSearch | None:
    table_name, layout, is_servable = state_record[:3]
    if not is_servable:
        if table_name not in _stale_tables_logged:
            _stale_tables_logged.add(table_name)
            logger.warning(
                "Provider geo search %s is not readable for the published inputs; reading addresses", table_name
            )
        return None
    if not isinstance(table_name, str) or not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError("provider_geo_search_table_invalid")

    def is_available(position: int, minimum_layout: int) -> bool:
        """Newer columns and indexes are optional on prior layouts."""
        return minimum_layout <= layout <= LAYOUT and len(state_record) > position and bool(state_record[position])

    return ProviderGeoSearch(
        f"{storage_identifier(schema)}.{table_name}",
        layout,
        has_entity_type_code=is_available(3, LAYOUT_WITH_ZIP),
        has_address_score=is_available(4, LAYOUT_WITH_SCORE),
        has_npi_index=is_available(5, LEGACY_LAYOUT),
        has_zip5_valid=is_available(6, LAYOUT_WITH_ZIP_VALID),
        has_source_count=is_available(7, LAYOUT_WITH_SOURCE_COUNT),
        has_zip_index=is_available(8, LAYOUT_WITH_PRICING_INDEXES),
        has_state_index=is_available(9, LAYOUT_WITH_PRICING_INDEXES),
        has_office_key=is_available(10, LAYOUT_WITH_PUBLIC_ORIGIN),
        has_telehealth_only=is_available(11, LAYOUT_WITH_PUBLIC_ORIGIN),
    )


async def current_provider_geo_search(
    connection, schema: str, *, include_service_locations: bool, require_current_inputs: bool = False
):
    """Nearby reads can use the previous generation during rebuild. Pricing requires matching inputs."""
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
                       s.layout BETWEEN :legacy_layout AND :layout
                       AND s.include_service_locations = :include_service_locations
                       AND COALESCE(has_table_privilege({relation}, 'SELECT'), false)
                       AND ((s.address_input = ({address_sql}) AND s.npi_input = ({npi_sql}))
                            OR (NOT :require_current_inputs AND ({address_sql}) IS NOT NULL
                                AND ({npi_sql}) IS NOT NULL AND {_REBUILDING}))
                       AS is_servable,
                       {geo_entity_type_column_available(relation)} AS has_entity_type_code,
                       {geo_address_score_column_available(relation)} AS has_address_score,
                       {geo_npi_index_available(relation)} AS has_npi_index,
                       {geo_zip5_valid_column_available(relation)} AS has_zip5_valid,
                       {geo_source_count_column_available(relation)} AS has_source_count,
                       {geo_npi_index_available(relation, ZIP_INDEX_SUFFIX)} AS has_zip_index,
                       {geo_npi_index_available(relation, STATE_INDEX_SUFFIX)} AS has_state_index,
                       ((s.address_input = ({address_sql}) AND s.npi_input = ({npi_sql}))
                        AND {geo_office_key_columns_available(relation)}) AS has_office_key,
                       {geo_telehealth_only_column_available(relation)} AS has_telehealth_only
                  FROM {state} AS s
                 WHERE s.is_current"""
        ),
        include_service_locations=include_service_locations,
        schema=schema,
        layout=LAYOUT,
        require_current_inputs=require_current_inputs,
        legacy_layout=LEGACY_LAYOUT,
    )
    return _provider_geo_search_from_record(schema, current_rows[0]) if current_rows else None


def usable_provider_geo_search_for_modality(
    search: ProviderGeoSearch | None,
    unified_cols: set[str] | frozenset[str] | None = None,
) -> ProviderGeoSearch | None:
    """Decline pre-modality geo projections lacking is_telehealth_only when physical filtering applies."""
    if search is None or search.has_telehealth_only:
        return search
    if not unified_cols or TELEHEALTH_ONLY_COLUMN in unified_cols:
        return None
    return search


def provider_geo_search_sql(search: ProviderGeoSearch | None, *clauses: str) -> str | None:
    """Use the projection only when every address-column predicate is one of its columns."""
    if search is None:
        return None
    used_columns = {quoted or unquoted.lower() for quoted, unquoted in _COLUMN_REFERENCE.findall(" ".join(clauses))}
    available_columns = (
        set(SEARCH_COLUMNS) if LAYOUT_WITH_ZIP <= search.layout <= LAYOUT else set(LEGACY_SEARCH_COLUMNS)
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
    if search.has_telehealth_only:
        available_columns.add(TELEHEALTH_ONLY_COLUMN)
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
    from api.provider_geo_claims_sql import rewrite_projected_claims_clause

    minimum = int(query_context["minimum"])
    scoped_relation_fn = callbacks_by_name["scoped_relation"]
    pre_extra = str(query_context["pre_extra_clause"])
    ilike_clause = str(query_context["ilike_clause"])
    claims_scope = query_context.get("claims_scope")
    has_network = scoped_relation_fn(address_table_sql, pre_extra, ilike_clause) is not None
    provider_pre_extra = rewrite_projected_claims_clause(pre_extra, claims_scope)
    has_provider = (
        not has_network and provider_geo_search_sql(provider_search, provider_pre_extra, ilike_clause) is not None
    )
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


def _has_scope_telehealth_only(scope: Any) -> bool:
    """Return True when an active network read scope manifest exposes is_telehealth_only."""
    manifest = getattr(scope, "manifest", None)
    address_columns = getattr(manifest, "address_columns", None)
    return bool(address_columns and TELEHEALTH_ONLY_COLUMN in address_columns)


async def _needs_telehealth_projection_column(connection: Any, schema: str) -> bool:
    """Fail closed when the unified address base carries is_telehealth_only or cannot be verified."""
    query_all = getattr(connection, "all", None)
    if not callable(query_all) or not schema:
        return True
    unified_relation = "to_regclass(format('%I.entity_address_unified', CAST(:schema AS text)))"
    try:
        modality_rows = await query_all(
            text(
                f"SELECT {unified_relation} IS NULL "
                f"OR {geo_telehealth_only_column_available(unified_relation)} "
                "AS requires_telehealth"
            ),
            schema=schema,
        )
    except Exception:
        logger.debug("Failing closed on pre-modality geo projection after base column probe error.", exc_info=True)
        return True
    return not modality_rows or modality_rows[0][0] is not False


async def _supports_base_modality(connection: Any, search: ProviderGeoSearch, scope: Any, schema: str) -> bool:
    """Allow pre-modality projections only while neither the scope nor unified base has is_telehealth_only."""
    if search.has_telehealth_only:
        return True
    if _has_scope_telehealth_only(scope):
        return False
    return not await _needs_telehealth_projection_column(connection, schema)


async def request_geo_search(connection_scope, address_table_sql: str, **lookup_by_name: Any):
    """Look up the projection for unscoped, live-base default managed, or live-base PO nearby reads."""
    from api.network_address_scope import current_network_address_scope
    from api.provider_list_sql import _is_unified_address_table

    scope = current_network_address_scope()
    if scope is not None:
        po_scope = getattr(scope, "provider_only", None)
        is_live_po = bool(po_scope is not None and po_scope.has_provider_only and po_scope.uses_live_base)
        compact_layout = getattr(getattr(scope, "manifest", None), "compact_layout", None)
        base_ref = getattr(compact_layout, "base", None)
        is_live_default = bool(
            compact_layout is not None
            and getattr(scope, "network_ids", None) is None
            and getattr(scope, "legacy_checksums", None) is None
            and compact_layout.custom is None
            and base_ref is not None
            and base_ref.schema_name == lookup_by_name.get("schema")
            and base_ref.table_name == "entity_address_unified"
            and _is_unified_address_table(address_table_sql)
        )
        if not is_live_po and not is_live_default:
            return None
        lookup_by_name = {**lookup_by_name, "require_current_inputs": True}
    elif not _is_unified_address_table(address_table_sql):
        return None
    async with connection_scope as connection:
        search = await current_provider_geo_search(connection, **lookup_by_name)
        if search is None or (scope is not None and not search.has_public_origin):
            return None
        schema_name = str(lookup_by_name.get("schema") or "")
        if not await _supports_base_modality(connection, search, scope, schema_name):
            return None
    return search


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


def nearby_candidate_limit(
    target_identities: int,
    *,
    is_projected_search: bool,
    is_continuation: bool,
    is_office_identity: bool = False,
) -> int:
    """Choose the initial candidate limit without over-hydrating projected geo pages."""
    if is_projected_search:
        if is_office_identity:
            return target_identities + min(max(target_identities // 4, 6), 24)
        return target_identities + min(max(target_identities // 10, 4), 16)
    return max((target_identities + 1) * 4, 16)


def _batch_row_limit(
    *,
    is_combined_po: bool,
    is_projected_search: bool,
    is_office_identity: bool,
    target_identities: int,
    remaining_identities: int,
    candidate_limit: int,
    batch_number: int,
) -> int:
    if is_combined_po:
        return target_identities
    if batch_number == 0 or not is_projected_search:
        return candidate_limit
    return nearby_candidate_limit(
        remaining_identities,
        is_projected_search=True,
        is_continuation=True,
        is_office_identity=is_office_identity,
    )


def _nearby_batch_progress(
    batch_rows: list[object],
    nearby_query: Any,
    *,
    is_office_identity: bool,
) -> tuple[set[tuple[int, str] | int], tuple[float, int, str] | None]:
    from api.provider_geo_sql import nearby_batch_identities

    batch_identities, last_cursor = nearby_batch_identities(batch_rows, use_office_identity=is_office_identity)
    if getattr(nearby_query, "count_distinct_npis", False):
        return {identity[0] for identity in batch_identities}, last_cursor
    return set(batch_identities), last_cursor


def _is_single_batch_po_query(nearby_query: Any) -> bool:
    """True when the query already deduplicates PO identities before LIMIT and is not in distinct-NPI fuzzy mode."""
    if getattr(nearby_query, "combined_po_branch", None) is not None:
        return True
    return (
        not getattr(nearby_query, "search_table_sql", None)
        and (
            getattr(nearby_query, "po_evidence_prefilter", None) is not None
            or getattr(nearby_query, "po_bbox_prefilter", None) is not None
        )
        and not getattr(nearby_query, "count_distinct_npis", False)
    )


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
    use_search_page = bool(options_by_name["use_search_page"])
    is_projected_search = bool(use_search_page and nearby_query.search_table_sql)
    is_office_identity = bool(getattr(nearby_query, "use_office_identity", False))
    candidate_limit = nearby_candidate_limit(
        target_identities,
        is_projected_search=is_projected_search,
        is_continuation=initial_cursor is not None,
        is_office_identity=is_office_identity,
    )
    is_single_batch_po = _is_single_batch_po_query(nearby_query)
    query_for_batch = nearby_query if use_search_page else replace(nearby_query, search_table_sql=None)
    options_by_name = {**options_by_name, "_name_probe_cache": {}}
    batch_cursor = initial_cursor
    collected_rows: list[object] = []
    collected_identities: set[tuple[int, str] | int] = set()
    for batch_number in range(6 if getattr(nearby_query, "count_distinct_npis", False) else 100):
        remaining_identities = max(target_identities - len(collected_identities), 1)
        batch_limit = _batch_row_limit(
            is_combined_po=is_single_batch_po,
            is_projected_search=is_projected_search,
            is_office_identity=is_office_identity,
            target_identities=target_identities,
            remaining_identities=remaining_identities,
            candidate_limit=candidate_limit,
            batch_number=batch_number,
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
        batch_identities, last_cursor = _nearby_batch_progress(
            batch_rows, nearby_query, is_office_identity=is_office_identity
        )
        collected_identities.update(batch_identities)
        if is_single_batch_po or len(collected_identities) >= target_identities:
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
        "search_has_office_key": search.has_office_key,
        **({"search_has_telehealth_only": True} if search.has_telehealth_only else {}),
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
    except BaseException:
        # `set_config(..., true)` is transaction-local and reverts automatically on rollback.
        # Do not issue another query on a potentially aborted transaction (for example after
        # statement_timeout), which would fail with InFailedSQLTransactionError and mask the error.
        raise
    else:
        await connection.all(text("SELECT set_config('enable_bitmapscan', :previous, true)"), previous=previous)
