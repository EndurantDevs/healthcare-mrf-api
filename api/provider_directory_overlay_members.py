# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Expand collapsed Provider Directory address-overlay member_record_ids at API read time."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sqlalchemy import text

from api.provider_directory_dataset_sql import (
    directory_current_dataset_ctes_sql,
    directory_location_status_sql,
    named_source_data_sql,
)
from api.provider_office_status import read_office_statuses
from api.provider_profile_snapshot import provider_directory_read_snapshot, provider_read_savepoint
from api.reader_metadata_cache import reader_metadata_get, reader_metadata_set
from process.provider_directory_address_overlay_collapse import (
    OVERLAY_MEMBER_COLUMN,
    extract_fhir_record_source_ids,
    member_array_sql,
    member_resource_id_sql,
)

LOGGER = logging.getLogger(__name__)
FHIR_RECORD_PREFIX = "provider_directory_fhir:"

# Keep the resource lookup tied to each overlay key so named dataset unions cannot scan history.
_OVERLAY_QUERY_TEMPLATE = """
        WITH {current_dataset_ctes_sql}, visible_current_datasets AS MATERIALIZED (
            SELECT dataset.*
              FROM current_datasets AS dataset
             WHERE TRUE{unified_watermark_filter}
        ), matched_overlays AS MATERIALIZED (
            SELECT overlay.* FROM {overlay_table_sql} AS overlay
             WHERE overlay.npi = ANY(:npis)
               AND EXISTS (SELECT 1 FROM visible_current_datasets)
               AND (CAST(:address_key AS uuid) IS NULL
                   OR overlay.address_key = CAST(:address_key AS uuid))
               {premise_filter}
        ), visible_overlay AS MATERIALIZED (
            SELECT overlay.*,{expanded_record_id_select} source.canonical_api_base,
                   current_resource.payload_json,
                   COALESCE(current_resource.is_visible, FALSE) AS is_visible
              FROM matched_overlays AS overlay
              JOIN {schema}.provider_directory_source AS source ON source.source_id = overlay.source_id
              JOIN visible_current_datasets AS dataset
                ON dataset.endpoint_id = source.endpoint_id AND dataset.run_id = overlay.last_seen_run_id{member_unnest_join}
         LEFT JOIN LATERAL (
                  SELECT TRUE AS is_visible,
                         CASE
                             WHEN overlay.resource_type = 'PractitionerRole' THEN resource.payload_json::jsonb
                             ELSE NULL::jsonb
                         END AS payload_json
                    FROM {schema}.provider_directory_dataset_resource AS resource
                   WHERE resource.dataset_id = dataset.dataset_id
                     AND resource.resource_type = overlay.resource_type
                     AND resource.resource_id = {member_resource_id_expr}
                   OFFSET 0
              ) AS current_resource ON true
        )
        SELECT
            npi,
            'practice'::varchar AS type,
            first_line,
            second_line,
            city_name,
            state_name,
            state_code,
            postal_code,
            country_code,
            telephone_number,
            fax_number,
            phone_number,
            fax_number_digits,
            {formatted_address_select},
            {lat_select},
            {long_select},
            address_key,
            {premise_select},
            address_precision,
            {telehealth_only_select},
            ARRAY['provider_directory_fhir']::varchar[] AS address_sources,
            ARRAY_AGG(DISTINCT overlay.{record_id_column} ORDER BY overlay.{record_id_column})
                FILTER (WHERE overlay.is_visible)::varchar[] AS source_record_ids,
            COUNT(DISTINCT overlay.source_id) FILTER (WHERE overlay.is_visible)::integer AS source_count,
            COUNT(DISTINCT COALESCE(NULLIF(overlay.canonical_api_base, ''), overlay.source_id))
                FILTER (WHERE overlay.is_visible)::integer AS independent_source_count,
            (COUNT(DISTINCT COALESCE(NULLIF(overlay.canonical_api_base, ''), overlay.source_id))
                FILTER (WHERE overlay.is_visible) > 1)::boolean AS multi_source_confirmed,
            CASE
                WHEN ({location_status_select}) = 'active' THEN 'active'::varchar
                WHEN BOOL_OR(NOT overlay.is_visible) THEN 'unknown'::varchar
                ELSE ({location_status_select})
            END AS location_status,
            BOOL_OR(NOT overlay.is_visible) AS _has_missing_collapsed_member,
            MAX(source_updated_at) FILTER (WHERE overlay.is_visible) AS updated_at
          FROM visible_overlay AS overlay
      GROUP BY
            npi, first_line, second_line, city_name, state_name, state_code,
            postal_code, country_code, telephone_number, fax_number, phone_number,
            fax_number_digits, address_key, address_precision{coordinate_group_by}{premise_group_by}
        HAVING BOOL_OR(overlay.is_visible)
      ORDER BY first_line NULLS LAST, city_name NULLS LAST, address_key;
"""


@dataclass(frozen=True)
class OverlayQuerySpec:
    """SQL projection fragments for the current-resource address overlay query."""

    schema: str
    overlay_table_sql: str
    editions: Sequence[Any]
    premise_select: str
    premise_filter: str
    premise_group_by: str
    lat_select: str
    long_select: str
    coordinate_group_by: str
    formatted_address_select: str
    unified_watermark_filter: str


@dataclass(frozen=True)
class StatusQueryRunner:
    """Database and query-builder callbacks for location-status lookups."""

    database: Any
    execute_stmt: Callable[..., Any]
    resolve_editions: Callable[..., Any]
    prune_editions: Callable[..., Any]
    build_status_query: Callable[..., Any]
    read_snapshot: Callable[..., Any] = provider_directory_read_snapshot
    read_savepoint: Callable[..., Any] = provider_read_savepoint


def build_provider_directory_overlay_query_sql(
    query_spec: OverlayQuerySpec,
    overlay_columns: set[str],
    *,
    has_member_record_ids: bool | None = None,
) -> str:
    """Build the current-resource overlay query, unnesting member_record_ids when available."""
    has_member_ids = (
        OVERLAY_MEMBER_COLUMN in overlay_columns if has_member_record_ids is None else has_member_record_ids
    )
    if has_member_ids:
        expanded_record_id_select = " member.source_record_id::varchar AS expanded_source_record_id,"
        member_unnest_join = (
            f"\n              CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(source_record_id)"
        )
        member_resource_id_expr = member_resource_id_sql("overlay", "member.source_record_id")
        record_id_column = "expanded_source_record_id"
    else:
        expanded_record_id_select = ""
        member_unnest_join = ""
        member_resource_id_expr = "overlay.resource_id"
        record_id_column = "source_record_id"
    telehealth_only_select = (
        "COALESCE(BOOL_AND(COALESCE(overlay.is_telehealth_only, false)) "
        "FILTER (WHERE overlay.is_visible), false)::boolean AS is_telehealth_only"
        if "is_telehealth_only" in overlay_columns
        else "false::boolean AS is_telehealth_only"
    )
    rendered_sql = _OVERLAY_QUERY_TEMPLATE.format(
        schema=query_spec.schema,
        current_dataset_ctes_sql=directory_current_dataset_ctes_sql(query_spec.schema),
        overlay_table_sql=query_spec.overlay_table_sql,
        premise_filter=query_spec.premise_filter,
        unified_watermark_filter=query_spec.unified_watermark_filter,
        expanded_record_id_select=expanded_record_id_select,
        member_unnest_join=member_unnest_join,
        member_resource_id_expr=member_resource_id_expr,
        record_id_column=record_id_column,
        formatted_address_select=query_spec.formatted_address_select,
        lat_select=query_spec.lat_select,
        long_select=query_spec.long_select,
        premise_select=query_spec.premise_select,
        telehealth_only_select=telehealth_only_select,
        location_status_select=directory_location_status_sql(
            "overlay.payload_json", resource_type_sql="overlay.resource_type"
        ),
        coordinate_group_by=query_spec.coordinate_group_by,
        premise_group_by=query_spec.premise_group_by,
    )
    return named_source_data_sql(rendered_sql, query_spec.schema, query_spec.editions, plan_scalars=False)


OVERLAY_TELEHEALTH_COLUMN = "is_telehealth_only"


def _is_undefined_overlay_column_error(error: Exception, column_name: str) -> bool:
    """Return true when PostgreSQL reports that an optional overlay column does not exist yet."""
    has_pgcode = False
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if not pgcode:
            continue
        has_pgcode = True
        driver_error = getattr(candidate, "orig", None) or candidate
        driver_message = str(driver_error).split("[SQL:", 1)[0].lower()
        if pgcode == "42703" and column_name in driver_message:
            return True
    if has_pgcode:
        return False
    original = getattr(error, "orig", None) or getattr(error, "__cause__", None) or error
    message = str(original).split("[SQL:", 1)[0].lower()
    return column_name in message and "does not exist" in message


def is_undefined_member_column_error(error: Exception) -> bool:
    """Return true when PostgreSQL reports that member_record_ids does not exist yet."""
    return _is_undefined_overlay_column_error(error, OVERLAY_MEMBER_COLUMN)


def is_undefined_telehealth_column_error(error: Exception) -> bool:
    """Return true when PostgreSQL reports that is_telehealth_only does not exist yet."""
    return _is_undefined_overlay_column_error(error, OVERLAY_TELEHEALTH_COLUMN)


def collect_fhir_record_ids(addresses: Sequence[Any]) -> list[str]:
    """Collect distinct Provider Directory FHIR record IDs from address mappings."""
    collected_ids: list[str] = []
    seen_ids: set[str] = set()
    for address in addresses or ():
        if not isinstance(address, Mapping):
            continue
        raw_ids = address.get("source_record_ids")
        if not raw_ids:
            continue
        candidates = raw_ids if isinstance(raw_ids, (list, tuple, set)) else [raw_ids]
        for raw_record_id in candidates:
            record_id = str(raw_record_id or "").strip()
            if not record_id.startswith(FHIR_RECORD_PREFIX) or record_id in seen_ids:
                continue
            seen_ids.add(record_id)
            collected_ids.append(record_id)
    return collected_ids


def _expand_record_id_list(
    raw_ids: Any,
    members_by_representative: Mapping[str, Sequence[str]],
) -> list[Any] | None:
    """Expand one source_record_ids container in place; return None if unchanged."""
    if not raw_ids:
        return None
    candidates = raw_ids if isinstance(raw_ids, (list, tuple, set)) else [raw_ids]
    expanded_ids: list[Any] = []
    seen_ids: set[str] = set()
    has_expansion = False
    for raw_record_id in candidates:
        record_id = str(raw_record_id or "").strip()
        if not record_id:
            continue
        member_ids = members_by_representative.get(record_id)
        if member_ids:
            if len(member_ids) > 1 or tuple(member_ids) != (record_id,):
                has_expansion = True
            for member_id in member_ids:
                normalized_member = str(member_id or "").strip()
                if normalized_member and normalized_member not in seen_ids:
                    seen_ids.add(normalized_member)
                    expanded_ids.append(normalized_member)
        elif record_id not in seen_ids:
            seen_ids.add(record_id)
            expanded_ids.append(raw_record_id)
    return expanded_ids if has_expansion else None


def expand_record_id_list(
    raw_ids: Any,
    members_by_representative: Mapping[str, Sequence[str]],
) -> Any:
    """Return a non-mutating expanded list of record IDs, or raw_ids when nothing expanded."""
    if not members_by_representative:
        return raw_ids
    expanded_ids = _expand_record_id_list(raw_ids, members_by_representative)
    return expanded_ids if expanded_ids is not None else raw_ids


def expand_address_record_ids(
    addresses: Sequence[Any],
    members_by_representative: Mapping[str, Sequence[str]],
) -> None:
    """Replace collapsed representative IDs in each address's source_record_ids with full members."""
    if not members_by_representative:
        return
    for address in addresses or ():
        if not isinstance(address, dict):
            continue
        expanded_ids = _expand_record_id_list(address.get("source_record_ids"), members_by_representative)
        if expanded_ids is not None:
            address["source_record_ids"] = expanded_ids


def _parse_member_lookup_rows(query_result: Any) -> dict[str, list[str]]:
    members_by_representative: dict[str, list[str]] = {}
    for lookup_row in query_result.all():
        mapping = getattr(lookup_row, "_mapping", lookup_row)
        rep_id = str(mapping["source_record_id"] or "").strip()
        raw_members = mapping[OVERLAY_MEMBER_COLUMN]
        if not rep_id or not raw_members:
            continue
        cleaned_members = [str(member_id).strip() for member_id in raw_members if str(member_id or "").strip()]
        if cleaned_members:
            members_by_representative[rep_id] = cleaned_members
    return members_by_representative


def _is_verified_reader_session(session: Any) -> bool:
    session_info = getattr(session, "info", None)
    return isinstance(session_info, dict) and session_info.get("api_reader_verified") is True


def has_cached_overlay_member_column(
    overlay_cache_key: str,
    session: Any = None,
) -> bool:
    """Return False when this pinned reader session already observed 42703 for member_record_ids."""
    if _is_verified_reader_session(session):
        hit_flag, reader_has_column = reader_metadata_get(session, "npi_overlay_has_member_ids", overlay_cache_key)
        if hit_flag:
            return bool(reader_has_column)
    return True


def has_cached_overlay_telehealth_column(
    overlay_cache_key: str,
    session: Any = None,
) -> bool:
    """Return False when this pinned reader session already observed 42703 for is_telehealth_only."""
    if _is_verified_reader_session(session):
        hit_flag, reader_has_column = reader_metadata_get(session, "npi_overlay_has_telehealth_only", overlay_cache_key)
        if hit_flag:
            return bool(reader_has_column)
    return True


@dataclass(frozen=True)
class MatchCandidateRunner:
    """Query builder and database callbacks for match-candidate phone fallback."""

    overlay_cache_key: str
    fallback_columns: Any
    resolve_columns: Callable[..., Any]
    build_query: Callable[..., tuple[Any, dict[str, Any]]]
    match_clinicians: Callable[..., Any]
    execute_query: Callable[..., Any]


def is_cached_overlay_member_column_present(
    overlay_cache_key: str,
    session: Any,
    fallback_columns: Any,
    resolve_columns: Any,
) -> bool:
    """Check cached overlay column metadata without issuing an extra catalog query."""
    if not has_cached_overlay_member_column(overlay_cache_key, session):
        return False
    overlay_columns = resolve_columns(overlay_cache_key, session, reader_metadata_get, fallback_columns)
    return (not overlay_columns) or (OVERLAY_MEMBER_COLUMN in overlay_columns)


def is_cached_overlay_telehealth_column_present(
    overlay_cache_key: str,
    session: Any,
    fallback_columns: Any,
    resolve_columns: Any,
) -> bool:
    """Fail closed on cold cache so overlay phone queries exclude telehealth-only rows unless absent."""
    if not has_cached_overlay_telehealth_column(overlay_cache_key, session):
        return False
    overlay_columns = resolve_columns(overlay_cache_key, session, reader_metadata_get, fallback_columns)
    return (not overlay_columns) or (OVERLAY_TELEHEALTH_COLUMN in overlay_columns)


def make_list_phone_filter(
    base_filter_by_name: dict[str, Any],
    *,
    is_phone_query: bool,
    overlay_cache_key: str,
    fallback_columns: Any,
    resolve_columns: Any,
    session: Any = None,
) -> tuple[dict[str, Any], Callable[[Callable[[], Any]], Any]]:
    """Build list_providers phone filter state and its 42703 fallback query runner."""
    phone_filter_by_name = {
        **base_filter_by_name,
        "has_member_record_ids": is_cached_overlay_member_column_present(
            overlay_cache_key,
            session,
            fallback_columns,
            resolve_columns,
        ),
        "has_overlay_telehealth_only": is_cached_overlay_telehealth_column_present(
            overlay_cache_key,
            session,
            fallback_columns,
            resolve_columns,
        ),
    }
    runner = make_phone_query_runner(
        is_phone_query=is_phone_query,
        overlay_cache_key=overlay_cache_key,
        state_by_name=phone_filter_by_name,
        flag_key="has_member_record_ids",
        telehealth_flag_key="has_overlay_telehealth_only",
        session=session,
    )
    return phone_filter_by_name, runner


def make_phone_query_runner(
    *,
    is_phone_query: bool,
    overlay_cache_key: str,
    state_by_name: dict[str, Any],
    flag_key: str,
    telehealth_flag_key: str | None = None,
    session: Any = None,
) -> Callable[[Callable[[], Any]], Any]:
    """Return an async runner that retries phone-filter SQL without missing optional overlay columns."""

    async def _run(run_attempt: Callable[[], Any]) -> Any:
        if not is_phone_query:
            return await run_attempt()
        return await retry_without_overlay_member_column(
            run_attempt,
            overlay_cache_key=overlay_cache_key,
            state_by_name=state_by_name,
            flag_key=flag_key,
            telehealth_flag_key=telehealth_flag_key,
            session=session,
        )

    return _run


async def execute_match_candidates_with_overlay_fallback(
    params_by_name: dict[str, Any],
    runner: MatchCandidateRunner,
    *,
    session: Any = None,
) -> tuple[Any, Any]:
    """Execute match-candidate lookup with cached overlay column detection and 42703 phone retry."""
    active_param_by_name = dict(params_by_name)
    has_phone = bool(active_param_by_name.get("phone_digits"))
    if has_phone and "_has_overlay_member_record_ids" not in active_param_by_name:
        active_param_by_name["_has_overlay_member_record_ids"] = is_cached_overlay_member_column_present(
            runner.overlay_cache_key,
            session,
            runner.fallback_columns,
            runner.resolve_columns,
        )
    if has_phone and "_has_overlay_telehealth_only" not in active_param_by_name:
        active_param_by_name["_has_overlay_telehealth_only"] = is_cached_overlay_telehealth_column_present(
            runner.overlay_cache_key,
            session,
            runner.fallback_columns,
            runner.resolve_columns,
        )

    async def _attempt() -> tuple[Any, Any]:
        if active_param_by_name.get("clinician_name") is not None:
            scan, bindings = runner.build_query(active_param_by_name, name_page=True)
            rules_by_npi = await runner.match_clinicians(
                active_param_by_name, scan, bindings, session, runner.execute_query
            )
            if not rules_by_npi:
                return None, rules_by_npi
            query, query_params = runner.build_query(active_param_by_name, matched_npis=rules_by_npi)
            return await runner.execute_query(query, query_params, session), rules_by_npi
        query, query_params = runner.build_query(active_param_by_name)
        return await runner.execute_query(query, query_params, session), None

    run_attempt = make_phone_query_runner(
        is_phone_query=has_phone,
        overlay_cache_key=runner.overlay_cache_key,
        state_by_name=active_param_by_name,
        flag_key="_has_overlay_member_record_ids",
        telehealth_flag_key="_has_overlay_telehealth_only",
        session=session,
    )
    return await run_attempt(_attempt)


async def retry_without_overlay_member_column(
    run_attempt: Callable[[], Any],
    *,
    overlay_cache_key: str,
    state_by_name: dict[str, Any],
    flag_key: str,
    telehealth_flag_key: str | None = None,
    session: Any = None,
) -> Any:
    """Retry a phone-filter query without missing optional overlay columns on SQLSTATE 42703."""
    use_savepoint = session is not None and callable(getattr(session, "begin_nested", None))
    for _ in range(3):
        try:
            async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
                return await run_attempt()
        except Exception as exc:
            if bool(state_by_name.get(flag_key, True)) and is_undefined_member_column_error(exc):
                mark_overlay_member_column_absent(overlay_cache_key, session)
                state_by_name[flag_key] = False
                continue
            if (
                telehealth_flag_key is not None
                and bool(state_by_name.get(telehealth_flag_key, True))
                and is_undefined_telehealth_column_error(exc)
            ):
                mark_overlay_telehealth_column_absent(overlay_cache_key, session)
                state_by_name[telehealth_flag_key] = False
                continue
            raise
    raise RuntimeError("Overlay phone retry loop exhausted")


def mark_overlay_member_column_absent(overlay_cache_key: str, session: Any = None) -> None:
    """Cache missing member_record_ids strictly within a verified reader snapshot."""
    if _is_verified_reader_session(session):
        reader_metadata_set(session, "npi_overlay_has_member_ids", overlay_cache_key, False)


def mark_overlay_telehealth_column_absent(overlay_cache_key: str, session: Any = None) -> None:
    """Cache missing is_telehealth_only strictly within a verified reader snapshot."""
    if _is_verified_reader_session(session):
        reader_metadata_set(session, "npi_overlay_has_telehealth_only", overlay_cache_key, False)


async def execute_overlay_query_with_fallback(
    *,
    execute_stmt: Callable[..., Any],
    build_overlay_sql: Callable[..., str],
    overlay_cache_key: str,
    params_by_name: dict[str, Any],
    session: Any = None,
) -> Any:
    """Run current overlay detail SQL independently of column cache, falling back on missing member column."""
    has_member_ids = has_cached_overlay_member_column(overlay_cache_key, session)
    use_savepoint = session is not None and callable(getattr(session, "begin_nested", None))
    query_sql = build_overlay_sql(has_member_record_ids=has_member_ids)
    try:
        async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
            return await execute_stmt(text(query_sql), session=session, params=params_by_name)
    except Exception as exc:
        if not has_member_ids or not is_undefined_member_column_error(exc):
            raise
        mark_overlay_member_column_absent(overlay_cache_key, session)
        fallback_sql = build_overlay_sql(has_member_record_ids=False)
        async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
            return await execute_stmt(text(fallback_sql), session=session, params=params_by_name)


async def execute_geo_evidence_with_fallback(
    *,
    execute_stmt: Callable[..., Any],
    build_geo_sql: Callable[..., str],
    schema: str,
    overlay_cache_key: str,
    editions: Sequence[Any],
    params_by_name: dict[str, Any],
    session: Any = None,
) -> Any:
    """Run current geo corroboration with automatic fallback if member_record_ids is absent."""
    has_member_ids = has_cached_overlay_member_column(overlay_cache_key, session)
    use_savepoint = session is not None and callable(getattr(session, "begin_nested", None))
    query_sql = build_geo_sql() if has_member_ids else build_geo_sql(has_member_record_ids=False)
    try:
        async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
            return await execute_stmt(
                text(named_source_data_sql(query_sql, schema, editions)),
                session=session,
                params=params_by_name,
            )
    except Exception as exc:
        if not has_member_ids or not is_undefined_member_column_error(exc):
            raise
        mark_overlay_member_column_absent(overlay_cache_key, session)
        fallback_sql = build_geo_sql(has_member_record_ids=False)
        async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
            return await execute_stmt(
                text(named_source_data_sql(fallback_sql, schema, editions)),
                session=session,
                params=params_by_name,
            )


async def fetch_location_statuses_with_fallback(
    runner: StatusQueryRunner,
    *,
    schema: str,
    overlay_table_sql: str,
    normalized_record_ids: list[str],
    offices: Sequence[Any],
    session: Any = None,
    use_request_session: bool = False,
) -> dict[str, str]:
    """Run location_status_query with automatic fallback when member_record_ids is absent."""
    use_passed_session = use_request_session and session is not None
    has_member_ids = has_cached_overlay_member_column(overlay_table_sql, session)
    for try_member_ids in (True, False) if has_member_ids else (False,):
        try:
            async with (
                runner.read_snapshot(runner.database, session, reuse=use_passed_session) as status_session,
                runner.read_savepoint(status_session)
                if use_passed_session or _is_verified_reader_session(status_session)
                else contextlib.nullcontext(),
            ):
                editions = runner.prune_editions(
                    await runner.resolve_editions(status_session, schema), normalized_record_ids
                )
                can_prune_sources = extract_fhir_record_source_ids(normalized_record_ids) is not None
                status_options_by_name: dict[str, Any] = {"editions": editions}
                if not try_member_ids:
                    status_options_by_name["has_member_record_ids"] = False
                if can_prune_sources:
                    status_options_by_name["prune_source_ids"] = True
                status_query = runner.build_status_query(schema, overlay_table_sql, **status_options_by_name)
                return await read_office_statuses(
                    runner.execute_stmt, status_session, status_query, normalized_record_ids, offices
                )
        except Exception as exc:
            if not try_member_ids or not is_undefined_member_column_error(exc):
                raise
            mark_overlay_member_column_absent(overlay_table_sql, session)
    return {}


def _member_expansion_sql(
    overlay_table_sql: str,
    schema: str | None,
    editions: Sequence[Any],
    *,
    prune_source_ids: bool = False,
) -> str:
    """Build the PK lookup expanding collapsed members filtered to current dataset resources."""
    source_filter = "AND overlay.source_id = ANY(:overlay_source_ids) " if prune_source_ids else ""
    if not schema:
        plain_source_filter = "AND source_id = ANY(:overlay_source_ids) " if prune_source_ids else ""
        return (
            f"SELECT source_record_id, {OVERLAY_MEMBER_COLUMN} "
            f"FROM {overlay_table_sql} "
            f"WHERE source_record_id = ANY(:source_record_ids) "
            f"{plain_source_filter}"
            f"AND {OVERLAY_MEMBER_COLUMN} IS NOT NULL"
        )
    member_res_expr = member_resource_id_sql("matched", "member.source_record_id")
    query_sql = (
        f"WITH {directory_current_dataset_ctes_sql(schema)}, matched AS MATERIALIZED ("
        "SELECT overlay.source_record_id, overlay.source_id, overlay.last_seen_run_id, "
        f"overlay.resource_type, overlay.resource_id, overlay.{OVERLAY_MEMBER_COLUMN} "
        f"FROM {overlay_table_sql} AS overlay "
        "WHERE overlay.source_record_id = ANY(:source_record_ids) "
        f"{source_filter}"
        f"AND overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL"
        ") "
        "SELECT matched.source_record_id, "
        f"ARRAY_AGG(DISTINCT member.source_record_id ORDER BY member.source_record_id)::varchar[] "
        f"AS {OVERLAY_MEMBER_COLUMN} "
        "FROM matched "
        f"JOIN {schema}.provider_directory_source AS source ON source.source_id = matched.source_id "
        "JOIN current_datasets AS dataset "
        "ON dataset.endpoint_id = source.endpoint_id AND dataset.run_id = matched.last_seen_run_id "
        f"CROSS JOIN LATERAL unnest(matched.{OVERLAY_MEMBER_COLUMN}) AS member(source_record_id) "
        "JOIN LATERAL ("
        f"SELECT 1 FROM {schema}.provider_directory_dataset_resource AS dataset_resource "
        "WHERE dataset_resource.dataset_id = dataset.dataset_id "
        "AND dataset_resource.resource_type = matched.resource_type "
        f"AND dataset_resource.resource_id = {member_res_expr} "
        "LIMIT 1"
        ") AS membership ON true "
        "GROUP BY matched.source_record_id"
    )
    return named_source_data_sql(query_sql, schema, editions, plan_scalars=False)


async def expand_overlay_members_for_request(
    addresses: Sequence[Any],
    *,
    execute_stmt: Callable[..., Any],
    resolve_editions: Callable[..., Any],
    prune_editions: Callable[..., Any],
    overlay_cache_key: str,
    schema: str,
    session: Any = None,
) -> dict[str, list[str]]:
    """Expand collapsed representative IDs using the request's cached column state and editions."""
    has_member_column = has_cached_overlay_member_column(overlay_cache_key, session)
    fhir_ids = collect_fhir_record_ids(addresses) if has_member_column else []
    if not fhir_ids:
        return {}
    editions = prune_editions(await resolve_editions(session, schema), fhir_ids) if session is not None else ()
    return await expand_member_record_ids(
        addresses,
        execute_stmt=execute_stmt,
        overlay_table_sql=overlay_cache_key,
        schema=schema,
        editions=editions,
        session=session,
        has_member_column=has_member_column,
        on_missing_column=lambda: mark_overlay_member_column_absent(overlay_cache_key, session),
    )


async def expand_member_record_ids(
    addresses: Sequence[Any],
    *,
    execute_stmt: Callable[..., Any],
    overlay_table_sql: str,
    schema: str | None = None,
    editions: Sequence[Any] = (),
    session: Any = None,
    has_member_column: bool = True,
    on_missing_column: Callable[[], None] | None = None,
) -> dict[str, list[str]]:
    """Expand collapsed representative source_record_ids to current-dataset members."""
    if not has_member_column:
        return {}
    fhir_record_ids = collect_fhir_record_ids(addresses)
    if not fhir_record_ids:
        return {}
    sorted_record_ids = sorted(fhir_record_ids)
    overlay_source_ids = extract_fhir_record_source_ids(sorted_record_ids)
    params_by_name: dict[str, Any] = {"source_record_ids": sorted_record_ids}
    if overlay_source_ids is not None:
        params_by_name["overlay_source_ids"] = list(overlay_source_ids)
    statement = text(
        _member_expansion_sql(
            overlay_table_sql,
            schema,
            editions,
            prune_source_ids=overlay_source_ids is not None,
        )
    )
    use_savepoint = session is not None and callable(getattr(session, "begin_nested", None))
    try:
        async with provider_read_savepoint(session) if use_savepoint else contextlib.nullcontext():
            lookup_result = await execute_stmt(
                statement,
                session=session,
                params=params_by_name,
            )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        if is_undefined_member_column_error(exc):
            if on_missing_column is not None:
                on_missing_column()
            return {}
        raise
    members_by_representative = _parse_member_lookup_rows(lookup_result)
    expand_address_record_ids(addresses, members_by_representative)
    return members_by_representative
