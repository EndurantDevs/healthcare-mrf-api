# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider directory address overlay and conservative per-location status helpers."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import sanic.exceptions

from api.npi import npi_endpoint
from api.provider_directory_overlay_members import OverlayQuerySpec, StatusQueryRunner


async def _provider_directory_address_overlay_serving_identity(*, session: Any = None) -> str | None:
    """Return logical publication identities for both address-serving families used by caches."""
    from api.provider_directory_overlay_identity import read_address_overlay_serving_identity

    ep = npi_endpoint()
    return await read_address_overlay_serving_identity(
        execute_stmt=ep._execute_stmt,
        schema_cache_key=ep._schema_cache_key,
        overlay_artifact_name=ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        overlay_available=ep.snapshot_relation_available(
            ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
        ),
        unified_available=ep.snapshot_relation_available(ep._schema_cache_key(ep.EntityAddressUnified.__tablename__)),
        overlay_state_available=ep.snapshot_relation_available(ep._schema_cache_key("address_alias_artifact_state_v1")),
        session=session,
    )


def _overlay_coordinate_sql(overlay_columns: set[str]) -> tuple[str, str, str]:
    lat_select = "lat" if "lat" in overlay_columns else "NULL::numeric AS lat"
    long_select = "long" if "long" in overlay_columns else "NULL::numeric AS long"
    coordinate_group_by = ", lat, long" if {"lat", "long"}.issubset(overlay_columns) else ""
    return lat_select, long_select, coordinate_group_by


def _overlay_formatted_address_sql(overlay_columns: set[str]) -> str:
    """Select a persisted overlay label without doing request-time rendering."""
    if "formatted_address" not in overlay_columns:
        return "NULL::varchar AS formatted_address"
    return "MAX(NULLIF(BTRIM(formatted_address), ''))::varchar AS formatted_address"


def _overlay_premise_key_sql(
    overlay_columns: set[str],
) -> tuple[str, str, str]:
    """Return select, predicate, and grouping SQL for stored premise keys."""
    if "premise_key" not in overlay_columns:
        return (
            "NULL::uuid AS premise_key",
            "AND CAST(:address_site_key AS uuid) IS NULL",
            "",
        )
    return (
        "premise_key",
        """AND (
                   CAST(:address_site_key AS uuid) IS NULL
                   OR overlay.premise_key = CAST(:address_site_key AS uuid)
               )""",
        ", premise_key",
    )


def _overlay_location_status_sql() -> str:
    """Return the current-resource location-status aggregate."""
    ep = npi_endpoint()
    return ep._provider_directory_location_status_sql(
        "overlay.payload_json",
        resource_type_sql="overlay.resource_type",
    )


async def _should_exclude_superseded_overlay_datasets(*, session: Any = None) -> bool:
    """Fence live overlay rows behind the unified address watermark when serving unified rows."""
    ep = npi_endpoint()
    if not ep._is_unified_address_serving_requested():
        return False
    if not await ep._is_table_available(ep.EntityAddressUnified.__tablename__, session=session):
        return False
    if not await ep._is_table_available("entity_address_result_generation", session=session):
        return False
    generation_columns = await ep._table_columns("entity_address_result_generation", session=session)
    return {"singleton", "published_at"} <= generation_columns


def _provider_directory_overlay_query_sql(
    overlay_columns: set[str],
    editions: Any = (),
    *,
    exclude_superseded_by_unified: bool = False,
    has_member_record_ids: bool | None = None,
) -> str:
    """Build the current-resource provider-directory address overlay query."""
    ep = npi_endpoint()
    lat_select, long_select, coordinate_group_by = ep._overlay_coordinate_sql(overlay_columns)
    premise_select, premise_filter, premise_group_by = ep._overlay_premise_key_sql(overlay_columns)
    schema = ep._runtime_db_schema()
    return ep.build_provider_directory_overlay_query_sql(
        OverlayQuerySpec(
            schema=schema,
            overlay_table_sql=ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
            editions=editions,
            premise_select=premise_select,
            premise_filter=premise_filter,
            premise_group_by=premise_group_by,
            lat_select=lat_select,
            long_select=long_select,
            coordinate_group_by=coordinate_group_by,
            formatted_address_select=ep._overlay_formatted_address_sql(overlay_columns),
            unified_watermark_filter=ep._overlay_unified_watermark_filter_sql(
                schema,
                exclude_superseded_by_unified=exclude_superseded_by_unified,
            ),
        ),
        overlay_columns,
        has_member_record_ids=has_member_record_ids,
    )


async def _expand_overlay_member_record_ids(addresses: Sequence[Any], *, session: Any = None) -> None:
    """Expand collapsed representative source_record_ids to current-dataset members."""
    ep = npi_endpoint()
    await ep.expand_overlay_members_for_request(
        addresses,
        execute_stmt=ep._execute_stmt,
        resolve_editions=ep._named_directory_editions,
        prune_editions=ep.prune_editions_for_fhir_ids,
        overlay_cache_key=ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        schema=ep._runtime_db_schema(),
        session=session,
    )


def _provider_directory_location_status_sql(payload_sql: str, *, resource_type_sql: str) -> str:
    ep = npi_endpoint()
    return ep.directory_location_status_sql(payload_sql, resource_type_sql=resource_type_sql)


async def _fetch_provider_directory_address_overlay_map(
    npis: Sequence[int],
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    """Fetch current FHIR address evidence for many NPIs in one query."""
    ep = npi_endpoint()
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis or not await ep._is_table_available(
        ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, session=session
    ):
        return {}
    if not all(
        [
            await ep._is_table_available(table_name, session=session)
            for table_name in ep.PROVIDER_DIRECTORY_VISIBILITY_TABLES
        ]
    ):
        return {}
    overlay_columns = await ep._table_columns(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE, session=session)
    exclude_superseded_by_unified = await ep._should_exclude_superseded_overlay_datasets(session=session)
    schema = ep._runtime_db_schema()
    editions = await ep._named_directory_editions(session, schema) if session is not None else ()
    editions = await ep.prune_editions_for_overlay_npis(
        ep._execute_stmt,
        ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE),
        editions,
        unique_npis,
        session=session,
        unified_schema=schema if exclude_superseded_by_unified else None,
    )
    if editions is None:
        return {}
    overlay_cache_key = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    overlay_result = await ep.execute_overlay_query_with_fallback(
        execute_stmt=ep._execute_stmt,
        build_overlay_sql=lambda *, has_member_record_ids=True: ep._provider_directory_overlay_query_sql(
            overlay_columns,
            editions=editions,
            exclude_superseded_by_unified=exclude_superseded_by_unified,
            has_member_record_ids=has_member_record_ids,
        ),
        overlay_cache_key=overlay_cache_key,
        params_by_name={"npis": unique_npis, "address_key": address_key, "address_site_key": address_site_key},
        session=session,
    )
    return ep.extract_overlay_rows_by_npi(
        overlay_result,
        unique_npis,
        uhc_source_id=ep.UHC_PROVIDER_FILE_SOURCE_ID,
        uhc_address_status=ep.UHC_PROVIDER_FILE_ADDRESS_STATUS,
        extract_source_ids=ep._directory_source_ids,
    )


async def _fetch_provider_directory_address_overlay(
    npi: int,
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Fetch FHIR address evidence with endpoint-aware confirmation counts."""
    ep = npi_endpoint()
    return (
        await ep._fetch_provider_directory_address_overlay_map(
            [npi],
            address_key=address_key,
            address_site_key=address_site_key,
            session=session,
        )
    ).get(int(npi), [])


def _location_status_query(
    schema: str,
    overlay_table_sql: str,
    editions: Any = (),
    *,
    has_member_record_ids: bool = True,
    prune_source_ids: bool = False,
) -> Any:
    ep = npi_endpoint()
    return ep.location_status_query(
        schema,
        overlay_table_sql,
        editions,
        has_member_record_ids=has_member_record_ids,
        prune_source_ids=prune_source_ids,
    )


async def _fetch_location_status_by_record_id(
    source_record_ids: Sequence[Any],
    *,
    offices: Sequence[Any] = (),
    session: Any = None,
    use_request_session: bool = False,
    fail_closed: bool = False,
) -> dict[str, str]:
    """Resolve every role unless the caller only needs the supplied offices' final statuses."""
    ep = npi_endpoint()
    normalized_record_ids = sorted(
        {
            str(record_id).strip()
            for record_id in source_record_ids
            if str(record_id or "").strip().startswith("provider_directory_fhir:practitioner_role:")
        }
    )
    if not normalized_record_ids:
        return {}
    try:
        overlay_table_sql = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
        runner = StatusQueryRunner(
            database=ep.db,
            execute_stmt=ep._execute_stmt,
            resolve_editions=ep._named_directory_editions,
            prune_editions=ep.prune_editions_for_record_ids,
            build_status_query=ep._location_status_query,
            read_snapshot=ep.provider_directory_read_snapshot,
            read_savepoint=ep.provider_read_savepoint,
        )
        return await ep.fetch_location_statuses_with_fallback(
            runner,
            schema=ep._runtime_db_schema(),
            overlay_table_sql=overlay_table_sql,
            normalized_record_ids=normalized_record_ids,
            offices=offices,
            session=session,
            use_request_session=use_request_session,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as exc:
        if fail_closed:
            raise
        ep.logger.debug("Provider location status lookup failed: %s", exc)
        return {}


def _location_status_from_source_records(
    source_record_ids: Any,
    status_by_record_id: Mapping[str, str],
) -> str:
    candidates = source_record_ids if isinstance(source_record_ids, (list, tuple, set)) else [source_record_ids]
    statuses = []
    for record_id in candidates:
        normalized_record_id = str(record_id or "").strip()
        if not normalized_record_id:
            continue
        status = str(status_by_record_id.get(normalized_record_id) or "unknown").strip().lower()
        statuses.append(status if status in {"active", "inactive"} else "unknown")
    if "active" in statuses:
        return "active"
    if statuses and all(status == "inactive" for status in statuses):
        return "inactive"
    return "unknown"


async def _apply_location_statuses(
    addresses: Sequence[Any],
    *,
    session: Any = None,
    use_request_session: bool = False,
    fail_closed: bool = False,
) -> None:
    """Attach conservative per-location status without overriding unknown evidence."""
    ep = npi_endpoint()
    source_record_ids = [
        record_id
        for address in addresses
        if isinstance(address, dict)
        for record_id in ep._merge_unique_list_values(
            address.get("source_record_ids"),
            None,
        )
        if str(record_id or "").strip()
    ]
    can_group = (
        len(source_record_ids) >= ep.MIN_BATCH_ROLES and not fail_closed and ep.current_network_address_scope() is None
    )
    members_by_representative: dict[str, list[str]] = {}
    with ep.collect_status_members(members_by_representative):
        status_by_record_id = (
            await ep._fetch_location_status_by_record_id(
                source_record_ids,
                session=session,
                use_request_session=use_request_session,
                fail_closed=fail_closed,
                **({"offices": addresses} if can_group else {}),
            )
            if source_record_ids
            else {}
        )
    for address in addresses:
        if not isinstance(address, dict):
            continue
        effective_record_ids = ep.expand_record_id_list(address.get("source_record_ids"), members_by_representative)
        directory_status = ep._location_status_from_source_records(
            effective_record_ids,
            status_by_record_id,
        )
        raw_sources = address.get("address_sources") or []
        address_sources = raw_sources if isinstance(raw_sources, (list, tuple, set)) else [raw_sources]
        has_non_directory_source = any(
            str(source_id or "").strip().lower() not in {"", "provider_directory_fhir"} for source_id in address_sources
        )
        address["location_status"] = (
            "unknown"
            if directory_status == "inactive"
            and (has_non_directory_source or bool(address.get("_has_missing_collapsed_member")))
            else directory_status
        )
