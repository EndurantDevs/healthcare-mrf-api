# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider detail identity, location candidate, and address hydration helpers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

import sanic.exceptions
from sqlalchemy import BigInteger, any_, bindparam, func, literal_column, select
from sqlalchemy.dialects import postgresql

from api.npi import npi_endpoint

NPI_LOCATION_CANDIDATE_COLUMNS = (
    "checksum",
    "entity_type",
    "npi",
    "inferred_npi",
    "type",
    "first_line",
    "second_line",
    "city_name",
    "state_name",
    "state_code",
    "postal_code",
    "country_code",
    "telephone_number",
    "phone_number",
    "formatted_address",
    "location_key",
    "row_origin",
    "address_key",
    "premise_key",
    "building_key",
    "address_precision",
    "lat",
    "long",
    "source_count",
    "confidence_score",
    "confidence_tier",
    "global_logit",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "is_telehealth_only",
    "min_payer_npi_location_count",
    "independent_source_count",
    "multi_source_confirmed",
    "address_sources",
    "source_record_ids",
    "updated_at",
    "last_seen_at",
    "date_added",
)


async def _fetch_npi_location_candidates_map(
    npis: Sequence[int],
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
    min_address_sources: int = 0,
    min_address_score: int = 0,
    min_address_score_explicit: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Read ranking fields for many providers in one address query."""
    ep = npi_endpoint()
    return await ep.po_npi.fetch_location_candidates_map(
        npis,
        {
            "address_key": address_key,
            "address_site_key": address_site_key,
            "session": session,
            "min_address_sources": min_address_sources,
            "min_address_score": min_address_score,
            "min_address_score_explicit": min_address_score_explicit,
        },
    )


async def _fetch_npi_location_candidates(
    npi: int,
    *,
    address_key: str | None = None,
    address_site_key: str | None = None,
    session: Any = None,
    min_address_sources: int = 0,
) -> list[dict[str, Any]]:
    """Read only the fields needed to rank one provider's locations."""
    ep = npi_endpoint()
    return (
        await ep._fetch_npi_location_candidates_map(
            [npi],
            address_key=address_key,
            address_site_key=address_site_key,
            session=session,
            **({"min_address_sources": min_address_sources} if min_address_sources else {}),
        )
    ).get(int(npi), [])


def _hydrate_address_query_rows(
    query_result: Any,
    selected_columns: Sequence[Any],
    npi: int,
    selected_identity_set: set[str],
    *,
    preserve_entity_type: bool = False,
) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    return ep._hydrate_address_query_rows_map(
        query_result,
        selected_columns,
        selected_identity_set,
        preserve_entity_type=preserve_entity_type,
    ).get(int(npi), [])


def _hydrate_address_query_rows_map(
    query_result: Any,
    selected_columns: Sequence[Any],
    selected_identity_set: set[str],
    *,
    preserve_entity_type: bool = False,
) -> dict[int, list[dict[str, Any]]]:
    """Group hydrated address rows by their resolved provider NPI."""
    ep = npi_endpoint()
    return ep._hydrate_address_query_rows_map_helper(
        query_result,
        selected_columns,
        selected_identity_set,
        attach_site_key=ep._attach_public_address_site_key,
        add_contact_fields=ep._add_canonical_contact_fields_to_address,
        preserve_entity_type=preserve_entity_type,
    )


async def _hydrate_selected_provider_locations(
    npi: int,
    selected_locations: Sequence[Mapping[str, Any]],
    *,
    already_hydrated: bool,
    include_sources: bool,
    include_evidence: bool,
    address_key: str | None,
    session: Any,
) -> list[dict[str, Any]]:
    """Hydrate only the base rows represented by a bounded location page."""
    ep = npi_endpoint()
    if already_hydrated:
        return [dict(location_map) for location_map in selected_locations]
    identity_list = ep._selected_base_identity_list(selected_locations)
    hydrated_locations: list[dict[str, Any]] = []
    if identity_list:
        hydrated_locations = await ep._fetch_npi_address_rows(
            npi,
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_key=address_key,
            address_row_identities=identity_list,
            session=session,
        )
    try:
        return ep._merge_hydrated_location_candidates(
            selected_locations,
            hydrated_locations,
        )
    except ep.CollapsedAliasHydrationError as exc:
        raise sanic.exceptions.ServiceUnavailable("collapsed address hydration is unavailable") from exc


async def _fetch_npi_address_rows_map(
    npis: Sequence[int],
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    """Hydrate selected address rows for many NPIs in one query."""
    ep = npi_endpoint()
    return await ep.po_npi.fetch_address_rows_map(
        npis,
        {
            "include_sources": include_sources,
            "include_evidence": include_evidence,
            "address_key": address_key,
            "address_row_identities": address_row_identities,
            "session": session,
        },
    )


async def _fetch_npi_address_rows(
    npi: int,
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> list[dict[str, Any]]:
    """Hydrate address rows without requiring a matching NPIData identity row."""
    ep = npi_endpoint()
    return (
        await ep._fetch_npi_address_rows_map(
            [npi],
            include_sources=include_sources,
            include_evidence=include_evidence,
            address_key=address_key,
            address_row_identities=address_row_identities,
            session=session,
        )
    ).get(int(npi), [])


def _npi_detail_from_result_row(
    result_row: Sequence[Any],
    *,
    include_address_rows: bool,
    address_total: int | None = None,
) -> dict[str, Any]:
    """Convert the shared NPI/taxonomy projection into its public shape."""
    ep = npi_endpoint()
    provider_detail_map: dict[str, Any] = {
        "taxonomy_list": [],
        "taxonomy_group_list": [],
        "address_list": [],
    }
    index = 0
    for column in ep._npi_serving_columns():
        column_value = result_row[index]
        index += 1
        if column.key == "do_business_as_text" or column.key in ep.PUBLIC_NPI_EXCLUDED_COLUMNS:
            continue
        provider_detail_map[column.key] = column_value
    if result_row[index]:
        provider_detail_map["taxonomy_list"].extend(ep._public_nested_taxonomy_rows(result_row[index]))
    index += 1
    if result_row[index]:
        provider_detail_map["taxonomy_group_list"].extend(ep._public_nested_taxonomy_rows(result_row[index]))
    index += 1
    if include_address_rows and index < len(result_row) and result_row[index]:
        provider_detail_map["address_list"] = result_row[index]
    if address_total is not None:
        provider_detail_map["address_total"] = address_total
    provider_detail_map["do_business_as"] = provider_detail_map.get("do_business_as") or []
    return provider_detail_map


async def _build_npi_identity_details_map(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, dict[str, Any]]:
    """Fetch provider identity and taxonomy aggregates for many NPIs at once."""
    ep = npi_endpoint()
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    npi_data_table = ep.NPIData.__table__
    npis_param = bindparam("npis", value=unique_npis, type_=postgresql.ARRAY(BigInteger))
    taxonomy_aggregate = ep._npi_taxonomy_batch_aggregate(
        ep.NPIDataTaxonomy,
        unique_npis,
        "batch_taxonomy_aggregate",
        npis_param=npis_param,
    )
    taxonomy_group_aggregate = ep._npi_taxonomy_batch_aggregate(
        ep.NPIDataTaxonomyGroup,
        unique_npis,
        "batch_taxonomy_group_aggregate",
        npis_param=npis_param,
    )
    join_clause = npi_data_table.outerjoin(
        taxonomy_aggregate,
        npi_data_table.c.npi == taxonomy_aggregate.c.npi,
    ).outerjoin(
        taxonomy_group_aggregate,
        npi_data_table.c.npi == taxonomy_group_aggregate.c.npi,
    )
    query = (
        ep.db.select(
            *ep._npi_serving_columns(),
            taxonomy_aggregate.c.rows,
            taxonomy_group_aggregate.c.rows,
        )
        .select_from(join_clause)
        .where(npi_data_table.c.npi == any_(npis_param))
        .order_by(npi_data_table.c.npi)
    )
    if session is not None:
        query_result = await session.execute(query._stmt)
        detail_rows = query_result.all()
    else:
        detail_rows = await query.all()
    return {
        int(detail_row[0]): ep._npi_detail_from_result_row(
            detail_row,
            include_address_rows=False,
        )
        for detail_row in detail_rows
    }


def _npi_detail_allowed_address_columns(
    address_model: Any,
    *,
    include_sources: bool,
    include_evidence: bool,
    include_location_key: bool,
) -> set[str]:
    ep = npi_endpoint()
    allowed_address_columns = set(ep._model_table_columns(ep.NPIAddress))
    if address_model is ep.EntityAddressUnified:
        allowed_address_columns.add("premise_key")
        allowed_address_columns.update(ep.PUBLIC_ADDRESS_ATTRIBUTION_COLUMNS)
        allowed_address_columns.add("source_record_ids")
    if include_sources or include_evidence:
        allowed_address_columns.update(ep.PUBLIC_ADDRESS_SOURCE_DEBUG_COLUMNS)
    if include_evidence:
        allowed_address_columns.update(ep.PUBLIC_ADDRESS_EVIDENCE_DEBUG_COLUMNS)
    if include_location_key and address_model is ep.EntityAddressUnified:
        allowed_address_columns.add("location_key")
    return allowed_address_columns


def _npi_detail_address_columns(
    address_table: Any,
    existing_address_columns: set[str],
    allowed_address_columns: set[str],
    filter_capabilities: Mapping[str, Any],
) -> list[Any]:
    ep = npi_endpoint()
    procedures_available = bool(filter_capabilities.get("npi_procedures_array_available", True))
    medications_available = bool(filter_capabilities.get("npi_medications_array_available", True))
    address_columns: list[Any] = []
    for column in address_table.columns:
        if column.key in ep.PUBLIC_ADDRESS_EXCLUDED_COLUMNS and column.key not in allowed_address_columns:
            continue
        if column.key not in allowed_address_columns:
            continue
        if column.key not in existing_address_columns:
            if column.key == "procedures_array":
                address_columns.append(literal_column("'{}'::INTEGER[]").label("procedures_array"))
            elif column.key == "medications_array":
                address_columns.append(literal_column("'{}'::INTEGER[]").label("medications_array"))
            continue
        if column.key == "procedures_array" and not procedures_available:
            address_columns.append(literal_column("'{}'::INTEGER[]").label("procedures_array"))
            continue
        if column.key == "medications_array" and not medications_available:
            address_columns.append(literal_column("'{}'::INTEGER[]").label("medications_array"))
            continue
        address_columns.append(address_table.c[column.key])
    return address_columns


async def _npi_detail_address_context(
    *,
    include_sources: bool,
    include_evidence: bool,
    include_location_key: bool,
    session: Any = None,
) -> tuple[Any, Any, list[Any]]:
    ep = npi_endpoint()
    filter_capabilities = await ep._resolve_npi_filter_capabilities(session=session)
    address_model = await ep._address_serving_model(
        ep._public_address_serving_column_keys() - {"procedures_array", "medications_array"},
        session=session,
    )
    address_table = address_model.__table__
    existing_columns = await ep._table_columns(
        address_model.__tablename__,
        session=session,
    )
    if not existing_columns:
        existing_columns = ep._model_table_columns(address_model)
    allowed_columns = ep._npi_detail_allowed_address_columns(
        address_model,
        include_sources=include_sources,
        include_evidence=include_evidence,
        include_location_key=include_location_key,
    )
    return (
        address_model,
        address_table,
        ep._npi_detail_address_columns(
            address_table,
            existing_columns,
            allowed_columns,
            filter_capabilities,
        ),
    )


def _npi_detail_address_subquery(
    address_model: Any,
    address_table: Any,
    address_columns: Sequence[Any],
    address_filters: Sequence[Any],
    address_limit: int | None,
) -> Any:
    """Use the detail SQL builder while retaining the endpoint query boundary."""
    from api.provider_detail_sql import detail_address_subquery

    return detail_address_subquery(address_model, address_table, address_columns, address_filters, address_limit)


async def _count_npi_detail_addresses(
    address_model: Any,
    address_table: Any,
    address_filters: Sequence[Any],
    *,
    session: Any = None,
) -> int | None:
    ep = npi_endpoint()
    count_npi_rows = select(address_table.c.type).where(*address_filters).offset(0).subquery("count_npi_address_rows")
    count_statement = (
        select(func.count())
        .select_from(count_npi_rows)
        .where(ep._provider_detail_address_type_clause(address_model, count_npi_rows))
    )
    if session is not None or ep.current_network_address_scope() is not None:
        query_result = await ep._execute_stmt(count_statement, session=session)
        return int(query_result.scalar() or 0)
    try:
        return int(await ep.db.scalar(count_statement) or 0)
    except Exception as exc:
        ep.logger.debug("NPI detail address count failed: %s", exc)
        return None


def _npi_detail_query(npi: int, address_subquery: Any) -> Any:
    ep = npi_endpoint()
    npi_data_table = ep.NPIData.__table__
    taxonomy_aggregate = ep._npi_detail_taxonomy_aggregate(
        ep.NPIDataTaxonomy,
        npi,
        "taxonomy_aggregate",
    )
    taxonomy_group_aggregate = ep._npi_detail_taxonomy_aggregate(
        ep.NPIDataTaxonomyGroup,
        npi,
        "taxonomy_group_aggregate",
    )
    select_columns = [
        *ep._npi_serving_columns(),
        taxonomy_aggregate.c.rows,
        taxonomy_group_aggregate.c.rows,
    ]
    join_clause = npi_data_table.outerjoin(
        taxonomy_aggregate,
        npi_data_table.c.npi == taxonomy_aggregate.c.npi,
    ).outerjoin(
        taxonomy_group_aggregate,
        npi_data_table.c.npi == taxonomy_group_aggregate.c.npi,
    )
    if hasattr(address_subquery, "c"):
        address_aggregate = (
            select(
                address_subquery.c.npi,
                func.json_agg(literal_column('distinct "address_list"')).label("rows"),
            )
            .select_from(address_subquery)
            .group_by(address_subquery.c.npi)
            .subquery("address_aggregate")
        )
        join_clause = join_clause.outerjoin(
            address_aggregate,
            npi_data_table.c.npi == address_aggregate.c.npi,
        )
        select_columns.append(address_aggregate.c.rows)
    else:
        select_columns.append(literal_column("NULL::json"))
    return ep.db.select(*select_columns).select_from(join_clause).where(npi_data_table.c.npi == npi)


async def _build_npi_details(
    npi: int,
    *,
    include_sources: bool = False,
    include_evidence: bool = False,
    address_limit: int | None = None,
    include_address_total: bool = True,
    address_key: str | None = None,
    address_row_identities: Sequence[str] | None = None,
    session: Any = None,
) -> dict[str, Any]:
    """Assemble one provider identity, taxonomy, and address detail payload."""
    ep = npi_endpoint()
    address_total: int | None = None
    should_skip_addresses = (
        address_limit == 0 and not include_address_total and address_key is None and address_row_identities is None
    )
    if should_skip_addresses:
        address_subquery = None
    else:
        address_model, address_table, address_columns = await ep._npi_detail_address_context(
            include_sources=include_sources,
            include_evidence=include_evidence,
            include_location_key=address_row_identities is not None,
            session=session,
        )
        detail_cols = ep._cached_unified_table_columns(session) if address_model is ep.EntityAddressUnified else set()
        address_filters = ep._npi_detail_address_filters(
            address_model,
            address_table,
            npi,
            address_key,
            address_row_identities,
            has_inferred_npi=not detail_cols or "inferred_npi" in detail_cols,
        )
        if address_limit is not None and include_address_total:
            address_total = await ep._count_npi_detail_addresses(
                address_model, address_table, address_filters, session=session
            )
        address_subquery = ep._npi_detail_address_subquery(
            address_model, address_table, address_columns, address_filters, address_limit
        )
    query = ep._npi_detail_query(npi, address_subquery)
    if session is not None or ep.current_network_address_scope() is not None:
        detail_rows = (await ep._execute_stmt(query._stmt, session=session)).all()
    else:
        detail_rows = await query.all()
    if not detail_rows:
        return {}
    return ep._npi_detail_from_result_row(detail_rows[0], include_address_rows=True, address_total=address_total)


async def _fetch_other_names_map(
    npis: Sequence[int],
    *,
    session: Any = None,
) -> dict[int, list[dict[str, Any]]]:
    """Fetch and deduplicate other-name rows for many NPIs."""
    ep = npi_endpoint()
    unique_npis = sorted({int(npi) for npi in npis})
    if not unique_npis:
        return {}
    other_model = ep.NPIDataOtherIdentifier
    query_result = await ep._execute_stmt(
        select(other_model).where(ep.any_bigint_filter(other_model.npi, unique_npis, "npis")),
        session=session,
    )
    rows_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
    seen_checksums_by_npi: dict[int, set[int]] = defaultdict(set)
    for other_entry in query_result.scalars():
        other_map = other_entry.to_json_dict()
        row_npi = int(other_map.pop("npi", None) or other_entry.npi)
        checksum = other_map.pop("checksum", None)
        if checksum in seen_checksums_by_npi[row_npi]:
            continue
        if checksum is not None:
            seen_checksums_by_npi[row_npi].add(checksum)
        rows_by_npi[row_npi].append(other_map)
    return dict(rows_by_npi)


async def _fetch_other_names(npi: int, *, session: Any = None) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    return (await ep._fetch_other_names_map([npi], session=session)).get(int(npi), [])
