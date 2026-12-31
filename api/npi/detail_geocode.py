# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Geocoding and stored-coordinate helpers for provider detail reads."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from sqlalchemy import func, select, text

from api.npi import npi_endpoint


@dataclass
class DetailRequestOptions:
    npi: int
    minimum: int
    min_score: int
    score_explicit: bool
    is_strict_score: bool
    network_scope: Any
    should_force_address_update: bool
    include_sources: bool
    include_evidence: bool
    include_profile: bool
    include_extra_info: bool
    should_sync_geocode: bool
    plan_release_id: Any
    should_lookup_stored_geocode: bool
    include_chain_enrichment: bool
    provider_enrichment_view: str
    address_grouping: str
    address_limit: int | None
    address_offset: int
    include_address_total: bool
    address_key: str | None
    address_site_key: str | None
    include_telehealth: bool = False


@dataclass
class DetailGeocodeContext:
    request: Any
    options: DetailRequestOptions
    db_schema: str
    is_address_archive_cutover: bool
    archive_table_cache: SimpleNamespace
    archive_table_lock: asyncio.Lock
    request_session: Any = None


async def _is_detail_table_available(ctx: DetailGeocodeContext, table_name: str) -> bool:
    ep = npi_endpoint()
    if ctx.request_session is not None:
        return await ep._is_table_available(table_name, session=ctx.request_session)
    table_reg = await ep.db.scalar(
        "SELECT to_regclass(:table_name);",
        table_name=f"{ctx.db_schema}.{table_name}",
    )
    return isinstance(table_reg, str) and bool(table_reg)


async def _has_detail_table_column(ctx: DetailGeocodeContext, table_name: str, column_name: str) -> bool:
    ep = npi_endpoint()
    return bool(
        await ep.db.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM information_schema.columns
                 WHERE table_schema = :schema
                   AND table_name = :table
                   AND column_name = :column
            );
            """,
            schema=ctx.db_schema,
            table=table_name,
            column=column_name,
        )
    )


async def _has_detail_address_key_functions(ctx: DetailGeocodeContext) -> bool:
    ep = npi_endpoint()
    proc_reg = await ep.db.scalar(
        "SELECT to_regprocedure(:signature);",
        signature=f"{ctx.db_schema}.addr_key_v1(text,text,text,text,text,text)",
    )
    return isinstance(proc_reg, str) and bool(proc_reg)


async def _resolve_detail_v2_archive_table(ctx: DetailGeocodeContext) -> str | None:
    ep = npi_endpoint()
    if ctx.archive_table_cache.resolved:
        return ctx.archive_table_cache.table_name
    async with ctx.archive_table_lock:
        if ctx.archive_table_cache.resolved:
            return ctx.archive_table_cache.table_name
        if ctx.is_address_archive_cutover and hasattr(ep.db, "first"):
            preferred = ep._configured_address_archive_table()
            for table_name in (preferred,):
                if (
                    await _is_detail_table_available(ctx, table_name)
                    and await _has_detail_table_column(ctx, table_name, "address_key")
                    and await _has_detail_table_column(ctx, table_name, "geo_source")
                    and await _has_detail_address_key_functions(ctx)
                ):
                    ctx.archive_table_cache.table_name = table_name
                    break
        ctx.archive_table_cache.resolved = True
        return ctx.archive_table_cache.table_name


async def _archive_coordinates_for(ctx: DetailGeocodeContext, address: Mapping[str, Any]) -> Any:
    ep = npi_endpoint()
    archive_table = await _resolve_detail_v2_archive_table(ctx)
    if archive_table:
        archive_parameter_map = {
            "first_line": address.get("first_line"),
            "second_line": address.get("second_line"),
            "city_name": address.get("city_name"),
            "state_name": address.get("state_name"),
            "postal_code": address.get("postal_code"),
            "country_code": address.get("country_code") or "US",
        }
        archive_sql = f"""
            SELECT long, lat, place_id, geo_source
              FROM {ctx.db_schema}.{archive_table}
             WHERE address_key = {ctx.db_schema}.addr_key_v1(
                :first_line, :second_line, :city_name, :state_name, :postal_code, :country_code
             )
               AND lat IS NOT NULL
               AND long IS NOT NULL
        """
        if ctx.request_session is not None:
            query_result = await ep._execute_stmt(
                text(archive_sql),
                session=ctx.request_session,
                params=archive_parameter_map,
            )
            coordinate_record = query_result.first()
        else:
            coordinate_record = await ep.db.first(archive_sql, **archive_parameter_map)
        if coordinate_record:
            coordinate_map = coordinate_record._mapping
            return SimpleNamespace(
                long=coordinate_map["long"],
                lat=coordinate_map["lat"],
                place_id=coordinate_map["place_id"],
                geo_source=coordinate_map.get("geo_source"),
            )
    legacy_stmt = select(ep.AddressArchive).where(ep.AddressArchive.checksum == address["checksum"])
    if ctx.request_session is not None:
        query_result = await ep._execute_stmt(legacy_stmt, session=ctx.request_session)
        return query_result.scalar()
    return await ep.db.scalar(legacy_stmt)


async def _openaddresses_coordinates_for(ctx: DetailGeocodeContext, address: Mapping[str, Any]) -> Any:
    ep = npi_endpoint()
    if ctx.request_session is None and not hasattr(ep.db, "first"):
        return None
    lookup_params = ep.lookup_params_from_address(address)
    if not lookup_params or not await _is_detail_table_available(ctx, "openaddresses_geocode"):
        return None
    queries = (
        ep.exact_lookup_sql(ctx.db_schema),
        ep.fuzzy_lookup_sql(ctx.db_schema),
        ep.relaxed_lookup_sql(ctx.db_schema),
    )
    for query in queries:
        if ctx.request_session is not None:
            query_result = await ep._execute_stmt(text(query), session=ctx.request_session, params=lookup_params)
            coordinate_entry = query_result.first()
        else:
            coordinate_entry = await ep.db.first(query, **lookup_params)
        if coordinate_entry:
            coordinate_map = coordinate_entry._mapping
            return SimpleNamespace(
                long=coordinate_map["long"],
                lat=coordinate_map["lat"],
                place_id=coordinate_map["place_id"],
                geo_source=coordinate_map["geo_source"],
                geocode_source=coordinate_map["geocode_source"],
                geocode_quality=coordinate_map["geocode_quality"],
            )
    return None


def _v2_archive_select_sql(db_schema: str, address_type_predicate: str, format_fn: str) -> str:
    key_expr = (
        f"{db_schema}.addr_key_v1("
        "first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US'))"
    )
    id_expr = (
        f"{db_schema}.addr_identity_key_v1("
        "first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US'))"
    )
    return f"""
        SELECT
            {key_expr},
            {id_expr},
            1,
            CASE WHEN split_part({id_expr}, '|', 8) = 'city_zip' THEN 'city_zip' ELSE 'street' END,
            {db_schema}.addr_premise_key_v1(
                first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')
            ),
            {db_schema}.addr_street_norm_v1(first_line, second_line),
            {db_schema}.addr_unit_norm_v1(first_line, second_line),
            {db_schema}.addr_city_norm_v1(city_name),
            LEFT({db_schema}.addr_state_code_v1(state_name), 32),
            {db_schema}.addr_zip5_norm_v1(postal_code),
            NULLIF(substring(regexp_replace(COALESCE(postal_code, ''), '[^0-9]', '', 'g') from 6 for 4), ''),
            {db_schema}.addr_country_code_v1(COALESCE(NULLIF(country_code, ''), 'US')),
            first_line, second_line, city_name, state_name, postal_code,
            telephone_number, fax_number,
            {db_schema}.{format_fn}(
                first_line, second_line, city_name, state_name, postal_code, COALESCE(NULLIF(country_code, ''), 'US')
            ),
            lat, long, place_id,
            :formatted_address_version, :formatted_address_source,
            CAST(:geo_source AS {db_schema}.address_archive_geo_source),
            :geocode_source, :geocode_quality, now(), 1, 1, 0, date_added
          FROM (
            SELECT DISTINCT ON ({key_expr}) *
              FROM {db_schema}.npi_address
             WHERE checksum = :checksum AND npi = :npi {address_type_predicate} AND {key_expr} IS NOT NULL
             ORDER BY {key_expr}, (place_id IS NOT NULL) DESC, date_added DESC NULLS LAST, npi
          ) source
    """


def _v2_archive_upsert_sql(db_schema: str, archive_table: str, address_type_predicate: str, format_fn: str) -> str:
    qualified = f"{db_schema}.{archive_table}"
    select_sql = _v2_archive_select_sql(db_schema, address_type_predicate, format_fn)
    return f"""
        INSERT INTO {qualified} (
            address_key, identity_key, identity_version, precision, premise_key,
            line1_norm, unit_norm, city_norm, state_code, zip5, zip4, country_code,
            first_line, second_line, city_name, state_name, postal_code,
            telephone_number, fax_number, formatted_address, lat, long, place_id,
            formatted_address_version, formatted_address_source,
            geo_source, geocode_source, geocode_quality, geocoded_at,
            source_bits, strict_source_bits, display_priority, date_added
        )
        {select_sql}
        ON CONFLICT (address_key) DO UPDATE SET
            formatted_address = {db_schema}.{format_fn}(
                {qualified}.first_line, {qualified}.second_line, {qualified}.city_name,
                {qualified}.state_name, {qualified}.postal_code, {qualified}.country_code
            ),
            formatted_address_version = EXCLUDED.formatted_address_version,
            formatted_address_source = EXCLUDED.formatted_address_source,
            lat = COALESCE({qualified}.lat, EXCLUDED.lat),
            long = COALESCE({qualified}.long, EXCLUDED.long),
            place_id = COALESCE({qualified}.place_id, EXCLUDED.place_id),
            geo_source = COALESCE({qualified}.geo_source, EXCLUDED.geo_source),
            geocode_source = COALESCE({qualified}.geocode_source, EXCLUDED.geocode_source),
            geocode_quality = COALESCE({qualified}.geocode_quality, EXCLUDED.geocode_quality),
            geocoded_at = COALESCE({qualified}.geocoded_at, EXCLUDED.geocoded_at),
            source_bits = {qualified}.source_bits | 1,
            strict_source_bits = {qualified}.strict_source_bits | 1,
            last_seen_at = now();
    """


async def _upsert_legacy_address_archive(address_record: Any, checksum: Any) -> None:
    ep = npi_endpoint()
    archive_model = ep.AddressArchive
    archive_value_map = {
        column.key: getattr(address_record, column.key, None) for column in archive_model.__table__.columns
    }
    archive_value_map["formatted_address"] = ep.render_formatted_address_v2(
        archive_value_map.get("first_line"),
        archive_value_map.get("second_line"),
        archive_value_map.get("city_name"),
        archive_value_map.get("state_name"),
        archive_value_map.get("postal_code"),
        archive_value_map.get("country_code"),
    )
    try:
        await (
            ep.db.insert(archive_model)
            .values(archive_value_map)
            .on_conflict_do_update(
                index_elements=archive_model.__my_index_elements__,
                set_=archive_value_map,
            )
            .status()
        )
    except Exception as exc:
        ep.logger.warning("Could not archive address checksum=%s: %s", checksum, exc)


def _normalize_geocode_provenance(
    place_id: Any,
    geo_source: Any,
    geocode_source: Any,
    geocode_quality: Any,
) -> tuple[str | None, str, str]:
    normalized_geo_source = str(geo_source).strip().lower() if geo_source else None
    if normalized_geo_source not in {"mapbox", "google", "tiger", "manual", "openaddresses"}:
        normalized_geo_source = "google" if place_id else None
    normalized_geocode_source = (str(geocode_source).strip().lower() if geocode_source else None) or "api_geocode"
    normalized_geocode_quality = (str(geocode_quality).strip().lower() if geocode_quality else None) or "unknown"
    return normalized_geo_source, normalized_geocode_source, normalized_geocode_quality


async def _persist_npi_address_coordinates(
    ctx: DetailGeocodeContext,
    checksum: Any,
    npi_value: Any,
    address_type: Any,
    coords: tuple[Any, Any, Any],
) -> Any:
    ep = npi_endpoint()
    long_val, lat_val, place_id = coords
    address_renderer = getattr(getattr(func, ctx.db_schema), ep.ADDRESS_FORMAT_FUNCTION)
    address_model = ep.NPIAddress
    address_update = (
        ep.db.update(address_model)
        .where(address_model.checksum == checksum)
        .where(address_model.npi == npi_value)
        .values(
            long=long_val,
            lat=lat_val,
            formatted_address=address_renderer(
                address_model.first_line,
                address_model.second_line,
                address_model.city_name,
                address_model.state_name,
                address_model.postal_code,
                address_model.country_code,
            ),
            place_id=place_id,
        )
    )
    if address_type is not None:
        address_update = address_update.where(address_model.type == address_type)
    await address_update.status()
    address_record_stmt = (
        select(address_model).where(address_model.checksum == checksum).where(address_model.npi == npi_value)
    )
    if address_type is not None:
        address_record_stmt = address_record_stmt.where(address_model.type == address_type)
    return await ep.db.scalar(address_record_stmt)


def make_update_addr_coordinates(ctx: DetailGeocodeContext) -> Any:
    """Create the writer callback that persists geocoded coordinates."""

    async def update_addr_coordinates(
        address: Mapping[str, Any],
        long: Any,
        lat: Any,
        place_id: Any,
        geo_source: Any = None,
        geocode_source: Any = None,
        geocode_quality: Any = None,
    ) -> None:
        ep = npi_endpoint()
        checksum = address["checksum"]
        npi_value = address.get("npi") or ctx.options.npi
        address_type = address.get("type")
        if npi_value is None:
            return
        norm_geo, norm_source, norm_quality = _normalize_geocode_provenance(
            place_id, geo_source, geocode_source, geocode_quality
        )
        address_record = await _persist_npi_address_coordinates(
            ctx, checksum, npi_value, address_type, (long, lat, place_id)
        )
        if address_record is None:
            return
        archive_table = await _resolve_detail_v2_archive_table(ctx)
        if archive_table:
            address_type_predicate = "AND type = :address_type" if address_type is not None else ""
            await ep.db.status(
                _v2_archive_upsert_sql(
                    ctx.db_schema, archive_table, address_type_predicate, ep.ADDRESS_FORMAT_FUNCTION
                ),
                checksum=checksum,
                npi=npi_value,
                address_type=address_type,
                geo_source=norm_geo,
                geocode_source=norm_source,
                geocode_quality=norm_quality,
                formatted_address_version=ep.ADDRESS_FORMAT_VERSION,
                formatted_address_source=ep.ADDRESS_FORMAT_SOURCE,
            )
            return
        await _upsert_legacy_address_archive(address_record, checksum)

    return update_addr_coordinates


def _format_geocode_query_address(address_by_field: Mapping[str, Any]) -> str:
    postal_code = address_by_field.get("postal_code")
    if postal_code is not None:
        postal_code = str(postal_code)
    if postal_code and len(postal_code) > 5:
        postal_code = f"{postal_code[0:5]}-{postal_code[5:]}"
    state_postal = " ".join(
        part
        for part in [
            str(address_by_field.get("state_name") or "").strip(),
            str(postal_code or "").strip(),
        ]
        if part
    )
    query_address = ", ".join(
        part
        for part in [
            str(address_by_field.get("first_line") or "").strip(),
            str(address_by_field.get("second_line") or "").strip(),
            str(address_by_field.get("city_name") or "").strip(),
            state_postal,
        ]
        if part
    )
    return query_address.replace(" , ", " ")


async def _try_stored_and_openaddresses_geocode(
    ctx: DetailGeocodeContext,
    address_by_field: dict[str, Any],
) -> None:
    ep = npi_endpoint()
    options = ctx.options
    if options.should_lookup_stored_geocode and not address_by_field["lat"] and not options.should_force_address_update:
        async with ep.provider_optional_read(ctx.request_session, ep.logger):
            stored_coordinates = await _archive_coordinates_for(ctx, address_by_field)
            if stored_coordinates:
                address_by_field["long"] = stored_coordinates.long
                address_by_field["lat"] = stored_coordinates.lat
                address_by_field["place_id"] = stored_coordinates.place_id
                address_by_field["geo_source"] = getattr(stored_coordinates, "geo_source", None) or (
                    "google" if stored_coordinates.place_id else None
                )
    if (
        options.should_lookup_stored_geocode or options.should_sync_geocode or options.should_force_address_update
    ) and not address_by_field["lat"]:
        async with ep.provider_optional_read(ctx.request_session, ep.logger):
            openaddresses_coordinates = await _openaddresses_coordinates_for(ctx, address_by_field)
            if openaddresses_coordinates:
                address_by_field["long"] = openaddresses_coordinates.long
                address_by_field["lat"] = openaddresses_coordinates.lat
                address_by_field["place_id"] = openaddresses_coordinates.place_id
                address_by_field["geo_source"] = openaddresses_coordinates.geo_source
                address_by_field["geocode_source"] = openaddresses_coordinates.geocode_source
                address_by_field["geocode_quality"] = openaddresses_coordinates.geocode_quality


async def _try_mapbox_geocode(request: Any, query_address: str, address_by_field: dict[str, Any]) -> None:
    ep = npi_endpoint()
    try:
        geocoder_parameter_map = {
            request.app.config.get("GEOCODE_MAPBOX_STYLE_KEY_PARAM"): ep.random.choice(
                ep.json.loads(request.app.config.get("GEOCODE_MAPBOX_STYLE_KEY"))
            )
        }
        encoded_params = ".json?".join(
            (
                ep.urllib.parse.quote_plus(query_address),
                ep.urllib.parse.urlencode(geocoder_parameter_map, doseq=True),
            )
        )
        if extra_qp := request.app.config.get("GEOCODE_MAPBOX_STYLE_ADDITIONAL_QUERY_PARAMS"):
            encoded_params = "&".join((encoded_params, extra_qp))
        url = request.app.config.get("GEOCODE_MAPBOX_STYLE_URL") + encoded_params
        resp = await ep.download_it(url, local_timeout=5)
        geo_data = ep.json.loads(resp)
        if geo_data.get("features", []):
            address_by_field["long"] = geo_data["features"][0]["geometry"]["coordinates"][0]
            address_by_field["lat"] = geo_data["features"][0]["geometry"]["coordinates"][1]
            address_by_field["place_id"] = None
            address_by_field["geo_source"] = "mapbox"
    except Exception as exc:
        ep.logger.debug("Mapbox geocoding failed for %s: %s", query_address, exc)


async def _try_google_geocode(request: Any, query_address: str, address_by_field: dict[str, Any]) -> None:
    ep = npi_endpoint()
    try:
        geocoder_parameter_map = {
            request.app.config.get("GEOCODE_GOOGLE_STYLE_ADDRESS_PARAM"): query_address,
            request.app.config.get("GEOCODE_GOOGLE_STYLE_KEY_PARAM"): request.app.config.get(
                "GEOCODE_GOOGLE_STYLE_KEY"
            ),
        }
        encoded_params = ep.urllib.parse.urlencode(geocoder_parameter_map, doseq=True)
        if extra_qp := request.app.config.get("GEOCODE_GOOGLE_STYLE_ADDITIONAL_QUERY_PARAMS"):
            encoded_params = "&".join((encoded_params, extra_qp))
        url = "?".join((request.app.config.get("GEOCODE_GOOGLE_STYLE_URL"), encoded_params))
        resp = await ep.download_it(url)
        geo_data = ep.json.loads(resp)
        if geo_data.get("results", []):
            address_by_field["long"] = geo_data["results"][0]["geometry"]["location"]["lng"]
            address_by_field["lat"] = geo_data["results"][0]["geometry"]["location"]["lat"]
            address_by_field["place_id"] = geo_data["results"][0]["place_id"]
            address_by_field["geo_source"] = "google"
    except Exception as exc:
        ep.logger.warning("Google geocoding failed for %s: %s", query_address, exc)


async def update_detail_address(
    ctx: DetailGeocodeContext,
    address_by_field: dict[str, Any],
    update_addr_coordinates: Any,
) -> dict[str, Any]:
    """Render formatted address and optionally geocode missing coordinates."""
    ep = npi_endpoint()
    options = ctx.options
    address_by_field["formatted_address"] = ep.render_formatted_address_v2(
        address_by_field.get("first_line"),
        address_by_field.get("second_line"),
        address_by_field.get("city_name"),
        address_by_field.get("state_name"),
        address_by_field.get("postal_code"),
        address_by_field.get("country_code"),
    )
    if address_by_field.get("lat"):
        return address_by_field
    query_address = _format_geocode_query_address(address_by_field)
    for field_key in ("lat", "long", "formatted_address", "place_id"):
        address_by_field.setdefault(field_key, None)
    if options.should_force_address_update:
        address_by_field["long"] = None
        address_by_field["lat"] = None
        address_by_field["place_id"] = None
    if not address_by_field["lat"]:
        should_update_geo = bool(ctx.request.app.config.get("NPI_API_UPDATE_GEOCODE") and not address_by_field["lat"])
        await _try_stored_and_openaddresses_geocode(ctx, address_by_field)
        if (options.should_sync_geocode or options.should_force_address_update) and not address_by_field["lat"]:
            await _try_mapbox_geocode(ctx.request, query_address, address_by_field)
        if (options.should_sync_geocode or options.should_force_address_update) and not address_by_field["lat"]:
            await _try_google_geocode(ctx.request, query_address, address_by_field)
        if (
            should_update_geo
            and address_by_field.get("lat")
            and options.network_scope is None
            and options.plan_release_id is None
        ):
            ctx.request.app.add_task(
                ep.run_as_writer(
                    update_addr_coordinates,
                    address_by_field,
                    address_by_field["long"],
                    address_by_field["lat"],
                    address_by_field["place_id"],
                    address_by_field.get("geo_source"),
                    address_by_field.get("geocode_source"),
                    address_by_field.get("geocode_quality"),
                )
            )
    return address_by_field
