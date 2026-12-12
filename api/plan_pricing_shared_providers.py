# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Plan price pages read providers and offices from the shared provider geo search, not a per-plan copy."""

from collections import OrderedDict
from itertools import compress

import meteorjson as orjson
import numpy as np
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import provider_geo_search
from api.address_score_filter import parse_min_address_score
from api.plan_pricing_geographic_membership import check_bound
from api.plan_pricing_projection_contract import PlanPricingProjectionUnsupported
from api.plan_pricing_projection_factor_storage import factor_schema
from api.plan_pricing_projection_source import provider_taxonomy_summary_lateral_sql
from db.connection import ConnectionProxy

# The copy kept offices of these types; a generation built with service locations has exactly these.
_SERVICE_TYPES = "('primary', 'secondary', 'practice', 'site')"
_MAX_AREA_ROWS = 4_000_000
_MAX_MEMBER_BYTES = 256 * 1024**2
_FIRST_SCAN = 256
# Offices a distance-ordered page visits before it prices the whole radius instead (sparse codes).
MAX_SCANNED_OFFICES = 16_384
_METERS_PER_MILE = 1609.34
_CENTER = "geography(ST_MakePoint(CAST(:long AS double precision), CAST(:lat AS double precision)))"
_members_by_binding: OrderedDict = OrderedDict()


async def shared_geo_search(session):
    """Return the current all-address generation; it may lag one address publication while its successor builds."""
    search = await provider_geo_search.current_provider_geo_search(
        ConnectionProxy(None, session, None), contract.SCHEMA, include_service_locations=True
    )
    return search if search is not None and search.has_address_score else None


def shared_eligibility(args, alias="a"):
    """Bind the requested address-score floor (default 45) and the code's inferred taxonomy on shared geo rows."""
    from api.ptg2_serving import _inferred_provider_taxonomy_rule

    # A validated literal floor lets the planner use the score-45 partial geo indexes whenever the floor allows it.
    clauses = [f"{alias}.address_score >= {parse_min_address_score(args)}"]
    parameter_by_name = {}
    rule = _inferred_provider_taxonomy_rule(dict(args))
    if rule is not None:
        parameter_by_name["taxonomy_codes"] = sorted(
            {str(code).strip().upper() for code in rule.taxonomy_codes if code}
        )
        clauses.append(
            f"{alias}.entity_type_code = 1 AND {alias}.taxonomy_array && (SELECT array_agg(int_code) "
            f"FROM {contract.table('nucc_taxonomy')} WHERE code = ANY(CAST(:taxonomy_codes AS varchar[])))"
        )
    return " AND ".join(clauses), parameter_by_name


async def _binding_members(session, projection_id, ordinal):
    """Return the binding's sorted member NPIs; a published generation never changes, so it is cached."""
    key = (projection_id, ordinal)
    members = _members_by_binding.get(key)
    if members is not None:
        _members_by_binding.move_to_end(key)
        return members
    values = await session.scalar(
        text(f"""SELECT array_agg(npi ORDER BY npi) FROM "{factor_schema(projection_id)}".plan_pricing_factor_provider
                  WHERE binding_ordinal = :ordinal"""),
        {"ordinal": ordinal},
    )
    members = np.asarray(values or (), dtype=np.int64)
    _members_by_binding[key] = members
    while (
        len(_members_by_binding) > 1
        and sum(cached.nbytes for cached in _members_by_binding.values()) > _MAX_MEMBER_BYTES
    ):
        _members_by_binding.popitem(last=False)
    return members


def _contains(members, values):
    if not members.size:
        return np.zeros(values.size, dtype=np.bool_)
    found = np.minimum(np.searchsorted(members, values), members.size - 1)
    return members[found] == values


async def shared_area_cells(session, search, projection_id, cells, ordinals, args):
    """Return {npi: requested-cell bitmask} for plan members with an eligible office in the requested ZIPs."""
    eligibility, parameter_by_name = shared_eligibility(args)
    npis, zips = (
        await session.execute(
            text(f"""SELECT array_agg(a.npi), array_agg(a.zip5) FROM {search.table_sql} a
                      WHERE a.zip5 = ANY(CAST(:cells AS text[])) AND {eligibility}"""),
            {**parameter_by_name, "cells": list(cells)},
        )
    ).one()
    npis = np.asarray(npis or (), dtype=np.int64)
    check_bound(npis.size, _MAX_AREA_ROWS)
    is_member = np.zeros(npis.size, dtype=np.bool_)
    for ordinal in ordinals:
        is_member |= _contains(await _binding_members(session, projection_id, ordinal), npis)
    bit_by_cell = {cell: 1 << position for position, cell in enumerate(cells)}
    cells_by_npi = {}
    for npi, zip5 in zip(npis[is_member].tolist(), compress(zips or (), is_member)):
        cells_by_npi[npi] = cells_by_npi.get(npi, 0) | bit_by_cell[zip5]
    return cells_by_npi


async def shared_card_rows(session, offices):
    """Build card rows for (npi, zip5, address_key or None) offices from live provider tables."""
    from api.ptg2_serving import _ptg2_provider_name_sql

    provider_result = await session.execute(
        text(f"""
        SELECT page.npi, page.geo_cell, n.entity_type_code, {_ptg2_provider_name_sql("n")} AS provider_name,
               n.provider_credential_text AS credential, COALESCE(tax.taxonomy_codes, ARRAY[]::varchar[]) AS taxonomy_codes,
               tax.primary_specialty, tax.classifications[1] AS classification, office.city, office.state
          FROM unnest(CAST(:npis AS bigint[]), CAST(:cells AS varchar[]), CAST(:address_keys AS uuid[]))
               AS page(npi, geo_cell, address_key)
          LEFT JOIN {contract.table("npi")} n ON n.npi = page.npi
          LEFT JOIN LATERAL (
              SELECT NULLIF(BTRIM(u.city_name), '') AS city,
                     CASE WHEN UPPER(BTRIM(COALESCE(u.state_name, ''))) ~ '^[A-Z]{{2}}$' THEN UPPER(BTRIM(u.state_name))
                          ELSE NULLIF(UPPER(BTRIM(u.state_code)), '') END AS state
                FROM {contract.table("entity_address_unified")} u
               WHERE u.npi = page.npi AND COALESCE(u.zip5, LEFT(u.postal_code, 5)) = page.geo_cell
                 AND u.type IN {_SERVICE_TYPES} AND (page.address_key IS NULL OR u.address_key = page.address_key)
               ORDER BY u.confidence_score DESC NULLS LAST,
                        CASE u.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 ELSE 2 END, u.location_key
               LIMIT 1) office ON TRUE
          {provider_taxonomy_summary_lateral_sql("page.npi", schema=f'"{contract.SCHEMA}"')}
    """),
        {
            "npis": [office[0] for office in offices],
            "cells": [office[1] for office in offices],
            "address_keys": [office[2] for office in offices],
        },
    )
    card_row_by_npi = {}
    for provider in provider_result.mappings():
        taxonomy_codes = [str(code).strip().upper() for code in provider["taxonomy_codes"] if code]
        fragment_by_field = {
            "npi": provider["npi"],
            "provider_name": provider["provider_name"] or "TiC provider",
            "entity_type_code": provider["entity_type_code"],
            "credential": provider["credential"],
            "taxonomy_code": taxonomy_codes[0] if taxonomy_codes else None,
            "primary_specialty": provider["primary_specialty"],
            "classification": provider["classification"],
            "city": provider["city"],
            "state": provider["state"],
            "zip5": provider["geo_cell"],
        }
        card_row_by_npi[provider["npi"]] = {
            "npi": provider["npi"],
            "geo_cell": provider["geo_cell"],
            "entity_type_code": provider["entity_type_code"],
            "taxonomy_codes": taxonomy_codes,
            "fragment": orjson.dumps(fragment_by_field),
        }
    return card_row_by_npi


def _nearest_offices_sql(search, schema, eligibility):
    return f"""
        SELECT a.npi, a.address_key, a.zip5, ST_Distance(a.geo, {_CENTER}, false) AS meters
          FROM {search.table_sql} a
         WHERE ST_DWithin(a.geo, {_CENTER}, :radius) AND {eligibility}
           AND EXISTS (SELECT 1 FROM "{schema}".plan_pricing_factor_provider p
                        WHERE p.npi = a.npi AND p.binding_ordinal = ANY(CAST(:ordinals AS integer[])))
         ORDER BY a.geo <-> {_CENTER}, a.npi, a.address_key
         LIMIT :scan
    """


async def _nearest_priced(session, prices, schema, statement, parameter_by_name, window):
    """Widen a nearest-first scan of member offices until the window holds priced providers or the radius ends.

    Returns the page as (office, statistics) pairs, the priced providers seen and whether the radius was exhausted,
    or None when the scan bound is reached first.
    """
    from api.plan_pricing_geographic_factors import _read_member_vectors

    scan, checked_npis = _FIRST_SCAN, set()
    while True:
        offices = (await session.execute(statement, {**parameter_by_name, "scan": scan})).all()
        office_by_npi = {}
        for office in offices:
            office_by_npi.setdefault(office.npi, office)
        cell_mask_by_npi = {npi: 1 for npi in office_by_npi if npi not in checked_npis}
        if cell_mask_by_npi:
            await _read_member_vectors(session, schema, prices, cell_mask_by_npi)
            checked_npis.update(cell_mask_by_npi)
        priced_npis = [npi for npi in office_by_npi if npi in prices.minimum_by_npi]
        is_exhausted = len(offices) < scan
        if len(priced_npis) >= window or is_exhausted:
            page_npis = priced_npis[:window]
            statistics_by_npi = await prices.selected_card_prices(session, schema, page_npis)
            priced_offices = [(office_by_npi[npi], statistics_by_npi[npi]) for npi in page_npis]
            return priced_offices, len(priced_npis), is_exhausted
        if scan >= MAX_SCANNED_OFFICES:
            return None
        scan = min(scan * 4, MAX_SCANNED_OFFICES)


def _area_offices_sql(search, eligibility):
    return f"""
        SELECT DISTINCT ON (a.npi) a.npi, a.address_key, a.zip5, ST_Distance(a.geo, {_CENTER}, false) AS meters
          FROM {search.table_sql} a
         WHERE a.npi = ANY(CAST(:npis AS bigint[])) AND ST_DWithin(a.geo, {_CENTER}, :radius) AND {eligibility}
         ORDER BY a.npi, a.geo <-> {_CENTER}, a.address_key
    """


async def _nearest_from_area(session, prices, schema, statement, parameter_by_name, window):
    """Order every priced provider of the radius's ZIPs by its nearest eligible office.

    The ZIPs are chosen by centroid, so an office inside the radius in a ZIP centered outside it is not priced:
    the total is a lower bound.
    """
    offices = (await session.execute(statement, {**parameter_by_name, "npis": list(prices.minimum_by_npi)})).all()
    nearest_offices = sorted(offices, key=lambda office: (office.meters, office.npi))
    statistics_by_npi = await prices.selected_card_prices(
        session, schema, [office.npi for office in nearest_offices[:window]]
    )
    return [(office, statistics_by_npi[office.npi]) for office in nearest_offices[:window]], len(nearest_offices), False


def uses_nearest_order(args):
    """Distance order over a radius reads offices nearest-first; without a radius it keeps the cost order."""
    from api.plan_pricing_projection_read import _projection_radius

    if str(args.get("order_by") or "").strip().lower() not in {"distance", "distance_miles"}:
        return False
    if str(args.get("order") or "asc").strip().lower() != "asc":
        raise PlanPricingProjectionUnsupported("view=card supports ascending distance order only")
    return _projection_radius(args, str(args.get("zip5") or args.get("zip") or "").strip()) > 0


async def _center_parameters(session, args):
    """Return the request's center and radius in meters, or None when its ZIP has no centroid."""
    from api.plan_pricing_projection_read import _center_query, _projection_radius

    zip5 = str(args.get("zip5") or args.get("zip") or "").strip()
    center_sql, center_parameter_by_name = _center_query(args, zip5)
    center = (await session.execute(text(center_sql), center_parameter_by_name)).first()
    if center is None:
        return None
    return {
        "lat": float(center[0]),
        "long": float(center[1]),
        "radius": _projection_radius(args, zip5) * _METERS_PER_MILE,
    }


async def nearest_cards(session, selection, identity, cells, ordinals, args, window):
    """Return (candidate selection, cards) for the nearest priced plan members, or None without a shared table."""
    from api.plan_pricing_geographic_factors import geographic_prices, priced_bindings
    from api.ptg2_serving import _FactorizedCardCandidateSelection

    search = await shared_geo_search(session)
    if search is None:
        return None
    center_by_name = await _center_parameters(session, args)
    projection_id = selection.pricing_projection_id
    prices = await priced_bindings(session, projection_id, identity, ("",), ordinals) if center_by_name else None
    if prices is None or not prices.bindings:
        return _FactorizedCardCandidateSelection({}, 0, True), []
    eligibility, parameter_by_name = shared_eligibility(args)
    parameter_by_name |= center_by_name | {"ordinals": list(prices.bindings)}
    schema = factor_schema(projection_id)
    found = await _nearest_priced(
        session, prices, schema, text(_nearest_offices_sql(search, schema, eligibility)), parameter_by_name, window
    )
    if found is None:
        found = await _nearest_from_area(
            session,
            await geographic_prices(session, projection_id, identity, cells, ordinals, args),
            schema,
            text(_area_offices_sql(search, eligibility)),
            parameter_by_name,
            window,
        )
    page, priced_count, is_exhausted = found
    minimum_rate_by_npi = {office.npi: statistics[0] for office, statistics in page}
    return _FactorizedCardCandidateSelection(
        minimum_rate_by_npi, priced_count, is_exhausted
    ), await _nearest_card_items(session, page)


async def _nearest_card_items(session, page):
    from api.ptg2_serving import _factorized_card_payload

    card_row_by_npi = await shared_card_rows(
        session, [(office.npi, office.zip5, office.address_key) for office, _ in page]
    )
    cards = []
    for office, (low, high, count) in page:
        card = _factorized_card_payload(
            {**card_row_by_npi[office.npi], "minimum_rate": low, "maximum_rate": high, "rate_count": count}
        )
        card["distance_miles"] = round(office.meters / _METERS_PER_MILE, 2)
        cards.append(card)
    return cards
