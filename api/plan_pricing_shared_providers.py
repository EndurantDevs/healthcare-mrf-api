# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Plan price pages read providers and offices from the shared provider geo search, not a per-plan copy."""

from collections import OrderedDict
from itertools import batched, compress

import numpy as np
from sqlalchemy import text

from api import plan_pricing_projection_contract as contract
from api import provider_geo_search
from api.address_score_filter import parse_min_address_score
from api.network_address_scope import current_network_address_scope, scoped_address_parameters
from api.plan_pricing_geographic_membership import check_bound, positions
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable, PlanPricingProjectionUnsupported
from api.plan_pricing_projection_factor_storage import factor_schema
from api.plan_pricing_projection_source import (
    _pricing_address_relations,
    provider_taxonomy_summary_lateral_sql,
    scoped_ownership_guard_clause,
)
from api.plan_pricing_projection_v3_provider_cells import _normalized_taxonomy_codes, _provider_fragment
from db.connection import ConnectionProxy

# The copy kept offices of these types; a generation built with service locations has exactly these.
_SERVICE_TYPES = "('primary', 'secondary', 'practice', 'site')"
_MAX_AREA_ROWS = 4_000_000
_MAX_MEMBER_BYTES = 256 * 1024**2
# Live evidence probes can touch several source indexes per office, even for one ZIP.
_EVIDENCE_BATCH_SIZE = 256
_FIRST_SCAN = 256
# Maximum fetch size for a single ordered radius cursor. A sparse code can require several batches.
MAX_SCANNED_OFFICES = 16_384
_METERS_PER_MILE = 1609.34
_CENTER = "geography(ST_MakePoint(CAST(:long AS double precision), CAST(:lat AS double precision)))"
_members_by_binding: OrderedDict = OrderedDict()


async def shared_geo_search(session):
    """Only join live card details to a complete projection of the same published inputs."""
    if current_network_address_scope() is not None:
        return None
    search = await provider_geo_search.current_provider_geo_search(
        ConnectionProxy(None, session, None),
        contract.SCHEMA,
        include_service_locations=True,
        require_current_inputs=True,
    )
    if search is None or search.layout < provider_geo_search.LAYOUT_WITH_PRICING_INDEXES:
        return None
    return search if search.has_address_score and search.has_entity_type_code else None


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
            f"{alias}.entity_type_code = 1 AND EXISTS (SELECT 1 FROM {contract.table('npi_taxonomy')} nt "
            f"WHERE nt.npi = {alias}.npi AND UPPER(BTRIM(nt.healthcare_provider_taxonomy_code)) "
            "= ANY(CAST(:taxonomy_codes AS varchar[])))"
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
    if members.nbytes > _MAX_MEMBER_BYTES:
        return members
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
    from api.plan_pricing_geographic_factors import _MAX_PROVIDER_CELLS

    eligibility, parameter_by_name = shared_eligibility(args)
    npis, zips = (
        await session.execute(
            text(f"""SELECT array_agg(npi), array_agg(pricing_zip5)
                      FROM (SELECT a.npi, a.pricing_zip5 FROM {search.table_sql} a
                             WHERE a.pricing_zip5 = ANY(CAST(:cells AS text[])) AND {eligibility}
                             LIMIT :probe) AS area"""),
            {**parameter_by_name, "cells": list(cells), "probe": _MAX_AREA_ROWS + 1},
        )
    ).one()
    npis = np.asarray(npis or (), dtype=np.int64)
    check_bound(npis.size, _MAX_AREA_ROWS)
    if not npis.size:
        return {}
    is_member = np.zeros(npis.size, dtype=np.bool_)
    for ordinal in ordinals:
        is_member |= _contains(await _binding_members(session, projection_id, ordinal), npis)
    bit_by_cell = {cell: 1 << position for position, cell in enumerate(cells)}
    cells_by_npi = {}
    for npi, zip5 in zip(npis[is_member].tolist(), compress(zips or (), is_member)):
        cells_by_npi[npi] = cells_by_npi.get(npi, 0) | bit_by_cell[zip5]
    check_bound(sum(mask.bit_count() for mask in cells_by_npi.values()), _MAX_PROVIDER_CELLS)
    return await _assured_cells(session, cells_by_npi, bit_by_cell, args)


async def _shared_address_and_ownership(session) -> tuple[str, str, bool]:
    """Return (address_relation, ownership_clause, is_scoped) for shared pricing address reads."""
    is_scoped = current_network_address_scope() is not None
    address_relation, _own_rel, _probe_rel, _scope = _pricing_address_relations(use_scoped=is_scoped)
    guard = await scoped_ownership_guard_clause(session, alias="u", use_scoped=is_scoped)
    return address_relation, (f" {guard}" if guard else ""), is_scoped


async def _assured_cells(session, candidates, bit_by_cell, args):
    """Check record-level evidence only for plan members, before counting providers or pricing any cell."""
    from api.ptg2_serving import _ptg2_geo_assured_address_sql

    address_relation, ownership_clause, is_scoped = await _shared_address_and_ownership(session)
    # Probe each candidate pair once. Independent provider and ZIP lists can scan a whole
    # service index in a dense ZIP, and a single eligible office suffices for membership.
    statement = text(f"""
        SELECT candidate.npi, candidate.zip5
          FROM unnest(CAST(:npis AS bigint[]), CAST(:cells AS text[])) AS candidate(npi, zip5)
          CROSS JOIN LATERAL (
              SELECT 1 FROM {address_relation} u
               WHERE u.npi = candidate.npi AND u.type IN {_SERVICE_TYPES}
                 AND COALESCE(u.zip5, LEFT(u.postal_code, 5)) = candidate.zip5
                 AND COALESCE(u.confidence_score, 0) >= :floor AND {_ptg2_geo_assured_address_sql("u")}{ownership_clause}
               LIMIT 1
          ) AS eligible
    """)
    cells = tuple(bit_by_cell)
    pairs = ((npi, cells[i]) for npi, mask in candidates.items() for i in positions(mask))
    floor = parse_min_address_score(args)
    verified_cells_by_npi = {}
    for batch in batched(pairs, _EVIDENCE_BATCH_SIZE):
        npis, zips = zip(*batch, strict=True)
        params_by_name = {"npis": npis, "cells": zips, "floor": floor}
        if is_scoped:
            params_by_name = scoped_address_parameters(params_by_name)
        for npi, zip5 in await session.execute(statement, params_by_name):
            verified_cells_by_npi[npi] = verified_cells_by_npi.get(npi, 0) | bit_by_cell[zip5]
    return verified_cells_by_npi


async def shared_card_rows(session, offices, args):
    """Hydrate the chosen location for distance, or the best eligible office in the selected ZIP."""
    from api.ptg2_serving import _ptg2_geo_assured_address_sql, _ptg2_provider_name_sql, address_display_rank_sql

    address_relation, ownership_clause, is_scoped = await _shared_address_and_ownership(session)
    params_by_name = {
        "npis": [office[0] for office in offices],
        "cells": [office[1] for office in offices],
        "locations": [office[2] for office in offices],
        "floor": parse_min_address_score(args),
    }
    if is_scoped:
        params_by_name = scoped_address_parameters(params_by_name)
    provider_result = await session.execute(
        text(f"""
        SELECT page.npi, page.geo_cell AS zip5, n.entity_type_code, {_ptg2_provider_name_sql("n")} AS provider_name,
               n.provider_credential_text AS credential, COALESCE(tax.taxonomy_codes, ARRAY[]::varchar[]) AS taxonomy_codes,
               tax.primary_specialty, tax.classifications, office.city, office.state
          FROM unnest(CAST(:npis AS bigint[]), CAST(:cells AS varchar[]), CAST(:locations AS text[]))
               AS page(npi, geo_cell, location_key)
          LEFT JOIN {contract.table("npi")} n ON n.npi = page.npi
          JOIN LATERAL (
              SELECT NULLIF(BTRIM(u.city_name), '') AS city,
                     CASE WHEN UPPER(BTRIM(COALESCE(u.state_name, ''))) ~ '^[A-Z]{{2}}$' THEN UPPER(BTRIM(u.state_name))
                          WHEN UPPER(BTRIM(u.state_code)) ~ '^[A-Z]{{2}}$' THEN UPPER(BTRIM(u.state_code)) END AS state
                FROM {address_relation} u
               WHERE u.npi = page.npi AND COALESCE(u.zip5, LEFT(u.postal_code, 5)) = page.geo_cell
                 AND u.type IN {_SERVICE_TYPES} AND (page.location_key IS NULL OR u.location_key = page.location_key)
                 AND COALESCE(u.confidence_score, 0) >= :floor AND {_ptg2_geo_assured_address_sql("u")}{ownership_clause}
               ORDER BY {address_display_rank_sql("u")},
                        CASE u.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 WHEN 'secondary' THEN 2 ELSE 3 END,
                        u.checksum, u.location_key
               LIMIT 1) office ON TRUE
          {provider_taxonomy_summary_lateral_sql("page.npi", schema=f'"{contract.SCHEMA}"')}
    """),
        params_by_name,
    )
    card_row_by_npi = {}
    for provider in provider_result.mappings():
        taxonomy_codes = _normalized_taxonomy_codes(provider)
        card_row_by_npi[provider["npi"]] = {
            "npi": provider["npi"],
            "geo_cell": provider["zip5"],
            "entity_type_code": provider["entity_type_code"],
            "taxonomy_codes": taxonomy_codes,
            "fragment": _provider_fragment(provider, taxonomy_codes),
        }
    if len(card_row_by_npi) != len(offices):
        raise PlanPricingProjectionUnavailable("selected provider offices are incomplete")
    return card_row_by_npi


def _nearest_offices_sql(search, schema, eligibility):
    return f"""
        SELECT a.npi, a.location_key, a.pricing_zip5 AS zip5, ST_Distance(a.geo, {_CENTER}, false) AS meters
          FROM {search.table_sql} a
         WHERE ST_DWithin(a.geo, {_CENTER}, :radius, false) AND a.pricing_zip5 IS NOT NULL AND {eligibility}
           AND EXISTS (SELECT 1 FROM "{schema}".plan_pricing_factor_provider p
                        WHERE p.npi = a.npi AND p.binding_ordinal = ANY(CAST(:ordinals AS integer[])))
         ORDER BY a.geo <-> {_CENTER}, a.npi, a.address_key, a.location_key
         LIMIT :probe
    """


async def _admit_priced_offices(session, offices, prices, selected, *, floor=0):
    """Check only priced locations. An unassured point must not hide a farther eligible point for the same NPI."""
    from api.ptg2_serving import _ptg2_geo_assured_address_sql

    candidates = [office for office in offices if office.npi in prices.minimum_by_npi and office.npi not in selected]
    if not candidates:
        return
    address_relation, ownership_clause, is_scoped = await _shared_address_and_ownership(session)
    params_by_name = {"locations": [office.location_key for office in candidates], "floor": floor}
    if is_scoped:
        params_by_name = scoped_address_parameters(params_by_name)
    result = await session.execute(
        text(f"""SELECT u.npi, u.location_key FROM {address_relation} u
                  WHERE u.location_key = ANY(CAST(:locations AS text[]))
                    AND COALESCE(u.confidence_score, 0) >= :floor
                    AND {_ptg2_geo_assured_address_sql("u")}{ownership_clause}"""),
        params_by_name,
    )
    assured_locations = set(result)
    for office in candidates:
        if (office.npi, office.location_key) in assured_locations:
            selected.setdefault(office.npi, office)


async def _nearest_priced(session, prices, schema, statement, parameter_by_name, window, *, floor=0):
    """Keep the first eligible office per provider across batches until lookahead or radius exhaustion."""
    from api.plan_pricing_geographic_factors import _MAX_PROVIDER_CELLS, _read_member_vectors

    scan, scanned = _FIRST_SCAN, 0
    checked_npis, priced = set(), {}
    result = await session.stream(statement, {**parameter_by_name, "probe": _MAX_AREA_ROWS + 1})
    try:
        while True:
            offices = await result.fetchmany(scan)
            scanned += len(offices)
            check_bound(scanned, _MAX_AREA_ROWS)
            new_npis = {office.npi for office in offices} - checked_npis
            if new_npis:
                checked_npis.update(new_npis)
                check_bound(len(checked_npis), _MAX_PROVIDER_CELLS)
                await _read_member_vectors(session, schema, prices, dict.fromkeys(new_npis, 1))
            await _admit_priced_offices(session, offices, prices, priced, floor=floor)
            is_exhausted = len(offices) < scan
            if len(priced) >= window or is_exhausted:
                break
            scan = min(scan * 4, MAX_SCANNED_OFFICES)
    finally:
        await result.close()
    page = list(priced.values())[:window]
    statistics = await prices.selected_card_prices(session, schema, [office.npi for office in page])
    return [(office, statistics[office.npi]) for office in page], len(priced), is_exhausted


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


async def nearest_cards(session, selection, identity, ordinals, args, window):
    """Return (candidate selection, cards) for the nearest priced plan members, or None without a shared table."""
    from api.plan_pricing_geographic_factors import priced_bindings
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
    page, priced_count, is_exhausted = await _nearest_priced(
        session,
        prices,
        schema,
        text(_nearest_offices_sql(search, schema, eligibility)),
        parameter_by_name,
        window,
        floor=parse_min_address_score(args),
    )
    minimum_rate_by_npi = {office.npi: statistics[0] for office, statistics in page}
    return _FactorizedCardCandidateSelection(
        minimum_rate_by_npi, priced_count, is_exhausted
    ), await _nearest_card_items(session, page, args)


async def _nearest_card_items(session, page, args):
    from api.ptg2_serving import _factorized_card_payload

    card_row_by_npi = await shared_card_rows(
        session, [(office.npi, office.zip5, office.location_key) for office, _ in page], args
    )
    cards = []
    for office, (low, high, count) in page:
        card = _factorized_card_payload(
            {**card_row_by_npi[office.npi], "minimum_rate": low, "maximum_rate": high, "rate_count": count}
        )
        card["distance_miles"] = round(office.meters / _METERS_PER_MILE, 2)
        cards.append(card)
    return cards
