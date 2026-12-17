# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Complete only the selected pricing cards using the nearest eligible frozen cell."""

from sqlalchemy import text

from api.address_score_filter import parse_min_address_score
from api.address_source_filter import parse_min_address_sources
from api.network_address_scope import current_network_address_scope, scoped_address_parameters
from api.plan_pricing_geographic_factors import geographic_prices
from api.plan_pricing_geographic_membership import positions
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable, PlanPricingProjectionUnsupported
from api.plan_pricing_projection_factor_storage import factor_schema
from api.plan_pricing_shared_providers import nearest_cards, shared_card_rows, uses_nearest_order
from api.pricing_address_source_filter import qualifying_compact_offices, qualifying_office_ownership_clause


async def geographic_cards(session, selection, identity, cells, ordinals, args, window):
    """Read an exact provider-card prefix and complete its selected addresses."""
    from api.ptg2_serving import _factorized_card_frozen_taxonomy, _FactorizedCardCandidateSelection

    # The nearest scan does not count address sources; a source threshold keeps the copy path.
    if uses_nearest_order(args):
        if current_network_address_scope() is not None:
            raise PlanPricingProjectionUnsupported("view=card distance order is not supported for scoped network reads")
        if not parse_min_address_sources(args):
            nearest = await nearest_cards(session, selection, identity, ordinals, args, window)
            if nearest is not None:
                return nearest
    projection_id = selection.pricing_projection_id
    prices = await geographic_prices(session, projection_id, identity, cells, ordinals, args)
    minimum = prices.minimum_by_npi
    ordered = sorted(minimum, key=lambda npi: (minimum[npi], npi))[:window]
    candidates = _FactorizedCardCandidateSelection({npi: minimum[npi] for npi in ordered}, len(minimum), True)
    if not ordered:
        return candidates, []
    schema = factor_schema(projection_id)
    statistics_by_npi = await prices.selected_card_prices(session, schema, ordered)
    if prices.shared:
        offices = [(npi, prices.cells[min(positions(prices.cells_by_npi[npi]))], None) for npi in ordered]
        rows_by_npi = await shared_card_rows(session, offices, args)
        return candidates, _cards(ordered, [rows_by_npi[npi] for npi in ordered], statistics_by_npi, minimum)
    minimum_sources = parse_min_address_sources(args)
    minimum_score = parse_min_address_score(args, use_default=False)
    ownership_clause = await qualifying_office_ownership_clause(session) if (minimum_sources or minimum_score) else ""
    eligibility, filters = _factorized_card_frozen_taxonomy(
        args, minimum_score=minimum_score, ownership_clause=ownership_clause
    )
    cell_result = await session.execute(
        text(f"""
        SELECT DISTINCT ON (provider.npi) provider.npi, provider.geo_cell, provider.entity_type_code,
               provider.taxonomy_codes, provider.fragment
          FROM "{schema}".plan_pricing_provider_cell provider
          JOIN unnest(CAST(:cells AS varchar[])) WITH ORDINALITY AS local(geo_cell,rank)
            ON provider.geo_cell=local.geo_cell
         WHERE provider.projection_id=:projection_id AND provider.npi=ANY(CAST(:selected AS bigint[]))
               {eligibility}
         ORDER BY provider.npi, local.rank, provider.geo_cell
    """),
        scoped_address_parameters(
            {"projection_id": projection_id, "cells": list(prices.cells), "selected": ordered, **filters}
        ),
    )
    cards = _cards(ordered, cell_result.mappings(), statistics_by_npi, minimum)
    return candidates, await qualifying_compact_offices(
        session, cards, minimum_sources, minimum_score=minimum_score, ownership_clause=ownership_clause
    )


def _cards(ordered, cell_records, statistics_by_npi, minimum):
    from api.ptg2_serving import _factorized_card_payload

    cards_by_npi = {}
    for cell_record in cell_records:
        npi = cell_record["npi"]
        low, high, count = statistics_by_npi[npi]
        if low != minimum[npi]:
            raise PlanPricingProjectionUnavailable("selected provider prices differ")
        cards_by_npi[npi] = _factorized_card_payload(
            {**cell_record, "minimum_rate": low, "maximum_rate": high, "rate_count": count}
        )
    if cards_by_npi.keys() != statistics_by_npi.keys() or len(cards_by_npi) != len(ordered):
        raise PlanPricingProjectionUnavailable("selected provider cells are incomplete")
    return [cards_by_npi[npi] for npi in ordered]


async def legacy_factorized_cards(
    session, projection_id, code_identity, selected_geo_cells, args, target_count, binding_options
):
    """Complete an existing factorized projection using its stored membership rows."""
    from api.ptg2_serving import _factorized_card_candidates, _factorized_card_complete_selected_npis

    candidate_selection = await _factorized_card_candidates(
        session,
        projection_id,
        code_identity,
        selected_geo_cells,
        args,
        target_count,
        **binding_options,
    )
    ordered_npi_list = sorted(
        candidate_selection.minimum_rate_by_npi,
        key=lambda npi: (candidate_selection.minimum_rate_by_npi[npi], npi),
    )
    selected_npis = tuple(ordered_npi_list[:target_count])
    card_items = await _factorized_card_complete_selected_npis(
        session,
        projection_id,
        code_identity,
        selected_geo_cells,
        args,
        selected_npis,
        candidate_selection.minimum_rate_by_npi,
        **binding_options,
    )
    return candidate_selection, card_items
