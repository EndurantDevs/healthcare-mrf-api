# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resolve prices over the requested ZIPs without expanding provider sets into members."""

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import batched

import numpy as np
from sqlalchemy import text

from api.address_score_filter import parse_min_address_score
from api.address_source_filter import parse_min_address_sources
from api.network_address_scope import scoped_address_parameters
from api.plan_pricing_aggregate_pack import AggregateZipRecord
from api.plan_pricing_geographic_membership import (
    MAX_CELL_WORD_BYTES,
    MAX_SET_EDGES,
    PricedMembership,
    check_bound,
    positions,
)
from api.plan_pricing_projection_contract import PlanPricingProjectionUnavailable, PlanPricingProjectionUnsupported
from api.plan_pricing_projection_factor_storage import factor_schema, read_code_rates
from api.plan_pricing_provider_factor_pack import unpack_provider_factors

# Independent request bounds apply to stored graph edges and actual response work.
_MAX_PROVIDER_CELLS = 250_000
_MAX_PROVIDER_EDGES = 64_000_000
_MAX_PROVIDER_BYTES = 128 * 1024**2
_MAX_FREQUENCIES = 1_048_576


def _weighted_median(ordered, counts, total):
    lower_rank, upper_rank = (total + 1) // 2, (total + 2) // 2
    lower = None
    cumulative = 0
    for rate in ordered:
        cumulative += counts[rate]
        if lower is None and cumulative >= lower_rank:
            lower = rate
        if cumulative >= upper_rank:
            return (lower + rate) / 2
    raise ValueError("pricing aggregate frequency total differs")


@dataclass
class GeographicPrices:
    cells: tuple
    minimum_by_npi: dict = field(default_factory=dict)
    cells_by_npi: dict = field(default_factory=dict)
    matched_sets: list = field(default_factory=list)
    bindings: dict = field(default_factory=dict)
    packed: bool = False
    edges: int = 0
    payload_bytes: int = 0
    matched_visits: int = 0
    shared: bool = False

    def record_provider(self, npi, factors, cell_mask, membership):
        """Combine the cheapest rate and eligible cells across admitted bindings."""
        self.edges += len(factors)
        check_bound(self.edges, _MAX_PROVIDER_EDGES)
        minimum, visits = membership.record(factors, cell_mask)
        self.matched_visits += visits
        check_bound(self.matched_visits, _MAX_PROVIDER_EDGES)
        if minimum is not None:
            self.minimum_by_npi[npi] = min(self.minimum_by_npi.get(npi, minimum), minimum)
            self.cells_by_npi[npi] = self.cells_by_npi.get(npi, 0) | cell_mask

    def aggregates(self):
        """Calculate distinct providers and rate-weighted statistics per ZIP."""
        provider_counts = Counter()
        for cell_mask in self.cells_by_npi.values():
            provider_counts.update(positions(cell_mask))
        frequencies = defaultdict(Counter)
        work = 0
        for rates, cell_mask in self.matched_sets:
            work += len(rates) * cell_mask.bit_count()
            check_bound(work, _MAX_FREQUENCIES)
            for cell in positions(cell_mask):
                frequencies[cell].update(dict(rates))
        records = []
        for cell, counts in frequencies.items():
            ordered = sorted(counts)
            total = sum(counts.values())
            records.append(
                AggregateZipRecord(
                    self.cells[cell],
                    provider_counts[cell],
                    total,
                    ordered[0],
                    _weighted_median(ordered, counts, total),
                    ordered[-1],
                )
            )
        return records

    async def _selected_mask(self, session, statement, ordinal, membership, batch):
        selected = np.zeros(membership.ranks.size, dtype=np.uint64)
        bit_by_npi = {npi: np.uint64(1 << position) for position, npi in enumerate(batch)}
        stream = await session.stream(statement, {"ordinal": ordinal, "npis": list(batch)})
        try:
            async for npi, payload in stream:
                factors = self.decode(payload)
                self.edges += len(factors)
                check_bound(self.edges, _MAX_PROVIDER_EDGES)
                selected[membership.matched_offsets(factors)] |= bit_by_npi[npi]
        finally:
            await stream.close()
        return selected

    async def selected_card_prices(self, session, schema, ordered):
        """Load factor vectors only for cards on the requested page."""
        statistics_by_npi = {}
        frequency_work = 0
        vector = _provider_vector(self.packed)
        statement = text(f"""
            SELECT p.npi, {vector} AS payload FROM "{schema}".plan_pricing_factor_provider p
             WHERE p.binding_ordinal=:ordinal AND p.npi=ANY(CAST(:npis AS bigint[]))
        """).execution_options(yield_per=8)
        for ordinal, membership in self.bindings.items():
            set_edges = sum(offsets.size for offsets, _ in membership.sets)
            for batch in batched(ordered, 64):
                selected = await self._selected_mask(session, statement, ordinal, membership, batch)
                self.matched_visits += set_edges
                check_bound(self.matched_visits, _MAX_PROVIDER_EDGES)
                for rates, mask in membership.card_rates(selected):
                    frequency_work += len(rates) + mask.bit_count()
                    check_bound(frequency_work, _MAX_FREQUENCIES)
                    count = sum(multiplicity for _, multiplicity in rates)
                    for position in positions(mask):
                        npi = batch[position]
                        low, high, previous_count = statistics_by_npi.get(npi, (rates[0][0], rates[-1][0], 0))
                        statistics_by_npi[npi] = min(low, rates[0][0]), max(high, rates[-1][0]), previous_count + count
        return statistics_by_npi

    def decode(self, payload):
        """Charge transferred bytes and decode a bounded membership vector."""
        if payload is None:
            raise PlanPricingProjectionUnsupported("provider exceeds the pricing request vector bound")
        self.payload_bytes += len(payload) if self.packed else 20 + 12 * len(payload)
        check_bound(self.payload_bytes, _MAX_PROVIDER_BYTES)
        if self.packed:
            try:
                return unpack_provider_factors(payload)
            except ValueError as exc:
                raise PlanPricingProjectionUnavailable("invalid provider factor packet") from exc
        return np.asarray(payload, dtype=np.int64)


def _provider_vector(packed):
    if packed:
        return "CASE WHEN octet_length(p.packed_factors) <= 1050000 THEN p.packed_factors END"
    return "CASE WHEN cardinality(p.factors) <= 262144 THEN p.factors END"


async def _priced_membership(session, schema, ordinal, rates, cell_count, remaining_edges, available_bytes):
    """Read each priced provider set once, independently of the size of the selected ZIPs."""
    query = text(f"""
        SELECT provider_set_key, cardinality(factors),
               CASE WHEN cardinality(factors) <= 262144 THEN factors END
          FROM "{schema}".plan_pricing_factor_set
         WHERE binding_ordinal = :ordinal AND provider_set_key = ANY(CAST(:keys AS bigint[]))
    """).execution_options(yield_per=8)
    result = await session.stream(query, {"ordinal": ordinal, "keys": list(rates)})
    sets = []
    edges = 0
    try:
        async for key, count, factors in result:
            edges += count
            check_bound(edges, remaining_edges)
            if factors is None:
                raise PlanPricingProjectionUnsupported("provider set exceeds the pricing request vector bound")
            if factors:
                sets.append((np.asarray(factors, dtype=np.int64), rates[key]))
    finally:
        await result.close()
    return (PricedMembership.from_sets(sets, cell_count, available_bytes) if sets else None), edges


async def _read_providers(session, schema, prices, parameters, eligibility):
    vector = _provider_vector(prices.packed)
    statement = text(f"""
        WITH local_cells AS MATERIALIZED (
            SELECT provider.npi, provider.geo_cell
              FROM "{schema}".plan_pricing_provider_cell provider
             WHERE provider.projection_id = :projection_id
               AND provider.geo_cell = ANY(CAST(:cells AS varchar[])) {eligibility}
             LIMIT :probe
        ), grouped AS (
            SELECT npi, array_agg(geo_cell) AS cells FROM local_cells GROUP BY npi
        ), admission AS (SELECT count(*) AS cell_count FROM local_cells)
        SELECT admission.cell_count, p.binding_ordinal, p.npi, grouped.cells, {vector} AS payload
          FROM admission LEFT JOIN (grouped JOIN "{schema}".plan_pricing_factor_provider p
            ON p.npi=grouped.npi AND p.binding_ordinal=ANY(CAST(:ordinals AS integer[])))
            ON admission.cell_count < :probe
    """).execution_options(yield_per=32 if prices.packed else 8)
    bit_by_cell = {cell: 1 << position for position, cell in enumerate(prices.cells)}
    result = await session.stream(statement, parameters)
    try:
        async for count, ordinal, npi, cells, payload in result:
            check_bound(count, _MAX_PROVIDER_CELLS)
            if npi is not None:
                mask = sum(bit_by_cell[cell] for cell in set(cells))
                prices.record_provider(npi, prices.decode(payload), mask, prices.bindings[ordinal])
    finally:
        await result.close()


async def priced_bindings(session, projection_id, identity, cells, ordinals):
    """Read each admitted binding's priced provider sets for the code, before any provider is read."""
    schema = factor_schema(projection_id)
    prices = GeographicPrices(tuple(dict.fromkeys(cells)))
    rates = await read_code_rates(session, projection_id, identity, ordinals)
    set_edges = 0
    remaining_map_bytes = MAX_CELL_WORD_BYTES
    for ordinal in ordinals:
        if rates.get(ordinal):
            membership, count = await _priced_membership(
                session,
                schema,
                ordinal,
                rates[ordinal],
                len(prices.cells),
                MAX_SET_EDGES - set_edges,
                remaining_map_bytes,
            )
            set_edges += count
            if membership is not None:
                prices.bindings[ordinal] = membership
                remaining_map_bytes -= membership.map_bytes
    if not prices.bindings:
        return prices
    prices.packed = bool(
        await session.scalar(
            text("""
        SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=:schema
            AND table_name='plan_pricing_factor_provider' AND column_name='packed_factors')
    """),
            {"schema": schema},
        )
    )
    return prices


async def _read_member_vectors(session, schema, prices, cells_by_npi):
    """Stream the factor vectors of plan members already placed in the requested ZIPs."""
    statement = text(f"""
        SELECT p.binding_ordinal, p.npi, {_provider_vector(prices.packed)} AS payload
          FROM "{schema}".plan_pricing_factor_provider p
         WHERE p.binding_ordinal = ANY(CAST(:ordinals AS integer[])) AND p.npi = ANY(CAST(:npis AS bigint[]))
    """).execution_options(yield_per=32 if prices.packed else 8)
    result = await session.stream(statement, {"ordinals": list(prices.bindings), "npis": list(cells_by_npi)})
    try:
        async for ordinal, npi, payload in result:
            prices.record_provider(npi, prices.decode(payload), cells_by_npi[npi], prices.bindings[ordinal])
    finally:
        await result.close()


async def geographic_prices(session, projection_id, identity, cells, ordinals, args):
    """Read admitted bindings and eligible offices from one named pricing generation."""
    from api.plan_pricing_shared_providers import shared_area_cells, shared_geo_search
    from api.ptg2_serving import _factorized_card_frozen_taxonomy

    schema = factor_schema(projection_id)
    cells = tuple(dict.fromkeys(cells))
    if not cells or not ordinals:
        return GeographicPrices(cells)
    search = await shared_geo_search(session) if not parse_min_address_sources(args) else None
    if search is not None and search.has_zip_index:
        cells_by_npi = await shared_area_cells(session, search, projection_id, cells, ordinals, args)
        prices = await priced_bindings(session, projection_id, identity, cells, ordinals) if cells_by_npi else None
        if prices is None or not prices.bindings:
            return GeographicPrices(cells, shared=True)
        prices.shared = True
        await _read_member_vectors(session, schema, prices, cells_by_npi)
    else:
        from api.pricing_address_source_filter import qualifying_office_ownership_clause

        minimum_score = parse_min_address_score(args, use_default=False)
        ownership_clause = (
            await qualifying_office_ownership_clause(session)
            if (parse_min_address_sources(args) or minimum_score)
            else ""
        )
        eligibility, filters = _factorized_card_frozen_taxonomy(
            args, minimum_score=minimum_score, ownership_clause=ownership_clause
        )
        parameters = scoped_address_parameters(
            {"projection_id": projection_id, "cells": list(cells), "probe": _MAX_PROVIDER_CELLS + 1, **filters}
        )
        exists = await session.scalar(
            text(f"""
            SELECT EXISTS (SELECT 1 FROM "{schema}".plan_pricing_provider_cell provider
                WHERE provider.projection_id=:projection_id AND provider.geo_cell=ANY(CAST(:cells AS varchar[]))
                  {eligibility})
        """),
            parameters,
        )
        if not exists:
            return GeographicPrices(cells)
        prices = await priced_bindings(session, projection_id, identity, cells, ordinals)
        if not prices.bindings:
            return prices
        parameters["ordinals"] = list(prices.bindings)
        await _read_providers(session, schema, prices, parameters, eligibility)
    for membership in prices.bindings.values():
        prices.matched_sets.extend(membership.matching_sets())
    return prices
