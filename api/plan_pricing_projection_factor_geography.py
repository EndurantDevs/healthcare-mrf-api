# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Freeze provider rows and select the exact most-populated eligible code/ZIPs."""

import asyncio
from array import array
from collections import OrderedDict
from dataclasses import dataclass
from time import monotonic
from types import SimpleNamespace
from typing import Any

import meteorjson as orjson
import numpy as np

from api.plan_pricing_projection_factor_generation import charge, close_source_cursors, copy_records
from api.plan_pricing_projection_source import projection_provider_rows_for_npis
from api.plan_pricing_projection_v3_provider_cells import PROVIDER_NPI_BATCH_SIZE, _provider_cell_rows
from api.plan_pricing_projection_v3_types import (
    _BROAD_EM_CODES,
    MAX_PREWARM_SHAPES,
    _ordered_prewarm_shapes,
    _retain_prewarm_shape,
)
from api.plan_pricing_projection_v3_work import _normalized_taxonomy_codes


class FrozenGeography:
    def __init__(self, graphs, codes):
        self.all_npis = (
            np.unique(np.concatenate([graph.npis[graph.admitted] for graph in graphs]))
            if graphs
            else np.empty(0, dtype=np.int64)
        )
        self.global_ids = {
            graph.ordinal: np.searchsorted(self.all_npis, graph.npis[graph.admitted]) for graph in graphs
        }
        self.sparse_indices = {}
        self.rules = {}
        for identity in codes:
            filtered, values = _normalized_taxonomy_codes(identity)
            self.rules[identity] = tuple(values or ()) if filtered else None
        filtered_rules = sorted(set(self.rules.values()) - {None, ()})
        self.rule_bits = {rule: (position // 64, 1 << (position % 64)) for position, rule in enumerate(filtered_rules)}
        self.taxonomy_word_count = (len(filtered_rules) + 63) // 64
        self.taxonomy_bits_by_code = {}
        for rule, (word, bit) in self.rule_bits.items():
            for taxon in rule:
                words = self.taxonomy_bits_by_code.setdefault(taxon, {})
                words[word] = words.get(word, 0) | bit
        self.geo_numbers = array("I")
        self.provider_numbers = array("I")
        self.taxonomy_bits = array("Q")

    def add(self, npi_index, row):
        """Record one distinct provider/ZIP witness and its individual-provider taxonomy matches."""
        masks = [0] * self.taxonomy_word_count
        if row["entity_type_code"] == 1:
            for taxon in row["taxonomy_codes"]:
                for word, bit in self.taxonomy_bits_by_code.get(str(taxon).strip().upper(), {}).items():
                    masks[word] |= bit
        self.geo_numbers.append(int(row["geo_cell"]))
        self.provider_numbers.append(npi_index)
        self.taxonomy_bits.extend(masks)

    def prepare(self):
        """Order cells by the maximum possible qualifying count for their ZIP."""
        zips = np.frombuffer(self.geo_numbers, dtype=np.uint32)
        upper = np.bincount(zips, minlength=100000)
        order = np.argsort(-upper[zips], kind="stable")
        self.zips = zips[order]
        self.providers = np.frombuffer(self.provider_numbers, dtype=np.uint32)[order]
        self.taxonomy = np.frombuffer(self.taxonomy_bits, dtype=np.uint64).reshape(zips.size, self.taxonomy_word_count)[
            order
        ]
        self.negative_upper = -upper[self.zips]
        del self.geo_numbers, self.provider_numbers, self.taxonomy_bits

    def _sparse_owners(self, graph, global_positions):
        # Index just this binding's admitted providers. Sparse releases can have
        # many disjoint bindings, each covering a small part of the NPI union.
        if graph.ordinal not in self.sparse_indices:
            global_ids = self.global_ids[graph.ordinal]
            order = np.argsort(global_ids)
            self.sparse_indices[graph.ordinal] = (global_ids[order], np.flatnonzero(graph.admitted)[order])
        ordered_globals, ordered_owners = self.sparse_indices[graph.ordinal]
        positions = np.searchsorted(ordered_globals, global_positions)
        is_in_range = positions < ordered_globals.size
        positions = positions[is_in_range]
        is_match = ordered_globals[positions] == global_positions[is_in_range]
        return ordered_owners[positions[is_match]]

    def _qualifying_providers(self, graphs, scope, cell_providers, counts, limits):
        qualified = np.zeros(self.all_npis.size, dtype=np.bool_)
        candidate_positions = None
        for ordinal, selected in scope:
            if not selected.size:
                continue
            graph = graphs[ordinal]
            set_edges = graph.sets.edge_count(graph.sets.positions(selected))
            _charge_prewarm(counts, limits, set_edges)
            mask = graph.sets.selected_factors(selected, max_edges=set_edges, max_bytes=limits.candidate_bytes)
            if cell_providers.size < graph.providers.offsets.size // 2:
                if candidate_positions is None:
                    candidate_positions = np.unique(cell_providers)
                owner_positions = self._sparse_owners(graph, candidate_positions)
                provider_edges = graph.providers.edge_count(owner_positions)
                _charge_prewarm(counts, limits, provider_edges)
                matched = graph.providers.matching_positions(owner_positions, mask, max_edges=provider_edges)
                qualified[np.searchsorted(self.all_npis, graph.npis[matched])] = True
            else:
                _charge_prewarm(counts, limits, graph.providers.factors.size)
                admitted = graph.providers.matching_domain(mask)[graph.admitted]
                qualified[self.global_ids[ordinal][admitted]] = True
        return qualified[cell_providers]

    def best_cells(self, graphs, scope, rule, floor, counts, limits):
        """Count distinct qualified NPIs and preserve the existing ranked ZIP cutoff."""
        end = int(np.searchsorted(self.negative_upper, -floor, side="right"))
        if end == 0 or rule == ():
            return ()
        _charge_prewarm(counts, limits, end)
        eligible = self._qualifying_providers(graphs, scope, self.providers[:end], counts, limits)
        if rule is not None:
            word, bit = self.rule_bits[rule]
            eligible &= (self.taxonomy[:end, word] & bit) != 0
        histogram = np.bincount(self.zips[:end][eligible], minlength=100000)
        zips = np.flatnonzero(histogram >= floor)
        ranked = zips[np.lexsort((zips, -histogram[zips]))[:MAX_PREWARM_SHAPES]]
        return tuple((f"{zip_code:05d}", int(histogram[zip_code])) for zip_code in ranked)


def _charge_prewarm(counts, limits, visited):
    total = counts["prewarm_edges"] + visited
    charge(total, limits.prewarm_edges)
    counts["prewarm_edges"] = total


@dataclass(frozen=True)
class GeographyOutput:
    driver: Any
    schema: str
    projection_id: str

    async def copy(self, table_name, columns, records):
        """Copy one bounded candidate batch to the selected relation."""
        await copy_records(self.driver, self.schema, table_name, columns, records)


async def freeze_geography(session, output, graphs, geometry, state, counts, limits, *, candidate_inputs=None):
    """Freeze the retained NPI union once across all visible bindings."""
    stored_graph_bytes = (
        counts["code_pack_stored_byte_count"] + 8 * counts["factor_edge_count"] + counts["packed_provider_bytes"]
    )
    charge(stored_graph_bytes, limits.candidate_bytes)
    frozen = FrozenGeography(graphs, geometry.codes)
    opts = {} if candidate_inputs is None else {"candidate_inputs": candidate_inputs}
    for i in range(0, frozen.all_npis.size, PROVIDER_NPI_BATCH_SIZE):
        batch = frozen.all_npis[i : i + PROVIDER_NPI_BATCH_SIZE].tolist()
        by_npi = await projection_provider_rows_for_npis(session, batch, **opts)
        await close_source_cursors(session)
        index_by_npi = {npi: i + pos for pos, npi in enumerate(batch)}
        cell_rows = _provider_cell_rows(
            output.projection_id,
            state,
            batch,
            by_npi,
            cell_limit=limits.candidate_bytes,
            byte_limit=limits.candidate_bytes,
        )
        cells = []
        states = []
        for cell in cell_rows:
            frozen.add(index_by_npi[cell["npi"]], cell)
            cells.append(
                tuple(
                    cell[k]
                    for k in ("projection_id", "geo_cell", "npi", "entity_type_code", "taxonomy_codes", "fragment")
                )
            )
            if cell["state_fragment"]:
                prov = orjson.loads(cell["state_fragment"])["provider"]
                states.append((output.projection_id, prov["state"].upper(), cell["npi"], cell["state_fragment"]))
        charge(stored_graph_bytes + state.provider_fragment_byte_count, limits.candidate_bytes)
        await output.copy(
            "plan_pricing_provider_cell",
            ("projection_id", "geo_cell", "npi", "entity_type_code", "taxonomy_codes", "fragment"),
            cells,
        )
        await output.copy(
            "plan_pricing_provider_state",
            ("projection_id", "state", "npi", "provider_fragment"),
            states,
        )
    counts["provider_cell_count"] = state.provider_cell_count
    counts["provider_state_count"] = state.provider_state_count
    counts["provider_fragment_byte_count"] = state.provider_fragment_byte_count
    frozen.prepare()
    return frozen


def _geometry_cache_key(rule, binding_selections, max_key_bytes):
    # Avoid retaining a large code-to-set packet 64 times. Oversized selections
    # still receive their full calculation and never enter the optional cache.
    if sum(selection.nbytes for _, selection in binding_selections) > max_key_bytes:
        return None
    return rule, tuple((ordinal, selection.tobytes()) for ordinal, selection in binding_selections)


async def _prewarm_identities(driver, codes):
    """Keep a long CPU ranking cancellable and its pinned transaction active."""
    next_ping = monotonic() + 30
    for identity in sorted(codes):
        now = monotonic()
        if now >= next_ping:
            await driver.execute("SELECT 1")
            next_ping = now + 30
        else:
            await asyncio.sleep(0)
        yield identity


async def store_prewarm(output, graphs, geometry, frozen, state, counts, limits):
    """Publish the same bounded global rank across all complete code selections."""
    cache = OrderedDict()
    max_key_bytes = min(limits.candidate_bytes // 64, 512 * 1024)
    graphs_by_ord = {graph.ordinal: graph for graph in graphs}
    async for identity in _prewarm_identities(output.driver, geometry.codes):
        if identity[0] in {"CPT", "HCPCS"} and identity[1] in _BROAD_EM_CODES:
            continue
        binding_selections = tuple(geometry.selections(identity))
        rule = frozen.rules[identity]
        key = _geometry_cache_key(rule, binding_selections, max_key_bytes)
        best = cache.pop(key, None)
        if best is None:
            floor = state.prewarm_heap[0].shape.provider_count if len(state.prewarm_heap) == MAX_PREWARM_SHAPES else 1
            best = frozen.best_cells(graphs_by_ord, binding_selections, rule, floor, counts, limits)
        if key is not None:
            cache[key] = best
            if len(cache) > 64:
                cache.popitem(last=False)
        for zip5, count in best:
            _retain_prewarm_shape(state.prewarm_heap, identity, SimpleNamespace(zip5=zip5, provider_count=count))
    shapes = _ordered_prewarm_shapes(state.prewarm_heap)
    await output.copy(
        "plan_pricing_prewarm_shape",
        ("projection_id", "shape_rank", "code_system", "code", "geo_cell", "provider_count"),
        [
            (output.projection_id, rank, shape.code_system, shape.code, shape.geo_cell, shape.provider_count)
            for rank, shape in enumerate(shapes, 1)
        ],
    )
    counts["prewarm_shape_count"] = len(shapes)
