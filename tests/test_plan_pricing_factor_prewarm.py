# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare compact prewarm selection with distinct provider sets and stable ZIP ranks."""

from collections import Counter
from types import SimpleNamespace
from unittest.mock import AsyncMock

import numpy as np
import pytest

from api import plan_pricing_projection_factor_geography as geography
from api.plan_pricing_projection_factor_rows import PricingFactorVectors


def _vectors(owner_rows):
    offsets = np.concatenate(([0], np.cumsum([len(factors) for factors in owner_rows]))).astype(np.uint64)
    factors = np.fromiter((factor for owner in owner_rows for factor in owner), dtype=np.uint32)
    return PricingFactorVectors(7, 3, 10, offsets, factors)


def _graph(ordinal, npis, provider_factors, set_factors, padding):
    return SimpleNamespace(
        ordinal=ordinal,
        providers=_vectors(provider_factors + [()] * padding),
        sets=_vectors(set_factors),
        npis=np.array([*npis, *([0] * padding)]),
        admitted=np.array([True] * len(npis) + [False] * padding),
    )


CELLS = {
    14: (("00040", "00042"), 1, "X"),
    55: (("00040", "00041"), 1, "Y"),
    66: (("00041",), 2, "X"),
    80: (("00041",), 1, "X"),
    91: (("00001", "00040"), 1, "x"),
    99: (("00043",), 1, "Y"),
}


@pytest.mark.parametrize("padding", [0, 200])
def test_prewarm_expanded_oracle_per_binding_sparse_and_dense(monkeypatch, padding):
    def rule(identity):
        return {"A": (False, None), "C": (True, []), "B": (True, ["X"])}[identity[1]]

    monkeypatch.setattr(geography, "_normalized_taxonomy_codes", rule)
    graphs = [
        _graph(0, [91, 14, 55, 80], [(7, 8), (8,), (9,), (12,)], [(8,), (7, 9)], padding),
        _graph(1, [14, 55, 99, 66], [(7,), (12,), (10,), (12,)], [(12,)], padding),
    ]
    codes = [("CPT", prefix) for prefix in ("A", "B", "C")]
    frozen = geography.FrozenGeography(graphs, codes)
    for position, npi in enumerate(frozen.all_npis):
        zips, entity, taxonomy = CELLS[npi]
        for zip_code in zips:
            frozen.add(position, {"geo_cell": zip_code, "entity_type_code": entity, "taxonomy_codes": [taxonomy]})
    frozen.prepare()
    limits = SimpleNamespace(candidate_bytes=8192, prewarm_edges=10000)
    selections = [(0, np.array([7])), (1, np.array([7]))]
    # The same NPI can have memberships in multiple bindings or several factors.
    # The priced NPI union for the chosen sets can be expanded by hand.
    expected_npis = {14, 55, 66, 91}
    for identity in codes:
        taxonomy_rule = frozen.rules[identity]
        expected_counts = Counter()
        for npi in expected_npis:
            zips, entity, taxon = CELLS[npi]
            if taxonomy_rule is None or (entity == 1 and taxon.upper() in taxonomy_rule):
                expected_counts.update(zips)
        for floor in (1, 2, 3, 4):
            expected_cells = tuple(
                sorted(((z, n) for z, n in expected_counts.items() if n >= floor), key=lambda cell: (-cell[1], cell[0]))
            )
            assert (
                frozen.best_cells(dict(enumerate(graphs)), selections, taxonomy_rule, floor, Counter(), limits)
                == expected_cells
            )
    if padding:
        assert sum(len(keys) for keys, _ in frozen.sparse_indices.values()) == 8
    else:
        assert not frozen.sparse_indices
    with pytest.raises(ValueError, match="bound"):
        frozen.best_cells(
            dict(enumerate(graphs)),
            selections,
            None,
            1,
            Counter(),
            SimpleNamespace(candidate_bytes=8192, prewarm_edges=2),
        )


def test_large_single_owner_and_sparse_empty_owners_respect_edge_bounds():
    edges = 262144 + 3
    vectors = PricingFactorVectors(
        7, 3, 2, np.array([0, 0, edges, edges, edges + 1], dtype=np.uint64), np.full(edges + 1, 3, dtype=np.uint32)
    )
    vectors.factors[edges - 1] = 4
    positions = vectors.positions([10, 8, 7, 9])
    mask = np.array([False, True])
    assert vectors.matching_positions(positions, mask, max_edges=edges + 1).tolist() == [1]
    assert vectors.matching_domain(mask).tolist() == [False, True, False, False]
    with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
        vectors.matching_positions(positions, mask, max_edges=edges)
    with pytest.raises(ValueError, match="domain"):
        vectors.matching_positions(positions, np.array([False]), max_edges=edges + 1)
    assert vectors.selected_factors((key for key in [7, 10]), max_edges=1, max_bytes=2).tolist() == [True, False]
    with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
        vectors.selected_factors([8], max_edges=edges, max_bytes=1)


def test_all_taxonomy_rule_words_and_empty_provider_unions(monkeypatch):
    codes = [("CPT", f"X{n:03}") for n in range(130)]
    monkeypatch.setattr(geography, "_normalized_taxonomy_codes", lambda identity: (True, [identity[1]]))
    graph = _graph(0, [14, 55], [(7,), (7,)], [(7,)], 0)
    frozen = geography.FrozenGeography([graph], codes)
    for position, entity in enumerate((1, 2)):
        frozen.add(
            position, {"geo_cell": "00012", "entity_type_code": entity, "taxonomy_codes": ["X063", "X127", "X129"]}
        )
    frozen.prepare()
    limits = SimpleNamespace(candidate_bytes=1000, prewarm_edges=100)
    for identity in (codes[63], codes[64], codes[127], codes[129]):
        expected = () if identity == codes[64] else (("00012", 1),)
        assert (
            frozen.best_cells({0: graph}, [(0, np.array([7]))], frozen.rules[identity], 1, Counter(), limits)
            == expected
        )
    empty = geography.FrozenGeography([], [])
    empty.prepare()
    assert empty.best_cells({}, [], None, 1, Counter(), limits) == ()


@pytest.mark.asyncio
async def test_cached_and_uncached_rank_cutoff_with_tied_zip_counts(monkeypatch):
    monkeypatch.setattr(geography, "_normalized_taxonomy_codes", lambda identity: (False, None))
    codes = (("CPT", "00123"), ("CPT", "00124"), ("CPT", "99214"))
    provider_count = 810
    graph = _graph(0, list(range(1, provider_count + 1)), [(7,)] * provider_count, [(7,)], 0)
    selections = [(0, np.array([7], dtype=np.uint32))]
    code_geometry = SimpleNamespace(codes=codes, selections=lambda identity: iter(selections))
    frozen = geography.FrozenGeography([graph], codes)
    for position in range(provider_count):
        frozen.add(position, {"geo_cell": f"{position:05d}", "entity_type_code": 1, "taxonomy_codes": []})
    frozen.prepare()
    expected_shapes = [("projection", rank, "CPT", "00123", f"{rank - 1:05d}", 1) for rank in range(1, 769)]
    for limit in (32, 8192):
        output = SimpleNamespace(driver=AsyncMock(), copy=AsyncMock(), projection_id="projection")
        counts = Counter()
        await geography.store_prewarm(
            output,
            [graph],
            code_geometry,
            frozen,
            SimpleNamespace(prewarm_heap=[]),
            counts,
            SimpleNamespace(candidate_bytes=limit, prewarm_edges=10000),
        )
        assert output.copy.await_args.args[-1] == expected_shapes
        assert counts["prewarm_shape_count"] == 768
        assert counts["prewarm_edges"] == (2 * provider_count + 1) * (2 if limit == 32 else 1)


@pytest.mark.asyncio
async def test_long_prewarm_uses_its_active_connection_and_preserves_order(monkeypatch):
    ticks = iter([0, 5, 31, 34, 62])
    monkeypatch.setattr(geography, "monotonic", lambda: next(ticks))
    driver = AsyncMock()
    codes = [("CPT", str(n)) for n in (4, 1, 3, 2)]
    assert [code async for code in geography._prewarm_identities(driver, codes)] == sorted(codes)
    assert [item.args for item in driver.execute.await_args_list] == [("SELECT 1",), ("SELECT 1",)]
