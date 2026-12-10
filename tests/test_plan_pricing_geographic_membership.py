# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded exact membership across sparse key ranges and multiple ZIP mask words."""

import numpy as np
import pytest

from api.plan_pricing_geographic_membership import MAX_CELL_WORD_BYTES, PricedMembership
from api.plan_pricing_projection_contract import PlanPricingProjectionUnsupported


@pytest.mark.parametrize("factor", [2, 2**32 - 1])
def test_priced_factor_union_spans_zip_words_and_deduplicates_card_paths(factor):
    cheap = ((2, 1),)
    expensive = ((4, 3),)
    membership = PricedMembership.from_sets(
        [(np.array([0, factor]), cheap), (np.array([factor]), expensive)], 130, MAX_CELL_WORD_BYTES
    )
    covered = 1 | (1 << 64) | (1 << 129)
    minimum, visits = membership.record(np.array([0, 1, factor], dtype=np.uint32), covered)
    assert minimum == 2 and visits == 6
    assert membership.record(np.array([1], dtype=np.uint32), 1) == (None, 0)
    assert list(membership.matching_sets()) == [(cheap, covered), (expensive, covered)]

    selected = np.zeros(membership.ranks.size, dtype=np.uint64)
    selected[membership.matched_offsets(np.array([0, factor], dtype=np.uint32))] |= np.uint64(1)
    selected[membership.matched_offsets(np.array([0], dtype=np.uint32))] |= np.uint64(1 << 63)
    assert list(membership.card_rates(selected)) == [(cheap, 1 | (1 << 63)), (expensive, 1)]
    assert membership.map_bytes <= MAX_CELL_WORD_BYTES


def test_priced_factor_map_refuses_before_allocating_an_oversized_scope():
    with pytest.raises(PlanPricingProjectionUnsupported):
        PricedMembership.from_sets([(np.array([0, 100000]), ((3, 1),))], 512, 16)
