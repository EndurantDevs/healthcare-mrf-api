# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Match sorted provider factors to only the provider sets that price the requested code."""

from dataclasses import dataclass

import numpy as np

from api.plan_pricing_projection_contract import PlanPricingProjectionUnsupported

MAX_CELL_WORD_BYTES = 64 * 1024**2
MAX_SET_EDGES = 8_000_000


def check_bound(count, limit):
    """Refuse a request that exceeds its measured work or allocation budget."""
    if count > limit:
        raise PlanPricingProjectionUnsupported("the selected geography exceeds the pricing request work bound")


def positions(mask):
    """Yield the zero-based indices of the set bits."""
    while mask:
        bit = mask & -mask
        yield bit.bit_length() - 1
        mask ^= bit


@dataclass
class PricedMembership:
    """One binding's rate ranks and cell membership for the priced factor domain."""

    base: int
    keys: np.ndarray | None
    rates: list
    ranks: np.ndarray
    sets: list
    cell_words: np.ndarray

    @classmethod
    def from_sets(cls, sets, cell_count, available_bytes):
        """Use offsets for dense keys and a sorted index for sparse key ranges."""
        keys = np.unique(np.concatenate([factors for factors, _ in sets]))
        base, span = int(keys[0]), int(keys[-1]) - int(keys[0]) + 1
        words = (cell_count + 63) // 64
        use_offsets = span * (4 + 8 * words) <= available_bytes and span <= max(8192, 32 * len(keys))
        slots = span if use_offsets else len(keys)
        check_bound(slots * (4 + 8 * words) + (0 if use_offsets else keys.nbytes), available_bytes)
        minima = sorted({rates[0][0] for _, rates in sets})
        rank_by_rate = {rate: rank for rank, rate in enumerate(minima)}
        ranks = np.full(slots, len(minima), dtype=np.int32)
        indexed_sets = []
        for factors, rates in sets:
            offsets = (factors - base if use_offsets else keys.searchsorted(factors)).astype(np.int32)
            ranks[offsets] = np.minimum(ranks[offsets], rank_by_rate[rates[0][0]])
            indexed_sets.append((offsets, rates))
        return cls(
            base, None if use_offsets else keys, minima, ranks, indexed_sets, np.zeros((words, slots), dtype="<u8")
        )

    @property
    def map_bytes(self):
        """Report the live lookup and ZIP mask allocation for this binding."""
        return self.ranks.nbytes + self.cell_words.nbytes + (0 if self.keys is None else self.keys.nbytes)

    def matched_offsets(self, factors):
        """Return each priced factor once for one sorted provider vector."""
        if self.keys is None:
            start, end = factors.searchsorted([self.base, self.base + self.ranks.size])
            offsets = factors[start:end] - self.base
            return offsets[self.ranks[offsets] < len(self.rates)]
        slots = self.keys.searchsorted(factors)
        is_in_range = slots < len(self.keys)
        slots = slots[is_in_range]
        return slots[self.keys[slots] == factors[is_in_range]]

    def record(self, factors, cell_mask):
        """Mark the provider's eligible ZIPs and return its cheapest matching rate."""
        offsets = self.matched_offsets(factors)
        if not offsets.size:
            return None, 0
        word = 0
        visits = 0
        while cell_mask:
            bits = cell_mask & 0xFFFFFFFFFFFFFFFF
            if bits:
                self.cell_words[word, offsets] |= np.uint64(bits)
                visits += offsets.size
            word += 1
            cell_mask >>= 64
        return self.rates[int(self.ranks[offsets].min())], visits

    def matching_sets(self):
        """Yield each priced set once with the union of its eligible ZIPs."""
        for offsets, rates in self.sets:
            words = np.bitwise_or.reduce(self.cell_words[:, offsets], axis=1)
            mask = int.from_bytes(words.astype("<u8", copy=False).tobytes(), "little")
            if mask:
                yield rates, mask

    def card_rates(self, selected):
        """Intersect each priced set with at most 64 selected cards at a time."""
        for offsets, rates in self.sets:
            mask = int(np.bitwise_or.reduce(selected[offsets]))
            if mask:
                yield rates, mask
