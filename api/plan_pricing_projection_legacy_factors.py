# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Convert bounded explicit provider sets from shared V3 inputs to singleton factors."""

from dataclasses import dataclass
from itertools import batched
from tempfile import TemporaryFile

import numpy as np

from api.plan_pricing_projection_factor_generation import charge
from api.plan_pricing_projection_factor_rows import PricingFactorVectors, copy_factor_rows, copy_provider_factors
from api.plan_pricing_projection_v3_provider import (
    MAX_PROJECTION_PROVIDER_SETS,
    PROVIDER_SET_BATCH_SIZE,
    _binding_ordinal,
    _bounded_provider_memberships,
)


@dataclass(frozen=True)
class LegacySetVectors(PricingFactorVectors):
    """Only referenced set keys occupy space, including sets with no members."""

    owner_keys: np.ndarray

    @property
    def byte_count(self):
        """Include the original sparse set keys in the retained vector size."""
        return super().byte_count + self.owner_keys.nbytes

    def positions(self, owners):
        """Locate each original set key in the compact owner array."""
        keys = (
            np.asarray(owners, dtype=np.int64)
            if isinstance(owners, (list, tuple, range, np.ndarray))
            else np.fromiter(owners, dtype=np.int64)
        )
        positions = self.owner_keys.searchsorted(keys)
        if np.any(positions == self.owner_keys.size) or not np.array_equal(self.owner_keys[positions], keys):
            raise ValueError("pricing graph owner is out of domain")
        return positions

    def factors_for(self, owner):
        """Return the exact singleton factors of this provider set."""
        position = self.positions([owner])[0]
        return self.factors[self.offsets[position] : self.offsets[position + 1]]


async def _read_sets(session, binding, keys, state, limits, used_edges):
    from api import ptg2_serving as serving

    offsets = np.zeros(len(keys) + 1, dtype="<u8")
    references = []
    consumed = 0
    with TemporaryFile() as spool:
        for batch in batched(keys, PROVIDER_SET_BATCH_SIZE):
            ids = await serving._provider_set_ids_for_keys(session, binding.serving_tables, batch)
            if set(ids) != set(batch):
                raise ValueError("pricing projection provider-set identity is incomplete")
            provider_sets = [{"provider_set_key": key, "provider_set_id": ids[key]} for key in batch]
            remaining = min(limits.factor_edges - used_edges, limits.candidate_bytes // 8) - consumed
            _, memberships = await _bounded_provider_memberships(
                session, binding, provider_sets, state, max_batch_memberships=remaining
            )
            previous = consumed
            for key in batch:
                ordered = np.asarray(sorted(memberships[ids[key]]), dtype="<i8")
                ordered.tofile(spool)
                consumed += ordered.size
                references.append(ids[key])
                offsets[len(references)] = consumed
            state.provider_membership_count += consumed - previous
        spool.seek(0)
        members = np.fromfile(spool, dtype="<i8", count=consumed)
    return references, offsets, members


def _singleton_vectors(keys, offsets, members, remaining_bytes):
    npis = np.unique(members)
    # Account for the retained provider and set vectors before creating their arrays.
    size = 8 * len(keys) + offsets.nbytes + 4 * members.size + 12 * npis.size + 8
    size += npis.nbytes + npis.size * np.dtype(np.bool_).itemsize
    charge(size, remaining_bytes)
    factors = np.empty(members.size, dtype="<u4")
    for start in range(0, members.size, 65536):
        window = slice(start, start + 65536)
        factors[window] = npis.searchsorted(members[window])
    provider = PricingFactorVectors(
        0, 0, npis.size, np.arange(npis.size + 1, dtype="<u8"), np.arange(npis.size, dtype="<u4")
    )
    sets = LegacySetVectors(0, 0, npis.size, offsets, factors, np.asarray(keys, dtype="<i8"))
    return npis, provider, sets


async def _copy_sets(driver, schema, ordinal, keys, references, sets):
    def rows():
        """Keep the original set key and reference alongside the compact factor slice."""
        for position, (key, reference) in enumerate(zip(keys, references, strict=True)):
            factors = sets.factors[sets.offsets[position] : sets.offsets[position + 1]]
            yield ordinal, key, reference, factors.size, factors

    await copy_factor_rows(
        driver,
        schema,
        "plan_pricing_factor_set",
        ("binding_ordinal", "provider_set_key", "provider_set_ref", "membership_count", "factors"),
        rows(),
    )


async def store_legacy_factors(session, driver, schema, binding, active_sets, state, counts, limits):
    """Persist each original set and provider once; shared NPIs get the same factor."""
    from api.plan_pricing_projection_factor_build import BindingFactors

    charge(state.staged_provider_set_count + len(active_sets), MAX_PROJECTION_PROVIDER_SETS)
    keys = sorted(active_sets)
    charge((2 * len(keys) + 1) * 8, limits.candidate_bytes)
    refs, offsets, members = await _read_sets(session, binding, keys, state, limits, counts["source_factor_edges"])
    npis, providers, sets = _singleton_vectors(keys, offsets, members, limits.candidate_bytes)
    edges = npis.size + sets.factors.size
    charge(counts["source_factor_edges"] + edges, limits.factor_edges)
    state.staged_provider_set_count += len(keys)
    state.content_digest.update(memoryview(sets.owner_keys).cast("B"))
    for ref in refs:
        state.content_digest.update(bytes.fromhex(ref))
    ordinal = _binding_ordinal(binding)
    await _copy_sets(driver, schema, ordinal, keys, refs, sets)
    provider_rows = (
        (ordinal, int(npi), providers.factors[position : position + 1]) for position, npi in enumerate(npis)
    )
    await copy_provider_factors(driver, schema, provider_rows, counts, limits)
    counts.update(
        source_factor_edges=edges,
        factor_edge_count=edges,
        provider_factor_count=npis.size,
        provider_set_count=len(keys),
    )
    return BindingFactors(ordinal, providers, sets, npis, np.ones(npis.size, dtype=np.bool_))
