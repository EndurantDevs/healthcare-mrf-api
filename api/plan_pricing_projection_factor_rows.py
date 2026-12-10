# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compact provider and set vectors for one bounded pricing membership graph."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from struct import pack
from tempfile import TemporaryFile

import numpy as np

from api.plan_pricing_projection_factor_generation import charge, copy_records
from api.plan_pricing_projection_factors import FACTOR_BATCH_EDGES
from api.plan_pricing_provider_factor_pack import pack_provider_factors


async def copy_factor_rows(driver, schema, table, columns, rows):
    """Box complete factor vectors only after budgeting each native COPY page."""
    page_rows = []
    page_edges = total_edges = 0
    for *fields, factors in rows:
        size = len(factors)
        charge(size, FACTOR_BATCH_EDGES)
        if len(page_rows) == 1024 or page_edges + size > FACTOR_BATCH_EDGES:
            await copy_records(driver, schema, table, columns, page_rows)
            page_rows.clear()
            page_edges = 0
        page_rows.append((*fields, factors.tolist()))
        page_edges += size
        total_edges += size
    await copy_records(driver, schema, table, columns, page_rows)
    return total_edges


async def copy_provider_factors(driver, schema, rows, counts, limits):
    """Write both provider encodings from the same validated, bounded source vector."""

    def packed_rows():
        """Keep both encodings and their accounting in the same COPY record."""
        for ordinal, npi, factors in rows:
            packed = pack_provider_factors(factors)
            # Reconcile the complete stored payload and its logical key after COPY.
            counts["provider_pack_checksum"] ^= int.from_bytes(sha256(pack(">iq", ordinal, npi) + packed).digest())
            counts["packed_provider_bytes"] += len(packed)
            charge(counts["packed_provider_bytes"], limits.candidate_bytes)
            yield ordinal, npi, packed, factors

    return await copy_factor_rows(
        driver,
        schema,
        "plan_pricing_factor_provider",
        ("binding_ordinal", "npi", "packed_factors", "factors"),
        packed_rows(),
    )


@dataclass(frozen=True)
class PricingFactorVectors:
    owner_base: int
    factor_base: int
    factor_count: int
    offsets: np.ndarray
    factors: np.ndarray

    @classmethod
    @contextmanager
    def allocate(cls, manifest, *, factor_base, factor_count, remaining_bytes):
        """Use a private file whose exact size is admitted before allocating."""
        offset_bytes = (manifest.owner_count + 1) * 8
        size = offset_bytes + manifest.logical_member_count * 4
        charge(size, remaining_bytes)
        with TemporaryFile() as backing:
            backing.truncate(size)
            mapped = np.memmap(backing, mode="r+", dtype=np.uint8, shape=size)
            offsets = np.ndarray(manifest.owner_count + 1, dtype="<u8", buffer=mapped)
            factors = np.ndarray(manifest.logical_member_count, dtype="<u4", buffer=mapped, offset=offset_bytes)
            yield cls(manifest.owner_base, factor_base, factor_count, offsets, factors)

    @property
    def byte_count(self):
        """Return the size of the two allocated vectors."""
        return self.offsets.nbytes + self.factors.nbytes

    async def fill(self, batches):
        """Record complete, ordered owners and verify their declared sizes."""
        position = 0
        owner_count = 0
        self.offsets[0] = 0
        async for owner, factors in batches:
            if owner != self.owner_base + owner_count or owner_count >= self.offsets.size - 1:
                raise ValueError("pricing graph owner order differs")
            end = position + len(factors)
            if end > self.factors.size:
                raise ValueError("pricing graph factor count exceeds allocation")
            self.factors[position:end] = factors
            owner_count += 1
            self.offsets[owner_count] = end
            position = end
        if owner_count != self.offsets.size - 1 or position != self.factors.size:
            raise ValueError("pricing graph coverage differs from allocation")
        self.offsets.flags.writeable = False
        self.factors.flags.writeable = False

    def factors_for(self, owner):
        """Read the stored factor slice for one validated owner."""
        position = owner - self.owner_base
        if not 0 <= position < self.offsets.size - 1:
            raise ValueError("pricing graph owner is out of domain")
        return self.factors[self.offsets[position] : self.offsets[position + 1]]

    def selected_factors(self, owners, *, max_edges, max_bytes):
        """Union the exact factors for selected owners without joining sets to providers."""
        charge(self.factor_count, max_bytes)
        selected = np.zeros(self.factor_count, dtype=np.bool_)
        positions = self.positions(owners)
        for _, factors, _ in self._gather(positions, max_edges=max_edges):
            selected[factors - self.factor_base] = True
        return selected

    def positions(self, owners):
        """Convert source owner keys to validated zero-based positions."""
        positions = (
            np.asarray(owners, dtype=np.int64)
            if isinstance(owners, (np.ndarray, list, tuple, range))
            else np.fromiter(owners, dtype=np.int64)
        ) - self.owner_base
        if positions.size and (positions.min() < 0 or positions.max() >= self.offsets.size - 1):
            raise ValueError("pricing graph owner is out of domain")
        return positions

    def edge_count(self, positions):
        """Count sparse owner edges before their data is read."""
        return int(np.sum(self.offsets[positions + 1] - self.offsets[positions], dtype=np.uint64))

    def _gather(self, positions, *, max_edges, batch_edges=262144):
        """Gather nonempty sparse owners into bounded edge buffers, with per-owner offsets."""
        seen = 0
        for start in range(0, len(positions), 8192):
            owners = positions[start : start + 8192]
            left = self.offsets[owners].astype(np.int64)
            lengths = self.offsets[owners + 1].astype(np.int64) - left
            is_nonempty = lengths > 0
            owners, left, lengths = owners[is_nonempty], left[is_nonempty], lengths[is_nonempty]
            ends = np.cumsum(lengths)
            seen += int(ends[-1]) if ends.size else 0
            charge(seen, max_edges)
            begin = 0
            while begin < owners.size:
                before = int(ends[begin - 1]) if begin else 0
                end = int(ends.searchsorted(before + batch_edges, side="right"))
                if end == begin:
                    for part in range(0, int(lengths[begin]), batch_edges):
                        offset = left[begin] + part
                        values = self.factors[offset : offset + min(batch_edges, lengths[begin] - part)]
                        yield owners[begin : begin + 1], values, np.array([0], dtype=np.intp)
                    begin += 1
                    continue
                count = lengths[begin:end]
                offsets = ends[begin:end] - before - count
                indices = np.repeat(left[begin:end] - offsets, count) + np.arange(int(ends[end - 1]) - before)
                yield owners[begin:end], self.factors[indices], offsets
                begin = end

    def matching_positions(self, positions, selected_factors, *, max_edges):
        """Return each matching sparse owner once, including owners spanning multiple edge batches."""
        if selected_factors.dtype != np.bool_ or selected_factors.shape != (self.factor_count,):
            raise ValueError("pricing factor selection domain differs")
        matches = []
        for owners, values, offsets in self._gather(positions, max_edges=max_edges):
            good = np.logical_or.reduceat(selected_factors[values - self.factor_base], offsets)
            matches.append(owners[good])
        return np.unique(np.concatenate(matches)) if matches else np.empty(0, dtype=np.intp)

    def matching_domain(self, selected_factors, *, batch_owners=8192, batch_edges=262144):
        """Scan compact edges in bounded contiguous blocks and return one bit per owner."""
        if (
            batch_owners < 1
            or batch_edges < 1
            or selected_factors.dtype != np.bool_
            or selected_factors.shape != (self.factor_count,)
        ):
            raise ValueError("pricing factor selection domain differs")
        selected = np.zeros(self.offsets.size - 1, dtype=np.bool_)
        start = 0
        while start < selected.size:
            end = min(start + batch_owners, selected.size)
            left = int(self.offsets[start])
            if int(self.offsets[end]) - left > batch_edges:
                end = start + int(self.offsets[start : end + 1].searchsorted(left + batch_edges, side="right")) - 1
                if end == start:
                    right = int(self.offsets[start + 1])
                    selected[start] = any(
                        selected_factors[self.factors[i : min(i + batch_edges, right)] - self.factor_base].any()
                        for i in range(left, right, batch_edges)
                    )
                    start += 1
                    continue
            offsets = self.offsets[start : end + 1]
            nonempty = np.flatnonzero(offsets[:-1] != offsets[1:])
            if nonempty.size:
                factors = self.factors[left : int(offsets[-1])]
                local = selected_factors[factors - self.factor_base] if self.factor_base else selected_factors[factors]
                starts = (offsets[nonempty] - left).astype(np.intp)
                selected[start + nonempty] = np.logical_or.reduceat(local, starts)
            start = end
        return selected
