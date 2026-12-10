# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read exact provider-set memberships through the sealed graph's two factors."""

from __future__ import annotations

from dataclasses import dataclass
from typing import AsyncIterator

from api.ptg2_v4_graph import (
    V4GraphMemberLimitExceeded,
    V4RelationManifest,
    load_v4_graph_root,
    load_v4_relation_manifest,
    lookup_v4_relation_members,
)

FACTOR_BATCH_EDGES = 262_144


@dataclass(frozen=True)
class PricingFactorSource:
    """Both owner domains use the same snapshot-local factor keys."""

    schema: str
    providers: V4RelationManifest
    sets: V4RelationManifest
    factor_base: int
    factor_count: int

    @classmethod
    async def load(cls, session, tables):
        """Resolve both sides of the sealed provider graph and their shared key domain."""
        from api import ptg2_serving as serving

        schema = serving._payload_schema(tables)
        key = serving._required_shared_snapshot_key(tables)
        root = await load_v4_graph_root(session, key, schema_name=schema)
        relations_by_layout = {
            "pattern_v1": ("npi_patterns", "set_patterns", "pattern_sets"),
            "direct_v1": ("npi_groups_exact", "set_groups_direct", "group_sets_direct"),
        }
        if root.representation not in relations_by_layout:
            raise ValueError("unsupported pricing membership graph")
        manifests = [
            await load_v4_relation_manifest(session, snapshot_key=key, relation=name, schema_name=schema)
            for name in relations_by_layout[root.representation]
        ]
        providers, sets, inverse_manifest = manifests
        if sets.logical_member_count != inverse_manifest.logical_member_count:
            raise ValueError("pricing graph factor cardinalities disagree")
        return cls(schema, providers, sets, inverse_manifest.owner_base, inverse_manifest.owner_count)

    async def rows(
        self,
        session,
        *,
        providers: bool,
        max_factor_edges: int,
        owner_batch: int = 1024,
        edge_batch: int = FACTOR_BATCH_EDGES,
        close_batch=None,
    ) -> AsyncIterator[tuple[int, tuple[int, ...]]]:
        """Stream complete, ordered owners with bounded memory, including empty owners."""
        relation = self.providers if providers else self.sets
        from api.plan_pricing_projection_factor_generation import charge

        if min(owner_batch, edge_batch) <= 0:
            raise ValueError("pricing graph batch size must be positive")
        charge(relation.logical_member_count, max_factor_edges)
        start = relation.owner_base
        end = start + relation.owner_count
        observed = 0
        while start < end:
            batch_size = min(owner_batch, end - start)
            while True:
                owners = range(start, start + batch_size)
                try:
                    members_by_owner = await lookup_v4_relation_members(
                        session,
                        snapshot_key=relation.snapshot_key,
                        relation=relation.relation,
                        owner_keys=owners,
                        schema_name=self.schema,
                        max_members=min(edge_batch, max_factor_edges - observed),
                    )
                except V4GraphMemberLimitExceeded:
                    if close_batch:
                        await close_batch(session)
                    if batch_size == 1:
                        raise ValueError("pricing projection factor workload exceeds its calibrated bound") from None
                    batch_size //= 2
                    continue
                if close_batch:
                    await close_batch(session)
                break
            if len(members_by_owner) != batch_size:
                raise ValueError("pricing graph owner coverage is incomplete")
            for owner in owners:
                factors = members_by_owner.get(owner)
                self._validate_factors(factors)
                observed += len(factors)
                if observed > min(max_factor_edges, relation.logical_member_count):
                    raise ValueError("pricing graph exceeds its declared factor count")
                yield owner, factors
            start += batch_size
        if observed != relation.logical_member_count:
            raise ValueError("pricing graph factor count differs from the declared total")

    def _validate_factors(self, factors):
        if (
            factors is None
            or any(left >= right for left, right in zip(factors, factors[1:]))
            or (
                factors
                and (factors[0] < self.factor_base or factors[-1] >= min(2**32, self.factor_base + self.factor_count))
            )
        ):
            raise ValueError("pricing graph factors are incomplete or out of domain")
