# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Independent expanded membership oracles for compact pricing inputs."""

import json
from collections import Counter
from types import SimpleNamespace
from unittest.mock import AsyncMock

import numpy as np
import pytest

from api import plan_pricing_projection_factor_build as build
from api import plan_pricing_projection_factors as graph
from api.plan_pricing_projection_factor_generation import FactorLimits


@pytest.mark.parametrize("stride", [1, 3])
async def test_provider_lookup_streams_matching_keys_across_batches(monkeypatch, stride):
    """Keep the original provider ordinals when sending dense and sparse lookup pages."""
    admitted = np.zeros(8193, dtype=np.bool_)
    admitted[1::stride] = True
    expected = np.arange(1, admitted.size, stride)
    owner_base = 17
    pages = []
    flatnonzero = np.flatnonzero

    def bounded_indices(mask):
        assert mask.size <= 2048
        return flatnonzero(mask)

    async def lookup(_session, *, npi_keys, **kwargs):
        pages.append(tuple(npi_keys))
        return {key: key + 1000000000 for key in npi_keys}

    async def copy_rows(_driver, _schema, rows, _counts, _limits):
        stored_rows = list(rows)
        assert stored_rows == [(0, key + 1000000000, (key,)) for key in pages[-1]]
        return len(stored_rows)

    monkeypatch.setattr(np, "flatnonzero", bounded_indices)
    monkeypatch.setattr(build, "v4_npi_values_for_keys", lookup)
    monkeypatch.setattr(build, "close_source_cursors", AsyncMock())
    monkeypatch.setattr(build, "copy_provider_factors", copy_rows)
    factor_source = SimpleNamespace(providers=SimpleNamespace(owner_count=admitted.size, snapshot_key=1), schema="test")
    providers = SimpleNamespace(owner_base=owner_base, matching_domain=lambda _: admitted, factors_for=lambda k: (k,))
    output = SimpleNamespace(driver=None, schema="test", counts=Counter(), limits=None)
    npis, mask = await build._store_providers(None, output, 0, factor_source, providers, None)
    assert mask is admitted and np.all(npis[~admitted] == 0)
    assert np.array_equal(npis[expected], 1000000000 + owner_base + expected)
    assert max(map(len, pages)) == 2048
    assert np.array_equal(np.concatenate(pages), owner_base + expected)


async def test_retries_only_an_oversized_vector_batch_and_checks_declared_totals(monkeypatch):
    members_by_owner = {7: (2, 3), 8: (), 9: (2, 3, 4), 10: (4,)}
    calls = Counter()

    async def read(_session, *, owner_keys, max_members, **_):
        owners = tuple(owner_keys)
        calls[owners] += 1
        if sum(len(members_by_owner[o]) for o in owners) > max_members:
            raise graph.V4GraphMemberLimitExceeded("limited")
        return {key: members_by_owner[key] for key in owners}

    monkeypatch.setattr(graph, "lookup_v4_relation_members", read)
    manifest = SimpleNamespace(
        snapshot_key=1, relation="set_patterns", owner_base=7, owner_count=4, logical_member_count=6
    )
    factor_reader = graph.PricingFactorSource("public", manifest, manifest, 2, 3)
    assert (
        dict(
            [
                pair
                async for pair in factor_reader.rows(
                    None, providers=False, max_factor_edges=6, owner_batch=4, edge_batch=3
                )
            ]
        )
        == members_by_owner
    )
    assert calls[(7, 8, 9, 10)] == 1

    async def consume(**options):
        """Exhaust the bounded source stream so validation reaches its terminal count."""
        return [pair async for pair in factor_reader.rows(None, **options)]

    with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
        await consume(providers=True, max_factor_edges=5)
    with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
        await consume(providers=False, max_factor_edges=6, edge_batch=2)
    members_by_owner[9] = (2, 4, 3)
    with pytest.raises(ValueError, match="out of domain"):
        await consume(providers=True, max_factor_edges=6)
    members_by_owner[9] = (2, 3)
    with pytest.raises(ValueError, match="declared total"):
        await consume(providers=True, max_factor_edges=6)


def test_factor_limits_require_exact_positive_integer_settings(monkeypatch):
    limit_by_name = {"source_occurrences": 1, "factor_edges": 2, "candidate_bytes": 3, "prewarm_edges": 4}
    key = "HLTHPRT_PLAN_PRICING_FACTOR_LIMITS"
    monkeypatch.setenv(key, json.dumps(limit_by_name))
    assert FactorLimits.load() == FactorLimits(1, 2, 3, 4)
    for invalid in (
        list(limit_by_name),
        {**limit_by_name, "factor_edges": True},
        {**limit_by_name, "candidate_bytes": 0},
    ):
        monkeypatch.setenv(key, json.dumps(invalid))
        with pytest.raises(ValueError, match="factor work limits are not calibrated"):
            FactorLimits.load()


def test_dense_source_pages_preserve_singletons_and_bound_grouped_reads():
    from types import SimpleNamespace

    from api.plan_pricing_projection_dense import MAX_CODE_OCCURRENCES, _source_pages

    rows_by_identity = {("CPT", str(key).zfill(3)): [{"code_key": key, "rate_count": 1}] for key in range(66)}
    largest_rows = [{"code_key": 99, "rate_count": MAX_CODE_OCCURRENCES}]
    rows_by_identity[("CPT", "999")] = largest_rows
    pages = list(_source_pages(SimpleNamespace(code_rows_by_identity=rows_by_identity)))
    assert [(len(page), count) for page, count in pages] == [(64, 64), (2, 2), (1, MAX_CODE_OCCURRENCES)]
    assert [identity for page, _ in pages for identity, _, _ in page] == sorted(rows_by_identity)
    largest_rows[0]["rate_count"] += 1
    with pytest.raises(ValueError, match="code occurrence bound exceeded"):
        list(_source_pages(SimpleNamespace(code_rows_by_identity=rows_by_identity)))


def test_provider_factor_pack_is_lossless_and_bounded():
    import zlib
    from struct import pack

    import numpy as np

    from api.plan_pricing_provider_factor_pack import pack_provider_factors, unpack_provider_factors

    for keys in ([0], [1, 2000, 2**32 - 1], np.arange(graph.FACTOR_BATCH_EDGES, dtype=np.uint32)):
        packed_factors = pack_provider_factors(keys)
        assert np.array_equal(unpack_provider_factors(packed_factors), keys)
        assert np.array_equal(unpack_provider_factors(packed_factors, len(keys)), keys)
    for invalid in ([], [1, 1], [1, 0], [-1], [2**32], [1.5], [True], [[1]], range(graph.FACTOR_BATCH_EDGES + 1)):
        with pytest.raises(ValueError):
            pack_provider_factors(invalid)
    valid = pack_provider_factors([1, 2])
    for damaged in (
        b"",
        valid[:-1],
        valid + b"extra",
        valid + valid,
        pack("<I", 0) + valid[4:],
        pack("<I", graph.FACTOR_BATCH_EDGES + 1) + valid[4:],
        b"\x00" * 3,
        valid[:4] + b"invalid",
        valid[:4] + zlib.compress(pack("<II", 1, 0)),
        valid[:4] + zlib.compress(pack("<II", 2**32 - 1, 1)),
        valid[:4] + zlib.compress(bytes(4)),
        valid[:4] + zlib.compress(bytes(4000)),
        valid[:4] + bytes(4000),
    ):
        with pytest.raises(ValueError):
            unpack_provider_factors(damaged)
    for count in (True, 1, 3):
        with pytest.raises(ValueError):
            unpack_provider_factors(valid, count)


async def test_price_aliases_are_checked_within_their_exact_source(monkeypatch):
    from api import ptg2_db_sidecars as sidecars
    from api.plan_pricing_projection_factor_build import _bindings_with_price_cache

    def binding(snapshot):
        return SimpleNamespace(serving_tables=SimpleNamespace(uses_shared_blocks=True, shared_snapshot_key=snapshot))

    async def identities(_session, _snapshot, _kind, blocks, _schema, _maximum):
        return {block: (b"a" * 32, 1, 1) for block in blocks}

    monkeypatch.setattr(sidecars, "_price_membership_block_identities", identities)
    state = SimpleNamespace()
    first, second = binding(11), binding(12)
    limits = FactorLimits(100, 100, 1 << 20, 100)
    admitted_bindings = _bindings_with_price_cache([first, second, first], state, limits)
    for expected in [first, second]:
        current = next(admitted_bindings)
        assert current is expected and not state.price_membership_alias_cache.identity_by_block
        await sidecars._preflight_price_membership_aliases_from_db(
            None,
            current.serving_tables.shared_snapshot_key,
            [0],
            block_span=1,
            cache=state.price_membership_alias_cache,
        )
    assert next(admitted_bindings) is first
    with pytest.raises(sidecars.PTG2ManifestArtifactError, match="incompatible physical alias"):
        await sidecars._preflight_price_membership_aliases_from_db(
            None, 11, [1], block_span=1, cache=state.price_membership_alias_cache
        )
    admitted_bindings.close()
    assert not state.price_membership_alias_cache.identity_by_block


async def test_combined_storage_bound_includes_provider_packs_with_no_geography():
    from api.plan_pricing_projection_factor_geography import freeze_geography

    counts = Counter(code_pack_stored_byte_count=10, factor_edge_count=5, packed_provider_bytes=30)
    with pytest.raises(ValueError, match="calibrated bound"):
        await freeze_geography(None, None, [], None, None, counts, FactorLimits(100, 100, 79, 100))
