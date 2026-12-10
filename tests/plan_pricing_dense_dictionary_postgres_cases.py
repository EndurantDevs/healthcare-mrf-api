# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compare dense price hydration with the canonical reader over real source blocks."""

from collections import Counter
from hashlib import sha256
from tempfile import TemporaryFile
from types import SimpleNamespace
from unittest.mock import AsyncMock

import meteorjson as orjson
import numpy as np
import pytest
from sqlalchemy import text

from api import plan_pricing_dense_price_dictionary as dictionary
from api import plan_pricing_projection_dense as dense
from api import plan_pricing_projection_factor_build as build
from api import plan_pricing_projection_factor_storage as storage
from api import plan_pricing_projection_v3_price as canonical
from api import ptg2_serving as serving
from api.plan_pricing_projection_factor_generation import FactorLimits
from api.plan_pricing_projection_v3_types import _BuildState
from api.ptg2_price_hydration_cache import PriceHydrationCache
from process.ptg_parts import ptg2_serving_binary_v3 as codec
from tests import ptg2_candidate_audit_batch_postgres_schema as blocks
from tests.test_ptg2_price_hydration_cache import _serving_tables
from tests.test_ptg2_v3_bounded_readers import _grouped_payload, _shard_block_key


async def _dictionary_source(connection, schema, monkeypatch, *, invalid_rate=False):
    for template in (*blocks.CANDIDATE_SCHEMA_DDL_TEMPLATES[:3], blocks.CANDIDATE_SCHEMA_DDL_TEMPLATES[-1]):
        await connection.exec_driver_sql(template.format(schema=schema))
    await connection.exec_driver_sql(
        f"INSERT INTO {schema}.ptg2_v3_snapshot_layout VALUES (41,'sealed','shared_blocks_v3')"
    )
    await connection.exec_driver_sql(f"INSERT INTO {schema}.ptg2_v3_price_attr VALUES (41,'service_code',1,'[\"11\"]')")

    async def execute(statement, **params):
        return await connection.execute(text(statement), params)

    monkeypatch.setattr(blocks, "db", SimpleNamespace(status=execute))
    monkeypatch.setattr(serving, "PTG2_SCHEMA", schema)
    monkeypatch.setattr(serving, "PRICE_HYDRATION_CACHE", PriceHydrationCache(256 * 1024))
    serving_tables = _serving_tables(
        price_key_block_span=1, atom_key_block_span=1, price_dictionary_item_count=66, price_dictionary_block_bytes=2048
    )
    refs = b"".join(k.to_bytes(16, "big") for k in range(66))
    await blocks.insert_shared_block(
        schema, 41, object_kind="by_code_price_dictionary", raw_payload=refs, coordinates=((0, 0),), entry_count=66
    )
    for key, atoms in ((0, (0, 0, 32, 64)), (65, (32, 64))):
        await blocks.insert_shared_block(
            schema,
            41,
            object_kind="price_set_atom_memberships_v3",
            raw_payload=codec.encode_price_memberships(((key, atoms),), 24),
            coordinates=((key, 0),),
            entry_count=1,
        )
    attrs = tuple(1 if spec[0] == "service_code" else None for spec in serving._ptg2_price_atom_attr_specs())
    for key, rate in ((0, "1.00"), (32, "1.0"), (64, "invalid" if invalid_rate else "0")):
        atom_block = codec.encode_price_atoms((codec.PTG2V3PriceAtomRecord(rate, attrs),))
        await blocks.insert_shared_block(
            schema, 41, object_kind="price_atoms_v3", raw_payload=atom_block, coordinates=((key, 0),), entry_count=1
        )
    return SimpleNamespace(serving_tables=serving_tables, binding={"ordinal": 3})


async def _write_dictionary(conn, schema, binding):
    state = _BuildState(sha256())
    counts = Counter()
    used = np.zeros(66, dtype=np.bool_)
    used[[0, 65]] = True
    driver = (await conn.get_raw_connection()).driver_connection
    retained = await dictionary.freeze_prices(
        conn, driver, schema, binding, used, state, SimpleNamespace(candidate_bytes=2**20), counts
    )
    assert np.array_equal(retained, used)
    assert counts["price_dictionary_rows"] == 2
    result = await driver.fetch(
        f'SELECT price_key,price_set_ref,negotiated_rates,rate_multiplicities FROM "{schema}".plan_pricing_factor_price WHERE binding_ordinal=3 ORDER BY price_key'
    )
    assert not await driver.fetchval(
        "SELECT EXISTS(SELECT FROM pg_tables WHERE schemaname=$1 AND tablename=ANY($2::text[]))",
        schema,
        ["atom_rates", "selected_atoms", "price_memberships"],
    )
    return result, state.content_digest.hexdigest(), counts["price_dictionary_atoms"]


@pytest.mark.asyncio
async def test_dense_dictionary_matches_warm_and_cold_prices(dense_connection, monkeypatch):
    conn, schema, _ = dense_connection
    binding = await _dictionary_source(conn, schema, monkeypatch)
    keys = [(f"{key:032x}", key) for key in (0, 65)]
    cold = await canonical._price_batch_rates(conn, binding, tuple(keys))
    hits = serving.PRICE_HYDRATION_CACHE.metrics().hits
    assert await canonical._price_batch_rates(conn, binding, tuple(keys)) == cold
    assert serving.PRICE_HYDRATION_CACHE.metrics().hits > hits
    read_attributes = AsyncMock(wraps=serving._version_three_dictionary_query)
    read_atoms = AsyncMock(wraps=serving._version_three_price_atoms)
    monkeypatch.setattr(serving, "_version_three_dictionary_query", read_attributes)
    monkeypatch.setattr(serving, "_version_three_price_atoms", read_atoms)
    rows, digest, atom_count = await _write_dictionary(conn, schema, binding)
    expected_digest = sha256()
    for (ref, key), row in zip(keys, rows, strict=True):
        rates, counts = zip(*sorted(Counter(cold[ref]).items()), strict=True)
        assert tuple(row) == (key, ref, list(rates), list(counts))
        expected_digest.update(orjson.dumps([3, key, ref, list(map(str, rates)), counts]))
    assert digest == expected_digest.hexdigest() and atom_count == 4
    assert [key for call in read_atoms.await_args_list for key in call.args[2]] == [0, 32, 64]
    read_attributes.assert_awaited_once()


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        ("missing membership", "missing|incomplete"),
        ("missing atom", "missing|incomplete"),
        ("aliased membership", "incompatible physical alias"),
        ("missing attribute", "dictionary key is missing"),
        ("malformed attribute", "malformed"),
        ("invalid rate", "non-numeric"),
    ],
)
@pytest.mark.asyncio
async def test_dense_dictionary_refuses_damaged_source(dense_connection, monkeypatch, damage, message):
    conn, schema, _ = dense_connection
    binding = await _dictionary_source(conn, schema, monkeypatch, invalid_rate=damage == "invalid rate")
    mapping = f'"{schema}".ptg2_v3_snapshot_block'
    damage_by_kind = {
        "missing membership": f"DELETE FROM {mapping} WHERE object_kind='price_set_atom_memberships_v3' AND block_key=65",
        "missing atom": f"DELETE FROM {mapping} WHERE object_kind='price_atoms_v3' AND block_key=32",
        "aliased membership": f"""UPDATE {mapping} m SET block_hash=s.block_hash FROM {mapping} s WHERE m.block_key=65
                AND s.block_key=0 AND m.object_kind=s.object_kind AND s.object_kind='price_set_atom_memberships_v3'""",
        "missing attribute": f'DELETE FROM "{schema}".ptg2_v3_price_attr',
        "malformed attribute": f"""UPDATE "{schema}".ptg2_v3_price_attr SET value='bad'""",
    }
    if damage in damage_by_kind:
        await conn.exec_driver_sql(damage_by_kind[damage])
    with pytest.raises((ValueError, serving.PTG2ManifestArtifactError), match=message):
        async with conn.begin_nested():
            await _write_dictionary(conn, schema, binding)
    assert (
        await conn.exec_driver_sql(f'SELECT count(*) FROM "{schema}".plan_pricing_factor_price WHERE binding_ordinal=3')
    ).scalar_one() == 0


@pytest.mark.asyncio
async def test_dense_dictionary_bounds_atom_pages_and_rolls_back_excess_work(dense_connection, monkeypatch):
    conn, schema, _ = dense_connection
    binding = await _dictionary_source(conn, schema, monkeypatch)
    monkeypatch.setattr(dictionary, "MAX_PRICE_HYDRATION_ATOMS", 4)
    await conn.exec_driver_sql("DECLARE membership_probe CURSOR FOR SELECT 1")
    async for _, _memberships in dictionary._membership_pages(conn, binding.serving_tables, [65], 24):
        portals = await conn.exec_driver_sql("SELECT count(*) FROM pg_cursors WHERE name='membership_probe'")
        assert portals.scalar_one() == 0
    parts = [keys async for keys, _ in dictionary._membership_pages(conn, binding.serving_tables, [0, 65], 24)]
    assert parts == [[0], [65]]
    monkeypatch.setattr(dictionary, "MAX_PRICE_HYDRATION_ATOMS", 3)
    with pytest.raises(dictionary.ManifestReadLimitError, match="atom limit"):
        async for _ in dictionary._membership_pages(conn, binding.serving_tables, [0], 24):
            pytest.fail("oversized singleton was hydrated")
    limits = SimpleNamespace(candidate_bytes=1)
    driver = (await conn.get_raw_connection()).driver_connection
    state = _BuildState(sha256())
    with pytest.raises(ValueError, match="workload exceeds its calibrated bound"):
        async with conn.begin_nested():
            await dictionary.freeze_prices(
                conn, driver, schema, binding, np.array([False] * 65 + [True]), state, limits, Counter()
            )
    retained = await dictionary.freeze_prices(
        conn, driver, schema, binding, np.zeros(66, dtype=np.bool_), state, limits, Counter()
    )
    assert retained.size == 66 and not retained.any()


async def _forward_source(conn, schema, monkeypatch):
    binding = await _dictionary_source(conn, schema, monkeypatch)
    await conn.exec_driver_sql(
        f'CREATE TABLE "{schema}".ptg2_v3_provider_set(snapshot_key bigint,provider_set_key int,provider_count int,provider_set_global_id_128 bytea)'
    )
    await conn.exec_driver_sql(
        f'INSERT INTO "{schema}".ptg2_v3_provider_set '
        "SELECT 41,k,n,decode(md5(k::text),'hex') FROM (VALUES(7,2),(11,1),(17,0)) s(k,n)"
    )
    code, empty_code = ("HCPCS", "A0428"), ("HCPCS", "A0430")
    for code_key, entries in ((7, [(7, [(0, 0), (0, 0)]), (11, [(65, 0)]), (17, [(65, 0)])]), (8, [(17, [(65, 0)])])):
        await blocks.insert_shared_block(
            schema,
            41,
            object_kind="by_code_provider_shard_v1",
            raw_payload=_grouped_payload(1, entries),
            coordinates=((_shard_block_key(code_key, 0), 0),),
            entry_count=len(entries),
        )
    binding.code_rows_by_identity = {
        code: [{"code_key": 7, "rate_count": 4, "plan_id": plan} for plan in ("a", "a", "b")],
        empty_code: [{"code_key": 8, "rate_count": 1, "plan_id": "b"}],
    }
    return binding, code, empty_code


@pytest.mark.asyncio
async def test_dense_code_build_preserves_aliases_empty_sets_and_source_counts(dense_connection, monkeypatch):
    conn, schema, projection = dense_connection
    binding, code, empty_code = await _forward_source(conn, schema, monkeypatch)
    await conn.exec_driver_sql(
        f'INSERT INTO "{schema}".plan_pricing_factor_set '
        "SELECT 3,k,md5(k::text),n FROM (VALUES(7,2),(11,1),(17,0)) s(k,n)"
    )
    reads = []
    native_lookup = dense.sidecars.lookup_forward_occurrences_batch_from_db

    async def record_lookup(session, keys, **options):
        keys = tuple(keys)
        reads.append((sorted(keys), options["max_occurrences"]))
        return await native_lookup(session, keys, **options)

    monkeypatch.setattr(dense.sidecars, "lookup_forward_occurrences_batch_from_db", record_lookup)
    monkeypatch.setattr(dense, "DENSE_BINDING_THRESHOLD", 12)
    driver = (await conn.get_raw_connection()).driver_connection
    counts = Counter()
    with TemporaryFile() as spool:
        geometry = build.CodeGeometry(spool)
        await build._store_codes(
            conn, driver, schema, [binding], geometry, _BuildState(sha256()), counts, FactorLimits(13, 128, 2**20, 128)
        )
        assert reads == [([7, 8], 13)]
        assert geometry.sets == {3: {7, 11, 17}}
        assert [(ordinal, keys.tolist()) for ordinal, keys in geometry.selections(code)] == [(3, [7, 11])]
    assert [
        counts[key]
        for key in (
            "source_code_count",
            "priced_code_count",
            "source_occurrence_count",
            "rate_profile_count",
            "rate_occurrence_count",
        )
    ] == [2, 1, 13, 2, 4]
    facts = (await storage.read_code_facts(conn, projection, code, [3]))[3]
    assert facts.source_occurrences == 12
    assert facts.rates_by_set == {7: ((0, 6), (1, 18)), 11: ((0, 3), (1, 3))}
    assert sorted((occ["provider_set_key"], occ["occurrence_multiplicity"]) for occ in facts.occurrences) == [
        (7, 2),
        (7, 4),
        (11, 1),
        (11, 2),
    ]
    empty = (await storage.read_code_facts(conn, projection, empty_code, [3]))[3]
    assert empty.source_occurrences == 1 and not empty.rates_by_set and not empty.occurrences
