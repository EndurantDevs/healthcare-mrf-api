# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for set-first direct_v1 exact billing transposition."""

from __future__ import annotations

import struct
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from api import ptg2_billing_exact_reader as reader
from api import ptg2_serving as serving
from api import ptg2_v4_graph as graph
from api.ptg2_v4_graph import V4GraphRoot, V4HeavyOwner, V4HotSourceWorkLimitExceeded
from tests.ptg2_v4_provider_prefix_support import Coordinate, sealed_v4_hot_prefix


def _tables(**hot_overrides: int) -> serving.PTG2ServingTables:
    return serving.PTG2ServingTables(
        arch_version="postgres_binary_v3",
        shared_snapshot_key=17,
        storage_generation="shared_blocks_v4",
        cold_lookup_contract="ptg_v3_cold_v2",
        shared_block_layout="packed_snapshot_maps_v4",
        source_count=1,
        provider_graph_v4_hot_prefix=sealed_v4_hot_prefix(**hot_overrides),
    )


def _pack_heavy_fragment(
    owner: V4HeavyOwner,
    member_keys: tuple[int, ...],
) -> bytes:
    bitmap_bytes = bytearray((owner.member_span + 7) // 8)
    for member_key in member_keys:
        bit_index = member_key - owner.member_base
        bitmap_bytes[bit_index // 8] |= 1 << (bit_index % 8)
    logical = (
        b"PTG2V4BM"
        + struct.pack("<IIII", owner.owner_key, owner.member_base, owner.member_span, owner.member_count)
        + bytes(bitmap_bytes)
    )
    frame_header = struct.pack(
        "<8sIIIIII",
        b"PTG2V4BF",
        owner.owner_key,
        owner.member_base,
        owner.member_span,
        owner.member_count,
        0,
        owner.member_count,
    )
    return frame_header + logical


class _DirectRelationStore:
    """In-memory paged regular relation backed by packed u32 member blocks."""

    def __init__(
        self,
        relation: str,
        members_by_owner: dict[int, tuple[int, ...]],
        *,
        owner_count: int,
        member_page_bytes: int = 16384,
        locator_page_bytes: int = 16380,
        locator_owner_span: int = 1365,
        heavy_owners: dict[int, tuple[V4HeavyOwner, tuple[int, ...]]] | None = None,
    ) -> None:
        self.relation = relation
        self.member_kind = f"v4_{relation}_members_v1"
        self.locator_kind = f"v4_{relation}_locators_v1"
        self.heavy_kind = f"v4_{relation}_heavy_bitmap_v1"
        self.owner_count = owner_count
        self.member_page_bytes = member_page_bytes
        self.locator_page_bytes = locator_page_bytes
        self.locator_owner_span = locator_owner_span
        self.heavy_entries = heavy_owners or {}
        self.corrupt_locator_owner: int | None = None
        self.vector: list[int] = []
        self.locators: dict[int, tuple[int, int]] = {}
        for owner_key in sorted(members_by_owner):
            members = members_by_owner[owner_key]
            self.locators[owner_key] = (len(self.vector), len(members))
            self.vector.extend(members)
        heavy_total = sum(owner.member_count for owner, _ in self.heavy_entries.values())
        self.manifest = graph.V4RelationManifest(
            snapshot_key=17,
            relation=relation,
            member_object_kind=self.member_kind,
            locator_object_kind=self.locator_kind,
            owner_base=0,
            owner_count=owner_count,
            logical_member_count=len(self.vector) + heavy_total,
            vector_member_count=len(self.vector),
            member_width=4,
            member_page_bytes=member_page_bytes,
            locator_page_bytes=locator_page_bytes,
            locator_owner_span=locator_owner_span,
        )

    def locator_block(self, page_key: int) -> tuple[Coordinate, graph._CachedPhysicalBlock]:
        entry_count = min(self.locator_owner_span, self.owner_count - page_key)
        parts: list[bytes] = []
        for local_index in range(entry_count):
            owner_key = page_key + local_index
            offset, count = self.locators.get(owner_key, (0, 0))
            if owner_key == self.corrupt_locator_owner:
                count = len(self.vector) + 1
            parts.append(struct.pack("<QI", offset, count))
        block_hash = f"loc:{self.relation}:{page_key}".encode().ljust(32, b"\0")[:32]
        payload = b"".join(parts)
        return (
            Coordinate(page_key, block_hash, entry_count),
            graph._CachedPhysicalBlock(block_hash, self.locator_kind, entry_count, payload),
        )

    def member_block(self, page_key: int) -> tuple[Coordinate, graph._CachedPhysicalBlock]:
        members_per_page = self.manifest.members_per_page
        members = self.vector[page_key : page_key + members_per_page]
        block_hash = f"mem:{self.relation}:{page_key}".encode().ljust(32, b"\0")[:32]
        payload = struct.pack(f"<{len(members)}I", *members)
        return (
            Coordinate(page_key, block_hash, len(members)),
            graph._CachedPhysicalBlock(block_hash, self.member_kind, len(members), payload),
        )

    def heavy_block(self, owner_key: int) -> tuple[Coordinate, graph._CachedPhysicalBlock]:
        owner, members = self.heavy_entries[owner_key]
        block_hash = f"hvy:{self.relation}:{owner_key}".encode().ljust(32, b"\0")[:32]
        payload = _pack_heavy_fragment(owner, members)
        return (
            Coordinate(owner_key, block_hash, owner.member_count),
            graph._CachedPhysicalBlock(block_hash, self.heavy_kind, owner.member_count, payload),
        )


class _DirectGraphFixture:
    """In-memory direct_v1 V4 graph harness tracking all physical reads."""

    def __init__(
        self,
        set_store: _DirectRelationStore,
        group_store: _DirectRelationStore,
    ) -> None:
        self.stores_by_relation = {
            "set_groups_direct": set_store,
            "group_sets_direct": group_store,
        }
        self.stores_by_kind = {
            set_store.locator_kind: set_store,
            set_store.member_kind: set_store,
            set_store.heavy_kind: set_store,
            group_store.locator_kind: group_store,
            group_store.member_kind: group_store,
            group_store.heavy_kind: group_store,
        }
        self.locator_reads: list[tuple[str, tuple[int, ...]]] = []
        self.member_reads: list[tuple[str, tuple[int, ...]]] = []
        self.heavy_reads: list[tuple[str, tuple[tuple[int, int], ...]]] = []
        self.last_work: tuple[int, int, int, int] | None = None
        self._blocks_by_hash: dict[bytes, graph._CachedPhysicalBlock] = {}

    async def load_root(self, *_args, **_kwargs) -> V4GraphRoot:
        return V4GraphRoot(17, "direct_v1", b"d" * 32)

    async def load_manifest(self, *_args, **kwargs) -> graph.V4RelationManifest:
        return self.stores_by_relation[kwargs["relation"]].manifest

    async def load_heavy_owners(self, *_args, **kwargs) -> dict[int, V4HeavyOwner]:
        store = self.stores_by_relation[kwargs["relation"]]
        return {
            owner_key: store.heavy_entries[owner_key][0]
            for owner_key in kwargs["owner_keys"]
            if owner_key in store.heavy_entries
        }

    async def load_coordinates(self, *_args, **kwargs) -> dict[int, Coordinate]:
        kind = kwargs["object_kind"]
        store = self.stores_by_kind[kind]
        block_keys = tuple(sorted(kwargs["block_keys"]))
        is_locator = kind.endswith("locators_v1")
        if is_locator:
            self.locator_reads.append((store.relation, block_keys))
        else:
            self.member_reads.append((store.relation, block_keys))
        coordinates_by_key: dict[int, Coordinate] = {}
        for page_key in block_keys:
            coord, block = store.locator_block(page_key) if is_locator else store.member_block(page_key)
            coordinates_by_key[page_key] = coord
            self._blocks_by_hash[coord.block_hash] = block
        return coordinates_by_key

    async def load_coordinate_pairs(self, *_args, **kwargs) -> dict[tuple[int, int], Coordinate]:
        store = self.stores_by_kind[kwargs["object_kind"]]
        pairs = tuple(kwargs["coordinate_pairs"])
        self.heavy_reads.append((store.relation, pairs))
        coordinates_by_pair: dict[tuple[int, int], Coordinate] = {}
        for owner_key, fragment_no in pairs:
            coord, block = store.heavy_block(owner_key)
            coordinates_by_pair[(owner_key, fragment_no)] = coord
            self._blocks_by_hash[coord.block_hash] = block
        return coordinates_by_pair

    async def load_blocks(self, *_args, **kwargs) -> dict[bytes, graph._CachedPhysicalBlock]:
        work = graph._ACTIVE_V4_HOT_SOURCE_WORK.get()
        if work is not None:
            self.last_work = (work.owners, work.members, work.pages, work.bytes)
        return {coord.block_hash: self._blocks_by_hash[coord.block_hash] for coord in kwargs["coordinates"]}

    def install(self, monkeypatch) -> None:
        monkeypatch.setattr(graph, "load_v4_graph_root", self.load_root)
        monkeypatch.setattr(serving, "load_v4_graph_root", self.load_root)
        monkeypatch.setattr(graph, "load_v4_relation_manifest", self.load_manifest)
        monkeypatch.setattr(graph, "load_v4_heavy_owners", self.load_heavy_owners)
        monkeypatch.setattr(graph, "_load_map_coordinates", self.load_coordinates)
        monkeypatch.setattr(graph, "_load_map_coordinate_pairs", self.load_coordinate_pairs)
        monkeypatch.setattr(graph, "_load_physical_blocks", self.load_blocks)


@pytest.mark.asyncio
async def test_direct_v1_transposes_large_regular_sets_to_group_sets_direct(monkeypatch) -> None:
    large_set_members = tuple(range(20_000))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=2000,
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {100: (3,), 200: (1500,), 300: (3, 1500)},
        owner_count=20_000,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    groups_by_set = await serving._v4_exact_groups_by_set(
        object(),
        _tables(),
        provider_set_keys=(1500, 3),
        exact_group_keys=(300, 100, 200),
        allow_direct_transpose=True,
    )

    assert groups_by_set == {3: (100, 300), 1500: (200, 300)}
    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct", "group_sets_direct"]
    assert [rel for rel, _ in fixture.member_reads] == ["group_sets_direct"]
    assert fixture.last_work == (
        5,
        4,
        4,
        3 * 16380 + 16384,
    )


@pytest.mark.asyncio
async def test_direct_v1_keeps_small_set_direction_without_reading_inverse(monkeypatch) -> None:
    sparse_groups = tuple(10 + 1365 * idx for idx in range(80))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {42: sparse_groups[:4]},
        owner_count=100,
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {group_key: (42,) for group_key in sparse_groups},
        owner_count=sparse_groups[-1] + 1,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    groups_by_set = await serving._v4_exact_groups_by_set(
        object(),
        _tables(),
        provider_set_keys=(42,),
        exact_group_keys=sparse_groups,
        allow_direct_transpose=True,
    )

    assert groups_by_set == {42: sparse_groups[:4]}
    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct"]
    assert [rel for rel, _ in fixture.member_reads] == ["set_groups_direct"]


@pytest.mark.asyncio
async def test_direct_v1_rejects_excess_inverse_locators_before_reading_pages(monkeypatch) -> None:
    large_set_members = tuple(range(20_000))
    sparse_groups = tuple(10 + 1365 * idx for idx in range(130))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=2000,
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {group_key: (3,) for group_key in sparse_groups},
        owner_count=sparse_groups[-1] + 1,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    with pytest.raises(V4HotSourceWorkLimitExceeded, match="sealed limit"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(),
            provider_set_keys=(3, 1500),
            exact_group_keys=sparse_groups,
            allow_direct_transpose=True,
        )

    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct"]
    assert fixture.member_reads == []


@pytest.mark.asyncio
async def test_direct_v1_rejects_both_directions_before_member_payload_reads(monkeypatch) -> None:
    large_set_members = tuple(range(20_000))
    large_group_sets = tuple(range(12_000))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=15_000,
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {1: large_group_sets, 2: large_group_sets, 3: large_group_sets},
        owner_count=20_000,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    with pytest.raises(V4HotSourceWorkLimitExceeded, match="sealed limit"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(),
            provider_set_keys=(3, 1500),
            exact_group_keys=(1, 2, 3),
            allow_direct_transpose=True,
        )

    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct", "group_sets_direct"]
    assert fixture.member_reads == []


@pytest.mark.asyncio
async def test_direct_v1_mixed_heavy_regular_admission(monkeypatch) -> None:
    heavy_owner = V4HeavyOwner(
        relation="set_groups_direct",
        owner_key=3,
        object_kind="v4_set_groups_direct_heavy_bitmap_v1",
        member_count=2,
        member_base=100,
        member_span=16,
        fragment_count=1,
    )
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {4: tuple(range(10))},
        owner_count=10,
        heavy_owners={3: (heavy_owner, (100, 102))},
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {100: (3,), 102: (3,), 5: (4,)},
        owner_count=200,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    # Budget allows 12 members total (6 per set): heavy probes (2) + regular (10) = 12 fits.
    tables_fit = _tables(max_online_source_members_per_set=6)
    assert await serving._v4_exact_groups_by_set(
        object(),
        tables_fit,
        provider_set_keys=(3, 4),
        exact_group_keys=(5, 100, 102),
        allow_direct_transpose=True,
    ) == {3: (100, 102), 4: (5,)}
    assert len(fixture.heavy_reads) == 1
    assert [rel for rel, _ in fixture.member_reads] == ["set_groups_direct"]

    # Budget allows 10 members total (5 per set): heavy probes (2) + regular (10) = 12 overflows
    # before fetching EITHER heavy fragments OR regular member pages, then transposes cleanly.
    fixture.locator_reads.clear()
    fixture.member_reads.clear()
    fixture.heavy_reads.clear()
    tables_overflow = _tables(max_online_source_members_per_set=5)
    assert await serving._v4_exact_groups_by_set(
        object(),
        tables_overflow,
        provider_set_keys=(3, 4),
        exact_group_keys=(5, 100, 102),
        allow_direct_transpose=True,
    ) == {3: (100, 102), 4: (5,)}
    assert fixture.heavy_reads == []
    assert [rel for rel, _ in fixture.member_reads] == ["group_sets_direct"]


@pytest.mark.asyncio
async def test_heavy_only_intersection_rejects_before_coordinate_io(monkeypatch) -> None:
    heavy_owner = V4HeavyOwner(
        relation="set_groups_direct",
        owner_key=3,
        object_kind="v4_set_groups_direct_heavy_bitmap_v1",
        member_count=2,
        member_base=100,
        member_span=16,
        fragment_count=1,
    )
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {},
        owner_count=10,
        heavy_owners={3: (heavy_owner, (100, 102))},
    )
    group_store = _DirectRelationStore("group_sets_direct", {}, owner_count=200)
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    with pytest.raises(V4HotSourceWorkLimitExceeded, match="sealed limit"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(max_online_source_members_per_set=1),
            provider_set_keys=(3,),
            exact_group_keys=(100, 102),
            allow_direct_transpose=False,
        )
    assert fixture.heavy_reads == []


@pytest.mark.asyncio
async def test_direct_v1_corruption_fails_closed_without_transposing(monkeypatch) -> None:
    set_store = _DirectRelationStore("set_groups_direct", {3: (100,)}, owner_count=10)
    set_store.corrupt_locator_owner = 3
    group_store = _DirectRelationStore("group_sets_direct", {100: (3,)}, owner_count=200)
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    with pytest.raises(graph.PTG2SharedBlockError, match="locator range exceeds"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(),
            provider_set_keys=(3,),
            exact_group_keys=(100,),
            allow_direct_transpose=True,
        )
    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct"]
    assert fixture.member_reads == []

    # Unordered unselected member during transposed group_sets_direct read also fails closed.
    large_set_members = tuple(range(20_000))
    set_store_large = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=2000,
    )
    group_store_corrupt = _DirectRelationStore(
        "group_sets_direct",
        {100: (3, 1500, 1500)},
        owner_count=20_000,
    )
    corrupt_fixture = _DirectGraphFixture(set_store_large, group_store_corrupt)
    corrupt_fixture.install(monkeypatch)

    with pytest.raises(graph.PTG2SharedBlockError, match="unique and ordered"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(),
            provider_set_keys=(3, 1500),
            exact_group_keys=(100,),
            allow_direct_transpose=True,
        )


@pytest.mark.asyncio
async def test_direct_v1_default_disallows_transpose_for_reverse_verification(monkeypatch) -> None:
    large_set_members = tuple(range(20_000))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=2000,
    )
    group_store = _DirectRelationStore("group_sets_direct", {100: (3, 1500)}, owner_count=20_000)
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)

    with pytest.raises(V4HotSourceWorkLimitExceeded, match="sealed limit"):
        await serving._v4_exact_groups_by_set(
            object(),
            _tables(),
            provider_set_keys=(3, 1500),
            exact_group_keys=(100,),
        )
    assert [rel for rel, _ in fixture.locator_reads] == ["set_groups_direct"]
    assert fixture.member_reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid_sets_by_group",
    [{7: (3,)}, {7: (3, 99), 8: (4,)}, {7: (3, 3), 8: (4,)}],
)
async def test_transpose_exact_direct_groups_rejects_invalid_incidence(monkeypatch, invalid_sets_by_group) -> None:
    monkeypatch.setattr(
        serving,
        "lookup_v4_relation_intersections",
        AsyncMock(return_value=invalid_sets_by_group),
    )
    with pytest.raises(serving.PTG2ManifestArtifactError, match="incomplete"):
        await reader.transpose_exact_direct_groups(
            object(),
            snapshot_key=17,
            provider_set_keys=(3, 4),
            exact_group_keys=(7, 8),
        )


@pytest.mark.asyncio
async def test_transpose_exact_direct_groups_handles_empty_and_edge_overflow(monkeypatch) -> None:
    assert (
        await reader.transpose_exact_direct_groups(
            object(),
            snapshot_key=17,
            provider_set_keys=(),
            exact_group_keys=(7,),
        )
        == {}
    )
    assert await reader.transpose_exact_direct_groups(
        object(),
        snapshot_key=17,
        provider_set_keys=(3, 4),
        exact_group_keys=(),
    ) == {3: (), 4: ()}

    provider_set_keys = tuple(range(1, 2049))
    exact_group_keys = (7, 8, 9, 10, 11)
    monkeypatch.setattr(
        serving,
        "lookup_v4_relation_intersections",
        AsyncMock(return_value={group_key: provider_set_keys for group_key in exact_group_keys}),
    )
    with pytest.raises(serving.PTG2ManifestArtifactError, match="edge limit"):
        await reader.transpose_exact_direct_groups(
            object(),
            snapshot_key=17,
            provider_set_keys=provider_set_keys,
            exact_group_keys=exact_group_keys,
        )


@pytest.mark.asyncio
async def test_exact_npi_billing_direct_transpose_and_budget(monkeypatch) -> None:
    set_a, set_b = "11" * 16, "22" * 16
    group_a, group_b = "aa" * 16, "bb" * 16
    large_set_members = tuple(range(20_000))
    set_store = _DirectRelationStore(
        "set_groups_direct",
        {3: large_set_members, 1500: large_set_members},
        owner_count=2000,
    )
    group_store = _DirectRelationStore(
        "group_sets_direct",
        {100: (3,), 200: (1500,)},
        owner_count=20_000,
    )
    fixture = _DirectGraphFixture(set_store, group_store)
    fixture.install(monkeypatch)
    monkeypatch.setattr(serving, "_provider_set_keys_for_ids", AsyncMock(return_value={set_a: 3, set_b: 1500}))
    monkeypatch.setattr(serving, "_shared_graph_members_for_id", AsyncMock(return_value=(group_a, group_b)))
    monkeypatch.setattr(
        serving,
        "_shared_provider_group_keys_for_ids",
        AsyncMock(return_value={group_a: 100, group_b: 200}),
    )
    monkeypatch.setattr(
        serving,
        "load_provider_group_billing_associations",
        AsyncMock(
            return_value={
                group_a: {"provider_group_ref": group_a, "tax_identity_status": "matched_ein"},
                group_b: {"provider_group_ref": group_b, "tax_identity_status": "matched_ein"},
            }
        ),
    )

    associations = await serving._billing_associations_for_exact_npi_request(
        object(),
        _tables(),
        include_providers=True,
        explicit_npi_scope=serving._ExplicitNpiGraphScope(1234567890, (3, 1500)),
        serving_rows=({"provider_set_global_id_128": set_a}, {"provider_set_global_id_128": set_b}),
    )
    assert associations == {
        set_a: ({"provider_group_ref": group_a, "tax_identity_status": "matched_ein"},),
        set_b: ({"provider_group_ref": group_b, "tax_identity_status": "matched_ein"},),
    }

    tight_tables = replace(
        _tables(), provider_graph_v4_hot_prefix=sealed_v4_hot_prefix(max_online_source_pages_per_set=1)
    )
    with pytest.raises(serving.PTG2OnlineWorkBudgetExceeded) as raised:
        await serving._billing_associations_for_exact_npi_request(
            object(),
            tight_tables,
            include_providers=True,
            explicit_npi_scope=serving._ExplicitNpiGraphScope(1234567890, (3, 1500)),
            serving_rows=({"provider_set_global_id_128": set_a}, {"provider_set_global_id_128": set_b}),
        )
    assert raised.value.dimension == "retained_memberships"
