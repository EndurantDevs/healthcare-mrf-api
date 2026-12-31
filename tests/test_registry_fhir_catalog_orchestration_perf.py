# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for single-pass extraction, compiled enrichment wiring, org prefetch, LPT scheduling, and parallel carried/replay paths."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import registry_fhir_catalog_enrichment as enrichment
from process import registry_fhir_catalog_extraction as extraction
from process import registry_fhir_catalog_parallel as cat_parallel
from process import registry_fhir_catalog_projection as projection
from process import registry_fhir_catalog_reporting as reporting
from process import registry_fhir_catalog_sync as sync
from process.registry_fhir_catalog_sources import FHIRCatalogSourceDisposition


def _make_disposition(
    source_id: str,
    dataset_id: str,
    *,
    profile: str = "published_normalized",
    family_rows: dict[str, int] | None = None,
) -> FHIRCatalogSourceDisposition:
    descriptor: dict = {
        "profile": profile,
        "endpoint_id": f"ep-{source_id}",
        "source_uri": f"https://{source_id}.example.test/fhir",
        "source_aliases": [source_id],
        "coordinates": {
            "source_system": "fhir",
            "source_id": source_id,
            "dataset_schema": "src_schema",
            "dataset_id": dataset_id,
            "producer_id": "registry-fhir-catalog-v1",
            "edition_id": dataset_id,
        },
        "admission": {
            "kind": "catalog_observation",
            "families": {name: {"rows": count} for name, count in (family_rows or {}).items()},
        },
    }
    return FHIRCatalogSourceDisposition(
        endpoint_id=descriptor["endpoint_id"],
        dataset_id=dataset_id,
        source_aliases=(source_id,),
        alias_count=1,
        status="accepted",
        reason=None,
        descriptor=descriptor,
        accepted_at=datetime(2026, 2, 1, 12, 0, tzinfo=UTC),
    )


def _org_json(
    resource_id: str,
    *,
    name: str | None = None,
    part_of_ref: str | None = None,
    aliases: list[str] | None = None,
) -> str:
    return json.dumps(
        {
            "resource_id": resource_id,
            "name": name or f"Org {resource_id}",
            "aliases": list(aliases or ()),
            "declared_network": True,
            "status": "active",
            "identifiers": [],
            "source_hash": "a" * 64,
            "part_of_ref": part_of_ref,
        }
    )


def _edge_obj(
    plan_id: str,
    network_id: str,
    *,
    owner_ref: str | None = None,
    administrator_ref: str | None = None,
):
    return extraction.FHIRCatalogReferenceEdge(
        owner_resource_type="InsurancePlan",
        owner_resource_id=plan_id,
        scope_path="/network/0",
        network_ref=f"Organization/{network_id}",
        network_resource_id=network_id,
        resolution_reason=None,
        plan_resource_id=plan_id,
        plan_name=f"Plan {plan_id}",
        plan_aliases=(),
        plan_identifiers=(),
        owner_ref=owner_ref,
        administrator_ref=administrator_ref,
        valid_from=None,
        valid_to=None,
        status="active",
        scope_identifiers=(),
        scope_type_codes=(),
        benefits=(),
        geography=(),
        source_hash="b" * 64,
    )


@asynccontextmanager
async def _async_noop_cm(*_args, **_kwargs):
    yield


def _fake_pool_factory(worker_count: int = 4, *, on_rollback=None):
    class _FakeTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            if exc_type is not None and on_rollback is not None:
                on_rollback(exc)
            return False

    class _FakeConn:
        def transaction(self, **_kwargs):
            return _FakeTx()

        async def execute(self, *_args, **_kwargs):
            return "OK"

        async def fetch(self, *_args, **_kwargs):
            return []

    class _FakePool:
        def get_max_size(self):
            return worker_count

        @asynccontextmanager
        async def acquire(self):
            yield _FakeConn()

    @asynccontextmanager
    async def _factory(*, max_workers: int = 2):
        yield _FakePool()

    return _factory


@pytest.mark.asyncio
async def test_stage_plan_observations_uses_encoded_batches_and_validated_subset(monkeypatch):
    org_row = {
        "resource_type": "Organization",
        "resource_id": "net-1",
        "payload_hash": "a" * 64,
        "payload_json": {
            "name": "Network One",
            "aliases": [],
            "declared_network": True,
            "status": "active",
            "identifiers": [],
        },
    }
    plan_row = {
        "resource_type": "InsurancePlan",
        "resource_id": "plan-1",
        "payload_hash": "b" * 64,
        "payload_json": {
            "name": "Plan One",
            "status": "active",
            "network_refs": ["Organization/net-1"],
        },
    }
    validated_page = extraction._ValidatedCatalogPage((org_row, plan_row), 512, is_exact=True)

    async def fake_pages(*_args, **_kwargs):
        yield validated_page

    seen_input_types = []
    real_encoded = extraction.iter_fhir_catalog_encoded_batches

    def traced_encoded(resource_rows, **kwargs):
        seen_input_types.append(type(resource_rows))
        return real_encoded(resource_rows, **kwargs)

    monkeypatch.setattr(sync, "iter_fhir_catalog_pages", fake_pages)
    monkeypatch.setattr(sync, "iter_fhir_catalog_encoded_batches", traced_encoded)
    emitted_rows = []

    async def collect(rows):
        emitted_rows.extend(rows)

    descriptor = {
        "profile": "published_normalized",
        "source_uri": "https://example.test/fhir",
        "coordinates": {"source_id": "src-1"},
    }
    count = await sync._stage_plan_observations(
        object(), "src_schema", "ds-1", descriptor, {"schema": "src_schema", "name": "tbl"}, collect, "c" * 64
    )
    assert count == 2
    assert seen_input_types == [extraction._ValidatedCatalogPage]
    assert [(row[1], row[2], row[3], row[4]) for row in emitted_rows] == [
        ("InsurancePlan", "plan-1", "edge", 0),
        ("Organization", "net-1", "organization", 0),
    ]
    assert json.loads(emitted_rows[1][5])["resource_id"] == "net-1"


@pytest.mark.asyncio
async def test_compiled_approved_maps_cache_reuses_same_date(monkeypatch):
    as_of = date(2026, 2, 1)
    company_id = "11111111-1111-4111-8111-111111111111"
    companies = ({"company_id": company_id, "display_name": "Acme Health", "archived": False},)
    groups = ()
    loader = SimpleNamespace(fetch=AsyncMock())
    copy_target = SimpleNamespace(schema_name="cand_schema")
    snapshot = {
        "metadata_generation": "d" * 64,
        "metadata_approved_revision": 4,
        "as_of": as_of,
        "source_vector_json": [],
    }
    compile_calls = []
    real_compile = enrichment.compile_fhir_catalog_approved_maps

    def traced_compile(comp, grp, dt):
        compile_calls.append((comp, grp, dt))
        return real_compile(comp, grp, dt)

    monkeypatch.setattr(sync, "compile_fhir_catalog_approved_maps", traced_compile)
    with sync._catalog_projection_inputs(loader, copy_target, None, snapshot):
        first = sync._compiled_approved_maps(loader, "registry", 4, companies, groups, as_of)
        second = sync._compiled_approved_maps(loader, "registry", 4, companies, groups, as_of)
        different_date = sync._compiled_approved_maps(loader, "registry", 4, companies, groups, date(2026, 2, 2))
    assert first is second
    assert different_date is not first
    assert len(compile_calls) == 2


@pytest.mark.asyncio
async def test_relationship_only_projection_uses_compiled_maps(monkeypatch):
    as_of = date(2026, 2, 1)
    company_id = "11111111-1111-4111-8111-111111111111"
    companies = ({"company_id": company_id, "display_name": "Acme Health", "archived": False},)
    groups = ()
    compiled_maps = enrichment.compile_fhir_catalog_approved_maps(companies, groups, as_of)
    seen_compiled_contexts = []
    rel_only_calls = []
    real_enrich = enrichment.enrich_fhir_catalog_edges
    real_rel_proj = projection.format_fhir_catalog_relationship_projection

    def traced_enrich(orgs, edges, ctx, **kwargs):
        seen_compiled_contexts.append(kwargs.get("compiled"))
        return real_enrich(orgs, edges, ctx, **kwargs)

    def traced_rel_proj(orgs, rels, net_ids, ctx, **kwargs):
        rel_only_calls.append(len(rels))
        return real_rel_proj(orgs, rels, net_ids, ctx, **kwargs)

    monkeypatch.setattr(sync, "fhir_catalog_source_generation", lambda _d: "e" * 64)
    monkeypatch.setattr(sync, "enrich_fhir_catalog_edges", traced_enrich)
    monkeypatch.setattr(sync, "_DEFAULT_ENRICH_FHIR_CATALOG_EDGES", traced_enrich)
    monkeypatch.setattr(sync, "format_fhir_catalog_relationship_projection", traced_rel_proj)
    monkeypatch.setattr(sync, "replace_fhir_catalog_relationships", AsyncMock())
    monkeypatch.setattr(sync, "_surviving_organization_bindings", AsyncMock(return_value={"net-1": 7}))
    monkeypatch.setattr(sync, "write_fhir_catalog_rows", AsyncMock())
    monkeypatch.setattr(sync, "_invalidate_overwritten_projection_owners", AsyncMock())

    org = extraction.FHIRCatalogOrganization("net-1", "Net One", (), True, "active", (), "a" * 64)
    edge = _edge_obj("plan-1", "net-1", owner_ref="Organization/net-1")

    async def fake_pages(_conn, _ns, _gen):
        yield (edge,)

    monkeypatch.setattr(sync, "_relationship_edge_pages", fake_pages)
    monkeypatch.setattr(sync, "_edge_organizations", AsyncMock(return_value=((org,), (("net-1", 7),))))

    snapshot = {
        "metadata_generation": "d" * 64,
        "metadata_approved_revision": 4,
        "as_of": as_of,
        "source_vector_json": [],
    }
    written = await sync.project_fhir_catalog_relationships(
        SimpleNamespace(fetch=AsyncMock()),
        SimpleNamespace(schema_name="cand_schema"),
        _make_disposition("src-a", "ds-a"),
        snapshot,
        grant=SimpleNamespace(control_schema="registry", crosswalk_for=lambda _s: ()),
        loader_role="loader",
        status="current",
        approved_maps=sync._RelationshipApprovedMaps((companies, groups), compiled_maps),
    )
    assert written > 0
    assert len(seen_compiled_contexts) == 1
    assert isinstance(seen_compiled_contexts[0], enrichment.FHIRCatalogSourceEnrichmentContext)
    assert seen_compiled_contexts[0].approved_maps is compiled_maps
    assert len(rel_only_calls) == 1


@pytest.mark.asyncio
async def test_zero_binding_fast_path_skips_scan_preserves_plan_tiers(monkeypatch):
    replace_mock = AsyncMock()
    edge_pages_mock = AsyncMock()
    approved_mock = AsyncMock()
    carried_plan_tier_mock = AsyncMock(return_value=5)

    monkeypatch.setattr(sync, "fhir_catalog_source_generation", lambda _d: "e" * 64)
    monkeypatch.setattr(sync, "replace_fhir_catalog_relationships", replace_mock)
    monkeypatch.setattr(sync, "_surviving_organization_bindings", AsyncMock(return_value={}))
    monkeypatch.setattr(sync, "_relationship_edge_pages", edge_pages_mock)
    monkeypatch.setattr(sync, "_approved_maps", approved_mock)
    monkeypatch.setattr(sync, "_carried_plan_tier_relationships", carried_plan_tier_mock)

    disp = _make_disposition("src-empty", "ds-empty")
    snapshot = {"metadata_generation": "d" * 64, "metadata_approved_revision": 1, "as_of": date(2026, 2, 1)}
    grant = SimpleNamespace(control_schema="registry", crosswalk_for=lambda _s: ())

    monkeypatch.setattr(sync, "supports_plan_tiers", lambda _d: False)
    assert (
        await sync.project_fhir_catalog_relationships(
            SimpleNamespace(fetch=AsyncMock()),
            SimpleNamespace(schema_name="cand"),
            disp,
            snapshot,
            grant=grant,
            loader_role="loader",
            status="current",
        )
        == 0
    )
    replace_mock.assert_awaited_once()
    edge_pages_mock.assert_not_called()
    approved_mock.assert_not_awaited()
    carried_plan_tier_mock.assert_not_awaited()

    monkeypatch.setattr(sync, "supports_plan_tiers", lambda _d: True)
    assert (
        await sync.project_fhir_catalog_relationships(
            SimpleNamespace(fetch=AsyncMock()),
            SimpleNamespace(schema_name="cand"),
            disp,
            snapshot,
            grant=grant,
            loader_role="loader",
            status="last_good",
        )
        == 5
    )
    carried_plan_tier_mock.assert_awaited_once()
    edge_pages_mock.assert_not_called()


def _make_fake_org_fetch(db_orgs, fetch_calls):
    async def fake_fetch(sql, _gen, ids, max_bytes=None):
        fetch_calls.append((sql, list(ids), max_bytes))
        requested_ids = set(ids)
        if "part_of_ref" in sql:
            for rid in list(requested_ids):
                if rid in db_orgs:
                    part_of = json.loads(db_orgs[rid])["part_of_ref"]
                    if part_of:
                        requested_ids.add(part_of.rsplit("/", 1)[-1])
        matched_records = [
            {"resource_id": rid, "document": db_orgs[rid]} for rid in sorted(requested_ids) if rid in db_orgs
        ]
        if max_bytes is None:
            return matched_records
        total_rows = len(matched_records)
        bounded_records = []
        running_bytes = 0
        for position, entry in enumerate(matched_records, start=1):
            running_bytes += len(entry["document"].encode("utf-8")) + len(entry["resource_id"].encode("utf-8"))
            if running_bytes <= max_bytes or position == 1:
                bounded_records.append({**entry, "total_rows": total_rows})
        return bounded_records

    return fake_fetch


@pytest.mark.asyncio
async def test_bounded_org_prefetch_cache_handles_parents_unbound_and_cap():
    db_orgs = {
        "net-1": _org_json("net-1"),
        "ins-1": _org_json("ins-1", part_of_ref="Organization/parent-1"),
        "parent-1": _org_json("parent-1", part_of_ref="Organization/grandparent-1"),
        "grandparent-1": _org_json("grandparent-1"),
        "admin-1": _org_json("admin-1"),
    }
    fetch_calls = []
    conn = SimpleNamespace(fetch=_make_fake_org_fetch(db_orgs, fetch_calls))
    cache = sync._SourceRelationshipOrgCache(conn, '"cand"', "g" * 64, {"net-1": 10}, max_entries=20_000)
    edge1 = _edge_obj("p1", "net-1", owner_ref="Organization/ins-1", administrator_ref="Organization/admin-1")
    edge2 = _edge_obj("p2", "net-1", owner_ref="Organization/missing-org")

    await cache.prefetch_for_edges([edge1, edge2])
    assert len(fetch_calls) == 1

    orgs1, ids1 = await cache.resolve_for_edges((edge1,))
    orgs2, ids2 = await cache.resolve_for_edges((edge2,))
    # Both 100-edge groups served from cache with 0 extra SQL queries.
    assert len(fetch_calls) == 1
    # Exact 1-level parent included, 2-level grandparent excluded, C-collated order preserved.
    assert [org.resource_id for org in orgs1] == ["admin-1", "ins-1", "net-1", "parent-1"]
    assert ids1 == (("net-1", 10),)
    assert [org.resource_id for org in orgs2] == ["net-1"]
    assert ids2 == (("net-1", 10),)

    # Verify entry-capped cache still returns exact results via bounded fallback without growing past cap.
    capped = sync._SourceRelationshipOrgCache(conn, '"cand"', "g" * 64, {"net-1": 10}, max_entries=2)
    orgs_capped, ids_capped = await capped.resolve_for_edges((edge1,))
    assert len(capped._orgs) + len(capped._missing) <= 2
    assert [org.resource_id for org in orgs_capped] == ["admin-1", "ins-1", "net-1", "parent-1"]
    assert ids_capped == (("net-1", 10),)


@pytest.mark.asyncio
async def test_org_prefetch_cache_enforces_byte_budget_and_exact_fallback():
    # Pathological organizations with many large aliases hit byte budget long before entry count cap.
    heavy_aliases = [f"alias-{i}-" + ("x" * 240) for i in range(40)]
    db_orgs = {
        "net-1": _org_json("net-1", aliases=heavy_aliases),
        "ins-1": _org_json("ins-1", part_of_ref="Organization/parent-1", aliases=heavy_aliases),
        "parent-1": _org_json("parent-1", aliases=heavy_aliases),
        "admin-1": _org_json("admin-1", aliases=heavy_aliases),
        "net-2": _org_json("net-2", aliases=heavy_aliases),
    }
    single_org_bytes = len(db_orgs["net-1"].encode("utf-8")) + len("net-1")
    byte_budget = int(single_org_bytes * 2.5)
    fetch_calls = []
    conn = SimpleNamespace(fetch=_make_fake_org_fetch(db_orgs, fetch_calls))
    bindings = {"net-1": 10, "net-2": 20}
    edge1 = _edge_obj("p1", "net-1", owner_ref="Organization/ins-1", administrator_ref="Organization/admin-1")
    edge2 = _edge_obj("p2", "net-2", owner_ref="Organization/ins-1")

    uncapped = sync._SourceRelationshipOrgCache(conn, '"cand"', "g" * 64, bindings)
    await uncapped.prefetch_for_edges([edge1, edge2])
    expected1 = await uncapped.resolve_for_edges((edge1,))
    expected2 = await uncapped.resolve_for_edges((edge2,))

    fetch_calls.clear()
    byte_capped = sync._SourceRelationshipOrgCache(
        conn, '"cand"', "g" * 64, bindings, max_entries=20_000, max_bytes=byte_budget, batch_max_bytes=byte_budget
    )
    await byte_capped.prefetch_for_edges([edge1, edge2])
    assert byte_capped._cached_bytes <= byte_budget
    assert byte_capped._capped is True
    assert len(byte_capped._orgs) == 2
    assert byte_capped._missing == set()
    # Prefetch on subsequent pages becomes a no-op once byte budget is reached.
    prefetch_calls_after_cap = len(fetch_calls)
    await byte_capped.prefetch_for_edges([edge1, edge2])
    assert len(fetch_calls) == prefetch_calls_after_cap

    # Group-sized fallback returns exact identical organizations and bindings without exceeding byte budget.
    actual1 = await byte_capped.resolve_for_edges((edge1,))
    actual2 = await byte_capped.resolve_for_edges((edge2,))
    assert actual1 == expected1
    assert actual2 == expected2
    assert byte_capped._cached_bytes <= byte_budget


@pytest.mark.asyncio
async def test_relationship_batch_writer_coalesces_up_to_10000_rows(monkeypatch):
    writes = []

    async def fake_write(_conn, _target, table, rows, **kwargs):
        writes.append((table, len(rows), kwargs["max_rows"], kwargs["max_bytes"]))

    monkeypatch.setattr(sync, "write_fhir_catalog_rows", fake_write)
    writer = sync._RelationshipBatchWriter(object(), object(), {"loader_role": "ldr", "control_schema": "reg"})
    await writer.append_many([("r", i) for i in range(6000)])
    assert writes == []
    await writer.append_many([("r", i) for i in range(4005)])
    await writer.flush()
    assert writes == [
        ("registry_fhir_catalog_relationship", 10_000, 10_000, sync.STORE_DEFAULT_BYTES),
        ("registry_fhir_catalog_relationship", 5, 10_000, sync.STORE_DEFAULT_BYTES),
    ]


@pytest.mark.asyncio
async def test_per_generation_period_stability_and_reuse_rejection_reasons(monkeypatch):
    base = {
        "as_of": date(2026, 2, 1),
        "mapping_sha256": "m",
        "membership_mapping_sha256": "n",
        "metadata_approved_revision": 1,
        "projector_version": "v",
        "standing_grant_sha256": "g",
        "schema_name": "prev_schema",
    }
    e_stable = {"source_generation": "a" * 64, "source_id": "s-stable", "status": "current"}
    e_crossed = {"source_generation": "b" * 64, "source_id": "s-crossed", "status": "current"}
    e_hygiene = {
        "source_generation": "c" * 64,
        "source_id": "s-hyg",
        "status": "current",
        "network_hygiene": "policy",
    }
    e_changed = {"source_generation": "d" * 64, "source_id": "s-changed", "status": "current"}
    e_multi_1 = {"source_generation": "e" * 64, "source_id": "s-multi", "status": "current"}
    e_multi_2 = {"source_generation": "f" * 64, "source_id": "s-multi", "status": "current"}

    previous = base | {"source_vector_json": [e_stable, e_crossed, e_hygiene, e_multi_1, e_multi_2]}
    snapshot = base | {
        "as_of": date(2026, 2, 2),
        "source_vector_json": [e_stable, e_crossed, e_hygiene, e_changed, e_multi_1, e_multi_2],
    }

    async def fake_resolve(_conn, _control, _prev, _target_as_of, candidates):
        assert candidates == {"a" * 64, "b" * 64}
        return {"a" * 64}

    monkeypatch.setattr(sync, "resolve_stable_catalog_period_generations", fake_resolve)
    loader = SimpleNamespace(fetch=AsyncMock(), is_in_transaction=lambda: True)
    reusable, reasons = await sync._resolve_reusable_projection_generations_with_reasons(
        loader, "registry", previous, snapshot
    )
    assert reusable == {"a" * 64}
    assert reasons == {
        "network_hygiene": 1,
        "entry_changed": 1,
        "multi_owner_source": 2,
        "period_crossed": 1,
    }


@pytest.mark.asyncio
async def test_lpt_scheduling_preserves_chain_order(monkeypatch):
    # Stage 3A LPT ordering by estimated admission family rows.
    seen_indices = []

    async def fake_export(_pool_factory, _ctx, ordered_pending):
        seen_indices.extend(entry[0] for entry in ordered_pending)
        return {entry[0]: {"source_rows": 1} for entry in ordered_pending}

    monkeypatch.setattr(cat_parallel, "_extract_via_source_export", fake_export)
    entries = [
        (0, "0" * 64, _make_disposition("s0", "d0", family_rows={"a": 100}), {"replay": AsyncMock()}),
        (1, "1" * 64, _make_disposition("s1", "d1", family_rows={"a": 5000, "b": 1000}), {"replay": AsyncMock()}),
        (2, "2" * 64, _make_disposition("s2", "d2", family_rows={"a": 800}), {"replay": AsyncMock()}),
    ]
    extracted = await cat_parallel.extract_catalog_sources_parallel(
        None,
        None,
        _fake_pool_factory(),
        SimpleNamespace(schema_name="cand"),
        entries,
        loader_role="l",
        control_schema="c",
    )
    assert seen_indices == [1, 2, 0]
    assert set(extracted) == {0, 1, 2}

    # Stage 3C LPT ordering across source_id chains while strictly preserving within-chain order.
    dispatched_pairs = []

    async def fake_project(_conn, _target, disp, _snap, **_kwargs):
        dispatched_pairs.append((disp.descriptor["coordinates"]["source_id"], disp.dataset_id))
        return 1

    monkeypatch.setattr(sync, "project_fhir_catalog_relationships", fake_project)
    monkeypatch.setattr(cat_parallel, "fhir_catalog_copy_landings", _async_noop_cm)
    monkeypatch.setattr(cat_parallel, "disable_coordinator_timeouts", AsyncMock())

    # Single worker pool forces deterministic sequential drain of the LPT-sorted chain queue.
    jobs = [
        (0, "0" * 64, _make_disposition("small", "s-1"), "current"),
        (1, "1" * 64, _make_disposition("big", "b-first"), "current"),
        (2, "2" * 64, _make_disposition("big", "b-second"), "current"),
        (3, "3" * 64, _make_disposition("med", "m-1"), "current"),
    ]
    counts = await cat_parallel.project_relationships_parallel(
        _fake_pool_factory(worker_count=1),
        SimpleNamespace(schema_name="cand"),
        {"as_of": date(2026, 2, 1)},
        jobs,
        grant=SimpleNamespace(control_schema="reg"),
        loader_role="ldr",
        approved_maps=((), ()),
        options=cat_parallel.ParallelRelationshipOptions(weights_by_index={0: 10, 1: 4000, 2: 3000, 3: 500}),
    )
    assert counts == {0: 1, 1: 1, 2: 1, 3: 1}
    assert dispatched_pairs == [("big", "b-first"), ("big", "b-second"), ("med", "m-1"), ("small", "s-1")]


@pytest.mark.asyncio
async def test_stage3c_records_per_source_timing_and_incremental_progress(monkeypatch):
    gate = asyncio.Event()
    prepared_events = []

    class _FakeReport:
        def source_prepared(self, generation, extraction_counts, projection_counts):
            prepared_events.append((generation, projection_counts["relationships"], projection_counts["seconds"]))
            if generation == "0" * 64:
                gate.set()

    async def fake_project(_conn, _target, disp, _snap, **_kwargs):
        if disp.dataset_id == "d-slow":
            await asyncio.wait_for(gate.wait(), timeout=2)
            await asyncio.sleep(0.05)
            return 20
        await asyncio.sleep(0.01)
        return 10

    monkeypatch.setattr(sync, "project_fhir_catalog_relationships", fake_project)
    monkeypatch.setattr(cat_parallel, "fhir_catalog_copy_landings", _async_noop_cm)
    monkeypatch.setattr(cat_parallel, "disable_coordinator_timeouts", AsyncMock())
    monkeypatch.setattr("process.network_phase_transactions.commit_phase", AsyncMock())
    monkeypatch.setattr(reporting, "current_fhir_catalog_report", lambda: _FakeReport())

    disp_fast = _make_disposition("src-fast", "d-fast")
    disp_slow = _make_disposition("src-slow", "d-slow")
    disp_reused = _make_disposition("src-reused", "d-reused")
    ordered_entries = [("0" * 64, disp_fast), ("1" * 64, disp_slow), ("2" * 64, disp_reused)]
    receipts_by_index = {
        0: {"extraction": {"source_rows": 1}, "projection": {"networks": 1, "_org_seconds": 0.02}},
        1: {"extraction": {"source_rows": 1}, "projection": {"networks": 1, "_org_seconds": 0.03}},
        2: {
            "extraction": {"reused_observations": True},
            "projection": {"networks": 1, "relationships": 5, "seconds": 0.01},
        },
    }
    pending_rel_jobs = [(0, "0" * 64, disp_fast, "current"), (1, "1" * 64, disp_slow, "current")]
    spec = SimpleNamespace(
        loader=SimpleNamespace(fetch=AsyncMock(return_value=[])),
        copy_target=SimpleNamespace(schema_name="cand"),
        snapshot={"as_of": date(2026, 2, 1)},
        config=SimpleNamespace(grant=SimpleNamespace(control_schema="reg"), loader_role="ldr"),
    )

    await cat_parallel._run_stage3c_and_report(
        spec,
        ordered_entries,
        receipts_by_index,
        pending_rel_jobs,
        loader_pool_factory=_fake_pool_factory(worker_count=2),
        approved_maps=((), ()),
    )
    # Reused source reported immediately after Stage 3B commit, fast source reported BEFORE slow source unblocked!
    assert [ev[0] for ev in prepared_events] == ["2" * 64, "0" * 64, "1" * 64]
    assert "_org_seconds" not in receipts_by_index[0]["projection"]
    assert "_org_seconds" not in receipts_by_index[1]["projection"]
    assert receipts_by_index[0]["projection"]["seconds"] < receipts_by_index[1]["projection"]["seconds"]


def _patch_parallel_write_stubs(monkeypatch, writes: list | None = None):
    async def fake_write(_conn, _target, table, rows, **kwargs):
        if writes is not None:
            writes.append((table, len(rows), kwargs.get("max_rows")))
        return {"input_rows": len(rows), "batches": 1, "payload_bytes": 100}

    monkeypatch.setattr(cat_parallel, "write_fhir_catalog_rows", fake_write)
    monkeypatch.setattr(cat_parallel, "fhir_catalog_copy_landings", _async_noop_cm)
    monkeypatch.setattr(cat_parallel, "disable_coordinator_timeouts", AsyncMock())


@pytest.mark.asyncio
async def test_replay_parallel_executes_concurrently_and_coalesces(monkeypatch):
    writes: list = []
    _patch_parallel_write_stubs(monkeypatch, writes)
    both_started = asyncio.Event()
    started_workers: list[int] = []

    def _make_parallel_replay(source_idx: int):
        async def _replay_parallel(_desc, emit):
            started_workers.append(source_idx)
            if len(started_workers) >= 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), timeout=2.0)
            for batch_i in range(3):
                await emit([("g" * 64, "Organization", f"o-{source_idx}-{batch_i}", "organization", 0, "{}")])
            return 3

        return _replay_parallel

    entries = [
        (
            idx,
            f"{idx}" * 64,
            _make_disposition(f"s-{idx}", f"d-{idx}"),
            {
                "replay": AsyncMock(side_effect=AssertionError("should use replay_parallel")),
                "replay_parallel": _make_parallel_replay(idx),
            },
        )
        for idx in range(2)
    ]
    extracted = await cat_parallel.extract_catalog_sources_parallel(
        None,
        None,
        _fake_pool_factory(worker_count=2),
        SimpleNamespace(schema_name="cand"),
        entries,
        loader_role="l",
        control_schema="c",
    )
    assert set(extracted) == {0, 1}
    # Each source emitted 3 single-row batches, coalesced into 1 observation COPY with max_rows=10_000.
    obs_writes = [write for write in writes if write[0] == "registry_fhir_catalog_observation"]
    assert obs_writes == [
        ("registry_fhir_catalog_observation", 3, 10_000),
        ("registry_fhir_catalog_observation", 3, 10_000),
    ]


@pytest.mark.asyncio
async def test_replay_parallel_rolls_back_after_flushed_copy(monkeypatch):
    writes: list = []
    _patch_parallel_write_stubs(monkeypatch, writes)
    rollbacks = []
    chunk_pad = "x" * (1024 * 1024)

    async def _failing_parallel(_desc, emit):
        for row_idx in range(10):
            await emit(
                [
                    (
                        "9" * 64,
                        "Organization",
                        f"o-fail-{row_idx}",
                        "organization",
                        0,
                        json.dumps({"resource_id": f"o-fail-{row_idx}", "pad": chunk_pad}),
                    )
                ]
            )
        raise RuntimeError("parallel_stream_boom")

    failing_entries = [
        (0, "0" * 64, _make_disposition("s0", "d0"), {"replay": AsyncMock(), "replay_parallel": _failing_parallel}),
        (1, "1" * 64, _make_disposition("s1", "d1"), {"replay": AsyncMock(), "replay_parallel": _failing_parallel}),
    ]
    with pytest.raises(RuntimeError, match="parallel_stream_boom"):
        await cat_parallel.extract_catalog_sources_parallel(
            None,
            None,
            _fake_pool_factory(worker_count=2, on_rollback=rollbacks.append),
            SimpleNamespace(schema_name="cand"),
            failing_entries,
            loader_role="l",
            control_schema="c",
        )
    assert any(write[0] == "registry_fhir_catalog_observation" for write in writes)
    assert not any(write[0] == "registry_fhir_catalog_source" for write in writes)
    assert len(rollbacks) >= 1


@pytest.mark.asyncio
async def test_replay_parallel_falls_back_when_entry_lacks_callback(monkeypatch):
    writes: list = []
    _patch_parallel_write_stubs(monkeypatch, writes)
    replay_calls = []

    async def _single_replay(desc, emit):
        replay_calls.append(desc["coordinates"]["source_id"])
        await emit([("0" * 64, "Organization", "o-1", "organization", 0, "{}")])
        await emit([("0" * 64, "Organization", "o-2", "organization", 0, "{}")])
        return 2

    mixed_entries = [
        (0, "0" * 64, _make_disposition("s0", "d0"), {"replay": _single_replay, "replay_parallel": AsyncMock()}),
        (1, "1" * 64, _make_disposition("s1", "d1"), {"replay": _single_replay}),
    ]
    extracted_mixed = await cat_parallel.extract_catalog_sources_parallel(
        None,
        None,
        _fake_pool_factory(worker_count=2),
        SimpleNamespace(schema_name="cand"),
        mixed_entries,
        loader_role="l",
        control_schema="c",
    )
    assert set(extracted_mixed) == {0, 1}
    assert sorted(replay_calls) == ["s0", "s1"]
    mixed_obs_writes = [write for write in writes if write[0] == "registry_fhir_catalog_observation"]
    assert mixed_obs_writes == [
        ("registry_fhir_catalog_observation", 2, 10_000),
        ("registry_fhir_catalog_observation", 2, 10_000),
    ]


def _carried_tail_rows():
    d1 = _make_disposition("src-alpha", "d1")
    d2 = _make_disposition("src-alpha", "d2")
    d3 = _make_disposition("src-beta", "d3")
    return [
        {
            "source_generation": "1" * 64,
            "descriptor": json.dumps(d1.descriptor),
            "accepted_at": d1.accepted_at,
            "observation_rows": 50,
        },
        {
            "source_generation": "2" * 64,
            "descriptor": json.dumps(d2.descriptor),
            "accepted_at": d2.accepted_at,
            "observation_rows": 100,
        },
        {
            "source_generation": "3" * 64,
            "descriptor": json.dumps(d3.descriptor),
            "accepted_at": d3.accepted_at,
            "observation_rows": 500,
        },
    ]


def _patch_parallel_tail_writes(monkeypatch, events, seq_carried):
    async def fake_parallel_proj(_pool, _target, _snap, jobs, **kwargs):
        events.append(
            (
                "parallel_carried",
                [(job[1], job[2].descriptor["coordinates"]["source_id"], job[3]) for job in jobs],
                kwargs["options"].weights_by_index,
            )
        )
        return {job[0]: 3 for job in jobs}

    async def fake_commit(_loader):
        events.append(("commit_phase",))

    async def fake_products(*_args, **_kwargs):
        events.append(("products",))
        return {"binding": 0, "relationship": 0}

    monkeypatch.setattr(cat_parallel, "project_relationships_parallel", fake_parallel_proj)
    monkeypatch.setattr(cat_parallel, "fhir_catalog_copy_landings", _async_noop_cm)
    monkeypatch.setattr(cat_parallel, "disable_coordinator_timeouts", AsyncMock())
    monkeypatch.setattr("process.network_phase_transactions.can_commit_phase", lambda _l: True)
    monkeypatch.setattr("process.network_phase_transactions.commit_phase", fake_commit)
    monkeypatch.setattr("process.network_phase_transactions.held_phase", lambda _l: nullcontext())
    monkeypatch.setattr(sync, "project_reviewed_fhir_catalog_products", fake_products)
    monkeypatch.setattr(sync, "refresh_carried_fhir_catalog_relationships", seq_carried)


@pytest.mark.asyncio
async def test_parallel_tail_writes_runs_parallel_carried_and_commits_before_products(monkeypatch):
    events = []
    carried_rows = _carried_tail_rows()
    seq_carried = AsyncMock(return_value=99)
    _patch_parallel_tail_writes(monkeypatch, events, seq_carried)
    spec = SimpleNamespace(
        loader=SimpleNamespace(fetch=AsyncMock(return_value=carried_rows)),
        copy_target=SimpleNamespace(schema_name="cand"),
        previous=None,
        snapshot={"as_of": date(2026, 2, 1), "metadata_approved_revision": 1, "source_vector_json": []},
        current_by_generation={},
        source_companies_only=False,
        config=SimpleNamespace(grant=SimpleNamespace(control_schema="reg"), loader_role="ldr"),
    )
    accounting = {}
    await cat_parallel._run_parallel_tail_writes(
        spec, set(), accounting, loader_pool_factory=_fake_pool_factory(), approved_maps=((), ())
    )
    assert accounting["carried_relationships"] == 9
    assert [ev[0] for ev in events] == ["parallel_carried", "commit_phase", "products"]
    assert events[0][1] == [
        ("1" * 64, "src-alpha", "last_good"),
        ("2" * 64, "src-alpha", "last_good"),
        ("3" * 64, "src-beta", "last_good"),
    ]
    assert events[0][2] == {0: 50, 1: 100, 2: 500}
    seq_carried.assert_not_awaited()

    # Fallback when fewer than 2 distinct source_id chains exist.
    events.clear()
    spec_single = SimpleNamespace(
        **{**spec.__dict__, "loader": SimpleNamespace(fetch=AsyncMock(return_value=carried_rows[:2]))}
    )
    accounting_single = {}
    await cat_parallel._run_parallel_tail_writes(
        spec_single, set(), accounting_single, loader_pool_factory=_fake_pool_factory(), approved_maps=((), ())
    )
    assert accounting_single["carried_relationships"] == 99
    seq_carried.assert_awaited_once()


@pytest.mark.asyncio
async def test_extract_worker_cancellation_raises_without_partial_results(monkeypatch):
    _patch_parallel_write_stubs(monkeypatch)

    async def _cancel_replay(desc, emit):
        if desc["coordinates"]["source_id"] == "s-cancel":
            raise asyncio.CancelledError()
        await emit([("0" * 64, "Organization", "o-ok", "organization", 0, "{}")])
        return 1

    parallel_entries = [
        (0, "0" * 64, _make_disposition("s-ok", "d0"), {"replay": AsyncMock(), "replay_parallel": _cancel_replay}),
        (1, "1" * 64, _make_disposition("s-cancel", "d1"), {"replay": AsyncMock(), "replay_parallel": _cancel_replay}),
    ]
    with pytest.raises(asyncio.CancelledError):
        await cat_parallel.extract_catalog_sources_parallel(
            None,
            None,
            _fake_pool_factory(worker_count=2),
            SimpleNamespace(schema_name="cand"),
            parallel_entries,
            loader_role="l",
            control_schema="c",
        )

    single_entries = [
        (0, "0" * 64, _make_disposition("s-ok", "d0"), {"replay": _cancel_replay}),
        (1, "1" * 64, _make_disposition("s-cancel", "d1"), {"replay": _cancel_replay}),
    ]
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(
            cat_parallel.extract_catalog_sources_parallel(
                None,
                None,
                _fake_pool_factory(worker_count=2),
                SimpleNamespace(schema_name="cand"),
                single_entries,
                loader_role="l",
                control_schema="c",
            ),
            timeout=2.0,
        )


@pytest.mark.asyncio
async def test_relationship_worker_cancellation_raises_without_partial_results(monkeypatch):
    _patch_parallel_write_stubs(monkeypatch)

    async def _cancel_project(_conn, _target, disp, _snap, **_kwargs):
        if disp.descriptor["coordinates"]["source_id"] == "s-cancel":
            raise asyncio.CancelledError()
        return 4

    monkeypatch.setattr(sync, "project_fhir_catalog_relationships", _cancel_project)
    jobs = [
        (0, "0" * 64, _make_disposition("s-ok", "d0"), "current"),
        (1, "1" * 64, _make_disposition("s-cancel", "d1"), "current"),
    ]
    with pytest.raises(asyncio.CancelledError):
        await cat_parallel.project_relationships_parallel(
            _fake_pool_factory(worker_count=2),
            SimpleNamespace(schema_name="cand"),
            {"as_of": date(2026, 2, 1)},
            jobs,
            grant=SimpleNamespace(control_schema="reg"),
            loader_role="ldr",
            approved_maps=((), ()),
        )
