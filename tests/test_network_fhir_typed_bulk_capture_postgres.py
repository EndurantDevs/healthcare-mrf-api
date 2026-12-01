# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify deferred-index typed graph capture and pre-materialized pair lookup parity on PostgreSQL."""

import hashlib
import json
import os
import sys
from datetime import date
from types import SimpleNamespace
from uuid import UUID, uuid4, uuid5

import asyncpg
import pytest

from process.network_fhir_plan_tier_graph import PLAN_EVIDENCE_DDL
from process.network_fhir_typed_capture import LEGACY_TABLES, _content_summary, _create_typed_capture_stage
from process.network_fhir_typed_contract import ADDRESS_FIELDS, CELL_COLUMNS, PAIR_COLUMNS
from process.network_fhir_typed_source import (
    _canonicalize,
    _check_page,
    _consume,
    _counts,
    _finalize_stage_table,
    _pairs,
    _project_page,
    _same_rows,
    _workspace,
    verify_typed_source_graph,
)

pytestmark = pytest.mark.asyncio
_BASE_URI = "https://fhir.example.test/r4"
_AS_OF = date(2026, 10, 1)
_PLAN_TIER_KEY = "a" * 64


def _recording_canonicalizer(recorded_batches):
    """Wrap the native canonicalizer (or a |city_zip/|street fallback stub) while recording batch sizes."""
    try:
        import ptg2_address_canon as real_native
    except ImportError:
        real_native = None

    def fallback_batch(address_tuples):
        canonical_entries = []
        for address_tuple in address_tuples:
            first_line, _second, city_name, state_name, postal_code, _country = address_tuple
            if not first_line and not (city_name and state_name and postal_code):
                canonical_entries.append({"address_key": None, "identity_key": None})
                continue
            suffix = "|street" if first_line else "|city_zip"
            normalized = "v2|" + "|".join(part or "" for part in address_tuple).lower() + suffix
            key_uuid = uuid5(UUID(int=0), normalized)
            canonical_entries.append({"address_key": str(key_uuid), "identity_key": normalized})
        return canonical_entries

    def canonicalize_batch(address_tuples):
        recorded_batches.append(list(address_tuples))
        if real_native is not None:
            delegate = getattr(real_native, "canonicalize_address_keys_batch", None) or real_native.canonicalize_batch
            return delegate(address_tuples)
        return fallback_batch(address_tuples)

    return SimpleNamespace(canonicalize_address_keys_batch=canonicalize_batch, canonicalize_batch=canonicalize_batch)


def _wire_row(resource_type, resource_id, payload_dict):
    encoded_payload = json.dumps(payload_dict, separators=(",", ":"), sort_keys=True)
    payload_digest = hashlib.sha256(encoded_payload.encode()).hexdigest()
    site_uuid = str(uuid5(UUID(int=1), resource_id)) if resource_type == "Location" else None
    return {
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": payload_digest,
        "payload_json": encoded_payload,
        "site_id": site_uuid,
    }


def _fixture_wire_rows(*, plan_tiers):
    plan_tier_by_field = {"network_key_id": _PLAN_TIER_KEY} if plan_tiers else {}
    city_zip_by_field = {
        "status": "active",
        "city_name": "Boston",
        "state_name": "MA",
        "postal_code": "02110",
        "country_code": "US",
    }
    street_by_field = {**city_zip_by_field, "first_line": "100 Main St"}
    return [
        _wire_row("Location", "loc-blank", {"status": "active"}),
        _wire_row("Location", "loc-city-zip", city_zip_by_field),
        _wire_row("Location", "loc-dup-a", street_by_field),
        _wire_row("Location", "loc-dup-b", street_by_field),
        _wire_row("Organization", "net-active", {"active": True}),
        _wire_row("Organization", "net-inactive", {"active": False}),
        _wire_row("Organization", "org-valid", {"npi": "1000000004", "active": True}),
        _wire_row("Practitioner", "prac-bad-npi", {"npi": "1234567890", "active": True}),
        _wire_row("Practitioner", "prac-valid", {"npi": "1234567893", "active": True}),
        _wire_row(
            "OrganizationAffiliation",
            "aff-one",
            {
                "participating_organization_ref": "Organization/org-valid",
                "network_refs": ["Organization/net-active", _BASE_URI + "/Organization/net-active"],
                "location_refs": ["Location/loc-dup-a", _BASE_URI + "/Location/loc-dup-a", "Location/loc-city-zip"],
                "period_start": "2026-01-01",
                "period_end": "2026-12-31",
                **plan_tier_by_field,
            },
        ),
        _wire_row("PractitionerRole", "role-no-net", {"practitioner_ref": "Practitioner/prac-valid"}),
        _wire_row(
            "PractitionerRole",
            "role-valid",
            {
                "practitioner_ref": _BASE_URI + "/Practitioner/prac-valid",
                "network_refs": ["Organization/net-active", "Organization/net-inactive"],
                "location_refs": [
                    "Location/loc-dup-a",
                    "Location/loc-dup-b",
                    "Location/loc-blank",
                    "Location/loc-city-zip",
                ],
                **plan_tier_by_field,
            },
        ),
    ]


async def _index_count(connection, schema_name):
    return await connection.fetchval(
        "SELECT count(*) FROM pg_index idx "
        "JOIN pg_class tbl ON tbl.oid=idx.indrelid "
        "JOIN pg_namespace ns ON ns.oid=tbl.relnamespace "
        "WHERE ns.nspname=$1",
        schema_name,
    )


async def _assert_matches_raw_replay(connection, stage, origin, wire_rows, *, plan_tiers):
    async with _workspace(connection, plan_tiers=plan_tiers, factored=False) as replay:
        replay_rows = [{**entry, "plan_network_refs": []} for entry in wire_rows] if plan_tiers else wire_rows
        await _check_page(connection, replay, replay_rows, _BASE_URI, _AS_OF, plan_tiers=plan_tiers)
        await _canonicalize(connection, replay, checker=True)
        await _pairs(connection, replay, origin, _AS_OF, checker=True, plan_tiers=plan_tiers)
        await _same_rows(
            connection,
            stage.relation("cells"),
            replay.relation("cells"),
            CELL_COLUMNS,
            ("resource_type", "resource_id"),
        )
        await _same_rows(
            connection,
            stage.relation("addresses"),
            replay.relation("addresses"),
            ("raw_key", *ADDRESS_FIELDS, "address_key", "canonical_identity"),
            ("raw_key",),
        )
        await _same_rows(
            connection,
            stage.relation("pairs"),
            replay.relation("pairs"),
            PAIR_COLUMNS,
            ("resource_type", "resource_id", "network_source_key", "location_resource_id"),
        )
        assert await _counts(connection, stage, len(wire_rows)) == await _counts(connection, replay, len(wire_rows))


async def _assert_street_only_pair_locations(connection, stage):
    identities = await connection.fetch(
        "SELECT first_line, canonical_identity FROM " + stage.relation("addresses") + " ORDER BY first_line NULLS FIRST"
    )
    assert len(identities) == 2
    assert identities[0]["first_line"] is None and identities[0]["canonical_identity"].endswith("|city_zip")
    assert identities[1]["first_line"] == "100 Main St" and identities[1]["canonical_identity"].endswith("|street")
    pair_locations = [
        row["location_resource_id"]
        for row in await connection.fetch(
            "SELECT DISTINCT location_resource_id FROM " + stage.relation("pairs") + " ORDER BY 1"
        )
    ]
    assert pair_locations == ["loc-dup-a", "loc-dup-b"]


@pytest.mark.parametrize("plan_tiers", [False, True])
async def test_deferred_capture_indexes_and_lookup_pairs_match_raw_replay(monkeypatch, plan_tiers):
    """Verify deferred capture index build, distinct-address batching, and lookup-joined pairs match raw replay."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    recorded_batches = []
    monkeypatch.setitem(sys.modules, "ptg2_address_canon", _recording_canonicalizer(recorded_batches))
    wire_rows = _fixture_wire_rows(plan_tiers=plan_tiers)
    origin = SimpleNamespace(source_uri=_BASE_URI)
    schema_name = "typed_bulk_test_" + uuid4().hex
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction():
            stage = await _create_typed_capture_stage(connection, schema_name, table_names=LEGACY_TABLES)
            assert stage.deferred_indexes == set(LEGACY_TABLES)
            assert await _index_count(connection, schema_name) == 0
            plan_table = "plan_evidence_" + uuid4().hex if plan_tiers else None
            if plan_table:
                await connection.execute(f'CREATE TEMP TABLE "{plan_table}" ({PLAN_EVIDENCE_DDL}) ON COMMIT DROP')
            await _project_page(connection, stage, wire_rows, plan_table=plan_table)
            await _finalize_stage_table(connection, stage, "cells")
            await _canonicalize(connection, stage)
            assert len(recorded_batches) == 1 and len(recorded_batches[0]) == 3
            await _finalize_stage_table(connection, stage, "addresses")
            await _pairs(connection, stage, origin, _AS_OF, plan_tiers=plan_tiers)
            await _finalize_stage_table(connection, stage, "pairs")
            assert stage.deferred_indexes == set()
            assert await _index_count(connection, schema_name) == 4
            await _assert_street_only_pair_locations(connection, stage)
            await _assert_matches_raw_replay(connection, stage, origin, wire_rows, plan_tiers=plan_tiers)
            lingering_temp = await connection.fetchval(
                "SELECT count(*) FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'fhir_typed_%'"
            )
            assert lingering_temp == 0
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


def _witness_entry(dataset_id, resource_type, resource_id, payload_by_field):
    encoded = json.dumps(payload_by_field, sort_keys=True, separators=(",", ":"))
    return {
        "dataset_id": dataset_id,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": hashlib.sha256(encoded.encode()).hexdigest(),
        "payload_json": encoded,
        "acquired_resource_sha256": None,
    }


def _plan_tier_plan_entry(dataset_id, source_id, tier_doc, network_id):
    return _witness_entry(
        dataset_id,
        "InsurancePlan",
        tier_doc["plan_resource_id"],
        {
            "source_id": source_id,
            "resource_id": tier_doc["plan_resource_id"],
            "network_refs": [f"Organization/{network_id}"],
            "plan_json": {
                "canonical_contract_id": "healthporta.uhc.provider-directory-canonical.v2",
                "plan_key": tier_doc["plan_scope"],
                "network_tiers": ["preferred", "standard"],
            },
        },
    )


def _plan_tier_role_entry(dataset_id, resource_type, resource_id, subject_field, subject_ref, tier_doc):
    return _witness_entry(
        dataset_id,
        resource_type,
        resource_id,
        {
            "active": True,
            subject_field: subject_ref,
            "network_refs": ["Organization/net-active", _BASE_URI + "/Organization/net-active"],
            "location_refs": ["Location/loc-1", _BASE_URI + "/Location/loc-1"],
            "insurance_plan_refs": ["InsurancePlan/" + tier_doc["plan_resource_id"]],
            "plan_scope": tier_doc["plan_scope"],
            "network_tier": tier_doc["network_tier"],
            "network_key_id": tier_doc["network_key_id"],
        },
    )


def _plan_tier_witness_pages(dataset_id):
    """Build multi-page synthetic plan-tier witness fixtures covering cache warm-up, hits, and misses."""
    from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID
    from tests.test_registry_fhir_plan_tier_bindings import tier_document

    tier_a = tier_document(plan_id="plan-a", tier="preferred", year=2026)
    tier_b = tier_document(plan_id="plan-b", tier="standard", year=2026)
    plan_entries = sorted(
        [
            _plan_tier_plan_entry(dataset_id, UHC_PROVIDER_FILE_SOURCE_ID, tier_a, "net-plan-a"),
            _plan_tier_plan_entry(dataset_id, UHC_PROVIDER_FILE_SOURCE_ID, tier_b, "net-plan-b"),
        ],
        key=lambda item: item["resource_id"],
    )
    location_payload_by_field = {
        "status": "active",
        "first_line": "100 Main St",
        "city_name": "Boston",
        "state_name": "MA",
        "postal_code": "02110",
        "country_code": "US",
    }
    aff_ref = ("participating_organization_ref", "Organization/net-active")
    prac_ref = ("practitioner_ref", "Practitioner/prac-1")
    pages = (
        tuple(plan_entries),
        (
            _witness_entry(dataset_id, "Location", "loc-1", location_payload_by_field),
            _witness_entry(dataset_id, "Organization", "net-active", {"active": True, "npi": "1000000004"}),
            _witness_entry(dataset_id, "Organization", "net-plan-a", {"active": True}),
            _witness_entry(dataset_id, "Organization", "net-plan-b", {"active": True}),
        ),
        tuple(
            _plan_tier_role_entry(dataset_id, "OrganizationAffiliation", rid, *aff_ref, tier_a)
            for rid in ("aff-1", "aff-2")
        ),
        (_witness_entry(dataset_id, "Practitioner", "prac-1", {"active": True, "npi": "1234567893"}),),
        (_plan_tier_role_entry(dataset_id, "PractitionerRole", "role-1", *prac_ref, tier_a),),
        (_plan_tier_role_entry(dataset_id, "PractitionerRole", "role-2", *prac_ref, tier_b),),
        (_plan_tier_role_entry(dataset_id, "PractitionerRole", "role-3", *prac_ref, tier_b),),
    )
    return UHC_PROVIDER_FILE_SOURCE_ID, pages


def _make_pages_export(origin, pages):
    from contextlib import asynccontextmanager

    from process.network_fhir_source_witness_contract import CONTRACT

    async def _iter_pages():
        for page in pages:
            yield page

    @asynccontextmanager
    async def _export(**_selection):
        yield {"contract": CONTRACT, "origin": origin, "resources": _iter_pages}

    return _export


def _plan_tier_origin(source_id, dataset_id, pages):
    from process.network_fhir_source_witness_contract import source_origin
    from tests.test_named_fhir_typed_graph import origin_fields

    counts_by_kind = {}
    for page in pages:
        for entry in page:
            counts_by_kind[entry["resource_type"]] = counts_by_kind.get(entry["resource_type"], 0) + 1
    return source_origin(
        origin_fields()
        | {
            "source_id": source_id,
            "dataset_id": dataset_id,
            "source_uri": _BASE_URI,
            "source_aliases": (source_id,),
            "resource_counts": tuple(sorted(counts_by_kind.items())),
            "resource_hashes": tuple((kind, "e" * 64) for kind in sorted(counts_by_kind)),
            "descriptor_counts": tuple(sorted(counts_by_kind.items())),
        }
    )


@pytest.mark.parametrize("plan_tiers", [False, True])
async def test_native_pair_producer_matches_sql(monkeypatch, plan_tiers):
    """Verify Rust TypedPairProducer matches SQL fallback and independent raw replay under small chunks."""
    from process import network_fhir_typed_source as typed_source

    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    if typed_source._native_pair_producer_cls() is None:
        pytest.skip("TypedPairProducer not built in active extension")
    monkeypatch.setattr(typed_source, "_NATIVE_ROLE_INITIAL_LIMIT", 1)
    monkeypatch.setattr(typed_source, "_NATIVE_PAIR_TARGET", 2)
    monkeypatch.setattr(typed_source, "_NATIVE_ROLE_MIN_LIMIT", 1)

    wire_rows = _fixture_wire_rows(plan_tiers=plan_tiers)
    origin = SimpleNamespace(source_uri=_BASE_URI)
    native_schema = "typed_native_pairs_" + uuid4().hex
    sql_schema = "typed_sql_pairs_" + uuid4().hex
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction():
            native_stage = await _create_typed_capture_stage(connection, native_schema, table_names=LEGACY_TABLES)
            sql_stage = await _create_typed_capture_stage(connection, sql_schema, table_names=LEGACY_TABLES)
            plan_table = "plan_evidence_" + uuid4().hex if plan_tiers else None
            if plan_table:
                await connection.execute(f'CREATE TEMP TABLE "{plan_table}" ({PLAN_EVIDENCE_DDL}) ON COMMIT DROP')
            for stage in (native_stage, sql_stage):
                await _project_page(connection, stage, wire_rows, plan_table=plan_table)
                await _finalize_stage_table(connection, stage, "cells")
                await _canonicalize(connection, stage)
                await _finalize_stage_table(connection, stage, "addresses")
            await _pairs(connection, native_stage, origin, _AS_OF, plan_tiers=plan_tiers)
            await _finalize_stage_table(connection, native_stage, "pairs")
            monkeypatch.setattr(typed_source, "_native_pair_producer_cls", lambda: None)
            await _pairs(connection, sql_stage, origin, _AS_OF, plan_tiers=plan_tiers)
            await _finalize_stage_table(connection, sql_stage, "pairs")
            await _same_rows(
                connection,
                native_stage.relation("pairs"),
                sql_stage.relation("pairs"),
                PAIR_COLUMNS,
                ("resource_type", "resource_id", "network_source_key", "location_resource_id"),
            )
            await _assert_matches_raw_replay(connection, native_stage, origin, wire_rows, plan_tiers=plan_tiers)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{native_schema}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{sql_schema}" CASCADE')
        await connection.close()


async def test_plan_tier_copy_matches_replay(monkeypatch):
    """Verify plan-tier Rust binary COPY hits cached pages and matches independent replay bit-for-bit."""
    from process import network_fhir_typed_source as typed_source
    from process.network_fhir_typed_contract import graph_document

    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    native = pytest.importorskip("ptg2_address_canon")
    if not hasattr(native, "prepare_typed_plan_tier_copy"):
        pytest.skip("prepare_typed_plan_tier_copy not built in active extension")
    source_id, pages = _plan_tier_witness_pages("dataset-plan-tier-copy")
    origin = _plan_tier_origin(source_id, "dataset-plan-tier-copy", pages)
    export = _make_pages_export(origin, pages)
    fast_hit_pages = []
    original_fast = typed_source._prepare_plan_tier_copy_fast

    def _track_fast(*args, **kwargs):
        prepared = original_fast(*args, **kwargs)
        if prepared is not None:
            fast_hit_pages.append(prepared[1])
        return prepared

    monkeypatch.setattr(typed_source, "_prepare_plan_tier_copy_fast", _track_fast)
    schema_name = "typed_plan_copy_" + uuid4().hex
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction():
            stage = await _create_typed_capture_stage(connection, schema_name, table_names=LEGACY_TABLES)
            total = await _consume(
                export, connection, stage, "published_normalized", origin, checker=False, as_of=_AS_OF, plan_tiers=True
            )
            await _finalize_stage_table(connection, stage, "cells")
            await _canonicalize(connection, stage)
            await _finalize_stage_table(connection, stage, "addresses")
            await _pairs(connection, stage, origin, _AS_OF, plan_tiers=True)
            await _finalize_stage_table(connection, stage, "pairs")
            counts = await _counts(connection, stage, total)
            stage.document = graph_document(origin, _AS_OF.isoformat(), counts, plan_tiers=True)
            assert len(fast_hit_pages) >= 4
            async with _workspace(connection, plan_tiers=True, factored=False) as replay:
                verified = await verify_typed_source_graph(
                    export,
                    connection,
                    stage,
                    source_profile="published_normalized",
                    reviewed_origin=origin,
                    membership_as_of=_AS_OF.isoformat(),
                    replay_stage=replay,
                )
                assert verified == total
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


async def test_capture_summary_skips_copy_hash():
    """Verify capture content summary uses set-based counts without invoking full-table binary COPY."""
    from unittest.mock import AsyncMock

    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchrow=AsyncMock(return_value={"cells": 10, "addresses": 4, "pairs": 12}),
        copy_from_query=AsyncMock(side_effect=AssertionError("full-table COPY hash must not run")),
    )
    stage = SimpleNamespace(names=LEGACY_TABLES, relation=lambda kind: f'"synthetic".source_{kind}')
    first = await _content_summary(connection, stage, graph={"counts": {"pair_rows": 12}}, catalog_descriptor={"id": 1})
    second = await _content_summary(
        connection, stage, graph={"counts": {"pair_rows": 12}}, catalog_descriptor={"id": 1}
    )
    assert first == second
    assert {kind: entry["rows"] for kind, entry in first.items()} == {"cells": 10, "addresses": 4, "pairs": 12}
    assert all(len(entry["sha256"]) == 64 for entry in first.values())
    connection.copy_from_query.assert_not_awaited()


def _high_fanout_role_wire_rows():
    street_by_field = {
        "status": "active",
        "first_line": "200 Oak St",
        "city_name": "Boston",
        "state_name": "MA",
        "postal_code": "02110",
        "country_code": "US",
    }
    net_ids = [f"net-{index:02d}" for index in range(4)]
    loc_ids = [f"loc-{index:02d}" for index in range(3)]
    wire_rows = [
        *(_wire_row("Organization", net_id, {"active": True}) for net_id in net_ids),
        *(_wire_row("Location", loc_id, street_by_field) for loc_id in loc_ids),
        _wire_row("Practitioner", "prac-1", {"npi": "1234567893", "active": True}),
        _wire_row(
            "PractitionerRole",
            "role-fanout",
            {
                "practitioner_ref": "Practitioner/prac-1",
                "network_refs": [f"Organization/{net_id}" for net_id in net_ids] + ["Organization/net-00"],
                "location_refs": [f"Location/{loc_id}" for loc_id in loc_ids],
            },
        ),
    ]
    return wire_rows


class _RecordingPairProducer:
    def __init__(self, inner, batch_sizes):
        self._inner = inner
        self._batch_sizes = batch_sizes

    def __getattr__(self, name):
        return getattr(self._inner, name)

    def next_pair_batch_copy_bytes(self, max_pairs):
        copy_bytes, pair_count = self._inner.next_pair_batch_copy_bytes(max_pairs)
        if pair_count:
            self._batch_sizes.append(pair_count)
        return copy_bytes, pair_count


async def test_high_fanout_role_streams_bounded(monkeypatch):
    """Verify a single role whose fan-out exceeds the pair budget streams in bounded COPY batches."""
    from process import network_fhir_typed_source as typed_source

    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    producer_cls = typed_source._native_pair_producer_cls()
    if producer_cls is None:
        pytest.skip("TypedPairProducer not built in active extension")
    monkeypatch.setattr(typed_source, "_NATIVE_PAIR_TARGET", 3)

    copy_batch_sizes = []
    monkeypatch.setattr(
        typed_source,
        "_native_pair_producer_cls",
        lambda: (
            lambda base_uri, plan_tiers: _RecordingPairProducer(producer_cls(base_uri, plan_tiers), copy_batch_sizes)
        ),
    )
    wire_rows = _high_fanout_role_wire_rows()
    origin = SimpleNamespace(source_uri=_BASE_URI)
    schema_name = "typed_fanout_pairs_" + uuid4().hex
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction():
            stage = await _create_typed_capture_stage(connection, schema_name, table_names=LEGACY_TABLES)
            await _project_page(connection, stage, wire_rows)
            await _finalize_stage_table(connection, stage, "cells")
            await _canonicalize(connection, stage)
            await _finalize_stage_table(connection, stage, "addresses")
            await _pairs(connection, stage, origin, _AS_OF, plan_tiers=False)
            await _finalize_stage_table(connection, stage, "pairs")
            assert copy_batch_sizes == [3, 3, 3, 3]
            await _assert_matches_raw_replay(connection, stage, origin, wire_rows, plan_tiers=False)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()
