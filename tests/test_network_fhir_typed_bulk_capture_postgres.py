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
from process.network_fhir_typed_capture import TABLES, _create_typed_capture_stage
from process.network_fhir_typed_contract import ADDRESS_FIELDS, CELL_COLUMNS, PAIR_COLUMNS
from process.network_fhir_typed_source import (
    _canonicalize,
    _check_page,
    _counts,
    _finalize_stage_table,
    _pairs,
    _project_page,
    _same_rows,
    _workspace,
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
    async with _workspace(connection, plan_tiers=plan_tiers) as replay:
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
            stage = await _create_typed_capture_stage(connection, schema_name)
            assert stage.deferred_indexes == set(TABLES)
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
