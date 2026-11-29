# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Ameritas geographic sweep, dense specialty reconciliation, and retained retry."""

import json
import sqlite3

import pytest

from process import ameritas_directory_sweep as sweep
from process.ameritas_directory_capture import _sanitize_retained_wire
from process.ameritas_directory_normalization import SPECIALTY_CODES
from process.ameritas_directory_store import AmeritasCapture
from process.guardian_directory_geography import JURISDICTIONS
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile
from tests.test_ameritas_directory_normalization import make_synthetic_row


def _minimal_plan(tmp_path, *, state="TX", zip_code="78701", bounds=(30.26, 30.27, -97.75, -97.74)):
    regions = [sweep.SearchRegion(state, zip_code, GeoTile(*bounds))]
    return sweep.SearchPlan(
        root=tmp_path,
        regions=tuple(regions),
        networks=("classic-ppo", "classic-ppo-plus", "platinum-coinsurance"),
        requests_per_second=25.0,
        max_origin_requests=5000,
        identity=canonical_json({"synthetic": True}),
        max_concurrency=4,
    )


def test_initialize_wire_strips_third_party_keys():
    raw = json.dumps(
        {
            "lastUpdatedDate": "2026-11-29T03:00:01Z",
            "googleMapsApiKey": "UNWANTED_SECRET_VALUE",
            "oidcClientId": "UNWANTED_CLIENT_ID",
        }
    ).encode()
    cleaned_by_field = json.loads(_sanitize_retained_wire("initialize", raw))
    assert cleaned_by_field == {"lastUpdatedDate": "2026-11-29T03:00:01Z"}


async def _noop():
    return None


async def _noop_progress(_payload):
    return None


@pytest.mark.asyncio
async def test_state_rules_deduplicate_and_retry_replays(tmp_path):
    plan = _minimal_plan(tmp_path)
    calls = []

    async def fake_request(kind, fields_by_name):
        key = canonical_json(fields_by_name)
        cached = capture.lookup(kind, key)
        if cached is not None:
            return json.loads(cached)
        calls.append((kind, fields_by_name))
        capture.reserve(kind, key)
        if kind == "initialize":
            body_map = {"lastUpdatedDate": "2026-11-29T03:00:01Z"}
        elif kind == "rules":
            nets = ["Classic (PPO)", "Platinum (Coinsurance)"]
            if fields_by_name["state"] != "WA":
                nets.append("Classic (PPO) & Plus")
            body_map = {"businessRule": {"networks": nets, "specialties": []}}
        else:
            entry_by_field = make_synthetic_row(latitude=30.265, longitude=-97.745)
            body_map = {
                "availableProvidersCount": 1,
                "finalProvidersCount": 1,
                "newDistance": 1,
                "providers": [entry_by_field],
            }
        capture.retain(kind, key, canonical_json(body_map).encode())
        return body_map

    db_file = tmp_path / "capture.sqlite3"
    conn = sqlite3.connect(db_file)
    scope = canonical_json(["ameritas-dental-directory-json-v1", plan.identity])
    capture = AmeritasCapture(conn, scope, plan.max_origin_requests, is_fresh=True)
    proof_by_field = await sweep.capture_directory(capture, plan, fake_request, _noop, _noop_progress)
    assert proof_by_field["state_network_pair_count"] == 2 and len(JURISDICTIONS) == 56
    first_call_count = len(calls)
    conn.close()

    conn_retry = sqlite3.connect(db_file)
    capture = AmeritasCapture(conn_retry, scope, plan.max_origin_requests, is_fresh=False)
    await sweep.capture_directory(capture, plan, fake_request, _noop, _noop_progress)
    assert len(calls) == first_call_count
    conn_retry.close()


def _dense_synthetic_roster():
    card_entries = [
        make_synthetic_row(
            ain=f"{900000000 + idx:09d}",
            providerId=f"{900000000 + idx:09d}",
            xrefNumber="000888001" if idx == 0 else f"{800000000 + idx:09d}",
            corpIndicator="C" if idx == 0 else "I",
            stdState="NY",
            stdCity="New York",
            stdZip="10017",
            latitude=40.7525,
            longitude=-73.9725,
            specialtyCode="GEN",
        )
        for idx in range(200)
    ]
    associate_entries = [
        make_synthetic_row(
            ain=f"{950000000 + idx:09d}",
            providerId=f"{950000000 + idx:09d}",
            xrefNumber="000888001",
            corpIndicator="M",
            stdState="NY",
            stdCity="New York",
            stdZip="10017",
            latitude=40.7525,
            longitude=-73.9725,
            specialtyCode="GEN",
        )
        for idx in range(5)
    ]
    return card_entries, associate_entries


@pytest.mark.asyncio
async def test_dense_window_reconciles_specialties(tmp_path):
    plan = sweep.SearchPlan(
        root=tmp_path,
        regions=(sweep.SearchRegion("NY", "10017", GeoTile(40.751, 40.754, -73.974, -73.971)),),
        networks=("classic-ppo-plus",),
        requests_per_second=50.0,
        max_origin_requests=5000,
        identity=canonical_json({"dense": True}),
        max_concurrency=2,
    )
    conn = sqlite3.connect(":memory:")
    capture = AmeritasCapture(conn, canonical_json(["a", plan.identity]), 5000, is_fresh=True)
    card_entries, associate_entries = _dense_synthetic_roster()

    async def fake_dense_request(kind, fields_by_name):
        if kind == "initialize":
            return {"lastUpdatedDate": "2026-11-29T03:00:01Z"}
        if kind == "rules":
            return {"businessRule": {"networks": ["Classic (PPO) & Plus"], "specialties": list(SPECIALTY_CODES)}}
        if kind == "additional":
            return [card_entries[0], *associate_entries]
        spec = fields_by_name.get("specialties")
        if spec and spec != "GEN":
            return {"availableProvidersCount": 0, "finalProvidersCount": 0, "newDistance": 1, "providers": []}
        return {
            "availableProvidersCount": 205,
            "finalProvidersCount": 205,
            "newDistance": 1,
            "providers": card_entries,
        }

    proof_by_field = await sweep.capture_directory(capture, plan, fake_dense_request, _noop, _noop_progress)
    assert proof_by_field["coverage"]["reconciled_windows"] >= 1
    assert not capture.has_gaps()
    assert capture.provider_row_count() == 205
    conn.close()
