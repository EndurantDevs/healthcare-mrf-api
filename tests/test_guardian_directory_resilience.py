# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify plan-family isolation, ELITE deduplication, prefix closure, and retained upgrades."""

import sqlite3
from collections import Counter
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import guardian_directory_capture as guardian
from process import guardian_directory_sweep as sweep
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.guardian_directory_normalization import merge_guardian_resources, normalize_guardian_detail
from process.guardian_directory_reconcile import reconcile_retained_edition
from process.guardian_directory_store import GuardianCapture
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import GeoTile
from tests.test_guardian_directory_normalization import detail, family


def test_ppo_and_mdc_same_dentist_master_stay_isolated():
    """PPO/ELITE and MDC use separate dentist master ID namespaces and never collide."""
    ppo_resources = normalize_guardian_detail(
        detail(planType="PPO", denMastId="doctor-42", npi="1234567893", ddsFirstName="Alex", ddsLastName="Example")
    )
    mdc_resources = normalize_guardian_detail(
        detail(
            planType="MDC",
            denMastId="doctor-42",
            npi="1999999992",
            ddsFirstName="Robin",
            ddsLastName="Sample",
            networks="Example Managed Network",
        )
    )
    (ppo_person,) = family(ppo_resources, "Practitioner")
    (mdc_person,) = family(mdc_resources, "Practitioner")
    assert ppo_person["id"] != mdc_person["id"]
    assert ppo_person["identifier"][0]["system"] == "urn:guardian:directory:dentist-id"
    assert mdc_person["identifier"][0]["system"] == "urn:guardian:directory:mdc-dentist-id"
    assert merge_guardian_resources(
        {**ppo_person, "qualification": [{"code": {"text": "DDS"}}]},
        {**ppo_person, "qualification": [{"code": {"text": "DMD"}}]},
    )["qualification"] == [{"code": {"text": "DDS"}}, {"code": {"text": "DMD"}}]


async def test_ppo_detail_with_local_elite_supersedes_pending_elite_lookup():
    """Draining PPO details first skips redundant ELITE lookups when PPO proves Local Elite."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        covered_ppo_map = {"cardType": "P", "denMastId": "101", "planType": "PPO", "practiceId": "P1"}
        covered_elite_map = {**covered_ppo_map, "planType": "ELITE"}
        uncovered_ppo_map = {"cardType": "P", "denMastId": "102", "planType": "PPO", "practiceId": "P2"}
        uncovered_elite_map = {**uncovered_ppo_map, "planType": "ELITE"}
        capture.enqueue_details([covered_ppo_map, covered_elite_map, uncovered_ppo_map, uncovered_elite_map])
        fetched_keys = []

        async def fetch(kind, fields):
            key = canonical_json(fields)
            fetched_keys.append((fields["denMastId"], fields["planType"]))
            networks = "DentalGuard Preferred~Local Elite" if fields["denMastId"] == "101" else "DentalGuard Preferred"
            if fields["planType"] == "ELITE":
                networks = "Local Elite"
            body_map = detail(**fields, networks=networks)
            capture.reserve(kind, key)
            capture.retain(kind, key, canonical_json(body_map).encode())
            return body_map

        queue = sweep._DetailQueue(capture, fetch, AsyncMock(), AsyncMock(), limit=1)
        await queue.capture_pending()
        assert fetched_keys == [("101", "PPO"), ("102", "PPO"), ("102", "ELITE")]
        assert db.execute(
            "SELECT status FROM request WHERE kind='detail' AND payload=?", (canonical_json(covered_elite_map),)
        ).fetchone() == ("superseded",)
        assert capture.summary(guardian.RESOURCE_TYPES)["origin_requests"] == 3


def test_reconcile_retained_edition_clears_conflicts_gaps_and_interrupted_sends():
    """Reopening an upgraded edition recovers sent rows, state circles, MDC conflicts, and dup gaps."""
    old_plan_map = {
        "regions": [{"state": "PA", "zip_code": "00001", "bounds": [39.999, 40.001, -80.001, -79.999]}],
        "selectors": [{"planType": "PPO"}, {"planType": "PPO", "clientType": "client-alias"}, {"planType": "MDC"}],
        "requests_per_second": 2.0,
        "max_origin_requests": 1000,
        "max_concurrency": 2,
    }
    new_plan_map = {
        **old_plan_map,
        "selectors": [{"planType": "PPO"}, {"planType": "MDC"}],
        "requests_per_second": 40.0,
        "max_concurrency": 40,
    }
    old_scope = canonical_json([guardian.ADAPTER_ID, canonical_json(old_plan_map)])
    new_scope = canonical_json([guardian.ADAPTER_ID, canonical_json(new_plan_map)])
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, old_scope, 1000, fresh=True)
        interrupted_key = canonical_json({"cardType": "P", "denMastId": "999", "planType": "PPO", "practiceId": "P9"})
        capture.reserve("detail", interrupted_key)
        ppo_doc = detail(planType="PPO", denMastId="doctor-42", npi="1234567893", networks="Example Dental~Local Elite")
        mdc_doc = detail(
            planType="MDC",
            denMastId="doctor-42",
            npi="1999999992",
            ddsFirstName="Robin",
            ddsLastName="Sample",
            networks="Example Managed Network",
        )
        ppo_key = canonical_json({k: ppo_doc[k] for k in ("cardType", "denMastId", "planType", "practiceId")})
        mdc_key = canonical_json({k: mdc_doc[k] for k in ("cardType", "denMastId", "planType", "practiceId")})
        elite_key = canonical_json(
            {**{k: ppo_doc[k] for k in ("cardType", "denMastId", "practiceId")}, "planType": "ELITE"}
        )
        capture.enqueue_details(
            [{"cardType": "P", "denMastId": "doctor-42", "planType": "ELITE", "practiceId": ppo_doc["practiceId"]}]
        )
        for key, doc in ((ppo_key, ppo_doc), (mdc_key, mdc_doc)):
            capture.reserve("detail", key)
            capture.retain("detail", key, canonical_json(doc).encode())
        capture.project(ppo_key, normalize_guardian_detail(ppo_doc))
        inactive_scope = canonical_json(["PA", "00001", "PPO", "client-alias"])
        capture.record_gap([inactive_scope, [39.999, 40.001, -80.001, -79.999]], "unresolved_result_cap", 200, {"a"}, 1)
        db.execute(
            "INSERT INTO circle VALUES (?,?,?,?)", (canonical_json(["PA", "00001", "PPO", ""]), 40.0, -80.0, 2.0)
        )
        db.commit()

        reopened = GuardianCapture(db, new_scope, 1000, fresh=False)
        reconcile_retained_edition(reopened, (("PPO", ""), ("MDC", "")))
        assert db.execute("SELECT status FROM request WHERE payload=?", (interrupted_key,)).fetchone() == ("pending",)
        assert db.execute("SELECT status FROM request WHERE payload=?", (mdc_key,)).fetchone() == ("projected",)
        assert db.execute("SELECT status FROM request WHERE payload=?", (elite_key,)).fetchone() == ("superseded",)
        assert not reopened.has_gaps()
        assert reopened.covers_tile(canonical_json(["PA", "00002", "PPO", ""]), (40.0, -80.0), 0.5)
        assert db.execute("PRAGMA user_version").fetchone() == (4,)


async def test_alphabetical_prefix_partition_closes_dense_tile(monkeypatch):
    """Dense 2-mile cities partition by dentistName prefix and recurse on capped letters."""
    monkeypatch.setattr(sweep, "_CARD_LIMIT", 2)
    tile = GeoTile(39.999, 40.001, -80.001, -79.999)
    region = sweep.SearchRegion("PA", "00001", tile)
    selector = ("PPO", "")
    scope = canonical_json([region.state, region.zip_code, *selector])
    cards = [
        {
            "denMastId": f"D{idx}",
            "practiceId": "P1",
            "planType": "PPO",
            "cardType": "P",
            "ddsLastName": name,
            "latitude": 40.0,
            "longitude": -80.0,
            "distance": 0.0,
        }
        for idx, name in enumerate(("Adams", "Allen", "Baker", "Clark"))
    ]
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 500, fresh=True)
        keys, _ = sweep._observe(capture, scope, cards[:2], tile.center, 2)
        capture.record_gap([scope, tile.bounds], "unresolved_result_cap", len(cards), keys, 0.0)

        async def fetch(kind, payload):
            if kind == "specialty":
                return [{"specialtyId": "1", "specialtyName": "General Dentist"}]
            params = payload["searchParams"]
            if prefix := params.get("dentistName"):
                matched_cards = [c for c in cards if c["ddsLastName"].casefold().startswith(prefix.casefold())]
                return {"redirect": False, "totalResults": len(matched_cards), "providers": matched_cards[:2]}
            return {"redirect": False, "totalResults": len(cards), "providers": cards[:2]}

        await sweep._reconcile_gaps(capture, fetch, AsyncMock(), AsyncMock(), Counter(), limit=1)
        assert not capture.has_gaps()
        assert len(capture.detail_batch("", 10)) == len(cards)


async def test_consecutive_access_denials_escalate_to_global_hold(tmp_path, monkeypatch):
    """Repeated 403 replies across distinct proxies trigger a global destination hold."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    plan = SimpleNamespace(root=tmp_path, max_concurrency=2, requests_per_second=50)
    binding = Mock()
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    route_counts = [0]

    def pick_route(_binding, _url, _cursor=None, _exclude_ids=frozenset(), **_kwargs):
        route_counts[0] += 1
        return SimpleNamespace(proxy_id=f"route-{route_counts[0]}", request_options={"proxy": "https://proxy.test"})

    monkeypatch.setattr(guardian, "_selection", Mock(side_effect=pick_route))
    pause = AsyncMock()

    @asynccontextmanager
    async def forbidden(_method, _url, **_options):
        yield SimpleNamespace(status=403, headers={})

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=forbidden)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 20, fresh=True)
        with pytest.raises(guardian.SourceProxyError, match="guardian_directory_access_denied"):
            async with guardian._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
                await request("search", {"q": "denied"})
        assert binding.defer.call_count == guardian._MAX_CONSECUTIVE_AUTH_DENIALS
        pause.assert_awaited_once()


def test_reproject_migration_preserves_existing_projections_when_a_retained_body_mismatches():
    """A retained identity-mismatch detail aborts v4 migration without losing existing projections."""
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "edition", 100, fresh=True)
        valid_doc = detail(planType="PPO", denMastId="doctor-10", npi="1234567893", networks="Example Dental")
        valid_key = canonical_json({k: valid_doc[k] for k in ("cardType", "denMastId", "planType", "practiceId")})
        capture.reserve("detail", valid_key)
        capture.retain("detail", valid_key, canonical_json(valid_doc).encode())
        capture.project(valid_key, normalize_guardian_detail(valid_doc))
        prior_resources = list(capture.iter_resources())

        mismatched_field_map = {"cardType": "P", "denMastId": "doctor-11", "planType": "MDC", "practiceId": "office-01"}
        mismatched_key = canonical_json(mismatched_field_map)
        mismatched_doc = detail(**{**mismatched_field_map, "practiceId": "wrong-office"})
        capture.reserve("detail", mismatched_key)
        capture.retain("detail", mismatched_key, canonical_json(mismatched_doc).encode())

        with pytest.raises(ValueError, match="guardian_detail_identity_changed"):
            reconcile_retained_edition(capture, (("PPO", ""), ("MDC", "")))

        assert db.execute("PRAGMA user_version").fetchone() == (3,)
        assert list(capture.iter_resources()) == prior_resources
        assert capture.projected_count() == 1


@pytest.mark.parametrize("transient_status", [429, 500, 502, 503, 504])
async def test_serial_concurrency_retries_transient_statuses_on_another_route(tmp_path, monkeypatch, transient_status):
    """Normal captures at max_concurrency=1 isolate transient statuses and failover to another route."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(guardian, "_json_body", AsyncMock(return_value=b'{"ok":true}'))
    plan = SimpleNamespace(root=tmp_path, max_concurrency=1, requests_per_second=50)
    binding = Mock()
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    routes = [
        SimpleNamespace(proxy_id="route-1", request_options={"proxy": "https://proxy-1.test"}),
        SimpleNamespace(proxy_id="route-2", request_options={"proxy": "https://proxy-2.test"}),
    ]
    used_proxies = []

    def pick_route(_binding, _url, _cursor=None, exclude_ids=frozenset(), **_kwargs):
        candidates = [route for route in routes if route.proxy_id not in exclude_ids]
        assert candidates
        return candidates[0]

    monkeypatch.setattr(guardian, "_selection", Mock(side_effect=pick_route))
    pause = AsyncMock()

    @asynccontextmanager
    async def reply(_method, _url, **options):
        used_proxies.append(options["proxy"])
        if len(used_proxies) == 1:
            yield SimpleNamespace(status=transient_status, headers={"Retry-After": "10"})
            return
        yield SimpleNamespace(status=200, headers={})

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 20, fresh=True)
        async with guardian._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
            outcome = await request("search", {"q": "serial"})
            assert outcome == {"ok": True}
            assert request.stats()["worker_transient_retries"] == 1
        assert used_proxies == ["https://proxy-1.test", "https://proxy-2.test"]
        assert capture.attempt_count() == 2
        pause.assert_not_awaited()
