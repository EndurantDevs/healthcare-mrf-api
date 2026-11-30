# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify plan-family isolation, ELITE deduplication, prefix closure, and retained upgrades."""

import asyncio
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
from tests.test_guardian_directory_capture import _card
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


def test_empty_search_allows_null_providers_only_when_zero_results():
    """Empty non-redirect search pages may serialize providers as null only when the key is present and count is 0."""
    assert sweep._search_result({"redirect": False, "providers": None, "totalResults": 0}) == (0, [])
    with pytest.raises(ValueError, match="guardian_search_count_mismatch"):
        sweep._search_result({"redirect": False, "providers": None, "totalResults": 1})
    with pytest.raises(ValueError, match="guardian_search_count_mismatch"):
        sweep._search_result({"redirect": False, "totalResults": 0})


async def test_unit_mile_subtiles_close_dense_two_mile_gap(monkeypatch):
    """A capped two-mile tile closes directly when its one-mile sub-tiles return complete pages."""
    monkeypatch.setattr(sweep, "_CARD_LIMIT", 2)
    tile = GeoTile(39.985, 40.015, -80.015, -79.985)
    selector = ("PPO", "")
    scope = canonical_json(["PA", "00001", *selector])
    subtiles = sweep._unit_subtiles(tile)
    assert len(subtiles) == 4
    cards_by_center = {
        sub.center: _card(f"sub-{index}", latitude=sub.center[0], longitude=sub.center[1])
        for index, sub in enumerate(subtiles)
    }
    observed_radius_values = []

    async def request(kind, payload):
        assert kind == "search"
        params = payload["searchParams"]
        observed_radius_values.append(params["miles"])
        assert params["miles"] == "1"
        card = cards_by_center[(params["latitude"], params["longitude"])]
        return {"redirect": False, "providers": [card], "totalResults": 1}

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 100, fresh=True)
        window_parts = [scope, tile.bounds]
        capture.record_gap(window_parts, "unresolved_result_cap", 4, Counter(["a", "b"]), 1.5)
        is_closed = await sweep._can_reconcile_gap(
            capture,
            window_parts,
            4,
            Counter(["a", "b"]),
            request,
            1.5,
            "unresolved_result_cap",
            {},
        )
        assert is_closed and not capture.has_gaps()
        assert observed_radius_values == ["1", "1", "1", "1"]


async def test_single_denied_proxy_does_not_trigger_global_hold(tmp_path, monkeypatch):
    """Five simultaneous 403 denials on one proxy rotate cleanly onto a healthy proxy without a global hold."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(guardian, "_json_body", AsyncMock(return_value=b'{"ok":true}'))
    plan = SimpleNamespace(root=tmp_path, max_concurrency=6, requests_per_second=500)
    binding = Mock()
    binding.cooldown_snapshot.return_value = {"cooldowns": []}
    bad_route = SimpleNamespace(proxy_id="route-bad", request_options={"proxy": "https://bad.test"})
    good_route = SimpleNamespace(proxy_id="route-good", request_options={"proxy": "https://good.test"})

    def pick_route(_binding, _url, _cursor=None, exclude_ids=frozenset(), **_kwargs):
        return good_route if "route-bad" in exclude_ids else bad_route

    monkeypatch.setattr(guardian, "_selection", Mock(side_effect=pick_route))
    pause = AsyncMock()
    denied_counts = [0]
    all_denied_started = asyncio.Event()

    @asynccontextmanager
    async def reply(_method, _url, **options):
        if options["proxy"] == "https://bad.test":
            denied_counts[0] += 1
            if denied_counts[0] >= guardian._MAX_CONSECUTIVE_AUTH_DENIALS:
                all_denied_started.set()
            await all_denied_started.wait()
            yield SimpleNamespace(status=403, headers={})
            return
        await all_denied_started.wait()
        yield SimpleNamespace(status=200, headers={})

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 40, fresh=True)
        async with guardian._requester(plan, capture, binding, AsyncMock(), pause, AsyncMock()) as request:
            outcomes = await asyncio.gather(*(request("search", {"q": f"req-{idx}"}) for idx in range(6)))
            assert outcomes == [{"ok": True}] * 6
        assert denied_counts[0] >= guardian._MAX_CONSECUTIVE_AUTH_DENIALS
        pause.assert_not_awaited()


async def test_recursive_prefix_partition_requires_child_total_accounting(monkeypatch):
    """A capped prefix stays unresolved when its alphabetic child totals do not account for its total."""
    monkeypatch.setattr(sweep, "_CARD_LIMIT", 2)
    tile = GeoTile(39.999, 40.001, -80.001, -79.999)
    region = sweep.SearchRegion("PA", "00001", tile)
    selector = ("PPO", "")
    scope = canonical_json(["PA", "00001", *selector])
    cards_by_prefix = {
        "a": [
            {**_card("a-1", latitude=40.0, longitude=-80.0), "ddsLastName": "ALFA"},
            {**_card("a-2", latitude=40.0, longitude=-80.0), "ddsLastName": "A SMITH"},
        ],
        "al": [
            {**_card("a-1", latitude=40.0, longitude=-80.0), "ddsLastName": "ALFA"},
        ],
    }

    async def request(kind, payload):
        assert kind == "search"
        prefix = payload["searchParams"]["dentistName"]
        if prefix == "a":
            return {"redirect": False, "providers": cards_by_prefix["a"], "totalResults": 3}
        matched = cards_by_prefix.get(prefix, [])
        return {"redirect": False, "providers": matched, "totalResults": len(matched)}

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 200, fresh=True)
        window_parts = [scope, tile.bounds]
        dense_window = sweep.DenseWindow(window_parts, region, selector, 4, Counter(), 1.0)
        is_closed, is_uncapped, _reported_total = await sweep._partition_prefix(
            dense_window, capture, request, "dentistName", ("a",), 4, max_depth=2
        )
        assert not is_closed and not is_uncapped


async def test_root_partitions_stay_open_when_unmatched_provider_leaves_total_short(monkeypatch):
    """Uncapped root prefix and specialty probes do not close a window when reported totals remain short."""
    monkeypatch.setattr(sweep, "_CARD_LIMIT", 4)
    tile = GeoTile(39.999, 40.001, -80.001, -79.999)
    region = sweep.SearchRegion("PA", "00001", tile)
    selector = ("PPO", "")
    scope = canonical_json(["PA", "00001", *selector])
    known_card_map = {
        **_card("known-1", latitude=40.0, longitude=-80.0),
        "ddsLastName": "ALFA",
        "ddsPracticeName": "ALFA CLINIC",
    }

    async def request(kind, payload):
        if kind == "specialty":
            return [{"specialtyId": "1", "specialtyName": "General Dentist"}]
        params = payload["searchParams"]
        if payload["filters"].get("specialties") == ["General Dentist"]:
            return {"redirect": False, "providers": [known_card_map], "totalResults": 1}
        if params.get("dentistName") == "a" or params.get("officeName") == "a":
            return {"redirect": False, "providers": [known_card_map], "totalResults": 1}
        return {"redirect": False, "providers": [], "totalResults": 0}

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 200, fresh=True)
        window_parts = [scope, tile.bounds]
        dense_window = sweep.DenseWindow(window_parts, region, selector, 3, Counter(), 1.0)
        assert not await sweep._can_reconcile_partitions(capture, dense_window, request, {})


def test_office_organization_and_middle_initial_merge_cleanly():
    """Office organizations merge aliases and practitioners expand matching single-letter middle initials."""
    first_office_map = {
        "resourceType": "Organization",
        "id": "guardian-office-synthetic",
        "name": "Example Dental",
        "identifier": [{"system": "urn:guardian:directory:practice-id", "value": "555"}],
    }
    second_office_map = {
        **first_office_map,
        "name": "Example Dental Group",
    }
    merged_office = merge_guardian_resources(first_office_map, second_office_map)
    assert merged_office["name"] == "Example Dental"
    assert merged_office["alias"] == ["Example Dental Group"]

    short_name = normalize_guardian_detail(
        detail(denMastId="doctor-7", planType="PPO", ddsFirstName="PAT", ddsMiddleName="A")
    )
    long_name = normalize_guardian_detail(
        detail(denMastId="doctor-7", planType="PPO", ddsFirstName="PAT", ddsMiddleName="ALEX")
    )
    short_person = next(item for item in short_name if item["resourceType"] == "Practitioner")
    long_person = next(item for item in long_name if item["resourceType"] == "Practitioner")
    merged_person = merge_guardian_resources(short_person, long_person)
    assert merged_person["name"][0]["given"] == ["PAT", "ALEX"]


async def test_finder_admission_coalesces_subsecond_rate_writes_and_flushes(tmp_path, monkeypatch):
    """High-rate admissions avoid per-request rate-file fsyncs while preserving cross-run pacing."""
    from process import delta_dental_directory_worker as dd_worker

    writes = []
    real_write = dd_worker._write_destination_state

    def record_write(root, name, value):
        writes.append((name, list(value)))
        real_write(root, name, value)

    monkeypatch.setattr(dd_worker, "_write_destination_state", record_write)
    clock_values = [1000.0]
    monkeypatch.setattr(dd_worker, "time", lambda: clock_values[0])

    plan = SimpleNamespace(root=tmp_path, requests_per_second=1000.0)
    admission = dd_worker.FinderAdmission(plan, AsyncMock())
    reserved_steps = []
    for step in range(5):
        clock_values[0] = 1000.0 + step * 0.01
        await admission.admit(lambda step=step: reserved_steps.append(step))

    assert reserved_steps == [0, 1, 2, 3, 4]
    assert len(writes) == 1 and writes[0] == (dd_worker._RATE_NAME, [1000.0, 0.001])

    admission.interval = 0.05
    clock_values[0] = 1000.05
    await admission.admit(lambda: reserved_steps.append(5))
    assert len(writes) == 2 and writes[1] == (dd_worker._RATE_NAME, [1000.05, 0.05])

    clock_values[0] = 1000.20
    await admission.admit(lambda: reserved_steps.append(6))
    assert len(writes) == 2

    admission.flush_rate()
    assert len(writes) == 3 and writes[2] == (dd_worker._RATE_NAME, [1000.20, 0.05])
    admission.flush_rate()
    assert len(writes) == 3

    clock_values[0] = 999.50
    await admission.admit(lambda: reserved_steps.append(7))
    assert len(writes) == 3
    admission.flush_rate()
    assert len(writes) == 4 and writes[3] == (dd_worker._RATE_NAME, [999.50, 0.05])


def _empty_200_response():
    return SimpleNamespace(
        status=200,
        headers={"Content-Length": "0"},
        content_type="application/octet-stream",
        content_length=0,
        read=AsyncMock(return_value=b""),
        content=SimpleNamespace(iter_chunked=Mock()),
    )


def _json_200_response(raw_bytes):
    async def chunks(_size):
        yield raw_bytes

    return SimpleNamespace(
        status=200,
        headers={"Content-Type": "application/json; charset=utf-8"},
        content_type="application/json",
        content_length=len(raw_bytes),
        read=AsyncMock(return_value=raw_bytes),
        content=SimpleNamespace(iter_chunked=chunks),
    )


def _install_rotating_routes(monkeypatch, route_count):
    routes = [
        SimpleNamespace(proxy_id=f"route-{index}", request_options={"proxy": f"https://proxy-{index}.test"})
        for index in range(route_count)
    ]
    route_indices = [0]

    def pick_route(_binding, _url, _cursor=None, exclude_ids=frozenset(), **_kwargs):
        candidates = [route for route in routes if route.proxy_id not in exclude_ids]
        if not candidates:
            raise guardian.SourceProxyUnavailable(None)
        picked = candidates[route_indices[0] % len(candidates)]
        route_indices[0] += 1
        return picked

    monkeypatch.setattr(guardian, "_selection", Mock(side_effect=pick_route))


async def test_repeated_empty_200_detail_marks_absent_while_transient_blip_recovers(tmp_path, monkeypatch):
    """Transient empty-200 replies retry to recovery while repeated empty-200 details mark absent."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    _install_rotating_routes(monkeypatch, 4)
    plan = SimpleNamespace(root=tmp_path, max_concurrency=2, requests_per_second=500)
    binding = Mock(cooldown_snapshot=Mock(return_value={"cooldowns": []}))
    blip_body = canonical_json(detail(denMastId="doctor-blip", planType="PPO", practiceId="P1")).encode()
    attempts_by_master = {"doctor-blip": 0, "doctor-gone": 0}

    @asynccontextmanager
    async def reply(_method, url, **options):
        if url.endswith("/providersearch"):
            yield _empty_200_response()
            return
        master = options["json"]["denMastId"]
        attempts_by_master[master] += 1
        if master == "doctor-blip" and attempts_by_master[master] >= 2:
            yield _json_200_response(blip_body)
            return
        yield _empty_200_response()

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    blip_fields_map = {"cardType": "P", "denMastId": "doctor-blip", "planType": "PPO", "practiceId": "P1"}
    gone_fields_map = {"cardType": "P", "denMastId": "doctor-gone", "planType": "PPO", "practiceId": "P1"}
    gone_key = canonical_json(gone_fields_map)

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 50, fresh=True)
        capture.enqueue_details([blip_fields_map, gone_fields_map])
        async with guardian._requester(plan, capture, binding, AsyncMock(), AsyncMock(), AsyncMock()) as request:
            queue = sweep._DetailQueue(capture, request, AsyncMock(), AsyncMock(), limit=2)
            await queue.capture_pending()
            assert await request("detail", gone_fields_map) is None
            summary_map = capture.summary(guardian.RESOURCE_TYPES)
            assert summary_map["absent_detail_requests"] == 1
            assert summary_map["resource_counts"]["Practitioner"] == 1
            with pytest.raises(guardian.SourceProxyError, match="^guardian_response_content_invalid$"):
                await request("search", {"q": "must-not-mark-absent"})

        assert attempts_by_master == {"doctor-blip": 2, "doctor-gone": guardian._EMPTY_DETAIL_CONFIRMATIONS}
        assert capture.lookup("detail", gone_key) == b""
        assert capture.detail_batch("", 10) == []
        assert db.execute("SELECT count(*) FROM header_rejection WHERE payload=?", (gone_key,)).fetchone() == (
            guardian._EMPTY_DETAIL_CONFIRMATIONS,
        )


async def test_consecutive_empty_200_details_trip_outage_breaker(tmp_path, monkeypatch):
    """Sustained empty-200 detail responses across distinct records abort rather than dropping records."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(guardian, "_MAX_CONSECUTIVE_EMPTY_DETAILS", 2)
    _install_rotating_routes(monkeypatch, 3)
    plan = SimpleNamespace(root=tmp_path, max_concurrency=1, requests_per_second=500)
    binding = Mock(cooldown_snapshot=Mock(return_value={"cooldowns": []}))

    @asynccontextmanager
    async def reply(_method, _url, **_options):
        yield _empty_200_response()

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    first_fields_map = {"cardType": "P", "denMastId": "doctor-1", "planType": "PPO", "practiceId": "P1"}
    second_fields_map = {"cardType": "P", "denMastId": "doctor-2", "planType": "PPO", "practiceId": "P1"}

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 50, fresh=True)
        capture.enqueue_details([first_fields_map, second_fields_map])
        with pytest.raises(guardian.SourceProxyError, match="^guardian_response_content_invalid$"):
            async with guardian._requester(plan, capture, binding, AsyncMock(), AsyncMock(), AsyncMock()) as request:
                assert await request("detail", first_fields_map) is None
                await request("detail", second_fields_map)
        assert db.execute(
            "SELECT status FROM request WHERE kind='detail' AND payload=?", (canonical_json(second_fields_map),)
        ).fetchone() == ("pending",)


async def test_empty_200_detail_fails_closed_without_three_distinct_routes(tmp_path, monkeypatch):
    """Fewer than three distinct proxy routes cannot confirm an empty-200 detail as absent."""
    monkeypatch.setattr(guardian.asyncio, "sleep", AsyncMock())
    _install_rotating_routes(monkeypatch, 2)
    plan = SimpleNamespace(root=tmp_path, max_concurrency=1, requests_per_second=500)
    binding = Mock(cooldown_snapshot=Mock(return_value={"cooldowns": []}))

    @asynccontextmanager
    async def reply(_method, _url, **_options):
        yield _empty_200_response()

    @asynccontextmanager
    async def create_http(**options):
        await options["connector"].close()
        yield SimpleNamespace(request=reply)

    monkeypatch.setattr(guardian.aiohttp, "ClientSession", create_http)
    fields_map = {"cardType": "P", "denMastId": "doctor-small-pool", "planType": "PPO", "practiceId": "P1"}

    with closing(sqlite3.connect(":memory:")) as db:
        capture = GuardianCapture(db, "example", 50, fresh=True)
        capture.enqueue_details([fields_map])
        with pytest.raises(guardian.SourceProxyError, match="^guardian_response_content_invalid$"):
            async with guardian._requester(plan, capture, binding, AsyncMock(), AsyncMock(), AsyncMock()) as request:
                await request("detail", fields_map)
        assert db.execute(
            "SELECT status FROM request WHERE kind='detail' AND payload=?", (canonical_json(fields_map),)
        ).fetchone() == ("pending",)
