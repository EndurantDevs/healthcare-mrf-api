# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit coverage for Anthem network-partitioned roles, bidirectional locations, gzip bounds and AIMD slots."""

import copy
import gzip
import json
from contextlib import nullcontext
from unittest.mock import AsyncMock
from urllib.parse import parse_qsl, quote, urlsplit

import pytest

from process import provider_directory_anthem as anthem
from process import provider_directory_anthem_partition as anthem_partition
from process import provider_directory_fhir_response as fhir_response
from tests.test_process_provider_directory_fhir_unit import importer
from tests.test_provider_directory_anthem import _source

BASE = anthem.API_BASE
NET_EXT_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _checkpoint_context():
    return importer.PaginationCheckpointContext(
        canonical_api_base=BASE,
        source_scope_hash="anthem-partition-scope",
        source_ids=("source-example",),
        owner_run_id="run-example",
        acquisition_root_run_id="root-example",
        endpoint_id="endpoint-example",
        dataset_id="dataset-example",
        lineage_verified=True,
    )


def _fresh_state(resource_type: str, page_count: int = 2):
    return importer.PaginationResumeState(
        next_url=anthem.start_url(resource_type, page_count),
        pages_processed=0,
        rows_processed=0,
        recent_url_hashes=(),
        resumed=False,
        completeness={},
    )


def _resumed_state(saved_checkpoint: dict):
    return importer.PaginationResumeState(
        next_url=saved_checkpoint["next_url"],
        pages_processed=saved_checkpoint["pages_processed"],
        rows_processed=saved_checkpoint["rows_processed"],
        recent_url_hashes=(),
        resumed=True,
        completeness=copy.deepcopy(saved_checkpoint["completeness"]),
    )


def _role_entry(role_id: str, network_id: str) -> dict:
    return {
        "resource": {
            "resourceType": "PractitionerRole",
            "id": role_id,
            "active": True,
            "practitioner": {"reference": f"Practitioner/prac-{role_id}"},
            "organization": {"reference": f"Organization/org-{role_id}"},
            "location": [{"reference": f"Location/loc-{role_id}"}],
            "extension": [
                {
                    "url": NET_EXT_URL,
                    "valueReference": {"reference": f"Organization/{network_id}"},
                }
            ],
        }
    }


def _location_entry(loc_id: str) -> dict:
    return {
        "resource": {
            "resourceType": "Location",
            "id": loc_id,
            "status": "active",
            "name": f"Clinic {loc_id}",
        }
    }


def _org_entry(org_id: str) -> dict:
    return {
        "resource": {
            "resourceType": "Organization",
            "id": org_id,
            "active": True,
            "name": f"Network {org_id}",
        }
    }


def _count_bundle(total: int) -> dict:
    return {"resourceType": "Bundle", "type": "searchset", "total": total}


def _make_location_server(all_ids: list[str], *, fail_state_by_key: dict[str, bool] | None = None):
    async def fetch_locations(_source_record, url: str, **_kwargs):
        parsed = urlsplit(url)
        query_by_key = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if query_by_key.get("_summary") == "count":
            return 200, _count_bundle(len(all_ids)), None, 1
        count = int(query_by_key["_count"])
        offset = int(query_by_key.get("_offset", "0"))
        sort_expr = query_by_key["_sort"]
        if fail_state_by_key and sort_expr == "_id" and offset == 2 and not fail_state_by_key["triggered"]:
            fail_state_by_key["triggered"] = True
            return 503, None, None, 1
        ordered_ids = list(reversed(all_ids)) if sort_expr == "-_id" else list(all_ids)
        chunk_ids = ordered_ids[offset : offset + count]
        bundle_by_field = {
            "resourceType": "Bundle",
            "type": "searchset",
            "entry": [_location_entry(loc_id) for loc_id in chunk_ids],
        }
        if offset + len(chunk_ids) < len(ordered_ids):
            next_link = f"{BASE}/Location?_count={count}&_offset={offset + len(chunk_ids)}&_sort={sort_expr}"
            bundle_by_field["link"] = [{"relation": "next", "url": next_link}]
        return 200, bundle_by_field, None, 1

    return fetch_locations


def _install_checkpoint_harness(monkeypatch, resource_type: str, fetch_fn):
    written_ids: list[str] = []
    saved_checkpoints: list[dict] = []

    async def write_batch(_model, batch_rows):
        written_ids.extend(entity["resource_id"] for entity in batch_rows)
        return len(batch_rows)

    async def save_checkpoint(_ctx, _rtype, **kwargs):
        saved_checkpoints.append(copy.deepcopy(kwargs))

    monkeypatch.setitem(importer.PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE, BASE, 2)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_fn)
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_fresh_state(resource_type, 2)),
    )
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", save_checkpoint)
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())
    return write_batch, written_ids, saved_checkpoints


async def _run_full_fetch(resource_type: str, write_batch, run_id: str = "run-1"):
    return await importer._fetch_resource_rows(
        _source(),
        resource_type,
        per_resource_limit=0,
        page_limit=0,
        page_count=2,
        timeout=5,
        run_id=run_id,
        row_batch_handler=write_batch,
        row_batch_size=2,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(),
    )


def test_decoded_body_limit_is_scoped_to_anthem_practitioner_role():
    wire_limit = 20 * 1024 * 1024
    assert anthem.decoded_body_limit(BASE + "/PractitionerRole?_count=1000&_sort=_id", wire_limit) == 64 * 1024 * 1024
    assert anthem.decoded_body_limit(BASE + "/Location?_count=1000&_sort=_id", wire_limit) == wire_limit
    assert anthem.decoded_body_limit("https://other.example/PractitionerRole?_count=1000", wire_limit) == wire_limit
    raw = json.dumps({"resourceType": "Bundle", "pad": "a" * 3000}).encode()
    compressed = gzip.compress(raw)
    assert len(compressed) < 1024 < len(raw) < 4096
    decoded = fhir_response.decode_bounded_response_body(compressed, "gzip", 1024, max_decoded_bytes=4096)
    assert decoded == raw
    with pytest.raises(ValueError, match="provider_directory_response_decoded_limit_exceeded"):
        fhir_response.decode_bounded_response_body(compressed, "gzip", 1024, max_decoded_bytes=2048)
    with pytest.raises(ValueError, match="provider_directory_response_wire_limit_exceeded"):
        fhir_response.decode_bounded_response_body(compressed + b"\x00" * 1024, "gzip", 1024, max_decoded_bytes=4096)


@pytest.mark.asyncio
async def test_anthem_request_slots_halves_on_throttle_and_recovers_after_clean_pages():
    slots = fhir_response._AnthemRequestSlots(capacity=8)
    slots.RECOVERY_CLEAN_RESPONSES = 3
    slots.REDUCTION_COOLDOWN_SECONDS = 15.0

    async def send_503():
        return (503, None, None, 10)

    async def send_200():
        return (200, {"resourceType": "Bundle"}, None, 10)

    await slots.send(importer, send_503, {})
    assert slots.limit == 4
    # Concurrent throttle responses inside the cooldown window must not cascade reductions.
    await slots.send(importer, send_503, {})
    assert slots.limit == 4
    await slots.send(importer, send_200, {})
    await slots.send(importer, send_200, {})
    assert slots.limit == 4
    await slots.send(importer, send_200, {})
    assert slots.limit == 5
    await slots.send(importer, send_200, {})
    slots.last_reduced_at -= 20.0
    await slots.send(importer, send_503, {})
    assert slots.limit == 2 and slots.consecutive_clean == 0


def test_network_and_bidirectional_url_and_boundary_validation():
    start = anthem.network_start_url("net-1", 100)
    encoded_next = BASE + "/PractitionerRole?_count=100&_offset=2&_sort=_id&network=Organization%2Fnet-1"
    assert anthem.network_next_url(start, encoded_next, "net-1", 100, 2) is encoded_next
    with pytest.raises(ValueError, match="untrusted_anthem_pagination_link"):
        anthem.network_next_url(start, encoded_next.replace("net-1", "net-2"), "net-1", 100, 2)
    with pytest.raises(ValueError, match="untrusted_anthem_pagination_link"):
        anthem.network_next_url(start, encoded_next, "net-1", 100, 3)

    valid_bundle_map = {"resourceType": "Bundle", "type": "searchset", "entry": [_role_entry("r1", "net-1")]}
    assert anthem.network_page_boundary(valid_bundle_map, "net-1", None, 100) == "r1"
    anthem_abs_entry = copy.deepcopy(_role_entry("r1", "net-1"))
    anthem_abs_entry["resource"]["extension"][0]["valueReference"]["reference"] = f"{BASE}/Organization/net-1"
    anthem_abs_map = {"resourceType": "Bundle", "type": "searchset", "entry": [anthem_abs_entry]}
    assert anthem.network_page_boundary(anthem_abs_map, "net-1", None, 100) == "r1"
    foreign_origin_entry = copy.deepcopy(_role_entry("r1", "net-1"))
    foreign_origin_entry["resource"]["extension"][0]["valueReference"]["reference"] = (
        "https://foreign.example/fhir/Organization/net-1"
    )
    foreign_origin_map = {"resourceType": "Bundle", "type": "searchset", "entry": [foreign_origin_entry]}
    with pytest.raises(ValueError, match="anthem_network_partition_entry_mismatch"):
        anthem.network_page_boundary(foreign_origin_map, "net-1", None, 100)
    wrong_net_map = {"resourceType": "Bundle", "type": "searchset", "entry": [_role_entry("r1", "net-2")]}
    with pytest.raises(ValueError, match="anthem_network_partition_entry_mismatch"):
        anthem.network_page_boundary(wrong_net_map, "net-1", None, 100)

    desc_start = anthem.bidirectional_start_url("Location", 100, descending=True)
    desc_next = BASE + "/Location?_count=100&_offset=2&_sort=-_id"
    assert anthem.bidirectional_next_url(desc_start, desc_next, "Location", 100, 2, descending=True) is desc_next
    with pytest.raises(ValueError, match="untrusted_anthem_pagination_link"):
        anthem.bidirectional_next_url(desc_start, desc_next.replace("-_id", "_id"), "Location", 100, 2, descending=True)

    desc_bundle_map = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [_location_entry("loc-9"), _location_entry("loc-5")],
    }
    assert anthem.bidirectional_page_boundary(desc_bundle_map, "Location", "loc-z", 100, descending=True) == "loc-5"
    with pytest.raises(ValueError, match="anthem_sorted_id_page_invalid"):
        anthem.bidirectional_page_boundary(desc_bundle_map, "Location", "loc-8", 100, descending=True)


def test_legacy_sequential_resume_stays_on_sequential_path():
    legacy = importer.PaginationResumeState(
        next_url=BASE + "/PractitionerRole?_count=500&_sort=_id&_offset=500",
        pages_processed=1,
        rows_processed=500,
        recent_url_hashes=(),
        resumed=True,
        completeness={anthem.SORTED_LAST_ID_KEY: "role-000499"},
    )
    assert not anthem.uses_network_partition_plan("PractitionerRole", legacy)
    assert anthem.uses_network_partition_plan("PractitionerRole", _fresh_state("PractitionerRole"))
    legacy_loc = importer.PaginationResumeState(
        next_url=BASE + "/Location?_count=1000&_sort=_id&_offset=1000",
        pages_processed=1,
        rows_processed=1000,
        recent_url_hashes=(),
        resumed=True,
        completeness={anthem.SORTED_LAST_ID_KEY: "loc-000999"},
    )
    assert not anthem.uses_bidirectional_plan("Location", legacy_loc)
    assert anthem.uses_bidirectional_plan("Location", _fresh_state("Location"))


def _make_mock_anthem_server(networks_by_id: dict[str, list[str]], *, missing_count: int = 0):
    """Build a synthetic Anthem PractitionerRole handler supporting _summary=count and network pagination."""
    sorted_nets = sorted(networks_by_id)

    def serve_request(_source_record, url: str, **_kwargs):
        parsed = urlsplit(url)
        query_by_key = dict(parse_qsl(parsed.query, keep_blank_values=True))
        resource = parsed.path.rsplit("/", 1)[-1]
        if resource == "Organization" and query_by_key.get("type") == "ntwk":
            count = int(query_by_key["_count"])
            offset = int(query_by_key.get("_offset", "0"))
            chunk_ids = sorted_nets[offset : offset + count]
            bundle_by_field = {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [_org_entry(nid) for nid in chunk_ids],
            }
            if offset + len(chunk_ids) < len(sorted_nets):
                nxt = f"{BASE}/Organization?type=ntwk&_count={count}&_sort=_id&_offset={offset + len(chunk_ids)}"
                bundle_by_field["link"] = [{"relation": "next", "url": nxt}]
            return 200, bundle_by_field, None, 1
        if resource == "PractitionerRole" and query_by_key.get("_summary") == "count":
            if query_by_key.get("network:missing") == "true":
                return 200, _count_bundle(missing_count), None, 1
            if "network" in query_by_key:
                nid = query_by_key["network"].split("/", 1)[1]
                return 200, _count_bundle(len(networks_by_id.get(nid, []))), None, 1
            total = sum(len(role_ids) for role_ids in networks_by_id.values()) + missing_count
            return 200, _count_bundle(total), None, 1
        if resource == "PractitionerRole" and "network" in query_by_key:
            nid = query_by_key["network"].split("/", 1)[1]
            role_ids = sorted(networks_by_id[nid])
            count = int(query_by_key["_count"])
            offset = int(query_by_key.get("_offset", "0"))
            chunk_ids = role_ids[offset : offset + count]
            bundle_by_field = {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [_role_entry(rid, nid) for rid in chunk_ids],
            }
            if offset + len(chunk_ids) < len(role_ids):
                nxt = (
                    f"{BASE}/PractitionerRole?_count={count}&_offset={offset + len(chunk_ids)}"
                    f"&_sort=_id&network={quote('Organization/' + nid, safe='')}"
                )
                bundle_by_field["link"] = [{"relation": "next", "url": nxt}]
            return 200, bundle_by_field, None, 1
        return 400, None, None, 1

    return serve_request


@pytest.mark.asyncio
async def test_network_partitioned_roles_completes_all_networks_and_resumes_cleanly(monkeypatch):
    """Verify largest-first network scheduling, durable checkpointing on 503, and exact resume."""
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", ())
    networks_by_id = {
        "net-empty": [],
        "net-small": ["r-s1", "r-s2"],
        "net-big": ["r-b1", "r-b2", "r-b3", "r-b4", "r-b5"],
    }
    server = _make_mock_anthem_server(networks_by_id)
    fail_state_by_key = {"triggered": False}

    async def flaky_fetch(source_record, url, **kwargs):
        if "net-big" in url and "_offset=2" in url and not fail_state_by_key["triggered"]:
            fail_state_by_key["triggered"] = True
            return 503, None, None, 1
        return server(source_record, url, **kwargs)

    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", flaky_fetch
    )
    monkeypatch.setenv(anthem.NETWORK_PARTITION_CONCURRENCY_ENV, "1")

    first = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-1")
    assert not first.complete and first.next_url_remaining and first.error == "http_503"
    assert first.fetch_mode == "checkpointed_paged"
    assert first.fetch_diagnostic is not None and first.fetch_diagnostic["status"] == 503
    last_saved = saved_checkpoints[-1]
    assert last_saved["next_url"] is not None
    plan = last_saved["completeness"][anthem.NETWORK_PARTITION_PLAN_KEY]
    assert [part["n"] for part in plan["partitions"]] == ["net-big", "net-small", "net-empty"]
    assert plan["partitions"][0]["r"] == 2 and plan["partitions"][0]["s"] == "a"

    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_resumed_state(last_saved)),
    )
    second = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-2")
    assert second.complete and not second.next_url_remaining and second.error is None
    assert second.rows_fetched == 7
    assert saved_checkpoints[-1]["next_url"] is None
    assert sorted(written_ids) == sorted(["r-s1", "r-s2", "r-b1", "r-b2", "r-b3", "r-b4", "r-b5"])


@pytest.mark.asyncio
async def test_network_partition_fails_closed_on_unnetworked_roles(monkeypatch):
    server = _make_mock_anthem_server({"net-a": ["r1"]}, missing_count=1)
    monkeypatch.setitem(importer.PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE, BASE, 2)
    monkeypatch.setattr(importer, "_fetch_source_json", AsyncMock(side_effect=server))
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_fresh_state("PractitionerRole", 2)),
    )
    save_mock = AsyncMock()
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", save_mock)
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())
    outcome = await _run_full_fetch("PractitionerRole", AsyncMock())
    assert not outcome.complete and outcome.error == "anthem_network_partition_unnetworked_roles"
    save_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_network_partition_resets_single_drifted_network_without_losing_others(monkeypatch):
    networks_by_id = {"net-a": ["ra1", "ra2", "ra3"], "net-b": ["rb1", "rb2"]}
    server = _make_mock_anthem_server(networks_by_id)
    drift_state_by_key = {"triggered": False}

    async def drifted_fetch(source_record, url, **kwargs):
        if "net-a" in url and "_offset=2" in url and not drift_state_by_key["triggered"]:
            drift_state_by_key["triggered"] = True
            return 200, {"resourceType": "Bundle", "type": "searchset", "entry": [_role_entry("ra2", "net-a")]}, None, 1
        return server(source_record, url, **kwargs)

    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", drifted_fetch
    )
    monkeypatch.setenv(anthem.NETWORK_PARTITION_CONCURRENCY_ENV, "2")

    outcome = await _run_full_fetch("PractitionerRole", write_batch)
    assert outcome.complete and outcome.error is None and outcome.rows_fetched == 5
    assert set(written_ids) == {"ra1", "ra2", "ra3", "rb1", "rb2"}
    final_plan = saved_checkpoints[-1]["completeness"][anthem.NETWORK_PARTITION_PLAN_KEY]
    net_a = next(part for part in final_plan["partitions"] if part["n"] == "net-a")
    assert net_a["x"] == 1 and net_a["s"] == "c"


@pytest.mark.asyncio
@pytest.mark.parametrize("total_count", [0, 1, 2, 5, 8, 9])
async def test_bidirectional_location_exact_coverage_with_zero_duplicates_or_gaps(monkeypatch, total_count):
    all_ids = [f"loc-{i:04d}" for i in range(total_count)]
    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "Location", _make_location_server(all_ids)
    )
    outcome = await _run_full_fetch("Location", write_batch)
    assert outcome.complete and not outcome.next_url_remaining and outcome.error is None
    assert outcome.rows_fetched == total_count
    assert len(written_ids) == total_count
    assert sorted(written_ids) == all_ids
    assert saved_checkpoints[-1]["next_url"] is None


@pytest.mark.asyncio
async def test_bidirectional_location_resumes_cleanly_after_transient_error(monkeypatch):
    """Verify bidirectional Location checkpoints cleanly on 503 and resumes with exact coverage."""
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", ())
    all_ids = [f"loc-{i:04d}" for i in range(10)]
    fail_state_by_key = {"triggered": False}
    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "Location", _make_location_server(all_ids, fail_state_by_key=fail_state_by_key)
    )
    first = await _run_full_fetch("Location", write_batch, run_id="run-1")
    assert not first.complete and first.next_url_remaining and first.error == "http_503"
    assert first.fetch_diagnostic is not None and first.fetch_diagnostic["status"] == 503
    last_saved = saved_checkpoints[-1]
    assert last_saved["next_url"] is not None

    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_resumed_state(last_saved)),
    )
    second = await _run_full_fetch("Location", write_batch, run_id="run-2")
    assert second.complete and not second.next_url_remaining and second.error is None
    assert second.rows_fetched == 10
    assert len(written_ids) == 10 and sorted(written_ids) == all_ids
    assert saved_checkpoints[-1]["next_url"] is None


@pytest.mark.asyncio
async def test_anthem_outer_session_sizes_request_concurrency_and_resource_timeouts(monkeypatch):
    """Ensure generic source session sizing includes Anthem concurrency and 120s minimum timeouts."""
    from contextlib import asynccontextmanager

    from process import provider_directory_generic_source_artifacts as generic_artifacts

    source = _source()
    assert anthem.request_concurrency(importer, [source]) == anthem.DEFAULT_NETWORK_PARTITION_CONCURRENCY + 6
    for resource_type in anthem.RESOURCES:
        assert importer._source_resource_timeout(source, resource_type, 60) == 120

    captured_kwargs: list[dict] = []

    @asynccontextmanager
    async def fake_session_scope(**kwargs):
        captured_kwargs.append(kwargs)
        yield

    monkeypatch.setattr(importer, "_source_http_session_scope", fake_session_scope)
    monkeypatch.setattr(importer, "_import_resources", AsyncMock(return_value={}))
    await generic_artifacts.import_resources_with_source_session(
        importer,
        [source],
        rest_page_prefetch=None,
        source_only=False,
        options={"resource_scan_concurrency": 8, "source_concurrency": 1},
    )
    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["request_concurrency"] == anthem.request_concurrency(importer, [source])


@pytest.mark.asyncio
async def test_network_partition_reports_census_and_network_progress(monkeypatch):
    """Emit live census progress and completed network counts through timing_progress_callback."""
    roles_by_network = {
        "net-a": ["role-1", "role-2"],
        "net-b": [],
        "net-c": ["role-3"],
    }
    server = _make_mock_anthem_server(roles_by_network)

    async def fetch_fn(source_record, url: str, **kwargs):
        return server(source_record, url, **kwargs)

    write_batch, _written_ids, _saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", fetch_fn
    )
    timing_events: list[dict] = []
    outcome = await importer._fetch_resource_rows(
        _source(),
        "PractitionerRole",
        per_resource_limit=0,
        page_limit=0,
        page_count=2,
        timeout=30,
        run_id="run-progress",
        row_batch_handler=write_batch,
        row_batch_size=2,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(),
        timing_progress_callback=timing_events.append,
    )
    assert outcome is not None and outcome.complete
    census_events = [event for event in timing_events if event.get("fetch_mode") == "census"]
    assert census_events and census_events[0]["networks_counted"] == 0 and census_events[0]["networks_total"] == 3
    assert census_events[-1]["networks_counted"] == 3 and census_events[-1]["networks_total"] == 3
    paged_events = [event for event in timing_events if event.get("fetch_mode") == "checkpointed_paged"]
    assert paged_events and paged_events[-1]["networks_completed"] == 2 and paged_events[-1]["networks_total"] == 2
