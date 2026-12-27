# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit coverage for Anthem network-partitioned roles, bidirectional locations, gzip bounds and AIMD slots."""

import asyncio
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
async def test_anthem_request_slots_tolerates_isolated_transients_and_recovers():
    """Isolated 504/timeouts hold concurrency, clusters halve once per cooldown, and clean pages recover."""
    slots = fhir_response._AnthemRequestSlots(capacity=32)
    assert slots.limit == 16
    slots.RECOVERY_CLEAN_RESPONSES = 3
    slots.REDUCTION_COOLDOWN_SECONDS = 15.0

    async def send_504():
        return (504, None, None, 10)

    async def send_timeout():
        return (None, None, "TimeoutError", 10)

    async def send_200():
        return (200, {"resourceType": "Bundle"}, None, 10)

    await slots.send(importer, send_200, {})
    await slots.send(importer, send_504, {})
    await slots.send(importer, send_200, {})
    await slots.send(importer, send_timeout, {})
    assert slots.limit == 16 and slots.reductions == 0
    assert slots.transient_by_kind == {"transient_http_504": 1, "transient_timeout": 1}

    await slots.send(importer, send_504, {})
    await slots.send(importer, send_504, {})
    await slots.send(importer, send_timeout, {})
    assert slots.limit == 8 and slots.reductions == 1
    await slots.send(importer, send_504, {})
    assert slots.limit == 8

    await slots.send(importer, send_200, {})
    await slots.send(importer, send_200, {})
    assert slots.limit == 8
    await slots.send(importer, send_200, {})
    assert slots.limit == 10 and slots.recoveries == 1


@pytest.mark.asyncio
async def test_anthem_request_slots_429_and_transient_floor_snapshot():
    """HTTP 429 halves toward floor=1 while clustered transients keep the transient floor and telemetry."""
    slots = fhir_response._AnthemRequestSlots(capacity=32)
    slots.REDUCTION_COOLDOWN_SECONDS = 15.0

    async def send_429():
        return (429, None, None, 10)

    async def send_504():
        return (504, None, None, 10)

    await slots.send(importer, send_429, {})
    assert slots.limit == 8 and slots.throttled_responses == 1 and slots.reductions == 1
    await slots.send(importer, send_429, {})
    assert slots.limit == 8 and slots.throttled_responses == 2

    slots.last_reduced_at -= 20.0
    for _ in range(3):
        await slots.send(importer, send_504, {})
    assert slots.limit == 6 and slots.reductions == 2

    slots.last_reduced_at -= 20.0
    await slots.send(importer, send_429, {})
    assert slots.limit == 3 and slots.consecutive_clean == 0 and slots.reductions == 3

    source_by_field = {
        **_source(),
        "_provider_directory_request_pacing_state": {"adaptive_request_slots": slots},
    }
    snapshot = fhir_response.request_concurrency_snapshot(source_by_field)
    assert snapshot is not None
    assert snapshot["capacity"] == 32 and snapshot["limit"] == 3 and snapshot["active"] == 0
    assert snapshot["started"] == snapshot["completed"] == 6
    assert snapshot["throttled_responses"] == 3 and snapshot["transient_failures"] == 3
    assert snapshot["transient_http_504"] == 3


@pytest.mark.asyncio
async def test_anthem_request_slots_retry_after_requires_positive_delay():
    """Zero or expired Retry-After headers stay in the transient window; positive delays halve immediately."""
    slots = fhir_response._AnthemRequestSlots(capacity=32)
    slots.REDUCTION_COOLDOWN_SECONDS = 15.0

    async def send_503_zero():
        return (503, {importer.SOURCE_RETRY_AFTER_FIELD: "0"}, None, 10)

    async def send_504_expired():
        return (504, {importer.SOURCE_RETRY_AFTER_FIELD: "Thu, 01 Jan 1970 00:00:00 GMT"}, None, 10)

    async def send_503_positive():
        return (503, {importer.SOURCE_RETRY_AFTER_FIELD: "2"}, None, 10)

    await slots.send(importer, send_503_zero, {})
    await slots.send(importer, send_504_expired, {})
    assert slots.limit == 16 and slots.throttled_responses == 0 and slots.transient_failures == 2

    await slots.send(importer, send_503_positive, {})
    assert slots.limit == 8 and slots.throttled_responses == 1 and slots.reductions == 1


@pytest.mark.asyncio
async def test_anthem_source_response_slots_exposes_live_concurrency_snapshot(monkeypatch):
    """Paced Anthem sends register slots in pacing_state so progress views expose live limits."""
    source_by_field = {**_source(), "_provider_directory_request_pacing_state": {}}
    assert fhir_response.request_concurrency_snapshot(source_by_field) is None

    async def send_ok(_source_record, _url, *, timeout):
        return (200, {"resourceType": "Bundle"}, None, 12)

    monkeypatch.setattr(importer.source_selection, "uses_credentialed_rest_transport", lambda *_a: False)
    monkeypatch.setattr(importer, "_fetch_source_json_unpaced", send_ok)
    async with importer._source_http_session_scope(force=True, request_concurrency=32):
        response = await fhir_response.fetch_paced_source_response(
            importer,
            source_by_field,
            f"{BASE}/PractitionerRole?_count=1000&_sort=_id",
            timeout=30,
        )
    assert response[0] == 200
    snapshot = fhir_response.request_concurrency_snapshot(source_by_field)
    assert snapshot is not None
    assert snapshot["capacity"] == 32
    assert snapshot["limit"] == 16
    assert snapshot["started"] == 1 and snapshot["completed"] == 1 and snapshot["active"] == 0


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
            sort_expr = query_by_key.get("_sort", "_id")
            role_ids = sorted(networks_by_id[nid], reverse=sort_expr == "-_id")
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
                    f"&_sort={sort_expr}&network={quote('Organization/' + nid, safe='')}"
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
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 1)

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
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 2)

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
    """Ensure generic source session sizing includes Anthem concurrency and 180s minimum timeouts."""
    from contextlib import asynccontextmanager

    from process import provider_directory_generic_source_artifacts as generic_artifacts

    source_record = _source()
    assert anthem.DEFAULT_NETWORK_PARTITION_CONCURRENCY == 24
    assert anthem.MAX_NETWORK_PARTITION_CONCURRENCY == 64
    assert anthem.request_concurrency(importer, [source_record]) == anthem.DEFAULT_NETWORK_PARTITION_CONCURRENCY + 8
    for resource_type in anthem.RESOURCES:
        assert importer._source_resource_timeout(source_record, resource_type, 60) == 180

    captured_kwargs: list[dict] = []

    @asynccontextmanager
    async def fake_session_scope(**kwargs):
        captured_kwargs.append(kwargs)
        yield

    monkeypatch.setattr(importer, "_source_http_session_scope", fake_session_scope)
    monkeypatch.setattr(importer, "_import_resources", AsyncMock(return_value={}))
    await generic_artifacts.import_resources_with_source_session(
        importer,
        [source_record],
        rest_page_prefetch=None,
        source_only=False,
        options={"resource_scan_concurrency": 8, "source_concurrency": 1},
    )
    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["request_concurrency"] == anthem.request_concurrency(importer, [source_record])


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


def test_network_descending_url_and_boundary_validation():
    desc_start = anthem.network_start_url("net-1", 100, descending=True)
    assert "_sort=-_id" in desc_start
    desc_next = BASE + "/PractitionerRole?_count=100&_offset=2&_sort=-_id&network=Organization%2Fnet-1"
    assert anthem.network_next_url(desc_start, desc_next, "net-1", 100, 2, descending=True) is desc_next
    with pytest.raises(ValueError, match="untrusted_anthem_pagination_link"):
        anthem.network_next_url(desc_start, desc_next.replace("-_id", "_id"), "net-1", 100, 2, descending=True)

    desc_bundle_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [_role_entry("r9", "net-1"), _role_entry("r5", "net-1")],
    }
    assert anthem.network_page_boundary(desc_bundle_by_field, "net-1", "rz", 100, descending=True) == "r5"
    with pytest.raises(ValueError, match="anthem_sorted_id_page_invalid"):
        anthem.network_page_boundary(desc_bundle_by_field, "net-1", "r8", 100, descending=True)


def test_network_descending_plan_validation():
    desc_next = BASE + "/PractitionerRole?_count=100&_offset=2&_sort=-_id&network=Organization%2Fnet-1"
    valid_plan_by_field = {
        "version": 1,
        "page_count": 100,
        "global_pre": 10,
        "global_post": 10,
        "partitions": [
            {
                "n": "net-1",
                "e": 10,
                "s": "a",
                "o": 2,
                "p": 1,
                "r": 2,
                "l": "r2",
                "u": BASE + "/PractitionerRole?_count=100&_offset=2&_sort=_id&network=Organization%2Fnet-1",
                "x": 0,
                "d": {
                    "s": "a",
                    "o": 2,
                    "p": 1,
                    "r": 2,
                    "l": "r8",
                    "u": desc_next,
                },
                "m": False,
            }
        ],
    }
    assert anthem.validate_network_partition_plan(valid_plan_by_field, 100)["version"] == 1
    crossed_plan_by_field = copy.deepcopy(valid_plan_by_field)
    crossed_plan_by_field["partitions"][0]["d"]["l"] = "r2"
    with pytest.raises(ValueError, match="anthem_network_partition_checkpoint_invalid"):
        anthem.validate_network_partition_plan(crossed_plan_by_field, 100)
    bad_cursor_plan_by_field = copy.deepcopy(valid_plan_by_field)
    bad_cursor_plan_by_field["partitions"][0]["d"]["u"] = desc_next.replace("-_id", "_id")
    with pytest.raises(ValueError, match="anthem_network_partition_checkpoint_invalid"):
        anthem.validate_network_partition_plan(bad_cursor_plan_by_field, 100)
    active_met_plan_by_field = copy.deepcopy(valid_plan_by_field)
    active_met_plan_by_field["partitions"][0]["m"] = True
    with pytest.raises(ValueError, match="anthem_network_partition_checkpoint_invalid"):
        anthem.validate_network_partition_plan(active_met_plan_by_field, 100)
    non_str_state_plan_by_field = copy.deepcopy(valid_plan_by_field)
    non_str_state_plan_by_field["partitions"][0]["d"]["s"] = ["a"]
    with pytest.raises(ValueError, match="anthem_network_partition_checkpoint_invalid"):
        anthem.validate_network_partition_plan(non_str_state_plan_by_field, 100)


@pytest.mark.asyncio
@pytest.mark.parametrize("large_count", [1, 2, 4, 5, 6, 8, 9])
async def test_bidirectional_network_partition_exact_coverage(monkeypatch, large_count):
    """Bidirectional large-network scanning produces exact zero-gap, zero-duplicate coverage."""
    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 4)
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 4)
    large_ids = [f"r-big-{i:04d}" for i in range(large_count)]
    small_ids = ["r-sm-0001", "r-sm-0002"]
    server = _make_mock_anthem_server({"net-big": large_ids, "net-small": small_ids})
    requested_urls: list[str] = []

    async def recording_fetch(source_record, url: str, **kwargs):
        await asyncio.sleep(0)
        requested_urls.append(url)
        return server(source_record, url, **kwargs)

    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", recording_fetch
    )
    outcome = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-bidir")
    expected_ids = sorted(large_ids + small_ids)
    assert outcome.complete and not outcome.next_url_remaining and outcome.error is None
    assert outcome.rows_fetched == len(expected_ids)
    assert len(written_ids) == len(expected_ids)
    assert sorted(written_ids) == expected_ids
    assert saved_checkpoints[-1]["next_url"] is None
    if large_count >= 4:
        assert any("_sort=_id" in url and "net-big" in url for url in requested_urls)
        assert any("_sort=-_id" in url and "net-big" in url for url in requested_urls)
        final_plan = saved_checkpoints[-1]["completeness"][anthem.NETWORK_PARTITION_PLAN_KEY]
        big_part = next(part for part in final_plan["partitions"] if part["n"] == "net-big")
        assert big_part["s"] == "c" and big_part["m"] is True and big_part["d"]["s"] == "c"


@pytest.mark.asyncio
async def test_bidirectional_network_partition_upgrades_legacy_v1_checkpoint_without_refetch(monkeypatch):
    """Existing persisted v1 ascending-only checkpoints upgrade cleanly into bidirectional mode."""
    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 4)
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 4)
    all_ids = [f"r-b{i:02d}" for i in range(1, 10)]
    server = _make_mock_anthem_server({"net-big": all_ids})
    requested_urls: list[str] = []

    async def recording_fetch(source_record, url: str, **kwargs):
        await asyncio.sleep(0)
        requested_urls.append(url)
        return server(source_record, url, **kwargs)

    legacy_checkpoint_by_field = {
        "next_url": anthem.start_url("PractitionerRole", 2),
        "pages_processed": 1,
        "rows_processed": 2,
        "completeness": {
            anthem.NETWORK_PARTITION_PLAN_KEY: {
                "version": 1,
                "page_count": 2,
                "global_pre": 9,
                "global_post": 9,
                "network_count": 1,
                "partitions": [
                    {
                        "n": "net-big",
                        "e": 9,
                        "s": "a",
                        "o": 2,
                        "p": 1,
                        "r": 2,
                        "l": "r-b02",
                        "u": BASE + "/PractitionerRole?_count=2&_offset=2&_sort=_id&network=Organization%2Fnet-big",
                        "x": 0,
                    }
                ],
            }
        },
    }
    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", recording_fetch
    )
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_resumed_state(legacy_checkpoint_by_field)),
    )
    outcome = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-upgrade")
    assert outcome.complete and outcome.error is None
    assert outcome.rows_fetched == 9
    assert sorted(written_ids) == all_ids[2:]
    assert not any(
        "/PractitionerRole?" in url
        and "_sort=_id" in url
        and dict(parse_qsl(urlsplit(url).query, keep_blank_values=True)).get("_offset", "0") == "0"
        for url in requested_urls
    )
    assert any("_sort=-_id" in url and "net-big" in url for url in requested_urls)
    assert saved_checkpoints[-1]["next_url"] is None


@pytest.mark.asyncio
async def test_bidirectional_network_partition_resumes_after_transient_error(monkeypatch):
    """Bidirectional networks checkpoint cleanly on 503 and resume with exact zero-duplicate coverage."""
    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 4)
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", ())
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 4)
    big_ids = [f"r-d{i:02d}" for i in range(1, 13)]
    small_ids = ["r-s01", "r-s02"]
    server = _make_mock_anthem_server({"net-big": big_ids, "net-small": small_ids})
    fault_state_by_name = {"err_503": False}

    async def flaky_fetch(source_record, url: str, **kwargs):
        await asyncio.sleep(0)
        if "net-big" in url and "_sort=-_id" in url and "_offset=2" in url and not fault_state_by_name["err_503"]:
            fault_state_by_name["err_503"] = True
            return 503, None, None, 1
        return server(source_record, url, **kwargs)

    write_batch, written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", flaky_fetch
    )
    first = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-bidir-1")
    assert not first.complete and first.error == "http_503"
    last_saved = saved_checkpoints[-1]
    assert last_saved["next_url"] is not None

    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_resumed_state(last_saved)),
    )
    second = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-bidir-2")
    assert second.complete and second.error is None
    assert second.rows_fetched == len(big_ids) + len(small_ids)
    assert len(written_ids) == len(big_ids) + len(small_ids)
    assert sorted(written_ids) == sorted(big_ids + small_ids)
    final_plan = saved_checkpoints[-1]["completeness"][anthem.NETWORK_PARTITION_PLAN_KEY]
    big_part = next(part for part in final_plan["partitions"] if part["n"] == "net-big")
    assert big_part["s"] == "c" and big_part["m"] is True and big_part["d"]["s"] == "c"


@pytest.mark.asyncio
@pytest.mark.parametrize("commit_mode", ["desc_committed", "asc_only_committed"])
async def test_bidirectional_network_partition_fails_closed_on_drift_after_commit(monkeypatch, commit_mode):
    """Bidirectional drift after either arm commits rows fails closed instead of abandoning writes."""
    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 4)
    monkeypatch.setattr(
        anthem,
        "DEFAULT_NETWORK_PARTITION_CONCURRENCY",
        1 if commit_mode == "asc_only_committed" else 4,
    )
    big_ids = [f"r-d{i:02d}" for i in range(1, 13)]
    server = _make_mock_anthem_server({"net-big": big_ids})

    async def drifted_fetch(source_record, url: str, **kwargs):
        await asyncio.sleep(0)
        if "net-big" in url and "_sort=_id" in url and "_offset=4" in url:
            return (
                200,
                {"resourceType": "Bundle", "type": "searchset", "entry": [_role_entry("r-d01", "net-big")]},
                None,
                1,
            )
        return server(source_record, url, **kwargs)

    write_batch, _written_ids, saved_checkpoints = _install_checkpoint_harness(
        monkeypatch, "PractitionerRole", drifted_fetch
    )
    outcome = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-bidir-drift")
    assert not outcome.complete and outcome.error == "anthem_sorted_id_page_invalid"
    last_plan = saved_checkpoints[-1]["completeness"][anthem.NETWORK_PARTITION_PLAN_KEY]
    big_part = next(part for part in last_plan["partitions"] if part["n"] == "net-big")
    assert big_part["s"] == "a" and big_part["x"] == 0 and big_part["r"] > 0
    if commit_mode == "desc_committed":
        assert big_part["d"]["r"] > 0
    else:
        assert big_part["d"]["r"] == 0


@pytest.mark.asyncio
async def test_anthem_request_slots_slow_starts_and_handles_mid_run_waf_403():
    """Slow-start caps initial burst, and HTTP 403 throttles only after proven 200 progress."""
    slots = fhir_response._AnthemRequestSlots(capacity=32)
    assert slots.limit == 16 and not slots.has_seen_success

    async def send_403():
        return (403, None, None, 5)

    async def send_200():
        return (200, {"resourceType": "Bundle"}, None, 5)

    await slots.send(importer, send_403, {})
    assert slots.limit == 16

    await slots.send(importer, send_200, {})
    assert slots.has_seen_success
    await slots.send(importer, send_403, {})
    assert slots.limit == 8


@pytest.mark.asyncio
async def test_anthem_waf_403_recovery_and_cold_denial(monkeypatch):
    """Mid-run WAF 403 backs off and recovers cleanly, while initial 403 fails closed immediately."""
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 2)
    all_ids = [f"loc-{i:02d}" for i in range(1, 7)]
    server = _make_location_server(all_ids)
    fault_counts_by_name = {"waf_403": 0}

    async def flaky_waf_fetch(source_record, url: str, **kwargs):
        await asyncio.sleep(0)
        if "_offset=2" in url and fault_counts_by_name["waf_403"] < 2:
            fault_counts_by_name["waf_403"] += 1
            return 403, None, None, 1
        return await server(source_record, url, **kwargs)

    write_batch, written_ids, _saved = _install_checkpoint_harness(monkeypatch, "Location", flaky_waf_fetch)
    recovered = await _run_full_fetch("Location", write_batch, run_id="run-waf-recover")
    assert recovered.complete and recovered.error is None
    assert fault_counts_by_name["waf_403"] == 2 and sorted(written_ids) == all_ids

    cold_counts_by_name = {"calls": 0}

    async def always_403(_source_record, _url: str, **_kwargs):
        cold_counts_by_name["calls"] += 1
        return 403, None, None, 1

    write_cold, _cold_ids, _cold_saved = _install_checkpoint_harness(monkeypatch, "Location", always_403)
    denied = await _run_full_fetch("Location", write_cold, run_id="run-cold-403")
    assert not denied.complete and denied.error == "http_403" and cold_counts_by_name["calls"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("resource_type", ["Location", "PractitionerRole"])
async def test_anthem_first_page_403_fails_closed_after_counts(monkeypatch, resource_type):
    """Preflight count successes must not classify a first data-page HTTP 403 as transient."""
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 1)
    location_server = _make_location_server(["loc-1", "loc-2"])
    role_server = _make_mock_anthem_server({"net-a": ["r-1", "r-2"]})
    data_counts_by_name = {"calls": 0}

    async def preflight_ok_data_403(source_record, url: str, **kwargs):
        if "_summary=count" in url or "/Organization?" in url:
            if resource_type == "Location":
                return await location_server(source_record, url, **kwargs)
            return role_server(source_record, url, **kwargs)
        data_counts_by_name["calls"] += 1
        return 403, None, None, 1

    write_batch, _written_ids, _saved = _install_checkpoint_harness(monkeypatch, resource_type, preflight_ok_data_403)
    outcome = await _run_full_fetch(resource_type, write_batch, run_id=f"run-first-page-403-{resource_type}")
    assert not outcome.complete and outcome.error == "http_403"
    # Location starts both asc and desc arms concurrently; neither arm retries on cold 403.
    max_initial_calls = 2 if resource_type == "Location" else 1
    assert 1 <= data_counts_by_name["calls"] <= max_initial_calls


@pytest.mark.asyncio
async def test_anthem_shared_cooldown_gate_serializes_single_probe_recovery(monkeypatch):
    """Concurrent workers pause behind one recovery probe until Anthem returns 200."""
    assert anthem_partition._cooldown_delay_seconds(importer, None, 0, is_waf_block=True) == 60.0
    monkeypatch.setattr(anthem_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.01, 0.01, 0.01))
    monkeypatch.setattr(anthem_partition, "_WAF_BLOCK_MIN_COOLDOWN_SECONDS", 0.01)
    monkeypatch.setattr(anthem, "DEFAULT_NETWORK_PARTITION_CONCURRENCY", 4)
    roles_by_network = {f"net-{i}": [f"r-{i}-1", f"r-{i}-2", f"r-{i}-3", f"r-{i}-4"] for i in range(4)}
    server = _make_mock_anthem_server(roles_by_network)
    state_by_name = {"throttled": False, "recovery_probes": 0, "in_flight_during_recovery": 0}

    async def gated_fetch(source_record, url: str, **kwargs):
        if "_summary=count" in url or "/Organization?" in url:
            return server(source_record, url, **kwargs)
        if "_offset=2" in url and not state_by_name["throttled"]:
            state_by_name["throttled"] = True
            return 503, None, None, 1
        if state_by_name["throttled"] and state_by_name["recovery_probes"] < 2:
            state_by_name["in_flight_during_recovery"] += 1
            assert state_by_name["in_flight_during_recovery"] == 1
            await asyncio.sleep(0.01)
            state_by_name["in_flight_during_recovery"] -= 1
            state_by_name["recovery_probes"] += 1
            if state_by_name["recovery_probes"] == 1:
                return 403, None, None, 1
        return server(source_record, url, **kwargs)

    write_batch, written_ids, _saved = _install_checkpoint_harness(monkeypatch, "PractitionerRole", gated_fetch)
    outcome = await _run_full_fetch("PractitionerRole", write_batch, run_id="run-single-probe")
    assert outcome.complete and outcome.error is None
    assert state_by_name["recovery_probes"] == 2
    assert len(written_ids) == 16


@pytest.mark.asyncio
async def test_anthem_probe_success_preserves_intervening_throttle(monkeypatch):
    """A 200 recovery probe must not clear a newer throttle recorded while it was in flight."""
    gate = anthem_partition._SharedCooldownGate(has_prior_success=True)
    gate.record_throttle(0.0)
    assert gate.is_recovering and gate.throttle_generation == 1

    async def probe_with_intervening_throttle(_source_record, _url: str, **_kwargs):
        gate.record_throttle(60.0)
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 1

    monkeypatch.setattr(importer, "_fetch_source_json", probe_with_intervening_throttle)
    request = anthem_partition.AnthemPartitionRequest(
        source_record=_source(),
        resource_type="Location",
        model=object(),
        checkpoint_context=None,
        checkpoint_start_url=f"{BASE}/Location",
        resume_state=None,
        page_count=2,
        timeout=60,
        deadline_at=None,
        run_id="run-intervening-throttle",
        row_batch_handler=None,
        cooldown_gate=gate,
    )
    outcome = await anthem_partition._fetch_anthem_page(importer, request, f"{BASE}/Location?_count=2&_sort=_id")
    assert outcome.status_code == 200 and outcome.error is None
    assert gate.is_recovering and gate.cooldown_until > importer.time.monotonic() and gate.throttle_generation == 2

    gate.cooldown_until = 0.0

    async def clean_probe(_source_record, _url: str, **_kwargs):
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 1

    monkeypatch.setattr(importer, "_fetch_source_json", clean_probe)
    reopened = await anthem_partition._fetch_anthem_page(importer, request, f"{BASE}/Location?_count=2&_sort=_id")
    assert reopened.status_code == 200 and not gate.is_recovering and gate.cooldown_until == 0.0


@pytest.mark.asyncio
async def test_anthem_queued_slot_waiter_defers_during_shared_cooldown(monkeypatch):
    """Workers queued on _AnthemRequestSlots must defer instead of sending into a shared cooldown."""
    gate = anthem_partition._SharedCooldownGate(has_prior_success=True)
    slots = fhir_response._AnthemRequestSlots(capacity=1)
    source_by_field = {**_source(), "_provider_directory_request_pacing_state": {"request_slots": slots}}
    holder_entered = asyncio.Event()
    release_holder = asyncio.Event()
    send_counts_by_name = {"queued": 0, "probe": 0}
    monkeypatch.setattr(importer, "_pace_source_request", AsyncMock())
    monkeypatch.setattr(
        fhir_response,
        "_source_response_slots",
        lambda _dir, _src, _url: (
            source_by_field["_provider_directory_request_pacing_state"],
            slots,
            fhir_response.nullcontext(),
        ),
    )

    async def hold_slot():
        async with slots:
            holder_entered.set()
            await release_holder.wait()

    async def queued_send():
        send_counts_by_name["queued"] += 1
        return 200, {"resourceType": "Bundle"}, None, 1

    async def probe_send():
        send_counts_by_name["probe"] += 1
        return 200, {"resourceType": "Bundle"}, None, 1

    holder_task = asyncio.create_task(hold_slot())
    await holder_entered.wait()
    guard_token = fhir_response.ANTHEM_COOLDOWN_GUARD.set(gate.is_cooldown_active)
    try:
        waiter_task = asyncio.create_task(
            fhir_response._fetch_admitted_source_response(
                importer, source_by_field, f"{BASE}/PractitionerRole", send=queued_send
            )
        )
        await asyncio.sleep(0)
        gate.record_throttle(60.0)
        release_holder.set()
        deferred = await waiter_task
    finally:
        fhir_response.ANTHEM_COOLDOWN_GUARD.reset(guard_token)
        await holder_task

    assert deferred == (None, None, fhir_response.ANTHEM_COOLDOWN_DEFERRED_ERROR, 0)
    assert send_counts_by_name["queued"] == 0

    probe_result = await fhir_response._fetch_admitted_source_response(
        importer, source_by_field, f"{BASE}/PractitionerRole", send=probe_send
    )
    assert probe_result[0] == 200 and send_counts_by_name["probe"] == 1


@pytest.mark.asyncio
async def test_anthem_bidirectional_group_commit_coalesces_distinct_networks(monkeypatch):
    """Coalesce ready bidirectional pages from distinct networks into one atomic commit without duplicates."""
    roles_by_network = {
        "net-a": [f"a-{idx:02d}" for idx in range(6)],
        "net-b": [f"b-{idx:02d}" for idx in range(6)],
        "net-c": [f"c-{idx:02d}" for idx in range(6)],
    }
    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 4)
    monkeypatch.setattr(anthem, "network_partition_concurrency", lambda: 6)
    mock_server = _make_mock_anthem_server(roles_by_network)

    async def fetch_server(source_record, url: str, **kwargs):
        return mock_server(source_record, url, **kwargs)

    batch_sizes: list[int] = []
    written_ids: list[str] = []
    saved_checkpoints: list[dict] = []

    async def slow_first_write(_model, batch_rows):
        if not batch_sizes:
            await asyncio.sleep(0.05)
        batch_sizes.append(len(batch_rows))
        written_ids.extend(entity["resource_id"] for entity in batch_rows)
        return len(batch_rows)

    async def save_checkpoint(_ctx, _rtype, **kwargs):
        saved_checkpoints.append(copy.deepcopy(kwargs))

    monkeypatch.setitem(importer.PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE, BASE, 2)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_server)
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_fresh_state("PractitionerRole", 2)),
    )
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", save_checkpoint)
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())

    outcome = await importer._fetch_resource_rows(
        _source(),
        "PractitionerRole",
        per_resource_limit=0,
        page_limit=0,
        page_count=2,
        timeout=5,
        run_id="run-coalesce",
        row_batch_handler=slow_first_write,
        row_batch_size=6,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(),
    )
    assert outcome.complete and outcome.error is None
    expected_ids = sorted(rid for ids in roles_by_network.values() for rid in ids)
    assert sorted(written_ids) == expected_ids
    assert len(written_ids) == len(expected_ids)
    assert any(size > 2 for size in batch_sizes)
    assert len(batch_sizes) < outcome.pages_fetched


def _bidirectional_runner_for_test(monkeypatch, partitions, write_handler, *, run_id: str):
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", AsyncMock())
    request = anthem_partition.AnthemPartitionRequest(
        source_record=_source(),
        resource_type="PractitionerRole",
        model=importer.ProviderDirectoryPractitionerRole,
        checkpoint_context=_checkpoint_context(),
        checkpoint_start_url=f"{BASE}/PractitionerRole",
        resume_state=None,
        page_count=2,
        timeout=5,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=write_handler,
        row_batch_size=6,
    )
    runner = anthem_partition.NetworkPartitionRunner(importer, request)
    runner.plan_by_field = {"version": 1, "page_count": 2, "partitions": partitions}
    return runner


@pytest.mark.asyncio
async def test_anthem_bidirectional_group_commit_rolls_back_plan_on_write_failure(monkeypatch):
    """Restore mutated partition state and notify all coalesced waiters when a write fails."""
    part_a_by_field = {
        "n": "net-a",
        "e": 10,
        "o": 0,
        "p": 0,
        "r": 0,
        "l": None,
        "u": None,
        "s": "a",
        "x": 0,
        "m": False,
        "d": {"s": "a", "o": 0, "p": 0, "r": 0, "l": None, "u": None},
    }
    part_b_by_field = copy.deepcopy(part_a_by_field)
    part_b_by_field["n"] = "net-b"
    original_a_by_field = copy.deepcopy(part_a_by_field)
    original_b_by_field = copy.deepcopy(part_b_by_field)

    async def failing_write(_model, _rows):
        raise RuntimeError("boom_write_failed")

    runner = _bidirectional_runner_for_test(
        monkeypatch, [part_a_by_field, part_b_by_field], failing_write, run_id="run-fail"
    )
    cursor_a = anthem_partition.PartitionCursorBuffer.from_partition(part_a_by_field, 2)
    cursor_b = anthem_partition.PartitionCursorBuffer.from_partition(part_b_by_field, 2)
    page_a_entries = [_role_entry("a-1", "net-a")]
    page_b_entries = [_role_entry("b-1", "net-b")]
    parsed_a_rows = [{"resource_id": "a-1"}]
    parsed_b_rows = [{"resource_id": "b-1"}]

    commit_outcomes = await asyncio.gather(
        runner._commit_bidirectional_page(cursor_a, page_a_entries, parsed_a_rows, "next-a"),
        runner._commit_bidirectional_page(cursor_b, page_b_entries, parsed_b_rows, "next-b"),
        return_exceptions=True,
    )
    assert all(isinstance(outcome, RuntimeError) and str(outcome) == "boom_write_failed" for outcome in commit_outcomes)
    assert part_a_by_field == original_a_by_field and part_b_by_field == original_b_by_field


@pytest.mark.asyncio
async def test_anthem_bidirectional_group_commit_drains_deferred_same_network(monkeypatch):
    """Drain deferred same-network pages after a crossing flush so waiters never stall."""
    part_by_field = {
        "n": "net-a",
        "e": 3,
        "o": 1,
        "p": 1,
        "r": 1,
        "l": "r-1",
        "u": "next-asc",
        "s": "a",
        "x": 0,
        "m": False,
        "d": {"s": "a", "o": 1, "p": 1, "r": 1, "l": "r-3", "u": "next-desc"},
    }
    written_batches: list[list[str]] = []

    async def record_write(_model, batch_rows):
        written_batches.append([row["resource_id"] for row in batch_rows])
        return len(batch_rows)

    runner = _bidirectional_runner_for_test(monkeypatch, [part_by_field], record_write, run_id="run-same-network-drain")
    asc_cursor = anthem_partition.PartitionCursorBuffer.from_partition(part_by_field, 2, is_descending=False)
    desc_cursor = anthem_partition.PartitionCursorBuffer.from_partition(part_by_field, 2, is_descending=True)
    loop = asyncio.get_running_loop()
    asc_pending = anthem_partition._PendingBidirectionalPage(
        asc_cursor,
        [_role_entry("r-2", "net-a"), _role_entry("r-3", "net-a")],
        [{"resource_id": "r-2"}, {"resource_id": "r-3"}],
        "next-asc-2",
        loop.create_future(),
    )
    desc_pending = anthem_partition._PendingBidirectionalPage(
        desc_cursor,
        [_role_entry("r-2", "net-a"), _role_entry("r-1", "net-a")],
        [{"resource_id": "r-2"}, {"resource_id": "r-1"}],
        "next-desc-2",
        loop.create_future(),
    )
    runner.pending_bidirectional_pages.extend((asc_pending, desc_pending))

    async with runner.checkpoint_lock:
        await runner._flush_pending_bidirectional_locked()

    assert not runner.pending_bidirectional_pages
    assert asc_pending.outcome_future.done() and asc_pending.outcome_future.result() == ("done", None)
    assert desc_pending.outcome_future.done() and desc_pending.outcome_future.result() == ("done", None)
    assert part_by_field["s"] == "c" and part_by_field["m"] is True and written_batches == [["r-2"]]


def test_halved_page_count_url():
    """Halve `_count` on validated Anthem URLs while preserving offset, sort, and network scope."""
    network_url = f"{BASE}/PractitionerRole?_count=1000&_offset=1000&_sort=_id&network=Organization%2Fnet-a"
    halved_url = anthem.halved_page_count_url(
        network_url,
        "PractitionerRole",
        1000,
        expected_sort="_id",
        required_extra={"network": "Organization/net-a"},
    )
    assert halved_url == (f"{BASE}/PractitionerRole?_count=500&_offset=1000&_sort=_id&network=Organization%2Fnet-a")
    min_url = f"{BASE}/PractitionerRole?_count=1&_offset=1000&_sort=-_id&network=Organization%2Fnet-a"
    assert (
        anthem.halved_page_count_url(
            min_url,
            "PractitionerRole",
            1000,
            expected_sort="-_id",
            required_extra={"network": "Organization/net-a"},
        )
        is None
    )
    with pytest.raises(ValueError, match="untrusted_anthem_pagination_link"):
        anthem.halved_page_count_url(
            "https://evil.example/PractitionerRole?_count=1000&_sort=_id&network=Organization%2Fnet-a",
            "PractitionerRole",
            1000,
            expected_sort="_id",
            required_extra={"network": "Organization/net-a"},
        )


def test_oversized_response_errors_not_transient():
    """Never classify deterministic wire or decoded body limits as transient throttles."""
    request = anthem_partition.AnthemPartitionRequest(
        source_record=_source(),
        resource_type="PractitionerRole",
        model=object(),
        checkpoint_context=None,
        checkpoint_start_url=f"{BASE}/PractitionerRole",
        resume_state=None,
        page_count=1000,
        timeout=60,
        deadline_at=None,
        run_id="run-oversized-check",
        row_batch_handler=None,
    )
    for oversized_error in (
        "provider_directory_response_decoded_limit_exceeded",
        "provider_directory_response_wire_limit_exceeded",
    ):
        assert not importer._is_transient_source_fetch_failure(None, oversized_error)
        should_retry, delay = anthem_partition._classify_retryable_failure(
            importer,
            request,
            0,
            (None, None, oversized_error, 50, False),
            is_data_page=True,
        )
        assert not should_retry and delay == 0.0


@pytest.mark.asyncio
async def test_anthem_partition_halves_oversized_page(monkeypatch):
    """Halve `_count` locally on decoded-limit hits without triggering the shared cooldown gate."""
    roles_by_network = {"net-a": [f"a-{idx:02d}" for idx in range(6)]}
    mock_server = _make_mock_anthem_server(roles_by_network)
    seen_urls: list[str] = []

    async def fetch_with_size_cap(source_record, url: str, **kwargs):
        seen_urls.append(url)
        if "_count=4" in url and "PractitionerRole" in url and "_summary=count" not in url:
            return None, None, "provider_directory_response_decoded_limit_exceeded", 15
        return mock_server(source_record, url, **kwargs)

    written_ids: list[str] = []

    async def record_write(_model, batch_rows):
        written_ids.extend(entity["resource_id"] for entity in batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(anthem, "BIDIRECTIONAL_NETWORK_MIN_EXPECTED_ROWS", 100)
    monkeypatch.setattr(anthem, "network_partition_concurrency", lambda: 2)
    monkeypatch.setitem(importer.PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE, BASE, 4)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_with_size_cap)
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_fresh_state("PractitionerRole", 4)),
    )
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", AsyncMock())
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())

    outcome = await importer._fetch_resource_rows(
        _source(),
        "PractitionerRole",
        per_resource_limit=0,
        page_limit=0,
        page_count=4,
        timeout=5,
        run_id="run-halve-partition",
        row_batch_handler=record_write,
        row_batch_size=4,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(),
    )
    assert outcome is not None and outcome.complete and outcome.error is None
    assert sorted(written_ids) == roles_by_network["net-a"]
    assert any("_count=4" in url for url in seen_urls)
    assert any("_count=2" in url for url in seen_urls)


@pytest.mark.asyncio
async def test_anthem_oversized_fallback_stops_at_one(monkeypatch):
    """Propagate decoded-limit failure cleanly once `_count` cannot shrink below 1."""
    gate = anthem_partition._SharedCooldownGate(has_prior_success=True)
    requested_urls: list[str] = []

    async def always_oversized(_source_record, url: str, **_kwargs):
        requested_urls.append(url)
        return None, None, "provider_directory_response_decoded_limit_exceeded", 10

    monkeypatch.setattr(importer, "_fetch_source_json", always_oversized)
    request = anthem_partition.AnthemPartitionRequest(
        source_record=_source(),
        resource_type="PractitionerRole",
        model=object(),
        checkpoint_context=None,
        checkpoint_start_url=f"{BASE}/PractitionerRole",
        resume_state=None,
        page_count=4,
        timeout=60,
        deadline_at=None,
        run_id="run-oversized-min",
        row_batch_handler=None,
        cooldown_gate=gate,
    )
    fallback_scope = anthem_partition._OversizedPageScope(
        resource_type="PractitionerRole",
        page_count_cap=4,
        expected_sort="_id",
        required_extra={"network": "Organization/net-a"},
    )
    start_url = f"{BASE}/PractitionerRole?_count=4&_offset=100&_sort=_id&network=Organization%2Fnet-a"
    final_url, outcome = await anthem_partition._fetch_anthem_page_with_fallback(
        importer,
        request,
        start_url,
        fallback_scope,
        seen_urls={start_url},
    )
    assert outcome.error == "provider_directory_response_decoded_limit_exceeded"
    assert "_count=1&" in final_url
    assert [url for url in requested_urls if "_count=" in url] == [
        f"{BASE}/PractitionerRole?_count=4&_offset=100&_sort=_id&network=Organization%2Fnet-a",
        f"{BASE}/PractitionerRole?_count=2&_offset=100&_sort=_id&network=Organization%2Fnet-a",
        f"{BASE}/PractitionerRole?_count=1&_offset=100&_sort=_id&network=Organization%2Fnet-a",
    ]
    assert not gate.is_recovering and gate.throttle_generation == 0


@pytest.mark.asyncio
async def test_anthem_location_halves_oversized_page(monkeypatch):
    """Halve `_count` cleanly on bidirectional Location scans when a page trips wire limits."""
    location_ids = [f"loc-{idx:02d}" for idx in range(6)]
    mock_server = _make_location_server(location_ids)
    requested_urls: list[str] = []

    async def fetch_locations(source_record, url: str, **kwargs):
        requested_urls.append(url)
        if "_count=4" in url and "Location" in url and "_summary=count" not in url:
            return None, None, "provider_directory_response_wire_limit_exceeded", 12
        return await mock_server(source_record, url, **kwargs)

    written_ids: list[str] = []

    async def record_write(_model, batch_rows):
        written_ids.extend(entity["resource_id"] for entity in batch_rows)
        return len(batch_rows)

    monkeypatch.setitem(importer.PREFERRED_FULL_REFRESH_PAGE_COUNT_BY_BASE, BASE, 4)
    monkeypatch.setattr(importer, "_fetch_source_json", fetch_locations)
    monkeypatch.setattr(
        importer,
        "_load_or_initialize_pagination_checkpoint",
        AsyncMock(return_value=_fresh_state("Location", 4)),
    )
    monkeypatch.setattr(importer, "_save_pagination_checkpoint", AsyncMock())
    monkeypatch.setattr(importer, "source_checkpoint_transaction", lambda *_args, **_kwargs: nullcontext())

    outcome = await importer._fetch_resource_rows(
        _source(),
        "Location",
        per_resource_limit=0,
        page_limit=0,
        page_count=4,
        timeout=5,
        run_id="run-halve-location",
        row_batch_handler=record_write,
        row_batch_size=4,
        retain_rows=False,
        pagination_checkpoint=_checkpoint_context(),
    )
    assert outcome is not None and outcome.complete and outcome.error is None
    assert sorted(written_ids) == location_ids
    assert any("_count=2" in url for url in requested_urls)
