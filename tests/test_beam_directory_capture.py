# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end synthetic capture tests for the Beam Benefits importer."""

from __future__ import annotations

import hashlib
import json
import ssl
from urllib.parse import parse_qs, urlsplit

import pytest

from process.beam_directory_capture import BeamCaptureOptions, capture_beam_directory
from process.beam_directory_contract import MAX_ACCESS_POINTS, BeamDirectoryError
from process.beam_directory_http import BeamHTTP
from process.beam_directory_planner import ZctaPoint
from process.ext.source_http_proxy import SourceProxySelection


class _StubBeamHTTP:
    """In-memory synthetic Beam server implementing distance sorting and cap modes."""

    def __init__(self, handler, counts_map):
        self._handler = handler
        self._counts_map = counts_map

    async def wait(self, _seconds):
        return None

    async def get_json(self, url):
        self._counts_map["origin"] += 1
        parsed = urlsplit(url)
        query_by_name = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        status, payload = self._handler(query_by_name)
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        provenance_map = {
            "request_key": hashlib.sha256(json.dumps(["GET", url], separators=(",", ":")).encode()).hexdigest(),
            "url": url,
            "http_status": status,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "byte_count": len(raw),
            "observed_at": "2026-11-29T00:00:00+00:00",
        }
        return payload, raw, provenance_map


def _practice(pid, distance, zip_code, npi, net_id, net_name, *, accepting=True):
    return {
        "id": pid,
        "type": "practice",
        "attributes": {
            "practice_name": f"Clinic {pid}",
            "distance_away": distance,
            "handicap_accessible": True,
            "address": {
                "line_1": "10 Oak Ave",
                "city": "Testville",
                "state": "RI",
                "zip": zip_code,
                "phone": "4015550199",
                "lat": "41.80",
                "lng": "-71.40",
            },
            "access_points": [
                {
                    "data": {
                        "id": f"ap-{pid}-{net_id}",
                        "type": "access_point",
                        "attributes": {
                            "individual_npi": npi,
                            "first_name": "Sam",
                            "last_name": "Provider",
                            "gender": "M",
                            "accepting_new_patients": accepting,
                            "specialities": ["General Practitioner"],
                            "languages": ["English"],
                            "network_id": net_id,
                            "network_name": net_name,
                            "network_source": "beam",
                        },
                    }
                }
            ],
        },
    }


def _make_cover_options(tmp_path, points, handler, counts_map, *, verification_count):
    return BeamCaptureOptions(
        artifact_root=tmp_path,
        points=points,
        session=object(),
        http_client_factory=lambda _sess, _bind, **_kw: _StubBeamHTTP(handler, counts_map),
        verification_count=verification_count,
    )


@pytest.mark.asyncio
async def test_capture_completes_and_retry_reuses_zero_origin_requests(tmp_path):
    """Prove initial capture, completed-shortcut retry, and SQLite replay reuse zero origin calls."""
    points = (
        ZctaPoint("02903", 41.82, -71.41, 0.4),
        ZctaPoint("02904", 41.85, -71.42, 0.4),
        ZctaPoint("02905", 41.79, -71.40, 0.4),
    )
    all_practices = [
        _practice("a" * 64, 0.0, "02903", "1000000004", 8, "DenteMax"),
        _practice("b" * 64, 2.0, "02904", "1000000012", 9, "DBP"),
    ]

    def handler(query_by_name):
        if int(query_by_name["radius"]) >= 50:
            return 200, {"meta": {"total_practices": 2}, "data": all_practices}
        zip_code = query_by_name["physical_address_zip"]
        matching_practices = [entry for entry in all_practices if entry["attributes"]["address"]["zip"] == zip_code]
        return 200, {"meta": {"total_practices": len(matching_practices)}, "data": matching_practices}

    counts_map = {"origin": 0}
    options = _make_cover_options(tmp_path, points, handler, counts_map, verification_count=2)
    capture = await capture_beam_directory(root_run_id="run_root_beam_1", options=options)
    assert counts_map["origin"] == 3
    assert capture.proof["off_plan_verification"]["unseen_access_points"] == 0
    assert len(list(capture.iter_resources())) == 8

    resumed = await capture_beam_directory(root_run_id="run_root_beam_1", require_retained=True, options=options)
    assert counts_map["origin"] == 3
    assert resumed.proof["capture_sha256"] == capture.proof["capture_sha256"]

    (capture.path / "complete.json").unlink()
    replayed = await capture_beam_directory(root_run_id="run_root_beam_1", require_retained=True, options=options)
    assert counts_map["origin"] == 3
    assert replayed.proof["origin_requests_final_attempt"] == 0
    assert replayed.proof["cached_requests_final_attempt"] == 3


@pytest.mark.asyncio
async def test_capture_r1_dmax_zero_split_and_off_plan_miss_detection(tmp_path):
    """Verify r=1 d_max=0 splitting completes and off-plan misses raise a hard error."""
    points = (ZctaPoint("10001", 40.75, -73.99, 0.3),)
    p_true = _practice("c" * 64, 0.0, "10001", "1000000004", 8, "DenteMax", accepting=True)
    p_false = _practice("d" * 64, 0.0, "10001", "1000000012", 9, "DBP", accepting=False)

    def split_handler(query_by_name):
        if "accepting_new_patients" not in query_by_name:
            return 200, {"meta": {"total_practices": 120}, "data": [p_true]}
        if query_by_name["accepting_new_patients"] == "true":
            return 200, {"meta": {"total_practices": 1}, "data": [p_true]}
        return 200, {"meta": {"total_practices": 1}, "data": [p_false]}

    counts_map = {"origin": 0}
    split_options = _make_cover_options(tmp_path, points, split_handler, counts_map, verification_count=0)
    capture = await capture_beam_directory(root_run_id="run_split_1", options=split_options)
    assert capture.proof["r1_split_zips"] == 1
    assert capture.proof["r1_split_queries"] == 2
    assert capture.resource_counts["Location"] == 2

    points_two = (ZctaPoint("02903", 41.82, -71.41, 0.4), ZctaPoint("02904", 41.85, -71.42, 0.4))

    def leaky_handler(query_by_name):
        if int(query_by_name["radius"]) >= 50:
            return 200, {"meta": {"total_practices": 1}, "data": [p_true]}
        return 200, {"meta": {"total_practices": 1}, "data": [p_false]}

    leaky_options = _make_cover_options(tmp_path, points_two, leaky_handler, {"origin": 0}, verification_count=1)
    with pytest.raises(BeamDirectoryError, match="beam_off_plan_completeness_failed"):
        await capture_beam_directory(root_run_id="run_leaky_1", options=leaky_options)
    assert MAX_ACCESS_POINTS == 750


@pytest.mark.asyncio
async def test_capture_rejects_incomplete_max_radius_without_complete_json(tmp_path):
    """Reject finalization with no complete.json when extent>MAX_RADIUS is unverified or capped."""
    giant_points = (
        ZctaPoint("99557", 61.5, -159.5, 99.35),
        ZctaPoint("99558", 61.6, -159.5, 2.0),
    )

    def unverified_handler(_query_by_name):
        return 200, {"meta": {"total_practices": 0}, "data": []}

    unverified_dir = tmp_path / "unverified"
    unverified_options = _make_cover_options(
        unverified_dir, giant_points, unverified_handler, {"origin": 0}, verification_count=0
    )
    with pytest.raises(BeamDirectoryError, match="beam_capture_coverage_incomplete"):
        await capture_beam_directory(root_run_id="run_giant_unverified", options=unverified_options)
    assert not list(unverified_dir.rglob("complete.json"))

    street_practice = _practice("e" * 64, 1.25, "99558", "1000000004", 8, "DenteMax")
    capped_giant_practices = [
        _practice(f"{idx:064x}", 10.0 + idx * 0.1, "99557", f"100000{idx:04d}", 8, "DenteMax") for idx in range(100)
    ]

    def capped_street_handler(query_by_name):
        if query_by_name["physical_address_zip"] == "99558":
            return 200, {"meta": {"total_practices": 1}, "data": [street_practice]}
        return 200, {"meta": {"total_practices": 150}, "data": capped_giant_practices}

    capped_dir = tmp_path / "capped_street"
    capped_options = _make_cover_options(
        capped_dir, giant_points, capped_street_handler, {"origin": 0}, verification_count=0
    )
    with pytest.raises(BeamDirectoryError, match="beam_capture_coverage_incomplete"):
        await capture_beam_directory(root_run_id="run_giant_capped_street", options=capped_options)
    assert not list(capped_dir.rglob("complete.json"))


@pytest.mark.asyncio
async def test_capture_certifies_max_radius_zcta_when_street_distance_uncapped(tmp_path):
    """Certify extent>MAX_RADIUS ZCTA as bounded when street-distance indexing is observed and r=MAX_RADIUS is uncapped."""
    giant_points = (
        ZctaPoint("99557", 61.5, -159.5, 99.35),
        ZctaPoint("99558", 61.6, -159.5, 2.0),
    )
    street_practice = _practice("e" * 64, 1.25, "99558", "1000000004", 8, "DenteMax")
    queried_pairs = []

    def street_distance_handler(query_by_name):
        queried_pairs.append((query_by_name["physical_address_zip"], int(query_by_name["radius"])))
        if query_by_name["physical_address_zip"] == "99558":
            return 200, {"meta": {"total_practices": 1}, "data": [street_practice]}
        return 200, {"meta": {"total_practices": 0}, "data": []}

    options = _make_cover_options(tmp_path, giant_points, street_distance_handler, {"origin": 0}, verification_count=0)
    capture = await capture_beam_directory(root_run_id="run_giant_street_uncapped", options=options)
    assert ("99557", 50) in queried_pairs
    assert ("99557", 1) not in queried_pairs
    assert capture.proof["max_radius_incomplete_zips_count"] == 0
    assert capture.proof["max_radius_bounded_zips_count"] == 1
    assert capture.proof["zip_centroid_fallback_zips_count"] == 0
    assert capture.proof["uncovered_queryable_zips_count"] == 0
    assert capture.proof["same_zip_nonzero_distance_count"] == 1


@pytest.mark.asyncio
async def test_capture_certifies_max_radius_zcta_via_verified_zip_centroid_fallback(tmp_path):
    """Allow direct r=1 fallback for extent>MAX_RADIUS ZCTAs only when zero-distance ZIP indexing is verified."""
    giant_points = (
        ZctaPoint("99557", 61.5, -159.5, 99.35),
        ZctaPoint("99558", 61.6, -159.5, 2.0),
    )
    centroid_practice = _practice("f" * 64, 0.0, "99558", "1000000004", 8, "DenteMax")
    queried_pairs = []

    def centroid_handler(query_by_name):
        queried_pairs.append((query_by_name["physical_address_zip"], int(query_by_name["radius"])))
        if query_by_name["physical_address_zip"] == "99558":
            return 200, {"meta": {"total_practices": 1}, "data": [centroid_practice]}
        return 200, {"meta": {"total_practices": 0}, "data": []}

    options = _make_cover_options(tmp_path, giant_points, centroid_handler, {"origin": 0}, verification_count=0)
    capture = await capture_beam_directory(root_run_id="run_giant_centroid", options=options)
    assert ("99557", 50) in queried_pairs
    assert ("99557", 1) in queried_pairs
    assert capture.proof["max_radius_incomplete_zips_count"] == 0
    assert capture.proof["uncovered_queryable_zips_count"] == 0
    assert capture.proof["zip_centroid_fallback_zips_count"] == 1
    assert capture.proof["same_zip_zero_distance_count"] == 1
    assert capture.proof["same_zip_nonzero_distance_count"] == 0


class _FakeMultiProxy:
    pool_revision = "test-pool-v1"

    def __init__(self):
        self._ssl = ssl.create_default_context()

    def select(self, _url, cursor_key, exclude_ids=frozenset()):
        pid = f"proxy-{abs(hash(cursor_key)) % 4 + 1}"
        return SourceProxySelection(pid, {"proxy": f"http://{pid}.example:3128", "ssl": self._ssl})

    def defer(self, _proxy_id, _boundary):
        return None

    def cooldown_snapshot(self):
        return {
            "version": 1,
            "pool_revision": self.pool_revision,
            "origin": "https://api.beambenefits.com",
            "cooldowns": [],
        }


class _FakeStreamContent:
    def __init__(self, raw):
        self._raw = raw

    async def iter_chunked(self, size):
        for offset in range(0, len(self._raw), size):
            yield self._raw[offset : offset + size]


class _FakeStreamResponse:
    def __init__(self, url, status, raw):
        self.url = url
        self.status = status
        self.headers = {"Content-Type": "application/json", "Content-Length": str(len(raw))}
        self.content = _FakeStreamContent(raw)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _DispatchSession:
    def __init__(self, handler, counts):
        self._handler = handler
        self._counts = counts

    def request(self, _method, url, **_kwargs):
        self._counts["origin"] += 1
        parsed = urlsplit(url)
        query_by_name = {key: vals[0] for key, vals in parse_qs(parsed.query).items()}
        status, payload = self._handler(query_by_name)
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        return _FakeStreamResponse(url, status, raw)


@pytest.mark.asyncio
async def test_concurrent_proxy_capture_covers_disjoint_regions_and_replays_zero_origin(tmp_path):
    """Pipelined spatially-independent proxy capture produces complete proof and zero-origin retry replay."""
    multi_region_points = (
        ZctaPoint("02903", 41.8240, -71.4128, 1.5),
        ZctaPoint("02904", 41.8550, -71.4300, 1.5),
        ZctaPoint("90001", 33.9731, -118.2479, 1.5),
        ZctaPoint("60601", 41.8853, -87.6219, 1.5),
    )
    practices_by_zip = {
        "02903": _practice("1" * 64, 0.0, "02903", "1000000101", 8, "DenteMax"),
        "02904": _practice("2" * 64, 0.0, "02904", "1000000102", 9, "DBP"),
        "90001": _practice("3" * 64, 0.0, "90001", "1000000103", 1, "Connection Dental"),
        "60601": _practice("4" * 64, 0.0, "60601", "1000000104", 10, "Careington"),
    }

    def handler(query_by_name):
        z = query_by_name["physical_address_zip"]
        if z in {"02903", "02904"}:
            return 200, {"meta": {"total_practices": 2}, "data": [practices_by_zip["02903"], practices_by_zip["02904"]]}
        return 200, {"meta": {"total_practices": 1}, "data": [practices_by_zip[z]]}

    async def no_sleep(_seconds):
        return None

    counts_by_kind = {"origin": 0}
    options = BeamCaptureOptions(
        artifact_root=tmp_path,
        points=multi_region_points,
        session=_DispatchSession(handler, counts_by_kind),
        http_client_factory=lambda sess, bind, **kw: BeamHTTP(sess, bind, min_interval=0.0, sleep=no_sleep, **kw),
        verification_count=2,
    )
    capture = await capture_beam_directory(
        root_run_id="run_beam_concurrent", proxy_binding=_FakeMultiProxy(), options=options
    )
    assert capture.proof["uncovered_queryable_zips_count"] == 0
    assert capture.proof["off_plan_verification"]["unseen_access_points"] == 0
    assert capture.proof["transport"]["capacity"] >= 4
    assert capture.proof["transport"]["max_rps"] <= 32.0
    assert counts_by_kind["origin"] <= 5

    # Reopening completed root makes zero origin calls.
    before = counts_by_kind["origin"]
    replayed = await capture_beam_directory(
        root_run_id="run_beam_concurrent", proxy_binding=_FakeMultiProxy(), require_retained=True, options=options
    )
    assert replayed.capture_id == capture.capture_id
    assert counts_by_kind["origin"] == before


@pytest.mark.asyncio
async def test_capture_splits_capped_dmax_zero_at_min_self_radius(tmp_path):
    """Terminate via filter splits when a multi-mile ZCTA is uncapped at r=1 but capped with d_max=0 at min_self."""
    points = (ZctaPoint("55901", 44.02, -92.48, 4.885),)
    p_true = _practice("a" * 64, 0.0, "55901", "1000000201", 8, "DenteMax", accepting=True)
    p_false = _practice("b" * 64, 0.0, "55901", "1000000202", 9, "DBP", accepting=False)

    def handler(query_by_name):
        radius = int(query_by_name["radius"])
        if "accepting_new_patients" in query_by_name:
            practice = p_true if query_by_name["accepting_new_patients"] == "true" else p_false
            return 200, {"meta": {"total_practices": 1}, "data": [practice]}
        if radius == 1:
            return 200, {"meta": {"total_practices": 1}, "data": [p_true]}
        return 200, {"meta": {"total_practices": 13}, "data": [p_true]}

    counts_map = {"origin": 0}
    options = _make_cover_options(tmp_path, points, handler, counts_map, verification_count=0)
    capture = await capture_beam_directory(root_run_id="run_beam_no_oscillation", options=options)

    assert capture.proof["uncovered_queryable_zips_count"] == 0
    assert capture.proof["cover_queries"] <= 2
    assert capture.proof["r1_split_zips"] == 1
    assert capture.proof["r1_split_queries"] == 2
    assert capture.resource_counts["Location"] == 2
