# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Sun Life Dental directory contracts, validation, and HTTP transport."""

from __future__ import annotations

import json
import zlib
from types import SimpleNamespace

import pytest

from process.sunlife_dental_directory_contract import (
    DHMO_NETWORK_SPECS,
    MAX_LIMIT,
    NETWORK_SPECS,
    PPO_JURISDICTIONS,
    PPO_NETWORK_SPECS,
    SAFE_ROW_THRESHOLD,
    SPEC_ALL,
    SPEC_ALL_SPECIALISTS,
    SPEC_GENERAL,
    SearchQuery,
    SunLifeDirectoryError,
    base_queries,
    parse_search_response,
    parse_updated_date,
    universe_digest,
    validate_query,
)
from process.sunlife_dental_directory_http import SunLifeHTTP


def _envelope(rows, *, record_count=None, updated="11/28/2026", http_code=200, resp_code=0, success="successful"):
    if record_count is None:
        record_count = f"{len(rows)} out of {len(rows)}"
    return {
        "httpResponseCode": http_code,
        "responseCode": resp_code,
        "responseMessage": "ok",
        "payload": {
            "response": {
                "successCode": success,
                "message": "Everything worked",
                "recordCount": record_count,
                "lastUpdatedDate": updated,
                "dentistDetailsList": rows,
            }
        },
    }


def test_base_queries_cover_all_ppo_jurisdictions_and_dhmo_plan_states():
    """Verify the default query universe includes all 4 PPO and 7 DHMO networks."""
    queries = base_queries()
    expected_ppo = len(PPO_NETWORK_SPECS) * len(PPO_JURISDICTIONS)
    expected_dhmo = sum(len(spec.plan_states) for spec in DHMO_NETWORK_SPECS)
    assert len(NETWORK_SPECS) == 11
    assert len(queries) == expected_ppo + expected_dhmo
    for query in queries:
        validate_query(query)
        payload = query.payload()
        assert payload["command"] == "findDentists"
        assert payload["searchType"] == "byname"
        assert payload["specCode"] == SPEC_ALL
    assert universe_digest(queries) == universe_digest()


def test_validate_query_rejects_invalid_plan_state_or_specialty():
    """Reject unknown plan numbers, mismatched PPO/DHMO scopes, and bad specialties."""
    validate_query(SearchQuery("47", "WY", "", SPEC_GENERAL, MAX_LIMIT))
    validate_query(SearchQuery("23", "", "23_NY", SPEC_ALL_SPECIALISTS, MAX_LIMIT))
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_plan_invalid"):
        validate_query(SearchQuery("99", "WY", ""))
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_ppo_scope_invalid"):
        validate_query(SearchQuery("47", "", ""))
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_dhmo_scope_invalid"):
        validate_query(SearchQuery("23", "NY", ""))
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_specialty_invalid"):
        validate_query(SearchQuery("47", "WY", "", "99"))


def test_parse_search_response_detects_truncation_and_network_mismatch():
    """Flag capped pages when total exceeds safe threshold or returned rows lag total."""
    row_by_field = {"networkNumber": "47", "npi": "1234567893", "lname": "EXAMPLE"}
    clean = parse_search_response(_envelope([row_by_field]), "47")
    assert clean.total_count == 1
    assert clean.last_updated_iso == "2026-11-28"
    assert clean.is_capped is False

    capped_threshold = parse_search_response(
        _envelope([row_by_field], record_count=f"{SAFE_ROW_THRESHOLD + 1} out of {SAFE_ROW_THRESHOLD + 1}"), "47"
    )
    assert capped_threshold.is_capped is True

    capped_short = parse_search_response(_envelope([row_by_field], record_count="1 out of 2"), "47")
    assert capped_short.is_capped is True

    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_row_network_mismatch"):
        parse_search_response(_envelope([{"networkNumber": "46"}]), "47")

    assert parse_updated_date("") is None
    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_updated_date_invalid"):
        parse_updated_date("2026-11-28")


class _FakeContent:
    def __init__(self, body: bytes):
        self._body = body

    async def iter_chunked(self, size: int):
        for offset in range(0, len(self._body), size):
            yield self._body[offset : offset + size]


class _FakeResponse:
    def __init__(self, status: int, body: bytes, headers=None):
        self.status = status
        self.headers = headers or {}
        self.content = _FakeContent(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _FakeSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self._responses.pop(0)


@pytest.mark.asyncio
async def test_http_client_decodes_gzip_and_honors_direct_holds():
    """Decompress gzipped JSON cleanly and record publisher holds on 403/429."""
    pauses = []

    async def record_pause(boundary, cooldowns):
        pauses.append((boundary, cooldowns))

    async def no_sleep(_delay):
        return None

    body = json.dumps(_envelope([{"networkNumber": "47", "npi": "1234567893"}])).encode()
    gzipped = zlib.compress(body, wbits=16 + zlib.MAX_WBITS)
    session = _FakeSession(
        [
            _FakeResponse(503, b"", {"Retry-After": "1"}),
            _FakeResponse(200, gzipped, {"Content-Encoding": "gzip"}),
            _FakeResponse(429, b"", {"Retry-After": "30"}),
        ]
    )
    client = SunLifeHTTP(session, None, pause=record_pause, min_interval=0.0, sleep=no_sleep)
    decoded, raw, provenance = await client.post_search(SearchQuery("47", "DE", ""))
    assert decoded["httpResponseCode"] == 200
    assert raw == body
    assert provenance["plan_number"] == "47"
    assert len(session.calls) == 2

    with pytest.raises(SunLifeDirectoryError, match="sunlife_dental_rate_limited"):
        await client.post_search(SearchQuery("47", "DE", ""))
    assert len(pauses) == 2
    assert all(boundary and cooldowns is None for boundary, cooldowns in pauses)
    assert client.transport_snapshot()["mode"] == "direct"
    assert SimpleNamespace(req=client.requests).req == 3
