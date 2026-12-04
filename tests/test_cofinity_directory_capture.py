# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Cofinity resumable capture, county partitioning, proxy deferrals, and off-plan checks."""

import json
import ssl
from types import SimpleNamespace

import pytest

from process.cofinity_directory_capture import acquire_directory, load_plan, prepare_capture
from process.cofinity_directory_contract import (
    GET_COUNTIES_PATH,
    GET_DETAIL_PATH,
    GET_STATE_PATH,
    LOCATION_TYPE_ALL,
    LOCATION_TYPE_HYBRID,
    LOCATION_TYPE_PHYSICAL,
    LOCATION_TYPE_VIRTUAL,
    SAVE_REFINE_PATH,
    SAVE_SEARCH_PATH,
    SAVE_SORTING_PATH,
    SEARCH_RESULT_PATH,
    SELECT_NETWORK_PATH,
    CofinityDirectoryError,
)

_FORGERY_HEADER = "synthetic_forgery_part_one,synthetic_forgery_part_two"


def _card_html(composite_key, raw_name, practice_name, city, state_code, zip_code, *, is_virtual=False, ptype_id="1"):
    vcheck = "virtual" if is_virtual else ""
    if is_virtual:
        addr_divs = (
            f'<div style="font-weight:bold">{practice_name}</div><div style="font-weight:bold">Virtual Office</div>'
        )
    else:
        addr_divs = (
            f'<div style="font-weight:bold">{practice_name}</div>'
            f'<div style="font-weight:bold">100 Test Way</div>'
            f'<div style="font-weight:bold">{city}, {state_code} {zip_code}</div>'
        )
    return f"""
    <div class='panel  panelBodyStyle'>
      <div class='panel-heading'>
        <h3>
          <a onclick="ShowHideDetails('{composite_key}','ExtendedProviderInfo','false','{vcheck}' );"
             aria-label="Details about {raw_name}" href="javascript:void(0);">{raw_name}</a>
        </h3>
      </div>
      <div id={composite_key} class='panel-body resultProviderBody'>
        <div class="disclaimer col-md-3">{addr_divs}</div>
        <div class="disclaimer col-md-3">
          <div style="font-weight:bold">555-010-1000</div>
          <div style="font-weight:bold">Specialty Type : Internal Medicine</div>
          <div style="font-weight:bold">Primary Care Provider: Yes</div>
        </div>
        <div class="disclaimer col-md-3">
          <input onchange="CompareProviders('{composite_key}' , '{raw_name}' , '{ptype_id}' , '{ptype_id}');" />
        </div>
      </div>
    </div>
    """


def _page_html(total_records, page_count, page_index, cards_html, *, page_size=20):
    return (
        f"<html><head><title>Search results</title></head><body>"
        f'<input type="hidden" id="forgeryToken" value="{_FORGERY_HEADER}" />'
        f'<input id="SortField" type="hidden" value="LastName" />'
        f'<input id="PageCount" type="hidden" value="{page_count}" />'
        f'<input id="PageSize" type="hidden" value="{page_size}" />'
        f'<input id="CurrentPageIndex" type="hidden" value="{page_index}" />'
        f'<input id="ProviderCount" type="hidden" value="{total_records}" />'
        f"{''.join(cards_html)}</body></html>"
    )


def _detail_html(provider_id, npi, *, provider_type="Physician", gender="Female"):
    return (
        f"<div><h3>ACCEPTING NEW PATIENTS</h3><table>"
        f"<tr><th>Provider Type</th><td>{provider_type}</td></tr>"
        f"<tr><th>Gender</th><td>{gender}</td></tr>"
        f"<tr><th>Practice Name</th><td>Test Clinic</td></tr>"
        f"<tr><th>Provider number</th><td>{provider_id}</td></tr>"
        f"<tr><th>National provider identifier (NPI) number:</th><td>{npi}</td></tr>"
        f"</table></div>"
    )


class _FakeResponse:
    def __init__(self, status, body_bytes, headers=None):
        self.status = status
        self._body_bytes = body_bytes
        self.headers = headers or {}
        self.content = self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def iter_chunked(self, _size):
        if self._body_bytes:
            yield self._body_bytes


class _FakeSession:
    def __init__(self, server_by_key):
        self.server_by_key = server_by_key
        self.current_search = {}
        self.current_page_index = 0

    def request(self, method, url, **request_kwargs):
        raw_body = request_kwargs.get("data") or b"{}"
        self.server_by_key["requests"].append((method, url))
        if self.server_by_key.get("fail_next_429"):
            self.server_by_key["fail_next_429"] = False
            return _FakeResponse(429, b"", {"Retry-After": "1"})
        if url.endswith(SELECT_NETWORK_PATH):
            body = f'<input type="hidden" id="forgeryToken" value="{_FORGERY_HEADER}" />'.encode()
            return _FakeResponse(200, body)
        if url.endswith(SAVE_SEARCH_PATH) or url.endswith(SAVE_REFINE_PATH):
            parsed = json.loads(raw_body.decode("utf-8"))
            self.current_search = parsed.get("search", {})
            self.current_page_index = 0
            return _FakeResponse(200, b"")
        if url.endswith(SAVE_SORTING_PATH):
            parsed = json.loads(raw_body.decode("utf-8"))
            self.current_page_index = int(parsed["sortingPagingInfo"]["CurrentPageIndex"])
            return _FakeResponse(200, b"")
        if url.endswith(GET_STATE_PATH):
            states = [{"StateCode": "MI"}, {"StateCode": "WY"}]
            return _FakeResponse(200, json.dumps(states).encode())
        if url.endswith(GET_COUNTIES_PATH):
            counties = [{"CountyName": "Oakland", "StateCode": "MI"}, {"CountyName": "Wayne", "StateCode": "MI"}]
            return _FakeResponse(200, json.dumps(counties).encode())
        if url.endswith(GET_DETAIL_PATH):
            parsed = json.loads(raw_body.decode("utf-8"))
            provider_id = parsed["providerNumber"].split("_")[0]
            npi_by_prov = {
                "1001": "1234567893",
                "1002": "1245319599",
                "1003": "1003000126",
                "1004": "1114025220",
                "1005": "1124002029",
            }
            html_body = _detail_html(provider_id, npi_by_prov[provider_id])
            return _FakeResponse(200, html_body.encode())
        if url.endswith(SEARCH_RESULT_PATH):
            return self._search_result_response()
        return _FakeResponse(404, b"")

    def _search_result_response(self):
        zip_code = self.current_search.get("Zipcode")
        if zip_code:
            if self.server_by_key.get("inject_missing_off_plan_page_one"):
                card = (
                    _card_html("1001_10_300000001", "Doe  Jane ", "Oak Clinic", "TROY", "MI", "48084")
                    if self.current_page_index == 0
                    else _card_html("9999_99_300000099", "Ghost  Doc ", "Hidden Clinic", "TROY", "MI", "48084")
                )
                return _FakeResponse(200, _page_html(2, 2, self.current_page_index, [card], page_size=1).encode())
            cards = [_card_html("1001_10_300000001", "Doe  Jane ", "Oak Clinic", "TROY", "MI", "48084")]
            if self.server_by_key.get("inject_missing_off_plan"):
                cards.append(_card_html("9999_99_300000099", "Ghost  Doc ", "Hidden Clinic", "TROY", "MI", "48084"))
            return _FakeResponse(200, _page_html(len(cards), 1, 0, cards).encode())
        state_code = self.current_search.get("State", "")
        counties = self.current_search.get("CountyCodes") or []
        loc_type = self.current_search.get("LocationType", LOCATION_TYPE_ALL)
        if state_code == "WY":
            cards = [_card_html("1005_50_300000005", "West  Pat ", "Cheyenne Clinic", "CHEYENNE", "WY", "82001")]
            return _FakeResponse(200, _page_html(1, 1, 0, cards).encode())
        if state_code == "MI" and not counties:
            phys_total = 2 if self.server_by_key.get("underreport_mi_physical") else 3
            all_total = phys_total + 2
            if loc_type == LOCATION_TYPE_ALL:
                cards = [_card_html("1001_10_300000001", "Doe  Jane ", "Oak Clinic", "TROY", "MI", "48084")]
                return _FakeResponse(200, _page_html(all_total, all_total, 0, cards, page_size=1).encode())
            if loc_type == LOCATION_TYPE_PHYSICAL:
                cards = [_card_html("1001_10_300000001", "Doe  Jane ", "Oak Clinic", "TROY", "MI", "48084")]
                return _FakeResponse(200, _page_html(phys_total, phys_total, 0, cards, page_size=1).encode())
            if loc_type == LOCATION_TYPE_VIRTUAL:
                cards = [_card_html("1003_30_300000003", "Virt  Sam ", "Virt Care", "", "MI", "", is_virtual=True)]
                return _FakeResponse(200, _page_html(1, 1, 0, cards).encode())
            if loc_type == LOCATION_TYPE_HYBRID:
                cards = [_card_html("1004_40_300000004", "Hyb  Lee ", "Hyb Clinic", "DETROIT", "MI", "48201")]
                return _FakeResponse(200, _page_html(1, 1, 0, cards).encode())
        if state_code == "MI" and counties == ["Oakland"]:
            page_cards = (
                [_card_html("1001_10_300000001", "Doe  Jane ", "Oak Clinic", "TROY", "MI", "48084")]
                if self.current_page_index == 0
                else [_card_html("1001_11_300000001", "Doe  Jane ", "Oak Clinic South", "ROYAL OAK", "MI", "48067")]
            )
            return _FakeResponse(200, _page_html(2, 2, self.current_page_index, page_cards, page_size=1).encode())
        if state_code == "MI" and counties == ["Wayne"]:
            cards = [_card_html("1002_20_300000002", "Roe  Kim ", "Wayne Clinic", "DETROIT", "MI", "48201")]
            if self.server_by_key.get("zero_wayne_county"):
                return _FakeResponse(200, _page_html(0, 0, 0, []).encode())
            return _FakeResponse(200, _page_html(1, 1, 0, cards).encode())
        return _FakeResponse(200, _page_html(0, 0, 0, []).encode())


class _FakeProxyBinding:
    def __init__(self):
        self.deferred = []
        self._ssl_context = ssl.create_default_context()

    def select(self, _url, _cursor, *, exclude_ids=frozenset()):
        proxy_id = "egress-2" if "egress-1" in exclude_ids else "egress-1"
        return SimpleNamespace(
            proxy_id=proxy_id,
            request_options={"proxy": "http://proxy.internal:8080", "ssl": self._ssl_context},
        )

    def defer(self, proxy_id, retry_not_before):
        self.deferred.append((proxy_id, retry_not_before))

    def cooldown_snapshot(self):
        return {proxy_id: boundary for proxy_id, boundary in self.deferred}


@pytest.mark.asyncio
async def test_acquire_directory_partitions_large_state_and_replays_zero_fetch(tmp_path):
    """Capture multi-page county slices, enrich unique providers once, stage M5, and replay with zero HTTP requests."""
    server_by_key = {"requests": [], "fail_next_429": True}
    binding = _FakeProxyBinding()
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(
        json.dumps({"county_split_threshold": 2, "max_concurrency": 2, "page_chunk_size": 1}),
        encoding="utf-8",
    )
    plan = load_plan(plan_file, root=tmp_path / "artifacts", off_plan_zips=("48084",))
    progress_events = []

    async def _noop():
        return None

    async def _record_progress(event_by_key):
        progress_events.append(event_by_key)

    async def _record_pause(_boundary, _cooldowns):
        return None

    async def _fast_sleep(_seconds):
        return None

    overrides_by_key = {"session_factory": lambda: _FakeSession(server_by_key), "sleep": _fast_sleep}
    async with acquire_directory(
        plan,
        "run-root-1",
        binding,
        cancel_check=_noop,
        progress=_record_progress,
        pause=_record_pause,
        transport_overrides=overrides_by_key,
    ) as (capture, proof_by_field):
        await prepare_capture(None, capture, proof_by_field, progress=_record_progress, cancel_check=_noop)
        assert proof_by_field["states_discovered"] == 2
        assert proof_by_field["provider_rows_captured"] == 6
        assert proof_by_field["unique_providers"] == 5
        assert proof_by_field["details_fetched"] == 5
        assert proof_by_field["off_plan_check"]["missing_row_count"] == 0
        assert proof_by_field["resource_counts"]["Practitioner"] == 5
        assert len(binding.deferred) == 1

    first_request_count = len(server_by_key["requests"])
    assert first_request_count > 0

    async with acquire_directory(
        plan,
        "run-root-1",
        binding,
        cancel_check=_noop,
        progress=_record_progress,
        pause=_record_pause,
        require_retained=True,
        transport_overrides=overrides_by_key,
    ) as (replayed_capture, replayed_proof):
        await prepare_capture(None, replayed_capture, replayed_proof, progress=_record_progress, cancel_check=_noop)
        assert len(server_by_key["requests"]) == first_request_count
        assert replayed_proof["resource_counts"]["Practitioner"] == 5


@pytest.mark.asyncio
async def test_acquire_directory_fails_closed_on_missing_off_plan_row(tmp_path):
    """Fail closed when an off-plan ZCTA check returns keys absent from the captured roster."""
    server_by_key = {"requests": [], "inject_missing_off_plan": True}
    binding = _FakeProxyBinding()
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps({"county_split_threshold": 2, "max_concurrency": 1}), encoding="utf-8")
    plan = load_plan(plan_file, root=tmp_path / "artifacts", off_plan_zips=("48084",))

    async def _noop(*_args):
        return None

    with pytest.raises(CofinityDirectoryError, match="cofinity_off_plan_missing_rows"):
        async with acquire_directory(
            plan,
            "run-root-missing",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides={"session_factory": lambda: _FakeSession(server_by_key), "sleep": _noop},
        ) as (capture, _proof):
            assert capture is not None


@pytest.mark.asyncio
async def test_acquire_directory_checks_later_off_plan_pages_and_county_totals(tmp_path):
    """Fail closed on a missing row on page 1 of a multi-page ZIP probe and on contradictory county totals."""
    binding = _FakeProxyBinding()
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps({"county_split_threshold": 2, "max_concurrency": 1}), encoding="utf-8")
    plan = load_plan(plan_file, root=tmp_path / "artifacts", off_plan_zips=("48084",))

    async def _noop(*_args):
        return None

    later_page_by_key = {"requests": [], "inject_missing_off_plan_page_one": True}
    with pytest.raises(CofinityDirectoryError, match="cofinity_off_plan_missing_rows"):
        async with acquire_directory(
            plan,
            "run-root-later-page",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides={"session_factory": lambda: _FakeSession(later_page_by_key), "sleep": _noop},
        ) as (capture, _proof):
            assert capture is not None

    bad_total_by_key = {"requests": [], "underreport_mi_physical": True}
    with pytest.raises(CofinityDirectoryError, match="cofinity_county_coverage_incomplete"):
        async with acquire_directory(
            plan,
            "run-root-bad-totals",
            binding,
            cancel_check=_noop,
            progress=_noop,
            pause=_noop,
            transport_overrides={"session_factory": lambda: _FakeSession(bad_total_by_key), "sleep": _noop},
        ) as (capture, _proof):
            assert capture is not None
