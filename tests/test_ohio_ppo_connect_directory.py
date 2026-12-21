# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check the Ohio PPO Connect paginated HTML directory capture, reconciliation, and normalization."""

import ssl
from types import SimpleNamespace

import pytest

from process import ohio_ppo_connect_directory_capture as capture_module
from process import ohio_ppo_connect_directory_integration as integration
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.ohio_health_choice_directory_normalization import DirectoryRoster, NormalizedDirectory
from process.ohio_ppo_connect_directory_contract import (
    FACILITIES,
    NETWORKS,
    ORG_NAME,
    PRACTITIONERS,
    URN,
    ListedProvider,
    OhioPpoConnectDirectoryError,
    page_fields,
    parse_form,
    parse_page,
)

NPI = "1234567893"
DOCTOR = {
    "title": 'EXAMPLE, ALEX, Q (MD) <img src="resources/img/temp_image.png" />',
    "Address": '<a href="https://maps.example"><strong>100 TEST ST<br/>SUITE 5</strong></a>',
    "City": "COLUMBUS",
    "State": "OH",
    "Zip Code": "43215",
    "Phone": '<a href="tel:6145550100"><strong>(614) 555-0100</strong></a>',
    "Gender": "FEMALE",
    "Specialty": "FAMILY MEDICINE",
    "Group": "EXAMPLE MEDICAL GROUP",
}
NURSE = {
    **DOCTOR,
    "title": "SAMPLE JR, CASEY (CNP)",
    "Address": "<strong>100 TEST ST  STE 9</strong>",
    "Specialty": "CERTIFIED NURSE PRACTITIONER",
    "Gender": "",
}
CLINIC = {
    "title": "TEST INFUSION CENTER",
    "Address": "<strong>200 TEST BLVD</strong>",
    "City": "MORAINE",
    "State": "OH",
    "Zip Code": "45439",
    "Phone": "(937) 555-0101",
    "Type": "HOME INFUSION CARE",
}
LISTED_CLINIC = {
    "title": "TEST INFUSION CENTER (FAC)",
    "Address": "<strong>200 TEST BLVD</strong>",
    "City": "MORAINE",
    "State": "OH",
    "Zip Code": "45439",
    "Phone": "(937) 555-0101",
    "Specialty": "HOME INFUSION CARE",
}


def _menu(name, label_by_id):
    options = "".join(f'<option value="{key}">{label}</option>' for key, label in label_by_id.items())
    return f'<select name="{name}">{options}</select>'


def _card(row):
    rows = []
    for label, value in row.items():
        if label == "title" or (label == "Gender" and not value):
            continue
        comment = "<!-- OHC: Specialty & NWOHP: Type -->" if label in {"Specialty", "Type"} else ""
        rows.append(f'<tr><td class = "card-label">{comment}{label}</td><td class = "card-value">{value}</td></tr>')
    return (
        '<!--<div class="card border-dark col-md-4">-->'
        '<div class="card col-lg-4 bg-white">'
        '<div class="card-body">'
        f'<h5 class="card-title">\t{row["title"]}</h5>'
        f"<table>{''.join(rows)}</table>"
        "</div></div>"
    )


def _page_html(
    rows,
    *,
    offset=0,
    total=None,
    start=None,
    end=None,
    has_next=None,
    updated="12-16-2026",
):
    actual_total = len(rows) if total is None else total
    actual_start = offset + 1 if start is None else start
    actual_end = offset + len(rows) if end is None else end
    show_next = (actual_end < actual_total) if has_next is None else has_next
    next_btn = '<button type="submit" name = "next" value = "Next">Next</button>' if show_next else ""
    updated_line = f"Last Updated: {updated}" if updated else ""
    cards_html = "".join(_card(row) for row in rows)
    return (
        f"<html><body>"
        f'<div class="col-sm-12 text-center">({actual_start}-{actual_end}) of {actual_total}</div>'
        f"{cards_html}"
        f"{next_btn}"
        f"<input type='hidden' name='currentOffset' value='{offset}'>"
        f"<input type='hidden' name='currentTotal' value='{actual_total}'>"
        f"<div>{updated_line}</div>"
        f"</body></html>"
    ).encode()


class _Publisher:
    """Serve the public search form and paginated HTML results."""

    def __init__(self, page_size=2):
        self.page_size = page_size
        self.rows_by_type = {
            PRACTITIONERS: [DOCTOR, NURSE, LISTED_CLINIC],
            FACILITIES: [CLINIC],
        }
        self.update_dates = []
        self.total_overrides = []
        self.statuses = []
        self.requests = []

    def respond(self, _url, form):
        if form is None:
            return (
                _menu("drpNetwork", {"1": "Ohio PPO Connect"})
                + _menu("drpProviderType", {"1": "PHYSICIAN", "2": "FACILITY"})
            ).encode()
        rows = self.rows_by_type[form["drpProviderType"]]
        offset = int(form["currentOffset"]) + self.page_size if "next" in form else 0
        slice_rows = rows[offset : offset + self.page_size]
        stated_total = self.total_overrides.pop(0) if self.total_overrides else len(rows)
        updated = self.update_dates.pop(0) if self.update_dates else "12-16-2026"
        return _page_html(slice_rows, offset=offset, total=stated_total, updated=updated)


class _Session:
    def __init__(self, publisher):
        self._publisher = publisher

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    def request(self, _method, url, *, data, allow_redirects, **_route):
        assert allow_redirects is False
        self._publisher.requests.append((url, data))
        status = self._publisher.statuses.pop(0) if self._publisher.statuses else 200
        return _Response(status, self._publisher.respond(url, data))


class _Response:
    def __init__(self, status, body):
        self.status = status
        self.headers = {}
        self.content = self
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    async def iter_chunked(self, _size):
        yield self._body


class _Binding:
    def __init__(self):
        self.deferred = []
        self.excluded = []

    def select_random_https(self, _url, exclude_ids=frozenset()):
        self.excluded.append(exclude_ids)
        options_by_name = {
            "proxy": "https://proxy.example",
            "proxy_auth": object(),
            "ssl": ssl.create_default_context(),
        }
        return SimpleNamespace(proxy_id=f"route-{len(exclude_ids)}", request_options=options_by_name)

    def defer(self, proxy_id, boundary):
        self.deferred.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return {}


async def _ignore(*_arguments):
    return None


@pytest.fixture
def publisher(monkeypatch):
    """Replace the HTTP session, page size, and retry sleep for fast deterministic tests."""
    served = _Publisher(page_size=2)
    monkeypatch.setattr(capture_module.aiohttp, "ClientSession", lambda **_options: _Session(served))
    monkeypatch.setattr(capture_module.asyncio, "sleep", _ignore)
    monkeypatch.setattr(capture_module, "PAGE_SIZE", 2)
    monkeypatch.setattr("process.ohio_ppo_connect_directory_contract.PAGE_SIZE", 2)
    return served


def _acquire(tmp_path, binding=None, pause=_ignore, **options):
    return capture_module.acquire_directory(
        capture_module.CapturePlan(tmp_path, 10_000.0),
        "run-1",
        binding or _Binding(),
        cancel_check=_ignore,
        progress=_ignore,
        pause=pause,
        **options,
    )


def test_page_parser_accepts_valid_cards_and_rejects_mismatches():
    page = parse_page(_page_html([DOCTOR, NURSE, CLINIC], offset=0, total=3), expected_offset=0)
    assert (page.start, page.end, page.total, page.last_updated, page.has_next) == (1, 3, 3, "2026-12-16", False)
    assert page.providers[0] == ListedProvider(
        "EXAMPLE, ALEX, Q (MD)",
        "100 TEST ST",
        "SUITE 5",
        "COLUMBUS",
        "OH",
        "43215",
        "(614) 555-0100",
        "FAMILY MEDICINE",
        "FEMALE",
    )
    assert page.providers[1].suite == "STE 9"
    assert (page.providers[2].name, page.providers[2].specialty) == ("TEST INFUSION CENTER", "HOME INFUSION CARE")

    with pytest.raises(OhioPpoConnectDirectoryError, match="page_offset_mismatch"):
        parse_page(_page_html([DOCTOR], offset=30, total=31), expected_offset=0)
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_range_mismatch"):
        parse_page(_page_html([DOCTOR], offset=0, total=2, end=1), expected_offset=0)
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_next_button_mismatch"):
        parse_page(_page_html([DOCTOR], offset=0, total=1, has_next=True), expected_offset=0)
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_update_date_missing"):
        parse_page(_page_html([DOCTOR], offset=0, total=1, updated=""), expected_offset=0)
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_card_incomplete:1"):
        parse_page(_page_html([{**DOCTOR, "City": ""}], offset=0, total=1), expected_offset=0)


def test_form_and_page_fields_validate_contract():
    form = parse_form(
        (
            _menu("drpNetwork", {"1": "Ohio PPO Connect"})
            + _menu("drpProviderType", {"1": "PHYSICIAN", "2": "FACILITY"})
        ).encode()
    )
    assert form.network_by_id == {"1": "Ohio PPO Connect"}
    assert form.provider_type_by_id == {"1": "PHYSICIAN", "2": "FACILITY"}
    with pytest.raises(OhioPpoConnectDirectoryError, match="form_changed"):
        parse_form(b"<html>maintenance</html>")

    first = page_fields(NETWORKS[0], PRACTITIONERS, offset=0)
    assert first["drpState"] == "- ALL -" and first["drpSort"] == "2" and "next" not in first
    second = page_fields(NETWORKS[0], PRACTITIONERS, offset=30, total=90)
    assert (second["currentOffset"], second["currentTotal"], second["next"]) == ("0", "90", "Next")
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_offset_invalid"):
        page_fields(NETWORKS[0], PRACTITIONERS, offset=15, total=90)


def test_normalization_uses_ohio_ppo_connect_identity():
    roster = DirectoryRoster()
    page = parse_page(_page_html([DOCTOR, NURSE, LISTED_CLINIC], offset=0, total=3), expected_offset=0)
    fac_page = parse_page(_page_html([CLINIC], offset=0, total=1), expected_offset=0)
    roster.add("1", PRACTITIONERS, page.providers)
    roster.add("1", FACILITIES, fac_page.providers)
    entries = list(roster.clinician_entries())
    npi_map = {entry[:2]: NPI for entry in entries if entry[3]["ProviderLastName"] == "EXAMPLE"}
    directory = NormalizedDirectory(roster, npi_map, org_name=ORG_NAME, networks=NETWORKS, urn=URN)
    resources = list(directory.iter_resources())
    orgs = [res for res in resources if res["resourceType"] == "Organization"]
    assert any(org["id"] == "payer" and org["name"] == ORG_NAME for org in orgs)
    net_org = next(org for org in orgs if org["type"][0]["coding"][0]["code"] == "ntwk")
    assert net_org["name"] == "Ohio PPO Connect"
    assert net_org["identifier"] == [{"system": f"urn:{URN}:network-id", "value": "1"}]
    assert directory.resource_counts == {
        "Location": 3,
        "Organization": 3,
        "OrganizationAffiliation": 1,
        "Practitioner": 2,
        "PractitionerRole": 2,
    }


@pytest.mark.asyncio
async def test_capture_paginates_reconciles_and_replays(publisher, tmp_path):
    publisher.statuses = [500]
    binding = _Binding()
    async with _acquire(tmp_path, binding) as (capture, proof):
        await capture_module.prepare_capture(SimpleNamespace(), capture, proof, progress=_ignore, cancel_check=_ignore)
        first_resources = list(capture.iter_resources())
    # 1 form + 2 practitioner pages + 1 facility page + 1 retry = 5 requests.
    assert len(publisher.requests) == proof["origin_requests"] == 5
    assert binding.excluded[:2] == [frozenset(), frozenset({"route-0"})]
    assert proof["networks"] == [
        {"network_id": "1", "name": "Ohio PPO Connect", "practitioner_rows": 3, "facility_rows": 1}
    ]
    assert proof["publisher_update_dates"] == ["2026-12-16"]

    publisher.requests.clear()
    async with _acquire(tmp_path, require_retained=True) as (capture, replayed):
        await capture_module.prepare_capture(
            SimpleNamespace(), capture, replayed, progress=_ignore, cancel_check=_ignore
        )
        assert list(capture.iter_resources()) == first_resources
    assert publisher.requests == [] and replayed["raw_sha256"] == proof["raw_sha256"]


@pytest.mark.asyncio
async def test_capture_rejects_mid_run_date_or_total_drift(publisher, tmp_path):
    publisher.update_dates = ["12-16-2026", "12-17-2026"]
    with pytest.raises(OhioPpoConnectDirectoryError, match="publisher_updated_during_capture"):
        await _acquire(tmp_path).__aenter__()

    publisher.update_dates = []
    publisher.total_overrides = [3, 4]
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_range_mismatch|roster_total_changed"):
        await _acquire(tmp_path / "drift").__aenter__()


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "error"), [(403, SourceProxyError), (429, SourceProxyUnavailable)])
async def test_publisher_hold_stops_the_source(publisher, tmp_path, status, error):
    publisher.statuses = [status]
    binding = _Binding()
    holds = []

    async def pause(boundary, _cooldowns):
        holds.append(boundary)

    with pytest.raises(error):
        await _acquire(tmp_path, binding, pause).__aenter__()
    assert len(publisher.requests) == len(holds) == len(binding.deferred) == 1


@pytest.mark.asyncio
async def test_retry_requires_retained_capture(publisher, tmp_path):
    with pytest.raises(OhioPpoConnectDirectoryError, match="retained_capture_required"):
        await _acquire(tmp_path, require_retained=True).__aenter__()


def test_source_identity_is_explicit():
    row = integration.source_row(None)
    assert integration.is_source(row) and integration.is_explicit_selection([integration.SOURCE_ID])
    assert row["metadata_json"]["provider_directory_coverage_mode"] == capture_module.COVERAGE_MODE
    assert integration.endpoint_contract()["adapter"] == integration.ADAPTER_ID


@pytest.mark.asyncio
async def test_edge_guards_and_load_plan(publisher, tmp_path, monkeypatch):
    with pytest.raises(OhioPpoConnectDirectoryError, match="page_hidden_missing:currentOffset"):
        parse_page(b"<html></html>", expected_offset=0)

    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "relative/path")
    with pytest.raises(OhioPpoConnectDirectoryError, match="artifact_root_invalid"):
        capture_module.load_plan()

    monkeypatch.setattr(capture_module, "_PROGRESS_INTERVAL", 1)
    publisher.statuses = [500, 500, 500, 500]
    with pytest.raises(SourceProxyError, match="http_500"):
        await _acquire(tmp_path / "retry-fail").__aenter__()

    class _BadBinding(_Binding):
        def select_random_https(self, _url, exclude_ids=frozenset()):
            return SimpleNamespace(proxy_id="bad", request_options={"proxy": "http://plain.example"})

    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        await _acquire(tmp_path / "bad-proxy", _BadBinding()).__aenter__()
