# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Test Valenz Health JSON provider directory contract, capture, reconciliation, and normalization."""

import json
import ssl
from types import SimpleNamespace

import pytest

from process import valenz_health_directory_capture as capture_module
from process import valenz_health_directory_integration as integration
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.valenz_health_directory_contract import (
    FACILITY_TYPE,
    NETWORKS_URL,
    ORG_NAME,
    PHYSICIAN_TYPE,
    SEARCH_URL,
    URN,
    NetworkSpec,
    ParsedAddress,
    ValenzHealthDirectoryError,
    parse_address,
    parse_networks,
    parse_search_page,
    search_payload,
)
from process.valenz_health_directory_normalization import (
    NormalizedValenzDirectory,
    ValenzDirectoryRoster,
    parse_valenz_person_name,
)

NPI = "1234567893"
NETWORKS_PAYLOAD = [
    {
        "id": 1,
        "isActive": True,
        "lastChangedDate": "2026-07-27T05:20:18.742Z",
        "name": "Valenz Access Directory",
        "isPublic": True,
    },
    {
        "id": 2,
        "isActive": True,
        "lastChangedDate": "2026-07-27T05:20:18.742Z",
        "name": "Valenz Friendly",
        "isPublic": True,
    },
    {
        "id": 99,
        "isActive": False,
        "lastChangedDate": "2026-07-27T05:20:18.742Z",
        "name": "Inactive Net",
        "isPublic": False,
    },
]


def _net(net_id: int) -> dict:
    name = "Valenz Access Directory" if net_id == 1 else "Valenz Friendly"
    return {
        "id": net_id,
        "isActive": True,
        "lastChangedDate": "2026-07-27T05:20:18.742Z",
        "name": name,
        "isPublic": True,
    }


def _provider(pid: int, ptype: int, name: str, phone: str, specialties: list[str], locations: list[dict]) -> dict:
    return {
        "id": pid,
        "type": ptype,
        "name": name,
        "phoneNumber": phone,
        "rating": None,
        "costRating": None,
        "specialties": [{"id": idx + 1, "name": label} for idx, label in enumerate(specialties)],
        "locations": locations,
    }


def _loc(loc_id: int, name: str, address: str, lat: float, lng: float, net_id: int) -> dict:
    return {
        "name": name,
        "locationId": loc_id,
        "address": address,
        "lat": lat,
        "lng": lng,
        "distance": 100,
        "rating": None,
        "costRating": None,
        "network": _net(net_id),
    }


SAMPLE_RI_PROVIDERS = [
    _provider(
        1001,
        PHYSICIAN_TYPE,
        "ALEX Q EXAMPLE, MD",
        "(401) 555-0100",
        ["Family Medicine - Family Medicine"],
        [
            _loc(10, "TEST CLINIC", "100 TEST ST, PROVIDENCE, RI 02903", 41.824, -71.412, 1),
            _loc(10, "TEST CLINIC", "100 TEST ST, PROVIDENCE, RI 02903", 41.824, -71.412, 2),
        ],
    ),
    _provider(
        1002,
        PHYSICIAN_TYPE,
        "CASEY SAMPLE",
        "",
        ["Internal Medicine - Internal Medicine"],
        [
            _loc(11, "CITY OFFICE", "Cumberland, RI 02864", 41.967, -71.432, 2),
        ],
    ),
    _provider(
        2001,
        FACILITY_TYPE,
        "EXAMPLE SURGERY CENTER",
        "(401) 555-0199",
        ["Clinic/Center - Ambulatory Surgical"],
        [
            _loc(20, "EXAMPLE SURGERY CENTER", "Suite B, 200 MAIN AVE, WARWICK, RI 02886", 41.700, -71.416, 1),
        ],
    ),
]

SAMPLE_IN_PROVIDERS = [
    _provider(
        1001,
        PHYSICIAN_TYPE,
        "ALEX Q EXAMPLE, MD",
        "(317) 555-0111",
        ["Family Medicine - Family Medicine"],
        [
            _loc(30, "TEST MIDWEST CLINIC", "500 TEST PKWY STE 250A, Testville, IN 460605006", 40.000, -86.000, 1),
        ],
    ),
    _provider(
        2002,
        FACILITY_TYPE,
        "EXAMPLE URGENT CLINIC",
        "(317) 555-0122",
        ["Clinic/Center - Urgent Care"],
        [
            _loc(31, "EXAMPLE URGENT CLINIC", "N Test Rd, Indiana 46040", 39.950, -86.150, 2),
        ],
    ),
]


class _Publisher:
    """Serve synthetic Valenz Health locator responses with configurable paging and faults."""

    def __init__(self, page_limit: int = 2):
        self.page_limit = page_limit
        self.networks = list(NETWORKS_PAYLOAD)
        self.providers_by_state = {"RI": list(SAMPLE_RI_PROVIDERS), "IN": list(SAMPLE_IN_PROVIDERS)}
        self.statuses: list[int] = []
        self.requests: list[tuple[str, dict | None]] = []
        self.national_total_override: int | None = None
        self.state_total_drift = False

    def _flatten(self, providers: list[dict]) -> list[tuple[dict, dict]]:
        return [(prov, loc) for prov in providers for loc in prov["locations"]]

    def _slice_providers(self, providers: list[dict], skip: int, limit: int) -> tuple[list[dict], int]:
        flat = self._flatten(providers)[skip : skip + limit]
        provider_by_id: dict[int, dict] = {}
        for prov, loc in flat:
            if prov["id"] not in provider_by_id:
                provider_by_id[prov["id"]] = {**prov, "locations": []}
            provider_by_id[prov["id"]]["locations"].append(loc)
        return list(provider_by_id.values()), len(flat)

    def respond(self, url: str, payload: dict | None) -> bytes:
        if url == NETWORKS_URL:
            return json.dumps(self.networks).encode()
        assert url == SEARCH_URL and payload is not None
        if "state" not in payload:
            all_provs = [provider for plist in self.providers_by_state.values() for provider in plist]
            total_locs = sum(len(provider["locations"]) for provider in all_provs)
            if self.national_total_override is not None:
                total_locs = self.national_total_override
            uniq_provs = len({provider["id"] for provider in all_provs})
            sliced, loc_num = self._slice_providers(all_provs, payload["skip"], payload["limit"])
            return json.dumps(
                {"data": sliced, "locationsNumber": loc_num, "totalLength": total_locs, "totalProviders": uniq_provs}
            ).encode()
        state = payload["state"]
        provs = self.providers_by_state.get(state, [])
        total_locs = sum(len(provider["locations"]) for provider in provs)
        if self.state_total_drift and payload["skip"] > 0:
            total_locs += 1
        sliced, loc_num = self._slice_providers(provs, payload["skip"], payload["limit"])
        return json.dumps(
            {
                "data": sliced,
                "locationsNumber": loc_num,
                "totalLength": total_locs,
                "totalProviders": len({provider["id"] for provider in provs}),
            }
        ).encode()


class _Response:
    def __init__(self, status: int, body: bytes):
        self.status = status
        self.headers: dict[str, str] = {}
        self.content = self
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    async def iter_chunked(self, _size: int):
        yield self._body


class _Session:
    def __init__(self, publisher: _Publisher):
        self._publisher = publisher

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    def request(self, _method: str, url: str, *, allow_redirects: bool, json=None, **_route):
        assert allow_redirects is False
        self._publisher.requests.append((url, json))
        default_status = 200 if json is None else 201
        status = self._publisher.statuses.pop(0) if self._publisher.statuses else default_status
        return _Response(status, self._publisher.respond(url, json))


class _Binding:
    def __init__(self):
        self.deferred = []
        self.excluded = []

    def select_random_https(self, _url: str, exclude_ids=frozenset()):
        self.excluded.append(exclude_ids)
        options_by_name = {
            "proxy": "https://proxy.example",
            "proxy_auth": object(),
            "ssl": ssl.create_default_context(),
        }
        return SimpleNamespace(proxy_id=f"route-{len(exclude_ids)}", request_options=options_by_name)

    def defer(self, proxy_id: str, boundary):
        self.deferred.append((proxy_id, boundary))

    def cooldown_snapshot(self):
        return {}


async def _ignore(*_args):
    return None


@pytest.fixture
def publisher(monkeypatch):
    """Replace HTTP session, jurisdictions, page limit, and sleep for deterministic tests."""
    served = _Publisher(page_limit=2)
    monkeypatch.setattr(capture_module.aiohttp, "ClientSession", lambda **_opts: _Session(served))
    monkeypatch.setattr(capture_module.asyncio, "sleep", _ignore)
    monkeypatch.setattr(capture_module, "JURISDICTIONS", ("RI", "IN", "PR"))
    monkeypatch.setattr(capture_module, "PAGE_LIMIT", 2)
    return served


def _acquire(tmp_path, binding=None, pause=_ignore, **options):
    return capture_module.acquire_directory(
        capture_module.CapturePlan(tmp_path, 10_000.0),
        "run-valenz-1",
        binding or _Binding(),
        cancel_check=_ignore,
        progress=_ignore,
        pause=pause,
        **options,
    )


def test_parse_address_handles_all_observed_formats():
    assert parse_address("100 Test St, Testville, RI 02891") == ParsedAddress(
        "100 Test St", "", "Testville", "RI", "02891"
    )
    assert parse_address("Testville, RI 02864") == ParsedAddress("", "", "Testville", "RI", "02864")
    assert parse_address("Building A, 300 Main St, Example City, NY 12010") == ParsedAddress(
        "300 Main St", "Building A", "Example City", "NY", "12010"
    )
    assert parse_address("500 Test Pkwy STE 250A, Testville, IN 460605006") == ParsedAddress(
        "500 Test Pkwy STE 250A", "", "Testville", "IN", "46060-5006"
    )
    assert parse_address("N Test Rd, Indiana 46040", fallback_state="IN") == ParsedAddress(
        "N Test Rd", "", "", "IN", "46040"
    )
    assert parse_address("Testville, IN", fallback_state="IN") == ParsedAddress("", "", "Testville", "IN", "")


def test_parse_networks_and_search_page_validation():
    networks = parse_networks(json.dumps(NETWORKS_PAYLOAD).encode())
    assert networks == (
        NetworkSpec("1", "Valenz Access Directory", "2026-07-27T05:20:18.742Z"),
        NetworkSpec("2", "Valenz Friendly", "2026-07-27T05:20:18.742Z"),
    )
    with pytest.raises(ValenzHealthDirectoryError, match="expected_networks_missing"):
        parse_networks(json.dumps([NETWORKS_PAYLOAD[0]]).encode())
    with pytest.raises(ValenzHealthDirectoryError, match="networks_json_invalid"):
        parse_networks(b"not-json")

    page_bytes = json.dumps(
        {"data": SAMPLE_RI_PROVIDERS, "locationsNumber": 4, "totalLength": 4, "totalProviders": 3}
    ).encode()
    page = parse_search_page(page_bytes, fallback_state="RI", known_network_ids=frozenset({"1", "2"}))
    assert (page.locations_number, page.total_length, page.total_providers) == (4, 4, 3)

    bad_count = json.dumps(
        {"data": SAMPLE_RI_PROVIDERS, "locationsNumber": 99, "totalLength": 4, "totalProviders": 3}
    ).encode()
    with pytest.raises(ValenzHealthDirectoryError, match="page_locations_mismatch"):
        parse_search_page(bad_count, fallback_state="RI")

    with pytest.raises(ValenzHealthDirectoryError, match="location_network_unknown:2"):
        parse_search_page(page_bytes, fallback_state="RI", known_network_ids=frozenset({"1"}))

    body = search_payload(state="RI", skip=0, limit=100)
    assert body["state"] == "RI" and body["sortType"] == "distance" and body["limit"] == 100
    nat = search_payload(skip=0, limit=1, national=True)
    assert nat["filter"] == {"distance": 25_000} and "state" not in nat


def test_normalization_emits_networks_practitioners_and_facilities():
    networks = parse_networks(json.dumps(NETWORKS_PAYLOAD).encode())
    roster = ValenzDirectoryRoster()
    ri_page = parse_search_page(
        json.dumps({"data": SAMPLE_RI_PROVIDERS, "locationsNumber": 4, "totalLength": 4, "totalProviders": 3}).encode(),
        fallback_state="RI",
    )
    in_page = parse_search_page(
        json.dumps({"data": SAMPLE_IN_PROVIDERS, "locationsNumber": 2, "totalLength": 2, "totalProviders": 2}).encode(),
        fallback_state="IN",
    )
    roster.add_providers(ri_page.providers)
    roster.add_providers(in_page.providers)

    entries = list(roster.clinician_entries())
    # Provider 1001 appears in both RI and IN; give both offices the resolved NPI.
    npi_by_office_provider = {(oid, pid): NPI for oid, pid, _st, _fields in entries if pid == "1001"}
    directory = NormalizedValenzDirectory(roster, networks, npi_by_office_provider, org_name=ORG_NAME, urn=URN)
    resources = list(directory.iter_resources())

    orgs = [resource for resource in resources if resource["resourceType"] == "Organization"]
    net_orgs = [org for org in orgs if org["type"][0]["coding"][0]["code"] == "ntwk"]
    assert [(org["name"], org["identifier"][0]["value"]) for org in net_orgs] == [
        ("Valenz Access Directory", "1"),
        ("Valenz Friendly", "2"),
    ]
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    # Provider 1001 at RI site 10 belongs to BOTH networks 1 and 2 on one PractitionerRole.
    multi_net_roles = [role for role in roles if len(role["extension"]) == 2]
    assert len(multi_net_roles) == 1
    assert directory.practitioners_with_npi == 1
    assert directory.resource_counts == {
        "Location": 5,
        "Organization": 5,  # 1 payer + 2 networks + 2 facilities
        "OrganizationAffiliation": 2,
        "Practitioner": 2,  # 1001 (NPI-merged across RI+IN) + 1002 (unresolved)
        "PractitionerRole": 3,  # 1001@RI, 1001@IN, 1002@RI
    }


@pytest.mark.asyncio
async def test_capture_paginates_reconciles_and_replays(publisher, tmp_path):
    publisher.statuses = [500]
    binding = _Binding()
    async with _acquire(tmp_path, binding) as (capture, proof):
        await capture_module.prepare_capture(SimpleNamespace(), capture, proof, progress=_ignore, cancel_check=_ignore)
        first_resources = list(capture.iter_resources())
    # 1 networks (retried once after 500 = 2) + 1 national-count + 2 RI pages + 1 IN page + 1 PR empty = 7.
    assert len(publisher.requests) == proof["origin_requests"] == 7
    assert binding.excluded[:2] == [frozenset(), frozenset({"route-0"})]
    assert proof["national_total_locations"] == proof["state_sum_locations"] == 6
    assert proof["nonzero_jurisdictions"] == 2

    publisher.requests.clear()
    async with _acquire(tmp_path, require_retained=True) as (capture, replayed):
        await capture_module.prepare_capture(
            SimpleNamespace(), capture, replayed, progress=_ignore, cancel_check=_ignore
        )
        assert list(capture.iter_resources()) == first_resources
    assert publisher.requests == [] and replayed["raw_sha256"] == proof["raw_sha256"]


@pytest.mark.asyncio
async def test_capture_rejects_national_mismatch_and_state_drift(publisher, tmp_path):
    publisher.national_total_override = 999
    with pytest.raises(ValenzHealthDirectoryError, match="national_locations_mismatch"):
        await _acquire(tmp_path / "mismatch").__aenter__()

    publisher.national_total_override = None
    publisher.state_total_drift = True
    with pytest.raises(ValenzHealthDirectoryError, match="state_total_changed"):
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
    with pytest.raises(ValenzHealthDirectoryError, match="retained_capture_required"):
        await _acquire(tmp_path, require_retained=True).__aenter__()


def test_source_identity_is_explicit():
    row = integration.source_row(None)
    assert integration.is_source(row) and integration.is_explicit_selection([integration.SOURCE_ID])
    assert row["metadata_json"]["provider_directory_coverage_mode"] == capture_module.COVERAGE_MODE
    assert integration.endpoint_contract()["adapter"] == integration.ADAPTER_ID


@pytest.mark.asyncio
async def test_edge_guards_and_load_plan(publisher, tmp_path, monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "relative/path")
    with pytest.raises(ValenzHealthDirectoryError, match="artifact_root_invalid"):
        capture_module.load_plan()

    publisher.statuses = [500, 500, 500, 500]
    with pytest.raises(SourceProxyError, match="http_500"):
        await _acquire(tmp_path / "retry-fail").__aenter__()

    class _BadBinding(_Binding):
        def select_random_https(self, _url: str, exclude_ids=frozenset()):
            return SimpleNamespace(proxy_id="bad", request_options={"proxy": "http://plain.example"})

    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        await _acquire(tmp_path / "bad-proxy", _BadBinding()).__aenter__()


def test_blank_provider_name_falls_back_to_location_name_as_facility():
    fallback_response_by_field = {
        "data": [
            _provider(
                3001,
                PHYSICIAN_TYPE,
                " ",
                "(501) 555-0100",
                [],
                [_loc(40, "SAMPLE SURGERY CENTER", "100 Center Ave, Little Rock, AR 72201", 34.74, -92.28, 1)],
            ),
        ],
        "locationsNumber": 1,
        "totalLength": 1,
        "totalProviders": 1,
    }
    page = parse_search_page(
        json.dumps(fallback_response_by_field).encode(), fallback_state="AR", known_network_ids=frozenset({"1", "2"})
    )
    assert len(page.providers) == 1
    provider = page.providers[0]
    assert provider.provider_id == "3001"
    assert provider.provider_type == FACILITY_TYPE
    assert provider.name == "SAMPLE SURGERY CENTER"

    blank_both_by_field = {
        "data": [
            _provider(
                3002,
                PHYSICIAN_TYPE,
                " ",
                "",
                [],
                [_loc(41, " ", "100 Center Ave, Little Rock, AR 72201", 34.74, -92.28, 1)],
            ),
        ],
        "locationsNumber": 1,
        "totalLength": 1,
        "totalProviders": 1,
    }
    with pytest.raises(ValenzHealthDirectoryError, match="provider_fields_invalid"):
        parse_search_page(
            json.dumps(blank_both_by_field).encode(), fallback_state="AR", known_network_ids=frozenset({"1", "2"})
        )


@pytest.mark.parametrize(
    ("raw_name", "expected_family", "expected_given", "expected_suffix", "expected_creds"),
    [
        ("ALEX Q EXAMPLE, MD", "EXAMPLE", ["ALEX", "Q"], [], ["MD"]),
        ("MATTHEW LONG PA", "LONG", ["MATTHEW"], [], ["PA"]),
        ("JOHN LIPPMAN MD", "LIPPMAN", ["JOHN"], [], ["MD"]),
        ("SARAH JONES FNP C", "JONES", ["SARAH"], [], ["FNP C"]),
        ("EMILY STONE PSY D", "STONE", ["EMILY"], [], ["PSY D"]),
        ("ROBERT MILLER JR PA", "MILLER", ["ROBERT"], ["JR"], ["PA"]),
        ("UNKNOWN ALICE CARTER MD", "CARTER", ["ALICE"], [], ["MD"]),
        ("KARA VAN KLEY NP", "VAN KLEY", ["KARA"], [], ["NP"]),
        ("MARIA DE LA O MD", "DE LA O", ["MARIA"], [], ["MD"]),
        ("BRIAN MC CORMACK DO", "MC CORMACK", ["BRIAN"], [], ["DO"]),
        # Two-token names that collide with credentials must remain intact.
        ("JOHN DO", "DO", ["JOHN"], [], []),
        ("PA XIONG", "XIONG", ["PA"], [], []),
    ],
)
def test_parse_valenz_person_name_handles_inline_credentials_and_particles(
    raw_name, expected_family, expected_given, expected_suffix, expected_creds
):
    name_by_field, credentials = parse_valenz_person_name(raw_name)
    assert name_by_field["family"] == expected_family
    assert name_by_field["given"] == expected_given
    assert name_by_field.get("suffix", []) == expected_suffix
    assert credentials == expected_creds
