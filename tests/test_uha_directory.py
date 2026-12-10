# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise the UHA directory import against a synthetic publisher."""

import io
import json
import zipfile
from contextlib import asynccontextmanager
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as selection
from process import uha_directory_capture as capture_module
from process import uha_directory_integration as uha
from process.ext.source_http_proxy import POLICY_ENV, POOL_ENV, SourceProxyConfig

directory = import_module("process.provider_directory_fhir")
MRF = f"{uha.ENDPOINT_SCOPE}/mrf/"
ARCHIVES = [f"{MRF}2026-12-01_uha_in-network-rates_{name}.zip" for name in ("cpt_1_of_2", "rc_2_of_2")]
NPIS = ("1234567893", "1999999992", "1000000004")


def _entry(number, island, **changes):
    return {
        "provid": f"TEST{number:06d}",
        "profdesig": "MD",
        "provfullname": f"EXAMPLE{number}, TAYLOR, MD",
        "lastname": f"EXAMPLE{number}",
        "firstname": "TAYLOR",
        "address1": f"{number} SAMPLE ST",
        "address2": "\0",
        "phycity": "HONOLULU",
        "phystate": "HI",
        "zip": "96813",
        "phone": "808-555-0100",
        "datestamp": "20261209",
        "accept": "Y",
        "pcp": "N",
        "sex": "F",
        "island": island,
        "specs": "::FAMILY PRACTICE::",
        "languages": "::ILOCANO::HAWAIIAN::",
        **changes,
    }


def _archive(npis, network="UHA Participating Providers"):
    output = io.BytesIO()
    reference_by_field = {"network_name": [network], "provider_groups": [{"npi": [int(npi) for npi in npis]}]}
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("rates.json", json.dumps({"provider_references": [reference_by_field], "in_network": []}))
    return output.getvalue()


class Publisher:
    """Serve the directory pages and rates files of one synthetic publisher."""

    def __init__(self):
        self.entries_by_island = {
            island: [_entry(100 * position + number, island) for number in range(60 if island == "OAHU" else 2)]
            for position, island in enumerate(capture_module._ISLANDS)
        }
        self.entries_by_island["LANAI"][1].update(
            provfullname="SAMPLE CLINIC", lastname="SAMPLE CLINIC", firstname="\0"
        )
        self.archives = dict(zip(ARCHIVES, (_archive(NPIS[:2]), _archive(NPIS[1:])), strict=True))
        self.denials = 0
        self.requested = []

    def __call__(self, url):
        """Return the status, headers and body for one request."""
        self.requested.append(url)
        if self.denials:
            self.denials -= 1
            return 403, {"Retry-After": "1"}, b""
        if url == MRF:
            return 302, {"Location": "http://app.uhahealth.com/mrf/2026-12-01_uha_index.json"}, b""
        if url.endswith("_uha_index.json"):
            files = [{"location": location} for location in self.archives]
            plans = [{"plan_id": "00000HI0010001"}]
            return (
                200,
                {},
                json.dumps({"reporting_structure": [{"reporting_plans": plans, "in_network_files": files}]}).encode(),
            )
        if url in self.archives:
            return 200, {}, self.archives[url]
        query = parse_qs(urlsplit(url).query)
        names = query.get("lastname", [])
        return 200, {}, json.dumps(self.page(query["island[]"][0], int(query["page"][0]), *names)).encode()

    def page(self, island, number, name=None):
        """Serve page 1 for a page past the end, as the publisher does."""
        entries = [entry for entry in self.entries_by_island[island] if name in (None, entry["lastname"])]
        pages = -(-len(entries) // 50)
        number = number if number <= pages else 1
        paging_by_field = {"results": len(entries), "pageCount": pages, "limit": 50, "currPage": str(number)}
        return {"providers": entries[50 * number - 50 : 50 * number], "pagination": paging_by_field}

    @asynccontextmanager
    async def get(self, url, *, allow_redirects, proxy, **_options):
        """Imitate the session's GET through a proxy."""
        assert allow_redirects is False and urlsplit(proxy).hostname == "proxy.example"
        status, headers, body = self(url)

        async def chunks(size):
            for start in range(0, len(body), size):
                yield body[start : start + size]

        yield SimpleNamespace(status=status, headers=headers, content=SimpleNamespace(iter_chunked=chunks))


@pytest.fixture
def publisher(monkeypatch):
    """Connect the importer to a synthetic publisher through the real proxy policy."""
    served = Publisher()

    @asynccontextmanager
    async def session(**_options):
        yield served

    monkeypatch.setattr(capture_module.aiohttp, "ClientSession", session)
    monkeypatch.setattr(capture_module, "_MIN_CONTRACTED_NPIS", 3)
    monkeypatch.setattr(capture_module._Client, "_wait", AsyncMock())
    rule_by_field = {"source_id": uha.SOURCE_ID, "endpoint_scope": uha.ENDPOINT_SCOPE, "use_proxy": True}
    routes = [
        {"id": f"route-{port}", "url": f"https://user:synthetic@proxy.example:{port}"} for port in range(8401, 8409)
    ]
    monkeypatch.setenv(POLICY_ENV, json.dumps({"version": 1, "revision": "policy-1", "sources": [rule_by_field]}))
    monkeypatch.setenv(POOL_ENV, json.dumps({"version": 1, "revision": "pool-1", "proxies": routes}))
    served.binding = SourceProxyConfig.from_environment().bind(uha.SOURCE_ID, uha.ENDPOINT_SCOPE)
    return served


def _acquire(publisher, root, *, require_retained=False):
    return capture_module.acquire_directory(
        root,
        "root-1",
        publisher.binding,
        cancel_check=AsyncMock(),
        progress=AsyncMock(),
        pause=AsyncMock(),
        require_retained=require_retained,
    )


@pytest.mark.asyncio
async def test_capture_is_complete_and_reused_by_a_retry(publisher, tmp_path):
    """Fetch every page and rates file once, through another route after a denial."""
    publisher.denials = 2
    async with _acquire(publisher, tmp_path) as (capture, proof):
        assert len(capture.rows()) == 70
        assert capture.contracted() == set(NPIS)
    assert proof["rows_by_island"] == {"OAHU": 60, **dict.fromkeys(capture_module._ISLANDS[1:], 2)}
    assert proof["rates"]["plan_ids"] == ["00000HI0010001"] and proof["rates"]["files"] == 2
    assert proof["origin_requests"] == len(publisher.requested) == 13

    publisher.requested.clear()
    async with _acquire(publisher, tmp_path, require_retained=True) as (capture, _proof):
        assert len(capture.rows()) == 70
    assert publisher.requested == []


@pytest.mark.asyncio
async def test_capture_starts_again_when_the_publisher_replaces_its_snapshot(publisher, tmp_path, monkeypatch):
    """Never join rows from two daily snapshots."""
    original = Publisher.page

    def page(self, island, number):
        if island == "HAWAII" and self.entries_by_island["OAHU"][0]["datestamp"] == "20261209":
            for entries in self.entries_by_island.values():
                for entry in entries:
                    entry.update(datestamp="20261210", address1="1 NEW ST")
        return original(self, island, number)

    monkeypatch.setattr(Publisher, "page", page)
    async with _acquire(publisher, tmp_path) as (capture, _proof):
        assert {row["line1"] for row in capture.rows()} == {"1 NEW ST"}


@pytest.mark.asyncio
async def test_capture_finds_the_row_that_unstable_paging_hides(publisher, tmp_path, monkeypatch):
    """Search for the repeated name when equal names swap places between two pages."""
    original = Publisher.page
    last_shown, hidden = publisher.entries_by_island["OAHU"][49:51]
    hidden["lastname"] = last_shown["lastname"]

    def page(self, island, number, *name):
        body = original(self, island, number, *name)
        if island == "OAHU" and not name:
            body["providers"] = [last_shown if entry is hidden else entry for entry in body["providers"]]
        return body

    monkeypatch.setattr(Publisher, "page", page)
    async with _acquire(publisher, tmp_path) as (capture, proof):
        assert hidden["provid"] in {row["id"] for row in capture.rows()}
    assert proof["rows_by_island"]["OAHU"] == 60
    assert sum("OAHU" in url for url in publisher.requested) == 3


@pytest.mark.asyncio
async def test_capture_rejects_a_repeated_row(publisher, tmp_path):
    """Compare distinct rows with the publisher's total, so a repeated row is not complete."""
    publisher.entries_by_island["MAUI"][1] = publisher.entries_by_island["MAUI"][0]
    with pytest.raises(ValueError, match="uha_directory_island_incomplete"):
        async with _acquire(publisher, tmp_path):
            pytest.fail("the capture must not complete")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "archive, error",
    [(_archive(NPIS, "Another Network"), "network_scope_changed"), (_archive(NPIS[:1]), "contracted_list_short")],
)
async def test_capture_rejects_an_unexpected_contracted_list(publisher, tmp_path, archive, error):
    """Fail when the publisher names another network or the list is too short for the match gate."""
    publisher.archives = {ARCHIVES[0]: archive}
    with pytest.raises(ValueError, match=f"uha_directory_{error}"):
        async with _acquire(publisher, tmp_path):
            pytest.fail("the capture must not complete")


@pytest.mark.asyncio
async def test_denied_requests_and_a_missing_capture_fail(publisher, tmp_path):
    """Stop after bounded denials, and never refetch for a retry that has no capture."""
    with pytest.raises(ValueError, match="uha_directory_retained_capture_required"):
        async with _acquire(publisher, tmp_path, require_retained=True):
            pytest.fail("the capture must not complete")
    publisher.denials = 100
    with pytest.raises(ValueError, match="uha_directory_retry_exhausted"):
        async with _acquire(publisher, tmp_path):
            pytest.fail("the capture must not complete")
    assert len(publisher.requested) == 8


def test_page_past_the_end_is_rejected():
    """Refuse page 1 when the importer asked for another page."""
    raw = json.dumps(Publisher().page("LANAI", 2))
    assert capture_module._directory_page(raw, "LANAI", 1)[0] == 2
    with pytest.raises(ValueError, match="uha_directory_page_invalid"):
        capture_module._directory_page(raw, "LANAI", 2)


def _rows(*changes):
    return [
        capture_module._provider_row(_entry(number, "OAHU", **change), "OAHU") for number, change in enumerate(changes)
    ]


@pytest.mark.asyncio
async def test_weak_matches_need_the_contracted_list(monkeypatch):
    """Accept office-level matches alone, and ZIP or state matches only for contracted NPIs."""
    rows = _rows(*[{}] * 7, {"firstname": "\0"})
    tiers = ["tier_1a_address_key", "tier_2a_phone", "tier_2b_zip5", "tier_3_state_unique"]
    matches = [(NPIS[0], tier) for tier in tiers] + [
        (NPIS[1], tiers[2]),
        (NPIS[0], "tier_1a_surname_typo"),
        (None, "ambiguous"),
    ]
    monkeypatch.setattr(capture_module, "load_medical_reference_index_from_db", AsyncMock())
    monkeypatch.setattr(
        capture_module,
        "resolve_medical_clinicians_from_index",
        lambda _offices, entries, *_: [
            (entry[0], entry[1], *match) for entry, match in zip(entries, matches, strict=True)
        ],
    )
    accepted, summary = await capture_module._match_npis(directory, rows, {NPIS[0]}, AsyncMock())
    assert accepted == {row["id"]: NPIS[0] for row in rows[:4]}
    assert summary["clinician_rows"] == 7 and summary["matched_rows"] == 4
    assert summary["tiers"]["rejected_tier_2b_zip5"] == summary["tiers"]["rejected_tier_1a_surname_typo"] == 1

    with pytest.raises(ValueError, match="uha_directory_npi_match_share_low"):
        await capture_module._match_npis(directory, rows, set(), AsyncMock())


def test_resources_keep_unmatched_rows_and_one_network():
    """Join one person's locations by NPI, and keep only the publisher's identifier without one."""
    rows = _rows({}, {"languages": "\0", "accept": "N", "pcp": "Y"}, {"address1": "\0"}, {"firstname": "\0"})
    resources = list(capture_module.build_resources(rows, {rows[0]["id"]: NPIS[0], rows[1]["id"]: NPIS[0]}))
    by_id = {resource["id"]: resource for resource in resources}
    practitioners = [resource for resource in resources if resource["resourceType"] == "Practitioner"]
    assert [[entry["value"] for entry in person["identifier"]] for person in practitioners] == [
        [NPIS[0], "TEST000000", "TEST000001"],
        ["TEST000002"],
    ]
    assert practitioners[0]["communication"] == [{"text": "HAWAIIAN"}, {"text": "ILOCANO"}]
    networks = [
        resource for resource in resources if resource.get("type", [{}])[0].get("coding", [{}])[0].get("code") == "ntwk"
    ]
    assert [network["name"] for network in networks] == ["UHA Participating Providers"]
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    assert [len(role["extension"]) for role in roles] == [2, 1, 2]
    assert [role.get("code") for role in roles] == [None, [{"text": "Primary Care Provider"}], None]
    unplaced = by_id[roles[2]["location"][0]["reference"].removeprefix("Location/")]
    assert unplaced["address"] == {"city": "HONOLULU", "state": "HI", "postalCode": "96813"}
    facility = by_id["uha-facility-test000003"]
    assert facility["identifier"] == [{"system": "urn:university-health-alliance:provider-id", "value": "TEST000003"}]
    affiliation = by_id["uha-affiliation-test000003"]
    assert affiliation["network"] == [{"reference": "Organization/uha-participating-providers"}]


def test_catalog_selection_and_worker_admission(monkeypatch):
    """Register the source for selection, retry recovery and proxy-only workers."""
    source_ids = [uha.SOURCE_ID]
    monkeypatch.setattr(catalog, "has_fresh_source_route", lambda *route: route == (uha.SOURCE_ID, uha.ENDPOINT_SCOPE))
    entries = [
        item for item in catalog.provider_directory_source_catalog()["items"] if item["source_ids"] == source_ids
    ]
    assert len(entries) == 1 and entries[0]["runnable"] and entries[0]["resources"] == list(uha.RESOURCE_TYPES)
    assert selection.requested_directory_adapter(source_ids, None, None) is uha
    assert selection.search_directory_adapter(uha.source_row(None)) is uha
    assert directory._endpoint_dataset_expected_resources([uha.source_row(None)]) == uha.RESOURCE_TYPES
    checkpoint = SimpleNamespace(
        source_ids=(uha.SOURCE_ID,), canonical_api_base=uha.ENDPOINT_SCOPE, retry_of_run_id="previous-run"
    )
    assert failure_control.retry_locator(checkpoint) is uha.capture

    task_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": uha.ENDPOINT_SCOPE,
        "probe": False,
        "import_resources": True,
    }
    with pytest.raises(ValueError, match="worker_proxy_route_required"):
        worker._require_selected_directory_route(task_by_field, {}, SimpleNamespace(use_proxy=lambda *_: False))
    worker._require_selected_directory_route(
        task_by_field, {}, SimpleNamespace(use_proxy=lambda *route: route == (uha.SOURCE_ID, uha.ENDPOINT_SCOPE))
    )


@pytest.mark.asyncio
async def test_import_copies_the_staged_resources(publisher, tmp_path, monkeypatch):
    """Run capture, matching and projection into the ordinary candidate writer."""
    copied_ids = []

    async def persist(_model, rows):
        copied_ids.extend(row["resource_id"] for row in rows)
        return len(rows)

    @asynccontextmanager
    async def write_scope(_db):
        yield

    def resolve(_offices, entries, *_):
        return [(entry[0], entry[1], NPIS[0], "tier_1a_address_key") for entry in entries]

    monkeypatch.setattr(uha.capture, "load_search_plan", lambda: tmp_path)
    monkeypatch.setattr(uha.capture, "candidate_write_scope", write_scope)
    monkeypatch.setattr(uha.capture, "load_medical_reference_index_from_db", AsyncMock())
    monkeypatch.setattr(uha.capture, "resolve_medical_clinicians_from_index", resolve)
    scope = SimpleNamespace(
        bindings={uha.SOURCE_ID: publisher.binding}, credentials={}, record_destination_hold=lambda *_: None
    )
    monkeypatch.setattr(source_proxy, "current_run", lambda: scope)
    checkpoint = SimpleNamespace(dataset_id="candidate", acquisition_root_run_id="root-1", retry_of_run_id=None)
    source_by_field = {
        **uha.source_row(None),
        "_semantic_projection_as_of": "2026-12-10",
        "_endpoint_dataset_id": "candidate",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "test-contract",
    }
    summary = await uha.import_group(
        directory,
        source_by_field,
        run_id="run-1",
        persist=persist,
        progress_callback=AsyncMock(),
        cancel_check=AsyncMock(),
    )
    assert summary[2] == {
        "Location": 70,
        "Organization": 3,
        "OrganizationAffiliation": 1,
        "Practitioner": 1,
        "PractitionerRole": 69,
    }
    assert len(copied_ids) == len(set(copied_ids)) == 144
