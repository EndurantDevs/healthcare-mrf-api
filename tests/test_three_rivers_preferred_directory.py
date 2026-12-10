# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check the Three Rivers Preferred import against a synthetic finder."""

import asyncio
import html
from contextlib import nullcontext
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import aiohttp
import pytest

from api import provider_directory_sources as catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_proxy as proxy
from process import provider_directory_source_selection as selection
from process import three_rivers_preferred_directory_capture as capture
from process import three_rivers_preferred_directory_contract as contract
from process import three_rivers_preferred_directory_integration as integration
from process import three_rivers_preferred_directory_normalization as normalization
from process.ext.source_http_proxy import SourceProxyUnavailable

directory = import_module("process.provider_directory_fhir")

SPECIALTIES = ("FAMILY PRACTICE", "Clinical Nurse Specialist-Oncology, Pediatrics", "HOSPITAL", "PEDIATRICS")
CITIES = ("IN - Sampleton", "OH - Exampleville")
NOTICE = "Example Group holds a group contract. The individual providers are not listed."


def _row(
    name, credentials, group, city, *, tin="12345678", phone="260-555-0100", street="1 Test Ave", effective="1/2/2025"
):
    return {
        "name": name,
        "credentials": credentials,
        "group": group,
        "city": city,
        "tin": tin,
        "phone": phone,
        "street": street,
        "effective": effective,
    }


ROWS = [
    _row("Example, Alex B", "MD, PhD, FAMILY PRACTICE", "Sample Clinic LLC", "Sampleton, IN 467011234"),
    _row("Example, Alex B", "MD, PhD, FAMILY PRACTICE", "Sample Clinic LLC", "Sampleton, IN 467011234"),
    _row(
        "Placeholder, Casey",
        "RN, Clinical Nurse Specialist-Oncology, Pediatrics",
        "Casey Placeholder PC",
        "Exampleville, OH 45801 0001",
        phone="999-999-9999",
    ),
    _row("", "PEDIATRICS", "Example Group & Co", "Sampleton, IN 46701", tin="351234567", effective="3/4/2024"),
    _row("", "FAMILY PRACTICE", "Example Group & Co", "Sampleton, IN 46701", tin="351234567", effective="2/1/2023"),
    _row("", "HOSPITAL", "Example Hospital", "Elsewhere, MI 49000", tin="381234567", phone=""),
    *(
        _row(f"Clinician, Number{index:03}", "DO, FAMILY PRACTICE", "Sample Clinic LLC", "Sampleton, IN 46701")
        for index in range(120)
    ),
]


def _render(row):
    return (
        '<div class="PageItem" data-goestolhnfacility="1" ><div class="PageItemColumn ProviderInfo" >'
        f'<div class="Name" >{row["name"]}</div><div class="Credentials" >\n {row["credentials"]} </div>'
        f'<div class="GroupAndCounty" ><span class="GroupName MobileBlock" >{html.escape(row["group"])}</span></div>'
        f'<div class="Address" ><span class="MobileBlock" >{row["street"]}<span class="MobileHide" >,</span> </span>'
        f'{row["city"]}\n</div><div class="EffectiveDate" > Effective Date: {row["effective"]} </div>'
        f'<div class="TIN" > TIN: {row["tin"]} </div></div>'
        f'<div class="PageItemColumn Phone" ><a href="tel:" ><span >{row["phone"]}</span></a></div></div>'
    )


class SyntheticFinder:
    """Serve the publisher's form and listing pages from fixture rows."""

    def __init__(self, rows=ROWS, releases=("12/03/2026", "12/03/2026")):
        self.rows, self.releases = rows, list(releases)
        self.requests = 0
        self.hidden_from_full_sweep = ()

    def _form(self):
        selects = "".join(
            f'<select id="FindAProviderForm_{field}"><option value="__placeholdervalue__">Any</option>'
            + "".join(f'<option value="{html.escape(value)}">x</option>' for value in values)
            + "</select>"
            for field, values in (("Specialty", SPECIALTIES), ("City", CITIES))
        )
        return (
            f'<div class="ProviderLastUpdatedOn">Last updated on: {self.releases.pop(0)}</div>'
            f'<div class="ProviderNetworkNote" >{NOTICE}</div>{selects}</html>'
        )

    async def get(self, url):
        """Answer one request the way the publisher's search does."""
        self.requests += 1
        query_by_name = {
            key: values[0] for key, values in parse_qs(urlsplit(url).query, keep_blank_values=True).items()
        }
        assert query_by_name["Network"] == "Three Rivers Preferred"
        if "Page" not in query_by_name:
            return self._form()
        state, _separator, city = query_by_name["City"].partition(" - ")
        matches = [row for row in self.rows if not city or row["city"].startswith(f"{city}, {state} ")]
        page_rows = matches[(int(query_by_name["Page"]) - 1) * 100 :][:100]
        if not city:
            page_rows = [row for row in page_rows if row["name"] not in self.hidden_from_full_sweep]
        items = "".join(map(_render, page_rows)) or '<div class="PageItem NoResults" >No Providers found</div>'
        return f'<div class="PaginationHeading" >\n ({len(matches)}) Results: </div>{items}</html>'


def _normalized(rows, npi_by_name=None):
    snapshot = asyncio.run(capture.capture_listings(SyntheticFinder(rows)))
    joined = normalization.directory_rows(snapshot["listings"])
    npi_by_pair = {
        (normalization._office_key(row), row["provider"]): (npi_by_name or {}).get(row["name"])
        for row in joined
        if row["name"]
    }
    resources, facts = normalization.normalize(joined, [[*pair, npi, "test"] for pair, npi in npi_by_pair.items()])
    return {(resource["resourceType"], resource["id"]): resource for resource in resources}, facts


def test_capture_reconciles_both_sweeps_and_keeps_unlisted_cities():
    """Deduplicate equal rows and report rows in a city the search form does not offer."""
    snapshot = asyncio.run(capture.capture_listings(SyntheticFinder()))
    assert snapshot["declared_rows"] == 126 and len(snapshot["listings"]) == 125
    assert snapshot["city_sweep_rows"] == 125 and snapshot["rows_outside_city_options"] == 1
    assert snapshot["release"] == "2026-12-03" and snapshot["notice"] == NOTICE
    nurse = next(listing for listing in snapshot["listings"] if listing.name == "Placeholder, Casey")
    assert nurse.credentials == "RN" and nurse.specialty == SPECIALTIES[1]
    assert nurse.tin == "012345678" and nurse.phone == ""
    assert contract.split_city_line(nurse.city_line) == ("Exampleville", "OH", "45801-0001")


def test_capture_fails_closed_on_incomplete_evidence():
    """Reject a short listing, a row missing from the full sweep, and a release change."""
    short = SyntheticFinder()
    short.hidden_from_full_sweep = ("Placeholder, Casey",)
    with pytest.raises(ValueError, match="listing_incomplete"):
        asyncio.run(capture.capture_listings(short))
    with pytest.raises(ValueError, match="release_changed"):
        asyncio.run(capture.capture_listings(SyntheticFinder(releases=("12/03/2026", "12/10/2026"))))
    listings = [contract.Listing(name, "", "X", "G", "", "S", "Sampleton, IN 46701", "", "") for name in "ab"]
    with pytest.raises(ValueError, match="sweeps_differ"):
        capture._reconciled(listings[:1] * 2, listings, CITIES)
    with pytest.raises(ValueError, match="sweeps_differ"):
        capture._reconciled(listings, listings[:1], CITIES)
    with pytest.raises(ValueError, match="listing_invalid"):
        contract.parse_listings("<html>maintenance</html>", SPECIALTIES)


def test_group_contracts_stay_at_organization_level():
    """Publish a group row as a network affiliation without inferring any clinician."""
    resource_by_key, facts = _normalized(ROWS[:6])
    affiliations = [
        resource for (family, _id), resource in resource_by_key.items() if family == "OrganizationAffiliation"
    ]
    assert facts["group_level_rows"] == 3 and facts["group_level_organizations"] == len(affiliations) == 2
    group = next(entry for entry in affiliations if len(entry["specialty"]) == 2)
    assert group["period"] == {"start": "2023-02-01"}
    assert group["network"] == [{"reference": f"Organization/{normalization.NETWORK_ORG_ID}"}]
    organization = resource_by_key["Organization", group["participatingOrganization"]["reference"].split("/")[1]]
    assert organization["name"] == "Example Group & Co" and organization["identifier"][0]["value"] == "351234567"
    roles = [resource for (family, _id), resource in resource_by_key.items() if family == "PractitionerRole"]
    assert len(roles) == 2
    assert all(role["organization"]["reference"] != group["participatingOrganization"]["reference"] for role in roles)
    type_by_name = {
        resource["name"]: resource["type"][0]["coding"][0]["code"]
        for (family, _id), resource in resource_by_key.items()
        if family == "Organization"
    }
    assert type_by_name["Example Hospital"] == "fac" and type_by_name["Example Group & Co"] == "prvgrp"
    assert type_by_name["Three Rivers Preferred"] == "ntwk" and type_by_name["MedPartners"] == "payer"


def test_clinicians_carry_resolved_npis_and_personal_tax_ids_are_withheld():
    """Emit an NPI only when resolved and no tax ID for a practice named after its clinician."""
    resource_by_key, facts = _normalized(ROWS[:6], {"Example, Alex B": "1234567893"})
    practitioner = resource_by_key["Practitioner", "three-rivers-preferred-npi-1234567893"]
    assert practitioner["name"] == [{"family": "Example", "given": ["Alex", "B"]}]
    assert [entry["code"]["text"] for entry in practitioner["qualification"]] == ["MD", "PhD"]
    assert facts["resource_counts"]["Practitioner"] == 2 and facts["practitioners_with_npi"] == 1
    solo = next(resource for resource in resource_by_key.values() if resource.get("name") == "Casey Placeholder PC")
    assert "identifier" not in solo or solo["resourceType"] == "Location"
    role = next(
        resource
        for resource in resource_by_key.values()
        if resource.get("practitioner") == {"reference": f"Practitioner/{practitioner['id']}"}
    )
    assert role["specialty"][0]["coding"][0]["code"] == "207Q00000X"
    assert role["period"] == {"start": "2025-01-02"}
    assert role["extension"][0]["valueReference"]["reference"] == f"Organization/{normalization.NETWORK_ORG_ID}"


class _Response:
    def __init__(self, status, body="", headers=None):
        self.status, self.headers = status, headers or {}
        self.content = SimpleNamespace(iter_chunked=lambda _size: self._chunks(body.encode("utf-8")))

    async def _chunks(self, body):
        yield body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return False


class _Binding:
    """Record route choices and cooldowns without network access."""

    def __init__(self):
        self.cursors, self.deferred = [], []

    def select(self, _url, cursor):
        """Give every attempt its own route."""
        self.cursors.append(cursor)
        return SimpleNamespace(
            proxy_id=f"route-{len(self.cursors)}", request_options={"proxy": "https://proxy.example", "ssl": True}
        )

    def defer(self, proxy_id, _boundary):
        """Remember the delayed route."""
        self.deferred.append(proxy_id)

    def cooldown_snapshot(self):
        """Return an empty diagnostic snapshot."""
        return {}


def _transport(outcomes, binding):
    replies = iter(outcomes)

    def send(_url, *, allow_redirects, proxy, ssl):
        assert allow_redirects is False and proxy and ssl
        reply = next(replies)
        if isinstance(reply, Exception):
            raise reply
        return reply

    return capture._Finder(
        SimpleNamespace(get=send), binding, pause=AsyncMock(), progress=AsyncMock(), cancel_check=AsyncMock()
    )


def test_transport_rotates_failed_routes_and_stops_on_denials(monkeypatch):
    """Retry transport failures and publisher delays, and stop when access is denied."""
    monkeypatch.setattr(capture.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(capture, "_REQUEST_INTERVAL_SECONDS", 0.0)
    monkeypatch.setattr(capture, "retry_delay", lambda header: float(header) / 1000)
    binding = _Binding()
    finder = _transport(
        [
            aiohttp.ClientConnectionError(),
            TimeoutError(),
            _Response(429, headers={"Retry-After": "1"}),
            _Response(200, "ok"),
        ],
        binding,
    )
    assert asyncio.run(finder.get("https://finder.example")) == "ok"
    assert binding.deferred == ["route-1", "route-2", "route-3"] and len(set(binding.cursors)) == 4
    for outcomes, code in (([_Response(403)] * 3, "access_denied"), ([_Response(302)], "response_status_invalid")):
        with pytest.raises(ValueError, match=code):
            asyncio.run(_transport(outcomes, _Binding()).get("https://finder.example"))


def test_transport_waits_for_a_cooling_route(monkeypatch):
    """Wait for a free proxy route without using up attempts, and fail when no route can ever serve the source."""
    monkeypatch.setattr(capture.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(capture, "_REQUEST_INTERVAL_SECONDS", 0.0)
    binding = _Binding()
    select, boundaries = binding.select, [capture._boundary(-1)] * capture._MAX_ATTEMPTS

    def select_when_free(url, cursor):
        if boundaries:
            raise SourceProxyUnavailable(boundaries.pop())
        return select(url, cursor)

    binding.select = select_when_free
    finder = _transport([TimeoutError()] * (capture._MAX_ATTEMPTS - 1) + [_Response(200, "ok")], binding)
    assert asyncio.run(finder.get("https://finder.example")) == "ok"
    assert finder.requests == finder.pause.await_count == capture._MAX_ATTEMPTS
    boundaries.append(None)
    with pytest.raises(SourceProxyUnavailable):
        asyncio.run(_transport([], binding).get("https://finder.example"))


def test_an_oversized_listing_stops_before_its_pages_are_read(monkeypatch):
    """Reject a declared total above the request budget after the first page."""
    monkeypatch.setattr(capture, "parse_listings", lambda *_args: (capture.MAX_REQUESTS * capture.PAGE_SIZE + 1, []))
    finder = SimpleNamespace(get=AsyncMock())
    with pytest.raises(ValueError, match="request_budget_exceeded"):
        asyncio.run(capture._read_listing(finder, SPECIALTIES, ""))
    assert finder.get.await_count == 1


def test_one_resolved_office_identifies_the_clinician_everywhere():
    """Share one NPI across a clinician's offices, but never choose between several candidates."""
    second_office = _row(
        "Example, Alex B", "MD, FAMILY PRACTICE", "Sample Clinic LLC", "Sampleton, IN 46701", street="2 Test Ave"
    )
    rows = normalization.directory_rows(
        contract.Listing(
            row["name"], "MD", "FAMILY PRACTICE", row["group"], "012345678", row["street"], row["city"], "", ""
        )
        for row in (ROWS[0], second_office)
    )
    offices = [(normalization._office_key(row), row["provider"]) for row in rows]
    for second_match, practitioners, with_npi in (
        ((None, "unmatched"), 1, 1),
        (("1003000126", "tier_1"), 1, 0),
        ((None, "ambiguous"), 2, 1),
        ((None, "ambiguous_cross_surname"), 2, 1),
    ):
        resources, facts = normalization.normalize(
            rows, [[*offices[0], "1234567893", "tier_1"], [*offices[1], *second_match]]
        )
        assert facts["resource_counts"]["Practitioner"] == practitioners
        assert facts["practitioners_with_npi"] == with_npi
        assert facts["resource_counts"]["PractitionerRole"] == 2


def test_clinicians_without_a_tax_id_stay_separate_per_practice():
    """Never merge two practices' clinicians on a name alone."""
    rows = normalization.directory_rows(
        contract.Listing("Example, Alex", "MD", "X", group, "", "1 Test Ave", "Sampleton, IN 46701", "", "")
        for group in ("Sample Clinic", "Other Clinic")
    )
    assert rows[0]["provider"] != rows[1]["provider"]


def _source_record(retry_of_run_id=None):
    checkpoint = SimpleNamespace(
        dataset_id="candidate", acquisition_root_run_id="root-1", retry_of_run_id=retry_of_run_id
    )
    return {
        **integration.source_row(None),
        "_semantic_projection_as_of": "2026-12-10",
        "_endpoint_dataset_id": "candidate",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "contract",
    }


@pytest.mark.asyncio
async def test_import_writes_every_resource_and_replays_a_retry(monkeypatch, tmp_path):
    """Write the parsed candidate once captured, and serve a retry from retained evidence."""
    finder = SyntheticFinder()
    binding = _Binding()
    scope = SimpleNamespace(bindings={integration.SOURCE_ID: binding}, credentials={}, record_destination_hold=None)
    monkeypatch.setattr(proxy, "current_run", lambda: scope)
    monkeypatch.setattr(capture, "load_plan", lambda: tmp_path)
    monkeypatch.setattr(capture, "candidate_write_scope", lambda _database: nullcontext())
    monkeypatch.setattr(capture, "_Finder", lambda *_args, **_options: finder)
    finder_requests = []

    async def run(retry_of_run_id=None):
        written_rows = []

        async def persist(_model, parsed_rows):
            written_rows.extend(parsed_rows)
            return len(parsed_rows)

        result = await integration.import_group(
            directory,
            _source_record(retry_of_run_id),
            run_id="run-1",
            persist=persist,
            progress_callback=AsyncMock(),
            cancel_check=AsyncMock(),
        )
        finder_requests.append(finder.requests)
        return result, sorted(row["resource_id"] for row in written_rows)

    with pytest.raises(ValueError, match="retained_capture_required"):
        await run("missing-run")
    (source_ids, diagnostics, counts, *_rest), first_ids = await run()
    assert source_ids == [integration.SOURCE_ID] and sum(counts.values()) == len(first_ids)
    assert counts["Practitioner"] == 122 and counts["OrganizationAffiliation"] == 2
    proof = diagnostics["Practitioner"]["three-rivers-preferred_capture"]
    assert proof["coverage_mode"] == contract.COVERAGE_MODE and proof["notice"] == NOTICE
    _result, retried_ids = await run("run-1")
    assert retried_ids == first_ids and finder_requests[0] == finder_requests[1]


def test_source_is_registered_with_its_scope_label(monkeypatch):
    """Offer the source only with a proxy route and keep its coverage warning visible."""
    record = integration.source_row(None)
    assert record["metadata_json"]["provider_directory_coverage_mode"] == contract.COVERAGE_MODE
    identity = (integration.SOURCE_ID, integration.ENDPOINT_SCOPE)
    monkeypatch.setattr(catalog, "has_fresh_source_route", lambda *scope: scope == identity)
    entries = [
        entry
        for entry in catalog.provider_directory_source_catalog()["items"]
        if entry["source_ids"] == [integration.SOURCE_ID]
    ]
    assert len(entries) == 1 and entries[0]["owner_id"] == "three-rivers-preferred"
    assert "group level" in entries[0]["coverage_warning"]
    assert selection.requested_directory_adapter([integration.SOURCE_ID], None, None) is integration
    assert selection.search_directory_adapter(record) is integration
    checkpoint = SimpleNamespace(
        source_ids=(integration.SOURCE_ID,), canonical_api_base=integration.ENDPOINT_SCOPE, retry_of_run_id="run-1"
    )
    assert failure_control.retry_locator(checkpoint) is capture
