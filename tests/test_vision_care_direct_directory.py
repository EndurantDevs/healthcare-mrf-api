# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise the Vision Care Direct importer with synthetic offices and doctors."""

import json
import ssl
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as selection
from process import vision_care_direct_directory_capture as capture_mod
from process import vision_care_direct_directory_contract as contract
from process import vision_care_direct_directory_integration as integration
from process import vision_care_direct_directory_normalization as normalization

SourceError = contract.VisionCareDirectDirectoryError
NPI_A, NPI_B = "1234567893", "1003000126"


def _row(office_id, city, state="KS", *, plus=None, postal_code="67202", lat=37.5, lon=-97.5):
    contact = f"{office_id} Main St|{city}, {state} {postal_code}|316.555.0100"
    return [office_id, f"Example  Eyecare {office_id}", contact, "", plus, False, False, "", lat, lon, -1]


def _jsonp(value):
    return f"cb( {json.dumps(value)} )".encode()


class _Publisher:
    """Answer searches like the live service: city prefix, exact state, and a row limit."""

    def __init__(self, rows, *, row_limit=500):
        self.rows_by_id = {row[0]: row for row in rows}
        self.row_limit = row_limit
        self.detail_ids = []
        self.failing_ids = set()
        self.unlisted_by_city = set()

    async def search(self, *, city="", state=""):
        """Return matching rows up to the row limit."""
        offices = [(row, contract.parse_office(row)) for row in self.rows_by_id.values()]
        matches = [
            row
            for row, office in offices
            if row[2].split("|")[1].lower().startswith(city.lower())
            and state in ("", office.listed_state)
            and not (city and office.office_id in self.unlisted_by_city)
        ]
        return {row[0]: row for row in matches[: self.row_limit]}

    async def details(self, office_id):
        """Return one doctor per office, or the exhausted-retry error of a removed office."""
        self.detail_ids.append(office_id)
        if office_id in self.failing_ids:
            raise SourceError(f"{contract.PREFIX}_retry_exhausted")
        return {"services": ["2", "3"], "doctors": [[7, "Ann Example, O.D."]]}

    def transport_snapshot(self):
        """Report no transport counters."""
        return {}


def test_parsers_accept_the_published_shape_and_reject_damaged_responses():
    """Keep offices with a blank Puerto Rico state or a mistyped ZIP and refuse truncated or duplicated rows."""
    published_rows = [
        _row(1, "L&#39;Anse", "MI", plus="All labs"),
        _row(2, "San Juan", "", postal_code="00920-1715"),
        _row(3, "Example City", "IN", postal_code="416256"),
    ]
    rows_by_id = contract.parse_search(_jsonp(published_rows))
    first = contract.parse_office(rows_by_id[1])
    second = contract.parse_office(rows_by_id[2])
    assert (first.city, first.state, first.is_plus, first.name) == ("L'Anse", "MI", True, "Example Eyecare 1")
    assert (second.city, second.listed_state, second.state, second.is_plus) == ("San Juan", "", "PR", False)
    assert second.postal_code == "00920-1715" and second.lines == ("2 Main St",)
    mistyped = contract.parse_office(rows_by_id[3])
    assert (mistyped.city, mistyped.state, mistyped.postal_code) == ("Example City", "IN", "")

    assert contract.parse_details(_jsonp({"Services": "2|3", "Doctors": [[7, "Ann  Example, O.D.", None]]})) == {
        "services": ["2", "3"],
        "doctors": [[7, "Ann Example, O.D."]],
    }
    for parse, body in (
        (contract.parse_search, _jsonp([_row(1, "Derby")])[:-3]),
        (contract.parse_search, _jsonp([_row(1, "Derby"), _row(1, "Derby")])),
        (contract.parse_search, _jsonp([_row(1, "Derby")[:-1]])),
        (contract.parse_search, b"<html>error</html>"),
        (contract.parse_details, _jsonp({"Services": "2", "Doctors": [["7", "Ann Example, O.D."]]})),
    ):
        with pytest.raises(SourceError):
            parse(body)


@pytest.mark.asyncio
async def test_full_city_windows_are_split_and_checked_by_state(monkeypatch):
    """Find every office behind the row limit and fail when the state search knows an office we missed."""
    monkeypatch.setattr(capture_mod, "SERVER_MAX_ROWS", 3)
    cities = ["Salina", "Seneca", "St. Marys", "Stafford", "Derby", "L'Anse", " Sedan"]
    rows = [_row(number, city, "KS" if number % 2 else "MI") for number, city in enumerate(cities, 1)]
    publisher = _Publisher(rows, row_limit=3)
    assert (await capture_mod.list_offices(publisher)).keys() == set(range(1, 8))

    publisher.unlisted_by_city = {5}
    with pytest.raises(SourceError, match="state_check_mismatch"):
        await capture_mod.list_offices(publisher)

    same_city = _Publisher([_row(number, "Derby") for number in range(1, 5)], row_limit=3)
    with pytest.raises(SourceError, match="city_window_incomplete"):
        await capture_mod.list_offices(same_city)


@pytest.mark.asyncio
async def test_retry_resumes_missing_offices_and_drops_removed_ones(monkeypatch, tmp_path):
    """Stop on an office that still exists, then finish the same capture without repeating finished work."""
    publisher = _Publisher([_row(1, "Derby", plus="All labs"), _row(2, "Salina"), _row(3, "Seneca")])
    publisher.failing_ids = {3}
    monkeypatch.setattr(capture_mod, "MAX_CONCURRENCY", 1)
    monkeypatch.setattr(capture_mod, "VisionCareDirectHTTP", lambda *_args, **_options: publisher)

    def acquire(root_run_id, *, require_retained):
        return capture_mod.acquire_directory(
            tmp_path,
            root_run_id,
            object(),
            cancel_check=AsyncMock(),
            progress=AsyncMock(),
            pause=AsyncMock(),
            require_retained=require_retained,
        )

    with pytest.raises(SourceError, match="retained_capture_required"):
        async with acquire("root-1", require_retained=True):
            pytest.fail("a retry without a saved capture must not start")
    with pytest.raises(SourceError, match="retry_exhausted"):
        async with acquire("root-1", require_retained=False):
            pytest.fail("an incomplete capture must not be published")
    assert publisher.detail_ids == [1, 2, 3]

    del publisher.rows_by_id[3]
    async with acquire("root-1", require_retained=True) as (capture, proof_by_field):
        assert publisher.detail_ids == [1, 2, 3, 3]
        assert proof_by_field["offices_listed"] == 3
        monkeypatch.setattr(capture_mod, "compute_office_address_keys", lambda offices: dict.fromkeys(offices))
        monkeypatch.setattr(capture_mod, "load_reference_index_from_db", AsyncMock())
        monkeypatch.setattr(
            capture_mod,
            "resolve_clinicians_from_reference_index",
            lambda _offices, entries, *_: [(entry[0], entry[1], NPI_A, "tier_1a_address_key") for entry in entries],
        )
        await capture_mod.prepare_capture(None, capture, proof_by_field, progress=AsyncMock(), cancel_check=AsyncMock())
        written_ids = [resource["id"] for resource in capture.iter_resources()]
    assert proof_by_field["resource_counts"] == {
        "Location": 2,
        "Organization": 4,
        "OrganizationAffiliation": 2,
        "Practitioner": 1,
        "PractitionerRole": 2,
    }
    assert len(written_ids) == len(set(written_ids)) == 11 and proof_by_field["practitioners_with_npi"] == 1


def test_normalization_keeps_tiers_people_and_identifiers_apart():
    """Attach PLUS only where published, skip store names, and merge one doctor across offices."""
    store_names = [[90, "Example Vision Center 12"], [91, "Example Optical, Inc."]]
    listings = [
        (
            contract.parse_office(_row(1, "Derby", plus="All labs", lat=0, lon=0)),
            {"services": ["2", "3"], "doctors": [[7, "Dr. Ann B. Example, Jr., O.D."], *store_names]},
        ),
        (
            contract.parse_office(_row(2, "Salina")),
            {"services": ["2"], "doctors": [[7, "Ann B. Example Jr., O.D."], [8, "Sam Sample, M.D."]]},
        ),
    ]
    npi_by_doctor = normalization.unanimous_npis(
        [(1, 7, NPI_A, "tier_1a"), (2, 7, NPI_A, "tier_2a"), (1, 8, NPI_A, "tier_1a"), (2, 8, NPI_B, "tier_3")]
    )
    assert npi_by_doctor == {"7": NPI_A}
    resources, summary_by_field = normalization.normalize(listings, npi_by_doctor)
    resource_by_id = {resource["id"]: resource for resource in resources}
    assert len(resource_by_id) == len(resources)
    assert summary_by_field["plus_offices"] == 1 and summary_by_field["entries_without_clinical_degree"] == 2

    base_by_field = {"reference": "Organization/vision-care-direct-network"}
    plus_by_field = {"reference": "Organization/vision-care-direct-network-vcd-plus"}
    assert resource_by_id["vision-care-direct-aff-1"]["network"] == [base_by_field, plus_by_field]
    assert resource_by_id["vision-care-direct-aff-2"]["network"] == [base_by_field]
    assert resource_by_id["vision-care-direct-aff-1"]["specialty"][0]["coding"][0]["code"] == "332H00000X"
    assert "specialty" not in resource_by_id["vision-care-direct-aff-2"]
    assert "position" not in resource_by_id["vision-care-direct-loc-1"]
    assert resource_by_id["vision-care-direct-loc-2"]["position"] == {"latitude": 37.5, "longitude": -97.5}
    assert resource_by_id["vision-care-direct-loc-2"]["telecom"] == [{"system": "phone", "value": "(316) 555-0100"}]

    person = resource_by_id[f"vision-care-direct-npi-{NPI_A}"]
    assert person["name"] == [{"family": "Example", "given": ["Ann", "B"], "suffix": ["JR"]}]
    assert [identifier["value"] for identifier in person["identifier"]] == [NPI_A, "7"]
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    assert [[extension["valueReference"] for extension in role["extension"]] for role in roles] == [
        [base_by_field, plus_by_field],
        [base_by_field],
        [base_by_field],
    ]
    unmatched = resource_by_id["vision-care-direct-doctor-8"]
    assert [identifier["value"] for identifier in unmatched["identifier"]] == ["8"]
    assert roles[-1]["specialty"][0]["coding"][0]["code"] == "207W00000X"


@pytest.mark.asyncio
async def test_http_retries_damaged_bodies_and_reports_its_own_error_codes():
    """Ask again after a damaged answer and never report another source's error code."""
    tls = ssl.create_default_context()
    binding = SimpleNamespace(
        select=lambda _url, cursor, exclude_ids=frozenset(): SimpleNamespace(
            proxy_id=cursor, request_options={"proxy": "http://proxy.example.test:8080", "ssl": tls}
        ),
        defer=lambda *_: None,
        cooldown_snapshot=dict,
    )
    answers = [(200, b"cb( ["), (200, _jsonp([_row(1, "Derby")])), *[(403, b"")] * 5]
    requests = []

    def get(url, *, headers, **_options):
        requests.append((url, headers["User-Agent"]))
        status, body = answers.pop(0)

        async def chunks(_size):
            yield body

        content = SimpleNamespace(iter_chunked=chunks)
        return nullcontext(SimpleNamespace(status=status, headers={}, content=content))

    client = capture_mod.VisionCareDirectHTTP(SimpleNamespace(get=get), binding, pause=AsyncMock(), sleep=AsyncMock())
    assert (await client.search(city="l'")).keys() == {1}
    assert requests[1] == (contract.search_url(city="l'"), "HealthPorta-Provider-Directory/1.0")
    with pytest.raises(SourceError, match="^vision_care_direct_directory_access_denied$"):
        await client.details(1)
    assert not answers


def test_catalog_selection_and_worker_admission(monkeypatch):
    """List the source only with a proxy route and find it again for a retry."""
    source_ids = [integration.SOURCE_ID]

    def is_proxied(source_id, base):
        return (source_id, base) == (integration.SOURCE_ID, integration.ENDPOINT_SCOPE)

    for has_route, expected in ((is_proxied, 1), (lambda *_: False, 0)):
        monkeypatch.setattr(catalog, "has_fresh_source_route", has_route)
        entries = [
            entry for entry in catalog.provider_directory_source_catalog()["items"] if entry["source_ids"] == source_ids
        ]
        assert len(entries) == expected
        assert all(entry["runnable"] and entry["owner_id"] == "vision-care-direct" for entry in entries)
    assert selection.requested_directory_adapter(source_ids, None, None) is integration
    assert selection.search_directory_adapter(integration.source_row(None)) is integration
    checkpoint = SimpleNamespace(
        source_ids=tuple(source_ids), canonical_api_base=integration.ENDPOINT_SCOPE, retry_of_run_id="previous-run"
    )
    assert failure_control.retry_locator(checkpoint) is capture_mod

    task_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": integration.ENDPOINT_SCOPE,
        "probe": False,
        "import_resources": True,
    }
    worker._require_selected_directory_route(task_params_by_field, {}, SimpleNamespace(use_proxy=is_proxied))
    with pytest.raises(ValueError, match="worker_proxy_route_required"):
        worker._require_selected_directory_route(task_params_by_field, {}, SimpleNamespace(use_proxy=lambda *_: False))
