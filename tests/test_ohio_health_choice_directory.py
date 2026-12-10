# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Check the Ohio Health Choice roster exports, their reconciliation and the resources they prove."""

import ssl
import zlib
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from process import ohio_health_choice_directory_capture as capture_module
from process import ohio_health_choice_directory_integration as integration
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.ohio_health_choice_directory_contract import (
    FACILITIES,
    NETWORKS,
    PRACTITIONERS,
    ListedProvider,
    OhioHealthChoiceDirectoryError,
    export_url,
    parse_export,
    parse_form,
    parse_person_name,
    parse_stated_total,
)
from process.ohio_health_choice_directory_normalization import DirectoryRoster, NormalizedDirectory

NPI = "1234567893"
DOCTOR = {
    "name": "EXAMPLE, ALEX, Q (MD)",
    "Address": "100 TEST ST  SUITE 5",
    "City": "AKRON",
    "State": "OH",
    "Zip Code": "44301",
    "Phone": "(330) 555-0100",
    "Specialty": "FAMILY MEDICINE",
    "Gender": "FEMALE",
}
NURSE = {**DOCTOR, "name": "SAMPLE JR, CASEY (CNP)", "Specialty": "CERTIFIED NURSE PRACTITIONER", "Gender": ""}
CLINIC = {
    "name": "TEST THERAPY (NORTH)",
    "Address": "200 TEST ST",
    "City": "AKRON",
    "State": "OH",
    "Zip Code": "44301",
    "Phone": "(330) 555-0101",
    "Type": "PHYSICAL AND OCCUPATIONAL THERAPY",
}
LISTED_CLINIC = {key: value for key, value in CLINIC.items() if key != "Type"} | {
    "name": "TEST THERAPY (NORTH) (FAC)",
    "Specialty": CLINIC["Type"],
}


def _pdf(network_name, rows, *, stated_count=None, updated="12-09-2026"):
    """Print rows in the publisher's layout, with one compressed stream for each row."""
    header_lines = [
        f"Network: {network_name}",
        f"{len(rows) if stated_count is None else stated_count} records displayed",
    ]
    pages = [header_lines]
    for number, row in enumerate(rows, 1):
        fields = [f"{label}: {value}" for label, value in row.items() if label != "name"]
        pages.append([f"{number}) {row['name']}", "* NETWORK WIDE", *fields])
    if updated:
        pages.append([f"Last Updated: {updated}"])
    document = b"%PDF-1.3\n"
    for lines in pages:
        escaped_lines = [line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)") for line in lines]
        text = "\n".join(f"BT 10.00 20.00 Td ({line}) Tj ET" for line in escaped_lines)
        stream = zlib.compress(text.replace("\r", "\\r").encode("cp1252"))
        document += b"<</Filter /FlateDecode /Length %d>>\nstream\n" % len(stream) + stream + b"\nendstream\n"
    return document + b"%%EOF\n"


def _menu(name, label_by_id):
    options = "".join(f'<option value = "{key}" >{label}</option>' for key, label in label_by_id.items())
    return f'<select class = "x" id = "{name}" name = "{name}" >{options}</select>'


class _Publisher:
    """Serve the public search form, its stated totals and its printed rosters."""

    def __init__(self):
        self.rows_by_roster = {
            (network.network_id, provider_type): [DOCTOR, NURSE, LISTED_CLINIC]
            if provider_type == PRACTITIONERS
            else [CLINIC]
            for network in NETWORKS
            for provider_type in (PRACTITIONERS, FACILITIES)
        }
        self.specialties = {"0": "- ANY -", "7": "FAMILY MEDICINE", "8": "CERTIFIED NURSE PRACTITIONER", "9": "THERAPY"}
        self.extra_stated = 0
        self.update_dates = []
        self.statuses = []
        self.requests = []

    def respond(self, url, form):
        query_by_name = {key: values[0] for key, values in parse_qs(urlsplit(url).query).items()}
        if form is not None:
            rows = self.rows_by_roster[form["drpNetwork"], form["drpProviderType"]]
            return f"<input type='hidden' name='currentTotal' value='{len(rows) + self.extra_stated}'>".encode()
        if "networkID" not in query_by_name:
            label_by_id = {
                network.network_id: network.name for network in NETWORKS if network.company == query_by_name["company"]
            }
            return (
                _menu("drpNetwork", {"0": "- SELECT ONE -", **label_by_id}) + _menu("drpSpecialty", self.specialties)
            ).encode()
        rows = self.rows_by_roster[query_by_name["networkID"], query_by_name["providerTypeID"]]
        if specialty_id := query_by_name.get("specialtyID"):
            rows = [rows[int(specialty_id) - 7]]
        return _pdf(
            next(network.name for network in NETWORKS if network.network_id == query_by_name["networkID"]),
            rows,
            updated=self.update_dates.pop(0) if self.update_dates else "12-09-2026",
        )


class _Session:
    def __init__(self, publisher):
        self._publisher = publisher

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    def request(self, _method, url, *, data, allow_redirects, **_route):
        assert allow_redirects is False
        self._publisher.requests.append(url)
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
    """Replace the HTTP session and the retry delay, not the capture."""
    served = _Publisher()
    monkeypatch.setattr(capture_module.aiohttp, "ClientSession", lambda **_options: _Session(served))
    monkeypatch.setattr(capture_module.asyncio, "sleep", _ignore)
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


def test_export_is_read_completely_or_rejected():
    repeated_by_field = {**DOCTOR, "name": "EXAMPLE, ALEX\rEXAMPLE, ALEX, Q (MD)"}
    export = parse_export(_pdf("SUMMA HEALTH 100", [repeated_by_field, CLINIC]))
    assert (export.network_name, export.last_updated) == ("SUMMA HEALTH 100", "2026-12-09")
    assert export.providers[0] == ListedProvider(
        "EXAMPLE, ALEX, Q (MD)",
        "100 TEST ST",
        "SUITE 5",
        "AKRON",
        "OH",
        "44301",
        "(330) 555-0100",
        "FAMILY MEDICINE",
        "FEMALE",
    )
    assert (export.providers[1].name, export.providers[1].specialty) == (CLINIC["name"], CLINIC["Type"])
    with pytest.raises(OhioHealthChoiceDirectoryError, match="export_row_count_mismatch"):
        parse_export(_pdf("SUMMA HEALTH 100", [DOCTOR], stated_count=2))
    with pytest.raises(OhioHealthChoiceDirectoryError, match="export_row_incomplete:1"):
        parse_export(_pdf("SUMMA HEALTH 100", [{**DOCTOR, "City": ""}]))
    with pytest.raises(OhioHealthChoiceDirectoryError, match="export_not_a_complete_pdf"):
        parse_export(_pdf("SUMMA HEALTH 100", [DOCTOR])[:-10])
    with pytest.raises(OhioHealthChoiceDirectoryError, match="export_update_date_missing"):
        parse_export(_pdf("SUMMA HEALTH 100", [DOCTOR], updated=""))
    assert parse_export(_pdf("SUMMA HEALTH 100", [], updated="")).providers == ()


def test_search_pages_must_keep_their_menus_and_total():
    form = parse_form((_menu("drpNetwork", {"0": "-", "29": "A &amp; B"}) + _menu("drpSpecialty", {"7": "X"})).encode())
    assert (form.network_by_id, form.specialty_by_id) == ({"29": "A & B"}, {"7": "X"})
    with pytest.raises(OhioHealthChoiceDirectoryError, match="form_changed"):
        parse_form(b"<html>maintenance</html>")
    with pytest.raises(OhioHealthChoiceDirectoryError, match="stated_total_missing"):
        parse_stated_total(b"<html>maintenance</html>")


def test_unfiltered_export_leaves_the_specialty_blank():
    query = urlsplit(export_url(NETWORKS[0], PRACTITIONERS)).query
    assert "specialtyID=&" in query and "state=-%20ALL%20-" in query


@pytest.mark.parametrize(
    ("listed", "parsed"),
    [
        ("EXAMPLE, ALEX, Q (MD)", ("EXAMPLE", ("ALEX", "Q"), "", "MD")),
        ("EXAMPLE JR, ALEX (DO)", ("EXAMPLE", ("ALEX",), "JR", "DO")),
        ("EXAMPLE, II, ALEX, Q (MD)", ("EXAMPLE", ("ALEX", "Q"), "II", "MD")),
        ("EXAMPLE, , ALEX (MD)", ("EXAMPLE", ("ALEX",), "", "MD")),
        ("EXAMPLE. ALEX (MD)", ("EXAMPLE", ("ALEX",), "", "MD")),
        ("EXAMPLE ALEX (LISW)", ("EXAMPLE", ("ALEX",), "", "LISW")),
        ("DE LA EXAMPLE, ALEX", ("DE LA EXAMPLE", ("ALEX",), "", "")),
        ("EXAMPLE (LISW)", ("EXAMPLE", (), "", "LISW")),
    ],
)
def test_published_name_forms(listed, parsed):
    assert parse_person_name(listed) == parsed


def _provider(row):
    return parse_export(_pdf("SUMMA HEALTH 100", [row])).providers


def test_rosters_join_into_reference_closed_resources():
    roster = DirectoryRoster()
    roster.add("1", PRACTITIONERS, _provider(DOCTOR) + _provider(NURSE) + _provider(LISTED_CLINIC))
    roster.add("42", PRACTITIONERS, _provider({**DOCTOR, "Gender": "", "Phone": "(330) 555-0199"}))
    roster.add("42", FACILITIES, _provider(CLINIC))
    entries = list(roster.clinician_entries())
    assert {entry[3]["ProviderSex"] for entry in entries if entry[3]["ProviderLastName"] == "EXAMPLE"} == {"F"}
    npi_by_clinician_office = {entry[:2]: NPI for entry in entries if entry[3]["ProviderLastName"] == "EXAMPLE"}
    directory = NormalizedDirectory(roster, npi_by_clinician_office)
    resources = list(directory.iter_resources())
    by_family = {}
    for resource in resources:
        by_family.setdefault(resource["resourceType"], []).append(resource)
    assert {family: len(found) for family, found in by_family.items()} == directory.resource_counts
    assert directory.resource_counts == {
        "Location": 2,
        "Organization": 6,
        "OrganizationAffiliation": 1,
        "Practitioner": 2,
        "PractitionerRole": 2,
    }
    known_references = {f"{resource['resourceType']}/{resource['id']}" for resource in resources}
    assert len(known_references) == len(resources)

    def references(value):
        if isinstance(value, dict):
            yield from ([value["reference"]] if "reference" in value else ())
            for child in value.values():
                yield from references(child)
        elif isinstance(value, list):
            for child in value:
                yield from references(child)

    assert set(references(resources)) <= known_references
    doctor = next(person for person in by_family["Practitioner"] if person["id"] == f"npi-{NPI}")
    assert doctor["name"] == [{"family": "EXAMPLE", "given": ["ALEX", "Q"]}]
    assert (doctor["gender"], doctor["qualification"]) == ("female", [{"code": {"text": "MD"}}])
    nurse = next(person for person in by_family["Practitioner"] if person is not doctor)
    assert "identifier" not in nurse and nurse["name"][0]["suffix"] == ["JR"]
    role = next(role for role in by_family["PractitionerRole"] if role["practitioner"]["reference"].endswith(NPI))
    assert len(role["extension"]) == 2 and len(role["telecom"]) == 2
    assert role["specialty"][0]["coding"][0]["code"] == "207Q00000X"
    affiliation = by_family["OrganizationAffiliation"][0]
    assert len(affiliation["network"]) == 2
    assert (
        next(org for org in by_family["Organization"] if org["name"] == CLINIC["name"])["type"][0]["coding"][0]["code"]
        == "fac"
    )


@pytest.mark.asyncio
async def test_large_rosters_are_split_reconciled_and_replayed(publisher, tmp_path, monkeypatch):
    monkeypatch.setattr(capture_module, "MAX_ROWS_PER_EXPORT", 2)
    publisher.statuses = [500]
    binding = _Binding()
    async with _acquire(tmp_path, binding) as (capture, proof):
        await capture_module.prepare_capture(SimpleNamespace(), capture, proof, progress=_ignore, cancel_check=_ignore)
        first_resources = list(capture.iter_resources())
    # Two forms, eight totals, four facility exports, four networks of three specialties and one retry.
    assert len(publisher.requests) == proof["origin_requests"] == 2 + 8 + 4 + 12 + 1
    assert binding.excluded[:2] == [frozenset(), frozenset({"route-0"})]
    assert [network["practitioner_rows"] for network in proof["networks"]] == [3, 3, 3, 3]
    assert proof["resource_counts"]["Practitioner"] == 2 and proof["practitioners_with_npi"] == 0
    publisher.requests.clear()
    async with _acquire(tmp_path, require_retained=True) as (capture, replayed):
        await capture_module.prepare_capture(
            SimpleNamespace(), capture, replayed, progress=_ignore, cancel_check=_ignore
        )
        assert list(capture.iter_resources()) == first_resources
    assert publisher.requests == [] and replayed["raw_sha256"] == proof["raw_sha256"]


@pytest.mark.asyncio
async def test_roster_that_misses_its_stated_total_is_rejected(publisher, tmp_path):
    publisher.extra_stated = 1
    with pytest.raises(OhioHealthChoiceDirectoryError, match="roster_incomplete"):
        await _acquire(tmp_path).__aenter__()


@pytest.mark.asyncio
async def test_exports_of_one_capture_must_share_their_update_date(publisher, tmp_path):
    publisher.update_dates = ["12-09-2026", "12-10-2026"]
    with pytest.raises(OhioHealthChoiceDirectoryError, match="publisher_updated_during_capture"):
        await _acquire(tmp_path).__aenter__()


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
async def test_retry_requires_the_retained_capture(publisher, tmp_path):
    with pytest.raises(OhioHealthChoiceDirectoryError, match="retained_capture_required"):
        await _acquire(tmp_path, require_retained=True).__aenter__()


def test_source_identity_is_explicit():
    row = integration.source_row(None)
    assert integration.is_source(row) and integration.is_explicit_selection([integration.SOURCE_ID])
    assert row["metadata_json"]["provider_directory_coverage_mode"] == capture_module.COVERAGE_MODE
    assert integration.endpoint_contract()["adapter"] == integration.ADAPTER_ID
