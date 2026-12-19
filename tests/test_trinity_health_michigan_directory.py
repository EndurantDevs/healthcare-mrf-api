# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise the Trinity Health Michigan importer with synthetic provider pages."""

import importlib
import json
import ssl
from types import SimpleNamespace

import pytest

from process import health_system_directory_capture as capture_module
from process import trinity_health_michigan_directory_capture as trinity_capture
from process import trinity_health_michigan_directory_contract as contract
from process import trinity_health_michigan_directory_integration as integration
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.health_system_directory_normalization import Office, normalize, parse_person_name

NPI_A, NPI_B, NPI_C, NPI_D = "1234567893", "1003000126", "1234506784", "1357924681"
SourceError = contract.TrinityHealthMichiganDirectoryError
MAIN_OFFICE = ("Example Clinic &amp; Lab", ["100 Test St ", "Ste 5", "Exampleville, MI 48000"], "(555) 555-0100")
NORTH_OFFICE = ("Example North", ["O&#039;Test Rd 7", "Sampleton, MI 48001 1234"], "")


def _office(name, lines, phone):
    call = f'<a title="Call us" href="tel:{phone}">{phone}</a>' if phone else ""
    return (
        '<div class="hgm-provider-locations__location col-lg-4"><div class="row">'
        f'<h4> <a href="/location/x">{name}</a> </h4><address>\n <p>{"<br> ".join(lines)}</p>\n</address>'
        f"</div>{call}</div><!-- &__location -->"
    )


def _page(npi=NPI_A, name="Alex Q Example, MD", offices=(MAIN_OFFICE,), specialties=("Family Medicine",)):
    """Print the parts of a provider page that the parser reads, with a call button below the offices."""
    record_by_field = {
        "@context": "http://schema.org",
        "@type": "Physician",
        "identifier": npi,
        "name": name,
        "telephone": "(555) 555-0199",
    }
    items = "".join(f"<li> {label} </li>" for label in specialties)
    return (
        f'<html><script type="application/ld+json">{json.dumps(record_by_field)}</script>'
        f'<div id="services"><h3>Specialties</h3><ul>{items}</ul></div>'
        f'<div id="field_hg_locations">{"".join(_office(*office) for office in offices)}</div>'
        '<a title="Call us" href="tel:(555) 555-0199">Call</a></body></html>\n'
    ).encode()


def _sitemap(slugs):
    urls = [*(contract.provider_url(slug) for slug in slugs), f"{contract.ENDPOINT_SCOPE}/event/example"]
    return ("<urlset>" + "".join(f"<url><loc>{url}</loc></url>" for url in urls) + "</urlset>\n").encode()


class _Publisher:
    """Serve the sitemap and provider pages, with a queued status for a request that fails once."""

    def __init__(self):
        self.page_by_slug = {
            "alex": _page(),
            "casey": _page(NPI_B, "Casey Sample, NP", (NORTH_OFFICE,), ("Nurse Practitioner",)),
            "robin": _page(None, "Robin Test, PT"),
        }
        self.status_by_slug = {}
        self.requests = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_error):
        return None

    def get(self, url, *, allow_redirects, **_route):
        assert allow_redirects is False
        slug = url.rsplit("/", 1)[1]
        self.requests.append(slug)
        body = _sitemap(self.page_by_slug) if url == contract.SITEMAP_URL else self.page_by_slug[slug]
        return _Response(self.status_by_slug.pop(slug, 200 if body else 500), body)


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

    def select_random_https(self, _url, exclude_ids=frozenset()):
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
    """Replace the HTTP session, the retry delay and the size floor, not the capture."""
    served = _Publisher()
    monkeypatch.setattr(capture_module.aiohttp, "ClientSession", lambda **_options: served)
    monkeypatch.setattr(capture_module.asyncio, "sleep", _ignore)
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 1)
    return served


def _acquire(tmp_path, *, binding=None, pause=_ignore, **options):
    return trinity_capture.acquire_directory(
        capture_module.CapturePlan(tmp_path, 10_000.0),
        "run-1",
        binding or _Binding(),
        cancel_check=_ignore,
        progress=_ignore,
        pause=pause,
        **options,
    )


async def _prepare(capture, proof):
    await trinity_capture.prepare_capture(None, capture, proof, progress=_ignore, cancel_check=_ignore)
    return list(capture.iter_resources())


def test_page_gives_the_clinician_and_every_street_office():
    """Keep each office with its own phone, and count entries that are not a street office."""
    mailing = ("Example Billing", ["PO Box 10", "Exampleville, MI 48000"], "")
    unfinished = ("Example South", ["9 Test St"], "")
    boxed = ("Example West", ["12 Test St", "PO Box 10", "Exampleville, MI 48000"], "")
    profile = contract.parse_profile(_page(offices=(MAIN_OFFICE, mailing, unfinished, NORTH_OFFICE, boxed)))
    assert (profile.npi, profile.name, profile.specialties) == (NPI_A, "Alex Q Example, MD", ("Family Medicine",))
    assert profile.offices == (
        Office("Example Clinic & Lab", "100 Test St", "Ste 5", "Exampleville", "MI", "48000", "(555) 555-0100"),
        # The call button below the last office does not say which office it reaches.
        Office("Example North", "O'Test Rd 7", "", "Sampleton", "MI", "48001", ""),
        # The box printed below a street address is not a suite.
        Office("Example West", "12 Test St", "", "Exampleville", "MI", "48000", ""),
    )
    assert profile.unusable_offices == 2
    assert contract.parse_profile(_page(offices=(NORTH_OFFICE,))).offices[0].phone == "(555) 555-0199"
    assert contract.parse_profile(_page("1000000062")).npi == contract.parse_profile(_page(None)).npi == ""
    # Placeholders the site prints for clinicians without an NPI pass the check digit.
    assert contract.parse_profile(_page("1000000020")).npi == contract.parse_profile(_page("1110000050")).npi == ""
    assert contract.parse_profile(_page()[:-20]) is None
    assert contract.parse_profile(b"<html>Checking your browser</html>") is None


def test_provider_list_must_be_complete(monkeypatch):
    """Refuse a list that is cut off, much shorter than before, or uses another address form."""
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 2)
    assert contract.parse_sitemap(_sitemap(["b-example", "a-example"])) == ["a-example", "b-example"]
    for document, code in (
        (_sitemap(["a", "b"])[:-12], "sitemap_incomplete"),
        (_sitemap(["a"]), "sitemap_size_invalid:1"),
        (_sitemap(["a", "b", "c/d"]), "sitemap_changed"),
    ):
        with pytest.raises(SourceError, match=code):
            contract.parse_sitemap(document)


@pytest.mark.parametrize(
    ("listed", "family", "given", "suffixes", "credentials"),
    [
        ("Alex Q Example, MD, PhD", "Example", ["Alex", "Q"], None, ["MD", "PhD"]),
        ("Alex Example Jr., DO", "Example", ["Alex"], ["Jr."], ["DO"]),
        ("Alex Example, III, MD", "Example", ["Alex"], ["III"], ["MD"]),
        ("Alex V", "V", ["Alex"], None, []),
    ],
)
def test_published_name_forms(listed, family, given, suffixes, credentials):
    """Split the printed name and keep it as text."""
    name_by_field, found_credentials = parse_person_name(listed)
    assert (name_by_field["text"], name_by_field["family"], name_by_field["given"]) == (listed, family, given)
    assert name_by_field.get("suffix") == suffixes and found_credentials == credentials


def _references(value):
    if isinstance(value, dict):
        yield from ([value["reference"]] if "reference" in value else ())
        for child in value.values():
            yield from _references(child)
    elif isinstance(value, list):
        for child in value:
            yield from _references(child)


def test_pages_join_into_resources_without_a_network():
    """Merge pages that share an NPI, skip clinicians without one, and claim no insurance network."""
    pages = [
        _page(offices=(MAIN_OFFICE, NORTH_OFFICE)),
        _page(name="Alex Example, MD", specialties=("Primary Care",)),
        _page(NPI_B, "Casey Sample, NP", (NORTH_OFFICE,)),
        _page(None, "Robin Test, PT"),
        _page(NPI_B, "Casey Sample, NP", ()),
    ]
    resources, facts_by_name = normalize(contract, [contract.parse_profile(page) for page in pages])
    assert facts_by_name["resource_counts"] == {
        "Location": 2,
        "Organization": 3,
        "OrganizationAffiliation": 2,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert (facts_by_name["profiles_without_npi"], facts_by_name["profiles_without_office"]) == (1, 1)
    known_references = {f"{resource['resourceType']}/{resource['id']}" for resource in resources}
    assert len(known_references) == len(resources) and set(_references(resources)) <= known_references
    assert "ntwk" not in json.dumps(resources) and "network" not in json.dumps(resources).lower()
    alex = next(resource for resource in resources if resource["id"] == f"npi-{NPI_A}")
    assert alex["name"][0]["given"] == ["Alex", "Q"]
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    assert sorted(len(role["specialty"]) for role in roles) == [1, 2, 2]
    assert sorted(role.get("telecom", [{"value": ""}])[0]["value"] for role in roles) == [
        "",
        "(555) 555-0100",
        "(555) 555-0199",
    ]

    directory = importlib.import_module("process.provider_directory_fhir")
    acquisition = directory.FHIRAcquisitionContext(fetch_mode=integration.TRANSPORT)
    for resource in resources:
        _model, parsed_row = directory.parse_fhir_resource(
            integration.SOURCE_ID, resource, resource_url="urn:example", acquisition=acquisition, run_id="run-1"
        )
        assert parsed_row["resource_id"] == resource["id"]


@pytest.mark.asyncio
async def test_hold_stops_the_source_and_the_retry_reads_only_missing_pages(publisher, tmp_path, monkeypatch):
    """Keep finished pages across a rate limit, accept a removed page, and replay without requests."""
    monkeypatch.setattr(capture_module, "_MIN_USED_PERCENT", 50)
    publisher.status_by_slug = {"alex": 500, "casey": 429}
    holds = []

    async def pause(boundary, _cooldowns):
        holds.append(boundary)

    with pytest.raises(SourceProxyUnavailable):
        await _acquire(tmp_path, pause=pause).__aenter__()
    assert publisher.requests == ["sitemap.xml", "alex", "alex", "casey"] and len(holds) == 1

    publisher.requests.clear()
    publisher.status_by_slug = {"robin": 404}
    monkeypatch.setattr("process.delta_dental_directory_worker._enforce_destination_hold", lambda _root: None)
    async with _acquire(tmp_path, require_retained=True) as (capture, proof):
        resources = await _prepare(capture, proof)
    assert publisher.requests == ["casey", "robin"]
    assert (proof["pages_listed"], proof["pages_read"], proof["pages_unavailable"]) == (3, 3, 1)
    assert proof["practitioners_with_npi"] == 2

    publisher.requests.clear()
    async with _acquire(tmp_path, require_retained=True) as (capture, proof):
        assert await _prepare(capture, proof) == resources
    assert publisher.requests == []


@pytest.mark.asyncio
async def test_pages_without_an_npi_are_looked_up_once(publisher, tmp_path, monkeypatch):
    """Match pages without an NPI or with a placeholder in NPPES, and replay the answer on a retry."""
    monkeypatch.setattr(capture_module, "_MIN_USED_PERCENT", 50)
    both_offices = (MAIN_OFFICE, NORTH_OFFICE)
    publisher.page_by_slug |= {
        "sam": _page("1000000020", "Sam Sample, PT", (NORTH_OFFICE,)),
        "jordan": _page(None, "Jordan Split, PA", both_offices),
        "lee": _page(None, "Lee Partial, MD", both_offices),
    }
    # Robin matches; Lee matches at one office only; Jordan matches two different NPIs; Sam matches nothing.
    npi_by_match = {("robin", "100 Test St"): NPI_C, ("lee", "100 Test St"): NPI_D, ("jordan", "100 Test St"): NPI_C}
    npi_by_match[("jordan", "O'Test Rd 7")] = NPI_D
    lookups = []

    async def reference_index(*_arguments):
        return {}

    def resolve(offices_by_id, entries, _keys, _index):
        lookups.append(sorted({(slug, fields["ProviderLastName"]) for _office, slug, _state, fields in entries}))
        resolutions = []
        for office, slug, _state, _fields in entries:
            npi = npi_by_match.get((slug, offices_by_id[office]["Address1"]))
            resolutions.append((office, slug, npi, "tier_1a_address_key" if npi else "unmatched"))
        return resolutions

    monkeypatch.setattr(capture_module, "load_reference_index_from_db", reference_index)
    monkeypatch.setattr(capture_module, "resolve_clinicians_from_reference_index", resolve)
    async with _acquire(tmp_path) as (capture, proof):
        resources = await _prepare(capture, proof)
    assert lookups == [[("jordan", "Split"), ("lee", "Partial"), ("robin", "Test"), ("sam", "Sample")]]
    assert (proof["profiles_npi_resolved"], proof["profiles_without_npi"], proof["practitioners_with_npi"]) == (2, 2, 4)
    assert proof["npi_resolution_by_tier"] == {"tier_1a_address_key": 4, "unmatched": 2}
    names_by_id = {
        resource["id"]: resource["name"][0]["text"]
        for resource in resources
        if resource["resourceType"] == "Practitioner"
    }
    assert set(names_by_id) == {f"npi-{npi}" for npi in (NPI_A, NPI_B, NPI_C, NPI_D)}
    assert (names_by_id[f"npi-{NPI_C}"], names_by_id[f"npi-{NPI_D}"]) == ("Robin Test, PT", "Lee Partial, MD")

    async with _acquire(tmp_path, require_retained=True) as (capture, proof):
        assert await _prepare(capture, proof) == resources
    assert len(lookups) == 1


@pytest.mark.asyncio
async def test_one_broken_page_does_not_block_the_directory(publisher, tmp_path):
    """Count a page that the publisher cannot serve after several attempts and keep the others."""
    publisher.page_by_slug["broken"] = None
    async with _acquire(tmp_path) as (_capture, proof):
        assert (proof["pages_read"], proof["pages_unavailable"]) == (4, 1)
    assert publisher.requests.count("broken") == 4


@pytest.mark.asyncio
async def test_access_denial_is_reported_and_not_retried(publisher, tmp_path):
    """Send nothing more after the publisher refuses a request."""
    publisher.status_by_slug = {"alex": 403}
    binding = _Binding()
    with pytest.raises(SourceProxyError, match="access_denied"):
        await _acquire(tmp_path, binding=binding).__aenter__()
    assert publisher.requests == ["sitemap.xml", "alex"] and len(binding.deferred) == 1


@pytest.mark.asyncio
async def test_changed_pages_stop_the_capture(publisher, tmp_path):
    """Stop after a few pages that are not provider pages, and before publishing pages without identifiers."""
    publisher.page_by_slug = {f"p{number}": b"<html>Checking your browser</html>" for number in range(20)}
    with pytest.raises(SourceError, match="pages_unavailable:6"):
        await _acquire(tmp_path / "a").__aenter__()
    assert len(publisher.requests) == 7

    # A retry after such an outage reads every page, including the ones that failed.
    publisher.requests.clear()
    publisher.page_by_slug = dict.fromkeys(publisher.page_by_slug, _page())
    async with _acquire(tmp_path / "a", require_retained=True) as (_capture, proof):
        assert (proof["pages_read"], proof["pages_unavailable"], len(publisher.requests)) == (20, 0, 20)

    publisher.page_by_slug = {"alex": _page(), "robin": _page(None)}
    async with _acquire(tmp_path / "b") as (capture, proof):
        with pytest.raises(SourceError, match="profiles_incomplete"):
            await _prepare(capture, proof)


@pytest.mark.asyncio
async def test_retry_requires_the_retained_capture(publisher, tmp_path):
    """Refuse to start a retry over when its pages are gone."""
    with pytest.raises(SourceError, match="retained_capture_required"):
        await _acquire(tmp_path, require_retained=True).__aenter__()
    assert publisher.requests == []


def test_source_identity_is_explicit():
    """Select the source only by its own id."""
    row = integration.source_row(None)
    assert integration.is_source(row) and integration.is_explicit_selection([integration.SOURCE_ID])
    assert integration.endpoint_contract()["adapter"] == integration.ADAPTER_ID
