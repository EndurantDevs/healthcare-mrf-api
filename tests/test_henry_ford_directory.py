# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise the Henry Ford Health importer with synthetic provider pages."""

import pytest

from process import health_system_directory_capture as shared
from process import henry_ford_directory_capture as capture_module
from process import henry_ford_directory_contract as contract
from process import henry_ford_directory_integration as integration
from process.health_system_directory_normalization import Office

MAIN_OFFICE = (
    "Example Clinic &amp; Lab",
    ("100 Test St", "Ste 5", "Exampleville, ", "MI ", "48000-1234"),
    "555-555-0100",
)
BOX_OFFICE = ("Example North", ("7 Test Rd", "PO BOX 10", "Sampleton, ", "MI ", "48001"), "")


def _office(name, address, phone):
    tags_by_field = {"address1": "div", "address2": "div", "city": "span", "state": "span", "zip": "span"}
    call = f'<a href="tel:{phone}" class="tel-link">{phone}</a>' if phone else ""
    lines = "".join(
        f'<{tag} id="{field}" class="address">{text}</{tag}>'
        for (field, tag), text in zip(tags_by_field.items(), address, strict=False)
    )
    return (
        f'<div class="office-details"> <div class="office-header"> {name} </div>'
        f'<div class="phone-mobile">{call}</div><div class="phone">{call}</div>'
        f'<div class="office-address-wrapper">{lines}</div><div class="map-link"><a href="#">Maps</a></div></div>'
    )


def _page(name="Alex Q Example, MD", offices=(MAIN_OFFICE,), sex="Female"):
    """Print the parts of a provider page that the parser reads."""
    return (
        f'<html><section id="providerDetail"><h1>\n {name} </h1>'
        '<p><strong>Specialties:</strong><span id="specialties"> Family Medicine, Obstetrics &amp; Gynecology</span></p>'
        f'<div class="col-md-3 heading"> <strong>Gender</strong></div> <div class="col-md-8"> {sex} </div>'
        f"{''.join(_office(*office) for office in offices)}</section>"
        "<a href='tel:555-555-0199'>Call</a></body></html>\n"
    ).encode()


def _sitemap(slugs):
    other_pages = [contract.provider_url("search-results"), f"{contract.ENDPOINT_SCOPE}/blog"]
    urls = [*map(contract.provider_url, slugs), *other_pages]
    return ("<urlset>" + "".join(f"<url><loc>{url}</loc></url>" for url in urls) + "</urlset>\n").encode()


async def _ignore(*_arguments):
    return None


def test_page_gives_the_clinician_and_every_street_office():
    """Keep each office with its own phone, and count entries that are not a street office."""
    virtual = ("Virtual Care", (), "")
    mailing = ("Example Billing", ("PO Box 10", "", "Exampleville, ", "MI ", "48000"), "")
    profile = contract.parse_profile(_page(offices=(MAIN_OFFICE, virtual, mailing, BOX_OFFICE)))
    assert (profile.npi, profile.name, profile.sex) == ("", "Alex Q Example, MD", "F")
    assert profile.specialties == ("Family Medicine", "Obstetrics & Gynecology")
    assert profile.offices == (
        Office("Example Clinic & Lab", "100 Test St", "Ste 5", "Exampleville", "MI", "48000", "555-555-0100"),
        Office("Example North", "7 Test Rd", "", "Sampleton", "MI", "48001", ""),
    )
    assert profile.unusable_offices == 2
    assert contract.parse_profile(_page(sex="")).sex == ""
    assert contract.parse_profile(_page()[:-20]) is None
    assert contract.parse_profile(b"<html><h1>Page not found</h1></html>") is None


def test_provider_list_must_be_complete(monkeypatch):
    """Refuse a list that is cut off, much shorter than before, or uses another address form."""
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 2)
    assert contract.parse_sitemap(_sitemap(["b/b-example", "a/a-example"])) == ["a/a-example", "b/b-example"]
    for document, code in (
        (_sitemap(["a/a", "b/b"])[:-12], "sitemap_incomplete"),
        (_sitemap(["a/a"]), "sitemap_size_invalid:1"),
        (_sitemap(["a/a", "b/b", "c"]), "sitemap_changed"),
    ):
        with pytest.raises(contract.HenryFordDirectoryError, match=code):
            contract.parse_sitemap(document)


@pytest.mark.asyncio
async def test_clinicians_are_published_under_their_nppes_match(tmp_path, monkeypatch):
    """Look every clinician up with the printed sex, and leave out the ones without a match."""
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 1)
    monkeypatch.setattr(shared, "_MIN_USED_PERCENT", 50)
    page_by_url = {
        contract.SITEMAP_URL: _sitemap(["e/example-alex", "s/sample-casey"]),
        contract.provider_url("e/example-alex"): _page(offices=(MAIN_OFFICE, BOX_OFFICE)),
        contract.provider_url("s/sample-casey"): _page("Casey Sample, NP", sex="Male"),
    }
    npi_by_slug = {"e/example-alex": "1234567893"}
    lookups = []

    async def fetch(_requests, url):
        return page_by_url[url]

    async def reference_index(*_arguments):
        return {}

    def resolve(_offices_by_id, entries, _keys, _index):
        lookups.extend((slug, fields["ProviderLastName"], fields["ProviderSex"]) for _, slug, _, fields in entries)
        return [(office, slug, npi_by_slug.get(slug), "tier_1a_address_key") for office, slug, _, _ in entries]

    monkeypatch.setattr(shared._Requests, "fetch", fetch)
    monkeypatch.setattr(shared, "load_reference_index_from_db", reference_index)
    monkeypatch.setattr(shared, "resolve_clinicians_from_reference_index", resolve)
    async with capture_module.acquire_directory(
        shared.CapturePlan(tmp_path), "run-1", None, cancel_check=_ignore, progress=_ignore, pause=_ignore
    ) as (capture, proof):
        await capture_module.prepare_capture(None, capture, proof, progress=_ignore, cancel_check=_ignore)
        resources = list(capture.iter_resources())
    assert set(lookups) == {("e/example-alex", "Example", "F"), ("s/sample-casey", "Sample", "M")}
    assert proof["source_id"] == integration.SOURCE_ID
    assert (proof["practitioners_with_npi"], proof["profiles_without_npi"]) == (1, 1)
    assert proof["resource_counts"]["PractitionerRole"] == 2
    organization_names = {each["name"] for each in resources if each["resourceType"] == "Organization"}
    assert organization_names == {"Henry Ford Health", "Example Clinic & Lab", "Example North"}


def test_source_identity_is_explicit():
    """Select the source only by its own id."""
    row = integration.source_row(None)
    assert integration.is_source(row) and integration.is_explicit_selection([integration.SOURCE_ID])
    assert integration.endpoint_contract()["adapter"] == integration.ADAPTER_ID
