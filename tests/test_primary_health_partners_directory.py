# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise the Primary Health Partners WordPress directory importer with synthetic payloads."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from process import primary_health_partners_directory_capture as capture_module
from process import primary_health_partners_directory_contract as contract
from process import primary_health_partners_directory_integration as integration
from process.health_system_directory_normalization import Office
from process.registry_fhir_catalog_extraction import extract_fhir_catalog_batch


def _location_card(slug: str, heading: str, phone: str, address_text: str) -> str:
    encoded = f"https%3A%2F%2Fprimary-healthpartners.com%2F{slug}%2F"
    return (
        f'[vc_column width="1/2" column_link="url:{encoded}"]'
        f'[vc_custom_heading text="{heading}"]'
        f"[vc_column_text]{phone} {address_text}[/vc_column_text]"
        "[/vc_column]"
    )


def _clinic_doctor_block(slug: str, heading_name: str, subtitle: str) -> str:
    return (
        "[vc_row_inner]"
        f'<a href="https://primary-healthpartners.com/our-team/{slug}/">Profile</a>'
        f'[vc_custom_heading text="{heading_name}"]'
        f'[vc_custom_heading text="{subtitle}"]'
        "[/vc_row_inner]"
    )


def _synthetic_wp_payloads():
    locations_html = "".join(
        [
            _location_card("north-ok", "North Town, OK", "405.555.0101", "100 Main St, Suite B North Town, OK 73001"),
            _location_card(
                "metro-ok", "Metro, OK", "405.555.0102", "200 Oak Park Dr, Suite 100 Oklahoma City, OK 73120"
            ),
            _location_card("west-ok", "West, OK", "405.555.0103", "300 W Elm, Suite 110 Westville, OK 73072"),
        ]
    )
    pages_docs = [
        {"id": 1, "slug": "locations", "title": {"rendered": "Locations"}, "content": {"rendered": locations_html}},
        {
            "id": 2,
            "slug": "north-ok",
            "title": {"rendered": "North Town, OK"},
            "content": {
                "rendered": _clinic_doctor_block(
                    "alex-example-md", "Alexandra Example, MD", "Family Medicine Physician, Women&#8217;s Health"
                )
            },
        },
        {
            "id": 3,
            "slug": "metro-ok",
            "title": {"rendered": "Metro, OK"},
            "content": {
                "rendered": _clinic_doctor_block("casey-sample-do", "Casey Sample, DO", "Internal Medicine Physician")
            },
        },
        {
            "id": 4,
            "slug": "west-ok",
            "title": {"rendered": "West, OK"},
            "content": {"rendered": _clinic_doctor_block("jordan-test-md", "Jordan Test, MD", "Founder, CMO")},
        },
    ]
    team_docs = [
        {"id": 11, "slug": "alex-example-md", "title": {"rendered": "A. Example, MD"}, "content": {"rendered": ""}},
        {"id": 12, "slug": "casey-sample-do", "title": {"rendered": "Casey sample, DO"}, "content": {"rendered": ""}},
        {"id": 13, "slug": "jordan-test-md", "title": {"rendered": "Jordan Test, MD"}, "content": {"rendered": ""}},
    ]
    return pages_docs, team_docs


async def _ignore(*_arguments):
    return None


def test_parse_locations_and_extract_profiles_preserves_suites_and_full_names(monkeypatch):
    """Parse multi-word cities, explicit suites, and fuller clinician display names from clinic pages."""
    monkeypatch.setattr(contract, "MIN_CLINICS", 2)
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 2)
    pages_docs, team_docs = _synthetic_wp_payloads()

    offices_by_slug = contract.parse_locations_page(pages_docs[0]["content"]["rendered"])
    assert offices_by_slug == {
        "north-ok": Office(
            "Primary Health Partners - North Town, OK",
            "100 Main St",
            "Suite B",
            "North Town",
            "OK",
            "73001",
            "405-555-0101",
        ),
        "metro-ok": Office(
            "Primary Health Partners - Metro, OK",
            "200 Oak Park Dr",
            "Suite 100",
            "Oklahoma City",
            "OK",
            "73120",
            "405-555-0102",
        ),
        "west-ok": Office(
            "Primary Health Partners - West, OK", "300 W Elm", "Suite 110", "Westville", "OK", "73072", "405-555-0103"
        ),
    }

    profiles_by_slug, summary = contract.extract_directory_profiles(pages_docs, team_docs)
    profile_map = dict(profiles_by_slug)
    assert summary == {"clinics_listed": 3, "team_records": 3, "unassigned_team_providers": 0}
    assert profile_map["alex-example-md"].name == "Alexandra Example, MD"
    assert profile_map["alex-example-md"].specialties == ("Family Medicine Physician", "Women's Health")
    assert profile_map["casey-sample-do"].name == "Casey Sample, DO"
    assert profile_map["jordan-test-md"].specialties == ("Primary Care",)


def test_single_word_heading_city_repeated_slug_specialties_and_given_name_rank(monkeypatch):
    """Handle single-word headings without street suffixes, repeated card specialties, and credential-heavy initials."""
    monkeypatch.setattr(contract, "MIN_CLINICS", 1)
    locations_html = _location_card("west-ok", "Westville, OK", "405.555.0103", "300 W Elm Westville, OK 73072")
    offices_by_slug = contract.parse_locations_page(locations_html)
    assert offices_by_slug["west-ok"] == Office(
        "Primary Health Partners - Westville, OK", "300 W Elm", "", "Westville", "OK", "73072", "405-555-0103"
    )

    repeated_html = _clinic_doctor_block(
        "alex-example-md", "A. Example, MD, PhD, FAAFP", "Family Medicine"
    ) + _clinic_doctor_block("alex-example-md", "A. Example, MD, PhD, FAAFP", "Sports Medicine")
    cards = contract.parse_clinic_page_doctors(repeated_html)
    assert len(cards) == 1
    assert cards[0].specialties == ("Family Medicine", "Sports Medicine")
    assert contract._preferred_display_name("Alexandra Example, MD", [cards[0].display_name]) == "Alexandra Example, MD"


def test_extract_profiles_rejects_missing_clinic_or_unknown_clinician(monkeypatch):
    """Fail closed when a listed clinic page is absent or links an unlisted team slug."""
    monkeypatch.setattr(contract, "MIN_CLINICS", 2)
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 2)
    pages_docs, team_docs = _synthetic_wp_payloads()

    with pytest.raises(contract.PrimaryHealthPartnersDirectoryError, match="clinic_page_missing:west-ok"):
        contract.extract_directory_profiles(pages_docs[:-1], team_docs)

    broken_pages = json.loads(json.dumps(pages_docs))
    broken_pages[1]["content"]["rendered"] += _clinic_doctor_block("ghost-md", "Ghost Doc, MD", "Family Medicine")
    with pytest.raises(contract.PrimaryHealthPartnersDirectoryError, match="unknown_team_slugs:1"):
        contract.extract_directory_profiles(broken_pages, team_docs)


def _stub_capture_env(tmp_path, monkeypatch):
    monkeypatch.setattr(contract, "MIN_CLINICS", 2)
    monkeypatch.setattr(contract, "MIN_PROVIDERS", 2)
    artifact_root = tmp_path / "artifacts"
    artifact_root.mkdir()
    monkeypatch.setattr(capture_module, "configured_root", lambda: artifact_root)
    pages_docs, team_docs = _synthetic_wp_payloads()
    fetch_calls = []
    npi_by_slug = {
        "alex-example-md": "1234567893",
        "casey-sample-do": "1003000126",
        "jordan-test-md": "1992999876",
    }

    async def fake_fetch_collection(_session, base_url, _cancel_check):
        fetch_calls.append(base_url)
        return (pages_docs, 1) if base_url == contract.PAGES_COLLECTION_URL else (team_docs, 1)

    async def fake_index(*_args):
        return {}

    def fake_resolve(_offices_by_id, entries, _keys, _index):
        return [(office_id, slug, npi_by_slug[slug], "tier_1a_address_key") for office_id, slug, _, _ in entries]

    monkeypatch.setattr(capture_module, "_fetch_wp_collection", fake_fetch_collection)
    monkeypatch.setattr(capture_module, "load_reference_index_from_db", fake_index)
    monkeypatch.setattr(capture_module, "resolve_clinicians_from_reference_index", fake_resolve)
    return fetch_calls, npi_by_slug


@pytest.mark.asyncio
async def test_capture_retains_wp_evidence_replays_without_fetch_and_emits_m5(tmp_path, monkeypatch):
    """Fetch WP collections once, replay retained JSON on retry, and emit deterministic M5 resources."""
    fetch_calls, npi_by_slug = _stub_capture_env(tmp_path, monkeypatch)

    first = await capture_module.capture_primary_health_partners_directory(
        SimpleNamespace(), "run-php-1", progress=_ignore, cancel_check=_ignore
    )
    assert len(fetch_calls) == 2
    assert first.proof["origin_requests"] == 2
    assert first.proof["resource_counts"] == {
        "Location": 3,
        "Organization": 5,
        "OrganizationAffiliation": 3,
        "Practitioner": 3,
        "PractitionerRole": 3,
    }
    assert first.proof["profiles_used"] == 3
    assert first.proof["profiles_without_npi"] == 0

    # Change live resolver outputs to verify retained replay reuses the first attempt's NPIs deterministically.
    npi_by_slug["alex-example-md"] = "1881881881"
    replayed = await capture_module.capture_primary_health_partners_directory(
        SimpleNamespace(), "run-php-1", progress=_ignore, cancel_check=_ignore, require_retained=True
    )
    assert len(fetch_calls) == 2
    assert replayed.proof["origin_requests"] == 0
    assert replayed.proof["capture_sha256"] == first.proof["capture_sha256"]
    practitioner_npis = {
        resource["identifier"][0]["value"]
        for resource in replayed.resources
        if resource["resourceType"] == "Practitioner"
    }
    assert practitioner_npis == {"1234567893", "1003000126", "1992999876"}


@pytest.mark.asyncio
async def test_capture_emits_plannet_network_and_catalog_edges(tmp_path, monkeypatch):
    """Emit one Plan-Net ntwk Organization linked from PractitionerRole and extractable by catalog sync."""
    _stub_capture_env(tmp_path, monkeypatch)
    capture = await capture_module.capture_primary_health_partners_directory(
        SimpleNamespace(), "run-php-net", progress=_ignore, cancel_check=_ignore
    )

    network_orgs = [
        resource
        for resource in capture.resources
        if resource["resourceType"] == "Organization" and resource["id"] == contract.NETWORK_ORG_ID
    ]
    assert len(network_orgs) == 1
    assert network_orgs[0]["name"] == contract.NETWORK_NAME
    assert network_orgs[0]["alias"] == list(contract.NETWORK_ALIASES)
    assert network_orgs[0]["meta"]["profile"] == [
        "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Network"
    ]
    assert network_orgs[0]["type"][0]["coding"][0]["code"] == "ntwk"
    assert network_orgs[0]["partOf"] == {"reference": f"Organization/{contract.URN}-health-system"}

    roles = [resource for resource in capture.resources if resource["resourceType"] == "PractitionerRole"]
    assert len(roles) == 3
    for role in roles:
        assert role["extension"] == [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": f"Organization/{contract.NETWORK_ORG_ID}"},
            }
        ]
    affiliations = [resource for resource in capture.resources if resource["resourceType"] == "OrganizationAffiliation"]
    assert all("network" not in affiliation for affiliation in affiliations)

    catalog_rows = [
        {
            "resource_type": resource["resourceType"],
            "resource_id": resource["id"],
            "payload_hash": "0" * 64,
            "payload_json": resource,
        }
        for resource in capture.resources
        if resource["resourceType"] in {"Organization", "OrganizationAffiliation", "PractitionerRole"}
    ]
    catalog_batch = extract_fhir_catalog_batch(catalog_rows, profile="raw_fhir")
    declared_networks = [org for org in catalog_batch.organizations if org.declared_network]
    assert len(declared_networks) == 1
    assert declared_networks[0].resource_id == contract.NETWORK_ORG_ID
    assert declared_networks[0].name == contract.NETWORK_NAME
    assert declared_networks[0].aliases == contract.NETWORK_ALIASES
    assert len(catalog_batch.edges) == 3
    assert all(
        edge.owner_resource_type == "PractitionerRole"
        and edge.network_resource_id == contract.NETWORK_ORG_ID
        and edge.resolution_reason is None
        for edge in catalog_batch.edges
    )


@pytest.mark.asyncio
async def test_fetch_wp_collection_counts_retry_attempts(monkeypatch):
    """Count every HTTP attempt sent across transient retries in origin_requests."""
    outcomes = [0.0, ([{"id": 1}], 1, 1)]

    async def fake_send(_session, _url):
        return outcomes.pop(0)

    monkeypatch.setattr(capture_module, "_send_wp_page_request", fake_send)
    monkeypatch.setattr(capture_module.asyncio, "sleep", _ignore)

    documents, attempts = await capture_module._fetch_wp_collection(None, contract.TEAM_COLLECTION_URL, _ignore)
    assert documents == [{"id": 1}]
    assert attempts == 2


def test_source_identity_and_direct_transport_contract():
    """Verify explicit selection, direct anonymous transport flag, and adapter identity."""
    row = integration.source_row(None)
    assert integration.REQUIRES_PROXY is False
    assert integration.is_source(row)
    assert integration.is_explicit_selection([integration.SOURCE_ID])
    assert integration.endpoint_contract() == {
        "adapter": integration.ADAPTER_ID,
        "transport": integration.TRANSPORT,
        "resources": list(integration.RESOURCE_TYPES),
    }
