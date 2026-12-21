import copy
import datetime as dt
import json
import re
from pathlib import Path

import pytest

from scripts import generate_provider_directory_support_docs as generator
from tests.provider_directory_endpoint_acquisition_test_support import synthetic_verification_snapshot


def test_rendered_support_matrix_represents_each_manifest_entry_once():
    """The generated inventory and live-proof tables cover every tracked source."""
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)

    rendered_document = generator.render_markdown(manifest)
    configured_table = rendered_document.split("| Source | Configured support |", 1)[1].split(
        "## Known Not Importable", 1
    )[0]
    configured_rows = [line for line in configured_table.splitlines() if line.startswith("| ")][1:]
    entry_ids = [entry["entry_id"] for entry in manifest["entries"]]

    assert len(configured_rows) == len(entry_ids)
    assert all(
        configured_row.count(f"`{entry_id}`") == 1 for configured_row, entry_id in zip(configured_rows, entry_ids)
    )
    assert "OAuth2 client credentials | Bulk" in rendered_document
    assert "Cigna (`cigna`) | Acquisition-configured | None | REST" in rendered_document
    assert (
        "Excellus BlueCross BlueShield (`excellus-provider-directory`) | Acquisition-configured | None | REST | "
        "InsurancePlan, Location, Organization, OrganizationAffiliation, Practitioner, PractitionerRole | "
        "https://fhir.excellusbcbs.com/fhir/api" in rendered_document
    )
    assert "six populated Plan-Net collections" in rendered_document
    assert (
        "Michigan (`michigan`) | Acquisition-configured | None | REST | Location, Organization, OrganizationAffiliation, Practitioner, PractitionerRole"
        in rendered_document
    )
    assert (
        "CareSource (`caresource`) | Acquisition-configured | None | REST | InsurancePlan, PractitionerRole, Practitioner, Organization, Location, HealthcareService, OrganizationAffiliation, Endpoint"
        in rendered_document
    )
    assert "processed and unique candidate resource IDs equal unchanged post-scan census" in rendered_document
    assert "No product membership is inferred from the catalog row" in rendered_document
    assert "supports configured _count=100 and _count=75 searches" in rendered_document
    assert (
        "ALOHR (`alohr`) | Acquisition-configured | Private connector | GraphQL | Practitioner, Organization, Location, PractitionerRole | https://"
        in rendered_document
    )
    assert (
        "UnitedHealthcare Official Provider Files (`uhc-provider-files`) | Probe-only | None | Probe | None configured"
        in rendered_document
    )
    assert (
        "Horizon NJ (`horizon-nj`) | Probe-only | OAuth2 client credentials | Probe | None configured"
        in rendered_document
    )
    assert (
        "AmeriHealth Caritas Carrier Directory (`amerihealth-caritas-carrier`) | Acquisition-configured | None | REST | InsurancePlan, Location, Organization, OrganizationAffiliation, Practitioner, PractitionerRole"
        in rendered_document
    )
    assert "AmeriHealth Caritas DC (`amerihealth-dc`) | Probe-only" in rendered_document
    assert "clears plan_name and does not claim NH product membership" in rendered_document
    assert "Exhaustive equivalence with plan-code bases" in rendered_document


def test_rendered_support_matrix_separates_live_evidence_and_blockers():
    """Configured access and observed publication remain distinct."""
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    rendered_document = generator.render_markdown(manifest)

    assert (
        "Historical source and probe notes retained in limitations are not new live verification" in rendered_document
    )
    assert "## Observed Live Verification" in rendered_document
    assert (
        "| Terminal status | Resource completion | Derived artifacts | Unified/API readiness | Readiness observed at |"
        in rendered_document
    )
    assert (
        "| ALOHR (`alohr`) | Not recorded | Not recorded | Not recorded | Not recorded | Not recorded |"
        in rendered_document
    )
    assert (
        "| Idaho (`idaho`) | Not recorded | Not recorded | Not recorded | Not recorded | Not recorded |"
        in rendered_document
    )
    assert "scripts/update_provider_directory_verification.py" in rendered_document
    assert "## Known Not Importable" in rendered_document
    assert "Chorus Community Health Plans" in rendered_document
    assert "First Medical Health Plan, Inc." in rendered_document
    assert "Territory of Puerto Rico" in rendered_document
    assert "User token | Required" in rendered_document
    assert "[campaign report]" not in rendered_document


PLAN_NET_BATCH_CARRIER_ENTRIES = (
    "The Health Plan Medicare (`the-health-plan`)",
    "Fallon Health (`fallon-health`)",
    "Johns Hopkins Advantage MD (`johns-hopkins-advantage-md`)",
    "Johns Hopkins Priority Partners (`johns-hopkins-priority-partners`)",
    "Viva Health (`viva-health`)",
    "South Country Health Alliance (`south-country`)",
    "Advanced Health (`advanced-health`)",
    "VNS Health (`vns-health`)",
    "MMM Healthcare Medicare Advantage (`mmm-medicare-advantage`)",
    "MMM Multihealth Medicaid (`mmm-multihealth-medicaid`)",
    "Health First Health Plans (`health-first-fl`)",
    "Zing Health (`zing-health`)",
    "MCS Classicare (`mcs`)",
    "HealthTeam Advantage (`healthteam-advantage`)",
    "AllCare Health (`allcare`)",
    "AIDS Healthcare Foundation (`ahf`)",
    "Hamaspik Choice (`hamaspik`)",
    "Trillium Health Resources (`trillium`)",
    "Cascade Health Alliance (`cascade-health-alliance`)",
    "McLaren Health Plan (`mclaren`)",
    "Alliant Health Plans (`alliant`)",
)


_REST_ACQUISITION_CARRIER_ENTRIES = (
    "SelectHealth Provider Directory (`selecthealth`)",
    "Blue Cross and Blue Shield of North Carolina (`bcbs-north-carolina`)",
    "Blue Cross Blue Shield of Michigan (`bcbs-michigan`)",
    "Blue Cross and Blue Shield of Louisiana (`bcbs-louisiana`)",
    "Blue Cross Blue Shield of Massachusetts (`bcbs-massachusetts`)",
    "Blue Cross and Blue Shield of Kansas City (`blue-kc`)",
    "Blue Cross of Idaho (`bcbs-idaho`)",
    "Centene (`centene`)",
    "CareFirst BlueCross BlueShield Medicare Advantage (`carefirst-mapd`)",
    "CareFirst BlueCross BlueShield Employer Group Waiver Plan (`carefirst-egwp`)",
    "CareFirst BlueCross BlueShield Medicare Advantage Dual Prime (`carefirst-dsnp`)",
    "CareFirst BlueCross BlueShield Community Health Plan Maryland (`carefirst-chpmd`)",
    "Hawaii Medical Service Association (`hmsa`)",
    "Medica (`medica`)",
    "Blue Cross & Blue Shield of Rhode Island (`bcbs-rhode-island`)",
    "Network Health Wisconsin (`network-health-wi`)",
    "CountyCare Health Plan (`countycare`)",
    "Univera Healthcare (`univera`)",
    "Blue Shield of California (`blue-shield-ca`)",
    "GlobalHealth (`globalhealth`)",
    "Upper Peninsula Health Plan MI Coordinated Health (D-SNP) (`uphp-dsnp`)",
    "Neighborhood Health Plan of Rhode Island (`nhpri`)",
    "American Health Advantage (`american-health-advantage`)",
    "Patrius Health (`patrius-health`)",
    "Essence Healthcare (`essence-healthcare`)",
    "Providence Health Plan (`providence-health-plan`)",
    "Medical Mutual of Ohio (`medmutual`)",
    "Blue Cross and Blue Shield of Nebraska (`bcbs-nebraska`)",
    "Premera Blue Cross (`premera`)",
    "SummaCare (`summacare`)",
    "UCare (`ucare`)",
    "Sentara Health Plans / Optima Health / AvMed (`sentara-avmed`)",
    "Paramount Health Care (`paramount`)",
    "Regence (`regence`)",
    "Asuris Northwest Health (`asuris`)",
    "BridgeSpan Health (`bridgespan`)",
    "Health Advantage (`health-advantage`)",
    "Arkansas Blue Cross and Blue Shield Medicare (`arkansas-bcbs-medicare`)",
    "Independent Health (`independent-health`)",
    "CDPHP (`cdphp`)",
    "Quartz Health Solutions (`quartz`)",
    "Health Plan of Nevada and Sierra Health and Life (`hpn-shl`)",
    "MercyCare Health Plans (`mercycare`)",
    "AmeriHealth Caritas Ohio (`amerihealth-caritas-oh`)",
    "Keystone First (`keystone-first-pa`)",
    "Select Health of South Carolina (`select-health-sc`)",
    "PerformCare New Jersey (`performcare-nj`)",
)


def test_rendered_inventory_summary_and_access_requirements():
    """Inventory totals and access requirements remain separate from live proof."""
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    rendered_document = generator.render_markdown(manifest)

    assert "## Inventory Summary" in rendered_document
    assert "| Acquisition-configured | 135 |" in rendered_document
    assert "| Externally supported | 0 |" in rendered_document
    assert "| Probe-only | 12 |" in rendered_document
    assert "| Known not importable | 3 |" in rendered_document
    assert "| Total tracked | 150 |" in rendered_document
    for carrier_entry in _REST_ACQUISITION_CARRIER_ENTRIES:
        assert f"{carrier_entry} | Acquisition-configured | None | REST" in rendered_document
    assert "### Credentialed Or Registered Access" in rendered_document
    assert (
        "Aetna Commercial/Medicare (`aetna-commercial-medicare`) | Acquisition-configured | OAuth2 client credentials | Required"
        in rendered_document
    )
    assert (
        "HealthPartners (`healthpartners`) | Acquisition-configured | OAuth2 client credentials | Required"
        in rendered_document
    )
    assert "Horizon NJ (`horizon-nj`) | Probe-only | OAuth2 client credentials | Required" in rendered_document
    assert "(`highmark-hm`) | Acquisition-configured | API key | Required" in rendered_document
    assert "ALOHR (`alohr`) | Acquisition-configured | Private connector | Required" in rendered_document
    assert (
        "First Medical Health Plan, Inc. (`provider-directory-blocked-first-medical-pr`) | Not supported | User token | Required"
        in rendered_document
    )
    assert "| Registration | Reviewed at | Review valid through |" in rendered_document
    aetna_row = next(
        candidate_line
        for candidate_line in rendered_document.splitlines()
        if candidate_line.startswith("| Aetna Commercial/Medicare (`aetna-commercial-medicare`) |")
        and "| Bulk |" in candidate_line
    )
    assert "| Required | 2026-11-26 | 2027-01-10 |" in aetna_row
    assert "OAuth2 client credentials and Bulk" in aetna_row
    cigna_row = next(
        candidate_line
        for candidate_line in rendered_document.splitlines()
        if candidate_line.startswith("| Cigna (`cigna`) |")
    )
    assert "| Not required | 2026-11-26 | 2027-01-10 |" in cigna_row
    assert "Sequential REST pagination" in cigna_row


def test_rendered_plan_net_batch_rows_are_anonymous_rest():
    """Registration-only Plan-Net entries render as anonymous REST acquisition rows."""
    rendered_document = generator.render_markdown(generator.load_manifest(generator.DEFAULT_MANIFEST))

    for carrier_entry in PLAN_NET_BATCH_CARRIER_ENTRIES:
        assert f"{carrier_entry} | Acquisition-configured | None | REST" in rendered_document


def test_upmc_manifest_entry_is_public_a7_bulk_support():
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    rendered_document = generator.render_markdown(manifest)
    entry = next(candidate for candidate in manifest["entries"] if candidate["entry_id"] == "upmc")
    support = manifest["support_documentation"]["entry_support"]["upmc"]

    assert entry["classification"] == "bulk_acquisition"
    assert entry["resource_profile"] == "A7"
    assert support["method"] == "bulk"
    assert "UPMC Health Plan (`upmc`) | Acquisition-configured | None | Bulk" in rendered_document


def test_caresource_manifest_entry_is_public_carrier_level_r8_rest_support():
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    entry = next(item for item in manifest["entries"] if item["entry_id"] == "caresource")
    support = manifest["support_documentation"]["entry_support"]["caresource"]

    assert entry["owner_id"] == "caresource-provider-directory"
    assert entry["source_ids"] == ["pdfhir_b627b38e07cae99151baa4b7"]
    assert entry["canonical_base"] == (
        "https://orchestrateserver.caresource.careevolution.com/api/fhir/provider-directory"
    )
    assert entry["classification"] == "acquisition"
    assert entry["resource_profile"] == "R8"
    assert entry["resources"] == [
        "InsurancePlan",
        "PractitionerRole",
        "Practitioner",
        "Organization",
        "Location",
        "HealthcareService",
        "OrganizationAffiliation",
        "Endpoint",
    ]
    assert support["access_requirement"] == "none"
    assert support["requires_registration"] is False
    assert support["method"] == "rest"
    assert "No product membership is inferred" in support["limitation"]


def test_alohr_manifest_requires_fresh_four_resource_graphql_proof():
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    alohr_entry = next(
        manifest_entry for manifest_entry in manifest["entries"] if manifest_entry["entry_id"] == "alohr"
    )
    alohr_support = manifest["support_documentation"]["entry_support"]["alohr"]
    alohr_verification = generator.load_verification_snapshot(generator.DEFAULT_VERIFICATION_SNAPSHOT)["entries"][
        "alohr"
    ]

    assert alohr_entry["classification"] == "acquisition"
    assert alohr_entry["launch_mode"] == "create"
    assert alohr_entry["resource_profile"] == "G4"
    assert alohr_entry["resources"] == [
        "Practitioner",
        "Organization",
        "Location",
        "PractitionerRole",
    ]
    assert "external_run_id" not in alohr_entry
    assert alohr_support["support_level"] == "acquisition-configured"
    assert alohr_support["method"] == "graphql"
    assert "documented_resources" not in alohr_support
    assert alohr_verification["access_verification"] == "not_recorded"
    assert alohr_verification["proof_state"] == "not_recorded"
    assert alohr_verification["terminal_status"] is None
    assert "publication_readiness" not in alohr_verification
    assert "current_observation" not in alohr_verification
    assert "terminal_evidence" not in alohr_verification
    assert "OrganizationAffiliation" not in json.dumps(alohr_verification)
    assert "357802" not in json.dumps(alohr_verification)


def test_rendered_live_proof_summarizes_resource_rows():
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    rendered_document = generator.render_markdown(
        manifest, verification_snapshot=synthetic_verification_snapshot(manifest)
    )

    assert "| Rows by resource |" in rendered_document
    assert "| Idaho (`idaho`) | Current | Succeeded | Complete | Promoted | Ready |" in rendered_document
    assert (
        "| Cigna (`cigna`) | Current | Succeeded | Complete | Superseded (Promoted) | Superseded (Ready) |"
        in rendered_document
    )
    assert "HealthcareService: 3" in rendered_document
    assert "Location: 3" in rendered_document


@pytest.mark.parametrize(
    "field_name, value, message",
    [
        ("support_level", "live", "invalid support level"),
        ("access_requirement", "password", "invalid access requirement"),
        ("method", "ftp", "invalid method"),
    ],
)
def test_validate_manifest_rejects_uncontrolled_metadata_values(field_name, value, message):
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    manifest["support_documentation"]["entry_support"]["idaho"][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_manifest(manifest)


def test_validate_manifest_rejects_missing_or_extra_entry_metadata():
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    entry_support = manifest["support_documentation"]["entry_support"]
    entry_support.pop("idaho")
    entry_support["not-a-manifest-entry"] = copy.deepcopy(entry_support["molina"])

    with pytest.raises(generator.SupportDocumentationError, match="missing metadata.*metadata without"):
        generator.validate_manifest(manifest)


@pytest.mark.parametrize(
    ("field_name", "value", "message"),
    [
        ("requires_registration", "no", "requires_registration must be boolean"),
        ("reviewed_at", "10 July 2026", "reviewed_at must be an ISO date"),
    ],
)
def test_validate_manifest_rejects_uncontrolled_access_review_metadata(
    field_name,
    value,
    message,
):
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    manifest["support_documentation"]["entry_support"]["idaho"][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_manifest(manifest)


def test_validate_manifest_rejects_registration_access_contradictions():
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    entry_support = manifest["support_documentation"]["entry_support"]
    entry_support["idaho"]["requires_registration"] = True

    with pytest.raises(generator.SupportDocumentationError, match="public access"):
        generator.validate_manifest(manifest)

    entry_support["idaho"]["requires_registration"] = False
    entry_support["aetna-commercial-medicare"]["requires_registration"] = False

    with pytest.raises(generator.SupportDocumentationError, match="requires registration"):
        generator.validate_manifest(manifest)


@pytest.mark.parametrize(
    ("field_name", "value", "message"),
    [
        ("canonical_base", "http://example.test/fhir", "credential-free HTTPS URL"),
        ("source_ids", ["short-id"], "full pdfhir IDs"),
        ("resources", ["Doctor"], "unique known resource types"),
    ],
)
def test_validate_manifest_rejects_invalid_endpoint_contract(
    field_name,
    value,
    message,
):
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    manifest["entries"][0][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_manifest(manifest)


def test_validate_manifest_rejects_external_support_without_documented_resources():
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    entry = next(item for item in manifest["entries"] if item["entry_id"] == "alohr")
    support = manifest["support_documentation"]["entry_support"]["alohr"]
    entry.update(
        {
            "classification": "external",
            "launch_mode": "external_completed",
            "external_run_id": "run_11111111111111111111111111111111",
            "resource_profile": "NONE",
            "resources": [],
        }
    )
    support.update(
        {
            "support_level": "externally-supported",
            "method": "graphql",
            "documented_resources": [
                "Practitioner",
                "Organization",
                "Location",
                "PractitionerRole",
            ],
        }
    )
    support.pop("documented_resources")

    with pytest.raises(generator.SupportDocumentationError, match="requires documented_resources"):
        generator.validate_manifest(manifest)


def test_validate_manifest_rejects_external_method_mismatch():
    manifest = copy.deepcopy(generator.load_manifest(generator.DEFAULT_MANIFEST))
    entry = next(item for item in manifest["entries"] if item["entry_id"] == "alohr")
    support = manifest["support_documentation"]["entry_support"]["alohr"]
    entry.update(
        {
            "classification": "external",
            "launch_mode": "external_completed",
            "external_run_id": "run_11111111111111111111111111111111",
            "resource_profile": "NONE",
            "resources": [],
        }
    )
    support.update(
        {
            "support_level": "externally-supported",
            "method": "rest",
            "documented_resources": [
                "Practitioner",
                "Organization",
                "Location",
                "PractitionerRole",
            ],
        }
    )

    with pytest.raises(generator.SupportDocumentationError, match="external classification"):
        generator.validate_manifest(manifest)


def test_blocker_registry_is_complete_and_shared_with_generated_docs():
    registry = generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY)

    entries = generator.validate_blocker_registry(registry)
    rendered = generator.render_markdown(
        generator.load_manifest(generator.DEFAULT_MANIFEST),
        registry,
    )

    assert len(entries) == 3
    assert all(entry["id"] in rendered for entry in entries)
    assert "Operational state" in rendered
    assert "| Method | Resources | Canonical base |" in rendered
    assert "Not importable | None confirmed | None confirmed" in rendered
    assert "Practitioner, PractitionerRole, Location | None confirmed" in rendered
    assert "| Live verification |" in rendered
    blocked_section = rendered.split("## Known Not Importable", 1)[1].split("## Observed Live Verification", 1)[0]
    for entry in entries:
        rows = [line for line in blocked_section.splitlines() if f"`{entry['id']}`" in line]
        assert len(rows) == 1
        assert rows[0].split("|")[10].strip() == entry["reviewed_at"]
    assert "Reachable Unverified" in rendered


def test_validate_blocker_registry_rejects_unknown_access_requirement():
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    registry["entries"][0]["access_requirement"] = "portal-maybe"

    with pytest.raises(generator.SupportDocumentationError, match="invalid access requirement"):
        generator.validate_blocker_registry(registry)


@pytest.mark.parametrize(
    ("field_name", "value", "message"),
    [
        ("acquisition_method", {}, "invalid acquisition method"),
        ("access_requirement", [], "invalid access requirement"),
        ("operational_status", {}, "invalid operational status"),
    ],
)
def test_validate_blocker_registry_rejects_non_string_control_values(
    field_name,
    value,
    message,
):
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    registry["entries"][0][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_blocker_registry(registry)


@pytest.mark.parametrize(
    ("field_name", "value", "message"),
    [
        ("acquisition_method", "rest", "invalid acquisition method"),
        ("documented_resources", ["Practitioner", "Practitioner"], "unique known resource types"),
        ("documented_resources", [{"type": "Practitioner"}], "unique known resource types"),
        ("canonical_base", "https://example.test/fhir", "canonical_base must be null"),
        (
            "live_verification",
            {"status": "succeeded", "checked_at": "2026-07-10T00:00:00Z"},
            "live_verification must remain not recorded",
        ),
    ],
)
def test_validate_blocker_registry_rejects_false_importability(
    field_name,
    value,
    message,
):
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    registry["entries"][0][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_blocker_registry(registry)


@pytest.mark.parametrize(
    ("field_name", "value", "message"),
    [
        ("operational_status", "maybe", "invalid operational status"),
        ("reviewed_at", "10 July", "reviewed_at must be an ISO date"),
    ],
)
def test_validate_blocker_registry_rejects_uncontrolled_freshness(field_name, value, message):
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    registry["entries"][0][field_name] = value

    with pytest.raises(generator.SupportDocumentationError, match=message):
        generator.validate_blocker_registry(registry)


def test_validate_blocker_registry_rejects_legacy_schema_shape():
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    registry["schema_version"] = 1

    with pytest.raises(generator.SupportDocumentationError, match="schema_version must be 2"):
        generator.validate_blocker_registry(registry)


def test_combined_validation_rejects_blocker_manifest_identity_overlap():
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    registry = copy.deepcopy(generator.load_blocker_registry(generator.DEFAULT_BLOCKER_REGISTRY))
    snapshot = generator.load_verification_snapshot(generator.DEFAULT_VERIFICATION_SNAPSHOT)
    registry["entries"][0]["id"] = "idaho"

    with pytest.raises(generator.SupportDocumentationError, match="overlap runnable"):
        generator.render_markdown(manifest, registry, snapshot)
