# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CarePlus clinic roster reconciliation and prepared-source admission tests."""

import importlib
from collections import Counter
from types import SimpleNamespace

import pytest

from process import careplus_dental_directory_capture as capture
from process import careplus_dental_directory_contract as contract
from process import careplus_dental_directory_integration as integration
from process import careplus_dental_directory_normalization as normalization

_NPI = "1234567893"
_ROOT_RUN = "test-careplus-root"
_PROFILE = "alex-example"


async def _noop():
    return None


def _index(clinics):
    return "".join(f'<a href="/network-dentists/{slug}">Clinic</a>' for slug in sorted(clinics))


def _product_table(network="Dental Associates"):
    names = " ".join(f"Dental Associates {product}" for product in contract.PRODUCTS)
    cells = "".join(f"<td>{network}</td>" for _ in contract.PRODUCTS)
    return f"<h1>{names}</h1><table><tr><td>Dental Provider Network&nbsp;</td>{cells}</tr></table>"


def _payer_page(slug):
    return f"""
    <h1>Dental Associates Example</h1>
    <p>100 Example Street<br><span>Example</span><span>,&nbsp;</span><span>WI</span> 53100<br>
       <a href="tel:+15555550199">555-555-0199</a></p>
    <h2>Dentists and Specialists</h2>
    <a href="{contract.PRACTICE_SCOPE}/dentists/{_PROFILE}"><br>Alex Example, D.D.S.</a><span> - </span>General Dentist<br>
    <a href="{contract.PRACTICE_SCOPE}/locations/{slug}">View Dental Associates</a>
    <h2>Other</h2><a href="{contract.PRACTICE_SCOPE}/dentists/outsider">Outsider</a>
    """


def _practice_card(profile, name="Alex Example, D.D.S.", specialty="General Dentistry"):
    return f'<a href="/find-a-dentist/{profile}"><div><h5>{name}</h5><h5>{specialty}</h5></div></a>'


def _practice_page(cards=None):
    rendered = "".join(cards) if cards is not None else _practice_card(_PROFILE)
    return f"""
    <h2>Related</h2><a href="/find-a-dentist/outsider">Not a clinician in this roster</a>
    <h2 id="roster">Meet Our Dentists</h2>{rendered}
    <h2>Other</h2><a href="/find-a-dentist/another-outsider">Also outside the roster</a>
    """


async def _snapshot(unknown_profile=False, extra_practice_profile=None):
    requested_urls = []
    differing_clinic = min(contract.EXPECTED_CLINICS)

    async def fetch(url):
        requested_urls.append(url)
        if url == contract.INDEX_URL:
            return _index(contract.EXPECTED_CLINICS)
        if url == contract.PRODUCTS_URL:
            return _product_table()
        slug = url.rsplit("/", 1)[-1]
        if url.startswith(contract.INDEX_URL):
            return _payer_page(slug)
        assert url.startswith(contract.PRACTICE_SCOPE)
        if unknown_profile and slug == differing_clinic:
            return _practice_page([_practice_card("different-clinician", "Other Clinician, D.D.S.")])
        cards = [_practice_card(_PROFILE)]
        if extra_practice_profile and slug == differing_clinic:
            cards.append(_practice_card(extra_practice_profile, "Extra Clinician, D.D.S.", "Prosthodontics"))
        return _practice_page(cards)

    snapshot = await capture.fetch_snapshot(fetch)
    assert len(requested_urls) == 2 + 2 * len(contract.EXPECTED_CLINICS)
    assert len(snapshot["documents_by_url"]) == len(requested_urls)
    return snapshot


def test_source_markup_requires_reviewed_products_and_all_clinics():
    contract.validate_product_scope(_product_table())
    assert contract.parse_index(_index(contract.EXPECTED_CLINICS)) == sorted(contract.EXPECTED_CLINICS)
    with pytest.raises(ValueError, match="clinic_inventory_changed"):
        contract.parse_index(_index(contract.EXPECTED_CLINICS - {min(contract.EXPECTED_CLINICS)}))
    with pytest.raises(ValueError, match="individual_product_scope_changed"):
        contract.validate_product_scope(_product_table("Another Dental Group"))
    with pytest.raises(ValueError, match="url_invalid"):
        contract.validated_url("https://www.careplusdentalplans.com:8443/network-dentists")
    empty_name_page = (
        "<h2>Meet Our Dentists</h2>"
        '<a href="/find-a-dentist/alex-example"><h5></h5><h5>General Dentistry</h5></a>'
        "<h2>Related</h2>"
    )
    with pytest.raises(ValueError, match="practice_roster_entry_invalid"):
        contract.parse_practice_roster(empty_name_page)
    optional_specialty_page = (
        "<h2>Meet Our Dentists</h2>"
        '<a href="/find-a-dentist/alex-example"><h5>Alex Example, D.D.S.</h5><h5></h5></a>'
        "<h2>Related</h2>"
    )
    assert contract.parse_practice_roster(optional_specialty_page) == {
        _PROFILE: {"name": "Alex Example, D.D.S.", "specialty": ""}
    }


@pytest.mark.asyncio
async def test_exact_scopes_use_practice_roster_and_enforce_overlap_tripwires():
    snapshot = await _snapshot()
    clinics = snapshot["clinics"]
    first_clinic = min(clinics)
    assert clinics[first_clinic]["payer_roster"] == {
        _PROFILE: {"name": "Alex Example, D.D.S.", "specialty": "General Dentist"}
    }
    assert clinics[first_clinic]["practice_roster"] == {
        _PROFILE: {"name": "Alex Example, D.D.S.", "specialty": "General Dentistry"}
    }
    resources = normalization.normalized_resources(clinics, {_PROFILE: _NPI})
    assert Counter(resource["resourceType"] for resource in resources) == {
        "Location": 14,
        "Organization": 15,
        "OrganizationAffiliation": 14,
        "Practitioner": 1,
        "PractitionerRole": 14,
    }
    practitioner = next(resource for resource in resources if resource["resourceType"] == "Practitioner")
    assert practitioner["id"] == f"careplus-practitioner-{_PROFILE}"
    network = next(resource for resource in resources if resource["meta"]["profile"][0].endswith("plannet-Network"))
    roles = [resource for resource in resources if resource["resourceType"] == "PractitionerRole"]
    assert len({role["location"][0]["reference"] for role in roles}) == 14
    assert all(role["practitioner"]["reference"] == f"Practitioner/careplus-practitioner-{_PROFILE}" for role in roles)
    assert all(role["extension"][0]["valueReference"]["reference"] == f"Organization/{network['id']}" for role in roles)
    assert all(role["specialty"][0]["coding"][0]["code"] == "1223G0001X" for role in roles)
    with pytest.raises(ValueError, match="npi_completeness_unverified"):
        normalization.normalized_resources(clinics, {})
    mismatched_clinics = (await _snapshot(unknown_profile=True))["clinics"]
    report = normalization.roster_evidence(mismatched_clinics)
    assert report["clinics_with_roster_conflict"] == 1
    assert report["clinics_with_shared_clinicians"] == 13
    assert report["payer_only"] == {first_clinic: [_PROFILE]}
    assert report["practice_only"] == {first_clinic: ["different-clinician"]}
    with pytest.raises(ValueError, match="roster_completeness_unverified"):
        normalization.normalized_resources(mismatched_clinics, {_PROFILE: _NPI})

    extended_clinics = (await _snapshot(extra_practice_profile="extra-clinician"))["clinics"]
    extended_report = normalization.roster_evidence(extended_clinics)
    assert extended_report["clinics_with_shared_clinicians"] == 14
    assert extended_report["practice_only"] == {first_clinic: ["extra-clinician"]}
    extended_resources = normalization.normalized_resources(
        extended_clinics, {_PROFILE: _NPI, "extra-clinician": "1982944989"}
    )
    extra_role = next(
        resource
        for resource in extended_resources
        if resource["resourceType"] == "PractitionerRole"
        and resource["id"] == f"careplus-role-{first_clinic}-extra-clinician"
    )
    assert extra_role["specialty"][0]["coding"][0]["code"] == "1223P0700X"


@pytest.mark.asyncio
async def test_unmatched_clinicians_emit_without_npi_above_floor_and_reject_conflicts():
    snapshot = await _snapshot()
    clinics = snapshot["clinics"]
    first_clinic = min(clinics)
    verified_npis = ["1234567893", "1619655578", "1235243890", "1457490245"]
    for idx, npi in enumerate(verified_npis, 1):
        slug = f"verified-{idx}"
        clinics[first_clinic]["payer_roster"][slug] = {
            "name": f"Verified {idx}, D.D.S.",
            "specialty": "General Dentist",
        }
        clinics[first_clinic]["practice_roster"][slug] = {
            "name": f"Verified {idx}, D.D.S.",
            "specialty": "General Dentistry",
        }
    clinics[first_clinic]["practice_roster"]["informal-clinician"] = {
        "name": "Informal Clinician, D.D.S.",
        "specialty": "Oral & Maxillofacial Surgery",
    }
    npi_by_profile = {_PROFILE: "1174631089", **{f"verified-{idx}": npi for idx, npi in enumerate(verified_npis, 1)}}
    resources = normalization.normalized_resources(clinics, npi_by_profile)
    unmatched_prac = next(
        resource for resource in resources if resource["id"] == "careplus-practitioner-informal-clinician"
    )
    assert unmatched_prac["identifier"] == [{"system": "urn:careplus-dental:profile-id", "value": "informal-clinician"}]
    unmatched_role = next(
        resource for resource in resources if resource["id"] == f"careplus-role-{first_clinic}-informal-clinician"
    )
    assert unmatched_role["specialty"][0]["coding"][0]["code"] == "1223S0112X"
    long_slug = "very-long-hyphenated-clinician-profile-identifier-exceeding-sixty-four-chars"
    assert len(normalization._bounded_resource_id("careplus-role", f"{first_clinic}-{long_slug}")) <= 64

    clinics[first_clinic]["practice_roster"]["second-unmatched"] = {
        "name": "Second Unmatched, D.D.S.",
        "specialty": "General Dentistry",
    }
    with pytest.raises(ValueError, match="npi_completeness_unverified"):
        normalization.normalized_resources(clinics, npi_by_profile)

    clinics[sorted(clinics)[1]]["practice_roster"]["verified-1"] = {
        "name": "Different Name, D.D.S.",
        "specialty": "General Dentistry",
    }
    with pytest.raises(ValueError, match="practice_roster_name_conflict"):
        normalization.validate_roster_alignment(clinics)


def test_npi_reconciliation_splits_verified_pure_unmatched_and_hard_conflicts():
    profile_by_row = {
        "1": (_PROFILE, "office-one", "alex example"),
        "2": (_PROFILE, "office-two", "alex example"),
        "3": ("unmatched-doc", "office-two", "informal example"),
        "4": ("ambiguous-doc", "office-two", "other example"),
        "5": ("state-only-doc", "office-two", "state example"),
    }
    decisions = [
        ("1", _NPI, "tier_1a_address_key"),
        ("2", None, "unmatched"),
        ("3", None, "unmatched"),
        ("4", None, "ambiguous"),
        ("5", "1619655578", "tier_3_state_unique"),
    ]
    qualified, diagnostics = normalization.reconcile_npis(profile_by_row, decisions)
    assert qualified == {_PROFILE: _NPI}
    assert diagnostics["unmatched"] == {
        "state-only-doc": {"clinics": ["office-two"], "tiers": ["tier_3_state_unique"]},
        "unmatched-doc": {"clinics": ["office-two"], "tiers": ["unmatched"]},
    }
    assert diagnostics["conflicts"] == {
        "ambiguous-doc": {"clinics": ["office-two"], "tiers": ["ambiguous"]},
    }
    decisions[1] = ("2", None, "office_ambiguous")
    assert normalization.reconcile_npis(profile_by_row, decisions)[0] == {}
    decisions[1] = ("2", None, "unmatched")
    decisions[2] = ("3", _NPI, "tier_1b_premise_key")
    reconciled, dup_diag = normalization.reconcile_npis(profile_by_row, decisions)
    assert reconciled == {}
    assert dup_diag["conflicts"][_PROFILE] == {"tiers": ["duplicate_npi_across_source_profiles"]}
    assert dup_diag["conflicts"]["unmatched-doc"] == {"tiers": ["duplicate_npi_across_source_profiles"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("has_conflict", [False, True])
async def test_capture_replays_the_same_run_and_persists_qualification(monkeypatch, tmp_path, has_conflict):
    snapshot = await _snapshot(unknown_profile=has_conflict)
    calls = Counter()

    async def download(cancel):
        calls["download"] += 1
        return snapshot

    async def resolve(directory, clinics, cancel):
        calls["resolve"] += 1
        return (
            {_PROFILE: _NPI},
            {
                "by_tier": {"tier_1a_address_key": 14},
                "unmatched": {},
                "conflicts": {},
                "verified_profiles": 1,
                "unmatched_profiles": 0,
                "total_profiles": 1,
            },
        )

    monkeypatch.setattr(capture, "_download_snapshot", download)
    monkeypatch.setattr(capture, "resolve_npis", resolve)

    async def acquire(retained):
        return await capture.capture_careplus_dental_directory(
            None, _ROOT_RUN, progress=None, cancel_check=_noop, require_retained=retained, artifact_root=tmp_path
        )

    if has_conflict:
        for retained in (False, True):
            with pytest.raises(ValueError, match="roster_completeness_unverified"):
                await acquire(retained)
    else:
        first = await acquire(False)
        second = await acquire(True)
        assert list(first.iter_resources()) == list(second.iter_resources())
        assert second.proof["retained_raw_reused"] is True
        assert first.proof["capture_sha256"] == second.proof["capture_sha256"]
        assert first.proof["capture_format_version"] == contract.CAPTURE_FORMAT_VERSION
        assert first.proof["clinician_profiles"] == {"total": 1, "with_verified_npi": 1, "without_npi": 0}
        assert first.proof["clinician_clinic_roles"] == {"total": 14, "with_verified_npi": 14, "without_npi": 0}
    assert calls == {"download": 1, "resolve": 1}
    assert len(list(tmp_path.glob("*/qualification.json"))) == 1


@pytest.mark.asyncio
async def test_integration_copies_only_qualified_resources(monkeypatch):
    snapshot = await _snapshot()
    resources = normalization.normalized_resources(snapshot["clinics"], {_PROFILE: _NPI})
    count_by_family = dict(Counter(resource["resourceType"] for resource in resources))
    directory = SimpleNamespace(
        source_proxy=SimpleNamespace(
            current_run=lambda: SimpleNamespace(
                enabled=lambda source_record: False, expected_binding=None, bindings={}, credentials={}
            )
        ),
        _credential_spec_for_source=lambda source_record: None,
        FHIRAcquisitionContext=SimpleNamespace,
        parse_fhir_resource=lambda source_id, resource, **options: (resource["resourceType"], resource),
    )
    source_by_field = {
        **integration.source_row(None),
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id=_ROOT_RUN, dataset_id="candidate", retry_of_run_id=None
        ),
        "_endpoint_dataset_id": "candidate",
        "_resource_hash_contract": "test-hash-contract",
    }
    writes = Counter()

    async def persist(family, rows):
        writes[family] += len(rows)
        return len(rows)

    async def acquire(*args, **kwargs):
        return capture.CompletedCarePlusCapture(resources, {"resource_counts": count_by_family})

    monkeypatch.setattr(capture, "capture_careplus_dental_directory", acquire)
    monkeypatch.setattr(integration.source_policy, "is_source_storage_required", lambda: False)
    import_summary = await integration.import_group(
        directory, source_by_field, run_id="test", persist=persist, progress_callback=None, cancel_check=_noop
    )
    assert import_summary[0] == [integration.SOURCE_ID]
    assert import_summary[2] == writes == count_by_family
    assert integration.ADAPTER_ID == "careplus-dental-directory-html-v1"
    directory_module = importlib.import_module("process.provider_directory_fhir")
    endpoint = directory_module._provider_directory_api_endpoint_row(integration.source_row(None))
    assert endpoint["endpoint_id"] == "c2174e9bbeefd34bf7528ee0eeb4fe5623b2602aec520d3d8a07cbac619e6951"
