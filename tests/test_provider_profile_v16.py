# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Comprehensive contract and canonicalization tests for provider-profile-composer/v16."""

from __future__ import annotations

import copy
from typing import Any

from api import provider_specialty_cache_entries as specialty_cache
from api.provider_profile import (
    compose_provider_profile,
    compose_provider_profile_evidence,
)
from api.provider_profile_canonical_core import (
    clean_entity_display_case,
    normalize_facility_name,
)
from api.provider_profile_canonical_identity_contact import canonicalize_identity_category
from api.provider_profile_composer_parts import (
    PROFILE_COMPOSER_VERSION,
    project_lean_provider_profile,
)

SYNTHETIC_NPI = 1000000004


def _state_fact(
    fact_type: str,
    fact_value: Any,
    *,
    source_id: str,
    record_id: str,
    display: str,
    source_kind: str = "state_regulator",
    **overrides: Any,
) -> dict[str, Any]:
    fact_by_field: dict[str, Any] = {
        "type": fact_type,
        "display": display,
        "value": copy.deepcopy(fact_value),
        "source_kinds": [source_kind],
        "source_ids": [source_id],
        "source_record_id": record_id,
        "source_record_ids": [record_id],
        "assertion_type": "self_reported",
        "verification_status": "not_independently_verified",
        "assertion_count": 1,
        "sensitive": False,
        "public_default": True,
    }
    fact_by_field.update(overrides)
    return fact_by_field


def _state_projection(generation_id: str, categories_by_name: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    return {
        "generation_id": generation_id,
        "profile": {
            "categories": {
                category: {"availability": "available", "items": facts}
                for category, facts in categories_by_name.items()
            },
            "sources": [],
        },
    }


def _fhir_profile(
    generation_id: str, facts_by_type: dict[str, list[dict[str, Any]]], source_ids: list[str]
) -> dict[str, Any]:
    return {
        "generation_id": generation_id,
        "facts": {fact_type: {"items": entries, "total": len(entries)} for fact_type, entries in facts_by_type.items()},
        "sources": [{"source_id": sid} for sid in source_ids],
    }


def test_identity_unifies_variants_and_drops_degree_noise():
    """Unify name formatting variants across sources and drop bare degree-only noise."""
    state_proj = _state_projection(
        "state-id-v16",
        {
            "identity": [
                _state_fact(
                    "name",
                    {"text": "EXAMPLE, JORDAN M, DO"},
                    source_id="state-a",
                    record_id="st:n1",
                    display="EXAMPLE, JORDAN M, DO",
                ),
                _state_fact("name", {"text": "MD"}, source_id="state-b", record_id="st:nj", display="MD"),
            ]
        },
    )
    fhir_prof = _fhir_profile(
        "fhir-id-v16",
        {
            "name": [
                {
                    "value": {"family": "Example", "given": ["Jordan", "Morgan", "Example"], "suffix": ["DO"]},
                    "source_ids": ["payer-a"],
                },
                {"value": {"text": "Dr. Jordan M. Example"}, "source_ids": ["payer-b"]},
            ]
        },
        ["payer-a", "payer-b"],
    )
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=state_proj, fhir_profile=fhir_prof)
    assert composed is not None
    assert composed["composer_version"] == PROFILE_COMPOSER_VERSION == "provider-profile-composer/v16"
    identity_facts = composed["categories"]["identity"]["items"]
    assert len(identity_facts) == 1
    assert identity_facts[0]["display"] == "Jordan Morgan Example, DO"
    assert identity_facts[0]["value"]["given"] == ["Jordan", "Morgan"]
    assert identity_facts[0]["value"]["family"] == "Example"


def test_identity_protects_colliding_surnames_and_compound_middle_names():
    """Never strip surnames colliding with credentials or drop multi-token middle names."""
    for raw_name, expected_display in (
        ("Do, Minh, MD", "Minh Do, MD"),
        ("Minh Do, MD", "Minh Do, MD"),
        ("DO, MINH", "Minh Do"),
        ("Dr. Minh Do", "Minh Do"),
        ("Dr. Minh Do, DO", "Minh Do, DO"),
        ("Jan Van Der Berg, MD", "Jan Van Der Berg, MD"),
        ("Jose De La Cruz, MD", "Jose De La Cruz, MD"),
        ("Jane Van Do", "Jane Van Do"),
    ):
        category_by_field = {
            "availability": "available",
            "items": [
                _state_fact(
                    "name", {"text": raw_name}, source_id="state-a", record_id=f"st:{raw_name}", display=raw_name
                )
            ],
        }
        canonicalize_identity_category(category_by_field)
        assert len(category_by_field["items"]) == 1
        assert category_by_field["items"][0]["display"] == expected_display


def test_contact_deduplicates_phones_faxes_emails_and_drops_street_noise():
    """Normalize E.164 phone/fax numbers, drop non-telecom street noise, and retain evidence."""
    fhir_prof = _fhir_profile(
        "fhir-contact-v16",
        {
            "contact": [
                {
                    "value": {"system": "phone", "value": "1-555-014-0199", "use": "work", "rank": 1},
                    "source_ids": ["payer-a"],
                },
                {
                    "value": {
                        "system": "phone",
                        "value": "(555) 014-0199",
                        "address": {"line1": "100 Main St", "city": "Exampleton", "state": "CT"},
                    },
                    "source_ids": ["payer-b"],
                },
                {"value": {"system": "fax", "value": "555.014.0188", "use": "work"}, "source_ids": ["payer-a"]},
                {"value": {"system": "email", "value": "Clinic@Example.Invalid"}, "source_ids": ["payer-a"]},
                {"value": {"system": "email", "value": "clinic@example.invalid"}, "source_ids": ["payer-b"]},
                {"value": {"city": "Exampleton", "state": "CT", "line1": "100 Main St"}, "source_ids": ["payer-a"]},
            ]
        },
        ["payer-a", "payer-b"],
    )
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=None, fhir_profile=fhir_prof)
    assert composed is not None
    contact_facts = composed["categories"]["contact"]["items"]
    assert [fact["display"] for fact in contact_facts] == [
        "Phone: (555) 014-0199",
        "Fax: (555) 014-0188",
        "Email: clinic@example.invalid",
    ]
    assert contact_facts[0]["value"]["e164"] == "+15550140199"
    assert composed["overview"]["primary_phone"] == "(555) 014-0199"
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=None,
        fhir_evidence={"facts": fhir_prof["facts"]},
        provider_profile=composed,
    )
    assert evidence_by_key is not None
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["contact"]["items"]) == 5


def _license_state_projection() -> dict[str, Any]:
    ct_by_field = {"state": "CT", "license_number": "1.027670", "status": "Active"}
    md_doc_by_field = {"state": "MD", "license_number": "D0012345", "license_type": "Physician", "status": "Active"}
    md_cds_by_field = {
        "state": "MD",
        "license_number": "12345",
        "license_type": "Controlled Dangerous Substance",
        "status": "Active",
    }
    return _state_projection(
        "state-lic-v16",
        {
            "licenses": [
                _state_fact(
                    "state_licensure_record",
                    ct_by_field,
                    source_id="ct-board",
                    record_id="ct:1",
                    display="CT — 1.027670 (Active)",
                ),
                _state_fact(
                    "state_licensure_record",
                    md_doc_by_field,
                    source_id="md-board",
                    record_id="md:1",
                    display="MD — D0012345 (Active)",
                ),
                _state_fact(
                    "state_licensure_record",
                    md_cds_by_field,
                    source_id="md-board",
                    record_id="md:2",
                    display="MD — 12345 (Active)",
                ),
            ]
        },
    )


def test_licenses_canonicalize_across_state_formats_and_guard_same_state_classes():
    """Unify CT/NJ formats across boards and FHIR while keeping distinct state classes fenced."""
    fhir_prof = _fhir_profile(
        "fhir-lic-v16",
        {
            "qualification_detail": [
                {
                    "value": {"code_codes": [{"code": "27670", "display": "CT Medical License Number"}]},
                    "source_ids": ["payer-a"],
                },
                {
                    "value": {"code_codes": [{"code": "25MA09999900", "display": "State Medical License Number"}]},
                    "source_ids": ["payer-b"],
                },
            ]
        },
        ["payer-a", "payer-b"],
    )
    composed = compose_provider_profile(
        SYNTHETIC_NPI, state_projection=_license_state_projection(), fhir_profile=fhir_prof
    )
    assert composed is not None
    license_facts = composed["categories"]["licenses"]["items"]
    assert len(license_facts) == 4
    ct_facts = [fact for fact in license_facts if fact["display"].startswith("CT ")]
    assert len(ct_facts) == 1 and ct_facts[0]["assertion_count"] == 2
    nj_facts = [fact for fact in license_facts if fact["display"].startswith("NJ ")]
    assert len(nj_facts) == 1 and nj_facts[0]["display"] == "NJ license: 25MA09999900"
    assert len([fact for fact in license_facts if fact["display"].startswith("MD ")]) == 2


def _clinical_state_projection() -> dict[str, Any]:
    board_verified_by_field = {
        "certifying_board": "American Board of PHYSICAL MEDICINE AND REHABILITATION",
        "initial_certification_year": 2017,
        "expiration_year": 2027,
    }
    board_self_by_field = {
        "certifying_board": "American Board of Physical Medicine and Rehabilitation",
        "certification_source": "Self-reported board certification",
        "initial_certification_year": 2017,
    }
    return _state_projection(
        "state-clin-v16",
        {
            "specialties": [
                _state_fact(
                    "specialty",
                    {"text": "PHYSICAL MEDICINE AND REHABILITATION", "primary": True},
                    source_id="state-a",
                    record_id="st:s1",
                    display="PHYSICAL MEDICINE AND REHABILITATION",
                ),
            ],
            "certifications": [
                _state_fact(
                    "board_certification",
                    board_verified_by_field,
                    source_id="state-nj",
                    record_id="nj:c1",
                    display="American Board of PHYSICAL MEDICINE AND REHABILITATION — 07/01/2017 — 12/31/2027",
                ),
                _state_fact(
                    "board_certification",
                    board_self_by_field,
                    source_id="state-nj",
                    record_id="nj:c2",
                    display="Self-reported board certification",
                ),
                _state_fact(
                    "credential",
                    {"text": "MEDICALDOCTOR"},
                    source_id="cms-npd",
                    record_id="npd:c1",
                    display="MEDICALDOCTOR",
                    source_kind="cms_npd",
                ),
                _state_fact(
                    "credential",
                    {"text": "MD"},
                    source_id="cms-npd",
                    record_id="npd:c2",
                    display="MD",
                    source_kind="cms_npd",
                ),
            ],
        },
    )


def _clinical_fhir_profile() -> dict[str, Any]:
    return _fhir_profile(
        "fhir-clin-v16",
        {
            "specialty": [
                {"value": {"code": "208100000X", "text": "208100000X"}, "source_ids": ["payer-a"]},
                {
                    "value": {"code": "NONNUCC99", "text": "Physical Medicine & Rehab Physician (PCP)"},
                    "source_ids": ["payer-b"],
                },
                {"value": {"text": "Broken Specialty (Unclosed"}, "source_ids": ["payer-c"]},
            ],
            "qualification_detail": [
                {"value": {"code_codes": [{"code": "LIC", "display": "License"}]}, "source_ids": ["payer-a"]},
                {
                    "value": {
                        "issuer_display": "ABMS",
                        "code_codes": [{"display": "Physical Medicine and Rehabilitation"}],
                    },
                    "source_ids": ["payer-b"],
                },
            ],
            "role": [
                {"value": {"code": "md", "display": "Doctor"}, "source_ids": ["payer-a"]},
                {"value": {"code": "pcp", "display": "Primary Care Provider"}, "source_ids": ["payer-b"]},
            ],
        },
        ["payer-a", "payer-b", "payer-c"],
    )


def test_specialties_and_certifications_dedup_noise_and_preserve_fhir_evidence(monkeypatch):
    """Deduplicate NUCC/FHIR/state specialties, board certs, and degrees while dropping noise."""
    monkeypatch.setitem(specialty_cache._NUCC_LABEL_BY_CODE, "208100000X", "Physical Medicine & Rehabilitation")
    state_proj = _clinical_state_projection()
    fhir_prof = _clinical_fhir_profile()
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=state_proj, fhir_profile=fhir_prof)
    assert composed is not None
    specialty_facts = composed["categories"]["specialties"]["items"]
    assert len(specialty_facts) == 1
    assert specialty_facts[0]["display"] == "Physical Medicine & Rehabilitation"
    cert_facts = composed["categories"]["certifications"]["items"]
    board_facts = [fact for fact in cert_facts if fact["type"] == "board_certification"]
    cred_facts = [fact for fact in cert_facts if fact["type"] == "credential"]
    assert len(board_facts) == 1
    assert board_facts[0]["display"] == "American Board of Physical Medicine and Rehabilitation (2017–2027)"
    assert len(cred_facts) == 1
    assert cred_facts[0]["display"] == "Doctor of Medicine (MD)"
    assert [fact["display"] for fact in composed["categories"]["services"]["items"]] == ["Primary Care Provider"]
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=state_proj,
        fhir_evidence={"facts": fhir_prof["facts"]},
        provider_profile=composed,
    )
    assert evidence_by_key is not None
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["specialty"]["items"]) == 2
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["qualification_detail"]["items"]) == 1


def _uhc_org_value(npi: int, record_id: str) -> dict[str, Any]:
    return {
        "name": "Example Health Group",
        "npi": npi,
        "tin_status": "unavailable_from_uhc_source",
        "source_lineage": {"record_id": record_id},
    }


def _organization_state_projection() -> dict[str, Any]:
    """Build synthetic multi-NPI, UHC lineage, and acceptance state facts."""
    return _state_projection(
        "state-org-v16",
        {
            "organizations": [
                _state_fact(
                    "organization",
                    {"name": "Example Health Group", "npi": "1900000001"},
                    source_id="cms-npd",
                    record_id="npd:o1",
                    display="EXAMPLE HLTH GRP",
                    source_kind="cms_npd",
                ),
                _state_fact(
                    "organization",
                    {"name": "Example Health Group, LLC", "npi": "1900000002"},
                    source_id="cms-npd",
                    record_id="npd:o2",
                    display="Example Health Group",
                    source_kind="cms_npd",
                ),
                _state_fact(
                    "organization",
                    _uhc_org_value(1900000003, "uhc-1"),
                    source_id="uhc-dir",
                    record_id="uhc:o1",
                    display="Example Health Group",
                ),
                _state_fact(
                    "organization",
                    _uhc_org_value(1900000004, "uhc-2"),
                    source_id="uhc-dir",
                    record_id="uhc:o2",
                    display="Example Health Group",
                ),
            ],
            "accepting_patients": [
                _state_fact(
                    "new_patient_acceptance",
                    {"code": "newpt", "organization_name": "Example Health Group"},
                    source_id="cms-npd",
                    record_id="npd:a1",
                    display="Accepting new patients — Example Health Group",
                    source_kind="cms_npd",
                ),
            ],
        },
    )


def test_organizations_keep_uhc_integer_npi_fence_and_accepting_retains_fhir_evidence():
    """Keep UHC organization integer NPI/lineage intact while merging non-UHC multi-NPI orgs."""
    assert normalize_facility_name("UT Southwestern Medical Center") == "ut southwestern medical center"
    assert normalize_facility_name("University of UT") == "university of utah"
    assert clean_entity_display_case("NOVA SE UNIV COLL OF OSTEO MED") == "Nova Southeastern Univ Coll of Osteo Med"
    state_proj = _organization_state_projection()
    fhir_prof = _fhir_profile(
        "fhir-org-v16",
        {"new_patient_acceptance": [{"value": {"code": "newpt"}, "source_ids": ["payer-a"]}]},
        ["payer-a"],
    )
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=state_proj, fhir_profile=fhir_prof)
    assert composed is not None
    org_facts = composed["categories"]["organizations"]["items"]
    assert len(org_facts) == 3
    uhc_facts = [fact for fact in org_facts if fact["value"].get("tin_status") == "unavailable_from_uhc_source"]
    assert len(uhc_facts) == 2 and all(isinstance(fact["value"]["npi"], int) for fact in uhc_facts)
    non_uhc_facts = [fact for fact in org_facts if fact["value"].get("tin_status") != "unavailable_from_uhc_source"]
    assert len(non_uhc_facts) == 1
    assert non_uhc_facts[0]["display"] == "Example Health Group"
    assert non_uhc_facts[0]["value"]["npis"] == ["1900000001", "1900000002"]
    acceptance_facts = composed["categories"]["accepting_patients"]["items"]
    assert len(acceptance_facts) == 1 and acceptance_facts[0]["assertion_count"] == 2
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=state_proj,
        fhir_evidence={"facts": fhir_prof["facts"]},
        provider_profile=composed,
    )
    assert evidence_by_key is not None
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["new_patient_acceptance"]["items"]) == 1


def _overview_hospital_categories() -> dict[str, list[dict[str, Any]]]:
    hosp_aff_by_field = {"facility_name": "Example General Hospital", "city": "Exampleton", "state": "CT"}
    hosp_priv_by_field = {"facility_name": "Example General Hospital", "state": "CT"}
    return {
        "affiliations": [
            _state_fact(
                "facility_affiliation",
                hosp_aff_by_field,
                source_id="cms-doctors",
                record_id="cms:a1",
                display="Example General Hospital",
                source_kind="cms_doctors",
            )
        ],
        "privileges": [
            _state_fact(
                "staff_privilege",
                hosp_priv_by_field,
                source_id="state-a",
                record_id="st:p1",
                display="Example General Hospital",
                sensitive=True,
                public_default=False,
            )
        ],
    }


def _overview_state_projection() -> dict[str, Any]:
    il_edu_by_field = {"reported_school_location": "EXAMPLE MEDICAL SCHOOL", "graduation_year": 2016}
    return _state_projection(
        "state-ov-v16",
        {
            "identity": [
                _state_fact(
                    "name",
                    {"text": "Taylor Example, MD"},
                    source_id="state-a",
                    record_id="st:n1",
                    display="Taylor Example, MD",
                )
            ],
            "specialties": [
                _state_fact(
                    "specialty",
                    {"text": "Internal Medicine", "code": "207R00000X", "primary": True},
                    source_id="state-a",
                    record_id="st:s1",
                    display="Internal Medicine",
                )
            ],
            "education": [
                _state_fact(
                    "education_history",
                    il_edu_by_field,
                    source_id="state-il",
                    record_id="il:e1",
                    display="EXAMPLE MEDICAL SCHOOL",
                ),
                _state_fact(
                    "education_history",
                    {"graduation_year": 2016},
                    source_id="cms-doctors",
                    record_id="cms:e1",
                    display="Reported graduation year: 2016",
                    source_kind="cms_doctors",
                ),
            ],
            "professional_experience": [
                _state_fact(
                    "years_of_practice",
                    {"years": 34, "as_of": "2026-06-01"},
                    source_id="state-a",
                    record_id="st:x1",
                    display="34 years in practice",
                )
            ],
            **_overview_hospital_categories(),
        },
    )


def test_overview_summary_and_lean_projection_preserve_generation_id_and_guards():
    """Verify additive overview, natural summary, years guard, sensitivity fence, and generation_id parity."""
    state_proj = _overview_state_projection()
    full_profile = compose_provider_profile(SYNTHETIC_NPI, state_projection=state_proj, fhir_profile=None)
    assert full_profile is not None
    lean_profile = project_lean_provider_profile(full_profile, preserve_empty_categories=False)
    assert lean_profile["generation_id"] == full_profile["generation_id"]
    overview_by_field = lean_profile["overview"]
    assert overview_by_field["display_name"] == "Taylor Example, MD"
    assert overview_by_field["credentials"] == ["MD"]
    assert overview_by_field["primary_specialty"] == {
        "label": "Internal Medicine",
        "code": "207R00000X",
        "system": "nucc",
    }
    assert overview_by_field["medical_school"] == {"institution": "Example Medical School", "graduation_year": 2016}
    assert "years_in_practice" not in overview_by_field
    assert overview_by_field["hospitals"] == [{"name": "Example General Hospital", "city": "Exampleton", "state": "CT"}]
    assert "has_staff_privileges" not in overview_by_field["hospitals"][0]
    assert lean_profile["professional_summary"]["text"] == (
        "Taylor Example, MD practices Internal Medicine, and attended Example Medical School (2016)."
    )
    paged_profile = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=state_proj,
        fhir_profile=None,
        page_category="specialties",
    )
    assert paged_profile is not None and "overview" not in paged_profile
