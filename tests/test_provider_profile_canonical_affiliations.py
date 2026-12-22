# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for facility, affiliation, Medicare enrollment, and academic canonicalizers."""

from __future__ import annotations

import copy
from itertools import permutations
from typing import Any

import pytest

from api import provider_profile_composer_parts as composer_parts
from api.provider_profile import compose_provider_profile, compose_provider_profile_evidence
from process.florida_mqa_profile import STANDARD_CATEGORIES

SYNTHETIC_NPI = 1000000004


def _state_fact(
    fact_type: str,
    fact_value: dict[str, Any],
    *,
    source_id: str,
    record_id: str,
    **overrides: Any,
) -> dict[str, Any]:
    fact_by_field: dict[str, Any] = {
        "type": fact_type,
        "display": f"Reported {fact_type}",
        "value": copy.deepcopy(fact_value),
        "source_kinds": ["state_regulator"],
        "source_ids": [source_id],
        "source_record_id": record_id,
        "source_record_ids": [record_id],
        "assertion_type": "self_reported",
        "verification_status": "not_independently_verified",
        "assertion_count": 1,
        "sensitive": False,
        "public_default": True,
    }
    source_kind = overrides.pop("source_kind", None)
    if source_kind is not None:
        fact_by_field["source_kinds"] = [source_kind]
    fact_by_field.update(overrides)
    return fact_by_field


def _state_projection(category: str, facts: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "generation_id": "synthetic-state-gen",
        "profile": {
            "categories": {category: {"availability": "available", "items": copy.deepcopy(facts)}},
            "sources": [],
        },
        "evidence": {
            "records": [
                {"source_record_id": fact["source_record_id"]} for fact in facts if fact.get("source_record_id")
            ]
        },
    }


def _compose_category(
    category: str,
    facts: list[dict[str, Any]],
    *,
    fhir_profile: dict[str, Any] | None = None,
    include_sensitive: bool = False,
) -> list[dict[str, Any]]:
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=_state_projection(category, facts),
        fhir_profile=fhir_profile,
        requested_categories=[category],
        include_sensitive=include_sensitive,
    )
    assert composed is not None
    return composed["categories"][category]["items"]


def test_privileges_normalize_abbreviations_and_strip_corporate_suffixes():
    va_priv = _state_fact(
        "staff_privilege",
        {"institution": "THE EXAMPLE MED. CTR., INC.", "jurisdiction": "VA", "as_of": "2026-09-01"},
        source_id="virginia-dhp",
        record_id="va:priv-1",
        display="THE EXAMPLE MED. CTR., INC.",
    )
    md_priv = _state_fact(
        "staff_privilege",
        {"institution": "Example Medical Center", "jurisdiction": "MD", "as_of": "2026-10-01"},
        source_id="maryland-mbp",
        record_id="md:priv-1",
        display="Example Medical Center",
    )
    st_left = _state_fact(
        "staff_privilege",
        {"institution": "St. Example's Reg. Hosp., LLC"},
        source_id="state-a",
        record_id="a:priv-2",
    )
    st_right = _state_fact(
        "staff_privilege",
        {"institution": "Saint Example Regional Hospital"},
        source_id="state-b",
        record_id="b:priv-2",
    )
    for ordered_facts in permutations([va_priv, md_priv]):
        merged_items = _compose_category("privileges", list(ordered_facts))
        assert len(merged_items) == 1
        assert merged_items[0]["display"] == "Example Medical Center"
        assert merged_items[0]["corroborated_fields"] == ["institution"]
        assert "jurisdiction" not in merged_items[0]["value"]
        assert "as_of" not in merged_items[0]["value"]
    assert len(_compose_category("privileges", [st_left, st_right])) == 1


@pytest.mark.parametrize(
    ("left_name", "right_name"),
    [
        ("Mount Example West", "Mount Example Morningside"),
        ("Example Medical Center North", "Example Medical Center South"),
        ("Example Hospital East", "Example Hospital Downtown"),
        ("Example Children's Hospital", "Example Hospital"),
        ("Example Women's Pavilion", "Example Hospital"),
        ("Example Medical Center Brooklyn", "Example Medical Center Queens"),
        ("Example Rehabilitation Center", "Example Psychiatric Center"),
    ],
)
def test_privileges_preserve_campus_directional_and_population_qualifiers(left_name: str, right_name: str):
    left_fact = _state_fact("staff_privilege", {"institution": left_name}, source_id="state-a", record_id="a:1")
    right_fact = _state_fact("staff_privilege", {"institution": right_name}, source_id="state-b", record_id="b:1")
    assert len(_compose_category("privileges", [left_fact, right_fact])) == 2


def test_privileges_cross_state_and_generic_hospital_guards():
    ri_memorial = _state_fact(
        "staff_privilege",
        {"institution": "Memorial Hospital", "jurisdiction": "RI"},
        source_id="rhode-island-doh",
        record_id="ri:mem",
    )
    fl_memorial = _state_fact(
        "staff_privilege",
        {"institution": "Memorial Hospital", "state": "FL", "city": "Tampa"},
        source_id="florida-mqa",
        record_id="fl:mem",
    )
    assert len(_compose_category("privileges", [ri_memorial, fl_memorial])) == 2

    va_mercy = _state_fact(
        "staff_privilege",
        {"institution": "Mercy Hospital", "city": "Exampletown", "state": "VA"},
        source_id="virginia-dhp",
        record_id="va:mercy",
    )
    il_mercy_same = _state_fact(
        "staff_privilege",
        {"institution": "MERCY HOSP.", "location": "Exampletown, VA"},
        source_id="other-board",
        record_id="other:mercy",
    )
    merged_mercy = _compose_category("privileges", [va_mercy, il_mercy_same])
    assert len(merged_mercy) == 1
    assert merged_mercy[0]["corroborated_fields"] == ["institution", "state"]

    ny_distinct = _state_fact(
        "staff_privilege",
        {"institution": "Example General Medical Center", "state": "NY"},
        source_id="state-ny",
        record_id="ny:1",
    )
    tx_distinct = _state_fact(
        "staff_privilege",
        {"institution": "Example General Medical Center", "state": "TX"},
        source_id="state-tx",
        record_id="tx:1",
    )
    assert len(_compose_category("privileges", [ny_distinct, tx_distinct])) == 2


def _cms_affiliation_fact() -> dict[str, Any]:
    return _state_fact(
        "facility_affiliation",
        {
            "medicare_ccn": "990001",
            "facility_type": "hospital",
            "facility_name": "EXAMPLE GENERAL HOSPITAL",
            "city": "EXAMPLETOWN",
            "state": "EX",
            "year": 2024,
        },
        source_id="cms-facility-affiliation",
        record_id="cms-fac:990001",
        source_kind="cms_facility_affiliation",
        assertion_type="cms_reported",
        display="EXAMPLE GENERAL HOSPITAL (EXAMPLETOWN, EX)",
    )


def test_affiliations_ccn_fence_and_facility_type_guards():
    """Merge matching CCNs with CMS winning, and split conflicting CCNs or facility types."""
    cms_affil = _cms_affiliation_fact()
    state_same_ccn = _state_fact(
        "facility_affiliation",
        {"medicare_ccn": "990001", "facility_name": "Example Gen Hosp"},
        source_id="state-a",
        record_id="state:aff-1",
    )
    state_other_ccn = _state_fact(
        "facility_affiliation",
        {"medicare_ccn": "990002", "facility_name": "Example General Hospital"},
        source_id="state-b",
        record_id="state:aff-2",
    )
    cms_snf_same_ccn = _state_fact(
        "facility_affiliation",
        {"medicare_ccn": "990001", "facility_type": "snf", "facility_name": "Example General Hospital"},
        source_id="state-c",
        record_id="state:aff-3",
    )
    merged_ccn = _compose_category("affiliations", [cms_affil, state_same_ccn])
    assert len(merged_ccn) == 1
    assert merged_ccn[0]["source_kinds"] == ["cms_facility_affiliation", "state_regulator"]
    assert merged_ccn[0]["value"]["medicare_ccn"] == "990001"
    assert "medicare_ccn" in merged_ccn[0]["corroborated_fields"]
    assert len(_compose_category("affiliations", [cms_affil, state_other_ccn])) == 2
    assert len(_compose_category("affiliations", [cms_affil, cms_snf_same_ccn])) == 2


def test_affiliations_retain_fhir_evidence_after_cms_merge():
    """Retain FHIR affiliation evidence when CMS facility affiliation wins primary."""
    cms_affil = _cms_affiliation_fact()
    fhir_affil_value_by_field = {"facility_name": "Example General Hospital", "state": "EX"}
    fhir_profile_by_field = {
        "generation_id": "fhir-aff-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "affiliation": {
                "items": [{"value": fhir_affil_value_by_field, "source_ids": ["payer-a"], "source_count": 1}],
                "total": 1,
                "truncated": False,
            }
        },
    }
    projection = _state_projection("affiliations", [cms_affil])
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=projection,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["affiliations"],
    )
    assert composed is not None
    affil_items = composed["categories"]["affiliations"]["items"]
    assert len(affil_items) == 1
    assert affil_items[0]["source_kinds"] == ["cms_facility_affiliation", "provider_directory_fhir"]
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=projection,
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
        page_category="affiliations",
    )
    assert evidence_by_key is not None
    fhir_evidence_items = evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["affiliation"]["items"]
    assert [entry["value"] for entry in fhir_evidence_items] == [fhir_affil_value_by_field]


def _pecos_medicare_fact() -> dict[str, Any]:
    return _state_fact(
        "pecos_medicare_enrollment",
        {"enrolled": True, "ffs_enrolled": True, "reassignments": 2, "reporting_year": 2026},
        source_id="cms-pecos-enrollment",
        record_id="pecos:enr-1",
        source_kind="cms_pecos_enrollment",
        assertion_type="cms_reported",
        display="Medicare PECOS enrollment: Active",
    )


def test_network_participation_unifies_active_medicare_enrollment():
    """Unify active CMS NPD and PECOS Medicare enrollment while keeping plans untouched."""
    npd_medicare = _state_fact(
        "medicare_enrollment",
        {"enrolled": True},
        source_id="cms-npd",
        record_id="cms-npd:pract-1",
        source_kind="cms_npd",
        assertion_type="directory_reported",
        display="Medicare enrollment: Yes",
    )
    pecos_medicare = _pecos_medicare_fact()
    plan_fact = _state_fact(
        "plan_membership",
        {"network": {"name": "Example Network"}},
        source_id="cms-npd",
        record_id="cms-npd:net-1",
        source_kind="cms_npd",
    )
    medicaid_fact = _state_fact(
        "accepting_medicaid",
        {"accepted": True},
        source_id="state-a",
        record_id="state:medicaid-1",
    )
    for ordered_facts in permutations([npd_medicare, pecos_medicare]):
        composed_items = _compose_category("network_participation", [*ordered_facts, plan_fact, medicaid_fact])
        assert len(composed_items) == 3
        enrollment_fact = next(fact for fact in composed_items if fact["type"] == "pecos_medicare_enrollment")
        assert enrollment_fact["value"]["ffs_enrolled"] is True
        assert enrollment_fact["source_kinds"] == ["cms_npd", "cms_pecos_enrollment"]
        assert enrollment_fact["assertion_count"] == 2
        assert enrollment_fact["corroborated_fields"] == ["enrolled"]


def test_network_participation_fences_and_fhir_enrollment_evidence():
    """Block inactive or conflicting enrollment facts and retain FHIR enrollment evidence."""
    pecos_medicare = _pecos_medicare_fact()
    not_enrolled = _state_fact("medicare_enrollment", {"enrolled": False}, source_id="other-src", record_id="other:1")
    inactive_pecos = _state_fact(
        "pecos_medicare_enrollment",
        {"enrolled": True, "status": "revoked"},
        source_id="other-src-2",
        record_id="other:2",
    )
    older_year = _state_fact(
        "medicare_enrollment",
        {"enrolled": True, "reporting_year": 2024},
        source_id="other-src-3",
        record_id="other:3",
    )
    assert len(_compose_category("network_participation", [pecos_medicare, not_enrolled])) == 2
    assert len(_compose_category("network_participation", [pecos_medicare, inactive_pecos])) == 2
    assert len(_compose_category("network_participation", [pecos_medicare, older_year])) == 2

    fhir_profile_by_field = {
        "generation_id": "fhir-enr-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "medicare_enrollment": {
                "items": [{"value": {"enrolled": True}, "source_ids": ["payer-a"], "source_count": 1}],
                "total": 1,
                "truncated": False,
            }
        },
    }
    projection = _state_projection("network_participation", [pecos_medicare])
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=projection,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["network_participation"],
    )
    assert composed is not None
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=projection,
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
        page_category="network_participation",
    )
    assert evidence_by_key is not None
    fhir_items = evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["medicare_enrollment"]["items"]
    assert [entry["value"] for entry in fhir_items] == [{"enrolled": True}]


def test_academic_appointments_merge_across_states():
    """Merge compatible VA/NJ faculty appointments and drop top-level state metadata."""
    va_appt = _state_fact(
        "faculty_appointment",
        {
            "institution": "THE EXAMPLE UNIV. SCH. OF MEDICINE",
            "title": "Associate Professor",
            "jurisdiction": "VA",
            "as_of": "2026-09-01",
            "scope": "va_profile",
        },
        source_id="virginia-dhp",
        record_id="va:fac-1",
    )
    nj_appt = _state_fact(
        "faculty_appointment",
        {
            "institution": "Example University School of Medicine",
            "rank": "Associate Professor",
            "jurisdiction": "NJ",
            "as_of": "2026-10-01",
            "scope": "nj_profile",
        },
        source_id="new-jersey-bme",
        record_id="nj:fac-1",
    )
    for ordered_facts in permutations([va_appt, nj_appt]):
        merged_items = _compose_category("academic_appointments", list(ordered_facts))
        assert len(merged_items) == 1
        assert merged_items[0]["corroborated_fields"] == ["institution", "title"]
        assert "jurisdiction" not in merged_items[0]["value"]
        assert "as_of" not in merged_items[0]["value"]
        assert "scope" not in merged_items[0]["value"]


def test_academic_appointments_guard_conflicting_ranks_states_and_bridges():
    """Keep conflicting faculty ranks, states, and transitive bridges separate."""
    assoc_prof = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Associate Professor"},
        source_id="state-a",
        record_id="a:fac-1",
    )
    full_prof = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Professor"},
        source_id="state-c",
        record_id="c:fac-1",
    )
    undated_no_title = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine"},
        source_id="state-d",
        record_id="d:fac-1",
    )
    other_state = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Associate Professor", "state": "TX"},
        source_id="state-e",
        record_id="e:fac-1",
    )
    va_state_explicit = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Associate Professor", "state": "VA"},
        source_id="state-f",
        record_id="f:fac-1",
    )
    assert len(_compose_category("academic_appointments", [assoc_prof, full_prof])) == 2
    assert len(_compose_category("academic_appointments", [assoc_prof, undated_no_title, full_prof])) == 3
    assert len(_compose_category("academic_appointments", [va_state_explicit, other_state])) == 2


def test_composer_version_v15_preserves_standard_categories_and_fences_generation(monkeypatch):
    projection = _state_projection(
        "specialties",
        [_state_fact("specialty", {"text": "Internal Medicine"}, source_id="state-a", record_id="a:1")],
    )
    current = compose_provider_profile(SYNTHETIC_NPI, state_projection=projection, fhir_profile=None)
    assert current is not None
    assert current["composer_version"] == "provider-profile-composer/v15"
    assert set(current["categories"].keys()) == set(STANDARD_CATEGORIES)
    assert len(current["categories"]) == len(STANDARD_CATEGORIES) == 31
    assert "clinical_trials" in current["categories"]
    with monkeypatch.context() as previous_ctx:
        previous_ctx.setattr(composer_parts, "PROFILE_COMPOSER_VERSION", "provider-profile-composer/v14")
        previous = compose_provider_profile(SYNTHETIC_NPI, state_projection=projection, fhir_profile=None)
    assert previous is not None
    assert previous["generation_id"] != current["generation_id"]


def test_affiliations_leading_zero_ccn_and_nested_organization():
    """Normalize leading-zero CCNs and nested organization names."""
    padded_cms = _state_fact(
        "facility_affiliation",
        {"medicare_ccn": "050123", "facility_type": "hospital", "facility_name": "Example West Hospital"},
        source_id="cms-facility-affiliation",
        record_id="cms:050123",
        source_kind="cms_facility_affiliation",
    )
    unpadded_state = _state_fact(
        "facility_affiliation",
        {"medicare_ccn": "50123", "organization": {"name": "Example West Hosp"}},
        source_id="state-a",
        record_id="st:50123",
    )
    merged_ccn = _compose_category("affiliations", [padded_cms, unpadded_state])
    assert len(merged_ccn) == 1
    assert "medicare_ccn" in merged_ccn[0]["corroborated_fields"]

    nested_a = _state_fact(
        "affiliation",
        {"organization": {"name": "Example Valley Medical Center"}},
        source_id="state-a",
        record_id="st:org-a",
    )
    nested_b = _state_fact(
        "professional_affiliation",
        {"organization": "THE EXAMPLE VALLEY MED. CTR., INC."},
        source_id="state-b",
        record_id="st:org-b",
    )
    assert len(_compose_category("affiliations", [nested_a, nested_b])) == 1


def test_academic_appointments_parse_va_year_ranges():
    """Parse VA YYYY-YYYY year ranges into start/end bounds to separate disjoint terms."""
    va_recent = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Professor", "years": "2019-2026"},
        source_id="virginia-dhp",
        record_id="va:yr-1",
    )
    nj_matching = _state_fact(
        "faculty_appointment",
        {
            "institution": "Example University School of Medicine",
            "rank": "Professor",
            "start_year": 2019,
            "end_year": 2026,
        },
        source_id="new-jersey-bme",
        record_id="nj:yr-1",
    )
    md_disjoint = _state_fact(
        "faculty_appointment",
        {"institution": "Example University School of Medicine", "title": "Professor", "years": "2010-2015"},
        source_id="maryland-mbp",
        record_id="md:yr-1",
    )
    assert len(_compose_category("academic_appointments", [va_recent, nj_matching])) == 1
    assert len(_compose_category("academic_appointments", [va_recent, md_disjoint])) == 2


def test_non_eligible_network_and_publication_facts_exact_deduplicate():
    """Exact-deduplicate plan_membership and publications while preserving provenance."""
    plan_a = _state_fact(
        "plan_membership",
        {"network": {"name": "Example Network"}},
        source_id="source-a",
        record_id="a:plan",
    )
    plan_b = _state_fact(
        "plan_membership",
        {"network": {"name": "Example Network"}},
        source_id="source-b",
        record_id="b:plan",
    )
    merged_plans = _compose_category("network_participation", [plan_a, plan_b])
    assert len(merged_plans) == 1
    assert merged_plans[0]["assertion_count"] == 2

    pub_a = _state_fact("publication", {"article_title": "Example Study"}, source_id="fl", record_id="fl:pub")
    pub_b = _state_fact("publication", {"article_title": "Example Study"}, source_id="va", record_id="va:pub")
    merged_pubs = _compose_category("publications", [pub_a, pub_b])
    assert len(merged_pubs) == 1
    assert merged_pubs[0]["assertion_count"] == 2
