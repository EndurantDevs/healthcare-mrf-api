# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for clinical cross-source canonicalizers (education, specialties, certifications, training)."""

from __future__ import annotations

import copy
from itertools import permutations
from typing import Any

import pytest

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
    evidence_records = [
        {"source_record_id": fact["source_record_id"], "source_key": (fact.get("source_ids") or ["state"])[0]}
        for fact in facts
        if fact.get("source_record_id")
    ]
    return {
        "generation_id": "synthetic-state-gen",
        "profile": {
            "categories": {category: {"availability": "available", "items": copy.deepcopy(facts)}},
            "sources": [],
        },
        "evidence": {"records": evidence_records},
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


def test_education_corroborates_across_state_jurisdictions_and_school_name():
    nj_fact = _state_fact(
        "education_history",
        {
            "school_name": "Example Medical School",
            "graduation_year": 2003,
            "jurisdiction": "NJ",
            "as_of": "2026-09-01",
        },
        source_id="new-jersey-bme",
        record_id="nj:edu-1",
        display="Example Medical School — 2003",
    )
    md_fact = _state_fact(
        "education_history",
        {
            "institution": "EXAMPLE MEDICAL SCHOOL",
            "graduation_year": 2003,
            "degree": "MD",
            "jurisdiction": "MD",
            "as_of": "2026-10-01",
            "source_path": "education[0]",
        },
        source_id="maryland-mbp",
        record_id="md:edu-1",
        display="EXAMPLE MEDICAL SCHOOL — MD — 2003",
    )
    merged_items = _compose_category("education", [nj_fact, md_fact])
    assert len(merged_items) == 1
    merged_edu = merged_items[0]
    assert merged_edu["corroborated_fields"] == ["institution", "graduation_year"]
    assert merged_edu["assertion_count"] == 2
    assert "jurisdiction" not in merged_edu["value"]
    assert "as_of" not in merged_edu["value"]
    assert {assertion["value"]["jurisdiction"] for assertion in merged_edu["assertions"]} == {"NJ", "MD"}

    single_items = _compose_category("education", [nj_fact])
    assert single_items[0]["value"]["jurisdiction"] == "NJ"


def _fhir_specialty_profile(fhir_spec_value_by_field: dict[str, Any]) -> dict[str, Any]:
    return {
        "generation_id": "fhir-spec-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "specialty": {
                "items": [
                    {
                        "value": fhir_spec_value_by_field,
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                        "independent_source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            }
        },
    }


def test_specialties_merge_across_state_pecos_and_fhir():
    """Merge matching specialty labels across state, PECOS, and FHIR in any order."""
    state_spec = _state_fact(
        "specialty",
        {"text": "INTERNAL MEDICINE", "jurisdiction": "VA", "as_of": "2026-09-01"},
        source_id="virginia-dhp",
        record_id="va:spec-1",
        display="INTERNAL MEDICINE",
    )
    pecos_spec = _state_fact(
        "medicare_specialty",
        {"specialty": "PRACTITIONER - Internal Medicine", "code": "14-11", "primary": True},
        source_id="cms-pecos-enrollment",
        record_id="pecos:spec-1",
        source_kind="cms_pecos_enrollment",
        assertion_type="cms_reported",
        display="Internal Medicine",
    )
    fhir_spec_value_by_field = {"code": "207R00000X", "display": "Internal Medicine"}
    fhir_profile_by_field = _fhir_specialty_profile(fhir_spec_value_by_field)
    expected_items: list[dict[str, Any]] | None = None
    for ordered_facts in permutations([state_spec, pecos_spec]):
        composed = compose_provider_profile(
            SYNTHETIC_NPI,
            state_projection=_state_projection("specialties", list(ordered_facts)),
            fhir_profile=fhir_profile_by_field,
            requested_categories=["specialties"],
        )
        assert composed is not None
        spec_items = composed["categories"]["specialties"]["items"]
        assert len(spec_items) == 1
        merged_spec = spec_items[0]
        assert merged_spec["type"] == "medicare_specialty"
        assert merged_spec["value"]["primary"] is True
        assert merged_spec["source_kinds"] == ["cms_pecos_enrollment", "provider_directory_fhir", "state_regulator"]
        assert merged_spec["source_ids"] == ["cms-pecos-enrollment", "payer-a", "virginia-dhp"]
        assert merged_spec["assertion_count"] == 3
        assert merged_spec["source_count"] == 3
        assert merged_spec["independent_source_count"] == 3
        assert merged_spec["corroborated_fields"] == ["specialty"]
        assert len(merged_spec["assertions"]) == 3
        if expected_items is None:
            expected_items = spec_items
        else:
            assert spec_items == expected_items


def test_specialties_retain_fhir_evidence_when_pecos_wins_primary():
    """Keep raw FHIR specialty evidence when a PECOS specialty wins top-level merge."""
    pecos_spec = _state_fact(
        "medicare_specialty",
        {"specialty": "PRACTITIONER - Internal Medicine", "code": "14-11", "primary": True},
        source_id="cms-pecos-enrollment",
        record_id="pecos:spec-1",
        source_kind="cms_pecos_enrollment",
        assertion_type="cms_reported",
    )
    fhir_spec_value_by_field = {"code": "207R00000X", "display": "Internal Medicine"}
    fhir_profile_by_field = _fhir_specialty_profile(fhir_spec_value_by_field)
    projection = _state_projection("specialties", [pecos_spec])
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=projection,
        fhir_profile=fhir_profile_by_field,
        requested_categories=["specialties"],
    )
    assert composed is not None
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=projection,
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
        page_category="specialties",
    )
    assert evidence_by_key is not None
    fhir_evidence_items = evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["specialty"]["items"]
    assert [entry["value"] for entry in fhir_evidence_items] == [fhir_spec_value_by_field]


@pytest.mark.parametrize(
    ("left_text", "right_text"),
    [
        ("Orthopaedic Surgery", "ORTHOPEDIC SURGERY"),
        ("Obstetrics & Gynecology", "OB/GYN"),
        ("Anaesthesiology", "Anesthesiology"),
        ("Paediatrics", "Pediatrics"),
        ("*Internal Medicine", "Internal Medicine"),
    ],
)
def test_specialties_orthographic_synonyms_and_punctuation_merge(left_text: str, right_text: str):
    left_fact = _state_fact("specialty", {"text": left_text}, source_id="state-a", record_id="a:1", display=left_text)
    right_fact = _state_fact(
        "specialty", {"text": right_text}, source_id="state-b", record_id="b:1", display=right_text
    )
    merged_items = _compose_category("specialties", [left_fact, right_fact])
    assert len(merged_items) == 1
    assert merged_items[0]["corroborated_fields"] == ["specialty"]


@pytest.mark.parametrize(
    ("left_val", "right_val"),
    [
        ({"text": "Internal Medicine"}, {"text": "Internal Medicine, Pulmonary Disease"}),
        ({"text": "Cardiology"}, {"text": "Pediatric Cardiology"}),
        (
            {"code": "207R00000X", "display": "Internal Medicine"},
            {"code": "207RC0000X", "display": "Internal Medicine"},
        ),
        ({"code": "14-11", "specialty": "Internal Medicine"}, {"code": "14-06", "specialty": "Internal Medicine"}),
    ],
)
def test_specialties_guards_keep_distinct_labels_and_conflicting_same_system_codes_separate(
    left_val: dict[str, Any],
    right_val: dict[str, Any],
):
    left_fact = _state_fact("specialty", left_val, source_id="state-a", record_id="a:1")
    right_fact = _state_fact("specialty", right_val, source_id="state-b", record_id="b:1")
    assert len(_compose_category("specialties", [left_fact, right_fact])) == 2


def test_specialties_preserve_primary_and_expertise_isolation():
    regulator_spec = _state_fact(
        "specialty",
        {"text": "Internal Medicine", "jurisdiction": "VA"},
        source_id="virginia-dhp",
        record_id="va:1",
        assertion_type="regulator_record",
        verification_status="regulator_published",
        display="Internal Medicine",
    )
    pecos_primary = _state_fact(
        "medicare_specialty",
        {"specialty": "Internal Medicine", "primary": True},
        source_id="cms-pecos-enrollment",
        record_id="pecos:1",
        source_kind="cms_pecos_enrollment",
    )
    expertise_fact = _state_fact(
        "area_of_expertise",
        {"text": "Internal Medicine"},
        source_id="state-c",
        record_id="c:1",
    )
    result_items = _compose_category("specialties", [regulator_spec, pecos_primary, expertise_fact])
    assert len(result_items) == 2
    merged_spec = next(fact for fact in result_items if fact["type"] == "specialty")
    assert merged_spec["verification_status"] == "regulator_published"
    assert merged_spec["value"]["primary"] is True
    assert any(fact["type"] == "area_of_expertise" for fact in result_items)


def test_certifications_expand_abbreviations_prefer_verified_and_never_promote_self_reported():
    verified_ny = _state_fact(
        "board_certification",
        {
            "certifying_board": "American Board of Internal Medicine",
            "specialty": "Internal Medicine",
            "certification_date": "2010-08-15",
            "jurisdiction": "NY",
            "as_of": "2026-09-01",
        },
        source_id="new-york-nypp",
        record_id="ny:cert-1",
        assertion_type="regulator_published_board_data",
        verification_status="regulator_published",
        display="American Board of Internal Medicine — Internal Medicine",
    )
    fl_abbrev = _state_fact(
        "specialty_certification",
        {
            "certifying_board": "*AM BRD OF INTERNAL MEDICINE",
            "certification": "Internal Medicine",
            "certification_date": "2010-08-01",
            "jurisdiction": "FL",
            "as_of": "2026-10-01",
        },
        source_id="florida-mqa",
        record_id="fl:cert-1",
        display="AM BRD OF INTERNAL MEDICINE — Internal Medicine",
    )
    va_bare = _state_fact(
        "board_certification",
        {"certifying_board": "AMER BD OF INTERNAL MEDICINE", "jurisdiction": "VA"},
        source_id="virginia-dhp",
        record_id="va:cert-1",
        display="AMER BD OF INTERNAL MEDICINE",
    )
    for ordered_facts in permutations([verified_ny, fl_abbrev, va_bare]):
        merged_items = _compose_category("certifications", list(ordered_facts))
        assert len(merged_items) == 1
        merged_cert = merged_items[0]
        assert merged_cert["verification_status"] == "regulator_published"
        assert merged_cert["assertion_count"] == 3
        assert merged_cert["corroborated_fields"] == ["certifying_board", "specialty"]
        assert "jurisdiction" not in merged_cert["value"]
        assert "as_of" not in merged_cert["value"]

    unverified_items = _compose_category("certifications", [fl_abbrev, va_bare])
    assert len(unverified_items) == 1
    assert unverified_items[0]["verification_status"] == "not_independently_verified"
    assert unverified_items[0]["corroborated_fields"] == ["certifying_board", "specialty"]


def test_certifications_fences_protect_subcerts_aoa_abms_years_and_credentials():
    bare_abim = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Internal Medicine"},
        source_id="state-a",
        record_id="a:1",
    )
    cardio_subcert = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Internal Medicine", "specialty": "Cardiovascular Disease"},
        source_id="state-b",
        record_id="b:1",
    )
    cardio_hyphen = _state_fact(
        "board_certification",
        {"certifying_board": "AM BRD OF INTERNAL MEDICINE - CARDIOVASCULAR DISEASE"},
        source_id="state-c",
        record_id="c:1",
    )
    aoa_im = _state_fact(
        "board_certification",
        {"certifying_board": "American Osteopathic Board of Internal Medicine"},
        source_id="state-d",
        record_id="d:1",
    )
    multi_spec_ma = _state_fact(
        "board_certification",
        {
            "certifying_board": "American Board of Internal Medicine",
            "board_family": "abms",
            "specialties": ["Internal Medicine", "Cardiovascular Disease"],
            "subspecialties": [],
        },
        source_id="massachusetts-borim",
        record_id="ma:1",
    )
    cert_2010 = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Surgery", "specialty": "Surgery", "initial_certification_year": 2010},
        source_id="state-e",
        record_id="e:1",
    )
    cert_2016 = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Surgery", "specialty": "Surgery", "certification_date": "2016-05-01"},
        source_id="state-f",
        record_id="f:1",
    )
    assert len(_compose_category("certifications", [bare_abim, cardio_subcert])) == 2
    assert len(_compose_category("certifications", [bare_abim, aoa_im])) == 2
    assert len(_compose_category("certifications", [bare_abim, multi_spec_ma])) == 2
    assert len(_compose_category("certifications", [cert_2010, cert_2016])) == 2

    merged_subcerts = _compose_category("certifications", [cardio_subcert, cardio_hyphen])
    assert len(merged_subcerts) == 1
    assert merged_subcerts[0]["corroborated_fields"] == ["certifying_board", "specialty"]


def test_certifications_preserve_fhir_reclassified_board_evidence():
    ny_cert = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Family Medicine", "specialty": "Family Medicine"},
        source_id="new-york-nypp",
        record_id="ny:fm-1",
    )
    fhir_cert_value_by_field = {
        "coding": {
            "system": "http://nucc.org/provider-taxonomy",
            "code": "Certification",
            "display": "American Board of Family Medicine",
        },
        "classification": "taxonomy_qualification",
    }
    fhir_profile_by_field = {
        "generation_id": "fhir-cert-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "taxonomy_qualification": {
                "items": [{"value": fhir_cert_value_by_field, "source_ids": ["payer-a"], "source_count": 1}],
                "total": 1,
                "truncated": False,
            }
        },
    }
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=_state_projection("certifications", [ny_cert]),
        fhir_profile=fhir_profile_by_field,
        requested_categories=["certifications"],
    )
    assert composed is not None
    cert_items = composed["categories"]["certifications"]["items"]
    assert len(cert_items) == 1
    assert cert_items[0]["source_kinds"] == ["provider_directory_fhir", "state_regulator"]
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=_state_projection("certifications", [ny_cert]),
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
        page_category="certifications",
    )
    assert evidence_by_key is not None
    fhir_items = evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["taxonomy_qualification"]["items"]
    assert [entry["value"] for entry in fhir_items] == [fhir_cert_value_by_field]


def test_training_merges_compatible_closed_clique_and_blocks_transitive_bridge():
    ma_residency = _state_fact(
        "postgraduate_training",
        {
            "institution": "THE EXAMPLE UNIV. MED. CTR.",
            "program_type": "Resident",
            "specialty": "Internal Medicine",
            "attendance_end": "2004-06-30",
            "jurisdiction": "MA",
        },
        source_id="massachusetts-borim",
        record_id="ma:tr-1",
    )
    ny_residency = _state_fact(
        "postgraduate_training",
        {
            "institution": "Example University Medical Center",
            "specialty": "Internal Medicine",
            "completion_date": "2004-06-01",
            "jurisdiction": "NY",
        },
        source_id="new-york-nypp",
        record_id="ny:tr-1",
    )
    md_undated = _state_fact(
        "other_training",
        {
            "institution": "Example Univ Med Ctr",
            "specialty": "Internal Medicine",
            "jurisdiction": "MD",
        },
        source_id="maryland-mbp",
        record_id="md:tr-1",
    )
    expected_merged = _compose_category("training", [ma_residency, ny_residency, md_undated])
    assert len(expected_merged) == 1
    assert expected_merged[0]["assertion_count"] == 3
    assert expected_merged[0]["corroborated_fields"] == ["institution", "specialty"]
    assert "jurisdiction" not in expected_merged[0]["value"]
    for ordered_facts in permutations([ma_residency, ny_residency, md_undated]):
        assert _compose_category("training", list(ordered_facts)) == expected_merged

    fellowship_2007 = _state_fact(
        "postgraduate_training",
        {
            "institution": "Example University Medical Center",
            "program_type": "Fellowship",
            "specialty": "Internal Medicine",
            "completion_year": 2007,
        },
        source_id="florida-mqa",
        record_id="fl:tr-2",
    )
    for ordered_facts in permutations([ma_residency, md_undated, fellowship_2007]):
        split_items = _compose_category("training", list(ordered_facts))
        assert len(split_items) == 3
        assert all("corroborated_fields" not in fact for fact in split_items)


@pytest.mark.parametrize(
    "conflicting_overrides",
    [
        {"program_type": "Fellowship"},
        {"program_type": "Internship"},
        {"completion_year": 2005},
        {"specialty": "Cardiovascular Disease"},
        {"attendance_start": "2002-07-01"},
    ],
)
def test_training_guards_block_conflicting_type_year_specialty_and_weak_undated(
    conflicting_overrides: dict[str, Any],
):
    base_value_by_field = {
        "institution": "Example University Hospital",
        "program_type": "Residency",
        "specialty": "Internal Medicine",
        "attendance_start": "2001-07-01",
        "completion_year": 2004,
    }
    left_fact = _state_fact("postgraduate_training", base_value_by_field, source_id="state-a", record_id="a:1")
    right_fact = _state_fact(
        "postgraduate_training",
        {**base_value_by_field, **conflicting_overrides},
        source_id="state-b",
        record_id="b:1",
    )
    assert len(_compose_category("training", [left_fact, right_fact])) == 2

    undated_no_spec = _state_fact(
        "other_training",
        {"institution": "Example University Hospital"},
        source_id="state-c",
        record_id="c:1",
    )
    assert len(_compose_category("training", [left_fact, undated_no_spec])) == 2


def test_training_visibility_isolation_and_same_source_multiplicity_guard():
    public_fact = _state_fact(
        "postgraduate_training",
        {"institution": "Example Hospital", "specialty": "Surgery", "completion_year": 2008},
        source_id="state-a",
        record_id="a:pub",
    )
    private_fact = _state_fact(
        "postgraduate_training",
        {"institution": "Example Hospital", "specialty": "Surgery", "completion_year": 2008},
        source_id="state-b",
        record_id="b:priv",
        sensitive=True,
        public_default=False,
    )
    assert len(_compose_category("training", [public_fact, private_fact], include_sensitive=True)) == 2
    assert len(_compose_category("training", [public_fact, private_fact], include_sensitive=False)) == 1
    assert len(STANDARD_CATEGORIES) == 31
    assert "clinical_trials" in STANDARD_CATEGORIES


def test_certifications_va_nj_md_name_payloads():
    """Unify VA, NJ, and MD name-keyed certifications with NYPP ABIM records."""
    va_cert = _state_fact(
        "board_certification",
        {"name": "Internal Medicine", "initial_year": "2015", "expiration": "2025", "jurisdiction": "VA"},
        source_id="virginia-dhp",
        record_id="va:c1",
    )
    nj_cert = _state_fact(
        "board_certification",
        {
            "name": "*Internal Medicine",
            "abms_member_marker": True,
            "certification_source": "board_certification",
            "expiration": "2025",
            "jurisdiction": "NJ",
        },
        source_id="new-jersey-bme",
        record_id="nj:c1",
    )
    md_cert = _state_fact(
        "board_certification",
        {"name": "Internal Medicine", "jurisdiction": "MD"},
        source_id="maryland-mbp",
        record_id="md:c1",
    )
    ny_abim = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Internal Medicine", "certification_date": "2015-08-15"},
        source_id="new-york-nypp",
        record_id="ny:c1",
    )
    merged_items = _compose_category("certifications", [va_cert, nj_cert, md_cert, ny_abim])
    assert len(merged_items) == 1
    assert merged_items[0]["assertion_count"] == 4
    assert merged_items[0]["corroborated_fields"] == ["specialty"]


def test_certifications_nj_subcert_abms_marker_and_non_abms_board():
    """Fence NJ board subcertifications and abms_member_marker while keeping board names intact."""
    ny_abim = _state_fact(
        "board_certification",
        {"certifying_board": "American Board of Internal Medicine"},
        source_id="new-york-nypp",
        record_id="ny:c1",
    )
    nj_abms = _state_fact(
        "board_certification",
        {"name": "*Internal Medicine", "abms_member_marker": True, "expiration": "2025"},
        source_id="new-jersey-bme",
        record_id="nj:c1",
    )
    nj_subcert = _state_fact(
        "board_certification",
        {"name": "Cardiovascular Disease", "certification_source": "board_subcertification", "expiration": "2026"},
        source_id="new-jersey-bme",
        record_id="nj:sub1",
    )
    aoa_im = _state_fact(
        "board_certification",
        {"certifying_board": "American Osteopathic Board of Internal Medicine"},
        source_id="state-aoa",
        record_id="aoa:c1",
    )
    nbe_board = _state_fact(
        "board_certification",
        {"name": "National Board of Echocardiography"},
        source_id="virginia-dhp",
        record_id="va:nbe",
    )
    nbe_other = _state_fact(
        "board_certification",
        {"certifying_board": "National Board of Echocardiography"},
        source_id="maryland-mbp",
        record_id="md:nbe",
    )
    assert len(_compose_category("certifications", [ny_abim, nj_subcert])) == 2
    assert len(_compose_category("certifications", [nj_abms, aoa_im])) == 2
    assert len(_compose_category("certifications", [nbe_board, nbe_other])) == 1


def test_specialties_pecos_role_primary_and_florida_same_source_guard():
    """Recognize PECOS role=primary and guard Florida facts without explicit source_ids."""
    pecos_role_primary = _state_fact(
        "medicare_specialty",
        {"specialty": "Internal Medicine", "role": "primary"},
        source_id="cms-pecos-enrollment",
        record_id="pecos:role-1",
        source_kind="cms_pecos_enrollment",
    )
    state_primary = _state_fact(
        "specialty",
        {"text": "Internal Medicine", "primary": True},
        source_id="virginia-dhp",
        record_id="va:role-1",
        assertion_type="regulator_record",
        verification_status="regulator_published",
    )
    merged_primary = _compose_category("specialties", [pecos_role_primary, state_primary])
    assert len(merged_primary) == 1
    assert merged_primary[0]["corroborated_fields"] == ["specialty", "primary"]

    fl_first = _state_fact(
        "postgraduate_training",
        {"institution": "Example Hospital", "specialty": "Internal Medicine", "completion_year": 2004},
        source_id="florida-mqa",
        record_id="fl:tr-1",
    )
    fl_second = _state_fact(
        "postgraduate_training",
        {"institution": "Example Hospital", "specialty": "Internal Medicine"},
        source_id="florida-mqa",
        record_id="fl:tr-2",
    )
    fl_first.pop("source_ids")
    fl_second.pop("source_ids")
    assert len(_compose_category("training", [fl_first, fl_second])) == 2
