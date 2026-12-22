# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Tests for lean /profile projection, contact filtering, v14 polish, and clinical_trials."""

from __future__ import annotations

import copy
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api import provider_profile_composer_parts as composer_parts
from api import provider_specialty_cache_entries as specialty_cache
from api.endpoint import npi as npi_api
from api.provider_profile import (
    compose_provider_profile,
    compose_provider_profile_evidence,
)
from api.provider_profile_display import display_value, is_meaningful_contact_value
from api.provider_profile_network_contract import parse_managed_profile_query
from api.provider_specialty_filters import SpecialtyResolutionCache
from process import provider_directory_profile as pd_profile
from process.florida_mqa_profile import STANDARD_CATEGORIES
from process.provider_directory_profile_fast_extract import extract_practitioner_facts
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)
from tests.test_new_york_profile_rows import RESPONSE as NY_BASE_RESPONSE
from tests.test_new_york_profile_rows import parsed_education as parse_ny_education

SYNTHETIC_NPI = 1000000004


def _state_fact(
    fact_type: str,
    fact_value: Any,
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


def _rich_state_projection() -> dict[str, Any]:
    return {
        "generation_id": "state-gen-v14",
        "profile": {
            "categories": {
                "identity": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "name",
                            {"text": "Jordan Example"},
                            source_id="state-a",
                            record_id="st:name-1",
                            display="Jordan Example",
                        )
                    ],
                },
                "specialties": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "specialty",
                            {"text": "Internal Medicine", "primary": True},
                            source_id="state-a",
                            record_id="st:spec-1",
                            display="Internal Medicine",
                            effective_period={"start": "2018-01-01", "end": None},
                        )
                    ],
                },
                "complaints": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "administrative_complaint",
                            {"summary": "Synthetic restricted entry"},
                            source_id="state-a",
                            record_id="st:comp-1",
                            display="Restricted entry",
                            sensitive=True,
                            public_default=False,
                        )
                    ],
                },
            },
            "sources": [{"source_key": "state-a", "source_kind": "state_regulator"}],
            "important_context": ["Synthetic context disclaimer."],
        },
        "evidence": {"records": [{"source_record_id": "st:name-1"}, {"source_record_id": "st:spec-1"}]},
    }


def _rich_fhir_profile() -> dict[str, Any]:
    return {
        "generation_id": "fhir-gen-v14",
        "profile_as_of": "2026-12-21",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a", "org_name": "Example Payer"}],
        "facts": {
            "specialty": {
                "items": [
                    {
                        "value": {"display": "Internal Medicine", "code": "207R00000X"},
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                        "independent_source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            },
            "credential": {
                "items": [
                    {
                        "value": {
                            "classification": "credential",
                            "coding": {"code": "MD", "display": "Doctor of Medicine"},
                        },
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                        "independent_source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            },
            "language": {
                "items": [
                    {
                        "value": {"codes": [{"code": "es", "display": "Spanish"}]},
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                        "independent_source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            },
        },
    }


def _stub_rich_profile_route(monkeypatch: pytest.MonkeyPatch) -> Any:
    state_projection_by_field = _rich_state_projection()
    fhir_profile_by_field = _rich_fhir_profile()
    fhir_record_by_key = {
        "profile": fhir_profile_by_field,
        "evidence": {"facts": fhir_profile_by_field["facts"]},
    }
    monkeypatch.setattr(
        npi_api,
        "fetch_provider_profile_projection",
        AsyncMock(return_value=state_projection_by_field),
    )
    monkeypatch.setattr(
        npi_api,
        "_fetch_provider_directory_profile_map",
        AsyncMock(return_value={SYNTHETIC_NPI: fhir_record_by_key}),
    )
    handler: Any = npi_api.get_provider_profile
    return handler


@pytest.mark.asyncio
async def test_profile_route_lean_default_strips_provenance_and_empty_categories(monkeypatch):
    """Default /profile strips provenance metadata and omits unavailable empty categories."""
    handler = _stub_rich_profile_route(monkeypatch)
    lean_resp = await handler(SimpleNamespace(args={}), str(SYNTHETIC_NPI))
    assert lean_resp.status == 200
    lean_body_by_field = json.loads(lean_resp.body)
    assert "provider_profile_evidence" not in lean_body_by_field
    lean_profile_by_field = lean_body_by_field["provider_profile"]
    assert lean_profile_by_field["composer_version"] == "provider-profile-composer/v16"
    assert lean_profile_by_field["generation_id"]
    assert lean_profile_by_field["profile_as_of"] == "2026-12-21"
    for omitted_key in ("sources", "source_generations", "important_context"):
        assert omitted_key not in lean_profile_by_field
    assert set(lean_profile_by_field["professional_summary"]) == {"text"}
    assert "honors" not in lean_profile_by_field["categories"]
    assert lean_profile_by_field["categories"]["complaints"]["availability"] == "restricted"
    specialty_item = lean_profile_by_field["categories"]["specialties"]["items"][0]
    assert set(specialty_item) == {"type", "display", "value", "effective_period"}
    assert "assertions" not in specialty_item and "item_id" not in specialty_item

    filtered_resp = await handler(SimpleNamespace(args={"categories": "identity,honors"}), str(SYNTHETIC_NPI))
    filtered_categories = json.loads(filtered_resp.body)["provider_profile"]["categories"]
    assert set(filtered_categories) == {"identity", "honors"}
    assert filtered_categories["honors"]["items"] == []


@pytest.mark.asyncio
async def test_profile_route_opt_in_sources_evidence_and_debug_flags(monkeypatch):
    """include_sources restores provenance; include_evidence and debug include both."""
    handler = _stub_rich_profile_route(monkeypatch)
    lean_resp = await handler(SimpleNamespace(args={}), str(SYNTHETIC_NPI))
    sources_resp = await handler(SimpleNamespace(args={"include_sources": "true"}), str(SYNTHETIC_NPI))
    sources_body_by_field = json.loads(sources_resp.body)
    assert "provider_profile_evidence" not in sources_body_by_field
    sources_profile_by_field = sources_body_by_field["provider_profile"]
    assert "sources" in sources_profile_by_field and "source_generations" in sources_profile_by_field
    assert len(sources_profile_by_field["categories"]) == 31
    assert "assertions" in sources_profile_by_field["categories"]["specialties"]["items"][0]
    assert set(sources_profile_by_field["professional_summary"]) == {"label", "text", "authorship", "basis"}

    evidence_resp = await handler(SimpleNamespace(args={"include_evidence": "true"}), str(SYNTHETIC_NPI))
    evidence_body_by_field = json.loads(evidence_resp.body)
    assert "provider_profile_evidence" in evidence_body_by_field
    assert "source_generations" in evidence_body_by_field["provider_profile"]
    assert "assertions" in evidence_body_by_field["provider_profile"]["categories"]["specialties"]["items"][0]

    debug_resp = await handler(SimpleNamespace(args={"debug": "true"}), str(SYNTHETIC_NPI))
    debug_body_by_field = json.loads(debug_resp.body)
    assert debug_body_by_field == evidence_body_by_field
    lean_body_by_field = json.loads(lean_resp.body)
    assert (
        lean_body_by_field["provider_profile"]["generation_id"]
        == sources_profile_by_field["generation_id"]
        == evidence_body_by_field["provider_profile"]["generation_id"]
        == debug_body_by_field["provider_profile"]["generation_id"]
    )
    assert len(lean_resp.body) < len(sources_resp.body) * 0.5


def test_managed_profile_query_accepts_include_sources_and_debug():
    """Managed profile contract admits include_sources and debug with implied provenance flags."""
    _npi_a, default_query = parse_managed_profile_query({"npi": str(SYNTHETIC_NPI)})
    assert not default_query.include_sources and not default_query.include_evidence and not default_query.debug
    assert not default_query.has_explicit_category_filter

    _npi_b, sources_query = parse_managed_profile_query(
        {"npi": str(SYNTHETIC_NPI), "include_sources": "true", "category": "honors"}
    )
    assert sources_query.include_sources and not sources_query.include_evidence
    assert sources_query.has_explicit_category_filter

    _npi_c, debug_query = parse_managed_profile_query({"npi": str(SYNTHETIC_NPI), "debug": "true"})
    assert debug_query.debug and debug_query.include_sources and debug_query.include_evidence

    with pytest.raises(ValueError, match="managed_profile_query_invalid"):
        parse_managed_profile_query({"npi": str(SYNTHETIC_NPI), "include_sources": "TRUE"})


@pytest.mark.parametrize(
    ("raw_contact", "expected_valid"),
    [
        ({"system": "email", "value": "null"}, False),
        ({"system": "email", "value": "N/A"}, False),
        ({"system": "email", "value": "not-an-email"}, False),
        ({"system": "email", "value": "bad email@example.test"}, False),
        ({"system": "email", "value": "office@example.test"}, True),
        ({"system": "phone", "value": "000-000-0000"}, False),
        ({"system": "phone", "value": "12345"}, False),
        ({"system": "phone", "value": "555-0100", "use": "work"}, True),
        ({"system": "fax", "value": "None"}, False),
        ({"name": "Example Clinic", "address": {"line1": "1 Example Way"}}, False),
        ({"name": "Example Annex"}, False),
        ({"name": "null"}, False),
        ("not reported", False),
        ("office@example.test", True),
    ],
)
def test_is_meaningful_contact_value_guards_placeholders_and_preserves_npd_locations(
    raw_contact: Any,
    expected_valid: bool,
):
    assert is_meaningful_contact_value(raw_contact) is expected_valid


def _contact_state_projection() -> dict[str, Any]:
    return {
        "generation_id": "state-contact-gen",
        "profile": {
            "categories": {
                "contact": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "contact",
                            {"system": "email", "value": "null"},
                            source_id="state-a",
                            record_id="st:bad-email",
                            display="Email: null",
                        ),
                        _state_fact(
                            "contact",
                            {"name": "Example Annex", "address": {"line1": "10 Main St"}},
                            source_id="cms-npd",
                            record_id="npd:loc-1",
                            source_kind="cms_npd",
                            display="Example Annex",
                        ),
                        _state_fact(
                            "endpoint",
                            {"name": "Example FHIR", "address": "https://example.test/fhir"},
                            source_id="cms-npd",
                            record_id="npd:ep-1",
                            source_kind="cms_npd",
                            display="Example FHIR — https://example.test/fhir",
                        ),
                    ],
                }
            },
            "sources": [],
        },
    }


def test_contact_filtering_in_composer_drops_bad_telecoms_and_keeps_endpoints():
    """Drop placeholder telecoms in composer while preserving NPD locations and endpoints."""
    fhir_bad_contacts_by_field = {
        "generation_id": "fhir-contact-gen",
        "facts": {
            "contact": {
                "items": [
                    {"value": {"system": "email", "value": "null"}, "source_ids": ["payer-a"]},
                    {"value": {"system": "phone", "value": "000-000-0000"}, "source_ids": ["payer-a"]},
                ],
                "total": 2,
                "truncated": False,
            }
        },
    }
    composed_only_bad = compose_provider_profile(
        SYNTHETIC_NPI, state_projection=None, fhir_profile=fhir_bad_contacts_by_field
    )
    assert composed_only_bad is not None
    bad_contact_group = composed_only_bad["categories"]["contact"]
    assert bad_contact_group["items"] == []
    assert bad_contact_group["availability"] == "unavailable"
    assert "source_reported_total" not in bad_contact_group

    composed_mixed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=_contact_state_projection(),
        fhir_profile=fhir_bad_contacts_by_field,
    )
    assert composed_mixed is not None
    contact_types = [profile_item["type"] for profile_item in composed_mixed["categories"]["contact"]["items"]]
    assert sorted(contact_types) == ["endpoint"]


def test_contact_filtering_in_fast_extract_and_evidence_sql():
    """Fast extract and SQL evidence builder reject placeholder emails and zero phones."""
    extracted = extract_practitioner_facts(
        {
            "active": True,
            "telecom": [
                {"system": "email", "value": "null"},
                {"system": "email", "value": "office@example.test"},
                {"system": "phone", "value": "000-000-0000"},
                {"system": "phone", "value": "555-0100"},
            ],
        },
        "2026-12-21",
    )
    extracted_values = [fact_val["value"] for fact_type, _key, fact_val in extracted if fact_type == "contact"]
    assert extracted_values == ["office@example.test", "555-0100"]

    evidence_sql = pd_profile.profile_evidence_insert_sql(
        target_ref='"fixture"."evidence"',
        source_ref='"fixture"."source"',
        practitioner_ref='"fixture"."practitioner"',
        role_ref='"fixture"."role"',
        organization_ref='"fixture"."organization"',
        service_ref='"fixture"."service"',
        endpoint_ref='"fixture"."endpoint"',
    )
    assert "'not provided'" in evidence_sql and "length(regexp_replace(contact.value ->> 'value'" in evidence_sql


def test_board_certification_display_cleanup_preserves_raw_assertions_and_ny_rows():
    """Strip leading stars and expand AM BRD OF / AOA BRD OF on single and merged items."""
    single_abms = _state_fact(
        "board_certification",
        {"certifying_board": "*AM BRD OF INTERNAL MEDICINE", "specialty": "Internal Medicine"},
        source_id="new-york-nypp",
        record_id="ny:bc-1",
        display="*AM BRD OF INTERNAL MEDICINE — Internal Medicine",
    )
    single_aoa = _state_fact(
        "board_certification",
        {"board_name": "*AOA BRD OF FAMILY PHYSICIANS"},
        source_id="state-b",
        record_id="b:bc-1",
        display="*AOA BRD OF FAMILY PHYSICIANS",
    )
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "cert-clean-gen",
            "profile": {
                "categories": {"certifications": {"availability": "available", "items": [single_abms, single_aoa]}},
                "sources": [],
            },
        },
        fhir_profile=None,
    )
    assert composed is not None
    cert_items_by_record = {
        profile_item["source_record_id"]: profile_item
        for profile_item in composed["categories"]["certifications"]["items"]
    }
    abms_item = cert_items_by_record["ny:bc-1"]
    assert abms_item["display"] == "American Board of Internal Medicine — Internal Medicine"
    assert abms_item["value"]["certifying_board"] == "AM BRD OF INTERNAL MEDICINE"
    assert abms_item["assertions"][0]["display"] == "*AM BRD OF INTERNAL MEDICINE — Internal Medicine"
    assert abms_item["assertions"][0]["value"]["certifying_board"] == "*AM BRD OF INTERNAL MEDICINE"
    assert cert_items_by_record["b:bc-1"]["display"] == "American Osteopathic Board of Family Physicians"
    assert cert_items_by_record["b:bc-1"]["value"]["board_name"] == "AOA BRD OF FAMILY PHYSICIANS"

    ny_payload_by_field: Any = copy.deepcopy(NY_BASE_RESPONSE)
    ny_payload_by_field["data"]["boardCertification"][0]["boardName"] = "*AM BRD OF SURGERY"
    _record, ny_facts = parse_ny_education(ny_payload_by_field)
    board_fact = next(fact for fact in ny_facts if fact["fact_type"] == "board_certification")
    assert board_fact["value_json"]["certifying_board"] == "AM BRD OF SURGERY"
    assert not board_fact["display"].startswith("*")
    assert board_fact["source_json"]["raw_fields"]["boardName"] == "*AM BRD OF SURGERY"


def test_nucc_specialty_labels_corroboration_and_bare_code_summary_guard(monkeypatch):
    """Resolve human-readable NUCC labels, merge matching text, and skip bare codes in summary."""
    monkeypatch.setattr(
        specialty_cache,
        "_NUCC_LABEL_BY_CODE",
        {
            "2081S0010X": "Sports Medicine (Physical Medicine & Rehabilitation)",
            "207Q00000X": "Family Medicine",
        },
    )
    assert specialty_cache.nucc_label_for_code("2081s0010x") == "Sports Medicine (Physical Medicine & Rehabilitation)"
    assert (
        display_value("specialty", {"code": "2081S0010X"})
        == "Sports Medicine (Physical Medicine & Rehabilitation) (2081S0010X)"
    )
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "nucc-merge-gen",
            "profile": {
                "categories": {
                    "specialties": {
                        "availability": "available",
                        "items": [
                            _state_fact(
                                "specialty",
                                {"code": "207Q00000X"},
                                source_id="cms-npd",
                                record_id="npd:spec-1",
                                source_kind="cms_npd",
                                display="207Q00000X",
                            ),
                            _state_fact(
                                "specialty",
                                {"text": "Family Medicine"},
                                source_id="state-a",
                                record_id="st:spec-1",
                                display="Family Medicine",
                            ),
                        ],
                    }
                },
                "sources": [],
            },
        },
        fhir_profile=None,
    )
    assert composed is not None
    specialty_items = composed["categories"]["specialties"]["items"]
    assert len(specialty_items) == 1
    assert specialty_items[0]["assertion_count"] == 2

    monkeypatch.setattr(specialty_cache, "_NUCC_LABEL_BY_CODE", {})
    bare_code_profile = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=None,
        fhir_profile={"facts": {"specialty": {"items": [{"value": {"code": "2081S0010X"}}]}}},
    )
    assert bare_code_profile is not None
    assert "professional_summary" not in bare_code_profile


@pytest.mark.asyncio
async def test_specialty_cache_refresh_uses_savepoint_inside_transactions():
    """Failed cache refresh inside an active transaction rolls back only its nested savepoint."""
    nested_events: list[str] = []

    class _FailingTxSession:
        def in_transaction(self) -> bool:
            return True

        @asynccontextmanager
        async def begin_nested(self):
            nested_events.append("enter")
            try:
                yield
            except BaseException:
                nested_events.append("rollback")
                raise

        async def execute(self, _statement):
            raise RuntimeError("missing table")

    cache = SpecialtyResolutionCache()
    await cache.ensure(_FailingTxSession())
    assert nested_events == ["enter", "rollback"]


def _demographics_state_projection() -> dict[str, Any]:
    return {
        "generation_id": "demo-gen",
        "profile": {
            "categories": {
                "demographics": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "administrative_gender",
                            {"gender": "M"},
                            source_id="cms-npd",
                            record_id="npd:gender-1",
                            source_kind="cms_npd",
                            display="M",
                        ),
                        _state_fact(
                            "administrative_gender",
                            {"gender": "unknown"},
                            source_id="state-a",
                            record_id="st:gender-unk",
                            display="Unknown",
                        ),
                    ],
                }
            },
            "sources": [],
        },
    }


def test_demographics_merges_gender_suppresses_unknown_and_retains_fhir_evidence():
    """Normalize FHIR and CMS NPD gender to Male/Female, drop unknown when known, keep evidence."""
    state_projection_by_field = _demographics_state_projection()
    fhir_profile_by_field = {
        "generation_id": "fhir-demo-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "administrative_gender": {
                "items": [
                    {
                        "value": {"code": "male", "label": "FHIR administrative gender"},
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            }
        },
    }
    composed = compose_provider_profile(
        SYNTHETIC_NPI, state_projection=state_projection_by_field, fhir_profile=fhir_profile_by_field
    )
    assert composed is not None
    demo_items = composed["categories"]["demographics"]["items"]
    assert len(demo_items) == 1
    assert demo_items[0]["display"] == "Male"
    assert demo_items[0]["corroborated_fields"] == ["gender"]
    assert demo_items[0]["source_kinds"] == ["cms_npd", "provider_directory_fhir"]
    evidence_by_key = compose_provider_profile_evidence(
        state_projection=state_projection_by_field,
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
    )
    assert evidence_by_key is not None
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["administrative_gender"]["items"]) == 1

    unknown_only = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=None,
        fhir_profile={
            "facts": {
                "administrative_gender": {
                    "items": [{"value": {"code": "unknown", "label": "FHIR administrative gender"}}]
                }
            }
        },
    )
    assert unknown_only is not None
    assert unknown_only["categories"]["demographics"]["items"][0]["display"] == "Unknown"


def test_demographics_gender_falls_back_past_unrecognized_earlier_field():
    """Continue past unrecognized code field to resolve gender from later fields."""
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "demo-fallback-gen",
            "profile": {
                "categories": {
                    "demographics": {
                        "availability": "available",
                        "items": [
                            _state_fact(
                                "administrative_gender",
                                {"code": "X", "gender": "male"},
                                source_id="state-a",
                                record_id="st:gender-x",
                                display="X",
                            )
                        ],
                    }
                },
                "sources": [],
            },
        },
        fhir_profile={
            "facts": {
                "administrative_gender": {"items": [{"value": {"code": "male", "label": "FHIR administrative gender"}}]}
            }
        },
    )
    assert composed is not None
    (gender_item,) = composed["categories"]["demographics"]["items"]
    assert gender_item["display"] == "Male"
    assert gender_item["corroborated_fields"] == ["gender"]
    assert gender_item["assertion_count"] == 2


def _organization_test_facts() -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    all_caps_org = _state_fact(
        "organization",
        {"name": "ATLANTIC MEDICAL GROUP", "npi": "1234567893"},
        source_id="cms-npd",
        record_id="npd:org-1",
        source_kind="cms_npd",
        display="ATLANTIC MEDICAL GROUP",
    )
    mixed_org = _state_fact(
        "organization",
        {"name": "Atlantic Medical Group, LLC"},
        source_id="state-a",
        record_id="st:org-1",
        display="Atlantic Medical Group",
    )
    other_npi_org = _state_fact(
        "organization",
        {"name": "Atlantic Medical Group", "npi": "1999999992"},
        source_id="state-b",
        record_id="st:org-2",
        display="Atlantic Medical Group",
    )
    uhc_org = _state_fact(
        "organization",
        {
            "name": "Atlantic Medical Group",
            "address_status": "payer_directory_candidate",
            "tin_status": "unavailable_from_uhc_source",
            "tax_id": None,
        },
        source_id="uhc-dir",
        record_id="uhc:org-1",
        display="Atlantic Medical Group — payer-directory candidate location; TIN unavailable from UHC source",
    )
    return all_caps_org, mixed_org, other_npi_org, uhc_org


def test_organizations_case_insensitive_dedup_and_fences():
    """Merge ALL-CAPS and mixed-case organizations while fencing NPI, TIN, and UHC statuses."""
    all_caps_org, mixed_org, other_npi_org, uhc_org = _organization_test_facts()
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "org-gen",
            "profile": {
                "categories": {
                    "organizations": {"availability": "available", "items": [all_caps_org, mixed_org, uhc_org]}
                },
                "sources": [],
            },
        },
        fhir_profile=None,
    )
    assert composed is not None
    org_items = composed["categories"]["organizations"]["items"]
    assert len(org_items) == 2
    merged_org = next(org_item for org_item in org_items if org_item["assertion_count"] == 2)
    assert merged_org["display"] == "Atlantic Medical Group"
    assert merged_org["corroborated_fields"] == ["name"]
    assert merged_org["source_kinds"] == ["cms_npd", "state_regulator"]

    bridged = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "org-bridge-gen",
            "profile": {
                "categories": {
                    "organizations": {"availability": "available", "items": [all_caps_org, mixed_org, other_npi_org]}
                },
                "sources": [],
            },
        },
        fhir_profile=None,
    )
    assert bridged is not None
    assert len(bridged["categories"]["organizations"]["items"]) == 1
    assert bridged["categories"]["organizations"]["items"][0]["value"]["npis"] == ["1234567893", "1999999992"]


def test_organizations_same_tier_adopts_mixed_case_display_while_keeping_npi():
    """Prefer mixed-case display when an ALL-CAPS same-tier record carries richer fields."""
    all_caps_org, _mixed_org, _other_npi_org, _uhc_org = _organization_test_facts()
    same_tier = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "org-tier-gen",
            "profile": {
                "categories": {"organizations": {"availability": "available", "items": [all_caps_org]}},
                "sources": [],
            },
        },
        fhir_profile={
            "facts": {"organization": {"items": [{"value": {"name": "Atlantic Medical Group"}}], "total": 1}}
        },
    )
    assert same_tier is not None
    (tier_org,) = same_tier["categories"]["organizations"]["items"]
    assert tier_org["display"] == "Atlantic Medical Group"
    assert tier_org["value"]["npi"] == "1234567893"


def test_organizations_merge_preserves_missing_npi_and_tax_id_on_winner():
    """Copy missing npi and tax_id from merged members onto the preferred organization value."""
    rich_location_org = _state_fact(
        "organization",
        {"name": "Atlantic Medical Group", "city": "Exampletown", "state": "NJ"},
        source_id="state-a",
        record_id="st:org-loc",
        display="Atlantic Medical Group",
    )
    identifiers_org = _state_fact(
        "organization",
        {"name": "ATLANTIC MEDICAL GROUP", "npi": "1234567893", "tax_id": "99-0000001"},
        source_id="cms-npd",
        record_id="npd:org-ids",
        source_kind="cms_npd",
        display="ATLANTIC MEDICAL GROUP",
    )
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "org-ids-gen",
            "profile": {
                "categories": {
                    "organizations": {"availability": "available", "items": [rich_location_org, identifiers_org]}
                },
                "sources": [],
            },
        },
        fhir_profile=None,
    )
    assert composed is not None
    (merged_org,) = composed["categories"]["organizations"]["items"]
    assert merged_org["display"] == "Atlantic Medical Group"
    assert merged_org["value"]["city"] == "Exampletown"
    assert merged_org["value"]["state"] == "NJ"
    assert merged_org["value"]["npi"] == "1234567893"
    assert merged_org["value"]["tax_id"] == "99-0000001"


def _credential_state_projection() -> dict[str, Any]:
    return {
        "generation_id": "cred-gen",
        "profile": {
            "categories": {
                "certifications": {
                    "availability": "available",
                    "items": [
                        _state_fact(
                            "credential",
                            "MD",
                            source_id="cms-doctors",
                            record_id="cms:cred-1",
                            source_kind="cms_doctors",
                            display="Reported credential: MD",
                        ),
                        _state_fact(
                            "credential",
                            "M.D.",
                            source_id="cms-npd",
                            record_id="npd:cred-1",
                            source_kind="cms_npd",
                            display="Reported credential: M.D.",
                        ),
                        _state_fact(
                            "credential",
                            "DO",
                            source_id="state-a",
                            record_id="st:cred-do",
                            display="Reported credential: DO",
                        ),
                    ],
                }
            },
            "sources": [],
        },
        "cms_evidence": {"records": [{"source_record_id": "cms:cred-1"}]},
    }


def _credential_fhir_profile() -> dict[str, Any]:
    return {
        "generation_id": "fhir-cred-gen",
        "sources": [{"source_id": "payer-a", "endpoint_id": "ep-a"}],
        "facts": {
            "credential": {
                "items": [
                    {
                        "value": {
                            "classification": "credential",
                            "coding": {"code": "MD", "display": "Doctor of Medicine"},
                        },
                        "source_ids": ["payer-a"],
                        "source_count": 1,
                    }
                ],
                "total": 1,
                "truncated": False,
            },
            "qualification_detail": {
                "items": [
                    {
                        "value": {
                            "code_codes": [{"code": "MD", "display": "Doctor of Medicine"}],
                            "issuer_display": "Example Medical Board",
                            "period_start": "2010-01-01",
                        },
                        "source_ids": ["payer-a"],
                    },
                    {
                        "value": {
                            "code_codes": [{"code": "MD", "display": "Doctor of Medicine"}],
                            "issuer_display": "Other Medical Board",
                            "period_start": "2010-01-01",
                        },
                        "source_ids": ["payer-b"],
                    },
                ],
                "total": 2,
                "truncated": False,
            },
        },
    }


def test_degree_credentials_merge_with_mixed_case_winner_and_preserve_fhir_evidence():
    """Merge MD / M.D. / Doctor of Medicine across CMS and FHIR without merging DO or conflicting issuers."""
    state_projection_by_field = _credential_state_projection()
    fhir_profile_by_field = _credential_fhir_profile()
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection=state_projection_by_field,
        fhir_profile=fhir_profile_by_field,
    )
    assert composed is not None
    cert_items = composed["categories"]["certifications"]["items"]
    md_items = [
        cert_item
        for cert_item in cert_items
        if cert_item["type"] == "credential" and cert_item["display"] == "Doctor of Medicine (MD)"
    ]
    assert len(md_items) == 1
    assert md_items[0]["source_kinds"] == ["cms_doctors", "cms_npd", "provider_directory_fhir"]
    assert md_items[0]["corroborated_fields"] == ["credential"]
    assert any(cert_item["value"] == "DO" for cert_item in cert_items)
    issuer_details = [cert_item for cert_item in cert_items if cert_item["type"] == "qualification_detail"]
    assert len(issuer_details) == 2

    evidence_by_key = compose_provider_profile_evidence(
        state_projection=state_projection_by_field,
        fhir_evidence={"facts": fhir_profile_by_field["facts"]},
        provider_profile=composed,
    )
    assert evidence_by_key is not None
    assert len(evidence_by_key["sources"]["provider_directory_fhir"]["facts"]["credential"]["items"]) == 1
    assert len(evidence_by_key["sources"]["cms_doctors"]["records"]) == 1


def test_clinical_trials_category_routes_and_exact_deduplicates():
    """Route clinical_trial_investigator and clinical_trial_leadership into the 31st category."""
    assert len(STANDARD_CATEGORIES) == 31
    assert STANDARD_CATEGORIES[-1] == "clinical_trials"
    trial_value_by_field = {
        "nct_id": "NCT00000001",
        "role": "Principal Investigator",
        "title": "Example Phase II Trial",
    }
    composed = compose_provider_profile(
        SYNTHETIC_NPI,
        state_projection={
            "generation_id": "trial-gen",
            "profile": {
                "categories": {
                    "clinical_trials": {
                        "availability": "available",
                        "items": [
                            _state_fact(
                                "clinical_trial_investigator",
                                trial_value_by_field,
                                source_id="ctgov-a",
                                record_id="ct:1",
                                display="NCT00000001 — Principal Investigator",
                            ),
                            _state_fact(
                                "clinical_trial_investigator",
                                trial_value_by_field,
                                source_id="ctgov-b",
                                record_id="ct:2",
                                display="NCT00000001 — Principal Investigator",
                            ),
                        ],
                    }
                },
                "sources": [],
            },
        },
        fhir_profile={
            "facts": {
                "clinical_trial_leadership": {
                    "items": [{"value": {"nct_id": "NCT00000002", "role": "Study Chair"}}],
                    "total": 1,
                }
            }
        },
    )
    assert composed is not None
    trial_items = composed["categories"]["clinical_trials"]["items"]
    assert len(trial_items) == 2
    investigator_item = next(
        trial_item for trial_item in trial_items if trial_item["type"] == "clinical_trial_investigator"
    )
    assert investigator_item["assertion_count"] == 2
    assert any(trial_item["type"] == "clinical_trial_leadership" for trial_item in trial_items)
    assert composer_parts.PROFILE_COMPOSER_VERSION == "provider-profile-composer/v16"
