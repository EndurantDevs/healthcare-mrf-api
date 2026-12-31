# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Domain-specific Florida MQA fact builders for master, licensure, and specialty reports."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

from process.provider_profile_reported_range import normalize_reported_range

from .compat import florida_override
from .constants import _NON_ALNUM
from .fact_builders import FactBuildContext, FactBuildOptions, _profile_data_facts, build_fact_payload
from .parsing import _address_display, _address_value, _first, _normalize_source_date, _without_empty
from .source_catalog import FloridaSource


def _profile_master_identity_demographics_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build identity and demographic facts from one profile master row."""
    facts: list[dict[str, Any]] = []
    context = FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact)
    given_items = [val for val in (source_row.get("f_name", ""), source_row.get("m_name", "")) if val]
    suffix_items = [source_row["name_suffix"]] if source_row.get("name_suffix") else []
    display_name = " ".join([*given_items, source_row.get("l_name", ""), *suffix_items]).strip()
    if display_name:
        name = _without_empty(
            {"text": display_name, "family": source_row.get("l_name", ""), "given": given_items, "suffix": suffix_items}
        )
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category="identity",
                    fact_type="name",
                    display=f"Practitioner name: {display_name}",
                    value_json=name,
                    fact_key={"name": name},
                    assertion_type="state_reported",
                    verification_status="government_source",
                    infer_effective_period=False,
                ),
            )
        )
    reported_range = florida_override("normalize_reported_range", normalize_reported_range)(
        source_row.get("birth_year_range", "")
    )
    if reported_range:
        range_value_by_key = reported_range["value"]
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category="demographics",
                    fact_type=reported_range["fact_type"],
                    display=reported_range["display"],
                    value_json=range_value_by_key,
                    fact_key={reported_range["fact_type"]: range_value_by_key},
                    infer_effective_period=False,
                ),
            )
        )
    return facts


def _profile_master_state_license_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build the Florida license fact from one profile master row."""
    rank_effective_date, _ = _normalize_source_date(source_row.get("rank_efct_dte", ""))
    original_issue_date, _ = _normalize_source_date(source_row.get("orig_dte", ""))
    expiration_date, _ = _normalize_source_date(source_row.get("expr_dte", ""))
    license_value = _without_empty(
        {
            "jurisdiction": "FL",
            "profession_code": source_row.get("pro_cde", ""),
            "license_number": source_row.get("lic_nbr", ""),
            "status_code": source_row.get("lic_sta_cde", ""),
            "status": source_row.get("lic_sta_desc", ""),
            "active_status_code": source_row.get("lic_actv_sta_cde", ""),
            "active_status": source_row.get("lic_actv_sta_desc", ""),
            "rank_code": source_row.get("rank_cde", ""),
            "rank": source_row.get("rank_desc", ""),
            "rank_effective_date": rank_effective_date,
            "original_issue_date": original_issue_date,
            "expiration_date": expiration_date,
        }
    )
    display_fields = ("lic_nbr", "lic_sta_desc", "rank_desc")
    license_display = " — ".join(source_row[field] for field in display_fields if source_row.get(field))
    return [
        build_fact_payload(
            profile_source,
            source_row,
            FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
            FactBuildOptions(
                category="licenses",
                fact_type="state_license",
                display=f"Florida license: {license_display}",
                value_json=license_value,
                effective_start=original_issue_date or None,
                effective_end=expiration_date or None,
                fact_key=(
                    "state_license:FL:"
                    f"{_NON_ALNUM.sub('', source_row.get('lic_nbr', '').upper())}:"
                    f"{source_row.get('pro_cde', '')}"
                ),
                assertion_type="state_reported",
                verification_status="government_source",
            ),
        )
    ]


def _profile_master_other_license_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build the other-state-license indicator from one profile master row."""
    facts: list[dict[str, Any]] = []
    other_license = source_row.get("other_license", "").upper()
    if other_license:
        other_license_labels_by_key = {
            "Y": (True, "Reported another state license"),
            "N": (False, "Reported no other state license"),
        }
        reported, other_license_display = other_license_labels_by_key.get(
            other_license,
            (None, f"Other state license indicator: {other_license}"),
        )
        other_license_value = _without_empty({"reported": reported, "source_code": other_license})
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
                FactBuildOptions(
                    category="licenses",
                    fact_type="other_state_license_indicator",
                    display=other_license_display,
                    value_json=other_license_value,
                    fact_key={"other_state_license_indicator": other_license_value},
                    infer_effective_period=False,
                ),
            )
        )
    return facts


def _profile_master_practice_nica_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build practice-start and NICA facts from one profile master row."""
    facts: list[dict[str, Any]] = []
    context = FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact)
    practice_start = source_row.get("yr_began_practice", "")
    if practice_start:
        normalized_practice_start, precision = _normalize_source_date(practice_start)
        practice_start_value_by_key = {
            "start": normalized_practice_start,
            "precision": precision,
        }
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category="professional_experience",
                    fact_type="practice_start",
                    display=f"Began practicing: {practice_start}",
                    value_json=practice_start_value_by_key,
                    effective_start=normalized_practice_start,
                    fact_key={"practice_start": practice_start_value_by_key},
                    infer_effective_period=False,
                ),
            )
        )
    nica_code = source_row.get("nica_payment", "").upper()
    if nica_code:
        nica_status = {
            "Y": ("reported_paid", "NICA assessment reported paid"),
            "E": ("reported_exempt", "NICA assessment reported exempt"),
            "N": ("reported_not_paid", "NICA assessment reported not paid"),
        }.get(nica_code, ("reported_unknown", f"NICA assessment code: {nica_code}"))
        nica_value_by_key = {"status": nica_status[0], "source_code": nica_code}
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category="program_reports",
                    fact_type="nica_assessment_status",
                    display=nica_status[1],
                    value_json=nica_value_by_key,
                    fact_key={"nica_assessment_status": nica_value_by_key},
                    infer_effective_period=False,
                ),
            )
        )
    return facts


def _profile_master_address_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build deduplicated address facts from one profile master row."""
    facts: list[dict[str, Any]] = []
    context = FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact)
    addresses_by_key: dict[str, dict[str, Any]] = {}
    for prefix, location_type in (
        ("ml_", "mailing"),
        ("", "practice_primary"),
        ("pl2_", "practice_secondary_2"),
        ("pl3_", "practice_secondary_3"),
    ):
        address = _address_value(source_row, prefix=prefix, location_type=location_type)
        if address is None:
            continue
        address_without_role_by_key = {
            key: field_value for key, field_value in address.items() if key != "location_type"
        }
        address_key = json.dumps(address_without_role_by_key, sort_keys=True)
        existing_address = addresses_by_key.setdefault(
            address_key,
            {**address_without_role_by_key, "location_types": []},
        )
        existing_address["location_types"].append(location_type)
    for address_key, address in sorted(addresses_by_key.items()):
        address["location_types"] = sorted(set(address["location_types"]))
        facts.append(
            build_fact_payload(
                profile_source,
                source_row,
                context,
                FactBuildOptions(
                    category="locations",
                    fact_type="provider_address",
                    display=_address_display(address),
                    value_json=address,
                    fact_key=hashlib.sha256(address_key.encode()).hexdigest()[:16],
                    infer_effective_period=False,
                ),
            )
        )
    return facts


def _profile_master_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Build reviewed identity and biography facts from a profile master row."""
    facts: list[dict[str, Any]] = []
    for builder_name, default_builder in (
        ("_profile_master_identity_demographics_facts", _profile_master_identity_demographics_facts),
        ("_profile_master_state_license_facts", _profile_master_state_license_facts),
        ("_profile_master_other_license_facts", _profile_master_other_license_facts),
        ("_profile_master_practice_nica_facts", _profile_master_practice_nica_facts),
        ("_profile_master_address_facts", _profile_master_address_facts),
    ):
        facts.extend(
            florida_override(builder_name, default_builder)(
                profile_source,
                source_row,
                run_id=run_id,
                record_id=record_id,
                npi=npi,
                artifact=artifact,
            )
        )
    return facts


def _state_license_fields_by_name(source_row: Mapping[str, str]) -> dict[str, Any]:
    """Shape the reviewed source fields for one Florida license fact."""
    original_date, _ = _normalize_source_date(_first(source_row, "orig_dte", "original_date"))
    expiration_date, _ = _normalize_source_date(_first(source_row, "expr_dte", "expire_date"))
    status_effective_date, _ = _normalize_source_date(source_row.get("status_effective_date", ""))
    profession_code = _first(source_row, "pro_cde", "profession_code")
    rank_code = _first(source_row, "rank_cde", "rank_code")
    license_number = _first(source_row, "lic_nbr", "license_number")
    status = _first(source_row, "lic_sta_desc", "license_status_description")
    active_status = _first(
        source_row,
        "lic_actv_sta_desc",
        "license_active_status_description",
    )
    safe_indicators = _without_empty(
        {
            "multi_state_license": source_row.get("multi_state_license_indicator", ""),
            "prescribing": source_row.get("prescribe_ind", ""),
            "dispensing": source_row.get("dispensing_ind", ""),
            "other_license": source_row.get("other_license", ""),
        }
    )
    return {
        "original_date": original_date,
        "expiration_date": expiration_date,
        "status_effective_date": status_effective_date,
        "profession_code": profession_code,
        "profession": source_row.get("profession_name", ""),
        "rank_code": rank_code,
        "license_number": license_number,
        "status": status,
        "active_status": active_status,
        "value_json": _without_empty(
            {
                "jurisdiction": "FL",
                "profession_code": profession_code,
                "profession": source_row.get("profession_name", ""),
                "rank_code": rank_code,
                "license_number": license_number,
                "status": status,
                "active_status": active_status,
                "original_issue_date": original_date,
                "expiration_date": expiration_date,
                "status_effective_date": status_effective_date,
                "modifiers": source_row.get("mod_cdes", ""),
                "license_indicators": safe_indicators,
            }
        ),
    }


def _state_license_fact_payload(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    """Publish reviewed license fields while keeping contact/identity data raw-only."""
    license_fields_by_name = _state_license_fields_by_name(source_row)
    field_value = license_fields_by_name["value_json"]
    original_date = license_fields_by_name["original_date"]
    expiration_date = license_fields_by_name["expiration_date"]
    status_effective_date = license_fields_by_name["status_effective_date"]
    profession_code = license_fields_by_name["profession_code"]
    rank_code = license_fields_by_name["rank_code"]
    license_number = license_fields_by_name["license_number"]
    status = license_fields_by_name["status"]
    active_status = license_fields_by_name["active_status"]
    display_parts = [
        part
        for part in (
            license_fields_by_name["profession"],
            license_number,
            status,
            active_status,
        )
        if part
    ]
    display = " — ".join(display_parts)
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            category="licenses",
            fact_type=profile_source.fact_type,
            display=f"{profile_source.title}: {display}" if display else profile_source.title,
            value_json=field_value,
            effective_start=status_effective_date or original_date or None,
            effective_end=expiration_date or None,
            fact_key={
                "jurisdiction": "FL",
                "profession_code": profession_code,
                "rank_code": rank_code,
                "license_number": _NON_ALNUM.sub("", license_number.upper()),
                "status": status,
                "active_status": active_status,
                "status_effective_date": status_effective_date,
            },
            assertion_type="state_reported",
            verification_status="government_source",
        ),
    )


def _state_license_facts(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    facts = [
        _state_license_fact_payload(
            profile_source,
            source_row,
            run_id=run_id,
            record_id=record_id,
            npi=npi,
            artifact=artifact,
        )
    ]
    restricted_indicators = _without_empty(
        {
            "board_action": source_row.get("board_action_indicator", ""),
            "administrative_complaints": source_row.get("administrative_complaints_indicator", ""),
            "emergency_order": source_row.get("emergency_order_indicator", ""),
            "final_order": source_row.get("final_order_indicator", ""),
        }
    )
    if not restricted_indicators:
        return facts
    license_number = _first(source_row, "lic_nbr", "license_number")
    field_value_by_key = {
        "jurisdiction": "FL",
        "license_number": license_number,
        "regulatory_indicators": restricted_indicators,
    }
    facts.append(
        build_fact_payload(
            profile_source,
            source_row,
            FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
            FactBuildOptions(
                category="regulatory_actions",
                fact_type="license_regulatory_indicators",
                display="Restricted Florida license regulatory indicators",
                value_json=field_value_by_key,
                fact_key=field_value_by_key,
                assertion_type="state_reported",
                verification_status="government_source",
                sensitive=True,
                public_default=False,
            ),
        )
    )
    return facts


def _administrative_complaint_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    activity_date, _ = _normalize_source_date(source_row.get("case_activity_date", ""))
    field_value = _without_empty(
        {
            "jurisdiction": "FL",
            "case_number": source_row.get("case_number", ""),
            "activity_type": source_row.get("case_activity_type", ""),
            "activity_date": activity_date,
            "profession": source_row.get("profession", ""),
            "license_number": source_row.get("license_number", ""),
            "disposition": "allegation_not_final_action",
        }
    )
    details = " — ".join(
        profile_item
        for profile_item in (
            source_row.get("case_number", ""),
            source_row.get("case_activity_type", ""),
            activity_date,
        )
        if profile_item
    )
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            display=(f"Administrative complaint (allegation): {details}" if details else profile_source.title),
            value_json=field_value,
            effective_start=activity_date or None,
            fact_key={
                "case_number": source_row.get("case_number", ""),
                "activity_type": source_row.get("case_activity_type", ""),
                "activity_date": activity_date,
            },
        ),
    )


def _pain_management_value(
    source_row: Mapping[str, str],
    report_period: Mapping[str, Any],
) -> dict[str, Any]:
    """Build the reviewed value carried by one pain-management fact."""
    return _without_empty(
        {
            "jurisdiction": "FL",
            "clinic": _without_empty(
                {
                    "name": source_row.get("clinic_name", ""),
                    "license_number": source_row.get("lic_nbr", ""),
                    "license_status": source_row.get("lic_status", ""),
                    "practice_location": source_row.get("pl_address", ""),
                }
            ),
            "reporting_period": report_period,
            "reporting_provider": _without_empty(
                {
                    "profession": source_row.get("reporting_phy_prof", ""),
                    "license_number": source_row.get("reporting_phy_lic_nbr", ""),
                }
            ),
            "patient_counts": _without_empty(
                {
                    "new": source_row.get("new_cnt", ""),
                    "repeat": source_row.get("repeat_cnt", ""),
                    "discharged_for_abuse": source_row.get("abuse_cnt", ""),
                    "discharged_for_diversion": source_row.get("divrsn_cnt", ""),
                    "out_of_state": source_row.get("oos_cnt", ""),
                }
            ),
        }
    )


def _pain_management_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    """Build one reviewed pain-management report fact."""
    report_period = _without_empty({"year": source_row.get("year", ""), "quarter": source_row.get("qtr", "")})
    field_value = _pain_management_value(source_row, report_period)
    period_display = " ".join(
        profile_item
        for profile_item in (
            source_row.get("year", ""),
            f"Q{source_row['qtr']}" if source_row.get("qtr") else "",
        )
        if profile_item
    )
    details = " — ".join(
        profile_item for profile_item in (source_row.get("clinic_name", ""), period_display) if profile_item
    )
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            display=f"Pain management clinic report: {details}" if details else profile_source.title,
            value_json=field_value,
            fact_key={
                "clinic_license": source_row.get("lic_nbr", ""),
                "reporting_provider_license": source_row.get("reporting_phy_lic_nbr", ""),
                "year": source_row.get("year", ""),
                "quarter": source_row.get("qtr", ""),
            },
        ),
    )


def _pharmacy_relationship_value(
    source_row: Mapping[str, str],
    *,
    original_date: str,
    expiration_date: str,
    status_effective_date: str,
) -> dict[str, Any]:
    """Build the reviewed value carried by one pharmacy relationship."""
    pharmacy_location = _without_empty(
        {
            "address_line_1": source_row.get("pharm_pl_addr_l1", ""),
            "address_line_2": source_row.get("pharm_pl_addr_l2", ""),
            "address_line_3": source_row.get("pharm_pl_addr_l3", ""),
            "city": source_row.get("pharm_pl_cty", ""),
            "state": source_row.get("pharm_pl_st", ""),
            "postal_code": source_row.get("pharm_pl_zip", ""),
        }
    )
    return _without_empty(
        {
            "jurisdiction": "FL",
            "relationship_profession": source_row.get("rltn_prof_nme", ""),
            "related_license": _without_empty(
                {
                    "license_number": source_row.get("rltn_lic_nbr", ""),
                    "status_code": source_row.get("rltn_lic_sta_cde", ""),
                    "status": source_row.get("rltn_lic_sta_desc", ""),
                    "secondary_status_code": source_row.get("rltn_lic_sec_sta_cde", ""),
                    "secondary_status": source_row.get("rltn_lic_sec_sta_desc", ""),
                }
            ),
            "pharmacy": _without_empty(
                {
                    "name": source_row.get("pharm_key_name", ""),
                    "doing_business_as": source_row.get("pharm_dba_name", ""),
                    "license_number": source_row.get("pharm_lic_nbr", ""),
                    "license_status_code": source_row.get("pharm_lic_sta_cde", ""),
                    "license_status": source_row.get("pharm_lic_sta_desc", ""),
                    "original_issue_date": original_date,
                    "status_effective_date": status_effective_date,
                    "expiration_date": expiration_date,
                    "practice_location": pharmacy_location,
                    "phone": source_row.get("pharm_phne_nbr", ""),
                    "phone_extension": source_row.get("pharm_phne_ext", ""),
                }
            ),
        }
    )


def _pharmacy_relationship_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    """Build one reviewed pharmacy relationship fact."""
    original_date, _ = _normalize_source_date(source_row.get("pharm_orig_dte", ""))
    expiration_date, _ = _normalize_source_date(source_row.get("pharm_expr_dte", ""))
    status_effective_date, _ = _normalize_source_date(source_row.get("pharm_stat_efctv_dte", ""))
    field_value = _pharmacy_relationship_value(
        source_row,
        original_date=original_date,
        expiration_date=expiration_date,
        status_effective_date=status_effective_date,
    )
    relationship = source_row.get("rltn_prof_nme", "")
    pharmacy_name = source_row.get("pharm_key_name", "")
    details = " — ".join(profile_item for profile_item in (relationship, pharmacy_name) if profile_item)
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            display=f"Pharmacy relationship: {details}" if details else profile_source.title,
            value_json=field_value,
            effective_start=status_effective_date or original_date or None,
            effective_end=expiration_date or None,
            fact_key={
                "pharmacy_license": source_row.get("pharm_lic_nbr", ""),
                "related_license": source_row.get("rltn_lic_nbr", ""),
                "relationship_profession": relationship,
            },
        ),
    )


def _medical_cannabis_authorization(course: str) -> tuple[str, str, str]:
    """Return the semantic identity and label for one course type."""
    course_token = course.strip().upper()
    if course_token in {"D", "DIRECTOR"}:
        return (
            "dispensing_organization_medical_director_eligibility",
            "dispensing_organization_medical_director_eligibility",
            "Eligible to serve as a dispensing organization medical director",
        )
    if course_token in {"P", "PHYSICIAN"}:
        return (
            "medical_cannabis_ordering",
            "medical_cannabis_ordering_authorization",
            "Authorized to order medical cannabis and low-THC cannabis",
        )
    return (
        "medical_cannabis_course_listing",
        "medical_cannabis_course_listing",
        "Florida medical cannabis course listing",
    )


def _medical_cannabis_practice_location(source_row: Mapping[str, str]) -> dict[str, Any]:
    """Keep the source's reported address fields without adding inferred geography."""
    return _without_empty(
        {
            "address_line_1": source_row.get("pl_addr_line1", ""),
            "address_line_2": source_row.get("pl_addr_line2", ""),
            "address_line_3": source_row.get("pl_addr_line3", ""),
            "city": source_row.get("pl_addr_cty", ""),
            "state": source_row.get("pl_st_cde", ""),
            "postal_code": source_row.get("pl_zip", ""),
            "county": source_row.get("pl_cnty", ""),
        }
    )


def _medical_cannabis_fact(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any]:
    """Build one reviewed medical-cannabis authorization fact."""
    course = source_row.get("course_type", "")
    course_token = course.strip().upper()
    authorization_type, semantic_fact_type, display = _medical_cannabis_authorization(course)
    completion_date_source = source_row.get("dte_compl", "")
    completion_date, completion_precision = _normalize_source_date(completion_date_source)
    field_value = _without_empty(
        {
            "jurisdiction": "FL",
            "authorization_type": authorization_type,
            "course_type": course,
            "course_type_code": course_token,
            "course_completed_date": completion_date,
            "course_completed_precision": completion_precision if completion_date else "",
            "submitted_by_code": source_row.get("submitted_by", ""),
            "license_number": source_row.get("lic_nbr", ""),
            "practice_location": _medical_cannabis_practice_location(source_row),
            "practice_phone": source_row.get("phne_nbr", ""),
            "specialties": [entry.strip() for entry in source_row.get("specialties", "").split("|") if entry.strip()],
            "location_context": "source_reported_practice_contact",
            "network_bound": False,
        }
    )
    if completion_date:
        display = f"{display} — course completed {completion_date}"
    return build_fact_payload(
        profile_source,
        source_row,
        FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        FactBuildOptions(
            category="prescribing_authorizations",
            fact_type=semantic_fact_type,
            display=display,
            value_json=field_value,
        ),
    )


def _specialized_fact_for_row(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Map source-specific supplemental rows through their reviewed builder."""
    builder_by_source_key = {
        "medical_cannabis_authorization": florida_override("_medical_cannabis_fact", _medical_cannabis_fact),
        "administrative_complaints": florida_override("_administrative_complaint_fact", _administrative_complaint_fact),
        "pain_management_report": florida_override("_pain_management_fact", _pain_management_fact),
        "pharmacy_pharmacist": florida_override("_pharmacy_relationship_fact", _pharmacy_relationship_fact),
    }
    fact_builder = builder_by_source_key.get(profile_source.key)
    if fact_builder is None:
        return None
    return fact_builder(
        profile_source,
        source_row,
        run_id=run_id,
        record_id=record_id,
        npi=npi,
        artifact=artifact,
    )


def _facts_for_row(
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    *,
    run_id: str,
    record_id: str,
    npi: int | None,
    artifact: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Map one normalized source row into reviewed provider-profile facts."""
    if profile_source.key == "counties":
        return []
    fact_builder = None
    if profile_source.key == "profile_master":
        fact_builder = florida_override("_profile_master_facts", _profile_master_facts)
    elif profile_source.key in {
        "license_status",
        "licensure_current",
        "licensure_all_statuses",
    }:
        fact_builder = florida_override("_state_license_facts", _state_license_facts)
    elif profile_source.path == "/ProfileData":
        fact_builder = florida_override("_profile_data_facts", _profile_data_facts)
    if fact_builder is not None:
        return fact_builder(
            profile_source,
            source_row,
            run_id=run_id,
            record_id=record_id,
            npi=npi,
            artifact=artifact,
        )
    specialized_fact = florida_override("_specialized_fact_for_row", _specialized_fact_for_row)(
        profile_source,
        source_row,
        run_id=run_id,
        record_id=record_id,
        npi=npi,
        artifact=artifact,
    )
    if specialized_fact is not None:
        return [specialized_fact]
    return [
        build_fact_payload(
            profile_source,
            source_row,
            FactBuildContext(run_id=run_id, record_id=record_id, npi=npi, artifact=artifact),
        )
    ]
