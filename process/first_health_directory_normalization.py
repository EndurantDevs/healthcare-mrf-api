# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Memory-bounded streaming multi-network Plan-Net M5 normalization for First Health."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

from process.cofinity_directory_normalization import (
    _GENDER_BY_LABEL,
    _NUCC_BY_SPECIALTY,
    _address_match_key,
    _detail_location_lookup,
    _format_phone,
    _norm_key_text,
    _street_match_key,
    is_individual_provider,
    parse_clinician_name,
)
from process.first_health_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    network_spec_for_slug,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_ACCESSIBILITY_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AccessibilityCS"
_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/practitioner-role"
_V3_ROLE_CODE_CS = "http://terminology.hl7.org/CodeSystem/v3-RoleCode"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:first-health:network-code"
_PROVIDER_NUM_SYSTEM = "urn:first-health:provider-number"
_LOCATION_ID_SYSTEM = "urn:first-health:location-id"
_TIN_SYSTEM = "urn:first-health:tax-id"
_LICENSE_SYSTEM = "urn:first-health:medical-license"
_SPECIALTY_SYSTEM = "urn:first-health:specialty"
_FOCUS_SYSTEM = "urn:first-health:focus"

_STAGE_TABLES = ("_norm_stage_loc", "_norm_stage_org", "_norm_stage_prac", "_norm_stage_role")
_STAGE_FLUSH_SIZE = 4000


def _hashed_id(kind, *keys):
    digest = hashlib.sha256(canonical_json([kind, *keys]).encode("utf-8")).hexdigest()[:24]
    return f"first-health-{kind}-{digest}"


def build_payer_organization():
    """Emit the managing First Health payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec):
    """Emit one canonical Plan-Net Network Organization for a published First Health network."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": network_spec.code_identifier}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": "Organization/" + PAYER_ORG_ID},
        "name": network_spec.display_name,
        "alias": list(network_spec.aliases),
    }


def _specialty_codings(specialties):
    coded_list = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _NUCC_BY_SPECIALTY.get(raw_spec.upper())
        codings = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        coded_list.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return coded_list


def _resolved_practice_name(entry_by_field, detail_by_field, *, is_individual):
    if not is_individual:
        return (
            entry_by_field["practice_name"]
            or detail_by_field.get("practice_name")
            or " ".join(entry_by_field["raw_name"].split())
            or entry_by_field["address_line1"]
            or f"First Health Facility {entry_by_field['provider_id']}"
        )
    return (
        entry_by_field["practice_name"]
        or detail_by_field.get("practice_name")
        or entry_by_field["address_line1"]
        or (
            "Virtual Office - " + entry_by_field["state_code"]
            if entry_by_field["is_virtual"]
            else "First Health Practice"
        )
    )


def _lookup_entry_enrichment(entry_by_field, loc_tables):
    exact_by_key, street_by_key = loc_tables
    if entry_by_field["is_virtual"] and not entry_by_field["address_line1"]:
        return exact_by_key.get(("VIRTUAL",), {})
    state_code = entry_by_field["address_state"] or entry_by_field["state_code"]
    exact_key = _address_match_key(
        entry_by_field["address_line1"],
        entry_by_field["address_line2"],
        entry_by_field["city"],
        state_code,
        entry_by_field["zip_code"],
    )
    if exact_key in exact_by_key:
        return exact_by_key[exact_key]
    street_key = _street_match_key(
        entry_by_field["address_line1"],
        entry_by_field["city"],
        state_code,
        entry_by_field["zip_code"],
    )
    return street_by_key.get(street_key) or {}


def _location_fragment(entry_by_field, enrichment_by_field, practice_name, org_id):
    state_code = (entry_by_field["address_state"] or entry_by_field["state_code"]).upper()
    if entry_by_field["is_virtual"] and not entry_by_field["address_line1"]:
        phone_digits = re.sub(r"\D", "", entry_by_field["phone"] or enrichment_by_field.get("phone", ""))
        loc_key = ("VIRTUAL", _norm_key_text(practice_name), state_code, phone_digits)
        loc_name = f"{practice_name} (Virtual Office)" if practice_name else f"Virtual Office - {state_code}"
    else:
        zip5 = re.sub(r"\D", "", entry_by_field["zip_code"])[:5]
        loc_key = (
            _norm_key_text(practice_name),
            _norm_key_text(entry_by_field["address_line1"]),
            _norm_key_text(entry_by_field["address_line2"]),
            _norm_key_text(entry_by_field["city"]),
            state_code,
            zip5,
        )
        loc_name = practice_name or entry_by_field["address_line1"] or "First Health Office"
    loc_id = _hashed_id("loc", *loc_key)
    loc_by_field = {
        "name": loc_name,
        "address_line1": entry_by_field["address_line1"],
        "address_line2": entry_by_field["address_line2"],
        "city": entry_by_field["city"],
        "state": state_code,
        "zip_code": entry_by_field["zip_code"],
        "county": enrichment_by_field.get("county", ""),
        "phone": entry_by_field["phone"] or enrichment_by_field.get("phone", ""),
        "fax": enrichment_by_field.get("fax", ""),
        "email": enrichment_by_field.get("email", ""),
        "ada_accessible": enrichment_by_field.get("ada_accessible", ""),
        "is_virtual": bool(entry_by_field["is_virtual"]),
        "location_id": entry_by_field["location_id"],
        "practice_org_id": org_id,
    }
    return loc_id, loc_by_field


def _organization_fragment(entry_by_field, detail_by_field, loc_id, practice_name, *, is_individual, network_org_id):
    detail_npi = detail_by_field.get("npi", "")
    valid_npi = detail_npi if is_valid_npi(detail_npi) else ""
    if not is_individual:
        org_type_code = "fac"
        org_id = _hashed_id("org", "fac", valid_npi or entry_by_field["provider_id"])
    else:
        org_type_code = "prvgrp"
        tin = entry_by_field["tin"]
        org_id = (
            _hashed_id("org", "grp", tin, _norm_key_text(practice_name)) if tin else _hashed_id("org", "loc", loc_id)
        )
    specialties = list(entry_by_field["specialties"])
    if not is_individual:
        specialties.extend(detail_by_field.get("specialties") or ())
    org_by_field = {
        "name": practice_name,
        "org_type_code": org_type_code,
        "npi": valid_npi if not is_individual else "",
        "provider_id": entry_by_field["provider_id"] if not is_individual else "",
        "tin": entry_by_field["tin"],
        "location_id": loc_id,
        "network_org_id": network_org_id,
        "specialties": specialties,
        "address_line1": entry_by_field["address_line1"],
        "address_line2": entry_by_field["address_line2"],
        "city": entry_by_field["city"],
        "state": (entry_by_field["address_state"] or entry_by_field["state_code"]).upper(),
        "zip_code": entry_by_field["zip_code"],
        "phone": entry_by_field["phone"],
    }
    return org_id, org_by_field


def _practitioner_fragment(entry_by_field, detail_by_field):
    family, given_list, suffixes, credentials = parse_clinician_name(entry_by_field["raw_name"])
    if not family and not given_list:
        return None, None
    detail_npi = detail_by_field.get("npi", "")
    valid_npi = detail_npi if is_valid_npi(detail_npi) else ""
    prac_id = (
        _hashed_id("prac", "npi", valid_npi) if valid_npi else _hashed_id("prac", "pid", entry_by_field["provider_id"])
    )
    gender_code = _GENDER_BY_LABEL.get((detail_by_field.get("gender") or "").strip().casefold(), "")
    payload = {
        "npi": valid_npi,
        "provider_id": entry_by_field["provider_id"],
        "family": family,
        "given": given_list,
        "suffixes": suffixes,
        "credentials": credentials,
        "gender": gender_code,
        "license": detail_by_field.get("medical_license", ""),
        "board_certifications": list(detail_by_field.get("board_certifications") or ()),
    }
    return prac_id, payload


def _role_fragment(prac_id, org_id, loc_id, entry_by_field, detail_by_field, *, network_org_id):
    role_id = _hashed_id("role", prac_id, org_id, loc_id)
    specialties = list(entry_by_field["specialties"])
    specialties.extend(detail_by_field.get("specialties") or ())
    payload = {
        "practitioner_id": prac_id,
        "org_id": org_id,
        "location_id": loc_id,
        "network_org_id": network_org_id,
        "specialties": specialties,
        "focus_types": list(entry_by_field["focus_types"]),
        "is_pcp": bool(entry_by_field["is_pcp"]),
        "accepting_new_patients": detail_by_field.get("accepting_new_patients"),
    }
    return role_id, payload


def _reset_stage_tables(connection):
    with connection:
        for table_name in _STAGE_TABLES:
            connection.execute(f"DROP TABLE IF EXISTS {table_name}")
            connection.execute(f"CREATE TABLE {table_name} (entity_id TEXT NOT NULL, payload_json TEXT NOT NULL)")


def _drop_stage_tables(connection):
    with connection:
        for table_name in _STAGE_TABLES:
            connection.execute(f"DROP TABLE IF EXISTS {table_name}")


def _flush_stage_buffers(connection, buffers_by_table):
    with connection:
        for table_name, batch in buffers_by_table.items():
            if batch:
                connection.executemany(
                    f"INSERT INTO {table_name}(entity_id, payload_json) VALUES(?, ?)",
                    batch,
                )
                batch.clear()


def _stage_all_fragments(capture):
    counts_by_kind = {"rows_seen": 0, "individual_rows": 0, "facility_rows": 0, "virtual_rows": 0}
    buffers_by_table = {name: [] for name in _STAGE_TABLES}
    pending_count = 0
    for _provider_id, detail_by_field, provider_rows in capture.iter_provider_groups():
        loc_tables = _detail_location_lookup(detail_by_field)
        for entry_by_field in provider_rows:
            counts_by_kind["rows_seen"] += 1
            if entry_by_field["is_virtual"]:
                counts_by_kind["virtual_rows"] += 1
            enrichment_by_field = _lookup_entry_enrichment(entry_by_field, loc_tables)
            is_individual = is_individual_provider(entry_by_field, detail_by_field)
            practice_name = _resolved_practice_name(entry_by_field, detail_by_field, is_individual=is_individual)
            network_org_id = network_spec_for_slug(entry_by_field["network_slug"]).network_org_id
            loc_id_pre, _ = _location_fragment(entry_by_field, enrichment_by_field, practice_name, "")
            org_id, org_by_field = _organization_fragment(
                entry_by_field,
                detail_by_field,
                loc_id_pre,
                practice_name,
                is_individual=is_individual,
                network_org_id=network_org_id,
            )
            loc_id, loc_by_field = _location_fragment(entry_by_field, enrichment_by_field, practice_name, org_id)
            buffers_by_table["_norm_stage_loc"].append((loc_id, canonical_json(loc_by_field)))
            buffers_by_table["_norm_stage_org"].append((org_id, canonical_json(org_by_field)))
            if is_individual:
                counts_by_kind["individual_rows"] += 1
                prac_id, prac_by_field = _practitioner_fragment(entry_by_field, detail_by_field)
                if prac_id is not None:
                    buffers_by_table["_norm_stage_prac"].append((prac_id, canonical_json(prac_by_field)))
                    role_id, role_by_field = _role_fragment(
                        prac_id, org_id, loc_id, entry_by_field, detail_by_field, network_org_id=network_org_id
                    )
                    buffers_by_table["_norm_stage_role"].append((role_id, canonical_json(role_by_field)))
            else:
                counts_by_kind["facility_rows"] += 1
            pending_count += 1
            if pending_count >= _STAGE_FLUSH_SIZE:
                _flush_stage_buffers(capture.connection, buffers_by_table)
                pending_count = 0
    _flush_stage_buffers(capture.connection, buffers_by_table)
    return counts_by_kind


def _iter_grouped_stage(connection, table_name):
    cursor = connection.execute(f"SELECT entity_id, payload_json FROM {table_name} ORDER BY entity_id")
    current_id = None
    group_payloads = []
    for entity_id, payload_json in cursor:
        if current_id is not None and entity_id != current_id:
            yield current_id, group_payloads
            group_payloads = []
        current_id = entity_id
        group_payloads.append(json.loads(payload_json))
    if current_id is not None:
        yield current_id, group_payloads


def _build_address(fields_by_name):
    lines = [line for line in (fields_by_name["address_line1"], fields_by_name["address_line2"]) if line]
    if not (lines or fields_by_name["city"] or fields_by_name["state"] or fields_by_name["zip_code"]):
        return None
    address_by_field = {"country": "US"}
    if lines:
        address_by_field["line"] = lines
    if fields_by_name["city"]:
        address_by_field["city"] = fields_by_name["city"]
    if fields_by_name["state"]:
        address_by_field["state"] = fields_by_name["state"]
    if fields_by_name["zip_code"]:
        address_by_field["postalCode"] = fields_by_name["zip_code"]
    if fields_by_name.get("county"):
        address_by_field["district"] = fields_by_name["county"]
    return address_by_field


def _merge_location_group(loc_id, fragments):
    merged_by_field = {
        "id": loc_id,
        "name": "",
        "address_line1": "",
        "address_line2": "",
        "city": "",
        "state": "",
        "zip_code": "",
        "county": "",
        "phone": "",
        "fax": "",
        "email": "",
        "ada_accessible": "",
        "is_virtual": False,
        "location_ids": set(),
        "practice_org_id": "",
    }
    for frag in fragments:
        for field_name in (
            "name",
            "address_line1",
            "address_line2",
            "city",
            "state",
            "zip_code",
            "county",
            "phone",
            "fax",
            "email",
            "ada_accessible",
            "practice_org_id",
        ):
            if not merged_by_field[field_name] and frag[field_name]:
                merged_by_field[field_name] = frag[field_name]
        if frag["is_virtual"]:
            merged_by_field["is_virtual"] = True
        if frag["location_id"]:
            merged_by_field["location_ids"].add(frag["location_id"])
    return _build_location_resource(merged_by_field)


def _build_location_resource(state_by_field):
    telecoms = []
    phone = _format_phone(state_by_field["phone"])
    if phone:
        telecoms.append({"system": "phone", "value": phone})
    fax = _format_phone(state_by_field["fax"])
    if fax:
        telecoms.append({"system": "fax", "value": fax})
    if state_by_field["email"]:
        telecoms.append({"system": "email", "value": state_by_field["email"]})
    resource_by_field = {
        "resourceType": "Location",
        "id": state_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": state_by_field["name"],
    }
    if state_by_field["location_ids"]:
        resource_by_field["identifier"] = [
            {"system": _LOCATION_ID_SYSTEM, "value": loc_val} for loc_val in sorted(state_by_field["location_ids"])
        ]
    if state_by_field["is_virtual"]:
        resource_by_field["type"] = [{"coding": [{"system": _V3_ROLE_CODE_CS, "code": "VI", "display": "Virtual"}]}]
    address_by_field = _build_address(state_by_field)
    if address_by_field:
        resource_by_field["address"] = address_by_field
    if telecoms:
        resource_by_field["telecom"] = telecoms
    if state_by_field["ada_accessible"].casefold() == "yes":
        resource_by_field["extension"] = [
            {
                "url": _PLAN_NET + "accessibility",
                "valueCodeableConcept": {
                    "coding": [{"system": _ACCESSIBILITY_CS, "code": "handiaccess", "display": "Handicap Accessible"}]
                },
            }
        ]
    if state_by_field["practice_org_id"]:
        resource_by_field["managingOrganization"] = {"reference": "Organization/" + state_by_field["practice_org_id"]}
    return resource_by_field


def _merge_org_group(org_id, fragments):
    merged_by_field = {
        "id": org_id,
        "name": "",
        "org_type_code": fragments[0]["org_type_code"],
        "npi": "",
        "provider_ids": set(),
        "tins": set(),
        "location_ids": set(),
        "network_org_ids": set(),
        "specialties": set(),
        "address_line1": "",
        "address_line2": "",
        "city": "",
        "state": "",
        "zip_code": "",
        "phone": "",
    }
    for frag in fragments:
        for field_name in ("name", "npi", "address_line1", "address_line2", "city", "state", "zip_code", "phone"):
            if not merged_by_field[field_name] and frag[field_name]:
                merged_by_field[field_name] = frag[field_name]
        if frag["provider_id"]:
            merged_by_field["provider_ids"].add(frag["provider_id"])
        if frag["tin"]:
            merged_by_field["tins"].add(frag["tin"])
        if frag["location_id"]:
            merged_by_field["location_ids"].add(frag["location_id"])
        merged_by_field["network_org_ids"].add(frag["network_org_id"])
        merged_by_field["specialties"].update(frag["specialties"])
    return merged_by_field


def _build_org_resource(state_by_field):
    identifiers = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_NUM_SYSTEM, "value": prov_id})
    for tin_val in sorted(state_by_field["tins"]):
        identifiers.append({"system": _TIN_SYSTEM, "value": tin_val})
    resource_by_field = {
        "resourceType": "Organization",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": state_by_field["org_type_code"]}]}],
        "name": state_by_field["name"],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    address_by_field = _build_address(state_by_field)
    if address_by_field:
        resource_by_field["address"] = [address_by_field]
    phone = _format_phone(state_by_field["phone"])
    if phone:
        resource_by_field["telecom"] = [{"system": "phone", "value": phone}]
    return resource_by_field


def _build_organization_affiliation(org_state):
    aff_id = _hashed_id("aff", org_state["id"])
    resource_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": "Organization/" + org_state["id"]},
        "organization": {"reference": "Organization/" + PAYER_ORG_ID},
        "network": [{"reference": "Organization/" + net_id} for net_id in sorted(org_state["network_org_ids"])],
        "location": [{"reference": "Location/" + loc_id} for loc_id in sorted(org_state["location_ids"])],
    }
    specialties = _specialty_codings(org_state["specialties"])
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _merge_practitioner_group(prac_id, fragments):
    merged_by_field = {
        "id": prac_id,
        "npi": "",
        "provider_ids": set(),
        "family": "",
        "given": [],
        "suffixes": set(),
        "credentials": set(),
        "gender": "",
        "licenses": set(),
        "board_certifications": set(),
    }
    for frag in fragments:
        if not merged_by_field["npi"] and frag["npi"]:
            merged_by_field["npi"] = frag["npi"]
        if not merged_by_field["family"] and frag["family"]:
            merged_by_field["family"] = frag["family"]
        if len(frag["given"]) > len(merged_by_field["given"]):
            merged_by_field["given"] = frag["given"]
        if not merged_by_field["gender"] and frag["gender"]:
            merged_by_field["gender"] = frag["gender"]
        if frag["provider_id"]:
            merged_by_field["provider_ids"].add(frag["provider_id"])
        if frag["license"]:
            merged_by_field["licenses"].add(frag["license"])
        merged_by_field["suffixes"].update(frag["suffixes"])
        merged_by_field["credentials"].update(frag["credentials"])
        merged_by_field["board_certifications"].update(frag["board_certifications"])
    return merged_by_field


def _build_practitioner_resource(state_by_field):
    identifiers = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_NUM_SYSTEM, "value": prov_id})
    for lic in sorted(state_by_field["licenses"]):
        identifiers.append({"system": _LICENSE_SYSTEM, "value": lic})
    name_by_field = {}
    if state_by_field["family"]:
        name_by_field["family"] = state_by_field["family"]
    if state_by_field["given"]:
        name_by_field["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    resource_by_field = {
        "resourceType": "Practitioner",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "name": [name_by_field],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if state_by_field["gender"]:
        resource_by_field["gender"] = state_by_field["gender"]
    qualifications = [{"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])]
    qualifications.extend({"code": {"text": cert}} for cert in sorted(state_by_field["board_certifications"]))
    if qualifications:
        resource_by_field["qualification"] = qualifications
    return resource_by_field


def _merge_role_group(role_id, fragments):
    first = fragments[0]
    merged_by_field = {
        "id": role_id,
        "practitioner_id": first["practitioner_id"],
        "org_id": first["org_id"],
        "location_id": first["location_id"],
        "network_org_ids": set(),
        "specialties": set(),
        "focus_types": set(),
        "is_pcp": False,
        "accepting_new_patients": None,
    }
    for frag in fragments:
        merged_by_field["network_org_ids"].add(frag["network_org_id"])
        merged_by_field["specialties"].update(frag["specialties"])
        merged_by_field["focus_types"].update(frag["focus_types"])
        if frag["is_pcp"]:
            merged_by_field["is_pcp"] = True
        if merged_by_field["accepting_new_patients"] is None and frag["accepting_new_patients"] is not None:
            merged_by_field["accepting_new_patients"] = frag["accepting_new_patients"]
    return _build_practitioner_role(merged_by_field)


def _build_practitioner_role(role_state):
    sorted_networks = sorted(role_state["network_org_ids"])
    extensions: list[dict[str, Any]] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": "Organization/" + net_id}}
        for net_id in sorted_networks
    ]
    if role_state["accepting_new_patients"] is not None:
        accept_code = "newpt" if role_state["accepting_new_patients"] else "nopt"
        for net_id in sorted_networks:
            extensions.append(
                {
                    "url": _PLAN_NET + "newpatients",
                    "extension": [
                        {
                            "url": "acceptingPatients",
                            "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": accept_code}]},
                        },
                        {"url": "fromNetwork", "valueReference": {"reference": "Organization/" + net_id}},
                    ],
                }
            )
    resource_by_field = {
        "resourceType": "PractitionerRole",
        "id": role_state["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": "Practitioner/" + role_state["practitioner_id"]},
        "organization": {"reference": "Organization/" + role_state["org_id"]},
        "location": [{"reference": "Location/" + role_state["location_id"]}],
        "extension": extensions,
    }
    if role_state["is_pcp"]:
        resource_by_field["code"] = [
            {"coding": [{"system": _ROLE_CODE_CS, "code": "doctor", "display": "Primary Care Provider"}]}
        ]
    specialties = _specialty_codings(role_state["specialties"])
    for focus in sorted(role_state["focus_types"]):
        specialties.append({"coding": [{"system": _FOCUS_SYSTEM, "code": focus, "display": focus}], "text": focus})
    if specialties:
        resource_by_field["specialty"] = specialties
    return resource_by_field


def _iter_streamed_resources(connection, npi_counts_by_kind):
    for loc_id, fragments in _iter_grouped_stage(connection, "_norm_stage_loc"):
        yield _merge_location_group(loc_id, fragments)
    static_orgs_by_id = {PAYER_ORG_ID: build_payer_organization()}
    for spec in NETWORK_SPECS:
        static_orgs_by_id[spec.network_org_id] = build_network_organization(spec)
    for static_id in sorted(static_orgs_by_id):
        yield static_orgs_by_id[static_id]
    for org_id, fragments in _iter_grouped_stage(connection, "_norm_stage_org"):
        org_state = _merge_org_group(org_id, fragments)
        if org_state["org_type_code"] == "fac" and org_state["npi"]:
            npi_counts_by_kind["facilities_with_npi"] += 1
        yield _build_org_resource(org_state)
    for org_id, fragments in _iter_grouped_stage(connection, "_norm_stage_org"):
        org_state = _merge_org_group(org_id, fragments)
        yield _build_organization_affiliation(org_state)
    for prac_id, fragments in _iter_grouped_stage(connection, "_norm_stage_prac"):
        prac_state = _merge_practitioner_group(prac_id, fragments)
        if prac_state["npi"]:
            npi_counts_by_kind["practitioners_with_npi"] += 1
        else:
            npi_counts_by_kind["practitioners_without_npi"] += 1
        yield _build_practitioner_resource(prac_state)
    for role_id, fragments in _iter_grouped_stage(connection, "_norm_stage_role"):
        yield _merge_role_group(role_id, fragments)


def normalize_and_stage(capture):
    """Normalize captured First Health multi-network rows into compressed M5 SQLite blocks with bounded RAM."""
    _reset_stage_tables(capture.connection)
    try:
        counts_by_kind = _stage_all_fragments(capture)
        npi_counts_by_kind = {"practitioners_with_npi": 0, "practitioners_without_npi": 0, "facilities_with_npi": 0}
        telemetry_by_key = {}

        def _telemetry(counts_by_family):
            telemetry_by_field = {
                "networks_emitted": [spec.network_org_id for spec in NETWORK_SPECS],
                "rows_seen": counts_by_kind["rows_seen"],
                "individual_rows": counts_by_kind["individual_rows"],
                "facility_rows": counts_by_kind["facility_rows"],
                "virtual_rows": counts_by_kind["virtual_rows"],
                "practitioners_with_npi": npi_counts_by_kind["practitioners_with_npi"],
                "practitioners_without_npi": npi_counts_by_kind["practitioners_without_npi"],
                "facilities_with_npi": npi_counts_by_kind["facilities_with_npi"],
                "resource_counts": counts_by_family,
            }
            telemetry_by_key.update(telemetry_by_field)
            return telemetry_by_field

        capture.store_resource_blocks(
            _iter_streamed_resources(capture.connection, npi_counts_by_kind),
            telemetry_builder=_telemetry,
        )
        return telemetry_by_key
    finally:
        _drop_stage_tables(capture.connection)
        capture.checkpoint_wal()
