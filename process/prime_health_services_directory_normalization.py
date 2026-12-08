# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded-RAM SQLite-staged Plan-Net M5 normalization for Prime Health Services."""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.cofinity_directory_normalization import (
    _NUCC_BY_SPECIALTY as _BASE_NUCC_BY_SPECIALTY,
)
from process.cofinity_directory_normalization import (
    _norm_key_text,
    parse_clinician_name,
)
from process.prime_health_services_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    PAYER_ORG_NAME,
    RESOURCE_TYPES,
    PrimeHealthNetworkSpec,
    network_spec_for_slug,
    require,
)
from process.prime_health_services_directory_store import PrimeHealthCaptureDB, sqlite_transaction
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_CODE_SYSTEM = "urn:prime-health-services:network-code"
_LOCATION_ID_SYSTEM = "urn:prime-health-services:location-id"
_TIN_SYSTEM = "urn:prime-health-services:tax-id"
_SPECIALTY_SYSTEM = "urn:prime-health-services:specialty"

_STAGE_TABLES = ("_phs_stage_loc", "_phs_stage_org", "_phs_stage_aff", "_phs_stage_prac", "_phs_stage_role")
_STAGE_FLUSH_SIZE = 4000

_EXTRA_NUCC_BY_SPECIALTY = {
    "CHIROPRACTOR": ("111N00000X", "Chiropractor"),
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "NURSE PRACTITIONER": ("363L00000X", "Nurse Practitioner"),
    "PHYSICIAN ASSISTANT": ("363A00000X", "Physician Assistant"),
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "PODIATRIST": ("213E00000X", "Podiatrist"),
    "PHYSICAL THERAPIST": ("225100000X", "Physical Therapist"),
    "OCCUPATIONAL THERAPY": ("225X00000X", "Occupational Therapist"),
    "OCCUPATIONAL THERAPIST": ("225X00000X", "Occupational Therapist"),
    "SPEECH AND HEARING PROVIDERS": ("235Z00000X", "Speech-Language Pathologist"),
    "AMBULATORY SURGERY CENTER": ("261QA1903X", "Ambulatory Surgical Clinic/Center"),
    "URGENT CARE": ("261QU0200X", "Urgent Care Clinic/Center"),
    "PHARMACY": ("333600000X", "Pharmacy"),
    "HOSPITAL": ("282N00000X", "General Acute Care Hospital"),
    "GENERAL PRACTICE": ("208D00000X", "General Practice"),
    "OBSTETRICS/GYNECOLOGY": ("207V00000X", "Obstetrics & Gynecology"),
    "ORTHOPEDICS": ("207X00000X", "Orthopaedic Surgery"),
    "ENT": ("207Y00000X", "Otolaryngology"),
    "ONCOLOGY": ("207RX0202X", "Medical Oncology"),
    "INFECTIOUS DISEASE": ("207RI0200X", "Infectious Disease"),
    "ALLERGY & IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "ALLERGY AND IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "PLASTIC SURGERY": ("208200000X", "Plastic Surgery"),
    "NEUROSURGERY": ("207T00000X", "Neurological Surgery"),
    "PAIN MANAGEMENT": ("208VP0000X", "Pain Medicine"),
}
_NUCC_BY_SPECIALTY = {**_BASE_NUCC_BY_SPECIALTY, **_EXTRA_NUCC_BY_SPECIALTY}


@dataclass(frozen=True)
class PrimeHealthNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    providers_seen: int
    physician_rows: int
    facility_rows: int
    practitioners_with_npi: int
    practitioners_without_npi: int
    facilities_with_npi: int
    networks_emitted: tuple[str, ...]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json([kind, *keys]).encode("utf-8")).hexdigest()[:32]
    return f"phs-{kind}-{digest}"


def build_payer_organization() -> dict[str, Any]:
    """Emit the managing Prime Health Services payer Organization."""
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
        "name": PAYER_ORG_NAME,
    }


def build_network_organization(network_spec: PrimeHealthNetworkSpec) -> dict[str, Any]:
    """Emit one canonical Plan-Net Network Organization linked via partOf to the payer."""
    return {
        "resourceType": "Organization",
        "id": network_spec.network_org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_CODE_SYSTEM, "value": network_spec.slug}],
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "name": network_spec.display_name,
    }


def _valid_npis(raw_npis: tuple[str, ...] | list[str]) -> list[str]:
    return sorted({npi for npi in raw_npis if is_valid_npi(npi)})


def _specialty_labels(provider_by_field: dict[str, Any]) -> list[str]:
    stored_specialties = provider_by_field.get("specialties") or ()
    if stored_specialties:
        return [spec.strip() for spec in stored_specialties if spec and spec.strip()]
    labels: list[str] = []
    specialization = (provider_by_field.get("specialization") or "").strip()
    type_classification = (provider_by_field.get("type_classification") or "").strip()
    if specialization:
        labels.append(specialization)
    elif type_classification:
        labels.append(type_classification)
    return labels


def _specialty_codings(specialties: set[str]) -> list[dict[str, Any]]:
    coded_list: list[dict[str, Any]] = []
    for raw_spec in sorted(specialties):
        if not raw_spec:
            continue
        nucc = _NUCC_BY_SPECIALTY.get(raw_spec.upper())
        codings: list[dict[str, str]] = []
        if nucc is not None:
            codings.append({"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]})
        codings.append({"system": _SPECIALTY_SYSTEM, "code": raw_spec, "display": raw_spec})
        coded_list.append({"coding": codings, "text": nucc[1] if nucc is not None else raw_spec})
    return coded_list


def _is_individual_clinician(provider_by_field: dict[str, Any]) -> bool:
    return (provider_by_field.get("provider_type") or "").strip().casefold() == "physician"


def _resolved_org_name(provider_by_field: dict[str, Any], *, is_individual: bool) -> str:
    groups = provider_by_field.get("groups") or ()
    first_group = groups[0] if groups else ""
    if not is_individual:
        return (
            provider_by_field.get("facility_name")
            or first_group
            or provider_by_field.get("address1")
            or f"Prime Health Facility {provider_by_field['location_id']}"
        )
    return first_group or provider_by_field.get("address1") or "Prime Health Practice"


def _location_fragment(
    provider_by_field: dict[str, Any],
    org_name: str,
    org_id: str,
) -> tuple[str, dict[str, Any]]:
    zip5 = re.sub(r"\D", "", provider_by_field.get("postal_code") or "")[:5]
    state = (provider_by_field.get("state") or "").upper()
    loc_key = (
        _norm_key_text(org_name),
        _norm_key_text(provider_by_field.get("address1") or ""),
        _norm_key_text(provider_by_field.get("address2") or ""),
        _norm_key_text(provider_by_field.get("city") or ""),
        state,
        zip5,
    )
    loc_id = _hashed_id("loc", *loc_key)
    loc_by_field = {
        "name": org_name
        or provider_by_field.get("address1")
        or f"Prime Health Location {provider_by_field['location_id']}",
        "address1": provider_by_field.get("address1") or "",
        "address2": provider_by_field.get("address2") or "",
        "city": provider_by_field.get("city") or "",
        "state": state,
        "postal_code": provider_by_field.get("postal_code") or "",
        "county": provider_by_field.get("county") or "",
        "phone": provider_by_field.get("phone") or "",
        "fax": provider_by_field.get("fax") or "",
        "latitude": provider_by_field.get("latitude"),
        "longitude": provider_by_field.get("longitude"),
        "location_id": str(provider_by_field["location_id"]),
        "managing_org_id": org_id,
    }
    return loc_id, loc_by_field


def _organization_fragment(
    provider_by_field: dict[str, Any],
    loc_id: str,
    org_name: str,
    *,
    is_individual: bool,
) -> tuple[str, dict[str, Any]]:
    tins = list(provider_by_field.get("tax_ids") or ())
    valid_org_npis = _valid_npis(provider_by_field.get("npis") or ()) if not is_individual else []
    if not is_individual:
        org_type_code = "fac"
        if valid_org_npis:
            org_id = _hashed_id("org", "fac", valid_org_npis[0], _norm_key_text(org_name))
        elif tins:
            org_id = _hashed_id("org", "fac", tins[0], _norm_key_text(org_name))
        else:
            org_id = _hashed_id("org", "fac", "loc", loc_id)
    else:
        org_type_code = "prvgrp"
        org_id = (
            _hashed_id("org", "grp", tins[0], _norm_key_text(org_name))
            if tins
            else _hashed_id("org", "grp", "loc", loc_id)
        )
    org_by_field = {
        "name": org_name,
        "org_type_code": org_type_code,
        "npis": valid_org_npis,
        "tins": tins,
        "source_location_id": str(provider_by_field["location_id"]) if not is_individual else "",
        "address1": provider_by_field.get("address1") or "",
        "address2": provider_by_field.get("address2") or "",
        "city": provider_by_field.get("city") or "",
        "state": (provider_by_field.get("state") or "").upper(),
        "postal_code": provider_by_field.get("postal_code") or "",
        "county": provider_by_field.get("county") or "",
        "phone": provider_by_field.get("phone") or "",
        "fax": provider_by_field.get("fax") or "",
    }
    return org_id, org_by_field


def _affiliation_fragment(
    org_id: str,
    loc_id: str,
    provider_by_field: dict[str, Any],
    network_org_ids: list[str],
    *,
    is_individual: bool,
) -> tuple[str, dict[str, Any]]:
    aff_id = _hashed_id("aff", org_id, loc_id)
    aff_by_field = {
        "org_id": org_id,
        "location_id": loc_id,
        "network_org_ids": network_org_ids,
        "specialties": _specialty_labels(provider_by_field) if not is_individual else [],
    }
    return aff_id, aff_by_field


def _practitioner_fragment(provider_by_field: dict[str, Any]) -> tuple[str | None, dict[str, Any] | None]:
    family, given_list, suffixes, credentials = parse_clinician_name(provider_by_field.get("facility_name") or "")
    if not family and not given_list:
        return None, None
    valid_npi_list = _valid_npis(provider_by_field.get("npis") or ())
    if valid_npi_list:
        prac_id = f"phs-npi-{valid_npi_list[0]}"
    else:
        prac_id = _hashed_id(
            "prac",
            _norm_key_text(family),
            _norm_key_text(" ".join(given_list)),
            (provider_by_field.get("state") or "").upper(),
            str(provider_by_field["location_id"]),
        )
    prac_by_field = {
        "npis": valid_npi_list,
        "location_id": str(provider_by_field["location_id"]),
        "family": family,
        "given": given_list,
        "suffixes": suffixes,
        "credentials": credentials,
    }
    return prac_id, prac_by_field


def _role_fragment(
    prac_id: str,
    org_id: str,
    loc_id: str,
    provider_by_field: dict[str, Any],
    network_org_ids: list[str],
) -> tuple[str, dict[str, Any]]:
    role_id = _hashed_id("role", prac_id, org_id, loc_id)
    role_by_field = {
        "practitioner_id": prac_id,
        "org_id": org_id,
        "location_id": loc_id,
        "network_org_ids": network_org_ids,
        "specialties": _specialty_labels(provider_by_field),
        "phone": provider_by_field.get("phone") or "",
        "fax": provider_by_field.get("fax") or "",
    }
    return role_id, role_by_field


def _reset_stage_tables(connection: sqlite3.Connection) -> None:
    with sqlite_transaction(connection):
        for table_name in _STAGE_TABLES:
            connection.execute(f"DROP TABLE IF EXISTS {table_name}")
            connection.execute(f"CREATE TABLE {table_name} (entity_id TEXT NOT NULL, fragment_json TEXT NOT NULL)")


def _drop_stage_tables(connection: sqlite3.Connection) -> None:
    with sqlite_transaction(connection):
        for table_name in _STAGE_TABLES:
            connection.execute(f"DROP TABLE IF EXISTS {table_name}")


def _flush_stage_buffers(
    connection: sqlite3.Connection,
    buffers_by_table: dict[str, list[tuple[str, str]]],
) -> None:
    with sqlite_transaction(connection):
        for table_name, batch in buffers_by_table.items():
            if batch:
                connection.executemany(
                    f"INSERT INTO {table_name}(entity_id, fragment_json) VALUES(?, ?)",
                    batch,
                )
                batch.clear()


def _stage_all_fragments(capture_db: PrimeHealthCaptureDB) -> dict[str, int]:
    counts_by_kind = {"providers_seen": 0, "physician_rows": 0, "facility_rows": 0}
    buffers_by_table: dict[str, list[tuple[str, str]]] = {name: [] for name in _STAGE_TABLES}
    pending_count = 0

    for provider_by_field, network_slugs in capture_db.iter_provider_records():
        counts_by_kind["providers_seen"] += 1
        network_org_ids = sorted({network_spec_for_slug(slug).network_org_id for slug in network_slugs})
        is_individual = _is_individual_clinician(provider_by_field)
        org_name = _resolved_org_name(provider_by_field, is_individual=is_individual)
        loc_id_pre, _ = _location_fragment(provider_by_field, org_name, "")
        org_id, org_by_field = _organization_fragment(
            provider_by_field,
            loc_id_pre,
            org_name,
            is_individual=is_individual,
        )
        loc_id, loc_by_field = _location_fragment(provider_by_field, org_name, org_id)
        aff_id, aff_by_field = _affiliation_fragment(
            org_id,
            loc_id,
            provider_by_field,
            network_org_ids,
            is_individual=is_individual,
        )
        buffers_by_table["_phs_stage_loc"].append((loc_id, canonical_json(loc_by_field)))
        buffers_by_table["_phs_stage_org"].append((org_id, canonical_json(org_by_field)))
        buffers_by_table["_phs_stage_aff"].append((aff_id, canonical_json(aff_by_field)))

        if is_individual:
            counts_by_kind["physician_rows"] += 1
            prac_id, prac_by_field = _practitioner_fragment(provider_by_field)
            if prac_id is not None and prac_by_field is not None:
                buffers_by_table["_phs_stage_prac"].append((prac_id, canonical_json(prac_by_field)))
                role_id, role_by_field = _role_fragment(prac_id, org_id, loc_id, provider_by_field, network_org_ids)
                buffers_by_table["_phs_stage_role"].append((role_id, canonical_json(role_by_field)))
        else:
            counts_by_kind["facility_rows"] += 1

        pending_count += 1
        if pending_count >= _STAGE_FLUSH_SIZE:
            _flush_stage_buffers(capture_db.connection, buffers_by_table)
            pending_count = 0

    _flush_stage_buffers(capture_db.connection, buffers_by_table)
    return counts_by_kind


def _iter_grouped_stage(connection: sqlite3.Connection, table_name: str) -> Iterator[tuple[str, list[dict[str, Any]]]]:
    cursor = connection.execute(f"SELECT entity_id, fragment_json FROM {table_name} ORDER BY entity_id ASC")
    current_id: str | None = None
    group_fragments: list[dict[str, Any]] = []
    for entity_id, fragment_json in cursor:
        if current_id is not None and entity_id != current_id:
            yield current_id, group_fragments
            group_fragments = []
        current_id = entity_id
        group_fragments.append(json.loads(fragment_json))
    if current_id is not None:
        yield current_id, group_fragments


def _build_address(fields_by_name: dict[str, Any]) -> dict[str, Any] | None:
    line_1 = fields_by_name.get("address1") or ""
    line_2 = fields_by_name.get("address2") or ""
    lines = [line_1] if line_1 else []
    if line_2 and line_2 != line_1:
        lines.append(line_2)
    city = fields_by_name.get("city") or ""
    state = fields_by_name.get("state") or ""
    postal_code = fields_by_name.get("postal_code") or ""
    if not (lines or city or state or postal_code):
        return None
    address_by_field: dict[str, Any] = {"country": "US"}
    if lines:
        address_by_field["line"] = lines
    if city:
        address_by_field["city"] = city
    if state:
        address_by_field["state"] = state
    if postal_code:
        address_by_field["postalCode"] = postal_code
    if county := fields_by_name.get("county"):
        address_by_field["district"] = county
    return address_by_field


def _build_telecom(phone: str, fax: str) -> list[dict[str, str]]:
    telecoms: list[dict[str, str]] = []
    if phone:
        telecoms.append({"system": "phone", "value": phone})
    if fax:
        telecoms.append({"system": "fax", "value": fax})
    return telecoms


def _is_valid_position(latitude: Any, longitude: Any) -> bool:
    if type(latitude) not in (int, float) or type(longitude) not in (int, float):
        return False
    lat_val = float(latitude)
    lon_val = float(longitude)
    if not (math.isfinite(lat_val) and math.isfinite(lon_val)):
        return False
    if lat_val == 0.0 and lon_val == 0.0:
        return False
    return -90.0 <= lat_val <= 90.0 and -180.0 <= lon_val <= 180.0


def _build_location_resource(merged_by_field: dict[str, Any]) -> dict[str, Any]:
    resource_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": merged_by_field["id"],
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": merged_by_field["name"],
    }
    if merged_by_field["location_ids"]:
        resource_by_field["identifier"] = [
            {"system": _LOCATION_ID_SYSTEM, "value": loc_val} for loc_val in sorted(merged_by_field["location_ids"])
        ]
    if address_by_field := _build_address(merged_by_field):
        resource_by_field["address"] = address_by_field
    if telecoms := _build_telecom(merged_by_field["phone"], merged_by_field["fax"]):
        resource_by_field["telecom"] = telecoms
    if _is_valid_position(merged_by_field["latitude"], merged_by_field["longitude"]):
        resource_by_field["position"] = {
            "longitude": merged_by_field["longitude"],
            "latitude": merged_by_field["latitude"],
        }
    if merged_by_field["managing_org_id"]:
        resource_by_field["managingOrganization"] = {"reference": f"Organization/{merged_by_field['managing_org_id']}"}
    return resource_by_field


def _merge_location_group(loc_id: str, fragments: list[dict[str, Any]]) -> dict[str, Any]:
    merged_by_field: dict[str, Any] = {
        "id": loc_id,
        "name": "",
        "address1": "",
        "address2": "",
        "city": "",
        "state": "",
        "postal_code": "",
        "county": "",
        "phone": "",
        "fax": "",
        "latitude": None,
        "longitude": None,
        "location_ids": set(),
        "managing_org_id": "",
    }
    for frag in fragments:
        for field_name in (
            "name",
            "address1",
            "address2",
            "city",
            "state",
            "postal_code",
            "county",
            "phone",
            "fax",
            "managing_org_id",
        ):
            if not merged_by_field[field_name] and frag[field_name]:
                merged_by_field[field_name] = frag[field_name]
        if merged_by_field["latitude"] is None and _is_valid_position(frag["latitude"], frag["longitude"]):
            merged_by_field["latitude"] = float(frag["latitude"])
            merged_by_field["longitude"] = float(frag["longitude"])
        if frag["location_id"]:
            merged_by_field["location_ids"].add(frag["location_id"])
    return _build_location_resource(merged_by_field)


def _merge_org_group(org_id: str, fragments: list[dict[str, Any]]) -> dict[str, Any]:
    merged_by_field: dict[str, Any] = {
        "id": org_id,
        "name": "",
        "org_type_code": fragments[0]["org_type_code"],
        "npis": set(),
        "tins": set(),
        "source_location_ids": set(),
        "address1": "",
        "address2": "",
        "city": "",
        "state": "",
        "postal_code": "",
        "county": "",
        "phone": "",
        "fax": "",
    }
    for frag in fragments:
        for field_name in ("name", "address1", "address2", "city", "state", "postal_code", "county", "phone", "fax"):
            if not merged_by_field[field_name] and frag[field_name]:
                merged_by_field[field_name] = frag[field_name]
        merged_by_field["npis"].update(frag["npis"])
        merged_by_field["tins"].update(frag["tins"])
        if frag["source_location_id"]:
            merged_by_field["source_location_ids"].add(frag["source_location_id"])
    return merged_by_field


def _build_org_resource(state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    for npi in sorted(state_by_field["npis"]):
        identifiers.append({"system": _NPI_SYSTEM, "value": npi})
    for tin in sorted(state_by_field["tins"]):
        identifiers.append({"system": _TIN_SYSTEM, "value": tin})
    for loc_num in sorted(state_by_field["source_location_ids"]):
        identifiers.append({"system": _LOCATION_ID_SYSTEM, "value": loc_num})
    resource_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": state_by_field["org_type_code"]}]}],
        "name": state_by_field["name"],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if address_by_field := _build_address(state_by_field):
        resource_by_field["address"] = [address_by_field]
    if telecoms := _build_telecom(state_by_field["phone"], state_by_field["fax"]):
        resource_by_field["telecom"] = telecoms
    return resource_by_field


def _merge_affiliation_group(aff_id: str, fragments: list[dict[str, Any]]) -> dict[str, Any]:
    first = fragments[0]
    network_org_ids: set[str] = set()
    specialties: set[str] = set()
    for frag in fragments:
        network_org_ids.update(frag["network_org_ids"])
        specialties.update(frag["specialties"])
    resource_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "participatingOrganization": {"reference": f"Organization/{first['org_id']}"},
        "organization": {"reference": f"Organization/{PAYER_ORG_ID}"},
        "network": [{"reference": f"Organization/{net_id}"} for net_id in sorted(network_org_ids)],
        "location": [{"reference": f"Location/{first['location_id']}"}],
    }
    if coded_specialties := _specialty_codings(specialties):
        resource_by_field["specialty"] = coded_specialties
    return resource_by_field


def _merge_practitioner_group(prac_id: str, fragments: list[dict[str, Any]]) -> dict[str, Any]:
    merged_by_field: dict[str, Any] = {
        "id": prac_id,
        "npis": set(),
        "location_ids": set(),
        "family": "",
        "given": [],
        "suffixes": set(),
        "credentials": set(),
    }
    for frag in fragments:
        merged_by_field["npis"].update(frag["npis"])
        if frag["location_id"]:
            merged_by_field["location_ids"].add(frag["location_id"])
        if not merged_by_field["family"] and frag["family"]:
            merged_by_field["family"] = frag["family"]
        if len(frag["given"]) > len(merged_by_field["given"]):
            merged_by_field["given"] = frag["given"]
        merged_by_field["suffixes"].update(frag["suffixes"])
        merged_by_field["credentials"].update(frag["credentials"])
    return merged_by_field


def _build_practitioner_resource(state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    for npi in sorted(state_by_field["npis"]):
        identifiers.append({"system": _NPI_SYSTEM, "value": npi})
    for loc_num in sorted(state_by_field["location_ids"]):
        identifiers.append({"system": _LOCATION_ID_SYSTEM, "value": loc_num})
    name_by_field: dict[str, Any] = {}
    if state_by_field["family"]:
        name_by_field["family"] = state_by_field["family"]
    if state_by_field["given"]:
        name_by_field["given"] = state_by_field["given"]
    if state_by_field["suffixes"]:
        name_by_field["suffix"] = sorted(state_by_field["suffixes"])
    resource_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": state_by_field["id"],
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "name": [name_by_field],
    }
    if identifiers:
        resource_by_field["identifier"] = identifiers
    if state_by_field["credentials"]:
        resource_by_field["qualification"] = [
            {"code": {"text": cred}} for cred in sorted(state_by_field["credentials"])
        ]
    return resource_by_field


def _merge_role_group(role_id: str, fragments: list[dict[str, Any]]) -> dict[str, Any]:
    first = fragments[0]
    merged_by_field: dict[str, Any] = {
        "id": role_id,
        "practitioner_id": first["practitioner_id"],
        "org_id": first["org_id"],
        "location_id": first["location_id"],
        "network_org_ids": set(),
        "specialties": set(),
        "phone": "",
        "fax": "",
    }
    for frag in fragments:
        merged_by_field["network_org_ids"].update(frag["network_org_ids"])
        merged_by_field["specialties"].update(frag["specialties"])
        if not merged_by_field["phone"] and frag["phone"]:
            merged_by_field["phone"] = frag["phone"]
        if not merged_by_field["fax"] and frag["fax"]:
            merged_by_field["fax"] = frag["fax"]

    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{net_id}"},
        }
        for net_id in sorted(merged_by_field["network_org_ids"])
    ]
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": {"reference": f"Practitioner/{merged_by_field['practitioner_id']}"},
        "organization": {"reference": f"Organization/{merged_by_field['org_id']}"},
        "location": [{"reference": f"Location/{merged_by_field['location_id']}"}],
        "extension": extensions,
    }
    if specialties := _specialty_codings(merged_by_field["specialties"]):
        resource_by_field["specialty"] = specialties
    if telecoms := _build_telecom(merged_by_field["phone"], merged_by_field["fax"]):
        resource_by_field["telecom"] = telecoms
    return resource_by_field


def _iter_sorted_organizations(
    connection: sqlite3.Connection,
    npi_counts_by_kind: dict[str, int],
) -> Iterator[dict[str, Any]]:
    static_orgs = [build_payer_organization(), *(build_network_organization(spec) for spec in NETWORK_SPECS)]
    static_orgs.sort(key=lambda org_map: org_map["id"])
    static_idx = 0

    for org_id, fragments in _iter_grouped_stage(connection, "_phs_stage_org"):
        while static_idx < len(static_orgs) and static_orgs[static_idx]["id"] < org_id:
            yield static_orgs[static_idx]
            static_idx += 1
        org_state_by_field = _merge_org_group(org_id, fragments)
        if org_state_by_field["org_type_code"] == "fac" and org_state_by_field["npis"]:
            npi_counts_by_kind["facilities_with_npi"] += 1
        yield _build_org_resource(org_state_by_field)

    while static_idx < len(static_orgs):
        yield static_orgs[static_idx]
        static_idx += 1


def _iter_streamed_resources(
    connection: sqlite3.Connection,
    npi_counts_by_kind: dict[str, int],
) -> Iterator[dict[str, Any]]:
    for loc_id, fragments in _iter_grouped_stage(connection, "_phs_stage_loc"):
        yield _merge_location_group(loc_id, fragments)
    yield from _iter_sorted_organizations(connection, npi_counts_by_kind)
    for aff_id, fragments in _iter_grouped_stage(connection, "_phs_stage_aff"):
        yield _merge_affiliation_group(aff_id, fragments)
    for prac_id, fragments in _iter_grouped_stage(connection, "_phs_stage_prac"):
        prac_state_by_field = _merge_practitioner_group(prac_id, fragments)
        if prac_state_by_field["npis"]:
            npi_counts_by_kind["practitioners_with_npi"] += 1
        else:
            npi_counts_by_kind["practitioners_without_npi"] += 1
        yield _build_practitioner_resource(prac_state_by_field)
    for role_id, fragments in _iter_grouped_stage(connection, "_phs_stage_role"):
        yield _merge_role_group(role_id, fragments)


@dataclass
class _FamilyWriter:
    temp_path: Path
    raw_file: Any | None = None
    gz_handle: gzip.GzipFile | None = None


def _fsync_directory(directory_path: Path) -> None:
    dir_fd = os.open(directory_path, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _open_family_writers(normalized_dir: Path, writers_by_family: dict[str, _FamilyWriter]) -> None:
    for family in RESOURCE_TYPES:
        fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
        writer = _FamilyWriter(temp_path=Path(temp_name))
        writers_by_family[family] = writer
        try:
            writer.raw_file = os.fdopen(fd, "wb")
        except BaseException:
            os.close(fd)
            raise
        os.fchmod(writer.raw_file.fileno(), 0o640)
        writer.gz_handle = gzip.GzipFile(filename="", mode="wb", fileobj=writer.raw_file, mtime=0)


def _close_remaining_writers(writers_by_family: dict[str, _FamilyWriter]) -> None:
    for family in list(writers_by_family):
        writer = writers_by_family.pop(family)
        if writer.gz_handle is not None:
            with contextlib.suppress(OSError):
                writer.gz_handle.close()
        if writer.raw_file is not None and not writer.raw_file.closed:
            with contextlib.suppress(OSError):
                writer.raw_file.close()
        writer.temp_path.unlink(missing_ok=True)


def _commit_family_writers(
    normalized_dir: Path,
    writers_by_family: dict[str, _FamilyWriter],
    counts_by_family: dict[str, int],
    digests_by_family: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    outputs_by_family: dict[str, dict[str, Any]] = {}
    for family in RESOURCE_TYPES:
        writer = writers_by_family[family]
        try:
            if writer.gz_handle is not None:
                writer.gz_handle.close()
                writer.gz_handle = None
            if writer.raw_file is not None:
                writer.raw_file.flush()
                os.fsync(writer.raw_file.fileno())
        finally:
            if writer.raw_file is not None and not writer.raw_file.closed:
                writer.raw_file.close()
        final_name = f"{family}.ndjson.gz"
        final_path = normalized_dir / final_name
        os.replace(writer.temp_path, final_path)
        del writers_by_family[family]
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    _fsync_directory(normalized_dir)
    return outputs_by_family


def write_normalized_families_from_db(
    normalized_dir: Path,
    capture_db: PrimeHealthCaptureDB,
) -> PrimeHealthNormalizationSummary:
    """Stream sorted gzipped Plan-Net M5 NDJSON directly from SQLite with bounded RAM."""
    _directory(normalized_dir)
    _reset_stage_tables(capture_db.connection)
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    npi_counts_by_kind = {"practitioners_with_npi": 0, "practitioners_without_npi": 0, "facilities_with_npi": 0}
    writers_by_family: dict[str, _FamilyWriter] = {}
    try:
        _open_family_writers(normalized_dir, writers_by_family)
        counts_by_kind = _stage_all_fragments(capture_db)
        previous_id_by_family: dict[str, str | None] = dict.fromkeys(RESOURCE_TYPES, None)
        for resource_map in _iter_streamed_resources(capture_db.connection, npi_counts_by_kind):
            family = resource_map["resourceType"]
            resource_id = resource_map["id"]
            previous_id = previous_id_by_family[family]
            require(
                previous_id is None or previous_id < resource_id,
                "prime_health_services_directory_normalized_order_invalid",
            )
            previous_id_by_family[family] = resource_id
            line_bytes = (canonical_json(resource_map) + "\n").encode("utf-8")
            gz_handle = writers_by_family[family].gz_handle
            assert gz_handle is not None
            gz_handle.write(line_bytes)
            digests_by_family[family].update(line_bytes)
            counts_by_family[family] += 1
        outputs_by_family = _commit_family_writers(
            normalized_dir,
            writers_by_family,
            counts_by_family,
            digests_by_family,
        )
    finally:
        _close_remaining_writers(writers_by_family)
        _drop_stage_tables(capture_db.connection)
        capture_db.checkpoint_wal()

    return PrimeHealthNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        providers_seen=counts_by_kind["providers_seen"],
        physician_rows=counts_by_kind["physician_rows"],
        facility_rows=counts_by_kind["facility_rows"],
        practitioners_with_npi=npi_counts_by_kind["practitioners_with_npi"],
        practitioners_without_npi=npi_counts_by_kind["practitioners_without_npi"],
        facilities_with_npi=npi_counts_by_kind["facilities_with_npi"],
        networks_emitted=tuple(spec.network_org_id for spec in NETWORK_SPECS),
    )
