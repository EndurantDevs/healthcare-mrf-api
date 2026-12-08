# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated Community Eye Care (CEC) rosters and resolved NPIs into Plan-Net M5 FHIR."""

from __future__ import annotations

import gzip
import hashlib
import os
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.cec_vision_directory_contract import (
    NETWORK_CODE,
    NETWORK_DISPLAY_NAME,
    NETWORK_ORG_ID,
    RESOURCE_TYPES,
    CecParsedDirectory,
    CecPractice,
    CecProviderEntry,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_NETWORK_SYSTEM = "urn:cec-vision:network"
_OFFICE_SYSTEM = "urn:cec-vision:office"
_PROVIDER_SYSTEM = "urn:cec-vision:provider"
_DEGREE_SYSTEM = "urn:cec-vision:degree"

_NUCC_BY_DEGREE = {
    "OD": ("152W00000X", "Optometrist"),
    "MD": ("207W00000X", "Ophthalmology"),
    "DO": ("207W00000X", "Ophthalmology"),
    "MD, PHD": ("207W00000X", "Ophthalmology"),
    "MD/PHD": ("207W00000X", "Ophthalmology"),
    "OP": ("156FX1800X", "Optician"),
}
_OPTICAL_NUCC = ("332H00000X", "Eyewear Supplier")
_SUFFIX_TOKENS = frozenset({"JR", "SR", "II", "III", "IV", "V"})


@dataclass(frozen=True)
class CecRosterIndex:
    """Deduplicated offices and clinician-office bindings structured for NPI resolution and M5 output."""

    offices_by_id: dict[str, dict[str, Any]]
    clinician_entries: tuple[tuple[str, str, str, dict[str, Any]], ...]
    clinician_office_pairs: int
    offices_with_clinicians: int
    retail_only_offices: int


@dataclass(frozen=True)
class CecNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    retail_only_offices: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    npi_resolution_by_tier: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:40]
    return f"cec-vision-{kind}-{digest}"


def _office_identity_key(practice: CecPractice) -> str:
    normalized_zip = practice.postal_code[:5] if len(practice.postal_code) >= 5 else practice.postal_code
    key_parts = [
        practice.practice_name.lower(),
        practice.street_address_1.lower(),
        practice.street_address_2.lower(),
        practice.city.lower(),
        practice.state.upper(),
        normalized_zip,
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:32]


def _clinician_identity_key(entry: CecProviderEntry) -> str:
    key_parts = [
        entry.first_name.lower(),
        entry.middle_name.lower(),
        entry.last_name.lower(),
        entry.suffix.lower(),
        entry.degree_type.upper(),
    ]
    return hashlib.sha256(canonical_json(key_parts).encode("utf-8")).hexdigest()[:24]


def _display_office_name(practice: CecPractice, entry: CecProviderEntry) -> str:
    if practice.practice_name:
        return practice.practice_name
    if entry.is_retail_chain or not entry.degree_type:
        return " ".join(part for part in (entry.first_name, entry.last_name) if part)
    return " ".join(part for part in (entry.first_name, entry.last_name, entry.degree_type) if part)


def _register_office(offices_by_id: dict[str, dict[str, Any]], practice: CecPractice, entry: CecProviderEntry) -> str:
    office_id = _office_identity_key(practice)
    existing = offices_by_id.get(office_id)
    office_name = _display_office_name(practice, entry)
    if existing is None:
        offices_by_id[office_id] = {
            "OfficeId": office_id,
            "OfficeName": office_name,
            "Address1": practice.street_address_1,
            "Address2": practice.street_address_2,
            "City": practice.city,
            "State": practice.state,
            "Zip": practice.postal_code,
            "ContactPhone": practice.phone,
            "WebsiteUrl": practice.website_url,
            "HasOptical": practice.is_optical,
            "HasLimitedBenefit": entry.is_limited_benefit,
            "HasRetailChain": entry.is_retail_chain,
        }
        return office_id
    if not existing["OfficeName"] and office_name:
        existing["OfficeName"] = office_name
    if not existing["ContactPhone"] and practice.phone:
        existing["ContactPhone"] = practice.phone
    if not existing["WebsiteUrl"] and practice.website_url:
        existing["WebsiteUrl"] = practice.website_url
    if practice.is_optical:
        existing["HasOptical"] = True
    if entry.is_limited_benefit:
        existing["HasLimitedBenefit"] = True
    if entry.is_retail_chain:
        existing["HasRetailChain"] = True
    return office_id


def _clinician_record_map(entry: CecProviderEntry, provider_id: str) -> dict[str, Any]:
    first_with_middle = " ".join(part for part in (entry.first_name, entry.middle_name) if part)
    return {
        "ProviderId": provider_id,
        "ProviderFirstName": first_with_middle,
        "ProviderLastName": entry.last_name,
        "ProviderSex": "",
        "FirstName": entry.first_name,
        "MiddleName": entry.middle_name,
        "LastName": entry.last_name,
        "Suffix": entry.suffix,
        "DegreeType": entry.degree_type,
        "HasLimitedBenefit": entry.is_limited_benefit,
    }


def extract_roster_index(parsed_directory: CecParsedDirectory) -> CecRosterIndex:
    """Deduplicate offices and clinical provider-office pairs for Stage 2 NPI resolution."""
    offices_by_id: dict[str, dict[str, Any]] = {}
    clinician_by_pair: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    offices_with_clinicians: set[str] = set()

    for entry in parsed_directory.entries:
        is_clinician = not entry.is_retail_chain and bool(entry.degree_type) and bool(entry.last_name)
        provider_id = _clinician_identity_key(entry) if is_clinician else ""
        for practice in entry.practices:
            office_id = _register_office(offices_by_id, practice, entry)
            if not is_clinician:
                continue
            offices_with_clinicians.add(office_id)
            pair = (office_id, provider_id)
            if pair not in clinician_by_pair:
                clinician_by_pair[pair] = (practice.state, _clinician_record_map(entry, provider_id))

    ordered_clinicians = tuple(
        (office_id, provider_id, state_code, clinician_map)
        for (office_id, provider_id), (state_code, clinician_map) in sorted(clinician_by_pair.items())
    )
    return CecRosterIndex(
        offices_by_id=offices_by_id,
        clinician_entries=ordered_clinicians,
        clinician_office_pairs=len(ordered_clinicians),
        offices_with_clinicians=len(offices_with_clinicians),
        retail_only_offices=len(offices_by_id) - len(offices_with_clinicians),
    )


def network_organization() -> dict[str, Any]:
    """Emit the single canonical Plan-Net Network Organization for Community Eye Care (CEC)."""
    return {
        "resourceType": "Organization",
        "id": NETWORK_ORG_ID,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": NETWORK_CODE}],
        "type": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/organization-type", "code": "ntwk"}]}],
        "name": NETWORK_DISPLAY_NAME,
    }


def _office_telecom(office_by_field: dict[str, Any]) -> list[dict[str, str]]:
    telecom_entries: list[dict[str, str]] = []
    if phone := office_by_field.get("ContactPhone"):
        telecom_entries.append({"system": "phone", "value": phone})
    if website := office_by_field.get("WebsiteUrl"):
        telecom_entries.append({"system": "url", "value": website})
    return telecom_entries


def _build_location(office_by_field: dict[str, Any]) -> dict[str, Any]:
    office_id = office_by_field["OfficeId"]
    line_1 = office_by_field["Address1"]
    line_2 = office_by_field["Address2"]
    lines = [line_1, *([line_2] if line_2 and line_2 != line_1 else [])]
    address_by_field: dict[str, Any] = {
        "line": lines,
        "city": office_by_field["City"],
        "state": office_by_field["State"],
    }
    if postal_code := office_by_field.get("Zip"):
        address_by_field["postalCode"] = postal_code
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office_id),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "address": address_by_field,
    }
    if office_name := office_by_field.get("OfficeName"):
        location_by_field["name"] = office_name
    if telecom := _office_telecom(office_by_field):
        location_by_field["telecom"] = telecom
    return location_by_field


def _optical_specialty_concept() -> dict[str, Any]:
    code, display = _OPTICAL_NUCC
    return {
        "coding": [{"system": _NUCC_SYSTEM, "code": code, "display": display}],
        "text": display,
    }


def _build_office_org_and_affiliation(
    office_by_field: dict[str, Any],
    location_by_field: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    office_id = office_by_field["OfficeId"]
    org_id = _hashed_id("org", office_id)
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office_id}],
        "name": location_by_field.get("name") or f"CEC Vision Office {office_id}",
    }
    if telecom := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom
    affiliation_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_by_field['id']}"}],
        "network": [{"reference": f"Organization/{NETWORK_ORG_ID}"}],
    }
    if office_by_field.get("HasOptical"):
        affiliation_by_field["specialty"] = [_optical_specialty_concept()]
    return org_by_field, affiliation_by_field


def _parsed_human_name(clinician_by_field: dict[str, Any]) -> dict[str, Any]:
    family_tokens = [tok.strip(".,") for tok in (clinician_by_field.get("LastName") or "").split() if tok.strip(".,")]
    given_tokens = [tok.strip(".,") for tok in (clinician_by_field.get("FirstName") or "").split() if tok.strip(".,")]
    middle_tokens = [tok.strip(".,") for tok in (clinician_by_field.get("MiddleName") or "").split() if tok.strip(".,")]
    given_tokens.extend(middle_tokens)
    suffixes = [tok.strip(".,") for tok in (clinician_by_field.get("Suffix") or "").split() if tok.strip(".,")]
    while len(family_tokens) > 1 and family_tokens[-1].upper() in _SUFFIX_TOKENS:
        suffixes.insert(0, family_tokens.pop())
    family = " ".join(family_tokens)
    if not family and given_tokens:
        family = given_tokens.pop()
    require(bool(family), "cec_vision_directory_clinician_name_missing")
    name_by_field: dict[str, Any] = {"family": family}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if suffixes:
        name_by_field["suffix"] = suffixes
    return name_by_field


def _practitioner_id(provider_id: str, valid_npi: str | None) -> str:
    if valid_npi:
        return f"cec-vision-npi-{valid_npi}"
    return f"cec-vision-prac-{provider_id}"


def _build_practitioner(prac_id: str, valid_npi: str | None, state_by_field: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if valid_npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": valid_npi})
    for pid in sorted(state_by_field["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [state_by_field["name"]],
    }
    qualifications = [{"code": {"text": degree}} for degree in sorted(state_by_field["degrees"])]
    if qualifications:
        person_by_field["qualification"] = qualifications
    return person_by_field


def _role_specialties(degrees: set[str], has_optical: bool) -> list[dict[str, Any]]:
    concepts: list[dict[str, Any]] = []
    seen_codes: set[str] = set()
    for degree in sorted(degrees):
        mapped = _NUCC_BY_DEGREE.get(degree)
        if mapped and mapped[0] not in seen_codes:
            nucc_code, display = mapped
            seen_codes.add(nucc_code)
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _DEGREE_SYSTEM, "code": degree},
                    ],
                    "text": display,
                }
            )
        elif not mapped and degree:
            concepts.append({"coding": [{"system": _DEGREE_SYSTEM, "code": degree}], "text": degree})
    if has_optical and _OPTICAL_NUCC[0] not in seen_codes:
        concepts.append(_optical_specialty_concept())
    return concepts


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    loc_id: str,
    role_by_field: dict[str, Any],
) -> dict[str, Any]:
    resource_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{role_by_field['org_id']}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": [
            {
                "url": _PLAN_NET + "network-reference",
                "valueReference": {"reference": f"Organization/{NETWORK_ORG_ID}"},
            }
        ],
    }
    if specialties := _role_specialties(role_by_field["degrees"], role_by_field["has_optical"]):
        resource_by_field["specialty"] = specialties
    if telecom := role_by_field.get("telecom"):
        resource_by_field["telecom"] = telecom
    return resource_by_field


def _collect_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, tuple[str, str]]]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {NETWORK_ORG_ID: network_organization()}
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}

    for office_id in sorted(offices_by_id):
        office_by_field = offices_by_id[office_id]
        location_by_field = _build_location(office_by_field)
        office_org, affiliation = _build_office_org_and_affiliation(office_by_field, location_by_field)
        locations_by_id[location_by_field["id"]] = location_by_field
        organizations_by_id[office_org["id"]] = office_org
        affiliations_by_id[affiliation["id"]] = affiliation
        refs_by_office[office_id] = (location_by_field["id"], office_org["id"])

    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office


def _collect_clinician_resources(
    roster: CecRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    refs_by_office: dict[str, tuple[str, str]],
    stats_by_name: Counter[str],
) -> tuple[dict[tuple[str, str | None], dict[str, Any]], dict[tuple[str, str], dict[str, Any]]]:
    prac_by_key: dict[tuple[str, str | None], dict[str, Any]] = {}
    role_by_pair: dict[tuple[str, str], dict[str, Any]] = {}

    for office_id, provider_id, _state_code, clinician_by_field in roster.clinician_entries:
        loc_id, org_id = refs_by_office[office_id]
        office_by_field = roster.offices_by_id[office_id]
        resolved = npi_by_pair.get((office_id, provider_id))
        valid_npi = resolved if is_valid_npi(resolved) else None
        if valid_npi:
            stats_by_name["clinician_offices_with_npi"] += 1
        else:
            stats_by_name["clinician_offices_without_npi"] += 1

        prac_id = _practitioner_id(provider_id, valid_npi)
        prac_key = (prac_id, valid_npi)
        if prac_key not in prac_by_key:
            prac_by_key[prac_key] = {
                "name": _parsed_human_name(clinician_by_field),
                "provider_ids": set(),
                "degrees": set(),
            }
        prac_by_key[prac_key]["provider_ids"].add(provider_id)
        if degree := clinician_by_field.get("DegreeType"):
            prac_by_key[prac_key]["degrees"].add(degree)

        role_key = (prac_id, loc_id)
        if role_key not in role_by_pair:
            role_by_pair[role_key] = {
                "org_id": org_id,
                "degrees": set(),
                "has_optical": bool(office_by_field.get("HasOptical")),
                "telecom": [{"system": "phone", "value": office_by_field["ContactPhone"]}]
                if office_by_field.get("ContactPhone")
                else [],
            }
        if degree := clinician_by_field.get("DegreeType"):
            role_by_pair[role_key]["degrees"].add(degree)

    return prac_by_key, role_by_pair


def iter_normalized_resources(
    roster: CecRosterIndex,
    npi_by_pair: dict[tuple[str, str], str],
    stats_by_name: Counter[str] | None = None,
):
    """Yield Plan-Net M5 FHIR resources strictly sorted by (resourceType, id)."""
    counts = stats_by_name if stats_by_name is not None else Counter()
    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office = _collect_office_resources(
        roster.offices_by_id
    )
    prac_by_key, role_by_pair = _collect_clinician_resources(roster, npi_by_pair, refs_by_office, counts)

    for loc_id in sorted(locations_by_id):
        yield locations_by_id.pop(loc_id)
    for org_id in sorted(organizations_by_id):
        yield organizations_by_id.pop(org_id)
    for aff_id in sorted(affiliations_by_id):
        yield affiliations_by_id.pop(aff_id)
    for (prac_id, valid_npi), prac_state in sorted(prac_by_key.items(), key=lambda entry: entry[0][0]):
        yield _build_practitioner(prac_id, valid_npi, prac_state)
    ordered_roles = sorted((_hashed_id("role", prac_id, loc_id), prac_id, loc_id) for prac_id, loc_id in role_by_pair)
    for role_id, prac_id, loc_id in ordered_roles:
        yield _build_practitioner_role(role_id, prac_id, loc_id, role_by_pair.pop((prac_id, loc_id)))


def _open_family_writers(normalized_dir: Path) -> tuple[dict[str, Path], dict[str, gzip.GzipFile]]:
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    for family in RESOURCE_TYPES:
        fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
        os.fchmod(fd, 0o640)
        temp_paths_by_family[family] = Path(temp_name)
        raw_file = os.fdopen(fd, "wb")
        handles_by_family[family] = gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
    return temp_paths_by_family, handles_by_family


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in handles_by_family.values():
        underlying = gz_handle.fileobj
        gz_handle.close()
        if underlying is not None and not underlying.closed:
            underlying.close()
    for leftover_path in temp_paths_by_family.values():
        leftover_path.unlink(missing_ok=True)


def _commit_family_writers(
    normalized_dir: Path,
    handles_by_family: dict[str, gzip.GzipFile],
    temp_paths_by_family: dict[str, Path],
    counts_by_family: dict[str, int],
    digests_by_family: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    outputs_by_family: dict[str, dict[str, Any]] = {}
    for family in RESOURCE_TYPES:
        gz_handle = handles_by_family.pop(family)
        underlying = gz_handle.fileobj
        gz_handle.close()
        if underlying is not None:
            underlying.flush()
            os.fsync(underlying.fileno())
            underlying.close()
        final_name = f"{family}.ndjson.gz"
        final_path = normalized_dir / final_name
        os.replace(temp_paths_by_family.pop(family), final_path)
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    return outputs_by_family


def write_normalized_families(
    normalized_dir: Path,
    roster: CecRosterIndex,
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]],
) -> CecNormalizationSummary:
    """Write sorted gzipped NDJSON per Plan-Net M5 family with SHA-256 digests."""
    _directory(normalized_dir)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    tier_counts = Counter(tier for _npi, tier in resolutions_by_pair.values())
    stats_by_name: Counter[str] = Counter()
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    temp_paths_by_family, handles_by_family = _open_family_writers(normalized_dir)
    try:
        for resource_map in iter_normalized_resources(roster, npi_by_pair, stats_by_name):
            family = resource_map["resourceType"]
            line_bytes = (canonical_json(resource_map) + "\n").encode("utf-8")
            handles_by_family[family].write(line_bytes)
            digests_by_family[family].update(line_bytes)
            counts_by_family[family] += 1
        outputs_by_family = _commit_family_writers(
            normalized_dir, handles_by_family, temp_paths_by_family, counts_by_family, digests_by_family
        )
    finally:
        _close_remaining_writers(handles_by_family, temp_paths_by_family)

    return CecNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(roster.offices_by_id),
        retail_only_offices=roster.retail_only_offices,
        clinician_office_pairs=roster.clinician_office_pairs,
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        npi_resolution_by_tier=dict(sorted(tier_counts.items())),
    )
