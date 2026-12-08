# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize validated Health Payment Systems (HPS) PDX records into Plan-Net M5 FHIR."""

from __future__ import annotations

import gzip
import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.hps_directory_contract import (
    ATOMIC_PAYER_IDS,
    NETWORK_SPECS,
    PAYER_DISPLAY_NAME,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    HpsNetworkSpec,
    clean_text,
    format_phone,
    networks_for_payer_ids,
    normalize_postal_code,
    normalize_state,
    parse_coordinate,
    require,
    sanitize_website_url,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NETWORK_SYSTEM = "urn:hps:network"
_OFFICE_SYSTEM = "urn:hps:office"
_PROVIDER_SYSTEM = "urn:hps:provider"
_SPECIALTY_SYSTEM = "urn:hps:specialty"
_OFFICE_TYPE_SYSTEM = "urn:hps:office-type"
_ACCEPTING_SYSTEM = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_ACCEPTING_EXT_URL = _PLAN_NET + "newpatients"
_NETWORK_REF_URL = _PLAN_NET + "network-reference"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_GENDER_MAP = {"M": "male", "MALE": "male", "F": "female", "FEMALE": "female"}


@dataclass(frozen=True)
class HpsNormalizationSummary:
    """Verified per-family NDJSON output metadata and normalization telemetry."""

    outputs_by_family: dict[str, dict[str, Any]]
    resource_counts: dict[str, int]
    total_offices: int
    total_practitioners: int
    practitioners_with_npi: int
    practitioners_without_npi: int
    network_role_counts: dict[str, int]
    network_affiliation_counts: dict[str, int]


def _hashed_id(kind: str, *keys: object) -> str:
    digest = hashlib.sha256(canonical_json(list(keys)).encode("utf-8")).hexdigest()[:40]
    return f"hps-{kind}-{digest}"


def office_identity_key(office_by_field: dict[str, Any]) -> str:
    """Compute a stable canonical key for an HPS office or facility location."""
    name = clean_text(office_by_field.get("officeName")).lower()
    addr1 = clean_text(office_by_field.get("officeAddress1")).lower()
    addr2 = clean_text(office_by_field.get("officeAddress2")).lower()
    city = clean_text(office_by_field.get("officeCity")).lower()
    state = normalize_state(office_by_field.get("officeState"))
    postal = normalize_postal_code(office_by_field.get("officeZip"))[:5]
    return hashlib.sha256(canonical_json([name, addr1, addr2, city, state, postal]).encode("utf-8")).hexdigest()[:32]


def _valid_atomic_payers(raw_ids: Any, fallback_payer_id: int) -> set[int]:
    result = {fallback_payer_id} if fallback_payer_id in ATOMIC_PAYER_IDS else set()
    if isinstance(raw_ids, list):
        for pid in raw_ids:
            if type(pid) is int and pid in ATOMIC_PAYER_IDS:
                result.add(pid)
    return result


def _merge_office(
    offices_by_id: dict[str, dict[str, Any]],
    raw_office: dict[str, Any],
    *,
    payer_ids: set[int],
) -> str | None:
    addr1 = clean_text(raw_office.get("officeAddress1"))
    city = clean_text(raw_office.get("officeCity"))
    state = normalize_state(raw_office.get("officeState"))
    name = clean_text(raw_office.get("officeName"))
    if not (name or addr1) or not (city and state):
        return None
    office_id = office_identity_key(raw_office)
    existing = offices_by_id.get(office_id)
    postal = normalize_postal_code(raw_office.get("officeZip"))
    phone = format_phone(raw_office.get("officePhone"))
    fax = format_phone(raw_office.get("officeFax"))
    email = clean_text(raw_office.get("officeEmail"))
    website = sanitize_website_url(raw_office.get("websiteUrl"))
    lat = parse_coordinate(raw_office.get("officeLatitude"), min_val=-90.0, max_val=90.0)
    lon = parse_coordinate(raw_office.get("officeLongitude"), min_val=-180.0, max_val=180.0)
    office_type = clean_text(raw_office.get("officeType"))
    if existing is None:
        offices_by_id[office_id] = {
            "office_id": office_id,
            "name": name or addr1,
            "address1": addr1,
            "address2": clean_text(raw_office.get("officeAddress2")),
            "city": city,
            "state": state,
            "postal_code": postal,
            "phone": phone,
            "fax": fax,
            "email": email,
            "website": website,
            "lat": lat,
            "lon": lon,
            "office_types": {office_type} if office_type else set(),
            "payer_ids": set(payer_ids),
        }
        return office_id
    existing["payer_ids"].update(payer_ids)
    if office_type:
        existing["office_types"].add(office_type)
    for field, candidate in (
        ("phone", phone),
        ("fax", fax),
        ("email", email),
        ("website", website),
        ("postal_code", postal),
    ):
        if not existing[field] and candidate:
            existing[field] = candidate
    if (existing["lat"] is None or existing["lon"] is None) and lat is not None and lon is not None:
        existing["lat"], existing["lon"] = lat, lon
    return office_id


def _merge_provider_identity(
    raw_provider: dict[str, Any],
    practitioners_by_id: dict[str, dict[str, Any]],
    npi_by_provider_id: dict[str, str],
) -> tuple[str, set[str]] | None:
    provider_id = clean_text(raw_provider.get("providerId") or raw_provider.get("id"))
    last_name = clean_text(raw_provider.get("providerLastName"))
    first_name = clean_text(raw_provider.get("providerFirstName"))
    if not last_name:
        parts = clean_text(raw_provider.get("providerFullName")).split()
        if not parts:
            return None
        last_name, first_name = parts[-1], " ".join(parts[:-1])
    raw_npi = clean_text(raw_provider.get("providerNpi"))
    valid_npi = raw_npi if is_valid_npi(raw_npi) else (npi_by_provider_id.get(provider_id) if provider_id else None)
    prac_id = f"hps-npi-{valid_npi}" if valid_npi else _hashed_id("prac", provider_id or f"{last_name}|{first_name}")
    state = practitioners_by_id.setdefault(
        prac_id,
        {
            "npi": valid_npi,
            "provider_ids": set(),
            "first_name": first_name,
            "middle_name": clean_text(raw_provider.get("providerMiddleName")),
            "last_name": last_name,
            "suffix": clean_text(raw_provider.get("providerSuffix")),
            "gender": _GENDER_MAP.get(clean_text(raw_provider.get("providerGender")).upper(), ""),
            "degrees": set(),
            "languages": set(),
        },
    )
    if provider_id:
        state["provider_ids"].add(provider_id)
    for deg_field in ("providerDegree", "providerType"):
        if deg := clean_text(raw_provider.get(deg_field)):
            state["degrees"].add(deg)
    for lang in raw_provider.get("languagesSpoken") or ():
        if lang_text := clean_text(lang):
            state["languages"].add(lang_text)
    specialties: set[str] = set()
    if primary_spec := clean_text(raw_provider.get("providerPrimarySpecialty")):
        specialties.add(primary_spec)
    for spec_entry in raw_provider.get("specialties") or ():
        if isinstance(spec_entry, dict) and (spec_text := clean_text(spec_entry.get("specialty"))):
            specialties.add(spec_text)
    return prac_id, specialties


def _merge_provider_record(
    raw_provider: dict[str, Any],
    queried_payer_id: int,
    offices_by_id: dict[str, dict[str, Any]],
    practitioners_by_id: dict[str, dict[str, Any]],
    roles_by_pair: dict[tuple[str, str], dict[str, Any]],
    npi_by_provider_id: dict[str, str],
) -> None:
    resolved = _merge_provider_identity(raw_provider, practitioners_by_id, npi_by_provider_id)
    if resolved is None:
        return
    prac_id, specialties = resolved
    for raw_office in raw_provider.get("providerOffices") or ():
        if not isinstance(raw_office, dict):
            continue
        office_payers = _valid_atomic_payers(raw_office.get("payerIds"), queried_payer_id)
        office_id = _merge_office(offices_by_id, raw_office, payer_ids=office_payers)
        if office_id is None:
            continue
        role_state = roles_by_pair.setdefault(
            (prac_id, office_id),
            {"payer_ids": set(), "specialties": set(), "accepting": None},
        )
        role_state["payer_ids"].update(office_payers)
        role_state["specialties"].update(specialties)
        acc = clean_text(raw_office.get("acceptingNewPatients")).upper()
        if acc == "Y":
            role_state["accepting"] = True
        elif acc == "N" and role_state["accepting"] is None:
            role_state["accepting"] = False


def _merge_office_entry(
    raw_office_entry: dict[str, Any],
    queried_payer_id: int,
    offices_by_id: dict[str, dict[str, Any]],
) -> None:
    payers = _valid_atomic_payers(raw_office_entry.get("payerIds"), queried_payer_id)
    _merge_office(offices_by_id, raw_office_entry, payer_ids=payers)


def _payer_organization() -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": PAYER_ORG_ID,
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "pay"}]}],
        "name": PAYER_DISPLAY_NAME,
    }


def _network_organization(spec: HpsNetworkSpec) -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": spec.org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "identifier": [{"system": _NETWORK_SYSTEM, "value": spec.code}],
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "name": spec.display_name,
        "partOf": {"reference": f"Organization/{PAYER_ORG_ID}"},
    }


def _office_telecom(office: dict[str, Any]) -> list[dict[str, str]]:
    telecom_entries: list[dict[str, str]] = []
    if office["phone"]:
        telecom_entries.append({"system": "phone", "value": office["phone"], "use": "work"})
    if office["fax"]:
        telecom_entries.append({"system": "fax", "value": office["fax"], "use": "work"})
    if office["email"]:
        telecom_entries.append({"system": "email", "value": office["email"], "use": "work"})
    if office["website"]:
        telecom_entries.append({"system": "url", "value": office["website"]})
    return telecom_entries


def _build_location(office: dict[str, Any]) -> dict[str, Any]:
    lines = [office["address1"]] if office["address1"] else []
    if office["address2"] and office["address2"] != office["address1"]:
        lines.append(office["address2"])
    address_by_field: dict[str, Any] = {"city": office["city"], "state": office["state"]}
    if lines:
        address_by_field["line"] = lines
    if office["postal_code"]:
        address_by_field["postalCode"] = office["postal_code"]
    location_by_field: dict[str, Any] = {
        "resourceType": "Location",
        "id": _hashed_id("loc", office["office_id"]),
        "status": "active",
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office["office_id"]}],
        "name": office["name"],
        "address": address_by_field,
    }
    if telecom_entries := _office_telecom(office):
        location_by_field["telecom"] = telecom_entries
    if office["lat"] is not None and office["lon"] is not None:
        location_by_field["position"] = {"latitude": office["lat"], "longitude": office["lon"]}
    return location_by_field


def _build_office_org_and_affiliation(
    office: dict[str, Any],
    location_by_field: dict[str, Any],
    net_counts: dict[str, int],
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    org_id = _hashed_id("org", office["office_id"])
    org_by_field: dict[str, Any] = {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "prov"}]}],
        "identifier": [{"system": _OFFICE_SYSTEM, "value": office["office_id"]}],
        "name": office["name"],
    }
    if telecom_entries := location_by_field.get("telecom"):
        org_by_field["telecom"] = telecom_entries
    networks = networks_for_payer_ids(office["payer_ids"])
    if not networks:
        return org_by_field, None
    for spec in networks:
        net_counts[spec.slug] = net_counts.get(spec.slug, 0) + 1
    aff_by_field: dict[str, Any] = {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", org_id, location_by_field["id"]),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{location_by_field['id']}"}],
        "network": [{"reference": f"Organization/{spec.org_id}"} for spec in networks],
    }
    if office["office_types"]:
        aff_by_field["specialty"] = [
            {"coding": [{"system": _OFFICE_TYPE_SYSTEM, "code": ot}], "text": ot}
            for ot in sorted(office["office_types"])
        ]
    return org_by_field, aff_by_field


def _build_practitioner(prac_id: str, state: dict[str, Any]) -> dict[str, Any]:
    identifiers: list[dict[str, str]] = []
    if state["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state["npi"]})
    for pid in sorted(state["provider_ids"]):
        identifiers.append({"system": _PROVIDER_SYSTEM, "value": pid})
    given_tokens = [tok for tok in (state["first_name"], state["middle_name"]) if tok]
    name_by_field: dict[str, Any] = {"family": state["last_name"]}
    if given_tokens:
        name_by_field["given"] = given_tokens
    if state["suffix"]:
        name_by_field["suffix"] = [state["suffix"]]
    person_by_field: dict[str, Any] = {
        "resourceType": "Practitioner",
        "id": prac_id,
        "active": True,
        "identifier": identifiers,
        "name": [name_by_field],
    }
    if state["gender"]:
        person_by_field["gender"] = state["gender"]
    if state["degrees"]:
        person_by_field["qualification"] = [{"code": {"text": deg}} for deg in sorted(state["degrees"])]
    if state["languages"]:
        person_by_field["communication"] = [{"text": lang} for lang in sorted(state["languages"])]
    return person_by_field


def _build_practitioner_role(
    role_id: str,
    prac_id: str,
    loc_id: str,
    org_id: str,
    office: dict[str, Any],
    role_state: dict[str, Any],
    net_counts: dict[str, int],
) -> dict[str, Any] | None:
    networks = networks_for_payer_ids(role_state["payer_ids"])
    if not networks:
        return None
    for spec in networks:
        net_counts[spec.slug] = net_counts.get(spec.slug, 0) + 1
    extensions: list[dict[str, Any]] = [
        {"url": _NETWORK_REF_URL, "valueReference": {"reference": f"Organization/{spec.org_id}"}} for spec in networks
    ]
    if role_state["accepting"] is not None:
        code = "newpt" if role_state["accepting"] else "nopt"
        extensions.append(
            {
                "url": _ACCEPTING_EXT_URL,
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_SYSTEM, "code": code}]},
                    }
                ],
            }
        )
    role_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{prac_id}"},
        "organization": {"reference": f"Organization/{org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if role_state["specialties"]:
        role_by_field["specialty"] = [
            {"coding": [{"system": _SPECIALTY_SYSTEM, "code": spec}], "text": spec}
            for spec in sorted(role_state["specialties"])
        ]
    if office["phone"]:
        role_by_field["telecom"] = [{"system": "phone", "value": office["phone"], "use": "work"}]
    return role_by_field


def _unambiguous_provider_npis(raw_entries: list[tuple[int, dict[str, Any]]]) -> dict[str, str]:
    npis_by_provider_id: dict[str, set[str]] = {}
    for _payer_id, row in raw_entries:
        raw_provider = row.get("provider")
        if not isinstance(raw_provider, dict):
            continue
        provider_id = clean_text(raw_provider.get("providerId") or raw_provider.get("id"))
        raw_npi = clean_text(raw_provider.get("providerNpi"))
        if provider_id and is_valid_npi(raw_npi):
            npis_by_provider_id.setdefault(provider_id, set()).add(raw_npi)
    return {pid: next(iter(npis)) for pid, npis in npis_by_provider_id.items() if len(npis) == 1}


def build_roster_from_entries(
    raw_entries: list[tuple[int, dict[str, Any]]],
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[tuple[str, str], dict[str, Any]],
]:
    """Deduplicate offices, practitioners, and practitioner-office pairs across HPS PDX rows."""
    npi_by_provider_id = _unambiguous_provider_npis(raw_entries)
    offices_by_id: dict[str, dict[str, Any]] = {}
    practitioners_by_id: dict[str, dict[str, Any]] = {}
    roles_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    for queried_payer_id, row in raw_entries:
        if isinstance(row.get("provider"), dict):
            _merge_provider_record(
                row["provider"],
                queried_payer_id,
                offices_by_id,
                practitioners_by_id,
                roles_by_pair,
                npi_by_provider_id,
            )
        if isinstance(row.get("officeProviders"), dict):
            _merge_office_entry(row["officeProviders"], queried_payer_id, offices_by_id)
    return offices_by_id, practitioners_by_id, roles_by_pair


def _open_family_writers(
    normalized_dir: Path,
    temp_paths_by_family: dict[str, Path],
    handles_by_family: dict[str, gzip.GzipFile],
) -> None:
    for family in RESOURCE_TYPES:
        fd, temp_name = tempfile.mkstemp(prefix=f".{family}-", dir=normalized_dir)
        temp_paths_by_family[family] = Path(temp_name)
        raw_file = None
        try:
            os.fchmod(fd, 0o640)
            raw_file = os.fdopen(fd, "wb")
            handles_by_family[family] = gzip.GzipFile(filename="", mode="wb", fileobj=raw_file, mtime=0)
        except BaseException:
            if raw_file is not None:
                raw_file.close()
            else:
                os.close(fd)
            raise


def _close_remaining_writers(
    handles_by_family: dict[str, gzip.GzipFile], temp_paths_by_family: dict[str, Path]
) -> None:
    for gz_handle in handles_by_family.values():
        underlying = gz_handle.fileobj
        try:
            gz_handle.close()
        finally:
            if underlying is not None and not underlying.closed:
                underlying.close()
    for leftover in temp_paths_by_family.values():
        leftover.unlink(missing_ok=True)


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
        try:
            gz_handle.close()
            if underlying is not None:
                underlying.flush()
                os.fsync(underlying.fileno())
        finally:
            if underlying is not None and not underlying.closed:
                underlying.close()
        final_name = f"{family}.ndjson.gz"
        final_path = normalized_dir / final_name
        os.replace(temp_paths_by_family[family], final_path)
        temp_paths_by_family.pop(family)
        outputs_by_family[family] = {
            "filename": final_name,
            "count": counts_by_family[family],
            "sha256": digests_by_family[family].hexdigest(),
            "compressed_bytes": final_path.stat().st_size,
        }
    return outputs_by_family


def _emit_resource(
    resource: dict[str, Any],
    handles_by_family: dict[str, gzip.GzipFile],
    digests_by_family: dict[str, Any],
    counts_by_family: dict[str, int],
) -> None:
    family = resource["resourceType"]
    line_bytes = (canonical_json(resource) + "\n").encode("utf-8")
    handles_by_family[family].write(line_bytes)
    digests_by_family[family].update(line_bytes)
    counts_by_family[family] += 1


def _build_office_resources(
    offices_by_id: dict[str, dict[str, Any]],
) -> tuple[
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, dict[str, Any]],
    dict[str, tuple[str, str]],
    dict[str, int],
]:
    locations_by_id: dict[str, dict[str, Any]] = {}
    organizations_by_id: dict[str, dict[str, Any]] = {
        PAYER_ORG_ID: _payer_organization(),
        **{spec.org_id: _network_organization(spec) for spec in NETWORK_SPECS},
    }
    affiliations_by_id: dict[str, dict[str, Any]] = {}
    refs_by_office: dict[str, tuple[str, str]] = {}
    aff_counts_by_net: dict[str, int] = {}
    for office_id in sorted(offices_by_id):
        office = offices_by_id[office_id]
        loc = _build_location(office)
        org, aff = _build_office_org_and_affiliation(office, loc, aff_counts_by_net)
        locations_by_id[loc["id"]] = loc
        organizations_by_id[org["id"]] = org
        if aff is not None:
            affiliations_by_id[aff["id"]] = aff
        refs_by_office[office_id] = (loc["id"], org["id"])
    return locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office, aff_counts_by_net


def _emit_practitioner_roles(
    offices_by_id: dict[str, dict[str, Any]],
    roles_by_pair: dict[tuple[str, str], dict[str, Any]],
    refs_by_office: dict[str, tuple[str, str]],
    role_counts_by_net: dict[str, int],
    handles_by_family: dict[str, gzip.GzipFile],
    digests_by_family: dict[str, Any],
    counts_by_family: dict[str, int],
) -> None:
    ordered_roles = sorted(
        (_hashed_id("role", prac_id, refs_by_office[office_id][0]), prac_id, office_id)
        for prac_id, office_id in roles_by_pair
        if office_id in refs_by_office
    )
    for role_id, prac_id, office_id in ordered_roles:
        loc_id, org_id = refs_by_office[office_id]
        role = _build_practitioner_role(
            role_id,
            prac_id,
            loc_id,
            org_id,
            offices_by_id[office_id],
            roles_by_pair[(prac_id, office_id)],
            role_counts_by_net,
        )
        if role is not None:
            _emit_resource(role, handles_by_family, digests_by_family, counts_by_family)


def write_normalized_families(
    normalized_dir: Path,
    offices_by_id: dict[str, dict[str, Any]],
    practitioners_by_id: dict[str, dict[str, Any]],
    roles_by_pair: dict[tuple[str, str], dict[str, Any]],
) -> HpsNormalizationSummary:
    """Write strictly sorted gzipped Plan-Net M5 NDJSON files with SHA-256 digests."""
    _directory(normalized_dir)
    require(bool(offices_by_id) and bool(practitioners_by_id), "hps_directory_empty_roster")

    locations_by_id, organizations_by_id, affiliations_by_id, refs_by_office, aff_counts_by_net = (
        _build_office_resources(offices_by_id)
    )
    role_counts_by_net: dict[str, int] = {}
    with_npi = sum(1 for state in practitioners_by_id.values() if state["npi"])
    counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
    digests_by_family = {family: hashlib.sha256() for family in RESOURCE_TYPES}
    temp_paths_by_family: dict[str, Path] = {}
    handles_by_family: dict[str, gzip.GzipFile] = {}
    try:
        _open_family_writers(normalized_dir, temp_paths_by_family, handles_by_family)
        for collection_by_id in (locations_by_id, organizations_by_id, affiliations_by_id):
            for resource_id in sorted(collection_by_id):
                _emit_resource(
                    collection_by_id.pop(resource_id), handles_by_family, digests_by_family, counts_by_family
                )
        for prac_id in sorted(practitioners_by_id):
            _emit_resource(
                _build_practitioner(prac_id, practitioners_by_id[prac_id]),
                handles_by_family,
                digests_by_family,
                counts_by_family,
            )
        _emit_practitioner_roles(
            offices_by_id,
            roles_by_pair,
            refs_by_office,
            role_counts_by_net,
            handles_by_family,
            digests_by_family,
            counts_by_family,
        )
        outputs_by_family = _commit_family_writers(
            normalized_dir, handles_by_family, temp_paths_by_family, counts_by_family, digests_by_family
        )
    finally:
        _close_remaining_writers(handles_by_family, temp_paths_by_family)

    return HpsNormalizationSummary(
        outputs_by_family=outputs_by_family,
        resource_counts=counts_by_family,
        total_offices=len(offices_by_id),
        total_practitioners=len(practitioners_by_id),
        practitioners_with_npi=with_npi,
        practitioners_without_npi=len(practitioners_by_id) - with_npi,
        network_role_counts=dict(sorted(role_counts_by_net.items())),
        network_affiliation_counts=dict(sorted(aff_counts_by_net.items())),
    )
