# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Willamette Dental offices and clinicians into deterministic Plan-Net M5 resources."""

from __future__ import annotations

import gzip
import hashlib
import os
import tempfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory
from process.willamette_dental_directory_contract import (
    GROUP_NETWORK_NAME,
    GROUP_NETWORK_ORG_ID,
    GROUP_NETWORK_SLUG,
    OHP_NETWORK_NAME,
    OHP_NETWORK_ORG_ID,
    OHP_NETWORK_SLUG,
    RESOURCE_TYPES,
    SPECIALTY_NUCC_BY_LABEL,
    require,
    split_languages,
)

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_SPECIALTY_SYSTEM = "urn:willamette-dental:specialty"

_PREFIX_TITLES = frozenset({"DR", "MR", "MS", "MRS", "MX"})
_CREDENTIALS = frozenset(
    {
        "BDS",
        "DDS",
        "DMD",
        "DMSC",
        "DDSC",
        "DSCD",
        "DO",
        "FACD",
        "FAGD",
        "FICD",
        "LD",
        "MAGD",
        "MBA",
        "MD",
        "MHA",
        "MPH",
        "MS",
        "MSC",
        "MSD",
        "MSCD",
        "PHD",
    }
)
_GENERATIONAL_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_DAY_ORDER = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


@dataclass(frozen=True)
class WillametteRosterRow:
    """One deduplicated clinician-at-office observation ready for NPI resolution and M5 output."""

    row_index: int
    office_id: str
    office_name: str
    office_url: str
    street: str
    city: str
    state: str
    postal_code: str
    phone: str
    provider_url: str
    provider_slug: str
    display_name: str
    npi_lookup_name: str
    specialty: str
    publisher_npi: str
    languages: tuple[str, ...]
    accepts_ohp: bool
    ohp_accepting_new_patients: bool | None


@dataclass(frozen=True)
class WillametteNormalizationSummary:
    """Accounting and per-family file checksums produced by deterministic M5 normalization."""

    total_offices: int
    ohp_offices: int
    clinician_office_pairs: int
    clinician_offices_with_npi: int
    clinician_offices_without_npi: int
    ohp_clinician_office_pairs: int
    npi_resolution_by_tier: dict[str, int]
    resource_counts: dict[str, int]
    outputs_by_family: dict[str, dict[str, Any]]


def _hashed_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256(":".join(parts).encode("utf-8")).hexdigest()[:32]
    return f"willamette-dental-{prefix}-{digest}"


def _location_id(office_id: str) -> str:
    return f"willamette-dental-loc-{office_id}"


def _clinic_org_id(office_id: str) -> str:
    return f"willamette-dental-clinic-{office_id}"


def _affiliation_id(office_id: str) -> str:
    return f"willamette-dental-aff-{office_id}"


def _office_display_name(raw_name: str) -> str:
    cleaned = " ".join((raw_name or "").split()).strip()
    if cleaned.lower().startswith("willamette dental"):
        return cleaned
    return f"Willamette Dental - {cleaned}"


def parse_person_name(raw_name: str) -> tuple[dict[str, object], str]:
    """Parse display name into FHIR HumanName and a credential-free lookup name for NPI matching."""
    cleaned = " ".join((raw_name or "").split()).strip()
    require(bool(cleaned), "willamette_dental_directory_name_invalid")

    comma_segments = [segment.strip() for segment in cleaned.split(",") if segment.strip()]
    base_name = comma_segments[0]
    trailing_suffixes: list[str] = []
    for segment in comma_segments[1:]:
        for token in segment.split():
            trailing_suffixes.append(token.strip(","))

    tokens = base_name.split()
    prefixes: list[str] = []
    while len(tokens) > 1 and tokens[0].rstrip(".").upper() in _PREFIX_TITLES:
        prefixes.append(tokens.pop(0))

    inline_suffixes: list[str] = []
    while len(tokens) > 1 and tokens[-1].rstrip(".").upper() in (_CREDENTIALS | _GENERATIONAL_SUFFIXES):
        inline_suffixes.insert(0, tokens.pop())

    all_suffixes = inline_suffixes + trailing_suffixes
    if len(tokens) >= 2:
        family = tokens[-1]
        given_tokens = tokens[:-1]
    else:
        family = tokens[0]
        given_tokens = []

    name_map: dict[str, object] = {"text": cleaned}
    if family:
        name_map["family"] = family
    if given_tokens:
        name_map["given"] = given_tokens
    if prefixes:
        name_map["prefix"] = prefixes
    if all_suffixes:
        name_map["suffix"] = all_suffixes

    lookup_tokens = [*given_tokens, family] if family else list(given_tokens)
    lookup_name = " ".join(tok for tok in lookup_tokens if tok)
    return name_map, lookup_name


def _network_organization(slug: str, org_id: str, display_name: str) -> dict[str, object]:
    return {
        "resourceType": "Organization",
        "id": org_id,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": "urn:willamette-dental:network-slug", "value": slug},
            {"system": "urn:willamette-dental:network-name", "value": display_name},
        ],
        "name": display_name,
    }


def _clinic_organization(office_map: dict[str, Any]) -> dict[str, object]:
    office_id = str(office_map["office_id"])
    return {
        "resourceType": "Organization",
        "id": _clinic_org_id(office_id),
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "prov"}]}],
        "identifier": [
            {"system": "urn:willamette-dental:office-id", "value": office_id},
            {"system": "urn:willamette-dental:office-slug", "value": str(office_map["slug"])},
        ],
        "name": _office_display_name(str(office_map["name"])),
    }


def _specialty_concepts(specialties: set[str]) -> list[dict[str, object]]:
    concepts: list[dict[str, object]] = []
    seen_nucc_codes: set[str] = set()
    for label in sorted(specialties):
        key = label.strip().lower()
        if not key:
            continue
        nucc_pair = SPECIALTY_NUCC_BY_LABEL.get(key)
        if nucc_pair is not None:
            nucc_code, display = nucc_pair
            if nucc_code in seen_nucc_codes:
                continue
            seen_nucc_codes.add(nucc_code)
            concepts.append(
                {
                    "coding": [
                        {"system": _NUCC_SYSTEM, "code": nucc_code, "display": display},
                        {"system": _SPECIALTY_SYSTEM, "code": label, "display": display},
                    ],
                    "text": display,
                }
            )
        else:
            concepts.append({"coding": [{"system": _SPECIALTY_SYSTEM, "code": label}], "text": label})
    return concepts


def _accepting_extension(org_id: str, is_accepting: bool) -> dict[str, object]:
    return {
        "url": _PLAN_NET + "newpatients",
        "extension": [
            {
                "url": "acceptingPatients",
                "valueCodeableConcept": {
                    "coding": [{"system": _ACCEPTING_CS, "code": "newpt" if is_accepting else "nopt"}]
                },
            },
            {
                "url": "fromNetwork",
                "valueReference": {"reference": f"Organization/{org_id}"},
            },
        ],
    }


def _build_location(office_map: dict[str, Any]) -> dict[str, object]:
    office_id = str(office_map["office_id"])
    location_map: dict[str, object] = {
        "resourceType": "Location",
        "id": _location_id(office_id),
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "status": "active",
        "name": _office_display_name(str(office_map["name"])),
        "identifier": [
            {"system": "urn:willamette-dental:office-id", "value": office_id},
            {"system": "urn:willamette-dental:office-slug", "value": str(office_map["slug"])},
        ],
        "address": {
            "line": [str(office_map["street"])],
            "city": str(office_map["city"]),
            "state": str(office_map["state"]),
            "postalCode": str(office_map["postal_code"]),
            "country": "US",
        },
        "managingOrganization": {"reference": f"Organization/{_clinic_org_id(office_id)}"},
    }
    telecom_entries: list[dict[str, str]] = []
    if office_map.get("phone"):
        telecom_entries.append({"system": "phone", "value": str(office_map["phone"])})
    if office_map.get("url"):
        telecom_entries.append({"system": "url", "value": str(office_map["url"])})
    if telecom_entries:
        location_map["telecom"] = telecom_entries
    lat = office_map.get("latitude")
    lon = office_map.get("longitude")
    if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
        location_map["position"] = {"longitude": float(lon), "latitude": float(lat)}
    hours = office_map.get("hours") or []
    if hours:
        days_by_window: dict[tuple[str, str], list[str]] = {}
        for entry in hours:
            days_by_window.setdefault((str(entry["opens"]), str(entry["closes"])), []).append(str(entry["day_code"]))
        hours_entries: list[dict[str, object]] = []
        for (opens, closes), days in sorted(days_by_window.items()):
            ordered_days = [day for day in _DAY_ORDER if day in days]
            if ordered_days:
                hours_entries.append(
                    {
                        "daysOfWeek": ordered_days,
                        "openingTime": opens,
                        "closingTime": closes,
                    }
                )
        if hours_entries:
            location_map["hoursOfOperation"] = hours_entries
    return location_map


def _build_affiliation(office_id: str, specialties: set[str], has_ohp: bool) -> dict[str, object]:
    network_ids = [GROUP_NETWORK_ORG_ID]
    if has_ohp:
        network_ids.append(OHP_NETWORK_ORG_ID)
    network_ids.sort()
    aff_map: dict[str, object] = {
        "resourceType": "OrganizationAffiliation",
        "id": _affiliation_id(office_id),
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{_clinic_org_id(office_id)}"},
        "location": [{"reference": f"Location/{_location_id(office_id)}"}],
        "network": [{"reference": f"Organization/{org_id}"} for org_id in network_ids],
    }
    if concepts := _specialty_concepts(specialties):
        aff_map["specialty"] = concepts
    return aff_map


def _build_practitioner(practitioner_id: str, state_by_field: dict[str, Any]) -> dict[str, object]:
    identifiers: list[dict[str, str]] = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for slug in sorted(state_by_field["slugs"]):
        identifiers.append({"system": "urn:willamette-dental:provider-slug", "value": slug})
    person_map: dict[str, object] = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "active": True,
        "identifier": identifiers,
        "name": [state_by_field["human_name"]],
    }
    if state_by_field["languages"]:
        person_map["communication"] = [{"text": lang} for lang in sorted(state_by_field["languages"])]
    return person_map


def _build_practitioner_role(practitioner_id: str, office_id: str, state_by_field: dict[str, Any]) -> dict[str, object]:
    network_ids = [GROUP_NETWORK_ORG_ID]
    if state_by_field["accepts_ohp"]:
        network_ids.append(OHP_NETWORK_ORG_ID)
    network_ids.sort()

    extensions: list[dict[str, object]] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": f"Organization/{org_id}"}}
        for org_id in network_ids
    ]
    ohp_accepting = state_by_field["ohp_accepting_new_patients"]
    if state_by_field["accepts_ohp"] and type(ohp_accepting) is bool:
        extensions.append(_accepting_extension(OHP_NETWORK_ORG_ID, ohp_accepting))

    role_map: dict[str, object] = {
        "resourceType": "PractitionerRole",
        "id": _hashed_id("role", practitioner_id, _location_id(office_id)),
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "active": True,
        "practitioner": {"reference": f"Practitioner/{practitioner_id}"},
        "organization": {"reference": f"Organization/{_clinic_org_id(office_id)}"},
        "location": [{"reference": f"Location/{_location_id(office_id)}"}],
        "extension": extensions,
    }
    if concepts := _specialty_concepts(state_by_field["specialties"]):
        role_map["specialty"] = concepts
    return role_map


def extract_roster_rows(snapshot: dict[str, Any]) -> tuple[WillametteRosterRow, ...]:
    """Flatten a captured Willamette Dental snapshot into deterministic clinician-office rows."""
    profiles_by_url = snapshot.get("profiles_by_url") or {}
    roster_entries: list[WillametteRosterRow] = []
    idx = 0
    for office_map in snapshot["offices"]:
        office_id = str(office_map["office_id"])
        for card in office_map["providers"]:
            idx += 1
            provider_url = str(card["url"])
            profile = profiles_by_url.get(provider_url) or {}
            publisher_npi = str(card.get("npi") or profile.get("npi") or "").strip()
            if publisher_npi and not is_valid_npi(publisher_npi):
                publisher_npi = ""
            _, lookup_name = parse_person_name(str(card["display_name"]))
            merged_languages = split_languages([*(card.get("languages") or ()), *(profile.get("languages") or ())])
            roster_entries.append(
                WillametteRosterRow(
                    row_index=idx,
                    office_id=office_id,
                    office_name=str(office_map["name"]),
                    office_url=str(office_map["url"]),
                    street=str(office_map["street"]),
                    city=str(office_map["city"]),
                    state=str(office_map["state"]),
                    postal_code=str(office_map["postal_code"]),
                    phone=str(office_map.get("phone") or ""),
                    provider_url=provider_url,
                    provider_slug=str(card["slug"]),
                    display_name=str(card["display_name"]),
                    npi_lookup_name=lookup_name,
                    specialty=str(card.get("specialty") or ""),
                    publisher_npi=publisher_npi,
                    languages=merged_languages,
                    accepts_ohp=bool(profile.get("accepts_ohp")),
                    ohp_accepting_new_patients=profile.get("ohp_accepting_new_patients"),
                )
            )
    return tuple(roster_entries)


def to_ameritas_resolution_entries(rows: tuple[WillametteRosterRow, ...]) -> list[dict[str, str]]:
    """Convert roster rows into the bounded schema accepted by Ameritas read-only dental NPI resolution."""
    return [
        {
            "ain": f"{row.row_index:06d}",
            "name": row.npi_lookup_name,
            "npi": row.publisher_npi,
            "stdAddress": row.street,
            "stdAddress2": "",
            "stdCity": row.city,
            "stdState": row.state,
            "stdZip": row.postal_code[:5],
            "gender": "",
            "phone": "",
        }
        for row in rows
    ]


def _write_gzip_ndjson(path: Path, resources: list[dict[str, object]]) -> dict[str, Any]:
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".wd-m5-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as raw_out:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz_out:
                for resource in resources:
                    gz_out.write((canonical_json(resource) + "\n").encode("utf-8"))
            raw_out.flush()
            os.fsync(raw_out.fileno())
            os.fchmod(raw_out.fileno(), 0o640)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        "file": path.name,
        "count": len(resources),
        "bytes": path.stat().st_size,
        "sha256": digest,
    }


def _merge_practitioner(
    practitioners_by_id: dict[str, dict[str, Any]], practitioner_id: str, row: WillametteRosterRow, npi: str
) -> None:
    human_name, _ = parse_person_name(row.display_name)
    existing = practitioners_by_id.get(practitioner_id)
    if existing is None:
        practitioners_by_id[practitioner_id] = {
            "npi": npi,
            "display_name": row.display_name,
            "human_name": human_name,
            "slugs": {row.provider_slug},
            "languages": set(row.languages),
        }
        return
    existing["slugs"].add(row.provider_slug)
    existing["languages"].update(row.languages)
    if len(row.display_name) > len(existing["display_name"]):
        existing["display_name"] = row.display_name
        existing["human_name"] = human_name


def _merge_role(
    roles_by_key: dict[tuple[str, str], dict[str, Any]], practitioner_id: str, row: WillametteRosterRow
) -> None:
    role_state = roles_by_key.setdefault(
        (practitioner_id, row.office_id),
        {
            "specialties": set(),
            "accepts_ohp": False,
            "ohp_accepting_new_patients": None,
        },
    )
    if row.specialty:
        role_state["specialties"].add(row.specialty)
    if row.accepts_ohp:
        role_state["accepts_ohp"] = True
        if row.ohp_accepting_new_patients is True:
            role_state["ohp_accepting_new_patients"] = True
        elif row.ohp_accepting_new_patients is False and role_state["ohp_accepting_new_patients"] is None:
            role_state["ohp_accepting_new_patients"] = False


def _accumulate_roster(
    offices: list[dict[str, Any]],
    roster_entries: tuple[WillametteRosterRow, ...],
    resolutions_by_row: dict[int, tuple[str | None, str]],
) -> tuple[
    dict[str, set[str]], set[str], dict[str, dict[str, Any]], dict[tuple[str, str], dict[str, Any]], dict[str, Any]
]:
    specialties_by_office: dict[str, set[str]] = {str(office["office_id"]): set() for office in offices}
    ohp_offices: set[str] = set()
    practitioners_by_id: dict[str, dict[str, Any]] = {}
    roles_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    tier_counts: Counter[str] = Counter()
    with_npi_count = 0
    without_npi_count = 0
    ohp_pair_count = 0

    for entry in roster_entries:
        resolved_npi, tier = resolutions_by_row.get(entry.row_index, (entry.publisher_npi or None, "unmatched"))
        valid_npi = resolved_npi if resolved_npi and is_valid_npi(resolved_npi) else ""
        tier_counts[tier if valid_npi else ("unmatched" if tier == "tier_0_publisher_npi" else tier)] += 1
        if valid_npi:
            with_npi_count += 1
            practitioner_id = f"willamette-dental-npi-{valid_npi}"
        else:
            without_npi_count += 1
            practitioner_id = _hashed_id("prac", entry.npi_lookup_name.upper(), entry.specialty.upper())

        if entry.specialty:
            specialties_by_office[entry.office_id].add(entry.specialty)
        if entry.accepts_ohp:
            ohp_offices.add(entry.office_id)
            ohp_pair_count += 1

        _merge_practitioner(practitioners_by_id, practitioner_id, entry, valid_npi)
        _merge_role(roles_by_key, practitioner_id, entry)

    stats_by_name = {
        "total_offices": len(offices),
        "ohp_offices": len(ohp_offices),
        "clinician_office_pairs": len(roster_entries),
        "clinician_offices_with_npi": with_npi_count,
        "clinician_offices_without_npi": without_npi_count,
        "ohp_clinician_office_pairs": ohp_pair_count,
        "npi_resolution_by_tier": dict(sorted(tier_counts.items())),
    }
    return specialties_by_office, ohp_offices, practitioners_by_id, roles_by_key, stats_by_name


def build_normalized_resources(
    snapshot: dict[str, Any],
    roster_entries: tuple[WillametteRosterRow, ...],
    resolutions_by_row: dict[int, tuple[str | None, str]],
) -> tuple[dict[str, list[dict[str, object]]], dict[str, Any]]:
    """Build deterministically sorted Plan-Net M5 resource families from snapshot and resolved NPIs."""
    offices = snapshot["offices"]
    require(len(offices) > 0 and len(roster_entries) > 0, "willamette_dental_directory_empty_roster")
    specialties_by_office, ohp_offices, practitioners_by_id, roles_by_key, stats_by_name = _accumulate_roster(
        offices, roster_entries, resolutions_by_row
    )
    organizations: list[dict[str, object]] = [
        _network_organization(GROUP_NETWORK_SLUG, GROUP_NETWORK_ORG_ID, GROUP_NETWORK_NAME),
    ]
    if ohp_offices:
        organizations.append(_network_organization(OHP_NETWORK_SLUG, OHP_NETWORK_ORG_ID, OHP_NETWORK_NAME))
    organizations.extend(_clinic_organization(office_map) for office_map in offices)

    locations = [_build_location(office_map) for office_map in offices]
    affiliations = [
        _build_affiliation(
            str(office_map["office_id"]),
            specialties_by_office[str(office_map["office_id"])],
            str(office_map["office_id"]) in ohp_offices,
        )
        for office_map in offices
    ]
    practitioners = [
        _build_practitioner(practitioner_id, state) for practitioner_id, state in practitioners_by_id.items()
    ]
    roles = [
        _build_practitioner_role(practitioner_id, office_id, state)
        for (practitioner_id, office_id), state in roles_by_key.items()
    ]
    resources_by_family: dict[str, list[dict[str, object]]] = {
        "Location": sorted(locations, key=lambda entry: str(entry["id"])),
        "Organization": sorted(organizations, key=lambda entry: str(entry["id"])),
        "OrganizationAffiliation": sorted(affiliations, key=lambda entry: str(entry["id"])),
        "Practitioner": sorted(practitioners, key=lambda entry: str(entry["id"])),
        "PractitionerRole": sorted(roles, key=lambda entry: str(entry["id"])),
    }
    return resources_by_family, stats_by_name


def write_normalized_families(
    normalized_dir: Path,
    snapshot: dict[str, Any],
    roster_entries: tuple[WillametteRosterRow, ...],
    resolutions_by_row: dict[int, tuple[str | None, str]],
) -> WillametteNormalizationSummary:
    """Write sorted gzipped Plan-Net M5 NDJSON files and return exact family accounting."""
    resources_by_family, stats_by_name = build_normalized_resources(snapshot, roster_entries, resolutions_by_row)
    outputs_by_family: dict[str, dict[str, Any]] = {}
    counts_by_family: dict[str, int] = {}
    for family in RESOURCE_TYPES:
        entries = resources_by_family[family]
        outputs_by_family[family] = _write_gzip_ndjson(normalized_dir / f"{family}.ndjson.gz", entries)
        counts_by_family[family] = len(entries)
    return WillametteNormalizationSummary(
        total_offices=stats_by_name["total_offices"],
        ohp_offices=stats_by_name["ohp_offices"],
        clinician_office_pairs=stats_by_name["clinician_office_pairs"],
        clinician_offices_with_npi=stats_by_name["clinician_offices_with_npi"],
        clinician_offices_without_npi=stats_by_name["clinician_offices_without_npi"],
        ohp_clinician_office_pairs=stats_by_name["ohp_clinician_office_pairs"],
        npi_resolution_by_tier=stats_by_name["npi_resolution_by_tier"],
        resource_counts=counts_by_family,
        outputs_by_family=outputs_by_family,
    )
