# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize deduplicated Principal Dental directory cards into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter
from dataclasses import dataclass

from process.principal_directory_contract import (
    NETWORK_NAME_BY_SLUG,
    NETWORK_ORG_ID_BY_SLUG,
    NETWORK_SPECS,
    RESOURCE_TYPES,
    SPECIALTY_NUCC_BY_LABEL,
    PrincipalDsoMember,
    PrincipalProviderCard,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_SPECIALTY_SYSTEM = "urn:principal:specialty"
_ID_SAFE_RE = re.compile(r"[A-Za-z0-9.-]{1,48}")
_GENDER_BY_LABEL = {
    "m": "male",
    "male": "male",
    "f": "female",
    "female": "female",
    "non-binary": "other",
    "non-bin": "other",
    "nonbinary": "other",
    "other": "other",
}
_CREDENTIALS = frozenset(
    {
        "DDS",
        "DMD",
        "BDS",
        "MD",
        "DO",
        "MS",
        "MSD",
        "MSCD",
        "MPH",
        "PHD",
        "FAGD",
        "FACD",
        "FICD",
        "MAGD",
        "DDSC",
        "DMSC",
        "MBA",
        "MHA",
    }
)
_GENERATIONAL_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})


@dataclass(frozen=True)
class PrincipalNormalizedBundle:
    """Sorted normalized M5 resource families and exact normalization accounting."""

    resources_by_family: dict[str, tuple[dict, ...]]
    counts_by_family: dict[str, int]
    network_counts_by_org: dict[str, dict[str, int | str]]
    stats_by_name: dict[str, int]


def _stable_suffix(raw_id: str) -> str:
    cleaned = str(raw_id or "").strip()
    if _ID_SAFE_RE.fullmatch(cleaned):
        return cleaned
    return hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:40]


def _hashed_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256(":".join(parts).encode("utf-8")).hexdigest()[:40]
    return f"principal-{prefix}-{digest}"


def _location_id(location_id: str) -> str:
    return f"principal-loc-{_stable_suffix(location_id)}"


def _practice_org_id(practice_name: str, location_id: str) -> str:
    return _hashed_id("org", practice_name.upper().strip(), location_id)


def _prefer_text(current: str, incoming: str) -> str:
    if not incoming:
        return current
    if not current or len(incoming) > len(current):
        return incoming
    return current


def _network_organization(slug: str, org_id: str, display_name: str) -> dict:
    return {
        "resourceType": "Organization",
        "id": org_id,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": "urn:principal:network-slug", "value": slug},
            {"system": "urn:principal:network-name", "value": display_name},
        ],
        "name": display_name,
    }


def _practice_organization(org_id: str, practice_name: str, location_id: str) -> dict:
    return {
        "resourceType": "Organization",
        "id": org_id,
        "active": True,
        "identifier": [{"system": "urn:principal:dso-location-id", "value": location_id}],
        "name": practice_name,
    }


def _parse_person_name(raw_name: str) -> dict:
    cleaned = " ".join((raw_name or "").split()).strip()
    require(bool(cleaned), "principal_normalization_name_invalid")
    suffixes: list[str] = []
    if "," in cleaned:
        comma_parts = cleaned.split(",", 1)
        family = comma_parts[0].strip()
        right_tokens = comma_parts[1].strip().split()
        while right_tokens and right_tokens[-1].rstrip(".").upper() in _CREDENTIALS:
            suffixes.insert(0, right_tokens.pop())
        while right_tokens and right_tokens[-1].rstrip(".").upper() in _GENERATIONAL_SUFFIXES:
            suffixes.insert(0, right_tokens.pop())
        given_tokens = right_tokens
    else:
        tokens = cleaned.split()
        while len(tokens) > 1 and tokens[-1].rstrip(".").upper() in _CREDENTIALS:
            suffixes.insert(0, tokens.pop())
        while len(tokens) > 1 and tokens[-1].rstrip(".").upper() in _GENERATIONAL_SUFFIXES:
            suffixes.insert(0, tokens.pop())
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
    if suffixes:
        name_map["suffix"] = suffixes
    return name_map


def _specialty_concepts(specialties: set[str]) -> list[dict]:
    concepts: list[dict] = []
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


def _accepting_extension(org_id: str, is_accepting: bool) -> dict:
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


def _build_location(loc_id: str, state_by_field: dict) -> dict:
    address_map: dict[str, object] = {
        "line": list(state_by_field["address_lines"]),
        "city": state_by_field["city"],
        "state": state_by_field["state"],
        "postalCode": state_by_field["postal_code"],
    }
    location_map: dict[str, object] = {
        "resourceType": "Location",
        "id": loc_id,
        "status": "active",
        "identifier": [{"system": "urn:principal:location-id", "value": state_by_field["raw_location_id"]}],
        "address": address_map,
    }
    if state_by_field["name"]:
        location_map["name"] = state_by_field["name"]
    if state_by_field["phone"]:
        location_map["telecom"] = [{"system": "phone", "value": state_by_field["phone"]}]
    if type(state_by_field["handicap_accessible"]) is bool:
        location_map["extension"] = [
            {"url": "urn:principal:handicap-accessible", "valueBoolean": state_by_field["handicap_accessible"]}
        ]
    return location_map


def _build_practitioner(practitioner_id: str, state_by_field: dict) -> dict:
    identifiers: list[dict[str, str]] = []
    if state_by_field["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state_by_field["npi"]})
    for prov_id in sorted(state_by_field["pfg_prov_ids"]):
        identifiers.append({"system": "urn:principal:provider-id", "value": prov_id})
    for dso_id in sorted(state_by_field["dso_member_ids"]):
        identifiers.append({"system": "urn:principal:dso-member-id", "value": dso_id})
    person_map: dict[str, object] = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "active": True,
        "identifier": identifiers,
        "name": [_parse_person_name(state_by_field["display_name"])],
    }
    if state_by_field["gender"]:
        person_map["gender"] = state_by_field["gender"]
    if state_by_field["languages"]:
        person_map["communication"] = [{"text": lang} for lang in sorted(state_by_field["languages"])]
    return person_map


def _build_practitioner_role(practitioner_id: str, loc_id: str, state_by_field: dict) -> dict:
    org_ids = sorted(NETWORK_ORG_ID_BY_SLUG[slug] for slug in state_by_field["accepting_by_slug"])
    extensions: list[dict] = [
        {"url": _PLAN_NET + "network-reference", "valueReference": {"reference": f"Organization/{org_id}"}}
        for org_id in org_ids
    ]
    for slug in sorted(state_by_field["accepting_by_slug"]):
        org_id = NETWORK_ORG_ID_BY_SLUG[slug]
        extensions.append(_accepting_extension(org_id, state_by_field["accepting_by_slug"][slug]))
    role_map: dict[str, object] = {
        "resourceType": "PractitionerRole",
        "id": _hashed_id("role", practitioner_id, loc_id),
        "active": True,
        "practitioner": {"reference": f"Practitioner/{practitioner_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "extension": extensions,
    }
    if state_by_field["organization_id"]:
        role_map["organization"] = {"reference": f"Organization/{state_by_field['organization_id']}"}
    if concepts := _specialty_concepts(state_by_field["specialties"]):
        role_map["specialty"] = concepts
    return role_map


def _build_affiliation(practice_org_id: str, loc_id: str, slugs: set[str]) -> dict:
    org_ids = sorted(NETWORK_ORG_ID_BY_SLUG[slug] for slug in slugs)
    return {
        "resourceType": "OrganizationAffiliation",
        "id": _hashed_id("aff", practice_org_id, loc_id),
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{practice_org_id}"},
        "location": [{"reference": f"Location/{loc_id}"}],
        "network": [{"reference": f"Organization/{org_id}"} for org_id in org_ids],
    }


@dataclass(frozen=True)
class _ClinicianObservation:
    """Normalized clinician observation extracted from either an individual or DSO card."""

    display_name: str
    specialties: tuple[str, ...]
    gender_raw: str
    languages: tuple[str, ...]
    raw_npi: str
    pfg_prov_id: str | None = None
    dso_member_id: str | None = None
    practice_org_id: str = ""


class _PrincipalAccumulator:
    """Collect deduplicated Principal M5 resources and network counters."""

    def __init__(self):
        self.active_slugs: set[str] = set()
        self.locations_by_id: dict[str, dict] = {}
        self.practices_by_id: dict[str, tuple[str, str]] = {}
        self.affiliations_by_key: dict[tuple[str, str], set[str]] = {}
        self.practitioners_by_id: dict[str, dict] = {}
        self.roles_by_key: dict[tuple[str, str], dict] = {}
        self.trackers_by_slug: dict[str, dict[str, set]] = {}
        self.stats_by_name: Counter[str] = Counter()

    def record_location(self, card: PrincipalProviderCard) -> str:
        """Upsert one deduplicated practice location."""
        loc_id = _location_id(card.location_id)
        existing = self.locations_by_id.get(loc_id)
        dso_name = card.display_name if card.is_dso else ""
        if existing is None:
            self.locations_by_id[loc_id] = {
                "raw_location_id": card.location_id,
                "name": dso_name,
                "address_lines": card.address_lines,
                "city": card.city,
                "state": card.state,
                "postal_code": card.postal_code,
                "phone": card.phone,
                "handicap_accessible": card.handicap_accessible,
            }
        else:
            existing["name"] = _prefer_text(existing["name"], dso_name)
            existing["phone"] = _prefer_text(existing["phone"], card.phone)
            if existing["handicap_accessible"] is None and card.handicap_accessible is not None:
                existing["handicap_accessible"] = card.handicap_accessible
        return loc_id

    def _resolve_npi(self, raw_npi: str) -> str | None:
        if not raw_npi:
            self.stats_by_name["npi_missing"] += 1
            return None
        if len(raw_npi) == 10 and is_valid_npi(raw_npi):
            self.stats_by_name["npi_valid"] += 1
            return raw_npi
        self.stats_by_name["npi_invalid"] += 1
        return None

    def record_clinician(
        self,
        loc_id: str,
        clinician: _ClinicianObservation,
        accepting_by_slug: dict[str, bool],
    ) -> None:
        """Upsert one clinician Practitioner and PractitionerRole across active networks."""
        valid_npi = self._resolve_npi(clinician.raw_npi)
        if valid_npi is not None:
            practitioner_id = f"principal-npi-{valid_npi}"
        elif clinician.dso_member_id is not None:
            practitioner_id = f"principal-dso-{_stable_suffix(clinician.dso_member_id)}"
        else:
            practitioner_id = f"principal-prov-{_stable_suffix(clinician.pfg_prov_id or '')}"
        prac_state = self.practitioners_by_id.setdefault(
            practitioner_id,
            {
                "npi": valid_npi,
                "pfg_prov_ids": set(),
                "dso_member_ids": set(),
                "display_name": "",
                "gender": "",
                "languages": set(),
            },
        )
        prac_state["display_name"] = _prefer_text(prac_state["display_name"], clinician.display_name)
        if clinician.pfg_prov_id:
            prac_state["pfg_prov_ids"].add(clinician.pfg_prov_id)
        if clinician.dso_member_id:
            prac_state["dso_member_ids"].add(clinician.dso_member_id)
        mapped_gender = _GENDER_BY_LABEL.get(clinician.gender_raw.strip().lower(), "")
        if mapped_gender and not prac_state["gender"]:
            prac_state["gender"] = mapped_gender
        prac_state["languages"].update(clinician.languages)

        role_state = self.roles_by_key.setdefault(
            (practitioner_id, loc_id),
            {"accepting_by_slug": {}, "specialties": set(), "organization_id": ""},
        )
        role_state["specialties"].update(clinician.specialties)
        if clinician.practice_org_id and not role_state["organization_id"]:
            role_state["organization_id"] = clinician.practice_org_id
        for slug, is_accepting in accepting_by_slug.items():
            self.active_slugs.add(slug)
            prev = role_state["accepting_by_slug"].get(slug, False)
            role_state["accepting_by_slug"][slug] = prev or is_accepting
            tracker = self.trackers_by_slug.setdefault(
                slug, {"locations": set(), "practitioners": set(), "roles": set()}
            )
            tracker["locations"].add(loc_id)
            tracker["practitioners"].add(practitioner_id)
            tracker["roles"].add((practitioner_id, loc_id))

    def ingest_card(self, card: PrincipalProviderCard) -> None:
        """Ingest one regular or DSO rollup card."""
        self.stats_by_name["cards_seen"] += 1
        accepting_by_slug = card.flags.active_network_accepting()
        if not accepting_by_slug:
            self.stats_by_name["cards_without_active_network"] += 1
            return
        loc_id = self.record_location(card)
        if card.is_dso:
            self.stats_by_name["dso_cards_seen"] += 1
            org_id = _practice_org_id(card.display_name, card.location_id)
            self.practices_by_id.setdefault(org_id, (card.display_name, card.location_id))
            aff_slugs = self.affiliations_by_key.setdefault((org_id, loc_id), set())
            aff_slugs.update(accepting_by_slug)
            for member in card.dso_members:
                self._ingest_dso_member(member, loc_id, org_id, accepting_by_slug)
        else:
            self.stats_by_name["individual_cards_seen"] += 1
            self.record_clinician(
                loc_id,
                _ClinicianObservation(
                    display_name=card.display_name,
                    specialties=card.specialties,
                    gender_raw=card.gender,
                    languages=card.languages,
                    raw_npi=card.npi,
                    pfg_prov_id=card.pfg_prov_id,
                ),
                accepting_by_slug,
            )

    def _ingest_dso_member(
        self,
        member: PrincipalDsoMember,
        loc_id: str,
        org_id: str,
        accepting_by_slug: dict[str, bool],
    ) -> None:
        self.stats_by_name["dso_members_seen"] += 1
        self.record_clinician(
            loc_id,
            _ClinicianObservation(
                display_name=member.display_name,
                specialties=member.specialties,
                gender_raw=member.gender,
                languages=member.languages,
                raw_npi=member.npi,
                dso_member_id=member.dso_member_id,
                practice_org_id=org_id,
            ),
            accepting_by_slug,
        )


def _build_network_counts(acc: _PrincipalAccumulator) -> dict[str, dict[str, int | str]]:
    counts_by_org: dict[str, dict[str, int | str]] = {}
    for slug, org_id, display_name in NETWORK_SPECS:
        tracker = acc.trackers_by_slug.get(slug)
        if not tracker:
            continue
        counts_by_org[org_id] = {
            "network_slug": slug,
            "network_name": display_name,
            "locations": len(tracker["locations"]),
            "practitioners": len(tracker["practitioners"]),
            "practitioner_roles": len(tracker["roles"]),
        }
    return counts_by_org


def normalize_principal_cards(cards_by_key: dict[tuple[str, str], PrincipalProviderCard]) -> PrincipalNormalizedBundle:
    """Build deterministic sorted M5 FHIR resources from deduplicated captured cards."""
    acc = _PrincipalAccumulator()
    for card_key in sorted(cards_by_key):
        acc.ingest_card(cards_by_key[card_key])

    network_orgs = [
        _network_organization(slug, org_id, NETWORK_NAME_BY_SLUG[slug])
        for slug, org_id, _display in NETWORK_SPECS
        if slug in acc.active_slugs
    ]
    practice_orgs = [
        _practice_organization(org_id, practice_name, raw_loc_id)
        for org_id, (practice_name, raw_loc_id) in acc.practices_by_id.items()
    ]
    all_orgs = tuple(sorted([*network_orgs, *practice_orgs], key=lambda entry: entry["id"]))
    locations = tuple(_build_location(loc_id, acc.locations_by_id[loc_id]) for loc_id in sorted(acc.locations_by_id))
    affiliations = tuple(
        sorted(
            (_build_affiliation(org_id, loc_id, slugs) for (org_id, loc_id), slugs in acc.affiliations_by_key.items()),
            key=lambda entry: entry["id"],
        )
    )
    practitioners = tuple(
        _build_practitioner(prac_id, acc.practitioners_by_id[prac_id]) for prac_id in sorted(acc.practitioners_by_id)
    )
    roles = tuple(
        sorted(
            (
                _build_practitioner_role(prac_id, loc_id, state_by_field)
                for (prac_id, loc_id), state_by_field in acc.roles_by_key.items()
            ),
            key=lambda entry: entry["id"],
        )
    )
    resources_by_family = {
        "Location": locations,
        "Organization": all_orgs,
        "OrganizationAffiliation": affiliations,
        "Practitioner": practitioners,
        "PractitionerRole": roles,
    }
    return PrincipalNormalizedBundle(
        resources_by_family=resources_by_family,
        counts_by_family={family: len(resources_by_family[family]) for family in RESOURCE_TYPES},
        network_counts_by_org=_build_network_counts(acc),
        stats_by_name=dict(sorted(acc.stats_by_name.items())),
    )
