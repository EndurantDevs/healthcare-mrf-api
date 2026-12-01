# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize retained Sun Life dental rows into canonical Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.sunlife_dental_directory_contract import (
    NETWORK_BY_PLAN,
    SPECIALTY_NUCC_BY_CODE,
    require,
)
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WHITESPACE_RE = re.compile(r"\s+")
_LANGUAGE_SPLIT_RE = re.compile(r"[,;/|]+|\s+")
_GENDER_MAP = {"m": "male", "male": "male", "f": "female", "female": "female"}


def clean_text(raw_value) -> str:
    """Trim and normalize ASCII control characters and repeated whitespace."""
    if raw_value is None:
        return ""
    require(isinstance(raw_value, str) and len(raw_value) <= 2048, "sunlife_dental_text_invalid")
    cleaned = _CONTROL_CHARS_RE.sub(" ", raw_value)
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def _prefer_text(current: str, incoming: str) -> str:
    if not incoming:
        return current
    if not current or (len(incoming), incoming) > (len(current), current):
        return incoming
    return current


def _stable_id(prefix: str, *parts: str) -> str:
    digest = hashlib.sha256(canonical_json(list(parts)).encode()).hexdigest()[:40]
    return f"{prefix}-{digest}"


def _parse_coordinate(raw_value, limit: float) -> float | None:
    text = clean_text(raw_value) if isinstance(raw_value, str) else raw_value
    if text in (None, ""):
        return None
    try:
        numeric = float(text)
    except ValueError, TypeError:
        return None
    if not math.isfinite(numeric) or abs(numeric) > limit:
        return None
    return numeric


def _parse_languages(raw_languages: str) -> tuple[str, ...]:
    if not raw_languages:
        return ()
    tokens = [token.strip() for token in _LANGUAGE_SPLIT_RE.split(raw_languages) if token.strip()]
    language_names = []
    for token in tokens:
        if len(token) >= 2:
            language_names.append(token.title())
    return tuple(sorted(set(language_names)))


def _parse_flag(raw_flag: str) -> bool | None:
    upper = raw_flag.upper()
    if upper == "Y":
        return True
    if upper == "N":
        return False
    return None


def _location_key(row: dict) -> tuple[str, str, str, str, str] | None:
    addr1 = clean_text(row.get("addr1"))
    addr2 = clean_text(row.get("addr2"))
    city = clean_text(row.get("city"))
    state = clean_text(row.get("state")).upper()
    postal = clean_text(row.get("zip"))
    zip5 = postal[:5]
    if not (addr1 or city or state or zip5):
        return None
    return (addr1.upper(), addr2.upper(), city.upper(), state, zip5)


def _network_organization(plan_number: str) -> dict:
    spec = NETWORK_BY_PLAN[plan_number]
    return {
        "resourceType": "Organization",
        "id": spec.org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": "urn:sunlife-dental:network-number", "value": spec.plan_number},
            {"system": "urn:sunlife-dental:plan-type", "value": spec.plan_type},
        ],
        "name": spec.display_name,
        "alias": list(spec.aliases),
    }


def _practice_organization(practice_org_id: str, name: str) -> dict:
    return {
        "resourceType": "Organization",
        "id": practice_org_id,
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "prov"}]}],
        "name": name,
    }


def _build_location(location_id: str, state: dict) -> dict:
    address_map = {}
    lines = [part for part in (state["addr1"], state["addr2"]) if part]
    if lines:
        address_map["line"] = lines
    for key, fhir_key in (("city", "city"), ("state", "state"), ("postal", "postalCode")):
        if state[key]:
            address_map[fhir_key] = state[key]
    location_map = {
        "resourceType": "Location",
        "id": location_id,
        "status": "active",
        "address": address_map,
    }
    if state["facility_numbers"]:
        location_map["identifier"] = [
            {"system": "urn:sunlife-dental:facility-number", "value": number}
            for number in sorted(state["facility_numbers"])
        ]
    if state["name"]:
        location_map["name"] = state["name"]
    telecom_entries = []
    if state["phone"]:
        telecom_entries.append({"system": "phone", "value": state["phone"]})
    if state["email"]:
        telecom_entries.append({"system": "email", "value": state["email"]})
    if telecom_entries:
        location_map["telecom"] = telecom_entries
    if state["position"] is not None:
        location_map["position"] = state["position"]
    extensions = []
    if state["accessible"] is not None:
        extensions.append({"url": "urn:sunlife-dental:handicap-accessible", "valueBoolean": state["accessible"]})
    if state["extended_hours"] is not None:
        extensions.append({"url": "urn:sunlife-dental:extended-hours", "valueBoolean": state["extended_hours"]})
    if extensions:
        location_map["extension"] = extensions
    return location_map


def _build_practitioner(practitioner_id: str, state: dict) -> dict:
    identifiers = []
    if state["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state["npi"]})
    elif state["dentist_id"]:
        identifiers.append({"system": "urn:sunlife-dental:dentist-id", "value": state["dentist_id"]})
    resource_map = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "active": True,
        "identifier": identifiers,
    }
    name_map = {}
    if state["lname"]:
        name_map["family"] = state["lname"]
    given_names = [part for part in (state["fname"], state["mname"]) if part]
    if given_names:
        name_map["given"] = given_names
    if state["suffix"]:
        name_map["suffix"] = [state["suffix"]]
    if name_map:
        resource_map["name"] = [name_map]
    if state["gender"]:
        resource_map["gender"] = state["gender"]
    if state["languages"]:
        resource_map["communication"] = [{"text": language} for language in sorted(state["languages"])]
    if state["licenses"]:
        resource_map["qualification"] = [
            {
                "identifier": [{"system": f"urn:sunlife-dental:state-license:{lic_state}", "value": lic_number}],
                "code": {"text": f"{lic_state} Dental License"},
            }
            for lic_state, lic_number in sorted(state["licenses"])
        ]
    return resource_map


def _accepting_extension(org_id: str, accepting: bool) -> dict:
    code = "newpt" if accepting else "nopt"
    return {
        "url": _PLAN_NET + "newpatients",
        "extension": [
            {
                "url": "acceptingPatients",
                "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": code}]},
            },
            {
                "url": "fromNetwork",
                "valueReference": {"reference": f"Organization/{org_id}"},
            },
        ],
    }


def _specialty_concepts(specialties: set[tuple[str, str]]) -> list[dict]:
    concepts = []
    for code, label in sorted(specialties):
        codings = []
        if code in SPECIALTY_NUCC_BY_CODE:
            nucc_code, nucc_display = SPECIALTY_NUCC_BY_CODE[code]
            codings.append({"system": _NUCC_SYSTEM, "code": nucc_code, "display": nucc_display})
        if code:
            codings.append({"system": "urn:sunlife-dental:specialty", "code": code, "display": label or code})
        concept_map = {"coding": codings}
        if label:
            concept_map["text"] = label
        if codings or label:
            concepts.append(concept_map)
    return concepts


def _build_practitioner_role(practitioner_id: str, location_id: str, state: dict) -> dict:
    role_id = _stable_id("sunlife-role", practitioner_id, location_id)
    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{NETWORK_BY_PLAN[plan_no].org_id}"},
        }
        for plan_no in sorted(state["plans"])
    ]
    for plan_no in sorted(state["accepting"]):
        extensions.append(_accepting_extension(NETWORK_BY_PLAN[plan_no].org_id, state["accepting"][plan_no]))
    if state["sba"]:
        extensions.append({"url": "urn:sunlife-dental:sba", "valueBoolean": True})
    role_map = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{practitioner_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "extension": extensions,
    }
    if len(state["practices"]) == 1:
        practice_org_id = next(iter(state["practices"]))
        role_map["organization"] = {"reference": f"Organization/{practice_org_id}"}
    specialties = _specialty_concepts(state["specialties"])
    if specialties:
        role_map["specialty"] = specialties
    return role_map


def _build_affiliation(practice_org_id: str, location_id: str, plans: set[str]) -> dict:
    aff_id = _stable_id("sunlife-aff", practice_org_id, location_id)
    return {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{practice_org_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "network": [{"reference": f"Organization/{NETWORK_BY_PLAN[plan_no].org_id}"} for plan_no in sorted(plans)],
    }


class SunLifeNormalizationAccumulator:
    """Compact streaming accumulator for Sun Life dental M5 resources."""

    def __init__(self):
        self.active_plans: set[str] = set()
        self.locations: dict[str, dict] = {}
        self.practices: dict[str, str] = {}
        self.affiliations: dict[tuple[str, str], set[str]] = {}
        self.practitioners: dict[str, dict] = {}
        self.roles: dict[tuple[str, str], dict] = {}
        self.plan_trackers: dict[str, dict[str, set]] = {}
        self.stats: Counter[str] = Counter()

    def _resolve_practitioner_id(self, row: dict) -> tuple[str | None, str | None, str]:
        raw_npi = clean_text(row.get("npi"))
        dentist_id = clean_text(row.get("dentistId"))
        if raw_npi and len(raw_npi) == 10 and is_valid_npi(raw_npi):
            self.stats["npi_valid"] += 1
            return f"sunlife-npi-{raw_npi}", raw_npi, dentist_id
        if raw_npi:
            self.stats["npi_invalid"] += 1
        else:
            self.stats["npi_missing"] += 1
        if dentist_id:
            return _stable_id("sunlife-dentist", dentist_id), None, dentist_id
        self.stats["rows_skipped_no_identity"] += 1
        return None, None, ""

    def _record_location(self, loc_key: tuple[str, str, str, str, str], dentist_record: dict) -> str:
        location_id = _stable_id("sunlife-loc", *loc_key)
        loc_by_field = self.locations.get(location_id)
        if loc_by_field is None:
            loc_by_field = {
                "addr1": clean_text(dentist_record.get("addr1")),
                "addr2": clean_text(dentist_record.get("addr2")),
                "city": clean_text(dentist_record.get("city")),
                "state": loc_key[3],
                "postal": clean_text(dentist_record.get("zip")),
                "name": "",
                "phone": "",
                "email": "",
                "position": None,
                "accessible": None,
                "extended_hours": None,
                "facility_numbers": set(),
            }
            self.locations[location_id] = loc_by_field
        loc_by_field["name"] = _prefer_text(loc_by_field["name"], clean_text(dentist_record.get("facilityName")))
        loc_by_field["phone"] = _prefer_text(loc_by_field["phone"], clean_text(dentist_record.get("phone")))
        loc_by_field["email"] = _prefer_text(loc_by_field["email"], clean_text(dentist_record.get("email")))
        if loc_by_field["position"] is None:
            lat = _parse_coordinate(dentist_record.get("latitude"), 90.0)
            lon = _parse_coordinate(dentist_record.get("longitude"), 180.0)
            if lat is not None and lon is not None and (lat != 0.0 or lon != 0.0):
                loc_by_field["position"] = {"latitude": lat, "longitude": lon}
        accessible = _parse_flag(clean_text(dentist_record.get("accessFlag")))
        if accessible is not None:
            loc_by_field["accessible"] = (
                accessible if loc_by_field["accessible"] is None else (loc_by_field["accessible"] or accessible)
            )
        ext_hours = _parse_flag(clean_text(dentist_record.get("xhoursFlag")))
        if ext_hours is not None:
            loc_by_field["extended_hours"] = (
                ext_hours if loc_by_field["extended_hours"] is None else (loc_by_field["extended_hours"] or ext_hours)
            )
        fac_num = clean_text(dentist_record.get("facilityNumber"))
        if fac_num:
            loc_by_field["facility_numbers"].add(fac_num)
        return location_id

    def _record_practitioner(self, practitioner_id: str, npi: str | None, dentist_id: str, dentist_record: dict):
        pract_by_field = self.practitioners.get(practitioner_id)
        if pract_by_field is None:
            pract_by_field = {
                "npi": npi,
                "dentist_id": dentist_id,
                "fname": "",
                "mname": "",
                "lname": "",
                "suffix": "",
                "gender": "",
                "languages": set(),
                "licenses": set(),
            }
            self.practitioners[practitioner_id] = pract_by_field
        pract_by_field["fname"] = _prefer_text(pract_by_field["fname"], clean_text(dentist_record.get("fname")))
        pract_by_field["mname"] = _prefer_text(pract_by_field["mname"], clean_text(dentist_record.get("mname")))
        pract_by_field["lname"] = _prefer_text(pract_by_field["lname"], clean_text(dentist_record.get("lname")))
        pract_by_field["suffix"] = _prefer_text(pract_by_field["suffix"], clean_text(dentist_record.get("suffix")))
        gender = _GENDER_MAP.get(clean_text(dentist_record.get("gender")).lower(), "")
        if gender and not pract_by_field["gender"]:
            pract_by_field["gender"] = gender
        pract_by_field["languages"].update(_parse_languages(clean_text(dentist_record.get("languages"))))
        lic_state = clean_text(dentist_record.get("state")).upper()
        lic_number = clean_text(dentist_record.get("statelic"))
        if lic_state and lic_number:
            pract_by_field["licenses"].add((lic_state, lic_number))

    def ingest_row(self, plan_number: str, dentist_record: dict):
        """Ingest one verified dentist-at-location row for a known commercial network."""
        require(plan_number in NETWORK_BY_PLAN, "sunlife_dental_plan_invalid")
        self.stats["rows_seen"] += 1
        loc_key = _location_key(dentist_record)
        if loc_key is None:
            self.stats["rows_skipped_no_address"] += 1
            return
        practitioner_id, npi, dentist_id = self._resolve_practitioner_id(dentist_record)
        if practitioner_id is None:
            return
        self.active_plans.add(plan_number)
        location_id = self._record_location(loc_key, dentist_record)
        self._record_practitioner(practitioner_id, npi, dentist_id, dentist_record)
        role_state = self.roles.setdefault(
            (practitioner_id, location_id),
            {"plans": set(), "accepting": {}, "specialties": set(), "practices": set(), "sba": False},
        )
        role_state["plans"].add(plan_number)
        accepting = _parse_flag(clean_text(dentist_record.get("openFlag")))
        if accepting is not None:
            role_state["accepting"][plan_number] = role_state["accepting"].get(plan_number, False) or accepting
        if clean_text(dentist_record.get("sbaFlag")).upper() == "SBA":
            role_state["sba"] = True
        spec_code = clean_text(dentist_record.get("specialty"))
        spec_label = clean_text(dentist_record.get("specLabel"))
        if spec_code or spec_label:
            role_state["specialties"].add((spec_code, spec_label))
        practice_name = clean_text(dentist_record.get("facilityName"))
        if practice_name:
            practice_org_id = _stable_id("sunlife-practice", practice_name.upper())
            self.practices[practice_org_id] = _prefer_text(self.practices.get(practice_org_id, ""), practice_name)
            role_state["practices"].add(practice_org_id)
            self.affiliations.setdefault((practice_org_id, location_id), set()).add(plan_number)
        tracker = self.plan_trackers.setdefault(
            plan_number, {"locations": set(), "practitioners": set(), "roles": set()}
        )
        tracker["locations"].add(location_id)
        tracker["practitioners"].add(practitioner_id)
        tracker["roles"].add((practitioner_id, location_id))

    def iter_family(self, family: str):
        """Yield sorted FHIR resources for one M5 family in canonical ID order."""
        if family == "Location":
            for location_id in sorted(self.locations):
                yield _build_location(location_id, self.locations[location_id])
            return
        if family == "Organization":
            org_keys = [(NETWORK_BY_PLAN[plan_no].org_id, "network", plan_no) for plan_no in self.active_plans]
            org_keys.extend((org_id, "practice", org_id) for org_id in self.practices)
            for org_id, kind, ref in sorted(org_keys, key=lambda entry: entry[0]):
                if kind == "network":
                    yield _network_organization(ref)
                else:
                    yield _practice_organization(org_id, self.practices[org_id])
            return
        if family == "OrganizationAffiliation":
            aff_keys = sorted(
                (_stable_id("sunlife-aff", practice_id, location_id), practice_id, location_id)
                for practice_id, location_id in self.affiliations
            )
            for _aff_id, practice_id, location_id in aff_keys:
                yield _build_affiliation(practice_id, location_id, self.affiliations[(practice_id, location_id)])
            return
        if family == "Practitioner":
            for practitioner_id in sorted(self.practitioners):
                yield _build_practitioner(practitioner_id, self.practitioners[practitioner_id])
            return
        if family == "PractitionerRole":
            role_keys = sorted(
                (_stable_id("sunlife-role", practitioner_id, location_id), practitioner_id, location_id)
                for practitioner_id, location_id in self.roles
            )
            for _role_id, practitioner_id, location_id in role_keys:
                yield _build_practitioner_role(practitioner_id, location_id, self.roles[(practitioner_id, location_id)])
            return
        raise ValueError(f"sunlife_dental_family_unknown:{family}")

    def network_counts(self) -> dict[str, dict]:
        """Return per-network resource summary counts for the capture proof."""
        return {
            NETWORK_BY_PLAN[plan_no].org_id: {
                "plan_number": plan_no,
                "network_name": NETWORK_BY_PLAN[plan_no].display_name,
                "plan_type": NETWORK_BY_PLAN[plan_no].plan_type,
                "locations": len(tracker["locations"]),
                "practitioners": len(tracker["practitioners"]),
                "practitioner_roles": len(tracker["roles"]),
            }
            for plan_no, tracker in sorted(self.plan_trackers.items())
        }
