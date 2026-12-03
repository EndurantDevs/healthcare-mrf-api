# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize retained United Concordia dental rows into canonical Plan-Net M5 FHIR resources."""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.united_concordia_dental_directory_contract import (
    NETWORK_BY_KEY,
    SPECIALTY_BY_CODE,
    URN,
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
_GENDER_MAP = {"m": "male", "male": "male", "f": "female", "female": "female"}
_CREDENTIAL_SUFFIXES = frozenset(
    {
        "DDS",
        "DMD",
        "MD",
        "DO",
        "MS",
        "MSD",
        "MPH",
        "PHD",
        "RDH",
        "FAGD",
        "MAGD",
        "FACD",
        "FICD",
        "JR",
        "SR",
        "II",
        "III",
    }
)


def clean_text(raw_value) -> str:
    """Trim and normalize ASCII control characters and repeated whitespace."""
    if raw_value is None:
        return ""
    if isinstance(raw_value, int) and not isinstance(raw_value, bool):
        return str(raw_value)
    require(isinstance(raw_value, str) and len(raw_value) <= 2048, "ucci_dental_text_invalid")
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


def _parse_flag(raw_flag: str) -> bool | None:
    upper = raw_flag.upper()
    if upper == "Y":
        return True
    if upper == "N":
        return False
    return None


def _format_telecom_list(raw_items) -> tuple[str, ...]:
    if not isinstance(raw_items, list):
        return ()
    numbers = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        area = clean_text(item.get("areaCode"))
        exch = clean_text(item.get("exchange"))
        line = clean_text(item.get("line"))
        if area and exch and line:
            numbers.append(f"{area}-{exch}-{line}")
    return tuple(dict.fromkeys(numbers))


def _format_postal(row: dict) -> str:
    zip5 = clean_text(row.get("zipCode"))
    suffix = clean_text(row.get("zipSuffix"))
    if zip5 and suffix and len(zip5) == 5 and len(suffix) == 4:
        return f"{zip5}-{suffix}"
    return zip5


def _parse_person_name(raw_name: str) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    """Parse 'Last, First [Middle], DMD/DDS' into (family, given, suffix)."""
    if not raw_name:
        return "", (), ()
    parts = [part.strip() for part in raw_name.split(",") if part.strip()]
    if len(parts) == 1:
        return parts[0], (), ()
    family = parts[0]
    given_tokens = tuple(token for token in parts[1].split() if token)
    suffixes = []
    for tail in parts[2:]:
        for token in tail.split():
            cleaned = token.strip(".")
            if cleaned.upper() in _CREDENTIAL_SUFFIXES or cleaned:
                suffixes.append(cleaned)
    return family, given_tokens, tuple(suffixes)


def _location_key(row: dict) -> tuple[str, str, str, str, str] | None:
    addr1 = clean_text(row.get("addressLine1"))
    addr2 = clean_text(row.get("addressLine2"))
    city = clean_text(row.get("city"))
    state = clean_text(row.get("state")).upper()
    zip5 = clean_text(row.get("zipCode"))[:5]
    if not (addr1 or city or state or zip5):
        return None
    return (addr1.upper(), addr2.upper(), city.upper(), state, zip5)


def _network_organization(network_key: str) -> dict:
    spec = NETWORK_BY_KEY[network_key]
    return {
        "resourceType": "Organization",
        "id": spec.org_id,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": f"urn:{URN}:network-key", "value": spec.network_key},
            {"system": f"urn:{URN}:network-code", "value": spec.network_code},
        ],
        "name": spec.display_name,
        "alias": list(spec.aliases),
    }


def _practice_organization(practice_org_id: str, state: dict) -> dict:
    org_map = {
        "resourceType": "Organization",
        "id": practice_org_id,
        "active": True,
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "prov"}]}],
        "name": state["name"],
    }
    identifiers = []
    if state["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state["npi"]})
    for pid in sorted(state["provider_ids"]):
        identifiers.append({"system": f"urn:{URN}:provider-id", "value": pid})
    if identifiers:
        org_map["identifier"] = identifiers
    return org_map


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
    if state["site_keys"]:
        location_map["identifier"] = [
            {"system": f"urn:{URN}:business-site", "value": site_key} for site_key in sorted(state["site_keys"])
        ]
    if state["name"]:
        location_map["name"] = state["name"]
    telecom_entries = [{"system": "phone", "value": num} for num in sorted(state["phones"])]
    telecom_entries.extend({"system": "fax", "value": num} for num in sorted(state["faxes"]))
    if telecom_entries:
        location_map["telecom"] = telecom_entries
    if state["position"] is not None:
        location_map["position"] = state["position"]
    extensions = []
    if state["accessible"] is not None:
        extensions.append({"url": f"urn:{URN}:handicap-parking", "valueBoolean": state["accessible"]})
    if state["extended_hours"] is not None:
        extensions.append({"url": f"urn:{URN}:extended-hours", "valueBoolean": state["extended_hours"]})
    if extensions:
        location_map["extension"] = extensions
    return location_map


def _build_practitioner(practitioner_id: str, state: dict) -> dict:
    identifiers = []
    if state["npi"]:
        identifiers.append({"system": _NPI_SYSTEM, "value": state["npi"]})
    for pid in sorted(state["provider_ids"]):
        identifiers.append({"system": f"urn:{URN}:provider-id", "value": pid})
    resource_map = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "active": True,
        "identifier": identifiers,
    }
    name_map = {}
    if state["family"]:
        name_map["family"] = state["family"]
    if state["given"]:
        name_map["given"] = list(state["given"])
    if state["suffix"]:
        name_map["suffix"] = list(state["suffix"])
    if state["raw_name"]:
        name_map["text"] = state["raw_name"]
    if name_map:
        resource_map["name"] = [name_map]
    if state["gender"]:
        resource_map["gender"] = state["gender"]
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


def _specialty_concepts(codes: set[str]) -> list[dict]:
    concepts = []
    for code in sorted(codes):
        codings = []
        label = ""
        if code in SPECIALTY_BY_CODE:
            nucc_code, label = SPECIALTY_BY_CODE[code]
            codings.append({"system": _NUCC_SYSTEM, "code": nucc_code, "display": label})
        if code:
            codings.append({"system": f"urn:{URN}:specialty", "code": code, "display": label or code})
        concept_map = {"coding": codings}
        if label:
            concept_map["text"] = label
        if codings:
            concepts.append(concept_map)
    return concepts


def _role_id(practitioner_id: str, location_id: str, practice_org_id: str) -> str:
    if practice_org_id:
        return _stable_id("ucci-role", practitioner_id, location_id, practice_org_id)
    return _stable_id("ucci-role", practitioner_id, location_id)


def _build_practitioner_role(practitioner_id: str, location_id: str, practice_org_id: str, state: dict) -> dict:
    role_id = _role_id(practitioner_id, location_id, practice_org_id)
    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/{NETWORK_BY_KEY[net_key].org_id}"},
        }
        for net_key in sorted(state["networks"])
    ]
    for net_key in sorted(state["accepting"]):
        extensions.append(_accepting_extension(NETWORK_BY_KEY[net_key].org_id, state["accepting"][net_key]))
    if state["telehealth"] is not None:
        extensions.append({"url": f"urn:{URN}:telehealth", "valueBoolean": state["telehealth"]})
    role_map = {
        "resourceType": "PractitionerRole",
        "id": role_id,
        "active": True,
        "practitioner": {"reference": f"Practitioner/{practitioner_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "extension": extensions,
    }
    if practice_org_id:
        role_map["organization"] = {"reference": f"Organization/{practice_org_id}"}
    specialties = _specialty_concepts(state["specialties"])
    if specialties:
        role_map["specialty"] = specialties
    return role_map


def _build_affiliation(practice_org_id: str, location_id: str, networks: set[str]) -> dict:
    aff_id = _stable_id("ucci-aff", practice_org_id, location_id)
    return {
        "resourceType": "OrganizationAffiliation",
        "id": aff_id,
        "active": True,
        "participatingOrganization": {"reference": f"Organization/{practice_org_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "network": [{"reference": f"Organization/{NETWORK_BY_KEY[net_key].org_id}"} for net_key in sorted(networks)],
    }


def _is_group_row(row: dict) -> bool:
    return clean_text(row.get("groupIndicator")).upper() == "Y" or clean_text(row.get("npiType")) == "2"


class UnitedConcordiaNormalizationAccumulator:
    """Compact streaming accumulator for United Concordia dental M5 resources."""

    def __init__(self):
        self.active_networks: set[str] = set()
        self.locations: dict[str, dict] = {}
        self.practices: dict[str, dict] = {}
        self.affiliations: dict[tuple[str, str], set[str]] = {}
        self.practitioners: dict[str, dict] = {}
        self.roles: dict[tuple[str, str, str], dict] = {}
        self.stats: Counter[str] = Counter()

    def _valid_npi(self, row: dict) -> str | None:
        raw_npi = clean_text(row.get("npi"))
        if raw_npi and len(raw_npi) == 10 and is_valid_npi(raw_npi):
            self.stats["npi_valid"] += 1
            return raw_npi
        if raw_npi:
            self.stats["npi_invalid"] += 1
        else:
            self.stats["npi_missing"] += 1
        return None

    def _record_location(
        self, loc_key: tuple[str, str, str, str, str], provider_record: dict, *, group_name: str = ""
    ) -> str:
        location_id = _stable_id("ucci-loc", *loc_key)
        loc_by_field = self.locations.get(location_id)
        if loc_by_field is None:
            loc_by_field = {
                "addr1": clean_text(provider_record.get("addressLine1")),
                "addr2": clean_text(provider_record.get("addressLine2")),
                "city": clean_text(provider_record.get("city")),
                "state": loc_key[3],
                "postal": _format_postal(provider_record),
                "name": "",
                "phones": set(),
                "faxes": set(),
                "position": None,
                "accessible": None,
                "extended_hours": None,
                "site_keys": set(),
            }
            self.locations[location_id] = loc_by_field
        loc_by_field["postal"] = _prefer_text(loc_by_field["postal"], _format_postal(provider_record))
        if group_name:
            loc_by_field["name"] = _prefer_text(loc_by_field["name"], group_name)
        loc_by_field["phones"].update(_format_telecom_list(provider_record.get("phoneNumbers")))
        loc_by_field["faxes"].update(_format_telecom_list(provider_record.get("faxNumbers")))
        if loc_by_field["position"] is None:
            lat = _parse_coordinate(provider_record.get("latitude"), 90.0)
            lon = _parse_coordinate(provider_record.get("longitude"), 180.0)
            if lat is not None and lon is not None and (lat != 0.0 or lon != 0.0):
                loc_by_field["position"] = {"latitude": lat, "longitude": lon}
        accessible = _parse_flag(clean_text(provider_record.get("handicapParking")))
        if accessible is not None:
            loc_by_field["accessible"] = (
                accessible if loc_by_field["accessible"] is None else (loc_by_field["accessible"] or accessible)
            )
        evening = _parse_flag(clean_text(provider_record.get("eveningHours")))
        weekend = _parse_flag(clean_text(provider_record.get("weekendHours")))
        if evening is not None or weekend is not None:
            ext = bool(evening) or bool(weekend)
            loc_by_field["extended_hours"] = (
                ext if loc_by_field["extended_hours"] is None else (loc_by_field["extended_hours"] or ext)
            )
        pid = clean_text(provider_record.get("providerId"))
        site = clean_text(provider_record.get("businessSiteId"))
        if pid and site:
            loc_by_field["site_keys"].add(f"{pid}:{site}")
        return location_id

    def _record_practice(self, name: str, *, npi: str | None = None, provider_id: str = "") -> str:
        practice_org_id = f"ucci-org-npi-{npi}" if npi else _stable_id("ucci-practice", name.upper())
        practice_by_field = self.practices.get(practice_org_id)
        if practice_by_field is None:
            practice_by_field = {"name": name, "npi": npi, "provider_ids": set()}
            self.practices[practice_org_id] = practice_by_field
        else:
            practice_by_field["name"] = _prefer_text(practice_by_field["name"], name)
            if npi and not practice_by_field["npi"]:
                practice_by_field["npi"] = npi
        if provider_id:
            practice_by_field["provider_ids"].add(provider_id)
        return practice_org_id

    def _record_practitioner(self, practitioner_id: str, npi: str | None, provider_id: str, provider_record: dict):
        pract_by_field = self.practitioners.get(practitioner_id)
        raw_name = clean_text(provider_record.get("businessName"))
        family, given, suffix = _parse_person_name(raw_name)
        if pract_by_field is None:
            pract_by_field = {
                "npi": npi,
                "provider_ids": set(),
                "raw_name": raw_name,
                "family": family,
                "given": given,
                "suffix": suffix,
                "gender": "",
            }
            self.practitioners[practitioner_id] = pract_by_field
        elif len(raw_name) > len(pract_by_field["raw_name"]):
            pract_by_field["raw_name"] = raw_name
            pract_by_field["family"] = family
            pract_by_field["given"] = given
            pract_by_field["suffix"] = suffix
        if provider_id:
            pract_by_field["provider_ids"].add(provider_id)
        gender = _GENDER_MAP.get(clean_text(provider_record.get("gender")).lower(), "")
        if gender and not pract_by_field["gender"]:
            pract_by_field["gender"] = gender

    def _ingest_group_row(self, network_key: str, loc_key: tuple[str, str, str, str, str], provider_record: dict):
        self.stats["group_rows"] += 1
        name = clean_text(provider_record.get("businessName"))
        npi = self._valid_npi(provider_record)
        provider_id = clean_text(provider_record.get("providerId"))
        if not name and not npi:
            self.stats["rows_skipped_no_identity"] += 1
            return
        self.active_networks.add(network_key)
        location_id = self._record_location(loc_key, provider_record, group_name=name)
        practice_org_id = self._record_practice(name or f"Practice {npi}", npi=npi, provider_id=provider_id)
        self.affiliations.setdefault((practice_org_id, location_id), set()).add(network_key)

    def _record_individual_role(
        self,
        network_key: str,
        practitioner_id: str,
        location_id: str,
        provider_record: dict,
        associations: list,
    ):
        practice_org_ids = []
        for assoc in associations:
            if not isinstance(assoc, dict):
                continue
            assoc_name = clean_text(assoc.get("name"))
            if not assoc_name:
                continue
            practice_org_id = self._record_practice(assoc_name, provider_id=clean_text(assoc.get("providerId")))
            practice_org_ids.append(practice_org_id)
            self.affiliations.setdefault((practice_org_id, location_id), set()).add(network_key)
        role_org_targets = tuple(dict.fromkeys(practice_org_ids)) or ("",)
        accepting = _parse_flag(clean_text(provider_record.get("acceptingPatients")))
        telehealth = _parse_flag(clean_text(provider_record.get("telehealth")))
        raw_specialties = provider_record.get("specialties")
        spec_codes = (
            [clean_text(spec) for spec in raw_specialties if clean_text(spec)]
            if isinstance(raw_specialties, list)
            else []
        )
        for practice_org_id in role_org_targets:
            role_key = (practitioner_id, location_id, practice_org_id)
            role_by_field = self.roles.setdefault(
                role_key,
                {"networks": set(), "accepting": {}, "specialties": set(), "telehealth": None},
            )
            role_by_field["networks"].add(network_key)
            if accepting is not None:
                role_by_field["accepting"][network_key] = (
                    role_by_field["accepting"].get(network_key, False) or accepting
                )
            if telehealth is not None:
                role_by_field["telehealth"] = (
                    telehealth if role_by_field["telehealth"] is None else (role_by_field["telehealth"] or telehealth)
                )
            role_by_field["specialties"].update(spec_codes)

    def ingest_row(self, network_key: str, provider_record: dict):
        """Ingest one verified provider-at-location row for a known UCD network."""
        require(network_key in NETWORK_BY_KEY, "ucci_dental_network_invalid")
        self.stats["rows_seen"] += 1
        loc_key = _location_key(provider_record)
        if loc_key is None:
            self.stats["rows_skipped_no_address"] += 1
            return
        if _is_group_row(provider_record):
            self._ingest_group_row(network_key, loc_key, provider_record)
            return
        npi = self._valid_npi(provider_record)
        provider_id = clean_text(provider_record.get("providerId"))
        if npi:
            practitioner_id = f"ucci-npi-{npi}"
        elif provider_id:
            practitioner_id = _stable_id("ucci-provider", provider_id)
        else:
            self.stats["rows_skipped_no_identity"] += 1
            return
        self.active_networks.add(network_key)
        associations = (
            provider_record.get("associations") if isinstance(provider_record.get("associations"), list) else []
        )
        first_assoc_name = next(
            (
                clean_text(assoc.get("name"))
                for assoc in associations
                if isinstance(assoc, dict) and clean_text(assoc.get("name"))
            ),
            "",
        )
        location_id = self._record_location(loc_key, provider_record, group_name=first_assoc_name)
        self._record_practitioner(practitioner_id, npi, provider_id, provider_record)
        self._record_individual_role(network_key, practitioner_id, location_id, provider_record, associations)

    def iter_family(self, family: str):
        """Yield sorted FHIR resources for one M5 family in canonical ID order."""
        if family == "Location":
            for location_id in sorted(self.locations):
                yield _build_location(location_id, self.locations[location_id])
            return
        if family == "Organization":
            org_keys = [(NETWORK_BY_KEY[net_key].org_id, "network", net_key) for net_key in self.active_networks]
            org_keys.extend((org_id, "practice", org_id) for org_id in self.practices)
            for org_id, kind, ref in sorted(org_keys, key=lambda entry: entry[0]):
                if kind == "network":
                    yield _network_organization(ref)
                else:
                    yield _practice_organization(org_id, self.practices[org_id])
            return
        if family == "OrganizationAffiliation":
            aff_keys = sorted(
                (_stable_id("ucci-aff", practice_id, location_id), practice_id, location_id)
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
                (_role_id(practitioner_id, location_id, practice_org_id), practitioner_id, location_id, practice_org_id)
                for practitioner_id, location_id, practice_org_id in self.roles
            )
            for _rid, practitioner_id, location_id, practice_org_id in role_keys:
                yield _build_practitioner_role(
                    practitioner_id,
                    location_id,
                    practice_org_id,
                    self.roles[(practitioner_id, location_id, practice_org_id)],
                )
            return
        raise ValueError(f"ucci_dental_family_unknown:{family}")

    def network_counts(self) -> dict[str, dict]:
        """Return per-network resource summary counts computed from normalized state."""
        locations_by_net: dict[str, set[str]] = {}
        practitioners_by_net: dict[str, set[str]] = {}
        roles_by_net: Counter[str] = Counter()
        orgs_by_net: dict[str, set[str]] = {}
        for (practitioner_id, location_id, practice_org_id), role_state in self.roles.items():
            for net_key in role_state["networks"]:
                locations_by_net.setdefault(net_key, set()).add(location_id)
                practitioners_by_net.setdefault(net_key, set()).add(practitioner_id)
                roles_by_net[net_key] += 1
                if practice_org_id:
                    orgs_by_net.setdefault(net_key, set()).add(practice_org_id)
        for (practice_org_id, location_id), nets in self.affiliations.items():
            for net_key in nets:
                locations_by_net.setdefault(net_key, set()).add(location_id)
                orgs_by_net.setdefault(net_key, set()).add(practice_org_id)
        return {
            NETWORK_BY_KEY[net_key].org_id: {
                "network_key": net_key,
                "network_name": NETWORK_BY_KEY[net_key].display_name,
                "locations": len(locations_by_net.get(net_key, ())),
                "practitioners": len(practitioners_by_net.get(net_key, ())),
                "practitioner_roles": roles_by_net[net_key],
                "organizations": len(orgs_by_net.get(net_key, ())),
            }
            for net_key in sorted(self.active_networks)
        }
