# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize retained Beam Benefits practice and access-point records to M5 FHIR resources."""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from dataclasses import dataclass

from process.beam_directory_contract import (
    KNOWN_NETWORK_NAMES,
    RESOURCE_TYPES,
    BeamDirectoryError,
    is_out_of_network,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_ORG_TYPE_SYSTEM = "http://terminology.hl7.org/CodeSystem/organization-type"
_ACCEPTING_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS"
_ID_SAFE_RE = re.compile(r"[A-Za-z0-9.-]{1,48}")
_GENDER_MAP = {"m": "male", "male": "male", "f": "female", "female": "female", "u": "unknown", "unknown": "unknown"}


@dataclass(frozen=True)
class BeamNormalizedBundle:
    """Sorted normalized M5 resource families and exact normalization accounting."""

    resources_by_family: dict[str, tuple[dict, ...]]
    counts_by_family: dict[str, int]
    network_counts: dict[str, dict[str, int]]
    stats: dict[str, int]


def _text(record, field):
    value = record.get(field) if isinstance(record, dict) else None
    if value is None:
        return ""
    require(isinstance(value, str) and len(value) <= 2048, "beam_normalization_text_invalid")
    return value.strip()


def _string_list(record, field):
    values = record.get(field) if isinstance(record, dict) else None
    if values is None:
        return ()
    require(isinstance(values, list), "beam_normalization_list_invalid")
    items = []
    for entry in values:
        if entry is None:
            continue
        require(isinstance(entry, str) and len(entry) <= 256, "beam_normalization_list_invalid")
        cleaned = entry.strip()
        if cleaned:
            items.append(cleaned)
    return tuple(items)


def _stable_suffix(raw_value):
    cleaned = str(raw_value or "").strip()
    if _ID_SAFE_RE.fullmatch(cleaned):
        return cleaned
    return hashlib.sha256(cleaned.encode()).hexdigest()[:48]


def _location_id(practice_id):
    return f"beam-practice-{_stable_suffix(practice_id[:48] if len(practice_id) >= 48 else practice_id)}"


def _network_id_code(raw_network_id):
    if type(raw_network_id) is int:
        require(raw_network_id > 0, "beam_normalization_network_invalid")
        return str(raw_network_id)
    if type(raw_network_id) is str:
        text = raw_network_id.strip()
        require(text.isascii() and text.isdigit() and int(text) > 0, "beam_normalization_network_invalid")
        return str(int(text))
    raise BeamDirectoryError("beam_normalization_network_invalid")


def _coordinate(address, field, limit):
    value = address.get(field)
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    require(type(value) in (int, float, str), "beam_normalization_position_invalid")
    try:
        number = float(value)
    except TypeError, ValueError, OverflowError:
        raise BeamDirectoryError("beam_normalization_position_invalid") from None
    require(math.isfinite(number) and -limit <= number <= limit, "beam_normalization_position_invalid")
    return number


def _network_organization(network_id, network_name):
    return {
        "resourceType": "Organization",
        "id": f"beam-network-{network_id}",
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "type": [{"coding": [{"system": _ORG_TYPE_SYSTEM, "code": "ntwk"}]}],
        "identifier": [
            {"system": "urn:beam-benefits:network-id", "value": network_id},
            {"system": "urn:beam-benefits:network-name", "value": network_name},
        ],
        "name": f"Beam Benefits {network_name}",
        "alias": [network_name],
    }


def _build_location(practice_id, practice_attrs):
    address = practice_attrs.get("address")
    require(isinstance(address, dict), "beam_normalization_address_invalid")
    lines = [part for key in ("line_1", "line_2") if (part := _text(address, key))]
    address_map = {
        fhir_key: field_text
        for source_key, fhir_key in (("city", "city"), ("state", "state"), ("zip", "postalCode"))
        if (field_text := _text(address, source_key))
    }
    if lines:
        address_map["line"] = lines
    require(bool(address_map), "beam_normalization_address_invalid")
    location_map = {
        "resourceType": "Location",
        "id": _location_id(practice_id),
        "identifier": [{"system": "urn:beam-benefits:practice-id", "value": practice_id}],
        "address": address_map,
    }
    if name := _text(practice_attrs, "practice_name"):
        location_map["name"] = name
    telecom_entries = []
    if phone := _text(address, "phone"):
        telecom_entries.append({"system": "phone", "value": phone})
    if fax := _text(address, "fax"):
        telecom_entries.append({"system": "fax", "value": fax})
    if telecom_entries:
        location_map["telecom"] = telecom_entries
    lat = _coordinate(address, "lat", 90.0)
    lng = _coordinate(address, "lng", 180.0)
    if lat is not None and lng is not None and (lat != 0.0 or lng != 0.0):
        location_map["position"] = {"latitude": lat, "longitude": lng}
    accessible = practice_attrs.get("handicap_accessible")
    if type(accessible) is bool:
        location_map["extension"] = [{"url": "urn:beam-benefits:handicap-accessible", "valueBoolean": accessible}]
    return location_map


def _prefer_text(current, incoming):
    if not incoming:
        return current
    if not current or len(incoming) > len(current):
        return incoming
    return current


def _extract_access_point(ap_entry):
    require(isinstance(ap_entry, dict), "beam_normalization_access_point_invalid")
    data = ap_entry.get("data") if "data" in ap_entry else ap_entry
    require(isinstance(data, dict), "beam_normalization_access_point_invalid")
    ap_id = str(data.get("id") or "").strip()
    attrs = data.get("attributes")
    require(bool(ap_id) and isinstance(attrs, dict), "beam_normalization_access_point_invalid")
    return ap_id, attrs


def _build_practitioner(practitioner_id, state):
    identifiers = []
    if state["npi"] is not None:
        identifiers.append({"system": _NPI_SYSTEM, "value": state["npi"]})
    else:
        identifiers.append({"system": "urn:beam-benefits:access-point-id", "value": state["ap_id"]})
    resource_map = {
        "resourceType": "Practitioner",
        "id": practitioner_id,
        "identifier": identifiers,
    }
    name_map = {}
    if state["family"]:
        name_map["family"] = state["family"]
    if state["given"]:
        name_map["given"] = [state["given"]]
    if name_map:
        resource_map["name"] = [name_map]
    if state["gender"]:
        resource_map["gender"] = state["gender"]
    if state["languages"]:
        resource_map["communication"] = [{"text": language} for language in sorted(state["languages"])]
    return resource_map


def _accepting_extension(network_id, is_accepting):
    code = "newpt" if is_accepting else "nopt"
    return {
        "url": _PLAN_NET + "newpatients",
        "extension": [
            {
                "url": "acceptingPatients",
                "valueCodeableConcept": {"coding": [{"system": _ACCEPTING_CS, "code": code}]},
            },
            {
                "url": "fromNetwork",
                "valueReference": {"reference": f"Organization/beam-network-{network_id}"},
            },
        ],
    }


def _build_practitioner_role(practitioner_id, practice_id, location_id, state):
    digest = hashlib.sha256(f"{practitioner_id}:{practice_id}".encode()).hexdigest()[:48]
    extensions = [
        {
            "url": _PLAN_NET + "network-reference",
            "valueReference": {"reference": f"Organization/beam-network-{network_id}"},
        }
        for network_id in sorted(state["networks"], key=int)
    ]
    for network_id in sorted(state["accepting"], key=int):
        extensions.append(_accepting_extension(network_id, state["accepting"][network_id]))
    role_map = {
        "resourceType": "PractitionerRole",
        "id": f"beam-role-{digest}",
        "practitioner": {"reference": f"Practitioner/{practitioner_id}"},
        "location": [{"reference": f"Location/{location_id}"}],
        "extension": extensions,
    }
    if state["specialties"]:
        role_map["specialty"] = [
            {
                "coding": [{"system": "urn:beam-benefits:specialty", "code": item, "display": item}],
                "text": item,
            }
            for item in sorted(state["specialties"])
        ]
    return role_map


def _update_practitioner_state(practitioners_by_id, practitioner_id, *, npi, ap_id, attrs):
    state = practitioners_by_id.setdefault(
        practitioner_id,
        {"npi": npi, "ap_id": ap_id, "given": "", "family": "", "gender": "", "languages": set()},
    )
    state["given"] = _prefer_text(state["given"], _text(attrs, "first_name"))
    state["family"] = _prefer_text(state["family"], _text(attrs, "last_name"))
    gender = _GENDER_MAP.get(_text(attrs, "gender").lower(), "")
    if gender and (not state["gender"] or state["gender"] == "unknown"):
        state["gender"] = gender
    state["languages"].update(_string_list(attrs, "languages"))


def _resolve_npi(attrs, stats):
    raw_npi = _text(attrs, "individual_npi")
    if not raw_npi:
        stats["npi_missing"] += 1
        return None
    if len(raw_npi) == 10 and is_valid_npi(raw_npi):
        stats["npi_valid"] += 1
        return raw_npi
    stats["npi_invalid"] += 1
    return None


class _NormalizationAccumulator:
    """Collect deduplicated Beam M5 entities and network summary counters."""

    def __init__(self):
        self.networks_by_id: dict[str, str] = {}
        self.locations_by_id: dict[str, dict] = {}
        self.practitioners_by_id: dict[str, dict] = {}
        self.roles_by_key: dict[tuple[str, str, str], dict] = {}
        self.trackers_by_net: dict[str, dict[str, set]] = {}
        self.stats: Counter[str] = Counter()

    def record_membership(self, practice_id, location_id, practitioner_id, network_id, attrs):
        """Record one clinician-at-practice network membership and specialty/acceptance attributes."""
        role_state = self.roles_by_key.setdefault(
            (practitioner_id, practice_id, location_id),
            {"networks": set(), "specialties": set(), "accepting": {}},
        )
        role_state["networks"].add(network_id)
        role_state["specialties"].update(_string_list(attrs, "specialities"))
        accepting = attrs.get("accepting_new_patients")
        if type(accepting) is bool:
            role_state["accepting"][network_id] = role_state["accepting"].get(network_id, False) or accepting
        tracker = self.trackers_by_net.setdefault(
            network_id, {"locations": set(), "practitioners": set(), "roles": set()}
        )
        tracker["locations"].add(location_id)
        tracker["practitioners"].add(practitioner_id)
        tracker["roles"].add((practitioner_id, location_id))


def _ingest_practice(practice_id, practice_attrs, access_points, acc):
    active_count = 0
    location = None
    for ap_entry in access_points:
        ap_id, attrs = _extract_access_point(ap_entry)
        acc.stats["access_points_seen"] += 1
        source_tag = _text(attrs, "network_source").lower()
        if source_tag and source_tag != "beam":
            acc.stats["non_beam_network_source_skipped"] += 1
            continue
        raw_net_id = attrs.get("network_id")
        raw_net_name = _text(attrs, "network_name")
        if is_out_of_network(raw_net_id, raw_net_name):
            acc.stats["oon_access_points_skipped"] += 1
            continue
        network_id = _network_id_code(raw_net_id)
        acc.networks_by_id.setdefault(
            network_id, raw_net_name or KNOWN_NETWORK_NAMES.get(network_id) or f"Network {network_id}"
        )
        if location is None:
            location = _build_location(practice_id, practice_attrs)
            acc.locations_by_id[location["id"]] = location
        npi = _resolve_npi(attrs, acc.stats)
        practitioner_id = f"beam-npi-{npi}" if npi is not None else f"beam-ap-{_stable_suffix(ap_id)}"
        _update_practitioner_state(acc.practitioners_by_id, practitioner_id, npi=npi, ap_id=ap_id, attrs=attrs)
        acc.record_membership(practice_id, location["id"], practitioner_id, network_id, attrs)
        active_count += 1
    if active_count == 0:
        acc.stats["practices_without_active_access_points"] += 1


def _build_network_counts(acc):
    return {
        f"beam-network-{net_id}": {
            "network_id": net_id,
            "network_name": acc.networks_by_id[net_id],
            "locations": len(tracker["locations"]),
            "practitioners": len(tracker["practitioners"]),
            "practitioner_roles": len(tracker["roles"]),
        }
        for net_id, tracker in sorted(acc.trackers_by_net.items(), key=lambda entry: int(entry[0]))
    }


def normalize_beam_practices(practices_by_id, access_points_by_practice):
    """Build deterministic M5 FHIR resources from deduplicated captured practices."""
    acc = _NormalizationAccumulator()
    for practice_id in sorted(practices_by_id):
        ap_map = access_points_by_practice.get(practice_id, {})
        ordered_aps = [ap_map[ap_id] for ap_id in sorted(ap_map)]
        _ingest_practice(practice_id, practices_by_id[practice_id], ordered_aps, acc)

    resources_by_family = {
        "Location": tuple(acc.locations_by_id[loc_id] for loc_id in sorted(acc.locations_by_id)),
        "Organization": tuple(
            sorted(
                (_network_organization(net_id, net_name) for net_id, net_name in acc.networks_by_id.items()),
                key=lambda entry: entry["id"],
            )
        ),
        "OrganizationAffiliation": (),
        "Practitioner": tuple(
            _build_practitioner(prac_id, acc.practitioners_by_id[prac_id])
            for prac_id in sorted(acc.practitioners_by_id)
        ),
        "PractitionerRole": tuple(
            sorted(
                (
                    _build_practitioner_role(prac_id, practice_id, loc_id, state)
                    for (prac_id, practice_id, loc_id), state in acc.roles_by_key.items()
                ),
                key=lambda entry: entry["id"],
            )
        ),
    }
    return BeamNormalizedBundle(
        resources_by_family=resources_by_family,
        counts_by_family={family: len(resources_by_family[family]) for family in RESOURCE_TYPES},
        network_counts=_build_network_counts(acc),
        stats=dict(sorted(acc.stats.items())),
    )
