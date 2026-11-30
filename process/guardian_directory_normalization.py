# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Translate Guardian detail records and their explicit network memberships."""

import hashlib
import re

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_DENTIST_SYSTEM = "urn:guardian:directory:dentist-id"
_MDC_DENTIST_SYSTEM = "urn:guardian:directory:mdc-dentist-id"
_PRACTICE_SYSTEM = "urn:guardian:directory:practice-id"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"


class GuardianDetailDataError(ValueError):
    """A matching detail cannot be projected from its retained field values."""


class GuardianPractitionerConflict(ValueError):
    """A retained observation cannot be assigned to the same practitioner safely."""

    def __init__(self, reason, master):
        super().__init__(reason)
        self.master = master


def _id(kind, *parts):
    digest = hashlib.sha256(canonical_json(parts).encode()).hexdigest()[:40]
    identifier = f"guardian-{kind}-{digest}"
    if len(identifier) > 64:
        raise ValueError("guardian_resource_id_too_long")
    return identifier


def _text(record, key):
    value = record.get(key)
    if value is None:
        return ""
    if not isinstance(value, str) or len(value) > 2048:
        if key in {
            "phone",
            "specialties",
            "gender",
            "ddsFirstName",
            "ddsMiddleName",
            "ddsLastName",
            "ddsSuffixName",
            "ddsDegree",
            "address2",
            "suite",
        }:
            raise GuardianDetailDataError("guardian_detail_text_invalid")
        raise ValueError("guardian_detail_text_invalid")
    text = value.strip()
    return "" if text == "No Information Available" else text


def _source_id(record, key):
    value = record.get(key)
    if type(value) not in (int, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", str(value).strip()):
        raise ValueError("guardian_detail_identity_invalid")
    return str(value).strip()


def _network(name):
    return {
        "resourceType": "Organization",
        "id": _id("net", name),
        "name": name,
        "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
        "type": [{"coding": [{"system": "http://terminology.hl7.org/CodeSystem/organization-type", "code": "ntwk"}]}],
        "identifier": [{"system": "urn:guardian:directory:network-label", "value": name}],
    }


def _location(detail, practice):
    lines = []
    for key in ("address1", "address2", "suite"):
        text = _text(detail, key)
        if text and text not in lines:
            lines.append(text)
    address_map = {
        "line": lines,
        "city": _text(detail, "city"),
        "state": _text(detail, "state"),
        "postalCode": _text(detail, "zip"),
    }
    if not all(address_map.values()):
        raise ValueError("guardian_detail_address_invalid")
    if practice is None:
        master = _source_id(detail, "denMastId")
        identifiers = [{"system": "urn:guardian:directory:facility-master-id", "value": master}]
        if detail.get("practiceId") not in (None, "", "0", 0):
            identifiers.append({"system": _PRACTICE_SYSTEM, "value": _source_id(detail, "practiceId")})
        site_id = _id("facility-site", master, address_map)
    else:
        identifiers = [{"system": _PRACTICE_SYSTEM, "value": practice}]
        site_id = _id("site", practice, address_map)
    site_map = {
        "resourceType": "Location",
        "id": site_id,
        "identifier": identifiers,
        "address": address_map,
    }
    if name := _text(detail, "ddsPracticeName"):
        site_map["name"] = name
    if phone := _text(detail, "phone"):
        site_map["telecom"] = [{"system": "phone", "value": phone}]
    coords = [detail.get(key) for key in ("latitude", "longitude")]
    if all(coordinate not in (None, "") for coordinate in coords):
        if any(type(coordinate) not in (int, float, str) for coordinate in coords):
            raise GuardianDetailDataError("guardian_detail_position_invalid")
        try:
            latitude, longitude = map(float, coords)
        except ValueError, OverflowError:
            raise GuardianDetailDataError("guardian_detail_position_invalid") from None
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            raise GuardianDetailDataError("guardian_detail_position_invalid")
        if latitude or longitude:
            site_map["position"] = {"latitude": latitude, "longitude": longitude}
    return site_map


def _npi_practitioner_id(npi):
    return f"guardian-npi-{npi}"


def _plan_family(record):
    return "MDC" if record.get("planType") == "MDC" else "PPO"


def _practitioner(detail, *, plan_family=None):
    npi = detail.get("npi")
    npi = str(npi).strip() if is_valid_npi(npi) else None
    identifiers = []
    raw_id = detail.get("denMastId")
    family = plan_family or _plan_family(detail)
    if raw_id is not None and str(raw_id).strip() not in {"", "0", "-1", "No Information Available"}:
        doctor = _source_id(detail, "denMastId")
        is_mdc = family == "MDC"
        identifier = _id("mdc-dentist" if is_mdc else "dentist", doctor)
        identifiers.append({"system": _MDC_DENTIST_SYSTEM if is_mdc else _DENTIST_SYSTEM, "value": doctor})
    elif npi:
        identifier = _npi_practitioner_id(npi)
    else:
        raise ValueError("guardian_detail_identity_invalid")
    if npi:
        identifiers.append({"system": _NPI_SYSTEM, "value": npi})
    person_map = {"resourceType": "Practitioner", "id": identifier, "identifier": identifiers}
    name_map = {}
    if family := _text(detail, "ddsLastName"):
        name_map["family"] = family
    if given_names := [part for key in ("ddsFirstName", "ddsMiddleName") if (part := _text(detail, key))]:
        name_map["given"] = given_names
    if suffix := _text(detail, "ddsSuffixName"):
        name_map["suffix"] = [suffix]
    if name_map:
        person_map["name"] = [name_map]
    gender = _text(detail, "gender").lower()
    if gender in {"male", "female", "other", "unknown"}:
        person_map["gender"] = gender
    if degree := _text(detail, "ddsDegree"):
        person_map["qualification"] = [{"code": {"text": degree}}]
    return person_map


def _membership(entity, site, network, *, specialty=()):
    is_person = entity["resourceType"] == "Practitioner"
    family, kind = ("PractitionerRole", "role") if is_person else ("OrganizationAffiliation", "aff")
    relation_map = {
        "resourceType": family,
        "id": _id(kind, entity["id"], site["id"], network and network["id"]),
        "practitioner" if is_person else "participatingOrganization": {
            "reference": entity["resourceType"] + "/" + entity["id"]
        },
        "location": [{"reference": "Location/" + site["id"]}],
    }
    if network:
        network_reference_map = {"reference": "Organization/" + network["id"]}
        if is_person:
            relation_map["extension"] = [
                {"url": _PLAN_NET + "network-reference", "valueReference": network_reference_map}
            ]
        else:
            relation_map["network"] = [network_reference_map]
    if specialty:
        relation_map["specialty"] = [{"text": value} for value in specialty]
    return relation_map


def normalize_guardian_detail(detail, *, facility_practices=None, direct_identity=None):
    """Emit the scoped clinician/site relationships and separately declared networks."""
    if not isinstance(detail, dict) or detail.get("cardType") not in ("P", "F") or "networks" not in detail:
        raise ValueError("guardian_detail_shape_invalid")
    practice = _source_id(detail, "practiceId") if facility_practices is None else None
    plan_family = _plan_family(detail)
    site = _location(detail, practice)
    is_facility = detail["cardType"] == "F"
    if is_facility:
        entity_map = {
            "resourceType": "Organization",
            "id": _id("fac-office", site["id"]) if facility_practices is not None else _id("office", practice),
            "identifier": site["identifier"],
        }
        if name := _text(detail, "ddsPracticeName"):
            entity_map["name"] = name
        elif facility_practices is None:
            raise ValueError("guardian_facility_name_missing")
    else:
        entity_map = _practitioner(detail, plan_family=plan_family)
        if direct_identity is not None:
            entity_map = direct_identity(entity_map)
    resources = [site, *_site_resources(entity_map, site, detail)]
    providers = detail.get("providers")
    if providers is None:
        return tuple(resources)
    if not isinstance(providers, list) or (not is_facility and providers):
        raise ValueError("guardian_nested_provider_shape_invalid")
    for provider in providers:
        if not isinstance(provider, dict):
            raise ValueError("guardian_nested_provider_shape_invalid")
        if provider.get("practiceId") is not None:
            if facility_practices is None:
                is_matching_practice = _source_id(provider, "practiceId") == practice
            else:
                is_matching_practice = type(provider["practiceId"]) in (int, str) and str(provider["practiceId"]) in {
                    "",
                    "0",
                    *facility_practices,
                }
            if not is_matching_practice:
                raise ValueError("guardian_nested_provider_shape_invalid")
        resources.extend(_site_resources(_practitioner(provider, plan_family=plan_family), site, provider))
    return tuple(resources)


def _site_resources(entity, site, source):
    networks = [_network(label) for label in _labels(_text(source, "networks"))]
    specialties = _labels(_text(source, "specialties"))
    yield entity
    yield from networks
    for network in networks or [None]:
        yield _membership(entity, site, network, specialty=specialties)


def _labels(text):
    return sorted({name for item in text.split("~") if (name := item.strip()) and name != "No Information Available"})


def _is_same_casefold(left_val, right_val):
    if isinstance(left_val, str) and isinstance(right_val, str):
        return left_val.casefold() == right_val.casefold()
    if isinstance(left_val, list) and isinstance(right_val, list):
        return [part.casefold() for part in left_val] == [part.casefold() for part in right_val]
    return False


def _merged_given_names(left_names, right_names):
    shorter, longer = sorted((left_names, right_names), key=len)
    if [part.casefold() for part in longer[: len(shorter)]] == [part.casefold() for part in shorter]:
        return longer
    if len(left_names) == len(right_names) == 2 and left_names[0].casefold() == right_names[0].casefold():
        shorter_middle, longer_middle = sorted((left_names[1], right_names[1]), key=len)
        if len(shorter_middle) == 1 and longer_middle.casefold().startswith(shorter_middle.casefold()):
            return [left_names[0], longer_middle]
    return None


def _merge_practitioner_names(left, right, master):
    name_map = {**left, **right}
    for key in left.keys() & right.keys():
        if left[key] == right[key]:
            continue
        if key == "given" and (merged_given := _merged_given_names(left[key], right[key])):
            name_map[key] = merged_given
            continue
        if _is_same_casefold(left[key], right[key]):
            name_map[key] = min(left[key], right[key])
            continue
        raise GuardianPractitionerConflict("guardian_practitioner_name_conflict", master)
    return [name_map]


def _merge_qualifications(prior, incoming):
    degrees = sorted(
        {entry["code"]["text"] for person in (prior, incoming) for entry in person.get("qualification", ())}
    )
    return [{"code": {"text": degree}} for degree in degrees]


def merge_guardian_resources(prior, incoming):
    """Merge complementary observations for the same publisher-scoped identity."""
    if prior == incoming:
        return prior
    if (prior["resourceType"], prior["id"]) != (incoming["resourceType"], incoming["id"]):
        raise ValueError("guardian_resource_payload_conflict")
    if prior["id"].startswith(("guardian-facility-site-", "guardian-fac-office-")):
        return _merge_facility(prior, incoming)
    if prior["resourceType"] == "Location" or prior["id"].startswith("guardian-office-"):
        return _merge_site(prior, incoming)
    if prior["resourceType"] in {"OrganizationAffiliation", "PractitionerRole"}:
        return _merge_specialties(prior, incoming)
    if prior["resourceType"] != "Practitioner":
        raise ValueError("guardian_resource_payload_conflict")
    merged_map = {**prior, **incoming}
    by_system = {}
    for identifier_entry in [*prior["identifier"], *incoming["identifier"]]:
        system = identifier_entry["system"]
        if system in by_system and identifier_entry != by_system[system]:
            dentist_entry = by_system.get(_MDC_DENTIST_SYSTEM) or by_system.get(_DENTIST_SYSTEM)
            if (
                system == _NPI_SYSTEM
                and dentist_entry
                and is_valid_npi(by_system[_NPI_SYSTEM].get("value"))
                and is_valid_npi(identifier_entry.get("value"))
                and by_system[_NPI_SYSTEM]["value"] != identifier_entry["value"]
            ):
                raise GuardianPractitionerConflict("guardian_practitioner_npi_conflict", dentist_entry["value"])
            raise ValueError("guardian_resource_payload_conflict")
        by_system[system] = identifier_entry
    merged_map["identifier"] = sorted(
        by_system.values(), key=lambda identifier_entry: identifier_entry["system"] == _NPI_SYSTEM
    )
    dentist_entry = by_system.get(_MDC_DENTIST_SYSTEM) or by_system.get(_DENTIST_SYSTEM)
    if "name" in prior and "name" in incoming:
        merged_map["name"] = _merge_practitioner_names(
            prior["name"][0], incoming["name"][0], dentist_entry["value"] if dentist_entry else None
        )
    if "qualification" in prior and "qualification" in incoming and prior["qualification"] != incoming["qualification"]:
        merged_map["qualification"] = _merge_qualifications(prior, incoming)
    for key in (prior.keys() & incoming.keys()) - {"identifier", "name", "qualification"}:
        if prior[key] != incoming[key]:
            raise ValueError("guardian_resource_payload_conflict")
    return merged_map


def _merge_facility(prior, incoming):
    """Merge confirmed practice IDs while keeping the facility master and address strict."""
    sites = []
    practice_ids = set()
    for site in (prior, incoming):
        identifiers = site["identifier"]
        practice_ids.update(entry["value"] for entry in identifiers if entry["system"] == _PRACTICE_SYSTEM)
        sites.append({**site, "identifier": [entry for entry in identifiers if entry["system"] != _PRACTICE_SYSTEM]})
    merged = _merge_site(*sites)
    merged["identifier"] += [{"system": _PRACTICE_SYSTEM, "value": value} for value in sorted(practice_ids)]
    return merged


def _merge_site(prior, incoming):
    site_map = {**prior, **incoming}
    for field in (prior.keys() & incoming.keys()) - {"name", "alias", "telecom"}:
        if prior[field] != incoming[field]:
            raise ValueError("guardian_resource_payload_conflict")
    names = sorted({name for site in (prior, incoming) for name in (site.get("name"), *site.get("alias", ())) if name})
    if names:
        site_map["name"] = names[0]
        if len(names) > 1:
            site_map["alias"] = names[1:]
    contacts = sorted(
        {(contact["system"], contact["value"]) for site in (prior, incoming) for contact in site.get("telecom", ())}
    )
    if contacts:
        site_map["telecom"] = [{"system": system, "value": number} for system, number in contacts]
    return site_map


def _merge_specialties(prior, incoming):
    if {k: v for k, v in prior.items() if k != "specialty"} != {k: v for k, v in incoming.items() if k != "specialty"}:
        raise ValueError("guardian_resource_payload_conflict")
    names = sorted({entry["text"] for rel in (prior, incoming) for entry in rel.get("specialty", ())})
    return {**prior, "specialty": [{"text": name} for name in names]}
