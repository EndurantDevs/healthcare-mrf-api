# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Three Rivers Preferred listings into Plan-Net M5 resources."""

from __future__ import annotations

import hashlib
import re
from collections import Counter, defaultdict

from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY as _BASE_NUCC_BY_SPECIALTY
from process.cofinity_directory_normalization import parse_clinician_name
from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.parkview_signature_care_directory_normalization import _EXTRA_NUCC_BY_SPECIALTY
from process.three_rivers_preferred_directory_contract import NETWORK_NAME, URN, split_city_line
from process.vsp_directory_contract import canonical_json

MANAGER_ORG_ID = "three-rivers-preferred-medpartners"
NETWORK_ORG_ID = "three-rivers-preferred-network"

_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_TYPE_CS = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NUCC_SYSTEM = "http://nucc.org/provider-taxonomy"
_UNSPECIFIED_SPECIALTY = "UNKNOWN/NONE AVAILABLE"
_NUCC_BY_SPECIALTY = {
    **_BASE_NUCC_BY_SPECIALTY,
    **_EXTRA_NUCC_BY_SPECIALTY,
    "ADDICTION COUNSELING": ("101YA0400X", "Addiction (Substance Use Disorder) Counselor"),
    "ALLERGY & IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "ALLERGY AND IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "AMBULANCE": ("341600000X", "Ambulance"),
    "ANATOMIC PATHOLOGY": ("207ZP0101X", "Anatomic Pathology"),
    "ANATOMIC PATHOLOGY & CLINICAL PATHOLOGY": ("207ZP0102X", "Anatomic Pathology & Clinical Pathology"),
    "ANESTHESIOLOGIST ASSISTANT": ("367H00000X", "Anesthesiologist Assistant"),
    "AUDIOLOGIST": ("231H00000X", "Audiologist"),
    "CARDIAC ELECTROPHYSIOLOGY": ("207RC0001X", "Clinical Cardiac Electrophysiology"),
    "CARDIOTHORACIC SURGERY": ("208G00000X", "Thoracic Surgery (Cardiothoracic Vascular Surgery)"),
    "CERTIFIED REGISTERED NURSE ANESTHETIST": ("367500000X", "Nurse Anesthetist, Certified Registered"),
    "CHILD & ADOLESCENT PSYCHIATRY": ("2084P0804X", "Child & Adolescent Psychiatry"),
    "CLINICAL CARDIAC ELECTROPHYSIOLOGY": ("207RC0001X", "Clinical Cardiac Electrophysiology"),
    "CLINICAL SOCIAL WORKER": ("1041C0700X", "Clinical Social Worker"),
    "COLON & RECTAL SURGERY": ("208C00000X", "Colon & Rectal Surgery"),
    "COLON AND RECTAL SURGERY": ("208C00000X", "Colon & Rectal Surgery"),
    "COUNSELOR-MENTAL HEALTH": ("101YM0800X", "Mental Health Counselor"),
    "DERMATOPATHOLOGY": ("207ND0900X", "Dermatopathology"),
    "DIETICIAN": ("133V00000X", "Dietitian, Registered"),
    "DIETITIAN, REGISTERED": ("133V00000X", "Dietitian, Registered"),
    "DME MEDICAL SUPPLIER": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "ELECTROPHYSIOLOGY": ("207RC0001X", "Clinical Cardiac Electrophysiology"),
    "ENDOCRINOLOGY, DIABETES & METABOLISM": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "ENT (OTOLARYNGOLOGY)": ("207Y00000X", "Otolaryngology"),
    "FAMILY PRACTICE": ("207Q00000X", "Family Medicine"),
    "GENERAL PRACTICE": ("208D00000X", "General Practice"),
    "GENETIC COUNSELING": ("170300000X", "Genetic Counselor, MS"),
    "GYNECOLOGIC ONCOLOGY": ("207VX0201X", "Gynecologic Oncology"),
    "HEARING AID EQUIPMENT": ("332S00000X", "Hearing Aid Equipment"),
    "HEMATOLOGY": ("207RH0000X", "Hematology"),
    "HEMATOLOGY/ONCOLOGY": ("207RH0003X", "Hematology & Oncology"),
    "HOME HEALTH CARE": ("251E00000X", "Home Health"),
    "HOSPICE": ("251G00000X", "Hospice Care, Community Based"),
    "HOSPICE AND PALLIATIVE MEDICINE": ("207RH0002X", "Hospice and Palliative Medicine"),
    "INDEPENDENT LAB": ("291U00000X", "Clinical Medical Laboratory"),
    "INTERVENTIONAL CARDIOLOGY": ("207RI0011X", "Interventional Cardiology"),
    "INTERVENTIONAL PAIN MEDICINE": ("208VP0014X", "Interventional Pain Medicine"),
    "INTERVENTIONAL RADIOLOGY": ("2085R0204X", "Vascular & Interventional Radiology"),
    "LABORATORY": ("291U00000X", "Clinical Medical Laboratory"),
    "LICENSED MENTAL HEALTH COUNSEL": ("101YM0800X", "Mental Health Counselor"),
    "LONG TERM ACUTE CARE FACILITY": ("282E00000X", "Long Term Care Hospital"),
    "MARRIAGE & FAMILY THERAPIST": ("106H00000X", "Marriage & Family Therapist"),
    "MATERNAL & FETAL MEDICINE": ("207VM0101X", "Maternal & Fetal Medicine"),
    "MATERNAL FETAL MEDICINE": ("207VM0101X", "Maternal & Fetal Medicine"),
    "MEDICAL ONCOLOGY": ("207RX0202X", "Medical Oncology"),
    "MEDICAL SUPPLIES": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "MIDWIFE, CERTIFIED NURSE": ("367A00000X", "Advanced Practice Midwife"),
    "NEONATAL-PERINATAL MEDICINE": ("2080N0001X", "Neonatal-Perinatal Medicine"),
    "NEONATOLOGY": ("2080N0001X", "Neonatal-Perinatal Medicine"),
    "NEONATOLOGY/PERINATOLOGY": ("2080N0001X", "Neonatal-Perinatal Medicine"),
    "NEUROLOGICAL SURGERY": ("207T00000X", "Neurological Surgery"),
    "NEUROPSYCHOLOGIST": ("103G00000X", "Clinical Neuropsychologist"),
    "NEURORADIOLOGY": ("2085N0700X", "Neuroradiology"),
    "NEUROSURGERY": ("207T00000X", "Neurological Surgery"),
    "NUCLEAR MEDICINE": ("207U00000X", "Nuclear Medicine"),
    "NURSE ANESTHETIST, CERTIFIED REGISTERED": ("367500000X", "Nurse Anesthetist, Certified Registered"),
    "NURSE MIDWIFE": ("367A00000X", "Advanced Practice Midwife"),
    "NURSE PRACTITIONER-ACUTE CARE": ("363LA2100X", "Acute Care Nurse Practitioner"),
    "NURSE PRACTITIONER-ADULT HEALTH": ("363LA2200X", "Adult Health Nurse Practitioner"),
    "NURSE PRACTITIONER-FAMILY": ("363LF0000X", "Family Nurse Practitioner"),
    "NURSE PRACTITIONER-GERONTOLOGY": ("363LG0600X", "Gerontology Nurse Practitioner"),
    "NURSE PRACTITIONER-NEONATAL": ("363LN0000X", "Neonatal Nurse Practitioner"),
    "NURSE PRACTITIONER-PEDIATRICS": ("363LP0200X", "Pediatric Nurse Practitioner"),
    "NURSE PRACTITIONER-PRIMARY CARE": ("363LP2300X", "Primary Care Nurse Practitioner"),
    "NURSE PRACTITIONER-PSYCHIATRIC/MENTAL HEALTH": ("363LP0808X", "Psychiatric/Mental Health Nurse Practitioner"),
    "NURSE PRACTITIONER-WOMEN'S HEALTH": ("363LW0102X", "Women's Health Nurse Practitioner"),
    "OB/GYN": ("207V00000X", "Obstetrics & Gynecology"),
    "OBSTETRICS": ("207VX0000X", "Obstetrics"),
    "OCCUPATIONAL MEDICINE": ("2083X0100X", "Occupational Medicine"),
    "OCCUPATIONAL THERAPIST": ("225X00000X", "Occupational Therapist"),
    "ONCOLOGY": ("207RX0202X", "Medical Oncology"),
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "ORTHOPEDICS HAND SURGERY": ("207XS0106X", "Orthopaedic Hand Surgery"),
    "PEDIATRIC CARDIOLOGY": ("2080P0202X", "Pediatric Cardiology"),
    "PEDIATRIC CRITICAL CARE": ("2080P0203X", "Pediatric Critical Care Medicine"),
    "PEDIATRIC DERMATOLOGY": ("207NP0225X", "Pediatric Dermatology"),
    "PEDIATRIC EMERGENCY MEDICINE": ("2080P0204X", "Pediatric Emergency Medicine"),
    "PEDIATRIC ENDOCRINOLOGY": ("2080P0205X", "Pediatric Endocrinology"),
    "PEDIATRIC ENT": ("207YP0228X", "Pediatric Otolaryngology"),
    "PEDIATRIC GASTROENTEROLOGY": ("2080P0206X", "Pediatric Gastroenterology"),
    "PEDIATRIC HEMATOLOGY/ONCOLOGY": ("2080P0207X", "Pediatric Hematology & Oncology"),
    "PEDIATRIC INFECTIOUS DISEASE": ("2080P0208X", "Pediatric Infectious Diseases"),
    "PEDIATRIC INFECTIOUS DISEASES": ("2080P0208X", "Pediatric Infectious Diseases"),
    "PEDIATRIC NEUROLOGY": ("2084N0402X", "Neurology with Special Qualifications in Child Neurology"),
    "PEDIATRIC PULMONARY": ("2080P0214X", "Pediatric Pulmonology"),
    "PEDIATRIC RADIOLOGY": ("2085P0229X", "Pediatric Radiology"),
    "PEDIATRIC RHEUMATOLOGY": ("2080P0216X", "Pediatric Rheumatology"),
    "PEDIATRIC SURGERY": ("2086S0120X", "Pediatric Surgery"),
    "PEDIATRIC UROLOGY": ("2088P0231X", "Pediatric Urology"),
    "PHARMACIST": ("183500000X", "Pharmacist"),
    "PHYSIATRIST": ("208100000X", "Physical Medicine & Rehabilitation"),
    "PHYSICAL AND MEDICAL REHAB": ("208100000X", "Physical Medicine & Rehabilitation"),
    "PHYSICAL THERAPIST": ("225100000X", "Physical Therapist"),
    "PHYSICIAN ASSISTANT-MEDICAL": ("363AM0700X", "Medical Physician Assistant"),
    "PHYSICIAN ASSISTANT-SURGICAL": ("363AS0400X", "Surgical Physician Assistant"),
    "PODIATRIST": ("213E00000X", "Podiatrist"),
    "PODIATRIST-FOOT & ANKLE SURGERY": ("213ES0103X", "Foot & Ankle Surgery Podiatrist"),
    "PROSTHETIC ORTHOTIC": ("335E00000X", "Prosthetic/Orthotic Supplier"),
    "PSYCHOLOGIST": ("103T00000X", "Psychologist"),
    "PSYCHOLOGIST-CLINICAL": ("103TC0700X", "Clinical Psychologist"),
    "RADIOLOGY": ("2085R0202X", "Diagnostic Radiology"),
    "RENAL DIALYSIS FACILITY": ("261QE0700X", "End-Stage Renal Disease (ESRD) Treatment"),
    "REPRODUCTIVE ENDOCRINOLOGY": ("207VE0102X", "Reproductive Endocrinology"),
    "SKILLED NURSING FACILITY": ("314000000X", "Skilled Nursing Facility"),
    "SLEEP MEDICINE": ("207RS0012X", "Sleep Medicine"),
    "SOCIAL WORKER": ("104100000X", "Social Worker"),
    "SOCIAL WORKER - CLINICAL": ("1041C0700X", "Clinical Social Worker"),
    "SPEECH PATHOLOGIST": ("235Z00000X", "Speech-Language Pathologist"),
    "SPEECH-LANGUAGE PATHOLOGIST": ("235Z00000X", "Speech-Language Pathologist"),
    "SUBSTANCE ABUSE REHAB": ("324500000X", "Substance Abuse Rehabilitation Facility"),
    "SURGICAL CRITICAL CARE": ("2086S0102X", "Surgical Critical Care"),
    "SURGICAL ONCOLOGY": ("2086X0206X", "Surgical Oncology"),
    "TRAUMA SURGERY": ("2086S0127X", "Trauma Surgery"),
    "URGENT CARE FACILITY": ("261QU0200X", "Urgent Care Clinic/Center"),
    "UROGYNECOLOGY": ("207VF0040X", "Urogynecology and Reconstructive Pelvic Surgery (Obstetrics & Gynecology)"),
    "VASCULAR NEUROLOGY": ("2084V0102X", "Vascular Neurology"),
    "VASCULAR SURGERY": ("2086S0129X", "Vascular Surgery"),
}
# NUCC sections 25-34 hold agencies, facilities, laboratories, suppliers, and transport.
_FACILITY_CODE_RE = re.compile(r"2[5-9]|3[0-4]")


def _key(text):
    return re.sub(r"[^A-Z0-9]+", " ", text.upper()).strip()


def _identifier(kind, *parts):
    digest = hashlib.sha256(canonical_json(parts).encode("utf-8")).hexdigest()[:32]
    return f"three-rivers-preferred-{kind}-{digest}"


def _reference(family, identifier):
    return {"reference": f"{family}/{identifier}"}


def _merged(rows, field):
    return sorted({row[field] for row in rows if row[field]})


def _specialties(rows):
    label_by_key = {row["specialty"].upper(): row["specialty"] for row in rows}
    label_by_key.pop(_UNSPECIFIED_SPECIALTY, None)
    concepts = []
    for key, label in sorted(label_by_key.items()):
        nucc = _NUCC_BY_SPECIALTY.get(key)
        codings = [{"system": _NUCC_SYSTEM, "code": nucc[0], "display": nucc[1]}] if nucc else []
        codings.append({"system": f"urn:{URN}:specialty", "code": key, "display": label})
        concepts.append({"coding": codings, "text": nucc[1] if nucc else label})
    return concepts


def directory_rows(listings):
    """Join each usable listing with its stable organization, office, and clinician keys."""
    rows = []
    for listing in listings:
        place = split_city_line(listing.city_line)
        if place is None or not listing.street:
            continue
        city, state, postal_code = place
        family, given, suffixes, _credentials = parse_clinician_name(listing.name)
        group = listing.group or listing.name
        organization = _identifier("org", listing.tin, _key(group))
        practice = listing.tin or organization
        rows.append(
            {
                **listing._asdict(),
                "group": group,
                "city": city,
                "state": state,
                "postal_code": postal_code,
                "family": family,
                "given": given,
                "suffixes": suffixes,
                "organization": organization,
                "location": _identifier("loc", organization, _key(listing.street), _key(city), state, postal_code[:5]),
                "provider": _identifier("prac", practice, _key(listing.name)) if listing.name else "",
            }
        )
    return rows


def _office_key(row):
    return f"{row['location']}:{row['phone']}"


async def resolve_npis(directory, rows, cancel_check):
    """Resolve clinicians against the indexed NPI and address reference in bounded reads."""
    office_by_id, clinician_by_pair = {}, {}
    for row in rows:
        if not row["name"]:
            continue
        office_id = _office_key(row)
        office_by_id[office_id] = {
            "Address1": row["street"],
            "City": row["city"],
            "State": row["state"],
            "Zip": row["postal_code"],
            "ContactPhone": row["phone"],
        }
        clinician_by_pair[office_id, row["provider"]] = (
            office_id,
            row["provider"],
            row["state"],
            {"ProviderLastName": row["family"], "ProviderFirstName": " ".join(row["given"])},
        )
    entries = tuple(clinician_by_pair[pair] for pair in sorted(clinician_by_pair))
    keys_by_office = compute_office_address_keys(office_by_id)
    index = await load_reference_index_from_db(directory, office_by_id, entries, keys_by_office, cancel_check)
    return [
        list(match) for match in resolve_clinicians_from_reference_index(office_by_id, entries, keys_by_office, index)
    ]


def _organization(identifier, rows):
    """Emit one practice or facility, withholding a tax ID that may belong to a person."""
    name_words = set(_key(rows[0]["group"]).split())
    is_facility = any(
        not row["name"] and _FACILITY_CODE_RE.match(_NUCC_BY_SPECIALTY.get(row["specialty"].upper(), ("",))[0])
        for row in rows
    )
    resource_map = {
        "resourceType": "Organization",
        "id": identifier,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
        "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "fac" if is_facility else "prvgrp"}]}],
        "name": rows[0]["group"],
    }
    if rows[0]["tin"] and not any(
        name_words.intersection(_key(row["family"]).split()) for row in rows if row["family"]
    ):
        resource_map["identifier"] = [{"system": f"urn:{URN}:tax-id", "value": rows[0]["tin"]}]
    return resource_map


def _location(identifier, rows):
    row = rows[0]
    resource_map = {
        "resourceType": "Location",
        "id": identifier,
        "status": "active",
        "meta": {"profile": [_PLAN_NET + "plannet-Location"]},
        "name": row["group"],
        "address": {
            "line": [row["street"]],
            "city": row["city"],
            "state": row["state"],
            "postalCode": row["postal_code"],
            "country": "US",
        },
        "managingOrganization": _reference("Organization", row["organization"]),
    }
    if phones := Counter(row["phone"] for row in rows if row["phone"]):
        main_phone = min(phones, key=lambda phone: (-phones[phone], phone))
        resource_map["telecom"] = [{"system": "phone", "value": main_phone}]
    return resource_map


def _with_membership_details(resource_map, rows):
    if phones := _merged(rows, "phone"):
        resource_map["telecom"] = [{"system": "phone", "value": phone} for phone in phones]
    if effective := _merged(rows, "effective"):
        resource_map["period"] = {"start": effective[0]}
    if specialties := _specialties(rows):
        resource_map["specialty"] = specialties
    return resource_map


def _affiliation(organization, location, rows):
    resource_map = {
        "resourceType": "OrganizationAffiliation",
        "id": _identifier("aff", organization, location),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-OrganizationAffiliation"]},
        "organization": _reference("Organization", MANAGER_ORG_ID),
        "participatingOrganization": _reference("Organization", organization),
        "location": [_reference("Location", location)],
        "network": [_reference("Organization", NETWORK_ORG_ID)],
    }
    return _with_membership_details(resource_map, rows)


def _practitioner(identifier, npi, rows):
    fullest = max(rows, key=lambda row: (len(" ".join(row["given"])), row["name"]))
    name_by_part = {"family": fullest["family"]}
    if fullest["given"]:
        name_by_part["given"] = fullest["given"]
    if suffixes := sorted({suffix for row in rows for suffix in row["suffixes"]}):
        name_by_part["suffix"] = suffixes
    identifiers = [{"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}] if npi else []
    identifiers += [{"system": f"urn:{URN}:provider", "value": provider} for provider in _merged(rows, "provider")]
    resource_map = {
        "resourceType": "Practitioner",
        "id": identifier,
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-Practitioner"]},
        "identifier": identifiers,
        "name": [name_by_part],
    }
    credentials = sorted({part.strip() for row in rows for part in row["credentials"].split(",") if part.strip()})
    if credentials:
        resource_map["qualification"] = [{"code": {"text": credential}} for credential in credentials]
    return resource_map


def _practitioner_role(practitioner, location, rows):
    resource_map = {
        "resourceType": "PractitionerRole",
        "id": _identifier("role", practitioner, location),
        "active": True,
        "meta": {"profile": [_PLAN_NET + "plannet-PractitionerRole"]},
        "practitioner": _reference("Practitioner", practitioner),
        "organization": _reference("Organization", rows[0]["organization"]),
        "location": [_reference("Location", location)],
        "extension": [
            {"url": _PLAN_NET + "network-reference", "valueReference": _reference("Organization", NETWORK_ORG_ID)}
        ],
    }
    return _with_membership_details(resource_map, rows)


def _network_organizations():
    return [
        {
            "resourceType": "Organization",
            "id": MANAGER_ORG_ID,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-Organization"]},
            "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "payer"}]}],
            "name": "MedPartners",
        },
        {
            "resourceType": "Organization",
            "id": NETWORK_ORG_ID,
            "active": True,
            "meta": {"profile": [_PLAN_NET + "plannet-Network"]},
            "type": [{"coding": [{"system": _ORG_TYPE_CS, "code": "ntwk"}]}],
            "partOf": _reference("Organization", MANAGER_ORG_ID),
            "name": NETWORK_NAME,
            "alias": ["TRP", "Three Rivers Preferred PPO"],
        },
    ]


def _rows_by_resource(rows, matches):
    """Assign every row to the resources it describes; only a row with a clinician yields a role."""
    npis_by_provider = defaultdict(set)
    for _office_id, provider, npi, _tier in matches:
        npis_by_provider[provider].add(npi)
    ambiguous = {(office_id, provider) for office_id, provider, _npi, tier in matches if tier.startswith("ambiguous")}
    members_by_kind = {
        kind: defaultdict(list) for kind in ("organization", "location", "affiliation", "practitioner", "role")
    }
    for row in rows:
        organization, location = row["organization"], row["location"]
        members_by_kind["organization"][organization].append(row)
        members_by_kind["location"][location].append(row)
        if not row["name"]:
            members_by_kind["affiliation"][organization, location].append(row)
            continue
        # One tax ID and full name is one clinician, so a single resolved NPI covers every office,
        # except an office where the resolver refused to choose between several candidates.
        resolved = npis_by_provider[row["provider"]] - {None}
        is_ambiguous = (_office_key(row), row["provider"]) in ambiguous
        npi = next(iter(resolved)) if len(resolved) == 1 and not is_ambiguous else None
        practitioner = f"three-rivers-preferred-npi-{npi}" if npi else row["provider"]
        members_by_kind["practitioner"][practitioner, npi].append(row)
        members_by_kind["role"][practitioner, location].append(row)
    return members_by_kind


def normalize(rows, matches):
    """Build Plan-Net resources; rows without a clinician stay at organization level."""
    members_by_kind = _rows_by_resource(rows, matches)
    resources = _network_organizations()
    resources += [_organization(identifier, members) for identifier, members in members_by_kind["organization"].items()]
    resources += [_location(identifier, members) for identifier, members in members_by_kind["location"].items()]
    for kind, build in (
        ("affiliation", _affiliation),
        ("practitioner", _practitioner),
        ("role", _practitioner_role),
    ):
        resources += [build(*identity, members) for identity, members in members_by_kind[kind].items()]
    resources.sort(key=lambda resource: (resource["resourceType"], resource["id"]))
    facts_by_name = {
        "resource_counts": dict(Counter(resource["resourceType"] for resource in resources)),
        "npi_resolution_by_tier": dict(sorted(Counter(match[3] for match in matches).items())),
        "practitioners_with_npi": sum(npi is not None for _practitioner_id, npi in members_by_kind["practitioner"]),
        "group_level_rows": sum(not row["name"] for row in rows),
        "group_level_organizations": len(
            {organization for organization, _location_id in members_by_kind["affiliation"]}
        ),
    }
    return resources, facts_by_name
