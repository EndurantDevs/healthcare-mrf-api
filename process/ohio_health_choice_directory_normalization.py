# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Join the Ohio Health Choice network rosters into one set of Plan-Net resources."""

from __future__ import annotations

from collections import Counter

from process.cofinity_directory_normalization import _NUCC_BY_SPECIALTY
from process.ohio_health_choice_directory_contract import (
    FACILITIES,
    NETWORKS,
    ORG_NAME,
    RESOURCE_TYPES,
    URN,
    parse_person_name,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.provider_roster_directory_normalization import (
    _NPI,
    _PLANNET,
    _id,
    _organization,
    _reference,
    _resource,
)

_NUCC = "http://nucc.org/provider-taxonomy"
_FACILITY_SUFFIX = " (FAC)"
_SEX_BY_GENDER = {"FEMALE": "F", "MALE": "M"}
# Publisher labels with one exact taxonomy meaning. Other labels keep only the publisher's text.
_NUCC_BY_LABEL = {
    **_NUCC_BY_SPECIALTY,
    "ALLERGY & IMMUNOLOGY": ("207K00000X", "Allergy & Immunology"),
    "AMBULANCE": ("341600000X", "Ambulance"),
    "AUDIOLOGY SERVICES": ("231H00000X", "Audiologist"),
    "BEHAVIORAL ANALYSIS": ("103K00000X", "Behavior Analyst"),
    "CERTIFIED NURSE MIDWIFE": ("367A00000X", "Advanced Practice Midwife"),
    "CERTIFIED NURSE PRACTITIONER": ("363L00000X", "Nurse Practitioner"),
    "CHILD & ADOLESCENT PSYCHIATRY": ("2084P0804X", "Child & Adolescent Psychiatry"),
    "CHIROPRACTOR": ("111N00000X", "Chiropractor"),
    "CLINICAL NURSE SPECIALIST": ("364S00000X", "Clinical Nurse Specialist"),
    "DIALYSIS CENTER": ("261QE0700X", "End-Stage Renal Disease (ESRD) Treatment Clinic/Center"),
    "DURABLE MEDICAL EQUIPMENT": ("332B00000X", "Durable Medical Equipment & Medical Supplies"),
    "ENDOCRINOLOGY, DIABETES & METABOLISM": ("207RE0101X", "Endocrinology, Diabetes & Metabolism"),
    "HEMATOLOGY/ONCOLOGY": ("207RH0003X", "Hematology & Oncology"),
    "HOME HEALTH CARE": ("251E00000X", "Home Health"),
    "HOME INFUSION CARE": ("251F00000X", "Home Infusion"),
    "HOSPICE": ("251G00000X", "Community Based Hospice Care"),
    "INDEPENDENT SOCIAL WORK": ("1041C0700X", "Clinical Social Worker"),
    "INFECTIOUS DISEASE": ("207RI0200X", "Infectious Disease"),
    "INTERVENTIONAL CARDIOLOGY": ("207RI0011X", "Interventional Cardiology"),
    "LABORATORY": ("291U00000X", "Clinical Medical Laboratory"),
    "LONG TERM ACUTE CARE HOSPITAL": ("282E00000X", "Long Term Care Hospital"),
    "MEDICAL ONCOLOGY": ("207RX0202X", "Medical Oncology"),
    "NEUROLOGICAL SURGERY": ("207T00000X", "Neurological Surgery"),
    "OPTOMETRIST": ("152W00000X", "Optometrist"),
    "ORTHOTICS AND PROSTHETICS": ("335E00000X", "Prosthetic/Orthotic Supplier"),
    "PEDIATRIC CARDIOLOGY": ("2080P0202X", "Pediatric Cardiology"),
    "PHARMACY": ("333600000X", "Pharmacy"),
    "PHYSICIAN ASSISTANT": ("363A00000X", "Physician Assistant"),
    "PLASTIC SURGERY": ("208200000X", "Plastic Surgery"),
    "PROFESSIONAL CLINICAL COUNSELING": ("101YP2500X", "Professional Counselor"),
    "REGISTERED DIETITIAN": ("133V00000X", "Registered Dietitian"),
    "SKILLED NURSING FACILITY": ("314000000X", "Skilled Nursing Facility"),
    "SLEEP DISORDER CLINIC": ("261QS1200X", "Sleep Disorder Diagnostic Clinic/Center"),
    "SURGERY (GENERAL)": ("208600000X", "Surgery"),
    "SURGICAL CENTER": ("261QA1903X", "Ambulatory Surgical Clinic/Center"),
    "URGENT CARE CENTER": ("261QU0200X", "Urgent Care Clinic/Center"),
    "VASCULAR SURGERY": ("2086S0129X", "Vascular Surgery"),
}


class DirectoryRoster:
    """Network memberships by clinician-office and by facility, keyed only by published values."""

    def __init__(self):
        self.address_by_site = {}
        self.offices_by_id = {}
        self.site_by_office = {}
        self.gender_by_clinician = {}
        self.networks_by_clinician_office = {}
        self.networks_by_facility = {}

    def add(self, network_id, provider_type, providers):
        """Merge one complete export. The practitioner rosters also repeat some facilities, marked (FAC)."""
        for provider in providers:
            address = (provider.address, provider.suite, provider.city, provider.state, provider.zip_code)
            site_id = _id("site", *address)
            self.address_by_site.setdefault(site_id, address)
            if provider_type == FACILITIES or provider.name.endswith(_FACILITY_SUFFIX):
                facility = (provider.name.removesuffix(_FACILITY_SUFFIX), site_id)
                networks, specialties, phones = self.networks_by_facility.setdefault(facility, (set(), set(), set()))
                networks.add(network_id)
                specialties.add(provider.specialty)
                phones.add(provider.phone)
                continue
            office_id = self._office_id(site_id, address, provider.phone)
            clinician = (provider.name, provider.specialty)
            if provider.gender:
                self.gender_by_clinician.setdefault(clinician, set()).add(provider.gender)
            self.networks_by_clinician_office.setdefault((office_id, clinician), set()).add(network_id)

    def _office_id(self, site_id, address, phone):
        """Keep the phone in the matching key: one street address can hold many practices."""
        office_id = _id("office", site_id, phone)
        if office_id not in self.offices_by_id:
            fields = ("Address1", "Address2", "City", "State", "Zip", "ContactPhone")
            self.offices_by_id[office_id] = dict(zip(fields, (*address, phone), strict=True))
            self.site_by_office[office_id] = site_id
        return office_id

    def gender(self, clinician):
        """Return the published gender unless the rosters contradict each other."""
        genders = self.gender_by_clinician.get(clinician, ())
        return next(iter(genders)) if len(genders) == 1 else ""

    def clinician_entries(self):
        """Describe each clinician-office for the shared NPI resolver in a stable order."""
        for office_id, clinician in sorted(self.networks_by_clinician_office):
            family, given, _suffix, _credential = parse_person_name(clinician[0])
            yield (
                office_id,
                clinician,
                self.offices_by_id[office_id]["State"],
                {
                    "ProviderLastName": family,
                    "ProviderFirstName": " ".join(given),
                    "ProviderSex": _SEX_BY_GENDER.get(self.gender(clinician), ""),
                },
            )


def _specialties(labels, urn=URN):
    concepts = []
    for label in sorted(labels):
        codings = [{"system": f"urn:{urn}:specialty", "code": label, "display": label}]
        if nucc := _NUCC_BY_LABEL.get(label):
            codings.insert(0, {"system": _NUCC, "code": nucc[0], "display": nucc[1]})
        concepts.append({"coding": codings, "text": label})
    return concepts


def _phones(phones):
    contact_points = [{"system": "phone", "value": phone, "use": "work"} for phone in sorted(filter(None, phones))]
    return {"telecom": contact_points} if contact_points else {}


def _network_references(network_ids):
    return [_reference("Organization", _id("network", network_id)) for network_id in sorted(network_ids)]


class NormalizedDirectory:
    """Countable resources that are built only while the candidate writer reads them."""

    def __init__(self, roster, npi_by_clinician_office, *, org_name=ORG_NAME, networks=NETWORKS, urn=URN):
        self._roster = roster
        self._org_name = org_name
        self._networks = networks
        self._urn = urn
        self._practitioners = {}
        self._roles = {}
        self._used_sites = {site_id for _name, site_id in roster.networks_by_facility}
        self.clinician_offices_with_npi = 0
        for (office_id, clinician), network_ids in sorted(roster.networks_by_clinician_office.items()):
            npi = npi_by_clinician_office.get((office_id, clinician))
            npi = npi if is_valid_npi(npi) else None
            self.clinician_offices_with_npi += npi is not None
            practitioner_id = f"npi-{npi}" if npi else _id("practitioner", *clinician)
            self._practitioners.setdefault(practitioner_id, (npi, set()))[1].add(clinician)
            site_id = roster.site_by_office[office_id]
            self._used_sites.add(site_id)
            role = self._roles.setdefault((practitioner_id, site_id), (set(), set(), set()))
            role[0].update(network_ids)
            role[1].add(clinician[1])
            role[2].add(roster.offices_by_id[office_id]["ContactPhone"])
        self.practitioners_with_npi = sum(npi is not None for npi, _clinicians in self._practitioners.values())
        facility_count = len(roster.networks_by_facility)
        self.resource_counts = dict(
            zip(
                RESOURCE_TYPES,
                (
                    len(self._used_sites),
                    1 + len(self._networks) + facility_count,
                    facility_count,
                    len(self._practitioners),
                    len(self._roles),
                ),
                strict=True,
            )
        )

    def iter_resources(self):
        """Yield each resource once, grouped by family in the candidate writer's order."""
        yield from self._locations()
        yield from self._organizations()
        yield from self._affiliations()
        for practitioner_id, (npi, clinicians) in sorted(self._practitioners.items()):
            yield self._practitioner(practitioner_id, npi, sorted(clinicians))
        for (practitioner_id, site_id), (network_ids, specialties, phones) in sorted(self._roles.items()):
            yield _resource(
                "PractitionerRole",
                _id("role", practitioner_id, site_id),
                active=True,
                practitioner=_reference("Practitioner", practitioner_id),
                location=[_reference("Location", site_id)],
                specialty=_specialties(specialties, self._urn),
                extension=[
                    {"url": _PLANNET + "network-reference", "valueReference": network}
                    for network in _network_references(network_ids)
                ],
                **_phones(phones),
            )

    def _locations(self):
        for site_id in sorted(self._used_sites):
            street, suite, city, state, zip_code = self._roster.address_by_site[site_id]
            yield _resource(
                "Location",
                site_id,
                status="active",
                address={
                    "line": [street, suite] if suite else [street],
                    "city": city,
                    "state": state,
                    "postalCode": zip_code,
                    "country": "US",
                },
            )

    def _organizations(self):
        payer = _organization("payer", self._org_name, "payer")
        yield payer
        for network in self._networks:
            yield _organization(
                _id("network", network.network_id),
                network.name,
                "ntwk",
                identifier=[{"system": f"urn:{self._urn}:network-id", "value": network.network_id}],
                partOf=_reference("Organization", payer["id"]),
            )
        for facility, (_networks, _specialty, phones) in sorted(self._roster.networks_by_facility.items()):
            yield _organization(_id("facility", *facility), facility[0], "fac", **_phones(phones))

    def _affiliations(self):
        for facility, (network_ids, specialties, phones) in sorted(self._roster.networks_by_facility.items()):
            yield _resource(
                "OrganizationAffiliation",
                _id("affiliation", *facility),
                active=True,
                organization=_reference("Organization", "payer"),
                participatingOrganization=_reference("Organization", _id("facility", *facility)),
                location=[_reference("Location", facility[1])],
                network=_network_references(network_ids),
                specialty=_specialties(specialties, self._urn),
                **_phones(phones),
            )

    def _practitioner(self, practitioner_id, npi, clinicians):
        """Describe one person. Rosters that name the same NPI differently keep the fullest name."""
        family, given, suffix, _credential = max(
            (parse_person_name(name) for name, _specialty in clinicians), key=lambda parsed: (len(parsed[1]), parsed)
        )
        credentials = {parse_person_name(name)[3] for name, _specialty in clinicians} - {""}
        genders = {self._roster.gender(clinician) for clinician in clinicians} - {""}
        name_by_field = {"family": family, "given": list(given), "suffix": [suffix] if suffix else []}
        fields_by_name = {
            "identifier": [{"system": _NPI, "value": npi}] if npi else [],
            "gender": next(iter(genders)).lower() if len(genders) == 1 else "",
            "qualification": [{"code": {"text": credential}} for credential in sorted(credentials)],
        }
        return _resource(
            "Practitioner",
            practitioner_id,
            active=True,
            name=[{field: value for field, value in name_by_field.items() if value}],
            **{field: value for field, value in fields_by_name.items() if value},
        )


def count_tiers(resolutions):
    """Summarize how each clinician-office was matched to an NPI, or why it was not."""
    return dict(sorted(Counter(tier for *_pair, tier in resolutions).items()))
