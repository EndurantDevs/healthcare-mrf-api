# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Join the provider pages of one health system into Plan-Net resources, with an optional clinic network."""

from __future__ import annotations

import re
from collections import Counter
from typing import NamedTuple

from process.provider_roster_directory_normalization import (
    _NPI,
    _PLANNET,
    _id,
    _organization,
    _reference,
    _resource,
)

# A box is where mail goes: never an office, and not the suite of the street address it is printed with.
PO_BOX = re.compile(r"P\.?\s*O\.?\s*Box\b", re.I)
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})


class Office(NamedTuple):
    """One office of one clinician, as printed on the provider page."""

    name: str
    street: str
    suite: str
    city: str
    state: str
    zip_code: str
    phone: str


class Profile(NamedTuple):
    """One provider page. Entries without a complete street address are counted, not kept."""

    npi: str
    name: str
    specialties: tuple[str, ...]
    offices: tuple[Office, ...]
    unusable_offices: int
    sex: str = ""


def parse_person_name(listed_name):
    """Split 'First Middle Last, Jr., MD, PhD' into a FHIR name and the listed credentials."""
    parts = [part.strip() for part in listed_name.split(",")]
    tokens, qualifiers = parts[0].split(), parts[1:]
    suffixes = [part for part in qualifiers if part.rstrip(".").upper() in _SUFFIXES]
    if len(tokens) > 2 and tokens[-1].rstrip(".").upper() in _SUFFIXES:
        suffixes.insert(0, tokens.pop())
    name_by_field = {"text": listed_name, "family": " ".join(tokens[-1:]), "given": tokens[:-1], "suffix": suffixes}
    credentials = [part for part in qualifiers if part and part not in suffixes]
    return {field: value for field, value in name_by_field.items() if value}, credentials


def _telecom(phones):
    digits = sorted({re.sub(r"\D", "", phone)[-10:] for phone in phones})
    contacts = [
        {"system": "phone", "value": f"({number[:3]}) {number[3:6]}-{number[6:]}", "use": "work"}
        for number in digits
        if len(number) == 10
    ]
    return {"telecom": contacts} if contacts else {}


def _specialty(urn, label):
    # A nurse practitioner can be listed under Family Medicine, so a label is not a physician taxonomy code.
    return {"coding": [{"system": f"urn:{urn}:specialty", "code": label, "display": label}], "text": label}


class _Directory:
    """Clinicians by NPI and offices by name and address, merged across pages."""

    def __init__(self, contract, profiles):
        self._contract = contract
        self._health_system_id = f"{contract.URN}-health-system"
        self._network_id = getattr(contract, "NETWORK_ORG_ID", None)
        self._network_name = getattr(contract, "NETWORK_NAME", contract.ORG_NAME)
        self._network_aliases = tuple(getattr(contract, "NETWORK_ALIASES", ()))
        self.sites = set()
        self.names_by_npi = {}
        self.specialties_by_npi = {}
        self.phones_by_role = {}
        for profile in profiles:
            self.names_by_npi.setdefault(profile.npi, set()).add(profile.name)
            self.specialties_by_npi.setdefault(profile.npi, set()).update(profile.specialties)
            for office in profile.offices:
                site = office._replace(phone="")
                self.sites.add(site)
                self.phones_by_role.setdefault((profile.npi, site), set()).add(office.phone)

    def resources(self):
        """Yield each resource once, grouped by family."""
        for site in sorted(self.sites):
            yield self._location(site)
        yield _organization(self._health_system_id, self._contract.ORG_NAME, "prvgrp")
        if self._network_id:
            yield _organization(
                self._network_id,
                self._network_name,
                "ntwk",
                partOf=_reference("Organization", self._health_system_id),
                identifier=[{"system": f"urn:{self._contract.URN}:network", "value": self._network_id}],
                **({"alias": list(self._network_aliases)} if self._network_aliases else {}),
            )
        practices = sorted({site.name for site in self.sites if site.name})
        for practice in practices:
            yield _organization(
                _id("practice", practice), practice, "prvgrp", partOf=_reference("Organization", self._health_system_id)
            )
        for practice in practices:
            yield _resource(
                "OrganizationAffiliation",
                _id("affiliation", practice),
                active=True,
                organization=_reference("Organization", self._health_system_id),
                participatingOrganization=_reference("Organization", _id("practice", practice)),
                location=[
                    _reference("Location", _id("site", *site)) for site in sorted(self.sites) if site.name == practice
                ],
            )
        for npi, names in sorted(self.names_by_npi.items()):
            yield self._practitioner(npi, max(names, key=lambda name: (len(name), name)))
        for (npi, site), phones in sorted(self.phones_by_role.items()):
            yield self._role(npi, site, phones)

    def _location(self, site):
        return _resource(
            "Location",
            _id("site", *site),
            status="active",
            address={
                "line": [line for line in (site.street, site.suite) if line],
                "city": site.city,
                "state": site.state,
                "postalCode": site.zip_code,
                "country": "US",
            },
            **({"name": site.name} if site.name else {}),
        )

    def _practitioner(self, npi, listed_name):
        name, credentials = parse_person_name(listed_name)
        return _resource(
            "Practitioner",
            f"npi-{npi}",
            active=True,
            identifier=[{"system": _NPI, "value": npi}],
            name=[name],
            **({"qualification": [{"code": {"text": text}} for text in credentials]} if credentials else {}),
        )

    def _role(self, npi, site, phones):
        practice = site.name and _id("practice", site.name)
        network_fields = (
            {
                "extension": [
                    {
                        "url": _PLANNET + "network-reference",
                        "valueReference": _reference("Organization", self._network_id),
                    }
                ]
            }
            if self._network_id
            else {}
        )
        return _resource(
            "PractitionerRole",
            _id("role", npi, *site),
            active=True,
            practitioner=_reference("Practitioner", f"npi-{npi}"),
            organization=_reference("Organization", practice or self._health_system_id),
            location=[_reference("Location", _id("site", *site))],
            specialty=[_specialty(self._contract.URN, label) for label in sorted(self.specialties_by_npi[npi])],
            **network_fields,
            **_telecom(phones),
        )


def normalize(contract, profiles):
    """Return the resources of every page that names a clinician and an office, with the counts of the rest."""
    used_profiles = [profile for profile in profiles if profile.npi and profile.name and profile.offices]
    resources = list(_Directory(contract, used_profiles).resources())
    counts = Counter(resource["resourceType"] for resource in resources)
    return resources, {
        "resource_counts": {family: counts[family] for family in contract.RESOURCE_TYPES},
        "profiles_used": len(used_profiles),
        "profiles_without_npi": sum(not profile.npi for profile in profiles),
        "profiles_without_office": sum(not profile.offices for profile in profiles),
        "offices_listed": sum(len(profile.offices) + profile.unusable_offices for profile in profiles),
        "unusable_offices": sum(profile.unusable_offices for profile in profiles),
        "practitioners_with_npi": counts["Practitioner"],
    }
