# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize Valenz Health provider search rosters into Plan-Net M5 FHIR resources."""

from __future__ import annotations

import re
from collections import Counter
from typing import Any

from process.clinician_name_matching import _SURNAME_PARTICLES
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.provider_roster_directory_normalization import (
    _NPI,
    _PLANNET,
    _id,
    _organization,
    _reference,
    _resource,
)
from process.valenz_health_directory_contract import (
    FACILITY_TYPE,
    ORG_NAME,
    RESOURCE_TYPES,
    URN,
)

_PERSON_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})
_TRAILING_CREDENTIALS = frozenset(
    {
        "MD",
        "DO",
        "NP",
        "PA",
        "PAC",
        "CRNA",
        "APRN",
        "FNP",
        "FNPC",
        "FNPBC",
        "ANP",
        "ARNP",
        "CNP",
        "PMHNP",
        "AGNP",
        "ACNP",
        "CNM",
        "DPM",
        "DDS",
        "DMD",
        "DC",
        "OD",
        "PHD",
        "PSYD",
        "LCSW",
        "LPC",
        "LPCC",
        "LMFT",
        "LMHC",
        "LCPC",
        "LSW",
        "MSW",
        "PT",
        "DPT",
        "OT",
        "OTR",
        "SLP",
        "AUD",
        "BCBA",
        "RD",
        "LD",
        "RN",
        "DNP",
        "MSN",
        "BSN",
        "MW",
        "MBBS",
        "LMT",
        "LAC",
        "RPH",
        "PHARMD",
        "MPH",
    }
)
_MULTI_TOKEN_CREDENTIALS = frozenset(
    {
        ("PA", "C"),
        ("FNP", "C"),
        ("FNP", "BC"),
        ("NP", "C"),
        ("PSY", "D"),
        ("LPCC", "S"),
        ("AGNP", "C"),
        ("ACNP", "BC"),
        ("PMHNP", "BC"),
        ("ANP", "BC"),
    }
)
_EXTRA_SURNAME_PARTICLES = _SURNAME_PARTICLES | frozenset({"DEL", "DELA", "LE", "MAC", "O", "SANTA", "DOS", "DAS"})


def _compact_token(token: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", token.upper())


def _pop_trailing_qualifiers(tokens: list[str]) -> tuple[list[str], list[str]]:
    """Strip inline trailing credentials and generational suffixes while keeping at least two name tokens."""
    suffixes: list[str] = []
    inline_credentials: list[str] = []
    while len(tokens) > 2:
        if len(tokens) > 3 and (_compact_token(tokens[-2]), _compact_token(tokens[-1])) in _MULTI_TOKEN_CREDENTIALS:
            second = tokens.pop()
            first = tokens.pop()
            inline_credentials.insert(0, f"{first} {second}")
            continue
        compact = _compact_token(tokens[-1])
        if compact in _PERSON_SUFFIXES:
            suffixes.insert(0, tokens.pop())
        elif compact in _TRAILING_CREDENTIALS:
            inline_credentials.insert(0, tokens.pop())
        else:
            break
    return suffixes, inline_credentials


def parse_valenz_person_name(listed_name: str) -> tuple[dict[str, Any], list[str]]:
    """Parse Valenz display names including uncomma'd trailing credentials and compound surname particles."""
    parts = [part.strip() for part in listed_name.split(",")]
    tokens = parts[0].split()
    qualifiers = [part for part in parts[1:] if part]
    if len(tokens) > 2 and _compact_token(tokens[0]) == "UNKNOWN":
        tokens = tokens[1:]
    inline_suffixes, inline_credentials = _pop_trailing_qualifiers(tokens)
    comma_suffixes = [part for part in qualifiers if _compact_token(part) in _PERSON_SUFFIXES]
    comma_credentials = [part for part in qualifiers if part not in comma_suffixes]
    suffixes = inline_suffixes + comma_suffixes
    credentials = inline_credentials + comma_credentials

    family_start = max(len(tokens) - 1, 0)
    while family_start > 1 and _compact_token(tokens[family_start - 1]) in _EXTRA_SURNAME_PARTICLES:
        family_start -= 1
    family = " ".join(tokens[family_start:]) if tokens else ""
    given = tokens[:family_start]
    name_by_field: dict[str, object] = {"text": listed_name, "family": family, "given": given, "suffix": suffixes}
    return {field: value for field, value in name_by_field.items() if value}, credentials


def _format_phone(raw_phone: str) -> str:
    digits = re.sub(r"\D", "", raw_phone or "")[-10:]
    if len(digits) != 10:
        return ""
    return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"


def _phones(phones: set[str]) -> dict:
    formatted_phones = sorted({_format_phone(raw_phone) for raw_phone in phones} - {""})
    contact_points = [{"system": "phone", "value": formatted, "use": "work"} for formatted in formatted_phones]
    return {"telecom": contact_points} if contact_points else {}


def _specialties(labels: set[str], urn: str = URN) -> list[dict]:
    return [
        {"coding": [{"system": f"urn:{urn}:specialty", "code": label, "display": label}], "text": label}
        for label in sorted(filter(None, labels))
    ]


def _network_references(network_ids: set[str]) -> list[dict]:
    return [_reference("Organization", _id("network", nid)) for nid in sorted(network_ids, key=int)]


class ValenzDirectoryRoster:
    """Collect deduplicated clinician and facility memberships across all captured states."""

    def __init__(self):
        self.address_by_site: dict[str, tuple[str, str, str, str, str]] = {}
        self.position_by_site: dict[str, tuple[float, float]] = {}
        self.offices_by_id: dict[str, dict[str, str]] = {}
        self.site_by_office: dict[str, str] = {}
        self.clinician_name_by_id: dict[str, str] = {}
        self.clinician_memberships: dict[tuple[str, str], tuple[set[str], set[str], set[str]]] = {}
        self.facility_name_by_id: dict[str, str] = {}
        self.facility_memberships: dict[tuple[str, str], tuple[set[str], set[str], set[str]]] = {}

    def add_providers(self, providers) -> None:
        """Merge providers from one verified state page into the national roster."""
        for provider in providers:
            for location in provider.locations:
                addr = location.address
                address_tuple = (addr.street, addr.suite, addr.city, addr.state, addr.zip_code)
                site_id = _id("site", *address_tuple)
                self.address_by_site.setdefault(site_id, address_tuple)
                if location.latitude is not None and location.longitude is not None:
                    self.position_by_site.setdefault(site_id, (location.latitude, location.longitude))
                if provider.provider_type == FACILITY_TYPE:
                    self.facility_name_by_id.setdefault(provider.provider_id, provider.name)
                    nets, specs, phones = self.facility_memberships.setdefault(
                        (provider.provider_id, site_id), (set(), set(), set())
                    )
                    nets.add(location.network_id)
                    specs.update(provider.specialties)
                    if provider.phone:
                        phones.add(provider.phone)
                    continue
                office_id = self._office_id(site_id, address_tuple, provider.phone)
                self.clinician_name_by_id.setdefault(provider.provider_id, provider.name)
                nets, specs, phones = self.clinician_memberships.setdefault(
                    (office_id, provider.provider_id), (set(), set(), set())
                )
                nets.add(location.network_id)
                specs.update(provider.specialties)
                if provider.phone:
                    phones.add(provider.phone)

    def _office_id(self, site_id: str, address_tuple: tuple[str, str, str, str, str], phone: str) -> str:
        office_id = _id("office", site_id, phone)
        if office_id not in self.offices_by_id:
            fields = ("Address1", "Address2", "City", "State", "Zip", "ContactPhone")
            self.offices_by_id[office_id] = dict(zip(fields, (*address_tuple, phone), strict=True))
            self.site_by_office[office_id] = site_id
        return office_id

    def clinician_entries(self):
        """Yield deterministic clinician-office tuples for the shared medical NPI resolver."""
        for office_id, provider_id in sorted(self.clinician_memberships):
            listed_name = self.clinician_name_by_id[provider_id]
            fhir_name, _credentials = parse_valenz_person_name(listed_name)
            yield (
                office_id,
                provider_id,
                self.offices_by_id[office_id]["State"],
                {
                    "ProviderLastName": fhir_name.get("family", ""),
                    "ProviderFirstName": " ".join(fhir_name.get("given", ())),
                    "ProviderSex": "",
                },
            )


class NormalizedValenzDirectory:
    """Streamable Plan-Net M5 FHIR resources with exact pre-computed family counts."""

    def __init__(self, roster: ValenzDirectoryRoster, networks, npi_by_clinician_office, *, org_name=ORG_NAME, urn=URN):
        self._roster = roster
        self._networks = tuple(networks)
        self._org_name = org_name
        self._urn = urn
        self._practitioners: dict[str, tuple[str | None, set[str]]] = {}
        self._roles: dict[tuple[str, str], tuple[set[str], set[str], set[str]]] = {}
        self._used_sites: set[str] = {site_id for _fac_id, site_id in roster.facility_memberships}
        self._facility_ids: list[str] = sorted({fac_id for fac_id, _site_id in roster.facility_memberships})
        self.clinician_offices_with_npi = 0

        for (office_id, provider_id), (network_ids, specialties, phones) in sorted(
            roster.clinician_memberships.items()
        ):
            npi = npi_by_clinician_office.get((office_id, provider_id))
            npi = npi if is_valid_npi(npi) else None
            self.clinician_offices_with_npi += npi is not None
            practitioner_id = f"npi-{npi}" if npi else _id("practitioner", provider_id)
            self._practitioners.setdefault(practitioner_id, (npi, set()))[1].add(provider_id)
            site_id = roster.site_by_office[office_id]
            self._used_sites.add(site_id)
            role_nets, role_specs, role_phones = self._roles.setdefault(
                (practitioner_id, site_id), (set(), set(), set())
            )
            role_nets.update(network_ids)
            role_specs.update(specialties)
            role_phones.update(phones)

        self.practitioners_with_npi = sum(npi is not None for npi, _pids in self._practitioners.values())
        self.resource_counts = dict(
            zip(
                RESOURCE_TYPES,
                (
                    len(self._used_sites),
                    1 + len(self._networks) + len(self._facility_ids),
                    len(roster.facility_memberships),
                    len(self._practitioners),
                    len(self._roles),
                ),
                strict=True,
            )
        )

    def iter_resources(self):
        """Yield resources grouped by family in candidate writer order."""
        yield from self._locations()
        yield from self._organizations()
        yield from self._affiliations()
        yield from self._practitioner_resources()
        yield from self._practitioner_roles()

    def _locations(self):
        for site_id in sorted(self._used_sites):
            street, suite, city, state, zip_code = self._roster.address_by_site[site_id]
            address_by_field: dict[str, object] = {"country": "US"}
            lines = [line for line in (street, suite) if line]
            if lines:
                address_by_field["line"] = lines
            if city:
                address_by_field["city"] = city
            if state:
                address_by_field["state"] = state
            if zip_code:
                address_by_field["postalCode"] = zip_code
            location_by_field: dict[str, object] = {"status": "active", "address": address_by_field}
            if coords := self._roster.position_by_site.get(site_id):
                location_by_field["position"] = {"latitude": coords[0], "longitude": coords[1]}
            yield _resource("Location", site_id, **location_by_field)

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
        phones_by_fac: dict[str, set[str]] = {}
        for (fac_id, _site_id), (_nets, _specs, phones) in self._roster.facility_memberships.items():
            phones_by_fac.setdefault(fac_id, set()).update(phones)
        for fac_id in self._facility_ids:
            yield _organization(
                _id("facility", fac_id),
                self._roster.facility_name_by_id[fac_id],
                "fac",
                identifier=[{"system": f"urn:{self._urn}:provider-id", "value": fac_id}],
                **_phones(phones_by_fac.get(fac_id, set())),
            )

    def _affiliations(self):
        for (fac_id, site_id), (network_ids, specialties, phones) in sorted(self._roster.facility_memberships.items()):
            affiliation_by_field: dict[str, object] = {
                "active": True,
                "participatingOrganization": _reference("Organization", _id("facility", fac_id)),
                "network": _network_references(network_ids),
                "location": [_reference("Location", site_id)],
                **_phones(phones),
            }
            if specs := _specialties(specialties, self._urn):
                affiliation_by_field["specialty"] = specs
            yield _resource("OrganizationAffiliation", _id("affiliation", fac_id, site_id), **affiliation_by_field)

    def _practitioner_resources(self):
        for practitioner_id, (npi, provider_ids) in sorted(self._practitioners.items()):
            sorted_pids = sorted(provider_ids, key=int)
            listed_name = self._roster.clinician_name_by_id[sorted_pids[0]]
            fhir_name, credentials = parse_valenz_person_name(listed_name)
            identifiers = [{"system": f"urn:{self._urn}:provider-id", "value": pid} for pid in sorted_pids]
            if npi:
                identifiers.insert(0, {"system": _NPI, "value": npi})
            practitioner_by_field: dict[str, object] = {
                "active": True,
                "identifier": identifiers,
                "name": [fhir_name],
            }
            if credentials:
                practitioner_by_field["qualification"] = [{"code": {"text": cred}} for cred in credentials]
            yield _resource("Practitioner", practitioner_id, **practitioner_by_field)

    def _practitioner_roles(self):
        for (practitioner_id, site_id), (network_ids, specialties, phones) in sorted(self._roles.items()):
            role_by_field: dict[str, object] = {
                "active": True,
                "practitioner": _reference("Practitioner", practitioner_id),
                "location": [_reference("Location", site_id)],
                "extension": [
                    {"url": _PLANNET + "network-reference", "valueReference": network}
                    for network in _network_references(network_ids)
                ],
                **_phones(phones),
            }
            if specs := _specialties(specialties, self._urn):
                role_by_field["specialty"] = specs
            yield _resource("PractitionerRole", _id("role", practitioner_id, site_id), **role_by_field)


def count_tiers(resolutions) -> dict[str, int]:
    """Count NPI resolution outcomes by tier."""
    return dict(sorted(Counter(tier for _npi, tier in resolutions).items()))


__all__ = [
    "NormalizedValenzDirectory",
    "ValenzDirectoryRoster",
    "count_tiers",
]
