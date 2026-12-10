# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize exact, publisher-scoped provider-site memberships into Plan-Net resources."""

import hashlib
import json
import re
import sqlite3
from collections import Counter
from contextlib import closing, contextmanager
from datetime import date
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory

from process.provider_directory_projection_fhir_values import is_valid_npi

RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
_PLANNET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_ORG_CODING = "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS"
_NPI = "http://hl7.org/fhir/sid/us-npi"
_MEMBERSHIP_TYPES = ("PractitionerRole", "OrganizationAffiliation")
_SITE_FIELDS = ("site_id", "address_line1", "address_line2", "city", "state", "postal_code")


def _text(value, label, *, optional=False, limit=200):
    if optional and value in (None, ""):
        return ""
    if not isinstance(value, str) or not value.strip() or len(value) > limit or any(ord(char) < 32 for char in value):
        raise ValueError(f"provider_roster_{label}_invalid")
    return value.strip()


def _key(value, label):
    key = _text(value, label)
    if key != value:
        raise ValueError(f"provider_roster_{label}_invalid")
    return key


def _id(prefix, *keys):
    digest = hashlib.sha256(json.dumps(keys, separators=(",", ":")).encode()).hexdigest()
    return f"{prefix}-{digest[:48]}"


def _resource(family, key, *, profile=None, **fields):
    return {
        "resourceType": family,
        "id": key,
        "meta": {"profile": [_PLANNET + "plannet-" + (profile or family)]},
        **fields,
    }


def _reference(family, key):
    return {"reference": f"{family}/{key}"}


def _organization(key, name, code, **fields):
    return _resource(
        "Organization",
        key,
        profile="Network" if code == "ntwk" else None,
        active=True,
        name=name,
        type=[{"coding": [{"system": _ORG_CODING, "code": code}]}],
        **fields,
    )


def _location(row, location_id):
    street = _text(row.get("address_line1"), "address")
    suite = _text(row.get("address_line2"), "suite", optional=True)
    state = _text(row.get("state"), "state", limit=2).upper()
    postal_code = _text(row.get("postal_code"), "postal_code", limit=10)
    if not re.fullmatch(r"[A-Z]{2}", state) or not re.fullmatch(r"[0-9]{5}(?:-[0-9]{4})?", postal_code):
        raise ValueError("provider_roster_address_invalid")
    return _resource(
        "Location",
        location_id,
        status="active",
        address={
            "line": [street, suite] if suite else [street],
            "city": _text(row.get("city"), "city"),
            "state": state,
            "postalCode": postal_code,
            "country": "US",
        },
    )


def _period_fields(row):
    start, end = row.get("effective_start"), row.get("effective_end")
    if start in (None, "") and end in (None, ""):
        return {}
    try:
        start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)
    except (TypeError, ValueError) as exc:
        raise ValueError("provider_roster_effective_period_invalid") from exc
    if start != start_date.isoformat() or end != end_date.isoformat() or start_date > end_date:
        raise ValueError("provider_roster_effective_period_invalid")
    return {"period": {"start": start, "end": end}}


def _membership_resources(membership, network_id):
    npi = _key(membership.get("npi"), "npi")
    if not is_valid_npi(npi):
        raise ValueError("provider_roster_npi_invalid")
    site_id, locations, site_by_field = "", [], {}
    if any(membership.get(field) for field in _SITE_FIELDS):
        site_id = _key(membership.get("site_id"), "site_id")
        location_id = _id("site", site_id)
        locations = [_location(membership, location_id)]
        site_by_field = {"location": [_reference("Location", location_id)]}
    network = _reference("Organization", _id("network", network_id))
    identifiers = [{"system": _NPI, "value": npi}]
    period = _period_fields(membership)
    provider_type = membership.get("provider_type")
    if provider_type == "practitioner":
        practitioner = _resource(
            "Practitioner",
            f"npi-{npi}",
            active=True,
            identifier=identifiers,
            name=[
                {
                    "given": [_text(membership.get("first_name"), "first_name")],
                    "family": _text(membership.get("last_name"), "last_name"),
                }
            ],
        )
        role = _resource(
            "PractitionerRole",
            _id("role", npi, site_id, network_id),
            active=True,
            practitioner=_reference("Practitioner", practitioner["id"]),
            extension=[{"url": _PLANNET + "network-reference", "valueReference": network}],
            **site_by_field,
            **period,
        )
        return *locations, practitioner, role
    if provider_type != "facility":
        raise ValueError("provider_roster_provider_type_invalid")
    organization = _organization(
        f"npi-{npi}", _text(membership.get("organization_name"), "organization_name"), "fac", identifier=identifiers
    )
    affiliation = _resource(
        "OrganizationAffiliation",
        _id("affiliation", npi, site_id, network_id),
        active=True,
        participatingOrganization=_reference("Organization", organization["id"]),
        network=[network],
        **site_by_field,
        **period,
    )
    return *locations, organization, affiliation


def _insert_resources(db, resources):
    db.executemany(
        """INSERT INTO resources VALUES (?, ?, ?)
           ON CONFLICT (family, resource_id) DO UPDATE SET payload = CASE
             WHEN resources.payload = excluded.payload AND resources.family NOT IN
               ('PractitionerRole', 'OrganizationAffiliation') THEN resources.payload END""",
        ((resource["resourceType"], resource["id"], json.dumps(resource, sort_keys=True)) for resource in resources),
    )


class RosterCapture:
    """Sorted disk-backed resources and reconciled distinct membership counts."""

    def __init__(self, db, network_counts):
        self._db = db
        self.network_counts = dict(network_counts)
        self.resource_counts = dict.fromkeys(RESOURCE_TYPES, 0)
        self.resource_counts.update(db.execute("SELECT family, count(*) FROM resources GROUP BY family"))
        self.provider_site_count = db.execute("SELECT count(*) FROM sites").fetchone()[0]

    def iter_resources(self):
        """Yield resources in the existing candidate writer's canonical order."""
        for (payload,) in self._db.execute("SELECT payload FROM resources ORDER BY family, resource_id"):
            yield json.loads(payload)


def _stage_memberships(db, memberships, networks):
    """Store complete unique membership edges in a private bounded disk spool."""
    counts = Counter(dict.fromkeys(networks, 0))
    sited_count = 0
    for batch in batched(memberships, 512):
        resources = []
        for membership in batch:
            network_id = _key(membership.get("network_id"), "network_id")
            if network_id not in networks:
                raise ValueError("provider_roster_unknown_network")
            resources.extend(_membership_resources(membership, network_id))
            counts[network_id] += 1
        try:
            _insert_resources(db, resources)
        except sqlite3.IntegrityError as exc:
            raise ValueError("provider_roster_duplicate_membership_or_conflicting_resource") from exc
        sites = [
            (membership["provider_type"], membership["npi"], membership["site_id"])
            for membership in batch
            if membership.get("site_id")
        ]
        sited_count += len(sites)
        db.executemany("INSERT OR IGNORE INTO sites VALUES (?, ?, ?)", sites)
    if not all(counts.values()):
        raise ValueError("provider_roster_empty_network")
    # A blank site in a roster that names sites is missing evidence, not provider-level membership.
    if sited_count not in (0, sum(counts.values())):
        raise ValueError("provider_roster_site_missing")
    if db.execute("""
        SELECT 1 FROM resources practitioner
        JOIN resources facility USING (resource_id)
        WHERE practitioner.family = 'Practitioner' AND facility.family = 'Organization'
        LIMIT 1
    """).fetchone():
        raise ValueError("provider_roster_conflicting_provider_type")
    return counts


@contextmanager
def normalize_roster(memberships, networks, payer_name, scratch_dir):
    """Validate complete row scope and emit unique, reference-closed Plan-Net resources."""
    if not networks:
        raise ValueError("provider_roster_networks_required")
    payer = _organization("payer", _text(payer_name, "payer_name"), "payer")
    network_resources = (
        _organization(
            _id("network", _key(network_id, "network_id")),
            _text(name, "network_name"),
            "ntwk",
            identifier=[{"system": "urn:provider-roster:network-id", "value": network_id}],
            partOf=_reference("Organization", payer["id"]),
        )
        for network_id, name in networks.items()
    )
    with TemporaryDirectory(prefix="normalize-", dir=scratch_dir) as work_dir:
        with closing(sqlite3.connect(Path(work_dir) / "roster.sqlite3")) as db:
            db.executescript("""
                CREATE TABLE resources (family TEXT, resource_id TEXT, payload TEXT NOT NULL,
                                        PRIMARY KEY (family, resource_id)) WITHOUT ROWID;
                CREATE TABLE sites (provider_type TEXT, npi TEXT, site_id TEXT,
                                    PRIMARY KEY (provider_type, npi, site_id)) WITHOUT ROWID;
            """)
            _insert_resources(db, (payer, *network_resources))
            counts = _stage_memberships(db, memberships, networks)
            db.commit()
            capture = RosterCapture(db, counts)
            if sum(capture.resource_counts[family] for family in _MEMBERSHIP_TYPES) != sum(counts.values()):
                raise ValueError("provider_roster_membership_count_changed")
            yield capture
