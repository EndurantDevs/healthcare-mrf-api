# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Preserve established direct practitioner IDs when a retained edition proves a second NPI."""

import zlib
from collections import defaultdict

from process.guardian_directory_normalization import (
    _DENTIST_SYSTEM,
    _MDC_DENTIST_SYSTEM,
    _NPI_SYSTEM,
    GuardianPractitionerConflict,
    _id,
    _npi_practitioner_id,
    _practitioner,
    _text,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json


def _claim(person):
    by_system = {entry["system"]: entry["value"] for entry in person.get("identifier", ())}
    names = person.get("name") or [{}]
    master = by_system.get(_MDC_DENTIST_SYSTEM) or by_system.get(_DENTIST_SYSTEM)
    npi = by_system.get(_NPI_SYSTEM)
    if not (
        master
        and is_valid_npi(npi)
        and len(names) == 1
        and names[0].get("given")
        and names[0].get("family")
        and len(by_system) == len(person["identifier"])
    ):
        return None
    return master, npi, canonical_json(names[0])


def _exact_direct(fields, detail):
    return (
        isinstance(detail, dict)
        and set(fields) == {"cardType", "planType", "practiceId", "denMastId"}
        and fields["cardType"] == "P"
        and _text(detail, "ddsFirstName")
        and _text(detail, "ddsLastName")
        and all(
            k in detail and type(v) in (str, int) and type(detail[k]) is type(v) and detail[k] == v
            for k, v in fields.items()
        )
    )


def _held_pairs(db):
    """Only pre-upgrade, already-received P claims can introduce a secondary identity."""
    grouped = defaultdict(lambda: defaultdict(set))
    npi_masters = defaultdict(set)
    for state in ("received", "projected"):
        if state == "projected" and not grouped:
            break
        retained = db.execute(
            "SELECT payload,body FROM request WHERE kind='detail' AND status=? AND json_valid(payload) "
            "AND json_extract(payload,'$.cardType')='P' AND (?='received' OR "
            "CAST(json_extract(payload,'$.denMastId') AS TEXT) IN (SELECT value FROM json_each(?)))",
            (state, state, canonical_json(sorted(grouped))),
        )
        for key, body in retained:
            fields = strict_json(key)
            master = str(fields.get("denMastId"))
            if body is None:
                grouped[master][state].add(None)
                continue
            raw = zlib.decompress(body)
            try:
                detail = strict_json(raw)
                claim = _claim(_practitioner(detail)) if _exact_direct(fields, detail) else None
            except ValueError:
                claim = None
            grouped[master][state].add(claim)
            if claim:
                npi_masters[claim[1]].add(master)

    for master, by_state in grouped.items():
        primary, secondary = by_state["projected"], by_state["received"]
        if len(primary) != 1 or len(secondary) != 1 or None in primary or None in secondary:
            continue
        one, two = next(iter(primary)), next(iter(secondary))
        if (
            one[0] == two[0] == master
            and one[1] != two[1]
            and one[2] != two[2]
            and npi_masters[one[1]] == npi_masters[two[1]] == {master}
        ):
            yield one, two


def initialize_direct_bindings(db, fresh):
    """Version old retained evidence once; new editions do not choose an ID by arrival order."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "CREATE TABLE IF NOT EXISTS guardian_direct_person(master TEXT,npi TEXT PRIMARY KEY,name TEXT,id TEXT UNIQUE)"
        )
        if not fresh:
            pairs = list(_held_pairs(db))
            if pairs:
                _record_pairs(db, pairs)
        db.execute("PRAGMA user_version=3")


def _record_pairs(db, pairs):
    candidate_npis = {claim[1] for pair in pairs for claim in pair}
    owners = defaultdict(list)
    for identifier, raw in db.execute("SELECT id,payload FROM resource WHERE family='Practitioner'"):
        person = strict_json(raw)
        for entry in person["identifier"]:
            if entry["system"] == _NPI_SYSTEM and entry["value"] in candidate_npis:
                owners[entry["value"]].append((identifier, _claim(person)))
    for primary, secondary in pairs:
        master, old_npi, _ = primary
        new_npi = secondary[1]
        old_id, new_id = _id("dentist", master), _npi_practitioner_id(new_npi)
        if (
            owners[old_npi] == [(old_id, primary)]
            and not owners[new_npi]
            and not db.execute(
                "SELECT 1 FROM resource WHERE family='Practitioner' AND id IN (?,?)",
                (_npi_practitioner_id(old_npi), new_id),
            ).fetchone()
        ):
            db.executemany(
                "INSERT INTO guardian_direct_person VALUES (?,?,?,?)", ((*primary, old_id), (*secondary, new_id))
            )


class DirectPractitionerBindings:
    """Resolve only independently corroborated direct replies; preserve every source identifier."""

    def __init__(self, db):
        self.by_npi = {
            npi: (master, name, rid) for master, npi, name, rid in db.execute("SELECT * FROM guardian_direct_person")
        }
        self.masters = {master for master, _, _ in self.by_npi.values()}

    def resolve(self, fields, detail, person):
        """Apply a registered ID only to a complete, exactly echoed direct claim."""
        master = str(fields.get("denMastId"))
        claim = _claim(person)
        if master not in self.masters and (not claim or claim[1] not in self.by_npi):
            return person
        binding = self.by_npi.get(claim[1]) if claim else None
        if not binding or not _exact_direct(fields, detail) or (claim[0], claim[2]) != binding[:2]:
            raise GuardianPractitionerConflict("guardian_practitioner_binding_conflict", master)
        return {**person, "id": binding[2]}

    def check(self, person):
        """A reused master or reserved NPI must always resolve to its exact bound person."""
        by_system = {item["system"]: item["value"] for item in person["identifier"]}
        master = by_system.get(_MDC_DENTIST_SYSTEM) or by_system.get(_DENTIST_SYSTEM)
        bound = self.by_npi.get(by_system.get(_NPI_SYSTEM))
        if master in self.masters or bound:
            claim = _claim(person)
            if not bound or not claim or (claim[0], claim[2], person["id"]) != bound:
                raise GuardianPractitionerConflict("guardian_practitioner_binding_conflict", master or bound[0])
