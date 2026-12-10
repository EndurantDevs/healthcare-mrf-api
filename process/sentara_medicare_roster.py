# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Normalize plan-scoped sites from the Medicare Plan Finder directory files."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import closing
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO

import ijson

from process.provider_directory_projection_fhir_values import is_valid_npi, normalized_text
from process.provider_quality_parts.sql_helpers import _US_STATE_NAME_TO_CODE

_PLAN_ID = re.compile(r"[A-Z][0-9]{4}-[0-9]{3}-[0-9]{3}")
_YEAR = re.compile(r"[0-9]{4}")
_STATE_CODES = frozenset(_US_STATE_NAME_TO_CODE.values())
_POSTAL = re.compile(r"[0-9]{5}(?:-[0-9]{4})?")
_IDENTITY_FIELDS = {
    "practitioner": frozenset({"provider_type", "first_name", "last_name"}),
    "facility": frozenset({"provider_type", "organization_name"}),
}
_REJECTION_REASONS = frozenset({"invalid_npi", "unsupported_state", "entity_type_conflict", "duplicate_membership"})
_ADDRESS_FIELDS = {
    "address_line1": "address",
    "address_line2": "address_2",
    "city": "city",
    "state": "state",
    "postal_code": "zip",
}


def _required_text(fields: dict, key: str) -> str:
    value = normalized_text(fields.get(key))
    if value is None:
        raise ValueError(f"medicare_roster_invalid_{key}")
    return value


def _provider(row: dict) -> dict[str, str]:
    npi = _required_text(row, "npi")
    match row.get("type"):
        case "INDIVIDUAL":
            name = row.get("name")
            if not isinstance(name, dict):
                raise ValueError("medicare_roster_invalid_name")
            return {
                "provider_type": "practitioner",
                "npi": npi,
                "first_name": _required_text(name, "first"),
                "last_name": _required_text(name, "last"),
            }
        case "FACILITY":
            return {
                "provider_type": "facility",
                "npi": npi,
                "organization_name": _required_text(row, "facilityName"),
            }
        case _:
            raise ValueError("medicare_roster_invalid_type")


def _plans(row: dict, plan_id: str, plan_year: str) -> Iterator[dict]:
    plans = row.get("plans")
    if not isinstance(plans, list) or not plans:
        raise ValueError("medicare_roster_invalid_plans")
    expected_contract = plan_id[:5]
    for plan in plans:
        if not isinstance(plan, dict):
            raise ValueError("medicare_roster_invalid_plan")
        entry_id = _required_text(plan, "maPlanId")
        if not _PLAN_ID.fullmatch(entry_id):
            raise ValueError("medicare_roster_invalid_plan_id")
        if entry_id[:5] != expected_contract:
            raise ValueError("medicare_roster_contract_mismatch")
        years = plan.get("year")
        if not isinstance(years, list) or not years or any(not _YEAR.fullmatch(str(year)) for year in years):
            raise ValueError("medicare_roster_invalid_plan_year")
        if entry_id == plan_id and plan_year in map(str, years):
            yield plan


def _address(row: dict) -> dict[str, str]:
    address_by_field = {
        field: _required_text(row, key) for field, key in _ADDRESS_FIELDS.items() if field != "address_line2"
    }
    unit = row.get("address_2")
    if unit is not None and (not isinstance(unit, str) or len(unit) > 2048):
        raise ValueError("medicare_roster_invalid_address_2")
    address_by_field["address_line2"] = unit.strip() if unit else ""
    address_by_field = {field: " ".join(value.upper().split()) for field, value in address_by_field.items()}
    state = address_by_field["state"]
    address_by_field["state"] = _US_STATE_NAME_TO_CODE.get(state, state)
    if not _POSTAL.fullmatch(address_by_field["postal_code"]):
        raise ValueError("medicare_roster_invalid_postal_address")
    return address_by_field


def _sites(plans: list[dict], rejected: Counter[str] | None) -> Iterator[tuple[str, dict[str, str]]]:
    seen_site_ids: set[str] = set()
    for plan in plans:
        addresses = plan.get("addresses")
        if not isinstance(addresses, list) or not addresses:
            raise ValueError("medicare_roster_invalid_addresses")
        for entry in addresses:
            if not isinstance(entry, dict):
                raise ValueError("medicare_roster_invalid_address")
            address = _address(entry)
            if address["state"] not in _STATE_CODES:
                if rejected is None:
                    raise ValueError("medicare_roster_unsupported_state")
                rejected["unsupported_state"] += 1
                continue
            site = hashlib.sha256(json.dumps(address, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
            if site in seen_site_ids:
                if rejected is not None:
                    rejected["duplicate_membership"] += 1
                continue
            seen_site_ids.add(site)
            yield site, address


def iter_memberships(
    roster_stream: BinaryIO, *, plan_id: str, plan_year: int, rejected: Counter[str] | None = None
) -> Iterator[dict[str, str]]:
    """Read one contract file and emit memberships for the requested plan and year.

    Each site comes from the matching plan's own address array. The consumer must
    exhaust the input and validate its candidate before using any emitted rows.
    Supplying a rejection counter allows the caller to audit invalid NPIs,
    unsupported postal regions, and repeated addresses within a provider record.
    """
    if not isinstance(plan_id, str) or not _PLAN_ID.fullmatch(plan_id):
        raise ValueError("medicare_roster_invalid_plan_scope")
    if type(plan_year) is not int or not _YEAR.fullmatch(str(plan_year)):
        raise ValueError("medicare_roster_invalid_year_scope")

    scope_by_field = {
        "network_id": plan_id,
        "effective_start": f"{plan_year}-01-01",
        "effective_end": f"{plan_year}-12-31",
    }
    has_memberships = False
    try:
        events = ijson.parse(roster_stream)
        if next(events, None) != ("", "start_array", None):
            raise ValueError("medicare_roster_invalid_json")
        for provider_record in ijson.items(events, "item"):
            if not isinstance(provider_record, dict):
                raise ValueError("medicare_roster_invalid_provider")
            plans = list(_plans(provider_record, plan_id, str(plan_year)))
            if not plans:
                continue
            if not isinstance(provider_record.get("npi"), str) or not is_valid_npi(provider_record["npi"]):
                if rejected is None:
                    raise ValueError("medicare_roster_invalid_npi")
                rejected["invalid_npi"] += 1
                continue
            provider = _provider(provider_record)
            for site_id, address in _sites(plans, rejected):
                has_memberships = True
                yield {**scope_by_field, "site_id": site_id, **provider, **address}
    except ijson.JSONError:
        raise ValueError("medicare_roster_invalid_json") from None

    if not has_memberships:
        raise ValueError("medicare_roster_empty_plan_scope")


def _validate_reconciliation(reviewed_identities, expected_rejections):
    if not isinstance(reviewed_identities, Mapping) or not isinstance(expected_rejections, Mapping):
        raise ValueError("medicare_roster_reconciliation_invalid")
    if set(expected_rejections) - _REJECTION_REASONS or any(
        type(count) is not int or count < 0 for count in expected_rejections.values()
    ):
        raise ValueError("medicare_roster_rejection_expectations_invalid")
    for npi, identity in reviewed_identities.items():
        if not isinstance(npi, str) or npi != npi.strip() or not is_valid_npi(npi):
            raise ValueError("medicare_roster_reviewed_npi_invalid")
        kind = identity.get("provider_type") if isinstance(identity, dict) else None
        if (
            not isinstance(kind, str)
            or identity.keys() != _IDENTITY_FIELDS.get(kind)
            or any(
                normalized_text(value, limit=200) != value or not value or any(ord(char) < 32 for char in value)
                for value in identity.values()
            )
        ):
            raise ValueError("medicare_roster_reviewed_identity_invalid")


def _reconciled_rows(source, plan_id, plan_year, reviewed_identities, rejected):
    for row in iter_memberships(source, plan_id=plan_id, plan_year=plan_year, rejected=rejected):
        identity = reviewed_identities.get(row["npi"])
        if identity:
            if row["provider_type"] != identity["provider_type"]:
                rejected["entity_type_conflict"] += 1
                continue
            row.update(identity)
        yield row["provider_type"], row["npi"], row["site_id"], json.dumps(row, sort_keys=True)


def iter_reconciled_memberships(
    roster_stream: BinaryIO,
    *,
    plan_id: str,
    plan_year: int,
    reviewed_identities: Mapping,
    expected_rejections: Mapping,
    scratch_dir: Path,
) -> Iterator[dict[str, str]]:
    """Apply reviewed NPI names/types and validate every exclusion before emitting.

    Invalid NPI counts are per scoped record. Unsupported states and type conflicts
    count rejected sites, with type checked after within-record deduplication.
    Duplicate memberships count repeats within a record and identical accepted edges
    across records. A reviewed identity may refine the display name but adds no sites.
    """
    _validate_reconciliation(reviewed_identities, expected_rejections)
    rejected: Counter[str] = Counter()
    with TemporaryDirectory(prefix="medicare-reconcile-", dir=scratch_dir) as temporary:
        with closing(sqlite3.connect(Path(temporary) / "memberships.sqlite")) as db:
            db.execute("""
                CREATE TABLE memberships (
                    provider_type TEXT NOT NULL, npi TEXT NOT NULL, site_id TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (provider_type, npi, site_id)
                ) WITHOUT ROWID
            """)
            for batch in batched(
                _reconciled_rows(roster_stream, plan_id, plan_year, reviewed_identities, rejected), 1000
            ):
                changes_before = db.total_changes
                try:
                    db.executemany(
                        """
                        INSERT INTO memberships VALUES (?, ?, ?, ?)
                        ON CONFLICT (provider_type, npi, site_id) DO UPDATE SET payload = NULL
                        WHERE memberships.payload <> excluded.payload
                        """,
                        batch,
                    )
                except sqlite3.IntegrityError:
                    raise ValueError("medicare_roster_conflicting_duplicate") from None
                rejected["duplicate_membership"] += len(batch) - (db.total_changes - changes_before)
            if rejected != Counter(expected_rejections):
                raise ValueError(f"medicare_roster_rejection_count_mismatch {dict(sorted((+rejected).items()))}")
            if not db.total_changes:
                raise ValueError("medicare_roster_empty_reconciled_scope")
            for (membership_json,) in db.execute(
                "SELECT payload FROM memberships ORDER BY provider_type, npi, site_id"
            ):
                yield json.loads(membership_json)
