# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Join Alliance provider demographics to approved, site-specific memberships."""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TextIO

from process.provider_directory_projection_fhir_values import is_valid_npi

_KEY_COLUMNS = ("PROVNUM", "ADDRNUM", "PHYSNUM")
_APPROVAL_COLUMNS = frozenset((*_KEY_COLUMNS, "NETWORK_CODE"))
_DEMOGRAPHIC_COLUMNS = frozenset(
    (
        *_KEY_COLUMNS,
        "GROUPNAME",
        "GRP_NPI",
        "GRP_EFF",
        "GRP_TERM",
        "ADDR1",
        "ADDR2",
        "CITY",
        "STATE",
        "ZIP",
        "DOC_LNAME",
        "DOC_FNAME",
        "DOC_NPI",
        "DOC_EFF",
        "DOC_TERM",
        "NOPUBLISH",
    )
)
_NETWORK_CODES = frozenset(("AllianceComprehensive", "AlliancePremierNetworkEmerald", "AlliancePremierNetworkRuby"))
_SiteProviderKey = tuple[str, str, str]


class AllianceRosterError(ValueError):
    """The roster or its approved scope cannot be imported safely."""


@dataclass(slots=True)
class _MembershipApproval:
    networks: set[str] = field(default_factory=set)
    encountered: bool = False
    is_suppressed: bool | None = None
    fingerprint: bytes | None = None


def _read_csv(stream: TextIO, required: frozenset[str], label: str) -> Iterator[tuple[int, dict[str, str]]]:
    table = csv.DictReader(stream, strict=True)
    try:
        columns = table.fieldnames or []
        if columns:
            columns[0] = columns[0].removeprefix("\ufeff")
        if len(set(columns)) != len(columns) or required - set(columns):
            raise AllianceRosterError(f"Alliance {label} has an invalid header")
        for fields in table:
            if None in fields or any(value is None for value in fields.values()):
                raise AllianceRosterError(f"Alliance {label} line {table.line_num} has the wrong column count")
            yield table.line_num, {name: fields[name].strip() for name in required}
    except csv.Error as exc:
        raise AllianceRosterError(f"Alliance {label} line {table.line_num} is not valid CSV") from exc


def _decimal_key(value: str, *, is_facility_allowed: bool, context: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise AllianceRosterError(f"{context} has an invalid source identifier")
    canonical = value.lstrip("0") or "0"
    if canonical == "0" and not is_facility_allowed:
        raise AllianceRosterError(f"{context} has a missing group or location identifier")
    return canonical


def _site_provider_key(fields: dict[str, str], context: str) -> _SiteProviderKey:
    return (
        _decimal_key(fields["PROVNUM"], is_facility_allowed=False, context=context),
        _decimal_key(fields["ADDRNUM"], is_facility_allowed=False, context=context),
        _decimal_key(fields["PHYSNUM"], is_facility_allowed=True, context=context),
    )


def _load_approvals(stream: TextIO) -> dict[_SiteProviderKey, _MembershipApproval]:
    approvals_by_key: dict[_SiteProviderKey, _MembershipApproval] = {}
    for line, fields in _read_csv(stream, _APPROVAL_COLUMNS, "approvals"):
        context = f"Alliance approvals line {line}"
        key = _site_provider_key(fields, context)
        network = fields["NETWORK_CODE"]
        if network and network not in _NETWORK_CODES:
            raise AllianceRosterError(f"{context} has an unknown network code")
        approval = approvals_by_key.setdefault(key, _MembershipApproval())
        if (network and "" in approval.networks) or (not network and approval.networks - {""}):
            raise AllianceRosterError(f"{context} both includes and excludes the same site and provider")
        approval.networks.add(network)
    if not approvals_by_key:
        raise AllianceRosterError("Alliance approvals are empty")
    return approvals_by_key


def _roster_date(value: str, context: str) -> date | None:
    if not value or value.replace("/", "").strip() == "":
        return None
    try:
        return datetime.strptime(value, "%m/%d/%Y").date()
    except ValueError:
        raise AllianceRosterError(f"{context} has an invalid effective or termination date") from None


def _is_active(fields: dict[str, str], prefix: str, as_of: date, context: str) -> bool:
    effective = _roster_date(fields[f"{prefix}_EFF"], context)
    terminated = _roster_date(fields[f"{prefix}_TERM"], context)
    # A listing terminated before it took effect was withdrawn, so no date can satisfy both bounds.
    return (effective is None or effective <= as_of) and (terminated is None or as_of < terminated)


def _is_suppressed(fields: dict[str, str], context: str) -> bool:
    suppression = fields["NOPUBLISH"].upper()
    if suppression not in {"T", "F"}:
        raise AllianceRosterError(f"{context} has an invalid NOPUBLISH flag")
    return suppression == "T"


def _is_active_entry(fields: dict[str, str], provider: str, as_of: date, context: str) -> bool:
    return _is_active(fields, "GRP", as_of, context) and (provider == "0" or _is_active(fields, "DOC", as_of, context))


def _directory_fields(fields: dict[str, str], key: _SiteProviderKey, context: str) -> dict[str, str]:
    group, site, provider = key
    location_by_field = {
        "site_id": f"{group}-{site}",
        "address_line1": fields["ADDR1"],
        "city": fields["CITY"],
        "state": fields["STATE"],
        "postal_code": fields["ZIP"],
    }
    if not all(location_by_field.values()):
        raise AllianceRosterError(f"{context} is missing a practice address component")
    if fields["ADDR2"]:
        location_by_field["address_line2"] = fields["ADDR2"]
    if provider == "0":
        provider_by_field = {
            "provider_type": "facility",
            "npi": fields["GRP_NPI"],
            # GRP_NPI identifies the group; its clinic names differ between locations.
            "organization_name": fields["GROUPNAME"],
        }
    else:
        provider_by_field = {
            "provider_type": "practitioner",
            "npi": fields["DOC_NPI"],
            "first_name": fields["DOC_FNAME"],
            "last_name": fields["DOC_LNAME"],
        }
    if not all(provider_by_field.values()) or not is_valid_npi(provider_by_field["npi"]):
        raise AllianceRosterError(f"{context} is missing a provider identity or valid NPI")
    return {**location_by_field, **provider_by_field}


def _approved_rows(
    demographics: TextIO, approvals_by_key: dict[_SiteProviderKey, _MembershipApproval], as_of: date
) -> Iterator[dict[str, str]]:
    for line, fields in _read_csv(demographics, _DEMOGRAPHIC_COLUMNS, "demographics"):
        context = f"Alliance demographics line {line}"
        key = _site_provider_key(fields, context)
        approval = approvals_by_key.get(key)
        if approval is not None:
            approval.encountered = True
        if not _is_active_entry(fields, key[2], as_of, context):
            continue
        is_suppressed = _is_suppressed(fields, context)
        if approval is None:
            if is_suppressed:
                continue
            raise AllianceRosterError(f"{context} has no approved scope for this site and provider")
        if "" in approval.networks:
            continue
        # The publisher sets NOPUBLISH per listing, so one practitioner may be hidden at some sites only.
        if approval.is_suppressed not in {None, is_suppressed}:
            raise AllianceRosterError(f"{context} has conflicting NOPUBLISH flags for one site and provider")
        approval.is_suppressed = is_suppressed
        if is_suppressed:
            continue
        directory_fields = _directory_fields(fields, key, context)
        fingerprint = hashlib.sha256(json.dumps(directory_fields, sort_keys=True).encode()).digest()
        if approval.fingerprint is not None:
            if approval.fingerprint != fingerprint:
                raise AllianceRosterError(f"{context} conflicts with an earlier entry for this site and provider")
            continue
        approval.fingerprint = fingerprint
        for network in sorted(approval.networks):
            yield {"network_id": network, **directory_fields}


def iter_alliance_roster(demographics: TextIO, approvals: TextIO, *, as_of: date) -> Iterator[dict[str, str]]:
    """Yield the approved provider-location rows, excluding suppressed and expired entries.

    Approvals must match this roster edition. Each publishable source key must have
    one or more exact network codes or a single empty code to document an exclusion.
    The caller must exhaust the iterator before accepting or publishing an edition.
    """
    approvals_by_key = _load_approvals(approvals)
    yield from _approved_rows(demographics, approvals_by_key, as_of)
    if any(not approval.encountered for approval in approvals_by_key.values()):
        raise AllianceRosterError("Alliance approvals reference a site and provider missing from demographics")
