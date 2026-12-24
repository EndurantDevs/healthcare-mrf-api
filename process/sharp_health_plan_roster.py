# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prepare office memberships from the four Sharp Health Plan commercial directories."""

import hashlib
import re
from collections import defaultdict
from datetime import date

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.tic_network_roster import iter_tic_roster
from process.vsp_directory_http import strict_json

SOURCE_ID = "sharp-health-plan-roster-directory"
_NETWORKS = {"0310.0001": "Choice", "0310.0002": "Performance", "0310.0003": "Premier", "0310.0004": "Value"}
NETWORK_NAMES = {key: f"Sharp Health Plan {name}" for key, name in _NETWORKS.items()}
_MAX_TEXT_BYTES = 32 * 1024**2
_STREET = re.compile(r"[0-9]+[A-Za-z]? .+")
_CITY_STATE_ZIP = re.compile(r", ([A-Za-z .]+), ([A-Z]{2}) ([0-9]{5}(?:-[0-9]{4})?)$")
_GLOSSARY = ("NPI: National Provider Identifier number.", "NPI: Número de ldentificación Nacional del Proveedor.")


def _address(block):
    # Raw PDF reading order keeps the street and an optional clinic name immediately above Phone.
    candidates = []
    for end, line in enumerate(block):
        if not re.search(r"[0-9]{5}(?:-[0-9]{4})?$", line):
            continue
        if end + 1 < len(block) and not re.match(r"^(?:\uf0ab )?Clinic/Practice:", block[end + 1]):
            continue
        address = line if _STREET.match(line) else " ".join(block[max(0, end - 1) : end + 1])
        if _CITY_STATE_ZIP.search(address):
            candidates.append(address)
    if len(candidates) != 1:
        raise ValueError("sharp_directory_address_ambiguous")
    return candidates[0]


def _listing_sites(text, network_id, published):
    pages = text.split("\f", 2)
    if len(pages) != 3:
        raise ValueError("sharp_directory_scope_invalid")
    cover, issue, body = pages
    if (
        f"{_NETWORKS[network_id]} Network" not in cover.splitlines()
        or f"(Network ID {network_id})" not in cover
        or f"{published.year} Provider and" not in cover
        or issue.splitlines()[:1] != [f"Published {published:%B} {published.day}, {published.year}"]
        or "Sharp Health Plan" not in body[:250]
    ):
        raise ValueError("sharp_directory_scope_invalid")

    lines = body.splitlines()
    sites = defaultdict(set)
    last = listings = home_visits = virtual = 0
    pending = None
    for pos, line in enumerate(lines):
        if line.startswith("Phone:"):
            if pending is not None:
                raise ValueError("sharp_directory_missing_npi")
            # Printed entries have at most two address lines and eight clinic lines.
            address = _address(lines[max(last, pos - 10) : pos])
            last = pos + 1
            if "Virtual, In Home and In Facility Care" in address:
                virtual += 1
            else:
                pending = address
            continue
        if not line.startswith("NPI:") or line in _GLOSSARY:
            continue
        npi = line.removeprefix("NPI:").strip()
        # A continued listing can span a page header but never another listing.
        if pending is None or pos - last > 32 or not is_valid_npi(npi):
            raise ValueError("sharp_directory_invalid_listing")
        listings += 1
        # A visit alone cannot establish an office. Keep the NPI for the completeness check.
        offices = sites[npi]
        if "Patient Home Visit" in pending:
            home_visits += 1
        elif _STREET.match(pending):
            offices.add(pending)
        else:
            raise ValueError("sharp_directory_street_missing")
        pending = None
        last = pos + 1
    if pending is not None or not sites or not all(sites.values()):
        raise ValueError("sharp_directory_incomplete")
    return sites, {
        "listings": listings,
        "home_visits": home_visits,
        "virtual": virtual,
        "memberships": sum(map(len, sites.values())),
    }


def _site_fields(address):
    street, city, state, postal_code, _ = _CITY_STATE_ZIP.split(address)
    line1, _, line2 = street.partition(", ")
    return {
        "site_id": hashlib.sha256(address.encode()).hexdigest(),
        "address_line1": line1,
        "address_line2": line2,
        "city": city,
        "state": state,
        "postal_code": postal_code,
    }


def iter_sharp_roster(directory, review_path, snapshot_date):
    """Check all four reviewed extracts before emitting one row per NPI, address and network."""
    review = strict_json(review_path.read_bytes())
    if not (
        isinstance(review, dict)
        and set(review) == {"directories", "identities"}
        and isinstance(review["directories"], dict)
        and review["directories"].keys() == _NETWORKS.keys()
        and isinstance(review["identities"], dict)
        and all(review["identities"].values())
    ):
        raise ValueError("sharp_directory_review_invalid")
    published = date.fromisoformat(snapshot_date)
    sites_by_network = {}
    for key, name in _NETWORKS.items():
        with (directory / f"{name.lower()}_provider_directory.txt").open("rb") as stream:
            raw = stream.read(_MAX_TEXT_BYTES + 1)
        if len(raw) > _MAX_TEXT_BYTES:
            raise ValueError("sharp_directory_too_large")
        sites_by_npi, totals = _listing_sites(raw.decode("utf-8"), key, published)
        expected = review["directories"][key]
        if expected != {"sha256": hashlib.sha256(raw).hexdigest(), **totals} or any(
            type(expected[field]) is not int for field in totals
        ):
            raise ValueError("sharp_directory_review_mismatch")
        sites_by_network[key] = sites_by_npi
    npis_by_network = {key: set(sites_by_npi) for key, sites_by_npi in sites_by_network.items()}
    for member in iter_tic_roster(npis_by_network, review["identities"]):
        for address in sorted(sites_by_network[member["network_id"]][member["npi"]]):
            yield {**member, **_site_fields(address)}
