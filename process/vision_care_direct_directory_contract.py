# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identities, request URLs, and strict response parsers for Vision Care Direct."""

import html
import re
from dataclasses import dataclass
from urllib.parse import urlencode

from process.vsp_directory_http import strict_json

ORG_NAME = "Vision Care Direct"
PREFIX = "vision_care_direct_directory"
URN = "vision-care-direct"
COVERAGE_MODE = "first_party_vision_city_prefix_cover"
SOURCE_ID = "vision-care-direct-directory"
ENTRY_ID = "vision-care-direct-provider-directory"
ADAPTER_ID = "vision-care-direct-directory-jsonp-v1"
TRANSPORT = "vision_care_direct_directory_jsonp"
ENDPOINT_SCOPE = "https://admin.vcdplans.com"
SEARCH_URL = ENDPOINT_SCOPE + "/DoctorSearch/SearchNew.ashx"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

SERVER_MAX_ROWS = 500
GLASSES_SERVICE = "3"

_CALLBACK = "cb"
_JSONP_RE = re.compile(rf"\s*{_CALLBACK}\s*\((.*)\)\s*;?\s*", re.DOTALL)
_CITY_STATE_ZIP_RE = re.compile(r"(?P<city>.*?),\s*(?P<state>[A-Z]{2})?\s*(?P<zip>\S*)")
_ZIP_RE = re.compile(r"\d{5}(?:-\d{4})?")
_PUERTO_RICO_ZIP_PREFIXES = ("006", "007", "009")


class VisionCareDirectDirectoryError(ValueError):
    """Expose static source errors without URLs, credentials, or provider details."""


@dataclass(frozen=True)
class Office:
    """One validated office row from the publisher's search response."""

    office_id: int
    name: str
    lines: tuple[str, ...]
    city: str
    listed_state: str
    postal_code: str
    phone: str
    is_plus: bool
    latitude: float | None
    longitude: float | None

    @property
    def state(self):
        """Fill the state the publisher leaves blank on some Puerto Rico offices."""
        if not self.listed_state and self.postal_code.startswith(_PUERTO_RICO_ZIP_PREFIXES):
            return "PR"
        return self.listed_state


def require(is_valid, code):
    """Reject malformed publisher evidence before it enters a candidate dataset."""
    if not is_valid:
        raise VisionCareDirectDirectoryError(f"{PREFIX}_{code}")


def clean_text(text):
    """Decode HTML entities and collapse whitespace."""
    return " ".join(html.unescape(text).split())


def search_url(*, city="", state=""):
    """Build one office search by city prefix or by state."""
    query_by_name = {"state": state, "city": city, "zip": "", "dist": "", "doctor": "", "checks": ""}
    return f"{SEARCH_URL}?{urlencode({**query_by_name, 'callback': _CALLBACK})}"


def details_url(office_id):
    """Build the request for one office's services and doctors."""
    return f"{SEARCH_URL}?{urlencode({'op': 'GetDetails', 'locationID': office_id, 'callback': _CALLBACK})}"


def parse_jsonp(raw_bytes):
    """Unwrap the exact callback envelope and reject truncated or non-JSON bodies."""
    try:
        envelope = _JSONP_RE.fullmatch(raw_bytes.decode("utf-8"))
        require(envelope is not None, "response_invalid")
        return strict_json(envelope.group(1))
    except ValueError as error:
        raise VisionCareDirectDirectoryError(f"{PREFIX}_response_invalid") from error


def parse_office(office_row):
    """Validate one positional search row: id, name, contact, hours, plus labs, flags, brands, position."""
    require(
        type(office_row) is list
        and len(office_row) == 11
        and type(office_row[0]) is int
        and office_row[0] > 0
        and type(office_row[1]) is str
        and type(office_row[2]) is str
        and (office_row[4] is None or type(office_row[4]) is str)
        and all(coordinate is None or type(coordinate) in (int, float) for coordinate in office_row[8:10]),
        "office_row_invalid",
    )
    contact_parts = [clean_text(part) for part in office_row[2].split("|")]
    require(len(contact_parts) >= 3, "office_contact_invalid")
    *lines, city_state_zip, phone = contact_parts
    place = _CITY_STATE_ZIP_RE.fullmatch(city_state_zip)
    require(place is not None and clean_text(office_row[1]), "office_contact_invalid")
    return Office(
        office_id=office_row[0],
        name=clean_text(office_row[1]),
        lines=tuple(line for line in lines if line),
        city=place["city"],
        listed_state=place["state"] or "",
        # The publisher lists an occasional mistyped ZIP code; keep the office and leave its ZIP blank.
        postal_code=place["zip"] if _ZIP_RE.fullmatch(place["zip"]) else "",
        phone=phone,
        is_plus=office_row[4] is not None,
        latitude=office_row[8],
        longitude=office_row[9],
    )


def parse_search(raw_bytes):
    """Return validated raw search rows by office id."""
    rows = parse_jsonp(raw_bytes)
    require(type(rows) is list and len(rows) <= SERVER_MAX_ROWS, "search_invalid")
    rows_by_id = {parse_office(row).office_id: row for row in rows}
    require(len(rows_by_id) == len(rows), "search_duplicate_office")
    return rows_by_id


def parse_details(raw_bytes):
    """Return one office's service codes and its (doctor id, name) entries."""
    details = parse_jsonp(raw_bytes)
    require(
        type(details) is dict and type(details.get("Services")) is str and type(details.get("Doctors")) is list,
        "details_invalid",
    )
    doctors = details["Doctors"]
    require(
        all(
            type(doctor) is list and len(doctor) >= 2 and type(doctor[0]) is int and type(doctor[1]) is str
            for doctor in doctors
        ),
        "details_invalid",
    )
    return {
        "services": [code for code in details["Services"].split("|") if code],
        "doctors": [[doctor[0], clean_text(doctor[1])] for doctor in doctors],
    }
