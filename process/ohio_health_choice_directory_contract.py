# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Ohio Health Choice search forms and roster exports, parsed without a PDF dependency."""

from __future__ import annotations

import html
import re
import zlib
from dataclasses import dataclass
from typing import NamedTuple
from urllib.parse import quote, urlencode

OWNER_ID = "ohio-health-choice"
SOURCE_ID = "ohio-health-choice-directory"
ENTRY_ID = "ohio-health-choice-provider-directory"
ORG_NAME = "Ohio Health Choice"
PREFIX = "ohio_health_choice_directory"
URN = "ohio-health-choice-directory"
ADAPTER_ID = "ohio-health-choice-public-export-v1"
TRANSPORT = "ohio_health_choice_public_export"
COVERAGE_MODE = "public_provider_search_complete_network_exports"
ENDPOINT_SCOPE = "https://www.ohiohealthchoice.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

SEARCH_URL = f"{ENDPOINT_SCOPE}/providersearch.php"
EXPORT_URL = f"{ENDPOINT_SCOPE}/pdf.php"
PRACTITIONERS, FACILITIES = "1", "2"
# The publisher stops an export at about 30 seconds, near 80,000 rows. Larger rosters are split by specialty.
MAX_ROWS_PER_EXPORT = 50_000

_MAX_PAGE_STREAM_BYTES = 4 * 1024 * 1024
_PAGE_STREAM = re.compile(rb"/Filter /FlateDecode /Length (\d{1,8})>>\s*stream\r?\n")
_TEXT = re.compile(rb"\bTd\s+\(((?:\\.|[^\\)])*)\)\s*Tj", re.S)
_ESCAPE = re.compile(rb"\\([0-7]{1,3}|.)", re.S)
_CONTROL_BY_ESCAPE = {b"n": b"\n", b"r": b"\r", b"t": b"\t", b"b": b"", b"f": b""}
_ROW = re.compile(r"(\d+)\) (.*)", re.S)
_FIELD = re.compile(r"(Address|City|State|Zip Code|Phone|Specialty|Type|Gender): ?(.*)", re.S)
_SUFFIXES = frozenset({"JR", "SR", "II", "III", "IV", "V"})


class OhioHealthChoiceDirectoryError(ValueError):
    """Stop the capture before an incomplete or changed roster becomes a candidate."""


def require(condition, code):
    """Raise a source-scoped failure code."""
    if not condition:
        raise OhioHealthChoiceDirectoryError(f"{PREFIX}_{code}")


class NetworkSpec(NamedTuple):
    """One roster the public search can export, under the publisher's exact label."""

    network_id: str
    company: str
    name: str


# The NOMS page repeats network 1 under another label. NWOHP (58) has no export and UH Choice is on another site.
NETWORKS = (
    NetworkSpec("1", "1", "PREFERRED HEALTH CHOICE / PREFERRED HEALTH CHOICE PLUS"),
    NetworkSpec("42", "1", "OHIO HEALTH CHOICE FOR SUMMACARE MEMBERS"),
    NetworkSpec("80", "1", "SUMMA HEALTH 100"),
    NetworkSpec("29", "2", "NWOHP CHOICE"),
)


class SearchForm(NamedTuple):
    """The menus of one search form, as labels by option id."""

    network_by_id: dict
    specialty_by_id: dict


class ListedProvider(NamedTuple):
    """One provider at one address, as printed by the publisher."""

    name: str
    address: str
    suite: str
    city: str
    state: str
    zip_code: str
    phone: str
    specialty: str
    gender: str


@dataclass(frozen=True)
class RosterExport:
    """The complete numbered rows of one export and the publisher's update date."""

    network_name: str
    last_updated: str
    providers: tuple[ListedProvider, ...]


def form_url(company):
    """Address the search form that lists a company's networks and specialties."""
    return f"{SEARCH_URL}?{urlencode({'company': company})}"


def search_fields(network, provider_type):
    """Fill the public search form for one whole network roster."""
    return {
        "drpNetwork": network.network_id,
        "drpProviderType": provider_type,
        "last-name": "",
        "first-name": "",
        "drpSpecialty": "0",
        "facility-name": "",
        "drpFacilityType": "0",
        "zip-code": "",
        "drpRadius": "10",
        "companyHidden": network.company,
        "hostHidden": ENDPOINT_SCOPE.removeprefix("https://"),
        "city": "",
        "drpState": "- ALL -",
        "drpCounty": "",
    }


def export_url(network, provider_type, specialty_id=""):
    """Build the result page's own print link. A zero specialty filters every row out, so it stays blank."""
    query_by_name = {
        "networkID": network.network_id,
        "facilityTypeID": "",
        "providerTypeID": provider_type,
        "lname": "",
        "fname": "",
        "alias": "",
        "city": "",
        "state": "- ALL -",
        "county": "",
        "zipCode": "",
        "radius": "10",
        "specialtyID": specialty_id,
        "gender": "",
        "company": network.company,
        "sort": "2",
    }
    return f"{EXPORT_URL}?{urlencode(query_by_name, quote_via=quote)}"


def _menu(page, name):
    """Read one select list as labels by option id, without its placeholder."""
    menu = re.search(rf'<select\b[^>]*\bname\s*=\s*"{re.escape(name)}"[^>]*>(.*?)</select>', page, re.S)
    require(menu, "form_changed")
    options = re.findall(r'<option\s+value\s*=\s*"(\d+)"[^>]*>([^<]*)</option>', menu[1])
    label_by_id = {
        option_id: " ".join(html.unescape(label).split()) for option_id, label in options if option_id != "0"
    }
    require(label_by_id, "form_changed")
    return label_by_id


def parse_form(document):
    """Read the networks and the specialties that one company's search form offers."""
    page = document.decode("utf-8", "replace")
    return SearchForm(_menu(page, "drpNetwork"), _menu(page, "drpSpecialty"))


def parse_stated_total(document):
    """Read the number of matches that the publisher states for a search."""
    total = re.search(rb"name\s*=\s*['\"]currentTotal['\"]\s+value\s*=\s*['\"](\d+)['\"]", document)
    require(total, "stated_total_missing")
    return int(total[1])


def _unescape(match):
    escaped = match[1]
    if escaped[0] in b"01234567":
        return bytes([int(escaped, 8) & 0xFF])
    return _CONTROL_BY_ESCAPE.get(escaped, escaped)


def _text_lines(document):
    """Yield the text of each page stream in drawing order."""
    require(document.startswith(b"%PDF-") and document.rstrip().endswith(b"%%EOF"), "export_not_a_complete_pdf")
    for header in _PAGE_STREAM.finditer(document):
        inflater = zlib.decompressobj()
        try:
            stream = inflater.decompress(document[header.end() : header.end() + int(header[1])], _MAX_PAGE_STREAM_BYTES)
        except zlib.error:
            raise OhioHealthChoiceDirectoryError(f"{PREFIX}_export_page_invalid") from None
        require(inflater.eof, "export_page_invalid")
        for text in _TEXT.finditer(stream):
            yield _ESCAPE.sub(_unescape, text[1]).decode("cp1252", "replace").strip()


def _listed_provider(number, raw_name, text_by_label):
    specialty = text_by_label.get("Specialty") or text_by_label.get("Type")
    street_line = text_by_label.get("Address", "")
    place_fields = [text_by_label.get(label, "") for label in ("City", "State", "Zip Code")]
    # One published name carries a line break and is repeated after it. The last line is the complete one.
    name = raw_name.splitlines()[-1] if raw_name else ""
    require(name and specialty and street_line and all(place_fields), f"export_row_incomplete:{number}")
    # Two or more spaces separate the street line from the second address line.
    street, _, suite = street_line.strip().partition("  ")
    phone, gender = text_by_label.get("Phone", ""), text_by_label.get("Gender", "")
    fields = [name, street, suite, *place_fields, phone, specialty, gender]
    return ListedProvider(*(" ".join(field.split()) for field in fields))


def _listed_rows(lines):
    """Group the lines after the stated count by row number, which must run from one without a gap."""
    rows = []
    for line in lines:
        if numbered := _ROW.fullmatch(line):
            require(int(numbered[1]) == len(rows) + 1, "export_row_sequence_invalid")
            rows.append((numbered[2], {}))
        elif rows and (field := _FIELD.fullmatch(line)):
            require(field[1] not in rows[-1][1], "export_row_fields_repeated")
            rows[-1][1][field[1]] = field[2]
    return rows


def parse_export(document):
    """Return every row of an export, or fail when the rows do not equal the count the document states."""
    lines = list(_text_lines(document))
    stated_at = next((at for at, line in enumerate(lines) if line.endswith(" records displayed")), None)
    require(stated_at is not None, "export_row_count_missing")
    rows = _listed_rows(lines[stated_at + 1 :])
    require(lines[stated_at] == f"{len(rows)} records displayed", "export_row_count_mismatch")
    networks = [line.removeprefix("Network:").strip() for line in lines[:stated_at] if line.startswith("Network:")]
    updates = [re.fullmatch(r"Last Updated: (\d\d)-(\d\d)-(\d{4})", line) for line in lines[-3:]]
    update_dates = [f"{update[3]}-{update[1]}-{update[2]}" for update in updates if update]
    # Only an export without rows is printed without its update date.
    require(not rows or len(update_dates) == 1, "export_update_date_missing")
    return RosterExport(
        " ".join(networks),
        "".join(update_dates),
        tuple(_listed_provider(number, *row) for number, row in enumerate(rows, 1)),
    )


def parse_person_name(listed_name):
    """Split a published 'LAST, FIRST, M (CREDENTIAL)' name into family, given names, suffix and credential."""
    credential = re.search(r"\(([^()]*)\)$", listed_name)
    text = listed_name[: credential.start()] if credential else listed_name
    family, *given_parts = map(str.strip, text.split(","))
    if not any(given_parts):
        # A few names have no comma: 'LAST. FIRST' or 'LAST FIRST'.
        family, _, first = family.partition(". ") if ". " in family else family.partition(" ")
        given_parts = [first]
    given_names = " ".join(given_parts).split()
    family_tokens = family.split()
    suffix = ""
    if len(family_tokens) > 1 and family_tokens[-1].rstrip(".") in _SUFFIXES:
        suffix = family_tokens.pop().rstrip(".")
    elif len(given_names) > 1 and given_names[0].rstrip(".") in _SUFFIXES - {"V"}:
        suffix = given_names.pop(0).rstrip(".")
    elif len(given_names) > 1 and given_names[-1].rstrip(".") in _SUFFIXES - {"V"}:
        suffix = given_names.pop().rstrip(".")
    require(family_tokens, "person_name_invalid")
    return " ".join(family_tokens), tuple(given_names), suffix, " ".join(credential[1].split()) if credential else ""
