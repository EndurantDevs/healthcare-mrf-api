# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Ohio PPO Connect search form and paginated HTML roster parser."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass
from typing import NamedTuple

from process.ohio_health_choice_directory_contract import (
    FACILITIES,
    PRACTITIONERS,
    ListedProvider,
    NetworkSpec,
)

OWNER_ID = "ohio-ppo-connect"
SOURCE_ID = "ohio-ppo-connect-directory"
ENTRY_ID = "ohio-ppo-connect-provider-directory"
ORG_NAME = "Ohio PPO Connect"
PREFIX = "ohio_ppo_connect_directory"
URN = "ohio-ppo-connect-directory"
ADAPTER_ID = "ohio-ppo-connect-public-search-v1"
TRANSPORT = "ohio_ppo_connect_public_search"
COVERAGE_MODE = "public_provider_search_complete_network_pages"
ENDPOINT_SCOPE = "https://www.ohioppoconnect.com"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")

SEARCH_URL = f"{ENDPOINT_SCOPE}/providersearch.php"
PAGE_SIZE = 30
SORT_BY_NAME_ASC = "2"

NETWORKS = (NetworkSpec("1", "1", "Ohio PPO Connect"),)

_COMMENT = re.compile(r"<!--.*?-->", re.S)
_TAG = re.compile(r"<[^>]+>")
_LINE_BREAK = re.compile(r"<br\s*/?>", re.I)
_INPUT_TAG = re.compile(r"<input\b[^>]*>", re.I)
_ATTR = re.compile(r"""\b([a-zA-Z_:][-a-zA-Z0-9_:.]*)\s*=\s*(?:"([^"]*)"|'([^']*)')""")
_RANGE = re.compile(r"\((\d+)-(\d+)\)\s+of\s+(\d+)")
_UPDATED = re.compile(r"Last Updated:\s*(\d\d)-(\d\d)-(\d{4})")
_NEXT_BUTTON = re.compile(r"""<button\b[^>]*\bname\s*=\s*["']next["'][^>]*>""", re.I)
_CARD = re.compile(r"""<div\b[^>]*\bclass\s*=\s*["']card\b[^"']*["'][^>]*>(.*?)</table>""", re.S | re.I)
_CARD_TITLE = re.compile(r"""<h5\b[^>]*\bclass\s*=\s*["']card-title["'][^>]*>(.*?)</h5>""", re.S | re.I)
_CARD_ROW = re.compile(
    r"""<td\b[^>]*\bclass\s*=\s*["']card-label["'][^>]*>(.*?)</td>\s*"""
    r"""<td\b[^>]*\bclass\s*=\s*["']card-value["'][^>]*>(.*?)</td>""",
    re.S | re.I,
)


class OhioPpoConnectDirectoryError(ValueError):
    """Stop the capture before an incomplete or changed roster becomes a candidate."""


def require(condition, code):
    """Raise a source-scoped failure code."""
    if not condition:
        raise OhioPpoConnectDirectoryError(f"{PREFIX}_{code}")


class SearchForm(NamedTuple):
    """The network and provider-type menus on the public search form."""

    network_by_id: dict[str, str]
    provider_type_by_id: dict[str, str]


@dataclass(frozen=True)
class SearchPage:
    """One verified result page and its provider cards."""

    start: int
    end: int
    total: int
    offset: int
    last_updated: str
    has_next: bool
    providers: tuple[ListedProvider, ...]


def page_fields(network, provider_type, *, offset=0, total=None):
    """Build the stateless POST form fields for one page of a whole network roster."""
    field_by_name = {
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
        "drpSort": SORT_BY_NAME_ASC,
    }
    if offset > 0:
        require(total is not None and total > 0 and offset % PAGE_SIZE == 0, "page_offset_invalid")
        field_by_name["currentOffset"] = str(offset - PAGE_SIZE)
        field_by_name["currentTotal"] = str(total)
        field_by_name["next"] = "Next"
    return field_by_name


def _strip_comments(document):
    return _COMMENT.sub("", document.decode("utf-8", "replace"))


def _clean_text(fragment):
    return " ".join(html.unescape(_TAG.sub(" ", fragment)).split())


def _menu(page, name):
    menu = re.search(
        rf"""<select\b[^>]*\bname\s*=\s*["']{re.escape(name)}["'][^>]*>(.*?)</select>""", page, re.S | re.I
    )
    require(menu, "form_changed")
    options = re.findall(r"""<option\b[^>]*\bvalue\s*=\s*["'](\d+)["'][^>]*>([^<]*)</option>""", menu[1], re.I)
    label_by_id = {
        option_id: " ".join(html.unescape(label).split()) for option_id, label in options if option_id != "0"
    }
    require(label_by_id, "form_changed")
    return label_by_id


def parse_form(document):
    """Read the network and provider-type options offered by the public search form."""
    page = _strip_comments(document)
    return SearchForm(_menu(page, "drpNetwork"), _menu(page, "drpProviderType"))


def _hidden_int(page, name):
    for tag in _INPUT_TAG.findall(page):
        attr_by_name = {key.lower(): (dq or sq) for key, dq, sq in _ATTR.findall(tag)}
        if attr_by_name.get("name") == name:
            value = attr_by_name.get("value", "")
            require(value.isdigit(), f"page_hidden_invalid:{name}")
            return int(value)
    raise OhioPpoConnectDirectoryError(f"{PREFIX}_page_hidden_missing:{name}")


def _parse_card(card_html, row_number):
    title_match = _CARD_TITLE.search(card_html)
    require(title_match, f"page_card_title_missing:{row_number}")
    name = _clean_text(title_match[1])
    text_by_label = {}
    address_raw = ""
    for raw_label, raw_value in _CARD_ROW.findall(card_html):
        label = _clean_text(raw_label)
        require(label and label not in text_by_label, f"page_card_fields_repeated:{row_number}")
        if label == "Address":
            address_raw = raw_value
        text_by_label[label] = _clean_text(raw_value)
    specialty = text_by_label.get("Specialty") or text_by_label.get("Type") or ""
    place_fields = [text_by_label.get(label, "") for label in ("City", "State", "Zip Code")]
    street_line = html.unescape(_TAG.sub("", _LINE_BREAK.sub("  ", address_raw))).strip()
    street, _, suite = street_line.partition("  ")
    street = " ".join(street.split())
    suite = " ".join(suite.split())
    require(name and specialty and street and all(place_fields), f"page_card_incomplete:{row_number}")
    return ListedProvider(
        name,
        street,
        suite,
        *place_fields,
        text_by_label.get("Phone", ""),
        specialty,
        text_by_label.get("Gender", ""),
    )


def parse_page(document, *, expected_offset):
    """Parse one search result page and reject any offset, range, count, or date mismatch."""
    page = _strip_comments(document)
    offset = _hidden_int(page, "currentOffset")
    total = _hidden_int(page, "currentTotal")
    require(offset == expected_offset, f"page_offset_mismatch:{offset}:{expected_offset}")
    require(total > 0, "page_total_empty")
    range_match = _RANGE.search(page)
    require(range_match, "page_range_missing")
    start, end, range_total = map(int, range_match.groups())
    expected_end = min(expected_offset + PAGE_SIZE, total)
    require(
        range_total == total and start == expected_offset + 1 and end == expected_end,
        f"page_range_mismatch:{start}:{end}:{range_total}:{expected_offset}:{total}",
    )
    updates = _UPDATED.findall(page)
    update_dates = {f"{year}-{month}-{day}" for month, day, year in updates}
    require(len(update_dates) == 1, "page_update_date_missing")
    cards = _CARD.findall(page)
    expected_cards = end - start + 1
    require(len(cards) == expected_cards, f"page_card_count_mismatch:{len(cards)}:{expected_cards}")
    has_next = bool(_NEXT_BUTTON.search(page))
    require(has_next == (end < total), f"page_next_button_mismatch:{has_next}:{end}:{total}")
    providers = tuple(_parse_card(card, start + idx) for idx, card in enumerate(cards))
    return SearchPage(start, end, total, offset, next(iter(update_dates)), has_next, providers)


__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "FACILITIES",
    "NETWORKS",
    "ORG_NAME",
    "OWNER_ID",
    "PAGE_SIZE",
    "PRACTITIONERS",
    "PREFIX",
    "RESOURCE_TYPES",
    "SEARCH_URL",
    "SORT_BY_NAME_ASC",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "ListedProvider",
    "NetworkSpec",
    "OhioPpoConnectDirectoryError",
    "SearchForm",
    "SearchPage",
    "page_fields",
    "parse_form",
    "parse_page",
    "require",
]
