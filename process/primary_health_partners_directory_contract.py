# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Primary Health Partners WordPress REST responses, parsed into clinics and clinicians."""

from __future__ import annotations

import html
import re
from typing import NamedTuple
from urllib.parse import unquote, urlsplit

from process.clinician_name_matching import clean_surname_tokens
from process.health_system_directory_normalization import PO_BOX, Office, Profile, parse_person_name

OWNER_ID = "primary-health-partners"
SOURCE_ID = "primary-health-partners-directory"
ENTRY_ID = "primary-health-partners-provider-directory"
ORG_NAME = "Primary Health Partners"
NETWORK_ORG_ID = "primary-health-partners-network"
NETWORK_NAME = "Primary Health Partners"
NETWORK_ALIASES = ("Primary Health Partners DPC",)
PREFIX = "primary_health_partners_directory"
URN = "primary-health-partners"
ADAPTER_ID = "primary-health-partners-wp-json-v1"
TRANSPORT = "primary_health_partners_wp_json"
COVERAGE_MODE = "health_system_wp_directory"
IS_FIRST_PARTY_OPERATOR = True
ENDPOINT_SCOPE = "https://primary-healthpartners.com"
ALLOWED_HOSTS = frozenset({"primary-healthpartners.com"})
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
REQUIRES_PROXY = False

USER_AGENT = "provider-directory-importer/1.0"
TEAM_COLLECTION_URL = f"{ENDPOINT_SCOPE}/wp-json/wp/v2/our-team"
PAGES_COLLECTION_URL = f"{ENDPOINT_SCOPE}/wp-json/wp/v2/pages"
WP_PER_PAGE = 100
WP_FIELDS = "id,slug,title,link,content"
MAX_COLLECTION_PAGES = 20

# Primary Health Partners published 11 clinics and 32 clinicians in December 2026.
MIN_CLINICS = 8
MAX_CLINICS = 200
MIN_PROVIDERS = 20
MAX_PROVIDERS = 500
DEFAULT_SPECIALTY = "Primary Care"

_VC_COLUMN_RE = re.compile(r"\[vc_column\b([^\]]*)\](.*?)\[/vc_column\]", re.S)
_VC_ROW_INNER_RE = re.compile(r"\[vc_row_inner\b[^\]]*\](.*?)\[/vc_row_inner\]", re.S)
_COLUMN_LINK_RE = re.compile(r'column_link=(?:&#8221;|")([^"&]*)(?:&#8221;|")')
_VC_HEADING_RE = re.compile(r'vc_custom_heading[^\]]*text=(?:&#8221;|")(.*?)(?:&#8221;|")', re.S)
_VC_COLUMN_TEXT_RE = re.compile(r"\[vc_column_text[^\]]*\](.*?)\[/vc_column_text\]", re.S)
_TEAM_LINK_RE = re.compile(r"https?://primary-healthpartners\.com/our-team/([a-z0-9][a-z0-9_-]{0,120})/?", re.I)
_PHONE_RE = re.compile(r"\(?\b(\d{3})\)?[\s.\-]?(\d{3})[\s.\-](\d{4})\b")
_CITY_STATE_ZIP_RE = re.compile(
    r"^(?P<head>.+?)\s+(?P<city>[A-Za-z][A-Za-z.\s'-]{1,40}),\s*(?P<state>[A-Z]{2})\s+(?P<zip>\d{5})(?:-\d{4})?$"
)
_STREET_SUFFIX_TAIL_RE = re.compile(
    r"^(?P<street>.+?\b(?:St|Street|Blvd|Boulevard|Dr|Drive|Ave|Avenue|Rd|Road|Ct|Court|Cir|Circle|"
    r"Expy|Expressway|Pkwy|Parkway|Ln|Lane|Way|Pl|Place|Trl|Trail|(?:US\s+)?(?:Hwy|Highway|Rt|Rte|Route)\s+\d{1,3}))"
    r"(?:,?\s+(?P<suite>(?:Suite|Ste|Unit|Bldg|Room|Rm|#)\s*[A-Za-z0-9\-]+))?\s+(?P<city>[A-Za-z][A-Za-z.\s'-]{1,40})$",
    re.I,
)
_SUITE_CITY_TAIL_RE = re.compile(
    r"^(?P<street>.+?)(?:,\s*|\s+)(?P<suite>(?:Suite|Ste|Unit|Bldg|Room|Rm|#)\s*[A-Za-z0-9\-]+)\s+"
    r"(?P<city>[A-Za-z][A-Za-z.\s'-]{1,40})$",
    re.I,
)
_EXPLICIT_SUITE_SPLIT_RE = re.compile(
    r"^(?P<street>.+?)(?:,\s*|\s+)(?P<suite>(?:Suite|Ste|Unit|Bldg|Room|Rm|#)\s*[A-Za-z0-9\-]+)$",
    re.I,
)
_NON_SPECIALTY_HEADINGS = frozenset(
    {
        "co-founder",
        "founder",
        "cmo",
        "chairman of the board",
        "physician",
    }
)


class PrimaryHealthPartnersDirectoryError(ValueError):
    """Stop capture before an incomplete or altered WP directory becomes a candidate."""


class ClinicClinicianCard(NamedTuple):
    """One clinician mention parsed from an individual clinic page."""

    slug: str
    display_name: str
    specialties: tuple[str, ...]


def require(condition, code: str) -> None:
    """Raise a source-scoped failure code when an invariant does not hold."""
    if not condition:
        raise PrimaryHealthPartnersDirectoryError(f"{PREFIX}_{code}")


def validated_url(url: str) -> str:
    """Require strict HTTPS on the primary-healthpartners.com host without credentials."""
    parsed = urlsplit(url)
    require(
        parsed.scheme == "https"
        and parsed.hostname in ALLOWED_HOSTS
        and parsed.port is None
        and parsed.username is None
        and parsed.password is None,
        "endpoint_url_invalid",
    )
    return url


def _clean_text(markup: str) -> str:
    without_tags = re.sub(r"<[^>]+>", " ", markup)
    return " ".join(html.unescape(without_tags).split())


def _extract_slug_from_column_link(attrs: str) -> str | None:
    match = _COLUMN_LINK_RE.search(attrs)
    if match is None:
        return None
    for part in match.group(1).split("|"):
        if not part.startswith("url:"):
            continue
        decoded = unquote(part[4:]).strip()
        parsed = urlsplit(decoded)
        if parsed.hostname not in ALLOWED_HOSTS:
            return None
        slug = parsed.path.strip("/")
        if slug and "/" not in slug:
            return slug
    return None


def _split_street_and_suite(raw_street: str) -> tuple[str, str]:
    cleaned = raw_street.strip(" ,")
    match = _EXPLICIT_SUITE_SPLIT_RE.match(cleaned)
    if match is None:
        return cleaned, ""
    suite = " ".join(match.group("suite").split())
    return match.group("street").strip(" ,"), "" if PO_BOX.match(suite) else suite


def _parse_location_card_lines(card_text: str, heading: str) -> Office:
    """Extract phone, street, suite, city, state, and ZIP from one /locations/ card."""
    phone_match = _PHONE_RE.search(card_text)
    phone = f"{phone_match.group(1)}-{phone_match.group(2)}-{phone_match.group(3)}" if phone_match else ""
    without_phone = _PHONE_RE.sub(" ", card_text).strip(" ,")
    city_zip = _CITY_STATE_ZIP_RE.match(without_phone)
    require(city_zip is not None, "locations_card_address_invalid")
    head, state, zip_code = city_zip.group("head").strip(), city_zip.group("state"), city_zip.group("zip")
    city_candidate = city_zip.group("city").strip()
    # Multi-word cities (e.g. "Broken Arrow", "Oklahoma City") can leave the first word in `head`
    # when there is no comma between street/suite and city.
    street_part, suite, city = _resolve_street_and_city(head, city_candidate, heading)
    require(bool(street_part and city) and not PO_BOX.match(street_part), "locations_card_address_invalid")
    office_name = f"{ORG_NAME} - {heading}" if heading else ORG_NAME
    return Office(office_name, street_part, suite, city, state, zip_code, phone)


def _resolve_street_and_city(head: str, city_tail: str, heading: str) -> tuple[str, str, str]:
    combined = f"{head} {city_tail}".strip()
    heading_city = heading.split(",")[0].strip()
    if heading_city:
        matched = re.match(rf"^(?P<front>.+?)\s+(?P<city>{re.escape(heading_city)})$", combined, re.I)
        if matched is not None:
            street, suite = _split_street_and_suite(matched.group("front"))
            return street, suite, matched.group("city")
    suite_match = _SUITE_CITY_TAIL_RE.match(combined)
    if suite_match is not None:
        street = suite_match.group("street").strip(" ,")
        suite = " ".join(suite_match.group("suite").split())
        city = suite_match.group("city").strip(" ,")
        return street, "" if PO_BOX.match(suite) else suite, city
    suffix_match = _STREET_SUFFIX_TAIL_RE.match(combined)
    if suffix_match is not None:
        street = suffix_match.group("street").strip(" ,")
        suite = " ".join((suffix_match.group("suite") or "").split())
        city = suffix_match.group("city").strip(" ,")
        return street, "" if PO_BOX.match(suite) else suite, city
    street, suite = _split_street_and_suite(head)
    return street, suite, city_tail


def parse_locations_page(page_html: str) -> dict[str, Office]:
    """Parse every clinic card on the /locations/ WordPress page into an Office keyed by clinic slug."""
    offices_by_slug: dict[str, Office] = {}
    for attrs, body in _VC_COLUMN_RE.findall(page_html):
        clinic_slug = _extract_slug_from_column_link(attrs)
        if clinic_slug is None:
            continue
        heading_match = _VC_HEADING_RE.search(body)
        text_match = _VC_COLUMN_TEXT_RE.search(body)
        require(heading_match is not None and text_match is not None, f"locations_card_incomplete:{clinic_slug}")
        heading = _clean_text(heading_match.group(1))
        card_text = _clean_text(text_match.group(1))
        office = _parse_location_card_lines(card_text, heading)
        require(clinic_slug not in offices_by_slug, f"locations_duplicate_clinic:{clinic_slug}")
        offices_by_slug[clinic_slug] = office
    require(MIN_CLINICS <= len(offices_by_slug) <= MAX_CLINICS, f"locations_count_invalid:{len(offices_by_slug)}")
    return offices_by_slug


def _clean_specialties(raw_subtitle: str) -> tuple[str, ...]:
    cleaned = _clean_text(raw_subtitle).replace("\u2019", "'")
    labels = []
    for part in cleaned.split(","):
        label = " ".join(part.split()).strip(" -")
        if label and label.lower() not in _NON_SPECIALTY_HEADINGS:
            labels.append(label)
    return tuple(dict.fromkeys(labels))


def parse_clinic_page_doctors(page_html: str) -> list[ClinicClinicianCard]:
    """Read every clinician card on one clinic page, preserving displayed name and specialties."""
    cards_by_slug: dict[str, ClinicClinicianCard] = {}
    for block in _VC_ROW_INNER_RE.findall(page_html):
        slugs = sorted({slug.lower() for slug in _TEAM_LINK_RE.findall(block)})
        if len(slugs) != 1:
            continue
        slug = slugs[0]
        headings = [_clean_text(match) for match in _VC_HEADING_RE.findall(block)]
        display_name = headings[0] if headings else ""
        specialties = _clean_specialties(headings[1]) if len(headings) >= 2 else ()
        existing = cards_by_slug.get(slug)
        merged_specs = tuple(dict.fromkeys((*(existing.specialties if existing else ()), *specialties)))
        chosen_name = existing.display_name if existing is not None else ""
        if display_name and (not chosen_name or _display_name_rank(display_name) > _display_name_rank(chosen_name)):
            chosen_name = display_name
        cards_by_slug[slug] = ClinicClinicianCard(slug, chosen_name, merged_specs)
    # Catch any /our-team/ link on the page that sits outside a vc_row_inner card.
    for slug in sorted({found.lower() for found in _TEAM_LINK_RE.findall(page_html)}):
        cards_by_slug.setdefault(slug, ClinicClinicianCard(slug, "", ()))
    return [cards_by_slug[slug] for slug in sorted(cards_by_slug)]


def _display_name_rank(label: str) -> tuple[int, int, int]:
    """Rank display names by parsed given-name completeness before credential/total length."""
    parsed, _ = parse_person_name(label)
    given_tokens = [token.strip(".") for token in parsed.get("given", []) if token.strip(".")]
    full_given_count = sum(1 for token in given_tokens if len(token) >= 2)
    given_chars = sum(len(token) for token in given_tokens)
    return full_given_count, given_chars, len(label)


def _preferred_display_name(team_title: str, clinic_names: list[str]) -> str:
    """Keep the fuller clinician display name when a clinic page expands an initial or fixes casing."""
    chosen = team_title
    chosen_rank = _display_name_rank(chosen)
    team_name, _ = parse_person_name(team_title)
    team_last = "".join(clean_surname_tokens(team_name.get("family", "")))
    for candidate in clinic_names:
        if not candidate:
            continue
        cand_name, _ = parse_person_name(candidate)
        cand_last = "".join(clean_surname_tokens(cand_name.get("family", "")))
        if team_last and cand_last != team_last:
            continue
        cand_rank = _display_name_rank(candidate)
        if cand_rank > chosen_rank or (candidate.lower() == chosen.lower() and candidate != chosen):
            chosen = candidate
            chosen_rank = cand_rank
    return chosen


def _index_team_titles(team_docs: list[dict]) -> dict[str, str]:
    team_title_by_slug: dict[str, str] = {}
    for doc in team_docs:
        if not isinstance(doc, dict):
            continue
        slug = str(doc.get("slug", "")).strip().lower()
        title = _clean_text(str((doc.get("title") or {}).get("rendered") or ""))
        if slug and title:
            team_title_by_slug[slug] = title
    require(
        MIN_PROVIDERS <= len(team_title_by_slug) <= MAX_PROVIDERS,
        f"team_count_invalid:{len(team_title_by_slug)}",
    )
    return team_title_by_slug


def _collect_clinic_assignments(
    pages_by_slug: dict[str, dict],
    offices_by_clinic: dict[str, Office],
    team_title_by_slug: dict[str, str],
) -> tuple[dict[str, list[Office]], dict[str, list[str]], dict[str, list[str]]]:
    offices_by_doc: dict[str, list[Office]] = {}
    names_by_doc: dict[str, list[str]] = {}
    specs_by_doc: dict[str, list[str]] = {}
    unknown_team_slugs: set[str] = set()
    for clinic_slug, office in sorted(offices_by_clinic.items()):
        require(clinic_slug in pages_by_slug, f"clinic_page_missing:{clinic_slug}")
        clinic_html = str((pages_by_slug[clinic_slug].get("content") or {}).get("rendered") or "")
        cards = parse_clinic_page_doctors(clinic_html)
        require(len(cards) > 0, f"clinic_without_providers:{clinic_slug}")
        for card in cards:
            if card.slug not in team_title_by_slug:
                unknown_team_slugs.add(card.slug)
                continue
            offices_by_doc.setdefault(card.slug, []).append(office)
            if card.display_name:
                names_by_doc.setdefault(card.slug, []).append(card.display_name)
            specs_by_doc.setdefault(card.slug, []).extend(card.specialties)
    require(not unknown_team_slugs, f"unknown_team_slugs:{len(unknown_team_slugs)}")
    return offices_by_doc, names_by_doc, specs_by_doc


def extract_directory_profiles(
    pages_docs: list[dict], team_docs: list[dict]
) -> tuple[list[tuple[str, Profile]], dict[str, int]]:
    """Join /locations/, clinic pages, and /our-team/ entries into verified Profile objects."""
    require(isinstance(pages_docs, list) and isinstance(team_docs, list), "wp_collection_invalid")
    pages_by_slug = {
        str(doc.get("slug", "")).strip().lower(): doc
        for doc in pages_docs
        if isinstance(doc, dict) and str(doc.get("slug", "")).strip()
    }
    require("locations" in pages_by_slug, "locations_page_missing")
    locations_html = str((pages_by_slug["locations"].get("content") or {}).get("rendered") or "")
    offices_by_clinic = parse_locations_page(locations_html)
    team_title_by_slug = _index_team_titles(team_docs)
    offices_by_doc, names_by_doc, specs_by_doc = _collect_clinic_assignments(
        pages_by_slug, offices_by_clinic, team_title_by_slug
    )
    unassigned_team = sorted(set(team_title_by_slug) - set(offices_by_doc))
    require(
        len(unassigned_team) * 20 <= len(team_title_by_slug),
        f"unassigned_team_providers:{len(unassigned_team)}",
    )
    profiles: list[tuple[str, Profile]] = []
    for doc_slug in sorted(team_title_by_slug):
        offices = tuple(dict.fromkeys(offices_by_doc.get(doc_slug, ())))
        display_name = _preferred_display_name(team_title_by_slug[doc_slug], names_by_doc.get(doc_slug, []))
        specialties = tuple(dict.fromkeys(specs_by_doc.get(doc_slug, ()))) or (DEFAULT_SPECIALTY,)
        profiles.append((doc_slug, Profile("", display_name, specialties, offices, 0)))
    summary = {
        "clinics_listed": len(offices_by_clinic),
        "team_records": len(team_title_by_slug),
        "unassigned_team_providers": len(unassigned_team),
    }
    return profiles, summary
