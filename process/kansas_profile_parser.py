# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure HTML parser for Kansas State Board of Healing Arts (KSBHA) profile pages."""

from __future__ import annotations

import html
import re
from html.parser import HTMLParser
from typing import Any

from process.socrata_license_roster import clean_roster_text, parse_iso_or_mdy_date, split_name_and_suffix

_TAG_RE = re.compile(r"<[^>]+>")
_BR_RE = re.compile(r"<br\s*/?>", re.IGNORECASE)
_DIV_INFOBOX_OPEN_RE = re.compile(
    r'<div\b[^>]*class=["\'][^"\']*infobox[^"\']*["\'][^>]*>',
    re.IGNORECASE,
)
_DIV_TAG_RE = re.compile(r"<(/?)div\b[^>]*>", re.IGNORECASE)
_H3_RE = re.compile(r"<h3\b[^>]*>(.*?)</h3>", re.IGNORECASE | re.DOTALL)
_LI_RE = re.compile(r"<li\b[^>]*>(.*?)</li>", re.IGNORECASE | re.DOTALL)
_P_RE = re.compile(r"<p\b([^>]*)>(.*?)</p>", re.IGNORECASE | re.DOTALL)
_STRONG_LABEL_RE = re.compile(
    r"<strong\b[^>]*>\s*([^<:]+?):\s*</strong>(.*?)(?=<strong\b|$)", re.IGNORECASE | re.DOTALL
)
_PROFILE_FOR_RE = re.compile(r"^\s*Profile\s+for\s+", re.IGNORECASE)
_CREDENTIAL_TAIL_RE = re.compile(r"(?:,\s*|\s+)(?:M\.?D\.?|D\.?O\.?)\s*$", re.IGNORECASE)
_YEAR_RE = re.compile(r"\b((?:19|20)[0-9]{2})\b")
_PLACEHOLDER_VALUES = frozenset(
    {
        "unknown",
        "none",
        "none reported",
        "n/a",
        "na",
        "not available",
        "not applicable",
        "not reported",
        "unspecified",
    }
)
_DISCLAIMER_MARKER = "specialties and board certifications are for"


def _strip_tags(fragment: str) -> str:
    return clean_roster_text(html.unescape(_TAG_RE.sub(" ", fragment)))


def _split_br_lines(fragment: str) -> list[str]:
    collapsed = re.sub(r"[\r\n]+", " ", fragment)
    with_breaks = _BR_RE.sub("\n", collapsed)
    plain = html.unescape(_TAG_RE.sub(" ", with_breaks))
    return [clean_roster_text(line) for line in plain.splitlines() if clean_roster_text(line)]


def _is_placeholder(raw_text: str) -> bool:
    cleaned = clean_roster_text(raw_text).casefold().strip(" .:-")
    return not cleaned or cleaned in _PLACEHOLDER_VALUES


def is_ks_not_found_html(html_text: str) -> bool:
    """Return true only when KSBHA search results explicitly report zero licensees found."""
    lowered = html_text.casefold()
    return "no licensees found" in lowered and ("ksbha" in lowered or "search results" in lowered)


def is_ks_results_page_html(html_text: str) -> bool:
    """Return true when the HTML document is a recognized KSBHA search results page."""
    lowered = html_text.casefold()
    return ("search results" in lowered and "tablesorter" in lowered) or is_ks_not_found_html(html_text)


def _detail_href_from_attrs(attrs: list[tuple[str, str | None]]) -> str:
    for attr_name, attr_val in attrs:
        if attr_name.lower() == "href" and attr_val and "details.html" in attr_val.casefold():
            return attr_val
    return ""


class _KsResultsTableParser(HTMLParser):
    """Extract licensee rows and detail links from the KSBHA results table."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._is_in_tbody = False
        self._is_in_row = False
        self._cell_chunks: list[str] | None = None
        self._row_cells: list[str] = []
        self._row_href = ""
        self.rows: list[dict[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track table body, row, cell, and detail link opening tags."""
        lowered = tag.lower()
        if lowered == "tbody":
            self._is_in_tbody = True
        elif lowered == "tr" and self._is_in_tbody:
            self._is_in_row = True
            self._row_cells = []
            self._row_href = ""
        elif lowered == "td" and self._is_in_row:
            self._cell_chunks = []
        elif lowered == "a" and self._cell_chunks is not None and not self._row_href:
            self._row_href = _detail_href_from_attrs(attrs)

    def handle_data(self, data: str) -> None:
        """Collect text content inside active results table cells."""
        if self._cell_chunks is not None:
            self._cell_chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize completed cells and rows inside the results table."""
        lowered = tag.lower()
        if lowered == "td" and self._cell_chunks is not None:
            self._row_cells.append(clean_roster_text("".join(self._cell_chunks)))
            self._cell_chunks = None
        elif lowered == "tr" and self._is_in_row:
            self._is_in_row = False
            if len(self._row_cells) >= 3 and self._row_href:
                self.rows.append(
                    {
                        "name": self._row_cells[0],
                        "profession": self._row_cells[1],
                        "license_number": self._row_cells[2],
                        "location": self._row_cells[3] if len(self._row_cells) >= 4 else "",
                        "status": self._row_cells[4] if len(self._row_cells) >= 5 else "",
                        "href": self._row_href,
                    }
                )
        elif lowered == "tbody":
            self._is_in_tbody = False


def parse_ks_search_results(html_text: str) -> list[dict[str, str]]:
    """Parse licensee search result rows from KSBHA results.html."""
    parser = _KsResultsTableParser()
    parser.feed(html_text)
    return parser.rows


def _extract_column_section(html_text: str, heading: str) -> str:
    pattern = rf"<h4\b[^>]*>\s*{re.escape(heading)}\s*</h4>(.*?)(?=<div\b[^>]*class=[\"'][^\"']*column|<hr\b|</div>)"
    matched = re.search(pattern, html_text, re.IGNORECASE | re.DOTALL)
    return matched.group(1) if matched else ""


def _extract_labeled_fields(section_html: str) -> dict[str, str]:
    fields_by_label: dict[str, str] = {}
    for li_match in _LI_RE.finditer(section_html):
        li_html = li_match.group(1)
        for label_match in _STRONG_LABEL_RE.finditer(li_html):
            label = clean_roster_text(label_match.group(1)).casefold()
            fields_by_label[label] = _strip_tags(label_match.group(2))
    for p_match in _P_RE.finditer(section_html):
        p_html = p_match.group(2)
        for label_match in _STRONG_LABEL_RE.finditer(p_html):
            label = clean_roster_text(label_match.group(1)).casefold()
            if label == "address":
                fields_by_label["address_html"] = label_match.group(2)
            else:
                fields_by_label[label] = _strip_tags(label_match.group(2))
    return fields_by_label


def _parse_ks_name(html_text: str) -> dict[str, Any]:
    raw_name = ""
    for h3_match in _H3_RE.finditer(html_text):
        heading = _strip_tags(h3_match.group(1))
        if _PROFILE_FOR_RE.match(heading):
            raw_name = clean_roster_text(_PROFILE_FOR_RE.sub("", heading))
            break
    without_cred = clean_roster_text(_CREDENTIAL_TAIL_RE.sub("", raw_name)).rstrip(",").strip()
    cleaned_full, suffix = split_name_and_suffix(without_cred)
    tokens = [tok.strip(".,") for tok in re.split(r"[\s-]+", cleaned_full) if tok.strip(".,")]
    return {
        "display_name": raw_name,
        "full_name_tokens": tokens,
        "suffix": suffix,
    }


def _parse_ks_specialties(section_html: str) -> list[dict[str, str]]:
    specialties: list[dict[str, str]] = []
    seen_specialties: set[str] = set()
    for li_match in _LI_RE.finditer(section_html):
        text_val = _strip_tags(li_match.group(1))
        if _is_placeholder(text_val) or _DISCLAIMER_MARKER in text_val.casefold():
            continue
        folded = text_val.casefold()
        if folded not in seen_specialties:
            seen_specialties.add(folded)
            specialties.append({"text": text_val})
    return specialties


def _extract_infobox_blocks(html_text: str) -> list[str]:
    blocks: list[str] = []
    scan_pos = 0
    while True:
        open_match = _DIV_INFOBOX_OPEN_RE.search(html_text, scan_pos)
        if not open_match:
            break
        depth = 1
        end_pos = len(html_text)
        close_end = len(html_text)
        for tag_match in _DIV_TAG_RE.finditer(html_text, open_match.end()):
            depth += -1 if tag_match.group(1) else 1
            if depth == 0:
                end_pos = tag_match.start()
                close_end = tag_match.end()
                break
        blocks.append(html_text[open_match.end() : end_pos])
        scan_pos = close_end
    return blocks


def _parse_ks_infobox_sections(html_text: str) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    other_licenses: list[dict[str, str]] = []
    regulatory_actions: list[dict[str, str]] = []
    for box_html in _extract_infobox_blocks(html_text):
        h3_match = _H3_RE.search(box_html)
        if not h3_match:
            continue
        heading = _strip_tags(h3_match.group(1))
        heading_folded = heading.casefold()
        body_html = box_html[h3_match.end() :]
        body_text = _strip_tags(body_html)
        if _is_placeholder(body_text):
            continue
        if "other" in heading_folded and "ksbha" in heading_folded and "license" in heading_folded:
            entries = [_strip_tags(li.group(1)) for li in _LI_RE.finditer(body_html)] or [body_text]
            for raw_entry in entries:
                if not _is_placeholder(raw_entry):
                    other_licenses.append({"summary": raw_entry[:300]})
        elif (
            "ksbha actions" in heading_folded
            or "health care facility privilege actions" in heading_folded
            or "other public license actions" in heading_folded
        ):
            regulatory_actions.append({"section": heading, "summary": body_text[:500]})
    return other_licenses, regulatory_actions


def parse_ks_profile_html(html_text: str) -> dict[str, Any]:
    """Parse one Kansas KSBHA details.html document into structured sections."""
    license_fields_by_label = _extract_labeled_fields(_extract_column_section(html_text, "License Information"))
    raw_license = clean_roster_text(license_fields_by_label.get("license number")).upper()
    if not raw_license:
        if "<!-- ks_profile_not_found -->" in html_text:
            return {"found": False, "header": {}}
        raise ValueError("kansas_profile_unrecognized_document")
    personal_fields_by_label = _extract_labeled_fields(_extract_column_section(html_text, "Personal Information"))
    name_by_field = _parse_ks_name(html_text)
    address_lines = [
        line for line in _split_br_lines(personal_fields_by_label.get("address_html", "")) if not _is_placeholder(line)
    ]
    raw_phone = clean_roster_text(personal_fields_by_label.get("phone"))
    raw_school = clean_roster_text(personal_fields_by_label.get("school name"))
    raw_degree_date = clean_roster_text(personal_fields_by_label.get("degree date"))
    degree_date = parse_iso_or_mdy_date(raw_degree_date)
    grad_year_match = _YEAR_RE.search(degree_date or raw_degree_date)
    education_entries: list[dict[str, Any]] = []
    if not _is_placeholder(raw_school):
        education_entries.append(
            {
                "institution": raw_school,
                "degree_date": degree_date,
                "graduation_year": int(grad_year_match.group(1)) if grad_year_match else None,
            }
        )
    header_by_field = {
        **name_by_field,
        "license_number": raw_license,
        "profession": clean_roster_text(personal_fields_by_label.get("profession")),
        "license_type": clean_roster_text(license_fields_by_label.get("license type")),
        "status": clean_roster_text(license_fields_by_label.get("license status")),
        "cancellation_date": parse_iso_or_mdy_date(license_fields_by_label.get("license cancellation date")),
        "issue_date": parse_iso_or_mdy_date(license_fields_by_label.get("original license date")),
        "last_renewal_date": parse_iso_or_mdy_date(license_fields_by_label.get("last renewal date")),
        "status_date": parse_iso_or_mdy_date(license_fields_by_label.get("date this status")),
    }
    other_licenses, regulatory_actions = _parse_ks_infobox_sections(html_text)
    return {
        "found": True,
        "header": header_by_field,
        "address_lines": address_lines,
        "phone": None if _is_placeholder(raw_phone) else raw_phone,
        "education": education_entries,
        "specialties": _parse_ks_specialties(_extract_column_section(html_text, "Practice Specialty")),
        "other_ksbha_licenses": other_licenses,
        "regulatory_actions": regulatory_actions,
    }
