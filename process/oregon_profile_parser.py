# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Pure HTML parser for Oregon Medical Board (OMB) license verification pages."""

from __future__ import annotations

import html
import re
from html.parser import HTMLParser
from typing import Any

from process.socrata_license_roster import clean_roster_text, parse_iso_or_mdy_date, split_name_and_suffix

_TAG_RE = re.compile(r"<[^>]+>")
_SPAN_OPEN_ID_RE = re.compile(r'<span\b[^>]*\bid=["\']([^"\']+)["\'][^>]*>', re.IGNORECASE)
_SPAN_TAG_RE = re.compile(r"<(/?)span\b[^>]*>", re.IGNORECASE)
_OR_LICENSE_PREFIX_RE = re.compile(r"^(?:OR[\s.\-]*)?(MD|DO)[\s.\-]*0*([1-9][0-9]{0,7})$", re.IGNORECASE)
_CREDENTIAL_TAIL_RE = re.compile(r"(?:,\s*|\s+)(?:M\.?D\.?|D\.?O\.?)\s*$", re.IGNORECASE)
_GENERATIONAL_TOKENS = frozenset({"jr", "sr", "ii", "iii", "iv", "v"})
_MONTH_YEAR_RE = re.compile(r"^([0-9]{1,2})/((?:19|20)[0-9]{2})$")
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
        "declined",
        "decline to state",
    }
)
_NO_BOARD_ACTIONS_MARKER = "no current or prior board actions"
_LANGUAGE_SPLIT_RE = re.compile(r"[,;/]+")
_ENTITY_LINK_RE = re.compile(
    r'href=["\']([^"\']*VerificationDetails\.aspx\?EntityID=[0-9]+[^"\']*)["\']', re.IGNORECASE
)


def _strip_tags(fragment: str) -> str:
    return clean_roster_text(html.unescape(_TAG_RE.sub(" ", fragment)))


def _is_placeholder(raw_text: str) -> bool:
    cleaned = clean_roster_text(raw_text).casefold().strip(" .:-")
    return not cleaned or cleaned in _PLACEHOLDER_VALUES


def _normalize_or_license_token(raw_value: Any) -> str | None:
    if not isinstance(raw_value, str):
        return None
    cleaned = clean_roster_text(raw_value).replace("-", "").replace(" ", "").replace(".", "").upper()
    matched = _OR_LICENSE_PREFIX_RE.fullmatch(cleaned)
    if not matched:
        return None
    return f"{matched.group(1)}{matched.group(2)}"


def _parse_training_date(raw_value: str) -> tuple[str | None, int | None]:
    cleaned = clean_roster_text(raw_value)
    if not cleaned:
        return None, None
    iso_date = parse_iso_or_mdy_date(cleaned)
    if iso_date:
        return iso_date, int(iso_date[:4])
    month_match = _MONTH_YEAR_RE.fullmatch(cleaned)
    if month_match:
        month_num = int(month_match.group(1))
        year_num = int(month_match.group(2))
        if 1 <= month_num <= 12:
            return f"{year_num:04d}-{month_num:02d}", year_num
    year_match = _YEAR_RE.search(cleaned)
    if year_match:
        year_num = int(year_match.group(1))
        return f"{year_num:04d}", year_num
    return None, None


class _OrFormParser(HTMLParser):
    """Collect ASP.NET hidden fields inside the Verification.aspx license form."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._is_in_form = False
        self.has_license_input = False
        self.hidden_by_name: dict[str, str] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture hidden fields and license input inside Verification.aspx form."""
        lowered = tag.lower()
        attrs_by_name = {key.lower(): (val or "") for key, val in attrs}
        if lowered == "form":
            action = attrs_by_name.get("action", "").casefold()
            if not action or "verification.aspx" in action:
                self._is_in_form = True
            return
        if lowered != "input" or not self._is_in_form:
            return
        input_name = attrs_by_name.get("name", "")
        input_type = attrs_by_name.get("type", "").casefold()
        if input_name == "tbLicense":
            self.has_license_input = True
        if input_type == "hidden" and input_name:
            self.hidden_by_name[input_name] = attrs_by_name.get("value", "")

    def handle_endtag(self, tag: str) -> None:
        """Exit form scope when the closing form tag is reached."""
        if tag.lower() == "form" and self._is_in_form:
            self._is_in_form = False


def extract_or_form_fields(html_text: str) -> dict[str, str]:
    """Extract hidden ASP.NET fields from Verification.aspx or reject unrecognized HTML."""
    parser = _OrFormParser()
    parser.feed(html_text)
    if not parser.has_license_input or "__VIEWSTATE" not in parser.hidden_by_name:
        raise ValueError("oregon_profile_unrecognized_document")
    return parser.hidden_by_name


def is_or_not_found_html(html_text: str) -> bool:
    """Return true only when Verification.aspx explicitly reports no license match."""
    lowered = html_text.casefold()
    return "diverrlicsearch" in lowered and "no match found" in lowered


def _hrefs_from_attrs(attrs: list[tuple[str, str | None]]) -> list[str]:
    return [attr_val for attr_name, attr_val in attrs if attr_name.lower() == "href" and attr_val]


class _LeafTableRowParser(HTMLParser):
    """Extract innermost leaf table rows, handling ASP.NET DataList nested <tr><td> markup."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._row_stack: list[dict[str, Any]] = []
        self._cell_chunks: list[str] | None = None
        self._cell_hrefs: list[str] = []
        self.rows: list[tuple[list[str], list[str]]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track nested table rows, active cells, and anchor hrefs."""
        lowered = tag.lower()
        if lowered == "tr":
            if self._row_stack:
                self._row_stack[-1]["has_child_tr"] = True
            self._row_stack.append({"cells": [], "hrefs": [], "has_child_tr": False})
        elif lowered == "td" and self._row_stack:
            self._cell_chunks = []
            self._cell_hrefs = []
        elif lowered == "a" and self._cell_chunks is not None:
            self._cell_hrefs.extend(_hrefs_from_attrs(attrs))

    def handle_data(self, data: str) -> None:
        """Accumulate text fragments inside active table cells."""
        if self._cell_chunks is not None:
            self._cell_chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        """Finalize cells and emit completed leaf rows without child rows."""
        lowered = tag.lower()
        if lowered == "td" and self._cell_chunks is not None and self._row_stack:
            cell_text = clean_roster_text("".join(self._cell_chunks))
            self._row_stack[-1]["cells"].append(cell_text)
            self._row_stack[-1]["hrefs"].extend(self._cell_hrefs)
            self._cell_chunks = None
            self._cell_hrefs = []
        elif lowered == "tr" and self._row_stack:
            completed = self._row_stack.pop()
            if not completed["has_child_tr"] and any(completed["cells"]):
                self.rows.append((completed["cells"], completed["hrefs"]))


def _extract_table_by_id(html_text: str, table_id: str) -> str:
    open_match = re.search(rf'<table\b[^>]*\bid=["\']{re.escape(table_id)}["\'][^>]*>', html_text, re.IGNORECASE)
    if not open_match:
        return ""
    depth = 1
    end_pos = len(html_text)
    for tag_match in re.finditer(r"<(/?)table\b[^>]*>", html_text[open_match.end() :], re.IGNORECASE):
        depth += -1 if tag_match.group(1) else 1
        if depth == 0:
            end_pos = open_match.end() + tag_match.start()
            break
    return html_text[open_match.end() : end_pos]


def _extract_leaf_rows(table_html: str) -> list[tuple[list[str], list[str]]]:
    if not table_html:
        return []
    parser = _LeafTableRowParser()
    parser.feed(table_html)
    return parser.rows


def extract_or_search_detail_links(html_text: str, license_number: str) -> list[str]:
    """Return matching VerificationDetails.aspx hrefs from a multi-match OMB search page."""
    normalized_target = _normalize_or_license_token(license_number)
    matched_hrefs: list[str] = []
    for cells, hrefs in _extract_leaf_rows(html_text):
        detail_hrefs = [href for href in hrefs if "verificationdetails.aspx" in href.casefold()]
        if not detail_hrefs:
            continue
        row_matches = any(_normalize_or_license_token(cell) == normalized_target for cell in cells)
        if row_matches:
            matched_hrefs.extend(detail_hrefs)
    if matched_hrefs:
        return list(dict.fromkeys(matched_hrefs))
    all_links = list(dict.fromkeys(_ENTITY_LINK_RE.findall(html_text)))
    return all_links if len(all_links) == 1 else []


def _extract_spans_by_id(html_text: str) -> dict[str, str]:
    spans_by_id: dict[str, str] = {}
    for open_match in _SPAN_OPEN_ID_RE.finditer(html_text):
        span_id = open_match.group(1)
        depth = 1
        end_pos = len(html_text)
        for tag_match in _SPAN_TAG_RE.finditer(html_text, open_match.end()):
            depth += -1 if tag_match.group(1) else 1
            if depth == 0:
                end_pos = tag_match.start()
                break
        spans_by_id[span_id] = _strip_tags(html_text[open_match.end() : end_pos])
    return spans_by_id


def _parse_licensee_name(raw_name: str) -> dict[str, Any]:
    cleaned_raw = clean_roster_text(raw_name)
    without_cred = clean_roster_text(_CREDENTIAL_TAIL_RE.sub("", cleaned_raw)).rstrip(",").strip()
    if "," in without_cred:
        parts = [clean_roster_text(part) for part in without_cred.split(",") if clean_roster_text(part)]
        last_part = parts[0] if parts else ""
        suffix = ""
        if len(parts) >= 3 and parts[1].strip(".").casefold() in _GENERATIONAL_TOKENS:
            suffix = parts[1].strip(".").upper()
            first_part = " ".join(parts[2:])
        else:
            first_part = " ".join(parts[1:])
        last_name, suffix = split_name_and_suffix(last_part, existing_suffix=suffix)
        first_middle, suffix = split_name_and_suffix(first_part, existing_suffix=suffix, is_first_name=True)
        first_tokens = [tok for tok in first_middle.split() if tok]
        first_name = first_tokens[0] if first_tokens else ""
        middle_name = " ".join(first_tokens[1:]) if len(first_tokens) > 1 else ""
        full_tokens = [tok.strip(".,") for tok in re.split(r"[\s-]+", f"{first_middle} {last_name}") if tok.strip(".,")]
        return {
            "display_name": cleaned_raw,
            "first_name": first_name,
            "middle": middle_name,
            "last_name": last_name,
            "full_name_tokens": full_tokens,
            "suffix": suffix,
        }
    cleaned_full, suffix = split_name_and_suffix(without_cred)
    tokens = [tok.strip(".,") for tok in re.split(r"[\s-]+", cleaned_full) if tok.strip(".,")]
    return {
        "display_name": cleaned_raw,
        "first_name": tokens[0] if tokens else "",
        "middle": " ".join(tokens[1:-1]) if len(tokens) > 2 else "",
        "last_name": tokens[-1] if len(tokens) >= 2 else "",
        "full_name_tokens": tokens,
        "suffix": suffix,
    }


def _collect_indexed_span_groups(spans_by_id: dict[str, str], table_token: str) -> list[dict[str, str]]:
    grouped_by_ctl: dict[str, dict[str, str]] = {}
    prefix = f"ctl00_ContentPlaceHolder1_{table_token}_"
    for span_id, span_text in spans_by_id.items():
        if not span_id.startswith(prefix):
            continue
        remainder = span_id[len(prefix) :]
        ctl_key, sep, field_name = remainder.partition("_")
        if not sep or not ctl_key:
            continue
        grouped_by_ctl.setdefault(ctl_key, {})[field_name] = span_text
    return [grouped_by_ctl[key] for key in sorted(grouped_by_ctl)]


def _parse_licenses(spans_by_id: dict[str, str]) -> list[dict[str, Any]]:
    licenses: list[dict[str, Any]] = []
    for fields_by_name in _collect_indexed_span_groups(spans_by_id, "dtgLicense"):
        lic_number = clean_roster_text(fields_by_name.get("lblLicNumber")).upper()
        if not lic_number:
            continue
        licenses.append(
            {
                "license_number": lic_number,
                "license_type": clean_roster_text(fields_by_name.get("lblLicType")),
                "status": clean_roster_text(fields_by_name.get("lblLicStatus")),
                "issue_date": parse_iso_or_mdy_date(fields_by_name.get("lblLicIssued")),
                "status_effective_date": parse_iso_or_mdy_date(fields_by_name.get("lblLicEff")),
                "expiration_date": parse_iso_or_mdy_date(fields_by_name.get("lblLicExp")),
                "licensure_basis": clean_roster_text(fields_by_name.get("lblLicBasis")) or None,
            }
        )
    return licenses


def _parse_languages(html_text: str, spans_by_id: dict[str, str]) -> list[str]:
    lang_match = re.search(
        r"Languages\s*<a\b[^>]*href=[\"']#modLanguage[\"'][^>]*>.*?</a>.*?</label>(.*?)</div>",
        html_text,
        re.IGNORECASE | re.DOTALL,
    )
    raw_chunks: list[str] = []
    if lang_match:
        raw_chunks.append(_strip_tags(lang_match.group(1)))
    else:
        for span_key in ("ctl00_ContentPlaceHolder1_Language1", "ctl00_ContentPlaceHolder1_Language2"):
            if spans_by_id.get(span_key):
                raw_chunks.append(spans_by_id[span_key])
    languages: list[str] = []
    seen_languages: set[str] = set()
    for chunk in raw_chunks:
        for token in _LANGUAGE_SPLIT_RE.split(chunk):
            cleaned = clean_roster_text(token).strip(" .:")
            if _is_placeholder(cleaned):
                continue
            folded = cleaned.casefold()
            if folded not in seen_languages:
                seen_languages.add(folded)
                languages.append(cleaned)
    return languages


def _parse_locations(html_text: str) -> list[dict[str, str]]:
    table_html = _extract_table_by_id(html_text, "ctl00_ContentPlaceHolder1_VerificationAddress")
    locations: list[dict[str, str]] = []
    for cells, _hrefs in _extract_leaf_rows(table_html):
        if len(cells) < 2:
            continue
        street = clean_roster_text(cells[0])
        city_state_zip = clean_roster_text(cells[1])
        county = clean_roster_text(cells[2]) if len(cells) >= 3 else ""
        phone = clean_roster_text(cells[3]) if len(cells) >= 4 else ""
        if not street and not city_state_zip:
            continue
        locations.append(
            {
                "street": street,
                "city_state_zip": city_state_zip,
                "county": county,
                "phone": phone,
            }
        )
    return locations


def _parse_education(spans_by_id: dict[str, str]) -> list[dict[str, Any]]:
    education_list: list[dict[str, Any]] = []
    for fields_by_name in _collect_indexed_span_groups(spans_by_id, "dtgEducation"):
        institution = clean_roster_text(fields_by_name.get("lblEdSchool"))
        if _is_placeholder(institution):
            continue
        raw_date = clean_roster_text(fields_by_name.get("lblEdGrad"))
        degree_date, grad_year = _parse_training_date(raw_date)
        location = clean_roster_text(fields_by_name.get("lblEdLoc"))
        degree = clean_roster_text(fields_by_name.get("lblDegEarned"))
        education_list.append(
            {
                "institution": institution,
                "location": None if _is_placeholder(location) else location,
                "degree_date": degree_date,
                "graduation_year": grad_year,
                "degree": None if _is_placeholder(degree) else degree,
            }
        )
    return education_list


def _parse_training(spans_by_id: dict[str, str]) -> list[dict[str, Any]]:
    training_list: list[dict[str, Any]] = []
    for fields_by_name in _collect_indexed_span_groups(spans_by_id, "dtgPostGrad"):
        institution = clean_roster_text(fields_by_name.get("lblGradname"))
        if _is_placeholder(institution):
            continue
        raw_type = clean_roster_text(fields_by_name.get("lblGradType"))
        location = clean_roster_text(fields_by_name.get("lblGradLoc"))
        specialty = clean_roster_text(fields_by_name.get("lblGradSpec"))
        start_date, _ = _parse_training_date(fields_by_name.get("lblGradFrom", ""))
        completion_date, completion_year = _parse_training_date(fields_by_name.get("lblGradTo", ""))
        training_list.append(
            {
                "program_type": "training" if _is_placeholder(raw_type) else raw_type.casefold(),
                "institution": institution,
                "location": None if _is_placeholder(location) else location,
                "start_date": start_date,
                "completion_date": completion_date,
                "completion_year": completion_year,
                "specialty": None if _is_placeholder(specialty) else specialty,
            }
        )
    return training_list


def _slice_board_actions_panel(html_text: str) -> str:
    """Slice strictly the licensee Board Actions panel before malpractice and help modals."""
    lowered = html_text.casefold()
    start_idx = lowered.find("ctl00_contentplaceholder1_divboardorders")
    if start_idx < 0:
        header_match = re.search(r"<h3[^>]*>\s*Board Actions\b", html_text, re.IGNORECASE)
        if not header_match:
            return ""
        start_idx = header_match.start()
    end_candidates = [
        pos
        for marker in (
            "ctl00_contentplaceholder1_pnlmalpractice",
            'id="modboardorders"',
            "id='modboardorders'",
            'class="modal fade"',
            "class='modal fade'",
        )
        if (pos := lowered.find(marker, start_idx)) > start_idx
    ]
    end_idx = min(end_candidates) if end_candidates else len(html_text)
    return html_text[start_idx:end_idx]


def _parse_board_actions(html_text: str, spans_by_id: dict[str, str]) -> list[dict[str, str]]:
    panel_html = _slice_board_actions_panel(html_text)
    if not panel_html:
        return []
    actions: list[dict[str, str]] = []
    order_stand = clean_roster_text(spans_by_id.get("ctl00_ContentPlaceHolder1_lblOrderStand"))
    has_no_action_statement = _NO_BOARD_ACTIONS_MARKER in order_stand.casefold()
    for cells, _hrefs in _extract_leaf_rows(panel_html):
        non_empty_cells = [cell for cell in cells if cell and not _is_placeholder(cell)]
        if not non_empty_cells:
            continue
        summary = " — ".join(non_empty_cells)[:500]
        if _NO_BOARD_ACTIONS_MARKER in summary.casefold():
            continue
        actions.append({"section": "Board Actions", "summary": summary})
    if not actions and order_stand and not has_no_action_statement and not _is_placeholder(order_stand):
        actions.append({"section": "Board Actions", "summary": order_stand[:500]})
    return actions


def parse_or_profile_html(html_text: str, *, target_license: str | None = None) -> dict[str, Any]:
    """Parse one Oregon OMB VerificationDetails.aspx HTML document into structured sections."""
    spans_by_id = _extract_spans_by_id(html_text)
    licenses = _parse_licenses(spans_by_id)
    if not licenses:
        if "<!-- or_profile_not_found -->" in html_text:
            return {"found": False, "header": {}, "licenses": []}
        raise ValueError("oregon_profile_unrecognized_document")
    normalized_target = _normalize_or_license_token(target_license) if target_license else None
    primary_license = next(
        (lic for lic in licenses if _normalize_or_license_token(lic["license_number"]) == normalized_target),
        licenses[0],
    )
    name_by_field = _parse_licensee_name(spans_by_id.get("ctl00_ContentPlaceHolder1_lblLicensee", ""))
    raw_gender = clean_roster_text(spans_by_id.get("ctl00_ContentPlaceHolder1_lblGender"))
    raw_specialty = clean_roster_text(spans_by_id.get("ctl00_ContentPlaceHolder1_lblLicSpecial"))
    header_by_field = {
        **name_by_field,
        **primary_license,
        "gender": None if _is_placeholder(raw_gender) else raw_gender,
    }
    return {
        "found": True,
        "header": header_by_field,
        "licenses": licenses,
        "specialties": [] if _is_placeholder(raw_specialty) else [{"text": raw_specialty}],
        "languages": _parse_languages(html_text, spans_by_id),
        "locations": _parse_locations(html_text),
        "education": _parse_education(spans_by_id),
        "training": _parse_training(spans_by_id),
        "regulatory_actions": _parse_board_actions(html_text, spans_by_id),
    }
