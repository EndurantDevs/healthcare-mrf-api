# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse Illinois IDFPR Practice Info (Tab 1), Specialty Certification (Tab 4), and roster license facts."""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any

from process.illinois_profile_roster import PHYSICIAN_DESCRIPTION, _issue_date
from process.illinois_profile_rows import (
    IDENTITY_FIELDS,
    MAX_FIELDS,
    MAX_HTML_BYTES,
    PREFIX,
    SCHEMA_VERSION,
    SOURCE_KEY,
)
from process.massachusetts_profile_extra_rows import (
    _HOSPITAL_PLACEHOLDERS,
    _normalize_language_token,
    _split_reported_tokens,
)
from process.massachusetts_profile_rows import _hash

AGENCY = "Illinois Department of Financial and Professional Regulation"
_SPAN_RE = re.compile(PREFIX + r"(repProfileHeader|repSection[1-4](?:Header)?)_(ctl[0-9]+_ctl[0-9]+)_([A-Za-z0-9_]+)")


@dataclass(frozen=True)
class _FactSpec:
    category: str
    fact_type: str
    display: str
    value_by_field: dict[str, Any]
    source_path: str
    raw_fields_by_name: dict[str, Any]
    assertion_type: str = "self_reported"
    verification_status: str = "not_independently_verified"


def _clean_text(raw: str) -> str:
    return " ".join(raw.split())


class _ProfileTabParser(HTMLParser):
    """Collect visible header and repeater spans from one IDFPR ProfileDetails tab."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.span_depth = 0
        self.capture: dict[str, Any] | None = None
        self.fields: list[dict[str, Any]] = []
        self.selected_tab_arg: str | None = None
        self.seen_ids: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Track selected profile tabs and begin capturing recognized repeater spans."""
        attrs_by_name = dict(attrs)
        if tag == "a":
            href = attrs_by_name.get("href") or ""
            css_classes = (attrs_by_name.get("class") or "").split()
            matched = re.search(r"ProfileMenu','([0-9]+)'", href)
            if matched and "profile_tabs_selected" in css_classes:
                self.selected_tab_arg = matched.group(1)
        if tag == "span":
            self.span_depth += 1
            identifier = attrs_by_name.get("id") or ""
            matched_span = _SPAN_RE.fullmatch(identifier)
            if matched_span and identifier not in self.seen_ids and len(self.seen_ids) < MAX_FIELDS:
                group, index, field = matched_span.groups()
                self.seen_ids.add(identifier)
                self.capture = {
                    "id": identifier,
                    "group": group,
                    "index": index,
                    "field": field,
                    "depth": self.span_depth,
                    "parts": [],
                }
        elif tag == "br" and self.capture is not None:
            self.capture["parts"].append("\n")

    def handle_endtag(self, tag: str) -> None:
        """Close the active repeater span capture when its matching end tag arrives."""
        if tag == "span" and self.span_depth > 0:
            if self.capture is not None and self.capture["depth"] == self.span_depth:
                self.fields.append({**self.capture, "raw": "".join(self.capture["parts"])})
                self.capture = None
            self.span_depth -= 1

    def handle_data(self, data: str) -> None:
        """Accumulate text content for the active repeater span."""
        if self.capture is not None:
            self.capture["parts"].append(data)


def _parse_tab_fields(html: str, expected_tab: str) -> tuple[dict[str, str], list[dict[str, Any]]]:
    if not isinstance(html, str) or len(html.encode("utf-8")) > MAX_HTML_BYTES:
        raise ValueError("illinois_profile_html_input_limit")
    parser = _ProfileTabParser()
    parser.feed(html)
    parser.close()
    if parser.selected_tab_arg != expected_tab:
        raise ValueError(f"illinois_profile_tab_{expected_tab}_not_selected")
    identity_by_field: dict[str, str] = {}
    for raw_name, target_name in IDENTITY_FIELDS.items():
        matched_values = [
            entry["raw"]
            for entry in parser.fields
            if entry["group"] == "repProfileHeader" and entry["field"] == raw_name
        ]
        if len(matched_values) != 1 or not _clean_text(matched_values[0]):
            raise ValueError("illinois_profile_missing_identity")
        identity_by_field[target_name] = matched_values[0]
    return identity_by_field, parser.fields


def _grouped_entries(fields: list[dict[str, Any]], group: str) -> list[dict[str, Any]]:
    entries_by_index: dict[str, dict[str, Any]] = {}
    for entry in fields:
        if entry["group"] != group:
            continue
        bucket = entries_by_index.setdefault(
            entry["index"],
            {"source_path": f"{group}_{entry['index']}", "fields": {}, "field_ids": {}},
        )
        bucket["fields"][entry["field"]] = entry["raw"]
        bucket["field_ids"][entry["field"]] = entry["id"]
    return list(entries_by_index.values())


def _build_tab_fact(
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
    spec: _FactSpec,
) -> dict[str, Any]:
    logical_key = _hash(
        [source_record["source_record_key"], spec.category, spec.fact_type, spec.source_path, spec.value_by_field]
    )
    return {
        "fact_id": _hash([source_record["record_id"], logical_key]),
        "run_id": source_record["run_id"],
        "npi": source_record["matched_npi"],
        "source_record_id": source_record["record_id"],
        "logical_fact_key": logical_key,
        "category": spec.category,
        "fact_type": spec.fact_type,
        "display": spec.display,
        "value_json": spec.value_by_field,
        "availability": "available",
        "assertion_type": spec.assertion_type,
        "verification_status": spec.verification_status,
        "effective_start": None,
        "effective_end": None,
        "sensitive": False,
        "public_default": True,
        "published_at": None,
        "source_json": {
            **copy.deepcopy(dict(evidence)),
            "source_key": SOURCE_KEY,
            "schema_version": SCHEMA_VERSION,
            "agency": AGENCY,
            "jurisdiction": "IL",
            "source_record_id": source_record["record_id"],
            "source_path": spec.source_path,
            "raw_fields": copy.deepcopy(spec.raw_fields_by_name),
            "quality_flags": [],
        },
    }


def extract_practice_tab(html: str) -> dict[str, Any]:
    """Extract languages spoken and hospital affiliations from IDFPR Tab 1 (Practice Info)."""
    identity_by_field, fields = _parse_tab_fields(html, "1")
    languages: list[dict[str, Any]] = []
    seen_languages: set[str] = set()
    for section_group in ("repSection1", "repSection2"):
        for entry in _grouped_entries(fields, section_group):
            raw_langs = entry["fields"].get("LanguagesSpoken")
            if not raw_langs:
                continue
            for token in _split_reported_tokens(
                raw_langs.replace(";", ","), error_code="illinois_profile_languages_invalid"
            ):
                normalized = _normalize_language_token(token)
                if not normalized or normalized.casefold() in seen_languages:
                    continue
                seen_languages.add(normalized.casefold())
                languages.append(
                    {
                        "language": normalized,
                        "source_path": entry["source_path"],
                        "raw_fields": {"LanguagesSpoken": raw_langs},
                    }
                )

    privileges: list[dict[str, Any]] = []
    seen_hospitals: set[str] = set()
    for entry in _grouped_entries(fields, "repSection3"):
        hospital = _clean_text(entry["fields"].get("Hospital") or "")
        if len(hospital) < 2 or hospital.casefold() in _HOSPITAL_PLACEHOLDERS or hospital.casefold() in seen_hospitals:
            continue
        seen_hospitals.add(hospital.casefold())
        location = _clean_text(entry["fields"].get("HospitalLocation") or "")
        privileges.append(
            {
                "institution": hospital,
                "location": location or None,
                "source_path": entry["source_path"],
                "raw_fields": {
                    field_key: field_text
                    for field_key, field_text in entry["fields"].items()
                    if field_key in {"Hospital", "HospitalLocation"}
                },
            }
        )
    return {"identity": identity_by_field, "languages": languages, "privileges": privileges}


def parse_practice_tab(
    html: str,
    *,
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Convert Tab 1 HTML into normalized language and staff-privilege facts."""
    parsed = extract_practice_tab(html)
    facts: list[dict[str, Any]] = []
    for idx, lang_item in enumerate(parsed["languages"]):
        facts.append(
            _build_tab_fact(
                source_record,
                evidence,
                _FactSpec(
                    category="languages",
                    fact_type="language",
                    display=lang_item["language"],
                    value_by_field={"language": lang_item["language"]},
                    source_path=f"tab1:{lang_item['source_path']}:lang[{idx}]",
                    raw_fields_by_name=lang_item["raw_fields"],
                ),
            )
        )
    for idx, priv_item in enumerate(parsed["privileges"]):
        value_by_field: dict[str, Any] = {"institution": priv_item["institution"]}
        if priv_item["location"]:
            value_by_field["location"] = priv_item["location"]
        display = (
            f"{priv_item['institution']} — {priv_item['location']}"
            if priv_item["location"]
            else priv_item["institution"]
        )
        facts.append(
            _build_tab_fact(
                source_record,
                evidence,
                _FactSpec(
                    category="privileges",
                    fact_type="staff_privilege",
                    display=display,
                    value_by_field=value_by_field,
                    source_path=f"tab1:{priv_item['source_path']}:priv[{idx}]",
                    raw_fields_by_name=priv_item["raw_fields"],
                ),
            )
        )
    return parsed, facts


def extract_certification_tab(html: str) -> dict[str, Any]:
    """Extract board certifications from IDFPR Tab 4 (Specialty Certification)."""
    identity_by_field, fields = _parse_tab_fields(html, "4")
    certifications: list[dict[str, Any]] = []
    for entry in _grouped_entries(fields, "repSection1"):
        board_name = _clean_text(entry["fields"].get("BoardName") or "")
        specialty = _clean_text(entry["fields"].get("Specialty") or "")
        cert_year_raw = _clean_text(entry["fields"].get("CertificationYear") or "")
        if not board_name and not specialty:
            continue
        cert_year = int(cert_year_raw) if re.fullmatch(r"(?:19|20)[0-9]{2}", cert_year_raw) else None
        certifications.append(
            {
                "certifying_board": board_name or None,
                "specialty": specialty or None,
                "certification_year": cert_year,
                "source_path": entry["source_path"],
                "raw_fields": {
                    field_key: field_text
                    for field_key, field_text in entry["fields"].items()
                    if field_key in {"BoardName", "Specialty", "CertificationYear"}
                },
            }
        )
    return {"identity": identity_by_field, "certifications": certifications}


def parse_certification_tab(
    html: str,
    *,
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Convert Tab 4 HTML into normalized board_certification facts."""
    parsed = extract_certification_tab(html)
    facts: list[dict[str, Any]] = []
    for idx, cert in enumerate(parsed["certifications"]):
        value_by_field: dict[str, Any] = {}
        display_parts: list[str] = []
        if cert["certifying_board"]:
            value_by_field["certifying_board"] = cert["certifying_board"]
            display_parts.append(cert["certifying_board"])
        if cert["specialty"]:
            value_by_field["specialties"] = [cert["specialty"]]
            display_parts.append(cert["specialty"])
        if cert["certification_year"] is not None:
            value_by_field["initial_certification_year"] = cert["certification_year"]
            display_parts.append(str(cert["certification_year"]))
        facts.append(
            _build_tab_fact(
                source_record,
                evidence,
                _FactSpec(
                    category="certifications",
                    fact_type="board_certification",
                    display=" — ".join(display_parts),
                    value_by_field=value_by_field,
                    source_path=f"tab4:{cert['source_path']}:cert[{idx}]",
                    raw_fields_by_name=cert["raw_fields"],
                ),
            )
        )
    return parsed, facts


def build_roster_license_fact(
    raw_roster_row: Mapping[str, Any],
    *,
    source_record: Mapping[str, Any],
    evidence: Mapping[str, Any],
) -> dict[str, Any]:
    """Build a normalized state_licensure_record fact from one eligible Illinois Socrata row."""
    license_number = _clean_text(str(raw_roster_row.get("license_number") or ""))
    license_status = _clean_text(str(raw_roster_row.get("license_status") or ""))
    value_by_field: dict[str, Any] = {
        "jurisdiction": "IL",
        "profession": PHYSICIAN_DESCRIPTION,
        "license_number": license_number,
    }
    if license_status:
        value_by_field["license_status"] = license_status
    for raw_key, target_key in (
        ("original_issue_date", "original_issue_date"),
        ("effective_date", "effective_date"),
        ("expiration_date", "expiration_date"),
    ):
        iso_date = _issue_date(raw_roster_row.get(raw_key))
        if iso_date:
            value_by_field[target_key] = iso_date
    display_parts = [part for part in ("IL", license_number, license_status) if part]
    raw_fields_by_name = {
        key: raw_roster_row.get(key)
        for key in (
            "description",
            "license_number",
            "license_status",
            "original_issue_date",
            "effective_date",
            "expiration_date",
        )
        if key in raw_roster_row
    }
    return _build_tab_fact(
        source_record,
        evidence,
        _FactSpec(
            category="licenses",
            fact_type="state_licensure_record",
            display=" — ".join(display_parts),
            value_by_field=value_by_field,
            source_path="roster:license",
            raw_fields_by_name=raw_fields_by_name,
            assertion_type="regulator_record",
            verification_status="regulator_published",
        ),
    )
