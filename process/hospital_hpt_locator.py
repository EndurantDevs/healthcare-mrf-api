# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Parse hospital MRF locators and bind their records without fuzzy matching."""

from __future__ import annotations

import html
import json
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from html.parser import HTMLParser
from itertools import accumulate
from urllib.parse import parse_qsl, urlsplit, urlunsplit

from process.ptg_parts.domain import PTG2_STRIPPED_QUERY_PARAMS

MAX_HOSPITAL_HPT_LOCATOR_BYTES = 1_000_000
HCA_STRUCTURED_LOCATOR_URL = (
    "https://www.medicalcityhealthcare.com/patient-resources/"
    "patient-financial-resources/"
    "pricing-transparency-cms-required-file-of-standard-charges"
)
_HOSPITAL_MRF_CREDENTIAL_QUERY_KEYS = frozenset(PTG2_STRIPPED_QUERY_PARAMS) | {"si", "sr"}
_MRF_URL_WITH_CONTACT_NAME = re.compile(
    r"(?P<url>https?://\S+)\s+contact-name:\s*(?P<name>\S(?:.*\S)?)",
    re.IGNORECASE,
)
_LOCATOR_RECORD_FIELDS = frozenset(
    {
        "contact-email",
        "contact-name",
        "location name",
        "location-name",
        "mrf-url",
        "source-page-url",
    }
)
_LOCATOR_FIELD_ALIASES = {
    "location name": "location-name",
    "mrf_url": "mrf-url",
    "source-page_url": "source-page-url",
}
_LOCATOR_FIELD_PREFIXES = _LOCATOR_RECORD_FIELDS | _LOCATOR_FIELD_ALIASES.keys()


class HospitalHptLocatorError(ValueError):
    """Raised when a hospital MRF locator is unsafe or incomplete."""


@dataclass(frozen=True)
class HospitalHptLocatorRecord:
    """Identify one hospital location and its MRF URL."""

    location_name: str
    mrf_url: str


@dataclass(frozen=True)
class HospitalMrfBinding:
    """Bind one project hospital to one locator record."""

    hospital_id: str
    record_index: int | None
    mrf_url: str


@dataclass(frozen=True)
class HospitalHptLocatorMatch:
    """Report exact bindings and every unresolved hospital or record."""

    bindings: tuple[HospitalMrfBinding, ...]
    content_targets: tuple[str, ...]
    unmatched_hospital_ids: tuple[str, ...]
    unmatched_record_indexes: tuple[int, ...]
    ambiguous_hospital_ids: tuple[str, ...]
    ambiguous_record_indexes: tuple[int, ...]


def _locator_error(reason: str) -> HospitalHptLocatorError:
    return HospitalHptLocatorError(f"hospital_hpt_locator_invalid:{reason}")


def _utf8_locator(payload: bytes) -> str:
    if type(payload) is not bytes:
        raise _locator_error("payload_type")
    if len(payload) > MAX_HOSPITAL_HPT_LOCATOR_BYTES:
        raise _locator_error("payload_too_large")
    try:
        return payload.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise _locator_error("utf8") from exc


def _decoded_locator(payload: bytes) -> str:
    text = _utf8_locator(payload)
    if "\n" not in text:
        text = text.replace("\r", "\n")
    else:
        text = re.sub(r"\r+\n", "\n", text)
    text = text.replace("\t", " ")
    if "\r" in text or "\ufeff" in text:
        raise _locator_error("control_character")
    if any(character != "\n" and unicodedata.category(character) in {"Cc", "Zl", "Zp"} for character in text):
        raise _locator_error("control_character")
    return text


class _LocatorHtmlBody(HTMLParser):
    """Unwrap literal locator text, not HTML links or arbitrary page content."""

    def __init__(self, text: str) -> None:
        super().__init__(convert_charrefs=False)
        self.text = text
        self.offsets = tuple(accumulate(map(len, text.splitlines(keepends=True)), initial=0))
        self.stack: list[str] = []
        self.seen: set[str] = set()
        self.parts: list[str] = []
        self.cursor = 0
        self.tail = ""

    def _offset(self) -> int:
        line, column = self.getpos()
        return self.offsets[line - 1] + column

    def _body_text(self) -> None:
        # Slice the original text: HTMLParser entity callbacks split bare query
        # parameters such as &type=CSV. Never reconstruct or unescape those bytes.
        part = self.text[self.cursor : self._offset()]
        self.parts.append(part)
        self.tail = (self.tail + part).rsplit("\n", 1)[-1]

    def handle_starttag(self, tag: str, attrs) -> None:
        """Accept one envelope and only nonbinding markup inside its body."""
        if tag in {"html", "head", "body"}:
            expected = [] if tag == "html" else ["html"]
            if self.stack != expected or tag in self.seen or "body" in self.seen:
                raise _locator_error("html_wrapper")
            self.seen.add(tag)
            self.stack.append(tag)
        elif self.stack == ["html", "head"]:
            if tag in {"link", "meta"}:
                return
            if tag not in {"script", "style"}:
                raise _locator_error("html_wrapper")
            self.stack.append(tag)
        elif self.stack == ["html", "body"]:
            self._body_text()
            is_contact_anchor = tag == "a" and re.fullmatch(r"\s*contact-email\s*:\s*", self.tail, re.IGNORECASE)
            if not (is_contact_anchor or tag in {"script", "style"} and not self.tail.strip()):
                raise _locator_error("html_wrapper")
            self.stack.append(tag)
        else:
            raise _locator_error("html_wrapper")
        self.cursor = self._offset() + len(self.get_starttag_text())

    def handle_endtag(self, tag: str) -> None:
        """Require balanced markup and retain only literal body text spans."""
        if not self.stack or tag != self.stack[-1]:
            raise _locator_error("html_wrapper")
        if tag == "body":
            self._body_text()
        self.stack.pop()
        self.cursor = self.text.index(">", self._offset()) + 1

    def handle_data(self, data: str) -> None:
        """Reject non-whitespace text outside the document head and body."""
        if self.stack in ([], ["html"]) and data.strip():
            raise _locator_error("html_wrapper")

    def handle_comment(self, data: str) -> None:
        """Reject comments that could splice locator fields inside the body."""
        if "body" in self.stack:
            raise _locator_error("html_wrapper")

    def handle_startendtag(self, tag: str, attrs) -> None:
        """Allow self-closing head metadata, never self-closing body markup."""
        if self.stack != ["html", "head"] or tag not in {"link", "meta"}:
            raise _locator_error("html_wrapper")

    def handle_decl(self, decl: str) -> None:
        """Allow only one optional HTML doctype before the document."""
        if self.stack or self.seen or decl.casefold() != "doctype html":
            raise _locator_error("html_wrapper")
        self.seen.add("doctype")

    def handle_entityref(self, name: str) -> None:
        """Keep raw references for text slicing and reject outside entities."""
        if self.stack in ([], ["html"]):
            raise _locator_error("html_wrapper")

    handle_charref = handle_entityref

    def unknown_decl(self, data: str) -> None:
        """Reject unsupported declarations and processing instructions."""
        raise _locator_error("html_wrapper")

    handle_pi = unknown_decl


def _locator_text(payload: bytes) -> str:
    text = _decoded_locator(payload)
    if not re.match(r"\s*(?:<!doctype html>\s*)?<html(?:\s|>)", text, re.IGNORECASE):
        return text
    parser = _LocatorHtmlBody(text)
    parser.feed(text)
    parser.close()
    if parser.stack or "body" not in parser.seen:
        raise _locator_error("html_wrapper")
    body = "".join(parser.parts)
    if _field_key(body.lstrip().partition(":")[0]) != "location-name":
        raise _locator_error("html_wrapper")
    for line in body.split("\n"):
        key = _field_key(line.partition(":")[0])
        is_binding_line = key in {"location-name", "mrf-url", "source-page-url"} or (
            line.strip().casefold().startswith(("http://", "https://", "/"))
        )
        if is_binding_line and (html.unescape(line) != line or "<" in line or ">" in line):
            raise _locator_error("html_wrapper")
    return body


def _validated_mrf_url(value: str) -> str:
    if not value or any(character.isspace() for character in value):
        raise _locator_error("mrf_url")
    try:
        parsed = urlsplit(value)
        _validated_port = parsed.port
    except ValueError as exc:
        raise _locator_error("mrf_url") from exc
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or "#" in value
    ):
        raise _locator_error("mrf_url")
    return value


def _record(fields: Mapping[str, str]) -> HospitalHptLocatorRecord:
    location_name = fields.get("location-name", "")
    if not location_name:
        raise _locator_error("location_name")
    return HospitalHptLocatorRecord(
        location_name=location_name,
        mrf_url=_validated_mrf_url(fields.get("mrf-url", "")),
    )


class _HcaNextData(HTMLParser):
    """Read only the unique Next.js JSON script, never rendered page links."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.parts: list[str] = []
        self.seen = False
        self.active = False

    def handle_starttag(self, tag: str, attrs) -> None:
        """Require unique binding attributes on the sole data script."""
        if tag != "script" or ("id", "__NEXT_DATA__") not in attrs:
            return
        binding_attrs = [(key, value) for key, value in attrs if key in {"id", "type"}]
        if (
            self.seen
            or len(binding_attrs) != 2
            or dict(binding_attrs) != {"id": "__NEXT_DATA__", "type": "application/json"}
        ):
            raise _locator_error("hca_script")
        self.seen = self.active = True

    def handle_endtag(self, tag: str) -> None:
        """Finish the captured data script without interpreting its contents."""
        if tag == "script":
            self.active = False

    def handle_data(self, data: str) -> None:
        """Retain the script's literal JSON text for one decoding pass."""
        if self.active:
            self.parts.append(data)

    def handle_startendtag(self, tag: str, attrs) -> None:
        """Reject a self-closing data script without a JSON body."""
        if tag == "script" and ("id", "__NEXT_DATA__") in attrs:
            raise _locator_error("hca_script")


def _unique_hca_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields_by_key: dict[str, object] = {}
    for key, value in pairs:
        if key in fields_by_key:
            raise _locator_error("hca_json")
        fields_by_key[key] = value
    return fields_by_key


def _invalid_hca_constant(value: str) -> None:
    raise _locator_error("hca_json")


def _hca_facilities(text: str) -> list[dict]:
    parser = _HcaNextData()
    parser.feed(text)
    parser.close()
    if not parser.seen or parser.active:
        raise _locator_error("hca_script")
    try:
        document = json.loads(
            "".join(parser.parts),
            object_pairs_hook=_unique_hca_object,
            parse_constant=_invalid_hca_constant,
        )
        route = document["props"]["pageProps"]["layoutData"]["sitecore"]["route"]
    except (ValueError, KeyError, TypeError, RecursionError) as exc:
        raise _locator_error("hca_json") from exc
    if not isinstance(route, dict) or "placeholders" not in route or "componentName" in route:
        raise _locator_error("hca_component")
    pending_components = [route]
    facilities = None
    while pending_components:
        component = pending_components.pop()
        if not isinstance(component, dict):
            raise _locator_error("hca_component")
        if component.get("componentName") == "PricingTransparencyBlockPOC":
            fields_by_key = component.get("fields")
            if facilities is not None or not isinstance(fields_by_key, dict):
                raise _locator_error("hca_component")
            facilities = fields_by_key.get("facilities")
            if not isinstance(facilities, list) or not facilities:
                raise _locator_error("hca_facilities")
        placeholders = component.get("placeholders", {})
        if not isinstance(placeholders, dict):
            raise _locator_error("hca_component")
        for children in placeholders.values():
            if not isinstance(children, list):
                raise _locator_error("hca_component")
            pending_components.extend(children)
    if facilities is None:
        raise _locator_error("hca_component")
    return facilities


def _hca_text(value: object) -> str:
    if (
        type(value) is not str
        or not value
        or value != value.strip()
        or any(unicodedata.category(char) in {"Cc", "Cs", "Zl", "Zp"} for char in value)
    ):
        raise _locator_error("hca_text")
    return value


def _hca_locator_records(locator_payload: bytes) -> tuple[HospitalHptLocatorRecord, ...]:
    """Keep each reviewed facility group's labels on its own literal file URL."""
    locator_records: list[HospitalHptLocatorRecord] = []
    seen_names: set[str] = set()
    seen_selectors: set[str] = set()
    for facility in _hca_facilities(_utf8_locator(locator_payload)):
        if not isinstance(facility, dict) or set(facility) != {"locations", "mrfPriceTransparencyDownloadURL"}:
            raise _locator_error("hca_facility")
        locations = facility["locations"]
        if not isinstance(locations, list) or not locations:
            raise _locator_error("hca_locations")
        mrf_url = _validated_mrf_url(_hca_text(facility["mrfPriceTransparencyDownloadURL"]))
        selector = hospital_mrf_selector(mrf_url, allow_credentials=True)
        if selector is None or selector in seen_selectors:
            raise _locator_error("hca_file_identity")
        seen_selectors.add(selector)
        for location in locations:
            if (
                not isinstance(location, dict)
                or set(location) != {"locationName", "isParentFacility"}
                or type(location["isParentFacility"]) is not bool
            ):
                raise _locator_error("hca_location")
            location_name = _hca_text(location["locationName"])
            normalized_name = normalized_hospital_location_name(location_name)
            if not normalized_name or normalized_name in seen_names:
                raise _locator_error("hca_location_identity")
            seen_names.add(normalized_name)
            locator_records.append(HospitalHptLocatorRecord(location_name, mrf_url))
    return tuple(locator_records)


def _field_key(value: str) -> str:
    key = value.strip().casefold()
    return _LOCATOR_FIELD_ALIASES.get(key, key)


def _has_reserved_field_prefix(value: str) -> bool:
    candidate = value.strip().casefold()
    return any(
        candidate.startswith(field) and len(candidate) > len(field) and candidate[len(field)].isspace()
        for field in _LOCATOR_FIELD_PREFIXES
    )


def _is_inter_record_heading(
    lines: Sequence[str],
    index: int,
    fields_by_key: Mapping[str, str],
    is_preceded_by_blank: bool,
) -> bool:
    """Accept one bare section heading only between complete records."""

    if (
        not is_preceded_by_blank
        or not {"location-name", "mrf-url"} <= fields_by_key.keys()
        or ":" in lines[index]
        or _has_reserved_field_prefix(lines[index])
        or _field_key(lines[index]) in _LOCATOR_RECORD_FIELDS
    ):
        return False
    for next_line in lines[index + 1 :]:
        if not next_line.strip():
            continue
        raw_key, separator, _raw_value = next_line.partition(":")
        return bool(separator and _field_key(raw_key) == "location-name")
    return False


def _is_bare_source_page(
    lines: Sequence[str],
    index: int,
    fields_by_key: Mapping[str, str],
) -> bool:
    """Accept an unlabeled source-page URL only immediately before mrf-url."""

    stripped_line = lines[index].strip()
    if (
        not stripped_line.casefold().startswith(("http://", "https://"))
        or any(character.isspace() for character in stripped_line)
        or not fields_by_key.get("location-name")
        or "source-page-url" in fields_by_key
        or "mrf-url" in fields_by_key
    ):
        return False
    try:
        parsed = urlsplit(stripped_line)
        _validated_port = parsed.port
    except ValueError:
        return False
    if not parsed.hostname or parsed.username is not None or parsed.password is not None:
        return False
    for next_line in lines[index + 1 :]:
        if not next_line.strip():
            continue
        raw_key, separator, _raw_value = next_line.partition(":")
        return bool(separator and _field_key(raw_key) == "mrf-url")
    return False


def _line_fields(
    lines: Sequence[str],
    index: int,
    fields_by_key: Mapping[str, str],
    is_empty_mrf_continuation_allowed: bool,
) -> tuple[tuple[tuple[str, str], ...], bool]:
    line = lines[index]
    stripped_line = line.strip()
    if _is_bare_source_page(lines, index, fields_by_key):
        return (("source-page-url", stripped_line),), False
    has_mrf_url = "mrf-url" in fields_by_key
    if (
        stripped_line.casefold().startswith(("http://", "https://"))
        and fields_by_key.get("location-name")
        and fields_by_key.get("source-page-url")
        and (not has_mrf_url or (is_empty_mrf_continuation_allowed and not fields_by_key["mrf-url"]))
    ):
        return (("mrf-url", stripped_line),), has_mrf_url
    if stripped_line.casefold().startswith(("http://", "https://")):
        if not fields_by_key.get("mrf-url"):
            raise _locator_error("mrf_url")
        raise _locator_error("line")
    raw_key, separator, raw_value = line.partition(":")
    if _has_reserved_field_prefix(raw_key):
        raise _locator_error("line")
    key = _field_key(raw_key)
    if not separator or not key:
        raise _locator_error("line")
    field_value = raw_value.strip()
    if key == "mrf-url" and field_value.startswith("mrf-url:"):
        field_value = field_value.removeprefix("mrf-url:").strip()
    contact_match = _MRF_URL_WITH_CONTACT_NAME.fullmatch(field_value) if key == "mrf-url" else None
    if contact_match:
        return (
            (
                ("mrf-url", contact_match.group("url")),
                ("contact-name", contact_match.group("name")),
            ),
            False,
        )
    return ((key, field_value),), False


def _is_locator_compatibility_line_consumed(
    line: str,
    previous_field_key: str | None,
    fields_by_key: dict[str, str],
) -> bool:
    if line == ".csv" and previous_field_key == "mrf-url" and fields_by_key.get("mrf-url", "").endswith(".csv"):
        return True
    if (
        previous_field_key == "source-page-url"
        and fields_by_key.get("source-page-url")
        and line.strip().startswith("/")
    ):
        fields_by_key["source-page-url"] += line.strip()
        return True
    return False


def parse_hospital_hpt_locator(
    locator_payload: bytes,
) -> tuple[HospitalHptLocatorRecord, ...]:
    """Parse a bounded UTF-8 locator into validated location records."""

    locator_records: list[HospitalHptLocatorRecord] = []
    fields_by_key: dict[str, str] = {}
    has_records_started = False
    is_empty_mrf_continuation_allowed = False
    previous_field_key: str | None = None
    lines = _locator_text(locator_payload).split("\n")
    is_preceded_by_blank = False
    for index, line in enumerate(lines):
        if not line.strip():
            is_preceded_by_blank = True
            previous_field_key = None
            continue
        if _is_locator_compatibility_line_consumed(line, previous_field_key, fields_by_key):
            previous_field_key = None
            continue
        if has_records_started and _is_inter_record_heading(lines, index, fields_by_key, is_preceded_by_blank):
            is_preceded_by_blank = False
            continue
        if not has_records_started:
            raw_key, _separator, _raw_value = line.partition(":")
            candidate_key = _field_key(raw_key)
            if candidate_key != "location-name":
                if candidate_key in _LOCATOR_RECORD_FIELDS:
                    raise _locator_error("location_name")
                if _has_reserved_field_prefix(raw_key):
                    raise _locator_error("line")
                continue
            has_records_started = True
        line_fields, replaces_empty_mrf_url = _line_fields(
            lines, index, fields_by_key, is_empty_mrf_continuation_allowed
        )
        is_preceded_by_blank = False
        is_empty_mrf_continuation_allowed = line_fields == (("mrf-url", ""),)
        for key, field_value in line_fields:
            if key == "location-name" and key in fields_by_key:
                locator_records.append(_record(fields_by_key))
                fields_by_key = {}
            if key in fields_by_key and key != "contact-name":
                if replaces_empty_mrf_url and key == "mrf-url":
                    fields_by_key[key] = field_value
                    continue
                raise _locator_error("duplicate_field")
            fields_by_key[key] = field_value
        raw_key, separator, _raw_value = line.partition(":")
        previous_field_key = _field_key(raw_key) if separator and len(line_fields) == 1 else None
    if fields_by_key:
        locator_records.append(_record(fields_by_key))
    if not locator_records:
        raise _locator_error("empty")
    return tuple(locator_records)


def parse_hospital_locator_source(
    locator_payload: bytes,
    *,
    cms_hpt_url: str | None,
) -> tuple[HospitalHptLocatorRecord, ...]:
    """Dispatch only the reviewed structured page; other locators stay textual."""
    if cms_hpt_url == HCA_STRUCTURED_LOCATOR_URL:
        return _hca_locator_records(locator_payload)
    return parse_hospital_hpt_locator(locator_payload)


def normalized_hospital_location_name(value: str) -> str:
    """Canonicalize only representation differences allowed for exact matching."""

    unescaped = html.unescape(value)
    normalized = unicodedata.normalize("NFC", unescaped)
    return " ".join(normalized.split()).casefold()


def hospital_mrf_selector(mrf_url: str, *, allow_credentials: bool = False) -> str | None:
    """Return one exact queryless MRF identity or fail closed."""

    if (
        not mrf_url
        or "#" in mrf_url
        or "\\" in mrf_url
        or any(character.isspace() or unicodedata.category(character) == "Cc" for character in mrf_url)
    ):
        return None
    try:
        parsed = urlsplit(mrf_url)
        port = parsed.port
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    hostname = (parsed.hostname or "").lower()
    if scheme not in {"http", "https"} or not hostname or parsed.username is not None or parsed.password is not None:
        return None
    if parsed.query:
        try:
            query = parse_qsl(parsed.query, keep_blank_values=True, max_num_fields=64)
        except ValueError:
            return None
        if (
            not allow_credentials
            or ";" in parsed.query
            or not query
            or any(not key or key.casefold() not in _HOSPITAL_MRF_CREDENTIAL_QUERY_KEYS for key, _value in query)
        ):
            return None
    default_port = 443 if scheme == "https" else 80
    host = f"[{hostname}]" if ":" in hostname else hostname
    netloc = host if port in {None, default_port} else f"{host}:{port}"
    return urlunsplit((scheme, netloc, parsed.path, "", ""))


def _indexes_by_name(values: Iterable[str]) -> dict[str, list[int]]:
    indexes_by_name: dict[str, list[int]] = {}
    for index, value in enumerate(values):
        indexes_by_name.setdefault(normalized_hospital_location_name(value), []).append(index)
    return indexes_by_name


def _hospital_locator_name(hospital: Mapping[str, str]) -> str:
    return hospital.get("locator_name") or hospital["name"]


def _selector_binding(
    hospital: Mapping[str, str],
    locator_records: Sequence[HospitalHptLocatorRecord],
    named_indexes: Sequence[int],
    selector: str,
) -> tuple[HospitalMrfBinding | None, tuple[int, ...]]:
    selector_indexes = tuple(
        index
        for index, locator_record in enumerate(locator_records)
        if hospital_mrf_selector(locator_record.mrf_url, allow_credentials=True) == selector
    )
    if not selector_indexes:
        return None, ()
    selector_index_set = set(selector_indexes)
    named_selector_indexes = tuple(index for index in named_indexes if index in selector_index_set)
    selected_index = (named_selector_indexes or selector_indexes)[0]
    return HospitalMrfBinding(
        hospital_id=hospital["hospital_id"],
        record_index=selected_index if named_selector_indexes else None,
        mrf_url=locator_records[selected_index].mrf_url,
    ), selector_indexes


def match_hospital_hpt_locator(
    hospitals: Iterable[Mapping[str, str]],
    cms_hpt_url: str,
    locator_records: Sequence[HospitalHptLocatorRecord],
) -> HospitalHptLocatorMatch:
    """Bind exact names or reviewed exact content selectors."""
    cohort_hospitals = tuple(hospital for hospital in hospitals if hospital.get("cms_hpt_url") == cms_hpt_url)
    record_names = _indexes_by_name(locator_record.location_name for locator_record in locator_records)
    bindings: list[HospitalMrfBinding] = []
    unmatched_hospital_ids: list[str] = []
    ambiguous_hospital_ids: list[str] = []
    ambiguous_record_indexes: set[int] = set()
    bound_record_indexes: set[int] = set()
    for hospital in cohort_hospitals:
        indexes = record_names.get(normalized_hospital_location_name(_hospital_locator_name(hospital)), [])
        selector = hospital.get("locator_mrf_url")
        if selector:
            binding, selector_indexes = _selector_binding(hospital, locator_records, indexes, selector)
            if binding is None:
                unmatched_hospital_ids.append(hospital["hospital_id"])
            else:
                bindings.append(binding)
                bound_record_indexes.update(selector_indexes)
            continue
        indexes_by_mrf_url = {locator_records[index].mrf_url: index for index in reversed(indexes)}
        if len(indexes_by_mrf_url) == 1:
            record_index = next(iter(indexes_by_mrf_url.values()))
            bindings.append(
                HospitalMrfBinding(
                    hospital_id=hospital["hospital_id"],
                    record_index=record_index,
                    mrf_url=locator_records[record_index].mrf_url,
                )
            )
            bound_record_indexes.add(record_index)
        elif indexes_by_mrf_url:
            ambiguous_hospital_ids.append(hospital["hospital_id"])
            ambiguous_record_indexes.update(indexes)
        else:
            unmatched_hospital_ids.append(hospital["hospital_id"])
    return HospitalHptLocatorMatch(
        bindings=tuple(bindings),
        content_targets=tuple(dict.fromkeys(binding.mrf_url for binding in bindings)),
        unmatched_hospital_ids=tuple(unmatched_hospital_ids),
        unmatched_record_indexes=tuple(
            index
            for index in range(len(locator_records))
            if index not in bound_record_indexes and index not in ambiguous_record_indexes
        ),
        ambiguous_hospital_ids=tuple(ambiguous_hospital_ids),
        ambiguous_record_indexes=tuple(sorted(ambiguous_record_indexes)),
    )
