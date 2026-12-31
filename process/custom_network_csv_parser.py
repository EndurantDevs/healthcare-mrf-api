# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Python facade for the Rust custom-network CSV parser with test-only parity fallback."""

from __future__ import annotations

import csv
import gzip
import hashlib
import importlib
import io
import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

from process.address_corroboration_v9 import is_mailbox_canonical
from process.custom_network_schema import (
    MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES,
    MAX_CUSTOM_NETWORK_ROWS,
)
from process.ext import address_canon

logger = logging.getLogger(__name__)

MAX_DIAGNOSTIC_ITEMS = 5_000
_MAX_BUSINESS_NAME_CHARS = 512
_MAX_TIN_CHARS = 64
_MAX_NOTES_CHARS = 1024
_MAX_DISPLAY_FIELD_CHARS = 512
_MAX_CITY_NAME_CHARS = 128
_HOUSE_NUMBER_RE = re.compile(r"^\s*([0-9]+[a-zA-Z]?)\b")
_LOCKBOX_DRAWER_RE = re.compile(r"^(?:lock\s*box|drawer)(?:\s+(?:no|num|number))?(?:\s+[a-z0-9-]+)?$", re.IGNORECASE)
_HEADER_ALIAS_BY_TOKEN: dict[str, str] = {
    "npi": "npi",
    "npinumber": "npi",
    "providernpi": "npi",
    "nationalprovideridentifier": "npi",
    "businessname": "business_name",
    "providername": "business_name",
    "organizationname": "business_name",
    "orgname": "business_name",
    "name": "business_name",
    "practicename": "business_name",
    "facilityname": "business_name",
    "entity": "entity_name",
    "entityname": "entity_name",
    "address": "first_line",
    "address1": "first_line",
    "addressline1": "first_line",
    "street": "first_line",
    "street1": "first_line",
    "streetaddress": "first_line",
    "firstline": "first_line",
    "practiceaddress": "first_line",
    "locationaddress": "first_line",
    "address2": "second_line",
    "addressline2": "second_line",
    "street2": "second_line",
    "suite": "second_line",
    "unit": "second_line",
    "apt": "second_line",
    "secondline": "second_line",
    "city": "city",
    "cityname": "city",
    "state": "state",
    "statecode": "state",
    "statename": "state",
    "st": "state",
    "zip": "zip",
    "zipcode": "zip",
    "postalcode": "zip",
    "postal": "zip",
    "zip5": "zip",
    "tin": "tin",
    "taxid": "tin",
    "ein": "tin",
    "fein": "tin",
    "taxidentificationnumber": "tin",
    "federalid": "tin",
    "notes": "notes",
    "note": "notes",
    "comments": "notes",
    "comment": "notes",
    "memo": "notes",
}


def _strip_nul(text_val: str) -> str:
    return text_val.replace("\x00", "")


def _sanitize_diagnostic_dict(diagnostic: dict[str, Any]) -> dict[str, Any]:
    return {key: _strip_nul(val) if isinstance(val, str) else val for key, val in diagnostic.items()}


class CustomNetworkCSVParseError(ValueError):
    """Structured error raised when an uploaded custom network CSV fails validation."""

    def __init__(self, code: str, message: str):
        clean_message = _strip_nul(str(message))
        super().__init__(clean_message)
        self.code = str(code)
        self.message = clean_message


@dataclass(frozen=True, slots=True)
class ParsedMember:
    npi: int
    csv_business_name: str | None
    tin: str | None
    notes: str | None


@dataclass(frozen=True, slots=True)
class ParsedLocation:
    npi: int
    address_key: str
    premise_key: str | None
    location_key: str
    location_id: str
    first_line: str | None
    second_line: str | None
    city_name: str | None
    city_norm: str | None
    state_code: str | None
    zip5: str | None
    zip4: str | None
    country_code: str
    formatted_address: str | None
    house_number: str | None
    street_match_key: str | None


@dataclass(frozen=True, slots=True)
class ParsedCustomNetworkCSV:
    total_rows: int
    valid_rows: int
    invalid_rows: int
    duplicate_member_rows: int
    duplicate_location_rows: int
    skipped_po_box_count: int
    unparseable_address_count: int
    roster_sha256: str
    address_keys_sha256: str
    content_sha256: str
    canon_ruleset_version: int
    members: tuple[ParsedMember, ...]
    locations: tuple[ParsedLocation, ...]
    diagnostics: tuple[dict[str, Any], ...]
    diagnostics_truncated: bool


@dataclass
class _ParityParseAccumulator:
    total_rows: int = 0
    valid_rows: int = 0
    invalid_rows: int = 0
    duplicate_member_rows: int = 0
    duplicate_location_rows: int = 0
    skipped_po_box_count: int = 0
    unparseable_address_count: int = 0
    members_by_npi: dict[int, dict[str, Any]] = field(default_factory=dict)
    locations_by_key: dict[tuple[int, str], ParsedLocation] = field(default_factory=dict)
    diagnostics: list[dict[str, Any]] = field(default_factory=list)
    is_diagnostics_truncated: bool = False

    def append_diagnostic(self, diagnostic: dict[str, Any]) -> None:
        if len(self.diagnostics) < MAX_DIAGNOSTIC_ITEMS:
            self.diagnostics.append(_sanitize_diagnostic_dict(diagnostic))
        else:
            self.is_diagnostics_truncated = True


def deterministic_location_key(npi: int, address_key: str) -> str:
    """Return the deterministic 64-hex location_key for one (npi, address_key) office."""
    return hashlib.sha256(f"custom_network_location:v1:{npi}:{address_key}".encode()).hexdigest()


def deterministic_location_id(npi: int, address_key: str) -> str:
    """Return a deterministic non-nil RFC 4122 v5-shaped UUID for one (npi, address_key) office."""
    digest = bytearray(hashlib.sha256(f"custom_network_location_id:v1:{npi}:{address_key}".encode()).digest()[:16])
    digest[6] = (digest[6] & 0x0F) | 0x50
    digest[8] = (digest[8] & 0x3F) | 0x80
    hex_str = digest.hex()
    return f"{hex_str[0:8]}-{hex_str[8:12]}-{hex_str[12:16]}-{hex_str[16:20]}-{hex_str[20:32]}"


def _npi_validity(raw: str) -> str:
    if (
        len(raw) == 10
        and raw[2] == "/"
        and raw[5] == "/"
        and all(ch.isdigit() for idx, ch in enumerate(raw) if idx not in (2, 5))
    ):
        return "structural_invalid"
    if len(raw) != 10 or not raw.isascii() or not raw.isdigit():
        return "invalid"
    npi_value = int(raw)
    if npi_value == 0:
        return "invalid"
    if not (1_000_000_000 <= npi_value <= 2_999_999_999):
        return "structural_invalid"
    digit_sum = 24 + int(raw[9])
    for idx in range(9):
        digit = int(raw[idx])
        if idx % 2 == 0:
            doubled = digit * 2
            digit_sum += doubled - 9 if doubled > 9 else doubled
        else:
            digit_sum += digit
    return "valid" if digit_sum % 10 == 0 else "checksum_invalid"


def _normalize_header_token(header: str) -> str:
    cleaned = header.lstrip("\ufeff")
    return "".join(ch.lower() for ch in cleaned if ch.isascii() and ch.isalnum())


def _clean_cell(csv_cells: list[str], idx: int | None, max_chars: int) -> str | None:
    if idx is None or idx >= len(csv_cells):
        return None
    raw = csv_cells[idx].strip()
    if not raw:
        return None
    cleaned = raw.replace("\x00", "")[:max_chars].strip()
    return cleaned or None


def _normalize_house_number(first_line: str | None) -> str | None:
    trimmed = (first_line or "").strip()
    if not trimmed:
        return None
    match = _HOUSE_NUMBER_RE.match(trimmed)
    if match:
        return match.group(1).lower()
    cleaned = re.sub(r"[^0-9A-Za-z]", "", trimmed)
    return cleaned.lower() if cleaned else None


def _street_after_house(first_line: str | None) -> str | None:
    trimmed = (first_line or "").strip()
    if not trimmed:
        return None
    match = _HOUSE_NUMBER_RE.match(trimmed)
    if not match:
        return trimmed
    return trimmed[match.end() :].strip() or None


def _street_match_key(first_line: str | None, second_line: str | None) -> str | None:
    decision = address_canon._unit_decision(first_line, second_line)
    street_input = decision.street_text.strip() or (first_line or "").strip()
    after = _street_after_house(street_input)
    if not after:
        return None
    normalized_parts = []
    for token in re.findall(r"[a-z0-9]+", after.lower()):
        normalized = address_canon._street_token_norm(token)
        if normalized:
            normalized_parts.append(normalized)
    return "".join(normalized_parts) or None


def _is_standalone_lockbox_or_drawer(first_line: str | None) -> bool:
    raw = (first_line or "").strip()
    if not raw:
        return False
    normalized = re.sub(r"[^A-Za-z0-9-]+", " ", raw).strip()
    return bool(_LOCKBOX_DRAWER_RE.fullmatch(normalized))


def _format_display_fallback(
    first_line: str | None,
    second_line: str | None,
    city: str | None,
    state_code: str | None,
    zip5: str | None,
) -> str | None:
    address_parts = [part.strip() for part in (first_line, second_line, city) if part and part.strip()]
    state_zip = " ".join(part for part in (state_code, zip5) if part)
    if state_zip:
        address_parts.append(state_zip)
    return ", ".join(address_parts) or None


def _decompress_if_gzip(raw_bytes: bytes) -> bytes:
    if len(raw_bytes) >= 2 and raw_bytes[0] == 0x1F and raw_bytes[1] == 0x8B:
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes), mode="rb") as gz_handle:
                decompressed = gz_handle.read(MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES + 1)
        except Exception as exc:
            raise CustomNetworkCSVParseError("invalid_gzip", "Uploaded gzip payload is invalid or corrupted") from exc
        if len(decompressed) > MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES:
            raise CustomNetworkCSVParseError(
                "decompressed_size_exceeded",
                "Decompressed CSV payload exceeds 64 MiB limit",
            )
        return decompressed
    if len(raw_bytes) > MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES:
        raise CustomNetworkCSVParseError("decompressed_size_exceeded", "CSV payload exceeds 64 MiB limit")
    return raw_bytes


def _from_payload(parsed_dict: dict[str, Any]) -> ParsedCustomNetworkCSV:
    members = tuple(
        ParsedMember(
            npi=int(entry["npi"]),
            csv_business_name=entry.get("csv_business_name"),
            tin=entry.get("tin"),
            notes=entry.get("notes"),
        )
        for entry in parsed_dict.get("members") or ()
    )
    locations = tuple(
        ParsedLocation(
            npi=int(entry["npi"]),
            address_key=str(entry["address_key"]),
            premise_key=entry.get("premise_key"),
            location_key=str(entry["location_key"]),
            location_id=str(entry["location_id"]),
            first_line=entry.get("first_line"),
            second_line=entry.get("second_line"),
            city_name=entry.get("city_name"),
            city_norm=entry.get("city_norm"),
            state_code=entry.get("state_code"),
            zip5=entry.get("zip5"),
            zip4=entry.get("zip4"),
            country_code=str(entry.get("country_code") or "US"),
            formatted_address=entry.get("formatted_address"),
            house_number=entry.get("house_number"),
            street_match_key=entry.get("street_match_key"),
        )
        for entry in parsed_dict.get("locations") or ()
    )
    return ParsedCustomNetworkCSV(
        total_rows=int(parsed_dict["total_rows"]),
        valid_rows=int(parsed_dict["valid_rows"]),
        invalid_rows=int(parsed_dict["invalid_rows"]),
        duplicate_member_rows=int(parsed_dict["duplicate_member_rows"]),
        duplicate_location_rows=int(parsed_dict["duplicate_location_rows"]),
        skipped_po_box_count=int(parsed_dict["skipped_po_box_count"]),
        unparseable_address_count=int(parsed_dict["unparseable_address_count"]),
        roster_sha256=str(parsed_dict["roster_sha256"]),
        address_keys_sha256=str(parsed_dict["address_keys_sha256"]),
        content_sha256=str(parsed_dict["content_sha256"]),
        canon_ruleset_version=int(parsed_dict["canon_ruleset_version"]),
        members=members,
        locations=locations,
        diagnostics=tuple(
            _sanitize_diagnostic_dict(entry) if isinstance(entry, dict) else entry
            for entry in (parsed_dict.get("diagnostics") or ())
        ),
        diagnostics_truncated=bool(parsed_dict.get("diagnostics_truncated")),
    )


def _resolve_header_columns(headers: list[str]) -> dict[str, int]:
    column_index_by_name: dict[str, int] = {}
    for idx, raw_header in enumerate(headers):
        mapped_name = _HEADER_ALIAS_BY_TOKEN.get(_normalize_header_token(raw_header))
        if mapped_name is not None:
            column_index_by_name.setdefault(mapped_name, idx)
    if "npi" not in column_index_by_name:
        raise CustomNetworkCSVParseError("missing_npi_column", "CSV header must include an NPI column")
    return column_index_by_name


def _record_member_fields(
    acc: _ParityParseAccumulator,
    npi: int,
    csv_cells: list[str],
    column_index_by_name: dict[str, int],
) -> None:
    business_name = _clean_cell(csv_cells, column_index_by_name.get("business_name"), _MAX_BUSINESS_NAME_CHARS)
    if business_name is None:
        business_name = _clean_cell(csv_cells, column_index_by_name.get("entity_name"), _MAX_BUSINESS_NAME_CHARS)
    tin = _clean_cell(csv_cells, column_index_by_name.get("tin"), _MAX_TIN_CHARS)
    notes = _clean_cell(csv_cells, column_index_by_name.get("notes"), _MAX_NOTES_CHARS)
    existing = acc.members_by_npi.get(npi)
    if existing is None:
        acc.members_by_npi[npi] = {
            "npi": npi,
            "csv_business_name": business_name,
            "tin": tin,
            "notes": notes,
        }
        return None
    acc.duplicate_member_rows += 1
    if existing["csv_business_name"] is None and business_name is not None:
        existing["csv_business_name"] = business_name
    if existing["tin"] is None and tin is not None:
        existing["tin"] = tin
    if existing["notes"] is None and notes is not None:
        existing["notes"] = notes
    return None


def _build_parsed_location(
    npi: int,
    address_key: str,
    premise_key: str | None,
    raw_fields: tuple[str | None, str | None, str | None, str | None, str | None],
) -> ParsedLocation:
    first_line, second_line, city, state, zip_code = raw_fields
    state_code = address_canon.state_code(state)
    zip5 = address_canon.zip5_norm(zip_code)
    zip_digits = re.sub(r"[^0-9]", "", zip_code or "")
    return ParsedLocation(
        npi=npi,
        address_key=address_key,
        premise_key=premise_key,
        location_key=deterministic_location_key(npi, address_key),
        location_id=deterministic_location_id(npi, address_key),
        first_line=first_line,
        second_line=second_line,
        city_name=city,
        city_norm=address_canon.city_norm(city),
        state_code=state_code,
        zip5=zip5,
        zip4=zip_digits[5:9] or None,
        country_code="US",
        formatted_address=_format_display_fallback(first_line, second_line, city, state_code, zip5),
        house_number=_normalize_house_number(first_line),
        street_match_key=_street_match_key(first_line, second_line),
    )


def _append_location_warning(acc: _ParityParseAccumulator, raw_npi: str, code: str, message: str) -> None:
    """Append a warning-level diagnostic for a skipped CSV address while retaining the member."""
    acc.append_diagnostic(
        {"row": acc.total_rows, "severity": "warning", "code": code, "message": message, "npi": raw_npi}
    )


def _record_location_fields(
    acc: _ParityParseAccumulator,
    npi: int,
    raw_npi: str,
    csv_cells: list[str],
    column_index_by_name: dict[str, int],
) -> None:
    """Canonicalize and deduplicate one CSV row's optional physical address."""
    first_line = _clean_cell(csv_cells, column_index_by_name.get("first_line"), _MAX_DISPLAY_FIELD_CHARS)
    second_line = _clean_cell(csv_cells, column_index_by_name.get("second_line"), _MAX_DISPLAY_FIELD_CHARS)
    city = _clean_cell(csv_cells, column_index_by_name.get("city"), _MAX_CITY_NAME_CHARS)
    state = _clean_cell(csv_cells, column_index_by_name.get("state"), 64)
    zip_code = _clean_cell(csv_cells, column_index_by_name.get("zip"), 32)
    if not any((first_line, second_line, city, state, zip_code)):
        return None

    identity_key = address_canon.identity_key_v1(first_line, second_line, city, state, zip_code, "US")
    premise_identity = address_canon.premise_identity_key_v1(first_line, second_line, city, state, zip_code, "US")
    address_key_uuid = address_canon.key_from_identity(identity_key)
    premise_key_uuid = address_canon.key_from_identity(premise_identity)
    line1_norm = address_canon.street_norm(first_line, second_line)
    unit_norm = address_canon.unit_norm(first_line, second_line)

    if is_mailbox_canonical(line1_norm, unit_norm) or _is_standalone_lockbox_or_drawer(first_line):
        acc.skipped_po_box_count += 1
        _append_location_warning(
            acc, raw_npi, "skipped_po_box", "Skipped PO Box or PMB as physical office; NPI retained as network member"
        )
        return None

    is_street_precision = bool(identity_key and identity_key.endswith("|street"))
    if not address_key_uuid or not is_street_precision:
        acc.unparseable_address_count += 1
        code = (
            "city_zip_rejected"
            if (identity_key and identity_key.endswith("|city_zip"))
            else "unparseable_street_address"
        )
        _append_location_warning(
            acc,
            raw_npi,
            code,
            "Address lacked a valid street, state, or ZIP and was skipped as an office; NPI retained as network member",
        )
        return None

    address_key = str(address_key_uuid)
    dedupe_key = (npi, address_key)
    if dedupe_key in acc.locations_by_key:
        acc.duplicate_location_rows += 1
        return None

    acc.locations_by_key[dedupe_key] = _build_parsed_location(
        npi,
        address_key,
        str(premise_key_uuid) if premise_key_uuid else None,
        (first_line, second_line, city, state, zip_code),
    )
    return None


def _process_parity_csv_line(
    acc: _ParityParseAccumulator,
    csv_cells: list[str],
    column_index_by_name: dict[str, int],
    max_rows: int,
) -> None:
    acc.total_rows += 1
    if acc.total_rows > max_rows:
        raise CustomNetworkCSVParseError("row_limit_exceeded", f"CSV exceeds the maximum limit of {max_rows} rows")
    npi_idx = column_index_by_name["npi"]
    raw_npi = csv_cells[npi_idx].strip() if npi_idx < len(csv_cells) else ""
    if not raw_npi:
        acc.invalid_rows += 1
        acc.append_diagnostic(
            {
                "row": acc.total_rows,
                "severity": "error",
                "code": "missing_npi",
                "message": "Row is missing an NPI value",
            }
        )
        return None
    validity = _npi_validity(raw_npi)
    if validity != "valid":
        acc.invalid_rows += 1
        acc.append_diagnostic(
            {
                "row": acc.total_rows,
                "severity": "error",
                "code": "invalid_npi_checksum" if validity == "checksum_invalid" else "invalid_npi_format",
                "message": (
                    "NPI failed Luhn check-digit validation"
                    if validity == "checksum_invalid"
                    else "NPI must be a valid 10-digit identifier starting with 1 or 2"
                ),
                "npi": _strip_nul(raw_npi)[:32],
            }
        )
        return None
    npi = int(raw_npi)
    acc.valid_rows += 1
    _record_member_fields(acc, npi, csv_cells, column_index_by_name)
    _record_location_fields(acc, npi, raw_npi, csv_cells, column_index_by_name)
    return None


def _finalize_parity_parse(acc: _ParityParseAccumulator) -> ParsedCustomNetworkCSV:
    members = tuple(
        ParsedMember(
            npi=entry["npi"],
            csv_business_name=entry["csv_business_name"],
            tin=entry["tin"],
            notes=entry["notes"],
        )
        for _npi, entry in sorted(acc.members_by_npi.items())
    )
    locations = tuple(loc for _key, loc in sorted(acc.locations_by_key.items()))

    roster_hasher = hashlib.sha256(b"v1\n")
    for member in members:
        roster_hasher.update(f"{member.npi}\n".encode())
    roster_sha256 = roster_hasher.hexdigest()

    addr_hasher = hashlib.sha256(b"v1\n")
    for loc in locations:
        addr_hasher.update(f"{loc.npi}|{loc.address_key}\n".encode())
    address_keys_sha256 = addr_hasher.hexdigest()

    canon_ver = address_canon.current_canon_version()
    content_hasher = hashlib.sha256(
        (
            f"v1\n{canon_ver['identity_version']}:{canon_ver['ruleset_version']}:{canon_ver['pub28_sha256']}\n"
            f"{roster_sha256}\n{address_keys_sha256}\n"
        ).encode()
    )
    for member in members:
        content_hasher.update(
            f"M|{member.npi}|{member.csv_business_name or ''}|{member.tin or ''}|{member.notes or ''}\n".encode()
        )
    for loc in locations:
        content_hasher.update(
            f"L|{loc.npi}|{loc.address_key}|{loc.zip4 or ''}|{loc.formatted_address or ''}\n".encode()
        )

    return ParsedCustomNetworkCSV(
        total_rows=acc.total_rows,
        valid_rows=acc.valid_rows,
        invalid_rows=acc.invalid_rows,
        duplicate_member_rows=acc.duplicate_member_rows,
        duplicate_location_rows=acc.duplicate_location_rows,
        skipped_po_box_count=acc.skipped_po_box_count,
        unparseable_address_count=acc.unparseable_address_count,
        roster_sha256=roster_sha256,
        address_keys_sha256=address_keys_sha256,
        content_sha256=content_hasher.hexdigest(),
        canon_ruleset_version=int(canon_ver["ruleset_version"]),
        members=members,
        locations=locations,
        diagnostics=tuple(acc.diagnostics),
        diagnostics_truncated=acc.is_diagnostics_truncated,
    )


def _parse_python_parity(raw_bytes: bytes, max_rows: int) -> ParsedCustomNetworkCSV:
    """Reference Python parity parser used when the rebuilt Rust PyO3 wheel is absent locally."""
    effective_max_rows = MAX_CUSTOM_NETWORK_ROWS if int(max_rows) <= 0 else int(max_rows)
    decompressed = _decompress_if_gzip(raw_bytes)
    try:
        csv_text = decompressed.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CustomNetworkCSVParseError("invalid_utf8", "CSV payload must be valid UTF-8") from exc
    if csv_text.startswith("\ufeff"):
        csv_text = csv_text[1:]
    if not csv_text.strip():
        raise CustomNetworkCSVParseError("empty_csv", "CSV payload is empty")

    reader = csv.reader(io.StringIO(csv_text, newline=""))
    try:
        headers = next(reader)
    except StopIteration as exc:
        raise CustomNetworkCSVParseError("empty_csv", "CSV payload is empty") from exc

    column_index_by_name = _resolve_header_columns(headers)
    acc = _ParityParseAccumulator()
    for csv_cells in reader:
        if csv_cells:
            _process_parity_csv_line(acc, csv_cells, column_index_by_name, effective_max_rows)
    return _finalize_parity_parse(acc)


def _rust_parser_fn():
    try:
        module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    return getattr(module, "parse_custom_network_csv", None)


def parse_custom_network_csv(
    raw_bytes: bytes,
    *,
    max_rows: int = MAX_CUSTOM_NETWORK_ROWS,
    require_rust: bool = False,
) -> ParsedCustomNetworkCSV:
    """Parse and canonicalize a custom network CSV or CSV.GZ payload."""
    effective_max_rows = MAX_CUSTOM_NETWORK_ROWS if int(max_rows) <= 0 else int(max_rows)
    is_rust_required = bool(require_rust)
    rust_fn = _rust_parser_fn()
    if rust_fn is not None:
        try:
            encoded = rust_fn(raw_bytes, effective_max_rows)
        except ValueError as exc:
            raw_msg = str(exc)
            try:
                parsed_err = json.loads(raw_msg)
                raise CustomNetworkCSVParseError(
                    str(parsed_err.get("code") or "csv_parse_error"),
                    str(parsed_err.get("message") or raw_msg),
                ) from exc
            except json.JSONDecodeError:
                raise CustomNetworkCSVParseError("csv_parse_error", raw_msg) from exc
        return _from_payload(json.loads(encoded))

    if is_rust_required:
        raise CustomNetworkCSVParseError(
            "rust_parser_unavailable",
            "Compiled ptg2_address_canon.parse_custom_network_csv extension is required",
        )
    logger.debug("Compiled parse_custom_network_csv not installed; using Python parity fallback.")
    return _parse_python_parity(raw_bytes, effective_max_rows)
