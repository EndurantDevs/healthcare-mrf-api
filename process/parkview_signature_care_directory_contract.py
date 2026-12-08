# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publisher identity, URL validation, and pure-Python PDF parser for Parkview Signature Care."""

from __future__ import annotations

import html
import re
import zlib
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import urlsplit

OWNER_ID = "parkview-signature-care"
SOURCE_ID = "parkview-signature-care-directory"
ENTRY_ID = "parkview-signature-care-provider-directory"
ORG_NAME = "Parkview Signature Care"
PREFIX = "parkview_signature_care_directory"
URN = "parkview-signature-care"
ADAPTER_ID = "parkview-signature-care-directory-pdf-v1"
TRANSPORT = "parkview_signature_care_directory_pdf"
COVERAGE_MODE = "first_party_regional_medical_multi_network_directory"

ENDPOINT_SCOPE = "https://www.parkview.com"
DIRECTORY_PAGE_URL = "https://www.parkview.com/parkview-employer-solutions/employees/health-plans/provider-directory"
DEFAULT_PDF_URL = (
    "https://parkviewhealth.bynder.com/asset/63dc4e70-85f9-4924-a46a-c2fde851750e/SignatureCareProviderDirectory-pdf"
)
ALLOWED_HOSTS = frozenset({"www.parkview.com", "parkviewhealth.bynder.com"})

PAYER_ORG_ID = "parkview-signature-care-payer"
PAYER_ORG_NAME = "Parkview Signature Care"
PPO_NETWORK_ORG_ID = "parkview-signature-care-ppo-network"
EPO_NETWORK_ORG_ID = "parkview-signature-care-epo-network"
PPO_NETWORK_CODE = "SIGNATURE_CARE_PPO"
EPO_NETWORK_CODE = "SIGNATURE_CARE_EPO"

RESOURCE_TYPES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)

USER_AGENT = "Mozilla/5.0 (compatible; HealthPortaProviderDirectory/1.0)"
REQUEST_TIMEOUT_SECONDS = 180
MAX_HTML_BYTES = 4 * 1024 * 1024
MAX_PDF_BYTES = 64 * 1024 * 1024
MAX_STREAM_DECODED_BYTES = 4 * 1024 * 1024
MAX_TOTAL_DECODED_BYTES = 128 * 1024 * 1024
MAX_PAGE_TREE_DEPTH = 64
MAX_FETCH_ATTEMPTS = 3
MIN_EXPECTED_STATES = 2

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_CITY_STATE_ZIP_RE = re.compile(r"^(.+?),\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)$")
_PHONE_RE = re.compile(r"^\(?\d{3}\)?[\s.-]*\d{3}[\s.-]*\d{4}$")
_STREET_HINT_RE = re.compile(r"^(?:\d|P\.?\s*O\.?\s*Box|PO\s+Box|Route\b|Hwy\b|Highway\b|State\s+R)", re.I)
_PDF_LINK_RE = re.compile(
    r"""https?://[^\s"'<>]*SignatureCareProviderDirectory[^\s"'<>]*""",
    re.I,
)
_STARTXREF_RE = re.compile(rb"startxref\s+(\d+)\s+%%EOF")
_OBJ_HEADER_RE = re.compile(rb"(\d+)\s+0\s+obj\b")
_REF_RE = re.compile(rb"(\d+)\s+0\s+R")
_LENGTH_RE = re.compile(rb"/Length\s+(\d+)(?:\s+(\d+)\s+R)?")
_KIDS_RE = re.compile(rb"/Kids\s*\[([^\]]+)\]", re.S)
_CONTENTS_ARR_RE = re.compile(rb"/Contents\s*\[([^\]]+)\]", re.S)
_CONTENTS_ONE_RE = re.compile(rb"/Contents\s+(\d+)\s+0\s+R")
_ROOT_REF_RE = re.compile(rb"/Root\s+(\d+)\s+0\s+R")
_PAGES_REF_RE = re.compile(rb"/Pages\s+(\d+)\s+0\s+R")
_PAGES_TYPE_RE = re.compile(rb"/Type\s*/Pages\b")
_PAGE_TYPE_RE = re.compile(rb"/Type\s*/Page\b")
_OBJ_INT_RE = re.compile(rb"obj\s+(\d+)")
_HORIZONTAL_RULE_RE = re.compile(rb"870\s+(\d+)\s+m\s+11670\s+\1\s+l\s+S")
_WHITESPACE_BYTES = frozenset(b" \t\r\n\x00\x0c")
_DELIM_BYTES = frozenset(b" \t\r\n\x00\x0c/()[]<>")
_OCTAL_BYTES = frozenset(range(48, 56))
_ESCAPE_MAP = {ord("n"): 10, ord("r"): 13, ord("t"): 9, ord("b"): 8, ord("f"): 12}

_HOSPITAL_SECTION_TITLE = "Signature Care Participating Hospitals List"
_FACILITY_SECTION_TITLE = "Signature Care Facilities by Specialty List"
_ABBREV_SECTION_TITLE = "Specialty Abbreviations"
_PHYSICIAN_SECTION_TITLE = "Participating Physicians List by State"
_INDEX_SECTION_TITLE = "Alphabetical Listing by Primary Specialty"


@dataclass(frozen=True)
class ParkviewNetworkSpec:
    """Published Parkview Signature Care network identity."""

    network_org_id: str
    code_identifier: str
    display_name: str
    aliases: tuple[str, ...]


NETWORK_SPECS = (
    ParkviewNetworkSpec(
        network_org_id=PPO_NETWORK_ORG_ID,
        code_identifier=PPO_NETWORK_CODE,
        display_name="Parkview Signature Care PPO",
        aliases=("Signature Care PPO",),
    ),
    ParkviewNetworkSpec(
        network_org_id=EPO_NETWORK_ORG_ID,
        code_identifier=EPO_NETWORK_CODE,
        display_name="Parkview Signature Care EPO",
        aliases=("Signature Care EPO",),
    ),
)


class ParkviewSignatureCareDirectoryError(ValueError):
    """Expose static source error codes without URLs, credentials, or provider details."""


def require(condition: object, code: str) -> None:
    """Fail closed with a static error code when a contract invariant does not hold."""
    if not condition:
        raise ParkviewSignatureCareDirectoryError(code)


def validated_url(raw_url: str, *, allowed_hosts: frozenset[str] = ALLOWED_HOSTS) -> str:
    """Allow only verified HTTPS URLs targeting approved Parkview directory hosts."""
    require(type(raw_url) is str and bool(raw_url), "parkview_signature_care_directory_url_invalid")
    parts = urlsplit(raw_url)
    host = (parts.hostname or "").lower()
    require(
        parts.scheme == "https"
        and host in allowed_hosts
        and parts.username is None
        and parts.password is None
        and parts.fragment == "",
        "parkview_signature_care_directory_url_invalid",
    )
    return raw_url


def extract_pdf_url_from_directory_html(html_text: str) -> str:
    """Extract and validate the published directory PDF URL from the Parkview HTML page."""
    require(type(html_text) is str and len(html_text) > 0, "parkview_signature_care_directory_html_invalid")
    matched = _PDF_LINK_RE.search(html_text)
    if matched is None:
        return validated_url(DEFAULT_PDF_URL, allowed_hosts=ALLOWED_HOSTS)
    candidate_url = html.unescape(matched.group(0)).strip()
    return validated_url(candidate_url, allowed_hosts=ALLOWED_HOSTS)


def normalize_postal_code(raw_postal: str) -> str:
    """Normalize a US postal code into 5-digit or ZIP+4 form."""
    digits = re.sub(r"\D", "", raw_postal or "")
    if len(digits) >= 9:
        return f"{digits[:5]}-{digits[5:9]}"
    if len(digits) >= 5:
        return digits[:5]
    return digits


def format_phone(raw_phone: str) -> str:
    """Format a 10-digit US telephone number cleanly while preserving non-standard strings."""
    digits = re.sub(r"\D", "", raw_phone or "")
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) == 10:
        return f"({digits[:3]}) {digits[3:6]}-{digits[6:10]}"
    return (raw_phone or "").strip()


@dataclass(frozen=True)
class PdfTextSpan:
    """Positioned text span decoded from a PDFsharp content stream."""

    x: int
    y: int
    font_name: str
    font_size: int
    text: str


@dataclass(frozen=True)
class ParkviewFacilityEntry:
    """Validated hospital or specialty facility entry extracted from Sections 1 or 2."""

    category: str
    name: str
    street_address: str
    city: str
    state: str
    postal_code: str
    phone: str
    is_epo_facility: bool
    is_hospital_section: bool


@dataclass(frozen=True)
class ParkviewClinicianLocation:
    """Validated clinician or practice location entry extracted from Section 4."""

    clinician_name: str
    specialty_codes: tuple[str, ...]
    practice_name: str
    street_address: str
    city: str
    state: str
    postal_code: str
    county: str
    phone: str
    is_not_accepting_new_patients: bool
    is_age_restricted: bool
    is_no_parkview_inpatient: bool
    is_primary_location: bool


@dataclass(frozen=True)
class ParkviewParsedDirectory:
    """Complete parsed Parkview Signature Care PDF snapshot across all four structured sections."""

    specialty_by_code: dict[str, str]
    hospitals: tuple[ParkviewFacilityEntry, ...]
    specialty_facilities: tuple[ParkviewFacilityEntry, ...]
    clinician_locations: tuple[ParkviewClinicianLocation, ...]
    unnamed_practice_locations: tuple[ParkviewClinicianLocation, ...]
    epo_hospital_count: int
    epo_facility_count: int
    distinct_clinician_count: int
    distinct_states: tuple[str, ...]
    page_count: int


def _parse_xref_offsets(pdf_bytes: bytes) -> tuple[dict[int, int], bytes]:
    matched = _STARTXREF_RE.search(pdf_bytes[-1024:])
    if matched is None:
        return _scan_object_offsets(pdf_bytes), pdf_bytes[-4096:]
    xref_start = int(matched.group(1))
    require(0 <= xref_start < len(pdf_bytes), "parkview_signature_care_directory_pdf_invalid")
    xref_block = pdf_bytes[xref_start:]
    offsets_by_obj: dict[int, int] = {}
    xref_lines = xref_block.splitlines()
    line_idx = 0
    while line_idx < len(xref_lines):
        stripped = xref_lines[line_idx].strip()
        if stripped == b"xref":
            line_idx += 1
            continue
        if stripped.startswith(b"trailer"):
            break
        header_parts = stripped.split()
        if len(header_parts) == 2 and header_parts[0].isdigit() and header_parts[1].isdigit():
            first_obj, obj_count = int(header_parts[0]), int(header_parts[1])
            line_idx += 1
            for offset_idx in range(obj_count):
                if line_idx + offset_idx >= len(xref_lines):
                    break
                entry_parts = xref_lines[line_idx + offset_idx].strip().split()
                if len(entry_parts) >= 3 and entry_parts[2] == b"n":
                    offsets_by_obj[first_obj + offset_idx] = int(entry_parts[0])
            line_idx += obj_count
        else:
            line_idx += 1
    if not offsets_by_obj:
        offsets_by_obj = _scan_object_offsets(pdf_bytes)
    return offsets_by_obj, xref_block


def _scan_object_offsets(pdf_bytes: bytes) -> dict[int, int]:
    offsets_by_obj: dict[int, int] = {}
    for matched in _OBJ_HEADER_RE.finditer(pdf_bytes):
        offsets_by_obj[int(matched.group(1))] = matched.start()
    return offsets_by_obj


class _PdfDocumentReader:
    """Minimal stdlib-only PDF 1.4 object and page-stream reader."""

    def __init__(self, pdf_bytes: bytes):
        self._pdf_bytes = pdf_bytes
        self._offsets_by_obj, self._trailer_block = _parse_xref_offsets(pdf_bytes)
        require(bool(self._offsets_by_obj), "parkview_signature_care_directory_pdf_invalid")
        self._decoded_bytes = 0
        self._max_stream_decoded_bytes = MAX_STREAM_DECODED_BYTES
        self._max_total_decoded_bytes = MAX_TOTAL_DECODED_BYTES

    def read_object(self, obj_num: int) -> bytes:
        """Read the raw bytes of an indirect PDF object by object number."""
        offset = self._offsets_by_obj.get(obj_num)
        require(offset is not None, "parkview_signature_care_directory_pdf_invalid")
        end_pos = self._pdf_bytes.find(b"endobj", offset)
        require(end_pos > offset, "parkview_signature_care_directory_pdf_invalid")
        return self._pdf_bytes[offset:end_pos]

    def _decompress_stream(self, stream_body: bytes, stream_limit: int) -> bytes:
        try:
            decompressor = zlib.decompressobj()
            decoded_bytes = decompressor.decompress(stream_body, stream_limit + 1)
            if len(decoded_bytes) > stream_limit or decompressor.unconsumed_tail:
                raise ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_pdf_too_large")
            flushed_bytes = decompressor.flush()
            if len(decoded_bytes) + len(flushed_bytes) > stream_limit:
                raise ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_pdf_too_large")
            require(decompressor.eof, "parkview_signature_care_directory_pdf_corrupted")
            return decoded_bytes + flushed_bytes
        except zlib.error as error:
            raise ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_pdf_corrupted") from error

    def read_stream(self, obj_num: int) -> bytes:
        """Read and decompress a PDF stream object using its declared byte length."""
        offset = self._offsets_by_obj.get(obj_num)
        require(offset is not None, "parkview_signature_care_directory_pdf_invalid")
        stream_kw = self._pdf_bytes.find(b"stream", offset)
        require(stream_kw > offset, "parkview_signature_care_directory_pdf_invalid")
        header_bytes = self._pdf_bytes[offset:stream_kw]
        length = self._resolve_stream_length(header_bytes)
        body_start = stream_kw + 6
        if self._pdf_bytes[body_start : body_start + 2] == b"\r\n":
            body_start += 2
        elif self._pdf_bytes[body_start : body_start + 1] in (b"\r", b"\n"):
            body_start += 1
        require(0 <= length <= len(self._pdf_bytes) - body_start, "parkview_signature_care_directory_pdf_invalid")
        stream_body = self._pdf_bytes[body_start : body_start + length]
        remaining_budget = self._max_total_decoded_bytes - self._decoded_bytes
        stream_limit = min(self._max_stream_decoded_bytes, remaining_budget)
        require(stream_limit >= 0, "parkview_signature_care_directory_pdf_too_large")
        if b"/FlateDecode" in header_bytes:
            decoded_stream = self._decompress_stream(stream_body, stream_limit)
        else:
            require(len(stream_body) <= stream_limit, "parkview_signature_care_directory_pdf_too_large")
            decoded_stream = stream_body
        self._decoded_bytes += len(decoded_stream)
        return decoded_stream

    def _resolve_stream_length(self, header_bytes: bytes) -> int:
        matched = _LENGTH_RE.search(header_bytes)
        require(matched is not None, "parkview_signature_care_directory_pdf_invalid")
        if matched.group(2) is not None:
            len_obj = self.read_object(int(matched.group(1)))
            int_matched = _OBJ_INT_RE.search(len_obj)
            require(int_matched is not None, "parkview_signature_care_directory_pdf_invalid")
            return int(int_matched.group(1))
        return int(matched.group(1))

    def ordered_page_objects(self) -> list[int]:
        """Return ordered PDF Page object numbers by walking Root -> Pages -> Kids."""
        root_matched = _ROOT_REF_RE.search(self._trailer_block)
        require(root_matched is not None, "parkview_signature_care_directory_pdf_invalid")
        root_obj = self.read_object(int(root_matched.group(1)))
        pages_matched = _PAGES_REF_RE.search(root_obj)
        require(pages_matched is not None, "parkview_signature_care_directory_pdf_invalid")
        page_nums: list[int] = []
        visited_nodes: set[int] = set()
        self._walk_pages(int(pages_matched.group(1)), page_nums, visited_nodes, depth=0)
        return page_nums

    def _walk_pages(self, node_num: int, page_nums: list[int], visited_nodes: set[int], *, depth: int) -> None:
        require(
            depth <= MAX_PAGE_TREE_DEPTH and node_num not in visited_nodes,
            "parkview_signature_care_directory_pdf_invalid",
        )
        visited_nodes.add(node_num)
        node_bytes = self.read_object(node_num)
        if _PAGES_TYPE_RE.search(node_bytes) is not None:
            kids_matched = _KIDS_RE.search(node_bytes)
            require(kids_matched is not None, "parkview_signature_care_directory_pdf_invalid")
            for child_ref in _REF_RE.findall(kids_matched.group(1)):
                self._walk_pages(int(child_ref), page_nums, visited_nodes, depth=depth + 1)
            return
        require(
            depth > 0 and _PAGE_TYPE_RE.search(node_bytes) is not None,
            "parkview_signature_care_directory_pdf_invalid",
        )
        page_nums.append(node_num)

    def read_page_content(self, page_obj_num: int) -> bytes:
        """Concatenate and return the decoded content streams belonging to one PDF page."""
        page_bytes = self.read_object(page_obj_num)
        arr_matched = _CONTENTS_ARR_RE.search(page_bytes)
        if arr_matched is not None:
            chunks: list[bytes] = []
            page_decoded_bytes = 0
            for ref in _REF_RE.findall(arr_matched.group(1)):
                chunk = self.read_stream(int(ref))
                separator_bytes = 1 if chunks else 0
                self._decoded_bytes += separator_bytes
                page_decoded_bytes += len(chunk) + separator_bytes
                require(
                    page_decoded_bytes <= self._max_stream_decoded_bytes
                    and self._decoded_bytes <= self._max_total_decoded_bytes,
                    "parkview_signature_care_directory_pdf_too_large",
                )
                chunks.append(chunk)
            return b"\n".join(chunks)
        one_matched = _CONTENTS_ONE_RE.search(page_bytes)
        if one_matched is not None:
            return self.read_stream(int(one_matched.group(1)))
        return b""


def _decode_escape_sequence(raw_literal: bytes, idx: int, decoded_bytes: bytearray) -> int:
    total_len = len(raw_literal)
    next_byte = raw_literal[idx + 1]
    if next_byte in _ESCAPE_MAP:
        decoded_bytes.append(_ESCAPE_MAP[next_byte])
        return idx + 2
    if next_byte in (40, 41, 92):
        decoded_bytes.append(next_byte)
        return idx + 2
    if next_byte in (10, 13):
        next_idx = idx + 2
        if next_byte == 13 and next_idx < total_len and raw_literal[next_idx] == 10:
            return next_idx + 1
        return next_idx
    if next_byte in _OCTAL_BYTES:
        oct_end = idx + 1
        max_end = min(idx + 4, total_len)
        while oct_end < max_end and raw_literal[oct_end] in _OCTAL_BYTES:
            oct_end += 1
        decoded_bytes.append(int(raw_literal[idx + 1 : oct_end], 8) & 0xFF)
        return oct_end
    decoded_bytes.append(next_byte)
    return idx + 2


def decode_pdf_literal(raw_literal: bytes) -> str:
    """Unescape a PDF literal string and decode bytes using Windows-1252."""
    decoded_bytes = bytearray()
    idx = 0
    total_len = len(raw_literal)
    while idx < total_len:
        byte_val = raw_literal[idx]
        if byte_val == 0x5C and idx + 1 < total_len:
            idx = _decode_escape_sequence(raw_literal, idx, decoded_bytes)
        else:
            decoded_bytes.append(byte_val)
            idx += 1
    return bytes(decoded_bytes).decode("cp1252", errors="replace")


def _read_literal_token(stream: bytes, start_idx: int) -> tuple[str, int]:
    idx = start_idx + 1
    body_start = idx
    depth = 1
    total_len = len(stream)
    while idx < total_len and depth > 0:
        if stream[idx] == 0x5C:
            idx += 2
            continue
        if stream[idx] == 40:
            depth += 1
        elif stream[idx] == 41:
            depth -= 1
        idx += 1
    return decode_pdf_literal(stream[body_start : idx - 1]), idx


def _read_tj_array_token(stream: bytes, start_idx: int) -> tuple[list[str], int]:
    idx = start_idx + 1
    pieces: list[str] = []
    total_len = len(stream)
    while idx < total_len and stream[idx] != 93:
        if stream[idx] in _WHITESPACE_BYTES:
            idx += 1
        elif stream[idx] == 40:
            piece, idx = _read_literal_token(stream, idx)
            pieces.append(piece)
        else:
            start_pos = idx
            while idx < total_len and stream[idx] not in _DELIM_BYTES:
                idx += 1
            if idx == start_pos:
                idx += 1
    return pieces, min(idx + 1, total_len)


class _TextStreamState:
    """Coordinate and graphics-state tracker for a single PDF page content stream."""

    def __init__(self) -> None:
        self.spans: list[PdfTextSpan] = []
        self.font_stack: list[tuple[str, float]] = []
        self.font_name = ""
        self.font_size = 0.0
        self.is_in_text = False
        self.matrix_a = 1.0
        self.matrix_b = 0.0
        self.matrix_c = 0.0
        self.matrix_d = 1.0
        self.tx = 0.0
        self.ty = 0.0
        self.buffered_pieces: list[str] = []
        self.buffered_pos: tuple[float, float] | None = None
        self.buffered_font = ""
        self.buffered_size = 0.0

    def flush(self) -> None:
        """Emit any buffered contiguous text pieces as a single positioned span."""
        if self.buffered_pieces and self.buffered_pos is not None:
            combined = "".join(self.buffered_pieces)
            if combined.strip():
                self.spans.append(
                    PdfTextSpan(
                        x=round(self.buffered_pos[0]),
                        y=round(self.buffered_pos[1]),
                        font_name=self.buffered_font,
                        font_size=round(self.buffered_size),
                        text=combined,
                    )
                )
        self.buffered_pieces = []
        self.buffered_pos = None

    def apply_operator(self, operator: str, operands: list[tuple[str, object]]) -> None:
        """Update graphics state, text matrix, or buffered text for one PDF operator."""
        if operator == "q":
            self.font_stack.append((self.font_name, self.font_size))
            return
        if operator == "Q":
            if self.font_stack:
                self.font_name, self.font_size = self.font_stack.pop()
            return
        if operator == "BT":
            self.is_in_text = True
            self.matrix_a, self.matrix_b, self.matrix_c, self.matrix_d = 1.0, 0.0, 0.0, 1.0
            self.tx, self.ty = 0.0, 0.0
            return
        if operator == "ET":
            self.flush()
            self.is_in_text = False
            return
        if operator == "Tf" and len(operands) >= 2:
            self.flush()
            self.font_name = str(operands[-2][1])
            self.font_size = float(operands[-1][1])
            return
        if self.is_in_text:
            self._apply_text_operator(operator, operands)

    def _apply_text_operator(self, operator: str, operands: list[tuple[str, object]]) -> None:
        if operator == "Tm" and len(operands) >= 6:
            self.flush()
            nums = [float(pair[1]) for pair in operands[-6:]]
            self.matrix_a, self.matrix_b, self.matrix_c, self.matrix_d, self.tx, self.ty = nums
            return
        if operator in ("Td", "TD") and len(operands) >= 2:
            self.flush()
            dx, dy = float(operands[-2][1]), float(operands[-1][1])
            self.tx += self.matrix_a * dx + self.matrix_c * dy
            self.ty += self.matrix_b * dx + self.matrix_d * dy
            return
        if operator == "Tj" and operands:
            self._append_text_piece(str(operands[-1][1]))
            return
        if operator == "TJ" and operands and isinstance(operands[-1][1], list):
            for piece in operands[-1][1]:
                self._append_text_piece(str(piece))

    def _append_text_piece(self, piece: str) -> None:
        if self.buffered_pos is None:
            self.buffered_pos = (self.tx, self.ty)
            self.buffered_font = self.font_name
            self.buffered_size = self.font_size
        self.buffered_pieces.append(piece)


def _consume_stream_token(
    stream: bytes,
    idx: int,
    total_len: int,
    state: _TextStreamState,
    operands: list[tuple[str, object]],
) -> int:
    byte_val = stream[idx]
    if byte_val in _WHITESPACE_BYTES:
        return idx + 1
    if byte_val == 40:
        literal_str, next_idx = _read_literal_token(stream, idx)
        operands.append(("str", literal_str))
        return next_idx
    if byte_val == 91:
        pieces, next_idx = _read_tj_array_token(stream, idx)
        operands.append(("arr", pieces))
        return next_idx
    if byte_val == 47:
        end_idx = idx + 1
        while end_idx < total_len and stream[end_idx] not in _DELIM_BYTES:
            end_idx += 1
        operands.append(("name", stream[idx:end_idx].decode("latin1")))
        return end_idx
    end_idx = idx
    while end_idx < total_len and stream[end_idx] not in _DELIM_BYTES:
        end_idx += 1
    if end_idx == idx:
        return idx + 1
    token = stream[idx:end_idx].decode("latin1")
    if token[0].isalpha() or token in ("'", '"', "*"):
        state.apply_operator(token, operands)
        operands.clear()
    else:
        operands.append(("num", token))
    return end_idx


def extract_page_spans(stream: bytes) -> list[PdfTextSpan]:
    """Decode positioned text spans from one PDFsharp content stream."""
    state = _TextStreamState()
    operands: list[tuple[str, object]] = []
    idx = 0
    total_len = len(stream)
    while idx < total_len:
        idx = _consume_stream_token(stream, idx, total_len, state, operands)
    state.flush()
    return state.spans


def _heading_bands(
    spans: list[PdfTextSpan], current_heading: str, footer_y: int
) -> tuple[list[tuple[str, int, int]], str]:
    headings = sorted((span.y, span.text.strip()) for span in spans if span.font_size == 176 and span.y < footer_y)
    if not headings:
        return [(current_heading, 0, footer_y)], current_heading
    bands: list[tuple[str, int, int]] = []
    if headings[0][0] > 700 and current_heading:
        bands.append((current_heading, 0, headings[0][0]))
    for idx, (heading_y, heading_text) in enumerate(headings):
        next_y = headings[idx + 1][0] if idx + 1 < len(headings) else footer_y
        bands.append((heading_text, heading_y + 20, next_y))
    return bands, headings[-1][1]


def _merge_lines_by_y(spans: list[PdfTextSpan], *, y_tolerance: int = 10) -> list[tuple[int, int, str]]:
    ordered = sorted(spans, key=lambda span: (span.y, span.x))
    grouped_lines: list[list[PdfTextSpan]] = []
    for span in ordered:
        if not grouped_lines or abs(span.y - grouped_lines[-1][0].y) > y_tolerance:
            grouped_lines.append([span])
        else:
            grouped_lines[-1].append(span)
    merged_lines: list[tuple[int, int, str]] = []
    for line_spans in grouped_lines:
        baseline_y = line_spans[0].y
        line_spans.sort(key=lambda span: (span.x, span.y))
        merged_lines.append((baseline_y, line_spans[0].font_size, "".join(span.text for span in line_spans).strip()))
    return merged_lines


def _parse_hospital_card(
    category: str,
    card_lines: list[tuple[int, int, str]],
    epo_ys: list[int],
) -> ParkviewFacilityEntry | None:
    top_y = card_lines[0][0]
    is_epo = any(abs(epo_y - top_y) <= 45 for epo_y in epo_ys)
    texts = [line_text for _y, _sz, line_text in card_lines]
    phone = ""
    if texts and _PHONE_RE.fullmatch(texts[-1]):
        phone = format_phone(texts.pop())
    csz_index = next(
        (idx for idx in range(len(texts) - 1, -1, -1) if _CITY_STATE_ZIP_RE.fullmatch(texts[idx])),
        None,
    )
    if csz_index is None or csz_index < 1:
        return None
    csz_matched = _CITY_STATE_ZIP_RE.fullmatch(texts[csz_index])
    assert csz_matched is not None
    prefix_lines = texts[:csz_index]
    if len(prefix_lines) == 2:
        facility_name, street_address = prefix_lines[0], prefix_lines[1]
    elif len(prefix_lines) >= 3:
        if _STREET_HINT_RE.match(prefix_lines[-1]):
            facility_name = " ".join(prefix_lines[:-1])
            street_address = prefix_lines[-1]
        else:
            facility_name = prefix_lines[0]
            street_address = " ".join(prefix_lines[1:])
    else:
        return None
    return ParkviewFacilityEntry(
        category=category,
        name=" ".join(facility_name.split()),
        street_address=" ".join(street_address.split()),
        city=csz_matched.group(1).strip(),
        state=csz_matched.group(2).upper(),
        postal_code=normalize_postal_code(csz_matched.group(3)),
        phone=phone,
        is_epo_facility=is_epo,
        is_hospital_section=True,
    )


def _parse_hospital_page(
    spans: list[PdfTextSpan],
    current_category: str,
    hospitals: list[ParkviewFacilityEntry],
) -> str:
    bands, next_category = _heading_bands(spans, current_category, footer_y=14800)
    col_bounds = ((0, 3900), (3900, 7600), (7600, 12000))
    for category, y_start, y_end in bands:
        for col_min, col_max in col_bounds:
            col_spans = [
                span
                for span in spans
                if y_start <= span.y < y_end and col_min <= span.x < col_max and span.font_size in (141, 160)
            ]
            epo_ys = [span.y for span in col_spans if "* >" in span.text]
            text_spans = [span for span in col_spans if "* >" not in span.text and span.font_size == 160]
            lines = _merge_lines_by_y(text_spans)
            cards: list[list[tuple[int, int, str]]] = []
            for line in lines:
                if not cards or line[0] - cards[-1][-1][0] > 300:
                    cards.append([line])
                else:
                    cards[-1].append(line)
            for card in cards:
                entry = _parse_hospital_card(category, card, epo_ys)
                if entry is not None:
                    hospitals.append(entry)
    return next_category


def _parse_specialty_facility_card(
    specialty: str,
    card_lines: list[tuple[int, int, str]],
    epo_ys: list[int],
) -> ParkviewFacilityEntry | None:
    top_y = card_lines[0][0]
    is_epo = any(abs(epo_y - top_y) <= 45 for epo_y in epo_ys)
    name_lines = [line_text for _y, font_size, line_text in card_lines if font_size == 159]
    body_lines = [line_text for _y, font_size, line_text in card_lines if font_size == 160]
    facility_name = " ".join(name_lines).strip()
    phone = ""
    if body_lines and _PHONE_RE.fullmatch(body_lines[-1]):
        phone = format_phone(body_lines.pop())
    csz_index = next(
        (idx for idx in range(len(body_lines) - 1, -1, -1) if _CITY_STATE_ZIP_RE.fullmatch(body_lines[idx])),
        None,
    )
    if not facility_name or csz_index is None:
        return None
    csz_matched = _CITY_STATE_ZIP_RE.fullmatch(body_lines[csz_index])
    assert csz_matched is not None
    street_address = " ".join(body_lines[:csz_index]).strip()
    return ParkviewFacilityEntry(
        category=specialty,
        name=" ".join(facility_name.split()),
        street_address=" ".join(street_address.split()),
        city=csz_matched.group(1).strip(),
        state=csz_matched.group(2).upper(),
        postal_code=normalize_postal_code(csz_matched.group(3)),
        phone=phone,
        is_epo_facility=is_epo,
        is_hospital_section=False,
    )


def _parse_specialty_facility_page(
    spans: list[PdfTextSpan],
    current_specialty: str,
    facilities: list[ParkviewFacilityEntry],
) -> str:
    bands, next_specialty = _heading_bands(spans, current_specialty, footer_y=14700)
    col_bounds = ((0, 4000), (4000, 7700), (7700, 12000))
    for specialty, y_start, y_end in bands:
        for col_min, col_max in col_bounds:
            col_spans = [
                span
                for span in spans
                if y_start <= span.y < y_end and col_min <= span.x < col_max and span.font_size in (141, 159, 160)
            ]
            epo_ys = [span.y for span in col_spans if "* >" in span.text]
            text_spans = [span for span in col_spans if "* >" not in span.text and span.font_size in (159, 160)]
            lines = _merge_lines_by_y(text_spans)
            cards: list[list[tuple[int, int, str]]] = []
            for line in lines:
                is_new_card = (
                    not cards or (line[1] == 159 and cards[-1][-1][1] == 160) or (line[0] - cards[-1][-1][0] > 300)
                )
                if is_new_card:
                    cards.append([line])
                else:
                    cards[-1].append(line)
            for card in cards:
                entry = _parse_specialty_facility_card(specialty, card, epo_ys)
                if entry is not None:
                    facilities.append(entry)
    return next_specialty


def _parse_abbreviation_page(spans: list[PdfTextSpan], specialty_by_code: dict[str, str]) -> None:
    grouped_by_cell: dict[tuple[int, int], list[tuple[int, str]]] = defaultdict(list)
    for span in spans:
        if span.font_size == 160:
            col_idx = 0 if span.x < 5000 else 1
            grouped_by_cell[(col_idx, span.y)].append((span.x, span.text))
    for cell_parts in grouped_by_cell.values():
        cell_parts.sort(key=lambda pair: pair[0])
        if len(cell_parts) >= 2:
            code = cell_parts[0][1].strip()
            description = " ".join(part.strip() for _x, part in cell_parts[1:] if part.strip())
            if code and description:
                specialty_by_code[code] = description


def _physician_location_from_row(
    row_spans: list[PdfTextSpan],
    clinician_name: str,
    specialty_codes: tuple[str, ...],
) -> ParkviewClinicianLocation | None:
    ordered = sorted(row_spans, key=lambda span: span.x)
    markers = "".join(span.text.strip() for span in ordered if span.x < 1050)
    practice = " ".join("".join(span.text for span in ordered if 1050 <= span.x < 4650).split())
    address = " ".join("".join(span.text for span in ordered if 4650 <= span.x < 7000).split())
    city = " ".join("".join(span.text for span in ordered if 7000 <= span.x < 8350).split())
    state = "".join(span.text for span in ordered if 8350 <= span.x < 8850).strip().upper()
    postal_code = normalize_postal_code("".join(span.text for span in ordered if 8850 <= span.x < 9550))
    county = " ".join("".join(span.text for span in ordered if 9550 <= span.x < 10500).split())
    phone = format_phone("".join(span.text for span in ordered if span.x >= 10500))
    if not address or not city or _STATE_RE.fullmatch(state) is None:
        return None
    return ParkviewClinicianLocation(
        clinician_name=clinician_name,
        specialty_codes=specialty_codes,
        practice_name=practice,
        street_address=address,
        city=city,
        state=state,
        postal_code=postal_code,
        county=county,
        phone=phone,
        is_not_accepting_new_patients="*" in markers,
        is_age_restricted="†" in markers,
        is_no_parkview_inpatient="Ø" in markers,
        is_primary_location="»" in markers,
    )


def _group_spans_by_y(band_spans: list[PdfTextSpan], *, y_tolerance: int = 35) -> list[list[PdfTextSpan]]:
    ordered = sorted(band_spans, key=lambda span: (span.y, span.x))
    grouped_lines: list[list[PdfTextSpan]] = []
    for span in ordered:
        if not grouped_lines or abs(span.y - grouped_lines[-1][0].y) > y_tolerance:
            grouped_lines.append([span])
        else:
            grouped_lines[-1].append(span)
    for line_spans in grouped_lines:
        line_spans.sort(key=lambda span: (span.x, span.y))
    return grouped_lines


def _physician_page_bands(stream_bytes: bytes, spans: list[PdfTextSpan]) -> list[list[PdfTextSpan]]:
    header_ys = [span.y for span in spans if span.font_size == 159 and span.text.strip() == "Name"]
    header_y = header_ys[0] if header_ys else 551
    rule_ys = sorted(
        {int(val) for val in _HORIZONTAL_RULE_RE.findall(stream_bytes) if header_y + 50 < int(val) < 14580}
    )
    body_spans = [span for span in spans if header_y + 30 < span.y < 14585]
    state_ys = sorted({span.y for span in body_spans if span.font_size == 176})
    cut_points = sorted(set(rule_ys + [y - 10 for y in state_ys] + [y + 30 for y in state_ys]))
    bands: list[list[PdfTextSpan]] = []
    prev_cut = header_y + 30
    for cut in [*cut_points, 14585]:
        band_spans = [span for span in body_spans if prev_cut <= span.y < cut]
        if band_spans:
            bands.append(band_spans)
        prev_cut = cut
    return bands


def _parse_physician_page(
    stream_bytes: bytes,
    spans: list[PdfTextSpan],
    active_clinician: tuple[str, tuple[str, ...]] | None,
    clinician_locations: list[ParkviewClinicianLocation],
    unnamed_locations: list[ParkviewClinicianLocation],
) -> tuple[str, tuple[str, ...]] | None:
    current_clinician = active_clinician
    for band in _physician_page_bands(stream_bytes, spans):
        if any(span.font_size == 176 for span in band):
            current_clinician = None
            continue
        grouped_lines = _group_spans_by_y(band)
        header_line_count = 0
        while header_line_count < len(grouped_lines) and any(
            span.font_name == "/d" and span.font_size == 141 for span in grouped_lines[header_line_count]
        ):
            header_line_count += 1
        if header_line_count > 0:
            header_spans = [
                span
                for line in grouped_lines[:header_line_count]
                for span in line
                if span.font_name == "/d" and span.font_size == 141
            ]
            name_str = " ".join(span.text.strip() for span in header_spans if span.x < 3500 and span.text.strip())
            spec_raw = " ".join(span.text.strip() for span in header_spans if span.x >= 3500 and span.text.strip())
            spec_codes = tuple(code.strip() for code in re.split(r"[,;/]+", spec_raw) if code.strip())
            current_clinician = (name_str, spec_codes)
            location_lines = grouped_lines[header_line_count:]
        else:
            location_lines = grouped_lines
        clinician_name = current_clinician[0] if current_clinician is not None else ""
        spec_codes = current_clinician[1] if current_clinician is not None else ()
        for line_spans in location_lines:
            location_entry = _physician_location_from_row(line_spans, clinician_name, spec_codes)
            if location_entry is None:
                continue
            if clinician_name:
                clinician_locations.append(location_entry)
            else:
                unnamed_locations.append(location_entry)
    return current_clinician


def _detect_section_transition(spans: list[PdfTextSpan], current_section: str) -> str:
    top_text = " ".join(span.text.strip() for span in spans[:20] if span.y < 2400)
    if _INDEX_SECTION_TITLE in top_text:
        return "stop"
    if _HOSPITAL_SECTION_TITLE in top_text:
        return "hospitals"
    if _FACILITY_SECTION_TITLE in top_text:
        return "facilities"
    if _ABBREV_SECTION_TITLE in top_text:
        return "abbreviations"
    if _PHYSICIAN_SECTION_TITLE in top_text:
        return "physicians"
    return current_section


def _parse_pdf_sections(
    reader: _PdfDocumentReader,
    page_nums: list[int],
) -> tuple[
    dict[str, str],
    list[ParkviewFacilityEntry],
    list[ParkviewFacilityEntry],
    list[ParkviewClinicianLocation],
    list[ParkviewClinicianLocation],
]:
    specialty_by_code: dict[str, str] = {}
    hospitals: list[ParkviewFacilityEntry] = []
    specialty_facilities: list[ParkviewFacilityEntry] = []
    clinician_locations: list[ParkviewClinicianLocation] = []
    unnamed_locations: list[ParkviewClinicianLocation] = []
    section = "preamble"
    hospital_category = ""
    facility_specialty = ""
    active_clinician: tuple[str, tuple[str, ...]] | None = None

    for page_num in page_nums:
        stream_bytes = reader.read_page_content(page_num)
        spans = extract_page_spans(stream_bytes) if stream_bytes else []
        if not spans:
            continue
        section = _detect_section_transition(spans, section)
        if section == "stop":
            break
        if section == "hospitals":
            hospital_category = _parse_hospital_page(spans, hospital_category, hospitals)
            continue
        if section == "facilities":
            facility_specialty = _parse_specialty_facility_page(spans, facility_specialty, specialty_facilities)
            continue
        if section == "abbreviations":
            _parse_abbreviation_page(spans, specialty_by_code)
            continue
        if section == "physicians":
            active_clinician = _parse_physician_page(
                stream_bytes, spans, active_clinician, clinician_locations, unnamed_locations
            )
    return specialty_by_code, hospitals, specialty_facilities, clinician_locations, unnamed_locations


def parse_directory_pdf(
    raw_bytes: bytes,
    *,
    min_states: int = MIN_EXPECTED_STATES,
) -> ParkviewParsedDirectory:
    """Parse all four structured sections of the Parkview Signature Care provider directory PDF."""
    require(
        type(raw_bytes) is bytes and 0 < len(raw_bytes) <= MAX_PDF_BYTES and raw_bytes.startswith(b"%PDF-"),
        "parkview_signature_care_directory_pdf_invalid",
    )
    reader = _PdfDocumentReader(raw_bytes)
    page_nums = reader.ordered_page_objects()
    require(len(page_nums) > 0, "parkview_signature_care_directory_pdf_empty")

    specialty_by_code, hospitals, specialty_facilities, clinician_locations, unnamed_locations = _parse_pdf_sections(
        reader, page_nums
    )
    distinct_states = sorted(
        {entry.state for entry in hospitals}
        | {entry.state for entry in specialty_facilities}
        | {entry.state for entry in clinician_locations}
        | {entry.state for entry in unnamed_locations}
    )
    distinct_clinicians = {entry.clinician_name.upper() for entry in clinician_locations}
    require(
        bool(hospitals) and bool(specialty_facilities) and bool(clinician_locations) and bool(specialty_by_code),
        "parkview_signature_care_directory_sections_incomplete",
    )
    require(len(distinct_states) >= min_states, "parkview_signature_care_directory_states_incomplete")

    return ParkviewParsedDirectory(
        specialty_by_code=specialty_by_code,
        hospitals=tuple(hospitals),
        specialty_facilities=tuple(specialty_facilities),
        clinician_locations=tuple(clinician_locations),
        unnamed_practice_locations=tuple(unnamed_locations),
        epo_hospital_count=sum(1 for entry in hospitals if entry.is_epo_facility),
        epo_facility_count=sum(1 for entry in specialty_facilities if entry.is_epo_facility),
        distinct_clinician_count=len(distinct_clinicians),
        distinct_states=tuple(distinct_states),
        page_count=len(page_nums),
    )
