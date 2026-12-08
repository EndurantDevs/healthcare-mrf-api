# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the Parkview Signature Care contract and pure-Python PDF parser."""

from __future__ import annotations

import zlib

import pytest

from process import parkview_signature_care_directory_contract as contract
from process.parkview_signature_care_directory_contract import (
    ALLOWED_HOSTS,
    DEFAULT_PDF_URL,
    DIRECTORY_PAGE_URL,
    MAX_PAGE_TREE_DEPTH,
    ParkviewSignatureCareDirectoryError,
    PdfTextSpan,
    _merge_lines_by_y,
    decode_pdf_literal,
    extract_pdf_url_from_directory_html,
    format_phone,
    normalize_postal_code,
    parse_directory_pdf,
    validated_url,
)


def build_synthetic_pdf(page_streams: list[bytes], *, compress: bool = True) -> bytes:
    """Build a minimal valid PDF 1.4 document with standard xref and page tree."""
    objects: list[bytes] = []
    # 1: Catalog, 2: Pages, 3..: alternating Page and Content stream objects
    page_obj_nums = [3 + idx * 2 for idx in range(len(page_streams))]
    kids_ref = " ".join(f"{num} 0 R" for num in page_obj_nums).encode("ascii")
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(
        b"<< /Type /Pages /Kids [" + kids_ref + b"] /Count " + str(len(page_streams)).encode("ascii") + b" >>"
    )

    for idx, stream_bytes in enumerate(page_streams):
        content_num = 4 + idx * 2
        objects.append(f"<< /Type /Page /Parent 2 0 R /Contents [{content_num} 0 R] >>".encode("ascii"))
        if compress:
            encoded = zlib.compress(stream_bytes)
            header = f"<< /Filter /FlateDecode /Length {len(encoded)} >>\nstream\n".encode("ascii")
        else:
            encoded = stream_bytes
            header = f"<< /Length {len(encoded)} >>\nstream\n".encode("ascii")
        objects.append(header + encoded + b"\nendstream")

    chunks = [b"%PDF-1.4\n"]
    offsets: list[int] = [0]
    current_offset = len(chunks[0])
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(current_offset)
        entry = f"{obj_num} 0 obj\n".encode("ascii") + body + b"\nendobj\n"
        chunks.append(entry)
        current_offset += len(entry)

    xref_offset = current_offset
    xref_lines = [f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii")]
    for offset in offsets[1:]:
        xref_lines.append(f"{offset:010d} 00000 n \n".encode("ascii"))
    trailer = (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n").encode(
        "ascii"
    )
    return b"".join(chunks + xref_lines + [trailer])


_SAMPLE_HOSPITAL_PAGE = b"""0.05 0 0 -0.05 0 792 cm
BT
1 0 0 -1 5964 1088 Tm /9 268 Tf (Signature Care Participating Hospitals List) Tj
1 0 0 -1 840 2083 Tm /d 176 Tf (Hospital) Tj
1 0 0 -1 840 2781 Tm /e 160 Tf (Parkview Regional Medical Center) Tj
1 0 0 -1 360 2762 Tm /e 141 Tf (* >) Tj
1 0 0 -1 840 3021 Tm /e 160 Tf (11109 Parkview Plaza Dr) Tj
1 0 0 -1 840 3261 Tm /e 160 Tf (Fort Wayne, IN 46845) Tj
1 0 0 -1 840 3501 Tm /e 160 Tf (\\(260\\) 266-1000) Tj
1 0 0 -1 4512 2781 Tm /e 160 Tf (Akron General Medical Center) Tj
1 0 0 -1 4512 3021 Tm /e 160 Tf (1 Akron General Ave) Tj
1 0 0 -1 4512 3261 Tm /e 160 Tf (Akron, OH 44307) Tj
1 0 0 -1 4512 3501 Tm /e 160 Tf (\\(330\\) 344-6000) Tj
ET
"""

_SAMPLE_FACILITY_PAGE = b"""0.05 0 0 -0.05 0 792 cm
BT
1 0 0 -1 6196 1137 Tm /9 268 Tf (Signature Care Facilities by Specialty List) Tj
1 0 0 -1 840 2147 Tm /d 176 Tf (Urgent Care Center) Tj
1 0 0 -1 1040 2768 Tm /d 159 Tf (Parkview FirstCare Walk-In) Tj
1 0 0 -1 480 2750 Tm /d 141 Tf (* >) Tj
ET
q BT 1 0 0 -1 1040 3011 Tm /e 160 Tf (3909 New Vision Dr) Tj ET Q
q BT 1 0 0 -1 1040 3251 Tm /e 160 Tf (Fort Wayne, IN 46845) Tj ET Q
q BT 1 0 0 -1 1040 3486 Tm /e 160 Tf (\\(260\\) 425-5200) Tj ET Q
BT
1 0 0 -1 4712 2768 Tm /d 159 Tf (Ohio Urgent Clinic) Tj
ET
q BT 1 0 0 -1 4712 3011 Tm /e 160 Tf (500 Market St) Tj ET Q
q BT 1 0 0 -1 4712 3251 Tm /e 160 Tf (Toledo, OH 43604) Tj ET Q
q BT 1 0 0 -1 4712 3486 Tm /e 160 Tf (\\(419\\) 555-0199) Tj ET Q
"""

_SAMPLE_ABBREV_PAGE = b"""0.05 0 0 -0.05 0 792 cm
BT
1 0 0 -1 7293 1159 Tm /9 245 Tf (Specialty Abbreviations) Tj
1 0 0 -1 720 2010 Tm /d 176 Tf (Specialty) Tj
1 0 0 -1 1805 2010 Tm /d 176 Tf (Description) Tj
1 0 0 -1 720 2315 Tm /e 160 Tf (CARD) Tj
1 0 0 -1 1788 2315 Tm /e 160 Tf (Cardiovascular Disease) Tj
1 0 0 -1 720 2551 Tm /e 160 Tf (FMP) Tj
1 0 0 -1 1788 2551 Tm /e 160 Tf (Family Medicine) Tj
1 0 0 -1 6336 2315 Tm /e 160 Tf (NPR) Tj
1 0 0 -1 7404 2315 Tm /e 160 Tf (Nurse Practitioner) Tj
ET
"""

_SAMPLE_PHYSICIAN_PAGE = b"""0.05 0 0 -0.05 0 792 cm
870 1815 m 11670 1815 l S
870 2900 m 11670 2900 l S
870 3600 m 11670 3600 l S
870 4300 m 11670 4300 l S
BT
1 0 0 -1 5730 1028 Tm /9 268 Tf (Participating Physicians List by State) Tj
1 0 0 -1 870 1781 Tm /d 159 Tf (Name) Tj
1 0 0 -1 3660 1781 Tm /d 159 Tf (Specialty) Tj
1 0 0 -1 540 2093 Tm /d 176 Tf (Indiana) Tj
1 0 0 -1 885 2327 Tm /d 141 Tf (Smith, Jane A ) Tj
1 0 0 -1 3660 2327 Tm /d 141 Tf (CARD, FMP) Tj
1 0 0 -1 466 2549 Tm /e 141 Tf (*) Tj
1 0 0 -1 885 2556 Tm /9 139 Tf (\xbb) Tj
1 0 0 -1 1155 2566 Tm /e 141 Tf (Parkview Physicians ) Tj
1 0 0 -1 2200 2566 Tm /e 141 Tf (Group) Tj
1 0 0 -1 4725 2564 Tm /e 141 Tf (11108 Parkview Circle Dr) Tj
1 0 0 -1 7080 2564 Tm /e 141 Tf (Fort Wayne) Tj
1 0 0 -1 8447 2564 Tm /e 141 Tf (IN) Tj
1 0 0 -1 8925 2564 Tm /e 141 Tf (46845) Tj
1 0 0 -1 9615 2564 Tm /e 141 Tf (Allen) Tj
1 0 0 -1 10590 2566 Tm /e 141 Tf (\\(260\\) 266-) Tj
1 0 0 -1 11192 2566 Tm /e 141 Tf (5700) Tj
1 0 0 -1 1155 2805 Tm /e 141 Tf (Parkview Heart Institute) Tj
1 0 0 -1 4725 2803 Tm /e 141 Tf (11108 Parkview Circle Dr Ste 200) Tj
1 0 0 -1 7080 2803 Tm /e 141 Tf (Fort Wayne) Tj
1 0 0 -1 8447 2803 Tm /e 141 Tf (IN) Tj
1 0 0 -1 8925 2803 Tm /e 141 Tf (46845) Tj
1 0 0 -1 9615 2803 Tm /e 141 Tf (Allen) Tj
1 0 0 -1 10590 2805 Tm /e 141 Tf (\\(260\\) 266-5701) Tj
1 0 0 -1 885 3050 Tm /d 141 Tf (Longsurname, ) Tj
1 0 0 -1 885 3220 Tm /d 141 Tf (Christopher M ) Tj
1 0 0 -1 3660 3050 Tm /d 141 Tf (NPR) Tj
1 0 0 -1 740 3440 Tm /13 143 Tf (\x86) Tj
1 0 0 -1 1155 3450 Tm /e 141 Tf (Toledo Medical Group) Tj
1 0 0 -1 4725 3448 Tm /e 141 Tf (200 Summit St) Tj
1 0 0 -1 7080 3448 Tm /e 141 Tf (Toledo) Tj
1 0 0 -1 8420 3448 Tm /e 141 Tf (OH) Tj
1 0 0 -1 8925 3448 Tm /e 141 Tf (43604) Tj
1 0 0 -1 9615 3448 Tm /e 141 Tf (Lucas) Tj
1 0 0 -1 10590 3450 Tm /e 141 Tf (\\(419\\) 555-0100) Tj
1 0 0 -1 3660 3750 Tm /d 141 Tf (FMP) Tj
1 0 0 -1 1155 3990 Tm /e 141 Tf (The Cleveland Clinic Foundation) Tj
1 0 0 -1 4725 3988 Tm /e 141 Tf (9500 Euclid Ave) Tj
1 0 0 -1 7080 3988 Tm /e 141 Tf (Cleveland) Tj
1 0 0 -1 8420 3988 Tm /e 141 Tf (OH) Tj
1 0 0 -1 8925 3988 Tm /e 141 Tf (44195) Tj
1 0 0 -1 9615 3988 Tm /e 141 Tf (Cuyahoga) Tj
1 0 0 -1 10590 3990 Tm /e 141 Tf (\\(216\\) 444-2273) Tj
ET
"""

_SAMPLE_INDEX_PAGE = b"""0.05 0 0 -0.05 0 792 cm
870 1815 m 11670 1815 l S
870 2900 m 11670 2900 l S
BT
1 0 0 -1 5500 1028 Tm /9 268 Tf (Alphabetical Listing by Primary Specialty) Tj
1 0 0 -1 870 1781 Tm /d 159 Tf (Name) Tj
1 0 0 -1 885 2000 Tm /d 141 Tf (Ghost, Should Not Parse) Tj
1 0 0 -1 3660 2000 Tm /d 141 Tf (FMP) Tj
1 0 0 -1 1155 2300 Tm /e 141 Tf (Ghost Medical Group) Tj
1 0 0 -1 4725 2300 Tm /e 141 Tf (999 Ghost Rd) Tj
1 0 0 -1 7080 2300 Tm /e 141 Tf (Detroit) Tj
1 0 0 -1 8420 2300 Tm /e 141 Tf (MI) Tj
1 0 0 -1 8925 2300 Tm /e 141 Tf (48201) Tj
1 0 0 -1 9615 2300 Tm /e 141 Tf (Wayne) Tj
1 0 0 -1 10590 2300 Tm /e 141 Tf (\\(313\\) 555-0199) Tj
ET
"""


def sample_parkview_pdf_bytes() -> bytes:
    """Create a compact 5-page Parkview PDF exercising all 4 sections, markers, and index stop."""
    return build_synthetic_pdf(
        [
            _SAMPLE_HOSPITAL_PAGE,
            _SAMPLE_FACILITY_PAGE,
            _SAMPLE_ABBREV_PAGE,
            _SAMPLE_PHYSICIAN_PAGE,
            _SAMPLE_INDEX_PAGE,
        ],
        compress=True,
    )


def test_validated_url_and_html_pdf_link_extraction():
    assert validated_url(DIRECTORY_PAGE_URL) == DIRECTORY_PAGE_URL
    assert validated_url(DEFAULT_PDF_URL) == DEFAULT_PDF_URL
    for bad_url in (
        "",
        "http://www.parkview.com/provider-directory",
        "https://evil.example.com/SignatureCareProviderDirectory-pdf",
        "https://user:pass@parkviewhealth.bynder.com/asset/1/SignatureCareProviderDirectory-pdf",
        "https://parkviewhealth.bynder.com/asset/1/SignatureCareProviderDirectory-pdf#frag",
    ):
        with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_url_invalid"):
            validated_url(bad_url, allowed_hosts=ALLOWED_HOSTS)

    live_href = "https://parkviewhealth.bynder.com/asset/11111111-2222-3333-4444-555555555555/SignatureCareProviderDirectory-pdf"
    page_html = f'<html><body><a href="{live_href}">Download PDF</a></body></html>'
    assert extract_pdf_url_from_directory_html(page_html) == live_href

    fallback_html = "<html><body><p>Directory link rendered dynamically</p></body></html>"
    assert extract_pdf_url_from_directory_html(fallback_html) == DEFAULT_PDF_URL

    unapproved_html = (
        '<html><body><a href="https://evil.example.com/SignatureCareProviderDirectory.pdf">Bad</a></body></html>'
    )
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_url_invalid"):
        extract_pdf_url_from_directory_html(unapproved_html)


def _assemble_pdf_objects(objects: list[bytes], *, root_obj_num: int = 1) -> bytes:
    chunks = [b"%PDF-1.4\n"]
    offsets: list[int] = [0]
    current_offset = len(chunks[0])
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(current_offset)
        entry = f"{obj_num} 0 obj\n".encode("ascii") + body + b"\nendobj\n"
        chunks.append(entry)
        current_offset += len(entry)
    xref_offset = current_offset
    xref_lines = [f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii")]
    for offset in offsets[1:]:
        xref_lines.append(f"{offset:010d} 00000 n \n".encode("ascii"))
    trailer = (
        f"trailer\n<< /Size {len(objects) + 1} /Root {root_obj_num} 0 R >>\nstartxref\n{xref_offset}\n%%EOF\n"
    ).encode("ascii")
    return b"".join(chunks + xref_lines + [trailer])


def test_scalar_and_pdf_literal_helpers():
    assert normalize_postal_code("46845-1234") == "46845-1234"
    assert normalize_postal_code("46845") == "46845"
    assert format_phone("12602665700") == "(260) 266-5700"
    assert decode_pdf_literal(rb"\(260\) 266-5700 \273") == "(260) 266-5700 »"
    assert decode_pdf_literal(rb"\5a3") == "\x05a3"
    assert decode_pdf_literal(rb"\581") == "\x0581"
    assert decode_pdf_literal(rb"\53a") == "+a"
    assert decode_pdf_literal(rb"\538") == "+8"
    assert decode_pdf_literal(rb"\0053") == "\x053"
    assert decode_pdf_literal(rb"end\5") == "end\x05"


def test_merge_lines_by_y_sorts_fragments_by_x_within_baseline_row():
    spans = [
        PdfTextSpan(x=300, y=200, font_name="/e", font_size=160, text="Wayne"),
        PdfTextSpan(x=100, y=203, font_name="/e", font_size=160, text="Fort "),
        PdfTextSpan(x=100, y=250, font_name="/e", font_size=160, text="IN"),
    ]
    assert _merge_lines_by_y(spans) == [
        (200, 160, "Fort Wayne"),
        (250, 160, "IN"),
    ]


def test_bounded_decompression_rejects_oversized_stream_and_cumulative_budget(monkeypatch):
    monkeypatch.setattr(contract, "MAX_STREAM_DECODED_BYTES", 2048)
    bomb_pdf = build_synthetic_pdf([b"A" * 4096], compress=True)
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_too_large"):
        parse_directory_pdf(bomb_pdf)

    monkeypatch.setattr(contract, "MAX_STREAM_DECODED_BYTES", 2048)
    monkeypatch.setattr(contract, "MAX_TOTAL_DECODED_BYTES", 3000)
    multi_page_pdf = build_synthetic_pdf([b"A" * 1800, b"B" * 1800], compress=True)
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_too_large"):
        parse_directory_pdf(multi_page_pdf)


def test_page_tree_rejects_cycles_excessive_depth_and_unexpected_types():
    cyclic_pdf = _assemble_pdf_objects(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Pages /Kids [2 0 R] /Count 1 >>",
        ]
    )
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_invalid"):
        parse_directory_pdf(cyclic_pdf)

    deep_objects: list[bytes] = [b"<< /Type /Catalog /Pages 2 0 R >>"]
    chain_len = MAX_PAGE_TREE_DEPTH + 2
    for idx in range(chain_len):
        next_obj = idx + 3
        deep_objects.append(f"<< /Type /Pages /Kids [{next_obj} 0 R] /Count 1 >>".encode("ascii"))
    deep_objects.append(b"<< /Type /Page /Parent 2 0 R >>")
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_invalid"):
        parse_directory_pdf(_assemble_pdf_objects(deep_objects))

    bad_type_pdf = _assemble_pdf_objects(
        [
            b"<< /Type /Catalog /Pages 2 0 R >>",
            b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
            b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        ]
    )
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_invalid"):
        parse_directory_pdf(bad_type_pdf)


def test_parse_directory_pdf_extracts_all_four_sections_and_stops_before_index():
    parsed = parse_directory_pdf(sample_parkview_pdf_bytes(), min_states=2)

    assert parsed.page_count == 5
    assert parsed.specialty_by_code == {
        "CARD": "Cardiovascular Disease",
        "FMP": "Family Medicine",
        "NPR": "Nurse Practitioner",
    }
    assert len(parsed.hospitals) == 2
    assert parsed.epo_hospital_count == 1
    assert parsed.hospitals[0].name == "Parkview Regional Medical Center"
    assert parsed.hospitals[0].is_epo_facility is True
    assert parsed.hospitals[1].name == "Akron General Medical Center"
    assert parsed.hospitals[1].is_epo_facility is False

    assert len(parsed.specialty_facilities) == 2
    assert parsed.epo_facility_count == 1
    assert parsed.specialty_facilities[0].category == "Urgent Care Center"
    assert parsed.specialty_facilities[0].is_epo_facility is True
    assert parsed.specialty_facilities[1].is_epo_facility is False

    assert len(parsed.clinician_locations) == 3
    assert parsed.distinct_clinician_count == 2
    first_loc, second_loc, third_loc = parsed.clinician_locations
    assert first_loc.clinician_name == "Smith, Jane A"
    assert first_loc.specialty_codes == ("CARD", "FMP")
    assert first_loc.practice_name == "Parkview Physicians Group"
    assert first_loc.phone == "(260) 266-5700"
    assert first_loc.is_not_accepting_new_patients is True
    assert first_loc.is_primary_location is True

    assert second_loc.clinician_name == "Smith, Jane A"
    assert second_loc.practice_name == "Parkview Heart Institute"
    assert second_loc.is_not_accepting_new_patients is False

    assert third_loc.clinician_name == "Longsurname, Christopher M"
    assert third_loc.is_age_restricted is True
    assert third_loc.state == "OH"

    assert len(parsed.unnamed_practice_locations) == 1
    assert parsed.unnamed_practice_locations[0].practice_name == "The Cleveland Clinic Foundation"
    assert parsed.distinct_states == ("IN", "OH")


def test_parse_directory_pdf_fails_closed_on_invalid_or_incomplete_inputs():
    with pytest.raises(ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_pdf_invalid"):
        parse_directory_pdf(b"not a pdf")

    incomplete_pdf = build_synthetic_pdf([b"BT 1 0 0 -1 100 100 Tm /e 160 Tf (Empty) Tj ET"])
    with pytest.raises(
        ParkviewSignatureCareDirectoryError, match="parkview_signature_care_directory_sections_incomplete"
    ):
        parse_directory_pdf(incomplete_pdf)
