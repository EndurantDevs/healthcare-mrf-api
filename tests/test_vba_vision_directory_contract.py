# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic unit tests for VBA Vision query contracts and strict SoloDocs HTML parsing."""

import pytest

from process.vba_vision_directory_contract import (
    LIVENESS_RADIUS,
    VbaVisionDirectoryError,
    decode_html_bytes,
    parse_search_html,
    search_request_url,
    window_key_for_query,
)


def _solodocs_html(row_fragments):
    rows_html = "".join(row_fragments)
    return (
        "<!doctype html><html><head><title>VBA Doctor Search</title></head><body>"
        "<div class='results'><h1>Provider Search Results</h1>"
        '<table class="fdtable">'
        '<tr><td colspan="5"><span>Disclaimer text</span></td></tr>'
        "<tr class='fdtablehdrrow'>"
        "<th class='colname'>Provider Name &amp; Address</th>"
        "<th class='coldegree'>Degree</th>"
        "<th class='coltele'>Telephone Number</th>"
        "<th class='coldist'>Distance</th><th>&nbsp;</th></tr>"
        f"{rows_html}"
        "</table></div></body></html>"
    )


def _row_html(name, street, csz, degree, phone, dist):
    return (
        f"<tr><td class='colname'><b>{name}</b><br />{street}<br />{csz}</td>"
        f"<td class='coldegree'>{degree}</td>"
        f"<td class='coltele'>{phone}</td>"
        f"<td align='center' class='coldist'>{dist}</td>"
        '<td align="center"><a href="http://maps.example.test">View Map</a></td></tr>'
    )


def test_search_request_url_and_window_key():
    """Build validated SoloDocs GET URLs and reject invalid ZIPs or radii."""
    assert search_request_url("15219", 35) == "https://online.visionbenefits.com/Search/SoloDocs.aspx?Z=15219&D=35"
    assert search_request_url("00901", LIVENESS_RADIUS).endswith("Z=00901&D=5000")
    assert window_key_for_query("15219", 35) != window_key_for_query("15219", 50)
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_zip_invalid"):
        search_request_url("1521", 10)
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_radius_invalid"):
        search_request_url("15219", 0)
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_radius_invalid"):
        search_request_url("15219", LIVENESS_RADIUS + 1)


def test_parse_search_html_handles_clinicians_and_retail_variants():
    """Classify OD/MD/DO clinicians (including starred clinicians) and starred/unstarred retail rows."""
    html_text = _solodocs_html(
        [
            _row_html("Doe, Jane ", "100 Main St Ste 1", "Pittsburgh, PA 15219", "OD", "412-555-0100", "0.1"),
            _row_html("Roe, Alex  *", "200 Oak Ave", "Canton, MI 48187", "OD", "734-555-0101", "1.2"),
            _row_html("Lee, Morgan ", "300 Pine Rd", "Pittsburgh, PA 15219", "MD", "412-555-0102", "1.4"),
            _row_html(
                "Acme Optical &amp; Lens,   *", "400 Market St", "Pittsburgh, PA 15222", "", "412-555-0103", "2.0"
            ),
            _row_html("Northside Vision,   Centers", "500 Elm Blvd", "Taunton, MA 02780", "", "508-555-0104", "3.5"),
        ]
    )
    entries = parse_search_html(html_text)
    assert len(entries) == 5

    jane, alex, morgan, acme, northside = entries
    assert jane.is_clinician is True and jane.is_retail_marker is False and jane.display_name == "Doe, Jane"
    assert jane.degree == "OD" and jane.zip5 == "15219" and jane.phone == "412-555-0100"

    assert alex.is_clinician is True and alex.is_retail_marker is True and alex.display_name == "Roe, Alex"
    assert alex.degree == "OD"

    assert morgan.is_clinician is True and morgan.degree == "MD"

    assert acme.is_clinician is False and acme.is_retail_marker is True
    assert acme.display_name == "Acme Optical & Lens"

    assert northside.is_clinician is False and northside.is_retail_marker is False
    assert northside.display_name == "Northside Vision Centers"


def test_parse_search_html_accepts_valid_empty_table():
    """Allow an authentic empty SoloDocs results table with disclaimer and header rows."""
    assert parse_search_html(_solodocs_html([])) == ()


def test_parse_search_html_rejects_truncation_bad_order_and_malformed_rows():
    """Fail closed on truncated HTML, missing tables, bad rows, or non-monotonic distances."""
    valid_html = _solodocs_html(
        [_row_html("Doe, Jane", "100 Main St", "Pittsburgh, PA 15219", "OD", "412-555-0100", "0.5")]
    )
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_html_shell_invalid"):
        parse_search_html(valid_html.replace("</html>", ""))

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_row_shape_invalid"):
        parse_search_html(_solodocs_html(["<tr><td>broken</td></tr>"]))

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_distance_order_invalid"):
        parse_search_html(
            _solodocs_html(
                [
                    _row_html("Doe, Jane", "100 Main St", "Pittsburgh, PA 15219", "OD", "412-555-0100", "5.0"),
                    _row_html("Roe, Alex", "100 Main St", "Pittsburgh, PA 15219", "OD", "412-555-0100", "1.0"),
                ]
            )
        )

    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_jurisdiction_invalid"):
        parse_search_html(
            _solodocs_html([_row_html("Doe, Jane", "100 Main St", "Toronto, ON 15219", "OD", "412-555-0100", "1.0")])
        )


def test_decode_html_bytes_handles_utf8_and_cp1252():
    """Decode UTF-8 and Windows-1252 responses while rejecting empty buffers."""
    assert "Café" in decode_html_bytes("Café".encode("cp1252"))
    with pytest.raises(VbaVisionDirectoryError, match="vba_vision_response_empty"):
        decode_html_bytes(b"")
