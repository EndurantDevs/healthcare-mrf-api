# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Oregon Medical Board (OMB) physician profile importer."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from dataclasses import replace
from datetime import datetime
from typing import Any

import click
import pytest

import process
from api import control_imports, control_workers
from api.provider_profile import compose_provider_profile
from api.provider_profile_states import (
    OREGON_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import http_profile_acquisition as http_acq
from process import oregon_profile as or_profile
from process import source_profile_result_archive as archive
from process.http_profile_acquisition import (
    _RequestPacer,
    _TransientHttpProfileError,
    build_response_envelope,
)
from process.oregon_profile_parser import extract_or_form_fields, parse_or_profile_html
from process.oregon_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    OREGON_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    bind_oregon_provider,
    make_or_profile_fetcher,
    normalize_or_physician_license,
)
from process.oregon_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_SNAPSHOT_SHA = "e" * 64
SYNTHETIC_FORM_HTML = (
    '<!DOCTYPE html><html><body><form method="post" action="./Verification.aspx" id="aspnetForm">'
    '<input type="hidden" name="__VIEWSTATE" value="synthetic-vs" />'
    '<input type="hidden" name="__VIEWSTATEGENERATOR" value="SYNTH123" />'
    '<input type="hidden" name="__EVENTVALIDATION" value="synthetic-ev" />'
    '<input type="hidden" name="__EVENTTARGET" value="" />'
    '<input type="hidden" name="__EVENTARGUMENT" value="" />'
    '<input type="text" name="tbLicense" />'
    '<input type="submit" name="btnLicense" value="Search" />'
    "</form></body></html>"
)
SYNTHETIC_NOT_FOUND_HTML = (
    '<!DOCTYPE html><html><body><form method="post" action="./Verification.aspx">'
    '<div id="divErrLicSearch" class="alert alert-danger">No match Found</div>'
    "</form></body></html>"
)
SYNTHETIC_MODAL_HTML = (
    '<div id="ctl00_ContentPlaceHolder1_pnlMalpractice"><h3>Malpractice</h3></div>'
    '<div id="modBoardOrders" class="modal fade"><div class="modal-dialog"><div class="modal-body">'
    "<p>What are Board Actions? NOTICE OF PROPOSED DISCIPLINARY ACTION and FINAL ORDER examples.</p>"
    "</div></div></div>"
)


class _ChunkedContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def iter_chunked(self, _chunk_size: int) -> AsyncIterator[bytes]:
        for piece in self._chunks:
            yield piece


class _FakeHttpResponse:
    def __init__(
        self,
        status: int,
        url: str,
        body: bytes,
        *,
        content_type: str = "text/html; charset=utf-8",
        retry_after: str | None = None,
    ) -> None:
        self.status = status
        self.url = url
        self.headers = {"Content-Type": content_type}
        if retry_after is not None:
            self.headers["Retry-After"] = retry_after
        self.content = _ChunkedContent([body])

    async def __aenter__(self) -> _FakeHttpResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class _FakeOrSession:
    def __init__(
        self,
        get_responses: list[_FakeHttpResponse],
        post_responses: list[_FakeHttpResponse],
    ) -> None:
        self._get_responses = list(get_responses)
        self._post_responses = list(post_responses)
        self.get_urls: list[str] = []
        self.posted_forms: list[dict[str, str]] = []

    def get(self, url: str) -> _FakeHttpResponse:
        self.get_urls.append(url)
        return self._get_responses.pop(0)

    def post(self, _url: str, *, data: dict[str, str]) -> _FakeHttpResponse:
        self.posted_forms.append(dict(data))
        return self._post_responses.pop(0)

    async def __aenter__(self) -> _FakeOrSession:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


def _synthetic_or_detail_html(
    *,
    licensee_name: str = "EXAMPLE, ALEX V., MD",
    license_number: str = "MD99901",
    license_type: str = "MD License",
    status: str = "Active",
    board_orders_html: str = (
        '<p><b><span id="ctl00_ContentPlaceHolder1_lblOrderStand">'
        "There are no current or prior Board actions or agreements on file for this licensee or registrant."
        "</span></b></p>"
    ),
    extra_license_html: str = "",
) -> str:
    return (
        "<!DOCTYPE html><html><body>"
        f'<span id="ctl00_ContentPlaceHolder1_lblLicensee">{licensee_name}</span>'
        '<table id="ctl00_ContentPlaceHolder1_dtgLicense"><tr><td>'
        f'<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicType">{license_type}</span>'
        f'<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicNumber">{license_number}</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicIssued">06/15/2014</span>'
        f'<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicStatus">{status}</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicEff">06/15/2014</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicExp">12/31/2027</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl02_lblLicBasis">USMLE</span>'
        f"{extra_license_html}</td></tr></table>"
        '<div id="ctl00_ContentPlaceHolder1_divLicensee">'
        '<span id="ctl00_ContentPlaceHolder1_lblGender">Female</span>'
        '<span id="ctl00_ContentPlaceHolder1_lblLicSpecial">Internal Medicine</span>'
        '<div class="col-xs-12"><label>Languages <a href="#modLanguage"><span></span></a>:</label>'
        'English<span id="ctl00_ContentPlaceHolder1_Language1">, Spanish</span>'
        '<span id="ctl00_ContentPlaceHolder1_Language2">, French</span></div></div>'
        '<table id="ctl00_ContentPlaceHolder1_VerificationAddress">'
        "<tr><td><thead><th>Street</th><th>City, State Zip</th><th>County</th><th>Phone</th></thead></td></tr>"
        "<tr><td><tr><td>100 Synthetic Ave</td><td>Portland, OR 97201</td><td>Multnomah</td><td>503-555-0100</td></tr></td></tr>"
        "<tr><td><tr><td>PO Box 9900</td><td>Portland, OR 97201</td><td>Multnomah</td><td>503-555-0199</td></tr></td></tr>"
        "</table>"
        '<table id="ctl00_ContentPlaceHolder1_dtgEducation"><tr><td>'
        '<span id="ctl00_ContentPlaceHolder1_dtgEducation_ctl02_lblEdSchool">Synthetic Medical College</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgEducation_ctl02_lblEdLoc">Portland, OR</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgEducation_ctl02_lblEdGrad">05/20/2010</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgEducation_ctl02_lblDegEarned">MD</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgEducation_ctl03_lblEdSchool">Unknown</span>'
        "</td></tr></table>"
        '<table id="ctl00_ContentPlaceHolder1_dtgPostGrad"><tr><td>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradType">Residency</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradname">Synthetic Teaching Hospital</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradLoc">Portland, OR</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradFrom">07/2010</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradTo">06/2013</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgPostGrad_ctl02_lblGradSpec">Internal Medicine</span>'
        "</td></tr></table>"
        '<div class="well well-sm"><h3>Board Actions <a href="#modBoardOrders"></a></h3>'
        f'<div id="ctl00_ContentPlaceHolder1_divBoardOrders">{board_orders_html}</div>'
        "</div>"
        f"{SYNTHETIC_MODAL_HTML}</body></html>"
    )


def _or_candidate(**changes: Any) -> dict[str, Any]:
    base_by_field: dict[str, Any] = {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 1,
        "license_number": "MD00099901",
        "license_state": "OR",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "ALEX",
        "middle_name": "V",
        "last_name": "EXAMPLE",
        "suffix": "",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
    }
    return {**base_by_field, **changes}


def test_or_license_normalization() -> None:
    """Verify Oregon MD/DO zero-padding stripping and rejection of ambiguous bare numerics."""
    assert normalize_or_physician_license("MD00099901") == "MD99901"
    assert normalize_or_physician_license("DO00012345") == "DO12345"
    assert normalize_or_physician_license("OR MD-0099901") == "MD99901"
    assert normalize_or_physician_license("do 210000") == "DO210000"
    assert normalize_or_physician_license("99901") is None
    assert normalize_or_physician_license("MD00000") is None
    assert normalize_or_physician_license("PA12345") is None
    assert normalize_or_physician_license(None) is None


def test_or_parser_and_modal_isolation() -> None:
    """Verify rich OMB parsing, nested DataList tables, name handling, and modal isolation."""
    extra_lic = (
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl03_lblLicType">Limited License</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl03_lblLicNumber">LL12345</span>'
        '<span id="ctl00_ContentPlaceHolder1_dtgLicense_ctl03_lblLicStatus">Expired</span>'
    )
    parsed = parse_or_profile_html(
        _synthetic_or_detail_html(extra_license_html=extra_lic),
        target_license="MD99901",
    )
    assert parsed["found"] is True
    assert parsed["header"]["license_number"] == "MD99901"
    assert parsed["header"]["first_name"] == "ALEX"
    assert parsed["header"]["middle"] == "V"
    assert parsed["header"]["last_name"] == "EXAMPLE"
    assert parsed["header"]["gender"] == "Female"
    assert parsed["languages"] == ["English", "Spanish", "French"]
    assert len(parsed["locations"]) == 2
    assert parsed["education"] == [
        {
            "institution": "Synthetic Medical College",
            "location": "Portland, OR",
            "degree_date": "2010-05-20",
            "graduation_year": 2010,
            "degree": "MD",
        }
    ]
    assert parsed["training"][0]["institution"] == "Synthetic Teaching Hospital"
    assert parsed["training"][0]["program_type"] == "residency"
    assert parsed["training"][0]["start_date"] == "2010-07"
    assert parsed["training"][0]["completion_date"] == "2013-06"
    assert parsed["training"][0]["completion_year"] == 2013
    assert parsed["regulatory_actions"] == []

    compound = parse_or_profile_html(_synthetic_or_detail_html(licensee_name="NGUYEN DO, ALEX, MD"))
    assert compound["header"]["last_name"] == "NGUYEN DO"

    with pytest.raises(ValueError, match="oregon_profile_unrecognized_document"):
        parse_or_profile_html("<html><body>Maintenance in progress</body></html>")
    with pytest.raises(ValueError, match="oregon_profile_unrecognized_document"):
        extract_or_form_fields("<html><body>Maintenance in progress</body></html>")


def test_or_board_actions_and_suppression() -> None:
    """Verify real Board Actions stay withheld and inactive or empty statuses suppress public facts."""
    root_by_field = {"license_number": "MD99901", "candidates": [_or_candidate()]}
    action_html = _synthetic_or_detail_html(
        board_orders_html=(
            '<span id="ctl00_ContentPlaceHolder1_lblOrderStand">Orders on file</span>'
            "<table><tr><td>01/15/2024</td><td>Stipulated Order</td></tr></table>"
        )
    )
    envelope = build_response_envelope(
        config=OREGON_ACQUISITION_CONFIG,
        license_number="MD99901",
        source_url="https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=1",
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=action_html.encode("utf-8"),
    )
    _, facts = bind_oregon_provider(
        root_by_field,
        envelope,
        run_id="r" * 32,
        artifact_id="a" * 32,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        row_number=1,
    )
    reg_facts = [fact for fact in facts if fact["category"] == "regulatory_actions"]
    assert len(reg_facts) == 1
    assert reg_facts[0]["sensitive"] is True
    assert reg_facts[0]["public_default"] is False
    assert "Stipulated Order" in reg_facts[0]["display"]

    for suppressed_status in ("Inactive", "Revoked", ""):
        suppressed_env = build_response_envelope(
            config=OREGON_ACQUISITION_CONFIG,
            license_number="MD99901",
            source_url="https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=2",
            status=200,
            content_type="text/html; charset=utf-8",
            raw_bytes=_synthetic_or_detail_html(status=suppressed_status).encode("utf-8"),
        )
        _, suppressed_facts = bind_oregon_provider(
            root_by_field,
            suppressed_env,
            run_id="r" * 32,
            artifact_id="a" * 32,
            snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
            row_number=1,
        )
        assert [fact for fact in suppressed_facts if fact["public_default"]] == []


@pytest.mark.asyncio
async def test_or_fetcher_direct_multi_and_nf() -> None:
    """Verify Oregon fetcher handles direct redirect, cp1252, multi-match, not-found, and errors."""
    fetcher = make_or_profile_fetcher()
    root_by_field = {"license_number": "MD99901", "candidates": [_or_candidate()]}
    cp1252_html = _synthetic_or_detail_html(licensee_name="EXAMPLE, RENÉ V., MD").encode("cp1252")
    session_direct: Any = _FakeOrSession(
        get_responses=[_FakeHttpResponse(200, PORTAL_URL, b"\xef\xbb\xbf" + SYNTHETIC_FORM_HTML.encode("utf-8"))],
        post_responses=[
            _FakeHttpResponse(
                200,
                "https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=9001",
                cp1252_html,
            )
        ],
    )
    env_direct = await fetcher(session_direct, root_by_field)
    assert "RENÉ" in env_direct["body_text"]
    assert session_direct.posted_forms[0]["tbLicense"] == "MD99901"

    multi_html = (
        "<!DOCTYPE html><html><body><table>"
        '<tr><td><a href="VerificationDetails.aspx?EntityID=101">Other</a></td><td>MD99902</td></tr>'
        '<tr><td><a href="VerificationDetails.aspx?EntityID=102">Target</a></td><td>MD99901</td></tr>'
        "</table></body></html>"
    ).encode("utf-8")
    session_multi: Any = _FakeOrSession(
        get_responses=[
            _FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_FORM_HTML.encode("utf-8")),
            _FakeHttpResponse(
                200,
                "https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=102",
                _synthetic_or_detail_html().encode("utf-8"),
            ),
        ],
        post_responses=[_FakeHttpResponse(200, PORTAL_URL, multi_html)],
    )
    env_multi = await fetcher(session_multi, root_by_field)
    assert env_multi["source_url"].endswith("EntityID=102")

    session_nf: Any = _FakeOrSession(
        get_responses=[_FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_FORM_HTML.encode("utf-8"))],
        post_responses=[_FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_NOT_FOUND_HTML.encode("utf-8"))],
    )
    env_nf = await fetcher(session_nf, root_by_field)
    assert "<!-- or_profile_not_found -->" in env_nf["body_text"]

    session_nul: Any = _FakeOrSession(
        get_responses=[_FakeHttpResponse(200, PORTAL_URL, b"<html>\x00binary</html>")],
        post_responses=[],
    )
    with pytest.raises(ValueError, match="oregon_profile_unrecognized_document"):
        await fetcher(session_nul, root_by_field)

    session_429: Any = _FakeOrSession(
        get_responses=[_FakeHttpResponse(429, PORTAL_URL, b"", retry_after="5")],
        post_responses=[],
    )
    with pytest.raises(_TransientHttpProfileError) as exc_info:
        await fetcher(session_429, root_by_field)
    assert exc_info.value.retry_after_seconds == 5.0


@pytest.mark.asyncio
async def test_or_retry_recovery_on_throttle(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify polite OR pacing defaults and retry recovery on missing-VIEWSTATE shells and POST 404s."""
    assert OREGON_ACQUISITION_CONFIG.concurrency == 4
    assert OREGON_ACQUISITION_CONFIG.request_interval_seconds == 0.35
    assert OREGON_ACQUISITION_CONFIG.max_attempts == 5
    assert OREGON_ACQUISITION_CONFIG.retry_delays == (2.0, 6.0, 15.0, 30.0)

    throttle_shell = (
        b"<!DOCTYPE html><html><head><title>OMB - Applicant/Licensee Services</title></head><body>Busy</body></html>"
    )
    sessions: list[Any] = [
        _FakeOrSession(
            get_responses=[_FakeHttpResponse(200, PORTAL_URL, throttle_shell)],
            post_responses=[],
        ),
        _FakeOrSession(
            get_responses=[_FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_FORM_HTML.encode("utf-8"))],
            post_responses=[
                _FakeHttpResponse(
                    404,
                    "https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=9001",
                    b"<html><body>404 - File or directory not found.</body></html>",
                )
            ],
        ),
        _FakeOrSession(
            get_responses=[_FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_FORM_HTML.encode("utf-8"))],
            post_responses=[
                _FakeHttpResponse(
                    200,
                    "https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=9001",
                    _synthetic_or_detail_html().encode("utf-8"),
                )
            ],
        ),
    ]
    monkeypatch.setattr(http_acq, "create_http_session", lambda _cfg, _conc: sessions.pop(0))
    fast_config = replace(OREGON_ACQUISITION_CONFIG, request_interval_seconds=0.0, retry_delays=(0.0, 0.0, 0.0, 0.0))
    envelope = await http_acq._fetch_with_retries(
        None,
        {"license_number": "MD99901", "candidates": [_or_candidate()]},
        config=fast_config,
        fetcher=make_or_profile_fetcher(),
        pacer=_RequestPacer(0.0),
    )
    assert envelope["source_url"].endswith("EntityID=9001")
    assert sessions == []


@pytest.mark.asyncio
async def test_or_404_retry_boundaries() -> None:
    """Verify home GET 404 fails fast while multi-match detail GET 404 retries transiently."""
    fetcher = make_or_profile_fetcher()
    session_home_404: Any = _FakeOrSession(
        get_responses=[_FakeHttpResponse(404, PORTAL_URL, b"<html>Not Found</html>")],
        post_responses=[],
    )
    with pytest.raises(RuntimeError, match="oregon_profile_http_failure:404"):
        await fetcher(session_home_404, {"license_number": "MD99901", "candidates": [_or_candidate()]})

    multi_html = (
        "<!DOCTYPE html><html><body><table>"
        '<tr><td><a href="VerificationDetails.aspx?EntityID=102">Target</a></td><td>MD99901</td></tr>'
        "</table></body></html>"
    ).encode("utf-8")
    session_det_404: Any = _FakeOrSession(
        get_responses=[
            _FakeHttpResponse(200, PORTAL_URL, SYNTHETIC_FORM_HTML.encode("utf-8")),
            _FakeHttpResponse(
                404,
                "https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=102",
                b"",
            ),
        ],
        post_responses=[_FakeHttpResponse(200, PORTAL_URL, multi_html)],
    )
    with pytest.raises(_TransientHttpProfileError, match="oregon_profile_http_404"):
        await fetcher(session_det_404, {"license_number": "MD99901", "candidates": [_or_candidate()]})


def _or_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": OREGON_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "OR",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": OREGON_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 22),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "OR",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_or_bind_and_projection() -> None:
    """Verify Oregon fact emission and API state projection merge."""
    run_id = "r" * 32
    envelope = build_response_envelope(
        config=OREGON_ACQUISITION_CONFIG,
        license_number="MD99901",
        source_url="https://omb.oregon.gov/Clients/ORMB/Public/VerificationDetails.aspx?EntityID=1",
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=_synthetic_or_detail_html().encode("utf-8"),
    )
    source_record, facts = bind_oregon_provider(
        {"license_number": "MD99901", "candidates": [_or_candidate()]},
        envelope,
        run_id=run_id,
        artifact_id="a" * 32,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        row_number=1,
    )
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert source_record["match_status"] == "deterministic"
    edu_facts = [fact for fact in facts if fact["category"] == "education"]
    assert len(edu_facts) == 1
    assert edu_facts[0]["value_json"]["institution"] == "Synthetic Medical College"
    assert "school_name" not in edu_facts[0]["value_json"]
    loc_facts = [fact for fact in facts if fact["category"] == "locations"]
    assert len(loc_facts) == 1
    assert "PO Box" not in loc_facts[0]["display"]
    assert len([fact for fact in facts if fact["category"] == "languages"]) == 3
    state_proj = _state_projection(SYNTHETIC_NPI, _or_projection_rows(run_id, facts), source_key=OREGON_SOURCE_KEY)
    assert state_proj is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, state_proj)
    assert merged is not None
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["education"]["items"]) == 1
    assert len(composed["categories"]["training"]["items"]) == 1
    assert len(composed["categories"]["languages"]["items"]) == 3
    assert len(composed["categories"]["demographics"]["items"]) == 1
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_or_registry_wiring() -> None:
    """Verify Oregon control-plane, worker, lifecycle, archive, and CLI wiring."""
    assert OREGON_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "oregon-omb-profile" in control_imports._PROFILE_SOURCES
    assert "oregon-omb-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "oregon-omb-profile" in control_imports._CANCELABLE_IMPORTERS
    assert any(spec.queue == "arq:OregonOMBProfile" for spec in control_workers._START_WORKERS)
    assert process.OregonOMBProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.oregon_profile"] == "oregon-omb-profile"
    assert archive.SOURCES["oregon-omb-profile"] == ("oregon-omb", SCHEMA_VERSION, "OR")
    assert or_profile.oregon_omb_profile.callback is not None
    with pytest.raises(click.UsageError):
        or_profile.oregon_omb_profile.callback()
