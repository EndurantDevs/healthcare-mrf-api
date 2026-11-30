# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Davis Vision plan validation, envelope sanitization, and error boundaries."""

import json
import ssl
from types import SimpleNamespace

import pytest

from process.davis_vision_directory_capture import (
    _sanitize_envelope,
    _select_proxy_route,
    _validate_handoff_destination,
    load_plan,
)
from process.ext.source_http_proxy import SourceProxyError


def test_load_plan_validates_strictly(tmp_path):
    plan_file = tmp_path / "plan.json"
    valid_plan_by_field = {
        "version": 1,
        "detail_requests_per_second": 2,
        "detail_max_requests_per_second": 8,
        "max_concurrency": 4,
        "jurisdictions": ["WY", "NY"],
    }
    plan_file.write_text(json.dumps(valid_plan_by_field))
    loaded = load_plan(plan_file, tmp_path)
    assert loaded.detail_requests_per_second == 2.0
    assert loaded.detail_max_requests_per_second == 8.0
    assert loaded.jurisdictions == ("WY", "NY")
    assert loaded.off_plan_zip_sample_size == 60

    for bad_patch in (
        {"version": 2},
        {"detail_requests_per_second": 10, "detail_max_requests_per_second": 8},
        {"max_concurrency": 0},
        {"jurisdictions": ["XX"]},
        {"max_origin_requests": 1},
        {"max_origin_requests": 1 << 63},
        {"extra_key": 1},
    ):
        plan_file.write_text(json.dumps({**valid_plan_by_field, **bad_patch}))
        with pytest.raises(ValueError, match="davis_vision_directory_"):
            load_plan(plan_file, tmp_path)


def test_select_proxy_route_requires_verified_https_tls():
    tls_ctx = ssl.create_default_context()
    valid_route = SimpleNamespace(
        proxy_id="r1",
        request_options={"proxy": "https://proxy.example.test:443", "proxy_auth": object(), "ssl": tls_ctx},
    )
    assert (
        _select_proxy_route(SimpleNamespace(select_random_https=lambda *_: valid_route), "https://idoc.davisvision.com")
        is valid_route
    )

    bad_route = SimpleNamespace(
        proxy_id="r2",
        request_options={"proxy": "http://proxy.example.test:80", "proxy_auth": object(), "ssl": tls_ctx},
    )
    with pytest.raises(SourceProxyError, match="authenticated_proxy_required"):
        _select_proxy_route(SimpleNamespace(select_random_https=lambda *_: bad_route), "https://idoc.davisvision.com")


def test_sanitize_envelope_rejects_non_json_or_missing_data():
    with pytest.raises(SourceProxyError):
        _sanitize_envelope("search", b"<html>not json</html>")
    with pytest.raises(SourceProxyError):
        _sanitize_envelope("detail", json.dumps({"data": {"ProviderNumber": "1"}}).encode())
    mismatched = json.dumps({"data": {"ProviderNumber": "50001", "ProviderAssociateNumber": "002"}}).encode()
    with pytest.raises(SourceProxyError, match="detail_identity_mismatch"):
        _sanitize_envelope("detail", mismatched, expected={"ProviderNumber": "50001", "ProviderAssociateNumber": "001"})


def test_validate_handoff_destination_requires_same_origin():
    _validate_handoff_destination("https://idoc.davisvision.com/members/FindAProvider/Index")
    for bad_url in (
        "https://attacker.example.test/steal",
        "http://idoc.davisvision.com/members/FindAProvider/Index",
        "https://idoc.davisvision.com:8443/members/FindAProvider/Index",
        "https://user@idoc.davisvision.com/members/FindAProvider/Index",
    ):
        with pytest.raises(SourceProxyError, match="handoff_redirect_invalid"):
            _validate_handoff_destination(bad_url)
