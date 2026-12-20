# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Regression tests for hostname boundary checks, COPY log redaction, and TLS floor."""

from __future__ import annotations

import importlib
import ssl
import urllib.request
from types import SimpleNamespace

import pytest

from process.ext import utils
from tests.ext_utils_import_coverage_support import (
    _Acquire,
    _CopyDriver,
    _fake_table,
    _InsertStatement,
)
from tests.snowflake_tls_test_support import local_connector_endpoint

discovery = importlib.import_module("process.mrf_source_discovery")
fhir_importer = importlib.import_module("process.provider_directory_fhir")


@pytest.mark.parametrize(
    ("raw_input", "expected_hostname"),
    [
        (None, ""),
        ("", ""),
        ("   ", ""),
        ("https://www.cigna.com/static/mrf/latest.json", "www.cigna.com"),
        ("https://WWW.CIGNA.COM:443/static/mrf/latest.json", "www.cigna.com"),
        ("https://cigna.com@evil.example/static/mrf/latest.json", "evil.example"),
        ("https://evil.example/cigna.com", "evil.example"),
        ("https://evil.example/?next=https://cigna.com", "evil.example"),
        ("//bcbsm.sapphiremrfhub.com/tocs/current/index", "bcbsm.sapphiremrfhub.com"),
        ("bcbsm.sapphiremrfhub.com", "bcbsm.sapphiremrfhub.com"),
        ("bcbsm.sapphiremrfhub.com:443", "bcbsm.sapphiremrfhub.com"),
        ("cigna.com.:443", "cigna.com"),
        ("cigna.com@evil.example", "evil.example"),
        ("cigna.com:pass@evil.example", ""),
        ("mailto:user@cigna.com", ""),
        ("javascript://cigna.com/%0aalert(1)", ""),
        ("evil.example/?next=https://cigna.com", ""),
        ("fixture.html", "fixture.html"),
        ("http://[invalid", ""),
    ],
)
def test_normalized_url_hostname_cases(raw_input, expected_hostname):
    assert utils.normalized_url_hostname(raw_input) == expected_hostname


@pytest.mark.parametrize(
    ("raw_input", "domains", "expected_match"),
    [
        ("cigna.com", ("cigna.com",), True),
        ("www.cigna.com:443", ("cigna.com",), True),
        ("www.health1.firsthealth.com", ("health1.aetna.com", "health1.firsthealth.com"), True),
        ("notcigna.com", ("cigna.com",), False),
        ("cigna.com.evil.example", ("cigna.com",), False),
        ("https://cigna.com@evil.example/static/mrf/a.json", ("cigna.com",), False),
        ("https://evil.example/cigna.com", ("cigna.com",), False),
        ("fixture.html", ("amerihealthcaritas.com",), False),
        ("", ("cigna.com",), False),
        ("cigna.com", ("", "."), False),
    ],
)
def test_is_matching_host_boundaries(raw_input, domains, expected_match):
    assert utils.is_matching_host(raw_input, *domains) is expected_match


@pytest.mark.parametrize(
    ("raw_input", "expected_match"),
    [
        ("https://bucket.s3.amazonaws.com/status.json", True),
        ("https://bucket.s3.amazonaws.com:443/status.json", True),
        ("https://@bucket.s3.amazonaws.com/status.json", False),
        ("https://acct:tok@bucket.s3.amazonaws.com/status.json", False),
        ("https://bucket.s3.amazonaws.com:99999/status.json", False),
        ("https://bucket.s3.amazonaws.com:badport/status.json", False),
        ("https://[invalid/status.json", False),
        ("ftp://bucket.s3.amazonaws.com/status.json", False),
        ("bucket.s3.amazonaws.com/status.json", False),
        ("", False),
    ],
)
def test_is_matching_host_clean_http(raw_input, expected_match):
    assert utils.is_matching_host(raw_input, "amazonaws.com", require_clean_http=True) is expected_match


@pytest.mark.asyncio
@pytest.mark.parametrize(("rewrite_flag", "expected_inserts"), [(True, 1), (False, 0)])
async def test_push_objects_redacts_copy_value_error(
    rewrite_flag,
    expected_inserts,
    monkeypatch,
    capsys,
):
    inserted_statements = []

    async def status(statement):
        inserted_statements.append(statement)

    row_sentinel = "ROW_PRIVATE_SENTINEL_9481"
    exc_sentinel = "EXC_PRIVATE_SENTINEL_7320"
    driver = _CopyDriver(ValueError(f"bad column value {exc_sentinel}"))
    fake_cls = SimpleNamespace(
        __tablename__="redacted_copy_table",
        __table__=_fake_table(),
        __table_args__=({"schema": "audit_schema"},),
        __my_index_elements__=["id"],
    )

    monkeypatch.setattr(utils.db, "acquire", lambda: _Acquire(driver))
    monkeypatch.setattr(utils.db, "insert", lambda _table: _InsertStatement(status))

    await utils.push_objects(
        [{"id": 1, "value": row_sentinel}, {"id": 2, "value": "second-row"}],
        fake_cls,
        rewrite=rewrite_flag,
    )

    captured_stdout = capsys.readouterr().out
    assert row_sentinel not in captured_stdout
    assert exc_sentinel not in captured_stdout
    assert "INPUT arr:" not in captured_stdout
    assert "redacted_copy_table" in captured_stdout
    assert "2 row(s)" in captured_stdout
    assert "ValueError" in captured_stdout
    assert len(inserted_statements) == expected_inserts


@pytest.mark.parametrize(
    ("url", "expected_platform"),
    [
        ("https://bcbsm.sapphiremrfhub.com:443/tocs/current/index", "sapphire"),
        ("https://notsapphiremrfhub.com/tocs/current/index", "custom"),
        ("https://sapphiremrfhub.com.evil.example/tocs/current/index", "custom"),
        ("https://www.lucenthealth.com/transparency-in-coverage", "html_mrf_with_healthcarebluebook"),
        ("https://notlucenthealth.com/transparency-in-coverage", "custom"),
        ("https://www.cigna.com/machine-readable-files", "cigna_static_mrf_lookup"),
        ("https://notcigna.com/machine-readable-files", "custom"),
        ("https://mrf.healthsparq.com:443/index", "healthsparq"),
        ("https://healthsparq.com.evil.example/index", "custom"),
        ("https://www.health1.firsthealth.com/index", "aetna_health1"),
        ("https://nothealth1.aetna.com/index", "custom"),
        ("https://mrfdata.hmhs.com/index", "highmark_hmhs"),
        ("https://mrfdata.hmhs.com.evil.example/index", "custom"),
        ("https://api.changehealthcare.com/index", "change_healthcare"),
        ("https://changehealthcare.com.evil.example/index", "custom"),
        ("https://bucket.s3.amazonaws.com/index", "s3"),
        ("https://bucket.s3.example.test/index", "s3"),
        ("https://notamazonaws.com/index", "custom"),
        ("https://evil.s3.@attacker.example/index", "custom"),
    ],
)
def test_mrf_discovery_host_classification_boundaries(url, expected_platform):
    assert discovery.classify_hosting_platform(url) == expected_platform


def test_mrf_discovery_helper_host_boundaries():
    html_doc = (
        '<a href="https://www.cms.gov/price-transparency/mrf/">CMS</a>'
        '<a href="https://notcms.gov/price-transparency/mrf/">NotCMS</a>'
    )
    discovered_urls = discovery._html_mrf_directory_urls(html_doc, base_url="https://payer.example/mrf")
    assert "https://notcms.gov/price-transparency/mrf/" in discovered_urls
    assert "https://www.cms.gov/price-transparency/mrf/" not in discovered_urls

    assert discovery._cmstic_brand_candidates_from_url("https://www.amerihealthnj.com:443/cmstic", {}) == [
        "ahnj",
        "ahnjhmo",
    ]
    assert discovery._cmstic_brand_candidates_from_url("https://amerihealthnj.com.evil.example/cmstic", {}) == []
    assert discovery._cmstic_brand_candidates_from_url("https://notibx.com/cmstic", {}) == []
    assert (
        discovery._cmstic_brand_candidates_from_url(
            "https://wibx.com/cmstic",
            {"default_brands_by_host": {"ibx.com": ["qcc"]}},
        )
        == []
    )

    assert discovery._is_html_mrf_toc_url("https://plan.sapphiremrfhub.com/tocs/current/x") is True
    assert discovery._is_html_mrf_toc_url("https://sapphiremrfhub.com.evil.example/tocs/current/x") is False
    assert discovery._is_direct_toc_url("https://plan.sapphiremrfhub.com/tocs/current/x") is True
    assert discovery._is_direct_toc_url("https://sapphiremrfhub.com.evil.example/tocs/current/x") is False

    script_text = (
        'var a = "https://bucket.s3.amazonaws.com/status.json";'
        'var b = "https://notamazonaws.com/status.json";'
        'var c = "https://amazonaws.com@evil.example/status.json";'
        'var d = "https://acct:tok@bucket.s3.amazonaws.com/status.json";'
        'var e = "https://@bucket.s3.amazonaws.com/status.json";'
        'var f = "https://bucket.s3.amazonaws.com:99999/status.json";'
        'var g = "https://[invalid/status.json";'
    )
    assert discovery._anthem_status_urls_from_script(script_text) == [
        "https://bucket.s3.amazonaws.com/status.json",
    ]


@pytest.mark.asyncio
async def test_uhc_blob_listing_optum_host_boundaries(monkeypatch):
    fetched_urls = []

    async def fake_fetch_json(listing_url, *, session=None, **_kwargs):
        del session
        fetched_urls.append(listing_url)
        return {"blobs": []}

    monkeypatch.setattr(discovery, "_fetch_json", fake_fetch_json)
    resolver_by_key = {
        "optum_path_templates": ["/optum-blobs"],
        "path_templates": ["/default-blobs"],
    }

    with pytest.raises(ValueError, match="no UHC blob index links found"):
        await discovery._resolve_uhc_blob_listing(
            {"payer_name": "Example"},
            "https://transparency-in-coverage.optum.com/",
            resolver_by_key,
            session=None,
        )
    with pytest.raises(ValueError, match="no UHC blob index links found"):
        await discovery._resolve_uhc_blob_listing(
            {"payer_name": "Example"},
            "https://optum.com.evil.example/",
            resolver_by_key,
            session=None,
        )

    assert fetched_urls == [
        "https://transparency-in-coverage.optum.com/optum-blobs",
        "https://optum.com.evil.example/default-blobs",
    ]


def test_amerihealth_override_host_boundaries():
    base_seed_by_field = {
        "org_name": "Example Health",
        "plan_name": "AmeriHealth Caritas Pennsylvania",
        "api_base": "https://api.example.test/fhir",
    }

    portal_match = fhir_importer._amerihealth_caritas_provider_directory_override(
        {**base_seed_by_field, "portal_url": "https://www.amerihealthcaritas.com/developers"}
    )
    assert portal_match is not None
    assert portal_match["api_base"] == "https://api-ext.amerihealthcaritas.com/0500/provider-api"

    source_match = fhir_importer._amerihealth_caritas_provider_directory_override(
        {**base_seed_by_field, "source_url": "https://docs.amerihealthcaritas.com:443/catalog"}
    )
    assert source_match is not None
    assert source_match["api_base"] == "https://api-ext.amerihealthcaritas.com/0500/provider-api"

    spoofed_portal = fhir_importer._amerihealth_caritas_provider_directory_override(
        {**base_seed_by_field, "portal_url": "https://evil.example/amerihealthcaritas.com"}
    )
    assert spoofed_portal is None

    spoofed_source = fhir_importer._amerihealth_caritas_provider_directory_override(
        {**base_seed_by_field, "source_url": "https://notamerihealthcaritas.com/catalog"}
    )
    assert spoofed_source is None


def test_local_connector_endpoint_serves_tls12_plus(tmp_path):
    with local_connector_endpoint(tmp_path, revocation="valid") as endpoint:
        assert endpoint.tls_minimum_version == ssl.TLSVersion.TLSv1_2
        client_context = ssl.create_default_context(cafile=str(endpoint.trust_file))
        client_context.verify_flags &= ~ssl.VERIFY_X509_STRICT
        client_context.minimum_version = ssl.TLSVersion.TLSv1_2
        request = urllib.request.Request(
            f"{endpoint.url}/session/v1/login-request",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, context=client_context, timeout=5) as response:
            assert response.status == 200
