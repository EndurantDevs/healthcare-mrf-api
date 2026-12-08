# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, retry reuse, and publisher integration tests for Willamette Dental."""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process import willamette_dental_directory_capture as wd_capture
from process import willamette_dental_directory_integration as wd_directory
from process.willamette_dental_directory_capture import (
    WillametteCaptureOptions,
    capture_willamette_dental_directory,
)
from process.willamette_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    LOCATIONS_ROOT_URL,
    OFFICE_SITEMAP_URL,
    PROVIDER_SITEMAP_URL,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    WillametteDentalDirectoryError,
)

directory = importlib.import_module("process.provider_directory_fhir")

_SYNTHETIC_OFFICES = (
    ("101", "office-or", "Example OR", "100 Oak St, Portland, OR 97205", "Portland", "OR", "97205", -122.68, 45.52),
    (
        "202",
        "office-wa",
        "Example WA",
        "200 Pine St, Vancouver, WA 98665",
        "Vancouver",
        "WA",
        "98665",
        -122.66,
        45.68,
    ),
    ("303", "office-id", "Example ID", "300 Main St, Boise, ID 83702", "Boise", "ID", "83702", -116.20, 43.61),
)


def _synthetic_office_features() -> list[dict]:
    return [
        {
            "type": "Feature",
            "properties": {
                "id": int(oid),
                "name": name,
                "address": addr,
                "city": city,
                "state": st,
                "zip": zip5,
                "phone": "1.855.433.6825",
                "url": f"{ENDPOINT_SCOPE}/office/{slug}/",
            },
            "geometry": {"type": "Point", "coordinates": [lon, lat]},
        }
        for oid, slug, name, addr, city, st, zip5, lon, lat in _SYNTHETIC_OFFICES
    ]


def _build_synthetic_site() -> dict[str, str]:
    app_vars_map = {"app_offices": {"type": "FeatureCollection", "features": _synthetic_office_features()}}
    pages_by_url: dict[str, str] = {
        LOCATIONS_ROOT_URL: f"<html><body><script>var APPVars = {json.dumps(app_vars_map)};</script></body></html>",
        OFFICE_SITEMAP_URL: "<urlset>"
        + "".join(f"<url><loc>{ENDPOINT_SCOPE}/office/{slug}/</loc></url>" for _, slug, *_ in _SYNTHETIC_OFFICES)
        + "</urlset>",
        PROVIDER_SITEMAP_URL: "<urlset>"
        + f"<url><loc>{ENDPOINT_SCOPE}/provider/or-jane-doe/</loc></url>"
        + f"<url><loc>{ENDPOINT_SCOPE}/provider/wa-jane-doe/</loc></url>"
        + f"<url><loc>{ENDPOINT_SCOPE}/provider/id-alex-park/</loc></url>"
        + "</urlset>",
        f"{ENDPOINT_SCOPE}/office/office-or/": f"""
        <section id="office-providers"><div class="provider">
          <h3 class="provider__name"><a href="{ENDPOINT_SCOPE}/provider/or-jane-doe/">Jane Q Doe, DDS</a></h3>
          <div class="provider__job-title"><p>General Dentist</p></div>
          <div class="provider__ratings" data-id="1000000004"></div>
          <div class="provider__languages"><span>English</span></div>
        </div></section>""",
        f"{ENDPOINT_SCOPE}/office/office-wa/": f"""
        <section id="office-providers"><div class="provider">
          <h3 class="provider__name"><a href="{ENDPOINT_SCOPE}/provider/wa-jane-doe/">Jane Q Doe, DDS</a></h3>
          <div class="provider__job-title"><p>General Dentist</p></div>
          <div class="provider__ratings" data-id="1000000004"></div>
          <div class="provider__languages"><span>English, Spanish</span></div>
        </div></section>""",
        f"{ENDPOINT_SCOPE}/office/office-id/": f"""
        <section id="office-providers"><div class="provider">
          <h3 class="provider__name"><a href="{ENDPOINT_SCOPE}/provider/id-alex-park/">Alex Park, DMD</a></h3>
          <div class="provider__job-title"><p>Orthodontist</p></div>
        </div></section>""",
        f"{ENDPOINT_SCOPE}/provider/or-jane-doe/": (
            "<h2>Medicaid</h2><ul><li>Accepts Oregon Health Plan</li>"
            "<li>Open to New Pediatric and Adult Oregon Health Plan Patients</li></ul>"
            "<h2>Languages Spoken</h2><ul><li>English</li></ul>"
        ),
        f"{ENDPOINT_SCOPE}/provider/wa-jane-doe/": "<h2>Languages Spoken</h2><ul><li>Spanish</li></ul>",
        f"{ENDPOINT_SCOPE}/provider/id-alex-park/": "<h2>Languages Spoken</h2><ul><li>English</li></ul>",
    }
    return pages_by_url


class _StubHTTP:
    def __init__(self, pages_by_url: dict[str, str], *, fail_on_fetch: bool = False):
        self.pages_by_url = pages_by_url
        self.fail_on_fetch = fail_on_fetch
        self.origin_requests = 0

    async def fetch_text(self, url: str) -> str:
        if self.fail_on_fetch:
            raise AssertionError("retry_must_not_call_origin")
        self.origin_requests += 1
        return self.pages_by_url[url]


async def _stub_npi_resolver(roster_entries):
    resolved_entries = []
    for entry in roster_entries:
        if entry.publisher_npi:
            resolved_entries.append((entry.row_index, entry.publisher_npi, "tier_0_publisher_npi"))
        else:
            resolved_entries.append((entry.row_index, "1000000012", "tier_1a_address_key"))
    return resolved_entries


def _capture_options(artifact_root: Path, http_client: _StubHTTP, *, min_offices: int = 3) -> WillametteCaptureOptions:
    return WillametteCaptureOptions(
        artifact_root=artifact_root,
        http_client=http_client,
        npi_resolver=_stub_npi_resolver,
        min_offices=min_offices,
        min_providers=3,
        min_states=3,
    )


@pytest.mark.asyncio
async def test_capture_end_to_end_and_zero_fetch_retry(tmp_path: Path):
    artifact_root = tmp_path / "artifacts"
    http_client = _StubHTTP(_build_synthetic_site())
    completed = await capture_willamette_dental_directory(
        directory=directory,
        root_run_id="run_willamette_test_1",
        options=_capture_options(artifact_root, http_client),
    )
    assert http_client.origin_requests == 9
    assert completed.resource_counts == {
        "Location": 3,
        "Organization": 5,
        "OrganizationAffiliation": 3,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    streamed_resources = list(completed.iter_resources())
    assert len(streamed_resources) == sum(completed.resource_counts.values())

    retry_http = _StubHTTP({}, fail_on_fetch=True)
    retried = await capture_willamette_dental_directory(
        directory=directory,
        root_run_id="run_willamette_test_1",
        require_retained=True,
        options=_capture_options(artifact_root, retry_http),
    )
    assert retried.resource_counts == completed.resource_counts
    assert retry_http.origin_requests == 0

    (completed.path / "complete.json").unlink()
    renorm = await capture_willamette_dental_directory(
        directory=directory,
        root_run_id="run_willamette_test_1",
        require_retained=True,
        options=_capture_options(artifact_root, retry_http),
    )
    assert renorm.proof["retained_raw_reused"] is True
    assert renorm.proof["origin_requests"] == 0


@pytest.mark.asyncio
async def test_capture_fails_closed_when_incomplete(tmp_path: Path):
    http_client = _StubHTTP(_build_synthetic_site())
    with pytest.raises(WillametteDentalDirectoryError, match="willamette_dental_directory_incomplete_offices"):
        await capture_willamette_dental_directory(
            directory=directory,
            root_run_id="run_willamette_incomplete",
            options=_capture_options(tmp_path / "artifacts", http_client, min_offices=10),
        )


@pytest.mark.asyncio
async def test_import_group_persists_normalized_families(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    artifact_root = tmp_path / "artifacts"
    http_client = _StubHTTP(_build_synthetic_site())
    original_capture = wd_capture.capture_willamette_dental_directory

    async def _patched_capture(**kwargs):
        kwargs["options"] = _capture_options(artifact_root, http_client)
        return await original_capture(**kwargs)

    monkeypatch.setattr(wd_capture, "capture_willamette_dental_directory", _patched_capture)
    monkeypatch.setattr(wd_directory.source_policy, "is_source_storage_required", lambda: False)
    fake_scope = SimpleNamespace(enabled=lambda _src: False, credentials={}, expected_binding=None, bindings={})
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: fake_scope)

    source_record = wd_directory.source_row("2026-12-08T00:00:00Z")
    source_record["_endpoint_dataset_id"] = "ds-1"
    source_record["_resource_hash_contract"] = "sha256"
    source_record["_semantic_projection_as_of"] = "2026-12-08"
    source_record["_pagination_checkpoint_context"] = SimpleNamespace(
        acquisition_root_run_id="run_wd_int_1", dataset_id="ds-1", retry_of_run_id=None
    )

    persisted_by_model: dict[str, int] = {}

    async def _persist(model, candidate_entries):
        model_name = getattr(model, "__name__", str(model))
        persisted_by_model[model_name] = persisted_by_model.get(model_name, 0) + len(candidate_entries)
        return len(candidate_entries)

    async def _noop():
        return None

    source_ids, diagnostics, written, *_ = await wd_directory.import_group(
        directory,
        source_record,
        run_id="run_wd_int_1",
        persist=_persist,
        progress_callback=None,
        cancel_check=_noop,
    )
    assert source_ids == [SOURCE_ID]
    assert written == {
        "Location": 3,
        "Organization": 5,
        "OrganizationAffiliation": 3,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert all(diagnostics[family]["complete"] is True for family in RESOURCE_TYPES)
    assert sum(persisted_by_model.values()) == 16


def test_source_selection_failure_control_and_catalog_wiring(monkeypatch: pytest.MonkeyPatch):
    source_record = wd_directory.source_row("2026-12-08T00:00:00Z")
    assert source_selection.search_directory_adapter(source_record) is wd_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert wd_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }
    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="run_prev",
    )
    assert failure_control.retry_locator(checkpoint) is wd_capture

    monkeypatch.setattr(
        "api.provider_directory_sources.has_fresh_source_route",
        lambda sid, scope: sid == SOURCE_ID and scope == ENDPOINT_SCOPE,
    )
    catalog = provider_directory_source_catalog()
    wd_entries = [entry for entry in catalog["items"] if entry["entry_id"] == ENTRY_ID]
    assert len(wd_entries) == 1
    assert wd_entries[0]["source_ids"] == [SOURCE_ID]
    assert wd_entries[0]["canonical_base"] == ENDPOINT_SCOPE
    assert wd_entries[0]["resource_profile"] == "M5"
