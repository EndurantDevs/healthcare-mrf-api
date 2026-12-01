# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end capture, resume, and publisher integration tests for Principal Dental."""

from __future__ import annotations

import hashlib
import importlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import principal_directory_capture as principal_capture
from process import principal_directory_integration as principal_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.principal_directory_capture import PrincipalCaptureOptions, capture_principal_directory
from process.principal_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    PrincipalDirectoryError,
    request_key,
    request_signature,
)
from process.principal_directory_http import PrincipalWindowTimeout
from process.principal_directory_planner import ZipPoint
from tests.test_principal_directory_contract import (
    make_dso_card_html,
    make_individual_card_html,
    make_search_page_html,
)

directory = importlib.import_module("process.provider_directory_fhir")


class _StubHTTPClient:
    max_concurrency = 2
    pipeline_concurrency = 2

    def __init__(self, responder):
        self._responder = responder
        self.calls: list[tuple[str, int, int, int]] = []

    def transport_snapshot(self):
        return {"effective_limit": 2, "completed": len(self.calls)}

    async def wait(self, _seconds):
        return None

    async def post_search(self, zip_code, radius, *, pagenum=1, pagelimit=2000, can_shrink_on_timeout=False):
        self.calls.append((zip_code, radius, pagenum, pagelimit))
        html_text = self._responder(zip_code, radius, pagenum, pagelimit, can_shrink_on_timeout)
        raw_bytes = html_text.encode("utf-8")
        sig = request_signature(zip_code, radius, pagenum=pagenum, pagelimit=pagelimit)
        provenance_by_field = {
            "request_key": request_key(sig),
            "url": sig,
            "http_status": 200,
            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
            "byte_count": len(raw_bytes),
            "observed_at": datetime.now(UTC).isoformat(),
        }
        return html_text, raw_bytes, provenance_by_field


def _paginated_shrink_responder():
    card1 = make_individual_card_html(pfg_prov_id="1001", location_id="2001", npi="1000000004")
    card2 = make_dso_card_html(pfg_prov_id="1002", location_id="2002")
    timeout_by_flag = {"done": False}

    def _respond(zip_code, radius, pagenum, pagelimit, can_shrink):
        if zip_code == "99999":
            return make_search_page_html(
                [],
                zip_code="99999",
                miles=radius,
                pagenum=1,
                pagelimit=pagelimit,
                total_pages=0,
                max_cards=0,
                lat="25.799851",
                lng="-170.244131",
            )
        if zip_code in {"50309", "50310"} and radius > 25 and can_shrink and not timeout_by_flag["done"]:
            timeout_by_flag["done"] = True
            raise PrincipalWindowTimeout("principal_window_timeout_shrink")
        cards = [card1] if pagenum == 1 else [card2]
        return make_search_page_html(
            cards,
            zip_code=zip_code,
            miles=radius,
            pagenum=pagenum,
            pagelimit=pagelimit,
            total_pages=2,
            max_cards=2,
            lat="41.5887029",
            lng="-93.6277964",
        )

    return _respond


@pytest.mark.asyncio
async def test_capture_handles_pagination_timeout_shrink_midway_and_replay(tmp_path):
    """Verify multi-page capture, timeout shrink, Midway rejection, and zero-fetch replay."""
    points = (
        ZipPoint("50309", 41.5868, -93.6250, 1.5),
        ZipPoint("50310", 41.6150, -93.6650, 1.5),
        ZipPoint("99999", 60.0000, -150.0000, 2.0),
    )
    responder = _paginated_shrink_responder()
    options = PrincipalCaptureOptions(
        artifact_root=tmp_path,
        points=points,
        session=SimpleNamespace(),
        http_client_factory=lambda *_a, **_kw: _StubHTTPClient(responder),
        pagelimit=1,
        verification_count=1,
    )
    completed = await capture_principal_directory(root_run_id="run_principal_1", options=options)
    assert completed.proof["shrunk_windows"] == 1
    assert completed.proof["paginated_windows"] >= 1
    assert completed.proof["ungeocodable_zips_count"] == 1
    assert completed.proof["off_plan_verification"]["unseen_records"] == 0
    assert completed.resource_counts["Location"] == 2
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())

    replay_client = _StubHTTPClient(lambda *_a: (_ for _ in ()).throw(AssertionError("should not fetch")))
    replayed = await capture_principal_directory(
        root_run_id="run_principal_1",
        require_retained=True,
        options=PrincipalCaptureOptions(
            artifact_root=tmp_path,
            points=points,
            session=SimpleNamespace(),
            http_client_factory=lambda *_a, **_kw: replay_client,
            pagelimit=1,
            verification_count=1,
        ),
    )
    assert replayed.resource_counts == completed.resource_counts
    assert replay_client.calls == []


@pytest.mark.asyncio
async def test_capture_fails_closed_when_off_plan_verification_sees_missing_card(tmp_path):
    """Fail closed when off-plan verification discovers a card absent from capture."""
    points = (
        ZipPoint("50309", 41.5868, -93.6250, 1.0),
        ZipPoint("50310", 41.5900, -93.6260, 1.0),
    )
    card1 = make_individual_card_html(pfg_prov_id="1001", location_id="2001", npi="1000000004")
    unseen_card = make_individual_card_html(pfg_prov_id="9999", location_id="9999", npi="1000000020")

    def _respond(zip_code, radius, pagenum, pagelimit, _can_shrink):
        cards = [unseen_card] if radius == 1 else [card1]
        return make_search_page_html(
            cards,
            zip_code=zip_code,
            miles=radius,
            pagenum=pagenum,
            pagelimit=pagelimit,
            total_pages=1,
            max_cards=1,
            lat="41.5887029",
            lng="-93.6277964",
        )

    options = PrincipalCaptureOptions(
        artifact_root=tmp_path,
        points=points,
        session=SimpleNamespace(),
        http_client_factory=lambda *_a, **_kw: _StubHTTPClient(_respond),
        pagelimit=100,
        verification_count=1,
    )
    with pytest.raises(PrincipalDirectoryError, match="principal_off_plan_completeness_failed"):
        await capture_principal_directory(root_run_id="run_principal_fail", options=options)


def test_principal_directory_registration_and_catalog(monkeypatch):
    """Confirm registration, retry locator lookup, and route-gated catalog advertisement."""
    assert SOURCE_ID in source_selection.DIRECTORY_SOURCE_IDS
    assert TRANSPORT in source_selection.DIRECTORY_FETCH_MODES
    source_record = principal_directory.source_row("2026-12-01T00:00:00Z")
    assert principal_directory.is_source(source_record)
    assert source_selection.search_directory_adapter(source_record) is principal_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert source_selection.requested_directory_adapter([SOURCE_ID], None, None) is principal_directory

    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="run_parent_1",
    )
    assert failure_control.retry_locator(checkpoint) is principal_capture

    with pytest.raises(ValueError, match="principal_directory_single_source_required"):
        principal_directory.is_explicit_selection([SOURCE_ID, "other-source"])

    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", raising=False)
    assert not any(entry["entry_id"] == ENTRY_ID for entry in provider_directory_source_catalog()["items"])

    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
            "secret_name": "provider-directory-source-principal-dental-v1",
            "allow_retained_retries": True,
        }
    ]
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", json.dumps(routes))
    matches = [entry for entry in provider_directory_source_catalog()["items"] if entry["entry_id"] == ENTRY_ID]
    assert len(matches) == 1
    entry = matches[0]
    assert entry["source_ids"] == [SOURCE_ID]
    assert entry["owner_id"] == "principal"
    assert entry["canonical_base"] == ENDPOINT_SCOPE
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == list(RESOURCE_TYPES)


def _sample_completed_capture():
    sample_resources = [
        {
            "resourceType": "Location",
            "id": "principal-loc-145074",
            "address": {"line": ["100 Main St"], "city": "Des Moines", "state": "IA", "postalCode": "50309"},
        },
        {"resourceType": "Organization", "id": "principal-network-ppo", "name": "The Principal Plan Dental Network"},
        {
            "resourceType": "Practitioner",
            "id": "principal-npi-1000000004",
            "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1000000004"}],
        },
        {
            "resourceType": "PractitionerRole",
            "id": "principal-role-1",
            "practitioner": {"reference": "Practitioner/principal-npi-1000000004"},
            "location": [{"reference": "Location/principal-loc-145074"}],
        },
    ]
    counts_by_family = {
        "Location": 1,
        "Organization": 1,
        "OrganizationAffiliation": 0,
        "Practitioner": 1,
        "PractitionerRole": 1,
    }
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "resource_counts": counts_by_family,
        "uncovered_queryable_zips_count": 0,
        "capture_sha256": "c" * 64,
    }
    return SimpleNamespace(
        resource_counts=counts_by_family, proof=proof_map, iter_resources=lambda: iter(sample_resources)
    ), counts_by_family


@pytest.mark.asyncio
async def test_principal_integration_import_group(monkeypatch):
    """Stream verified M5 resources through principal_directory_integration.import_group."""
    completed, counts_by_family = _sample_completed_capture()

    async def _fake_capture(**_kwargs):
        return completed

    monkeypatch.setattr(principal_capture, "capture_principal_directory", _fake_capture)
    source_record = principal_directory.source_row("2026-12-01T00:00:00Z")
    source_record.update(
        {
            "_pagination_checkpoint_context": SimpleNamespace(
                acquisition_root_run_id="run_root_1", dataset_id="dataset_1", retry_of_run_id=None
            ),
            "_endpoint_dataset_id": "dataset_1",
            "_resource_hash_contract": "v1",
            "_semantic_projection_as_of": "2026-12-01",
        }
    )
    fake_scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    fake_dir = SimpleNamespace(
        db=None,
        source_proxy=SimpleNamespace(current_run=lambda: fake_scope),
        _credential_spec_for_source=lambda _rec: None,
        FHIRAcquisitionContext=directory.FHIRAcquisitionContext,
        parse_fhir_resource=directory.parse_fhir_resource,
    )
    persisted_by_model: dict = {}

    async def _persist(model, entries):
        persisted_by_model.setdefault(model, []).extend(entries)
        return len(entries)

    async def _cancel():
        return None

    (
        source_ids,
        diagnostics,
        written_by_family,
        errors,
        stats,
        _extra1,
        _extra2,
    ) = await principal_directory.import_group(
        fake_dir, source_record, run_id="run_1", persist=_persist, progress_callback=None, cancel_check=_cancel
    )
    assert source_ids == [SOURCE_ID]
    assert written_by_family == counts_by_family
    assert errors == {}
    assert diagnostics["Practitioner"]["complete"] is True
    assert stats["Practitioner"]["rows_fetched"] == 1
