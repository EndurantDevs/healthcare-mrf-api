# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Premera Blue Cross (Opala) provider directory acquisition."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import importlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from process import provider_directory_premera as premera
from process import provider_directory_premera_partition as premera_partition
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan

directory = importlib.import_module("process.provider_directory_fhir")

_SPECS_DIR = Path(__file__).resolve().parent.parent / "specs"


def _premera_source_record(dataset_id: str | None = "ds_premera_test") -> dict[str, Any]:
    record_by_field: dict[str, Any] = {
        "source_id": premera.SOURCE_ID,
        "org_name": "Premera Blue Cross",
        "plan_name": None,
        "api_base": premera.API_BASE,
        "canonical_api_base": premera.API_BASE,
        "source": premera.DOC_URL,
        "metadata_json": {
            "provider_directory_supported_resources": list(premera.RESOURCES),
            "provider_directory_expected_nonempty_resources": list(premera.EXPECTED_NONEMPTY_RESOURCES),
            "provider_directory_resource_page_count_caps": dict.fromkeys(premera.RESOURCES, premera.PAGE_COUNT),
            "provider_directory_acquisition_enabled": True,
        },
    }
    if dataset_id is not None:
        record_by_field["_endpoint_dataset_id"] = dataset_id
    return record_by_field


def test_premera_identity_and_spec_registration() -> None:
    supplemental_rows = json.loads((_SPECS_DIR / "provider_directory_supplemental_sources.json").read_text())
    premera_rows = [entry for entry in supplemental_rows if entry.get("id") == "premera-public-provider-directory"]
    assert len(premera_rows) == 1
    entry_by_field = premera_rows[0]
    assert entry_by_field["api_base"] == premera.API_BASE
    assert directory._stable_source_id(entry_by_field) == premera.SOURCE_ID

    manifest_by_field = json.loads((_SPECS_DIR / "provider_directory_endpoint_acquisition_manifest.json").read_text())
    manifest_entries = [entry for entry in manifest_by_field["entries"] if entry.get("entry_id") == premera.ENTRY_ID]
    assert len(manifest_entries) == 1
    assert manifest_entries[0]["source_ids"] == [premera.SOURCE_ID]
    assert manifest_entries[0]["canonical_base"] == premera.API_BASE
    assert manifest_entries[0]["resource_profile"] == "R8"
    assert premera.ENTRY_ID in manifest_by_field["support_documentation"]["entry_support"]

    profile_by_field = json.loads((_SPECS_DIR / "provider_directory_profile_sources.json").read_text())
    assert premera.ENTRY_ID in profile_by_field["entry_ids"]
    assert premera.SOURCE_ID in profile_by_field["source_ids"]

    verification_by_field = json.loads((_SPECS_DIR / "provider_directory_endpoint_verification.json").read_text())
    assert premera.ENTRY_ID in verification_by_field["entries"]


def test_source_selection_hooks_for_premera() -> None:
    source_record = _premera_source_record()
    assert source_selection.full_refresh_page_counts(directory)[premera.API_BASE] == 50
    timeouts_by_key = source_selection.resource_timeout_mins(directory)
    for resource_type in premera.RESOURCES:
        assert timeouts_by_key[(premera.API_BASE, resource_type)] == 60
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert premera.API_BASE in source_selection.BCBS_CHECKPOINT_API_BASES
    assert premera.request_concurrency(directory, [source_record]) >= premera.DEFAULT_CONCURRENCY + 4
    assert premera.is_partition_or_continuation_url(directory, f"{premera.API_BASE}/?q=CfDJ8abc") is True
    assert (
        premera.is_partition_or_continuation_url(
            directory, f"{premera.API_BASE}/Location?address-postalcode=98&_count=50&_skip=0"
        )
        is True
    )


def test_resolved_next_url_accepts_opala_q_and_same_collection_rejects_untrusted() -> None:
    current = f"{premera.API_BASE}/Organization?_count=50&_skip=0"
    opaque_next = f"{premera.API_BASE}/?q=CfDJ8LjzO31FTPZ7oJjS9LaN61test"
    assert premera.resolved_next_url(premera.API_BASE, current, opaque_next) == opaque_next
    assert source_selection.resolved_source_next_url(premera.API_BASE, current, opaque_next) == opaque_next
    assert (
        premera.resolved_next_url(premera.API_BASE, opaque_next, f"{premera.API_BASE}/?q=CfDJ8page3")
        == f"{premera.API_BASE}/?q=CfDJ8page3"
    )
    same_collection_skip = f"{premera.API_BASE}/Organization?_count=50&_skip=50"
    assert premera.resolved_next_url(premera.API_BASE, current, same_collection_skip) == same_collection_skip

    for bad_next in (
        "http://opala.tech/provdir/premera/v1/fhir-r4/?q=CfDJ8abc",
        "https://evil.example/provdir/premera/v1/fhir-r4/?q=CfDJ8abc",
        f"{premera.API_BASE}/?q=",
        f"{premera.API_BASE}/?q=CfDJ8abc&extra=1",
        f"{premera.API_BASE}/?q=CfDJ8abc#frag",
        f"{premera.API_BASE}/Location?_count=50&_skip=50",
        "https://user:pass@opala.tech/provdir/premera/v1/fhir-r4/?q=CfDJ8abc",
        f"{premera.API_BASE}/PractitionerRole?_count=50",
    ):
        with pytest.raises(ValueError, match="untrusted_premera_pagination_link"):
            premera.resolved_next_url(premera.API_BASE, current, bad_next)


def test_normalize_resource_and_url_rewrites_same_origin_references_without_mutating() -> None:
    raw_role_by_field: dict[str, Any] = {
        "resourceType": "PractitionerRole",
        "id": "role-1",
        "practitioner": {"reference": f"{premera.API_BASE}/Practitioner/prac-1"},
        "location": [
            {"reference": f"{premera.API_BASE}/Location/loc-1"},
            {"reference": "Location/loc-2"},
            {"reference": "https://other.example/fhir/Location/loc-3"},
        ],
        "healthcareService": [{"reference": f"{premera.API_BASE}/HealthcareService/hs-1"}],
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": f"{premera.API_BASE}/Organization/org-net-1"},
            }
        ],
    }
    original_copy = copy.deepcopy(raw_role_by_field)
    full_url = f"{premera.API_BASE}/PractitionerRole/role-1"

    normalized, returned_url = source_selection.normalize_resource_and_url(
        premera.SOURCE_ID, raw_role_by_field, full_url
    )
    assert raw_role_by_field == original_copy
    assert returned_url == full_url
    assert normalized["practitioner"]["reference"] == "Practitioner/prac-1"
    assert [entry["reference"] for entry in normalized["location"]] == [
        "Location/loc-1",
        "Location/loc-2",
        "https://other.example/fhir/Location/loc-3",
    ]
    assert normalized["healthcareService"][0]["reference"] == "HealthcareService/hs-1"
    assert normalized["extension"][0]["valueReference"]["reference"] == "Organization/org-net-1"

    unchanged, _ = premera.normalize_resource_and_url("pdfhir_other", raw_role_by_field, full_url)
    assert unchanged is raw_role_by_field


def test_count_url_omits_unsupported_total_parameter() -> None:
    # Opala answers _total=accurate with an error OperationOutcome entry, which fails the count probe.
    assert parse_qs(urlsplit(premera.build_count_url("Organization")).query) == {"_summary": ["count"]}
    assert parse_qs(urlsplit(premera.build_count_url("Location", postal_prefix="98")).query) == {
        "address-postalcode": ["98"],
        "_summary": ["count"],
    }


def test_partition_plan_builder_and_validator() -> None:
    parts = premera.build_offset_partitions(prefix="org", total=5_200, window_size=2_500)
    assert [(part["id"], part["st"], part["en"]) for part in parts] == [
        ("org:w0", 0, 2_500),
        ("org:w1", 2_500, 5_000),
        ("org:w2", 5_000, None),
    ]
    valid_plan_by_field = {
        "version": 1,
        "resource_type": "Organization",
        "page_count": 50,
        "mode": "offset_windows",
        "pre_total": 5_200,
        "partitions": parts,
    }
    assert premera.validate_partition_plan(valid_plan_by_field, "Organization", 50) == valid_plan_by_field

    with pytest.raises(ValueError, match="premera_partition_plan_invalid"):
        premera.validate_partition_plan({**valid_plan_by_field, "page_count": 100}, "Organization", 100)
    with pytest.raises(ValueError, match="premera_partition_plan_duplicate_ids"):
        premera.validate_partition_plan(
            {**valid_plan_by_field, "partitions": [parts[0], copy.deepcopy(parts[0])]}, "Organization", 50
        )


class _FakePremeraDirectory:
    """Minimal directory harness validating checkpoint kwargs, cancellation, and parsing."""

    db = object()
    RESOURCE_MODELS_BY_TYPE = directory.RESOURCE_MODELS_BY_TYPE
    RESOURCE_TYPES_BY_MODEL = directory.RESOURCE_TYPES_BY_MODEL
    FHIRAcquisitionContext = directory.FHIRAcquisitionContext

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.checkpoints: list[dict[str, Any]] = []
        self.cancel_calls: list[tuple[Any, Any]] = []
        self.should_cancel = False

    def _schema(self) -> str:
        return "fhir_premera_v1"

    def _canonical_base(self, base: str | None) -> str:
        return (base or "").strip().rstrip("/")

    def _clean_text(self, text: Any) -> str | None:
        return directory._clean_text(text)

    def _source_resource_page_count(self, _source: dict[str, Any], _rt: str, default: int) -> int:
        return min(default, premera.PAGE_COUNT)

    def is_source_storage_required(self) -> bool:
        return False

    def _is_resource_diagnostic_acquisition_complete(self, diagnostic: dict[str, Any]) -> bool:
        return bool(diagnostic.get("complete"))

    def _is_transient_source_fetch_failure(self, status: int | None, error: str | None) -> bool:
        return status in {429, 500, 502, 503, 504} or error in {"timeout", "connection_error"}

    def _source_retry_after_seconds(self, _bundle: dict[str, Any] | None, *, max_delay_seconds: float) -> float | None:
        return None

    def _bundle_entries(self, bundle: dict[str, Any]) -> list[dict[str, Any]]:
        entries = bundle.get("entry")
        return entries if isinstance(entries, list) else []

    def _next_link(self, bundle: dict[str, Any]) -> str | None:
        for link in bundle.get("link") or ():
            if isinstance(link, dict) and link.get("relation") == "next" and isinstance(link.get("url"), str):
                return link["url"]
        return None

    def _resolved_fhir_next_url(self, source_record: dict[str, Any], current_url: str, raw_next: str) -> str:
        api_base = self._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base"))
        return premera.resolved_next_url(api_base, current_url, raw_next)

    def _rest_bundle_acquisition(self, entry: dict[str, Any], page_url: str, source_record: dict[str, Any]) -> Any:
        return directory._rest_bundle_acquisition(entry, page_url, source_record)

    def _source_semantic_projection_as_of(self, source_record: dict[str, Any]) -> Any:
        return directory._source_semantic_projection_as_of(source_record)

    def parse_fhir_resource(
        self,
        source_id: str,
        raw_resource: dict[str, Any],
        *,
        resource_url: str | None,
        acquisition: Any,
        run_id: str | None,
        normalize_location_contacts: bool = False,
    ) -> tuple[type, dict[str, Any]] | None:
        return directory.parse_fhir_resource(
            source_id,
            raw_resource,
            resource_url=resource_url,
            acquisition=acquisition,
            run_id=run_id,
            normalize_location_contacts=normalize_location_contacts,
        )

    @contextlib.asynccontextmanager
    async def source_checkpoint_transaction(self, _db: Any, *, schema: str):
        yield schema

    async def _save_pagination_checkpoint(
        self,
        checkpoint_context: Any,
        resource_type: str,
        *,
        next_url: str | None,
        pages_processed: int,
        rows_processed: int,
        recent_url_hashes: list[str],
        completeness: dict[str, Any],
    ) -> None:
        self.checkpoints.append(
            {
                "resource_type": resource_type,
                "next_url": next_url,
                "pages_processed": pages_processed,
                "rows_processed": rows_processed,
                "recent_url_hashes": list(recent_url_hashes),
                "completeness": copy.deepcopy(completeness),
            }
        )

    async def _raise_if_resource_import_cancelled(self, cancel_ctx: Any, cancel_task: Any) -> None:
        self.cancel_calls.append((cancel_ctx, cancel_task))
        if self.should_cancel:
            raise asyncio.CancelledError("cancelled_by_test")

    async def _fetch_source_json(
        self, source_record: dict[str, Any], url: str, *, timeout: int
    ) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
        return await self._handler(source_record, url, timeout)


def _make_org(idx: int) -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": f"org-{idx:04d}",
        "active": True,
        "name": f"Clinic {idx}",
    }


def _make_loc(idx: int, postal: str) -> dict[str, Any]:
    return {
        "resourceType": "Location",
        "id": f"loc-{postal}-{idx:04d}",
        "status": "active",
        "name": f"Site {postal}-{idx}",
        "address": {"postalCode": postal, "state": "WA"},
        "managingOrganization": {"reference": f"{premera.API_BASE}/Organization/org-0000"},
    }


def _make_org_q_handler(all_orgs: list[dict[str, Any]], fetched_urls: list[str]) -> Any:
    q_tokens_by_token: dict[str, int] = {}

    async def handler(_source: dict[str, Any], url: str, _timeout: int):
        fetched_urls.append(url)
        qs = parse_qs(urlsplit(url).query)
        if qs.get("_summary") == ["count"]:
            return 200, {"resourceType": "Bundle", "type": "searchset", "total": len(all_orgs)}, None, 10
        offset = q_tokens_by_token[qs["q"][0]] if "q" in qs else int(qs.get("_skip", ["0"])[0])
        count = 50 if "q" in qs else int(qs.get("_count", ["50"])[0])
        slice_orgs = all_orgs[offset : offset + count]
        entries = [{"fullUrl": f"{premera.API_BASE}/Organization/{org['id']}", "resource": org} for org in slice_orgs]
        if offset == 0:
            entries.append({"resource": {"resourceType": "OperationOutcome", "issue": [{"severity": "warning"}]}})
        links: list[dict[str, str]] = [{"relation": "self", "url": url}]
        next_offset = offset + len(slice_orgs)
        if next_offset < len(all_orgs):
            token = f"CfDJ8tok_{next_offset}"
            q_tokens_by_token[token] = next_offset
            links.append({"relation": "next", "url": f"{premera.API_BASE}/?q={token}"})
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": entries, "link": links}, None, 15

    return handler


def test_partition_runner_follows_q_cursors_and_verifies_census(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    premera_partition.clear_runtimes()
    monkeypatch.setattr(premera, "DEFAULT_WINDOW_SIZE", 100)
    monkeypatch.setattr(premera, "PAGE_COUNT", 50)
    fetched_urls: list[str] = []
    fake_dir = _FakePremeraDirectory(_make_org_q_handler([_make_org(idx) for idx in range(130)], fetched_urls))

    async def persist_batch(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        return len(batch_rows)

    outcome = asyncio.run(
        premera_partition.maybe_fetch_resource_rows(
            fake_dir,
            source_record=_premera_source_record(),
            resource_type="Organization",
            model=directory.ProviderDirectoryOrganization,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_test_1"),
            checkpoint_start_url=f"{premera.API_BASE}/Organization",
            resume_state=None,
            page_count=50,
            timeout=60,
            deadline_at=None,
            run_id="run_test_1",
            row_batch_handler=persist_batch,
            retain_rows=True,
            cancel_ctx={"cancelled": False},
        )
    )
    assert outcome is not None
    assert outcome.complete is True
    assert outcome.error is None
    assert outcome.rows_fetched == 130
    assert outcome.rows_written == 130
    assert len({stored_row["resource_id"] for stored_row in outcome.rows}) == 130
    assert any("/?q=CfDJ8tok_" in url for url in fetched_urls)
    assert fake_dir.checkpoints[-1]["next_url"] is None
    assert fake_dir.checkpoints[-1]["recent_url_hashes"] == []
    assert fake_dir.checkpoints[-1]["completeness"][premera.PARTITION_PLAN_KEY]["post_total"] == 130
    assert len(fake_dir.cancel_calls) > 0


def test_location_adaptive_postal_prefix_planning_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    premera_partition.clear_runtimes()
    monkeypatch.setattr(premera, "LOCATION_POSTAL_PREFIX_CEILING", 25)
    monkeypatch.setattr(premera, "LOCATION_WINDOW_SIZE", 50)
    monkeypatch.setattr(premera, "PAGE_COUNT", 50)

    locs_by_prefix = {
        "980": [_make_loc(i, "98001") for i in range(20)],
        "981": [_make_loc(i, "98101") for i in range(10)],
        "S": [_make_loc(0, "S7K0A1")],
    }
    all_locs = [loc for bucket in locs_by_prefix.values() for loc in bucket]

    async def handler(_source: dict[str, Any], url: str, _timeout: int):
        qs = parse_qs(urlsplit(url).query)
        zp = qs.get("address-postalcode", [None])[0]
        matching = all_locs if zp is None else [loc for loc in all_locs if loc["address"]["postalCode"].startswith(zp)]
        if qs.get("_summary") == ["count"]:
            return 200, {"resourceType": "Bundle", "type": "searchset", "total": len(matching)}, None, 5
        offset = int(qs.get("_skip", ["0"])[0])
        count = int(qs.get("_count", ["50"])[0])
        slice_locs = matching[offset : offset + count]
        entries = [{"fullUrl": f"{premera.API_BASE}/Location/{loc['id']}", "resource": loc} for loc in slice_locs]
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": entries, "link": []}, None, 10

    fake_dir = _FakePremeraDirectory(handler)
    outcome = asyncio.run(
        premera_partition.maybe_fetch_resource_rows(
            fake_dir,
            source_record=_premera_source_record(),
            resource_type="Location",
            model=directory.ProviderDirectoryLocation,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_loc_1"),
            checkpoint_start_url=f"{premera.API_BASE}/Location",
            resume_state=None,
            page_count=50,
            timeout=60,
            deadline_at=None,
            run_id="run_loc_1",
            row_batch_handler=None,
            retain_rows=True,
        )
    )
    assert outcome is not None
    assert outcome.complete is True
    assert outcome.rows_fetched == 31
    plan = fake_dir.checkpoints[-1]["completeness"][premera.PARTITION_PLAN_KEY]
    assert plan["mode"] == "postal_prefix"
    assert sorted(part["zp"] for part in plan["partitions"]) == ["980", "981", "S"]
    assert all(stored_row["managing_organization_ref"] == "Organization/org-0000" for stored_row in outcome.rows)


def test_location_falls_back_to_offset_windows_when_postal_sum_mismatches(monkeypatch: pytest.MonkeyPatch) -> None:
    premera_partition.clear_runtimes()
    monkeypatch.setattr(premera, "LOCATION_WINDOW_SIZE", 50)
    all_locs = [_make_loc(0, "98001"), _make_loc(1, "-0000")]

    async def handler(_source: dict[str, Any], url: str, _timeout: int):
        parsed = urlsplit(url)
        qs = parse_qs(parsed.query)
        zp = qs.get("address-postalcode", [None])[0]
        matching = all_locs if zp is None else [loc for loc in all_locs if loc["address"]["postalCode"].startswith(zp)]
        if qs.get("_summary") == ["count"]:
            return 200, {"resourceType": "Bundle", "type": "searchset", "total": len(matching)}, None, 5
        entries = [{"fullUrl": f"{premera.API_BASE}/Location/{loc['id']}", "resource": loc} for loc in matching]
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": entries, "link": []}, None, 10

    fake_dir = _FakePremeraDirectory(handler)
    outcome = asyncio.run(
        premera_partition.maybe_fetch_resource_rows(
            fake_dir,
            source_record=_premera_source_record(),
            resource_type="Location",
            model=directory.ProviderDirectoryLocation,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_loc_fb"),
            checkpoint_start_url=f"{premera.API_BASE}/Location",
            resume_state=None,
            page_count=50,
            timeout=60,
            deadline_at=None,
            run_id="run_loc_fb",
            row_batch_handler=None,
            retain_rows=True,
        )
    )
    assert outcome is not None
    assert outcome.complete is True
    assert outcome.rows_fetched == 2
    plan = fake_dir.checkpoints[-1]["completeness"][premera.PARTITION_PLAN_KEY]
    assert plan["mode"] == "offset_windows"


def test_partition_runner_detects_census_drift_and_resume_reconstructs_skip(monkeypatch: pytest.MonkeyPatch) -> None:
    premera_partition.clear_runtimes()
    monkeypatch.setattr(premera, "DEFAULT_WINDOW_SIZE", 50)
    seen_urls: list[str] = []
    resume_plan_by_field = {
        "version": 1,
        "resource_type": "Practitioner",
        "page_count": 50,
        "mode": "offset_windows",
        "pre_total": 80,
        "partitions": [
            {"id": "pr:w0", "st": 0, "en": 50, "o": 50, "p": 1, "r": 50, "s": "c"},
            {"id": "pr:w1", "st": 50, "en": None, "o": 50, "p": 0, "r": 0, "s": "a"},
        ],
    }
    resume_state = SimpleNamespace(
        pages_processed=1, rows_processed=50, completeness={premera.PARTITION_PLAN_KEY: resume_plan_by_field}
    )

    async def handler(_source: dict[str, Any], url: str, _timeout: int):
        seen_urls.append(url)
        qs = parse_qs(urlsplit(url).query)
        if qs.get("_summary") == ["count"]:
            return 200, {"resourceType": "Bundle", "type": "searchset", "total": 80}, None, 5
        entries = [
            {
                "fullUrl": f"{premera.API_BASE}/Practitioner/p-{i}",
                "resource": {"resourceType": "Practitioner", "id": f"p-{i}", "active": True},
            }
            for i in range(50, 70)
        ]
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": entries, "link": []}, None, 10

    outcome = asyncio.run(
        premera_partition.maybe_fetch_resource_rows(
            _FakePremeraDirectory(handler),
            source_record=_premera_source_record(),
            resource_type="Practitioner",
            model=directory.ProviderDirectoryPractitioner,
            checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_drift"),
            checkpoint_start_url=f"{premera.API_BASE}/Practitioner",
            resume_state=resume_state,
            page_count=50,
            timeout=60,
            deadline_at=None,
            run_id="run_drift",
            row_batch_handler=None,
            retain_rows=True,
        )
    )
    assert outcome is not None
    assert outcome.complete is False
    assert outcome.error is not None and outcome.error.startswith("premera_census_incomplete:Practitioner:")
    assert any("_skip=50" in url for url in seen_urls)


def test_partition_runner_honors_dict_cancel_context() -> None:
    premera_partition.clear_runtimes()

    async def handler(_source: dict[str, Any], _url: str, _timeout: int):
        return 200, {"resourceType": "Bundle", "type": "searchset", "total": 10}, None, 5

    fake_dir = _FakePremeraDirectory(handler)
    fake_dir.should_cancel = True
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            premera_partition.maybe_fetch_resource_rows(
                fake_dir,
                source_record=_premera_source_record(),
                resource_type="Practitioner",
                model=directory.ProviderDirectoryPractitioner,
                checkpoint_context=SimpleNamespace(acquisition_root_run_id="run_cancel"),
                checkpoint_start_url=f"{premera.API_BASE}/Practitioner",
                resume_state=None,
                page_count=50,
                timeout=60,
                deadline_at=None,
                run_id="run_cancel",
                row_batch_handler=None,
                cancel_ctx={"cancelled": True},
            )
        )


def _closure_stored_rows_by_type() -> dict[str, list[dict[str, Any]]]:
    return {
        "Organization": [{"resource_id": "org-existing"}],
        "Location": [{"resource_id": "loc-1", "managing_organization_ref": "Organization/org-missing"}],
        "Practitioner": [],
        "HealthcareService": [
            {
                "resource_id": "hs-1",
                "provided_by_ref": f"{premera.API_BASE}/Organization/org-missing",
                "location_refs": ["Location/loc-1"],
            }
        ],
        "PractitionerRole": [
            {
                "resource_id": "role-1",
                "practitioner_ref": "Practitioner/prac-missing",
                "location_refs": ["Location/loc-1"],
                "healthcare_service_refs": ["HealthcareService/hs-1", "HealthcareService/hs-404"],
            }
        ],
    }


def test_close_references_fetches_missing_referenced_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    stored_by_type = _closure_stored_rows_by_type()

    async def fake_stored_rows(_dir: Any, _dataset_id: str, resource_type: str):
        for entry in stored_by_type.get(resource_type, ()):
            yield entry

    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)

    async def handler(_source: dict[str, Any], url: str, _timeout: int):
        if url.endswith("/Organization/org-missing"):
            return (
                200,
                {"resourceType": "Organization", "id": "org-missing", "active": True, "name": "Recovered"},
                None,
                10,
            )
        if url.endswith("/Practitioner/prac-missing"):
            return 200, {"resourceType": "Practitioner", "id": "prac-missing", "active": True}, None, 10
        if url.endswith("/HealthcareService/hs-404"):
            return 404, {"resourceType": "OperationOutcome"}, None, 10
        return 500, None, "unexpected", 10

    fake_dir = _FakePremeraDirectory(handler)
    monkeypatch.setattr(fake_dir, "is_source_storage_required", lambda: True)
    persisted_by_model: dict[type, list[dict[str, Any]]] = {}

    async def persist(model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_by_model.setdefault(model, []).extend(batch_rows)
        return len(batch_rows)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in premera.PARTITIONED_RESOURCES}
    count_by_type = {rt: len(stored_by_type[rt]) for rt in premera.PARTITIONED_RESOURCES}
    asyncio.run(
        uhc_scan.close_references(
            fake_dir,
            _premera_source_record("ds_premera_closure"),
            persist,
            diagnostics_by_type,
            count_by_type,
            timeout=60,
            run_id="run_close_1",
        )
    )
    assert count_by_type["Organization"] == 2
    assert count_by_type["Practitioner"] == 1
    assert count_by_type["HealthcareService"] == 1
    assert diagnostics_by_type["Organization"]["premera_reference_closure"] == {
        "missing_count": 1,
        "written_count": 1,
        "not_found_count": 0,
        "failed_count": 0,
    }
    assert diagnostics_by_type["HealthcareService"]["premera_reference_closure"]["not_found_count"] == 1
    assert diagnostics_by_type["HealthcareService"]["error"] is None


class _InFlightOrganizationHandler:
    """Serve Organization reads while recording how many overlap."""

    def __init__(self) -> None:
        self.in_flight = 0
        self.peak_in_flight = 0

    async def __call__(self, _source_record: dict[str, Any], url: str, _timeout: int):
        self.in_flight += 1
        self.peak_in_flight = max(self.peak_in_flight, self.in_flight)
        await asyncio.sleep(0)
        self.in_flight -= 1
        org_id = url.rsplit("/", 1)[-1]
        return 200, {"resourceType": "Organization", "id": org_id, "active": True, "name": org_id}, None, 1


def test_repair_missing_type_fetches_in_bounded_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(premera, "REPAIR_BATCH_SIZE", 2)
    handler = _InFlightOrganizationHandler()
    persisted_rows: list[dict[str, Any]] = []

    async def persist(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_rows.extend(batch_rows)
        return len(batch_rows)

    missing_ids = [f"org-{index}" for index in range(5)]
    written, not_found_ids, failed_ids = asyncio.run(
        premera._repair_missing_type(
            _FakePremeraDirectory(handler),
            _premera_source_record("ds_premera_batches"),
            persist,
            "Organization",
            missing_ids,
            timeout=60,
            run_id="run_batches",
        )
    )
    assert (written, not_found_ids, failed_ids) == (5, [], [])
    assert sorted(persisted_row["resource_id"] for persisted_row in persisted_rows) == missing_ids
    assert handler.peak_in_flight <= 2
