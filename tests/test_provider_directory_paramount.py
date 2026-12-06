# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Paramount Health Care Aidbox FHIR Provider Directory support."""

from __future__ import annotations

import contextlib
import functools
import importlib
import inspect
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from process import provider_directory_paramount as paramount
from process import provider_directory_paramount_partition as paramount_partition
from process import provider_directory_source_selection as source_selection
from process import provider_directory_uhc_scan as uhc_scan

directory = importlib.import_module("process.provider_directory_fhir")
BASE = paramount.API_BASE
WATERMARK = "2026-08-07T06:22:50.956870Z"


@pytest.fixture(autouse=True)
def _reset_paramount_state():
    paramount.reset_network_index()
    paramount_partition.clear_runtimes()
    yield
    paramount.reset_network_index()
    paramount_partition.clear_runtimes()


@pytest.fixture
def carrier_source() -> dict[str, Any]:
    """Return a canonical Paramount source record fixture."""
    return {
        "source_id": paramount.SOURCE_ID,
        "api_base": BASE,
        "canonical_api_base": BASE,
        "org_name": "Paramount Health Care",
        "metadata_json": {
            "provider_directory_confirmed_base": BASE,
            "provider_directory_resource_fetch_order": list(paramount.RESOURCES),
            "provider_directory_resource_scan_concurrency": 1,
        },
    }


def test_source_identity_and_catalog_registration(carrier_source):
    """Verify canonical source ID, page count, timeout, and supplemental spec alignment."""
    root = Path(__file__).resolve().parents[1]
    supplemental = json.loads((root / "specs/provider_directory_supplemental_sources.json").read_text())
    entry = next(spec for spec in supplemental if spec.get("id") == "paramount-public-provider-directory")
    assert directory._stable_source_id(entry) == paramount.SOURCE_ID
    assert paramount.is_source(directory, carrier_source) is True
    assert source_selection.full_refresh_page_counts(directory)[BASE] == paramount.PAGE_COUNT
    assert source_selection.resource_timeout_mins(directory)[(BASE, "PractitionerRole")] == (
        paramount.REQUEST_TIMEOUT_SECONDS
    )
    assert BASE in source_selection.BCBS_CHECKPOINT_API_BASES
    assert source_selection.requires_verified_session(directory, carrier_source) is True
    assert paramount.request_concurrency(directory, [carrier_source]) == paramount.DEFAULT_CONCURRENCY
    assert "Endpoint" not in entry["metadata_json"]["provider_directory_supported_resources"]


def test_resolved_next_url_handles_relative_and_rejects_off_origin():
    """Resolve root-relative Aidbox next links strictly onto the canonical FHIR base."""
    resolved = source_selection.resolved_source_next_url(
        BASE,
        f"{BASE}/Organization?_count=5&page=1",
        "/fhir/Organization?_count=5&page=2",
    )
    assert resolved == f"{BASE}/Organization?_count=5&page=2"
    assert paramount.resolved_next_url(BASE, f"{BASE}/Location", f"{BASE}/Location?page=3") == f"{BASE}/Location?page=3"

    with pytest.raises(ValueError, match="paramount_next_url_outside_api_base"):
        paramount.resolved_next_url(BASE, f"{BASE}/Organization", "https://example.invalid/fhir/Organization?page=2")
    with pytest.raises(ValueError, match="paramount_next_url_outside_api_base"):
        paramount.resolved_next_url(BASE, f"{BASE}/Organization", "/admin/Organization?page=2")
    with pytest.raises(ValueError, match="paramount_next_url_empty"):
        paramount.resolved_next_url(BASE, f"{BASE}/Organization", "   ")


@pytest.mark.parametrize(
    ("plan_name", "expected_code"),
    [
        ("Medicaid OH", "medi"),
        ("Medicare PPO OH", "mediadv"),
        ("Medicare Medical Only HMO MI", "mediadv"),
        ("Medicare HMO POS OH", "mediadv"),
        ("Medicare Supplemental OH", "medisupp"),
        ("Medicare Supplemental Dental", "medisupp"),
        ("Exchange OH", "qhp"),
        ("Large Group HMO OH", "commhmo"),
        ("Self Funded POS OH", "commpos"),
    ],
)
def test_insurance_plan_product_type_normalization(plan_name, expected_code):
    """Correct uniform Aidbox medi InsurancePlan typing using official plan names."""
    raw_plan_by_field = {
        "resourceType": "InsurancePlan",
        "id": "plan-1",
        "name": plan_name,
        "status": "active",
        "type": [
            {
                "coding": [
                    {
                        "system": paramount.INSURANCE_PRODUCT_TYPE_SYSTEM,
                        "code": "medi",
                        "display": "Medicaid",
                    }
                ]
            }
        ],
    }
    normalized, normalized_url = source_selection.normalize_resource_and_url(
        paramount.SOURCE_ID,
        raw_plan_by_field,
        "/fhir/InsurancePlan/plan-1",
    )
    assert normalized_url == f"{BASE}/InsurancePlan/plan-1"
    assert normalized["type"][0]["coding"][0]["code"] == expected_code


def _sample_dual_tagged_org() -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": "group-org-1",
        "name": "Sample Regional Clinic",
        "active": True,
        "type": [
            {"coding": [{"system": paramount.ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Medicaid OH"}]},
            {"coding": [{"system": paramount.ORG_TYPE_SYSTEM, "code": "ntwk", "display": "Medicare Base Netwrk"}]},
            {"coding": [{"system": paramount.ORG_TYPE_SYSTEM, "code": "prvgrp", "display": "Provider Group"}]},
        ],
    }


def test_organization_dual_tag_separation_and_payer_typing():
    """Separate dual-tagged ntwk/prvgrp provider groups and type the Paramount payer organization."""
    payer_org_by_field = {
        "resourceType": "Organization",
        "id": paramount.PAYER_ORG_ID,
        "name": "Paramount",
        "active": True,
    }
    normalized_payer, _ = paramount.normalize_resource_and_url(paramount.SOURCE_ID, payer_org_by_field, None)
    assert normalized_payer["type"][0]["coding"][0]["code"] == "payer"

    normalized_group, _ = paramount.normalize_resource_and_url(paramount.SOURCE_ID, _sample_dual_tagged_org(), None)
    type_codes = [coding["code"] for entry in normalized_group["type"] for coding in entry["coding"]]
    assert type_codes == ["prvgrp"]
    tag_values = sorted(
        entry["value"]
        for entry in normalized_group["identifier"]
        if entry.get("system") == paramount.PARAMOUNT_ORG_NETWORK_TAG_SYSTEM
    )
    assert tag_values == ["Medicaid OH", "Medicare Base Netwrk"]


def test_affiliation_and_role_network_remapping_and_qualification_promotion():
    """Remap provider-group network refs to canonical plannet-Network IDs and promote NUCC qualifications."""
    paramount.normalize_resource_and_url(paramount.SOURCE_ID, _sample_dual_tagged_org(), None)
    affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "aff-1",
        "organization": {"reference": "Organization/parent-group-1"},
        "participatingOrganization": {"reference": "Organization/group-org-1"},
        "network": [{"reference": "Organization/group-org-1"}],
    }
    normalized_aff, _ = paramount.normalize_resource_and_url(paramount.SOURCE_ID, affiliation_by_field, None)
    assert [entry["reference"] for entry in normalized_aff["network"]] == [
        "Organization/paramount-network-medicaid-oh",
        "Organization/paramount-network-medicare-base-netwrk",
    ]

    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-1",
        "active": True,
        "organization": {"reference": "Organization/group-org-1"},
        "practitioner": {"reference": "Practitioner/prac-1"},
        "extension": [
            {
                "url": paramount.PLANNET_QUALIFICATION_URL,
                "extension": [
                    {
                        "url": "code",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": paramount.NUCC_TAXONOMY_SYSTEM,
                                    "code": "207Q00000X",
                                    "display": "Family Medicine",
                                }
                            ]
                        },
                    }
                ],
            }
        ],
    }
    normalized_role, _ = paramount.normalize_resource_and_url(paramount.SOURCE_ID, role_by_field, None)
    parsed_role = directory.parse_fhir_resource(paramount.SOURCE_ID, normalized_role)
    assert parsed_role is not None
    assert parsed_role[1]["network_refs"] == [
        "Organization/paramount-network-medicaid-oh",
        "Organization/paramount-network-medicare-base-netwrk",
    ]
    assert [coding["code"] for coding in parsed_role[1]["specialty_codes"]] == ["207Q00000X"]


@pytest.mark.asyncio
async def test_prepare_network_index_reloads_from_storage_and_closes_canonical_networks(monkeypatch, carrier_source):
    """Reload provider-group network tags from candidate storage and persist plannet-Network rows."""
    stored_orgs = [
        {
            "resource_id": "group-org-9",
            "active": True,
            "identifiers": [
                {"system": paramount.PARAMOUNT_ORG_NETWORK_TAG_SYSTEM, "value": "Medicaid OH"},
                {"system": paramount.PARAMOUNT_ORG_NETWORK_TAG_SYSTEM, "value": "Medicaid OH EyeQuest"},
            ],
        }
    ]

    async def fake_stored_rows(_directory, _dataset_id, _resource_type):
        for row_by_field in stored_orgs:
            yield row_by_field

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    _install_org_checkpoint_state(monkeypatch, directory.PAGINATION_CHECKPOINT_COMPLETE)
    carrier_source["_endpoint_dataset_id"] = "ds-paramount"

    blocked = await paramount.prepare_network_index(
        directory,
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=SimpleNamespace(dataset_id="ds-paramount"),
        resume_state=None,
    )
    assert blocked is None

    persisted_batches: list[tuple[type, list[dict[str, Any]]]] = []

    async def fake_persist(model, resource_rows):
        persisted_batches.append((model, resource_rows))
        return len(resource_rows)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in paramount.RESOURCES}
    counts_by_type = {rt: 1 for rt in paramount.RESOURCES}
    await uhc_scan.close_references(
        directory,
        carrier_source,
        fake_persist,
        diagnostics_by_type,
        counts_by_type,
        timeout=30,
        run_id="run-paramount",
    )
    assert len(persisted_batches) == 1
    assert persisted_batches[0][0] is directory.ProviderDirectoryOrganization
    persisted_ids = [org_row["resource_id"] for org_row in persisted_batches[0][1]]
    assert persisted_ids == [
        "paramount-network-medicaid-oh",
        "paramount-network-medicaid-oh-eyequest",
    ]
    assert diagnostics_by_type["Organization"]["paramount_networks"]["rows_written"] == 2
    assert counts_by_type["Organization"] == 3


def _install_org_checkpoint_state(monkeypatch, state: str | None) -> list[str]:
    requested_types: list[str] = []
    real_signature = inspect.signature(directory._fetch_pagination_checkpoint)

    async def fake_fetch_checkpoint(*args, **kwargs):
        real_signature.bind(*args, **kwargs)
        requested_types.append(args[1])
        return {} if state is None else {"state": state}

    monkeypatch.setattr(directory, "_fetch_pagination_checkpoint", fake_fetch_checkpoint)
    return requested_types


@pytest.mark.asyncio
@pytest.mark.parametrize("org_state", [None, "active"])
async def test_network_dependent_scans_wait_for_complete_organization_checkpoint(
    monkeypatch, carrier_source, org_state
):
    """Roles and affiliations stay retryable until every tagged provider group is stored."""
    requested_types = _install_org_checkpoint_state(monkeypatch, org_state)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    for resource_type in sorted(paramount.NETWORK_DEPENDENT_RESOURCES):
        blocked = await paramount.prepare_network_index(
            directory,
            source_record=carrier_source,
            resource_type=resource_type,
            model=directory.ProviderDirectoryPractitionerRole,
            checkpoint_context=SimpleNamespace(dataset_id="ds-paramount"),
            resume_state=None,
        )
        assert blocked is not None and blocked.complete is False
        assert blocked.error == paramount.NETWORK_INDEX_PREREQUISITE_ERROR
    assert requested_types == ["Organization", "Organization"]


def test_canonical_network_ids_keep_long_labels_distinct():
    """Labels sharing a long prefix keep distinct, deterministic, FHIR-length IDs."""
    east = paramount.canonical_network_id("Paramount Commercial Preferred Provider Network East")
    west = paramount.canonical_network_id("Paramount Commercial Preferred Provider Network West")
    assert east != west
    assert east == paramount.canonical_network_id("Paramount Commercial Preferred Provider Network East")
    assert max(len(east), len(west)) <= 64
    assert paramount.canonical_network_id("Medicaid OH") == "paramount-network-medicaid-oh"


def test_census_urls_are_proxy_rotation_eligible_but_endpoint_is_not():
    """Census and watermark requests rotate on a proxy 403; the unauthorized Endpoint collection does not."""
    assert paramount.is_partition_or_continuation_url(directory, f"{BASE}/Location?_count=1")
    assert paramount.is_partition_or_continuation_url(directory, f"{BASE}/Location?_sort=-_lastUpdated&_count=1")
    assert paramount.is_partition_or_continuation_url(
        directory, f"{BASE}/PractitionerRole?_lastUpdated=gt{WATERMARK}&_count=1"
    )
    assert not paramount.is_partition_or_continuation_url(directory, f"{BASE}/Endpoint?_count=1")


class _FakePartitionHarness:
    """In-memory stub harness matching ParamountPartitionRunner's directory boundaries."""

    def __init__(self, handler, *, cancel_error: BaseException | None = None) -> None:
        self.handler = handler
        self.cancel_error = cancel_error
        self.urls: list[str] = []
        self.saved: Any = None
        self.persisted_ids: list[str] = []
        self.cancel_checks: list[tuple[Any, Any]] = []
        self.changed_since = 0
        self.resets: list[str] = []
        self.context = SimpleNamespace(
            dataset_id="ds-paramount",
            endpoint_id="ep-paramount",
            acquisition_root_run_id="root-run-1",
            source_ids=(paramount.SOURCE_ID,),
        )

    async def fetch(self, *args, **kwargs):
        self._signatures["_fetch_source_json"].bind(*args, **kwargs)
        url = args[1]
        self.urls.append(url)
        query = parse_qs(urlsplit(url).query)
        if query.get("_sort") == ["-_lastUpdated"]:
            return _bundle_response([{"resourceType": "Location", "id": "newest", "meta": {"lastUpdated": WATERMARK}}])
        if "_lastUpdated" in query:
            assert query["_lastUpdated"] == [f"gt{WATERMARK}"]
            return _bundle_response([], total=self.changed_since)
        return self.handler(url)

    async def reset(self, *args, **kwargs):
        self._signatures["_reset_pagination_checkpoint"].bind(*args, **kwargs)
        self.resets.append(args[1])
        self.saved = None

    async def save(self, *args, **checkpoint_fields):
        self._signatures["_save_pagination_checkpoint"].bind(*args, **checkpoint_fields)
        next_url = checkpoint_fields["next_url"]
        self.saved = SimpleNamespace(
            next_url=next_url,
            pages_processed=checkpoint_fields["pages_processed"],
            rows_processed=checkpoint_fields["rows_processed"],
            recent_url_hashes=tuple(checkpoint_fields["recent_url_hashes"]),
            complete=next_url is None,
            completeness=checkpoint_fields.get("completeness"),
        )

    async def check_cancel(self, cancel_ctx, cancel_task):
        self.cancel_checks.append((cancel_ctx, cancel_task))
        if self.cancel_error is not None:
            raise self.cancel_error

    async def persist(self, _model, resource_rows):
        for resource_row in resource_rows:
            self.persisted_ids.append(resource_row["resource_id"])
        return len(resource_rows)

    def install(self, monkeypatch) -> None:
        self._signatures = {
            name: inspect.signature(getattr(directory, name))
            for name in ("_fetch_source_json", "_save_pagination_checkpoint", "_reset_pagination_checkpoint")
        }

        @contextlib.asynccontextmanager
        async def noop_tx(_db, schema=None):
            del schema
            yield

        monkeypatch.setattr(directory, "is_source_storage_required", lambda: False)
        monkeypatch.setattr(directory, "source_checkpoint_transaction", noop_tx)
        monkeypatch.setattr(directory, "_save_pagination_checkpoint", self.save)
        monkeypatch.setattr(directory, "_fetch_source_json", self.fetch)
        monkeypatch.setattr(directory, "_reset_pagination_checkpoint", self.reset)
        monkeypatch.setattr(directory, "_raise_if_resource_import_cancelled", self.check_cancel)
        monkeypatch.setattr(paramount_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))


def _bundle_response(
    resources: list[dict[str, Any]], *, total: int | None = None
) -> tuple[int, dict[str, Any], None, int]:
    body_by_field: dict[str, Any] = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": res} for res in resources],
    }
    if total is not None:
        body_by_field["total"] = total
    return 200, body_by_field, None, 10


@pytest.mark.asyncio
async def test_bidirectional_scan_bridges_live_growth_and_deduplicates(monkeypatch, carrier_source):
    """Bridge a midpoint gap caused by live growth, deduplicate overlapping rows and report timing snapshots."""
    monkeypatch.setattr(paramount, "BIDIRECTIONAL_MIN_PAGES", 2)
    monkeypatch.setattr(paramount, "MIDPOINT_OVERLAP_PAGES", 0)
    monkeypatch.setattr(paramount, "WINDOW_PAGES", 2)

    all_ids = [f"loc-{idx:03d}" for idx in range(12)]
    all_locations = [{"resourceType": "Location", "id": lid, "status": "active", "name": lid} for lid in all_ids]

    def handler(url: str):
        query = parse_qs(urlsplit(url).query)
        count = int(query["_count"][0])
        if "_sort" not in query:
            return _bundle_response(all_locations[:count], total=6)
        page = int(query["page"][0])
        ordered = all_locations if query["_sort"][0] == "_id" else list(reversed(all_locations))
        start = (page - 1) * count
        return _bundle_response(ordered[start : start + count])

    harness = _FakePartitionHarness(handler)
    harness.install(monkeypatch)
    active_group_by_field: dict[str, Any] = {}

    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-bridge",
        row_batch_handler=harness.persist,
        timing_progress_callback=functools.partial(
            directory._record_resource_group_fetch_timing, active_group_by_field, "Location"
        ),
    )
    assert outcome is not None and outcome.complete is True and outcome.error is None
    assert harness.saved is not None and harness.saved.complete is True
    assert sorted(harness.persisted_ids) == all_ids
    assert harness.saved.completeness[paramount.PARTITION_PLAN_KEY]["bridge_rounds"] >= 1
    timing = active_group_by_field["resource_fetch_timing"]["Location"]
    assert timing["fetch_mode"] == "checkpointed_paged"
    assert timing["partitions_completed"] == timing["partitions_total"] > 0
    assert timing["rows_written"] == len(all_ids)


@pytest.mark.asyncio
async def test_scan_fails_closed_when_collection_shrinks_during_scan(monkeypatch, carrier_source):
    """A deletion during an offset scan can shift a row past a page edge, so a moved count is not complete."""
    monkeypatch.setattr(paramount, "WINDOW_PAGES", 2)
    locations = [{"resourceType": "Location", "id": f"loc-{idx:02d}", "status": "active"} for idx in range(4)]
    census_totals = iter((4, 3))

    def handler(url: str):
        query = parse_qs(urlsplit(url).query)
        count = int(query["_count"][0])
        if "_sort" not in query:
            return _bundle_response(locations[:count], total=next(census_totals))
        start = (int(query["page"][0]) - 1) * count
        return _bundle_response(locations[start : start + count])

    harness = _FakePartitionHarness(handler)
    harness.install(monkeypatch)

    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-shrink",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is False
    assert outcome.error == "paramount_collection_changed_during_scan"
    assert outcome.fetch_diagnostic == {"check": "total", "planned_total": 4, "current_total": 3}
    assert harness.resets == ["Location"] and harness.saved is None


@pytest.mark.asyncio
async def test_scan_fails_closed_on_same_total_id_churn(monkeypatch, carrier_source):
    """A delete plus insert keeps every count but moves the change watermark, so the scan is not complete."""
    monkeypatch.setattr(paramount, "WINDOW_PAGES", 2)
    locations = [{"resourceType": "Location", "id": f"loc-{idx:02d}", "status": "active"} for idx in range(4)]

    def handler(url: str):
        query = parse_qs(urlsplit(url).query)
        count = int(query["_count"][0])
        if "_sort" not in query:
            return _bundle_response(locations[:count], total=4)
        start = (int(query["page"][0]) - 1) * count
        return _bundle_response(locations[start : start + count])

    harness = _FakePartitionHarness(handler)
    harness.changed_since = 1
    harness.install(monkeypatch)
    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-churn",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is False
    assert outcome.error == "paramount_collection_changed_during_scan"
    assert outcome.fetch_diagnostic == {"check": "watermark", "planned_watermark": WATERMARK, "changed_since": 1}
    assert harness.resets == ["Location"]


@pytest.mark.asyncio
async def test_census_without_total_fails_closed(monkeypatch, carrier_source):
    """A census bundle without an integer total is a failed census, never the page length."""
    harness = _FakePartitionHarness(lambda _url: _bundle_response([{"resourceType": "Location", "id": "loc-00"}]))
    harness.install(monkeypatch)
    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-no-total",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is False
    assert outcome.error == "paramount_census_total_missing"
    assert harness.persisted_ids == []


@pytest.mark.asyncio
async def test_resumed_finished_plan_rechecks_census_and_saves_terminal_checkpoint(monkeypatch, carrier_source):
    """A plan whose windows all finished before the terminal save completes through the same final census."""
    monkeypatch.setattr(paramount, "WINDOW_PAGES", 2)
    locations = [{"resourceType": "Location", "id": f"loc-{idx:02d}", "status": "active"} for idx in range(2)]
    parts, slice_meta = paramount.build_slice_partitions(
        slice_key="all", active_filter=None, expected_total=2, page_count=2
    )
    for part in parts:
        part["s"] = "c"
    plan_by_field = {
        "version": 1,
        "resource_type": "Location",
        "page_count": 2,
        "census_total": 2,
        "source_watermark": WATERMARK,
        "bridge_rounds": 0,
        "slices": {"all": slice_meta},
        "partitions": parts,
    }
    harness = _FakePartitionHarness(lambda _url: _bundle_response(locations[:1], total=2))
    harness.install(monkeypatch)
    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=SimpleNamespace(
            completeness={paramount.PARTITION_PLAN_KEY: plan_by_field}, pages_processed=1, rows_processed=2
        ),
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-resume",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is True and outcome.error is None
    assert harness.saved is not None and harness.saved.complete is True
    assert any("_lastUpdated=gt" in url for url in harness.urls)


@pytest.mark.asyncio
async def test_practitioner_role_active_split_covers_active_inactive_and_missing(monkeypatch, carrier_source):
    """Split large PractitionerRole scans across active=false, active=true, and active:missing."""
    monkeypatch.setattr(paramount, "BIDIRECTIONAL_MIN_PAGES", 1)
    monkeypatch.setattr(paramount, "WINDOW_PAGES", 2)

    true_roles = [{"resourceType": "PractitionerRole", "id": f"pr-t-{idx:02d}", "active": True} for idx in range(4)]
    false_roles = [{"resourceType": "PractitionerRole", "id": f"pr-f-{idx:02d}", "active": False} for idx in range(3)]
    missing_roles = [{"resourceType": "PractitionerRole", "id": "pr-m-00"}]
    all_roles = true_roles + false_roles + missing_roles

    def handler(url: str):
        query = parse_qs(urlsplit(url).query)
        count = int(query["_count"][0])
        if query.get("active:missing") == ["true"]:
            pool = missing_roles
        elif query.get("active") == ["false"]:
            pool = false_roles
        elif query.get("active") == ["true"]:
            pool = true_roles
        else:
            pool = all_roles
        if "_sort" not in query:
            return _bundle_response(pool[:count], total=len(pool))
        page = int(query["page"][0])
        ordered = sorted(pool, key=lambda entry: entry["id"], reverse=query["_sort"][0] == "-_id")
        start = (page - 1) * count
        return _bundle_response(ordered[start : start + count])

    harness = _FakePartitionHarness(handler)
    harness.install(monkeypatch)

    outcome = await paramount_partition.maybe_fetch_resource_rows(
        directory,
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/PractitionerRole?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-roles",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is True and outcome.error is None
    assert sorted(harness.persisted_ids) == sorted(role_entry["id"] for role_entry in all_roles)
    plan_by_field = harness.saved.completeness[paramount.PARTITION_PLAN_KEY]
    assert set(plan_by_field["slices"]) == {"active_false", "active_true", "active_missing"}


@pytest.mark.asyncio
async def test_partition_runner_propagates_dict_cancellation(monkeypatch, carrier_source):
    """Honor dict cancel_ctx/cancel_task via _raise_if_resource_import_cancelled."""
    harness = _FakePartitionHarness(
        lambda _url: _bundle_response([], total=0),
        cancel_error=directory.ImportCancelledError("cancelled"),
    )
    harness.install(monkeypatch)
    with pytest.raises(directory.ImportCancelledError, match="cancelled"):
        await paramount_partition.maybe_fetch_resource_rows(
            directory,
            source_record=carrier_source,
            resource_type="HealthcareService",
            model=directory.ProviderDirectoryHealthcareService,
            checkpoint_context=harness.context,
            checkpoint_start_url=f"{BASE}/HealthcareService?_count=2",
            resume_state=None,
            page_count=2,
            timeout=30,
            deadline_at=None,
            run_id="run-cancel",
            row_batch_handler=harness.persist,
            cancel_ctx={"run_id": "run-cancel"},
            cancel_task={"run_id": "run-cancel", "importer": "provider-directory-fhir"},
        )
    assert harness.cancel_checks == [
        ({"run_id": "run-cancel"}, {"run_id": "run-cancel", "importer": "provider-directory-fhir"})
    ]
    assert harness.urls == []


def test_compact_v2_fast_path_detection(monkeypatch, carrier_source):
    """Enable off-lock compact-v2 pre-preparation for deferred source-storage scan runners."""

    class _FakeScanRunner:
        options = SimpleNamespace(
            deferred_materialization=True,
            stale_cleanup=False,
            linked_resource_limit=0,
            scan_role_reverse_lookup_planned=False,
        )
        group_key = "grp-1"

        async def persist_batch(self, *_args, **_kwargs):
            return 0

        async def partial_progress(self, *_args, **_kwargs):
            return None

    harness = _FakePartitionHarness(lambda _url: _bundle_response([], total=0))
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        directory,
        "_endpoint_dataset_write_scope",
        lambda _src: SimpleNamespace(
            dataset_id="ds-paramount",
            resource_hash_contract="v2",
            semantic_projection_as_of="2026-12-05",
        ),
    )
    req = paramount_partition.ParamountPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=1000",
        resume_state=None,
        page_count=1000,
        timeout=90,
        deadline_at=None,
        run_id="run-fast",
        row_batch_handler=functools.partial(_FakeScanRunner().persist_batch),
    )
    fast_path = paramount_partition.detect_compact_v2_fast_path(directory, req)
    assert fast_path is not None and fast_path.dataset_id == "ds-paramount" and fast_path.endpoint_id == "ep-paramount"


@pytest.mark.asyncio
async def test_prepared_rows_already_committed_or_repeated_in_group_are_dropped(monkeypatch, carrier_source):
    """Overlapping windows can prepare one row twice off-lock; the locked write keeps exactly one copy."""

    def fake_prepare(_directory, _fast_path, model, resource_rows):
        return [paramount_partition.PreparedCompactChunk(model, list(resource_rows), None, ({}, b""))]

    monkeypatch.setattr(paramount_partition, "prepare_compact_v2_chunks", fake_prepare)
    request = paramount_partition.ParamountPartitionRequest(
        source_record=carrier_source,
        resource_type="Location",
        model=directory.ProviderDirectoryLocation,
        checkpoint_context=SimpleNamespace(acquisition_root_run_id="root-dedup"),
        checkpoint_start_url=f"{BASE}/Location?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="run-dedup",
        row_batch_handler=None,
    )
    runner = paramount_partition.ParamountPartitionRunner(directory, request)
    runner.fast_path = SimpleNamespace()

    def digest(resource_id):
        return paramount_partition._committed_digest("Location", resource_id)

    runner.runtime.committed_ids.add(digest("loc-a"))

    def pending(ids):
        resource_rows = [{"resource_id": rid} for rid in ids]
        return SimpleNamespace(
            prepared_chunks=fake_prepare(None, None, directory.ProviderDirectoryLocation, resource_rows),
            committed_digests=[digest(rid) for rid in ids],
        )

    first, second = pending(["loc-a", "loc-b"]), pending(["loc-b", "loc-c"])
    await runner._drop_already_committed_prepared_rows([first, second])
    kept_resource_ids = [
        [resource_row["resource_id"] for chunk in flush.prepared_chunks for resource_row in chunk.rows]
        for flush in (first, second)
    ]
    assert kept_resource_ids == [["loc-b"], ["loc-c"]]
    assert first.committed_digests == [digest("loc-b")] and second.committed_digests == [digest("loc-c")]
