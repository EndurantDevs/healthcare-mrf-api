# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross Blue Shield of Michigan public FHIR directory normalization, partitioning, and reference closure."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import re
import time
from collections import Counter
from urllib.parse import parse_qsl, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_bcbs_mi as bcbs_mi
from process import provider_directory_bcbs_mi_partition as bcbs_mi_partition
from process import provider_directory_source_proxy as source_proxy
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest

directory = importlib.import_module("process.provider_directory_fhir")
source_storage = importlib.import_module("process.provider_directory_generic_source_storage")
BASE = bcbs_mi.API_BASE
SOURCE_ID = bcbs_mi.SOURCE_ID
EXPECTED_ENDPOINT_ID = bcbs_mi.ENDPOINT_ID
FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")


@pytest.fixture(autouse=True)
def reset_bcbs_mi_runtimes():
    bcbs_mi_partition.clear_runtimes()
    yield
    bcbs_mi_partition.clear_runtimes()


@pytest.fixture
def carrier_seed():
    return next(
        seed_row for seed_row in directory.source_selection.configured_seed_rows() if seed_row["api_base"] == BASE
    )


@pytest.fixture
def carrier_source(carrier_seed):
    return directory._source_row_from_seed(carrier_seed)


def test_baked_seed_and_catalog_match_m5_profile(carrier_seed, carrier_source):
    entry = next(
        catalog_item
        for catalog_item in provider_directory_source_catalog()["items"]
        if catalog_item["entry_id"] == "bcbs-michigan"
    )
    assert entry["source_ids"] == [carrier_source["source_id"]] == [SOURCE_ID]
    assert entry["canonical_base"] == carrier_source["canonical_api_base"] == BASE
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == list(bcbs_mi.RESOURCES)
    assert entry["runnable"] and entry["profile_enabled"]
    assert carrier_source["auth_type"] == "none" and not carrier_source["requires_registration"]
    assert carrier_source["plan_name"] is None
    assert directory._source_seed_override(carrier_seed) is None
    assert not directory._is_manual_only_source(carrier_source)
    assert directory._resource_acquisition_blocked_reason(carrier_source, entry["resources"]) is None
    directory._assert_resource_acquisition_allowed(carrier_source, entry["resources"])
    endpoint = directory._provider_directory_api_endpoint_row(carrier_source)
    assert endpoint is not None and endpoint["endpoint_id"] == EXPECTED_ENDPOINT_ID
    assert next(
        manifest_item for manifest_item in load_manifest()["entries"] if manifest_item["entry_id"] == "bcbs-michigan"
    )["resources"] == list(bcbs_mi.RESOURCES)


def test_page_counts_timeouts_checkpoint_allowlist_and_request_concurrency(monkeypatch, carrier_source):
    monkeypatch.delenv(bcbs_mi.CONCURRENCY_ENV, raising=False)
    assert BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    assert directory._source_request_interval_seconds(carrier_source) == 0.05
    assert directory._expected_nonempty_resource_types(carrier_source) == set(bcbs_mi.CRAWLED_RESOURCES)
    assert directory._source_resource_fetch_order(carrier_source, list(bcbs_mi.CRAWLED_RESOURCES)) == list(
        bcbs_mi.CRAWLED_RESOURCES
    )
    assert directory._endpoint_dataset_selected_resources([carrier_source], list(bcbs_mi.RESOURCES)) == sorted(
        bcbs_mi.CRAWLED_RESOURCES
    )
    for resource in bcbs_mi.CRAWLED_RESOURCES:
        assert directory._source_resource_page_count(carrier_source, resource, 1000) == bcbs_mi.PAGE_COUNT
        assert directory._source_resource_timeout(carrier_source, resource, 30) == bcbs_mi.REQUEST_TIMEOUT_SECONDS
    assert bcbs_mi.request_concurrency(directory, [carrier_source]) >= bcbs_mi.DEFAULT_CONCURRENCY + 8


def _sample_bcbs_mi_role_payload() -> dict:
    return {
        "resourceType": "PractitionerRole",
        "id": "bcbsm_healthsparq|practitionerrole-7801396897228329-330339265044470",
        "active": True,
        "practitioner": {"reference": "Practitioner/bcbsm_healthsparq|practitioner-6482655046572397"},
        "organization": {"reference": "Organization/bcbsm_healthsparq|organization-2700398599100"},
        "location": [{"reference": "Location/bcbsm_healthsparq|location-1111111111111111-2222222222222222"}],
        "extension": [
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/bcbsm_healthsparq|network-MIPPO"},
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                "valueReference": {"reference": "Organization/bcbsm_healthsparq|network-BCBSA_DFLT"},
            },
            {
                "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients",
                "extension": [
                    {
                        "url": "acceptingPatients",
                        "valueCodeableConcept": {
                            "coding": [
                                {
                                    "system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/AcceptingPatientsCS",
                                    "code": "newpt",
                                }
                            ]
                        },
                    },
                    {
                        "url": "fromNetwork",
                        "valueReference": {"reference": "Organization/bcbsm_healthsparq|network-MIPPO"},
                    },
                ],
            },
        ],
    }


def test_parse_fhir_resource_normalizes_relay_ids_and_preserves_network_refs():
    raw_role_by_field = _sample_bcbs_mi_role_payload()
    raw_url = f"{BASE}/PractitionerRole/{raw_role_by_field['id']}"
    parsed = directory.parse_fhir_resource(SOURCE_ID, raw_role_by_field, resource_url=raw_url)
    assert parsed is not None
    model, role_record = parsed
    assert model is directory.ProviderDirectoryPractitionerRole
    assert role_record["resource_id"] == "practitionerrole-7801396897228329-330339265044470"
    assert FHIR_ID_RE.fullmatch(role_record["resource_id"])
    assert role_record["resource_url"] == f"{BASE}/PractitionerRole/practitionerrole-7801396897228329-330339265044470"
    assert role_record["practitioner_ref"] == "Practitioner/practitioner-6482655046572397"
    assert role_record["organization_ref"] == "Organization/organization-2700398599100"
    assert role_record["location_refs"] == ["Location/location-1111111111111111-2222222222222222"]
    default_net_id = bcbs_mi.normalize_id("bcbsm_healthsparq|network-BCBSA_DFLT")
    assert FHIR_ID_RE.fullmatch(default_net_id)
    assert bcbs_mi.raw_id_for_fetch(default_net_id) == "bcbsm_healthsparq|network-BCBSA_DFLT"
    assert bcbs_mi.raw_id_for_fetch("network-MIPPO") == "bcbsm_healthsparq|network-MIPPO"
    assert role_record["network_refs"] == ["Organization/network-MIPPO", f"Organization/{default_net_id}"]
    assert role_record["accepting_patients"] == [{"code": "newpt", "from_network_ref": "Organization/network-MIPPO"}]
    assert raw_role_by_field["id"].startswith("bcbsm_healthsparq|")
    assert raw_role_by_field["extension"][0]["valueReference"]["reference"].startswith(
        "Organization/bcbsm_healthsparq|"
    )


def test_normalization_sanitizes_overlong_ids_and_ignores_other_sources():
    overlong = "bcbsm_healthsparq|" + "x" * 90
    normalized = bcbs_mi.normalize_id(overlong)
    assert FHIR_ID_RE.fullmatch(normalized)
    assert bcbs_mi.raw_id_for_fetch(normalized) == overlong

    other_resource_by_field = {"resourceType": "Organization", "id": "bcbsm_healthsparq|network-MIPPO"}
    unchanged_res, unchanged_url = bcbs_mi.normalize_resource_and_url(
        "pdfhir_unrelated_source", other_resource_by_field, "https://example.test/Organization/1"
    )
    assert unchanged_res is other_resource_by_field
    assert unchanged_url == "https://example.test/Organization/1"

    saved_raw_by_norm = dict(bcbs_mi._RAW_ID_BY_NORMALIZED)
    try:
        bcbs_mi._RAW_ID_BY_NORMALIZED.clear()
        for known_raw in bcbs_mi._KNOWN_NON_FHIR_RAW_IDS:
            assert bcbs_mi.raw_id_for_fetch(bcbs_mi.normalize_id(known_raw)) == known_raw
    finally:
        bcbs_mi._RAW_ID_BY_NORMALIZED.update(saved_raw_by_norm)


class _FakePartitionHarness:
    def __init__(self, handler, saved=None):
        self.handler = handler
        self.saved = saved
        self.persisted_records: list[tuple[str, str]] = []
        self.cursor_keys: list[str | None] = []
        self.urls: list[str] = []
        self.context = directory.PaginationCheckpointContext(
            canonical_api_base=BASE,
            source_scope_hash="synthetic_bcbs_mi_scope",
            source_ids=(SOURCE_ID,),
            owner_run_id="synthetic_bcbs_mi_run",
            acquisition_root_run_id="synthetic_bcbs_mi_run",
            dataset_id="synthetic_bcbs_mi_dataset",
        )

    async def save(self, _ctx, _resource_type, **values):
        self.saved = directory.PaginationResumeState(
            values["next_url"],
            values["pages_processed"],
            values["rows_processed"],
            tuple(values["recent_url_hashes"]),
            complete=values["next_url"] is None,
            completeness=values.get("completeness"),
        )

    async def persist(self, model, resource_rows):
        resource_type = directory.RESOURCE_TYPES_BY_MODEL[model]
        for resource_row in resource_rows:
            self.persisted_records.append((resource_type, resource_row["resource_id"]))
        return len(resource_rows)

    async def fetch(self, _source, url, **_kwargs):
        self.urls.append(url)
        self.cursor_keys.append(source_proxy.PARTITION_CURSOR_KEY.get())
        return self.handler(url)


def _search_bundle(entries, *, next_url=None):
    bundle_by_field = {"resourceType": "Bundle", "type": "searchset", "entry": entries}
    if next_url:
        bundle_by_field["link"] = [{"relation": "next", "url": next_url}]
    return bundle_by_field


def _build_org_scan_handler(org_records: list[dict]):
    def handler(url):
        parsed = urlsplit(url)
        query_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if parsed.path.endswith("/Organization/bcbsm_healthsparq%7Cinsurer-BCBSMI_I"):
            return (
                200,
                {"resourceType": "Organization", "id": "bcbsm_healthsparq|insurer-BCBSMI_I", "name": "BCBSMI_I"},
                None,
                10,
            )
        if query_by_name.get("type") == "ntwk":
            return (
                200,
                _search_bundle(
                    [
                        {
                            "resource": {
                                "resourceType": "Organization",
                                "id": "bcbsm_healthsparq|network-MIPPO",
                                "name": "PPO",
                                "partOf": {"reference": "Organization/bcbsm_healthsparq|insurer-BCBSMI_I"},
                            }
                        }
                    ]
                ),
                None,
                10,
            )
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        count = int(query_by_name.get("_count", "2"))
        slice_rows = org_records[offset : offset + count]
        entries = [{"resource": org_record} for org_record in slice_rows]
        if offset == 0 and count > 1:
            entries.insert(
                0, {"resource": {"resourceType": "Organization", "id": "bcbsm_dentaquest|DQ-1", "name": "DQ"}}
            )
        next_u = (
            f"{BASE}/Organization?_getpages=relay&_pageId=tok-{offset + count}&_getpagesoffset={offset + count}&_count={count}"
            if offset + count < len(org_records) and count > 1
            else None
        )
        return 200, _search_bundle(entries, next_url=next_u), None, 15

    return handler


def test_organization_partition_scan_seeds_networks_and_filters_dentaquest(monkeypatch, carrier_source):
    """Organization partitioned scan seeds networks/insurer, strips DentaQuest, and finishes cleanly."""
    monkeypatch.setattr(bcbs_mi, "WINDOW_SIZE", 2)
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    org_records = [
        {"resourceType": "Organization", "id": f"bcbsm_healthsparq|organization-{idx}", "name": f"Org {idx}"}
        for idx in range(5)
    ]
    harness = _FakePartitionHarness(_build_org_scan_handler(org_records))
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=2",
        resume_state=None,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-org-1",
        row_batch_handler=harness.persist,
    )
    fetch_outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert fetch_outcome is not None and fetch_outcome.complete and fetch_outcome.error is None
    persisted_ids = {rid for res_type, rid in harness.persisted_records if res_type == "Organization"}
    assert {f"organization-{idx}" for idx in range(5)}.issubset(persisted_ids)
    assert "network-MIPPO" in persisted_ids
    assert bcbs_mi.normalize_id("bcbsm_healthsparq|insurer-BCBSMI_I") in persisted_ids
    assert not any(rid.startswith("dq-") for rid in persisted_ids)
    assert harness.saved is not None and harness.saved.complete


def _role_bundle_entries(network: str, slice_tuples: list[tuple[str, str, str]], *, include_nodes: bool) -> list[dict]:
    entries = []
    for role_id, prac_id, loc_id in slice_tuples:
        entries.append(
            {
                "resource": {
                    "resourceType": "PractitionerRole",
                    "id": f"bcbsm_healthsparq|{role_id}",
                    "practitioner": {"reference": f"Practitioner/bcbsm_healthsparq|{prac_id}"},
                    "location": [{"reference": f"Location/bcbsm_healthsparq|{loc_id}"}],
                    "extension": [
                        {
                            "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                            "valueReference": {"reference": network},
                        }
                    ],
                }
            }
        )
        if include_nodes:
            entries.append({"resource": {"resourceType": "Practitioner", "id": f"bcbsm_healthsparq|{prac_id}"}})
            entries.append({"resource": {"resourceType": "Location", "id": f"bcbsm_healthsparq|{loc_id}"}})
    return entries


def _build_role_scan_handler(roles_by_network: dict[str, list[tuple[str, str, str]]], state_by_key: dict[str, bool]):
    def handler(url):
        parsed = urlsplit(url)
        query_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if parsed.path.endswith("/Organization") and query_by_name.get("type") == "ntwk":
            ntwk_entries = [
                {"resource": {"resourceType": "Organization", "id": net.split("/", 1)[1]}} for net in roles_by_network
            ]
            return 200, _search_bundle(ntwk_entries), None, 10
        network = query_by_name.get("network", "")
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        count = int(query_by_name.get("_count", "2"))
        seen_role_ids: set[str] = set()
        network_tuples: list[tuple[str, str, str]] = []
        for net_token in network.split(","):
            for role_tuple in roles_by_network.get(net_token, []):
                if role_tuple[0] not in seen_role_ids:
                    seen_role_ids.add(role_tuple[0])
                    network_tuples.append(role_tuple)
        if "network-MIPPO" in network and offset == 2 and count > 1 and not state_by_key["injected"]:
            state_by_key["injected"] = True
            return 200, _search_bundle([]), None, 6500
        slice_tuples = network_tuples[offset : offset + count]
        entries = _role_bundle_entries(network.split(",")[0], slice_tuples, include_nodes=count > 1)
        next_u = (
            f"{BASE}/PractitionerRole?network={network}&_getpages=relay&_pageId=p{offset + count}"
            f"&_getpagesoffset={offset + count}&_count={count}"
            if offset + count < len(network_tuples) and count > 1
            else None
        )
        return 200, _search_bundle(entries, next_url=next_u), None, 20

    return handler


def test_network_partitioned_roles_harvest_includes_and_recover_false_empty(monkeypatch, carrier_source):
    """Network-partitioned PractitionerRole harvests includes, deduplicates, and recovers false-empty 200s."""
    monkeypatch.setattr(bcbs_mi, "WINDOW_SIZE", 2)
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    roles_by_network = {
        "Organization/bcbsm_healthsparq|network-MIPPO": [
            ("role-1", "prac-1", "loc-1"),
            ("role-2", "prac-2", "loc-2"),
            ("role-3", "prac-1", "loc-3"),
        ],
        "Organization/bcbsm_healthsparq|network-TRAD": [
            ("role-1", "prac-1", "loc-1"),
            ("role-4", "prac-4", "loc-4"),
        ],
    }
    state_by_key = {"injected": False}
    harness = _FakePartitionHarness(_build_role_scan_handler(roles_by_network, state_by_key))
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/PractitionerRole?_count=2",
        resume_state=None,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-pr-1",
        row_batch_handler=harness.persist,
    )
    fetch_outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert fetch_outcome is not None and fetch_outcome.complete and fetch_outcome.error is None
    assert state_by_key["injected"] is True
    persisted_counts = Counter(harness.persisted_records)
    by_rt = Counter(res_type for res_type, _rid in harness.persisted_records)
    ids_by_rt = {
        res_type: {rid for stored_type, rid in harness.persisted_records if stored_type == res_type}
        for res_type in by_rt
    }
    assert ids_by_rt["PractitionerRole"] == {"role-1", "role-2", "role-3", "role-4"}
    assert ids_by_rt["Practitioner"] == {"prac-1", "prac-2", "prac-4"}
    assert ids_by_rt["Location"] == {"loc-1", "loc-2", "loc-3", "loc-4"}
    assert persisted_counts[("PractitionerRole", "role-1")] == 1
    assert persisted_counts[("Practitioner", "prac-1")] == 1
    assert persisted_counts[("Location", "loc-1")] == 1
    assert any(key and ":e1" in key for key in harness.cursor_keys)
    assert len({key for key in harness.cursor_keys if key and key.startswith("PractitionerRole:")}) >= 3


def test_false_empty_exhaustion_fails_closed_on_bounded_window(monkeypatch, carrier_source):
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    resumed_plan_by_field = {
        "version": 1,
        "resource_type": "Organization",
        "page_count": 2,
        "partitions": [{"id": "org-off-0", "n": None, "st": 0, "en": 4, "o": 0, "p": 0, "r": 0, "s": "a"}],
    }
    resume_state = directory.PaginationResumeState(
        f"{BASE}/Organization?_count=2",
        0,
        0,
        (),
        completeness={bcbs_mi.PARTITION_PLAN_KEY: resumed_plan_by_field},
    )
    harness = _FakePartitionHarness(lambda _url: (200, _search_bundle([]), None, 6500), saved=resume_state)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=2",
        resume_state=resume_state,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-fail-empty",
        row_batch_handler=harness.persist,
    )
    fetch_outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert fetch_outcome is not None and not fetch_outcome.complete
    assert fetch_outcome.error == "bcbs_mi_false_empty_exhausted"


_REPAIR_STORED_COUNTS_BY_TYPE = {
    "Organization": 10,
    "OrganizationAffiliation": 20,
    "PractitionerRole": 30,
    "Practitioner": 15,
    "Location": 25,
}


def test_close_references_repairs_missing_nodes_and_records_counts(monkeypatch, carrier_source):
    """Reference closure repairs missing tuple keys, tracks 404s separately, and sets node counts."""
    missing_calls = [
        [("Organization", "org-missing-1"), ("Practitioner", "prac-404")],
        [("Practitioner", "prac-404")],
    ]
    persisted_rows = []

    async def fake_missing(_dir, _dataset_id, _fields):
        return missing_calls.pop(0) if missing_calls else []

    async def fake_fetch(_source, url, **_kwargs):
        if "org-missing-1" in url:
            payload = {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-missing-1", "name": "Repaired Org"}
            return 200, payload, None, 10
        return 404, None, None, 10

    async def fake_persist(model, resource_rows):
        persisted_rows.extend(
            (directory.RESOURCE_TYPES_BY_MODEL[model], resource_row["resource_id"]) for resource_row in resource_rows
        )
        return len(resource_rows)

    async def fake_stored_count(_dir, _dataset_id, resource_type):
        return _REPAIR_STORED_COUNTS_BY_TYPE[resource_type]

    from process import provider_directory_uhc_scan as uhc_scan

    monkeypatch.setattr(uhc_scan, "missing_references", fake_missing)
    monkeypatch.setattr(bcbs_mi, "_stored_count", fake_stored_count)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)

    diagnostics_by_type = {rt: {"complete": True, "error": None, "bounded": False} for rt in bcbs_mi.CRAWLED_RESOURCES}
    counts = dict.fromkeys(bcbs_mi.CRAWLED_RESOURCES, 5)
    asyncio.run(
        bcbs_mi.close_references(
            directory,
            {**carrier_source, "_endpoint_dataset_id": "synthetic-dataset"},
            fake_persist,
            diagnostics_by_type,
            counts,
            timeout=10,
            run_id="run-close-1",
        )
    )
    assert persisted_rows == [("Organization", "org-missing-1")]
    assert counts["Practitioner"] == 15 and counts["Location"] == 25
    assert all(diag["error"] is None for diag in diagnostics_by_type.values())
    acquisition = diagnostics_by_type["PractitionerRole"]["bcbs_mi_acquisition"]
    assert acquisition["confirmed_not_found"] == 1 and acquisition["unresolved_references"] == 0


def test_excluded_only_page_with_next_link_advances_partition(monkeypatch, carrier_source):
    """DentaQuest-only page carrying a next continuation advances instead of ending early."""
    resumed_plan_by_field = {
        "version": 1,
        "resource_type": "Organization",
        "page_count": 2,
        "partitions": [{"id": "org-off-0", "n": None, "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "s": "a"}],
    }
    resume_state = directory.PaginationResumeState(
        f"{BASE}/Organization?_count=2",
        0,
        0,
        (),
        completeness={bcbs_mi.PARTITION_PLAN_KEY: resumed_plan_by_field},
    )
    next_url = f"{BASE}/Organization?_getpages=relay&_pageId=hs-page-1&_getpagesoffset=0&_count=2"

    def handler(url):
        if "_pageId=hs-page-1" not in url:
            return (
                200,
                _search_bundle(
                    [{"resource": {"resourceType": "Organization", "id": "bcbsm_dentaquest|DQ-only"}}],
                    next_url=next_url,
                ),
                None,
                15,
            )
        return (
            200,
            _search_bundle(
                [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|organization-after-dq"}}]
            ),
            None,
            15,
        )

    harness = _FakePartitionHarness(handler, saved=resume_state)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=2",
        resume_state=resume_state,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-dq-next",
        row_batch_handler=harness.persist,
    )
    fetch_outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert fetch_outcome is not None and fetch_outcome.complete and fetch_outcome.error is None
    assert harness.persisted_records == [("Organization", "organization-after-dq")]


def test_network_discovery_retries_slow_empty_continuation(monkeypatch, carrier_source):
    """Network discovery retries a slow empty continuation page and recovers remaining networks."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    page_two_url = f"{BASE}/Organization?type=ntwk&_getpages=relay&_pageId=ntwk-2&_count=2"
    state_by_key = {"page2_calls": 0}

    def handler(url):
        if "type=ntwk" not in url:
            return 200, _search_bundle([]), None, 10
        if "_pageId=ntwk-2" not in url:
            return (
                200,
                _search_bundle(
                    [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|network-MIPPO"}}],
                    next_url=page_two_url,
                ),
                None,
                20,
            )
        state_by_key["page2_calls"] += 1
        if state_by_key["page2_calls"] == 1:
            return 200, _search_bundle([]), None, 6500
        return (
            200,
            _search_bundle([{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|network-TRAD"}}]),
            None,
            25,
        )

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/PractitionerRole?_count=2",
        resume_state=None,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-ntwk-retry",
        row_batch_handler=harness.persist,
    )

    async def _run_discovery():
        return await bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)._discover_networks()

    _entries, raw_ids, failure = asyncio.run(_run_discovery())
    assert failure is None
    assert raw_ids == ["bcbsm_healthsparq|network-MIPPO", "bcbsm_healthsparq|network-TRAD"]
    assert state_by_key["page2_calls"] == 2


def test_named_storage_accepts_bcbs_mi_scope(carrier_source):
    named_candidate_by_field = {
        "contract": source_storage.NAMED_COMPACT_CONTRACT,
        "payload_format": "provider-directory-compact-v2",
        "identity": {
            "metadata": {
                "source_ids": [carrier_source["source_id"]],
                "selected_resources": list(bcbs_mi.CRAWLED_RESOURCES),
                "source_release": None,
            }
        },
        "storage": {"catalog_schema": "catalog", "storage_schema": "source_candidate"},
        "phase": "loading",
        "auxiliary": None,
        "admission": None,
    }
    source_storage._validate_isolated_binding_storage(named_candidate_by_field, named_candidate_by_field["storage"])


def _single_part_request(carrier_source, harness, resource_type, model, *, part_id: str, network_raw_id: str | None):
    plan_by_field = {
        "version": 1,
        "resource_type": resource_type,
        "page_count": 2,
        "partitions": [{"id": part_id, "n": network_raw_id, "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "s": "a"}],
    }
    start_url = f"{BASE}/{resource_type}?_count=2"
    return bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type=resource_type,
        model=model,
        checkpoint_context=harness.context,
        checkpoint_start_url=start_url,
        resume_state=directory.PaginationResumeState(
            start_url, 0, 0, (), completeness={bcbs_mi.PARTITION_PLAN_KEY: plan_by_field}
        ),
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-shared-lock",
        row_batch_handler=harness.persist,
    )


def test_parallel_runners_share_checkpoint_lock_across_resources(monkeypatch, carrier_source):
    """Concurrent BCBSM resource runners serialize checkpoint transactions through one shared lock."""
    tx_stats_by_metric = {"count": 0, "max_overlap": 0}

    @contextlib.asynccontextmanager
    async def tracked_tx(*_args, **_kwargs):
        tx_stats_by_metric["count"] += 1
        tx_stats_by_metric["max_overlap"] = max(tx_stats_by_metric["max_overlap"], tx_stats_by_metric["count"])
        await asyncio.sleep(0.01)
        try:
            yield
        finally:
            tx_stats_by_metric["count"] -= 1

    def handler(url):
        if "/PractitionerRole" in url:
            entries = _role_bundle_entries(
                "Organization/bcbsm_healthsparq|network-MIPPO", [("role-1", "prac-1", "loc-1")], include_nodes=True
            )
            return 200, _search_bundle(entries), None, 10
        return (
            200,
            _search_bundle([{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-1"}}]),
            None,
            10,
        )

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", tracked_tx)

    async def _run_both():
        org_req = _single_part_request(
            carrier_source,
            harness,
            "Organization",
            directory.ProviderDirectoryOrganization,
            part_id="org-off-0",
            network_raw_id=None,
        )
        role_req = _single_part_request(
            carrier_source,
            harness,
            "PractitionerRole",
            directory.ProviderDirectoryPractitionerRole,
            part_id="net-MIPPO-off-0",
            network_raw_id="bcbsm_healthsparq|network-MIPPO",
        )
        org_runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, org_req)
        role_runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, role_req)
        assert org_runner.checkpoint_lock is role_runner.checkpoint_lock
        return await asyncio.gather(org_runner.execute_scan(), role_runner.execute_scan())

    org_out, role_out = asyncio.run(_run_both())
    assert org_out.complete and role_out.complete
    assert tx_stats_by_metric["max_overlap"] == 1


def test_bcbs_mi_request_slots_tolerates_isolated_transients_and_recovers():
    """BCBSM request slots slow-start at 12, ignore isolated 503s, back off on clusters or 429, and recover cleanly."""
    from process import provider_directory_fhir_response as fhir_response

    slots = fhir_response._BcbsMiRequestSlots(24)
    assert slots.limit == 12

    async def _exercise():
        async def ok():
            return 200, {"resourceType": "Bundle"}, None, 10

        async def http_503():
            return 503, None, None, 10

        async def http_500():
            return 500, None, None, 10

        async def http_429():
            return 429, None, None, 10

        for _ in range(4):
            await slots.send(directory, ok, {})
            await slots.send(directory, ok, {})
            await slots.send(directory, ok, {})
            await slots.send(directory, http_503, {})
            await slots.send(directory, http_500, {})
        assert slots.limit == 12
        for _ in range(slots.CONSECUTIVE_TRANSIENT_LIMIT):
            await slots.send(directory, http_503, {})
        assert slots.limit == 6
        slots.last_reduced_at = None
        await slots.send(directory, http_429, {})
        assert slots.limit == 3
        for _ in range(slots.RECOVERY_CLEAN_RESPONSES):
            await slots.send(directory, ok, {})
        assert slots.limit == 5

    asyncio.run(_exercise())


def _plan_request(carrier_source, harness, resource_type, model, *, partitions, page_count: int, run_id: str):
    plan_by_field = {
        "version": 1,
        "resource_type": resource_type,
        "page_count": page_count,
        "partitions": partitions,
    }
    start_url = f"{BASE}/{resource_type}?_count={page_count}"
    return bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type=resource_type,
        model=model,
        checkpoint_context=harness.context,
        checkpoint_start_url=start_url,
        resume_state=directory.PaginationResumeState(
            start_url, 0, 0, (), completeness={bcbs_mi.PARTITION_PLAN_KEY: plan_by_field}
        ),
        page_count=page_count,
        timeout=10,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=harness.persist,
    )


def test_bounded_window_marks_complete_on_short_final_page_without_next(monkeypatch, carrier_source):
    """A bounded partition finishes immediately when a short non-empty page has no next link."""
    requested_urls: list[str] = []

    def handler(url):
        requested_urls.append(url)
        entries = [
            {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-end-1"}},
            {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-end-2"}},
        ]
        return 200, _search_bundle(entries, next_url=None), None, 6500

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[
            {"id": "org-off-600000", "n": None, "st": 600000, "en": 625000, "o": 607200, "p": 72, "r": 7200, "s": "a"}
        ],
        page_count=100,
        run_id="run-short-bounded-end",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert len(requested_urls) == 1
    assert harness.persisted_records == [("Organization", "org-end-1"), ("Organization", "org-end-2")]


def test_slow_empty_verified_by_lightweight_probe_marks_complete(monkeypatch, carrier_source):
    """Slow empty _include responses confirm true end when lightweight _count=1 probes return fast empty."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))

    def handler(url):
        is_lightweight = "_count=1" in url and "_include=" not in url
        return 200, _search_bundle([]), None, (50 if is_lightweight else 6500)

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "OrganizationAffiliation",
        directory.ProviderDirectoryOrganizationAffiliation,
        partitions=[
            {
                "id": "net-MIPPO-off-0",
                "n": "bcbsm_healthsparq|network-MIPPO",
                "st": 0,
                "en": 25000,
                "o": 100,
                "p": 1,
                "r": 100,
                "s": "a",
            }
        ],
        page_count=100,
        run_id="run-lightweight-end",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert any(":lw0" in key for key in harness.cursor_keys if key)


def test_empty_retry_falls_back_to_smaller_page_count_and_recovers(monkeypatch, carrier_source):
    """A hot 100-row slice timing out with silent empty 200 recovers via smaller _count fallback."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    seen_counts: list[int] = []

    def handler(url):
        params_by_name = dict(parse_qsl(urlsplit(url).query))
        count = int(params_by_name["_count"])
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        seen_counts.append(count)
        if offset == 0 and count == 100:
            return 200, _search_bundle([]), None, 6500
        if offset == 0:
            entries = [
                {"resource": {"resourceType": "Organization", "id": f"bcbsm_healthsparq|org-{i}"}} for i in range(count)
            ]
            return (
                200,
                _search_bundle(entries, next_url=f"{BASE}/Organization?_count={count}&_getpagesoffset={count}"),
                None,
                100,
            )
        entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-tail"}}]
        return 200, _search_bundle(entries, next_url=None), None, 100

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=100,
        run_id="run-smaller-count",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert 25 in seen_counts and seen_counts[-1] == 100
    assert len(harness.persisted_records) == 26


def test_single_partition_transient_failure_requeues_without_stopping_siblings(monkeypatch, carrier_source):
    """A transient failure on one partition requeues it without halting sibling partitions."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    calls_by_network = {"MIPPO": 0, "TRAD": 0}

    def handler(url):
        if "network-MIPPO" in url:
            calls_by_network["MIPPO"] += 1
            if calls_by_network["MIPPO"] <= 6:
                return 200, _search_bundle([]), None, 6500
            entries = _role_bundle_entries(
                "Organization/bcbsm_healthsparq|network-MIPPO", [("role-1", "prac-1", "loc-1")], include_nodes=True
            )
            return 200, _search_bundle(entries, next_url=None), None, 20
        calls_by_network["TRAD"] += 1
        entries = _role_bundle_entries(
            "Organization/bcbsm_healthsparq|network-TRAD", [("role-2", "prac-2", "loc-2")], include_nodes=True
        )
        return 200, _search_bundle(entries, next_url=None), None, 20

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "PractitionerRole",
        directory.ProviderDirectoryPractitionerRole,
        partitions=[
            {
                "id": "net-MIPPO-off-0",
                "n": "bcbsm_healthsparq|network-MIPPO",
                "st": 0,
                "en": 100,
                "o": 0,
                "p": 0,
                "r": 0,
                "s": "a",
            },
            {
                "id": "net-TRAD-off-0",
                "n": "bcbsm_healthsparq|network-TRAD",
                "st": 0,
                "en": 100,
                "o": 0,
                "p": 0,
                "r": 0,
                "s": "a",
            },
        ],
        page_count=100,
        run_id="run-requeue-sibling",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert calls_by_network["MIPPO"] >= 7 and calls_by_network["TRAD"] == 1
    assert ("PractitionerRole", "role-1") in harness.persisted_records
    assert ("PractitionerRole", "role-2") in harness.persisted_records


def test_mixed_full_page_without_next_and_fallback_continuation_do_not_truncate(monkeypatch, carrier_source):
    """Mixed HealthSparq+excluded full pages and fallback-count continuations continue instead of ending early."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    fallback_next = f"{BASE}/Organization?_getpages=relay&_pageId=fb25&_count=25"

    def handler(url):
        if "_pageId=fb25" in url:
            hs_rows = [
                {"resource": {"resourceType": "Organization", "id": f"bcbsm_healthsparq|fb-{index}"}}
                for index in range(25)
            ]
            return 200, _search_bundle(hs_rows, next_url=None), None, 20
        params_by_name = dict(parse_qsl(urlsplit(url).query))
        count = int(params_by_name["_count"])
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        if offset == 0 and count == 100:
            return 200, _search_bundle([]), None, 6500
        if offset == 0 and count == 25:
            dq_rows = [{"resource": {"resourceType": "Organization", "id": "bcbsm_dentaquest|dq-only"}}]
            return 200, _search_bundle(dq_rows, next_url=fallback_next), None, 20
        if offset == 25:
            mixed_entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|mix-1"}}] + [
                {"resource": {"resourceType": "Organization", "id": f"bcbsm_dentaquest|dq-{index}"}}
                for index in range(99)
            ]
            return 200, _search_bundle(mixed_entries, next_url=None), None, 20
        tail_entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|tail-final"}}]
        return 200, _search_bundle(tail_entries, next_url=None), None, 20

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": 500, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=100,
        run_id="run-mixed-and-fallback",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    stored_ids = {rid for _rt, rid in harness.persisted_records}
    assert {"fb-0", "fb-24", "mix-1", "tail-final"} <= stored_ids


def test_excluded_full_page_without_next_advances_to_tail(monkeypatch, carrier_source):
    """A full excluded-only page without a next link advances offset and fetches the in-scope tail."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))

    def handler(url):
        params_by_name = dict(parse_qsl(urlsplit(url).query))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        if offset == 0:
            excluded_entries = [
                {"resource": {"resourceType": "Organization", "id": f"bcbsm_dentaquest|dq-{index}"}}
                for index in range(10)
            ]
            return 200, _search_bundle(excluded_entries, next_url=None), None, 20
        tail_entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|in-scope-tail"}}]
        return 200, _search_bundle(tail_entries, next_url=None), None, 20

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": 50, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=10,
        run_id="run-excluded-no-next",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert harness.persisted_records == [("Organization", "in-scope-tail")]


def test_partition_requeue_preserves_retry_not_before_cooldown(monkeypatch, carrier_source):
    """A final 429 response with a longer Retry-After preserves that boundary in the shared cooldown."""
    monkeypatch.setattr(bcbs_mi_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0,))
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0,))
    recorded_delays: list[float] = []
    calls_by_count = {"attempts": 0}

    def handler(_url):
        calls_by_count["attempts"] += 1
        if calls_by_count["attempts"] <= 2:
            return 429, {directory.SOURCE_RETRY_AFTER_FIELD: 45}, "http_429", 10
        entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|after-429"}}]
        return 200, _search_bundle(entries, next_url=None), None, 10

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    async def _run():
        req = _plan_request(
            carrier_source,
            harness,
            "Organization",
            directory.ProviderDirectoryOrganization,
            partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": 10, "o": 0, "p": 0, "r": 0, "s": "a"}],
            page_count=10,
            run_id="run-429-retry-after",
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)

        def record_throttle(delay_seconds: float) -> None:
            recorded_delays.append(delay_seconds)

        runner.runtime.cooldown_gate.record_throttle = record_throttle
        return await runner.execute_scan()

    outcome = asyncio.run(_run())
    assert outcome is not None and outcome.complete and outcome.error is None
    assert any(delay >= 40.0 for delay in recorded_delays)
    assert harness.persisted_records == [("Organization", "after-429")]


def _partof_org_entry(raw_id: str, name: str, parent_id: str) -> dict:
    return {
        "resource": {
            "resourceType": "Organization",
            "id": raw_id,
            "name": name,
            "partOf": {"reference": f"Organization/{parent_id}"},
        }
    }


def _build_bcbsa_discovery_handler(seen_partof_values: list[str]):
    direct_orgs_by_suffix = {
        "/Organization/bcbsm_healthsparq%7Cinsurer-BCBSMI_I": (bcbs_mi.BCBSMI_INSURER_RAW_ID, "BCBSM"),
        "/Organization/bcbsm_healthsparq%7Cinsurer-BCBSA_I": (bcbs_mi.BCBSA_INSURER_RAW_ID, "BCBSA"),
        "/Organization/bcbsm_healthsparq%7Cinsurer-EXTRA_I": ("bcbsm_healthsparq|insurer-EXTRA_I", "Extra"),
    }
    partof_entries_by_parent = {
        bcbs_mi.BCBSA_INSURER_RAW_ID: [
            _partof_org_entry(
                "bcbsm_healthsparq|network-BCBSAHPN", "Texas, Blue Cross and Blue Shield", bcbs_mi.BCBSA_INSURER_RAW_ID
            ),
            _partof_org_entry(
                "bcbsm_healthsparq|network-BCBSAHPT", "Texas, Blue Cross and Blue Shield", bcbs_mi.BCBSA_INSURER_RAW_ID
            ),
            _partof_org_entry("bcbsm_healthsparq|network-NDHF_DFLT", "ND Host", bcbs_mi.BCBSA_INSURER_RAW_ID),
        ],
        "bcbsm_healthsparq|insurer-EXTRA_I": [
            _partof_org_entry("bcbsm_healthsparq|network-EXTRA1", "Extra Host", "bcbsm_healthsparq|insurer-EXTRA_I"),
        ],
    }

    def handler(url):
        parsed = urlsplit(url)
        query_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        for suffix, (org_id, org_name) in direct_orgs_by_suffix.items():
            if parsed.path.endswith(suffix):
                return 200, {"resourceType": "Organization", "id": org_id, "name": org_name}, None, 10
        if query_by_name.get("type") == "ntwk":
            mi_entry = _partof_org_entry("bcbsm_healthsparq|network-MIPPO", "PPO", bcbs_mi.BCBSMI_INSURER_RAW_ID)
            return 200, _search_bundle([mi_entry]), None, 10
        if query_by_name.get("type") == "payer":
            return (
                200,
                _search_bundle(
                    [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|insurer-EXTRA_I"}}]
                ),
                None,
                10,
            )
        if "partof" in query_by_name:
            partof_val = query_by_name["partof"]
            seen_partof_values.append(partof_val)
            assert not partof_val.startswith("Organization/")
            return 200, _search_bundle(partof_entries_by_parent.get(partof_val, [])), None, 10
        if int(query_by_name.get("_getpagesoffset", "0")) == 0:
            return (
                200,
                _search_bundle([{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-1"}}]),
                None,
                10,
            )
        return 200, _search_bundle([]), None, 10

    return handler


def test_bcbsa_partof_discovery_seeds_networks(monkeypatch, carrier_source):
    """Discovery queries bare partof=<insurer>, finds extra payers, and preserves distinct mislabeled networks."""
    monkeypatch.setattr(bcbs_mi, "WINDOW_SIZE", 2)
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    seen_partof_values: list[str] = []
    harness = _FakePartitionHarness(_build_bcbsa_discovery_handler(seen_partof_values))
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=2",
        resume_state=None,
        page_count=2,
        timeout=10,
        deadline_at=None,
        run_id="run-bcbsa-seed",
        row_batch_handler=harness.persist,
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert bcbs_mi.BCBSA_INSURER_RAW_ID in seen_partof_values
    assert "bcbsm_healthsparq|insurer-EXTRA_I" in seen_partof_values
    persisted_ids = {rid for rt, rid in harness.persisted_records if rt == "Organization"}
    ndhf_norm = bcbs_mi.normalize_id("bcbsm_healthsparq|network-NDHF_DFLT")
    assert bcbs_mi.raw_id_for_fetch(ndhf_norm) == "bcbsm_healthsparq|network-NDHF_DFLT"
    expected_ids = {
        "network-MIPPO",
        "network-BCBSAHPN",
        "network-BCBSAHPT",
        "network-EXTRA1",
        ndhf_norm,
        bcbs_mi.normalize_id(bcbs_mi.BCBSMI_INSURER_RAW_ID),
        bcbs_mi.normalize_id(bcbs_mi.BCBSA_INSURER_RAW_ID),
        bcbs_mi.normalize_id("bcbsm_healthsparq|insurer-EXTRA_I"),
        "org-1",
    }
    assert expected_ids <= persisted_ids


_NATIONAL_PLAN_BCBSA_IDS = (
    "bcbsm_healthsparq|network-BCBSA_DFLT",
    "bcbsm_healthsparq|network-BCBSAHPN",
    "bcbsm_healthsparq|network-BCBSAPPO",
    "bcbsm_healthsparq|network-BCBSAREMAINDER",
    "bcbsm_healthsparq|network-BCBSACUSTOM",
    "bcbsm_healthsparq|network-TXL4",
)
_NATIONAL_PLAN_CEILINGS = {
    "network-BCBSA_DFLT": 2_400_000,
    "network-MIPPO": 50_000,
    "network-BCBSAHPN": 100_000,
    "network-BCBSACUSTOM": 10_000,
}


def _national_org_response(query_by_name: dict[str, str]):
    if query_by_name.get("type") == "ntwk":
        entries = [{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|network-MIPPO"}}]
        return 200, _search_bundle(entries), None, 10
    if query_by_name.get("partof") == bcbs_mi.BCBSA_INSURER_RAW_ID:
        entries = [{"resource": {"resourceType": "Organization", "id": nid}} for nid in _NATIONAL_PLAN_BCBSA_IDS]
        return 200, _search_bundle(entries), None, 10
    return 200, _search_bundle([]), None, 10


def _build_national_plan_handler():
    def handler(url):
        parsed = urlsplit(url)
        query_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if parsed.path.endswith("/Organization"):
            return _national_org_response(query_by_name)
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        if parsed.path.endswith("/OrganizationAffiliation"):
            assert "network" not in query_by_name
            entries = (
                [{"resource": {"resourceType": "OrganizationAffiliation", "id": "bcbsm_healthsparq|oa-1"}}]
                if offset < 250_000
                else []
            )
            return 200, _search_bundle(entries), None, 10
        network = query_by_name.get("network", "")
        net_tokens = network.split(",")
        has_cover = any(tok.endswith(("network-BCBSA_DFLT", "network-BCBSAHPN")) for tok in net_tokens)
        has_custom = any(tok.endswith("network-BCBSACUSTOM") for tok in net_tokens)
        if has_cover:
            total_rows = 2_400_001 if has_custom else 2_400_000
        else:
            total_rows = max(
                (
                    ceil
                    for suffix, ceil in _NATIONAL_PLAN_CEILINGS.items()
                    if any(tok.endswith(suffix) for tok in net_tokens)
                ),
                default=0,
            )
        if offset < total_rows:
            entries = [{"resource": {"resourceType": "PractitionerRole", "id": "bcbsm_healthsparq|pr-probe"}}]
            return 200, _search_bundle(entries), None, 10
        return 200, _search_bundle([]), None, 10

    return handler


def _national_plan_request(carrier_source, harness, resource_type: str, model: type):
    return bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type=resource_type,
        model=model,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/{resource_type}?_count=100",
        resume_state=None,
        page_count=100,
        timeout=10,
        deadline_at=None,
        run_id="run-plan-test",
        row_batch_handler=harness.persist,
    )


def test_affiliation_single_pass_and_role_national_cover_plan(monkeypatch, carrier_source):
    """OA builds one unfiltered pass; PR batches BCBSA* national networks into comma-OR unions and scales past 400k."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    harness = _FakePartitionHarness(_build_national_plan_handler())
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)

    async def _build_plans():
        oa_req = _national_plan_request(
            carrier_source, harness, "OrganizationAffiliation", directory.ProviderDirectoryOrganizationAffiliation
        )
        pr_req = _national_plan_request(
            carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
        )
        oa_runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, oa_req)
        pr_runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, pr_req)
        oa_plan, oa_err = await bcbs_mi_plan.initialize_affiliation_plan(oa_runner)
        pr_plan, pr_err = await bcbs_mi_plan.initialize_practitioner_role_plan(pr_runner)
        pr_runner.plan_by_field = pr_plan or {}
        return oa_plan, oa_err, pr_plan, pr_err, pr_runner

    oa_plan, oa_err, pr_plan, pr_err, pr_runner = asyncio.run(_build_plans())
    assert oa_err is None and oa_plan is not None and oa_plan["scan_strategy"] == "unfiltered_single_pass"
    assert all(part["n"] is None and part["id"].startswith("oa-off-") for part in oa_plan["partitions"])
    assert pr_err is None and pr_plan is not None
    bcbs_mi.validate_partition_plan(pr_plan, "PractitionerRole", bcbs_mi.PAGE_COUNT)
    assert pr_plan["coverage"]["scan_strategy"] == "comma_or_network_unions"
    assert pr_plan["coverage"]["national_cover_network_count"] == 2
    assert pr_plan["coverage"]["national_remainder_network_count"] == 1
    assert pr_plan["coverage"]["national_verified_covered_count"] == 2
    planned_filters = list(dict.fromkeys(part["n"] for part in pr_plan["partitions"]))
    assert planned_filters == [
        "bcbsm_healthsparq|network-BCBSA_DFLT,bcbsm_healthsparq|network-BCBSAHPN",
        "bcbsm_healthsparq|network-BCBSACUSTOM",
        "bcbsm_healthsparq|network-MIPPO",
    ]
    nat_parts = [part for part in pr_plan["partitions"] if part["id"].startswith("nat-u0-")]
    assert nat_parts[0]["en"] == bcbs_mi.LARGE_WINDOW_SIZE and nat_parts[-1]["st"] >= 2_000_000
    nat_url, _, _ = pr_runner._build_current_url(bcbs_mi_partition._PartitionCursor.from_part(nat_parts[0]))
    assert (
        "_include=" in nat_url
        and "Organization/bcbsm_healthsparq%7Cnetwork-BCBSA_DFLT,Organization/bcbsm_healthsparq%7Cnetwork-BCBSAHPN"
        in nat_url
    )
    with pytest.raises(ValueError, match="bcbs_mi_partition_plan_invalid"):
        bcbs_mi.validate_partition_plan(
            {**pr_plan, "partitions": [{**nat_parts[0], "inc": "no"}]}, "PractitionerRole", bcbs_mi.PAGE_COUNT
        )


def test_quorum_cooldown_isolates_single_503_and_trips_at_quorum(monkeypatch, carrier_source):
    """Isolated 503 retries locally without freezing siblings; quorum of 6 transients trips global cooldown."""
    monkeypatch.setattr(bcbs_mi_partition, "_LOCAL_TRANSIENT_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0, 0.0))
    monkeypatch.setattr(bcbs_mi_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0, 0.0, 0.0, 0.0))
    calls_by_count = {"attempts": 0}

    def handler(_url):
        calls_by_count["attempts"] += 1
        if calls_by_count["attempts"] == 1:
            return 503, None, None, 10
        return (
            200,
            _search_bundle([{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-ok"}}]),
            None,
            10,
        )

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    async def _run():
        req = _plan_request(
            carrier_source,
            harness,
            "Organization",
            directory.ProviderDirectoryOrganization,
            partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": 10, "o": 0, "p": 0, "r": 0, "s": "a"}],
            page_count=10,
            run_id="run-quorum-test",
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        outcome = await runner.execute_scan()
        assert runner.runtime.cooldown_gate.throttle_generation == 0
        gate = bcbs_mi_partition._SharedCooldownGate()
        quorum = bcbs_mi_partition._COOLDOWN_QUORUM_COUNT
        results = [gate.has_transient_quorum(100.0 + idx * 0.5) for idx in range(quorum)]
        assert results[:-1] == [False] * (quorum - 1) and results[-1] is True
        return outcome

    outcome = asyncio.run(_run())
    assert outcome.complete and outcome.error is None
    assert any(key and ":t1" in key for key in harness.cursor_keys)
    assert harness.persisted_records == [("Organization", "org-ok")]


def _build_three_page_jwt_handler():
    page2_url = f"{BASE}/Organization?_getpages=relay&_pageId=p2&_count=2"
    page3_url = f"{BASE}/Organization?_getpages=relay&_pageId=p3&_count=2"

    def handler(url):
        if "_pageId=p2" in url:
            entries = [
                {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-3"}},
                {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-4"}},
            ]
            return 200, _search_bundle(entries, next_url=page3_url), None, 10
        if "_pageId=p3" in url:
            return (
                200,
                _search_bundle([{"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-5"}}]),
                None,
                10,
            )
        entries = [
            {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-1"}},
            {"resource": {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-2"}},
        ]
        return 200, _search_bundle(entries, next_url=page2_url), None, 10

    return handler


def test_jwt_next_page_prefetch_streams_all_pages(monkeypatch, carrier_source):
    """Multi-page JWT continuations prefetch cleanly without dropping or duplicating rows."""
    harness = _FakePartitionHarness(_build_three_page_jwt_handler())
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=2,
        run_id="run-prefetch-test",
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None and outcome.complete and outcome.error is None
    assert [rid for _rt, rid in harness.persisted_records] == ["org-1", "org-2", "org-3", "org-4", "org-5"]


class _FakeDeferredScanRunner:
    def __init__(self, progress_calls: list[tuple]):
        from types import SimpleNamespace

        self.group_key = 7
        self.progress_calls = progress_calls
        self.options = SimpleNamespace(
            deferred_materialization=True,
            stale_cleanup=False,
            linked_resource_limit=0,
            scan_role_reverse_lookup_planned=False,
        )

    async def persist_batch(self, _resource_type, _model, _rows):
        raise AssertionError("fast path should bypass per-model row_batch_handler")

    async def partial_progress(self, group_key, resource_type, count):
        self.progress_calls.append((group_key, resource_type, count))


def test_compact_v2_offlock_prep_persists_prepared_chunks(monkeypatch, carrier_source):
    """Live compact-v2 deferred runs pre-prepare single-family chunks off-lock and persist with proof shards."""
    import functools

    import process.provider_directory_bulk_prepare as bulk_prepare
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    harness = _FakePartitionHarness(_build_three_page_jwt_handler())
    progress_calls: list[tuple] = []
    prepared_batches: list[tuple[int, bool, bool]] = []

    async def fake_persist_prepared(_dir, prepared_rows, **kwargs):
        has_v2, has_proof = kwargs.get("prepared_v2") is not None, kwargs.get("built_proof") is not None
        prepared_batches.append((len(prepared_rows), has_v2, has_proof))
        return prepared_rows

    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(bulk_prepare, "persist_prepared_rows", fake_persist_prepared)

    fast_ctx = directory.PaginationCheckpointContext(
        canonical_api_base=BASE,
        source_scope_hash="synthetic_scope",
        source_ids=(SOURCE_ID,),
        owner_run_id="run-fast",
        acquisition_root_run_id="run-fast",
        endpoint_id=EXPECTED_ENDPOINT_ID,
        dataset_id="pdds_synthetic_fast",
    )
    fast_source_by_field = {
        **carrier_source,
        "_endpoint_dataset_id": "pdds_synthetic_fast",
        "_resource_hash_contract": directory.TRANSPORT_NEUTRAL_RESOURCE_HASH_CONTRACT,
        "_semantic_projection_as_of": None,
    }
    base_req = _plan_request(
        fast_source_by_field,
        harness,
        "Organization",
        directory.ProviderDirectoryOrganization,
        partitions=[{"id": "org-off-0", "n": None, "st": 0, "en": None, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=2,
        run_id="run-fast",
    )
    scan_runner = _FakeDeferredScanRunner(progress_calls)
    fast_req = bcbs_mi_partition.BcbsMiPartitionRequest(
        **{
            **base_req.__dict__,
            "checkpoint_context": fast_ctx,
            "row_batch_handler": functools.partial(scan_runner.persist_batch, "Organization"),
        }
    )
    assert bcbs_mi_plan.detect_compact_v2_fast_path(directory, fast_req) is not None
    fast_outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, fast_req))
    assert fast_outcome is not None and fast_outcome.complete and fast_outcome.error is None
    assert sum(count for count, _v2, _proof in prepared_batches) == 5
    assert all(has_v2 and has_proof for _count, has_v2, has_proof in prepared_batches)
    assert progress_calls == [(7, "Organization", 5)]


@pytest.mark.parametrize(
    ("payer_response", "extra_partof_response", "expect_complete"),
    [
        ((503, None, None, 10), None, False),
        ((None, None, "connection reset", 10), None, False),
        ((404, None, "http_404", 10), None, True),
        ((400, None, "http_400", 10), None, True),
        ((422, None, "http_422", 10), None, True),
        (None, (503, None, None, 10), False),
    ],
)
def test_discovery_propagates_transient_payer_and_partof_failures(
    monkeypatch, carrier_source, payer_response, extra_partof_response, expect_complete
):
    """Only explicit unsupported-query statuses (400/404/422) skip payer or partof lookups."""
    monkeypatch.setattr(bcbs_mi, "WINDOW_SIZE", 2)
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0))
    monkeypatch.setattr(bcbs_mi_partition, "_LOCAL_TRANSIENT_RETRY_DELAYS", (0.0,))
    monkeypatch.setattr(bcbs_mi_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0,))
    base_handler = _build_bcbsa_discovery_handler([])

    def handler(url):
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if payer_response is not None and query_by_name.get("type") == "payer":
            return payer_response
        if extra_partof_response is not None and query_by_name.get("partof") == "bcbsm_healthsparq|insurer-EXTRA_I":
            return extra_partof_response
        return base_handler(url)

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = bcbs_mi_partition.BcbsMiPartitionRequest(
        source_record=carrier_source,
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BASE}/Organization?_count=100",
        resume_state=None,
        page_count=100,
        timeout=10,
        deadline_at=None,
        run_id="run-payer-failure-propagation",
        row_batch_handler=harness.persist,
    )
    outcome = asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req))
    assert outcome is not None
    assert outcome.complete is expect_complete
    assert (outcome.error is None) is expect_complete


def test_union_chunking_bounds_groups():
    """Chunking keeps comma-OR union groups within the safe 8-network bound and rejects oversized filters."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    mi_ids = [f"bcbsm_healthsparq|network-MI{idx:03d}" for idx in range(18)]
    cover_ids = list((*bcbs_mi.BCBSA_PRIMARY_COVER_NETWORKS, *bcbs_mi.BCBSA_SECONDARY_COVER_NETWORKS))
    extra_bcbsa_ids = ["bcbsm_healthsparq|network-BCBSAPPO", "bcbsm_healthsparq|network-BCBSAPAR"]
    catalog = bcbs_mi_plan.NetworkCatalog(
        all_entries=[],
        all_raw_ids=[*mi_ids, *cover_ids, *extra_bcbsa_ids],
        mi_raw_ids=mi_ids,
        bcbsa_raw_ids=[*cover_ids, *extra_bcbsa_ids],
        insurer_raw_ids=list(bcbs_mi.INSURER_RAW_IDS),
    )
    groups, coverage = bcbs_mi_plan._select_practitioner_role_groups(catalog, uncovered_national_ids=[])
    assert coverage["union_chunk_size"] == 8 and coverage["union_group_count"] == 4
    assert coverage["national_cover_network_count"] == 6 and coverage["national_verified_covered_count"] == 2
    assert groups[0][0] == "nat-u0" and len(groups[0][1].split(",")) == 6
    assert [prefix for prefix, _ in groups[1:]] == ["mi-u0", "mi-u1", "mi-u2"]
    assert [len(val.split(",")) for _, val in groups[1:]] == [8, 8, 2]
    oversized_union = ",".join(
        f"bcbsm_healthsparq|network-N{idx}" for idx in range(bcbs_mi.NETWORK_UNION_CHUNK_SIZE + 1)
    )
    assert not bcbs_mi.is_network_filter_value(oversized_union)


def _phase_lock_requests(carrier_source, harness):
    specs = (
        (
            "PractitionerRole",
            directory.ProviderDirectoryPractitionerRole,
            "nat-u0-off-0",
            "bcbsm_healthsparq|network-BCBSA_DFLT",
        ),
        ("OrganizationAffiliation", directory.ProviderDirectoryOrganizationAffiliation, "oa-off-0", None),
        ("Organization", directory.ProviderDirectoryOrganization, "org-off-0", None),
    )
    return [
        _plan_request(
            carrier_source,
            harness,
            rt,
            model,
            partitions=[{"id": pid, "n": net, "st": 0, "en": 10, "o": 0, "p": 0, "r": 0, "s": "a"}],
            page_count=10,
            run_id="run-phase-order",
        )
        for rt, model, pid, net in specs
    ]


def test_resource_phase_lock_serializes_org_oa_pr_in_order(monkeypatch, carrier_source):
    """Concurrent BCBSM Org, OA, and PR scans execute strictly sequentially in Org -> OA -> PR order."""
    monkeypatch.setattr(
        bcbs_mi_partition,
        "_PHASE_START_DELAY_SECONDS",
        {"Organization": 0.0, "OrganizationAffiliation": 0.01, "PractitionerRole": 0.02},
    )
    events: list[tuple[str, str]] = []
    active_resources: set[str] = set()

    async def fake_fetch(_source, url, **_kwargs):
        resource_type = urlsplit(url).path.rsplit("/", 1)[-1]
        assert not (active_resources - {resource_type})
        active_resources.add(resource_type)
        events.append(("start", resource_type))
        await asyncio.sleep(0.02)
        events.append(("end", resource_type))
        active_resources.discard(resource_type)
        return (
            200,
            _search_bundle(
                [{"resource": {"resourceType": resource_type, "id": f"bcbsm_healthsparq|{resource_type}-1"}}]
            ),
            None,
            10,
        )

    harness = _FakePartitionHarness(lambda _url: (200, _search_bundle([]), None, 10))
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    async def _run_all():
        reqs = _phase_lock_requests(carrier_source, harness)
        return await asyncio.gather(*(bcbs_mi_partition.maybe_fetch_partitioned(directory, req) for req in reqs))

    outcomes = asyncio.run(_run_all())
    assert all(outcome is not None and outcome.complete and outcome.error is None for outcome in outcomes)
    assert events == [
        ("start", "Organization"),
        ("end", "Organization"),
        ("start", "OrganizationAffiliation"),
        ("end", "OrganizationAffiliation"),
        ("start", "PractitionerRole"),
        ("end", "PractitionerRole"),
    ]


def test_exact_cardinality_cover_retains_candidate_with_row_21_only(monkeypatch, carrier_source):
    """Candidate with 20 covered rows plus one uncovered row at position 21 is retained by exact union proof."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    cover_id = "bcbsm_healthsparq|network-BCBSA_DFLT"
    subset_id = "bcbsm_healthsparq|network-BCBSAPPO"
    extra_id = "bcbsm_healthsparq|network-BCBSACUSTOM"
    rows_by_net = {
        cover_id: {f"pr-{idx}" for idx in range(20)},
        subset_id: {f"pr-{idx}" for idx in range(20)},
        extra_id: {f"pr-{idx}" for idx in range(21)},
    }

    def handler(url):
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        tokens = [tok.split("/", 1)[-1] for tok in query_by_name.get("network", "").split(",") if tok]
        union_rows = sorted(set().union(*(rows_by_net.get(tok, set()) for tok in tokens)))
        if offset < len(union_rows):
            return (
                200,
                _search_bundle(
                    [
                        {
                            "resource": {
                                "resourceType": "PractitionerRole",
                                "id": f"bcbsm_healthsparq|{union_rows[offset]}",
                            }
                        }
                    ]
                ),
                None,
                10,
            )
        return 200, _search_bundle([]), None, 10

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)

    async def _check():
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(
            directory,
            _national_plan_request(
                carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
            ),
        )
        return await bcbs_mi_plan._find_uncovered_national_networks(runner, [cover_id], [subset_id, extra_id])

    uncovered_ids, cover_count, err = asyncio.run(_check())
    assert err is None and cover_count == 20 and uncovered_ids == [extra_id]


def test_exact_cardinality_cover_retains_candidate_on_repeated_slow_empties(monkeypatch, carrier_source):
    """Repeated suspect slow empty responses at offset N are treated as inconclusive and retain the candidate."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    cover_id = "bcbsm_healthsparq|network-BCBSA_DFLT"
    flaky_id = "bcbsm_healthsparq|network-BCBSACUSTOM"

    def handler(url):
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        tokens = [tok.split("/", 1)[-1] for tok in query_by_name.get("network", "").split(",") if tok]
        if flaky_id in tokens and offset == 20:
            return 200, _search_bundle([]), None, bcbs_mi_partition._SUSPECT_TIMEOUT_MS + 500
        total_rows = 25 if flaky_id in tokens else 20
        if offset < total_rows:
            return (
                200,
                _search_bundle(
                    [{"resource": {"resourceType": "PractitionerRole", "id": f"bcbsm_healthsparq|pr-{offset}"}}]
                ),
                None,
                10,
            )
        return 200, _search_bundle([]), None, 10

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)

    async def _check():
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(
            directory,
            _national_plan_request(
                carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
            ),
        )
        return await bcbs_mi_plan._find_uncovered_national_networks(runner, [cover_id], [flaky_id])

    uncovered_ids, cover_count, err = asyncio.run(_check())
    assert err is None and cover_count == 20 and uncovered_ids == [flaky_id]


def test_resume_rebuilds_legacy_oversized_union_plan(monkeypatch, carrier_source):
    """Resuming a saved checkpoint with a legacy >8-network union rebuilds bounded <=8-network groups."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    legacy_union = ",".join(f"bcbsm_healthsparq|network-BCBSA{idx:02d}" for idx in range(12))
    harness = _FakePartitionHarness(_build_national_plan_handler())
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())

    req = _plan_request(
        carrier_source,
        harness,
        "PractitionerRole",
        directory.ProviderDirectoryPractitionerRole,
        partitions=[{"id": "nat-u0-off-0", "n": legacy_union, "st": 0, "en": 100, "o": 0, "p": 0, "r": 0, "s": "a"}],
        page_count=100,
        run_id="run-legacy-rebuild",
    )

    async def _check():
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        early = await runner._prepare_plan()
        return early, runner.plan_by_field["partitions"]

    early, rebuilt_parts = asyncio.run(_check())
    assert early is None
    assert rebuilt_parts and all(
        len((part["n"] or "").split(",")) <= bcbs_mi.NETWORK_UNION_CHUNK_SIZE for part in rebuilt_parts
    )


def test_run_runtime_preserves_locked_phase_runtime_on_eviction(carrier_source):
    """Evicting idle cached runtimes never drops an active runtime whose phase lock is held."""

    async def _check():
        harness = _FakePartitionHarness(lambda _u: (200, _search_bundle([]), None, 10))
        req0 = _national_plan_request(carrier_source, harness, "Organization", directory.ProviderDirectoryOrganization)
        rt0 = bcbs_mi_partition._run_runtime(req0)
        await rt0.resource_phase_lock.acquire()
        try:
            for idx in range(bcbs_mi_partition._MAX_ACTIVE_RUNTIMES + 2):
                other = bcbs_mi_partition.BcbsMiPartitionRequest(
                    **{**req0.__dict__, "run_id": f"run-other-{idx}", "checkpoint_context": None}
                )
                bcbs_mi_partition._run_runtime(other)
            assert bcbs_mi_partition._run_runtime(req0) is rt0
        finally:
            rt0.resource_phase_lock.release()

    asyncio.run(_check())


def test_deep_offset_empty_requires_lightweight_probes(monkeypatch, carrier_source):
    """Deep-offset 5.8-12s empties run all retries plus 2 lightweight probes before confirming end."""
    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))

    def _run_deep_empty(elapsed_values: list[int]):
        fetch_urls: list[str] = []

        def handler(url):
            idx = min(len(fetch_urls), len(elapsed_values) - 1)
            fetch_urls.append(url)
            return 200, _search_bundle([]), None, elapsed_values[idx]

        harness = _FakePartitionHarness(handler)
        monkeypatch.setattr(directory, "_save_pagination_checkpoint", harness.save)
        monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
        monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_a, **_k: contextlib.nullcontext())
        part_by_field = {
            "id": "nat-u0-off-5500000",
            "n": "bcbsm_healthsparq|network-BCBSA_DFLT",
            "st": 5_500_000,
            "en": None,
            "o": 5_500_000,
            "p": 0,
            "r": 0,
            "s": "a",
        }
        req = _plan_request(
            carrier_source,
            harness,
            "PractitionerRole",
            directory.ProviderDirectoryPractitionerRole,
            partitions=[part_by_field],
            page_count=100,
            run_id=f"run-deep-{elapsed_values[0]}-{len(elapsed_values)}",
        )
        return asyncio.run(bcbs_mi_partition.maybe_fetch_partitioned(directory, req)), fetch_urls

    for elapsed_values in ([6700], [6700, 100]):
        confirmed, confirmed_urls = _run_deep_empty(elapsed_values)
        assert confirmed is not None and confirmed.complete and confirmed.error is None
        lw_count = sum("_count=1&" in fetch_url or fetch_url.endswith("_count=1") for fetch_url in confirmed_urls)
        assert len(confirmed_urls) == 7 and lw_count == 2
    slow_timeout, _ = _run_deep_empty([13000])
    assert (
        slow_timeout is not None and not slow_timeout.complete and slow_timeout.error == "bcbs_mi_false_empty_exhausted"
    )


def _mi_cover_plan_handler(rows_by_net: dict[str, set[str]], *, slow_empty_net: str | None = None):
    mi_org_entries = [
        {
            "resource": {
                "resourceType": "Organization",
                "id": nid,
                "partOf": {"reference": f"Organization/{bcbs_mi.BCBSMI_INSURER_RAW_ID}"},
            }
        }
        for nid in rows_by_net
    ]

    def handler(url):
        parsed = urlsplit(url)
        query_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        if parsed.path.endswith("/Organization"):
            if query_by_name.get("type") == "ntwk":
                return 200, _search_bundle(mi_org_entries), None, 10
            return 200, _search_bundle([]), None, 10
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        tokens = [tok.split("/", 1)[-1] for tok in query_by_name.get("network", "").split(",") if tok]
        if slow_empty_net and slow_empty_net in tokens and offset == 20:
            return 200, _search_bundle([]), None, bcbs_mi_partition._SUSPECT_TIMEOUT_MS + 500
        union_rows = sorted(set().union(*(rows_by_net.get(tok, set()) for tok in tokens)))
        if offset < len(union_rows):
            entries = [
                {"resource": {"resourceType": "PractitionerRole", "id": f"bcbsm_healthsparq|{union_rows[offset]}"}}
            ]
            return 200, _search_bundle(entries), None, 10
        return 200, _search_bundle([]), None, 10

    return handler


def test_mi_cover_exact_subset_prunes_covered_and_clusters_remainders(monkeypatch, carrier_source):
    """MI exact-cardinality cover prunes proved subsets/empty networks and orders remainders by overlap clusters."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    cover_rows = {f"pr-{idx:02d}" for idx in range(20)}
    rows_by_net = {
        "bcbsm_healthsparq|network-MIPPO": set(cover_rows),
        "bcbsm_healthsparq|network-TRAD": set(cover_rows),
        "bcbsm_healthsparq|network-UMPREMCARET2": set(cover_rows),
        "bcbsm_healthsparq|network-MAPPO": set(cover_rows),
        "bcbsm_healthsparq|network-BPP": set(cover_rows),
        "bcbsm_healthsparq|network-PPO": {f"pr-{idx:02d}" for idx in range(10)},
        "bcbsm_healthsparq|network-BCNCOMM": set(cover_rows),
        "bcbsm_healthsparq|network-M031T1": set(),
        "bcbsm_healthsparq|network-M999NEW": {*cover_rows, "pr-extra-new"},
        "bcbsm_healthsparq|network-M087T1": {*cover_rows, "pr-extra-m087"},
        "bcbsm_healthsparq|network-M074T1": {*cover_rows, "pr-extra-m074"},
        "bcbsm_healthsparq|network-M526T1": {*cover_rows, "pr-extra-m526"},
        "bcbsm_healthsparq|network-M069T1": {*cover_rows, "pr-extra-m069"},
        "bcbsm_healthsparq|network-MFLAKY": set(cover_rows),
    }
    harness = _FakePartitionHarness(
        _mi_cover_plan_handler(rows_by_net, slow_empty_net="bcbsm_healthsparq|network-MFLAKY")
    )
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)

    async def _build():
        req = _national_plan_request(
            carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        return await bcbs_mi_plan.initialize_practitioner_role_plan(runner)

    plan_by_field, err = asyncio.run(_build())
    assert err is None and plan_by_field is not None
    bcbs_mi.validate_partition_plan(plan_by_field, "PractitionerRole", bcbs_mi.PAGE_COUNT)
    cov_by_field = plan_by_field["coverage"]
    assert cov_by_field["mi_cover_network_count"] == 5
    assert cov_by_field["mi_verified_covered_count"] == 3
    assert cov_by_field["mi_remainder_network_count"] == 6
    assert cov_by_field["mi_cover_exact_rows"] == 20
    filters = list(dict.fromkeys(part["n"] for part in plan_by_field["partitions"]))
    assert filters == [
        ",".join(bcbs_mi.BCBSMI_COVER_NETWORKS),
        ",".join(
            [
                "bcbsm_healthsparq|network-M069T1",
                "bcbsm_healthsparq|network-M526T1",
                "bcbsm_healthsparq|network-M074T1",
                "bcbsm_healthsparq|network-M087T1",
                "bcbsm_healthsparq|network-M999NEW",
                "bcbsm_healthsparq|network-MFLAKY",
            ]
        ),
    ]


def test_exact_subset_fails_open_on_truncation_at_n_minus_1(monkeypatch, carrier_source):
    """Silent relay truncation where both N and N-1 return empty retains the candidate fail-open."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
    cover_id = "bcbsm_healthsparq|network-MIPPO"
    truncated_id = "bcbsm_healthsparq|network-MTRUNC"

    def handler(url):
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(query_by_name.get("_getpagesoffset", "0"))
        tokens = [tok.split("/", 1)[-1] for tok in query_by_name.get("network", "").split(",") if tok]
        limit = 10 if truncated_id in tokens else 20
        if offset < limit:
            entries = [{"resource": {"resourceType": "PractitionerRole", "id": f"bcbsm_healthsparq|pr-{offset}"}}]
            return 200, _search_bundle(entries), None, 10
        return 200, _search_bundle([]), None, 10

    harness = _FakePartitionHarness(handler)
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)

    async def _check():
        req = _national_plan_request(
            carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        return await bcbs_mi_plan._find_uncovered_mi_networks(runner, [cover_id], [truncated_id])

    uncovered_ids, cover_count, err = asyncio.run(_check())
    assert err is None and cover_count == 20 and uncovered_ids == [truncated_id]


def test_phase_start_delays_guarantee_org_oa_pr_order():
    """Phase start delays space Organization, OrganizationAffiliation, and PractitionerRole beyond DB read jitter."""
    delays_by_type = bcbs_mi_partition._PHASE_START_DELAY_SECONDS
    assert delays_by_type["Organization"] == 0.0
    assert delays_by_type["OrganizationAffiliation"] >= 0.5
    assert delays_by_type["PractitionerRole"] - delays_by_type["OrganizationAffiliation"] >= 0.5


class _FakePrewarmConnection:
    def __init__(self, entries: list[dict[str, str]]):
        self.entries = entries
        self.cursor_calls: list[tuple[str, tuple]] = []

    async def cursor(self, query: str, *args, **_kwargs):
        self.cursor_calls.append((query, args))
        for entry in self.entries:
            yield entry


def _patch_fake_prewarm_storage(monkeypatch, fake_conn: _FakePrewarmConnection, state_by_field: dict[str, object]):
    from types import SimpleNamespace

    from process import provider_directory_generic_source_policy as source_policy
    from process import provider_directory_generic_source_storage as source_storage

    @contextlib.asynccontextmanager
    async def fake_source_tx(_db):
        if state_by_field["should_raise"]:
            raise RuntimeError("transient_prewarm_error")
        yield

    @contextlib.asynccontextmanager
    async def fake_owner_tx(_db):
        yield SimpleNamespace(connection=fake_conn, policy=SimpleNamespace(schema="fhir_test"))

    async def fake_resolve(_db, _dir, dataset_id):
        return SimpleNamespace(identity={"dataset_id": dataset_id})

    async def fake_locked(_conn, _policy, _identity, **_kwargs):
        return {"ordinal": state_by_field["ordinal"], "resets": {"*": 0}, "tables": {}}

    async def fake_verify(_conn, _policy, _binding):
        return None

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(source_policy, "source_transaction", fake_source_tx)
    monkeypatch.setattr(source_policy, "source_owner_transaction", fake_owner_tx)
    monkeypatch.setattr(source_storage, "resolve_existing_source_candidate", fake_resolve)
    monkeypatch.setattr(source_storage, "_locked", fake_locked)
    monkeypatch.setattr(source_storage, "_verify_tables", fake_verify)
    monkeypatch.setattr(source_storage, "_transition_observation_relation", lambda _p, _b: '"fhir_test"."cand_ra"')


def test_resume_prewarm_committed_ids_loads_once_and_fails_open(monkeypatch, carrier_source):
    """Resume prewarm loads persisted candidate digests once, honors max_cache and ordinal=0, and fails open."""
    from types import SimpleNamespace

    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    harness = _FakePartitionHarness(lambda _u: (200, _search_bundle([]), None, 10))
    fake_conn = _FakePrewarmConnection(
        [
            {"resource_type": "Organization", "resource_id": "org-1"},
            {"resource_type": "Organization", "resource_id": "org-2"},
            {"resource_type": "Location", "resource_id": "loc-1"},
        ]
    )
    state_by_field = {"ordinal": 5, "should_raise": False}
    _patch_fake_prewarm_storage(monkeypatch, fake_conn, state_by_field)

    def _runner(run_id: str):
        req = _national_plan_request(carrier_source, harness, "Organization", directory.ProviderDirectoryOrganization)
        req = bcbs_mi_partition.BcbsMiPartitionRequest(**{**req.__dict__, "run_id": run_id, "checkpoint_context": None})
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        runner.fast_path = SimpleNamespace(dataset_id="pdds_prewarm_test")
        return runner

    async def _exercise():
        r_resumed = _runner("run-prewarm-resumed")
        loaded_first = await bcbs_mi_plan.prewarm_committed_ids(r_resumed, max_cache=2)
        loaded_second = await bcbs_mi_plan.prewarm_committed_ids(r_resumed, max_cache=2)
        assert loaded_first == 2 and loaded_second == 0 and len(fake_conn.cursor_calls) == 1
        assert r_resumed._is_committed_raw_resource({"resourceType": "Organization", "id": "bcbsm_healthsparq|org-1"})
        assert r_resumed._is_committed_raw_resource({"resourceType": "Organization", "id": "bcbsm_healthsparq|org-2"})
        assert not r_resumed._is_committed_raw_resource({"resourceType": "Location", "id": "bcbsm_healthsparq|loc-1"})

        state_by_field["ordinal"] = 0
        r_fresh = _runner("run-prewarm-fresh")
        assert await bcbs_mi_plan.prewarm_committed_ids(r_fresh, max_cache=10) == 0
        assert len(fake_conn.cursor_calls) == 1

        state_by_field["ordinal"] = 5
        state_by_field["should_raise"] = True
        r_err = _runner("run-prewarm-failopen")
        assert await bcbs_mi_plan.prewarm_committed_ids(r_err, max_cache=10) == 0
        assert r_err.runtime.is_committed_ids_prewarmed is True

    asyncio.run(_exercise())


class _SlowPrewarmConnection:
    async def cursor(self, _query: str, *_args, **_kwargs):
        yield {"resource_type": "Organization", "resource_id": "org-partial"}
        await asyncio.sleep(0.5)
        yield {"resource_type": "Organization", "resource_id": "org-late"}


def test_resume_prewarm_bounds_by_deadline_and_retains_partial_digests(monkeypatch, carrier_source):
    """Prewarm honors remaining deadline_at budget, keeps valid partial digests on timeout, and preserves cancel."""
    from types import SimpleNamespace

    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan
    from process.control_cancel import ImportCancelledError

    harness = _FakePartitionHarness(lambda _u: (200, _search_bundle([]), None, 10))
    state_by_field = {"ordinal": 5, "should_raise": False}
    _patch_fake_prewarm_storage(monkeypatch, _SlowPrewarmConnection(), state_by_field)

    def _runner(run_id: str, *, deadline_at: float | None = None, cancel_ctx=None):
        req = _national_plan_request(carrier_source, harness, "Organization", directory.ProviderDirectoryOrganization)
        req = bcbs_mi_partition.BcbsMiPartitionRequest(
            **{
                **req.__dict__,
                "run_id": run_id,
                "checkpoint_context": None,
                "deadline_at": deadline_at,
                "cancel_ctx": cancel_ctx,
            }
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        runner.fast_path = SimpleNamespace(dataset_id="pdds_prewarm_budget")
        return runner

    async def _exercise():
        r_expired = _runner("run-prewarm-expired", deadline_at=time.monotonic() - 1.0)
        assert await bcbs_mi_plan.prewarm_committed_ids(r_expired, max_cache=10) == 0
        assert not r_expired.runtime.is_committed_ids_prewarmed

        r_timeout = _runner("run-prewarm-timeout", deadline_at=time.monotonic() + 0.05)
        loaded = await bcbs_mi_plan.prewarm_committed_ids(r_timeout, max_cache=10)
        assert loaded == 1
        assert r_timeout._is_committed_raw_resource(
            {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-partial"}
        )
        assert not r_timeout._is_committed_raw_resource(
            {"resourceType": "Organization", "id": "bcbsm_healthsparq|org-late"}
        )

        async def _raise_cancel(_ctx, _task):
            raise ImportCancelledError("cancelled")

        monkeypatch.setattr(directory, "_raise_if_resource_import_cancelled", _raise_cancel)
        r_cancel = _runner("run-prewarm-cancel", cancel_ctx={"run_id": "r"})
        with pytest.raises(ImportCancelledError):
            await bcbs_mi_plan.prewarm_committed_ids(r_cancel, max_cache=10)

    asyncio.run(_exercise())


def test_exact_count_transient_failure_fails_open_and_preserves_deadline(monkeypatch, carrier_source):
    """Nonfatal exact-count errors retain candidates fail-open while deadline failures still abort plan init."""
    from process import provider_directory_bcbs_mi_plan as bcbs_mi_plan

    monkeypatch.setattr(bcbs_mi_partition, "_LOCAL_TRANSIENT_RETRY_DELAYS", (0.0,))
    monkeypatch.setattr(bcbs_mi_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0,))
    harness = _FakePartitionHarness(lambda _u: (503, None, None, 10))
    monkeypatch.setattr(directory, "_fetch_source_json", harness.fetch)
    cover_ids = ["bcbsm_healthsparq|network-MIPPO"]
    candidate_ids = ["bcbsm_healthsparq|network-M069T1", "bcbsm_healthsparq|network-M526T1"]

    async def _check(deadline_at: float | None):
        req = _national_plan_request(
            carrier_source, harness, "PractitionerRole", directory.ProviderDirectoryPractitionerRole
        )
        req = bcbs_mi_partition.BcbsMiPartitionRequest(
            **{**req.__dict__, "run_id": f"run-count-{deadline_at is not None}", "deadline_at": deadline_at}
        )
        runner = bcbs_mi_partition.BcbsMiPartitionRunner(directory, req)
        return await bcbs_mi_plan._find_uncovered_mi_networks(runner, cover_ids, candidate_ids)

    uncovered_ids, cover_count, err = asyncio.run(_check(None))
    assert err is None and cover_count is None and uncovered_ids == candidate_ids
    dl_uncovered, dl_count, dl_err = asyncio.run(_check(time.monotonic() - 1.0))
    assert dl_uncovered is None and dl_count is None and dl_err is not None and dl_err.is_deadline


def _stored_bcbs_mi_candidate(source_ids: object) -> object:
    return source_storage._StoredCandidate(
        identity={"dataset_id": "pdds_test", "metadata": {"source_ids": source_ids, "selected_resources": []}},
        resource_hash_contract="semantic_content_v4",
        semantic_projection_as_of="2026-12-05",
    )


def _synthetic_conflicting_org_observations() -> list[dict[str, object]]:
    import json

    from process.provider_directory_organization_hash import canonical_organization_payload

    first_org = canonical_organization_payload(
        {
            "resource_id": "organization-1",
            "name": "Example Clinic",
            "active": True,
            "npi": 1111111112,
            "type_codes": [{"code": "prvgrp", "display": "Provider Group", "system": None}],
        }
    )
    second_org = canonical_organization_payload(
        {**first_org, "npi": 2222222224, "type_codes": [{"code": "fac", "display": "Facility", "system": None}]}
    )
    return [
        {
            "dataset_id": "pdds_test",
            "resource_type": "Organization",
            "resource_id": "organization-1",
            "payload_hash": directory.resource_payload_sha256_for_contract(
                payload_by_field, "semantic_content_v4", resource_type="Organization"
            ),
            "payload_json": json.dumps(payload_by_field),
            "acquired_resource_sha256": None,
        }
        for payload_by_field in (first_org, second_org)
    ]


def test_bcbs_mi_live_candidate_keeps_latest_observation_on_replay(monkeypatch):
    """Keep the newest observation for BCBS Michigan live candidates while failing closed elsewhere."""
    from types import SimpleNamespace

    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    live_candidate = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=f"{BASE}/"),
    )
    unrelated = SimpleNamespace(
        source_ids=("pdfhir_unrelated",),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base="https://other.example.test/fhir"),
    )
    missing_ctx = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=None,
    )
    assert completion._uses_latest_observation_merge(directory, live_candidate) is True
    assert completion._uses_latest_observation_merge(directory, unrelated) is False
    assert completion._uses_latest_observation_merge(directory, missing_ctx) is False

    _, merge = completion._resource_callbacks(directory, live_candidate)
    for resource_type in ("Organization", "Practitioner", "Location", "PractitionerRole"):
        earlier_by_field = {
            "resource_type": resource_type,
            "resource_id": "id-1",
            "payload_hash": "a" * 64,
            "payload_json": {},
        }
        later_by_field = {
            "resource_type": resource_type,
            "resource_id": "id-1",
            "payload_hash": "b" * 64,
            "payload_json": {},
        }
        assert merge(earlier_by_field, later_by_field) is later_by_field

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: True)
    assert completion._uses_latest_observation_merge(directory, live_candidate) is False


def test_bcbs_mi_stored_candidate_merge_policy(monkeypatch):
    """Allow authenticated BCBS Michigan _StoredCandidate bindings and reject spoofed or mixed ones."""
    from types import SimpleNamespace

    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    stored_candidate = _stored_bcbs_mi_candidate([SOURCE_ID])
    assert completion._uses_latest_observation_merge(directory, stored_candidate) is True

    class _StoredSubclass(source_storage._StoredCandidate):
        pass

    spoofed_subclass = _StoredSubclass(
        identity={"dataset_id": "pdds_test", "metadata": {"source_ids": [SOURCE_ID], "selected_resources": []}},
        resource_hash_contract="semantic_content_v4",
        semantic_projection_as_of="2026-12-05",
    )
    spoofed_obj = SimpleNamespace(
        identity={"dataset_id": "pdds_test", "metadata": {"source_ids": [SOURCE_ID]}},
        resource_hash_contract="semantic_content_v4",
        checkpoint_context=None,
    )
    medica_id = directory.source_selection.medica.SOURCE_ID
    for rejected in (
        spoofed_subclass,
        spoofed_obj,
        _stored_bcbs_mi_candidate([]),
        _stored_bcbs_mi_candidate(["pdfhir_unrelated"]),
        _stored_bcbs_mi_candidate([SOURCE_ID, medica_id]),
    ):
        assert completion._uses_latest_observation_merge(directory, rejected) is False

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: True)
    assert completion._uses_latest_observation_merge(directory, stored_candidate) is False


def test_bcbs_mi_stored_candidate_reduces_conflicting_organizations(monkeypatch):
    """Reduce conflicting Organization observations to the latest row for a BCBS Michigan _StoredCandidate."""
    from process import provider_directory_generic_source_adapters as adapters
    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    observations = _synthetic_conflicting_org_observations()

    async def _stream():
        for row in observations:
            yield row

    prepare, merge = adapters._family_callbacks(directory, _stored_bcbs_mi_candidate([SOURCE_ID]))

    async def _collect():
        return [
            row async for row in adapters._reduced_rows(_stream(), dataset_id="pdds_test", prepare=prepare, merge=merge)
        ]

    reduced = asyncio.run(_collect())
    assert len(reduced) == 1
    assert reduced[0]["payload_hash"] == observations[-1]["payload_hash"]
