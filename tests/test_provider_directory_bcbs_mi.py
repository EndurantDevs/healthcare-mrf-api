# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross Blue Shield of Michigan public FHIR directory normalization, partitioning, and reference closure."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import re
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
        network_tuples = roles_by_network.get(network, [])
        if (
            network == "Organization/bcbsm_healthsparq|network-MIPPO"
            and offset == 2
            and count > 1
            and not state_by_key["injected"]
        ):
            state_by_key["injected"] = True
            return 200, _search_bundle([]), None, 6500
        slice_tuples = network_tuples[offset : offset + count]
        entries = _role_bundle_entries(network, slice_tuples, include_nodes=count > 1)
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
    """BCBSM request slots ignore isolated 503s, back off on clusters or 429, and recover quickly."""
    from process import provider_directory_fhir_response as fhir_response

    slots = fhir_response._BcbsMiRequestSlots(32)
    assert slots.limit == 24

    async def _exercise():
        async def ok():
            return 200, {"resourceType": "Bundle"}, None, 10

        async def http_503():
            return 503, None, None, 10

        async def http_500():
            return 500, None, None, 10

        async def http_429():
            return 429, None, None, 10

        await slots.send(directory, ok, {})
        await slots.send(directory, http_503, {})
        await slots.send(directory, http_500, {})
        await slots.send(directory, http_503, {})
        await slots.send(directory, http_500, {})
        await slots.send(directory, http_503, {})
        assert slots.limit == 24
        for _ in range(2):
            await slots.send(directory, http_503, {})
        assert slots.limit == 12
        slots.last_reduced_at = None
        await slots.send(directory, http_429, {})
        assert slots.limit == 6
        for _ in range(slots.RECOVERY_CLEAN_RESPONSES):
            await slots.send(directory, ok, {})
        assert slots.limit == 8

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
