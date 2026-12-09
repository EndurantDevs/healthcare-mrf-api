# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the HealthPartners Provider Directory FHIR R4 source."""

from __future__ import annotations

import copy
import importlib
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_healthpartners as healthpartners
from process import provider_directory_uhc_scan as uhc_scan
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest
from scripts.research.provider_directory_endpoint_acquisition_support import acquisition_metric_errors

directory = importlib.import_module("process.provider_directory_fhir")
BASE = healthpartners.API_BASE


@pytest.fixture
def hp_seed():
    return next(row for row in directory.source_selection.configured_seed_rows() if row["api_base"] == BASE)


@pytest.fixture
def hp_source(hp_seed):
    return directory._source_row_from_seed(hp_seed)


def _synthetic_include_bundle() -> dict:
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [
            {
                "fullUrl": f"{BASE}/PractitionerRole/role-1",
                "resource": {
                    "resourceType": "PractitionerRole",
                    "id": "role-1",
                    "active": True,
                    "practitioner": {"reference": "Practitioner/pract-1"},
                    "organization": {"reference": "Organization/org-1"},
                    "location": [{"reference": "Location/loc-1"}],
                },
                "search": {"mode": "match"},
            },
            {
                "fullUrl": f"{BASE}/Practitioner/pract-1",
                "resource": {
                    "resourceType": "Practitioner",
                    "id": "pract-1",
                    "active": True,
                    "name": [{"family": "Sample", "given": ["Alex"]}],
                    "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893"}],
                },
                "search": {"mode": "include"},
            },
            {
                "fullUrl": f"{BASE}/Organization/org-1",
                "resource": {"resourceType": "Organization", "id": "org-1", "active": True, "name": "Clinic One"},
                "search": {"mode": "include"},
            },
            {
                "fullUrl": f"{BASE}/Location/loc-1",
                "resource": {
                    "resourceType": "Location",
                    "id": "loc-1",
                    "status": "active",
                    "name": "Clinic Site",
                    "address": {"line": ["100 Main St"], "city": "Minneapolis", "state": "MN", "postalCode": "55401"},
                },
                "search": {"mode": "include"},
            },
            {
                "fullUrl": f"{BASE}/Endpoint/ep-1",
                "resource": {"resourceType": "Endpoint", "id": "ep-1", "status": "active"},
                "search": {"mode": "include"},
            },
            {
                "resource": {
                    "resourceType": "OperationOutcome",
                    "issue": [{"severity": "warning", "code": "informational", "diagnostics": "note"}],
                },
                "search": {"mode": "outcome"},
            },
        ],
    }


def _collect_missing_references(stored_rows_by_type: dict[str, dict[str, dict]], fields_by_source: dict) -> list:
    missing_keys: list[tuple[str, str]] = []
    for source_type, target_map in fields_by_source.items():
        for stored_row in stored_rows_by_type.get(source_type, {}).values():
            for target_type, fields in target_map.items():
                missing_keys.extend(
                    _missing_refs_for_row(stored_row, target_type, fields, stored_rows_by_type.get(target_type, {}))
                )
    return sorted(set(missing_keys))


def _missing_refs_for_row(
    stored_row: dict, target_type: str, fields: tuple[str, ...], present_by_id: dict[str, dict]
) -> list[tuple[str, str]]:
    unresolved_keys: list[tuple[str, str]] = []
    for field in fields:
        value = stored_row.get(field)
        refs = value if isinstance(value, list) else ([value] if value else [])
        for ref in refs:
            rid = ref.split("/", 1)[1]
            if rid not in present_by_id:
                unresolved_keys.append((target_type, rid))
    return unresolved_keys


def _patch_fake_storage(monkeypatch, stored_rows_by_type: dict[str, dict[str, dict]], missing_fn) -> None:
    async def fake_stored_rows(_dir, _dataset_id, resource_type):
        for stored_row in list(stored_rows_by_type.get(resource_type, {}).values()):
            yield stored_row

    async def fake_stored_counts(_dir, _dataset_id, resource_types):
        return {rt: len(stored_rows_by_type.get(rt, {})) for rt in resource_types}

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(uhc_scan, "stored_resource_counts", fake_stored_counts)
    monkeypatch.setattr(uhc_scan, "missing_references_since", missing_fn)


def _closure_seed_storage() -> dict[str, dict[str, dict]]:
    return {
        "InsurancePlan": {
            "plan-1": {
                "resource_id": "plan-1",
                "network_refs": ["Organization/net-1"],
                "owned_by_ref": "Organization/payer-1",
            }
        },
        "OrganizationAffiliation": {
            "oa-1": {
                "resource_id": "oa-1",
                "organization_ref": "Organization/org-1",
                "participating_organization_ref": "Organization/org-1",
                "network_refs": ["Organization/net-1"],
                "location_refs": ["Location/loc-live", "Location/loc-dangling"],
            }
        },
        "PractitionerRole": {
            "pr-1": {
                "resource_id": "pr-1",
                "practitioner_ref": "Practitioner/pract-1",
                "organization_ref": "Organization/org-1",
                "location_refs": ["Location/loc-live"],
                "network_refs": ["Organization/net-1"],
            }
        },
        "Organization": {
            "net-1": {"resource_id": "net-1"},
            "payer-1": {"resource_id": "payer-1"},
            "org-1": {"resource_id": "org-1"},
        },
        "Practitioner": {"pract-1": {"resource_id": "pract-1"}},
        "Location": {},
    }


def _closure_batch_response(url: str) -> tuple[int, dict | None, str | None, int]:
    if "/Location?" in url:
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [
                    {
                        "fullUrl": f"{BASE}/Location/loc-live",
                        "resource": {
                            "resourceType": "Location",
                            "id": "loc-live",
                            "status": "active",
                            "name": "Live Clinic",
                            "managingOrganization": {"reference": "Organization/org-parent"},
                            "address": {
                                "line": ["200 Oak Ave"],
                                "city": "St Paul",
                                "state": "MN",
                                "postalCode": "55101",
                            },
                        },
                    }
                ],
            },
            None,
            12,
        )
    if "/Organization?" in url:
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [
                    {
                        "fullUrl": f"{BASE}/Organization/org-parent",
                        "resource": {
                            "resourceType": "Organization",
                            "id": "org-parent",
                            "active": True,
                            "name": "Parent Group",
                        },
                    }
                ],
            },
            None,
            10,
        )
    return 404, None, "unexpected", 1


def _completed_crawled_accounting() -> tuple[dict[str, dict], dict[str, set[str]]]:
    stats_by_type: dict[str, dict] = {}
    completion_by_type: dict[str, set[str]] = {}
    for resource_type in healthpartners.CRAWLED_RESOURCES:
        crawled_result = directory.ResourceFetchResult(
            model=directory.RESOURCE_MODELS_BY_TYPE[resource_type],
            rows=[],
            rows_fetched=1,
            rows_written=1,
            pages_fetched=1,
            complete=True,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
        )
        directory._record_resource_fetch_stats(stats_by_type, resource_type, crawled_result)
        directory._record_resource_completion(
            completion_by_type, resource_type, [healthpartners.SOURCE_ID], crawled_result
        )
    return stats_by_type, completion_by_type


def test_seed_catalog_manifest_and_contract_agree(hp_seed, hp_source):
    entry = next(
        row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == healthpartners.ENTRY_ID
    )
    assert entry["source_ids"] == [hp_source["source_id"]] == [healthpartners.SOURCE_ID]
    assert entry["canonical_base"] == hp_source["canonical_api_base"] == BASE
    assert entry["runnable"] and entry["profile_enabled"]
    assert hp_source["auth_type"] == "OAuth2 Client Credentials"
    assert hp_source["requires_registration"] is True
    assert hp_source["last_validated_status"] == "auth_required"
    assert hp_source["plan_name"] is None
    assert not directory._is_manual_only_source(hp_source)
    assert healthpartners.is_source(directory, hp_source)
    assert BASE in directory.PAGINATION_CHECKPOINT_API_BASES
    manifest_entry = next(row for row in load_manifest()["entries"] if row["entry_id"] == healthpartners.ENTRY_ID)
    assert manifest_entry["resources"] == entry["resources"] == list(healthpartners.ALL_RESOURCES)
    assert manifest_entry["resource_profile"] == "A6"


def test_pacing_concurrency_timeouts_and_include_start_urls(hp_source):
    assert directory._source_request_interval_seconds(hp_source) == healthpartners.REQUEST_INTERVAL_SECONDS
    assert directory._source_resource_scan_concurrency(hp_source) == healthpartners.RESOURCE_SCAN_CONCURRENCY
    assert directory.source_selection.full_refresh_page_counts(directory)[BASE] == healthpartners.PAGE_COUNT
    timeout_mins = directory.source_selection.resource_timeout_mins(directory)
    for resource in healthpartners.ALL_RESOURCES:
        assert timeout_mins[(BASE, resource)] == healthpartners.REQUEST_TIMEOUT_SECONDS
    for resource in healthpartners.CRAWLED_RESOURCES:
        url = directory._resource_start_url(hp_source, resource, page_count=1000)
        assert urlsplit(url).path.endswith("/" + resource)
        assert parse_qs(urlsplit(url).query) == {"_count": ["1000"], "_include": ["*"]}
    assert directory._source_resource_fetch_order(hp_source, list(healthpartners.CRAWLED_RESOURCES)) == list(
        healthpartners.CRAWLED_RESOURCES
    )


def test_ct_continuation_and_credentialed_rest_contract(hp_source):
    page_one = f"{BASE}/PractitionerRole?_count=1000&_include=*"
    page_two = f"{BASE}/PractitionerRole?_count=1000&_include=*&ct=syntheticCursorToken01"
    assert (
        directory._resolved_fhir_next_url(
            hp_source, page_one, page_two, resource_type="PractitionerRole", page_entry_count=1000
        )
        == page_two
    )
    assert directory._has_fhir_continuation_query(page_two) is True
    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            hp_source,
            page_one,
            "https://untrusted.example.com/fhir/PractitionerRole?_count=1000&ct=abc",
            resource_type="PractitionerRole",
            page_entry_count=1000,
        )

    assert directory.source_selection.is_credentialed_rest_source(directory, hp_source) is True
    assert directory.source_selection.retry_after_limit(directory, hp_source) is None
    assert healthpartners.cooldown_retry_cap(directory, hp_source, 2) == healthpartners.COOLDOWN_RETRY_CAP
    assert (
        directory._rest_pagination_cooldown_delay_seconds(429, None, max_delay_seconds=None, source_record=hp_source)
        == healthpartners.COOLDOWN_429_FALLBACK_SECONDS
    )

    valid_spec_by_field = {"oauth2": {"token_url": healthpartners.TOKEN_URL, "client_id": "id", "client_secret": "sec"}}
    directory.source_selection.require_credentialed_rest_spec(directory, hp_source, valid_spec_by_field)

    with pytest.raises(ValueError, match="provider_directory_credential_token_url_unapproved"):
        directory.source_selection.require_credentialed_rest_spec(
            directory,
            hp_source,
            {"oauth2": {"token_url": "https://evil.example.com/token", "client_id": "id", "client_secret": "sec"}},
        )
    with pytest.raises(ValueError, match="provider_directory_credential_query_parameters_forbidden"):
        directory.source_selection.require_credentialed_rest_spec(
            directory,
            hp_source,
            {"query_params": {"api_key": "x"}},
        )


def test_latest_observation_merge_enabled_for_healthpartners():
    class _Candidate:
        source_ids = (healthpartners.SOURCE_ID,)
        checkpoint_context = type("_Ctx", (), {"canonical_api_base": BASE})()

    assert completion._uses_latest_observation_merge(directory, _Candidate()) is True


def _manifest_entry() -> dict:
    return next(item for item in load_manifest()["entries"] if item["entry_id"] == healthpartners.ENTRY_ID)


@pytest.mark.asyncio
async def test_page_entries_persists_included_nodes_once(hp_source):
    """Identical included nodes are skipped while changed observations flow to persistence."""
    persisted_batches: list[tuple[type, list[dict]]] = []

    async def persist(model, rows):
        persisted_batches.append((model, list(rows)))
        return len(rows)

    shared_pacing_by_field: dict = {}
    source_one_by_field = {**hp_source, "_provider_directory_request_pacing_state": shared_pacing_by_field}
    source_two_by_field = {**hp_source, "_provider_directory_request_pacing_state": shared_pacing_by_field}
    bundle_by_field = _synthetic_include_bundle()
    page_url = f"{BASE}/PractitionerRole?_count=1000&_include=*"
    run_id = "run_hp_unit_1"

    matches_one = await directory.source_selection.page_entries(
        directory, source_one_by_field, "PractitionerRole", bundle_by_field, page_url, persist, run_id
    )
    assert [entry["resource"]["id"] for entry in matches_one] == ["role-1"]
    persisted_types = {directory.RESOURCE_TYPES_BY_MODEL[model] for model, _rows in persisted_batches}
    assert persisted_types == {"Practitioner", "Organization", "Location"}

    persisted_batches.clear()
    matches_two = await directory.source_selection.page_entries(
        directory, source_two_by_field, "PractitionerRole", bundle_by_field, page_url, persist, run_id
    )
    assert [entry["resource"]["id"] for entry in matches_two] == ["role-1"]
    assert persisted_batches == []

    updated_bundle_by_field = copy.deepcopy(bundle_by_field)
    updated_bundle_by_field["entry"][3]["resource"]["address"]["line"] = ["200 Updated Ave"]
    await directory.source_selection.page_entries(
        directory, source_two_by_field, "PractitionerRole", updated_bundle_by_field, page_url, persist, run_id
    )
    assert [directory.RESOURCE_TYPES_BY_MODEL[model] for model, _rows in persisted_batches] == ["Location"]
    assert persisted_batches[0][1][0]["first_line"] == "200 Updated Ave"


def _a6_metrics_payload(stats_by_type: dict[str, dict], completion_by_type: dict[str, set[str]]) -> dict:
    return {
        "source_ids": [healthpartners.SOURCE_ID],
        "source_import_sources_selected": 1,
        "source_import_groups_attempted": 1,
        "resource_fetch_completed_source_ids": {rt: sorted(ids) for rt, ids in completion_by_type.items()},
        "resource_fetch_stats": stats_by_type,
    }


@pytest.mark.asyncio
async def test_close_references_batches_missing_ids_and_records_a6_completion(hp_source, monkeypatch):
    """Batch _id closure repairs live targets, follows second-hop refs, and records A6 completion."""
    shared_pacing_by_field = {healthpartners._INCLUDE_CACHE_KEY: {"Organization/org-1": b"x"}}
    source_by_field = {
        **hp_source,
        "_endpoint_dataset_id": "pdds_hp_test_1",
        "_provider_directory_request_pacing_state": shared_pacing_by_field,
    }
    stored_rows_by_type = _closure_seed_storage()
    fetched_urls: list[str] = []

    async def fake_missing_since(_dir, _dataset_id, fields_by_source, *, watermark=None):
        return _collect_missing_references(stored_rows_by_type, fields_by_source), "wm-1"

    async def fake_fetch(_source, url, *, timeout):
        fetched_urls.append(url)
        return _closure_batch_response(url)

    async def fake_persist(model, rows):
        rt = directory.RESOURCE_TYPES_BY_MODEL[model]
        for stored_row in rows:
            stored_rows_by_type.setdefault(rt, {})[stored_row["resource_id"]] = stored_row
        return len(rows)

    _patch_fake_storage(monkeypatch, stored_rows_by_type, fake_missing_since)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in healthpartners.CRAWLED_RESOURCES}
    counts_by_type = {rt: 1 for rt in healthpartners.CRAWLED_RESOURCES}
    stats_by_type, completion_by_type = _completed_crawled_accounting()
    context_by_field = {
        "stats_by_type": stats_by_type,
        "completion_by_type": completion_by_type,
        "source_ids": [healthpartners.SOURCE_ID],
    }
    await uhc_scan.close_references(
        directory,
        source_by_field,
        fake_persist,
        diagnostics_by_type,
        counts_by_type,
        timeout=90,
        run_id="run_hp_close_1",
        completion_context=context_by_field,
    )

    assert healthpartners._INCLUDE_CACHE_KEY not in shared_pacing_by_field
    assert len(fetched_urls) == 2
    assert "/Location?_id=loc-dangling,loc-live&_count=100" in fetched_urls[0]
    assert "/Organization?_id=org-parent&_count=100" in fetched_urls[1]
    assert all(diagnostics_by_type[rt]["error"] is None for rt in healthpartners.CRAWLED_RESOURCES)
    acq = diagnostics_by_type["PractitionerRole"]["healthpartners_acquisition"]
    assert acq["reference_closure"]["Location"] == {"fetched": 1, "dangling": 1, "failed": 0}
    assert acq["reference_closure"]["Organization"] == {"fetched": 1, "dangling": 0, "failed": 0}
    assert (counts_by_type["Location"], counts_by_type["Organization"], counts_by_type["Practitioner"]) == (1, 4, 1)
    assert acquisition_metric_errors(_manifest_entry(), _a6_metrics_payload(stats_by_type, completion_by_type)) == []


@pytest.mark.asyncio
async def test_close_references_fails_closed_when_required_plan_network_is_missing(hp_source, monkeypatch):
    source_by_field = {**hp_source, "_endpoint_dataset_id": "pdds_hp_test_2"}
    stored_rows_by_type: dict[str, dict[str, dict]] = {
        "InsurancePlan": {"plan-1": {"resource_id": "plan-1", "network_refs": ["Organization/net-missing"]}},
        "OrganizationAffiliation": {},
        "PractitionerRole": {},
        "Organization": {},
        "Practitioner": {},
        "Location": {},
    }

    async def fake_missing_since(_dir, _dataset_id, _fields, *, watermark=None):
        return ([("Organization", "net-missing")] if watermark is None else []), "wm-1"

    async def fake_fetch(_source, _url, *, timeout):
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": []}, None, 10

    async def fake_persist(_model, _rows):
        return 0

    _patch_fake_storage(monkeypatch, stored_rows_by_type, fake_missing_since)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)

    diagnostics_by_type = {rt: {"complete": True, "error": None} for rt in healthpartners.CRAWLED_RESOURCES}
    counts_by_type = {rt: 1 for rt in healthpartners.CRAWLED_RESOURCES}
    stats_by_type, completion_by_type = _completed_crawled_accounting()
    await uhc_scan.close_references(
        directory,
        source_by_field,
        fake_persist,
        diagnostics_by_type,
        counts_by_type,
        timeout=90,
        run_id="run_hp_close_2",
        completion_context={
            "stats_by_type": stats_by_type,
            "completion_by_type": completion_by_type,
            "source_ids": [healthpartners.SOURCE_ID],
        },
    )

    assert all(
        diagnostics_by_type[rt]["error"] == healthpartners.REQUIRED_NETWORK_MISSING_ERROR
        for rt in healthpartners.CRAWLED_RESOURCES
    )
    assert diagnostics_by_type["InsurancePlan"]["healthpartners_acquisition"]["missing_required_networks"] == [
        "net-missing"
    ]
    for node_type in healthpartners.NODE_RESOURCES:
        assert node_type not in completion_by_type
        assert node_type not in stats_by_type


@pytest.mark.asyncio
async def test_fetch_missing_batch_recovers_after_429_cooldown(hp_source, monkeypatch):
    sleep_delays: list[float] = []
    responses = iter(
        [
            (429, None, None, 10),
            (
                200,
                {
                    "resourceType": "Bundle",
                    "type": "searchset",
                    "entry": [
                        {
                            "resource": {
                                "resourceType": "Location",
                                "id": "loc-recovered",
                                "name": "Recovered Clinic",
                            }
                        }
                    ],
                },
                None,
                15,
            ),
        ]
    )

    async def fake_sleep(delay):
        sleep_delays.append(delay)

    async def fake_fetch(_source, _url, *, timeout):
        return next(responses)

    monkeypatch.setattr(directory.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)

    parsed_rows, fetched_ids, dangling_ids, batch_failed = await healthpartners._fetch_missing_batch(
        directory,
        hp_source,
        "Location",
        ["loc-recovered"],
        timeout=90,
        run_id="run_hp_429",
    )

    assert batch_failed is False
    assert fetched_ids == {"loc-recovered"}
    assert dangling_ids == set()
    assert len(parsed_rows) == 1
    assert sleep_delays == [healthpartners.COOLDOWN_429_FALLBACK_SECONDS]


@pytest.mark.asyncio
async def test_linked_resource_import_serializes_healthpartners_requests(hp_source, monkeypatch):
    """Linked-resource GETs obey HealthPartners concurrency cap of 1 even when task concurrency is 5."""
    state_by_metric = {"in_flight": 0, "max_in_flight": 0, "fetched": 0}

    async def fake_fetch(_source, url, *, timeout):
        state_by_metric["in_flight"] += 1
        state_by_metric["max_in_flight"] = max(state_by_metric["max_in_flight"], state_by_metric["in_flight"])
        await directory.asyncio.sleep(0.01)
        state_by_metric["in_flight"] -= 1
        state_by_metric["fetched"] += 1
        rid = parse_qs(urlsplit(url).query).get("_id", [url.rsplit("/", 1)[-1]])[0]
        location_by_field = {"resourceType": "Location", "id": rid, "status": "active", "name": f"Site {rid}"}
        if "_id=" in url:
            return (
                200,
                {"resourceType": "Bundle", "type": "searchset", "entry": [{"resource": location_by_field}]},
                None,
                10,
            )
        return 200, location_by_field, None, 10

    async def fake_upsert(_model, rows, **_kwargs):
        return len(rows)

    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(directory, "_upsert_resource_rows", fake_upsert)

    rows_by_resource = {
        "PractitionerRole": [
            {
                "resource_id": "pr-1",
                "location_refs": ["Location/loc-1", "Location/loc-2", "Location/loc-3"],
            }
        ]
    }
    counts_by_type = await directory._import_linked_resource_rows(
        hp_source,
        rows_by_resource,
        per_source_limit=10,
        concurrency=5,
        timeout=90,
        run_id="run_hp_linked_1",
    )

    assert state_by_metric["fetched"] == 3
    assert state_by_metric["max_in_flight"] == 1
    assert counts_by_type["Location"] == 3
    assert directory.source_selection.linked_resource_concurrency(directory, {"api_base": BASE}, 5) == 1
    assert (
        directory.source_selection.linked_resource_concurrency(directory, {"api_base": "https://other.example/r4"}, 5)
        == 5
    )


@pytest.mark.asyncio
async def test_fetch_source_candidate_hands_429_directly_to_cooldown(hp_source, monkeypatch):
    """HealthPartners HTTP 429 exits quick retries immediately so cooldown handles Retry-After or 60s probes."""
    attempts: list[str] = []

    async def fake_attempt(_source, candidate_url, *, timeout, empty_collection_retry_delays):
        attempts.append(candidate_url)
        return (429, None, None, 10), False, True, False

    monkeypatch.setattr(directory, "_fetch_source_json_attempt", fake_attempt)
    fetch_result, smaller_page, retry_count = await directory.source_selection.fetch_source_candidate(
        directory,
        hp_source,
        f"{BASE}/PractitionerRole?_count=1000&_include=*",
        timeout=90,
        is_last_candidate=False,
    )
    assert fetch_result[0] == 429
    assert smaller_page is False
    assert retry_count == 0
    assert len(attempts) == 1
