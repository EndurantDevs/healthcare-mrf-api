# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Highmark reuses the shared importer with independent tenant scopes."""

import importlib
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from tests.test_provider_directory_capped_partition import bundle, run_fetch, unit_source_factory

_UNIT_SOURCE_FACTORY = unit_source_factory

directory = importlib.import_module("process.provider_directory_fhir")
BASE = "https://apicms.hmhs.com/fhir/v4/providers"
PARTITIONS = {"HM", "HMPAMS", "HMWVMS", "HMDE", "HMWV", "HMNY", "BCBSDE", "BCBSWY"}


@pytest.fixture
def tenant_sources():
    return {
        row["api_base"].rsplit("/", 1)[-1]: directory._source_row_from_seed(row)
        for row in directory.source_selection.configured_seed_rows()
        if row["api_base"] in directory.highmark.API_BASES
    }


def test_all_partitions_have_independent_catalog_checkpoints(tenant_sources):
    catalog_by_base = {
        row["canonical_base"]: row
        for row in provider_directory_source_catalog()["items"]
        if row["entry_id"].startswith("highmark-")
    }
    assert set(tenant_sources) == PARTITIONS
    assert set(catalog_by_base) == {f"{BASE}/{partition}" for partition in PARTITIONS}
    scope_hashes = set()
    for partition, source in tenant_sources.items():
        base = f"{BASE}/{partition}"
        entry = catalog_by_base[base]
        assert entry["source_ids"] == [source["source_id"]]
        assert entry["runnable"] and entry["profile_enabled"]
        assert entry["resources"] == list(directory.DEFAULT_RESOURCES)
        assert source["requires_api_key"] and source["requires_registration"]
        assert source["is_medicaid_mco"] == (partition in {"HMPAMS", "HMWVMS"})
        directory._assert_resource_acquisition_allowed(source, entry["resources"])
        assert directory._source_full_refresh_page_count(source, 100, 0, 0) == 500
        for resource in directory.DEFAULT_RESOURCES:
            assert directory._resource_start_url(source, resource, page_count=1000) == f"{base}/{resource}?_count=500"
        context = directory._pagination_checkpoint_context(
            source, entry["source_ids"], run_id="example-run", retry_of_run_id=None
        )
        assert context is not None and context.canonical_api_base == base
        scope_hashes.add(context.source_scope_hash)
    assert len(scope_hashes) == len(PARTITIONS)


def test_endpoint_identity_survives_key_rotation(monkeypatch, tenant_sources):
    source = tenant_sources["HM"]
    endpoint_id = directory._provider_directory_api_endpoint_row(source)["endpoint_id"]
    for key_value in (None, "synthetic-key", "rotated-synthetic-key"):
        monkeypatch.setattr(
            directory,
            "_credential_spec_for_source",
            lambda _, value=key_value: {"api_key": {"header": "x-hmhs-keyId", "value": value}} if value else {},
        )
        assert directory._provider_directory_api_endpoint_row(source)["endpoint_id"] == endpoint_id


def test_highmark_role_chunks_use_count_only_requests_and_bounded_windows(tenant_sources):
    chunk_config_by_tenant = {}
    for tenant, tenant_source in tenant_sources.items():
        config, _ = directory._last_updated_partition_config(tenant_source, "PractitionerRole")
        assert directory._last_updated_partition_config(tenant_source, "Endpoint")[0] is None
        if config is not None:
            chunk_config_by_tenant[tenant] = config
            for companion in directory.highmark.COMPANION_RESOURCES:
                companion_config, _ = directory._last_updated_partition_config(tenant_source, companion)
                assert companion_config is not None
                assert companion_config.census_mode == "unfiltered-leaf-sum-v1"
                assert companion_config.page_count == 500 and companion_config.ceiling == 4000
                assert companion_config.maximum_pages_per_window == 12
                assert directory._source_resource_timeout(tenant_source, companion, 15) >= 60
        else:
            for companion in directory.highmark.COMPANION_RESOURCES:
                assert directory._last_updated_partition_config(tenant_source, companion)[0] is None
    assert set(chunk_config_by_tenant) == {"HM", "HMDE", "HMNY", "HMWV"}

    tenant_source = tenant_sources["HM"]
    config = chunk_config_by_tenant["HM"]
    assert config.census_mode == "unfiltered-leaf-sum-v1"
    assert config.page_count == 500 and config.ceiling == 4000
    assert config.maximum_pages_per_window == 12
    assert directory._source_resource_timeout(tenant_source, "PractitionerRole", 15) >= 60
    resource_url = directory._resource_start_url(tenant_source, "PractitionerRole", page_count=500)
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    window = directory.TimeWindow("root", begin, begin + timedelta(days=1))

    def query(url):
        return parse_qs(urlsplit(url).query)

    census_query_map = {"_count": ["0"], "_summary": ["count"], "_total": ["accurate"]}
    window_query_map = {"_lastUpdated": ["ge2024-01-01T00:00:00.000000Z", "lt2024-01-02T00:00:00.000000Z"]}
    assert query(directory._last_updated_partition_unfiltered_count_url(resource_url)) == census_query_map
    assert query(directory._last_updated_partition_url(resource_url, window, page_count=500, count_only=True)) == {
        **census_query_map,
        **window_query_map,
    }
    assert query(directory._last_updated_partition_url(resource_url, window, page_count=500, count_only=False)) == {
        **window_query_map,
        "_count": ["500"],
    }


@pytest.mark.asyncio
async def test_highmark_role_chunks_follow_issued_cursor_and_reject_next_window_rows(monkeypatch, tenant_sources):
    tenant_source = tenant_sources["HM"]
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    window = directory.TimeWindow("root", begin, begin + timedelta(days=1))
    first_url = directory._last_updated_partition_url(
        f"{BASE}/HM/PractitionerRole", window, page_count=500, count_only=False
    )
    next_url = f"{BASE}/HM?_getpages=opaque%2btoken%3d&_getpagesoffset=500&_count=500"
    entry_map = {
        "resource": {
            "resourceType": "PractitionerRole",
            "id": "synthetic-role",
            "meta": {"lastUpdated": "2024-01-01T01:00:00+01:00"},
        },
    }
    continuation_bundle_map = {"resourceType": "Bundle", "entry": [entry_map]}
    first_bundle_map = {**continuation_bundle_map, "type": "searchset", "link": [{"relation": "next", "url": next_url}]}
    cross_tenant_bundle_map = {
        **first_bundle_map,
        "link": [{"relation": "next", "url": next_url.replace("/HM?", "/HMNY?")}],
    }
    outside_resource_map = {**entry_map["resource"], "meta": {"lastUpdated": "2024-01-02T00:00:00Z"}}
    outside_bundle_map = {**continuation_bundle_map, "entry": [{"resource": outside_resource_map}]}
    monkeypatch.setattr(
        directory,
        "_fetch_source_json",
        AsyncMock(
            side_effect=[
                (200, bundle_value, None, 1)
                for bundle_value in (
                    first_bundle_map,
                    continuation_bundle_map,
                    cross_tenant_bundle_map,
                    outside_bundle_map,
                )
            ]
        ),
    )

    async def fetch(url):
        return await directory._fetch_last_updated_window_page(
            tenant_source, "PractitionerRole", url, window, timeout=3
        )

    first_page = await fetch(first_url)
    assert first_page.error is None and first_page.next_url == next_url
    final_page = await fetch(first_page.next_url)
    assert final_page.error is None and final_page.next_url is None and final_page.resources == (entry_map["resource"],)
    assert (await fetch(first_url)).error == "untrusted_pagination_link"
    assert (await fetch(next_url)).error == "resource_last_updated_outside_window"


def test_issued_cursor_retains_bytes_and_partition(tenant_sources):
    source = tenant_sources["HM"]
    first = f"{BASE}/HM/PractitionerRole?_count=500"
    following = f"{BASE}/HM?_getpages=opaque%2btoken%3d&_getpagesoffset=500&_count=500"
    assert directory._resolved_fhir_next_url(source, first, following) == following
    last = following.replace("offset=500", "offset=1000")
    assert directory._resolved_fhir_next_url(source, following, last) == last
    assert directory._source_fetch_candidate_urls(following) == [following]
    for invalid in (
        following.replace("/HM?", "/HMPAMS?"),
        following.replace("/HM?", "/HM/Organization?"),
        following.replace("apicms.hmhs.com", "untrusted.example"),
        f"{BASE}/HM?_page=1",
        f"{BASE}/HM?_getpages=x&_getpages=y",
    ):
        with pytest.raises(ValueError, match="untrusted_pagination_link"):
            directory._resolved_fhir_next_url(source, first, invalid)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "next_url",
    [
        f"{BASE}/HMPAMS?_getpages=synthetic-cursor",
        f"{BASE}/HM/Organization?_getpages=synthetic-cursor",
        "https://[invalid/HM?_getpages=synthetic-cursor",
    ],
    ids=["sibling-tenant", "wrong-collection", "malformed-url"],
)
async def test_untrusted_retained_cursor_preserves_checkpoint_without_fetching(monkeypatch, tenant_sources, next_url):
    highmark_source = tenant_sources["HM"]
    context = directory._pagination_checkpoint_context(
        highmark_source, [highmark_source["source_id"]], run_id="retry-example", retry_of_run_id=None
    )
    state = directory.PaginationResumeState(
        next_url=next_url, pages_processed=1, rows_processed=500, recent_url_hashes=(), resumed=True
    )
    load = AsyncMock(return_value=state)
    fetch, save, reset, write = AsyncMock(), AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(directory, "_load_or_initialize_pagination_checkpoint", load)
    monkeypatch.setattr(directory, "_fetch_source_json", fetch)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", save)
    monkeypatch.setattr(directory, "_reset_pagination_checkpoint", reset)
    scan_outcome = await directory._fetch_resource_rows(
        highmark_source,
        "Endpoint",
        per_resource_limit=0,
        page_limit=0,
        page_count=500,
        timeout=3,
        run_id="retry-example",
        row_batch_handler=write,
        retain_rows=False,
        pagination_checkpoint=context,
    )
    load.assert_awaited_once_with(context, "Endpoint", f"{BASE}/HM/Endpoint?_count=500")
    assert (
        not scan_outcome.complete
        and scan_outcome.next_url_remaining
        and scan_outcome.error == "untrusted_pagination_link"
    )
    assert (scan_outcome.pages_fetched, scan_outcome.rows_fetched, scan_outcome.rows_written) == (1, 500, 0)
    fetch.assert_not_called()
    save.assert_not_called()
    reset.assert_not_called()
    write.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entry_kind", "links", "expected_error"),
    [
        ("Organization", [], "highmark_invalid_search_bundle"),
        ("InsurancePlan", [{"relation": "next", "url": ""}], "highmark_invalid_next_link"),
        (
            "InsurancePlan",
            [{"relation": "next", "url": f"{BASE}/HMWV?_getpages=synthetic-cursor"}],
            "untrusted_pagination_link",
        ),
    ],
)
async def test_malformed_search_page_cannot_complete_or_write(
    monkeypatch, tenant_sources, entry_kind, links, expected_error
):
    payload = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": {"resourceType": entry_kind, "id": "synthetic-plan"}}],
        "link": links,
    }
    monkeypatch.setattr(directory, "_fetch_source_json", AsyncMock(return_value=(200, payload, None, 1)))
    write = AsyncMock(return_value=1)
    result = await directory._fetch_resource_rows(
        tenant_sources["HMPAMS"],
        "InsurancePlan",
        per_resource_limit=0,
        page_limit=0,
        page_count=500,
        timeout=3,
        run_id=None,
        row_batch_handler=write,
    )
    assert result is not None and not result.complete and result.error == expected_error
    assert result.rows_fetched == 0
    write.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_bundle_type_is_only_allowed_on_issued_cursor(monkeypatch, tenant_sources):
    plan_by_field = {"resourceType": "InsurancePlan", "id": "synthetic-plan"}
    base = f"{BASE}/HMPAMS"
    cursor = f"{base}?_getpages=opaque%2btoken&_getpagesoffset=1"
    last_page_by_field = {
        "resourceType": "Bundle",
        "entry": [{"resource": {**plan_by_field, "id": "synthetic-plan-2"}}],
    }
    first_page_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": plan_by_field}],
        "link": [{"relation": "next", "url": cursor}],
    }
    fetch = AsyncMock(side_effect=[(200, first_page_by_field, None, 1), (200, last_page_by_field, None, 1)])
    monkeypatch.setattr(directory, "_fetch_source_json", fetch)
    scan_outcome = await directory._fetch_resource_rows(
        tenant_sources["HMPAMS"],
        "InsurancePlan",
        per_resource_limit=0,
        page_limit=0,
        page_count=500,
        timeout=3,
        run_id=None,
    )
    assert scan_outcome is not None and scan_outcome.complete and scan_outcome.rows_fetched == 2
    assert fetch.await_args.args[1] == cursor
    with pytest.raises(ValueError, match="highmark_invalid_search_bundle"):
        directory.highmark.search_next_link(
            directory, tenant_sources["HMPAMS"], last_page_by_field, "InsurancePlan", f"{base}/InsurancePlan"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", [None, "wrong_tenant_key", "extra_credential", "wrong_header", "missing_key", "wrong_url", "filter"]
)
async def test_window_census_sends_only_the_exact_tenant_key(monkeypatch, tenant_sources, fault):
    tenant_source = tenant_sources["HMDE"]
    resource = "PractitionerRole"
    config, _ = directory._last_updated_partition_config(tenant_source, resource)
    base = tenant_source["api_base"]
    credential_base = f"{BASE}/HM" if fault == "wrong_tenant_key" else base
    key_by_field = {"header": "X-Other-Key" if fault == "wrong_header" else "x-hmhs-keyId", "value": "example-key"}
    credential_map = {} if fault == "missing_key" else {"api_key": key_by_field}
    if fault == "extra_credential":
        credential_map["bearer_token"] = "example-token"
    monkeypatch.setattr(directory, "_load_credentials_config", lambda: {"api_bases": {credential_base: credential_map}})
    monkeypatch.setattr(directory, "_save_last_updated_partition_plan", AsyncMock())
    send = AsyncMock(return_value=(200, {"resourceType": "Bundle", "type": "searchset", "total": 31000}, None, 1))
    monkeypatch.setattr(directory, "_fetch_json_with_source_session", send)
    start_url = directory._resource_start_url(tenant_source, resource, page_count=500)
    if fault == "wrong_url":
        start_url = start_url.replace("/HMDE/", "/HM/")
    if fault == "filter":
        start_url += "&_id=example"
    state = directory.LastUpdatedPartitionState(
        None,
        directory._new_last_updated_partition_plan(config),
        directory.LastUpdatedCompletenessCensus(),
        start_url,
        0,
        0,
        None,
    )
    options = directory.LastUpdatedPartitionFetchOptions(0, 0, 60, None, None, 500, False, None, None, 0, None)
    census_result = await directory.leaf_census.pre_census(
        directory, tenant_source, resource, object, config, state, options
    )
    if fault is not None:
        assert census_result is not None and state.census.failure == "leaf_unfiltered_contract_required"
        send.assert_not_awaited()
        return
    assert census_result is None and state.census.unfiltered_pre == 31000
    assert len(state.plan.pending_count_windows()) == 2
    send.assert_awaited_once()
    url = urlsplit(send.await_args.args[1])
    assert url._replace(query="").geturl() == f"{base}/{resource}"
    assert parse_qs(url.query) == {"_count": ["0"], "_summary": ["count"], "_total": ["accurate"]}
    assert send.await_args.kwargs["extra_headers"] == {"x-hmhs-keyId": "example-key"}
    assert send.await_args.kwargs["allow_redirects"] is False


def _companion_checkpoints(context, resource, fault):
    """Represent the same-root predecessor and its independently bound plan."""
    identity_by_field = {
        "dataset_id": context.dataset_id,
        "source_ids": list(context.source_ids),
        "acquisition_root_run_id": context.acquisition_root_run_id,
        "owner_run_id": "original",
    }
    cursor_base = f"{BASE}/HMDE" if fault == "foreign_cursor" else context.canonical_api_base
    predecessor_by_field = {
        **identity_by_field,
        "state": "superseded",
        "resource_type": resource,
        "next_url": None,
        "completed_at": None,
        "pages_processed": 4,
        "rows_processed": 2000,
        "start_url_hash": "d" * 64,
        "completeness_json": {directory.highmark.RETIRED_CURSOR_KEY: f"{cursor_base}?_getpages=synthetic"},
    }
    if fault == "foreign_predecessor":
        predecessor_by_field["dataset_id"] = "different-dataset"
    return predecessor_by_field, {} if fault == "missing_successor" else identity_by_field


def _legacy_role_only_tenant(tenant_source):
    role_config = tenant_source["metadata_json"]["provider_directory_last_updated_partition_acquisition"]["resources"][
        "PractitionerRole"
    ]
    partition_by_field = {"enabled": True, "resources": {"PractitionerRole": role_config}}
    metadata_by_field = {
        **tenant_source["metadata_json"],
        "provider_directory_last_updated_partition_acquisition": partition_by_field,
    }
    return {**tenant_source, "metadata_json": metadata_by_field}


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [None, "missing_successor", "foreign_predecessor", "foreign_cursor"])
async def test_retained_companion_uses_admitted_plan_and_preserves_progress(monkeypatch, tenant_sources, fault):
    """Only the verified successor may fetch, with both kinds of progress accounted for."""
    tenant = _legacy_role_only_tenant(tenant_sources["HM"])
    base, resource = tenant["api_base"], "InsurancePlan"
    context = directory._pagination_checkpoint_context(
        tenant, [tenant["source_id"]], run_id="current", retry_of_run_id="original", pagination_root_run_id="original"
    )
    context = replace(context, dataset_id="example-dataset", lineage_verified=True)
    assert directory._last_updated_partition_config(tenant, resource) == (None, "resource_not_opted_in")
    predecessor_by_field, successor_by_field = _companion_checkpoints(context, resource, fault)
    checkpoint_fetch = AsyncMock(side_effect=[predecessor_by_field, successor_by_field])
    fetch = AsyncMock(
        return_value=directory._last_updated_partition_failure_result(
            object, None, "example", pages_fetched=5, rows_fetched=500, fetch_diagnostic={"example": True}
        )
    )
    monkeypatch.setattr(directory, "_fetch_pagination_checkpoint", checkpoint_fetch)
    monkeypatch.setattr(directory, "_fetch_last_updated_partition_resource_rows", fetch)

    async def scan():
        return await directory._fetch_resource_rows(
            tenant,
            resource,
            per_resource_limit=0,
            page_limit=0,
            page_count=500,
            timeout=3,
            run_id="current",
            pagination_checkpoint=context,
            deferred_materialization=True,
        )

    if fault:
        with pytest.raises(RuntimeError, match="provider_directory_highmark_companion_"):
            await scan()
        fetch.assert_not_awaited()
        return

    partition_result = await scan()
    fetch.assert_awaited_once()
    config = fetch.await_args.args[3]
    assert config.ceiling == 4000 and config.maximum_pages_per_window == 12
    assert directory._last_updated_window_hard_page_limit(tenant, resource, 4000) == 12
    assert (partition_result.pages_fetched, partition_result.rows_fetched) == (9, 2500)
    assert partition_result.fetch_diagnostic == {"example": True, "retained_ordinary_rows": 2000}
    completed = replace(fetch.return_value, complete=True, rows_fetched=300, error=None)
    assert directory.highmark.with_retained_companion_progress(completed, (4, 2000)).rows_fetched == 2600
    assert directory._compatible_pagination_resume_state(predecessor_by_field, context, "d" * 64) is None
    assert not directory._can_reset_empty_pagination_checkpoint(predecessor_by_field, context)
    assert directory._pagination_checkpoint_scope_identity(tenant, list(context.source_ids)) == (
        base,
        context.source_scope_hash,
    )


@pytest.mark.asyncio
async def test_highmark_key_is_required_and_used_only_in_verified_requests(monkeypatch, tenant_sources):
    selection = directory.source_selection
    source = tenant_sources["HM"]
    cursor = f"{BASE}/HM?_getpages=opaque%2Btoken&_getpagesoffset=500"
    send = AsyncMock(return_value=(200, {"resourceType": "Bundle"}, None, 1))
    monkeypatch.setattr(directory, "_fetch_json_with_source_session", send)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _: {"bearer_token": "unrelated"})
    assert (await selection.fetch_credentialed_rest_json(directory, source, cursor, timeout=5))[2] == (
        "provider_directory_credentials_unavailable"
    )
    send.assert_not_awaited()

    monkeypatch.setattr(
        directory,
        "_credential_spec_for_source",
        lambda _: {"api_key": {"header": "x-hmhs-keyId", "value": "synthetic-key"}, "bearer_token": "unrelated"},
    )
    with pytest.raises(selection.QualificationURLRejected):
        await selection.fetch_credentialed_rest_json(directory, source, cursor.replace("/HM?", "/HMWV?"), timeout=5)
    send.assert_not_awaited()
    assert (await selection.fetch_credentialed_rest_json(directory, source, cursor, timeout=5))[0] == 200
    assert send.await_args.args[1] == cursor
    assert send.await_args.kwargs == {
        "timeout": 5,
        "allow_redirects": False,
        "preserve_url_bytes": True,
        "extra_headers": {"x-hmhs-keyId": "synthetic-key"},
        "allow_gzip": True,
    }


@pytest.mark.asyncio
async def test_expired_empty_continuation_is_retryable_in_partition_windows(monkeypatch, tenant_sources):
    """Treat HTTP 200 empty continuation replies as transient while keeping page-1 failures fatal."""
    tenant_source = tenant_sources["HMDE"]
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    window = directory.TimeWindow("root", begin, begin + timedelta(days=1), count=1000)
    first_url = directory._last_updated_partition_url(
        f"{BASE}/HMDE/HealthcareService", window, page_count=500, count_only=False
    )
    continuation_url = f"{BASE}/HMDE?_getpages=synthetic-cursor&_getpagesoffset=500&_count=500"

    assert (
        directory._resource_search_payload_error(tenant_source, continuation_url, 200, None)
        == directory.highmark.EXPIRED_CONTINUATION_ERROR
    )
    assert directory._resource_search_payload_error(tenant_source, first_url, 200, None) is None

    empty_send = AsyncMock(return_value=(200, None, None, 1))
    monkeypatch.setattr(directory, "_fetch_source_json_once", empty_send)
    expired_page = await directory._fetch_last_updated_window_page(
        tenant_source, "HealthcareService", continuation_url, window, timeout=3
    )
    empty_send.assert_awaited_once()
    assert expired_page.error == directory.highmark.EXPIRED_CONTINUATION_ERROR
    assert expired_page.transient is True and expired_page.retry_not_before is not None
    window_fetch = directory.LastUpdatedWindowFetch(
        (), 2, False, error=expired_page.error, transient=True, retry_not_before=expired_page.retry_not_before
    )
    assert directory._is_partition_window_fetch_retryable(window_fetch) is True

    empty_first = await directory._fetch_last_updated_window_page(
        tenant_source, "HealthcareService", first_url, window, timeout=3
    )
    assert empty_first.error == "non_searchset_bundle" and empty_first.transient is False


@pytest.mark.asyncio
@pytest.mark.parametrize("second_cursor_expires", [False, True], ids=["recovers", "once-only"])
async def test_expired_empty_continuation_restarts_resumed_checkpoint_once(
    monkeypatch, tenant_sources, second_cursor_expires
):
    """Restart an ordinary resumed Highmark checkpoint once on cursor eviction, never twice."""
    highmark_source = tenant_sources["HMPAMS"]
    start_url = f"{BASE}/HMPAMS/InsurancePlan?_count=500"
    resumed_url = f"{BASE}/HMPAMS?_getpages=expired-cursor&_getpagesoffset=500&_count=500"
    fresh_cursor = f"{BASE}/HMPAMS?_getpages=fresh-cursor&_getpagesoffset=1&_count=500"
    context = directory._pagination_checkpoint_context(
        highmark_source,
        [highmark_source["source_id"]],
        run_id="retry-run",
        retry_of_run_id="prior-run",
        pagination_root_run_id="prior-run",
    )
    resume_state = directory.PaginationResumeState(resumed_url, 1, 500, (), resumed=True)
    first_page_by_field = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": {"resourceType": "InsurancePlan", "id": "synthetic-plan-1"}}],
        **({"link": [{"relation": "next", "url": fresh_cursor}]} if second_cursor_expires else {}),
    }
    responses = [(200, None, None, 1), (200, first_page_by_field, None, 1)]
    if second_cursor_expires:
        responses.append((200, None, None, 1))
    send, reset = AsyncMock(side_effect=responses), AsyncMock()
    monkeypatch.setattr(directory, "_load_or_initialize_pagination_checkpoint", AsyncMock(return_value=resume_state))
    monkeypatch.setattr(directory, "_fetch_source_json_once", send)
    monkeypatch.setattr(directory, "_reset_pagination_checkpoint", reset)
    monkeypatch.setattr(directory, "_save_pagination_checkpoint", AsyncMock())
    monkeypatch.setattr(directory, "source_checkpoint_transaction", lambda *_args, **_options: nullcontext())
    scan_outcome = await directory._fetch_resource_rows(
        highmark_source,
        "InsurancePlan",
        per_resource_limit=0,
        page_limit=0,
        page_count=500,
        timeout=3,
        run_id="retry-run",
        row_batch_handler=AsyncMock(return_value=1),
        retain_rows=False,
        pagination_checkpoint=context,
    )
    reset.assert_awaited_once()
    assert reset.await_args.args[1:3] == ("InsurancePlan", start_url)
    assert [call.args[1] for call in send.await_args_list[:2]] == [resumed_url, start_url]
    if second_cursor_expires:
        assert not scan_outcome.complete and scan_outcome.error == directory.highmark.EXPIRED_CONTINUATION_ERROR
    else:
        assert scan_outcome.complete and scan_outcome.error is None and scan_outcome.rows_fetched == 1


def _highmark_timeout_source(tenant_sources):
    source_by_field = {
        **tenant_sources["HMWV"],
        "_resource_hash_contract": directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        "_semantic_projection_as_of": "2024-01-03",
    }
    source_by_field["metadata_json"] = {
        **source_by_field["metadata_json"],
        directory.LAST_UPDATED_PARTITION_METADATA_KEY: {
            "enabled": True,
            "resources": {
                "Practitioner": {
                    "start": "2024-01-01T00:00:00Z",
                    "end": "2024-01-03T00:00:00Z",
                    "ceiling": 4,
                    "minimum_width_seconds": 1,
                    "boundary_precision_seconds": 1,
                    "page_count": 2,
                    "census_mode": "unfiltered-leaf-sum-v1",
                    "volatile_metadata_paths": [],
                }
            },
        },
    }
    return source_by_field


def _highmark_timeout_fetcher(
    base, fixture_entries, fail_page, timed_out_urls, *, fail_status=504, fail_error=None, fail_on_pass=1
):
    cursor_entries_by_token = {}
    pass_count_by_range = {}

    def _matching_entries(bounds):
        start_text = next(bound[2:] for bound in bounds if bound.startswith("ge"))
        end_text = next(bound[2:] for bound in bounds if bound.startswith("lt"))
        start = directory.parse_utc_instant(start_text)
        end = directory.parse_utc_instant(end_text)
        return [
            entry
            for entry in fixture_entries
            if start <= directory.parse_utc_instant(entry["meta"]["lastUpdated"]) < end
        ]

    def _fail_response():
        if fail_error is not None:
            return None, None, fail_error, 60_000
        return fail_status, None, None, 30_000

    async def _fake_fetch(_src, url, *, timeout):
        query_by_name = parse_qs(urlsplit(url).query)
        if query_by_name.get("_summary") == ["count"]:
            if not query_by_name.get("_lastUpdated"):
                return 200, bundle([], total=len(fixture_entries)), None, 1
            return 200, bundle([], total=len(_matching_entries(query_by_name["_lastUpdated"]))), None, 1
        if "_getpages" in query_by_name:
            token = query_by_name["_getpages"][0]
            matched_entries, attempt = cursor_entries_by_token[token]
            offset = int(query_by_name["_getpagesoffset"][0])
            if fail_page == 2 and len(matched_entries) == 4 and attempt >= fail_on_pass:
                timed_out_urls.append(url)
                return _fail_response()
            page_entries = matched_entries[offset : offset + 2]
            return 200, {"resourceType": "Bundle", "entry": [{"resource": entry} for entry in page_entries]}, None, 1
        range_bounds = tuple(sorted(query_by_name["_lastUpdated"]))
        attempt = pass_count_by_range.get(range_bounds, 0) + 1
        pass_count_by_range[range_bounds] = attempt
        matched_entries = _matching_entries(query_by_name["_lastUpdated"])
        if fail_page == 1 and len(matched_entries) == 4 and attempt >= fail_on_pass:
            timed_out_urls.append(url)
            return _fail_response()
        page_entries = matched_entries[:2]
        links = [{"relation": "self", "url": url}]
        if len(matched_entries) > 2:
            token = f"tok-{len(cursor_entries_by_token)}"
            cursor_entries_by_token[token] = (matched_entries, attempt)
            links.append({"relation": "next", "url": f"{base}?_getpages={token}&_getpagesoffset=2&_count=2"})
        payload_by_field = {
            "resourceType": "Bundle",
            "type": "searchset",
            "entry": [{"resource": entry} for entry in page_entries],
            "link": links,
        }
        return 200, payload_by_field, None, 1

    return _fake_fetch


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fail_page", "fail_status", "fail_error"),
    [
        (1, 408, None),
        (1, 504, None),
        (2, 504, None),
        (1, 500, None),
        (2, 500, None),
        (1, 502, None),
        (1, None, "SocketTimeoutError"),
    ],
    ids=["page-1-408", "page-1-504", "deep-page-504", "page-1-500", "deep-page-500", "page-1-502", "page-1-timeout"],
)
async def test_highmark_504_timeout_splits_window_and_completes_both_passes(
    monkeypatch, tenant_sources, unit_source_factory, fail_page, fail_status, fail_error
):
    """Subdivide Highmark leaf windows on transient 5xx or timeout at any page while conserving leaf counts."""
    source_by_field = _highmark_timeout_source(tenant_sources)
    base = source_by_field["api_base"]
    monkeypatch.setattr(
        directory,
        "_credential_spec_for_source",
        lambda _src: {
            "api_key": {"header": "x-hmhs-keyId", "value": "synthetic-key"},
            "_matched_by": [f"api_bases:{base}"],
        },
    )
    fixture_entries = [
        {
            "resourceType": "Practitioner",
            "id": record_id,
            "meta": {"lastUpdated": updated_at},
            "name": [{"family": f"Synthetic-{record_id}"}],
        }
        for record_id, updated_at in (
            ("r1", "2024-01-01T03:00:00Z"),
            ("r2", "2024-01-01T06:00:00Z"),
            ("r3", "2024-01-01T15:00:00Z"),
            ("r4", "2024-01-01T18:00:00Z"),
            ("r5", "2024-01-02T06:00:00Z"),
            ("r6", "2024-01-02T18:00:00Z"),
        )
    ]
    timed_out_urls = []
    saved_plans = []

    async def _capture_save(_ctx, _rt, _cfg, plan, **_kwargs):
        saved_plans.append(plan.to_dict())

    outcome, staged, _written = await run_fetch(
        monkeypatch,
        source_by_field,
        _highmark_timeout_fetcher(
            base, fixture_entries, fail_page, timed_out_urls, fail_status=fail_status, fail_error=fail_error
        ),
        save_plan_callback=_capture_save,
    )
    assert outcome.complete is True and outcome.error is None and timed_out_urls
    assert set(staged) == {entry["id"] for entry in fixture_entries}
    assert outcome.rows_written == len(fixture_entries)
    assert outcome.fetch_diagnostic["verified"] is True
    assert outcome.fetch_diagnostic["leaf_sum_census"]["count_pre"] == 6
    assert outcome.fetch_diagnostic["leaf_sum_census"]["count_post"] == 6
    window_by_id = {win["window_id"]: win for win in saved_plans[-1]["windows"]}
    assert window_by_id["root.0"]["state"] == "split" and window_by_id["root.0"].get("split_reason") is None
    assert window_by_id["root.0"]["count"] == 4
    assert window_by_id["root.0.0"]["count"] == 2 and window_by_id["root.0.1"]["count"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fail_page", "fail_status", "fail_error"),
    [(1, 408, None), (1, 504, None), (2, 500, None), (1, None, "TimeoutError")],
    ids=["pass2-page1-408", "pass2-page1-504", "pass2-deep-500", "pass2-timeout"],
)
async def test_highmark_pass_two_timeout_bisects_without_mutating_plan(
    monkeypatch, tenant_sources, unit_source_factory, fail_page, fail_status, fail_error
):
    """Complete Pass 2 via exact sub-interval bisection after Pass 1 is committed, preserving twin-pass proof."""
    source_by_field = _highmark_timeout_source(tenant_sources)
    base = source_by_field["api_base"]
    monkeypatch.setattr(
        directory,
        "_credential_spec_for_source",
        lambda _src: {
            "api_key": {"header": "x-hmhs-keyId", "value": "synthetic-key"},
            "_matched_by": [f"api_bases:{base}"],
        },
    )
    fixture_entries = [
        {
            "resourceType": "Practitioner",
            "id": record_id,
            "meta": {"lastUpdated": updated_at},
            "name": [{"family": f"Synthetic-{record_id}"}],
        }
        for record_id, updated_at in (
            ("r1", "2024-01-01T03:00:00Z"),
            ("r2", "2024-01-01T06:00:00Z"),
            ("r3", "2024-01-01T15:00:00Z"),
            ("r4", "2024-01-01T18:00:00Z"),
            ("r5", "2024-01-02T06:00:00Z"),
            ("r6", "2024-01-02T18:00:00Z"),
        )
    ]
    timed_out_urls = []
    saved_plans = []

    async def _capture_save(_ctx, _rt, _cfg, plan, **_kwargs):
        saved_plans.append(plan.to_dict())

    outcome, staged, _written = await run_fetch(
        monkeypatch,
        source_by_field,
        _highmark_timeout_fetcher(
            base,
            fixture_entries,
            fail_page,
            timed_out_urls,
            fail_status=fail_status,
            fail_error=fail_error,
            fail_on_pass=2,
        ),
        save_plan_callback=_capture_save,
    )
    assert outcome.complete is True and outcome.error is None and timed_out_urls
    assert set(staged) == {entry["id"] for entry in fixture_entries}
    assert outcome.rows_written == len(fixture_entries)
    assert outcome.fetch_diagnostic["verified"] is True
    window_by_id = {win["window_id"]: win for win in saved_plans[-1]["windows"]}
    assert window_by_id["root.0"]["state"] == "ready"
    assert sorted(window_by_id["root.0"]["passes"]) == ["1", "2"]
    assert "root.0.0" not in window_by_id


def _make_highmark_partition_config(begin):
    return directory.LastUpdatedPartitionConfig(
        start=begin,
        end=begin + timedelta(days=2),
        end_mode="fixed",
        ceiling=4,
        minimum_width=timedelta(seconds=1),
        boundary_precision=timedelta(seconds=1),
        page_count=2,
        volatile_metadata_paths=(),
        maximum_pages_per_window=12,
        census_mode="unfiltered-leaf-sum-v1",
    )


@pytest.mark.asyncio
async def test_highmark_pass_two_bisection_fails_closed_on_count_mismatch(monkeypatch, tenant_sources):
    """Reject Pass-2 bisection if child sub-interval counts contradict the parent window count."""
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    partition_config = _make_highmark_partition_config(begin)
    partition_state = _make_highmark_guard_state(begin, committed_pass=True)
    fetch_options = directory.LastUpdatedPartitionFetchOptions(0, 0, 60, None, None, 2, False, None, None, 0, None)
    monkeypatch.setattr(
        directory,
        "_fetch_last_updated_partition_count",
        AsyncMock(
            side_effect=[
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(1), pages_fetched=1),
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(2), pages_fetched=1),
            ]
        ),
    )
    fetched_504 = directory.LastUpdatedWindowFetch((), 1, False, error="http_504", transient=True)
    bisection_outcome = await directory.highmark.verify_timed_out_pass_two_window(
        directory,
        tenant_sources["HMWV"],
        "Organization",
        partition_config,
        partition_state,
        fetch_options,
        partition_state.plan.windows["root"],
        fetched_504,
    )
    assert bisection_outcome.complete is False and bisection_outcome.transient is False
    assert bisection_outcome.error == "window_pass_two_split_count_mismatch"
    assert bisection_outcome.pages_fetched == 3


@pytest.mark.asyncio
async def test_highmark_pass_two_bisection_preserves_transient_count_retry(monkeypatch, tenant_sources):
    """Surface transient child count failures during Pass-2 bisection with retry_not_before intact."""
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    partition_config = _make_highmark_partition_config(begin)
    fetch_options = directory.LastUpdatedPartitionFetchOptions(0, 0, 60, None, None, 2, False, None, None, 0, None)
    fetched_504 = directory.LastUpdatedWindowFetch((), 1, False, error="http_504", transient=True)
    transient_state = _make_highmark_guard_state(begin, committed_pass=True)
    monkeypatch.setattr(
        directory,
        "_fetch_last_updated_partition_count",
        AsyncMock(
            return_value=directory.LastUpdatedCountFetch(
                None, pages_fetched=1, error="http_503", transient=True, retry_not_before="2026-01-01T00:05:00+00:00"
            )
        ),
    )
    transient_outcome = await directory.highmark.verify_timed_out_pass_two_window(
        directory,
        tenant_sources["HMWV"],
        "Organization",
        partition_config,
        transient_state,
        fetch_options,
        transient_state.plan.windows["root"],
        fetched_504,
    )
    assert transient_outcome.complete is False and transient_outcome.transient is True
    assert transient_outcome.error == "http_503"
    assert transient_outcome.retry_not_before == "2026-01-01T00:05:00+00:00"
    assert transient_outcome.pages_fetched == 2


@pytest.mark.asyncio
async def test_highmark_pass_two_bisection_recurses_and_skips_empty_half(monkeypatch, tenant_sources):
    """Recurse when a Pass-2 child fails with 5xx, skip empty halves, and merge disjoint resources."""
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    partition_config = _make_highmark_partition_config(begin)
    fetch_options = directory.LastUpdatedPartitionFetchOptions(0, 0, 60, None, None, 2, False, None, None, 0, None)
    fetched_504 = directory.LastUpdatedWindowFetch((), 1, False, error="http_504", transient=True)
    recurse_state = _make_highmark_guard_state(begin, committed_pass=True)
    monkeypatch.setattr(
        directory,
        "_fetch_last_updated_partition_count",
        AsyncMock(
            side_effect=[
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(2), pages_fetched=1),
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(0), pages_fetched=1),
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(1), pages_fetched=1),
                directory.LastUpdatedCountFetch(directory.CountObservation.exact(1), pages_fetched=1),
            ]
        ),
    )
    org_a_by_field = {"resourceType": "Organization", "id": "org-a", "meta": {"lastUpdated": "2024-01-01T01:00:00Z"}}
    org_b_by_field = {"resourceType": "Organization", "id": "org-b", "meta": {"lastUpdated": "2024-01-01T09:00:00Z"}}
    monkeypatch.setattr(
        directory,
        "_fetch_last_updated_partition_window",
        AsyncMock(
            side_effect=[
                directory.LastUpdatedWindowFetch((), 1, False, error="http_500", transient=True),
                directory.LastUpdatedWindowFetch((org_a_by_field,), 1, True),
                directory.LastUpdatedWindowFetch((org_b_by_field,), 1, True),
            ]
        ),
    )
    combined_outcome = await directory.highmark.verify_timed_out_pass_two_window(
        directory,
        tenant_sources["HMWV"],
        "Organization",
        partition_config,
        recurse_state,
        fetch_options,
        recurse_state.plan.windows["root"],
        fetched_504,
    )
    assert combined_outcome.complete is True and combined_outcome.error is None
    assert [resource["id"] for resource in combined_outcome.resources] == ["org-a", "org-b"]
    assert combined_outcome.pages_fetched == 8


def _make_highmark_guard_state(begin, *, width_seconds=86400, committed_pass=False):
    plan = directory.PartitionPlan.create(
        begin,
        begin + timedelta(seconds=width_seconds),
        ceiling=4,
        minimum_width=timedelta(seconds=1),
        boundary_precision=timedelta(seconds=1),
    )
    plan.observe_count("root", directory.CountObservation.exact(2))
    if committed_pass:
        plan.windows["root"].passes[1] = directory.WindowPass({"a": "h1", "b": "h2"})
    return directory.LastUpdatedPartitionState(
        context=None,
        plan=plan,
        census=directory.LastUpdatedCompletenessCensus(),
        start_url=f"{BASE}/HMWV/Organization",
        pages_fetched=0,
        rows_fetched=0,
        deadline_at=None,
    )


@pytest.mark.asyncio
async def test_highmark_split_timed_out_window_guards(monkeypatch, tenant_sources):
    """Only split chunked Highmark tenants on transient 5xx or timeout when Pass 1 proof is not yet committed."""
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    config = directory.LastUpdatedPartitionConfig(
        start=begin,
        end=begin + timedelta(days=2),
        end_mode="fixed",
        ceiling=4,
        minimum_width=timedelta(seconds=1),
        boundary_precision=timedelta(seconds=1),
        page_count=2,
        volatile_metadata_paths=(),
        maximum_pages_per_window=12,
        census_mode="unfiltered-leaf-sum-v1",
    )
    save = AsyncMock()
    monkeypatch.setattr(directory, "_save_last_updated_partition_plan", save)
    fetched_504 = directory.LastUpdatedWindowFetch((), 1, False, error="http_504", transient=True)
    hmwv, hmpams = tenant_sources["HMWV"], tenant_sources["HMPAMS"]

    non_chunked = _make_highmark_guard_state(begin)
    assert (
        await directory.highmark.split_timed_out_window(
            directory, hmpams, "Organization", config, non_chunked, non_chunked.plan.windows["root"], fetched_504
        )
        is None
    )
    for bad_fetch in (
        directory.LastUpdatedWindowFetch((), 1, False, error="http_429", transient=True),
        directory.LastUpdatedWindowFetch(
            (), 1, False, error=directory.highmark.EXPIRED_CONTINUATION_ERROR, transient=True
        ),
        directory.LastUpdatedWindowFetch(
            (), 1, False, error="TimeoutError: resource deadline reached", transient=True, deadline_reached=True
        ),
        directory.LastUpdatedWindowFetch((), 1, False, error="http_504", transient=False),
        directory.LastUpdatedWindowFetch((), 0, False, error="http_504", transient=True),
    ):
        guard_state = _make_highmark_guard_state(begin)
        assert (
            await directory.highmark.split_timed_out_window(
                directory, hmwv, "Organization", config, guard_state, guard_state.plan.windows["root"], bad_fetch
            )
            is None
        )
    for guard_state in (
        _make_highmark_guard_state(begin, committed_pass=True),
        _make_highmark_guard_state(begin, width_seconds=1),
    ):
        assert (
            await directory.highmark.split_timed_out_window(
                directory, hmwv, "Organization", config, guard_state, guard_state.plan.windows["root"], fetched_504
            )
            is None
        )
    save.assert_not_awaited()


def test_incomplete_partition_window_preserves_window_fetch_error_in_diagnostic():
    """Record underlying window_fetch.error in diagnostics without changing plan.failure semantics."""
    begin = datetime(2024, 1, 1, tzinfo=UTC)
    state = _make_highmark_guard_state(begin)
    state.plan.record_pass("root", 1, (), complete=False, bounded=False)
    assert state.plan.failure is not None
    assert state.plan.failure.code == "incomplete_window"
    assert state.plan.failure.message == "window acquisition was incomplete"

    with_error = directory._partition_pass_failure(
        directory.ProviderDirectoryOrganization,
        state,
        directory.LastUpdatedWindowFetch((), 1, False, error="non_searchset_bundle", transient=False),
    )
    assert with_error is not None
    assert with_error.error == (
        f"{directory.LAST_UPDATED_PARTITION_BLOCKED_ERROR}:incomplete_window:window acquisition was incomplete"
    )
    assert with_error.fetch_diagnostic["window_fetch_error"] == "non_searchset_bundle"
    resource_diag = directory._resource_fetch_diagnostic(with_error, rows_written=0)
    assert resource_diag["last_updated_completeness"]["window_fetch_error"] == "non_searchset_bundle"

    without_error = directory._partition_pass_failure(
        directory.ProviderDirectoryOrganization,
        state,
        directory.LastUpdatedWindowFetch((), 1, False, error=None, transient=False),
    )
    assert without_error is not None
    assert "window_fetch_error" not in without_error.fetch_diagnostic
