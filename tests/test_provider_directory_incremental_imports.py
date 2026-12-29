"""Focused unit tests for FHIR incremental baseline, pre-download skip, carry-forward, and delta."""

from __future__ import annotations

import datetime as dt
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api.provider_directory_control_params import _validate_force_reimport
from process.provider_directory_delta_acquisition import execute_reused_collection, try_execute_delta_collection
from process.provider_directory_fhir_response import ResourceFetchResult
from process.provider_directory_incremental_baseline import (
    INCREMENTAL_BASELINE_METADATA_KEY,
    CollectionScanObservation,
    acquisition_contract_sha256,
    bulk_checkpoints_diagnostic,
    compose_dataset_incremental_metadata,
    is_strong_etag,
    stable_bulk_output_url_sha256,
)
from process.provider_directory_incremental_probe import (
    CollectionIncrementalPlan,
    IncrementalPlanningOptions,
    IncumbentEditionState,
    plan_incremental_source_group,
    resolve_group_incremental_execution,
)


def test_force_reimport_control_param_validation() -> None:
    """Verify _validate_force_reimport enforces strict booleans and live acquisition scope."""
    _validate_force_reimport("provider-directory-fhir", {})
    _validate_force_reimport("provider-directory-fhir", {"force_reimport": False})
    _validate_force_reimport("provider-directory-fhir", {"force_reimport": True, "import_resources": True})
    for invalid_params in ({"force_reimport": "true"}, {"force_reimport": 1}):
        with pytest.raises(ValueError, match="force_reimport_invalid"):
            _validate_force_reimport("provider-directory-fhir", invalid_params)
    for bad_scope in (
        {"force_reimport": True},
        {"force_reimport": True, "import_resources": 0},
        {"force_reimport": True, "import_resources": True, "publish_artifacts_only": True},
        {"force_reimport": True, "import_resources": True, "rooted_graph": {"root_id": "r1"}},
    ):
        with pytest.raises(ValueError, match="force_reimport_scope_invalid"):
            _validate_force_reimport("provider-directory-fhir", bad_scope)
    with pytest.raises(ValueError, match="requires_provider_directory_importer"):
        _validate_force_reimport("other-importer", {"force_reimport": True})


def test_collection_scan_observation_and_baseline_metadata() -> None:
    """Verify O(1) scan watermarks and strong Bulk ETag baseline composition."""
    rest_obs = CollectionScanObservation()
    rest_obs.observe_bundle_payload({"total": 2})
    rest_obs.observe_parsed_resource({"id": "p1", "fhir_meta": {"lastUpdated": "2026-12-01T10:00:00Z"}})
    rest_obs.observe_parsed_resource({"id": "p2", "fhir_meta": {"lastUpdated": "2026-12-03T10:30:00-05:00"}})
    loc_url_sha = stable_bulk_output_url_sha256("https://fhir.example.test/export-1/locations.ndjson")
    assert loc_url_sha is not None
    bulk_obs = CollectionScanObservation()
    bulk_obs.observe_bulk_output(
        '"strong-tag-1"', 4096, resource_type="Location", output_ordinal=0, output_url_sha256=loc_url_sha
    )
    metadata_by_key = compose_dataset_incremental_metadata(
        endpoint_id="synthetic-ep",
        source_ids=("synthetic-src",),
        selected_resources=("Location", "Practitioner"),
        resource_hash_contract="semantic_v2",
        diagnostics_by_resource={
            "Practitioner": {"complete": True, "incremental_observation": rest_obs.to_diagnostic_dict()},
            "Location": {"complete": True, "incremental_observation": bulk_obs.to_diagnostic_dict()},
        },
        finalized_counts_by_resource={"Practitioner": 2, "Location": 10},
    )
    baseline_by_key = metadata_by_key[INCREMENTAL_BASELINE_METADATA_KEY]
    assert baseline_by_key["resources"]["Practitioner"]["max_last_updated"] == "2026-12-03T15:30:00.000000Z"
    assert baseline_by_key["resources"]["Location"]["outputs"] == [
        {
            "ordinal": 0,
            "resource_type": "Location",
            "etag": '"strong-tag-1"',
            "content_length": 4096,
            "output_url_sha256": loc_url_sha,
        }
    ]


def test_weak_and_scrubbed_bulk_validators_decline_baseline() -> None:
    """Verify weak ETags, signed query URLs, and scrubbed checkpoints mark validators incomplete."""
    loc_url_sha = stable_bulk_output_url_sha256("https://fhir.example.test/export-1/locations.ndjson")
    assert stable_bulk_output_url_sha256("https://fhir.example.test/export-1/locations.ndjson?sig=secret") is None
    assert (is_strong_etag("*"), is_strong_etag("unquoted-tag"), is_strong_etag('"strong-tag-1"')) == (
        False,
        False,
        True,
    )
    weak_obs = CollectionScanObservation()
    weak_obs.observe_bulk_output(
        'W/"weak-tag"', 4096, resource_type="Location", output_ordinal=0, output_url_sha256=loc_url_sha
    )
    assert weak_obs.to_diagnostic_dict()["validators_complete"] is False
    scrubbed_diag = bulk_checkpoints_diagnostic(
        [{"output_index": 0, "rows_written": 5, "output_url_hash": loc_url_sha}],
        lambda _cp: (_ for _ in ()).throw(ValueError("bulk_export_output_validator_checkpoint_corrupt")),
        resource_type="Location",
    )
    assert scrubbed_diag is not None and scrubbed_diag["incremental_observation"]["validators_complete"] is False


def _sample_incumbent(selected_resources: tuple[str, ...] = ("Practitioner",)) -> IncumbentEditionState:
    contract_sha = acquisition_contract_sha256(
        endpoint_id="synthetic-ep",
        source_ids=("synthetic-src",),
        selected_resources=selected_resources,
        resource_hash_contract="semantic_v2",
    )
    return IncumbentEditionState(
        endpoint_id="synthetic-ep",
        dataset_id="ds-incumbent",
        dataset_hash="a" * 64,
        schema_name="directory_edition_20261205_aaaaaaaaaaaa",
        is_named_edition=True,
        resource_hash_contract="semantic_v2",
        semantic_projection_as_of="2026-12-05",
        selected_resources=selected_resources,
        resource_counts_by_type={"Practitioner": 2},
        resource_hashes_by_type={"Practitioner": "f" * 64},
        baseline_by_key={
            "version": 1,
            "acquisition_contract_sha256": contract_sha,
            "full_scan_completed_at": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "resources": {
                "Practitioner": {
                    "mode": "rest_last_updated",
                    "bundle_total": 2,
                    "raw_count": 2,
                    "max_last_updated": "2026-12-04T00:00:00Z",
                    "missing_last_updated_count": 0,
                    "id_is_raw_fhir_id": True,
                }
            },
        },
    )


def _fake_standard_directory() -> Any:
    return SimpleNamespace(
        db=object(),
        LAST_UPDATED_PARTITION_METADATA_KEY="fhir_last_updated_partition",
        RESOURCE_MODELS_BY_TYPE={"Practitioner": dict},
        RESOURCE_ENDPOINT_FIELDS={"Practitioner": "practitioner_endpoint"},
        network_first=SimpleNamespace(is_source=lambda *_args: False),
        uhc_scan=SimpleNamespace(is_source=lambda *_args: False),
        source_selection=SimpleNamespace(
            carefirst=None, priority_health=None, search_directory_adapter=lambda _src: None
        ),
        current_version_census_contract=lambda _src: None,
        _uses_alohr_graphql_connector=lambda _src: False,
        _uses_uhc_official_file_connector=lambda _src: False,
        _is_aetna_medicaid_targeted_source=lambda _src: False,
        _schema=lambda: "mrf",
        _source_metadata=lambda _src: {},
        _needs_practitioner_role_reverse_lookup=lambda _src, _rt: False,
        _canonical_base=lambda base: str(base or ""),
        _is_source_bulk_export_effective=lambda _src, _ov, per_resource_limit=0: False,
        _source_full_refresh_page_count=lambda _src, page_count, _lim, _plim: page_count,
        _resource_start_url=lambda _src, rt, page_count=100: f"https://fhir.example.test/r4/{rt}?_count={page_count}",
        _fetch_resource_rows=AsyncMock(
            return_value=ResourceFetchResult(
                model=dict,
                rows=[
                    {
                        "resource_id": "p2",
                        "fhir_meta": {"lastUpdated": "2026-12-04T00:00:00Z"},
                        "payload_hash": "hash-p2-v1",
                    }
                ],
                rows_fetched=1,
                rows_written=0,
                pages_fetched=1,
                complete=True,
                row_limit_reached=False,
                page_limit_reached=False,
                hard_page_limit_reached=False,
                next_url_remaining=False,
                error=None,
            )
        ),
        _endpoint_dataset_resource_rows=lambda _model, items, dataset_id, resource_hash_contract: [
            {
                "dataset_id": dataset_id,
                "resource_type": "Practitioner",
                "resource_id": entry["resource_id"],
                "payload_hash": entry.get("payload_hash", f"hash-{resource_hash_contract}"),
                "payload_json": entry,
                "acquired_resource_sha256": None,
            }
            for entry in items
        ],
    )


@pytest.mark.asyncio
async def test_step1_pre_download_unchanged_skip_via_rest_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Step 1 skips candidate acquisition when REST count and _lastUpdated=gt probes confirm zero changes."""
    incumbent = _sample_incumbent(("Practitioner",))
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe.load_incumbent_edition_state", AsyncMock(return_value=incumbent)
    )
    monkeypatch.setattr(
        "process.provider_directory_incremental_baseline.record_source_update_check_timestamp", AsyncMock()
    )
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe._fetch_bundle_count",
        AsyncMock(
            side_effect=lambda _d, _s, url, _t: (
                0 if "_lastUpdated=gt" in url else (1 if "_lastUpdated=ge" in url else 2)
            )
        ),
    )
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe._fetch_incumbent_hashes_by_id",
        AsyncMock(return_value={"p2": "hash-p2-v1"}),
    )
    fake_dir = _fake_standard_directory()
    source_entries = [
        {"source_id": "synthetic-src", "endpoint_id": "synthetic-ep", "api_base": "https://fhir.example.test/r4"}
    ]
    options = IncrementalPlanningOptions(
        is_force_reimport=False,
        per_resource_limit=0,
        page_limit=0,
        linked_resource_limit=0,
        retry_of_run_id=None,
        import_completion=None,
        bulk_export=False,
        timeout=15,
        semantic_projection_as_of="2026-12-05",
    )
    probe_plan = await plan_incremental_source_group(fake_dir, source_entries, ["Practitioner"], options)
    assert probe_plan is not None and probe_plan.is_all_unchanged is True

    advanced_options = replace(options, semantic_projection_as_of="2026-12-06")
    advanced_plan = await plan_incremental_source_group(fake_dir, source_entries, ["Practitioner"], advanced_options)
    assert advanced_plan is not None and advanced_plan.is_all_unchanged is False
    assert advanced_plan.plans_by_resource["Practitioner"].mode == "full"

    cancel_ctx_by_key: dict[str, Any] = {"context": {}}
    _, unchanged_tuple = await resolve_group_incremental_execution(
        fake_dir,
        source_entries,
        ["Practitioner"],
        options,
        run_id="run-1",
        resource_completion_by_type={},
        cancel_ctx=cancel_ctx_by_key,
    )
    assert unchanged_tuple is not None
    audit_by_key = cancel_ctx_by_key["context"]["audit"]
    assert audit_by_key["source_acquisition_unchanged"]["incumbent_dataset_hash"] == "a" * 64
    assert audit_by_key["source_update_check"]["outcome"] == "unchanged_pre_download"


@pytest.mark.asyncio
async def test_step2_reused_collection_pages_and_date_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Step 2 continues across byte-bounded pages and rejects unscheduled Practitioner date drift."""
    incumbent = replace(_sample_incumbent(("Location",)), resource_counts_by_type={"Location": 2})
    first_entries = [
        {
            "resource_id": "loc-1",
            "payload_hash": "h1",
            "payload_json": {"id": "loc-1"},
            "acquired_resource_sha256": "r1",
        }
    ]
    second_entries = [
        {
            "resource_id": "loc-2",
            "payload_hash": "h2",
            "payload_json": {"id": "loc-2"},
            "acquired_resource_sha256": "r2",
        }
    ]
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition._fetch_incumbent_keyset_page",
        AsyncMock(side_effect=[first_entries, second_entries, []]),
    )
    staged_batches: list[list[dict[str, Any]]] = []
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition.persist_prepared_rows",
        AsyncMock(side_effect=lambda _d, batch, **_kw: staged_batches.append(list(batch))),
    )
    fake_dir = SimpleNamespace(
        RESOURCE_MODELS_BY_TYPE={"Location": dict, "Practitioner": dict},
        is_semantic_resource_hash_contract=lambda contract: contract == "semantic_v2",
        _raise_if_resource_import_cancelled=AsyncMock(),
        _has_bound_resource_scan_checkpoint=lambda *_args: False,
    )
    runner = SimpleNamespace(options=SimpleNamespace(cancel_ctx=None, cancel_task=None))
    source_by_field = {
        "source_id": "synthetic-src",
        "_endpoint_dataset_id": "ds-new",
        "_resource_hash_contract": "semantic_v2",
        "_semantic_projection_as_of": "2026-12-05",
    }
    fetch_outcome = await execute_reused_collection(
        fake_dir, runner, source_by_field, "Location", CollectionIncrementalPlan("Location", "reuse"), incumbent
    )
    assert fetch_outcome.fetch_mode == "reused_predecessor" and fetch_outcome.rows_written == 2
    assert len(staged_batches) == 2


@pytest.mark.asyncio
async def test_step2_practitioner_date_drift_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _prepare_carried_forward_batch refuses stale Practitioner reprojection when date drifted."""
    prac_incumbent = replace(_sample_incumbent(("Practitioner",)), resource_counts_by_type={"Practitioner": 1})
    prac_entries = [
        {
            "resource_id": "prac-1",
            "payload_hash": "h1",
            "payload_json": {"id": "prac-1"},
            "acquired_resource_sha256": "r1",
        }
    ]
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition._fetch_incumbent_keyset_page",
        AsyncMock(side_effect=[prac_entries, []]),
    )
    fake_dir = SimpleNamespace(
        RESOURCE_MODELS_BY_TYPE={"Practitioner": dict},
        is_semantic_resource_hash_contract=lambda contract: contract == "semantic_v2",
        _raise_if_resource_import_cancelled=AsyncMock(),
        _has_bound_resource_scan_checkpoint=lambda *_args: False,
    )
    runner = SimpleNamespace(options=SimpleNamespace(cancel_ctx=None, cancel_task=None))
    with pytest.raises(RuntimeError, match="practitioner_reprojection_requires_full_scan"):
        await execute_reused_collection(
            fake_dir,
            runner,
            {
                "source_id": "synthetic-src",
                "_endpoint_dataset_id": "ds-new",
                "_resource_hash_contract": "semantic_v2",
                "_semantic_projection_as_of": "2027-06-02",
            },
            "Practitioner",
            CollectionIncrementalPlan("Practitioner", "reuse"),
            prac_incumbent,
        )


def _sample_delta_fetch() -> ResourceFetchResult:
    return ResourceFetchResult(
        model=dict,
        rows=[
            {"resource_id": "p1", "fhir_meta": {"lastUpdated": "2026-12-06T01:00:00Z"}},
            {"resource_id": "p3", "fhir_meta": {"lastUpdated": "2026-12-06T02:00:00Z"}},
        ],
        rows_fetched=2,
        rows_written=0,
        pages_fetched=1,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        error=None,
    )


@pytest.mark.asyncio
async def test_step3_delta_merges_updates_and_falls_back_on_hard_delete(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Step 3 merges inserts/updates when count proof holds and returns None on hard-delete mismatch."""
    incumbent = _sample_incumbent(("Practitioner",))
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition._fetch_verified_delta_window",
        AsyncMock(return_value=(_sample_delta_fetch(), "https://fhir.example.test/r4/Practitioner")),
    )
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition._count_existing_incumbent_ids", AsyncMock(return_value=1)
    )
    monkeypatch.setattr(
        "process.provider_directory_delta_acquisition._stream_predecessor_slice_into_candidate",
        AsyncMock(return_value=1),
    )
    count_mock = AsyncMock(
        side_effect=lambda _d, _s, url, _t: 0 if "_lastUpdated=gt" in url else (2 if "_lastUpdated=ge" in url else 3)
    )
    monkeypatch.setattr("process.provider_directory_incremental_probe._fetch_bundle_count", count_mock)
    fake_dir = SimpleNamespace(
        RESOURCE_MODELS_BY_TYPE={"Practitioner": dict}, _has_bound_resource_scan_checkpoint=lambda *_a: False
    )
    runner = SimpleNamespace(options=SimpleNamespace(timeout=15), persist_rows=AsyncMock(return_value=2))
    source_by_field = {"source_id": "synthetic-src", "_endpoint_dataset_id": "ds-new"}
    prior_by_key = {"max_last_updated": "2026-12-04T00:00:00Z"}

    bad_plan = CollectionIncrementalPlan("Practitioner", "delta", 2, "2026-12-03T23:55:00Z", prior_by_key)
    assert (
        await try_execute_delta_collection(fake_dir, runner, source_by_field, "Practitioner", bad_plan, incumbent)
        is None
    )
    runner.persist_rows.assert_not_awaited()

    delete_plus_insert_count = AsyncMock(side_effect=lambda _d, _s, url, _t: 0 if "_lastUpdated=gt" in url else 2)
    monkeypatch.setattr("process.provider_directory_incremental_probe._fetch_bundle_count", delete_plus_insert_count)
    existing_mock = AsyncMock(return_value=1)
    monkeypatch.setattr("process.provider_directory_delta_acquisition._count_existing_incumbent_ids", existing_mock)
    assert (
        await try_execute_delta_collection(fake_dir, runner, source_by_field, "Practitioner", bad_plan, incumbent)
        is None
    )
    existing_mock.assert_awaited_once()
    runner.persist_rows.assert_not_awaited()

    monkeypatch.setattr("process.provider_directory_incremental_probe._fetch_bundle_count", count_mock)
    good_plan = CollectionIncrementalPlan("Practitioner", "delta", 3, "2026-12-03T23:55:00Z", prior_by_key)
    merged_outcome = await try_execute_delta_collection(
        fake_dir, runner, source_by_field, "Practitioner", good_plan, incumbent
    )
    assert merged_outcome is not None and merged_outcome.fetch_mode == "incremental_delta"
    assert merged_outcome.rows_written == 3


@pytest.mark.asyncio
async def test_probe_detects_update_at_exact_max_last_updated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify an in-place resource edit sharing exact max_last_updated is routed to delta instead of unchanged reuse."""
    incumbent = _sample_incumbent(("Practitioner",))
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe.load_incumbent_edition_state", AsyncMock(return_value=incumbent)
    )
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe._fetch_bundle_count",
        AsyncMock(
            side_effect=lambda _d, _s, url, _t: (
                0 if "_lastUpdated=gt" in url else (1 if "_lastUpdated=ge" in url else 2)
            )
        ),
    )
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe._fetch_incumbent_hashes_by_id",
        AsyncMock(return_value={"p2": "hash-p2-v1"}),
    )
    fake_dir = _fake_standard_directory()
    fake_dir._fetch_resource_rows = AsyncMock(
        return_value=ResourceFetchResult(
            model=dict,
            rows=[
                {
                    "resource_id": "p2",
                    "fhir_meta": {"lastUpdated": "2026-12-04T00:00:00Z"},
                    "payload_hash": "hash-p2-v2-same-second-edit",
                }
            ],
            rows_fetched=1,
            rows_written=0,
            pages_fetched=1,
            complete=True,
            row_limit_reached=False,
            page_limit_reached=False,
            hard_page_limit_reached=False,
            next_url_remaining=False,
            error=None,
        )
    )
    source_entries = [
        {"source_id": "synthetic-src", "endpoint_id": "synthetic-ep", "api_base": "https://fhir.example.test/r4"}
    ]
    options = IncrementalPlanningOptions(
        is_force_reimport=False,
        per_resource_limit=0,
        page_limit=0,
        linked_resource_limit=0,
        retry_of_run_id=None,
        import_completion=None,
        bulk_export=False,
        timeout=15,
        semantic_projection_as_of="2026-12-05",
    )
    probe_plan = await plan_incremental_source_group(fake_dir, source_entries, ["Practitioner"], options)
    assert probe_plan is not None
    assert probe_plan.is_all_unchanged is False
    practitioner_plan = probe_plan.plans_by_resource["Practitioner"]
    assert practitioner_plan.mode == "delta"
    assert practitioner_plan.delta_since == "2026-12-03T23:55:00.000000Z"


@pytest.mark.asyncio
async def test_delta_dedup_by_timestamp_and_at_max_refresh() -> None:
    """Verify latest-timestamp delta retention, equal-max count refresh, URL bounds, and checkpoint APIs."""
    from process.provider_directory_delta_acquisition import (
        _prepare_bound_checkpoint_before_staging,
        _summarize_delta_rows,
    )
    from process.provider_directory_incremental_probe import build_count_probe_url, build_delta_start_url

    deduped_by_id, missing_count, merged_max_lu, at_max_count = _summarize_delta_rows(
        [
            {"resource_id": "loc-1", "version": "new", "fhir_meta": {"lastUpdated": "2026-12-04T00:00:00Z"}},
            {"resource_id": "loc-1", "version": "old", "fhir_meta": {"lastUpdated": "2026-12-03T23:59:59Z"}},
            {"resource_id": "loc-2", "version": "same-max", "fhir_meta": {"lastUpdated": "2026-12-04T00:00:00Z"}},
        ],
        "2026-12-04T00:00:00.000000Z",
        delta_since="2026-12-03T23:55:00.000000Z",
    )
    assert (missing_count, deduped_by_id["loc-1"]["version"], merged_max_lu, at_max_count) == (
        0,
        "new",
        "2026-12-04T00:00:00.000000Z",
        2,
    )
    bounded_url = "https://fhir.example.test/r4/Location?_lastUpdated=lt2026-12-05&_count=100"
    assert "_lastUpdated=lt2026-12-05" in build_count_probe_url(bounded_url, gt_last_updated="2026-12-04T00:00:00Z")
    assert "_lastUpdated=lt2026-12-05" in build_delta_start_url(bounded_url, ge_last_updated="2026-12-04T00:00:00Z")

    cp_dir = SimpleNamespace(
        _has_bound_resource_scan_checkpoint=lambda _src, _ctx: True,
        _fetch_pagination_checkpoint=AsyncMock(return_value={}),
        _source_full_refresh_page_count=lambda _src, page_cnt, _lim, _plim: page_cnt,
        _resource_start_url=lambda _src, rtype, page_count=100: (
            f"https://fhir.example.test/r4/{rtype}?_count={page_count}"
        ),
        _load_or_initialize_pagination_checkpoint=AsyncMock(
            return_value=SimpleNamespace(already_complete=False, pages_processed=0, rows_processed=0)
        ),
    )
    cp_runner = SimpleNamespace(options=SimpleNamespace(page_count=100))
    assert (
        await _prepare_bound_checkpoint_before_staging(
            cp_dir, cp_runner, {"_pagination_checkpoint_context": object()}, "Location"
        )
        == "ready"
    )
    cp_dir._load_or_initialize_pagination_checkpoint.assert_awaited_once()


@pytest.mark.asyncio
async def test_bulk_output_identity_and_checkpoint_transport_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify distinct Bulk output URLs and checkpoint-required Bulk selections decline reuse cleanly."""
    from process.provider_directory_incremental_probe import _probe_bulk_collection

    url_one_sha = stable_bulk_output_url_sha256("https://fhir.example.test/export-1/locations.ndjson")
    bulk_dir = SimpleNamespace(
        RESOURCE_MODELS_BY_TYPE={"Location": dict},
        _SOURCE_HTTP_SESSION=SimpleNamespace(get=lambda _default=None: object()),
        _bulk_export_start_url=lambda _src, _rt: "https://fhir.example.test/r4/$export",
        _legacy_bulk_export_outputs=AsyncMock(
            return_value=(["https://fhir.example.test/export-2/locations.ndjson"], True, None)
        ),
        _bulk_http_probe_output=AsyncMock(return_value=(206, {"etag": '"1"'}, None)),
        _bulk_output_validator_from_probe=lambda _url, _hdr: SimpleNamespace(etag='"1"', content_length_bytes=512),
    )
    prior_bulk_by_key = {
        "outputs": [
            {
                "ordinal": 0,
                "resource_type": "Location",
                "etag": '"1"',
                "content_length": 512,
                "output_url_sha256": url_one_sha,
            }
        ]
    }
    different_url_plan = await _probe_bulk_collection(bulk_dir, {}, "Location", prior_bulk_by_key, 15)
    assert different_url_plan.mode == "full"

    incumbent = _sample_incumbent(("Practitioner",))
    monkeypatch.setattr(
        "process.provider_directory_incremental_probe.load_incumbent_edition_state", AsyncMock(return_value=incumbent)
    )
    aetna_dir = _fake_standard_directory()
    aetna_dir.BULK_EXPORT_SELECTION_CHECKPOINT_REQUIRED = "checkpoint_required"
    aetna_dir._source_bulk_export_selection = lambda *_args, **_kwargs: "checkpoint_required"
    aetna_opts = IncrementalPlanningOptions(
        False, 0, 0, 0, None, None, True, 15, semantic_projection_as_of="2026-12-05"
    )
    source_entries = [{"source_id": "synthetic-src", "endpoint_id": "synthetic-ep"}]
    assert await plan_incremental_source_group(aetna_dir, source_entries, ["Practitioner"], aetna_opts) is None


def test_can_reuse_partial_collections_uses_real_source_matchers() -> None:
    """Verify can_reuse_partial_collections passes (directory, source_record) to real source matchers."""
    from process import provider_directory_carefirst as carefirst
    from process import provider_directory_paramount as paramount
    from process import provider_directory_priority_health as priority_health
    from process.provider_directory_incremental_probe import can_reuse_partial_collections

    directory = _fake_standard_directory()
    directory._canonical_base = lambda base: str(base or "").rstrip("/")
    directory.source_selection = SimpleNamespace(
        carefirst=carefirst,
        priority_health=priority_health,
        paramount=paramount,
        search_directory_adapter=lambda _src: None,
    )

    standard_source_by_field = {"canonical_api_base": "https://fhir.example.test/api/fhir/provider-directory"}
    assert can_reuse_partial_collections(directory, standard_source_by_field, ["Practitioner", "Organization"]) is True

    for indexed_base in (carefirst.API_BASES[0], priority_health.API_BASE, paramount.API_BASE):
        assert can_reuse_partial_collections(directory, {"canonical_api_base": indexed_base}, ["Practitioner"]) is False

    directory._needs_practitioner_role_reverse_lookup = lambda _src, rt: rt == "PractitionerRole"
    assert can_reuse_partial_collections(directory, standard_source_by_field, ["PractitionerRole"]) is False
