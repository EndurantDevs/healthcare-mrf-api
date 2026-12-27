# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Centene Corporation public Plan-Net FHIR R4 directory acquisition."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime
import importlib
import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import pytest

from process import provider_directory_centene as centene
from process import provider_directory_centene_partition as centene_partition
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_source_selection as source_selection

directory = importlib.import_module("process.provider_directory_fhir")


def _centene_source_record() -> dict[str, Any]:
    return {
        "source_id": centene.SOURCE_ID,
        "org_name": centene.ORG_NAME,
        "api_base": centene.API_BASE,
        "canonical_api_base": centene.API_BASE,
        "auth_type": "none",
        "requires_registration": False,
        "last_validated_status": "valid",
        "_endpoint_dataset_id": "ds_centene_test",
    }


def _synthetic_org(rid: str, last_updated: str, *, name: str = "Synthetic Network") -> dict[str, Any]:
    return {
        "resourceType": "Organization",
        "id": rid,
        "meta": {"lastUpdated": last_updated},
        "active": True,
        "name": name,
        "type": [
            {
                "coding": [
                    {"system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS", "code": "ntwk"}
                ]
            }
        ],
    }


def _synthetic_practitioner(rid: str, last_updated: str, *, npi: str = "1234567893") -> dict[str, Any]:
    return {
        "resourceType": "Practitioner",
        "id": rid,
        "meta": {"lastUpdated": last_updated},
        "active": True,
        "name": [{"family": "Example", "given": ["Alex"]}],
        "identifier": [{"system": centene.US_NPI_SYSTEM, "value": npi}],
    }


def _bundle(self_url: str, resources: list[dict[str, Any]], *, next_url: str | None = None) -> dict[str, Any]:
    links = [{"relation": "self", "url": self_url}]
    if next_url is not None:
        links.append({"relation": "next", "url": next_url})
    return {
        "resourceType": "Bundle",
        "type": "searchset",
        "link": links,
        "entry": [
            {"fullUrl": f"{centene.API_BASE}/{res['resourceType']}/{res['id']}", "resource": res} for res in resources
        ],
    }


def _parse_window_bounds(url: str) -> tuple[int, int]:
    query_items = parse_qsl(urlsplit(url).query, keep_blank_values=True)
    lu_values = [param_val for key, param_val in query_items if key == "_lastUpdated"]
    ge_ms = centene.parse_last_updated_ms(next(val[2:] for val in lu_values if val.startswith("ge")))
    lt_ms = centene.parse_last_updated_ms(next(val[2:] for val in lu_values if val.startswith("lt")))
    assert ge_ms is not None and lt_ms is not None
    return ge_ms, lt_ms


def _make_fake_directory(fetch_fn: Any, checkpoint_records: list[dict[str, Any]]) -> Any:
    @contextlib.asynccontextmanager
    async def _tx(_db: Any, *, schema: str | None = None):
        del schema
        yield

    async def _save_cp(
        _ctx: Any,
        _rt: str,
        *,
        next_url: Any,
        pages_processed: int,
        rows_processed: int,
        recent_url_hashes: Any,
        completeness: Any,
    ) -> None:
        checkpoint_records.append(
            {
                "next_url": next_url,
                "pages_processed": pages_processed,
                "rows_processed": rows_processed,
                "recent_url_hashes": recent_url_hashes,
                "completeness": completeness,
            }
        )

    return SimpleNamespace(
        db=object(),
        SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS=30,
        _canonical_base=directory._canonical_base,
        _clean_text=directory._clean_text,
        _bundle_entries=directory._bundle_entries,
        _rest_bundle_acquisition=directory._rest_bundle_acquisition,
        _schema=lambda: "mrf",
        parse_fhir_resource=directory.parse_fhir_resource,
        source_checkpoint_transaction=_tx,
        _save_pagination_checkpoint=_save_cp,
        _fetch_source_json=fetch_fn,
        _is_transient_source_fetch_failure=lambda _status, err: bool(err and "timeout" in err.lower()),
        _terminal_source_fetch_diagnostic=lambda _src, _url: {"status": 500},
        _source_fetch_response_class=lambda status, _err: f"http_{status}",
        _transient_source_retry_not_before=lambda *_args, **_kwargs: None,
        _retry_not_before_timestamp=lambda *_args, **_kwargs: None,
        _raise_if_resource_import_cancelled=lambda *_args, **_kwargs: None,
    )


def _make_partition_request(
    resource_type: str,
    model: Any,
    start_ms: int,
    end_ms: int,
    *,
    run_id: str,
    row_batch_handler: Any = None,
) -> centene_partition.CentenePartitionRequest:
    resume_plan_by_field = {
        "kind": centene_partition._PLAN_KIND,
        "resource_type": resource_type,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "pending": [[start_ms, end_ms]],
        "pages": 0,
        "rows": 0,
        "leaves": 0,
        "splits": 0,
        "bleed_retries": 0,
    }
    return centene_partition.CentenePartitionRequest(
        source_record=_centene_source_record(),
        resource_type=resource_type,
        model=model,
        checkpoint_context=SimpleNamespace(acquisition_root_run_id=run_id),
        checkpoint_start_url=f"{centene.API_BASE}/{resource_type}",
        resume_state=SimpleNamespace(
            completeness={centene.PARTITION_PLAN_KEY: resume_plan_by_field},
            pages_processed=0,
            rows_processed=0,
        ),
        page_count=centene.PAGE_COUNT,
        timeout=60,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=row_batch_handler,
        retain_rows=True,
    )


def test_centene_supplemental_seed_and_manifest_identity():
    """Verify Centene baked seed row produces the pinned source ID, endpoint ID, and carrier metadata."""
    root = Path(__file__).resolve().parents[1]
    supplemental = json.loads((root / "specs/provider_directory_supplemental_sources.json").read_text(encoding="utf-8"))
    seed_row = next(entry for entry in supplemental if entry.get("id") == "centene-public-provider-directory")
    assert seed_row["metadata_json"]["provider_directory_expected_nonempty_resources"] == list(
        centene.EXPECTED_NONEMPTY_RESOURCES
    )
    source_row = directory._source_row_from_seed(seed_row)

    assert source_row["source_id"] == centene.SOURCE_ID
    assert source_row["canonical_api_base"] == centene.API_BASE
    assert source_row["plan_name"] is None
    assert source_row["auth_type"] == "none"
    assert source_row["requires_registration"] is False
    assert source_row["metadata_json"]["provider_directory_coverage_mode"] == "carrier_directory"
    assert source_row["metadata_json"]["provider_directory_resource_scan_concurrency"] == 1
    assert source_row["metadata_json"]["provider_directory_resource_fetch_order"] == list(centene.FETCH_ORDER)
    assert source_row["metadata_json"]["provider_directory_expected_nonempty_resources"] == list(
        centene.EXPECTED_NONEMPTY_RESOURCES
    )
    directory._attach_provider_directory_endpoint_ids([source_row])
    assert source_row["endpoint_id"] == centene.ENDPOINT_ID


def test_centene_start_url_attaches_required_search_predicates():
    """Attach narrowing predicates only to _count=1 probes and strip _count for unbounded collection URLs."""
    source_record = _centene_source_record()
    for resource_type in centene.RESOURCES:
        probe_url = f"{centene.API_BASE}/{resource_type}?_count=1"
        rewritten = source_selection.pagination_start_url(directory, source_record, probe_url)
        params_by_name = dict(parse_qsl(urlsplit(rewritten).query, keep_blank_values=True))
        assert "_count" not in params_by_name
        assert params_by_name, f"expected predicate for {resource_type}"

        unbounded_url = f"{centene.API_BASE}/{resource_type}?_count=200"
        assert source_selection.pagination_start_url(directory, source_record, unbounded_url) == (
            f"{centene.API_BASE}/{resource_type}"
        )

    already_filtered = f"{centene.API_BASE}/Location?address-postalcode=10001"
    assert source_selection.pagination_start_url(directory, source_record, already_filtered) == already_filtered


def test_centene_validates_self_and_next_links():
    """Verify self/next link anti-bleed checks normalize colon encoding and reject mismatched windows."""
    start_ms = centene.parse_last_updated_ms("2026-12-01T00:00:00.000Z")
    end_ms = centene.parse_last_updated_ms("2026-12-01T00:01:00.000Z")
    assert start_ms is not None and end_ms is not None
    req_url = centene.build_window_url("Organization", start_ms, end_ms)

    encoded_self = req_url.replace(":", "%3A").replace("https%3A//", "https://")
    assert centene.is_matching_self_link(req_url, encoded_self) is True

    bled_self = centene.build_window_url("Organization", start_ms + 60_000, end_ms + 60_000)
    assert centene.is_matching_self_link(req_url, bled_self) is False
    assert centene.is_matching_self_link(req_url, "https://evil.example/Organization") is False

    good_next = f"{req_url}&_next=abc-123&_page=2"
    assert centene.resolved_next_url(centene.API_BASE, req_url, good_next) == good_next
    assert centene.resolved_next_url(centene.API_BASE, req_url, f"{good_next}&_id=org-1") is None
    assert centene.resolved_next_url(centene.API_BASE, req_url, f"{bled_self}&_next=abc-123&_page=2") is None
    assert (
        centene.resolved_next_url(centene.API_BASE, req_url, good_next.replace("/Organization?", "/Location?")) is None
    )
    assert centene.is_matching_self_link(req_url, "https://iopc-pd.api.centene.com:badport/iopc") is False
    assert centene.resolved_next_url(centene.API_BASE, req_url, "http://[bad::host") is None

    with pytest.raises(ValueError, match="untrusted_pagination_link"):
        directory._resolved_fhir_next_url(
            _centene_source_record(),
            f"{centene.API_BASE}/Location?address-postalcode=77002",
            f"{centene.API_BASE}/Location?address-postalcode=10001&_next=abc&_page=2",
        )


def test_centene_validate_window_bundle_enforces_half_open_utc_bounds():
    """Confirm window Bundle validation enforces UTC half-open bounds and exact resourceType."""
    start_ms = centene.parse_last_updated_ms("2026-12-07T00:00:00.000Z")
    end_ms = centene.parse_last_updated_ms("2026-12-07T00:00:10.000Z")
    assert start_ms is not None and end_ms is not None
    req_url = centene.build_window_url("Organization", start_ms, end_ms)

    in_window = _synthetic_org("org-1", "2026-12-06T19:00:05.000-05:00")
    ok, reason, entries, nxt = centene.validate_window_bundle(
        directory, req_url, "Organization", start_ms, end_ms, _bundle(req_url, [in_window])
    )
    assert (ok, reason, len(entries), nxt) == (True, None, 1, None)

    at_upper = _synthetic_org("org-2", "2026-12-07T00:00:10.000Z")
    ok, reason, _entries, _nxt = centene.validate_window_bundle(
        directory, req_url, "Organization", start_ms, end_ms, _bundle(req_url, [at_upper])
    )
    assert (ok, reason) == (False, "centene_bleed_timestamp_out_of_window")

    wrong_res = _synthetic_practitioner("prac-1", "2026-12-07T00:00:02.000Z")
    ok, reason, _entries, _nxt = centene.validate_window_bundle(
        directory, req_url, "Organization", start_ms, end_ms, _bundle(req_url, [wrong_res])
    )
    assert (ok, reason) == (False, "centene_bleed_resource_type_mismatch")

    empty_next_bundle = _bundle(req_url, [in_window], next_url="")
    ok, reason, _entries, _nxt = centene.validate_window_bundle(
        directory, req_url, "Organization", start_ms, end_ms, empty_next_bundle
    )
    assert (ok, reason) == (False, "centene_bleed_next_mismatch")

    null_entry_bundle = _bundle(req_url, [in_window])
    null_entry_bundle["entry"].append({"resource": None})
    ok, reason, _entries, _nxt = centene.validate_window_bundle(
        directory, req_url, "Organization", start_ms, end_ms, null_entry_bundle
    )
    assert (ok, reason) == (False, "centene_bleed_resource_type_mismatch")

    assert centene.is_confirmed_not_found(404, None) is False
    assert (
        centene.is_confirmed_not_found(
            404,
            {
                "resourceType": "OperationOutcome",
                "issue": [{"code": "processing", "diagnostics": "Resource not found"}],
            },
        )
        is True
    )


def test_centene_normalize_strips_valueless_stubs_and_quarantines_bad_npi():
    """Strip valueless Medicaid stubs and move non-Luhn NPIs off the standard us-npi system."""
    raw_by_field = {
        "resourceType": "Practitioner",
        "id": "p-1",
        "identifier": [
            {
                "use": "official",
                "type": {"coding": [{"code": "MCD"}]},
                "system": "http://terminology.hl7.org/CodeSystem/v2-0203",
                "assigner": {"reference": "TX"},
            },
            {"system": centene.US_NPI_SYSTEM, "value": "1234567890"},
            {"system": centene.US_NPI_SYSTEM, "value": "1234567893"},
        ],
    }
    normalized, url = source_selection.normalize_resource_and_url(
        centene.SOURCE_ID, raw_by_field, f"{centene.API_BASE}/Practitioner/p-1"
    )
    assert url == f"{centene.API_BASE}/Practitioner/p-1"
    assert normalized["identifier"] == [
        {"system": centene.NON_NPI_IDENTIFIER_SYSTEM, "value": "1234567890"},
        {"system": centene.US_NPI_SYSTEM, "value": "1234567893"},
    ]
    untouched, _ = centene.normalize_resource_and_url("pdfhir_other", raw_by_field, None)
    assert untouched is raw_by_field

    bad_npi_practitioner_by_field = {
        "resourceType": "Practitioner",
        "id": "p-bad",
        "meta": {"lastUpdated": "2026-12-07T00:00:00.000Z"},
        "active": True,
        "name": [{"family": "Example", "given": ["Alex"]}],
        "identifier": [
            {"system": centene.US_NPI_SYSTEM, "type": {"text": "NPI"}, "value": "1234567890"},
        ],
    }
    parsed_bad = directory.parse_fhir_resource(centene.SOURCE_ID, bad_npi_practitioner_by_field)
    assert parsed_bad is not None and parsed_bad[1]["npi"] is None
    parsed_good = directory.parse_fhir_resource(
        centene.SOURCE_ID, _synthetic_practitioner("p-ok", "2026-12-07T00:00:00.000Z")
    )
    assert parsed_good is not None and parsed_good[1]["npi"] == 1234567893


def test_centene_normalize_maps_ids_and_references_to_fhir_r4_syntax():
    """Map hash-prefixed, free-text and overlong upstream ids, and every reference to them, to stable R4 ids."""
    long_id = "a1-" + "b" * 68
    raw_by_field = {
        "resourceType": "PractitionerRole",
        "id": "Example, Alex 12 & Co",
        "practitioner": {"reference": "Practitioner/#0A1B2C3D4"},
        "organization": {"reference": "Organization/org-1"},
        "location": [{"reference": f"{centene.API_BASE}/Location/{long_id}"}, {"reference": "#contained-1"}],
        "healthcareService": [{"reference": "HealthcareService/12-#AB3"}],
        "extension": [{"extension": [{"valueReference": {"reference": "Organization/#0A1B2C3D5"}}]}],
    }
    normalized, url = centene.normalize_resource_and_url(centene.SOURCE_ID, raw_by_field, "kept-url")

    assert url == "kept-url"
    assert normalized["id"] == centene.normalize_id("Example, Alex 12 & Co")
    assert normalized["id"].startswith("Example-Alex-12-Co-")
    assert normalized["practitioner"]["reference"] == f"Practitioner/{centene.normalize_id('#0A1B2C3D4')}"
    assert normalized["organization"] is raw_by_field["organization"]
    assert normalized["location"][0]["reference"] == f"{centene.API_BASE}/Location/{centene.normalize_id(long_id)}"
    assert normalized["location"][1] is raw_by_field["location"][1]
    assert normalized["healthcareService"][0]["reference"] == f"HealthcareService/{centene.normalize_id('12-#AB3')}"
    nested = normalized["extension"][0]["extension"][0]["valueReference"]["reference"]
    assert nested == f"Organization/{centene.normalize_id('#0A1B2C3D5')}"
    for raw_id in ("#0A1B2C3D4", "Example, Alex 12 & Co", long_id, "12-#AB3", "#", "a_b"):
        mapped = centene.normalize_id(raw_id)
        assert re.fullmatch(r"[A-Za-z0-9.-]{1,64}", mapped) and mapped == centene.normalize_id(raw_id)
    assert centene.normalize_id("#0A1B2C3D4") != centene.normalize_id("0A1B2C3D4")
    assert raw_by_field["id"] == "Example, Alex 12 & Co"
    assert raw_by_field["practitioner"] == {"reference": "Practitioner/#0A1B2C3D4"}

    clean_by_field = {"resourceType": "Organization", "id": "org-1", "partOf": {"reference": "Organization/org-0"}}
    assert centene.normalize_resource_and_url(centene.SOURCE_ID, clean_by_field, None)[0] is clean_by_field


def test_centene_initial_intervals_cover_full_range_without_gaps():
    """Verify latest-edition intervals cover the current snapshot contiguously without historical years."""
    now_2026 = datetime.datetime(2026, 12, 8, 12, 0, tzinfo=datetime.UTC)
    end_ms, interval_stack = centene_partition.build_initial_intervals(now_utc=now_2026, resource_type="Organization")
    chronological_intervals = list(reversed(interval_stack))
    assert chronological_intervals[0][0] == centene.START_EPOCH_MS
    assert chronological_intervals[-1][1] == end_ms
    for prev, curr in zip(chronological_intervals, chronological_intervals[1:], strict=False):
        assert prev[1] == curr[0]
        assert prev[0] < prev[1]

    _ip_end, ip_stack = centene_partition.build_initial_intervals(now_utc=now_2026, resource_type="InsurancePlan")
    assert len(ip_stack) <= 13
    assert ip_stack[-1][0] == centene.START_EPOCH_MS

    # Q1 rollover in 2027 retains 2026; Q2+ advances cleanly to 2027-01-01.
    assert centene_partition.current_snapshot_start_ms(
        now_utc=datetime.datetime(2027, 1, 15, 0, 0, tzinfo=datetime.UTC)
    ) == centene.parse_last_updated_ms("2026-01-01T00:00:00.000Z")
    assert centene_partition.current_snapshot_start_ms(
        now_utc=datetime.datetime(2027, 6, 1, 0, 0, tzinfo=datetime.UTC)
    ) == centene.parse_last_updated_ms("2027-01-01T00:00:00.000Z")


def test_centene_proxy_headers_slots_and_latest_observation_wiring():
    """Confirm Centene proxy headers, non-gzip transport, request slots, and latest-observation merge."""
    headers = source_proxy._source_request_headers(directory, centene.API_BASE)
    assert headers["User-Agent"] == centene.USER_AGENT
    assert headers["Accept"] == "application/fhir+json"
    assert source_proxy._uses_proxy_gzip(directory, _centene_source_record(), centene.API_BASE) is False
    assert (
        fhir_response._request_slots_type(directory, _centene_source_record(), f"{centene.API_BASE}/Organization")
        is fhir_response._BcbsMiRequestSlots
    )
    candidate = SimpleNamespace(
        source_ids=[centene.SOURCE_ID],
        checkpoint_context=SimpleNamespace(canonical_api_base=centene.API_BASE),
        import_completion=None,
    )
    assert completion._uses_latest_observation_merge(directory, candidate) is True


@pytest.mark.asyncio
async def test_centene_partition_runner_bisects_recovers_bleed_and_handles_mhn_self_loop(monkeypatch):
    """Advance keyset cursor, recover from genuine entry bleed, and terminate self-looping next cursors."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    monkeypatch.setattr(centene, "DEFAULT_CONCURRENCY", 2)
    window_start_ms = centene.parse_last_updated_ms("2026-12-07T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 4_000
    org_records = [
        _synthetic_org("org-a", centene.format_utc_ms(window_start_ms + 500)),
        _synthetic_org("org-b", centene.format_utc_ms(window_start_ms + 1_500)),
        _synthetic_org("org-c", centene.format_utc_ms(window_start_ms + 2_500)),
    ]
    flags_by_key = {"entry_bleed": False, "self_loop_hit": False}

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        ge_ms, lt_ms = _parse_window_bounds(url)
        matched_records = [
            rec
            for rec in org_records
            if ge_ms <= (centene.parse_last_updated_ms(rec["meta"]["lastUpdated"]) or -1) < lt_ms
        ]
        if not flags_by_key["entry_bleed"] and ge_ms == window_start_ms and lt_ms == window_end_ms:
            flags_by_key["entry_bleed"] = True
            wrong_ts = centene.format_utc_ms(window_start_ms + 90_000)
            return 200, _bundle(url, [_synthetic_org("bleed-org", wrong_ts)]), None, 5
        if ge_ms == window_start_ms + 2_500 and lt_ms == window_start_ms + 2_501:
            if "_next=loop" in url:
                flags_by_key["self_loop_hit"] = True
            next_u = f"{centene.build_window_url('Organization', ge_ms, lt_ms)}&_next=loop&_page=2"
            return 200, _bundle(url, matched_records, next_url=next_u), None, 5
        return 200, _bundle(url, matched_records[:2]), None, 5

    checkpoint_records: list[dict[str, Any]] = []
    written_ids: list[str] = []

    async def _row_handler(_model: Any, batch_rows: list[dict[str, Any]]) -> int:
        written_ids.extend(parsed_row["resource_id"] for parsed_row in batch_rows)
        return len(batch_rows)

    fake_dir = _make_fake_directory(_fake_fetch, checkpoint_records)
    request = _make_partition_request(
        "Organization",
        directory.ProviderDirectoryOrganization,
        window_start_ms,
        window_end_ms,
        run_id="run-1",
        row_batch_handler=_row_handler,
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert (fetch_result.complete, fetch_result.error, flags_by_key["entry_bleed"]) == (True, None, True)
    assert sorted(written_ids) == ["org-a", "org-b", "org-c"]
    final_plan = checkpoint_records[-1]["completeness"][centene.PARTITION_PLAN_KEY]
    assert (final_plan["pending"], final_plan["bleed_retries"], checkpoint_records[-1]["next_url"]) == ([], 1, None)


@pytest.mark.asyncio
async def test_centene_partition_runner_terminates_1ms_self_loop():
    """Verify a 1ms slice with a self-looping cursor fetches page 2 and terminates cleanly."""
    centene_partition.clear_runtimes()
    instant_ms = centene.parse_last_updated_ms("2026-12-07T00:00:02.500Z")
    assert instant_ms is not None
    org_c = _synthetic_org("org-c", centene.format_utc_ms(instant_ms))
    flags_by_key = {"self_loop_hit": False}

    async def _loop_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        if "_next=loop" in url:
            flags_by_key["self_loop_hit"] = True
        next_u = f"{centene.build_window_url('Organization', instant_ms, instant_ms + 1)}&_next=loop&_page=2"
        return 200, _bundle(url, [org_c], next_url=next_u), None, 5

    loop_request = _make_partition_request(
        "Organization", directory.ProviderDirectoryOrganization, instant_ms, instant_ms + 1, run_id="run-1-loop"
    )
    loop_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_loop_fetch, []), loop_request
    ).fetch_partitioned_rows()
    assert (loop_result.complete, flags_by_key["self_loop_hit"]) == (True, True)
    assert [parsed_row["resource_id"] for parsed_row in loop_result.rows] == ["org-c"]


@pytest.mark.asyncio
async def test_centene_keyset_advances_past_sub_threshold_truncated_pages_without_has_next(monkeypatch):
    """Capture all rows when Centene returns <150 post-filtered rows with has_next=False."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 150)
    window_start_ms = centene.parse_last_updated_ms("2026-07-01T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 60_000
    all_orgs = [
        _synthetic_org(f"org-{idx}", centene.format_utc_ms(window_start_ms + idx * 5_000)) for idx in range(1, 7)
    ]

    async def _truncated_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        ge_ms, lt_ms = _parse_window_bounds(url)
        matched_orgs = [
            rec
            for rec in all_orgs
            if ge_ms <= (centene.parse_last_updated_ms(rec["meta"]["lastUpdated"]) or -1) < lt_ms
        ]
        # Simulate post-filtering returning only 2 visible rows and dropping link[next].
        return 200, _bundle(url, matched_orgs[:2]), None, 5

    fake_dir = _make_fake_directory(_truncated_fetch, [])
    request = _make_partition_request(
        "Organization", directory.ProviderDirectoryOrganization, window_start_ms, window_end_ms, run_id="run-trunc"
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert sorted(parsed_row["resource_id"] for parsed_row in fetch_result.rows) == [
        f"org-{idx}" for idx in range(1, 7)
    ]


@pytest.mark.asyncio
async def test_centene_handles_self_link_bleed_and_deleted_row_empty_pages(monkeypatch):
    """Accept verified entries despite self-link bleed; split empty deleted-row windows; fail unverified 1ms empty."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene_partition, "_MAX_EMPTY_SELF_RETRIES", 2)
    window_start_ms = centene.parse_last_updated_ms("2026-09-01T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 4_000
    hidden_org = _synthetic_org("org-late", centene.format_utc_ms(window_start_ms + 3_000))
    third_party_self = f"{centene.API_BASE}/Organization?_include=Location:organization&address-postalcode=60426"
    call_counts_by_slice: dict[tuple[int, int], int] = {}

    async def _bleeding_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        ge_ms, lt_ms = _parse_window_bounds(url)
        call_counts_by_slice[(ge_ms, lt_ms)] = call_counts_by_slice.get((ge_ms, lt_ms), 0) + 1
        # Full window has deleted rows masking the second half via has_next.
        if ge_ms == window_start_ms and lt_ms == window_end_ms:
            return 200, _bundle(third_party_self, [], next_url=f"{url}&_next=del1&_page=2"), None, 5
        matched_orgs = [hidden_org] if ge_ms <= (window_start_ms + 3_000) < lt_ms else []
        if matched_orgs:
            # Non-empty pages are accepted even when external traffic corrupts Bundle.link[self].
            return 200, _bundle(third_party_self, matched_orgs), None, 5
        # Empty slice bleeds once, then verifies cleanly on retry.
        if call_counts_by_slice[(ge_ms, lt_ms)] == 1:
            return 200, _bundle(third_party_self, []), None, 5
        return 200, _bundle(url, []), None, 5

    fake_dir = _make_fake_directory(_bleeding_fetch, [])
    request = _make_partition_request(
        "Organization", directory.ProviderDirectoryOrganization, window_start_ms, window_end_ms, run_id="run-self-bleed"
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert [parsed_row["resource_id"] for parsed_row in fetch_result.rows] == ["org-late"]

    # An unverified 1ms empty slice must fail instead of silently completing empty.
    async def _always_bleed_empty(_src: Any, url: str, *, timeout: int):
        del url, timeout
        return 200, _bundle(third_party_self, []), None, 5

    fail_request = _make_partition_request(
        "Organization",
        directory.ProviderDirectoryOrganization,
        window_start_ms,
        window_start_ms + 1,
        run_id="run-unverified-empty",
    )
    fail_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_always_bleed_empty, []), fail_request
    ).fetch_partitioned_rows()
    assert fail_result.complete is False
    assert fail_result.error == "centene_empty_self_verification_exhausted"


@pytest.mark.asyncio
async def test_centene_splits_unread_continuation_and_fails_empty_1ms_budget(monkeypatch):
    """Split multi-ms windows with unread continuations and fail when 1ms empty-page budget expires."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene_partition, "_MAX_EMPTY_1MS_PAGES", 2)
    window_start_ms = centene.parse_last_updated_ms("2026-09-02T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 10_000
    early_org = _synthetic_org("org-early", centene.format_utc_ms(window_start_ms + 2_000))
    late_org = _synthetic_org("org-late", centene.format_utc_ms(window_start_ms + 8_000))

    async def _unsorted_continuation_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        ge_ms, lt_ms = _parse_window_bounds(url)
        if ge_ms == window_start_ms and lt_ms == window_end_ms:
            # Page 1 returns late_org first and points to a continuation; runner must split instead of retiring [0, 8000).
            return 200, _bundle(url, [late_org], next_url=f"{url}&_next=p2&_page=2"), None, 5
        matched_orgs = [
            rec
            for rec in (early_org, late_org)
            if ge_ms <= (centene.parse_last_updated_ms(rec["meta"]["lastUpdated"]) or -1) < lt_ms
        ]
        return 200, _bundle(url, matched_orgs), None, 5

    split_request = _make_partition_request(
        "Organization", directory.ProviderDirectoryOrganization, window_start_ms, window_end_ms, run_id="run-cont-split"
    )
    split_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_unsorted_continuation_fetch, []), split_request
    ).fetch_partitioned_rows()
    assert split_result.complete is True
    assert sorted(parsed_row["resource_id"] for parsed_row in split_result.rows) == ["org-early", "org-late"]

    # 1ms empty deleted-row chain hitting budget cap with next_url still set must fail instead of completing empty.
    base_1ms = centene.build_window_url("Organization", window_start_ms, window_start_ms + 1)

    async def _endless_empty_1ms(_src: Any, url: str, *, timeout: int):
        del timeout
        page_idx = int(dict(parse_qsl(urlsplit(url).query, keep_blank_values=True)).get("_page") or "1")
        return 200, _bundle(url, [], next_url=f"{base_1ms}&_next=e{page_idx + 1}&_page={page_idx + 1}"), None, 5

    empty_budget_request = _make_partition_request(
        "Organization",
        directory.ProviderDirectoryOrganization,
        window_start_ms,
        window_start_ms + 1,
        run_id="run-empty-budget",
    )
    empty_budget_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_endless_empty_1ms, []), empty_budget_request
    ).fetch_partitioned_rows()
    assert empty_budget_result.complete is False
    assert empty_budget_result.error and empty_budget_result.error.startswith(
        "centene_1ms_empty_page_budget_exhausted:"
    )


@pytest.mark.asyncio
async def test_centene_fails_cyclic_empty_1ms_cursor() -> None:
    window_start_ms = 1_767_225_600_000
    base_1ms = centene.build_window_url("Organization", window_start_ms, window_start_ms + 1)

    async def _cyclic_empty_1ms(_src: Any, url: str, *, timeout: int):
        del timeout
        return 200, _bundle(url, [], next_url=f"{base_1ms}&_next=loop&_page=2"), None, 5

    empty_cycle_request = _make_partition_request(
        "Organization",
        directory.ProviderDirectoryOrganization,
        window_start_ms,
        window_start_ms + 1,
        run_id="run-empty-cycle",
    )
    empty_cycle_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_cyclic_empty_1ms, []), empty_cycle_request
    ).fetch_partitioned_rows()
    assert empty_cycle_result.complete is False
    assert empty_cycle_result.error and empty_cycle_result.error.startswith("centene_1ms_empty_cursor_cycle:")


def _build_burst_refine_fetch(
    instant_ms: int,
    instant_iso: str,
    practitioner_records: list[dict[str, Any]],
    call_counts_by_key: dict[str, int],
):
    base_url = centene.build_window_url("Practitioner", instant_ms, instant_ms + 1)
    wrong_self = centene.build_window_url("Practitioner", instant_ms, instant_ms + 1, extra_params=(("family", "a"),))

    async def _burst_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if query_by_name.get("family:exact") == "s":
            return 200, _bundle(url, [_synthetic_practitioner("p-exact-s", instant_iso)]), None, 5
        family_prefix = query_by_name.get("family")
        if family_prefix is None:
            if query_by_name.get("_page") == "2":
                return None, None, "TimeoutError", 15_000
            call_counts_by_key["base_p1_calls"] += 1
            next_u = None if call_counts_by_key["base_p1_calls"] == 1 else f"{base_url}&_next=c2&_page=2"
            return 200, _bundle(url, practitioner_records[:2], next_url=next_u), None, 5
        if family_prefix == "s":
            return None, None, "TimeoutError", 15_000
        if family_prefix == "s'":
            return 200, _bundle(url, [_synthetic_practitioner("p-apos", instant_iso)]), None, 5
        if family_prefix == "sm":
            return 200, _bundle(url, [practitioner_records[2]]), None, 5
        if family_prefix == "m":
            call_counts_by_key["family_m_calls"] += 1
            if call_counts_by_key["family_m_calls"] == 1:
                return 200, _bundle(wrong_self, [practitioner_records[0]]), None, 5
            return 200, _bundle(url, [practitioner_records[3]]), None, 5
        return 200, _bundle(url, []), None, 5

    return _burst_fetch


@pytest.mark.asyncio
async def test_centene_1ms_burst_recovers_dropped_next_and_refines_timeout_prefix(monkeypatch):
    """Retry dropped next links on full 1ms burst pages and refine timed-out 1-char secondary prefixes."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    monkeypatch.setattr(centene, "PAGE_COUNT", 2)
    monkeypatch.setattr(centene, "_ALPHANUMERIC_PREFIXES", ("s", "m"))
    instant_ms = centene.parse_last_updated_ms("2026-06-18T16:01:20.567Z")
    assert instant_ms is not None
    instant_iso = centene.format_utc_ms(instant_ms)
    practitioner_records = [_synthetic_practitioner(f"p-{idx}", instant_iso) for idx in (1, 2, 3, 4)]
    call_counts_by_key = {"base_p1_calls": 0, "family_m_calls": 0}
    burst_fetch = _build_burst_refine_fetch(instant_ms, instant_iso, practitioner_records, call_counts_by_key)
    request = _make_partition_request(
        "Practitioner", directory.ProviderDirectoryPractitioner, instant_ms, instant_ms + 1, run_id="run-refine"
    )
    fetch_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(burst_fetch, []), request
    ).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert call_counts_by_key == {"base_p1_calls": 2, "family_m_calls": 2}
    assert sorted(parsed_row["resource_id"] for parsed_row in fetch_result.rows) == [
        "p-1",
        "p-2",
        "p-3",
        "p-4",
        "p-apos",
        "p-exact-s",
    ]


@pytest.mark.asyncio
async def test_centene_partition_runner_splits_wide_window_on_timeout():
    """Split wide windows immediately on timeout without waiting for retries."""
    centene_partition.clear_runtimes()
    window_start_ms = centene.parse_last_updated_ms("2026-12-01T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 120_000
    target_org = _synthetic_org("org-after-split", centene.format_utc_ms(window_start_ms + 75_000))

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        ge_ms, lt_ms = _parse_window_bounds(url)
        if lt_ms - ge_ms > centene.WIDE_SPLIT_MIN_SPAN_MS:
            assert timeout == centene.WIDE_WINDOW_TIMEOUT_SECONDS
            return None, None, "TimeoutError", 15_000
        matched_orgs = [target_org] if ge_ms <= (window_start_ms + 75_000) < lt_ms else []
        return 200, _bundle(url, matched_orgs), None, 5

    checkpoint_records: list[dict[str, Any]] = []
    fake_dir = _make_fake_directory(_fake_fetch, checkpoint_records)
    request = _make_partition_request(
        "Organization", directory.ProviderDirectoryOrganization, window_start_ms, window_end_ms, run_id="run-wide"
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert [parsed_row["resource_id"] for parsed_row in fetch_result.rows] == ["org-after-split"]


@pytest.mark.asyncio
async def test_centene_partition_runner_handles_1ms_burst_with_secondary_filters(monkeypatch):
    """Harvest both isolated cursor pages and secondary filter slices on a 1ms bulk-load burst."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    monkeypatch.setattr(centene, "_ALPHANUMERIC_PREFIXES", ("a", "b"))
    instant_ms = centene.parse_last_updated_ms("2021-06-18T16:01:20.567Z")
    assert instant_ms is not None
    ts = centene.format_utc_ms(instant_ms)
    practitioner_records = [_synthetic_practitioner(f"p-{idx}", ts) for idx in (1, 2, 3, 4)]

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if query_by_name.get("family") == "a":
            return 200, _bundle(url, [practitioner_records[0], practitioner_records[2]]), None, 5
        if query_by_name.get("family") == "b":
            return 200, _bundle(url, [practitioner_records[3]]), None, 5
        if query_by_name.get("_page") == "2":
            return 200, _bundle(url, [practitioner_records[1]]), None, 5
        next_u = f"{centene.build_window_url('Practitioner', instant_ms, instant_ms + 1)}&_next=cur1&_page=2"
        return 200, _bundle(url, [practitioner_records[0], practitioner_records[1]], next_url=next_u), None, 5

    checkpoint_records: list[dict[str, Any]] = []
    fake_dir = _make_fake_directory(_fake_fetch, checkpoint_records)
    request = _make_partition_request(
        "Practitioner", directory.ProviderDirectoryPractitioner, instant_ms, instant_ms + 1, run_id="run-1ms"
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert sorted(parsed_row["resource_id"] for parsed_row in fetch_result.rows) == ["p-1", "p-2", "p-3", "p-4"]


@pytest.mark.asyncio
async def test_centene_partition_runner_fails_1ms_burst_when_page_budget_exhausted(monkeypatch):
    """Fail a 1ms burst interval instead of marking it complete when cursor-page budget is exhausted."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    monkeypatch.setattr(centene_partition, "_MAX_1MS_NEXT_PAGES", 3)
    instant_ms = centene.parse_last_updated_ms("2021-06-18T16:01:20.567Z")
    assert instant_ms is not None
    ts = centene.format_utc_ms(instant_ms)
    base_url = centene.build_window_url("OrganizationAffiliation", instant_ms, instant_ms + 1)

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        page_idx = int(query_by_name.get("_page") or "1")
        page_entries = [
            {
                "resourceType": "OrganizationAffiliation",
                "id": f"oa-{page_idx}-{slot}",
                "meta": {"lastUpdated": ts},
                "active": True,
            }
            for slot in (1, 2)
        ]
        next_u = f"{base_url}&_next=cur-{page_idx + 1}&_page={page_idx + 1}"
        return 200, _bundle(url, page_entries, next_url=next_u), None, 5

    checkpoint_records: list[dict[str, Any]] = []
    fake_dir = _make_fake_directory(_fake_fetch, checkpoint_records)
    request = _make_partition_request(
        "OrganizationAffiliation",
        directory.ProviderDirectoryOrganizationAffiliation,
        instant_ms,
        instant_ms + 1,
        run_id="run-1ms-budget",
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is False
    assert fetch_result.error is not None
    assert fetch_result.error.startswith(
        f"centene_1ms_burst_page_budget_exhausted:OrganizationAffiliation:{instant_ms}:{instant_ms + 1}:pages=3"
    )
    assert fetch_result.rows == []
    assert checkpoint_records == []


@pytest.mark.asyncio
async def test_centene_partition_runner_wide_single_attempt_and_distinct_observations(monkeypatch):
    """Use single-attempt fetch for wide windows and preserve newer observations of committed IDs."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "partition_concurrency", lambda: 1)
    window_start_ms = centene.parse_last_updated_ms("2026-12-01T00:00:00.000Z")
    assert window_start_ms is not None
    window_end_ms = window_start_ms + 120_000
    older_org = _synthetic_org("org-1", centene.format_utc_ms(window_start_ms + 10_000), name="Old Name")
    newer_org = _synthetic_org("org-1", centene.format_utc_ms(window_start_ms + 80_000), name="New Name")
    fetch_calls: list[str] = []

    async def _fake_once(_src: Any, url: str, *, timeout: int):
        del url
        fetch_calls.append("once")
        assert timeout == centene.WIDE_WINDOW_TIMEOUT_SECONDS
        return None, None, "TimeoutError", 15_000

    async def _fake_retryable(_src: Any, url: str, *, timeout: int):
        del timeout
        fetch_calls.append("retryable")
        ge_ms, lt_ms = _parse_window_bounds(url)
        matched_orgs = [
            org
            for org in (older_org, newer_org)
            if ge_ms <= (centene.parse_last_updated_ms(org["meta"]["lastUpdated"]) or -1) < lt_ms
        ]
        return 200, _bundle(url, matched_orgs), None, 5

    checkpoint_records: list[dict[str, Any]] = []
    fake_dir = _make_fake_directory(_fake_retryable, checkpoint_records)
    fake_dir._fetch_source_json_once = _fake_once
    request = dataclasses.replace(
        _make_partition_request(
            "Organization", directory.ProviderDirectoryOrganization, window_start_ms, window_end_ms, run_id="run-obs"
        ),
        row_batch_size=1,
    )
    fetch_result = await centene_partition.CentenePartitionRunner(fake_dir, request).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert fetch_calls[0] == "once"
    assert sorted(parsed_row["name"] for parsed_row in fetch_result.rows) == ["New Name", "Old Name"]


@pytest.mark.asyncio
async def test_centene_burst_fails_cyclic_cursor(monkeypatch):
    """Fail cyclic 1ms bursts that lack secondary filters or total coverage proof."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    instant_ms = centene.parse_last_updated_ms("2021-06-18T16:01:20.567Z")
    assert instant_ms is not None
    ts = centene.format_utc_ms(instant_ms)
    oa_base = centene.build_window_url("OrganizationAffiliation", instant_ms, instant_ms + 1)

    async def _cyclic_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        page_entries = [
            {"resourceType": "OrganizationAffiliation", "id": f"oa-{slot}", "meta": {"lastUpdated": ts}, "active": True}
            for slot in (1, 2)
        ]
        bundle = _bundle(url, page_entries, next_url=f"{oa_base}&_next=loop&_page=2")
        bundle["total"] = 5
        return 200, bundle, None, 5

    cyclic_request = _make_partition_request(
        "OrganizationAffiliation",
        directory.ProviderDirectoryOrganizationAffiliation,
        instant_ms,
        instant_ms + 1,
        run_id="run-cycle",
    )
    cyclic_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_cyclic_fetch, []), cyclic_request
    ).fetch_partitioned_rows()
    assert cyclic_result.complete is False
    assert cyclic_result.error and cyclic_result.error.startswith("centene_1ms_burst_cursor_cycle:")


@pytest.mark.asyncio
async def test_centene_burst_walks_duplicate_secondary_page(monkeypatch):
    """Keep walking secondary filter cursors after a duplicate-only page."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 2)
    monkeypatch.setattr(centene, "_ALPHANUMERIC_PREFIXES", ("a",))
    instant_ms = centene.parse_last_updated_ms("2021-06-18T16:01:20.567Z")
    assert instant_ms is not None
    ts = centene.format_utc_ms(instant_ms)
    practitioner_records = [_synthetic_practitioner(f"p-{idx}", ts) for idx in (1, 2, 3)]
    fam_base = centene.build_window_url("Practitioner", instant_ms, instant_ms + 1, extra_params=(("family", "a"),))

    async def _dup_secondary_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        query_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if query_by_name.get("family") == "a":
            page = query_by_name.get("_page") or "1"
            if page == "1":
                return 200, _bundle(url, [practitioner_records[0]], next_url=f"{fam_base}&_next=f2&_page=2"), None, 5
            if page == "2":
                return 200, _bundle(url, [practitioner_records[1]], next_url=f"{fam_base}&_next=f3&_page=3"), None, 5
            return 200, _bundle(url, [practitioner_records[2]]), None, 5
        return 200, _bundle(url, [practitioner_records[0], practitioner_records[1]]), None, 5

    dup_request = _make_partition_request(
        "Practitioner", directory.ProviderDirectoryPractitioner, instant_ms, instant_ms + 1, run_id="run-dup-sec"
    )
    dup_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_dup_secondary_fetch, []), dup_request
    ).fetch_partitioned_rows()
    assert dup_result.complete is True
    assert sorted(parsed_row["resource_id"] for parsed_row in dup_result.rows) == ["p-1", "p-2", "p-3"]


@pytest.mark.asyncio
async def test_centene_sub_threshold_follows_unvisited_next_cursor(monkeypatch):
    """Continue to page 3 when sub-threshold page 2 repeats page 1 IDs but links to an unvisited cursor."""
    centene_partition.clear_runtimes()
    monkeypatch.setattr(centene, "LEAF_SPLIT_THRESHOLD", 5)
    instant_ms = centene.parse_last_updated_ms("2026-12-07T00:00:00.000Z")
    assert instant_ms is not None
    ts = centene.format_utc_ms(instant_ms)
    base_url = centene.build_window_url("OrganizationAffiliation", instant_ms, instant_ms + 1)
    first_affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "oa-a",
        "meta": {"lastUpdated": ts},
        "active": True,
    }
    second_affiliation_by_field = {
        "resourceType": "OrganizationAffiliation",
        "id": "oa-b",
        "meta": {"lastUpdated": ts},
        "active": True,
    }

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        page = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True)).get("_page") or "1"
        if page == "1":
            return 200, _bundle(url, [first_affiliation_by_field], next_url=f"{base_url}&_next=p2&_page=2"), None, 5
        if page == "2":
            return 200, _bundle(url, [first_affiliation_by_field], next_url=f"{base_url}&_next=p3&_page=3"), None, 5
        return 200, _bundle(url, [second_affiliation_by_field]), None, 5

    partition_request = _make_partition_request(
        "OrganizationAffiliation",
        directory.ProviderDirectoryOrganizationAffiliation,
        instant_ms,
        instant_ms + 1,
        run_id="run-sub-p3",
    )
    fetch_result = await centene_partition.CentenePartitionRunner(
        _make_fake_directory(_fake_fetch, []), partition_request
    ).fetch_partitioned_rows()
    assert fetch_result.complete is True
    assert sorted(parsed_row["resource_id"] for parsed_row in fetch_result.rows) == ["oa-a", "oa-b"]


def _build_close_references_fake_fetch(flags_by_key: dict[str, bool]):
    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        if url.endswith("/Organization/net-1"):
            if not flags_by_key["bleed"]:
                flags_by_key["bleed"] = True
                return 200, _synthetic_org("wrong-org", "2026-12-07T00:00:00.000Z"), None, 5
            return 200, _synthetic_org("net-1", "2026-12-07T00:00:00.000Z", name="Ambetter Network"), None, 5
        if url.endswith("/Practitioner/prac-404"):
            return 404, {"resourceType": "OperationOutcome", "issue": [{"code": "not-found"}]}, None, 5
        if url.endswith("/Organization/prov-1"):
            return 200, _synthetic_org("prov-1", "2026-12-07T00:00:00.000Z", name="Clinic"), None, 5
        raise AssertionError(f"Unexpected URL fetched: {url}")

    return _fake_fetch


@pytest.mark.asyncio
async def test_centene_close_references_recovers_direct_get_bleed_and_skips_excess_orphans(monkeypatch):
    """Recover from direct-GET bleed, confirm 404s, close bounded supplemental refs, and record excess orphans."""
    from process import provider_directory_uhc_scan as uhc_scan

    monkeypatch.setattr(centene, "REPAIR_BULK_ORPHAN_DIRECT_GET_CAP", 2)
    source_record = _centene_source_record()
    flags_by_key = {"bleed": False}
    persisted_batches: list[tuple[type, list[dict[str, Any]]]] = []

    async def _fake_missing_since(_dir: Any, _ds: str, fields_by_source: Any, *, watermark: Any = None):
        del watermark
        if fields_by_source is centene.MANDATORY_REFERENCE_FIELDS:
            return (
                ([("Organization", "net-1"), ("Practitioner", "prac-404")], 1)
                if not persisted_batches
                else ([("Practitioner", "prac-404")], 2)
            )
        return [("Organization", "prov-1"), ("Location", "loc-1"), ("Location", "loc-2"), ("Location", "loc-3")], None

    async def _persist(model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_batches.append((model, batch_rows))
        return len(batch_rows)

    monkeypatch.setattr(uhc_scan, "missing_references_since", _fake_missing_since)
    monkeypatch.setattr(uhc_scan, "stored_resource_counts", lambda _d, _ds, rts: _async_val({rt: 10 for rt in rts}))
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, _diag: True)
    fake_dir = SimpleNamespace(
        _canonical_base=directory._canonical_base,
        _clean_text=directory._clean_text,
        _rest_bundle_acquisition=directory._rest_bundle_acquisition,
        is_source_storage_required=lambda: True,
        parse_fhir_resource=directory.parse_fhir_resource,
        _fetch_source_json=_build_close_references_fake_fetch(flags_by_key),
        _is_transient_source_fetch_failure=lambda *_args: False,
    )
    diagnostics_by_type = {rt: {"complete": True} for rt in centene.FETCH_ORDER}
    await centene.close_references(
        fake_dir,
        source_record,
        _persist,
        diagnostics_by_type,
        {rt: 5 for rt in centene.FETCH_ORDER},
        timeout=30,
        run_id="run-close",
    )
    assert flags_by_key["bleed"] is True
    assert sorted(parsed_row["resource_id"] for _m, batch_rows in persisted_batches for parsed_row in batch_rows) == [
        "net-1",
        "prov-1",
    ]
    assert diagnostics_by_type["Organization"]["centene_acquisition"]["skipped_bulk_orphan_references"] == {
        "Location": 3
    }
    assert diagnostics_by_type["Organization"]["centene_acquisition"]["supplemental_phase_status"] == "completed"
    assert diagnostics_by_type["Organization"]["centene_acquisition"]["confirmed_not_found"] == 1


@pytest.mark.asyncio
async def test_centene_close_references_rechecks_mandatory_after_supplemental(monkeypatch):
    """Recheck mandatory refs introduced by supplemental writes."""
    from process import provider_directory_uhc_scan as uhc_scan

    source_record = _centene_source_record()
    persisted_ids: list[str] = []

    async def _fake_missing_since(_dir: Any, _ds: str, fields_by_source: Any, *, watermark: Any = None):
        del watermark
        if fields_by_source is centene.MANDATORY_REFERENCE_FIELDS:
            if "supp-org" in persisted_ids and "parent-net" not in persisted_ids:
                return [("Organization", "parent-net")], 2
            return [], 1
        return ([("Organization", "supp-org")], None) if "supp-org" not in persisted_ids else ([], None)

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        if url.endswith("/Organization/supp-org"):
            return 200, _synthetic_org("supp-org", "2026-12-07T00:00:00.000Z", name="Clinic"), None, 5
        if url.endswith("/Organization/parent-net"):
            return 200, _synthetic_org("parent-net", "2026-12-07T00:00:00.000Z", name="Parent Network"), None, 5
        raise AssertionError(f"Unexpected URL: {url}")

    async def _persist(_model: type, batch_rows: list[dict[str, Any]]) -> int:
        persisted_ids.extend(parsed_row["resource_id"] for parsed_row in batch_rows)
        return len(batch_rows)

    monkeypatch.setattr(uhc_scan, "missing_references_since", _fake_missing_since)
    monkeypatch.setattr(uhc_scan, "stored_resource_counts", lambda _d, _ds, rts: _async_val({rt: 4 for rt in rts}))
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, _diag: True)
    fake_dir = SimpleNamespace(
        _canonical_base=directory._canonical_base,
        _clean_text=directory._clean_text,
        _rest_bundle_acquisition=directory._rest_bundle_acquisition,
        is_source_storage_required=lambda: True,
        parse_fhir_resource=directory.parse_fhir_resource,
        _fetch_source_json=_fake_fetch,
        _is_transient_source_fetch_failure=lambda *_args: False,
    )
    diagnostics_by_type = {rt: {"complete": True} for rt in centene.FETCH_ORDER}
    await centene.close_references(
        fake_dir,
        source_record,
        _persist,
        diagnostics_by_type,
        {rt: 1 for rt in centene.FETCH_ORDER},
        timeout=30,
        run_id="run-post",
    )
    assert persisted_ids == ["supp-org", "parent-net"]


@pytest.mark.asyncio
async def test_centene_close_references_releases_runtime_on_error(monkeypatch):
    """Always release the partition runtime cache when reference closure raises."""
    from process import provider_directory_uhc_scan as uhc_scan

    released_keys: list[tuple[str, str | None]] = []
    monkeypatch.setattr(centene_partition, "release_runtime", lambda sid, rid: released_keys.append((sid, rid)))
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, _diag: True)

    async def _boom(*_args: Any, **_kwargs: Any):
        raise RuntimeError("persist_failed")

    monkeypatch.setattr(uhc_scan, "missing_references_since", _boom)
    fake_dir = SimpleNamespace(
        _clean_text=directory._clean_text,
        is_source_storage_required=lambda: True,
    )
    diagnostics_by_type = {rt: {"complete": True} for rt in centene.FETCH_ORDER}
    with pytest.raises(RuntimeError, match="persist_failed"):
        await centene.close_references(
            fake_dir,
            _centene_source_record(),
            lambda *_args: _async_val(0),
            diagnostics_by_type,
            {rt: 1 for rt in centene.FETCH_ORDER},
            timeout=30,
            run_id="run-err",
        )
    assert released_keys == [(centene.SOURCE_ID, "run-err")]


async def _async_val(val: Any) -> Any:
    return val


def test_centene_route_accepts_dedicated_proxy_pool_binding():
    """Allow Centene acquisition routes to bind a dedicated proxy pool Secret."""
    from api import provider_directory_source_worker as worker_routes

    route_by_field = {
        "root_run_id": None,
        "source_id": centene.SOURCE_ID,
        "endpoint_scope": centene.API_BASE,
        "image": "ghcr.io/example/worker@sha256:" + ("a" * 64),
        "secret_name": "example-centene-runtime",
        "proxy_pool": {"revision": "example-centene-pool-v1", "secret_name": "example-centene-pool-secret"},
    }
    assert worker_routes._route_proxy_pool(route_by_field) == (
        "example-centene-pool-v1",
        "example-centene-pool-secret",
    )
    assert "example-centene-pool-secret" in worker_routes._route_proxy_secrets(route_by_field)


def _org_with_source(resource_id: str, last_updated: str, name: str, source_tag: str) -> dict[str, Any]:
    return {
        **_synthetic_org(resource_id, last_updated, name=name),
        "meta": {"lastUpdated": last_updated, "source": source_tag},
    }


@pytest.mark.asyncio
async def test_centene_coalesces_multi_feed_duplicate_resource_ids_within_flush_batch():
    """Keep the newest observation per resource_id within one flush batch to avoid semantic payload conflicts."""
    centene_partition.clear_runtimes()
    window_start_ms = 1_767_999_600_000
    window_end_ms = window_start_ms + 3_600_000
    org_records = (
        _org_with_source("10236", "2026-01-09T23:18:08.552+00:00", "Example Network", "FEED_A"),
        _org_with_source("10237", "2026-01-09T23:20:00.000+00:00", "Second Network", "FEED_A"),
        _org_with_source("10236", "2026-01-09T23:23:40.444+00:00", "Example Network", "FEED_B"),
    )
    persisted_batches: list[list[dict[str, Any]]] = []

    async def _fetch_feed_dups(_src: Any, url: str, *, timeout: int):
        del timeout
        ge_ms, lt_ms = _parse_window_bounds(url)
        matched_orgs = [
            org
            for org in org_records
            if ge_ms <= (centene.parse_last_updated_ms(org["meta"]["lastUpdated"]) or -1) < lt_ms
        ]
        return 200, _bundle(url, matched_orgs), None, 5

    async def _strict_batch_handler(model: type, batch_rows: list[dict[str, Any]]) -> int:
        prepared_rows = directory._endpoint_dataset_resource_rows(
            model,
            batch_rows,
            dataset_id="pdds_centene_batch_test",
            resource_hash_contract=directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        )
        persisted_batches.append(prepared_rows)
        return len(prepared_rows)

    request = dataclasses.replace(
        _make_partition_request(
            "Organization",
            directory.ProviderDirectoryOrganization,
            window_start_ms,
            window_end_ms,
            run_id="run-multi-feed-coalesce",
            row_batch_handler=_strict_batch_handler,
        ),
        retain_rows=False,
    )
    runner = centene_partition.CentenePartitionRunner(_make_fake_directory(_fetch_feed_dups, []), request)
    coalesced_rows, _digests = runner._coalesce_batch_rows(
        [
            {"resource_id": "10236", "fhir_meta": {"lastUpdated": "2026-01-09T23:23:40.444+00:00", "source": "FEED_B"}},
            {"resource_id": "10236", "fhir_meta": {"lastUpdated": "2026-01-09T23:18:08.552+00:00", "source": "FEED_A"}},
        ]
    )
    assert len(coalesced_rows) == 1 and coalesced_rows[0]["fhir_meta"]["source"] == "FEED_B"

    fetch_result = await runner.fetch_partitioned_rows()
    assert fetch_result.complete is True and len(persisted_batches) == 1
    payload_by_id = {entry["resource_id"]: entry["payload_json"] for entry in persisted_batches[0]}
    assert sorted(payload_by_id) == ["10236", "10237"]
    assert payload_by_id["10236"]["fhir_meta"] == {"lastUpdated": "2026-01-09T23:23:40.444+00:00", "source": "FEED_B"}


@pytest.mark.asyncio
async def test_centene_repair_round_deduplicates_repeated_missing_keys():
    """Fetch and persist each (resource_type, resource_id) once even when repeated in missing_keys."""
    fetched_urls: list[str] = []
    persisted_ids: list[str] = []

    async def _fake_fetch(_src: Any, url: str, *, timeout: int):
        del timeout
        fetched_urls.append(url)
        return 200, _synthetic_org("org-dup", "2026-12-07T00:00:00.000Z"), None, 5

    async def _persist(_model: Any, batch_rows: list[dict[str, Any]]) -> int:
        persisted_ids.extend(row["resource_id"] for row in batch_rows)
        return len(batch_rows)

    fake_dir = SimpleNamespace(
        _fetch_source_json=_fake_fetch,
        _is_transient_source_fetch_failure=lambda *_a: False,
        _rest_bundle_acquisition=directory._rest_bundle_acquisition,
        parse_fhir_resource=directory.parse_fhir_resource,
    )
    counts_by_type = {"Organization": centene.Counter()}
    failed_keys = await centene._run_repair_round(
        fake_dir,
        _centene_source_record(),
        _persist,
        [("Organization", "org-dup"), ("Organization", "org-dup")],
        counts_by_type,
        gate=centene._IsolatedConcurrencyGate(2),
        timeout=30,
        run_id="run-repair-dedup",
    )
    assert failed_keys == []
    assert len(fetched_urls) == 1
    assert persisted_ids == ["org-dup"]
    assert counts_by_type["Organization"]["found"] == 1


@pytest.mark.asyncio
async def test_centene_close_references_skips_repair_when_candidate_already_prepared(monkeypatch):
    """Skip HTTP reference repair and candidate writes when resuming a sealed prepared candidate."""
    from process import provider_directory_uhc_scan as uhc_scan

    released_keys: list[tuple[str, str | None]] = []
    monkeypatch.setattr(centene_partition, "release_runtime", lambda sid, rid: released_keys.append((sid, rid)))
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, _diag: True)
    monkeypatch.setattr(centene, "_is_candidate_prepared", lambda _d, _ds: _async_val(True))
    monkeypatch.setattr(
        uhc_scan,
        "stored_resource_counts",
        lambda _d, _ds, rts: _async_val({rt: 7 for rt in rts}),
    )

    async def _unexpected(*_args: Any, **_kwargs: Any):
        raise AssertionError("Prepared candidate must not invoke reference repair or persist")

    monkeypatch.setattr(centene, "_repair_missing_references", _unexpected)
    fake_dir = SimpleNamespace(
        _clean_text=directory._clean_text,
        is_source_storage_required=lambda: True,
    )
    diagnostics_by_type = {rt: {"complete": True} for rt in centene.FETCH_ORDER}
    counts_by_type = {rt: 0 for rt in centene.FETCH_ORDER}
    await centene.close_references(
        fake_dir,
        _centene_source_record(),
        _unexpected,
        diagnostics_by_type,
        counts_by_type,
        timeout=30,
        run_id="run-prepared-resume",
    )
    assert released_keys == [(centene.SOURCE_ID, "run-prepared-resume")]
    assert counts_by_type["Organization"] == 7
    assert counts_by_type["Practitioner"] == 7
    assert counts_by_type["Location"] == 7
    acq = diagnostics_by_type["Organization"]["centene_acquisition"]
    assert acq["supplemental_phase_status"] == "prepared_reused"
    assert acq["unresolved_references"] == 0
    assert acq["confirmed_not_found"] == 0
    assert "error" not in diagnostics_by_type["Organization"]
