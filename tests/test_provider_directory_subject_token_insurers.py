# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Public Subject-Token insurer FHIR transport, normalization, partitioning, and closure tests."""

from __future__ import annotations

import base64
import contextlib
import copy
import functools
import importlib
import json
import re
import time
from types import SimpleNamespace
from urllib.parse import parse_qsl, urlsplit

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_source_proxy as source_proxy
from process import provider_directory_subject_token_fhir as subject_token_fhir
from process import provider_directory_subject_token_insurers as subject_token_insurers
from process import provider_directory_subject_token_partition as subject_token_partition
from process import provider_directory_subject_token_plan as subject_token_plan
from process import provider_directory_uhc_scan as uhc_scan
from scripts.research.provider_directory_endpoint_acquisition_harness import load_manifest

directory = importlib.import_module("process.provider_directory_fhir")
FHIR_ID_RE = re.compile(r"^[A-Za-z0-9.-]{1,64}$")
REGENCE = subject_token_insurers.insurer_for_entry_id("regence")
BRIDGESPAN = subject_token_insurers.insurer_for_entry_id("bridgespan")
PERFORMCARE_NJ = subject_token_insurers.insurer_for_entry_id("performcare-nj")
QUARTZ = subject_token_insurers.insurer_for_entry_id("quartz")
assert REGENCE is not None and BRIDGESPAN is not None and PERFORMCARE_NJ is not None and QUARTZ is not None


@pytest.fixture(autouse=True)
def reset_subject_token_state():
    subject_token_fhir.clear_token_cache()
    subject_token_partition.clear_runtimes()
    yield
    subject_token_fhir.clear_token_cache()
    subject_token_partition.clear_runtimes()


def _seed_by_base() -> dict[str, dict]:
    return {seed_row["api_base"]: seed_row for seed_row in directory.source_selection.configured_seed_rows()}


def _source_for_insurer(insurer: subject_token_insurers.InsurerDirectoryEndpoint) -> dict:
    seed_row = _seed_by_base()[insurer.api_base]
    return directory._source_row_from_seed(seed_row)


def _fake_jwt(exp_offset_seconds: float = 900.0, *, tag: str = "sig") -> str:
    header = base64.urlsafe_b64encode(b'{"alg":"HS256"}').rstrip(b"=").decode("ascii")
    body = json.dumps({"exp": int(time.time() + exp_offset_seconds)}).encode("utf-8")
    encoded_body = base64.urlsafe_b64encode(body).rstrip(b"=").decode("ascii")
    return f"{header}.{encoded_body}.{tag}"


def _bundle(base: str, resources: list[dict], *, total: int | None = None, next_url: str | None = None) -> dict:
    bundle_by_field: dict = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [
            {"resource": entry, "fullUrl": f"{base}/{entry['resourceType']}/{entry['id']}"} for entry in resources
        ],
    }
    if total is not None:
        bundle_by_field["total"] = total
    if next_url is not None:
        bundle_by_field["link"] = [{"relation": "next", "url": next_url}]
    return bundle_by_field


class _FakePartitionHarness:
    def __init__(
        self, insurer: subject_token_insurers.InsurerDirectoryEndpoint, handler, saved=None, *, cancel_error=None
    ):
        self.insurer = insurer
        self.handler = handler
        self.saved = saved
        self.cancel_error = cancel_error
        self.cancel_checks: list[tuple[object, object]] = []
        self.persisted_records: list[tuple[str, str]] = []
        self.cursor_keys: list[str | None] = []
        self.urls: list[str] = []
        self.context = directory.PaginationCheckpointContext(
            canonical_api_base=insurer.api_base,
            source_scope_hash=f"synthetic_{insurer.entry_id}_scope",
            source_ids=(insurer.source_id,),
            owner_run_id=f"synthetic_{insurer.entry_id}_run",
            acquisition_root_run_id=f"synthetic_{insurer.entry_id}_run",
            dataset_id=f"synthetic_{insurer.entry_id}_dataset",
        )

    async def save(
        self,
        _ctx,
        _resource_type,
        *,
        next_url,
        pages_processed,
        rows_processed,
        recent_url_hashes,
        completeness=None,
    ):
        self.saved = directory.PaginationResumeState(
            next_url,
            pages_processed,
            rows_processed,
            tuple(recent_url_hashes),
            complete=next_url is None,
            completeness=copy.deepcopy(completeness),
        )

    async def check_cancel(self, cancel_ctx, cancel_task):
        self.cancel_checks.append((cancel_ctx, cancel_task))
        if self.cancel_error is not None:
            raise self.cancel_error

    async def persist(self, model, resource_rows):
        resource_type = directory.RESOURCE_TYPES_BY_MODEL[model]
        for resource_row in resource_rows:
            self.persisted_records.append((resource_type, resource_row["resource_id"]))
        return len(resource_rows)

    async def fetch(self, _source_record, url, *, timeout):
        _ = timeout
        self.urls.append(url)
        self.cursor_keys.append(source_proxy.PARTITION_CURSOR_KEY.get())
        return self.handler(url)

    def install(self, monkeypatch):
        @contextlib.asynccontextmanager
        async def noop_tx(_db, *, schema=None):
            _ = schema
            yield

        monkeypatch.setattr(directory, "source_checkpoint_transaction", noop_tx)
        monkeypatch.setattr(directory, "_save_pagination_checkpoint", self.save)
        monkeypatch.setattr(directory, "_fetch_source_json", self.fetch)
        monkeypatch.setattr(directory, "_raise_if_resource_import_cancelled", self.check_cancel)
        monkeypatch.setattr(subject_token_partition, "_FALSE_EMPTY_RETRY_DELAYS", (0.0, 0.0, 0.0, 0.0))
        monkeypatch.setattr(subject_token_partition, "_TRANSIENT_COOLDOWN_DELAYS", (0.0, 0.0))
        monkeypatch.setattr(subject_token_partition, "_UNSERVABLE_RECHECK_DELAY", 0.0)


def test_all_insurer_seeds_and_catalog_profiles():
    seeds_by_base = _seed_by_base()
    catalog_by_entry = {item["entry_id"]: item for item in provider_directory_source_catalog()["items"]}
    manifest_by_entry = {entry["entry_id"]: entry for entry in load_manifest()["entries"]}
    assert len(subject_token_insurers.INSURER_DIRECTORIES) == 24
    for insurer in subject_token_insurers.INSURER_DIRECTORIES:
        seed_row = seeds_by_base[insurer.api_base]
        source_row = directory._source_row_from_seed(seed_row)
        catalog_entry = catalog_by_entry[insurer.entry_id]
        assert catalog_entry["source_ids"] == [source_row["source_id"]] == [insurer.source_id]
        assert catalog_entry["canonical_base"] == source_row["canonical_api_base"] == insurer.api_base
        assert catalog_entry["resource_profile"] == insurer.resource_profile
        assert catalog_entry["resources"] == list(insurer.resources)
        assert catalog_entry["runnable"] and catalog_entry["profile_enabled"]
        assert source_row["auth_type"] == "none" and not source_row["requires_registration"]
        assert directory._source_seed_override(seed_row) is None
        assert directory._resource_acquisition_blocked_reason(source_row, catalog_entry["resources"]) is None
        endpoint = directory._provider_directory_api_endpoint_row(source_row)
        assert endpoint is not None and endpoint["endpoint_id"] == insurer.endpoint_id
        assert manifest_by_entry[insurer.entry_id]["resources"] == list(insurer.resources)


def test_transport_settings_and_concurrency(monkeypatch):
    monkeypatch.delenv(subject_token_fhir.CONCURRENCY_ENV, raising=False)
    for insurer in (REGENCE, BRIDGESPAN, PERFORMCARE_NJ):
        source_row = _source_for_insurer(insurer)
        assert insurer.api_base in directory.PAGINATION_CHECKPOINT_API_BASES
        assert directory.source_selection.requires_verified_session(directory, source_row) is True
        assert directory._source_request_interval_seconds(source_row) == 0.05
        assert directory._expected_nonempty_resource_types(source_row) == set(insurer.expected_nonempty_resources)
        assert directory._source_resource_fetch_order(source_row, list(insurer.crawled_resources)) == list(
            insurer.crawled_resources
        )
        assert directory._endpoint_dataset_selected_resources([source_row], list(insurer.resources)) == sorted(
            insurer.crawled_resources
        )
        for resource_type in insurer.crawled_resources:
            assert directory._source_resource_page_count(source_row, resource_type, 1000) == 100
            assert directory._source_resource_timeout(source_row, resource_type, 30) == 60
        assert (
            fhir_response._request_slots_type(directory, source_row, f"{insurer.api_base}/Organization?_count=100")
            is fhir_response._BcbsMiRequestSlots
        )
    assert subject_token_fhir.request_concurrency(directory, [_source_for_insurer(REGENCE)]) >= 32
    monkeypatch.setenv(subject_token_fhir.CONCURRENCY_ENV, "999")
    assert subject_token_fhir.partition_concurrency() == subject_token_fhir.MAX_CONCURRENCY
    monkeypatch.setenv(subject_token_fhir.CONCURRENCY_ENV, "not-an-int")
    assert subject_token_fhir.partition_concurrency() == subject_token_fhir.DEFAULT_CONCURRENCY


def test_normalization_fixes_ids_coordinates_and_addresses():
    plan_by_field = {
        "resourceType": "InsurancePlan",
        "id": "insuranceplan-100",
        "status": "active",
        "name": "Regence Sample Plan",
        "ownedBy": {"reference": "Organization/insurer-RG_I"},
        "administeredBy": {"reference": "Organization/insurer-RG_I"},
        "network": [{"reference": "Organization/network-UHPNPRIM;PUBBLUWAHPN"}],
    }
    parsed_plan = directory.parse_fhir_resource(
        REGENCE.source_id, plan_by_field, resource_url=f"{REGENCE.api_base}/InsurancePlan/insuranceplan-100"
    )
    assert parsed_plan is not None
    norm_insurer = subject_token_fhir.normalize_id("insurer-RG_I")
    norm_network = subject_token_fhir.normalize_id("network-UHPNPRIM;PUBBLUWAHPN")
    assert FHIR_ID_RE.fullmatch(norm_insurer) and FHIR_ID_RE.fullmatch(norm_network)
    assert subject_token_fhir.raw_id_for_fetch(norm_insurer) == "insurer-RG_I"
    assert subject_token_fhir.raw_id_for_fetch(norm_network) == "network-UHPNPRIM;PUBBLUWAHPN"
    assert parsed_plan[1]["owned_by_ref"] == f"Organization/{norm_insurer}"
    assert parsed_plan[1]["network_refs"] == [f"Organization/{norm_network}"]

    loc_by_field = {
        "resourceType": "Location",
        "id": "location-1",
        "status": "active",
        "name": "Clinic",
        "position": {"latitude": -122.66213, "longitude": 45.62902},
        "address": {
            "text": "955 Officers Row Address(address1=955 Officers Row, city=Vancouver, state=WA)",
            "line": ["955 Officers Row"],
            "city": "Vancouver",
            "state": "WA",
            "postalCode": "98661",
        },
    }
    parsed_loc = directory.parse_fhir_resource(
        REGENCE.source_id, loc_by_field, resource_url=f"{REGENCE.api_base}/Location/location-1"
    )
    assert parsed_loc is not None
    assert float(parsed_loc[1]["latitude"]) == pytest.approx(45.62902)
    assert float(parsed_loc[1]["longitude"]) == pytest.approx(-122.66213)
    assert parsed_loc[1]["addresses"][0]["text"] == "955 Officers Row"


def test_resolved_next_url_rewrites_and_isolates_insurers():
    current = f"{REGENCE.api_base}/PractitionerRole?_count=100"
    rewritten = subject_token_fhir.resolved_next_url(
        REGENCE.api_base, current, "/v1/fhir/PractitionerRole?_count=100&_getpagesoffset=100"
    )
    assert rewritten == f"{REGENCE.api_base}/PractitionerRole?_count=100&_getpagesoffset=100"
    internal_rewritten = subject_token_fhir.resolved_next_url(
        REGENCE.api_base,
        current,
        "https://provider-fhir-service.prd2.healthsparq.com/v1/fhir/PractitionerRole?_count=100&_getpagesoffset=100",
    )
    assert internal_rewritten == rewritten
    for bad_link in (
        f"{QUARTZ.api_base}/PractitionerRole?_count=100&_getpagesoffset=100",
        "https://evil.example/v1/fhir/PractitionerRole?_count=100",
        "/v1/fhir/Organization?_count=100&_getpagesoffset=100",
        "/v1/fhir/PractitionerRole",
        "/v1/fhir/../PractitionerRole?_count=100",
    ):
        with pytest.raises(ValueError, match="untrusted_subject_token_pagination_link"):
            subject_token_fhir.resolved_next_url(REGENCE.api_base, current, bad_link)


@pytest.mark.asyncio
async def test_per_insurer_token_cache_and_401_refresh(monkeypatch):
    minted_urls: list[tuple[str, bytes]] = []
    tokens = [_fake_jwt(900.0, tag="sig1"), _fake_jwt(900.0, tag="sig2"), _fake_jwt(900.0, tag="sig3")]

    class _FakeResp:
        def __init__(self, tok: str):
            self.status = 201
            self.headers = {"Subject-Token": tok}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class _FakeClient:
        closed = False

        def post(self, url, *, data, headers, timeout, allow_redirects):
            _ = (headers, timeout, allow_redirects)
            minted_urls.append((url, data))
            return _FakeResp(tokens.pop(0))

    get_calls: list[tuple[str, str]] = []

    async def fake_send(_session, url, *, timeout, allow_redirects, extra_headers, allow_gzip):
        _ = (timeout, allow_redirects, allow_gzip)
        get_calls.append((url, extra_headers["Subject-Token"]))
        if len(get_calls) == 1:
            return 401, None, None, 20
        return 200, {"resourceType": "Bundle", "entry": []}, None, 30

    session_tok = directory._SOURCE_HTTP_SESSION.set(_FakeClient())
    monkeypatch.setattr(directory, "_fetch_json_with_source_session", fake_send)
    try:
        rg_src = _source_for_insurer(REGENCE)
        qz_src = _source_for_insurer(QUARTZ)
        status, _body, err, _ms = await subject_token_fhir.fetch_json(
            directory, rg_src, f"{REGENCE.api_base}/Organization?_count=1", timeout=10
        )
        assert status == 200 and err is None
        status2, _body2, err2, _ms2 = await subject_token_fhir.fetch_json(
            directory, qz_src, f"{QUARTZ.api_base}/Organization?_count=1", timeout=10
        )
        assert status2 == 200 and err2 is None
        assert len(minted_urls) == 3
        assert minted_urls[0][0] == REGENCE.token_url
        assert minted_urls[2][0] == QUARTZ.token_url
        assert get_calls[0][1] != get_calls[1][1]
        assert get_calls[1][1] != get_calls[2][1]
    finally:
        directory._SOURCE_HTTP_SESSION.reset(session_tok)


def _make_bridgespan_org_handler(base: str, tail_call_counts: list[int]):
    def handler(url: str):
        parsed = urlsplit(url)
        params_by_name = dict(parse_qsl(parsed.query, keep_blank_values=True))
        org_type = params_by_name.get("type")
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        if org_type in {"ntwk", "payer"}:
            return 200, _bundle(base, [], total=0), None, 40
        if parsed.path.endswith("/Organization/insurer-BS_I"):
            return 200, {"resourceType": "Organization", "id": "insurer-BS_I", "name": "BridgeSpan Health"}, None, 40
        if count == 1 and offset == 0:
            org1_by_field = {"resourceType": "Organization", "id": "org-1", "name": "Org 1"}
            return 200, _bundle(base, [org1_by_field], total=2), None, 40
        if offset == 0:
            orgs = [
                {"resourceType": "Organization", "id": "org-1", "name": "Org 1"},
                {"resourceType": "Organization", "id": "org-2", "name": "Org 2"},
            ]
            next_url = "/v1/fhir/Organization?_count=2&_getpagesoffset=2"
            return 200, _bundle(base, orgs, total=2, next_url=next_url), None, 50
        tail_call_counts.append(1)
        elapsed = 5200 if len(tail_call_counts) == 1 else 60
        return 200, _bundle(base, [], total=0), None, elapsed

    return handler


@pytest.mark.asyncio
async def test_org_partition_seeds_empty_networks_and_retries_false_empty(monkeypatch):
    base = BRIDGESPAN.api_base
    tail_call_counts: list[int] = []
    harness = _FakePartitionHarness(BRIDGESPAN, _make_bridgespan_org_handler(base, tail_call_counts))
    harness.install(monkeypatch)
    fetch_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/Organization?_count=2",
        resume_state=None,
        page_count=2,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_bs_run",
        row_batch_handler=harness.persist,
    )
    assert fetch_outcome is not None and fetch_outcome.complete is True
    assert fetch_outcome.rows_fetched == 2 and len(tail_call_counts) >= 3
    norm_insurer = subject_token_fhir.normalize_id("insurer-BS_I")
    stored_ids = {rid for _rt, rid in harness.persisted_records}
    assert {norm_insurer, "org-1", "org-2"}.issubset(stored_ids)


@pytest.mark.asyncio
async def test_role_partition_handles_empty_collection(monkeypatch):
    nj_base = PERFORMCARE_NJ.api_base
    nj_harness = _FakePartitionHarness(PERFORMCARE_NJ, lambda _u: (200, _bundle(nj_base, [], total=0), None, 40))
    nj_harness.install(monkeypatch)
    nj_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(PERFORMCARE_NJ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=nj_harness.context,
        checkpoint_start_url=f"{nj_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_nj_run",
        row_batch_handler=nj_harness.persist,
    )
    assert nj_outcome is not None and nj_outcome.complete is True and nj_outcome.rows_fetched == 0
    assert nj_harness.saved is not None and nj_harness.saved.complete is True


@pytest.mark.asyncio
async def test_role_partition_harvests_included_nodes(monkeypatch):
    rg_base = REGENCE.api_base

    def role_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        count = int(params_by_name.get("_count", "100"))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        role_by_field = {
            "resourceType": "PractitionerRole",
            "id": "pr-1",
            "active": True,
            "practitioner": {"reference": "Practitioner/p-1"},
            "location": [{"reference": "Location/l-1"}],
        }
        if count == 1 and offset == 0:
            return 200, _bundle(rg_base, [role_by_field], total=1), None, 40
        entries = [
            role_by_field,
            {"resourceType": "Practitioner", "id": "p-1", "active": True, "name": [{"family": "Smith"}]},
            {"resourceType": "Location", "id": "l-1", "status": "active", "name": "Clinic 1"},
        ]
        return 200, _bundle(rg_base, entries, total=1), None, 50

    rg_harness = _FakePartitionHarness(REGENCE, role_handler)
    rg_harness.install(monkeypatch)
    rg_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(REGENCE),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=rg_harness.context,
        checkpoint_start_url=f"{rg_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_run",
        row_batch_handler=rg_harness.persist,
    )
    assert rg_outcome is not None and rg_outcome.complete is True
    assert set(rg_harness.persisted_records) == {
        ("PractitionerRole", "pr-1"),
        ("Practitioner", "p-1"),
        ("Location", "l-1"),
    }


@pytest.mark.asyncio
async def test_partition_runner_honors_dict_cancellation(monkeypatch):
    base = QUARTZ.api_base

    class _CancelledError(RuntimeError):
        pass

    harness = _FakePartitionHarness(
        QUARTZ, lambda _u: (200, _bundle(base, [], total=1), None, 10), cancel_error=_CancelledError("stop")
    )
    harness.install(monkeypatch)
    cancel_ctx_by_field = {"cancelled": True}
    with pytest.raises(_CancelledError, match="stop"):
        await subject_token_partition.maybe_fetch_resource_rows(
            directory,
            source_record=_source_for_insurer(QUARTZ),
            resource_type="OrganizationAffiliation",
            model=directory.ProviderDirectoryOrganizationAffiliation,
            checkpoint_context=harness.context,
            checkpoint_start_url=f"{base}/OrganizationAffiliation?_count=100",
            resume_state=None,
            page_count=100,
            timeout=30,
            deadline_at=None,
            run_id="synthetic_qz_run",
            row_batch_handler=harness.persist,
            cancel_ctx=cancel_ctx_by_field,
            cancel_task="task-1",
        )
    assert harness.cancel_checks == [(cancel_ctx_by_field, "task-1")]


@pytest.mark.asyncio
async def test_close_references_repairs_and_records_not_found(monkeypatch):
    source_by_field = {**_source_for_insurer(BRIDGESPAN), "_endpoint_dataset_id": "pdds_synthetic_bs"}
    norm_insurer = subject_token_fhir.normalize_id("insurer-BS_I")
    missing_rounds = [
        [("Organization", norm_insurer), ("Location", "loc-gone")],
        [],
    ]
    repaired_rows: list[tuple[type, dict]] = []

    async def fake_missing(_dir, _dataset_id, _fields):
        return missing_rounds.pop(0) if missing_rounds else []

    async def fake_stored_rows(_dir, _dataset_id, resource_type):
        for idx in range(1 if resource_type != "Location" else 0):
            yield {"resource_id": f"{resource_type}-{idx}"}

    async def fake_fetch(_src, url, *, timeout):
        _ = timeout
        if url.endswith("/Organization/insurer-BS_I"):
            return 200, {"resourceType": "Organization", "id": "insurer-BS_I", "name": "BridgeSpan Health"}, None, 25
        if url.endswith("/Location/loc-gone"):
            return 404, None, None, 20
        return 500, None, None, 20

    async def fake_persist(model, batch_rows):
        for batch_row in batch_rows:
            repaired_rows.append((model, batch_row))

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)
    monkeypatch.setattr(uhc_scan, "missing_references", fake_missing)
    monkeypatch.setattr(uhc_scan, "_stored_rows", fake_stored_rows)
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, diag: bool(diag.get("complete")))

    diagnostics_by_type = {rt: {"complete": True} for rt in BRIDGESPAN.crawled_resources}
    count_by_type: dict[str, int] = {}
    await uhc_scan.close_references(
        directory,
        source_by_field,
        fake_persist,
        diagnostics_by_type,
        count_by_type,
        timeout=30,
        run_id="synthetic_bs_run",
    )
    assert len(repaired_rows) == 1
    assert repaired_rows[0][1]["resource_id"] == norm_insurer
    assert count_by_type == {"Practitioner": 1, "Location": 0, "Organization": 1}
    acquisition_by_field = diagnostics_by_type["PractitionerRole"]["subject_token_acquisition"]
    assert acquisition_by_field["insurer"] == "bridgespan"
    assert acquisition_by_field["confirmed_not_found"] == 1
    assert acquisition_by_field["unresolved_references"] == 0
    assert "error" not in diagnostics_by_type["PractitionerRole"]


class _StubCompactScanRunner:
    options = SimpleNamespace(
        deferred_materialization=True,
        stale_cleanup=False,
        linked_resource_limit=0,
        scan_role_reverse_lookup_planned=False,
    )
    group_key = "group-1"

    def __init__(self, progress_written: list[int] | None = None) -> None:
        self.progress_written = progress_written if progress_written is not None else []

    async def persist_batch(self, _model, _batch_rows):
        return 0

    async def partial_progress(self, _group, _rt, written):
        self.progress_written.append(written)


def test_detect_compact_v2_fast_path(monkeypatch):
    stub_runner = _StubCompactScanRunner()
    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        directory,
        "_endpoint_dataset_write_scope",
        lambda _src: SimpleNamespace(
            dataset_id="pdds_1",
            resource_hash_contract="v2",
            semantic_projection_as_of="2026-12-05",
        ),
    )
    req = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(REGENCE),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=SimpleNamespace(
            dataset_id="pdds_1",
            endpoint_id=REGENCE.endpoint_id,
            acquisition_root_run_id="run-1",
            source_ids=(REGENCE.source_id,),
        ),
        checkpoint_start_url=f"{REGENCE.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=60,
        deadline_at=None,
        run_id="run-1",
        row_batch_handler=functools.partial(stub_runner.persist_batch),
    )
    fast_path = subject_token_plan.detect_compact_v2_fast_path(directory, req)
    assert fast_path is not None and fast_path.dataset_id == "pdds_1"


def test_validate_partition_plan_checks_empty_and_duplicate_ids():
    valid_empty = subject_token_fhir.validate_partition_plan(
        {"version": 1, "resource_type": "PractitionerRole", "page_count": 100, "is_empty": True, "partitions": []},
        "PractitionerRole",
        100,
    )
    assert valid_empty["is_empty"] is True
    with pytest.raises(ValueError, match="subject_token_partition_plan_invalid"):
        subject_token_fhir.validate_partition_plan(
            {"version": 1, "resource_type": "PractitionerRole", "page_count": 100, "partitions": []},
            "PractitionerRole",
            100,
        )
    with pytest.raises(ValueError, match="subject_token_partition_plan_invalid"):
        subject_token_fhir.validate_partition_plan(
            {
                "version": 1,
                "resource_type": "PractitionerRole",
                "page_count": 100,
                "partitions": [
                    {"id": "dup", "s": "a", "st": 0, "en": 100, "o": 0, "p": 0, "r": 0},
                    {"id": "dup", "s": "a", "st": 100, "en": None, "o": 100, "p": 0, "r": 0},
                ],
            },
            "PractitionerRole",
            100,
        )


def test_lookup_normalization_edge_cases_and_deep_partitions():
    assert subject_token_insurers.insurer_for_api_base(None) is None
    assert subject_token_insurers.insurer_for_source_id(None) is None
    assert subject_token_insurers.insurer_for_entry_id(None) is None
    assert subject_token_fhir.normalize_reference(None) is None
    assert subject_token_fhir.normalize_reference("   ") == "   "
    assert subject_token_fhir.normalize_reference("urn:uuid:1234") == "urn:uuid:1234"
    assert subject_token_fhir._coordinate_float(True) is None
    assert subject_token_fhir._coordinate_float("bad") is None
    normal_pos_by_field = {"latitude": 45.5, "longitude": -122.6}
    assert subject_token_fhir._normalize_location_position(normal_pos_by_field) is normal_pos_by_field
    resource_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role_1;a",
        "address": [
            {"text": " Address(city=Portland)"},
            {"text": "100 Main St Address(city=Portland)"},
            {"text": "Plain Address"},
        ],
        "extension": [
            "ignored",
            {
                "url": "https://example.test/ext",
                "valueReference": {"reference": "https://providers.regence.com/v1/fhir/Organization/insurer-RG_I"},
                "extension": [
                    {
                        "url": "nested",
                        "valueReference": {"reference": "Organization/network-UHPNPRIM;PUBBLUWAHPN"},
                    }
                ],
            },
        ],
    }
    normalized, norm_url = subject_token_fhir.normalize_resource_and_url(
        REGENCE.source_id, resource_by_field, f"{REGENCE.api_base}/PractitionerRole/role_1;a"
    )
    assert normalized["id"] != "role_1;a" and norm_url is not None and norm_url.endswith(normalized["id"])
    assert "text" not in normalized["address"][0]
    assert normalized["address"][1]["text"] == "100 Main St"
    assert (
        normalized["extension"][1]["valueReference"]["reference"]
        == f"Organization/{subject_token_fhir.normalize_id('insurer-RG_I')}"
    )
    plan_by_field = {
        "resourceType": "InsurancePlan",
        "id": "plan-1",
        "coverageArea": [{"reference": "Location/loc_clinic"}],
    }
    norm_plan, _ = subject_token_fhir.normalize_resource_and_url(REGENCE.source_id, plan_by_field, None)
    assert norm_plan["coverageArea"][0]["reference"] == f"Location/{subject_token_fhir.normalize_id('loc_clinic')}"
    passthrough_res, passthrough_url = subject_token_fhir.normalize_resource_and_url(
        "pdfhir_other", resource_by_field, "https://example.test/x"
    )
    assert passthrough_res is resource_by_field and passthrough_url == "https://example.test/x"
    deep_parts = subject_token_fhir.build_offset_partitions(
        prefix="pr", ceiling=1_520_000, window_size=500_000, deep_threshold=1_500_000, deep_window_size=10_000
    )
    assert deep_parts[-1]["st"] == 1_510_000 and deep_parts[-1]["en"] is None


def test_url_builders_and_jwt_validation_edge_cases():
    with pytest.raises(ValueError, match="untrusted_subject_token_api_base"):
        subject_token_fhir.resolved_next_url(
            "https://other.example/fhir", "https://other.example/fhir/Org", "/v1/fhir/Org?a=1"
        )
    with pytest.raises(ValueError, match="untrusted_subject_token_pagination_link"):
        subject_token_fhir.resolved_next_url(
            REGENCE.api_base,
            f"{REGENCE.api_base}/Organization?_count=1",
            "https://providers.regence.com:8443/v1/fhir/Organization?_count=1",
        )
    with pytest.raises(ValueError, match="untrusted_subject_token_pagination_link"):
        subject_token_fhir.resolved_next_url(
            REGENCE.api_base,
            f"{REGENCE.api_base}/Organization?_count=1",
            "https://user@providers.regence.com/v1/fhir/Organization?_count=1",
        )
    with pytest.raises(ValueError, match="untrusted_subject_token_resource_type"):
        subject_token_fhir.build_partition_url(REGENCE, "InsurancePlan")
    assert (
        subject_token_fhir.next_link(directory, _source_for_insurer(REGENCE), f"{REGENCE.api_base}/Organization", {})
        is None
    )
    assert subject_token_fhir._parse_jwt_exp_epoch("not-a-jwt") is None
    assert subject_token_fhir._parse_jwt_exp_epoch("a.!!!.c") is None


@pytest.mark.asyncio
async def test_fetch_json_fallback_errors_and_unavailable_token(monkeypatch):
    unknown_status, _body, unknown_err, _ms = await subject_token_fhir.fetch_json(
        directory, {"api_base": "https://other.example/fhir"}, "https://other.example/fhir/Organization", timeout=5
    )
    assert unknown_status is None and unknown_err == "subject_token_insurer_unknown"

    class _FailClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def post(self, *_args, **_kwargs):
            raise RuntimeError("network_down")

    monkeypatch.setattr(directory, "_source_http_client_session", lambda **_kw: _FailClient())
    st, _b, err, _m = await subject_token_fhir.fetch_json(
        directory, _source_for_insurer(QUARTZ), f"{QUARTZ.api_base}/Organization?_count=1", timeout=5
    )
    assert st is None and err == "subject_token_unavailable"

    async def fake_acquire(_dir, _insurer, *, timeout=20.0, rejected_token=None, **_kw):
        _ = timeout
        return None if rejected_token else "tok-initial"

    async def fake_options_get(url, *, timeout, extra_headers, allow_gzip):
        _ = (url, timeout, extra_headers, allow_gzip)
        return 401, None, None, 15

    monkeypatch.setattr(subject_token_fhir, "acquire_public_token", fake_acquire)
    monkeypatch.setattr(directory, "_fetch_json_with_options", fake_options_get)
    st401, _b2, err401, ms401 = await subject_token_fhir.fetch_json(
        directory, _source_for_insurer(QUARTZ), f"{QUARTZ.api_base}/Organization?_count=1", timeout=5
    )
    assert st401 == 401 and err401 is None and ms401 == 15


@pytest.mark.asyncio
async def test_org_seeding_paginates_networks_and_detects_loops(monkeypatch):
    base = REGENCE.api_base

    def paged_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        org_type = params_by_name.get("type")
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        if org_type == "ntwk" and offset == 0:
            net1_by_field = {
                "resourceType": "Organization",
                "id": "network-A",
                "name": "Net A",
                "partOf": {"reference": "Organization/insurer-RG_I"},
            }
            return (
                200,
                _bundle(
                    base,
                    [net1_by_field],
                    total=2,
                    next_url="/v1/fhir/Organization?type=ntwk&_count=1&_getpagesoffset=1",
                ),
                None,
                30,
            )
        if org_type == "ntwk":
            net2_by_field = {"resourceType": "Organization", "id": "network-B", "name": "Net B"}
            return 200, _bundle(base, [net2_by_field], total=2), None, 30
        if org_type == "payer":
            payer_by_field = {"resourceType": "Organization", "id": "insurer-RG_I", "name": "Regence"}
            return 200, _bundle(base, [payer_by_field], total=1), None, 30
        return 200, _bundle(base, [], total=0), None, 20

    harness = _FakePartitionHarness(REGENCE, paged_handler)
    harness.install(monkeypatch)
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(REGENCE),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/Organization?_count=1",
        resume_state=None,
        page_count=1,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_seed",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and outcome.complete is True
    assert {rid for _rt, rid in harness.persisted_records} == {
        "network-A",
        "network-B",
        subject_token_fhir.normalize_id("insurer-RG_I"),
    }


def _make_quartz_fallback_handler(base: str, throttle_hits: list[int], total_records: int = 5):
    def handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "2"))
        page_indices = list(range(offset, min(total_records, offset + count)))
        if count == 1:
            entries = [
                {"resourceType": "OrganizationAffiliation", "id": f"oa-{idx}", "active": True} for idx in page_indices
            ]
            return 200, _bundle(base, entries), None, 20
        if not throttle_hits:
            throttle_hits.append(1)
            return 429, {directory.SOURCE_RETRY_AFTER_FIELD: "0"}, None, 10
        resources: list[dict] = []
        for idx in page_indices:
            resources.append(
                {
                    "resourceType": "OrganizationAffiliation",
                    "id": f"oa-{idx}",
                    "active": True,
                    "location": [{"reference": f"Location/loc-{idx}"}],
                }
            )
            resources.append({"resourceType": "Location", "id": f"loc-{idx}", "status": "active", "name": "Site"})
        next_offset = offset + len(page_indices)
        next_url = (
            f"/v1/fhir/OrganizationAffiliation?_count={count}&_getpagesoffset={next_offset}"
            if next_offset < total_records
            else None
        )
        return 200, _bundle(base, resources, next_url=next_url), None, 25

    return handler


@pytest.mark.asyncio
async def test_fallback_ceiling_probe_and_cooldown_resume(monkeypatch):
    base = QUARTZ.api_base
    throttle_hits: list[int] = []
    progress_events: list[dict] = []
    monkeypatch.setattr(subject_token_fhir, "WINDOW_SIZE", 4)
    harness = _FakePartitionHarness(QUARTZ, _make_quartz_fallback_handler(base, throttle_hits, total_records=5))
    harness.install(monkeypatch)
    common_kwargs_by_name = {
        "source_record": _source_for_insurer(QUARTZ),
        "resource_type": "OrganizationAffiliation",
        "model": directory.ProviderDirectoryOrganizationAffiliation,
        "checkpoint_context": harness.context,
        "checkpoint_start_url": f"{base}/OrganizationAffiliation?_count=2",
        "page_count": 2,
        "timeout": 30,
        "deadline_at": None,
        "run_id": "synthetic_qz_oa",
        "row_batch_handler": harness.persist,
    }
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        resume_state=None,
        retain_rows=True,
        timing_progress_callback=progress_events.append,
        **common_kwargs_by_name,
    )
    assert outcome is not None and outcome.complete is True and len(throttle_hits) == 1
    assert {entry_row["resource_id"] for entry_row in outcome.rows} == {f"oa-{idx}" for idx in range(5)}
    assert progress_events
    resumed = await subject_token_partition.maybe_fetch_resource_rows(
        directory, resume_state=harness.saved, **common_kwargs_by_name
    )
    assert resumed is not None and resumed.complete is True


@pytest.mark.asyncio
async def test_partition_deadline_deferral_and_cold_403_failure(monkeypatch):
    base = QUARTZ.api_base
    cold_harness = _FakePartitionHarness(QUARTZ, lambda _u: (403, None, None, 20))
    cold_harness.install(monkeypatch)
    cold_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(QUARTZ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=cold_harness.context,
        checkpoint_start_url=f"{base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_qz_403",
        row_batch_handler=cold_harness.persist,
    )
    assert cold_outcome is not None and not cold_outcome.complete and cold_outcome.error == "http_403"

    defer_harness = _FakePartitionHarness(
        QUARTZ, lambda _u: (429, {directory.SOURCE_RETRY_AFTER_FIELD: "120"}, None, 10)
    )
    defer_harness.install(monkeypatch)
    defer_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(QUARTZ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=defer_harness.context,
        checkpoint_start_url=f"{base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=time.monotonic() + 5.0,
        run_id="synthetic_qz_defer",
        row_batch_handler=defer_harness.persist,
    )
    assert defer_outcome is not None and defer_outcome.deadline_reached is True and defer_outcome.retry_not_before


@pytest.mark.asyncio
async def test_compact_v2_chunk_preparation_and_close_reference_errors(monkeypatch):
    from process import provider_directory_compact_v2 as compact_v2
    from process import provider_directory_proof_store as proof_store

    monkeypatch.setattr(directory, "_rows_for_compatibility_source", lambda batch_rows, _sid: batch_rows)
    monkeypatch.setattr(directory, "_resource_rows_with_location_contacts", lambda _m, batch_rows: batch_rows)
    monkeypatch.setattr(directory, "_endpoint_dataset_resource_rows", lambda _m, batch_rows, **_kw: batch_rows)
    monkeypatch.setattr(directory, "merged_role_rows", lambda retained, _c, _h: retained)
    monkeypatch.setattr(directory, "_assert_practitioner_semantic_projection_as_of", lambda *_a: None)
    monkeypatch.setattr(
        proof_store, "build_dataset_proof_shard", lambda slice_rows, **_kw: ({"n": len(slice_rows)}, b"p")
    )
    monkeypatch.setattr(compact_v2, "prepare_v2_batch_rows", lambda _ds, slice_rows: {"rows": len(slice_rows)})

    fast_path = subject_token_plan.CompactV2FastPath(
        source_id=REGENCE.source_id,
        dataset_id="pdds_1",
        endpoint_id=REGENCE.endpoint_id,
        acquisition_root_run_id="run-1",
        source_ids=(REGENCE.source_id,),
        resource_hash_contract="v2",
        semantic_projection_as_of=None,
        partial_progress=lambda *_a: None,
        group_key="grp",
    )
    chunks = subject_token_plan.prepare_compact_v2_chunks(
        directory, fast_path, {directory.ProviderDirectoryOrganization: [{"resource_id": "org-1"}]}
    )
    assert len(chunks) == 1 and chunks[0].prepared_v2 == {"rows": 1}

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: False)
    monkeypatch.setattr(uhc_scan, "_is_scan_complete", lambda _d, diag: bool(diag.get("complete")))
    diagnostics_by_type = {rt: {"complete": True} for rt in BRIDGESPAN.crawled_resources}
    await subject_token_fhir.close_references(
        directory, _source_for_insurer(BRIDGESPAN), lambda *_a: None, diagnostics_by_type, {}, timeout=5, run_id="r1"
    )
    assert diagnostics_by_type["Organization"]["error"] == subject_token_fhir.REFERENCE_REPAIR_ERROR


def _install_compact_stubs(monkeypatch, persisted_chunks: list[int]) -> None:
    from process import provider_directory_bulk_prepare as bulk_prepare

    async def fake_persist_prepared(_dir, batch_rows, **_kw):
        persisted_chunks.append(len(batch_rows))

    monkeypatch.setattr(directory, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(
        directory,
        "_endpoint_dataset_write_scope",
        lambda _s: SimpleNamespace(
            dataset_id="synthetic_regence_dataset", resource_hash_contract="v2", semantic_projection_as_of=None
        ),
    )
    monkeypatch.setattr(bulk_prepare, "persist_prepared_rows", fake_persist_prepared)
    monkeypatch.setattr(
        subject_token_plan,
        "prepare_compact_v2_chunks",
        lambda _d, _fp, deduped_by_model: [
            subject_token_plan.PreparedCompactChunk(
                model=model_cls, rows=model_rows, prepared_v2={"n": len(model_rows)}, built_proof=({}, b"")
            )
            for model_cls, model_rows in deduped_by_model.items()
        ],
    )


@pytest.mark.asyncio
async def test_fast_path_flush_and_transient_retry(monkeypatch):
    base = REGENCE.api_base
    persisted_chunks: list[int] = []
    progress_counts: list[int] = []
    stub_runner = _StubCompactScanRunner(progress_counts)
    _install_compact_stubs(monkeypatch, persisted_chunks)
    page_calls: list[int] = []
    role_by_field = {"resourceType": "PractitionerRole", "id": "pr-1", "active": True}

    def handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if int(params_by_name.get("_count", "100")) == 1:
            return 200, _bundle(base, [role_by_field], total=1), None, 20
        page_calls.append(1)
        if len(page_calls) == 1:
            return 503, None, None, 10
        return 200, _bundle(base, [role_by_field], total=1), None, 20

    harness = _FakePartitionHarness(REGENCE, handler)
    harness.install(monkeypatch)
    harness.context = directory.PaginationCheckpointContext(
        canonical_api_base=base,
        source_scope_hash="synthetic_rg_fast",
        source_ids=(REGENCE.source_id,),
        owner_run_id="synthetic_rg_fast_run",
        acquisition_root_run_id="synthetic_rg_fast_run",
        dataset_id="synthetic_regence_dataset",
        endpoint_id=REGENCE.endpoint_id,
    )
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(REGENCE),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_fast_run",
        row_batch_handler=functools.partial(stub_runner.persist_batch),
    )
    assert outcome is not None and outcome.complete is True
    assert persisted_chunks == [1] and progress_counts == [1]


@pytest.mark.asyncio
async def test_reversible_id_recovery_token_invalidation_and_repair_checks(monkeypatch):
    subject_token_fhir._RAW_ID_BY_NORMALIZED.clear()
    norm_short = subject_token_fhir.normalize_id("loc_clinic;1")
    assert subject_token_fhir.resolve_raw_id_for_fetch(norm_short) == "loc_clinic;1"

    long_raw = "network_" + ("X;Y" * 20)
    norm_long = subject_token_fhir.normalize_id(long_raw)
    assert subject_token_fhir.resolve_raw_id_for_fetch(norm_long) == long_raw
    subject_token_fhir._RAW_ID_BY_NORMALIZED.clear()
    assert subject_token_fhir.resolve_raw_id_for_fetch(norm_long) is None

    fetched_urls: list[str] = []

    async def fake_fetch(_src, url, **_kw):
        fetched_urls.append(url)
        return 200, {"resourceType": "Organization", "id": "org-wrong", "name": "Wrong"}, None, 10

    monkeypatch.setattr(directory, "_fetch_source_json", fake_fetch)
    unrecoverable_status, _ = await subject_token_fhir._fetch_single_repair_node(
        directory, REGENCE, _source_for_insurer(REGENCE), "Organization", norm_long, timeout=5, run_id="r1"
    )
    assert unrecoverable_status == "failed" and not fetched_urls

    mismatch_status, _ = await subject_token_fhir._fetch_single_repair_node(
        directory, REGENCE, _source_for_insurer(REGENCE), "Organization", "org-expected", timeout=5, run_id="r1"
    )
    assert mismatch_status == "failed" and len(fetched_urls) == 1

    mint_results = iter([("tok-a", time.monotonic() + 300.0), (None, 0.0), ("tok-b", time.monotonic() + 300.0)])

    async def fake_mint(_dir, _insurer, _timeout, **_kw):
        return next(mint_results)

    monkeypatch.setattr(subject_token_fhir, "_request_public_token", fake_mint)
    assert await subject_token_fhir.acquire_public_token(directory, QUARTZ) == "tok-a"
    assert await subject_token_fhir.acquire_public_token(directory, QUARTZ, rejected_token="tok-a") is None
    assert await subject_token_fhir.acquire_public_token(directory, QUARTZ) == "tok-b"


@pytest.mark.asyncio
async def test_org_seeding_detects_repeated_continuation_loop(monkeypatch):
    base = REGENCE.api_base
    net_calls: list[int] = []

    def loop_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if params_by_name.get("type") == "ntwk":
            net_calls.append(1)
            net_by_field = {"resourceType": "Organization", "id": f"network-{len(net_calls)}", "name": "Loop"}
            return (
                200,
                _bundle(base, [net_by_field], total=10, next_url="/v1/fhir/Organization?type=ntwk&_count=1"),
                None,
                20,
            )
        return 200, _bundle(base, [], total=0), None, 20

    harness = _FakePartitionHarness(REGENCE, loop_handler)
    harness.install(monkeypatch)
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(REGENCE),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/Organization?_count=1",
        resume_state=None,
        page_count=1,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_loop",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and not outcome.complete
    assert outcome.error == "subject_token_org_discovery_loop" and len(net_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("tail_total", [0, 1])
async def test_contradictory_fast_empty_after_positive_total_fails_incomplete(monkeypatch, tail_total):
    base = BRIDGESPAN.api_base

    def contradictory_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        if count == 1 and offset == 0:
            role_by_field = {"resourceType": "PractitionerRole", "id": "pr-0", "active": True}
            return 200, _bundle(base, [role_by_field], total=3), None, 20
        if offset == 0:
            rows = [{"resourceType": "PractitionerRole", "id": f"pr-{idx}", "active": True} for idx in range(2)]
            return 200, _bundle(base, rows, total=3), None, 20
        return 200, _bundle(base, [], total=tail_total), None, 20

    harness = _FakePartitionHarness(BRIDGESPAN, contradictory_handler)
    harness.install(monkeypatch)
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_bs_contradict",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and not outcome.complete and outcome.error == "subject_token_false_empty_exhausted"


@pytest.mark.asyncio
async def test_probe_handles_absent_total_and_rejects_zero_total_with_next_link(monkeypatch):
    no_total_harness = _FakePartitionHarness(
        PERFORMCARE_NJ, lambda _u: (200, _bundle(PERFORMCARE_NJ.api_base, []), None, 20)
    )
    no_total_harness.install(monkeypatch)
    no_total_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(PERFORMCARE_NJ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=no_total_harness.context,
        checkpoint_start_url=f"{PERFORMCARE_NJ.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_nj_absent_total",
        row_batch_handler=no_total_harness.persist,
    )
    assert no_total_outcome is not None and no_total_outcome.complete is True

    bad_next = "/v1/fhir/PractitionerRole?_count=1&_getpagesoffset=1"
    bad_probe_harness = _FakePartitionHarness(
        PERFORMCARE_NJ, lambda _u: (200, _bundle(PERFORMCARE_NJ.api_base, [], total=0, next_url=bad_next), None, 20)
    )
    bad_probe_harness.install(monkeypatch)
    bad_probe_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(PERFORMCARE_NJ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=bad_probe_harness.context,
        checkpoint_start_url=f"{PERFORMCARE_NJ.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_nj_bad_probe",
        row_batch_handler=bad_probe_harness.persist,
    )
    assert bad_probe_outcome is not None and not bad_probe_outcome.complete
    assert bad_probe_outcome.error == "subject_token_total_probe_incomplete"


@pytest.mark.asyncio
async def test_complete_resume_clears_stale_next_url(monkeypatch):
    base = QUARTZ.api_base
    harness = _FakePartitionHarness(QUARTZ, lambda _u: (200, _bundle(base, [], total=0), None, 20))
    harness.install(monkeypatch)
    completed_plan_by_field = {
        "version": 1,
        "resource_type": "OrganizationAffiliation",
        "page_count": 100,
        "partitions": [{"id": "oa:0", "st": 0, "en": None, "o": 1, "p": 1, "r": 1, "s": "c"}],
    }
    stale_resume = SimpleNamespace(
        next_url=f"{base}/OrganizationAffiliation?_count=100",
        pages_processed=1,
        rows_processed=1,
        completeness={subject_token_fhir.PARTITION_PLAN_KEY: completed_plan_by_field},
    )
    resumed = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(QUARTZ),
        resource_type="OrganizationAffiliation",
        model=directory.ProviderDirectoryOrganizationAffiliation,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/OrganizationAffiliation?_count=100",
        resume_state=stale_resume,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_qz_resume_clear",
        row_batch_handler=harness.persist,
    )
    assert resumed is not None and resumed.complete is True
    assert harness.saved is not None and harness.saved.next_url is None


@pytest.mark.asyncio
async def test_prepared_chunk_dedup_excludes_concurrent_committed_rows(monkeypatch):
    from process import provider_directory_compact_v2 as compact_v2
    from process import provider_directory_proof_store as proof_store

    harness = _FakePartitionHarness(REGENCE, lambda _url: (200, _bundle(REGENCE.api_base, [], total=0), None, 20))
    harness.install(monkeypatch)
    monkeypatch.setattr(proof_store, "build_dataset_proof_shard", lambda rows, **_kw: ({"n": len(rows)}, b"p"))
    monkeypatch.setattr(compact_v2, "prepare_v2_batch_rows", lambda _ds, rows: {"rows": len(rows)})
    partition_request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(REGENCE),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{REGENCE.api_base}/Organization?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_dedup",
        row_batch_handler=None,
    )
    runner = subject_token_partition.SubjectTokenPartitionRunner(directory, REGENCE, partition_request)
    runner.fast_path = subject_token_plan.CompactV2FastPath(
        source_id=REGENCE.source_id,
        dataset_id="ds1",
        endpoint_id=REGENCE.endpoint_id,
        acquisition_root_run_id="run-1",
        source_ids=(REGENCE.source_id,),
        resource_hash_contract="v2",
        semantic_projection_as_of=None,
        partial_progress=lambda *_a: None,
        group_key="grp",
    )
    runner.runtime.committed_ids.add(subject_token_partition._committed_digest("Organization", "org-1"))
    prepared_chunk = subject_token_plan.PreparedCompactChunk(
        model=directory.ProviderDirectoryOrganization,
        rows=[
            {"resource_id": "org-1", "acquired_resource_sha256": "sha-1"},
            {"resource_id": "org-2", "acquired_resource_sha256": "sha-2"},
        ],
        prepared_v2={},
        built_proof=({}, b""),
    )
    deduped_chunks, digests = runner._dedup_prepared_chunks([prepared_chunk])
    assert len(deduped_chunks) == 1
    assert deduped_chunks[0].rows == [{"resource_id": "org-2", "acquired_resource_sha256": "sha-2"}]
    assert deduped_chunks[0].prepared_v2 == {"rows": 1} and len(digests) == 1


@pytest.mark.asyncio
async def test_short_lower_total_tail_continues_and_persists_observed_total(monkeypatch):
    base = BRIDGESPAN.api_base
    seen_offsets: list[int] = []

    def handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        if count == 1 and offset == 0:
            return (
                200,
                _bundle(base, [{"resourceType": "PractitionerRole", "id": "pr-0", "active": True}], total=300),
                None,
                20,
            )
        seen_offsets.append(offset)
        if offset == 0:
            rows = [{"resourceType": "PractitionerRole", "id": f"pr-{idx}", "active": True} for idx in range(100)]
            return (
                200,
                _bundle(base, rows, total=300, next_url="/v1/fhir/PractitionerRole?_count=100&_getpagesoffset=100"),
                None,
                20,
            )
        if offset == 100:
            rows = [{"resourceType": "PractitionerRole", "id": f"pr-{idx}", "active": True} for idx in range(100, 125)]
            return 200, _bundle(base, rows, total=120), None, 20
        return 200, _bundle(base, [], total=0), None, 20

    harness = _FakePartitionHarness(BRIDGESPAN, handler)
    harness.install(monkeypatch)
    outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_bs_short_lower",
        row_batch_handler=harness.persist,
    )
    assert outcome is not None and not outcome.complete and 125 in seen_offsets
    assert harness.saved is not None
    saved_plan = harness.saved.completeness[subject_token_fhir.PARTITION_PLAN_KEY]
    assert saved_plan["observed_total"] == 300


@pytest.mark.asyncio
async def test_proxy_token_connect_error_and_ceiling_cap(monkeypatch):
    class ClientProxyConnectionError(Exception):
        pass

    class _ProxyFailSession:
        closed = False

        def post(self, *_args, **_kwargs):
            raise ClientProxyConnectionError("proxy down")

    status_code, _body, fetch_error, _elapsed = await subject_token_fhir.fetch_json(
        directory,
        _source_for_insurer(QUARTZ),
        f"{QUARTZ.api_base}/Organization?_count=1",
        timeout=5,
        session=_ProxyFailSession(),
        proxy_options={"proxy": "http://127.0.0.1:8888"},
    )
    assert status_code is None and fetch_error == "ClientProxyConnectionError"

    huge_harness = _FakePartitionHarness(
        QUARTZ,
        lambda _url: (
            200,
            _bundle(
                QUARTZ.api_base,
                [{"resourceType": "PractitionerRole", "id": "p1", "active": True}],
                total=2_000_000_000,
            ),
            None,
            20,
        ),
    )
    huge_harness.install(monkeypatch)
    huge_request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(QUARTZ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=huge_harness.context,
        checkpoint_start_url=f"{QUARTZ.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_qz_cap",
        row_batch_handler=None,
    )
    huge_runner = subject_token_partition.SubjectTokenPartitionRunner(directory, QUARTZ, huge_request)
    capped_ceiling, cap_error = await subject_token_plan._resolve_ceiling(
        huge_runner, resource_type="PractitionerRole", max_ceiling=50_000, cursor_prefix="pr"
    )
    assert cap_error is None and capped_ceiling == 50_000 and huge_runner.observed_total == 2_000_000_000


@pytest.mark.asyncio
async def test_invalid_searchset_and_positive_total_empty_org_page(monkeypatch):
    bad_harness = _FakePartitionHarness(PERFORMCARE_NJ, lambda _url: (200, {}, None, 20))
    bad_harness.install(monkeypatch)
    bad_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(PERFORMCARE_NJ),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=bad_harness.context,
        checkpoint_start_url=f"{PERFORMCARE_NJ.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_nj_non_bundle",
        row_batch_handler=bad_harness.persist,
    )
    assert bad_outcome is not None and not bad_outcome.complete
    assert bad_outcome.error == "subject_token_invalid_searchset"

    empty_harness = _FakePartitionHarness(REGENCE, lambda _url: (200, _bundle(REGENCE.api_base, [], total=5), None, 20))
    empty_harness.install(monkeypatch)
    empty_outcome = await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(REGENCE),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=empty_harness.context,
        checkpoint_start_url=f"{REGENCE.api_base}/Organization?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_pos_empty",
        row_batch_handler=empty_harness.persist,
    )
    assert empty_outcome is not None and empty_outcome.error == "subject_token_org_discovery_incomplete"


def test_normalize_reference_preserves_history_versions():
    encoded_org_id = subject_token_fhir.normalize_id("org_raw_1")
    assert subject_token_fhir.normalize_reference("Practitioner/prac-1/_history/3") == "Practitioner/prac-1/_history/3"
    assert (
        subject_token_fhir.normalize_reference("Organization/org_raw_1/_history/7")
        == f"Organization/{encoded_org_id}/_history/7"
    )
    assert (
        subject_token_fhir.normalize_reference(f"{REGENCE.api_base}/Practitioner/prac-1/_history/3")
        == "Practitioner/prac-1/_history/3"
    )
    assert (
        subject_token_fhir.normalize_reference(f"{REGENCE.api_base}/Organization/org_raw_1/_history/7")
        == f"Organization/{encoded_org_id}/_history/7"
    )


@pytest.mark.asyncio
async def test_probe_total_retention_seeded_zero_ceiling_and_non_searchset_page(monkeypatch):
    def org_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if params_by_name.get("type") == "ntwk":
            return (
                200,
                _bundle(REGENCE.api_base, [{"resourceType": "Organization", "id": "net-1", "name": "N"}]),
                None,
                15,
            )
        if params_by_name.get("type") == "payer":
            return 200, _bundle(REGENCE.api_base, []), None, 15
        if params_by_name.get("_count") == "1":
            return 200, _bundle(REGENCE.api_base, [], total=0), None, 15
        return 200, {"resourceType": "OperationOutcome"}, None, 15

    harness = _FakePartitionHarness(REGENCE, org_handler)
    harness.install(monkeypatch)
    request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(REGENCE),
        resource_type="Organization",
        model=directory.ProviderDirectoryOrganization,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{REGENCE.api_base}/Organization?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_rg_seed_zero",
        row_batch_handler=harness.persist,
    )
    runner = subject_token_partition.SubjectTokenPartitionRunner(directory, REGENCE, request)
    plan_by_field, seed_rows, failure = await subject_token_plan.initialize_organization_plan(runner)
    assert failure is None and plan_by_field is not None and len(seed_rows) == 1
    assert not plan_by_field.get("is_empty") and len(plan_by_field["partitions"]) == 1
    runner.plan_by_field = plan_by_field
    cursor = subject_token_partition._PartitionCursor.from_part(plan_by_field["partitions"][0])
    verified = await runner._fetch_verified_page(cursor)
    assert verified.failure is not None and verified.failure.error == "subject_token_invalid_searchset"


@pytest.mark.asyncio
async def test_empty_positive_total_flush_guard_and_recovery_dispatch(monkeypatch):
    responses = [
        (200, _bundle(BRIDGESPAN.api_base, [], total=300), None, 15),
        (200, _bundle(BRIDGESPAN.api_base, [], total=0), None, 15),
    ]
    harness = _FakePartitionHarness(
        BRIDGESPAN,
        lambda _url: responses.pop(0) if responses else (200, _bundle(BRIDGESPAN.api_base, [], total=0), None, 15),
    )
    harness.install(monkeypatch)
    request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BRIDGESPAN.api_base}/PractitionerRole?_count=100",
        resume_state=None,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_bs_empty_total",
        row_batch_handler=harness.persist,
    )
    runner = subject_token_partition.SubjectTokenPartitionRunner(directory, BRIDGESPAN, request)
    runner.plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 100, "p": 1, "r": 100, "s": "a"}],
    }
    cursor = subject_token_partition._PartitionCursor.from_part(runner.plan_by_field["partitions"][0])
    verified = await runner._fetch_verified_page(cursor)
    assert verified.failure is not None and verified.failure.error == "subject_token_false_empty_exhausted"
    assert runner.observed_total == 300 and runner.plan_by_field["observed_total"] == 300
    assert not runner._is_trusted_empty_page(
        _bundle(BRIDGESPAN.api_base, [], total=0),
        elapsed_ms=10,
        offset=100,
        resolved_next=None,
        observed_total=100,
    )
    await runner._flush_cursor(cursor, mark_complete=True)
    assert runner.plan_by_field["partitions"][0]["s"] == "a"
    runner._record_retry_not_before("2026-12-05T14:02:00+00:00")
    runner._record_retry_not_before("2026-12-05T14:00:30+00:00")
    assert runner.retry_not_before == "2026-12-05T14:02:00+00:00"
    runner.runtime.cooldown_gate.is_recovering = True
    assert await runner._send_once(f"{BRIDGESPAN.api_base}/PractitionerRole?_count=1", cursor_key="pr:0") is None


def _quartz_runner(harness, resource_type="OrganizationAffiliation", *, resume_state=None, cancel_ctx=None):
    model = {
        "OrganizationAffiliation": directory.ProviderDirectoryOrganizationAffiliation,
        "PractitionerRole": directory.ProviderDirectoryPractitionerRole,
    }[resource_type]
    request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(QUARTZ),
        resource_type=resource_type,
        model=model,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{QUARTZ.api_base}/{resource_type}?_count=100",
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_qz_review",
        row_batch_handler=harness.persist,
        cancel_ctx=cancel_ctx,
    )
    return subject_token_partition.SubjectTokenPartitionRunner(directory, QUARTZ, request)


def _offset_handler(base: str, resource_type: str, total: int):
    """Serve `total` rows one per page by _getpagesoffset, then fast empty pages that report the same total."""

    def handler(url: str):
        offset = int(dict(parse_qsl(urlsplit(url).query)).get("_getpagesoffset", "0"))
        if offset < total:
            resource_by_field = {"resourceType": resource_type, "id": f"row-{offset}", "active": True}
            return 200, _bundle(base, [resource_by_field], total=total), None, 20
        return 200, _bundle(base, [], total=total), None, 20

    return handler


@pytest.mark.asyncio
async def test_total_above_ceiling_keeps_open_tail_incomplete_until_total():
    partitions = subject_token_fhir.build_offset_partitions(
        prefix="pr", ceiling=subject_token_plan._MAX_ROLE_CEILING, window_size=subject_token_fhir.WINDOW_SIZE
    )
    tail = partitions[-1]
    assert tail["en"] is None and tail["st"] < subject_token_plan._MAX_ROLE_CEILING
    harness = _FakePartitionHarness(QUARTZ, lambda _url: (200, _bundle(QUARTZ.api_base, []), None, 20))
    runner = _quartz_runner(harness, "PractitionerRole")
    runner.plan_by_field = {"partitions": partitions}
    runner._record_observed_total(subject_token_plan._MAX_ROLE_CEILING + 500)
    capped_tail_flush = SimpleNamespace(
        part=tail, new_offset=subject_token_plan._MAX_ROLE_CEILING, new_pages=1, new_rows=1, mark_complete=True
    )
    assert runner._apply_flush_metadata([capped_tail_flush]) == 0 and tail["s"] == "a"
    tail["s"] = "c"
    assert runner._reopen_unscanned_windows() == 1 and tail["s"] == "a"


@pytest.mark.asyncio
async def test_resume_reopens_completed_window_below_observed_total(monkeypatch):
    base = QUARTZ.api_base
    harness = _FakePartitionHarness(QUARTZ, _offset_handler(base, "OrganizationAffiliation", 3))
    harness.install(monkeypatch)
    plan_by_field = {
        "version": 1,
        "resource_type": "OrganizationAffiliation",
        "page_count": 100,
        "observed_total": 3,
        "partitions": [{"id": "oa:0", "st": 0, "en": None, "o": 1, "p": 1, "r": 1, "s": "c"}],
    }
    resume = SimpleNamespace(
        next_url=None,
        pages_processed=1,
        rows_processed=1,
        completeness={subject_token_fhir.PARTITION_PLAN_KEY: plan_by_field},
    )
    outcome = await _quartz_runner(harness, resume_state=resume).fetch_partitioned_rows()
    assert outcome.complete is True
    assert {rid for _rt, rid in harness.persisted_records} == {"row-1", "row-2"}


@pytest.mark.asyncio
async def test_rewound_empty_checkpoint_rebuilds_the_plan(monkeypatch):
    base = QUARTZ.api_base
    harness = _FakePartitionHarness(QUARTZ, _offset_handler(base, "OrganizationAffiliation", 1))
    harness.install(monkeypatch)
    rewound = SimpleNamespace(
        next_url=f"{base}/OrganizationAffiliation?_count=100",
        pages_processed=0,
        rows_processed=0,
        completeness={
            subject_token_fhir.PARTITION_PLAN_KEY: {
                "version": 1,
                "resource_type": "OrganizationAffiliation",
                "page_count": 100,
                "is_empty": True,
                "partitions": [],
            }
        },
    )
    outcome = await _quartz_runner(harness, resume_state=rewound).fetch_partitioned_rows()
    assert outcome.complete is True and outcome.rows_fetched == 1
    assert ("OrganizationAffiliation", "row-0") in harness.persisted_records


@pytest.mark.asyncio
async def test_cancellation_is_rechecked_after_the_request_permit(monkeypatch):
    harness = _FakePartitionHarness(
        QUARTZ, lambda _url: (200, _bundle(QUARTZ.api_base, []), None, 20), cancel_error=RuntimeError("cancelled")
    )
    harness.install(monkeypatch)
    runner = _quartz_runner(harness, cancel_ctx={"cancel": True})
    with pytest.raises(RuntimeError, match="cancelled"):
        await runner._send_once(f"{QUARTZ.api_base}/OrganizationAffiliation?_count=1", cursor_key="oa:0")
    assert harness.urls == [] and runner.stop_event.is_set()


@pytest.mark.asyncio
async def test_offset_probe_keeps_positive_totals_and_validates_searchsets(monkeypatch):
    base = QUARTZ.api_base
    harness = _FakePartitionHarness(QUARTZ, lambda _url: (200, _bundle(base, [], total=40_000), None, 20))
    harness.install(monkeypatch)
    runner = _quartz_runner(harness)
    populated, failure = await runner._probe_offset_populated(offset=25_000, cursor_prefix="oa")
    assert populated is False and failure is not None
    assert failure.error == "subject_token_probe_false_empty_exhausted" and runner.observed_total == 40_000
    harness.handler = lambda _url: (200, {"resourceType": "OperationOutcome"}, None, 20)
    _populated, invalid = await runner._probe_offset_populated(offset=0, cursor_prefix="oa")
    assert invalid is not None and invalid.error == "subject_token_invalid_searchset"


@pytest.mark.asyncio
async def test_typed_discovery_keeps_totals_and_seed_reads_check_identity(monkeypatch):
    base = REGENCE.api_base

    def short_handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        if params_by_name.get("type") == "ntwk" and params_by_name.get("_getpagesoffset", "0") == "0":
            network_by_field = {"resourceType": "Organization", "id": "network-A", "name": "Net A"}
            next_url = "/v1/fhir/Organization?type=ntwk&_count=1&_getpagesoffset=1"
            return 200, _bundle(base, [network_by_field], total=3, next_url=next_url), None, 30
        return 200, _bundle(base, [], total=0), None, 20

    harness = _FakePartitionHarness(REGENCE, short_handler)
    harness.install(monkeypatch)
    runner = subject_token_partition.SubjectTokenPartitionRunner(
        directory,
        REGENCE,
        subject_token_partition.SubjectTokenPartitionRequest(
            source_record=_source_for_insurer(REGENCE),
            resource_type="Organization",
            model=directory.ProviderDirectoryOrganization,
            checkpoint_context=harness.context,
            checkpoint_start_url=f"{base}/Organization?_count=1",
            resume_state=None,
            page_count=1,
            timeout=30,
            deadline_at=None,
            run_id="synthetic_rg_review",
            row_batch_handler=harness.persist,
        ),
    )
    entries, failure = await subject_token_plan._discover_typed_organizations(
        runner, f"{base}/Organization?type=ntwk&_count=1", cursor_prefix="ntwk-discovery"
    )
    assert entries is None and failure.error == "subject_token_org_discovery_incomplete"

    def wrong_parent_handler(url: str):
        if "/Organization/" in url:
            return 200, {"resourceType": "Organization", "id": "org-other", "name": "Other"}, None, 20
        return 200, _bundle(base, [], total=0), None, 20

    harness.handler = wrong_parent_handler
    seed_rows, _network_count, seed_failure = await subject_token_plan.fetch_organization_seeds(runner)
    assert seed_failure is None and seed_rows == []


def test_reference_normalization_scopes_hosts_and_plan_backbones():
    foreign = "https://other.example/fhir/Organization/net_1"
    insurance_plan_by_field = {
        "resourceType": "InsurancePlan",
        "id": "plan-1",
        "network": [{"reference": foreign}],
        "plan": [{"network": [{"reference": "Organization/network_a"}]}],
        "coverage": [{"network": [{"reference": f"{REGENCE.api_base}/Organization/network_b"}]}],
    }
    normalized = subject_token_fhir.normalize_resource(REGENCE.source_id, insurance_plan_by_field)
    assert normalized["network"] == [{"reference": foreign}]
    assert normalized["plan"][0]["network"][0]["reference"] == (
        f"Organization/{subject_token_fhir.normalize_id('network_a')}"
    )
    assert normalized["coverage"][0]["network"][0]["reference"] == (
        f"Organization/{subject_token_fhir.normalize_id('network_b')}"
    )
    assert insurance_plan_by_field["plan"][0]["network"][0]["reference"] == "Organization/network_a"


def test_subject_token_requests_always_use_verified_tls(monkeypatch):
    verified_flags: list[bool] = []
    monkeypatch.setattr(
        directory, "_ssl_context", lambda require_verified=False: verified_flags.append(require_verified) or object()
    )
    monkeypatch.setattr(
        directory.source_selection.urllib.request,
        "build_opener",
        lambda *_handlers: SimpleNamespace(open=lambda _request, timeout: "opened"),
    )
    request = directory.source_selection.urllib.request.Request(f"{QUARTZ.api_base}/Organization?_count=1")
    assert directory.source_selection.open_source_request(directory, request, timeout=5) == "opened"
    assert verified_flags == [True]


def _overcounted_handler(base: str, *, real_rows: int, total: int, empty_total: int | None = None):
    """Serve `real_rows` PractitionerRoles while every page reports `total`; pages past the end are empty."""

    def handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        rows = [
            {"resourceType": "PractitionerRole", "id": f"pr-{idx}", "active": True}
            for idx in range(offset, min(offset + count, real_rows))
        ]
        if not rows:
            return 200, _bundle(base, [], total=total if empty_total is None else empty_total), None, 20
        # The last real page still carries a `next` link, as the live servers do.
        return 200, _bundle(base, rows, total=total, next_url=f"{base}/PractitionerRole?_count={count}"), None, 20

    return handler


async def _fetch_bridgespan_roles(harness, run_id: str, resume_state=None):
    return await subject_token_partition.maybe_fetch_resource_rows(
        directory,
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BRIDGESPAN.api_base}/PractitionerRole?_count=100",
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id=run_id,
        row_batch_handler=harness.persist,
    )


@pytest.mark.asyncio
async def test_overcounted_total_accepts_server_end_after_short_page(monkeypatch):
    harness = _FakePartitionHarness(BRIDGESPAN, _overcounted_handler(BRIDGESPAN.api_base, real_rows=298, total=300))
    harness.install(monkeypatch)
    outcome = await _fetch_bridgespan_roles(harness, "synthetic_bs_overcount")
    assert outcome is not None and outcome.complete is True
    assert {rid for _rt, rid in harness.persisted_records} == {f"pr-{idx}" for idx in range(298)}
    plan_by_field = harness.saved.completeness[subject_token_fhir.PARTITION_PLAN_KEY]
    assert plan_by_field["verified_end"] == {"offset": 298, "total": 300}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("real_rows", "empty_total"),
    [(250, None), (298, 0), (298, 301)],
    ids=["shortfall-above-one-percent", "contradictory-zero-total", "contradictory-higher-total"],
)
async def test_overcounted_total_still_fails_on_large_or_contradictory_gap(monkeypatch, real_rows, empty_total):
    handler = _overcounted_handler(BRIDGESPAN.api_base, real_rows=real_rows, total=300, empty_total=empty_total)
    harness = _FakePartitionHarness(BRIDGESPAN, handler)
    harness.install(monkeypatch)
    outcome = await _fetch_bridgespan_roles(harness, "synthetic_bs_overcount_reject")
    assert outcome is not None and not outcome.complete and outcome.error == "subject_token_false_empty_exhausted"


@pytest.mark.asyncio
async def test_overcounted_end_after_full_page_still_fails(monkeypatch):
    harness = _FakePartitionHarness(BRIDGESPAN, _overcounted_handler(BRIDGESPAN.api_base, real_rows=200, total=201))
    harness.install(monkeypatch)
    runner = _bridgespan_role_runner(harness)
    runner.plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "observed_total": 201,
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 200, "p": 2, "r": 200, "s": "a"}],
    }
    runner.observed_total = 201
    cursor = subject_token_partition._PartitionCursor.from_part(runner.plan_by_field["partitions"][0])
    verified = await runner._fetch_verified_page(cursor)
    assert verified.failure is not None and verified.failure.error == "subject_token_false_empty_exhausted"
    assert "verified_end" not in runner.plan_by_field


def _bridgespan_role_runner(harness, resume_state=None):
    request = subject_token_partition.SubjectTokenPartitionRequest(
        source_record=_source_for_insurer(BRIDGESPAN),
        resource_type="PractitionerRole",
        model=directory.ProviderDirectoryPractitionerRole,
        checkpoint_context=harness.context,
        checkpoint_start_url=f"{BRIDGESPAN.api_base}/PractitionerRole?_count=100",
        resume_state=resume_state,
        page_count=100,
        timeout=30,
        deadline_at=None,
        run_id="synthetic_bs_overcount_unit",
        row_batch_handler=harness.persist,
    )
    return subject_token_partition.SubjectTokenPartitionRunner(directory, BRIDGESPAN, request)


@pytest.mark.asyncio
async def test_resumed_misaligned_tail_accepts_end_and_higher_total_reopens(monkeypatch):
    harness = _FakePartitionHarness(BRIDGESPAN, _overcounted_handler(BRIDGESPAN.api_base, real_rows=298, total=300))
    harness.install(monkeypatch)
    plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "observed_total": 300,
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 298, "p": 3, "r": 298, "s": "a"}],
    }
    resume = SimpleNamespace(
        next_url="unused",
        pages_processed=3,
        rows_processed=298,
        completeness={subject_token_fhir.PARTITION_PLAN_KEY: plan_by_field},
    )
    runner = _bridgespan_role_runner(harness, resume_state=resume)
    outcome = await runner.fetch_partitioned_rows()
    assert outcome.complete is True and runner.plan_by_field["verified_end"] == {"offset": 298, "total": 300}
    assert runner._reopen_unscanned_windows() == 0
    runner._record_observed_total(400)
    assert runner._effective_total() == 400 and runner._reopen_unscanned_windows() == 1


def test_validate_partition_plan_checks_verified_end():
    base_plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 298, "p": 3, "r": 298, "s": "c"}],
    }
    valid_plan_by_field = {**base_plan_by_field, "verified_end": {"offset": 298, "total": 300}}
    validated = subject_token_fhir.validate_partition_plan(valid_plan_by_field, "PractitionerRole", 100)
    assert validated is valid_plan_by_field
    bad_ends = ({"offset": 300, "total": 300}, {"offset": "298", "total": 300}, [298, 300])
    for bad_end in bad_ends:
        bad_plan_by_field = {**base_plan_by_field, "verified_end": bad_end}
        with pytest.raises(ValueError, match="subject_token_partition_plan_invalid"):
            subject_token_fhir.validate_partition_plan(bad_plan_by_field, "PractitionerRole", 100)


def _unservable_handler(base: str, *, real_rows: int, holes: set[int]):
    """Serve PractitionerRoles, but answer any page that contains a hole with an empty searchset of total 0."""

    def handler(url: str):
        params_by_name = dict(parse_qsl(urlsplit(url).query, keep_blank_values=True))
        offset = int(params_by_name.get("_getpagesoffset", "0"))
        count = int(params_by_name.get("_count", "100"))
        offsets = range(offset, min(offset + count, real_rows))
        if any(idx in holes for idx in offsets):
            return 200, _bundle(base, [], total=0), None, 20
        rows = [{"resourceType": "PractitionerRole", "id": f"pr-{idx}", "active": True} for idx in offsets]
        return 200, _bundle(base, rows, total=real_rows), None, 20

    return handler


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "holes",
    [{107}, {100, 108}, {102, 105}, {109, 110}, {104, 106}, {105, 106, 160}],
    ids=["mid-page", "first-and-late", "two-apart", "probe-span-edge-pair", "split-pair", "mixed"],
)
async def test_isolated_unservable_rows_are_skipped_and_recorded(monkeypatch, holes):
    harness = _FakePartitionHarness(BRIDGESPAN, _unservable_handler(BRIDGESPAN.api_base, real_rows=250, holes=holes))
    harness.install(monkeypatch)
    outcome = await _fetch_bridgespan_roles(harness, "synthetic_bs_unservable")
    assert outcome is not None and outcome.complete is True
    assert {rid for _rt, rid in harness.persisted_records} == {f"pr-{idx}" for idx in range(250) if idx not in holes}
    plan_by_field = harness.saved.completeness[subject_token_fhir.PARTITION_PLAN_KEY]
    assert plan_by_field["skipped_rows"] == sorted(holes)
    assert "verified_end" not in plan_by_field


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "holes",
    [set(range(105, 130)), set(range(5, 125, 10))],
    ids=["outage-past-probe-span", "skips-above-bound"],
)
async def test_unservable_rows_still_fail_on_outage_or_too_many_skips(monkeypatch, holes):
    harness = _FakePartitionHarness(BRIDGESPAN, _unservable_handler(BRIDGESPAN.api_base, real_rows=250, holes=holes))
    harness.install(monkeypatch)
    outcome = await _fetch_bridgespan_roles(harness, "synthetic_bs_unservable_reject")
    assert outcome is not None and not outcome.complete and outcome.error == "subject_token_false_empty_exhausted"


@pytest.mark.asyncio
async def test_resumed_tail_after_skipped_rows_does_not_accept_overcount(monkeypatch):
    harness = _FakePartitionHarness(BRIDGESPAN, _overcounted_handler(BRIDGESPAN.api_base, real_rows=298, total=300))
    harness.install(monkeypatch)
    plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "observed_total": 300,
        "skipped_rows": [105],
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 298, "p": 3, "r": 297, "s": "a"}],
    }
    resume = SimpleNamespace(
        next_url="unused",
        pages_processed=3,
        rows_processed=297,
        completeness={subject_token_fhir.PARTITION_PLAN_KEY: plan_by_field},
    )
    outcome = await _bridgespan_role_runner(harness, resume_state=resume).fetch_partitioned_rows()
    assert not outcome.complete and outcome.error == "subject_token_false_empty_exhausted"


def test_validate_partition_plan_checks_skipped_rows():
    base_plan_by_field = {
        "version": 1,
        "resource_type": "PractitionerRole",
        "page_count": 100,
        "partitions": [{"id": "pr:0", "st": 0, "en": None, "o": 250, "p": 3, "r": 247, "s": "c"}],
    }
    valid_plan_by_field = {**base_plan_by_field, "skipped_rows": [105, 106, 160]}
    assert (
        subject_token_fhir.validate_partition_plan(valid_plan_by_field, "PractitionerRole", 100) is valid_plan_by_field
    )
    for bad_rows in ([106, 105], [105, 105], [-1], ["105"], {"105": 1}):
        bad_plan_by_field = {**base_plan_by_field, "skipped_rows": bad_rows}
        with pytest.raises(ValueError, match="subject_token_partition_plan_invalid"):
            subject_token_fhir.validate_partition_plan(bad_plan_by_field, "PractitionerRole", 100)


def test_subject_token_completion_keeps_latest_observation_on_replay(monkeypatch):
    from process import provider_directory_generic_source_completion as completion

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    for insurer in subject_token_insurers.INSURER_DIRECTORIES:
        candidate = SimpleNamespace(
            source_ids=(insurer.source_id,),
            resource_hash_contract="semantic_content_v4",
            import_completion=None,
            checkpoint_context=SimpleNamespace(canonical_api_base=f"{insurer.api_base}/"),
        )
        assert completion._uses_latest_observation_merge(directory, candidate) is True

    unrelated_candidate = SimpleNamespace(
        source_ids=("pdfhir_unrelated",),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base="https://other.example.test/fhir"),
    )
    assert completion._uses_latest_observation_merge(directory, unrelated_candidate) is False

    bridgespan_candidate = SimpleNamespace(
        source_ids=(BRIDGESPAN.source_id,),
        resource_hash_contract="semantic_content_v4",
        import_completion=None,
        checkpoint_context=SimpleNamespace(canonical_api_base=BRIDGESPAN.api_base),
    )
    _, merge = completion._resource_callbacks(directory, bridgespan_candidate)
    for resource_type, resource_id in (
        ("Organization", "organization-1"),
        ("Practitioner", "practitioner-1"),
    ):
        earlier_by_field = {
            "resource_type": resource_type,
            "resource_id": resource_id,
            "payload_hash": "a" * 64,
            "payload_json": {"id": resource_id, "variant": "included"},
        }
        later_by_field = {
            "resource_type": resource_type,
            "resource_id": resource_id,
            "payload_hash": "b" * 64,
            "payload_json": {"id": resource_id, "variant": "direct"},
        }
        assert merge(earlier_by_field, later_by_field) is later_by_field

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: True)
    assert completion._uses_latest_observation_merge(directory, bridgespan_candidate) is False


def _conflicting_org_rows(contract: str) -> tuple[list[dict[str, object]], str]:
    from process.provider_directory_organization_hash import canonical_organization_payload

    first_org_by_field = canonical_organization_payload(
        {
            "resource_id": "organization-1",
            "name": "Example Org",
            "active": True,
            "npi": 1111111112,
            "type_codes": [{"code": "prvgrp", "display": "Provider Group", "system": None}],
            "fhir_meta": {"lastUpdated": "2026-12-06T08:00:00.000+00:00", "versionId": "1.0"},
        }
    )
    second_org_by_field = canonical_organization_payload(
        {
            **first_org_by_field,
            "npi": 2222222224,
            "type_codes": [{"code": "fac", "display": "Facility", "system": None}],
        }
    )
    observation_rows = []
    for payload_by_field in (first_org_by_field, second_org_by_field):
        payload_hash = directory.resource_payload_sha256_for_contract(
            payload_by_field, contract, resource_type="Organization"
        )
        observation_rows.append(
            {
                "dataset_id": "pdds_test",
                "resource_type": "Organization",
                "resource_id": "organization-1",
                "payload_hash": payload_hash,
                "payload_json": json.dumps(payload_by_field),
                "acquired_resource_sha256": None,
            }
        )
    return observation_rows, str(observation_rows[-1]["payload_hash"])


@pytest.mark.asyncio
async def test_stored_subject_token_candidate_uses_latest_observation_in_family_rows(monkeypatch):
    from process import provider_directory_generic_source_adapters as adapters
    from process import provider_directory_generic_source_completion as completion
    from process import provider_directory_generic_source_storage as storage

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    contract = directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT

    def stored_candidate(source_ids: list[str]) -> storage._StoredCandidate:
        identity_by_field = {"dataset_id": "pdds_test", "metadata": {"source_ids": source_ids}}
        return storage._StoredCandidate(identity_by_field, contract, "2026-12-06")

    bridgespan_stored = stored_candidate([BRIDGESPAN.source_id])
    assert completion._uses_latest_observation_merge(directory, bridgespan_stored) is True
    assert completion._uses_latest_observation_merge(directory, stored_candidate(["pdfhir_unrelated"])) is False
    assert (
        completion._uses_latest_observation_merge(
            directory, stored_candidate([BRIDGESPAN.source_id, REGENCE.source_id])
        )
        is False
    )
    assert completion._uses_latest_observation_merge(directory, stored_candidate([])) is False
    unauthenticated_candidate = SimpleNamespace(
        identity={"dataset_id": "pdds_test", "metadata": {"source_ids": [BRIDGESPAN.source_id]}},
        resource_hash_contract=contract,
        checkpoint_context=None,
    )
    assert completion._uses_latest_observation_merge(directory, unauthenticated_candidate) is False

    org_rows, second_hash = _conflicting_org_rows(contract)

    async def observations():
        for org_row in org_rows:
            yield org_row

    prepare, merge = adapters._family_callbacks(directory, bridgespan_stored)
    reduced_rows = [
        reduced_row
        async for reduced_row in completion._reduced_rows(
            observations(), dataset_id="pdds_test", prepare=prepare, merge=merge
        )
    ]
    assert len(reduced_rows) == 1
    assert reduced_rows[0]["payload_hash"] == second_hash
    assert reduced_rows[0]["payload_json"]["npi"] == 2222222224

    strict_prepare, strict_merge = adapters._family_callbacks(directory, stored_candidate(["pdfhir_unrelated"]))
    with pytest.raises(ValueError, match="provider_directory_organization_identity_payload_conflict"):
        [
            reduced_row
            async for reduced_row in completion._reduced_rows(
                observations(), dataset_id="pdds_test", prepare=strict_prepare, merge=strict_merge
            )
        ]

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: True)
    assert completion._uses_latest_observation_merge(directory, bridgespan_stored) is False


def test_stored_selection_candidates_use_latest_observation(monkeypatch):
    from process import provider_directory_generic_source_completion as completion
    from process import provider_directory_generic_source_storage as storage

    monkeypatch.setattr(completion, "is_role_repeat_source", lambda _sources: False)
    contract = directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
    for module_name in ("bcbs_ma", "blue_kc", "medica"):
        source_id = getattr(directory.source_selection, module_name).SOURCE_ID
        stored = storage._StoredCandidate(
            {"dataset_id": "pdds_test", "metadata": {"source_ids": [source_id]}}, contract, None
        )
        assert completion._uses_latest_observation_merge(directory, stored) is True
    mixed = storage._StoredCandidate(
        {
            "dataset_id": "pdds_test",
            "metadata": {"source_ids": [BRIDGESPAN.source_id, directory.source_selection.medica.SOURCE_ID]},
        },
        contract,
        None,
    )
    assert completion._uses_latest_observation_merge(directory, mixed) is False
