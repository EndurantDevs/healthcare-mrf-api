# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""A failed no-fetch completion preserves its ordinary ancestor's checkpoint ownership."""

import importlib
from copy import deepcopy
from unittest.mock import Mock

import pytest

from db.models import ProviderDirectoryAPIEndpoint
from process.import_completion_policy import IMPORT_COMPLETION_POLICY_ID
from process.provider_directory_generic_candidate import GenericCandidateError
from tests.test_provider_directory_generic_source_transition import (
    DATASET,
    ENDPOINT,
    FAILED,
    ROOT,
    _include_active_collection,
    _transition,
)
from tests.test_provider_directory_generic_source_transition import case as case

BASE = "https://example.test/fhir"
SOURCE_IDS = ["synthetic-source"]
INTERMEDIATE = "run_" + "c" * 32
OBSERVATIONS = {"Organization": 3, "Location": 2}
RETAINED = {"Organization": 2, "Location": 2}


def _native_control_rows(case, monkeypatch):
    original_row = case.connection.fetchrow.side_effect
    original_value = case.connection.fetchval.side_effect
    case.control_reads, case.hidden_runs, case.endpoint_base = [], set(), BASE

    async def row(sql, *args):
        if 'FROM "catalog_schema"."import_run"' not in sql:
            return original_row(sql, *args)
        assert "FOR SHARE NOWAIT" in sql
        assert "engine='healthcare-mrf-api' AND importer='provider-directory-fhir'" in sql
        case.control_reads.append(args[0])
        return next(
            (deepcopy(run) for run in case.runs if run["run_id"] == args[0] and args[0] not in case.hidden_runs),
            None,
        )

    def value(sql, *args):
        if '"' + ProviderDirectoryAPIEndpoint.__tablename__ + '"' in sql:
            assert args == (ENDPOINT,) and "WHERE endpoint_id=$1 FOR SHARE NOWAIT" in sql
            return case.endpoint_base
        return original_value(sql, *args)

    monkeypatch.setattr(case.connection.fetchrow, "side_effect", row)
    monkeypatch.setattr(case.connection.fetchval, "side_effect", value)


def _forbid_observation_cursor():
    async def cursor(*_args, **_kwargs):
        raise AssertionError("successor transition must not stream retained observations")
        yield  # pragma: no cover

    return cursor


@pytest.fixture
def completion_case(case, monkeypatch):
    _include_active_collection(case)
    metadata = case.header["candidate_storage_json"]["identity"]["metadata"]
    metadata["source_ids"] = SOURCE_IDS
    case.header["publication_metadata_json"] = deepcopy(metadata)
    for run in case.runs:
        run["source_ids"] = SOURCE_IDS
        run["params"] = {
            "source_ids": SOURCE_IDS,
            "provider_directory_pagination_root_run_id": ROOT,
            "provider_directory_endpoint_scope": BASE,
            "allow_retained_pagination_reset": False,
            "retry_of_run_id": run["retry_of_run_id"],
        }
        run["metrics"] = {"resource_rows": OBSERVATIONS, "resource_fetch_stats": {}}
    case.runs[0]["params"]["import_completion"] = {
        "policy_id": IMPORT_COMPLETION_POLICY_ID,
        "candidate_id": DATASET,
        "acquisition_root_run_id": ROOT,
        "retry_of_run_id": ROOT,
        "retained_counts": RETAINED,
        "expected_counts": {"Organization": None, "Location": 2},
        "accept_unknown_coverage": True,
    }
    case.runs[0]["metrics"] = {"resource_rows": {}, "resource_fetch_stats": {}}
    for checkpoint in case.checkpoints:
        checkpoint.update(owner_run_id=ROOT, source_ids=SOURCE_IDS, source_scope_hash="a" * 64)
    _native_control_rows(case, monkeypatch)
    case.connection.cursor = _forbid_observation_cursor()
    directory = importlib.import_module("process.provider_directory_fhir")
    monkeypatch.setattr(directory.db, "transaction", Mock(side_effect=AssertionError("use native admin transaction")))
    return case


def _add_completion_parent(case):
    ancestor = deepcopy(case.runs[0])
    ancestor["run_id"] = INTERMEDIATE
    case.runs.insert(1, ancestor)
    latest = case.runs[0]
    latest["retry_of_run_id"] = latest["params"]["retry_of_run_id"] = INTERMEDIATE
    latest["params"]["import_completion"]["retry_of_run_id"] = INTERMEDIATE


@pytest.mark.asyncio
@pytest.mark.parametrize("hops", [1, 2])
async def test_completion_successor_preserves_ordinary_owner_and_observation_census(completion_case, hops):
    case = completion_case
    if hops == 2:
        _add_completion_parent(case)
    before = deepcopy(case.checkpoints)
    result = await _transition(case, OBSERVATIONS)
    assert result["rows"] == sum(OBSERVATIONS.values()) > sum(RETAINED.values())
    assert case.header["import_run_id"] == FAILED and case.checkpoints == before
    assert case.control_reads == ([FAILED, ROOT] if hops == 1 else [FAILED, INTERMEDIATE, ROOT])


def _change_no_fetch_evidence(metrics, damage):
    match damage:
        case "rows-written":
            metrics["resource_rows"] = {"Organization": 1}
        case "rows-missing":
            del metrics["resource_rows"]
        case "fetch-evidence":
            metrics["resource_fetch_stats"] = {"Organization": {"requests": 1}}
        case "fetch-missing":
            del metrics["resource_fetch_stats"]
        case "handoff":
            metrics["source_candidate_handoffs"] = {DATASET: {"document": {}}}


def _change_completion_evidence(case, damage):
    params, metrics = case.runs[0]["params"], case.runs[0]["metrics"]
    request = params["import_completion"]
    match damage:
        case "missing-row":
            case.hidden_runs.add(ROOT)
        case "missing-request":
            del params["import_completion"]
        case "malformed-request":
            params["import_completion"] = []
        case "wrong-dataset" | "wrong-root" | "wrong-resources":
            field = {"wrong-dataset": "candidate_id", "wrong-root": "acquisition_root_run_id"}.get(
                damage, "retained_counts"
            )
            request[field] = {"Other": 1} if damage == "wrong-resources" else "changed"
        case "wrong-source":
            params["source_ids"] = ["other-source"]
        case "wrong-endpoint-param":
            params["provider_directory_endpoint_scope"] = "https://other.test/fhir"
        case "wrong-endpoint-row":
            case.endpoint_base = "https://other.test/fhir"
        case "wrong-checkpoint-source":
            case.checkpoints[0]["source_ids"] = ["other-source"]
        case "reset":
            params["allow_retained_pagination_reset"] = True
        case "parent":
            params["retry_of_run_id"] = FAILED
        case "mixed-owner":
            case.checkpoints[0]["owner_run_id"] = FAILED
        case "alternate-owner":
            for checkpoint in case.checkpoints:
                checkpoint["owner_run_id"] = INTERMEDIATE
        case "cycle":
            case.runs[0]["retry_of_run_id"] = FAILED
        case _:
            _change_no_fetch_evidence(metrics, damage)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "missing-row",
        "missing-request",
        "malformed-request",
        "wrong-dataset",
        "wrong-root",
        "wrong-resources",
        "wrong-source",
        "wrong-endpoint-param",
        "wrong-endpoint-row",
        "wrong-checkpoint-source",
        "rows-written",
        "rows-missing",
        "fetch-evidence",
        "fetch-missing",
        "handoff",
        "reset",
        "parent",
        "mixed-owner",
        "alternate-owner",
        "cycle",
    ],
)
async def test_completion_successor_refuses_changed_evidence_without_writing(completion_case, damage):
    case = completion_case
    _change_completion_evidence(case, damage)
    before = deepcopy((case.header, case.checkpoints, case.input_rows))
    with pytest.raises(GenericCandidateError):
        await _transition(case, OBSERVATIONS)
    assert not case.writes and (case.header, case.checkpoints, case.input_rows) == before


@pytest.mark.asyncio
async def test_completion_successor_does_not_skip_a_changed_historical_request(completion_case):
    _add_completion_parent(completion_case)
    completion_case.runs[1]["params"]["import_completion"]["retained_counts"] = {"Organization": 1, "Location": 2}
    with pytest.raises(GenericCandidateError):
        await _transition(completion_case, OBSERVATIONS)
    assert not completion_case.writes


@pytest.mark.asyncio
async def test_completion_successor_stops_at_first_ordinary_acquisition(completion_case):
    _add_completion_parent(completion_case)
    del completion_case.runs[1]["params"]["import_completion"]
    with pytest.raises(GenericCandidateError, match="transition_checkpoint_changed"):
        await _transition(completion_case, OBSERVATIONS)
    assert completion_case.control_reads == [FAILED, INTERMEDIATE] and not completion_case.writes


@pytest.mark.asyncio
async def test_matching_owner_keeps_ordinary_transition_without_new_control_reads(case):
    result = await _transition(case)
    assert result["rows"] == 3
    assert not any('"import_run"' in call.args[0] for call in case.connection.fetchrow.await_args_list)
    assert not any(
        ProviderDirectoryAPIEndpoint.__tablename__ in call.args[0] for call in case.connection.fetchval.await_args_list
    )


def _postal_completion_entry(template, run_id, retry_parent, base_params_by_field, request_by_field, error_message):
    return {
        **template,
        "run_id": run_id,
        "status": "failed",
        "retry_of_run_id": retry_parent,
        "postal_error_code": "import_failed",
        "error_message": error_message,
        "has_import_completion": True,
        "params": {
            **base_params_by_field,
            "retry_of_run_id": retry_parent,
            "import_completion": {**request_by_field, "retry_of_run_id": retry_parent},
        },
        "metrics": {"audit": {"resource_rows": {}, "resource_fetch_stats": {}}},
    }


def _postal_completion_runs(
    case, counts_by_type, base_params_by_field, *, parent_run_id, completion_one_id, parent_status, completion_hops
):
    completion_request_by_field = {
        "policy_id": IMPORT_COMPLETION_POLICY_ID,
        "candidate_id": DATASET,
        "acquisition_root_run_id": ROOT,
        "retry_of_run_id": parent_run_id,
        "retained_counts": dict(counts_by_type),
        "expected_counts": {
            resource_type: (count if resource_type == "InsurancePlan" else None)
            for resource_type, count in counts_by_type.items()
        },
        "accept_unknown_coverage": True,
    }
    root_run_by_field = {
        **case.runs[-1],
        "run_id": ROOT,
        "status": "failed",
        "retry_of_run_id": None,
        "has_import_completion": False,
        "params": {**base_params_by_field, "retry_of_run_id": None},
        "metrics": {"resource_rows": counts_by_type, "resource_fetch_stats": {}},
    }
    parent_run_by_field = {
        **case.runs[0],
        "run_id": parent_run_id,
        "status": parent_status,
        "retry_of_run_id": ROOT,
        "postal_error_code": None if parent_status == "canceled" else "import_interrupted",
        "error_message": None if parent_status == "canceled" else "worker task was cancelled",
        "has_import_completion": False,
        "params": {**base_params_by_field, "retry_of_run_id": ROOT},
        "metrics": {"resource_rows": counts_by_type, "resource_fetch_stats": {}},
    }
    leaf_retry_parent = completion_one_id if completion_hops == 2 else parent_run_id
    run_records = [
        _postal_completion_entry(
            case.runs[0],
            FAILED,
            leaf_retry_parent,
            base_params_by_field,
            completion_request_by_field,
            "temporary file size exceeds temp_file_limit",
        )
    ]
    if completion_hops == 2:
        run_records.append(
            _postal_completion_entry(
                case.runs[0],
                completion_one_id,
                parent_run_id,
                base_params_by_field,
                completion_request_by_field,
                "permission denied to create temporary tables",
            )
        )
    run_records.extend([parent_run_by_field, root_run_by_field])
    return run_records


def _postal_completion_case(case, monkeypatch, *, parent_status="canceled", completion_hops=2):
    from tests.test_provider_directory_generic_source_transition import _attach_interrupted_postal_scan

    directory = importlib.import_module("process.provider_directory_fhir")
    counts_by_type = _attach_interrupted_postal_scan(case)
    postal_base = directory.UHC_PROVIDER_DIRECTORY_BASE
    source_ids = list(case.header["candidate_storage_json"]["identity"]["metadata"]["source_ids"])
    parent_run_id = "run_" + "d" * 32
    completion_one_id = "run_" + "e" * 32
    base_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_pagination_root_run_id": ROOT,
        "provider_directory_endpoint_scope": postal_base,
        "allow_retained_pagination_reset": False,
    }
    case.runs[:] = _postal_completion_runs(
        case,
        counts_by_type,
        base_params_by_field,
        parent_run_id=parent_run_id,
        completion_one_id=completion_one_id,
        parent_status=parent_status,
        completion_hops=completion_hops,
    )
    for checkpoint in case.checkpoints:
        checkpoint["owner_run_id"] = parent_run_id
    _native_control_rows(case, monkeypatch)
    case.endpoint_base = postal_base
    case.connection.cursor = _forbid_observation_cursor()
    return counts_by_type, parent_run_id, completion_one_id


@pytest.mark.asyncio
@pytest.mark.parametrize(("parent_status", "completion_hops"), [("canceled", 2), ("failed", 1)])
async def test_postal_completion_successor_preserves_stopped_parent_checkpoint_owner(
    case, monkeypatch, parent_status, completion_hops
):
    counts_by_type, parent_run_id, completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status=parent_status, completion_hops=completion_hops
    )
    before_checkpoints = deepcopy(case.checkpoints)
    transition_receipt = await _transition(case, counts_by_type)
    assert transition_receipt["rows"] == sum(counts_by_type.values())
    assert case.header["import_run_id"] == FAILED and case.checkpoints == before_checkpoints
    expected_reads = [FAILED, completion_one_id, parent_run_id] if completion_hops == 2 else [FAILED, parent_run_id]
    assert case.control_reads == expected_reads


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "parent-unexpected-failure",
        "older-canceled",
        "older-completion-flag",
        "unfinished-completion",
        "non-zero-completion-rows",
        "wrong-checkpoint-owner",
    ],
)
async def test_postal_completion_successor_rejects_broken_lineage_without_writing(case, monkeypatch, damage):
    counts_by_type, _parent_run_id, _completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    match damage:
        case "parent-unexpected-failure":
            case.runs[2].update(status="failed", postal_error_code="import_failed", error_message="unexpected_error")
        case "older-canceled":
            case.runs[3]["status"] = "canceled"
        case "older-completion-flag":
            case.runs[3]["has_import_completion"] = True
        case "unfinished-completion":
            case.runs[1]["finished_at"] = None
        case "non-zero-completion-rows":
            case.runs[0]["metrics"] = {"audit": {"resource_rows": {"Location": 1}, "resource_fetch_stats": {}}}
        case "wrong-checkpoint-owner":
            case.checkpoints[0]["owner_run_id"] = ROOT
    with pytest.raises(GenericCandidateError):
        await _transition(case, counts_by_type)
    assert not case.writes


@pytest.mark.asyncio
@pytest.mark.parametrize("with_fetched_rows", [False, True])
async def test_postal_completion_with_copying_conversion_still_enforces_zero_fetch_lineage(
    case, monkeypatch, with_fetched_rows
):
    from tests.test_provider_directory_generic_source_transition import _attach_copying_conversion

    counts_by_type, parent_run_id, completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    _attach_copying_conversion(case, sum(counts_by_type.values()))
    for checkpoint in case.checkpoints:
        checkpoint["owner_run_id"] = ROOT
    if with_fetched_rows:
        case.runs[0]["metrics"] = {"audit": {"resource_rows": {"Location": 1}, "resource_fetch_stats": {}}}
        with pytest.raises(GenericCandidateError, match="transition_completion_lineage_changed"):
            await _transition(case, counts_by_type)
        assert not case.writes
        return
    transition_receipt = await _transition(case, counts_by_type)
    assert transition_receipt["rows"] == sum(counts_by_type.values())
    assert case.control_reads == [FAILED, completion_one_id, parent_run_id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("leaf_status", "cancel_signal"),
    [
        (
            "canceled",
            {
                "redis": True,
                "arq_cleanup": {"redis": True, "removed": True, "deleted_keys": 3},
                "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
            },
        ),
        ("cancelled", {"redis": True, "kubernetes": {"enabled": True, "deleted": 1, "items": []}}),
    ],
)
async def test_postal_completion_successor_allows_canceled_completion_leaf_with_stop_proof(
    case, monkeypatch, leaf_status, cancel_signal
):
    counts_by_type, parent_run_id, completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    case.runs[0].update(
        status=leaf_status,
        postal_error_code=None,
        error_message=None,
        metrics={"resource_rows": {}, "cancel_signal": cancel_signal},
    )
    before_checkpoints = deepcopy(case.checkpoints)
    transition_receipt = await _transition(case, counts_by_type)
    assert transition_receipt["rows"] == sum(counts_by_type.values())
    assert case.header["import_run_id"] == FAILED and case.checkpoints == before_checkpoints
    assert case.control_reads == [FAILED, completion_one_id, parent_run_id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "missing-signal",
        "unstopped-worker",
        "redis-false",
        "identity-mismatch",
        "non-zero-rows",
        "fetch-evidence",
        "handoff",
    ],
)
async def test_postal_completion_successor_rejects_unproven_canceled_completion_leaf(case, monkeypatch, damage):
    counts_by_type, _parent_run_id, _completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    metrics_by_name = {
        "resource_rows": {},
        "cancel_signal": {
            "redis": True,
            "arq_cleanup": {"redis": True, "removed": True},
            "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
        },
    }
    match damage:
        case "missing-signal":
            del metrics_by_name["cancel_signal"]
        case "unstopped-worker":
            metrics_by_name["cancel_signal"]["kubernetes"]["worker_stopped"] = False
        case "redis-false":
            metrics_by_name["cancel_signal"]["redis"] = False
        case "identity-mismatch":
            metrics_by_name["cancel_signal"]["arq_cleanup"]["identity_mismatch"] = True
        case "non-zero-rows":
            metrics_by_name["resource_rows"] = {"Location": 1}
        case "fetch-evidence":
            metrics_by_name["resource_fetch_stats"] = {"Location": {"requests": 1}}
        case "handoff":
            metrics_by_name["source_candidate_handoffs"] = {DATASET: {"document": {}}}
    case.runs[0].update(status="canceled", postal_error_code=None, error_message=None, metrics=metrics_by_name)
    with pytest.raises(GenericCandidateError, match="transition_completion_lineage_changed"):
        await _transition(case, counts_by_type)
    assert not case.writes


@pytest.mark.asyncio
@pytest.mark.parametrize("header_status", ["failed", "acquiring"])
async def test_postal_completion_successor_allows_pre_takeover_completion_retry_on_prepared_header(
    case, monkeypatch, header_status
):
    from process import provider_directory_generic_source_storage as storage

    counts_by_type, parent_run_id, completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    prepared_tables_by_kind = dict(case.header["candidate_storage_json"]["tables"])
    prefix = prepared_tables_by_kind["resource_input"]["name"].removesuffix("_ri")
    for root in storage.RELATIONS:
        prepared_tables_by_kind[root] = {
            "schema": case.policy.schema,
            "name": f"{prefix}_{storage._SUFFIXES[root]}",
        }
    case.header["candidate_storage_json"]["phase"] = "prepared"
    case.header["candidate_storage_json"]["tables"] = prepared_tables_by_kind
    case.allowed_tables.update(table["name"] for table in prepared_tables_by_kind.values())
    case.header["status"] = header_status
    case.header["import_run_id"] = completion_one_id
    if header_status == "failed":
        case.header["publication_metadata_json"]["error"] = "worker task was cancelled"
    case.runs[0]["error_message"] = "provider_directory_generic_source_binding_changed"

    before_checkpoints = deepcopy(case.checkpoints)
    transition_receipt = await _transition(case, counts_by_type)
    assert transition_receipt["rows"] == sum(counts_by_type.values())
    assert case.header["import_run_id"] == completion_one_id
    assert case.header["status"] == header_status
    assert case.header["candidate_storage_json"]["phase"] == "prepared"
    assert case.checkpoints == before_checkpoints
    assert case.control_reads == [FAILED, completion_one_id, parent_run_id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    ["unrelated-header-owner", "failed-header-canceled-owner", "leaf-canceled-without-takeover", "non-zero-rows"],
)
async def test_postal_completion_successor_rejects_invalid_pre_takeover_completion_owner(case, monkeypatch, damage):
    counts_by_type, _parent_run_id, completion_one_id = _postal_completion_case(
        case, monkeypatch, parent_status="canceled", completion_hops=2
    )
    case.header["status"] = "failed"
    case.header["import_run_id"] = completion_one_id
    match damage:
        case "unrelated-header-owner":
            case.header["import_run_id"] = "run_" + "f" * 32
        case "failed-header-canceled-owner":
            case.runs[1].update(
                status="canceled",
                postal_error_code=None,
                error_message=None,
                metrics={
                    "resource_rows": {},
                    "cancel_signal": {
                        "redis": True,
                        "arq_cleanup": {"redis": True, "removed": True},
                        "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
                    },
                },
            )
        case "leaf-canceled-without-takeover":
            case.runs[0].update(
                status="canceled",
                postal_error_code=None,
                error_message=None,
                metrics={
                    "resource_rows": {},
                    "cancel_signal": {
                        "redis": True,
                        "arq_cleanup": {"redis": True, "removed": True},
                        "kubernetes": {"enabled": True, "deleted": 0, "items": [], "worker_stopped": True},
                    },
                },
            )
        case "non-zero-rows":
            case.runs[0]["metrics"] = {"audit": {"resource_rows": {"Location": 1}, "resource_fetch_stats": {}}}
    with pytest.raises(GenericCandidateError, match="transition_run_changed|transition_completion_lineage_changed"):
        await _transition(case, counts_by_type)
    assert not case.writes
