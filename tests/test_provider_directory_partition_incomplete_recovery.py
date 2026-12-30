# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Uncommitted incomplete partition window passes recover safely on direct failed retries."""

import importlib
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_partition_successor as successor
from process.provider_directory_generic_candidate import GenericCandidateError

directory = importlib.import_module("process.provider_directory_fhir")

SYNTHETIC_API_BASE = "https://example.test/fhir"
SYNTHETIC_SOURCE_ID = "synthetic-partition-source"


def _entries():
    """Return six deterministic synthetic FHIR resources across two day halves."""
    return [
        {
            "resourceType": "PractitionerRole",
            "id": f"r{index}",
            "meta": {"lastUpdated": f"2024-01-0{day}T{hour}:00:00Z"},
        }
        for index, (day, hour) in enumerate(((1, "03"), (1, "06"), (1, "15"), (1, "18"), (2, "06"), (2, "18")))
    ]


def _partition_config(*, census_mode=None, versioned_search_limit=None):
    """Build a synthetic time-partition config for standard, capped, or leaf-sum modes."""
    settings_by_field = {
        "start": "2024-01-01T00:00:00Z",
        "end": "2024-01-03T00:00:00Z",
        "ceiling": 4,
        "page_count": 2,
        "minimum_width_seconds": 3600,
        "boundary_precision_seconds": 1,
    }
    if census_mode is not None:
        settings_by_field["census_mode"] = census_mode
    if versioned_search_limit is not None:
        settings_by_field["versioned_search_limit"] = versioned_search_limit
    return directory._build_partition_config(settings_by_field)


def _census_for_mode(mode, total_count):
    """Create a valid open pre-census matching the selected partition contract."""
    if mode == "capped":
        return directory.LastUpdatedCompletenessCensus(
            capped={
                "contract": directory.capped_partition.CONTRACT,
                "versioned": True,
                "before_start_pre": 0,
                "after_end_pre": 0,
                "count_pre": total_count,
                "before_start_post": None,
                "after_end_post": None,
                "count_post": None,
            }
        )
    if mode == "leaf_sum":
        return directory.LastUpdatedCompletenessCensus(
            unfiltered_pre=total_count,
            leaf_sum={
                "contract": directory.leaf_census.CONTRACT,
                "count_pre": total_count,
                "count_post": None,
                "refinements": {},
            },
        )
    return directory.LastUpdatedCompletenessCensus(
        unfiltered_pre=total_count,
        ranged_root_pre=total_count,
    )


def _incomplete_checkpoint(
    *,
    mode="standard",
    committed=True,
    partial=2,
    first_count=4,
    complete_failure=True,
    failed_pass=1,
):
    """Build a failed partition checkpoint whose active pass stopped before committing proof."""
    config = _partition_config(
        census_mode=directory.leaf_census.CONTRACT if mode == "leaf_sum" else None,
        versioned_search_limit=10 if mode == "capped" else None,
    )
    plan = directory._new_last_updated_partition_plan(config)
    if mode == "standard":
        plan.observe_count("root", directory.CountObservation.exact(first_count + 2))
    elif mode == "capped":
        plan.observe_count("root", directory.CountObservation.split("timeout"))
    else:
        plan.observe_count("root", directory.CountObservation.split("planned"))
    plan.observe_count("root.0", directory.CountObservation.exact(first_count))
    plan.observe_count("root.1", directory.CountObservation.exact(2))
    if committed:
        for number in (1, 2):
            plan.record_pass("root.1", number, _entries()[4:], complete=True)
    if failed_pass == 2:
        plan.record_pass("root.0", 1, _entries()[:first_count], complete=True)
    if complete_failure:
        plan.record_pass("root.0", failed_pass, _entries()[:partial], complete=False)
    else:
        plan.record_pass("root.0", failed_pass, _entries()[:2] * 2, complete=True)
    census = _census_for_mode(mode, first_count + 2)
    committed_root_zero = first_count if failed_pass == 2 else 0
    return config, {
        "canonical_api_base": SYNTHETIC_API_BASE,
        "source_ids": [SYNTHETIC_SOURCE_ID],
        "resource_type": "PractitionerRole:LastUpdatedPartition",
        "source_scope_hash": "a" * 64,
        "acquisition_root_run_id": "run_" + "1" * 32,
        "owner_run_id": "run_" + "1" * 32,
        "dataset_id": "pdds_synthetic",
        "state": "active",
        "completed_at": None,
        "pages_processed": 12,
        "rows_processed": (
            (4 if committed else 0) + committed_root_zero + (partial if complete_failure else first_count)
        ),
        "completeness_json": {},
        "start_url_hash": directory._last_updated_partition_start_hash("PractitionerRole", config),
        "next_url": directory._last_updated_partition_checkpoint_payload(config, plan, census),
    }


async def _run_direct_retry(
    monkeypatch,
    config,
    checkpoint_by_field,
    *,
    stored_pass=None,
    stored_passes=None,
):
    """Exercise resume_partition_plan for a direct verified retry."""
    root_id = "run_" + "1" * 32
    retry_id = "run_" + "2" * 32
    context = directory.PaginationCheckpointContext(
        canonical_api_base=checkpoint_by_field["canonical_api_base"],
        source_ids=tuple(checkpoint_by_field["source_ids"]),
        source_scope_hash=checkpoint_by_field["source_scope_hash"],
        acquisition_root_run_id=root_id,
        owner_run_id=retry_id,
        retry_of_run_id=root_id,
        dataset_id=checkpoint_by_field["dataset_id"],
        lineage_verified=True,
    )

    async def read_pass(_context, resource, window_id, number):
        assert (resource, window_id) == ("PractitionerRole", "root.0")
        if stored_passes is not None:
            return dict(stored_passes.get(number, {}))
        return {"r0": "fingerprint"} if number == stored_pass else {}

    adopt_mock = AsyncMock()
    save_mock = AsyncMock()
    monkeypatch.setattr(directory, "_load_last_updated_partition_window_fingerprints", read_pass)
    monkeypatch.setattr(directory, "_adopt_pagination_checkpoint_owner", adopt_mock)
    monkeypatch.setattr(directory, "_save_last_updated_partition_plan", save_mock)
    resume = await directory._resume_partition_plan(
        context, "PractitionerRole", config, checkpoint_by_field, checkpoint_by_field["start_url_hash"]
    )
    assert adopt_mock.await_count == int(checkpoint_by_field["owner_run_id"] != retry_id)
    return resume, save_mock


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["standard", "capped", "leaf_sum"])
@pytest.mark.parametrize("committed", [True, False])
@pytest.mark.parametrize("partial", [0, 2])
@pytest.mark.parametrize("failed_pass", [1, 2])
async def test_direct_failed_retry_reopens_uncommitted_incomplete_window(
    monkeypatch, mode, committed, partial, failed_pass
):
    config, checkpoint_by_field = _incomplete_checkpoint(
        mode=mode, committed=committed, partial=partial, failed_pass=failed_pass
    )
    before = deepcopy(checkpoint_by_field)
    expected_pass_two_count = 2 if committed else 0
    expected_pass_one_count = expected_pass_two_count + (4 if failed_pass == 2 else 0)
    expected_rows = expected_pass_one_count + expected_pass_two_count
    identity_by_field = {
        "failed_run_id": checkpoint_by_field["owner_run_id"],
        "dataset_id": checkpoint_by_field["dataset_id"],
        "acquisition_root_run_id": checkpoint_by_field["acquisition_root_run_id"],
    }
    counts_by_resource = {
        "PractitionerRole": expected_pass_two_count,
        "LU:PractitionerRole:pass:1": expected_pass_one_count,
        "LU:PractitionerRole:pass:2": expected_pass_two_count,
    }
    assert await successor.partition_checkpoint_renewals(
        [checkpoint_by_field],
        identity_by_field,
        counts_by_resource,
        checkpoint_by_field["source_ids"],
        {"status": "failed"},
    ) == ([], [])
    with pytest.raises(GenericCandidateError, match="transition_partition_checkpoint_changed"):
        await successor.partition_checkpoint_renewals(
            [checkpoint_by_field],
            identity_by_field,
            counts_by_resource,
            checkpoint_by_field["source_ids"],
            {"status": "canceled"},
        )
    assert checkpoint_by_field == before

    stored_passes = {1: {f"r{index}": f"fp{index}" for index in range(4)}} if failed_pass == 2 else {}
    resume, save_mock = await _run_direct_retry(monkeypatch, config, checkpoint_by_field, stored_passes=stored_passes)
    save_mock.assert_awaited_once()
    assert resume.rows_processed == save_mock.await_args.kwargs["rows_processed"] == expected_rows
    assert resume.pages_processed == 12
    assert resume.plan.status is directory.PlanStatus.ACQUIRING
    assert resume.plan.failure is None
    assert set(resume.plan.windows["root.1"].passes) == ({1, 2} if committed else set())
    assert set(resume.plan.windows["root.0"].passes) == ({1} if failed_pass == 2 else set())
    assert resume.plan.windows["root.0"].count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("stored_pass", [1, 2])
async def test_incomplete_window_retry_rejects_stored_window_proof(monkeypatch, stored_pass):
    config, checkpoint_by_field = _incomplete_checkpoint(mode="standard", partial=2)
    with pytest.raises(RuntimeError, match="partition_checkpoint_invalid"):
        await _run_direct_retry(monkeypatch, config, checkpoint_by_field, stored_pass=stored_pass)
    directory._save_last_updated_partition_plan.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored_passes",
    [
        {},
        {1: {f"r{index}": f"fp{index}" for index in range(3)}},
        {1: {f"r{index}": f"fp{index}" for index in range(4)}, 2: {"r0": "fp0"}},
    ],
)
async def test_pass_two_incomplete_window_rejects_invalid_proofs(monkeypatch, stored_passes):
    config, checkpoint_by_field = _incomplete_checkpoint(mode="standard", partial=0, failed_pass=2)
    with pytest.raises(RuntimeError, match="partition_checkpoint_invalid"):
        await _run_direct_retry(monkeypatch, config, checkpoint_by_field, stored_passes=stored_passes)
    directory._save_last_updated_partition_plan.assert_not_awaited()


def _apply_fail_closed_mutation(checkpoint_by_field, resume_snapshot, reason):
    """Apply one fail-closed mutation to a failed incomplete-window checkpoint."""
    checkpoint_mutations_by_reason = {
        "same_owner": ("owner_run_id", "run_" + "2" * 32),
        "ancestor": ("owner_run_id", "run_" + "9" * 32),
        "partial_page": ("rows_processed", 5),
        "full": ("rows_processed", 8),
        "underflow": ("rows_processed", 2),
        "zero_pages": ("pages_processed", 0),
        "completed_at": ("completed_at", datetime(2026, 1, 1, tzinfo=UTC)),
    }
    if reason in checkpoint_mutations_by_reason:
        field_name, field_value = checkpoint_mutations_by_reason[reason]
        checkpoint_by_field[field_name] = field_value
        return
    if reason in {"count_mismatch", "bounded_window"}:
        resume_snapshot.plan.failure = replace(resume_snapshot.plan.failure, code=reason)
        return
    if reason == "census_failure":
        resume_snapshot.census.failure = "count_changed"
        return
    if reason == "post_census_started":
        resume_snapshot.census.ranged_root_post = 6
        return
    if reason == "capped_post_started":
        resume_snapshot.census.capped["after_end_post"] = 0
        return
    if reason == "committed_pass":
        resume_snapshot.plan.windows["root.0"].passes = {
            1: directory.WindowPass({}),
            2: directory.WindowPass({}),
        }
        checkpoint_by_field["rows_processed"] = 12


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason",
    [
        "same_owner",
        "ancestor",
        "partial_page",
        "full",
        "underflow",
        "duplicate_resource_id",
        "count_mismatch",
        "bounded_window",
        "census_failure",
        "post_census_started",
        "capped_post_started",
        "committed_pass",
        "zero_pages",
        "completed_at",
    ],
)
async def test_incomplete_window_recovery_stays_fail_closed(monkeypatch, reason):
    mode = "capped" if reason == "capped_post_started" else "standard"
    config, checkpoint_by_field = _incomplete_checkpoint(
        mode=mode,
        partial=2,
        complete_failure=reason != "duplicate_resource_id",
    )
    resume_snapshot = directory._last_updated_partition_resume_from_checkpoint(checkpoint_by_field["next_url"], config)
    _apply_fail_closed_mutation(checkpoint_by_field, resume_snapshot, reason)
    checkpoint_by_field["next_url"] = directory._last_updated_partition_checkpoint_payload(
        config, resume_snapshot.plan, resume_snapshot.census
    )
    resume, save_mock = await _run_direct_retry(monkeypatch, config, checkpoint_by_field)
    save_mock.assert_not_awaited()
    assert resume.plan.failure is not None
