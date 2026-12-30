# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Counted Highmark windows retain proof across first-pass failures."""

from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_partition_successor as successor
from process.provider_directory_generic_candidate import GenericCandidateError
from tests.test_provider_directory_highmark import (
    _highmark_timeout_fetcher,
    _highmark_timeout_source,
    directory,
    run_fetch,
)
from tests.test_provider_directory_highmark import tenant_sources as tenant_sources
from tests.test_provider_directory_highmark import unit_source_factory as unit_source_factory


@pytest.fixture
def tenant_source(monkeypatch, tenant_sources):
    record = _highmark_timeout_source(tenant_sources)
    monkeypatch.setattr(
        directory,
        "_credential_spec_for_source",
        lambda _src: {
            "api_key": {"header": directory.highmark.KEY_HEADER, "value": "synthetic-key"},
            "_matched_by": [f"api_bases:{record['api_base']}"],
        },
    )
    return record


def _entries():
    return [
        {"resourceType": "Practitioner", "id": f"r{index}", "meta": {"lastUpdated": f"2024-01-0{day}T{hour}:00:00Z"}}
        for index, (day, hour) in enumerate(((1, "03"), (1, "06"), (1, "15"), (1, "18"), (2, "06"), (2, "18")))
    ]


def _checkpoint(tenant_source, *, committed=True, partial=None, first_count=4):
    config, error = directory._last_updated_partition_config(tenant_source, "Practitioner")
    assert error is None
    plan = directory._new_last_updated_partition_plan(config)
    plan.observe_count("root", directory.CountObservation.split("planned"))
    plan.observe_count("root.0", directory.CountObservation.exact(first_count))
    plan.observe_count("root.1", directory.CountObservation.exact(2))
    if committed:
        for number in (1, 2):
            plan.record_pass("root.1", number, _entries()[4:], complete=True)
    first = _entries()[:2] * 2 if partial is None else _entries()[:partial]
    plan.record_pass("root.0", 1, first, complete=partial is None)
    census = directory.LastUpdatedCompletenessCensus(
        unfiltered_pre=first_count + 2,
        leaf_sum={
            "contract": directory.leaf_census.CONTRACT,
            "count_pre": first_count + 2,
            "count_post": None,
            "refinements": {},
        },
    )
    return config, {
        "canonical_api_base": tenant_source["api_base"],
        "source_ids": [tenant_source["source_id"]],
        "resource_type": "Practitioner:LastUpdatedPartition",
        "source_scope_hash": "b" * 64,
        "acquisition_root_run_id": "original",
        "owner_run_id": "original",
        "dataset_id": "dataset",
        "state": "active",
        "completed_at": None,
        "pages_processed": 10,
        "rows_processed": (4 if committed else 0) + len(first),
        "completeness_json": {},
        "start_url_hash": directory._last_updated_partition_start_hash("Practitioner", config),
        "next_url": directory._last_updated_partition_checkpoint_payload(config, plan, census),
    }


async def _retry(monkeypatch, config, checkpoint, *, stored_pass=None):
    context = directory.PaginationCheckpointContext(
        canonical_api_base=checkpoint["canonical_api_base"],
        source_ids=tuple(checkpoint["source_ids"]),
        source_scope_hash=checkpoint["source_scope_hash"],
        acquisition_root_run_id="original",
        owner_run_id="retry",
        retry_of_run_id="original",
        dataset_id="dataset",
        lineage_verified=True,
    )

    async def read_pass(_context, resource, window_id, number):
        assert (resource, window_id) == ("Practitioner", "root.0")
        return {"r0": "fingerprint"} if number == stored_pass else {}

    adopt = AsyncMock()
    save = AsyncMock()
    monkeypatch.setattr(directory, "_load_last_updated_partition_window_fingerprints", read_pass)
    monkeypatch.setattr(directory, "_adopt_pagination_checkpoint_owner", adopt)
    monkeypatch.setattr(directory, "_save_last_updated_partition_plan", save)
    resume = await directory._resume_partition_plan(
        context, "Practitioner", config, checkpoint, checkpoint["start_url_hash"]
    )
    assert adopt.await_count == int(checkpoint["owner_run_id"] != "retry")
    return resume, save


@pytest.mark.asyncio
async def test_transition_checks_existing_proof_without_replacing_checkpoint(tenant_source):
    _, checkpoint = _checkpoint(tenant_source)
    before = deepcopy(checkpoint)
    identity_by_field = {"failed_run_id": "original", "dataset_id": "dataset", "acquisition_root_run_id": "original"}
    counts_by_resource = {"Practitioner": 2, "LU:Practitioner:pass:1": 2, "LU:Practitioner:pass:2": 2}

    async def verify():
        return await successor.partition_checkpoint_renewals(
            [checkpoint], identity_by_field, counts_by_resource, checkpoint["source_ids"], {"status": "failed"}
        )

    assert await verify() == ([], [])
    assert checkpoint == before
    counts_by_resource["LU:Practitioner:pass:1"] += 1
    with pytest.raises(GenericCandidateError, match="transition_partition_input_changed"):
        await verify()


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", ["original", "retry"])
async def test_retry_preserves_other_passes_and_recounts_both_children(monkeypatch, tenant_source, owner):
    config, checkpoint = _checkpoint(tenant_source)
    checkpoint["owner_run_id"] = owner
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_awaited_once()
    assert save.await_args.kwargs["rows_processed"] == resume.rows_processed == 4
    assert save.await_args.kwargs["pages_processed"] == resume.pages_processed == 10
    assert resume.plan.windows["root.0"].count == 4
    assert not resume.plan.windows["root.0"].passes
    assert set(resume.plan.windows["root.1"].passes) == {1, 2}
    assert [window.window_id for window in resume.plan.pending_count_windows()] == ["root.0.0", "root.0.1"]
    resume.plan.observe_count("root.0.0", directory.CountObservation.exact(0))
    checkpoint.update(
        owner_run_id="retry",
        rows_processed=4,
        next_url=directory._last_updated_partition_checkpoint_payload(config, resume.plan, resume.census),
    )
    continued, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_not_awaited()
    assert set(continued.plan.windows["root.1"].passes) == {1, 2}
    continued.plan.observe_count("root.0.1", directory.CountObservation.exact(3))
    assert continued.plan.failure.code == "split_count_mismatch"


@pytest.mark.asyncio
@pytest.mark.parametrize("stored_pass", [1, 2])
@pytest.mark.parametrize("partial", [None, 2])
async def test_retry_rejects_unmarked_stored_proof(monkeypatch, tenant_source, stored_pass, partial):
    config, checkpoint = _checkpoint(tenant_source, partial=partial)
    with pytest.raises(RuntimeError, match="partition_checkpoint_invalid"):
        await _retry(monkeypatch, config, checkpoint, stored_pass=stored_pass)
    directory._save_last_updated_partition_plan.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(("saved", "empty_child"), [(False, False), (True, False), (True, True)])
async def test_duplicate_page_is_refetched_in_disjoint_windows(
    monkeypatch, tenant_source, unit_source_factory, saved, empty_child
):
    entries = _entries()
    if empty_child:
        for index, hour in enumerate(("01", "03", "07", "09")):
            entries[index]["meta"]["lastUpdated"] = f"2024-01-01T{hour}:00:00Z"
    normal_fetch = _highmark_timeout_fetcher(tenant_source["api_base"], entries, 0, [])
    resume = None
    if saved:
        config, checkpoint = _checkpoint(tenant_source, committed=False)
        resume, save = await _retry(monkeypatch, config, checkpoint)
        save.assert_awaited_once()
        assert resume.rows_processed == 0

    async def fetch(record, url, *, timeout):
        status, payload, error, elapsed = await normal_fetch(record, url, timeout=timeout)
        if "_getpages=" in url:
            payload["entry"][0]["resource"] = entries[0]
        return status, payload, error, elapsed

    proofs_by_pass = {}
    outcome, staged, _written = await run_fetch(
        monkeypatch, tenant_source, fetch, partition_resume=resume, fingerprints_by_window_and_pass=proofs_by_pass
    )
    assert outcome.complete and outcome.error is None
    assert outcome.fetch_diagnostic["verified"] is True
    assert outcome.fetch_diagnostic["leaf_sum_census"]["count_post"] == 6
    assert outcome.rows_written == len(entries)
    assert set(staged) == {entry["id"] for entry in entries}
    left_leaves = ("root.0.0.0", "root.0.0.1") if empty_child else ("root.0.0",)
    assert set(proofs_by_pass) == {(leaf, number) for leaf in (*left_leaves, "root.0.1", "root.1") for number in (1, 2)}


@pytest.mark.parametrize("reason", ["cross_window", "malformed", "committed", "small", "count", "carrier", "census"])
def test_failed_window_is_unchanged_when_recovery_is_unsafe(tenant_source, reason):
    config, checkpoint = _checkpoint(tenant_source)
    resume = directory._last_updated_partition_resume_from_checkpoint(checkpoint["next_url"], config)
    plan = resume.plan
    base = tenant_source["api_base"]
    if reason == "cross_window":
        plan.failure = replace(plan.failure, message="resource id 'r0' occurs in multiple windows")
    if reason == "malformed":
        plan.failure = replace(plan.failure, window_id="missing")
    if reason == "committed":
        plan.windows["root.0"].passes = {1: directory.WindowPass({})}
        checkpoint["rows_processed"] += 4
    if reason == "small":
        plan.config = replace(plan.config, minimum_width=timedelta(days=1))
    if reason == "count":
        checkpoint["rows_processed"] -= 1
    if reason == "carrier":
        base = "https://example.org/fhir"
    if reason == "census":
        resume.census.failure = "count_changed"
    before = plan.to_dict()
    assert (
        directory.highmark.recover_first_pass(
            directory, base, "Practitioner", config, plan, resume.census, checkpoint["rows_processed"]
        )
        is None
    )
    assert plan.to_dict() == before


@pytest.mark.asyncio
@pytest.mark.parametrize("partial", [0, 2])
async def test_direct_retry_reopens_only_the_incomplete_first_pass(monkeypatch, tenant_source, partial):
    config, checkpoint = _checkpoint(tenant_source, partial=partial)
    original = deepcopy(checkpoint)
    counts_by_resource = {"Practitioner": 2, "LU:Practitioner:pass:1": 2, "LU:Practitioner:pass:2": 2}
    identity_by_field = {"failed_run_id": "original", "dataset_id": "dataset", "acquisition_root_run_id": "original"}
    assert await successor.partition_checkpoint_renewals(
        [checkpoint], identity_by_field, counts_by_resource, checkpoint["source_ids"], {"status": "failed"}
    ) == ([], [])
    with pytest.raises(GenericCandidateError, match="transition_partition_checkpoint_changed"):
        await successor.partition_checkpoint_renewals(
            [checkpoint], identity_by_field, counts_by_resource, checkpoint["source_ids"], {"status": "canceled"}
        )
    assert checkpoint == original
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_awaited_once()
    assert resume.rows_processed == save.await_args.kwargs["rows_processed"] == 4
    assert resume.pages_processed == 10
    assert resume.plan.status is directory.PlanStatus.ACQUIRING
    assert set(resume.plan.windows["root.1"].passes) == {1, 2}
    assert not resume.plan.windows["root.0"].passes
    assert resume.plan.windows["root.0"].count == 4
    assert not resume.plan.pending_count_windows()
    assert resume.census.leaf_sum["count_pre"] == 6
    resume.plan.record_pass("root.0", 1, _entries()[:3], complete=True)
    assert resume.plan.failure.code == "count_mismatch"


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["same_owner", "ancestor", "partial_page", "full", "underflow"])
async def test_incomplete_pass_requires_direct_retry_and_consistent_row_count(monkeypatch, tenant_source, reason):
    config, checkpoint = _checkpoint(tenant_source, partial=2)
    if reason in {"same_owner", "ancestor"}:
        checkpoint["owner_run_id"] = "retry" if reason == "same_owner" else "ancestor"
    else:
        checkpoint["rows_processed"] = {"partial_page": 5, "full": 8, "underflow": 2}[reason]
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_not_awaited()
    assert resume.plan.failure.code == "incomplete_window"


@pytest.mark.asyncio
async def test_reopened_window_still_requires_two_passes_and_post_census(
    monkeypatch, tenant_source, unit_source_factory
):
    config, checkpoint = _checkpoint(tenant_source, committed=False, partial=2)
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_awaited_once()
    assert resume.rows_processed == 0
    proofs_by_pass = {}
    outcome, staged, _written = await run_fetch(
        monkeypatch,
        tenant_source,
        _highmark_timeout_fetcher(tenant_source["api_base"], _entries(), 0, []),
        partition_resume=resume,
        fingerprints_by_window_and_pass=proofs_by_pass,
    )
    assert outcome.complete and outcome.error is None
    assert outcome.fetch_diagnostic["verified"] is True
    assert outcome.fetch_diagnostic["leaf_sum_census"]["count_post"] == 6
    assert set(staged) == {entry["id"] for entry in _entries()}
    assert set(proofs_by_pass) == {(leaf, number) for leaf in ("root.0", "root.1") for number in (1, 2)}


@pytest.mark.asyncio
async def test_singleton_can_retry_an_interrupted_read_but_cannot_split_a_duplicate(monkeypatch, tenant_source):
    config, checkpoint = _checkpoint(tenant_source, partial=0, first_count=1)
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_awaited_once()
    assert resume.rows_processed == 4
    assert resume.plan.status is directory.PlanStatus.ACQUIRING
    assert resume.plan.windows["root.0"].count == 1
    assert not resume.plan.windows["root.0"].passes
    assert resume.census.leaf_sum["count_pre"] == 3

    config, checkpoint = _checkpoint(tenant_source, first_count=1)
    checkpoint["rows_processed"] = 5
    resume, save = await _retry(monkeypatch, config, checkpoint)
    save.assert_not_awaited()
    assert resume.plan.failure.code == "duplicate_resource_id"
