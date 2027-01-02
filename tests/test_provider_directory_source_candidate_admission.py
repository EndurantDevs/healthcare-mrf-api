# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""A closed historical edition never hides a pending contender."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import provider_directory_source_candidate_admission as admission


def candidate(dataset_id="previous", status="validated"):
    return dict(
        dataset_id=dataset_id,
        endpoint_id="endpoint-a",
        acquisition_root_run_id="root-a",
        import_run_id="run-a",
        status=status,
        dataset_hash="a" * 64,
        resource_count=3,
        completion_proof_sha256="b" * 64,
        has_admission_receipt=True,
        retired_candidate=False,
        publication_metadata_json=None,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("result", [False, True, None, "true"])
async def test_only_original_factory_boolean_can_classify_completed_candidate(monkeypatch, result):
    verify = AsyncMock(return_value=result)
    publisher = SimpleNamespace(
        connection=object(), policy=object(), factory=SimpleNamespace(has_published_source_candidate=verify)
    )
    monkeypatch.setattr(admission, "current_source_storage_binding", lambda: object())
    monkeypatch.setattr(admission, "bound_publisher", lambda: publisher)
    if type(result) is bool:
        assert await admission._has_published_candidate(candidate()) is result
    else:
        with pytest.raises(RuntimeError, match="admission_changed"):
            await admission._has_published_candidate(candidate())
    assert verify.await_args.args == (publisher.connection, publisher.policy)
    assert set(verify.await_args.kwargs["candidate_by_field"]) == set(admission._CANDIDATE_FIELDS)


@pytest.mark.asyncio
async def test_changed_publisher_cannot_accept_a_historical_lookup(monkeypatch):
    publisher = SimpleNamespace(
        connection=object(),
        policy=object(),
        factory=SimpleNamespace(has_published_source_candidate=AsyncMock(return_value=True)),
    )
    monkeypatch.setattr(admission, "current_source_storage_binding", lambda: object())
    monkeypatch.setattr(admission, "bound_publisher", Mock(side_effect=[publisher, object()]))
    with pytest.raises(RuntimeError, match="admission_changed"):
        await admission._has_published_candidate(candidate())


@pytest.mark.asyncio
@pytest.mark.parametrize("binding", [None, object()])
async def test_legacy_or_unintegrated_factory_preserves_blocking_admission(monkeypatch, binding):
    monkeypatch.setattr(admission, "current_source_storage_binding", lambda: binding)
    monkeypatch.setattr(admission, "bound_publisher", lambda: SimpleNamespace(factory=object()))
    assert await admission._has_published_candidate(candidate()) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("next_state", [None, "validated", "acquiring", "incomplete"])
async def test_completed_candidate_is_skipped_but_next_pending_candidate_stays_locked(monkeypatch, next_state):
    previous = candidate()
    next_candidate = candidate("next", next_state) if next_state else None
    directory = SimpleNamespace(
        _private_verification_state_sql=lambda relation: relation,
        _pagination_checkpoint_row_mapping=lambda row: dict(row) if row else {},
        _is_private_candidate_blocking=lambda row: True,
        ENDPOINT_DATASET_VALIDATED="validated",
    )
    observations = []

    async def first(query, **params):
        observations.append(list(params["rejected_dataset_ids"]))
        return previous if len(observations) == 1 else next_candidate

    verify = AsyncMock(side_effect=lambda row: row["dataset_id"] == "previous")
    monkeypatch.setattr(admission, "_has_published_candidate", verify)
    selected = await admission.locked_private_verification_state(
        directory, SimpleNamespace(first=first), "private_header", {"include_twin_states": False}
    )
    assert observations == [[], ["previous"]]
    assert (selected.get("dataset_id") if selected else None) == ("next" if next_state else None)
    assert verify.await_count == (2 if next_state == "validated" else 1)


@pytest.mark.asyncio
async def test_twin_verification_never_uses_historical_closure(monkeypatch):
    directory = SimpleNamespace(
        _private_verification_state_sql=lambda relation: relation,
        _pagination_checkpoint_row_mapping=dict,
        _is_private_candidate_blocking=lambda row: True,
        ENDPOINT_DATASET_VALIDATED="validated",
    )
    verify = AsyncMock(return_value=True)
    monkeypatch.setattr(admission, "_has_published_candidate", verify)
    selected = await admission.locked_private_verification_state(
        directory, SimpleNamespace(first=AsyncMock(return_value=candidate())), "header", {"include_twin_states": True}
    )
    assert selected["dataset_id"] == "previous"
    verify.assert_not_awaited()


@pytest.mark.asyncio
async def test_disposed_candidate_flag_is_stripped_from_blocking_state(monkeypatch):
    row_by_field = {**candidate(), "disposed_candidate": False}
    directory = SimpleNamespace(
        _private_verification_state_sql=lambda relation: relation,
        _pagination_checkpoint_row_mapping=dict,
        _is_private_candidate_blocking=lambda item: True,
        ENDPOINT_DATASET_VALIDATED="validated",
    )
    monkeypatch.setattr(admission, "_has_published_candidate", AsyncMock(return_value=False))
    selected = await admission.locked_private_verification_state(
        directory, SimpleNamespace(first=AsyncMock(return_value=row_by_field)), "header", {"include_twin_states": False}
    )
    assert selected["dataset_id"] == "previous"
    assert "disposed_candidate" not in selected


@pytest.mark.asyncio
@pytest.mark.parametrize("is_published", [True, False])
async def test_record_candidate_handoff_allows_disposed_only_when_published(monkeypatch, is_published):
    from contextlib import asynccontextmanager

    from process import provider_directory_generic_source_completion as completion
    from process import provider_directory_generic_source_policy as source_policy
    from process import provider_directory_generic_source_storage as source_storage

    header = candidate("ds-disposed")
    connection = SimpleNamespace(fetchrow=AsyncMock(return_value=header))
    publisher = SimpleNamespace(connection=connection, policy=SimpleNamespace(schema="source_schema"))

    @asynccontextmanager
    async def noop_tx(*_args, **_kwargs):
        yield publisher

    monkeypatch.setattr(
        source_policy, "_FACTORY", SimpleNamespace(get=lambda: SimpleNamespace(storage_binding=object()))
    )
    monkeypatch.setattr(source_policy, "source_transaction", noop_tx)
    monkeypatch.setattr(completion, "source_owner_transaction", noop_tx)
    monkeypatch.setattr(source_storage, "candidate_identity", lambda *_args: {"dataset_id": "ds-disposed"})
    monkeypatch.setattr(source_storage, "_locked", AsyncMock(return_value={"phase": "disposed"}))
    monkeypatch.setattr(admission, "_has_published_candidate", AsyncMock(return_value=is_published))
    prepare = AsyncMock()
    monkeypatch.setattr(completion, "prepare_generic_source_handoff", prepare)
    handoffs_by_dataset = {}
    cand = SimpleNamespace(dataset_id="ds-disposed")
    directory = SimpleNamespace(db=object())

    if is_published:
        await completion.record_candidate_handoff(directory, cand, handoffs_by_dataset)
        assert handoffs_by_dataset == {}
    else:
        with pytest.raises(Exception, match="handoff_missing"):
            await completion.record_candidate_handoff(directory, cand, handoffs_by_dataset)
    prepare.assert_not_awaited()


@pytest.mark.parametrize(("disposed", "expected_blocking"), [(True, False), (False, True)])
def test_private_verification_treats_disposed_candidate_as_non_blocking(disposed, expected_blocking):
    import importlib

    directory = importlib.import_module("process.provider_directory_fhir")
    sql = directory._private_verification_state_sql("private_header")
    assert "AS disposed_candidate" in sql
    state_by_field = {**candidate(), "disposed_candidate": disposed}
    assert directory._is_private_candidate_blocking(state_by_field) is expected_blocking


@pytest.mark.parametrize(
    ("factory", "expected"),
    [
        (None, False),
        (SimpleNamespace(storage_binding=None), False),
        (SimpleNamespace(storage_binding=object()), True),
    ],
)
def test_is_isolated_source_acquisition_checks_storage_binding(monkeypatch, factory, expected):
    from process import provider_directory_generic_source_policy as source_policy

    monkeypatch.setattr(source_policy, "_FACTORY", SimpleNamespace(get=lambda: factory))
    assert source_policy.is_isolated_source_acquisition() is expected


@pytest.mark.asyncio
@pytest.mark.parametrize("has_isolated_binding", [True, False])
async def test_post_import_followups_skip_only_isolated_source_acquisitions(monkeypatch, has_isolated_binding):
    import importlib

    from process import provider_directory_generic_source_policy as source_policy
    from process.importers.provider_directory.orchestration import run_import_stage

    directory = importlib.import_module("process.provider_directory_fhir")
    factory = SimpleNamespace(storage_binding=object() if has_isolated_binding else None)
    monkeypatch.setattr(source_policy, "_FACTORY", SimpleNamespace(get=lambda: factory))
    profile_lookup = AsyncMock(return_value={"status": "required", "kind": "profile"})
    dataset_lookup = AsyncMock(return_value={"status": "required", "kind": "dataset"})
    record_timestamp = AsyncMock()
    monkeypatch.setattr(directory, "_source_local_profile_followup_if_current", profile_lookup)
    monkeypatch.setattr(directory, "_source_local_dataset_followup_if_current", dataset_lookup)
    monkeypatch.setattr(directory, "_has_dataset_publication_followup_trigger", lambda *_args: True)
    monkeypatch.setattr(
        directory,
        "incremental_baseline",
        SimpleNamespace(
            apply_run_update_check_metrics=lambda *_args, **_kwargs: None,
            record_source_update_check_timestamp=record_timestamp,
        ),
    )
    config = SimpleNamespace(
        requested_source_ids=["src_a"],
        is_force_reimport=False,
        run_id="run_" + "a" * 32,
        pagination_root_run_id="run_" + "b" * 32,
        task={},
    )
    metrics_by_key = {"source_candidate_handoffs": {}}
    await run_import_stage._run_post_import_followups(
        {"context": {}},
        config,
        [{"source_id": "src_a"}],
        metrics_by_key,
    )
    record_timestamp.assert_awaited_once()
    if has_isolated_binding:
        profile_lookup.assert_not_awaited()
        dataset_lookup.assert_not_awaited()
        assert "profile_followup" not in metrics_by_key
    else:
        profile_lookup.assert_awaited_once()
        dataset_lookup.assert_awaited_once()
        assert metrics_by_key["profile_followup"] == {"status": "required", "kind": "profile"}
