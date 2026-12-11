"""Artifact-only Provider Directory publication follow-up tests."""

import importlib
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_generic_source_artifacts as source_artifacts
from process import provider_directory_published_replacement_followup as replacement_followup
from process.provider_directory_rooted_graph_source_contract import PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID
from process.uhc_flex_practitioner_contract import UHC_FLEX_PRACTITIONER_SOURCE_ID

importer = importlib.import_module("process.provider_directory_fhir")


def _overlay_followup_params():
    """Match the existing source-scoped followup, including exact publication markers."""
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "address_overlay",
        "source_ids": ["source-current"],
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
        "provider_directory_dataset_followup_version": 1,
        "provider_directory_dataset_followup_stage": "address_overlay",
        "provider_directory_dataset_followup_source_id": "source-current",
        "provider_directory_dataset_followup_endpoint_id": "endpoint-current",
        "provider_directory_dataset_followup_dataset_id": "dataset-current",
        "provider_directory_dataset_followup_dataset_hash": "a" * 64,
        "provider_directory_dataset_followup_parent_run_id": "run-root",
        "provider_directory_dataset_followup_attempt": 1,
    }


def _rooted_overlay_followup_params():
    return {
        **_overlay_followup_params(),
        "source_ids": [PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID],
        "provider_directory_dataset_followup_source_id": PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
        "provider_directory_dataset_followup_dataset_id": "pdrgpd_" + "a" * 48,
    }


@pytest.fixture
def overlay_entry(monkeypatch):
    """Keep real task parsing, preflight and fences; stop at the staging boundary."""
    dataset = importer.ProviderDirectoryArtifactDataset(
        "source-current",
        "endpoint-current",
        "dataset-current",
        "run-root",
        dataset_hash="a" * 64,
    )
    fence = importer.ProviderDirectoryArtifactDatasetFence((dataset,))
    resolve_fence = AsyncMock(return_value=fence)
    relation_builder = AsyncMock()
    bundle_publisher = AsyncMock(return_value={"address_overlay": {"published": True}})
    monkeypatch.setattr(importer, "ensure_database", AsyncMock())
    monkeypatch.setattr(importer, "_raise_if_resource_import_cancelled", AsyncMock())
    monkeypatch.setattr(importer.db, "all", AsyncMock(return_value=[]))
    monkeypatch.setattr(importer.db, "status", AsyncMock(side_effect=AssertionError("unexpected write")))
    monkeypatch.setattr(importer, "_resolve_provider_directory_artifact_datasets", resolve_fence)
    monkeypatch.setattr(importer, "_publish_current_dataset_relation_artifacts", relation_builder)
    monkeypatch.setattr(importer, "_publish_artifact_bundle_from_fence", bundle_publisher)
    monkeypatch.setattr(source_artifacts, "replay_published_replacement", AsyncMock(return_value=None))
    monkeypatch.setattr(replacement_followup, "_has_valid_incumbent", AsyncMock(return_value=False))
    return SimpleNamespace(
        context={"control_run_id": "run-overlay", "context": {}},
        dataset=dataset,
        fence=fence,
        resolve_fence=resolve_fence,
        relation_builder=relation_builder,
        bundle_publisher=bundle_publisher,
    )


@pytest.mark.asyncio
async def test_overlay_followup_uses_publication_fence_without_acquisition_preflight(overlay_entry):
    """The ordinary entry accepts lifecycle fields without granting acquisition readiness."""
    task_by_name = {**_overlay_followup_params(), "test_mode": False, "run_id": "run-overlay"}
    assert not source_artifacts.source.is_source_storage_required()
    metrics = await importer.process_data(overlay_entry.context, task_by_name)
    assert metrics["address_overlay"]["published"] is True
    assert "provider_directory_tables_ready" not in overlay_entry.context["context"]
    importer.db.all.assert_not_awaited()
    importer.db.status.assert_not_awaited()
    overlay_entry.bundle_publisher.assert_awaited_once()
    passed_fence, request = overlay_entry.bundle_publisher.await_args.args
    assert passed_fence is overlay_entry.fence
    assert request.metrics["provider_directory_dataset_followup_dataset_id"] == "dataset-current"


@pytest.mark.asyncio
@pytest.mark.parametrize("stale", [None, "source_id", "endpoint_id", "dataset_id", "dataset_hash", "parent_run_id"])
async def test_rooted_overlay_followup_keeps_exact_current_publication(overlay_entry, stale):
    task = _rooted_overlay_followup_params()
    selected = replace(
        overlay_entry.dataset,
        source_id=PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
        dataset_id=task["provider_directory_dataset_followup_dataset_id"],
    )
    overlay_entry.resolve_fence.return_value = importer.ProviderDirectoryArtifactDatasetFence((selected,))
    if stale is not None:
        task["provider_directory_dataset_followup_" + stale] = (
            "b" * 64 if stale == "dataset_hash" else ("pdrgpd_" + "b" * 48 if stale == "dataset_id" else "changed")
        )
        if stale == "source_id":
            task["source_ids"] = [task["provider_directory_dataset_followup_source_id"]]
        with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="overlay_followup_selection_changed"):
            await importer.process_data(overlay_entry.context, task)
        overlay_entry.relation_builder.assert_not_awaited()
        overlay_entry.bundle_publisher.assert_not_awaited()
        return
    metrics = await importer.process_data(overlay_entry.context, task)
    assert metrics["address_overlay"]["published"] is True
    overlay_entry.bundle_publisher.assert_awaited_once()
    importer.db.all.assert_not_awaited()
    importer.db.status.assert_not_awaited()


@pytest.mark.parametrize("dataset_id", ["pdrgpd_" + "a" * 48, "pdufpd_" + "a" * 48, "dataset-current"])
def test_rooted_overlay_scratch_admission_requires_the_supported_dataset(overlay_entry, dataset_id):
    selected = replace(
        overlay_entry.dataset,
        source_id=PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
        dataset_id=dataset_id,
    )
    fence = importer.ProviderDirectoryArtifactDatasetFence((selected,))
    request = SimpleNamespace(publish_artifacts_targets={"address_overlay"}, publish_corroboration=False)
    if dataset_id.startswith("pdrgpd_"):
        source_artifacts._require_published_overlay(importer, fence, request)
    else:
        with pytest.raises(RuntimeError, match="rest_artifact_published_overlay_required"):
            source_artifacts._require_published_overlay(importer, fence, request)


@pytest.mark.asyncio
async def test_rooted_overlay_retains_the_profile_readiness_fence(monkeypatch, overlay_entry):
    selected = replace(
        overlay_entry.dataset,
        source_id=PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
        dataset_id="pdrgpd_" + "a" * 48,
    )
    fence = importer.ProviderDirectoryArtifactDatasetFence((selected,))
    loader = AsyncMock(return_value=None)
    monkeypatch.setattr(importer, "load_uhc_flex_profile_dataset_readiness", loader)
    directory = SimpleNamespace(
        _artifact_fence_dataset_rows=AsyncMock(return_value=[]),
        _artifact_eligible_validated_ids=AsyncMock(return_value={}),
        _assert_locked_artifact_fence_datasets=lambda *_args: None,
        _assert_reviewed_activation_ready=AsyncMock(),
        _assert_uhc_flex_profile_fence_ready=importer._assert_uhc_flex_profile_fence_ready,
    )
    executor = object()
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="dataset_scoped_readiness_changed"):
        await source_artifacts._verify_header(directory, fence, executor, for_update=True)
    loader.assert_awaited_once_with(selected.source_id, selected.dataset_id, database=executor)


@pytest.mark.asyncio
async def test_rooted_overlay_admission_does_not_grant_a_replacement_seal(overlay_entry):
    task = _rooted_overlay_followup_params()
    selected = replace(
        overlay_entry.dataset,
        source_id=PROVIDER_DIRECTORY_ROOTED_GRAPH_SOURCE_ID,
        dataset_id=task["provider_directory_dataset_followup_dataset_id"],
        generic_admission_sealed=False,
    )
    overlay_entry.resolve_fence.return_value = importer.ProviderDirectoryArtifactDatasetFence((selected,))
    pin = source_artifacts.replacement._descriptor_fields(importer, task)
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="replacement_descriptor_stale"):
        await source_artifacts.replacement._resolve_publication(importer, pin)
    importer.db.status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["source_id", "endpoint_id", "dataset_id", "dataset_hash", "parent_run_id"])
async def test_overlay_followup_rejects_stale_pin(overlay_entry, field):
    """All publication identities must match before any relation or artifact work."""
    task_by_name = _overlay_followup_params()
    task_by_name["provider_directory_dataset_followup_" + field] = "b" * 64 if field == "dataset_hash" else "changed"
    if field == "source_id":
        task_by_name["source_ids"] = ["changed"]
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="overlay_followup_selection_changed"):
        await importer.process_data(overlay_entry.context, task_by_name)
    overlay_entry.relation_builder.assert_not_awaited()
    overlay_entry.bundle_publisher.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed_fields",
    [
        {"status": "validated"},
        {"is_current": False},
        {"promote_on_cutover": True},
        {"serving_endpoint_id": "changed"},
    ],
)
async def test_overlay_followup_requires_published_current(overlay_entry, changed_fields):
    """An overlay can never promote a candidate or reuse a superseded selection."""
    changed_dataset = replace(overlay_entry.dataset, **changed_fields)
    overlay_entry.resolve_fence.return_value = importer.ProviderDirectoryArtifactDatasetFence((changed_dataset,))
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="overlay_followup_selection_changed"):
        await importer.process_data(overlay_entry.context, _overlay_followup_params())
    overlay_entry.relation_builder.assert_not_awaited()
    overlay_entry.bundle_publisher.assert_not_awaited()


@pytest.mark.asyncio
async def test_overlay_followup_missing_layout_refuses(overlay_entry):
    """Ordinary overlays never repair missing canonical layout at runtime."""
    overlay_entry.resolve_fence.side_effect = RuntimeError("missing column")
    with pytest.raises(RuntimeError, match="missing column"):
        await importer.process_data(overlay_entry.context, _overlay_followup_params())
    overlay_entry.resolve_fence.assert_awaited_once()
    overlay_entry.relation_builder.assert_not_awaited()
    overlay_entry.bundle_publisher.assert_not_awaited()
    importer.db.status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", [None, "validated_publication", " address_overlay"])
async def test_overlay_marker_fallback_requires_source(overlay_entry, stage):
    """Unrecognized stages cannot acquire the ordinary read-only preflight exemption."""
    task_by_name = _overlay_followup_params()
    task_by_name["provider_directory_dataset_followup_stage"] = stage
    with pytest.raises(ValueError, match="publisher_connection_required"):
        await importer.process_data(overlay_entry.context, task_by_name)
    importer.db.all.assert_not_awaited()
    overlay_entry.resolve_fence.assert_not_awaited()


@pytest.mark.asyncio
async def test_overlay_selection_refresh_remains_fenced(overlay_entry):
    """A valid initial marker does not permit a changed selection after relation checks."""
    replacement = replace(overlay_entry.dataset, dataset_id="replacement")
    overlay_entry.resolve_fence.side_effect = [
        overlay_entry.fence,
        importer.ProviderDirectoryArtifactDatasetFence((replacement,)),
    ]
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="artifact_dataset_selection_changed"):
        await importer.process_data(overlay_entry.context, _overlay_followup_params())
    overlay_entry.relation_builder.assert_awaited_once()
    overlay_entry.bundle_publisher.assert_not_awaited()


@pytest.mark.parametrize(
    "changed_fields",
    [
        {"import_resources": True},
        {"publish_artifacts_only": 1},
        {"probe": 0},
        {"test_mode": True},
        {"provider_directory_dataset_followup_version": True},
        {"provider_directory_dataset_followup_attempt": True},
        {"provider_directory_dataset_followup_dataset_hash": "bad"},
        {"provider_directory_dataset_followup_endpoint_id": " "},
        {"publish_targets": "profile"},
        {"validated_publication_candidate": {}},
        {"full_refresh": False},
        {"cms_npd_retained_release_id": "release"},
        {"provider_directory_serving_generation": "generation"},
        {"source_ids": ["other"]},
        {"run_id": " "},
    ],
)
@pytest.mark.parametrize("rooted", [False, True])
def test_overlay_followup_refuses_parameter_mixing(changed_fields, rooted):
    """Only the exact overlay contract may use ordinary canonical preflight."""
    task = _rooted_overlay_followup_params() if rooted else _overlay_followup_params()
    with pytest.raises(RuntimeError, match="ordinary_overlay_request_invalid"):
        source_artifacts.ordinary_overlay_followup(importer, {**task, **changed_fields})


@pytest.mark.parametrize(
    "source_id", ["cms-npd", importer.UHC_RETAINED_SOURCE_ID, UHC_FLEX_PRACTITIONER_SOURCE_ID, "specialized-source"]
)
def test_overlay_followup_excludes_specialized_sources(monkeypatch, source_id):
    """Dedicated source lanes retain their existing admission paths."""
    original = importer.is_uhc_flex_profile_source
    monkeypatch.setattr(
        importer,
        "is_uhc_flex_profile_source",
        lambda identifier: identifier == "specialized-source" or original(identifier),
    )
    task_by_name = _overlay_followup_params()
    task_by_name.update(source_ids=[source_id], provider_directory_dataset_followup_source_id=source_id)
    with pytest.raises(RuntimeError, match="ordinary_overlay_request_invalid"):
        source_artifacts.ordinary_overlay_followup(importer, task_by_name)
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="replacement_descriptor_invalid"):
        source_artifacts.replacement._descriptor_fields(importer, task_by_name)


@pytest.mark.parametrize("dataset_id", ["pdufpd_" + "a" * 48, "dataset-current"])
def test_rooted_overlay_followup_rejects_another_dataset_variant(dataset_id):
    task = _rooted_overlay_followup_params()
    task["provider_directory_dataset_followup_dataset_id"] = dataset_id
    with pytest.raises(RuntimeError, match="ordinary_overlay_request_invalid"):
        source_artifacts.ordinary_overlay_followup(importer, task)
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="replacement_descriptor_invalid"):
        source_artifacts.replacement._descriptor_fields(importer, task)


@pytest.mark.asyncio
async def test_full_artifact_publication_emits_dataset_followup(monkeypatch):
    monkeypatch.setattr(importer, "ensure_database", AsyncMock())
    monkeypatch.setattr(importer, "_ensure_provider_directory_tables", AsyncMock())
    monkeypatch.setattr(
        importer,
        "_publish_provider_directory_dataset_artifacts",
        AsyncMock(
            return_value={
                "publish_artifacts": True,
                "publish_artifacts_only": True,
                "source_ids": ["source-current"],
                "artifact_dataset_ids": ["dataset-current"],
            }
        ),
    )
    followup = importer._provider_directory_dataset_followup(
        source_id="source-current",
        endpoint_id="endpoint-current",
        dataset_id="dataset-current",
        dataset_hash="a" * 64,
        parent_run_id="run-root",
    )
    resolve_followup = AsyncMock(return_value=followup)
    monkeypatch.setattr(
        importer,
        "_source_local_dataset_followup_if_current",
        resolve_followup,
    )

    metrics = await importer.process_data(
        {"context": {}},
        {
            "run_id": "run-publish",
            "publish_artifacts_only": True,
            "source_ids": ["source-current"],
            "probe": False,
            "import_resources": False,
            "publish_artifacts": False,
            "publish_corroboration": False,
        },
    )

    assert metrics["dataset_followup"] == followup
    resolve_followup.assert_awaited_once_with(
        source_ids=["source-current"],
        expected_acquisition_root_run_id=None,
    )


@pytest.mark.asyncio
async def test_overlay_only_followup_does_not_emit_another_descriptor(
    monkeypatch,
):
    monkeypatch.setattr(importer, "ensure_database", AsyncMock())
    monkeypatch.setattr(importer, "_ensure_provider_directory_tables", AsyncMock())
    monkeypatch.setattr(
        importer,
        "_publish_provider_directory_dataset_artifacts",
        AsyncMock(return_value={"address_overlay": {"published": True}}),
    )
    resolve_followup = AsyncMock()
    monkeypatch.setattr(
        importer,
        "_source_local_dataset_followup_if_current",
        resolve_followup,
    )

    metrics = await importer.process_data(
        {"context": {}},
        {
            "run_id": "run-overlay",
            "publish_artifacts_only": True,
            "publish_artifacts_targets": "address_overlay",
            "source_ids": ["source-current"],
            "probe": False,
            "import_resources": False,
            "publish_artifacts": False,
            "publish_corroboration": False,
        },
    )

    assert "dataset_followup" not in metrics
    resolve_followup.assert_not_awaited()


@pytest.mark.asyncio
async def test_full_artifact_publication_requires_current_descriptor(monkeypatch):
    monkeypatch.setattr(importer, "ensure_database", AsyncMock())
    monkeypatch.setattr(importer, "_ensure_provider_directory_tables", AsyncMock())
    monkeypatch.setattr(
        importer,
        "_publish_provider_directory_dataset_artifacts",
        AsyncMock(return_value={"publish_artifacts_only": True}),
    )
    monkeypatch.setattr(
        importer,
        "_source_local_dataset_followup_if_current",
        AsyncMock(return_value=None),
    )

    with pytest.raises(
        RuntimeError,
        match="provider_directory_dataset_followup_current_dataset_missing",
    ):
        await importer.process_data(
            {"context": {}},
            {
                "publish_artifacts_only": True,
                "source_ids": ["source-current"],
                "probe": False,
                "import_resources": False,
                "publish_artifacts": False,
                "publish_corroboration": False,
            },
        )


def _batch_publications(*source_ids, **extra_fields):
    return [
        {
            "source_id": source_id,
            "endpoint_id": "endpoint-" + source_id,
            "dataset_id": "dataset-" + source_id,
            "dataset_hash": "a" * 64,
            "parent_run_id": "run-" + source_id,
            **extra_fields,
        }
        for source_id in source_ids
    ]


def _batch_markers(stage, publications):
    prefix = "provider_directory_dataset_followup_"
    return {
        prefix + "version": 1,
        prefix + "stage": stage,
        prefix + "attempt": 1,
        prefix + "publications": publications,
    }


def _batch_overlay_params(publications):
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "address_overlay",
        "source_ids": [publication["source_id"] for publication in publications],
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
        **_batch_markers("address_overlay", publications),
    }


def test_overlay_batch_keeps_its_markers_for_the_run_metrics():
    """The result of a shared run names every publication it covered."""
    publications = _batch_publications("source-a", "source-b")
    markers = source_artifacts.ordinary_overlay_followup(importer, _batch_overlay_params(publications))
    assert markers == _batch_markers("address_overlay", publications)


@pytest.mark.parametrize(
    "changed_fields",
    [
        {"provider_directory_dataset_followup_publications": _batch_publications("source-a")},
        {"provider_directory_dataset_followup_publications": _batch_publications("source-b", "source-a")},
        {"provider_directory_dataset_followup_publications": _batch_publications("source-a", "source-a")},
        {"provider_directory_dataset_followup_publications": _batch_publications("source-a", "source-b", extra="x")},
        {"provider_directory_dataset_followup_source_id": "source-a"},
        {"provider_directory_dataset_followup_attempt": 0},
        {"source_ids": ["source-a"]},
    ],
)
def test_overlay_batch_refuses_any_other_request_shape(changed_fields):
    """A batch is sorted, unique, larger than one and never mixed with the single-source markers."""
    task_by_name = {**_batch_overlay_params(_batch_publications("source-a", "source-b")), **changed_fields}
    with pytest.raises(RuntimeError, match="followup_batch_invalid|ordinary_overlay_request_invalid"):
        source_artifacts.ordinary_overlay_followup(importer, task_by_name)


@pytest.mark.parametrize("damage", [None, "missing", "moved", "unpublished", "catalog_stored"])
def test_overlay_batch_fence_requires_every_publication(damage):
    """One source that moved on, or that is not stored in its own edition, stops the shared run."""
    publications = _batch_publications("source-a", "source-b")
    datasets = [
        importer.ProviderDirectoryArtifactDataset(
            publication["source_id"],
            publication["endpoint_id"],
            publication["dataset_id"],
            publication["parent_run_id"],
            dataset_hash=publication["dataset_hash"],
            storage_schema="edition_" + publication["source_id"][-1],
        )
        for publication in publications
    ]
    if damage == "missing":
        datasets.pop()
    elif damage is not None:
        changed_fields = {
            "moved": {"dataset_id": "dataset-newer"},
            "unpublished": {"status": "validated"},
            "catalog_stored": {"storage_schema": None},
        }[damage]
        datasets[1] = replace(datasets[1], **changed_fields)
    fence = importer.ProviderDirectoryArtifactDatasetFence(tuple(datasets))
    metrics = _batch_markers("address_overlay", publications)
    if damage is None:
        source_artifacts.require_overlay_followup_fence(importer, fence, metrics)
        return
    with pytest.raises(importer.ProviderDirectoryArtifactBuildStale, match="selection_changed"):
        source_artifacts.require_overlay_followup_fence(importer, fence, metrics)


def test_address_batch_requires_exactly_its_publications_sources():
    """The shared refresh reads the current overlay of exactly the listed sources."""
    publications = _batch_publications("source-a", "source-b", overlay_run_id="run-overlay")
    task_by_name = _batch_markers("entity_address_unified", publications)
    source_ids = ["source-a", "source-b"]
    assert source_artifacts.address_batch_publications({}, source_ids, None, "latest-run") == []
    assert source_artifacts.address_batch_publications(task_by_name, source_ids, None, "latest-run") == publications
    for changed_arguments in (
        (["source-a"], None, "latest-run"),
        (source_ids, "run-root", "latest-run"),
        (source_ids, None, "all"),
    ):
        with pytest.raises(ValueError, match="exactly its publications' sources"):
            source_artifacts.address_batch_publications(task_by_name, *changed_arguments)
    with pytest.raises(ValueError, match="exactly its publications' sources"):
        source_artifacts.address_batch_publications(
            {**task_by_name, "provider_directory_dataset_id": "dataset-source-a"}, source_ids, None, "latest-run"
        )
