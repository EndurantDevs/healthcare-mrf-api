# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Admission concurrency tests for Provider Directory overlay rekey and compaction."""

from __future__ import annotations

import pytest

from api import control_imports


def _rekey_params(artifact_target: str = "address_overlay_rekey") -> dict[str, object]:
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": artifact_target,
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
    }


def _acquisition_params(source_id: str, endpoint: str) -> dict[str, object]:
    return {
        "import_resources": True,
        "publish_artifacts": False,
        "publish_after_acquisition": False,
        "publish_corroboration": False,
        "stale_cleanup": False,
        "source_concurrency": 1,
        "source_ids": [source_id],
        "provider_directory_endpoint_scope": endpoint,
    }


def _scoped_overlay_params(source_id: str) -> dict[str, object]:
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "address_overlay",
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
        "source_ids": [source_id],
    }


def _relation_artifact_params(source_id: str) -> dict[str, object]:
    return {
        "publish_artifacts_only": True,
        "publish_artifacts_targets": "network_catalog",
        "publish_corroboration": False,
        "probe": False,
        "import_resources": False,
        "source_ids": [source_id],
    }


def _active_run(run_id: str, params_by_key: dict[str, object]) -> dict[str, object]:
    return {"run_id": run_id, "params": params_by_key}


@pytest.mark.parametrize("artifact_target", ["address_overlay_rekey", "address_overlay_compact"])
def test_ordinary_overlay_rekey_classified_as_scoped_artifact(artifact_target: str) -> None:
    """Closed overlay rekey and compact requests use scoped-artifact concurrency."""
    operation = control_imports._provider_directory_operation(_rekey_params(artifact_target))

    assert operation == (control_imports._PROVIDER_DIRECTORY_SCOPED_ARTIFACT, frozenset(), None)


@pytest.mark.parametrize(
    "override_by_key",
    [
        {"unexpected_flag": True},
        {"publish_corroboration": True},
        {"test_mode": True},
        {"import_resources": True},
    ],
)
def test_malformed_overlay_rekey_fails_closed_as_exclusive(override_by_key: dict[str, object]) -> None:
    """Extra or invalid fields on an overlay rekey request remain exclusive."""
    malformed_by_key = {**_rekey_params(), **override_by_key}

    assert control_imports._provider_directory_operation(malformed_by_key) == (
        control_imports._PROVIDER_DIRECTORY_EXCLUSIVE,
        frozenset(),
        None,
    )


@pytest.mark.parametrize("artifact_target", ["address_overlay_rekey", "address_overlay_compact"])
def test_overlay_rekey_runs_concurrently_with_acquisitions(artifact_target: str) -> None:
    """Overlay rekey/compact runs alongside FHIR source acquisitions without deadlocking."""
    rekey_params = _rekey_params(artifact_target)
    acquisition_params = _acquisition_params("source-a", "https://example.test/fhir")

    assert (
        control_imports._provider_directory_blocking_run(rekey_params, [_active_run("run_acq", acquisition_params)])
        is None
    )
    assert (
        control_imports._provider_directory_blocking_run(acquisition_params, [_active_run("run_rekey", rekey_params)])
        is None
    )


@pytest.mark.parametrize("artifact_target", ["address_overlay_rekey", "address_overlay_compact"])
def test_overlay_rekey_serializes_with_artifact_and_exclusive_runs(artifact_target: str) -> None:
    """Overlay rekey/compact still blocks concurrent artifact, relation, and exclusive runs."""
    rekey_params = _rekey_params(artifact_target)
    active_rekey = _active_run("run_rekey", rekey_params)
    active_overlay = _active_run("run_overlay", _scoped_overlay_params("source-a"))
    active_relation = _active_run("run_rel", _relation_artifact_params("source-a"))
    active_exclusive = _active_run("run_excl", {"publish_artifacts_only": True})

    for conflicting_run in (active_rekey, active_overlay, active_relation, active_exclusive):
        assert control_imports._provider_directory_blocking_run(rekey_params, [conflicting_run]) == conflicting_run
    assert control_imports._provider_directory_blocking_run(_scoped_overlay_params("source-b"), [active_rekey]) == (
        active_rekey
    )
    assert control_imports._provider_directory_blocking_run(_relation_artifact_params("source-b"), [active_rekey]) == (
        active_rekey
    )
