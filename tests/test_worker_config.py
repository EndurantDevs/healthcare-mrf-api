# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and launcher integration tests for the unified mounted worker config."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import (
    control_workers,
    provider_directory_source_publication,
    provider_directory_source_worker,
    ptg_wave_kubernetes_config,
    worker_config,
    worker_job_matching,
)
from process import provider_directory_generic_source_storage as generic_storage
from process.control_lifecycle import _terminal_metrics_from_result
from process.ptg_parts import ptg2_shared_blocks, ptg2_v4_snapshot_maps

RUN_ID = "run_" + "a" * 32
ACQUISITION_IMAGE = "registry.example/source-worker@sha256:" + "1" * 64
PUBLICATION_IMAGE = "registry.example/source-publisher@sha256:" + "2" * 64
LEGACY_ENV_NAMES = (
    "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_FILE",
    "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON",
    "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_2",
    "HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_10",
    "HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON",
    "HLTHPRT_WORKER_JOB_RESOURCE_PROFILES_JSON",
    "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON",
    "HLTHPRT_PROVIDER_DIRECTORY_SOURCE_PUBLICATION_ROUTES_JSON",
)


def _clear_worker_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(worker_config.WORKER_CONFIG_FILE_ENV, raising=False)
    for env_name in LEGACY_ENV_NAMES:
        monkeypatch.delenv(env_name, raising=False)


def _write_config(tmp_path: Path, document_by_key: dict[str, object], name: str = "worker-config.json") -> Path:
    config_path = tmp_path / name
    config_path.write_text(json.dumps(document_by_key), encoding="utf-8")
    return config_path


def _sample_acquisition_route(*, root_run_id: str | None = RUN_ID) -> dict[str, object]:
    return {
        "root_run_id": root_run_id,
        "source_id": "example-source",
        "endpoint_scope": "https://example.test/fhir",
        "image": ACQUISITION_IMAGE,
        "secret_name": "synthetic-source-secret",
    }


def _sample_publication_route() -> dict[str, object]:
    return {
        "root_run_id": RUN_ID,
        "source_id": "example-source",
        "endpoint_scope": "https://example.test/fhir",
        "image": PUBLICATION_IMAGE,
        "secret_name": "synthetic-publisher-secret",
    }


def _fhir_source_selection() -> dict[str, object]:
    return {
        "workerClasses": ["process.ProviderDirectoryFHIR"],
        "purposes": [provider_directory_source_worker.PURPOSE],
        "importers": [provider_directory_source_worker._IMPORTER],
    }


def _sample_secret_env_selectors() -> list[dict[str, object]]:
    selection_by_field = _fhir_source_selection()
    return [
        {"name": "SHARED_STATUS_TOKEN", "secretName": "runtime-secret", "key": "status-token"},
        {
            "name": "PTG_WAVE_TOKEN",
            "secret_name": "wave-secret",
            "key": "wave-token",
            "workerClasses": [ptg_wave_kubernetes_config.PTG_WAVE_WORKER_CLASS],
            "optional": True,
        },
        {**selection_by_field, "name": "PUBLISHER_DSN", "secretName": "synthetic-source-secret", "key": "dsn"},
        {**selection_by_field, "name": "PUBLISHER_DSN", "secretName": "synthetic-publisher-secret", "key": "dsn"},
    ]


def _sample_secret_volume_mounts() -> list[dict[str, object]]:
    selection_by_field = _fhir_source_selection()
    return [
        {
            "name": "wave-certs",
            "secret_name": "wave-cert-secret",
            "mount_path": "/etc/wave-certs",
            "workerClasses": [ptg_wave_kubernetes_config.PTG_WAVE_WORKER_CLASS],
            "readOnly": True,
        },
        {
            **selection_by_field,
            "name": "synthetic-source-secret",
            "secretName": "synthetic-source-secret",
            "mountPath": "/etc/source-policy",
            "readOnly": True,
        },
        {
            **selection_by_field,
            "name": "synthetic-publisher-secret",
            "secretName": "synthetic-publisher-secret",
            "mountPath": "/etc/source-policy",
            "readOnly": True,
        },
    ]


def _full_worker_config_document() -> dict[str, object]:
    return {
        "version": 1,
        "secret_env_selectors": _sample_secret_env_selectors(),
        "secret_volume_mounts": _sample_secret_volume_mounts(),
        "resource_profiles": {
            ptg_wave_kubernetes_config.PTG_WAVE_WORKER_CLASS: {
                "requests": {"cpu": 1, "memory": "2Gi"},
                "limits": {"cpu": "2", "memory": "8Gi"},
            },
            "arq:ClaimsPricing": {"limits": {"memory": "4Gi"}},
        },
        "source_worker_routes": [
            _sample_acquisition_route(root_run_id=None),
            _sample_acquisition_route(root_run_id=RUN_ID),
        ],
        "source_publication_routes": [_sample_publication_route()],
    }


def _sample_handoff_document() -> dict[str, object]:
    table_names = sorted(set(generic_storage.RELATIONS) | set(generic_storage.HANDOFF_CONTROL_ROOTS))
    tables_by_root = {
        root_name: {
            "name": "pdgs_" + "c" * 32 + "_" + generic_storage._SUFFIXES[root_name],
            "oid": index + 100,
            "owner": 10,
            "layout_sha256": "d" * 64,
        }
        for index, root_name in enumerate(table_names)
    }
    return {
        "contract": generic_storage.ISOLATED_CONTRACT,
        "identity": {
            "dataset_id": "dataset",
            "endpoint_id": "endpoint",
            "acquisition_root_run_id": RUN_ID,
            "metadata": {"source_ids": ["example-source"]},
        },
        "phase": "ready_for_freeze",
        "ordinal": 1,
        "resets": {},
        "tables": tables_by_root,
        "auxiliary": None,
        "relationship_sha256": None,
        "storage": {
            "catalog_schema": "mrf",
            "storage_schema": "synthetic_source",
            "database_oid": 1,
            "catalog_schema_oid": 2,
            "storage_schema_oid": 3,
            "owner_oid": 10,
            "namespace_owner_oid": 11,
            "enrollment_sha256": "e" * 64,
            "producer": ["a" * 40, "sha256:" + "a" * 64],
        },
        "admission": {
            "dataset_hash": "f" * 64,
            "resource_count": 1,
            "previous_dataset_id": None,
            "completion_proof_required_version": None,
            "completion_proof_sha256": None,
            "content_proof_admission_sha256": "c" * 64,
        },
    }


def _recorded_completed_run() -> dict[str, object]:
    handoff_by_field = _sample_handoff_document()
    encoded_handoff = json.dumps(
        handoff_by_field, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode()
    receipt_by_field = {
        "document": handoff_by_field,
        "sha256": hashlib.sha256(encoded_handoff).hexdigest(),
    }
    return {
        "run_id": RUN_ID,
        "importer": provider_directory_source_worker._IMPORTER,
        "status": "succeeded",
        "no_error": True,
        "finished_at": datetime(2026, 1, 1, 1, tzinfo=UTC),
        "retry_of_run_id": None,
        "params": {
            "source_ids": ["example-source"],
            "provider_directory_endpoint_scope": "https://example.test/fhir",
            "import_resources": True,
            "defer_typed_materialization": True,
            "publish_artifacts": False,
            "publish_after_acquisition": False,
        },
        "progress": {"attempt_id": RUN_ID + ":" + "b" * 32, "attempt_started_at": "2026-01-01T00:00:00Z"},
        "metrics": _terminal_metrics_from_result(
            {
                "source_publication": {"state": "incomplete"},
                "source_candidate_handoffs": {"dataset": receipt_by_field},
            }
        ),
    }


def test_load_worker_config_returns_none_and_preserves_legacy_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_worker_env(monkeypatch)
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON", '[{"name":"LEGACY_ENV","secretName":"sec","key":"k"}]')
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_SECRET_VOLUME_MOUNTS_JSON",
        '[{"name":"legacy-vol","secretName":"sec","mountPath":"/etc/legacy"}]',
    )
    monkeypatch.setenv(
        "HLTHPRT_WORKER_JOB_RESOURCE_PROFILES_JSON",
        '{"arq:ClaimsPricing":{"requests":{"cpu":"500m"}}}',
    )
    monkeypatch.setenv(
        provider_directory_source_worker.ROUTES_ENV,
        json.dumps([_sample_acquisition_route()]),
    )
    monkeypatch.setenv(
        provider_directory_source_publication.ROUTES_ENV,
        json.dumps([_sample_publication_route()]),
    )

    for blank_value in ("", "   "):
        monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, blank_value)
        assert worker_config.load_worker_config() is None

    claims_spec = control_workers._BY_QUEUE["arq:ClaimsPricing"]
    assert [entry["name"] for entry in control_workers._worker_job_secret_env()] == ["LEGACY_ENV"]
    assert control_workers._worker_job_secret_volumes(claims_spec)[0]["volumeMount"]["mountPath"] == "/etc/legacy"
    assert control_workers._worker_job_resource_profile(claims_spec, {}) == {"requests": {"cpu": "500m"}}
    assert len(provider_directory_source_worker._configured_routes()) == 1
    assert (
        len(
            provider_directory_source_worker._configured_routes(
                setting=provider_directory_source_publication.ROUTES_ENV
            )
        )
        == 1
    )


def test_load_worker_config_defaults_optional_sections_and_reads_fresh(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_worker_env(monkeypatch)
    config_path = _write_config(tmp_path, {"version": 1})
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(config_path))

    first_loaded = worker_config.load_worker_config()
    assert first_loaded == worker_config.WorkerConfig(
        secret_env_selectors=(),
        secret_volume_mounts=(),
        resource_profiles={},
        source_worker_routes=(),
        source_publication_routes=(),
    )

    _write_config(
        tmp_path,
        {
            "version": 1,
            "secret_env_selectors": [{"name": "UPDATED_KEY", "secretName": "sec-a", "key": "token"}],
        },
    )
    second_loaded = worker_config.load_worker_config()
    assert second_loaded is not None
    assert [entry["name"] for entry in second_loaded.secret_env_selectors] == ["UPDATED_KEY"]


def _configure_mounted_runtime(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _clear_worker_env(monkeypatch)
    config_path = _write_config(tmp_path, _full_worker_config_document())
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(config_path))
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_IMAGE", "registry.example/app@sha256:" + "3" * 64)
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_PVC_NAME", "import-workdir")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_PVC_MOUNT_PATH", "/work")
    monkeypatch.delenv(provider_directory_source_worker.PROXY_POLICY_ENV, raising=False)


def test_unified_worker_config_integrates_with_control_and_ptg_wave(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _configure_mounted_runtime(monkeypatch, tmp_path)

    claims_spec = control_workers._BY_QUEUE["arq:ClaimsPricing"]
    assert control_workers._worker_job_resource_profile(claims_spec, {}) == {"limits": {"memory": "4Gi"}}
    assert [entry["name"] for entry in control_workers._worker_job_secret_env("process.ClaimsPricing")] == [
        "SHARED_STATUS_TOKEN"
    ]
    assert provider_directory_source_worker.has_fresh_source_route("example-source", "https://example.test/fhir")

    wave_config_by_field = ptg_wave_kubernetes_config.build_worker_config()
    assert wave_config_by_field["resources"] == {
        "requests": {"cpu": "1", "memory": "2Gi"},
        "limits": {"cpu": "2", "memory": "8Gi"},
    }
    assert any(ref["name"] == "PTG_WAVE_TOKEN" for ref in wave_config_by_field["secret_environment_refs"])
    assert any(mount["mountPath"] == "/etc/wave-certs" for mount in wave_config_by_field["volume_mounts"])
    wave_pod_by_field = ptg_wave_kubernetes_config.render_wave_pod_spec(
        wave_config_by_field,
        {
            "image": "registry.example/app@sha256:" + "4" * 64,
            "queue": "arq:PTGSmall:wave:" + "5" * 64,
            "wave_digest": "5" * 64,
            "manifest_digest": "6" * 64,
            "jobs_digest": "7" * 64,
            "job_count": "2",
            "config_identity": wave_config_by_field["identity"],
            "manifest_identity": "8" * 64,
            "runtime_image_identity": "sha256:" + "9" * 64,
            "barrier_factory": "process.ptg_wave_redis_adapter.create_ptg_wave_redis_barrier",
        },
    )
    assert (
        ptg_wave_kubernetes_config.worker_config_identity_from_template({"spec": wave_pod_by_field})
        == wave_config_by_field["identity"]
    )
    assert worker_job_matching.has_matching_worker_resources(
        {"resources": {"requests": {"cpu": "1000m", "memory": "2048Mi"}, "limits": {"cpu": "2", "memory": "8Gi"}}},
        {"resources": wave_config_by_field["resources"]},
    )


@pytest.mark.asyncio
async def test_unified_worker_config_integrates_with_source_publication_and_matching(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _configure_mounted_runtime(monkeypatch, tmp_path)

    recorded_run_by_field = _recorded_completed_run()
    fake_connection = SimpleNamespace(all=AsyncMock(return_value=[recorded_run_by_field]))
    pub_spec = control_workers._BY_WORKER_CLASS[provider_directory_source_worker._WORKER_CLASS]
    pub_request = control_workers._AdmittedWorkerRequest(
        {
            "importer": provider_directory_source_worker._IMPORTER,
            "run_id": RUN_ID,
            "role": provider_directory_source_publication.ROLE,
            "worker_class": pub_spec.worker_class,
            "queue": pub_spec.queue,
            "job_id": "provider_directory_start_" + RUN_ID,
        }
    )
    await provider_directory_source_publication.admit_launch(fake_connection, pub_request)
    assert pub_request.fhir_source_launch is not None
    assert pub_request.fhir_source_launch.image == PUBLICATION_IMAGE
    assert pub_request.fhir_source_launch.secret_name == "synthetic-publisher-secret"

    selected_pub_spec = provider_directory_source_publication.selected_spec(pub_spec, pub_request)
    pub_job_by_field = control_workers._worker_job_manifest(selected_pub_spec, pub_request, PUBLICATION_IMAGE)
    assert worker_job_matching.is_fhir_source_job_matching(
        pub_job_by_field,
        pub_request.fhir_source_launch,
        launch_request=pub_request,
    )


@pytest.mark.parametrize("legacy_env_name", LEGACY_ENV_NAMES)
def test_worker_config_fails_closed_on_legacy_env_conflict(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    legacy_env_name: str,
) -> None:
    _clear_worker_env(monkeypatch)
    config_path = _write_config(tmp_path, {"version": 1})
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(config_path))
    monkeypatch.setenv(legacy_env_name, "non-empty")

    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_conflict"):
        worker_config.load_worker_config()
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_conflict"):
        control_workers._worker_job_secret_env()
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_conflict"):
        control_workers._worker_job_resource_profile(control_workers._BY_QUEUE["arq:ClaimsPricing"], {})
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_conflict"):
        control_workers._worker_job_secret_volumes(control_workers._BY_QUEUE["arq:ClaimsPricing"])
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_conflict"):
        provider_directory_source_worker._configured_routes()


def test_worker_config_ignores_empty_legacy_vars_and_non_continuation_names(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_worker_env(monkeypatch)
    config_path = _write_config(tmp_path, {"version": 1})
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(config_path))
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON", "   ")
    monkeypatch.setenv("HLTHPRT_WORKER_JOB_SECRET_ENV_JSON_1", "ignored")
    assert worker_config.load_worker_config() is not None


def test_worker_config_fails_closed_on_io_size_and_json_errors(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _clear_worker_env(monkeypatch)

    missing_path = tmp_path / "does-not-exist.json"
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(missing_path))
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_unreadable"):
        worker_config.load_worker_config()

    oversized_path = tmp_path / "oversized.json"
    oversized_path.write_bytes(b" " * (worker_config.MAX_WORKER_CONFIG_BYTES + 1))
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(oversized_path))
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_too_large"):
        worker_config.load_worker_config()

    bad_utf8_path = tmp_path / "bad-utf8.json"
    bad_utf8_path.write_bytes(b"\xff\xfe")
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(bad_utf8_path))
    with pytest.raises(worker_config.WorkerConfigError, match="worker_config_invalid_utf8"):
        worker_config.load_worker_config()

    for raw_text, expected_error in (
        ("{invalid", "worker_config_invalid_json"),
        ('{"version": 1, "version": 1}', "worker_config_duplicate_key"),
        ('{"version": 1, "resource_profiles": {"a": {"requests": {"cpu": NaN}}}}', "worker_config_invalid_constant"),
        (
            '{"version": 1, "resource_profiles": {"a": {"requests": {"cpu": Infinity}}}}',
            "worker_config_invalid_constant",
        ),
    ):
        malformed_path = tmp_path / "malformed.json"
        malformed_path.write_text(raw_text, encoding="utf-8")
        monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(malformed_path))
        with pytest.raises(worker_config.WorkerConfigError, match=expected_error):
            worker_config.load_worker_config()


@pytest.mark.parametrize(
    ("document", "expected_error"),
    [
        ([], "worker_config_root_invalid"),
        ({}, "worker_config_version_invalid"),
        ({"version": 2}, "worker_config_version_invalid"),
        ({"version": True}, "worker_config_version_invalid"),
        ({"version": "1"}, "worker_config_version_invalid"),
        ({"version": 1, "unexpected": []}, "worker_config_unknown_key"),
        ({"version": 1, "secret_env_selectors": None}, "worker_config_secret_env_selectors_invalid"),
        ({"version": 1, "secret_env_selectors": ["bad"]}, "worker_config_secret_env_selector_invalid"),
        (
            {"version": 1, "secret_env_selectors": [{"name": "", "secretName": "sec", "key": "k"}]},
            "worker_config_secret_env_selector_invalid",
        ),
        (
            {
                "version": 1,
                "secret_env_selectors": [{"name": "A", "secretName": "sec", "secret_name": "sec", "key": "k"}],
            },
            "worker_config_secret_env_selector_invalid",
        ),
        (
            {"version": 1, "secret_env_selectors": [{"name": "A", "secretName": "sec", "key": "  "}]},
            "worker_config_secret_env_selector_invalid",
        ),
        ({"version": 1, "secret_volume_mounts": None}, "worker_config_secret_volume_mounts_invalid"),
        (
            {"version": 1, "secret_volume_mounts": [{"secretName": "sec"}]},
            "worker_config_secret_volume_mount_invalid",
        ),
        (
            {
                "version": 1,
                "secret_volume_mounts": [{"secretName": "sec", "mountPath": "/a", "mount_path": "/a"}],
            },
            "worker_config_secret_volume_mount_invalid",
        ),
        ({"version": 1, "resource_profiles": None}, "worker_config_resource_profiles_invalid"),
        (
            {"version": 1, "resource_profiles": {" ": {"requests": {"cpu": "1"}}}},
            "worker_config_resource_profile_invalid",
        ),
        (
            {"version": 1, "resource_profiles": {"arq:PTG": {"ephemeral": {"cpu": "1"}}}},
            "worker_config_resource_profile_invalid",
        ),
        (
            {"version": 1, "resource_profiles": {"arq:PTG": {"requests": {"gpu": "1"}}}},
            "worker_config_resource_profile_invalid",
        ),
        (
            {"version": 1, "resource_profiles": {"arq:PTG": {"requests": {"cpu": True}}}},
            "worker_config_resource_profile_invalid",
        ),
        (
            {"version": 1, "resource_profiles": {"arq:PTG": {"requests": {"cpu": 0}}}},
            "worker_config_resource_profile_invalid",
        ),
        (
            {"version": 1, "resource_profiles": {"arq:PTG": {"requests": {"memory": "  "}}}},
            "worker_config_resource_profile_invalid",
        ),
        ({"version": 1, "source_worker_routes": None}, "worker_config_source_worker_routes_invalid"),
        (
            {"version": 1, "source_worker_routes": [{"bad": "route"}]},
            "worker_config_source_worker_routes_invalid",
        ),
        ({"version": 1, "source_publication_routes": None}, "worker_config_source_publication_routes_invalid"),
        (
            {
                "version": 1,
                "source_publication_routes": [
                    {**_sample_acquisition_route(root_run_id=None), "allow_retained_retries": True}
                ],
            },
            "worker_config_source_publication_routes_invalid",
        ),
    ],
)
def test_worker_config_rejects_invalid_schema_and_sections(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    document: object,
    expected_error: str,
) -> None:
    _clear_worker_env(monkeypatch)
    config_path = tmp_path / "invalid.json"
    config_path.write_text(json.dumps(document), encoding="utf-8")
    monkeypatch.setenv(worker_config.WORKER_CONFIG_FILE_ENV, str(config_path))

    with pytest.raises(worker_config.WorkerConfigError, match=expected_error):
        worker_config.load_worker_config()


def test_ptg2_sealed_lease_deadline_uses_constant_and_explicit_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fixed_now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    monkeypatch.setattr(ptg2_shared_blocks, "_utcnow", lambda: fixed_now)
    monkeypatch.setattr(ptg2_v4_snapshot_maps, "_utcnow", lambda: fixed_now)
    monkeypatch.setenv("HLTHPRT_PTG2_V3_SEALED_LEASE_SECONDS", "5")

    assert (ptg2_shared_blocks._lease_deadline(sealed=True) - fixed_now).total_seconds() == (
        ptg2_shared_blocks.PTG2_V3_SEALED_LEASE_SECONDS_DEFAULT
    )
    assert (ptg2_v4_snapshot_maps._lease_deadline(sealed=True) - fixed_now).total_seconds() == (
        ptg2_shared_blocks.PTG2_V3_SEALED_LEASE_SECONDS_DEFAULT
    )
    assert (ptg2_shared_blocks._lease_deadline(sealed=True, sealed_lease_seconds=0) - fixed_now).total_seconds() == 0
    assert (ptg2_v4_snapshot_maps._lease_deadline(sealed=True, sealed_lease_seconds=0) - fixed_now).total_seconds() == 0
