# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify typed --request-file IPC, secret exclusion, and async task-local PTG lane overrides."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import stat
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from process import ptg_control
from process.ptg_parts import config as ptg_config
from process.ptg_parts import rust_scanner, rust_scanner_request


def _frame(record_kind: str, payload_by_field: dict[str, object]) -> bytes:
    encoded = json.dumps(payload_by_field, separators=(",", ":")).encode("utf-8")
    return record_kind.encode("ascii") + b"\t" + str(len(encoded)).encode("ascii") + b"\n" + encoded + b"\n"


def _valid_compact_stream() -> bytes:
    scanner_config_by_field = {
        "snapshot_arch": "postgres_binary_v3",
        "storage_generation": "shared_blocks_v3",
        "serving_row_semantics": "source_multiset_v1",
        "serving_run_format": "ptg2_v3_serving_run",
        "serving_run_version": 1,
    }
    return _frame("scanner_config", scanner_config_by_field) + _frame("scanner_summary", {})


class _FakeScannerProcess:
    def __init__(self, stdout_bytes: bytes) -> None:
        self.stdout = io.BytesIO(stdout_bytes)
        self.stderr = None
        self.returncode = 0

    def poll(self) -> int:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        del timeout
        return self.returncode


def _write_fake_scanner_binary(tmp_path: Path) -> Path:
    binary = tmp_path / "ptg2_scanner"
    binary.write_text("fake", encoding="ascii")
    binary.chmod(0o755)
    return binary


@dataclass
class _CapturedScannerLaunch:
    command_args: list[str] = field(default_factory=list)
    env_by_name: dict[str, str] = field(default_factory=dict)
    request_by_field: dict[str, object] = field(default_factory=dict)
    mode_bits: list[int] = field(default_factory=list)
    request_paths: list[Path] = field(default_factory=list)

    def spawn(self, command, **_kwargs):
        self.command_args.extend(command)
        self.env_by_name.update(_kwargs["env"])
        request_path = Path(command[command.index("--request-file") + 1])
        self.request_paths.append(request_path)
        self.mode_bits.append(stat.S_IMODE(request_path.stat().st_mode))
        self.request_by_field.update(json.loads(request_path.read_text(encoding="utf-8")))
        return _FakeScannerProcess(_valid_compact_stream())


def test_compact_scanner_uses_private_request_file_and_blocks_secret_env(tmp_path, monkeypatch) -> None:
    """Scanner subprocess receives a 0600 --request-file, unlinks it, and never inherits secrets."""
    binary = _write_fake_scanner_binary(tmp_path)
    monkeypatch.setattr(rust_scanner, "_ptg2_rust_scanner_binary", lambda: binary)
    monkeypatch.setenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", "false")
    monkeypatch.setenv("HLTHPRT_DB_PASSWORD", "db-secret-value")
    monkeypatch.setenv("HLTHPRT_REDIS_ADDRESS", "redis://:redis-secret@127.0.0.1:6379")
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "control-api-secret-token")
    monkeypatch.setenv("HLTHPRT_IMPORT_STATUS_EVENT_TOKEN", "status-event-secret-token")
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_WORKERS", "6")
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_RAPIDGZIP_BIN", "/usr/local/bin/rapidgzip")

    capture = _CapturedScannerLaunch()
    monkeypatch.setattr(rust_scanner.subprocess, "Popen", capture.spawn)
    scanner_records = list(
        rust_scanner._iter_compact_serving_records_rust(
            tmp_path / "rates.json.gz",
            raw_source_sha256="a" * 64,
            snapshot_id="snap-sec",
            plan_id="plan-sec",
            coverage_scope_id="b" * 64,
            plan_month_id="month-sec",
            source_trace_set_hash="trace-sec",
            v3_serving_run_directory=tmp_path / "runs",
            manifest_price_atom_copy_path=tmp_path / "price-atom.copy",
            manifest_only=True,
        )
    )

    assert [kind for kind, _frame_body in scanner_records] == ["scanner_config", "scanner_summary"]
    assert capture.command_args[:3] == [str(binary), "--compact-serving", "--request-file"]
    assert capture.command_args[4] == str(tmp_path / "rates.json.gz")
    assert len(capture.request_paths) == 1 and not capture.request_paths[0].exists()
    if os.name == "posix":
        assert capture.mode_bits == [0o600]
    assert set(capture.env_by_name).issubset(set(rust_scanner_request.SCANNER_CHILD_ENV_ALLOWLIST))
    blocked_secret_keys = (
        "HLTHPRT_DB_PASSWORD",
        "HLTHPRT_REDIS_ADDRESS",
        "HLTHPRT_CONTROL_API_TOKEN",
        "HLTHPRT_IMPORT_STATUS_EVENT_TOKEN",
        "HLTHPRT_PTG2_RUST_WORKERS",
    )
    assert all(secret_key not in capture.env_by_name for secret_key in blocked_secret_keys)
    assert capture.request_by_field["contract_version"] == 1
    assert capture.request_by_field["settings"]["rust_workers"] == 6
    assert capture.request_by_field["settings"]["rust_rapidgzip_bin"] == "/usr/local/bin/rapidgzip"
    assert capture.request_by_field["outputs"]["manifest_price_atom_copy_path"] == str(tmp_path / "price-atom.copy")


async def _run_isolated_lane(
    tmp_path: Path,
    both_entered: asyncio.Event,
    entered_plan_ids: list[str],
    plan_id: str,
    workers: int,
    event_queue: int,
    file_concurrency: int,
) -> tuple[int, int, int]:
    lane_params_by_name = {
        "_scanner_rust_workers": workers,
        "_scanner_event_queue": event_queue,
        "_file_process_concurrency": file_concurrency,
        "_scanner_rapidgzip_threads": workers * 2,
    }
    with ptg_control._ptg_lane_environment(lane_params_by_name):
        assert os.environ[ptg_config.PTG2_RUST_WORKERS_ENV] == "16"
        entered_plan_ids.append(plan_id)
        if len(entered_plan_ids) == 2:
            both_entered.set()
        await both_entered.wait()
        observed_workers = ptg_config._env_int(ptg_config.PTG2_RUST_WORKERS_ENV, 0)
        observed_queue = ptg_config._env_int(ptg_config.PTG2_RUST_EVENT_QUEUE_ENV, 0)
        observed_files = ptg_config._env_int(ptg_config.PTG2_FILE_PROCESS_CONCURRENCY_ENV, 0)
        frames = [
            frame_entry
            async for frame_entry in rust_scanner._aiter_compact_serving_records_rust(
                tmp_path / f"{plan_id}.json",
                raw_source_sha256="a" * 64,
                snapshot_id="snap",
                plan_id=plan_id,
                coverage_scope_id="b" * 64,
                plan_month_id="month",
                source_trace_set_hash="trace",
                v3_serving_run_directory=tmp_path / f"runs-{plan_id}",
            )
        ]
        assert len(frames) == 2
        return observed_workers, observed_queue, observed_files


@pytest.mark.asyncio
async def test_ptg_lane_environment_isolates_concurrent_async_tasks(tmp_path, monkeypatch) -> None:
    """Concurrent async tasks never see each other's lane overrides and never mutate os.environ."""
    binary = _write_fake_scanner_binary(tmp_path)
    monkeypatch.setattr(rust_scanner, "_ptg2_rust_scanner_binary", lambda: binary)
    monkeypatch.setenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", "false")
    monkeypatch.setenv(ptg_config.PTG2_RUST_WORKERS_ENV, "16")
    monkeypatch.setenv(ptg_config.PTG2_RUST_EVENT_QUEUE_ENV, "128")
    monkeypatch.setenv(ptg_config.PTG2_FILE_PROCESS_CONCURRENCY_ENV, "1")

    observed_requests_by_plan: dict[str, dict[str, object]] = {}

    def fake_popen(command, **_kwargs):
        request_path = Path(command[command.index("--request-file") + 1])
        request_by_field = json.loads(request_path.read_text(encoding="utf-8"))
        observed_requests_by_plan[str(request_by_field["plan_id"])] = request_by_field
        return _FakeScannerProcess(_valid_compact_stream())

    monkeypatch.setattr(rust_scanner.subprocess, "Popen", fake_popen)
    both_entered = asyncio.Event()
    entered_plan_ids: list[str] = []

    lane_small, lane_large = await asyncio.gather(
        _run_isolated_lane(tmp_path, both_entered, entered_plan_ids, "plan-small", 4, 16, 2),
        _run_isolated_lane(tmp_path, both_entered, entered_plan_ids, "plan-large", 12, 64, 5),
    )

    assert lane_small == (4, 16, 2)
    assert lane_large == (12, 64, 5)
    assert observed_requests_by_plan["plan-small"]["settings"]["rust_workers"] == 4
    assert observed_requests_by_plan["plan-small"]["settings"]["rust_event_queue"] == 16
    assert observed_requests_by_plan["plan-small"]["settings"]["rust_rapidgzip_threads"] == 8
    assert observed_requests_by_plan["plan-large"]["settings"]["rust_workers"] == 12
    assert observed_requests_by_plan["plan-large"]["settings"]["rust_event_queue"] == 64
    assert observed_requests_by_plan["plan-large"]["settings"]["rust_rapidgzip_threads"] == 24
    assert os.environ[ptg_config.PTG2_RUST_WORKERS_ENV] == "16"
    assert ptg_config.ptg_env_get(ptg_config.PTG2_RUST_WORKERS_ENV) == "16"


def test_real_rust_scanner_executes_request_file_with_isolated_env(tmp_path, monkeypatch) -> None:
    """Real ptg2_scanner binary runs end-to-end via --request-file with secrets excluded from child env."""
    from tests import test_ptg2_scanner_parallelism as scanner_support

    scanner_binary = scanner_support._built_scanner_binary()
    artifact = tmp_path / "request-file-rates.json"
    artifact.write_text(
        json.dumps(scanner_support._scanner_fixture_payload(procedure_count=1), separators=(",", ":")),
        encoding="utf-8",
    )
    monkeypatch.setattr(rust_scanner, "_ptg2_rust_scanner_binary", lambda: scanner_binary)
    monkeypatch.setenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", "false")
    monkeypatch.setenv("HLTHPRT_DB_PASSWORD", "never-forwarded-db-secret")
    monkeypatch.setenv("HLTHPRT_REDIS_ADDRESS", "redis://:never-forwarded@127.0.0.1:6379")
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", "never-forwarded-control-token")

    serving_run_dir = tmp_path / "runs"
    with ptg_control._ptg_lane_environment({"_scanner_rust_workers": 2, "_scanner_work_queue": 4}):
        frames = list(
            rust_scanner._iter_compact_serving_records_rust(
                artifact,
                raw_source_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),
                snapshot_id="snap-real",
                plan_id="plan-real",
                coverage_scope_id="cc" * 32,
                plan_month_id="month-real",
                source_trace_set_hash="trace-real",
                v3_serving_run_directory=serving_run_dir,
                manifest_price_atom_copy_path=tmp_path / "price-atom.copy",
                manifest_only=True,
            )
        )

    config_frames = [body for kind, body in frames if kind == "scanner_config"]
    summary_frames = [body for kind, body in frames if kind == "scanner_summary"]
    assert len(config_frames) == 1
    assert len(summary_frames) == 1
    assert config_frames[0]["worker_count"] == 2
    assert config_frames[0]["work_queue"] == 4
    assert summary_frames[0]["serving_run_rows"] > 0
    price_atom_frames = [body for kind, body in frames if kind == "manifest_price_atom_copy_file"]
    assert price_atom_frames and all(Path(frame_body["path"]).is_file() for frame_body in price_atom_frames)
    assert not list(serving_run_dir.rglob(rust_scanner_request.COMPACT_SCANNER_REQUEST_FILENAME))


def test_request_builder_populates_optional_fields_and_handles_cleanup_edges(tmp_path, monkeypatch) -> None:
    """Optional request settings, invalid env fallbacks, and cleanup edges stay deterministic."""
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_WORKERS", "not-an-int")
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS", "bad-int")
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN", "false")
    monkeypatch.setenv("HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS", "maybe")
    monkeypatch.setenv(
        "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH", str(tmp_path / "tax-v2.bin")
    )
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID", "policy-v1")
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", str(tmp_path / "tin.key"))

    spec = rust_scanner_request.CompactScannerRequestSpec(
        input_path=tmp_path / "rates.json",
        raw_source_sha256="a" * 64,
        snapshot_id="snap",
        plan_id="plan",
        coverage_scope_id="b" * 64,
        plan_month_id="month",
        source_trace_set_hash="trace",
        confidence_code="HIGH",
        serving_run_path=tmp_path / "runs",
        source_witness_scratch_path=tmp_path / "scratch",
        outputs_by_name={"manifest_price_atom_copy_path": tmp_path / "price.copy"},
        manifest_only=False,
        is_factor_mode_expected=True,
        invalid_price_exclusion={"mode": "strict"},
    )
    request_by_field = rust_scanner_request.build_compact_scanner_request(spec)
    assert request_by_field["provider_graph_v4"] is True
    assert request_by_field["provider_graph_v4_factors"] is True
    assert request_by_field["invalid_price_exclusion"] == {"mode": "strict"}
    assert request_by_field["tin_token_policy_id"] == "policy-v1"
    assert request_by_field["tin_token_secret_file"] == str(tmp_path / "tin.key")
    assert request_by_field["settings"]["rust_workers"] == ptg_config.PTG2_DEFAULT_RUST_WORKERS
    assert request_by_field["settings"]["rust_top_level_byte_scan"] is False
    assert "rust_parse_in_workers" not in request_by_field["settings"]
    assert "rust_rapidgzip_threads" not in request_by_field["settings"]
    assert request_by_field["outputs"]["manifest_provider_group_tax_identity_v2_sidecar_path"] == str(
        tmp_path / "tax-v2.bin"
    )
    rust_scanner_request.remove_scanner_request_file(None)
    rust_scanner_request.remove_scanner_request_file(tmp_path / "already-removed.json")


@pytest.mark.parametrize(
    ("env_name", "bad_value"),
    [
        ("HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES", "-1"),
        ("HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES", "0"),
        ("HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES", "not-a-number"),
        ("HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES", "-1"),
        ("HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES", "bad"),
    ],
)
def test_request_builder_rejects_invalid_v4_cache_limits(tmp_path, monkeypatch, env_name, bad_value) -> None:
    """Invalid V4 factor or inline-transform cache limits fail closed instead of falling back."""
    monkeypatch.setenv(env_name, bad_value)
    spec = rust_scanner_request.CompactScannerRequestSpec(
        input_path=tmp_path / "rates.json",
        raw_source_sha256="a" * 64,
        snapshot_id="snap",
        plan_id="plan",
        coverage_scope_id="b" * 64,
        plan_month_id="month",
        source_trace_set_hash="trace",
        confidence_code="HIGH",
        serving_run_path=tmp_path / "runs",
        source_witness_scratch_path=tmp_path / "scratch",
        outputs_by_name={},
        manifest_only=True,
        is_factor_mode_expected=True,
        invalid_price_exclusion=None,
    )
    with pytest.raises(ValueError, match=env_name):
        rust_scanner_request.build_compact_scanner_request(spec)


def test_request_builder_forwards_valid_v4_cache_limits(tmp_path, monkeypatch) -> None:
    """Valid V4 factor and inline-transform cache limits reach the scanner request file."""
    monkeypatch.setenv("HLTHPRT_PTG2_V4_FACTOR_CACHE_MAX_BYTES", "1048576")
    monkeypatch.setenv("HLTHPRT_PTG2_V4_INLINE_TRANSFORM_CACHE_MAX_BYTES", "0")
    spec = rust_scanner_request.CompactScannerRequestSpec(
        input_path=tmp_path / "rates.json",
        raw_source_sha256="a" * 64,
        snapshot_id="snap",
        plan_id="plan",
        coverage_scope_id="b" * 64,
        plan_month_id="month",
        source_trace_set_hash="trace",
        confidence_code="HIGH",
        serving_run_path=tmp_path / "runs",
        source_witness_scratch_path=tmp_path / "scratch",
        outputs_by_name={},
        manifest_only=True,
        is_factor_mode_expected=True,
        invalid_price_exclusion=None,
    )
    request_by_field = rust_scanner_request.build_compact_scanner_request(spec)
    assert request_by_field["settings"]["v4_factor_cache_max_bytes"] == 1048576
    assert request_by_field["settings"]["v4_inline_transform_cache_max_bytes"] == 0
