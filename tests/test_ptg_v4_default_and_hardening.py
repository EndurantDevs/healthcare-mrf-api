# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for PTG V4 default, preflight, serving, locking, and audit hardening."""

from __future__ import annotations

import asyncio
import datetime
import importlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from api import ptg2_serving
from process import ptg_graph_resource_admission as admission

process_ptg = importlib.import_module("process.ptg")
from process.ptg_parts import config as ptg_config
from process.ptg_parts import (
    ptg2_lifecycle_lock,
    ptg2_shared_audit,
    ptg2_shared_finalize,
    ptg2_shared_reuse,
    ptg2_shared_snapshot_publish,
    ptg2_v4_audit,
    ptg2_v4_finalizer_publish,
    ptg2_v4_graph_compiler,
    ptg2_v4_preflight,
    rust_scanner_request,
)
from scripts.devops import ptg2_rebuild_snapshot_from_options, ptg2_strict_v3_cutover_ready

_ROOT = Path(__file__).resolve().parents[1]
_POLICY_A = "ptg-tin-hmac-sha256-v1:policy-alpha"
_POLICY_B = "ptg-tin-hmac-sha256-v1:policy-beta"


def _make_executable(path: Path) -> Path:
    path.write_text("#!/bin/sh\nexit 0\n", encoding="ascii")
    path.chmod(0o755)
    return path


def _make_k8s_secret_symlink(root: Path, *, mode: int = 0o440, payload: bytes = b"k" * 32) -> Path:
    timestamp_dir = root / "..2026_12_30_00_00_00.123456"
    timestamp_dir.mkdir(parents=True)
    secret_target = timestamp_dir / "tin-secret"
    secret_target.write_bytes(payload)
    secret_target.chmod(mode)
    data_link = root / "..data"
    data_link.symlink_to(timestamp_dir.name)
    mounted_secret = root / "tin-secret"
    mounted_secret.symlink_to("..data/tin-secret")
    return mounted_secret


def _hot_projection_serving_tables() -> Any:
    return SimpleNamespace(
        uses_shared_blocks=True,
        shared_snapshot_key=99,
        shared_schema="mrf",
        schema_name="mrf",
        uses_v4_graph=True,
        provider_graph_v4_hot_prefix={
            "npi_prefix_target": 201,
            "max_set_patterns_per_set": 2,
            "max_set_components_per_fallback_set": 2,
            "max_online_group_keys_per_set": 16,
            "max_online_source_owners_per_set": 16,
            "max_online_source_members_per_set": 64,
            "max_online_source_pages_per_set": 16,
            "max_online_source_bytes_per_set": 65536,
            "online_group_npi_batch_size": 32,
            "max_online_group_npi_members_per_set": 256,
            "max_online_group_npi_locator_pages_per_set": 16,
            "max_online_group_npi_member_pages_per_set": 16,
            "max_online_group_npi_bytes_per_set": 65536,
            "max_online_group_npi_batches_per_set": 4,
            "provider_expansion_rate_page_rows": 64,
            "max_online_provider_expansion_rate_rows": 256,
            "max_online_provider_expansion_provider_sets": 64,
            "max_online_provider_expansion_graph_batches": 64,
        },
    )


def _audit_witness_fixture() -> tuple[ptg2_shared_audit.AuditCandidate, dict[int, Any]]:
    candidate = ptg2_shared_audit.AuditCandidate(
        code_key=1,
        provider_set_key=5,
        price_key=2,
        source_key=0,
        provider_count=1,
        candidate_ordinal=0,
    )
    witnesses = {
        5: ptg2_v4_audit.V4ProviderSetAuditWitness(
            provider_set_key=5,
            provider_group_key=7,
            npi=1_234_567_890,
        )
    }
    return candidate, witnesses


class _FakeAuditSession:
    def __init__(self, prefix_rows):
        self._prefix_rows = prefix_rows

    async def execute(self, statement, _parameters):
        if "ptg2_v4_provider_set_npi_prefix" in str(statement):
            return self._prefix_rows
        return ({"npi": 1_234_567_890, "npi_key": 4},)


class _FakeAuditReader:
    def __init__(
        self,
        representation: str,
        *,
        fail_relation: str | None = None,
        prefix_members: tuple[int, ...] = (4,),
    ):
        self.representation = representation
        self._fail_relation = fail_relation
        self._prefix_members = prefix_members

    async def single_members(self, _relation, owner_keys):
        return {key: 9 for key in owner_keys}

    async def contains_edges(self, relation, edges):
        return {edge: (relation != self._fail_relation) for edge in edges}

    async def ordered_members(self, _relation, owner_keys):
        return {key: self._prefix_members for key in owner_keys}


def _audit_reader(
    representation: str,
    *,
    fail_relation: str | None = None,
    prefix_members: tuple[int, ...] = (4,),
) -> Any:
    return _FakeAuditReader(representation, fail_relation=fail_relation, prefix_members=prefix_members)


def test_v4_resolver_defaults_and_rejects(monkeypatch) -> None:
    """Verify V4 env defaults true, parses booleans strictly, and rejects invalid inputs."""
    monkeypatch.delenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, raising=False)
    assert ptg_config.PTG2_DEFAULT_PROVIDER_GRAPH_V4 is True
    assert ptg_config.PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS is False
    assert ptg_config.is_provider_graph_v4_enabled() is True
    assert ptg_config.is_provider_graph_v4_enabled(False) is False
    assert ptg_config.is_provider_graph_v4_enabled(True) is True

    for truthy in ("1", "true", "TRUE", "yes", "on", " True "):
        monkeypatch.setenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, truthy)
        assert ptg_config.is_provider_graph_v4_enabled() is True
    for falsy in ("0", "false", "FALSE", "no", "off", " False "):
        monkeypatch.setenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, falsy)
        assert ptg_config.is_provider_graph_v4_enabled() is False
    for invalid in ("", "   ", "maybe", "2", "enabled"):
        monkeypatch.setenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, invalid)
        with pytest.raises(ValueError, match="HLTHPRT_PTG2_PROVIDER_GRAPH_V4"):
            ptg_config.is_provider_graph_v4_enabled()
    resolver: Any = ptg_config.is_provider_graph_v4_enabled
    with pytest.raises(ValueError, match="boolean"):
        resolver("true")


def test_scanner_and_finalizer_env_propagation(tmp_path: Path, monkeypatch) -> None:
    """Verify scanner request and finalizer env propagate V4 mode and strip stale sidecars."""
    monkeypatch.delenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, raising=False)
    monkeypatch.setenv("HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH", "/stale/tax.bin")
    monkeypatch.setenv("HLTHPRT_PTG2_MANIFEST_PROVIDER_FORWARD_SIDECAR_PATH", "/stale/forward.bin")
    monkeypatch.setenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4_FACTORS", "stale")
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID", _POLICY_A)
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", "/stale/secret")
    monkeypatch.setenv("HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE", "false")

    v3_request = rust_scanner_request.build_compact_scanner_request(
        rust_scanner_request.CompactScannerRequestSpec(
            input_path=tmp_path / "in.json",
            raw_source_sha256="a" * 64,
            snapshot_id="snap",
            plan_id="plan",
            coverage_scope_id="b" * 64,
            plan_month_id="month",
            source_trace_set_hash="trace",
            confidence_code="HIGH",
            serving_run_path=tmp_path / "runs",
            source_witness_scratch_path=tmp_path / "scratch",
            is_factor_mode_expected=False,
            manifest_only=True,
            invalid_price_exclusion=None,
            outputs_by_name={
                "manifest_provider_forward_sidecar_path": tmp_path / "fwd.ptg2sc",
                "manifest_provider_set_component_sidecar_path": tmp_path / "stale-v4.ptg2sc",
            },
        )
    )
    assert v3_request["provider_graph_v4"] is False
    assert "provider_graph_v4_factors" not in v3_request
    assert "tin_token_policy_id" not in v3_request
    assert "tin_token_secret_file" not in v3_request
    assert "manifest_provider_set_component_sidecar_path" not in v3_request["outputs"]
    assert "manifest_provider_group_tax_identity_v2_sidecar_path" not in v3_request["outputs"]
    assert "manifest_provider_forward_sidecar_path" in v3_request["outputs"]

    finalizer_v4_env = ptg2_shared_finalize._finalizer_subprocess_env()
    assert finalizer_v4_env["HLTHPRT_PTG2_PROVIDER_GRAPH_V4"] == "true"
    assert finalizer_v4_env["HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE"] == "false"
    assert "HLTHPRT_PTG2_PROVIDER_GRAPH_V4_FACTORS" not in finalizer_v4_env
    assert "HLTHPRT_PTG2_MANIFEST_PROVIDER_FORWARD_SIDECAR_PATH" not in finalizer_v4_env

    finalizer_v3_env = ptg2_shared_finalize._finalizer_subprocess_env(provider_graph_v4=False)
    assert finalizer_v3_env["HLTHPRT_PTG2_PROVIDER_GRAPH_V4"] == "false"


def test_preflight_k8s_symlinks_and_redaction(tmp_path: Path, monkeypatch) -> None:
    """Accept K8s Secret symlinks and redact secret paths and bytes from error text."""
    scanner = _make_executable(tmp_path / "ptg2_scanner")
    compiler = _make_executable(tmp_path / "ptg2_provider_graph_v4")
    secret_link = _make_k8s_secret_symlink(tmp_path / "k8s-secret", mode=0o440, payload=b"S" * 32)
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID", _POLICY_A)
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", str(secret_link))

    assert (
        ptg2_v4_preflight.validate_v4_import_prerequisites(
            scanner_binary=scanner,
            compiler_binary=compiler,
        )
        == _POLICY_A
    )

    bad_secret = tmp_path / "very-private-secret-path.key"
    bad_secret.write_bytes(b"SECRET_BYTES_123456")
    bad_secret.chmod(0o600)
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", str(bad_secret))
    with pytest.raises(RuntimeError, match="32 raw bytes") as exc_info:
        ptg2_v4_preflight.validate_v4_import_prerequisites(
            scanner_binary=scanner,
            compiler_binary=compiler,
        )
    assert "very-private-secret-path" not in str(exc_info.value)
    assert "SECRET_BYTES" not in str(exc_info.value)

    writable_secret = tmp_path / "group-writable.key"
    writable_secret.write_bytes(b"w" * 32)
    writable_secret.chmod(0o660)
    monkeypatch.setenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", str(writable_secret))
    with pytest.raises(RuntimeError, match="group/world write"):
        ptg2_v4_preflight.validate_v4_import_prerequisites(
            scanner_binary=scanner,
            compiler_binary=compiler,
        )


@pytest.mark.asyncio
async def test_preflight_order_and_allowed_skip(monkeypatch) -> None:
    """Fail V4 preflight before DB setup while skipping allowed-amounts-only imports."""
    monkeypatch.delenv(ptg_config.PTG2_PROVIDER_GRAPH_V4_ENV, raising=False)
    monkeypatch.delenv("HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID", raising=False)
    monkeypatch.delenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", raising=False)
    ensure_db = AsyncMock()
    monkeypatch.setattr(process_ptg, "ensure_database", ensure_db)
    monkeypatch.setattr(process_ptg, "_ptg2_rust_scanner_binary", lambda: None)

    with pytest.raises(RuntimeError, match="PTG2 Rust scanner binary"):
        await process_ptg._main_with_artifact_lease(
            in_network_url="https://example.test/rates.json.gz",
            source_key="src_preflight",
            import_month="2026-12",
        )
    ensure_db.assert_not_awaited()

    ensure_db.side_effect = RuntimeError("reached_ensure_database")
    with pytest.raises(RuntimeError, match="reached_ensure_database"):
        await process_ptg._main_with_artifact_lease(
            allowed_url="https://example.test/allowed.json.gz",
            source_key="src_allowed_only",
            import_month="2026-12",
        )
    ensure_db.assert_awaited_once()


def test_tin_policy_binds_reuse_identity() -> None:
    """Bind TIN token policy ID to reuse fingerprint and reject conflicting policies."""
    downloaded: Any = SimpleNamespace(
        error=None,
        job={
            "type": "in_network",
            "url": "https://example.test/rates.json.gz",
            "plan_info": [
                {
                    "plan_id": "plan-1",
                    "plan_name": "Plan 1",
                    "plan_id_type": "HIOS",
                    "plan_market_type": "individual",
                }
            ],
        },
        raw_artifact=SimpleNamespace(raw_sha256="1" * 64, byte_count=123),
        logical_artifact=SimpleNamespace(
            logical_sha256="2" * 64,
            byte_count=456,
            logical_hash_deferred=False,
            compression="",
        ),
    )
    identity_a = ptg2_shared_reuse.shared_physical_input_identity(
        [downloaded],
        options={"storage_generation": "shared_blocks_v4"},
        scanner_canon_version={"contract_version": 4, "tin_token_policy_id": _POLICY_A},
    )
    identity_b = ptg2_shared_reuse.shared_physical_input_identity(
        [downloaded],
        options={"storage_generation": "shared_blocks_v4"},
        scanner_canon_version={"contract_version": 4, "tin_token_policy_id": _POLICY_B},
    )
    assert identity_a.payload["physical_options"]["tin_token_policy_id"] == _POLICY_A
    assert identity_b.payload["physical_options"]["tin_token_policy_id"] == _POLICY_B
    assert identity_a.semantic_fingerprint != identity_b.semantic_fingerprint

    with pytest.raises(ValueError, match="disagrees"):
        ptg2_shared_reuse.shared_physical_input_identity(
            [downloaded],
            options={"tin_token_policy_id": _POLICY_A},
            scanner_canon_version={"tin_token_policy_id": _POLICY_B},
        )


@pytest.mark.asyncio
async def test_cold_projection_allows_overcap_fallback(monkeypatch) -> None:
    """Serve over-cap pattern owners on cold reads while keeping hot fallback capped."""
    serving_tables = _hot_projection_serving_tables()

    async def fake_root(*_args, **_kwargs):
        return SimpleNamespace(representation="pattern_v1")

    async def fake_prefixes(_session, *, relation, owner_keys, limit_per_owner, **_kwargs):
        if relation == "set_patterns":
            return {key: (0, 1, 2)[:limit_per_owner] for key in owner_keys}
        if relation == "set_components":
            return {key: (10, 11, 12, 13)[:limit_per_owner] for key in owner_keys}
        raise AssertionError(f"unexpected prefix relation {relation}")

    async def fake_members(_session, *, relation, owner_keys, **_kwargs):
        if relation == "set_components":
            return {key: (10, 11, 12, 13) for key in owner_keys}
        if relation == "component_groups":
            return {key: (key * 10,) for key in owner_keys}
        raise AssertionError(f"unexpected member relation {relation}")

    monkeypatch.setattr(ptg2_serving, "load_v4_graph_root", fake_root)
    monkeypatch.setattr(ptg2_serving, "lookup_v4_relation_member_prefixes", fake_prefixes)
    monkeypatch.setattr(ptg2_serving, "lookup_v4_relation_members", fake_members)

    cold_groups = await ptg2_serving._v4_members_through_projection(
        object(),
        serving_tables,
        owner_keys=(5,),
        direct_relation="set_groups_direct",
        projection_relation="set_patterns",
        projected_member_relation="pattern_groups",
    )
    assert cold_groups == {5: (100, 110, 120, 130)}

    with pytest.raises(ptg2_serving.PTG2ManifestArtifactError, match="fallback degree exceeds"):
        await ptg2_serving._load_v4_group_sources(
            object(),
            snapshot_key=99,
            provider_set_keys=(5,),
            maximum_pattern_degree=2,
            maximum_component_degree=2,
        )


@pytest.mark.asyncio
async def test_small_page_uses_certified_batch(monkeypatch) -> None:
    """Use compiler-certified prefix target for batch width even when limit=1."""
    batch_sizes: list[tuple[int, int]] = []

    async def fake_prefixes(_session, *, relation, owner_keys, limit_per_owner, **_kwargs):
        assert relation == "group_npis_exact"
        batch_sizes.append((len(owner_keys), limit_per_owner))
        return {group_key: ((901, 902) if group_key == 10 else ()) for group_key in owner_keys}

    monkeypatch.setattr(ptg2_serving, "lookup_v4_relation_member_prefixes", fake_prefixes)
    state = ptg2_serving._V4NpiPrefixState.for_provider_sets(("set-a",))
    state.batch_target_count_by_set = {"set-a": 201}
    provider_set_ids_by_group = {group_key: ["set-a"] for group_key in range(12)}

    await ptg2_serving._collect_v4_npi_batches(
        object(),
        snapshot_key=1,
        provider_set_ids_by_group=provider_set_ids_by_group,
        state=state,
        target_count_by_set={"set-a": 1},
        maximum_batch_size=32,
    )
    assert batch_sizes == [(12, 1)]
    assert state.selected_npi_keys_by_set["set-a"] == [901]


@pytest.mark.asyncio
async def test_dictionary_timeout_propagates_immediately() -> None:
    """Propagate real statement TimeoutError instead of treating it as heartbeat tick."""
    heartbeat_calls = [0]

    def heartbeat() -> None:
        heartbeat_calls[0] += 1

    async def failing_statement() -> None:
        raise asyncio.TimeoutError("real statement timeout")

    with pytest.raises(asyncio.TimeoutError, match="real statement timeout"):
        await ptg2_shared_snapshot_publish._await_v4_dictionary_statement(
            failing_statement(),
            heartbeat_callback=heartbeat,
            heartbeat_seconds=5.0,
        )
    assert heartbeat_calls == [0]


def test_ptg_small_and_cgroup_clamp(monkeypatch) -> None:
    """Map PTGSmall to SMALL class and clamp default compiler budget to cgroup memory."""
    monkeypatch.setenv("HLTHPRT_ACTIVE_WORKER_CLASS", "process.PTGSmall")
    monkeypatch.setenv("HLTHPRT_PTG2_V4_GRAPH_MAX_ESTIMATED_MODEL_BYTES_SMALL", "2147483648")
    assert (
        admission.graph_admission_environment_name(ptg2_v4_graph_compiler.PTG2_V4_GRAPH_MAX_MODEL_BYTES_ENV)
        == "HLTHPRT_PTG2_V4_GRAPH_MAX_ESTIMATED_MODEL_BYTES_SMALL"
    )
    assert ptg2_v4_graph_compiler._default_max_estimated_model_bytes() == 2 * 1024**3

    monkeypatch.delenv("HLTHPRT_PTG2_V4_GRAPH_MAX_ESTIMATED_MODEL_BYTES_SMALL", raising=False)
    monkeypatch.delenv("HLTHPRT_PTG2_V4_GRAPH_MAX_ESTIMATED_MODEL_BYTES", raising=False)
    monkeypatch.setattr(ptg2_v4_graph_compiler, "_finite_process_memory_limit_bytes", lambda: 4 * 1024**3)
    assert ptg2_v4_graph_compiler._default_max_estimated_model_bytes() == 3 * 1024**3

    monkeypatch.setattr(ptg2_v4_graph_compiler, "_finite_process_memory_limit_bytes", lambda: 16 * 1024**3)
    assert ptg2_v4_graph_compiler._default_max_estimated_model_bytes() == 12 * 1024**3

    monkeypatch.setattr(ptg2_v4_graph_compiler, "_finite_process_memory_limit_bytes", lambda: 32 * 1024**3)
    assert (
        ptg2_v4_graph_compiler._default_max_estimated_model_bytes()
        == ptg2_v4_graph_compiler.PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES
    )


def test_shared_lock_migration_sql_contract(monkeypatch) -> None:
    """Verify shared lifecycle lock migration uses shared advisory locks and zero table locks."""
    migration_path = _ROOT / "alembic" / "versions" / "20261230120000_ptg2_v4_shared_lifecycle_lock.py"
    spec = importlib.util.spec_from_file_location("ptg2_v4_shared_lifecycle_lock", migration_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    upgrade_statements: list[str] = []
    downgrade_statements: list[str] = []
    monkeypatch.setattr(module.op, "execute", upgrade_statements.append)
    module.upgrade()
    monkeypatch.setattr(module.op, "execute", downgrade_statements.append)
    module.downgrade()

    assert len(upgrade_statements) == 2
    assert all(
        "pg_advisory_xact_lock_shared(hashtext('ptg2_source_pointer_gc_v1'))" in stmt for stmt in upgrade_statements
    )
    assert all(
        "LOCK TABLE" not in stmt and "ALTER TABLE" not in stmt and "DROP TRIGGER" not in stmt
        for stmt in upgrade_statements
    )
    assert len(downgrade_statements) == 2
    assert all("pg_advisory_xact_lock(hashtext('ptg2_source_pointer_gc_v1'))" in stmt for stmt in downgrade_statements)


def test_finalizer_publish_keeps_lock_timeout() -> None:
    """Ensure finalizer publish never clears lock_timeout to zero."""
    source = Path(ptg2_v4_finalizer_publish.__file__).read_text(encoding="utf-8")
    assert "set_config('lock_timeout', '0'" not in source
    assert ptg2_lifecycle_lock.PTG2_LIFECYCLE_LOCK_TIMEOUT == "500ms"


def test_devops_scripts_support_v4_defaults() -> None:
    """Verify rebuild CLI defaults and strict cutover readiness support V4 generation."""
    parser = ptg2_rebuild_snapshot_from_options._build_parser()
    parsed_default = parser.parse_args(["--snapshot-id", "snap-1"])
    assert parsed_default.keep_partial_artifacts is False
    assert parsed_default.provider_graph_v4 is None
    assert parser.parse_args(["--snapshot-id", "snap-1", "--no-provider-graph-v4"]).provider_graph_v4 is False
    assert parser.parse_args(["--snapshot-id", "snap-1", "--provider-graph-v4"]).provider_graph_v4 is True

    cutover_source = Path(ptg2_strict_v3_cutover_ready.__file__).read_text(encoding="utf-8")
    assert "shared_blocks_v4" in cutover_source


@pytest.mark.asyncio
async def test_audit_rejects_corrupt_reverse_edges() -> None:
    """Fail V4 witness audit when reverse NPI group or pattern indexes are missing edges."""
    candidate, witnesses = _audit_witness_fixture()
    valid_prefix_rows = (
        {
            "provider_set_key": 5,
            "member_count": 1,
            "member_digest": ptg2_v4_audit._v4_npi_prefix_digest((4,)),
        },
    )
    with pytest.raises(RuntimeError, match="reverse group index"):
        await ptg2_v4_audit._verified_provider_npis_by_candidate(
            _FakeAuditSession(valid_prefix_rows),
            schema_name="mrf",
            snapshot_key=1,
            candidates=(candidate,),
            witnesses=witnesses,
            reader=_audit_reader("pattern_v1", fail_relation="npi_groups_exact"),
        )
    with pytest.raises(RuntimeError, match="reverse pattern index"):
        await ptg2_v4_audit._verified_provider_npis_by_candidate(
            _FakeAuditSession(valid_prefix_rows),
            schema_name="mrf",
            snapshot_key=1,
            candidates=(candidate,),
            witnesses=witnesses,
            reader=_audit_reader("pattern_v1", fail_relation="npi_patterns"),
        )


@pytest.mark.asyncio
async def test_audit_rejects_corrupt_prefix_overrides() -> None:
    """Fail V4 witness audit when prefix override metadata is forged, incomplete, or missing."""
    candidate, witnesses = _audit_witness_fixture()
    valid_prefix_rows = (
        {
            "provider_set_key": 5,
            "member_count": 1,
            "member_digest": ptg2_v4_audit._v4_npi_prefix_digest((4,)),
        },
    )
    with pytest.raises(RuntimeError, match="failed authentication"):
        await ptg2_v4_audit._verified_provider_npis_by_candidate(
            _FakeAuditSession(valid_prefix_rows),
            schema_name="mrf",
            snapshot_key=1,
            candidates=(candidate,),
            witnesses=witnesses,
            reader=_audit_reader("direct_v1", prefix_members=(99,)),
        )
    wrong_witness_rows = (
        {
            "provider_set_key": 5,
            "member_count": 1,
            "member_digest": ptg2_v4_audit._v4_npi_prefix_digest((99,)),
        },
    )
    with pytest.raises(RuntimeError, match="absent from its complete NPI prefix"):
        await ptg2_v4_audit._verified_provider_npis_by_candidate(
            _FakeAuditSession(wrong_witness_rows),
            schema_name="mrf",
            snapshot_key=1,
            candidates=(candidate,),
            witnesses=witnesses,
            reader=_audit_reader("direct_v1", prefix_members=(99,)),
        )
    with pytest.raises(RuntimeError, match="missing required NPI prefix rows"):
        await ptg2_v4_audit._verified_provider_npis_by_candidate(
            _FakeAuditSession(()),
            schema_name="mrf",
            snapshot_key=1,
            candidates=(candidate,),
            witnesses=witnesses,
            reader=_audit_reader("direct_v1"),
        )


@pytest.mark.asyncio
async def test_parse_cleans_scratch_on_error(tmp_path: Path, monkeypatch) -> None:
    """Clean up per-file scratch when post-scan sidecar collection raises."""
    temp_root = tmp_path / "tmp"
    artifact_root = tmp_path / "artifacts"
    temp_root.mkdir()
    artifact_root.mkdir()
    source_file = tmp_path / "rates.json"
    source_file.write_text("{}", encoding="utf-8")

    monkeypatch.setenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", "true")
    monkeypatch.setattr(process_ptg, "ptg2_temp_parent", lambda: temp_root)
    monkeypatch.setattr(process_ptg, "resolve_ptg2_artifact_dir", lambda: artifact_root)
    monkeypatch.setattr(process_ptg, "_push_ptg2_objects", AsyncMock())
    monkeypatch.setattr(process_ptg, "flush_error_log", AsyncMock())
    monkeypatch.setattr(
        process_ptg,
        "_build_ptg2_provider_membership_sidecars",
        AsyncMock(return_value={"npi_count": 1}),
    )

    async def fake_scan(*_args, **_kwargs):
        yield "manifest_provider_group_tax_identity_sidecar_file", {"path": "tax.ptg2tax"}

    def fail_collect(*_args, **_kwargs):
        raise RuntimeError("sidecar collection boom")

    monkeypatch.setattr(process_ptg, "_aiter_compact_serving_records_rust", fake_scan)
    monkeypatch.setattr(process_ptg, "_collect_ptg2_manifest_sidecar_artifacts", fail_collect)

    source_version: Any = SimpleNamespace(
        raw_sha256="a" * 64,
        logical_sha256="b" * 64,
        source_file_version_id="ver-1",
        original_url="https://example.test/rates.json",
        canonical_url="https://example.test/rates.json",
    )
    with pytest.raises(RuntimeError, match="sidecar collection boom"):
        await process_ptg._parse_strict_v3_file(
            str(source_file),
            1,
            {"reporting_entity_name": "Acme"},
            [{"plan_id": "plan-1", "plan_name": "Plan 1", "plan_id_type": "HIOS", "plan_market_type": "individual"}],
            False,
            object,
            "https://example.test/rates.json",
            source_version,
            "snap-1",
            "c" * 64,
            datetime.date(2026, 12, 1),
            ptg2_manifest_stage_table="stage_tbl",
        )
    assert list(temp_root.iterdir()) == []
    assert list((artifact_root / "serving").iterdir()) == []


@pytest.mark.asyncio
async def test_preflight_toc_in_network_gate(monkeypatch) -> None:
    """Reject TOC-discovered in-network jobs before stage table creation or MRF download."""
    monkeypatch.delenv("HLTHPRT_PTG2_PROVIDER_GRAPH_V4", raising=False)
    monkeypatch.delenv("HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID", raising=False)
    monkeypatch.delenv("HLTHPRT_PTG2_TIN_TOKEN_SECRET_FILE", raising=False)

    stage_called = AsyncMock(side_effect=AssertionError("stage table must not be created before V4 preflight"))
    download_called = AsyncMock(side_effect=AssertionError("MRF download must not run before V4 preflight"))

    async def fake_toc(*_args, **_kwargs):
        return [{"type": "in_network", "url": "https://example.test/rates.json.gz"}]

    monkeypatch.setattr(process_ptg, "ensure_database", AsyncMock())
    monkeypatch.setattr(process_ptg, "require_ptg2_runtime_schema_ready", AsyncMock())
    monkeypatch.setattr(process_ptg, "_current_source_snapshot_id", AsyncMock(return_value=None))
    monkeypatch.setattr(process_ptg, "_push_ptg2_objects", AsyncMock(return_value=None))
    monkeypatch.setattr(process_ptg, "_prepare_ptg_tables", AsyncMock(return_value={"ImportLog": "log"}))
    monkeypatch.setattr(process_ptg, "_process_table_of_contents", fake_toc)
    monkeypatch.setattr(process_ptg, "_create_serving_stage_table", stage_called)
    monkeypatch.setattr(process_ptg, "_iter_downloaded_ptg_jobs", download_called)

    with pytest.raises(RuntimeError, match="HLTHPRT_PTG2_TIN_TOKEN_POLICY_ID"):
        await process_ptg.main(
            toc_urls=["https://example.test/index.json"],
            import_month="2026-12",
            import_id="toc_preflight_in_network",
            source_key="toc_preflight_in_network",
        )
    stage_called.assert_not_awaited()
    download_called.assert_not_awaited()


async def _setup_shared_lock_schema(admin, schema_name: str, schema: str) -> None:
    """Apply the stale metadata and shared lifecycle lock migrations into a test schema."""
    from tests.ptg2_v4_stale_metadata_postgres_support import (
        _load_attempt_migration,
        _migration_sql,
        create_stale_schema,
    )

    await create_stale_schema(admin, schema_name)
    for migration_file in (
        "20260801140000_ptg2_legacy_v3_metadata_reconcile.py",
        "20261230120000_ptg2_v4_shared_lifecycle_lock.py",
    ):
        async with admin.transaction():
            for statement in _migration_sql(_load_attempt_migration(migration_file), schema_name):
                await admin.execute(statement)
    for snap_id, run_id in (("snap-a", "run-a"), ("snap-b", "run-b")):
        await admin.execute(
            f"INSERT INTO {schema}.ptg2_import_run (import_run_id, status) VALUES ($1, 'running')",
            run_id,
        )
        await admin.execute(
            f"INSERT INTO {schema}.ptg2_snapshot (snapshot_id, import_run_id, status) VALUES ($1, $2, 'building')",
            snap_id,
            run_id,
        )


async def _verify_shared_lock_downgrade(admin, schema_name: str) -> None:
    """Verify migration downgrade restores exclusive advisory lock acquisition."""
    from tests.ptg2_v4_stale_metadata_postgres_support import (
        _load_attempt_migration,
        _OperationRecorder,
    )

    migration = _load_attempt_migration("20261230120000_ptg2_v4_shared_lifecycle_lock.py")
    recorder = _OperationRecorder()
    original_op, original_schema = migration.op, migration._schema
    migration.op, migration._schema = recorder, (lambda: schema_name)
    try:
        migration.downgrade()
    finally:
        migration.op, migration._schema = original_op, original_schema
    async with admin.transaction():
        for statement in recorder.statements:
            await admin.execute(statement)
    func_src = await admin.fetchval(
        "SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = $1 AND p.proname = 'lock_ptg2_v4_attempt_lifecycle'",
        schema_name,
    )
    assert "pg_advisory_xact_lock(" in str(func_src)
    assert "pg_advisory_xact_lock_shared(" not in str(func_src)


@pytest.mark.asyncio
async def test_shared_lock_migration_postgres() -> None:
    """Two distinct-source imports holding shared GC locks must not deadlock on attempt guards."""
    import uuid

    import asyncpg

    from tests.ptg2_v4_stale_metadata_postgres_support import drop_stale_schema, postgres_dsn, quoted

    dsn = postgres_dsn()
    schema_name = f"ptg2_shared_lock_{uuid.uuid4().hex[:12]}"
    schema = quoted(schema_name)
    admin = await asyncpg.connect(dsn)
    worker_a = await asyncpg.connect(dsn)
    worker_b = await asyncpg.connect(dsn)
    try:
        await _setup_shared_lock_schema(admin, schema_name, schema)
        async with worker_a.transaction():
            async with worker_b.transaction():
                await worker_a.execute("SET LOCAL lock_timeout = '500ms'")
                await worker_b.execute("SET LOCAL lock_timeout = '500ms'")
                await worker_a.execute("SELECT pg_advisory_xact_lock_shared(hashtext('ptg2_source_pointer_gc_v1'))")
                await worker_b.execute("SELECT pg_advisory_xact_lock_shared(hashtext('ptg2_source_pointer_gc_v1'))")
                await asyncio.gather(
                    worker_a.execute(f"SELECT {schema}.guard_ptg2_v4_attempt($1, $2, true)", "snap-a", "run-a"),
                    worker_b.execute(f"SELECT {schema}.guard_ptg2_v4_attempt($1, $2, true)", "snap-b", "run-b"),
                )
                await asyncio.gather(
                    worker_a.execute(
                        f"UPDATE {schema}.ptg2_snapshot SET status = 'building' WHERE snapshot_id = $1", "snap-a"
                    ),
                    worker_b.execute(
                        f"UPDATE {schema}.ptg2_snapshot SET status = 'building' WHERE snapshot_id = $1", "snap-b"
                    ),
                )
        async with worker_a.transaction():
            await worker_a.execute("SELECT pg_advisory_xact_lock(hashtext('ptg2_source_pointer_gc_v1'))")
            async with worker_b.transaction():
                await worker_b.execute("SET LOCAL lock_timeout = '50ms'")
                with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
                    await worker_b.execute(f"SELECT {schema}.guard_ptg2_v4_attempt($1, $2, true)", "snap-b", "run-b")
        await _verify_shared_lock_downgrade(admin, schema_name)
    finally:
        await worker_a.close()
        await worker_b.close()
        await admin.close()
        await drop_stale_schema(dsn, schema_name)
