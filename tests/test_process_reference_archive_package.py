# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Package structure, facade re-export, and monkeypatch parity tests for ``process.reference_archive``."""

from __future__ import annotations

import asyncio
import importlib
from contextvars import ContextVar
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

SUBMODULE_NAMES = (
    "compat",
    "models",
    "catalog_utils",
    "manifests",
    "source_capture",
    "stage_ownership",
    "nucc_handoff",
    "export_restore",
    "mrf_canonical",
    "activation",
)

GRANDFATHERED_FACADE_FUNCTIONS = (
    "_relation_oid",
    "prepare_nucc_native_publication_stage",
    "_validate_nucc_native_relation",
    "_validate_nucc_native_indexes",
    "_observe_nucc_native_stage",
    "_nucc_retained_inventory",
    "_require_nucc_retained_physical",
    "_require_selected_mrf_catalog",
)

HISTORICAL_FACADE_ALIASES = (
    "catalog_identity",
    "_doctors_cut_savepoint",
    "is_page_index",
    "GENERATION_TABLE",
    "Sequence",
    "TemporaryFile",
    "uuid4",
    "logger",
    "selected_canonical_archive",
    "rollback_terminal_archive",
    "protected_reference_family_publication",
    "compose_model_family_stage",
    "complete_model_family_stage",
)


def test_reference_archive_submodules_import_cleanly() -> None:
    for submodule_name in SUBMODULE_NAMES:
        module = importlib.import_module(f"process.reference_archive.{submodule_name}")
        assert module.__name__ == f"process.reference_archive.{submodule_name}"


def test_reference_archive_facade_reexports_all_symbols() -> None:
    facade = importlib.import_module("process.reference_family_archive")
    package = importlib.import_module("process.reference_archive")
    compat_only_names = {"archive_attr", "archive_logger", "archive_override"}

    for symbol_name in package.__all__:
        if symbol_name in compat_only_names:
            continue
        assert hasattr(facade, symbol_name), f"missing re-export {symbol_name}"
        assert getattr(facade, symbol_name) is getattr(package, symbol_name)

    for fn_name in GRANDFATHERED_FACADE_FUNCTIONS:
        fn = getattr(facade, fn_name)
        assert callable(fn)
        assert fn.__module__ == "process.reference_family_archive"

    for alias_name in HISTORICAL_FACADE_ALIASES:
        assert hasattr(facade, alias_name), f"missing historical alias {alias_name}"


def test_reference_archive_package_size_and_fanout_budgets() -> None:
    repo_root = Path(__file__).resolve().parents[1]
    facade_lines = (repo_root / "process" / "reference_family_archive.py").read_text().splitlines()
    assert len(facade_lines) < 1_500

    package_dir = repo_root / "process" / "reference_archive"
    py_files = sorted(package_dir.glob("*.py"))
    assert len(py_files) <= 20
    for py_file in py_files:
        line_count = len(py_file.read_text().splitlines())
        assert line_count <= 900, f"{py_file.name} has {line_count} lines (> 900)"


@pytest.mark.asyncio
async def test_reference_archive_specs_and_cutover_overrides_apply(monkeypatch: pytest.MonkeyPatch) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    models_mod = importlib.import_module("process.reference_archive.models")
    activation_mod = importlib.import_module("process.reference_archive.activation")

    custom_model = type("CustomRefModel", (), {"__tablename__": "custom_ref_table"})
    custom_spec = models_mod.ReferenceFamilySpec("custom-ref", (custom_model,))
    monkeypatch.setattr(facade, "_SPECS", {"custom-ref": custom_spec})
    assert facade.reference_family_spec("custom-ref") is custom_spec

    frozen_flag: ContextVar[bool] = ContextVar("test_frozen_flag", default=True)
    monkeypatch.setattr(facade, "_FROZEN_CUTOVER", frozen_flag)
    monkeypatch.setattr(facade, "_CUTOVER_WAIT_SECONDS", 2.5)
    before = asyncio.get_running_loop().time()
    deadline = activation_mod.cutover_wait_deadline()
    after = asyncio.get_running_loop().time()
    assert deadline is not None
    assert before + 2.4 <= deadline <= after + 2.6


@pytest.mark.asyncio
async def test_reference_archive_prepare_activation_round_trips_validation_receipt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    dataset_id = UUID(int=7)
    stage_schema = facade.reference_family_stage_schema(dataset_id)
    spec = facade.reference_family_spec("places-zcta")
    model_type = spec.model_types[0]
    table_receipt = facade.ReferenceTableReceipt(
        model_type.__name__,
        model_type.__tablename__,
        "a" * 64,
        12,
    )
    metadata, metadata_sha256 = facade._source_metadata({"release": "2026-01"})
    manifest = facade.ReferenceFamilyManifest(
        "places-zcta",
        (table_receipt,),
        metadata,
        metadata_sha256,
        facade._schema_digest((table_receipt,)),
    )
    ownership = facade.ReferenceFamilyStageOwnership(
        "places-zcta",
        dataset_id,
        stage_schema,
        99,
        ((model_type.__tablename__, 101),),
    )
    fake_session = SimpleNamespace(in_transaction=lambda: True)
    monkeypatch.setattr(facade, "verify_reference_family_stage_ownership", AsyncMock(return_value=ownership))
    monkeypatch.setattr(facade, "_validate_stage_manifest", AsyncMock(return_value=(table_receipt,)))

    receipt = await facade.prepare_reference_family_activation(
        fake_session,
        ownership=ownership,
        manifest=manifest,
        package_id="b" * 64,
        profile_contract=facade.reference_family_profile_contract(manifest),
    )
    serialized = receipt.as_dict()
    assert serialized["contract"] == facade.VALIDATION_CONTRACT
    assert facade.validate_reference_family_validation_receipt(serialized) == receipt


@pytest.mark.asyncio
async def test_reference_archive_incumbent_pairs_honors_facade_relation_oid_patch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    activation_mod = importlib.import_module("process.reference_archive.activation")

    observed_calls: list[tuple[str, str]] = []

    async def fake_relation_oid(_session: object, schema_name: str, table_name: str) -> int:
        observed_calls.append((schema_name, table_name))
        return 42

    monkeypatch.setattr(facade, "_relation_oid", fake_relation_oid)
    spec = facade.reference_family_spec("nucc")
    pairs = await activation_mod._incumbent_pairs(object(), spec, "mrf")
    assert pairs == (("nucc_taxonomy", 42),)
    assert observed_calls == [("mrf", "nucc_taxonomy")]


@pytest.mark.asyncio
async def test_reference_archive_create_model_family_and_stage_schema_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    export_mod = importlib.import_module("process.reference_archive.export_restore")

    executed_statements: list[str] = []
    fake_session = SimpleNamespace(
        in_transaction=lambda: True,
        execute=AsyncMock(side_effect=lambda stmt: executed_statements.append(str(stmt))),
    )
    heaps_mock = AsyncMock()
    monkeypatch.setattr(facade, "create_model_family_archive_schema", AsyncMock(return_value=False))
    monkeypatch.setattr(facade, "model_family_roles", lambda: ("custom_owner", ()))
    monkeypatch.setattr(facade, "_create_model_heaps", heaps_mock)
    monkeypatch.setattr(facade, "reference_family_stage_schema", lambda _dataset_id: "custom_stage_schema")
    monkeypatch.setattr(facade, "capture_model_family_stage_ownership", AsyncMock(return_value="owned"))

    spec = facade.reference_family_spec("nucc")
    await export_mod.precreate_model_family_stage(fake_session, spec, uuid4())

    assert any('CREATE SCHEMA "custom_stage_schema"' in statement for statement in executed_statements)
    heaps_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_reference_archive_timeout_owned_sequences_and_mrf_auxiliary_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    monkeypatch.setattr(facade, "_LOCK_TIMEOUT", "15ms")
    monkeypatch.setattr(facade, "_CAPTURE_TIMEOUT", "42ms")
    monkeypatch.setattr(facade, "_OWNED_SEQUENCES", {"nucc": (("custom_seq", "nucc_taxonomy", "code"),)})

    set_calls: list[tuple[str, str]] = []

    async def fake_set_timeout(_session: object, setting: str, setting_value: str) -> None:
        set_calls.append((setting, setting_value))

    monkeypatch.setattr(facade, "_timeout_value", AsyncMock(return_value="2s"))
    monkeypatch.setattr(facade, "_set_local_timeout", fake_set_timeout)
    async with facade._bounded_capture(SimpleNamespace()):
        assert ("lock_timeout", "15ms") in set_calls
        assert ("statement_timeout", "42ms") in set_calls
    assert facade._declared_owner_columns(facade.reference_family_spec("nucc"), "nucc_taxonomy") == {"code"}

    mrf_spec = facade.reference_family_spec("mrf")
    table_receipts = tuple(
        facade.ReferenceTableReceipt(model.__name__, model.__tablename__, "a" * 64, 1) for model in mrf_spec.model_types
    )
    mrf_manifest = facade.ReferenceFamilyManifest(
        "mrf",
        table_receipts,
        {"release": "2026-01"},
        "b" * 64,
        facade._schema_digest(table_receipts),
        auxiliary=None,
    )
    with pytest.raises(facade.ReferenceFamilyArchiveError, match="MRF canonical auxiliary receipt is invalid"):
        facade.reference_family_profile_contract(mrf_manifest)


@pytest.mark.asyncio
async def test_reference_archive_asyncio_and_canonical_schema_identity_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    facade = importlib.import_module("process.reference_family_archive")
    fake_clock = SimpleNamespace(get_running_loop=lambda: SimpleNamespace(time=lambda: 12.5))
    monkeypatch.setattr(facade, "asyncio", fake_clock)
    copier = AsyncMock(return_value=10)
    remaining = await facade._copy_source_projection(
        SimpleNamespace(),
        facade.ReferenceFamilySourceCopy(copier, 100, 30),
        "SELECT 1",
        "stage",
        "rows",
        ("id",),
        100,
        20.0,
    )
    assert remaining == 90
    assert copier.await_args is not None
    assert copier.await_args.kwargs["timeout"] == 7.5

    schema_digest = "e" * 64
    schema_identity_mock = AsyncMock(return_value=schema_digest)
    monkeypatch.setattr(facade, "canonical_schema_identity", schema_identity_mock)
    monkeypatch.setattr(facade, "_relation_oid", AsyncMock(return_value=42))
    monkeypatch.setattr(facade, "archive_table_name", lambda: "canonical_rows")
    fake_session = SimpleNamespace(scalar=AsyncMock(return_value=3))
    receipt = await facade._canonical_table_receipt(
        fake_session,
        "mrf",
        "source_schema",
        facade.reference_family_spec("mrf").model_types[0],
    )
    assert receipt.schema_sha256 == schema_digest
    schema_identity_mock.assert_awaited_once_with(fake_session, 42, "source_schema")
