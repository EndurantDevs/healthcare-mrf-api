# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed process.profiles.florida_mqa package."""

from __future__ import annotations

import importlib
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import Column, MetaData, String, Table

from process.profiles import florida_mqa as package
from process.profiles.florida_mqa.pipeline_config import _parse_import_config

facade = importlib.import_module("process.florida_mqa_profile")

_SUBMODULES = (
    "process.profiles.florida_mqa",
    "process.profiles.florida_mqa.compat",
    "process.profiles.florida_mqa.constants",
    "process.profiles.florida_mqa.source_schemas",
    "process.profiles.florida_mqa.source_catalog",
    "process.profiles.florida_mqa.client",
    "process.profiles.florida_mqa.parsing",
    "process.profiles.florida_mqa.matching",
    "process.profiles.florida_mqa.fact_builders",
    "process.profiles.florida_mqa.domain_facts",
    "process.profiles.florida_mqa.storage",
    "process.profiles.florida_mqa.guards",
    "process.profiles.florida_mqa.projection",
    "process.profiles.florida_mqa.retention",
    "process.profiles.florida_mqa.pipeline_config",
    "process.profiles.florida_mqa.pipeline",
)


@pytest.mark.parametrize("module_name", _SUBMODULES)
def test_florida_mqa_submodules_import_cleanly(module_name: str) -> None:
    module = importlib.import_module(module_name)
    assert module.__name__ == module_name


def test_florida_mqa_facade_reexports_package_identities() -> None:
    shared_symbols = (
        "PROFILE_SCHEMA_VERSION",
        "FL_MQA_SOURCE_KEY",
        "STANDARD_CATEGORIES",
        "FLORIDA_SOURCES",
        "DEFAULT_SOURCE_KEYS",
        "FloridaSource",
        "FloridaMQAClient",
        "_iter_rows",
        "_artifact_header",
        "_match_master",
        "_facts_for_row",
        "_upsert_rows",
        "_publish_projection_swap",
        "_post_success_retention",
        "import_florida_mqa_profile",
        "process_data",
    )
    for symbol in shared_symbols:
        assert getattr(facade, symbol) is getattr(package, symbol), symbol


def test_florida_mqa_compat_forwards_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    sentinel_time = datetime(2026, 5, 1, 12, 0, 0)
    monkeypatch.setattr(facade, "_utcnow", lambda: sentinel_time)
    monkeypatch.setattr(facade, "DEFAULT_COPY_UPSERT_ENABLED", False)
    monkeypatch.setattr(facade, "DEFAULT_COPY_UPSERT_MIN_ROWS", 123)
    monkeypatch.setattr(facade, "DEFAULT_FAILURE_STATUS_ATTEMPTS", 4)

    assert package._is_copy_upsert_enabled() is False
    assert package._copy_upsert_min_rows() == 123
    assert package._failure_status_attempts() == 4
    status_values = package._failed_status_values({"metrics": {}}, RuntimeError("boom"), None)
    assert status_values["finished_at"] == sentinel_time


def test_florida_mqa_fact_builder_matches_facade_wrapper() -> None:
    artifact = {
        "artifact_id": "art-1",
        "content_sha256": "a" * 64,
        "source_url": "https://example.invalid/source",
    }
    profile_source = facade.FLORIDA_SOURCES["memberships"]
    source_row = {"pro_cde": "1501", "lic_id": "10", "rec_id": "1", "comm_member": "Medical Society"}

    wrapper_fact = facade._fact_payload(
        profile_source,
        source_row,
        run_id="r" * 32,
        record_id="rec-1",
        npi=None,
        artifact=artifact,
        fact_key={"membership": "Medical Society"},
    )
    direct_fact = package.build_fact_payload(
        profile_source,
        source_row,
        package.FactBuildContext(run_id="r" * 32, record_id="rec-1", npi=None, artifact=artifact),
        package.FactBuildOptions(fact_key={"membership": "Medical Society"}),
    )
    assert wrapper_fact == direct_fact


def test_florida_mqa_retained_builder_matches_facade_wrapper() -> None:
    source_row = {"pro_cde": "1501", "lic_id": "10", "rec_id": "1", "comm_member": "Medical Society"}
    wrapper_record = facade._retained_source_record(
        record_id="rec-1",
        run_id="r" * 32,
        artifact_id="art-1",
        source_key="memberships",
        source_record_key="memberships:1501:10:1",
        profession_code="1501",
        license_id="10",
        license_number="ME10",
        raw_payload={"comm_member": "Medical Society"},
        normalized_payload=source_row,
        matched_npi=1234567890,
        match_status="deterministic",
        match_evidence={"method": "profile_master_profession_license_id"},
        row_number=2,
    )
    direct_record = package.build_retained_source_record(
        package.RetainedSourceRecordInput(
            record_id="rec-1",
            run_id="r" * 32,
            artifact_id="art-1",
            source_key="memberships",
            source_record_key="memberships:1501:10:1",
            profession_code="1501",
            license_id="10",
            license_number="ME10",
            raw_payload={"comm_member": "Medical Society"},
            normalized_payload=source_row,
            matched_npi=1234567890,
            match_status="deterministic",
            match_evidence={"method": "profile_master_profession_license_id"},
            row_number=2,
        )
    )
    assert wrapper_record == direct_record


def test_florida_mqa_patched_fact_and_retained_wrappers_are_invoked(monkeypatch: pytest.MonkeyPatch) -> None:
    fact_calls: list[dict[str, Any]] = []
    retained_calls: list[dict[str, Any]] = []

    def fake_fact_payload(profile_source: Any, source_row: Any, **kwargs: Any) -> dict[str, Any]:
        fact_calls.append({"source_key": profile_source.key, "run_id": kwargs["run_id"]})
        return {"fact_id": "patched-fact"}

    def fake_retained_source_record(**kwargs: Any) -> dict[str, Any]:
        retained_calls.append(kwargs)
        return {"record_id": kwargs["record_id"], "patched": True}

    monkeypatch.setattr(facade, "_fact_payload", fake_fact_payload)
    monkeypatch.setattr(facade, "_retained_source_record", fake_retained_source_record)

    artifact = {"artifact_id": "art-1", "content_sha256": "a" * 64, "source_url": "https://example.invalid/source"}
    facts = package._facts_for_row(
        facade.FLORIDA_SOURCES["memberships"],
        {"pro_cde": "1501", "lic_id": "10", "rec_id": "1", "comm_member": "Medical Society"},
        run_id="r" * 32,
        record_id="rec-1",
        npi=1234567890,
        artifact=artifact,
    )
    retained = package.build_retained_source_record(
        package.RetainedSourceRecordInput(
            record_id="rec-1",
            run_id="r" * 32,
            artifact_id="art-1",
            source_key="memberships",
            source_record_key="memberships:1501:10:1",
            profession_code="1501",
            license_id="10",
            license_number="ME10",
            raw_payload={},
            normalized_payload={},
            matched_npi=1234567890,
            match_status="deterministic",
            match_evidence={},
            row_number=2,
        )
    )
    assert facts == [{"fact_id": "patched-fact"}]
    assert fact_calls == [{"source_key": "memberships", "run_id": "r" * 32}]
    assert retained == {"record_id": "rec-1", "patched": True}
    assert len(retained_calls) == 1


@pytest.mark.asyncio
async def test_florida_mqa_process_data_forwards_facade_import_override(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    async def fake_import(**kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        return {"run_id": "test-run"}

    monkeypatch.setattr(facade, "import_florida_mqa_profile", fake_import)
    response = await facade.process_data(sources="profile_master,memberships", max_providers=5, run_id="ctrl-1")
    assert response == {"run_id": "test-run"}
    assert captured["source_keys"] == ["profile_master", "memberships"]
    assert captured["max_providers"] == 5
    assert captured["control_run_id"] == "ctrl-1"
    assert captured["manage_db"] is False
    assert "control_context" not in captured


def test_florida_mqa_config_resolves_dotenv_and_redacts_repr(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    dotenv_paths: list[Path] = []
    monkeypatch.setattr(facade, "load_dotenv", lambda path: dotenv_paths.append(Path(path)))
    monkeypatch.setenv("HLTHPRT_FL_MQA_USERNAME", "user@example.invalid")
    monkeypatch.setenv("HLTHPRT_FL_MQA_PASSWORD", "synthetic-secret")

    config = _parse_import_config(
        source_keys=("profile_master",),
        max_providers=1,
        only_matched=False,
        publish_partial=False,
        allow_volume_drop=False,
        artifact_root=tmp_path,
        control_run_id=None,
        execution_options={"manage_db": False, "control_context": {"secret_token": "hidden"}},
    )
    expected_repo_root = Path(facade.__file__).resolve().parents[1]
    assert dotenv_paths == [expected_repo_root / ".env"]
    assert config.selected_keys == ("profile_master",)
    assert config.is_publish_enabled is False
    rendered = repr(config)
    assert "synthetic-secret" not in rendered
    assert "user@example.invalid" not in rendered
    assert "secret_token" not in rendered


def _build_fake_orm_db(seen_schemas: list[str]) -> SimpleNamespace:
    class FakeStatement:
        def __init__(self, table: Table) -> None:
            seen_schemas.append(str(table.schema))

        def values(self, *_args: Any, **_kwargs: Any) -> FakeStatement:
            return self

        def on_conflict_do_nothing(self, **_kwargs: Any) -> FakeStatement:
            return self

        def returning(self, *_args: Any) -> FakeStatement:
            return self

        def where(self, *_args: Any) -> FakeStatement:
            return self

        async def scalar(self) -> str:
            return "a" * 32

        async def status(self) -> None:
            return None

    @asynccontextmanager
    async def fake_transaction() -> Any:
        yield SimpleNamespace()

    return SimpleNamespace(
        insert=lambda table: FakeStatement(table),
        delete=lambda table: FakeStatement(table),
        scalar=AsyncMock(return_value=0),
        all=AsyncMock(return_value=[]),
        transaction=fake_transaction,
    )


@pytest.mark.asyncio
async def test_florida_mqa_orm_model_overrides_redirect_claim_and_retention(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    metadata = MetaData(schema="isolated_profile_test")
    run_table = Table(
        "provider_profile_import_run",
        metadata,
        Column("run_id", String),
        Column("source_key", String),
        Column("status", String),
        Column("finished_at", String),
    )
    fact_table = Table("provider_profile_fact", metadata, Column("run_id", String))
    source_table = Table("provider_profile_source_record", metadata, Column("run_id", String))
    artifact_table = Table("provider_profile_artifact", metadata, Column("run_id", String))
    projection_table = Table("provider_profile_projection", metadata, Column("npi", String))

    def fake_model(table: Table) -> SimpleNamespace:
        return SimpleNamespace(__table__=table, **{column.name: column for column in table.c})

    for attr_name, table in (
        ("ProviderProfileImportRun", run_table),
        ("ProviderProfileFact", fact_table),
        ("ProviderProfileSourceRecord", source_table),
        ("ProviderProfileArtifact", artifact_table),
        ("ProviderProfileProjection", projection_table),
    ):
        monkeypatch.setattr(facade, attr_name, fake_model(table))

    seen_schemas: list[str] = []
    fake_db = _build_fake_orm_db(seen_schemas)
    monkeypatch.setattr(facade, "db", fake_db)
    protected_mock = AsyncMock(return_value=set())
    monkeypatch.setattr(facade, "protected_projection_run_ids", protected_mock)
    monkeypatch.setattr(
        facade,
        "_remove_retained_directories",
        AsyncMock(return_value={"deleted": [], "missing": [], "errors": {}}),
    )

    await facade._claim_import_run({"run_id": "a" * 32})
    await facade._delete_retained_payload_rows(["b" * 32])
    await facade._post_success_retention(run_id="a" * 32, artifact_root=tmp_path, failed_retention_days=7)

    assert seen_schemas == ["isolated_profile_test"] * 4
    protected_mock.assert_awaited_once_with(
        fake_db,
        "isolated_profile_test",
        "provider_profile_projection",
        "provider_profile_projection_old",
    )


@pytest.mark.asyncio
async def test_florida_mqa_copy_unavailable_override_and_missing_aggregate_raise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class CustomCopyUnavailable(RuntimeError):
        pass

    monkeypatch.setattr(facade, "_CopyUpsertUnavailable", CustomCopyUnavailable)
    with pytest.raises(CustomCopyUnavailable):
        package._copy_records_to_table_driver(SimpleNamespace(raw_connection=SimpleNamespace()))

    monkeypatch.setattr(facade, "db", SimpleNamespace(first=AsyncMock(return_value=None)))
    with pytest.raises(RuntimeError, match="provider_profile_retained_counts_missing"):
        await facade._retained_import_counts("a" * 32)
