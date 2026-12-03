# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit coverage for non-blocking storage retention sweep orchestration and deferral paths."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import asyncpg
import pytest

from process import storage_retention_sweep as sweep
from process.network_generation_retirement import NetworkGenerationRetirementError


class _FakeConnection:
    """In-memory asyncpg stand-in covering advisory locks, queries, drops, and lock errors."""

    def __init__(self, **overrides) -> None:
        self.is_sweep_locked = overrides.get("is_sweep_locked", True)
        self.existing_relations = set(overrides.get("existing_relations") or ())
        self.has_active_request = overrides.get("has_active_request", False)
        self.head_generation = overrides.get("head_generation", 9)
        self.candidates = list(overrides.get("candidates") or ())
        self.inventory_tokens_by_table = dict(overrides.get("inventory_tokens_by_table") or {})
        self.catalog_schemas = list(overrides.get("catalog_schemas") or ())
        self.catalog_tokens_by_schema = dict(overrides.get("catalog_tokens_by_schema") or {})
        self.retention_entries = list(overrides.get("retention_entries") or ())
        self.approved_tokens = list(overrides.get("approved_tokens") or ())
        self.approved_edition_ids = list(overrides.get("approved_edition_ids") or ())
        self.binding_editions = list(overrides.get("binding_editions") or ())
        self.superseded_catalogs = list(overrides.get("superseded_catalogs") or ())
        self.retained_tables = list(overrides.get("retained_tables") or ())
        self.has_openaddresses_recovery = overrides.get("has_openaddresses_recovery", False)
        self.edition_pointers = list(overrides.get("edition_pointers") or ())
        self.directory_edition_schemas = list(overrides.get("directory_edition_schemas") or ())
        self.stale_editions = set(overrides.get("stale_editions") or ())
        self.orphan_schemas = list(overrides.get("orphan_schemas") or ())
        self.locked_tables = set(overrides.get("locked_tables") or ())
        self.locked_schemas = set(overrides.get("locked_schemas") or ())
        self.drop_fail_tokens = set(overrides.get("drop_fail_tokens") or ())
        self.views_by_schema = dict(overrides.get("views_by_schema") or {})
        self.tables_by_schema = dict(overrides.get("tables_by_schema") or {})
        self.statements: list[str] = []
        self.rolled_back = 0

    @asynccontextmanager
    async def transaction(self):
        try:
            yield
        except BaseException:
            self.rolled_back += 1
            raise

    async def fetchval(self, sql: str, *args):
        self.statements.append(sql)
        if "pg_try_advisory_lock" in sql:
            return self.is_sweep_locked
        if "to_regclass" in sql:
            return args[0] in self.existing_relations
        if "registry_publication_request" in sql:
            return self.has_active_request
        if "network_serving_control" in sql:
            return self.head_generation
        if sweep._OPENADDRESSES_RECOVERY_REGEX in args:
            return self.has_openaddresses_recovery
        if "provider_directory_endpoint_dataset" in sql:
            return any(f'"{schema_name}".' in sql for schema_name in self.stale_editions)
        return None

    async def fetch(self, sql: str, *args):
        self.statements.append(sql)
        if "pg_catalog.pg_locks" in sql and "c.relname=ANY" in sql:
            return [{"relname": name} for name in args[1] if name in self.locked_tables]
        if "pg_catalog.pg_locks" in sql and "n.nspname=ANY" in sql:
            return [{"nspname": name} for name in args[0] if name in self.locked_schemas]
        if "network_membership_candidate" in sql and "validation_json" in sql:
            return self.candidates
        if "network_source_inventory" in sql or "network_source_contribution" in sql:
            for table_key, tokens in self.inventory_tokens_by_table.items():
                if table_key in sql:
                    return [{"token": token} for token in tokens]
            return []
        if "registry_fhir_catalog_source" in sql:
            for catalog_schema, tokens in self.catalog_tokens_by_schema.items():
                if f'"{catalog_schema}".' in sql:
                    return [{"token": token} for token in tokens]
            return []
        if "SELECT s.metadata_generation,s.schema_name" in sql:
            return list(self.superseded_catalogs)
        if "hp_snapshot_retention." in sql:
            return self.retention_entries
        if "registry_approved_record" in sql and "edition_id" in sql:
            return [{"edition_id": edition_id} for edition_id in self.approved_edition_ids]
        if "registry_approved_record" in sql:
            return [{"token": token} for token in self.approved_tokens]
        if "registry_network_binding" in sql:
            return [{"edition_id": edition_id} for edition_id in self.binding_editions]
        if 'SELECT schema_name FROM "registry".registry_fhir_catalog_snapshot' in sql:
            return [{"schema_name": name} for name in self.catalog_schemas]
        if "c.relkind='r' AND c.relname ~ $2" in sql:
            return [{"relname": name} for name in self.retained_tables]
        if "provider_directory_editions.current_edition" in sql:
            return self.edition_pointers
        if "pg_catalog.pg_namespace WHERE nspname ~ $1" in sql:
            names = self.directory_edition_schemas if args[0] == sweep._DIRECTORY_EDITION_REGEX else self.orphan_schemas
            return [{"nspname": name} for name in names]
        if "c.relkind='v'" in sql:
            return [{"relname": name} for name in self.views_by_schema.get(args[0], ())]
        if "c.relkind IN ('r','p')" in sql:
            return [{"relname": name} for name in self.tables_by_schema.get(args[0], ())]
        return []

    async def execute(self, sql: str, *args):
        self.statements.append(sql)
        if any(token in sql for token in self.drop_fail_tokens):
            raise asyncpg.LockNotAvailableError("busy")


def _full_relations() -> set[str]:
    return {
        '"registry".network_serving_control',
        '"registry".network_serving_manifest',
        '"registry".registry_fhir_catalog_snapshot',
        '"registry".network_membership_candidate',
        '"registry".registry_publication_request',
        '"registry".registry_approved_record',
        '"registry".registry_network_binding',
        "hp_snapshot_retention.preparation",
        "hp_snapshot_retention.relation",
        "hp_snapshot_retention.preparation_relation",
        '"mrf"."openaddresses_geocode"',
        '"mrf"."openaddresses_geocode_old"',
        "provider_directory_editions.current_edition",
    }


def _execute_fixture_connection() -> tuple[_FakeConnection, dict[str, str]]:
    names_by_role = {
        "dead_addr": "entity_address_unified_retained_" + "b" * 24,
        "busy_addr": "entity_address_unified_prev_20261201",
        "fail_addr": "entity_address_unified_prev_20261130",
        "dead_typed": "registry_fhir_typed_" + "2" * 32,
        "busy_typed": "registry_fhir_typed_" + "c" * 32,
        "fail_typed": "registry_fhir_typed_" + "d" * 32,
        "dead_edition": "directory_edition_" + "5" * 32,
        "busy_edition": "directory_edition_" + "e" * 32,
        "superseded_cat": "fhir_catalog_" + "7" * 32,
        "busy_cat": "fhir_catalog_" + "f" * 32,
    }
    relations = _full_relations() | {
        f'"{names_by_role["dead_edition"]}"."provider_directory_endpoint_dataset"',
        f'"{names_by_role["busy_edition"]}"."provider_directory_endpoint_dataset"',
    }
    connection = _FakeConnection(
        existing_relations=relations,
        superseded_catalogs=[
            {"metadata_generation": "meta_old", "schema_name": names_by_role["superseded_cat"]},
            {"metadata_generation": "meta_busy", "schema_name": names_by_role["busy_cat"]},
        ],
        retained_tables=[names_by_role["dead_addr"], names_by_role["busy_addr"], names_by_role["fail_addr"]],
        directory_edition_schemas=[names_by_role["dead_edition"], names_by_role["busy_edition"]],
        stale_editions={names_by_role["dead_edition"], names_by_role["busy_edition"]},
        orphan_schemas=[names_by_role["dead_typed"], names_by_role["busy_typed"], names_by_role["fail_typed"]],
        locked_tables={names_by_role["busy_addr"]},
        locked_schemas={names_by_role["busy_typed"], names_by_role["busy_edition"], names_by_role["busy_cat"]},
        drop_fail_tokens={names_by_role["fail_addr"], names_by_role["fail_typed"]},
        views_by_schema={names_by_role["dead_typed"]: ["v_helper"]},
        tables_by_schema={
            names_by_role["dead_typed"]: ["t_helper"],
            names_by_role["superseded_cat"]: ["registry_fhir_catalog_source"],
        },
    )
    return connection, names_by_role


@pytest.mark.asyncio
async def test_sweep_skips_when_advisory_lock_is_busy():
    connection = _FakeConnection(is_sweep_locked=False)
    report_by_field = await sweep.run_storage_retention_sweep(
        connection, control_schema="registry", should_execute=True
    )
    assert report_by_field == {"state": "sweep_already_running", "steps": {}}


@pytest.mark.asyncio
async def test_sweep_dry_run_lists_all_categories_and_protects_referenced(monkeypatch):
    kept_addr = "entity_address_unified_retained_" + "a" * 24
    dead_addr = "entity_address_unified_retained_" + "b" * 24
    kept_typed = "registry_fhir_typed_" + "1" * 32
    dead_typed = "registry_fhir_typed_" + "2" * 32
    kept_edition = "directory_edition_" + "3" * 32
    prev_edition = "directory_edition_" + "4" * 32
    dead_edition = "directory_edition_" + "5" * 32
    fresh_edition = "directory_edition_" + "6" * 32
    superseded_cat = "fhir_catalog_" + "7" * 32
    kept_cand = "network_candidate_" + "8" * 32
    kept_cat = "fhir_catalog_" + "9" * 32

    relations = _full_relations() | {
        f'"{kept_cand}"."network_source_inventory"',
        f'"{kept_cat}"."registry_fhir_catalog_source"',
        f'"{dead_edition}"."provider_directory_endpoint_dataset"',
        f'"{fresh_edition}"."provider_directory_endpoint_dataset"',
    }
    connection = _FakeConnection(
        existing_relations=relations,
        candidates=[{"schema_name": kept_cand, "validation_text": kept_addr, "recipes_text": ""}],
        inventory_tokens_by_table={f'"{kept_cand}"."network_source_inventory"': [kept_typed]},
        catalog_schemas=[kept_cat],
        catalog_tokens_by_schema={kept_cat: []},
        retention_entries=[{"schema_name": None, "table_name": None}],
        superseded_catalogs=[{"metadata_generation": "meta_old", "schema_name": superseded_cat}],
        retained_tables=[kept_addr, dead_addr],
        edition_pointers=[{"schema_name": kept_edition, "previous_schema_name": prev_edition}],
        directory_edition_schemas=[kept_edition, prev_edition, dead_edition, fresh_edition],
        stale_editions={dead_edition},
        orphan_schemas=[kept_typed, dead_typed],
    )
    monkeypatch.setattr(
        sweep,
        "retire_superseded_network_generations",
        AsyncMock(return_value={"state": "listed", "generation_ids": [1]}),
    )
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "listed", "schemas": []})
    )

    report_by_field = await sweep.run_storage_retention_sweep(
        connection, control_schema="registry", should_execute=False
    )
    assert report_by_field["state"] == "dry_run"
    steps = report_by_field["steps"]
    assert steps["network_generations"] == {"state": "listed", "generation_ids": [1]}
    assert steps["superseded_published_catalogs"] == {"state": "listed", "schemas": [superseded_cat]}
    assert steps["retained_address_tables"] == {"state": "listed", "tables": [dead_addr]}
    assert steps["openaddresses_old_table"] == {"state": "listed", "tables": ["openaddresses_geocode_old"]}
    assert steps["superseded_directory_editions"] == {"state": "listed", "schemas": [dead_edition]}
    assert steps["orphaned_capture_schemas"] == {"state": "listed", "schemas": [dead_typed]}
    assert not any(sql.startswith(("DROP", "DELETE")) for sql in connection.statements)


@pytest.mark.asyncio
async def test_sweep_execute_drops_unreferenced_and_defers_locked_or_contended(monkeypatch):
    connection, names_by_role = _execute_fixture_connection()
    monkeypatch.setattr(
        sweep,
        "retire_superseded_network_generations",
        AsyncMock(side_effect=NetworkGenerationRetirementError("network_retirement_pin_or_writer_active")),
    )
    monkeypatch.setattr(
        sweep,
        "retire_unpublished_fhir_catalog_candidates",
        AsyncMock(return_value={"state": "retired", "schemas": [], "deferred": []}),
    )

    report_by_field = await sweep.run_storage_retention_sweep(
        connection, control_schema="registry", should_execute=True
    )
    assert report_by_field["state"] == "executed"
    steps = report_by_field["steps"]
    assert steps["network_generations"]["state"] == "deferred"
    assert steps["superseded_published_catalogs"] == {
        "state": "retired",
        "schemas": [names_by_role["superseded_cat"]],
        "deferred": [names_by_role["busy_cat"]],
    }
    assert steps["retained_address_tables"] == {
        "state": "retired",
        "tables": [names_by_role["dead_addr"]],
        "deferred": [names_by_role["busy_addr"], names_by_role["fail_addr"]],
    }
    assert steps["openaddresses_old_table"] == {
        "state": "retired",
        "tables": ["openaddresses_geocode_old"],
        "deferred": [],
    }
    assert steps["superseded_directory_editions"] == {
        "state": "retired",
        "schemas": [names_by_role["dead_edition"]],
        "deferred": [names_by_role["busy_edition"]],
    }
    assert steps["orphaned_capture_schemas"] == {
        "state": "retired",
        "schemas": [names_by_role["dead_typed"]],
        "deferred": [names_by_role["busy_typed"], names_by_role["fail_typed"]],
    }
    assert any("DROP VIEW" in sql and names_by_role["dead_typed"] in sql for sql in connection.statements)
    assert any("DROP TABLE" in sql and names_by_role["dead_addr"] in sql for sql in connection.statements)
    assert any("DROP SCHEMA IF EXISTS" in sql and names_by_role["dead_edition"] in sql for sql in connection.statements)


@pytest.mark.asyncio
async def test_sweep_defers_when_publication_request_or_recovery_is_active(monkeypatch):
    connection = _FakeConnection(
        existing_relations=_full_relations(),
        has_active_request=True,
        has_openaddresses_recovery=True,
        head_generation=None,
    )
    monkeypatch.setattr(
        sweep,
        "retire_unpublished_fhir_catalog_candidates",
        AsyncMock(return_value={"state": "retired", "schemas": [], "deferred": []}),
    )
    report_by_field = await sweep.run_storage_retention_sweep(
        connection, control_schema="registry", should_execute=True
    )
    steps = report_by_field["steps"]
    assert steps["network_generations"] == {"state": "skipped", "reason": "head_missing"}
    assert steps["superseded_published_catalogs"]["reason"] == "publication_request_active"
    assert steps["retained_address_tables"]["reason"] == "publication_request_active"
    assert steps["openaddresses_old_table"]["reason"] == "recovery_table_present"
    assert steps["superseded_directory_editions"]["reason"] == "publication_request_active"
    assert steps["orphaned_capture_schemas"]["reason"] == "publication_request_active"


@pytest.mark.asyncio
async def test_sweep_skips_missing_optional_tables_and_handles_locked_openaddresses():
    connection = _FakeConnection(
        existing_relations={'"mrf"."openaddresses_geocode"', '"mrf"."openaddresses_geocode_old"'},
        locked_tables={"openaddresses_geocode_old"},
    )
    report_by_field = await sweep.run_storage_retention_sweep(
        connection, control_schema="registry", should_execute=True
    )
    steps = report_by_field["steps"]
    assert steps["network_generations"] == {"state": "skipped", "reason": "control_table_missing"}
    assert steps["unpublished_fhir_catalogs"] == {"state": "skipped", "reason": "catalog_tables_missing"}
    assert steps["openaddresses_old_table"] == {
        "state": "deferred",
        "tables": [],
        "deferred": ["openaddresses_geocode_old"],
    }
    assert steps["superseded_directory_editions"] == {
        "state": "skipped",
        "reason": "pointer_table_missing",
        "schemas": [],
    }


def test_sweep_cli_validates_arguments_and_prints_json(monkeypatch, capsys):
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--keep-recent", "0"])
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--stale-hours", "0"])

    fake_connection = object()

    @asynccontextmanager
    async def acquire_driver():
        yield fake_connection

    fake_db = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), acquire_driver=acquire_driver)
    run_mock = AsyncMock(return_value={"state": "executed", "steps": {}})
    monkeypatch.setattr("db.connection.db", fake_db)
    monkeypatch.setattr(sweep, "run_storage_retention_sweep", run_mock)

    sweep.sweep_cli_entrypoint(["--execute", "--keep-recent", "3", "--stale-hours", "24", "--control-schema", "reg"])
    output_by_field = json.loads(capsys.readouterr().out)
    assert output_by_field == {"state": "executed", "steps": {}}
    run_mock.assert_awaited_once_with(
        fake_connection,
        data_schema="mrf",
        control_schema="reg",
        keep_recent=3,
        stale_after=timedelta(hours=24),
        should_execute=True,
    )
    fake_db.connect.assert_awaited_once()
    fake_db.disconnect.assert_awaited_once()


@pytest.mark.asyncio
async def test_binding_edition_uuid_protects_capture_schema_and_failed_catalog_drop_retries(monkeypatch):
    from uuid import UUID

    bound_uuid = UUID("11111111-2222-3333-4444-555555555555")
    approved_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    kept_capture = "registry_fhir_capture_" + bound_uuid.hex
    approved_capture = "registry_fhir_capture_" + UUID(approved_uuid).hex
    orphan_capture = "registry_fhir_capture_" + "9" * 32
    retry_cat = "fhir_catalog_" + "7" * 32

    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    connection = _FakeConnection(
        existing_relations=_full_relations(),
        approved_edition_ids=[approved_uuid, "not-a-uuid", None],
        binding_editions=[bound_uuid],
        superseded_catalogs=[{"metadata_generation": "meta_retry", "schema_name": retry_cat}],
        orphan_schemas=[kept_capture, approved_capture, orphan_capture],
        drop_fail_tokens={retry_cat},
    )
    first_report = await sweep.run_storage_retention_sweep(connection, control_schema="registry", should_execute=True)
    assert first_report["steps"]["orphaned_capture_schemas"]["schemas"] == [orphan_capture]
    assert first_report["steps"]["superseded_published_catalogs"] == {
        "state": "retired",
        "schemas": [],
        "deferred": [retry_cat],
    }
    assert connection.rolled_back == 1

    connection.drop_fail_tokens.clear()
    second_report = await sweep.run_storage_retention_sweep(connection, control_schema="registry", should_execute=True)
    assert second_report["steps"]["superseded_published_catalogs"] == {
        "state": "retired",
        "schemas": [retry_cat],
        "deferred": [],
    }
