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

from process import network_address_artifact
from process import storage_retention_sweep as sweep
from process.network_generation_retirement import NetworkGenerationRetirementError
from process.registry_source_inventory_contract import RegistrySourceInventoryError


class _FakeConnection:
    """In-memory asyncpg stand-in covering advisory locks, queries, drops, and lock errors."""

    def __init__(self, **overrides) -> None:
        self.is_sweep_locked = overrides.get("is_sweep_locked", True)
        self.is_catalog_locked = overrides.get("is_catalog_locked", True)
        self.busy_catalog_locks = set(overrides.get("busy_catalog_locks") or ())
        self.catalog_control_schemas = list(overrides.get("catalog_control_schemas") or ("registry",))
        self.catalog_control_sequences = list(overrides.get("catalog_control_sequences") or ())
        self.unreadable_catalog_controls = set(overrides.get("unreadable_catalog_controls") or ())
        self.snapshots_by_control = dict(overrides.get("snapshots_by_control") or {})
        self.existing_relations = set(overrides.get("existing_relations") or ())
        self.has_active_request = overrides.get("has_active_request", False)
        self.has_active_transfer = overrides.get("has_active_transfer", False)
        self.head_generation = overrides.get("head_generation", 9)
        self.head_metadata = overrides.get("head_metadata", "meta_head")
        self.expired_request_ids = list(overrides.get("expired_request_ids") or ())
        self.expired_request_locked = overrides.get("expired_request_locked", False)
        self.candidates = list(overrides.get("candidates") or ())
        self.inventory_tokens_by_table = dict(overrides.get("inventory_tokens_by_table") or {})
        self.catalog_schemas = list(overrides.get("catalog_schemas") or ())
        self.prep_catalog_schemas = list(overrides.get("prep_catalog_schemas") or ())
        self.catalog_namespace_schemas = list(overrides.get("catalog_namespace_schemas") or ())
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
            if args and str(args[0]) == sweep.ACTIVE_TRANSFER_LOCK_KEY:
                return not self.has_active_transfer
            if args and str(args[0]).startswith("registry-fhir-catalog:"):
                schema_name = str(args[0]).removeprefix("registry-fhir-catalog:")
                if schema_name in self.busy_catalog_locks:
                    return False
                return self.is_catalog_locked
            return self.is_sweep_locked
        if "pg_try_advisory_xact_lock" in sql:
            if args and str(args[0]) == sweep.ACTIVE_TRANSFER_LOCK_KEY:
                return not self.has_active_transfer
            return True
        if "to_regclass" in sql:
            return args[0] in self.existing_relations
        if "registry_publication_request" in sql:
            return self.has_active_request
        if "provider_directory_editions.current_edition" in sql and args:
            return any(
                entry.get("schema_name") == args[0] or entry.get("previous_schema_name") == args[0]
                for entry in self.edition_pointers
            )
        if "network_serving_control" in sql:
            return self.head_metadata if "metadata_generation" in sql else self.head_generation
        if sweep._OPENADDRESSES_RECOVERY_REGEX in args:
            return self.has_openaddresses_recovery
        if "provider_directory_endpoint_dataset" in sql:
            return any(f'"{schema_name}".' in sql for schema_name in self.stale_editions)
        return None

    def _fetch_catalog_and_namespace(self, sql: str, args: tuple) -> list | None:
        if "c.relname='registry_fhir_catalog_snapshot'" in sql:
            schemas = (
                self.catalog_control_sequences.pop(0)
                if self.catalog_control_sequences
                else self.catalog_control_schemas
            )
            return [{"nspname": name} for name in schemas]
        if "SELECT schema_name FROM " in sql and ".registry_fhir_catalog_snapshot" in sql:
            for ctrl in self.unreadable_catalog_controls:
                if f'"{ctrl}".registry_fhir_catalog_snapshot' in sql:
                    raise asyncpg.InsufficientPrivilegeError("denied")
            for ctrl, schemas in self.snapshots_by_control.items():
                if f'"{ctrl}".registry_fhir_catalog_snapshot' in sql:
                    return [{"schema_name": name} for name in schemas]
            return [{"schema_name": name} for name in self.catalog_schemas]
        if "pg_catalog.pg_namespace WHERE nspname ~ $1" in sql:
            if args[0] == sweep._DIRECTORY_EDITION_REGEX:
                names = self.directory_edition_schemas
            elif args[0] == sweep._FHIR_CATALOG_REGEX:
                names = self.catalog_namespace_schemas
            else:
                names = self.orphan_schemas
            return [{"nspname": name} for name in names]
        return None

    async def fetch(self, sql: str, *args):
        """Return fixture rows for each retention sweep query."""
        self.statements.append(sql)
        if (catalog_rows := self._fetch_catalog_and_namespace(sql, args)) is not None:
            return catalog_rows
        if "registry_publication_request" in sql and "lease_expires_at <" in sql:
            if self.expired_request_locked:
                raise asyncpg.LockNotAvailableError("busy")
            return [{"request_id": request_id} for request_id in self.expired_request_ids]
        if "registry_publication_request" in sql and "AS artifact_sha256" in sql:
            return [{"artifact_sha256": None, "is_active": True}] if self.has_active_request else []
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
        if "FROM hp_snapshot_retention.preparation" in sql and "replace(preparation_id::text" in sql:
            return [{"schema_name": name} for name in self.prep_catalog_schemas]
        if "hp_snapshot_retention." in sql:
            assert "relation_name" in sql and "table_name" not in sql
            return self.retention_entries
        if "registry_approved_record" in sql and "edition_id" in sql:
            return [{"edition_id": edition_id} for edition_id in self.approved_edition_ids]
        if "registry_approved_record" in sql:
            return [{"token": token} for token in self.approved_tokens]
        if "registry_network_binding" in sql:
            return [{"edition_id": edition_id} for edition_id in self.binding_editions]
        if "c.relkind='r' AND c.relname ~ $2" in sql:
            return [{"relname": name} for name in self.retained_tables]
        if "provider_directory_editions.current_edition" in sql:
            return self.edition_pointers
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


def _dry_run_fixture_names() -> dict[str, str]:
    return {
        "kept_addr": "entity_address_unified_retained_" + "a" * 24,
        "dead_addr": "entity_address_unified_retained_" + "b" * 24,
        "kept_typed": "registry_fhir_typed_" + "1" * 32,
        "dead_typed": "registry_fhir_typed_" + "2" * 32,
        "kept_edition": "directory_edition_" + "3" * 32,
        "prev_edition": "directory_edition_" + "4" * 32,
        "dead_edition": "directory_edition_" + "5" * 32,
        "fresh_edition": "directory_edition_" + "6" * 32,
        "superseded_cat": "fhir_catalog_" + "7" * 32,
        "kept_cand": "network_candidate_" + "8" * 32,
        "kept_cat": "fhir_catalog_" + "9" * 32,
        "prep_cat": "fhir_catalog_" + "a" * 32,
        "retained_cat": "fhir_catalog_" + "b" * 32,
        "orphan_cat": "fhir_catalog_" + "c" * 32,
    }


def _dry_run_fixture_connection() -> tuple[_FakeConnection, dict[str, str]]:
    """Build an in-memory sweep connection populated with protected and eligible fixtures."""
    names_by_role = _dry_run_fixture_names()
    relations = _full_relations() | {
        f'"{names_by_role["kept_cand"]}"."network_source_inventory"',
        f'"{names_by_role["kept_cat"]}"."registry_fhir_catalog_source"',
        f'"{names_by_role["dead_edition"]}"."provider_directory_endpoint_dataset"',
        f'"{names_by_role["fresh_edition"]}"."provider_directory_endpoint_dataset"',
    }
    connection = _FakeConnection(
        existing_relations=relations,
        candidates=[
            {
                "schema_name": names_by_role["kept_cand"],
                "validation_text": names_by_role["kept_addr"],
                "recipes_text": "",
            }
        ],
        inventory_tokens_by_table={
            f'"{names_by_role["kept_cand"]}"."network_source_inventory"': [names_by_role["kept_typed"]]
        },
        catalog_schemas=[names_by_role["kept_cat"]],
        prep_catalog_schemas=[names_by_role["prep_cat"]],
        catalog_namespace_schemas=[
            names_by_role["kept_cat"],
            names_by_role["prep_cat"],
            names_by_role["retained_cat"],
            names_by_role["orphan_cat"],
        ],
        catalog_tokens_by_schema={names_by_role["kept_cat"]: []},
        retention_entries=[
            {"schema_name": names_by_role["retained_cat"], "relation_name": "registry_fhir_catalog_source"}
        ],
        superseded_catalogs=[{"metadata_generation": "meta_old", "schema_name": names_by_role["superseded_cat"]}],
        retained_tables=[names_by_role["kept_addr"], names_by_role["dead_addr"]],
        edition_pointers=[
            {"schema_name": names_by_role["kept_edition"], "previous_schema_name": names_by_role["prev_edition"]}
        ],
        directory_edition_schemas=[
            names_by_role["kept_edition"],
            names_by_role["prev_edition"],
            names_by_role["dead_edition"],
            names_by_role["fresh_edition"],
        ],
        stale_editions={names_by_role["dead_edition"]},
        orphan_schemas=[names_by_role["kept_typed"], names_by_role["dead_typed"]],
    )
    return connection, names_by_role


@pytest.mark.asyncio
async def test_sweep_dry_run_lists_all_categories_and_protects_referenced(monkeypatch):
    """Dry run lists unreferenced retention candidates and preserves active references."""
    connection, names_by_role = _dry_run_fixture_connection()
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
    assert steps["superseded_published_catalogs"] == {"state": "listed", "schemas": [names_by_role["superseded_cat"]]}
    assert steps["orphaned_fhir_catalogs"] == {"state": "listed", "schemas": [names_by_role["orphan_cat"]]}
    assert steps["retained_address_tables"] == {"state": "listed", "tables": [names_by_role["dead_addr"]]}
    assert steps["openaddresses_old_table"] == {"state": "listed", "tables": ["openaddresses_geocode_old"]}
    assert steps["superseded_directory_editions"] == {"state": "listed", "schemas": [names_by_role["dead_edition"]]}
    assert steps["orphaned_capture_schemas"] == {"state": "listed", "schemas": [names_by_role["dead_typed"]]}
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
        retained_tables=["entity_address_unified_retained_" + "b" * 24],
        has_openaddresses_recovery=True,
        head_generation=None,
    )
    monkeypatch.setattr(
        sweep,
        "retire_unpublished_fhir_catalog_candidates",
        AsyncMock(return_value={"state": "retired", "schemas": [], "deferred": []}),
    )
    # The live edition cannot be described here, so nothing shows which table the request needs.
    monkeypatch.setattr(
        network_address_artifact, "current_address_descriptor", AsyncMock(side_effect=ValueError("unreadable"))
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
    assert steps["orphaned_fhir_catalogs"] == {
        "state": "skipped",
        "reason": "catalog_tables_missing",
        "schemas": [],
    }


@pytest.mark.asyncio
async def test_orphan_catalog_sweep_executes_and_defers(monkeypatch):
    """Orphan catalog sweep skips busy locks, drops idle orphans, and defers locked schemas."""
    dead_cat = "fhir_catalog_" + "1" * 32
    busy_cat = "fhir_catalog_" + "2" * 32
    fail_cat = "fhir_catalog_" + "3" * 32
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    busy_lock_conn = _FakeConnection(
        existing_relations=_full_relations(),
        is_catalog_locked=False,
        catalog_namespace_schemas=[dead_cat],
    )
    busy_report = await sweep.run_storage_retention_sweep(
        busy_lock_conn, control_schema="registry", should_execute=True
    )
    assert busy_report["steps"]["orphaned_fhir_catalogs"] == {"state": "catalog_run_active", "schemas": []}

    exec_conn = _FakeConnection(
        existing_relations=_full_relations(),
        catalog_namespace_schemas=[dead_cat, busy_cat, fail_cat],
        locked_schemas={busy_cat},
        drop_fail_tokens={fail_cat},
        tables_by_schema={dead_cat: ["registry_fhir_catalog_source"]},
    )
    exec_report = await sweep.run_storage_retention_sweep(exec_conn, control_schema="registry", should_execute=True)
    assert exec_report["steps"]["orphaned_fhir_catalogs"] == {
        "state": "retired",
        "schemas": [dead_cat],
        "deferred": [busy_cat, fail_cat],
    }


@pytest.mark.asyncio
async def test_orphan_catalog_sweep_protects_peer_registries(monkeypatch):
    """Orphan catalog sweep locks, reads, or defers across every registry control schema."""
    peer_cat = "fhir_catalog_" + "4" * 32
    dead_cat = "fhir_catalog_" + "5" * 32
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    busy_peer_conn = _FakeConnection(
        existing_relations=_full_relations(),
        catalog_control_schemas=["peer_reg", "registry"],
        busy_catalog_locks={"peer_reg"},
        catalog_namespace_schemas=[peer_cat],
    )
    busy_report = await sweep.run_storage_retention_sweep(
        busy_peer_conn, control_schema="registry", should_execute=True
    )
    assert busy_report["steps"]["orphaned_fhir_catalogs"] == {"state": "catalog_run_active", "schemas": []}

    protected_conn = _FakeConnection(
        existing_relations=_full_relations(),
        catalog_control_schemas=["peer_reg", "registry"],
        snapshots_by_control={"peer_reg": [peer_cat], "registry": []},
        catalog_namespace_schemas=[peer_cat, dead_cat],
    )
    protected_report = await sweep.run_storage_retention_sweep(
        protected_conn, control_schema="registry", should_execute=False
    )
    assert protected_report["steps"]["orphaned_fhir_catalogs"] == {"state": "listed", "schemas": [dead_cat]}

    unreadable_conn = _FakeConnection(
        existing_relations=_full_relations(),
        catalog_control_schemas=["peer_reg", "registry"],
        unreadable_catalog_controls={"peer_reg"},
        catalog_namespace_schemas=[peer_cat],
    )
    unreadable_report = await sweep.run_storage_retention_sweep(
        unreadable_conn, control_schema="registry", should_execute=True
    )
    assert unreadable_report["steps"]["orphaned_fhir_catalogs"] == {
        "state": "deferred",
        "reason": "control_schema_unreadable",
        "schemas": [],
    }

    mid_race_conn = _FakeConnection(
        existing_relations=_full_relations(),
        catalog_control_sequences=[["registry"], ["registry"], ["peer_reg", "registry"]],
        catalog_namespace_schemas=[peer_cat],
    )
    mid_race_report = await sweep.run_storage_retention_sweep(
        mid_race_conn, control_schema="registry", should_execute=True
    )
    assert mid_race_report["steps"]["orphaned_fhir_catalogs"] == {"state": "catalog_run_active", "schemas": []}
    assert not any(sql.startswith("DROP") and peer_cat in sql for sql in mid_race_conn.statements)


def test_sweep_cli_validates_arguments_and_prints_json(monkeypatch, capsys):
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--keep-recent", "0"])
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--stale-hours", "0"])
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--drain-seconds", "-1"])
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--drain-seconds", "3601"])
    with pytest.raises(SystemExit):
        sweep.sweep_cli_entrypoint(["--pricing-limit", "0"])

    fake_connection = object()

    @asynccontextmanager
    async def acquire_driver():
        yield fake_connection

    fake_db = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), acquire_driver=acquire_driver)
    run_mock = AsyncMock(return_value={"state": "executed", "steps": {}})
    monkeypatch.setattr("db.connection.db", fake_db)
    monkeypatch.setattr(sweep, "run_storage_retention_sweep", run_mock)

    sweep.sweep_cli_entrypoint(
        [
            "--execute",
            "--keep-recent",
            "3",
            "--stale-hours",
            "24",
            "--drain-seconds",
            "15",
            "--control-schema",
            "reg",
        ]
    )
    output_by_field = json.loads(capsys.readouterr().out)
    assert output_by_field == {"state": "executed", "steps": {}}
    run_mock.assert_awaited_once_with(
        fake_connection,
        data_schema="mrf",
        control_schema="reg",
        keep_recent=3,
        stale_after=timedelta(hours=24),
        drain_seconds=15.0,
        should_execute=True,
    )
    fake_db.connect.assert_awaited_once()
    fake_db.disconnect.assert_awaited_once()


@pytest.mark.asyncio
async def test_sweep_rejects_expired_requests_and_catalogs_before_generations(monkeypatch):
    """Expired superseded requests and unpublished catalogs run before generation retirement."""
    called_steps: list[str] = []

    async def fake_catalogs(*_args, **_kwargs):
        called_steps.append("unpublished_fhir_catalogs")
        return {"state": "retired", "schemas": ["fhir_catalog_" + "a" * 32], "deferred": []}

    async def fake_generations(*_args, **kwargs):
        called_steps.append("network_generations")
        assert kwargs["drain_timeout_seconds"] == 12.5
        return {"state": "retired", "generation_ids": [1]}

    monkeypatch.setattr(sweep, "retire_unpublished_fhir_catalog_candidates", fake_catalogs)
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", fake_generations)

    expired_id = "11111111-1111-1111-1111-111111111111"
    dry_conn = _FakeConnection(existing_relations=_full_relations(), expired_request_ids=[expired_id])
    dry_report = await sweep.run_storage_retention_sweep(
        dry_conn, control_schema="registry", drain_seconds=12.5, should_execute=False
    )
    assert list(dry_report["steps"].keys())[:3] == [
        "expired_publication_requests",
        "unpublished_fhir_catalogs",
        "network_generations",
    ]
    assert dry_report["steps"]["expired_publication_requests"] == {"state": "listed", "request_ids": [expired_id]}
    assert not any(sql.startswith("UPDATE") for sql in dry_conn.statements)

    called_steps.clear()
    exec_conn = _FakeConnection(existing_relations=_full_relations(), expired_request_ids=[expired_id])
    exec_report = await sweep.run_storage_retention_sweep(
        exec_conn, control_schema="registry", drain_seconds=12.5, should_execute=True
    )
    assert called_steps == ["unpublished_fhir_catalogs", "network_generations"]
    assert exec_report["steps"]["expired_publication_requests"] == {
        "state": "retired",
        "request_ids": [expired_id],
        "rejected_candidate_schemas": [],
    }
    assert any(sql.startswith("UPDATE") and "registry_publication_rejected" in sql for sql in exec_conn.statements)

    locked_conn = _FakeConnection(
        existing_relations=_full_relations(), expired_request_ids=[expired_id], expired_request_locked=True
    )
    locked_report = await sweep.run_storage_retention_sweep(
        locked_conn, control_schema="registry", drain_seconds=12.5, should_execute=True
    )
    assert locked_report["steps"]["expired_publication_requests"] == {
        "state": "deferred",
        "reason": "lock_busy",
        "request_ids": [],
    }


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


@pytest.mark.asyncio
async def test_catalog_still_being_prepared_pins_its_inventoried_directory_editions():
    """An unregistered catalog candidate keeps the editions it inventoried out of edition retention."""
    preparing, edition = "fhir_catalog_" + "a" * 32, "directory_edition_" + "b" * 32
    connection = _FakeConnection(
        existing_relations={f'"{preparing}"."registry_fhir_catalog_source"'},
        catalog_namespace_schemas=[preparing],
        catalog_tokens_by_schema={preparing: [edition]},
        directory_edition_schemas=[edition],
        stale_editions={edition},
    )
    assert edition in await sweep._collect_referenced_tokens(connection, '"registry"')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "expects_warning"),
    [
        (asyncpg.InsufficientPrivilegeError("must be owner of schema"), True),
        (asyncpg.LockNotAvailableError("lock timeout"), False),
    ],
)
async def test_deferred_schema_drop_logs_warning_only_for_privilege_error(caplog, error, expects_warning):
    from contextlib import asynccontextmanager

    class _ErrorConnection:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql):
            if "GRANT USAGE" in sql:
                raise error

    with caplog.at_level("WARNING", logger=sweep.__name__):
        dropped = await sweep._has_dropped_schema_restrict(_ErrorConnection(), "directory_edition_" + "a" * 32)
    assert dropped is False
    assert bool(caplog.records) is expects_warning


@pytest.mark.asyncio
async def test_unreadable_reference_schema_defers_dependent_steps_without_failing(monkeypatch, caplog):
    """An unreadable in-flight candidate schema defers reference-dependent sweeps fail-closed."""
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    monkeypatch.setattr(
        sweep,
        "_collect_referenced_tokens",
        AsyncMock(side_effect=asyncpg.InsufficientPrivilegeError("permission denied for schema network_candidate_x")),
    )
    edition = "directory_edition_" + "c" * 32
    connection = _FakeConnection(
        existing_relations=_full_relations(),
        directory_edition_schemas=[edition],
        stale_editions={edition},
    )
    with caplog.at_level("WARNING", logger=sweep.__name__):
        report = await sweep.run_storage_retention_sweep(connection, control_schema="registry", should_execute=True)

    assert report["state"] == "executed"
    assert report["steps"]["openaddresses_old_table"] == {
        "state": "retired",
        "tables": ["openaddresses_geocode_old"],
        "deferred": [],
    }
    for step_name, key in (
        ("orphaned_fhir_catalogs", "schemas"),
        ("retained_address_tables", "tables"),
        ("superseded_directory_editions", "schemas"),
        ("orphaned_capture_schemas", "schemas"),
    ):
        assert report["steps"][step_name] == {"state": "deferred", "reason": "reference_schema_unreadable", key: []}
    assert any("unreadable schema" in rec.message for rec in caplog.records)
    assert not any(sql.startswith("DROP SCHEMA") or edition in sql for sql in connection.statements)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        asyncpg.InsufficientPrivilegeError("permission denied for schema network_candidate_x"),
        RegistrySourceInventoryError("registry_source_inventory_stored_row_invalid"),
    ],
)
async def test_unreadable_candidate_defers_generations_and_keeps_sweeping(monkeypatch, caplog, error):
    """One unreadable build defers generation retirement without skipping the later steps."""
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(side_effect=error))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    connection = _FakeConnection(existing_relations=_full_relations())
    with caplog.at_level("WARNING", logger=sweep.__name__):
        report = await sweep.run_storage_retention_sweep(connection, control_schema="registry", should_execute=True)

    assert report["state"] == "executed"
    assert report["steps"]["network_generations"] == {"state": "deferred", "reason": "candidate_unreadable"}
    assert report["steps"]["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
    assert any("unreadable candidate" in rec.message for rec in caplog.records)


@pytest.mark.asyncio
async def test_sweep_wires_provider_geo_search_generations_step(monkeypatch):
    """Scheduled sweep passes data_schema, should_execute, and hold_build_lock to geo-search retirement."""
    geo_step_mock = AsyncMock(
        return_value={
            "state": "retired",
            "tables": ["provider_geo_search_g50"],
            "deferred": ["provider_geo_search_g51"],
        }
    )
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    monkeypatch.setattr(sweep, "retire_provider_geo_search_generations", geo_step_mock)
    connection = _FakeConnection(existing_relations=_full_relations())

    report_by_field = await sweep.run_storage_retention_sweep(
        connection, data_schema="mrf", control_schema="registry", keep_recent=1, should_execute=True
    )

    assert report_by_field["steps"]["provider_geo_search_generations"] == {
        "state": "retired",
        "tables": ["provider_geo_search_g50"],
        "deferred": ["provider_geo_search_g51"],
    }
    geo_step_mock.assert_awaited_once_with(connection, schema="mrf", should_execute=True)


@pytest.mark.asyncio
async def test_sweep_defers_reference_scan_during_active_publication(monkeypatch):
    """Active publication defers reference steps before token scanning while running independent pricing cleanup."""
    collect_mock = AsyncMock(
        side_effect=AssertionError("_collect_referenced_tokens must not run while a publication request is active")
    )
    pricing_mock = AsyncMock(
        return_value={"state": "retired", "schemas": ["pricing_v5_" + "a" * 48], "deferred": [], "retired_only": []}
    )
    geo_mock = AsyncMock(return_value={"state": "noop", "tables": []})
    monkeypatch.setattr(sweep, "_collect_referenced_tokens", collect_mock)
    monkeypatch.setattr(sweep, "retire_superseded_pricing_factor_generations", pricing_mock)
    monkeypatch.setattr(sweep, "retire_provider_geo_search_generations", geo_mock)
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))

    monkeypatch.setattr(
        network_address_artifact,
        "current_address_descriptor",
        AsyncMock(return_value={"descriptor_sha256": "f" * 64}),
    )
    connection = _FakeConnection(existing_relations=_full_relations(), has_active_request=True)
    report = await sweep.run_storage_retention_sweep(
        connection,
        data_schema="mrf",
        control_schema="registry",
        stale_after=timedelta(hours=48),
        should_execute=True,
    )

    collect_mock.assert_not_awaited()
    pricing_mock.assert_awaited_once_with(
        connection,
        data_schema="mrf",
        stale_after=timedelta(hours=48),
        should_execute=True,
        drain_seconds=sweep.DEFAULT_DRAIN_SECONDS,
    )
    geo_mock.assert_awaited_once_with(connection, schema="mrf", should_execute=True)
    assert report["steps"]["pricing_factor_generations"]["schemas"] == ["pricing_v5_" + "a" * 48]
    for step_name, key in (
        ("orphaned_fhir_catalogs", "schemas"),
        ("retained_address_tables", "tables"),
        ("superseded_directory_editions", "schemas"),
        ("orphaned_capture_schemas", "schemas"),
    ):
        assert report["steps"][step_name] == {"state": "deferred", "reason": "publication_request_active", key: []}


@pytest.mark.asyncio
async def test_lock_queries_use_is_distinct_from_backend_pid():
    """Lock preflight predicates protect prepared transactions whose pg_locks.pid is NULL."""
    connection = _FakeConnection(locked_tables={"tbl_a"}, locked_schemas={"sch_a"})
    assert await sweep._locked_table_names(connection, "mrf", ["tbl_a"]) == frozenset({"tbl_a"})
    assert await sweep._locked_schema_names(connection, ["sch_a"]) == frozenset({"sch_a"})
    assert len(connection.statements) == 2
    for statement in connection.statements:
        assert "l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()" in statement
        assert "l.pid<>pg_catalog.pg_backend_pid()" not in statement


@pytest.mark.asyncio
@pytest.mark.parametrize("should_execute", [False, True])
async def test_unreadable_publication_request_table_defers_full_sweep(monkeypatch, caplog, should_execute):
    """Unreadable registry_publication_request defers dependent steps without aborting full sweep execution."""
    pricing_mock = AsyncMock(return_value={"state": "listed", "schemas": [], "retired_only": []})
    monkeypatch.setattr(sweep, "retire_superseded_pricing_factor_generations", pricing_mock)
    monkeypatch.setattr(sweep, "retire_provider_geo_search_generations", AsyncMock(return_value={"state": "noop"}))
    monkeypatch.setattr(sweep, "retire_superseded_network_generations", AsyncMock(return_value={"state": "noop"}))

    class _DeniedPubReqConn(_FakeConnection):
        async def fetchval(self, sql: str, *args):
            if "registry_publication_request" in sql and "to_regclass" not in sql:
                raise asyncpg.InsufficientPrivilegeError("permission denied for registry_publication_request")
            return await super().fetchval(sql, *args)

        async def fetch(self, sql: str, *args):
            if "registry_publication_request" in sql:
                raise asyncpg.InsufficientPrivilegeError("permission denied for registry_publication_request")
            return await super().fetch(sql, *args)

    connection = _DeniedPubReqConn(existing_relations=_full_relations())
    with caplog.at_level("WARNING", logger=sweep.__name__):
        report = await sweep.run_storage_retention_sweep(
            connection, data_schema="mrf", control_schema="registry", should_execute=should_execute
        )
    steps = report["steps"]
    assert steps["expired_publication_requests"] == {
        "state": "deferred",
        "reason": "publication_request_unreadable",
        "request_ids": [],
    }
    assert steps["unpublished_fhir_catalogs"] == {
        "state": "deferred",
        "reason": "publication_request_unreadable",
        "schemas": [],
    }
    assert steps["superseded_published_catalogs"] == {
        "state": "deferred",
        "reason": "publication_request_unreadable",
        "schemas": [],
    }
    pricing_mock.assert_awaited_once()
    assert steps["openaddresses_old_table"]["tables"] == ["openaddresses_geocode_old"]
    for step_name, key in (
        ("orphaned_fhir_catalogs", "schemas"),
        ("retained_address_tables", "tables"),
        ("superseded_directory_editions", "schemas"),
        ("orphaned_capture_schemas", "schemas"),
    ):
        assert steps[step_name] == {"state": "deferred", "reason": "reference_schema_unreadable", key: []}


@pytest.mark.asyncio
@pytest.mark.parametrize("should_execute", [False, True])
async def test_unreadable_directory_edition_deferred_without_aborting_sweep(caplog, should_execute):
    """Insufficient privilege while probing one directory_edition schema defers it and sweeps the rest."""
    blocked_edition = "directory_edition_" + "a" * 32
    stale_edition = "directory_edition_" + "b" * 32
    active_edition = "directory_edition_" + "c" * 32

    class _DeniedEditionConn(_FakeConnection):
        async def fetchval(self, sql: str, *args):
            if "to_regclass" in sql and args and blocked_edition in str(args[0]):
                raise asyncpg.InsufficientPrivilegeError(f"permission denied for schema {blocked_edition}")
            return await super().fetchval(sql, *args)

    connection = _DeniedEditionConn(
        existing_relations=_full_relations() | {f'"{stale_edition}"."provider_directory_endpoint_dataset"'},
        edition_pointers=[{"schema_name": active_edition, "previous_schema_name": None}],
        directory_edition_schemas=[blocked_edition, stale_edition, active_edition],
        stale_editions={stale_edition},
    )
    with caplog.at_level("WARNING", logger=sweep.__name__):
        step = await sweep._sweep_directory_editions(
            connection,
            '"registry"',
            frozenset(),
            timedelta(hours=48),
            should_execute=should_execute,
        )
    if should_execute:
        assert step == {"state": "retired", "schemas": [stale_edition], "deferred": [blocked_edition]}
    else:
        assert step == {"state": "listed", "schemas": [stale_edition], "deferred": [blocked_edition]}
    assert blocked_edition in caplog.text


@pytest.mark.asyncio
async def test_active_snapshot_transfer_defers_all_transfer_sensitive_sweeps(monkeypatch):
    """Holding the shared active-transfer advisory lock defers all transfer-sensitive retention sweeps."""
    pricing_mock = AsyncMock(return_value={"state": "listed", "schemas": [], "retired_only": []})
    monkeypatch.setattr(sweep, "retire_superseded_pricing_factor_generations", pricing_mock)
    monkeypatch.setattr(
        sweep, "retire_unpublished_fhir_catalog_candidates", AsyncMock(return_value={"state": "retired", "schemas": []})
    )
    transfer_relations = _full_relations() | {"formulary_editions.current_edition"}
    connection = _FakeConnection(existing_relations=transfer_relations, has_active_transfer=True)
    report_by_field = await sweep.run_storage_retention_sweep(
        connection, data_schema="mrf", control_schema="registry", should_execute=True
    )
    steps = report_by_field["steps"]
    assert steps["network_generations"] == {"state": "deferred", "reason": "snapshot_transfer_active"}
    assert steps["superseded_published_catalogs"] == {
        "state": "deferred",
        "reason": "snapshot_transfer_active",
        "schemas": [],
    }
    assert steps["provider_geo_search_generations"] == {
        "state": "deferred",
        "reason": "snapshot_transfer_active",
        "tables": [],
    }
    assert steps["superseded_formulary_editions"] == {
        "state": "deferred",
        "reason": "snapshot_transfer_active",
        "schemas": [],
    }
    for step_name, key in (
        ("orphaned_fhir_catalogs", "schemas"),
        ("retained_address_tables", "tables"),
        ("superseded_directory_editions", "schemas"),
        ("orphaned_capture_schemas", "schemas"),
    ):
        assert steps[step_name] == {"state": "deferred", "reason": "snapshot_transfer_active", key: []}

    direct_dir = await sweep._sweep_directory_editions(
        connection, '"registry"', frozenset(), timedelta(hours=48), should_execute=True
    )
    assert direct_dir == {"state": "deferred", "reason": "snapshot_transfer_active", "schemas": []}


@pytest.mark.asyncio
async def test_atomic_edition_drop_rechecks_transfer_and_pointer_activation():
    """In-transaction re-checks defer on concurrent transfer or lock and skip newly activated editions."""
    dir_schema = "directory_edition_" + "d" * 32
    form_schema = "formulary_edition_" + "e" * 32
    transfer_relations = _full_relations()

    active_transfer_conn = _FakeConnection(existing_relations=transfer_relations, has_active_transfer=True)
    assert await sweep._drop_directory_edition_atomically(active_transfer_conn, dir_schema) == "deferred"

    activated_ptr_conn = _FakeConnection(
        existing_relations=transfer_relations,
        edition_pointers=[{"schema_name": dir_schema, "previous_schema_name": None}],
    )
    assert await sweep._drop_directory_edition_atomically(activated_ptr_conn, dir_schema) == "skipped"

    locked_dir_conn = _FakeConnection(existing_relations=transfer_relations, drop_fail_tokens={dir_schema})
    assert await sweep._drop_directory_edition_atomically(locked_dir_conn, dir_schema) == "deferred"

    form_transfer_conn = _FakeConnection(existing_relations=transfer_relations, has_active_transfer=True)
    assert (
        await sweep._drop_formulary_edition_atomically(
            form_transfer_conn, form_schema, timedelta(hours=48), has_build_table=False
        )
        == "deferred"
    )
