# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify non-blocking CONCURRENTLY replacement of serving_zip5_npi with plain (zip5, npi)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import DBAPIError

from db.models.entity_address_unified import EntityAddressUnified

MIGRATION_PATH = (
    Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20261209140000_plain_serving_zip5_npi_index.py"
)


def _load_migration():
    spec = importlib.util.spec_from_file_location("plain_serving_zip5_npi_index_migration", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_model_declares_plain_zip5_npi_serving_index():
    """Ensure EntityAddressUnified registers plain (zip5, npi) INCLUDE (confidence_score)."""
    by_name = {entry["name"]: entry for entry in EntityAddressUnified.__my_additional_indexes__}
    assert by_name["serving_zip5_npi"] == {
        "index_elements": ("zip5", "npi"),
        "include": ("confidence_score",),
        "name": "serving_zip5_npi",
        "where": "type IN ('practice','site','primary','secondary')",
    }


@pytest.mark.parametrize("legacy_include", [(), ("confidence_score",)])
def test_legacy_expression_index_shapes_are_recognized_for_upgrade(monkeypatch, legacy_include):
    """Both pre-V5 and V5 COALESCE(zip5, LEFT(postal_code, 5)) expression indexes upgrade cleanly."""
    migration = _load_migration()

    def mismatch_plain(*_args, **_kwargs):
        raise RuntimeError("existing_schema_index_mismatch:fixture.entity_address_unified_idx_serving_zip5_npi")

    def catalog_record(*_args, **_kwargs):
        return {
            "indisvalid": True,
            "indisunique": False,
            "access_method": "btree",
            "expression_keys": True,
            "include_columns": legacy_include,
            "key_columns": (
                "COALESCE(zip5, (\"left\"((COALESCE(postal_code, ''::character varying))::text, 5))::character varying)",
                "npi",
            ),
            "predicate": (
                "((type)::text = ANY (ARRAY[('practice'::character varying)::text, "
                "('site'::character varying)::text, ('primary'::character varying)::text, "
                "('secondary'::character varying)::text]))"
            ),
        }

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(migration.op, "get_bind", lambda: object())
    monkeypatch.setattr(migration, "has_matching_index", mismatch_plain)
    monkeypatch.setattr(migration, "_fetch_index_record", catalog_record)

    assert migration._has_plain_index(migration.INDEX_NAME, migration.INCLUDE_COLUMNS) is False


def test_unknown_live_index_shape_is_rejected(monkeypatch):
    """Refuse replacing an unexpected index definition under serving_zip5_npi."""
    migration = _load_migration()

    def mismatch_plain(*_args, **_kwargs):
        raise RuntimeError("existing_schema_index_mismatch:fixture.entity_address_unified_idx_serving_zip5_npi")

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(migration.op, "get_bind", lambda: object())
    monkeypatch.setattr(migration, "has_matching_index", mismatch_plain)
    monkeypatch.setattr(
        migration,
        "_fetch_index_record",
        lambda *_a, **_k: {
            "indisvalid": True,
            "indisunique": False,
            "access_method": "btree",
            "expression_keys": False,
            "include_columns": (),
            "key_columns": ("postal_code",),
            "predicate": "",
        },
    )

    with pytest.raises(
        RuntimeError,
        match="existing_schema_index_mismatch:fixture.entity_address_unified_idx_serving_zip5_npi",
    ):
        migration._has_plain_index(migration.INDEX_NAME, migration.INCLUDE_COLUMNS)


def test_interrupted_replacement_index_is_rebuilt(monkeypatch):
    """Treat an invalid private replacement index as replaceable."""
    migration = _load_migration()

    def invalid_replacement(*_args, **_kwargs):
        raise RuntimeError(
            "existing_schema_index_invalid:fixture.entity_address_unified_idx_serving_zip5_npi_replacement"
        )

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(migration, "has_matching_index", invalid_replacement)

    assert migration._has_plain_index(migration.REPLACEMENT_INDEX_NAME, migration.INCLUDE_COLUMNS) is False


def test_rename_retries_lock_timeout_without_blocking_readers(monkeypatch):
    """Retry sub-second 55P03 lock_timeout on catalog rename without leaving an aborted transaction."""
    from contextlib import contextmanager

    migration = _load_migration()
    executed_statements: list[str] = []
    attempt_count_by_step = {"rename": 0, "autocommit_entries": 0, "savepoints": 0}

    class _FakeOrig:
        pgcode = "55P03"

    class _AbortedOrig:
        pgcode = "25P02"

    class _FakeTransactionalBind:
        def __init__(self) -> None:
            self.aborted = False
            self.in_autocommit = False

        def execute(self, clause, params=None):
            sql = str(clause)
            if self.aborted:
                raise DBAPIError(sql, params or {}, _AbortedOrig())
            executed_statements.append(f"{sql}::{params}")
            return SimpleNamespace(scalar_one=lambda: "2s")

        def exec_driver_sql(self, sql: str):
            if self.aborted:
                raise DBAPIError(sql, {}, _AbortedOrig())
            executed_statements.append(sql)
            if sql.startswith("ALTER INDEX"):
                attempt_count_by_step["rename"] += 1
                if attempt_count_by_step["rename"] == 1:
                    if not self.in_autocommit:
                        self.aborted = True
                    raise DBAPIError(sql, {}, _FakeOrig())

    fake_bind = _FakeTransactionalBind()

    @contextmanager
    def fake_autocommit():
        attempt_count_by_step["autocommit_entries"] += 1
        fake_bind.in_autocommit = True
        try:
            yield
        finally:
            fake_bind.in_autocommit = False

    monkeypatch.setattr(migration.time, "sleep", lambda _s: None)
    monkeypatch.setattr(migration.op, "get_context", lambda: SimpleNamespace(autocommit_block=fake_autocommit))
    migration._rename_replacement_nonblocking(fake_bind, "fixture")

    assert attempt_count_by_step["rename"] == 2
    assert attempt_count_by_step["autocommit_entries"] == 1
    assert any("SET lock_timeout = '500ms'" in stmt for stmt in executed_statements)
    assert any("set_config('lock_timeout'" in stmt for stmt in executed_statements)


def _invalid_original_index_record(migration, *, use_plain_columns: bool) -> dict[str, object]:
    """Build a synthetic indisvalid=false catalog entry from an interrupted concurrent drop."""
    legacy_keys = (
        "COALESCE(zip5, (\"left\"((COALESCE(postal_code, ''::character varying))::text, 5))::character varying)",
        "npi",
    )
    return {
        "indisvalid": False,
        "indisunique": False,
        "access_method": "btree",
        "expression_keys": use_plain_columns,
        "include_columns": migration.INCLUDE_COLUMNS,
        "key_columns": legacy_keys if use_plain_columns else migration.PLAIN_INDEX_COLUMNS,
        "predicate": "((type)::text = ANY (ARRAY['practice', 'site', 'primary', 'secondary']))",
    }


@pytest.mark.parametrize("use_plain_columns", [True, False])
def test_interrupted_concurrent_drop_recovers_when_replacement_is_valid(monkeypatch, use_plain_columns):
    """Resume drop + rename in both upgrade and downgrade when original index was left indisvalid=false."""
    migration = _load_migration()
    concurrent_sql_statements: list[str] = []
    renamed_schemas: list[str] = []
    state_by_key = {"is_renamed": False}
    invalid_record = _invalid_original_index_record(migration, use_plain_columns=use_plain_columns)

    def has_fake_index_match(index_name: str, _include_cols: tuple[str, ...]) -> bool:
        if index_name == migration.REPLACEMENT_INDEX_NAME:
            return not state_by_key["is_renamed"]
        if state_by_key["is_renamed"]:
            return True
        raise RuntimeError(f"existing_schema_index_invalid:fixture.{index_name}")

    def record_concurrent_ddl(_bind, *stmts: str) -> None:
        concurrent_sql_statements.extend(stmts)

    def record_rename(_bind, schema: str) -> None:
        renamed_schemas.append(schema)
        state_by_key["is_renamed"] = True

    fake_bind = SimpleNamespace(
        execute=lambda *_a, **_k: SimpleNamespace(scalar=lambda: "fixture.entity_address_unified")
    )
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(migration, "_offline_context", lambda: None)
    monkeypatch.setattr(migration.op, "get_bind", lambda: fake_bind)
    monkeypatch.setattr(migration, "_effective_include_columns", lambda *_a: migration.INCLUDE_COLUMNS)
    monkeypatch.setattr(
        migration,
        "_has_plain_index" if use_plain_columns else "_has_legacy_index",
        has_fake_index_match,
    )
    monkeypatch.setattr(migration, "_fetch_index_record", lambda *_a: invalid_record)
    monkeypatch.setattr(migration, "_run_concurrent_ddl", record_concurrent_ddl)
    monkeypatch.setattr(migration, "_rename_replacement_nonblocking", record_rename)

    (migration.upgrade if use_plain_columns else migration.downgrade)()

    assert concurrent_sql_statements == [
        f'DROP INDEX CONCURRENTLY IF EXISTS "fixture"."{migration.INDEX_NAME}";',
    ]
    assert renamed_schemas == ["fixture"]


@pytest.mark.parametrize(
    ("bad_key", "bad_predicate"),
    [
        (
            "COALESCE(zip5, (\"right\"((COALESCE(postal_code, ''::character varying))::text, 5))::character varying)",
            "((type)::text = ANY (ARRAY['practice', 'site', 'primary', 'secondary']))",
        ),
        (
            "COALESCE(zip5, (\"left\"((COALESCE(postal_code, ''::character varying))::text, 5))::character varying)",
            "((type)::text <> ALL (ARRAY['practice', 'site', 'primary', 'secondary']))",
        ),
    ],
)
def test_mismatched_legacy_expression_or_negated_predicate_is_rejected(bad_key, bad_predicate):
    """Reject RIGHT(postal_code, 5) or negated NOT IN predicates instead of treating them as legacy shapes."""
    migration = _load_migration()
    catalog_by_field = {
        "indisvalid": True,
        "indisunique": False,
        "access_method": "btree",
        "expression_keys": True,
        "include_columns": migration.INCLUDE_COLUMNS,
        "key_columns": (bad_key, "npi"),
        "predicate": bad_predicate,
    }
    assert migration._is_known_legacy_expression_record(catalog_by_field) is False


def test_invalid_original_without_valid_replacement_still_fails(monkeypatch):
    """Keep failing closed when INDEX_NAME is invalid and no validated replacement exists."""
    migration = _load_migration()
    fake_bind = SimpleNamespace(
        execute=lambda *_a, **_k: SimpleNamespace(scalar=lambda: "fixture.entity_address_unified")
    )
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(migration, "_offline_context", lambda: None)
    monkeypatch.setattr(migration.op, "get_bind", lambda: fake_bind)
    monkeypatch.setattr(migration, "_effective_include_columns", lambda *_a: migration.INCLUDE_COLUMNS)

    def has_no_valid_index(index_name: str, _include_cols: tuple[str, ...]) -> bool:
        if index_name == migration.REPLACEMENT_INDEX_NAME:
            return False
        raise RuntimeError(f"existing_schema_index_invalid:fixture.{index_name}")

    monkeypatch.setattr(migration, "_has_plain_index", has_no_valid_index)
    with pytest.raises(
        RuntimeError,
        match="existing_schema_index_invalid:fixture.entity_address_unified_idx_serving_zip5_npi",
    ):
        migration.upgrade()


VISIBILITY_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1] / "alembic" / "versions" / "20261209173000_refresh_serving_zip5_visibility.py"
)


def _load_visibility_migration():
    spec = importlib.util.spec_from_file_location("refresh_serving_zip5_visibility", VISIBILITY_MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_visibility_migration_refreshes_when_relallvisible_is_low(monkeypatch):
    """Run non-blocking VACUUM (SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF) when visibility is stale."""
    from contextlib import contextmanager

    vis = _load_visibility_migration()
    driver_sqls: list[str] = []
    restored_timeouts: list[str] = []

    class FakeBind:
        def execute(self, stmt, params=None):
            sql = str(stmt)
            if "to_regclass" in sql:
                return SimpleNamespace(scalar=lambda: "fixture.entity_address_unified")
            if "indisvalid" in sql:
                return SimpleNamespace(scalar=lambda: True)
            if "relallvisible" in sql:
                return SimpleNamespace(
                    mappings=lambda: SimpleNamespace(first=lambda: {"relpages": 1000, "relallvisible": 0})
                )
            if "current_setting('statement_timeout')" in sql:
                return SimpleNamespace(scalar=lambda: "600s")
            if "set_config('statement_timeout'" in sql:
                restored_timeouts.append((params or {})["stmt"])
                return SimpleNamespace()
            raise AssertionError(f"Unexpected SQL: {sql}")

        def exec_driver_sql(self, sql):
            driver_sqls.append(sql)

    @contextmanager
    def fake_autocommit():
        yield

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(vis, "_offline_context", lambda: None)
    monkeypatch.setattr(vis.op, "get_bind", lambda: FakeBind())
    monkeypatch.setattr(vis.op, "get_context", lambda: SimpleNamespace(autocommit_block=fake_autocommit))

    vis.upgrade()
    vis.downgrade()

    assert driver_sqls == [
        "SET statement_timeout = '0'",
        'VACUUM (SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF) "fixture"."entity_address_unified"',
    ]
    assert restored_timeouts == ["600s"]


def test_visibility_migration_skips_when_already_all_visible_and_supports_offline(monkeypatch):
    """Skip VACUUM when >=90% of heap pages are already all-visible, and emit VACUUM in offline mode."""
    from contextlib import contextmanager

    vis = _load_visibility_migration()

    class AlreadyVisibleBind:
        def execute(self, stmt, _params=None):
            sql = str(stmt)
            if "to_regclass" in sql:
                return SimpleNamespace(scalar=lambda: "fixture.entity_address_unified")
            if "indisvalid" in sql:
                return SimpleNamespace(scalar=lambda: True)
            if "relallvisible" in sql:
                return SimpleNamespace(
                    mappings=lambda: SimpleNamespace(first=lambda: {"relpages": 1000, "relallvisible": 950})
                )
            raise AssertionError(f"Unexpected SQL: {sql}")

        def exec_driver_sql(self, _sql):
            raise AssertionError("VACUUM must not run when visibility map is already populated")

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "fixture")
    monkeypatch.setattr(vis, "_offline_context", lambda: None)
    monkeypatch.setattr(vis.op, "get_bind", lambda: AlreadyVisibleBind())
    vis.upgrade()

    emitted_statements: list[str] = []

    @contextmanager
    def fake_autocommit():
        yield

    monkeypatch.setattr(vis, "_offline_context", lambda: SimpleNamespace(as_sql=True))
    monkeypatch.setattr(vis.op, "get_context", lambda: SimpleNamespace(autocommit_block=fake_autocommit))
    monkeypatch.setattr(vis.op, "execute", lambda sql: emitted_statements.append(str(sql)))
    vis.upgrade()
    assert emitted_statements == [
        'VACUUM (SKIP_LOCKED, TRUNCATE OFF, INDEX_CLEANUP OFF) "fixture"."entity_address_unified"'
    ]
