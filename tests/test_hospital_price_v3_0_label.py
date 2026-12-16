# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Producer-declared 3.0 hospital MRF parser, receipt, and migration boundaries."""

from __future__ import annotations

import hashlib
import importlib.util
import io
import json
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext
from sqlalchemy.exc import OperationalError

from db.models.hospital_price_header import HospitalPriceVersion
from support.hospital_price_native_validation import (
    HOSPITAL_MRF_PARSER_CONTRACT_SHA256,
    HOSPITAL_MRF_SCHEMA_REVISION,
    HOSPITAL_MRF_SUMMARY_CONTRACT,
    validate_hospital_parser_summary,
)

MIGRATION_PATH = Path(__file__).resolve().parents[1] / "alembic/versions/20261216190000_hospital_price_v3_0_label.py"


def _load_migration():
    module_spec = importlib.util.spec_from_file_location("hospital_price_v3_0_label_test_migration", MIGRATION_PATH)
    assert module_spec is not None and module_spec.loader is not None
    migration = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(migration)
    return migration


def test_version_three_zero_migration_matches_model_and_swaps_non_blocking() -> None:
    """Ensure the migration matches HospitalPriceVersion and validates without blocking readers."""

    migration = _load_migration()
    assert migration.revision == "20261216190000_hospital_price_v3_0_label"
    assert migration.down_revision == "20261216120000_replay_address_canon_v8_subpremise_cleanup"
    drop, statement = migration._upgrade_statements()
    model_shape = next(
        str(constraint.sqltext)
        for constraint in HospitalPriceVersion.__table__.constraints
        if constraint.name == "hospital_price_version_shape_check"
    )
    assert statement.endswith(f"CHECK ({model_shape});")
    exact_branch = (
        f"parser_contract_sha256 = '{HOSPITAL_MRF_PARSER_CONTRACT_SHA256}' "
        "AND template_version = '3.0' AND npi_count > 0 "
        "AND attester_name IS NOT NULL"
    )
    assert statement.count(exact_branch) == 1
    assert "DROP CONSTRAINT hospital_price_version_shape_check" in drop

    drop_staged, add_staged, validate_staged, drop_old, rename_staged = migration._non_blocking_upgrade_statements()
    assert "DROP CONSTRAINT IF EXISTS hospital_price_version_shape_check_next" in drop_staged
    assert add_staged.endswith(f"CHECK ({model_shape}) NOT VALID;")
    assert "VALIDATE CONSTRAINT hospital_price_version_shape_check_next" in validate_staged
    assert drop_old == drop
    assert "RENAME CONSTRAINT hospital_price_version_shape_check_next TO hospital_price_version_shape_check" in (
        rename_staged
    )
    assert migration.downgrade() is None


class _FakeLockRetryBind:
    def __init__(self, fail_once_substring: str) -> None:
        self.fail_once_substring = fail_once_substring
        self.failed_once = False
        self.driver_statements: list[str] = []
        self.settings: list[str] = []

    def execute(self, statement: Any, params: dict[str, Any] | None = None):
        sql = str(statement)
        self.settings.append(sql if params is None else f"{sql}:{params}")

        class _Scalar:
            def scalar_one(self) -> str:
                return "0"

        return _Scalar()

    def exec_driver_sql(self, statement: str) -> None:
        if self.fail_once_substring in statement and not self.failed_once:
            self.failed_once = True
            raise OperationalError(statement, {}, RuntimeError("canceling statement due to lock timeout"))
        self.driver_statements.append(statement)

    @contextmanager
    def begin_nested(self):
        yield


class _FakeOp:
    def __init__(self, bind: _FakeLockRetryBind) -> None:
        self.bind = bind
        self.autocommit_entries = 0

    def get_bind(self) -> _FakeLockRetryBind:
        return self.bind

    def get_context(self):
        outer = self

        class _Context:
            as_sql = False

            @contextmanager
            def autocommit_block(self):
                outer.autocommit_entries += 1
                yield

        return _Context()


def test_version_three_zero_migration_retries_lock_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Retry sub-second lock_timeout errors without blocking readers during validation."""

    migration = _load_migration()
    bind = _FakeLockRetryBind("RENAME CONSTRAINT")
    fake_op = _FakeOp(bind)
    monkeypatch.setattr(migration, "op", fake_op)
    monkeypatch.setattr(migration.time, "sleep", lambda _seconds: None)

    migration.upgrade()

    assert fake_op.autocommit_entries == 1
    assert bind.failed_once is True
    assert len(bind.driver_statements) == 6
    assert "ADD CONSTRAINT hospital_price_version_shape_check_next" in bind.driver_statements[1]
    assert "VALIDATE CONSTRAINT hospital_price_version_shape_check_next" in bind.driver_statements[2]
    assert "RENAME CONSTRAINT hospital_price_version_shape_check_next" in bind.driver_statements[-1]


def test_version_three_zero_migration_offline_sql_uses_autocommit_before_validate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Emit an autocommit boundary in offline SQL so ADD NOT VALID releases its lock before VALIDATE."""

    migration = _load_migration()
    sql_buffer = io.StringIO()
    context = MigrationContext.configure(
        dialect_name="postgresql",
        opts={"as_sql": True, "transactional_ddl": True, "output_buffer": sql_buffer},
    )
    monkeypatch.setattr(migration, "op", Operations(context))

    with context.begin_transaction():
        migration.upgrade()

    emitted = sql_buffer.getvalue()
    commit_before_stage = emitted.index("COMMIT;")
    add_pos = emitted.index("ADD CONSTRAINT hospital_price_version_shape_check_next")
    validate_pos = emitted.index("VALIDATE CONSTRAINT hospital_price_version_shape_check_next")
    begin_before_swap = emitted.index("BEGIN;", validate_pos)
    drop_pos = emitted.index("DROP CONSTRAINT hospital_price_version_shape_check;", begin_before_swap)
    rename_pos = emitted.index("RENAME CONSTRAINT hospital_price_version_shape_check_next", drop_pos)
    assert commit_before_stage < add_pos < validate_pos < begin_before_swap < drop_pos < rename_pos
    assert ";;" not in emitted


def _write_summary_artifacts(output_directory: Path, *, npi_rows: int) -> list[dict[str, Any]]:
    binary_row = b"PGCOPY\n\xff\r\n\0" + b"\0" * 8 + b"\x00\x00" + b"\xff\xff"
    specs = (
        ("mrf", 1, b"mrf\n"),
        ("location", 1, b"location\n"),
        ("npi", npi_rows, b"npi\n" if npi_rows else b""),
        ("license", 1, b"license\n"),
        ("contract_provision", 0, b""),
        ("modifier", 0, b""),
        ("modifier_payer", 0, b""),
        ("service_block", 1, binary_row),
        ("fact_block", 1, binary_row),
        ("selector_page", 2, binary_row),
    )
    artifacts: list[dict[str, Any]] = []
    for kind, rows, artifact_bytes in specs:
        target = output_directory / f"{kind}.copy"
        target.write_bytes(artifact_bytes)
        artifacts.append(
            {
                "kind": kind,
                "path": str(target),
                "rows": rows,
                "bytes": len(artifact_bytes),
                "sha256": hashlib.sha256(artifact_bytes).hexdigest(),
            }
        )
    return artifacts


def _summary_bytes(output_directory: Path, source_format: str, schema_version: str, *, npi_rows: int) -> bytes:
    summary_by_field = {
        "contract": HOSPITAL_MRF_SUMMARY_CONTRACT,
        "schema_revision": HOSPITAL_MRF_SCHEMA_REVISION,
        "version_id": "a" * 64,
        "format": source_format,
        "schema_version": schema_version,
        "compressed_input_bytes": 128,
        "max_fanout_rows": 64,
        "max_decompressed_bytes": 1024,
        "max_output_bytes": 4096,
        "artifacts": _write_summary_artifacts(output_directory, npi_rows=npi_rows),
        "root": {
            "service_count": 1,
            "charge_count": 1,
            "fact_count": 1,
            "code_selector_key_count": 1,
            "payer_plan_selector_key_count": 1,
            "code_selector_ref_count": 1,
            "payer_plan_selector_ref_count": 1,
            "code_selector_page_count": 1,
            "payer_plan_selector_page_count": 1,
            "service_block_count": 1,
            "fact_block_count": 1,
            "code_selector_block_count": 1,
            "payer_plan_selector_block_count": 1,
            "selector_spool_bytes": 26,
            "peak_scratch_bytes": 78,
        },
    }
    return json.dumps(summary_by_field).encode("utf-8")


@pytest.mark.parametrize("source_format", ("json", "csv-tall", "csv-wide"))
def test_native_validation_admits_three_zero_and_requires_npi(tmp_path: Path, source_format: str) -> None:
    """Validate 3.0 receipts across JSON and CSV while enforcing non-empty V3 NPI rows."""

    valid_bytes = _summary_bytes(tmp_path, source_format, "3.0", npi_rows=1)
    receipt = validate_hospital_parser_summary(
        valid_bytes,
        version_id="a" * 64,
        source_format=source_format,
        input_bytes=128,
        output_directory=tmp_path,
        max_decompressed_bytes=1024,
        max_output_bytes=4096,
    )
    assert receipt.schema_version == "3.0"

    empty_npi_bytes = _summary_bytes(tmp_path, source_format, "3.0", npi_rows=0)
    with pytest.raises(ValueError, match="hospital parser v3 NPI artifact is empty"):
        validate_hospital_parser_summary(
            empty_npi_bytes,
            version_id="a" * 64,
            source_format=source_format,
            input_bytes=128,
            output_directory=tmp_path,
            max_decompressed_bytes=1024,
            max_output_bytes=4096,
        )

    unsupported_bytes = _summary_bytes(tmp_path, source_format, "3.1", npi_rows=1)
    with pytest.raises(ValueError, match="hospital parser summary contract is invalid"):
        validate_hospital_parser_summary(
            unsupported_bytes,
            version_id="a" * 64,
            source_format=source_format,
            input_bytes=128,
            output_directory=tmp_path,
            max_decompressed_bytes=1024,
            max_output_bytes=4096,
        )
