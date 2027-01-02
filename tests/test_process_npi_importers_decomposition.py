# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for decomposed process.importers.npi helper modules."""

from __future__ import annotations

import asyncio
import importlib
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import process.importers.npi as npi_pkg
from process.importers.npi import compat, constants, enrichment, evidence, lease, staging_rows


@pytest.fixture
def npi_module():
    return importlib.import_module("process.npi")


def test_npi_subpackage_lazy_loader_and_compat_helpers(monkeypatch, npi_module):
    """Verify lazy submodule exports and compat runtime facade lookups."""
    assert "lease" in dir(npi_pkg)
    assert npi_pkg.__getattr__("compat") is compat
    with pytest.raises(AttributeError, match="no attribute 'missing_mod'"):
        npi_pkg.__getattr__("missing_mod")

    assert compat.npi_attr("NPI_QUEUE_NAME") == npi_module.NPI_QUEUE_NAME
    assert compat.npi_override("NPI_QUEUE_NAME", "fallback") == npi_module.NPI_QUEUE_NAME

    monkeypatch.delitem(sys.modules, "process.npi", raising=False)
    assert compat.npi_override("NPI_QUEUE_NAME", "fallback") == "fallback"
    loaded_facade = compat.npi_facade()
    assert loaded_facade.__name__ == "process.npi"


def test_constants_identifier_schema_and_env_helpers(monkeypatch):
    """Validate PostgreSQL identifier guards, schema conflict detection, and env parsers."""
    with pytest.raises(constants.NPIPrerequisiteError, match="identifier is invalid"):
        constants._postgres_identifier("bad-schema!")

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "alpha")
    monkeypatch.setenv("DB_SCHEMA", "beta")
    with pytest.raises(constants.NPIPrerequisiteError, match="schema configuration conflicts"):
        constants._runtime_db_schema()

    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    monkeypatch.delenv("DB_SCHEMA", raising=False)
    assert constants._runtime_db_schema() == "mrf"

    monkeypatch.delenv("HLTHPRT_NPI_UNIT_INT", raising=False)
    assert constants._env_positive_int("HLTHPRT_NPI_UNIT_INT", 9) == 9
    monkeypatch.delenv("HLTHPRT_NPI_UNIT_FLAG", raising=False)
    assert constants._is_environment_enabled("HLTHPRT_NPI_UNIT_FLAG", True) is True
    monkeypatch.setenv("HLTHPRT_NPI_UNIT_FLAG", "yes")
    assert constants._is_environment_enabled("HLTHPRT_NPI_UNIT_FLAG", False) is True
    monkeypatch.setenv("HLTHPRT_NPI_UNIT_FLAG", "0")
    assert constants._is_environment_enabled("HLTHPRT_NPI_UNIT_FLAG", True) is False


@pytest.mark.asyncio
async def test_lease_error_suppression_invalid_objects_and_shutdown_decorator(monkeypatch, npi_module):
    """Exercise lease cleanup failure paths and uncommitted shutdown lease release errors."""

    class _FailingManager:
        async def __aexit__(self, *_args):
            raise RuntimeError("exit failed")

    await lease._suppress_lease_manager_exit(_FailingManager(), RuntimeError("boom"))

    with pytest.raises(constants.NPIPrerequisiteError, match="lease is missing"):
        await lease._assert_npi_import_lease({})

    invalid_suppressed: dict[str, object] = {constants._NPI_IMPORT_LEASE_KEY: "not-a-lease"}
    await lease._release_npi_import_lease(invalid_suppressed, suppress_errors=True)
    assert constants._NPI_IMPORT_LEASE_KEY not in invalid_suppressed

    invalid_strict: dict[str, object] = {constants._NPI_IMPORT_LEASE_KEY: "not-a-lease"}
    with pytest.raises(constants.NPIPrerequisiteError, match="lease is invalid"):
        await lease._release_npi_import_lease(invalid_strict, suppress_errors=False)

    failing_lease = constants._NpiImportLease(
        manager=_FailingManager(),
        connection=SimpleNamespace(fetchval=AsyncMock(return_value=False)),
        backend_pid=101,
    )
    with pytest.raises(constants.NPIPrerequisiteError, match="lease release failed"):
        await lease._release_npi_import_lease(
            {constants._NPI_IMPORT_LEASE_KEY: failing_lease},
            suppress_errors=False,
        )
    await lease._release_npi_import_lease(
        {constants._NPI_IMPORT_LEASE_KEY: failing_lease},
        suppress_errors=True,
    )

    monkeypatch.setattr(
        npi_module,
        "_release_npi_import_lease",
        AsyncMock(side_effect=RuntimeError("release boom")),
    )

    @lease._release_lease_after_shutdown
    async def _uncommitted_shutdown(_ctx):
        return {"ok": True}

    with pytest.raises(RuntimeError, match="release boom"):
        await _uncommitted_shutdown({"context": {}})


def _make_snapshot_lease(executed_statements: list[str]) -> constants._NpiImportLease:
    @asynccontextmanager
    async def _tx():
        yield

    async def _execute(sql: str):
        executed_statements.append(sql)
        if "bad_snap" in sql:
            raise RuntimeError("lock timeout")

    lease_conn = SimpleNamespace(
        fetch=AsyncMock(
            return_value=[
                {"tablename": "npi_addr_prior_dates_20260101_aaaaaaaaaaaa"},
                {"tablename": "npi_addr_prior_dates_20260101_bad_snap"},
            ]
        ),
        transaction=_tx,
        execute=_execute,
    )
    return constants._NpiImportLease(manager=object(), connection=lease_conn, backend_pid=77)


@pytest.mark.asyncio
async def test_lease_snapshot_reclaim_and_owned_drop(monkeypatch, npi_module):
    """Exercise abandoned snapshot reclaim and owned drop branches."""
    executed_statements: list[str] = []
    valid_lease = _make_snapshot_lease(executed_statements)
    monkeypatch.setattr(npi_module, "_assert_npi_import_lease", AsyncMock())

    await lease._reclaim_abandoned_prior_dates_snapshots("mrf", {})
    await lease._reclaim_abandoned_prior_dates_snapshots("mrf", {constants._NPI_IMPORT_LEASE_KEY: valid_lease})
    assert any("npi_addr_prior_dates_20260101_aaaaaaaaaaaa" in sql for sql in executed_statements)

    drop_ctx: dict[str, object] = {
        constants._NPI_IMPORT_LEASE_KEY: valid_lease,
        constants._NPI_PRIOR_DATES_SNAPSHOT_KEY: ("mrf", "npi_addr_prior_dates_20260101_bbbbbbbbbbbb"),
    }
    await lease._drop_owned_prior_dates_snapshot(drop_ctx)
    assert constants._NPI_PRIOR_DATES_SNAPSHOT_KEY not in drop_ctx

    drop_err_ctx: dict[str, object] = {
        constants._NPI_IMPORT_LEASE_KEY: valid_lease,
        constants._NPI_PRIOR_DATES_SNAPSHOT_KEY: ("mrf", "npi_addr_prior_dates_20260101_bad_snap"),
    }
    await lease._drop_owned_prior_dates_snapshot(drop_err_ctx)
    assert constants._NPI_PRIOR_DATES_SNAPSHOT_KEY in drop_err_ctx

    missing_lease_ctx: dict[str, object] = {
        constants._NPI_PRIOR_DATES_SNAPSHOT_KEY: ("mrf", "npi_addr_prior_dates_20260101_cccccccccccc"),
    }
    await lease._drop_owned_prior_dates_snapshot(missing_lease_ctx)
    assert constants._NPI_PRIOR_DATES_SNAPSHOT_KEY in missing_lease_ctx

    monkeypatch.setattr(npi_module, "_assert_npi_import_lease", AsyncMock(side_effect=RuntimeError("lost")))
    await lease._drop_owned_prior_dates_snapshot(missing_lease_ctx)


@pytest.mark.asyncio
async def test_lease_cancel_save_tasks_handles_non_list_and_pending_tasks():
    """Verify save-task cancellation ignores non-lists and cancels active tasks cleanly."""
    await lease._cancel_npi_save_tasks(None)
    started = asyncio.Event()

    async def _waiter():
        started.set()
        await asyncio.Event().wait()

    pending_task = asyncio.create_task(_waiter())
    await started.wait()
    task_list = [pending_task]
    await lease._cancel_npi_save_tasks(task_list)
    assert pending_task.cancelled()
    assert task_list == []


@pytest.mark.asyncio
async def test_evidence_helpers_cover_config_drift_npi_scan_and_runtime_guards(
    monkeypatch,
    tmp_path: Path,
    npi_module,
):
    """Exercise evidence runtime drift, CSV/native NPI scanning, runtime checks, and union guard."""
    monkeypatch.setattr(npi_module, "resolve_nppes_evidence_runtime_config", lambda: SimpleNamespace(required=True))
    with pytest.raises(constants.NPIPrerequisiteError, match="configuration changed"):
        evidence._nppes_evidence_runtime_config({constants._NPPES_EVIDENCE_CONFIG_KEY: SimpleNamespace(required=False)})

    csv_path = tmp_path / "npi.csv"
    csv_path.write_text("NPI,Other\n1234567890,a\n,skip\n9876543210,b\n", encoding="utf-8")
    monkeypatch.setattr(npi_module, "_native_csv", None)
    assert await evidence._collect_nppes_npi_set(None, "primary", str(csv_path)) == {1234567890, 9876543210}

    monkeypatch.setattr(
        npi_module,
        "_native_csv",
        SimpleNamespace(csv_scan_int_column=lambda _path, _col: [111, 222]),
    )
    assert await evidence._collect_nppes_npi_set(None, "primary", str(csv_path)) == {111, 222}

    opened = object()
    monkeypatch.setattr(npi_module, "open_verified_nppes_legacy_text", lambda _layout, _kind: opened)
    assert evidence._open_nppes_source(object(), "primary", str(csv_path)) is opened

    with pytest.raises(constants.NPIPrerequisiteError, match="lease is missing"):
        await evidence._assert_nppes_postgres_runtime({})

    broken_lease = constants._NpiImportLease(
        manager=object(),
        connection=SimpleNamespace(fetchrow=AsyncMock(side_effect=RuntimeError("db down"))),
        backend_pid=12,
    )
    with pytest.raises(constants.NPIPrerequisiteError, match="durability configuration is invalid"):
        await evidence._assert_nppes_postgres_runtime({constants._NPI_IMPORT_LEASE_KEY: broken_lease})

    with pytest.raises(constants.NPIPrerequisiteError, match="member relation binding is invalid"):
        evidence._nppes_member_union("mrf", ())


@pytest.mark.asyncio
async def test_staging_rows_empty_address_and_prepare_staging_indexes(monkeypatch, npi_module):
    """Cover empty address short-circuit and full staging table/index preparation."""
    empty_row = {"Provider First Line Business Practice Location Address": ""}
    assert (
        staging_rows._build_npi_address_entry(
            empty_row,
            [0],
            address_type="primary",
            prefix="Business Practice Location Address",
        )
        is None
    )

    fake_model = SimpleNamespace(
        __main_table__="npi",
        __tablename__="npi",
        __my_index_elements__=["npi"],
        __my_initial_indexes__=[
            {"name": "code_gin", "index_elements": ["codes"], "using": "gin", "unique": True, "where": "npi > 0"}
        ],
    )
    monkeypatch.setattr(npi_module, "_NPI_STAGING_CLASSES", (fake_model,))
    monkeypatch.setattr(
        npi_module,
        "make_class",
        lambda base, suffix: SimpleNamespace(
            __main_table__=base.__main_table__,
            __tablename__=f"{base.__tablename__}_{suffix}",
            __table__=SimpleNamespace(primary_key=SimpleNamespace(columns=[])),
            __my_index_elements__=base.__my_index_elements__,
        ),
    )
    status_mock = AsyncMock()
    create_mock = AsyncMock()
    monkeypatch.setattr(npi_module.db, "status", status_mock)
    monkeypatch.setattr(npi_module.db, "create_table", create_mock)

    await staging_rows._prepare_npi_staging("20260901", "mrf")
    create_mock.assert_awaited_once()
    executed_statements = [call.args[0] for call in status_mock.await_args_list]
    assert executed_statements[0] == "DROP TABLE IF EXISTS mrf.npi_20260901;"
    assert "CREATE UNIQUE INDEX npi_20260901_idx_primary" in executed_statements[1]
    assert "USING gin" in executed_statements[2]
    assert "WHERE npi > 0" in executed_statements[2]


@pytest.mark.asyncio
async def test_process_npi_chunk_accepts_header_only_empty_chunk(monkeypatch, npi_module):
    """Header-only primary CSV chunks with empty reverse maps must not raise KeyError('npi')."""
    monkeypatch.setattr(npi_module, "source_enabled", lambda _src: False)
    save_mock = AsyncMock()
    monkeypatch.setattr(npi_module, "save_npi_data", save_mock)
    worker_ctx = {"redis": SimpleNamespace(enqueue_job=AsyncMock()), "import_date": "20260901"}
    empty_chunk = {
        "row_list": [],
        "npi_csv_map": {},
        "npi_csv_map_reverse": {},
        "taxonomy_int_code_map": {},
        "direct": True,
    }
    await staging_rows.process_npi_chunk(worker_ctx, empty_chunk)
    save_mock.assert_awaited_once()
    assert save_mock.await_args.args[1]["npi_obj_list"] == []


@pytest.mark.asyncio
async def test_enrichment_resolve_reraises_non_mismatch_runtime_error(monkeypatch, npi_module):
    """Non-mismatch RuntimeErrors propagate directly out of resolve_npi_address_archive."""
    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(return_value=0))
    monkeypatch.setattr(npi_module, "resolve_into_archive", AsyncMock(side_effect=RuntimeError("other error")))
    with pytest.raises(RuntimeError, match="other error"):
        await enrichment.resolve_npi_address_archive(
            staging_table="npi_address_20260901",
            field_map={"first_line": "first_line"},
            schema="mrf",
            cancel_check=AsyncMock(),
        )


@pytest.mark.asyncio
async def test_enrichment_stage_helpers_cover_present_and_missing_tables(monkeypatch, npi_module):
    """Exercise address enrichment branches for both present and missing auxiliary tables."""
    status_mock = AsyncMock()
    monkeypatch.setattr(npi_module.db, "status", status_mock)
    monkeypatch.setattr(npi_module, "refresh_taxonomy_arrays", AsyncMock(return_value=5))
    monkeypatch.setattr(npi_module, "archive_table_name", lambda: "address_archive_v2")
    monkeypatch.setattr(npi_module, "DEFAULT_ADDRESS_ARCHIVE_CUTOVER", True)
    monkeypatch.setattr(
        npi_module,
        "make_class",
        lambda base, suffix: SimpleNamespace(__tablename__=f"{base.__tablename__}_{suffix}"),
    )
    present_tables = {
        "npi_taxonomy_20260901",
        "nucc_taxonomy",
        "address_archive_v2",
        "address_checksum_map",
        "plan_npi_raw",
        "pricing_provider_procedure",
        "pricing_provider_prescription",
    }

    async def scalar_present(sql: str):
        if "information_schema.columns" in sql:
            return True
        return any(f"mrf.{name}'" in sql for name in present_tables)

    monkeypatch.setattr(npi_module.db, "scalar", scalar_present)
    recorded_phases: list[str] = []

    async def timed_phase(phase: str, awaitable):
        recorded_phases.append(phase)
        return await awaitable

    staged_address = SimpleNamespace(__tablename__="npi_address_20260901")
    await enrichment._enrich_npi_address_stage("mrf", "20260901", staged_address, timed_phase)
    assert recorded_phases == [
        "taxonomy_array_enrichment",
        "geocode_archive_enrichment",
        "plan_network_array_enrichment",
        "procedures_array_enrichment",
        "medications_array_enrichment",
    ]
    assert status_mock.await_count == 5

    recorded_phases.clear()
    monkeypatch.setattr(npi_module, "DEFAULT_ADDRESS_ARCHIVE_CUTOVER", False)
    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(return_value=None))
    await enrichment._enrich_npi_address_stage("mrf", "20260901", staged_address, timed_phase)
    assert recorded_phases == []


@pytest.mark.asyncio
async def test_enrichment_geo_legacy_and_additional_index_creation(monkeypatch, npi_module):
    """Exercise legacy checksum geo update and PostGIS-gated secondary index creation."""
    status_mock = AsyncMock()
    monkeypatch.setattr(npi_module.db, "status", status_mock)

    async def timed_phase(_phase: str, awaitable):
        return await awaitable

    staged_address = SimpleNamespace(__tablename__="npi_address_20260901")
    await enrichment._update_address_geo_from_archive("mrf", staged_address, "address_archive", False)
    assert "WHERE a.checksum = b.checksum" in status_mock.await_args.args[0]

    status_mock.reset_mock()
    model_with_indexes = SimpleNamespace(
        __my_additional_indexes__=[
            {"name": "geo_idx", "index_elements": ["Geography(ST_MakePoint(long, lat))"], "using": "gist"},
            {"name": "city_idx", "index_elements": ["city_name"], "using": "btree", "where": "city_name IS NOT NULL"},
        ]
    )
    await enrichment._create_staged_additional_indexes(
        "mrf",
        model_with_indexes,
        staged_address,
        AsyncMock(return_value=False),
        timed_phase,
    )
    assert status_mock.await_count == 1
    assert "USING btree" in status_mock.await_args.args[0]
    assert "WHERE city_name IS NOT NULL" in status_mock.await_args.args[0]

    status_mock.reset_mock()
    await enrichment._create_staged_additional_indexes(
        "mrf",
        model_with_indexes,
        staged_address,
        AsyncMock(return_value=True),
        timed_phase,
    )
    assert any("public.Geography(public.ST_MakePoint" in call.args[0] for call in status_mock.await_args_list)
