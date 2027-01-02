# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for decomposed NPI ingest and finalization orchestration paths."""

from __future__ import annotations

import asyncio
import csv
import datetime
import importlib
import shutil
import zipfile
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from asyncpg import DuplicateTableError

from db.models import NPIAddress, NPIData, NPIDataOtherIdentifier, NPIDataTaxonomy, NPIPhoneStaffing
from process.importers.npi import constants, finalize, ingest
from tests.test_process_npi_import import _minimal_npi_row
from tests.test_process_npi_unit import _fake_make_class_factory, _ShutdownRawConnection


@pytest.fixture
def npi_module():
    return importlib.import_module("process.npi")


class _FakeDeleteStmt:
    def __init__(self, log: list[str], table_name: str) -> None:
        self.log = log
        self.table_name = table_name

    def where(self, _cond):
        return self

    async def status(self) -> None:
        self.log.append(f"delete:{self.table_name}")


class _FakeColumn:
    def in_(self, chunk):
        return _FakeColumn()

    def __eq__(self, other):
        return _FakeColumn()

    def __or__(self, other):
        return _FakeColumn()


def _secondary_csv_rows(count: int) -> list[dict[str, str]]:
    entries = [
        {
            "NPI": str(1000000000 + idx),
            "Provider Secondary Practice Location Address- Address Line 1": f"{idx} Side St",
            "Provider Secondary Practice Location Address-  Address Line 2": "",
            "Provider Secondary Practice Location Address - City Name": "Austin",
            "Provider Secondary Practice Location Address - State Name": "TX",
            "Provider Secondary Practice Location Address - Postal Code": "78703",
            "Provider Secondary Practice Location Address - Country Code (If outside U.S.)": "US",
            "Provider Secondary Practice Location Address - Telephone Number": "5125550111",
            "Provider Practice Location Address - Fax Number": "",
        }
        for idx in range(count)
    ]
    entries.append({key: "" for key in entries[0]})
    return entries


def _other_name_csv_rows(count: int) -> list[dict[str, str]]:
    entries = [
        {
            "NPI": str(1000000000 + idx),
            "Provider Other Organization Name": f"DBA {idx}",
            "Provider Other Organization Name Type Code": "3",
        }
        for idx in range(count)
    ]
    entries.append(
        {
            "NPI": "",
            "Provider Other Organization Name": "Skip",
            "Provider Other Organization Name Type Code": "3",
        }
    )
    return entries


def _build_multi_row_nppes_zip(tmp_path: Path, name: str, count: int) -> Path:
    """Create a multi-row synthetic NPPES archive containing blank sentinel rows."""
    source_dir = tmp_path / f"src_{name}"
    source_dir.mkdir()
    primary_rows = [_minimal_npi_row() | {"NPI": str(1000000000 + idx)} for idx in range(count)]
    primary_rows.append(_minimal_npi_row() | {"NPI": ""})
    for filename, entries in (
        ("npidata_pfile_2026.csv", primary_rows),
        ("pl_pfile_2026.csv", _secondary_csv_rows(count)),
        ("othername_pfile_2026.csv", _other_name_csv_rows(count)),
        ("endpoint_pfile_2026.csv", [{"NPI": "1000000000"}]),
    ):
        with (source_dir / filename).open("w", newline="") as fp:
            writer = csv.DictWriter(fp, fieldnames=list(entries[0]))
            writer.writeheader()
            writer.writerows(entries)
    zip_path = tmp_path / name
    with zipfile.ZipFile(zip_path, "w") as archive:
        for file_path in source_dir.iterdir():
            archive.write(file_path, arcname=file_path.name)
    return zip_path


def _install_multi_file_ingest_mocks(
    monkeypatch,
    npi_module,
    zip_by_name: dict[str, Path],
    delete_events: list[str],
    progress_events: list[str],
) -> None:
    monkeypatch.setenv("HLTHPRT_NPPES_DOWNLOAD_URL_DIR", "https://example.test/")
    monkeypatch.setenv("HLTHPRT_NPPES_DOWNLOAD_URL_FILE", "index.html")
    monkeypatch.setattr(ingest, "_SQL_CHUNK_SIZE", 1)
    monkeypatch.setattr(npi_module, "DEFAULT_NPI_MAX_PENDING_SAVE_TASKS", 1)
    monkeypatch.setattr(npi_module, "source_enabled", lambda _src: True)
    html_links = "".join(f'<a href="{name}">{name}</a>' for name in zip_by_name)
    monkeypatch.setattr(npi_module, "download_it", AsyncMock(return_value=html_links))

    async def fake_download_and_save(url: str, target_path: str, **_kwargs):
        shutil.copyfile(zip_by_name[url.rsplit("/", 1)[-1]], target_path)

    async def fake_unzip(src_path: str, target_dir: str, **_kwargs):
        with zipfile.ZipFile(src_path) as archive:
            archive.extractall(target_dir)

    monkeypatch.setattr(npi_module, "download_it_and_save", fake_download_and_save)
    monkeypatch.setattr(npi_module, "unzip", fake_unzip)
    for attr_name in (
        "ensure_database",
        "_acquire_npi_import_lease",
        "_assert_npi_import_lease",
        "_ensure_required_extensions",
        "_assert_nucc_ready",
        "_assert_nppes_canonical_ready",
        "_prepare_npi_staging",
        "_reclaim_abandoned_prior_dates_snapshots",
        "save_npi_data",
    ):
        monkeypatch.setattr(npi_module, attr_name, AsyncMock())
    monkeypatch.setattr(npi_module, "_load_nucc_taxonomy_int_code_map", AsyncMock(return_value={"207Q00000X": 7}))
    monkeypatch.setattr(npi_module, "enqueue_live_progress", lambda **kwargs: progress_events.append(kwargs["phase"]))
    monkeypatch.setattr(
        npi_module,
        "snapshot_prior_npi_addresses_sql",
        lambda *_args, **_kwargs: ("SNAP_SQL", "ABSENCE_SQL"),
    )
    monkeypatch.setattr(npi_module.db, "status", AsyncMock())
    monkeypatch.setattr(npi_module.db, "delete", lambda tbl: _FakeDeleteStmt(delete_events, tbl.name))
    monkeypatch.setattr(
        npi_module,
        "make_class",
        lambda base, suffix: SimpleNamespace(
            __main_table__=getattr(base, "__main_table__", base.__tablename__),
            __tablename__=f"{base.__tablename__}_{suffix}",
            __table__=SimpleNamespace(name=f"{base.__tablename__}_{suffix}"),
            npi=_FakeColumn(),
            type=_FakeColumn(),
        ),
    )


@pytest.mark.asyncio
async def test_ingest_multi_file_cleanup_chunk_flushing_and_progress(monkeypatch, tmp_path: Path, npi_module):
    """Exercise multi-file snapshot cleanup, mid-stream chunk flushing, and live progress."""
    zip_one = _build_multi_row_nppes_zip(tmp_path, "NPPES_Data_Dissemination_20260301_V2.zip", 3)
    zip_two = _build_multi_row_nppes_zip(tmp_path, "NPPES_Data_Dissemination_20260308_V2.zip", 3)
    delete_events: list[str] = []
    progress_events: list[str] = []
    lease_execs: list[str] = []
    _install_multi_file_ingest_mocks(
        monkeypatch,
        npi_module,
        {zip_one.name: zip_one, zip_two.name: zip_two},
        delete_events,
        progress_events,
    )

    lease_conn = SimpleNamespace(execute=AsyncMock(side_effect=lambda sql: lease_execs.append(sql)))
    worker_ctx = {
        "context": {
            "control_run_id": "run_multi",
            constants._NPI_IMPORT_LEASE_KEY: constants._NpiImportLease(object(), lease_conn, 99),
        },
        "redis": SimpleNamespace(enqueue_job=AsyncMock(), get=AsyncMock(return_value=None)),
        "import_date": "20260308",
    }
    await npi_module.process_data(worker_ctx, {})

    assert worker_ctx["context"]["run"] == 1
    assert any("CREATE TABLE mrf.npi_addr_prior_dates_" in sql for sql in lease_execs)
    assert "delete:npi_address_20260308" in delete_events
    assert "delete:npi_other_identifier_20260308" in delete_events
    assert "npi sources discovered" in progress_events
    assert "npi source processed" in progress_events


@pytest.mark.asyncio
async def test_ingest_debug_skip_and_snapshot_reuse_without_lease(monkeypatch, tmp_path: Path, npi_module):
    """Cover DEBUG large-file skip and non-lease prior-dates snapshot reuse."""
    monkeypatch.setenv("HLTHPRT_NPPES_DOWNLOAD_URL_DIR", "https://example.test/")
    monkeypatch.setenv("DEBUG", "1")
    monkeypatch.setattr(npi_module, "download_it_and_save", AsyncMock())
    monkeypatch.setattr(ingest.os.path, "getsize", lambda _path: 200 * 1024 * 1024)
    assert await ingest._materialize_archive_files(None, "huge.zip", str(tmp_path)) is None

    status_mock = AsyncMock()
    monkeypatch.setattr(npi_module.db, "status", status_mock)
    monkeypatch.setattr(npi_module, "_reclaim_abandoned_prior_dates_snapshots", AsyncMock())
    state = ingest._NpiIngestState(
        ctx={"redis": SimpleNamespace(enqueue_job=AsyncMock())},
        task={},
        context={},
        run_id="run_cap",
        is_test_run=True,
        import_date="20260308",
        db_schema="mrf",
        evidence_config=SimpleNamespace(required=False),
        scratch_root=None,
        use_canonical_addresses=False,
        max_pending_save_tasks=4,
    )
    snap_one = await ingest._ensure_prior_dates_snapshot(state)
    snap_two = await ingest._ensure_prior_dates_snapshot(state)
    assert snap_one == snap_two
    status_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_ingest_test_caps_and_empty_required_member_rejection(monkeypatch, tmp_path: Path, npi_module):
    """Cover test-mode CSV row caps and required-mode rejection of empty primary members."""
    zip_path = _build_multi_row_nppes_zip(tmp_path, "NPPES_Data_Dissemination_20260315_V2.zip", 2)
    extract_dir = tmp_path / "extracted"
    with zipfile.ZipFile(zip_path) as archive:
        archive.extractall(extract_dir)
    archive_files = ingest._NpiArchiveFiles(
        legacy_layout=None,
        npi_file=str(extract_dir / "npidata_pfile_2026.csv"),
        pl_file=str(extract_dir / "pl_pfile_2026.csv"),
        other_file=str(extract_dir / "othername_pfile_2026.csv"),
        endpoint_file=str(extract_dir / "endpoint_pfile_2026.csv"),
    )
    state = ingest._NpiIngestState(
        ctx={"redis": SimpleNamespace(enqueue_job=AsyncMock())},
        task={},
        context={},
        run_id="run_cap",
        is_test_run=True,
        import_date="20260308",
        db_schema="mrf",
        evidence_config=SimpleNamespace(required=False),
        scratch_root=None,
        use_canonical_addresses=False,
        max_pending_save_tasks=4,
    )
    monkeypatch.setattr(npi_module, "TEST_NPI_ROWS", 1)
    monkeypatch.setattr(npi_module, "TEST_NPI_OTHER_ROWS", 1)
    monkeypatch.setattr(npi_module, "TEST_NPI_SECONDARY_ROWS", 1)
    monkeypatch.setattr(npi_module, "save_npi_data", AsyncMock())
    monkeypatch.setattr(npi_module, "raise_if_cancelled", AsyncMock())
    monkeypatch.setattr(npi_module, "enqueue_live_progress", lambda **_kwargs: None)
    processed_rows, count = await ingest._ingest_primary_csv(state, archive_files, "archive.zip", 50)
    assert processed_rows == 1
    count = await ingest._ingest_other_names_csv(state, archive_files, "archive.zip", 50, count)
    await ingest._ingest_secondary_addresses_csv(state, archive_files, "archive.zip", 50, count)

    state.evidence_config = SimpleNamespace(required=True)
    monkeypatch.setattr(ingest, "_materialize_archive_files", AsyncMock(return_value=archive_files))
    monkeypatch.setattr(ingest, "_ingest_primary_csv", AsyncMock(return_value=(0, 0)))
    monkeypatch.setattr(ingest, "_ingest_other_names_csv", AsyncMock(return_value=0))
    monkeypatch.setattr(ingest, "_ingest_secondary_addresses_csv", AsyncMock(return_value=0))
    with pytest.raises(constants.NPIPrerequisiteError, match="did not contain source rows"):
        await ingest._process_single_npi_source(state, 0, SimpleNamespace(archive_name="empty.zip"), 1)


@pytest.mark.asyncio
async def test_finalize_validators_rotation_and_progress_helpers(monkeypatch, npi_module):
    """Cover finalization input validators, index rotation, and progress/timing helpers."""
    with pytest.raises(constants.NPIPrerequisiteError, match="attempt identity is missing"):
        finalize._required_npi_control_attempt({}, "")
    with pytest.raises(constants.NPIPrerequisiteError, match="import date is invalid"):
        finalize._canonical_publication_import_date("not-a-date")
    with pytest.raises(constants.NPIPrerequisiteError, match="census is incomplete"):
        finalize._canonical_publication_row_counts({})
    with pytest.raises(constants.NPIPrerequisiteError, match="census is invalid"):
        finalize._canonical_publication_row_counts(dict.fromkeys(finalize.NPI_CANONICAL_TABLES, -1))
    with pytest.raises(constants.NPIPrerequisiteError, match="publication commit is invalid"):
        finalize._install_npi_committed_control_state({}, {})

    missing_stage_conn = SimpleNamespace(fetch=AsyncMock(return_value=[]))
    with pytest.raises(constants.NPIPrerequisiteError, match="staging table disappeared"):
        await finalize._lock_npi_publication_relations(
            missing_stage_conn,
            schema="mrf",
            stage_table_by_live_table={"npi": "npi_20260901"},
        )

    rot_conn = _ShutdownRawConnection({"npi_20260901": 1})
    async with rot_conn.transaction():
        await finalize._rotate_npi_canonical_table(
            rot_conn,
            schema="testschema",
            live_table="npi",
            stage_table="npi_20260901",
            index_suffixes=("taxonomy_idx",),
        )
    assert any("npi_20260901_idx_taxonomy_idx" in ev for ev in rot_conn.events)

    emitted_messages: list[str] = []
    monkeypatch.setattr(
        npi_module, "enqueue_live_progress", lambda **kwargs: emitted_messages.append(kwargs["message"])
    )
    finalize._emit_npi_shutdown_progress("", "skip", "running", 0)
    finalize._emit_npi_shutdown_progress("run_1", "phase_a", "failed", 0)
    finalize._emit_npi_shutdown_progress("run_1", "phase_a", "running", 1)
    assert emitted_messages == ["npi shutdown phase_a failed", "npi shutdown phase_a completed"]

    monkeypatch.setattr(npi_module, "print_time_info", lambda _s: (_ for _ in ()).throw(RuntimeError("bad clock")))
    finalize._print_time_info_best_effort("ignored")


@pytest.mark.asyncio
async def test_finalize_commit_reload_on_fresh_connection(monkeypatch, npi_module):
    """Exercise unsettled, receipted, and pool-error commit reload paths."""

    @asynccontextmanager
    async def _driver_conn():
        @asynccontextmanager
        async def _tx():
            yield

        yield SimpleNamespace(transaction=_tx, execute=AsyncMock())

    receipt_commit = finalize.NpiCanonicalPublicationCommit(SimpleNamespace(run_id="run_receipt"), "t1", "t1")
    monkeypatch.setattr(npi_module.db, "acquire_driver", _driver_conn)
    monkeypatch.setattr(npi_module, "has_settled_npi_publication", AsyncMock(return_value=False))
    assert (
        await finalize._load_npi_commit_on_fresh_connection(
            schema="mrf", commit=receipt_commit, progress_by_name={}, metrics_by_name={}
        )
        is None
    )

    monkeypatch.setattr(npi_module, "has_settled_npi_publication", AsyncMock(return_value=True))
    monkeypatch.setattr(npi_module, "load_committed_npi_publication", AsyncMock(return_value=receipt_commit))
    assert (
        await finalize._load_npi_commit_on_fresh_connection(
            schema="mrf", commit=receipt_commit, progress_by_name={}, metrics_by_name={}
        )
        is receipt_commit
    )

    monkeypatch.setattr(
        npi_module.db, "acquire_driver", lambda: (_ for _ in ()).throw(RuntimeError("pool unavailable"))
    )
    assert (
        await finalize._load_npi_commit_on_fresh_connection(
            schema="mrf", commit=receipt_commit, progress_by_name={}, metrics_by_name={}
        )
        is None
    )


@pytest.mark.asyncio
async def test_finalize_publication_transaction_cancellation_and_precommit_errors(monkeypatch, npi_module):
    """Exercise CancelledError propagation and pre-commit exception passthrough."""

    @asynccontextmanager
    async def _cancel_tx():
        yield
        raise asyncio.CancelledError()

    receipt_commit = finalize.NpiCanonicalPublicationCommit(SimpleNamespace(run_id="run_receipt"), "t1", "t1")
    cancel_lease = constants._NpiImportLease(object(), SimpleNamespace(transaction=_cancel_tx), 10)
    monkeypatch.setattr(npi_module, "_reconcile_npi_commit_after_error", AsyncMock(return_value=None))
    with pytest.raises(asyncio.CancelledError):
        async with finalize._npi_publication_transaction(
            lease=cancel_lease,
            schema="mrf",
            context={},
            publication_state_by_name={"commit": receipt_commit, "progress": {}, "metrics": {}},
        ):
            assert True

    with pytest.raises(ValueError, match="pre-commit"):
        async with finalize._npi_publication_transaction(
            lease=cancel_lease,
            schema="mrf",
            context={},
            publication_state_by_name={},
        ):
            raise ValueError("pre-commit")


def _sample_finalize_state() -> finalize._NpiFinalizeState:
    return finalize._NpiFinalizeState(
        ctx={"import_date": "20260901"},
        context={"run": 1, "start": datetime.datetime.now(datetime.UTC)},
        import_date="20260901",
        run_id="run_fin",
        attempt_id="run_fin:abc",
        attempt_started_at="2026-09-01T00:00:00+00:00",
        db_schema="mrf",
        evidence_receipt=None,
        evidence_metrics={"mode": "off"},
    )


@pytest.mark.asyncio
async def test_finalize_preflight_timing_postgis_and_canonical_phases(monkeypatch, npi_module):
    """Exercise timed phase failure, PostGIS probe caching, preflight guards, and canonical phases."""
    state = _sample_finalize_state()
    monkeypatch.setattr(npi_module, "enqueue_live_progress", lambda **_kwargs: None)

    async def _boom():
        raise RuntimeError("phase exploded")

    with pytest.raises(RuntimeError, match="phase exploded"):
        await finalize._run_timed_shutdown_phase(state, "bad_phase", _boom())
    assert state.phase_timings[-1]["status"] == "failed"

    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(side_effect=[None, None]))
    assert await finalize._has_postgis_support(state) is False
    assert await finalize._has_postgis_support(state) is False
    assert await finalize._prepare_finalize_state({"import_date": "20260901", "context": {"run": 0}}) is None

    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setenv("DB_SCHEMA", "mrf")
    monkeypatch.setattr(npi_module, "_assert_npi_import_lease", AsyncMock())
    monkeypatch.setattr(npi_module, "_nppes_evidence_runtime_config", lambda _ctx: SimpleNamespace(required=False))
    monkeypatch.setattr(npi_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(npi_module, "_npi_requires_nucc", lambda _ctx: True)
    monkeypatch.setattr(npi_module, "_assert_nucc_ready", AsyncMock())
    monkeypatch.setattr(npi_module, "source_enabled", lambda _src: True)
    monkeypatch.setattr(npi_module, "_assert_nppes_canonical_ready", AsyncMock())
    monkeypatch.setattr(npi_module, "make_class", _fake_make_class_factory("mrf"))
    base_ctx = {
        "import_date": "20260901",
        "context": {
            "run": 1,
            "control_run_id": "run_fin",
            "_control_attempt_id": "run_fin:abc",
            "_control_attempt_started_at": "2026-09-01T00:00:00+00:00",
        },
    }
    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(return_value=None))
    with pytest.raises(constants.NPIPrerequisiteError, match="staging table set is incomplete"):
        await finalize._prepare_finalize_state(base_ctx)

    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(side_effect=["ok"] * 6 + [100]))
    monkeypatch.setattr(npi_module.func, "count", lambda _v: "cnt")
    monkeypatch.setattr(npi_module, "select", lambda *_v: "sel")
    with pytest.raises(constants.NPIPrerequisiteError, match="address census is incomplete"):
        await finalize._prepare_finalize_state(base_ctx)


@pytest.mark.asyncio
async def test_finalize_canonical_backfill_and_stage_enrichment(monkeypatch, npi_module):
    """Exercise canonical backfill toggles, stage enrichment, and phone staffing guards."""
    state = _sample_finalize_state()
    monkeypatch.setattr(npi_module, "enqueue_live_progress", lambda **_kwargs: None)
    monkeypatch.setattr(npi_module, "source_enabled", lambda _src: True)
    monkeypatch.setattr(npi_module, "make_class", _fake_make_class_factory("mrf"))
    monkeypatch.setattr(npi_module, "resolve_npi_address_archive", AsyncMock(return_value=SimpleNamespace(staged=10)))
    monkeypatch.setattr(
        npi_module,
        "refresh_archive_geocodes_from_openaddresses_sharded",
        AsyncMock(return_value=SimpleNamespace(exact_updates=1, fuzzy_updates=2, relaxed_updates=3)),
    )
    monkeypatch.setenv("HLTHPRT_NPI_OPENADDRESSES_BACKFILL", "1")
    stats = await finalize._run_canonical_address_phases(state, "npi_address_20260901")
    assert stats.staged == 10
    monkeypatch.setenv("HLTHPRT_NPI_OPENADDRESSES_BACKFILL", "0")
    await finalize._run_canonical_address_phases(state, "npi_address_20260901")

    @asynccontextmanager
    async def _db_tx():
        yield

    monkeypatch.setattr(npi_module.db, "transaction", _db_tx)
    monkeypatch.setattr(npi_module.db, "status", AsyncMock())
    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(return_value=None))
    monkeypatch.setattr(npi_module, "refresh_do_business_as", AsyncMock())
    monkeypatch.setattr(npi_module, "refresh_npi_search_taxonomy_codes", AsyncMock())
    monkeypatch.setattr(npi_module, "rebuild_phone_staffing_table", AsyncMock())
    monkeypatch.setattr(
        npi_module,
        "_NPI_STAGING_CLASSES",
        (NPIData, NPIDataOtherIdentifier, NPIDataTaxonomy, NPIAddress, NPIPhoneStaffing),
    )
    staged_map = await finalize._enrich_and_index_stages(state)
    assert NPIPhoneStaffing.__main_table__ in staged_map

    monkeypatch.setattr(npi_module, "_NPI_STAGING_CLASSES", (NPIData, NPIPhoneStaffing))
    with pytest.raises(constants.NPIPrerequisiteError, match="address staging model is unavailable"):
        await finalize._enrich_and_index_stages(state)


@pytest.mark.asyncio
async def test_finalize_vacuum_missing_table_and_unreceipted_commit_guards(monkeypatch, npi_module):
    """Exercise vacuum disappearance guard, unreceipted commit, and missing lease check."""
    state = _sample_finalize_state()
    staged_map = {NPIData.__main_table__: SimpleNamespace(__tablename__="npi_20260901")}
    monkeypatch.setattr(npi_module, "_NPI_STAGING_CLASSES", (NPIData,))
    monkeypatch.setattr(npi_module.db, "scalar", AsyncMock(return_value=None))
    with pytest.raises(constants.NPIPrerequisiteError, match="disappeared before vacuum"):
        await finalize._vacuum_staged_tables(state, staged_map)

    unreceipted_commit = finalize.NpiCanonicalPublicationCommit(None, "2026-09-01", "2026-09-01")
    monkeypatch.setattr(npi_module, "commit_unreceipted_npi_publication", AsyncMock(return_value=unreceipted_commit))
    seal = finalize._NpiPublicationSeal(
        stage_table_by_live_table={"npi": "npi_20260901"},
        stage_row_counts_by_table={"npi": 1},
        publication_row_counts=(1, 1, 1, 1, 1, 1),
        terminal_progress_by_name={"phase": "npi published"},
    )
    pub_state: dict[str, object] = {}
    await finalize._commit_publication_receipt(
        state, constants._NpiImportLease(object(), object(), 1), "mrf", "2026-09-01", seal, {}, pub_state
    )
    assert pub_state["commit"] is unreceipted_commit

    monkeypatch.setattr(npi_module, "raise_if_cancelled", AsyncMock())
    monkeypatch.setattr(npi_module, "_assert_npi_import_lease", AsyncMock())
    with pytest.raises(constants.NPIPrerequisiteError, match="lease is missing"):
        await finalize._publish_with_lock_retries(state, staged_map, {})


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence_receipt", [None, SimpleNamespace(chain_ref="penpc1_" + "a" * 43)])
async def test_publish_rejects_invalid_import_date_before_transaction(monkeypatch, npi_module, evidence_receipt):
    """Invalid import dates fail before entering the publication transaction regardless of receipt."""
    state = _sample_finalize_state()
    state.import_date = "20260230"
    state.evidence_receipt = evidence_receipt
    state.context[constants._NPI_IMPORT_LEASE_KEY] = constants._NpiImportLease(object(), object(), 77)
    entered_transactions: list[bool] = []

    @asynccontextmanager
    async def _forbidden_tx(**_kwargs):
        entered_transactions.append(True)
        yield

    monkeypatch.setattr(npi_module, "raise_if_cancelled", AsyncMock())
    monkeypatch.setattr(npi_module, "_assert_npi_import_lease", AsyncMock())
    monkeypatch.setattr(npi_module, "_npi_publication_transaction", _forbidden_tx)
    with pytest.raises(constants.NPIPrerequisiteError, match="import date is invalid"):
        await finalize._publish_with_lock_retries(state, {}, {})
    assert entered_transactions == []


@pytest.mark.asyncio
async def test_startup_handles_duplicate_archive_table(monkeypatch, npi_module):
    """Cover DuplicateTableError handling during startup archive table initialization."""
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    monkeypatch.setenv("DB_SCHEMA", "mrf")
    monkeypatch.setattr(npi_module, "my_init_db", AsyncMock())
    monkeypatch.setattr(npi_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(npi_module, "_ensure_required_extensions", AsyncMock())
    monkeypatch.setattr(npi_module.db, "create_table", AsyncMock(side_effect=DuplicateTableError("exists")))

    startup_ctx: dict[str, object] = {}
    await npi_module.startup(startup_ctx)
    assert startup_ctx["context"]["run"] == 0
