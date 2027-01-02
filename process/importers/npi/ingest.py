# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed NPPES source discovery, staging ingest, and evidence admission."""

from __future__ import annotations

import asyncio
import datetime
import glob
import os
import re
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path, PurePath
from typing import Any

from aiocsv import AsyncDictReader

from db.models import (
    NPIAddress,
    NPIData,
    NPIDataOtherIdentifier,
    NPIDataTaxonomy,
    NPIDataTaxonomyGroup,
)
from process.importers.npi.compat import npi_facade
from process.importers.npi.constants import (
    _NPI_IMPORT_LEASE_KEY,
    _NPI_PENDING_SAVE_TASKS_KEY,
    _NPI_PRIOR_DATES_SNAPSHOT_KEY,
    _NPPES_EVIDENCE_METRICS_KEY,
    _NPPES_EVIDENCE_RECEIPT_KEY,
    NPIPrerequisiteError,
    _npi_staging_model,
    _NpiImportLease,
)
from process.importers.npi.staging_rows import (
    _build_secondary_address_entry,
    _prepare_npi_address_rows,
)

_SQL_CHUNK_SIZE = 299999
_INT_KEY_RE = re.compile(r".*_\d+$")


@dataclass
class _NpiIngestState:
    ctx: dict[str, Any]
    task: dict[str, Any]
    context: dict[str, Any]
    run_id: str
    is_test_run: bool
    import_date: str
    db_schema: str
    evidence_config: Any
    scratch_root: Path | None
    use_canonical_addresses: bool
    max_pending_save_tasks: int
    taxonomy_int_code_map: dict[str, int] = field(default_factory=dict)
    pending_save_tasks: list[asyncio.Task[Any]] = field(default_factory=list)


@dataclass(frozen=True)
class _NpiArchiveFiles:
    legacy_layout: object | None
    npi_file: str
    pl_file: str
    other_file: str
    endpoint_file: str


async def _initialize_npi_import_state(
    ctx: dict[str, Any],
    task: dict[str, Any] | None,
) -> _NpiIngestState:
    facade = npi_facade()
    active_task = task or {}
    ctx.setdefault("context", {})
    context = ctx["context"]
    run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    if run_id:
        active_task = active_task.copy()
        active_task["run_id"] = run_id
    context["run"] = 0
    context.pop(_NPPES_EVIDENCE_RECEIPT_KEY, None)
    context.pop(_NPPES_EVIDENCE_METRICS_KEY, None)
    context.pop(_NPI_PRIOR_DATES_SNAPSHOT_KEY, None)
    await facade.raise_if_cancelled(ctx, active_task)
    if "test_mode" in active_task:
        context["test_mode"] = bool(active_task.get("test_mode"))
    is_test_run = bool(context.get("test_mode", False))
    if is_test_run and run_id:
        raise NPIPrerequisiteError("Controlled NPI test mode is unavailable without isolated publication")
    evidence_config = facade._nppes_evidence_runtime_config(context)
    if is_test_run and evidence_config.required:
        raise NPIPrerequisiteError("NPI test mode cannot admit immutable public evidence")
    has_scratch_root = evidence_config.required or bool(os.getenv("HLTHPRT_NPPES_PUBLIC_EVIDENCE_SCRATCH_ROOT"))
    scratch_root = facade.resolve_nppes_scratch_root() if has_scratch_root else None
    use_canonical_addresses = bool(facade.source_enabled("nppes"))
    pending_save_tasks: list[asyncio.Task[Any]] = []
    return _NpiIngestState(
        ctx=ctx,
        task=active_task,
        context=context,
        run_id=run_id,
        is_test_run=is_test_run,
        import_date=ctx["import_date"],
        db_schema=facade._runtime_db_schema(),
        evidence_config=evidence_config,
        scratch_root=scratch_root,
        use_canonical_addresses=use_canonical_addresses,
        max_pending_save_tasks=facade.DEFAULT_NPI_MAX_PENDING_SAVE_TASKS,
        pending_save_tasks=pending_save_tasks,
    )


async def _preflight_npi_import(state: _NpiIngestState) -> None:
    facade = npi_facade()
    await facade.ensure_database(state.is_test_run)
    await facade._acquire_npi_import_lease(state.context)
    await facade._assert_npi_import_lease(state.context)
    if state.evidence_config.required:
        await facade._assert_nppes_postgres_runtime(state.context)
    await facade._ensure_required_extensions()
    if state.evidence_config.required:
        await facade._assert_nppes_storage_catalog(state.context, state.db_schema)
    if facade._npi_requires_nucc(state.context):
        await facade._assert_nucc_ready(state.db_schema)
    if state.use_canonical_addresses:
        await facade._assert_nppes_canonical_ready(state.db_schema)
    state.taxonomy_int_code_map = await facade._load_nucc_taxonomy_int_code_map(state.db_schema)
    if state.taxonomy_int_code_map:
        print(f"Loaded {len(state.taxonomy_int_code_map)} NUCC taxonomy integer codes for NPI address load.")
    state.context[_NPI_PENDING_SAVE_TASKS_KEY] = state.pending_save_tasks


async def _discover_npi_sources(
    state: _NpiIngestState,
    cancel_check: Any,
) -> tuple[Any, list[Any]]:
    facade = npi_facade()
    prepared_chain = None
    if state.evidence_config.required:
        prepared_chain = await facade.prepare_nppes_release_chain(
            state.evidence_config,
            cancel_check=cancel_check,
        )
        facade.assert_nppes_scratch_capacity(prepared_chain, state.scratch_root)
        selected_sources = list(prepared_chain.archives)
    else:
        listing_url = os.environ["HLTHPRT_NPPES_DOWNLOAD_URL_DIR"] + os.environ["HLTHPRT_NPPES_DOWNLOAD_URL_FILE"]
        print(listing_url)
        html_source = await facade.download_it(listing_url)
        source_files = facade.listed_nppes_archive_names(html_source)
        file_limit = facade.TEST_NPI_MAX_FILES if state.is_test_run else None
        selected_sources = list(source_files[:file_limit] if file_limit else source_files)
    if not selected_sources:
        raise NPIPrerequisiteError("No NPPES source archives were discovered")
    return prepared_chain, selected_sources


async def _enqueue_or_flush_save(state: _NpiIngestState, coro: Any) -> None:
    state.pending_save_tasks.append(asyncio.create_task(coro))
    if len(state.pending_save_tasks) >= state.max_pending_save_tasks:
        await npi_facade()._drain_npi_save_tasks(state.pending_save_tasks)


def _glob_legacy_csv(tmpdirname: str, prefix: str) -> str:
    return [
        filename
        for filename in glob.glob(f"{tmpdirname}/{prefix}*.csv")
        if not os.path.basename(filename).endswith("_fileheader.csv")
    ][0]


async def _materialize_archive_files(
    prepared_archive: Any,
    archive_filename: str,
    tmpdirname: str,
) -> _NpiArchiveFiles | None:
    facade = npi_facade()
    print(f"Found: {archive_filename}")
    if prepared_archive is not None:
        legacy_layout = await facade.materialize_prepared_nppes_archive(
            prepared_archive,
            Path(tmpdirname),
        )
        return _NpiArchiveFiles(
            legacy_layout=legacy_layout,
            npi_file=str(legacy_layout.primary_path),
            pl_file=str(legacy_layout.practice_location_path),
            other_file=str(legacy_layout.other_name_path),
            endpoint_file=str(legacy_layout.endpoint_path),
        )
    tmp_filename = str(PurePath(str(tmpdirname), archive_filename))
    await facade.download_it_and_save(
        os.environ["HLTHPRT_NPPES_DOWNLOAD_URL_DIR"] + archive_filename,
        tmp_filename,
        chunk_size=10 * 1024 * 1024,
        cache_dir="/tmp",
    )
    print(f"Downloaded: {archive_filename}")
    file_size = os.path.getsize(tmp_filename)
    if os.environ.get("DEBUG"):
        print(f"DEBUG: Downloaded file {tmp_filename}, size: {file_size} bytes")
        if file_size > 100 * 1024 * 1024:
            print(f"File {tmp_filename} is too big, skipping")
            return None
    else:
        print(f"Downloaded file size: {file_size} bytes")
    await facade.unzip(tmp_filename, tmpdirname, buffer_size=10 * 1024 * 1024)
    return _NpiArchiveFiles(
        legacy_layout=None,
        npi_file=_glob_legacy_csv(tmpdirname, "npi"),
        pl_file=_glob_legacy_csv(tmpdirname, "pl_pfile"),
        other_file=_glob_legacy_csv(tmpdirname, "other"),
        endpoint_file=_glob_legacy_csv(tmpdirname, "endpoint"),
    )


async def _ensure_prior_dates_snapshot(state: _NpiIngestState) -> str:
    owned_snapshot = state.context.get(_NPI_PRIOR_DATES_SNAPSHOT_KEY)
    if owned_snapshot is not None:
        return str(owned_snapshot[1])
    facade = npi_facade()
    await facade._reclaim_abandoned_prior_dates_snapshots(state.db_schema, state.context)
    snapshot_stamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d")
    prior_dates_snapshot = f"npi_addr_prior_dates_{snapshot_stamp}_{uuid.uuid4().hex[:12]}"
    create_snapshot_sql = (
        f"CREATE TABLE {state.db_schema}.{prior_dates_snapshot} ("
        "npi bigint NOT NULL, type varchar(32) NOT NULL, checksum bigint, "
        "address_key uuid, first_line text, second_line text, city_name text, "
        "state_name text, postal_code text, country_code text, "
        "file_seq integer NOT NULL DEFAULT 0, date_added date)"
    )
    lease = state.context.get(_NPI_IMPORT_LEASE_KEY)
    if type(lease) is _NpiImportLease:
        await lease.connection.execute(create_snapshot_sql)
    else:
        await facade.db.status(create_snapshot_sql)
    state.context[_NPI_PRIOR_DATES_SNAPSHOT_KEY] = (state.db_schema, prior_dates_snapshot)
    return prior_dates_snapshot


async def _delete_npi_batch_chunks(
    state: _NpiIngestState,
    model_cls: Any,
    npi_ids: list[int],
    *,
    chunk_size: int,
    address_types: tuple[str, ...] = (),
    snap_sqls: tuple[str, str | None] | None = None,
    prior_file_seq: int = 0,
) -> None:
    facade = npi_facade()
    table = _npi_staging_model(model_cls, state.import_date)
    npi_column = getattr(table, "npi")
    for index in range(0, len(npi_ids), chunk_size):
        await facade.raise_if_cancelled(state.ctx, state.task)
        chunk = npi_ids[index : index + chunk_size]
        if snap_sqls is not None:
            snap_sql, absence_sql = snap_sqls
            await facade.db.status(snap_sql, npis=chunk, file_seq=prior_file_seq)
            if absence_sql is not None:
                await facade.db.status(absence_sql, npis=chunk, file_seq=prior_file_seq)
        delete_stmt = facade.db.delete(table.__table__).where(npi_column.in_(chunk))
        if address_types == ("secondary",):
            delete_stmt = delete_stmt.where(table.type == "secondary")
        elif address_types == ("primary", "mail"):
            delete_stmt = delete_stmt.where((table.type == "primary") | (table.type == "mail"))
        await delete_stmt.status()


def _prior_address_snap_sqls(
    state: _NpiIngestState,
    prior_dates_snapshot: str,
    addr_types: tuple[str, ...],
) -> tuple[str, str | None]:
    staged_addr_table = _npi_staging_model(NPIAddress, state.import_date).__tablename__
    staged_npi_data_table = _npi_staging_model(NPIData, state.import_date).__tablename__
    return npi_facade().snapshot_prior_npi_addresses_sql(
        state.db_schema,
        prior_dates_snapshot,
        staged_addr_table,
        addr_types=addr_types,
        staged_npi_data_table=staged_npi_data_table,
    )


async def _cleanup_replaced_npi_rows(
    state: _NpiIngestState,
    count_files: int,
    archive_files: _NpiArchiveFiles,
) -> None:
    facade = npi_facade()
    npi_set = await facade._collect_nppes_npi_set(archive_files.legacy_layout, "primary", archive_files.npi_file)
    prior_dates_snapshot = await _ensure_prior_dates_snapshot(state)
    prior_file_seq = count_files - 1
    primary_snap_sqls = _prior_address_snap_sqls(state, prior_dates_snapshot, ("primary", "mail"))
    pl_npi_set = await facade._collect_nppes_npi_set(
        archive_files.legacy_layout, "practice_location", archive_files.pl_file
    )
    secondary_snap_sqls = _prior_address_snap_sqls(state, prior_dates_snapshot, ("secondary",))
    # Snapshot and delete replaced secondary locations before deleting staged NPIData,
    # so secondary absence markers still see NPIs present in the prior file.
    await _delete_npi_batch_chunks(
        state,
        NPIAddress,
        list(pl_npi_set),
        chunk_size=10000,
        address_types=("secondary",),
        snap_sqls=secondary_snap_sqls,
        prior_file_seq=prior_file_seq,
    )
    npi_ids = list(npi_set)
    for model_cls in (NPIAddress, NPIData, NPIDataTaxonomyGroup, NPIDataTaxonomy):
        await _delete_npi_batch_chunks(
            state,
            model_cls,
            npi_ids,
            chunk_size=1000,
            address_types=("primary", "mail") if model_cls is NPIAddress else (),
            snap_sqls=primary_snap_sqls if model_cls is NPIAddress else None,
            prior_file_seq=prior_file_seq,
        )
    print(f"Cleaned up models for {len(npi_set)} NPIs due to multiple files.")

    other_npi_set = await facade._collect_nppes_npi_set(
        archive_files.legacy_layout, "other_name", archive_files.other_file
    )
    await _delete_npi_batch_chunks(state, NPIDataOtherIdentifier, list(other_npi_set), chunk_size=10000)
    print(f"Cleaned up models for {len(other_npi_set)} NPIs due to multiple files.")


async def _read_npi_csv_header_maps(
    legacy_layout: object | None,
    npi_file: str,
) -> tuple[dict[str, str], dict[str, str]]:
    facade = npi_facade()
    npi_csv_map: dict[str, str] = {}
    npi_csv_map_reverse: dict[str, str] = {}
    async with facade._open_nppes_source(legacy_layout, "primary", npi_file) as afp:
        async for source_csv_row in AsyncDictReader(afp, delimiter=","):
            for header_name in source_csv_row:
                if _INT_KEY_RE.match(header_name) or " Address" in header_name:
                    continue
                normalized_column_name = re.sub(r"\(.*\)", r"", header_name.lower()).strip().replace(" ", "_")
                npi_csv_map[header_name] = normalized_column_name
                npi_csv_map_reverse[normalized_column_name] = header_name
            break
    return npi_csv_map, npi_csv_map_reverse


def _emit_csv_progress(
    state: _NpiIngestState,
    *,
    phase: str,
    done: int,
    test_total: int,
    message: str,
    archive_filename: str,
) -> None:
    interval = 100 if state.is_test_run else 100_000
    if state.run_id and done and done % interval == 0:
        npi_facade().enqueue_live_progress(
            run_id=state.run_id,
            importer="npi",
            status="running",
            phase=phase,
            unit="rows",
            done=done,
            total=test_total if state.is_test_run else None,
            message=message,
            label=archive_filename,
        )


async def _ingest_primary_csv(
    state: _NpiIngestState,
    archive_files: _NpiArchiveFiles,
    archive_filename: str,
    sql_chunk_size: int,
) -> tuple[int, int]:
    facade = npi_facade()
    npi_csv_map, npi_csv_map_reverse = await _read_npi_csv_header_maps(
        archive_files.legacy_layout,
        archive_files.npi_file,
    )
    count = 0
    processed_rows = 0
    row_list: list[dict[str, Any]] = []
    async with facade._open_nppes_source(archive_files.legacy_layout, "primary", archive_files.npi_file) as afp:
        async for source_csv_row in AsyncDictReader(afp, delimiter=","):
            if not source_csv_row["NPI"]:
                continue
            if not count % sql_chunk_size:
                print(f"Processed: {count}")
            row_list.append(source_csv_row)
            processed_rows += 1
            _emit_csv_progress(
                state,
                phase="npi parsing primary rows",
                done=processed_rows,
                test_total=facade.TEST_NPI_ROWS,
                message=f"parsed {processed_rows} primary rows",
                archive_filename=archive_filename,
            )
            if count > sql_chunk_size:
                print(f"Sending to DB: {count}")
                await facade.raise_if_cancelled(state.ctx, state.task)
                npi_chunk_by_field = {
                    "row_list": row_list.copy(),
                    "npi_csv_map": npi_csv_map,
                    "npi_csv_map_reverse": npi_csv_map_reverse,
                    "taxonomy_int_code_map": state.taxonomy_int_code_map,
                    "direct": True,
                }
                await _enqueue_or_flush_save(state, facade.process_npi_chunk(state.ctx, npi_chunk_by_field))
                row_list.clear()
                count = 0
            else:
                count += 1
            if state.is_test_run and processed_rows >= facade.TEST_NPI_ROWS:
                break
    final_chunk_by_field = {
        "row_list": row_list.copy(),
        "npi_csv_map": npi_csv_map,
        "npi_csv_map_reverse": npi_csv_map_reverse,
        "taxonomy_int_code_map": state.taxonomy_int_code_map,
        "direct": True,
    }
    await facade.raise_if_cancelled(state.ctx, state.task)
    await _enqueue_or_flush_save(state, facade.process_npi_chunk(state.ctx, final_chunk_by_field))
    row_list.clear()
    return processed_rows, count


async def _ingest_other_names_csv(
    state: _NpiIngestState,
    archive_files: _NpiArchiveFiles,
    archive_filename: str,
    sql_chunk_size: int,
    count: int,
) -> int:
    facade = npi_facade()
    npi_other_org_list_dict: dict[Any, dict[str, Any]] = {}
    async with facade._open_nppes_source(archive_files.legacy_layout, "other_name", archive_files.other_file) as afp:
        processed_other = 0
        async for source_csv_row in AsyncDictReader(afp, delimiter=","):
            if not source_csv_row["NPI"]:
                continue
            if not count % sql_chunk_size:
                print(f"Other Names Processed: {count}")
            other_identifier_by_field: dict[str, Any] = {
                "npi": int(source_csv_row["NPI"]),
                "other_provider_identifier": source_csv_row["Provider Other Organization Name"],
                "other_provider_identifier_type_code": source_csv_row["Provider Other Organization Name Type Code"],
                "other_provider_identifier_state": None,
                "other_provider_identifier_issuer": None,
            }
            checksum = facade.return_checksum(list(other_identifier_by_field.values()))
            other_identifier_by_field["checksum"] = checksum
            npi_other_org_list_dict[checksum] = other_identifier_by_field
            if count > sql_chunk_size:
                print(f"Sending to DB: {count}")
                await facade.raise_if_cancelled(state.ctx, state.task)
                batch_by_key = {"npi_other_id_list": list(npi_other_org_list_dict.copy().values())}
                await _enqueue_or_flush_save(state, facade.save_npi_data(state.ctx, batch_by_key))
                npi_other_org_list_dict.clear()
                count = 0
            else:
                count += 1
            processed_other += 1
            _emit_csv_progress(
                state,
                phase="npi parsing other identifiers",
                done=processed_other,
                test_total=facade.TEST_NPI_OTHER_ROWS,
                message=f"parsed {processed_other} other identifier rows",
                archive_filename=archive_filename,
            )
            if state.is_test_run and processed_other >= facade.TEST_NPI_OTHER_ROWS:
                break
    final_batch_by_key = {"npi_other_id_list": list(npi_other_org_list_dict.copy().values())}
    await _enqueue_or_flush_save(state, facade.save_npi_data(state.ctx, final_batch_by_key))
    npi_other_org_list_dict.clear()
    return count


async def _flush_secondary_addresses(
    state: _NpiIngestState,
    npi_address_list_dict: dict[str, dict[str, Any]],
) -> None:
    prepared_addresses = _prepare_npi_address_rows(
        npi_address_list_dict.copy().values(),
        canonical_enabled=state.use_canonical_addresses,
    )
    await _enqueue_or_flush_save(
        state,
        npi_facade().save_npi_data(state.ctx, {"npi_address_list": prepared_addresses}),
    )


async def _ingest_secondary_addresses_csv(
    state: _NpiIngestState,
    archive_files: _NpiArchiveFiles,
    archive_filename: str,
    sql_chunk_size: int,
    count: int,
) -> int:
    facade = npi_facade()
    npi_address_list_dict: dict[str, dict[str, Any]] = {}
    async with facade._open_nppes_source(
        archive_files.legacy_layout, "practice_location", archive_files.pl_file
    ) as afp:
        processed_secondary = 0
        async for source_csv_row in AsyncDictReader(afp, delimiter=","):
            if (
                not source_csv_row["NPI"]
                and not source_csv_row["Provider Secondary Practice Location Address- Address Line 1"]
            ):
                continue
            if not count % sql_chunk_size:
                print(f"Secondary Addresses Processed: {count}")
            address_key, address_entry = _build_secondary_address_entry(source_csv_row)
            npi_address_list_dict[address_key] = address_entry
            if count > sql_chunk_size:
                print(f"Sending Secondary to DB: {count}")
                await facade.raise_if_cancelled(state.ctx, state.task)
                await _flush_secondary_addresses(state, npi_address_list_dict)
                npi_address_list_dict.clear()
                count = 0
            else:
                count += 1
            processed_secondary += 1
            _emit_csv_progress(
                state,
                phase="npi parsing secondary addresses",
                done=processed_secondary,
                test_total=facade.TEST_NPI_SECONDARY_ROWS,
                message=f"parsed {processed_secondary} secondary address rows",
                archive_filename=archive_filename,
            )
            if state.is_test_run and processed_secondary >= facade.TEST_NPI_SECONDARY_ROWS:
                print(f"Test mode: stopping secondary address scan at {processed_secondary} rows.")
                break
    await _flush_secondary_addresses(state, npi_address_list_dict)
    await facade.raise_if_cancelled(state.ctx, state.task)
    await facade._drain_npi_save_tasks(state.pending_save_tasks)
    npi_address_list_dict.clear()
    return count


def _emit_source_file_progress(
    state: _NpiIngestState,
    *,
    phase: str,
    done: int,
    total: int,
    message: str,
    archive_filename: str,
) -> None:
    if state.run_id:
        npi_facade().enqueue_live_progress(
            run_id=state.run_id,
            importer="npi",
            status="running",
            phase=phase,
            unit="files",
            done=done,
            total=total,
            message=message,
            label=archive_filename,
        )


async def _process_single_npi_source(
    state: _NpiIngestState,
    file_idx: int,
    source_entry: Any,
    total_sources: int,
) -> tuple[str, int] | None:
    facade = npi_facade()
    await facade.raise_if_cancelled(state.ctx, state.task)
    prepared_archive = source_entry if state.evidence_config.required else None
    archive_filename = prepared_archive.archive_name if prepared_archive is not None else source_entry
    count_files = file_idx + 1
    current_sql_chunk_size = min(_SQL_CHUNK_SIZE, facade.TEST_NPI_ROWS) if state.is_test_run else _SQL_CHUNK_SIZE
    print(f"Round {count_files} for {archive_filename}")
    _emit_source_file_progress(
        state,
        phase="npi downloading source",
        done=file_idx,
        total=total_sources,
        message=f"downloading file {count_files}/{total_sources}",
        archive_filename=archive_filename,
    )
    with tempfile.TemporaryDirectory(dir=state.scratch_root) as tmpdirname:
        archive_files = await _materialize_archive_files(prepared_archive, archive_filename, tmpdirname)
        if archive_files is None:
            return None
        if count_files > 1:
            current_sql_chunk_size = max(_SQL_CHUNK_SIZE // 26, 1)
            await _cleanup_replaced_npi_rows(state, count_files, archive_files)
        for source_file_path in (
            archive_files.endpoint_file,
            archive_files.other_file,
            archive_files.pl_file,
            archive_files.npi_file,
        ):
            print(f"Files: {source_file_path}")
        processed_rows, count = await _ingest_primary_csv(
            state, archive_files, archive_filename, current_sql_chunk_size
        )
        count = await _ingest_other_names_csv(state, archive_files, archive_filename, current_sql_chunk_size, count)
        count = await _ingest_secondary_addresses_csv(
            state, archive_files, archive_filename, current_sql_chunk_size, count
        )
    if state.evidence_config.required and processed_rows <= 0:
        raise NPIPrerequisiteError("NPPES primary member did not contain source rows")
    print(f"Processed: {count}")
    _emit_source_file_progress(
        state,
        phase="npi source processed",
        done=count_files,
        total=total_sources,
        message=f"processed file {count_files}/{total_sources}",
        archive_filename=archive_filename,
    )
    return (archive_filename, processed_rows)


async def _admit_nppes_evidence_chain(
    state: _NpiIngestState,
    prepared_chain: Any,
    staged_source_record_counts: list[tuple[str, int]],
    cancel_check: Any,
) -> None:
    facade = npi_facade()
    chain_receipt = await facade.import_nppes_public_evidence_chain(
        prepared_chain,
        state.evidence_config,
        expected_source_record_counts=tuple(staged_source_record_counts),
        schema=state.db_schema,
        cancel_check=cancel_check,
    )
    validated_receipt = facade.validate_nppes_public_evidence_chain_receipt(chain_receipt)
    await facade._assert_nppes_canonical_stage_parity(
        validated_receipt,
        state.import_date,
        state.db_schema,
    )
    state.context[_NPPES_EVIDENCE_RECEIPT_KEY] = validated_receipt
    state.context[_NPPES_EVIDENCE_METRICS_KEY] = facade._nppes_evidence_metrics(validated_receipt)


async def run_npi_import_attempt(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> None:
    """Download, parse, stage, and verify the configured NPPES dissemination files."""
    facade = npi_facade()
    state = await _initialize_npi_import_state(ctx, task)
    await _preflight_npi_import(state)

    async def evidence_cancel_check() -> None:
        """Propagate the control-run cancellation state into evidence work."""
        await facade.raise_if_cancelled(state.ctx, state.task)

    prepared_chain, selected_sources = await _discover_npi_sources(state, evidence_cancel_check)
    await facade.raise_if_cancelled(state.ctx, state.task)
    await facade._assert_npi_import_lease(state.context)
    await facade._prepare_npi_staging(state.import_date, state.db_schema)
    if state.run_id:
        facade.enqueue_live_progress(
            run_id=state.run_id,
            importer="npi",
            status="running",
            phase="npi sources discovered",
            unit="files",
            done=0,
            total=len(selected_sources),
            message=f"{len(selected_sources)} source files discovered",
        )
    staged_source_record_counts: list[tuple[str, int]] = []
    for file_idx, source_entry in enumerate(selected_sources):
        staged_count = await _process_single_npi_source(state, file_idx, source_entry, len(selected_sources))
        if staged_count is not None and state.evidence_config.required:
            staged_source_record_counts.append(staged_count)
    if state.evidence_config.required:
        await _admit_nppes_evidence_chain(state, prepared_chain, staged_source_record_counts, evidence_cancel_check)
    if state.pending_save_tasks:
        raise NPIPrerequisiteError("NPI staged writes did not drain")
    state.context.pop(_NPI_PENDING_SAVE_TASKS_KEY, None)
    state.context["run"] = state.context.get("run", 0) + 1
