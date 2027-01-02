# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Drug aggregate refresh, formulary ingestion, batch persistence, and JSON index streaming."""

from __future__ import annotations

import asyncio
import datetime
import os
import tempfile
from collections.abc import Iterable, Iterator
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import urlparse

import ijson
from aiofile import async_open
from dateutil.parser import parse as parse_date
from sqlalchemy import func, literal, or_, select

from db.models import (
    ImportLog,
    MRFAddress,
    MRFAddressEvidence,
    NPIAddress,
    NPIDataOtherIdentifier,
    NPIDataTaxonomyGroup,
    PlanBenefitsMarketplace,
    PlanDrugRaw,
    PlanDrugStats,
    PlanDrugTierStats,
    PlanNetworkTierRaw,
    PlanNPIRaw,
    db,
)
from process.ext.utils import (
    download_it_and_save,
    ensure_database,
    flush_error_log,
    get_import_schema,
    log_error,
    make_class,
    push_objects,
)
from process.importers.mrf_initial.chunking import (
    _cleanup_mrf_chunk_file,
    _has_enqueued_mrf_file_chunks,
    _mark_mrf_task_terminal,
)
from process.importers.mrf_initial.compat import initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    MRF_QUEUE_NAME,
    TEST_DRUG_RECORDS,
    TEST_FORMULARY_URLS,
    TEST_PLAN_URLS,
    TEST_PROVIDER_URLS,
    _extract_plan_years,
    _mrf_formulary_flush_rows,
    _parse_optional_bool,
    is_test_mode,
)
from process.importers.mrf_initial.run_state import (
    _has_registered_mrf_work,
    _mark_mrf_work_done,
    _mrf_task_work_id,
    _mrf_url_job_id,
)
from process.importers.mrf_initial.staging_tables import (
    _push_mrf_address_rows,
    _push_mrf_duplicate_tolerant_rows,
)

_PLAN_DRUG_STATS_COLUMNS = (
    "total_drugs",
    "auth_required",
    "auth_not_required",
    "step_required",
    "step_not_required",
    "quantity_limit",
    "quantity_no_limit",
    "last_updated_on",
)

_MRF_INDEX_STREAM_SPECS: tuple[dict[str, Any], ...] = (
    {
        "item_path": "plan_urls.item",
        "kind": "plan",
        "function_name": "process_plan",
        "test_limit": TEST_PLAN_URLS,
        "test_limit_name": "TEST_PLAN_URLS",
        "label": "Plan",
        "deduplicate": False,
        "separate_incomplete_error": False,
    },
    {
        "item_path": "formulary_urls.item",
        "kind": "formulary",
        "function_name": "process_formulary",
        "test_limit": TEST_FORMULARY_URLS,
        "test_limit_name": "TEST_FORMULARY_URLS",
        "label": "Formulary",
        "deduplicate": False,
        "separate_incomplete_error": True,
    },
    {
        "item_path": "provider_urls.item",
        "kind": "provider",
        "function_name": "process_provider",
        "test_limit": TEST_PROVIDER_URLS,
        "test_limit_name": "TEST_PROVIDER_URLS",
        "label": "Provider",
        "deduplicate": True,
        "separate_incomplete_error": True,
    },
)


def _chunked(values: Iterable[Any], chunk_size: int = 500) -> Iterator[list[Any]]:
    unique_entries = [entry for entry in set(values) if entry]
    for idx in range(0, len(unique_entries), chunk_size):
        yield unique_entries[idx : idx + chunk_size]


def _plan_drug_stats_select(plan_drug_table: Any, plan_ids: list[str] | None = None) -> Any:
    statement = select(
        plan_drug_table.c.plan_id.label("plan_id"),
        func.count().label("total_drugs"),
        func.count().filter(plan_drug_table.c.prior_authorization.is_(True)).label("auth_required"),
        func.count()
        .filter(
            or_(
                plan_drug_table.c.prior_authorization.is_(False),
                plan_drug_table.c.prior_authorization.is_(None),
            )
        )
        .label("auth_not_required"),
        func.count().filter(plan_drug_table.c.step_therapy.is_(True)).label("step_required"),
        func.count()
        .filter(
            or_(
                plan_drug_table.c.step_therapy.is_(False),
                plan_drug_table.c.step_therapy.is_(None),
            )
        )
        .label("step_not_required"),
        func.count().filter(plan_drug_table.c.quantity_limit.is_(True)).label("quantity_limit"),
        func.count()
        .filter(
            or_(
                plan_drug_table.c.quantity_limit.is_(False),
                plan_drug_table.c.quantity_limit.is_(None),
            )
        )
        .label("quantity_no_limit"),
        func.max(plan_drug_table.c.last_updated_on).label("last_updated_on"),
    )
    if plan_ids is None:
        statement = statement.where(plan_drug_table.c.plan_id.is_not(None))
    else:
        statement = statement.where(plan_drug_table.c.plan_id.in_(plan_ids))
    return statement.group_by(plan_drug_table.c.plan_id)


def _plan_drug_stats_upsert(stats_table: Any, stats_select: Any) -> Any:
    db_handle = initial_override("db", db)
    stats_insert = db_handle.insert(stats_table).from_select(
        ("plan_id", *_PLAN_DRUG_STATS_COLUMNS),
        stats_select,
    )
    return stats_insert.on_conflict_do_update(
        index_elements=[stats_table.c.plan_id],
        set_={column_name: getattr(stats_insert.excluded, column_name) for column_name in _PLAN_DRUG_STATS_COLUMNS},
    )


def _plan_drug_tier_upsert(plan_drug_table: Any, tier_table: Any, plan_ids: list[str] | None = None) -> Any:
    db_handle = initial_override("db", db)
    tier_label = func.coalesce(plan_drug_table.c.drug_tier, literal("UNKNOWN"))
    tier_select = select(
        plan_drug_table.c.plan_id.label("plan_id"),
        tier_label.label("drug_tier"),
        func.count().label("drug_count"),
    )
    if plan_ids is None:
        tier_select = tier_select.where(plan_drug_table.c.plan_id.is_not(None))
    else:
        tier_select = tier_select.where(plan_drug_table.c.plan_id.in_(plan_ids))
    tier_select = tier_select.group_by(plan_drug_table.c.plan_id, tier_label)
    tier_insert = db_handle.insert(tier_table).from_select(
        ("plan_id", "drug_tier", "drug_count"),
        tier_select,
    )
    return tier_insert.on_conflict_do_update(
        index_elements=[tier_table.c.plan_id, tier_table.c.drug_tier],
        set_={"drug_count": tier_insert.excluded.drug_count},
    )


async def _refresh_plan_drug_statistics(
    plan_ids: Iterable[str] | None,
    import_date: str,
    db_schema: str,
) -> None:
    """Refresh aggregate drug statistics for the selected plans."""
    filtered_plan_ids: list[str] | None = None
    if plan_ids is not None:
        filtered_plan_ids = [plan_id for plan_id in set(plan_ids) if plan_id]
        if not filtered_plan_ids:
            return

    make_class_fn = initial_override("make_class", make_class)
    plan_drug_table = make_class_fn(PlanDrugRaw, import_date, schema_override=db_schema).__table__
    stats_table = make_class_fn(PlanDrugStats, import_date, schema_override=db_schema).__table__
    tier_table = make_class_fn(PlanDrugTierStats, import_date, schema_override=db_schema).__table__
    plan_id_chunks: Iterable[list[str] | None] = (None,) if filtered_plan_ids is None else _chunked(filtered_plan_ids)
    for plan_id_chunk in plan_id_chunks:
        stats_select = _plan_drug_stats_select(plan_drug_table, plan_id_chunk)
        await _plan_drug_stats_upsert(stats_table, stats_select).status()
        await _plan_drug_tier_upsert(plan_drug_table, tier_table, plan_id_chunk).status()


async def _refresh_all_plan_drug_statistics(import_date: str, db_schema: str) -> None:
    make_class_fn = initial_override("make_class", make_class)
    db_handle = initial_override("db", db)
    plan_drug_cls = make_class_fn(PlanDrugRaw, import_date, schema_override=db_schema)
    qualified_name = f"{db_schema}.{plan_drug_cls.__tablename__}"
    exists = await db_handle.scalar("SELECT to_regclass(:qualified_name)", qualified_name=qualified_name)
    if not exists:
        initial_logger().info("Skipping plan-drug stats refresh; %s does not exist", qualified_name)
        return
    refresh_fn = initial_override("_refresh_plan_drug_statistics", _refresh_plan_drug_statistics)
    await refresh_fn(None, import_date, db_schema)


async def _plan_summary_dependencies_ready(db_schema: str) -> tuple[bool, list[str]]:
    db_handle = initial_override("db", db)
    missing_tables: list[str] = []
    for table_name in ("plan_attributes", "plan_benefits", "plan_prices"):
        qualified_name = f"{db_schema}.{table_name}"
        exists = await db_handle.scalar("SELECT to_regclass(:qualified_name)", qualified_name=qualified_name)
        if not exists:
            missing_tables.append(table_name)
    return (len(missing_tables) == 0, missing_tables)


async def _log_formulary_row_error(task: dict[str, Any], import_log: Any, message: str) -> None:
    log_error_fn = initial_override("log_error", log_error)
    await log_error_fn(
        "err",
        message,
        task.get("issuer_array"),
        task.get("url"),
        "formulary",
        "json",
        import_log,
    )


def _formulary_record_identity(formulary_record: dict[str, Any]) -> tuple[str, str, list[Any]] | None:
    rxnorm_id = str(formulary_record.get("rxnorm_id", "")).strip()
    drug_name = str(formulary_record.get("drug_name", "")).strip()
    plan_entry_list = formulary_record.get("plans") or []
    if not rxnorm_id or not drug_name or not isinstance(plan_entry_list, list) or not plan_entry_list:
        return None
    return rxnorm_id, drug_name, plan_entry_list


def _formulary_plan_row(
    formulary_record: dict[str, Any],
    plan_entry: dict[str, Any],
    rxnorm_id: str,
    drug_name: str,
) -> dict[str, Any] | None:
    plan_id = str(plan_entry.get("plan_id", "")).strip()
    plan_id_type = str(plan_entry.get("plan_id_type", "")).strip()
    if not plan_id or not plan_id_type:
        return None
    drug_tier = plan_entry.get("drug_tier")
    if isinstance(drug_tier, str):
        drug_tier = drug_tier.strip().upper()
    last_updated_on = None
    if formulary_record.get("last_updated_on"):
        try:
            last_updated_on = datetime.datetime.combine(
                parse_date(formulary_record["last_updated_on"], fuzzy=True),
                datetime.datetime.min.time(),
            )
        except ValueError, TypeError:
            last_updated_on = None
    return {
        "plan_id": plan_id,
        "plan_id_type": plan_id_type,
        "rxnorm_id": rxnorm_id,
        "drug_name": drug_name,
        "drug_tier": drug_tier,
        "prior_authorization": _parse_optional_bool(plan_entry.get("prior_authorization")),
        "step_therapy": _parse_optional_bool(plan_entry.get("step_therapy")),
        "quantity_limit": _parse_optional_bool(plan_entry.get("quantity_limit")),
        "last_updated_on": last_updated_on,
    }


async def _append_formulary_record_rows(
    task: dict[str, Any],
    import_log: Any,
    formulary_record: dict[str, Any],
    drug_row_list: list[dict[str, Any]],
) -> int:
    log_row_error_fn = initial_override("_log_formulary_row_error", _log_formulary_row_error)
    record_identity = _formulary_record_identity(formulary_record)
    if record_identity is None:
        rxnorm_id = str(formulary_record.get("rxnorm_id", "")).strip()
        await log_row_error_fn(task, import_log, f"Missing required drug fields. rxnorm_id={rxnorm_id!r}")
        return 0
    rxnorm_id, drug_name, plan_entry_list = record_identity
    plan_year = task.get("context", {}).get("mrf_plan_year")
    for plan_entry in plan_entry_list:
        if not isinstance(plan_entry, dict):
            await log_row_error_fn(task, import_log, f"Malformed plan entry for rxnorm_id={rxnorm_id}")
            continue
        if plan_year is not None and plan_year not in _extract_plan_years(plan_entry):
            continue
        drug_row = _formulary_plan_row(formulary_record, plan_entry, rxnorm_id, drug_name)
        if drug_row is None:
            await log_row_error_fn(task, import_log, f"Plan entry missing identifiers for rxnorm_id={rxnorm_id}")
            continue
        drug_row_list.append(drug_row)
    return 1


async def _read_formulary_file(
    task: dict[str, Any],
    import_log: Any,
    plan_drug_model: Any,
    tmp_filename: str,
    drug_limit: int | None,
    formulary_flush_rows: int,
) -> None:
    ijson_mod = initial_override("ijson", ijson)
    push_fn = initial_override("_push_mrf_duplicate_tolerant_rows", _push_mrf_duplicate_tolerant_rows)
    append_rows_fn = initial_override("_append_formulary_record_rows", _append_formulary_record_rows)
    drug_row_list: list[dict[str, Any]] = []
    processed = 0
    async with async_open(tmp_filename, "rb") as afp:
        async for formulary_record in ijson_mod.items(afp, "item", use_float=True):
            accepted_record_count = await append_rows_fn(task, import_log, formulary_record, drug_row_list)
            if not accepted_record_count:
                continue
            processed += 1
            if drug_limit and processed >= drug_limit:
                break
            if len(drug_row_list) > formulary_flush_rows:
                await push_fn(drug_row_list, plan_drug_model)
                drug_row_list.clear()
    if drug_row_list:
        await push_fn(drug_row_list, plan_drug_model)


async def _is_formulary_file_staged(
    ctx: dict[str, Any],
    task: dict[str, Any],
    source_url: str,
    download_url: str,
    tmp_filename: str,
    import_log: Any,
) -> bool:
    try:
        await initial_override("download_it_and_save", download_it_and_save)(
            download_url,
            tmp_filename,
            context={"issuer_array": task["issuer_array"], "source": "formulary"},
            logger=import_log,
        )
    except Exception as exc:
        initial_logger().warning("Failed to download formulary data from %s: %s", source_url, exc)
        await initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)(
            ctx, task, "formulary", cleanup_chunk=True
        )
        return False
    return True


async def _is_formulary_file_imported(
    ctx: dict[str, Any],
    task: dict[str, Any],
    import_log: Any,
    plan_drug_model: Any,
    tmp_filename: str,
    drug_limit: int | None,
    formulary_flush_rows: int,
) -> bool:
    ijson_mod = initial_override("ijson", ijson)
    read_fn = initial_override("_read_formulary_file", _read_formulary_file)
    log_row_error_fn = initial_override("_log_formulary_row_error", _log_formulary_row_error)
    mark_terminal_fn = initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)
    try:
        await read_fn(task, import_log, plan_drug_model, tmp_filename, drug_limit, formulary_flush_rows)
    except (ijson_mod.IncompleteJSONError, ijson_mod.JSONError) as exc:
        message = (
            f"Incomplete JSON: can't read expected data. {exc}"
            if isinstance(exc, ijson_mod.IncompleteJSONError)
            else f"JSON Parsing Error: {exc}"
        )
        await log_row_error_fn(task, import_log, message)
        await mark_terminal_fn(ctx, task, "formulary", cleanup_chunk=True)
        return False
    return True


async def run_process_formulary(ctx: dict[str, Any], task: dict[str, Any]) -> int | None:
    """Download and store formulary (drugs.json) data for an issuer."""
    if "context" in task:
        ctx["context"] = task["context"]
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = initial_override("is_test_mode", is_test_mode)(ctx)
    drug_limit = initial_override("TEST_DRUG_RECORDS", TEST_DRUG_RECORDS) if is_test_mode_enabled else None
    formulary_flush_rows = initial_override("_mrf_formulary_flush_rows", _mrf_formulary_flush_rows)(
        is_test_mode_enabled
    )
    source_url = str(task.get("source_url") or task.get("url") or "")
    download_url = str(task.get("input_url") or source_url)
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)

    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    myimportlog = make_class_fn(ImportLog, import_date, schema_override=db_schema)
    myplan_drug = make_class_fn(PlanDrugRaw, import_date, schema_override=db_schema)

    print("Starting Formulary file data download: ", source_url)
    with tempfile.TemporaryDirectory() as tmpdirname:
        source_path = Path(urlparse(download_url).path if download_url.startswith("file://") else source_url)
        tmp_filename = str(PurePath(str(tmpdirname), source_path.name))
        stage_fn = initial_override("_is_formulary_file_staged", _is_formulary_file_staged)
        is_staged = await stage_fn(ctx, task, source_url, download_url, tmp_filename, myimportlog)
        if not is_staged:
            return None

        enqueue_chunks_fn = initial_override("_has_enqueued_mrf_file_chunks", _has_enqueued_mrf_file_chunks)
        if await enqueue_chunks_fn(ctx, task, tmp_filename, "formulary", "process_formulary"):
            await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(
                ctx, _mrf_task_work_id(ctx, task, "formulary")
            )
            return 1

        import_fn = initial_override("_is_formulary_file_imported", _is_formulary_file_imported)
        is_imported = await import_fn(
            ctx, task, myimportlog, myplan_drug, tmp_filename, drug_limit, formulary_flush_rows
        )
        if not is_imported:
            return None

    await initial_override("flush_error_log", flush_error_log)(myimportlog)
    await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(ctx, _mrf_task_work_id(ctx, task, "formulary"))
    initial_override("_cleanup_mrf_chunk_file", _cleanup_mrf_chunk_file)(task)
    return 1


async def run_save_mrf_data(ctx: dict[str, Any], task: dict[str, Any]) -> None:
    """Persist one queued batch of normalized MRF records."""
    if "context" in task:
        ctx["context"] = task["context"]
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = bool(ctx.get("context", {}).get("test_mode"))
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)
    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    push_fn = initial_override("push_objects", push_objects)
    push_addresses_fn = initial_override("_push_mrf_address_rows", _push_mrf_address_rows)
    pending_writes: list[Any] = []
    print("Got task for saving MRF data")
    for key in task:
        match key:
            case "plan_npi":
                stage = make_class_fn(PlanNPIRaw, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["plan_npi"], stage, rewrite=True))
            case "plan_networktier":
                stage = make_class_fn(PlanNetworkTierRaw, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["plan_networktier"], stage, rewrite=True))
            case "plan_drugs":
                stage = make_class_fn(PlanDrugRaw, import_date, schema_override=db_schema)
                await push_fn(task["plan_drugs"], stage, rewrite=True)
            case "plan_benefits_marketplace":
                stage = make_class_fn(PlanBenefitsMarketplace, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["plan_benefits_marketplace"], stage))
            case "mrf_address":
                stage = make_class_fn(MRFAddress, import_date, schema_override=db_schema)
                pending_writes.append(push_addresses_fn(task["mrf_address"], stage))
            case "mrf_address_evidence":
                stage = make_class_fn(MRFAddressEvidence, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["mrf_address_evidence"], stage))
            case "npi_other_id_list":
                stage = make_class_fn(NPIDataOtherIdentifier, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["npi_other_id_list"], stage, rewrite=True))
            case "npi_taxonomy_group_list":
                stage = make_class_fn(NPIDataTaxonomyGroup, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["npi_taxonomy_group_list"], stage, rewrite=True))
            case "npi_address_list":
                stage = make_class_fn(NPIAddress, import_date, schema_override=db_schema)
                pending_writes.append(push_fn(task["npi_address_list"], stage, rewrite=True))
            case "context":
                continue
            case _:
                print("Some wrong key passed")
    await asyncio.gather(*pending_writes)


async def _enqueue_mrf_index_stream_items(
    ctx: dict[str, Any],
    task: dict[str, Any],
    stream: Any,
    stream_spec_map: dict[str, Any],
    limit: int | None,
) -> None:
    """Register and enqueue one class of URLs from an MRF index stream."""
    ijson_mod = initial_override("ijson", ijson)
    register_work_fn = initial_override("_has_registered_mrf_work", _has_registered_mrf_work)
    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    redis = ctx["redis"]
    job_scope = str(ctx["context"].get("control_run_id") or ctx["context"]["import_date"])
    enqueued_count = 0
    seen_urls: set[str] = set()
    should_deduplicate = stream_spec_map["deduplicate"]
    async for raw_url in ijson_mod.items(stream, stream_spec_map["item_path"], use_float=True):
        url = str(raw_url).strip() if should_deduplicate else raw_url
        if should_deduplicate and (not url or url in seen_urls):
            continue
        if should_deduplicate:
            seen_urls.add(url)
        print(f"{stream_spec_map['label']} URL: {url}")
        work_id = _mrf_url_job_id(stream_spec_map["kind"], job_scope, str(url))
        child_task_map = {
            "url": url,
            "issuer_array": task["issuer_array"],
            "context": ctx["context"],
            "work_id": work_id,
        }
        if not await register_work_fn(
            redis,
            job_scope,
            work_id,
            function_name=stream_spec_map["function_name"],
            task=child_task_map,
        ):
            continue
        await redis.enqueue_job(
            stream_spec_map["function_name"],
            child_task_map,
            _queue_name=queue_name,
            _job_id=work_id,
        )
        enqueued_count += 1
        if limit and enqueued_count >= limit:
            break


async def _has_enqueued_mrf_index_file(
    ctx: dict[str, Any],
    task: dict[str, Any],
    tmp_filename: str,
    import_log: Any,
    stream_spec_map: dict[str, Any],
    limit: int | None,
) -> bool:
    """Enqueue one index array and terminalize malformed input."""
    ijson_mod = initial_override("ijson", ijson)
    enqueue_items_fn = initial_override("_enqueue_mrf_index_stream_items", _enqueue_mrf_index_stream_items)
    async with async_open(tmp_filename, "rb") as stream:
        try:
            await enqueue_items_fn(ctx, task, stream, stream_spec_map, limit)
            return True
        except ijson_mod.IncompleteJSONError as exc:
            if stream_spec_map["separate_incomplete_error"]:
                message = f"Incomplete JSON: can't read expected data. {exc}"
                source_kind = "index"
            else:
                message = f"JSON Parsing Error: {exc}"
                source_kind = "json_index"
        except ijson_mod.JSONError as exc:
            message = f"JSON Parsing Error: {exc}"
            source_kind = "json_index"
    await initial_override("log_error", log_error)(
        "err",
        message,
        task.get("issuer_array"),
        task.get("url"),
        source_kind,
        "json",
        import_log,
    )
    await initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)(ctx, task, "index")
    return False


async def run_process_json_index(ctx: dict[str, Any], task: dict[str, Any]) -> None:
    """Download an MRF JSON index and enqueue its plan, formulary, and provider URLs."""
    print(f"CTX: {ctx} \n TASK: {task}")
    if "context" in task:
        ctx["context"] = task["context"]
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = initial_override("is_test_mode", is_test_mode)(ctx)
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)
    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    import_log = initial_override("make_class", make_class)(ImportLog, import_date, schema_override=db_schema)
    enqueue_file_fn = initial_override("_has_enqueued_mrf_index_file", _has_enqueued_mrf_index_file)
    with tempfile.TemporaryDirectory() as tmpdirname:
        raw_url = task.get("url")
        if not isinstance(raw_url, (str, os.PathLike)):
            raise TypeError(f"expected str, bytes or os.PathLike object, not {type(raw_url).__name__}")
        source_path = Path(raw_url)
        tmp_filename = str(PurePath(str(tmpdirname), source_path.name))
        try:
            await initial_override("download_it_and_save", download_it_and_save)(
                raw_url,
                tmp_filename,
                context={"issuer_array": task["issuer_array"], "source": "json_index"},
                logger=import_log,
            )
        except Exception as exc:
            initial_logger().warning("Failed to download MRF index data from %s: %s", raw_url, exc)
            await initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)(ctx, task, "index")
            return
        for stream_spec_map in _MRF_INDEX_STREAM_SPECS:
            limit_override = initial_override(stream_spec_map["test_limit_name"], stream_spec_map["test_limit"])
            limit = limit_override if is_test_mode_enabled else None
            if not await enqueue_file_fn(ctx, task, tmp_filename, import_log, stream_spec_map, limit):
                return
        await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(ctx, _mrf_task_work_id(ctx, task, "index"))
