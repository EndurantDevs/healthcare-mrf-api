# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Initial CMS PUF bootstrap staging and index job fan-out for MRF imports."""

from __future__ import annotations

import asyncio
import glob
import json
import os
import tempfile
from collections.abc import Iterable
from pathlib import PurePath
from typing import Any

from db.models import Issuer, Plan, PlanTransparency
from process.cms_puf_catalog import cms_puf_entries, cms_puf_mrf_urls
from process.ext.archive import unzip
from process.ext.utils import download_it_and_save, ensure_database, get_import_schema, make_class, push_objects
from process.importers.mrf_initial.catalog_archives import (
    _transparency_zip_path,
    import_unknown_state_issuers_data,
    update_issuer_names_data,
)
from process.importers.mrf_initial.compat import call_mark_control_run, initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    MRF_FINISH_QUEUE_NAME,
    MRF_QUEUE_NAME,
    TEST_PLAN_TRANSPARENCY_ROWS,
    TEST_PLAN_URLS,
    TEST_UNKNOWN_STATE_ROWS,
    _coerce_plan_year,
    _is_truthy,
)
from process.importers.mrf_initial.run_state import (
    _has_registered_mrf_work,
    _init_mrf_run_state,
    _mrf_job_scope,
    _mrf_run_state_id,
    _mrf_url_job_id,
    _purge_other_mrf_runs,
)
from process.importers.mrf_initial.staging_tables import _prepare_import_tables
from process.live_progress import enqueue_live_progress
from process.mrf_workbook import read_mrf_workbook

_TRANSPARENCY_COLUMN_BY_HEADING = {
    "State": "state",
    "Issuer_Name": "issuer_name",
    "Issuer_ID": "issuer_id",
    "Is_Issuer_New_to_Exchange? (Yes_or_No)": "new_issuer_to_exchange",
    "Is_Issuer_New_to_Exchange?(Yes_or_No)": "new_issuer_to_exchange",
    "SADP_Only?": "sadp_only",
    "SADP_Only": "sadp_only",
    "Plan_ID": "plan_id",
    "QHP/SADP": "qhp_sadp",
    "QHP or SADP?": "qhp_sadp",
    "Plan_Type": "plan_type",
    "Metal_Level": "metal",
    "URL_Claims_Payment_Policies": "claims_payment_policies_url",
}


def _configure_init_context(ctx: dict[str, Any], task: dict[str, Any]) -> tuple[bool, str | None, int | None]:
    is_test_mode_enabled = bool(task.get("test_mode"))
    run_id = str(task.get("run_id") or "").strip() or None
    ctx.setdefault("context", {})
    ctx["context"]["test_mode"] = is_test_mode_enabled
    configured_year = task.get("plan_year")
    plan_year = _coerce_plan_year(configured_year)
    if configured_year is not None and plan_year is None:
        raise ValueError("Invalid plan_year")
    if plan_year is None:
        ctx["context"].pop("mrf_plan_year", None)
    else:
        ctx["context"]["mrf_plan_year"] = plan_year
    if run_id:
        ctx["context"]["control_run_id"] = run_id
    if "mrf_file_chunking" in task:
        ctx["context"]["mrf_file_chunking"] = task["mrf_file_chunking"]
    return is_test_mode_enabled, run_id, plan_year


def _resolve_transparency_columns(header_row: Iterable[Any]) -> dict[str, int]:
    column_index_by_name: dict[str, int] = {}
    for col_idx, heading in enumerate(header_row):
        if heading in _TRANSPARENCY_COLUMN_BY_HEADING:
            column_index_by_name[_TRANSPARENCY_COLUMN_BY_HEADING[heading]] = col_idx
    missing_columns = set(_TRANSPARENCY_COLUMN_BY_HEADING.values()) - column_index_by_name.keys() - {"sadp_only"}
    if missing_columns:
        raise ValueError(f"Transparency worksheet missing columns: {', '.join(sorted(missing_columns))}")
    return column_index_by_name


def _build_transparency_row(
    worksheet_row: list[Any],
    column_index_by_name: dict[str, int],
    file_year: int,
) -> dict[str, Any]:
    return {
        "state": str(worksheet_row[column_index_by_name["state"]].upper()),
        "issuer_name": str(worksheet_row[column_index_by_name["issuer_name"]]),
        "issuer_id": int(worksheet_row[column_index_by_name["issuer_id"]]),
        "new_issuer_to_exchange": _is_truthy(
            worksheet_row[column_index_by_name["new_issuer_to_exchange"]],
            ("yes", "y"),
        ),
        "sadp_only": (
            _is_truthy(worksheet_row[column_index_by_name["sadp_only"]], ("yes", "y"))
            if "sadp_only" in column_index_by_name
            else None
        ),
        "plan_id": str(worksheet_row[column_index_by_name["plan_id"]]),
        "year": file_year,
        "qhp_sadp": str(worksheet_row[column_index_by_name["qhp_sadp"]]),
        "plan_type": str(worksheet_row[column_index_by_name["plan_type"]]),
        "metal": str(worksheet_row[column_index_by_name["metal"]]),
        "claims_payment_policies_url": str(worksheet_row[column_index_by_name["claims_payment_policies_url"]]),
    }


async def _stage_transparency_sheet(
    worksheet_rows: Iterable[list[Any]],
    file_year: int,
    transparency_stage: Any,
    issuer_names_by_id: dict[int, str],
    *,
    remaining_test_rows: int | None,
) -> int:
    os_mod = initial_override("os", os)
    push_fn = initial_override("push_objects", push_objects)
    row_counter = 0
    column_index_by_name: dict[str, int] = {}
    staged_rows: list[dict[str, Any]] = []
    emitted_count = 0
    for worksheet_row in worksheet_rows:
        if row_counter > 2:
            if not any(cell_value is not None and str(cell_value).strip() for cell_value in worksheet_row):
                continue
            transparency_row = _build_transparency_row(worksheet_row, column_index_by_name, file_year)
            issuer_names_by_id[transparency_row["issuer_id"]] = transparency_row["issuer_name"]
            staged_rows.append(transparency_row)
            emitted_count += 1
            if row_counter > int(os_mod.environ.get("HLTHPRT_SAVE_PER_PACK", 50)):
                row_counter = 3
                await push_fn(staged_rows, transparency_stage)
                staged_rows = []
            if remaining_test_rows is not None and emitted_count >= remaining_test_rows:
                break
        elif row_counter == 2:
            column_index_by_name = _resolve_transparency_columns(worksheet_row)
        row_counter += 1

    await push_fn(staged_rows, transparency_stage)
    return emitted_count


async def _stage_transparency_files(
    tmpdirname: str,
    transparency_stage: Any,
    *,
    is_test_mode_enabled: bool,
) -> dict[int, str]:
    entries_fn = initial_override("cms_puf_entries", cms_puf_entries)
    download_fn = initial_override("download_it_and_save", download_it_and_save)
    unzip_fn = initial_override("unzip", unzip)
    read_workbook_fn = initial_override("read_mrf_workbook", read_mrf_workbook)
    zip_path_fn = initial_override("_transparency_zip_path", _transparency_zip_path)
    glob_mod = initial_override("glob", glob)
    os_mod = initial_override("os", os)
    test_row_limit = initial_override("TEST_PLAN_TRANSPARENCY_ROWS", TEST_PLAN_TRANSPARENCY_ROWS)
    issuer_names_by_id: dict[int, str] = {}
    for file_idx, catalog_entry in enumerate(entries_fn("plan_transparency")):
        if is_test_mode_enabled and file_idx >= 1:
            break
        zip_path = zip_path_fn(tmpdirname, file_idx, catalog_entry)
        await download_fn(catalog_entry["url"], zip_path)
        await unzip_fn(zip_path, tmpdirname)
        workbook_path = glob_mod.glob(f"{tmpdirname}/*.xlsx")[0]
        xls_file = read_workbook_fn(workbook_path)
        os_mod.unlink(workbook_path)
        workbook_staged_rows = 0
        for ws_name in xls_file.ws_names:
            if not ws_name.startswith("Transparency"):
                continue
            remaining = max(test_row_limit - workbook_staged_rows, 0) if is_test_mode_enabled else None
            workbook_staged_rows += await _stage_transparency_sheet(
                xls_file.ws(ws=ws_name).rows,
                int(catalog_entry["year"]),
                transparency_stage,
                issuer_names_by_id,
                remaining_test_rows=remaining,
            )
            if is_test_mode_enabled and workbook_staged_rows >= test_row_limit:
                break
    return issuer_names_by_id


def _parse_mrf_workbook_urls(raw_url: Any) -> list[str]:
    if not raw_url:
        return []
    cleaned = str(raw_url).strip()
    if cleaned.startswith("["):
        try:
            parsed_urls = json.loads(cleaned)
        except json.JSONDecodeError:
            parsed_urls = [cleaned]
    else:
        parsed_urls = [cleaned]
    return [str(entry).strip() for entry in parsed_urls if str(entry).strip()]


def _merge_workbook_issuer(
    worksheet_row: list[Any],
    transparency_names_by_id: dict[int, str],
    issuers_by_id: dict[int, dict[str, Any]],
    issuer_ids_by_url: dict[str, list[int]],
    url_set: set[str],
) -> None:
    row_urls = _parse_mrf_workbook_urls(worksheet_row[2])
    if not row_urls:
        return
    state_code = worksheet_row[0].upper()
    issuer_id = int(worksheet_row[1])
    issuer_name = transparency_names_by_id.get(issuer_id)
    issuer_row_dict: dict[str, Any] = {
        "state": state_code,
        "issuer_id": issuer_id,
        "issuer_marketing_name": "",
        "data_contact_email": (worksheet_row[3] or "").strip() if worksheet_row[3] else "",
        "issuer_name": issuer_name if issuer_name else "N/A",
    }
    for single_url in row_urls:
        issuer_row_dict["mrf_url"] = single_url
        issuer_ids_by_url.setdefault(single_url, []).append(issuer_id)
        url_set.add(single_url)
        existing_issuer = issuers_by_id.get(issuer_id)
        if existing_issuer:
            if not existing_issuer.get("mrf_url"):
                existing_issuer["mrf_url"] = single_url
            for field_name in ("data_contact_email", "issuer_name", "issuer_marketing_name"):
                if issuer_row_dict[field_name] and not existing_issuer.get(field_name):
                    existing_issuer[field_name] = issuer_row_dict[field_name]
        else:
            issuers_by_id[issuer_id] = issuer_row_dict.copy()


async def _stage_mrf_puf_workbooks(
    tmpdirname: str,
    mrf_urls: list[str],
    transparency_names_by_id: dict[int, str],
    issuers_by_id: dict[int, dict[str, Any]],
) -> tuple[set[str], dict[str, list[int]]]:
    download_fn = initial_override("download_it_and_save", download_it_and_save)
    unzip_fn = initial_override("unzip", unzip)
    read_workbook_fn = initial_override("read_mrf_workbook", read_mrf_workbook)
    glob_mod = initial_override("glob", glob)
    os_mod = initial_override("os", os)
    url_set: set[str] = set()
    issuer_ids_by_url: dict[str, list[int]] = {}
    for url_idx, source_url in enumerate(mrf_urls):
        zip_path = str(PurePath(str(tmpdirname), f"mrf_puf_{url_idx}.zip"))
        await download_fn(source_url, zip_path)
        await unzip_fn(zip_path, tmpdirname)
        extracted_files = glob_mod.glob(f"{tmpdirname}/*.xlsx")
        if not extracted_files:
            continue
        for workbook_path in extracted_files:
            xls_file = read_workbook_fn(workbook_path)
            ws_name = xls_file.ws_names[-1]
            os_mod.unlink(workbook_path)
            for row_idx, worksheet_row in enumerate(xls_file.ws(ws=ws_name).rows):
                if row_idx == 0:
                    continue
                _merge_workbook_issuer(
                    worksheet_row,
                    transparency_names_by_id,
                    issuers_by_id,
                    issuer_ids_by_url,
                    url_set,
                )
        try:
            os_mod.unlink(zip_path)
        except FileNotFoundError:
            initial_logger().debug("Issuer archive was already removed: %s", zip_path)
    return url_set, issuer_ids_by_url


async def _enqueue_mrf_index_jobs(
    ctx: dict[str, Any],
    selected_urls: list[str],
    issuer_ids_by_url: dict[str, list[int]],
    run_id: str | None,
    *,
    is_test_mode_enabled: bool,
) -> None:
    redis = ctx["redis"]
    state_run_id = _mrf_run_state_id(ctx)
    register_work_fn = initial_override("_has_registered_mrf_work", _has_registered_mrf_work)
    live_progress_fn = initial_override("enqueue_live_progress", enqueue_live_progress)
    queue_name = initial_override("MRF_QUEUE_NAME", MRF_QUEUE_NAME)
    finish_queue = initial_override("MRF_FINISH_QUEUE_NAME", MRF_FINISH_QUEUE_NAME)
    for idx, url in enumerate(selected_urls):
        work_id = _mrf_url_job_id("index", _mrf_job_scope(ctx), url)
        index_task_dict = {
            "url": url,
            "issuer_array": issuer_ids_by_url[url],
            "context": ctx["context"],
            "work_id": work_id,
        }
        if not await register_work_fn(
            redis,
            state_run_id,
            work_id,
            function_name="process_json_index",
            task=index_task_dict,
        ):
            continue
        await redis.enqueue_job("process_json_index", index_task_dict, _queue_name=queue_name, _job_id=work_id)
        live_progress_fn(
            run_id=run_id,
            importer="mrf",
            status="running",
            phase="mrf index jobs enqueued",
            unit="index_jobs",
            total=len(selected_urls),
            done=idx + 1,
            message=f"enqueued {idx + 1}/{len(selected_urls)} index job(s)",
        )
    await redis.enqueue_job(
        "shutdown",
        {"context": ctx["context"], "test_mode": is_test_mode_enabled},
        _job_id=f"shutdown_mrf_{state_run_id}",
        _queue_name=finish_queue,
    )


async def _load_catalog_identities(
    *,
    is_test_mode_enabled: bool,
    plan_year: int | None,
) -> tuple[dict[int, dict[str, Any]], dict[str, dict[str, Any]]]:
    issuers_by_id, plans_by_key = await initial_override(
        "import_unknown_state_issuers_data", import_unknown_state_issuers_data
    )(test_mode=is_test_mode_enabled, plan_year=plan_year)
    issuers_by_id.update(
        await initial_override("update_issuer_names_data", update_issuer_names_data)(
            test_mode=is_test_mode_enabled, plan_year=plan_year
        )
    )
    if is_test_mode_enabled:
        row_cap = initial_override("TEST_UNKNOWN_STATE_ROWS", TEST_UNKNOWN_STATE_ROWS)
        issuers_by_id = dict(list(issuers_by_id.items())[:row_cap])
        plans_by_key = dict(list(plans_by_key.items())[:row_cap])
    return issuers_by_id, plans_by_key


async def _dispatch_bootstrap_work(
    ctx: dict[str, Any],
    url_set: set[str],
    issuer_ids_by_url: dict[str, list[int]],
    run_id: str | None,
    plan_year: int | None,
    counts: tuple[int, int],
    *,
    is_test_mode_enabled: bool,
) -> None:
    issuer_count, plan_count = counts
    max_urls = initial_override("TEST_PLAN_URLS", TEST_PLAN_URLS) if is_test_mode_enabled else None
    selected_urls = sorted(url_set)[:max_urls] if max_urls else sorted(url_set)
    state_run_id = _mrf_run_state_id(ctx)
    await initial_override("_purge_other_mrf_runs", _purge_other_mrf_runs)(ctx["redis"], state_run_id)
    await initial_override("_init_mrf_run_state", _init_mrf_run_state)(ctx["redis"], state_run_id)
    await call_mark_control_run(
        run_id,
        status="running",
        phase_detail="mrf index jobs enqueuing",
        progress_message=f"enqueuing {len(selected_urls)} index job(s)",
        metrics={
            "index_url_count": len(selected_urls),
            **({"plan_year": plan_year} if plan_year is not None else {}),
            "issuer_count": issuer_count,
            "plan_count": plan_count,
        },
        progress={
            "unit": "index_jobs",
            "total": len(selected_urls),
            "done": 0,
            "pct": 50,
            "message": f"enqueuing {len(selected_urls)} index job(s)",
        },
    )
    await _enqueue_mrf_index_jobs(
        ctx, selected_urls, issuer_ids_by_url, run_id, is_test_mode_enabled=is_test_mode_enabled
    )


async def run_init_file(ctx: dict[str, Any], task: dict[str, Any] | None = None) -> None:
    """Download CMS PUF workbooks, stage issuers and plans, and enqueue index jobs."""
    _ = ctx["redis"]
    is_test_mode_enabled, run_id, plan_year = _configure_init_context(ctx, task or {})
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)
    mrf_urls = initial_override("cms_puf_mrf_urls", cms_puf_mrf_urls)()
    print("Downloading data from: ", ", ".join(mrf_urls))
    await call_mark_control_run(
        run_id,
        status="running",
        phase_detail="mrf preparing import tables",
        progress_message="preparing import tables",
        progress={"unit": "phase", "total": 4, "done": 0, "pct": 0, "message": "preparing import tables"},
    )
    import_date = ctx["context"]["import_date"]
    await initial_override("_prepare_import_tables", _prepare_import_tables)(import_date, is_test_mode_enabled)
    ctx["context"]["run"] += 1
    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    myissuer = make_class_fn(Issuer, import_date, schema_override=db_schema)
    myplan = make_class_fn(Plan, import_date, schema_override=db_schema)
    myplantransparency = make_class_fn(PlanTransparency, import_date, schema_override=db_schema)

    with tempfile.TemporaryDirectory() as tmpdirname:
        transparency_names = await _stage_transparency_files(
            tmpdirname, myplantransparency, is_test_mode_enabled=is_test_mode_enabled
        )
        issuers_by_id, plans_by_key = await _load_catalog_identities(
            is_test_mode_enabled=is_test_mode_enabled, plan_year=plan_year
        )
        url_set, issuer_ids_by_url = await _stage_mrf_puf_workbooks(
            tmpdirname, mrf_urls, transparency_names, issuers_by_id
        )
        push_fn = initial_override("push_objects", push_objects)
        await asyncio.gather(
            push_fn(list(issuers_by_id.values()), myissuer),
            push_fn(list(plans_by_key.values()), myplan),
        )
        initial_override("enqueue_live_progress", enqueue_live_progress)(
            run_id=run_id,
            importer="mrf",
            status="running",
            phase="mrf issuer data staged",
            unit="phase",
            total=4,
            done=2,
            pct=50,
            message=f"staged {len(issuers_by_id)} issuers and {len(plans_by_key)} plans",
        )
        counts = (len(issuers_by_id), len(plans_by_key))
        await _dispatch_bootstrap_work(
            ctx, url_set, issuer_ids_by_url, run_id, plan_year, counts, is_test_mode_enabled=is_test_mode_enabled
        )
