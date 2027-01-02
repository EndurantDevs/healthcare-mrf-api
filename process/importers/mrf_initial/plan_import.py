# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Streaming plan, marketplace benefit, and plan formulary ingestion for MRF files."""

from __future__ import annotations

import asyncio
import json
import tempfile
from dataclasses import dataclass, field
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import urlparse

import ijson
from aiofile import async_open

from db.models import ImportLog, Plan, PlanBenefitsMarketplace, PlanFormulary
from process.ext.utils import (
    download_it_and_save,
    ensure_database,
    flush_error_log,
    get_import_schema,
    log_error,
    make_class,
    return_checksum,
)
from process.importers.mrf_initial.addresses_and_benefits import _normalize_marketplace_benefits
from process.importers.mrf_initial.chunking import (
    _cleanup_mrf_chunk_file,
    _has_enqueued_mrf_file_chunks,
    _mark_mrf_task_terminal,
)
from process.importers.mrf_initial.compat import initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    PLAN_ID_MAX_LENGTH,
    TEST_PLAN_RECORDS,
    _extract_plan_years,
    _has_valid_mrf_label,
    _mrf_plan_flush_rows,
    _parse_timestamp,
    is_test_mode,
)
from process.importers.mrf_initial.run_state import _mark_mrf_work_done, _mrf_task_work_id
from process.importers.mrf_initial.staging_tables import _push_mrf_duplicate_tolerant_rows

_PLAN_MANDATORY_FIELDS = (
    "plan_id",
    "plan_id_type",
    "marketing_name",
    "summary_url",
    "plan_contact",
    "network",
    "formulary",
    "last_updated_on",
)
_COST_SHARING_MANDATORY_FIELDS = (
    "copay_amount",
    "copay_opt",
    "coinsurance_rate",
    "coinsurance_opt",
)


@dataclass
class _PlanImportState:
    ctx: dict[str, Any]
    task: dict[str, Any]
    import_log: Any
    plan_stage: Any
    formulary_stage: Any
    benefit_stage: Any
    plan_limit: int | None
    plan_flush_rows: int
    plan_year: int | None
    plan_rows: list[dict[str, Any]] = field(default_factory=list)
    formulary_rows: list[dict[str, Any]] = field(default_factory=list)
    benefit_rows: list[dict[str, Any]] = field(default_factory=list)
    processed_plans: int = 0
    should_stop: bool = False


async def _log_plan_message(state: _PlanImportState, level: str, message: str) -> None:
    log_error_fn = initial_override("log_error", log_error)
    await log_error_fn(
        level,
        message,
        state.task.get("issuer_array"),
        state.task.get("url"),
        "plans",
        "json",
        state.import_log,
    )


def _coerce_plan_list_field(raw_entries: Any, *, wrap_dict: bool) -> list[Any]:
    if wrap_dict and isinstance(raw_entries, dict):
        return [raw_entries]
    if isinstance(raw_entries, list):
        return raw_entries
    return [raw_entries] if not wrap_dict else []


async def _resolve_plan_years(
    plan_entry: Any,
    state: _PlanImportState,
) -> tuple[str, list[int]] | None:
    if not isinstance(plan_entry, dict):
        await _log_plan_message(
            state,
            "err",
            f"Malformed plan entry type: {type(plan_entry).__name__}. Expected object.",
        )
        return None
    plan_id_raw = plan_entry.get("plan_id")
    plan_id_value = str(plan_id_raw).strip() if plan_id_raw is not None else ""
    years = _extract_plan_years(plan_entry)
    if not years:
        await _log_plan_message(
            state,
            "err",
            f"Mandatory field `years` is not present or incorrect. Plan ID: {plan_id_value or 'UNKNOWN'}",
        )
        return None
    if state.plan_year is not None:
        if state.plan_year not in years:
            return None
        years = [state.plan_year]
    max_len = initial_override("PLAN_ID_MAX_LENGTH", PLAN_ID_MAX_LENGTH)
    if max_len and len(plan_id_value) > max_len:
        for year in years:
            await _log_plan_message(
                state,
                "err",
                f"Plan ID length exceeds {max_len} characters. Plan ID: {plan_id_value}, year: {year}",
            )
        return None
    return plan_id_value, years


async def _validate_plan_fields(
    plan_entry: dict[str, Any],
    plan_id_value: str,
    year: int,
    state: _PlanImportState,
) -> None:
    for field_name in _PLAN_MANDATORY_FIELDS:
        if field_name not in plan_entry or plan_entry[field_name] is None:
            await _log_plan_message(
                state,
                "err",
                f"Mandatory field `{field_name}` is not present or incorrect. "
                f"Plan ID: {plan_id_value or 'UNKNOWN'}, year: {year}",
            )
    allowed_issuers = state.task.get("issuer_array") or []
    issuer_prefix = int(plan_id_value[:5])
    if issuer_prefix not in allowed_issuers:
        allowed_csv = ", ".join(str(issuer) for issuer in allowed_issuers)
        await _log_plan_message(
            state,
            "err",
            f"File describes the issuer that is not defined/allowed by the index CMS PUF."
            f"Issuer of Plan: {issuer_prefix}. Allowed issuer list: {allowed_csv}"
            f"Plan ID: {plan_id_value}, year: {year}",
        )


async def _ingest_plan_year(
    plan_entry: dict[str, Any],
    plan_id_value: str,
    year: int,
    state: _PlanImportState,
) -> None:
    await _validate_plan_fields(plan_entry, plan_id_value, year, state)
    network_entries = _coerce_plan_list_field(plan_entry.get("network", []), wrap_dict=False)
    benefits_entries = _coerce_plan_list_field(plan_entry.get("benefits", []), wrap_dict=True)
    last_updated_on = _parse_timestamp(plan_entry["last_updated_on"])
    checksum_fn = initial_override("return_checksum", return_checksum)
    issuer_id = int(plan_id_value[:5])
    state.plan_rows.append(
        {
            "plan_id": plan_id_value,
            "plan_id_type": plan_entry["plan_id_type"],
            "year": int(year),
            "issuer_id": issuer_id,
            "state": str(plan_id_value[5:7]).upper(),
            "marketing_name": plan_entry["marketing_name"],
            "summary_url": plan_entry["summary_url"],
            "marketing_url": plan_entry.get("marketing_url", ""),
            "formulary_url": plan_entry.get("formulary_url", ""),
            "plan_contact": plan_entry["plan_contact"],
            "network": [
                entry["network_tier"]
                for entry in network_entries
                if await _has_valid_mrf_label(entry, "network_tier", state.task, "plans", state.import_log)
            ],
            "benefits": [json.dumps(entry) for entry in benefits_entries],
            "last_updated_on": last_updated_on,
            "checksum": checksum_fn([plan_id_value.lower(), year], crc=32),
        }
    )
    normalize_benefits_fn = initial_override("_normalize_marketplace_benefits", _normalize_marketplace_benefits)
    state.benefit_rows.extend(normalize_benefits_fn(plan_id_value, year, issuer_id, benefits_entries, last_updated_on))
    state.processed_plans += 1
    if state.plan_limit and state.processed_plans >= state.plan_limit:
        state.should_stop = True
        return
    if len(state.plan_rows) >= state.plan_flush_rows or len(state.benefit_rows) >= state.plan_flush_rows:
        push_fn = initial_override("_push_mrf_duplicate_tolerant_rows", _push_mrf_duplicate_tolerant_rows)
        await asyncio.gather(
            push_fn(state.plan_rows, state.plan_stage),
            push_fn(state.benefit_rows, state.benefit_stage),
        )
        state.plan_rows.clear()
        state.benefit_rows.clear()


async def _append_cost_sharing_rows(
    formulary: dict[str, Any],
    plan_id_value: str,
    year: int,
    state: _PlanImportState,
) -> None:
    if formulary.get("mail_order") is None:
        await _log_plan_message(
            state,
            "err",
            f"Mandatory field `mail_order` in Formulary (`formulary`) sub-type is not present or incorrect. "
            f"Plan ID: {plan_id_value}, year: {year}",
        )
    push_fn = initial_override("_push_mrf_duplicate_tolerant_rows", _push_mrf_duplicate_tolerant_rows)
    for cost_sharing in formulary["cost_sharing"]:
        if not await _has_valid_mrf_label(cost_sharing, "pharmacy_type", state.task, "plans", state.import_log):
            continue
        for field_name in _COST_SHARING_MANDATORY_FIELDS:
            if field_name not in cost_sharing:
                await _log_plan_message(
                    state,
                    "err",
                    f"Mandatory field `{field_name}` in Cost Sharing (`cost_sharing`) sub-type is not present "
                    f"or incorrect. Plan ID: {plan_id_value}, year: {year}",
                )
        copay = cost_sharing.get("copay_amount")
        coinsurance = cost_sharing.get("coinsurance_rate")
        state.formulary_rows.append(
            {
                "plan_id": plan_id_value,
                "year": int(year),
                "drug_tier": formulary["drug_tier"],
                "mail_order": bool(formulary.get("mail_order")),
                "pharmacy_type": cost_sharing["pharmacy_type"],
                "copay_amount": float(copay) if copay is not None else None,
                "copay_opt": cost_sharing.get("copay_opt", ""),
                "coinsurance_rate": float(coinsurance) if coinsurance is not None else None,
                "coinsurance_opt": cost_sharing.get("coinsurance_opt", ""),
            }
        )
        if len(state.formulary_rows) >= state.plan_flush_rows:
            await push_fn(state.formulary_rows, state.formulary_stage)
            state.formulary_rows.clear()


async def _ingest_formulary_year(
    formulary_entries: list[Any],
    plan_id_value: str,
    year: int,
    state: _PlanImportState,
) -> None:
    if not formulary_entries:
        await _log_plan_message(
            state,
            "err",
            f"Mandatory field 'formulary' is not present or incorrect. Plan ID: {plan_id_value}, year: {year}",
        )
        return
    for formulary in formulary_entries:
        if not await _has_valid_mrf_label(formulary, "drug_tier", state.task, "plans", state.import_log):
            continue
        if not formulary.get("cost_sharing"):
            await _log_plan_message(
                state,
                "warn",
                f"Recommended field 'cost_sharing' is not present or incorrect. Plan ID: {plan_id_value}, year: {year}",
            )
            continue
        try:
            await _append_cost_sharing_rows(formulary, plan_id_value, year, state)
        except Exception as exc:
            initial_logger().debug(
                "Skipping cost sharing entry for plan %s year=%s: %s",
                plan_id_value,
                year,
                exc,
            )


async def _ingest_plan_entry(plan_entry: Any, state: _PlanImportState) -> None:
    resolved = await _resolve_plan_years(plan_entry, state)
    if resolved is None:
        return
    plan_id_value, years = resolved
    formulary_entries = _coerce_plan_list_field(plan_entry.get("formulary", []), wrap_dict=True)
    accepted_years: list[int] = []
    for year in years:
        if state.should_stop:
            break
        try:
            await _ingest_plan_year(plan_entry, plan_id_value, year, state)
        except Exception as exc:
            initial_logger().debug(
                "Skipping malformed plan entry plan_id=%s year=%s: %s",
                plan_entry.get("plan_id"),
                year,
                exc,
            )
            continue
        accepted_years.append(year)
    for year in accepted_years:
        if state.should_stop:
            break
        await _ingest_formulary_year(formulary_entries, plan_id_value, year, state)


async def _is_plan_file_imported(tmp_filename: str, state: _PlanImportState) -> bool:
    ijson_mod = initial_override("ijson", ijson)
    push_fn = initial_override("_push_mrf_duplicate_tolerant_rows", _push_mrf_duplicate_tolerant_rows)
    mark_terminal_fn = initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)
    async with async_open(tmp_filename, "rb") as afp:
        try:
            async for plan_entry in ijson_mod.items(afp, "item", use_float=True):
                if state.should_stop:
                    break
                await _ingest_plan_entry(plan_entry, state)
                if state.should_stop:
                    break
            await asyncio.gather(
                push_fn(state.plan_rows, state.plan_stage),
                push_fn(state.formulary_rows, state.formulary_stage),
                push_fn(state.benefit_rows, state.benefit_stage),
            )
            return True
        except ijson_mod.IncompleteJSONError as exc:
            await _log_plan_message(state, "err", f"Incomplete JSON: can't read expected data. {exc}")
            await mark_terminal_fn(state.ctx, state.task, "plan", cleanup_chunk=True)
            return False
        except ijson_mod.JSONError as exc:
            await _log_plan_message(state, "err", f"JSON Parsing Error: {exc}")
            await mark_terminal_fn(state.ctx, state.task, "plan", cleanup_chunk=True)
            return False


async def run_process_plan(ctx: dict[str, Any], task: dict[str, Any]) -> int | None:
    """Download, parse, and stage plan, benefit, and plan-formulary rows from one CMS file."""
    if "context" in task:
        ctx["context"] = task["context"]
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = initial_override("is_test_mode", is_test_mode)(ctx)
    plan_limit = initial_override("TEST_PLAN_RECORDS", TEST_PLAN_RECORDS) if is_test_mode_enabled else None
    plan_flush_rows = initial_override("_mrf_plan_flush_rows", _mrf_plan_flush_rows)(is_test_mode_enabled)
    source_url = str(task.get("source_url") or task.get("url") or "")
    download_url = str(task.get("input_url") or source_url)
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)

    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    state = _PlanImportState(
        ctx=ctx,
        task=task,
        import_log=make_class_fn(ImportLog, import_date, schema_override=db_schema),
        plan_stage=make_class_fn(Plan, import_date, schema_override=db_schema),
        formulary_stage=make_class_fn(PlanFormulary, import_date, schema_override=db_schema),
        benefit_stage=make_class_fn(PlanBenefitsMarketplace, import_date, schema_override=db_schema),
        plan_limit=plan_limit,
        plan_flush_rows=plan_flush_rows,
        plan_year=ctx["context"].get("mrf_plan_year"),
    )

    print("Starting Plan data download: ", source_url)
    with tempfile.TemporaryDirectory() as tmpdirname:
        source_path = Path(urlparse(download_url).path if download_url.startswith("file://") else source_url)
        tmp_filename = str(PurePath(str(tmpdirname), source_path.name))
        try:
            await initial_override("download_it_and_save", download_it_and_save)(
                download_url,
                tmp_filename,
                context={"issuer_array": task["issuer_array"], "source": "plans"},
                logger=state.import_log,
            )
        except Exception as exc:
            initial_logger().warning("Failed to download plan data from %s: %s", source_url, exc)
            await initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)(
                ctx, task, "plan", cleanup_chunk=True
            )
            return None

        enqueue_chunks_fn = initial_override("_has_enqueued_mrf_file_chunks", _has_enqueued_mrf_file_chunks)
        if await enqueue_chunks_fn(ctx, task, tmp_filename, "plan", "process_plan"):
            await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(
                ctx, _mrf_task_work_id(ctx, task, "plan")
            )
            return 1
        if not await _is_plan_file_imported(tmp_filename, state):
            return None

    await initial_override("flush_error_log", flush_error_log)(state.import_log)
    await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(ctx, _mrf_task_work_id(ctx, task, "plan"))
    initial_override("_cleanup_mrf_chunk_file", _cleanup_mrf_chunk_file)(task)
    return 1
