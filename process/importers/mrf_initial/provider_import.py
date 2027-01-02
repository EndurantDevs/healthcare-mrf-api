# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Streaming provider, network fragment, and address evidence ingestion for MRF files."""

from __future__ import annotations

import asyncio
import datetime
import json
import os
import tempfile
from dataclasses import dataclass, field
from itertools import chain
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import urlparse

import ijson
from aiofile import async_open

from db.models import (
    ImportLog,
    Issuer,
    MRFAddress,
    MRFAddressEvidence,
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
)
from process.importers.mrf_initial.addresses_and_benefits import (
    _build_mrf_address_rows,
    _fill_mrf_address_keys,
)
from process.importers.mrf_initial.chunking import (
    _cleanup_mrf_chunk_file,
    _has_enqueued_mrf_file_chunks,
    _mark_mrf_task_terminal,
)
from process.importers.mrf_initial.compat import initial_logger, initial_override
from process.importers.mrf_initial.constants import (
    TEST_PROVIDER_RECORDS,
    _clean_name_part,
    _coerce_plan_year,
    _has_valid_mrf_label,
    _is_truthy,
    _issuer_display_name,
    _mrf_provider_flush_rows,
    _parse_timestamp,
    is_test_mode,
)
from process.importers.mrf_initial.run_state import (
    _mark_mrf_provider_file_progress,
    _mark_mrf_work_done,
    _mrf_task_work_id,
)
from process.importers.mrf_initial.staging_tables import (
    _push_mrf_address_rows,
    _push_mrf_duplicate_tolerant_rows,
)
from process.mrf_network_identity import record_fragments

_NAME_PART_FIELDS = ("prefix", "first", "middle", "last", "suffix")


@dataclass(frozen=True)
class _ProviderStages:
    import_log: Any
    issuer: Any
    plan_npi: Any
    plan_networktier: Any
    mrf_address: Any
    mrf_address_evidence: Any


@dataclass
class _ProviderBuffers:
    plan_npis: dict[str, dict[str, Any]] = field(default_factory=dict)
    plan_networks: dict[tuple[str, Any], dict[str, Any]] = field(default_factory=dict)
    addresses: dict[str, dict[str, Any]] = field(default_factory=dict)
    address_evidence: dict[str, dict[str, Any]] = field(default_factory=dict)

    def staged_count(self) -> int:
        return len(self.plan_npis) + len(self.plan_networks) + len(self.addresses) + len(self.address_evidence)

    def clear(self) -> None:
        self.plan_npis.clear()
        self.plan_networks.clear()
        self.addresses.clear()
        self.address_evidence.clear()


@dataclass
class _ProviderImportState:
    ctx: dict[str, Any]
    task: dict[str, Any]
    stages: _ProviderStages
    import_date: str
    source_url: str
    supported_years: tuple[int, ...]
    issuer_lookup: dict[int, str]
    provider_limit: int | None
    provider_flush_rows: int
    should_aggregate_addresses: bool
    processed_providers: int = 0


async def _mrf_provider_plan_scope(
    plan: Any,
    task: dict[str, Any],
    import_log: Any,
    supported_years: tuple[int, ...],
) -> tuple[str, int, set[int]] | None:
    """Reject one malformed link while preserving valid sibling memberships."""
    if not await _has_valid_mrf_label(plan, "network_tier", task, "providers", import_log):
        return None
    log_error_fn = initial_override("log_error", log_error)
    plan_id = plan.get("plan_id")
    if (
        not isinstance(plan_id, str)
        or not 12 < len(plan_id) <= 14
        or not plan_id[:5].isascii()
        or not plan_id[:5].isdigit()
    ):
        await log_error_fn(
            "err",
            f"Mandatory field `plan_id` is not present or incorrect: {repr(plan_id)[:32]}.",
            task.get("issuer_array"),
            task.get("url"),
            "providers",
            "json",
            import_log,
        )
        return None
    raw_years = plan.get("years")
    if not isinstance(raw_years, list) or not raw_years:
        await log_error_fn(
            "err",
            f"Mandatory field `years` is not present or incorrect for plan ID {plan_id}: {repr(raw_years)[:160]}.",
            task.get("issuer_array"),
            task.get("url"),
            "providers",
            "json",
            import_log,
        )
        return None
    years: set[int] = set()
    invalid_year_labels: list[str] = []
    for raw_year in raw_years:
        parsed_year = _coerce_plan_year(raw_year)
        if parsed_year is None:
            if len(invalid_year_labels) < 5:
                invalid_year_labels.append(repr(raw_year)[:32])
        elif parsed_year in supported_years:
            years.add(parsed_year)
    if invalid_year_labels:
        await log_error_fn(
            "err",
            f"Mandatory field `years` contains incorrect values for plan ID {plan_id}: "
            f"{', '.join(invalid_year_labels)}.",
            task.get("issuer_array"),
            task.get("url"),
            "providers",
            "json",
            import_log,
        )
    return plan_id, int(plan_id[:5]), years


async def _load_issuer_lookup(
    ctx: dict[str, Any],
    issuer_stage: Any,
    db_schema: str,
    import_date: str,
) -> dict[int, str]:
    db_handle = initial_override("db", db)
    issuer_cache_key = (getattr(db_handle, "_database_name", None), db_schema, str(import_date))
    issuer_lookup_cache = ctx.setdefault("mrf_issuer_lookup", {})
    issuer_lookup = issuer_lookup_cache.get(issuer_cache_key)
    if issuer_lookup is not None:
        return issuer_lookup
    issuer_rows = await db_handle.select(
        issuer_stage.issuer_id,
        issuer_stage.issuer_name,
        issuer_stage.issuer_marketing_name,
        issuer_stage.mrf_url,
    ).all()
    issuer_lookup = {
        int(issuer_row.issuer_id): _issuer_display_name(
            issuer_row.issuer_id,
            issuer_name=issuer_row.issuer_name,
            issuer_marketing_name=issuer_row.issuer_marketing_name,
            issuer_url=issuer_row.mrf_url,
        )
        for issuer_row in issuer_rows
        if issuer_row.issuer_id is not None
    }
    issuer_lookup_cache[issuer_cache_key] = issuer_lookup
    return issuer_lookup


def _is_valid_provider_npi(npi_raw: Any) -> bool:
    return isinstance(npi_raw, str) and npi_raw.isascii() and npi_raw.isdigit() and 0 < int(npi_raw) < 4294967295


async def _collect_provider_networks(
    provider_record: dict[str, Any],
    state: _ProviderImportState,
    buffers: _ProviderBuffers,
) -> dict[Any, dict[str, Any]]:
    plan_scope_fn = initial_override("_mrf_provider_plan_scope", _mrf_provider_plan_scope)
    provider_plan_links: list[tuple[str, str, int, int]] = []
    for plan in provider_record["plans"]:
        scope = await plan_scope_fn(plan, state.task, state.stages.import_log, state.supported_years)
        if scope is None:
            continue
        plan_id, issuer_id, matched_years = scope
        provider_plan_links.extend((plan_id, plan["network_tier"], issuer_id, year) for year in matched_years)
    network_tiers_by_checksum: dict[Any, dict[str, Any]] = {}
    fragments_fn = initial_override("record_fragments", record_fragments)
    # Fragment keys are rewritten to final network keys during finalization.
    for fragment, fragment_scope in fragments_fn(provider_plan_links).items():
        network_scope_by_field = {
            "network_tier": fragment_scope["network_tier"],
            "issuer_id": fragment_scope["issuer_id"],
            "year": fragment_scope["year"],
            "checksum_network": fragment,
        }
        network_tiers_by_checksum[fragment] = network_scope_by_field
        for plan_id in fragment_scope["plan_ids"]:
            buffers.plan_networks[(plan_id, fragment)] = {
                "plan_id": plan_id,
                **network_scope_by_field,
            }
    return network_tiers_by_checksum


def _build_provider_base_row(
    provider_record: dict[str, Any],
    last_updated_on: datetime.datetime | None,
) -> dict[str, Any]:
    provider_name_dict = provider_record.get("name") or {}
    languages = provider_record.get("languages") or []
    addresses = provider_record.get("addresses") or []
    facility_name = provider_record.get("facility_name")
    if "facility_name" in provider_record and facility_name and str(facility_name).strip():
        display_name = str(facility_name.strip())
        specialties = [str(entry) for entry in provider_record.get("facility_type", [])]
    else:
        name_parts = [
            cleaned
            for part_key in _NAME_PART_FIELDS
            if part_key in provider_name_dict
            and provider_name_dict.get(part_key)
            and (cleaned := _clean_name_part(provider_name_dict.get(part_key)))
        ]
        display_name = " ".join(name_parts).strip()
        specialties = [str(entry) for entry in provider_record.get("specialty", [])]
    return {
        "npi": int(provider_record["npi"]),
        "network_tier": "",
        "checksum_network": "",
        "year": 0,
        "issuer_id": 0,
        "name_or_facility_name": display_name,
        "specialty_or_facility_type": specialties,
        "type": str(provider_record.get("type", "")),
        "prefix": provider_name_dict.get("prefix"),
        "first_name": provider_name_dict.get("first"),
        "middle_name": provider_name_dict.get("middle"),
        "last_name": provider_name_dict.get("last"),
        "suffix": provider_name_dict.get("suffix"),
        "addresses": [json.dumps(entry) for entry in addresses],
        "accepting": provider_record.get("accepting"),
        "gender": provider_record.get("gender"),
        "languages": [str(entry) for entry in languages],
        "last_updated_on": last_updated_on,
    }


async def _flush_provider_buffers(buffers: _ProviderBuffers, stages: _ProviderStages) -> None:
    """Resolve both address projections before starting any write for this batch."""
    fill_keys_fn = initial_override("_fill_mrf_address_keys", _fill_mrf_address_keys)
    push_duplicate_tolerant = initial_override("_push_mrf_duplicate_tolerant_rows", _push_mrf_duplicate_tolerant_rows)
    push_addresses_fn = initial_override("_push_mrf_address_rows", _push_mrf_address_rows)
    fill_keys_fn(chain(buffers.address_evidence.values(), buffers.addresses.values()))
    await asyncio.gather(
        push_duplicate_tolerant(list(buffers.plan_npis.values()), stages.plan_npi),
        push_duplicate_tolerant(list(buffers.plan_networks.values()), stages.plan_networktier),
        push_addresses_fn(list(buffers.addresses.values()), stages.mrf_address),
        push_duplicate_tolerant(list(buffers.address_evidence.values()), stages.mrf_address_evidence),
    )
    buffers.clear()


async def _stage_provider_record(
    provider_record: Any,
    state: _ProviderImportState,
    buffers: _ProviderBuffers,
) -> None:
    if not isinstance(provider_record, dict) or not isinstance(provider_record.get("plans"), list):
        return
    if not _is_valid_provider_npi(provider_record.get("npi", "")):
        return
    network_tiers_by_checksum = await _collect_provider_networks(provider_record, state, buffers)
    if not network_tiers_by_checksum:
        return
    last_updated_on = _parse_timestamp(provider_record["last_updated_on"])
    provider_row_dict = _build_provider_base_row(provider_record, last_updated_on)
    for tier_scope in network_tiers_by_checksum.values():
        provider_row_dict["network_tier"] = tier_scope["network_tier"]
        provider_row_dict["checksum_network"] = tier_scope["checksum_network"]
        provider_row_dict["issuer_id"] = tier_scope["issuer_id"]
        provider_row_dict["year"] = tier_scope["year"]
        buffers.plan_npis[f"{provider_row_dict['npi']}_{tier_scope['checksum_network']}"] = provider_row_dict.copy()

    build_addresses_fn = initial_override("_build_mrf_address_rows", _build_mrf_address_rows)
    address_rows, evidence_rows = build_addresses_fn(
        provider_record,
        network_tiers_by_checksum,
        state.import_date,
        state.source_url,
        last_updated_on,
        issuer_lookup=state.issuer_lookup,
        include_address_rows=state.should_aggregate_addresses,
        defer_address_keys=True,
    )
    for address_row in address_rows:
        buffers.addresses[f"{address_row['npi']}_{address_row['checksum']}_{address_row['type']}"] = address_row
    for evidence_row in evidence_rows:
        buffers.address_evidence[str(evidence_row["evidence_checksum"])] = evidence_row

    state.processed_providers += 1
    if buffers.staged_count() >= state.provider_flush_rows:
        await _flush_provider_buffers(buffers, state.stages)


async def _is_provider_file_imported(tmp_filename: str, state: _ProviderImportState) -> bool:
    ijson_mod = initial_override("ijson", ijson)
    log_error_fn = initial_override("log_error", log_error)
    mark_terminal_fn = initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)
    buffers = _ProviderBuffers()
    async with async_open(tmp_filename, "rb") as afp:
        try:
            async for provider_record in ijson_mod.items(afp, "item", use_float=True):
                if state.provider_limit and state.processed_providers >= state.provider_limit:
                    break
                await _stage_provider_record(provider_record, state, buffers)
            await _flush_provider_buffers(buffers, state.stages)
            return True
        except ijson_mod.IncompleteJSONError as exc:
            await log_error_fn(
                "err",
                f"Incomplete JSON: can't read expected data. {exc}",
                state.task.get("issuer_array"),
                state.task.get("url"),
                "providers",
                "json",
                state.stages.import_log,
            )
            await mark_terminal_fn(state.ctx, state.task, "provider", cleanup_chunk=True)
            return False
        except ijson_mod.JSONError as exc:
            await log_error_fn(
                "err",
                f"JSON Parsing Error: {exc}",
                state.task.get("issuer_array"),
                state.task.get("url"),
                "providers",
                "json",
                state.stages.import_log,
            )
            await mark_terminal_fn(state.ctx, state.task, "provider", cleanup_chunk=True)
            return False


async def _build_provider_state(ctx: dict[str, Any], task: dict[str, Any]) -> _ProviderImportState:
    import_date = ctx["context"]["import_date"]
    is_test_mode_enabled = initial_override("is_test_mode", is_test_mode)(ctx)
    await initial_override("ensure_database", ensure_database)(is_test_mode_enabled)
    current_year = datetime.datetime.now().year
    plan_year = ctx["context"].get("mrf_plan_year")
    supported_years = (plan_year,) if plan_year is not None else (current_year, current_year + 1)
    db_schema = initial_override("get_import_schema", get_import_schema)(
        "HLTHPRT_DB_SCHEMA", "mrf", is_test_mode_enabled
    )
    make_class_fn = initial_override("make_class", make_class)
    stages = _ProviderStages(
        import_log=make_class_fn(ImportLog, import_date, schema_override=db_schema),
        issuer=make_class_fn(Issuer, import_date, schema_override=db_schema),
        plan_npi=make_class_fn(PlanNPIRaw, import_date, schema_override=db_schema),
        plan_networktier=make_class_fn(PlanNetworkTierRaw, import_date, schema_override=db_schema),
        mrf_address=make_class_fn(MRFAddress, import_date, schema_override=db_schema),
        mrf_address_evidence=make_class_fn(MRFAddressEvidence, import_date, schema_override=db_schema),
    )
    os_mod = initial_override("os", os)
    should_aggregate = _is_truthy(
        os_mod.getenv("HLTHPRT_MRF_ADDRESS_AGGREGATE_DURING_INGEST"), ("yes", "y", "true", "1")
    )
    issuer_lookup = await _load_issuer_lookup(ctx, stages.issuer, db_schema, import_date)
    return _ProviderImportState(
        ctx=ctx,
        task=task,
        stages=stages,
        import_date=import_date,
        source_url=str(task.get("source_url") or task.get("url") or ""),
        supported_years=supported_years,
        issuer_lookup=issuer_lookup,
        provider_limit=initial_override("TEST_PROVIDER_RECORDS", TEST_PROVIDER_RECORDS)
        if is_test_mode_enabled
        else None,
        provider_flush_rows=initial_override("_mrf_provider_flush_rows", _mrf_provider_flush_rows)(
            is_test_mode_enabled
        ),
        should_aggregate_addresses=should_aggregate,
    )


async def run_process_provider(ctx: dict[str, Any], task: dict[str, Any]) -> int | None:
    """Download, parse, and stage provider, network, and address evidence rows."""
    if "context" in task:
        ctx["context"] = task["context"]
    state = await _build_provider_state(ctx, task)
    download_url = str(task.get("input_url") or state.source_url)
    print("Starting Provider file data download: ", state.source_url)
    with tempfile.TemporaryDirectory() as tmpdirname:
        source_path = Path(urlparse(download_url).path if download_url.startswith("file://") else state.source_url)
        tmp_filename = str(PurePath(str(tmpdirname), source_path.name))
        try:
            await initial_override("download_it_and_save", download_it_and_save)(
                download_url,
                tmp_filename,
                context={"issuer_array": task["issuer_array"], "source": "providers"},
                logger=state.stages.import_log,
            )
        except Exception as exc:
            initial_logger().warning("Failed to download provider data from %s: %s", state.source_url, exc)
            await initial_override("_mark_mrf_task_terminal", _mark_mrf_task_terminal)(
                ctx, task, "provider", cleanup_chunk=True
            )
            return None
        enqueue_chunks_fn = initial_override("_has_enqueued_mrf_file_chunks", _has_enqueued_mrf_file_chunks)
        if await enqueue_chunks_fn(ctx, task, tmp_filename, "provider", "process_provider"):
            await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(
                ctx, _mrf_task_work_id(ctx, task, "provider")
            )
            return 1
        if not await _is_provider_file_imported(tmp_filename, state):
            return None

    await initial_override("flush_error_log", flush_error_log)(state.stages.import_log)
    await initial_override("_mark_mrf_provider_file_progress", _mark_mrf_provider_file_progress)(
        ctx,
        url=state.source_url,
        processed_providers=state.processed_providers,
    )
    await initial_override("_mark_mrf_work_done", _mark_mrf_work_done)(ctx, _mrf_task_work_id(ctx, task, "provider"))
    initial_override("_cleanup_mrf_chunk_file", _cleanup_mrf_chunk_file)(task)
    return 1
