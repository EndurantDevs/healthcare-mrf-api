# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Table-of-contents parsing, job filtering, and in-network provenance persistence."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from db.models import PTG2SourceCatalog, PTG2SourceTrace, PTG2SourceTraceSet
from process.ext.utils import flush_error_log, push_objects
from process.ptg_parts.artifact_streams import load_json_artifact, open_json_artifact_stream
from process.ptg_parts.canonical import _canonicalize_for_json, normalize_tic_source_url
from process.ptg_parts.config import TEST_TOC_JOBS
from process.ptg_parts.domain import (
    PTG2_DOMAIN_ALLOWED_AMOUNT,
    PTG2_DOMAIN_IN_NETWORK,
    PTG2LogicalArtifact,
    PTG2RawArtifact,
)
from process.ptg_parts.import_rows import _ptg2_source_trace_rows
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.row_helpers import _as_list
from process.ptg_parts.source_download import PTG2ArtifactStageObserver
from process.ptg_parts.source_files import _build_file_row, _extract_metadata_fields
from process.ptg_parts.source_jobs import (
    _filter_reporting_plans,
    _is_toc_body_file_location,
    _normalize_plan_payload,
    _ptg_job_identity,
)
from process.ptg_parts.source_versions import _record_source_version
from process.ptg_parts.toc_materialization import load_toc_input
from process.ptg_parts.values import _catalog_entry_id
from process.ptg_pipeline.compat import ptg_attr, ptg_override


@dataclass(frozen=True)
class TocProcessRequest:
    """Typed parameters for downloading and filtering one table of contents."""

    toc_url: str
    classes: dict[str, type]
    test_mode: bool
    plan_ids: list[str] | None = None
    plan_name_contains: list[str] | None = None
    plan_market_types: list[str] | None = None
    file_url_contains: list[str] | None = None
    max_files: int | None = None
    import_run_id: str | None = None
    reuse_raw_artifacts: bool = True
    max_bytes: int | None = None
    keep_partial_artifacts: bool | None = None
    raise_on_error: bool = False
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None
    cigna_toc_collection_proof: dict[str, Any] | None = None


@dataclass
class _TocCollectionState:
    """Mutable job and file-row accumulation across one TOC document."""

    body_file_limit: int | None
    file_url_match_tokens: list[str]
    jobs: list[dict[str, Any]] = field(default_factory=list)
    selected_job_identities: set[tuple[str, str]] = field(default_factory=set)
    file_rows: list[dict[str, Any]] = field(default_factory=list)
    allowed_job_candidates: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    seen_files: set[int] = field(default_factory=set)


def _toc_file_url_match_tokens(file_url_contains: list[str] | None) -> list[str]:
    """Normalize targeted source-file URL filters for early TOC entry checks."""
    return [str(value or "").strip().lower() for value in (file_url_contains or []) if str(value or "").strip()]


def _is_requested_toc_body_file_url(location: str, file_url_match_tokens: list[str]) -> bool:
    """Return whether a TOC body-file URL satisfies the requested file filters."""
    if not file_url_match_tokens:
        return True
    normalized_location = str(location or "").lower()
    return any(token in normalized_location for token in file_url_match_tokens)


def _include_toc_job_with_limit(
    jobs: list[dict[str, Any]],
    selected_job_identities: set[tuple[str, str]],
    job: dict[str, Any],
    max_files: int | None,
) -> bool:
    """Select one physical file while retaining every matching plan scope."""
    identity = ptg_override("_ptg_job_identity", _ptg_job_identity)(job)
    if identity not in selected_job_identities and max_files is not None and len(selected_job_identities) >= max_files:
        return False
    selected_job_identities.add(identity)
    jobs.append(job)
    return True


def _record_selected_toc_job(
    state: _TocCollectionState,
    job_by_field: dict[str, Any],
    file_row: dict[str, Any],
) -> None:
    include_job = ptg_override("_include_toc_job_with_limit", _include_toc_job_with_limit)
    if not include_job(state.jobs, state.selected_job_identities, job_by_field, state.body_file_limit):
        return
    if file_row["file_id"] not in state.seen_files:
        state.file_rows.append(file_row)
        state.seen_files.add(file_row["file_id"])


async def _persist_toc_catalog_rows(
    parsed_catalog_entries: list[Any],
    import_run_id: str,
) -> None:
    catalog_entry_id = ptg_override("_catalog_entry_id", _catalog_entry_id)
    canonicalize = ptg_override("_canonicalize_for_json", _canonicalize_for_json)
    utcnow = ptg_override("_utcnow", _utcnow)
    catalog_rows: list[dict[str, Any]] = []
    for entry in parsed_catalog_entries:
        if entry.domain not in {PTG2_DOMAIN_IN_NETWORK, PTG2_DOMAIN_ALLOWED_AMOUNT}:
            continue
        first_plan = entry.plan_info[0] if len(entry.plan_info) == 1 else {}
        catalog_rows.append(
            {
                "source_catalog_id": catalog_entry_id(entry),
                "import_run_id": import_run_id,
                "source_type": entry.source_type,
                "domain": entry.domain,
                "original_url": entry.original_url,
                "canonical_url": entry.canonical_url,
                "from_index_url": entry.from_index_url,
                "description": entry.description,
                "reporting_entity_name": entry.reporting_entity_name,
                "reporting_entity_type": entry.reporting_entity_type,
                "plan_name": first_plan.get("plan_name"),
                "plan_id_type": first_plan.get("plan_id_type"),
                "plan_id": first_plan.get("plan_id"),
                "plan_market_type": first_plan.get("plan_market_type"),
                "issuer_name": first_plan.get("issuer_name"),
                "plan_sponsor_name": first_plan.get("plan_sponsor_name") or first_plan.get("plan_sponser_name"),
                "payload": canonicalize(entry),
                "created_at": utcnow(),
            }
        )
    if catalog_rows:
        await ptg_attr("_push_ptg2_objects")(
            catalog_rows, ptg_override("PTG2SourceCatalog", PTG2SourceCatalog), rewrite=True
        )


def _collect_flat_catalog_jobs(
    request: TocProcessRequest,
    parsed_catalog_entries: list[Any],
    state: _TocCollectionState,
) -> None:
    normalize_url = ptg_override("normalize_tic_source_url", normalize_tic_source_url)
    build_file_row = ptg_override("_build_file_row", _build_file_row)
    is_requested_url = ptg_override("_is_requested_toc_body_file_url", _is_requested_toc_body_file_url)
    domain_map = {
        PTG2_DOMAIN_IN_NETWORK: ("in_network", "in-network"),
        PTG2_DOMAIN_ALLOWED_AMOUNT: ("allowed_amounts", "allowed-amounts"),
    }
    for catalog_entry in parsed_catalog_entries:
        mapped = domain_map.get(catalog_entry.domain)
        if mapped is None:
            continue
        job_type, file_type = mapped
        location = normalize_url(
            catalog_entry.original_url, source_index_url=catalog_entry.from_index_url or request.toc_url
        )
        if not is_requested_url(location, state.file_url_match_tokens):
            continue
        file_metadata_by_field = {
            "reporting_entity_name": catalog_entry.reporting_entity_name,
            "reporting_entity_type": catalog_entry.reporting_entity_type,
        }
        plans: list[dict[str, Any]] = list(catalog_entry.plan_info or ())
        file_row = build_file_row(
            location,
            file_type,
            file_metadata_by_field,
            plans,
            catalog_entry.description,
            catalog_entry.from_index_url or request.toc_url,
        )
        job_by_field = {
            "type": job_type,
            "url": location,
            "description": catalog_entry.description,
            "plan_info": plans,
            "from_index_url": catalog_entry.from_index_url or request.toc_url,
            "meta": file_metadata_by_field,
        }
        if job_type == "allowed_amounts":
            state.allowed_job_candidates.append((job_by_field, file_row))
            continue
        _record_selected_toc_job(state, job_by_field, file_row)


def _collect_structure_allowed_entries(
    request: TocProcessRequest,
    structure: Mapping[str, Any],
    plans: list[dict[str, Any]],
    toc_metadata_by_field: dict[str, Any],
    state: _TocCollectionState,
) -> None:
    """Append matching allowed-amount entries from one reporting structure."""
    as_list = ptg_override("_as_list", _as_list)
    is_body_location = ptg_override("_is_toc_body_file_location", _is_toc_body_file_location)
    is_requested_url = ptg_override("_is_requested_toc_body_file_url", _is_requested_toc_body_file_url)
    normalize_url = ptg_override("normalize_tic_source_url", normalize_tic_source_url)
    build_file_row = ptg_override("_build_file_row", _build_file_row)
    allowed_entries = as_list(structure.get("allowed_amount_file")) + as_list(structure.get("allowed_amount_files"))
    for entry in allowed_entries:
        if not isinstance(entry, dict) or not is_body_location(entry.get("location")):
            continue
        location = normalize_url(entry.get("location"), source_index_url=request.toc_url)
        if not is_requested_url(location, state.file_url_match_tokens):
            continue
        file_meta = dict(toc_metadata_by_field)
        file_row = build_file_row(
            location, "allowed-amounts", file_meta, plans, entry.get("description"), request.toc_url
        )
        job_by_field = {
            "type": "allowed_amounts",
            "url": location,
            "description": entry.get("description"),
            "plan_info": plans,
            "from_index_url": request.toc_url,
            "meta": file_meta,
        }
        state.allowed_job_candidates.append((job_by_field, file_row))


def _collect_structure_entries(
    request: TocProcessRequest,
    structure: Mapping[str, Any],
    toc_metadata_by_field: dict[str, Any],
    state: _TocCollectionState,
) -> None:
    """Extract matching in-network and allowed-amount jobs from one reporting structure."""
    normalize_plan = ptg_override("_normalize_plan_payload", _normalize_plan_payload)
    filter_plans = ptg_override("_filter_reporting_plans", _filter_reporting_plans)
    as_list = ptg_override("_as_list", _as_list)
    is_body_location = ptg_override("_is_toc_body_file_location", _is_toc_body_file_location)
    is_requested_url = ptg_override("_is_requested_toc_body_file_url", _is_requested_toc_body_file_url)
    normalize_url = ptg_override("normalize_tic_source_url", normalize_tic_source_url)
    build_file_row = ptg_override("_build_file_row", _build_file_row)
    plans = filter_plans(
        [normalize_plan(plan) for plan in (structure.get("reporting_plans") or [])],
        plan_ids=request.plan_ids,
        plan_name_contains=request.plan_name_contains,
        plan_market_types=request.plan_market_types,
    )
    if not plans:
        return
    in_network_entries = [entry for entry in as_list(structure.get("in_network_files")) if isinstance(entry, dict)]
    for entry in in_network_entries:
        location = entry.get("location")
        if not is_body_location(location):
            continue
        location = normalize_url(location, source_index_url=request.toc_url)
        if not is_requested_url(location, state.file_url_match_tokens):
            continue
        file_meta = dict(toc_metadata_by_field)
        file_row = build_file_row(location, "in-network", file_meta, plans, entry.get("description"), request.toc_url)
        job_by_field = {
            "type": "in_network",
            "url": location,
            "description": entry.get("description"),
            "plan_info": plans,
            "from_index_url": request.toc_url,
            "meta": file_meta,
        }
        _record_selected_toc_job(state, job_by_field, file_row)
    _collect_structure_allowed_entries(request, structure, plans, toc_metadata_by_field, state)


def _toc_download_options(request: TocProcessRequest) -> dict[str, Any]:
    """Build download options passed into ``load_toc_input``."""
    download_options: dict[str, Any] = {
        "reuse_raw_artifacts": request.reuse_raw_artifacts,
        "max_bytes": request.max_bytes,
        "keep_partial_artifacts": request.keep_partial_artifacts,
    }
    if request.artifact_stage_observer is not None:
        download_options["artifact_stage_observer"] = request.artifact_stage_observer
    return download_options


async def process_table_of_contents(request: TocProcessRequest) -> list[dict[str, Any]]:
    """Download and filter one table of contents, persist files, and return jobs."""
    file_cls = request.classes["PTGFile"]
    import_log_cls = request.classes["ImportLog"]
    body_file_limit = request.max_files
    if request.test_mode:
        test_limit = ptg_override("TEST_TOC_JOBS", TEST_TOC_JOBS)
        body_file_limit = min(test_limit, body_file_limit if body_file_limit is not None else test_limit)
    file_url_match_tokens = ptg_override("_toc_file_url_match_tokens", _toc_file_url_match_tokens)(
        request.file_url_contains
    )
    targeted_file_import = bool(file_url_match_tokens) and request.max_files is not None
    loaded_toc = await ptg_override("load_toc_input", load_toc_input)(
        request.toc_url,
        filters={
            "plan_ids": request.plan_ids,
            "plan_name_contains": request.plan_name_contains,
            "plan_market_types": request.plan_market_types,
        },
        download_options=_toc_download_options(request),
        import_run_id=request.import_run_id,
        raise_on_error=request.raise_on_error,
        targeted_file_import=targeted_file_import,
        collection_proof=request.cigna_toc_collection_proof,
        file_url_contains=request.file_url_contains,
    )
    if loaded_toc is None:
        return []
    toc_content, parsed_catalog_entries = loaded_toc
    if request.import_run_id and not targeted_file_import:
        await _persist_toc_catalog_rows(parsed_catalog_entries, request.import_run_id)
    toc_metadata_by_field = {
        "reporting_entity_name": toc_content.get("reporting_entity_name"),
        "reporting_entity_type": toc_content.get("reporting_entity_type"),
        "last_updated_on": toc_content.get("last_updated_on"),
        "version": toc_content.get("version"),
    }
    state = _TocCollectionState(body_file_limit=body_file_limit, file_url_match_tokens=file_url_match_tokens)
    build_file_row = ptg_override("_build_file_row", _build_file_row)
    state.file_rows.append(
        build_file_row(
            request.toc_url, "table-of-contents", toc_metadata_by_field, None, toc_content.get("description"), None
        )
    )
    if not toc_content.get("reporting_structure"):
        _collect_flat_catalog_jobs(request, parsed_catalog_entries, state)
    for structure in toc_content.get("reporting_structure", []):
        _collect_structure_entries(request, structure, toc_metadata_by_field, state)
    for allowed_job, file_row in state.allowed_job_candidates:
        _record_selected_toc_job(state, allowed_job, file_row)
    if state.file_rows:
        await ptg_override("push_objects", push_objects)(state.file_rows, file_cls, rewrite=True)
    await ptg_override("flush_error_log", flush_error_log)(import_log_cls)
    return state.jobs


def _is_tic_toc_json_text(text: str) -> bool:
    normalized = str(text or "").lower()
    return (
        '"reporting_structure"' in normalized
        and '"reporting_plans"' in normalized
        and (
            '"in_network_files"' in normalized
            or '"allowed_amount_file"' in normalized
            or '"allowed_amount_files"' in normalized
        )
    )


def _json_string_scan_state(
    char: str,
    *,
    is_in_string: bool,
    is_escaped: bool,
) -> tuple[bool, bool, bool]:
    if not is_in_string:
        return char == '"', False, char == '"'
    if is_escaped:
        return True, False, True
    if char == "\\":
        return True, True, True
    if char == '"':
        return False, False, True
    return True, False, True


def _repair_missing_array_object_commas(text: str) -> str:
    repaired_chars: list[str] = []
    is_in_string = False
    is_escaped = False
    length = len(text)
    scan_state = ptg_override("_json_string_scan_state", _json_string_scan_state)
    for idx, char in enumerate(text):
        repaired_chars.append(char)
        is_in_string, is_escaped, should_continue = scan_state(
            char,
            is_in_string=is_in_string,
            is_escaped=is_escaped,
        )
        if should_continue:
            continue
        if char != "}":
            continue
        lookahead = idx + 1
        while lookahead < length and text[lookahead].isspace():
            lookahead += 1
        if lookahead < length and text[lookahead] == "{":
            repaired_chars.append(",")
    return "".join(repaired_chars)


def _load_table_of_contents_artifact(path: str | Path) -> dict[str, Any]:
    load_artifact = ptg_override("load_json_artifact", load_json_artifact)
    open_stream = ptg_override("open_json_artifact_stream", open_json_artifact_stream)
    try:
        toc = load_artifact(path)
    except json.JSONDecodeError:
        with open_stream(path) as fp:
            raw = fp.read()
        text = raw.decode("utf-8", errors="replace")
        if not ptg_override("_is_tic_toc_json_text", _is_tic_toc_json_text)(text):
            raise
        toc = json.loads(ptg_override("_repair_missing_array_object_commas", _repair_missing_array_object_commas)(text))
    if not isinstance(toc, dict):
        raise ValueError("expected table-of-contents JSON object")
    return toc


async def _record_in_network_file_provenance(
    job: dict[str, Any],
    classes: Mapping[str, type],
    *,
    raw_artifact: PTG2RawArtifact,
    logical_artifact: PTG2LogicalArtifact,
    import_run_id: str | None,
) -> dict[str, Any]:
    """Persist logical file/source metadata independently from scanner dedupe."""
    raw_meta = job.get("meta")
    provided_meta = raw_meta if isinstance(raw_meta, dict) else {}
    meta = provided_meta or await ptg_override("_extract_metadata_fields", _extract_metadata_fields)(
        logical_artifact.logical_path
    )
    raw_plan_info = job.get("plan_info")
    plan_info = raw_plan_info if isinstance(raw_plan_info, list) else None
    file_row = ptg_override("_build_file_row", _build_file_row)(
        str(job.get("url") or raw_artifact.original_url),
        "in-network",
        meta,
        plan_info,
        job.get("description"),
        job.get("from_index_url"),
    )
    push_ptg2 = ptg_attr("_push_ptg2_objects")
    await push_ptg2([file_row], classes["PTGFile"], rewrite=True)
    source_version = await ptg_override("_record_source_version", _record_source_version)(
        source_type="in-network",
        domain=PTG2_DOMAIN_IN_NETWORK,
        raw_artifact=raw_artifact,
        logical_artifact=logical_artifact,
        import_run_id=import_run_id,
    )
    source_trace_row, source_trace_set_row = ptg_override("_ptg2_source_trace_rows", _ptg2_source_trace_rows)(
        source_version,
        str(job.get("url") or raw_artifact.original_url),
    )
    await push_ptg2([source_trace_row], ptg_override("PTG2SourceTrace", PTG2SourceTrace), rewrite=True)
    await push_ptg2([source_trace_set_row], ptg_override("PTG2SourceTraceSet", PTG2SourceTraceSet), rewrite=True)
    return {
        "file_row": file_row,
        "meta": meta,
        "source_version": source_version,
        "source_trace_hash": source_trace_row["source_trace_hash"],
        "source_trace_set_hash": source_trace_set_row["source_trace_set_hash"],
        "network_names": ptg_attr("_normalize_source_network_names")(job.get("source_network_names") or []),
    }
