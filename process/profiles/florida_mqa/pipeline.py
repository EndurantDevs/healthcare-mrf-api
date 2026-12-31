# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end Florida MQA acquisition, normalization, validation, and publication pipeline."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

from sqlalchemy import func, select

from db.models import (
    ProviderProfileArtifact,
    ProviderProfileFact,
    ProviderProfileImportRun,
    ProviderProfileProjection,
    ProviderProfileSourceRecord,
    db,
)
from process.live_progress import enqueue_live_progress
from process.provider_profile_live_progress import normalization_completed, normalization_rows

from .client import FloridaMQAClient
from .compat import florida_override
from .constants import DEFAULT_BASE_URL
from .domain_facts import _facts_for_row
from .guards import (
    _is_source_quarantine_within_threshold,
    _source_validation_guard_reasons,
    _validated_loaded_categories,
)
from .matching import (
    RetainedSourceRecordInput,
    _canonical_match_row,
    _load_florida_license_index,
    _match_master,
    _name_token,
    _profile_supplement_match,
    _projectable_fact_npi,
    _record_key,
    build_retained_source_record,
)
from .parsing import _artifact_header, _first, _header_sha256, _iter_rows, _utcnow
from .pipeline_config import (
    FloridaImportConfig,
    FloridaImportState,
    _build_initial_run_row,
    _parse_import_config,
)
from .projection import _projection_row_batches, _publish_projection_swap
from .retention import _apply_post_success_retention, _apply_retention_maintenance
from .source_catalog import DEFAULT_SOURCE_KEYS, FLORIDA_SOURCES, FloridaSource, _requested_source_keys
from .storage import _claim_import_run, _ensure_tables, _mark_failed_run_status, _retained_import_counts, _upsert_rows


async def _prepare_and_claim_run(config: FloridaImportConfig) -> dict[str, Any]:
    database = florida_override("db", db)
    ensure_tables_fn = florida_override("_ensure_tables", _ensure_tables)
    retention_fn = florida_override("_apply_retention_maintenance", _apply_retention_maintenance)
    claim_fn = florida_override("_claim_import_run", _claim_import_run)
    if config.should_manage_db:
        await database.connect()
    try:
        await ensure_tables_fn()
        startup_retention = await retention_fn(
            run_id=config.run_id,
            artifact_root=config.root,
            failed_retention_days=config.failed_retention_days,
        )
        run_row_by_key = _build_initial_run_row(config, startup_retention)
        await claim_fn(run_row_by_key)
    except BaseException:
        if config.should_manage_db:
            await database.disconnect()
        raise
    return run_row_by_key


async def _download_source_artifacts(config: FloridaImportConfig, state: FloridaImportState) -> None:
    client_cls = florida_override("FloridaMQAClient", FloridaMQAClient)
    async_module = florida_override("asyncio", asyncio)
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    utcnow_fn = florida_override("_utcnow", _utcnow)
    base_url_default = florida_override("DEFAULT_BASE_URL", DEFAULT_BASE_URL)
    sources_by_key = florida_override("FLORIDA_SOURCES", FLORIDA_SOURCES)
    artifact_model = florida_override("ProviderProfileArtifact", ProviderProfileArtifact)

    client = client_cls(os.getenv("HLTHPRT_FL_MQA_BASE_URL", base_url_default), config.email, config.password)
    await async_module.to_thread(client.authenticate)
    progress_reporter(
        phase="downloading",
        pct=5,
        message="Authenticated; downloading Florida MQA source artifacts",
        file_count=len(config.selected_keys),
    )
    downloaded_bytes = 0
    for source_index, source_key in enumerate(config.selected_keys, start=1):
        profile_source = sources_by_key[source_key]
        publication_target = config.run_root / profile_source.filename
        sha256, size = await async_module.to_thread(client.download, profile_source, publication_target)
        downloaded_bytes += size
        state.artifacts_by_key[source_key] = {
            "artifact_id": hashlib.sha256(f"{config.run_id}:{source_key}:{sha256}".encode()).hexdigest(),
            "run_id": config.run_id,
            "source_key": source_key,
            "file_name": profile_source.filename,
            "source_url": urljoin(client.base_url, profile_source.url),
            "category": profile_source.category,
            "content_sha256": sha256,
            "content_bytes": size,
            "header": None,
            "downloaded_at": utcnow_fn(),
            "metadata_json": {"daily_refresh": True},
        }
        progress_reporter(
            phase="downloading",
            pct=5 + int(30 * source_index / len(config.selected_keys)),
            message=f"Downloaded {profile_source.title}",
            file_index=source_index,
            file_count=len(config.selected_keys),
            file_name=profile_source.filename,
            counters={"artifacts": source_index, "artifact_bytes": downloaded_bytes},
        )
    await upsert_rows_fn(artifact_model, list(state.artifacts_by_key.values()), "artifact_id")


async def _initialize_source_metric(
    config: FloridaImportConfig,
    state: FloridaImportState,
    source_key: str,
    profile_source: FloridaSource,
    artifact_path: Path,
) -> tuple[list[str], dict[str, Any]]:
    artifact_header_fn = florida_override("_artifact_header", _artifact_header)
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    header_seen = artifact_header_fn(artifact_path, profile_source)
    missing = sorted(set(profile_source.required_fields) - set(header_seen))
    source_metric_by_key: dict[str, Any] = {
        "counter_semantics": "physical_input",
        "rows": 0,
        "matched": 0,
        "facts": 0,
        "non_projectable_records": 0,
        "trailing_empty_rows": 0,
        "trailing_empty_fields": 0,
        "recovered_rows": 0,
        "quarantined_rows": 0,
        "quarantine_ratio": 0.0,
        "max_quarantined_rows": config.max_quarantined_rows,
        "max_quarantined_ratio": config.max_quarantined_ratio,
        "quarantine_within_threshold": True,
        "header_sha256": florida_override("_header_sha256", _header_sha256)(header_seen),
        "schema_complete": not missing,
        "missing_required_fields": missing,
        "validated": False,
    }
    state.source_metrics_by_key[source_key] = source_metric_by_key
    state.artifacts_by_key[source_key]["header"] = header_seen
    state.artifacts_by_key[source_key]["metadata_json"] = {
        **state.artifacts_by_key[source_key]["metadata_json"],
        "header_sha256": source_metric_by_key["header_sha256"],
    }
    if missing:
        state.run_row_by_key["metrics"] = {
            "artifacts": len(state.artifacts_by_key),
            "source_metrics": state.source_metrics_by_key,
        }
        await upsert_rows_fn(
            florida_override("ProviderProfileArtifact", ProviderProfileArtifact),
            [state.artifacts_by_key[source_key]],
            "artifact_id",
        )
        await upsert_rows_fn(
            florida_override("ProviderProfileImportRun", ProviderProfileImportRun),
            [state.run_row_by_key],
            "run_id",
        )
        raise RuntimeError(f"florida_mqa_schema_changed:{profile_source.key}:{','.join(missing)}")
    return header_seen, source_metric_by_key


async def _record_quarantined_row(
    config: FloridaImportConfig,
    state: FloridaImportState,
    profile_source: FloridaSource,
    row_number: int,
    raw_row: Mapping[str, Any],
    source_row: Mapping[str, str],
) -> None:
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    source_key = profile_source.key
    source_record_key = florida_override("_record_key", _record_key)(profile_source, source_row, row_number)
    record_id = hashlib.sha256(f"{config.run_id}:{source_record_key}".encode()).hexdigest()
    state.source_records.append(
        build_retained_source_record(
            RetainedSourceRecordInput(
                record_id=record_id,
                run_id=config.run_id,
                artifact_id=state.artifacts_by_key[source_key]["artifact_id"],
                source_key=source_key,
                source_record_key=source_record_key,
                profession_code=None,
                license_id=None,
                license_number=None,
                raw_payload=raw_row,
                normalized_payload=source_row,
                matched_npi=None,
                match_status="quarantined_schema_anomaly",
                match_evidence={
                    "method": "source_row_quarantine",
                    "parse_metadata": raw_row.get("_source_parse_metadata", {}),
                },
                row_number=row_number,
            )
        )
    )
    state.source_record_count += 1
    state.non_projectable_record_count += 1
    state.source_metrics_by_key[source_key]["non_projectable_records"] += 1
    if len(state.source_records) >= 1_000:
        await upsert_rows_fn(
            florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord),
            state.source_records,
            "record_id",
        )
        state.source_records.clear()


def _resolve_row_identity(
    config: FloridaImportConfig,
    state: FloridaImportState,
    profile_source: FloridaSource,
    match_row: Mapping[str, str],
    profession: str,
    license_id: str,
) -> tuple[str, int | None, str, dict[str, Any]]:
    match_master_fn = florida_override("_match_master", _match_master)
    source_key = profile_source.key
    join_key = (profession, license_id)
    if source_key == "profile_master":
        npi, match_status, match_evidence_by_key = match_master_fn(match_row, state.license_index)
        if config.only_matched and npi is None:
            return "skip", None, "", {}
        if config.max_providers is not None and state.selected_count >= config.max_providers:
            return "stop", None, "", {}
        state.selected_count += 1
        state.master_identities_by_key[join_key] = (
            npi,
            match_status,
            _first(match_row, "lic_nbr", "license_number"),
        )
        return "ok", npi, match_status, match_evidence_by_key
    if source_key == "counties":
        return "ok", None, "reference", {"method": "reference_dataset_no_npi", "jurisdiction": "FL"}
    if profile_source.path == "/ProfileData":
        identity = state.master_identities_by_key.get(join_key)
        supplement_match = florida_override("_profile_supplement_match", _profile_supplement_match)(
            identity,
            profession_code=profession,
            license_id=license_id,
            only_matched=config.only_matched,
        )
        if supplement_match is None:
            return "skip", None, "", {}
        return "ok", supplement_match[0], supplement_match[1], supplement_match[2]
    npi, match_status, match_evidence_by_key = match_master_fn(match_row, state.license_index)
    return "ok", npi, match_status, match_evidence_by_key


def _record_master_profession(state: FloridaImportState, source_row: Mapping[str, str]) -> None:
    profession_name = _first(source_row, "rank_desc", "profession_name")
    profession_detail = (
        _first(source_row, "pro_cde", "profession_code"),
        _first(source_row, "rank_cde", "rank_code"),
    )
    if profession_name and all(profession_detail):
        state.discovered_profession_details[_name_token(profession_name)].add(profession_detail)


async def _flush_buffered_rows(state: FloridaImportState) -> None:
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    if len(state.source_records) >= 1_000:
        await upsert_rows_fn(
            florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord),
            state.source_records,
            "record_id",
        )
        state.source_records.clear()
    if len(state.facts) >= 5_000:
        await upsert_rows_fn(florida_override("ProviderProfileFact", ProviderProfileFact), state.facts, "fact_id")
        state.facts.clear()


def _emit_row_facts(
    config: FloridaImportConfig,
    state: FloridaImportState,
    profile_source: FloridaSource,
    source_row: Mapping[str, str],
    record_id: str,
    npi: int | None,
    match_status: str,
) -> tuple[list[dict[str, Any]], int | None]:
    projectable_npi = florida_override("_projectable_fact_npi", _projectable_fact_npi)(npi, match_status)
    if projectable_npi is None:
        return [], None
    row_facts = florida_override("_facts_for_row", _facts_for_row)(
        profile_source,
        source_row,
        run_id=config.run_id,
        record_id=record_id,
        npi=projectable_npi,
        artifact=state.artifacts_by_key[profile_source.key],
    )
    return row_facts, projectable_npi


async def _append_matched_source_row(
    config: FloridaImportConfig,
    state: FloridaImportState,
    profile_source: FloridaSource,
    row_number: int,
    raw_row: Mapping[str, Any],
    source_row: Mapping[str, str],
) -> str:
    """Resolve one non-quarantined row, retain its record, emit facts, and flush buffers."""
    source_key = profile_source.key
    if source_key == "profile_master":
        _record_master_profession(state, source_row)
    match_row = florida_override("_canonical_match_row", _canonical_match_row)(
        profile_source, source_row, state.discovered_profession_details
    )
    profession = _first(match_row, "pro_cde", "profession_code")
    license_id = _first(match_row, "lic_id", "license_id")
    action, npi, match_status, match_evidence_by_key = _resolve_row_identity(
        config, state, profile_source, match_row, profession, license_id
    )
    if action != "ok":
        return action
    source_record_key = florida_override("_record_key", _record_key)(profile_source, raw_row, row_number)
    record_id = hashlib.sha256(f"{config.run_id}:{source_record_key}".encode()).hexdigest()
    identity = state.master_identities_by_key.get((profession, license_id))
    state.source_records.append(
        build_retained_source_record(
            RetainedSourceRecordInput(
                record_id=record_id,
                run_id=config.run_id,
                artifact_id=state.artifacts_by_key[source_key]["artifact_id"],
                source_key=source_key,
                source_record_key=source_record_key,
                profession_code=profession or None,
                license_id=license_id or None,
                license_number=_first(match_row, "lic_nbr", "license_number") or (identity[2] if identity else ""),
                raw_payload=raw_row,
                normalized_payload=source_row,
                matched_npi=npi,
                match_status=match_status,
                match_evidence=match_evidence_by_key,
                row_number=row_number,
            )
        )
    )
    row_facts, projectable_npi = _emit_row_facts(
        config, state, profile_source, source_row, record_id, npi, match_status
    )
    state.facts.extend(row_facts)
    state.record_ingested_row(source_key, len(row_facts), match_status == "deterministic", projectable_npi is None)
    await _flush_buffered_rows(state)
    return "ok"


async def _fail_on_inconsistent_header(
    state: FloridaImportState,
    source_key: str,
    profile_source: FloridaSource,
    source_metric_by_key: dict[str, Any],
) -> None:
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    source_metric_by_key["schema_complete"] = False
    source_metric_by_key["missing_required_fields"] = ["inconsistent_header"]
    state.run_row_by_key["metrics"] = state.physical_metrics_snapshot()
    await upsert_rows_fn(
        florida_override("ProviderProfileArtifact", ProviderProfileArtifact),
        [state.artifacts_by_key[source_key]],
        "artifact_id",
    )
    await upsert_rows_fn(
        florida_override("ProviderProfileImportRun", ProviderProfileImportRun),
        [state.run_row_by_key],
        "run_id",
    )
    raise RuntimeError(f"florida_mqa_schema_changed:{profile_source.key}:inconsistent_header")


async def _ingest_single_source(
    config: FloridaImportConfig,
    state: FloridaImportState,
    source_index: int,
    source_key: str,
) -> None:
    """Parse, validate, match, and persist all rows for one Florida MQA source."""
    iter_rows_fn = florida_override("_iter_rows", _iter_rows)
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)
    profile_source = florida_override("FLORIDA_SOURCES", FLORIDA_SOURCES)[source_key]
    artifact_path = config.run_root / profile_source.filename
    header_seen, source_metric_by_key = await _initialize_source_metric(
        config, state, source_key, profile_source, artifact_path
    )
    async for row_number, raw_row, source_row, header in florida_override("normalization_rows", normalization_rows)(
        iter_rows_fn(artifact_path, profile_source, parser_metrics=source_metric_by_key),
        title=profile_source.title,
        file_name=profile_source.filename,
        file_index=source_index,
        file_count=len(config.selected_keys),
        report=progress_reporter,
    ):
        source_metric_by_key["rows"] += 1
        if header != header_seen:
            await _fail_on_inconsistent_header(state, source_key, profile_source, source_metric_by_key)
        if source_row.get("_source_parse_quarantine"):
            await _record_quarantined_row(config, state, profile_source, row_number, raw_row, source_row)
            continue
        action = await _append_matched_source_row(config, state, profile_source, row_number, raw_row, source_row)
        if action == "stop":
            break

    source_metric_by_key["quarantine_ratio"] = (
        source_metric_by_key["quarantined_rows"] / source_metric_by_key["rows"] if source_metric_by_key["rows"] else 0.0
    )
    source_metric_by_key["quarantine_within_threshold"] = florida_override(
        "_is_source_quarantine_within_threshold", _is_source_quarantine_within_threshold
    )(source_metric_by_key)
    source_metric_by_key["validated"] = bool(
        source_metric_by_key["schema_complete"]
        and source_metric_by_key["rows"] > 0
        and source_metric_by_key["quarantine_within_threshold"]
    )
    state.run_row_by_key["metrics"] = state.physical_metrics_snapshot()
    await upsert_rows_fn(
        florida_override("ProviderProfileImportRun", ProviderProfileImportRun),
        [state.run_row_by_key],
        "run_id",
    )
    florida_override("normalization_completed", normalization_completed)(
        profile_source,
        source_index,
        len(config.selected_keys),
        state.run_row_by_key["metrics"],
        progress_reporter,
    )


def _build_completion_metrics(
    config: FloridaImportConfig,
    state: FloridaImportState,
    retained_counts_by_key: Mapping[str, int],
    projected_provider_count: int,
) -> dict[str, Any]:
    return {
        "artifacts": len(state.artifacts_by_key),
        "counter_semantics": {
            "source_records": "physical_input",
            "facts": "physical_input",
            "matched_records": "physical_input",
            "non_projectable_records": "physical_input",
            "physical_prefix": "physical_input_alias",
            "retained_prefix": "retained_unique",
            "source_metrics": "physical_input",
        },
        **retained_counts_by_key,
        "source_records": state.source_record_count,
        "facts": state.fact_count,
        "matched_records": state.matched_record_count,
        "non_projectable_records": state.non_projectable_record_count,
        "physical_source_records": state.source_record_count,
        "physical_facts": state.fact_count,
        "physical_matched_records": state.matched_record_count,
        "physical_non_projectable_records": state.non_projectable_record_count,
        "projected_providers": projected_provider_count,
        "selected_sources": list(config.selected_keys),
        "source_metrics": state.source_metrics_by_key,
    }


def _report_validation_progress(
    state: FloridaImportState,
    retained_counts_by_key: Mapping[str, int],
    projected_provider_count: int,
) -> None:
    florida_override("enqueue_live_progress", enqueue_live_progress)(
        phase="validating",
        pct=88,
        message="Validating complete provider profile generation",
        counters={
            **retained_counts_by_key,
            "source_records": state.source_record_count,
            "facts": state.fact_count,
            "matched_records": state.matched_record_count,
            "non_projectable_records": state.non_projectable_record_count,
            "physical_source_records": state.source_record_count,
            "physical_facts": state.fact_count,
            "physical_matched_records": state.matched_record_count,
            "physical_non_projectable_records": state.non_projectable_record_count,
            "projected_providers": projected_provider_count,
        },
    )


async def _finalize_ingestion_metrics(
    config: FloridaImportConfig,
    state: FloridaImportState,
) -> tuple[set[str], dict[str, int], int, dict[str, Any]]:
    """Flush ingestion buffers, compute retained counts, and transition run to validating."""
    database = florida_override("db", db)
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    fact_model = florida_override("ProviderProfileFact", ProviderProfileFact)
    await upsert_rows_fn(
        florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord), state.source_records, "record_id"
    )
    await upsert_rows_fn(fact_model, state.facts, "fact_id")
    state.source_records.clear()
    state.facts.clear()
    await upsert_rows_fn(
        florida_override("ProviderProfileArtifact", ProviderProfileArtifact),
        list(state.artifacts_by_key.values()),
        "artifact_id",
    )
    loaded_categories = florida_override("_validated_loaded_categories", _validated_loaded_categories)(
        state.source_metrics_by_key
    )
    retained_counts_by_key = await florida_override("_retained_import_counts", _retained_import_counts)(config.run_id)
    projected_provider_count = int(
        await database.scalar(
            select(func.count(func.distinct(fact_model.npi))).where(
                fact_model.run_id == config.run_id,
                fact_model.npi.is_not(None),
            )
        )
        or 0
    )
    completion_metrics_by_key = _build_completion_metrics(
        config, state, retained_counts_by_key, projected_provider_count
    )
    state.run_row_by_key.update(status="validating", metrics=completion_metrics_by_key)
    await upsert_rows_fn(
        florida_override("ProviderProfileImportRun", ProviderProfileImportRun), [state.run_row_by_key], "run_id"
    )
    _report_validation_progress(state, retained_counts_by_key, projected_provider_count)
    return loaded_categories, retained_counts_by_key, projected_provider_count, completion_metrics_by_key


async def _publish_or_complete_partial(
    config: FloridaImportConfig,
    state: FloridaImportState,
    loaded_categories: set[str],
    completion_metrics_by_key: dict[str, Any],
) -> tuple[bool, dict[str, Any]]:
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)
    publish_swap_fn = florida_override("_publish_projection_swap", _publish_projection_swap)
    row_batches_fn = florida_override("_projection_row_batches", _projection_row_batches)
    upsert_rows_fn = florida_override("_upsert_rows", _upsert_rows)
    utcnow_fn = florida_override("_utcnow", _utcnow)

    if config.is_publish_enabled:
        source_validation_reasons = florida_override(
            "_source_validation_guard_reasons", _source_validation_guard_reasons
        )(
            state.source_metrics_by_key,
            expected_source_keys=config.selected_keys,
        )
        if source_validation_reasons:
            raise RuntimeError("provider_profile_source_validation_guard:" + ",".join(source_validation_reasons))
        progress_reporter(
            phase="publishing",
            pct=94,
            message="Building and atomically publishing provider profile generation",
        )
        _publication_by_key, metrics_by_key = await publish_swap_fn(
            config.run_id,
            row_batches_fn(config.run_id, loaded_categories, utcnow_fn()),
            started_at=config.started_at,
            completion_metrics=completion_metrics_by_key,
            allow_volume_drop=config.allow_volume_drop,
            min_first_publish_providers=config.min_first_publish_providers,
            min_publish_ratio=config.min_publish_ratio,
            control_context=config.control_context,
        )
        is_handoff_committed = (config.control_context or {}).get("context", {}).get(
            "control_run_handoff_committed"
        ) is True
        return is_handoff_committed, metrics_by_key

    publication_by_key = {
        "publication": "skipped_partial",
        "reasons": config.partial_publish_reasons,
        "published_rows": 0,
    }
    metrics_by_key = {
        **completion_metrics_by_key,
        "published_providers": 0,
        "publication": publication_by_key,
    }
    state.run_row_by_key.update(status="completed", metrics=metrics_by_key, finished_at=utcnow_fn())
    await upsert_rows_fn(
        florida_override("ProviderProfileImportRun", ProviderProfileImportRun),
        [state.run_row_by_key],
        "run_id",
    )
    return False, metrics_by_key


async def _handle_import_failure(
    config: FloridaImportConfig,
    run_row_by_key: dict[str, Any],
    exc: BaseException,
) -> None:
    database = florida_override("db", db)
    mark_failed_fn = florida_override("_mark_failed_run_status", _mark_failed_run_status)
    retention_fn = florida_override("_apply_retention_maintenance", _apply_retention_maintenance)
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)

    publication_context = (config.control_context or {}).get("context") or {}
    if publication_context.get("control_run_handoff_committed") or publication_context.get(
        "source_profile_commit_unknown"
    ):
        return
    cleanup_error: str | None = None
    projection_model = florida_override("ProviderProfileProjection", ProviderProfileProjection)
    projection_schema = projection_model.__table__.schema or "mrf"
    projection_table_name = getattr(projection_model, "__tablename__", projection_model.__table__.name)
    projection_stage = f"{projection_table_name}_{config.run_id[:16]}"
    if re.fullmatch(r"[a-z0-9_]+", projection_stage):
        try:
            await database.status(f"DROP TABLE IF EXISTS {projection_schema}.{projection_stage};")
        except Exception as cleanup_exc:
            cleanup_error = f"{type(cleanup_exc).__name__}: {cleanup_exc}"
    failure_status_error = await mark_failed_fn(
        run_id=config.run_id,
        run_row=run_row_by_key,
        original_error=exc,
        cleanup_error=cleanup_error,
    )
    failure_retention = await retention_fn(
        run_id=config.run_id,
        artifact_root=config.root,
        failed_retention_days=config.failed_retention_days,
    )
    if failure_status_error:
        progress_reporter(
            phase="failed",
            message="Provider profile import failed; status persistence also failed",
            error={
                "type": type(exc).__name__,
                "message": str(exc),
                "status_persistence_error": failure_status_error,
                "retention_status": failure_retention.get("status"),
            },
        )


def _report_completion_progress(
    config: FloridaImportConfig,
    state: FloridaImportState,
    retained_counts_by_key: Mapping[str, int],
    projected_provider_count: int,
    published_providers: int,
) -> None:
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)
    progress_reporter(
        phase="completed",
        pct=100,
        message=(
            "Provider profile generation published"
            if config.is_publish_enabled
            else "Partial provider profile run completed without publication"
        ),
        counters={
            **retained_counts_by_key,
            "source_records": state.source_record_count,
            "facts": state.fact_count,
            "matched_records": state.matched_record_count,
            "non_projectable_records": state.non_projectable_record_count,
            "physical_source_records": state.source_record_count,
            "physical_facts": state.fact_count,
            "physical_matched_records": state.matched_record_count,
            "physical_non_projectable_records": state.non_projectable_record_count,
            "projected_providers": projected_provider_count,
            "published_providers": published_providers,
        },
    )


async def _execute_import_run(config: FloridaImportConfig, run_row_by_key: dict[str, Any]) -> dict[str, Any]:
    load_index_fn = florida_override("_load_florida_license_index", _load_florida_license_index)
    post_retention_fn = florida_override("_apply_post_success_retention", _apply_post_success_retention)
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)

    state = FloridaImportState(run_row_by_key=run_row_by_key)
    await _download_source_artifacts(config, state)
    progress_reporter(phase="matching", pct=36, message="Loading Florida NPI license identity index")
    state.license_index = await load_index_fn()
    for source_index, source_key in enumerate(config.selected_keys, start=1):
        await _ingest_single_source(config, state, source_index, source_key)
    (
        loaded_categories,
        retained_counts_by_key,
        projected_provider_count,
        completion_metrics_by_key,
    ) = await _finalize_ingestion_metrics(config, state)
    is_handoff_committed, metrics_by_key = await _publish_or_complete_partial(
        config, state, loaded_categories, completion_metrics_by_key
    )
    if is_handoff_committed:
        return {"run_id": config.run_id, "control_run_id": config.control_run_id, **metrics_by_key}
    metrics_by_key = await post_retention_fn(
        run_id=config.run_id,
        metrics=metrics_by_key,
        artifact_root=config.root,
        failed_retention_days=config.failed_retention_days,
    )
    _report_completion_progress(
        config, state, retained_counts_by_key, projected_provider_count, int(metrics_by_key["published_providers"])
    )
    return {"run_id": config.run_id, "control_run_id": config.control_run_id, **metrics_by_key}


async def import_florida_mqa_profile(
    *,
    source_keys: Iterable[str] = DEFAULT_SOURCE_KEYS,
    max_providers: int | None = None,
    only_matched: bool = False,
    publish_partial: bool = False,
    allow_volume_drop: bool = False,
    artifact_root: Path | None = None,
    control_run_id: str | None = None,
    **execution_options: Any,
) -> dict[str, Any]:
    """Import, validate, and atomically publish one Florida provider-profile generation."""
    config = _parse_import_config(
        source_keys=source_keys,
        max_providers=max_providers,
        only_matched=only_matched,
        publish_partial=publish_partial,
        allow_volume_drop=allow_volume_drop,
        artifact_root=artifact_root,
        control_run_id=control_run_id,
        execution_options=execution_options,
    )
    run_row_by_key = await _prepare_and_claim_run(config)
    database = florida_override("db", db)
    try:
        return await _execute_import_run(config, run_row_by_key)
    except BaseException as exc:
        await _handle_import_failure(config, run_row_by_key, exc)
        raise
    finally:
        if config.should_manage_db:
            await database.disconnect()


async def process_data(
    *,
    sources: str | Iterable[str] | None = None,
    max_providers: int | None = None,
    only_matched: bool = False,
    publish_partial: bool = False,
    allow_volume_drop: bool = False,
    run_id: str | None = None,
    _control_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Worker entry point using the shared database connection."""
    import_fn = florida_override("import_florida_mqa_profile", import_florida_mqa_profile)
    execution_options: dict[str, Any] = {"manage_db": False}
    if _control_context is not None:
        execution_options["control_context"] = _control_context
    return await import_fn(
        source_keys=florida_override("_requested_source_keys", _requested_source_keys)(sources),
        max_providers=max_providers,
        only_matched=only_matched,
        publish_partial=publish_partial,
        allow_volume_drop=allow_volume_drop,
        control_run_id=run_id,
        **execution_options,
    )
