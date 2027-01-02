# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Job normalization, allowed-amount evidence, deterministic identity, and full-rebuild proof metrics."""

from __future__ import annotations

import datetime
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from db.connection import db
from process.ptg_parts.allowed_amounts import PTG2_ALLOWED_AMOUNT_CONTRACT, PTG2_ALLOWED_AMOUNT_TABLE_NAMES
from process.ptg_parts.canonical import (
    canonical_json_dumps,
    default_ptg2_import_id,
    hash_prefix,
    semantic_hash,
    sha256_bytes,
)
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.domain import PTG2_DOMAIN_ALLOWED_AMOUNT, PTG2DownloadedJob, PTG2SourceVersion
from process.ptg_parts.frozen_rate_binding import FROZEN_RATE_FILE_BINDING_OPTION, INVALID_PRICE_EXCLUSION_POLICY_FIELD
from process.ptg_parts.frozen_rate_files import (
    FROZEN_RATE_FILE_SET_CONTRACT,
    frozen_rate_file_proof_sha256,
    validate_frozen_processed_results,
)
from process.ptg_parts.ptg2_invalid_price_exclusion import validate_invalid_price_exclusion_policy
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_reuse import normalized_full_rebuild_scope_digest
from process.ptg_parts.ptg2_v4_stale_metadata_fence import lock_writable_snapshot
from process.ptg_parts.row_helpers import _as_list
from process.ptg_parts.source_download import PTG2ArtifactStageCounts
from process.ptg_parts.source_jobs import _dedupe_preserve, _normalize_filter_values
from process.ptg_parts.source_pointers import _allowed_source_pointer_key, _current_source_snapshot_id
from process.ptg_pipeline.compat import ptg_override
from process.ptg_pipeline.fenced_persistence import PTG2FullRebuildFreshnessError

_ALLOWED_AMOUNT_METRIC_KEYS = (
    "allowed_amount_plans",
    "allowed_amount_items",
    "allowed_amount_blocks",
    "allowed_amount_payments",
    "allowed_amount_provider_payments",
    "allowed_amount_npi_references",
    "allowed_amount_unique_tins",
)
_PTG2_SNAPSHOT_SET_OPTION_KEYS = (
    "plan_ids",
    "plan_name_contains",
    "plan_market_types",
    "file_url_contains",
)
_PTG2_SNAPSHOT_CONTENT_OPTION_KEYS = (
    "toc_urls",
    "toc_list",
    "in_network_url",
    "allowed_url",
    "source_key",
    *_PTG2_SNAPSHOT_SET_OPTION_KEYS,
    "source_network_names",
    "max_files",
    "snapshot_arch",
    "storage_generation",
    "test_mode",
)
_PTG2_FROZEN_SNAPSHOT_CONTENT_OPTION_KEYS = (
    "source_file_import_id",
    "frozen_rate_file_set_contract",
    "frozen_rate_file_set_sha256",
    "frozen_rate_file_count",
    FROZEN_RATE_FILE_BINDING_OPTION,
)


def _source_version_summary(source_version: PTG2SourceVersion | None) -> dict[str, Any]:
    if source_version is None:
        return {}
    return {
        "engine_source_identity_hash": source_version.source_identity_hash,
        "engine_source_file_version_id": source_version.source_file_version_id,
        "canonical_url": source_version.canonical_url,
        "raw_sha256": source_version.raw_sha256,
        "logical_sha256": source_version.logical_sha256,
        "logical_hash_deferred": source_version.logical_hash_deferred,
        "content_length": source_version.content_length,
        "raw_byte_count": source_version.raw_byte_count,
        "etag": source_version.etag,
        "last_modified": source_version.last_modified,
        "verification_mode": getattr(
            source_version,
            "verification_mode",
            None,
        ),
    }


def _ptg_job_display_label(job: Mapping[str, Any]) -> str:
    return str(job.get("_ptg_progress_label") or job.get("url") or "PTG file")


def _raw_job_dedupe_screen_line(
    job: Mapping[str, Any],
    downloaded: PTG2DownloadedJob,
) -> str:
    """Render duplicate evidence without exposing protected source identities."""

    display_label = _ptg_job_display_label(job)
    line = f"PTG2_RAW_JOB_DEDUPE\ttype={job.get('type')}\ttarget={display_label}"
    if not job.get("_ptg_progress_private"):
        raw_sha256 = downloaded.raw_artifact.raw_sha256 if downloaded.raw_artifact is not None else None
        logical_sha256 = downloaded.logical_artifact.logical_sha256 if downloaded.logical_artifact is not None else None
        line += f"\traw_sha256={raw_sha256}\tlogical_sha256={logical_sha256}"
    return line + "\treason=duplicate_logical_artifact"


def _direct_in_network_job(
    url: str,
    *,
    plan_info: list[dict[str, Any]],
    source_network_names: list[str],
    private_intent_sha256: str | None = None,
) -> dict[str, Any]:
    """Build one scalar in-network job with optional private progress."""

    job_map: dict[str, Any] = {"type": "in_network", "url": url}
    if private_intent_sha256 is not None:
        job_map.update(
            {
                "_ptg_progress_label": ("direct-singleton-" + private_intent_sha256[:12]),
                "_ptg_progress_private": True,
            }
        )
    if plan_info:
        job_map["plan_info"] = plan_info
    if source_network_names:
        job_map["source_network_names"] = source_network_names
    return job_map


def _direct_allowed_amounts_job(
    url: str,
    *,
    plan_info: list[dict[str, Any]],
    private_intent_sha256: str | None = None,
) -> dict[str, Any]:
    """Build one scalar allowed-amounts job with optional private progress."""

    job_map: dict[str, Any] = {"type": "allowed_amounts", "url": url}
    if private_intent_sha256 is not None:
        job_map.update(
            {
                "_ptg_progress_label": ("direct-singleton-" + private_intent_sha256[:12]),
                "_ptg_progress_private": True,
            }
        )
    if plan_info:
        job_map["plan_info"] = plan_info
    return job_map


def _source_file_versions_from_results(
    files: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    versions: list[dict[str, Any]] = []
    seen_version_keys: set[tuple[str | None, str | None]] = set()
    for file_result in files:
        raw_summary = file_result.get("summary")
        summary: dict[str, Any] = raw_summary if isinstance(raw_summary, dict) else {}
        version_id = summary.get("engine_source_file_version_id") or summary.get("source_file_version_id")
        identity_hash = summary.get("engine_source_identity_hash") or summary.get("source_identity_hash")
        if not version_id and not identity_hash:
            continue
        key = (
            str(version_id) if version_id else None,
            str(identity_hash) if identity_hash else None,
        )
        if key in seen_version_keys:
            continue
        seen_version_keys.add(key)
        versions.append(
            {
                "source_type": file_result.get("source_type"),
                "url": file_result.get("url"),
                "file_id": file_result.get("file_id"),
                "engine_source_identity_hash": identity_hash,
                "engine_source_file_version_id": version_id,
                "canonical_url": summary.get("canonical_url") or file_result.get("url"),
                "raw_sha256": summary.get("raw_sha256"),
                "logical_sha256": summary.get("logical_sha256"),
                "logical_hash_deferred": bool(summary.get("logical_hash_deferred")),
                "content_length": summary.get("content_length"),
                "raw_byte_count": summary.get("raw_byte_count"),
                "etag": summary.get("etag"),
                "last_modified": summary.get("last_modified"),
                "verification_mode": summary.get("verification_mode"),
            }
        )
    return versions


def _frozen_rate_file_proof(
    options_by_name: Mapping[str, Any],
    file_results: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Return exact per-part proof when this import used a frozen file set."""

    frozen_rate_files = options_by_name.get("frozen_rate_files")
    if not isinstance(frozen_rate_files, list) or not frozen_rate_files:
        return []
    return validate_frozen_processed_results(
        frozen_rate_files,
        file_results,
    )


def _frozen_publication_fields(
    options_by_name: Mapping[str, Any],
    proof_rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Carry the complete protected tuple and binding into durable evidence."""

    frozen_binding_by_name = options_by_name.get(FROZEN_RATE_FILE_BINDING_OPTION)
    frozen_rate_files = options_by_name.get("frozen_rate_files")
    if not isinstance(frozen_binding_by_name, Mapping) or not isinstance(frozen_rate_files, list) or not proof_rows:
        return {}
    return {
        "source_file_import_id": frozen_binding_by_name.get("source_file_import_id"),
        "frozen_rate_file_set_contract": FROZEN_RATE_FILE_SET_CONTRACT,
        "frozen_rate_files": [dict(frozen_descriptor) for frozen_descriptor in frozen_rate_files],
        "frozen_rate_file_set_sha256": options_by_name.get("frozen_rate_file_set_sha256"),
        "frozen_rate_file_count": options_by_name.get("frozen_rate_file_count"),
        "frozen_rate_file_proof": [dict(proof_row) for proof_row in proof_rows],
        "frozen_rate_file_proof_sha256": (frozen_rate_file_proof_sha256([dict(proof_row) for proof_row in proof_rows])),
        FROZEN_RATE_FILE_BINDING_OPTION: dict(frozen_binding_by_name),
    }


def _frozen_manifest_result_fields(
    manifest: Mapping[str, Any],
) -> dict[str, Any]:
    """Return frozen multipart proof only when the manifest carries its digest."""

    if not manifest.get("frozen_rate_file_set_sha256"):
        return {}
    return {
        "source_file_import_id": manifest.get("source_file_import_id"),
        "frozen_rate_file_set_contract": manifest.get("frozen_rate_file_set_contract"),
        "frozen_rate_files": manifest.get("frozen_rate_files"),
        "frozen_rate_file_set_sha256": manifest.get("frozen_rate_file_set_sha256"),
        "frozen_rate_file_count": manifest.get("frozen_rate_file_count"),
        "frozen_rate_file_proof": manifest.get("frozen_rate_file_proof"),
        "frozen_rate_file_proof_sha256": manifest.get("frozen_rate_file_proof_sha256"),
        FROZEN_RATE_FILE_BINDING_OPTION: manifest.get(FROZEN_RATE_FILE_BINDING_OPTION),
    }


async def _current_allowed_snapshot_id(source_key: str) -> str | None:
    """Resolve the current allowed-evidence snapshot for one logical source."""

    return await ptg_override("_current_source_snapshot_id", _current_source_snapshot_id)(
        _allowed_source_pointer_key(source_key)
    )


def _allowed_amount_metrics_from_results(
    file_results: Iterable[Mapping[str, Any]],
) -> dict[str, int | bool]:
    metrics_by_name: dict[str, int | bool] = {metric_name: 0 for metric_name in _ALLOWED_AMOUNT_METRIC_KEYS}
    for file_result in file_results:
        if str(file_result.get("source_type") or "") != "allowed_amounts":
            continue
        summary = file_result.get("summary")
        if not isinstance(summary, Mapping):
            continue
        for metric_name in _ALLOWED_AMOUNT_METRIC_KEYS:
            try:
                metric_value = max(0, int(summary.get(metric_name) or 0))
            except TypeError, ValueError:
                continue
            metrics_by_name[metric_name] = int(metrics_by_name.get(metric_name) or 0) + metric_value
    metrics_by_name["allowed_amount_evidence"] = bool(
        int(metrics_by_name.get("allowed_amount_provider_payments") or 0) > 0
    )
    return metrics_by_name


async def _delete_allowed_snapshot_rows(
    snapshot_id: str,
    *,
    internal_run_id: str | None = None,
) -> None:
    """Delete all unpublished allowed-amount rows owned by one snapshot."""

    database = ptg_override("db", db)
    resolved_schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    schema_name = _quote_ident(resolved_schema_name)
    async with database.transaction() as session:
        assert session is not None
        await ptg_override("lock_writable_snapshot", lock_writable_snapshot)(
            session,
            database,
            schema_name=resolved_schema_name,
            snapshot_id=snapshot_id,
            internal_run_id=internal_run_id,
        )
        for table_name in PTG2_ALLOWED_AMOUNT_TABLE_NAMES:
            await session.execute(
                database.text(
                    f"""
                    DELETE FROM {schema_name}.{_quote_ident(table_name)}
                     WHERE snapshot_id = :snapshot_id
                    """
                ),
                {"snapshot_id": snapshot_id},
            )


def _allowed_amount_index_manifest(
    allowed_metrics: Mapping[str, Any],
    *,
    source_key: str,
    previous_snapshot_id: str | None,
) -> dict[str, Any]:
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    return {
        "contract": PTG2_ALLOWED_AMOUNT_CONTRACT,
        "arch_version": "postgres_binary_v3",
        "storage": "postgresql",
        "snapshot_scoped": True,
        "data_domain": PTG2_DOMAIN_ALLOWED_AMOUNT,
        "source_key": source_key,
        "current_source_key": _allowed_source_pointer_key(source_key),
        "previous_snapshot_id": previous_snapshot_id,
        "tables": {
            "plans": f"{schema_name}.ptg2_allowed_amount_plan",
            "items": f"{schema_name}.ptg2_allowed_amount_item",
            "payments": f"{schema_name}.ptg2_allowed_amount_payment",
            "provider_payments": (f"{schema_name}.ptg2_allowed_amount_provider_payment"),
        },
        **{metric_name: int(allowed_metrics.get(metric_name) or 0) for metric_name in _ALLOWED_AMOUNT_METRIC_KEYS},
        "allowed_amount_evidence": bool(allowed_metrics.get("allowed_amount_evidence")),
    }


def _published_allowed_metrics(
    manifest: Mapping[str, Any],
    allowed_amount_index: Mapping[str, Any],
) -> dict[str, int | bool]:
    allowed_metrics_by_name: dict[str, int | bool] = {
        metric_name: int(
            manifest.get(
                metric_name,
                allowed_amount_index.get(metric_name, 0),
            )
            or 0
        )
        for metric_name in _ALLOWED_AMOUNT_METRIC_KEYS
    }
    allowed_metrics_by_name["allowed_amount_evidence"] = bool(
        manifest.get(
            "allowed_amount_evidence",
            allowed_amount_index.get("allowed_amount_evidence", False),
        )
    )
    return allowed_metrics_by_name


def _normalize_source_network_names(value: Any) -> list[str]:
    names: list[str] = []
    seen_names: set[str] = set()
    for raw_value in _as_list(value):
        name = str(raw_value or "").strip()
        if not name or name in seen_names:
            continue
        seen_names.add(name)
        names.append(name)
    return names


def _ptg2_snapshot_content_options(option_by_name: dict[str, Any]) -> dict[str, Any]:
    content_option_by_name = {key: option_by_name.get(key) for key in _PTG2_SNAPSHOT_CONTENT_OPTION_KEYS}
    if option_by_name.get("cigna_toc_collection_proof_sha256") is not None:
        content_option_by_name["cigna_toc_collection_proof_sha256"] = option_by_name[
            "cigna_toc_collection_proof_sha256"
        ]
    if option_by_name.get("in_network_urls"):
        content_option_by_name["in_network_urls"] = option_by_name["in_network_urls"]
    if isinstance(
        option_by_name.get(FROZEN_RATE_FILE_BINDING_OPTION),
        Mapping,
    ):
        content_option_by_name.update(
            {key: option_by_name.get(key) for key in _PTG2_FROZEN_SNAPSHOT_CONTENT_OPTION_KEYS}
        )
    invalid_price_policy = option_by_name.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD)
    if invalid_price_policy is not None:
        content_option_by_name[INVALID_PRICE_EXCLUSION_POLICY_FIELD] = validate_invalid_price_exclusion_policy(
            invalid_price_policy
        )["sha256"]
    rebuild_scope_digest = normalized_full_rebuild_scope_digest(option_by_name.get("full_rebuild_scope_digest"))
    if rebuild_scope_digest is not None:
        content_option_by_name["full_rebuild_scope_digest"] = rebuild_scope_digest
    content_option_by_name["toc_urls"] = _dedupe_preserve(
        [
            str(toc_url_value).strip()
            for toc_url_value in _as_list(option_by_name.get("toc_urls"))
            if str(toc_url_value).strip()
        ]
    )
    for key in _PTG2_SNAPSHOT_SET_OPTION_KEYS:
        content_option_by_name[key] = sorted(set(_normalize_filter_values(option_by_name.get(key))))
    normalize_networks = ptg_override("_normalize_source_network_names", _normalize_source_network_names)
    content_option_by_name["source_network_names"] = sorted(
        set(normalize_networks(option_by_name.get("source_network_names"))),
        key=str.casefold,
    )
    return content_option_by_name


def _ptg2_deterministic_snapshot_id(
    *,
    import_month: datetime.date,
    import_id: str,
    option_by_name: dict[str, Any],
) -> str:
    content_options = ptg_override("_ptg2_snapshot_content_options", _ptg2_snapshot_content_options)(option_by_name)
    identity_by_field = {
        "identity_version": 2,
        "import_id": import_id,
        "import_month": import_month.isoformat(),
        "content_options": content_options,
    }
    identity_bytes = canonical_json_dumps({"domain": "ptg2_snapshot_identity_v2", "payload": identity_by_field}).encode(
        "utf-8"
    )
    identity_hash = hash_prefix(sha256_bytes(identity_bytes), 12)
    return f"ptg2:{import_month.strftime('%Y%m')}:{identity_hash}"


def _ptg2_import_run_id(
    import_id: str,
    *,
    full_rebuild_scope_digest: str | None = None,
) -> str:
    """Keep legacy run identity unless one controlled rebuild needs isolation."""

    legacy_run_id = f"ptg2:{import_id}"
    rebuild_scope_digest = normalized_full_rebuild_scope_digest(full_rebuild_scope_digest)
    if rebuild_scope_digest is None:
        return legacy_run_id
    rebuild_suffix = f":rebuild-{rebuild_scope_digest[:24]}"
    prefix_length = 96 - len(rebuild_suffix)
    return f"{legacy_run_id[:prefix_length]}{rebuild_suffix}"


def _default_ptg2_import_id(
    import_month_value: datetime.date,
    source_key_val: str | None,
    *,
    toc_urls: list[str] | None = None,
    toc_list: str | None = None,
    in_network_url: str | None = None,
    allowed_url: str | None = None,
    provider_ref_url: str | None = None,
    arch_variant: str | None = None,
) -> str:
    """Preserve the legacy scalar selector import identity interface."""

    return default_ptg2_import_id(import_month_value, source_key_val, locals())


def _frozen_ptg2_import_id(
    import_month_value: datetime.date,
    source_key_val: str | None,
    *,
    frozen_rate_file_set_sha256: str,
    frozen_rate_file_count: int,
    arch_variant: str,
) -> str:
    """Bind the default import identity to the complete frozen multipart set."""

    month_id = import_month_value.strftime("%Y%m%d")
    if not source_key_val:
        return month_id
    fingerprint = hash_prefix(
        semantic_hash(
            {
                "import_month": month_id,
                "source_key": source_key_val,
                "frozen_rate_file_set_sha256": (frozen_rate_file_set_sha256),
                "frozen_rate_file_count": frozen_rate_file_count,
                "arch_variant": arch_variant,
            },
            domain="ptg2_import_identity",
        ),
        16,
    )
    return f"{month_id}_{fingerprint}"


def _finalizer_block_copy_terminal_metrics(
    finalizer_block_copy: Mapping[str, Any] | None,
) -> dict[str, int]:
    """Flatten allowlisted integer COPY totals for controlled-run proof."""

    terminal_name_by_copy_metric = {
        "source_copy_bytes": "finalizer_block_source_copy_bytes",
        "staged_copy_bytes": "finalizer_block_staged_copy_bytes",
        "source_payload_bytes": "finalizer_block_source_payload_bytes",
        "staged_payload_bytes": "finalizer_block_staged_payload_bytes",
        "reused_payload_bytes": "finalizer_block_reused_payload_bytes",
        "durable_reused_payload_bytes": ("finalizer_block_durable_reused_payload_bytes"),
        "same_copy_reused_payload_bytes": ("finalizer_block_same_copy_reused_payload_bytes"),
        "row_count": "finalizer_block_row_count",
        "staged_payload_row_count": "finalizer_block_staged_payload_row_count",
        "reused_payload_row_count": "finalizer_block_reused_payload_row_count",
        "durable_reused_row_count": "finalizer_block_durable_reused_row_count",
        "same_copy_reused_row_count": "finalizer_block_same_copy_reused_row_count",
        "unique_block_count": "finalizer_block_unique_block_count",
        "existing_block_count": "finalizer_block_existing_block_count",
        "new_block_count": "finalizer_block_new_block_count",
        "duplicate_block_row_count": "finalizer_block_duplicate_block_row_count",
    }
    total_copy_metrics = finalizer_block_copy.get("total") if isinstance(finalizer_block_copy, Mapping) else None
    if not isinstance(total_copy_metrics, Mapping):
        return {}
    return {
        terminal_metric_name: metric_value
        for copy_metric_name, terminal_metric_name in (terminal_name_by_copy_metric.items())
        if type(metric_value := total_copy_metrics.get(copy_metric_name)) is int and metric_value >= 0
    }


def _full_rebuild_proof_metrics(
    stage_counts: PTG2ArtifactStageCounts,
    *,
    full_rebuild_scope_digest: str | None,
    shared_layout_reused: bool,
    shared_layout_reused_at_seal: bool,
    finalizer_block_copy: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Describe whether a controlled rebuild reused physical input work."""

    if full_rebuild_scope_digest is None:
        return {}
    metrics_by_name: dict[str, Any] = {
        "full_rebuild": True,
        "artifacts_observed": stage_counts.artifacts_observed,
        "raw_artifacts_total": stage_counts.raw_artifacts_total,
        "raw_artifacts_reused": stage_counts.raw_artifacts_reused,
        "raw_artifacts_unique": stage_counts.raw_artifacts_unique,
        "raw_artifacts_duplicate_identities": (stage_counts.raw_artifacts_duplicate_identities),
        "logical_artifacts_total": stage_counts.logical_artifacts_total,
        "logical_artifacts_reused": stage_counts.logical_artifacts_reused,
        "logical_artifacts_unique": stage_counts.logical_artifacts_unique,
        "logical_artifacts_duplicate_identities": (stage_counts.logical_artifacts_duplicate_identities),
        "logical_artifacts_deferred_hashes": (stage_counts.logical_artifacts_deferred_hashes),
        "shared_layout_reused": bool(shared_layout_reused),
        "shared_layout_reused_at_seal": bool(shared_layout_reused_at_seal),
    }
    metrics_by_name.update(_finalizer_block_copy_terminal_metrics(finalizer_block_copy))
    return metrics_by_name


def _assert_full_rebuild_is_fresh(
    metrics_by_name: Mapping[str, Any],
) -> None:
    """Fail a controlled rebuild if any physical input work was reused."""

    if not metrics_by_name:
        return
    if (
        int(metrics_by_name.get("raw_artifacts_reused") or 0) > 0
        or int(metrics_by_name.get("logical_artifacts_reused") or 0) > 0
        or int(metrics_by_name.get("raw_artifacts_duplicate_identities") or 0) > 0
        or int(metrics_by_name.get("logical_artifacts_duplicate_identities") or 0) > 0
        or bool(metrics_by_name.get("shared_layout_reused"))
        or bool(metrics_by_name.get("shared_layout_reused_at_seal"))
    ):
        raise PTG2FullRebuildFreshnessError(
            "controlled full rebuild selected retained or duplicate work; "
            "create a new attempt after clearing the reuse path",
            metrics_by_name,
        )
