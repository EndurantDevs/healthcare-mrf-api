# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""History retention and artifact directory cleanup for Florida MQA runs."""

from __future__ import annotations

import os
import shutil
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import func, select, text

from db.models import (
    ProviderProfileArtifact,
    ProviderProfileFact,
    ProviderProfileImportRun,
    ProviderProfileProjection,
    ProviderProfileSourceRecord,
    db,
)
from process.florida_profile_retention import _remove_retained_directories, protected_projection_run_ids

from .compat import florida_override
from .constants import _RUN_ID_RE, FL_MQA_SOURCE_KEY
from .parsing import _utcnow


def _retention_eligible_run_ids(
    run_rows: Iterable[Mapping[str, Any]],
    *,
    protected_run_ids: set[str],
    current_run_id: str,
    failed_cutoff: datetime,
) -> list[str]:
    """Select terminal heavy-data generations without touching active/audit runs."""
    eligible_items: list[str] = []
    protected_items = {*protected_run_ids, current_run_id}
    for row in run_rows:
        run_id = str(row.get("run_id") or "")
        if not _RUN_ID_RE.fullmatch(run_id) or run_id in protected_items:
            continue
        status = str(row.get("status") or "")
        if status == "completed":
            eligible_items.append(run_id)
            continue
        finished_at = row.get("finished_at")
        if status == "failed" and isinstance(finished_at, datetime) and finished_at <= failed_cutoff:
            eligible_items.append(run_id)
    return sorted(set(eligible_items))


def _remove_artifact_run_directories(
    artifact_root: Path,
    run_ids: Iterable[str],
) -> dict[str, Any]:
    """Remove only exact, non-symlink run directories below the configured root."""
    root = artifact_root.resolve()
    if root == Path(root.anchor):
        raise RuntimeError("provider_profile_artifact_root_too_broad")
    deleted_items: list[str] = []
    missing_items: list[str] = []
    errors_by_key: dict[str, str] = {}
    for run_id in sorted(set(run_ids)):
        if not _RUN_ID_RE.fullmatch(run_id):
            errors_by_key[run_id] = "invalid_run_id"
            continue
        candidate = root / run_id
        try:
            if not candidate.exists():
                missing_items.append(run_id)
                continue
            if candidate.is_symlink():
                raise RuntimeError("symlink_not_allowed")
            resolved = candidate.resolve()
            if resolved.parent != root or resolved.name != run_id:
                raise RuntimeError("artifact_path_outside_root")
            if not resolved.is_dir():
                raise RuntimeError("artifact_path_not_directory")
            shutil.rmtree(resolved)
            deleted_items.append(run_id)
        except Exception as exc:  # best effort; a later success retries cleanup
            errors_by_key[run_id] = f"{type(exc).__name__}: {exc}"
    return {
        "deleted": deleted_items,
        "missing": missing_items,
        "errors": errors_by_key,
    }


async def _delete_retained_payload_rows(
    run_ids: list[str],
) -> dict[str, int]:
    """Delete heavy rows and report pre-counts independent of driver status text."""
    database = florida_override("db", db)
    fact_model = florida_override("ProviderProfileFact", ProviderProfileFact)
    source_record_model = florida_override("ProviderProfileSourceRecord", ProviderProfileSourceRecord)
    artifact_model = florida_override("ProviderProfileArtifact", ProviderProfileArtifact)
    deleted_rows_by_key: dict[str, int] = {}
    for model, metric_name in (
        (fact_model, "facts"),
        (source_record_model, "source_records"),
        (artifact_model, "artifacts"),
    ):
        predicate = model.run_id.in_(run_ids)
        deleted_rows_by_key[metric_name] = int(
            await database.scalar(select(func.count()).select_from(model.__table__).where(predicate)) or 0
        )
        await database.delete(model.__table__).where(predicate).status()
    return deleted_rows_by_key


def _artifact_root() -> Path:
    """Use the same worker-local root for acquisition and deferred maintenance."""
    return Path(os.getenv("HLTHPRT_FL_MQA_ARTIFACT_ROOT", "/data/healthporta/florida-mqa"))


async def _post_success_retention(
    *,
    run_id: str,
    artifact_root: Path,
    failed_retention_days: int,
) -> dict[str, Any]:
    """Bound Florida history while retaining its live and rollback audits."""
    database = florida_override("db", db)
    projection_model = florida_override("ProviderProfileProjection", ProviderProfileProjection)
    import_run_model = florida_override("ProviderProfileImportRun", ProviderProfileImportRun)
    schema = projection_model.__table__.schema or "mrf"
    live_name = getattr(projection_model, "__tablename__", projection_model.__table__.name)
    old_name = f"{live_name}_old"
    protected_run_ids: set[str]
    eligible_run_ids: list[str] = []
    deleted_rows_by_key: dict[str, int] = {}
    failed_cutoff = florida_override("_utcnow", _utcnow)() - timedelta(days=failed_retention_days)
    async with database.transaction():
        await database.scalar(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_name))"),
            lock_name=f"{schema}.{live_name}.publication",
        )
        protected_run_ids = await florida_override("protected_projection_run_ids", protected_projection_run_ids)(
            database, schema, live_name, old_name
        )
        terminal_rows = await database.all(
            select(
                import_run_model.run_id,
                import_run_model.status,
                import_run_model.finished_at,
            ).where(
                import_run_model.source_key == FL_MQA_SOURCE_KEY,
                import_run_model.status.in_(("completed", "failed")),
            )
        )
        eligible_run_ids = florida_override("_retention_eligible_run_ids", _retention_eligible_run_ids)(
            (source_row._mapping for source_row in terminal_rows),
            protected_run_ids=protected_run_ids,
            current_run_id=run_id,
            failed_cutoff=failed_cutoff,
        )
        if eligible_run_ids:
            deleted_rows_by_key = await florida_override(
                "_delete_retained_payload_rows", _delete_retained_payload_rows
            )(eligible_run_ids)

        directory_result = await florida_override("_remove_retained_directories", _remove_retained_directories)(
            artifact_root, eligible_run_ids
        )
    return {
        "status": ("completed_with_directory_errors" if directory_result["errors"] else "completed"),
        "failed_retention_days": failed_retention_days,
        "protected_audit_run_ids": sorted(protected_run_ids),
        "deleted_run_ids": eligible_run_ids,
        "deleted_rows": deleted_rows_by_key,
        "artifact_directories": directory_result,
    }


async def _apply_retention_maintenance(
    *,
    run_id: str,
    artifact_root: Path,
    failed_retention_days: int,
) -> dict[str, Any]:
    """Best-effort heavy-row cleanup usable before acquisition and on failure."""
    post_success_retention = florida_override("_post_success_retention", _post_success_retention)
    try:
        return await post_success_retention(
            run_id=run_id,
            artifact_root=artifact_root,
            failed_retention_days=failed_retention_days,
        )
    except Exception as exc:
        return {
            "status": "failed",
            "failed_retention_days": failed_retention_days,
            "error": {
                "type": type(exc).__name__,
                "message": str(exc),
            },
        }


async def _apply_post_success_retention(
    *,
    run_id: str,
    metrics: Mapping[str, Any],
    artifact_root: Path,
    failed_retention_days: int,
) -> dict[str, Any]:
    """Report maintenance in the attempt result without rewriting published payload."""
    post_success_retention = florida_override("_post_success_retention", _post_success_retention)
    try:
        retention_by_key = await post_success_retention(
            run_id=run_id,
            artifact_root=artifact_root,
            failed_retention_days=failed_retention_days,
        )
    except Exception as exc:
        retention_by_key = {
            "status": "failed",
            "failed_retention_days": failed_retention_days,
            "error": {
                "type": type(exc).__name__,
                "message": str(exc),
            },
        }
    return {**metrics, "retention": retention_by_key}
