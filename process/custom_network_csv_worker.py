# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Async ARQ worker for validating, geocoding, publishing, and pruning custom networks."""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import uuid
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text

from db.connection import db as default_db
from process.custom_network_cache import publish_client_custom_network_revision
from process.custom_network_csv_parser import (
    MAX_DIAGNOSTIC_ITEMS,
    CustomNetworkCSVParseError,
    ParsedCustomNetworkCSV,
    parse_custom_network_csv,
)
from process.custom_network_csv_staging import (
    COPY_BATCH_SIZE,
    GEO_DISPERSION_MAX_DEGREES,
    VersionBuildStats,
    copy_temp_rows,
    has_readable_table,
    materialize_and_validate_version,
    mrf_schema,
    row_mapping,
    stage_and_geocode_temp_tables,
)
from process.custom_network_schema import (
    CUSTOM_NETWORK_SCHEMA,
    MAX_CUSTOM_NETWORK_ROWS,
)

logger = logging.getLogger(__name__)

JOB_LEASE_SECONDS = 900
PRUNE_GRACE_SECONDS = 60
_CLIENT_LOCK_PREFIX = "custom-network-client:v1:"

_copy_temp_rows = copy_temp_rows
_table_exists = has_readable_table


@dataclass(frozen=True, slots=True)
class _ClaimedImportJob:
    job_id: str
    lease_id: str
    network_id: int
    owner_client_id: str
    job_address_mode: str
    actor_user_id: str | None
    csv_gzip: bytes
    baseline_active_version: int | None
    baseline_address_mode: str
    baseline_mutation_revision: int
    active_version_meta: dict[str, Any]


@dataclass(frozen=True, slots=True)
class _PublishVersionContext:
    claimed: _ClaimedImportJob
    next_version: int
    parsed: ParsedCustomNetworkCSV
    stats: VersionBuildStats
    full_diag: dict[str, Any]
    safe_version_diag: dict[str, Any]
    old_active: int | None
    old_previous: int | None


def _strip_nul_text(raw_text: str) -> str:
    return raw_text.replace("\x00", "")


def _strip_nul_json(node: Any) -> Any:
    if isinstance(node, str):
        return _strip_nul_text(node)
    if isinstance(node, dict):
        return {key: _strip_nul_json(val) for key, val in node.items()}
    if isinstance(node, list):
        return [_strip_nul_json(entry) for entry in node]
    if isinstance(node, tuple):
        return [_strip_nul_json(entry) for entry in node]
    return node


def _build_diagnostics_payload(
    *,
    parsed: ParsedCustomNetworkCSV | None,
    stats: VersionBuildStats | None = None,
    ungeocoded_count: int = 0,
    extra_entries: Iterable[dict[str, Any]] = (),
    include_items: bool = True,
) -> dict[str, Any]:
    effective_stats = stats or VersionBuildStats()
    diagnostics_dict: dict[str, Any] = {
        "total_rows": parsed.total_rows if parsed is not None else 0,
        "valid_rows": parsed.valid_rows if parsed is not None else 0,
        "invalid_rows": parsed.invalid_rows if parsed is not None else 0,
        "unknown_npi_count": effective_stats.unknown_npi_count,
        "member_count": effective_stats.member_count,
        "type1_count": effective_stats.type1_count,
        "type2_count": effective_stats.type2_count,
        "location_count": effective_stats.location_count,
        "geocoded_archive_count": effective_stats.geocoded_archive_count,
        "geocoded_openaddresses_count": effective_stats.geocoded_openaddresses_count,
        "reused_coord_count": effective_stats.reused_coord_count,
        "skipped_po_box_count": parsed.skipped_po_box_count if parsed is not None else 0,
        "ungeocoded_count": ungeocoded_count,
    }
    if not include_items:
        return diagnostics_dict
    diag_entries = list(parsed.diagnostics) if parsed is not None else []
    is_truncated = (bool(parsed.diagnostics_truncated) if parsed is not None else False) or (
        len(effective_stats.ungeocoded_items) < effective_stats.ungeocoded_link_count
    )
    for extra_entry in extra_entries:
        if len(diag_entries) < MAX_DIAGNOSTIC_ITEMS:
            diag_entries.append(extra_entry)
        else:
            is_truncated = True
    diagnostics_dict["items"] = [_strip_nul_json(entry) for entry in diag_entries]
    diagnostics_dict["items_truncated"] = is_truncated
    return diagnostics_dict


async def _delete_unreferenced_version_rows(conn: Any, network_id: int, version: int) -> None:
    is_retained = bool(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT EXISTS (
                        SELECT 1 FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                         WHERE network_id = :network_id
                           AND (active_version = :version OR previous_version = :version)
                    ) OR EXISTS (
                        SELECT 1 FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version
                         WHERE network_id = :network_id
                           AND version = :version
                    )
                    """
                ),
                {"network_id": network_id, "version": version},
            )
        ).scalar()
    )
    if is_retained:
        return None
    for tbl in ("custom_network_location", "custom_network_member_private", "custom_network_member"):
        await conn.execute(
            text(f"DELETE FROM {CUSTOM_NETWORK_SCHEMA}.{tbl} WHERE network_id = :network_id AND version = :version"),
            {"network_id": network_id, "version": version},
        )
    return None


async def _fail_job(
    engine: Any,
    *,
    job_id: str,
    lease_id: str | None,
    error_code: str,
    error_message: str,
    diagnostics: dict[str, Any] | None = None,
    cleanup_target: tuple[int, int] | None = None,
) -> dict[str, Any]:
    """Mark a queued/running import job failed, clear staged CSV bytes, and prune unreferenced rows."""
    clean_message = _strip_nul_text(error_message)[:1024]
    async with engine.begin() as conn:
        if cleanup_target is not None:
            await _delete_unreferenced_version_rows(conn, cleanup_target[0], cleanup_target[1])
        diag_json = json.dumps(_strip_nul_json(diagnostics or _build_diagnostics_payload(parsed=None)))
        progress_json = json.dumps({"phase": "failed", "error_code": _strip_nul_text(error_code)})
        params: dict[str, Any] = {
            "job_id": job_id,
            "error_code": _strip_nul_text(error_code),
            "error_message": clean_message,
            "progress_json": progress_json,
            "diagnostics_json": diag_json,
        }
        lease_clause = ""
        if lease_id is not None:
            lease_clause = " AND lease_id = CAST(:lease_id AS uuid)"
            params["lease_id"] = lease_id
        await conn.execute(
            text(
                f"""
                UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                   SET status = 'failed',
                       csv_gzip = NULL,
                       error_code = :error_code,
                       error_message = :error_message,
                       progress_json = CAST(:progress_json AS jsonb),
                       diagnostics_json = CAST(:diagnostics_json AS jsonb),
                       updated_at = clock_timestamp()
                 WHERE job_id = CAST(:job_id AS uuid)
                   AND status IN ('queued', 'running')
                   {lease_clause}
                """
            ),
            params,
        )
    return {
        "job_id": job_id,
        "status": "failed",
        "error_code": _strip_nul_text(error_code),
        "error_message": clean_message,
    }


async def _release_cancelled_job(
    engine: Any,
    *,
    job_id: str,
    lease_id: str,
    cleanup_target: tuple[int, int] | None = None,
) -> None:
    """Release an in-flight lease back to queued on worker cancellation so redelivery runs promptly."""
    async with engine.begin() as conn:
        if cleanup_target is not None:
            await _delete_unreferenced_version_rows(conn, cleanup_target[0], cleanup_target[1])
        await conn.execute(
            text(
                f"""
                UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                   SET status = 'queued',
                       lease_id = NULL,
                       lease_expires_at = NULL,
                       progress_json = CAST(:progress_json AS jsonb),
                       updated_at = clock_timestamp()
                 WHERE job_id = CAST(:job_id AS uuid)
                   AND status = 'running'
                   AND lease_id = CAST(:lease_id AS uuid)
                """
            ),
            {
                "job_id": job_id,
                "lease_id": lease_id,
                "progress_json": json.dumps({"phase": "queued", "released_after_cancel": True}),
            },
        )


async def _find_expired_versions(
    conn: Any,
    network_id: int,
    net_meta: dict[str, Any],
    grace_seconds: int,
) -> list[int]:
    if bool(net_meta.get("archived")):
        expired_entries = (
            await conn.execute(
                text(
                    f"""
                    SELECT version
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version
                     WHERE network_id = :network_id
                       AND deactivated_at IS NOT NULL
                       AND deactivated_at <= clock_timestamp() - make_interval(secs => :grace_seconds)
                     ORDER BY version
                    """
                ),
                {"network_id": network_id, "grace_seconds": int(grace_seconds)},
            )
        ).all()
        return [int(entry[0]) for entry in expired_entries]

    keep_active = int(net_meta["active_version"]) if net_meta.get("active_version") is not None else -1
    keep_prev = int(net_meta["previous_version"]) if net_meta.get("previous_version") is not None else -1
    expired_entries = (
        await conn.execute(
            text(
                f"""
                SELECT version
                  FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version
                 WHERE network_id = :network_id
                   AND version NOT IN (:keep_active, :keep_prev)
                   AND deactivated_at IS NOT NULL
                   AND deactivated_at <= clock_timestamp() - make_interval(secs => :grace_seconds)
                 ORDER BY version
                """
            ),
            {
                "network_id": network_id,
                "keep_active": keep_active,
                "keep_prev": keep_prev,
                "grace_seconds": int(grace_seconds),
            },
        )
    ).all()
    return [int(entry[0]) for entry in expired_entries]


async def prune_expired_custom_network_versions(
    engine: Any,
    network_id: int,
    *,
    grace_seconds: int = PRUNE_GRACE_SECONDS,
) -> list[int]:
    """Delete data rows for versions outside {active_version, previous_version} past the grace window."""
    async with engine.begin() as conn:
        net_meta = row_mapping(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT active_version, previous_version, archived
                          FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                         WHERE network_id = :network_id
                           FOR SHARE
                        """
                    ),
                    {"network_id": network_id},
                )
            ).first()
        )
        if not net_meta:
            return []
        pruned_versions = await _find_expired_versions(conn, network_id, net_meta, grace_seconds)
        if not pruned_versions:
            return []
        for tbl in (
            "custom_network_location",
            "custom_network_member_private",
            "custom_network_member",
            "custom_network_version",
        ):
            await conn.execute(
                text(
                    f"""
                    DELETE FROM {CUSTOM_NETWORK_SCHEMA}.{tbl}
                     WHERE network_id = :network_id
                       AND version = ANY(CAST(:versions AS integer[]))
                    """
                ),
                {"network_id": network_id, "versions": pruned_versions},
            )
    return pruned_versions


async def _mark_job_failed_inline(conn: Any, job_id: str, error_code: str, error_message: str) -> dict[str, Any]:
    clean_message = _strip_nul_text(error_message)[:1024]
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = 'failed',
                   csv_gzip = NULL,
                   error_code = :error_code,
                   error_message = :error_message,
                   progress_json = CAST(:progress AS jsonb),
                   updated_at = clock_timestamp()
             WHERE job_id = CAST(:job_id AS uuid)
            """
        ),
        {
            "job_id": job_id,
            "error_code": _strip_nul_text(error_code),
            "error_message": clean_message,
            "progress": json.dumps({"phase": "failed"}),
        },
    )
    return {"job_id": job_id, "status": "failed", "error_code": _strip_nul_text(error_code)}


async def _load_active_version_meta(conn: Any, network_id: int, active_version: int | None) -> dict[str, Any]:
    if active_version is None:
        return {}
    return row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT content_sha256, address_mode_at_build,
                           member_count, type1_count, type2_count, unknown_npi_count,
                           location_count, geocoded_archive_count, geocoded_openaddresses_count,
                           reused_coord_count, skipped_po_box_count, ungeocoded_count
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version
                     WHERE network_id = :network_id AND version = :version
                    """
                ),
                {"network_id": network_id, "version": active_version},
            )
        ).first()
    )


async def _load_claim_job_and_network(conn: Any, job_id: str) -> tuple[dict[str, Any], dict[str, Any] | None]:
    job_meta = row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT job_id, network_id, owner_client_id, address_mode, status,
                           csv_gzip, csv_sha256, csv_bytes, lease_id, lease_expires_at,
                           (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp()) AS is_lease_active,
                           result_version, actor_user_id
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                     WHERE job_id = CAST(:job_id AS uuid)
                       FOR UPDATE
                    """
                ),
                {"job_id": job_id},
            )
        ).first()
    )
    if not job_meta:
        return {}, {"job_id": job_id, "status": "not_found"}
    status_text = str(job_meta["status"])
    if status_text in {"published", "noop_unchanged", "failed"}:
        return {}, {"job_id": job_id, "status": status_text, "result_version": job_meta.get("result_version")}
    if status_text == "running":
        if "is_lease_active" in job_meta:
            is_active_lease = bool(job_meta["is_lease_active"])
        else:
            lease_expires = job_meta.get("lease_expires_at")
            is_active_lease = lease_expires is not None and lease_expires > dt.datetime.now(dt.UTC)
        if is_active_lease:
            return {}, {"job_id": job_id, "status": "already_running"}
    return job_meta, None


async def _mark_job_running(conn: Any, job_id: str, lease_id: str) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = 'running',
                   lease_id = CAST(:lease_id AS uuid),
                   lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds),
                   progress_json = CAST(:progress AS jsonb),
                   updated_at = clock_timestamp()
             WHERE job_id = CAST(:job_id AS uuid)
            """
        ),
        {
            "job_id": job_id,
            "lease_id": lease_id,
            "lease_seconds": JOB_LEASE_SECONDS,
            "progress": json.dumps({"phase": "parsing"}),
        },
    )


async def _claim_import_job(
    engine: Any,
    job_id: str,
    lease_id: str,
) -> tuple[_ClaimedImportJob | None, dict[str, Any] | None]:
    async with engine.begin() as conn:
        job_meta, early_outcome = await _load_claim_job_and_network(conn, job_id)
        if early_outcome is not None:
            return None, early_outcome
        network_id = int(job_meta["network_id"])
        owner_client_id = str(job_meta["owner_client_id"])
        net_meta = row_mapping(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT network_id, owner_client_id, address_mode, active_version,
                               previous_version, mutation_revision, archived
                          FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                         WHERE network_id = :network_id
                        """
                    ),
                    {"network_id": network_id},
                )
            ).first()
        )
        if not net_meta or str(net_meta["owner_client_id"]) != owner_client_id:
            return None, await _mark_job_failed_inline(
                conn, job_id, "network_not_found", "Custom network not found or owner mismatch"
            )
        if bool(net_meta["archived"]):
            return None, await _mark_job_failed_inline(
                conn, job_id, "network_archived", "Cannot import into an archived custom network"
            )
        if not job_meta.get("csv_gzip"):
            return None, await _mark_job_failed_inline(
                conn, job_id, "missing_csv_payload", "Staged CSV payload is missing"
            )

        baseline_active = int(net_meta["active_version"]) if net_meta.get("active_version") is not None else None
        active_ver_meta = await _load_active_version_meta(conn, network_id, baseline_active)
        await _mark_job_running(conn, job_id, lease_id)
        return (
            _ClaimedImportJob(
                job_id=job_id,
                lease_id=lease_id,
                network_id=network_id,
                owner_client_id=owner_client_id,
                job_address_mode=str(job_meta["address_mode"]),
                actor_user_id=job_meta.get("actor_user_id"),
                csv_gzip=bytes(job_meta["csv_gzip"]),
                baseline_active_version=baseline_active,
                baseline_address_mode=str(net_meta["address_mode"]),
                baseline_mutation_revision=int(net_meta["mutation_revision"]),
                active_version_meta=active_ver_meta,
            ),
            None,
        )


def _build_noop_diagnostics(active_meta: dict[str, Any], parsed: ParsedCustomNetworkCSV) -> dict[str, Any]:
    noop_stats = VersionBuildStats(
        member_count=int(active_meta.get("member_count") or len(parsed.members)),
        type1_count=int(active_meta.get("type1_count") or 0),
        type2_count=int(active_meta.get("type2_count") or 0),
        unknown_npi_count=int(active_meta.get("unknown_npi_count") or 0),
        location_count=int(active_meta.get("location_count") or 0),
        geocoded_archive_count=int(active_meta.get("geocoded_archive_count") or 0),
        geocoded_openaddresses_count=int(active_meta.get("geocoded_openaddresses_count") or 0),
        reused_coord_count=int(active_meta.get("reused_coord_count") or 0),
    )
    return _build_diagnostics_payload(
        parsed=parsed,
        stats=noop_stats,
        ungeocoded_count=int(active_meta.get("ungeocoded_count") or parsed.unparseable_address_count),
    )


async def _commit_noop_if_unchanged(
    conn: Any,
    claimed: _ClaimedImportJob,
    parsed: ParsedCustomNetworkCSV,
    noop_diag: dict[str, Any],
) -> tuple[bool, bool]:
    live_net = row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT active_version, address_mode, mutation_revision, archived
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE network_id = :network_id
                       FOR SHARE
                    """
                ),
                {"network_id": claimed.network_id},
            )
        ).first()
    )
    if not live_net or bool(live_net.get("archived")):
        return True, False
    live_active = int(live_net["active_version"]) if live_net.get("active_version") is not None else None
    is_same_head = (
        live_active == claimed.baseline_active_version
        and str(live_net.get("address_mode") or "") == claimed.job_address_mode
        and int(live_net.get("mutation_revision") or 0) == claimed.baseline_mutation_revision
    )
    if not is_same_head:
        return False, False
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = 'noop_unchanged',
                   result_version = :active_version,
                   csv_gzip = NULL,
                   progress_json = CAST(:progress AS jsonb),
                   diagnostics_json = CAST(:diagnostics AS jsonb),
                   updated_at = now()
             WHERE job_id = CAST(:job_id AS uuid)
               AND lease_id = CAST(:lease_id AS uuid)
            """
        ),
        {
            "job_id": claimed.job_id,
            "lease_id": claimed.lease_id,
            "active_version": claimed.baseline_active_version,
            "progress": json.dumps(
                {"phase": "noop_unchanged", "total_rows": parsed.total_rows, "valid_rows": parsed.valid_rows}
            ),
            "diagnostics": json.dumps(noop_diag),
        },
    )
    return False, True


async def _try_noop_unchanged(
    engine: Any,
    claimed: _ClaimedImportJob,
    parsed: ParsedCustomNetworkCSV,
) -> dict[str, Any] | None:
    active_meta = claimed.active_version_meta
    if (
        claimed.baseline_active_version is None
        or active_meta.get("content_sha256") != parsed.content_sha256
        or claimed.baseline_address_mode != claimed.job_address_mode
        or active_meta.get("address_mode_at_build") != claimed.job_address_mode
    ):
        return None

    noop_diag = _build_noop_diagnostics(active_meta, parsed)
    async with engine.begin() as conn:
        is_archived, is_noop_committed = await _commit_noop_if_unchanged(conn, claimed, parsed, noop_diag)
    if is_archived:
        return await _fail_job(
            engine,
            job_id=claimed.job_id,
            lease_id=claimed.lease_id,
            error_code="network_archived",
            error_message="Custom network was archived during import",
            diagnostics=_build_diagnostics_payload(parsed=parsed),
        )
    if is_noop_committed:
        return {
            "job_id": claimed.job_id,
            "network_id": claimed.network_id,
            "status": "noop_unchanged",
            "result_version": claimed.baseline_active_version,
        }
    return None


async def _advance_job_to_geocoding(
    conn: Any,
    claimed: _ClaimedImportJob,
    parsed: ParsedCustomNetworkCSV,
) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET lease_expires_at = clock_timestamp() + make_interval(secs => :lease_seconds),
                   progress_json = CAST(:progress AS jsonb),
                   updated_at = clock_timestamp()
             WHERE job_id = CAST(:job_id AS uuid)
               AND lease_id = CAST(:lease_id AS uuid)
            """
        ),
        {
            "job_id": claimed.job_id,
            "lease_id": claimed.lease_id,
            "lease_seconds": JOB_LEASE_SECONDS,
            "progress": json.dumps(
                {"phase": "geocoding", "total_rows": parsed.total_rows, "valid_rows": parsed.valid_rows}
            ),
        },
    )


async def _allocate_next_version(
    engine: Any,
    claimed: _ClaimedImportJob,
    parsed: ParsedCustomNetworkCSV,
) -> tuple[int | None, dict[str, Any] | None]:
    async with engine.begin() as conn:
        locked_net = row_mapping(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT network_id, owner_client_id, archived, next_version_seq,
                               active_version, mutation_revision
                          FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                         WHERE network_id = :network_id
                           FOR UPDATE
                        """
                    ),
                    {"network_id": claimed.network_id},
                )
            ).first()
        )
        if (
            not locked_net
            or bool(locked_net["archived"])
            or str(locked_net["owner_client_id"]) != claimed.owner_client_id
        ):
            failure = await _fail_job(
                engine,
                job_id=claimed.job_id,
                lease_id=claimed.lease_id,
                error_code="network_archived",
                error_message="Custom network was archived during import",
                diagnostics=_build_diagnostics_payload(parsed=parsed),
            )
            return None, failure
        next_version = int(locked_net["next_version_seq"]) + 1
        await conn.execute(
            text(
                f"UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network "
                "SET next_version_seq = :next_version, updated_at = now() WHERE network_id = :network_id"
            ),
            {"network_id": claimed.network_id, "next_version": next_version},
        )
        await _advance_job_to_geocoding(conn, claimed, parsed)
        return next_version, None


async def _detect_publication_conflict(
    conn: Any,
    claimed: _ClaimedImportJob,
    next_version: int,
) -> tuple[str | None, int | None, int | None]:
    pub_net = row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT network_id, owner_client_id, archived, active_version,
                           previous_version, address_mode, mutation_revision
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE network_id = :network_id
                       FOR UPDATE
                    """
                ),
                {"network_id": claimed.network_id},
            )
        ).first()
    )
    pub_job = row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT status, lease_id
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                     WHERE job_id = CAST(:job_id AS uuid)
                       FOR UPDATE
                    """
                ),
                {"job_id": claimed.job_id},
            )
        ).first()
    )
    current_active = int(pub_net["active_version"]) if pub_net.get("active_version") is not None else None
    current_previous = int(pub_net["previous_version"]) if pub_net.get("previous_version") is not None else None
    current_mutation_rev = int(pub_net.get("mutation_revision") or 0)
    current_lease = str(pub_job.get("lease_id")) if pub_job.get("lease_id") is not None else None

    if not pub_net or bool(pub_net.get("archived")) or str(pub_net.get("owner_client_id")) != claimed.owner_client_id:
        return "network_archived", current_active, current_previous
    if current_lease != claimed.lease_id or str(pub_job.get("status")) != "running":
        return "lease_lost", current_active, current_previous
    if (
        current_active != claimed.baseline_active_version
        or current_mutation_rev != claimed.baseline_mutation_revision
        or next_version <= (current_active or 0)
    ):
        return "stale_publication_conflict", current_active, current_previous
    return None, current_active, current_previous


async def _insert_version_snapshot_row(conn: Any, pub_ctx: _PublishVersionContext) -> None:
    claimed = pub_ctx.claimed
    parsed = pub_ctx.parsed
    stats = pub_ctx.stats
    await conn.execute(
        text(
            f"""
            INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_version (
                network_id, version, roster_sha256, address_keys_sha256, content_sha256,
                address_mode_at_build, total_rows, valid_rows, invalid_rows,
                unknown_npi_count, member_count, type1_count, type2_count,
                location_count, geocoded_archive_count, geocoded_openaddresses_count,
                reused_coord_count, skipped_po_box_count, ungeocoded_count,
                diagnostics_json, actor_user_id, deactivated_at
            )
            VALUES (
                :network_id, :version, :roster_sha256, :address_keys_sha256, :content_sha256,
                :address_mode_at_build, :total_rows, :valid_rows, :invalid_rows,
                :unknown_npi_count, :member_count, :type1_count, :type2_count,
                :location_count, :geocoded_archive_count, :geocoded_openaddresses_count,
                :reused_coord_count, :skipped_po_box_count, :ungeocoded_count,
                CAST(:diagnostics_json AS jsonb), :actor_user_id, NULL
            )
            """
        ),
        {
            "network_id": claimed.network_id,
            "version": pub_ctx.next_version,
            "roster_sha256": parsed.roster_sha256,
            "address_keys_sha256": parsed.address_keys_sha256,
            "content_sha256": parsed.content_sha256,
            "address_mode_at_build": claimed.job_address_mode,
            "total_rows": parsed.total_rows,
            "valid_rows": parsed.valid_rows,
            "invalid_rows": parsed.invalid_rows,
            "unknown_npi_count": stats.unknown_npi_count,
            "member_count": stats.member_count,
            "type1_count": stats.type1_count,
            "type2_count": stats.type2_count,
            "location_count": stats.location_count,
            "geocoded_archive_count": stats.geocoded_archive_count,
            "geocoded_openaddresses_count": stats.geocoded_openaddresses_count,
            "reused_coord_count": stats.reused_coord_count,
            "skipped_po_box_count": parsed.skipped_po_box_count,
            "ungeocoded_count": parsed.unparseable_address_count + stats.ungeocoded_link_count,
            "diagnostics_json": json.dumps(pub_ctx.safe_version_diag),
            "actor_user_id": claimed.actor_user_id,
        },
    )


async def _bump_client_state_on_publish(conn: Any, owner_client_id: str) -> tuple[int, int]:
    await conn.execute(
        text("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": f"{_CLIENT_LOCK_PREFIX}{owner_client_id}"},
    )
    state_meta = row_mapping(
        (
            await conn.execute(
                text(
                    f"""
                    INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state (
                        owner_client_id, revision, active_count, updated_at
                    )
                    VALUES (
                        :owner_client_id, 1,
                        (
                            SELECT COUNT(*)::integer FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                             WHERE owner_client_id = :owner_client_id AND NOT archived
                        ),
                        now()
                    )
                    ON CONFLICT (owner_client_id) DO UPDATE
                       SET revision = {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state.revision + 1,
                           active_count = (
                               SELECT COUNT(*)::integer FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                                WHERE owner_client_id = :owner_client_id AND NOT archived
                           ),
                           updated_at = now()
                    RETURNING revision, active_count
                    """
                ),
                {"owner_client_id": owner_client_id},
            )
        ).first()
    )
    return int(state_meta["revision"]), int(state_meta["active_count"])


async def _mark_job_published(conn: Any, pub_ctx: _PublishVersionContext) -> None:
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = 'published',
                   result_version = :next_version,
                   csv_gzip = NULL,
                   error_code = NULL,
                   error_message = NULL,
                   progress_json = CAST(:progress AS jsonb),
                   diagnostics_json = CAST(:diagnostics AS jsonb),
                   updated_at = clock_timestamp()
             WHERE job_id = CAST(:job_id AS uuid)
               AND lease_id = CAST(:lease_id AS uuid)
            """
        ),
        {
            "job_id": pub_ctx.claimed.job_id,
            "lease_id": pub_ctx.claimed.lease_id,
            "next_version": pub_ctx.next_version,
            "progress": json.dumps(
                {
                    "phase": "published",
                    "total_rows": pub_ctx.parsed.total_rows,
                    "valid_rows": pub_ctx.parsed.valid_rows,
                }
            ),
            "diagnostics": json.dumps(_strip_nul_json(pub_ctx.full_diag)),
        },
    )


async def _commit_published_version(conn: Any, pub_ctx: _PublishVersionContext) -> tuple[int, int]:
    claimed = pub_ctx.claimed
    if pub_ctx.old_previous is not None and pub_ctx.old_previous != pub_ctx.old_active:
        await conn.execute(
            text(
                f"UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_version "
                "SET deactivated_at = COALESCE(deactivated_at, clock_timestamp()) "
                "WHERE network_id = :network_id AND version = :old_previous"
            ),
            {"network_id": claimed.network_id, "old_previous": pub_ctx.old_previous},
        )
    await _insert_version_snapshot_row(conn, pub_ctx)
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network
               SET previous_version = active_version,
                   previous_address_mode = CASE WHEN active_version IS NOT NULL THEN address_mode ELSE NULL END,
                   active_version = :next_version,
                   address_mode = :job_address_mode,
                   mutation_revision = mutation_revision + 1,
                   updated_at = now()
             WHERE network_id = :network_id
            """
        ),
        {
            "network_id": claimed.network_id,
            "next_version": pub_ctx.next_version,
            "job_address_mode": claimed.job_address_mode,
        },
    )
    committed_rev, committed_active = await _bump_client_state_on_publish(conn, claimed.owner_client_id)
    await _mark_job_published(conn, pub_ctx)
    return committed_rev, committed_active


async def _abort_conflicted_publication(
    conn: Any,
    *,
    claimed: _ClaimedImportJob,
    next_version: int,
    conflict_reason: str,
    full_diag: dict[str, Any],
) -> None:
    await _delete_unreferenced_version_rows(conn, claimed.network_id, next_version)
    if conflict_reason == "lease_lost":
        # Never overwrite status or clear csv_gzip after another worker took over this job.
        return None
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = 'failed',
                   csv_gzip = NULL,
                   error_code = :error_code,
                   error_message = :error_message,
                   progress_json = CAST(:progress AS jsonb),
                   diagnostics_json = CAST(:diagnostics AS jsonb),
                   updated_at = clock_timestamp()
             WHERE job_id = CAST(:job_id AS uuid)
               AND lease_id = CAST(:lease_id AS uuid)
            """
        ),
        {
            "job_id": claimed.job_id,
            "lease_id": claimed.lease_id,
            "error_code": _strip_nul_text(conflict_reason),
            "error_message": _strip_nul_text(f"Publication aborted due to {conflict_reason}"),
            "progress": json.dumps({"phase": "failed", "error_code": _strip_nul_text(conflict_reason)}),
            "diagnostics": json.dumps(_strip_nul_json(full_diag)),
        },
    )
    return None


async def _stage_validate_and_publish(
    engine: Any,
    claimed: _ClaimedImportJob,
    next_version: int,
    parsed: ParsedCustomNetworkCSV,
) -> tuple[str | None, int | None, int | None]:
    schema_name = mrf_schema()
    async with engine.begin() as conn:
        await stage_and_geocode_temp_tables(
            conn,
            network_id=claimed.network_id,
            baseline_active_version=claimed.baseline_active_version,
            parsed=parsed,
            schema_name=schema_name,
        )
        stats = await materialize_and_validate_version(
            conn,
            network_id=claimed.network_id,
            version=next_version,
            expected_member_count=len(parsed.members),
            schema_name=schema_name,
        )
        total_ungeocoded = parsed.unparseable_address_count + stats.ungeocoded_link_count
        full_diag = _build_diagnostics_payload(
            parsed=parsed,
            stats=stats,
            ungeocoded_count=total_ungeocoded,
            extra_entries=stats.ungeocoded_items,
            include_items=True,
        )
        safe_diag = _build_diagnostics_payload(
            parsed=parsed, stats=stats, ungeocoded_count=total_ungeocoded, include_items=False
        )
        conflict_reason, old_active, old_previous = await _detect_publication_conflict(conn, claimed, next_version)
        if conflict_reason is not None:
            await _abort_conflicted_publication(
                conn, claimed=claimed, next_version=next_version, conflict_reason=conflict_reason, full_diag=full_diag
            )
            return conflict_reason, None, None
        pub_ctx = _PublishVersionContext(
            claimed=claimed,
            next_version=next_version,
            parsed=parsed,
            stats=stats,
            full_diag=full_diag,
            safe_version_diag=safe_diag,
            old_active=old_active,
            old_previous=old_previous,
        )
        committed_rev, committed_active = await _commit_published_version(conn, pub_ctx)
        return None, committed_rev, committed_active


async def _parse_claimed_csv(
    engine: Any,
    claimed: _ClaimedImportJob,
) -> tuple[ParsedCustomNetworkCSV | None, dict[str, Any] | None]:
    try:
        parsed = await asyncio.to_thread(parse_custom_network_csv, claimed.csv_gzip, max_rows=MAX_CUSTOM_NETWORK_ROWS)
    except CustomNetworkCSVParseError as exc:
        failure = await _fail_job(
            engine,
            job_id=claimed.job_id,
            lease_id=claimed.lease_id,
            error_code=exc.code,
            error_message=exc.message,
            diagnostics=_build_diagnostics_payload(parsed=None),
        )
        return None, failure
    if len(parsed.members) == 0:
        failure = await _fail_job(
            engine,
            job_id=claimed.job_id,
            lease_id=claimed.lease_id,
            error_code="no_valid_rows",
            error_message="CSV contained zero valid NPI rows",
            diagnostics=_build_diagnostics_payload(parsed=parsed, ungeocoded_count=parsed.unparseable_address_count),
        )
        return None, failure
    return parsed, None


async def _run_post_publish_hooks(
    engine: Any,
    claimed: _ClaimedImportJob,
    committed_rev: int | None,
    committed_active: int | None,
    publisher: Callable[[str, int, int], Awaitable[Any]],
) -> None:
    if committed_rev is not None and committed_active is not None:
        await publisher(claimed.owner_client_id, committed_rev, committed_active)
    try:
        await prune_expired_custom_network_versions(engine, claimed.network_id, grace_seconds=PRUNE_GRACE_SECONDS)
    except Exception as prune_exc:
        logger.warning(
            "Post-commit custom network version prune failed (network_id=%s): %s", claimed.network_id, prune_exc
        )


async def _resolve_worker_engine(db_handle: Any) -> Any:
    target_db = db_handle if db_handle is not None else default_db
    if hasattr(target_db, "connect"):
        await target_db.connect()
    engine = getattr(target_db, "engine", target_db)
    if engine is None:
        raise RuntimeError("Database engine is unavailable for custom network import worker")
    return engine


async def _execute_claimed_import_job(
    engine: Any,
    claimed: _ClaimedImportJob,
    publisher: Callable[[str, int, int], Awaitable[Any]],
    cleanup_targets: list[tuple[int, int]],
) -> dict[str, Any]:
    parsed, parse_failure = await _parse_claimed_csv(engine, claimed)
    if parse_failure is not None or parsed is None:
        return parse_failure or {"job_id": claimed.job_id, "status": "failed"}
    noop_outcome = await _try_noop_unchanged(engine, claimed, parsed)
    if noop_outcome is not None:
        return noop_outcome
    next_version, alloc_failure = await _allocate_next_version(engine, claimed, parsed)
    if alloc_failure is not None or next_version is None:
        return alloc_failure or {"job_id": claimed.job_id, "status": "failed"}
    cleanup_targets.append((claimed.network_id, next_version))

    conflict_reason, committed_rev, committed_active = await _stage_validate_and_publish(
        engine, claimed, next_version, parsed
    )
    if conflict_reason is not None:
        return {
            "job_id": claimed.job_id,
            "network_id": claimed.network_id,
            "status": "failed",
            "error_code": conflict_reason,
        }
    cleanup_targets.clear()
    await _run_post_publish_hooks(engine, claimed, committed_rev, committed_active, publisher)
    return {
        "job_id": claimed.job_id,
        "network_id": claimed.network_id,
        "status": "published",
        "result_version": next_version,
        "client_revision": committed_rev,
        "active_count": committed_active,
    }


async def process_custom_network_import_job(
    job_id: str,
    *,
    db_handle: Any = None,
    redis_publisher: Callable[[str, int, int], Awaitable[Any]] | None = None,
) -> dict[str, Any]:
    """Execute one staged custom network CSV import job end-to-end."""
    publisher = redis_publisher if redis_publisher is not None else publish_client_custom_network_revision
    engine = await _resolve_worker_engine(db_handle)
    normalized_job_id = str(uuid.UUID(str(job_id).strip()))
    lease_id = str(uuid.uuid4())
    claimed, early_outcome = await _claim_import_job(engine, normalized_job_id, lease_id)
    if early_outcome is not None or claimed is None:
        return early_outcome or {"job_id": normalized_job_id, "status": "not_found"}

    cleanup_targets: list[tuple[int, int]] = []
    try:
        return await _execute_claimed_import_job(engine, claimed, publisher, cleanup_targets)
    except asyncio.CancelledError:
        cleanup_target = cleanup_targets[-1] if cleanup_targets else None
        try:
            await asyncio.shield(
                _release_cancelled_job(
                    engine, job_id=normalized_job_id, lease_id=lease_id, cleanup_target=cleanup_target
                )
            )
        except Exception as release_exc:
            logger.warning("Failed to release cancelled custom network job %s: %s", normalized_job_id, release_exc)
        raise
    except Exception as exc:
        logger.exception("Custom network import job %s failed unexpectedly", normalized_job_id)
        return await _fail_job(
            engine,
            job_id=normalized_job_id,
            lease_id=lease_id,
            error_code="internal_worker_error",
            error_message=str(exc) or exc.__class__.__name__,
            cleanup_target=cleanup_targets[-1] if cleanup_targets else None,
        )


async def run_custom_network_csv_job(
    ctx: dict[str, Any],
    run_id: Any = None,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """ARQ control entrypoint for `CustomNetworkCSV` worker jobs."""
    if isinstance(run_id, dict) and params is None:
        task_map = run_id
        resolved_job_id = task_map.get("job_id") or task_map.get("run_id")
    else:
        resolved_job_id = (params or {}).get("job_id") or run_id
    if not resolved_job_id:
        raise ValueError("job_id is required for custom-network-csv worker execution")
    outcome = await process_custom_network_import_job(str(resolved_job_id))
    status_text = str(outcome.get("status") or "")
    if status_text in {"failed", "not_found"}:
        error_code = str(outcome.get("error_code") or status_text)
        raise RuntimeError(f"custom_network_import_failed:{error_code}")
    return outcome


__all__ = [
    "COPY_BATCH_SIZE",
    "GEO_DISPERSION_MAX_DEGREES",
    "JOB_LEASE_SECONDS",
    "PRUNE_GRACE_SECONDS",
    "process_custom_network_import_job",
    "prune_expired_custom_network_versions",
    "run_custom_network_csv_job",
]
