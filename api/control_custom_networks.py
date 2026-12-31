# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Authenticated control-plane endpoints for client-managed custom networks."""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import hashlib
import json
import logging
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from arq import create_pool
from sanic import response
from sanic.exceptions import BadRequest, PayloadTooLarge, SanicException
from sanic.response import HTTPResponse
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from api.control_auth import require_control_auth
from api.control_workers import ensure_worker
from api.custom_network_worker_recovery import maybe_ensure_worker_for_queued_jobs
from db.connection import db
from process.custom_network_cache import publish_client_custom_network_revision
from process.custom_network_schema import (
    CUSTOM_NETWORK_EXAMPLE_CSV,
    CUSTOM_NETWORK_ID_MAX,
    CUSTOM_NETWORK_ID_MIN,
    CUSTOM_NETWORK_SCHEMA,
    MAX_CANONICAL_NETWORK_IDS,
    MAX_CUSTOM_NETWORK_UPLOAD_BYTES,
    MAX_CUSTOM_NETWORKS_PER_CLIENT,
    VALID_ADDRESS_MODES,
)
from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

_NO_STORE_HEADERS = {"Cache-Control": "private, no-store"}
_CLIENT_LOCK_PREFIX = "custom-network-client:v1:"
_MAX_ALIASES = 20
_MAX_ALIAS_LEN = 255
_MAX_IDEMPOTENCY_KEY_LEN = 128
_ALLOWED_UPLOAD_CONTENT_TYPES = frozenset(
    {
        "",
        "text/csv",
        "application/csv",
        "text/plain",
        "application/gzip",
        "application/x-gzip",
        "application/octet-stream",
    }
)


def _json_response(body_dict: dict[str, Any], *, status: int = 200) -> HTTPResponse:
    return response.json(body_dict, status=status, headers=_NO_STORE_HEADERS, default=str)


def _iso_utc(raw_timestamp: Any) -> str | None:
    if raw_timestamp is None:
        return None
    if isinstance(raw_timestamp, dt.datetime):
        if raw_timestamp.tzinfo is None:
            raw_timestamp = raw_timestamp.replace(tzinfo=dt.UTC)
        return raw_timestamp.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
    return str(raw_timestamp)


def _row_dict(db_row: Any) -> dict[str, Any]:
    if db_row is None:
        return {}
    mapping = getattr(db_row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(db_row, dict):
        return dict(db_row)
    return {}


def _bad_request(message: str) -> BadRequest:
    return BadRequest(message, headers=_NO_STORE_HEADERS)


def _payload_too_large(message: str) -> PayloadTooLarge:
    return PayloadTooLarge(message, headers=_NO_STORE_HEADERS)


def _http_error(message: str, *, status_code: int) -> SanicException:
    return SanicException(message, status_code=status_code, headers=_NO_STORE_HEADERS)


def _not_found_network_response() -> HTTPResponse:
    return _json_response({"error": "custom_network_not_found"}, status=404)


def _require_client_id(raw: Any) -> str:
    if not isinstance(raw, str):
        raise _bad_request("client_id is required")
    cleaned = raw.strip()
    if not (1 <= len(cleaned) <= 64) or "\x00" in cleaned:
        raise _bad_request("client_id must be 1 to 64 non-empty characters")
    return cleaned


def _has_control_chars(text_val: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in text_val)


def _validate_display_name(raw: Any) -> str:
    if not isinstance(raw, str):
        raise _bad_request("display_name is required")
    if _has_control_chars(raw):
        raise _bad_request("display_name must not contain control characters")
    cleaned = raw.strip()
    if not (1 <= len(cleaned) <= 255):
        raise _bad_request("display_name must be 1 to 255 non-empty characters")
    return cleaned


def _validate_aliases(raw: Any) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise _bad_request("aliases must be a list of strings")
    if len(raw) > _MAX_ALIASES:
        raise _bad_request(f"aliases may contain at most {_MAX_ALIASES} items")
    normalized_aliases: list[str] = []
    seen_aliases: set[str] = set()
    for alias_entry in raw:
        if not isinstance(alias_entry, str):
            raise _bad_request("aliases items must be strings")
        if _has_control_chars(alias_entry):
            raise _bad_request("aliases items must not contain control characters")
        cleaned = alias_entry.strip()
        if not cleaned or len(cleaned) > _MAX_ALIAS_LEN:
            raise _bad_request(f"each alias must be 1 to {_MAX_ALIAS_LEN} characters")
        if cleaned not in seen_aliases:
            seen_aliases.add(cleaned)
            normalized_aliases.append(cleaned)
    return normalized_aliases


def _validate_address_mode(raw: Any, *, default: str | None = "db_plus_csv") -> str:
    if raw is None:
        if default is None:
            raise _bad_request("address_mode is required")
        return default
    if not isinstance(raw, str):
        raise _bad_request("address_mode must be 'db_plus_csv' or 'csv_only'")
    cleaned = raw.strip()
    if cleaned not in VALID_ADDRESS_MODES:
        raise _bad_request("address_mode must be 'db_plus_csv' or 'csv_only'")
    return cleaned


def _validate_actor_user_id(raw: Any) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise _bad_request("actor_user_id must be a string")
    cleaned = raw.strip()
    if not cleaned:
        return None
    if len(cleaned) > 128 or "\x00" in cleaned:
        raise _bad_request("actor_user_id is invalid")
    return cleaned


def _validate_idempotency_key(raw: Any) -> str | None:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    if len(cleaned) > _MAX_IDEMPOTENCY_KEY_LEN or "\x00" in cleaned:
        raise _bad_request(f"idempotency_key must be at most {_MAX_IDEMPOTENCY_KEY_LEN} characters")
    return cleaned


def _is_truthy_query_flag(raw: Any, *, default: bool = False) -> bool:
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _parse_int_arg(raw: Any, *, name: str, default: int, minimum: int, maximum: int) -> int:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        parsed_val = int(str(raw).strip())
    except ValueError as exc:
        raise _bad_request(f"{name} must be an integer") from exc
    if not (minimum <= parsed_val <= maximum):
        raise _bad_request(f"{name} must be between {minimum} and {maximum}")
    return parsed_val


def _parse_custom_network_id(network_id: int) -> int | None:
    parsed_id = int(network_id)
    if not (CUSTOM_NETWORK_ID_MIN <= parsed_id <= CUSTOM_NETWORK_ID_MAX):
        return None
    return parsed_id


def _format_version_summary(version_meta: dict[str, Any] | None) -> dict[str, Any] | None:
    if not version_meta:
        return None
    return {
        "version": int(version_meta["version"]),
        "roster_sha256": str(version_meta["roster_sha256"]),
        "address_keys_sha256": str(version_meta["address_keys_sha256"]),
        "content_sha256": str(version_meta["content_sha256"]),
        "address_mode_at_build": str(version_meta["address_mode_at_build"]),
        "total_rows": int(version_meta["total_rows"]),
        "valid_rows": int(version_meta["valid_rows"]),
        "invalid_rows": int(version_meta["invalid_rows"]),
        "unknown_npi_count": int(version_meta["unknown_npi_count"]),
        "member_count": int(version_meta["member_count"]),
        "type1_count": int(version_meta["type1_count"]),
        "type2_count": int(version_meta["type2_count"]),
        "location_count": int(version_meta["location_count"]),
        "geocoded_archive_count": int(version_meta["geocoded_archive_count"]),
        "geocoded_openaddresses_count": int(version_meta["geocoded_openaddresses_count"]),
        "reused_coord_count": int(version_meta["reused_coord_count"]),
        "skipped_po_box_count": int(version_meta["skipped_po_box_count"]),
        "ungeocoded_count": int(version_meta["ungeocoded_count"]),
        "actor_user_id": version_meta.get("actor_user_id"),
        "created_at": _iso_utc(version_meta.get("created_at")),
    }


def _extract_job_diagnostics_summary(diag_dict: dict[str, Any]) -> dict[str, int]:
    return {
        "total_rows": int(diag_dict.get("total_rows") or 0),
        "valid_rows": int(diag_dict.get("valid_rows") or 0),
        "invalid_rows": int(diag_dict.get("invalid_rows") or 0),
        "unknown_npi_count": int(diag_dict.get("unknown_npi_count") or 0),
        "member_count": int(diag_dict.get("member_count") or 0),
        "type1_count": int(diag_dict.get("type1_count") or 0),
        "type2_count": int(diag_dict.get("type2_count") or 0),
        "location_count": int(diag_dict.get("location_count") or 0),
        "geocoded_archive_count": int(diag_dict.get("geocoded_archive_count") or 0),
        "geocoded_openaddresses_count": int(diag_dict.get("geocoded_openaddresses_count") or 0),
        "reused_coord_count": int(diag_dict.get("reused_coord_count") or 0),
        "skipped_po_box_count": int(diag_dict.get("skipped_po_box_count") or 0),
        "ungeocoded_count": int(diag_dict.get("ungeocoded_count") or 0),
    }


def _format_job_response(
    job_meta: dict[str, Any],
    *,
    diag_offset: int = 0,
    diag_limit: int = 50,
) -> dict[str, Any]:
    """Serialize one staged custom network import job with paginated diagnostics."""
    raw_diag = job_meta.get("diagnostics_json")
    if isinstance(raw_diag, str):
        raw_diag = json.loads(raw_diag)
    diag_dict = dict(raw_diag) if isinstance(raw_diag, dict) else {}
    raw_items = diag_dict.get("items")
    all_entries: list[Any] = raw_items if isinstance(raw_items, list) else []
    page_entries = all_entries[diag_offset : diag_offset + diag_limit]

    raw_progress = job_meta.get("progress_json")
    if isinstance(raw_progress, str):
        raw_progress = json.loads(raw_progress)
    progress_dict = dict(raw_progress) if isinstance(raw_progress, dict) else {}

    return {
        "job_id": str(job_meta["job_id"]),
        "network_id": int(job_meta["network_id"]),
        "owner_client_id": str(job_meta["owner_client_id"]),
        "address_mode": str(job_meta["address_mode"]),
        "status": str(job_meta["status"]),
        "csv_sha256": str(job_meta["csv_sha256"]),
        "csv_bytes": int(job_meta["csv_bytes"]),
        "result_version": int(job_meta["result_version"]) if job_meta.get("result_version") is not None else None,
        "error_code": job_meta.get("error_code"),
        "error_message": job_meta.get("error_message"),
        "progress": progress_dict,
        "diagnostics": _extract_job_diagnostics_summary(diag_dict),
        "diagnostics_page": {
            "items": page_entries,
            "total": len(all_entries),
            "offset": diag_offset,
            "limit": diag_limit,
            "has_more": (diag_offset + len(page_entries)) < len(all_entries),
        },
        "created_at": _iso_utc(job_meta.get("created_at")),
        "updated_at": _iso_utc(job_meta.get("updated_at")),
    }


def _format_network_response(
    net_meta: dict[str, Any],
    *,
    client_revision: int,
    active_version_summary: dict[str, Any] | None = None,
    previous_version_summary: dict[str, Any] | None = None,
    latest_job: dict[str, Any] | None = None,
) -> dict[str, Any]:
    is_archived = bool(net_meta["archived"])
    active_version = int(net_meta["active_version"]) if net_meta.get("active_version") is not None else None
    previous_version = int(net_meta["previous_version"]) if net_meta.get("previous_version") is not None else None
    status = "archived" if is_archived else ("empty" if active_version is None else "active")
    raw_aliases = net_meta.get("aliases")
    if isinstance(raw_aliases, str):
        raw_aliases = json.loads(raw_aliases)
    aliases = list(raw_aliases) if isinstance(raw_aliases, list) else []

    return {
        "network_id": int(net_meta["network_id"]),
        "owner_client_id": str(net_meta["owner_client_id"]),
        "display_name": str(net_meta["display_name"]),
        "aliases": aliases,
        "address_mode": str(net_meta["address_mode"]),
        "status": status,
        "active_version": active_version,
        "previous_version": previous_version,
        "can_rollback": bool(not is_archived and previous_version is not None),
        "archived": is_archived,
        "client_revision": int(client_revision),
        "member_count": int(active_version_summary["member_count"]) if active_version_summary else 0,
        "location_count": int(active_version_summary["location_count"]) if active_version_summary else 0,
        "active_version_summary": active_version_summary,
        "previous_version_summary": previous_version_summary,
        "latest_job": latest_job,
        "created_at": _iso_utc(net_meta.get("created_at")),
        "updated_at": _iso_utc(net_meta.get("updated_at")),
    }


def _format_enriched_network(
    net_meta: dict[str, Any],
    *,
    client_revision: int,
    versions_by_key: dict[tuple[int, int], dict[str, Any]],
    latest_job_by_net: dict[int, dict[str, Any]],
) -> dict[str, Any]:
    nid = int(net_meta["network_id"])
    active_ver = int(net_meta["active_version"]) if net_meta.get("active_version") is not None else None
    prev_ver = int(net_meta["previous_version"]) if net_meta.get("previous_version") is not None else None
    return _format_network_response(
        net_meta,
        client_revision=client_revision,
        active_version_summary=versions_by_key.get((nid, active_ver)) if active_ver is not None else None,
        previous_version_summary=versions_by_key.get((nid, prev_ver)) if prev_ver is not None else None,
        latest_job=latest_job_by_net.get(nid),
    )


async def _get_engine():
    if hasattr(db, "connect"):
        await db.connect()
    engine = getattr(db, "engine", None)
    if engine is None:
        raise _http_error("database engine unavailable", status_code=503)
    return engine


@asynccontextmanager
async def _repeatable_read_conn(engine: Any):
    async with engine.begin() as conn:
        await conn.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        yield conn


async def _bump_client_state(conn: Any, owner_client_id: str) -> tuple[int, int]:
    await conn.execute(
        text("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": f"{_CLIENT_LOCK_PREFIX}{owner_client_id}"},
    )
    state_meta = _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state (
                        owner_client_id, revision, active_count, updated_at
                    )
                    VALUES (
                        :owner_client_id,
                        1,
                        (
                            SELECT COUNT(*)::integer
                              FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                             WHERE owner_client_id = :owner_client_id
                               AND NOT archived
                        ),
                        now()
                    )
                    ON CONFLICT (owner_client_id) DO UPDATE
                       SET revision = {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state.revision + 1,
                           active_count = (
                               SELECT COUNT(*)::integer
                                 FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                                WHERE owner_client_id = :owner_client_id
                                  AND NOT archived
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


async def _load_client_state(conn: Any, owner_client_id: str) -> tuple[int, int]:
    state_meta = _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT revision, active_count
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_client_state
                     WHERE owner_client_id = :owner_client_id
                    """
                ),
                {"owner_client_id": owner_client_id},
            )
        ).first()
    )
    if not state_meta:
        return 0, 0
    return int(state_meta["revision"]), int(state_meta["active_count"])


async def _load_network_enrichment(
    conn: Any,
    network_metas: list[dict[str, Any]],
) -> tuple[dict[tuple[int, int], dict[str, Any]], dict[int, dict[str, Any]]]:
    if not network_metas:
        return {}, {}
    net_ids = [int(meta["network_id"]) for meta in network_metas]
    version_entries = (
        await conn.execute(
            text(
                f"""
                SELECT network_id, version, roster_sha256, address_keys_sha256, content_sha256,
                       address_mode_at_build, total_rows, valid_rows, invalid_rows,
                       unknown_npi_count, member_count, type1_count, type2_count,
                       location_count, geocoded_archive_count, geocoded_openaddresses_count,
                       reused_coord_count, skipped_po_box_count, ungeocoded_count,
                       actor_user_id, created_at
                  FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version
                 WHERE network_id = ANY(CAST(:net_ids AS integer[]))
                """
            ),
            {"net_ids": net_ids},
        )
    ).all()
    versions_by_key: dict[tuple[int, int], dict[str, Any]] = {}
    for version_entry in version_entries:
        version_dict = _row_dict(version_entry)
        versions_by_key[(int(version_dict["network_id"]), int(version_dict["version"]))] = (
            _format_version_summary(version_dict) or {}
        )

    job_entries = (
        await conn.execute(
            text(
                f"""
                SELECT DISTINCT ON (network_id)
                       job_id, network_id, owner_client_id, address_mode, status,
                       csv_sha256, csv_bytes, result_version, error_code, error_message,
                       progress_json, diagnostics_json, created_at, updated_at
                  FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                 WHERE network_id = ANY(CAST(:net_ids AS integer[]))
                 ORDER BY network_id, created_at DESC
                """
            ),
            {"net_ids": net_ids},
        )
    ).all()
    latest_job_by_net: dict[int, dict[str, Any]] = {}
    for job_entry in job_entries:
        job_dict = _row_dict(job_entry)
        latest_job_by_net[int(job_dict["network_id"])] = _format_job_response(job_dict, diag_offset=0, diag_limit=10)
    return versions_by_key, latest_job_by_net


async def _enqueue_custom_network_csv_job(
    job_id: str,
    network_id: int,
    owner_client_id: str,
    *,
    is_reenqueue: bool = False,
) -> None:
    """Enqueue the staged job onto `arq:CustomNetworkCSV` and best-effort trigger worker ensure."""
    arq_job_id = (
        f"custom_network_csv:{job_id}:retry:{uuid.uuid4().hex[:8]}" if is_reenqueue else f"custom_network_csv:{job_id}"
    )
    pool = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    try:
        await pool.enqueue_job(
            "run_custom_network_csv_job",
            job_id,
            {
                "job_id": job_id,
                "network_id": network_id,
                "owner_client_id": owner_client_id,
            },
            _queue_name="arq:CustomNetworkCSV",
            _job_id=arq_job_id,
        )
    finally:
        try:
            await pool.aclose()
        except Exception as close_exc:
            logger.warning(
                "Best-effort Redis pool close failed for custom network job %s: %s",
                job_id,
                close_exc,
            )

    try:
        await asyncio.to_thread(
            ensure_worker,
            {"importer": "custom-network-csv", "queue": "arq:CustomNetworkCSV"},
        )
    except Exception as exc:
        logger.warning("Best-effort ensure_worker for custom-network-csv failed: %s", exc)


async def _read_bounded_upload_body(request) -> bytes:
    """Read raw streaming CSV or CSV.GZ request body up to MAX_CUSTOM_NETWORK_UPLOAD_BYTES."""
    stream = getattr(request, "stream", None)
    if stream is not None:
        try:
            stream.request_max_size = MAX_CUSTOM_NETWORK_UPLOAD_BYTES
        except Exception:
            logger.debug("Request stream does not support request_max_size override.")
        chunks: list[bytes] = []
        total = 0
        async for chunk in stream:
            if not chunk:
                continue
            total += len(chunk)
            if total > MAX_CUSTOM_NETWORK_UPLOAD_BYTES:
                raise _payload_too_large(f"upload body exceeds maximum of {MAX_CUSTOM_NETWORK_UPLOAD_BYTES} bytes")
            chunks.append(chunk)
        return b"".join(chunks)

    raw_body = bytes(getattr(request, "body", b"") or b"")
    if len(raw_body) > MAX_CUSTOM_NETWORK_UPLOAD_BYTES:
        raise _payload_too_large(f"upload body exceeds maximum of {MAX_CUSTOM_NETWORK_UPLOAD_BYTES} bytes")
    return raw_body


def _parse_authorize_network_ids(raw_ids: Any) -> list[int]:
    if not isinstance(raw_ids, list) or not (1 <= len(raw_ids) <= MAX_CANONICAL_NETWORK_IDS):
        raise _bad_request(f"network_ids must be a list of 1 to {MAX_CANONICAL_NETWORK_IDS} custom IDs")
    parsed_ids: list[int] = []
    for raw_id in raw_ids:
        if isinstance(raw_id, bool) or not isinstance(raw_id, int):
            raise _bad_request("network_ids must contain integer custom network IDs")
        if not (CUSTOM_NETWORK_ID_MIN <= raw_id <= CUSTOM_NETWORK_ID_MAX):
            raise _bad_request(f"network_ids must be in custom range {CUSTOM_NETWORK_ID_MIN}..{CUSTOM_NETWORK_ID_MAX}")
        parsed_ids.append(raw_id)
    return sorted(set(parsed_ids))


async def _find_existing_idempotent_job(conn: Any, nid: int, idempotency_key: str) -> dict[str, Any]:
    return _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT job_id, network_id, owner_client_id, address_mode, status,
                           csv_sha256, csv_bytes, lease_expires_at,
                           (
                               status = 'queued'
                               OR (
                                   status = 'running'
                                   AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
                               )
                           ) AS is_reenqueueable,
                           result_version, error_code, error_message,
                           progress_json, diagnostics_json, created_at, updated_at
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                     WHERE network_id = :network_id AND idempotency_key = :idempotency_key
                    """
                ),
                {"network_id": nid, "idempotency_key": idempotency_key},
            )
        ).first()
    )


def _should_reenqueue_existing_job(existing_job: dict[str, Any]) -> bool:
    if "is_reenqueueable" in existing_job:
        return bool(existing_job["is_reenqueueable"])
    status_text = str(existing_job.get("status") or "")
    if status_text == "queued":
        return True
    if status_text == "running":
        lease_expires = existing_job.get("lease_expires_at")
        return lease_expires is None or lease_expires <= dt.datetime.now(dt.UTC)
    return False


@dataclass(frozen=True, slots=True)
class _ImportJobStageSpec:
    nid: int
    client_id: str
    effective_mode: str
    csv_gzip: bytes
    csv_sha256: str
    csv_bytes: int
    idempotency_key: str | None
    actor_user_id: str | None


async def _insert_import_job_row(conn: Any, spec: _ImportJobStageSpec) -> dict[str, Any]:
    return _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job (
                        job_id, network_id, owner_client_id, address_mode, status,
                        csv_gzip, csv_sha256, csv_bytes, idempotency_key,
                        progress_json, diagnostics_json, actor_user_id
                    )
                    VALUES (
                        CAST(:job_id AS uuid), :network_id, :owner_client_id, :address_mode,
                        'queued', :csv_gzip, :csv_sha256, :csv_bytes, :idempotency_key,
                        CAST(:progress_json AS jsonb), CAST(:diagnostics_json AS jsonb),
                        :actor_user_id
                    )
                    RETURNING job_id, network_id, owner_client_id, address_mode, status,
                              csv_sha256, csv_bytes, result_version, error_code, error_message,
                              progress_json, diagnostics_json, created_at, updated_at
                    """
                ),
                {
                    "job_id": str(uuid.uuid4()),
                    "network_id": spec.nid,
                    "owner_client_id": spec.client_id,
                    "address_mode": spec.effective_mode,
                    "csv_gzip": spec.csv_gzip,
                    "csv_sha256": spec.csv_sha256,
                    "csv_bytes": spec.csv_bytes,
                    "idempotency_key": spec.idempotency_key,
                    "progress_json": json.dumps({"phase": "queued"}),
                    "diagnostics_json": json.dumps({}),
                    "actor_user_id": spec.actor_user_id,
                },
            )
        ).first()
    )


async def _stage_import_job_row(conn: Any, spec: _ImportJobStageSpec) -> tuple[dict[str, Any], bool, bool]:
    if spec.idempotency_key is not None:
        existing_job = await _find_existing_idempotent_job(conn, spec.nid, spec.idempotency_key)
        if existing_job:
            return existing_job, False, _should_reenqueue_existing_job(existing_job)
    try:
        async with conn.begin_nested():
            return await _insert_import_job_row(conn, spec), True, True
    except IntegrityError:
        if spec.idempotency_key is None:
            raise
        existing_job = await _find_existing_idempotent_job(conn, spec.nid, spec.idempotency_key)
        if not existing_job:
            raise
        return existing_job, False, _should_reenqueue_existing_job(existing_job)


async def _mark_enqueue_failure(engine: Any, job_id: str, exc: Exception) -> None:
    clean_error = str(exc).replace("\x00", "")[:512] or "failed to enqueue import job"
    async with engine.begin() as conn:
        await conn.execute(
            text(
                f"""
                UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                   SET status = 'failed',
                       csv_gzip = NULL,
                       error_code = 'enqueue_failed',
                       error_message = :error_message,
                       progress_json = CAST(:progress AS jsonb),
                       updated_at = clock_timestamp()
                 WHERE job_id = CAST(:job_id AS uuid)
                   AND status = 'queued'
                """
            ),
            {
                "job_id": job_id,
                "error_message": clean_error,
                "progress": json.dumps({"phase": "failed", "error_code": "enqueue_failed"}),
            },
        )


async def control_custom_network_example_csv(request) -> HTTPResponse:
    """Return the synthetic example CSV with canonical column headers."""
    require_control_auth(request)
    return response.raw(
        CUSTOM_NETWORK_EXAMPLE_CSV.encode("utf-8"),
        status=200,
        content_type="text/csv; charset=utf-8",
        headers={
            **_NO_STORE_HEADERS,
            "Content-Disposition": 'attachment; filename="custom-network-example.csv"',
        },
    )


async def control_custom_network_authorize(request) -> HTTPResponse:
    """Authorize a bounded set of custom network IDs for one owning client."""
    require_control_auth(request)
    body_map = request.json if isinstance(request.json, dict) else {}
    client_id = _require_client_id(body_map.get("client_id"))
    unique_ids = _parse_authorize_network_ids(body_map.get("network_ids"))

    engine = await _get_engine()
    async with _repeatable_read_conn(engine) as conn:
        client_rev, active_count = await _load_client_state(conn, client_id)
        authorized_entries = (
            await conn.execute(
                text(
                    f"""
                    SELECT n.network_id, n.owner_client_id, n.display_name, n.address_mode,
                           n.active_version, n.archived,
                           COALESCE(v.member_count, 0)::integer AS member_count,
                           COALESCE(v.location_count, 0)::integer AS location_count
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network AS n
                      LEFT JOIN {CUSTOM_NETWORK_SCHEMA}.custom_network_version AS v
                        ON v.network_id = n.network_id AND v.version = n.active_version
                     WHERE n.network_id = ANY(CAST(:net_ids AS integer[]))
                       AND n.owner_client_id = :client_id
                       AND NOT n.archived
                     ORDER BY n.network_id ASC
                    """
                ),
                {"net_ids": unique_ids, "client_id": client_id},
            )
        ).all()

    if len(authorized_entries) != len(unique_ids):
        return _not_found_network_response()

    networks = []
    for entry in authorized_entries:
        entry_dict = _row_dict(entry)
        active_ver = int(entry_dict["active_version"]) if entry_dict.get("active_version") is not None else 0
        networks.append(
            {
                "network_id": int(entry_dict["network_id"]),
                "owner_client_id": str(entry_dict["owner_client_id"]),
                "display_name": str(entry_dict["display_name"]),
                "address_mode": str(entry_dict["address_mode"]),
                "active_version": active_ver,
                "member_count": int(entry_dict["member_count"]) if active_ver > 0 else 0,
                "location_count": int(entry_dict["location_count"]) if active_ver > 0 else 0,
                "archived": False,
            }
        )
    return _json_response(
        {"client_id": client_id, "client_revision": client_rev, "active_count": active_count, "networks": networks},
        status=200,
    )


async def control_custom_network_client_state(request) -> HTTPResponse:
    """Return a client's authoritative custom network revision and active network list."""
    require_control_auth(request)
    client_id = _require_client_id(request.args.get("client_id"))

    engine = await _get_engine()
    async with _repeatable_read_conn(engine) as conn:
        client_rev, active_count = await _load_client_state(conn, client_id)
        active_entries = (
            await conn.execute(
                text(
                    f"""
                    SELECT network_id, active_version, address_mode, display_name
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE owner_client_id = :client_id AND NOT archived
                     ORDER BY network_id ASC
                    """
                ),
                {"client_id": client_id},
            )
        ).all()

    active_networks = []
    for entry in active_entries:
        entry_dict = _row_dict(entry)
        active_networks.append(
            {
                "network_id": int(entry_dict["network_id"]),
                "active_version": (
                    int(entry_dict["active_version"]) if entry_dict.get("active_version") is not None else 0
                ),
                "address_mode": str(entry_dict["address_mode"]),
                "display_name": str(entry_dict["display_name"]),
            }
        )
    return _json_response(
        {
            "client_id": client_id,
            "client_revision": client_rev,
            "active_count": active_count,
            "active_networks": active_networks,
        },
        status=200,
    )


async def _enforce_client_network_quota(conn: Any, client_id: str) -> None:
    await conn.execute(
        text("SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": f"{_CLIENT_LOCK_PREFIX}{client_id}"},
    )
    current_active = int(
        (
            await conn.execute(
                text(
                    f"SELECT COUNT(*)::integer FROM {CUSTOM_NETWORK_SCHEMA}.custom_network "
                    "WHERE owner_client_id = :client_id AND NOT archived"
                ),
                {"client_id": client_id},
            )
        ).scalar()
        or 0
    )
    if current_active >= MAX_CUSTOM_NETWORKS_PER_CLIENT:
        raise _http_error(
            f"client has reached the maximum of {MAX_CUSTOM_NETWORKS_PER_CLIENT} active custom networks",
            status_code=409,
        )


async def control_create_custom_network(request) -> HTTPResponse:
    """Create a new custom network head for an owning client."""
    require_control_auth(request)
    body_map = request.json if isinstance(request.json, dict) else {}
    client_id = _require_client_id(body_map.get("client_id"))
    display_name = _validate_display_name(body_map.get("display_name"))
    aliases = _validate_aliases(body_map.get("aliases"))
    address_mode = _validate_address_mode(body_map.get("address_mode"), default="db_plus_csv")
    actor_user_id = _validate_actor_user_id(body_map.get("actor_user_id"))

    engine = await _get_engine()
    async with engine.begin() as conn:
        await _enforce_client_network_quota(conn, client_id)
        inserted = _row_dict(
            (
                await conn.execute(
                    text(
                        f"""
                        INSERT INTO {CUSTOM_NETWORK_SCHEMA}.custom_network (
                            owner_client_id, display_name, aliases, address_mode, created_by
                        )
                        VALUES (:owner_client_id, :display_name, CAST(:aliases AS jsonb), :address_mode, :created_by)
                        RETURNING network_id, owner_client_id, display_name, aliases, address_mode,
                                  active_version, previous_version, previous_address_mode,
                                  archived, created_at, updated_at
                        """
                    ),
                    {
                        "owner_client_id": client_id,
                        "display_name": display_name,
                        "aliases": json.dumps(aliases),
                        "address_mode": address_mode,
                        "created_by": actor_user_id,
                    },
                )
            ).first()
        )
        client_rev, active_count = await _bump_client_state(conn, client_id)

    await publish_client_custom_network_revision(client_id, client_rev, active_count)
    return _json_response(_format_network_response(inserted, client_revision=client_rev), status=201)


async def control_list_custom_networks(request) -> HTTPResponse:
    """List custom networks owned by a client with version summaries and latest jobs."""
    require_control_auth(request)
    client_id = _require_client_id(request.args.get("client_id"))
    include_archived = _is_truthy_query_flag(request.args.get("include_archived"), default=False)

    engine = await _get_engine()
    async with _repeatable_read_conn(engine) as conn:
        client_rev, _active_count = await _load_client_state(conn, client_id)
        archived_filter = "" if include_archived else "AND NOT archived"
        network_entries = (
            await conn.execute(
                text(
                    f"""
                    SELECT network_id, owner_client_id, display_name, aliases, address_mode,
                           active_version, previous_version, previous_address_mode,
                           archived, created_at, updated_at
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE owner_client_id = :client_id {archived_filter}
                     ORDER BY network_id ASC
                    """
                ),
                {"client_id": client_id},
            )
        ).all()
        net_dicts = [_row_dict(entry) for entry in network_entries]
        versions_by_key, latest_job_by_net = await _load_network_enrichment(conn, net_dicts)

    network_responses = [
        _format_enriched_network(
            net_dict,
            client_revision=client_rev,
            versions_by_key=versions_by_key,
            latest_job_by_net=latest_job_by_net,
        )
        for net_dict in net_dicts
    ]
    return _json_response({"items": network_responses, "client_revision": client_rev}, status=200)


async def control_get_custom_network(request, network_id: int) -> HTTPResponse:
    """Fetch one owner-verified custom network with version summaries and latest job."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    client_id = _require_client_id(request.args.get("client_id"))

    engine = await _get_engine()
    async with _repeatable_read_conn(engine) as conn:
        net_meta = _row_dict(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT network_id, owner_client_id, display_name, aliases, address_mode,
                               active_version, previous_version, previous_address_mode,
                               archived, created_at, updated_at
                          FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                         WHERE network_id = :network_id AND owner_client_id = :client_id
                        """
                    ),
                    {"network_id": nid, "client_id": client_id},
                )
            ).first()
        )
        if not net_meta:
            return _not_found_network_response()
        client_rev, _ = await _load_client_state(conn, client_id)
        versions_by_key, latest_job_by_net = await _load_network_enrichment(conn, [net_meta])

    return _json_response(
        _format_enriched_network(
            net_meta,
            client_revision=client_rev,
            versions_by_key=versions_by_key,
            latest_job_by_net=latest_job_by_net,
        ),
        status=200,
    )


def _extract_patch_updates(body_map: dict[str, Any]) -> tuple[list[str], dict[str, Any]]:
    updates_by_col: dict[str, Any] = {}
    set_clauses: list[str] = []
    if "display_name" in body_map:
        updates_by_col["display_name"] = _validate_display_name(body_map.get("display_name"))
        set_clauses.append("display_name = :display_name")
    if "aliases" in body_map:
        updates_by_col["aliases"] = json.dumps(_validate_aliases(body_map.get("aliases")))
        set_clauses.append("aliases = CAST(:aliases AS jsonb)")
    if "address_mode" in body_map:
        updates_by_col["address_mode"] = _validate_address_mode(body_map.get("address_mode"), default=None)
        set_clauses.append("address_mode = :address_mode")
    if not set_clauses:
        raise _bad_request("at least one of display_name, aliases, or address_mode must be provided")
    return set_clauses, updates_by_col


async def control_patch_custom_network(request, network_id: int) -> HTTPResponse:
    """Atomically update custom network metadata or address_mode and advance client revision."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    body_map = request.json if isinstance(request.json, dict) else {}
    client_id = _require_client_id(body_map.get("client_id"))
    _validate_actor_user_id(body_map.get("actor_user_id"))
    set_clauses, updates_by_col = _extract_patch_updates(body_map)

    engine = await _get_engine()
    async with engine.begin() as conn:
        current = _row_dict(
            (
                await conn.execute(
                    text(
                        f"SELECT network_id, owner_client_id, archived FROM {CUSTOM_NETWORK_SCHEMA}.custom_network "
                        "WHERE network_id = :network_id AND owner_client_id = :client_id FOR UPDATE"
                    ),
                    {"network_id": nid, "client_id": client_id},
                )
            ).first()
        )
        if not current:
            return _not_found_network_response()
        if bool(current["archived"]):
            raise _http_error("cannot modify an archived custom network", status_code=409)
        updated = _row_dict(
            (
                await conn.execute(
                    text(
                        f"""
                        UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network
                           SET {", ".join(set_clauses)},
                               mutation_revision = mutation_revision + 1,
                               updated_at = now()
                         WHERE network_id = :network_id
                         RETURNING network_id, owner_client_id, display_name, aliases, address_mode,
                                   active_version, previous_version, previous_address_mode,
                                   archived, created_at, updated_at
                        """
                    ),
                    {"network_id": nid, **updates_by_col},
                )
            ).first()
        )
        client_rev, active_count = await _bump_client_state(conn, client_id)
        versions_by_key, latest_job_by_net = await _load_network_enrichment(conn, [updated])

    await publish_client_custom_network_revision(client_id, client_rev, active_count)
    return _json_response(
        _format_enriched_network(
            updated,
            client_revision=client_rev,
            versions_by_key=versions_by_key,
            latest_job_by_net=latest_job_by_net,
        ),
        status=200,
    )


async def _read_and_compress_upload_body(request) -> tuple[bytes, str, int]:
    raw_content_type = str(request.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
    if raw_content_type not in _ALLOWED_UPLOAD_CONTENT_TYPES:
        raise _bad_request(f"unsupported Content-Type: {raw_content_type}")
    raw_body = await _read_bounded_upload_body(request)
    if not raw_body:
        raise _bad_request("uploaded CSV body must not be empty")
    csv_sha256 = hashlib.sha256(raw_body).hexdigest()
    is_already_gzip = len(raw_body) >= 2 and raw_body[0] == 0x1F and raw_body[1] == 0x8B
    csv_gzip = raw_body if is_already_gzip else await asyncio.to_thread(gzip.compress, raw_body, 6)
    return csv_gzip, csv_sha256, len(raw_body)


async def _dispatch_upload_enqueue(
    engine: Any,
    job_id: str,
    nid: int,
    client_id: str,
    *,
    is_newly_created: bool,
) -> None:
    try:
        if is_newly_created:
            await _enqueue_custom_network_csv_job(job_id, nid, client_id)
        else:
            await _enqueue_custom_network_csv_job(job_id, nid, client_id, is_reenqueue=True)
    except Exception as exc:
        logger.exception("Failed to enqueue custom network import job %s", job_id)
        if is_newly_created:
            await _mark_enqueue_failure(engine, job_id, exc)
        raise _http_error("failed to enqueue custom network import job", status_code=503) from exc


async def control_upload_custom_network_import(request, network_id: int) -> HTTPResponse:
    """Stage a raw CSV or CSV.GZ upload up to 32 MiB and enqueue async ARQ processing."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    client_id = _require_client_id(request.args.get("client_id"))
    actor_user_id = _validate_actor_user_id(request.args.get("actor_user_id"))
    idempotency_key = _validate_idempotency_key(
        request.args.get("idempotency_key") or request.headers.get("Idempotency-Key")
    )
    requested_mode_raw = request.args.get("address_mode")
    requested_mode = (
        _validate_address_mode(requested_mode_raw, default=None)
        if requested_mode_raw is not None and str(requested_mode_raw).strip() != ""
        else None
    )
    csv_gzip, csv_sha256, csv_bytes = await _read_and_compress_upload_body(request)

    engine = await _get_engine()
    async with engine.begin() as conn:
        net_meta = _row_dict(
            (
                await conn.execute(
                    text(
                        f"SELECT network_id, owner_client_id, address_mode, archived "
                        f"FROM {CUSTOM_NETWORK_SCHEMA}.custom_network "
                        "WHERE network_id = :network_id AND owner_client_id = :client_id"
                    ),
                    {"network_id": nid, "client_id": client_id},
                )
            ).first()
        )
        if not net_meta:
            return _not_found_network_response()
        if bool(net_meta["archived"]):
            raise _http_error("cannot import into an archived custom network", status_code=409)
        spec = _ImportJobStageSpec(
            nid=nid,
            client_id=client_id,
            effective_mode=requested_mode or str(net_meta["address_mode"]),
            csv_gzip=csv_gzip,
            csv_sha256=csv_sha256,
            csv_bytes=csv_bytes,
            idempotency_key=idempotency_key,
            actor_user_id=actor_user_id,
        )
        job_meta, is_newly_created, should_enqueue = await _stage_import_job_row(conn, spec)

    if should_enqueue:
        await _dispatch_upload_enqueue(
            engine, str(job_meta["job_id"]), nid, client_id, is_newly_created=is_newly_created
        )

    return _json_response(_format_job_response(job_meta), status=202)


async def control_list_custom_network_imports(request, network_id: int) -> HTTPResponse:
    """List recent import jobs for an owner-verified custom network."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    client_id = _require_client_id(request.args.get("client_id"))
    limit = _parse_int_arg(request.args.get("limit"), name="limit", default=20, minimum=1, maximum=100)

    engine = await _get_engine()
    async with engine.connect() as conn:
        is_owner = bool(
            (
                await conn.execute(
                    text(
                        f"SELECT EXISTS (SELECT 1 FROM {CUSTOM_NETWORK_SCHEMA}.custom_network "
                        "WHERE network_id = :network_id AND owner_client_id = :client_id)"
                    ),
                    {"network_id": nid, "client_id": client_id},
                )
            ).scalar()
        )
        if not is_owner:
            return _not_found_network_response()
        job_entries = (
            await conn.execute(
                text(
                    f"""
                    SELECT job_id, network_id, owner_client_id, address_mode, status,
                           csv_sha256, csv_bytes, result_version, error_code, error_message,
                           progress_json, diagnostics_json, created_at, updated_at
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
                     WHERE network_id = :network_id AND owner_client_id = :client_id
                     ORDER BY created_at DESC
                     LIMIT :limit
                    """
                ),
                {"network_id": nid, "client_id": client_id, "limit": limit},
            )
        ).all()

    job_dicts = [_row_dict(entry) for entry in job_entries]
    await maybe_ensure_worker_for_queued_jobs(job_dicts, ensure_worker)
    return _json_response(
        {"items": [_format_job_response(entry, diag_offset=0, diag_limit=20) for entry in job_dicts]},
        status=200,
    )


async def control_get_custom_network_import(request, network_id: int, job_id: str) -> HTTPResponse:
    """Return one import job with paginated row-level diagnostics."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    client_id = _require_client_id(request.args.get("client_id"))
    diag_offset = _parse_int_arg(
        request.args.get("diag_offset"), name="diag_offset", default=0, minimum=0, maximum=100_000
    )
    diag_limit = _parse_int_arg(request.args.get("diag_limit"), name="diag_limit", default=50, minimum=1, maximum=500)
    try:
        normalized_job_id = str(uuid.UUID(str(job_id).strip()))
    except ValueError:
        return _json_response({"error": "custom_network_import_not_found"}, status=404)

    engine = await _get_engine()
    async with engine.connect() as conn:
        job_meta = _row_dict(
            (
                await conn.execute(
                    text(
                        f"""
                        SELECT j.job_id, j.network_id, j.owner_client_id, j.address_mode, j.status,
                               j.csv_sha256, j.csv_bytes, j.result_version, j.error_code, j.error_message,
                               j.progress_json, j.diagnostics_json, j.created_at, j.updated_at
                          FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job AS j
                          JOIN {CUSTOM_NETWORK_SCHEMA}.custom_network AS n ON n.network_id = j.network_id
                         WHERE j.job_id = CAST(:job_id AS uuid)
                           AND j.network_id = :network_id
                           AND j.owner_client_id = :client_id
                           AND n.owner_client_id = :client_id
                        """
                    ),
                    {"job_id": normalized_job_id, "network_id": nid, "client_id": client_id},
                )
            ).first()
        )
        if not job_meta:
            return _json_response({"error": "custom_network_import_not_found"}, status=404)

    await maybe_ensure_worker_for_queued_jobs([job_meta], ensure_worker)
    return _json_response(_format_job_response(job_meta, diag_offset=diag_offset, diag_limit=diag_limit), status=200)


async def _execute_rollback_swap(
    conn: Any,
    nid: int,
    current: dict[str, Any],
    prev_ver_int: int,
) -> dict[str, Any]:
    old_active = int(current["active_version"]) if current.get("active_version") is not None else None
    old_mode = str(current["address_mode"])
    target_mode = str(current.get("previous_address_mode") or old_mode)
    keep_versions = [ver for ver in (prev_ver_int, old_active) if ver is not None]
    await conn.execute(
        text(
            f"UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_version SET deactivated_at = NULL "
            "WHERE network_id = :network_id AND version = ANY(CAST(:versions AS integer[]))"
        ),
        {"network_id": nid, "versions": keep_versions},
    )
    return _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network
                       SET active_version = :new_active,
                           previous_version = :new_prev,
                           address_mode = :new_mode,
                           previous_address_mode = :new_prev_mode,
                           mutation_revision = mutation_revision + 1,
                           updated_at = now()
                     WHERE network_id = :network_id
                     RETURNING network_id, owner_client_id, display_name, aliases, address_mode,
                               active_version, previous_version, previous_address_mode,
                               archived, created_at, updated_at
                    """
                ),
                {
                    "network_id": nid,
                    "new_active": prev_ver_int,
                    "new_prev": old_active,
                    "new_mode": target_mode,
                    "new_prev_mode": old_mode if old_active is not None else None,
                },
            )
        ).first()
    )


async def _perform_rollback_tx(conn: Any, nid: int, client_id: str) -> tuple[dict[str, Any] | None, int, int]:
    current = _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT network_id, owner_client_id, address_mode, active_version,
                           previous_version, previous_address_mode, archived
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE network_id = :network_id AND owner_client_id = :client_id
                       FOR UPDATE
                    """
                ),
                {"network_id": nid, "client_id": client_id},
            )
        ).first()
    )
    if not current:
        return None, 0, 0
    if bool(current["archived"]):
        raise _http_error("cannot rollback an archived custom network", status_code=409)
    if current.get("previous_version") is None:
        raise _http_error("no previous version is available for rollback", status_code=409)
    prev_ver_int = int(current["previous_version"])
    has_prev_snapshot = bool(
        (
            await conn.execute(
                text(
                    f"SELECT EXISTS (SELECT 1 FROM {CUSTOM_NETWORK_SCHEMA}.custom_network_version "
                    "WHERE network_id = :network_id AND version = :version)"
                ),
                {"network_id": nid, "version": prev_ver_int},
            )
        ).scalar()
    )
    if not has_prev_snapshot:
        raise _http_error("previous version snapshot is no longer retained", status_code=409)
    updated = await _execute_rollback_swap(conn, nid, current, prev_ver_int)
    client_rev, active_count = await _bump_client_state(conn, client_id)
    return updated, client_rev, active_count


async def control_rollback_custom_network(request, network_id: int) -> HTTPResponse:
    """Atomically swap active_version/previous_version and address_mode/previous_address_mode."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    body_map = request.json if isinstance(request.json, dict) else {}
    client_id = _require_client_id(body_map.get("client_id"))
    _validate_actor_user_id(body_map.get("actor_user_id"))

    engine = await _get_engine()
    async with engine.begin() as conn:
        updated, client_rev, active_count = await _perform_rollback_tx(conn, nid, client_id)
        if updated is None:
            return _not_found_network_response()
        versions_by_key, latest_job_by_net = await _load_network_enrichment(conn, [updated])

    await publish_client_custom_network_revision(client_id, client_rev, active_count)
    return _json_response(
        _format_enriched_network(
            updated,
            client_revision=client_rev,
            versions_by_key=versions_by_key,
            latest_job_by_net=latest_job_by_net,
        ),
        status=200,
    )


async def _deactivate_versions_and_queued_jobs(conn: Any, nid: int) -> None:
    await conn.execute(
        text(
            f"UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_version "
            "SET deactivated_at = COALESCE(deactivated_at, clock_timestamp()) WHERE network_id = :network_id"
        ),
        {"network_id": nid},
    )
    await conn.execute(
        text(
            f"""
            UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network_import_job
               SET status = CASE WHEN status = 'queued' THEN 'failed' ELSE status END,
                   error_code = CASE WHEN status = 'queued' THEN 'network_archived' ELSE error_code END,
                   error_message = CASE
                       WHEN status = 'queued' THEN 'Custom network archived before import ran'
                       ELSE error_message
                   END,
                   csv_gzip = NULL,
                   updated_at = now()
             WHERE network_id = :network_id AND (status = 'queued' OR csv_gzip IS NOT NULL)
            """
        ),
        {"network_id": nid},
    )


async def _archive_network_tx(conn: Any, nid: int, client_id: str) -> tuple[dict[str, Any] | None, int, int, bool]:
    current = _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    SELECT network_id, owner_client_id, display_name, aliases, address_mode,
                           active_version, previous_version, previous_address_mode,
                           archived, created_at, updated_at
                      FROM {CUSTOM_NETWORK_SCHEMA}.custom_network
                     WHERE network_id = :network_id AND owner_client_id = :client_id
                       FOR UPDATE
                    """
                ),
                {"network_id": nid, "client_id": client_id},
            )
        ).first()
    )
    if not current:
        return None, 0, 0, False
    if bool(current["archived"]):
        client_rev, active_count = await _load_client_state(conn, client_id)
        return current, client_rev, active_count, False

    archived_meta = _row_dict(
        (
            await conn.execute(
                text(
                    f"""
                    UPDATE {CUSTOM_NETWORK_SCHEMA}.custom_network
                       SET archived = true,
                           archived_at = COALESCE(archived_at, now()),
                           mutation_revision = mutation_revision + 1,
                           updated_at = now()
                     WHERE network_id = :network_id
                     RETURNING network_id, owner_client_id, display_name, aliases, address_mode,
                               active_version, previous_version, previous_address_mode,
                               archived, created_at, updated_at
                    """
                ),
                {"network_id": nid},
            )
        ).first()
    )
    await _deactivate_versions_and_queued_jobs(conn, nid)
    client_rev, active_count = await _bump_client_state(conn, client_id)
    return archived_meta, client_rev, active_count, True


async def control_archive_custom_network(request, network_id: int) -> HTTPResponse:
    """Archive a custom network, mark versions deactivated, and advance client revision."""
    require_control_auth(request)
    nid = _parse_custom_network_id(network_id)
    if nid is None:
        return _not_found_network_response()
    body_map = request.json if getattr(request, "body", None) and isinstance(request.json, dict) else {}
    client_id = _require_client_id(request.args.get("client_id") or body_map.get("client_id"))

    engine = await _get_engine()
    async with engine.begin() as conn:
        archived_meta, client_rev, active_count, is_mutated = await _archive_network_tx(conn, nid, client_id)
        if archived_meta is None:
            return _not_found_network_response()
        versions_by_key, latest_job_by_net = await _load_network_enrichment(conn, [archived_meta])

    if is_mutated:
        await publish_client_custom_network_revision(client_id, client_rev, active_count)
    return _json_response(
        _format_enriched_network(
            archived_meta,
            client_revision=client_rev,
            versions_by_key=versions_by_key,
            latest_job_by_net=latest_job_by_net,
        ),
        status=200,
    )


def register_custom_network_routes(blueprint) -> None:
    """Register all `/control/v1/custom-networks` routes on the control blueprint."""
    blueprint.add_route(control_custom_network_example_csv, "/custom-networks/example.csv", methods={"GET"})
    blueprint.add_route(control_custom_network_authorize, "/custom-networks/authorize", methods={"POST"})
    blueprint.add_route(control_custom_network_client_state, "/custom-networks/client-state", methods={"GET"})
    blueprint.add_route(control_create_custom_network, "/custom-networks", methods={"POST"})
    blueprint.add_route(control_list_custom_networks, "/custom-networks", methods={"GET"})
    blueprint.add_route(control_get_custom_network, "/custom-networks/<network_id:int>", methods={"GET"})
    blueprint.add_route(control_patch_custom_network, "/custom-networks/<network_id:int>", methods={"PATCH"})
    blueprint.add_route(
        control_upload_custom_network_import,
        "/custom-networks/<network_id:int>/imports",
        methods={"POST"},
        stream=True,
    )
    blueprint.add_route(
        control_list_custom_network_imports, "/custom-networks/<network_id:int>/imports", methods={"GET"}
    )
    blueprint.add_route(
        control_get_custom_network_import,
        "/custom-networks/<network_id:int>/imports/<job_id:str>",
        methods={"GET"},
    )
    blueprint.add_route(control_rollback_custom_network, "/custom-networks/<network_id:int>/rollback", methods={"POST"})
    blueprint.add_route(
        control_archive_custom_network,
        "/custom-networks/<network_id:int>",
        methods={"DELETE"},
        name="control_delete_custom_network",
    )
    blueprint.add_route(
        control_archive_custom_network,
        "/custom-networks/<network_id:int>/archive",
        methods={"POST"},
        name="control_archive_custom_network",
    )
