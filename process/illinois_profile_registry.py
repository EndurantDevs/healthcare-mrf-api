# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Capture Illinois NPPES registry occurrences in a clean read-only snapshot."""

from __future__ import annotations

import asyncio
import hashlib
import re
from pathlib import Path
from typing import Any

import asyncpg

from db.models import db
from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import encoded_json
from process.provider_directory_projection_json import decoded_json_object

SNAPSHOT_SCHEMA = "il-nppes-retained-snapshot/v1"
COVERAGE_SCOPE = "all_current_literal_il_license_occurrences"
MAX_SNAPSHOT_BYTES = 256 * 1024 * 1024
MAX_REGISTRY_ROWS = 1_000_000
MAX_ROW_BYTES = 64 * 1024
COLUMNS = (
    "npi",
    "taxonomy_occurrence_checksum",
    "license_number",
    "license_state",
    "taxonomy",
    "primary_taxonomy_switch",
    "joined_npi",
    "entity_type_code",
    "first_name",
    "middle_name",
    "last_name",
    "suffix",
    "joined_taxonomy_code",
    "taxonomy_grouping",
)
REGISTRY_COLUMNS = frozenset(COLUMNS)
CAPTURE_QUERY = """SELECT t.npi, t.checksum AS taxonomy_occurrence_checksum,
       t.provider_license_number AS license_number,
       t.provider_license_number_state_code AS license_state,
       t.healthcare_provider_taxonomy_code AS taxonomy,
       t.healthcare_provider_primary_taxonomy_switch AS primary_taxonomy_switch,
       n.npi AS joined_npi, n.entity_type_code,
       n.provider_first_name AS first_name, n.provider_middle_name AS middle_name,
       n.provider_last_name AS last_name, n.provider_name_suffix_text AS suffix,
       u.code AS joined_taxonomy_code, u.grouping AS taxonomy_grouping
  FROM mrf.npi_taxonomy t
  LEFT JOIN mrf.npi n ON n.npi = t.npi
  LEFT JOIN mrf.nucc_taxonomy u ON u.code = t.healthcare_provider_taxonomy_code
 WHERE t.provider_license_number_state_code = 'IL'
 ORDER BY t.npi, t.checksum"""


def _require(condition: Any, reason: str) -> None:
    if not condition:
        raise ValueError("illinois_registry_" + reason)


def capture_query(source_schema: str = "mrf") -> str:
    """Return the schema-qualified IL license occurrence capture query."""
    _require(
        isinstance(source_schema, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", source_schema), "schema_invalid"
    )
    return CAPTURE_QUERY.replace("mrf.", source_schema + ".")


def _validate_occurrence(
    candidate_by_field: dict[str, Any], previous: tuple[int, int] | None
) -> tuple[tuple[int, int], bytes]:
    _require(
        isinstance(candidate_by_field, dict)
        and set(candidate_by_field) == REGISTRY_COLUMNS
        and candidate_by_field["license_state"] == "IL"
        and (candidate_by_field["license_number"] is None or isinstance(candidate_by_field["license_number"], str))
        and type(candidate_by_field["npi"]) is int
        and type(candidate_by_field["taxonomy_occurrence_checksum"]) is int,
        "row_invalid",
    )
    occurrence = candidate_by_field["npi"], candidate_by_field["taxonomy_occurrence_checksum"]
    _require(previous is None or previous <= occurrence, "row_order_changed")
    content = encoded_json(candidate_by_field)
    _require(len(content) <= MAX_ROW_BYTES, "row_too_large")
    return occurrence, content


def _validate_metadata(snapshot: dict[str, Any], source_schema: str) -> None:
    _require(
        snapshot.get("schema_version") == SNAPSHOT_SCHEMA
        and snapshot.get("coverage_scope") == COVERAGE_SCOPE
        and snapshot.get("source_schema") == source_schema
        and snapshot.get("source_state") == "IL"
        and snapshot.get("columns") == list(COLUMNS)
        and snapshot.get("query_sha256") == hashlib.sha256(capture_query(source_schema).encode()).hexdigest(),
        "snapshot_scope_invalid",
    )
    _require(snapshot.get("status") == "passed" and snapshot.get("all_rows_received") is True, "snapshot_incomplete")


def read_registry_snapshot(path: Path, *, snapshot_sha256: str, source_schema: str = "mrf") -> dict[str, Any]:
    """Read and content-verify a retained IL registry snapshot JSON artifact."""
    _require(isinstance(snapshot_sha256, str) and re.fullmatch(r"[a-f0-9]{64}", snapshot_sha256), "pin_invalid")
    path = Path(path)
    _reject_symlinks(path)
    _require(path.is_file(), "snapshot_file_invalid")
    with path.open("rb") as stream:
        content = stream.read(MAX_SNAPSHOT_BYTES + 1)
    _require(0 < len(content) <= MAX_SNAPSHOT_BYTES, "snapshot_too_large")
    _require(hashlib.sha256(content).hexdigest() == snapshot_sha256, "snapshot_changed")
    snapshot = decoded_json_object(content)
    _require(encoded_json(snapshot) == content, "snapshot_not_canonical")
    _validate_metadata(snapshot, source_schema)
    registry_rows = snapshot.get("registry_rows")
    if not isinstance(registry_rows, list) or len(registry_rows) > MAX_REGISTRY_ROWS:
        raise ValueError("illinois_registry_rows_invalid")
    _require(
        type(snapshot.get("row_count")) is int
        and type(snapshot.get("expected_source_row_count")) is int
        and snapshot["expected_source_row_count"] == snapshot["row_count"] == len(registry_rows),
        "count_changed",
    )
    previous = None
    for candidate_by_field in registry_rows:
        previous, _ = _validate_occurrence(candidate_by_field, previous)
    registry_bytes = encoded_json(registry_rows)
    _require(
        type(snapshot.get("registry_rows_bytes")) is int
        and snapshot["registry_rows_bytes"] == len(registry_bytes)
        and snapshot.get("registry_rows_sha256") == hashlib.sha256(registry_bytes).hexdigest(),
        "rows_changed",
    )
    return snapshot


async def _open_connection() -> asyncpg.Connection:
    if db.engine is None:
        await db.connect()
    assert db.engine is not None
    return await asyncpg.connect(
        dsn=db.engine.url.set(drivername="postgresql").render_as_string(hide_password=False),
        timeout=10,
        server_settings={"statement_timeout": "180000", "lock_timeout": "5000"},
    )


async def _stream_registry_rows(
    connection: asyncpg.Connection, query: str, expected_count: int, progress: Any
) -> tuple[list[dict[str, Any]], int, str]:
    digest = hashlib.sha256(b"[")
    registry_rows: list[dict[str, Any]] = []
    row_bytes = 2
    previous = None
    async for source_row in connection.cursor(query, prefetch=1000):
        candidate_by_field = dict(source_row)
        previous, content = _validate_occurrence(candidate_by_field, previous)
        piece = (b", " if registry_rows else b"") + content
        row_bytes += len(piece)
        _require(
            len(registry_rows) < MAX_REGISTRY_ROWS and row_bytes <= MAX_SNAPSHOT_BYTES - 1024 * 1024,
            "snapshot_too_large",
        )
        digest.update(piece)
        registry_rows.append(candidate_by_field)
        if len(registry_rows) % 2000 == 0:
            await progress(len(registry_rows), expected_count)
    digest.update(b"]")
    _require(len(registry_rows) == expected_count, "count_changed")
    await progress(len(registry_rows), expected_count)
    return registry_rows, row_bytes, digest.hexdigest()


async def capture_registry_snapshot(source_schema: str, progress: Any) -> dict[str, Any]:
    """Capture all IL license occurrences in one read-only repeatable-read transaction."""
    query = capture_query(source_schema)
    await progress(0, 0)
    connection = None
    try:
        async with asyncio.timeout(240):
            connection = await _open_connection()
            async with connection.transaction(isolation="repeatable_read", readonly=True):
                expected_count = await connection.fetchval("SELECT count(*) FROM (" + query + ") AS occurrences")
                _require(type(expected_count) is int and 0 <= expected_count <= MAX_REGISTRY_ROWS, "count_invalid")
                registry_rows, row_bytes, rows_sha256 = await _stream_registry_rows(
                    connection, query, expected_count, progress
                )
    finally:
        if connection is not None:
            try:
                await connection.close(timeout=10)
            finally:
                if not connection.is_closed():
                    connection.terminate()
    snapshot_by_field = {
        "schema_version": SNAPSHOT_SCHEMA,
        "coverage_scope": COVERAGE_SCOPE,
        "source_schema": source_schema,
        "source_state": "IL",
        "query_sha256": hashlib.sha256(query.encode()).hexdigest(),
        "columns": list(COLUMNS),
        "expected_source_row_count": expected_count,
        "row_count": len(registry_rows),
        "registry_rows_bytes": row_bytes,
        "registry_rows_sha256": rows_sha256,
        "registry_rows": registry_rows,
        "all_rows_received": True,
        "status": "passed",
    }
    _validate_metadata(snapshot_by_field, source_schema)
    _require(len(encoded_json(snapshot_by_field)) <= MAX_SNAPSHOT_BYTES, "snapshot_too_large")
    return snapshot_by_field
