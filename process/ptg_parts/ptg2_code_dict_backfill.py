# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-blocking online backfill, atomic cutover, and legacy row reclamation for ptg2_code_dict."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from sqlalchemy import text

from db.connection import db
from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.ptg2_code_dict import (
    PTG2_CODE_DICT_TABLE,
    PTG2_CODE_TOKEN_TABLE,
    PTG2_SNAPSHOT_CODE_MAP_TABLE,
    PTG2_SNAPSHOT_CODE_SCOPE_TABLE,
    PTG2CodeDictError,
    acquire_code_dict_upsert_lock,
    build_upsert_tokens_and_dict_sql,
    code_dict_serving_relation_sql,
    has_code_dict_tables,
    natural_lean_code_global_id_128,
    row_to_dict,
    sql_code_dict_content_sha256,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema

_logger = logging.getLogger(__name__)
DEFAULT_COMPACTION_BATCH_ROWS = 5_000
DEFAULT_LOCK_TIMEOUT_MS = 200
DEFAULT_MAX_LOCK_RETRIES = 8


@dataclass(frozen=True)
class SnapshotCodeCompactionResult:
    """Summary of one online non-blocking snapshot code compaction."""

    snapshot_key: int
    backfilled_code_count: int
    serving_rate_count: int
    reclaimed_legacy_rows: int
    was_already_compacted: bool


def is_lock_not_available_error(error: BaseException) -> bool:
    """Return True when PostgreSQL aborted a statement due to lock_timeout or NOWAIT (55P03)."""

    current: BaseException | None = error
    visited_ids: set[int] = set()
    while current is not None and id(current) not in visited_ids:
        visited_ids.add(id(current))
        sqlstate = getattr(current, "sqlstate", None) or getattr(current, "pgcode", None)
        if sqlstate == "55P03":
            return True
        lowered_msg = str(current).lower()
        if "lock timeout" in lowered_msg or "could not obtain lock" in lowered_msg or "55p03" in lowered_msg:
            return True
        current = getattr(current, "orig", None) or current.__cause__ or current.__context__
    return False


async def run_with_lock_timeout_retry(
    operation: Callable[[], Awaitable[Any]],
    *,
    max_retries: int = DEFAULT_MAX_LOCK_RETRIES,
    base_sleep_seconds: float = 0.04,
) -> Any:
    """Retry short lock_timeout-bounded operations without ever queuing behind readers."""

    checked_retries = max(int(max_retries), 0)
    for attempt_index in range(checked_retries + 1):
        try:
            return await operation()
        except Exception as exc:
            if not is_lock_not_available_error(exc) or attempt_index >= checked_retries:
                raise
            delay_seconds = min(base_sleep_seconds * (1.5**attempt_index), 0.5)
            await asyncio.sleep(delay_seconds)
    raise RuntimeError("unreachable retry exhaustion")


async def _configure_nonblocking_lock_timeout(session: Any, lock_timeout_ms: int) -> None:
    """Set transaction-local lock_timeout so DDL/DML never queues ahead of API readers."""

    checked_ms = max(int(lock_timeout_ms), 1)
    await session.execute(
        text("SELECT set_config('lock_timeout', :timeout_val, true)"),
        {"timeout_val": f"{checked_ms}ms"},
    )


def _legacy_batch_source_sql(quoted_schema: str) -> str:
    """Build the bounded legacy ptg2_v3_code batch SELECT feeding build_upsert_tokens_and_dict_sql."""

    sha_sql = sql_code_dict_content_sha256("legacy")
    return (
        f"SELECT legacy.code_key, legacy.rate_count, {sha_sql} AS content_sha256, "
        f"legacy.reported_code_system, legacy.reported_code, legacy.negotiation_arrangement, "
        f"legacy.billing_code_type_version, legacy.source_name, legacy.source_description "
        f"FROM {quoted_schema}.ptg2_v3_code AS legacy "
        f"WHERE legacy.snapshot_key = :snapshot_key AND legacy.code_key > :after_code_key "
        f"ORDER BY legacy.code_key LIMIT :batch_rows"
    )


async def _backfill_one_code_batch(
    executor: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
    after_code_key: int,
    batch_rows: int,
    lock_timeout_ms: int,
) -> int | None:
    """Copy one bounded code_key page from ptg2_v3_code into global dictionary tables."""

    params_by_name = {
        "snapshot_key": int(snapshot_key),
        "after_code_key": int(after_code_key),
        "batch_rows": int(batch_rows),
    }
    bounds_sql = (
        f"SELECT MAX(batch.code_key) AS max_code_key, COUNT(*)::integer AS batch_count "
        f"FROM (SELECT legacy.code_key FROM {quoted_schema}.ptg2_v3_code AS legacy "
        f"WHERE legacy.snapshot_key = :snapshot_key AND legacy.code_key > :after_code_key "
        f"ORDER BY legacy.code_key LIMIT :batch_rows) AS batch"
    )
    async with executor.transaction() as session:
        await _configure_nonblocking_lock_timeout(session, lock_timeout_ms)
        bounds_output = await session.execute(text(bounds_sql), params_by_name)
        bounds_by_field = row_to_dict(bounds_output.first())
        if int(bounds_by_field.get("batch_count") or 0) == 0:
            return None
        await acquire_code_dict_upsert_lock(session, quoted_schema=quoted_schema)
        upsert_sql = build_upsert_tokens_and_dict_sql(quoted_schema, _legacy_batch_source_sql(quoted_schema))
        await session.execute(text(upsert_sql), params_by_name)
        return int(bounds_by_field["max_code_key"])


async def _resolve_empty_snapshot_scope_id(
    session: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
) -> bytes:
    """Read coverage_scope_id from sealed layout_manifest when a snapshot has zero codes."""

    layout_output = await session.execute(
        text(
            f"SELECT layout.layout_manifest->'serving_index'->>'coverage_scope_id' AS scope_hex "
            f"FROM {quoted_schema}.ptg2_v3_snapshot_layout AS layout "
            f"WHERE layout.snapshot_key = :snapshot_key AND layout.state = 'sealed'"
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    layout_by_field = row_to_dict(layout_output.first())
    scope_hex = str(layout_by_field.get("scope_hex") or "").strip().lower()
    if len(scope_hex) != 64:
        raise PTG2CodeDictError(f"Cannot resolve sealed coverage_scope_id for empty snapshot_key={snapshot_key}")
    return bytes.fromhex(scope_hex)


async def _load_legacy_snapshot_stats(
    session: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
) -> tuple[int, int, bytes]:
    """Load code_count, serving_rate_count, and validated coverage_scope_id from legacy ptg2_v3_code."""

    stats_output = await session.execute(
        text(
            f"SELECT COUNT(*)::integer AS code_count, COALESCE(SUM(rate_count), 0)::bigint AS rate_total, "
            f"COUNT(DISTINCT coverage_scope_id)::integer AS scope_distinct, "
            f"MIN(coverage_scope_id) AS coverage_scope_id "
            f"FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key"
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    stats_by_field = row_to_dict(stats_output.first())
    code_count = int(stats_by_field.get("code_count") or 0)
    rate_total = int(stats_by_field.get("rate_total") or 0)
    if code_count == 0:
        scope_bytes = await _resolve_empty_snapshot_scope_id(
            session, quoted_schema=quoted_schema, snapshot_key=snapshot_key
        )
        return code_count, rate_total, scope_bytes
    if int(stats_by_field.get("scope_distinct") or 0) != 1:
        raise PTG2CodeDictError(f"Snapshot {snapshot_key} has multiple coverage_scope_id values in ptg2_v3_code")
    return code_count, rate_total, bytes(stats_by_field["coverage_scope_id"])


async def _assert_code_projection_parity(
    session: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    snapshot_key: int,
) -> None:
    """Verify exact set-and-multiplicity parity between ptg2_v3_code and code_dict_serving_relation_sql."""

    serving_rel = code_dict_serving_relation_sql(schema_name)
    cols = (
        "code_key, coverage_scope_id, reported_code_system, reported_code, "
        "negotiation_arrangement, billing_code_type_version, source_name, source_description, rate_count"
    )
    parity_sql = (
        f"SELECT EXISTS ("
        f"(SELECT {cols} FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key) "
        f"EXCEPT ALL "
        f"(SELECT {cols} FROM {serving_rel} AS projected WHERE projected.snapshot_key = :snapshot_key)"
        f") OR EXISTS ("
        f"(SELECT {cols} FROM {serving_rel} AS projected WHERE projected.snapshot_key = :snapshot_key) "
        f"EXCEPT ALL "
        f"(SELECT {cols} FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key))"
    )
    has_mismatch = await session.scalar(text(parity_sql), {"snapshot_key": int(snapshot_key)})
    if bool(has_mismatch):
        raise PTG2CodeDictError(f"Compacted code projection parity check failed for snapshot_key={snapshot_key}")


async def _assert_resume_code_projection_parity(
    session: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    snapshot_key: int,
    expected_code_count: int,
    expected_rate_count: int,
) -> None:
    """Verify remaining legacy rows and scope aggregates match the dictionary projection before reclamation."""

    has_legacy_row = await session.scalar(
        text(f"SELECT EXISTS (SELECT 1 FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key LIMIT 1)"),
        {"snapshot_key": int(snapshot_key)},
    )
    if not bool(has_legacy_row):
        return
    serving_rel = code_dict_serving_relation_sql(schema_name)
    totals_out = await session.execute(
        text(
            f"SELECT COUNT(*)::integer AS code_count, COALESCE(SUM(rate_count), 0)::bigint AS rate_total "
            f"FROM {serving_rel} AS projected WHERE projected.snapshot_key = :snapshot_key"
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    totals_by_field = row_to_dict(totals_out.first())
    if int(totals_by_field.get("code_count") or 0) != int(expected_code_count) or int(
        totals_by_field.get("rate_total") or 0
    ) != int(expected_rate_count):
        raise PTG2CodeDictError(f"Compacted code scope totals failed parity check for snapshot_key={snapshot_key}")
    cols = (
        "code_key, coverage_scope_id, reported_code_system, reported_code, "
        "negotiation_arrangement, billing_code_type_version, source_name, source_description, rate_count"
    )
    has_missing_legacy = await session.scalar(
        text(
            f"SELECT EXISTS ("
            f"(SELECT {cols} FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key) "
            f"EXCEPT ALL "
            f"(SELECT {cols} FROM {serving_rel} AS projected WHERE projected.snapshot_key = :snapshot_key))"
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    if bool(has_missing_legacy):
        raise PTG2CodeDictError(f"Compacted code projection parity check failed for snapshot_key={snapshot_key}")


async def _verify_and_cutover_snapshot_scope(
    executor: Any,
    *,
    schema_name: str,
    quoted_schema: str,
    snapshot_key: int,
    lock_timeout_ms: int,
) -> tuple[int, int, bool]:
    """Publish ptg2_snapshot_code_scope atomically only after full parity verification passes."""

    scope_rel = f"{quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)}"
    async with executor.transaction() as session:
        await _configure_nonblocking_lock_timeout(session, lock_timeout_ms)
        if not await has_code_dict_tables(session, schema_name=schema_name):
            raise PTG2CodeDictError("Global code dictionary tables are not installed")
        existing_out = await session.execute(
            text(f"SELECT code_count, serving_rate_count FROM {scope_rel} WHERE snapshot_key = :snapshot_key"),
            {"snapshot_key": int(snapshot_key)},
        )
        existing_by_field = row_to_dict(existing_out.first())
        if existing_by_field:
            existing_code_count = int(existing_by_field["code_count"])
            existing_rate_count = int(existing_by_field["serving_rate_count"])
            await _assert_resume_code_projection_parity(
                session,
                schema_name=schema_name,
                quoted_schema=quoted_schema,
                snapshot_key=snapshot_key,
                expected_code_count=existing_code_count,
                expected_rate_count=existing_rate_count,
            )
            return existing_code_count, existing_rate_count, True
        layout_state = await session.scalar(
            text(f"SELECT state FROM {quoted_schema}.ptg2_v3_snapshot_layout WHERE snapshot_key = :snapshot_key"),
            {"snapshot_key": int(snapshot_key)},
        )
        if layout_state != "sealed":
            raise PTG2CodeDictError(f"Refusing online compaction for non-sealed snapshot_key={snapshot_key}")
        code_count, rate_total, scope_bytes = await _load_legacy_snapshot_stats(
            session, quoted_schema=quoted_schema, snapshot_key=snapshot_key
        )
        await session.execute(
            text(
                f"INSERT INTO {scope_rel} (snapshot_key, coverage_scope_id, code_count, serving_rate_count) "
                "VALUES (:snapshot_key, :coverage_scope_id, :code_count, :serving_rate_count) "
                "ON CONFLICT (snapshot_key) DO NOTHING"
            ),
            {
                "snapshot_key": int(snapshot_key),
                "coverage_scope_id": scope_bytes,
                "code_count": code_count,
                "serving_rate_count": rate_total,
            },
        )
        await _assert_code_projection_parity(
            session, schema_name=schema_name, quoted_schema=quoted_schema, snapshot_key=snapshot_key
        )
        return code_count, rate_total, False


async def _reclaim_legacy_code_batch(
    executor: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
    batch_rows: int,
    lock_timeout_ms: int,
) -> int:
    """Delete one bounded batch of legacy ptg2_v3_code rows after verifying active dictionary scope."""

    scope_rel = f"{quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)}"
    async with executor.transaction() as session:
        await _configure_nonblocking_lock_timeout(session, lock_timeout_ms)
        has_scope = await session.scalar(
            text(f"SELECT EXISTS(SELECT 1 FROM {scope_rel} WHERE snapshot_key = :snapshot_key)"),
            {"snapshot_key": int(snapshot_key)},
        )
        if not bool(has_scope):
            raise PTG2CodeDictError(f"Refusing to reclaim legacy ptg2_v3_code rows without scope for {snapshot_key}")
        deleted_output = await session.execute(
            text(
                f"WITH doomed AS MATERIALIZED ("
                f"SELECT tableoid, ctid FROM {quoted_schema}.ptg2_v3_code WHERE snapshot_key = :snapshot_key "
                f"ORDER BY code_key LIMIT :batch_rows FOR UPDATE SKIP LOCKED) "
                f"DELETE FROM {quoted_schema}.ptg2_v3_code AS legacy USING doomed "
                f"WHERE legacy.snapshot_key = :snapshot_key "
                f"AND legacy.tableoid = doomed.tableoid "
                f"AND legacy.ctid = doomed.ctid RETURNING 1"
            ),
            {"snapshot_key": int(snapshot_key), "batch_rows": int(batch_rows)},
        )
        return len(deleted_output.all())


async def _reclaim_all_legacy_code_rows(
    executor: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
    batch_rows: int,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> int:
    """Drain all legacy ptg2_v3_code rows for a compacted snapshot in bounded lock_timeout batches."""

    reclaimed_total = 0
    while True:
        deleted_count = await run_with_lock_timeout_retry(
            lambda: _reclaim_legacy_code_batch(
                executor,
                quoted_schema=quoted_schema,
                snapshot_key=snapshot_key,
                batch_rows=batch_rows,
                lock_timeout_ms=lock_timeout_ms,
            ),
            max_retries=max_lock_retries,
        )
        reclaimed_total += deleted_count
        if deleted_count < batch_rows:
            return reclaimed_total


async def _backfill_all_code_batches(
    executor: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
    batch_rows: int,
    lock_timeout_ms: int,
    max_lock_retries: int,
) -> None:
    """Page through legacy ptg2_v3_code rows in bounded batches until all snapshot codes are backfilled."""

    cursor_code_key = -1
    while True:
        next_code_key = await run_with_lock_timeout_retry(
            lambda cursor=cursor_code_key: _backfill_one_code_batch(
                executor,
                quoted_schema=quoted_schema,
                snapshot_key=snapshot_key,
                after_code_key=cursor,
                batch_rows=batch_rows,
                lock_timeout_ms=lock_timeout_ms,
            ),
            max_retries=max_lock_retries,
        )
        if next_code_key is None:
            return
        cursor_code_key = next_code_key


async def compact_snapshot_codes_online(
    *,
    snapshot_key: int,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_rows: int = DEFAULT_COMPACTION_BATCH_ROWS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
    reclaim_legacy_rows: bool = True,
) -> SnapshotCodeCompactionResult:
    """Backfill one sealed snapshot into ptg2_code_dict non-blockingly and optionally reclaim ptg2_v3_code rows."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    checked_batch = max(int(batch_rows), 1)
    checked_key = int(snapshot_key)
    await _backfill_all_code_batches(
        active_executor,
        quoted_schema=quoted_schema,
        snapshot_key=checked_key,
        batch_rows=checked_batch,
        lock_timeout_ms=lock_timeout_ms,
        max_lock_retries=max_lock_retries,
    )
    code_count, rate_total, was_already_compacted = await run_with_lock_timeout_retry(
        lambda: _verify_and_cutover_snapshot_scope(
            active_executor,
            schema_name=resolved_schema,
            quoted_schema=quoted_schema,
            snapshot_key=checked_key,
            lock_timeout_ms=lock_timeout_ms,
        ),
        max_retries=max_lock_retries,
    )
    reclaimed_total = (
        await _reclaim_all_legacy_code_rows(
            active_executor,
            quoted_schema=quoted_schema,
            snapshot_key=checked_key,
            batch_rows=checked_batch,
            lock_timeout_ms=lock_timeout_ms,
            max_lock_retries=max_lock_retries,
        )
        if reclaim_legacy_rows
        else 0
    )
    return SnapshotCodeCompactionResult(
        snapshot_key=checked_key,
        backfilled_code_count=code_count,
        serving_rate_count=rate_total,
        reclaimed_legacy_rows=reclaimed_total,
        was_already_compacted=was_already_compacted,
    )


async def compact_eligible_snapshots_online(
    *,
    schema_name: str | None = None,
    executor: Any | None = None,
    max_snapshots: int = 10,
    batch_rows: int = DEFAULT_COMPACTION_BATCH_ROWS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    max_lock_retries: int = DEFAULT_MAX_LOCK_RETRIES,
    reclaim_legacy_rows: bool = True,
) -> tuple[SnapshotCodeCompactionResult, ...]:
    """Discover sealed snapshots with legacy ptg2_v3_code rows and compact up to max_snapshots online."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    scope_rel = f"{quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)}"
    candidate_rows = await active_executor.all(
        f"SELECT layout.snapshot_key FROM {quoted_schema}.ptg2_v3_snapshot_layout AS layout "
        f"WHERE layout.state = 'sealed' AND ("
        f"NOT EXISTS (SELECT 1 FROM {scope_rel} AS scope WHERE scope.snapshot_key = layout.snapshot_key) "
        f"OR (:reclaim_legacy_rows AND EXISTS ("
        f"SELECT 1 FROM {quoted_schema}.ptg2_v3_code AS legacy "
        f"WHERE legacy.snapshot_key = layout.snapshot_key LIMIT 1))) "
        f"ORDER BY layout.snapshot_key LIMIT :max_snapshots",
        reclaim_legacy_rows=bool(reclaim_legacy_rows),
        max_snapshots=max(int(max_snapshots), 1),
    )
    compaction_outcomes: list[SnapshotCodeCompactionResult] = []
    failure_summaries: list[str] = []
    for candidate_entry in candidate_rows:
        entry_by_field = row_to_dict(candidate_entry)
        candidate_key = int(entry_by_field["snapshot_key"])
        try:
            compaction_outcomes.append(
                await compact_snapshot_codes_online(
                    snapshot_key=candidate_key,
                    schema_name=resolved_schema,
                    executor=active_executor,
                    batch_rows=batch_rows,
                    lock_timeout_ms=lock_timeout_ms,
                    max_lock_retries=max_lock_retries,
                    reclaim_legacy_rows=reclaim_legacy_rows,
                )
            )
        except Exception as exc:
            _logger.exception("Online code dictionary compaction failed for snapshot_key=%s", candidate_key)
            failure_summaries.append(f"snapshot_key={candidate_key}: {exc}")
    if failure_summaries:
        joined_failures = "; ".join(failure_summaries)
        raise PTG2CodeDictError(
            f"Online code dictionary compaction failed for {len(failure_summaries)} snapshot(s): {joined_failures}"
        )
    return tuple(compaction_outcomes)


async def _insert_rehydrated_code_entries(
    executor: Any,
    *,
    quoted_schema: str,
    snapshot_key: int,
    mapped_entries: list[dict[str, Any]],
    lock_timeout_ms: int,
) -> int:
    """Insert one reconstructed batch of legacy ptg2_v3_code rows idempotently."""

    insert_sql = text(
        f"INSERT INTO {quoted_schema}.ptg2_v3_code ("
        "snapshot_key, code_key, code_global_id_128, coverage_scope_id, reported_code_system, "
        "reported_code, negotiation_arrangement, billing_code_type_version, source_name, "
        "source_description, rate_count) VALUES ("
        ":snapshot_key, :code_key, :code_global_id_128, :coverage_scope_id, :reported_code_system, "
        ":reported_code, :negotiation_arrangement, :billing_code_type_version, :source_name, "
        ":source_description, :rate_count) ON CONFLICT (snapshot_key, code_key) DO NOTHING RETURNING 1"
    )
    inserted_batch = 0
    async with executor.transaction() as session:
        await _configure_nonblocking_lock_timeout(session, lock_timeout_ms)
        for entry_by_field in mapped_entries:
            scope_bytes = bytes(entry_by_field["coverage_scope_id"])
            global_id_128 = natural_lean_code_global_id_128(
                scope_bytes,
                entry_by_field["reported_code_system"],
                entry_by_field["reported_code"],
                entry_by_field["negotiation_arrangement"],
                entry_by_field["billing_code_type_version"],
                entry_by_field["source_name"],
                entry_by_field["source_description"],
            )
            insert_out = await session.execute(
                insert_sql,
                {
                    "snapshot_key": snapshot_key,
                    "code_key": int(entry_by_field["code_key"]),
                    "code_global_id_128": global_id_128,
                    "coverage_scope_id": scope_bytes,
                    "reported_code_system": entry_by_field["reported_code_system"],
                    "reported_code": entry_by_field["reported_code"],
                    "negotiation_arrangement": entry_by_field["negotiation_arrangement"],
                    "billing_code_type_version": entry_by_field["billing_code_type_version"],
                    "source_name": entry_by_field["source_name"],
                    "source_description": entry_by_field["source_description"],
                    "rate_count": int(entry_by_field["rate_count"]),
                },
            )
            inserted_batch += len(insert_out.all())
    return inserted_batch


async def rehydrate_legacy_v3_code_snapshot(
    *,
    snapshot_key: int,
    schema_name: str | None = None,
    executor: Any | None = None,
    batch_rows: int = DEFAULT_COMPACTION_BATCH_ROWS,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
) -> int:
    """Losslessly re-materialize legacy ptg2_v3_code rows from ptg2_code_dict for v1 archive compatibility."""

    resolved_schema = resolve_ptg2_schema(schema_name)
    quoted_schema = _quote_ident(resolved_schema)
    active_executor = executor or db
    checked_key = int(snapshot_key)
    checked_batch = max(int(batch_rows), 1)
    inserted_total = 0
    cursor_code_key = -1
    select_sql = (
        f"SELECT map.code_key, scope.coverage_scope_id, tok.reported_code_system, tok.reported_code, "
        f"dict.negotiation_arrangement, dict.billing_code_type_version, dict.source_name, "
        f"dict.source_description, map.rate_count "
        f"FROM {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_MAP_TABLE)} AS map "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_SNAPSHOT_CODE_SCOPE_TABLE)} AS scope "
        f"ON scope.snapshot_key = map.snapshot_key "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_CODE_TOKEN_TABLE)} AS tok "
        f"ON tok.code_token_id = map.code_token_id "
        f"JOIN {quoted_schema}.{_quote_ident(PTG2_CODE_DICT_TABLE)} AS dict "
        f"ON dict.code_dict_id = map.code_dict_id "
        f"WHERE map.snapshot_key = :snapshot_key AND map.code_key > :after_code_key "
        f"ORDER BY map.code_key LIMIT :batch_rows"
    )
    while True:
        batch_entries = await active_executor.all(
            select_sql,
            snapshot_key=checked_key,
            after_code_key=cursor_code_key,
            batch_rows=checked_batch,
        )
        if not batch_entries:
            break
        mapped_entries = [row_to_dict(entry) for entry in batch_entries]
        cursor_code_key = int(mapped_entries[-1]["code_key"])
        inserted_total += await _insert_rehydrated_code_entries(
            active_executor,
            quoted_schema=quoted_schema,
            snapshot_key=checked_key,
            mapped_entries=mapped_entries,
            lock_timeout_ms=lock_timeout_ms,
        )
        if len(mapped_entries) < checked_batch:
            break
    return inserted_total


__all__ = [
    "DEFAULT_COMPACTION_BATCH_ROWS",
    "DEFAULT_LOCK_TIMEOUT_MS",
    "DEFAULT_MAX_LOCK_RETRIES",
    "SnapshotCodeCompactionResult",
    "compact_eligible_snapshots_online",
    "compact_snapshot_codes_online",
    "is_lock_not_available_error",
    "rehydrate_legacy_v3_code_snapshot",
    "run_with_lock_timeout_retry",
]
