# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-blocking retention sweep for unreferenced factorized pricing generations."""

from __future__ import annotations

import asyncio
import logging
import math
import os
import time
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import asyncpg

from api.plan_pricing_projection_contract import FACTOR_CONTRACT
from api.plan_pricing_projection_factor_generation import TABLES, identifier
from api.plan_pricing_projection_factor_storage import factor_schema
from db.plan_release_storage import storage_identifier, storage_relation
from process.plan_pricing_control import PUBLISH_FIELD, pricing_generation_lock_key

_logger = logging.getLogger(__name__)
PRICING_FACTOR_SCHEMA_REGEX = r"^pricing_v5_[0-9a-f]{48}$"
PRICING_FACTOR_TABLES = frozenset(TABLES)
PRICING_BUILDER_APP_PREFIX = "plan-pricing-v5:"
PRICING_SWEEP_LOCK_PREFIX = "plan-pricing-factor-retention:"
ALLOW_PRICING_FACTOR_DROP_ENV = "HLTHPRT_ALLOW_PRICING_FACTOR_RETENTION_DROP"
MIN_STALE_AFTER = timedelta(hours=6)
DEFAULT_STALE_AFTER = timedelta(hours=48)
LOCK_TIMEOUT = "500ms"
STATEMENT_TIMEOUT = "15000ms"
LOCKED_VERIFY_TIMEOUT = "5000ms"
CRITICAL_SECTION_TIMEOUT = "1500ms"
DEFAULT_DRAIN_SECONDS = 0.0
_DRAIN_POLL_SECONDS = 0.05
_PRICING_RUN_IMPORTERS = ("plan-pricing-projection", "plan-pricing-prewarm")
_ACTIVE_RUN_STATUSES = ("queued", "starting", "running", "finalizing", "canceling")
_TERMINAL_RUN_STATUSES = ("succeeded", "failed", "canceled", "cancelled", "dead_letter")
_REVISION_WRITER_LOCK_MODES = (
    "RowShareLock",
    "RowExclusiveLock",
    "ShareUpdateExclusiveLock",
    "ShareLock",
    "ShareRowExclusiveLock",
    "ExclusiveLock",
    "AccessExclusiveLock",
)


class _AbortRetirement(Exception):
    """Force transaction rollback while propagating a structured retirement outcome."""

    def __init__(self, outcome: str) -> None:
        super().__init__(outcome)
        self.outcome = outcome


_CONTENTION_ERRORS = (
    asyncpg.LockNotAvailableError,
    asyncpg.QueryCanceledError,
    asyncpg.DependentObjectsStillExistError,
    asyncpg.DeadlockDetectedError,
    asyncpg.UndefinedTableError,
    asyncpg.InvalidSchemaNameError,
)


@dataclass(frozen=True)
class _PricingCandidate:
    projection_id: str
    binding_manifest_digest: str
    provider_signature: str
    schema_name: str


@dataclass(frozen=True)
class _PricingRunActivity:
    known_projection_ids: frozenset[str]
    protected_projection_ids: frozenset[str]
    protected_digests: frozenset[str]


@dataclass(frozen=True)
class _PricingClassification:
    eligible_candidates: tuple[_PricingCandidate, ...]
    retired_only_schemas: tuple[str, ...]
    anomalies_by_kind: dict[str, list[str]]


async def _has_relation(connection: Any, qualified_name: str) -> bool:
    return await connection.fetchval("SELECT pg_catalog.to_regclass($1) IS NOT NULL", qualified_name) is True


async def _has_active_factor_builder(connection: Any, data_schema: str) -> bool:
    has_session = bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_catalog.pg_stat_activity
                WHERE datname = current_database()
                  AND pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
                  AND application_name LIKE $1
            )""",
            f"{PRICING_BUILDER_APP_PREFIX}%",
        )
    )
    if has_session:
        return True
    run_ref = storage_relation(data_schema, "import_run")
    return bool(
        await connection.fetchval(
            f"""SELECT EXISTS(
                SELECT 1
                FROM {run_ref}
                WHERE importer = 'plan-pricing-projection'
                  AND status = ANY($1::text[])
            )""",
            list(_ACTIVE_RUN_STATUSES),
        )
    )


async def _has_revision_writer_lock(connection: Any, data_schema: str) -> bool:
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_catalog.pg_locks l
                JOIN pg_catalog.pg_class c ON c.oid = l.relation
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
                  AND l.locktype = 'relation'
                  AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
                  AND n.nspname = $1
                  AND c.relname = 'plan_release_serving_revision'
                  AND l.mode = ANY($2::text[])
            )""",
            data_schema,
            list(_REVISION_WRITER_LOCK_MODES),
        )
    )


async def _locked_pricing_schemas(connection: Any, schema_names: list[str]) -> frozenset[str]:
    if not schema_names:
        return frozenset()
    lock_entries = await connection.fetch(
        """SELECT DISTINCT n.nspname
        FROM pg_catalog.pg_locks l
        JOIN pg_catalog.pg_class c ON c.oid = l.relation
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE l.database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())
          AND l.locktype = 'relation'
          AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
          AND n.nspname = ANY($1::text[])""",
        schema_names,
    )
    return frozenset(entry["nspname"] for entry in lock_entries)


async def _is_exact_pricing_schema_inventory(connection: Any, schema_name: str) -> bool:
    relation_entries = await connection.fetch(
        """SELECT c.relname, c.relkind::text AS relkind, c.relispartition
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND c.relkind NOT IN ('i', 'I', 't')
        ORDER BY c.relname""",
        schema_name,
    )
    if any(entry["relkind"] != "r" or bool(entry["relispartition"]) for entry in relation_entries):
        return False
    return {entry["relname"] for entry in relation_entries} == PRICING_FACTOR_TABLES


async def _pinned_retention_schemas(connection: Any) -> frozenset[str]:
    present_tables = [
        table_name
        for table_name in ("hp_snapshot_retention.relation", "hp_snapshot_retention.preparation_relation")
        if await _has_relation(connection, table_name)
    ]
    if not present_tables:
        return frozenset()
    union_sql = " UNION ".join(
        f"SELECT schema_name FROM {table_name} WHERE schema_name ~ $1" for table_name in present_tables
    )
    entries = await connection.fetch(union_sql, PRICING_FACTOR_SCHEMA_REGEX)
    return frozenset(entry["schema_name"] for entry in entries if entry["schema_name"])


async def _is_schema_pinned_in_retention(connection: Any, schema_name: str) -> bool:
    present_tables = [
        table_name
        for table_name in ("hp_snapshot_retention.relation", "hp_snapshot_retention.preparation_relation")
        if await _has_relation(connection, table_name)
    ]
    if not present_tables:
        return False
    union_sql = " UNION ALL ".join(
        f"SELECT 1 FROM {table_name} WHERE schema_name = $1" for table_name in present_tables
    )
    return bool(await connection.fetchval(f"SELECT EXISTS({union_sql})", schema_name))


async def _building_candidate_digests(connection: Any, data_schema: str) -> frozenset[str]:
    digests: set[str] = set()
    for table_name, digest_column in (
        ("plan_pricing_projection_candidate", "binding_manifest_digest"),
        ("plan_pricing_em_distance_candidate", "binding_set_digest"),
    ):
        table_ref = storage_relation(data_schema, table_name)
        if not await _has_relation(connection, table_ref):
            continue
        entries = await connection.fetch(
            f"SELECT DISTINCT {digest_column} AS digest FROM {table_ref} WHERE state = 'building'"
        )
        digests.update(entry["digest"] for entry in entries if entry["digest"])
    return frozenset(digests)


async def _revision_references_and_awaiting(
    connection: Any, data_schema: str
) -> tuple[dict[str, bool], frozenset[str]]:
    revision_ref = storage_relation(data_schema, "plan_release_serving_revision")
    ref_entries = await connection.fetch(
        f"""SELECT CAST(source_manifest AS jsonb) #>> '{{pricing_projection,projection_id}}' AS projection_id,
                   bool_or(is_current OR serving_status IS DISTINCT FROM 'retired') AS has_active_ref
        FROM {revision_ref}
        WHERE jsonb_typeof(CAST(source_manifest AS jsonb)) = 'object'
          AND CAST(source_manifest AS jsonb) ? 'pricing_projection'
          AND CAST(source_manifest AS jsonb) #>> '{{pricing_projection,projection_id}}' IS NOT NULL
        GROUP BY 1"""
    )
    awaiting_entries = await connection.fetch(
        f"""SELECT DISTINCT binding_set_digest
        FROM {revision_ref}
        WHERE (is_current OR serving_status IS DISTINCT FROM 'retired')
          AND binding_set_digest IS NOT NULL
          AND (
              jsonb_typeof(CAST(source_manifest AS jsonb)) <> 'object'
              OR NOT (CAST(source_manifest AS jsonb) ? 'pricing_projection')
              OR CAST(source_manifest AS jsonb) #>> '{{pricing_projection,contract}}' IS DISTINCT FROM $1
          )""",
        FACTOR_CONTRACT,
    )
    revisions_by_projection = {entry["projection_id"]: bool(entry["has_active_ref"]) for entry in ref_entries}
    awaiting_digests = frozenset(entry["binding_set_digest"] for entry in awaiting_entries)
    return revisions_by_projection, awaiting_digests


async def _load_pricing_run_activity(
    connection: Any, data_schema: str, effective_stale: timedelta
) -> _PricingRunActivity:
    """Scan pricing control runs once to collect exact generation history and active/recent protections."""
    run_ref = storage_relation(data_schema, "import_run")
    entries = await connection.fetch(
        f"""SELECT importer,
                   status,
                   params ->> 'projection_contract' AS projection_contract,
                   params ->> 'binding_manifest_digest' AS binding_digest,
                   params ->> 'projection_id' AS param_projection_id,
                   metrics ->> 'projection_id' AS metric_projection_id,
                   metrics ->> $2 AS publish_projection_id,
                   (
                       status <> ALL($3::text[])
                       OR finished_at IS NULL
                       OR finished_at >= timezone('UTC', clock_timestamp()) - $4::interval
                       OR (heartbeat_at IS NOT NULL AND heartbeat_at >= timezone('UTC', clock_timestamp()) - $4::interval)
                   ) AS is_protected
        FROM {run_ref}
        WHERE importer = ANY($1::text[])""",
        list(_PRICING_RUN_IMPORTERS),
        PUBLISH_FIELD,
        list(_TERMINAL_RUN_STATUSES),
        effective_stale,
    )
    known_ids: set[str] = set()
    protected_ids: set[str] = set()
    protected_digests: set[str] = set()
    for entry in entries:
        run_projection_ids = [
            projection_id
            for projection_id in (
                entry["param_projection_id"],
                entry["metric_projection_id"],
                entry["publish_projection_id"],
            )
            if projection_id
        ]
        if (
            entry["importer"] == "plan-pricing-projection"
            and entry["status"] == "succeeded"
            and entry["projection_contract"] == FACTOR_CONTRACT
            and entry["metric_projection_id"]
        ):
            known_ids.add(entry["metric_projection_id"])
        if entry["is_protected"]:
            protected_ids.update(run_projection_ids)
            if entry["binding_digest"]:
                protected_digests.add(entry["binding_digest"])
    return _PricingRunActivity(
        known_projection_ids=frozenset(known_ids),
        protected_projection_ids=frozenset(protected_ids),
        protected_digests=frozenset(protected_digests),
    )


async def _has_exact_run_history(connection: Any, data_schema: str, candidate: _PricingCandidate) -> bool:
    run_ref = storage_relation(data_schema, "import_run")
    return bool(
        await connection.fetchval(
            f"""SELECT EXISTS(
                SELECT 1
                FROM {run_ref}
                WHERE importer = 'plan-pricing-projection'
                  AND status = 'succeeded'
                  AND params ->> 'projection_contract' = $2
                  AND metrics ->> 'projection_id' = $1
            )""",
            candidate.projection_id,
            FACTOR_CONTRACT,
        )
    )


async def _has_active_or_recent_run(
    connection: Any,
    data_schema: str,
    candidate: _PricingCandidate,
    effective_stale: timedelta,
) -> bool:
    run_ref = storage_relation(data_schema, "import_run")
    return bool(
        await connection.fetchval(
            f"""SELECT EXISTS(
                SELECT 1
                FROM {run_ref}
                WHERE importer = ANY($1::text[])
                  AND (
                      params ->> 'binding_manifest_digest' = $2
                      OR params ->> 'projection_id' = $3
                      OR metrics ->> 'projection_id' = $3
                      OR metrics ->> $4 = $3
                  )
                  AND (
                      status <> ALL($5::text[])
                      OR finished_at IS NULL
                      OR finished_at >= timezone('UTC', clock_timestamp()) - $6::interval
                      OR (heartbeat_at IS NOT NULL AND heartbeat_at >= timezone('UTC', clock_timestamp()) - $6::interval)
                  )
            )""",
            list(_PRICING_RUN_IMPORTERS),
            candidate.binding_manifest_digest,
            candidate.projection_id,
            PUBLISH_FIELD,
            list(_TERMINAL_RUN_STATUSES),
            effective_stale,
        )
    )


def _validated_candidate_from_entry(entry: Any) -> _PricingCandidate | None:
    projection_id = entry["projection_id"]
    binding_digest = entry["binding_manifest_digest"]
    provider_sig = entry["provider_signature"]
    if entry["state"] != "ready" or entry["contract_version"] != FACTOR_CONTRACT:
        return None
    if not isinstance(projection_id, str) or not isinstance(binding_digest, str) or not isinstance(provider_sig, str):
        return None
    try:
        expected_id = identifier(binding_digest, provider_sig)
        schema_name = factor_schema(projection_id)
    except ValueError:
        return None
    if expected_id != projection_id:
        return None
    return _PricingCandidate(
        projection_id=projection_id,
        binding_manifest_digest=binding_digest,
        provider_signature=provider_sig,
        schema_name=schema_name,
    )


def _parse_registered_candidates(
    generation_entries: list[Any],
    existing_schemas: set[str],
) -> tuple[list[_PricingCandidate], dict[str, int], dict[str, list[str]]]:
    schema_counts_by_name: dict[str, int] = {}
    parsed_candidates: list[_PricingCandidate] = []
    claimed_schemas: set[str] = set()
    invalid_identities: list[str] = []
    for entry in generation_entries:
        projection_id = entry["projection_id"]
        try:
            claimed_schema = factor_schema(projection_id)
        except ValueError:
            invalid_identities.append(str(projection_id))
            continue
        schema_counts_by_name[claimed_schema] = schema_counts_by_name.get(claimed_schema, 0) + 1
        claimed_schemas.add(claimed_schema)
        if entry["state"] != "ready" or entry["contract_version"] != FACTOR_CONTRACT:
            continue
        candidate = _validated_candidate_from_entry(entry)
        if candidate is None:
            invalid_identities.append(projection_id)
            continue
        parsed_candidates.append(candidate)
    anomalies_by_kind: dict[str, list[str]] = {
        "orphan_schemas": sorted(existing_schemas - claimed_schemas),
        "missing_schemas": [],
        "invalid_identities": invalid_identities,
        "unexpected_inventory": [],
        "age_unknown": [],
    }
    return parsed_candidates, schema_counts_by_name, anomalies_by_kind


async def _classify_pricing_generations(
    connection: Any,
    data_schema: str,
    effective_stale: timedelta,
) -> _PricingClassification:
    """Classify registered pricing factor generations into eligible, retired-only, and anomalies."""
    gen_ref = storage_relation(data_schema, "plan_pricing_factor_generation")
    generation_entries = await connection.fetch(
        f"SELECT projection_id, contract_version, state, binding_manifest_digest, provider_signature "
        f"FROM {gen_ref} ORDER BY projection_id"
    )
    namespace_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname",
        PRICING_FACTOR_SCHEMA_REGEX,
    )
    existing_schemas = {entry["nspname"] for entry in namespace_entries}
    parsed_candidates, schema_counts_by_name, anomalies_by_kind = _parse_registered_candidates(
        generation_entries, existing_schemas
    )
    revisions_by_projection, awaiting_digests = await _revision_references_and_awaiting(connection, data_schema)
    protected_schemas = await _pinned_retention_schemas(connection)
    protected_digests = (await _building_candidate_digests(connection, data_schema)) | awaiting_digests
    run_activity = await _load_pricing_run_activity(connection, data_schema, effective_stale)
    eligible_candidates: list[_PricingCandidate] = []
    retired_only_schemas: list[str] = []
    for candidate in parsed_candidates:
        if schema_counts_by_name[candidate.schema_name] > 1:
            anomalies_by_kind["invalid_identities"].append(candidate.projection_id)
            continue
        if candidate.schema_name not in existing_schemas:
            anomalies_by_kind["missing_schemas"].append(candidate.schema_name)
            continue
        active_revision_flag = revisions_by_projection.get(candidate.projection_id)
        if active_revision_flag is False:
            retired_only_schemas.append(candidate.schema_name)
            continue
        if active_revision_flag is True:
            continue
        if candidate.schema_name in protected_schemas or candidate.binding_manifest_digest in protected_digests:
            continue
        if not await _is_exact_pricing_schema_inventory(connection, candidate.schema_name):
            anomalies_by_kind["unexpected_inventory"].append(candidate.schema_name)
            continue
        if candidate.projection_id not in run_activity.known_projection_ids:
            anomalies_by_kind["age_unknown"].append(candidate.schema_name)
            continue
        if (
            candidate.projection_id in run_activity.protected_projection_ids
            or candidate.binding_manifest_digest in run_activity.protected_digests
        ):
            continue
        eligible_candidates.append(candidate)
    eligible_candidates.sort(key=lambda candidate: candidate.schema_name)
    retired_only_schemas.sort()
    return _PricingClassification(tuple(eligible_candidates), tuple(retired_only_schemas), anomalies_by_kind)


async def _is_candidate_referenced_or_awaiting(connection: Any, data_schema: str, candidate: _PricingCandidate) -> bool:
    revision_ref = storage_relation(data_schema, "plan_release_serving_revision")
    return bool(
        await connection.fetchval(
            f"""SELECT EXISTS(
                SELECT 1
                FROM {revision_ref}
                WHERE (
                    jsonb_typeof(CAST(source_manifest AS jsonb)) = 'object'
                    AND CAST(source_manifest AS jsonb) #>> '{{pricing_projection,projection_id}}' = $1
                ) OR (
                    (is_current OR serving_status IS DISTINCT FROM 'retired')
                    AND binding_set_digest = $2
                    AND (
                        jsonb_typeof(CAST(source_manifest AS jsonb)) <> 'object'
                        OR NOT (CAST(source_manifest AS jsonb) ? 'pricing_projection')
                        OR CAST(source_manifest AS jsonb) #>> '{{pricing_projection,contract}}' IS DISTINCT FROM $3
                    )
                )
            )""",
            candidate.projection_id,
            candidate.binding_manifest_digest,
            FACTOR_CONTRACT,
        )
    )


async def _is_candidate_still_eligible(
    connection: Any,
    data_schema: str,
    candidate: _PricingCandidate,
    effective_stale: timedelta,
) -> bool:
    if await _has_active_factor_builder(connection, data_schema):
        return False
    gen_ref = storage_relation(data_schema, "plan_pricing_factor_generation")
    registered_entry = await connection.fetchrow(
        f"SELECT projection_id, contract_version, state, binding_manifest_digest, provider_signature "
        f"FROM {gen_ref} WHERE projection_id = $1",
        candidate.projection_id,
    )
    if registered_entry is None or _validated_candidate_from_entry(registered_entry) != candidate:
        return False
    prefix_matches = await connection.fetchval(
        f"SELECT count(*) FROM {gen_ref} WHERE left(projection_id, 48) = $1",
        candidate.projection_id[:48],
    )
    if prefix_matches != 1:
        return False
    if await _is_candidate_referenced_or_awaiting(connection, data_schema, candidate):
        return False
    if await _is_schema_pinned_in_retention(connection, candidate.schema_name):
        return False
    if candidate.binding_manifest_digest in await _building_candidate_digests(connection, data_schema):
        return False
    if not await _has_exact_run_history(connection, data_schema, candidate):
        return False
    return not await _has_active_or_recent_run(connection, data_schema, candidate, effective_stale)


async def _has_acquired_candidate_relation_locks(connection: Any, candidate: _PricingCandidate) -> bool:
    lock_keys = [
        f"snapshot-retention:relation:{candidate.schema_name}.{name}" for name in sorted(PRICING_FACTOR_TABLES)
    ]
    for lock_key in lock_keys:
        if not await connection.fetchval(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended($1, 0))", lock_key
        ):
            return False
    return True


async def _has_older_serving_reader(connection: Any, data_schema: str, cutoff_at: datetime) -> bool:
    """Return True if another client backend holds an older MVCC snapshot or serving/catalog lock."""
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT 1
                FROM pg_catalog.pg_stat_activity a
                WHERE a.datname = current_database()
                  AND a.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
                  AND a.usesysid IS NOT NULL
                  AND a.backend_type = 'client backend'
                  AND (
                      (a.backend_xmin IS NOT NULL AND (a.xact_start IS NULL OR a.xact_start <= $2))
                      OR EXISTS (
                          SELECT 1
                          FROM pg_catalog.pg_locks l
                          WHERE l.database = a.datid
                            AND l.pid = a.pid
                            AND l.relation IN (
                                pg_catalog.to_regclass($1),
                                pg_catalog.to_regclass($3)
                            )
                            AND (a.xact_start IS NULL OR a.xact_start <= $2)
                      )
                  )
            )""",
            storage_relation(data_schema, "plan_release_serving_revision"),
            cutoff_at,
            storage_relation(data_schema, "code_catalog"),
        )
    )


async def _observe_unreferenced_cutoff(
    connection: Any,
    data_schema: str,
    candidate: _PricingCandidate,
    effective_stale: timedelta,
) -> tuple[str | None, datetime | None]:
    """Verify candidate is unreferenced without active revision writers and capture the reader-drain cutoff."""
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            await connection.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            if await _has_revision_writer_lock(connection, data_schema):
                return "deferred", None
            if not await _is_candidate_still_eligible(connection, data_schema, candidate, effective_stale):
                return "skipped", None
            cutoff_at = await connection.fetchval("SELECT pg_catalog.clock_timestamp()")
            return None, cutoff_at
    except asyncpg.InsufficientPrivilegeError:
        return "grant_missing", None
    except asyncpg.PostgresError:
        return "deferred", None


async def _drain_serving_readers_until_cutoff(
    connection: Any, data_schema: str, cutoff_at: datetime, drain_deadline: float
) -> str:
    """Wait outside locks for pre-cutoff client readers, yielding promptly if a pricing builder starts."""
    while True:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            await connection.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            if await _has_active_factor_builder(connection, data_schema):
                return "builder_active"
            if not await _has_older_serving_reader(connection, data_schema, cutoff_at):
                return "drained"
        remaining = drain_deadline - time.monotonic()
        if remaining <= 0:
            return "timed_out"
        await asyncio.sleep(min(_DRAIN_POLL_SECONDS, remaining))


async def _drop_locked_pricing_candidate(
    connection: Any,
    data_schema: str,
    candidate: _PricingCandidate,
    effective_stale: timedelta,
    cutoff_at: datetime,
) -> None:
    """Re-verify candidate under locks and drop its relations in a minimal NOWAIT critical section."""
    gen_ref = storage_relation(data_schema, "plan_pricing_factor_generation")
    schema_ident = storage_identifier(candidate.schema_name)
    table_sql = ",".join(storage_relation(candidate.schema_name, name) for name in sorted(PRICING_FACTOR_TABLES))
    async with connection.transaction():
        await connection.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
        await connection.execute(f"SET LOCAL statement_timeout = '{LOCKED_VERIFY_TIMEOUT}'")
        await connection.execute(f"LOCK TABLE {gen_ref} IN SHARE ROW EXCLUSIVE MODE NOWAIT")
        if not await _has_acquired_candidate_relation_locks(connection, candidate):
            raise _AbortRetirement("deferred")
        if not await _is_exact_pricing_schema_inventory(connection, candidate.schema_name):
            raise _AbortRetirement("skipped")
        if await _has_revision_writer_lock(connection, data_schema):
            raise _AbortRetirement("deferred")
        if await _has_older_serving_reader(connection, data_schema, cutoff_at):
            raise _AbortRetirement("deferred")
        if not await _is_candidate_still_eligible(connection, data_schema, candidate, effective_stale):
            raise _AbortRetirement("skipped")
        # Short catalog-switch critical section: all verification completed before ACCESS EXCLUSIVE.
        await connection.execute(f"SET LOCAL statement_timeout = '{CRITICAL_SECTION_TIMEOUT}'")
        await connection.execute(f"GRANT USAGE ON SCHEMA {schema_ident} TO CURRENT_USER")
        await connection.execute(f"GRANT MAINTAIN ON TABLE {table_sql} TO CURRENT_USER")
        await connection.execute(f"LOCK TABLE {table_sql} IN ACCESS EXCLUSIVE MODE NOWAIT")
        deleted_id = await connection.fetchval(
            f"DELETE FROM {gen_ref} WHERE projection_id = $1 RETURNING projection_id",
            candidate.projection_id,
        )
        if deleted_id != candidate.projection_id:
            raise _AbortRetirement("deferred")
        await connection.execute(f"DROP TABLE {table_sql} RESTRICT")
        await connection.execute(f"DROP SCHEMA IF EXISTS {schema_ident} RESTRICT")


async def _release_generation_fence(connection: Any, lock_key: str) -> None:
    try:
        await connection.fetchval("SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key)
    except BaseException:
        terminate = getattr(connection, "terminate", None)
        if callable(terminate):
            terminate()
        raise


async def _retire_single_pricing_generation(
    connection: Any,
    data_schema: str,
    candidate: _PricingCandidate,
    effective_stale: timedelta,
    *,
    drain_seconds: float = DEFAULT_DRAIN_SECONDS,
    drain_deadline: float | None = None,
    drain_state_by_key: dict[str, bool] | None = None,
) -> str:
    """Fence reattachment, drain pre-cutoff readers, verify under locks, then drop with minimal NOWAIT window."""
    effective_deadline = drain_deadline if drain_deadline is not None else time.monotonic() + max(0.0, drain_seconds)
    lock_key = pricing_generation_lock_key(candidate.projection_id)
    try:
        has_fence = await connection.fetchval(
            "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
    except asyncpg.PostgresError:
        return "deferred"
    if not has_fence:
        return "deferred"
    try:
        early_outcome, cutoff_at = await _observe_unreferenced_cutoff(
            connection, data_schema, candidate, effective_stale
        )
        if early_outcome is not None or cutoff_at is None:
            return early_outcome or "deferred"
        try:
            drain_outcome = await _drain_serving_readers_until_cutoff(
                connection, data_schema, cutoff_at, effective_deadline
            )
            if drain_outcome != "drained":
                if drain_outcome == "timed_out" and drain_state_by_key is not None:
                    drain_state_by_key["timed_out"] = True
                return "deferred"
            await _drop_locked_pricing_candidate(connection, data_schema, candidate, effective_stale, cutoff_at)
        except _AbortRetirement as abort:
            return abort.outcome
        except asyncpg.InsufficientPrivilegeError:
            return "grant_missing"
        except _CONTENTION_ERRORS:
            return "deferred"
        except asyncpg.PostgresError as error:
            _logger.warning(
                "Deferred pricing factor retirement for %s due to database error: %s", candidate.schema_name, error
            )
            return "deferred"
        return "retired"
    finally:
        await _release_generation_fence(connection, lock_key)


async def _bounded_locked_pricing_schemas(connection: Any, schema_names: list[str]) -> frozenset[str] | None:
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            await connection.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            return await _locked_pricing_schemas(connection, schema_names)
    except asyncpg.PostgresError as error:
        _logger.warning("Deferred pricing factor retirement lock preflight due to database error: %s", error)
        return None


def _build_retirement_report(
    buckets_by_outcome: dict[str, list[str]],
    retired_only_schemas: tuple[str, ...],
) -> dict[str, Any]:
    dropped_schemas = buckets_by_outcome["retired"]
    deferred_schemas = buckets_by_outcome["deferred"]
    skipped_schemas = buckets_by_outcome["skipped"]
    grant_missing_schemas = buckets_by_outcome["grant_missing"]
    remaining_schemas = buckets_by_outcome["remaining"]
    if grant_missing_schemas:
        _logger.warning(
            "Deferred pricing factor retirement for %d schema(s) due to missing grant", len(grant_missing_schemas)
        )
    if grant_missing_schemas and not dropped_schemas and not deferred_schemas and not skipped_schemas:
        return {
            "state": "deferred",
            "reason": "grant_missing",
            "schemas": [],
            "deferred": grant_missing_schemas,
            "retired_only": list(retired_only_schemas),
        }
    state = "retired" if dropped_schemas or not (deferred_schemas or grant_missing_schemas) else "deferred"
    report_by_field: dict[str, Any] = {
        "state": state,
        "schemas": dropped_schemas,
        "deferred": sorted(deferred_schemas + grant_missing_schemas),
        "retired_only": list(retired_only_schemas),
    }
    if skipped_schemas:
        report_by_field["skipped"] = sorted(skipped_schemas)
    if grant_missing_schemas:
        report_by_field["grant_missing"] = sorted(grant_missing_schemas)
    if remaining_schemas:
        report_by_field["remaining"] = sorted(remaining_schemas)
    return report_by_field


async def _execute_pricing_retirements(
    connection: Any,
    data_schema: str,
    classification: _PricingClassification,
    effective_stale: timedelta,
    *,
    max_retirements: int | None = None,
    drain_seconds: float = DEFAULT_DRAIN_SECONDS,
) -> dict[str, Any]:
    """Execute per-candidate retirements up to an optional canary cap."""
    candidate_schemas = [candidate.schema_name for candidate in classification.eligible_candidates]
    locked_schemas = await _bounded_locked_pricing_schemas(connection, candidate_schemas)
    if locked_schemas is None:
        return {
            "state": "deferred",
            "reason": "database_error",
            "schemas": [],
            "deferred": candidate_schemas,
            "retired_only": list(classification.retired_only_schemas),
        }
    buckets_by_outcome: dict[str, list[str]] = {
        "retired": [],
        "deferred": [],
        "skipped": [],
        "grant_missing": [],
        "remaining": [],
    }
    shared_drain_deadline = time.monotonic() + max(0.0, drain_seconds)
    drain_state_by_key = {"timed_out": False}
    for candidate in classification.eligible_candidates:
        if max_retirements is not None and len(buckets_by_outcome["retired"]) >= max_retirements:
            buckets_by_outcome["remaining"].append(candidate.schema_name)
            continue
        if candidate.schema_name in locked_schemas or drain_state_by_key["timed_out"]:
            buckets_by_outcome["deferred"].append(candidate.schema_name)
            continue
        outcome = await _retire_single_pricing_generation(
            connection,
            data_schema,
            candidate,
            effective_stale,
            drain_deadline=shared_drain_deadline,
            drain_state_by_key=drain_state_by_key,
        )
        buckets_by_outcome[outcome].append(candidate.schema_name)
    return _build_retirement_report(buckets_by_outcome, classification.retired_only_schemas)


async def _preflight_and_classify(
    connection: Any, data_schema: str, effective_stale: timedelta
) -> tuple[dict[str, Any] | None, _PricingClassification | None]:
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'")
            await connection.execute(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'")
            for table_name in ("plan_pricing_factor_generation", "plan_release_serving_revision", "import_run"):
                if not await _has_relation(connection, storage_relation(data_schema, table_name)):
                    return {
                        "state": "skipped",
                        "reason": "pricing_tables_missing",
                        "schemas": [],
                        "retired_only": [],
                    }, None
            if await _has_active_factor_builder(connection, data_schema):
                return {"state": "deferred", "reason": "factor_build_active", "schemas": [], "retired_only": []}, None
            return None, await _classify_pricing_generations(connection, data_schema, effective_stale)
    except asyncpg.InsufficientPrivilegeError as error:
        _logger.warning("Deferred pricing factor retention classification due to missing grant: %s", error)
        return {"state": "deferred", "reason": "grant_missing", "schemas": [], "retired_only": []}, None
    except _CONTENTION_ERRORS:
        return {"state": "deferred", "reason": "lock_or_timeout_busy", "schemas": [], "retired_only": []}, None
    except asyncpg.PostgresError as error:
        _logger.warning("Deferred pricing factor retention classification due to database error: %s", error)
        return {"state": "deferred", "reason": "database_error", "schemas": [], "retired_only": []}, None


def _validate_retention_bounds(max_retirements: int | None, drain_seconds: float) -> None:
    if max_retirements is not None and max_retirements < 1:
        raise ValueError("max_retirements must be at least 1")
    if not math.isfinite(drain_seconds) or not 0 <= drain_seconds <= 3600:
        raise ValueError("drain_seconds must be between 0 and 3600")


async def retire_superseded_pricing_factor_generations(
    connection: Any,
    *,
    data_schema: str = "mrf",
    stale_after: timedelta = DEFAULT_STALE_AFTER,
    should_execute: bool = False,
    allow_destructive_drop: bool | None = None,
    max_retirements: int | None = None,
    drain_seconds: float = DEFAULT_DRAIN_SECONDS,
) -> dict[str, Any]:
    """Retire unreferenced factorized pricing schemas without blocking serving reads or rollback."""
    storage_identifier(data_schema)
    _validate_retention_bounds(max_retirements, drain_seconds)
    effective_stale = max(stale_after, MIN_STALE_AFTER)
    is_drop_enabled = (
        os.getenv(ALLOW_PRICING_FACTOR_DROP_ENV) == "1"
        if allow_destructive_drop is None
        else allow_destructive_drop is True
    )
    lock_key = PRICING_SWEEP_LOCK_PREFIX + data_schema
    try:
        is_sweep_locked = bool(
            await connection.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key)
        )
    except asyncpg.PostgresError as error:
        _logger.warning("Deferred pricing factor retention sweep lock due to database error: %s", error)
        return {"state": "deferred", "reason": "database_error", "schemas": [], "retired_only": []}
    if not is_sweep_locked:
        return {"state": "deferred", "reason": "sweep_lock_busy", "schemas": [], "retired_only": []}
    try:
        early_report, classification = await _preflight_and_classify(connection, data_schema, effective_stale)
        if early_report is not None or classification is None:
            return early_report or {"state": "deferred", "reason": "database_error", "schemas": [], "retired_only": []}
        anomalies_by_kind = {kind: names for kind, names in classification.anomalies_by_kind.items() if names}
        if not should_execute or not is_drop_enabled:
            report_by_field: dict[str, Any] = {
                "state": "listed",
                "schemas": [candidate.schema_name for candidate in classification.eligible_candidates],
                "retired_only": list(classification.retired_only_schemas),
            }
            if should_execute and not is_drop_enabled:
                report_by_field["reason"] = "destructive_drop_disabled"
        else:
            report_by_field = await _execute_pricing_retirements(
                connection,
                data_schema,
                classification,
                effective_stale,
                max_retirements=max_retirements,
                drain_seconds=drain_seconds,
            )
        if anomalies_by_kind:
            report_by_field["anomalies"] = anomalies_by_kind
        return report_by_field
    finally:
        with suppress(Exception):
            await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)
