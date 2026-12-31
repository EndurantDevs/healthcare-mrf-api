# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-blocking storage retention sweep for retired generations, catalogs, and build schemas."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import re
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid5

import asyncpg

from db.plan_release_storage import storage_identifier, storage_relation
from db.registry_schema import registry_schema
from process.network_generation_retirement import (
    NetworkGenerationRetirementError,
    retire_superseded_network_generations,
)
from process.plan_pricing_factor_retention import retire_superseded_pricing_factor_generations
from process.provider_geo_search import retire_provider_geo_search_generations
from process.registry_fhir_catalog_retention import (
    STALE_AFTER,
    SUPERSEDED_AFTER,
    retire_unpublished_fhir_catalog_candidates,
)
from process.registry_publication_consumer import _REJECT_CANDIDATES_SQL
from process.registry_source_inventory_contract import RegistrySourceInventoryError

_logger = logging.getLogger(__name__)
DEFAULT_KEEP_RECENT = 2
DEFAULT_STALE_HOURS = int(STALE_AFTER.total_seconds() // 3600)
DEFAULT_DRAIN_SECONDS = 30.0
LOCK_TIMEOUT = "500ms"
_REJECTED_PUBLICATION_RESULT_JSON = '{"error":{"code":"registry_publication_rejected"}}'
_SWEEP_LOCK_PREFIX = "storage-retention-sweep:"
_RETAINED_ADDRESS_REGEX = r"^entity_address_unified_(?:retained_[0-9a-f]{24}|prev_[0-9a-z_]+)$"
_DIRECTORY_EDITION_REGEX = r"^directory_edition_[0-9a-f]{32}$"
_FORMULARY_EDITION_REGEX = r"^formulary_edition_[0-9a-f]{32}$"
_FHIR_CATALOG_REGEX = r"^fhir_catalog_[0-9a-f]{32}$"
_ORPHAN_SCHEMA_REGEX = (
    r"^(?:(?:registry_fhir_typed|registry_native_provider|registry_fhir_capture|"
    r"registry_fhir_witness|network_bootstrap)_[0-9a-f]{32}|"
    r"network_bootstrap_(?:access|prior)_[0-9a-f]{32})$"
)
_OPENADDRESSES_RECOVERY_REGEX = r"^openaddresses_geocode_(?:stage|new)"
_REFERENCE_TOKEN_REGEX = re.compile(
    r"(?:entity_address_unified_(?:retained_[0-9a-f]{24}|prev_[0-9a-z_]+)|"
    r"directory_edition_[0-9a-f]{32}|"
    r"formulary_edition_[0-9a-f]{32}|"
    r"fhir_catalog_[0-9a-f]{32}|"
    r"(?:registry_fhir_typed|registry_native_provider|registry_fhir_capture|"
    r"registry_fhir_witness|network_bootstrap)_[0-9a-f]{32}|"
    r"network_bootstrap_(?:access|prior)_[0-9a-f]{32})"
)
_DEFERRED_ERRORS = (
    asyncpg.LockNotAvailableError,
    asyncpg.QueryCanceledError,
    asyncpg.DependentObjectsStillExistError,
    asyncpg.InsufficientPrivilegeError,
)


async def _has_relation(connection: Any, qualified_name: str) -> bool:
    return await connection.fetchval("SELECT pg_catalog.to_regclass($1) IS NOT NULL", qualified_name) is True


_ACTIVE_REQUEST_PREDICATE = "state='queued' OR (state='running' AND lease_expires_at>clock_timestamp())"
ACTIVE_TRANSFER_LOCK_KEY = "storage-retention-sweep:active-transfer"


async def _has_active_snapshot_transfer(connection: Any) -> bool:
    """Return True when another session holds the shared active-transfer advisory lock."""
    is_idle = bool(
        await connection.fetchval(
            "SELECT pg_try_advisory_lock(hashtextextended($1,0))",
            ACTIVE_TRANSFER_LOCK_KEY,
        )
    )
    if not is_idle:
        return True
    await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", ACTIVE_TRANSFER_LOCK_KEY)
    return False


async def _has_transfer_xact_lock(connection: Any) -> bool:
    """Acquire the exclusive active-transfer xact advisory lock without blocking."""
    return bool(
        await connection.fetchval(
            "SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))",
            ACTIVE_TRANSFER_LOCK_KEY,
        )
    )


async def _has_active_publication_request(connection: Any, control_ident: str) -> bool:
    table_ref = f"{control_ident}.registry_publication_request"
    if not await _has_relation(connection, table_ref):
        return False
    return bool(await connection.fetchval(f"SELECT EXISTS(SELECT FROM {table_ref} WHERE {_ACTIVE_REQUEST_PREDICATE})"))


async def _locked_table_names(connection: Any, schema_name: str, table_names: list[str]) -> frozenset[str]:
    if not table_names:
        return frozenset()
    lock_entries = await connection.fetch(
        """SELECT DISTINCT c.relname
        FROM pg_catalog.pg_locks l
        JOIN pg_catalog.pg_class c ON c.oid=l.relation
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
          AND l.locktype='relation' AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
          AND n.nspname=$1 AND c.relname=ANY($2::text[])""",
        schema_name,
        table_names,
    )
    return frozenset(lock_entry["relname"] for lock_entry in lock_entries)


async def _locked_schema_names(connection: Any, schema_names: list[str]) -> frozenset[str]:
    if not schema_names:
        return frozenset()
    lock_entries = await connection.fetch(
        """SELECT DISTINCT n.nspname
        FROM pg_catalog.pg_locks l
        JOIN pg_catalog.pg_class c ON c.oid=l.relation
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        WHERE l.database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())
          AND l.locktype='relation' AND l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
          AND n.nspname=ANY($1::text[])""",
        schema_names,
    )
    return frozenset(lock_entry["nspname"] for lock_entry in lock_entries)


def _log_deferred_drop(kind: str, target: str, error: Exception) -> None:
    if isinstance(error, asyncpg.InsufficientPrivilegeError):
        _logger.warning("Deferred retention drop of %s %s due to insufficient privilege: %s", kind, target, error)


async def _has_dropped_table_restrict(connection: Any, schema_name: str, table_name: str) -> bool:
    relation_ref = storage_relation(schema_name, table_name)
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            await connection.execute(f"DROP TABLE IF EXISTS {relation_ref} RESTRICT")
    except _DEFERRED_ERRORS as error:
        _log_deferred_drop("table", relation_ref, error)
        return False
    return True


async def _drop_schema_objects_in_tx(connection: Any, schema_name: str) -> None:
    schema_ident = storage_identifier(schema_name)
    await connection.execute(f"GRANT USAGE ON SCHEMA {schema_ident} TO CURRENT_USER")
    view_entries = await connection.fetch(
        "SELECT c.relname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind='v' ORDER BY c.relname",
        schema_name,
    )
    if view_entries:
        view_sql = ",".join(storage_relation(schema_name, entry["relname"]) for entry in view_entries)
        await connection.execute(f"DROP VIEW {view_sql} RESTRICT")
    table_entries = await connection.fetch(
        "SELECT c.relname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind IN ('r','p') AND NOT c.relispartition ORDER BY c.relname",
        schema_name,
    )
    if table_entries:
        table_sql = ",".join(storage_relation(schema_name, entry["relname"]) for entry in table_entries)
        await connection.execute(f"DROP TABLE {table_sql} RESTRICT")
    await connection.execute(f"DROP SCHEMA IF EXISTS {schema_ident} RESTRICT")


async def _has_dropped_schema_restrict(connection: Any, schema_name: str) -> bool:
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            await _drop_schema_objects_in_tx(connection, schema_name)
    except _DEFERRED_ERRORS as error:
        _log_deferred_drop("schema", schema_name, error)
        return False
    return True


def _extract_tokens(text_blob: str | None, found_tokens: set[str]) -> None:
    if isinstance(text_blob, str) and text_blob:
        found_tokens.update(_REFERENCE_TOKEN_REGEX.findall(text_blob))


def _add_capture_edition_token(edition_id: Any, found_tokens: set[str]) -> None:
    if edition_id is None:
        return
    raw_text = str(edition_id)
    _extract_tokens(raw_text, found_tokens)
    try:
        found_tokens.add("registry_fhir_capture_" + UUID(raw_text).hex)
    except ValueError:
        return


async def _request_address_tables(connection: Any, control_ident: str, data_schema: str) -> frozenset[str] | None:
    """Name the retained address tables unfinished publication requests chose, or None when that is unknown.

    An active request that names neither the live edition nor a noted retained one keeps every table.
    """
    from process.network_address_artifact import current_address_descriptor, noted_address_editions

    request_table = f"{control_ident}.registry_publication_request"
    if not await _has_relation(connection, request_table):
        return frozenset()
    request_entries = await connection.fetch(
        "SELECT command_json->>'address_artifact_sha256' AS artifact_sha256,"
        f"({_ACTIVE_REQUEST_PREDICATE}) AS is_active FROM {request_table} WHERE state IN ('queued','running')"
    )
    if not request_entries:
        return frozenset()
    retired = await noted_address_editions(connection, data_schema)
    table_by_artifact = {descriptor["descriptor_sha256"]: name for name, descriptor in retired.items()}
    live_artifact = None
    if any(entry["is_active"] and entry["artifact_sha256"] not in table_by_artifact for entry in request_entries):
        try:
            live_artifact = (await current_address_descriptor(connection, data_schema))["descriptor_sha256"]
        except (asyncpg.PostgresError, ValueError, RuntimeError) as error:
            _logger.warning("Deferred retained address cleanup; the live edition is unreadable: %s", error)
            return None
    chosen_tables = set()
    for entry in request_entries:
        artifact = entry["artifact_sha256"]
        if artifact in table_by_artifact:
            chosen_tables.add(table_by_artifact[artifact])
        elif entry["is_active"] and (artifact is None or artifact != live_artifact):
            return None
    return frozenset(chosen_tables)


async def _collect_candidate_tokens(
    connection: Any, control_ident: str, found_tokens: set[str], *, reads_build_tables: bool = True
) -> None:
    candidate_table = f"{control_ident}.network_membership_candidate"
    if not await _has_relation(connection, candidate_table):
        return
    candidate_entries = await connection.fetch(
        f"SELECT schema_name,validation_json::text AS validation_text,"
        f"source_recipes_json::text AS recipes_text FROM {candidate_table} WHERE state<>'rejected'"
    )
    for candidate_entry in candidate_entries:
        _extract_tokens(candidate_entry["validation_text"], found_tokens)
        _extract_tokens(candidate_entry["recipes_text"], found_tokens)
        candidate_schema = candidate_entry["schema_name"]
        if not reads_build_tables or not isinstance(candidate_schema, str):
            continue
        for aux_table in ("network_source_inventory", "network_source_contribution"):
            aux_ref = storage_relation(candidate_schema, aux_table)
            if not await _has_relation(connection, aux_ref):
                continue
            token_entries = await connection.fetch(
                f"SELECT DISTINCT (regexp_matches(entry::text,$1,'g'))[1] AS token FROM {aux_ref} entry",
                _REFERENCE_TOKEN_REGEX.pattern,
            )
            found_tokens.update(entry["token"] for entry in token_entries if entry["token"])


async def _collect_catalog_and_retention_tokens(connection: Any, control_ident: str, found_tokens: set[str]) -> None:
    catalog_table = f"{control_ident}.registry_fhir_catalog_snapshot"
    catalog_schemas: set[str] = set()
    if await _has_relation(connection, catalog_table):
        catalog_entries = await connection.fetch(f"SELECT schema_name FROM {catalog_table}")
        catalog_schemas.update(
            entry["schema_name"] for entry in catalog_entries if isinstance(entry["schema_name"], str)
        )
    # A catalog still being prepared is not registered yet but already pins the editions it inventoried.
    namespace_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1", _FHIR_CATALOG_REGEX
    )
    catalog_schemas.update(entry["nspname"] for entry in namespace_entries)
    for catalog_schema in sorted(catalog_schemas):
        source_ref = storage_relation(catalog_schema, "registry_fhir_catalog_source")
        if not await _has_relation(connection, source_ref):
            continue
        token_entries = await connection.fetch(
            f"SELECT DISTINCT (regexp_matches(descriptor_json::text,$1,'g'))[1] AS token FROM {source_ref}",
            _REFERENCE_TOKEN_REGEX.pattern,
        )
        found_tokens.update(entry["token"] for entry in token_entries if entry["token"])
    await _collect_snapshot_retention_tokens(connection, found_tokens)


async def _collect_snapshot_retention_tokens(connection: Any, found_tokens: set[str]) -> None:
    for retention_table in ("hp_snapshot_retention.relation", "hp_snapshot_retention.preparation_relation"):
        if not await _has_relation(connection, retention_table):
            continue
        retention_entries = await connection.fetch(f"SELECT DISTINCT schema_name,relation_name FROM {retention_table}")
        for entry in retention_entries:
            _extract_tokens(entry["schema_name"], found_tokens)
            _extract_tokens(entry["relation_name"], found_tokens)


async def _collect_registry_record_tokens(connection: Any, control_ident: str, found_tokens: set[str]) -> None:
    approved_table = f"{control_ident}.registry_approved_record"
    if await _has_relation(connection, approved_table):
        token_entries = await connection.fetch(
            f"SELECT DISTINCT (regexp_matches(record_json::text,$1,'g'))[1] AS token "
            f"FROM {approved_table} WHERE coalesce(record_json->'archived','false'::jsonb)<>'true'::jsonb",
            _REFERENCE_TOKEN_REGEX.pattern,
        )
        found_tokens.update(entry["token"] for entry in token_entries if entry["token"])
        edition_entries = await connection.fetch(
            f"SELECT DISTINCT record_json->>'edition_id' AS edition_id "
            f"FROM {approved_table} WHERE record_kind='network_binding' "
            "AND coalesce(record_json->'archived','false'::jsonb)<>'true'::jsonb "
            "AND record_json ? 'edition_id'"
        )
        for entry in edition_entries:
            _add_capture_edition_token(entry["edition_id"], found_tokens)
    binding_table = f"{control_ident}.registry_network_binding"
    if await _has_relation(connection, binding_table):
        binding_entries = await connection.fetch(f"SELECT DISTINCT edition_id FROM {binding_table} WHERE NOT archived")
        for entry in binding_entries:
            _add_capture_edition_token(entry["edition_id"], found_tokens)


async def _collect_referenced_tokens(connection: Any, control_ident: str) -> frozenset[str]:
    found_tokens: set[str] = set()
    await _collect_candidate_tokens(connection, control_ident, found_tokens)
    await _collect_catalog_and_retention_tokens(connection, control_ident, found_tokens)
    await _collect_registry_record_tokens(connection, control_ident, found_tokens)
    return frozenset(found_tokens)


async def _collect_address_tokens(connection: Any, control_ident: str) -> frozenset[str]:
    """Collect every record that can name a retained address table, without reading a running build's tables."""
    found_tokens: set[str] = set()
    await _collect_candidate_tokens(connection, control_ident, found_tokens, reads_build_tables=False)
    await _collect_snapshot_retention_tokens(connection, found_tokens)
    await _collect_registry_record_tokens(connection, control_ident, found_tokens)
    return frozenset(found_tokens)


async def _reject_abandoned_candidates(connection: Any, control_ident: str) -> list[str]:
    """Reject unfinished builds of rejected requests; the publication worker drops their schemas."""
    open_entries = await connection.fetch(
        f"SELECT dataset_id FROM {control_ident}.network_membership_candidate "
        "WHERE state NOT IN ('published','rejected')"
    )
    open_dataset_ids = {entry["dataset_id"] for entry in open_entries}
    if not open_dataset_ids:
        return []
    request_entries = await connection.fetch(
        f"SELECT request_id::text AS request_id FROM {control_ident}.registry_publication_request "
        "WHERE state='rejected'"
    )
    rejected_schemas: list[str] = []
    for entry in request_entries:
        dataset_id = uuid5(UUID(entry["request_id"]), "dataset")
        if dataset_id in open_dataset_ids:
            candidate_entries = await connection.fetch(_REJECT_CANDIDATES_SQL.format(control=control_ident), dataset_id)
            rejected_schemas.extend(candidate_entry["schema_name"] for candidate_entry in candidate_entries)
    return sorted(rejected_schemas)


async def _sweep_expired_publication_requests(
    connection: Any, control_schema: str, stale_after: timedelta, *, should_execute: bool
) -> dict[str, Any]:
    """Reject stale expired-lease running publication requests superseded by a newer serving head, with their builds."""
    control_ident = storage_identifier(control_schema)
    control_table = f"{control_ident}.network_serving_control"
    request_table = f"{control_ident}.registry_publication_request"
    if not (await _has_relation(connection, control_table) and await _has_relation(connection, request_table)):
        return {"state": "skipped", "reason": "control_table_missing", "request_ids": []}
    head_generation = await connection.fetchval(f"SELECT generation_id FROM {control_table} WHERE id=1")
    if head_generation is None:
        return {"state": "skipped", "reason": "head_missing", "request_ids": []}
    head_metadata = await connection.fetchval(f"SELECT metadata_generation FROM {control_table} WHERE id=1")
    predicate = (
        "state='running' AND lease_expires_at < clock_timestamp() - $1::interval AND ("
        "(command_json->>'expected_serving_generation' ~ '^[0-9]+$' "
        "AND (command_json->>'expected_serving_generation')::bigint < $2::bigint) "
        "OR ($3::text IS NOT NULL AND command_json->>'expected_metadata_generation' IS NOT NULL "
        "AND command_json->>'expected_metadata_generation' <> $3::text))"
    )
    if not should_execute:
        try:
            entries = await connection.fetch(
                f"SELECT request_id::text AS request_id FROM {request_table} WHERE {predicate} ORDER BY request_id",
                stale_after,
                head_generation,
                head_metadata,
            )
        except asyncpg.InsufficientPrivilegeError:
            return {"state": "deferred", "reason": "publication_request_unreadable", "request_ids": []}
        return {"state": "listed", "request_ids": [entry["request_id"] for entry in entries]}
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            entries = await connection.fetch(
                f"UPDATE {request_table} SET state='rejected',lease_id=NULL,lease_expires_at=NULL,"
                f"result_json='{_REJECTED_PUBLICATION_RESULT_JSON}'::jsonb,updated_at=clock_timestamp() "
                f"WHERE {predicate} RETURNING request_id::text AS request_id",
                stale_after,
                head_generation,
                head_metadata,
            )
            rejected_schemas = await _reject_abandoned_candidates(connection, control_ident)
    except asyncpg.InsufficientPrivilegeError:
        return {"state": "deferred", "reason": "publication_request_unreadable", "request_ids": []}
    except _DEFERRED_ERRORS:
        return {"state": "deferred", "reason": "lock_busy", "request_ids": []}
    return {
        "state": "retired",
        "request_ids": sorted(entry["request_id"] for entry in entries),
        "rejected_candidate_schemas": rejected_schemas,
    }


async def _sweep_network_generations(
    connection: Any,
    control_schema: str,
    keep_recent: int,
    *,
    drain_seconds: float = DEFAULT_DRAIN_SECONDS,
    should_execute: bool,
) -> dict[str, Any]:
    control_ident = storage_identifier(control_schema)
    control_table = f"{control_ident}.network_serving_control"
    if not (
        await _has_relation(connection, control_table)
        and await _has_relation(connection, f"{control_ident}.network_serving_manifest")
        and await _has_relation(connection, f"{control_ident}.network_membership_candidate")
    ):
        return {"state": "skipped", "reason": "control_table_missing"}
    head_generation = await connection.fetchval(f"SELECT generation_id FROM {control_table} WHERE id=1")
    if head_generation is None:
        return {"state": "skipped", "reason": "head_missing"}
    if await _has_active_snapshot_transfer(connection):
        return {"state": "deferred", "reason": "snapshot_transfer_active"}
    try:
        return await retire_superseded_network_generations(
            connection,
            keep_recent=keep_recent,
            control_schema=control_schema,
            execute=should_execute,
            drain_timeout_seconds=drain_seconds,
        )
    except NetworkGenerationRetirementError as error:
        return {"state": "deferred", "reason": str(error)}
    except (asyncpg.InsufficientPrivilegeError, RegistrySourceInventoryError) as error:
        # An unpublished build grants no read access, and its inventory may be newer than this code.
        _logger.warning("Deferred network generation retirement due to an unreadable candidate: %s", error)
        return {"state": "deferred", "reason": "candidate_unreadable"}


async def _sweep_unpublished_catalogs(
    connection: Any, control_schema: str, stale_after: timedelta, *, should_execute: bool
) -> dict[str, Any]:
    control_ident = storage_identifier(control_schema)
    if not (
        await _has_relation(connection, "hp_snapshot_retention.preparation")
        and await _has_relation(connection, f"{control_ident}.registry_fhir_catalog_snapshot")
    ):
        return {"state": "skipped", "reason": "catalog_tables_missing"}
    try:
        return await retire_unpublished_fhir_catalog_candidates(
            connection,
            control_schema=control_schema,
            stale_after=stale_after,
            execute=should_execute,
        )
    except asyncpg.InsufficientPrivilegeError:
        return {"state": "deferred", "reason": "publication_request_unreadable", "schemas": []}


async def _superseded_catalog_entries(connection: Any, control_ident: str) -> list[Any]:
    snapshot_table = f"{control_ident}.registry_fhir_catalog_snapshot"
    control_table = f"{control_ident}.network_serving_control"
    candidate_table = f"{control_ident}.network_membership_candidate"
    if not (
        await _has_relation(connection, snapshot_table)
        and await _has_relation(connection, control_table)
        and await _has_relation(connection, candidate_table)
    ):
        return []
    has_retention_rel = await _has_relation(connection, "hp_snapshot_retention.relation")
    retention_clause = (
        " AND NOT EXISTS(SELECT FROM hp_snapshot_retention.relation r WHERE r.schema_name=s.schema_name)"
        if has_retention_rel
        else ""
    )
    return await connection.fetch(
        f"""SELECT s.metadata_generation,s.schema_name
        FROM {snapshot_table} s
        WHERE s.published_at IS NOT NULL
          AND s.schema_name ~ '^fhir_catalog_[0-9a-f]{{32}}$'
          AND s.metadata_generation IS DISTINCT FROM (SELECT c.metadata_generation FROM {control_table} c WHERE c.id=1)
          AND NOT EXISTS(
            SELECT FROM {candidate_table} m
            WHERE m.state<>'rejected' AND m.source_generations->>'fhir_catalog'=s.metadata_generation
          )
          AND NOT EXISTS(
            SELECT FROM {snapshot_table} child
            WHERE child.published_at IS NULL
              AND child.custody_json#>>'{{preparation,previous_metadata_generation}}'=s.metadata_generation
          ){retention_clause}
        ORDER BY s.schema_name"""
    )


async def _has_retired_superseded_catalog(
    connection: Any, control_ident: str, metadata_generation: str, schema_name: str
) -> bool:
    has_prep = await _has_relation(connection, "hp_snapshot_retention.preparation")
    lock_tables = [
        f"{control_ident}.network_serving_control",
        f"{control_ident}.registry_fhir_catalog_snapshot",
        f"{control_ident}.network_membership_candidate",
    ]
    if has_prep:
        lock_tables.extend(
            [
                "hp_snapshot_retention.preparation",
                "hp_snapshot_retention.preparation_relation",
                "hp_snapshot_retention.preparation_claim",
            ]
        )
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            await connection.execute("LOCK TABLE " + ",".join(lock_tables) + " IN SHARE ROW EXCLUSIVE MODE NOWAIT")
            still_eligible = await _superseded_catalog_entries(connection, control_ident)
            if not any(entry["metadata_generation"] == metadata_generation for entry in still_eligible):
                return False
            if has_prep:
                prep_id = UUID(schema_name.removeprefix("fhir_catalog_"))
                for prep_table in ("preparation_relation", "preparation_claim", "preparation"):
                    await connection.execute(
                        f"DELETE FROM hp_snapshot_retention.{prep_table} WHERE preparation_id=$1", prep_id
                    )
            await connection.execute(
                f"DELETE FROM {control_ident}.registry_fhir_catalog_snapshot WHERE metadata_generation=$1",
                metadata_generation,
            )
            await _drop_schema_objects_in_tx(connection, schema_name)
    except _DEFERRED_ERRORS:
        return False
    return True


async def _sweep_superseded_published_catalogs(
    connection: Any, control_schema: str, *, should_execute: bool
) -> dict[str, Any]:
    control_ident = storage_identifier(control_schema)
    try:
        has_active_request = await _has_active_publication_request(connection, control_ident)
    except asyncpg.InsufficientPrivilegeError:
        return {"state": "deferred", "reason": "publication_request_unreadable", "schemas": []}
    if has_active_request:
        return {"state": "deferred", "reason": "publication_request_active", "schemas": []}
    if await _has_active_snapshot_transfer(connection):
        return {"state": "deferred", "reason": "snapshot_transfer_active", "schemas": []}
    eligible_entries = await _superseded_catalog_entries(connection, control_ident)
    eligible_schemas = [entry["schema_name"] for entry in eligible_entries]
    if not should_execute:
        return {"state": "listed", "schemas": eligible_schemas}
    locked_schemas = await _locked_schema_names(connection, eligible_schemas)
    dropped_schemas: list[str] = []
    deferred_schemas: list[str] = []
    for entry in eligible_entries:
        schema_name = entry["schema_name"]
        if schema_name in locked_schemas:
            deferred_schemas.append(schema_name)
            continue
        is_dropped = await _has_retired_superseded_catalog(
            connection, control_ident, entry["metadata_generation"], schema_name
        )
        (dropped_schemas if is_dropped else deferred_schemas).append(schema_name)
    return {"state": "retired", "schemas": dropped_schemas, "deferred": deferred_schemas}


async def _retained_address_tables(connection: Any, data_schema: str) -> list[str]:
    table_entries = await connection.fetch(
        """SELECT c.relname FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname=$1 AND c.relkind='r' AND c.relname ~ $2 ORDER BY c.relname""",
        data_schema,
        _RETAINED_ADDRESS_REGEX,
    )
    return [entry["relname"] for entry in table_entries]


async def _sweep_retained_address_tables(
    connection: Any,
    data_schema: str,
    retained_tables: list[str],
    referenced_tokens: frozenset[str],
    *,
    should_execute: bool,
) -> dict[str, Any]:
    candidate_tables = [table_name for table_name in retained_tables if table_name not in referenced_tokens]
    if not should_execute:
        return {"state": "listed", "tables": candidate_tables}
    locked_tables = await _locked_table_names(connection, data_schema, candidate_tables)
    dropped_tables: list[str] = []
    deferred_tables: list[str] = []
    for table_name in candidate_tables:
        if table_name in locked_tables:
            deferred_tables.append(table_name)
            continue
        is_dropped = await _has_dropped_table_restrict(connection, data_schema, table_name)
        (dropped_tables if is_dropped else deferred_tables).append(table_name)
    return {"state": "retired", "tables": dropped_tables, "deferred": deferred_tables}


async def _sweep_openaddresses_old(connection: Any, data_schema: str, *, should_execute: bool) -> dict[str, Any]:
    live_ref = storage_relation(data_schema, "openaddresses_geocode")
    old_ref = storage_relation(data_schema, "openaddresses_geocode_old")
    if not (await _has_relation(connection, live_ref) and await _has_relation(connection, old_ref)):
        return {"state": "noop", "tables": []}
    has_recovery_table = bool(
        await connection.fetchval(
            """SELECT EXISTS(
                SELECT FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=$1 AND c.relkind IN ('r','p') AND c.relname ~ $2
            )""",
            data_schema,
            _OPENADDRESSES_RECOVERY_REGEX,
        )
    )
    if has_recovery_table:
        return {"state": "deferred", "reason": "recovery_table_present", "tables": []}
    if not should_execute:
        return {"state": "listed", "tables": ["openaddresses_geocode_old"]}
    if "openaddresses_geocode_old" in await _locked_table_names(connection, data_schema, ["openaddresses_geocode_old"]):
        return {"state": "deferred", "tables": [], "deferred": ["openaddresses_geocode_old"]}
    is_dropped = await _has_dropped_table_restrict(connection, data_schema, "openaddresses_geocode_old")
    return {
        "state": "retired",
        "tables": ["openaddresses_geocode_old"] if is_dropped else [],
        "deferred": [] if is_dropped else ["openaddresses_geocode_old"],
    }


async def _is_stale_published_directory_edition(connection: Any, schema_name: str, stale_after: timedelta) -> bool:
    header_ref = storage_relation(schema_name, "provider_directory_endpoint_dataset")
    if not await _has_relation(connection, header_ref):
        return False
    return bool(
        await connection.fetchval(
            f"""SELECT
                EXISTS(SELECT FROM {header_ref} WHERE status='published' AND published_at IS NOT NULL
                  AND published_at < clock_timestamp() - $1::interval)
                AND NOT EXISTS(SELECT FROM {header_ref} WHERE published_at IS NULL
                  OR published_at >= clock_timestamp() - $1::interval)""",
            stale_after,
        )
    )


async def _is_stale_untracked_formulary_edition(
    connection: Any,
    schema_name: str,
    stale_after: timedelta,
) -> bool:
    header_ref = storage_relation(schema_name, "edition_header")
    try:
        if not await _has_relation(connection, header_ref):
            return True
        return bool(
            await connection.fetchval(
                f"SELECT EXISTS ("
                f"  SELECT 1 FROM {header_ref} "
                f"  WHERE coalesce(published_at, cutoff_at) < clock_timestamp() - $1::interval"
                f")",
                stale_after,
            )
        )
    except asyncpg.InsufficientPrivilegeError:
        return False


async def _formulary_edition_candidates(
    connection: Any,
    active_editions: set[str],
    referenced_tokens: frozenset[str],
    stale_after: timedelta,
) -> tuple[list[str], bool]:
    build_ref = "formulary_editions.edition_build"
    has_build_table = await _has_relation(connection, build_ref)
    build_state_by_schema: dict[str, tuple[str, bool]] = {}
    if has_build_table:
        build_entries = await connection.fetch(
            f"SELECT schema_name, status, "
            f"(coalesce(retired_at, updated_at, created_at) < clock_timestamp() - $1::interval) AS is_stale "
            f"FROM {build_ref}",
            stale_after,
        )
        for entry in build_entries:
            build_state_by_schema[str(entry["schema_name"])] = (str(entry["status"]), bool(entry["is_stale"]))

    schema_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname",
        _FORMULARY_EDITION_REGEX,
    )
    candidate_schemas: list[str] = []
    for entry in schema_entries:
        schema_name = str(entry["nspname"])
        if schema_name in active_editions or schema_name in referenced_tokens:
            continue
        if schema_name in build_state_by_schema:
            build_status, is_stale = build_state_by_schema[schema_name]
            if is_stale or build_status in {"retired", "failed"}:
                candidate_schemas.append(schema_name)
        elif await _is_stale_untracked_formulary_edition(connection, schema_name, stale_after):
            candidate_schemas.append(schema_name)
    return candidate_schemas, has_build_table


async def _is_formulary_build_row_protected(
    connection: Any,
    schema_name: str,
    stale_after: timedelta,
) -> bool:
    build_entry = await connection.fetchrow(
        "SELECT status, "
        "(coalesce(retired_at, updated_at, created_at) < clock_timestamp() - $2::interval) AS is_stale "
        "FROM formulary_editions.edition_build WHERE schema_name = $1 FOR UPDATE NOWAIT",
        schema_name,
        stale_after,
    )
    if build_entry is None:
        return False
    build_status = str(build_entry["status"])
    is_stale = bool(build_entry["is_stale"])
    return build_status == "published" or (build_status not in {"retired", "failed"} and not is_stale)


async def _drop_formulary_edition_atomically(
    connection: Any,
    schema_name: str,
    stale_after: timedelta,
    *,
    has_build_table: bool,
) -> str:
    """Re-verify locks, pointer membership, and staleness before dropping one formulary edition."""
    from process.formulary_fhir.edition_schema import edition_build_lock_key, edition_lifecycle_lock_key

    lifecycle_key = edition_lifecycle_lock_key(schema_name)
    build_key = edition_build_lock_key(schema_name)
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            has_lifecycle_lock = bool(
                await connection.fetchval("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", lifecycle_key)
            )
            has_build_lock = bool(
                await connection.fetchval("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", build_key)
            )
            if not (has_lifecycle_lock and has_build_lock):
                return "deferred"
            if not await _has_transfer_xact_lock(connection):
                return "deferred"
            is_pointer_active = bool(
                await connection.fetchval(
                    "SELECT EXISTS ("
                    "  SELECT 1 FROM formulary_editions.current_edition "
                    "  WHERE schema_name = $1 OR previous_schema_name = $1"
                    ")",
                    schema_name,
                )
            )
            if is_pointer_active:
                return "skipped"
            if has_build_table and await _is_formulary_build_row_protected(connection, schema_name, stale_after):
                return "skipped"
            await _drop_schema_objects_in_tx(connection, schema_name)
            if has_build_table:
                await connection.execute(
                    "DELETE FROM formulary_editions.edition_build WHERE schema_name = $1",
                    schema_name,
                )
    except _DEFERRED_ERRORS as error:
        _log_deferred_drop("formulary edition", schema_name, error)
        return "deferred"
    return "dropped"


async def _sweep_formulary_editions(
    connection: Any,
    stale_after: timedelta,
    *,
    should_execute: bool,
) -> dict[str, Any]:
    """Sweep retired or orphaned formulary_edition_<32hex> schemas without blocking readers."""
    pointer_ref = "formulary_editions.current_edition"
    try:
        if not await _has_relation(connection, pointer_ref):
            return {"state": "skipped", "reason": "pointer_table_missing", "schemas": []}
        if await _has_active_snapshot_transfer(connection):
            return {"state": "deferred", "reason": "snapshot_transfer_active", "schemas": []}
        pointer_entries = await connection.fetch(f"SELECT schema_name,previous_schema_name FROM {pointer_ref}")
        active_editions = {
            str(name)
            for entry in pointer_entries
            for name in (entry["schema_name"], entry["previous_schema_name"])
            if name
        }
        retention_tokens: set[str] = set()
        await _collect_snapshot_retention_tokens(connection, retention_tokens)
        candidate_schemas, has_build_table = await _formulary_edition_candidates(
            connection,
            active_editions,
            frozenset(retention_tokens),
            stale_after,
        )
    except asyncpg.InsufficientPrivilegeError:
        return {"state": "deferred", "reason": "insufficient_privilege", "schemas": []}
    if not should_execute:
        return {"state": "listed", "schemas": candidate_schemas}
    locked_schemas = await _locked_schema_names(connection, candidate_schemas)
    dropped_schemas: list[str] = []
    deferred_schemas: list[str] = []
    for schema_name in candidate_schemas:
        if schema_name in locked_schemas:
            deferred_schemas.append(schema_name)
            continue
        outcome = await _drop_formulary_edition_atomically(
            connection, schema_name, stale_after, has_build_table=has_build_table
        )
        if outcome == "dropped":
            dropped_schemas.append(schema_name)
        elif outcome == "deferred":
            deferred_schemas.append(schema_name)
    return {"state": "retired", "schemas": dropped_schemas, "deferred": deferred_schemas}


async def _drop_directory_edition_atomically(connection: Any, schema_name: str) -> str:
    """Acquire the transfer xact lock and re-verify pointer membership before dropping an edition."""
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            if not await _has_transfer_xact_lock(connection):
                return "deferred"
            is_pointer_active = bool(
                await connection.fetchval(
                    "SELECT EXISTS ("
                    "  SELECT 1 FROM provider_directory_editions.current_edition "
                    "  WHERE schema_name = $1 OR previous_schema_name = $1"
                    ")",
                    schema_name,
                )
            )
            if is_pointer_active:
                return "skipped"
            await _drop_schema_objects_in_tx(connection, schema_name)
    except _DEFERRED_ERRORS as error:
        _log_deferred_drop("directory edition", schema_name, error)
        return "deferred"
    return "dropped"


async def _sweep_directory_editions(
    connection: Any,
    control_ident: str,
    referenced_tokens: frozenset[str],
    stale_after: timedelta,
    *,
    should_execute: bool,
) -> dict[str, Any]:
    pointer_ref = "provider_directory_editions.current_edition"
    if not await _has_relation(connection, pointer_ref):
        return {"state": "skipped", "reason": "pointer_table_missing", "schemas": []}
    if await _has_active_publication_request(connection, control_ident):
        return {"state": "deferred", "reason": "publication_request_active", "schemas": []}
    if await _has_active_snapshot_transfer(connection):
        return {"state": "deferred", "reason": "snapshot_transfer_active", "schemas": []}
    pointer_entries = await connection.fetch(f"SELECT schema_name,previous_schema_name FROM {pointer_ref}")
    active_editions = {
        name for entry in pointer_entries for name in (entry["schema_name"], entry["previous_schema_name"]) if name
    }
    schema_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname", _DIRECTORY_EDITION_REGEX
    )
    candidate_schemas: list[str] = []
    deferred_schemas: list[str] = []
    for entry in schema_entries:
        schema_name = entry["nspname"]
        if schema_name in active_editions or schema_name in referenced_tokens:
            continue
        try:
            is_stale = await _is_stale_published_directory_edition(connection, schema_name, stale_after)
        except asyncpg.InsufficientPrivilegeError as error:
            _logger.warning(
                "Deferred retention inspection of directory edition %s due to insufficient privilege: %s",
                schema_name,
                error,
            )
            deferred_schemas.append(schema_name)
            continue
        if is_stale:
            candidate_schemas.append(schema_name)
    if not should_execute:
        return (
            {"state": "listed", "schemas": candidate_schemas, "deferred": deferred_schemas}
            if deferred_schemas
            else {"state": "listed", "schemas": candidate_schemas}
        )
    locked_schemas = await _locked_schema_names(connection, candidate_schemas)
    dropped_schemas: list[str] = []
    for schema_name in candidate_schemas:
        if schema_name in locked_schemas:
            deferred_schemas.append(schema_name)
            continue
        outcome = await _drop_directory_edition_atomically(connection, schema_name)
        if outcome == "dropped":
            dropped_schemas.append(schema_name)
        elif outcome == "deferred":
            deferred_schemas.append(schema_name)
    return {"state": "retired", "schemas": dropped_schemas, "deferred": deferred_schemas}


async def _sweep_orphan_capture_schemas(
    connection: Any, control_ident: str, referenced_tokens: frozenset[str], *, should_execute: bool
) -> dict[str, Any]:
    if await _has_active_publication_request(connection, control_ident):
        return {"state": "deferred", "reason": "publication_request_active", "schemas": []}
    schema_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname", _ORPHAN_SCHEMA_REGEX
    )
    candidate_schemas = [entry["nspname"] for entry in schema_entries if entry["nspname"] not in referenced_tokens]
    if not should_execute:
        return {"state": "listed", "schemas": candidate_schemas}
    locked_schemas = await _locked_schema_names(connection, candidate_schemas)
    dropped_schemas: list[str] = []
    deferred_schemas: list[str] = []
    for schema_name in candidate_schemas:
        if schema_name in locked_schemas:
            deferred_schemas.append(schema_name)
            continue
        is_dropped = await _has_dropped_schema_restrict(connection, schema_name)
        (dropped_schemas if is_dropped else deferred_schemas).append(schema_name)
    return {"state": "retired", "schemas": dropped_schemas, "deferred": deferred_schemas}


async def _catalog_control_schemas(connection: Any) -> list[str]:
    entries = await connection.fetch(
        "SELECT n.nspname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
        "WHERE c.relname='registry_fhir_catalog_snapshot' AND c.relkind='r' "
        "AND n.nspname NOT LIKE 'pg_%' ORDER BY n.nspname"
    )
    return [entry["nspname"] for entry in entries if entry["nspname"]]


async def _release_advisory_locks(connection: Any, lock_keys: list[str]) -> None:
    for lock_key in reversed(lock_keys):
        await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)


async def _acquire_catalog_locks(connection: Any, control_schemas: list[str]) -> list[str] | None:
    locked_keys: list[str] = []
    for schema_name in control_schemas:
        lock_key = "registry-fhir-catalog:" + schema_name
        if not await connection.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key):
            await _release_advisory_locks(connection, locked_keys)
            return None
        locked_keys.append(lock_key)
    return locked_keys


async def _has_any_active_publication_request(connection: Any, control_schemas: list[str]) -> bool:
    for schema_name in control_schemas:
        try:
            if await _has_active_publication_request(connection, storage_identifier(schema_name)):
                return True
        except asyncpg.InsufficientPrivilegeError:
            return True
    return False


async def _orphan_catalog_candidates(
    connection: Any, control_schemas: list[str], referenced_tokens: frozenset[str]
) -> list[str] | None:
    protected_schemas = set(referenced_tokens)
    for schema_name in control_schemas:
        schema_ident = storage_identifier(schema_name)
        try:
            snapshot_entries = await connection.fetch(
                f"SELECT schema_name FROM {schema_ident}.registry_fhir_catalog_snapshot"
            )
        except asyncpg.InsufficientPrivilegeError:
            return None
        protected_schemas.update(entry["schema_name"] for entry in snapshot_entries if entry["schema_name"])
    if await _has_relation(connection, "hp_snapshot_retention.preparation"):
        prep_entries = await connection.fetch(
            "SELECT 'fhir_catalog_'||replace(preparation_id::text,'-','') AS schema_name "
            "FROM hp_snapshot_retention.preparation"
        )
        protected_schemas.update(entry["schema_name"] for entry in prep_entries if entry["schema_name"])
    schema_entries = await connection.fetch(
        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname ~ $1 ORDER BY nspname", _FHIR_CATALOG_REGEX
    )
    return [entry["nspname"] for entry in schema_entries if entry["nspname"] not in protected_schemas]


async def _has_dropped_orphan_catalog_restrict(connection: Any, schema_name: str, expected_controls: list[str]) -> bool:
    try:
        async with connection.transaction():
            await connection.execute(f"SET LOCAL lock_timeout='{LOCK_TIMEOUT}'")
            if await _catalog_control_schemas(connection) != expected_controls:
                return False
            await _drop_schema_objects_in_tx(connection, schema_name)
    except _DEFERRED_ERRORS as error:
        _log_deferred_drop("catalog schema", schema_name, error)
        return False
    return True


async def _sweep_orphan_catalog_schemas(
    connection: Any, control_schema: str, referenced_tokens: frozenset[str], *, should_execute: bool
) -> dict[str, Any]:
    control_ident = storage_identifier(control_schema)
    if not await _has_relation(connection, f"{control_ident}.registry_fhir_catalog_snapshot"):
        return {"state": "skipped", "reason": "catalog_tables_missing", "schemas": []}
    control_schemas = await _catalog_control_schemas(connection)
    if control_schema not in control_schemas:
        return {"state": "skipped", "reason": "catalog_tables_missing", "schemas": []}
    locked_keys = await _acquire_catalog_locks(connection, control_schemas)
    if locked_keys is None:
        return {"state": "catalog_run_active", "schemas": []}
    try:
        if await _catalog_control_schemas(connection) != control_schemas:
            return {"state": "catalog_run_active", "schemas": []}
        if await _has_any_active_publication_request(connection, control_schemas):
            return {"state": "deferred", "reason": "publication_request_active", "schemas": []}
        candidate_schemas = await _orphan_catalog_candidates(connection, control_schemas, referenced_tokens)
        if candidate_schemas is None:
            return {"state": "deferred", "reason": "control_schema_unreadable", "schemas": []}
        if await _catalog_control_schemas(connection) != control_schemas:
            return {"state": "catalog_run_active", "schemas": []}
        if not should_execute:
            return {"state": "listed", "schemas": candidate_schemas}
        locked_schemas = await _locked_schema_names(connection, candidate_schemas)
        dropped_schemas: list[str] = []
        deferred_schemas: list[str] = []
        for schema_name in candidate_schemas:
            if schema_name in locked_schemas:
                deferred_schemas.append(schema_name)
                continue
            is_dropped = await _has_dropped_orphan_catalog_restrict(connection, schema_name, control_schemas)
            (dropped_schemas if is_dropped else deferred_schemas).append(schema_name)
        return {"state": "retired", "schemas": dropped_schemas, "deferred": deferred_schemas}
    finally:
        await _release_advisory_locks(connection, locked_keys)


def _deferred_reference_steps(reason: str) -> dict[str, Any]:
    return {
        step_name: {"state": "deferred", "reason": reason, key: []}
        for step_name, key in (
            ("orphaned_fhir_catalogs", "schemas"),
            ("retained_address_tables", "tables"),
            ("superseded_directory_editions", "schemas"),
            ("orphaned_capture_schemas", "schemas"),
        )
    }


async def _sweep_reference_steps(
    connection: Any,
    data_schema: str,
    resolved_control: str,
    control_ident: str,
    stale_after: timedelta,
    *,
    should_execute: bool,
) -> dict[str, Any]:
    """Run reference-dependent cleanup steps, deferring them fail-closed when a schema is unreadable.

    While a publication is active only retained address tables that no unfinished request chose may go.
    """
    try:
        if await _has_active_snapshot_transfer(connection):
            return _deferred_reference_steps("snapshot_transfer_active")
        # Listed before the requests are read: a cutover after this point cannot add a table to the list.
        retained_tables = await _retained_address_tables(connection, data_schema)
        has_active_request = await _has_active_publication_request(connection, control_ident)
        request_tables = await _request_address_tables(connection, control_ident, data_schema)
        if has_active_request:
            report_by_step = _deferred_reference_steps("publication_request_active")
            if request_tables is not None:
                # Read after the requests: one that finished meanwhile left its edition on its candidate.
                address_tokens = await _collect_address_tokens(connection, control_ident)
                report_by_step["retained_address_tables"] = await _sweep_retained_address_tables(
                    connection,
                    data_schema,
                    retained_tables,
                    address_tokens | request_tables,
                    should_execute=should_execute,
                )
            return report_by_step
        referenced_tokens = await _collect_referenced_tokens(connection, control_ident)
    except asyncpg.InsufficientPrivilegeError as error:
        _logger.warning("Deferred reference-dependent retention sweeps due to unreadable schema: %s", error)
        return _deferred_reference_steps("reference_schema_unreadable")
    return {
        "orphaned_fhir_catalogs": await _sweep_orphan_catalog_schemas(
            connection, resolved_control, referenced_tokens, should_execute=should_execute
        ),
        "retained_address_tables": await _sweep_retained_address_tables(
            connection,
            data_schema,
            retained_tables,
            referenced_tokens | (request_tables or frozenset()),
            should_execute=should_execute,
        ),
        "superseded_directory_editions": await _sweep_directory_editions(
            connection, control_ident, referenced_tokens, stale_after, should_execute=should_execute
        ),
        "orphaned_capture_schemas": await _sweep_orphan_capture_schemas(
            connection, control_ident, referenced_tokens, should_execute=should_execute
        ),
    }


async def _sweep_data_schema_steps(
    connection: Any,
    *,
    data_schema: str,
    stale_after: timedelta,
    drain_seconds: float,
    should_execute: bool,
    pricing_limit: int | None,
) -> dict[str, Any]:
    """Sweep openaddresses, geo search, pricing factor, and retired formulary editions."""
    openaddresses_report = await _sweep_openaddresses_old(connection, data_schema, should_execute=should_execute)
    geo_search_report = (
        {"state": "deferred", "reason": "snapshot_transfer_active", "tables": []}
        if await _has_active_snapshot_transfer(connection)
        else await retire_provider_geo_search_generations(connection, schema=data_schema, should_execute=should_execute)
    )
    if pricing_limit is not None:
        pricing_report = await retire_superseded_pricing_factor_generations(
            connection,
            data_schema=data_schema,
            stale_after=stale_after,
            should_execute=should_execute,
            drain_seconds=drain_seconds,
            max_retirements=pricing_limit,
        )
    else:
        pricing_report = await retire_superseded_pricing_factor_generations(
            connection,
            data_schema=data_schema,
            stale_after=stale_after,
            should_execute=should_execute,
            drain_seconds=drain_seconds,
        )
    formulary_report = await _sweep_formulary_editions(connection, stale_after, should_execute=should_execute)
    return {
        "openaddresses_old_table": openaddresses_report,
        "provider_geo_search_generations": geo_search_report,
        "pricing_factor_generations": pricing_report,
        "superseded_formulary_editions": formulary_report,
    }


async def run_storage_retention_sweep(
    connection: Any,
    *,
    data_schema: str = "mrf",
    control_schema: str | None = None,
    keep_recent: int = DEFAULT_KEEP_RECENT,
    stale_after: timedelta = STALE_AFTER,
    drain_seconds: float = DEFAULT_DRAIN_SECONDS,
    should_execute: bool = False,
    pricing_limit: int | None = None,
) -> dict[str, Any]:
    """Run all non-blocking storage retention sweeps under a session advisory lock."""
    resolved_control = registry_schema() if control_schema is None else control_schema
    control_ident = storage_identifier(resolved_control)
    storage_identifier(data_schema)
    lock_key = _SWEEP_LOCK_PREFIX + resolved_control
    if not await connection.fetchval("SELECT pg_try_advisory_lock(hashtextextended($1,0))", lock_key):
        return {"state": "sweep_already_running", "steps": {}}
    try:
        report_by_step: dict[str, Any] = {
            "expired_publication_requests": await _sweep_expired_publication_requests(
                connection, resolved_control, min(stale_after, SUPERSEDED_AFTER), should_execute=should_execute
            ),
            "unpublished_fhir_catalogs": await _sweep_unpublished_catalogs(
                connection, resolved_control, stale_after, should_execute=should_execute
            ),
            "network_generations": await _sweep_network_generations(
                connection, resolved_control, keep_recent, drain_seconds=drain_seconds, should_execute=should_execute
            ),
            "superseded_published_catalogs": await _sweep_superseded_published_catalogs(
                connection, resolved_control, should_execute=should_execute
            ),
        }
        report_by_step.update(
            await _sweep_data_schema_steps(
                connection,
                data_schema=data_schema,
                stale_after=stale_after,
                drain_seconds=drain_seconds,
                should_execute=should_execute,
                pricing_limit=pricing_limit,
            )
        )
        report_by_step.update(
            await _sweep_reference_steps(
                connection, data_schema, resolved_control, control_ident, stale_after, should_execute=should_execute
            )
        )
        return {
            "state": "executed" if should_execute else "dry_run",
            "data_schema": data_schema,
            "control_schema": resolved_control,
            "steps": report_by_step,
        }
    finally:
        await connection.execute("SELECT pg_advisory_unlock(hashtextextended($1,0))", lock_key)


async def _run_sweep_cli(arguments: argparse.Namespace) -> dict[str, Any]:
    from db.connection import db

    await db.connect()
    try:
        async with db.acquire_driver() as connection:
            sweep_options = {"pricing_limit": arguments.pricing_limit} if arguments.pricing_limit is not None else {}
            return await run_storage_retention_sweep(
                connection,
                data_schema=arguments.schema,
                control_schema=arguments.control_schema,
                keep_recent=arguments.keep_recent,
                stale_after=timedelta(hours=arguments.stale_hours),
                drain_seconds=arguments.drain_seconds,
                should_execute=arguments.execute,
                **sweep_options,
            )
    finally:
        await db.disconnect()


def sweep_cli_entrypoint(argv: list[str] | None = None) -> None:
    """Command-line entry point for scheduled non-blocking storage retention."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", default="mrf", help="data schema containing retained address and geocode tables")
    parser.add_argument("--control-schema", default=None, help="registry control schema override")
    parser.add_argument(
        "--keep-recent",
        type=int,
        default=DEFAULT_KEEP_RECENT,
        help="number of newest published network generations to retain",
    )
    parser.add_argument(
        "--stale-hours",
        type=int,
        default=DEFAULT_STALE_HOURS,
        help="minimum age in hours before unpublished catalogs or superseded directory editions are retired; "
        "publication requests and catalogs prepared for an older serving head wait at most one hour",
    )
    parser.add_argument(
        "--drain-seconds",
        type=float,
        default=DEFAULT_DRAIN_SECONDS,
        help="seconds to wait outside locks for in-flight pre-withdrawal readers before dropping generations",
    )
    parser.add_argument("--execute", action="store_true", help="drop eligible objects instead of listing them")
    parser.add_argument(
        "--pricing-limit",
        type=int,
        default=None,
        help="optional maximum number of factorized pricing generations to retire in one pass",
    )
    arguments = parser.parse_args(argv)
    if arguments.keep_recent < 1:
        parser.error("--keep-recent must be at least 1")
    if arguments.stale_hours < 1:
        parser.error("--stale-hours must be at least 1")
    if arguments.pricing_limit is not None and arguments.pricing_limit < 1:
        parser.error("--pricing-limit must be at least 1")
    if not math.isfinite(arguments.drain_seconds) or not 0 <= arguments.drain_seconds <= 3600:
        parser.error("--drain-seconds must be between 0 and 3600")
    print(json.dumps(asyncio.run(_run_sweep_cli(arguments)), sort_keys=True))


if __name__ == "__main__":
    sweep_cli_entrypoint()
