# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-blocking atomic pointer switch, rollback, and build cleanup for named editions."""

from __future__ import annotations

import asyncio
import datetime as dt
from dataclasses import dataclass
from typing import Any, Literal

import asyncpg

from db.plan_release_storage import storage_identifier, storage_relation
from process.formulary_fhir.edition_copy import verify_named_edition
from process.formulary_fhir.edition_schema import (
    CURRENT_EDITION_TABLE,
    EDITION_BUILD_TABLE,
    POINTER_SCHEMA,
    edition_lifecycle_lock_key,
    edition_schema_name,
    lockdown_edition_privileges,
    validate_catalog_schema,
    validate_edition_schema_name,
)
from process.formulary_fhir.repository_shared import strict_text

DEFAULT_LOCK_TIMEOUT = "250ms"
DEFAULT_LOCK_RETRIES = 5
DEFAULT_LOCK_RETRY_DELAY_SECONDS = 0.05


class NamedEditionPublishError(RuntimeError):
    """Report a compare-and-switch, predecessor, or rollback rejection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True, slots=True)
class NamedEditionPublicationResult:
    """Exact pointer state committed to formulary_editions.current_edition."""

    catalog_schema: str
    source_id: str
    dataset_id: str
    schema_name: str
    generation: int
    published_at: dt.datetime
    previous_dataset_id: str | None
    previous_schema_name: str | None
    previous_generation: int | None
    previous_published_at: dt.datetime | None


def _is_lock_timeout_error(error: BaseException) -> bool:
    if isinstance(error, asyncpg.LockNotAvailableError):
        return True
    sqlstate = getattr(error, "sqlstate", None) or getattr(error, "pgcode", None)
    return sqlstate == "55P03"


def _publication_from_pointer(pointer_by_field: dict[str, Any]) -> NamedEditionPublicationResult:
    return NamedEditionPublicationResult(
        catalog_schema=str(pointer_by_field["catalog_schema"]),
        source_id=str(pointer_by_field["source_id"]),
        dataset_id=str(pointer_by_field["dataset_id"]),
        schema_name=str(pointer_by_field["schema_name"]),
        generation=int(pointer_by_field["generation"]),
        published_at=pointer_by_field["published_at"],
        previous_dataset_id=pointer_by_field["previous_dataset_id"],
        previous_schema_name=pointer_by_field["previous_schema_name"],
        previous_generation=pointer_by_field["previous_generation"],
        previous_published_at=pointer_by_field["previous_published_at"],
    )


async def _read_publishable_header(
    connection: Any,
    schema_name: str,
    source_id: str,
    dataset_id: str,
) -> dict[str, Any]:
    header_rel = storage_relation(schema_name, "edition_header")
    headers = await connection.fetch(f"SELECT * FROM {header_rel} LIMIT 2")
    if len(headers) != 1:
        raise NamedEditionPublishError("invalid_edition_header", "edition_header must contain 1 row")
    header_by_field = dict(headers[0])
    if header_by_field.get("source_id") != source_id or header_by_field.get("dataset_id") != dataset_id:
        raise NamedEditionPublishError("edition_identity_mismatch", "edition_header identity does not match")
    if bool(header_by_field.get("publish_requested")) == bool(header_by_field.get("seed_eligible")):
        raise NamedEditionPublishError("edition_not_publishable", "edition intent must be requested or seed")
    return header_by_field


async def authorize_named_edition_publication(
    connection: Any,
    schema_name: str,
    *,
    source_id: str,
    dataset_id: str,
) -> None:
    """Enable publish_requested on a verified candidate only after twin admission succeeds."""
    valid_schema = validate_edition_schema_name(schema_name)
    valid_source = strict_text(source_id, "source id", 64)
    valid_dataset = strict_text(dataset_id, "dataset id", 64)
    header_rel = storage_relation(valid_schema, "edition_header")
    async with connection.transaction():
        updated = await connection.fetchrow(
            f"UPDATE {header_rel} SET publish_requested = TRUE "
            "WHERE source_id = $1 AND dataset_id = $2 AND NOT seed_eligible "
            "RETURNING dataset_id",
            valid_source,
            valid_dataset,
        )
        if updated is None:
            raise NamedEditionPublishError("edition_not_publishable", "candidate header missing or ineligible")


async def _sync_build_on_publish(
    connection: Any,
    pointer_by_field: dict[str, Any],
    run_id: str,
    superseded_schema: str | None,
) -> None:
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", build_ref):
        return
    await connection.execute(
        f"INSERT INTO {build_ref} (schema_name, catalog_schema, source_id, dataset_id, run_id, status, updated_at, published_at) "
        "VALUES ($1, $2, $3, $4, $5, 'published', transaction_timestamp(), $6) "
        "ON CONFLICT (schema_name) DO UPDATE SET "
        "status = 'published', updated_at = transaction_timestamp(), published_at = EXCLUDED.published_at, retired_at = NULL",
        pointer_by_field["schema_name"],
        pointer_by_field["catalog_schema"],
        pointer_by_field["source_id"],
        pointer_by_field["dataset_id"],
        run_id,
        pointer_by_field["published_at"],
    )
    if superseded_schema and superseded_schema != pointer_by_field["schema_name"]:
        await connection.execute(
            f"UPDATE {build_ref} SET status = 'retired', updated_at = transaction_timestamp(), "
            "retired_at = transaction_timestamp() WHERE schema_name = $1",
            superseded_schema,
        )


_POINTER_COLUMNS = (
    "catalog_schema, source_id, dataset_id, schema_name, generation, published_at, "
    "previous_dataset_id, previous_schema_name, previous_generation, previous_published_at"
)


@dataclass(frozen=True, slots=True)
class _SwitchRequest:
    catalog_schema: str
    source_id: str
    dataset_id: str
    schema_name: str
    run_id: str
    expected_previous_dataset_id: str | None
    expected_previous_schema_name: str | None
    lock_timeout: str


async def _advance_existing_pointer(
    connection: Any,
    pointer_ref: str,
    existing_by_field: dict[str, Any],
    request: _SwitchRequest,
) -> NamedEditionPublicationResult:
    if (
        existing_by_field["dataset_id"] == request.dataset_id
        and existing_by_field["schema_name"] == request.schema_name
    ):
        return _publication_from_pointer(existing_by_field)
    if existing_by_field["dataset_id"] != request.expected_previous_dataset_id:
        raise NamedEditionPublishError("stale_predecessor", "current dataset_id does not match predecessor")
    if (
        request.expected_previous_schema_name is not None
        and existing_by_field["schema_name"] != request.expected_previous_schema_name
    ):
        raise NamedEditionPublishError("stale_predecessor", "current schema_name does not match predecessor")
    updated = await connection.fetchrow(
        f"UPDATE {pointer_ref} SET "
        "dataset_id = $3, schema_name = $4, generation = generation + 1, "
        "published_at = transaction_timestamp(), "
        "previous_dataset_id = $5, previous_schema_name = $6, "
        "previous_generation = $7, previous_published_at = $8 "
        "WHERE catalog_schema = $1 AND source_id = $2 AND dataset_id = $5 "
        f"RETURNING {_POINTER_COLUMNS}",
        request.catalog_schema,
        request.source_id,
        request.dataset_id,
        request.schema_name,
        existing_by_field["dataset_id"],
        existing_by_field["schema_name"],
        existing_by_field["generation"],
        existing_by_field["published_at"],
    )
    if updated is None:
        raise NamedEditionPublishError("stale_predecessor", "compare-and-switch found changed predecessor")
    pointer_by_field = dict(updated)
    await _sync_build_on_publish(connection, pointer_by_field, request.run_id, existing_by_field["schema_name"])
    return _publication_from_pointer(pointer_by_field)


async def _require_schema_publishable_under_lock(connection: Any, request: _SwitchRequest) -> None:
    header_rel = storage_relation(request.schema_name, "edition_header")
    if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", header_rel):
        raise NamedEditionPublishError("edition_schema_missing", "target edition schema no longer exists")
    await _read_publishable_header(connection, request.schema_name, request.source_id, request.dataset_id)
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    if await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", build_ref):
        build_status = await connection.fetchval(
            f"SELECT status FROM {build_ref} WHERE schema_name = $1",
            request.schema_name,
        )
        if build_status in {"retired", "failed"}:
            raise NamedEditionPublishError("edition_not_publishable", f"edition_build status is {build_status}")


async def _switch_pointer_once(connection: Any, request: _SwitchRequest) -> NamedEditionPublicationResult:
    pointer_ref = storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE)
    lifecycle_key = edition_lifecycle_lock_key(request.schema_name)
    async with connection.transaction():
        await connection.execute("SELECT set_config('lock_timeout', $1, true)", request.lock_timeout)
        await connection.fetchval("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lifecycle_key)
        await _require_schema_publishable_under_lock(connection, request)
        existing = await connection.fetchrow(
            f"SELECT {_POINTER_COLUMNS} FROM {pointer_ref} WHERE catalog_schema = $1 AND source_id = $2 FOR UPDATE",
            request.catalog_schema,
            request.source_id,
        )
        if existing is not None:
            return await _advance_existing_pointer(connection, pointer_ref, dict(existing), request)
        if request.expected_previous_dataset_id is not None or request.expected_previous_schema_name is not None:
            raise NamedEditionPublishError("stale_predecessor", "expected existing predecessor but pointer is empty")
        inserted = await connection.fetchrow(
            f"INSERT INTO {pointer_ref} ({_POINTER_COLUMNS}) "
            "VALUES ($1, $2, $3, $4, 1, transaction_timestamp(), NULL, NULL, NULL, NULL) "
            f"RETURNING {_POINTER_COLUMNS}",
            request.catalog_schema,
            request.source_id,
            request.dataset_id,
            request.schema_name,
        )
        pointer_by_field = dict(inserted)
        await _sync_build_on_publish(connection, pointer_by_field, request.run_id, None)
        return _publication_from_pointer(pointer_by_field)


@dataclass(frozen=True, slots=True)
class EditionPublishOptions:
    """Optional verification, privilege, and lock-retry settings for atomic publication."""

    expected_previous_schema_name: str | None = None
    reader_roles: tuple[str, ...] = ()
    writer_roles: tuple[str, ...] = ()
    should_verify: bool = True
    should_lockdown: bool = True
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT
    max_lock_retries: int = DEFAULT_LOCK_RETRIES


async def publish_named_edition(
    connection: Any,
    *,
    catalog_schema: str,
    source_id: str,
    dataset_id: str,
    schema_name: str | None = None,
    expected_previous_dataset_id: str | None = None,
    options: EditionPublishOptions | None = None,
) -> NamedEditionPublicationResult:
    """Verify, lock down privileges, and atomically switch formulary_editions.current_edition."""
    resolved_options = options if options is not None else EditionPublishOptions()
    valid_catalog = validate_catalog_schema(catalog_schema)
    valid_source = strict_text(source_id, "source id", 64)
    valid_dataset = strict_text(dataset_id, "dataset id", 64)
    resolved_schema = (
        validate_edition_schema_name(schema_name)
        if schema_name is not None
        else edition_schema_name(valid_catalog, valid_source, valid_dataset)
    )
    if resolved_options.expected_previous_schema_name is not None:
        validate_edition_schema_name(resolved_options.expected_previous_schema_name)

    if resolved_options.should_verify:
        await verify_named_edition(connection, resolved_schema, catalog_schema=valid_catalog)
    header_by_field = await _read_publishable_header(connection, resolved_schema, valid_source, valid_dataset)
    if resolved_options.should_lockdown:
        await lockdown_edition_privileges(
            connection,
            resolved_schema,
            valid_catalog,
            reader_roles=resolved_options.reader_roles,
            writer_roles=resolved_options.writer_roles,
        )

    switch_request = _SwitchRequest(
        catalog_schema=valid_catalog,
        source_id=valid_source,
        dataset_id=valid_dataset,
        schema_name=resolved_schema,
        run_id=str(header_by_field["run_id"]),
        expected_previous_dataset_id=expected_previous_dataset_id,
        expected_previous_schema_name=resolved_options.expected_previous_schema_name,
        lock_timeout=resolved_options.lock_timeout,
    )
    for attempt in range(1, max(1, resolved_options.max_lock_retries) + 1):
        try:
            return await _switch_pointer_once(connection, switch_request)
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= resolved_options.max_lock_retries:
                raise
            await asyncio.sleep(DEFAULT_LOCK_RETRY_DELAY_SECONDS)
    raise NamedEditionPublishError("lock_timeout", "pointer switch retries exhausted")


async def _sync_build_on_rollback(
    connection: Any,
    rolled_back_schema: str,
    restored_schema: str,
    restored_published_at: dt.datetime,
) -> None:
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", build_ref):
        return
    await connection.execute(
        f"UPDATE {build_ref} SET status = 'retired', retired_at = transaction_timestamp() WHERE schema_name = $1",
        rolled_back_schema,
    )
    await connection.execute(
        f"UPDATE {build_ref} SET status = 'published', published_at = $2, retired_at = NULL WHERE schema_name = $1",
        restored_schema,
        restored_published_at,
    )


async def _rollback_pointer_once(
    connection: Any,
    *,
    catalog_schema: str,
    source_id: str,
    expected_current_dataset_id: str | None,
    lock_timeout: str,
) -> NamedEditionPublicationResult:
    pointer_ref = storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE)
    async with connection.transaction():
        await connection.execute("SELECT set_config('lock_timeout', $1, true)", lock_timeout)
        current = await connection.fetchrow(
            f"SELECT {_POINTER_COLUMNS} FROM {pointer_ref} WHERE catalog_schema = $1 AND source_id = $2 FOR UPDATE",
            catalog_schema,
            source_id,
        )
        if current is None:
            raise NamedEditionPublishError("missing_current_edition", "no current edition to roll back")
        current_by_field = dict(current)
        if expected_current_dataset_id is not None and current_by_field["dataset_id"] != expected_current_dataset_id:
            raise NamedEditionPublishError("stale_current_edition", "current dataset_id changed before rollback")
        prev_dataset_id = current_by_field["previous_dataset_id"]
        prev_schema_name = current_by_field["previous_schema_name"]
        if prev_dataset_id is None or prev_schema_name is None:
            raise NamedEditionPublishError("no_previous_edition", "no previous edition recorded for rollback")
        validate_edition_schema_name(prev_schema_name)
        header_rel = storage_relation(prev_schema_name, "edition_header")
        if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", header_rel):
            raise NamedEditionPublishError("previous_schema_missing", "rollback target schema no longer exists")
        restored = await connection.fetchrow(
            f"UPDATE {pointer_ref} SET "
            "dataset_id = previous_dataset_id, schema_name = previous_schema_name, "
            "generation = previous_generation, published_at = previous_published_at, "
            "previous_dataset_id = NULL, previous_schema_name = NULL, "
            "previous_generation = NULL, previous_published_at = NULL "
            f"WHERE catalog_schema = $1 AND source_id = $2 AND dataset_id = $3 RETURNING {_POINTER_COLUMNS}",
            catalog_schema,
            source_id,
            current_by_field["dataset_id"],
        )
        restored_by_field = dict(restored)
        await _sync_build_on_rollback(
            connection,
            str(current_by_field["schema_name"]),
            prev_schema_name,
            restored_by_field["published_at"],
        )
        return _publication_from_pointer(restored_by_field)


async def rollback_named_edition(
    connection: Any,
    *,
    catalog_schema: str,
    source_id: str,
    expected_current_dataset_id: str | None = None,
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
    max_lock_retries: int = DEFAULT_LOCK_RETRIES,
) -> NamedEditionPublicationResult:
    """Atomically restore the recorded previous named edition without blocking readers."""
    valid_catalog = validate_catalog_schema(catalog_schema)
    valid_source = strict_text(source_id, "source id", 64)
    for attempt in range(1, max(1, max_lock_retries) + 1):
        try:
            return await _rollback_pointer_once(
                connection,
                catalog_schema=valid_catalog,
                source_id=valid_source,
                expected_current_dataset_id=expected_current_dataset_id,
                lock_timeout=lock_timeout,
            )
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= max_lock_retries:
                raise
            await asyncio.sleep(DEFAULT_LOCK_RETRY_DELAY_SECONDS)
    raise NamedEditionPublishError("lock_timeout", "rollback retries exhausted")


async def _is_pointer_referencing_schema(connection: Any, pointer_ref: str, valid_schema: str) -> bool:
    if not await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", pointer_ref):
        return False
    return bool(
        await connection.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM {pointer_ref} WHERE schema_name = $1 OR previous_schema_name = $1)",
            valid_schema,
        )
    )


async def _has_marked_edition_build_retired(
    connection: Any,
    build_ref: str,
    valid_schema: str,
    lock_timeout: str,
) -> bool:
    try:
        async with connection.transaction():
            await connection.execute("SELECT set_config('lock_timeout', $1, true)", lock_timeout)
            await connection.execute(
                f"UPDATE {build_ref} SET status = 'retired', updated_at = clock_timestamp(), "
                "retired_at = clock_timestamp() WHERE schema_name = $1",
                valid_schema,
            )
    except asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError, asyncpg.InsufficientPrivilegeError:
        return False
    return True


async def retire_edition_schema(
    connection: Any,
    schema_name: str,
    *,
    should_drop: bool = True,
    lock_timeout: str = DEFAULT_LOCK_TIMEOUT,
) -> Literal["retired", "referenced", "deferred"]:
    """Mark an unreferenced candidate schema retired and optionally drop it without blocking."""
    valid_schema = validate_edition_schema_name(schema_name)
    pointer_ref = storage_relation(POINTER_SCHEMA, CURRENT_EDITION_TABLE)
    lifecycle_key = edition_lifecycle_lock_key(valid_schema)
    if await _is_pointer_referencing_schema(connection, pointer_ref, valid_schema):
        return "referenced"
    build_ref = storage_relation(POINTER_SCHEMA, EDITION_BUILD_TABLE)
    has_build = bool(await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", build_ref))
    if has_build and not await _has_marked_edition_build_retired(connection, build_ref, valid_schema, lock_timeout):
        return "deferred"
    if not should_drop:
        return "retired"
    schema_ident = storage_identifier(valid_schema)
    try:
        async with connection.transaction():
            await connection.execute("SELECT set_config('lock_timeout', $1, true)", lock_timeout)
            has_lifecycle_lock = bool(
                await connection.fetchval("SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", lifecycle_key)
            )
            if not has_lifecycle_lock:
                return "deferred"
            if await _is_pointer_referencing_schema(connection, pointer_ref, valid_schema):
                return "referenced"
            schema_exists = await connection.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)",
                valid_schema,
            )
            if schema_exists:
                await connection.execute(f"GRANT USAGE ON SCHEMA {schema_ident} TO CURRENT_USER")
                await connection.execute(f"DROP SCHEMA IF EXISTS {schema_ident} CASCADE")
            if has_build:
                await connection.execute(f"DELETE FROM {build_ref} WHERE schema_name = $1", valid_schema)
    except asyncpg.LockNotAvailableError, asyncpg.QueryCanceledError, asyncpg.InsufficientPrivilegeError:
        return "deferred"
    return "retired"


__all__ = (
    "DEFAULT_LOCK_RETRIES",
    "DEFAULT_LOCK_TIMEOUT",
    "EditionPublishOptions",
    "NamedEditionPublicationResult",
    "NamedEditionPublishError",
    "authorize_named_edition_publication",
    "publish_named_edition",
    "retire_edition_schema",
    "rollback_named_edition",
)
