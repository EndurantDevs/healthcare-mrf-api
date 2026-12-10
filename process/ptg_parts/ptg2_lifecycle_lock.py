# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded reader/writer fences for PTG snapshot lifecycle mutations."""

from __future__ import annotations

import asyncio
import os
import random
from contextlib import asynccontextmanager
from typing import Any, Awaitable, Callable, TypeVar

from sqlalchemy import text

from process.ptg_parts.snapshot_tables import _normalize_source_key

PTG2_SOURCE_POINTER_GC_LOCK_KEY = "ptg2_source_pointer_gc_v1"
PTG2_SOURCE_LIFECYCLE_LOCK_NAMESPACE = "ptg2_source_lifecycle_v2"
PTG2_LIFECYCLE_LOCK_TIMEOUT = "500ms"
PTG2_LIFECYCLE_STATEMENT_TIMEOUT = "5s"
PTG2_LIFECYCLE_RETRY_ATTEMPTS = 8
PTG2_LIFECYCLE_RETRY_BASE_SECONDS = 0.15
PTG2_LIFECYCLE_RETRY_MAX_DELAY_SECONDS = 1.0
_RETRYABLE_SQLSTATES = frozenset({"55P03", "57014"})
_T = TypeVar("_T")


class PTG2LifecycleLockDeferred(RuntimeError):
    """A bounded lifecycle fence was busy and this source should retry."""

    retryable = True


async def _execute_lifecycle_statement(
    session: Any,
    statement: Any,
    parameters: dict[str, Any],
) -> Any:
    execute = getattr(session, "execute", None)
    if execute is not None:
        return await execute(statement, parameters)
    status = getattr(session, "status", None)
    if status is None:
        raise TypeError("PTG lifecycle executor cannot execute SQL")
    return await status(str(statement), **parameters)


def lifecycle_database_sqlstate(error: BaseException) -> str:
    """Return a PostgreSQL state from common driver/wrapper exception chains."""

    pending_errors = [error]
    visited_error_ids: set[int] = set()
    while pending_errors:
        candidate = pending_errors.pop()
        if id(candidate) in visited_error_ids:
            continue
        visited_error_ids.add(id(candidate))
        for field in ("sqlstate", "pgcode"):
            value = getattr(candidate, field, None)
            if value:
                return str(value)
        for field in ("orig", "__cause__", "__context__"):
            nested = getattr(candidate, field, None)
            if isinstance(nested, BaseException):
                pending_errors.append(nested)
    return ""


def is_retryable_lifecycle_database_error(error: BaseException) -> bool:
    """Return whether PostgreSQL classified the bounded wait as retryable."""

    return lifecycle_database_sqlstate(error) in _RETRYABLE_SQLSTATES


@asynccontextmanager
async def ptg2_lifecycle_transaction(
    database: Any,
    *,
    busy_message: str,
):
    """Rollback before exposing a bounded lifecycle database deferral."""

    try:
        async with database.transaction() as session:
            yield session
    except PTG2LifecycleLockDeferred:
        raise
    except Exception as error:
        if not is_retryable_lifecycle_database_error(error):
            raise
        raise PTG2LifecycleLockDeferred(busy_message) from error


async def configure_ptg2_lifecycle_transaction(
    session: Any,
    *,
    lock_timeout: str = PTG2_LIFECYCLE_LOCK_TIMEOUT,
    statement_timeout: str = PTG2_LIFECYCLE_STATEMENT_TIMEOUT,
) -> None:
    """Bound lock and statement waits before touching lifecycle state."""

    await _execute_lifecycle_statement(
        session,
        text(
            "SELECT set_config('lock_timeout', :lock_timeout, true), "
            "set_config('statement_timeout', :statement_timeout, true)"
        ),
        {
            "lock_timeout": lock_timeout,
            "statement_timeout": statement_timeout,
        },
    )


async def acquire_ptg2_source_lifecycle_lock(
    session: Any,
    *,
    source_key: str,
    lock_timeout: str = PTG2_LIFECYCLE_LOCK_TIMEOUT,
    statement_timeout: str = PTG2_LIFECYCLE_STATEMENT_TIMEOUT,
) -> str:
    """Fence GC globally while serializing only one normalized source."""

    normalized_source_key = _normalize_source_key(source_key)
    if not normalized_source_key:
        raise ValueError("PTG lifecycle source key is required")
    try:
        await configure_ptg2_lifecycle_transaction(
            session,
            lock_timeout=lock_timeout,
            statement_timeout=statement_timeout,
        )
        await _execute_lifecycle_statement(
            session,
            text("SELECT pg_advisory_xact_lock_shared(hashtext(:gc_lock_key))"),
            {"gc_lock_key": PTG2_SOURCE_POINTER_GC_LOCK_KEY},
        )
        await _execute_lifecycle_statement(
            session,
            text("SELECT pg_advisory_xact_lock(hashtextextended(:source_lock_key, 0))"),
            {"source_lock_key": (f"{PTG2_SOURCE_LIFECYCLE_LOCK_NAMESPACE}:{normalized_source_key}")},
        )
    except Exception as exc:
        if not is_retryable_lifecycle_database_error(exc):
            raise
        raise PTG2LifecycleLockDeferred(f"PTG lifecycle fence is busy for {normalized_source_key}; retry") from exc
    return normalized_source_key


async def acquire_ptg2_lifecycle_lock(
    session: Any,
    *,
    lock_timeout: str = PTG2_LIFECYCLE_LOCK_TIMEOUT,
    statement_timeout: str = PTG2_LIFECYCLE_STATEMENT_TIMEOUT,
) -> None:
    """Acquire the bounded global-exclusive fence reserved for garbage collection."""

    try:
        await configure_ptg2_lifecycle_transaction(
            session,
            lock_timeout=lock_timeout,
            statement_timeout=statement_timeout,
        )
        await _execute_lifecycle_statement(
            session,
            text("SELECT pg_advisory_xact_lock(hashtext(:gc_lock_key))"),
            {"gc_lock_key": PTG2_SOURCE_POINTER_GC_LOCK_KEY},
        )
    except Exception as exc:
        if not is_retryable_lifecycle_database_error(exc):
            raise
        raise PTG2LifecycleLockDeferred("PTG global garbage-collection fence is busy; retry") from exc


def _lifecycle_retry_int(name: str, default: int) -> int:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        parsed = int(str(raw_value).strip())
    except ValueError:
        return default
    return min(max(parsed, 1), 32)


def _lifecycle_retry_float(name: str, default: float) -> float:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    try:
        parsed = float(str(raw_value).strip())
    except ValueError:
        return default
    return parsed if 0 < parsed < 60 else default


async def run_with_ptg2_lifecycle_retry(
    operation: Callable[[], Awaitable[_T]],
    *,
    max_attempts: int | None = None,
    base_delay_seconds: float | None = None,
    max_delay_seconds: float | None = None,
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> _T:
    """Retry a short lifecycle-fenced transaction with jittered backoff outside locks."""

    attempts = (
        min(max(int(max_attempts), 1), 32)
        if max_attempts is not None
        else _lifecycle_retry_int(
            "HLTHPRT_PTG2_LIFECYCLE_LOCK_RETRY_ATTEMPTS",
            PTG2_LIFECYCLE_RETRY_ATTEMPTS,
        )
    )
    base_delay = (
        float(base_delay_seconds)
        if base_delay_seconds is not None
        else _lifecycle_retry_float(
            "HLTHPRT_PTG2_LIFECYCLE_LOCK_RETRY_BASE_SECONDS",
            PTG2_LIFECYCLE_RETRY_BASE_SECONDS,
        )
    )
    max_delay = (
        float(max_delay_seconds)
        if max_delay_seconds is not None
        else _lifecycle_retry_float(
            "HLTHPRT_PTG2_LIFECYCLE_LOCK_RETRY_MAX_DELAY_SECONDS",
            PTG2_LIFECYCLE_RETRY_MAX_DELAY_SECONDS,
        )
    )
    for attempt in range(attempts):
        try:
            return await operation()
        except Exception as exc:
            if isinstance(exc, PTG2LifecycleLockDeferred):
                deferred_error = exc
            elif is_retryable_lifecycle_database_error(exc):
                deferred_error = PTG2LifecycleLockDeferred(
                    "PTG lifecycle transaction encountered a retryable lock or statement timeout; retry"
                )
            else:
                raise
            if attempt + 1 >= attempts:
                raise deferred_error from (None if deferred_error is exc else exc)
            capped = min(max_delay, base_delay * (1.6**attempt))
            jittered_delay = capped * (0.5 + 0.5 * random.random())
            await sleep(jittered_delay)
    raise AssertionError("unreachable")


__all__ = [
    "PTG2LifecycleLockDeferred",
    "PTG2_LIFECYCLE_LOCK_TIMEOUT",
    "PTG2_LIFECYCLE_RETRY_ATTEMPTS",
    "PTG2_LIFECYCLE_RETRY_BASE_SECONDS",
    "PTG2_LIFECYCLE_RETRY_MAX_DELAY_SECONDS",
    "PTG2_LIFECYCLE_STATEMENT_TIMEOUT",
    "PTG2_SOURCE_LIFECYCLE_LOCK_NAMESPACE",
    "PTG2_SOURCE_POINTER_GC_LOCK_KEY",
    "acquire_ptg2_lifecycle_lock",
    "acquire_ptg2_source_lifecycle_lock",
    "configure_ptg2_lifecycle_transaction",
    "is_retryable_lifecycle_database_error",
    "lifecycle_database_sqlstate",
    "ptg2_lifecycle_transaction",
    "run_with_ptg2_lifecycle_retry",
]
