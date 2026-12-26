# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Restartable top-level transactions for long network builds.

A build commits after each bounded step that reads the address heap, so it never
holds a lock on the live address tables for longer than that step. Between
steps the address unify cutover may rename the pinned heap to its retained name;
the next step resolves the pinned edition again and keeps reading the same rows.
Only an owner that opted in can be restarted; for any other caller every commit
request is a no-op and its single transaction is unchanged.
"""

import asyncio
import io
from collections.abc import Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field

import asyncpg

# A cutover retries a NOWAIT lock about once a second; leave it a window longer than that.
CUTOVER_GAP_SECONDS = 2.0
# A paged address reader commits about this often, so no transaction holds the address tables long.
PAGE_COMMIT_SECONDS = 60.0
# A cutover holds its exclusive lock only for the rename; waiting this long covers a slow one.
_REPIN_DEADLINE_SECONDS = 120.0
_REPIN_RETRY_SECONDS = 0.5


class NetworkPhaseTransactionError(RuntimeError):
    """A commit was requested where it would split work that must stay atomic."""


@dataclass
class _Phase:
    driver: object
    restart: object
    started: float
    held: int = 0
    commits: int = 0
    descriptor: dict | None = None
    relation: object | None = None
    live_released_at: float | None = None
    build_settings: tuple[tuple[str, str], ...] = ()
    has_disabled_timeouts: bool = False
    rollback_cleanups: list[Callable[[], Awaitable[None]]] = field(default_factory=list)
    post_phase_cleanups: list[Callable[[], Awaitable[None]]] = field(default_factory=list)


_PHASE: ContextVar[_Phase | None] = ContextVar("network_phase_transaction", default=None)
_WORKER_POOL_FACTORY: ContextVar[object | None] = ContextVar("network_worker_pool_factory", default=None)


@contextmanager
def network_worker_pool_factory(factory):
    """Bind a lazy on-demand worker pool factory for post-commit candidate DDL and scoring."""
    token = _WORKER_POOL_FACTORY.set(factory)
    try:
        yield
    finally:
        _WORKER_POOL_FACTORY.reset(token)


def current_worker_pool_factory():
    """Return the active lazy worker pool factory, or None outside a configured worker."""
    return _WORKER_POOL_FACTORY.get()


def _now():
    return asyncio.get_running_loop().time()


def _phase(connection):
    phase = _PHASE.get()
    return phase if phase is not None and phase.driver is connection else None


@contextmanager
def restartable_phase(driver, restart):
    """Let commit_phase restart this owner's transaction on the same backend."""
    token = _PHASE.set(_Phase(driver, restart, _now()))
    try:
        yield
    finally:
        _PHASE.reset(token)


@contextmanager
def held_phase(connection):
    """Skip phase commits inside a savepoint or around transaction-scoped temporary tables."""
    phase = _phase(connection)
    if phase is not None:
        phase.held += 1
    try:
        yield
    finally:
        if phase is not None:
            phase.held -= 1


async def commit_phase(connection, *, after_seconds=0.0):
    """Commit and begin a fresh transaction, keeping session locks and temporary tables.

    Row and relation locks end, so the next address read resolves the pinned heap again.
    Does nothing without a restartable owner for this connection, inside a held scope, or
    before after_seconds have passed since the transaction began.
    """
    phase = _phase(connection)
    if phase is None or phase.held or _now() - phase.started < after_seconds:
        return
    is_live_released = phase.relation is not None and phase.relation == _live_relation(phase.descriptor)
    await phase.restart()
    phase.started = _now()
    phase.relation = None
    if is_live_released:
        phase.live_released_at = phase.started
    elif phase.live_released_at is not None and phase.started >= phase.live_released_at + CUTOVER_GAP_SECONDS:
        phase.live_released_at = None
    phase.commits += 1
    for name, value in phase.build_settings:
        await connection.execute("SELECT set_config($1,$2,true)", name, value)
    if phase.has_disabled_timeouts:
        await disable_coordinator_timeouts(connection)


def can_commit_phase(connection) -> bool:
    """Return True when this connection owns an unheld restartable phase transaction."""
    phase = _phase(connection)
    return phase is not None and not phase.held


def is_phase_owner(connection) -> bool:
    """Return True when this connection owns a restartable phase transaction, even while held."""
    return _phase(connection) is not None


def phase_commit_tracker(connection) -> Callable[[], bool] | None:
    """Return a predicate reporting whether this unheld phase has committed since capture."""
    phase = _phase(connection)
    if phase is None or phase.held:
        return None
    start_commits = phase.commits
    return lambda: phase.commits > start_commits


def current_phase_age_seconds(connection) -> float:
    """Return elapsed seconds since the active phase transaction started, or 0.0 if inactive."""
    phase = _phase(connection)
    return 0.0 if phase is None else max(0.0, _now() - phase.started)


def register_phase_rollback_cleanup(connection, cleanup) -> None:
    """Register an async best-effort cleanup callback to run after phased_transaction rolls back."""
    phase = _phase(connection)
    if phase is not None:
        phase.rollback_cleanups.append(cleanup)


def register_post_phase_cleanup(connection, cleanup) -> None:
    """Register an async best-effort cleanup callback to run after outer commit or rollback cleanup."""
    phase = _phase(connection)
    if phase is not None:
        phase.post_phase_cleanups.append(cleanup)


def has_transaction_timeout_guc(connection) -> bool:
    """Return True when the connected PostgreSQL server supports transaction_timeout (PG 17+)."""
    for candidate in (connection, getattr(connection, "_connection", None)):
        getter = getattr(candidate, "get_server_version", None)
        if callable(getter):
            version = getter()
            return getattr(version, "major", 0) >= 17
    return False


async def disable_coordinator_timeouts(connection) -> None:
    """Disable idle and total transaction timeouts for this transaction and a phase owner's later ones.

    Pins no snapshot on a real connection.
    """
    phase = _phase(connection)
    if phase is not None:
        phase.has_disabled_timeouts = True
    has_version = any(
        callable(getattr(candidate, "get_server_version", None))
        for candidate in (connection, getattr(connection, "_connection", None))
    )
    if has_version:
        await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        if has_transaction_timeout_guc(connection):
            await connection.execute("SET LOCAL transaction_timeout = '0'")
        return
    await connection.execute(
        "SELECT set_config('idle_in_transaction_session_timeout', '0', true), "
        "CASE WHEN current_setting('transaction_timeout', true) IS NOT NULL "
        "THEN set_config('transaction_timeout', '0', true) END"
    )


async def commit_phase_delta(connection, *, after_seconds=0.0) -> int:
    """Commit the active phase and return the number of phase commits performed (1 or 0)."""
    phase = _phase(connection)
    if phase is None:
        return 0
    commits_before = phase.commits
    await commit_phase(connection, after_seconds=after_seconds)
    return phase.commits - commits_before


def _live_relation(descriptor):
    from process.network_compact_layout import CompactAddressRelation

    return None if descriptor is None else CompactAddressRelation(**descriptor["table"])


def pin_phase_address(connection, descriptor):
    """Remember the build's pinned plain address edition for later steps of this owner."""
    from process.network_address_artifact import CONTRACT, _descriptor

    phase = _phase(connection)
    if phase is None or type(descriptor) is not dict or descriptor.get("contract") != CONTRACT:
        return
    descriptor = _descriptor(descriptor)
    if phase.descriptor is not None and phase.descriptor["descriptor_sha256"] != descriptor["descriptor_sha256"]:
        raise NetworkPhaseTransactionError("network_phase_address_changed")
    phase.descriptor = descriptor


async def retry_lock_timeouts(attempt):
    """Repeat an address lock attempt while a cutover outlasts the lock timeout, up to a deadline."""
    deadline = _now() + _REPIN_DEADLINE_SECONDS
    while True:
        try:
            return await attempt()
        except asyncpg.exceptions.LockNotAvailableError:
            if _now() >= deadline:
                raise
        await asyncio.sleep(_REPIN_RETRY_SECONDS)


async def pin_phase_source(connection, address_source):
    """Pin the source's edition, live or already retired, and release its locks until a step reads it."""
    from process.network_address_artifact import resolve_network_address_artifact

    async def resolve():
        """Describe the source's edition as a fresh transaction sees it."""
        # Only a new snapshot shows a cutover that committed after this build's transaction began.
        await commit_phase(connection)
        async with connection.transaction():
            return await resolve_network_address_artifact(connection, address_source)

    descriptor = await retry_lock_timeouts(resolve)
    pin_phase_address(connection, descriptor)
    await commit_phase(connection)


def is_phase_pinned(connection):
    """Whether this owner pinned an address edition, so its reads follow a rotation across commits."""
    phase = _phase(connection)
    return phase is not None and phase.descriptor is not None


def phase_address_descriptor(connection, address_source):
    """Return the pinned descriptor this owner registered for address_source, if any."""
    phase = _phase(connection)
    descriptor = None if phase is None else phase.descriptor
    if (
        descriptor is None
        or descriptor["namespace"]["name"] != address_source.schema_name
        or descriptor["table"]["table_name"] != address_source.table_name
        or descriptor["generation_id"] != address_source.generation_id
    ):
        return None
    return descriptor


async def phase_address_heap(connection, current):
    """Name the pinned heap for this transaction, locked; current when nothing is pinned."""
    phase = _phase(connection)
    if phase is None or phase.descriptor is None:
        return current
    if phase.relation is None:
        if phase.live_released_at is not None:
            await asyncio.sleep(max(0.0, phase.live_released_at + CUTOVER_GAP_SECONDS - _now()))
            phase.live_released_at = None
        phase.relation = await _repin(connection, phase.descriptor)
    return phase.relation


async def _repin(connection, descriptor):
    from process.network_address_artifact import _AUTHORITY, verify_network_address_artifact
    from process.network_address_projection import _identifier

    authority = _identifier(descriptor["namespace"]["name"]) + "." + _identifier(_AUTHORITY)

    async def lock_and_verify():
        """Lock the authority row's table first, then the pinned heap under its current name."""
        # A refused lock rolls back only this savepoint; the step's transaction stays usable.
        async with connection.transaction():
            # Taking a lock applies catalog changes committed since this transaction began, so a
            # rename by a cutover that ran meanwhile is seen; it also waits out a cutover in progress.
            await connection.execute(f"LOCK TABLE ONLY {authority} IN ACCESS SHARE MODE")
            return await verify_network_address_artifact(connection, descriptor)

    return await retry_lock_timeouts(lock_and_verify)


async def rollback_phase_and_run_cleanups(
    rollback_action: Callable[[], Awaitable[object]],
    rollback_cleanups: list[Callable[[], Awaitable[None]]],
) -> None:
    """Shield coordinator rollback and post-rollback cleanups together against cancellation."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    async def _finish() -> None:
        try:
            with suppress(Exception):
                await rollback_action()
        finally:
            for cleanup in reversed(rollback_cleanups):
                with suppress(Exception):
                    await cleanup()

    await drain_operation(_finish(), preserve_cancellation=True)


async def _run_post_phase_cleanups(post_phase_cleanups: list[Callable[[], Awaitable[None]]]) -> None:
    from process.uhc_flex_practitioner_async_safety import drain_operation

    async def _finish() -> None:
        for cleanup in reversed(post_phase_cleanups):
            with suppress(Exception):
                await cleanup()

    await drain_operation(_finish(), preserve_cancellation=True)


@asynccontextmanager
async def owned_phase_lifecycle(driver, restart, rollback_action, *, commit_action=None):
    """Enter a restartable phase and run rollback/post-phase cleanups shielded against cancellation."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    rollback_cleanups: list[Callable[[], Awaitable[None]]] = []
    post_phase_cleanups: list[Callable[[], Awaitable[None]]] = []
    try:
        with restartable_phase(driver, restart):
            phase = _phase(driver)
            rollback_cleanups = phase.rollback_cleanups if phase is not None else []
            post_phase_cleanups = phase.post_phase_cleanups if phase is not None else []
            yield
    except BaseException:
        # Rollback cleanups run first (reversed), then post-phase cleanups (e.g. session advisory unlocks).
        await rollback_phase_and_run_cleanups(rollback_action, [*post_phase_cleanups, *rollback_cleanups])
        raise
    if commit_action is not None:
        try:
            await drain_operation(commit_action(), preserve_cancellation=True)
        except BaseException:

            async def _safe_rollback() -> None:
                with suppress(Exception):
                    await rollback_action()

            await rollback_phase_and_run_cleanups(_safe_rollback, [*post_phase_cleanups, *rollback_cleanups])
            raise
    if post_phase_cleanups:
        await _run_post_phase_cleanups(post_phase_cleanups)


@asynccontextmanager
async def phased_transaction(connection, *, isolation="repeatable_read"):
    """Own a restartable top-level asyncpg transaction."""
    if connection.is_in_transaction():
        raise NetworkPhaseTransactionError("network_phase_transaction_nested")
    transactions = [connection.transaction(isolation=isolation)]
    await transactions[-1].start()

    async def restart():
        """Commit the current transaction and begin the next one on the same backend."""
        await transactions[-1].commit()
        transactions.append(connection.transaction(isolation=isolation))
        await transactions[-1].start()

    async def _rollback_current() -> None:
        is_closed = hasattr(connection, "is_closed") and connection.is_closed()
        if is_closed or not connection.is_in_transaction():
            return
        try:
            await transactions[-1].rollback()
        except asyncpg.InterfaceError:
            if not (hasattr(connection, "is_closed") and connection.is_closed()) and connection.is_in_transaction():
                await connection.execute("ROLLBACK")

    async def _commit_current() -> None:
        await transactions[-1].commit()

    async with owned_phase_lifecycle(connection, restart, _rollback_current, commit_action=_commit_current):
        yield


async def phase_source_sql(connection, address_source):
    """Qualified heap a reader of address_source scans now: the pinned edition, live or retained.

    Without a pinned edition for this source the reader keeps its declared name.
    """
    from process.network_address_projection import _identifier
    from process.network_compact_layout import CompactAddressRelation

    relation = CompactAddressRelation(address_source.schema_name, address_source.table_name)
    if phase_address_descriptor(connection, address_source) is not None:
        relation = await phase_address_heap(connection, relation)
    return _identifier(relation.schema_name) + "." + _identifier(relation.table_name)


@asynccontextmanager
async def phase_savepoint(connection):
    """A savepoint for single-transaction callers; a phased owner commits inside it instead.

    In a phased owner a failure fails the whole owner, whose rollback or retired connection
    discards the step's session work, so the savepoint would protect nothing.
    """
    phase = _phase(connection)
    if phase is not None and not phase.held:
        yield
        return
    async with connection.transaction():
        yield


# Network generation runs on an isolated candidate schema; temporary tables cannot use parallel workers.
_BUILD_SETTINGS = (
    ("work_mem", "1GB"),
    ("maintenance_work_mem", "2GB"),
    ("max_parallel_workers_per_gather", "8"),
    ("max_parallel_maintenance_workers", "8"),
)


@asynccontextmanager
async def build_settings_scope(connection, *, extra_settings=()):
    """Apply transaction-local build memory and parallelism settings across a phase, then restore them."""
    applied_settings = (*_BUILD_SETTINGS, *extra_settings)
    names = [name for name, _value in applied_settings]
    original = await connection.fetch("SELECT name,current_setting(name) AS value FROM unnest($1::text[]) name", names)
    phase = _phase(connection)
    previous_settings = phase.build_settings if phase is not None else ()
    for name, value in applied_settings:
        await connection.execute("SELECT set_config($1,$2,true)", name, value)
    if phase is not None:
        phase.build_settings = applied_settings
    has_failed = False
    try:
        yield
    except BaseException:
        has_failed = True
        raise
    finally:
        if phase is not None:
            phase.build_settings = previous_settings
        if not has_failed:
            for setting in original:
                await connection.execute("SELECT set_config($1,$2,true)", setting["name"], setting["value"])
        else:
            with suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
                for setting in original:
                    await connection.execute("SELECT set_config($1,$2,true)", setting["name"], setting["value"])


async def with_build_settings(connection, statement, *, extra_settings=()):
    """Run one bulk build with transaction-local memory and workers, then restore the session limits."""
    async with build_settings_scope(connection, extra_settings=extra_settings):
        return await connection.execute(statement)


LIVE_ASYNCPG_CONNECTIONS = (asyncpg.Connection, asyncpg.pool.PoolConnectionProxy)


def is_live_asyncpg_connection(connection) -> bool:
    """Return True for a live asyncpg Connection or PoolConnectionProxy."""
    return isinstance(connection, LIVE_ASYNCPG_CONNECTIONS)


def is_open_live_asyncpg_connection(connection) -> bool:
    """Return True when connection is an open, acquired asyncpg Connection or PoolConnectionProxy."""
    if not is_live_asyncpg_connection(connection):
        return False
    try:
        return not connection.is_closed()
    except asyncpg.InterfaceError:
        return False


def is_live_asyncpg_in_transaction(connection) -> bool:
    """Return True when connection is an open asyncpg Connection/PoolConnectionProxy inside a transaction."""
    if not is_open_live_asyncpg_connection(connection):
        return False
    try:
        return bool(connection.is_in_transaction())
    except asyncpg.InterfaceError:
        return False


@asynccontextmanager
async def optional_build_settings_scope(connection, *, extra_settings=()):
    """Apply build settings on live PostgreSQL connections and skip lightweight test doubles."""
    if not is_live_asyncpg_in_transaction(connection):
        yield
        return
    async with build_settings_scope(connection, extra_settings=extra_settings):
        yield


async def fetch_parallel_row(connection, query: str, *arguments):
    """Fetch one aggregate row with max_rows=0 on asyncpg so PostgreSQL preserves parallel query."""
    if not is_live_asyncpg_connection(connection):
        return await connection.fetchrow(query, *arguments)
    result_rows = await connection.fetch(query, *arguments)
    return result_rows[0] if result_rows else None


async def fetch_parallel_val(connection, query: str, *arguments):
    """Fetch one scalar aggregate with max_rows=0 on asyncpg so PostgreSQL preserves parallel query."""
    if not is_live_asyncpg_connection(connection):
        return await connection.fetchval(query, *arguments)
    first_row = await fetch_parallel_row(connection, query, *arguments)
    return None if first_row is None else first_row[0]


_EMPTY_PGCOPY_BINARY = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff"


class _CopyFreezeProbeOk(Exception):
    """Roll back the empty-table COPY FREEZE probe savepoint cleanly."""


async def has_truncated_for_copy_freeze(
    connection,
    schema_name: str,
    table_names: Sequence[str],
    probe_columns: Sequence[str],
) -> bool:
    """Truncate target tables in this subtransaction when PostgreSQL permits COPY FREEZE."""
    if not (is_live_asyncpg_in_transaction(connection) and table_names):
        return False
    quoted_schema = '"' + schema_name.replace('"', '""') + '"'
    probe_table = table_names[0]
    quoted_probe = '"' + probe_table.replace('"', '""') + '"'
    is_probe_ok = False
    try:
        async with connection.transaction():
            await connection.execute(f"TRUNCATE ONLY {quoted_schema}.{quoted_probe}")
            await connection.copy_to_table(
                probe_table,
                schema_name=schema_name,
                columns=probe_columns,
                source=io.BytesIO(_EMPTY_PGCOPY_BINARY),
                format="binary",
                freeze=True,
            )
            raise _CopyFreezeProbeOk
    except _CopyFreezeProbeOk:
        is_probe_ok = True
    except asyncpg.InvalidTransactionStateError, asyncpg.ObjectNotInPrerequisiteStateError:
        return False
    if not is_probe_ok:
        return False
    tables_sql = ", ".join(f'ONLY {quoted_schema}."{name.replace(chr(34), chr(34) * 2)}"' for name in table_names)
    await connection.execute(f"TRUNCATE {tables_sql}")
    return True
