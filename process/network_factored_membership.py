# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Factored effective membership storage (`network_office_membership` + `network_set_dict`).

Preserves Stage 4 network-set factorization through Stage 6A materialization, Stage 6B
validation, and bucket-streaming v2 slice compilation so high-fanout hyperedge sources
never materialize flat `roles x networks` membership heaps or 4-column B-tree indexes.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import time
from dataclasses import dataclass
from uuid import UUID

from process.network_address_projection import _identifier
from process.network_fhir_typed_office_lookup import copy_bytes_chunks, copy_from_query_to_consumer
from process.network_phase_transactions import (
    build_settings_scope,
    fetch_parallel_row,
    is_live_asyncpg_connection,
    optional_build_settings_scope,
)
from process.uhc_flex_practitioner_async_safety import drain_operation

FACTORED_RETENTION_REVISION = 3
FACTORED_MEMBERSHIP_TABLE = "network_office_membership"
FACTORED_SET_DICT_TABLE = "network_set_dict"
FACTORED_STAGE_PREFIX = "registry_factored_membership_"
FACTORED_SET_STAGE_PREFIX = "registry_factored_sets_"
_V2_BUCKET_COUNT = 64
_V2_COPY_CHUNK_BYTES = 16 * 1024 * 1024
_DOMAIN = b"network-office-slice-v1\0"
_OFFICE_COLUMNS = ("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows")
_SET_DICT_COLUMNS = ("network_set_id", "network_ids")
_STAGE6B_HASH_SETTINGS = (("work_mem", "1GB"), ("hash_mem_multiplier", "4.0"))


class _FactoredPrimaryKeyDuplicate(Exception):
    """Sentinel raised when direct factored PK build detects duplicate keys."""


@dataclass
class PreparedFactoredSlices:
    """In-memory factored bucket state passed from Stage 6B validation to v2 slice build."""

    schema_name: str
    accumulator: object
    accounting: dict
    membership_rows: int | None = None
    is_precreated_parallel_v2: bool = False
    slice_ref_sha256: str | None = None


def is_factored_source_stage(stage) -> bool:
    """Return whether a composed source stage carries factored per-office membership tables."""
    return getattr(stage, "factored_sets_table", None) is not None


def factored_stage_membership_relation(stage) -> str:
    """Return the qualified SQL relation holding staged factored office memberships."""
    scratch = getattr(stage, "factored_scratch", None)
    if scratch is not None:
        return scratch.mem_relation_sql()
    return "pg_temp." + _identifier(stage.table_name)


def factored_stage_sets_relation(stage) -> str:
    """Return the qualified SQL relation holding staged factored network-set dictionary rows."""
    scratch = getattr(stage, "factored_scratch", None)
    if scratch is not None:
        return scratch.sets_relation_sql()
    return "pg_temp." + _identifier(stage.factored_sets_table)


def is_factored_membership_candidate(candidate) -> bool:
    """Return whether a candidate uses revision-3 factored effective membership storage."""
    from process.registry_source_retention import RegistrySourceRetentionError, verify_registry_source_retention

    try:
        receipt = verify_registry_source_retention(candidate)
    except RegistrySourceRetentionError:
        return False
    return receipt is not None and receipt.get("revision") == FACTORED_RETENTION_REVISION


def factored_expanded_memberships_sql(schema_name: str) -> str:
    """Render the logical 5-column membership multiset from factored storage for compatibility reads."""
    namespace = _identifier(schema_name)
    return (
        f"(SELECT net.network_id,m.provider_system,m.provider_id,m.location_id,"
        f"encode(sha256(convert_to(concat_ws(':','factored',m.network_set_id,net.network_id,"
        f"m.provider_system,m.provider_id,m.location_id,occ.ordinal),'UTF8')),'hex') AS evidence_id "
        f"FROM ONLY {namespace}.{FACTORED_MEMBERSHIP_TABLE} m "
        f"JOIN ONLY {namespace}.{FACTORED_SET_DICT_TABLE} s ON s.network_set_id=m.network_set_id "
        f"CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id) "
        f"CROSS JOIN LATERAL generate_series(1,(m.membership_rows / cardinality(s.network_ids))::bigint) AS occ(ordinal))"
    )


async def create_factored_office_table(
    connection, namespace: str, *, table_name: str = FACTORED_MEMBERSHIP_TABLE
) -> None:
    """Create a candidate- or scratch-owned factored effective office membership heap."""
    await connection.execute(
        f"""CREATE TABLE {namespace}.{_identifier(table_name)} (
        provider_system TEXT NOT NULL CHECK (provider_system IN ('npi','provider_directory','manual')),
        provider_id TEXT NOT NULL CHECK (btrim(provider_id) <> '' AND octet_length(provider_id) <= 1024),
        location_id UUID NOT NULL CHECK (location_id <> '00000000-0000-0000-0000-000000000000'::uuid),
        network_set_id INTEGER NOT NULL CHECK (network_set_id > 0),
        membership_rows BIGINT NOT NULL CHECK (membership_rows > 0)
        ) WITH (autovacuum_enabled = false)"""
    )


async def create_factored_membership_tables(connection, namespace: str) -> None:
    """Create candidate-owned factored effective membership and network-set dictionary heaps."""
    await connection.execute(
        f"""CREATE TABLE {namespace}.{FACTORED_SET_DICT_TABLE} (
        network_set_id INTEGER NOT NULL CHECK (network_set_id > 0),
        network_ids INTEGER[] NOT NULL CHECK (cardinality(network_ids) > 0 AND array_position(network_ids, NULL) IS NULL)
        ) WITH (autovacuum_enabled = false)"""
    )
    await create_factored_office_table(connection, namespace)


async def create_factored_stage_tables(connection, membership_table: str, sets_table: str) -> None:
    """Create session-local temporary tables for factored Stage 6A accumulation."""
    await connection.execute(
        f"""CREATE TEMP TABLE {_identifier(sets_table)} (
        network_set_id INTEGER PRIMARY KEY CHECK (network_set_id > 0),
        network_ids INTEGER[] NOT NULL CHECK (cardinality(network_ids) > 0 AND array_position(network_ids, NULL) IS NULL)
        )"""
    )
    await connection.execute(
        f"""CREATE TEMP TABLE {_identifier(membership_table)} (
        provider_system TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        location_id UUID NOT NULL,
        network_set_id INTEGER NOT NULL CHECK (network_set_id > 0),
        membership_rows BIGINT NOT NULL CHECK (membership_rows > 0)
        )"""
    )


async def copy_factored_sets_to_temp(
    connection, sets_table: str, interner, *, chunk_bytes: int = 4 * 1024 * 1024, schema_name: str = "pg_temp"
):
    """Binary-COPY all interned network sets from Rust into the staged dictionary table."""
    from process.network_phase_transactions import has_truncated_for_copy_freeze

    can_freeze = (
        await has_truncated_for_copy_freeze(connection, schema_name, (sets_table,), _SET_DICT_COLUMNS)
        if schema_name != "pg_temp"
        else False
    )
    copy_kwargs = {"freeze": True} if can_freeze else {}
    copied_total = 0
    next_task = asyncio.create_task(asyncio.to_thread(interner.take_set_dict_copy_chunk, chunk_bytes))
    try:
        while True:
            chunk = await drain_operation(next_task, preserve_cancellation=True)
            next_task = None
            if chunk is None:
                break
            next_task = asyncio.create_task(asyncio.to_thread(interner.take_set_dict_copy_chunk, chunk_bytes))
            status = await drain_operation(
                connection.copy_to_table(
                    sets_table,
                    schema_name=schema_name,
                    columns=_SET_DICT_COLUMNS,
                    source=copy_bytes_chunks(chunk),
                    format="binary",
                    **copy_kwargs,
                ),
                preserve_cancellation=True,
            )
            chunk = None
            copied_total += int(status.removeprefix("COPY "))
    except BaseException:
        if next_task is not None:
            with contextlib.suppress(Exception):
                await drain_operation(next_task, preserve_cancellation=True)
        raise
    return copied_total


async def fold_flat_rows_into_factored_stage(
    connection, flat_query: str, membership_table: str, sets_table: str, *, stage=None
) -> int:
    """Fold a small flat 5-column membership query into an existing factored stage."""
    mem_rel = (
        factored_stage_membership_relation(stage) if stage is not None else "pg_temp." + _identifier(membership_table)
    )
    set_rel = factored_stage_sets_relation(stage) if stage is not None else "pg_temp." + _identifier(sets_table)
    scratch = getattr(stage, "factored_scratch", None) if stage is not None else None
    if scratch is not None:
        scratch.has_mutated_rows = True
    next_id = int(await connection.fetchval(f"SELECT COALESCE(max(network_set_id),0) FROM {set_rel}"))
    grouped = await connection.fetch(
        f"""WITH per_net AS (
          SELECT provider_system,provider_id,location_id,network_id,count(*)::bigint AS net_rows
          FROM ({flat_query}) src
          GROUP BY provider_system,provider_id,location_id,network_id
        ), grouped AS (
          SELECT provider_system,provider_id,location_id,
            array_agg(network_id ORDER BY network_id) AS network_ids,
            (net_rows * count(*))::bigint AS membership_rows
          FROM per_net
          GROUP BY provider_system,provider_id,location_id,net_rows
        ), distinct_sets AS (
          SELECT DISTINCT g.network_ids FROM grouped g
          LEFT JOIN {set_rel} existing ON existing.network_ids=g.network_ids
          WHERE existing.network_set_id IS NULL
        ), inserted_sets AS (
          INSERT INTO {set_rel}(network_set_id,network_ids)
          SELECT $1 + row_number() OVER (ORDER BY network_ids)::integer, network_ids
          FROM distinct_sets
          RETURNING network_set_id,network_ids
        ), all_sets AS (
          SELECT network_set_id,network_ids FROM {set_rel}
          UNION ALL
          SELECT network_set_id,network_ids FROM inserted_sets
        ), inserted_offices AS (
          INSERT INTO {mem_rel}(provider_system,provider_id,location_id,network_set_id,membership_rows)
          SELECT g.provider_system,g.provider_id,g.location_id,s.network_set_id,g.membership_rows
          FROM grouped g JOIN all_sets s ON s.network_ids=g.network_ids
          RETURNING membership_rows
        )
        SELECT COALESCE(sum(membership_rows),0)::bigint AS total_rows FROM inserted_offices""",
        next_id,
    )
    return int(grouped[0]["total_rows"])


def _is_factored_mem_pk_duplicate(error, schema_name: str) -> bool:
    import asyncpg

    return (
        isinstance(error, asyncpg.UniqueViolationError)
        and error.sqlstate == "23505"
        and error.schema_name == schema_name
        and error.table_name == FACTORED_MEMBERSHIP_TABLE
        and error.constraint_name == f"{FACTORED_MEMBERSHIP_TABLE}_pkey"
    )


def _mapping_origin_source_id(mapping) -> str | None:
    document = getattr(getattr(mapping, "source_stage", None), "document", None)
    origin = document.get("origin") if isinstance(document, dict) else None
    source_id = origin.get("source_id") if isinstance(origin, dict) else None
    return source_id if isinstance(source_id, str) and source_id else None


def _has_disjoint_factored_source_groups(mappings, carried_source_ids: frozenset[str]) -> bool:
    if len(mappings) <= 1 and not carried_source_ids:
        return True
    carried_ids = set(carried_source_ids)
    delta_mappings_by_source: dict[str, list] = {}
    for mapping in mappings:
        source_id = _mapping_origin_source_id(mapping)
        if source_id is None:
            return False
        if getattr(mapping, "is_carried_from_predecessor", False):
            carried_ids.add(source_id)
        else:
            delta_mappings_by_source.setdefault(source_id, []).append(mapping)
    if carried_ids & delta_mappings_by_source.keys():
        return False
    for group_mappings in delta_mappings_by_source.values():
        if len(group_mappings) > 1 and not all(
            getattr(mapping, "is_factored_source_group_merged", False) for mapping in group_mappings
        ):
            return False
    return True


def _can_try_direct_factored_insert(connection, source_stage) -> bool:
    """Allow direct insert + PK proof only when no known cross-source merge inputs are present."""
    if not is_live_asyncpg_connection(connection):
        return False
    if (
        getattr(source_stage, "preservation", None) is not None
        or getattr(source_stage, "network_preservation", None) is not None
    ):
        return False
    factored_scratch = getattr(source_stage, "factored_scratch", None)
    if getattr(factored_scratch, "has_mutated_rows", False):
        return False
    office_matches = getattr(source_stage, "office_matches", None)
    if getattr(office_matches, "legacy_stages", ()):
        return False
    mappings = getattr(office_matches, "mappings", ())
    carried_source_ids = getattr(office_matches, "carried_source_ids", frozenset())
    return _has_disjoint_factored_source_groups(mappings, carried_source_ids)


def _inserted_row_count(status) -> int | None:
    if isinstance(status, str) and status.startswith("INSERT 0 "):
        suffix = status.removeprefix("INSERT 0 ")
        if suffix.isdigit():
            return int(suffix)
    return None


async def _try_direct_factored_insert_with_pk(connection, schema_name: str, source_mem: str, target_mem: str) -> str:
    """Stream unique factored rows directly inside a savepoint, falling back cleanly on PK collision."""
    from process.registry_network_import_progress import log_substep_elapsed

    try:
        async with connection.transaction():
            started = time.monotonic()
            status = await connection.execute(
                f"INSERT INTO {target_mem}(provider_system,provider_id,location_id,network_set_id,membership_rows) "
                f"SELECT provider_system,provider_id,location_id,network_set_id,membership_rows FROM {source_mem}"
            )
            insert_elapsed = time.monotonic() - started
            inserted = _inserted_row_count(status)
            pk_started = time.monotonic()
            try:
                await connection.execute(
                    f"ALTER TABLE {target_mem} ADD PRIMARY KEY "
                    "(provider_system,provider_id,location_id,network_set_id) WITH (fillfactor = 100)"
                )
            except Exception as error:
                if _is_factored_mem_pk_duplicate(error, schema_name):
                    log_substep_elapsed(
                        "factored_mem_pk",
                        time.monotonic() - pk_started,
                        outcome="duplicate_fallback",
                        metrics={"direct": 1},
                    )
                    raise _FactoredPrimaryKeyDuplicate from error
                raise
            metrics_by_name = {"direct": 1, **({"rows": inserted} if inserted is not None else {})}
            log_substep_elapsed("factored_merge", insert_elapsed, metrics=metrics_by_name)
            log_substep_elapsed("factored_mem_pk", time.monotonic() - pk_started, metrics={"direct": 1})
    except _FactoredPrimaryKeyDuplicate:
        await connection.execute(f"TRUNCATE {target_mem}")
        return "duplicate_fallback"
    return "ok"


async def _insert_merged_factored_offices(connection, source_mem, target_mem) -> None:
    """Aggregate duplicate `(office, network_set_id)` rows while preserving uniform per-set multiplicity."""
    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    await connection.execute(f"ANALYZE {source_mem}")
    status = await connection.execute(
        f"""INSERT INTO {target_mem}(provider_system,provider_id,location_id,network_set_id,membership_rows)
        SELECT provider_system,provider_id,location_id,network_set_id,sum(membership_rows)::bigint
        FROM {source_mem}
        GROUP BY provider_system,provider_id,location_id,network_set_id"""
    )
    inserted = _inserted_row_count(status)
    metrics_by_name = {"direct": 0, **({"rows": inserted} if inserted is not None else {})}
    log_substep_elapsed("factored_merge", time.monotonic() - started, metrics=metrics_by_name)


async def has_c_default_database_collation(connection) -> bool:
    """Return True when the current database default collation uses C/POSIX byte order."""
    return bool(
        await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_database "
            "WHERE datname = current_database() AND ("
            "(datlocprovider = 'c' AND datcollate IN ('C', 'POSIX')) "
            "OR (datlocprovider = 'b' AND datlocale = 'C')))"
        )
    )


async def _create_factored_indexes(connection, target_sets: str, target_mem: str, *, has_mem_pk: bool = False) -> None:
    """Create primary keys and serving indexes on factored membership tables."""
    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    await connection.execute(f"ALTER TABLE {target_sets} ADD PRIMARY KEY (network_set_id) WITH (fillfactor = 100)")
    log_substep_elapsed("factored_sets_pk", time.monotonic() - started)
    has_int_gin = await connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pg_opclass c JOIN pg_namespace n ON n.oid=c.opcnamespace "
        "WHERE n.nspname='public' AND c.opcname='gin__int_ops')"
    )
    gin_opclass = " public.gin__int_ops" if has_int_gin else ""
    started = time.monotonic()
    await connection.execute(
        f"CREATE INDEX {FACTORED_SET_DICT_TABLE}_network_ids_idx "
        f"ON {target_sets} USING gin (network_ids{gin_opclass}) WITH (fastupdate = off)"
    )
    log_substep_elapsed("factored_sets_gin", time.monotonic() - started)
    if not has_mem_pk:
        started = time.monotonic()
        await connection.execute(
            f"ALTER TABLE {target_mem} ADD PRIMARY KEY "
            "(provider_system,provider_id,location_id,network_set_id) WITH (fillfactor = 100)"
        )
        log_substep_elapsed("factored_mem_pk", time.monotonic() - started)
    started = time.monotonic()
    await connection.execute(
        f"CREATE INDEX {FACTORED_MEMBERSHIP_TABLE}_set_provider_idx "
        f"ON {target_mem} (network_set_id, provider_system, provider_id) WITH (fillfactor = 100)"
    )
    log_substep_elapsed("factored_mem_set_idx", time.monotonic() - started)
    if not await has_c_default_database_collation(connection):
        started = time.monotonic()
        await connection.execute(
            f"CREATE INDEX {FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx "
            f'ON {target_mem} (provider_system COLLATE "C", provider_id COLLATE "C", network_set_id) '
            "WITH (fillfactor = 100)"
        )
        log_substep_elapsed("factored_mem_prov_idx", time.monotonic() - started)


async def _verify_factored_composition(connection, target_mem: str, target_sets: str, receipt) -> None:
    """Verify factored effective row accounting and set divisibility in one parallel scan."""
    from process.registry_network_import_progress import log_substep_elapsed
    from process.registry_source_retention import RegistrySourceRetentionError

    started = time.monotonic()
    counts = await fetch_parallel_row(
        connection,
        f"""SELECT COALESCE(sum(m.membership_rows),0)::bigint AS effective_rows,
          COALESCE(bool_or(s.network_set_id IS NULL OR m.membership_rows % cardinality(s.network_ids) <> 0), false)
            AS has_invalid_set,
          ((SELECT count(*) FROM {target_sets}) <> (SELECT count(*) FROM ONLY {target_sets}))
            AS has_inherited_sets
        FROM {target_mem} m
        LEFT JOIN ONLY {target_sets} s USING(network_set_id)""",
    )
    if (
        counts["effective_rows"] != receipt["effective_rows"]
        or counts["has_invalid_set"]
        or counts["has_inherited_sets"]
    ):
        log_substep_elapsed("factored_verify", time.monotonic() - started, outcome="failed")
        raise RegistrySourceRetentionError("registry_composition_command_accounting_invalid")
    log_substep_elapsed("factored_verify", time.monotonic() - started)


async def materialize_factored_composition(connection, schema_name: str, source_stage, command_stage, receipt) -> None:
    """Materialize factored effective memberships (`revision = 3`) without expanding flat rows."""
    from process.registry_network_import_progress import log_substep_elapsed
    from process.registry_source_retention import (
        ADDED_MEMBERSHIP_TABLE,
        SUPPRESSED_SOURCE_TABLE,
        RegistrySourceRetentionError,
    )

    if command_stage.add_rows != 0 or command_stage.remove_rows != 0:
        raise RegistrySourceRetentionError("registry_composition_factored_commands_unsupported")
    namespace = _identifier(schema_name)
    target_mem = f"{namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    target_sets = f"{namespace}.{FACTORED_SET_DICT_TABLE}"
    suppressed_table = f"{namespace}.{SUPPRESSED_SOURCE_TABLE}"
    added_table = f"{namespace}.{ADDED_MEMBERSHIP_TABLE}"
    await connection.execute(
        f"LOCK TABLE {target_mem},{target_sets},{suppressed_table},{added_table} IN ACCESS EXCLUSIVE MODE"
    )
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT 1 FROM {target_mem}) OR EXISTS(SELECT 1 FROM {target_sets}) "
        f"OR EXISTS(SELECT 1 FROM {suppressed_table}) OR EXISTS(SELECT 1 FROM {added_table})"
    ):
        raise RegistrySourceRetentionError("registry_composition_effective_not_empty")

    source_mem = factored_stage_membership_relation(source_stage)
    source_sets = factored_stage_sets_relation(source_stage)

    async with build_settings_scope(
        connection,
        extra_settings=(
            ("work_mem", "1GB"),
            ("maintenance_work_mem", "4GB"),
            ("max_parallel_maintenance_workers", "8"),
        ),
    ):
        started = time.monotonic()
        await connection.execute(
            f"INSERT INTO {target_sets}(network_set_id,network_ids) "
            f"SELECT network_set_id,network_ids FROM {source_sets}"
        )
        log_substep_elapsed("factored_sets_insert", time.monotonic() - started)
        has_mem_pk = False
        if _can_try_direct_factored_insert(connection, source_stage):
            has_mem_pk = (
                await _try_direct_factored_insert_with_pk(connection, schema_name, source_mem, target_mem) == "ok"
            )
        if not has_mem_pk:
            await _insert_merged_factored_offices(connection, source_mem, target_mem)
        await _create_factored_indexes(connection, target_sets, target_mem, has_mem_pk=has_mem_pk)
        started = time.monotonic()
        await connection.execute(f"ANALYZE {target_sets}")
        await connection.execute(f"ANALYZE {target_mem}")
        log_substep_elapsed("factored_analyze", time.monotonic() - started)
        await _verify_factored_composition(connection, target_mem, target_sets, receipt)


async def _has_unique_network_set_id_pk(connection, relation: str) -> bool:
    """Return True only when ONLY relation has an immediate single-column PK on network_set_id."""
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    if not is_open_live_asyncpg_connection(connection):
        return False
    return bool(
        await connection.fetchval(
            """SELECT EXISTS(
              SELECT 1
              FROM pg_catalog.pg_constraint con
              JOIN pg_catalog.pg_class cls ON cls.oid = con.conrelid
              JOIN pg_catalog.pg_index idx ON idx.indexrelid = con.conindid
              JOIN pg_catalog.pg_attribute att
                ON att.attrelid = con.conrelid AND att.attnum = con.conkey[1] AND NOT att.attisdropped
              WHERE con.conrelid = to_regclass($1)
                AND cls.relkind = 'r'
                AND con.contype = 'p'
                AND con.convalidated
                AND NOT con.condeferrable
                AND array_length(con.conkey, 1) = 1
                AND att.attname = 'network_set_id'
                AND idx.indisvalid
                AND idx.indisready
                AND idx.indislive
                AND idx.indimmediate
            )""",
            relation,
        )
    )


async def verify_factored_retention_rows(connection, copy_target, candidate, receipt, *, source_stage=None) -> None:
    """Verify revision-3 factored effective membership and delta accounting without flat scans."""
    from process.registry_source_retention import (
        ADDED_MEMBERSHIP_TABLE,
        SUPPRESSED_SOURCE_TABLE,
        RegistrySourceRetentionError,
    )

    namespace = _identifier(copy_target.schema_name)
    mem_rel = f"{namespace}.{FACTORED_MEMBERSHIP_TABLE}"
    sets_rel = f"{namespace}.{FACTORED_SET_DICT_TABLE}"
    suppressed_rel = f"{namespace}.{SUPPRESSED_SOURCE_TABLE}"
    added_rel = f"{namespace}.{ADDED_MEMBERSHIP_TABLE}"
    await connection.execute(f"LOCK TABLE {mem_rel},{sets_rel},{suppressed_rel},{added_rel} IN ACCESS SHARE MODE")
    if candidate["state"] == "open" and not await connection.fetchval(f"SELECT EXISTS(SELECT FROM {mem_rel})"):
        if source_stage is None or not is_factored_source_stage(source_stage):
            raise RegistrySourceRetentionError("registry_source_retention_stage_invalid")
        stage_mem = factored_stage_membership_relation(source_stage)
        staged_rows = await connection.fetchval(f"SELECT COALESCE(sum(membership_rows),0)::bigint FROM {stage_mem}")
        if staged_rows != receipt["source_rows"]:
            raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")
        return
    has_sets_pk = await _has_unique_network_set_id_pk(connection, sets_rel)
    query = (
        f"""SELECT
          COALESCE(sum(m.membership_rows),0)::bigint AS effective,
          (SELECT count(*) FROM {suppressed_rel}) AS suppressed,
          (SELECT count(*) FROM {added_rel}) AS added,
          COALESCE(bool_or(s.network_set_id IS NULL OR m.membership_rows % cardinality(s.network_ids) <> 0), false)
            AS has_invalid_set
        FROM {mem_rel} m
        LEFT JOIN ONLY {sets_rel} s USING(network_set_id)"""
        if has_sets_pk
        else f"""SELECT
          (SELECT COALESCE(sum(membership_rows),0)::bigint FROM {mem_rel}) AS effective,
          (SELECT count(*) FROM {suppressed_rel}) AS suppressed,
          (SELECT count(*) FROM {added_rel}) AS added,
          EXISTS(SELECT 1 FROM {mem_rel} m LEFT JOIN {sets_rel} s USING(network_set_id)
            WHERE s.network_set_id IS NULL OR m.membership_rows % cardinality(s.network_ids) <> 0)
            AS has_invalid_set"""
    )
    async with optional_build_settings_scope(connection):
        counts = await fetch_parallel_row(connection, query)
    if (
        counts["effective"],
        counts["suppressed"],
        counts["added"],
        counts["has_invalid_set"],
    ) != (
        receipt["effective_rows"],
        receipt["suppressed_source_rows"],
        receipt["add_rows"],
        False,
    ):
        raise RegistrySourceRetentionError("registry_source_retention_accounting_invalid")


async def require_factored_not_null_keys(connection, schema_name: str) -> None:
    """Verify required NOT NULL columns on factored effective membership and set-dict heaps."""
    namespace = _identifier(schema_name)
    checks = (
        (f"{namespace}.{FACTORED_MEMBERSHIP_TABLE}", _OFFICE_COLUMNS),
        (f"{namespace}.{FACTORED_SET_DICT_TABLE}", _SET_DICT_COLUMNS),
    )
    for relation, columns in checks:
        valid = await connection.fetchval(
            """SELECT count(*)=$2 AND bool_and(attnotnull)
            FROM pg_attribute
            WHERE attrelid=to_regclass($1) AND attnum>0 AND NOT attisdropped AND attname=ANY($3::text[])""",
            relation,
            len(columns),
            list(columns),
        )
        if valid is not True:
            raise ValueError("registry_factored_membership_not_null_required")


def _native_slice_hasher_cls():
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    cls = getattr(native_module, "NetworkSliceRefHasher", None)
    if cls is not None and hasattr(cls, "prepare_v2_factored"):
        return cls
    return None


async def _stream_factored_into_hasher(connection, schema: str, hasher):
    """Stream candidate `network_set_dict` and office->location_key pairs into Rust."""
    await copy_from_query_to_consumer(
        connection,
        f"SELECT network_set_id::integer,network_ids::integer[] FROM {schema}.{FACTORED_SET_DICT_TABLE}",
        consume=hasher.feed_network_set_dict_copy_bytes,
    )
    await copy_from_query_to_consumer(
        connection,
        f"""SELECT b.location_key::text,m.network_set_id::integer
        FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
        JOIN {schema}.provider_location_binding b USING (provider_system,provider_id,location_id)""",
        consume=hasher.feed_factored_office_copy_bytes,
    )


async def _count_factored_distinct_pairs(connection, schema: str):
    hasher_cls = _native_slice_hasher_cls()
    if hasher_cls is not None:
        hasher = hasher_cls()
        async with optional_build_settings_scope(connection, extra_settings=_STAGE6B_HASH_SETTINGS):
            await _stream_factored_into_hasher(connection, schema, hasher)
        distinct_memberships, matched_locations = await drain_operation(
            asyncio.to_thread(hasher.prepare_v2_factored), preserve_cancellation=True
        )
        return hasher, int(distinct_memberships), int(matched_locations)
    async with optional_build_settings_scope(connection):
        sql_counts = await fetch_parallel_row(
            connection,
            f"""WITH pairs AS (
              SELECT DISTINCT b.location_key, net.network_id
              FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
              JOIN {schema}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id)
              JOIN {schema}.provider_location_binding b USING (provider_system,provider_id,location_id)
              CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id)
            )
            SELECT count(*)::bigint AS distinct_memberships,
              count(DISTINCT location_key)::bigint AS matched_locations
            FROM pairs""",
        )
    return None, int(sql_counts["distinct_memberships"]), int(sql_counts["matched_locations"])


async def _stream_factored_checked_into_hasher(connection, schema: str, hasher):
    """Stream `network_set_dict` and LEFT JOINed office rows once into Rust with binding validation."""
    await copy_from_query_to_consumer(
        connection,
        f"SELECT network_set_id::integer,network_ids::integer[] FROM {schema}.{FACTORED_SET_DICT_TABLE}",
        consume=hasher.feed_network_set_dict_copy_bytes,
    )
    await copy_from_query_to_consumer(
        connection,
        f"""SELECT b.location_key::text,m.network_set_id::integer,m.membership_rows::bigint
        FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
        LEFT JOIN {schema}.provider_location_binding b
          ON (b.provider_system,b.provider_id,b.location_id)=(m.provider_system,m.provider_id,m.location_id)""",
        consume=hasher.feed_factored_office_checked_copy_bytes,
    )


async def _prepare_factored_checked_single_pass(connection, schema: str, hasher_cls, *, can_use_parallel: bool = False):
    """Fuse binding validation and distinct-pair hashing into one pass over factored memberships."""
    from process.network_factored_accounting_parallel import has_streamed_factored_checked_parallel

    hasher = hasher_cls()
    has_streamed_parallel = False
    if can_use_parallel:
        has_streamed_parallel = await has_streamed_factored_checked_parallel(connection, schema, hasher)
    if not has_streamed_parallel:
        async with optional_build_settings_scope(connection, extra_settings=_STAGE6B_HASH_SETTINGS):
            await _stream_factored_checked_into_hasher(connection, schema, hasher)
    membership_rows, invalid_memberships, invalid_location_keys = hasher.factored_binding_check_totals()
    if invalid_memberships or invalid_location_keys:
        from process.network_address_projection import NetworkAddressProjectionError

        raise NetworkAddressProjectionError("Candidate memberships lack an exact provider/site/address binding")
    distinct_memberships, matched_locations = await drain_operation(
        asyncio.to_thread(hasher.prepare_v2_factored), preserve_cancellation=True
    )
    return hasher, int(membership_rows), int(distinct_memberships), int(matched_locations)


def _checked_accounting_receipt(membership_rows, distinct_memberships, matched_locations, orphan_bindings):
    return {
        "membership_rows": membership_rows,
        "invalid_memberships": 0,
        "invalid_location_keys": 0,
        "distinct_memberships": distinct_memberships,
        "matched_locations": matched_locations,
        "projected_locations": matched_locations,
        "orphan_bindings": int(orphan_bindings),
    }


def _supports_checked_factored_stream(hasher_cls) -> bool:
    return (
        hasher_cls is not None
        and hasattr(hasher_cls, "feed_factored_office_checked_copy_bytes")
        and hasattr(hasher_cls, "factored_binding_check_totals")
    )


async def _fetch_factored_binding_check(connection, schema: str, office_sources, *, bindings_verified: bool):
    from process.network_compact_offices import compact_bound_office_sql

    addresses = "" if bindings_verified else compact_bound_office_sql(office_sources)
    address_join = (
        ""
        if bindings_verified
        else f""" LEFT JOIN LATERAL (
              SELECT count(*)::bigint AS addr_matches
              FROM {addresses} a
              WHERE a.location_key=b.location_key AND a.entity_type=b.entity_type AND a.entity_id=b.entity_id
            ) addr_chk ON b.location_key IS NOT NULL"""
    )
    address_invalid_pred = "" if bindings_verified else " OR addr_chk.addr_matches <> 1"
    async with optional_build_settings_scope(connection, extra_settings=_STAGE6B_HASH_SETTINGS):
        return await fetch_parallel_row(
            connection,
            f"""SELECT
              COALESCE(sum(m.membership_rows),0)::bigint AS membership_rows,
              COALESCE(sum(m.membership_rows) FILTER (
                WHERE b.location_key IS NULL OR s.network_set_id IS NULL{address_invalid_pred}
              ),0)::bigint AS invalid_memberships,
              COALESCE(sum(m.membership_rows) FILTER (
                WHERE b.location_key IS NOT NULL AND length(b.location_key) NOT BETWEEN 1 AND 64
              ),0)::bigint AS invalid_location_keys
            FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
            LEFT JOIN {schema}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id)
            LEFT JOIN {schema}.provider_location_binding b
              ON (b.provider_system,b.provider_id,b.location_id)=(m.provider_system,m.provider_id,m.location_id){address_join}""",
        )


async def prepare_factored_accounting_work(
    connection, schema: str, office_sources, *, for_preparation: bool = False, candidate=None, control_schema=None
):
    """Validate factored office bindings and prepare bucket-streaming v2 slice state."""
    from process.network_address_projection import NetworkAddressProjectionError
    from process.network_compact_offices import OfficeRepin, compact_bound_office_sql
    from process.network_phase_transactions import phase_commit_tracker
    from process.network_typed_membership_accounting import _orphan_bindings_audit

    repin = OfficeRepin(connection, office_sources) if for_preparation else None
    orphan_bindings, bindings_verified = await _orphan_bindings_audit(
        connection,
        schema + ".provider_location_binding",
        compact_bound_office_sql(office_sources),
        repin,
        candidate=candidate,
        control_schema=control_schema,
    )
    has_committed_release = phase_commit_tracker(connection) if repin is not None else None
    if repin is not None:
        office_sources = await repin.release(needs_addresses=not bindings_verified)
    can_use_parallel = bool(
        for_preparation and bindings_verified and has_committed_release is not None and has_committed_release()
    )
    hasher_cls = _native_slice_hasher_cls()
    if bindings_verified and _supports_checked_factored_stream(hasher_cls):
        hasher, membership_rows, distinct_memberships, matched_locations = await _prepare_factored_checked_single_pass(
            connection, schema, hasher_cls, can_use_parallel=can_use_parallel
        )
        accounting_by_field = _checked_accounting_receipt(
            membership_rows, distinct_memberships, matched_locations, orphan_bindings
        )
        return (
            PreparedFactoredSlices(schema, hasher, accounting_by_field, membership_rows=membership_rows),
            accounting_by_field,
        )
    binding_check = await _fetch_factored_binding_check(
        connection, schema, office_sources, bindings_verified=bindings_verified
    )
    if binding_check["invalid_memberships"] or binding_check["invalid_location_keys"]:
        raise NetworkAddressProjectionError("Candidate memberships lack an exact provider/site/address binding")
    hasher, distinct_memberships, matched_locations = await _count_factored_distinct_pairs(connection, schema)
    membership_rows = int(binding_check["membership_rows"])
    accounting_by_field = {
        **_checked_accounting_receipt(membership_rows, distinct_memberships, matched_locations, orphan_bindings),
        "invalid_memberships": int(binding_check["invalid_memberships"]),
        "invalid_location_keys": int(binding_check["invalid_location_keys"]),
    }
    return (
        PreparedFactoredSlices(schema, hasher, accounting_by_field, membership_rows=membership_rows),
        accounting_by_field,
    )


async def _clean_factored_native_totals(
    connection, schema: str, qualified_control: str, candidate_id: str, verified_membership_rows: int | None
):
    batch_sql = (
        f"(SELECT COALESCE(sum(row_count),0)::bigint FROM {qualified_control}.network_membership_batch WHERE candidate_id=$1)"
        " AS batch_rows,"
        f"(SELECT count(*)::bigint FROM {qualified_control}.network_membership_batch WHERE candidate_id=$1)"
        " AS batch_count"
    )
    if verified_membership_rows is not None:
        return await connection.fetchrow(
            f"SELECT $2::bigint AS raw_rows, 0::bigint AS unknown_network_rows, {batch_sql}",
            UUID(candidate_id),
            int(verified_membership_rows),
        )
    return await fetch_parallel_row(
        connection,
        f"SELECT COALESCE(sum(m.membership_rows),0)::bigint AS raw_rows, 0::bigint AS unknown_network_rows, {batch_sql} "
        f"FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m JOIN {schema}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id)",
        UUID(candidate_id),
    )


async def factored_native_accounting(
    connection, schema: str, control_schema: str, candidate_id: str, *, verified_membership_rows: int | None = None
):
    """Verify every distinct canonical network_id in `network_set_dict` against registry identities."""
    qualified_control = _identifier(control_schema)
    async with build_settings_scope(connection, extra_settings=(("hash_mem_multiplier", "4.0"),)):
        has_unknown_networks = await connection.fetchval(
            f"""SELECT EXISTS(
              SELECT 1
              FROM {schema}.{FACTORED_SET_DICT_TABLE} s
              CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id)
              LEFT JOIN {qualified_control}.network_registry_identity id ON id.network_id=net.network_id
              WHERE id.network_id IS NULL
            )"""
        )
        if not has_unknown_networks:
            return await _clean_factored_native_totals(
                connection, schema, qualified_control, candidate_id, verified_membership_rows
            )
        return await fetch_parallel_row(
            connection,
            f"""WITH bad_sets AS (
              SELECT s.network_set_id,count(*)::bigint AS bad_nets
              FROM {schema}.{FACTORED_SET_DICT_TABLE} s
              CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id)
              LEFT JOIN {qualified_control}.network_registry_identity id ON id.network_id=net.network_id
              WHERE id.network_id IS NULL
              GROUP BY s.network_set_id
            )
            SELECT
              COALESCE(sum(m.membership_rows),0)::bigint AS raw_rows,
              COALESCE(sum((m.membership_rows / cardinality(s.network_ids)) * bs.bad_nets)
                FILTER (WHERE bs.network_set_id IS NOT NULL),0)::bigint AS unknown_network_rows,
              (SELECT COALESCE(sum(row_count),0)::bigint FROM {qualified_control}.network_membership_batch WHERE candidate_id=$1)
                AS batch_rows,
              (SELECT count(*)::bigint FROM {qualified_control}.network_membership_batch WHERE candidate_id=$1)
                AS batch_count
            FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
            JOIN {schema}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id)
            LEFT JOIN bad_sets bs USING (network_set_id)""",
            UUID(candidate_id),
        )


async def _copy_binary_blob(
    connection,
    schema_name: str,
    table_name: str,
    columns: tuple[str, ...],
    blob: bytes,
    *,
    should_freeze: bool = False,
) -> int:
    from process.network_phase_transactions import is_live_asyncpg_in_transaction

    copy_kwargs = {"freeze": True} if should_freeze and is_live_asyncpg_in_transaction(connection) else {}
    status = await drain_operation(
        connection.copy_to_table(
            table_name,
            schema_name=schema_name,
            columns=columns,
            source=copy_bytes_chunks(blob),
            format="binary",
            **copy_kwargs,
        ),
        preserve_cancellation=True,
    )
    return int(status.removeprefix("COPY "))


async def _prepare_v2_slices_factored_sql(connection, copy_target) -> tuple[int, int]:
    """SQL fallback for factored v2 slice compilation when the native extension is unavailable."""
    from process.network_typed_slice_native import _content_aggregate

    schema = _identifier(copy_target.schema_name)
    dict_table = f"{schema}.network_office_dict"
    refs_table = f"{schema}.network_slice_ref"
    domain = "'\\x" + _DOMAIN.hex() + "'::bytea"
    async with build_settings_scope(connection):
        await connection.execute(
            f"""INSERT INTO {dict_table}(office_id,location_key,network_ids)
            SELECT row_number() OVER (ORDER BY location_key COLLATE "C")::integer,
              location_key,
              network_ids
            FROM (
              SELECT b.location_key::text COLLATE "C" AS location_key,
                array_agg(DISTINCT net.network_id ORDER BY net.network_id) AS network_ids
              FROM {schema}.{FACTORED_MEMBERSHIP_TABLE} m
              JOIN {schema}.{FACTORED_SET_DICT_TABLE} s USING (network_set_id)
              JOIN {schema}.provider_location_binding b USING (provider_system,provider_id,location_id)
              CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id)
              GROUP BY b.location_key
            ) office_nets"""
        )
        await connection.execute(f"ANALYZE {dict_table}")
        status = await connection.execute(
            f"""INSERT INTO {refs_table}(
              network_id,office_bucket,artifact_candidate_id,slice_id,row_count,content_sha256,office_ids)
            SELECT net.network_id,
              (get_byte(sha256(convert_to(d.location_key,'UTF8')),0)&63)::integer AS office_bucket,
              $1::uuid,
              gen_random_uuid(),
              count(*)::bigint,
              {_content_aggregate("d.location_key", domain)},
              array_agg(d.office_id ORDER BY d.office_id)
            FROM {dict_table} d
            CROSS JOIN LATERAL unnest(d.network_ids) AS net(network_id)
            GROUP BY net.network_id,(get_byte(sha256(convert_to(d.location_key,'UTF8')),0)&63)::integer
            ORDER BY 1,2""",
            UUID(copy_target.candidate_id),
        )
    total_slices = int(status.removeprefix("INSERT 0 "))
    total_edges = await connection.fetchval(f"SELECT COALESCE(sum(row_count),0)::bigint FROM {refs_table}")
    return total_slices, int(total_edges)


async def _copy_v2_bucket_chunks(
    connection, schema_name: str, dict_chunks, ref_chunks, *, should_freeze: bool = False
) -> tuple[int, int]:
    """Copy one compiled v2 bucket's dictionary and slice-ref binary chunks into candidate tables."""
    dict_columns = ("office_id", "location_key", "network_ids")
    ref_columns = (
        "network_id",
        "office_bucket",
        "artifact_candidate_id",
        "slice_id",
        "row_count",
        "content_sha256",
        "office_ids",
    )
    copied_offices = 0
    for chunk in dict_chunks:
        copied_offices += await _copy_binary_blob(
            connection, schema_name, "network_office_dict", dict_columns, chunk, should_freeze=should_freeze
        )
    copied_slices = 0
    for chunk in ref_chunks:
        copied_slices += await _copy_binary_blob(
            connection, schema_name, "network_slice_ref", ref_columns, chunk, should_freeze=should_freeze
        )
    return copied_offices, copied_slices


async def _prepare_v2_hasher(connection, schema: str, prepared_slices: PreparedFactoredSlices | None):
    """Return a ready native v2 slice hasher, or None to use the SQL fallback."""
    hasher = prepared_slices.accumulator if prepared_slices is not None else None
    if not hasattr(connection, "copy_to_table"):
        return None
    if hasher is not None:
        return hasher
    hasher_cls = _native_slice_hasher_cls()
    if hasher_cls is None:
        return None
    hasher = hasher_cls()
    async with optional_build_settings_scope(connection, extra_settings=_STAGE6B_HASH_SETTINGS):
        await _stream_factored_into_hasher(connection, schema, hasher)
    await drain_operation(asyncio.to_thread(hasher.prepare_v2_factored), preserve_cancellation=True)
    return hasher


async def native_slice_ref_digest(hasher, candidate_bytes: bytes) -> str | None:
    """Compute the exact binary COPY SHA-256 of v2 network_slice_ref in Rust when supported."""
    if not hasattr(hasher, "finish_v2_slice_ref_sha256"):
        return None
    return await drain_operation(
        asyncio.to_thread(hasher.finish_v2_slice_ref_sha256, candidate_bytes),
        preserve_cancellation=True,
    )


async def _has_truncated_v2_slice_tables(connection, schema_name: str) -> bool:
    from process.network_phase_transactions import has_truncated_for_copy_freeze

    return await has_truncated_for_copy_freeze(
        connection,
        schema_name,
        ("network_office_dict", "network_slice_ref"),
        ("office_id", "location_key", "network_ids"),
    )


async def _compile_and_copy_v2_buckets(
    connection, schema_name: str, hasher, candidate_bytes: bytes, *, expected_offices: int | None = None
):
    """Overlap bucket compilation with binary COPY and return (slices, edges, compile_wait_s, copy_s, digest)."""
    from contextlib import suppress

    can_freeze = await _has_truncated_v2_slice_tables(connection, schema_name)
    total_slices = 0
    total_edges = 0
    copied_offices = 0
    copied_slices = 0
    compile_wait_s = 0.0
    copy_s = 0.0
    pending_compile = None

    def _start_compile(idx: int):
        return asyncio.create_task(
            asyncio.to_thread(hasher.compile_v2_bucket, idx, _DOMAIN, candidate_bytes, _V2_COPY_CHUNK_BYTES)
        )

    async def _await_compile(task):
        return await task

    try:
        if _V2_BUCKET_COUNT > 0:
            pending_compile = _start_compile(0)
        for bucket_idx in range(_V2_BUCKET_COUNT):
            current_task = pending_compile
            pending_compile = None
            wait_started = time.monotonic()
            dict_chunks, ref_chunks, bucket_slices, bucket_edges = await drain_operation(
                _await_compile(current_task), preserve_cancellation=True
            )
            compile_wait_s += time.monotonic() - wait_started
            if bucket_idx + 1 < _V2_BUCKET_COUNT:
                pending_compile = _start_compile(bucket_idx + 1)
            copy_started = time.monotonic()
            bucket_copied_offices, bucket_copied_slices = await _copy_v2_bucket_chunks(
                connection, schema_name, dict_chunks, ref_chunks, should_freeze=can_freeze
            )
            copied_offices += bucket_copied_offices
            copied_slices += bucket_copied_slices
            copy_s += time.monotonic() - copy_started
            total_slices += int(bucket_slices)
            total_edges += int(bucket_edges)
        slice_ref_sha256 = await native_slice_ref_digest(hasher, candidate_bytes)
    finally:
        if pending_compile is not None:
            with suppress(BaseException):
                await drain_operation(_await_compile(pending_compile), preserve_cancellation=True)
        hasher.release_v2_factored()
    if copied_slices != total_slices or (expected_offices is not None and copied_offices != expected_offices):
        from process.network_membership_slices import NetworkMembershipSliceError

        raise NetworkMembershipSliceError("Slice v2 COPY accounting differs")
    return total_slices, total_edges, compile_wait_s, copy_s, slice_ref_sha256


async def prepare_v2_slices_factored(connection, copy_target, prepared_slices: PreparedFactoredSlices | None = None):
    """Compile v2 `network_office_dict` + `network_slice_ref` one hash bucket at a time."""
    from process.registry_network_import_progress import log_substep_elapsed

    schema = _identifier(copy_target.schema_name)
    total_started = time.monotonic()
    hasher = await _prepare_v2_hasher(connection, schema, prepared_slices)
    if hasher is None:
        sql_slices, sql_edges = await _prepare_v2_slices_factored_sql(connection, copy_target)
        log_substep_elapsed(
            "slice_v2_sql",
            time.monotonic() - total_started,
            metrics={"edges": int(sql_edges), "slices": int(sql_slices)},
        )
        return sql_slices, sql_edges

    candidate_bytes = UUID(copy_target.candidate_id).bytes
    expected_offices = (
        int(prepared_slices.accounting["matched_locations"])
        if prepared_slices is not None
        and isinstance(prepared_slices.accounting, dict)
        and "matched_locations" in prepared_slices.accounting
        else None
    )
    total_slices, total_edges, compile_wait_s, copy_s, slice_ref_sha256 = await _compile_and_copy_v2_buckets(
        connection, copy_target.schema_name, hasher, candidate_bytes, expected_offices=expected_offices
    )
    if prepared_slices is not None and slice_ref_sha256 is not None:
        prepared_slices.slice_ref_sha256 = slice_ref_sha256
    timing_by_field = {"buckets": _V2_BUCKET_COUNT, "edges": total_edges, "slices": total_slices}
    log_substep_elapsed("slice_v2_compile_wait", compile_wait_s, metrics=timing_by_field)
    log_substep_elapsed("slice_v2_copy", copy_s, metrics=timing_by_field)
    log_substep_elapsed("slice_v2_total", time.monotonic() - total_started, metrics=timing_by_field)
    return total_slices, total_edges


def _rollback_side_sql(schema_name: str, *, is_factored: bool) -> str:
    ns = _identifier(schema_name)
    if is_factored:
        return (
            f"(SELECT m.provider_system,m.provider_id,m.location_id,s.network_ids "
            f"FROM ONLY {ns}.{FACTORED_MEMBERSHIP_TABLE} m "
            f"JOIN ONLY {ns}.{FACTORED_SET_DICT_TABLE} s ON s.network_set_id=m.network_set_id)"
        )
    return (
        f"(SELECT provider_system,provider_id,location_id,"
        f"array_agg(DISTINCT network_id ORDER BY network_id) AS network_ids "
        f"FROM ONLY {ns}.network_membership GROUP BY provider_system,provider_id,location_id)"
    )


async def _rollback_next_bound(connection, proposed_rel: str, current_rel: str, after):
    pred = "TRUE" if after is None else "(provider_system,provider_id,location_id)>($1::text,$2::text,$3::uuid)"
    args = () if after is None else after
    bound_entry = await connection.fetchrow(
        f"""WITH bounds AS (
          (SELECT provider_system,provider_id,location_id FROM (
            SELECT DISTINCT provider_system,provider_id,location_id FROM {proposed_rel}
            WHERE {pred} ORDER BY 1,2,3 LIMIT 5000
          ) p ORDER BY 1 DESC,2 DESC,3 DESC LIMIT 1)
          UNION ALL
          (SELECT provider_system,provider_id,location_id FROM (
            SELECT DISTINCT provider_system,provider_id,location_id FROM {current_rel}
            WHERE {pred} ORDER BY 1,2,3 LIMIT 5000
          ) c ORDER BY 1 DESC,2 DESC,3 DESC LIMIT 1)
        )
        SELECT provider_system,provider_id,location_id FROM bounds ORDER BY 1,2,3 LIMIT 1""",
        *args,
    )
    return None if bound_entry is None else tuple(bound_entry)


async def _rollback_diff_page(connection, proposed_sql: str, current_sql: str, after, upper_key):
    pred = "TRUE" if after is None else "(provider_system,provider_id,location_id)>($1::text,$2::text,$3::uuid)"
    hi = "($1::text,$2::text,$3::uuid)" if after is None else "($4::text,$5::text,$6::uuid)"
    args = upper_key if after is None else (*after, *upper_key)
    return await connection.fetchrow(
        f"""WITH p_keys AS (
          SELECT * FROM {proposed_sql} p WHERE {pred} AND (p.provider_system,p.provider_id,p.location_id)<={hi}
        ), c_keys AS (
          SELECT * FROM {current_sql} c WHERE {pred} AND (c.provider_system,c.provider_id,c.location_id)<={hi}
        ), p_units AS (
          SELECT net.network_id,p.provider_system,p.provider_id,p.location_id
          FROM p_keys p CROSS JOIN LATERAL unnest(p.network_ids) AS net(network_id)
        ), c_units AS (
          SELECT net.network_id,c.provider_system,c.provider_id,c.location_id
          FROM c_keys c CROSS JOIN LATERAL unnest(c.network_ids) AS net(network_id)
        ), adds AS (SELECT * FROM p_units EXCEPT SELECT * FROM c_units),
        rems AS (SELECT * FROM c_units EXCEPT SELECT * FROM p_units)
        SELECT
          (SELECT count(*) FROM adds) AS additions,
          (SELECT count(*) FROM rems) AS removals,
          COALESCE((SELECT jsonb_agg(jsonb_build_array(network_id,provider_system,provider_id,location_id))
            FROM (SELECT * FROM adds ORDER BY network_id,provider_system COLLATE "C",provider_id COLLATE "C",location_id LIMIT 20) s),'[]'::jsonb)::text AS add_samples,
          COALESCE((SELECT jsonb_agg(jsonb_build_array(network_id,provider_system,provider_id,location_id))
            FROM (SELECT * FROM rems ORDER BY network_id,provider_system COLLATE "C",provider_id COLLATE "C",location_id LIMIT 20) s),'[]'::jsonb)::text AS rem_samples""",
        *args,
    )


async def factored_source_rollback_difference(
    connection, proposed_schema: str, current_schema: str, *, proposed_factored: bool, current_factored: bool
):
    """Classify additions and removals across factored or mixed rollback candidates in bounded office pages."""
    import json as _json

    p_rel = f"{_identifier(proposed_schema)}.{FACTORED_MEMBERSHIP_TABLE if proposed_factored else 'network_membership'}"
    c_rel = f"{_identifier(current_schema)}.{FACTORED_MEMBERSHIP_TABLE if current_factored else 'network_membership'}"
    p_sql = _rollback_side_sql(proposed_schema, is_factored=proposed_factored)
    c_sql = _rollback_side_sql(current_schema, is_factored=current_factored)
    counts_by_kind = {"additions": 0, "removals": 0, "changes": 0}
    samples_by_kind = {"additions": [], "removals": [], "changes": []}
    after = None
    while (upper_key := await _rollback_next_bound(connection, p_rel, c_rel, after)) is not None:
        page = await _rollback_diff_page(connection, p_sql, c_sql, after, upper_key)
        counts_by_kind["additions"] += int(page["additions"])
        counts_by_kind["removals"] += int(page["removals"])
        for kind, field in (("additions", "add_samples"), ("removals", "rem_samples")):
            merged = samples_by_kind[kind] + _json.loads(page[field])
            merged.sort(key=lambda unit: (unit[0], unit[1], unit[2], unit[3]))
            samples_by_kind[kind] = merged[:20]
        after = upper_key
    has_imported = (
        bool(await connection.fetchval(f"SELECT EXISTS(SELECT 1 FROM {p_rel})"))
        if proposed_factored
        else bool(
            await connection.fetchval(f"SELECT EXISTS(SELECT FROM {p_rel} WHERE evidence_id ~ '^[0-9a-f]{{64}}$')")
        )
    )
    return {**counts_by_kind, "samples": samples_by_kind, "has_imported": has_imported}
