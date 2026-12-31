# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Hybrid deterministic LIST (source_id) partitioning for provider_directory_address_overlay."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import random
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from typing import Any

LOGGER = logging.getLogger(__name__)

OVERLAY_ELEPHANT_MIN_ROWS = 1_500_000
OVERLAY_HASH_BUCKET_COUNT = 12
OVERLAY_MAX_SOURCES_PER_LEAF = 100
OVERLAY_SCOPED_DELTA_INDEX_MIN_ROWS = 10_000
OVERLAY_PARTITION_KEY_DEF = "LIST (source_id)"
OVERLAY_DETACH_DROP_LOCK_TIMEOUT = "250ms"
OVERLAY_SWAP_RETRY_BUDGET_SECONDS = 60.0
OVERLAY_SWAP_RETRY_BASE_SECONDS = 0.05
OVERLAY_SWAP_RETRY_MAX_SECONDS = 1.0
OVERLAY_SCOPED_SWAP_MAX_WORKERS = 3
OVERLAY_LEAF_INDEX_MAX_WORKERS = 4
OVERLAY_SWAP_CUTOVER_STATEMENT_TIMEOUT = "2500ms"
OVERLAY_SWAP_CUTOVER_PER_SLOT_SECONDS = 1.5
OVERLAY_SWAP_CUTOVER_MAX_TIMEOUT_SECONDS = 15.0

_SWAP_CUTOVER_TIMINGS: ContextVar[dict[str, float] | None] = ContextVar("_SWAP_CUTOVER_TIMINGS", default=None)


@contextmanager
def capture_partition_swap_timings() -> Iterator[dict[str, float]]:
    """Capture monotonic lock and install timings for a partition-swap cutover."""
    timings_by_stage: dict[str, float] = {}
    reset_token = _SWAP_CUTOVER_TIMINGS.set(timings_by_stage)
    try:
        yield timings_by_stage
    finally:
        _SWAP_CUTOVER_TIMINGS.reset(reset_token)


def reset_partition_swap_attempt_timings() -> None:
    """Clear per-attempt timing keys at the start of a cutover transaction."""
    timings_by_stage = _SWAP_CUTOVER_TIMINGS.get()
    if timings_by_stage is not None:
        timings_by_stage.pop("live_lock_started", None)
        timings_by_stage.pop("live_lock_released", None)
        timings_by_stage.pop("install_seconds", None)


def record_partition_swap_lock_released() -> None:
    """Stamp transaction exit for the active partition-swap attempt and track max hold."""
    timings_by_stage = _SWAP_CUTOVER_TIMINGS.get()
    if timings_by_stage is None or "live_lock_started" not in timings_by_stage:
        return
    released = time.monotonic()
    timings_by_stage["live_lock_released"] = released
    hold_seconds = max(0.0, released - timings_by_stage["live_lock_started"])
    timings_by_stage["max_lock_hold_seconds"] = max(timings_by_stage.get("max_lock_hold_seconds", 0.0), hold_seconds)


def record_partition_swap_timings(
    publish_metrics: dict[str, Any] | None,
    timings_by_stage: Mapping[str, float],
    swap_started: float,
    swap_ended: float,
) -> None:
    """Attach cutover duration and transaction lock-hold telemetry to overlay metrics."""
    if not isinstance(publish_metrics, dict) or (
        "live_lock_started" not in timings_by_stage and "install_seconds" not in timings_by_stage
    ):
        return
    publish_metrics["cutover_seconds"] = round(max(0.0, swap_ended - swap_started), 4)
    if "live_lock_started" in timings_by_stage:
        released = timings_by_stage.get("live_lock_released", swap_ended)
        publish_metrics["cutover_lock_hold_seconds"] = round(
            max(0.0, released - timings_by_stage["live_lock_started"]), 4
        )
    if "max_lock_hold_seconds" in timings_by_stage:
        publish_metrics["cutover_max_lock_hold_seconds"] = round(timings_by_stage["max_lock_hold_seconds"], 4)
    if "install_seconds" in timings_by_stage:
        publish_metrics["cutover_install_seconds"] = timings_by_stage["install_seconds"]
    if timings_by_stage.get("lock_attempt_count"):
        publish_metrics["cutover_lock_attempts"] = int(timings_by_stage["lock_attempt_count"])


def _scoped_swap_max_workers() -> int:
    """Resolve bounded leaf-build concurrency for scoped partition swaps."""
    return max(1, min(OVERLAY_SCOPED_SWAP_MAX_WORKERS, 4))


OVERLAY_PARTITION_INDEX_SUFFIXES: tuple[str, ...] = (
    "source_record_idx",
    "source_run_resource_idx",
    "npi_premise_key_idx",
    "phone_idx",
    "npi_idx",
    "address_key_idx",
    "source_idx",
)

OVERLAY_COLUMN_DDL = """
    source_record_id varchar NOT NULL,
    source_id varchar(64) NOT NULL,
    last_seen_run_id varchar(64),
    resource_type varchar(64) NOT NULL,
    resource_id varchar(256) NOT NULL,
    npi bigint NOT NULL,
    address_key uuid NOT NULL,
    premise_key uuid,
    first_line varchar,
    second_line varchar,
    city_name varchar,
    state_name varchar,
    state_code varchar(2),
    postal_code varchar,
    country_code varchar,
    telephone_number varchar,
    fax_number varchar,
    phone_number varchar(15),
    fax_number_digits varchar(15),
    lat numeric,
    long numeric,
    formatted_address varchar,
    formatted_address_version smallint,
    formatted_address_source varchar(32),
    address_precision varchar(32) NOT NULL DEFAULT 'street',
    source_updated_at timestamp,
    published_at timestamp NOT NULL DEFAULT now(),
    member_record_ids varchar[],
    is_telehealth_only boolean NOT NULL DEFAULT false
"""


@dataclass(frozen=True)
class OverlayPartitionSpec:
    """Planned partition slot holding 1..OVERLAY_MAX_SOURCES_PER_LEAF distinct source IDs."""

    slot_label: str
    bound_values: tuple[str, ...]
    leaf_name: str
    is_elephant: bool = False


@dataclass(frozen=True)
class OverlayLivePartition:
    """One attached level-1 leaf partition discovered from pg_partition_tree."""

    leaf_name: str
    bound_expr: str
    bound_values: tuple[str, ...]
    relkind: str
    relpersistence: str


@dataclass(frozen=True)
class OverlayPartitionSwapSlot:
    """One incumbent-to-replacement (or detach-only) leaf transition."""

    slot_label: str
    old_leaf: str | None
    old_bound_values: tuple[str, ...]
    new_leaf: str | None
    new_bound_values: tuple[str, ...]
    final_leaf_name: str | None
    detached_cleanup_name: str | None


@dataclass(frozen=True)
class OverlayPartitionSwapPlan:
    """Closed cutover contract for a scoped multi-leaf partition swap."""

    candidate_parent: str
    expected_live_bounds: tuple[tuple[str, tuple[str, ...]], ...]
    slots: tuple[OverlayPartitionSwapSlot, ...]
    owner_run_id: str | None = None
    delta_stage_dropped: bool = True
    extra_cleanup_relations: tuple[str, ...] = field(default_factory=tuple)
    scoped_sources: tuple[str, ...] = field(default_factory=tuple)
    leaves_pre_detached: bool = False

    @property
    def candidate_relations(self) -> tuple[str, ...]:
        """Return candidate parent and attached replacement leaf names."""
        leaves = tuple(slot.new_leaf for slot in self.slots if slot.new_leaf)
        return (self.candidate_parent, *leaves)

    @property
    def incumbent_leaves(self) -> tuple[str, ...]:
        """Return incumbent leaf names locked ONLY during atomic cutover."""
        return tuple(sorted({slot.old_leaf for slot in self.slots if slot.old_leaf}))

    @property
    def detached_cleanup_names(self) -> tuple[str, ...]:
        """Return renamed retired leaves eligible for post-commit bounded drop."""
        return tuple(slot.detached_cleanup_name for slot in self.slots if slot.detached_cleanup_name)

    @property
    def expected_post_swap_bounds(self) -> tuple[tuple[str, tuple[str, ...]], ...]:
        """Return sorted (leaf_name, bound_values) expected after cutover commits."""
        by_leaf = dict(self.expected_live_bounds)
        for slot in self.slots:
            if slot.old_leaf:
                by_leaf.pop(slot.old_leaf, None)
            if slot.final_leaf_name and slot.new_bound_values:
                by_leaf[slot.final_leaf_name] = tuple(sorted(slot.new_bound_values))
        return tuple(sorted(by_leaf.items()))


def _sql_quote_literal(value: str) -> str:
    """Quote a non-null string literal safely for PostgreSQL DDL."""
    if "\x00" in value:
        raise ValueError("overlay_partition_bound_contains_nul")
    return "'" + value.replace("'", "''") + "'"


def overlay_hash_bucket(source_id: str, bucket_count: int = OVERLAY_HASH_BUCKET_COUNT) -> int:
    """Return the deterministic SHA-256 hash bucket index for one source_id."""
    digest_prefix = hashlib.sha256(source_id.encode("utf-8")).hexdigest()[:8]
    return int(digest_prefix, 16) % bucket_count


def _generation_token() -> str:
    return os.urandom(4).hex()


def make_elephant_leaf_name(source_id: str, leaf_suffix: str | None = None) -> str:
    """Return a bounded unique leaf name for a dedicated high-volume source."""
    source_hash = hashlib.sha256(source_id.encode("utf-8")).hexdigest()[:12]
    return f"pd_ovl_s_{source_hash}_{leaf_suffix or _generation_token()}"


def make_bucket_leaf_name(bucket: int, chunk_index: int = 0, leaf_suffix: str | None = None) -> str:
    """Return a bounded unique leaf name for one deterministic hash bucket or sub-bucket."""
    suffix = leaf_suffix or _generation_token()
    if chunk_index == 0:
        return f"pd_ovl_b{bucket:02d}_{suffix}"
    return f"pd_ovl_b{bucket:02d}_s{chunk_index:02d}_{suffix}"


def _extract_bucket_from_leaf_name(leaf_name: str) -> int | None:
    if not leaf_name.startswith("pd_ovl_b") or len(leaf_name) < 10:
        return None
    raw_bucket = leaf_name[8:10]
    return int(raw_bucket) if raw_bucket.isdigit() else None


def parse_list_partition_bound(bound_expr: str) -> tuple[str, ...]:
    """Parse PostgreSQL pg_get_expr(relpartbound, oid) for FOR VALUES IN (...) safely."""
    text_expr = (bound_expr or "").strip()
    upper_expr = text_expr.upper()
    if upper_expr == "DEFAULT":
        raise ValueError("overlay_default_partition_unsupported")
    marker = "FOR VALUES IN ("
    if not upper_expr.startswith(marker) or not text_expr.endswith(")"):
        raise ValueError(f"overlay_unsupported_partition_bound:{text_expr[:80]}")
    body = text_expr[len(marker) : -1]
    bound_items: list[str] = []
    cursor = 0
    length = len(body)
    while cursor < length:
        while cursor < length and body[cursor].isspace():
            cursor += 1
        if cursor >= length or body[cursor] != "'":
            raise ValueError(f"overlay_invalid_partition_literal:{body[cursor : cursor + 40]}")
        cursor += 1
        chars: list[str] = []
        is_closed = False
        while cursor < length:
            ch = body[cursor]
            if ch == "'":
                if cursor + 1 < length and body[cursor + 1] == "'":
                    chars.append("'")
                    cursor += 2
                    continue
                cursor += 1
                is_closed = True
                break
            chars.append(ch)
            cursor += 1
        if not is_closed:
            raise ValueError("overlay_unterminated_partition_literal")
        bound_items.append("".join(chars))
        while cursor < length and body[cursor].isspace():
            cursor += 1
        if cursor < length:
            if body[cursor] == ":":
                # Skip optional PostgreSQL type cast suffix like ::character varying(64)
                while cursor < length and body[cursor] != ",":
                    cursor += 1
            if cursor < length:
                if body[cursor] != ",":
                    raise ValueError(f"overlay_invalid_partition_separator:{body[cursor : cursor + 20]}")
                cursor += 1
    if not bound_items:
        raise ValueError("overlay_empty_partition_bound")
    return tuple(bound_items)


def _validate_bound_values(bound_values: Sequence[str]) -> tuple[str, ...]:
    unique_bound_values = tuple(sorted({str(value) for value in bound_values}))
    if not unique_bound_values or any(not val for val in unique_bound_values):
        raise ValueError("overlay_partition_bound_empty")
    if len(unique_bound_values) > OVERLAY_MAX_SOURCES_PER_LEAF:
        raise ValueError(
            f"overlay_partition_bound_exceeds_max:{len(unique_bound_values)}>{OVERLAY_MAX_SOURCES_PER_LEAF}"
        )
    return unique_bound_values


def format_list_bound_values_sql(bound_values: Sequence[str]) -> str:
    """Format validated LIST partition values as a safely quoted SQL list."""
    validated = _validate_bound_values(bound_values)
    return ", ".join(_sql_quote_literal(value) for value in validated)


def overlay_partition_check_sql(bound_values: Sequence[str]) -> str:
    """Return the zero-scan CHECK expression for 1..100 LIST values."""
    validated = _validate_bound_values(bound_values)
    if len(validated) == 1:
        return f"source_id IS NOT NULL AND source_id = {_sql_quote_literal(validated[0])}"
    return f"source_id IS NOT NULL AND source_id IN ({format_list_bound_values_sql(validated)})"


def plan_initial_partition_assignments(
    counts_by_source: Mapping[str, int],
    *,
    elephant_min_rows: int = OVERLAY_ELEPHANT_MIN_ROWS,
    bucket_count: int = OVERLAY_HASH_BUCKET_COUNT,
    max_sources_per_leaf: int = OVERLAY_MAX_SOURCES_PER_LEAF,
    leaf_suffix: str | None = None,
) -> tuple[OverlayPartitionSpec, ...]:
    """Compute deterministic elephant + sub-bucketed hash LIST partition assignments."""
    if max_sources_per_leaf < 1 or max_sources_per_leaf > OVERLAY_MAX_SOURCES_PER_LEAF:
        raise ValueError(f"invalid_max_sources_per_leaf:{max_sources_per_leaf}")
    gen_suffix = leaf_suffix or _generation_token()
    elephants: list[str] = []
    sources_by_bucket: dict[int, list[str]] = {idx: [] for idx in range(bucket_count)}
    for source_id in sorted(counts_by_source):
        count = int(counts_by_source[source_id])
        if count <= 0:
            continue
        if count >= elephant_min_rows:
            elephants.append(source_id)
        else:
            sources_by_bucket[overlay_hash_bucket(source_id, bucket_count)].append(source_id)
    specs: list[OverlayPartitionSpec] = []
    for source_id in elephants:
        source_hash = hashlib.sha256(source_id.encode("utf-8")).hexdigest()[:12]
        specs.append(
            OverlayPartitionSpec(
                slot_label=f"s_{source_hash}",
                bound_values=(source_id,),
                leaf_name=make_elephant_leaf_name(source_id, gen_suffix),
                is_elephant=True,
            )
        )
    for bucket_idx in range(bucket_count):
        members = sorted(sources_by_bucket[bucket_idx])
        if not members:
            continue
        for chunk_idx in range(0, len(members), max_sources_per_leaf):
            sub_idx = chunk_idx // max_sources_per_leaf
            chunk_sources = tuple(members[chunk_idx : chunk_idx + max_sources_per_leaf])
            label = f"b{bucket_idx:02d}" if sub_idx == 0 else f"b{bucket_idx:02d}_s{sub_idx:02d}"
            specs.append(
                OverlayPartitionSpec(
                    slot_label=label,
                    bound_values=chunk_sources,
                    leaf_name=make_bucket_leaf_name(bucket_idx, sub_idx, gen_suffix),
                    is_elephant=False,
                )
            )
    return tuple(specs)


def create_partitioned_overlay_parent_sql(schema: str, table_name: str, fhir: Any) -> str:
    """Create a logged LIST (source_id) partitioned overlay parent without inline PK."""
    table_ref = fhir._qt(schema, table_name)
    return f"CREATE TABLE {table_ref} ({OVERLAY_COLUMN_DDL}) PARTITION BY LIST (source_id);"


def create_overlay_leaf_like_sql(
    fhir: Any,
    schema: str,
    leaf_table: str,
    parent_table: str,
    *,
    unlogged: bool = False,
) -> str:
    """Create a standalone leaf heap inheriting exact defaults and NOT NULL constraints."""
    storage = "UNLOGGED " if unlogged else ""
    leaf_ref = fhir._qt(schema, leaf_table)
    parent_ref = fhir._qt(schema, parent_table)
    return (
        f"CREATE {storage}TABLE {leaf_ref} (LIKE {parent_ref} INCLUDING DEFAULTS INCLUDING CONSTRAINTS) "
        "WITH (autovacuum_enabled = false);"
    )


def overlay_partition_index_statements_by_role(
    fhir: Any,
    schema: str,
    table_name: str,
    *,
    if_not_exists: bool = False,
    only: bool = False,
) -> dict[str, str]:
    """Generate the exact 7 canonical partition-compatible overlay indexes keyed by role suffix."""
    table_ref = fhir._qt(schema, table_name)
    target_clause = f"ONLY {table_ref}" if only else table_ref
    guard = "IF NOT EXISTS " if if_not_exists else ""
    quote_ident = fhir._q
    index_name = fhir._address_overlay_index_name
    return {
        "source_record_idx": (
            f"CREATE UNIQUE INDEX {guard}{quote_ident(index_name(table_name, 'source_record_idx'))} "
            f"ON {target_clause} (source_record_id, source_id);"
        ),
        "source_run_resource_idx": (
            f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'source_run_resource_idx'))} "
            f"ON {target_clause} (source_id, last_seen_run_id, resource_type, resource_id);"
        ),
        "npi_premise_key_idx": (
            f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'npi_premise_key_idx'))} "
            f"ON {target_clause} (npi, premise_key) WHERE premise_key IS NOT NULL;"
        ),
        "phone_idx": (
            f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'phone_idx'))} "
            f"ON {target_clause} (phone_number, npi) "
            f"WHERE phone_number IS NOT NULL AND phone_number::text <> ''::text;"
        ),
        "npi_idx": f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'npi_idx'))} ON {target_clause} (npi);",
        "address_key_idx": (
            f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'address_key_idx'))} "
            f"ON {target_clause} (address_key);"
        ),
        "source_idx": (
            f"CREATE INDEX {guard}{quote_ident(index_name(table_name, 'source_idx'))} ON {target_clause} (source_id);"
        ),
    }


def overlay_partition_index_statements(
    fhir: Any,
    schema: str,
    table_name: str,
    *,
    if_not_exists: bool = False,
    only: bool = False,
) -> list[str]:
    """Generate the exact 7 canonical partition-compatible overlay indexes."""
    return list(
        overlay_partition_index_statements_by_role(
            fhir, schema, table_name, if_not_exists=if_not_exists, only=only
        ).values()
    )


_INDEX_CATALOG_SQL = """
SELECT
    ic.relname::text AS index_name,
    am.amname::text AS access_method,
    idx.indisunique,
    idx.indisexclusion,
    idx.indisprimary,
    idx.indisvalid,
    idx.indisready,
    idx.indislive,
    idx.indnkeyatts,
    idx.indnatts,
    ARRAY(
        SELECT att.attname::text
          FROM unnest(idx.indkey) WITH ORDINALITY AS k(attnum, ord)
          JOIN pg_catalog.pg_attribute AS att
            ON att.attrelid = idx.indrelid AND att.attnum = k.attnum
         ORDER BY k.ord
    ) AS key_columns,
    ARRAY(
        SELECT oc.opcname::text
          FROM unnest(idx.indclass) WITH ORDINALITY AS c(opclass_oid, ord)
          JOIN pg_catalog.pg_opclass AS oc ON oc.oid = c.opclass_oid
         ORDER BY c.ord
    ) AS opclasses,
    ARRAY(
        SELECT COALESCE(coll.collname::text, '')
          FROM unnest(idx.indcollation) WITH ORDINALITY AS co(coll_oid, ord)
          LEFT JOIN pg_catalog.pg_collation AS coll ON coll.oid = co.coll_oid
         ORDER BY co.ord
    ) AS collations,
    idx.indoption::int2[] AS options,
    pg_catalog.pg_get_expr(idx.indpred, idx.indrelid) AS predicate,
    pg_catalog.pg_get_expr(idx.indexprs, idx.indrelid) AS expressions
  FROM pg_catalog.pg_index AS idx
  JOIN pg_catalog.pg_class AS ic ON ic.oid = idx.indexrelid
  JOIN pg_catalog.pg_am AS am ON am.oid = ic.relam
 WHERE idx.indrelid = to_regclass(:relation_ref)
 ORDER BY ic.relname;
"""


def _index_signature(row: Any) -> tuple[Any, ...]:
    """Build a strict order-sensitive structural signature for ATTACH index matching."""
    return (
        str(row[1]),
        bool(row[2]),
        bool(row[3]),
        bool(row[4]),
        int(row[8]),
        int(row[9]),
        tuple(str(item_value) for item_value in (row[10] or ())),
        tuple(str(item_value) for item_value in (row[11] or ())),
        tuple(str(item_value) for item_value in (row[12] or ())),
        tuple(int(item_value) for item_value in (row[13] or ())),
        str(row[14]) if row[14] is not None else None,
        str(row[15]) if row[15] is not None else None,
    )


_EXPECTED_PARTITION_INDEX_SIGNATURES: frozenset[tuple[Any, ...]] = frozenset(
    {
        (
            "btree",
            True,
            False,
            False,
            2,
            2,
            ("source_record_id", "source_id"),
            ("text_ops", "text_ops"),
            ("default", "default"),
            (0, 0),
            None,
            None,
        ),
        (
            "btree",
            False,
            False,
            False,
            4,
            4,
            ("source_id", "last_seen_run_id", "resource_type", "resource_id"),
            ("text_ops", "text_ops", "text_ops", "text_ops"),
            ("default", "default", "default", "default"),
            (0, 0, 0, 0),
            None,
            None,
        ),
        (
            "btree",
            False,
            False,
            False,
            2,
            2,
            ("npi", "premise_key"),
            ("int8_ops", "uuid_ops"),
            ("", ""),
            (0, 0),
            "(premise_key IS NOT NULL)",
            None,
        ),
        (
            "btree",
            False,
            False,
            False,
            2,
            2,
            ("phone_number", "npi"),
            ("text_ops", "int8_ops"),
            ("default", ""),
            (0, 0),
            "((phone_number IS NOT NULL) AND ((phone_number)::text <> ''::text))",
            None,
        ),
        ("btree", False, False, False, 1, 1, ("npi",), ("int8_ops",), ("",), (0,), None, None),
        ("btree", False, False, False, 1, 1, ("address_key",), ("uuid_ops",), ("",), (0,), None, None),
        ("btree", False, False, False, 1, 1, ("source_id",), ("text_ops",), ("default",), (0,), None, None),
    }
)


def expected_partition_index_signatures() -> set[tuple[Any, ...]]:
    """Return the exact 7 expected index signatures for a partitioned overlay parent."""
    return set(_EXPECTED_PARTITION_INDEX_SIGNATURES)


def _assert_all_indexes_live(rows: Sequence[Any], relation_ref: str) -> None:
    for row in rows:
        if not (bool(row[5]) and bool(row[6]) and bool(row[7])):
            raise RuntimeError(f"overlay_index_not_valid_ready_live:{relation_ref}:{row[0]}")


async def assert_leaf_indexes_match_parent(
    fhir: Any,
    schema: str,
    parent_table: str,
    leaf_table: str,
) -> None:
    """Verify exact 1:1 structural match between parent and standalone leaf indexes pre-ATTACH."""
    parent_ref = fhir._qt(schema, parent_table)
    leaf_ref = fhir._qt(schema, leaf_table)
    parent_rows = await fhir.db.all(_INDEX_CATALOG_SQL, relation_ref=parent_ref)
    leaf_rows = await fhir.db.all(_INDEX_CATALOG_SQL, relation_ref=leaf_ref)
    if len(parent_rows) != len(OVERLAY_PARTITION_INDEX_SUFFIXES):
        raise RuntimeError(f"overlay_parent_index_count_mismatch:{parent_ref}:{len(parent_rows)}")
    if len(leaf_rows) != len(parent_rows):
        raise RuntimeError(f"overlay_leaf_index_count_mismatch:{leaf_ref}:{len(leaf_rows)}!={len(parent_rows)}")
    _assert_all_indexes_live(parent_rows, parent_ref)
    _assert_all_indexes_live(leaf_rows, leaf_ref)
    parent_sigs = [_index_signature(row) for row in parent_rows]
    leaf_sigs = [_index_signature(row) for row in leaf_rows]
    if sorted(parent_sigs) != sorted(leaf_sigs):
        raise RuntimeError(f"overlay_leaf_index_signature_mismatch:{leaf_ref}")


async def has_exact_partitioned_overlay_indexes(fhir: Any, relation_ref: str) -> bool:
    """Return True iff relation_ref has the exact 7 valid/ready/live canonical overlay indexes."""
    rows = await fhir.db.all(_INDEX_CATALOG_SQL, relation_ref=relation_ref)
    if len(rows) != len(OVERLAY_PARTITION_INDEX_SUFFIXES):
        return False
    if any(not (bool(row[5]) and bool(row[6]) and bool(row[7])) for row in rows):
        return False
    return {_index_signature(row) for row in rows} == expected_partition_index_signatures()


async def read_live_overlay_partition_catalog(
    fhir: Any,
    schema: str,
    table_name: str,
) -> tuple[OverlayLivePartition, ...]:
    """Read attached level-1 leaf bounds via pg_partition_tree, failing closed on DEFAULT/drift."""
    relation_ref = fhir._qt(schema, table_name)
    catalog_rows = await fhir.db.all(
        """
        SELECT
            lc.relname::text AS leaf_name,
            pg_catalog.pg_get_expr(lc.relpartbound, lc.oid) AS bound_expr,
            lc.relkind::text AS relkind,
            lc.relpersistence::text AS relpersistence,
            (pt.level <> 1 OR NOT pt.isleaf) AS invalid_depth
          FROM pg_catalog.pg_partition_tree(to_regclass(:relation_ref)) AS pt
          JOIN pg_catalog.pg_class AS lc ON lc.oid = pt.relid
         WHERE pt.level > 0
         ORDER BY lc.relname;
        """,
        relation_ref=relation_ref,
    )
    partitions: list[OverlayLivePartition] = []
    for entry in catalog_rows:
        leaf_name, bound_expr, relkind, relpersistence, invalid_depth = (
            str(entry[0]),
            str(entry[1] or ""),
            str(entry[2] or ""),
            str(entry[3] or ""),
            bool(entry[4]),
        )
        if relkind != "r" or invalid_depth:
            raise RuntimeError(f"overlay_invalid_leaf_topology:{table_name}:{leaf_name}")
        bound_values = _validate_bound_values(parse_list_partition_bound(bound_expr))
        partitions.append(
            OverlayLivePartition(
                leaf_name=leaf_name,
                bound_expr=bound_expr,
                bound_values=bound_values,
                relkind=relkind,
                relpersistence=relpersistence,
            )
        )
    return tuple(partitions)


async def assert_stage_source_record_id_grammar(fhir: Any, stage_ref: str) -> None:
    """Reject any row whose representative or member source_record_id disagrees with source_id."""
    bad_row = await fhir.db.first(
        f"""
        SELECT source_id, source_record_id
          FROM {stage_ref}
         WHERE split_part(source_record_id, ':', 3) <> source_id
            OR (
                member_record_ids IS NOT NULL
                AND EXISTS (
                    SELECT 1
                      FROM unnest(member_record_ids) AS member_id
                     WHERE split_part(member_id, ':', 3) <> source_id
                )
            )
         LIMIT 1;
        """
    )
    if bad_row is not None:
        raise RuntimeError(f"overlay_source_record_id_mismatch:source_id={bad_row[0]}:record={bad_row[1]}")


async def should_use_scoped_partition_swap(
    fhir: Any,
    schema: str,
    *,
    source_ids: Sequence[str],
    artifact_generation: int,
    alias_generation: int,
) -> bool:
    """Return True only when a scoped K-leaf swap is safe for every active consumer."""
    if not source_ids or artifact_generation != alias_generation:
        return False
    from process import provider_directory_cms_preparation as cms_prep
    from process import provider_directory_generic_source_artifacts as artifacts
    from process import provider_directory_generic_source_policy as source_policy
    from process import provider_directory_output_snapshot_custody as outputs
    from process import provider_directory_published_source_replacement as published_replacement

    if cms_prep._ACTIVE.get() is not None:
        return False
    if source_policy._PUBLISHER.get() is not None or source_policy._OWNER.get() is not None:
        return False
    if outputs._OUTPUT.get() is not None:
        return False
    if published_replacement._ACTIVE.get() is not None:
        return False
    admission = artifacts.current(fhir)
    if getattr(admission, "recovery", None) is not None or getattr(admission, "replacement_scope", None) is not None:
        return False
    target_kind = await fhir._provider_directory_relation_attribute(
        schema,
        fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
        "relkind",
    )
    return target_kind == "p"


def _extract_chunk_idx_from_leaf_name(leaf_name: str) -> int:
    if "_s" not in leaf_name:
        return 0
    for part_name in leaf_name.split("_"):
        if len(part_name) >= 3 and part_name.startswith("s") and part_name[1:].isdigit():
            return int(part_name[1:])
    return 0


def _ensure_existing_slot(slots_by_key: dict[str, dict[str, Any]], partition: OverlayLivePartition) -> dict[str, Any]:
    slot_key = f"old:{partition.leaf_name}"
    if slot_key not in slots_by_key:
        bucket = _extract_bucket_from_leaf_name(partition.leaf_name)
        chunk_index = _extract_chunk_idx_from_leaf_name(partition.leaf_name) if bucket is not None else 0
        slot_label = (
            (f"b{bucket:02d}" if chunk_index == 0 else f"b{bucket:02d}_s{chunk_index:02d}")
            if bucket is not None
            else f"s_{hashlib.sha256(partition.bound_values[0].encode('utf-8')).hexdigest()[:12]}"
        )
        slots_by_key[slot_key] = {
            "slot_label": slot_label,
            "old_leaf": partition.leaf_name,
            "old_bound_values": partition.bound_values,
            "keep_sources": set(partition.bound_values),
            "delta_sources": set(),
            "is_elephant": bucket is None and len(partition.bound_values) == 1,
            "bucket": bucket,
            "chunk_idx": chunk_index,
        }
    return slots_by_key[slot_key]


def _next_available_chunk_index(used_indices: dict[int, set[int]], bucket: int) -> int:
    candidate = 0
    while candidate in used_indices[bucket]:
        candidate += 1
    used_indices[bucket].add(candidate)
    return candidate


def _assign_new_bucket_source(
    slots_by_key: dict[str, dict[str, Any]],
    bucket_leaves: dict[int, list[OverlayLivePartition]],
    used_chunk_indices: dict[int, set[int]],
    bucket_capacity: dict[str, int],
    source_id: str,
) -> None:
    bucket = overlay_hash_bucket(source_id)
    chosen = next(
        (leaf for leaf in bucket_leaves[bucket] if bucket_capacity[leaf.leaf_name] < OVERLAY_MAX_SOURCES_PER_LEAF),
        None,
    )
    if chosen is not None:
        slot = _ensure_existing_slot(slots_by_key, chosen)
        slot["keep_sources"].add(source_id)
        slot["delta_sources"].add(source_id)
        bucket_capacity[chosen.leaf_name] += 1
        return
    bucket_prefix = f"new_b:{bucket:02d}"
    open_slot_by_key: dict[str, Any] | None = next(
        (
            existing_slot
            for key, existing_slot in slots_by_key.items()
            if (key == bucket_prefix or key.startswith(f"{bucket_prefix}:"))
            and len(existing_slot["keep_sources"]) < OVERLAY_MAX_SOURCES_PER_LEAF
        ),
        None,
    )
    if open_slot_by_key is None:
        chunk_index = _next_available_chunk_index(used_chunk_indices, bucket)
        overflow_key = bucket_prefix if bucket_prefix not in slots_by_key else f"{bucket_prefix}:{chunk_index}"
        open_slot_by_key = {
            "slot_label": f"b{bucket:02d}" if chunk_index == 0 else f"b{bucket:02d}_s{chunk_index:02d}",
            "old_leaf": None,
            "old_bound_values": (),
            "keep_sources": set(),
            "delta_sources": set(),
            "is_elephant": False,
            "bucket": bucket,
            "chunk_idx": chunk_index,
        }
        slots_by_key[overflow_key] = open_slot_by_key
    open_slot_by_key["keep_sources"].add(source_id)
    open_slot_by_key["delta_sources"].add(source_id)


def _assign_scoped_sources_to_slots(
    live_partitions: Sequence[OverlayLivePartition],
    scoped_sources: Sequence[str],
    delta_counts_by_source: Mapping[str, int],
    retained_counts_by_source: Mapping[str, int],
    *,
    owner_run_id: str | None,
    fhir: Any,
) -> dict[str, dict[str, Any]]:
    """Plan touched incumbent and new slots while keeping existing placement sticky."""
    live_leaf_by_source = {source_id: leaf for leaf in live_partitions for source_id in leaf.bound_values}
    leaves_by_bucket: dict[int, list[OverlayLivePartition]] = {
        bucket_index: [] for bucket_index in range(OVERLAY_HASH_BUCKET_COUNT)
    }
    used_chunks_by_bucket: dict[int, set[int]] = {
        bucket_index: set() for bucket_index in range(OVERLAY_HASH_BUCKET_COUNT)
    }
    for leaf in live_partitions:
        bucket = _extract_bucket_from_leaf_name(leaf.leaf_name)
        if bucket is not None and 0 <= bucket < OVERLAY_HASH_BUCKET_COUNT:
            leaves_by_bucket[bucket].append(leaf)
            used_chunks_by_bucket[bucket].add(_extract_chunk_idx_from_leaf_name(leaf.leaf_name))
    slots_by_key: dict[str, dict[str, Any]] = {}
    capacity_by_leaf = {leaf.leaf_name: len(leaf.bound_values) for leaf in live_partitions}
    for source_id in sorted(set(scoped_sources)):
        total_rows = int(delta_counts_by_source.get(source_id, 0)) + int(retained_counts_by_source.get(source_id, 0))
        if source_id in live_leaf_by_source:
            slot = _ensure_existing_slot(slots_by_key, live_leaf_by_source[source_id])
            slot["keep_sources"].discard(source_id) if total_rows <= 0 else slot["delta_sources"].add(source_id)
        elif total_rows >= OVERLAY_ELEPHANT_MIN_ROWS:
            source_hash = hashlib.sha256(source_id.encode("utf-8")).hexdigest()[:12]
            slots_by_key[f"new_s:{source_hash}"] = {
                "slot_label": f"s_{source_hash}",
                "old_leaf": None,
                "old_bound_values": (),
                "keep_sources": {source_id},
                "delta_sources": {source_id},
                "is_elephant": True,
                "bucket": None,
                "chunk_idx": 0,
            }
        elif total_rows > 0:
            _assign_new_bucket_source(
                slots_by_key, leaves_by_bucket, used_chunks_by_bucket, capacity_by_leaf, source_id
            )
    del owner_run_id, fhir
    return slots_by_key


async def _add_and_validate_leaf_check(
    fhir: Any,
    schema: str,
    leaf_table: str,
    bound_values: Sequence[str],
) -> None:
    leaf_ref = fhir._qt(schema, leaf_table)
    check_name = fhir._bounded_identifier(f"{leaf_table}_part_chk")
    check_expr = overlay_partition_check_sql(bound_values)
    await fhir.db.status(f"ALTER TABLE {leaf_ref} ADD CONSTRAINT {fhir._q(check_name)} CHECK ({check_expr});")


async def _assert_single_leaf_index_count(fhir: Any, leaf_ref: str) -> None:
    index_count = int(
        await fhir.db.scalar(
            "SELECT count(*)::bigint FROM pg_catalog.pg_index WHERE indrelid = to_regclass(:leaf_ref);",
            leaf_ref=leaf_ref,
        )
        or 0
    )
    if index_count != len(OVERLAY_PARTITION_INDEX_SUFFIXES):
        raise RuntimeError(f"overlay_attach_created_unexpected_indexes:{leaf_ref}:{index_count}")


async def _freeze_leaf_writes(fhir: Any, schema: str, leaf_table: str) -> None:
    from sqlalchemy import text

    from process.entity_address_publication_permissions import make_relation_read_only
    from process.native_publication_read_access import _clear_read_grants
    from process.provider_directory_projection_stage import _copy_driver

    leaf_ref = fhir._qt(schema, leaf_table)
    for attempt in range(5):
        try:
            async with fhir.db.transaction() as session:
                await session.execute(text("SET LOCAL lock_timeout='100ms'"))
                await session.execute(text(f"LOCK TABLE {leaf_ref} IN SHARE ROW EXCLUSIVE MODE"))
                await make_relation_read_only(session, schema, leaf_table)
                driver = await _copy_driver(session)
                await _clear_read_grants(driver, leaf_ref)
            return
        except Exception as exc:
            if attempt >= 4 or not fhir._is_provider_directory_artifact_cutover_retryable(exc):
                raise
            await asyncio.sleep(0.05 * (attempt + 1))


async def reset_partition_leaves_autovacuum(fhir: Any, schema: str, leaf_names: Sequence[str]) -> None:
    """Best-effort re-enable autovacuum on promoted overlay leaves without blocking readers."""
    for leaf_name in leaf_names:
        if not leaf_name:
            continue
        leaf_ref = fhir._qt(schema, leaf_name)
        try:
            async with fhir.db.transaction():
                await fhir.db.status(f"SET LOCAL lock_timeout = '{OVERLAY_DETACH_DROP_LOCK_TIMEOUT}';")
                await fhir.db.status(f"ALTER TABLE IF EXISTS {leaf_ref} RESET (autovacuum_enabled);")
        except Exception:
            LOGGER.warning("Best-effort autovacuum reset skipped for %s.%s", schema, leaf_name, exc_info=True)


async def _drop_unattached_candidate_leaf(fhir: Any, schema: str, leaf_name: str) -> None:
    """Drop an unattached candidate leaf safely under NOWAIT, refusing attached partitions."""
    leaf_ref = fhir._qt(schema, leaf_name)
    try:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{OVERLAY_DETACH_DROP_LOCK_TIMEOUT}';")
            if not await fhir.db.scalar("SELECT to_regclass(:rel) IS NOT NULL;", rel=leaf_ref):
                return
            await fhir.db.status(f"LOCK TABLE ONLY {leaf_ref} IN ACCESS EXCLUSIVE MODE NOWAIT;")
            is_partition = await fhir.db.scalar(
                "SELECT c.relispartition FROM pg_catalog.pg_class AS c WHERE c.oid = to_regclass(:rel);",
                rel=leaf_ref,
            )
            if is_partition is True:
                LOGGER.warning("Refusing to drop attached partition %s.%s", schema, leaf_name)
                return
            if is_partition is None:
                return
            await fhir.db.status(f"DROP TABLE IF EXISTS {leaf_ref} RESTRICT;")
    except Exception:
        LOGGER.warning("Left candidate overlay leaf %s.%s for orphan cleanup", schema, leaf_name, exc_info=True)


@dataclass(frozen=True)
class _LeafRehearsalOptions:
    unlogged_load: bool = False
    defer_set_logged: bool = False
    created_leaves: list[str] | None = None
    final_leaf_name: str | None = None
    detach_after_rehearsal: bool = False
    rehearsal_lock: asyncio.Lock | None = None
    index_semaphore: asyncio.Semaphore | None = None


async def _create_leaf_indexes(
    fhir: Any,
    schema: str,
    leaf_table: str,
    *,
    index_semaphore: asyncio.Semaphore | None = None,
) -> None:
    statements = overlay_partition_index_statements(fhir, schema, leaf_table, if_not_exists=False)
    if index_semaphore is None or _should_build_leaves_sequentially(fhir, 2):
        for stmt in statements:
            await fhir.db.status(stmt)
        return

    async def _run_index(stmt: str) -> None:
        async with index_semaphore:
            await fhir.db.status(stmt)

    async with asyncio.TaskGroup() as group:
        for stmt in statements:
            group.create_task(_run_index(stmt))


async def _attach_rehearsed_leaf(
    fhir: Any,
    parent_ref: str,
    leaf_ref: str,
    validated_bounds: Sequence[str],
    opts: _LeafRehearsalOptions,
) -> None:
    bound_sql = format_list_bound_values_sql(validated_bounds)

    async def _run_attach() -> None:
        await fhir.db.status(f"ALTER TABLE {parent_ref} ATTACH PARTITION {leaf_ref} FOR VALUES IN ({bound_sql});")
        await _assert_single_leaf_index_count(fhir, leaf_ref)
        if opts.detach_after_rehearsal:
            await fhir.db.status(f"ALTER TABLE {parent_ref} DETACH PARTITION {leaf_ref};")

    if opts.rehearsal_lock is not None:
        async with opts.rehearsal_lock:
            await _run_attach()
        return
    await _run_attach()


async def _rehearse_and_attach_leaf(
    fhir: Any,
    schema: str,
    parent_table: str,
    leaf_table: str,
    bound_values: Sequence[str],
    populate_fn: Callable[[str], Awaitable[None]],
    *,
    unlogged_load: bool = False,
    leaf_options: _LeafRehearsalOptions | None = None,
) -> None:
    """Build, validate, index, log, analyze, freeze, and rehearse-attach a leaf off live."""
    opts = leaf_options or _LeafRehearsalOptions(unlogged_load=unlogged_load)
    validated_bounds = _validate_bound_values(bound_values)
    leaf_ref = fhir._qt(schema, leaf_table)
    parent_ref = fhir._qt(schema, parent_table)
    await fhir.db.status(
        create_overlay_leaf_like_sql(fhir, schema, leaf_table, parent_table, unlogged=opts.unlogged_load)
    )
    if opts.created_leaves is not None:
        opts.created_leaves.append(leaf_table)
    await populate_fn(leaf_ref)
    if opts.unlogged_load and not opts.defer_set_logged:
        await fhir.db.status(f"ALTER TABLE {leaf_ref} SET LOGGED;")
    await _add_and_validate_leaf_check(fhir, schema, leaf_table, validated_bounds)
    await _create_leaf_indexes(fhir, schema, leaf_table, index_semaphore=opts.index_semaphore)
    await assert_leaf_indexes_match_parent(fhir, schema, parent_table, leaf_table)
    await fhir.db.status(f"ANALYZE {leaf_ref};")
    from process import provider_directory_address_overlay_schema as overlay_schema

    if overlay_schema._has_transactional_alter_support(fhir.db):
        await _freeze_leaf_writes(fhir, schema, leaf_table)
    await _attach_rehearsed_leaf(fhir, parent_ref, leaf_ref, validated_bounds, opts)
    if opts.final_leaf_name and opts.final_leaf_name != leaf_table:
        await fhir.db.status(f"ALTER TABLE {leaf_ref} RENAME TO {fhir._q(opts.final_leaf_name)};")


async def set_partitioned_leaves_logged(fhir: Any, schema: str, table_name: str) -> int:
    """Convert any UNLOGGED leaf partitions of table_name to LOGGED (parent is always 'p')."""
    table_ref = fhir._qt(schema, table_name)
    rows = await fhir.db.all(
        """
        SELECT c.relname::text
          FROM pg_catalog.pg_partition_tree(to_regclass(:relation_ref)) AS pt
          JOIN pg_catalog.pg_class AS c ON c.oid = pt.relid
         WHERE pt.isleaf AND c.relkind = 'r' AND c.relpersistence = 'u'
         ORDER BY c.relname;
        """,
        relation_ref=table_ref,
    )
    for row in rows:
        leaf_ref = fhir._qt(schema, str(row[0]))
        await fhir.db.status(f"ALTER TABLE {leaf_ref} SET LOGGED;")
    return len(rows)


async def _fetch_source_counts(fhir: Any, table_ref: str, *, source_ids: Sequence[str] | None = None) -> dict[str, int]:
    if source_ids:
        rows = await fhir.db.all(
            f"SELECT source_id, count(*)::bigint FROM {table_ref} "
            "WHERE source_id = ANY(CAST(:source_ids AS varchar[])) GROUP BY source_id;",
            source_ids=list(source_ids),
        )
    else:
        rows = await fhir.db.all(f"SELECT source_id, count(*)::bigint FROM {table_ref} GROUP BY source_id;")
    return {str(row[0]): int(row[1] or 0) for row in rows if row and row[0] is not None}


def _final_leaf_name_for_slot(slot: Mapping[str, Any], leaf_suffix: str) -> str:
    if slot["is_elephant"]:
        bound = next(iter(slot["keep_sources"]))
        return make_elephant_leaf_name(bound, leaf_suffix)
    bucket = int(slot["bucket"])
    return make_bucket_leaf_name(bucket, int(slot["chunk_idx"]), leaf_suffix)


async def _populate_delta_heap(
    fhir: Any,
    schema: str,
    delta_table: str,
    run_id: str | None,
    source_ids: list[str],
    query_params: dict[str, Any],
    components: list[str],
    *,
    on_delta_created: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Populate and transform only the scoped source rows inside a standalone delta heap."""
    from process import provider_directory_address_batch as overlay_batch
    from process import provider_directory_address_overlay_archive as overlay_archive

    delta_ref = fhir._qt(schema, delta_table)
    await fhir.db.status(
        f"CREATE UNLOGGED TABLE {delta_ref} (LIKE {fhir._qt(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)} INCLUDING DEFAULTS);"
    )
    if on_delta_created is not None:
        on_delta_created()
    async with (
        overlay_batch.archive_scope(fhir, schema),
        overlay_batch.scope(fhir, schema, run_id, source_ids, components),
    ):
        inserted, seconds = await fhir._insert_address_overlay_components(
            schema, delta_table, run_id, source_ids, query_params, components
        )
        metrics_by_name: dict[str, Any] = {
            "inserted": sum(inserted.values()),
            "inserted_by_component": inserted,
            "component_seconds": seconds,
            "components": components,
        }
        metrics_by_name["countries_normalized"] = await fhir._normalize_address_overlay_stage_countries(delta_ref)
        metrics_by_name.update(await fhir._materialize_address_overlay_aliases(schema, delta_ref))
        metrics_by_name["archive_missing_addresses"] = await overlay_archive.archive_missing(fhir, schema, delta_ref)
        metrics_by_name.update(
            await fhir._hydrate_address_overlay_stage_from_archive(schema, delta_ref, source_ids=source_ids)
        )
        resources = (
            None
            if set(components) == set(fhir.ADDRESS_OVERLAY_COMPONENTS)
            else [fhir.ADDRESS_OVERLAY_COMPONENT_RESOURCE_TYPES[component] for component in components]
        )
        metrics_by_name["duplicates_removed"] = await fhir._dedupe_address_overlay_stage(
            delta_ref, source_ids=source_ids, resource_types=resources
        )
        metrics_by_name["telehealth_modality_normalized"] = await overlay_batch._normalize_stage_telehealth_modality(
            fhir, delta_ref
        )
    await assert_stage_source_record_id_grammar(fhir, delta_ref)
    return metrics_by_name


async def _retained_component_counts(
    fhir: Any,
    schema: str,
    live_partitions: Sequence[OverlayLivePartition],
    scoped_sources: Sequence[str],
    components: Sequence[str],
) -> dict[str, int]:
    """Count rows retained from unaffected components for partial-component scoped publishes."""
    if set(components) == set(fhir.ADDRESS_OVERLAY_COMPONENTS):
        return {}
    refresh_types = [fhir.ADDRESS_OVERLAY_COMPONENT_RESOURCE_TYPES[component] for component in components]
    leaf_by_source = {source_id: leaf.leaf_name for leaf in live_partitions for source_id in leaf.bound_values}
    retained_by_source: dict[str, int] = {}
    for source_id in scoped_sources:
        leaf_name = leaf_by_source.get(source_id)
        if not leaf_name:
            continue
        leaf_ref = fhir._qt(schema, leaf_name)
        retained_count = int(
            await fhir.db.scalar(
                f"SELECT count(*)::bigint FROM {leaf_ref} "
                "WHERE source_id = :source_id AND NOT (resource_type = ANY(CAST(:types AS varchar[])));",
                source_id=source_id,
                types=refresh_types,
            )
            or 0
        )
        retained_by_source[source_id] = retained_count
    return retained_by_source


async def _populate_replacement_leaf(
    fhir: Any,
    schema: str,
    leaf_ref: str,
    slot: Mapping[str, Any],
    delta_ref: str,
    columns_sql: str,
    scoped_sources: Sequence[str],
    refresh_types: Sequence[str] | None,
) -> tuple[int, int]:
    """Copy retained rows from the single incumbent leaf and insert scoped delta rows."""
    from process import provider_directory_address_batch as overlay_batch

    copied_existing = 0
    is_fully_replaced = (
        refresh_types is None
        and bool(slot.get("old_bound_values"))
        and set(slot["old_bound_values"]).issubset(scoped_sources)
    )
    if slot["old_leaf"] and not is_fully_replaced:
        old_ref = fhir._qt(schema, slot["old_leaf"])
        if refresh_types:
            predicate = (
                "NOT (source_id = ANY(CAST(:scoped_sources AS varchar[])) "
                "AND resource_type = ANY(CAST(:refresh_types AS varchar[])))"
            )
            query_params_by_name: dict[str, Any] = {
                "scoped_sources": list(scoped_sources),
                "refresh_types": list(refresh_types),
            }
        else:
            predicate = "NOT (source_id = ANY(CAST(:scoped_sources AS varchar[])))"
            query_params_by_name = {"scoped_sources": list(scoped_sources)}
        copied_existing = fhir._coerce_rowcount(
            await fhir.db.status(
                f"INSERT INTO {leaf_ref} ({columns_sql}) SELECT {columns_sql} FROM {old_ref} WHERE {predicate};",
                **query_params_by_name,
            )
        )
    inserted_delta = 0
    delta_sources = sorted(slot["delta_sources"])
    if delta_sources:
        inserted_delta = fhir._coerce_rowcount(
            await fhir.db.status(
                f"INSERT INTO {leaf_ref} ({columns_sql}) "
                f"SELECT {columns_sql} FROM {delta_ref} "
                "WHERE source_id = ANY(CAST(:delta_sources AS varchar[]));",
                delta_sources=delta_sources,
            )
        )
    if copied_existing and refresh_types:
        await overlay_batch._restore_retained_component_telehealth_modality(
            fhir, schema, leaf_ref, scoped_sources=scoped_sources, refresh_types=refresh_types, columns_sql=columns_sql
        )
    if copied_existing or inserted_delta:
        await overlay_batch._normalize_stage_telehealth_modality(fhir, leaf_ref)
    return copied_existing, inserted_delta


@dataclass(frozen=True)
class _ScopedSwapSlotBuildContext:
    owner_run_id: str | None
    candidate_parent: str
    delta_ref: str
    source_ids: list[str]
    refresh_types: Sequence[str] | None


@dataclass(frozen=True)
class _SlotBuildRuntime:
    columns_sql: str
    generation_suffix: str
    rehearsal_lock: asyncio.Lock
    index_semaphore: asyncio.Semaphore | None


def _scoped_leaf_rehearsal_options(created_leaf_names: list[str], runtime: _SlotBuildRuntime) -> _LeafRehearsalOptions:
    return _LeafRehearsalOptions(
        unlogged_load=False,
        created_leaves=created_leaf_names,
        detach_after_rehearsal=True,
        rehearsal_lock=runtime.rehearsal_lock,
        index_semaphore=runtime.index_semaphore,
    )


async def _build_one_scoped_slot(
    fhir: Any,
    schema: str,
    slot_data: Mapping[str, Any],
    build_ctx: _ScopedSwapSlotBuildContext,
    created_leaf_names: list[str],
    runtime: _SlotBuildRuntime,
) -> tuple[OverlayPartitionSwapSlot, int, int]:
    """Build, index, analyze, rehearse-attach, and pre-detach one replacement leaf."""
    old_leaf = slot_data["old_leaf"]
    old_bounds = tuple(slot_data["old_bound_values"])
    keep_sources = tuple(sorted(slot_data["keep_sources"]))
    detached_name = fhir._address_overlay_stage_table_name(build_ctx.owner_run_id) if old_leaf else None
    if not keep_sources:
        return (
            OverlayPartitionSwapSlot(slot_data["slot_label"], old_leaf, old_bounds, None, (), None, detached_name),
            0,
            0,
        )
    new_leaf = fhir._address_overlay_stage_table_name(build_ctx.owner_run_id)
    row_totals = [0, 0]

    async def _fill_slot(leaf_ref: str) -> None:
        copied_count, inserted_delta = await _populate_replacement_leaf(
            fhir,
            schema,
            leaf_ref,
            slot_data,
            build_ctx.delta_ref,
            runtime.columns_sql,
            build_ctx.source_ids,
            build_ctx.refresh_types,
        )
        row_totals[0], row_totals[1] = copied_count, inserted_delta

    await _rehearse_and_attach_leaf(
        fhir,
        schema,
        build_ctx.candidate_parent,
        new_leaf,
        keep_sources,
        _fill_slot,
        leaf_options=_scoped_leaf_rehearsal_options(created_leaf_names, runtime),
    )
    final_name = _final_leaf_name_for_slot(slot_data, runtime.generation_suffix)
    slot = OverlayPartitionSwapSlot(
        slot_data["slot_label"], old_leaf, old_bounds, new_leaf, keep_sources, final_name, detached_name
    )
    return slot, row_totals[0], row_totals[0] + row_totals[1]


async def _build_scoped_swap_slots(
    fhir: Any,
    schema: str,
    slots_by_key: Mapping[str, Mapping[str, Any]],
    build_ctx: _ScopedSwapSlotBuildContext,
    created_leaf_names: list[str],
) -> tuple[list[OverlayPartitionSwapSlot], int, int]:
    """Build and rehearse-attach every replacement leaf for a scoped swap plan."""
    is_sequential = _should_build_leaves_sequentially(fhir, 2)
    runtime = _SlotBuildRuntime(
        columns_sql=", ".join(fhir._provider_directory_address_overlay_columns()),
        generation_suffix=_generation_token(),
        rehearsal_lock=asyncio.Lock(),
        index_semaphore=None if is_sequential else asyncio.Semaphore(OVERLAY_LEAF_INDEX_MAX_WORKERS),
    )
    slot_entries = list(slots_by_key.values())
    slot_outcomes: list[tuple[OverlayPartitionSwapSlot, int, int] | None] = [None] * len(slot_entries)
    max_workers = _scoped_swap_max_workers()
    if len(slot_entries) <= 1 or _should_build_leaves_sequentially(fhir, max_workers):
        for idx, slot_data in enumerate(slot_entries):
            slot_outcomes[idx] = await _build_one_scoped_slot(
                fhir, schema, slot_data, build_ctx, created_leaf_names, runtime
            )
    else:
        leaf_semaphore = asyncio.Semaphore(max_workers)

        async def _run_slot(idx: int, slot_data: Mapping[str, Any]) -> None:
            async with leaf_semaphore:
                slot_outcomes[idx] = await _build_one_scoped_slot(
                    fhir, schema, slot_data, build_ctx, created_leaf_names, runtime
                )

        async with asyncio.TaskGroup() as group:
            for idx, slot_data in enumerate(slot_entries):
                group.create_task(_run_slot(idx, slot_data))
    completed_outcomes = [outcome for outcome in slot_outcomes if outcome is not None]
    return (
        [outcome[0] for outcome in completed_outcomes],
        sum(outcome[1] for outcome in completed_outcomes),
        sum(outcome[2] for outcome in completed_outcomes),
    )


async def _estimate_untouched_live_rows(
    fhir: Any,
    schema: str,
    live_partitions: Sequence[OverlayLivePartition],
    planned_slots: Sequence[OverlayPartitionSwapSlot],
) -> int:
    replaced_leaves = {slot.old_leaf for slot in planned_slots if slot.old_leaf}
    untouched_refs = [
        fhir._qt(schema, leaf.leaf_name) for leaf in live_partitions if leaf.leaf_name not in replaced_leaves
    ]
    if not untouched_refs:
        return 0
    estimated = await fhir.db.scalar(
        "SELECT COALESCE(SUM(GREATEST("
        "COALESCE(st.n_live_tup, 0), "
        "CASE WHEN c.reltuples > 0 THEN c.reltuples::bigint ELSE 0 END"
        ")), 0)::bigint "
        "FROM unnest(CAST(:refs AS text[])) AS req(ref_name) "
        "JOIN pg_catalog.pg_class AS c ON c.oid = to_regclass(req.ref_name) "
        "LEFT JOIN pg_catalog.pg_stat_user_tables AS st ON st.relid = c.oid;",
        refs=untouched_refs,
    )
    return int(estimated or 0)


async def _prepare_scoped_swap_parent_and_slots(
    fhir: Any,
    schema: str,
    candidate_parent: str,
    slots_by_key: Mapping[str, Mapping[str, Any]],
    build_ctx: _ScopedSwapSlotBuildContext,
    created_leaf_names: list[str],
) -> tuple[list[OverlayPartitionSwapSlot], int, int]:
    """Create candidate parent indexes and build pre-detached replacement leaves."""
    for statement in overlay_partition_index_statements(fhir, schema, candidate_parent, if_not_exists=False):
        await fhir.db.status(statement)
    return await _build_scoped_swap_slots(fhir, schema, slots_by_key, build_ctx, created_leaf_names)


async def _plan_scoped_slots_from_delta(
    fhir: Any,
    schema: str,
    live_partitions: Sequence[OverlayLivePartition],
    delta_ref: str,
    source_ids: list[str],
    components: list[str],
    owner_run_id: str | None,
) -> tuple[dict[str, dict[str, Any]], list[str] | None]:
    delta_counts = await _fetch_source_counts(fhir, delta_ref)
    retained_counts = await _retained_component_counts(fhir, schema, live_partitions, source_ids, components)
    slots_by_key = _assign_scoped_sources_to_slots(
        live_partitions, source_ids, delta_counts, retained_counts, owner_run_id=owner_run_id, fhir=fhir
    )
    refresh_types = (
        None
        if set(components) == set(fhir.ADDRESS_OVERLAY_COMPONENTS)
        else [fhir.ADDRESS_OVERLAY_COMPONENT_RESOURCE_TYPES[component] for component in components]
    )
    return slots_by_key, refresh_types


async def _cleanup_scoped_build_artifacts(
    fhir: Any,
    schema: str,
    candidate_parent: str,
    created_leaf_names: Sequence[str],
    delta_ref: str,
    *,
    is_candidate_created: bool,
    is_delta_created: bool,
) -> None:
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    async def _cleanup_all() -> None:
        if is_candidate_created:
            await fhir._drop_address_overlay_stage_best_effort(fhir._qt(schema, candidate_parent))
        for leaf_name in created_leaf_names:
            await _drop_unattached_candidate_leaf(fhir, schema, leaf_name)
        if is_delta_created:
            await fhir._drop_address_overlay_stage_best_effort(delta_ref)

    await overlay_stage_ops.drain_overlay_cleanup_if_unbound(fhir, _cleanup_all())


@dataclass(frozen=True)
class _ScopedSwapFinalizeContext:
    live_partitions: Sequence[OverlayLivePartition]
    expected_live_bounds: tuple[tuple[str, tuple[str, ...]], ...]
    candidate_parent: str
    planned_slots: Sequence[OverlayPartitionSwapSlot]
    total_copied: int
    swap_rows: int
    build_ctx: _ScopedSwapSlotBuildContext


async def _finalize_scoped_swap_plan(
    fhir: Any,
    schema: str,
    stage_metrics: dict[str, Any],
    finalize_ctx: _ScopedSwapFinalizeContext,
) -> OverlayPartitionSwapPlan:
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops

    untouched_rows = await _estimate_untouched_live_rows(
        fhir, schema, finalize_ctx.live_partitions, finalize_ctx.planned_slots
    )
    stage_metrics.update(
        {
            "copied_existing": finalize_ctx.total_copied,
            "swap_stage_rows": finalize_ctx.swap_rows,
            "estimated_untouched_rows": untouched_rows,
            "stage_rows": finalize_ctx.swap_rows + untouched_rows,
            "partition_swap_slots": len(finalize_ctx.planned_slots),
        }
    )
    swap_plan = OverlayPartitionSwapPlan(
        finalize_ctx.candidate_parent,
        finalize_ctx.expected_live_bounds,
        tuple(finalize_ctx.planned_slots),
        finalize_ctx.build_ctx.owner_run_id,
        scoped_sources=tuple(sorted(set(finalize_ctx.build_ctx.source_ids))),
        leaves_pre_detached=True,
    )
    if not swap_plan.expected_post_swap_bounds:
        LOGGER.warning("Scoped overlay partition swap will leave an empty partitioned root")
    await overlay_stage_ops.drain_overlay_stage_drop_on_cancel(fhir, finalize_ctx.build_ctx.delta_ref)
    return swap_plan


async def _index_scoped_delta_if_needed(
    fhir: Any,
    delta_table: str,
    delta_ref: str,
    slots_by_key: Mapping[str, Mapping[str, Any]],
    stage_metrics: dict[str, Any],
) -> str | None:
    """Index delta_ref(source_id) when multiple replacement leaves will read a sizable delta."""
    delta_slot_count = sum(1 for slot in slots_by_key.values() if slot.get("delta_sources"))
    delta_rows = max(0, int(stage_metrics.get("inserted") or 0) - int(stage_metrics.get("duplicates_removed") or 0))
    if delta_slot_count < 2 or delta_rows < OVERLAY_SCOPED_DELTA_INDEX_MIN_ROWS:
        stage_metrics["delta_source_indexed"] = False
        return None
    index_name = fhir._bounded_identifier(f"{delta_table}_source_idx")
    await fhir.db.status(f"CREATE INDEX {fhir._q(index_name)} ON {delta_ref} (source_id);")
    await fhir.db.status(f"ANALYZE {delta_ref};")
    stage_metrics["delta_source_indexed"] = True
    return index_name


async def _init_scoped_swap_inputs(
    fhir: Any,
    schema: str,
    owner_run_id: str | None,
) -> tuple[Sequence[OverlayLivePartition], tuple[tuple[str, tuple[str, ...]], ...], str, str, str]:
    live_partitions = await read_live_overlay_partition_catalog(
        fhir, schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    )
    expected_live_bounds = tuple(sorted((leaf.leaf_name, leaf.bound_values) for leaf in live_partitions))
    delta_table = fhir._address_overlay_stage_table_name(owner_run_id)
    delta_ref = fhir._qt(schema, delta_table)
    candidate_parent = fhir._address_overlay_stage_table_name(owner_run_id)
    return live_partitions, expected_live_bounds, delta_table, delta_ref, candidate_parent


async def build_scoped_partition_swap_stage(
    fhir: Any,
    schema: str,
    *,
    owner_run_id: str | None,
    run_id: str | None,
    source_ids: list[str],
    query_params: dict[str, Any],
    components: list[str],
) -> tuple[dict[str, Any], OverlayPartitionSwapPlan]:
    """Build scoped replacement leaves attached to a private candidate parent."""
    live_partitions, expected_live_bounds, delta_table, delta_ref, candidate_parent = await _init_scoped_swap_inputs(
        fhir, schema, owner_run_id
    )
    created_leaf_names: list[str] = []
    creation_flags = [False, False]
    try:
        stage_metrics = await _populate_delta_heap(
            fhir,
            schema,
            delta_table,
            run_id,
            source_ids,
            query_params,
            components,
            on_delta_created=lambda: creation_flags.__setitem__(0, True),
        )
        slots_by_key, refresh_types = await _plan_scoped_slots_from_delta(
            fhir, schema, live_partitions, delta_ref, source_ids, components, owner_run_id
        )
        await _index_scoped_delta_if_needed(fhir, delta_table, delta_ref, slots_by_key, stage_metrics)
        await fhir.db.status(create_partitioned_overlay_parent_sql(schema, candidate_parent, fhir))
        creation_flags[1] = True
        build_ctx = _ScopedSwapSlotBuildContext(owner_run_id, candidate_parent, delta_ref, source_ids, refresh_types)
        planned_slots, total_copied, swap_rows = await _prepare_scoped_swap_parent_and_slots(
            fhir, schema, candidate_parent, slots_by_key, build_ctx, created_leaf_names
        )
        finalize_ctx = _ScopedSwapFinalizeContext(
            live_partitions,
            expected_live_bounds,
            candidate_parent,
            planned_slots,
            total_copied,
            swap_rows,
            build_ctx,
        )
        swap_plan = await _finalize_scoped_swap_plan(fhir, schema, stage_metrics, finalize_ctx)
        creation_flags[0] = False
        return stage_metrics, swap_plan
    except BaseException:
        await _cleanup_scoped_build_artifacts(
            fhir,
            schema,
            candidate_parent,
            created_leaf_names,
            delta_ref,
            is_candidate_created=creation_flags[1],
            is_delta_created=creation_flags[0],
        )
        raise


async def lock_partition_swap_relations_nowait(
    execute_sql: Callable[[str], Awaitable[Any]],
    fhir: Any,
    schema: str,
    target_relation: str,
    plan: OverlayPartitionSwapPlan,
) -> None:
    """Lock candidate relations, then ONLY parent and touched incumbent leaves using NOWAIT."""
    for candidate_rel in plan.candidate_relations:
        await execute_sql(f"LOCK TABLE ONLY {fhir._qt(schema, candidate_rel)} IN ACCESS EXCLUSIVE MODE NOWAIT;")
    timings_by_stage = _SWAP_CUTOVER_TIMINGS.get()
    if timings_by_stage is not None:
        timings_by_stage["lock_attempt_count"] = timings_by_stage.get("lock_attempt_count", 0.0) + 1.0
    await execute_sql(f"LOCK TABLE ONLY {fhir._qt(schema, target_relation)} IN ACCESS EXCLUSIVE MODE NOWAIT;")
    if timings_by_stage is not None:
        timings_by_stage["live_lock_started"] = time.monotonic()
    for old_leaf in plan.incumbent_leaves:
        await execute_sql(f"LOCK TABLE ONLY {fhir._qt(schema, old_leaf)} IN ACCESS EXCLUSIVE MODE NOWAIT;")


async def install_partition_swap_stage(fhir: Any, stage: Any) -> None:
    """Atomically detach old leaves and attach pre-validated replacement leaves under NOWAIT."""
    install_started = time.monotonic()
    plan: OverlayPartitionSwapPlan = stage.partition_swap_plan
    schema = stage.schema
    target_table = stage.target_relation
    target_ref = fhir._qt(schema, target_table)
    candidate_ref = fhir._qt(schema, plan.candidate_parent)

    live_partitions = await read_live_overlay_partition_catalog(fhir, schema, target_table)
    observed_bounds = tuple(sorted((partition.leaf_name, partition.bound_values) for partition in live_partitions))
    if observed_bounds != plan.expected_live_bounds:
        raise fhir.ProviderDirectoryArtifactBuildStale(f"{target_table}:partition_bounds_changed")
    if not await has_exact_partitioned_overlay_indexes(fhir, target_ref):
        raise RuntimeError(f"overlay_pre_swap_indexes_invalid:{target_table}")

    for slot in plan.slots:
        if slot.old_leaf:
            old_ref = fhir._qt(schema, slot.old_leaf)
            await fhir.db.status(f"ALTER TABLE {target_ref} DETACH PARTITION {old_ref};")
            if slot.detached_cleanup_name:
                await fhir.db.status(f"ALTER TABLE {old_ref} RENAME TO {fhir._q(slot.detached_cleanup_name)};")
        if slot.new_leaf and slot.final_leaf_name:
            new_ref = fhir._qt(schema, slot.new_leaf)
            if not plan.leaves_pre_detached:
                await fhir.db.status(f"ALTER TABLE {candidate_ref} DETACH PARTITION {new_ref};")
            bound_sql = format_list_bound_values_sql(slot.new_bound_values)
            await fhir.db.status(f"ALTER TABLE {target_ref} ATTACH PARTITION {new_ref} FOR VALUES IN ({bound_sql});")
            await fhir.db.status(f"ALTER TABLE {new_ref} RENAME TO {fhir._q(slot.final_leaf_name)};")

    post_partitions = await read_live_overlay_partition_catalog(fhir, schema, target_table)
    post_bounds = tuple(sorted((partition.leaf_name, partition.bound_values) for partition in post_partitions))
    if post_bounds != plan.expected_post_swap_bounds:
        raise RuntimeError(f"overlay_post_swap_bounds_mismatch:{target_table}")
    if not await has_exact_partitioned_overlay_indexes(fhir, target_ref):
        raise RuntimeError(f"overlay_post_swap_indexes_invalid:{target_table}")
    await fhir.db.status(f"DROP TABLE {candidate_ref};")
    install_seconds = round(time.monotonic() - install_started, 4)
    timings = _SWAP_CUTOVER_TIMINGS.get()
    if timings is not None:
        timings["install_seconds"] = install_seconds
    LOGGER.info(
        "Installed overlay partition swap for %s.%s slots=%d install_seconds=%.4f",
        schema,
        target_table,
        len(plan.slots),
        install_seconds,
    )


async def post_commit_partition_swap_cleanup(
    fhir: Any,
    schema: str,
    target_table: str,
    plan: OverlayPartitionSwapPlan,
) -> dict[str, int]:
    """Refresh parent statistics, re-enable autovacuum, and drop detached leaves safely."""
    try:
        await fhir.db.status(f"ANALYZE ONLY {fhir._qt(schema, target_table)};")
    except Exception:
        LOGGER.warning("Post-swap ANALYZE failed for %s.%s", schema, target_table, exc_info=True)
    promoted_leaves = [slot.final_leaf_name for slot in plan.slots if slot.final_leaf_name]
    await reset_partition_leaves_autovacuum(fhir, schema, promoted_leaves)
    cleanup_counts_by_state = {"removed": 0, "busy": 0}
    for cleanup_name in plan.detached_cleanup_names:
        dropped_state = await _drop_detached_leaf_atomically(fhir, schema, cleanup_name)
        if dropped_state is not None:
            cleanup_counts_by_state[dropped_state] += 1
    return cleanup_counts_by_state


async def _drop_detached_leaf_atomically(fhir: Any, schema: str, cleanup_name: str) -> str | None:
    leaf_ref = fhir._qt(schema, cleanup_name)
    try:
        async with fhir.db.transaction():
            await fhir.db.status(f"SET LOCAL lock_timeout = '{OVERLAY_DETACH_DROP_LOCK_TIMEOUT}';")
            exists = await fhir.db.scalar("SELECT to_regclass(:rel) IS NOT NULL;", rel=leaf_ref)
            if not exists:
                return None
            await fhir.db.status(f"LOCK TABLE ONLY {leaf_ref} IN ACCESS EXCLUSIVE MODE NOWAIT;")
            is_partition = await fhir.db.scalar(
                "SELECT c.relispartition FROM pg_catalog.pg_class AS c WHERE c.oid = to_regclass(:rel);",
                rel=leaf_ref,
            )
            if is_partition is True:
                LOGGER.warning("Refusing to drop still-attached partition %s.%s", schema, cleanup_name)
                return "busy"
            if is_partition is None:
                return None
            await fhir.db.status(f"DROP TABLE IF EXISTS {leaf_ref} RESTRICT;")
        return "removed"
    except Exception:
        LOGGER.warning("Left detached overlay leaf %s.%s for orphan cleanup", schema, cleanup_name, exc_info=True)
        return "busy"


@dataclass(frozen=True)
class FullPartitionStageOptions:
    """Optional overrides for building a complete partitioned overlay stage."""

    counts_by_source: Mapping[str, int] | None = None
    max_workers: int = 2
    select_transform_fn: Callable[[str, OverlayPartitionSpec], Awaitable[None]] | None = None
    unlogged_load: bool = True
    owner_run_id: str | None = None
    defer_set_logged: bool = False


@dataclass(frozen=True)
class _FullLeafBuildTarget:
    schema: str
    stage_table: str
    source_table_ref: str
    columns_sql: str
    rehearsal_lock: asyncio.Lock | None = None
    index_semaphore: asyncio.Semaphore | None = None


async def _populate_full_leaf(
    fhir: Any,
    target_ctx: _FullLeafBuildTarget,
    spec: OverlayPartitionSpec,
    opts: FullPartitionStageOptions,
    created_leaves: list[str],
) -> None:
    temp_leaf_name = fhir._address_overlay_stage_table_name(opts.owner_run_id)

    async def _fill_leaf(target_leaf_ref: str) -> None:
        if opts.select_transform_fn is not None:
            await opts.select_transform_fn(target_leaf_ref, spec)
            return
        bound_sql = format_list_bound_values_sql(spec.bound_values)
        await fhir.db.status(
            f"INSERT INTO {target_leaf_ref} ({target_ctx.columns_sql}) "
            f"SELECT {target_ctx.columns_sql} FROM {target_ctx.source_table_ref} WHERE source_id IN ({bound_sql});"
        )

    await _rehearse_and_attach_leaf(
        fhir,
        target_ctx.schema,
        target_ctx.stage_table,
        temp_leaf_name,
        spec.bound_values,
        _fill_leaf,
        leaf_options=_LeafRehearsalOptions(
            unlogged_load=opts.unlogged_load,
            defer_set_logged=opts.defer_set_logged,
            created_leaves=created_leaves,
            final_leaf_name=spec.leaf_name,
            rehearsal_lock=target_ctx.rehearsal_lock,
            index_semaphore=target_ctx.index_semaphore,
        ),
    )


def _should_build_leaves_sequentially(fhir: Any, max_workers: int) -> bool:
    from process import provider_directory_cms_preparation as cms_prep

    if max_workers <= 1 or cms_prep._ACTIVE.get() is not None:
        return True
    binding_fn = getattr(getattr(fhir, "db", None), "_transaction_binding", None)
    if not callable(binding_fn):
        return True
    return binding_fn() is not None


async def build_full_partitioned_overlay_stage(
    fhir: Any,
    schema: str,
    source_table_ref: str,
    *,
    stage_table: str,
    max_workers: int = 2,
    unlogged_load: bool = True,
    options: FullPartitionStageOptions | None = None,
) -> tuple[OverlayPartitionSpec, ...]:
    """Build a complete LIST (source_id) partitioned stage off live."""
    from process import provider_directory_address_overlay_stage_ops as overlay_stage_ops
    from process import provider_directory_cms_preparation as cms_prep

    opts = options or FullPartitionStageOptions(max_workers=max_workers, unlogged_load=unlogged_load)
    resolved_counts = (
        dict(opts.counts_by_source)
        if opts.counts_by_source is not None
        else await _fetch_source_counts(fhir, source_table_ref)
    )
    specs = plan_initial_partition_assignments(resolved_counts)
    parent_ref = fhir._qt(schema, stage_table)
    columns_sql = ", ".join(fhir._provider_directory_address_overlay_columns())
    created_leaves: list[str] = []
    is_parent_created = False
    try:
        async with cms_prep.active_nonprofile_sql_transaction(fhir):
            await fhir.db.status(create_partitioned_overlay_parent_sql(schema, stage_table, fhir))
            is_parent_created = True
            for statement in overlay_partition_index_statements(fhir, schema, stage_table, if_not_exists=False):
                await fhir.db.status(statement)
        await _build_all_full_leaves(
            fhir, schema, stage_table, source_table_ref, specs, columns_sql, opts, created_leaves
        )
        async with cms_prep.active_nonprofile_sql_transaction(fhir):
            await fhir.db.status(f"ANALYZE ONLY {parent_ref};")
    except BaseException:

        async def _cleanup_full_build() -> None:
            if is_parent_created:
                await fhir._drop_address_overlay_stage_best_effort(parent_ref)
            for leaf_name in created_leaves:
                await _drop_unattached_candidate_leaf(fhir, schema, leaf_name)

        await overlay_stage_ops.drain_overlay_cleanup_if_unbound(fhir, _cleanup_full_build())
        raise
    return specs


async def _build_all_full_leaves(
    fhir: Any,
    schema: str,
    stage_table: str,
    source_table_ref: str,
    specs: Sequence[OverlayPartitionSpec],
    columns_sql: str,
    opts: FullPartitionStageOptions,
    created_leaves: list[str],
) -> None:
    from process import provider_directory_cms_preparation as cms_prep

    is_sequential_index = _should_build_leaves_sequentially(fhir, 2)
    target_ctx = _FullLeafBuildTarget(
        schema=schema,
        stage_table=stage_table,
        source_table_ref=source_table_ref,
        columns_sql=columns_sql,
        rehearsal_lock=asyncio.Lock(),
        index_semaphore=None if is_sequential_index else asyncio.Semaphore(OVERLAY_LEAF_INDEX_MAX_WORKERS),
    )
    if _should_build_leaves_sequentially(fhir, opts.max_workers):
        for spec in specs:
            async with cms_prep.active_nonprofile_sql_transaction(fhir):
                await _populate_full_leaf(fhir, target_ctx, spec, opts, created_leaves)
        return
    semaphore = asyncio.Semaphore(max(1, min(int(opts.max_workers), 4)))

    async def _build_with_limit(spec: OverlayPartitionSpec) -> None:
        async with semaphore:
            await _populate_full_leaf(fhir, target_ctx, spec, opts, created_leaves)

    async with asyncio.TaskGroup() as group:
        for spec in specs:
            group.create_task(_build_with_limit(spec))


async def retry_partition_swap_with_jitter(
    operation: Callable[[], Awaitable[Any]],
    *,
    is_retryable: Callable[[Exception], bool],
    budget_seconds: float = OVERLAY_SWAP_RETRY_BUDGET_SECONDS,
) -> Any:
    """Retry NOWAIT cutover attempts with jittered backoff without queueing ahead of readers."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + budget_seconds
    attempt = 0
    while True:
        try:
            return await operation()
        except Exception as exc:
            attempt += 1
            remaining = deadline - loop.time()
            if not is_retryable(exc) or remaining <= 0:
                raise
            delay = min(OVERLAY_SWAP_RETRY_MAX_SECONDS, OVERLAY_SWAP_RETRY_BASE_SECONDS * (2 ** min(attempt, 5)))
            await asyncio.sleep(min(remaining, delay * random.uniform(0.5, 1.5)))


def with_partition_swap_plan(stage: Any, plan: OverlayPartitionSwapPlan) -> Any:
    """Attach an OverlayPartitionSwapPlan to a prepared artifact stage."""
    return replace(stage, partition_swap_plan=plan)
