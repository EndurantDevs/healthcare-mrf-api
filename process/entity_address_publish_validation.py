# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Planner-guarded, single-pass publish integrity validation for EntityAddressUnified."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from process import entity_address_batch as address_batches
from process import entity_address_cutover_contract as cutover_contract
from process.ext import address_alias_sql

_RESIDUAL_NESTLOOP_MAX_ACTIVE_ALIASES = 500_000
_RESIDUAL_NESTLOOP_MAX_MATCH_PROBE = 100_000
_COMBINED_SCAN_NESTLOOP_OFF_MIN_PAGES = 16_384
_ORDINARY_VALIDATION_WORK_MEM = "512MB"

_LEADING_ADDRESS_KEY_BTREE_SQL = """
SELECT EXISTS (
    SELECT 1
      FROM pg_catalog.pg_class AS tbl
      JOIN pg_catalog.pg_index AS ix ON ix.indrelid = tbl.oid
      JOIN pg_catalog.pg_class AS idx ON idx.oid = ix.indexrelid
      JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
      JOIN pg_catalog.pg_opclass AS opc ON opc.oid = ix.indclass[0]
      JOIN pg_catalog.pg_attribute AS att
        ON att.attrelid = tbl.oid AND att.attnum = ix.indkey[0]
     WHERE tbl.oid = to_regclass(:relation_ref)
       AND tbl.relkind = 'r'
       AND NOT tbl.relhassubclass
       AND am.amname = 'btree'
       AND opc.opcdefault
       AND ix.indisvalid
       AND ix.indisready
       AND ix.indislive
       AND NOT ix.indcheckxmin
       AND ix.indpred IS NULL
       AND ix.indexprs IS NULL
       AND att.attnum > 0
       AND NOT att.attisdropped
       AND att.attname = 'address_key'
       AND (ix.indcollation[0] = 0 OR ix.indcollation[0] = att.attcollation)
);
"""

_UNIQUE_ADDRESS_KEY_BTREE_SQL = """
SELECT EXISTS (
    SELECT 1
      FROM pg_catalog.pg_class AS tbl
      JOIN pg_catalog.pg_index AS ix ON ix.indrelid = tbl.oid
      JOIN pg_catalog.pg_class AS idx ON idx.oid = ix.indexrelid
      JOIN pg_catalog.pg_am AS am ON am.oid = idx.relam
      JOIN pg_catalog.pg_opclass AS opc ON opc.oid = ix.indclass[0]
      JOIN pg_catalog.pg_attribute AS att
        ON att.attrelid = tbl.oid AND att.attnum = ix.indkey[0]
     WHERE tbl.oid = to_regclass(:relation_ref)
       AND tbl.relkind = 'r'
       AND NOT tbl.relhassubclass
       AND am.amname = 'btree'
       AND opc.opcdefault
       AND ix.indisunique
       AND ix.indimmediate
       AND ix.indisvalid
       AND ix.indisready
       AND ix.indislive
       AND NOT ix.indcheckxmin
       AND ix.indpred IS NULL
       AND ix.indexprs IS NULL
       AND ix.indnkeyatts = 1
       AND att.attnum > 0
       AND NOT att.attisdropped
       AND att.attname = 'address_key'
       AND (ix.indcollation[0] = 0 OR ix.indcollation[0] = att.attcollation)
);
"""

_STAGE_HEAP_PAGES_SQL = """
SELECT COALESCE(tbl.relpages, 0)::bigint
  FROM pg_catalog.pg_class AS tbl
 WHERE tbl.oid = to_regclass(:relation_ref)
   AND tbl.relkind = 'r';
"""


@dataclass(frozen=True)
class ValidationRelations:
    """Validated schema-qualified stage and archive relation identifiers."""

    db_schema: str
    stage_table: str
    archive_schema: str
    archive_table: str
    has_archive: bool


@dataclass(frozen=True)
class ValidationCapabilities:
    """Planner and index eligibility facts collected inside an ACCESS SHARE transaction."""

    has_match_fn: bool
    has_alias_kind: bool
    has_stage_address_key_index: bool
    has_archive_address_key_index: bool
    has_unique_archive_key: bool
    stage_pages: int
    is_active_alias_bounded: bool


@dataclass(frozen=True)
class StageArchiveCounts:
    """Exact counts computed across stage-only and archive-joined publish invariants."""

    stale_alias_generation_rows: int = 0
    practice_null_address_key_rows: int = 0
    fallback_archive_identity_mismatch_rows: int = 0
    invalid_coordinate_rows: int = 0
    unresolved_merged_into_rows: int = 0
    archive_coordinate_mismatch_rows: int = 0
    archive_missing_coordinate_rows: int = 0
    missing_archive_address_key_rows: int = 0
    archive_identity_mismatch_rows: int = 0


def _alias_relation_ref(db_schema: str) -> str:
    return f'"{db_schema}"."{address_alias_sql.ADDRESS_ALIAS_TABLE}"'


def build_residual_alias_probe_sql(
    *,
    schema: str,
    stage_relation: str,
    has_evidence_match_fn: bool,
    has_alias_kind: bool,
    limit_rows: int = _RESIDUAL_NESTLOOP_MAX_MATCH_PROBE,
) -> str:
    """Build a lateral-pinned bounded probe driving from active aliases into stage address_key."""
    aliases = _alias_relation_ref(schema)
    kind_guard = (
        f"\n                 AND active.alias_kind <> '{address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}'"
        if not has_evidence_match_fn and has_alias_kind
        else ""
    )
    return (
        "/* residual_alias_probe */\n"
        "SELECT COUNT(*)::bigint\n"
        "  FROM (\n"
        "        SELECT 1\n"
        "          FROM (\n"
        "                SELECT active.source_address_key\n"
        f"                  FROM {aliases} AS active\n"
        f"                 WHERE active.revoked_at IS NULL{kind_guard}\n"
        "                OFFSET 0\n"
        "               ) AS active\n"
        "          CROSS JOIN LATERAL (\n"
        "                SELECT 1\n"
        f"                  FROM {stage_relation} AS staged\n"
        "                 WHERE staged.address_key = active.source_address_key\n"
        "                OFFSET 0\n"
        "          ) AS matched\n"
        f"         LIMIT {int(limit_rows) + 1}\n"
        "       ) AS probe;"
    )


_RESIDUAL_ALIAS_NESTLOOP_TEMPLATE = """/* residual_alias_mode:{mode} */
WITH distinct_staged AS MATERIALIZED (
    SELECT
        staged.address_key AS source_address_key,
        staged.first_line,
        staged.second_line,
        staged.city_name,
        staged.state_name,
        staged.postal_code,
        COALESCE(staged.country_code, 'US') AS country_code,
        active.target_address_key,
        active.alias_kind,
        count(*)::bigint AS row_count
      FROM (
            SELECT
                source_address_key,
                target_address_key,
                alias_kind
              FROM {aliases}
             WHERE revoked_at IS NULL
            OFFSET 0
           ) AS active
      CROSS JOIN LATERAL (
            SELECT
                stage_row.address_key,
                stage_row.first_line,
                stage_row.second_line,
                stage_row.city_name,
                stage_row.state_name,
                stage_row.postal_code,
                stage_row.country_code
              FROM {stage_relation} AS stage_row
             WHERE stage_row.address_key = active.source_address_key
            OFFSET 0
      ) AS staged
     GROUP BY
        staged.address_key,
        staged.first_line,
        staged.second_line,
        staged.city_name,
        staged.state_name,
        staged.postal_code,
        COALESCE(staged.country_code, 'US'),
        active.target_address_key,
        active.alias_kind
)
SELECT COALESCE(SUM(staged.row_count), 0)::bigint
  FROM distinct_staged AS staged
  LEFT JOIN {archive_relation} AS target
    ON target.address_key = staged.target_address_key
   AND target.merged_into IS NULL
 WHERE CASE
           WHEN target.address_key IS NULL THEN TRUE
           ELSE {reval}
       END{limit_clause};"""


def build_residual_alias_nestloop_sql(
    *,
    schema: str,
    stage_relation: str,
    archive_relation: str,
    limit_zero: bool = False,
) -> str:
    """Build a lateral-pinned evidence residual query driving from active aliases into stage."""
    reval = address_alias_sql._evidence_reval_case_sql(
        schema=schema,
        alias_name="staged",
        source_alias="staged",
        target_alias="target",
    )
    return _RESIDUAL_ALIAS_NESTLOOP_TEMPLATE.format(
        mode="nestloop_limit_zero" if limit_zero else "nestloop",
        aliases=_alias_relation_ref(schema),
        stage_relation=stage_relation,
        archive_relation=archive_relation,
        reval=reval,
        limit_clause="\n LIMIT 0" if limit_zero else "",
    )


def build_residual_alias_mode_sql(base_sql: str, *, mode: str) -> str:
    """Tag residual alias SQL with its execution mode so cached plans never mix modes."""
    return f"/* residual_alias_mode:{mode} */\n{base_sql.lstrip()}"


def _stage_filter_expressions(native: Any) -> tuple[str, str, str, str]:
    invalid_coord_expr = native._coordinate_invalid_sql("t")
    return (
        "COUNT(*) FILTER (WHERE t.base_address_version IS DISTINCT FROM :base_address_version)::bigint "
        "AS stale_alias_generation_rows",
        "COUNT(*) FILTER (WHERE t.type = 'practice' AND t.address_key IS NULL)::bigint "
        "AS practice_null_address_key_rows",
        "COUNT(*) FILTER (WHERE t.address_key IS NULL "
        f"AND COALESCE(t.archive_identity_version, '') <> '{native.ARCHIVE_IDENTITY_VERSION}')::bigint "
        "AS fallback_archive_identity_mismatch_rows",
        f"COUNT(*) FILTER (WHERE ({invalid_coord_expr}))::bigint AS invalid_coordinate_rows",
    )


def _archive_filter_expressions(native: Any, *, include_missing: bool) -> list[str]:
    eps = native.ARCHIVE_COORDINATE_EPSILON_DEGREES
    exprs = [
        "COUNT(*) FILTER (WHERE a.address_key IS NOT NULL AND a.merged_into IS NOT NULL)::bigint "
        "AS unresolved_merged_into_rows",
        "COUNT(*) FILTER (WHERE a.address_key IS NOT NULL AND a.merged_into IS NULL "
        "AND a.lat IS NOT NULL AND a.long IS NOT NULL "
        f"AND (t.lat IS NULL OR t.long IS NULL OR ABS(t.lat - a.lat) > {eps} OR ABS(t.long - a.long) > {eps}))::bigint "
        "AS archive_coordinate_mismatch_rows",
        "COUNT(*) FILTER (WHERE a.address_key IS NOT NULL AND a.merged_into IS NULL "
        "AND (a.lat IS NULL OR a.long IS NULL))::bigint AS archive_missing_coordinate_rows",
    ]
    if include_missing:
        exprs.append(
            "COUNT(*) FILTER (WHERE t.address_key IS NOT NULL "
            "AND (a.address_key IS NULL OR a.merged_into IS NOT NULL))::bigint AS missing_archive_address_key_rows"
        )
    exprs.append(
        "COUNT(*) FILTER (WHERE a.address_key IS NOT NULL AND a.merged_into IS NULL "
        "AND COALESCE(t.archive_identity_version, '') "
        "IS DISTINCT FROM ('v' || COALESCE(a.identity_version, 2)::text))::bigint AS archive_identity_mismatch_rows"
    )
    return exprs


def build_combined_stage_archive_counts_sql(native: Any, relations: ValidationRelations) -> str:
    """Build the single-pass 9-in-1 LEFT JOIN ONLY query for unique-indexed archive heaps."""
    select_list = ",\n    ".join(
        [*_stage_filter_expressions(native), *_archive_filter_expressions(native, include_missing=True)]
    )
    return (
        "/* publish_validation_combined_9in1 */\n"
        f"SELECT\n    {select_list}\n"
        f"  FROM {relations.db_schema}.{relations.stage_table} AS t\n"
        f"  LEFT JOIN ONLY {relations.archive_schema}.{relations.archive_table} AS a\n"
        "    ON a.address_key = t.address_key;"
    )


def build_stage_only_counts_sql(native: Any, relations: ValidationRelations) -> str:
    """Build the single-pass 4-in-1 query for stage-only validation counts."""
    select_list = ",\n    ".join(_stage_filter_expressions(native))
    return (
        "/* publish_validation_stage_only */\n"
        f"SELECT\n    {select_list}\n"
        f"  FROM {relations.db_schema}.{relations.stage_table} AS t;"
    )


def build_archive_inner_counts_sql(native: Any, relations: ValidationRelations) -> str:
    """Build the 4-in-1 inner-join archive query preserving exact multiplicity for non-unique archives."""
    select_list = ",\n    ".join(_archive_filter_expressions(native, include_missing=False))
    return (
        "/* publish_validation_archive_inner */\n"
        f"SELECT\n    {select_list}\n"
        f"  FROM {relations.db_schema}.{relations.stage_table} AS t\n"
        f"  JOIN {relations.archive_schema}.{relations.archive_table} AS a\n"
        "    ON a.address_key = t.address_key\n"
        " WHERE t.address_key IS NOT NULL;"
    )


def build_missing_archive_key_sql(relations: ValidationRelations) -> str:
    """Build the exact NOT EXISTS missing-archive check for views and non-unique archive tables."""
    return (
        "/* publish_validation_missing_archive */\n"
        "SELECT COUNT(*)::bigint\n"
        f"  FROM {relations.db_schema}.{relations.stage_table} AS t\n"
        " WHERE t.address_key IS NOT NULL\n"
        "   AND NOT EXISTS (\n"
        "       SELECT 1\n"
        f"         FROM {relations.archive_schema}.{relations.archive_table} AS a\n"
        "        WHERE a.address_key = t.address_key\n"
        "          AND a.merged_into IS NULL\n"
        "   );"
    )


def _ordinary_validation_work_mem(native: Any) -> str:
    env_fn = getattr(native, "_env_sql_setting", None)
    if callable(env_fn):
        configured = env_fn("HLTHPRT_ENTITY_ADDRESS_UNIFIED_WORK_MEM", _ORDINARY_VALIDATION_WORK_MEM)
        if configured:
            return str(configured)
    return _ORDINARY_VALIDATION_WORK_MEM


def _validation_sql_settings(
    native: Any,
    *,
    enable_settings: tuple[tuple[str, str], ...],
    include_work_mem: bool,
) -> tuple[tuple[str, str], ...]:
    """Build planner settings while keeping admitted work_mem/temp_file_limit untouched."""
    if native.preparation_admission._ADMISSION.get() is not None:
        return enable_settings
    if include_work_mem:
        return (("work_mem", _ordinary_validation_work_mem(native)), *enable_settings)
    return enable_settings


def _is_borrowed_transaction(database: Any) -> bool:
    binding_fn = getattr(database, "_transaction_binding", None)
    return callable(binding_fn) and binding_fn() is not None


@asynccontextmanager
async def _validation_transaction_scope(native: Any):
    """Hold one transaction across relation locking, catalog probes, and validation SQL."""
    if _is_borrowed_transaction(native.db):
        yield True
        return
    async with native.db.transaction():
        yield False


@asynccontextmanager
async def _planner_settings_scope(
    native: Any,
    settings: tuple[tuple[str, str], ...],
    *,
    restore_after: bool,
):
    """Apply planner GUCs inside an active transaction, restoring prior settings when requested."""
    if not settings:
        yield
        return
    if restore_after:
        setting_names = [name for name, _value in settings]
        applied_setting_names: set[str] = set()
        async with cutover_contract.preserve_transaction_sql_settings(
            native.db,
            setting_names,
            native._sql_literal,
            applied_setting_names=applied_setting_names,
        ):
            applied = await cutover_contract.apply_transaction_sql_settings(
                native.db, settings, native._sql_literal, native.logger
            )
            applied_setting_names.update(applied)
            await native.preparation_admission.verify_sql_settings(native.db)
            yield
        return
    await cutover_contract.apply_transaction_sql_settings(native.db, settings, native._sql_literal, native.logger)
    await native.preparation_admission.verify_sql_settings(native.db)
    yield


async def _lock_existing_relations_access_share(native: Any, relation_refs: tuple[str, ...]) -> set[str]:
    """Acquire ACCESS SHARE locks in deterministic order and return locked relation refs."""
    existing_refs: list[str] = []
    for relation_ref in sorted(set(relation_refs)):
        is_present = bool(
            await native.preparation_admission.read_scalar(
                native.db, "SELECT to_regclass(:relation_ref) IS NOT NULL;", relation_ref=relation_ref
            )
        )
        if is_present:
            existing_refs.append(relation_ref)
    if existing_refs:
        await native.db.status(f"LOCK TABLE {', '.join(existing_refs)} IN ACCESS SHARE MODE;")
    return set(existing_refs)


async def _is_active_alias_count_bounded(native: Any, db_schema: str) -> bool:
    """Return True when active alias rows are at or below the nested-loop cap."""
    alias_ref = _alias_relation_ref(db_schema)
    has_alias_table = bool(
        await native.preparation_admission.read_scalar(
            native.db, "SELECT to_regclass(:relation_ref) IS NOT NULL;", relation_ref=alias_ref
        )
    )
    if not has_alias_table:
        return False
    return bool(
        await native.preparation_admission.read_scalar(
            native.db,
            f"SELECT NOT EXISTS (SELECT 1 FROM {alias_ref} WHERE revoked_at IS NULL OFFSET :limit_rows);",
            limit_rows=_RESIDUAL_NESTLOOP_MAX_ACTIVE_ALIASES,
        )
    )


async def _probe_validation_capabilities(native: Any, relations: ValidationRelations) -> ValidationCapabilities:
    """Inspect alias schema capabilities and ordinary-heap B-tree index eligibility under ACCESS SHARE."""
    stage_ref = f"{relations.db_schema}.{relations.stage_table}"
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    alias_ref = _alias_relation_ref(relations.db_schema)
    alias_caps = await native.preparation_admission.read_first(
        native.db,
        address_alias_sql.ALIAS_SCHEMA_CAPABILITIES_SQL,
        fn_sig=f'"{relations.db_schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}',
        alias_rel=alias_ref,
    )
    has_stage_idx = bool(
        await native.preparation_admission.read_scalar(
            native.db, _LEADING_ADDRESS_KEY_BTREE_SQL, relation_ref=stage_ref
        )
    )
    stage_pages = int(
        await native.preparation_admission.read_scalar(native.db, _STAGE_HEAP_PAGES_SQL, relation_ref=stage_ref) or 0
    )
    has_archive_idx = False
    has_unique_archive = False
    if relations.has_archive:
        has_archive_idx = bool(
            await native.preparation_admission.read_scalar(
                native.db, _LEADING_ADDRESS_KEY_BTREE_SQL, relation_ref=archive_ref
            )
        )
        has_unique_archive = bool(
            await native.preparation_admission.read_scalar(
                native.db, _UNIQUE_ADDRESS_KEY_BTREE_SQL, relation_ref=archive_ref
            )
        )
    is_bounded = await _is_active_alias_count_bounded(native, relations.db_schema) if has_stage_idx else False
    return ValidationCapabilities(
        has_match_fn=bool(alias_caps and alias_caps.has_match_fn),
        has_alias_kind=bool(alias_caps and alias_caps.has_alias_kind),
        has_stage_address_key_index=has_stage_idx,
        has_archive_address_key_index=has_archive_idx,
        has_unique_archive_key=has_unique_archive,
        stage_pages=stage_pages,
        is_active_alias_bounded=is_bounded,
    )


def can_use_residual_nestloop(caps: ValidationCapabilities) -> bool:
    """Allow lateral nested-loop probing when stage is indexed, active aliases are bounded, and evidence deps exist."""
    if not caps.has_stage_address_key_index or not caps.is_active_alias_bounded:
        return False
    if not caps.has_match_fn:
        return True
    return caps.has_alias_kind and caps.has_archive_address_key_index


async def _try_residual_alias_nestloop(
    native: Any,
    relations: ValidationRelations,
    caps: ValidationCapabilities,
    *,
    probe_limit: int,
) -> int | None:
    """Probe and count residual aliases via lateral nested loop, returning None above probe_limit."""
    stage_ref = f"{relations.db_schema}.{relations.stage_table}"
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    nl_settings = _validation_sql_settings(
        native,
        enable_settings=(("enable_mergejoin", "off"), ("enable_hashjoin", "off"), ("enable_memoize", "off")),
        include_work_mem=False,
    )
    probe_sql = build_residual_alias_probe_sql(
        schema=relations.db_schema,
        stage_relation=stage_ref,
        has_evidence_match_fn=caps.has_match_fn,
        has_alias_kind=caps.has_alias_kind,
        limit_rows=probe_limit,
    )
    async with _planner_settings_scope(native, nl_settings, restore_after=True):
        probe_count = int(await native.preparation_admission.read_scalar(native.db, probe_sql) or 0)
        if probe_count == 0:
            if caps.has_match_fn:
                schema_check_sql = build_residual_alias_nestloop_sql(
                    schema=relations.db_schema,
                    stage_relation=stage_ref,
                    archive_relation=archive_ref,
                    limit_zero=True,
                )
                await native.preparation_admission.read_scalar(native.db, schema_check_sql)
            return 0
        if not caps.has_match_fn and probe_count <= probe_limit:
            return probe_count
        if probe_count <= probe_limit:
            nl_sql = build_residual_alias_nestloop_sql(
                schema=relations.db_schema, stage_relation=stage_ref, archive_relation=archive_ref
            )
            return int(await native.preparation_admission.read_scalar(native.db, nl_sql) or 0)
    return None


async def _execute_residual_alias_in_txn(
    native: Any,
    relations: ValidationRelations,
    caps: ValidationCapabilities,
    *,
    is_borrowed_txn: bool,
    probe_limit: int,
) -> int:
    if can_use_residual_nestloop(caps):
        nl_count = await _try_residual_alias_nestloop(native, relations, caps, probe_limit=probe_limit)
        if nl_count is not None:
            return nl_count
    stage_ref = f"{relations.db_schema}.{relations.stage_table}"
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    base_sql = address_alias_sql.residual_alias_source_count_sql(
        schema=relations.db_schema,
        stage_relation=stage_ref,
        archive_relation=archive_ref,
        alias_relation=_alias_relation_ref(relations.db_schema),
        has_evidence_match_fn=caps.has_match_fn,
        has_alias_kind=caps.has_alias_kind,
    )
    hash_settings = _validation_sql_settings(
        native,
        enable_settings=(("enable_mergejoin", "off"), ("enable_hashjoin", "on")),
        include_work_mem=True,
    )
    hash_sql = build_residual_alias_mode_sql(base_sql, mode="hash")
    async with _planner_settings_scope(native, hash_settings, restore_after=is_borrowed_txn):
        return int(await native.preparation_admission.read_scalar(native.db, hash_sql) or 0)


async def _count_residual_alias_rows(
    native: Any,
    relations: ValidationRelations,
    *,
    probe_limit: int = _RESIDUAL_NESTLOOP_MAX_MATCH_PROBE,
) -> int:
    """Lock relations, probe capabilities, and count residual active alias rows in one transaction."""
    stage_ref = f"{relations.db_schema}.{relations.stage_table}"
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    lock_targets = (stage_ref, _alias_relation_ref(relations.db_schema), archive_ref)
    async with _validation_transaction_scope(native) as is_borrowed_txn:
        locked_refs = await _lock_existing_relations_access_share(native, lock_targets)
        has_archive_in_txn = archive_ref in locked_refs
        if has_archive_in_txn != relations.has_archive:
            raise RuntimeError(
                "entity_address_publish_validation_archive_presence_changed:"
                f"expected={relations.has_archive}:observed={has_archive_in_txn}"
            )
        caps = await _probe_validation_capabilities(native, relations)
        return await _execute_residual_alias_in_txn(
            native,
            relations,
            caps,
            is_borrowed_txn=is_borrowed_txn,
            probe_limit=probe_limit,
        )


def _archive_join_enable_settings(caps: ValidationCapabilities) -> tuple[tuple[str, str], ...]:
    should_disable_nestloop = caps.stage_pages >= _COMBINED_SCAN_NESTLOOP_OFF_MIN_PAGES or not (
        caps.has_archive_address_key_index or caps.has_stage_address_key_index
    )
    if should_disable_nestloop:
        return (("enable_mergejoin", "off"), ("enable_hashjoin", "on"), ("enable_nestloop", "off"))
    return (("enable_mergejoin", "off"), ("enable_hashjoin", "on"))


async def _try_combined_9in1_counts(
    native: Any,
    relations: ValidationRelations,
    join_settings: tuple[tuple[str, str], ...],
    expected_base_version: str,
    *,
    is_borrowed_txn: bool,
) -> StageArchiveCounts | None:
    """Run LEFT JOIN ONLY 9-in-1 scan and re-verify uninherited uniqueness before accepting it."""
    combined_sql = build_combined_stage_archive_counts_sql(native, relations)
    async with _planner_settings_scope(native, join_settings, restore_after=is_borrowed_txn):
        combined_row = await native.preparation_admission.read_first(
            native.db, combined_sql, base_address_version=expected_base_version
        )
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    is_still_unique = bool(
        await native.preparation_admission.read_scalar(
            native.db, _UNIQUE_ADDRESS_KEY_BTREE_SQL, relation_ref=archive_ref
        )
    )
    if not is_still_unique:
        return None
    return StageArchiveCounts(*(int(count_value or 0) for count_value in combined_row[:9]))


async def _execute_stage_archive_counts_in_txn(
    native: Any,
    relations: ValidationRelations,
    caps: ValidationCapabilities,
    expected_base_version: str,
    *,
    is_borrowed_txn: bool,
) -> StageArchiveCounts:
    if not relations.has_archive:
        stage_sql = build_stage_only_counts_sql(native, relations)
        stage_row = await native.preparation_admission.read_first(
            native.db, stage_sql, base_address_version=expected_base_version
        )
        return StageArchiveCounts(
            stale_alias_generation_rows=int(stage_row[0] or 0),
            practice_null_address_key_rows=int(stage_row[1] or 0),
            fallback_archive_identity_mismatch_rows=int(stage_row[2] or 0),
            invalid_coordinate_rows=int(stage_row[3] or 0),
        )
    join_settings = _validation_sql_settings(
        native, enable_settings=_archive_join_enable_settings(caps), include_work_mem=True
    )
    if caps.has_unique_archive_key:
        combined = await _try_combined_9in1_counts(
            native, relations, join_settings, expected_base_version, is_borrowed_txn=is_borrowed_txn
        )
        if combined is not None:
            return combined
    stage_sql = build_stage_only_counts_sql(native, relations)
    inner_sql = build_archive_inner_counts_sql(native, relations)
    missing_sql = build_missing_archive_key_sql(relations)
    stage_row = await native.preparation_admission.read_first(
        native.db, stage_sql, base_address_version=expected_base_version
    )
    async with _planner_settings_scope(native, join_settings, restore_after=is_borrowed_txn):
        inner_row = await native.preparation_admission.read_first(native.db, inner_sql)
        missing_rows = int(await native.preparation_admission.read_scalar(native.db, missing_sql) or 0)
    return StageArchiveCounts(
        stale_alias_generation_rows=int(stage_row[0] or 0),
        practice_null_address_key_rows=int(stage_row[1] or 0),
        fallback_archive_identity_mismatch_rows=int(stage_row[2] or 0),
        invalid_coordinate_rows=int(stage_row[3] or 0),
        unresolved_merged_into_rows=int(inner_row[0] or 0),
        archive_coordinate_mismatch_rows=int(inner_row[1] or 0),
        archive_missing_coordinate_rows=int(inner_row[2] or 0),
        missing_archive_address_key_rows=missing_rows,
        archive_identity_mismatch_rows=int(inner_row[3] or 0),
    )


async def _count_stage_and_archive_invariants(
    native: Any,
    relations: ValidationRelations,
    expected_base_version: str,
) -> StageArchiveCounts:
    """Lock relations, prove archive uniqueness, and compute stage/archive counts in one transaction."""
    stage_ref = f"{relations.db_schema}.{relations.stage_table}"
    archive_ref = f"{relations.archive_schema}.{relations.archive_table}"
    async with _validation_transaction_scope(native) as is_borrowed_txn:
        locked_refs = await _lock_existing_relations_access_share(native, (stage_ref, archive_ref))
        has_archive_in_txn = archive_ref in locked_refs
        if has_archive_in_txn != relations.has_archive:
            raise RuntimeError(
                "entity_address_publish_validation_archive_presence_changed:"
                f"expected={relations.has_archive}:observed={has_archive_in_txn}"
            )
        caps = await _probe_validation_capabilities(native, relations)
        return await _execute_stage_archive_counts_in_txn(
            native,
            relations,
            caps,
            expected_base_version,
            is_borrowed_txn=is_borrowed_txn,
        )


async def _validate_location_key_uniqueness(
    native: Any,
    relations: ValidationRelations,
) -> tuple[bool, int, int]:
    """Verify staged location_key non-nullability and uniqueness when no validated PK exists."""
    is_pk_validated = bool(await native._is_location_primary_key_validated(relations.db_schema, relations.stage_table))
    if is_pk_validated:
        return True, 0, 0
    null_keys = int(
        await native.preparation_admission.read_scalar(
            native.db,
            f"SELECT COUNT(*) FROM {relations.db_schema}.{relations.stage_table} WHERE location_key IS NULL;",
        )
        or 0
    )
    duplicate_keys = int(
        await native.preparation_admission.read_scalar(
            native.db,
            f"""
            SELECT COUNT(*)
              FROM (
                    SELECT location_key
                      FROM {relations.db_schema}.{relations.stage_table}
                     GROUP BY location_key
                    HAVING COUNT(*) > 1
                   ) AS duplicate_locations;
            """,
        )
        or 0
    )
    return False, null_keys, duplicate_keys


async def _fetch_practice_null_by_source(native: Any, relations: ValidationRelations, practice_null_rows: int) -> list:
    """Fetch top sources with NULL practice address_key only when such rows exist."""
    if practice_null_rows <= 0:
        return []
    return list(
        await native.preparation_admission.read_all(
            native.db,
            f"""
            SELECT COALESCE(source, 'unknown') AS source, COUNT(*)::bigint AS rows
              FROM {relations.db_schema}.{relations.stage_table} AS t
              LEFT JOIN LATERAL unnest(t.address_sources) AS source ON TRUE
             WHERE t.type = 'practice'
               AND t.address_key IS NULL
          GROUP BY COALESCE(source, 'unknown')
          ORDER BY rows DESC, source
             LIMIT 20;
            """,
        )
    )


async def _validate_bridge_orphans(
    native: Any,
    relations: ValidationRelations,
    support_stage_class_map: dict[type, type],
) -> tuple[dict[str, int], list[str]]:
    """Verify every support bridge stage table exists and references staged location keys."""
    bridge_orphan_count_map: dict[str, int] = {}
    bridge_failures: list[str] = []
    for model, support_stage_cls in support_stage_class_map.items():
        if model is native.EntityAddressEvidence:
            continue
        bridge_table = native._validate_schema_name(support_stage_cls.__tablename__)
        if not await native._has_table(relations.db_schema, bridge_table):
            bridge_failures.append(f"support stage table {bridge_table} is missing")
            bridge_orphan_count_map[bridge_table] = -1
            continue
        orphan_count = int(
            await native.preparation_admission.read_scalar(
                native.db,
                f"""
                SELECT COUNT(*)
                  FROM {relations.db_schema}.{bridge_table} AS b
                 WHERE NOT EXISTS (
                       SELECT 1
                         FROM {relations.db_schema}.{relations.stage_table} AS t
                        WHERE t.location_key = b.location_key
                 );
                """,
            )
            or 0
        )
        bridge_orphan_count_map[bridge_table] = orphan_count
        if orphan_count:
            bridge_failures.append(f"{orphan_count} rows in {bridge_table} reference missing staged location_key")
    return bridge_orphan_count_map, bridge_failures


def _build_integrity_metrics(
    *,
    alias_generation: int,
    residual_alias_source_rows: int,
    counts: StageArchiveCounts,
    location_key_state: tuple[bool, int, int],
    practice_null_by_source_rows: list[Any],
    bridge_orphan_count_map: dict[str, int],
) -> dict[str, int | dict[str, int]]:
    """Assemble the canonical publish-integrity metric dictionary."""
    is_pk_validated, null_location_keys, duplicate_location_keys = location_key_state
    return {
        "address_alias_generation": alias_generation,
        "residual_alias_source_rows": residual_alias_source_rows,
        "stale_alias_generation_rows": counts.stale_alias_generation_rows,
        "location_key_constraint_validated": is_pk_validated,
        "null_location_keys": null_location_keys,
        "duplicate_location_keys": duplicate_location_keys,
        "unresolved_merged_into_rows": counts.unresolved_merged_into_rows,
        "missing_archive_address_key_rows": counts.missing_archive_address_key_rows,
        "archive_coordinate_mismatch_rows": counts.archive_coordinate_mismatch_rows,
        "archive_missing_coordinate_rows": counts.archive_missing_coordinate_rows,
        "practice_null_address_key_rows": counts.practice_null_address_key_rows,
        **address_batches.null_key_metrics(practice_null_by_source_rows),
        "archive_identity_mismatch_rows": counts.archive_identity_mismatch_rows,
        "fallback_archive_identity_mismatch_rows": counts.fallback_archive_identity_mismatch_rows,
        "invalid_coordinate_rows": counts.invalid_coordinate_rows,
        "bridge_orphans": bridge_orphan_count_map,
    }


def _collect_integrity_failures(
    native: Any,
    *,
    residual_alias_source_rows: int,
    counts: StageArchiveCounts,
    location_key_state: tuple[bool, int, int],
    bridge_failures: list[str],
) -> list[str]:
    """Collect publish-integrity failure messages in canonical legacy order."""
    _is_pk_validated, null_location_keys, duplicate_location_keys = location_key_state
    failures: list[str] = []
    if residual_alias_source_rows:
        failures.append(f"{residual_alias_source_rows} staged rows retain active alias source keys")
    if counts.stale_alias_generation_rows:
        failures.append(f"{counts.stale_alias_generation_rows} staged rows use a stale address alias generation")
    if null_location_keys:
        failures.append(f"{null_location_keys} staged rows have NULL location_key")
    if duplicate_location_keys:
        failures.append(f"{duplicate_location_keys} duplicate staged location_key values")
    if counts.unresolved_merged_into_rows:
        failures.append(
            f"{counts.unresolved_merged_into_rows} staged rows point to address_archive_v2.merged_into redirects"
        )
    if counts.missing_archive_address_key_rows:
        failures.append(
            f"{counts.missing_archive_address_key_rows} staged rows have address_key values missing from address_archive_v2"
        )
    if counts.archive_missing_coordinate_rows and native._is_env_enabled(
        "HLTHPRT_ENTITY_ADDRESS_UNIFIED_REQUIRE_ARCHIVE_COORDINATES",
        False,
    ):
        failures.append(
            f"{counts.archive_missing_coordinate_rows} staged rows reference archive addresses without coordinates"
        )
    if counts.archive_identity_mismatch_rows:
        failures.append(
            f"{counts.archive_identity_mismatch_rows} staged rows do not match address_archive_v2 identity_version"
        )
    if counts.fallback_archive_identity_mismatch_rows:
        failures.append(
            f"{counts.fallback_archive_identity_mismatch_rows} staged rows without address_key use a non-current archive_identity_version"
        )
    if counts.invalid_coordinate_rows:
        failures.append(f"{counts.invalid_coordinate_rows} staged rows have invalid latitude/longitude values")
    failures.extend(bridge_failures)
    return failures


async def validate_publish_integrity(
    native: Any,
    db_schema: str,
    stage_table: str,
    support_stage_class_map: dict[type, type],
    *,
    test_mode: bool,
    archive_relation: tuple[str, str] | None = None,
) -> dict[str, int | dict[str, int]]:
    """Validate staged address and support-table publish invariants with guarded single-pass scans."""
    if test_mode:
        return {}
    valid_schema = native._validate_schema_name(db_schema)
    valid_stage = native._validate_schema_name(stage_table)
    archive_schema, archive_table = (
        (valid_schema, native._validate_schema_name(native.candidate_preparation.table_name("address_archive_v2")))
        if archive_relation is None
        else tuple(native._validate_schema_name(identifier) for identifier in archive_relation)
    )
    has_archive = bool(await native._has_table(archive_schema, archive_table))
    relations = ValidationRelations(
        db_schema=valid_schema,
        stage_table=valid_stage,
        archive_schema=archive_schema,
        archive_table=archive_table,
        has_archive=has_archive,
    )
    alias_generation = await native._address_alias_generation(valid_schema)
    expected_base_version = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}{alias_generation}"
    residual_alias_source_rows, counts = await native.preparation_admission.validation_operations(
        native.db,
        lambda: _count_residual_alias_rows(native, relations),
        lambda: _count_stage_and_archive_invariants(native, relations, expected_base_version),
    )
    location_key_state = await _validate_location_key_uniqueness(native, relations)
    practice_null_by_source_rows = await _fetch_practice_null_by_source(
        native, relations, counts.practice_null_address_key_rows
    )
    bridge_orphan_count_map, bridge_failures = await _validate_bridge_orphans(
        native, relations, support_stage_class_map
    )
    metric_map = _build_integrity_metrics(
        alias_generation=alias_generation,
        residual_alias_source_rows=int(residual_alias_source_rows or 0),
        counts=counts,
        location_key_state=location_key_state,
        practice_null_by_source_rows=practice_null_by_source_rows,
        bridge_orphan_count_map=bridge_orphan_count_map,
    )
    failures = _collect_integrity_failures(
        native,
        residual_alias_source_rows=int(residual_alias_source_rows or 0),
        counts=counts,
        location_key_state=location_key_state,
        bridge_failures=bridge_failures,
    )
    if failures:
        raise RuntimeError("EntityAddressUnified publish integrity validation failed: " + "; ".join(failures))
    return metric_map


BOUNDED_STAGE_COMMENT = "entity_address_bounded_stage_v1"


def stage_model_class(make_class_fn, model_cls, import_date: str, db_schema: str | None = None):
    """Build a stage model class honoring schema_override when db_schema differs from the model schema."""
    model_schema = getattr(getattr(model_cls, "__table__", None), "schema", None)
    if db_schema and db_schema != model_schema:
        return make_class_fn(model_cls, import_date, schema_override=db_schema)
    return make_class_fn(model_cls, import_date)


def support_stage_classes_for_schema(support_fn, main_model, import_date: str, db_schema: str):
    """Call _support_stage_classes passing db_schema only when it overrides the default model schema."""
    model_schema = getattr(getattr(main_model, "__table__", None), "schema", None)
    return support_fn(import_date, db_schema) if db_schema != model_schema else support_fn(import_date)


def resolve_limit_per_source(task: Mapping[str, Any], test_mode: bool, default_test_limit: int) -> int | None:
    """Resolve optional per-source row limit from task payload or test-mode default."""
    limit_any_mode_raw = (
        task.get("limit_per_source") if task.get("limit_per_source") not in (None, "") else task.get("source_limit")
    )
    if limit_any_mode_raw not in (None, ""):
        return max(int(limit_any_mode_raw), 0)
    if test_mode:
        raw_test_limit = task.get("test_limit_per_source")
        return max(int(raw_test_limit), 0) if raw_test_limit not in (None, "") else default_test_limit
    return None


def is_bounded_sample_run(test_mode: bool, limit_per_source: int | None) -> bool:
    """Return True when the run is test-mode or row-limited per source."""
    return bool(test_mode) or (limit_per_source is not None and limit_per_source > 0)


async def mark_stage_bounded(preparation_admission, db_schema: str, table_name: str) -> None:
    """Persist a bounded-sample marker on a staging table across restarts."""
    await preparation_admission.stage_status(f"COMMENT ON TABLE {db_schema}.{table_name} IS '{BOUNDED_STAGE_COMMENT}';")


async def is_stage_marked_bounded(preparation_admission, db, db_schema: str, table_name: str) -> bool:
    """Return True when the staging table carries the persisted bounded-sample marker."""
    comment = await preparation_admission.read_scalar(
        db,
        "SELECT obj_description(to_regclass(:relation), 'pg_class');",
        relation=f'"{db_schema}"."{table_name}"',
    )
    return isinstance(comment, str) and comment.strip() == BOUNDED_STAGE_COMMENT


async def propagate_reused_bounded_stage(
    preparation_admission,
    db,
    db_schema: str,
    reused_table: str,
    context: dict[str, Any],
    *,
    mark_target_table: str | None = None,
) -> None:
    """Record bounded provenance in context and optionally on a derived stage table when reusing a bounded table."""
    if await is_stage_marked_bounded(preparation_admission, db, db_schema, reused_table):
        context["reused_bounded_stage"] = True
        if mark_target_table:
            await mark_stage_bounded(preparation_admission, db_schema, mark_target_table)


def require_safe_publish_target(
    *,
    db_schema: str,
    live_schema: str,
    context: Mapping[str, Any],
    prepare_only: bool,
) -> None:
    """Refuse live-schema publication for test or row-limited entity-address runs."""
    if prepare_only or db_schema != live_schema:
        return
    raw_limit = context.get("limit_per_source")
    has_positive_limit = raw_limit not in (None, "") and int(raw_limit) > 0
    if bool(context.get("test_mode")) or has_positive_limit or bool(context.get("reused_bounded_stage")):
        raise RuntimeError(
            f"Refusing to publish test or row-limited entity-address-unified run into live schema {live_schema!r}."
        )
