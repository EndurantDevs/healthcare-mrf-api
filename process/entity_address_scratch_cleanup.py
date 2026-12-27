# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Attempt-safe pre-cutover scratch ledger and cleanup for ordinary address runs."""

from __future__ import annotations

import asyncio
import datetime
import importlib
import logging
import os
import re
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from typing import Any
from uuid import uuid4

from db.models.entity_address_unified import EntityAddressUnified
from process.control_cancel import ImportCancelledError
from process.entity_address_cutover_contract import postgres_sqlstate
from process.import_free_space import LowFreeSpaceError
from process.uhc_flex_practitioner_async_safety import drain_operation

LOGGER = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_ORDINARY_UNIQUE_IMPORT_DATE_RE = re.compile(r"^[0-9]{8}u[0-9a-f]{11}$")
_PROTECTED_UNIQUE_IMPORT_DATE_RE = re.compile(r"^[a-z2-7]{26}$")
_ATTEMPT_UNIQUE_IMPORT_DATE_RE = re.compile(r"^(?:[0-9]{8}u[0-9a-f]{11}|[a-z2-7]{26})$")
_ATTEMPT_UNIQUE_RELATION_RE = re.compile(r"_(?:[0-9]{8}u[0-9a-f]{11}|[a-z2-7]{26})(?:_|$)")
_LEDGER_CONTEXT_KEY = "_ordinary_scratch_ledger"
_SCOPE_LOCK_NAMESPACE = "entity_address_ordinary_scratch"
_DROP_LOCK_TIMEOUT = "500ms"
_DROP_STATEMENT_TIMEOUT = "5s"
_DROP_MAX_ATTEMPTS = 3
_DROP_RETRY_DELAYS = (0.2, 0.5)
_ACTIVE_RUN_STATUSES = ("queued", "starting", "running", "finalizing", "canceling")


def _protected_live_names(native: Any) -> frozenset[str]:
    names = {EntityAddressUnified.__main_table__}
    for model in getattr(native, "SUPPORT_TABLE_MODELS", ()) or ():
        main_name = getattr(model, "__main_table__", None)
        if isinstance(main_name, str) and main_name:
            names.add(main_name)
    return frozenset(names)


def is_protected_relation_name(native: Any, table_name: str) -> bool:
    """Reject live serving relations, rollback backups, retained copies, and invalid names."""
    if not isinstance(table_name, str) or not _IDENT_RE.fullmatch(table_name):
        return True
    lowered = table_name.lower()
    if lowered in {name.lower() for name in _protected_live_names(native)}:
        return True
    if lowered.endswith("_old") or lowered.startswith("entity_address_unified_retained_"):
        return True
    return False


def is_ordinary_cleanup_active(native: Any) -> bool:
    """Enable ordinary scratch cleanup only outside managed admission and preparation scopes."""
    return (
        native.preparation_admission._ADMISSION.get() is None
        and native.preparation_admission.ordinary_preparation.current() is None
        and native.candidate_preparation.current() is None
    )


def classify_created_role(table_name: str, *, stage_cls: Any = None) -> str:
    """Classify a created ordinary scratch relation by lifecycle role."""
    if stage_cls is not None:
        main_table = getattr(stage_cls, "__main_table__", "")
        return "stage" if main_table == EntityAddressUnified.__main_table__ else "support"
    if table_name.endswith("_raw"):
        return "raw"
    return "helper"


def _drop_priority(table_name: str, role: str) -> tuple[int, str]:
    """Order drops largest/intermediate heaps first before small scope tables."""
    if role == "helper" and (table_name.endswith("_pd_replacement") or table_name.endswith("_compact")):
        return (0, table_name)
    if role == "raw":
        return (1, table_name)
    if role == "helper" and table_name.endswith("_evidence"):
        return (2, table_name)
    if role == "stage":
        return (3, table_name)
    if role == "support":
        return (4, table_name)
    return (5, table_name)


def _utc_now_naive() -> datetime.datetime:
    return datetime.datetime.now(datetime.UTC).replace(tzinfo=None)


@dataclass
class OrdinaryScratchLedger:
    """Exact-name ledger for scratch relations created by one ordinary address attempt."""

    db_schema: str
    import_date: str
    run_id: str
    attempt_id: str = ""
    attempt_started_at: str = ""
    is_attempt_unique: bool = False
    is_test_mode: bool = False
    reuse_stage: bool = False
    started_at_utc: datetime.datetime = field(default_factory=_utc_now_naive)
    owned_by_name: dict[str, str] = field(default_factory=dict)
    stage_and_support_disarmed: bool = False
    all_disarmed: bool = False
    disarm_reason: str | None = None

    def register(self, native: Any, db_schema: str, table_name: str, *, role: str) -> None:
        """Record one newly created scratch relation owned by this attempt."""
        if db_schema != self.db_schema or self.all_disarmed:
            return
        if is_protected_relation_name(native, table_name):
            return
        self.owned_by_name[table_name] = role

    def retire(self, db_schema: str, table_name: str) -> None:
        """Remove a relation from the ledger after it has been explicitly dropped or renamed away."""
        if db_schema == self.db_schema:
            self.owned_by_name.pop(table_name, None)

    def disarm_stage_and_support(self, reason: str) -> None:
        """Preserve finalized stage and support relations once handoff or cutover commit starts."""
        self.stage_and_support_disarmed = True
        self.disarm_reason = reason

    def disarm_all(self, reason: str) -> None:
        """Permanently disarm all abort cleanup after confirmed publication commit."""
        self.stage_and_support_disarmed = True
        self.all_disarmed = True
        self.disarm_reason = reason


_ACTIVE_LEDGER: ContextVar[OrdinaryScratchLedger | None] = ContextVar(
    "entity_address_ordinary_scratch_ledger", default=None
)
_IN_PUBLISH_SCOPE: ContextVar[bool] = ContextVar("entity_address_in_ordinary_publish_scope", default=False)


def current_ledger() -> OrdinaryScratchLedger | None:
    """Return the active ordinary scratch ledger bound to the current task context."""
    return _ACTIVE_LEDGER.get()


def context_ledger(context: dict | None) -> OrdinaryScratchLedger | None:
    """Return the ordinary scratch ledger attached to an import context, if present."""
    if not isinstance(context, dict):
        return None
    ledger = context.get(_LEDGER_CONTEXT_KEY)
    return ledger if isinstance(ledger, OrdinaryScratchLedger) else None


def new_ordinary_attempt_import_date() -> str:
    """Mint a 20-char lowercase alphanumeric attempt-unique suffix fitting all stage identifiers."""
    return f"{datetime.datetime.now().strftime('%Y%m%d')}u{uuid4().hex[:11]}"


def is_attempt_unique_import_date(import_date: str | None) -> bool:
    """Return True when import_date matches ordinary or protected attempt-unique suffix shapes (case-folded)."""
    if not isinstance(import_date, str):
        return False
    return bool(_ATTEMPT_UNIQUE_IMPORT_DATE_RE.fullmatch(import_date.strip().lower()))


def extract_attempt_unique_import_date(table_name: str | None) -> str:
    """Extract the canonical lowercase attempt-unique suffix embedded in a relation name, or empty string."""
    if not isinstance(table_name, str):
        return ""
    matched = _ATTEMPT_UNIQUE_RELATION_RE.search(table_name.lower())
    if matched is None:
        return ""
    token = matched.group(0).strip("_")
    return token if _ATTEMPT_UNIQUE_IMPORT_DATE_RE.fullmatch(token) else ""


def is_attempt_unique_relation_name(table_name: str | None) -> bool:
    """Return True when table_name belongs to an attempt-unique ordinary or protected stage family."""
    return bool(extract_attempt_unique_import_date(table_name))


def is_protected_attempt_relation_name(table_name: str | None) -> bool:
    """Return True when table_name carries a 26-char Base32 protected-publication suffix."""
    token = extract_attempt_unique_import_date(table_name)
    return bool(token and _PROTECTED_UNIQUE_IMPORT_DATE_RE.fullmatch(token))


def is_ordinary_unique_relation_name(table_name: str | None) -> bool:
    """Return True when table_name carries an ordinary YYYYMMDDu<11hex> attempt-unique suffix."""
    token = extract_attempt_unique_import_date(table_name)
    return bool(token and _ORDINARY_UNIQUE_IMPORT_DATE_RE.fullmatch(token))


def effective_import_date(ctx: Any) -> str:
    """Read the effective attempt import_date from shared context, falling back to ctx['import_date']."""
    if not isinstance(ctx, dict):
        return ""
    context = ctx.get("context")
    if isinstance(context, dict):
        active = str(context.get("_active_import_date") or "").strip()
        if active:
            return active
    return str(ctx.get("import_date") or "").strip()


def initialize_startup_import_date(native: Any, ctx: dict) -> str:
    """Record the startup default import_date; fresh ordinary attempts mint unique suffixes in process_data."""
    context = ctx.setdefault("context", {})
    override_import_id = os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    has_override = bool(override_import_id and override_import_id.strip())
    normalized = native._normalize_import_id(override_import_id)
    ctx["import_date"] = normalized
    context["_startup_default_import_date"] = "" if has_override else normalized
    context["_ordinary_unique_import_date"] = ""
    context["_active_import_date"] = ""
    return normalized


_PER_BUILD_RESET_POP_KEYS = (
    "geo_assurance_direct_logged",
    "geo_assurance_compaction",
    "geo_assurance_changed_rows",
    "staged_rows",
    "npi_rows",
    "inferred_rows",
    "multi_source_rows",
    "partial_provider_directory_affected_groups",
    "partial_provider_directory_affected_live_locations",
    "partial_provider_directory_unaffected_live_rows_copied",
    "partial_provider_directory_affected_stage_rows_copied",
    "partial_provider_directory_replacement_rows",
    "partial_provider_directory_patched_rows",
    "partial_patched_rows",
    "partial_provider_directory_run_id",
    "partial_provider_directory_source_ids",
    "partial_provider_directory_source_count",
    "partial_provider_directory_scope_sources",
    "partial_provider_directory_source_batch_size",
    "partial_provider_directory_source_batches",
)


def _reset_stage_preparation_flags(context: dict) -> None:
    """Clear prior-build preparation, partial-refresh, and accounting state before a new build."""
    context["stage_prepared"] = False
    context["stage_indexes_prepared"] = False
    context["support_stage_prepared"] = False
    context["support_stage_indexes_prepared"] = False
    context["support_stage_populated"] = False
    context["hot_row_source_record_ids_compacted"] = False
    context["partial_replacement_logged"] = False
    context["partial_support_patch_publish"] = False
    context["partial_provider_directory_replacement_publish"] = False
    context["partial_provider_directory_main_patch_publish"] = False
    context["partial_main_patch_publish"] = False
    context["partial_provider_directory_replacement_stage_indexes_invalidated"] = False
    context["partial_provider_directory_coordinate_scope_table"] = ""
    context["partial_provider_directory_affected_group_table"] = ""
    context["partial_affected_group_table"] = ""
    context["partial_provider_directory_affected_live_location_table"] = ""
    context["partial_provider_directory_replacement_stage_table"] = ""
    context["phase_timings"] = {}
    context["stage_index_timings"] = []
    context["skipped_stage_indexes"] = []
    context["support_counts"] = {}
    for key in _PER_BUILD_RESET_POP_KEYS:
        context.pop(key, None)


_CROSS_RUN_METRIC_POP_KEYS = (
    "rows",
    "refresh_mode",
    "serving_only_refresh",
    "serving_recovery",
    "support_stage_skipped",
    "inline_source_evidence",
    "split_array_aggregates",
    "source_table_shards",
    "source_select_count",
    "source_concurrency",
    "raw_stage_reused",
    "raw_stage_reused_rows",
    "raw_location_key_index_skipped",
    "enrich_shards",
    "enrich_concurrency",
    "aggregate_shards",
    "aggregate_concurrency",
    "stage_index_concurrency",
    "stage_index_profile",
    "post_publish_index_profile",
    "post_publish_index_concurrency",
    "post_publish_index_concurrently",
    "post_publish_index_pending",
    "post_publish_index_total",
    "post_publish_index_completed",
    "post_publish_index_timings",
    "post_publish_index_error",
    "post_publish_skipped_indexes",
    "raw_group_index_profile",
    "aggregate_source_record_ids",
    "unlogged_stage",
    "published_elapsed_seconds",
    "publish_validation",
    "hospital_price_metrics",
    "audit",
    "publish_requested",
    "test_mode",
    "source_evidence_inlined",
    "hot_row_source_record_ids_compacted_rows",
    "cutover_dependency_preflight",
    "partial_provider_directory_refresh",
    "partial_provider_directory_scope",
    "partial_provider_directory_dataset_id",
    "partial_provider_directory_publications",
)


def _reset_cross_run_context(context: dict) -> None:
    """Clear inherited build state and terminal metrics when a different run_id copies a worker context."""
    _reset_stage_preparation_flags(context)
    context["run"] = 0
    for key in _CROSS_RUN_METRIC_POP_KEYS:
        context.pop(key, None)
    context.pop("phase_timings", None)
    context.pop("stage_index_timings", None)
    context.pop("skipped_stage_indexes", None)
    context.pop("support_counts", None)


def isolate_controlled_job_context(context: dict, *, run_id: str, import_date: str) -> None:
    """Clear inherited CLI build metrics before control guards while keeping publishable shared-stage protection."""
    existing_ledger = context_ledger(context)
    prior_run_id = (
        existing_ledger.run_id if existing_ledger is not None else str(context.get("_active_run_id") or "").strip()
    )
    has_prior_recorded_build = existing_ledger is not None or bool(
        str(context.get("_active_import_date") or "").strip()
    )
    if not (has_prior_recorded_build and prior_run_id != run_id):
        return
    is_prior_completed_publishable = bool(
        context.get("run")
        and context.get("stage_prepared")
        and bool(context.get("publish_requested", True))
        and not context.get("cutover_committed")
    )
    protected_completed_date = (
        str(context.get("_active_import_date") or import_date or "").strip() if is_prior_completed_publishable else ""
    )
    _reset_cross_run_context(context)
    context.pop(_LEDGER_CONTEXT_KEY, None)
    if protected_completed_date:
        context["_protected_completed_import_date"] = protected_completed_date


def _record_active_attempt_identity(ctx: dict, context: dict, import_date: str) -> None:
    context["_active_import_date"] = import_date
    context["_active_run_id"] = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    context["_active_attempt_id"] = str(context.get("_control_attempt_id") or "").strip()


def _has_matching_continuing_identity(ctx: dict, context: dict) -> bool:
    current_run_id = str(context.get("control_run_id") or ctx.get("control_run_id") or "").strip()
    current_attempt_id = str(context.get("_control_attempt_id") or "").strip()
    prior_run_id = str(context.get("_active_run_id") or "").strip()
    prior_attempt_id = str(context.get("_active_attempt_id") or "").strip()
    return prior_run_id == current_run_id and prior_attempt_id == current_attempt_id


def require_reusable_stage_target(native: Any, db_schema: str, stage_table: str) -> None:
    """Reject protected live, rollback (*_old), retained, and 26-char Base32 families before stage reuse."""
    if is_protected_relation_name(native, stage_table) or is_protected_attempt_relation_name(stage_table):
        raise RuntimeError(f"Refusing to reuse protected entity-address relation {db_schema}.{stage_table}")


def _require_unused_shared_stage(context: dict, current_date: str) -> None:
    """Refuse overwriting a completed publishable stage on the same shared import_date."""
    protected_date = str(context.get("_protected_completed_import_date") or "").strip().lower()
    if protected_date and protected_date == current_date.lower():
        raise RuntimeError(
            f"Refusing to overwrite completed unpublished entity-address stage for shared import_date={current_date!r}"
        )


def _bind_shared_import_date(
    native: Any,
    ctx: dict,
    context: dict,
    current_date: str,
    *,
    startup_id: str,
    unique_id: str,
    has_matching_identity: bool,
) -> None:
    previous_active = str(context.get("_active_import_date") or "").strip()
    if not current_date or current_date in {startup_id, unique_id}:
        current_date = native._normalize_import_id(os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE"))
        ctx["import_date"] = current_date
    _require_unused_shared_stage(context, current_date)
    has_identity_or_date_change = (previous_active and previous_active != current_date) or not has_matching_identity
    if has_identity_or_date_change or previous_active:
        _reset_stage_preparation_flags(context)
    if has_identity_or_date_change:
        context["run"] = 0
    context["_ordinary_unique_import_date"] = ""
    _record_active_attempt_identity(ctx, context, current_date)
    sync_import_date(context, current_date, is_attempt_unique=False)


def _is_shared_override_or_reuse_mode(native: Any, task: dict, context: dict | None = None) -> bool:
    return (
        bool(os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE", "").strip())
        or native._is_task_flag_enabled(task, "reuse_stage", False)
        or bool((context or {}).get("reuse_stage"))
        or native._is_task_flag_enabled(task, "reuse_raw_stage", False)
        or bool((context or {}).get("reuse_raw_stage"))
        or bool(native._should_keep_raw_stage(task, context))
    )


def bind_ordinary_attempt_import_date(native: Any, ctx: dict, task: dict) -> None:
    """Mint a fresh attempt-unique suffix for every ordinary build; shared/caller-overridden dates fail closed."""
    context = ctx.setdefault("context", {})
    if native._is_task_flag_enabled(task, "reuse_stage", False):
        context["reuse_stage"] = True
    if native._is_task_flag_enabled(task, "reuse_raw_stage", False):
        context["reuse_raw_stage"] = True
    if native._is_task_flag_enabled(task, "keep_raw_stage", False):
        context["keep_raw_stage"] = True
    current_date = str(ctx.get("import_date") or "").strip()
    has_matching_identity = _has_matching_continuing_identity(ctx, context)
    if context.get("_address_stage_attempt"):
        previous_active = str(context.get("_active_import_date") or "").strip()
        if (previous_active and previous_active != current_date) or not has_matching_identity:
            _reset_stage_preparation_flags(context)
        if not has_matching_identity:
            context["run"] = 0
        _record_active_attempt_identity(ctx, context, current_date)
        sync_import_date(context, current_date, is_attempt_unique=True)
        return
    if not is_ordinary_cleanup_active(native):
        _record_active_attempt_identity(ctx, context, current_date)
        sync_import_date(context, current_date, is_attempt_unique=False)
        return
    startup_id = str(context.get("_startup_default_import_date") or "").strip()
    unique_id = str(context.get("_ordinary_unique_import_date") or "").strip()
    if _is_shared_override_or_reuse_mode(native, task, context):
        _bind_shared_import_date(
            native,
            ctx,
            context,
            current_date,
            startup_id=startup_id,
            unique_id=unique_id,
            has_matching_identity=has_matching_identity,
        )
        return
    if not current_date or current_date in {startup_id, unique_id}:
        fresh_import_date = new_ordinary_attempt_import_date()
        ctx["import_date"] = fresh_import_date
        context["_ordinary_unique_import_date"] = fresh_import_date
        _reset_stage_preparation_flags(context)
        context["run"] = 0
        _record_active_attempt_identity(ctx, context, fresh_import_date)
        sync_import_date(context, fresh_import_date, is_attempt_unique=True)
        return
    _require_unused_shared_stage(context, current_date)
    previous_active = str(context.get("_active_import_date") or "").strip()
    has_identity_or_date_change = (previous_active and previous_active != current_date) or not has_matching_identity
    if has_identity_or_date_change or previous_active:
        _reset_stage_preparation_flags(context)
    if has_identity_or_date_change:
        context["run"] = 0
    _record_active_attempt_identity(ctx, context, current_date)
    sync_import_date(context, current_date, is_attempt_unique=False)


def sync_import_date(
    context: dict | None,
    import_date: str | None,
    *,
    is_attempt_unique: bool | None = None,
) -> None:
    """Keep the active ordinary ledger aligned after attempt-specific import_date binding."""
    normalized = str(import_date or "").strip()
    ledger = _ACTIVE_LEDGER.get() or context_ledger(context)
    if ledger is None:
        return
    if normalized:
        ledger.import_date = normalized
    if is_attempt_unique is not None:
        ledger.is_attempt_unique = bool(is_attempt_unique)
    if isinstance(context, dict):
        ledger.is_test_mode = bool(context.get("test_mode", False))
        ledger.reuse_stage = bool(context.get("reuse_stage", False))


def record_created(
    native: Any,
    db_schema: str,
    table_name: str,
    *,
    stage_cls: Any = None,
    role: str | None = None,
) -> None:
    """Register a newly created ordinary scratch relation when an active ledger is bound."""
    ledger = _ACTIVE_LEDGER.get()
    if ledger is None or not is_ordinary_cleanup_active(native):
        return
    resolved_role = role or classify_created_role(table_name, stage_cls=stage_cls)
    ledger.register(native, db_schema, table_name, role=resolved_role)


def record_dropped(db_schema: str, table_name: str) -> None:
    """Retire an explicitly dropped ordinary scratch relation from the active ledger."""
    ledger = _ACTIVE_LEDGER.get()
    if ledger is not None:
        ledger.retire(db_schema, table_name)


def record_swap_started(
    native: Any, db_schema: str, stage_table: str, compact_table: str, context: dict | None
) -> None:
    """Keep swap names tracked across replacement while never risking a reused stage."""
    ledger = _ACTIVE_LEDGER.get() or context_ledger(context)
    if ledger is None or not is_ordinary_cleanup_active(native):
        return
    if (context or {}).get("stage_reused"):
        return
    ledger.register(native, db_schema, compact_table, role="helper")
    ledger.register(native, db_schema, stage_table, role="stage")


def record_swap_finished(db_schema: str, stage_table: str, compact_table: str, context: dict | None) -> None:
    """Retire the renamed source heap after swap completion while retaining stage ownership."""
    ledger = _ACTIVE_LEDGER.get() or context_ledger(context)
    if ledger is not None:
        ledger.retire(db_schema, compact_table)


def disarm_stage_and_support(context: dict | None, reason: str) -> None:
    """Disarm stage and support cleanup before handoff, prepare_only, or cutover swap."""
    ledger = _ACTIVE_LEDGER.get() or context_ledger(context)
    if ledger is not None:
        ledger.disarm_stage_and_support(reason)


def disarm_all(context: dict | None, reason: str) -> None:
    """Permanently disarm all cleanup after a confirmed ordinary cutover commit."""
    ledger = _ACTIVE_LEDGER.get() or context_ledger(context)
    if ledger is not None:
        ledger.disarm_all(reason)


def mark_cutover_committing(context: dict) -> None:
    """Record cutover entry and disarm stage/support cleanup before live table swaps."""
    context["cutover_commit_state"] = "committing"
    disarm_stage_and_support(context, "cutover_committing")


def mark_cutover_committed(context: dict, *, is_caller_owned_transaction: bool) -> None:
    """Record confirmed ordinary cutover commit and disarm all post-publish cleanup."""
    if is_caller_owned_transaction:
        return
    context["cutover_commit_state"] = "committed"
    context["cutover_committed"] = True
    disarm_all(context, "cutover_committed")


async def has_scratch_scope_lock(
    database: Any,
    db_schema: str,
    import_date: str,
    *,
    exclusive: bool = True,
) -> bool:
    """Acquire the transaction-scoped advisory lock serializing creation and cleanup for one import_date."""
    scope_key = f"{db_schema.lower()}.{import_date.lower()}"
    lock_fn = "pg_try_advisory_xact_lock" if exclusive else "pg_try_advisory_xact_lock_shared"
    return bool(
        await database.scalar(
            f"SELECT {lock_fn}(hashtext(:lock_ns), hashtext(:scope_key));",
            lock_ns=_SCOPE_LOCK_NAMESPACE,
            scope_key=scope_key,
        )
    )


def _should_preserve_stage_and_support(
    native: Any,
    ledger: OrdinaryScratchLedger,
    context: dict,
    error: BaseException,
) -> bool:
    if ledger.stage_and_support_disarmed:
        return True
    if context.get("cutover_committed") or context.get("cutover_commit_state") in {"committing", "committed"}:
        return True
    if context.get("stage_reused"):
        return True
    is_partial = context.get("refresh_mode") == native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL
    has_completed_build = bool(context.get("run"))
    is_space_or_cancel = isinstance(error, (LowFreeSpaceError, asyncio.CancelledError, ImportCancelledError))
    return (not is_partial) and has_completed_build and (not is_space_or_cancel)


def select_tables_to_drop(
    native: Any,
    ledger: OrdinaryScratchLedger,
    context: dict,
    error: BaseException,
) -> list[tuple[str, str]]:
    """Select owned scratch tables eligible for cleanup in largest-first priority order."""
    if ledger.all_disarmed or context.get("cutover_committed") or context.get("cutover_commit_state") == "committed":
        return []
    should_preserve_stage_and_support = _should_preserve_stage_and_support(native, ledger, context, error)
    should_keep_raw = bool(native._should_keep_raw_stage(None, context))
    selected_targets: list[tuple[str, str]] = []
    for table_name, role in ledger.owned_by_name.items():
        if is_protected_relation_name(native, table_name):
            continue
        if role == "raw" and should_keep_raw:
            continue
        if role in {"stage", "support"} and should_preserve_stage_and_support:
            continue
        selected_targets.append((table_name, role))
    selected_targets.sort(key=lambda item: _drop_priority(item[0], item[1]))
    return selected_targets


def _row_mapping(row: Any) -> Any:
    if row is None:
        return {}
    return row._mapping if hasattr(row, "_mapping") else row


async def _check_uncontrolled_attempt_in_tx(database: Any, ledger: OrdinaryScratchLedger) -> str | None:
    has_conflict = bool(
        await database.scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM "{ledger.db_schema}".import_run AS other
                 WHERE other.importer = 'entity-address-unified'
                   AND other.import_id IS NOT NULL
                   AND replace(other.import_id, '-', '') = replace(:import_date, '-', '')
            );
            """,
            import_date=ledger.import_date,
        )
    )
    return "superseded_by_newer_attempt" if has_conflict else None


async def _check_controlled_attempt_in_tx(database: Any, ledger: OrdinaryScratchLedger) -> str | None:
    if not callable(getattr(database, "first", None)):
        return "currency_check_unavailable"
    if not ledger.attempt_id or not ledger.attempt_started_at:
        return "incomplete_attempt_identity"
    mine_row = await database.first(
        f"""
        SELECT status,
               created_at,
               progress->>'attempt_id' AS attempt_id,
               progress->>'attempt_started_at' AS attempt_started_at
          FROM "{ledger.db_schema}".import_run
         WHERE run_id = :run_id
           FOR SHARE NOWAIT;
        """,
        run_id=ledger.run_id,
    )
    if mine_row is None:
        return "run_row_missing"
    mine_by_field = _row_mapping(mine_row)
    if str(mine_by_field.get("status") or "") == "succeeded":
        return "run_already_succeeded"
    observed_attempt = str(mine_by_field.get("attempt_id") or "")
    observed_started = str(mine_by_field.get("attempt_started_at") or "")
    if observed_attempt != ledger.attempt_id or observed_started != ledger.attempt_started_at:
        return "superseded_by_newer_attempt"
    statuses_sql = ", ".join(f"'{status}'" for status in _ACTIVE_RUN_STATUSES)
    mine_created_at = mine_by_field.get("created_at")
    if mine_created_at is None:
        return "run_created_at_missing"
    has_other_conflict = bool(
        await database.scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM "{ledger.db_schema}".import_run AS other
                 WHERE other.importer = 'entity-address-unified'
                   AND other.run_id <> :run_id
                   AND other.import_id IS NOT NULL
                   AND replace(other.import_id, '-', '') = replace(:import_date, '-', '')
                   AND (
                       other.status IN ({statuses_sql})
                       OR other.created_at > :mine_created_at
                   )
            );
            """,
            run_id=ledger.run_id,
            mine_created_at=mine_created_at,
            import_date=ledger.import_date,
        )
    )
    return "superseded_by_newer_attempt" if has_other_conflict else None


async def _attempt_currency_skip_reason_in_tx(database: Any, ledger: OrdinaryScratchLedger) -> str | None:
    """Verify inside the drop transaction that this attempt exclusively owns these scratch names."""
    if not _IDENT_RE.fullmatch(ledger.db_schema):
        return "invalid_schema"
    if not ledger.is_attempt_unique:
        return "shared_import_date_not_attempt_unique"
    has_import_run = bool(
        await database.scalar("SELECT to_regclass(:relation) IS NOT NULL;", relation=f"{ledger.db_schema}.import_run")
    )
    if not ledger.run_id:
        return await _check_uncontrolled_attempt_in_tx(database, ledger) if has_import_run else None
    if not has_import_run:
        return "import_run_missing"
    return await _check_controlled_attempt_in_tx(database, ledger)


async def _drop_table_once_if_current(
    database: Any,
    ledger: OrdinaryScratchLedger,
    table_name: str,
) -> tuple[bool, str | None, bool]:
    """Attempt one locked currency-checked drop; return (dropped, skip_reason, should_retry)."""
    quoted_rel = f'"{ledger.db_schema}"."{table_name}"'
    async with database.transaction():
        await database.status(f"SET LOCAL lock_timeout = '{_DROP_LOCK_TIMEOUT}';")
        await database.status(f"SET LOCAL statement_timeout = '{_DROP_STATEMENT_TIMEOUT}';")
        if not await has_scratch_scope_lock(database, ledger.db_schema, ledger.import_date):
            return False, "scratch_scope_lock_busy", True
        skip_reason = await _attempt_currency_skip_reason_in_tx(database, ledger)
        if skip_reason is not None:
            return False, skip_reason, False
        await database.status(f"DROP TABLE IF EXISTS {quoted_rel} RESTRICT;")
    return True, None, False


async def _drop_table_if_current_after_retry(
    database: Any,
    ledger: OrdinaryScratchLedger,
    table_name: str,
) -> tuple[bool, str | None]:
    """Acquire the scope lock, reverify attempt currency, and drop one table with bounded retries."""
    for attempt in range(1, _DROP_MAX_ATTEMPTS + 1):
        try:
            was_dropped, skip_reason, should_retry = await _drop_table_once_if_current(database, ledger, table_name)
        except Exception as exc:
            if attempt < _DROP_MAX_ATTEMPTS and postgres_sqlstate(exc) == "55P03":
                await asyncio.sleep(_DROP_RETRY_DELAYS[attempt - 1])
                continue
            LOGGER.warning(
                "Failed to drop ordinary scratch table %s.%s after %d attempt(s)",
                ledger.db_schema,
                table_name,
                attempt,
                exc_info=True,
            )
            return False, None
        if was_dropped or not should_retry or attempt >= _DROP_MAX_ATTEMPTS:
            return was_dropped, skip_reason
        await asyncio.sleep(_DROP_RETRY_DELAYS[attempt - 1])
    return False, None


def _reset_dropped_context_flags(context: dict, dropped_roles: set[str]) -> None:
    if "stage" in dropped_roles:
        context["stage_prepared"] = False
        context["stage_indexes_prepared"] = False
        context["run"] = 0
    if "support" in dropped_roles:
        context["support_stage_prepared"] = False
        context["support_stage_indexes_prepared"] = False
        context["support_stage_populated"] = False


async def _execute_abort_cleanup(
    native: Any,
    ledger: OrdinaryScratchLedger,
    context: dict,
    target_tables: list[tuple[str, str]],
) -> dict[str, Any]:
    database = native.db
    tx_binding = getattr(database, "_transaction_binding", None)
    if callable(tx_binding) and tx_binding() is not None:
        return {
            "dropped": [],
            "leftover": [name for name, _role in target_tables],
            "skipped_reason": "outer_transaction_active",
        }
    if not all(callable(getattr(database, method, None)) for method in ("transaction", "status", "scalar")):
        return {
            "dropped": [],
            "leftover": [name for name, _role in target_tables],
            "skipped_reason": "database_transaction_unavailable",
        }
    dropped_tables: list[str] = []
    leftover_tables: list[str] = []
    dropped_roles: set[str] = set()
    aborted_skip_reason: str | None = None
    for index, (table_name, role) in enumerate(target_tables):
        was_dropped, skip_reason = await _drop_table_if_current_after_retry(database, ledger, table_name)
        if was_dropped:
            ledger.retire(ledger.db_schema, table_name)
            dropped_tables.append(table_name)
            dropped_roles.add(role)
            continue
        if skip_reason is not None:
            aborted_skip_reason = skip_reason
            leftover_tables.extend(remaining_name for remaining_name, _remaining_role in target_tables[index:])
            break
        leftover_tables.append(table_name)
    _reset_dropped_context_flags(context, dropped_roles)
    if leftover_tables:
        LOGGER.warning(
            "Ordinary entity-address scratch leftovers after abort cleanup (reason=%s): %s",
            aborted_skip_reason,
            leftover_tables,
        )
    return {"dropped": dropped_tables, "leftover": leftover_tables, "skipped_reason": aborted_skip_reason}


async def cleanup_on_abort(native: Any, context: dict, error: BaseException) -> dict[str, Any] | None:
    """Drain shielded pre-cutover scratch cleanup without masking the triggering failure."""
    cleanup_results: list[dict[str, Any]] = []
    ledger = context_ledger(context)
    try:
        if not is_ordinary_cleanup_active(native):
            return None
        if ledger is None:
            return None
        target_tables = select_tables_to_drop(native, ledger, context, error)
        if not target_tables:
            return None
        tx_binding = getattr(native.db, "_transaction_binding", None)
        if callable(tx_binding) and tx_binding() is not None:
            cleanup_summary_by_field = {
                "dropped": [],
                "leftover": [name for name, _role in target_tables],
                "skipped_reason": "outer_transaction_active",
            }
            context["scratch_cleanup"] = cleanup_summary_by_field
            return cleanup_summary_by_field

        async def _run_and_capture() -> None:
            cleanup_result = await _execute_abort_cleanup(native, ledger, context, target_tables)
            cleanup_results.append(cleanup_result)
            context["scratch_cleanup"] = cleanup_result

        is_trigger_cancel = isinstance(error, asyncio.CancelledError)
        try:
            await drain_operation(_run_and_capture(), preserve_cancellation=is_trigger_cancel)
        except asyncio.CancelledError:
            if is_trigger_cancel:
                raise
            LOGGER.warning("Ignoring secondary cancellation during scratch cleanup to preserve triggering error")
    except Exception:
        LOGGER.warning("Ordinary entity-address scratch cleanup raised unexpectedly", exc_info=True)
    return cleanup_results[0] if cleanup_results else None


def _clone_mutable_value(value: Any) -> Any:
    """Recursively copy nested built-in mutable containers while leaving ledger/object references intact."""
    if isinstance(value, dict):
        return {nested_key: _clone_mutable_value(nested_value) for nested_key, nested_value in value.items()}
    if isinstance(value, list):
        return [_clone_mutable_value(item) for item in value]
    if isinstance(value, set):
        return {_clone_mutable_value(item) for item in value}
    return value


def _snapshot_completed_context(context: dict) -> dict[str, Any] | None:
    """Deep-clone nested built-in containers when a prior uncommitted build exists on this worker."""
    if not (context.get("run") and context.get("stage_prepared") and not context.get("cutover_committed")):
        return None
    return _clone_mutable_value(context)


def _restore_completed_context(context: dict, prior_snapshot_by_field: dict[str, Any]) -> None:
    """Atomically roll the shared context back to the prior completed build after an aborted second job."""
    aborted_cleanup = context.get("scratch_cleanup")
    context.clear()
    context.update(prior_snapshot_by_field)
    if aborted_cleanup is not None:
        context["_last_aborted_scratch_cleanup"] = aborted_cleanup


async def _retire_superseded_completed_ledger(native: Any, prior_ledger: OrdinaryScratchLedger) -> None:
    """Reclaim a superseded attempt-unique stage family after a later standalone build succeeds."""
    if not prior_ledger.is_attempt_unique or not prior_ledger.owned_by_name or prior_ledger.all_disarmed:
        return
    retire_ctx_by_field: dict[str, Any] = {
        "refresh_mode": native.ENTITY_ADDRESS_REFRESH_MODE_PROVIDER_DIRECTORY_PARTIAL,
        "run": 0,
        _LEDGER_CONTEXT_KEY: prior_ledger,
    }
    await cleanup_on_abort(native, retire_ctx_by_field, RuntimeError("superseded_by_newer_local_build"))


def _new_attempt_ledger(
    context: dict,
    *,
    db_schema: str,
    import_date: str,
    run_id: str,
    is_attempt_unique: bool | None,
) -> OrdinaryScratchLedger:
    attempt_id = str(context.get("_control_attempt_id") or "").strip()
    attempt_started_at = str(context.get("_control_attempt_started_at") or "").strip()
    is_unique = (
        bool(is_attempt_unique)
        if is_attempt_unique is not None
        else bool(
            import_date
            and (
                import_date == str(context.get("_ordinary_unique_import_date") or "").strip()
                or context.get("_address_stage_attempt")
            )
        )
    )
    return OrdinaryScratchLedger(
        db_schema=db_schema,
        import_date=import_date,
        run_id=run_id,
        attempt_id=attempt_id,
        attempt_started_at=attempt_started_at,
        is_attempt_unique=is_unique,
        is_test_mode=bool(context.get("test_mode", False)),
        reuse_stage=bool(context.get("reuse_stage", False)),
    )


async def _reconcile_completed_build(
    native: Any,
    ledger: OrdinaryScratchLedger,
    prior_ledger: OrdinaryScratchLedger | None,
) -> None:
    """Merge owned scratch on same-stage continuation or retire superseded attempt-unique stages."""
    if prior_ledger is None or prior_ledger.run_id != ledger.run_id:
        return
    if prior_ledger.is_test_mode != ledger.is_test_mode:
        LOGGER.warning(
            "Skipping reconciliation of prior entity-address scratch across test_mode switch (%s -> %s)",
            prior_ledger.is_test_mode,
            ledger.is_test_mode,
        )
        return
    if ledger.import_date == prior_ledger.import_date:
        merged_by_name = dict(prior_ledger.owned_by_name)
        merged_by_name.update(ledger.owned_by_name)
        ledger.owned_by_name = merged_by_name
    else:
        await _retire_superseded_completed_ledger(native, prior_ledger)


def _prepare_build_scope_prior_state(
    context: dict,
    *,
    import_date: str,
    run_id: str,
) -> tuple[dict[str, Any] | None, OrdinaryScratchLedger | None]:
    """Capture prior build state and cross-run protection before entering ordinary_build_scope."""
    existing_ledger = context_ledger(context)
    prior_run_id = (
        existing_ledger.run_id if existing_ledger is not None else str(context.get("_active_run_id") or "").strip()
    )
    has_prior_recorded_build = existing_ledger is not None or bool(
        str(context.get("_active_import_date") or "").strip()
    )
    has_cross_run_prior_build = has_prior_recorded_build and prior_run_id != run_id
    is_prior_completed_publishable = bool(
        context.get("run")
        and context.get("stage_prepared")
        and bool(context.get("publish_requested", True))
        and not context.get("cutover_committed")
    )
    existing_protected_date = str(context.get("_protected_completed_import_date") or "").strip()
    protected_completed_date = (
        str(context.get("_active_import_date") or import_date or "").strip()
        if is_prior_completed_publishable
        else existing_protected_date
    )
    if has_cross_run_prior_build:
        _reset_cross_run_context(context)
    prior_snapshot_by_field = None if has_cross_run_prior_build else _snapshot_completed_context(context)
    prior_ledger = existing_ledger if prior_snapshot_by_field is not None else None
    if prior_snapshot_by_field is None:
        context.pop("cutover_committed", None)
        context.pop("cutover_commit_state", None)
        context.pop("scratch_cleanup", None)
    if protected_completed_date:
        context["_protected_completed_import_date"] = protected_completed_date
    else:
        context.pop("_protected_completed_import_date", None)
    return prior_snapshot_by_field, prior_ledger


@asynccontextmanager
async def ordinary_build_scope(
    native: Any,
    context: dict,
    *,
    db_schema: str,
    import_date: str,
    run_id: str,
    is_attempt_unique: bool | None = None,
):
    """Track created scratch during process_data and isolate prior completed builds from later failures."""
    if not is_ordinary_cleanup_active(native) or not _IDENT_RE.fullmatch(db_schema):
        yield None
        return
    prior_snapshot_by_field, prior_ledger = _prepare_build_scope_prior_state(
        context, import_date=import_date, run_id=run_id
    )
    ledger = _new_attempt_ledger(
        context,
        db_schema=db_schema,
        import_date=import_date,
        run_id=run_id,
        is_attempt_unique=is_attempt_unique,
    )
    context[_LEDGER_CONTEXT_KEY] = ledger
    token = _ACTIVE_LEDGER.set(ledger)
    try:
        yield ledger
    except BaseException as error:
        try:
            await cleanup_on_abort(native, context, error)
        finally:
            if prior_snapshot_by_field is not None:
                _restore_completed_context(context, prior_snapshot_by_field)
        raise
    else:
        await _reconcile_completed_build(native, ledger, prior_ledger)
    finally:
        context.pop("_protected_completed_import_date", None)
        _ACTIVE_LEDGER.reset(token)


@asynccontextmanager
async def ordinary_publish_scope(
    native: Any,
    context: dict,
    *,
    db_schema: str,
    import_date: str,
    run_id: str,
    owns_cleanup: bool,
):
    """Bind the existing scratch ledger during publish and clean pre-cutover aborts once."""
    if not owns_cleanup or not is_ordinary_cleanup_active(native):
        yield context_ledger(context)
        return
    ledger = context_ledger(context)
    if ledger is not None:
        if run_id and not ledger.run_id:
            ledger.run_id = run_id
        attempt_id = str(context.get("_control_attempt_id") or "").strip()
        attempt_started_at = str(context.get("_control_attempt_started_at") or "").strip()
        if attempt_id and not ledger.attempt_id:
            ledger.attempt_id = attempt_id
        if attempt_started_at and not ledger.attempt_started_at:
            ledger.attempt_started_at = attempt_started_at
        if import_date and import_date != ledger.import_date:
            ledger.import_date = import_date
            ledger.is_attempt_unique = bool(
                import_date == str(context.get("_ordinary_unique_import_date") or "").strip()
                or context.get("_address_stage_attempt")
            )
    token = _ACTIVE_LEDGER.set(ledger)
    try:
        yield ledger
    except BaseException as error:
        await cleanup_on_abort(native, context, error)
        raise
    finally:
        _ACTIVE_LEDGER.reset(token)


def _scope_coordinates(ctx: Any) -> tuple[dict, str, str, str]:
    context = ctx.setdefault("context", {}) if isinstance(ctx, dict) else {}
    db_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    import_date = effective_import_date(ctx)
    run_id = str(
        context.get("control_run_id") or (ctx.get("control_run_id") if isinstance(ctx, dict) else "") or ""
    ).strip()
    return context, db_schema, import_date, run_id


def build_scope(operation):
    """Wrap ordinary process_data runs with exact-name pre-cutover abort scratch cleanup."""

    @wraps(operation)
    async def run(*args, **kwargs):
        """Run one ordinary materialization attempt under exact-name scratch ownership."""
        ctx = args[0] if args else kwargs.get("ctx")
        native = importlib.import_module("process.entity_address_unified")
        context, db_schema, import_date, run_id = _scope_coordinates(ctx)
        async with ordinary_build_scope(
            native,
            context,
            db_schema=db_schema,
            import_date=import_date,
            run_id=run_id,
        ):
            return await operation(*args, **kwargs)

    return run


def publish_scope(operation):
    """Wrap outermost ordinary publish runs so pre-cutover aborts clean owned scratch once."""

    @wraps(operation)
    async def run(*args, **kwargs):
        """Run the outermost ordinary publication attempt under its inherited scratch ledger."""
        if _IN_PUBLISH_SCOPE.get():
            return await operation(*args, **kwargs)
        ctx = args[0] if args else kwargs.get("ctx")
        native = importlib.import_module("process.entity_address_unified")
        context, db_schema, import_date, run_id = _scope_coordinates(ctx)
        scope_token = _IN_PUBLISH_SCOPE.set(True)
        try:
            async with ordinary_publish_scope(
                native,
                context,
                db_schema=db_schema,
                import_date=import_date,
                run_id=run_id,
                owns_cleanup=True,
            ):
                return await operation(*args, **kwargs)
        finally:
            _IN_PUBLISH_SCOPE.reset(scope_token)

    return run
