# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane import run serialization, queries, finalization, and retries."""

from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
import uuid
from dataclasses import dataclass
from typing import Any

from sqlalchemy import and_, or_, select, update

from api import control_failed_worker_arq as failed_worker_arq
from api.cigna_collection_worker import require_collection_request_match
from api.plan_pricing_projection_completion import has_durable_factor_phase, settle_pending_pricing_run
from db.models import PTG2ImportRun, PTG2Snapshot
from process.import_status_events import isoformat_utc
from process.live_progress import progress_payload_from_live
from process.provider_directory_fhir_census_contract import retained_pagination_retry_params
from process.ptg_allowed_amount_blank import ALLOWED_AMOUNT_BLANK_ERROR, allowed_amount_blank_metrics
from process.ptg_parts.cigna_toc_collection import COLLECTION_PROOF_PARAM
from process.ptg_parts.cigna_toc_dispatch import restore_collection_retry_proof, validated_collection_dispatch
from process.ptg_parts.frozen_rate_binding import FROZEN_RATE_FILE_PROTECTED_FIELDS, protected_frozen_tuple_presence
from process.ptg_parts.frozen_rate_privacy import (
    frozen_private_scalar_values,
    has_frozen_private_evidence,
    redact_frozen_public_values,
)
from process.ptg_parts.ptg2_invalid_price_exclusion import INVALID_PRICE_EXCLUSION_POLICY_FIELD
from process.ptg_singleton_direct_control import (
    DIRECT_RATE_FILE_INTENT_SHA256_FIELD,
    DIRECT_RATE_FILE_PROTECTED_FIELDS,
    DIRECT_RATE_FILE_PUBLIC_MARKER,
    protected_singleton_direct_presence,
)
from process.registry import resolve_finish_function


def _imports_facade():
    import api.control_imports as facade

    return facade


def _serialize_run_timestamps(run_by_field: dict[str, Any]) -> dict[str, Any]:
    """Serialize naive-UTC run timestamps as timezone-aware UTC ISO-8601 strings."""
    imports = _imports_facade()
    serialized = dict(run_by_field)
    for key in imports._RUN_TIMESTAMP_KEYS:
        if serialized.get(key) is not None:
            serialized[key] = isoformat_utc(serialized[key])
    return serialized


def normalize_run(import_run: Any) -> dict[str, Any]:
    """Convert an import-run model or mapping to its API representation."""
    imports = _imports_facade()
    if import_run is None:
        return {}
    if hasattr(import_run, "to_json_dict"):
        run_by_field = import_run.to_json_dict()
    elif isinstance(import_run, dict):
        run_by_field = dict(import_run)
    else:
        run_by_field = {
            field_name: getattr(import_run, field_name)
            for field_name in imports.ImportRun.__table__.columns.keys()
            if hasattr(import_run, field_name)
        }
    has_private_frozen_evidence = has_frozen_private_evidence(run_by_field)
    private_frozen_values: frozenset[str] = frozenset()
    if isinstance(run_by_field.get("params"), dict):
        if str(run_by_field.get("importer") or "") == "ptg" and has_private_frozen_evidence:
            private_frozen_values = frozen_private_scalar_values(run_by_field["params"])
        run_by_field["params"] = imports._params_for_import_run_response(
            str(run_by_field.get("importer") or ""),
            run_by_field["params"],
        )
    normalized_run = imports._overlay_live_progress(imports._serialize_run_timestamps(run_by_field))
    return failed_worker_arq.scrub_public_run(
        redact_frozen_public_values(
            normalized_run,
            private_frozen_values,
            strip_evidence=has_private_frozen_evidence,
        )
    )


def _params_for_import_run_storage(importer: str, params_by_name: dict[str, Any]) -> dict[str, Any]:
    """Remove importer-specific ephemeral values from persisted API state."""
    imports = _imports_facade()
    ephemeral_param_names = imports._EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(importer, frozenset())
    return {name: param_value for name, param_value in params_by_name.items() if name not in ephemeral_param_names}


def _params_for_import_run_response(
    importer: str,
    params_by_name: dict[str, Any],
) -> dict[str, Any]:
    """Project private multipart coordinates to an opaque public run marker."""
    stored_params_by_name = _params_for_import_run_storage(importer, params_by_name)
    stored_params_by_name.pop(COLLECTION_PROOF_PARAM, None)
    if importer != "ptg":
        return stored_params_by_name
    stored_params_by_name.pop(INVALID_PRICE_EXCLUSION_POLICY_FIELD, None)
    if protected_singleton_direct_presence(stored_params_by_name):
        public_params_by_name = {
            name: param_value
            for name, param_value in stored_params_by_name.items()
            if name not in DIRECT_RATE_FILE_PROTECTED_FIELDS and name not in {"source_file_id", "source_key"}
        }
        public_params_by_name[DIRECT_RATE_FILE_PUBLIC_MARKER] = True
        public_params_by_name[DIRECT_RATE_FILE_INTENT_SHA256_FIELD] = stored_params_by_name[
            DIRECT_RATE_FILE_INTENT_SHA256_FIELD
        ]
        public_params_by_name["max_files"] = 1
        return public_params_by_name
    if not protected_frozen_tuple_presence(stored_params_by_name):
        return stored_params_by_name
    public_params_by_name = {
        name: param_value
        for name, param_value in stored_params_by_name.items()
        if name not in FROZEN_RATE_FILE_PROTECTED_FIELDS
    }
    public_params_by_name["frozen_rate_file_set_protected"] = True
    public_params_by_name["frozen_rate_file_count"] = int(stored_params_by_name["frozen_rate_file_count"])
    return public_params_by_name


@dataclass(frozen=True)
class _ImportParamViews:
    persisted_by_name: dict[str, Any]
    enqueue_by_name: dict[str, Any]


def _import_param_views(
    importer: str,
    params_by_name: dict[str, Any],
    *,
    run_id: str,
) -> _ImportParamViews:
    """Build separate persisted and one-shot enqueue parameter mappings."""
    imports = _imports_facade()
    collection_proof = validated_collection_dispatch(importer, params_by_name)
    if collection_proof is not None:
        params_by_name = {**params_by_name, COLLECTION_PROOF_PARAM: collection_proof}
    if importer != "ptg":
        return _ImportParamViews(persisted_by_name=dict(params_by_name), enqueue_by_name=dict(params_by_name))
    if imports._PTG_FULL_REBUILD_SCOPE_PARAM in params_by_name:
        raise ValueError("PTG full rebuild scope is internal and cannot be supplied")
    if imports._PTG_FULL_REBUILD_MARKER_PARAM in params_by_name:
        raise ValueError("PTG full rebuild marker is internal and cannot be supplied")
    if imports._PTG_EXACT_WAVE_INTERNAL_PARAMS.intersection(params_by_name):
        raise ValueError("PTG exact-wave identity is internal and cannot be supplied")
    ordinary_params_by_name = {
        name: param_value
        for name, param_value in params_by_name.items()
        if name != imports._PTG_FULL_REBUILD_TOKEN_PARAM
    }
    if imports._PTG_FULL_REBUILD_TOKEN_PARAM not in params_by_name:
        return _ImportParamViews(
            persisted_by_name=ordinary_params_by_name,
            enqueue_by_name=dict(ordinary_params_by_name),
        )
    scope_digest = imports._ptg_full_rebuild_scope_digest(
        params_by_name[imports._PTG_FULL_REBUILD_TOKEN_PARAM],
        run_id=run_id,
    )
    return _ImportParamViews(
        persisted_by_name={
            **ordinary_params_by_name,
            imports._PTG_FULL_REBUILD_MARKER_PARAM: True,
        },
        enqueue_by_name={
            **ordinary_params_by_name,
            imports._PTG_FULL_REBUILD_SCOPE_PARAM: scope_digest,
        },
    )


def _assert_ptg_rebuild_request_params(
    importer: str,
    params_by_name: dict[str, Any],
) -> None:
    """Reject internal rebuild fields at the authenticated request boundary."""
    imports = _imports_facade()
    if importer != "ptg":
        return
    if imports._PTG_FULL_REBUILD_SCOPE_PARAM in params_by_name:
        raise ValueError("PTG full rebuild scope is internal and cannot be supplied")
    if imports._PTG_FULL_REBUILD_MARKER_PARAM in params_by_name:
        raise ValueError("PTG full rebuild marker is internal and cannot be supplied")
    if imports._PTG_EXACT_WAVE_INTERNAL_PARAMS.intersection(params_by_name):
        raise ValueError("PTG exact-wave identity is internal and cannot be supplied")


def _ptg_full_rebuild_scope_digest(raw_token: Any, *, run_id: str) -> str:
    """Derive a domain-separated scope from one canonical token and run id."""
    imports = _imports_facade()
    if not isinstance(raw_token, str):
        raise ValueError("private PTG full rebuild token must be a valid UUID")
    try:
        normalized_token = uuid.UUID(raw_token)
    except (AttributeError, ValueError) as exc:
        raise ValueError("private PTG full rebuild token must be a valid UUID") from exc
    if raw_token != str(normalized_token):
        raise ValueError("private PTG full rebuild token must be a valid UUID")
    if not run_id:
        raise ValueError("private PTG full rebuild request requires a control run id")
    run_id_bytes = run_id.encode("utf-8")
    return hashlib.sha256(
        imports._PTG_FULL_REBUILD_SCOPE_DIGEST_DOMAIN
        + normalized_token.bytes
        + len(run_id_bytes).to_bytes(4, byteorder="big")
        + run_id_bytes
    ).hexdigest()


def _overlay_live_progress(run_by_field: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    if run_by_field.get("status") not in imports.ACTIVE_STATUSES or has_durable_factor_phase(run_by_field):
        return run_by_field
    live = imports.read_live_progress(str(run_by_field.get("run_id") or ""))
    if not live:
        return run_by_field
    overlaid = dict(run_by_field)
    overlaid["progress"] = {**dict(overlaid.get("progress") or {}), **progress_payload_from_live(live)}
    estimate = imports.estimate_payload_from_live(live)
    if estimate:
        overlaid["estimate"] = estimate
    phase = live.get("phase") or overlaid.get("phase_detail")
    if phase:
        overlaid["phase_detail"] = str(phase)[:128]
    return overlaid


def _finish_params_for(
    importer: str,
    current: dict[str, Any],
    finish_payload_map: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    current_params_by_name = dict(current.get("params") or {})
    raw_overrides = finish_payload_map.get("params")
    overrides = raw_overrides if isinstance(raw_overrides, dict) else {}
    current_params_by_name.update(overrides)
    test_mode = bool(
        finish_payload_map.get(
            "test_mode",
            current_params_by_name.get(
                "test_mode",
                current_params_by_name.get("test", False),
            ),
        )
    )
    import_id = (
        finish_payload_map.get("import_id")
        or current_params_by_name.get("import_id")
        or current.get("import_id")
        or imports.utc_now().strftime("%Y%m%d")
    )
    finish_params_by_name = {
        "import_id": str(import_id),
        "test_mode": test_mode,
    }
    if importer != "mrf":
        finish_params_by_name["run_id"] = current["run_id"]
    manifest_path = finish_payload_map.get("manifest_path") or current_params_by_name.get("manifest_path")
    if manifest_path:
        finish_params_by_name["manifest_path"] = manifest_path
    return finish_params_by_name


def _finish_function(importer: str):
    return resolve_finish_function(importer)


async def list_import_runs(
    *,
    status: str | None = None,
    importer: str | None = None,
    retry_of_run_id: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> list[dict[str, Any]]:
    """Return the items from one filtered import-run page."""
    imports = _imports_facade()
    page = await imports.list_import_runs_page(
        status=status,
        importer=importer,
        retry_of_run_id=retry_of_run_id,
        limit=limit,
        cursor=cursor,
    )
    return page["items"]


async def list_import_runs_page(
    *,
    status: str | None = None,
    importer: str | None = None,
    retry_of_run_id: str | None = None,
    limit: int = 50,
    cursor: str | None = None,
) -> dict[str, Any]:
    """Return a stable cursor page of filtered import runs."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    bounded_limit = max(1, min(int(limit or 50), imports.MAX_IMPORT_RUN_LIST_LIMIT))
    statement = select(import_run_model)
    if status:
        statement = statement.where(import_run_model.status == status)
    if importer:
        statement = statement.where(import_run_model.importer == importer)
    if retry_of_run_id:
        statement = statement.where(import_run_model.retry_of_run_id == retry_of_run_id)
    if cursor:
        created_at, run_id = imports._decode_import_run_cursor(cursor)
        statement = statement.where(
            or_(
                import_run_model.created_at < created_at,
                and_(import_run_model.created_at == created_at, import_run_model.run_id < run_id),
            )
        )
    statement = statement.order_by(import_run_model.created_at.desc(), import_run_model.run_id.desc()).limit(
        bounded_limit + 1
    )
    query_result = await imports.db.execute(statement)
    run_rows = list(query_result.scalars().all())
    next_cursor = None
    if len(run_rows) > bounded_limit:
        next_run_row = run_rows[bounded_limit - 1]
        next_cursor = imports._encode_import_run_cursor(next_run_row.created_at, next_run_row.run_id)
        run_rows = run_rows[:bounded_limit]
    return {
        "items": [imports.normalize_run(run_row) for run_row in run_rows],
        "next_cursor": next_cursor,
    }


def _encode_import_run_cursor(created_at: dt.datetime | None, run_id: str) -> str | None:
    if created_at is None or not run_id:
        return None
    if created_at.tzinfo is not None:
        created_at = created_at.astimezone(dt.UTC).replace(tzinfo=None)
    cursor_bytes = json.dumps({"created_at": created_at.isoformat(), "run_id": run_id}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(cursor_bytes).decode().rstrip("=")


def _decode_import_run_cursor(cursor: str) -> tuple[dt.datetime, str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        cursor_fields = json.loads(base64.b64decode(padded.encode(), altchars=b"-_", validate=True).decode())
        created_at = dt.datetime.fromisoformat(str(cursor_fields["created_at"]).replace("Z", "+00:00"))
        run_id = str(cursor_fields["run_id"]).strip()
    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("invalid cursor") from exc
    if not run_id:
        raise ValueError("invalid cursor")
    if created_at.tzinfo is not None:
        created_at = created_at.astimezone(dt.UTC).replace(tzinfo=None)
    return created_at, run_id


async def _read_control_run(run_id: str) -> Any:
    """Read one durable import-run row."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    query_result = await imports.db.execute(select(import_run_model).where(import_run_model.run_id == run_id).limit(1))
    return query_result.scalar_one_or_none()


async def get_import_run(run_id: str) -> dict[str, Any] | None:
    """Return one import run; plan-pricing terminalization stays explicit."""
    imports = _imports_facade()
    if not (durable_run := await imports._read_control_run(run_id)):
        return None
    raw_durable_progress = (
        durable_run.get("progress") if isinstance(durable_run, dict) else getattr(durable_run, "progress", None)
    )
    durable_progress_by_field = dict(raw_durable_progress) if isinstance(raw_durable_progress, dict) else {}
    failed_worker_arq.record_observed_pod_uid(run_id, durable_progress_by_field)
    public_run = imports.normalize_run(durable_run)
    if (reconciled := await settle_pending_pricing_run(public_run)) is not None:
        return reconciled
    if (
        public_run.get("importer") not in imports.STALE_WORKER_RECONCILIATION_IMPORTERS
        and public_run.get("importer") != "nucc"
    ):
        sync_candidate_by_field = {**public_run, "progress": durable_progress_by_field}
        synced_run = await imports._sync_terminal_worker_failure(sync_candidate_by_field)
        if synced_run is not sync_candidate_by_field:
            public_run = synced_run
    blank_metrics_by_name = await imports._allowed_amount_blank_terminal_metrics(durable_run, public_run)
    if blank_metrics_by_name is not None:
        blank_metrics_by_name = {
            metric_name: metric_value
            for metric_name, metric_value in blank_metrics_by_name.items()
            if metric_name != "source_key"
        }
        public_run["metrics"] = {
            **dict(public_run.get("metrics") or {}),
            **blank_metrics_by_name,
        }
    return public_run


def _blank_projection_inputs(
    durable_run: Any,
    public_run: dict[str, Any],
) -> tuple[dict[str, Any], str, dict[str, Any]] | None:
    """Return protected coordinates only for the exact failed outer run."""
    params = durable_run.params if isinstance(getattr(durable_run, "params", None), dict) else {}
    source_file_import_id = str(getattr(durable_run, "source_file_import_id", None) or "").strip()
    error = public_run.get("error")
    if (
        public_run.get("importer") != "ptg"
        or public_run.get("status") != "failed"
        or not isinstance(error, dict)
        or error.get("code") != "ptg_import_failed"
        or error.get("message") != ALLOWED_AMOUNT_BLANK_ERROR
        or not source_file_import_id
        or params.get("source_file_import_id") != source_file_import_id
        or params.get("import_id") != source_file_import_id
        or params.get("max_files") != 1
        or not params.get("allowed_url")
        or params.get("in_network_url") is not None
    ):
        return None
    return params, source_file_import_id, error


async def _allowed_amount_blank_terminal_metrics(
    durable_run: Any,
    public_run: dict[str, Any],
) -> dict[str, Any] | None:
    """Load the narrow durable proof for a failed singleton allowed file."""
    imports = _imports_facade()
    projection_inputs = _blank_projection_inputs(durable_run, public_run)
    if projection_inputs is None:
        return None
    params, source_file_import_id, error = projection_inputs
    engine_run_result = await imports.db.execute(
        select(PTG2ImportRun).where(PTG2ImportRun.import_run_id == f"ptg2:{source_file_import_id}").limit(1)
    )
    engine_run = engine_run_result.scalar_one_or_none()
    report = engine_run.report if engine_run is not None and isinstance(engine_run.report, dict) else {}
    snapshot_id = report.get("snapshot_id")
    if not isinstance(snapshot_id, str) or not snapshot_id:
        return None
    snapshot_result = await imports.db.execute(
        select(PTG2Snapshot).where(PTG2Snapshot.snapshot_id == snapshot_id).limit(1)
    )
    return allowed_amount_blank_metrics(
        source_file_import_id=source_file_import_id,
        source_key=str(params.get("source_key") or ""),
        import_month=params.get("import_month"),
        plan_ids=params.get("plan_ids") or [],
        plan_market_types=params.get("plan_market_types") or [],
        outer_error=error,
        engine_run=engine_run,
        engine_snapshot=snapshot_result.scalar_one_or_none(),
    )


async def finalize_import_run(run_id: str, finalize_payload: dict[str, Any]) -> dict[str, Any] | None:
    """Dispatch and record the importer-specific finalization phase."""
    imports = _imports_facade()
    current_run = await imports.get_import_run(run_id)
    if not current_run:
        return None
    if str(current_run.get("importer") or "") == "ptg":
        await imports.require_not_wave_owned_run(imports.db, run_id)
    importer = str(current_run.get("importer") or "").strip()
    if importer not in imports._FINISH_IMPORTERS:
        raise ValueError(f"importer does not support finalize: {importer}")
    if current_run.get("status") in imports.TERMINAL_STATUSES:
        return current_run

    finish_params = imports._finish_params_for(importer, current_run, finalize_payload)
    finish_fn = imports._finish_function(importer)
    now = imports.utc_now()
    finalizing_progress_by_field = {
        "unit": "run",
        "total": 1,
        "done": 0,
        "pct": 0,
        "message": "finalizing",
    }
    finalize_outcome = await finish_fn(**finish_params)
    run_metrics_by_name = dict(current_run.get("metrics") or {})
    run_metrics_by_name["finalize"] = finalize_outcome if isinstance(finalize_outcome, dict) else {"queued": True}
    import_run_model = imports.ImportRun
    await imports.db.execute(
        update(import_run_model)
        .where(import_run_model.run_id == run_id)
        .values(
            status="finalizing",
            phase_detail="finalize enqueued",
            heartbeat_at=now,
            progress=finalizing_progress_by_field,
            metrics=run_metrics_by_name,
            import_id=finish_params.get("import_id"),
        )
    )
    return await imports.get_import_run(run_id)


async def find_active_run_by_idempotency_key(
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    """Find the active importer run that owns an idempotency key."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    query_result = await imports.db.execute(
        select(import_run_model)
        .where(import_run_model.importer == importer)
        .where(import_run_model.idempotency_key == idempotency_key)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .limit(1)
    )
    run_row = query_result.scalar_one_or_none()
    return imports.normalize_run(run_row) if run_row else None


async def find_importer_run_by_idempotency_key(
    importer: str,
    idempotency_key: str,
) -> dict[str, Any] | None:
    """Find the durable all-status owner for a scoped idempotency key."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    query_result = await imports.db.execute(
        select(import_run_model)
        .where(import_run_model.importer == importer)
        .where(import_run_model.idempotency_key == idempotency_key)
        .limit(1)
    )
    run_row = query_result.scalar_one_or_none()
    if run_row is None:
        return None
    run_by_field = imports.normalize_run(run_row)
    return await settle_pending_pricing_run(run_by_field) or run_by_field


async def find_earliest_active_run_by_importer(importer: str) -> dict[str, Any] | None:
    """Return the earliest active run for an importer."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    query_result = await imports.db.execute(
        select(import_run_model)
        .where(import_run_model.importer == importer)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .order_by(import_run_model.created_at.asc())
        .limit(1)
    )
    run_row = query_result.scalar_one_or_none()
    return imports.normalize_run(run_row) if run_row else None


async def find_active_runs_by_importer(importer: str) -> list[dict[str, Any]]:
    """Return every active run for an importer in admission order."""
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    query_result = await imports.db.execute(
        select(import_run_model)
        .where(import_run_model.importer == importer)
        .where(import_run_model.status.in_(imports.ACTIVE_STATUSES))
        .order_by(import_run_model.created_at.asc())
    )
    return [imports.normalize_run(run_row) for run_row in query_result.scalars().all()]


def _retry_child_params(
    current_run_map: dict[str, Any],
    run_id: str,
    retry_params_by_name: dict[str, Any],
) -> dict[str, Any]:
    raw_current_params = current_run_map.get("params")
    current_params_by_name = raw_current_params if isinstance(raw_current_params, dict) else {}
    if COLLECTION_PROOF_PARAM in retry_params_by_name and retry_params_by_name[
        COLLECTION_PROOF_PARAM
    ] != current_params_by_name.get(COLLECTION_PROOF_PARAM):
        raise ValueError("Cigna collection retry cannot replace expected archive proof")
    from process.provider_directory_serving_recovery import OPERATION_PARAM, is_recovery_request

    if OPERATION_PARAM in current_params_by_name:
        is_recovery_request(str(current_run_map.get("importer") or ""), current_params_by_name)
        if any(
            key not in current_params_by_name or override_value != current_params_by_name[key]
            for key, override_value in retry_params_by_name.items()
        ):
            raise ValueError("provider_directory_serving_recovery_retry_scope_changed")
        return dict(current_params_by_name)
    if current_params_by_name.get("frozen_rate_file_set_protected") is True:
        raise ValueError("protected frozen runs cannot be retried through the public API")
    if current_params_by_name.get(DIRECT_RATE_FILE_PUBLIC_MARKER) is True:
        raise ValueError("protected direct runs cannot be retried through the public API")
    if current_run_map.get("importer") == "ptg" and (
        _has_ptg_full_rebuild_control(current_params_by_name) or _has_ptg_full_rebuild_control(retry_params_by_name)
    ):
        raise ValueError("full rebuild runs cannot be retried; create a new controlled rebuild attempt")
    child_params_by_name = {
        **current_params_by_name,
        **retry_params_by_name,
    }
    if COLLECTION_PROOF_PARAM in current_params_by_name:
        require_collection_request_match(current_params_by_name, child_params_by_name)
    if current_run_map.get("importer") == "mrf-source-discovery":
        root_run_id = str(
            current_params_by_name.get("mrf_discovery_root_run_id")
            or retry_params_by_name.get("mrf_discovery_root_run_id")
            or run_id
        ).strip()
        child_params_by_name["retry_of_run_id"] = run_id
        child_params_by_name["mrf_discovery_root_run_id"] = root_run_id
        return child_params_by_name
    if current_run_map.get("importer") != "provider-directory-fhir":
        return _params_for_import_run_storage(
            str(current_run_map.get("importer") or ""),
            child_params_by_name,
        )
    return retained_pagination_retry_params(current_params_by_name, run_id, child_params_by_name)


def _has_ptg_full_rebuild_control(params_by_name: dict[str, Any]) -> bool:
    imports = _imports_facade()
    return any(
        name in params_by_name
        for name in (
            imports._PTG_FULL_REBUILD_TOKEN_PARAM,
            imports._PTG_FULL_REBUILD_SCOPE_PARAM,
            imports._PTG_FULL_REBUILD_MARKER_PARAM,
        )
    )


async def retry_import_run(run_id: str, payload: dict[str, Any]) -> tuple[dict[str, Any], bool] | None:
    """Create a retry derived from an existing import run."""
    imports = _imports_facade()
    current = await imports.get_import_run(run_id)
    if not current:
        return None
    current = await restore_collection_retry_proof(current, lambda: imports._read_control_run(run_id))
    if str(current.get("importer") or "") == "ptg":
        await imports.require_not_wave_owned_run(imports.db, run_id)
    raw_retry_params = payload.get("retry_params")
    retry_params = raw_retry_params if isinstance(raw_retry_params, dict) else {}
    child_run_payload_map = {
        "importer": current["importer"],
        "params": imports._retry_child_params(current, run_id, retry_params),
        "triggered_by": payload.get("triggered_by") or "api",
        "idempotency_key": payload.get("idempotency_key"),
        "schedule_id": current.get("schedule_id"),
        "subscription_id": current.get("subscription_id"),
        "source_file_import_id": current.get("source_file_import_id"),
        "import_id": current.get("import_id"),
        "retry_of_run_id": run_id,
    }
    if current["importer"] == imports.mrf_acquisition.IMPORTER:
        child_run_payload_map["run_id"] = payload.get("run_id")
    return await imports.create_import_run(child_run_payload_map)
