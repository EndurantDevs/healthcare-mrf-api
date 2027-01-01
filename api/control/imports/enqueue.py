# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane ARQ start-job enqueueing, payload assembly, and acknowledgement."""

from __future__ import annotations

import datetime as dt
from typing import Any

from sqlalchemy import cast, literal, or_, select, update
from sqlalchemy.dialects.postgresql import JSONB

from process.control_lifecycle import _where_no_places_handoff
from process.plan_pricing_control import DELIVERY_FIELD, enqueue_ack_values, initial_delivery


def _imports_facade():
    import api.control_imports as facade

    return facade


async def _persist_enqueue_result(run_id: str, importer: str, run_values_by_name: dict[str, Any]) -> dict[str, Any]:
    """Preserve newer worker state when the enqueue producer acknowledges."""
    imports = _imports_facade()
    if importer != "nucc":
        return await imports._write_enqueue_result(run_id, importer, run_values_by_name)
    from api.nucc_source_control import require_unpublished_source, source_action

    async with source_action(run_id) as protected:
        if protected is None:
            return await imports._write_enqueue_result(run_id, importer, run_values_by_name)
        current, receipt = protected
        if receipt is None and current["status"] == "queued" and current["phase_detail"] == "created":
            require_unpublished_source(current)
            if all(current["progress"].get(key) is None for key in ("attempt_id", "attempt_started_at")):
                await imports._write_enqueue_result(run_id, importer, run_values_by_name)
    updated = await imports.get_import_run(run_id)
    if updated is None:
        raise RuntimeError("NUCC Source run disappeared after enqueue acknowledgement")
    return updated


async def _write_pricing_enqueue_result(
    run_id: str,
    importer: str,
    run_values_by_name: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    delivery_update = await imports.db.execute(
        update(import_run_model)
        .where(
            import_run_model.run_id == run_id,
            import_run_model.importer == importer,
            cast(import_run_model.metrics, JSONB)[DELIVERY_FIELD] == literal(initial_delivery(run_id), type_=JSONB),
        )
        .values(**enqueue_ack_values(import_run_model, run_values_by_name))
        .returning(import_run_model)
    )
    acknowledged_run = delivery_update.scalar_one_or_none()
    if acknowledged_run is None:
        raise RuntimeError("pricing enqueue delivery identity changed")
    return imports.normalize_run(acknowledged_run)


async def _write_enqueue_result(
    run_id: str,
    importer: str,
    run_values_by_name: dict[str, Any],
) -> dict[str, Any]:
    imports = _imports_facade()
    import_run_model = imports.ImportRun
    if importer in imports.PRICING_IMPORTERS:
        return await _write_pricing_enqueue_result(run_id, importer, run_values_by_name)
    statement = update(import_run_model).where(import_run_model.run_id == run_id)
    if importer in {"places-zcta", "nucc", "code-sets"}:
        statement = _where_no_places_handoff(
            statement.where(
                import_run_model.importer == importer,
                import_run_model.status == "queued",
                import_run_model.phase_detail == "created",
                import_run_model.finished_at.is_(None),
                import_run_model.progress["attempt_id"].as_string().is_(None),
                import_run_model.progress["attempt_started_at"].as_string().is_(None),
            )
        )
    if importer == "nucc":
        statement = statement.where(
            import_run_model.metrics["nucc_native_publication"].as_string().is_(None),
            or_(
                import_run_model.metrics["job_id"].as_string().is_(None),
                import_run_model.metrics["job_id"].as_string() == f"nucc_start_{run_id}",
            ),
        )
    updated = await imports.db.execute(
        statement.values(
            status=run_values_by_name["status"],
            phase_detail=run_values_by_name["phase_detail"],
            heartbeat_at=run_values_by_name["heartbeat_at"],
            progress=run_values_by_name["progress"],
            metrics=run_values_by_name["metrics"],
            error=run_values_by_name["error"],
        )
    )
    if importer in {"places-zcta", "nucc", "code-sets"} and updated.rowcount != 1:
        latest = (
            await imports.db.execute(select(import_run_model).where(import_run_model.run_id == run_id).limit(1))
        ).scalar_one_or_none()
        if latest is None:
            raise RuntimeError(
                f"{'PLACES' if importer == 'places-zcta' else importer.upper()} run disappeared after enqueue acknowledgement"
            )
        return imports.normalize_run(latest)
    return imports.normalize_run(imports._serialize_run_timestamps(run_values_by_name))


def _enqueue_progress(message: str) -> dict[str, Any]:
    return {
        "unit": "run",
        "total": 1,
        "done": 0,
        "pct": 0,
        "message": message,
    }


def _invalid_enqueue_adapter_result(
    *,
    now: dt.datetime,
    params: dict[str, Any],
    error: ValueError,
) -> dict[str, Any]:
    return {
        "status": "failed",
        "phase_detail": "enqueue failed",
        "heartbeat_at": now,
        "progress": _enqueue_progress("enqueue failed"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            **_ptg_lane_metrics(params),
        },
        "error": {
            "code": "invalid_enqueue_adapter",
            "message": str(error),
        },
    }


def _pending_enqueue_adapter_result(
    now: dt.datetime,
) -> dict[str, Any]:
    return {
        "status": "queued",
        "phase_detail": "created; enqueue adapter pending",
        "heartbeat_at": now,
        "progress": _enqueue_progress("queued; enqueue adapter pending"),
        "metrics": {"enqueue_adapter": "pending"},
        "error": None,
    }


def _failed_enqueue_result(
    *,
    importer: str,
    params: dict[str, Any],
    adapter: dict[str, Any],
    error: Exception,
) -> dict[str, Any]:
    imports = _imports_facade()
    return {
        "status": "failed",
        "phase_detail": "enqueue failed",
        "heartbeat_at": imports.utc_now(),
        "progress": _enqueue_progress("enqueue failed"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": adapter["queue"],
            "function": adapter["function"],
            **_ptg_lane_metrics(params),
        },
        "error": {
            "code": "enqueue_failed",
            "message": _safe_enqueue_error_message(
                importer,
                params,
                error,
            ),
        },
    }


def _successful_enqueue_result(
    *,
    params: dict[str, Any],
    adapter: dict[str, Any],
    job_id: str | None,
) -> dict[str, Any]:
    imports = _imports_facade()
    return {
        "status": "queued",
        "phase_detail": "enqueued",
        "heartbeat_at": imports.utc_now(),
        "progress": _enqueue_progress("queued"),
        "metrics": {
            "enqueue_adapter": "arq_single_job",
            "queue": adapter["queue"],
            "function": adapter["function"],
            "job_id": job_id,
            **_ptg_lane_metrics(params),
        },
        "error": None,
    }


def _enqueue_job_options(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
) -> dict[str, str]:
    options_by_name = {"_queue_name": str(adapter["queue"])}
    if adapter.get("job_prefix"):
        options_by_name["_job_id"] = f"{adapter['job_prefix']}_{import_run_values_by_name['run_id']}"
    return options_by_name


async def _enqueue_import_start(
    import_run_values_by_name: dict[str, Any],
) -> dict[str, Any]:
    """Enqueue one importer start job and return its run-state update."""
    imports = _imports_facade()
    if import_run_values_by_name.get("importer") == "nucc":
        from api.nucc_source_control import require_unpublished_source, source_action

        async with source_action(import_run_values_by_name.get("run_id")) as protected:
            if protected is not None:
                current, receipt = protected
                if receipt is not None or current["status"] in imports.TERMINAL_STATUSES:
                    return current
                require_unpublished_source(current)
                if current["status"] != "queued" or current["phase_detail"] != "created":
                    return current
                if any(current["progress"].get(key) is not None for key in ("attempt_id", "attempt_started_at")):
                    return current
                import_run_values_by_name = {**current, "family": imports._importer_family("nucc")}
            return await imports._enqueue_selected_import(import_run_values_by_name)
    return await imports._enqueue_selected_import(import_run_values_by_name)


async def _enqueue_selected_import(import_run_values_by_name: dict[str, Any]) -> dict[str, Any]:
    imports = _imports_facade()
    importer = str(import_run_values_by_name.get("importer") or "")
    now = imports.utc_now()
    raw_params = import_run_values_by_name.get("params")
    params = raw_params if isinstance(raw_params, dict) else {}
    try:
        adapter = imports._adapter_for_import_row(import_run_values_by_name)
    except ValueError as exc:
        return _invalid_enqueue_adapter_result(now=now, params=params, error=exc)
    if adapter is None:
        return _pending_enqueue_adapter_result(now)

    job_payload = imports._adapter_payload(adapter, import_run_values_by_name, params)
    enqueue_options_by_name = imports._enqueue_job_options(adapter, import_run_values_by_name)
    queue_name = enqueue_options_by_name["_queue_name"]
    requested_job_id = enqueue_options_by_name.get("_job_id")
    try:
        redis_pool = await imports.create_pool(
            imports.build_redis_settings(),
            job_serializer=imports.serialize_job,
            job_deserializer=imports.deserialize_job,
        )
        if requested_job_id is not None:
            job = await redis_pool.enqueue_job(
                adapter["function"],
                job_payload,
                _queue_name=queue_name,
                _job_id=requested_job_id,
            )
        else:
            job = await redis_pool.enqueue_job(
                adapter["function"],
                job_payload,
                _queue_name=queue_name,
            )
    except Exception as exc:
        return imports._failed_enqueue_result(importer=importer, params=params, adapter=adapter, error=exc)
    job_id = imports._safe_enqueued_job_id(importer, params, job, requested_job_id=requested_job_id)
    return imports._successful_enqueue_result(params=params, adapter=adapter, job_id=job_id)


def _adapter_for_import_row(run_row: dict[str, Any]) -> dict[str, Any] | None:
    imports = _imports_facade()
    importer = str(run_row.get("importer") or "")
    adapter = imports._SINGLE_JOB_ADAPTERS.get(importer)
    imports._validate_registry_cms_source_params(importer, run_row.get("params"))
    if adapter is None or importer != "ptg":
        return adapter
    raw_params = run_row.get("params")
    params = raw_params if isinstance(raw_params, dict) else {}
    queue = str(params.get("_expected_queue") or "").strip()
    if not queue:
        return adapter
    if queue not in imports._PTG_CONTROL_QUEUES:
        raise ValueError(f"unsupported PTG queue: {queue}")
    return {**adapter, "queue": queue}


def _ptg_lane_metrics(params: dict[str, Any]) -> dict[str, Any]:
    queue = str(params.get("_expected_queue") or "").strip()
    worker_class = str(params.get("_expected_worker_class") or "").strip()
    resource_class = str(params.get("resource_class") or params.get("_resource_class") or "").strip()
    return {
        key: field_value
        for key, field_value in {
            "queue": queue,
            "worker_class": worker_class,
            "resource_class": resource_class,
        }.items()
        if field_value
    }


def _safe_enqueue_error_message(
    importer: str,
    params_by_name: dict[str, Any],
    exc: Exception,
) -> str:
    """Keep ephemeral importer parameters out of persisted enqueue errors."""
    imports = _imports_facade()
    ephemeral_param_names = imports._EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(
        importer,
        frozenset(),
    )
    if any(name in params_by_name for name in ephemeral_param_names):
        return "import job enqueue failed"
    return str(exc)


def _safe_enqueued_job_id(
    importer: str,
    params_by_name: dict[str, Any],
    job: Any,
    *,
    requested_job_id: Any,
) -> str:
    """Avoid reflecting an ephemeral payload through a job representation."""
    imports = _imports_facade()
    ephemeral_param_names = imports._EPHEMERAL_PARAM_NAMES_BY_IMPORTER.get(
        importer,
        frozenset(),
    )
    if any(name in params_by_name for name in ephemeral_param_names):
        return str(requested_job_id or "")
    explicit_job_id = getattr(job, "job_id", None)
    if (
        importer in {"nucc", "code-sets"} or imports.factor_admission.is_factor_build(importer, params_by_name)
    ) and requested_job_id:
        if job is not None and explicit_job_id != requested_job_id:
            raise RuntimeError(f"{importer.upper()} enqueue acknowledgement identity changed")
        return str(requested_job_id)
    if explicit_job_id:
        return str(explicit_job_id)
    return str(job or "")


def _adapter_payload(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
) -> dict[str, Any]:
    """Build the ARQ payload for one normalized import-run row."""
    imports = _imports_facade()
    test_mode = bool(params.get("test_mode", params.get("test", False)))
    payload_kind = adapter["payload"]
    if payload_kind == "test_mode":
        return _test_mode_adapter_payload(
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind in {"control_wrapped", "control_wrapped_kwargs"}:
        return imports._control_wrapped_adapter_payload(
            adapter,
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind == "run_import":
        return imports._run_import_adapter_payload(
            import_run_values_by_name,
            params,
            test_mode=test_mode,
        )
    if payload_kind == "ptg_control":
        return {
            "run_id": import_run_values_by_name["run_id"],
            "source_file_import_id": import_run_values_by_name.get("source_file_import_id"),
            "import_id": import_run_values_by_name.get("import_id"),
            "params": dict(params),
        }
    return dict(params)


def _test_mode_adapter_payload(
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Build a legacy test-mode payload with optional MRF chunk controls."""
    job_payload_map = {
        "test_mode": test_mode,
        "run_id": import_run_values_by_name["run_id"],
    }
    for key in (
        "mrf_file_chunking",
        "mrf_chunk_target_bytes",
        "mrf_chunk_target_mb",
        "mrf_chunk_min_bytes",
        "mrf_chunk_min_mb",
    ):
        if key in params:
            job_payload_map[key] = params[key]
    return job_payload_map


def _control_wrapped_adapter_payload(
    adapter: dict[str, Any],
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Keep recovery requests closed and ordinary acquisition retry lineage intact."""
    imports = _imports_facade()
    importer = str(import_run_values_by_name.get("importer") or "")
    is_recovery_task = False
    if importer == "provider-directory-fhir":
        from process.provider_directory_serving_recovery import is_recovery_request

        is_recovery_task = is_recovery_request(importer, params)
    task_payload_map = {"test_mode": test_mode, **params}
    if is_recovery_task or importer in {
        "registry-publication-worker",
        "registry-cms-source-worker",
        "registry-ptg-source-worker",
        "registry-aca-source-worker",
        "registry-source-check",
        "registry-fhir-catalog-sync",
    }:
        task_payload_map = dict(params)
    if import_run_values_by_name.get("importer") == "openaddresses":
        task_payload_map["control_import_id"] = (
            import_run_values_by_name.get("import_id")
            or task_payload_map.get("import_id")
            or task_payload_map.get("stage_suffix")
            or import_run_values_by_name["run_id"]
        )
    task_lineage_fields = () if is_recovery_task else imports._TASK_LINEAGE_FIELDS_BY_IMPORTER.get(importer, ())
    for field in task_lineage_fields:
        if import_run_values_by_name.get(field):
            task_payload_map[field] = import_run_values_by_name[field]
    return {
        "run_id": import_run_values_by_name["run_id"],
        "importer": import_run_values_by_name.get("importer"),
        "family": import_run_values_by_name.get("family"),
        "target_module": adapter["target_module"],
        "target_function": adapter["target_function"],
        "call_style": ("kwargs" if adapter["payload"] == "control_wrapped_kwargs" else "ctx_task"),
        "run_shutdown": bool(adapter.get("run_shutdown")),
        "task": task_payload_map,
    }


def _run_import_adapter_payload(
    import_run_values_by_name: dict[str, Any],
    params: dict[str, Any],
    *,
    test_mode: bool,
) -> dict[str, Any]:
    """Build an importer payload with optional artifact bounds."""
    job_payload_map = {
        "run_id": import_run_values_by_name["run_id"],
        "import_id": params.get("import_id") or import_run_values_by_name.get("import_id"),
        "test_mode": test_mode,
    }
    for key in ("artifacts", "source_urls", "max_records", "max_files"):
        if key in params:
            job_payload_map[key] = params[key]
    return job_payload_map
