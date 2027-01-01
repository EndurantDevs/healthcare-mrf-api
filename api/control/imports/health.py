# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Control-plane node health checks, Redis probes, and table initialization."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import redis as _redis
from sqlalchemy import text

from db.schema import resolve_target_schema


def _imports_facade():
    import api.control_imports as facade

    return facade


async def node_health() -> dict[str, Any]:
    """Collect bounded database, Redis, worker, disk, and memory health."""
    imports = _imports_facade()
    artifact_root = Path(
        imports.os.getenv("HLTHPRT_PTG2_ARTIFACT_ROOT") or imports.os.getenv("HLTHPRT_PTG2_ARTIFACT_DIR") or "/tmp"
    )
    health_checks_by_name: dict[str, dict[str, Any]] = {
        "database": await imports._database_check(),
        "redis": imports._redis_check(),
    }
    worker_checks_by_name, worker_status_by_queue, queue_depth_by_name = imports._worker_and_queue_health()
    health_checks_by_name.update(worker_checks_by_name)
    failing_checks = sorted(name for name, health_check in health_checks_by_name.items() if not health_check.get("ok"))
    return {
        "engine": imports.ENGINE_NAME,
        "node_id": imports.os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "status": "degraded" if failing_checks else "ok",
        "checks": health_checks_by_name,
        "mrf_acquisition_dataset": health_checks_by_name["database"].get("mrf_acquisition_dataset"),
        "mrf_acquisition_dataset_v2": health_checks_by_name["database"].get("mrf_acquisition_dataset_v2"),
        "failing_checks": failing_checks,
        "time": imports.dt.datetime.now(imports.dt.UTC).isoformat(),
        "features": {
            "control_api": True,
            "ptg_parse_preview": True,
            "enqueue_adapters": True,
            "enqueue_adapter_count": len(imports._SINGLE_JOB_ADAPTERS),
        },
        "ram": imports._ram_status(),
        "disk": imports._disk_status_by_name(artifact_root),
        "queue_depth": queue_depth_by_name,
        "workers": worker_status_by_queue,
    }


def _disk_status_by_name(artifact_root: Path) -> dict[str, Any]:
    """Return bounded artifact-volume usage without failing node health."""
    imports = _imports_facade()
    try:
        usage = imports.shutil.disk_usage(artifact_root)
        return {
            "path": str(artifact_root),
            "total": usage.total,
            "used": usage.used,
            "free": usage.free,
        }
    except OSError:
        return {
            "path": str(artifact_root),
            "total": None,
            "used": None,
            "free": None,
        }


def _worker_and_queue_health() -> tuple[
    dict[str, dict[str, Any]],
    dict[str, Any],
    dict[str, int],
]:
    """Return worker and queue snapshots with independent failure states."""
    imports = _imports_facade()
    health_checks_by_name: dict[str, dict[str, Any]] = {}
    worker_status_by_queue: dict[str, Any] = {}
    try:
        worker_status_by_queue = imports._worker_health()
        health_checks_by_name["workers"] = {
            "ok": True,
            "running": sum(1 for worker_status in worker_status_by_queue.values() if worker_status.get("running")),
        }
    except Exception as exc:
        health_checks_by_name["workers"] = {"ok": False, "error": str(exc)}
    queue_depth_by_name: dict[str, int] = {}
    try:
        queue_depth_by_name = imports._queue_depths()
        health_checks_by_name["queue_depth"] = {"ok": True}
    except Exception as exc:
        health_checks_by_name["queue_depth"] = {"ok": False, "error": str(exc)}
    return health_checks_by_name, worker_status_by_queue, queue_depth_by_name


def _ram_status() -> dict[str, int | None]:
    imports = _imports_facade()
    total = available = None
    memory_values_by_name: dict[str, int] = {}

    try:
        with open("/proc/meminfo", encoding="utf-8") as handle:
            for line in handle:
                key, _sep, raw_value = line.partition(":")
                parts = raw_value.strip().split()
                if parts and parts[0].isdigit():
                    memory_values_by_name[key] = int(parts[0]) * 1024
            total = memory_values_by_name.get("MemTotal")
            available = memory_values_by_name.get("MemAvailable")
    except OSError:
        memory_values_by_name.clear()
    if total is None and hasattr(imports.os, "sysconf"):
        try:
            total = int(imports.os.sysconf("SC_PAGE_SIZE")) * int(imports.os.sysconf("SC_PHYS_PAGES"))
        except OSError, ValueError, TypeError:
            total = None
    return {
        "total": total,
        "available": available,
        "schedulable": (None if total is None else max(total - memory_values_by_name.get("Hugetlb", 0), 0)),
    }


async def _database_check() -> dict[str, Any]:
    imports = _imports_facade()
    return await imports.mrf_acquisition.database_health(imports.db)


def _redis_check() -> dict[str, Any]:
    imports = _imports_facade()
    try:
        imports._redis_client().ping()
        return {"ok": True}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def _worker_health() -> dict[str, Any]:
    from api.control_workers import worker_registry

    return {
        entry["queue"]: {
            "worker_class": entry["worker_class"],
            "role": entry["role"],
            "running": entry["running"],
            "pid": entry.get("pid"),
        }
        for entry in worker_registry()
    }


def _queue_depths() -> dict[str, int]:
    imports = _imports_facade()
    from api.control_queue_depth import live_queue_depth

    queues = {
        str(spec.get("queue")) for spec in imports._SINGLE_JOB_ADAPTERS.values() if str(spec.get("queue") or "").strip()
    }
    queues.update(imports._PTG_CONTROL_QUEUES)
    for importer in imports._FINISH_IMPORTERS:
        queue = str(imports._SINGLE_JOB_ADAPTERS.get(importer, {}).get("queue") or "").strip()
        if queue:
            queues.add(f"{queue}_finish")
    client = imports._redis_client()
    return {queue: live_queue_depth(client, queue) for queue in sorted(queues)}


def _redis_client() -> _redis.Redis:
    imports = _imports_facade()
    dsn = imports.os.getenv("HLTHPRT_REDIS_ADDRESS")
    if dsn:
        return imports.redis.Redis.from_url(dsn, socket_connect_timeout=1.0, socket_timeout=1.0)
    settings = imports.build_redis_settings()
    if not isinstance(settings.host, str):
        raise ValueError("multi-host Redis configuration is unsupported")
    return imports.redis.Redis(
        host=settings.host,
        port=settings.port,
        password=settings.password,
        db=settings.database,
        ssl=settings.ssl,
        socket_connect_timeout=1.0,
        socket_timeout=1.0,
    )


async def ensure_import_run_table() -> None:
    """Create the public import-run control table once per process."""
    imports = _imports_facade()
    if imports._IMPORT_RUN_ENSURE_STATE.ensured:
        return
    async with imports._IMPORT_RUN_ENSURE_LOCK:
        if imports._IMPORT_RUN_ENSURE_STATE.ensured:
            return
        await imports._ensure_import_run_table_once()
        imports._IMPORT_RUN_ENSURE_STATE.ensured = True


async def _ensure_import_run_table_once() -> None:
    imports = _imports_facade()
    if not hasattr(imports.db, "connect") or not hasattr(imports.db, "engine"):
        return
    await imports.db.connect()
    if imports.db.engine is None:
        return
    import_run_model = imports.ImportRun
    async with imports.db.engine.begin() as conn:
        schema = import_run_model.__table__.schema or resolve_target_schema(
            use_legacy_env=False, should_check_mismatch=False
        )
        quoted_schema = imports._quote_ident(schema)
        await conn.execute(
            text("SELECT pg_advisory_xact_lock(:lock_key)"),
            {"lock_key": imports._IMPORT_RUN_ADVISORY_LOCK_KEY},
        )
        await conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {quoted_schema}"))
        relation_name = f"{schema}.{import_run_model.__tablename__}"
        table_exists = bool(
            (
                await conn.execute(
                    text("SELECT to_regclass(:relation_name) IS NOT NULL"),
                    {"relation_name": relation_name},
                )
            ).scalar()
        )
        await conn.run_sync(import_run_model.__table__.create, checkfirst=True)
        if table_exists:
            return
        for spec in getattr(import_run_model, "__my_additional_indexes__", []) or []:
            name = str(spec.get("name") or "").strip()
            columns = ", ".join(
                str(index_element).strip()
                for index_element in spec.get("index_elements", ())
                if str(index_element).strip()
            )
            if not name or not columns:
                continue
            unique = "UNIQUE " if spec.get("unique") else ""
            where = f" WHERE {spec['where']}" if spec.get("where") else ""
            await conn.execute(
                text(
                    f"CREATE {unique}INDEX IF NOT EXISTS {imports._quote_ident(name)} "
                    f"ON {quoted_schema}.{imports._quote_ident(import_run_model.__tablename__)} ({columns}){where}"
                )
            )
