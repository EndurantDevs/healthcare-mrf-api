# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Boundary coverage for control-plane serialization and health helpers."""

from __future__ import annotations

import base64
import datetime as dt
import importlib
import io
import json
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import click
import pytest

control_imports = importlib.import_module("api.control_imports")


def test_parameter_schema_skips_arguments_and_serializes_container_defaults():
    command = click.Command(
        "coverage",
        params=[
            click.Argument(["positional"]),
            click.Option(
                ["--mode"],
                type=click.Choice(["one", "two"]),
                default="one",
            ),
        ],
    )

    assert control_imports._param_schema(command) == [
        {
            "name": "mode",
            "opts": ["--mode"],
            "required": False,
            "multiple": False,
            "is_flag": False,
            "type": "choice",
            "default": "one",
            "help": None,
            "choices": ["one", "two"],
        }
    ]
    assert control_imports._json_safe_default((1, {"two": [3]})) == [
        1,
        {"two": [3]},
    ]
    assert control_imports._json_safe_default(object()) is None


@pytest.mark.asyncio
async def test_health_helpers_fail_independently(monkeypatch, tmp_path):
    monkeypatch.setattr(
        control_imports.shutil,
        "disk_usage",
        Mock(side_effect=OSError("disk unavailable")),
    )
    assert control_imports._disk_status_by_name(tmp_path)["total"] is None

    monkeypatch.setattr(
        control_imports.db,
        "execute",
        AsyncMock(side_effect=RuntimeError("database unavailable")),
    )
    assert (await control_imports._database_check())["ok"] is False

    broken_redis = Mock()
    broken_redis.ping.side_effect = RuntimeError("redis unavailable")
    monkeypatch.setattr(control_imports, "_redis_client", lambda: broken_redis)
    assert control_imports._redis_check()["ok"] is False

    monkeypatch.setattr(
        control_imports,
        "_worker_health",
        Mock(side_effect=RuntimeError("worker unavailable")),
    )
    monkeypatch.setattr(
        control_imports,
        "_queue_depths",
        Mock(side_effect=RuntimeError("queue unavailable")),
    )
    checks, workers, depths = control_imports._worker_and_queue_health()
    assert checks["workers"]["ok"] is False
    assert checks["queue_depth"]["ok"] is False
    assert workers == {}
    assert depths == {}


def test_queue_depths_and_redis_clients_cover_both_configurations(monkeypatch):
    redis_client_function = control_imports._redis_client
    client = Mock()
    client.zcard.side_effect = lambda queue: len(queue)
    client.zrange.side_effect = lambda queue, _start, _end: [
        f"{queue}-job".encode("utf-8"),
        f"{queue}-orphan".encode("utf-8"),
    ]
    client.exists.side_effect = lambda *keys: sum(1 for key in keys if key.endswith(b"-job"))
    monkeypatch.setattr(control_imports, "_redis_client", lambda: client)
    monkeypatch.setattr(
        control_imports,
        "_SINGLE_JOB_ADAPTERS",
        {"start": {"queue": "arq:start"}, "finish": {"queue": "arq:finish"}},
    )
    monkeypatch.setattr(
        control_imports,
        "_FINISH_IMPORTERS",
        {"finish", "missing"},
    )
    monkeypatch.setattr(control_imports, "_PTG_CONTROL_QUEUES", {"arq:base"})
    depths = control_imports._queue_depths()
    assert depths == {"arq:base": 1, "arq:start": 1, "arq:finish": 1, "arq:finish_finish": 1}
    monkeypatch.setattr(control_imports, "_redis_client", redis_client_function)

    from_url = Mock(return_value="url-client")
    monkeypatch.setattr(control_imports.redis.Redis, "from_url", from_url)
    monkeypatch.setenv("HLTHPRT_REDIS_ADDRESS", "redis://coverage")
    assert control_imports._redis_client() == "url-client"

    monkeypatch.delenv("HLTHPRT_REDIS_ADDRESS")
    monkeypatch.setattr(
        control_imports,
        "build_redis_settings",
        lambda: SimpleNamespace(
            host="localhost",
            port=6379,
            password=None,
            database=2,
            ssl=False,
        ),
    )
    redis_constructor = Mock(return_value="settings-client")
    monkeypatch.setattr(control_imports.redis, "Redis", redis_constructor)
    assert control_imports._redis_client() == "settings-client"


def test_live_queue_depth_handles_empty_expired_chunked_and_oversized_queues(monkeypatch):
    from api import control_queue_depth

    monkeypatch.setattr(control_queue_depth, "QUEUE_DEPTH_EXACT_SCAN_LIMIT", 4)
    monkeypatch.setattr(control_queue_depth, "QUEUE_DEPTH_EXISTS_CHUNK_SIZE", 2)

    empty_client = Mock(zcard=Mock(return_value=0))
    assert control_queue_depth.live_queue_depth(empty_client, "arq:empty") == 0
    empty_client.zrange.assert_not_called()

    raced_empty_client = Mock(zcard=Mock(return_value=2), zrange=Mock(return_value=[]))
    assert control_queue_depth.live_queue_depth(raced_empty_client, "arq:raced") == 0
    raced_empty_client.exists.assert_not_called()

    chunked_client = Mock(
        zcard=Mock(return_value=3),
        zrange=Mock(return_value=[b"live-1", "expired-2", "live-3"]),
        exists=Mock(side_effect=lambda *keys: sum(1 for key in keys if b"live-" in key)),
    )
    assert control_queue_depth.live_queue_depth(chunked_client, "arq:chunked") == 2
    assert chunked_client.exists.call_count == 2
    assert chunked_client.exists.call_args_list[0].args == (b"arq:job:live-1", b"arq:job:expired-2")
    assert chunked_client.exists.call_args_list[1].args == (b"arq:job:live-3",)

    oversized_client = Mock(zcard=Mock(return_value=5))
    assert control_queue_depth.live_queue_depth(oversized_client, "arq:large") == 5
    oversized_client.zrange.assert_not_called()


@pytest.mark.asyncio
async def test_import_run_table_guards_cover_racing_and_unconfigured_db(
    monkeypatch,
):
    ensure_table_once_function = control_imports._ensure_import_run_table_once

    class RacingLock:
        async def __aenter__(self):
            control_imports._IMPORT_RUN_ENSURE_STATE.ensured = True

        async def __aexit__(self, *_args):
            return False

    monkeypatch.setattr(
        control_imports._IMPORT_RUN_ENSURE_STATE,
        "ensured",
        False,
    )
    monkeypatch.setattr(control_imports, "_IMPORT_RUN_ENSURE_LOCK", RacingLock())
    ensure_once = AsyncMock()
    monkeypatch.setattr(control_imports, "_ensure_import_run_table_once", ensure_once)
    await control_imports.ensure_import_run_table()
    ensure_once.assert_not_awaited()

    monkeypatch.setattr(
        control_imports,
        "_ensure_import_run_table_once",
        ensure_table_once_function,
    )
    monkeypatch.setattr(control_imports, "db", SimpleNamespace())
    await control_imports._ensure_import_run_table_once()
    database = SimpleNamespace(connect=AsyncMock(), engine=None)
    monkeypatch.setattr(control_imports, "db", database)
    await control_imports._ensure_import_run_table_once()
    database.connect.assert_awaited_once()


def test_string_normalization_and_run_shapes_cover_alternates(monkeypatch):
    assert control_imports._string_list("  one ") == ["one"]
    assert control_imports._string_list("  ") is None
    assert control_imports._string_list([" one ", "", "two"]) == ["one", "two"]
    assert control_imports._string_list(object()) is None
    assert control_imports.normalize_run(None) == {}

    class JsonRun:
        def to_json_dict(self):
            return {"run_id": "run-json", "status": "queued"}

    monkeypatch.setattr(control_imports, "_overlay_live_progress", lambda run: run)
    assert control_imports.normalize_run(JsonRun())["run_id"] == "run-json"


def test_import_run_cursor_rejects_invalid_and_normalizes_aware_time():
    assert control_imports._encode_import_run_cursor(None, "run") is None
    aware_time = dt.datetime(2026, 7, 21, tzinfo=dt.UTC)
    cursor = control_imports._encode_import_run_cursor(aware_time, "run-aware")
    decoded_time, decoded_run_id = control_imports._decode_import_run_cursor(cursor)
    assert decoded_time == aware_time.replace(tzinfo=None)
    assert decoded_run_id == "run-aware"

    with pytest.raises(ValueError, match="invalid cursor"):
        control_imports._decode_import_run_cursor("not-json")
    with pytest.raises(ValueError, match="invalid cursor"):
        control_imports._decode_import_run_cursor(f"{cursor}!")
    blank_payload = json.dumps({"created_at": "2026-07-21T00:00:00", "run_id": " "}).encode()
    blank_cursor = base64.urlsafe_b64encode(blank_payload).decode().rstrip("=")
    with pytest.raises(ValueError, match="invalid cursor"):
        control_imports._decode_import_run_cursor(blank_cursor)
    aware_payload = json.dumps({"created_at": "2026-07-21T01:00:00+01:00", "run_id": "offset"}).encode()
    aware_cursor = base64.urlsafe_b64encode(aware_payload).decode().rstrip("=")
    decoded_time, _run_id = control_imports._decode_import_run_cursor(aware_cursor)
    assert decoded_time == dt.datetime(2026, 7, 21)


@pytest.mark.asyncio
async def test_worker_state_helpers_cover_unsupported_error_and_failed_items(
    monkeypatch,
):
    monkeypatch.setattr(
        control_imports,
        "_active_worker_cancel_payload",
        lambda _run: {},
    )
    assert (await control_imports._active_worker_state({}))["status"] == "unsupported"

    monkeypatch.setattr(
        control_imports,
        "_active_worker_cancel_payload",
        lambda _run: {"queue": "arq:test"},
    )
    monkeypatch.setattr(
        control_imports.asyncio,
        "to_thread",
        AsyncMock(side_effect=RuntimeError("worker lookup failed")),
    )
    assert (await control_imports._active_worker_state({}))["status"] == "error"
    assert control_imports._failed_worker_state_item({"items": None}) is None
    assert control_imports._failed_worker_state_item({"items": ["invalid"]}) is None
    assert control_imports._failed_worker_state_item({"items": [{"job_status": "failed"}]}) is None
    assert (
        control_imports._failed_worker_state_item({"items": [{"job_status": "failed", "terminal_failed": False}]})
        is None
    )
    failed_item_by_field = {"job_status": "failed", "terminal_failed": True, "job_name": "coverage-job"}
    assert control_imports._failed_worker_state_item({"items": [failed_item_by_field]}) == failed_item_by_field
    error = control_imports._worker_job_failure_error({**failed_item_by_field, "failure": {"exitCode": 17}})
    assert error["exitCode"] == 17
    assert "exitCode" not in control_imports._worker_job_failure_error(failed_item_by_field)

    class TruthyBlank:
        def __bool__(self):
            return True

        def __str__(self):
            return ""

    blank_reason = control_imports._worker_job_failure_error(
        {**failed_item_by_field, "failure": {"reason": TruthyBlank()}}
    )
    assert blank_reason["reason"] == "failed"


def _acquisition_params() -> dict[str, object]:
    return {
        "import_resources": True,
        "stale_cleanup": False,
        "publish_artifacts": False,
        "publish_after_acquisition": False,
        "publish_corroboration": False,
        "source_concurrency": 1,
        "source_ids": ["source-one"],
    }


@pytest.mark.parametrize("source_concurrency", [object(), 2])
def test_acquisition_scope_rejects_invalid_concurrency(source_concurrency):
    params = _acquisition_params()
    params["source_concurrency"] = source_concurrency
    assert control_imports._provider_directory_acquisition_scope(params) is None


def test_acquisition_scope_rejects_source_and_discovered_endpoint_edges():
    params = _acquisition_params()
    params["source_ids"] = []
    assert control_imports._provider_directory_acquisition_scope(params) is None

    params = _acquisition_params()
    assert (
        control_imports._provider_directory_acquisition_scope(
            params,
            {"active_source_groups": {}},
        )
        is None
    )

    params = _acquisition_params()
    metrics_by_name = {"active_source_groups": ["invalid", {}, {"api_base": "http://bad"}]}
    assert (
        control_imports._provider_directory_acquisition_scope(
            params,
            metrics_by_name,
        )
        is None
    )
    metrics_by_name = {
        "active_source_groups": [
            {"api_base": "https://one.test/fhir"},
            {"api_base": "https://two.test/fhir"},
        ]
    }
    assert (
        control_imports._provider_directory_acquisition_scope(
            params,
            metrics_by_name,
        )
        is None
    )


@pytest.mark.asyncio
async def test_health_helpers_report_success_and_invalid_sysconf(monkeypatch):
    monkeypatch.setattr(control_imports.db, "execute", AsyncMock())
    monkeypatch.setattr(control_imports.mrf_acquisition, "acquisition_dataset", AsyncMock(side_effect=ValueError))
    assert await control_imports._database_check() == {
        "ok": True,
        "mrf_acquisition_dataset": None,
        "mrf_acquisition_dataset_v2": None,
    }

    redis_client = Mock()
    monkeypatch.setattr(control_imports, "_redis_client", lambda: redis_client)
    assert control_imports._redis_check() == {"ok": True}

    from api import control_workers

    monkeypatch.setattr(
        control_workers,
        "worker_registry",
        lambda: [
            {
                "queue": "profile",
                "worker_class": "process.FloridaMQAProfile",
                "role": "provider-profile",
                "running": True,
                "pid": 42,
            }
        ],
    )
    assert control_imports._worker_health()["profile"]["running"] is True

    monkeypatch.setattr(
        control_imports,
        "_worker_health",
        lambda: {"profile": {"running": True}},
    )
    monkeypatch.setattr(control_imports, "_queue_depths", lambda: {"profile": 2})
    checks, workers, depths = control_imports._worker_and_queue_health()
    assert checks["workers"] == {"ok": True, "running": 1}
    assert workers["profile"]["running"] is True
    assert depths == {"profile": 2}

    monkeypatch.setattr("builtins.open", Mock(side_effect=OSError("no proc")))
    monkeypatch.setattr(
        control_imports.os,
        "sysconf",
        Mock(side_effect=ValueError("unsupported")),
    )
    assert control_imports._ram_status()["total"] is None

    monkeypatch.setattr(
        "builtins.open",
        Mock(return_value=io.StringIO("Malformed:\nMemTotal: 1 kB\n")),
    )
    assert control_imports._ram_status()["total"] == 1024


@pytest.mark.asyncio
@pytest.mark.parametrize("table_exists", (False, True))
async def test_table_bootstrap_only_creates_indexes_for_new_table(
    monkeypatch,
    table_exists,
):
    class Result:
        @staticmethod
        def scalar():
            return int(table_exists)

    class Connection:
        execute = AsyncMock()
        run_sync = AsyncMock()

    connection = Connection()
    connection.execute.return_value = Result()

    class Begin:
        async def __aenter__(self):
            return connection

        async def __aexit__(self, *_args):
            return False

    database = SimpleNamespace(
        connect=AsyncMock(),
        engine=SimpleNamespace(begin=lambda: Begin()),
    )
    monkeypatch.setattr(control_imports, "db", database)
    monkeypatch.setattr(
        control_imports.ImportRun,
        "__my_additional_indexes__",
        [
            {"name": "", "index_elements": ["run_id"]},
            {"name": "valid_idx", "index_elements": ["run_id"]},
        ],
    )

    await control_imports._ensure_import_run_table_once()

    database.connect.assert_awaited_once()
    assert connection.execute.await_count == (3 if table_exists else 4)
    index_statements = [
        str(call.args[0]) for call in connection.execute.await_args_list if "CREATE INDEX" in str(call.args[0])
    ]
    assert index_statements == (
        [] if table_exists else ['CREATE INDEX IF NOT EXISTS "valid_idx" ON "mrf"."import_run" (run_id)']
    )


def test_toc_preview_rejects_non_objects_and_skips_malformed_plans(monkeypatch):
    with pytest.raises(ValueError, match="toc must be an object"):
        control_imports.parse_ptg_toc_preview({"toc": []})

    @dataclass
    class Entry:
        domain: str
        plan_info: list[object]

    source_jobs = importlib.import_module("process.ptg_parts.source_jobs")
    monkeypatch.setattr(
        source_jobs,
        "parse_toc_catalog_entries",
        lambda *_args, **_kwargs: [
            Entry(
                "provider",
                [
                    "malformed",
                    {"plan_id": ""},
                    {"plan_id": "plan-one", "plan_market_type": "group"},
                ],
            )
        ],
    )

    result = control_imports.parse_ptg_toc_preview({"toc": {}})
    assert result["counts"]["plans"] == 1
    assert result["counts"]["by_domain"] == {"provider": 1}


@pytest.mark.asyncio
async def test_run_page_applies_all_filters_and_emits_cursor(monkeypatch):
    created_at = dt.datetime(2026, 7, 27)
    source_rows = [
        SimpleNamespace(
            run_id="run-two",
            created_at=created_at,
            status="queued",
            importer="florida-mqa-profile",
        ),
        SimpleNamespace(
            run_id="run-one",
            created_at=created_at - dt.timedelta(seconds=1),
            status="queued",
            importer="florida-mqa-profile",
        ),
    ]

    class Scalars:
        def all(self):
            return source_rows

    operation_result = SimpleNamespace(scalars=lambda: Scalars())
    monkeypatch.setattr(control_imports.db, "execute", AsyncMock(return_value=operation_result))
    monkeypatch.setattr(
        control_imports,
        "_overlay_live_progress",
        lambda run: run,
    )
    cursor = control_imports._encode_import_run_cursor(
        created_at.replace(tzinfo=dt.UTC),
        "cursor-run",
    )

    page = await control_imports.list_import_runs_page(
        status="queued",
        importer="florida-mqa-profile",
        retry_of_run_id="parent",
        limit=1,
        cursor=cursor,
    )

    assert len(page["items"]) == 1
    assert page["next_cursor"]
