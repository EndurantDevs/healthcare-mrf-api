# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Branch and edge-case coverage tests for `api/control_custom_networks.py`."""

from __future__ import annotations

import datetime as dt
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pytest
from sanic import Blueprint, Sanic
from sanic.exceptions import BadRequest, PayloadTooLarge, SanicException
from sqlalchemy.exc import IntegrityError

from api import control_custom_networks as ccn

_TOKEN = "control-cov-token"


class _FakeRow:
    def __init__(self, fields_by_name: dict[str, Any]):
        self._mapping = dict(fields_by_name)


class _FakeResult:
    def __init__(self, *, scalar_value: Any = None, entries: list[dict[str, Any]] | None = None):
        self._scalar = scalar_value
        self._entries = [_FakeRow(entry) for entry in (entries or ())]

    def scalar(self):
        return self._scalar

    def first(self):
        return self._entries[0] if self._entries else None

    def all(self):
        return list(self._entries)


def _auth_headers(**extra: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {_TOKEN}", **extra}


def test_control_validators_edge_cases() -> None:
    assert ccn._iso_utc(None) is None
    assert ccn._iso_utc(dt.datetime(2026, 1, 2, 3, 4, 5)) == "2026-01-02T03:04:05Z"
    assert ccn._iso_utc("2026-01-02") == "2026-01-02"
    assert ccn._row_dict(None) == {}
    assert ccn._row_dict({"a": 1}) == {"a": 1}
    assert ccn._row_dict(123) == {}
    assert isinstance(ccn._payload_too_large("too big"), PayloadTooLarge)

    for bad_client in (123, "   ", "a" * 65, "bad\x00id"):
        with pytest.raises(BadRequest):
            ccn._require_client_id(bad_client)
    for bad_name in (123, "   ", "n" * 256):
        with pytest.raises(BadRequest):
            ccn._validate_display_name(bad_name)
    for bad_aliases in ("not-a-list", ["a"] * 21, [123], [""], ["x" * 256]):
        with pytest.raises(BadRequest):
            ccn._validate_aliases(bad_aliases)
    assert ccn._validate_aliases(["Alpha", "Alpha", "Beta"]) == ["Alpha", "Beta"]

    with pytest.raises(BadRequest):
        ccn._validate_address_mode(None, default=None)
    for bad_mode in (123, "invalid_mode"):
        with pytest.raises(BadRequest):
            ccn._validate_address_mode(bad_mode)
    assert ccn._validate_actor_user_id("   ") is None
    assert ccn._validate_actor_user_id("user-1") == "user-1"
    for bad_actor in (123, "u" * 129, "u\x001"):
        with pytest.raises(BadRequest):
            ccn._validate_actor_user_id(bad_actor)
    assert ccn._validate_idempotency_key("   ") is None
    with pytest.raises(BadRequest):
        ccn._validate_idempotency_key("k" * 129)


def test_control_formatters_and_reenqueue_helpers() -> None:
    assert ccn._is_truthy_query_flag(None, default=True) is True
    assert ccn._is_truthy_query_flag("yes") is True
    assert ccn._parse_int_arg("", name="limit", default=20, minimum=1, maximum=100) == 20
    with pytest.raises(BadRequest):
        ccn._parse_int_arg("abc", name="limit", default=20, minimum=1, maximum=100)
    with pytest.raises(BadRequest):
        ccn._parse_int_arg("999", name="limit", default=20, minimum=1, maximum=100)

    assert ccn._format_version_summary(None) is None
    job_dict = ccn._format_job_response(
        {
            "job_id": str(uuid.uuid4()),
            "network_id": 1500000001,
            "owner_client_id": "c1",
            "address_mode": "db_plus_csv",
            "status": "queued",
            "csv_sha256": "abc",
            "csv_bytes": 5,
            "diagnostics_json": json.dumps({"total_rows": 1, "items": []}),
            "progress_json": json.dumps({"phase": "queued"}),
        }
    )
    assert job_dict["progress"]["phase"] == "queued"
    net_dict = ccn._format_network_response(
        {
            "network_id": 1500000001,
            "owner_client_id": "c1",
            "display_name": "N",
            "aliases": json.dumps(["A"]),
            "address_mode": "db_plus_csv",
            "archived": False,
        },
        client_revision=1,
    )
    assert net_dict["aliases"] == ["A"]
    assert ccn._should_reenqueue_existing_job({"is_reenqueueable": True}) is True
    assert ccn._should_reenqueue_existing_job({"status": "queued"}) is True
    assert ccn._should_reenqueue_existing_job({"status": "published"}) is False
    for bad_ids in ([], [True], [100]):
        with pytest.raises(BadRequest):
            ccn._parse_authorize_network_ids(bad_ids)


@pytest.mark.asyncio
async def test_control_helpers_engine_enqueue_stream_and_staging(monkeypatch) -> None:
    monkeypatch.setattr(ccn, "db", type("_NoConnectDB", (), {"engine": object()})())
    assert await ccn._get_engine() is not None
    monkeypatch.setattr(ccn, "db", type("_EmptyDB", (), {"engine": None})())
    with pytest.raises(SanicException):
        await ccn._get_engine()

    assert await ccn._load_network_enrichment(object(), []) == ({}, {})

    class _EnrichConn:
        async def execute(self, stmt, _params=None):
            if "DISTINCT ON (network_id)" in str(stmt):
                return _FakeResult(
                    entries=[
                        {
                            "job_id": str(uuid.uuid4()),
                            "network_id": 1500000001,
                            "owner_client_id": "c1",
                            "address_mode": "db_plus_csv",
                            "status": "queued",
                            "csv_sha256": "h",
                            "csv_bytes": 4,
                        }
                    ]
                )
            return _FakeResult()

    _vers, latest = await ccn._load_network_enrichment(_EnrichConn(), [{"network_id": 1500000001}])
    assert 1500000001 in latest

    enqueued_calls: list[tuple[str, str]] = []

    class _FakePool:
        async def enqueue_job(self, fn_name, *_args, _job_id=None, **_kwargs):
            enqueued_calls.append((fn_name, str(_job_id)))

        async def aclose(self):
            return None

    async def fake_create_pool(*_args, **_kwargs):
        return _FakePool()

    monkeypatch.setattr(ccn, "create_pool", fake_create_pool)
    monkeypatch.setattr(ccn, "build_redis_settings", lambda: object())
    monkeypatch.setattr(ccn, "ensure_worker", lambda _cfg: (_ for _ in ()).throw(RuntimeError("worker warn")))
    await ccn._enqueue_custom_network_csv_job("jid-1", 1500000001, "c1", is_reenqueue=False)
    await ccn._enqueue_custom_network_csv_job("jid-1", 1500000001, "c1", is_reenqueue=True)
    assert enqueued_calls[0][1] == "custom_network_csv:jid-1"
    assert enqueued_calls[1][1].startswith("custom_network_csv:jid-1:retry:")


@pytest.mark.asyncio
async def test_control_stream_body_edge_cases(monkeypatch) -> None:
    class _ReadOnlyStream:
        def __init__(self, chunks: list[bytes]):
            self._chunks = chunks

        @property
        def request_max_size(self):
            return 0

        @request_max_size.setter
        def request_max_size(self, _val):
            raise AttributeError("read-only")

        def __aiter__(self):
            async def _gen():
                for chunk in self._chunks:
                    yield chunk

            return _gen()

    monkeypatch.setattr(ccn, "MAX_CUSTOM_NETWORK_UPLOAD_BYTES", 8)
    req_ok = type("_Req", (), {"stream": _ReadOnlyStream([b"", b"abc", b"def"])})()
    assert await ccn._read_bounded_upload_body(req_ok) == b"abcdef"
    req_big_stream = type("_Req", (), {"stream": _ReadOnlyStream([b"12345", b"67890"])})()
    with pytest.raises(PayloadTooLarge):
        await ccn._read_bounded_upload_body(req_big_stream)
    req_body_ok = type("_Req", (), {"stream": None, "body": b"1234"})()
    assert await ccn._read_bounded_upload_body(req_body_ok) == b"1234"
    req_body_big = type("_Req", (), {"stream": None, "body": b"123456789"})()
    with pytest.raises(PayloadTooLarge):
        await ccn._read_bounded_upload_body(req_body_big)


@pytest.mark.asyncio
async def test_control_staging_and_enqueue_error_paths(monkeypatch) -> None:
    class _ConflictConn:
        @asynccontextmanager
        async def begin_nested(self):
            yield self

        async def execute(self, stmt, params=None):
            if "INSERT INTO" in str(stmt):
                raise IntegrityError("INSERT", params, Exception("dup"))
            return _FakeResult()

    spec_no_key = ccn._ImportJobStageSpec(1500000001, "c1", "db_plus_csv", b"gz", "h", 2, None, None)
    with pytest.raises(IntegrityError):
        await ccn._stage_import_job_row(_ConflictConn(), spec_no_key)
    spec_with_key = ccn._ImportJobStageSpec(1500000001, "c1", "db_plus_csv", b"gz", "h", 2, "idem-1", None)
    with pytest.raises(IntegrityError):
        await ccn._stage_import_job_row(_ConflictConn(), spec_with_key)

    marked_queries: list[str] = []

    class _FailEngine:
        @asynccontextmanager
        async def begin(self):
            yield type("_Conn", (), {"execute": lambda _s, stmt, _p=None: _record_exec(marked_queries, str(stmt))})()

    async def fail_enqueue(*_args, **_kwargs):
        raise ConnectionError("redis down\x00")

    monkeypatch.setattr(ccn, "_enqueue_custom_network_csv_job", fail_enqueue)
    with pytest.raises(SanicException):
        await ccn._dispatch_upload_enqueue(_FailEngine(), str(uuid.uuid4()), 1500000001, "c1", is_newly_created=True)
    assert any("enqueue_failed" in sql for sql in marked_queries)
    marked_queries.clear()
    with pytest.raises(SanicException):
        await ccn._dispatch_upload_enqueue(_FailEngine(), str(uuid.uuid4()), 1500000001, "c1", is_newly_created=False)
    assert marked_queries == []


@pytest.mark.asyncio
async def test_control_enqueue_pool_close_failure_preserves_accepted_job(monkeypatch) -> None:
    marked_queries: list[str] = []
    enqueued_jobs: list[str] = []

    class _TrackingEngine:
        @asynccontextmanager
        async def begin(self):
            yield type("_Conn", (), {"execute": lambda _s, stmt, _p=None: _record_exec(marked_queries, str(stmt))})()

    class _CloseFailPool:
        def __init__(self, *, should_fail_enqueue: bool):
            self.should_fail_enqueue = should_fail_enqueue

        async def enqueue_job(self, _fn_name, job_id, *_args, **_kwargs):
            if self.should_fail_enqueue:
                raise ConnectionError("enqueue failed")
            enqueued_jobs.append(str(job_id))

        async def aclose(self):
            raise ConnectionError("redis close disconnect")

    monkeypatch.setattr(ccn, "build_redis_settings", lambda: object())
    monkeypatch.setattr(ccn, "ensure_worker", lambda _cfg: None)

    async def pool_close_only_fails(*_args, **_kwargs):
        return _CloseFailPool(should_fail_enqueue=False)

    monkeypatch.setattr(ccn, "create_pool", pool_close_only_fails)
    accepted_job_id = str(uuid.uuid4())
    await ccn._dispatch_upload_enqueue(_TrackingEngine(), accepted_job_id, 1500000001, "c1", is_newly_created=True)
    assert enqueued_jobs == [accepted_job_id]
    assert marked_queries == []

    async def pool_both_fail(*_args, **_kwargs):
        return _CloseFailPool(should_fail_enqueue=True)

    monkeypatch.setattr(ccn, "create_pool", pool_both_fail)
    with pytest.raises(SanicException):
        await ccn._dispatch_upload_enqueue(
            _TrackingEngine(), str(uuid.uuid4()), 1500000001, "c1", is_newly_created=True
        )
    assert any("enqueue_failed" in sql for sql in marked_queries)


async def _record_exec(sink: list[str], sql: str) -> _FakeResult:
    sink.append(sql)
    return _FakeResult()


class _EdgeConn:
    def __init__(self, state: dict[str, Any], now: dt.datetime):
        self.state = state
        self.now = now

    @asynccontextmanager
    async def begin_nested(self):
        yield self

    async def execute(self, stmt, _params=None):
        sql = str(stmt)
        self.state.setdefault("executed_sql", []).append(sql)
        if "INSERT INTO custom_networks.custom_network_client_state" in sql:
            return _FakeResult(entries=[{"revision": 4, "active_count": 1}])
        if "SELECT COUNT(*)::integer" in sql:
            return _FakeResult(scalar_value=self.state.get("active_count", 0))
        if "SELECT revision, active_count" in sql:
            return _FakeResult(entries=[{"revision": 3, "active_count": 1}])
        if "SELECT EXISTS (" in sql and "custom_network_version" in sql:
            return _FakeResult(scalar_value=self.state.get("has_prev_snapshot", False))
        if "SELECT EXISTS (" in sql and "custom_network " in sql:
            return _FakeResult(scalar_value=self.state.get("is_owner", False))
        if "FROM custom_networks.custom_network_import_job" in sql:
            return _FakeResult(entries=[])
        if "FROM custom_networks.custom_network_version" in sql:
            return _FakeResult(entries=[])
        if "FROM custom_networks.custom_network" in sql:
            net_row = self.state.get("network")
            return _FakeResult(entries=[dict(net_row)] if net_row else [])
        if "UPDATE custom_networks.custom_network" in sql:
            updated = dict(self.state["network"])
            updated["updated_at"] = self.now
            return _FakeResult(entries=[updated])
        return _FakeResult()


def _make_edge_app(monkeypatch, state: dict[str, Any]) -> Sanic:
    now = dt.datetime.now(dt.UTC)
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", _TOKEN)

    class _EdgeEngine:
        @asynccontextmanager
        async def begin(self):
            yield _EdgeConn(state, now)

        @asynccontextmanager
        async def connect(self):
            yield _EdgeConn(state, now)

    class _EdgeDB:
        engine = _EdgeEngine()

        async def connect(self):
            return None

    async def noop_publish(*_args):
        return None

    monkeypatch.setattr(ccn, "db", _EdgeDB())
    monkeypatch.setattr(ccn, "publish_client_custom_network_revision", noop_publish)
    app = Sanic(f"test_ctrl_cov_{uuid.uuid4().hex[:8]}")
    bp = Blueprint(f"ctrl_cov_{uuid.uuid4().hex[:8]}", url_prefix="/control/v1")
    ccn.register_custom_network_routes(bp)
    app.blueprint(bp)
    return app


def _sample_active_net() -> dict[str, Any]:
    now = dt.datetime.now(dt.UTC)
    return {
        "network_id": 1500000001,
        "owner_client_id": "c1",
        "display_name": "Net 1",
        "aliases": ["A"],
        "address_mode": "db_plus_csv",
        "active_version": 2,
        "previous_version": 1,
        "previous_address_mode": "db_plus_csv",
        "archived": False,
        "created_at": now,
        "updated_at": now,
    }


def test_control_routes_list_get_patch_and_quota_edges(monkeypatch) -> None:
    now = dt.datetime.now(dt.UTC)
    base_net = {
        "network_id": 1500000001,
        "owner_client_id": "c1",
        "display_name": "Net 1",
        "aliases": ["A"],
        "address_mode": "db_plus_csv",
        "active_version": 2,
        "previous_version": 1,
        "previous_address_mode": "db_plus_csv",
        "archived": False,
        "created_at": now,
        "updated_at": now,
    }
    state: dict[str, Any] = {"active_count": ccn.MAX_CUSTOM_NETWORKS_PER_CLIENT, "network": base_net}
    app = _make_edge_app(monkeypatch, state)

    _, quota_resp = app.test_client.post(
        "/control/v1/custom-networks", headers=_auth_headers(), json={"client_id": "c1", "display_name": "Over"}
    )
    assert quota_resp.status == 409

    state["executed_sql"] = []
    _, list_resp = app.test_client.get("/control/v1/custom-networks?client_id=c1", headers=_auth_headers())
    assert list_resp.status == 200 and len(list_resp.json["items"]) == 1
    assert state["executed_sql"][0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
    state["executed_sql"] = []
    _, get_resp = app.test_client.get("/control/v1/custom-networks/1500000001?client_id=c1", headers=_auth_headers())
    assert get_resp.status == 200
    assert state["executed_sql"][0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"

    _, patch_aliases = app.test_client.patch(
        "/control/v1/custom-networks/1500000001", headers=_auth_headers(), json={"client_id": "c1", "aliases": ["B"]}
    )
    assert patch_aliases.status == 200
    _, patch_empty = app.test_client.patch(
        "/control/v1/custom-networks/1500000001", headers=_auth_headers(), json={"client_id": "c1"}
    )
    assert patch_empty.status == 400
    _, patch_oor = app.test_client.patch(
        "/control/v1/custom-networks/5", headers=_auth_headers(), json={"client_id": "c1", "display_name": "X"}
    )
    assert patch_oor.status == 404

    state["network"] = None
    _, patch_missing = app.test_client.patch(
        "/control/v1/custom-networks/1500000001", headers=_auth_headers(), json={"client_id": "c1", "display_name": "X"}
    )
    assert patch_missing.status == 404
    state["network"] = {**base_net, "archived": True}
    _, patch_archived = app.test_client.patch(
        "/control/v1/custom-networks/1500000001", headers=_auth_headers(), json={"client_id": "c1", "display_name": "X"}
    )
    assert patch_archived.status == 409


def test_control_routes_upload_and_import_edges(monkeypatch) -> None:
    active_net = _sample_active_net()
    state: dict[str, Any] = {"network": active_net, "is_owner": False}
    app = _make_edge_app(monkeypatch, state)
    csv_hdr = _auth_headers(**{"Content-Type": "text/csv"})

    _, resp_ct = app.test_client.post(
        "/control/v1/custom-networks/1500000001/imports?client_id=c1",
        headers=_auth_headers(**{"Content-Type": "application/json"}),
        data=b"x",
    )
    assert resp_ct.status == 400
    assert (
        app.test_client.post("/control/v1/custom-networks/1500000001/imports?client_id=c1", headers=csv_hdr, data=b"")[
            1
        ].status
        == 400
    )
    assert (
        app.test_client.post("/control/v1/custom-networks/7/imports?client_id=c1", headers=csv_hdr, data=b"NPI\n")[
            1
        ].status
        == 404
    )
    for bad_path in (
        "/control/v1/custom-networks/7/imports?client_id=c1",
        "/control/v1/custom-networks/1500000001/imports?client_id=c1",
        f"/control/v1/custom-networks/7/imports/{uuid.uuid4()}?client_id=c1",
        "/control/v1/custom-networks/1500000001/imports/not-a-uuid?client_id=c1",
        f"/control/v1/custom-networks/1500000001/imports/{uuid.uuid4()}?client_id=c1",
    ):
        assert app.test_client.get(bad_path, headers=_auth_headers())[1].status == 404

    state["network"] = None
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/imports?client_id=c1", headers=csv_hdr, data=b"NPI\n"
        )[1].status
        == 404
    )
    state["network"] = {**active_net, "archived": True}
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/imports?client_id=c1", headers=csv_hdr, data=b"NPI\n"
        )[1].status
        == 409
    )


def test_control_routes_rollback_and_archive_edges(monkeypatch) -> None:
    now = dt.datetime.now(dt.UTC)
    active_net = {
        "network_id": 1500000001,
        "owner_client_id": "c1",
        "display_name": "Net 1",
        "aliases": [],
        "address_mode": "db_plus_csv",
        "active_version": 2,
        "previous_version": 1,
        "previous_address_mode": "db_plus_csv",
        "archived": False,
        "created_at": now,
        "updated_at": now,
    }
    state: dict[str, Any] = {"network": active_net, "has_prev_snapshot": False}
    app = _make_edge_app(monkeypatch, state)

    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/rollback", headers=_auth_headers(), json={"client_id": "c1"}
        )[1].status
        == 409
    )
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/7/rollback", headers=_auth_headers(), json={"client_id": "c1"}
        )[1].status
        == 404
    )
    assert (
        app.test_client.delete("/control/v1/custom-networks/7?client_id=c1", headers=_auth_headers())[1].status == 404
    )

    state["network"] = None
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/rollback", headers=_auth_headers(), json={"client_id": "c1"}
        )[1].status
        == 404
    )
    assert (
        app.test_client.delete("/control/v1/custom-networks/1500000001?client_id=c1", headers=_auth_headers())[1].status
        == 404
    )

    state["network"] = {**active_net, "archived": True}
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/rollback", headers=_auth_headers(), json={"client_id": "c1"}
        )[1].status
        == 409
    )
    assert (
        app.test_client.post(
            "/control/v1/custom-networks/1500000001/archive", headers=_auth_headers(), json={"client_id": "c1"}
        )[1].status
        == 200
    )


@pytest.mark.asyncio
async def test_queued_job_worker_recovery(monkeypatch) -> None:
    from api import custom_network_worker_recovery as recovery

    now = dt.datetime.now(dt.UTC)
    stale_naive = (now - dt.timedelta(seconds=10)).replace(tzinfo=None)
    fresh = now - dt.timedelta(seconds=1)
    assert recovery.is_stale_queued_import_job({"status": "running", "updated_at": stale_naive}, now_utc=now) is False
    assert recovery.is_stale_queued_import_job({"status": "queued", "updated_at": "bad"}, now_utc=now) is False
    assert recovery.is_stale_queued_import_job({"status": "queued", "updated_at": fresh}, now_utc=now) is False
    assert recovery.is_stale_queued_import_job({"status": "queued", "created_at": stale_naive}, now_utc=now) is True

    calls: list[dict[str, Any]] = []
    clock = {"t": 100.0}
    monkeypatch.setattr(recovery.time, "monotonic", lambda: clock["t"])
    monkeypatch.setitem(recovery._ensure_cooldown_state, "last_monotonic", 0.0)

    await recovery.maybe_ensure_worker_for_queued_jobs([{"status": "queued", "updated_at": fresh}], calls.append)
    assert calls == []

    stale_job = {"status": "queued", "updated_at": now - dt.timedelta(seconds=12)}
    await recovery.maybe_ensure_worker_for_queued_jobs([stale_job], calls.append)
    assert calls == [{"importer": "custom-network-csv", "queue": "arq:CustomNetworkCSV"}]

    clock["t"] = 102.0
    await recovery.maybe_ensure_worker_for_queued_jobs([stale_job], calls.append)
    assert len(calls) == 1

    clock["t"] = 110.0

    def _boom(_payload: dict[str, Any]) -> None:
        raise RuntimeError("k8s unavailable")

    await recovery.maybe_ensure_worker_for_queued_jobs([stale_job], _boom)
