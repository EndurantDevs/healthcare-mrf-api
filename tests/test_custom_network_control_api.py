# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for all /control/v1/custom-networks Control API routes."""

from __future__ import annotations

import datetime as dt
import gzip
import json
import uuid
from contextlib import asynccontextmanager
from typing import Any

from sanic import Blueprint, Sanic
from sqlalchemy.exc import IntegrityError

from api import control_custom_networks as ccn
from process.custom_network_csv_parser import parse_custom_network_csv
from process.custom_network_schema import (
    CUSTOM_NETWORK_ID_MIN,
    MAX_CUSTOM_NETWORK_UPLOAD_BYTES,
)

_TEST_TOKEN = "unit-control-credential-xyz"


class _FakeRow:
    def __init__(self, fields_by_name: dict[str, Any]):
        self._mapping = dict(fields_by_name)
        self._tuple = tuple(fields_by_name.values())

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._tuple[key]
        return self._mapping[key]


class _FakeResult:
    def __init__(self, *, scalar_value: Any = None, entries: list[dict[str, Any]] | None = None):
        self._scalar = scalar_value
        self._entries = [_FakeRow(entry) for entry in (entries or [])]

    def scalar(self):
        return self._scalar

    def first(self):
        return self._entries[0] if self._entries else None

    def all(self):
        return list(self._entries)


class _InMemoryCustomNetworkStore:
    def __init__(self) -> None:
        self.next_id = CUSTOM_NETWORK_ID_MIN
        self.networks: dict[int, dict[str, Any]] = {}
        self.versions: dict[tuple[int, int], dict[str, Any]] = {}
        self.jobs: dict[str, dict[str, Any]] = {}
        self.client_state: dict[str, dict[str, int]] = {}
        self.enqueued: list[tuple[str, int, str]] = []
        self.reenqueued: list[tuple[str, int, str]] = []
        self.savepoints: int = 0
        self.fail_next_insert_with_conflict: bool = False
        self.redis_updates: list[tuple[str, int, int]] = []
        self.executed_sql: list[tuple[str, dict[str, Any]]] = []

    def bump_client_state(self, client_id: str) -> dict[str, int]:
        active = sum(1 for net in self.networks.values() if net["owner_client_id"] == client_id and not net["archived"])
        cur = self.client_state.get(client_id)
        rev = 1 if cur is None else cur["revision"] + 1
        self.client_state[client_id] = {"revision": rev, "active_count": active}
        return self.client_state[client_id]


class _FakeConn:
    def __init__(self, store: _InMemoryCustomNetworkStore):
        self.store = store

    def _query_authorize_rows(self, params: dict[str, Any]) -> _FakeResult:
        cid = params["client_id"]
        entries = []
        for nid in sorted(set(params["net_ids"])):
            net = self.store.networks.get(nid)
            if net and net["owner_client_id"] == cid and not net["archived"]:
                ver = self.store.versions.get((nid, net["active_version"])) if net["active_version"] else None
                entries.append(
                    {
                        "network_id": nid,
                        "owner_client_id": net["owner_client_id"],
                        "display_name": net["display_name"],
                        "address_mode": net["address_mode"],
                        "active_version": net["active_version"],
                        "archived": net["archived"],
                        "member_count": ver["member_count"] if ver else 0,
                        "location_count": ver["location_count"] if ver else 0,
                    }
                )
        return _FakeResult(entries=entries)

    def _insert_fake_network(self, params: dict[str, Any], now: dt.datetime) -> _FakeResult:
        nid = self.store.next_id
        self.store.next_id += 1
        rec = {
            "network_id": nid,
            "owner_client_id": params["owner_client_id"],
            "display_name": params["display_name"],
            "aliases": json.loads(params["aliases"]),
            "address_mode": params["address_mode"],
            "active_version": None,
            "previous_version": None,
            "previous_address_mode": None,
            "archived": False,
            "created_at": now,
            "updated_at": now,
        }
        self.store.networks[nid] = rec
        return _FakeResult(entries=[rec])

    def _handle_network_table_sql(self, sql: str, params: dict[str, Any], now: dt.datetime) -> _FakeResult | None:
        if "SELECT COUNT(*)::integer" in sql and "FROM custom_networks.custom_network" in sql:
            cnt = sum(
                1
                for net in self.store.networks.values()
                if net["owner_client_id"] == params["client_id"] and not net["archived"]
            )
            return _FakeResult(scalar_value=cnt)
        if "INSERT INTO custom_networks.custom_network (" in sql:
            return self._insert_fake_network(params, now)
        if "FROM custom_networks.custom_network AS n" in sql and "ANY(CAST(:net_ids" in sql:
            return self._query_authorize_rows(params)
        if "SELECT network_id, active_version, address_mode, display_name" in sql:
            cid = params["client_id"]
            entries = [
                {
                    "network_id": net["network_id"],
                    "active_version": net["active_version"],
                    "address_mode": net["address_mode"],
                    "display_name": net["display_name"],
                }
                for net in sorted(self.store.networks.values(), key=lambda entry: entry["network_id"])
                if net["owner_client_id"] == cid and not net["archived"]
            ]
            return _FakeResult(entries=entries)
        if "SELECT EXISTS (" in sql and "FROM custom_networks.custom_network " in sql:
            net = self.store.networks.get(params["network_id"])
            return _FakeResult(scalar_value=bool(net and net["owner_client_id"] == params["client_id"]))
        if "FROM custom_networks.custom_network" in sql and "WHERE network_id = :network_id" in sql:
            net = self.store.networks.get(params["network_id"])
            if net and net["owner_client_id"] == params["client_id"]:
                return _FakeResult(entries=[dict(net)])
            return _FakeResult(entries=[])
        if "FROM custom_networks.custom_network" in sql and "WHERE owner_client_id = :client_id" in sql:
            cid = params["client_id"]
            is_active_only = "AND NOT archived" in sql
            entries = [
                dict(net)
                for net in sorted(self.store.networks.values(), key=lambda entry: entry["network_id"])
                if net["owner_client_id"] == cid and (not is_active_only or not net["archived"])
            ]
            return _FakeResult(entries=entries)
        if "UPDATE custom_networks.custom_network\n" in sql:
            return self._apply_network_update(sql, params, now)
        return None

    def _apply_network_update(self, sql: str, params: dict[str, Any], now: dt.datetime) -> _FakeResult:
        net = self.store.networks[params["network_id"]]
        if "display_name = :display_name" in sql:
            net["display_name"] = params["display_name"]
        if "aliases = CAST(:aliases AS jsonb)" in sql:
            net["aliases"] = json.loads(params["aliases"])
        if "address_mode = :address_mode" in sql:
            net["address_mode"] = params["address_mode"]
        if "active_version = :new_active" in sql:
            net["active_version"] = params["new_active"]
            net["previous_version"] = params["new_prev"]
            net["address_mode"] = params["new_mode"]
            net["previous_address_mode"] = params["new_prev_mode"]
        if "archived = true" in sql:
            net["archived"] = True
        net["updated_at"] = now
        return _FakeResult(entries=[dict(net)])

    def _insert_job_row(self, params: dict[str, Any], now: dt.datetime) -> _FakeResult:
        """Insert a staged custom-network import job row into the fake store."""
        if self.store.fail_next_insert_with_conflict:
            self.store.fail_next_insert_with_conflict = False
            raise IntegrityError("INSERT", params, Exception("duplicate key"))
        jid = params["job_id"]
        rec = {
            "job_id": jid,
            "network_id": params["network_id"],
            "owner_client_id": params["owner_client_id"],
            "address_mode": params["address_mode"],
            "status": "queued",
            "csv_gzip": params["csv_gzip"],
            "csv_sha256": params["csv_sha256"],
            "csv_bytes": params["csv_bytes"],
            "idempotency_key": params["idempotency_key"],
            "lease_expires_at": None,
            "result_version": None,
            "error_code": None,
            "error_message": None,
            "progress_json": json.loads(params["progress_json"]),
            "diagnostics_json": json.loads(params["diagnostics_json"]),
            "created_at": now,
            "updated_at": now,
        }
        self.store.jobs[jid] = rec
        return _FakeResult(entries=[dict(rec)])

    def _handle_job_table_sql(self, sql: str, params: dict[str, Any], now: dt.datetime) -> _FakeResult | None:
        """Handle SQL queries targeting custom_networks.custom_network_import_job."""
        if "INSERT INTO custom_networks.custom_network_import_job" in sql:
            return self._insert_job_row(params, now)
        if "FROM custom_networks.custom_network_import_job AS j" in sql:
            job = self.store.jobs.get(params["job_id"])
            net = self.store.networks.get(params["network_id"])
            is_owner = (
                job is not None
                and net is not None
                and job["network_id"] == params["network_id"]
                and job["owner_client_id"] == params["client_id"]
                and net["owner_client_id"] == params["client_id"]
            )
            return _FakeResult(entries=[dict(job)] if is_owner and job is not None else [])
        if "FROM custom_networks.custom_network_import_job" not in sql:
            return None
        if "AND idempotency_key = :idempotency_key" in sql:
            matches = [
                dict(job)
                for job in self.store.jobs.values()
                if job["network_id"] == params["network_id"] and job.get("idempotency_key") == params["idempotency_key"]
            ]
            return _FakeResult(entries=matches[:1])
        ordered_jobs = sorted(self.store.jobs.values(), key=lambda entry: entry["created_at"], reverse=True)
        if "DISTINCT ON (network_id)" in sql:
            ids = set(params["net_ids"])
            latest_by_net: dict[int, dict[str, Any]] = {}
            for job in ordered_jobs:
                if job["network_id"] in ids and job["network_id"] not in latest_by_net:
                    latest_by_net[job["network_id"]] = dict(job)
            return _FakeResult(entries=list(latest_by_net.values()))
        entries = [
            dict(job)
            for job in ordered_jobs
            if job["network_id"] == params["network_id"] and job["owner_client_id"] == params["client_id"]
        ][: params.get("limit", 20)]
        return _FakeResult(entries=entries)

    def _dispatch_control_sql(self, sql: str, params: dict[str, Any]) -> _FakeResult:
        now = dt.datetime.now(dt.UTC)
        if "pg_advisory_xact_lock" in sql or "UPDATE custom_networks.custom_network_version" in sql:
            return _FakeResult()
        if "SELECT revision, active_count" in sql and "custom_network_client_state" in sql:
            state = self.store.client_state.get(params["owner_client_id"])
            return _FakeResult(entries=[state] if state else [])
        if "INSERT INTO custom_networks.custom_network_client_state" in sql:
            return _FakeResult(entries=[self.store.bump_client_state(params["owner_client_id"])])
        if "SELECT EXISTS (" in sql and "FROM custom_networks.custom_network_version" in sql:
            has_version = (params["network_id"], params["version"]) in self.store.versions
            return _FakeResult(scalar_value=has_version)
        if "FROM custom_networks.custom_network_version\n" in sql and "ANY(CAST(:net_ids" in sql:
            ids = set(params["net_ids"])
            return _FakeResult(entries=[ver for (nid, _num), ver in self.store.versions.items() if nid in ids])
        job_res = self._handle_job_table_sql(sql, params, now)
        if job_res is not None:
            return job_res
        net_res = self._handle_network_table_sql(sql, params, now)
        if net_res is not None:
            return net_res
        return _FakeResult()

    @asynccontextmanager
    async def begin_nested(self):
        self.store.savepoints += 1
        yield self

    async def execute(self, stmt, params=None):
        sql = str(stmt)
        bound = dict(params or {})
        self.store.executed_sql.append((sql, bound))
        return self._dispatch_control_sql(sql, bound)


class _FakeEngine:
    def __init__(self, store: _InMemoryCustomNetworkStore):
        self.store = store

    @asynccontextmanager
    async def begin(self):
        yield _FakeConn(self.store)

    @asynccontextmanager
    async def connect(self):
        yield _FakeConn(self.store)


class _FakeDB:
    def __init__(self, store: _InMemoryCustomNetworkStore):
        self.engine = _FakeEngine(store)

    async def connect(self):
        return None


def _build_test_app(monkeypatch) -> tuple[Sanic, _InMemoryCustomNetworkStore]:
    store = _InMemoryCustomNetworkStore()
    monkeypatch.setenv("HLTHPRT_CONTROL_API_TOKEN", _TEST_TOKEN)
    monkeypatch.setattr(ccn, "db", _FakeDB(store))

    async def record_redis_publish(client_id: str, rev: int, active_count: int) -> None:
        store.redis_updates.append((client_id, rev, active_count))

    async def record_enqueue(job_id: str, network_id: int, client_id: str, *, is_reenqueue: bool = False) -> None:
        if is_reenqueue:
            store.reenqueued.append((job_id, network_id, client_id))
        else:
            store.enqueued.append((job_id, network_id, client_id))

    monkeypatch.setattr(ccn, "publish_client_custom_network_revision", record_redis_publish)
    monkeypatch.setattr(ccn, "_enqueue_custom_network_csv_job", record_enqueue)

    app = Sanic(f"test_custom_networks_{uuid.uuid4().hex[:8]}")
    bp = Blueprint(f"ctrl_{uuid.uuid4().hex[:8]}", url_prefix="/control/v1")
    ccn.register_custom_network_routes(bp)
    app.blueprint(bp)
    return app, store


def _auth_headers(**extra: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {_TEST_TOKEN}", **extra}


def _seed_two_versions(store: _InMemoryCustomNetworkStore, nid: int) -> None:
    now = dt.datetime.now(dt.UTC)
    store.networks[nid]["active_version"] = 2
    store.networks[nid]["previous_version"] = 1
    store.networks[nid]["address_mode"] = "csv_only"
    store.networks[nid]["previous_address_mode"] = "db_plus_csv"
    for ver, mode in ((1, "db_plus_csv"), (2, "csv_only")):
        store.versions[(nid, ver)] = {
            "network_id": nid,
            "version": ver,
            "roster_sha256": f"r{ver}",
            "address_keys_sha256": f"a{ver}",
            "content_sha256": f"c{ver}",
            "address_mode_at_build": mode,
            "total_rows": 10,
            "valid_rows": 10,
            "invalid_rows": 0,
            "unknown_npi_count": 0,
            "member_count": 10,
            "type1_count": 0,
            "type2_count": 10,
            "location_count": 8,
            "geocoded_archive_count": 6,
            "geocoded_openaddresses_count": 2,
            "reused_coord_count": 0,
            "skipped_po_box_count": 0,
            "ungeocoded_count": 0,
            "actor_user_id": None,
            "created_at": now,
        }


def test_control_api_auth_and_example_csv(monkeypatch) -> None:
    app, _store = _build_test_app(monkeypatch)
    _, unauth = app.test_client.get("/control/v1/custom-networks/example.csv")
    assert unauth.status == 403

    _, resp = app.test_client.get("/control/v1/custom-networks/example.csv", headers=_auth_headers())
    assert resp.status == 200
    assert resp.headers["Cache-Control"] == "private, no-store"
    assert "text/csv" in resp.headers["Content-Type"]
    parsed = parse_custom_network_csv(resp.body)
    assert parsed.invalid_rows == 0
    assert len(parsed.members) >= 3


def test_control_api_create_authorize_and_client_state(monkeypatch) -> None:
    """Verify custom network creation, ownership authorization, and client-state reads."""
    app, store = _build_test_app(monkeypatch)
    _, create_resp = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Preferred Clinics", "aliases": ["Preferred"]},
    )
    assert create_resp.status == 201 and create_resp.headers["Cache-Control"] == "private, no-store"
    nid = create_resp.json["network_id"]
    assert nid == CUSTOM_NETWORK_ID_MIN and create_resp.json["status"] == "empty"
    assert store.redis_updates[-1] == ("client-alpha", 1, 1)

    store.executed_sql.clear()
    _, auth_ok = app.test_client.post(
        "/control/v1/custom-networks/authorize",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "network_ids": [nid]},
    )
    assert auth_ok.status == 200 and auth_ok.json["networks"][0]["active_version"] == 0
    assert store.executed_sql[0][0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"

    _, auth_foreign = app.test_client.post(
        "/control/v1/custom-networks/authorize",
        headers=_auth_headers(),
        json={"client_id": "client-beta", "network_ids": [nid]},
    )
    assert auth_foreign.status == 404 and auth_foreign.json == {"error": "custom_network_not_found"}

    _, auth_bad_range = app.test_client.post(
        "/control/v1/custom-networks/authorize",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "network_ids": [42]},
    )
    assert auth_bad_range.status == 400

    store.executed_sql.clear()
    _, state_resp = app.test_client.get(
        "/control/v1/custom-networks/client-state?client_id=client-alpha", headers=_auth_headers()
    )
    assert state_resp.status == 200 and state_resp.json["active_count"] == 1
    assert store.executed_sql[0][0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"


def test_control_api_tenant_not_found_and_patch(monkeypatch) -> None:
    """Verify cross-tenant 404 isolation and metadata/address_mode patching."""
    app, store = _build_test_app(monkeypatch)
    _, create_resp = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Preferred Clinics"},
    )
    nid = create_resp.json["network_id"]
    for bad_path in (
        f"/control/v1/custom-networks/{nid}?client_id=client-beta",
        "/control/v1/custom-networks/42?client_id=client-alpha",
    ):
        _, nf_resp = app.test_client.get(bad_path, headers=_auth_headers())
        assert nf_resp.status == 404 and nf_resp.json == {"error": "custom_network_not_found"}
        assert nf_resp.headers["Cache-Control"] == "private, no-store"

    store.executed_sql.clear()
    _, patch_resp = app.test_client.patch(
        f"/control/v1/custom-networks/{nid}",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Updated Clinics", "address_mode": "csv_only"},
    )
    assert patch_resp.status == 200 and patch_resp.json["address_mode"] == "csv_only"
    assert store.redis_updates[-1] == ("client-alpha", 2, 1)
    lock_idx = next(
        idx
        for idx, (sql, bound) in enumerate(store.executed_sql)
        if "pg_advisory_xact_lock" in sql and bound.get("lock_key") == "custom-network-client:v1:client-alpha"
    )
    upsert_idx = next(
        idx
        for idx, (sql, _bound) in enumerate(store.executed_sql)
        if "INSERT INTO custom_networks.custom_network_client_state" in sql
    )
    assert lock_idx < upsert_idx


def test_control_api_imports_idempotency_and_gzip(monkeypatch) -> None:
    """Verify CSV upload idempotency deduplication and gzip upload staging."""
    app, store = _build_test_app(monkeypatch)
    _, created = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Upload Net"},
    )
    nid = created.json["network_id"]
    csv_body = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"

    _, up1 = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "text/csv", "Idempotency-Key": "upload-1"}),
        data=csv_body,
    )
    assert up1.status == 202
    job_id = up1.json["job_id"]
    assert len(store.enqueued) == 1

    store.jobs[job_id]["status"] = "running"
    store.jobs[job_id]["lease_expires_at"] = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=10)
    _, up_dup = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "text/csv", "Idempotency-Key": "upload-1"}),
        data=csv_body,
    )
    assert up_dup.status == 202 and up_dup.json["job_id"] == job_id
    assert len(store.enqueued) == 1 and store.reenqueued == []

    _, up_gz = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "application/gzip"}),
        data=gzip.compress(csv_body),
    )
    assert up_gz.status == 202 and len(store.enqueued) == 2


def test_control_api_import_job_diagnostics_pagination(monkeypatch) -> None:
    """Verify paginated import job diagnostics and job listing."""
    app, store = _build_test_app(monkeypatch)
    _, created = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Diag Net"},
    )
    nid = created.json["network_id"]
    csv_body = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    _, up1 = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "text/csv"}),
        data=csv_body,
    )
    job_id = up1.json["job_id"]
    store.jobs[job_id]["diagnostics_json"] = {
        "total_rows": 5,
        "valid_rows": 2,
        "invalid_rows": 3,
        "items": [
            {"row": idx, "severity": "error", "code": "invalid_npi_format", "message": "bad"} for idx in range(1, 4)
        ],
    }
    _, job_page = app.test_client.get(
        f"/control/v1/custom-networks/{nid}/imports/{job_id}?client_id=client-alpha&diag_offset=1&diag_limit=1",
        headers=_auth_headers(),
    )
    assert job_page.status == 200
    assert job_page.json["diagnostics_page"] == {
        "items": [{"row": 2, "severity": "error", "code": "invalid_npi_format", "message": "bad"}],
        "total": 3,
        "offset": 1,
        "limit": 1,
        "has_more": True,
    }
    _, list_jobs = app.test_client.get(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha&limit=10", headers=_auth_headers()
    )
    assert list_jobs.status == 200 and len(list_jobs.json["items"]) == 1


def test_control_api_rollback_and_archive(monkeypatch) -> None:
    app, store = _build_test_app(monkeypatch)
    _, created = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Rollback Net"},
    )
    nid = created.json["network_id"]

    _, rb_409 = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/rollback",
        headers=_auth_headers(),
        json={"client_id": "client-alpha"},
    )
    assert rb_409.status == 409

    _seed_two_versions(store, nid)
    _, rb_ok = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/rollback",
        headers=_auth_headers(),
        json={"client_id": "client-alpha"},
    )
    assert rb_ok.status == 200
    assert rb_ok.json["active_version"] == 1
    assert rb_ok.json["previous_version"] == 2
    assert rb_ok.json["address_mode"] == "db_plus_csv"
    assert store.redis_updates[-1] == ("client-alpha", 2, 1)

    store.executed_sql.clear()
    _, del_resp = app.test_client.delete(
        f"/control/v1/custom-networks/{nid}?client_id=client-alpha", headers=_auth_headers()
    )
    assert del_resp.status == 200
    assert del_resp.json["archived"] is True
    assert store.redis_updates[-1] == ("client-alpha", 3, 0)
    archive_lock_idx = next(
        idx
        for idx, (sql, bound) in enumerate(store.executed_sql)
        if "pg_advisory_xact_lock" in sql and bound.get("lock_key") == "custom-network-client:v1:client-alpha"
    )
    archive_upsert_idx = next(
        idx
        for idx, (sql, _bound) in enumerate(store.executed_sql)
        if "INSERT INTO custom_networks.custom_network_client_state" in sql
    )
    assert archive_lock_idx < archive_upsert_idx

    _, auth_after = app.test_client.post(
        "/control/v1/custom-networks/authorize",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "network_ids": [nid]},
    )
    assert auth_after.status == 404


def test_control_api_upload_rejects_oversized_body(monkeypatch) -> None:
    app, _store = _build_test_app(monkeypatch)
    _, create_resp = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Size Limit Test"},
    )
    nid = create_resp.json["network_id"]
    monkeypatch.setattr(ccn, "MAX_CUSTOM_NETWORK_UPLOAD_BYTES", 32)
    _, over_resp = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "text/csv"}),
        data=b"x" * 64,
    )
    assert over_resp.status == 413
    assert MAX_CUSTOM_NETWORK_UPLOAD_BYTES == 32 * 1024 * 1024


def test_control_api_rejects_control_chars_in_metadata(monkeypatch) -> None:
    app, _store = _build_test_app(monkeypatch)
    for bad_name in ("Bad\nName", "Bad\rName", "Bad\tName", "Bad\x7fName"):
        _, bad_resp = app.test_client.post(
            "/control/v1/custom-networks",
            headers=_auth_headers(),
            json={"client_id": "client-alpha", "display_name": bad_name},
        )
        assert bad_resp.status == 400
    _, bad_alias = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Clean Name", "aliases": ["Ok", "Line\nBreak"]},
    )
    assert bad_alias.status == 400


def test_control_api_idempotent_reenqueue_and_savepoint_recovery(monkeypatch) -> None:
    app, store = _build_test_app(monkeypatch)
    _, created = app.test_client.post(
        "/control/v1/custom-networks",
        headers=_auth_headers(),
        json={"client_id": "client-alpha", "display_name": "Race Net"},
    )
    nid = created.json["network_id"]
    existing_id = str(uuid.uuid4())
    now = dt.datetime.now(dt.UTC)
    store.fail_next_insert_with_conflict = True
    orig_find = ccn._find_existing_idempotent_job
    find_calls = {"count": 0}

    async def race_find(conn, target_nid: int, idem_key: str):
        find_calls["count"] += 1
        if find_calls["count"] == 1:
            return {}
        store.jobs[existing_id] = {
            "job_id": existing_id,
            "network_id": target_nid,
            "owner_client_id": "client-alpha",
            "address_mode": "db_plus_csv",
            "status": "running",
            "csv_sha256": "h",
            "csv_bytes": 10,
            "idempotency_key": idem_key,
            "lease_expires_at": now - dt.timedelta(minutes=5),
            "result_version": None,
            "error_code": None,
            "error_message": None,
            "progress_json": {},
            "diagnostics_json": {},
            "created_at": now,
            "updated_at": now,
        }
        return await orig_find(conn, target_nid, idem_key)

    monkeypatch.setattr(ccn, "_find_existing_idempotent_job", race_find)
    _, raced = app.test_client.post(
        f"/control/v1/custom-networks/{nid}/imports?client_id=client-alpha",
        headers=_auth_headers(**{"Content-Type": "text/csv", "Idempotency-Key": "race-key"}),
        data=b"NPI\n1000000004\n",
    )
    assert raced.status == 202
    assert raced.json["job_id"] == existing_id
    assert store.savepoints == 1
    assert len(store.reenqueued) == 1
