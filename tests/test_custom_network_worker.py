# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the custom network async CSV worker, registration, and Redis cache publisher."""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import re
import uuid
from contextlib import asynccontextmanager
from typing import Any

import pytest

from api.control_imports import (
    _SINGLE_JOB_ADAPTERS,
    ALL_STATUS_IDEMPOTENCY_IMPORTERS,
    _importer_family,
    importer_registry,
)
from process.custom_network_cache import (
    _MONOTONIC_CLIENT_REV_LUA,
    _write_client_revision_sync,
    custom_network_client_rev_key,
    publish_client_custom_network_revision,
)
from process.custom_network_csv_parser import parse_custom_network_csv
from process.custom_network_csv_staging import copy_temp_rows
from process.custom_network_csv_worker import (
    process_custom_network_import_job,
    run_custom_network_csv_job,
)
from process.registry.catalog import WORKER_DEFS_BY_NAME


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


class _FakeWorkerConn:
    def __init__(self, state_by_key: dict[str, Any]):
        self.state_by_key = state_by_key

    async def copy_records_to_table(self, table_name, *, schema_name, columns, records):
        self.state_by_key["copies"].append((schema_name, table_name, tuple(columns), list(records)))

    def _select_network_response(self, sql: str) -> _FakeResult:
        net_meta = dict(self.state_by_key["network"])
        if "FOR SHARE" in sql:
            if "mutation_revision" in sql:
                if self.state_by_key.get("phase3_archived"):
                    net_meta["archived"] = True
                if self.state_by_key.get("phase3_mutated"):
                    net_meta["mutation_revision"] = int(net_meta["mutation_revision"]) + 1
                return _FakeResult(entries=[net_meta])
            return _FakeResult(
                entries=[
                    {
                        "active_version": net_meta["active_version"],
                        "previous_version": net_meta["previous_version"],
                        "archived": net_meta["archived"],
                    }
                ]
            )
        if "FOR UPDATE" in sql and "next_version_seq" not in sql and self.state_by_key.get("simulate_stale_conflict"):
            net_meta["mutation_revision"] = int(net_meta["mutation_revision"]) + 9
        return _FakeResult(entries=[net_meta])

    def _update_job_state(self, sql: str, params: dict[str, Any]) -> _FakeResult:
        job_meta = self.state_by_key["job"]
        if "AND lease_id = CAST(:lease_id AS uuid)" in sql and params.get("lease_id") != job_meta.get("lease_id"):
            return _FakeResult()
        if "SET status = 'running'" in sql:
            job_meta["status"] = "running"
            job_meta["lease_id"] = params.get("lease_id")
            job_meta["lease_expires_at"] = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=900)
            return _FakeResult()
        if "SET status = 'queued'" in sql:
            job_meta["status"] = "queued"
            job_meta["lease_id"] = None
            job_meta["lease_expires_at"] = None
            return _FakeResult()
        if "SET status = 'published'" in sql:
            job_meta["status"] = "published"
            job_meta["result_version"] = params.get("next_version")
            job_meta["csv_gzip"] = None
            return _FakeResult()
        if "SET status = 'noop_unchanged'" in sql:
            job_meta["status"] = "noop_unchanged"
            job_meta["result_version"] = params.get("active_version")
            job_meta["csv_gzip"] = None
            return _FakeResult()
        if "SET status = 'failed'" in sql:
            job_meta["status"] = "failed"
            job_meta["error_code"] = params.get("error_code")
            job_meta["error_message"] = params.get("error_message")
            job_meta["csv_gzip"] = None
        return _FakeResult()

    def _update_network_state(self, sql: str, params: dict[str, Any]) -> _FakeResult:
        net_meta = self.state_by_key["network"]
        if "SET next_version_seq = :next_version" in sql:
            net_meta["next_version_seq"] = params["next_version"]
        elif "SET previous_version = active_version" in sql:
            old_active = net_meta["active_version"]
            old_mode = net_meta["address_mode"]
            net_meta["previous_version"] = old_active
            net_meta["previous_address_mode"] = old_mode if old_active is not None else None
            net_meta["active_version"] = params["next_version"]
            net_meta["address_mode"] = params["job_address_mode"]
            net_meta["mutation_revision"] += 1
        return _FakeResult()

    def _select_stats_response(self, sql: str) -> _FakeResult | None:
        if "COUNT(*)::integer AS member_count" in sql:
            expected = self.state_by_key["expected_member_count"]
            return _FakeResult(
                entries=[
                    {
                        "member_count": expected,
                        "type1_count": 1,
                        "type2_count": max(0, expected - 1),
                        "unknown_npi_count": 0,
                    }
                ]
            )
        if "COUNT(*)::integer AS location_count" in sql:
            return _FakeResult(
                entries=[
                    {
                        "location_count": 1,
                        "geocoded_archive_count": 1,
                        "geocoded_openaddresses_count": 0,
                        "reused_coord_count": 0,
                    }
                ]
            )
        if "SELECT COUNT(*)::integer" in sql and "pg_temp.cn_loc_link_stage" in sql:
            return _FakeResult(scalar_value=0)
        return None

    def _dispatch_worker_sql(self, sql: str, params: dict[str, Any]) -> _FakeResult:
        if "pg_advisory_xact_lock" in sql:
            return _FakeResult()
        if "to_regclass(:rel)" in sql:
            return _FakeResult(scalar_value=True)
        if "SELECT EXISTS (" in sql and "custom_network_version" in sql:
            return _FakeResult(scalar_value=bool(self.state_by_key.get("committed_version_exists", False)))
        if "INSERT INTO custom_networks.custom_network_client_state" in sql:
            self.state_by_key["client_revision"] += 1
            return _FakeResult(
                entries=[
                    {
                        "revision": self.state_by_key["client_revision"],
                        "active_count": self.state_by_key["active_count"],
                    }
                ]
            )
        if "FROM custom_networks.custom_network_import_job" in sql and "FOR UPDATE" in sql:
            job_meta = self.state_by_key["job"]
            if "SELECT status, lease_id" in sql:
                if self.state_by_key.get("simulate_lease_lost"):
                    job_meta["lease_id"] = str(uuid.uuid4())
                return _FakeResult(entries=[{"status": job_meta["status"], "lease_id": job_meta["lease_id"]}])
            return _FakeResult(entries=[dict(job_meta)])
        if "FROM custom_networks.custom_network\n" in sql or "FROM custom_networks.custom_network " in sql:
            return self._select_network_response(sql)
        if "FROM custom_networks.custom_network_version" in sql:
            if "SELECT version" in sql and "deactivated_at <=" in sql:
                return _FakeResult(entries=[{"version": ver} for ver in self.state_by_key.get("expired_versions", [])])
            active_ver = self.state_by_key.get("active_version_row")
            return _FakeResult(entries=[dict(active_ver)] if active_ver else [])
        if "UPDATE custom_networks.custom_network_import_job" in sql:
            return self._update_job_state(sql, params)
        if "UPDATE custom_networks.custom_network\n" in sql or "UPDATE custom_networks.custom_network " in sql:
            return self._update_network_state(sql, params)
        if "SELECT EXISTS (" in sql and "NOT EXISTS (" in sql:
            return _FakeResult(scalar_value=False)
        return self._select_stats_response(sql) or _FakeResult()

    async def execute(self, stmt, params=None):
        sql = str(stmt)
        bound = dict(params or {})
        self.state_by_key["sql"].append((sql, bound))
        return self._dispatch_worker_sql(sql, bound)


class _FakeEngine:
    def __init__(self, state_by_key: dict[str, Any]):
        self.state_by_key = state_by_key

    @asynccontextmanager
    async def begin(self):
        yield _FakeWorkerConn(self.state_by_key)


def _make_worker_state(
    job_id: str,
    csv_bytes: bytes,
    *,
    active_version_row: dict[str, Any] | None = None,
    expected_member_count: int = 1,
    active_version: int = 2,
    previous_version: int | None = 1,
    mutation_revision: int = 4,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    state_by_key: dict[str, Any] = {
        "job": {
            "job_id": job_id,
            "network_id": 1500000001,
            "owner_client_id": "client-alpha",
            "address_mode": "db_plus_csv",
            "status": "queued",
            "csv_gzip": gzip.compress(csv_bytes),
            "csv_sha256": "abc",
            "csv_bytes": len(csv_bytes),
            "lease_id": None,
            "lease_expires_at": None,
            "result_version": None,
            "actor_user_id": "user-1",
        },
        "network": {
            "network_id": 1500000001,
            "owner_client_id": "client-alpha",
            "address_mode": "db_plus_csv",
            "active_version": active_version,
            "previous_version": previous_version,
            "previous_address_mode": "db_plus_csv" if previous_version is not None else None,
            "next_version_seq": active_version,
            "mutation_revision": mutation_revision,
            "archived": False,
        },
        "active_version_row": active_version_row
        or {"content_sha256": "old-digest", "address_mode_at_build": "db_plus_csv"},
        "client_revision": mutation_revision,
        "active_count": 1,
        "expected_member_count": expected_member_count,
        "copies": [],
        "sql": [],
    }
    if extra:
        state_by_key.update(extra)
    return state_by_key


def test_worker_and_control_import_registration() -> None:
    worker = WORKER_DEFS_BY_NAME["CustomNetworkCSV"]
    assert worker.queue_name == "arq:CustomNetworkCSV"
    assert worker.importers == ("custom-network-csv",)
    assert worker.burst is True
    assert worker.max_jobs == 4
    assert worker.job_timeout == 1800

    assert "custom-network-csv" in ALL_STATUS_IDEMPOTENCY_IMPORTERS
    assert _SINGLE_JOB_ADAPTERS["custom-network-csv"]["queue"] == "arq:CustomNetworkCSV"
    assert _importer_family("custom-network-csv") == "provider"
    entries_by_name = {entry["name"]: entry for entry in importer_registry()}
    assert "custom-network-csv" in entries_by_name
    assert entries_by_name["custom-network-csv"]["queue"] == "arq:CustomNetworkCSV"
    assert entries_by_name["custom-network-csv"]["family"] == "provider"


@pytest.mark.asyncio
async def test_worker_happy_path_copy_geocode_publish_redis_and_prune() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = (
        b"Entity,Business Name,Address,City,State,Zip,TIN,NPI,Notes\n"
        b"Summit,Summit Clinic,100 Main St,Austin,TX,78701,12-3456789,1000000004,Primary\n"
        b"Valley,Valley Mail,PO Box 10,Austin,TX,78701,,1000000012,PO Box only\n"
    )
    state_by_key = _make_worker_state(job_id, csv_bytes, expected_member_count=2, extra={"expired_versions": [1]})
    redis_calls: list[tuple[str, int, int]] = []

    async def record_redis_publish(client_id: str, rev: int, count: int) -> None:
        redis_calls.append((client_id, rev, count))

    outcome = await process_custom_network_import_job(
        job_id, db_handle=_FakeEngine(state_by_key), redis_publisher=record_redis_publish
    )
    assert outcome["status"] == "published"
    assert outcome["result_version"] == 3
    assert outcome["client_revision"] == 5
    assert state_by_key["job"]["csv_gzip"] is None
    assert state_by_key["network"]["active_version"] == 3
    assert state_by_key["network"]["previous_version"] == 2
    assert redis_calls == [("client-alpha", 5, 1)]
    assert [tbl for _schema, tbl, _cols, _recs in state_by_key["copies"]] == [
        "cn_member_stage",
        "cn_addr_stage",
        "cn_loc_link_stage",
    ]
    all_sql = "\n".join(sql for sql, _params in state_by_key["sql"])
    for expected_snippet in (
        "pg_catalog.has_table_privilege(to_regclass(:rel), 'SELECT')",
        "geo_source = 'carried_forward'",
        "address_archive_v2",
        "WHEN a3.lat IS NOT NULL AND a3.long IS NOT NULL THEN a3.lat",
        "WHERE a.premise_key IS NOT NULL",
        "geo_source = 'archive_v2_premise'",
        "openaddresses_geocode",
        "WHERE oa.address_key IS NOT NULL",
        "zip5_valid = true",
        "COALESCE(l.zip4, a.zip4)",
        "taxonomy_array",
        "all_int_codes",
        "clock_timestamp()",
        "eau.row_origin IN ('base', 'ptg_overlay')",
        "'csv_asserted_db'",
        "DELETE FROM custom_networks.custom_network_location",
    ):
        assert expected_snippet in all_sql
    lock_idx = next(
        idx
        for idx, (sql, bound) in enumerate(state_by_key["sql"])
        if "pg_advisory_xact_lock" in sql and bound.get("lock_key") == "custom-network-client:v1:client-alpha"
    )
    upsert_idx = next(
        idx
        for idx, (sql, _bound) in enumerate(state_by_key["sql"])
        if "INSERT INTO custom_networks.custom_network_client_state" in sql
    )
    assert lock_idx < upsert_idx


@pytest.mark.asyncio
async def test_worker_preserves_distinct_per_link_zip4_for_shared_address_key() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = (
        b"NPI,Address,City,State,Zip\n"
        b"1000000004,100 Main St,Austin,TX,78701\n"
        b"1000000012,100 Main St,Austin,TX,78701-1234\n"
        b"1000000020,100 Main St,Austin,TX,78701-5678\n"
    )
    state_by_key = _make_worker_state(job_id, csv_bytes, expected_member_count=3)

    async def noop_publish(_cid: str, _rev: int, _cnt: int) -> None:
        return None

    outcome = await process_custom_network_import_job(
        job_id, db_handle=_FakeEngine(state_by_key), redis_publisher=noop_publish
    )
    assert outcome["status"] == "published"
    copies_by_table = {tbl: (cols, recs) for _schema, tbl, cols, recs in state_by_key["copies"]}
    addr_cols, addr_recs = copies_by_table["cn_addr_stage"]
    link_cols, link_recs = copies_by_table["cn_loc_link_stage"]
    assert "zip4" not in addr_cols
    assert len(addr_recs) == 1
    assert link_cols == ("npi", "address_key", "location_key", "location_id", "zip4")
    zip4_by_npi = {rec[0]: rec[4] for rec in link_recs}
    assert zip4_by_npi == {1000000004: None, 1000000012: "1234", 1000000020: "5678"}
    assert len({rec[1] for rec in link_recs}) == 1
    assert any("COALESCE(l.zip4, a.zip4)" in sql for sql, _params in state_by_key["sql"])


@pytest.mark.asyncio
async def test_worker_short_circuits_noop_unchanged() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    parsed = parse_custom_network_csv(csv_bytes)
    state_by_key = _make_worker_state(
        job_id,
        csv_bytes,
        active_version_row={
            "content_sha256": parsed.content_sha256,
            "address_mode_at_build": "db_plus_csv",
            "member_count": 1,
            "location_count": 1,
        },
    )
    redis_calls: list[tuple[str, int, int]] = []

    async def record_redis_publish(client_id: str, rev: int, count: int) -> None:
        redis_calls.append((client_id, rev, count))

    outcome = await process_custom_network_import_job(
        job_id, db_handle=_FakeEngine(state_by_key), redis_publisher=record_redis_publish
    )
    assert outcome["status"] == "noop_unchanged"
    assert outcome["result_version"] == 2
    assert state_by_key["job"]["csv_gzip"] is None
    assert state_by_key["copies"] == []
    assert redis_calls == []


@pytest.mark.asyncio
async def test_worker_phase3_recheck_aborts_noop_when_archived_during_parse() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    parsed = parse_custom_network_csv(csv_bytes)
    state_by_key = _make_worker_state(
        job_id,
        csv_bytes,
        active_version_row={"content_sha256": parsed.content_sha256, "address_mode_at_build": "db_plus_csv"},
        extra={"phase3_archived": True},
    )
    outcome = await process_custom_network_import_job(job_id, db_handle=_FakeEngine(state_by_key))
    assert outcome["status"] == "failed"
    assert outcome["error_code"] == "network_archived"
    assert state_by_key["job"]["csv_gzip"] is None


@pytest.mark.asyncio
async def test_worker_phase3_recheck_skips_noop_when_concurrently_mutated() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n"
    parsed = parse_custom_network_csv(csv_bytes)
    state_by_key = _make_worker_state(
        job_id,
        csv_bytes,
        active_version_row={"content_sha256": parsed.content_sha256, "address_mode_at_build": "db_plus_csv"},
        extra={"phase3_mutated": True, "simulate_stale_conflict": True},
    )
    outcome = await process_custom_network_import_job(job_id, db_handle=_FakeEngine(state_by_key))
    assert outcome["status"] == "failed"
    assert outcome["error_code"] == "stale_publication_conflict"


@pytest.mark.asyncio
async def test_worker_aborts_on_stale_publication_conflict() -> None:
    job_id = str(uuid.uuid4())
    state_by_key = _make_worker_state(
        job_id,
        b"NPI\n1000000004\n",
        active_version=1,
        previous_version=None,
        mutation_revision=2,
        extra={"simulate_stale_conflict": True},
    )
    outcome = await process_custom_network_import_job(job_id, db_handle=_FakeEngine(state_by_key))
    assert outcome["status"] == "failed"
    assert outcome["error_code"] == "stale_publication_conflict"
    assert state_by_key["network"]["active_version"] == 1


@pytest.mark.asyncio
async def test_worker_lease_lost_preserves_replacement_job_and_csv_payload() -> None:
    job_id = str(uuid.uuid4())
    csv_bytes = b"NPI\n1000000004\n"
    state_by_key = _make_worker_state(job_id, csv_bytes, extra={"simulate_lease_lost": True})
    outcome = await process_custom_network_import_job(job_id, db_handle=_FakeEngine(state_by_key))
    assert outcome["status"] == "failed"
    assert outcome["error_code"] == "lease_lost"
    assert state_by_key["job"]["status"] == "running"
    assert state_by_key["job"]["csv_gzip"] is not None


@pytest.mark.asyncio
async def test_worker_cancelled_error_releases_lease_and_reraises(monkeypatch) -> None:
    job_id = str(uuid.uuid4())
    state_by_key = _make_worker_state(job_id, b"NPI\n1000000004\n")

    def raise_cancelled(*_args, **_kwargs):
        raise asyncio.CancelledError()

    monkeypatch.setattr("process.custom_network_csv_worker.parse_custom_network_csv", raise_cancelled)
    with pytest.raises(asyncio.CancelledError):
        await process_custom_network_import_job(job_id, db_handle=_FakeEngine(state_by_key))
    assert state_by_key["job"]["status"] == "queued"
    assert state_by_key["job"]["lease_id"] is None
    assert state_by_key["job"]["lease_expires_at"] is None
    assert state_by_key["job"]["csv_gzip"] is not None


@pytest.mark.asyncio
async def test_worker_reclaims_expired_running_lease() -> None:
    job_id = str(uuid.uuid4())
    state_by_key = _make_worker_state(job_id, b"NPI\n1000000004\n")
    state_by_key["job"]["status"] = "running"
    state_by_key["job"]["lease_id"] = str(uuid.uuid4())
    state_by_key["job"]["lease_expires_at"] = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=5)

    async def noop_publish(_cid: str, _rev: int, _cnt: int) -> None:
        return None

    outcome = await process_custom_network_import_job(
        job_id, db_handle=_FakeEngine(state_by_key), redis_publisher=noop_publish
    )
    assert outcome["status"] == "published"


@pytest.mark.asyncio
async def test_psycopg_copy_uses_binary_format_and_set_types() -> None:
    captured_queries: list[str] = []
    captured_types: list[tuple[str, ...]] = []
    captured_rows: list[tuple[Any, ...]] = []

    class _FakeCopy:
        def set_types(self, pg_types):
            captured_types.append(tuple(pg_types))

        async def write_row(self, entry):
            captured_rows.append(entry)

    class _FakeCursor:
        @asynccontextmanager
        async def copy(self, sql):
            captured_queries.append(sql)
            yield _FakeCopy()

    class _FakeDriverConn:
        @asynccontextmanager
        async def cursor(self):
            yield _FakeCursor()

    class _FakePsycopgConn:
        dialect = type("_Dialect", (), {"driver": "psycopg"})()

        async def get_raw_connection(self):
            return type("_Raw", (), {"driver_connection": _FakeDriverConn()})()

    await copy_temp_rows(
        _FakePsycopgConn(),
        "cn_member_stage",
        ("npi", "csv_business_name", "tin", "notes"),
        [(1000000004, "Clinic", None, "Note")],
    )
    assert captured_queries == [
        'COPY pg_temp."cn_member_stage" ("npi", "csv_business_name", "tin", "notes") FROM STDIN (FORMAT BINARY)'
    ]
    assert captured_types == [("int8", "text", "text", "text")]
    assert captured_rows == [(1000000004, "Clinic", None, "Note")]


@pytest.mark.asyncio
async def test_run_custom_network_csv_job_supports_both_calling_conventions(monkeypatch) -> None:
    seen_job_ids: list[str] = []

    async def fake_process(job_id: str):
        seen_job_ids.append(job_id)
        if job_id == "job-fail":
            return {"job_id": job_id, "status": "failed", "error_code": "no_valid_rows"}
        return {"job_id": job_id, "status": "published"}

    monkeypatch.setattr("process.custom_network_csv_worker.process_custom_network_import_job", fake_process)
    await run_custom_network_csv_job({}, "run-1", {"job_id": "job-a"})
    await run_custom_network_csv_job({}, {"job_id": "job-b"})
    assert seen_job_ids == ["job-a", "job-b"]
    with pytest.raises(RuntimeError, match="custom_network_import_failed:no_valid_rows"):
        await run_custom_network_csv_job({}, {"job_id": "job-fail"})


@pytest.mark.asyncio
async def test_redis_cache_publisher_key_format_and_best_effort(monkeypatch) -> None:
    assert custom_network_client_rev_key("client-alpha") == "hp_custom_net:client_rev:client-alpha"

    stored_by_key: dict[str, tuple[str, int]] = {}
    eval_calls: list[tuple[str, int, str, str, str, str]] = []

    class _FakeRedis:
        def eval(self, script: str, numkeys: int, key: str, incoming_rev: str, encoded: str, ttl: str) -> int:
            eval_calls.append((script, numkeys, key, incoming_rev, encoded, ttl))
            incoming_int = int(incoming_rev)
            existing = stored_by_key.get(key)
            if existing is not None:
                match = re.fullmatch(r"(-?\d+):\d+", existing[0])
                if match is not None and incoming_int <= int(match.group(1)):
                    return 0
            stored_by_key[key] = (encoded, int(ttl))
            return 1

        def close(self):
            return None

    monkeypatch.setattr("process.custom_network_cache._build_redis_client", lambda: _FakeRedis())
    key = custom_network_client_rev_key("client-alpha")
    await publish_client_custom_network_revision("client-alpha", 7, 3)
    assert stored_by_key[key] == ("7:3", 3600)
    assert eval_calls[-1] == (_MONOTONIC_CLIENT_REV_LUA, 1, key, "7", "7:3", "3600")
    # Delayed stale or duplicate revisions must never overwrite a newer stored revision.
    assert _write_client_revision_sync("client-alpha", 5, 2) == 0
    assert _write_client_revision_sync("client-alpha", 7, 9) == 0
    assert stored_by_key[key] == ("7:3", 3600)
    # Strictly newer revision advances stored state.
    assert _write_client_revision_sync("client-alpha", 10, 1) == 1
    assert stored_by_key[key] == ("10:1", 3600)
    # Corrupted/unparseable stored value is healed atomically.
    stored_by_key[key] = ("corrupt-value", 3600)
    assert _write_client_revision_sync("client-alpha", 2, 1) == 1
    assert stored_by_key[key] == ("2:1", 3600)

    def _broken_client():
        raise ConnectionError("redis unreachable")

    monkeypatch.setattr("process.custom_network_cache._build_redis_client", _broken_client)
    # Must swallow transient Redis connection errors without raising.
    await publish_client_custom_network_revision("client-alpha", 8, 3)
