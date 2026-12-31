# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Branch and edge-case coverage tests for custom network schema, cache, parser, staging, and worker."""

from __future__ import annotations

import asyncio
import gzip
import importlib
import json
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

import pytest

from db.models.custom_network import CustomNetworkGeographyPoint
from process import custom_network_cache as cache_mod
from process import custom_network_csv_parser as parser_mod
from process import custom_network_csv_staging as staging_mod
from process import custom_network_csv_worker as worker_mod
from process import custom_network_schema as schema_mod


class _ScalarRow:
    def __init__(self, fields_by_name: dict[str, Any] | None = None, values: tuple[Any, ...] = ()):
        self._mapping = dict(fields_by_name or {})
        self._tuple = values or tuple(self._mapping.values())

    def __getitem__(self, key):
        return self._tuple[key] if isinstance(key, int) else self._mapping[key]


class _QueryResult:
    def __init__(self, *, scalar_value: Any = None, entries: list[Any] | None = None):
        self._scalar = scalar_value
        self._entries = list(entries or ())

    def scalar(self):
        return self._scalar

    def first(self):
        return self._entries[0] if self._entries else None

    def all(self):
        return list(self._entries)


def test_model_geography_type_and_redis_cache_branches(monkeypatch) -> None:
    assert CustomNetworkGeographyPoint().get_col_spec() == "public.geography(Point, 4326)"

    created_clients: list[tuple[str, Any]] = []

    class _DummyRedis:
        def __init__(self, **kwargs):
            created_clients.append(("direct", kwargs))

        @classmethod
        def from_url(cls, dsn: str, **kwargs):
            created_clients.append(("from_url", (dsn, kwargs)))
            return cls()

        def eval(self, script: str, numkeys: int, *args: Any) -> int:
            created_clients.append(("eval", (script, numkeys, args)))
            return 1

        def close(self) -> None:
            raise OSError("close failed")

    monkeypatch.setattr(cache_mod.redis, "Redis", _DummyRedis)
    monkeypatch.setenv("HLTHPRT_REDIS_ADDRESS", "redis://localhost:6379/1")
    assert cache_mod._write_client_revision_sync("client-alpha", 3, 2) == 1
    assert any(kind == "from_url" for kind, _ in created_clients)
    assert any(kind == "eval" for kind, _ in created_clients)

    monkeypatch.delenv("HLTHPRT_REDIS_ADDRESS", raising=False)
    settings_stub = type(
        "_Settings", (), {"host": "127.0.0.1", "port": 6379, "password": None, "database": 0, "ssl": False}
    )()
    monkeypatch.setattr(cache_mod, "build_redis_settings", lambda: settings_stub)
    client = cache_mod._build_redis_client()
    assert isinstance(client, _DummyRedis)


@pytest.mark.asyncio
async def test_redis_cache_skips_blank_client_id(monkeypatch) -> None:
    called_flags: list[bool] = []
    monkeypatch.setattr(cache_mod, "_write_client_revision_sync", lambda *_args: called_flags.append(True))
    await cache_mod.publish_client_custom_network_revision("   ", 1, 0)
    assert called_flags == []


def test_parser_npi_address_helpers_and_truncation(monkeypatch) -> None:
    assert parser_mod._npi_validity("01/02/2024") == "structural_invalid"
    assert parser_mod._npi_validity("0000000000") == "invalid"
    assert parser_mod._npi_validity("9999999999") == "structural_invalid"
    assert parser_mod._npi_validity("1000000005") == "checksum_invalid"
    assert parser_mod._npi_validity("1000000004") == "valid"

    assert parser_mod._normalize_house_number(None) is None
    assert parser_mod._normalize_house_number("   ") is None
    assert parser_mod._normalize_house_number("Main St") == "mainst"
    assert parser_mod._normalize_house_number("---") is None

    assert parser_mod._street_after_house("   ") is None
    assert parser_mod._street_after_house("Main St") == "Main St"
    assert parser_mod._street_after_house("100") is None

    assert parser_mod._street_match_key(None, None) is None
    assert parser_mod._street_match_key("100", None) is None
    orig_token_norm = parser_mod.address_canon._street_token_norm
    monkeypatch.setattr(
        parser_mod.address_canon,
        "_street_token_norm",
        lambda tok: "" if tok == "skip" else orig_token_norm(tok),
    )
    assert parser_mod._street_match_key("100 skip main st", None) == "mainst"

    assert parser_mod._format_display_fallback(None, None, None, None, None) is None
    assert parser_mod._format_display_fallback("100 Main", None, "Austin", None, None) == "100 Main, Austin"

    monkeypatch.setattr(parser_mod, "MAX_DIAGNOSTIC_ITEMS", 1)
    acc = parser_mod._ParityParseAccumulator()
    acc.append_diagnostic({"code": "a", "message": "ok"})
    acc.append_diagnostic({"code": "b", "message": "overflow"})
    assert len(acc.diagnostics) == 1
    assert acc.is_diagnostics_truncated is True


def test_parser_gzip_limits_empty_rows_and_backfill(monkeypatch) -> None:
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as empty_exc:
        parser_mod._parse_python_parity(b"\xef\xbb\xbf   \n", 10)
    assert empty_exc.value.code == "empty_csv"

    orig_reader = parser_mod.csv.reader
    monkeypatch.setattr(parser_mod.csv, "reader", lambda *_args, **_kwargs: iter(()))
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as stop_exc:
        parser_mod._parse_python_parity(b"NPI\n", 10)
    assert stop_exc.value.code == "empty_csv"
    monkeypatch.setattr(parser_mod.csv, "reader", orig_reader)

    csv_body = (
        b"Entity,Business Name,Address,City,State,Zip,TIN,NPI,Notes,ExtraCol\n"
        b"\n"
        b",,,,,,,1000000004,,ignored\n"
        b"Group,Clinic Name,100 Main St,Austin,TX,78701,12-3456789,1000000004,Note X,ignored\n"
        b",,,,,,,,,\n"
    )
    parsed = parser_mod._parse_python_parity(csv_body, 100)
    assert parsed.invalid_rows == 1
    assert parsed.duplicate_member_rows == 1
    assert parsed.members[0].csv_business_name == "Clinic Name"
    assert parsed.members[0].tin == "12-3456789"
    assert parsed.members[0].notes == "Note X"
    assert any(entry["code"] == "missing_npi" for entry in parsed.diagnostics)

    monkeypatch.setattr(parser_mod, "MAX_CUSTOM_NETWORK_DECOMPRESSED_BYTES", 16)
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as raw_exc:
        parser_mod._decompress_if_gzip(b"a" * 32)
    assert raw_exc.value.code == "decompressed_size_exceeded"
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as gz_exc:
        parser_mod._decompress_if_gzip(gzip.compress(b"a" * 32))
    assert gz_exc.value.code == "decompressed_size_exceeded"


def test_parser_rust_dispatch_and_payload_hydration(monkeypatch) -> None:
    def fail_import(name: str):
        raise ImportError(name)

    monkeypatch.setattr(importlib, "import_module", fail_import)
    assert parser_mod._rust_parser_fn() is None
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as req_exc:
        parser_mod.parse_custom_network_csv(b"NPI\n1000000004\n", require_rust=True)
    assert req_exc.value.code == "rust_parser_unavailable"

    payload_dict = {
        "total_rows": 1,
        "valid_rows": 1,
        "invalid_rows": 0,
        "duplicate_member_rows": 0,
        "duplicate_location_rows": 0,
        "skipped_po_box_count": 0,
        "unparseable_address_count": 0,
        "roster_sha256": "r",
        "address_keys_sha256": "a",
        "content_sha256": "c",
        "canon_ruleset_version": 7,
        "members": [{"npi": 1000000004, "csv_business_name": "Alpha", "tin": None, "notes": "N"}],
        "locations": [
            {
                "npi": 1000000004,
                "address_key": str(uuid.uuid4()),
                "premise_key": None,
                "location_key": "0" * 64,
                "location_id": str(uuid.uuid4()),
                "country_code": "US",
            }
        ],
        "diagnostics": [{"row": 1, "code": "warn", "message": "bad\x00msg"}],
        "diagnostics_truncated": False,
    }
    monkeypatch.setattr(parser_mod, "_rust_parser_fn", lambda: lambda _raw, _max: json.dumps(payload_dict))
    hydrated = parser_mod.parse_custom_network_csv(b"NPI\n1000000004\n")
    assert len(hydrated.members) == 1 and len(hydrated.locations) == 1
    assert hydrated.diagnostics[0]["message"] == "badmsg"

    def raise_json_err(_raw: bytes, _max: int) -> str:
        raise ValueError(json.dumps({"code": "row_limit_exceeded", "message": "too many"}))

    monkeypatch.setattr(parser_mod, "_rust_parser_fn", lambda: raise_json_err)
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as json_exc:
        parser_mod.parse_custom_network_csv(b"NPI\n")
    assert json_exc.value.code == "row_limit_exceeded"

    def raise_plain_err(_raw: bytes, _max: int) -> str:
        raise ValueError("raw rust failure")

    monkeypatch.setattr(parser_mod, "_rust_parser_fn", lambda: raise_plain_err)
    with pytest.raises(parser_mod.CustomNetworkCSVParseError) as plain_exc:
        parser_mod.parse_custom_network_csv(b"NPI\n")
    assert plain_exc.value.code == "csv_parse_error"


@pytest.mark.asyncio
async def test_staging_ident_mapping_and_copy_drivers(monkeypatch) -> None:
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "bad-schema!")
    with pytest.raises(ValueError, match="Unsafe DB schema"):
        staging_mod.mrf_schema()
    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        staging_mod.quote_ident("bad-ident!")

    assert staging_mod.row_mapping(None) == {}
    assert staging_mod.row_mapping({"a": 1}) == {"a": 1}
    assert staging_mod.row_mapping(42) == {}

    asyncpg_batches: list[tuple[str, tuple[str, ...], list[Any]]] = []

    class _FakeAsyncpgDriver:
        async def copy_records_to_table(self, table_name, *, schema_name, columns, records):
            asyncpg_batches.append((table_name, tuple(columns), list(records)))

    class _FakeConn:
        def __init__(self, driver_name: str, driver_obj: Any):
            self.dialect = type("_Dialect", (), {"driver": driver_name})()
            self._driver_obj = driver_obj

        async def get_raw_connection(self):
            return type("_Raw", (), {"driver_connection": self._driver_obj})()

    await staging_mod.copy_temp_rows(_FakeConn("asyncpg", _FakeAsyncpgDriver()), "cn_member_stage", ("npi",), [])
    await staging_mod.copy_temp_rows(
        _FakeConn("asyncpg", _FakeAsyncpgDriver()), "cn_member_stage", ("npi",), [(1000000004,)]
    )
    assert len(asyncpg_batches) == 1

    psycopg_rows: list[Any] = []

    class _FakePsycopgCopy:
        async def write_row(self, entry):
            psycopg_rows.append(entry)

    class _FakePsycopgDriver:
        @asynccontextmanager
        async def cursor(self):
            yield type("_Cur", (), {"copy": lambda _self, _sql: _ctx_yield(_FakePsycopgCopy())})()

    await staging_mod.copy_temp_rows(
        _FakeConn("psycopg", _FakePsycopgDriver()), "unknown_stage", ("npi",), [(1000000004,)]
    )
    assert psycopg_rows == [(1000000004,)]

    with pytest.raises(RuntimeError, match="Unsupported PostgreSQL COPY driver"):
        await staging_mod.copy_temp_rows(_FakeConn("sqlite", object()), "cn_member_stage", ("npi",), [(1,)])


@asynccontextmanager
async def _ctx_yield(target: Any):
    yield target


@pytest.mark.asyncio
async def test_staging_geocode_and_materialize_fallback_branches() -> None:
    executed_queries: list[str] = []

    class _MinimalStagingConn:
        def __init__(self, *, readable_rels: set[str], has_orphan: bool = False, member_count: int = 1):
            self.readable_rels = readable_rels
            self.has_orphan = has_orphan
            self.member_count = member_count

        async def copy_records_to_table(self, *_args, **_kwargs):
            return None

        async def execute(self, stmt, params=None):
            sql = str(stmt)
            executed_queries.append(sql)
            bound = dict(params or {})
            if "to_regclass(:rel)" in sql:
                return _QueryResult(scalar_value=str(bound.get("rel")) in self.readable_rels)
            if "NOT EXISTS (" in sql:
                return _QueryResult(scalar_value=self.has_orphan)
            if "COUNT(*)::integer AS member_count" in sql:
                return _QueryResult(entries=[_ScalarRow({"member_count": self.member_count})])
            return _QueryResult()

    parsed = parser_mod.parse_custom_network_csv(
        b"NPI,Address,City,State,Zip\n1000000004,100 Main St,Austin,TX,78701\n1000000012,100 Main St,Austin,TX,78701\n"
    )
    # Duplicate address_key across 2 NPIs with no readable archive/OA/zcta tables and baseline=None.
    conn_empty = _MinimalStagingConn(readable_rels=set())
    await staging_mod.stage_and_geocode_temp_tables(
        conn_empty, network_id=1500000001, baseline_active_version=None, parsed=parsed, schema_name="mrf"
    )
    # Fallback to second ZCTA candidate `"tiger"."zip_zcta5"`.
    await staging_mod._mark_valid_zcta_zips(_MinimalStagingConn(readable_rels={'"tiger"."zip_zcta5"'}))

    assert 'LEFT JOIN "mrf"."npi"' in staging_mod._build_member_insert_sql(
        has_tax=False, has_npi=True, npi_rel='"mrf"."npi"', npi_tax_rel='"mrf"."t"', nucc_rel='"mrf"."nu"'
    )
    assert "NULL, '{}'::integer[]" in staging_mod._build_member_insert_sql(
        has_tax=False, has_npi=False, npi_rel='"mrf"."npi"', npi_tax_rel='"mrf"."t"', nucc_rel='"mrf"."nu"'
    )

    await staging_mod._insert_staged_locations(conn_empty, network_id=1500000001, version=1, schema_name="mrf")
    assert any("'csv_geocoded'" in sql for sql in executed_queries)

    with pytest.raises(RuntimeError, match="contains orphan NPI"):
        await staging_mod._validate_version_anti_joins(
            _MinimalStagingConn(readable_rels=set(), has_orphan=True), 1500000001, 1
        )
    with pytest.raises(RuntimeError, match="member_count=0 != expected=2"):
        await staging_mod.materialize_and_validate_version(
            _MinimalStagingConn(readable_rels=set(), member_count=0),
            network_id=1500000001,
            version=1,
            expected_member_count=2,
            schema_name="mrf",
        )


@pytest.mark.asyncio
async def test_worker_nul_strip_diagnostics_and_cleanup_helpers(monkeypatch) -> None:
    assert worker_mod._strip_nul_json(("a\x00b", ["c\x00d"], {"k": "e\x00f"}, 7)) == [
        "ab",
        ["cd"],
        {"k": "ef"},
        7,
    ]
    monkeypatch.setattr(worker_mod, "MAX_DIAGNOSTIC_ITEMS", 1)
    diag = worker_mod._build_diagnostics_payload(
        parsed=None, extra_entries=[{"code": "a", "msg": "x\x00y"}, {"code": "b", "msg": "z"}], include_items=True
    )
    assert diag["items"] == [{"code": "a", "msg": "xy"}]
    assert diag["items_truncated"] is True

    executed_queries: list[str] = []

    class _CleanupConn:
        def __init__(self, *, is_referenced: bool):
            self.is_referenced = is_referenced

        async def execute(self, stmt, _params=None):
            sql = str(stmt)
            executed_queries.append(sql)
            if "SELECT EXISTS" in sql:
                return _QueryResult(scalar_value=self.is_referenced)
            return _QueryResult()

    await worker_mod._delete_unreferenced_version_rows(_CleanupConn(is_referenced=True), 1500000001, 1)
    assert any("custom_network_version" in sql for sql in executed_queries)
    assert not any("DELETE FROM" in sql for sql in executed_queries)

    class _CleanupEngine:
        @asynccontextmanager
        async def begin(self):
            yield _CleanupConn(is_referenced=False)

    await worker_mod._fail_job(
        _CleanupEngine(),
        job_id=str(uuid.uuid4()),
        lease_id=None,
        error_code="err",
        error_message="bad\x00msg",
        cleanup_target=(1500000001, 2),
    )
    await worker_mod._release_cancelled_job(
        _CleanupEngine(),
        job_id=str(uuid.uuid4()),
        lease_id=str(uuid.uuid4()),
        cleanup_target=(1500000001, 3),
    )
    assert any("DELETE FROM custom_networks.custom_network_location" in sql for sql in executed_queries)


def test_worker_diagnostics_marks_ungeocoded_sample_truncation() -> None:
    sampled_entries = ({"row": 0, "severity": "warning", "code": "ungeocoded_address", "npi": "1000000004"},)
    truncated_diag = worker_mod._build_diagnostics_payload(
        parsed=None,
        stats=staging_mod.VersionBuildStats(ungeocoded_link_count=300, ungeocoded_items=sampled_entries),
        ungeocoded_count=300,
        extra_entries=sampled_entries,
        include_items=True,
    )
    assert truncated_diag["items_truncated"] is True
    complete_diag = worker_mod._build_diagnostics_payload(
        parsed=None,
        stats=staging_mod.VersionBuildStats(ungeocoded_link_count=1, ungeocoded_items=sampled_entries),
        ungeocoded_count=1,
        extra_entries=sampled_entries,
        include_items=True,
    )
    assert complete_diag["items_truncated"] is False


def _make_claimed_job(job_id: str, csv_gzip: bytes = b"bad") -> worker_mod._ClaimedImportJob:
    return worker_mod._ClaimedImportJob(
        job_id=job_id,
        lease_id=str(uuid.uuid4()),
        network_id=1500000001,
        owner_client_id="c1",
        job_address_mode="db_plus_csv",
        actor_user_id=None,
        csv_gzip=csv_gzip,
        baseline_active_version=None,
        baseline_address_mode="db_plus_csv",
        baseline_mutation_revision=1,
        active_version_meta={},
    )


async def _run_claim_scenario(
    job_id: str, job_meta: dict[str, Any] | None, net_meta: dict[str, Any] | None
) -> dict[str, Any]:
    class _ClaimConn:
        async def execute(self, stmt, _params=None):
            sql = str(stmt)
            if "FROM custom_networks.custom_network_import_job" in sql:
                return _QueryResult(entries=[_ScalarRow(job_meta)] if job_meta else [])
            if "FROM custom_networks.custom_network" in sql:
                return _QueryResult(entries=[_ScalarRow(net_meta)] if net_meta else [])
            return _QueryResult()

    class _ClaimEngine:
        @asynccontextmanager
        async def begin(self):
            yield _ClaimConn()

    return await worker_mod.process_custom_network_import_job(job_id, db_handle=_ClaimEngine())


@pytest.mark.asyncio
async def test_worker_claim_edge_cases() -> None:
    job_id = str(uuid.uuid4())
    queued = {
        "job_id": job_id,
        "network_id": 1500000001,
        "owner_client_id": "c1",
        "address_mode": "db_plus_csv",
        "status": "queued",
        "csv_gzip": b"x",
    }
    scenarios = (
        (None, None, "not_found"),
        ({"job_id": job_id, "status": "published", "result_version": 2}, None, "published"),
        ({"job_id": job_id, "status": "running", "is_lease_active": True}, None, "already_running"),
        (queued, None, "network_not_found"),
        (queued, {"network_id": 1500000001, "owner_client_id": "c1", "archived": True}, "network_archived"),
        (
            {**queued, "csv_gzip": None},
            {
                "network_id": 1500000001,
                "owner_client_id": "c1",
                "archived": False,
                "address_mode": "db_plus_csv",
                "mutation_revision": 1,
            },
            "missing_csv_payload",
        ),
    )
    for job_meta, net_meta, expected_code in scenarios:
        outcome = await _run_claim_scenario(job_id, job_meta, net_meta)
        assert (outcome.get("error_code") or outcome.get("status")) == expected_code


@pytest.mark.asyncio
async def test_worker_archived_prune_and_missing_active_meta() -> None:
    assert await worker_mod._load_active_version_meta(object(), 1500000001, None) == {}

    class _PruneConn:
        def __init__(self, net_row: dict[str, Any] | None):
            self.net_row = net_row

        async def execute(self, stmt, _params=None):
            sql = str(stmt)
            if "FROM custom_networks.custom_network\n" in sql:
                return _QueryResult(entries=[_ScalarRow(self.net_row)] if self.net_row else [])
            if "SELECT version" in sql:
                return _QueryResult(entries=[_ScalarRow({"version": 1}, (1,))])
            return _QueryResult()

    class _PruneEngine:
        def __init__(self, net_row: dict[str, Any] | None):
            self.net_row = net_row

        @asynccontextmanager
        async def begin(self):
            yield _PruneConn(self.net_row)

    assert await worker_mod.prune_expired_custom_network_versions(_PruneEngine(None), 1500000001) == []
    assert await worker_mod.prune_expired_custom_network_versions(
        _PruneEngine({"active_version": 2, "previous_version": 1, "archived": True}), 1500000001
    ) == [1]


@pytest.mark.asyncio
async def test_worker_parse_alloc_conflict_hooks_and_errors(monkeypatch) -> None:
    claimed = _make_claimed_job(str(uuid.uuid4()), csv_gzip=b"bad")

    class _NoopConn:
        async def execute(self, stmt, _params=None):
            sql = str(stmt)
            if "INSERT INTO custom_networks.custom_network_client_state" in sql:
                return _QueryResult(entries=[_ScalarRow({"revision": 1, "active_count": 1})])
            if "FROM custom_networks.custom_network\n" in sql:
                return _QueryResult(
                    entries=[_ScalarRow({"network_id": 1500000001, "owner_client_id": "c1", "archived": True})]
                )
            return _QueryResult()

    class _NoopEngine:
        @asynccontextmanager
        async def begin(self):
            yield _NoopConn()

    parsed_bad, parse_fail = await worker_mod._parse_claimed_csv(_NoopEngine(), claimed)
    assert parsed_bad is None and parse_fail is not None and parse_fail["error_code"] == "missing_npi_column"

    parsed_zero, zero_fail = await worker_mod._parse_claimed_csv(
        _NoopEngine(), replace(claimed, csv_gzip=b"NPI\n9999999999\n")
    )
    assert parsed_zero is None and zero_fail is not None and zero_fail["error_code"] == "no_valid_rows"

    valid_parsed = parser_mod.parse_custom_network_csv(b"NPI\n1000000004\n")
    ver, alloc_fail = await worker_mod._allocate_next_version(_NoopEngine(), claimed, valid_parsed)
    assert ver is None and alloc_fail is not None and alloc_fail["error_code"] == "network_archived"

    conflict_reason, _, _ = await worker_mod._detect_publication_conflict(_NoopConn(), claimed, 1)
    assert conflict_reason == "network_archived"

    pub_ctx = worker_mod._PublishVersionContext(
        claimed=claimed,
        next_version=1,
        parsed=valid_parsed,
        stats=staging_mod.VersionBuildStats(),
        full_diag={},
        safe_version_diag={},
        old_active=None,
        old_previous=None,
    )
    assert await worker_mod._commit_published_version(_NoopConn(), pub_ctx) == (1, 1)

    async def broken_prune(*_args, **_kwargs):
        raise RuntimeError("prune boom")

    monkeypatch.setattr(worker_mod, "prune_expired_custom_network_versions", broken_prune)
    await worker_mod._run_post_publish_hooks(_NoopEngine(), claimed, None, None, lambda *_a: asyncio.sleep(0))


@pytest.mark.asyncio
async def test_worker_engine_resolution_and_missing_job_id() -> None:
    class _BrokenDB:
        engine = None

        async def connect(self):
            return None

    with pytest.raises(RuntimeError, match="Database engine is unavailable"):
        await worker_mod._resolve_worker_engine(_BrokenDB())
    with pytest.raises(ValueError, match="job_id is required"):
        await worker_mod.run_custom_network_csv_job({}, None, None)


@pytest.mark.asyncio
async def test_worker_parse_alloc_cancel_cleanup_and_unexpected_error(monkeypatch) -> None:
    job_id = str(uuid.uuid4())
    claimed = _make_claimed_job(job_id, csv_gzip=b"NPI\n1000000004\n")

    class _StubEngine:
        @asynccontextmanager
        async def begin(self):
            yield type("_Conn", (), {"execute": lambda _s, *_a, **_k: asyncio.sleep(0, _QueryResult())})()

    monkeypatch.setattr(worker_mod, "_claim_import_job", lambda *_a: asyncio.sleep(0, (claimed, None)))
    monkeypatch.setattr(
        worker_mod,
        "_parse_claimed_csv",
        lambda *_a: asyncio.sleep(0, (None, {"job_id": job_id, "status": "failed", "error_code": "bad_csv"})),
    )
    assert (await worker_mod.process_custom_network_import_job(job_id, db_handle=_StubEngine()))[
        "error_code"
    ] == "bad_csv"

    parsed = parser_mod.parse_custom_network_csv(b"NPI\n1000000004\n")
    monkeypatch.setattr(worker_mod, "_parse_claimed_csv", lambda *_a: asyncio.sleep(0, (parsed, None)))
    monkeypatch.setattr(worker_mod, "_try_noop_unchanged", lambda *_a: asyncio.sleep(0, None))
    monkeypatch.setattr(
        worker_mod,
        "_allocate_next_version",
        lambda *_a: asyncio.sleep(0, (None, {"job_id": job_id, "status": "failed", "error_code": "network_archived"})),
    )
    assert (await worker_mod.process_custom_network_import_job(job_id, db_handle=_StubEngine()))[
        "error_code"
    ] == "network_archived"

    async def raise_boom(*_a, **_k):
        raise RuntimeError("unexpected crash")

    monkeypatch.setattr(worker_mod, "_execute_claimed_import_job", raise_boom)
    assert (await worker_mod.process_custom_network_import_job(job_id, db_handle=_StubEngine()))[
        "error_code"
    ] == "internal_worker_error"

    async def raise_cancel(*_a, **_k):
        raise asyncio.CancelledError()

    monkeypatch.setattr(worker_mod, "_execute_claimed_import_job", raise_cancel)
    monkeypatch.setattr(worker_mod, "_release_cancelled_job", raise_boom)
    with pytest.raises(asyncio.CancelledError):
        await worker_mod.process_custom_network_import_job(job_id, db_handle=_StubEngine())


@pytest.mark.asyncio
async def test_worker_post_publish_hook_failure_never_cleans_committed_version(monkeypatch) -> None:
    job_id = str(uuid.uuid4())
    claimed = _make_claimed_job(job_id, csv_gzip=b"NPI\n1000000004\n")
    parsed = parser_mod.parse_custom_network_csv(b"NPI\n1000000004\n")
    cleanup_calls: list[tuple[int, int]] = []

    class _StubEngine:
        @asynccontextmanager
        async def begin(self):
            yield type("_Conn", (), {"execute": lambda _s, *_a, **_k: asyncio.sleep(0, _QueryResult())})()

    async def record_cleanup(_conn: Any, nid: int, ver: int) -> None:
        cleanup_calls.append((nid, ver))

    monkeypatch.setattr(worker_mod, "_claim_import_job", lambda *_a: asyncio.sleep(0, (claimed, None)))
    monkeypatch.setattr(worker_mod, "_parse_claimed_csv", lambda *_a: asyncio.sleep(0, (parsed, None)))
    monkeypatch.setattr(worker_mod, "_try_noop_unchanged", lambda *_a: asyncio.sleep(0, None))
    monkeypatch.setattr(worker_mod, "_allocate_next_version", lambda *_a: asyncio.sleep(0, (2, None)))
    monkeypatch.setattr(worker_mod, "_stage_validate_and_publish", lambda *_a: asyncio.sleep(0, (None, 5, 1)))
    monkeypatch.setattr(worker_mod, "_delete_unreferenced_version_rows", record_cleanup)

    async def cancel_publisher(*_a: Any) -> None:
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        await worker_mod.process_custom_network_import_job(
            job_id, db_handle=_StubEngine(), redis_publisher=cancel_publisher
        )
    assert cleanup_calls == []

    async def boom_publisher(*_a: Any) -> None:
        raise RuntimeError("post-commit redis failure")

    outcome = await worker_mod.process_custom_network_import_job(
        job_id, db_handle=_StubEngine(), redis_publisher=boom_publisher
    )
    assert outcome["error_code"] == "internal_worker_error"
    assert cleanup_calls == []


class _SchemaProbeConn:
    def __init__(self, cfg: dict[str, Any]):
        self.cfg = cfg
        self.is_locked = False

    def _dispatch_schema_sql(self, sql: str, bound: dict[str, Any]) -> _QueryResult:
        cfg = self.cfg
        if "pg_advisory_xact_lock" in sql:
            self.is_locked = True
            return _QueryResult()
        if "SHOW transaction_read_only" in sql:
            return _QueryResult(scalar_value=cfg["tx_read_only"])
        if "FROM pg_catalog.pg_sequence" in sql:
            return _QueryResult(entries=[cfg["seq_row"]] if cfg["seq_row"] else [])
        if "has_schema_privilege(current_user" in sql or "has_database_privilege(current_user" in sql:
            return _QueryResult(scalar_value=cfg["can_create"])
        if "FROM pg_catalog.pg_roles" in sql:
            return _QueryResult(entries=[("serving_reader",)])
        if "FROM pg_catalog.pg_namespace" in sql:
            return _QueryResult(scalar_value=True if (cfg["flip_after_lock"] and self.is_locked) else cfg["has_schema"])
        if "to_regclass(:seq_rel)" in sql:
            return _QueryResult(scalar_value=cfg["has_seq"])
        if "to_regclass(:rel)" in sql:
            return _QueryResult(scalar_value=cfg["has_live_table"])
        if "pg_get_serial_sequence" in sql:
            return _QueryResult(scalar_value=cfg["seq_name"])
        if "FROM pg_catalog.pg_attribute" in sql:
            return _QueryResult(entries=cfg["cols"])
        if "FROM pg_catalog.pg_class" in sql:
            return _QueryResult(entries=[(tbl,) for tbl in cfg["tables"]])
        if "FROM pg_catalog.pg_indexes" in sql:
            return _QueryResult(entries=[(idx,) for idx in cfg["indexes"]])
        if "has_table_privilege('public'" in sql:
            return _QueryResult(scalar_value=cfg["public_priv"])
        if "has_schema_privilege(:role" in sql:
            return _QueryResult(scalar_value=cfg["has_usage"])
        if "has_table_privilege(:role" in sql and any(
            f".{priv_table}" in str(bound.get("rel") or "") for priv_table in schema_mod.WRITER_ONLY_TABLES
        ):
            return _QueryResult(scalar_value=cfg["leaked_priv"])
        if "has_table_privilege(:role" in sql:
            return _QueryResult(scalar_value=cfg["has_sel"])
        if "COALESCE(MAX(network_id), 0)" in sql:
            return _QueryResult(scalar_value=cfg["max_existing"])
        return _QueryResult()

    def execute(self, stmt, params=None):
        return self._dispatch_schema_sql(str(stmt), dict(params or {}))


def _make_schema_conn(**overrides: Any) -> _SchemaProbeConn:
    cfg: dict[str, Any] = {
        "has_schema": True,
        "has_seq": True,
        "has_live_table": True,
        "seq_name": "mrf.network_registry_identity_network_id_seq",
        "seq_row": (schema_mod.STANDARD_NETWORK_ID_MAX, "mrf", "network_registry_identity_network_id_seq", True),
        "tables": list(schema_mod.ALL_CUSTOM_NETWORK_TABLES),
        "cols": [("custom_network_member", "taxonomy_array"), ("custom_network_location", "taxonomy_array")],
        "indexes": [idx for _tbl, idx, _ddl in schema_mod._INDEX_DDL],
        "public_priv": False,
        "has_usage": True,
        "has_sel": True,
        "leaked_priv": False,
        "tx_read_only": "off",
        "can_create": True,
        "max_existing": 10,
        "flip_after_lock": False,
    }
    cfg.update(overrides)
    return _SchemaProbeConn(cfg)


def test_schema_catalog_checks_and_bootstrap_detection() -> None:
    assert schema_mod._verified_non_superuser_roles_sync(_make_schema_conn(), []) == ()
    assert schema_mod._probe_readonly_select_roles_sync(_make_schema_conn(has_live_table=False), "mrf", "t") == set()
    assert schema_mod._inspect_registry_sequence_sync(_make_schema_conn(has_live_table=False)) is None
    assert schema_mod._inspect_registry_sequence_sync(_make_schema_conn(seq_name=None)) is None
    assert schema_mod._inspect_registry_sequence_sync(_make_schema_conn(seq_row=None)) is None

    assert schema_mod._needs_grant_reconciliation_sync(_make_schema_conn(public_priv=True), ("serving_reader",)) is True
    assert schema_mod._needs_grant_reconciliation_sync(_make_schema_conn(has_usage=False), ("serving_reader",)) is True
    assert schema_mod._needs_grant_reconciliation_sync(_make_schema_conn(has_sel=False), ("serving_reader",)) is True

    assert (
        schema_mod._needs_bootstrap_sync(_make_schema_conn(has_seq=False), include_indexes=True, reader_roles=())
        is True
    )
    assert schema_mod._needs_bootstrap_sync(_make_schema_conn(tables=[]), include_indexes=True, reader_roles=()) is True
    assert schema_mod._needs_bootstrap_sync(_make_schema_conn(cols=[]), include_indexes=True, reader_roles=()) is True
    assert (
        schema_mod._needs_bootstrap_sync(_make_schema_conn(indexes=[]), include_indexes=True, reader_roles=()) is True
    )
    assert (
        schema_mod._needs_bootstrap_sync(_make_schema_conn(indexes=[]), include_indexes=False, reader_roles=()) is False
    )
    assert (
        schema_mod._needs_bootstrap_sync(
            _make_schema_conn(seq_row=(2_000_000_000, "mrf", "seq", True)), include_indexes=True, reader_roles=()
        )
        is True
    )
    assert (
        schema_mod._needs_bootstrap_sync(
            _make_schema_conn(seq_row=(2_000_000_000, "mrf", "seq", False)), include_indexes=True, reader_roles=()
        )
        is False
    )


def test_schema_reader_discovery_excludes_owner_members_and_registry_table() -> None:
    executed_sql: list[tuple[str, dict[str, Any]]] = []
    conn = _make_schema_conn()
    original_execute = conn.execute

    def _recording_execute(stmt: Any, params: Any = None) -> Any:
        executed_sql.append((str(stmt), dict(params or {})))
        return original_execute(stmt, params)

    conn.execute = _recording_execute  # type: ignore[method-assign]
    roles = schema_mod._discover_reader_roles_sync(conn)
    assert roles == ("serving_reader",)
    probe_queries = [
        (sql, params) for sql, params in executed_sql if "FROM pg_catalog.pg_roles" in sql and "live_rel" in params
    ]
    assert len(probe_queries) == 1
    assert "entity_address_unified" in str(probe_queries[0][1]["live_rel"])
    assert "alembic_version" in str(probe_queries[0][1]["owner_probe_rel"])
    assert "NOT pg_catalog.has_table_privilege(r.oid, to_regclass(:owner_probe_rel), 'INSERT')" in probe_queries[0][0]


def test_schema_read_only_guards_and_cap_overflow() -> None:
    assert schema_mod._should_skip_read_only_bootstrap_sync(_make_schema_conn(tx_read_only="on")) is True
    assert schema_mod._should_skip_read_only_bootstrap_sync(_make_schema_conn(can_create=False)) is True
    assert (
        schema_mod._should_skip_read_only_bootstrap_sync(_make_schema_conn(has_schema=False, can_create=False)) is True
    )
    assert schema_mod._should_skip_read_only_bootstrap_sync(_make_schema_conn(can_create=True)) is False

    with pytest.raises(RuntimeError, match="already contains network_id"):
        schema_mod._cap_registry_identity_sequence_sync(
            _make_schema_conn(seq_row=(2_000_000_000, "mrf", "seq", True), max_existing=1_600_000_000),
            schema_mod._empty_bootstrap_summary(),
        )

    non_owner_summary = schema_mod._empty_bootstrap_summary()
    assert (
        schema_mod._cap_registry_identity_sequence_sync(
            _make_schema_conn(seq_row=(2_000_000_000, "mrf", "seq", False)),
            non_owner_summary,
        )
        is None
    )
    assert non_owner_summary["constraints"] == []

    assert (
        schema_mod.ensure_custom_networks_schema_sync(
            _make_schema_conn(has_schema=False, tx_read_only="on"), allow_read_only_skip=True
        )["tables"]
        == []
    )
    assert (
        schema_mod.ensure_custom_networks_schema_sync(_make_schema_conn(has_schema=False, flip_after_lock=True))[
            "tables"
        ]
        == []
    )
    assert (
        schema_mod.ensure_custom_networks_schema_sync(_make_schema_conn(tables=[], cols=[]), include_indexes=False)[
            "indexes"
        ]
        == []
    )


@pytest.mark.asyncio
async def test_ensure_custom_networks_schema_async_dispatch_variants() -> None:
    assert (await schema_mod.ensure_custom_networks_schema(None))["tables"] == []

    sync_conn = _make_schema_conn()

    class _FakeAsyncConn:
        async def run_sync(self, fn, **kwargs):
            return fn(sync_conn, **kwargs)

    class _FakeEngine:
        @asynccontextmanager
        async def begin(self):
            yield _FakeAsyncConn()

    class _FakeDBWithEngine:
        def __init__(self, engine: Any):
            self.engine = engine

        async def connect(self):
            return None

    assert (await schema_mod.ensure_custom_networks_schema(_FakeDBWithEngine(None)))["tables"] == []
    assert (await schema_mod.ensure_custom_networks_schema(_FakeDBWithEngine(_FakeEngine())))["tables"] == []
    assert (await schema_mod.ensure_custom_networks_schema(_FakeEngine()))["tables"] == []
    assert (await schema_mod.ensure_custom_networks_schema(_FakeAsyncConn()))["tables"] == []
    assert (await schema_mod.ensure_custom_networks_schema(sync_conn))["tables"] == []
