# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""The typed CMS NPD import run and its release SQL against recording asyncpg-style connections."""

import asyncio
import json

import asyncpg
import pytest
from sqlalchemy.engine import URL

from process import cms_npd_typed_import as typed_import
from process import cms_npd_typed_release as release_sql
from process.cms_npd_typed_addresses import BUILD_VERSION
from process.cms_npd_typed_schema import TABLE_STATEMENTS, release_schema_name
from process.cms_npd_typed_stage import CmsNpdTypedImportError
from tests.test_cms_npd_typed_import import LocalSource, write_release

OLD_ID, OLDER_ID = "c" * 64, "d" * 64


class FakeConnection:
    """Records normalized statements; answers the few reads the importer makes."""

    def __init__(self, *, locked=True, releases=(), dropped=None, address_table=True, grantees=()):
        self.locked, self.releases, self.dropped = locked, list(releases), dropped
        self.address_table, self.grantees = address_table, [{"rolname": name} for name in grantees]
        self.statements, self.closed, self.reader_relations = [], False, []

    def _record(self, sql, args=()):
        self.statements.append(" ".join(sql.split()))
        self.last_args = args

    def transaction(self, **options):
        connection = self

        class _Transaction:
            async def __aenter__(self):
                connection.statements.append(f"BEGIN {options}" if options else "BEGIN")

            async def __aexit__(self, error_type, *_):
                connection.statements.append("COMMIT" if error_type is None else "ROLLBACK")

        return _Transaction()

    async def execute(self, sql, *args):
        self._record(sql, args)

    async def fetch(self, sql, *args):
        if "aclexplode" in sql:  # the reader lookup is kept apart so statement sequences stay unchanged
            self.reader_relations.append(args[0])
            return self.grantees
        self._record(sql, args)
        return self.releases

    async def fetchrow(self, sql, *args):
        self._record(sql, args)
        return self.dropped

    async def fetchval(self, sql, *args):
        self._record(sql, args)
        if "pg_try_advisory_lock" in sql:
            return self.locked
        if "to_regclass" in sql:
            return self.address_table
        return 7 if "FROM network" in sql else 0

    async def close(self):
        self.closed = True


def recorded(release_id, status, row_counts=None):
    return {
        "release_id": release_id,
        "schema_name": release_schema_name(release_id),
        "status": status,
        "row_counts": json.dumps(row_counts or {}),
    }


@pytest.fixture
def harness(tmp_path, monkeypatch):
    """A local release, the progress calls, and a stage stand-in that reports every file."""
    observed = write_release(tmp_path / "release", 1)
    harness_by_field = {"observed": observed, "source": LocalSource(tmp_path / "release", observed)}
    harness_by_field["progress"] = progress_calls = []
    harness_by_field["staged"] = staged_calls = []
    monkeypatch.delenv("HLTHPRT_DB_SCHEMA", raising=False)
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "api_reader")

    async def fake_progress(run_id, phase, *, unit, done, total, message):
        progress_calls.append((run_id, phase, unit, done, total, message))

    async def fake_stage(plans, schema, connect, scanner, *, concurrency, on_file_done):
        staged_calls.append((schema, scanner, concurrency))
        for done, plan in enumerate(plans, 1):
            await on_file_done(plan, done)
        return {table: 5 for plan in plans for table in plan.tables}

    monkeypatch.setattr(typed_import, "write_phase_progress", fake_progress)

    async def fake_enqueue(connection, control, release_id):
        return {"status": "queued", "release_id": release_id}

    monkeypatch.setattr(typed_import, "stage_files", fake_stage)
    monkeypatch.setattr(typed_import.addresses, "enqueue_refresh", fake_enqueue)
    return harness_by_field


def connector(*connections):
    pending_connections = list(connections)

    async def connect():
        return pending_connections.pop(0)

    return connect


async def run_import(harness, *connections):
    return await typed_import.run(
        {}, {}, "run-1", source=harness["source"], connect=connector(*connections), scanner="scanner-bin"
    )


async def test_new_release_is_built_checked_granted_and_published(harness):
    current = recorded(OLD_ID, "current", {"practitioner": 5})
    older_by_field = {"release_id": OLDER_ID, "schema_name": release_schema_name(OLDER_ID)}
    lock = FakeConnection(releases=[current, recorded(OLDER_ID, "previous")], dropped=older_by_field)
    summary = await run_import(harness, lock)
    release_id = harness["observed"].vector_sha256
    schema = release_schema_name(release_id)
    assert summary["status"] == "published" and summary["schema"] == schema
    assert (summary["previous_release_id"], summary["dropped_release_id"]) == (OLD_ID, OLDER_ID)
    assert summary["row_counts"]["network"] == 7 and summary["row_counts"]["practitioner"] == 5
    assert summary["rows"] == sum(summary["row_counts"].values())
    assert set(summary["unresolved_counts"]) == set(release_sql.UNRESOLVED_QUERIES)
    assert set(summary["seconds"]) == {"observe", "download", "stage", "finish", "check", "publish", "addresses"}
    assert summary["address_rows"] == 0 and summary["address_refresh"]["status"] == "queued"
    assert harness["staged"] == [(schema, "scanner-bin", typed_import.STAGE_CONCURRENCY)]
    assert harness["source"].kept == {release_id, OLD_ID}

    statements = lock.statements
    assert statements[0] == "SELECT pg_try_advisory_lock($1)"
    assert statements[1].startswith('CREATE TABLE IF NOT EXISTS "mrf".cms_npd_release')
    assert statements[2] == 'GRANT SELECT ON "mrf".cms_npd_release TO "api_reader"'
    assert statements[3] == 'SELECT release_id, schema_name, status, row_counts FROM "mrf".cms_npd_release'
    ordered_statements = [
        f'CREATE SCHEMA "{schema}"',
        f"SET LOCAL maintenance_work_mem = '{release_sql.MAINTENANCE_WORK_MEM}'",
        "SELECT count(*) FROM network",
        f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "api_reader"',
        "DELETE FROM \"mrf\".cms_npd_release WHERE status = 'previous' RETURNING release_id, schema_name",
        f'DROP SCHEMA IF EXISTS "{release_schema_name(OLDER_ID)}" CASCADE',
        'DROP TABLE IF EXISTS "mrf".cms_npd_address_stage',
        'GRANT SELECT ON "mrf".cms_npd_address TO "api_reader"',
    ]
    assert [statements.index(statement) for statement in ordered_statements] == sorted(
        statements.index(statement) for statement in ordered_statements
    )
    assert lock.closed

    phases = [phase for _, phase, unit, *_ in harness["progress"] if unit == "phase"]
    assert phases == [
        f"cms-npd-typed-{name}" for name in ("observe", "download", "stage", "finish", "check", "publish", "addresses")
    ]
    file_progress = [(done, total) for _, phase, unit, done, total, _ in harness["progress"] if unit == "files"]
    assert file_progress == [(done, 8) for done in range(1, 9)]


async def test_first_release_keeps_only_itself(harness, monkeypatch):
    monkeypatch.delenv("HLTHPRT_DB_READER_USER")
    lock = FakeConnection()
    summary = await run_import(harness, lock)
    assert (summary["previous_release_id"], summary["dropped_release_id"]) == (None, None)
    assert harness["source"].kept == {harness["observed"].vector_sha256}
    schema = release_schema_name(harness["observed"].vector_sha256)
    assert not any(statement.startswith("GRANT") for statement in lock.statements)
    drops = [statement for statement in lock.statements if statement.startswith("DROP SCHEMA")]
    assert drops == [f'DROP SCHEMA IF EXISTS "{schema}" CASCADE']  # only the pre-COPY reset of its own candidate
    insert = next(statement for statement in lock.statements if statement.startswith("INSERT"))
    assert "VALUES ($1, $2, 'current', $3, now(), $4, $5::jsonb, $6::jsonb, $7::jsonb)" in insert


async def test_busy_lock_refuses_and_closes(harness):
    lock = FakeConnection(locked=False)
    with pytest.raises(CmsNpdTypedImportError) as caught:
        await run_import(harness, lock)
    assert caught.value.control_error_code == "cms_npd_typed_import_in_progress"
    assert lock.closed and lock.statements == ["SELECT pg_try_advisory_lock($1)"]


async def test_current_release_is_unchanged_without_download(harness):
    current = recorded(
        harness["observed"].vector_sha256,
        "current",
        {"provider_address": 1, "provider_address_refresh": 1, "provider_address_build": BUILD_VERSION},
    )
    lock = FakeConnection(releases=[current])
    summary = await run_import(harness, lock)
    assert summary["status"] == "unchanged" and summary["schema"] == release_schema_name(summary["release_id"])
    assert set(summary["seconds"]) == {"observe"} and harness["staged"] == [] and harness["source"].kept is None


@pytest.mark.parametrize(
    ("recorded_release", "code"),
    [
        (lambda release_id: recorded(release_id, "previous"), "cms_npd_typed_release_is_previous"),
        (
            lambda release_id: {**recorded(OLD_ID, "current"), "schema_name": release_schema_name(release_id)},
            "cms_npd_typed_schema_collision",
        ),
    ],
)
async def test_previous_or_colliding_release_is_refused(harness, recorded_release, code):
    lock = FakeConnection(releases=[recorded_release(harness["observed"].vector_sha256)])
    with pytest.raises(CmsNpdTypedImportError) as caught:
        await run_import(harness, lock)
    assert caught.value.control_error_code == code and harness["staged"] == [] and lock.closed


@pytest.mark.parametrize("failure", ["stage", "empty_table"])
async def test_failed_candidate_is_dropped_on_a_fresh_connection(harness, monkeypatch, failure):
    async def failing_stage(plans, *_args, **_kwargs):
        if failure == "stage":
            raise CmsNpdTypedImportError("cms_npd_typed_scanner_failed", "synthetic")
        return {table: 0 for plan in plans for table in plan.tables}

    monkeypatch.setattr(typed_import, "stage_files", failing_stage)
    lock, cleanup = FakeConnection(), FakeConnection()
    with pytest.raises(CmsNpdTypedImportError) as caught:
        await run_import(harness, lock, cleanup)
    expected = "cms_npd_typed_scanner_failed" if failure == "stage" else "cms_npd_typed_table_empty"
    assert caught.value.control_error_code == expected
    schema = release_schema_name(harness["observed"].vector_sha256)
    assert (
        cleanup.statements
        == [
            "BEGIN",
            "SET LOCAL lock_timeout = '250ms'",
            f'DROP SCHEMA IF EXISTS "{schema}" CASCADE',
            "COMMIT",
        ]
        and cleanup.closed
    )
    assert lock.closed and not any("IN SCHEMA" in statement for statement in lock.statements)
    assert not any(statement.startswith("INSERT") for statement in lock.statements)


async def test_schema_lifecycle_statements_run_in_their_transactions():
    connection = FakeConnection()
    await release_sql.create_release_schema(connection, "cms_npd_x")
    assert connection.statements[:4] == [
        "BEGIN",
        'DROP SCHEMA IF EXISTS "cms_npd_x" CASCADE',
        'CREATE SCHEMA "cms_npd_x"',
        'SET LOCAL search_path TO "cms_npd_x"',
    ]
    assert connection.statements[-1] == "COMMIT" and len(connection.statements) == 5 + len(TABLE_STATEMENTS)

    connection = FakeConnection()
    counts_by_name, network_rows = await release_sql.unresolved_counts(connection, "cms_npd_x")
    assert connection.statements[:2] == ["BEGIN {'readonly': True}", 'SET LOCAL search_path TO "cms_npd_x"']
    assert counts_by_name == dict.fromkeys(release_sql.UNRESOLVED_QUERIES, 0) and network_rows == 7


async def test_publish_without_previous_returns_nothing_and_identifiers_are_validated(monkeypatch):
    release_by_field = {
        "release_id": "a" * 64,
        "schema": "cms_npd_a",
        "generated_at": "2026-01-02",
        "run_id": "",
        "row_counts": {},
        "unresolved_counts": {},
        "files": {"f": {"etag": '"e"'}},
    }
    assert await release_sql.publish(FakeConnection(), "mrf", release_by_field) is None
    for identifier in ('bad"name', "1abc", "x" * 64):
        with pytest.raises(CmsNpdTypedImportError) as caught:
            release_sql.quoted(identifier)
        assert caught.value.control_error_code == "cms_npd_typed_identifier_invalid"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "control_1")
    assert release_sql.control_schema() == "control_1"
    connection = FakeConnection(releases=[recorded(OLD_ID, "current", {"practitioner": 3})])
    assert (await release_sql.release_rows(connection, "control_1"))["current"]["row_counts"] == {"practitioner": 3}


def test_artifact_root_uses_the_configured_or_temporary_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", str(tmp_path / "durable"))
    assert typed_import._artifact_root() == tmp_path / "durable" / "cms-npd-typed"
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT")
    monkeypatch.setattr(typed_import.tempfile, "gettempdir", lambda: str(tmp_path / "scratch"))
    assert typed_import._artifact_root().is_dir()
    assert typed_import._artifact_root() == tmp_path / "scratch" / "cms-npd-typed"


def test_scanner_binary_is_required(monkeypatch):
    monkeypatch.setattr(typed_import, "_ptg2_rust_scanner_binary", lambda: None)
    with pytest.raises(CmsNpdTypedImportError) as caught:
        typed_import._scanner_binary()
    assert caught.value.control_error_code == "cms_npd_typed_scanner_missing"
    monkeypatch.setattr(typed_import, "_ptg2_rust_scanner_binary", lambda: "/opt/scanner")
    assert typed_import._scanner_binary() == "/opt/scanner"


async def test_default_connection_uses_the_application_database_url(monkeypatch):
    import db.models

    application_url = URL.create(
        "postgresql+asyncpg", username="app", password="example", host="db.example.test", database="app"
    )

    class FakeDatabase:
        engine = None

        async def connect(self):
            self.engine = type("Engine", (), {"url": application_url})

    connected_dsns = []

    async def fake_connect(*, dsn):
        connected_dsns.append(dsn)
        return "connection"

    monkeypatch.setattr(db.models, "db", FakeDatabase())
    monkeypatch.setattr(typed_import.asyncpg, "connect", fake_connect)
    assert await typed_import.connect_default() == "connection"
    db.models.db.connect = None  # an already connected engine is reused
    assert await typed_import.connect_default() == "connection"
    expected = application_url.set(drivername="postgresql").render_as_string(hide_password=False)
    assert connected_dsns == [expected] * 2


def test_http_source_observes_and_downloads_through_the_source_module(tmp_path, monkeypatch):
    calls = []

    def fake_observe(*, client, base_url):
        calls.append(("observe", base_url, client.timeout.connect))
        return "observed"

    def fake_download(root, observed, *, base_url, parallel):
        calls.append(("download", root, observed, base_url, parallel))
        return root / "release"

    monkeypatch.setattr(typed_import.source_module, "observe_release", fake_observe)
    monkeypatch.setattr(typed_import.source_module, "download_release", fake_download)
    source = typed_import.HttpSource(tmp_path, base_url="https://downloads.example.test")
    assert source.observe() == "observed"
    assert source.fetch("observed") == tmp_path / "release"
    assert calls == [
        ("observe", "https://downloads.example.test", 30.0),
        ("download", tmp_path, "observed", "https://downloads.example.test", typed_import.DOWNLOAD_PARALLEL),
    ]
    typed_import.HttpSource(tmp_path / "empty").prune(set())  # no releases directory yet: nothing to do


async def test_release_table_creation_skips_the_grant_without_a_reader(monkeypatch):
    monkeypatch.delenv("HLTHPRT_DB_READER_USER", raising=False)
    connection = FakeConnection()
    await release_sql.ensure_release_table(connection, "mrf")
    assert connection.statements[0].startswith('CREATE TABLE IF NOT EXISTS "mrf".cms_npd_release')
    assert _grants(connection) == []


def _grants(connection):
    return [statement for statement in connection.statements if statement.startswith("GRANT")]


async def test_readers_are_copied(harness):
    lock = FakeConnection(grantees=["api_reader", "web_reader", None])  # the env reader is listed once
    await run_import(harness, lock)
    schema = release_schema_name(harness["observed"].vector_sha256)
    readers = '"api_reader", "web_reader", PUBLIC'
    assert _grants(lock) == [
        f'GRANT SELECT ON "mrf".cms_npd_release TO {readers}',
        f'GRANT USAGE ON SCHEMA "{schema}" TO {readers}',
        f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO {readers}',
        f'GRANT SELECT ON "mrf".cms_npd_address TO {readers}',
    ]
    assert lock.reader_relations and set(lock.reader_relations) == {'"mrf".entity_address_unified'}


async def test_env_reader_is_added(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "api_reader")
    connection = FakeConnection(grantees=["web_reader"])
    assert await release_sql.api_readers(connection, "mrf") == ['"web_reader"', '"api_reader"']


@pytest.mark.parametrize(("address_table", "granted"), [(True, 3), (False, 2)])
async def test_unchanged_repairs_grants(harness, address_table, granted):
    release_id = harness["observed"].vector_sha256
    current_by_field = {
        **recorded(release_id, "current"),
        "row_counts": {"provider_address": 1, "provider_address_refresh": 1, "provider_address_build": BUILD_VERSION},
    }
    lock = FakeConnection(releases=[current_by_field], address_table=address_table, grantees=["web_reader"])
    summary = await typed_import._unchanged(lock, "mrf", current_by_field, {})
    readers, schema = '"web_reader", "api_reader"', release_schema_name(release_id)
    statements = [
        f'GRANT USAGE ON SCHEMA "{schema}" TO {readers}',
        f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO {readers}',
        f'GRANT SELECT ON "mrf".cms_npd_address TO {readers}',
    ]
    assert _grants(lock) == statements[:granted]
    assert summary["addresses_pending"] is not address_table


async def test_catalog_names_are_quoted(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_READER_USER", "web-reader")  # already granted: not validated again
    connection = FakeConnection(grantees=["web-reader", 'odd"name'])
    assert await release_sql.api_readers(connection, "mrf") == ['"web-reader"', '"odd""name"']


class _ContendedDropConnection(FakeConnection):
    def __init__(self, failures):
        super().__init__()
        self.failures = list(failures)

    async def execute(self, sql, *args):
        await super().execute(sql, *args)
        if sql.startswith("DROP SCHEMA") and self.failures:
            raise self.failures.pop(0)


async def test_drop_schema_uses_subsecond_lock_timeout_and_bounded_retry(monkeypatch):
    assert release_sql.DROP_LOCK_TIMEOUT == "250ms"
    sleep_delays = []

    async def fake_sleep(delay):
        sleep_delays.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    connection = _ContendedDropConnection([asyncpg.exceptions.LockNotAvailableError("lock timeout")])
    await release_sql.drop_schema(connection, "cms_npd_0123456789abcdef", max_attempts=3, base_delay=0.05)
    assert connection.statements == [
        "BEGIN",
        "SET LOCAL lock_timeout = '250ms'",
        'DROP SCHEMA IF EXISTS "cms_npd_0123456789abcdef" CASCADE',
        "ROLLBACK",
        "BEGIN",
        "SET LOCAL lock_timeout = '250ms'",
        'DROP SCHEMA IF EXISTS "cms_npd_0123456789abcdef" CASCADE',
        "COMMIT",
    ]
    assert sleep_delays == [0.05]

    exhausted = _ContendedDropConnection([asyncpg.exceptions.LockNotAvailableError("lock timeout")] * 2)
    with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
        await release_sql.drop_schema(exhausted, "cms_npd_0123456789abcdef", max_attempts=2, base_delay=0.05)
    assert sleep_delays == [0.05, 0.05]

    other = _ContendedDropConnection([RuntimeError("unrelated")])
    with pytest.raises(RuntimeError, match="unrelated"):
        await release_sql.drop_schema(other, "cms_npd_0123456789abcdef", max_attempts=3, base_delay=0.05)
    assert other.statements.count("SET LOCAL lock_timeout = '250ms'") == 1
