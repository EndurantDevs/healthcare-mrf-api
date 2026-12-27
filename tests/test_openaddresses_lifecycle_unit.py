import asyncio
import importlib
import json
from unittest.mock import AsyncMock

import pytest

from process.control_cancel import ImportCancelledError

openaddresses = importlib.import_module("process.openaddresses")
control_imports = importlib.import_module("api.control_imports")


class _PublicationTransaction:
    """Keep this lifecycle double independent of native database authority."""

    async def __aenter__(self):
        return None

    async def __aexit__(self, *_exc):
        return False


class _PublicationDatabase:
    """Supply the existing staged-row counts and publication transaction double."""

    async def scalar(self, stmt, **_params):
        if "WHERE zip5 IS NULL" in stmt:
            return 0
        return 3

    async def execute_ddl(self, _stmt):
        return None

    async def status(self, _stmt, **_params):
        return None

    def transaction(self):
        return _PublicationTransaction()


@pytest.mark.asyncio
async def test_openaddresses_task_import_id_controls_stage_suffix():
    context_by_field = {"context": {}, "import_date": "old"}

    await openaddresses.process_data(
        context_by_field,
        {"publish_only": True, "import_id": "oa-dev-2026/06/19"},
    )

    assert context_by_field["import_date"] == "oadev20260619"
    assert context_by_field["context"]["import_date"] == "oadev20260619"
    assert context_by_field["context"]["publish_only"] is True


@pytest.mark.asyncio
async def test_openaddresses_rejects_conflicting_explicit_import_id_aliases():
    with pytest.raises(ValueError, match="Conflicting OpenAddresses import identities"):
        await openaddresses.process_data(
            {"context": {}, "import_date": "startup"},
            {
                "run_id": "control-run-a",
                "import_id": "explicit-run-b",
                "stage_suffix": "explicit-run-c",
            },
        )

    with pytest.raises(ValueError, match="Conflicting OpenAddresses import identities"):
        await openaddresses.process_data(
            {"context": {}, "import_date": "startup"},
            {"import_id": "explicit-run-b", "control_import_id": "control-run-c"},
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("task", [{"run_id": "---"}, {"import_id": "///"}])
async def test_openaddresses_rejects_empty_normalized_import_id(task):
    with pytest.raises(ValueError, match="Invalid OpenAddresses import identity"):
        await openaddresses.process_data(
            {"context": {}, "import_date": "startup"},
            task,
        )


@pytest.mark.asyncio
async def test_openaddresses_shutdown_uses_job_import_id_from_shared_context(monkeypatch):
    """Verify openaddresses shutdown uses job import id from shared context."""
    seen_by_field = {}
    create_indexes = AsyncMock()
    complete_generation = AsyncMock()
    native_enrollment = AsyncMock()
    finish_enrollment = AsyncMock()

    async def fake_ensure_database(_test_mode):
        return None

    async def is_table_present(schema, table_name):
        if table_name == "openaddresses_geocode_oadev20260619":
            seen_by_field["table_exists"] = (schema, table_name)
            return True
        return False

    async def published_generations(_schema):
        return []

    async def refresh_archive_geocodes(**_kwargs):
        return openaddresses.OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)

    async def restore_zip_codes(**_kwargs):
        return openaddresses.OpenAddressesZipRestoreStats()

    monkeypatch.setattr(openaddresses, "ensure_database", fake_ensure_database)
    monkeypatch.setattr(openaddresses, "_is_table_present", is_table_present)
    monkeypatch.setattr(openaddresses, "_published_recovery_generations", published_generations)
    monkeypatch.setattr(openaddresses, "_create_indexes", create_indexes)
    monkeypatch.setattr(openaddresses, "refresh_archive_geocodes_from_openaddresses_sharded", refresh_archive_geocodes)
    monkeypatch.setattr(openaddresses, "restore_openaddresses_zips", restore_zip_codes)
    monkeypatch.setattr(openaddresses, "_complete_published_generation", complete_generation)
    monkeypatch.setattr(openaddresses, "prepare_local_native_input_publication", native_enrollment)
    monkeypatch.setattr(openaddresses, "finish_local_native_input_publication", finish_enrollment)
    monkeypatch.setattr(openaddresses, "db", _PublicationDatabase())
    monkeypatch.setattr(openaddresses, "print_time_info", lambda _started_at: None)
    await openaddresses.shutdown(
        {
            "import_date": "startupwrong",
            "context": {
                "run": 1,
                "test_mode": False,
                "min_rows": 1,
                "import_date": "oadev20260619",
            },
        }
    )
    assert seen_by_field["table_exists"] == ("mrf", "openaddresses_geocode_oadev20260619")
    create_indexes.assert_awaited_once_with("openaddresses_geocode_oadev20260619", "mrf")
    native_enrollment.assert_awaited_once_with(
        None,
        ledger_schema="mrf",
        relations=(("openaddresses_geocode", "openaddresses_geocode_oadev20260619"),),
    )
    finish_enrollment.assert_awaited_once_with(None, prepared=native_enrollment.return_value)
    assert complete_generation.await_args.kwargs["import_id"] == "oadev20260619"


@pytest.mark.asyncio
async def test_openaddresses_shutdown_is_idempotent_after_stage_publish(monkeypatch):
    calls = []

    async def fake_ensure_database(_test_mode):
        calls.append("ensure_database")

    async def is_table_present(_schema, table_name):
        return table_name == openaddresses.OpenAddressesGeocode.__main_table__

    async def published_generations(_schema):
        return []

    async def relation_comment(_schema, _table_name):
        return openaddresses._completed_generation_marker_comment("oadev20260619", 41)

    async def relation_oid(_schema, _table_name):
        return 41

    monkeypatch.setattr(openaddresses, "ensure_database", fake_ensure_database)
    monkeypatch.setattr(openaddresses, "_is_table_present", is_table_present)
    monkeypatch.setattr(openaddresses, "_published_recovery_generations", published_generations)
    monkeypatch.setattr(openaddresses, "_relation_comment", relation_comment)
    monkeypatch.setattr(openaddresses, "_relation_oid", relation_oid)

    await openaddresses.shutdown(
        {
            "import_date": "oadev20260619",
            "context": {
                "run": 1,
                "openaddresses_stage_published": True,
            },
        }
    )

    assert calls == ["ensure_database"]


@pytest.mark.asyncio
async def test_openaddresses_load_file_stops_when_control_run_cancelled(tmp_path):
    class FakeRedis:
        async def get(self, key):
            assert key == "cancel:run_1"
            return "1"

    path = tmp_path / "source.geojson"
    path.write_text(
        json.dumps(
            {
                "type": "Feature",
                "properties": {
                    "number": "123",
                    "street": "Main Street",
                    "region": "TX",
                    "postcode": "78701",
                },
                "geometry": {"type": "Point", "coordinates": [-97.7431, 30.2672]},
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ImportCancelledError):
        await openaddresses._load_file(
            path,
            settings=openaddresses._FileLoadSettings(
                stage_cls=object,
                batch_size=5000,
                ctx={"redis": FakeRedis()},
                task={"run_id": "run_1"},
            ),
        )


def test_openaddresses_operator_registration():
    adapter = control_imports._SINGLE_JOB_ADAPTERS["openaddresses"]

    assert adapter["queue"] == "arq:OpenAddresses"
    assert adapter["target_module"] == "process.openaddresses"
    assert adapter["target_function"] == "process_data"
    assert "openaddresses" in control_imports._CANCELABLE_IMPORTERS


@pytest.mark.parametrize(
    ("raw_value", "expected_value"),
    [
        (None, 1.5),
        ("invalid", 1.5),
        ("0", 1.5),
        ("2.75", 2.75),
    ],
)
def test_openaddresses_float_environment_guard(
    monkeypatch,
    raw_value,
    expected_value,
):
    environment_name = "HLTHPRT_OPENADDRESSES_TEST_FLOAT"
    if raw_value is None:
        monkeypatch.delenv(environment_name, raising=False)
    else:
        monkeypatch.setenv(environment_name, raw_value)

    assert openaddresses._env_float(environment_name, 1.5) == expected_value


@pytest.mark.parametrize(
    ("raw_value", "default", "expected_value"),
    [
        (None, True, True),
        ("yes", False, True),
        ("off", True, False),
    ],
)
def test_openaddresses_boolean_environment_guard(
    monkeypatch,
    raw_value,
    default,
    expected_value,
):
    environment_name = "HLTHPRT_OPENADDRESSES_TEST_FLAG"
    if raw_value is None:
        monkeypatch.delenv(environment_name, raising=False)
    else:
        monkeypatch.setenv(environment_name, raw_value)

    assert openaddresses._is_env_flag_enabled(environment_name, default) is expected_value


def test_openaddresses_identifier_helpers_are_stable_and_bounded():
    short_identifier = "short_name"
    long_identifier = "table_" + ("x" * 100)

    assert openaddresses._bounded_identifier(short_identifier) == short_identifier
    assert len(openaddresses._bounded_identifier(long_identifier)) == 63
    assert len(openaddresses._archived_identifier(long_identifier)) == 63
    assert openaddresses._archived_identifier(long_identifier).endswith("_old")


@pytest.mark.parametrize(
    ("raw_status", "expected_count"),
    [
        (None, 0),
        (7, 7),
        ("12", 12),
        ("UPDATE 5", 5),
        ("unknown", 0),
    ],
)
def test_openaddresses_status_count_accepts_database_status_shapes(
    raw_status,
    expected_count,
):
    assert openaddresses._status_count(raw_status) == expected_count


def test_openaddresses_address_component_helpers_fail_closed():
    assert openaddresses._normalize_house_number(None) is None
    assert openaddresses._normalize_house_number("Building A-12") == "buildinga12"
    assert openaddresses._normalize_house_number("---") is None
    assert openaddresses._street_after_house(None) is None
    assert openaddresses._street_after_house("Main Street") == "Main Street"
    assert openaddresses._valid_us_coordinate("invalid", -90) is None
    assert openaddresses._valid_us_coordinate(90, -90) is None
    assert openaddresses._source_state("ca/example") is None
    assert openaddresses._source_updated("invalid") is None


def test_openaddresses_lookup_params_reject_incomplete_and_non_us_addresses():
    assert openaddresses.lookup_params_from_address({}) is None
    assert (
        openaddresses.lookup_params_from_address(
            {
                "first_line": "1 Main Street",
                "country_code": "CA",
                "state_name": "Ontario",
                "postal_code": "K1A 0B1",
            }
        )
        is None
    )
    assert (
        openaddresses.lookup_params_from_address(
            {
                "first_line": "1 Main Street",
                "country_code": "US",
                "postal_code": "78701",
            }
        )
        is None
    )


def test_openaddresses_source_filter_and_task_bounds(monkeypatch):
    source_items = [
        {"source": "ca/on", "layer": "addresses"},
        {"source": "us/tx", "layer": "buildings"},
        {"source": "us/ca", "layer": "addresses", "output": {"output": False}},
        {"source": "us/ny", "layer": "addresses", "output": {"output": True}},
    ]
    monkeypatch.setenv(
        "HLTHPRT_OPENADDRESSES_LOCAL_FILES",
        "/tmp/first.geojson, /tmp/second.geojson",
    )

    assert openaddresses._us_data_items(source_items) == [source_items[3]]
    assert openaddresses._local_files_from_task({}) == []
    assert openaddresses._local_files_from_task({"local_files": "/tmp/one.geojson, /tmp/two.geojson"}) == [
        openaddresses.Path("/tmp/one.geojson"),
        openaddresses.Path("/tmp/two.geojson"),
    ]
    assert (
        openaddresses._task_or_env_int_range(
            {"workers": 99},
            "workers",
            "HLTHPRT_OPENADDRESSES_WORKERS",
            2,
            minimum=1,
            maximum=8,
        )
        == 8
    )
    assert openaddresses._is_task_flag_enabled({"enabled": "yes"}, "enabled")
    assert not openaddresses._is_task_flag_enabled({"enabled": "off"}, "enabled", default=True)


@pytest.mark.asyncio
async def test_openaddresses_rejects_test_limits_when_not_in_test_mode():
    with pytest.raises(ValueError, match="require test_mode=True"):
        await openaddresses._load_openaddresses_data(
            {"context": {"test_mode": False}},
            {"test_file_limit": 2},
            object,
            object,
        )
    with pytest.raises(ValueError, match="require test_mode=True"):
        await openaddresses._load_openaddresses_data(
            {"context": {"test_mode": False}},
            {"test_row_limit": 50},
            object,
            object,
        )


@pytest.mark.asyncio
async def test_openaddresses_publish_refuses_bounded_or_sliced_live_schema(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    ensure_db = AsyncMock()
    monkeypatch.setattr(openaddresses, "ensure_database", ensure_db)

    for context_fields in (
        {"run": 1, "test_mode": True},
        {"run": 1, "test_mode": False, "bounded_or_sliced": True},
    ):
        with pytest.raises(RuntimeError, match="Refusing to publish bounded or sliced OpenAddresses run"):
            await openaddresses.publish_openaddresses_generation({"context": context_fields})
    ensure_db.assert_not_awaited()

    openaddresses._require_safe_openaddresses_publish_target(
        {"run": 1, "bounded_or_sliced": True},
        "mrf_sandbox",
    )


@pytest.mark.asyncio
async def test_openaddresses_resets_per_job_context_and_forwards_schema_override(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    make_class_calls: list[tuple[type, str, str | None]] = []
    real_make_class = openaddresses.make_class

    def recording_make_class(model_cls, table_suffix, schema_override=None):
        make_class_calls.append((model_cls, table_suffix, schema_override))
        return real_make_class(model_cls, table_suffix, schema_override=schema_override)

    monkeypatch.setattr(openaddresses, "make_class", recording_make_class)
    monkeypatch.setattr(openaddresses, "ensure_database", AsyncMock())
    monkeypatch.setattr(openaddresses, "_publication_retry_state", AsyncMock(return_value=None))
    monkeypatch.setattr(openaddresses, "_prepare_stage_table", AsyncMock())
    monkeypatch.setattr(openaddresses, "_prepare_zip_recovery_table", AsyncMock())
    monkeypatch.setattr(
        openaddresses,
        "_load_openaddresses_data",
        AsyncMock(return_value={"processed_files": 0, "processed_rows": 0, "accepted_rows": 0}),
    )

    shared_context_by_key = {"context": {"run": 0}, "import_date": "startup"}
    await openaddresses.process_data(
        shared_context_by_key,
        {"import_id": "job1", "schema": "mrf_sandbox", "load_only": True},
    )
    assert shared_context_by_key["context"].get("target_schema") == "mrf_sandbox"
    assert shared_context_by_key["context"].get("load_only") is True
    assert [call[2] for call in make_class_calls[-2:]] == ["mrf_sandbox", "mrf_sandbox"]

    await openaddresses.process_data(shared_context_by_key, {"import_id": "job2"})
    assert "target_schema" not in shared_context_by_key["context"]
    assert "load_only" not in shared_context_by_key["context"]
    assert "publish_only" not in shared_context_by_key["context"]
    assert [call[2] for call in make_class_calls[-2:]] == ["mrf", "mrf"]


def test_make_class_keeps_distinct_schemas_isolated_for_same_import_id():
    sandbox_cls = openaddresses.make_class(
        openaddresses.OpenAddressesGeocode, "schemaiso1", schema_override="mrf_sandbox"
    )
    live_cls = openaddresses.make_class(openaddresses.OpenAddressesGeocode, "schemaiso1", schema_override="mrf")
    assert sandbox_cls.__table__.schema == "mrf_sandbox"
    assert live_cls.__table__.schema == "mrf"
    assert sandbox_cls.__table__ is not live_cls.__table__


@pytest.mark.asyncio
async def test_openaddresses_publish_only_refuses_bounded_stage_across_restarts(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    marked_statements: list[str] = []

    class RecordingDb:
        async def status(self, stmt, **_params):
            marked_statements.append(str(stmt))
            return "COMMENT"

        async def scalar(self, stmt, **_params):
            if "obj_description" in str(stmt):
                return openaddresses._OPENADDRESSES_BOUNDED_STAGE_COMMENT
            return 1000

    monkeypatch.setattr(openaddresses, "db", RecordingDb())
    monkeypatch.setattr(openaddresses, "ensure_database", AsyncMock())
    monkeypatch.setattr(openaddresses, "_publication_retry_state", AsyncMock(return_value=None))
    monkeypatch.setattr(openaddresses, "_prepare_stage_table", AsyncMock())
    monkeypatch.setattr(openaddresses, "_prepare_zip_recovery_table", AsyncMock())
    monkeypatch.setattr(openaddresses, "_is_table_present", AsyncMock(return_value=True))

    async def fake_bounded_load(ctx, _task, _stage_cls, _recovery_cls):
        ctx["context"]["bounded_or_sliced"] = True
        return {"processed_files": 1, "processed_rows": 1000, "accepted_rows": 1000}

    monkeypatch.setattr(openaddresses, "_load_openaddresses_data", fake_bounded_load)
    load_context_by_name = {"context": {"run": 0}, "import_date": "startup"}
    await openaddresses.process_data(
        load_context_by_name,
        {"import_id": "subset1", "load_only": True, "test_mode": False},
    )
    assert any(
        "COMMENT ON TABLE" in sql and openaddresses._OPENADDRESSES_BOUNDED_STAGE_COMMENT in sql
        for sql in marked_statements
    )

    restarted_context_by_name = {"context": {"run": 0}, "import_date": "restarted"}
    await openaddresses.process_data(
        restarted_context_by_name,
        {"import_id": "subset1", "publish_only": True},
    )
    with pytest.raises(RuntimeError, match="Refusing to publish bounded or sliced OpenAddresses run into live schema"):
        await openaddresses.publish_openaddresses_generation(restarted_context_by_name)
