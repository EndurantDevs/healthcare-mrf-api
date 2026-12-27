# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import datetime
import importlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in __import__("sys").path:
    __import__("sys").path.insert(0, str(ROOT))

pytest.importorskip("sqlalchemy")


@pytest.fixture
def places_module():
    return importlib.import_module("process.places_zcta")


@pytest.mark.parametrize(
    "value,expected",
    [
        ("60654", "60654"),
        ("USZCTA5 60654", "60654"),
        ("060654", "60654"),
        (None, None),
        ("", None),
    ],
)
def test_normalize_zcta(value, expected, places_module):
    assert places_module._normalize_zcta(value) == expected


def test_worker_aliases_preserve_registered_function_names(places_module):
    assert places_module.process_data.__name__ == "process_data"
    assert places_module.shutdown.__name__ == "shutdown"


def test_stage_index_names_fit_maximum_supported_import_id(places_module):
    stage = "pricing_places_zcta_" + "a" * 32
    names = [places_module._places_stage_index_name(stage, position) for position in range(3)]
    assert len(set(names)) == 3
    assert all(len(name.encode()) <= 63 for name in names)
    with pytest.raises(RuntimeError, match="identifier limit"):
        places_module._places_stage_index_name(stage + "abcdefgh", 0)


def test_build_places_record_filters_latest_year(places_module):
    place_by_field = {
        "Year": "2025",
        "LocationID": "USZCTA5 60654",
        "MeasureId": "CSMOKING",
        "Measure": "Current smoking among adults aged >=18 years",
        "Data_Value": "11.2",
        "Low_Confidence_Limit": "9.5",
        "High_Confidence_Limit": "13.1",
        "Data_Value_Type": "Crude prevalence",
        "DataSource": "CDC PLACES",
    }
    record = places_module._build_places_record(place_by_field, latest_year=2025)
    assert record is not None
    assert record["zcta"] == "60654"
    assert record["year"] == 2025
    assert record["measure_id"] == "CSMOKING"
    assert record["data_value"] == 11.2
    assert places_module._build_places_record(place_by_field, latest_year=2024) is None


@pytest.mark.asyncio
async def test_process_data_dedupes_rows_latest_year(monkeypatch, places_module, tmp_path):
    csv_path = tmp_path / "places.csv"
    csv_path.write_text(
        "Year,LocationID,MeasureId,Measure,Data_Value,Low_Confidence_Limit,High_Confidence_Limit,Data_Value_Type,DataSource\n"
        "2025,60654,CSMOKING,Smoking A,10,8,12,Crude prevalence,CDC PLACES\n"
        "2025,60654,CSMOKING,Smoking B,11,9,13,Crude prevalence,CDC PLACES\n"
        "2025,60654,BPHIGH,High blood pressure,20,18,22,Crude prevalence,CDC PLACES\n"
        "2024,60654,OLD,Old measure,1,1,1,Crude prevalence,CDC PLACES\n",
        encoding="utf-8",
    )

    async def _fake_download(_url, target_path, **_kwargs):
        Path(target_path).write_text(csv_path.read_text(encoding="utf-8"), encoding="utf-8")

    push_by_field = {}

    async def _fake_push(rows, cls, **kwargs):
        push_by_field["rows"] = list(rows)
        push_by_field["cls"] = cls
        push_by_field["kwargs"] = kwargs

    monkeypatch.setattr(places_module, "download_it_and_save", _fake_download)
    monkeypatch.setattr(places_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        places_module, "make_class", lambda _cls, suffix: SimpleNamespace(__tablename__=f"pricing_places_zcta_{suffix}")
    )
    monkeypatch.setattr(places_module, "push_objects", _fake_push)
    monkeypatch.setattr(places_module, "_create_places_stage", AsyncMock())
    monkeypatch.setattr(places_module.db, "scalar", AsyncMock(return_value=15))
    publish = AsyncMock()
    monkeypatch.setattr(places_module, "publish_places_zcta_generation", publish)

    job_context_by_field = {"import_date": "20260319", "context": {}}
    await places_module.process_data(job_context_by_field, {"test_mode": False})

    assert push_by_field["cls"].__tablename__ == "pricing_places_zcta_20260319"
    assert push_by_field["kwargs"] == {"rewrite": True, "use_copy": False}
    assert len(push_by_field["rows"]) == 2
    by_measure = {measure_row["measure_id"]: measure_row for measure_row in push_by_field["rows"]}
    assert by_measure["CSMOKING"]["measure_name"] == "Smoking B"
    assert by_measure["CSMOKING"]["data_value"] == 11.0
    assert by_measure["BPHIGH"]["data_value"] == 20.0
    assert job_context_by_field["context"]["audit"]["latest_year"] == 2025
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_process_data_honors_test_row_limit(monkeypatch, places_module, tmp_path):
    csv_path = tmp_path / "places_limit.csv"
    csv_path.write_text(
        "Year,LocationID,MeasureId,Measure,Data_Value,Low_Confidence_Limit,High_Confidence_Limit,Data_Value_Type,DataSource\n"
        "2025,60654,M1,Measure 1,1,1,1,Crude prevalence,CDC PLACES\n"
        "2025,60654,M2,Measure 2,2,1,3,Crude prevalence,CDC PLACES\n"
        "2025,60654,M3,Measure 3,3,2,4,Crude prevalence,CDC PLACES\n",
        encoding="utf-8",
    )

    async def _fake_download(_url, target_path, **_kwargs):
        Path(target_path).write_text(csv_path.read_text(encoding="utf-8"), encoding="utf-8")

    pushed_rows = []

    async def _fake_push(rows, _cls, **_kwargs):
        pushed_rows.extend(rows)

    monkeypatch.setattr(places_module, "download_it_and_save", _fake_download)
    monkeypatch.setattr(places_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        places_module, "make_class", lambda _cls, _suffix: SimpleNamespace(__tablename__="pricing_places_zcta_test")
    )
    monkeypatch.setattr(places_module, "push_objects", _fake_push)
    monkeypatch.setattr(places_module, "_create_places_stage", AsyncMock())
    monkeypatch.setattr(places_module.db, "scalar", AsyncMock(return_value=15))
    monkeypatch.setattr(places_module, "publish_places_zcta_generation", AsyncMock())
    monkeypatch.setattr(places_module, "DEFAULT_TEST_ROWS", 2)

    job_context_by_field = {"import_date": "20260319", "context": {}}
    await places_module.process_data(job_context_by_field, {"test_mode": True})

    assert len(pushed_rows) == 2
    assert {measure_row["measure_id"] for measure_row in pushed_rows} == {"M1", "M2"}


@pytest.mark.asyncio
@pytest.mark.parametrize("is_controlled", [False, True])
async def test_stage_creation_never_drops_or_reuses_existing_stage(monkeypatch, places_module, is_controlled):
    create_calls = []
    status_calls = []

    monkeypatch.setattr(places_module, "my_init_db", AsyncMock())
    monkeypatch.setattr(places_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        places_module,
        "make_class",
        lambda cls, suffix: SimpleNamespace(
            __main_table__=cls.__tablename__,
            __tablename__=f"{cls.__tablename__}_{suffix}",
            __table__=SimpleNamespace(name=f"{cls.__tablename__}_{suffix}", schema="mrf"),
            __my_index_elements__=["zcta", "year", "measure_id"],
        ),
    )
    monkeypatch.setattr(
        places_module.db,
        "create_table",
        AsyncMock(side_effect=lambda table, **_kw: create_calls.append(table.name)),
    )
    monkeypatch.setattr(
        places_module.db,
        "status",
        AsyncMock(side_effect=lambda stmt: status_calls.append(stmt)),
    )
    stage = places_module.make_class(places_module.PricingPlacesZcta, "20260319")
    scalar = AsyncMock(return_value=101)
    monkeypatch.setattr(places_module.db, "scalar", scalar)
    context = {} if is_controlled else None
    await places_module._create_places_stage(stage, context=context)
    if is_controlled:
        assert context == {
            "_places_stage_oid": 101,
            "_places_stage_schema": "mrf",
            "_places_stage_table": stage.__tablename__,
        }
        scalar.assert_awaited_once_with(
            "SELECT to_regclass(:relation)::oid::bigint", relation=f"mrf.{stage.__tablename__}"
        )
    else:
        scalar.assert_not_awaited()
    assert create_calls == ["pricing_places_zcta_20260319"]
    places_module.db.create_table.assert_awaited_once_with(stage.__table__, checkfirst=False)
    assert not any("DROP" in stmt for stmt in status_calls)
    assert any("CREATE UNIQUE INDEX" in stmt for stmt in status_calls)


@pytest.mark.asyncio
async def test_startup_does_not_touch_stage_tables(monkeypatch, places_module):
    monkeypatch.setenv("HLTHPRT_PLACES_ZCTA_PROTECTED_PUBLICATION", "true")
    monkeypatch.setattr(places_module, "my_init_db", AsyncMock())
    monkeypatch.setattr(places_module, "ensure_database", AsyncMock())
    stage = AsyncMock()
    monkeypatch.setattr(places_module, "_create_places_stage", stage)
    worker_context_by_field = {}
    await places_module.startup(worker_context_by_field)
    stage.assert_not_awaited()
    assert worker_context_by_field["context"]["run"] == 0
    assert "import_date" not in worker_context_by_field


@pytest.mark.asyncio
async def test_shutdown_aborts_when_stage_rows_below_min(monkeypatch, places_module):
    monkeypatch.setattr(places_module, "ensure_database", AsyncMock())
    monkeypatch.setattr(
        places_module,
        "make_class",
        lambda cls, suffix: SimpleNamespace(
            __main_table__=cls.__tablename__,
            __tablename__=f"{cls.__tablename__}_{suffix}",
        ),
    )
    monkeypatch.setattr(places_module, "_is_table_available", AsyncMock(return_value=True))
    monkeypatch.setattr(places_module.db, "scalar", AsyncMock(return_value=12))
    monkeypatch.setattr(places_module, "DEFAULT_MIN_ROWS", 500)

    shutdown_context_by_field = {
        "import_date": "20260319",
        "context": {
            "run": 1,
            "start": datetime.datetime.utcnow(),
            "test_mode": False,
        },
    }

    with pytest.raises(RuntimeError, match="below minimum"):
        await places_module.shutdown(shutdown_context_by_field)


@pytest.mark.asyncio
async def test_main_enqueues_process_data_job(monkeypatch, places_module):
    fake_pool = SimpleNamespace(enqueue_job=AsyncMock())
    monkeypatch.setattr(places_module, "create_pool", AsyncMock(return_value=fake_pool))
    monkeypatch.setattr(places_module, "build_redis_settings", lambda: ("settings", "redis://localhost"))

    await places_module.main(test_mode=True)

    fake_pool.enqueue_job.assert_awaited_once_with(
        "process_data",
        {"test_mode": True},
        _queue_name=places_module.PLACES_ZCTA_QUEUE_NAME,
    )


@pytest.mark.asyncio
async def test_read_places_rows_reads_accented_text_exactly(places_module, monkeypatch, tmp_path):
    """Accented measure names in a file longer than one read chunk must not repeat or shift any characters."""
    source_rows = [(f"{10000 + number}", f"M{number:05d}", f"Prévalence señor {number:05d}") for number in range(10000)]
    csv_path = tmp_path / "places.csv"
    csv_path.write_text(
        "Year,LocationID,MeasureId,Measure,Data_Value\n"
        + "".join(f"2025,{zcta},{measure_id},{measure},12.5\n" for zcta, measure_id, measure in source_rows),
        encoding="utf-8-sig",
    )
    staged_rows = []

    async def capture_rows(rows, *_args, **_kwargs):
        staged_rows.extend(rows)

    monkeypatch.setattr(places_module, "push_objects", capture_rows)
    monkeypatch.setattr(places_module, "raise_if_cancelled", AsyncMock())

    assert await places_module._detect_latest_year(str(csv_path)) == 2025
    await places_module._read_places_rows(
        str(csv_path),
        latest_year=2025,
        target_cls=object,
        batch_size=1000,
        test_mode=False,
        test_row_limit=0,
        ctx={},
        task={},
    )

    assert [
        (staged["zcta"], staged["measure_id"], staged["measure_name"], staged["data_value"]) for staged in staged_rows
    ] == [(zcta, measure_id, measure, 12.5) for zcta, measure_id, measure in source_rows]
