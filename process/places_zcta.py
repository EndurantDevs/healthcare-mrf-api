# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import datetime
import hashlib
import os
import re
import tempfile
from pathlib import PurePath
from typing import Any

from aiocsv import AsyncDictReader
from aiofiles import open as async_text_open
from arq import create_pool

from db.models import PricingPlacesZcta, db
from process.control_cancel import raise_if_cancelled
from process.ext.utils import (
    download_it_and_save,
    ensure_database,
    make_class,
    my_init_db,
    print_time_info,
    push_objects,
)
from process.places_zcta_handoff import (
    cleanup_places_attempt,
    handoff_places_stage,
    is_protected_places_publication_enabled,
)
from process.redis_config import build_redis_settings
from process.reference_family_result_generation import (
    publish_local_reference_family_generation,
)
from process.serialization import deserialize_job, serialize_job
from process.stage_grant_helpers import mirror_stage_table_grants, verify_published_table_select_grants

PLACES_ZCTA_QUEUE_NAME = "arq:PlacesZcta"
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
DEFAULT_DOWNLOAD_URL = "https://chronicdata.cdc.gov/api/views/qnzd-25i4/rows.csv?accessType=DOWNLOAD"
SOURCE_DOWNLOAD_CHUNK_SIZE = 10 * 1024 * 1024
DEFAULT_BATCH_SIZE = 5000
DEFAULT_TEST_ROWS = 1500
DEFAULT_MIN_ROWS = 1000
ZIP5_TOKEN = re.compile(r"(?<!\d)(\d{5})(?!\d)")


def _env_positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
        return value if value > 0 else default
    except TypeError, ValueError:
        return default


def _normalize_import_id(raw: str | None) -> str:
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return datetime.datetime.now().strftime("%Y%m%d")


def _archived_identifier(name: str, suffix: str = "_old") -> str:
    candidate = f"{name}{suffix}"
    if len(candidate) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return candidate
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(suffix) - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}{suffix}"


def _safe_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _safe_int(value: Any) -> int | None:
    text = _safe_text(value)
    if not text:
        return None
    try:
        return int(float(text.replace(",", "")))
    except TypeError, ValueError:
        return None


def _safe_float(value: Any) -> float | None:
    text = _safe_text(value)
    if not text:
        return None
    try:
        return float(text.replace(",", ""))
    except TypeError, ValueError:
        return None


def _normalize_zcta(raw: Any) -> str | None:
    text = _safe_text(raw)
    if not text:
        return None
    matches = ZIP5_TOKEN.findall(text)
    if matches:
        return matches[-1]
    digits = "".join(ch for ch in text if ch.isdigit())
    if len(digits) < 5:
        return None
    return digits[-5:]


def _build_places_record(row: dict[str, Any], latest_year: int) -> dict[str, Any] | None:
    year = _safe_int(row.get("Year"))
    if year != latest_year:
        return None

    zcta = _normalize_zcta(row.get("LocationID") or row.get("LocationName"))
    if not zcta:
        return None

    measure_id = _safe_text(row.get("MeasureId") or row.get("MeasureID"))
    if not measure_id:
        return None

    measure_name = _safe_text(row.get("Measure")) or _safe_text(row.get("Short_Question_Text"))

    return {
        "zcta": zcta,
        "year": year,
        "measure_id": measure_id,
        "measure_name": measure_name,
        "data_value": _safe_float(row.get("Data_Value")),
        "low_ci": _safe_float(row.get("Low_Confidence_Limit")),
        "high_ci": _safe_float(row.get("High_Confidence_Limit")),
        "data_value_type": _safe_text(row.get("Data_Value_Type") or row.get("DataValueTypeID")),
        "source": _safe_text(row.get("DataSource")) or "CDC PLACES",
        "updated_at": datetime.datetime.utcnow(),
    }


async def _detect_latest_year(csv_path: str) -> int:
    latest_year: int | None = None

    async with async_text_open(csv_path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle, delimiter=",")
        async for row in reader:
            year = _safe_int(row.get("Year"))
            if year is None:
                continue
            if latest_year is None or year > latest_year:
                latest_year = year

    if latest_year is None:
        raise RuntimeError("CDC PLACES file has no valid Year values")
    return latest_year


async def _flush_places_rows(
    place_by_key: dict[tuple[str, int, str], dict[str, Any]],
    target_cls,
) -> int:
    if not place_by_key:
        return 0
    rows = list(place_by_key.values())
    place_by_key.clear()
    await push_objects(rows, target_cls, rewrite=True, use_copy=False)
    return len(rows)


async def _read_places_rows(
    csv_path: str,
    *,
    latest_year: int,
    target_cls,
    batch_size: int,
    test_mode: bool,
    test_row_limit: int,
    ctx,
    task,
) -> tuple[int, int]:
    """Read, deduplicate, and persist the selected PLACES year."""
    place_by_key: dict[tuple[str, int, str], dict[str, Any]] = {}
    processed_rows = 0
    accepted_rows = 0
    matched_rows = 0
    async with async_text_open(csv_path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle, delimiter=",")
        async for source_row in reader:
            processed_rows += 1
            place_record = _build_places_record(source_row, latest_year)
            if not place_record:
                continue
            matched_rows += 1
            key = (
                place_record["zcta"],
                place_record["year"],
                place_record["measure_id"],
            )
            place_by_key[key] = place_record
            if len(place_by_key) >= batch_size:
                await raise_if_cancelled(ctx, task)
                accepted_rows += await _flush_places_rows(
                    place_by_key,
                    target_cls,
                )
            if test_mode and matched_rows >= test_row_limit:
                break
    await raise_if_cancelled(ctx, task)
    accepted_rows += await _flush_places_rows(place_by_key, target_cls)
    return processed_rows, accepted_rows


async def _prepare_places_attempt(ctx, task):
    """Isolate controlled attempts while preserving the manual load/finish workflow."""
    context = ctx.setdefault("context", {})
    if "test_mode" in task:
        ctx["context"]["test_mode"] = bool(task.get("test_mode"))
    test_mode = bool(ctx["context"].get("test_mode", False))
    if is_protected_places_publication_enabled() and (test_mode or not ctx["context"].get("_control_attempt_id")):
        raise RuntimeError("Protected PLACES publication requires a complete controlled attempt")

    await ensure_database(test_mode)
    attempt_id = context.get("_control_attempt_id")
    if not attempt_id:
        return ctx, make_class(PricingPlacesZcta, ctx["import_date"])
    context["run"] = 0
    ctx["import_date"] = hashlib.sha256(str(attempt_id).encode()).hexdigest()[:20]
    target_cls = make_class(PricingPlacesZcta, ctx["import_date"])
    await _create_places_stage(target_cls, context=context)
    db_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    ctx["context"]["_places_incumbent_oid"] = await db.scalar(
        "SELECT to_regclass(:relation)::oid::bigint", relation=f"{db_schema}.pricing_places_zcta"
    )
    return ctx, target_cls


async def import_places_zcta_data(ctx, task=None):
    """Process and finalize one isolated places-to-ZCTA import attempt."""
    task = task or {}
    await raise_if_cancelled(ctx, task)
    try:
        ctx, target_cls = await _prepare_places_attempt(ctx, task)
        return await _load_places_attempt(ctx, task, target_cls)
    except Exception, asyncio.CancelledError:
        await cleanup_places_attempt(db, ctx)
        raise


async def _load_places_attempt(ctx, task, target_cls):
    """Load one source and publish only an explicitly controlled attempt."""
    test_mode = bool(ctx["context"].get("test_mode", False))

    batch_size = _env_positive_int("HLTHPRT_PLACES_ZCTA_BATCH_SIZE", DEFAULT_BATCH_SIZE)
    test_row_limit = _env_positive_int("HLTHPRT_PLACES_ZCTA_TEST_ROWS", DEFAULT_TEST_ROWS)
    source_url = os.getenv("HLTHPRT_PLACES_ZCTA_DOWNLOAD_URL", DEFAULT_DOWNLOAD_URL)

    with tempfile.TemporaryDirectory() as tmpdirname:
        tmp_filename = str(PurePath(str(tmpdirname), "places_zcta.csv"))
        await download_it_and_save(
            source_url,
            tmp_filename,
            chunk_size=SOURCE_DOWNLOAD_CHUNK_SIZE,
            cache_dir="/tmp",
        )

        latest_year = await _detect_latest_year(tmp_filename)
        processed_rows, accepted_rows = await _read_places_rows(
            tmp_filename,
            latest_year=latest_year,
            target_cls=target_cls,
            batch_size=batch_size,
            test_mode=test_mode,
            test_row_limit=test_row_limit,
            ctx=ctx,
            task=task,
        )

    if accepted_rows <= 0:
        raise RuntimeError(f"CDC PLACES import produced no rows for latest year={latest_year}; aborting stage publish")

    ctx["context"]["audit"] = {
        "source_url": source_url,
        "latest_year": latest_year,
        "processed_rows": processed_rows,
        "accepted_rows": accepted_rows,
    }
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1

    print(f"PLACES ZCTA import done: latest_year={latest_year} processed={processed_rows:,} accepted={accepted_rows:,}")
    await raise_if_cancelled(ctx, task)
    if ctx["context"].get("_control_attempt_id"):
        return await publish_places_zcta_generation(ctx)


process_data = import_places_zcta_data
process_data.__name__ = "process_data"


async def startup(ctx):  # pragma: no cover
    """Initialize resources required by the places worker."""
    await my_init_db(db)
    ctx["context"] = {}
    ctx["context"]["start"] = datetime.datetime.utcnow()
    ctx["context"]["run"] = 0
    ctx["context"]["test_mode"] = False
    await ensure_database(False)
    if is_protected_places_publication_enabled():
        return
    ctx["import_date"] = _normalize_import_id(os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE"))
    stage_cls = make_class(PricingPlacesZcta, ctx["import_date"])
    db_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {db_schema};")
    await db.status(f"DROP TABLE IF EXISTS {db_schema}.{stage_cls.__tablename__};")
    await _create_places_stage(stage_cls)


async def _create_places_stage(stage_cls, *, context=None):
    """Create an attempt-owned stage without replacing an existing relation."""
    db_schema = os.getenv("HLTHPRT_DB_SCHEMA") or "mrf"

    await db.status(f"CREATE SCHEMA IF NOT EXISTS {db_schema};")
    await db.create_table(stage_cls.__table__, checkfirst=False)
    if context is not None:
        context["_places_stage_oid"] = await db.scalar(
            "SELECT to_regclass(:relation)::oid::bigint", relation=f"{db_schema}.{stage_cls.__tablename__}"
        )
        context["_places_stage_schema"] = db_schema
        context["_places_stage_table"] = stage_cls.__tablename__

    if hasattr(stage_cls, "__my_index_elements__") and stage_cls.__my_index_elements__:
        await db.status(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {stage_cls.__tablename__}_idx_primary "
            f"ON {db_schema}.{stage_cls.__tablename__} "
            f"({', '.join(stage_cls.__my_index_elements__)});"
        )


async def _is_table_available(schema: str, table_name: str) -> bool:
    exists = await db.scalar(f"SELECT to_regclass('{schema}.{table_name}');")
    return bool(exists)


async def _validated_places_stage_rows(stage_cls, db_schema: str, context) -> int:
    """Require the expected stage and its minimum viable row count."""
    if not await _is_table_available(db_schema, stage_cls.__tablename__):
        raise RuntimeError(
            f"Staging table {db_schema}.{stage_cls.__tablename__} is missing; cannot finalize PLACES publish."
        )

    stage_rows = int(await db.scalar(f"SELECT COUNT(*) FROM {db_schema}.{stage_cls.__tablename__};") or 0)
    min_rows = _env_positive_int("HLTHPRT_PLACES_ZCTA_MIN_ROWS", DEFAULT_MIN_ROWS)

    if context.get("test_mode"):
        print(f"PLACES ZCTA test mode: staged rows={stage_rows:,}")
    elif stage_rows < min_rows:
        raise RuntimeError(
            f"PLACES ZCTA stage row count {stage_rows:,} is below minimum {min_rows:,}; aborting publish."
        )
    return stage_rows


async def _create_places_stage_indexes(stage_cls, db_schema: str) -> None:
    """Create the configured additional indexes before PLACES cutover."""
    async with db.transaction():
        if hasattr(PricingPlacesZcta, "__my_additional_indexes__") and PricingPlacesZcta.__my_additional_indexes__:
            for position, index in enumerate(PricingPlacesZcta.__my_additional_indexes__):
                staged_name = _places_stage_index_name(stage_cls.__tablename__, position)
                using = f"USING {index.get('using')} " if index.get("using") else ""
                where_clause = f" WHERE {index.get('where')}" if index.get("where") else ""
                create_index_sql = (
                    f"CREATE INDEX IF NOT EXISTS {staged_name} "
                    f"ON {db_schema}.{stage_cls.__tablename__} {using}"
                    f"({', '.join(index.get('index_elements'))}){where_clause};"
                )
                print(create_index_sql)
                await db.status(create_index_sql)


def _places_stage_index_name(stage_table: str, position: int) -> str:
    name = f"{stage_table}_idx_{position}"
    if len(name.encode("utf-8")) > POSTGRES_IDENTIFIER_MAX_LENGTH:
        raise RuntimeError("PLACES stage index name exceeds PostgreSQL's identifier limit")
    return name


async def publish_places_zcta_generation(ctx):
    """Finalize the places run and publish its archive indexes."""
    import_date = ctx.get("import_date")
    context = ctx.get("context") or {}
    if not context.get("run"):
        print("No PLACES ZCTA jobs ran in this worker session; skipping shutdown finalization.")
        return
    await ensure_database(bool(context.get("test_mode")))
    db_schema = os.getenv("HLTHPRT_DB_SCHEMA") if os.getenv("HLTHPRT_DB_SCHEMA") else "mrf"
    stage_cls = make_class(PricingPlacesZcta, import_date)
    stage_rows = await _validated_places_stage_rows(stage_cls, db_schema, context)
    await _create_places_stage_indexes(stage_cls, db_schema)
    await db.execute_ddl(f"ANALYZE {db_schema}.{stage_cls.__tablename__};")
    if is_protected_places_publication_enabled():
        return await handoff_places_stage(
            db, ctx, schema=db_schema, table_name=stage_cls.__tablename__, row_count=stage_rows
        )

    async def archive_index(index_name: str) -> str:
        """Archive one canonical index before renaming its staged replacement."""
        archived_name = _archived_identifier(index_name)
        await db.status(f"DROP INDEX IF EXISTS {db_schema}.{archived_name};")
        await db.status(f"ALTER INDEX IF EXISTS {db_schema}.{index_name} RENAME TO {archived_name};")
        return archived_name

    expected_select_by_table = await mirror_stage_table_grants(
        db, str(db_schema), ((str(stage_cls.__main_table__), str(stage_cls.__tablename__)),)
    )
    async with db.transaction():
        table = stage_cls.__main_table__
        await db.status(f"DROP TABLE IF EXISTS {db_schema}.{table}_old;")
        await db.status(f"ALTER TABLE IF EXISTS {db_schema}.{table} RENAME TO {table}_old;")
        await db.status(f"ALTER TABLE IF EXISTS {db_schema}.{stage_cls.__tablename__} RENAME TO {table};")

        await archive_index(f"{table}_idx_primary")
        await db.status(
            f"ALTER INDEX IF EXISTS {db_schema}.{stage_cls.__tablename__}_idx_primary RENAME TO {table}_idx_primary;"
        )

        for position, index in enumerate(PricingPlacesZcta.__my_additional_indexes__):
            index_name = index.get("name", "_".join(index.get("index_elements")))
            await archive_index(f"{table}_idx_{index_name}")
            await db.status(
                f"ALTER INDEX IF EXISTS {db_schema}.{_places_stage_index_name(stage_cls.__tablename__, position)} "
                f"RENAME TO {table}_idx_{index_name};"
            )
        await publish_local_reference_family_generation(
            db,
            importer_id="places-zcta",
            schema_name=db_schema,
        )
    await verify_published_table_select_grants(db, str(db_schema), expected_select_by_table)

    print_time_info(context.get("start"))
    context["run"] = 0


shutdown = publish_places_zcta_generation
shutdown.__name__ = "shutdown"


async def main(test_mode: bool = False):  # pragma: no cover
    """Run the places-to-ZCTA import entry point."""
    redis = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    payload = {"test_mode": bool(test_mode)}
    await redis.enqueue_job("process_data", payload, _queue_name=PLACES_ZCTA_QUEUE_NAME)


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(main(bool("--test" in os.sys.argv)))
