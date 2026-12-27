# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

from __future__ import annotations

import asyncio
import csv
import datetime
import hashlib
import json
import logging
import math
import os
import re
import secrets
import shutil
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp
from aiocsv import AsyncDictReader
from aiofile import async_open
from aiofiles import open as async_text_open
from arq import Retry, create_pool

try:
    import ptg2_address_canon as _native_csv
except ImportError:
    _native_csv = None

from db.connection import db
from db.maintenance import has_matching_primary_key
from db.models import (
    CodeCatalog,
    CodeCrosswalk,
    PricingPrescription,
    PricingProviderPrescription,
    PricingProviderPrescriptionAutocomplete,
)
from db.prescription_autocomplete_rollup_sql import (
    order_staged_provider_prescriptions,
    prescription_autocomplete_rollup_insert_sql,
    prescription_autocomplete_source_fingerprint_sql,
)
from process.claims_pricing import _find_dataset
from process.control_lifecycle import (
    ControlRunFailureRecorded,
    control_run_failure_guard,
    has_control_run_ended,
    mark_control_run,
)
from process.entity_address_cutover_contract import wait_for_publication_lock
from process.ext.utils import (
    download_it_and_save,
    ensure_database,
    get_http_client,
    get_import_schema,
    make_class,
    push_objects,
    return_checksum,
)
from process.live_progress import enqueue_live_progress
from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

# CMS CSV rows can exceed Python's default field limit.
_csv_limit = sys.maxsize
while True:
    try:
        csv.field_size_limit(_csv_limit)
        break
    except OverflowError:
        _csv_limit = _csv_limit // 10


CATALOG_URL = "https://data.cms.gov/data.json"

PROVIDER_DRUG_LANDING_PAGE = (
    "https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/"
    "medicare-part-d-prescribers-by-provider-and-drug"
)
DRUG_SPENDING_LANDING_PAGE = (
    "https://data.cms.gov/summary-statistics-on-use-and-payments/medicare-medicaid-spending-by-drug/"
    "medicare-part-d-spending-by-drug"
)

RX_INTERNAL_CODE_SYSTEM = "HP_RX_CODE"


TEST_PROVIDER_DRUG_ROW_LIMIT = 10000
TEST_DRUG_SPENDING_ROW_LIMIT = 2000
TEST_MAX_DOWNLOAD_BYTES = 25 * 1024 * 1024
IMPORT_BATCH_SIZE = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_IMPORT_BATCH_SIZE", os.getenv("HLTHPRT_CLAIMS_IMPORT_BATCH_SIZE", "100000"))),
    100,
)
DOWNLOAD_RETRIES = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_DOWNLOAD_RETRIES", os.getenv("HLTHPRT_CLAIMS_DOWNLOAD_RETRIES", "3"))), 1
)
ROW_PROGRESS_INTERVAL_SECONDS = max(
    float(os.getenv("HLTHPRT_DRUG_CLAIMS_ROW_PROGRESS_SECONDS", os.getenv("HLTHPRT_CLAIMS_ROW_PROGRESS_SECONDS", "2"))),
    0.5,
)
DRUG_CLAIMS_USE_PROXY = os.getenv(
    "HLTHPRT_DRUG_CLAIMS_USE_PROXY", os.getenv("HLTHPRT_CLAIMS_USE_PROXY", "false")
).strip().lower() in {"1", "true", "yes", "on"}


def _is_env_enabled(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on", "y"}


DRUG_CLAIMS_QUEUE_NAME = "arq:DrugClaims"
DRUG_CLAIMS_FINISH_QUEUE_NAME = "arq:DrugClaims_finish"
DRUG_CLAIMS_CHUNK_TARGET_MB = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_CHUNK_TARGET_MB", os.getenv("HLTHPRT_CLAIMS_CHUNK_TARGET_MB", "128"))), 4
)
DRUG_CLAIMS_CHUNK_TARGET_BYTES = DRUG_CLAIMS_CHUNK_TARGET_MB * 1024 * 1024
DRUG_CLAIMS_FINISH_RETRY_SECONDS = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_FINISH_RETRY_SECONDS", os.getenv("HLTHPRT_CLAIMS_FINISH_RETRY_SECONDS", "15"))),
    1,
)
DRUG_CLAIMS_REDIS_TTL_SECONDS = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_REDIS_TTL_SECONDS", os.getenv("HLTHPRT_CLAIMS_REDIS_TTL_SECONDS", "172800"))),
    3600,
)
DRUG_CLAIMS_WORKDIR = os.getenv(
    "HLTHPRT_DRUG_CLAIMS_WORKDIR", os.getenv("HLTHPRT_CLAIMS_WORKDIR", "/tmp/healthporta_claims")
)
DRUG_CLAIMS_KEEP_WORKDIR = _is_env_enabled(
    "HLTHPRT_DRUG_CLAIMS_KEEP_WORKDIR",
    default=_is_env_enabled("HLTHPRT_CLAIMS_KEEP_WORKDIR", default=False),
)
DRUG_CLAIMS_DOWNLOAD_CONCURRENCY = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_DOWNLOAD_CONCURRENCY", os.getenv("HLTHPRT_CLAIMS_DOWNLOAD_CONCURRENCY", "3"))), 1
)
DRUG_CLAIMS_PREFER_STREAM_DOWNLOAD = _is_env_enabled("HLTHPRT_DRUG_CLAIMS_PREFER_STREAM_DOWNLOAD", default=True)
DRUG_CLAIMS_DEFER_STAGE_INDEXES = _is_env_enabled(
    "HLTHPRT_DRUG_CLAIMS_DEFER_STAGE_INDEXES",
    default=_is_env_enabled("HLTHPRT_CLAIMS_DEFER_STAGE_INDEXES", default=True),
)
DRUG_CLAIMS_DB_DEADLOCK_RETRIES = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_DB_DEADLOCK_RETRIES", os.getenv("HLTHPRT_CLAIMS_DB_DEADLOCK_RETRIES", "6"))), 1
)
DRUG_CLAIMS_DB_DEADLOCK_BASE_DELAY_SECONDS = max(
    float(
        os.getenv(
            "HLTHPRT_DRUG_CLAIMS_DB_DEADLOCK_BASE_DELAY_SECONDS",
            os.getenv("HLTHPRT_CLAIMS_DB_DEADLOCK_BASE_DELAY_SECONDS", "0.25"),
        )
    ),
    0.05,
)
DRUG_CLAIMS_PROVIDER_DRUG_MAX_BUCKETS = max(
    int(
        os.getenv(
            "HLTHPRT_DRUG_CLAIMS_PROVIDER_DRUG_MAX_BUCKETS", os.getenv("HLTHPRT_CLAIMS_PROVIDER_DRUG_MAX_BUCKETS", "64")
        )
    ),
    1,
)
DRUG_CLAIMS_MARK_DONE_RETRIES = max(
    int(os.getenv("HLTHPRT_DRUG_CLAIMS_MARK_DONE_RETRIES", os.getenv("HLTHPRT_CLAIMS_MARK_DONE_RETRIES", "8"))),
    1,
)
DRUG_CLAIMS_MARK_DONE_RETRY_BASE_SECONDS = max(
    float(
        os.getenv(
            "HLTHPRT_DRUG_CLAIMS_MARK_DONE_RETRY_BASE_SECONDS",
            os.getenv("HLTHPRT_CLAIMS_MARK_DONE_RETRY_BASE_SECONDS", "0.5"),
        )
    ),
    0.05,
)
DRUG_CLAIMS_MARK_DONE_RETRY_MAX_SECONDS = max(
    float(
        os.getenv(
            "HLTHPRT_DRUG_CLAIMS_MARK_DONE_RETRY_MAX_SECONDS",
            os.getenv("HLTHPRT_CLAIMS_MARK_DONE_RETRY_MAX_SECONDS", "10"),
        )
    ),
    DRUG_CLAIMS_MARK_DONE_RETRY_BASE_SECONDS,
)

DRUG_CLAIMS_MIN_YEAR = max(int(os.getenv("HLTHPRT_DRUG_CLAIMS_MIN_YEAR", "2023")), 2013)
DRUG_CLAIMS_MAX_YEAR = max(int(os.getenv("HLTHPRT_DRUG_CLAIMS_MAX_YEAR", "2023")), DRUG_CLAIMS_MIN_YEAR)
DRUG_CLAIMS_YEAR_WINDOW = tuple(range(DRUG_CLAIMS_MIN_YEAR, DRUG_CLAIMS_MAX_YEAR + 1))
MAX_NPI = 9_999_999_999

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ALNUM_NORMALIZER_RE = re.compile(r"[^A-Z0-9]+")
_DIGITS_ONLY_RE = re.compile(r"[^0-9]+")


def _sanitize_identifier(value: str | None, fallback: str, field_name: str) -> str:
    text = (value or "").strip()
    if not text:
        return fallback
    if _IDENTIFIER_RE.fullmatch(text):
        return text
    logger.warning("Invalid %s=%r; using %r", field_name, value, fallback)
    return fallback


RX_CROSSWALK_SOURCE = str(os.getenv("HLTHPRT_RX_CROSSWALK_SOURCE", "hybrid")).strip().lower() or "hybrid"
if RX_CROSSWALK_SOURCE not in {"hybrid", "snapshot", "live"}:
    logger.warning("Unsupported HLTHPRT_RX_CROSSWALK_SOURCE=%r; falling back to 'hybrid'", RX_CROSSWALK_SOURCE)
    RX_CROSSWALK_SOURCE = "hybrid"
RX_CROSSWALK_LIVE_FALLBACK = _is_env_enabled("HLTHPRT_RX_CROSSWALK_LIVE_FALLBACK", default=True)
RX_CROSSWALK_CONFIDENCE_MIN = max(
    min(float(os.getenv("HLTHPRT_RX_CROSSWALK_CONFIDENCE_MIN", "0.85")), 1.0),
    0.0,
)
RX_CROSSWALK_BATCH_SIZE = max(int(os.getenv("HLTHPRT_RX_CROSSWALK_BATCH_SIZE", "5000")), 100)
RX_CROSSWALK_MAX_NDC_PER_CODE = max(int(os.getenv("HLTHPRT_RX_CROSSWALK_MAX_NDC_PER_CODE", "5")), 1)
RX_CROSSWALK_MAX_RXNORM_PER_CODE = max(int(os.getenv("HLTHPRT_RX_CROSSWALK_MAX_RXNORM_PER_CODE", "5")), 1)
RX_CROSSWALK_LIVE_MAX_CODES = max(int(os.getenv("HLTHPRT_RX_CROSSWALK_LIVE_MAX_CODES", "400")), 0)
RX_CROSSWALK_LIVE_MAX_PRODUCTS_PER_CODE = max(
    int(os.getenv("HLTHPRT_RX_CROSSWALK_LIVE_MAX_PRODUCTS_PER_CODE", "12")),
    1,
)
RX_CROSSWALK_LIVE_CONCURRENCY = max(int(os.getenv("HLTHPRT_RX_CROSSWALK_LIVE_CONCURRENCY", "8")), 1)
RX_CROSSWALK_LIVE_TIMEOUT_SECONDS = max(float(os.getenv("HLTHPRT_RX_CROSSWALK_LIVE_TIMEOUT_SECONDS", "12")), 1.0)

RX_CROSSWALK_SNAPSHOT_SCHEMA = _sanitize_identifier(
    os.getenv("HLTHPRT_RX_CROSSWALK_SNAPSHOT_SCHEMA", "rx_data"),
    "rx_data",
    "HLTHPRT_RX_CROSSWALK_SNAPSHOT_SCHEMA",
)
RX_CROSSWALK_SNAPSHOT_PRODUCT_TABLE = _sanitize_identifier(
    os.getenv("HLTHPRT_RX_CROSSWALK_SNAPSHOT_PRODUCT_TABLE", "product"),
    "product",
    "HLTHPRT_RX_CROSSWALK_SNAPSHOT_PRODUCT_TABLE",
)
RX_CROSSWALK_SNAPSHOT_PACKAGE_TABLE = _sanitize_identifier(
    os.getenv("HLTHPRT_RX_CROSSWALK_SNAPSHOT_PACKAGE_TABLE", "package"),
    "package",
    "HLTHPRT_RX_CROSSWALK_SNAPSHOT_PACKAGE_TABLE",
)
RX_CROSSWALK_LIVE_BASE_URL = (
    str(
        os.getenv("HLTHPRT_RX_CROSSWALK_LIVE_BASE_URL", os.getenv("HLTHPRT_DRUG_API_BASE_URL", "http://127.0.0.1:8087"))
    )
    .strip()
    .rstrip("/")
)


@dataclass(frozen=True)
class DatasetConfig:
    key: str
    landing_page: str
    row_limit_test: int


@dataclass(frozen=True)
class SnapshotSourceLayout:
    schema: str
    product_table: str
    package_table: str
    rxnorm_join_sql: str
    rxnorm_source_sql: str
    package_join_sql: str
    ndc_source_sql: str


@dataclass(frozen=True)
class SnapshotStageTables:
    hp_rx_codes: str
    snapshot_codes: str
    crosswalk_candidates: str

    def drop_order(self) -> tuple[str, str, str]:
        """Return child-first stage-table cleanup order."""

        return (
            self.crosswalk_candidates,
            self.snapshot_codes,
            self.hp_rx_codes,
        )


@dataclass(frozen=True)
class ExternalCrosswalkTarget:
    hp_code: str
    code_system: str
    code: str
    display_name: str | None
    confidence: float
    crosswalk_source: str


@dataclass(frozen=True)
class DrugClaimsStartRequest:
    test_mode: bool
    import_id: str
    run_id: str
    stage_suffix: str
    redis: Any
    test_row_limits: dict[str, int] = field(default_factory=dict)
    test_max_download_bytes: int | None = None


@dataclass(frozen=True)
class DrugClaimsWorkspace:
    work_dir: Path
    downloads_dir: Path
    chunks_root: Path


@dataclass(frozen=True)
class DrugClaimsFinalizeRequest:
    test_mode: bool
    import_id: str
    run_id: str
    stage_suffix: str
    schema: str
    redis: Any
    manifest: dict[str, Any]
    expected_chunks: int
    finalize_lock_token: str = field(
        default_factory=lambda: secrets.token_hex(16),
        compare=False,
        repr=False,
    )


DATASETS = (
    DatasetConfig("provider_drug", PROVIDER_DRUG_LANDING_PAGE, TEST_PROVIDER_DRUG_ROW_LIMIT),
    DatasetConfig("drug_spending", DRUG_SPENDING_LANDING_PAGE, TEST_DRUG_SPENDING_ROW_LIMIT),
)
DATASET_BY_KEY = {dataset.key: dataset for dataset in DATASETS}


def _normalize_run_id(run_id: str | None) -> str:
    if run_id:
        normalized = "".join(ch if ch.isalnum() or ch in {"-", "_"} else "_" for ch in str(run_id))
        normalized = normalized.strip("_")
        if normalized:
            return normalized
    token = secrets.token_hex(4)
    return f"{datetime.datetime.utcnow().strftime('%Y%m%d%H%M%S')}_{token}"


def _state_key(run_id: str, suffix: str) -> str:
    return f"drug_claims:{run_id}:{suffix}"


def _run_dir(import_id: str, run_id: str) -> Path:
    return Path(DRUG_CLAIMS_WORKDIR) / import_id / run_id


def _manifest_path(work_dir: Path) -> Path:
    return work_dir / "manifest.json"


def _read_manifest(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def _write_manifest(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=True, indent=2, sort_keys=True)


def _staging_classes(stage_suffix: str, schema: str) -> dict[str, type]:
    return {
        cls.__name__: make_class(cls, stage_suffix, schema_override=schema)
        for cls in (
            PricingPrescription,
            PricingProviderPrescription,
            PricingProviderPrescriptionAutocomplete,
        )
    }


def _chunk_job_id(run_id: str, dataset_key: str, source_index: int, reporting_year: int, chunk_index: int) -> str:
    return f"drug_claims_chunk_{run_id}_{dataset_key}_{reporting_year}_{source_index}_{chunk_index}"


def _safe_int(raw: Any, default: int = 0) -> int:
    if raw is None:
        return default
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        return int(raw)
    except TypeError, ValueError:
        return default


async def _init_run_state(redis, run_id: str, total_chunks: int) -> None:
    total_key = _state_key(run_id, "total_chunks")
    done_key = _state_key(run_id, "done_chunks")
    lock_key = _state_key(run_id, "finalize_lock")
    finalized_key = _state_key(run_id, "finalized")

    await redis.delete(total_key, done_key, lock_key, finalized_key)
    await redis.set(total_key, str(total_chunks))
    await redis.expire(total_key, DRUG_CLAIMS_REDIS_TTL_SECONDS)
    await redis.sadd(done_key, "__init__")
    await redis.srem(done_key, "__init__")
    await redis.expire(done_key, DRUG_CLAIMS_REDIS_TTL_SECONDS)


async def _increment_total_chunks(redis, run_id: str, delta: int) -> None:
    if delta <= 0:
        return
    total_key = _state_key(run_id, "total_chunks")
    await redis.incrby(total_key, int(delta))
    await redis.expire(total_key, DRUG_CLAIMS_REDIS_TTL_SECONDS)


async def _mark_chunk_done(redis, run_id: str, chunk_id: str) -> None:
    done_key = _state_key(run_id, "done_chunks")
    await redis.sadd(done_key, chunk_id)
    await redis.expire(done_key, DRUG_CLAIMS_REDIS_TTL_SECONDS)


async def _mark_chunk_done_with_retry(redis, run_id: str, chunk_id: str) -> None:
    last_exc: Exception | None = None
    for attempt in range(1, DRUG_CLAIMS_MARK_DONE_RETRIES + 1):
        try:
            await _mark_chunk_done(redis, run_id, chunk_id)
            return
        except Exception as exc:
            last_exc = exc
            if attempt >= DRUG_CLAIMS_MARK_DONE_RETRIES:
                break
            delay = min(
                DRUG_CLAIMS_MARK_DONE_RETRY_BASE_SECONDS * (2 ** (attempt - 1)),
                DRUG_CLAIMS_MARK_DONE_RETRY_MAX_SECONDS,
            )
            logger.warning(
                "Retrying mark_chunk_done for run_id=%s chunk_id=%s after error (%s/%s): %r",
                run_id,
                chunk_id,
                attempt,
                DRUG_CLAIMS_MARK_DONE_RETRIES,
                exc,
            )
            await asyncio.sleep(delay)
    if last_exc is not None:
        raise last_exc


async def _get_run_progress(redis, run_id: str, expected_default: int) -> tuple[int, int]:
    total_key = _state_key(run_id, "total_chunks")
    done_key = _state_key(run_id, "done_chunks")
    total_chunks = _safe_int(await redis.get(total_key), expected_default)
    done_chunks = _safe_int(await redis.scard(done_key), 0)
    return total_chunks, done_chunks


async def _has_claimed_finalize_lock(
    redis,
    run_id: str,
    owner_token: str | None = None,
) -> bool:
    lock_key = _state_key(run_id, "finalize_lock")
    lock_set = await redis.set(
        lock_key,
        owner_token or secrets.token_hex(16),
        ex=DRUG_CLAIMS_REDIS_TTL_SECONDS,
        nx=True,
    )
    return bool(lock_set)


async def _is_finalize_lock_released(
    redis,
    run_id: str,
    owner_token: str,
) -> bool:
    """Release only the finalize lock owned by this worker attempt."""

    if redis is None or not run_id or not owner_token:
        return False
    lock_key = _state_key(run_id, "finalize_lock")
    release_script = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
    released = await redis.eval(
        release_script,
        1,
        lock_key,
        owner_token,
    )
    return bool(released)


async def _release_finalize_lock_safely(
    request: DrugClaimsFinalizeRequest,
) -> None:
    """Release the owned lock without masking finalize success or failure."""

    try:
        await _is_finalize_lock_released(
            request.redis,
            request.run_id,
            request.finalize_lock_token,
        )
    except Exception as exc:
        logger.warning(
            "Failed to release drug claims finalize lock for run_id=%s: %s",
            request.run_id,
            exc,
        )


def _print_row_progress(stage: str, parsed: int, accepted: int, start_time: float, final: bool = False) -> None:
    elapsed = max(time.monotonic() - start_time, 0.001)
    rate = parsed / elapsed
    line = f"\r[rows:{stage}] parsed={parsed:,} accepted={accepted:,} rate={rate:,.0f} rows/s"
    print(line, end="\n" if final else "", flush=True)


def _step_start(label: str) -> float:
    start = time.monotonic()
    print(f"[step] START {label}", flush=True)
    return start


def _step_end(label: str, started_at: float) -> None:
    elapsed = max(time.monotonic() - started_at, 0.001)
    print(f"[step] DONE  {label} in {elapsed:.1f}s", flush=True)


def _normalize_import_id(import_id: str | None) -> str:
    if not import_id:
        return datetime.date.today().strftime("%Y%m%d")
    normalized = "".join(ch if ch.isalnum() else "_" for ch in str(import_id))
    return normalized or datetime.date.today().strftime("%Y%m%d")


def _is_deadlock_error(exc: BaseException) -> bool:
    return "deadlock detected" in str(exc).lower()


def _dedupe_rows(rows: list[dict[str, Any]], key_fields: tuple[str, ...]) -> list[dict[str, Any]]:
    if not rows:
        return rows
    deduped_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        deduped_by_key[tuple(row.get(field) for field in key_fields)] = row
    return list(deduped_by_key.values())


def _chunk_rows(rows: list[dict[str, Any]], size: int) -> list[list[dict[str, Any]]]:
    if not rows:
        return []
    return [rows[idx : idx + size] for idx in range(0, len(rows), size)]


def _sum_optional(a: float | None, b: float | None) -> float | None:
    if a is None and b is None:
        return None
    return float(a or 0.0) + float(b or 0.0)


async def _push_objects_with_retry(
    rows: list[dict[str, Any]],
    cls: type,
    *,
    rewrite: bool = False,
    use_copy: bool = True,
) -> None:
    if not rows:
        return
    for attempt in range(1, DRUG_CLAIMS_DB_DEADLOCK_RETRIES + 1):
        try:
            await push_objects(rows, cls, rewrite=rewrite, use_copy=use_copy)
            return
        except Exception as exc:
            if not _is_deadlock_error(exc) or attempt >= DRUG_CLAIMS_DB_DEADLOCK_RETRIES:
                raise
            delay = DRUG_CLAIMS_DB_DEADLOCK_BASE_DELAY_SECONDS * (2 ** (attempt - 1))
            logger.warning(
                "Deadlock while inserting into %s (attempt %s/%s), retrying in %.2fs",
                cls.__tablename__,
                attempt,
                DRUG_CLAIMS_DB_DEADLOCK_RETRIES,
                delay,
            )
            await asyncio.sleep(delay)


def _build_stage_suffix(import_id: str, run_id: str) -> str:
    base = "".join(ch if ch.isalnum() else "_" for ch in import_id).strip("_")[:12] or "import"
    checksum = return_checksum([import_id, run_id]) & 0xFFFFFFFF
    return f"{base}_{checksum:08x}"


def _extract_reporting_year(url: str) -> int:
    patterns = (
        r"DY(\d{2})(?:_|\.|$)",
        r"_D(\d{2})(?:_|\.|$)",
    )
    for pattern in patterns:
        match = re.search(pattern, url, flags=re.IGNORECASE)
        if not match:
            continue
        short_year = int(match.group(1))
        return 2000 + short_year
    return -1


def _parse_modified(distribution: dict[str, Any]) -> str:
    return str(distribution.get("modified") or distribution.get("issued") or "")


def _csv_distributions(dataset: dict[str, Any]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for distribution in dataset.get("distribution", []):
        url = str(distribution.get("downloadURL") or "").strip()
        if not url:
            continue
        media_type = str(distribution.get("mediaType") or "").lower()
        fmt = str(distribution.get("format") or "").lower()
        lower_url = url.lower()
        if not ("csv" in media_type or fmt == "csv" or lower_url.endswith(".csv") or lower_url.endswith(".csv.gz")):
            continue
        candidates.append(distribution)
    return candidates


def _select_csv_distributions_by_year(dataset: dict[str, Any], years: set[int]) -> dict[int, dict[str, Any]]:
    selected_by_year: dict[int, dict[str, Any]] = {}
    for distribution in _csv_distributions(dataset):
        url = str(distribution.get("downloadURL") or "")
        year = _extract_reporting_year(url)
        if year not in years:
            continue
        previous = selected_by_year.get(year)
        if previous is None:
            selected_by_year[year] = distribution
            continue
        previous_key = (_parse_modified(previous), str(previous.get("downloadURL") or ""))
        candidate_key = (_parse_modified(distribution), url)
        if candidate_key > previous_key:
            selected_by_year[year] = distribution
    return selected_by_year


def _to_float(value: Any) -> float | None:
    if value in (None, "", "*", "NA"):
        return None
    try:
        return float(str(value).replace(",", ""))
    except TypeError, ValueError:
        return None


def _to_npi(value: Any) -> int | None:
    if value in (None, "", "*", "NA"):
        return None
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    if re.fullmatch(r"\d+\.0+", text):
        text = text.split(".", 1)[0]
    if not re.fullmatch(r"\d{1,10}", text):
        return None
    npi = int(text)
    if npi <= 0 or npi > MAX_NPI:
        return None
    return npi


def _to_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).replace("\x00", "").strip()
    return text or None


def _row_value(row: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in row:
            return row.get(key)
    return None


def _provider_name(last_org_name: str | None, first_name: str | None) -> str | None:
    if last_org_name and first_name:
        return f"{last_org_name}, {first_name}"
    return last_org_name or first_name


def _is_row_allowed_for_test(row_number: int) -> bool:
    return row_number % 11 == 0


def _rx_code_from_names(generic_name: str | None, brand_name: str | None) -> str:
    normalized_generic = str(generic_name or "").strip().upper()
    normalized_brand = str(brand_name or "").strip().upper()
    return str(return_checksum([RX_INTERNAL_CODE_SYSTEM, normalized_generic, normalized_brand]))


def _normalize_rx_name_key(value: Any) -> str:
    text = str(value or "").strip().upper()
    if not text:
        return ""
    return _ALNUM_NORMALIZER_RE.sub("", text)


def _normalize_rxnorm_code(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = _DIGITS_ONLY_RE.sub("", text)
    if not normalized:
        return None
    return normalized


def _normalize_ndc11_code(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = _DIGITS_ONLY_RE.sub("", text)
    if len(normalized) != 11:
        return None
    return normalized


def _row_to_dict(row: Any) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, dict):
        return dict(row)
    try:
        return dict(row)
    except Exception:  # pragma: no cover - defensive for driver-specific rows
        return {}


def _drug_api_url(path: str) -> str:
    base = RX_CROSSWALK_LIVE_BASE_URL.rstrip("/")
    if base.endswith("/api/v1/drug"):
        return f"{base}{path}"
    if base.endswith("/api/v1"):
        return f"{base}/drug{path}"
    return f"{base}/api/v1/drug{path}"


def _extract_product_ndcs(payload: Any) -> list[str]:
    if not isinstance(payload, dict):
        return []
    candidates: list[str] = []
    for key in ("generic", "brand"):
        rows = payload.get(key)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            product_ndc = str(row.get("product_ndc") or "").strip()
            if product_ndc:
                candidates.append(product_ndc)
    # preserve order while deduping
    return list(dict.fromkeys(candidates))


async def _is_table_present(schema: str, table: str) -> bool:
    value = await db.scalar(
        "SELECT to_regclass(:qualified_name) IS NOT NULL;",
        qualified_name=f"{schema}.{table}",
    )
    return bool(value)


async def _is_column_present(schema: str, table: str, column: str) -> bool:
    value = await db.scalar(
        """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = :schema_name
              AND table_name = :table_name
              AND column_name = :column_name
        );
        """,
        schema_name=schema,
        table_name=table,
        column_name=column,
    )
    return bool(value)


async def _ensure_indexes(model: type, db_schema: str) -> None:
    additional_indexes = getattr(model, "__my_additional_indexes__", ()) or ()
    trigram_operator_schema = None
    if any(
        " gin_trgm_ops" in element
        for index_definition in additional_indexes
        for element in index_definition.get("index_elements", ())
    ):
        trigram_operator_schema = await db.scalar(
            """
            SELECT quote_ident(namespace_record.nspname)
              FROM pg_extension AS extension_record
              JOIN pg_namespace AS namespace_record
                ON namespace_record.oid = extension_record.extnamespace
             WHERE extension_record.extname = 'pg_trgm'
            """
        )
        if not trigram_operator_schema:
            raise RuntimeError("pg_trgm extension is required for trigram indexes")

    index_elements = getattr(model, "__my_index_elements__", ()) or ()
    if index_elements and not has_matching_primary_key(model, index_elements):
        cols = ", ".join(index_elements)
        await db.status(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            + f"{model.__tablename__}_idx_primary ON {db_schema}.{model.__tablename__} ({cols});"
        )
    for index_definition in additional_indexes:
        elements = index_definition.get("index_elements")
        if not elements:
            continue
        if trigram_operator_schema and any(" gin_trgm_ops" in element for element in elements):
            elements = tuple(
                element.replace(
                    " gin_trgm_ops",
                    f" {trigram_operator_schema}.gin_trgm_ops",
                )
                for element in elements
            )
        base_name = index_definition.get("name") or f"{model.__tablename__}_{'_'.join(elements)}_idx"
        if getattr(model, "__main_table__", model.__tablename__) != model.__tablename__:
            name = f"{model.__tablename__}_{index_definition.get('staging_name') or base_name}"
        else:
            name = base_name
        using = index_definition.get("using")
        where = index_definition.get("where")
        cols = ", ".join(elements)
        statement = f"CREATE INDEX IF NOT EXISTS {name} ON {db_schema}.{model.__tablename__}"
        if using:
            statement += f" USING {using}"
        statement += f" ({cols})"
        if where:
            statement += f" WHERE {where}"
        statement += ";"
        await db.status(statement)


async def _prepare_tables(
    stage_suffix: str, test_mode: bool, *, schema: str | None = None
) -> tuple[dict[str, type], str]:
    db_schema = schema or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode)
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {db_schema};")
    classes_by_name: dict[str, type] = {}

    for cls in (
        PricingPrescription,
        PricingProviderPrescription,
        PricingProviderPrescriptionAutocomplete,
    ):
        obj = make_class(cls, stage_suffix, schema_override=db_schema)
        classes_by_name[cls.__name__] = obj
        await db.status(f"DROP TABLE IF EXISTS {db_schema}.{obj.__tablename__};")
        await db.status(f"DROP TYPE IF EXISTS {db_schema}.{obj.__tablename__} CASCADE;")
        await db.create_table(obj.__table__, checkfirst=True)
        if not DRUG_CLAIMS_DEFER_STAGE_INDEXES:
            await _ensure_indexes(obj, db_schema)

    return classes_by_name, db_schema


async def _build_staging_indexes(classes: dict[str, type], schema: str) -> None:
    for cls_name in (
        "PricingPrescription",
        "PricingProviderPrescription",
        "PricingProviderPrescriptionAutocomplete",
    ):
        await _ensure_indexes(classes[cls_name], schema)


async def _ensure_live_code_tables(schema: str) -> None:
    await db.create_table(CodeCatalog.__table__, checkfirst=True)
    await db.create_table(CodeCrosswalk.__table__, checkfirst=True)
    await _ensure_indexes(CodeCatalog, schema)
    await _ensure_indexes(CodeCrosswalk, schema)


async def _fetch_catalog() -> dict[str, Any]:
    last_error: Exception | None = None
    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        try:
            client = await get_http_client(use_proxy=DRUG_CLAIMS_USE_PROXY)
            async with client:
                response = await client.get(
                    CATALOG_URL,
                    timeout=aiohttp.ClientTimeout(total=120, connect=60, sock_read=120),
                )
                raw = await response.text()
            return json.loads(raw)
        except json.JSONDecodeError:
            last_error = RuntimeError("Invalid CMS catalog payload")
        except Exception as exc:
            last_error = exc
            logger.warning("Retrying catalog fetch (%s/%s): %r", attempt, DOWNLOAD_RETRIES, exc)
        await asyncio.sleep(min(3 * attempt, 10))

    if last_error is not None:
        raise last_error
    raise RuntimeError("Failed to fetch CMS catalog")


def _resolve_sources(catalog: dict[str, Any], test_mode: bool = False) -> dict[str, list[dict[str, Any]]]:
    sources_by_dataset: dict[str, list[dict[str, Any]]] = {}
    requested_years = set(DRUG_CLAIMS_YEAR_WINDOW)
    for config in DATASETS:
        dataset = _find_dataset(catalog, config.landing_page)
        distributions_by_year = _select_csv_distributions_by_year(dataset, requested_years)
        missing = sorted(requested_years.difference(distributions_by_year.keys()))
        if missing and config.key == "drug_spending":
            # Each spending file covers its own year and the 4 before it; CMS drops the older files.
            later_files = _select_csv_distributions_by_year(
                dataset, {y + step for y in missing for step in range(1, 5)}
            )
            for year in missing:
                covering_years = [later for later in sorted(later_files) if year < later <= year + 4]
                if covering_years:
                    distributions_by_year[year] = later_files[covering_years[0]]
            missing = sorted(requested_years.difference(distributions_by_year.keys()))
        if missing:
            raise LookupError(
                f"Missing CSV distributions for dataset {config.key}: years={missing} "
                f"(requested {sorted(requested_years)})"
            )

        years = sorted(distributions_by_year.keys())
        if test_mode:
            years = [max(years)]

        per_dataset_sources: list[dict[str, Any]] = []
        for year in years:
            distribution = distributions_by_year[year]
            url = str(distribution.get("downloadURL") or "").strip()
            if not url:
                raise LookupError(f"Missing downloadURL for dataset: {config.key}, year={year}")
            per_dataset_sources.append(
                {
                    "url": url,
                    "reporting_year": year,
                    "dataset_title": dataset.get("title"),
                }
            )
        sources_by_dataset[config.key] = per_dataset_sources
    return sources_by_dataset


async def _download_csv_head(url: str, path: str, max_bytes: int) -> None:
    client = await get_http_client(use_proxy=DRUG_CLAIMS_USE_PROXY)
    async with client:
        async with client.get(
            url,
            timeout=aiohttp.ClientTimeout(total=600, connect=60, sock_read=600),
        ) as response:
            response.raise_for_status()
            await _write_response_head(response, path, max_bytes)


async def _write_response_head(response: Any, path: str, max_bytes: int) -> None:
    downloaded_bytes = 0
    async with async_open(path, "wb+") as output_file:
        async for response_chunk in response.content.iter_chunked(1024 * 1024):
            if not response_chunk:
                break
            remaining_bytes = max_bytes - downloaded_bytes
            if remaining_bytes <= 0:
                break
            chunk_head = response_chunk[:remaining_bytes]
            await output_file.write(chunk_head)
            downloaded_bytes += len(chunk_head)
            if downloaded_bytes >= max_bytes:
                break


async def _download_source_file(
    dataset_key: str,
    source_descriptor: dict[str, Any],
    temp_dir: str,
    test_mode: bool,
    reporting_year: int | None = None,
    *,
    max_download_bytes: int | None = None,
) -> str:
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    year_suffix = f"_{reporting_year}" if reporting_year else ""
    filename = f"{dataset_key}{year_suffix}.csv"
    path = str(Path(temp_dir) / filename)
    effective_max_bytes = max_download_bytes if max_download_bytes is not None else TEST_MAX_DOWNLOAD_BYTES
    if test_mode:
        print(
            f"[test-mode] partial download for {dataset_key}: up to {effective_max_bytes:,} bytes",
            flush=True,
        )
    for attempt in range(1, DOWNLOAD_RETRIES + 1):
        try:
            if test_mode:
                await _download_csv_head(source_descriptor["url"], path, effective_max_bytes)
            else:
                await download_it_and_save(
                    source_descriptor["url"],
                    path,
                    prefer_stream=DRUG_CLAIMS_PREFER_STREAM_DOWNLOAD,
                )
            return path
        except Retry as exc:
            if attempt >= DOWNLOAD_RETRIES:
                raise
            logger.warning(
                "Retrying download (%s/%s) for %s due to %r",
                attempt,
                DOWNLOAD_RETRIES,
                source_descriptor["url"],
                exc,
            )
            await asyncio.sleep(min(5 * attempt, 20))
        except Exception as exc:
            if attempt >= DOWNLOAD_RETRIES:
                raise
            logger.warning(
                "Retrying download (%s/%s) for %s due to %r",
                attempt,
                DOWNLOAD_RETRIES,
                source_descriptor["url"],
                exc,
            )
            await asyncio.sleep(min(5 * attempt, 20))

    raise RuntimeError(f"Failed to download dataset: {dataset_key}")


def _provider_drug_bucket_count(source_path: str) -> int:
    total_size = max(Path(source_path).stat().st_size, 1)
    estimated_chunk_count = max(1, int(math.ceil(total_size / max(DRUG_CLAIMS_CHUNK_TARGET_BYTES, 1))))
    return max(1, min(estimated_chunk_count, DRUG_CLAIMS_PROVIDER_DRUG_MAX_BUCKETS))


async def _split_provider_drug_into_chunks(
    source_path: str,
    chunks_dir: Path,
    test_mode: bool,
    *,
    row_limit_override: int | None = None,
) -> list[dict[str, Any]]:
    """Partition provider-drug rows by NPI for parallel loading."""

    chunks_dir.mkdir(parents=True, exist_ok=True)
    bucket_count = _provider_drug_bucket_count(source_path)
    default_row_limit = row_limit_override if row_limit_override is not None else TEST_PROVIDER_DRUG_ROW_LIMIT
    row_limit = default_row_limit if test_mode else None
    row_count_by_bucket, parsed_rows, accepted_rows = await _partition_provider_drug_rows(
        source_path,
        chunks_dir,
        bucket_count,
        row_limit,
        test_mode,
    )
    chunks = _provider_drug_chunk_manifests(
        chunks_dir,
        bucket_count,
        row_count_by_bucket,
        parsed_rows,
        accepted_rows,
    )
    _report_provider_drug_split(chunks, parsed_rows, accepted_rows, bucket_count)
    return chunks


async def _partition_provider_drug_rows(
    source_path: str,
    chunks_dir: Path,
    bucket_count: int,
    row_limit: int | None,
    test_mode: bool,
) -> tuple[dict[int, int], int, int]:
    """Write valid provider rows into deterministic NPI buckets."""

    writers_by_bucket: dict[int, Any] = {}
    handles_by_bucket: dict[int, Any] = {}
    row_count_by_bucket: dict[int, int] = {idx: 0 for idx in range(bucket_count)}
    native_partition: Any = getattr(_native_csv, "csv_partition_by_npi", None)
    if not test_mode and native_partition is not None:
        from process.csv_staging_native import run_native_csv_partition

        bucket_counts, parsed_rows, accepted_rows = await run_native_csv_partition(
            _native_csv,
            native_partition,
            source_path,
            chunks_dir,
            bucket_count,
            ["Rndrng_NPI", "PRSCRBR_NPI", "Prscrbr_NPI"],
            row_limit,
        )
        row_count_by_bucket.update(dict(bucket_counts))
        return row_count_by_bucket, parsed_rows, accepted_rows
    parsed_rows = 0
    accepted_rows = 0
    try:
        async with async_text_open(source_path, "r", encoding="utf-8-sig", newline="") as source_handle:
            reader = AsyncDictReader(source_handle)
            async for claim_row in reader:
                parsed_rows += 1
                if test_mode and not _is_row_allowed_for_test(parsed_rows):
                    continue
                if row_limit is not None and accepted_rows >= row_limit:
                    break

                npi = _to_npi(_row_value(claim_row, "Rndrng_NPI", "PRSCRBR_NPI", "Prscrbr_NPI"))
                if npi is None:
                    continue
                bucket = abs(int(npi)) % bucket_count

                if bucket not in writers_by_bucket:
                    chunk_path = chunks_dir / f"chunk_{bucket:05d}.csv"
                    handle = open(chunk_path, "w", encoding="utf-8", newline="")
                    fieldnames = [key for key in claim_row.keys() if key is not None]
                    writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
                    writer.writeheader()
                    handles_by_bucket[bucket] = handle
                    writers_by_bucket[bucket] = writer

                writers_by_bucket[bucket].writerow(claim_row)
                row_count_by_bucket[bucket] += 1
                accepted_rows += 1
    finally:
        for handle in handles_by_bucket.values():
            handle.close()
    return row_count_by_bucket, parsed_rows, accepted_rows


def _provider_drug_chunk_manifests(
    chunks_dir: Path,
    bucket_count: int,
    row_count_by_bucket: dict[int, int],
    parsed_rows: int,
    accepted_rows: int,
) -> list[dict[str, Any]]:
    """Describe each non-empty provider bucket for downstream workers."""

    chunks: list[dict[str, Any]] = []
    for bucket in range(bucket_count):
        rows_in_bucket = row_count_by_bucket.get(bucket, 0)
        if rows_in_bucket <= 0:
            continue
        chunk_path = chunks_dir / f"chunk_{bucket:05d}.csv"
        chunks.append(
            {
                "dataset_key": "provider_drug",
                "chunk_id": f"provider_drug:{len(chunks)}",
                "chunk_index": len(chunks),
                "chunk_path": str(chunk_path),
                "parsed_rows": parsed_rows,
                "accepted_rows": accepted_rows,
                "rows_in_bucket": rows_in_bucket,
            }
        )
    return chunks


def _report_provider_drug_split(
    chunks: list[dict[str, Any]],
    parsed_rows: int,
    accepted_rows: int,
    bucket_count: int,
) -> None:
    """Report the provider split outcome without changing its manifest."""

    if not chunks:
        print(
            f"[warn] no chunks generated for provider_drug (parsed={parsed_rows:,}, accepted={accepted_rows:,})",
            flush=True,
        )
    else:
        print(
            f"[split:provider_drug] chunks={len(chunks)} parsed={parsed_rows:,} accepted={accepted_rows:,} "
            f"bucketed_by=npi buckets={bucket_count}",
            flush=True,
        )


def _open_binary_chunk(chunks_dir: Path, chunk_index: int, header_line: bytes | None) -> tuple[Any, Path, int]:
    chunk_path = chunks_dir / f"chunk_{chunk_index:05d}.csv"
    chunk_handle = open(chunk_path, "wb")
    header_bytes = header_line or b""
    chunk_handle.write(header_bytes)
    return chunk_handle, chunk_path, len(header_bytes)


async def _split_source_into_chunks(
    dataset_key: str,
    source_path: str,
    chunks_dir: Path,
    test_mode: bool,
    *,
    row_limit_override: int | None = None,
) -> list[dict[str, Any]]:
    """Split one drug-claims source into bounded import chunks."""

    if dataset_key == "provider_drug":
        return await _split_provider_drug_into_chunks(
            source_path,
            chunks_dir,
            test_mode,
            row_limit_override=row_limit_override,
        )

    dataset_config = DATASET_BY_KEY[dataset_key]
    chunks_dir.mkdir(parents=True, exist_ok=True)
    default_row_limit = row_limit_override if row_limit_override is not None else dataset_config.row_limit_test
    row_limit = default_row_limit if test_mode else None
    chunks, parsed_rows, accepted_rows = await _partition_binary_source_rows(
        dataset_key,
        source_path,
        chunks_dir,
        row_limit,
        test_mode,
    )
    _report_binary_source_split(dataset_key, chunks, parsed_rows, accepted_rows)
    return chunks


def _binary_chunk_manifest(
    dataset_key: str,
    chunk_path: Path | None,
    chunk_index: int,
    parsed_rows: int,
    accepted_rows: int,
) -> dict[str, Any]:
    """Build the stable worker manifest for one binary CSV chunk."""

    return {
        "dataset_key": dataset_key,
        "chunk_id": f"{dataset_key}:{chunk_index}",
        "chunk_index": chunk_index,
        "chunk_path": str(chunk_path),
        "parsed_rows": parsed_rows,
        "accepted_rows": accepted_rows,
    }


def _close_binary_chunk(
    chunk_handle: Any,
    chunks: list[dict[str, Any]],
    dataset_key: str,
    chunk_path: Path | None,
    parsed_rows: int,
    accepted_rows: int,
) -> None:
    """Close one chunk and append its final worker manifest."""

    chunk_handle.close()
    chunks.append(
        _binary_chunk_manifest(
            dataset_key,
            chunk_path,
            len(chunks),
            parsed_rows,
            accepted_rows,
        )
    )


async def _partition_binary_source_rows(
    dataset_key: str,
    source_path: str,
    chunks_dir: Path,
    row_limit: int | None,
    test_mode: bool,
) -> tuple[list[dict[str, Any]], int, int]:
    """Write a non-provider CSV into bounded byte-sized chunks."""

    chunks: list[dict[str, Any]] = []
    header_line: bytes | None = None
    parsed_rows = accepted_rows = chunk_index = current_size = 0
    chunk_handle = None
    chunk_path: Path | None = None
    try:
        async with async_open(source_path, "rb") as source_handle:
            async for line in source_handle:
                if header_line is None:
                    header_line = line
                    continue
                parsed_rows += 1
                if test_mode and not _is_row_allowed_for_test(parsed_rows):
                    continue
                if row_limit is not None and accepted_rows >= row_limit:
                    break

                if chunk_handle is None:
                    chunk_handle, chunk_path, current_size = _open_binary_chunk(
                        chunks_dir,
                        chunk_index,
                        header_line,
                    )
                    chunk_index += 1

                chunk_handle.write(line)
                current_size += len(line)
                accepted_rows += 1

                if current_size >= DRUG_CLAIMS_CHUNK_TARGET_BYTES:
                    _close_binary_chunk(
                        chunk_handle,
                        chunks,
                        dataset_key,
                        chunk_path,
                        parsed_rows,
                        accepted_rows,
                    )
                    chunk_handle = None
                    chunk_path = None
    finally:
        if chunk_handle is not None:
            _close_binary_chunk(
                chunk_handle,
                chunks,
                dataset_key,
                chunk_path,
                parsed_rows,
                accepted_rows,
            )
    return chunks, parsed_rows, accepted_rows


def _report_binary_source_split(
    dataset_key: str,
    chunks: list[dict[str, Any]],
    parsed_rows: int,
    accepted_rows: int,
) -> None:
    """Report bounded CSV chunking for operator visibility."""

    if not chunks:
        print(f"[warn] no chunks generated for {dataset_key} (parsed={parsed_rows:,}, accepted={accepted_rows:,})")
    else:
        print(
            f"[split:{dataset_key}] chunks={len(chunks)} parsed={parsed_rows:,} accepted={accepted_rows:,}",
            flush=True,
        )


async def _load_provider_drug_rows(
    path: str,
    provider_prescription_cls: type,
    year: int,
    test_mode: bool,
) -> None:
    """Aggregate provider prescription rows into a staging table."""

    provider_rx_map, row_number, accepted, progress_start = await _read_provider_drug_rows(
        path,
        year,
        test_mode,
    )
    if provider_rx_map:
        provider_prescriptions = sorted(
            provider_rx_map.values(),
            key=lambda prescription: (
                prescription.get("npi"),
                prescription.get("year"),
                prescription.get("rx_code_system"),
                prescription.get("rx_code"),
            ),
        )
        for prescription_batch in _chunk_rows(provider_prescriptions, IMPORT_BATCH_SIZE):
            await _push_objects_with_retry(prescription_batch, provider_prescription_cls)
    _print_row_progress("provider_drug", row_number, accepted, progress_start, final=True)


def _provider_prescription_from_row(
    claim_row: dict[str, Any],
    npi: int,
    year: int,
) -> dict[str, Any] | None:
    """Normalize one provider CSV row into the staging contract."""

    generic_name = _to_str(_row_value(claim_row, "Gnrc_Name", "GNRC_NAME", "generic_name"))
    brand_name = _to_str(_row_value(claim_row, "Brnd_Name", "BRND_NAME", "brand_name"))
    rx_name = generic_name or brand_name
    if not rx_name:
        return None
    return {
        "npi": npi,
        "year": year,
        "rx_code_system": RX_INTERNAL_CODE_SYSTEM,
        "rx_code": _rx_code_from_names(generic_name, brand_name),
        "rx_name": rx_name,
        "generic_name": generic_name,
        "brand_name": brand_name,
        "provider_name": _provider_name(
            _to_str(_row_value(claim_row, "Rndrng_Prvdr_Last_Org_Name", "Prscrbr_Last_Org_Name")),
            _to_str(_row_value(claim_row, "Rndrng_Prvdr_First_Name", "Prscrbr_First_Name")),
        ),
        "provider_type": _to_str(_row_value(claim_row, "Rndrng_Prvdr_Type", "Prscrbr_Type")),
        "city": _to_str(_row_value(claim_row, "Rndrng_Prvdr_City", "Prscrbr_City")),
        "state": _to_str(_row_value(claim_row, "Rndrng_Prvdr_State_Abrvtn", "Prscrbr_State_Abrvtn")),
        "zip5": _to_str(_row_value(claim_row, "Rndrng_Prvdr_Zip5", "Prscrbr_Zip5", "Prscrbr_zip5")),
        "country": _to_str(_row_value(claim_row, "Rndrng_Prvdr_Cntry", "Prscrbr_Cntry")) or "US",
        "total_claims": _to_float(_row_value(claim_row, "Tot_Clms", "TOT_CLAIMS")),
        "total_30day_fills": _to_float(_row_value(claim_row, "Tot_30day_Fills", "TOT_30DAY_FILLS")),
        "total_day_supply": _to_float(_row_value(claim_row, "Tot_Day_Suply", "TOT_DAY_SUPLY", "Tot_Day_Supply")),
        "total_drug_cost": _to_float(_row_value(claim_row, "Tot_Drug_Cst", "TOT_DRUG_CST", "Tot_Drug_Cost")),
        "total_benes": _to_float(_row_value(claim_row, "Tot_Benes", "TOT_BENES")),
        "ge65_total_claims": _to_float(_row_value(claim_row, "GE65_Tot_Clms", "GE65_TOT_CLAIMS")),
        "ge65_total_30day_fills": _to_float(_row_value(claim_row, "GE65_Tot_30day_Fills", "GE65_TOT_30DAY_FILLS")),
        "ge65_total_day_supply": _to_float(_row_value(claim_row, "GE65_Tot_Day_Suply", "GE65_TOT_DAY_SUPLY")),
        "ge65_total_drug_cost": _to_float(_row_value(claim_row, "GE65_Tot_Drug_Cst", "GE65_TOT_DRUG_CST")),
        "ge65_total_benes": _to_float(_row_value(claim_row, "GE65_Tot_Benes", "GE65_TOT_BENES")),
    }


def _merge_prescription_metrics(
    existing_prescription: dict[str, Any],
    new_prescription: dict[str, Any],
    metric_fields: tuple[str, ...],
) -> None:
    """Accumulate nullable numeric metrics without inventing zero values."""

    for metric_field in metric_fields:
        existing_prescription[metric_field] = _sum_optional(
            existing_prescription.get(metric_field),
            new_prescription.get(metric_field),
        )


def _merge_prescription_names(
    existing_prescription: dict[str, Any],
    new_prescription: dict[str, Any],
) -> None:
    """Fill missing prescription names from a duplicate source row."""

    for name_field in ("rx_name", "generic_name", "brand_name"):
        if not existing_prescription.get(name_field) and new_prescription.get(name_field):
            existing_prescription[name_field] = new_prescription[name_field]


def _merge_provider_prescription(
    provider_rx_map: dict[tuple[int, int, str, str], dict[str, Any]],
    prescription_values_by_field: dict[str, Any],
) -> None:
    """Merge one normalized provider record by its durable prescription key."""

    prescription_key = (
        prescription_values_by_field["npi"],
        prescription_values_by_field["year"],
        prescription_values_by_field["rx_code_system"],
        prescription_values_by_field["rx_code"],
    )
    existing_prescription = provider_rx_map.get(prescription_key)
    if existing_prescription is None:
        provider_rx_map[prescription_key] = prescription_values_by_field
        return
    _merge_prescription_metrics(
        existing_prescription,
        prescription_values_by_field,
        (
            "total_claims",
            "total_30day_fills",
            "total_day_supply",
            "total_drug_cost",
            "total_benes",
            "ge65_total_claims",
            "ge65_total_30day_fills",
            "ge65_total_day_supply",
            "ge65_total_drug_cost",
            "ge65_total_benes",
        ),
    )
    _merge_prescription_names(existing_prescription, prescription_values_by_field)


async def _read_provider_drug_rows(
    path: str,
    year: int,
    test_mode: bool,
) -> tuple[dict[tuple[int, int, str, str], dict[str, Any]], int, int, float]:
    """Read, validate, and aggregate one provider-drug CSV chunk."""

    provider_rx_map: dict[tuple[int, int, str, str], dict[str, Any]] = {}
    accepted = 0
    progress_start = time.monotonic()
    progress_last = progress_start
    async with async_text_open(path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle)
        row_number = 0
        async for claim_row in reader:
            row_number += 1
            now = time.monotonic()
            if now - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                _print_row_progress("provider_drug", row_number, accepted, progress_start)
                progress_last = now

            npi = _to_npi(_row_value(claim_row, "Rndrng_NPI", "PRSCRBR_NPI", "Prscrbr_NPI"))
            if npi is None:
                continue
            if test_mode and not _is_row_allowed_for_test(row_number):
                continue
            prescription_values_by_field = _provider_prescription_from_row(claim_row, npi, year)
            if prescription_values_by_field is None:
                continue
            _merge_provider_prescription(provider_rx_map, prescription_values_by_field)
            accepted += 1
            if test_mode and accepted >= TEST_PROVIDER_DRUG_ROW_LIMIT:
                break
    return provider_rx_map, row_number, accepted, progress_start


async def _load_drug_spending_rows(
    path: str,
    prescription_cls: type,
    year: int,
    test_mode: bool,
) -> None:
    """Aggregate drug spending rows into prescription staging records."""

    prescription_map, row_number, accepted, progress_start = await _read_drug_spending_rows(
        path,
        year,
        test_mode,
    )
    if prescription_map:
        prescriptions = sorted(
            prescription_map.values(),
            key=lambda prescription: (
                prescription.get("rx_code_system"),
                prescription.get("rx_code"),
            ),
        )
        for prescription_batch in _chunk_rows(prescriptions, IMPORT_BATCH_SIZE):
            await _push_objects_with_retry(
                prescription_batch,
                prescription_cls,
                rewrite=True,
                use_copy=False,
            )
    _print_row_progress("drug_spending", row_number, accepted, progress_start, final=True)


def _spending_prescription_from_row(
    spending_row: dict[str, Any],
    year: int,
) -> dict[str, Any] | None:
    """Normalize one spending CSV row into the prescription contract."""

    # Each drug has an "Overall" row plus one row per manufacturer; only Overall carries the drug total.
    if (_to_str(spending_row.get("Mftr_Name")) or "").casefold() != "overall":
        return None
    generic_name = _to_str(_row_value(spending_row, "Gnrc_Name", "GNRC_NAME", "generic_name"))
    brand_name = _to_str(_row_value(spending_row, "Brnd_Name", "BRND_NAME", "brand_name"))
    rx_name = generic_name or brand_name
    if not rx_name:
        return None
    return {
        "rx_code_system": RX_INTERNAL_CODE_SYSTEM,
        "rx_code": _rx_code_from_names(generic_name, brand_name),
        "rx_name": rx_name,
        "generic_name": generic_name,
        "brand_name": brand_name,
        # The file carries several years side by side, as Tot_Spndng_2023, Tot_Spndng_2024, ...
        "total_claims": _to_float(spending_row.get(f"Tot_Clms_{year}")),
        "total_30day_fills": None,
        "total_day_supply": None,
        "total_drug_cost": _to_float(spending_row.get(f"Tot_Spndng_{year}")),
        "total_benes": _to_float(spending_row.get(f"Tot_Benes_{year}")),
        "source_year": year,
    }


def _merge_spending_prescription(
    prescription_map: dict[tuple[str, str], dict[str, Any]],
    prescription_values_by_field: dict[str, Any],
    year: int,
) -> None:
    """Merge one normalized spending row by its internal code key."""

    prescription_key = (
        prescription_values_by_field["rx_code_system"],
        prescription_values_by_field["rx_code"],
    )
    existing_prescription = prescription_map.get(prescription_key)
    if existing_prescription is None:
        prescription_map[prescription_key] = prescription_values_by_field
        return
    _merge_prescription_metrics(
        existing_prescription,
        prescription_values_by_field,
        (
            "total_claims",
            "total_30day_fills",
            "total_day_supply",
            "total_drug_cost",
            "total_benes",
        ),
    )
    _merge_prescription_names(existing_prescription, prescription_values_by_field)
    existing_prescription["source_year"] = max(
        _safe_int(existing_prescription.get("source_year"), year),
        year,
    )


async def _read_drug_spending_rows(
    path: str,
    year: int,
    test_mode: bool,
) -> tuple[dict[tuple[str, str], dict[str, Any]], int, int, float]:
    """Read, validate, and aggregate one spending CSV chunk."""

    prescription_map: dict[tuple[str, str], dict[str, Any]] = {}
    accepted = 0
    progress_start = time.monotonic()
    progress_last = progress_start
    async with async_text_open(path, "r", encoding="utf-8-sig", newline="") as handle:
        reader = AsyncDictReader(handle)
        row_number = 0
        async for spending_row in reader:
            row_number += 1
            if row_number == 1 and f"Tot_Spndng_{year}" not in spending_row:
                raise RuntimeError(f"Drug spending file has no Tot_Spndng_{year} column")
            now = time.monotonic()
            if now - progress_last >= ROW_PROGRESS_INTERVAL_SECONDS:
                _print_row_progress("drug_spending", row_number, accepted, progress_start)
                progress_last = now
            if test_mode and not _is_row_allowed_for_test(row_number):
                continue
            prescription_values_by_field = _spending_prescription_from_row(spending_row, year)
            if prescription_values_by_field is None:
                continue
            _merge_spending_prescription(prescription_map, prescription_values_by_field, year)
            accepted += 1
            if test_mode and accepted >= TEST_DRUG_SPENDING_ROW_LIMIT:
                break
    return prescription_map, row_number, accepted, progress_start


async def _materialize_prescription_and_code_rows(
    classes: dict[str, type], schema: str, catalog_schema: str | None = None, *, serving_schema: str | None = None
) -> None:
    """Build prescription dimensions, code entries, and crosswalk edges."""

    prescription_table = classes["PricingPrescription"].__tablename__
    provider_prescription_table = classes["PricingProviderPrescription"].__tablename__
    autocomplete_table = classes["PricingProviderPrescriptionAutocomplete"].__tablename__
    from process.scoped_catalog_named_storage import qualified

    code_catalog_table = qualified(catalog_schema or schema, CodeCatalog.__tablename__)
    code_crosswalk_table = qualified(catalog_schema or schema, CodeCrosswalk.__tablename__)
    await _materialize_prescription_rollup(
        schema,
        prescription_table,
        provider_prescription_table,
    )
    await _materialize_prescription_autocomplete_rollup(
        schema,
        autocomplete_table,
        provider_prescription_table,
    )
    await _materialize_internal_code_catalog(schema, prescription_table, code_catalog_table)
    await _materialize_identity_crosswalk(schema, prescription_table, code_crosswalk_table)
    await _enrich_external_rx_crosswalk(
        schema=schema,
        serving_schema=serving_schema,
        prescription_table=prescription_table,
        code_catalog_table=code_catalog_table,
        code_crosswalk_table=code_crosswalk_table,
    )


async def _materialize_prescription_autocomplete_rollup(
    schema: str,
    autocomplete_table: str,
    provider_prescription_table: str,
) -> None:
    """Build the exact name-variant rollup from the staged provider relation."""

    await db.status(f"TRUNCATE TABLE {schema}.{autocomplete_table};")
    await db.status(
        prescription_autocomplete_rollup_insert_sql(
            schema=schema,
            rollup_table=autocomplete_table,
            provider_table=provider_prescription_table,
        )
    )


async def _materialize_prescription_rollup(
    schema: str,
    prescription_table: str,
    provider_prescription_table: str,
) -> None:
    """Roll provider rows into the prescription dimension."""

    await db.status(
        f"""
        WITH src AS (
            SELECT
                rx_code_system,
                rx_code,
                MAX(rx_name) AS rx_name,
                MAX(generic_name) AS generic_name,
                MAX(brand_name) AS brand_name,
                SUM(total_claims) AS total_claims,
                SUM(total_30day_fills) AS total_30day_fills,
                SUM(total_day_supply) AS total_day_supply,
                SUM(total_drug_cost) AS total_drug_cost,
                SUM(total_benes) AS total_benes,
                MAX(year) AS source_year
            FROM {schema}.{provider_prescription_table}
            GROUP BY rx_code_system, rx_code
        )
        INSERT INTO {schema}.{prescription_table}
            (rx_code_system, rx_code, rx_name, generic_name, brand_name, total_claims, total_30day_fills,
             total_day_supply, total_drug_cost, total_benes, source_year)
        SELECT
            src.rx_code_system,
            src.rx_code,
            src.rx_name,
            src.generic_name,
            src.brand_name,
            src.total_claims,
            src.total_30day_fills,
            src.total_day_supply,
            src.total_drug_cost,
            src.total_benes,
            src.source_year
        FROM src
        ON CONFLICT (rx_code_system, rx_code) DO UPDATE
        SET
            rx_name = COALESCE(excluded.rx_name, {prescription_table}.rx_name),
            generic_name = COALESCE(excluded.generic_name, {prescription_table}.generic_name),
            brand_name = COALESCE(excluded.brand_name, {prescription_table}.brand_name),
            total_claims = COALESCE(excluded.total_claims, {prescription_table}.total_claims),
            total_30day_fills = COALESCE(excluded.total_30day_fills, {prescription_table}.total_30day_fills),
            total_day_supply = COALESCE(excluded.total_day_supply, {prescription_table}.total_day_supply),
            total_drug_cost = COALESCE(excluded.total_drug_cost, {prescription_table}.total_drug_cost),
            total_benes = COALESCE(excluded.total_benes, {prescription_table}.total_benes),
            source_year = GREATEST(COALESCE({prescription_table}.source_year, 0), COALESCE(excluded.source_year, 0));
        """
    )


async def _materialize_internal_code_catalog(
    schema: str,
    prescription_table: str,
    code_catalog_table: str,
) -> None:
    """Publish internal prescription codes into the shared catalog."""

    await db.status(
        f"""
        INSERT INTO {code_catalog_table}
            (code_system, code, display_name, short_description, long_description, is_active, source, updated_at)
        SELECT
            rx_code_system,
            rx_code,
            COALESCE(rx_name, generic_name, brand_name, rx_code),
            generic_name,
            NULL,
            TRUE,
            'cms_partd_provider_drug',
            NOW()
        FROM {schema}.{prescription_table}
        ON CONFLICT (code_system, code) DO UPDATE
        SET
            display_name = excluded.display_name,
            short_description = excluded.short_description,
            is_active = excluded.is_active,
            source = excluded.source,
            updated_at = excluded.updated_at;
        """
    )


async def _materialize_identity_crosswalk(
    schema: str,
    prescription_table: str,
    code_crosswalk_table: str,
) -> None:
    """Publish exact identity edges for every internal prescription code."""

    await db.status(
        f"""
        INSERT INTO {code_crosswalk_table}
            (
                from_system,
                from_code,
                to_system,
                to_code,
                match_type,
                confidence,
                source,
                updated_at
            )
        SELECT
            rx_code_system,
            rx_code,
            rx_code_system,
            rx_code,
            'exact',
            1.0,
            'cms_partd_provider_drug',
            NOW()
        FROM {schema}.{prescription_table}
        ON CONFLICT (from_system, from_code, to_system, to_code) DO UPDATE
        SET
            match_type = excluded.match_type,
            confidence = excluded.confidence,
            source = excluded.source,
            updated_at = excluded.updated_at;
        """
    )


async def _enrich_external_rx_crosswalk(
    *,
    schema: str,
    prescription_table: str,
    code_catalog_table: str,
    code_crosswalk_table: str,
    serving_schema: str | None = None,
) -> None:
    source_mode = RX_CROSSWALK_SOURCE
    if source_mode not in {"hybrid", "snapshot", "live"}:
        source_mode = "hybrid"

    enrichment_summary_by_source: dict[str, Any] = {
        "source_mode": source_mode,
        "snapshot": {"mapped_codes": 0, "edges": 0},
        "live": {"attempted": 0, "mapped_codes": 0, "edges": 0},
    }

    should_run_snapshot = source_mode in {"hybrid", "snapshot"}
    should_run_live = source_mode == "live" or (source_mode == "hybrid" and RX_CROSSWALK_LIVE_FALLBACK)

    if should_run_snapshot:
        snapshot_started_at = _step_start("enrich rx crosswalk (snapshot)")
        snapshot_result = await _enrich_rx_crosswalk_from_snapshot(
            schema=schema,
            prescription_table=prescription_table,
            code_catalog_table=code_catalog_table,
            code_crosswalk_table=code_crosswalk_table,
        )
        enrichment_summary_by_source["snapshot"] = snapshot_result
        _step_end("enrich rx crosswalk (snapshot)", snapshot_started_at)

    if should_run_live:
        live_started_at = _step_start("enrich rx crosswalk (live fallback)")
        live_result = await _enrich_rx_crosswalk_from_live(
            schema=schema,
            serving_schema=serving_schema,
            prescription_table=prescription_table,
            code_catalog_table=code_catalog_table,
            code_crosswalk_table=code_crosswalk_table,
        )
        enrichment_summary_by_source["live"] = live_result
        _step_end("enrich rx crosswalk (live fallback)", live_started_at)

    logger.info(
        "RX crosswalk enrichment summary: mode=%s snapshot_mapped=%s snapshot_edges=%s live_attempted=%s live_mapped=%s live_edges=%s",
        enrichment_summary_by_source["source_mode"],
        enrichment_summary_by_source["snapshot"].get("mapped_codes", 0),
        enrichment_summary_by_source["snapshot"].get("edges", 0),
        enrichment_summary_by_source["live"].get("attempted", 0),
        enrichment_summary_by_source["live"].get("mapped_codes", 0),
        enrichment_summary_by_source["live"].get("edges", 0),
    )


async def _snapshot_rxnorm_fragments(
    snapshot_schema: str,
    product_table: str,
) -> tuple[str, str]:
    """Select the supported array or scalar RxNorm snapshot representation."""

    if await _is_column_present(snapshot_schema, product_table, "rxnorm_ids"):
        return (
            "LEFT JOIN LATERAL unnest(COALESCE(p.rxnorm_ids, ARRAY[]::varchar[])) AS rx(rxnorm_id) ON TRUE",
            "COALESCE(BTRIM(rx.rxnorm_id), '')",
        )
    for candidate_column in ("rxnorm_id", "rxnorm", "rxcui"):
        if await _is_column_present(snapshot_schema, product_table, candidate_column):
            logger.info(
                "Snapshot RX crosswalk: using scalar %s.%s.%s as RXNORM source",
                snapshot_schema,
                product_table,
                candidate_column,
            )
            return "", f"COALESCE(BTRIM(p.{candidate_column}::varchar), '')"
    logger.warning(
        "Snapshot RX crosswalk: no rxnorm_ids/rxnorm_id-like column on %s.%s; snapshot RXNORM mapping disabled",
        snapshot_schema,
        product_table,
    )
    return "", "''"


async def _snapshot_ndc_fragments(
    snapshot_schema: str,
    package_table: str,
) -> tuple[str, str]:
    """Select available package NDC columns without requiring optional fields."""

    has_product_ndc = await _is_column_present(snapshot_schema, package_table, "product_ndc")
    has_ndc11 = await _is_column_present(snapshot_schema, package_table, "ndc11")
    has_package_ndc = await _is_column_present(snapshot_schema, package_table, "package_ndc")
    ndc_sources: list[str] = ["p.product_ndc"]
    if has_product_ndc and (has_ndc11 or has_package_ndc):
        package_join_sql = f"LEFT JOIN {snapshot_schema}.{package_table} pkg ON pkg.product_ndc = p.product_ndc"
        if has_ndc11:
            ndc_sources.insert(0, "pkg.ndc11")
        if has_package_ndc:
            ndc_sources.insert(1 if has_ndc11 else 0, "pkg.package_ndc")
        return package_join_sql, f"COALESCE({', '.join(ndc_sources)}, '')"
    if not has_product_ndc:
        logger.warning(
            "Snapshot RX crosswalk: %s.%s is missing product_ndc; package NDC fields are skipped",
            snapshot_schema,
            package_table,
        )
    return "", f"COALESCE({', '.join(ndc_sources)}, '')"


async def _resolve_snapshot_source_layout() -> SnapshotSourceLayout | None:
    """Validate snapshot tables and describe their optional columns."""

    snapshot_schema = RX_CROSSWALK_SNAPSHOT_SCHEMA
    product_table = RX_CROSSWALK_SNAPSHOT_PRODUCT_TABLE
    package_table = RX_CROSSWALK_SNAPSHOT_PACKAGE_TABLE
    product_exists = await _is_table_present(snapshot_schema, product_table)
    package_exists = await _is_table_present(snapshot_schema, package_table)
    if not (product_exists and package_exists):
        logger.warning(
            "Skipping snapshot RX crosswalk enrichment; missing source tables %s.%s or %s.%s",
            snapshot_schema,
            product_table,
            snapshot_schema,
            package_table,
        )
        return None
    rxnorm_join_sql, rxnorm_source_sql = await _snapshot_rxnorm_fragments(
        snapshot_schema,
        product_table,
    )
    package_join_sql, ndc_source_sql = await _snapshot_ndc_fragments(
        snapshot_schema,
        package_table,
    )
    return SnapshotSourceLayout(
        schema=snapshot_schema,
        product_table=product_table,
        package_table=package_table,
        rxnorm_join_sql=rxnorm_join_sql,
        rxnorm_source_sql=rxnorm_source_sql,
        package_join_sql=package_join_sql,
        ndc_source_sql=ndc_source_sql,
    )


def _snapshot_stage_tables(schema: str) -> SnapshotStageTables:
    """Create collision-resistant names for durable snapshot work tables."""

    stage_token = secrets.token_hex(6)
    return SnapshotStageTables(
        hp_rx_codes=f"{schema}.tmp_hp_rx_codes_{stage_token}",
        snapshot_codes=f"{schema}.tmp_rx_snapshot_codes_{stage_token}",
        crosswalk_candidates=f"{schema}.tmp_rx_crosswalk_candidates_{stage_token}",
    )


async def _drop_snapshot_stage_tables(stage_tables: SnapshotStageTables) -> None:
    """Best-effort cleanup for durable snapshot work tables."""

    for table_name in stage_tables.drop_order():
        try:
            await db.status(f"DROP TABLE IF EXISTS {table_name};")
        except Exception as exc:
            logger.warning("Failed to drop staging table %s: %r", table_name, exc)


_SNAPSHOT_CANDIDATES_SQL = """
CREATE UNLOGGED TABLE {crosswalk_candidates} AS
WITH generic_matches AS (
    SELECT
        hp.rx_code,
        hp.generic_name AS hp_generic_name,
        hp.brand_name AS hp_brand_name,
        hp.rx_name AS hp_rx_name,
        snapshot.generic_name AS ext_generic_name,
        snapshot.brand_name AS ext_brand_name,
        snapshot.rxnorm_code,
        snapshot.ndc_code,
        CASE
            WHEN hp.generic_key IS NOT NULL
                 AND snapshot.generic_key IS NOT NULL
                 AND hp.generic_key = snapshot.generic_key
                 AND hp.brand_key IS NOT NULL
                 AND snapshot.brand_key IS NOT NULL
                 AND hp.brand_key = snapshot.brand_key
                THEN 'exact'
            ELSE 'normalized'
        END AS match_type,
        CASE
            WHEN hp.generic_key IS NOT NULL
                 AND snapshot.generic_key IS NOT NULL
                 AND hp.generic_key = snapshot.generic_key
                 AND hp.brand_key IS NOT NULL
                 AND snapshot.brand_key IS NOT NULL
                 AND hp.brand_key = snapshot.brand_key
                THEN 1.0
            ELSE 0.95
        END AS confidence
    FROM {hp_rx_codes} hp
    INNER JOIN {snapshot_codes} snapshot
        ON hp.generic_key IS NOT NULL
       AND snapshot.generic_key = hp.generic_key
),
brand_matches AS (
    SELECT
        hp.rx_code,
        hp.generic_name AS hp_generic_name,
        hp.brand_name AS hp_brand_name,
        hp.rx_name AS hp_rx_name,
        snapshot.generic_name AS ext_generic_name,
        snapshot.brand_name AS ext_brand_name,
        snapshot.rxnorm_code,
        snapshot.ndc_code,
        CASE
            WHEN hp.generic_key IS NOT NULL
                 AND snapshot.generic_key IS NOT NULL
                 AND hp.generic_key = snapshot.generic_key
                 AND hp.brand_key IS NOT NULL
                 AND snapshot.brand_key IS NOT NULL
                 AND hp.brand_key = snapshot.brand_key
                THEN 'exact'
            ELSE 'normalized'
        END AS match_type,
        CASE
            WHEN hp.generic_key IS NOT NULL
                 AND snapshot.generic_key IS NOT NULL
                 AND hp.generic_key = snapshot.generic_key
                 AND hp.brand_key IS NOT NULL
                 AND snapshot.brand_key IS NOT NULL
                 AND hp.brand_key = snapshot.brand_key
                THEN 1.0
            ELSE 0.90
        END AS confidence
    FROM {hp_rx_codes} hp
    INNER JOIN {snapshot_codes} snapshot
        ON hp.brand_key IS NOT NULL
       AND snapshot.brand_key = hp.brand_key
),
combined AS (
    SELECT * FROM generic_matches
    UNION ALL
    SELECT * FROM brand_matches
),
normalized AS (
    SELECT
        rx_code,
        'RXNORM'::varchar AS to_system,
        rxnorm_code AS to_code,
        match_type,
        confidence,
        COALESCE(hp_generic_name, ext_generic_name, hp_brand_name, ext_brand_name, hp_rx_name) AS display_name,
        COALESCE(hp_generic_name, ext_generic_name) AS generic_name,
        COALESCE(hp_brand_name, ext_brand_name) AS brand_name
    FROM combined
    WHERE rxnorm_code ~ '^[0-9]+$'
    UNION ALL
    SELECT
        rx_code,
        'NDC'::varchar AS to_system,
        ndc_code AS to_code,
        match_type,
        confidence,
        COALESCE(hp_generic_name, ext_generic_name, hp_brand_name, ext_brand_name, hp_rx_name) AS display_name,
        COALESCE(hp_generic_name, ext_generic_name) AS generic_name,
        COALESCE(hp_brand_name, ext_brand_name) AS brand_name
    FROM combined
    WHERE ndc_code ~ '^[0-9]{{11}}$'
),
dedup AS (
    SELECT
        rx_code,
        to_system,
        to_code,
        CASE WHEN bool_or(match_type = 'exact') THEN 'exact' ELSE 'normalized' END AS match_type,
        MAX(confidence) AS confidence,
        MAX(display_name) AS display_name,
        MAX(generic_name) AS generic_name,
        MAX(brand_name) AS brand_name
    FROM normalized
    GROUP BY rx_code, to_system, to_code
),
ranked AS (
    SELECT
        dedup.*,
        ROW_NUMBER() OVER (
            PARTITION BY dedup.rx_code, dedup.to_system
            ORDER BY
                dedup.confidence DESC,
                CASE WHEN dedup.match_type = 'exact' THEN 1 ELSE 0 END DESC,
                dedup.to_code ASC
        ) AS rank_in_system
    FROM dedup
    WHERE dedup.confidence >= :confidence_min
)
SELECT
    rx_code,
    to_system,
    to_code,
    match_type,
    confidence,
    display_name,
    generic_name,
    brand_name
FROM ranked
WHERE (to_system = 'NDC' AND rank_in_system <= :max_ndc_per_code)
   OR (to_system = 'RXNORM' AND rank_in_system <= :max_rxnorm_per_code);
"""


async def _create_snapshot_candidate_stage(stage_tables: SnapshotStageTables) -> None:
    """Rank bounded NDC and RxNorm candidates for every internal code."""

    await db.status(
        _SNAPSHOT_CANDIDATES_SQL.format(
            crosswalk_candidates=stage_tables.crosswalk_candidates,
            hp_rx_codes=stage_tables.hp_rx_codes,
            snapshot_codes=stage_tables.snapshot_codes,
        ),
        confidence_min=RX_CROSSWALK_CONFIDENCE_MIN,
        max_ndc_per_code=RX_CROSSWALK_MAX_NDC_PER_CODE,
        max_rxnorm_per_code=RX_CROSSWALK_MAX_RXNORM_PER_CODE,
    )
    await db.status(f"CREATE INDEX ON {stage_tables.crosswalk_candidates} (rx_code);")
    await db.status(f"CREATE INDEX ON {stage_tables.crosswalk_candidates} (to_system, to_code);")


async def _prepare_snapshot_candidate_tables(
    schema: str,
    prescription_table: str,
    source_layout: SnapshotSourceLayout,
    stage_tables: SnapshotStageTables,
) -> None:
    """Materialize indexed internal, snapshot, and candidate work tables."""

    await db.status(
        f"""
        CREATE UNLOGGED TABLE {stage_tables.hp_rx_codes} AS
        SELECT
            rx_code,
            COALESCE(total_claims, 0)::double precision AS total_claims,
            NULLIF(UPPER(REGEXP_REPLACE(COALESCE(generic_name, ''), '[^A-Za-z0-9]+', '', 'g')), '') AS generic_key,
            NULLIF(UPPER(REGEXP_REPLACE(COALESCE(brand_name, ''), '[^A-Za-z0-9]+', '', 'g')), '') AS brand_key,
            NULLIF(BTRIM(generic_name), '') AS generic_name,
            NULLIF(BTRIM(brand_name), '') AS brand_name,
            NULLIF(BTRIM(rx_name), '') AS rx_name
        FROM {schema}.{prescription_table}
        WHERE UPPER(COALESCE(rx_code_system, '')) = '{RX_INTERNAL_CODE_SYSTEM}'
          AND (COALESCE(BTRIM(generic_name), '') <> '' OR COALESCE(BTRIM(brand_name), '') <> '');
        """
    )
    await db.status(f"CREATE INDEX ON {stage_tables.hp_rx_codes} (generic_key);")
    await db.status(f"CREATE INDEX ON {stage_tables.hp_rx_codes} (brand_key);")
    await db.status(f"CREATE INDEX ON {stage_tables.hp_rx_codes} (rx_code);")
    await db.status(
        f"""
        CREATE UNLOGGED TABLE {stage_tables.snapshot_codes} AS
        SELECT
            NULLIF(UPPER(REGEXP_REPLACE(COALESCE(p.generic_name, ''), '[^A-Za-z0-9]+', '', 'g')), '') AS generic_key,
            NULLIF(UPPER(REGEXP_REPLACE(COALESCE(p.brand_name, ''), '[^A-Za-z0-9]+', '', 'g')), '') AS brand_key,
            NULLIF(BTRIM(p.generic_name), '') AS generic_name,
            NULLIF(BTRIM(p.brand_name), '') AS brand_name,
            NULLIF(REGEXP_REPLACE({source_layout.rxnorm_source_sql}, '[^0-9]+', '', 'g'), '') AS rxnorm_code,
            NULLIF(REGEXP_REPLACE({source_layout.ndc_source_sql}, '[^0-9]+', '', 'g'), '') AS ndc_code
        FROM {source_layout.schema}.{source_layout.product_table} p
        {source_layout.rxnorm_join_sql}
        {source_layout.package_join_sql}
        WHERE COALESCE(BTRIM(p.generic_name), '') <> '' OR COALESCE(BTRIM(p.brand_name), '') <> '';
        """
    )
    for indexed_column in ("generic_key", "brand_key", "rxnorm_code", "ndc_code"):
        await db.status(f"CREATE INDEX ON {stage_tables.snapshot_codes} ({indexed_column});")
    await _create_snapshot_candidate_stage(stage_tables)


async def _publish_snapshot_code_catalog(
    schema: str,
    code_catalog_table: str,
    candidate_table: str,
) -> None:
    """Publish the best snapshot description for each external code."""

    await db.status(
        f"""
        WITH dedup_catalog AS (
            SELECT DISTINCT ON (to_system, to_code)
                to_system,
                to_code,
                display_name,
                generic_name,
                brand_name,
                confidence,
                match_type,
                rx_code
            FROM {candidate_table}
            ORDER BY
                to_system,
                to_code,
                confidence DESC,
                CASE WHEN match_type = 'exact' THEN 1 ELSE 0 END DESC,
                rx_code ASC
        )
        INSERT INTO {code_catalog_table}
            (code_system, code, display_name, short_description, long_description, is_active, source, updated_at)
        SELECT
            to_system,
            to_code,
            COALESCE(NULLIF(BTRIM(display_name), ''), to_code),
            NULLIF(BTRIM(COALESCE(generic_name, brand_name)), ''),
            NULL,
            TRUE,
            'drug_api_snapshot',
            NOW()
        FROM dedup_catalog
        ON CONFLICT (code_system, code) DO UPDATE
        SET
            display_name = excluded.display_name,
            short_description = excluded.short_description,
            is_active = excluded.is_active,
            source = excluded.source,
            updated_at = excluded.updated_at;
        """
    )


async def _publish_snapshot_crosswalk_edges(
    schema: str,
    code_crosswalk_table: str,
    candidate_table: str,
) -> int:
    """Publish symmetric crosswalk edges from ranked snapshot candidates."""

    edge_rows = await db.status(
        f"""
        WITH edges AS (
            SELECT
                '{RX_INTERNAL_CODE_SYSTEM}'::varchar AS from_system,
                rx_code AS from_code,
                to_system,
                to_code,
                match_type,
                confidence
            FROM {candidate_table}
            UNION ALL
            SELECT
                to_system AS from_system,
                to_code AS from_code,
                '{RX_INTERNAL_CODE_SYSTEM}'::varchar AS to_system,
                rx_code AS to_code,
                match_type,
                confidence
            FROM {candidate_table}
        )
        INSERT INTO {code_crosswalk_table}
            (from_system, from_code, to_system, to_code, match_type, confidence, source, updated_at)
        SELECT
            edges.from_system,
            edges.from_code,
            edges.to_system,
            edges.to_code,
            edges.match_type,
            edges.confidence,
            'drug_api_snapshot',
            NOW()
        FROM edges
        ON CONFLICT (from_system, from_code, to_system, to_code) DO UPDATE
        SET
            match_type = excluded.match_type,
            confidence = excluded.confidence,
            source = excluded.source,
            updated_at = excluded.updated_at;
        """
    )
    return _safe_int(edge_rows, 0)


async def _enrich_rx_crosswalk_from_snapshot(
    *,
    schema: str,
    prescription_table: str,
    code_catalog_table: str,
    code_crosswalk_table: str,
) -> dict[str, int]:
    """Add normalized NDC and RxNorm edges from maintained snapshot tables."""

    source_layout = await _resolve_snapshot_source_layout()
    if source_layout is None:
        return {"mapped_codes": 0, "edges": 0}
    stage_tables = _snapshot_stage_tables(schema)
    await _drop_snapshot_stage_tables(stage_tables)
    try:
        await _prepare_snapshot_candidate_tables(
            schema,
            prescription_table,
            source_layout,
            stage_tables,
        )
        mapped_codes = _safe_int(
            await db.scalar(f"SELECT COUNT(DISTINCT rx_code) FROM {stage_tables.crosswalk_candidates};"),
            0,
        )
        if mapped_codes <= 0:
            return {"mapped_codes": 0, "edges": 0}
        await _publish_snapshot_code_catalog(
            schema,
            code_catalog_table,
            stage_tables.crosswalk_candidates,
        )
        edge_rows = await _publish_snapshot_crosswalk_edges(
            schema,
            code_crosswalk_table,
            stage_tables.crosswalk_candidates,
        )
        return {"mapped_codes": mapped_codes, "edges": edge_rows}
    finally:
        await _drop_snapshot_stage_tables(stage_tables)


async def _collect_unresolved_hp_rx_codes(
    *,
    schema: str,
    prescription_table: str,
    code_crosswalk_table: str,
    limit: int,
    serving_schema: str | None = None,
) -> list[dict[str, Any]]:
    if limit <= 0:
        return []
    from process.scoped_catalog_named_storage import qualified

    serving_crosswalk = qualified(serving_schema or schema, CodeCrosswalk.__tablename__)
    query_rows = await db.all(
        f"""
        SELECT
            p.rx_code,
            p.rx_name,
            p.generic_name,
            p.brand_name,
            p.total_claims
        FROM {schema}.{prescription_table} p
        WHERE UPPER(COALESCE(p.rx_code_system, '')) = '{RX_INTERNAL_CODE_SYSTEM}'
          AND NOT EXISTS (
              SELECT 1
              FROM (
                  SELECT from_system, from_code, to_system FROM {code_crosswalk_table}
                  UNION ALL
                  SELECT from_system, from_code, to_system FROM {serving_crosswalk}
              ) cw
              WHERE UPPER(COALESCE(cw.from_system, '')) = '{RX_INTERNAL_CODE_SYSTEM}'
                AND cw.from_code = p.rx_code
                AND UPPER(COALESCE(cw.to_system, '')) IN ('NDC', 'RXNORM')
          )
        ORDER BY COALESCE(p.total_claims, 0) DESC, p.rx_code ASC
        LIMIT :limit;
        """,
        limit=limit,
    )
    return [_row_to_dict(query_row) for query_row in query_rows or []]


async def _live_get_json(client: aiohttp.ClientSession, url: str, timeout: aiohttp.ClientTimeout) -> Any | None:
    try:
        async with client.get(url, timeout=timeout) as response:
            if response.status == 404:
                return None
            if response.status >= 400:
                logger.warning("Live RX crosswalk call failed status=%s url=%s", response.status, url)
                return None
            return await response.json(content_type=None)
    except Exception as exc:
        logger.warning("Live RX crosswalk call failed url=%s error=%r", url, exc)
        return None


async def _live_product_ndcs_for_terms(
    client: aiohttp.ClientSession,
    timeout: aiohttp.ClientTimeout,
    terms: list[str],
) -> list[str]:
    product_ndcs: list[str] = []
    for term in terms:
        products_payload = await _live_get_json(
            client,
            _drug_api_url(f"/name/{quote(term, safe='')}/products"),
            timeout,
        )
        product_ndcs.extend(_extract_product_ndcs(products_payload))
        if len(product_ndcs) >= RX_CROSSWALK_LIVE_MAX_PRODUCTS_PER_CODE:
            break
    return list(dict.fromkeys(product_ndcs))[:RX_CROSSWALK_LIVE_MAX_PRODUCTS_PER_CODE]


async def _live_package_ndcs(
    client: aiohttp.ClientSession,
    timeout: aiohttp.ClientTimeout,
    encoded_ndc: str,
) -> set[str]:
    packages_payload = await _live_get_json(client, _drug_api_url(f"/ndc/{encoded_ndc}/packages"), timeout)
    package_ndcs: set[str] = set()
    if not isinstance(packages_payload, list):
        return package_ndcs
    for package in packages_payload:
        if not isinstance(package, dict):
            continue
        normalized_ndc = _normalize_ndc11_code(package.get("ndc11")) or _normalize_ndc11_code(
            package.get("package_ndc")
        )
        if normalized_ndc:
            package_ndcs.add(normalized_ndc)
    return package_ndcs


async def _resolve_live_external_codes_for_entry(
    client: aiohttp.ClientSession,
    timeout: aiohttp.ClientTimeout,
    entry: dict[str, Any],
) -> dict[str, Any]:
    """Resolve one internal prescription code through the bounded drug API."""

    rx_code = str(entry.get("rx_code") or "").strip()
    if not rx_code:
        return {"rx_code": "", "rxnorm_codes": [], "ndc_codes": [], "display_name": None}

    terms: list[str] = []
    for candidate in (entry.get("generic_name"), entry.get("brand_name"), entry.get("rx_name")):
        text = str(candidate or "").strip()
        if not text:
            continue
        if _normalize_rx_name_key(text) and text not in terms:
            terms.append(text)

    product_ndcs = await _live_product_ndcs_for_terms(client, timeout, terms)

    rxnorm_codes: set[str] = set()
    ndc_codes: set[str] = set()
    display_name = (
        str(entry.get("generic_name") or entry.get("brand_name") or entry.get("rx_name") or "").strip() or None
    )

    for product_ndc in product_ndcs:
        encoded_ndc = quote(str(product_ndc), safe="")
        product_payload = await _live_get_json(client, _drug_api_url(f"/ndc/{encoded_ndc}"), timeout)
        if isinstance(product_payload, dict):
            display_name = (
                str(
                    product_payload.get("generic_name") or product_payload.get("brand_name") or display_name or ""
                ).strip()
                or display_name
            )
            for raw_rxnorm in product_payload.get("rxnorm_ids") or []:
                normalized_rxnorm = _normalize_rxnorm_code(raw_rxnorm)
                if normalized_rxnorm:
                    rxnorm_codes.add(normalized_rxnorm)
            normalized_product_ndc = _normalize_ndc11_code(product_payload.get("product_ndc"))
            if normalized_product_ndc:
                ndc_codes.add(normalized_product_ndc)

        ndc_codes.update(await _live_package_ndcs(client, timeout, encoded_ndc))

    return {
        "rx_code": rx_code,
        "display_name": display_name,
        "rxnorm_codes": sorted(rxnorm_codes)[:RX_CROSSWALK_MAX_RXNORM_PER_CODE],
        "ndc_codes": sorted(ndc_codes)[:RX_CROSSWALK_MAX_NDC_PER_CODE],
    }


async def _upsert_external_catalog_code(
    schema: str,
    code_catalog_table: str,
    crosswalk_target: ExternalCrosswalkTarget,
) -> None:
    """Upsert the external code referenced by a resolved crosswalk."""

    from process.scoped_catalog_named_storage import qualified

    is_private_input = code_catalog_table not in {
        CodeCatalog.__tablename__,
        qualified(schema, CodeCatalog.__tablename__),
    }
    marker_column = ", replace_short_description" if is_private_input else ""
    marker_value = ", FALSE" if is_private_input else ""
    await db.status(
        f"""
        INSERT INTO {code_catalog_table}
            (code_system, code, display_name, short_description, long_description, is_active, source, updated_at{marker_column})
        VALUES (
            CAST(:code_system AS varchar),
            CAST(:code AS varchar),
            :display_name,
            NULL,
            NULL,
            TRUE,
            :source,
            NOW(){marker_value}
        )
        ON CONFLICT (code_system, code) DO UPDATE
        SET
            display_name = excluded.display_name,
            is_active = excluded.is_active,
            source = excluded.source,
        updated_at = excluded.updated_at;
        """,
        code_system=crosswalk_target.code_system,
        code=crosswalk_target.code,
        display_name=crosswalk_target.display_name or crosswalk_target.code,
        source=crosswalk_target.crosswalk_source,
    )


async def _upsert_external_crosswalk_edge(
    schema: str,
    code_crosswalk_table: str,
    crosswalk_target: ExternalCrosswalkTarget,
    is_reverse: bool,
) -> int:
    """Upsert one direction of a normalized external-code edge."""

    if is_reverse:
        from_system = crosswalk_target.code_system
        from_code = crosswalk_target.code
        to_system = RX_INTERNAL_CODE_SYSTEM
        to_code = crosswalk_target.hp_code
    else:
        from_system = RX_INTERNAL_CODE_SYSTEM
        from_code = crosswalk_target.hp_code
        to_system = crosswalk_target.code_system
        to_code = crosswalk_target.code
    edge_rows = await db.status(
        f"""
        INSERT INTO {code_crosswalk_table}
            (
                from_system,
                from_code,
                to_system,
                to_code,
                match_type,
                confidence,
                source,
                updated_at
            )
        VALUES (
            CAST(:from_system AS varchar),
            CAST(:from_code AS varchar),
            CAST(:to_system AS varchar),
            CAST(:to_code AS varchar),
            :match_type,
            :confidence,
            :source,
            NOW()
        )
        ON CONFLICT (from_system, from_code, to_system, to_code) DO UPDATE
        SET
            match_type = excluded.match_type,
            confidence = excluded.confidence,
            source = excluded.source,
        updated_at = excluded.updated_at;
        """,
        from_system=from_system,
        from_code=from_code,
        to_system=to_system,
        to_code=to_code,
        match_type="normalized",
        confidence=crosswalk_target.confidence,
        source=crosswalk_target.crosswalk_source,
    )
    return _safe_int(edge_rows, 0)


async def _upsert_external_code_and_edges(
    *,
    schema: str,
    code_catalog_table: str,
    code_crosswalk_table: str,
    target: ExternalCrosswalkTarget,
) -> int:
    """Upsert one external code and symmetric normalized crosswalk edges."""

    if not target.hp_code or not target.code_system or not target.code:
        return 0
    await _upsert_external_catalog_code(schema, code_catalog_table, target)
    forward_rows = await _upsert_external_crosswalk_edge(
        schema,
        code_crosswalk_table,
        target,
        is_reverse=False,
    )
    reverse_rows = await _upsert_external_crosswalk_edge(
        schema,
        code_crosswalk_table,
        target,
        is_reverse=True,
    )
    return forward_rows + reverse_rows


async def _upsert_live_resolution(
    resolution: dict[str, Any],
    *,
    schema: str,
    code_catalog_table: str,
    code_crosswalk_table: str,
    default_confidence: float,
    crosswalk_source: str,
) -> tuple[int, int]:
    hp_code = str(resolution.get("rx_code") or "").strip()
    rxnorm_codes = resolution.get("rxnorm_codes") or []
    ndc_codes = resolution.get("ndc_codes") or []
    if not hp_code or (not rxnorm_codes and not ndc_codes):
        return 0, 0

    display_name = str(resolution.get("display_name") or "").strip() or None
    inserted_edges = 0
    for rxnorm_code in rxnorm_codes:
        normalized_rxnorm = _normalize_rxnorm_code(rxnorm_code)
        if not normalized_rxnorm:
            continue
        inserted_edges += await _upsert_external_code_and_edges(
            schema=schema,
            code_catalog_table=code_catalog_table,
            code_crosswalk_table=code_crosswalk_table,
            target=ExternalCrosswalkTarget(
                hp_code=hp_code,
                code_system="RXNORM",
                code=normalized_rxnorm,
                display_name=display_name,
                confidence=default_confidence,
                crosswalk_source=crosswalk_source,
            ),
        )

    for ndc_code in ndc_codes:
        normalized_ndc = _normalize_ndc11_code(ndc_code)
        if not normalized_ndc:
            continue
        inserted_edges += await _upsert_external_code_and_edges(
            schema=schema,
            code_catalog_table=code_catalog_table,
            code_crosswalk_table=code_crosswalk_table,
            target=ExternalCrosswalkTarget(
                hp_code=hp_code,
                code_system="NDC",
                code=normalized_ndc,
                display_name=display_name,
                confidence=default_confidence,
                crosswalk_source=crosswalk_source,
            ),
        )

    return 1, inserted_edges


async def _live_crosswalk_client_and_timeout() -> tuple[Any, aiohttp.ClientTimeout]:
    client = await get_http_client(use_proxy=DRUG_CLAIMS_USE_PROXY)
    timeout = aiohttp.ClientTimeout(
        total=RX_CROSSWALK_LIVE_TIMEOUT_SECONDS,
        connect=min(5.0, RX_CROSSWALK_LIVE_TIMEOUT_SECONDS),
        sock_read=RX_CROSSWALK_LIVE_TIMEOUT_SECONDS,
    )
    return client, timeout


async def _is_live_drug_api_available(client: Any, timeout: aiohttp.ClientTimeout) -> bool:
    healthcheck = await _live_get_json(client, _drug_api_url("/"), timeout)
    if isinstance(healthcheck, dict):
        return True
    logger.warning(
        "Skipping live RX crosswalk enrichment; drug-api unavailable at %s",
        _drug_api_url("/"),
    )
    return False


async def _enrich_rx_crosswalk_from_live(
    *,
    schema: str,
    prescription_table: str,
    code_catalog_table: str,
    code_crosswalk_table: str,
    serving_schema: str | None = None,
) -> dict[str, int]:
    """Resolve bounded unresolved prescription codes through the live API."""

    unresolved_rows = await _collect_unresolved_hp_rx_codes(
        schema=schema,
        serving_schema=serving_schema,
        prescription_table=prescription_table,
        code_crosswalk_table=code_crosswalk_table,
        limit=RX_CROSSWALK_LIVE_MAX_CODES,
    )
    attempted = len(unresolved_rows)
    if attempted <= 0:
        return {"attempted": 0, "mapped_codes": 0, "edges": 0}

    mapped_codes = 0
    total_edges = 0
    crosswalk_source = "drug_api_live"
    default_confidence = max(RX_CROSSWALK_CONFIDENCE_MIN, 0.88)

    client, timeout = await _live_crosswalk_client_and_timeout()

    async with client:
        if not await _is_live_drug_api_available(client, timeout):
            return {"attempted": attempted, "mapped_codes": 0, "edges": 0}

        semaphore = asyncio.Semaphore(RX_CROSSWALK_LIVE_CONCURRENCY)

        async def _resolve_one(entry: dict[str, Any]) -> dict[str, Any]:
            async with semaphore:
                return await _resolve_live_external_codes_for_entry(client, timeout, entry)

        for batch in _chunk_rows(unresolved_rows, RX_CROSSWALK_BATCH_SIZE):
            batch_resolutions = await asyncio.gather(
                *[_resolve_one(entry) for entry in batch],
                return_exceptions=True,
            )
            for resolution in batch_resolutions:
                if isinstance(resolution, Exception):
                    logger.warning("Live RX crosswalk resolver task failed: %r", resolution)
                    continue
                mapped_increment, edge_increment = await _upsert_live_resolution(
                    resolution,
                    schema=schema,
                    code_catalog_table=code_catalog_table,
                    code_crosswalk_table=code_crosswalk_table,
                    default_confidence=default_confidence,
                    crosswalk_source=crosswalk_source,
                )
                mapped_codes += mapped_increment
                total_edges += edge_increment

    return {"attempted": attempted, "mapped_codes": mapped_codes, "edges": total_edges}


async def _mark_staged_prescription_rollup(classes, schema, serving_schema):
    rollup = classes["PricingProviderPrescriptionAutocomplete"].__tablename__
    provider_name = prescription_autocomplete_source_fingerprint_sql(
        schema=serving_schema, provider_table=PricingProviderPrescription.__main_table__
    )
    await db.status(f"UPDATE {schema}.{rollup} SET source_relation_fingerprint={provider_name};")


async def _publish_by_table_rename(classes: dict[str, type], schema: str) -> None:
    """Finish the private rollup before retrying the short serving-name switch."""
    await _mark_staged_prescription_rollup(classes, schema, schema)
    for attempt in range(1, 31):
        try:
            async with db.transaction():
                await db.status("SET LOCAL lock_timeout='75ms'")
                await _replace_drug_tables(classes, schema)
            return
        except Exception as error:
            await wait_for_publication_lock(error, attempt, max_attempts=30)


async def _replace_drug_tables(classes, schema):
    final_classes = (
        PricingPrescription,
        PricingProviderPrescription,
        PricingProviderPrescriptionAutocomplete,
    )

    for cls in final_classes:
        staging_class = classes[cls.__name__]
        table = cls.__main_table__
        await db.status(f"DROP TABLE IF EXISTS {schema}.{table};")
        await db.status(f"ALTER TABLE {schema}.{staging_class.__tablename__} RENAME TO {table};")

        await db.status(
            f"ALTER INDEX IF EXISTS {schema}.{staging_class.__tablename__}_idx_primary RENAME TO {table}_idx_primary;"
        )

        move_indexes = []
        if hasattr(cls, "__my_initial_indexes__") and cls.__my_initial_indexes__:
            move_indexes += cls.__my_initial_indexes__
        if hasattr(cls, "__my_additional_indexes__") and cls.__my_additional_indexes__:
            move_indexes += cls.__my_additional_indexes__

        for index in move_indexes:
            elements = index.get("index_elements")
            if not elements:
                continue
            base_name = index.get("name") or f"{table}_{'_'.join(elements)}_idx"
            staging_name = index.get("staging_name") or base_name
            await db.status(
                f"ALTER INDEX IF EXISTS {schema}.{staging_class.__tablename__}_{staging_name} RENAME TO {base_name};"
            )


def _parse_drug_claims_positive_int(raw_cap: Any, *, field_name: str) -> int:
    if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < 1:
        raise ValueError(f"Drug claims {field_name} must be a positive integer, got {raw_cap!r}")
    return raw_cap


def _parse_drug_claims_test_overrides(
    task: Mapping[str, Any],
    *,
    test_mode: bool,
) -> tuple[dict[str, int], int | None]:
    raw_row_limits = task.get("test_row_limits")
    raw_max_bytes = task.get("test_max_download_bytes")
    if (raw_row_limits is not None or raw_max_bytes is not None) and not test_mode:
        raise ValueError("Drug claims test cap overrides require test_mode=True.")
    row_limits_by_dataset: dict[str, int] = {}
    if raw_row_limits is not None:
        if not isinstance(raw_row_limits, Mapping):
            raise ValueError("Drug claims 'test_row_limits' must be a mapping.")
        for dataset_key, raw_limit in raw_row_limits.items():
            if dataset_key not in DATASET_BY_KEY:
                raise ValueError(f"Unknown drug claims test_row_limits dataset key: {dataset_key!r}")
            row_limits_by_dataset[dataset_key] = _parse_drug_claims_positive_int(
                raw_limit,
                field_name=f"test_row_limits[{dataset_key!r}]",
            )
    max_download_bytes = (
        _parse_drug_claims_positive_int(raw_max_bytes, field_name="test_max_download_bytes")
        if raw_max_bytes is not None
        else None
    )
    return row_limits_by_dataset, max_download_bytes


def _drug_claims_start_request(
    ctx: dict[str, Any],
    task: dict[str, Any],
) -> DrugClaimsStartRequest:
    """Validate and normalize the durable start-job identity."""

    redis = ctx.get("redis")
    if redis is None:
        raise RuntimeError("ARQ redis context is unavailable for drug claims start job.")
    test_mode = bool(task.get("test_mode", False))
    test_row_limits, test_max_download_bytes = _parse_drug_claims_test_overrides(task, test_mode=test_mode)
    import_id = _normalize_import_id(task.get("import_id"))
    run_id = _normalize_run_id(task.get("run_id"))
    return DrugClaimsStartRequest(
        test_mode=test_mode,
        import_id=import_id,
        run_id=run_id,
        stage_suffix=_build_stage_suffix(import_id, run_id),
        redis=redis,
        test_row_limits=test_row_limits,
        test_max_download_bytes=test_max_download_bytes,
    )


async def _prepare_drug_claims_sources(
    request: DrugClaimsStartRequest,
) -> tuple[str, dict[str, list[dict[str, Any]]], DrugClaimsWorkspace]:
    """Prepare staging and resolve the complete CMS source contract."""

    await ensure_database(request.test_mode)
    staging_started_at = _step_start("prepare staging tables")
    from process.shared_catalog_writer_stage import start_options

    _, schema = await _prepare_tables(
        request.stage_suffix, request.test_mode, **start_options("drug-claims", request.run_id, request.test_mode)
    )
    _step_end("prepare staging tables", staging_started_at)
    catalog_started_at = _step_start("fetch CMS catalog")
    catalog = await _fetch_catalog()
    _step_end("fetch CMS catalog", catalog_started_at)
    source_resolution_started_at = _step_start("resolve CMS sources")
    source_descriptors_by_dataset = _resolve_sources(catalog, test_mode=request.test_mode)
    _step_end("resolve CMS sources", source_resolution_started_at)
    work_dir = _run_dir(request.import_id, request.run_id)
    workspace = DrugClaimsWorkspace(
        work_dir=work_dir,
        downloads_dir=work_dir / "downloads",
        chunks_root=work_dir / "chunks",
    )
    workspace.chunks_root.mkdir(parents=True, exist_ok=True)
    await _init_run_state(request.redis, request.run_id, 0)
    return schema, source_descriptors_by_dataset, workspace


async def _download_split_drug_claims_source(
    request: DrugClaimsStartRequest,
    workspace: DrugClaimsWorkspace,
    dataset_key: str,
    source_descriptor: dict[str, Any],
    source_index: int,
    semaphore: asyncio.Semaphore,
) -> tuple[str, list[dict[str, Any]]]:
    """Download and split one year of one CMS dataset."""

    async with semaphore:
        reporting_year = max(_safe_int(source_descriptor.get("reporting_year"), 2013), 2013)
        step_started_at = _step_start(f"download+split {dataset_key} year={reporting_year}")
        try:
            download_kwargs = (
                {"max_download_bytes": request.test_max_download_bytes}
                if request.test_max_download_bytes is not None
                else {}
            )
            local_path = await _download_source_file(
                dataset_key,
                source_descriptor,
                str(workspace.downloads_dir),
                request.test_mode,
                reporting_year=reporting_year,
                **download_kwargs,
            )
            row_limit_override = request.test_row_limits.get(dataset_key)
            split_kwargs = {"row_limit_override": row_limit_override} if row_limit_override is not None else {}
            split_chunks = await _split_source_into_chunks(
                dataset_key=dataset_key,
                source_path=local_path,
                chunks_dir=workspace.chunks_root / dataset_key / f"{reporting_year}_{source_index:04d}",
                test_mode=request.test_mode,
                **split_kwargs,
            )
            for chunk_manifest in split_chunks:
                chunk_manifest["reporting_year"] = reporting_year
                chunk_manifest["source_index"] = source_index
            return dataset_key, split_chunks
        finally:
            _step_end(f"download+split {dataset_key} year={reporting_year}", step_started_at)


async def _enqueue_drug_claims_chunk(
    request: DrugClaimsStartRequest,
    schema: str,
    chunk_manifest: dict[str, Any],
) -> None:
    """Queue one split chunk with a deterministic id and normalized year."""

    reporting_year = max(_safe_int(chunk_manifest.get("reporting_year"), 2013), 2013)
    source_index = max(_safe_int(chunk_manifest.get("source_index"), 0), 0)
    chunk_index = max(_safe_int(chunk_manifest.get("chunk_index"), 0), 0)
    unique_chunk_id = f"{chunk_manifest['dataset_key']}:{reporting_year}:{source_index}:{chunk_index}"
    chunk_job_by_field = {
        "import_id": request.import_id,
        "run_id": request.run_id,
        "stage_suffix": request.stage_suffix,
        "schema": schema,
        "test_mode": request.test_mode,
        "dataset_key": chunk_manifest["dataset_key"],
        "chunk_id": unique_chunk_id,
        "chunk_path": chunk_manifest["chunk_path"],
        "reporting_year": reporting_year,
    }
    await request.redis.enqueue_job(
        "drug_claims_process_chunk",
        chunk_job_by_field,
        _queue_name=DRUG_CLAIMS_QUEUE_NAME,
        _job_id=_chunk_job_id(
            request.run_id,
            chunk_manifest["dataset_key"],
            source_index,
            reporting_year,
            chunk_index,
        ),
    )


async def _collect_and_enqueue_source_chunks(
    request: DrugClaimsStartRequest,
    schema: str,
    source_descriptors_by_dataset: dict[str, list[dict[str, Any]]],
    workspace: DrugClaimsWorkspace,
) -> list[dict[str, Any]]:
    """Run bounded source work and enqueue chunks as each source completes."""

    source_count = sum(len(source_descriptors_by_dataset.get(dataset.key, [])) for dataset in DATASETS)
    semaphore = asyncio.Semaphore(min(DRUG_CLAIMS_DOWNLOAD_CONCURRENCY, max(source_count, 1)))
    source_tasks = [
        asyncio.create_task(
            _download_split_drug_claims_source(
                request,
                workspace,
                dataset.key,
                source_descriptor,
                source_index,
                semaphore,
            )
        )
        for dataset in DATASETS
        for source_index, source_descriptor in enumerate(source_descriptors_by_dataset.get(dataset.key, []))
    ]
    all_chunks: list[dict[str, Any]] = []
    try:
        for completed_source in asyncio.as_completed(source_tasks):
            _, split_chunks = await completed_source
            for chunk_manifest in split_chunks:
                await _enqueue_drug_claims_chunk(request, schema, chunk_manifest)
            if split_chunks:
                await _increment_total_chunks(
                    request.redis,
                    request.run_id,
                    len(split_chunks),
                )
                all_chunks.extend(split_chunks)
    finally:
        for source_task in source_tasks:
            if not source_task.done():
                source_task.cancel()
    return all_chunks


def _persist_drug_claims_manifest(
    request: DrugClaimsStartRequest,
    schema: str,
    workspace: DrugClaimsWorkspace,
    source_descriptors_by_dataset: dict[str, list[dict[str, Any]]],
    chunks: list[dict[str, Any]],
) -> Path:
    """Write the exact finalize handoff consumed by retryable workers."""

    run_manifest_by_field = {
        "import_id": request.import_id,
        "run_id": request.run_id,
        "stage_suffix": request.stage_suffix,
        "schema": schema,
        "test_mode": request.test_mode,
        "sources": source_descriptors_by_dataset,
        "chunks": chunks,
        "total_chunks": len(chunks),
        "created_at": datetime.datetime.utcnow().isoformat(),
        "work_dir": str(workspace.work_dir),
    }
    manifest_path = _manifest_path(workspace.work_dir)
    _write_manifest(manifest_path, run_manifest_by_field)
    return manifest_path


async def _enqueue_drug_claims_finalize(
    request: DrugClaimsStartRequest,
    schema: str,
    manifest_path: Path,
) -> None:
    """Queue finalization after the complete manifest is durable."""

    await request.redis.enqueue_job(
        "drug_claims_finalize",
        {
            "import_id": request.import_id,
            "run_id": request.run_id,
            "stage_suffix": request.stage_suffix,
            "schema": schema,
            "manifest_path": str(manifest_path),
            "test_mode": request.test_mode,
        },
        _queue_name=DRUG_CLAIMS_FINISH_QUEUE_NAME,
        _job_id=f"drug_claims_finalize_{request.run_id}",
    )


async def _mark_drug_claims_chunks_queued(
    request: DrugClaimsStartRequest,
    total_chunks: int,
) -> None:
    """Publish the control-plane result of successful split and enqueue."""

    await mark_control_run(
        request.run_id,
        status="running",
        phase_detail="drug-claims chunks queued",
        progress_message="chunks queued",
        metrics={"total_chunks": total_chunks, "stage_suffix": request.stage_suffix},
        progress={
            "unit": "chunks",
            "total": total_chunks,
            "done": 0,
            "pct": 0,
            "message": "chunks queued",
            "phase": "drug-claims chunks queued",
        },
    )


def _find_missing_drug_claim_sources(
    source_descriptors_by_dataset: dict[str, list[dict[str, Any]]],
    chunks: list[dict[str, Any]],
) -> list[str]:
    """Identify required source files that produced no processable chunk."""

    observed_source_keys = {
        (
            str(chunk_manifest.get("dataset_key") or ""),
            _safe_int(chunk_manifest.get("source_index"), -1),
        )
        for chunk_manifest in chunks
    }
    missing_sources = []
    for dataset in DATASETS:
        source_descriptors = source_descriptors_by_dataset.get(dataset.key) or []
        if not source_descriptors:
            missing_sources.append(f"{dataset.key}:no-source")
            continue
        for source_index, _source_descriptor in enumerate(source_descriptors):
            if (dataset.key, source_index) not in observed_source_keys:
                missing_sources.append(f"{dataset.key}:{source_index}")
    return missing_sources


def _validate_drug_claims_finalize_manifest(
    request: DrugClaimsFinalizeRequest,
) -> None:
    """Require a complete durable handoff before live-table publication."""

    chunk_manifests = request.manifest.get("chunks")
    source_descriptors_by_dataset = request.manifest.get("sources")
    total_chunks = _safe_int(request.manifest.get("total_chunks"), -1)
    if not isinstance(chunk_manifests, list) or not chunk_manifests:
        raise RuntimeError("Drug claims finalize requires a nonempty chunk manifest.")
    if total_chunks != len(chunk_manifests):
        raise RuntimeError("Drug claims finalize chunk count does not match its manifest.")
    if not isinstance(source_descriptors_by_dataset, dict):
        raise RuntimeError("Drug claims finalize requires source descriptors.")
    missing_sources = _find_missing_drug_claim_sources(
        source_descriptors_by_dataset,
        chunk_manifests,
    )
    if missing_sources:
        raise RuntimeError(f"Drug claims finalize is missing required source chunks: {', '.join(missing_sources)}")
    if (
        str(request.manifest.get("import_id") or "") != request.import_id
        or str(request.manifest.get("run_id") or "") != request.run_id
        or str(request.manifest.get("stage_suffix") or "") != request.stage_suffix
    ):
        raise RuntimeError("Drug claims finalize identity does not match its manifest.")


async def _fail_empty_drug_claims_sources(
    request: DrugClaimsStartRequest,
    missing_sources: list[str],
) -> None:
    """Record a fail-closed start result before preserving live tables."""

    await mark_control_run(
        request.run_id,
        status="failed",
        phase_detail="drug-claims source produced no rows",
        progress_message="source produced no processable rows",
        metrics={"missing_sources": missing_sources},
    )


async def drug_claims_start(ctx, task: dict[str, Any] | None = None) -> dict[str, Any]:
    """Prepare staging, split sources, and enqueue drug-claims chunks."""

    request = _drug_claims_start_request(ctx, task or {})
    total_start = _step_start(
        "drug-claims enqueue+split "
        f"(test_mode={request.test_mode}, import_id={request.import_id}, "
        f"run_id={request.run_id}, stage={request.stage_suffix})"
    )
    await mark_control_run(
        request.run_id,
        status="running",
        phase_detail="drug-claims split running",
        progress_message="splitting source files",
    )
    # Finalize owns the run once it is enqueued.
    async with control_run_failure_guard(request.run_id, "drug-claims start failed"):
        schema, source_descriptors_by_dataset, workspace = await _prepare_drug_claims_sources(request)
        chunk_enqueue_started_at = _step_start("download+split+enqueue chunks (streaming)")
        chunks = await _collect_and_enqueue_source_chunks(
            request,
            schema,
            source_descriptors_by_dataset,
            workspace,
        )
        _step_end("download+split+enqueue chunks (streaming)", chunk_enqueue_started_at)
        missing_sources = _find_missing_drug_claim_sources(
            source_descriptors_by_dataset,
            chunks,
        )
        if missing_sources:
            await _fail_empty_drug_claims_sources(request, missing_sources)
            raise ControlRunFailureRecorded(
                f"Drug claims import produced no processable rows for required sources: {', '.join(missing_sources)}"
            )
        manifest_path = _persist_drug_claims_manifest(
            request,
            schema,
            workspace,
            source_descriptors_by_dataset,
            chunks,
        )
        await _enqueue_drug_claims_finalize(request, schema, manifest_path)
    _step_end(
        "drug-claims enqueue+split "
        f"(test_mode={request.test_mode}, import_id={request.import_id}, "
        f"run_id={request.run_id}, stage={request.stage_suffix})",
        total_start,
    )
    await _mark_drug_claims_chunks_queued(request, len(chunks))
    return {
        "ok": True,
        "queued": True,
        "import_id": request.import_id,
        "run_id": request.run_id,
        "stage_suffix": request.stage_suffix,
        "total_chunks": len(chunks),
        "manifest_path": str(manifest_path),
    }


async def drug_claims_process_chunk(ctx, task: dict[str, Any] | None = None) -> dict[str, Any]:
    """Process one validated drug-claims chunk and record progress."""

    task = task or {}
    # arq never reruns a job that raised, so finalize would wait for this chunk forever.
    async with control_run_failure_guard(str(task.get("run_id") or ""), "drug-claims chunk failed"):
        return await _process_drug_claims_chunk(ctx, task)


async def _process_drug_claims_chunk(ctx, task: dict[str, Any]) -> dict[str, Any]:
    dataset_key = str(task.get("dataset_key") or "")
    chunk_id = str(task.get("chunk_id") or "")
    chunk_path = str(task.get("chunk_path") or "")
    import_id_val = _normalize_import_id(task.get("import_id"))
    stage_suffix = str(task.get("stage_suffix") or _build_stage_suffix(import_id_val, str(task.get("run_id") or "")))
    schema = str(task.get("schema") or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", bool(task.get("test_mode"))))
    run_id = str(task.get("run_id") or "")
    test_mode = bool(task.get("test_mode", False))

    if not dataset_key or not chunk_id or not chunk_path:
        raise RuntimeError("Chunk payload is missing required fields: dataset_key/chunk_id/chunk_path.")
    if not Path(chunk_path).exists():
        raise RuntimeError(f"Chunk file does not exist: {chunk_path}")

    await ensure_database(test_mode)
    classes = _staging_classes(stage_suffix, schema)
    year = max(_safe_int(task.get("reporting_year"), 2013), 2013)

    if dataset_key == "provider_drug":
        await _load_provider_drug_rows(
            chunk_path,
            classes["PricingProviderPrescription"],
            year,
            test_mode=False,
        )
    elif dataset_key == "drug_spending":
        await _load_drug_spending_rows(
            chunk_path,
            classes["PricingPrescription"],
            year,
            test_mode=False,
        )
    else:
        raise RuntimeError(f"Unsupported dataset_key for chunk processing: {dataset_key}")

    redis = ctx.get("redis")
    if redis is not None and run_id:
        await _mark_chunk_done_with_retry(redis, run_id, chunk_id)
        total_chunks, done_chunks = await _get_run_progress(redis, run_id, 0)
        enqueue_live_progress(
            run_id=run_id,
            importer="drug-claims",
            status="running",
            phase="drug-claims chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"processed {done_chunks}/{total_chunks} chunks",
        )

    return {
        "ok": True,
        "chunk_id": chunk_id,
        "dataset_key": dataset_key,
    }


def _drug_claims_finalize_request(
    ctx: dict[str, Any],
    task: dict[str, Any],
    test_mode: bool,
) -> DrugClaimsFinalizeRequest:
    """Resolve retry-stable finalize identity from task and manifest."""

    import_id = _normalize_import_id(task.get("import_id"))
    manifest_path = str(task.get("manifest_path") or "")
    manifest = _read_manifest(manifest_path) if manifest_path else {}
    run_id = str(task.get("run_id") or manifest.get("run_id") or "")
    stage_suffix = str(
        task.get("stage_suffix") or manifest.get("stage_suffix") or _build_stage_suffix(import_id, run_id)
    )
    schema = str(task.get("schema") or get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", test_mode))
    expected_chunks = _safe_int(
        manifest.get("total_chunks"),
        _safe_int(task.get("total_chunks"), 0),
    )
    return DrugClaimsFinalizeRequest(
        test_mode=test_mode,
        import_id=import_id,
        run_id=run_id,
        stage_suffix=stage_suffix,
        schema=schema,
        redis=ctx.get("redis"),
        manifest=manifest,
        expected_chunks=expected_chunks,
    )


async def _await_drug_claims_finalize_permission(
    request: DrugClaimsFinalizeRequest,
) -> dict[str, Any] | None:
    """Wait for all chunks and acquire the single-publisher lock."""

    if request.redis is None:
        raise RuntimeError("ARQ redis context is unavailable for drug claims finalize job.")
    if not request.run_id:
        raise RuntimeError("Drug claims finalize run_id is required.")
    finalized_key = _state_key(request.run_id, "finalized")
    if await request.redis.get(finalized_key):
        return {
            "ok": True,
            "already_finalized": True,
            "run_id": request.run_id,
            "import_id": request.import_id,
        }
    if await has_control_run_ended(request.run_id):
        return {"ok": False, "run_ended": True, "run_id": request.run_id, "import_id": request.import_id}
    total_chunks, done_chunks = await _get_run_progress(
        request.redis,
        request.run_id,
        request.expected_chunks,
    )
    if done_chunks < total_chunks:
        enqueue_live_progress(
            run_id=request.run_id,
            importer="drug-claims",
            status="running",
            phase="drug-claims chunks running",
            unit="chunks",
            done=done_chunks,
            total=total_chunks,
            message=f"waiting for chunks {done_chunks}/{total_chunks}",
        )
        print(
            f"[finalize] waiting for chunks: done={done_chunks}/{total_chunks} run_id={request.run_id}",
            flush=True,
        )
        raise Retry(defer=DRUG_CLAIMS_FINISH_RETRY_SECONDS)
    if not await _has_claimed_finalize_lock(
        request.redis,
        request.run_id,
        request.finalize_lock_token,
    ):
        raise Retry(defer=DRUG_CLAIMS_FINISH_RETRY_SECONDS)
    try:
        await _mark_drug_claims_finalize_started(
            request,
            total_chunks,
            done_chunks,
        )
    except BaseException:
        await _release_finalize_lock_safely(request)
        raise
    return None


async def _mark_drug_claims_finalize_started(
    request: DrugClaimsFinalizeRequest,
    total_chunks: int,
    done_chunks: int,
) -> None:
    """Record that one lock-owning worker has begun finalization."""

    await mark_control_run(
        request.run_id,
        status="finalizing",
        phase_detail="drug-claims finalizing",
        progress_message="finalizing",
        progress={
            "unit": "chunks",
            "total": total_chunks,
            "done": done_chunks,
            "pct": 99,
            "message": "finalizing",
            "phase": "drug-claims finalizing",
        },
    )


def _require_safe_drug_claims_publish_target(
    request: DrugClaimsFinalizeRequest,
    *,
    target_schema: str | None = None,
) -> None:
    """Refuse live-schema publication for test-mode drug-claims runs."""
    live_schema = get_import_schema("HLTHPRT_DB_SCHEMA", "mrf", False)
    effective_schema = target_schema or request.schema
    is_test_run = request.test_mode or bool(request.manifest.get("test_mode"))
    if is_test_run and effective_schema == live_schema:
        raise RuntimeError(f"Refusing to publish test-mode drug-claims run into live schema {live_schema!r}.")


async def _materialize_and_publish_drug_claims(
    request: DrugClaimsFinalizeRequest,
) -> None:
    """Materialize dimensions, build deferred indexes, and publish atomically."""

    _require_safe_drug_claims_publish_target(request)
    classes = _staging_classes(request.stage_suffix, request.schema)
    await order_staged_provider_prescriptions(db, request.schema, classes["PricingProviderPrescription"])
    live_tables_started_at = _step_start("ensure live code tables")
    await _ensure_live_code_tables(request.schema)
    _step_end("ensure live code tables", live_tables_started_at)
    materialization_started_at = _step_start("materialize prescription/code dimensions")
    await _materialize_prescription_and_code_rows(classes, request.schema)
    _step_end("materialize prescription/code dimensions", materialization_started_at)
    if DRUG_CLAIMS_DEFER_STAGE_INDEXES:
        index_build_started_at = _step_start("build staging indexes")
        await _build_staging_indexes(classes, request.schema)
        _step_end("build staging indexes", index_build_started_at)
    publish_started_at = _step_start("publish staging -> final (transactional rename)")
    await _publish_by_table_rename(classes, request.schema)
    _step_end("publish staging -> final (transactional rename)", publish_started_at)


async def _prepare_drug_writer(request):
    from process import shared_catalog_writer_stage as stage

    _require_safe_drug_claims_publish_target(request, target_schema=stage.serving_schema())
    classes = _staging_classes(request.stage_suffix, request.schema)

    async def prepare(_session, target):
        """Build prescription dimensions and collect the corresponding dictionary changes."""
        await order_staged_provider_prescriptions(db, request.schema, classes["PricingProviderPrescription"])
        await _materialize_prescription_and_code_rows(
            classes, request.schema, target, serving_schema=stage.serving_schema()
        )
        if DRUG_CLAIMS_DEFER_STAGE_INDEXES:
            await _build_staging_indexes(classes, request.schema)
        await _mark_staged_prescription_rollup(classes, request.schema, stage.serving_schema())
        return {"stage_suffix": request.stage_suffix, "schema": stage.serving_schema(), "import_id": request.import_id}

    return await stage.prepare_source(
        db,
        stage.serving_schema(),
        request.run_id,
        {"drug-claims"},
        {model: classes[model.__name__] for model in stage.DRUG},
        prepare,
        source_schema=request.schema,
    )


async def _mark_drug_claims_finalized(request: DrugClaimsFinalizeRequest) -> None:
    """Persist the finalize fence after successful publication."""

    if request.redis is None or not request.run_id:
        return
    finalized_key = _state_key(request.run_id, "finalized")
    await request.redis.set(
        finalized_key,
        "1",
        ex=DRUG_CLAIMS_REDIS_TTL_SECONDS,
    )
    await request.redis.expire(finalized_key, DRUG_CLAIMS_REDIS_TTL_SECONDS)


def _cleanup_drug_claims_workdir(request: DrugClaimsFinalizeRequest) -> None:
    """Remove a completed run workspace unless retention was requested."""

    if not request.manifest:
        return
    work_dir_text = str(request.manifest.get("work_dir") or "").strip()
    if not work_dir_text or DRUG_CLAIMS_KEEP_WORKDIR:
        return
    work_dir_root = Path(DRUG_CLAIMS_WORKDIR).expanduser().resolve()
    expected_work_dir = (work_dir_root / request.import_id / request.run_id).resolve()
    run_work_dir = Path(work_dir_text).expanduser().resolve()
    try:
        expected_work_dir.relative_to(work_dir_root)
    except ValueError:
        logger.warning("Refusing unsafe drug claims workspace cleanup")
        return
    if (
        not request.run_id
        or work_dir_root == Path(work_dir_root.anchor)
        or expected_work_dir == work_dir_root
        or run_work_dir != expected_work_dir
    ):
        logger.warning("Refusing mismatched drug claims workspace cleanup")
        return
    if run_work_dir.exists():
        shutil.rmtree(run_work_dir, ignore_errors=True)


async def drug_claims_finalize(ctx, task: dict[str, Any] | None = None) -> dict[str, Any]:
    """Wait for all chunks, validate staging, and publish drug claims."""

    finalize_task = task or {}
    redis = ctx.get("redis")
    task_run_id = str(finalize_task.get("run_id") or "")
    if redis is not None and task_run_id and await redis.get(_state_key(task_run_id, "finalized")):
        return {
            "ok": True,
            "already_finalized": True,
            "run_id": task_run_id,
            "import_id": _normalize_import_id(finalize_task.get("import_id")),
        }
    test_mode = bool(finalize_task.get("test_mode", False))
    await ensure_database(test_mode)
    from process import shared_catalog_writer_stage as stage

    if prepared_handoff := await stage.prior_split_result(db, finalize_task, {"drug-claims"}):
        return prepared_handoff
    request = _drug_claims_finalize_request(ctx, finalize_task, test_mode)
    _validate_drug_claims_finalize_manifest(request)
    already_finalized_result = await _await_drug_claims_finalize_permission(request)
    if already_finalized_result is not None:
        return already_finalized_result
    try:
        if stage.is_enabled():
            prepared_handoff = await _prepare_drug_writer(request)
            _cleanup_drug_claims_workdir(request)
            return prepared_handoff
        await _materialize_and_publish_drug_claims(request)
        await _mark_drug_claims_finalized(request)
        _cleanup_drug_claims_workdir(request)
        logger.info(
            "CMS drug claims import finalized: test_mode=%s import_id=%s run_id=%s",
            request.test_mode,
            request.import_id,
            request.run_id,
        )
        await mark_control_run(
            request.run_id,
            status="succeeded",
            phase_detail="drug-claims finalized",
            progress_message="succeeded",
            metrics={
                "stage_suffix": request.stage_suffix,
                "schema": request.schema,
            },
        )
        return {
            "ok": True,
            "import_id": request.import_id,
            "run_id": request.run_id,
            "stage_suffix": request.stage_suffix,
            "schema": request.schema,
        }
    finally:
        await _release_finalize_lock_safely(request)


async def _enqueue_start_job(redis: Any, start_job_by_field: dict[str, Any], run_id: str) -> None:
    await redis.enqueue_job(
        "drug_claims_start",
        start_job_by_field,
        _queue_name=DRUG_CLAIMS_QUEUE_NAME,
        _job_id=f"drug_claims_start_{run_id}",
    )


async def main(test_mode: bool = False, import_id: str | None = None) -> dict[str, Any]:
    """Queue a new drug-claims control run and return its identifiers."""

    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    run_id = _normalize_run_id(None)
    start_job_by_field = {
        "test_mode": bool(test_mode),
        "import_id": import_id,
        "run_id": run_id,
    }
    await _enqueue_start_job(redis, start_job_by_field, run_id)
    stage_suffix = _build_stage_suffix(_normalize_import_id(import_id), run_id)
    print(
        f"Queued drug-claims run: import_id={_normalize_import_id(import_id)} run_id={run_id} stage={stage_suffix} "
        f"test_mode={bool(test_mode)}",
        flush=True,
    )
    return {
        "ok": True,
        "queued": True,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "import_id": _normalize_import_id(import_id),
        "test_mode": bool(test_mode),
    }


async def finish_main(
    import_id: str,
    run_id: str,
    test_mode: bool = False,
    manifest_path: str | None = None,
) -> dict[str, Any]:
    """Queue explicit finalization for an existing drug-claims run."""

    redis = await create_pool(build_redis_settings(), job_serializer=serialize_job, job_deserializer=deserialize_job)
    normalized_import_id = _normalize_import_id(import_id)
    stage_suffix = _build_stage_suffix(normalized_import_id, run_id)
    resolved_manifest_path = manifest_path or str(_manifest_path(_run_dir(normalized_import_id, run_id)))
    finalize_job_by_field = {
        "import_id": import_id,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "test_mode": bool(test_mode),
        "manifest_path": resolved_manifest_path,
    }
    await redis.enqueue_job(
        "drug_claims_finalize",
        finalize_job_by_field,
        _queue_name=DRUG_CLAIMS_FINISH_QUEUE_NAME,
        _job_id=f"drug_claims_finalize_{run_id}_{secrets.token_hex(4)}",
    )
    print(
        f"Queued drug-claims finalize: import_id={_normalize_import_id(import_id)} run_id={run_id} stage={stage_suffix}",
        flush=True,
    )
    return {
        "ok": True,
        "queued": True,
        "run_id": run_id,
        "stage_suffix": stage_suffix,
        "import_id": _normalize_import_id(import_id),
    }


__all__ = [
    "main",
    "drug_claims_start",
    "drug_claims_process_chunk",
    "drug_claims_finalize",
    "finish_main",
    "_find_dataset",
    "_resolve_sources",
    "_is_row_allowed_for_test",
]
