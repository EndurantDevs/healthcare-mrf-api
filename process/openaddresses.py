# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""OpenAddresses US geocode cache and archive backfill."""

from __future__ import annotations

import asyncio
import datetime
import gzip
import hashlib
import json
import logging
import os
import re
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from typing import Any, Iterable

import aiohttp
import ijson
from arq import create_pool

from db.models import OpenAddressesGeocode, OpenAddressesZipRecovery, db
from process import openaddresses_native
from process.control_cancel import raise_if_cancelled
from process.ext import address_canon
from process.ext.address_fast import canonicalize_batch as canonicalize_address_batch
from process.ext.utils import ensure_database, make_class, my_init_db, print_time_info, push_objects
from process.live_progress import enqueue_live_progress
from process.provider_directory_cms_native_inputs import (
    finish_local_native_input_publication,
    prepare_local_native_input_publication,
)
from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

logger = logging.getLogger(__name__)

OPENADDRESSES_QUEUE_NAME = "arq:OpenAddresses"
OPENADDRESSES_TABLE = "openaddresses_geocode"
OPENADDRESSES_API_BASE = os.getenv("HLTHPRT_OPENADDRESSES_API_BASE", "https://batch.openaddresses.io/api").rstrip("/")
DEFAULT_BATCH_SIZE = 5000
DEFAULT_MIN_ROWS = 1000
DEFAULT_TEST_FILE_LIMIT = 2
DEFAULT_TEST_ROW_LIMIT = 1000
DEFAULT_SOURCE_CONCURRENCY = 8
DEFAULT_BACKFILL_CONCURRENCY = 4
DEFAULT_BACKFILL_ZIP_PREFIX_LENGTH = 2
DEFAULT_ZIP_RESTORE_CONCURRENCY = 8
DEFAULT_FUZZY_THRESHOLD = 0.92
DEFAULT_FUZZY_MARGIN = 0.08
DEFAULT_RELAXED_STREET_THRESHOLD = 0.86
DEFAULT_RELAXED_MARGIN = 0.10
DEFAULT_DUPLICATE_COORD_TOLERANCE = 0.0005
DEFAULT_DOWNLOAD_RETRIES = 4
DEFAULT_DOWNLOAD_RETRY_BASE_SECONDS = 2.0
BACKFILL_MATCH_MODES = frozenset({"exact", "fuzzy", "relaxed"})
RETRYABLE_DOWNLOAD_STATUSES = {429, 500, 502, 503, 504}
POSTGRES_IDENTIFIER_MAX_LENGTH = 63
HOUSE_NUMBER_RE = re.compile(r"^\s*([0-9]+[a-zA-Z]?)\b")
PUBLISHED_RECOVERY_MARKER_PREFIX = "openaddresses:published-recovery:v1:"
COMPLETED_GENERATION_MARKER_PREFIX = "openaddresses:completed-generation:v1:"


@dataclass(frozen=True)
class OpenAddressesBackfillStats:
    exact_updates: int
    fuzzy_updates: int
    relaxed_updates: int


@dataclass(frozen=True)
class OpenAddressesZipRestoreStats:
    candidates: int = 0
    restored: int = 0
    discarded: int = 0
    shards: int = 0


@dataclass(frozen=True)
class OpenAddressesBackfillShard:
    state_code: str | None
    zip_prefix: str | None
    candidate_count: int = 0

    @property
    def label(self) -> str:
        """Return a compact label for this backfill shard."""
        parts = []
        if self.state_code:
            parts.append(self.state_code)
        if self.zip_prefix:
            parts.append(f"ZIP {self.zip_prefix}*")
        return " ".join(parts) or "all"


@dataclass(frozen=True)
class _RecordBatch:
    processed: int
    rows: list[dict[str, Any]]
    zip_recovery_rows: list[dict[str, Any]]
    rejection_counts: dict[str, int]


@dataclass(frozen=True)
class _FileLoadSettings:
    stage_cls: Any
    batch_size: int
    recovery_cls: Any = None
    row_limit: int | None = None
    restore_shards: int = 1
    ctx: dict[str, Any] | None = None
    task: dict[str, Any] | None = None


@dataclass
class _LoadProgress:
    processed_files: int = 0
    processed_rows: int = 0
    accepted_rows: int = 0
    zip_recovery_rows: int = 0
    rejection_counts_by_reason: dict[str, int] = field(default_factory=dict)

    def add_file(
        self,
        *,
        processed: int,
        accepted: int,
        zip_recovery: int,
        rejection_counts_by_reason: dict[str, int],
    ) -> None:
        """Add one completed source file to the aggregate load progress."""
        self.processed_files += 1
        self.processed_rows += processed
        self.accepted_rows += accepted
        self.zip_recovery_rows += zip_recovery
        for reason, count in rejection_counts_by_reason.items():
            self.rejection_counts_by_reason[reason] = self.rejection_counts_by_reason.get(reason, 0) + count

    def audit(self, *, restore_shards: int, restore_concurrency: int) -> dict[str, Any]:
        """Return the stable audit payload for a completed load."""
        rejected_rows = max(
            self.processed_rows - self.accepted_rows - self.zip_recovery_rows,
            0,
        )
        return {
            "processed_files": self.processed_files,
            "processed_rows": self.processed_rows,
            "accepted_rows": self.accepted_rows,
            "zip_recovery_rows": self.zip_recovery_rows,
            "rejected_rows": rejected_rows,
            "rejection_counts": self.rejection_counts_by_reason,
            "zip_restore_shards": restore_shards,
            "zip_restore_concurrency": restore_concurrency,
        }


def _env_positive_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return _positive_int_value(raw, default)


def _positive_int_value(raw: Any, default: int) -> int:
    if not raw:
        return default
    try:
        value = int(raw)
    except TypeError, ValueError:
        return default
    return value if value > 0 else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except TypeError, ValueError:
        return default
    return value if value > 0 else default


def _is_env_flag_enabled(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def _normalize_backfill_match_modes(value: Any = None) -> frozenset[str]:
    if value is None or value == "":
        return BACKFILL_MATCH_MODES
    if isinstance(value, str):
        raw_modes = [part.strip().lower() for part in re.split(r"[,;\s]+", value) if part.strip()]
    elif isinstance(value, Iterable):
        raw_modes = [str(part).strip().lower() for part in value if str(part).strip()]
    else:
        raise ValueError(f"Invalid OpenAddresses backfill match modes: {value!r}")
    if any(mode in {"all", "*"} for mode in raw_modes):
        return BACKFILL_MATCH_MODES
    modes = frozenset(raw_modes)
    if not modes:
        return BACKFILL_MATCH_MODES
    invalid = sorted(modes - BACKFILL_MATCH_MODES)
    if invalid:
        raise ValueError(f"Invalid OpenAddresses backfill match mode(s): {', '.join(invalid)}")
    return modes


def _validate_schema_name(schema: str) -> str:
    cleaned = (schema or "").strip()
    if not cleaned or not (cleaned[0].isalpha() or cleaned[0] == "_"):
        raise ValueError(f"Invalid schema name: {schema!r}")
    if not all(ch.isalnum() or ch == "_" for ch in cleaned):
        raise ValueError(f"Invalid schema name: {schema!r}")
    return cleaned


def _quote_ident(value: str) -> str:
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", value or ""):
        raise ValueError(f"Unsafe SQL identifier: {value!r}")
    return f'"{value}"'


def _qtable(schema: str, table: str) -> str:
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def _normalize_import_id(raw: str | None) -> str:
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return datetime.datetime.utcnow().strftime("%Y%m%d%H%M%S")


def _explicit_import_id(raw: Any) -> str:
    cleaned = "".join(ch for ch in str(raw or "") if ch.isalnum())
    if not cleaned:
        raise ValueError(f"Invalid OpenAddresses import identity: {raw!r}")
    return cleaned[:32]


def _archived_identifier(name: str, suffix: str = "_old") -> str:
    candidate = f"{name}{suffix}"
    if len(candidate) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return candidate
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(suffix) - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}{suffix}"


def _bounded_identifier(name: str) -> str:
    if len(name) <= POSTGRES_IDENTIFIER_MAX_LENGTH:
        return name
    digest = hashlib.sha1(name.encode("utf-8")).hexdigest()[:8]
    trim_to = max(1, POSTGRES_IDENTIFIER_MAX_LENGTH - len(digest) - 1)
    return f"{name[:trim_to]}_{digest}"


def _status_count(status: Any) -> int:
    if status is None:
        return 0
    if isinstance(status, int):
        return status
    text = str(status).strip()
    if text.isdigit():
        return int(text)
    parts = text.split()
    if parts and parts[-1].isdigit():
        return int(parts[-1])
    return 0


def _safe_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _normalize_house_number(value: Any) -> str | None:
    text = _safe_text(value)
    if not text:
        return None
    match = HOUSE_NUMBER_RE.match(text)
    if match:
        return match.group(1).lower()
    cleaned = re.sub(r"[^0-9A-Za-z]", "", text)
    return cleaned.lower() if cleaned else None


def _house_number_from_line(first_line: str | None) -> str | None:
    return _normalize_house_number(first_line)


def _street_after_house(first_line: str | None) -> str | None:
    text = _safe_text(first_line)
    if not text:
        return None
    match = HOUSE_NUMBER_RE.match(text)
    if not match:
        return text
    return text[match.end() :].strip() or None


def _street_match_key(value: Any) -> str | None:
    text = _safe_text(value)
    if not text:
        return None
    parts = []
    for token in re.findall(r"[a-z0-9]+", text.lower()):
        normalized = address_canon._street_token_norm(token)
        if normalized:
            parts.append(normalized)
    return "".join(parts) or None


def _valid_us_coordinate(lat: Any, lon: Any) -> tuple[float, float] | None:
    try:
        lat_value = float(lat)
        lon_value = float(lon)
    except TypeError, ValueError:
        return None
    if not (-15.0 <= lat_value <= 75.0):
        return None
    if not ((-180.0 <= lon_value <= -60.0) or (140.0 <= lon_value <= 180.0)):
        return None
    return lat_value, lon_value


def _source_state(source: str | None) -> str | None:
    parts = [part for part in (source or "").split("/") if part]
    if len(parts) >= 2 and parts[0].lower() == "us":
        return address_canon.state_code(parts[1])
    return None


def _source_updated(value: Any) -> datetime.datetime | None:
    try:
        numeric = int(value)
    except TypeError, ValueError:
        return None
    # OpenAddresses timestamps are milliseconds in current API responses.
    if numeric > 10_000_000_000:
        numeric = numeric // 1000
    return datetime.datetime.fromtimestamp(numeric, tz=datetime.timezone.utc)


def _format_address(
    *,
    first_line: str,
    unit: str | None,
    city: str | None,
    state: str,
    zip5: str,
) -> str:
    state_postal = " ".join(part for part in [state, zip5] if part)
    return ", ".join(part for part in [first_line, unit, city, state_postal] if part)


def _openaddresses_row_hash(
    feature_parts_by_name: Mapping[str, Any],
    *,
    source: str | None,
) -> str:
    return hashlib.sha256(
        "|".join(
            [
                source or "",
                feature_parts_by_name["feature_id"] or "",
                feature_parts_by_name["house_number"],
                feature_parts_by_name["street_match"],
                feature_parts_by_name["city"] or "",
                feature_parts_by_name["state"],
                feature_parts_by_name["zip5"],
                f"{feature_parts_by_name['lat']:.8f}",
                f"{feature_parts_by_name['lon']:.8f}",
            ]
        ).encode("utf-8")
    ).hexdigest()


def _openaddresses_recovery_hash(
    *,
    source: str | None,
    feature_id: str | None,
    house_number: str,
    street_match: str,
    city: str | None,
    state: str,
    lat: float,
    lon: float,
) -> str:
    return hashlib.sha256(
        "|".join(
            [
                source or "",
                feature_id or "",
                house_number,
                street_match,
                city or "",
                state,
                f"{lat:.8f}",
                f"{lon:.8f}",
            ]
        ).encode("utf-8")
    ).hexdigest()


def _zip_restore_bucket(raw_hash: str, shard_count: int) -> int:
    bounded_shards = max(int(shard_count or 1), 1)
    return int(str(raw_hash)[:16], 16) % bounded_shards


def _feature_parts(
    feature: dict[str, Any],
    *,
    source_name: str | None,
    updated: Any,
) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(feature, dict):
        return None, "not_dict"
    properties = feature.get("properties") or {}
    geometry = feature.get("geometry") or {}
    coordinates = geometry.get("coordinates") or []
    if geometry.get("type") != "Point" or len(coordinates) < 2:
        return None, "not_point"
    parsed_coord = _valid_us_coordinate(coordinates[1], coordinates[0])
    if not parsed_coord:
        return None, "invalid_coordinate"
    lat, lon = parsed_coord

    house_number = _normalize_house_number(properties.get("number") or properties.get("addr:housenumber"))
    street_name = _safe_text(properties.get("street") or properties.get("addr:street"))
    street_match = _street_match_key(street_name)
    state = (
        address_canon.state_code(properties.get("region"))
        or address_canon.state_code(properties.get("state"))
        or _source_state(source_name)
    )
    zip5 = address_canon.zip5_norm(properties.get("postcode") or properties.get("zip"))
    if not house_number:
        return None, "missing_house_number"
    if not street_name:
        return None, "missing_street"
    if not street_match:
        return None, "missing_street_match_key"
    if not state:
        return None, "missing_state"

    unit = _safe_text(properties.get("unit") or properties.get("addr:unit"))
    city = _safe_text(properties.get("city"))
    feature_id = _safe_text(properties.get("id") or properties.get("hash"))
    feature_parts_by_name = {
        "house_number": house_number,
        "street_name": street_name,
        "street_match": street_match,
        "state": state,
        "zip5": zip5,
        "unit": unit,
        "city": city,
        "feature_id": feature_id,
        "lat": lat,
        "lon": lon,
        "accuracy": _safe_text(properties.get("accuracy")),
        "source_updated": _source_updated(updated),
    }
    if not zip5:
        return feature_parts_by_name, "missing_zip5"
    return feature_parts_by_name, None


def lookup_params_from_address(address: dict[str, Any]) -> dict[str, Any] | None:
    """Build normalized lookup parameters for a US address."""
    first_line = _safe_text(address.get("first_line"))
    if not first_line:
        return None
    country = address_canon.country_code(address.get("country_code") or "US")
    if country != "US":
        return None
    house_number = _house_number_from_line(first_line)
    street_match_key = _street_match_key(_street_after_house(first_line))
    city_norm = address_canon.city_norm(address.get("city_name") or address.get("city"))
    state_code = address_canon.state_code(address.get("state_name"))
    zip5 = address_canon.zip5_norm(address.get("postal_code"))
    if not (house_number and street_match_key and state_code and zip5):
        return None
    return {
        "house_number": house_number,
        "street_match_key": street_match_key,
        "city_norm": city_norm,
        "state_code": state_code,
        "zip5": zip5,
        "coord_tolerance": _env_float(
            "HLTHPRT_OPENADDRESSES_DUPLICATE_COORD_TOLERANCE",
            DEFAULT_DUPLICATE_COORD_TOLERANCE,
        ),
        "fuzzy_threshold": _env_float("HLTHPRT_OPENADDRESSES_FUZZY_THRESHOLD", DEFAULT_FUZZY_THRESHOLD),
        "fuzzy_margin": _env_float("HLTHPRT_OPENADDRESSES_FUZZY_MARGIN", DEFAULT_FUZZY_MARGIN),
        "relaxed_threshold": _env_float(
            "HLTHPRT_OPENADDRESSES_RELAXED_STREET_THRESHOLD",
            DEFAULT_RELAXED_STREET_THRESHOLD,
        ),
        "relaxed_margin": _env_float("HLTHPRT_OPENADDRESSES_RELAXED_MARGIN", DEFAULT_RELAXED_MARGIN),
    }


def exact_lookup_sql(schema: str, table_name: str = OPENADDRESSES_TABLE) -> str:
    """Build the exact OpenAddresses lookup query."""
    table = _qtable(schema, table_name)
    qschema = _quote_ident(schema)
    return f"""
        WITH grouped AS (
            SELECT
                state_code, zip5, house_number, street_match_key,
                avg(lat)::numeric(11,8) AS lat,
                avg(long)::numeric(11,8) AS long,
                min(feature_id) AS place_id,
                count(*) AS row_count,
                NULLIF(max(NULLIF(accuracy, '')), '') AS accuracy
              FROM {table}
             WHERE state_code = :state_code
               AND zip5 = :zip5
               AND house_number = :house_number
               AND street_match_key = :street_match_key
               AND (
                   :city_norm IS NULL
                   OR NULLIF({qschema}.addr_city_norm_v1(city_name), '') = :city_norm
               )
             GROUP BY state_code, zip5, house_number, street_match_key
            HAVING count(*) = 1
                OR (
                    max(lat) - min(lat) <= :coord_tolerance
                    AND max(long) - min(long) <= :coord_tolerance
                )
        )
        SELECT
            long, lat, place_id,
            'openaddresses' AS geo_source,
            'openaddresses_exact' AS geocode_source,
            COALESCE(accuracy, 'unknown') AS geocode_quality
          FROM grouped
         LIMIT 1;
    """


def fuzzy_lookup_sql(schema: str, table_name: str = OPENADDRESSES_TABLE) -> str:
    """Build the ZIP-scoped fuzzy OpenAddresses lookup query."""
    table = _qtable(schema, table_name)
    return f"""
        WITH grouped AS (
            SELECT
                state_code, zip5, house_number, street_match_key,
                avg(lat)::numeric(11,8) AS lat,
                avg(long)::numeric(11,8) AS long,
                min(feature_id) AS place_id,
                count(*) AS row_count,
                NULLIF(max(NULLIF(accuracy, '')), '') AS accuracy
              FROM {table}
             WHERE state_code = :state_code
               AND zip5 = :zip5
               AND house_number = :house_number
             GROUP BY state_code, zip5, house_number, street_match_key
            HAVING count(*) = 1
                OR (
                    max(lat) - min(lat) <= :coord_tolerance
                    AND max(long) - min(long) <= :coord_tolerance
                )
        ),
        scored AS (
            SELECT
                *,
                similarity(street_match_key, :street_match_key) AS score
              FROM grouped
             WHERE street_match_key <> :street_match_key
               AND similarity(street_match_key, :street_match_key) >= :fuzzy_threshold
        ),
        ranked AS (
            SELECT
                *,
                row_number() OVER (ORDER BY score DESC, row_count ASC, street_match_key) AS rn,
                lead(score) OVER (ORDER BY score DESC, row_count ASC, street_match_key) AS next_score
              FROM scored
        )
        SELECT
            long, lat, place_id,
            'openaddresses' AS geo_source,
            'openaddresses_fuzzy_zip' AS geocode_source,
            COALESCE(accuracy, 'strict_fuzzy') AS geocode_quality
          FROM ranked
         WHERE rn = 1
           AND (next_score IS NULL OR score - next_score >= :fuzzy_margin)
         LIMIT 1;
    """


def relaxed_lookup_sql(schema: str, table_name: str = OPENADDRESSES_TABLE) -> str:
    """Build the city-and-ZIP relaxed OpenAddresses lookup query."""
    table = _qtable(schema, table_name)
    qschema = _quote_ident(schema)
    return f"""
        WITH grouped AS (
            SELECT
                state_code,
                zip5,
                house_number,
                NULLIF({qschema}.addr_city_norm_v1(city_name), '') AS city_norm,
                street_match_key,
                avg(lat)::numeric(11,8) AS lat,
                avg(long)::numeric(11,8) AS long,
                min(feature_id) AS place_id,
                count(*) AS row_count,
                NULLIF(max(NULLIF(accuracy, '')), '') AS accuracy
              FROM {table}
             WHERE state_code = :state_code
               AND zip5 = :zip5
               AND house_number = :house_number
               AND :city_norm IS NOT NULL
               AND NULLIF({qschema}.addr_city_norm_v1(city_name), '') = :city_norm
             GROUP BY state_code, zip5, house_number, city_norm, street_match_key
            HAVING count(*) = 1
                OR (
                    max(lat) - min(lat) <= :coord_tolerance
                    AND max(long) - min(long) <= :coord_tolerance
                )
        ),
        scored AS (
            SELECT
                *,
                similarity(street_match_key, :street_match_key) AS score
              FROM grouped
             WHERE street_match_key <> :street_match_key
               AND similarity(street_match_key, :street_match_key) >= :relaxed_threshold
        ),
        ranked AS (
            SELECT
                *,
                row_number() OVER (ORDER BY score DESC, row_count ASC, street_match_key) AS rn,
                lead(score) OVER (ORDER BY score DESC, row_count ASC, street_match_key) AS next_score
              FROM scored
        )
        SELECT
            long, lat, place_id,
            'openaddresses' AS geo_source,
            'openaddresses_relaxed_city_zip' AS geocode_source,
            COALESCE(accuracy, 'relaxed_city_zip') AS geocode_quality
          FROM ranked
         WHERE rn = 1
           AND (next_score IS NULL OR score - next_score >= :relaxed_margin)
         LIMIT 1;
    """


def _record_from_feature_parts(
    feature_parts_by_name: dict[str, Any],
    *,
    source_name: str | None,
    data_id: int | None,
    job_id: int | None,
    defer_canonical: bool = False,
) -> dict[str, Any] | None:
    """Shape one validated OpenAddresses feature record."""
    house_number = feature_parts_by_name["house_number"]
    street_name = feature_parts_by_name["street_name"]
    street_match = feature_parts_by_name["street_match"]
    state = feature_parts_by_name["state"]
    zip5 = feature_parts_by_name["zip5"]
    unit = feature_parts_by_name["unit"]
    city = feature_parts_by_name["city"]
    lat = feature_parts_by_name["lat"]
    lon = feature_parts_by_name["lon"]
    first_line = f"{house_number} {street_name}"
    identity_key = None if defer_canonical else address_canon.identity_key_v1(first_line, unit, city, state, zip5, "US")
    address_key = None if defer_canonical else address_canon.address_key_v1(first_line, unit, city, state, zip5, "US")
    formatted_address = _format_address(first_line=first_line, unit=unit, city=city, state=state, zip5=zip5)
    feature_id = feature_parts_by_name["feature_id"]
    row_hash = _openaddresses_row_hash(
        feature_parts_by_name,
        source=source_name,
    )
    return {
        "row_hash": row_hash,
        "address_key": address_key,
        "identity_key": identity_key,
        "house_number": house_number,
        "street_match_key": street_match,
        "street_name": street_name,
        "unit": unit,
        "city_name": city,
        "state_code": state,
        "zip5": zip5,
        "zip5_source": "openaddresses_postcode",
        "zip5_restored_at": None,
        "formatted_address": formatted_address,
        "lat": lat,
        "long": lon,
        "source": source_name,
        "data_id": data_id,
        "job_id": job_id,
        "feature_id": feature_id,
        "accuracy": feature_parts_by_name["accuracy"],
        "source_updated": feature_parts_by_name["source_updated"],
        "imported_at": datetime.datetime.now(datetime.timezone.utc),
    }


def _record_from_feature(
    feature: dict[str, Any],
    *,
    source_name: str | None,
    data_id: int | None,
    job_id: int | None,
    updated: Any,
    defer_canonical: bool = False,
) -> dict[str, Any] | None:
    """Convert one GeoJSON feature into an import record."""
    feature_parts_by_name, reason = _feature_parts(
        feature,
        source_name=source_name,
        updated=updated,
    )
    if reason or not feature_parts_by_name:
        return None
    return _record_from_feature_parts(
        feature_parts_by_name,
        source_name=source_name,
        data_id=data_id,
        job_id=job_id,
        defer_canonical=defer_canonical,
    )


def _zip_recovery_record_from_feature(
    feature: dict[str, Any],
    *,
    source_name: str | None,
    data_id: int | None,
    job_id: int | None,
    updated: Any,
    restore_shards: int,
) -> tuple[dict[str, Any] | None, str | None]:
    feature_parts_by_name, reason = _feature_parts(
        feature,
        source_name=source_name,
        updated=updated,
    )
    if reason != "missing_zip5" or not feature_parts_by_name:
        return None, reason
    raw_hash = _openaddresses_recovery_hash(
        source=source_name,
        feature_id=feature_parts_by_name["feature_id"],
        house_number=feature_parts_by_name["house_number"],
        street_match=feature_parts_by_name["street_match"],
        city=feature_parts_by_name["city"],
        state=feature_parts_by_name["state"],
        lat=feature_parts_by_name["lat"],
        lon=feature_parts_by_name["lon"],
    )
    return {
        "raw_hash": raw_hash,
        "restore_bucket": _zip_restore_bucket(raw_hash, restore_shards),
        "house_number": feature_parts_by_name["house_number"],
        "street_match_key": feature_parts_by_name["street_match"],
        "street_name": feature_parts_by_name["street_name"],
        "unit": feature_parts_by_name["unit"],
        "city_name": feature_parts_by_name["city"],
        "state_code": feature_parts_by_name["state"],
        "lat": feature_parts_by_name["lat"],
        "long": feature_parts_by_name["lon"],
        "source": source_name,
        "data_id": data_id,
        "job_id": job_id,
        "feature_id": feature_parts_by_name["feature_id"],
        "accuracy": feature_parts_by_name["accuracy"],
        "source_updated": feature_parts_by_name["source_updated"],
        "imported_at": datetime.datetime.now(datetime.timezone.utc),
    }, reason


def _open_geojson(path: Path):
    if path.suffix == ".gz":
        return gzip.open(path, "rb")
    return path.open("rb")


def _iter_geojson_lines(handle) -> Iterable[dict[str, Any]]:
    for raw_line in handle:
        line = raw_line.strip()
        if not line:
            continue
        feature = json.loads(line)
        if isinstance(feature, dict) and isinstance(feature.get("features"), list):
            for item in feature["features"]:
                yield item
        else:
            yield feature


def _iter_geojson_features(path: Path) -> Iterable[dict[str, Any]]:
    with _open_geojson(path) as handle:
        first_line = handle.readline()
        handle.seek(0)
        if first_line:
            try:
                first_obj = json.loads(first_line)
            except json.JSONDecodeError:
                first_obj = None
            if (
                isinstance(first_obj, dict)
                and "features" not in first_obj
                and (first_obj.get("type") == "Feature" or ("properties" in first_obj and "geometry" in first_obj))
            ):
                yield from _iter_geojson_lines(handle)
                return

    yielded_count = 0
    try:
        with _open_geojson(path) as handle:
            for feature in ijson.items(handle, "features.item"):
                yielded_count += 1
                yield feature
    except ijson.JSONError:
        with _open_geojson(path) as handle:
            yield from islice(_iter_geojson_lines(handle), yielded_count, None)
        return
    if yielded_count:
        return
    with _open_geojson(path) as handle:
        for feature in ijson.items(handle, "item"):
            yield feature


async def _flush_rows(rows: list[dict[str, Any]], stage_cls) -> int:
    if not rows:
        return 0
    accepted = len(rows)
    await push_objects(rows, stage_cls, rewrite=True, use_copy=True)
    rows.clear()
    return accepted


async def _flush_zip_recovery_rows(rows: list[dict[str, Any]], recovery_cls) -> int:
    if not rows:
        return 0
    accepted = len(rows)
    await push_objects(rows, recovery_cls, rewrite=True, use_copy=True)
    rows.clear()
    return accepted


async def _fetch_json(client: aiohttp.ClientSession, url: str, token: str | None) -> Any:
    headers = {"Authorization": f"Bearer {token}"} if token else None
    async with client.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=120)) as response:
        if response.status != 200:
            body = await response.text()
            raise RuntimeError(f"OpenAddresses metadata fetch failed HTTP {response.status}: {body[:200]}")
        return await response.json(content_type=None)


async def _maybe_raise_if_cancelled(ctx: dict[str, Any] | None, task: dict[str, Any] | None) -> None:
    if ctx is not None and task is not None:
        await raise_if_cancelled(ctx, task)


def _feature_import_records(
    feature: dict[str, Any],
    *,
    source_name: str | None,
    data_id: int | None,
    job_id: int | None,
    updated: Any,
    restore_shards: int,
    defer_canonical: bool = False,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]:
    """Return the accepted row or ZIP recovery row for one feature."""
    address_record = _record_from_feature(
        feature,
        source_name=source_name,
        data_id=data_id,
        job_id=job_id,
        updated=updated,
        defer_canonical=defer_canonical,
    )
    if address_record:
        return address_record, None, None
    recovery_record, rejection_reason = _zip_recovery_record_from_feature(
        feature,
        source_name=source_name,
        data_id=data_id,
        job_id=job_id,
        updated=updated,
        restore_shards=restore_shards,
    )
    return None, recovery_record, rejection_reason


def _attach_canonical_keys(address_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not address_rows:
        return []
    canonical_rows = canonicalize_address_batch(
        (
            f"{address_row['house_number']} {address_row['street_name']}",
            address_row["unit"],
            address_row["city_name"],
            address_row["state_code"],
            address_row["zip5"],
            "US",
        )
        for address_row in address_rows
    )
    if len(canonical_rows) != len(address_rows):
        raise RuntimeError(
            "OpenAddresses canonical batch result count mismatch: "
            f"expected {len(address_rows)}, got {len(canonical_rows)}"
        )
    canonical_keys: list[tuple[str, uuid.UUID]] = []
    for index, canonical_row in enumerate(canonical_rows):
        if not isinstance(canonical_row, Mapping):
            raise RuntimeError(f"OpenAddresses canonical batch result {index} is not a mapping")
        identity_key = canonical_row.get("identity_key")
        address_key = canonical_row.get("address_key")
        if not isinstance(identity_key, str) or not identity_key.strip():
            raise RuntimeError(f"OpenAddresses canonical batch result {index} has no identity_key")
        if not isinstance(address_key, str) or not address_key.strip():
            raise RuntimeError(f"OpenAddresses canonical batch result {index} has no address_key")
        try:
            parsed_address_key = uuid.UUID(address_key)
        except ValueError as exc:
            raise RuntimeError(f"OpenAddresses canonical batch result {index} has an invalid address_key") from exc
        if address_canon.key_from_identity(identity_key) != parsed_address_key:
            raise RuntimeError(f"OpenAddresses canonical batch result {index} has inconsistent keys")
        canonical_keys.append((identity_key, parsed_address_key))
    return [
        {**address_row, "identity_key": identity_key, "address_key": address_key}
        for address_row, (identity_key, address_key) in zip(address_rows, canonical_keys)
    ]


def _iter_record_batches(
    path: Path,
    *,
    batch_size: int,
    source_name: str | None = None,
    data_id: int | None = None,
    job_id: int | None = None,
    updated: Any = None,
    row_limit: int | None = None,
    restore_shards: int = 1,
) -> Iterable[_RecordBatch]:
    """Convert source features into bounded address and ZIP recovery batches."""
    processed = 0
    address_rows: list[dict[str, Any]] = []
    zip_recovery_rows: list[dict[str, Any]] = []
    rejection_counts_by_reason: dict[str, int] = {}
    for feature in _iter_geojson_features(path):
        processed += 1
        address_record, recovery_record, rejection_reason = _feature_import_records(
            feature,
            source_name=source_name,
            data_id=data_id,
            job_id=job_id,
            updated=updated,
            restore_shards=restore_shards,
            defer_canonical=True,
        )
        if address_record:
            address_rows.append(address_record)
        elif recovery_record:
            zip_recovery_rows.append(recovery_record)
        if not address_record:
            rejection_key = rejection_reason or "rejected"
            rejection_counts_by_reason[rejection_key] = rejection_counts_by_reason.get(rejection_key, 0) + 1
        if len(address_rows) >= batch_size or len(zip_recovery_rows) >= batch_size:
            yield _RecordBatch(
                processed=processed,
                rows=_attach_canonical_keys(address_rows),
                zip_recovery_rows=zip_recovery_rows,
                rejection_counts=rejection_counts_by_reason,
            )
            address_rows = []
            zip_recovery_rows = []
            rejection_counts_by_reason = {}
        if row_limit and processed >= row_limit:
            break
    if address_rows or zip_recovery_rows or processed:
        yield _RecordBatch(
            processed=processed,
            rows=_attach_canonical_keys(address_rows),
            zip_recovery_rows=zip_recovery_rows,
            rejection_counts=rejection_counts_by_reason,
        )


def _next_record_batch(iterator: Iterable[_RecordBatch]) -> _RecordBatch | None:
    try:
        return next(iterator)
    except StopIteration:
        return None


async def _download_file(
    client: aiohttp.ClientSession,
    url: str,
    path: Path,
    token: str,
    *,
    ctx: dict[str, Any] | None = None,
    task: dict[str, Any] | None = None,
) -> None:
    """Download one OpenAddresses artifact with bounded retries."""
    await _maybe_raise_if_cancelled(ctx, task)
    request_headers_by_name = {"Authorization": f"Bearer {token}"}
    retry_task = task or {}
    retries = (
        _positive_int_value(retry_task.get("download_retries"), DEFAULT_DOWNLOAD_RETRIES)
        if "download_retries" in retry_task and retry_task.get("download_retries") not in {None, ""}
        else DEFAULT_DOWNLOAD_RETRIES
    )
    max_attempts = max(1, retries + 1)
    for attempt in range(1, max_attempts + 1):
        try:
            async with client.get(
                url,
                headers=request_headers_by_name,
                timeout=aiohttp.ClientTimeout(total=None, connect=60, sock_read=600),
            ) as response:
                await _write_download_response(
                    response,
                    path,
                    attempt=attempt,
                    max_attempts=max_attempts,
                    ctx=ctx,
                    task=task,
                )
            await _maybe_raise_if_cancelled(ctx, task)
            return
        except _RetryableOpenAddressesDownload as exc:
            _remove_partial_download(path)
            logger.warning(
                "Retrying OpenAddresses download after transient response attempt=%s/%s url=%s error=%s",
                attempt,
                max_attempts,
                url,
                exc,
            )
            await _sleep_before_download_retry(attempt, ctx=ctx, task=task)
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            _remove_partial_download(path)
            if attempt >= max_attempts:
                raise RuntimeError(f"OpenAddresses download failed after {attempt} attempt(s): {exc}") from exc
            logger.warning(
                "Retrying OpenAddresses download after transport error attempt=%s/%s url=%s error=%s",
                attempt,
                max_attempts,
                url,
                exc,
            )
            await _sleep_before_download_retry(attempt, ctx=ctx, task=task)


async def _write_download_response(
    response: aiohttp.ClientResponse,
    path: Path,
    *,
    attempt: int,
    max_attempts: int,
    ctx: dict[str, Any] | None,
    task: dict[str, Any] | None,
) -> None:
    """Validate and stream one OpenAddresses download response."""
    if response.status != 200:
        body = await response.text()
        message = f"OpenAddresses download failed HTTP {response.status}: {body[:200]}"
        if response.status not in RETRYABLE_DOWNLOAD_STATUSES or attempt >= max_attempts:
            raise RuntimeError(message)
        raise _RetryableOpenAddressesDownload(message)
    with path.open("wb") as handle:
        chunks = response.content.iter_chunked(1024 * 1024)
        async for chunk_index, chunk in _aiter_enumerate(chunks, start=1):
            handle.write(chunk)
            if chunk_index % 16 == 0:
                await _maybe_raise_if_cancelled(ctx, task)


class _RetryableOpenAddressesDownload(RuntimeError):
    pass


def _remove_partial_download(path: Path) -> None:
    path.unlink(missing_ok=True)


async def _sleep_before_download_retry(
    attempt: int,
    *,
    ctx: dict[str, Any] | None,
    task: dict[str, Any] | None,
) -> None:
    await _maybe_raise_if_cancelled(ctx, task)
    delay = min(DEFAULT_DOWNLOAD_RETRY_BASE_SECONDS * (2 ** max(attempt - 1, 0)), 30.0)
    await asyncio.sleep(delay)
    await _maybe_raise_if_cancelled(ctx, task)


async def _aiter_enumerate(iterable, *, start: int = 0):
    index = start
    async for item in iterable:
        yield index, item
        index += 1


def _us_data_items(source_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    selected_source_items = []
    for source_item in source_items:
        source_name = str(source_item.get("source") or "")
        output = source_item.get("output") or {}
        if not source_name.startswith("us/"):
            continue
        if source_item.get("layer") != "addresses":
            continue
        if output and not output.get("output"):
            continue
        selected_source_items.append(source_item)
    selected_source_items.sort(key=lambda source_item: str(source_item.get("source") or ""))
    return selected_source_items


def _local_files_from_task(task: dict[str, Any]) -> list[Path]:
    raw = task.get("local_files")
    if raw is None:
        raw = task.get("local_file")
    if raw is None:
        raw = task.get("openaddresses_local_files")
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        return [Path(str(part).strip()) for part in raw if str(part).strip()]
    return [Path(part.strip()) for part in str(raw).split(",") if part.strip()]


def _task_positive_int(task: dict[str, Any], key: str, default: int) -> int:
    if key in task and task.get(key) not in {None, ""}:
        return _positive_int_value(task.get(key), default)
    return default


def _is_task_flag_enabled(
    task: dict[str, Any],
    key: str,
    default: bool = False,
) -> bool:
    if key in task and task.get(key) is not None:
        flag_value = task.get(key)
        if isinstance(flag_value, bool):
            return flag_value
        return str(flag_value).strip().lower() in {"1", "true", "yes", "on"}
    return default


def _task_or_env_positive_int(task: dict[str, Any], key: str, env_name: str, default: int) -> int:
    if key in task and task.get(key) not in {None, ""}:
        return _positive_int_value(task.get(key), default)
    return _env_positive_int(env_name, default)


def _task_or_env_int_range(
    task: dict[str, Any],
    key: str,
    env_name: str,
    default: int,
    *,
    minimum: int,
    maximum: int,
) -> int:
    value = _task_or_env_positive_int(task, key, env_name, default)
    return min(max(value, minimum), maximum)


def _is_task_or_env_flag_enabled(
    task: dict[str, Any],
    key: str,
    env_name: str,
    default: bool = False,
) -> bool:
    if key in task and task.get(key) is not None:
        value = task.get(key)
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in {"1", "true", "yes", "on"}
    return _is_env_flag_enabled(env_name, default)


def _progress_run_id(ctx: dict[str, Any], task: dict[str, Any]) -> str | None:
    nested_context_by_name = ctx.get("context") if isinstance(ctx, dict) else {}
    if not isinstance(nested_context_by_name, dict):
        nested_context_by_name = {}
    run_id = (
        task.get("run_id")
        or task.get("control_run_id")
        or ctx.get("control_run_id")
        or nested_context_by_name.get("control_run_id")
    )
    value = str(run_id or "").strip()
    return value or None


def _emit_load_progress(
    *,
    processed_files: int,
    total_files: int,
    processed_rows: int,
    accepted_rows: int,
    label: str | None = None,
    phase: str = "loading OpenAddresses sources",
    run_id: str | None = None,
) -> None:
    total = max(int(total_files or 0), 1)
    done = max(int(processed_files or 0), 0)
    pct = min((done / total) * 100.0, 100.0)
    message = f"{done:,}/{total_files:,} sources; {processed_rows:,} rows processed; {accepted_rows:,} rows accepted"
    progress_event_by_name = dict(
        importer="openaddresses",
        status="running",
        unit="sources",
        done=done,
        total=total_files,
        pct=pct,
        phase=phase,
        message=message,
        label=label,
        step=label,
        source="openaddresses-load-progress",
        confidence="live",
    )
    if run_id:
        progress_event_by_name["run_id"] = run_id
    enqueue_live_progress(**progress_event_by_name)


def _emit_backfill_progress(
    *,
    completed_shards: int,
    total_shards: int,
    stats: OpenAddressesBackfillStats,
    label: str | None = None,
    total_candidates: int = 0,
    run_id: str | None = None,
) -> None:
    total = max(int(total_shards or 0), 1)
    done = max(int(completed_shards or 0), 0)
    pct = min((done / total) * 100.0, 100.0)
    updated = stats.exact_updates + stats.fuzzy_updates + stats.relaxed_updates
    candidate_text = f"; {total_candidates:,} candidate rows" if total_candidates else ""
    message = (
        f"{done:,}/{total_shards:,} shards; {updated:,} archive rows updated "
        f"(exact={stats.exact_updates:,}, fuzzy={stats.fuzzy_updates:,}, "
        f"relaxed={stats.relaxed_updates:,}){candidate_text}"
    )
    progress_event_by_name = dict(
        importer="openaddresses",
        status="running",
        unit="shards",
        done=done,
        total=total_shards,
        pct=pct,
        phase="backfilling address archive from OpenAddresses",
        message=message,
        label=label,
        step=label,
        source="openaddresses-backfill-progress",
        confidence="live",
    )
    if run_id:
        progress_event_by_name["run_id"] = run_id
    enqueue_live_progress(**progress_event_by_name)


async def _load_file(
    path: Path,
    *,
    settings: _FileLoadSettings,
    source_name: str | None = None,
    data_id: int | None = None,
    job_id: int | None = None,
    updated: Any = None,
) -> tuple[int, int, int, dict[str, int]]:
    await _maybe_raise_if_cancelled(settings.ctx, settings.task)
    accepted = 0
    zip_recovery = 0
    processed = 0
    rejection_counts_by_reason: dict[str, int] = {}
    batch_iter = iter(
        _iter_record_batches(
            path,
            batch_size=settings.batch_size,
            source_name=source_name,
            data_id=data_id,
            job_id=job_id,
            updated=updated,
            row_limit=settings.row_limit,
            restore_shards=settings.restore_shards,
        )
    )
    while True:
        batch = await asyncio.to_thread(_next_record_batch, batch_iter)
        if batch is None:
            break
        processed = batch.processed
        accepted += await _flush_rows(batch.rows, settings.stage_cls)
        if settings.recovery_cls is not None:
            zip_recovery += await _flush_zip_recovery_rows(
                batch.zip_recovery_rows,
                settings.recovery_cls,
            )
        for reason, count in batch.rejection_counts.items():
            rejection_counts_by_reason[reason] = rejection_counts_by_reason.get(reason, 0) + count
        await _maybe_raise_if_cancelled(settings.ctx, settings.task)
    return processed, accepted, zip_recovery, rejection_counts_by_reason


async def _load_source_item(
    *,
    client: aiohttp.ClientSession,
    source_item: dict[str, Any],
    tmpdir_path: Path,
    token: str,
    settings: _FileLoadSettings,
) -> tuple[str, int, int, int, dict[str, int]]:
    job_id = int(source_item["job"])
    data_id = int(source_item["id"])
    source_name = str(source_item.get("source") or "")
    url = f"{OPENADDRESSES_API_BASE}/job/{job_id}/output/source.geojson.gz"
    path = tmpdir_path / f"openaddresses-{data_id}-{job_id}.geojson.gz"
    logger.info("Downloading OpenAddresses source=%s job=%s", source_name, job_id)
    await _download_file(
        client,
        url,
        path,
        token,
        ctx=settings.ctx,
        task=settings.task,
    )
    file_processed, file_accepted, file_zip_recovery, rejection_counts = await _load_file(
        path,
        settings=settings,
        source_name=source_name,
        data_id=data_id,
        job_id=job_id,
        updated=source_item.get("updated"),
    )
    path.unlink(missing_ok=True)
    return (
        source_name,
        file_processed,
        file_accepted,
        file_zip_recovery,
        rejection_counts,
    )


async def _load_openaddresses_data(
    ctx: dict[str, Any], task: dict[str, Any], stage_cls, recovery_cls
) -> dict[str, int]:
    """Load configured OpenAddresses sources into staging tables."""
    await _maybe_raise_if_cancelled(ctx, task)
    test_mode = bool(ctx["context"].get("test_mode"))
    has_test_file_limit = task.get("test_file_limit") not in {None, ""}
    has_test_row_limit = task.get("test_row_limit") not in {None, ""}
    if (has_test_file_limit or has_test_row_limit) and not test_mode:
        raise ValueError("OpenAddresses test_file_limit and test_row_limit require test_mode=True.")
    batch_size = _task_or_env_positive_int(task, "batch_size", "HLTHPRT_OPENADDRESSES_BATCH_SIZE", DEFAULT_BATCH_SIZE)
    test_file_limit = _task_positive_int(task, "test_file_limit", DEFAULT_TEST_FILE_LIMIT)
    test_row_limit = _task_positive_int(task, "test_row_limit", DEFAULT_TEST_ROW_LIMIT)
    max_files = _task_positive_int(task, "max_files", 0)
    source_concurrency = _task_or_env_positive_int(
        task,
        "source_concurrency",
        "HLTHPRT_OPENADDRESSES_SOURCE_CONCURRENCY",
        DEFAULT_SOURCE_CONCURRENCY,
    )
    local_files = _local_files_from_task(task)
    start_index_raw = task.get("start_index")
    end_index_raw = task.get("end_index")
    start_source = str(task.get("start_source") or "").strip()
    bounded_or_sliced = bool(test_mode or local_files or max_files or start_index_raw or end_index_raw or start_source)
    ctx["context"]["bounded_or_sliced"] = bounded_or_sliced
    zip_restore_concurrency = _task_or_env_positive_int(
        task,
        "zip_restore_concurrency",
        "HLTHPRT_OPENADDRESSES_ZIP_RESTORE_CONCURRENCY",
        DEFAULT_ZIP_RESTORE_CONCURRENCY,
    )
    restore_shards = _task_or_env_positive_int(
        task,
        "zip_restore_shards",
        "HLTHPRT_OPENADDRESSES_ZIP_RESTORE_SHARDS",
        max(zip_restore_concurrency * 8, 64),
    )
    ctx["context"]["zip_restore_concurrency"] = zip_restore_concurrency
    ctx["context"]["zip_restore_shards"] = restore_shards
    file_load_settings = _FileLoadSettings(
        stage_cls=stage_cls,
        recovery_cls=recovery_cls,
        batch_size=batch_size,
        row_limit=test_row_limit if test_mode else None,
        restore_shards=restore_shards,
        ctx=ctx,
        task=task,
    )

    load_progress = _LoadProgress()
    progress_run_id = _progress_run_id(ctx, task)
    timeout = aiohttp.ClientTimeout(total=120, connect=30, sock_read=120)

    if local_files:
        total_files = len(local_files)
        local_concurrency = min(max(source_concurrency, 1), max(total_files, 1))
        print(f"OpenAddresses local source concurrency={local_concurrency}", flush=True)
        _emit_load_progress(
            processed_files=0,
            total_files=total_files,
            processed_rows=0,
            accepted_rows=0,
            phase="loading local OpenAddresses files",
            run_id=progress_run_id,
        )
        progress_lock = asyncio.Lock()
        queue: asyncio.Queue[tuple[int, Path]] = asyncio.Queue()
        for source_index, path in enumerate(local_files, start=1):
            queue.put_nowait((source_index, path))

        async def local_worker(worker_id: int) -> None:
            """Consume local source files until the queue is empty."""
            while True:
                await _maybe_raise_if_cancelled(ctx, task)
                try:
                    source_index, path = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    if not path.exists():
                        raise FileNotFoundError(f"OpenAddresses local file not found: {path}")
                    file_processed, file_accepted, file_zip_recovery, file_rejection_counts = await _load_file(
                        path,
                        settings=file_load_settings,
                        source_name="local/openaddresses",
                    )
                    async with progress_lock:
                        await _maybe_raise_if_cancelled(ctx, task)
                        load_progress.add_file(
                            processed=file_processed,
                            accepted=file_accepted,
                            zip_recovery=file_zip_recovery,
                            rejection_counts_by_reason=file_rejection_counts,
                        )
                        print(
                            "OpenAddresses local source "
                            f"{load_progress.processed_files:,}/{total_files:,} "
                            f"index={source_index:,} worker={worker_id} {path}: "
                            f"processed={file_processed:,} accepted={file_accepted:,} "
                            f"zip_recovery={file_zip_recovery:,} "
                            f"accepted_total={load_progress.accepted_rows:,}",
                            flush=True,
                        )
                        _emit_load_progress(
                            processed_files=load_progress.processed_files,
                            total_files=total_files,
                            processed_rows=load_progress.processed_rows,
                            accepted_rows=load_progress.accepted_rows,
                            label=str(path),
                            phase="loading local OpenAddresses files",
                            run_id=progress_run_id,
                        )
                finally:
                    queue.task_done()

        async with asyncio.TaskGroup() as task_group:
            for worker_id in range(1, local_concurrency + 1):
                task_group.create_task(local_worker(worker_id))
        return load_progress.audit(
            restore_shards=restore_shards,
            restore_concurrency=zip_restore_concurrency,
        )

    token = os.getenv("HLTHPRT_OPENADDRESSES_API_TOKEN", "").strip()
    if not token:
        raise RuntimeError("HLTHPRT_OPENADDRESSES_API_TOKEN is required for OpenAddresses downloads.")

    data_url = f"{OPENADDRESSES_API_BASE}/data?layer=addresses"
    async with aiohttp.ClientSession(timeout=timeout) as client:
        source_items = _us_data_items(await _fetch_json(client, data_url, token))
        if test_mode:
            source_items = source_items[:test_file_limit]
        elif max_files:
            source_items = source_items[:max_files]
        first_source_index = 1
        if start_index_raw:
            try:
                start_index = max(int(start_index_raw), 1)
            except (TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid OpenAddresses start index: {start_index_raw!r}") from exc
            if start_index > len(source_items):
                raise RuntimeError(
                    f"OpenAddresses start index {start_index:,} exceeds source count {len(source_items):,}"
                )
            first_source_index = start_index
            source_items = source_items[start_index - 1 :]
            print(
                f"OpenAddresses resume: starting at source index {start_index:,} "
                f"of {start_index + len(source_items) - 1:,}",
                flush=True,
            )
        if end_index_raw:
            try:
                end_index = max(int(end_index_raw), 1)
            except (TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid OpenAddresses end index: {end_index_raw!r}") from exc
            if end_index < first_source_index:
                raise RuntimeError(
                    f"OpenAddresses end index {end_index:,} is before start index {first_source_index:,}"
                )
            item_count = end_index - first_source_index + 1
            source_items = source_items[:item_count]
            print(
                f"OpenAddresses shard: ending at source index {end_index:,} ({len(source_items):,} sources in shard)",
                flush=True,
            )
        if start_source:
            for start_index, source_item in enumerate(source_items):
                if str(source_item.get("source") or "") == start_source:
                    source_items = source_items[start_index:]
                    first_source_index += start_index
                    print(
                        f"OpenAddresses resume: starting at source {start_source} "
                        f"({first_source_index:,}/"
                        f"{first_source_index + len(source_items) - 1:,})",
                        flush=True,
                    )
                    break
            else:
                raise RuntimeError(f"OpenAddresses start source not found: {start_source}")
        total_files = len(source_items)
        source_concurrency = min(max(source_concurrency, 1), max(total_files, 1))
        print(f"OpenAddresses source concurrency={source_concurrency}", flush=True)
        _emit_load_progress(
            processed_files=0,
            total_files=total_files,
            processed_rows=0,
            accepted_rows=0,
            run_id=progress_run_id,
        )

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
            tmpdir_path = Path(tmpdir)
            progress_lock = asyncio.Lock()
            queue: asyncio.Queue[tuple[int, dict[str, Any]]] = asyncio.Queue()
            for source_index, source_item in enumerate(
                source_items,
                start=first_source_index,
            ):
                queue.put_nowait((source_index, source_item))

            async def worker(worker_id: int) -> None:
                """Consume remote source items until the queue is empty."""
                while True:
                    await _maybe_raise_if_cancelled(ctx, task)
                    try:
                        source_index, source_item = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    try:
                        (
                            source_name,
                            file_processed,
                            file_accepted,
                            file_zip_recovery,
                            file_rejection_counts,
                        ) = await _load_source_item(
                            client=client,
                            source_item=source_item,
                            tmpdir_path=tmpdir_path,
                            token=token,
                            settings=file_load_settings,
                        )
                        async with progress_lock:
                            await _maybe_raise_if_cancelled(ctx, task)
                            load_progress.add_file(
                                processed=file_processed,
                                accepted=file_accepted,
                                zip_recovery=file_zip_recovery,
                                rejection_counts_by_reason=file_rejection_counts,
                            )
                            print(
                                "OpenAddresses source "
                                f"{load_progress.processed_files:,}/{total_files:,} "
                                f"index={source_index:,} worker={worker_id} {source_name}: "
                                f"processed={file_processed:,} accepted={file_accepted:,} "
                                f"zip_recovery={file_zip_recovery:,} "
                                f"accepted_total={load_progress.accepted_rows:,}",
                                flush=True,
                            )
                            _emit_load_progress(
                                processed_files=load_progress.processed_files,
                                total_files=total_files,
                                processed_rows=load_progress.processed_rows,
                                accepted_rows=load_progress.accepted_rows,
                                label=source_name,
                                run_id=progress_run_id,
                            )
                    finally:
                        queue.task_done()

            async with asyncio.TaskGroup() as task_group:
                for worker_id in range(1, source_concurrency + 1):
                    task_group.create_task(worker(worker_id))

    return load_progress.audit(
        restore_shards=restore_shards,
        restore_concurrency=zip_restore_concurrency,
    )


async def _create_indexes(table_name: str, schema: str) -> None:
    table = _qtable(schema, table_name)
    for index in OpenAddressesGeocode.__my_additional_indexes__:
        index_name = index.get("name", "_".join(index.get("index_elements")))
        bounded_index_name = _bounded_identifier(f"{table_name}_idx_{index_name}")
        where = f" WHERE {index.get('where')}" if index.get("where") else ""
        await db.status(
            f"CREATE INDEX IF NOT EXISTS {_quote_ident(bounded_index_name)} "
            f"ON {table} ({', '.join(index.get('index_elements'))}){where};"
        )


def _zip_recovery_table_name(stage_table: str) -> str:
    prefix = f"{OPENADDRESSES_TABLE}_"
    suffix = stage_table[len(prefix) :] if stage_table.startswith(prefix) else stage_table
    return _bounded_identifier(f"{OpenAddressesZipRecovery.__tablename__}_{suffix}")


def _published_zip_recovery_table_name(recovery_table: str) -> str:
    return _bounded_identifier(f"{recovery_table}_published")


def _published_recovery_marker_comment(import_id: str, live_oid: int) -> str:
    if not re.fullmatch(r"[A-Za-z0-9]{1,32}", import_id or ""):
        raise ValueError(f"Invalid OpenAddresses marker import id: {import_id!r}")
    if int(live_oid or 0) <= 0:
        raise ValueError(f"Invalid OpenAddresses marker live OID: {live_oid!r}")
    return f"{PUBLISHED_RECOVERY_MARKER_PREFIX}{import_id}:{int(live_oid)}"


def _completed_generation_marker_comment(import_id: str, live_oid: int) -> str:
    if not re.fullmatch(r"[A-Za-z0-9]{1,32}", import_id or ""):
        raise ValueError(f"Invalid OpenAddresses completion import id: {import_id!r}")
    if int(live_oid or 0) <= 0:
        raise ValueError(f"Invalid OpenAddresses completion live OID: {live_oid!r}")
    return f"{COMPLETED_GENERATION_MARKER_PREFIX}{import_id}:{int(live_oid)}"


async def _relation_oid(schema: str, table_name: str) -> int | None:
    return await db.scalar(
        "SELECT CAST(to_regclass(:relation) AS oid);",
        relation=_qtable(schema, table_name),
    )


async def _relation_comment(schema: str, table_name: str) -> str | None:
    return await db.scalar(
        "SELECT obj_description(CAST(to_regclass(:relation) AS oid), 'pg_class');",
        relation=_qtable(schema, table_name),
    )


async def _completed_generation(schema: str, live_table: str) -> dict[str, Any] | None:
    comment = await _relation_comment(schema, live_table)
    if not isinstance(comment, str) or not comment.startswith(COMPLETED_GENERATION_MARKER_PREFIX):
        return None
    payload = comment.removeprefix(COMPLETED_GENERATION_MARKER_PREFIX)
    import_id, separator, raw_live_oid = payload.rpartition(":")
    if not separator or not raw_live_oid.isdigit():
        raise RuntimeError("OpenAddresses completed-generation marker is malformed.")
    live_oid = int(raw_live_oid)
    if comment != _completed_generation_marker_comment(import_id, live_oid):
        raise RuntimeError("OpenAddresses completed-generation marker is malformed.")
    current_live_oid = await _relation_oid(schema, live_table)
    if current_live_oid is None or int(current_live_oid) != live_oid:
        raise RuntimeError("OpenAddresses completed-generation marker is stale.")
    return {"import_id": import_id, "live_oid": live_oid}


async def _published_recovery_generations(schema: str) -> list[dict[str, Any]]:
    database_rows = await db.all(
        """
        SELECT tables.relname AS table_name,
               obj_description(tables.oid, 'pg_class') AS marker_comment
          FROM pg_catalog.pg_class AS tables
          JOIN pg_catalog.pg_namespace AS schemas ON schemas.oid = tables.relnamespace
         WHERE schemas.nspname = :schema
           AND tables.relkind IN ('r', 'p')
           AND obj_description(tables.oid, 'pg_class') LIKE :marker_prefix
         ORDER BY tables.relname;
        """,
        schema=schema,
        marker_prefix=f"{PUBLISHED_RECOVERY_MARKER_PREFIX}%",
    )
    generations = []
    for database_row in database_rows or []:
        marker_by_field = _row_mapping(database_row)
        comment = str(marker_by_field["marker_comment"] or "")
        marker_payload = comment.removeprefix(PUBLISHED_RECOVERY_MARKER_PREFIX)
        import_id, separator, raw_live_oid = marker_payload.rpartition(":")
        if not separator or not raw_live_oid.isdigit():
            raise RuntimeError("OpenAddresses published-recovery marker is malformed.")
        live_oid = int(raw_live_oid)
        if comment != _published_recovery_marker_comment(import_id, live_oid):
            raise RuntimeError("OpenAddresses published-recovery marker is malformed.")
        generations.append(
            {
                "table_name": str(marker_by_field["table_name"]),
                "import_id": import_id,
                "live_oid": live_oid,
            }
        )
    return generations


async def _is_owned_postpublish_generation_ready(
    *,
    schema: str,
    import_id: str,
    stage_table: str,
    recovery_table: str,
    marker_table: str,
    live_table: str,
) -> bool:
    generations = await _published_recovery_generations(schema)
    marker_present = await _is_table_present(schema, marker_table)
    if not generations and not marker_present:
        return False
    if len(generations) != 1:
        raise RuntimeError("OpenAddresses published-recovery marker state is ambiguous.")
    generation = generations[0]
    if generation["table_name"] != marker_table or generation["import_id"] != import_id:
        raise RuntimeError("Another OpenAddresses published generation requires recovery.")
    if not marker_present:
        raise RuntimeError("OpenAddresses published-recovery marker state is ambiguous.")
    if await _is_table_present(schema, stage_table) or await _is_table_present(schema, recovery_table):
        raise RuntimeError("OpenAddresses published generation conflicts with staging state.")
    live_oid = await _relation_oid(schema, live_table)
    if live_oid is None or int(live_oid) != generation["live_oid"]:
        raise RuntimeError("OpenAddresses published-recovery marker is stale.")
    return True


async def _publication_retry_state(
    *,
    schema: str,
    import_id: str,
    stage_table: str,
    recovery_table: str,
    marker_table: str,
    live_table: str,
) -> str | None:
    completed = await _completed_generation(schema, live_table)
    pending = await _is_owned_postpublish_generation_ready(
        schema=schema,
        import_id=import_id,
        stage_table=stage_table,
        recovery_table=recovery_table,
        marker_table=marker_table,
        live_table=live_table,
    )
    if pending and completed:
        raise RuntimeError("OpenAddresses publication state is ambiguous: pending and completed evidence coexist.")
    if pending:
        return "pending"
    if not completed or completed["import_id"] != import_id:
        return None
    if (
        await _is_table_present(schema, stage_table)
        or await _is_table_present(schema, recovery_table)
        or await _is_table_present(schema, marker_table)
    ):
        raise RuntimeError("OpenAddresses completed generation conflicts with staging state.")
    return "completed"


async def _complete_published_generation(
    *,
    schema: str,
    import_id: str,
    stage_table: str,
    recovery_table: str,
    marker_table: str,
    live_table: str,
) -> None:
    async with db.transaction():
        await db.status(f"LOCK TABLE {_qtable(schema, live_table)} IN ACCESS EXCLUSIVE MODE;")
        if not await _is_owned_postpublish_generation_ready(
            schema=schema,
            import_id=import_id,
            stage_table=stage_table,
            recovery_table=recovery_table,
            marker_table=marker_table,
            live_table=live_table,
        ):
            raise RuntimeError("OpenAddresses published generation lost its recovery marker.")
        existing_comment = await _relation_comment(schema, live_table)
        if existing_comment is not None and existing_comment.strip() != _OPENADDRESSES_BOUNDED_STAGE_COMMENT:
            raise RuntimeError(
                "OpenAddresses live relation already has a comment; preserving it instead of overwriting it."
            )
        live_oid = await _relation_oid(schema, live_table)
        completion_comment = _completed_generation_marker_comment(import_id, live_oid)
        await db.status(f"COMMENT ON TABLE {_qtable(schema, live_table)} IS '{completion_comment}';")
        await db.status(f"DROP TABLE {_qtable(schema, marker_table)};")


async def _create_zip_recovery_indexes(table_name: str, schema: str) -> None:
    table = _qtable(schema, table_name)
    await db.status(
        f"CREATE INDEX IF NOT EXISTS {_quote_ident(_bounded_identifier(f'{table_name}_idx_restore_bucket'))} "
        f"ON {table} (restore_bucket);"
    )
    await db.status(
        f"CREATE INDEX IF NOT EXISTS {_quote_ident(_bounded_identifier(f'{table_name}_idx_state_bucket'))} "
        f"ON {table} (state_code, restore_bucket);"
    )


async def _ensure_openaddresses_stage_schema(table_name: str, schema: str) -> None:
    """Repair dynamic stage tables created by older importer code before resuming."""
    schema = _validate_schema_name(schema)
    table = _qtable(schema, table_name)
    row_hash = await db.first(
        """
        SELECT data_type, character_maximum_length
          FROM information_schema.columns
         WHERE table_schema = :schema
           AND table_name = :table_name
           AND column_name = 'row_hash';
        """,
        schema=schema,
        table_name=table_name,
    )
    if not row_hash:
        return
    row_hash_mapping = row_hash._mapping if hasattr(row_hash, "_mapping") else row_hash
    data_type = str(row_hash_mapping["data_type"] or "").lower()
    max_length = row_hash_mapping["character_maximum_length"]
    if data_type in {"character varying", "character"} and (max_length is None or int(max_length) < 64):
        await db.status(f"ALTER TABLE {table} ALTER COLUMN row_hash TYPE varchar(64);")
    await db.status(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS zip5_source text;")
    await db.status(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS zip5_restored_at timestamptz;")


async def _prepare_zip_recovery_table(recovery_cls, schema: str, *, reset: bool) -> None:
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {_quote_ident(schema)};")
    exists = await _is_table_present(schema, recovery_cls.__tablename__)
    if reset:
        await db.status(f"DROP TABLE IF EXISTS {_qtable(schema, recovery_cls.__tablename__)};")
        await db.create_table(recovery_cls.__table__, checkfirst=True)
    elif exists:
        print(
            f"OpenAddresses resume: preserving existing ZIP recovery table {schema}.{recovery_cls.__tablename__}",
            flush=True,
        )
    else:
        await db.create_table(recovery_cls.__table__, checkfirst=True)


def _emit_zip_restore_progress(
    *,
    completed_shards: int,
    total_shards: int,
    candidates: int,
    restored: int,
    label: str | None = None,
    run_id: str | None = None,
) -> None:
    total = max(int(total_shards or 0), 1)
    done = max(int(completed_shards or 0), 0)
    pct = min((done / total) * 100.0, 100.0)
    message = f"{done:,}/{total_shards:,} ZIP restore shards; {restored:,}/{candidates:,} candidates restored"
    progress_event_by_name = dict(
        importer="openaddresses",
        status="running",
        unit="shards",
        done=done,
        total=total_shards,
        pct=pct,
        phase="restoring missing OpenAddresses ZIPs from TIGER ZCTA",
        message=message,
        label=label,
        step=label,
        source="openaddresses-zip-restore-progress",
        confidence="live",
    )
    if run_id:
        progress_event_by_name["run_id"] = run_id
    enqueue_live_progress(**progress_event_by_name)


_OPENADDRESSES_ZIP_RESTORE_INSERT_SQL = """
        WITH shard AS (
            SELECT *
              FROM {recovery_table}
             WHERE restore_bucket = :restore_bucket
        ),
        matches AS (
            SELECT
                r.*,
                z.zcta5ce AS restored_zip5
              FROM shard AS r
              JOIN tiger.zcta5 AS z
                ON z.the_geom && ST_SetSRID(ST_Point(r.long::double precision, r.lat::double precision), 4269)
               AND ST_Covers(z.the_geom, ST_SetSRID(ST_Point(r.long::double precision, r.lat::double precision), 4269))
              JOIN {schema}.geo_zip_lookup AS g
                ON g.zip_code = z.zcta5ce
               AND g.state = r.state_code
        ),
        winners AS (
            SELECT
                raw_hash,
                min(house_number) AS house_number,
                min(street_match_key) AS street_match_key,
                min(street_name) AS street_name,
                min(unit) AS unit,
                min(city_name) AS city_name,
                min(state_code) AS state_code,
                min(restored_zip5) AS zip5,
                min(lat) AS lat,
                min(long) AS long,
                min(source) AS source,
                min(data_id) AS data_id,
                min(job_id) AS job_id,
                min(feature_id) AS feature_id,
                min(accuracy) AS accuracy,
                min(source_updated) AS source_updated,
                min(imported_at) AS imported_at
              FROM matches
             GROUP BY raw_hash
            HAVING count(DISTINCT restored_zip5) = 1
        )
        INSERT INTO {stage_table} (
            row_hash,
            address_key,
            identity_key,
            house_number,
            street_match_key,
            street_name,
            unit,
            city_name,
            state_code,
            zip5,
            zip5_source,
            zip5_restored_at,
            formatted_address,
            lat,
            long,
            source,
            data_id,
            job_id,
            feature_id,
            accuracy,
            source_updated,
            imported_at
        )
        SELECT
            encode(sha256(convert_to(concat_ws('|',
                COALESCE(source, ''),
                COALESCE(feature_id, ''),
                house_number,
                street_match_key,
                COALESCE(city_name, ''),
                state_code,
                zip5,
                to_char(lat, 'FM999999990.00000000'),
                to_char(long, 'FM999999990.00000000')
            ), 'UTF8')), 'hex') AS row_hash,
            {schema}.addr_key_v1(house_number || ' ' || street_name, unit, city_name, state_code, zip5, 'US') AS address_key,
            {schema}.addr_identity_key_v1(house_number || ' ' || street_name, unit, city_name, state_code, zip5, 'US') AS identity_key,
            house_number,
            street_match_key,
            street_name,
            unit,
            city_name,
            state_code,
            zip5,
            'tiger_zcta_point' AS zip5_source,
            now() AS zip5_restored_at,
            concat_ws(', ',
                house_number || ' ' || street_name,
                NULLIF(unit, ''),
                NULLIF(city_name, ''),
                concat_ws(' ', state_code, zip5)
            ) AS formatted_address,
            lat,
            long,
            source,
            data_id,
            job_id,
            feature_id,
            accuracy,
            source_updated,
            imported_at
          FROM winners
        ON CONFLICT (row_hash) DO NOTHING;
    """


def _openaddresses_zip_restore_insert_sql(
    schema: str,
    stage_table: str,
    recovery_table: str,
) -> str:
    """Build the spatial ZIP restoration insert query."""
    return _OPENADDRESSES_ZIP_RESTORE_INSERT_SQL.format(
        schema=_quote_ident(schema),
        stage_table=_qtable(schema, stage_table),
        recovery_table=_qtable(schema, recovery_table),
    )


async def _is_zip_restore_ready(
    schema: str,
    recovery_table: str,
    *,
    require_zip_restore: bool = False,
) -> bool:
    """Validate that the recovery table and spatial references are available."""
    if not await _is_table_present(schema, recovery_table):
        return False
    if not await _is_table_present("tiger", "zcta5"):
        if require_zip_restore:
            raise RuntimeError("OpenAddresses ZIP restore requires tiger.zcta5, but it is missing.")
        logger.warning("Skipping OpenAddresses ZIP restore: tiger.zcta5 is missing")
        return False
    if not await _is_table_present(schema, "geo_zip_lookup"):
        if require_zip_restore:
            raise RuntimeError("OpenAddresses ZIP restore requires geo_zip_lookup, but it is missing.")
        logger.warning("Skipping OpenAddresses ZIP restore: %s.geo_zip_lookup is missing", schema)
        return False
    return True


async def _zip_restore_candidate_counts(
    schema: str,
    recovery_table: str,
) -> dict[int, int]:
    """Count staged ZIP recovery candidates by deterministic bucket."""
    bucket_count_rows = await db.all(
        f"""
        SELECT restore_bucket, count(*)::bigint AS candidates
          FROM {_qtable(schema, recovery_table)}
         GROUP BY restore_bucket
         ORDER BY restore_bucket;
        """
    )
    candidate_counts_by_bucket = {
        int(_row_mapping(bucket_count_row)["restore_bucket"]): int(_row_mapping(bucket_count_row)["candidates"] or 0)
        for bucket_count_row in bucket_count_rows or []
    }
    return candidate_counts_by_bucket


async def _execute_zip_restore_bucket(
    semaphore: asyncio.Semaphore,
    *,
    schema: str,
    stage_table: str,
    recovery_table: str,
    insert_sql: str,
    bucket: int,
) -> tuple[int, int]:
    """Restore one deterministic recovery bucket via Rust keying or SQL fallback."""
    async with semaphore:
        native_inserted = await openaddresses_native.restore_zip_bucket(
            db,
            schema=schema,
            stage_table=stage_table,
            recovery_table=recovery_table,
            bucket=bucket,
        )
        if native_inserted is not None:
            return bucket, native_inserted
        return bucket, _status_count(await db.status(insert_sql, restore_bucket=bucket))


async def _run_zip_restore_buckets(
    *,
    schema: str,
    stage_table: str,
    recovery_table: str,
    candidate_counts_by_bucket: dict[int, int],
    concurrency: int,
    run_id: str | None,
) -> int:
    """Restore planned candidate buckets and report live progress."""
    buckets = sorted(candidate_counts_by_bucket)
    total_shards = len(buckets)
    total_candidates = sum(candidate_counts_by_bucket.values())
    restored = completed = 0
    semaphore = asyncio.Semaphore(max(1, min(int(concurrency or 1), total_shards)))
    progress_lock = asyncio.Lock()
    insert_sql = _openaddresses_zip_restore_insert_sql(schema, stage_table, recovery_table)
    _emit_zip_restore_progress(
        completed_shards=0,
        total_shards=total_shards,
        candidates=total_candidates,
        restored=0,
        label="planned ZIP restore shards",
        run_id=run_id,
    )
    tasks = [
        asyncio.create_task(
            _execute_zip_restore_bucket(
                semaphore,
                schema=schema,
                stage_table=stage_table,
                recovery_table=recovery_table,
                insert_sql=insert_sql,
                bucket=bucket,
            )
        )
        for bucket in buckets
    ]
    try:
        for finished in asyncio.as_completed(tasks):
            bucket, inserted = await finished
            async with progress_lock:
                restored += inserted
                completed += 1
                _emit_zip_restore_progress(
                    completed_shards=completed,
                    total_shards=total_shards,
                    candidates=total_candidates,
                    restored=restored,
                    label=f"bucket {bucket}",
                    run_id=run_id,
                )
    except Exception:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return restored


async def restore_openaddresses_zips(
    *,
    schema: str,
    stage_table: str,
    recovery_table: str,
    concurrency: int,
    run_id: str | None = None,
    require_zip_restore: bool = False,
) -> OpenAddressesZipRestoreStats:
    """Restore missing ZIP codes from TIGER ZCTA polygons."""
    if not await _is_zip_restore_ready(schema, recovery_table, require_zip_restore=require_zip_restore):
        return OpenAddressesZipRestoreStats()
    await _create_zip_recovery_indexes(recovery_table, schema)
    candidate_counts_by_bucket = await _zip_restore_candidate_counts(
        schema,
        recovery_table,
    )
    total_candidates = sum(candidate_counts_by_bucket.values())
    if not total_candidates:
        return OpenAddressesZipRestoreStats()
    bounded_concurrency = max(
        1,
        min(int(concurrency or 1), len(candidate_counts_by_bucket)),
    )
    restored = await _run_zip_restore_buckets(
        schema=schema,
        stage_table=stage_table,
        recovery_table=recovery_table,
        candidate_counts_by_bucket=candidate_counts_by_bucket,
        concurrency=bounded_concurrency,
        run_id=run_id,
    )

    discarded = max(total_candidates - restored, 0)
    print(
        "OpenAddresses ZIP restore complete: "
        f"candidates={total_candidates:,} restored={restored:,} discarded={discarded:,} "
        f"shards={len(candidate_counts_by_bucket):,} concurrency={bounded_concurrency:,}",
        flush=True,
    )
    return OpenAddressesZipRestoreStats(
        candidates=total_candidates,
        restored=restored,
        discarded=discarded,
        shards=len(candidate_counts_by_bucket),
    )


async def _is_table_present(schema: str, table_name: str) -> bool:
    schema = _validate_schema_name(schema)
    return bool(
        await db.scalar("SELECT to_regclass(:qualified_name) IS NOT NULL;", qualified_name=f"{schema}.{table_name}")
    )


async def _has_table_column(schema: str, table_name: str, column_name: str) -> bool:
    return bool(
        await db.scalar(
            """
            SELECT EXISTS (
                SELECT 1
                  FROM information_schema.columns
                 WHERE table_schema = :schema
                   AND table_name = :table_name
                   AND column_name = :column_name
            );
            """,
            schema=schema,
            table_name=table_name,
            column_name=column_name,
        )
    )


async def _prepare_stage_table(stage_cls, schema: str, *, reset: bool) -> None:
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {_quote_ident(schema)};")
    exists = await _is_table_present(schema, stage_cls.__tablename__)
    if reset:
        await db.status(f"DROP TABLE IF EXISTS {_qtable(schema, stage_cls.__tablename__)};")
        await db.create_table(stage_cls.__table__, checkfirst=True)
    elif exists:
        print(f"OpenAddresses resume: preserving existing stage table {schema}.{stage_cls.__tablename__}", flush=True)
    else:
        await db.create_table(stage_cls.__table__, checkfirst=True)
    await _ensure_openaddresses_stage_schema(stage_cls.__tablename__, schema)


def _backfill_shard_filter(*, state_code: str | None, zip_prefix: str | None) -> str:
    clauses = []
    if state_code:
        clauses.append("           AND state_code = :backfill_state_code")
    if zip_prefix:
        clauses.append("           AND zip5 >= :backfill_zip_lower")
        if _zip_prefix_upper_bound(zip_prefix):
            clauses.append("           AND zip5 < :backfill_zip_upper")
    return "\n".join(clauses)


def _normalize_backfill_state_code(value: Any) -> str | None:
    text = _safe_text(value)
    if not text:
        return None
    state = address_canon.state_code(text)
    if not state:
        raise ValueError(f"Invalid OpenAddresses backfill state code: {value!r}")
    return state


def _normalize_backfill_zip_prefix(value: Any) -> str | None:
    text = _safe_text(value)
    if not text:
        return None
    if not text.isdigit() or len(text) > 5:
        raise ValueError(f"Invalid OpenAddresses backfill ZIP prefix: {value!r}")
    return text


def _zip_prefix_lower_bound(zip_prefix: str) -> str:
    return zip_prefix.ljust(5, "0")


def _zip_prefix_upper_bound(zip_prefix: str) -> str | None:
    value = int(zip_prefix)
    width = len(zip_prefix)
    if value >= (10**width) - 1:
        return None
    return str(value + 1).zfill(width).ljust(5, "0")


def _row_mapping(row: Any) -> Any:
    return row._mapping if hasattr(row, "_mapping") else row


def _archive_match_components_cte(
    schema: str,
    archive_table: str,
    *,
    state_code: str | None = None,
    zip_prefix: str | None = None,
) -> str:
    qschema = _quote_ident(schema)
    archive = _qtable(schema, archive_table)
    shard_filter = _backfill_shard_filter(state_code=state_code, zip_prefix=zip_prefix)
    return f"""
        SELECT
            address_key,
            substring(first_line from '^\\s*([0-9]+[A-Za-z]?)') AS house_number,
            {qschema}.addr_street_norm_v1(
                regexp_replace(COALESCE(first_line, ''), '^\\s*[0-9]+[A-Za-z]?\\s*', ''),
                NULL
            ) AS street_match_key,
            COALESCE(NULLIF(city_norm, ''), NULLIF({qschema}.addr_city_norm_v1(city_name), '')) AS city_norm,
            state_code,
            zip5
          FROM {archive}
         WHERE lat IS NULL
           AND long IS NULL
           AND COALESCE(country_code, 'US') = 'US'
           AND precision = 'street'
           AND first_line IS NOT NULL
           AND state_code IS NOT NULL
           AND zip5 IS NOT NULL
{shard_filter}
    """


def _openaddresses_grouped_cte(
    schema: str,
    source_table: str,
    *,
    state_code: str | None = None,
    zip_prefix: str | None = None,
) -> str:
    table = _qtable(schema, source_table)
    shard_filter = _backfill_shard_filter(state_code=state_code, zip_prefix=zip_prefix)
    return f"""
        SELECT
            state_code,
            zip5,
            house_number,
            street_match_key,
            avg(lat)::numeric(11,8) AS lat,
            avg(long)::numeric(11,8) AS long,
            min(feature_id) AS place_id,
            count(*) AS row_count,
            NULLIF(max(NULLIF(accuracy, '')), '') AS accuracy
          FROM {table}
         WHERE lat IS NOT NULL
           AND long IS NOT NULL
           AND state_code IS NOT NULL
           AND zip5 IS NOT NULL
           AND house_number IS NOT NULL
           AND street_match_key IS NOT NULL
{shard_filter}
         GROUP BY state_code, zip5, house_number, street_match_key
        HAVING count(*) = 1
            OR (
                max(lat) - min(lat) <= :coord_tolerance
                AND max(long) - min(long) <= :coord_tolerance
            )
    """


def _openaddresses_city_grouped_cte(
    schema: str,
    source_table: str,
    *,
    state_code: str | None = None,
    zip_prefix: str | None = None,
) -> str:
    qschema = _quote_ident(schema)
    table = _qtable(schema, source_table)
    shard_filter = _backfill_shard_filter(state_code=state_code, zip_prefix=zip_prefix)
    return f"""
        SELECT
            state_code,
            zip5,
            house_number,
            city_norm,
            street_match_key,
            avg(lat)::numeric(11,8) AS lat,
            avg(long)::numeric(11,8) AS long,
            min(feature_id) AS place_id,
            count(*) AS row_count,
            NULLIF(max(NULLIF(accuracy, '')), '') AS accuracy
          FROM (
              SELECT
                  state_code,
                  zip5,
                  house_number,
                  NULLIF({qschema}.addr_city_norm_v1(city_name), '') AS city_norm,
                  street_match_key,
                  lat,
                  long,
                  feature_id,
                  accuracy
                FROM {table}
               WHERE lat IS NOT NULL
                 AND long IS NOT NULL
                 AND state_code IS NOT NULL
                 AND zip5 IS NOT NULL
                 AND house_number IS NOT NULL
                 AND street_match_key IS NOT NULL
{shard_filter}
          ) AS normalized
         WHERE city_norm IS NOT NULL
         GROUP BY state_code, zip5, house_number, city_norm, street_match_key
        HAVING count(*) = 1
            OR (
                max(lat) - min(lat) <= :coord_tolerance
                AND max(long) - min(long) <= :coord_tolerance
            )
    """


async def _plan_openaddresses_backfill_shards(
    *,
    schema: str,
    archive_table: str,
    state_code: str | None = None,
    zip_prefix: str | None = None,
    zip_prefix_length: int = DEFAULT_BACKFILL_ZIP_PREFIX_LENGTH,
) -> list[OpenAddressesBackfillShard]:
    """Plan bounded state and ZIP-prefix backfill shards."""
    if zip_prefix:
        return [OpenAddressesBackfillShard(state_code=state_code, zip_prefix=zip_prefix)]

    archive = _qtable(schema, archive_table)
    shard_filter = _backfill_shard_filter(state_code=state_code, zip_prefix=None)
    shard_candidate_rows = await db.all(
        f"""
        SELECT
            state_code,
            substring(zip5 from 1 for :backfill_zip_prefix_length) AS zip_prefix,
            count(*)::bigint AS candidate_count
          FROM {archive}
         WHERE lat IS NULL
           AND long IS NULL
           AND COALESCE(country_code, 'US') = 'US'
           AND precision = 'street'
           AND first_line IS NOT NULL
           AND state_code IS NOT NULL
           AND zip5 IS NOT NULL
           AND zip5 ~ '^[0-9]{{5}}$'
{shard_filter}
         GROUP BY state_code, substring(zip5 from 1 for :backfill_zip_prefix_length)
         ORDER BY candidate_count DESC, state_code, zip_prefix;
        """,
        backfill_state_code=state_code,
        backfill_zip_prefix_length=zip_prefix_length,
    )
    return _backfill_shards_from_candidate_rows(shard_candidate_rows)


def _backfill_shards_from_candidate_rows(
    shard_candidate_rows: list[Any] | None,
) -> list[OpenAddressesBackfillShard]:
    """Normalize candidate counts into safe OpenAddresses backfill shards."""
    shards: list[OpenAddressesBackfillShard] = []
    skipped_candidates = 0
    for candidate_row in shard_candidate_rows or []:
        mapping = _row_mapping(candidate_row)
        candidate_count = int(mapping["candidate_count"] or 0)
        try:
            shard_state = _normalize_backfill_state_code(mapping["state_code"])
            shard_zip = _normalize_backfill_zip_prefix(mapping["zip_prefix"])
        except ValueError as exc:
            skipped_candidates += candidate_count
            logger.warning(
                "Skipping OpenAddresses archive backfill shard with invalid archive data: "
                "state_code=%r zip_prefix=%r candidates=%s error=%s",
                mapping["state_code"],
                mapping["zip_prefix"],
                candidate_count,
                exc,
            )
            continue
        if shard_state and shard_zip:
            shards.append(
                OpenAddressesBackfillShard(
                    state_code=shard_state,
                    zip_prefix=shard_zip,
                    candidate_count=candidate_count,
                )
            )
    if skipped_candidates:
        logger.warning(
            "Skipped %s OpenAddresses archive backfill candidates with invalid state/ZIP shard values",
            skipped_candidates,
        )
    if shards:
        return shards
    return []


def _add_backfill_stats(
    left: OpenAddressesBackfillStats,
    right: OpenAddressesBackfillStats,
) -> OpenAddressesBackfillStats:
    return OpenAddressesBackfillStats(
        exact_updates=left.exact_updates + right.exact_updates,
        fuzzy_updates=left.fuzzy_updates + right.fuzzy_updates,
        relaxed_updates=left.relaxed_updates + right.relaxed_updates,
    )


async def refresh_archive_geocodes_from_openaddresses_sharded(
    *,
    schema: str | None = None,
    state_code: str | None = None,
    zip_prefix: str | None = None,
    concurrency: int | None = None,
    zip_prefix_length: int | None = None,
    match_modes: Any = None,
    run_id: str | None = None,
    sharded: bool = True,
) -> OpenAddressesBackfillStats:
    """Refresh archive geocodes through bounded concurrent shards."""
    schema = _validate_schema_name(schema or os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    archive_table = (
        os.getenv(
            "HLTHPRT_ADDRESS_ARCHIVE_TABLE",
            "address_archive_v2",
        ).strip()
        or "address_archive_v2"
    )
    source_table = OPENADDRESSES_TABLE
    state_code = _normalize_backfill_state_code(state_code)
    zip_prefix = _normalize_backfill_zip_prefix(zip_prefix)
    match_modes = _normalize_backfill_match_modes(match_modes)
    if not sharded:
        return await refresh_archive_geocodes_from_openaddresses(
            schema=schema,
            archive_table=archive_table,
            source_table=source_table,
            state_code=state_code,
            zip_prefix=zip_prefix,
            match_modes=match_modes,
        )
    if zip_prefix:
        shard = OpenAddressesBackfillShard(state_code=state_code, zip_prefix=zip_prefix)
        empty = OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)
        _emit_backfill_progress(
            completed_shards=0,
            total_shards=1,
            stats=empty,
            label=shard.label,
            run_id=run_id,
        )
        stats = await refresh_archive_geocodes_from_openaddresses(
            schema=schema,
            archive_table=archive_table,
            source_table=source_table,
            state_code=state_code,
            zip_prefix=zip_prefix,
            match_modes=match_modes,
        )
        _emit_backfill_progress(
            completed_shards=1,
            total_shards=1,
            stats=stats,
            label=shard.label,
            run_id=run_id,
        )
        return stats

    if not await _is_table_present(schema, source_table):
        return await refresh_archive_geocodes_from_openaddresses(
            schema=schema,
            archive_table=archive_table,
            source_table=source_table,
            state_code=state_code,
            zip_prefix=zip_prefix,
            match_modes=match_modes,
        )
    if not (
        await _has_table_column(schema, archive_table, "address_key")
        and await _has_table_column(schema, archive_table, "geo_source")
    ):
        return await refresh_archive_geocodes_from_openaddresses(
            schema=schema,
            archive_table=archive_table,
            source_table=source_table,
            state_code=state_code,
            zip_prefix=zip_prefix,
            match_modes=match_modes,
        )

    concurrency = max(
        int(
            concurrency or _env_positive_int("HLTHPRT_OPENADDRESSES_BACKFILL_CONCURRENCY", DEFAULT_BACKFILL_CONCURRENCY)
        ),
        1,
    )
    zip_prefix_length = min(
        max(
            int(
                zip_prefix_length
                or _env_positive_int(
                    "HLTHPRT_OPENADDRESSES_BACKFILL_ZIP_PREFIX_LENGTH",
                    DEFAULT_BACKFILL_ZIP_PREFIX_LENGTH,
                )
            ),
            1,
        ),
        5,
    )
    shards = await _plan_openaddresses_backfill_shards(
        schema=schema,
        archive_table=archive_table,
        state_code=state_code,
        zip_prefix=zip_prefix,
        zip_prefix_length=zip_prefix_length,
    )
    if not shards:
        stats = OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)
        _emit_backfill_progress(
            completed_shards=1,
            total_shards=1,
            stats=stats,
            label="no candidates",
            run_id=run_id,
        )
        return stats

    total_shards = len(shards)
    total_candidates = sum(shard.candidate_count for shard in shards)
    aggregate = OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)
    _emit_backfill_progress(
        completed_shards=0,
        total_shards=total_shards,
        stats=aggregate,
        label="planned shards",
        total_candidates=total_candidates,
        run_id=run_id,
    )
    print(
        "OpenAddresses archive backfill shards: "
        f"shards={total_shards:,} concurrency={min(concurrency, total_shards):,} "
        f"zip_prefix_length={zip_prefix_length} match_modes={','.join(sorted(match_modes))} "
        f"candidates={total_candidates:,}",
        flush=True,
    )

    semaphore = asyncio.Semaphore(min(concurrency, total_shards))

    async def run_shard(index: int, shard: OpenAddressesBackfillShard):
        """Run one planned archive backfill shard."""
        async with semaphore:
            stats = await refresh_archive_geocodes_from_openaddresses(
                schema=schema,
                archive_table=archive_table,
                source_table=source_table,
                state_code=shard.state_code,
                zip_prefix=shard.zip_prefix,
                match_modes=match_modes,
            )
            return index, shard, stats

    tasks = [asyncio.create_task(run_shard(index, shard)) for index, shard in enumerate(shards, start=1)]
    completed = 0
    try:
        for finished in asyncio.as_completed(tasks):
            _index, shard, stats = await finished
            completed += 1
            aggregate = _add_backfill_stats(aggregate, stats)
            _emit_backfill_progress(
                completed_shards=completed,
                total_shards=total_shards,
                stats=aggregate,
                label=shard.label,
                total_candidates=total_candidates,
                run_id=run_id,
            )
            print(
                "OpenAddresses archive backfill shard complete: "
                f"{completed:,}/{total_shards:,} {shard.label} "
                f"exact={stats.exact_updates:,} fuzzy={stats.fuzzy_updates:,} "
                f"relaxed={stats.relaxed_updates:,}",
                flush=True,
            )
    except Exception:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise

    return aggregate


async def refresh_archive_geocodes_from_openaddresses(
    *,
    schema: str | None = None,
    archive_table: str | None = None,
    source_table: str = OPENADDRESSES_TABLE,
    state_code: str | None = None,
    zip_prefix: str | None = None,
    match_modes: Any = None,
) -> OpenAddressesBackfillStats:
    """Refresh missing archive geocodes from OpenAddresses."""
    schema = _validate_schema_name(schema or os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    archive_table = (
        archive_table
        or os.getenv("HLTHPRT_ADDRESS_ARCHIVE_TABLE", "address_archive_v2").strip()
        or "address_archive_v2"
    )
    state_code = _normalize_backfill_state_code(state_code)
    zip_prefix = _normalize_backfill_zip_prefix(zip_prefix)
    match_modes = _normalize_backfill_match_modes(match_modes)
    if not await _is_table_present(schema, source_table):
        logger.warning("Skipping OpenAddresses backfill: %s.%s is missing", schema, source_table)
        return OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)
    if not (
        await _has_table_column(schema, archive_table, "address_key")
        and await _has_table_column(schema, archive_table, "geo_source")
    ):
        logger.warning("Skipping OpenAddresses backfill: canonical archive table is unavailable.")
        return OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)

    await db.status("CREATE EXTENSION IF NOT EXISTS pg_trgm;")

    archive = _qtable(schema, archive_table)
    source_table_ref = _qtable(schema, source_table)
    qschema = _quote_ident(schema)
    query_params_by_name = {
        "coord_tolerance": _env_float(
            "HLTHPRT_OPENADDRESSES_DUPLICATE_COORD_TOLERANCE",
            DEFAULT_DUPLICATE_COORD_TOLERANCE,
        ),
        "fuzzy_threshold": _env_float("HLTHPRT_OPENADDRESSES_FUZZY_THRESHOLD", DEFAULT_FUZZY_THRESHOLD),
        "fuzzy_margin": _env_float("HLTHPRT_OPENADDRESSES_FUZZY_MARGIN", DEFAULT_FUZZY_MARGIN),
        "relaxed_threshold": _env_float(
            "HLTHPRT_OPENADDRESSES_RELAXED_STREET_THRESHOLD",
            DEFAULT_RELAXED_STREET_THRESHOLD,
        ),
        "relaxed_margin": _env_float("HLTHPRT_OPENADDRESSES_RELAXED_MARGIN", DEFAULT_RELAXED_MARGIN),
    }
    shard_filter_params_by_name: dict[str, Any] = {}
    if state_code:
        query_params_by_name["backfill_state_code"] = state_code
        shard_filter_params_by_name["backfill_state_code"] = state_code
    if zip_prefix:
        zip_lower = _zip_prefix_lower_bound(zip_prefix)
        query_params_by_name["backfill_zip_lower"] = zip_lower
        shard_filter_params_by_name["backfill_zip_lower"] = zip_lower
        zip_upper = _zip_prefix_upper_bound(zip_prefix)
        if zip_upper:
            query_params_by_name["backfill_zip_upper"] = zip_upper
            shard_filter_params_by_name["backfill_zip_upper"] = zip_upper

    shard_filter = _backfill_shard_filter(state_code=state_code, zip_prefix=zip_prefix)
    async with openaddresses_native.staged_backfill_missing(
        db,
        schema=schema,
        archive_table=archive_table,
        shard_filter=shard_filter,
        filter_params_by_name=shard_filter_params_by_name,
    ) as staged_missing:
        if staged_missing == "":
            return OpenAddressesBackfillStats(exact_updates=0, fuzzy_updates=0, relaxed_updates=0)
        archive_components = (
            staged_missing
            if staged_missing is not None
            else _archive_match_components_cte(
                schema,
                archive_table,
                state_code=state_code,
                zip_prefix=zip_prefix,
            )
        )
        city_exact_updates = 0
        broad_exact_updates = 0
        if "exact" in match_modes:
            city_exact_updates = _status_count(
                await db.status(
                    f"""
            WITH missing AS ({archive_components}),
            winners AS (
                SELECT
                    missing.address_key,
                    avg(oa.lat)::numeric(11,8) AS lat,
                    avg(oa.long)::numeric(11,8) AS long,
                    min(oa.feature_id) AS place_id,
                    NULLIF(max(NULLIF(oa.accuracy, '')), '') AS accuracy
                  FROM missing
                  JOIN {source_table_ref} AS oa
                    ON oa.state_code = missing.state_code
                   AND oa.zip5 = missing.zip5
                   AND oa.house_number = missing.house_number
                   AND oa.street_match_key = missing.street_match_key
                   AND NULLIF({qschema}.addr_city_norm_v1(oa.city_name), '') = missing.city_norm
                 WHERE missing.house_number IS NOT NULL
                   AND missing.street_match_key IS NOT NULL
                   AND missing.city_norm IS NOT NULL
                   AND oa.lat IS NOT NULL
                   AND oa.long IS NOT NULL
                   AND oa.state_code IS NOT NULL
                   AND oa.zip5 IS NOT NULL
                   AND oa.house_number IS NOT NULL
                   AND oa.street_match_key IS NOT NULL
                 GROUP BY missing.address_key
                HAVING count(*) = 1
                    OR (
                        max(oa.lat) - min(oa.lat) <= :coord_tolerance
                        AND max(oa.long) - min(oa.long) <= :coord_tolerance
                    )
            )
            UPDATE {archive} AS archive
               SET lat = winners.lat,
                   long = winners.long,
                   place_id = COALESCE(archive.place_id, winners.place_id),
                   geo_source = 'openaddresses'::{_quote_ident(schema)}.address_archive_geo_source,
                   geocode_source = 'openaddresses_exact_city',
                   geocode_quality = COALESCE(NULLIF(winners.accuracy, ''), 'city_exact'),
                   geocoded_at = now()
              FROM winners
             WHERE archive.address_key = winners.address_key
               AND archive.lat IS NULL
               AND archive.long IS NULL;
            """,
                    **query_params_by_name,
                )
            )

            broad_exact_updates = _status_count(
                await db.status(
                    f"""
            WITH missing AS ({archive_components}),
            winners AS (
                SELECT
                    missing.address_key,
                    avg(oa.lat)::numeric(11,8) AS lat,
                    avg(oa.long)::numeric(11,8) AS long,
                    min(oa.feature_id) AS place_id,
                    NULLIF(max(NULLIF(oa.accuracy, '')), '') AS accuracy
                  FROM missing
                  JOIN {source_table_ref} AS oa
                    ON oa.state_code = missing.state_code
                   AND oa.zip5 = missing.zip5
                   AND oa.house_number = missing.house_number
                   AND oa.street_match_key = missing.street_match_key
                 WHERE missing.house_number IS NOT NULL
                   AND missing.street_match_key IS NOT NULL
                   AND oa.lat IS NOT NULL
                   AND oa.long IS NOT NULL
                   AND oa.state_code IS NOT NULL
                   AND oa.zip5 IS NOT NULL
                   AND oa.house_number IS NOT NULL
                   AND oa.street_match_key IS NOT NULL
                 GROUP BY missing.address_key
                HAVING count(*) = 1
                    OR (
                        max(oa.lat) - min(oa.lat) <= :coord_tolerance
                        AND max(oa.long) - min(oa.long) <= :coord_tolerance
                    )
            )
            UPDATE {archive} AS archive
               SET lat = winners.lat,
                   long = winners.long,
                   place_id = COALESCE(archive.place_id, winners.place_id),
                   geo_source = 'openaddresses'::{_quote_ident(schema)}.address_archive_geo_source,
                   geocode_source = 'openaddresses_exact',
                   geocode_quality = COALESCE(NULLIF(winners.accuracy, ''), 'unknown'),
                   geocoded_at = now()
              FROM winners
             WHERE archive.address_key = winners.address_key
               AND archive.lat IS NULL
               AND archive.long IS NULL;
            """,
                    **query_params_by_name,
                )
            )
        exact_updates = city_exact_updates + broad_exact_updates

        fuzzy_updates = 0
        if "fuzzy" in match_modes:
            fuzzy_updates = _status_count(
                await db.status(
                    f"""
            WITH missing AS ({archive_components}),
            scored AS (
                SELECT
                    missing.address_key,
                    avg(oa.lat)::numeric(11,8) AS lat,
                    avg(oa.long)::numeric(11,8) AS long,
                    min(oa.feature_id) AS place_id,
                    NULLIF(max(NULLIF(oa.accuracy, '')), '') AS accuracy,
                    count(*) AS row_count,
                    similarity(oa.street_match_key, missing.street_match_key) AS score
                  FROM missing
                  JOIN {source_table_ref} AS oa
                    ON oa.state_code = missing.state_code
                   AND oa.zip5 = missing.zip5
                   AND oa.house_number = missing.house_number
                 WHERE missing.house_number IS NOT NULL
                   AND missing.street_match_key IS NOT NULL
                   AND oa.lat IS NOT NULL
                   AND oa.long IS NOT NULL
                   AND oa.state_code IS NOT NULL
                   AND oa.zip5 IS NOT NULL
                   AND oa.house_number IS NOT NULL
                   AND oa.street_match_key IS NOT NULL
                   AND oa.street_match_key <> missing.street_match_key
                   AND similarity(oa.street_match_key, missing.street_match_key) >= :fuzzy_threshold
                 GROUP BY missing.address_key, missing.street_match_key, oa.street_match_key
                HAVING count(*) = 1
                    OR (
                        max(oa.lat) - min(oa.lat) <= :coord_tolerance
                        AND max(oa.long) - min(oa.long) <= :coord_tolerance
                    )
            ),
            ranked AS (
                SELECT
                    *,
                    row_number() OVER (
                        PARTITION BY address_key
                        ORDER BY score DESC, row_count ASC, place_id
                    ) AS rn,
                    lead(score) OVER (
                        PARTITION BY address_key
                        ORDER BY score DESC, row_count ASC, place_id
                    ) AS next_score
                  FROM scored
            ),
            winners AS (
                SELECT *
                  FROM ranked
                 WHERE rn = 1
                   AND (next_score IS NULL OR score - next_score >= :fuzzy_margin)
            )
            UPDATE {archive} AS archive
               SET lat = winners.lat,
                   long = winners.long,
                   place_id = COALESCE(archive.place_id, winners.place_id),
                   geo_source = 'openaddresses'::{_quote_ident(schema)}.address_archive_geo_source,
                   geocode_source = 'openaddresses_fuzzy_zip',
                   geocode_quality = COALESCE(NULLIF(winners.accuracy, ''), 'strict_fuzzy'),
                   geocoded_at = now()
              FROM winners
             WHERE archive.address_key = winners.address_key
               AND archive.lat IS NULL
               AND archive.long IS NULL;
            """,
                    **query_params_by_name,
                )
            )

        relaxed_updates = 0
        if "relaxed" in match_modes:
            relaxed_updates = _status_count(
                await db.status(
                    f"""
            WITH missing AS ({archive_components}),
            scored AS (
                SELECT
                    missing.address_key,
                    avg(oa.lat)::numeric(11,8) AS lat,
                    avg(oa.long)::numeric(11,8) AS long,
                    min(oa.feature_id) AS place_id,
                    NULLIF(max(NULLIF(oa.accuracy, '')), '') AS accuracy,
                    count(*) AS row_count,
                    similarity(oa.street_match_key, missing.street_match_key) AS score
                  FROM missing
                  JOIN {source_table_ref} AS oa
                    ON oa.state_code = missing.state_code
                   AND oa.zip5 = missing.zip5
                   AND oa.house_number = missing.house_number
                   AND NULLIF({qschema}.addr_city_norm_v1(oa.city_name), '') = missing.city_norm
                 WHERE missing.house_number IS NOT NULL
                   AND missing.street_match_key IS NOT NULL
                   AND missing.city_norm IS NOT NULL
                   AND oa.lat IS NOT NULL
                   AND oa.long IS NOT NULL
                   AND oa.state_code IS NOT NULL
                   AND oa.zip5 IS NOT NULL
                   AND oa.house_number IS NOT NULL
                   AND oa.street_match_key IS NOT NULL
                   AND oa.street_match_key <> missing.street_match_key
                   AND similarity(oa.street_match_key, missing.street_match_key) >= :relaxed_threshold
                 GROUP BY missing.address_key, missing.street_match_key, oa.street_match_key
                HAVING count(*) = 1
                    OR (
                        max(oa.lat) - min(oa.lat) <= :coord_tolerance
                        AND max(oa.long) - min(oa.long) <= :coord_tolerance
                    )
            ),
            ranked AS (
                SELECT
                    *,
                    row_number() OVER (
                        PARTITION BY address_key
                        ORDER BY score DESC, row_count ASC, place_id
                    ) AS rn,
                    lead(score) OVER (
                        PARTITION BY address_key
                        ORDER BY score DESC, row_count ASC, place_id
                    ) AS next_score
                  FROM scored
            ),
            winners AS (
                SELECT *
                  FROM ranked
                 WHERE rn = 1
                   AND (next_score IS NULL OR score - next_score >= :relaxed_margin)
            )
            UPDATE {archive} AS archive
               SET lat = winners.lat,
                   long = winners.long,
                   place_id = COALESCE(archive.place_id, winners.place_id),
                   geo_source = 'openaddresses'::{_quote_ident(schema)}.address_archive_geo_source,
                   geocode_source = 'openaddresses_relaxed_city_zip',
                   geocode_quality = COALESCE(NULLIF(winners.accuracy, ''), 'relaxed_city_zip'),
                   geocoded_at = now()
              FROM winners
             WHERE archive.address_key = winners.address_key
               AND archive.lat IS NULL
               AND archive.long IS NULL;
            """,
                    **query_params_by_name,
                )
            )
    return OpenAddressesBackfillStats(
        exact_updates=exact_updates,
        fuzzy_updates=fuzzy_updates,
        relaxed_updates=relaxed_updates,
    )


async def execute_openaddresses_import_task(ctx, task=None):  # pragma: no cover
    """Run the OpenAddresses load or backfill task."""
    task = task or {}
    await _maybe_raise_if_cancelled(ctx, task)
    ctx.setdefault("context", {})
    if "test_mode" in task:
        ctx["context"]["test_mode"] = bool(task.get("test_mode"))
    explicit_import_id = task.get("import_id")
    stage_suffix = task.get("stage_suffix")
    control_import_id = task.get("control_import_id")
    if explicit_import_id and stage_suffix:
        if _explicit_import_id(explicit_import_id) != _explicit_import_id(stage_suffix):
            raise ValueError("Conflicting OpenAddresses import identities.")
    requested_import_id = explicit_import_id or stage_suffix
    if requested_import_id and control_import_id:
        if _explicit_import_id(requested_import_id) != _explicit_import_id(control_import_id):
            raise ValueError("Conflicting OpenAddresses import identities.")
    task_import_id = requested_import_id or control_import_id or task.get("run_id")
    if task_import_id:
        ctx["import_date"] = _explicit_import_id(task_import_id)
    ctx["context"]["import_date"] = ctx["import_date"]
    for key in (
        "target_schema",
        "load_only",
        "publish_only",
        "bounded_or_sliced",
        "min_rows",
        "resume_stage",
        "require_zip_restore",
    ):
        ctx["context"].pop(key, None)
    if task.get("schema"):
        ctx["context"]["target_schema"] = _validate_schema_name(str(task["schema"]))
    ctx["context"]["require_zip_restore"] = _is_task_flag_enabled(task, "require_zip_restore")
    if _is_task_flag_enabled(task, "publish_only"):
        ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
        ctx["context"]["publish_only"] = True
        print("OpenAddresses publish-only mode: using existing stage table", flush=True)
        return
    if task.get("backfill_only"):
        await ensure_database(bool(ctx["context"].get("test_mode", False)))
        backfill_state_code = task.get("state_code") or task.get("backfill_state_code")
        backfill_zip_prefix = task.get("zip_prefix") or task.get("backfill_zip_prefix")
        backfill_match_modes = task.get("match_modes") or task.get("backfill_match_modes")
        backfill_concurrency = _task_or_env_positive_int(
            task,
            "backfill_concurrency",
            "HLTHPRT_OPENADDRESSES_BACKFILL_CONCURRENCY",
            DEFAULT_BACKFILL_CONCURRENCY,
        )
        backfill_zip_prefix_length = _task_or_env_int_range(
            task,
            "backfill_zip_prefix_length",
            "HLTHPRT_OPENADDRESSES_BACKFILL_ZIP_PREFIX_LENGTH",
            DEFAULT_BACKFILL_ZIP_PREFIX_LENGTH,
            minimum=1,
            maximum=5,
        )
        stats = await refresh_archive_geocodes_from_openaddresses_sharded(
            state_code=backfill_state_code,
            zip_prefix=backfill_zip_prefix,
            concurrency=backfill_concurrency,
            zip_prefix_length=backfill_zip_prefix_length,
            match_modes=backfill_match_modes,
            run_id=_progress_run_id(ctx, task),
            sharded=_is_task_flag_enabled(task, "sharded_backfill", True),
        )
        normalized_match_modes = _normalize_backfill_match_modes(backfill_match_modes)
        ctx["context"]["backfill"] = {
            "exact_updates": stats.exact_updates,
            "fuzzy_updates": stats.fuzzy_updates,
            "relaxed_updates": stats.relaxed_updates,
            "state_code": _normalize_backfill_state_code(backfill_state_code),
            "zip_prefix": _normalize_backfill_zip_prefix(backfill_zip_prefix),
            "concurrency": backfill_concurrency,
            "zip_prefix_length": backfill_zip_prefix_length,
            "match_modes": sorted(normalized_match_modes),
        }
        ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
        ctx["context"]["backfill_only"] = True
        shard_labels = []
        if ctx["context"]["backfill"]["state_code"]:
            shard_labels.append(f"state={ctx['context']['backfill']['state_code']}")
        if ctx["context"]["backfill"]["zip_prefix"]:
            shard_labels.append(f"zip_prefix={ctx['context']['backfill']['zip_prefix']}")
        print(
            "OpenAddresses backfill complete: "
            f"exact={stats.exact_updates:,} fuzzy={stats.fuzzy_updates:,} "
            f"relaxed={stats.relaxed_updates:,}"
            f"{' ' + ' '.join(shard_labels) if shard_labels else ''}"
        )
        return

    await ensure_database(bool(ctx["context"].get("test_mode", False)))
    if _is_task_flag_enabled(task, "load_only"):
        ctx["context"]["load_only"] = True
    if "min_rows" in task:
        ctx["context"]["min_rows"] = _positive_int_value(task.get("min_rows"), DEFAULT_MIN_ROWS)
    import_date = ctx["context"].get("import_date") or ctx["import_date"]
    schema = _validate_schema_name(ctx["context"].get("target_schema") or os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    stage_cls = make_class(OpenAddressesGeocode, import_date, schema_override=schema)
    recovery_cls = make_class(OpenAddressesZipRecovery, import_date, schema_override=schema)
    stage_table = stage_cls.__tablename__
    recovery_table = recovery_cls.__tablename__
    marker_table = _published_zip_recovery_table_name(recovery_table)
    retry_state = await _publication_retry_state(
        schema=schema,
        import_id=import_date,
        stage_table=stage_table,
        recovery_table=recovery_table,
        marker_table=marker_table,
        live_table=OpenAddressesGeocode.__main_table__,
    )
    if retry_state:
        if ctx["context"].get("load_only"):
            raise RuntimeError("OpenAddresses post-publish recovery cannot run in load-only mode.")
        ctx["context"]["openaddresses_stage_published"] = True
        ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
        print(
            "OpenAddresses retry: "
            + (
                "resuming owned post-publish generation"
                if retry_state == "pending"
                else "owned generation already completed"
            ),
            flush=True,
        )
        return
    should_resume_stage = _is_task_flag_enabled(task, "resume_stage")
    if should_resume_stage:
        ctx["context"]["resume_stage"] = True
    await _prepare_stage_table(
        stage_cls,
        schema,
        reset=not should_resume_stage,
    )
    await _prepare_zip_recovery_table(
        recovery_cls,
        schema,
        reset=not should_resume_stage,
    )
    stats = await _load_openaddresses_data(ctx, task, stage_cls, recovery_cls)
    if ctx["context"].get("bounded_or_sliced") or ctx["context"].get("test_mode"):
        await _mark_openaddresses_stage_bounded(schema, stage_table)
    ctx["context"]["audit"] = stats
    ctx["context"]["run"] = ctx["context"].get("run", 0) + 1
    print(
        "OpenAddresses load complete: "
        f"files={stats['processed_files']:,} processed={stats['processed_rows']:,} "
        f"accepted={stats['accepted_rows']:,}"
        f"{' load_only=true' if ctx['context'].get('load_only') else ''}"
    )


process_data = execute_openaddresses_import_task
process_data.__name__ = "process_data"


async def startup(ctx):  # pragma: no cover
    """Initialize OpenAddresses worker state and schema."""
    await my_init_db(db)
    ctx["context"] = {}
    ctx["context"]["start"] = datetime.datetime.utcnow()
    ctx["context"]["run"] = 0
    ctx["context"]["test_mode"] = False
    await ensure_database(False)

    override_import_id = os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    ctx["import_date"] = _normalize_import_id(override_import_id)
    schema = _validate_schema_name(os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")

    await db.status("CREATE EXTENSION IF NOT EXISTS pg_trgm;")
    await db.status(f"CREATE SCHEMA IF NOT EXISTS {_quote_ident(schema)};")


_OPENADDRESSES_BOUNDED_STAGE_COMMENT = "openaddresses_bounded_stage_v1"


async def _mark_openaddresses_stage_bounded(schema: str, stage_table: str) -> None:
    await db.status(f"COMMENT ON TABLE {_qtable(schema, stage_table)} IS '{_OPENADDRESSES_BOUNDED_STAGE_COMMENT}';")


async def _is_openaddresses_stage_marked_bounded(schema: str, stage_table: str) -> bool:
    comment = await db.scalar(
        "SELECT obj_description(to_regclass(:relation), 'pg_class');",
        relation=f'"{schema}"."{stage_table}"',
    )
    return isinstance(comment, str) and comment.strip() == _OPENADDRESSES_BOUNDED_STAGE_COMMENT


def _require_safe_openaddresses_publish_target(context: dict[str, Any], schema: str) -> None:
    """Refuse live-schema table swaps for bounded, sliced, or test-mode OpenAddresses runs."""
    live_schema = _validate_schema_name(os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    is_bounded_or_sliced = bool(context.get("bounded_or_sliced") or context.get("test_mode"))
    if is_bounded_or_sliced and schema == live_schema:
        raise RuntimeError(f"Refusing to publish bounded or sliced OpenAddresses run into live schema {live_schema!r}.")


async def publish_openaddresses_generation(ctx):  # pragma: no cover
    """Publish staged OpenAddresses data after a completed load."""
    context = ctx.get("context") or {}
    if not context.get("run") or context.get("backfill_only"):
        return
    if context.get("load_only"):
        print("OpenAddresses load-only mode: stage table preserved without publish/backfill", flush=True)
        return

    live_schema = _validate_schema_name(os.getenv("HLTHPRT_DB_SCHEMA") or "mrf")
    schema = _validate_schema_name(context.get("target_schema") or live_schema)
    _require_safe_openaddresses_publish_target(context, schema)
    await ensure_database(bool(context.get("test_mode")))
    import_date = context.get("import_date") or ctx["import_date"]
    stage_cls = make_class(OpenAddressesGeocode, import_date, schema_override=schema)
    recovery_cls = make_class(OpenAddressesZipRecovery, import_date, schema_override=schema)
    stage_table = stage_cls.__tablename__
    recovery_table = recovery_cls.__tablename__
    published_recovery_table = _published_zip_recovery_table_name(recovery_table)
    live_table = OpenAddressesGeocode.__main_table__
    archived_table = _archived_identifier(live_table)
    retry_state = await _publication_retry_state(
        schema=schema,
        import_id=import_date,
        stage_table=stage_table,
        recovery_table=recovery_table,
        marker_table=published_recovery_table,
        live_table=live_table,
    )
    if retry_state == "completed":
        context["openaddresses_stage_published"] = True
        logger.warning(
            "Skipping repeated OpenAddresses shutdown: generation %s is durably complete.",
            import_date,
        )
        return
    stage_present = await _is_table_present(schema, stage_table)
    should_resume_post_publish = retry_state == "pending"
    if not stage_present:
        if should_resume_post_publish:
            context["openaddresses_stage_published"] = True
            logger.warning(
                "Resuming OpenAddresses post-publish work for %s.%s.",
                schema,
                live_table,
            )
        else:
            raise RuntimeError(f"OpenAddresses staging table {schema}.{stage_table} is missing.")

    if (
        not should_resume_post_publish
        and schema == live_schema
        and (context.get("publish_only") or context.get("resume_stage"))
        and await _is_openaddresses_stage_marked_bounded(schema, stage_table)
    ):
        raise RuntimeError(f"Refusing to publish bounded or sliced OpenAddresses run into live schema {live_schema!r}.")

    if should_resume_post_publish:
        stage_rows = int(await db.scalar(f"SELECT COUNT(*) FROM {_qtable(schema, live_table)};") or 0)
    else:
        zip_restore_stats = await restore_openaddresses_zips(
            schema=schema,
            stage_table=stage_table,
            recovery_table=recovery_table,
            concurrency=int(
                context.get("zip_restore_concurrency")
                or _env_positive_int(
                    "HLTHPRT_OPENADDRESSES_ZIP_RESTORE_CONCURRENCY",
                    DEFAULT_ZIP_RESTORE_CONCURRENCY,
                )
            ),
            run_id=_progress_run_id(ctx, {}),
            require_zip_restore=bool(context.get("require_zip_restore", False)),
        )
        context["zip_restore"] = {
            "candidates": zip_restore_stats.candidates,
            "restored": zip_restore_stats.restored,
            "discarded": zip_restore_stats.discarded,
            "shards": zip_restore_stats.shards,
        }

        stage_rows = int(await db.scalar(f"SELECT COUNT(*) FROM {_qtable(schema, stage_table)};") or 0)
        min_rows = int(context.get("min_rows") or DEFAULT_MIN_ROWS)
        if context.get("test_mode"):
            print(f"OpenAddresses test mode: staged rows={stage_rows:,}")
        elif stage_rows < min_rows:
            raise RuntimeError(
                f"OpenAddresses stage row count {stage_rows:,} is below minimum {min_rows:,}; aborting publish."
            )
        null_zip_rows = int(
            await db.scalar(f"SELECT COUNT(*) FROM {_qtable(schema, stage_table)} WHERE zip5 IS NULL;") or 0
        )
        if null_zip_rows:
            raise RuntimeError(f"OpenAddresses stage contains {null_zip_rows:,} rows with null zip5; aborting publish.")

        await _create_indexes(stage_table, schema)
        await db.execute_ddl(f"ANALYZE {_qtable(schema, stage_table)};")
        stage_oid = await _relation_oid(schema, stage_table)
        marker_comment = _published_recovery_marker_comment(import_date, stage_oid)

        async with db.transaction() as session:
            native_input_publication = await prepare_local_native_input_publication(
                session,
                ledger_schema=schema,
                relations=((live_table, stage_table),),
            )
            await db.status(f"DROP TABLE IF EXISTS {_qtable(schema, archived_table)};")
            await db.status(
                f"ALTER TABLE IF EXISTS {_qtable(schema, live_table)} RENAME TO {_quote_ident(archived_table)};"
            )
            await db.status(f"ALTER TABLE {_qtable(schema, stage_table)} RENAME TO {_quote_ident(live_table)};")
            await finish_local_native_input_publication(session, prepared=native_input_publication)
            await db.status(
                f"ALTER TABLE {_qtable(schema, recovery_table)} RENAME TO {_quote_ident(published_recovery_table)};"
            )
            await db.status(f"COMMENT ON TABLE {_qtable(schema, published_recovery_table)} IS '{marker_comment}';")
        context["openaddresses_stage_published"] = True

    stats = await refresh_archive_geocodes_from_openaddresses_sharded(
        schema=schema,
        run_id=_progress_run_id(ctx, {}),
    )
    context["backfill"] = {
        "exact_updates": stats.exact_updates,
        "fuzzy_updates": stats.fuzzy_updates,
        "relaxed_updates": stats.relaxed_updates,
    }
    await _complete_published_generation(
        schema=schema,
        import_id=import_date,
        stage_table=stage_table,
        recovery_table=recovery_table,
        marker_table=published_recovery_table,
        live_table=live_table,
    )
    zip_restore = context.get("zip_restore") or {}
    print(
        "OpenAddresses publish/backfill complete: "
        f"rows={stage_rows:,} exact={stats.exact_updates:,} fuzzy={stats.fuzzy_updates:,} "
        f"relaxed={stats.relaxed_updates:,} zip_restored={int(zip_restore.get('restored') or 0):,}"
    )
    print_time_info(context.get("start"))


shutdown = publish_openaddresses_generation
shutdown.__name__ = "shutdown"


async def main(
    test_mode: bool = False,
    backfill_only: bool = False,
    **params: Any,
):  # pragma: no cover
    """Queue an OpenAddresses load or backfill run."""
    redis = await create_pool(
        build_redis_settings(),
        job_serializer=serialize_job,
        job_deserializer=deserialize_job,
    )
    payload = {"test_mode": bool(test_mode), "backfill_only": bool(backfill_only)}
    payload.update(
        {
            key: value
            for key, value in params.items()
            if value is not None
            and (key == "sharded_backfill" or value is not False)
            and value != ""
            and value != ()
            and value != []
        }
    )
    requested_import_id = payload.get("import_id") or payload.get("stage_suffix")
    requested_import_id = requested_import_id or os.getenv("HLTHPRT_IMPORT_ID_OVERRIDE")
    payload["import_id"] = _normalize_import_id(requested_import_id) if requested_import_id else uuid.uuid4().hex
    await redis.enqueue_job("process_data", payload, _queue_name=OPENADDRESSES_QUEUE_NAME)


if __name__ == "__main__":  # pragma: no cover
    asyncio.run(main(bool("--test" in os.sys.argv), bool("--backfill-only" in os.sys.argv)))
