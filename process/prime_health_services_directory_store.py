# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""WAL SQLite checkpointing, deduplication store, and retained artifact manager for Prime Health Services."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import tempfile
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from process.prime_health_services_directory_contract import (
    ADAPTER_ID,
    NETWORK_SPECS,
    RESOURCE_TYPES,
    SOURCE_ID,
    PrimeHealthProviderEntry,
    PrimeHealthSearchCircle,
    PrimeHealthServicesDirectoryError,
    PrimeHealthZipPoint,
    require,
)
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_EXPECTED_TABLES = frozenset({"meta", "circles", "providers", "provider_networks", "provider_specialties"})
_SQL_IN_CHUNK_SIZE = 500

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE circles (
        circle_id TEXT PRIMARY KEY,
        network_slug TEXT NOT NULL,
        center_zip TEXT NOT NULL,
        center_city TEXT NOT NULL,
        center_state TEXT NOT NULL,
        center_lat REAL NOT NULL,
        center_lon REAL NOT NULL,
        radius_miles INTEGER NOT NULL,
        cover_radius_miles REAL NOT NULL,
        member_zips_json TEXT NOT NULL,
        member_zip_count INTEGER NOT NULL,
        status TEXT NOT NULL,
        parent_circle_id TEXT NOT NULL,
        result_count INTEGER NOT NULL DEFAULT 0,
        response_sha256 TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX idx_phs_circles_status_network
        ON circles(status, network_slug, radius_miles, circle_id)
    """,
    """
    CREATE TABLE providers (
        location_id INTEGER PRIMARY KEY,
        provider_type TEXT NOT NULL,
        facility_name TEXT NOT NULL,
        groups_json TEXT NOT NULL,
        tax_ids_json TEXT NOT NULL,
        npis_json TEXT NOT NULL,
        address1 TEXT NOT NULL,
        address2 TEXT NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        postal_code TEXT NOT NULL,
        county TEXT NOT NULL,
        phone TEXT NOT NULL,
        fax TEXT NOT NULL,
        latitude REAL,
        longitude REAL,
        taxonomy_type TEXT NOT NULL,
        type_classification TEXT NOT NULL,
        specialization TEXT NOT NULL,
        is_preferred INTEGER NOT NULL
    )
    """,
    """
    CREATE TABLE provider_networks (
        location_id INTEGER NOT NULL,
        network_slug TEXT NOT NULL,
        PRIMARY KEY (location_id, network_slug)
    )
    """,
    """
    CREATE INDEX idx_phs_provider_networks_slug
        ON provider_networks(network_slug, location_id)
    """,
    """
    CREATE TABLE provider_specialties (
        location_id INTEGER NOT NULL,
        specialty TEXT NOT NULL,
        PRIMARY KEY (location_id, specialty)
    )
    """,
)

_UPSERT_PROVIDER_SQL = """
INSERT INTO providers(
    location_id, provider_type, facility_name, groups_json, tax_ids_json, npis_json,
    address1, address2, city, state, postal_code, county, phone, fax,
    latitude, longitude, taxonomy_type, type_classification, specialization, is_preferred
)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(location_id) DO UPDATE SET
    provider_type=CASE WHEN excluded.provider_type != '' THEN excluded.provider_type ELSE providers.provider_type END,
    facility_name=CASE WHEN excluded.facility_name != '' THEN excluded.facility_name ELSE providers.facility_name END,
    groups_json=CASE WHEN providers.groups_json = '[]' THEN excluded.groups_json ELSE providers.groups_json END,
    tax_ids_json=CASE WHEN providers.tax_ids_json = '[]' THEN excluded.tax_ids_json ELSE providers.tax_ids_json END,
    npis_json=excluded.npis_json,
    address1=CASE WHEN providers.address1 = '' THEN excluded.address1 ELSE providers.address1 END,
    address2=CASE WHEN providers.address2 = '' THEN excluded.address2 ELSE providers.address2 END,
    city=CASE WHEN providers.city = '' THEN excluded.city ELSE providers.city END,
    state=CASE WHEN providers.state = '' THEN excluded.state ELSE providers.state END,
    postal_code=CASE WHEN providers.postal_code = '' THEN excluded.postal_code ELSE providers.postal_code END,
    county=CASE WHEN providers.county = '' THEN excluded.county ELSE providers.county END,
    phone=CASE WHEN providers.phone = '' THEN excluded.phone ELSE providers.phone END,
    fax=CASE WHEN providers.fax = '' THEN excluded.fax ELSE providers.fax END,
    latitude=CASE
        WHEN providers.latitude IS NOT NULL AND providers.longitude IS NOT NULL THEN providers.latitude
        WHEN excluded.latitude IS NOT NULL AND excluded.longitude IS NOT NULL THEN excluded.latitude
        ELSE NULL
    END,
    longitude=CASE
        WHEN providers.latitude IS NOT NULL AND providers.longitude IS NOT NULL THEN providers.longitude
        WHEN excluded.latitude IS NOT NULL AND excluded.longitude IS NOT NULL THEN excluded.longitude
        ELSE NULL
    END,
    taxonomy_type=CASE WHEN providers.taxonomy_type = '' THEN excluded.taxonomy_type ELSE providers.taxonomy_type END,
    type_classification=CASE
        WHEN providers.type_classification = '' THEN excluded.type_classification
        ELSE providers.type_classification
    END,
    specialization=CASE
        WHEN providers.specialization = '' THEN excluded.specialization
        ELSE providers.specialization
    END,
    is_preferred=MAX(providers.is_preferred, excluded.is_preferred)
"""


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


def _configure_connection(connection: sqlite3.Connection) -> None:
    connection.isolation_level = None
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=DEFAULT")
    connection.execute("PRAGMA cache_size=-65536")


@contextmanager
def sqlite_transaction(connection: sqlite3.Connection) -> Iterator[None]:
    """Run SQLite DDL or DML inside an explicit BEGIN IMMEDIATE transaction."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    else:
        connection.execute("COMMIT")


def _valid_coord_pair(latitude: float | None, longitude: float | None) -> tuple[float | None, float | None]:
    if type(latitude) not in (int, float) or type(longitude) not in (int, float):
        return None, None
    lat_val = float(latitude)
    lon_val = float(longitude)
    if not (math.isfinite(lat_val) and math.isfinite(lon_val)):
        return None, None
    if lat_val == 0.0 and lon_val == 0.0:
        return None, None
    if not (-90.0 <= lat_val <= 90.0 and -180.0 <= lon_val <= 180.0):
        return None, None
    return lat_val, lon_val


def _merge_valid_npis_by_location(
    connection: sqlite3.Connection,
    entries: Sequence[PrimeHealthProviderEntry],
) -> dict[int, list[str]]:
    npis_by_location: dict[int, set[str]] = {}
    for entry in entries:
        loc_npis = npis_by_location.setdefault(int(entry.location_id), set())
        for npi in entry.npis:
            if is_valid_npi(npi):
                loc_npis.add(npi)

    location_ids = sorted(npis_by_location)
    for start in range(0, len(location_ids), _SQL_IN_CHUNK_SIZE):
        chunk = location_ids[start : start + _SQL_IN_CHUNK_SIZE]
        placeholders = ",".join("?" for _ in chunk)
        cursor = connection.execute(
            f"SELECT location_id, npis_json FROM providers WHERE location_id IN ({placeholders})",
            chunk,
        )
        for loc_id, existing_json in cursor.fetchall():
            loc_npis = npis_by_location[int(loc_id)]
            for npi in json.loads(existing_json):
                if is_valid_npi(npi):
                    loc_npis.add(npi)
    return {loc_id: sorted(npi_set) for loc_id, npi_set in npis_by_location.items()}


def is_initialized_capture(connection: sqlite3.Connection) -> bool:
    """Report whether an existing SQLite database contains the Prime Health capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "prime_health_services_directory_schema_invalid")
    return True


def _circle_insert_tuple(circle: PrimeHealthSearchCircle, now_iso: str) -> tuple[Any, ...]:
    return (
        circle.circle_id,
        circle.network_slug,
        circle.center.zip_code,
        circle.center.city,
        circle.center.state,
        float(circle.center.latitude),
        float(circle.center.longitude),
        int(circle.radius_miles),
        float(circle.cover_radius_miles),
        canonical_json(list(circle.member_zips)),
        len(circle.member_zips),
        "pending",
        circle.parent_circle_id,
        0,
        "",
        now_iso,
    )


def _provider_insert_tuple(entry: PrimeHealthProviderEntry, valid_npis: Sequence[str]) -> tuple[Any, ...]:
    latitude, longitude = _valid_coord_pair(entry.latitude, entry.longitude)
    return (
        int(entry.location_id),
        entry.provider_type,
        entry.facility_name,
        canonical_json(list(entry.groups)),
        canonical_json(list(entry.tax_ids)),
        canonical_json(list(valid_npis)),
        entry.address1,
        entry.address2,
        entry.city,
        entry.state,
        entry.postal_code,
        entry.county,
        entry.phone,
        entry.fax,
        latitude,
        longitude,
        entry.taxonomy_type,
        entry.type_classification,
        entry.specialization,
        1 if entry.is_preferred else 0,
    )


def _decode_circle(columns: tuple[Any, ...]) -> PrimeHealthSearchCircle:
    center = PrimeHealthZipPoint(
        zip_code=columns[2],
        city=columns[3],
        state=columns[4],
        latitude=float(columns[5]),
        longitude=float(columns[6]),
    )
    return PrimeHealthSearchCircle(
        circle_id=columns[0],
        network_slug=columns[1],
        center=center,
        radius_miles=int(columns[7]),
        cover_radius_miles=float(columns[8]),
        member_zips=tuple(json.loads(columns[9])),
        parent_circle_id=columns[10],
    )


def _decode_provider(columns: tuple[Any, ...], specialties: tuple[str, ...]) -> dict[str, Any]:
    return {
        "location_id": int(columns[0]),
        "provider_type": columns[1],
        "facility_name": columns[2],
        "groups": tuple(json.loads(columns[3])),
        "tax_ids": tuple(json.loads(columns[4])),
        "npis": tuple(json.loads(columns[5])),
        "address1": columns[6],
        "address2": columns[7],
        "city": columns[8],
        "state": columns[9],
        "postal_code": columns[10],
        "county": columns[11],
        "phone": columns[12],
        "fax": columns[13],
        "latitude": columns[14],
        "longitude": columns[15],
        "taxonomy_type": columns[16],
        "type_classification": columns[17],
        "specialization": columns[18],
        "is_preferred": bool(columns[19]),
        "specialties": specialties,
    }


def atomic_write_bytes(file_path: Path, raw_bytes: bytes) -> None:
    """Atomically write bytes to disk with fsync on both file and parent directory."""
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".phs-dir-", dir=file_path.parent)
    try:
        with os.fdopen(fd, "wb") as output_handle:
            output_handle.write(raw_bytes)
            output_handle.flush()
            os.fsync(output_handle.fileno())
            os.fchmod(output_handle.fileno(), 0o640)
        os.replace(temp_name, file_path)
        parent_fd = os.open(file_path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated Prime Health Services directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "prime_health_services_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "prime_health_services_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise PrimeHealthServicesDirectoryError("prime_health_services_directory_artifact_root_invalid") from error


class PrimeHealthCaptureDB:
    """Durable WAL SQLite checkpoint for resumable multi-network Prime Health capture."""

    def __init__(self, connection: sqlite3.Connection, plan_identity: str, *, is_fresh: bool):
        self.connection = connection
        _configure_connection(connection)
        if is_fresh:
            with self.transaction():
                for statement in _SCHEMA_STATEMENTS:
                    connection.execute(statement)
                connection.executemany(
                    "INSERT INTO meta(key, value) VALUES(?, ?)",
                    (
                        ("plan_identity", canonical_json(plan_identity)),
                        ("origin_requests", canonical_json(0)),
                    ),
                )
            return
        require(is_initialized_capture(connection), "prime_health_services_directory_schema_invalid")
        stored_identity = self.read_meta("plan_identity")
        require(stored_identity == plan_identity, "prime_health_services_directory_plan_identity_changed")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Run database updates inside an explicit BEGIN IMMEDIATE transaction."""
        with sqlite_transaction(self.connection):
            yield

    def checkpoint_wal(self) -> None:
        """Truncate the WAL file periodically so disk usage remains bounded."""
        self.connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def close(self) -> None:
        """Checkpoint and close the underlying SQLite connection."""
        try:
            self.checkpoint_wal()
        finally:
            self.connection.close()

    def read_meta(self, key: str) -> Any:
        """Read one JSON-encoded metadata entry or return None if absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return None if found is None else json.loads(found[0])

    def write_meta(self, key: str, content: Any) -> None:
        """Persist one JSON-encoded metadata entry atomically."""
        with self.transaction():
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, canonical_json(content)),
            )

    def origin_requests(self) -> int:
        """Return the persisted upstream origin request counter."""
        return int(self.read_meta("origin_requests") or 0)

    def reserve_origin_requests(self, count: int, *, max_origin_requests: int) -> int:
        """Atomically verify remaining budget and reserve origin request slots before dispatch."""
        require(type(count) is int and count > 0, "prime_health_services_directory_request_budget_exceeded")
        with self.transaction():
            found = self.connection.execute("SELECT value FROM meta WHERE key = 'origin_requests'").fetchone()
            current = int(json.loads(found[0])) if found is not None else 0
            updated = current + count
            require(updated <= max_origin_requests, "prime_health_services_directory_request_budget_exceeded")
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES('origin_requests', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (canonical_json(updated),),
            )
            return updated

    def add_origin_requests(self, delta: int) -> int:
        """Increment and return the persisted upstream origin request counter."""
        with self.transaction():
            found = self.connection.execute("SELECT value FROM meta WHERE key = 'origin_requests'").fetchone()
            current = int(json.loads(found[0])) if found is not None else 0
            updated = current + int(delta)
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES('origin_requests', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (canonical_json(updated),),
            )
            return updated

    def circle_count(self) -> int:
        """Return total circles currently registered in the checkpoint table."""
        found = self.connection.execute("SELECT COUNT(*) FROM circles").fetchone()
        return int(found[0]) if found else 0

    def init_circles_if_empty(self, circles: Sequence[PrimeHealthSearchCircle]) -> None:
        """Seed initial covering circles only when starting a fresh capture."""
        now_iso = _utc_now()
        tuples = [_circle_insert_tuple(circle, now_iso) for circle in circles]
        with self.transaction():
            if self.circle_count() > 0:
                return
            self.connection.executemany(
                """
                INSERT OR IGNORE INTO circles(
                    circle_id, network_slug, center_zip, center_city, center_state,
                    center_lat, center_lon, radius_miles, cover_radius_miles,
                    member_zips_json, member_zip_count, status, parent_circle_id,
                    result_count, response_sha256, updated_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                tuples,
            )

    def has_pending_circles(self) -> bool:
        """Return whether at least one circle remains pending."""
        found = self.connection.execute("SELECT 1 FROM circles WHERE status = 'pending' LIMIT 1").fetchone()
        return found is not None

    def pending_circles(self, limit: int | None = None) -> list[PrimeHealthSearchCircle]:
        """Return pending circles in deterministic network and radius order, optionally bounded by limit."""
        sql = """
            SELECT circle_id, network_slug, center_zip, center_city, center_state,
                   center_lat, center_lon, radius_miles, cover_radius_miles,
                   member_zips_json, parent_circle_id
            FROM circles
            WHERE status = 'pending'
            ORDER BY network_slug ASC, radius_miles DESC, member_zip_count DESC, circle_id ASC
        """
        if limit is not None:
            require(type(limit) is int and limit >= 0, "prime_health_services_directory_limit_invalid")
            if limit == 0:
                return []
            cursor = self.connection.execute(f"{sql} LIMIT ?", (limit,))
        else:
            cursor = self.connection.execute(sql)
        return [_decode_circle(columns) for columns in cursor.fetchall()]

    def record_circle_completed(
        self,
        circle_id: str,
        network_slug: str,
        entries: Sequence[PrimeHealthProviderEntry],
        *,
        response_sha256: str,
    ) -> None:
        """Atomically persist deduplicated providers, network memberships, and circle completion."""
        membership_tuples = [(int(entry.location_id), network_slug) for entry in entries]
        specialty_tuples = [
            (int(entry.location_id), entry.specialization or entry.type_classification)
            for entry in entries
            if (entry.specialization or entry.type_classification)
        ]
        now_iso = _utc_now()
        with self.transaction():
            if entries:
                valid_npis_by_location = _merge_valid_npis_by_location(self.connection, entries)
                provider_tuples = [
                    _provider_insert_tuple(entry, valid_npis_by_location[int(entry.location_id)]) for entry in entries
                ]
                self.connection.executemany(_UPSERT_PROVIDER_SQL, provider_tuples)
                self.connection.executemany(
                    "INSERT OR IGNORE INTO provider_networks(location_id, network_slug) VALUES(?, ?)",
                    membership_tuples,
                )
            if specialty_tuples:
                self.connection.executemany(
                    "INSERT OR IGNORE INTO provider_specialties(location_id, specialty) VALUES(?, ?)",
                    specialty_tuples,
                )
            self.connection.execute(
                """
                UPDATE circles
                SET status = 'completed',
                    result_count = ?,
                    response_sha256 = ?,
                    updated_at = ?
                WHERE circle_id = ?
                """,
                (len(entries), response_sha256, now_iso, circle_id),
            )

    def record_circle_subdivided(
        self,
        parent_circle_id: str,
        child_circles: Sequence[PrimeHealthSearchCircle],
    ) -> None:
        """Atomically mark an oversized circle subdivided and enqueue its smaller child circles."""
        require(bool(child_circles), "prime_health_services_directory_subdivision_empty")
        now_iso = _utc_now()
        child_tuples = [_circle_insert_tuple(circle, now_iso) for circle in child_circles]
        with self.transaction():
            self.connection.execute(
                "UPDATE circles SET status = 'subdivided', updated_at = ? WHERE circle_id = ?",
                (now_iso, parent_circle_id),
            )
            self.connection.executemany(
                """
                INSERT OR IGNORE INTO circles(
                    circle_id, network_slug, center_zip, center_city, center_state,
                    center_lat, center_lon, radius_miles, cover_radius_miles,
                    member_zips_json, member_zip_count, status, parent_circle_id,
                    result_count, response_sha256, updated_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                child_tuples,
            )

    def coverage_summary(self, *, expected_networks: Sequence[str] | None = None) -> dict[str, Any]:
        """Compute exact circle completion, covered ZIP counts, and distinct location counts per network."""
        slugs = (
            tuple(expected_networks) if expected_networks is not None else tuple(spec.slug for spec in NETWORK_SPECS)
        )
        circles_by_network: dict[str, dict[str, int]] = {
            slug: {"completed": 0, "subdivided": 0, "pending": 0, "covered_zips": 0} for slug in slugs
        }
        status_cursor = self.connection.execute(
            """
            SELECT network_slug, status, COUNT(*), COALESCE(SUM(member_zip_count), 0)
            FROM circles
            GROUP BY network_slug, status
            """
        )
        for slug, status, circle_total, zip_total in status_cursor.fetchall():
            bucket_by_key = circles_by_network.setdefault(
                slug, {"completed": 0, "subdivided": 0, "pending": 0, "covered_zips": 0}
            )
            if status in ("completed", "subdivided", "pending"):
                bucket_by_key[status] = int(circle_total)
            if status == "completed":
                bucket_by_key["covered_zips"] = int(zip_total)

        locations_by_network: dict[str, int] = dict.fromkeys(slugs, 0)
        net_cursor = self.connection.execute(
            "SELECT network_slug, COUNT(*) FROM provider_networks GROUP BY network_slug"
        )
        for slug, loc_count in net_cursor.fetchall():
            locations_by_network[slug] = int(loc_count)

        distinct_locations = int(self.connection.execute("SELECT COUNT(*) FROM providers").fetchone()[0])
        completed_total = sum(bucket["completed"] for bucket in circles_by_network.values())
        subdivided_total = sum(bucket["subdivided"] for bucket in circles_by_network.values())
        pending_total = sum(bucket["pending"] for bucket in circles_by_network.values())
        is_all_networks_completed = pending_total == 0 and all(
            circles_by_network[slug]["completed"] > 0 for slug in slugs
        )
        return {
            "completed_circles": completed_total,
            "subdivided_circles": subdivided_total,
            "pending_circles": pending_total,
            "distinct_locations": distinct_locations,
            "circles_by_network": circles_by_network,
            "locations_by_network": locations_by_network,
            "is_complete": is_all_networks_completed,
        }

    def iter_provider_records(self) -> Iterator[tuple[dict[str, Any], tuple[str, ...]]]:
        """Stream deduplicated provider rows paired with their sorted participating network slugs."""
        cursor = self.connection.execute(
            """
            SELECT
                p.location_id, p.provider_type, p.facility_name, p.groups_json,
                p.tax_ids_json, p.npis_json, p.address1, p.address2, p.city,
                p.state, p.postal_code, p.county, p.phone, p.fax,
                p.latitude, p.longitude, p.taxonomy_type, p.type_classification,
                p.specialization, p.is_preferred,
                (
                    SELECT GROUP_CONCAT(pn.network_slug, ',')
                    FROM provider_networks pn
                    WHERE pn.location_id = p.location_id
                ),
                (
                    SELECT GROUP_CONCAT(ps.specialty, char(31))
                    FROM provider_specialties ps
                    WHERE ps.location_id = p.location_id
                )
            FROM providers p
            ORDER BY p.location_id ASC
            """
        )
        for columns in cursor:
            raw_slugs = columns[20] or ""
            network_slugs = tuple(sorted({slug for slug in raw_slugs.split(",") if slug}))
            if not network_slugs:
                continue
            raw_specs = columns[21] or ""
            specialties = tuple(sorted({spec for spec in raw_specs.split("\x1f") if spec}))
            yield _decode_provider(columns[:20], specialties), network_slugs


class PrimeHealthCaptureStore:
    """Source-wide acquisition lock, SQLite path management, and completion manifest verification."""

    def __init__(self, root: Path | str, root_run_id: str, *, is_require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "prime_health_services_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise PrimeHealthServicesDirectoryError("prime_health_services_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.sqlite_path = self.path / "capture.sqlite"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._is_require_retained = is_require_retained

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "prime_health_services_directory_capture_active")
        try:
            if self._is_require_retained:
                has_retained = self.complete_path.is_file() or self.sqlite_path.is_file()
                require(has_retained, "prime_health_services_directory_retained_capture_required")
            _directory(self.path)
        except Exception:
            self._lock.release()
            raise

    def release_lock(self) -> None:
        """Release the source-wide acquisition lock."""
        self._lock.release()

    def open_db(self, plan_identity: str) -> PrimeHealthCaptureDB:
        """Open or initialize the WAL SQLite capture database for this run."""
        _directory(self.path)
        has_existing = self.sqlite_path.is_file() and self.sqlite_path.stat().st_size > 0
        connection = sqlite3.connect(str(self.sqlite_path), isolation_level=None)
        try:
            is_fresh = not has_existing or not is_initialized_capture(connection)
            return PrimeHealthCaptureDB(connection, plan_identity, is_fresh=is_fresh)
        except Exception:
            connection.close()
            raise

    def load_complete(self) -> dict[str, Any] | None:
        """Load and verify a completed normalized manifest if present on retry."""
        if not self.complete_path.is_file():
            return None
        manifest_by_field = strict_json(self.complete_path.read_text(encoding="utf-8"))
        require(
            type(manifest_by_field) is dict
            and manifest_by_field.get("adapter_id") == ADAPTER_ID
            and manifest_by_field.get("source_id") == SOURCE_ID
            and manifest_by_field.get("root_run_id") == self.root_run_id
            and manifest_by_field.get("capture_id") == self.capture_id
            and manifest_by_field.get("normalized_output_only") is True,
            "prime_health_services_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "prime_health_services_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            meta_by_field = outputs_by_family[family]
            require(
                type(meta_by_field) is dict
                and type(meta_by_field.get("sha256")) is str
                and _SHA256_RE.fullmatch(meta_by_field["sha256"]) is not None
                and (self.normalized_dir / f"{family}.ndjson.gz").is_file(),
                "prime_health_services_directory_normalized_output_missing",
            )
        return manifest_by_field

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        atomic_write_bytes(
            self.complete_path,
            (canonical_json(manifest_by_field) + "\n").encode("utf-8"),
        )
