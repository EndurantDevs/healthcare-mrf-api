# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite capture store for Unum First Look Vision windows, details, and staged M5 resources."""

from __future__ import annotations

import json
import sqlite3
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime

from process.importers.provider_directory.unum_vision.contract import RESOURCE_TYPES, require
from process.vsp_directory_contract import canonical_json


@dataclass(frozen=True)
class MemberWindowRecord:
    """Validated getMember window bundle persisted atomically to SQLite."""

    window_key: str
    zip_code: str
    latitude: float
    longitude: float
    entries: tuple
    certified_radius_m: float
    is_uncapped: bool
    raw_bytes: bytes
    sha256: str


_RESOURCE_BLOCK_SIZE = 500
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "member_windows",
        "offices",
        "office_providers",
        "provider_details",
        "off_plan_checks",
        "resource_blocks",
    }
)
_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE member_windows (
        window_key TEXT PRIMARY KEY,
        zip_code TEXT NOT NULL,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        row_count INTEGER NOT NULL,
        max_distance_m REAL,
        certified_radius_m REAL NOT NULL,
        is_uncapped INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE offices (
        practice_office_id TEXT PRIMARY KEY,
        practice_office_name TEXT NOT NULL,
        address1 TEXT NOT NULL,
        address2 TEXT NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        zip TEXT NOT NULL,
        phone TEXT NOT NULL,
        latitude REAL,
        longitude REAL,
        services_json TEXT NOT NULL,
        designations_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE office_providers (
        practice_office_id TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        display_name TEXT NOT NULL,
        PRIMARY KEY (practice_office_id, provider_id)
    )
    """,
    """
    CREATE TABLE provider_details (
        practice_office_id TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        status TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        detail_json TEXT,
        fetched_at TEXT NOT NULL,
        PRIMARY KEY (practice_office_id, provider_id)
    )
    """,
    """
    CREATE TABLE off_plan_checks (
        zip_code TEXT PRIMARY KEY,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        returned_offices INTEGER NOT NULL,
        checked_inside_offices INTEGER NOT NULL,
        missing_office_ids_json TEXT NOT NULL,
        checked_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE resource_blocks (
        block_index INTEGER PRIMARY KEY,
        resource_count INTEGER NOT NULL,
        payload_zlib BLOB NOT NULL
    )
    """,
    "CREATE INDEX idx_office_providers_provider ON office_providers (provider_id)",
)


def _configure_connection(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=MEMORY")


def is_initialized_capture(connection):
    """Report whether an existing SQLite file already contains the full capture schema."""
    found_tables = {
        entry[0] for entry in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "unum_vision_capture_schema_invalid")
    return True


def _utc_now():
    return datetime.now(UTC).isoformat()


def _merge_text_list(existing_json, incoming_text):
    values_set = set(json.loads(existing_json)) if existing_json else set()
    if incoming_text and incoming_text.casefold() != "none":
        values_set.add(incoming_text)
    return canonical_json(sorted(values_set))


def _prefer_text(existing_text, incoming_text):
    return existing_text if existing_text else incoming_text


def _prefer_coord(existing_coord, incoming_coord):
    return existing_coord if existing_coord is not None else incoming_coord


class UnumVisionCapture:
    """Persist resumable getMember windows, merged office/provider rosters, details, and staged M5 blocks."""

    def __init__(self, connection, scope_identity, max_origin_requests, *, is_fresh):
        self.connection = connection
        self.max_origin_requests = max_origin_requests
        _configure_connection(connection)
        if is_fresh:
            self._initialize_schema_atomically(scope_identity)
        else:
            stored_scope = self.get_meta("scope")
            require(stored_scope == scope_identity, "unum_vision_capture_scope_mismatch")

    def _initialize_schema_atomically(self, scope_identity):
        self.connection.execute("BEGIN IMMEDIATE")
        try:
            for statement in _SCHEMA_STATEMENTS:
                self.connection.execute(statement)
            self.connection.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)", ("scope", canonical_json(scope_identity))
            )
            self.connection.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?)", ("created_at", canonical_json(_utc_now()))
            )
            self.connection.commit()
        except BaseException:
            self.connection.rollback()
            raise

    def get_meta(self, key):
        """Read one JSON-encoded metadata key."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        if found is None:
            return None
        return json.loads(found[0])

    def set_meta(self, key, metadata_val):
        """Upsert one JSON-encoded metadata key immediately."""
        self.connection.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, canonical_json(metadata_val)),
        )
        self.connection.commit()

    def iter_completed_windows(self):
        """Yield previously fetched getMember windows in insertion order so retries replay subdivisions cleanly."""
        cursor = self.connection.execute(
            "SELECT window_key, zip_code, latitude, longitude, row_count, max_distance_m, "
            "certified_radius_m, is_uncapped FROM member_windows ORDER BY rowid"
        )
        for found in cursor:
            yield {
                "window_key": found[0],
                "zip_code": found[1],
                "latitude": float(found[2]),
                "longitude": float(found[3]),
                "row_count": int(found[4]),
                "max_distance_m": float(found[5]) if found[5] is not None else None,
                "certified_radius_m": float(found[6]),
                "is_uncapped": bool(found[7]),
            }

    def has_window(self, window_key):
        """Check whether a getMember window has already been persisted."""
        found = self.connection.execute("SELECT 1 FROM member_windows WHERE window_key = ?", (window_key,)).fetchone()
        return found is not None

    def record_member_window(self, window_record):
        """Persist one validated getMember window and merge all offices and clinician memberships."""
        entries = window_record.entries
        max_dist = max((entry["distance_m"] for entry in entries), default=None)
        compressed = zlib.compress(window_record.raw_bytes, level=6)
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO member_windows "
                "(window_key, zip_code, latitude, longitude, row_count, max_distance_m, "
                "certified_radius_m, is_uncapped, sha256, body_zlib, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    window_record.window_key,
                    window_record.zip_code,
                    window_record.latitude,
                    window_record.longitude,
                    len(entries),
                    max_dist,
                    window_record.certified_radius_m,
                    int(window_record.is_uncapped),
                    window_record.sha256,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )
            for entry in entries:
                self._merge_office_entry(entry)

    def _merge_office_entry(self, entry):
        office_id = entry["practice_office_id"]
        existing = self.connection.execute(
            "SELECT practice_office_name, address1, address2, city, state, zip, phone, "
            "latitude, longitude, services_json, designations_json FROM offices WHERE practice_office_id = ?",
            (office_id,),
        ).fetchone()
        if existing is None:
            services_json = _merge_text_list("[]", entry["service"])
            desigs_json = _merge_text_list("[]", entry["designation"])
            self.connection.execute(
                "INSERT INTO offices (practice_office_id, practice_office_name, address1, address2, "
                "city, state, zip, phone, latitude, longitude, services_json, designations_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    office_id,
                    entry["practice_office_name"],
                    entry["address1"],
                    entry["address2"],
                    entry["city"],
                    entry["state"],
                    entry["zip"],
                    entry["phone"],
                    entry["latitude"],
                    entry["longitude"],
                    services_json,
                    desigs_json,
                ),
            )
        else:
            self.connection.execute(
                "UPDATE offices SET practice_office_name = ?, address1 = ?, address2 = ?, city = ?, "
                "state = ?, zip = ?, phone = ?, latitude = ?, longitude = ?, services_json = ?, "
                "designations_json = ? WHERE practice_office_id = ?",
                (
                    _prefer_text(existing[0], entry["practice_office_name"]),
                    _prefer_text(existing[1], entry["address1"]),
                    _prefer_text(existing[2], entry["address2"]),
                    _prefer_text(existing[3], entry["city"]),
                    _prefer_text(existing[4], entry["state"]),
                    _prefer_text(existing[5], entry["zip"]),
                    _prefer_text(existing[6], entry["phone"]),
                    _prefer_coord(existing[7], entry["latitude"]),
                    _prefer_coord(existing[8], entry["longitude"]),
                    _merge_text_list(existing[9], entry["service"]),
                    _merge_text_list(existing[10], entry["designation"]),
                    office_id,
                ),
            )
        for provider_id, display_name in entry["providers"]:
            self.connection.execute(
                "INSERT INTO office_providers (practice_office_id, provider_id, display_name) "
                "VALUES (?, ?, ?) ON CONFLICT(practice_office_id, provider_id) DO NOTHING",
                (office_id, provider_id, display_name),
            )

    def known_office_ids(self):
        """Return the set of all captured practice_office_id strings."""
        return {entry[0] for entry in self.connection.execute("SELECT practice_office_id FROM offices").fetchall()}

    def known_provider_pairs(self):
        """Return the set of all captured (practice_office_id, provider_id) pairs."""
        return {
            (entry[0], entry[1])
            for entry in self.connection.execute(
                "SELECT practice_office_id, provider_id FROM office_providers"
            ).fetchall()
        }

    def pending_detail_pairs(self):
        """Return sorted (practice_office_id, provider_id) pairs still awaiting getProviderInfo."""
        return [
            (entry[0], entry[1])
            for entry in self.connection.execute(
                "SELECT op.practice_office_id, op.provider_id "
                "FROM office_providers op "
                "LEFT JOIN provider_details pd "
                "  ON pd.practice_office_id = op.practice_office_id "
                " AND pd.provider_id = op.provider_id "
                "WHERE pd.provider_id IS NULL "
                "ORDER BY op.practice_office_id, op.provider_id"
            ).fetchall()
        ]

    def record_provider_details_batch(self, detail_records):
        """Persist a batch of (office_id, provider_id, detail_or_none, sha256) rows in one transaction."""
        if not detail_records:
            return
        timestamp = _utc_now()
        batch_params = [
            (
                office_id,
                provider_id,
                "ok" if detail_by_field is not None else "empty",
                sha256,
                canonical_json(detail_by_field) if detail_by_field is not None else None,
                timestamp,
            )
            for office_id, provider_id, detail_by_field, sha256 in detail_records
        ]
        with self.connection:
            self.connection.executemany(
                "INSERT OR REPLACE INTO provider_details "
                "(practice_office_id, provider_id, status, sha256, detail_json, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                batch_params,
            )

    def record_off_plan_check(self, zip_code, latitude, longitude, returned_offices, checked_inside, missing_ids):
        """Persist one off-plan verification probe result."""
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO off_plan_checks "
                "(zip_code, latitude, longitude, returned_offices, checked_inside_offices, "
                "missing_office_ids_json, checked_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    zip_code,
                    latitude,
                    longitude,
                    returned_offices,
                    checked_inside,
                    canonical_json(sorted(missing_ids)),
                    _utc_now(),
                ),
            )

    def completed_off_plan_zips(self):
        """Return ZIP codes whose off-plan verification check has already completed."""
        return {entry[0] for entry in self.connection.execute("SELECT zip_code FROM off_plan_checks").fetchall()}

    def off_plan_summary(self):
        """Summarize completed off-plan verification checks."""
        rows_found = self.connection.execute(
            "SELECT zip_code, returned_offices, checked_inside_offices, missing_office_ids_json "
            "FROM off_plan_checks ORDER BY zip_code"
        ).fetchall()
        missing_by_zip = {}
        total_checked = 0
        for zip_code, _returned, checked_inside, missing_json in rows_found:
            total_checked += int(checked_inside)
            missing_list = json.loads(missing_json)
            if missing_list:
                missing_by_zip[zip_code] = missing_list
        return {
            "checked_zips": len(rows_found),
            "checked_inside_offices": total_checked,
            "missing_office_count": sum(len(ids) for ids in missing_by_zip.values()),
            "missing_by_zip": missing_by_zip,
        }

    def iter_offices(self):
        """Yield all captured offices ordered deterministically by practice_office_id."""
        cursor = self.connection.execute(
            "SELECT practice_office_id, practice_office_name, address1, address2, city, state, "
            "zip, phone, latitude, longitude, services_json, designations_json "
            "FROM offices ORDER BY practice_office_id"
        )
        for found in cursor:
            yield {
                "practice_office_id": found[0],
                "practice_office_name": found[1],
                "address1": found[2],
                "address2": found[3],
                "city": found[4],
                "state": found[5],
                "zip": found[6],
                "phone": found[7],
                "latitude": float(found[8]) if found[8] is not None else None,
                "longitude": float(found[9]) if found[9] is not None else None,
                "services": tuple(json.loads(found[10])),
                "designations": tuple(json.loads(found[11])),
            }

    def iter_office_provider_details(self):
        """Yield joined (office_id, provider_id, display_name, detail_by_field_or_none) deterministically."""
        cursor = self.connection.execute(
            "SELECT op.practice_office_id, op.provider_id, op.display_name, pd.detail_json "
            "FROM office_providers op "
            "LEFT JOIN provider_details pd "
            "  ON pd.practice_office_id = op.practice_office_id "
            " AND pd.provider_id = op.provider_id "
            "ORDER BY op.practice_office_id, op.provider_id"
        )
        for office_id, provider_id, display_name, detail_json in cursor:
            detail_by_field = json.loads(detail_json) if detail_json else None
            yield office_id, provider_id, display_name, detail_by_field

    def detail_counts(self):
        """Return total, fetched ok, and empty provider detail counts."""
        total_pairs = int(self.connection.execute("SELECT COUNT(*) FROM office_providers").fetchone()[0])
        ok_count = int(
            self.connection.execute("SELECT COUNT(*) FROM provider_details WHERE status = 'ok'").fetchone()[0]
        )
        empty_count = int(
            self.connection.execute("SELECT COUNT(*) FROM provider_details WHERE status = 'empty'").fetchone()[0]
        )
        return {"total_pairs": total_pairs, "fetched_ok": ok_count, "fetched_empty": empty_count}

    def has_resource_blocks(self):
        """Check whether normalized M5 resource blocks, counts, and telemetry have all been staged."""
        return (
            self.connection.execute("SELECT COUNT(*) FROM resource_blocks").fetchone()[0] > 0
            and self.get_meta("resource_counts") is not None
            and self.get_meta("normalization_telemetry") is not None
        )

    def store_resource_blocks(self, resources, *, telemetry_builder=None):
        """Persist sorted M5 resources, counts, and optional telemetry atomically in one transaction."""
        counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
        pending_lines = []
        block_rows = []
        block_index = 0
        previous_key = None
        for resource_by_field in resources:
            family = resource_by_field.get("resourceType")
            identifier = resource_by_field.get("id")
            require(
                family in counts_by_family and isinstance(identifier, str) and bool(identifier),
                "unum_vision_resource_invalid",
            )
            current_key = (family, identifier)
            require(previous_key is None or current_key > previous_key, "unum_vision_resource_order_invalid")
            previous_key = current_key
            counts_by_family[family] += 1
            pending_lines.append(canonical_json(resource_by_field))
            if len(pending_lines) >= _RESOURCE_BLOCK_SIZE:
                blob = zlib.compress("\n".join(pending_lines).encode("utf-8"), level=6)
                block_rows.append((block_index, len(pending_lines), sqlite3.Binary(blob)))
                block_index += 1
                pending_lines.clear()
        if pending_lines:
            blob = zlib.compress("\n".join(pending_lines).encode("utf-8"), level=6)
            block_rows.append((block_index, len(pending_lines), sqlite3.Binary(blob)))
        telemetry_by_field = telemetry_builder(counts_by_family) if telemetry_builder is not None else None
        with self.connection:
            self.connection.execute("DELETE FROM resource_blocks")
            self.connection.executemany(
                "INSERT INTO resource_blocks (block_index, resource_count, payload_zlib) VALUES (?, ?, ?)",
                block_rows,
            )
            self.connection.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                ("resource_counts", canonical_json(counts_by_family)),
            )
            if telemetry_by_field is not None:
                self.connection.execute(
                    "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    ("normalization_telemetry", canonical_json(telemetry_by_field)),
                )
        return counts_by_family

    def iter_resources(self):
        """Stream all staged M5 FHIR resources in deterministic order."""
        cursor = self.connection.execute("SELECT payload_zlib FROM resource_blocks ORDER BY block_index")
        for (blob,) in cursor:
            raw_text = zlib.decompress(blob).decode("utf-8")
            for line in raw_text.splitlines():
                if line:
                    yield json.loads(line)

    def progress(self):
        """Return compact live capture counters for progress events."""
        windows_count = int(self.connection.execute("SELECT COUNT(*) FROM member_windows").fetchone()[0])
        offices_count = int(self.connection.execute("SELECT COUNT(*) FROM offices").fetchone()[0])
        details_by_status = self.detail_counts()
        return {
            "unum_vision_windows": windows_count,
            "unum_vision_offices": offices_count,
            "unum_vision_provider_pairs": details_by_status["total_pairs"],
            "unum_vision_details_ok": details_by_status["fetched_ok"],
            "unum_vision_details_empty": details_by_status["fetched_empty"],
        }

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return compact proof metrics without raw provider rows."""
        counts_by_family = self.get_meta("resource_counts") or dict.fromkeys(resource_types, 0)
        telemetry_by_field = self.get_meta("normalization_telemetry") or {}
        return {
            "resource_counts": {family: int(counts_by_family.get(family, 0)) for family in resource_types},
            "windows_fetched": int(self.connection.execute("SELECT COUNT(*) FROM member_windows").fetchone()[0]),
            "offices_captured": int(self.connection.execute("SELECT COUNT(*) FROM offices").fetchone()[0]),
            "detail_counts": self.detail_counts(),
            "off_plan_check": self.off_plan_summary(),
            **telemetry_by_field,
        }
