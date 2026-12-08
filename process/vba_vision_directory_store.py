# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite capture store for VBA Vision windows, providers, NPIs, and M5 blocks."""

from __future__ import annotations

import json
import sqlite3
import zlib
from datetime import UTC, datetime

from process.vba_vision_directory_contract import RESOURCE_TYPES, require
from process.vsp_directory_contract import canonical_json

_RESOURCE_BLOCK_SIZE = 500
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "search_windows",
        "unknown_origins",
        "provider_entries",
        "off_plan_checks",
        "npi_resolutions",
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
    CREATE TABLE search_windows (
        zip_code TEXT NOT NULL,
        radius_miles INTEGER NOT NULL,
        is_capped INTEGER NOT NULL,
        entry_count INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL,
        PRIMARY KEY (zip_code, radius_miles)
    )
    """,
    """
    CREATE TABLE unknown_origins (
        zip_code TEXT PRIMARY KEY,
        liveness_sha256 TEXT NOT NULL,
        checked_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE provider_entries (
        entry_key TEXT PRIMARY KEY,
        office_key TEXT NOT NULL,
        is_clinician INTEGER NOT NULL,
        is_retail_marker INTEGER NOT NULL,
        raw_name TEXT NOT NULL,
        display_name TEXT NOT NULL,
        degree TEXT NOT NULL,
        street TEXT NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        zip5 TEXT NOT NULL,
        postal_code TEXT NOT NULL,
        phone TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE off_plan_checks (
        zip_code TEXT PRIMARY KEY,
        radius_miles INTEGER NOT NULL,
        returned_entries INTEGER NOT NULL,
        missing_keys_json TEXT NOT NULL,
        is_unknown_origin INTEGER NOT NULL,
        checked_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE npi_resolutions (
        entry_key TEXT PRIMARY KEY,
        npi TEXT,
        tier TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE resource_blocks (
        block_index INTEGER PRIMARY KEY,
        resource_count INTEGER NOT NULL,
        payload_zlib BLOB NOT NULL
    )
    """,
)


def _configure_connection(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=MEMORY")


def _utc_now():
    return datetime.now(UTC).isoformat()


def is_initialized_capture(connection):
    """Report whether an existing SQLite database contains the full VBA capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "vba_vision_capture_schema_invalid")
    return True


def _upsert_entries(connection, entries):
    params = [
        (
            entry.entry_key,
            entry.office_key,
            1 if entry.is_clinician else 0,
            1 if entry.is_retail_marker else 0,
            entry.raw_name,
            entry.display_name,
            entry.degree,
            entry.street,
            entry.city,
            entry.state,
            entry.zip5,
            entry.postal_code,
            entry.phone,
        )
        for entry in entries
    ]
    connection.executemany(
        """
        INSERT OR IGNORE INTO provider_entries (
            entry_key, office_key, is_clinician, is_retail_marker,
            raw_name, display_name, degree, street, city, state,
            zip5, postal_code, phone
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        params,
    )


class VbaVisionCapture:
    """Persist VBA Vision cover progress, raw HTML evidence, NPIs, and staged M5 blocks."""

    def __init__(self, connection, plan_identity, max_origin_requests, *, is_fresh):
        self.connection = connection
        _configure_connection(connection)
        if is_fresh:
            with connection:
                for statement in _SCHEMA_STATEMENTS:
                    connection.execute(statement)
                self._set_meta("plan_identity", plan_identity)
                self._set_meta("max_origin_requests", max_origin_requests)
                self._set_meta("created_at", _utc_now())
        else:
            require(self.get_meta("plan_identity") == plan_identity, "vba_vision_plan_identity_changed")

    def _set_meta(self, key, value):
        self.connection.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
            (key, canonical_json(value)),
        )

    def get_meta(self, key):
        """Return one JSON-decoded metadata value, or None if absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return json.loads(found[0]) if found is not None else None

    def set_meta(self, key, value):
        """Atomically persist one JSON-encoded metadata key."""
        with self.connection:
            self._set_meta(key, value)

    def record_window(self, zip_code, radius_miles, *, is_capped, entries, raw_bytes, sha256):
        """Persist one fetched window and all parsed entries in a single transaction."""
        compressed = zlib.compress(raw_bytes, level=6)
        with self.connection:
            self.connection.execute(
                """
                INSERT OR REPLACE INTO search_windows (
                    zip_code, radius_miles, is_capped, entry_count, sha256, body_zlib, fetched_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (zip_code, radius_miles, 1 if is_capped else 0, len(entries), sha256, compressed, _utc_now()),
            )
            if not is_capped and entries:
                _upsert_entries(self.connection, entries)

    def record_unknown_origin(self, zip_code, liveness_sha256):
        """Record one origin ZIP proven absent from VBA's internal ZIP table."""
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO unknown_origins (zip_code, liveness_sha256, checked_at) VALUES (?, ?, ?)",
                (zip_code, liveness_sha256, _utc_now()),
            )

    def iter_completed_windows(self):
        """Yield (zip_code, radius_miles, is_capped) for all already-fetched windows in replay order."""
        cursor = self.connection.execute(
            "SELECT zip_code, radius_miles, is_capped FROM search_windows ORDER BY rowid ASC"
        )
        for zip_code, radius_miles, is_capped in cursor.fetchall():
            yield zip_code, int(radius_miles), bool(is_capped)

    def unknown_origin_zips(self):
        """Return the set of ZIP codes previously proven unknown to VBA."""
        return {found[0] for found in self.connection.execute("SELECT zip_code FROM unknown_origins").fetchall()}

    def known_entry_keys(self):
        """Return the set of all distinct captured provider/retail entry keys."""
        return {found[0] for found in self.connection.execute("SELECT entry_key FROM provider_entries").fetchall()}

    def iter_provider_entries(self):
        """Yield all distinct captured provider/retail entries in deterministic order."""
        cursor = self.connection.execute(
            """
            SELECT entry_key, office_key, is_clinician, is_retail_marker,
                   raw_name, display_name, degree, street, city, state,
                   zip5, postal_code, phone
            FROM provider_entries
            ORDER BY office_key ASC, is_clinician ASC, entry_key ASC
            """
        )
        for rec in cursor.fetchall():
            yield {
                "entry_key": rec[0],
                "office_key": rec[1],
                "is_clinician": bool(rec[2]),
                "is_retail_marker": bool(rec[3]),
                "raw_name": rec[4],
                "display_name": rec[5],
                "degree": rec[6],
                "street": rec[7],
                "city": rec[8],
                "state": rec[9],
                "zip5": rec[10],
                "postal_code": rec[11],
                "phone": rec[12],
            }

    def record_off_plan_check(self, zip_code, radius_miles, returned_entries, missing_keys, *, is_unknown_origin=False):
        """Persist one off-plan verification result."""
        with self.connection:
            self.connection.execute(
                """
                INSERT OR REPLACE INTO off_plan_checks (
                    zip_code, radius_miles, returned_entries, missing_keys_json, is_unknown_origin, checked_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    zip_code,
                    radius_miles,
                    int(returned_entries),
                    canonical_json(list(missing_keys)),
                    1 if is_unknown_origin else 0,
                    _utc_now(),
                ),
            )

    def completed_off_plan_zips(self):
        """Return the set of ZCTAs already verified off-plan."""
        return {found[0] for found in self.connection.execute("SELECT zip_code FROM off_plan_checks").fetchall()}

    def off_plan_summary(self):
        """Aggregate off-plan completeness verification counters."""
        checked = 0
        unknown = 0
        returned = 0
        missing = 0
        for rec in self.connection.execute(
            "SELECT returned_entries, missing_keys_json, is_unknown_origin FROM off_plan_checks"
        ).fetchall():
            checked += 1
            returned += int(rec[0])
            missing += len(json.loads(rec[1]))
            if rec[2]:
                unknown += 1
        return {
            "checked_zips": checked,
            "unknown_zips": unknown,
            "returned_entries": returned,
            "missing_entry_count": missing,
        }

    def has_npi_resolutions(self):
        """Report whether Stage 2 NPPES clinician resolution has completed."""
        return bool(self.get_meta("npi_resolution_completed"))

    def store_npi_resolutions(self, resolved_triples):
        """Atomically persist all deterministic clinician NPI resolutions."""
        with self.connection:
            self.connection.execute("DELETE FROM npi_resolutions")
            self.connection.executemany(
                "INSERT INTO npi_resolutions (entry_key, npi, tier) VALUES (?, ?, ?)",
                resolved_triples,
            )
            self._set_meta("npi_resolution_completed", True)

    def npi_resolutions_by_key(self):
        """Return {entry_key: (npi, tier)} for all staged NPI resolutions."""
        return {
            rec[0]: (rec[1], rec[2])
            for rec in self.connection.execute("SELECT entry_key, npi, tier FROM npi_resolutions").fetchall()
        }

    def has_resource_blocks(self):
        """Report whether normalized M5 resource blocks are staged."""
        return bool(self.get_meta("normalization_completed"))

    def store_resource_blocks(self, resource_iter, *, telemetry_builder):
        """Atomically write compressed Plan-Net M5 resource blocks and telemetry."""
        counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
        blocks = []
        buffered_resources = []
        for resource in resource_iter:
            family = resource["resourceType"]
            require(family in counts_by_family, "vba_vision_resource_family_invalid")
            counts_by_family[family] += 1
            buffered_resources.append(resource)
            if len(buffered_resources) >= _RESOURCE_BLOCK_SIZE:
                encoded = canonical_json(buffered_resources).encode("utf-8")
                blocks.append((len(blocks), len(buffered_resources), zlib.compress(encoded, level=6)))
                buffered_resources = []
        if buffered_resources:
            encoded = canonical_json(buffered_resources).encode("utf-8")
            blocks.append((len(blocks), len(buffered_resources), zlib.compress(encoded, level=6)))
        telemetry_by_field = telemetry_builder(counts_by_family)
        with self.connection:
            self.connection.execute("DELETE FROM resource_blocks")
            self.connection.executemany(
                "INSERT INTO resource_blocks (block_index, resource_count, payload_zlib) VALUES (?, ?, ?)",
                blocks,
            )
            self._set_meta("resource_counts", counts_by_family)
            self._set_meta("normalization_telemetry", telemetry_by_field)
            self._set_meta("normalization_completed", True)
        return counts_by_family

    def iter_resources(self):
        """Stream staged Plan-Net M5 resources block-by-block in deterministic order."""
        require(self.has_resource_blocks(), "vba_vision_resources_not_staged")
        cursor = self.connection.execute("SELECT payload_zlib FROM resource_blocks ORDER BY block_index ASC")
        while batch := cursor.fetchmany(4):
            for (payload_zlib,) in batch:
                for resource in json.loads(zlib.decompress(payload_zlib).decode("utf-8")):
                    yield resource

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return compact capture and resolution summary for proof and progress reporting."""
        win_row = self.connection.execute(
            "SELECT COUNT(*), SUM(CASE WHEN is_capped = 1 THEN 1 ELSE 0 END) FROM search_windows"
        ).fetchone()
        unknown_count = self.connection.execute("SELECT COUNT(*) FROM unknown_origins").fetchone()[0]
        entry_counts = self.connection.execute(
            "SELECT COUNT(*), SUM(is_clinician), SUM(CASE WHEN is_clinician = 0 THEN 1 ELSE 0 END) FROM provider_entries"
        ).fetchone()
        tiers_by_name = {
            rec[0]: int(rec[1])
            for rec in self.connection.execute("SELECT tier, COUNT(*) FROM npi_resolutions GROUP BY tier").fetchall()
        }
        stored_counts = self.get_meta("resource_counts") or dict.fromkeys(resource_types, 0)
        return {
            "windows_fetched": int(win_row[0] or 0),
            "windows_capped": int(win_row[1] or 0),
            "unknown_origins": int(unknown_count or 0),
            "captured_entries": int(entry_counts[0] or 0),
            "captured_clinician_entries": int(entry_counts[1] or 0),
            "captured_retail_entries": int(entry_counts[2] or 0),
            "npi_resolution_by_tier": tiers_by_name,
            "resource_counts": {family: int(stored_counts.get(family, 0)) for family in resource_types},
        }
