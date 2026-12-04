# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite capture store for Canopy Insurance Dental pages, boundary checks, NPIs, and M5 blocks."""

from __future__ import annotations

import json
import sqlite3
import zlib
from datetime import UTC, datetime

from process.canopy_dental_directory_contract import RESOURCE_TYPES, require
from process.vsp_directory_contract import canonical_json

_RESOURCE_BLOCK_SIZE = 500
_AIN_OFFSET = 10_000_000
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "global_pages",
        "boundary_searches",
        "provider_rows",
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
    CREATE TABLE global_pages (
        page_number INTEGER PRIMARY KEY,
        page_size INTEGER NOT NULL,
        total_pages INTEGER NOT NULL,
        total_records INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        first_name TEXT NOT NULL,
        last_name TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE boundary_searches (
        search_term TEXT NOT NULL,
        page_number INTEGER NOT NULL,
        total_pages INTEGER NOT NULL,
        total_records INTEGER NOT NULL,
        row_count INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL,
        PRIMARY KEY (search_term, page_number)
    )
    """,
    """
    CREATE TABLE provider_rows (
        provider_address_id TEXT PRIMARY KEY,
        provider_id TEXT NOT NULL,
        location_id INTEGER,
        provider_type INTEGER,
        raw_npi_code TEXT NOT NULL,
        publisher_npi TEXT NOT NULL,
        provider_name TEXT NOT NULL,
        specialty TEXT NOT NULL,
        practice_name TEXT NOT NULL,
        address_line1 TEXT NOT NULL,
        address_line2 TEXT NOT NULL,
        city TEXT NOT NULL,
        county TEXT NOT NULL,
        state TEXT NOT NULL,
        zip_code TEXT NOT NULL,
        phone TEXT NOT NULL,
        fax TEXT NOT NULL,
        latitude REAL,
        longitude REAL,
        network TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE off_plan_checks (
        zip_code TEXT PRIMARY KEY,
        returned_rows INTEGER NOT NULL,
        total_records INTEGER NOT NULL,
        missing_ids_json TEXT NOT NULL,
        checked_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE npi_resolutions (
        provider_address_id TEXT PRIMARY KEY,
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


def _page_id_counts(body_zlib):
    envelope_by_field = json.loads(zlib.decompress(body_zlib)).get("ProviderSearchResults") or {}
    counts_by_id = {}
    for raw_entry in envelope_by_field.get("Results") or ():
        address_id = str(raw_entry.get("ProviderAddressId") or "").strip()
        if address_id:
            counts_by_id[address_id] = counts_by_id.get(address_id, 0) + 1
    return counts_by_id


def _disjoint_global_extra_slots(page_counts):
    proven_slots = 0
    prev_page = None
    for page_num, seen_count in page_counts:
        if prev_page is None or page_num > prev_page + 1:
            proven_slots += seen_count
        else:
            proven_slots += max(0, seen_count - 1)
        prev_page = page_num
    return max(0, proven_slots - 1)


def is_initialized_capture(connection):
    """Report whether an existing SQLite database contains the full Canopy capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "canopy_dental_capture_schema_invalid")
    return True


def _upsert_provider_rows(connection, entries):
    params = [
        (
            entry["provider_address_id"],
            entry["provider_id"],
            entry["location_id"],
            entry["provider_type"],
            entry["raw_npi_code"],
            entry["publisher_npi"],
            entry["provider_name"],
            entry["specialty"],
            entry["practice_name"],
            entry["address_line1"],
            entry["address_line2"],
            entry["city"],
            entry["county"],
            entry["state"],
            entry["zip_code"],
            entry["phone"],
            entry["fax"],
            entry["latitude"],
            entry["longitude"],
            entry["network"],
        )
        for entry in entries
    ]
    connection.executemany(
        "INSERT OR REPLACE INTO provider_rows ("
        "provider_address_id, provider_id, location_id, provider_type, raw_npi_code, publisher_npi, "
        "provider_name, specialty, practice_name, address_line1, address_line2, city, county, state, "
        "zip_code, phone, fax, latitude, longitude, network"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params,
    )


class CanopyDentalCapture:
    """Persist resumable Canopy search pages, boundary reconciliations, NPI bindings, and M5 blocks."""

    def __init__(self, connection, scope_identity, max_origin_requests, *, is_fresh):
        self.connection = connection
        self.max_origin_requests = max_origin_requests
        _configure_connection(connection)
        if is_fresh:
            self._initialize_schema_atomically(scope_identity)
        else:
            stored_scope = self.get_meta("scope")
            require(stored_scope == scope_identity, "canopy_dental_capture_scope_mismatch")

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
        with self.connection:
            self.connection.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, canonical_json(metadata_val)),
            )

    def completed_page_numbers(self):
        """Return the set of completed global page numbers."""
        return {int(found[0]) for found in self.connection.execute("SELECT page_number FROM global_pages").fetchall()}

    def record_global_page(self, page, raw_bytes, sha256):
        """Persist one validated global page and upsert all provider rows atomically."""
        first_name = page.entries[0]["provider_name"] if page.entries else ""
        last_name = page.entries[-1]["provider_name"] if page.entries else ""
        compressed = zlib.compress(raw_bytes, level=6)
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO global_pages "
                "(page_number, page_size, total_pages, total_records, row_count, "
                "first_name, last_name, sha256, body_zlib, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    page.page_number,
                    page.records_per_page,
                    page.total_pages,
                    page.total_records,
                    len(page.entries),
                    first_name,
                    last_name,
                    sha256,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )
            _upsert_provider_rows(self.connection, page.entries)

    def page_boundary_names(self):
        """Return ordered (page_number, first_name, last_name) tuples across all completed global pages."""
        cursor = self.connection.execute(
            "SELECT page_number, first_name, last_name FROM global_pages ORDER BY page_number"
        )
        return [(int(found[0]), found[1], found[2]) for found in cursor.fetchall()]

    def has_boundary_search_page(self, search_term, page_number):
        """Check whether a boundary search term page is already persisted."""
        found = self.connection.execute(
            "SELECT 1 FROM boundary_searches WHERE search_term = ? AND page_number = ?",
            (search_term, page_number),
        ).fetchone()
        return found is not None

    def boundary_search_total_pages(self, search_term):
        """Return the persisted total_pages for a boundary search term page 1, or None."""
        found = self.connection.execute(
            "SELECT total_pages FROM boundary_searches WHERE search_term = ? AND page_number = 1",
            (search_term,),
        ).fetchone()
        return int(found[0]) if found is not None else None

    def record_boundary_search_page(self, search_term, page, raw_bytes, sha256, *, page_number=None):
        """Persist one validated boundary reconciliation page and upsert its rows atomically."""
        compressed = zlib.compress(raw_bytes, level=6)
        stored_page_number = max(1, page.page_number) if page_number is None else page_number
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO boundary_searches "
                "(search_term, page_number, total_pages, total_records, row_count, sha256, body_zlib, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    search_term,
                    stored_page_number,
                    page.total_pages,
                    page.total_records,
                    len(page.entries),
                    sha256,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )
            _upsert_provider_rows(self.connection, page.entries)

    def proven_upstream_duplicates(self):
        """Count provable upstream duplicate slots across disjoint global pages and single boundary pages."""
        pages_by_id = {}
        for page_num, blob in self.connection.execute(
            "SELECT page_number, body_zlib FROM global_pages ORDER BY page_number"
        ):
            for address_id, seen_count in _page_id_counts(blob).items():
                pages_by_id.setdefault(address_id, []).append((int(page_num), seen_count))
        global_extra_by_id = {
            address_id: extra
            for address_id, page_counts in pages_by_id.items()
            if (extra := _disjoint_global_extra_slots(page_counts)) > 0
        }
        boundary_extra_by_id = {}
        for (blob,) in self.connection.execute("SELECT body_zlib FROM boundary_searches"):
            for address_id, seen_count in _page_id_counts(blob).items():
                if seen_count > 1 and (seen_count - 1) > boundary_extra_by_id.get(address_id, 0):
                    boundary_extra_by_id[address_id] = seen_count - 1
        all_dup_ids = set(global_extra_by_id) | set(boundary_extra_by_id)
        return sum(
            max(global_extra_by_id.get(address_id, 0), boundary_extra_by_id.get(address_id, 0))
            for address_id in all_dup_ids
        )

    def known_address_ids(self):
        """Return the set of all captured ProviderAddressId keys."""
        return {
            found[0] for found in self.connection.execute("SELECT provider_address_id FROM provider_rows").fetchall()
        }

    def provider_row_count(self):
        """Return the count of distinct captured ProviderAddressId entries."""
        return int(self.connection.execute("SELECT COUNT(*) FROM provider_rows").fetchone()[0])

    def completed_off_plan_zips(self):
        """Return ZIP codes whose off-plan completeness check has already persisted."""
        return {found[0] for found in self.connection.execute("SELECT zip_code FROM off_plan_checks").fetchall()}

    def record_off_plan_check(self, zip_code, returned_rows, total_records, missing_ids):
        """Persist one off-plan ZIP completeness verification result."""
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO off_plan_checks "
                "(zip_code, returned_rows, total_records, missing_ids_json, checked_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (zip_code, returned_rows, total_records, canonical_json(sorted(missing_ids)), _utc_now()),
            )

    def off_plan_summary(self):
        """Summarize completed off-plan completeness verification probes."""
        found_checks = self.connection.execute(
            "SELECT zip_code, returned_rows, missing_ids_json FROM off_plan_checks ORDER BY zip_code"
        ).fetchall()
        missing_by_zip = {}
        total_checked = 0
        for zip_code, returned_rows, missing_json in found_checks:
            total_checked += int(returned_rows)
            missing_ids = json.loads(missing_json)
            if missing_ids:
                missing_by_zip[zip_code] = missing_ids
        return {
            "checked_zips": len(found_checks),
            "checked_rows": total_checked,
            "missing_row_count": sum(len(ids) for ids in missing_by_zip.values()),
            "missing_by_zip": missing_by_zip,
        }

    def iter_provider_rows(self):
        """Yield all captured provider rows deterministically ordered by provider_address_id."""
        cursor = self.connection.execute(
            "SELECT provider_address_id, provider_id, location_id, provider_type, raw_npi_code, publisher_npi, "
            "provider_name, specialty, practice_name, address_line1, address_line2, city, county, state, "
            "zip_code, phone, fax, latitude, longitude, network "
            "FROM provider_rows ORDER BY provider_address_id"
        )
        for found in cursor:
            yield {
                "provider_address_id": found[0],
                "provider_id": found[1],
                "location_id": found[2],
                "provider_type": found[3],
                "raw_npi_code": found[4],
                "publisher_npi": found[5],
                "provider_name": found[6],
                "specialty": found[7],
                "practice_name": found[8],
                "address_line1": found[9],
                "address_line2": found[10],
                "city": found[11],
                "county": found[12],
                "state": found[13],
                "zip_code": found[14],
                "phone": found[15],
                "fax": found[16],
                "latitude": float(found[17]) if found[17] is not None else None,
                "longitude": float(found[18]) if found[18] is not None else None,
                "network": found[19],
            }

    def has_npi_resolutions(self):
        """Check whether every captured provider row has a persisted NPI resolution entry."""
        total = self.provider_row_count()
        if total == 0:
            return False
        resolved = int(self.connection.execute("SELECT COUNT(*) FROM npi_resolutions").fetchone()[0])
        return resolved == total

    def store_npi_resolutions(self, resolved_entries):
        """Persist deterministic NPI resolution bindings atomically."""
        with self.connection:
            self.connection.execute("DELETE FROM npi_resolutions")
            self.connection.executemany(
                "INSERT INTO npi_resolutions (provider_address_id, npi, tier) VALUES (?, ?, ?)",
                resolved_entries,
            )

    def npi_lookup_map(self):
        """Return {provider_address_id: (npi_or_none, tier)} across all persisted NPI resolutions."""
        cursor = self.connection.execute("SELECT provider_address_id, npi, tier FROM npi_resolutions")
        return {found[0]: (found[1], found[2]) for found in cursor.fetchall()}

    def npi_tier_counts(self):
        """Return counts of NPI resolution tiers."""
        cursor = self.connection.execute("SELECT tier, COUNT(*) FROM npi_resolutions GROUP BY tier ORDER BY tier")
        return {found[0]: int(found[1]) for found in cursor.fetchall()}

    def has_resource_blocks(self):
        """Check whether normalized M5 resource blocks, counts, and telemetry are staged."""
        return (
            self.connection.execute("SELECT COUNT(*) FROM resource_blocks").fetchone()[0] > 0
            and self.get_meta("resource_counts") is not None
            and self.get_meta("normalization_telemetry") is not None
        )

    def store_resource_blocks(self, resources, *, telemetry_builder=None):
        """Persist strictly sorted M5 resources, counts, and telemetry atomically."""
        counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
        pending_lines = []
        block_entries = []
        block_index = 0
        previous_key = None
        for resource_by_field in resources:
            family = resource_by_field.get("resourceType")
            identifier = resource_by_field.get("id")
            require(
                family in counts_by_family and isinstance(identifier, str) and bool(identifier),
                "canopy_dental_resource_invalid",
            )
            current_key = (family, identifier)
            require(previous_key is None or current_key > previous_key, "canopy_dental_resource_order_invalid")
            previous_key = current_key
            counts_by_family[family] += 1
            pending_lines.append(canonical_json(resource_by_field))
            if len(pending_lines) >= _RESOURCE_BLOCK_SIZE:
                blob = zlib.compress("\n".join(pending_lines).encode("utf-8"), level=6)
                block_entries.append((block_index, len(pending_lines), sqlite3.Binary(blob)))
                block_index += 1
                pending_lines.clear()
        if pending_lines:
            blob = zlib.compress("\n".join(pending_lines).encode("utf-8"), level=6)
            block_entries.append((block_index, len(pending_lines), sqlite3.Binary(blob)))
        telemetry_by_field = telemetry_builder(counts_by_family) if telemetry_builder is not None else None
        with self.connection:
            self.connection.execute("DELETE FROM resource_blocks")
            self.connection.executemany(
                "INSERT INTO resource_blocks (block_index, resource_count, payload_zlib) VALUES (?, ?, ?)",
                block_entries,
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

    def network_row_counts(self):
        """Return captured row counts grouped by raw network label."""
        cursor = self.connection.execute(
            "SELECT network, COUNT(*) FROM provider_rows GROUP BY network ORDER BY network"
        )
        return {found[0]: int(found[1]) for found in cursor.fetchall()}

    def progress(self):
        """Return compact live capture counters for progress updates."""
        return {
            "canopy_dental_pages_completed": int(
                self.connection.execute("SELECT COUNT(*) FROM global_pages").fetchone()[0]
            ),
            "canopy_dental_boundary_searches": int(
                self.connection.execute("SELECT COUNT(*) FROM boundary_searches").fetchone()[0]
            ),
            "canopy_dental_rows_captured": self.provider_row_count(),
        }

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return compact proof metrics without raw provider rows."""
        counts_by_family = self.get_meta("resource_counts") or dict.fromkeys(resource_types, 0)
        telemetry_by_field = self.get_meta("normalization_telemetry") or {}
        boundary_count = int(self.connection.execute("SELECT COUNT(*) FROM boundary_searches").fetchone()[0])
        return {
            "resource_counts": {family: int(counts_by_family.get(family, 0)) for family in resource_types},
            "pages_fetched": int(self.connection.execute("SELECT COUNT(*) FROM global_pages").fetchone()[0]),
            "boundary_search_pages": boundary_count,
            "rows_captured": self.provider_row_count(),
            "network_row_counts": self.network_row_counts(),
            "npi_resolution_by_tier": self.npi_tier_counts(),
            "off_plan_check": self.off_plan_summary(),
            **telemetry_by_field,
        }


def build_npi_candidate_entries(provider_entries):
    """Project Canopy rows into the shared deterministic NPPES resolver input shape."""
    candidate_entries = []
    address_id_by_ain = {}
    for index, entry in enumerate(provider_entries, start=1):
        ain = str(_AIN_OFFSET + index)
        address_id_by_ain[ain] = entry["provider_address_id"]
        display_name = _display_name_for_npi(entry["provider_name"])
        candidate_entries.append(
            {
                "ain": ain,
                "name": display_name,
                "gender": "",
                "npi": entry["publisher_npi"],
                "stdAddress": entry["address_line1"],
                "stdAddress2": entry["address_line2"],
                "stdCity": entry["city"],
                "stdState": entry["state"],
                "stdZip": entry["zip_code"],
                "phone": entry["phone"],
            }
        )
    return candidate_entries, address_id_by_ain


def _display_name_for_npi(raw_provider_name):
    cleaned = " ".join((raw_provider_name or "").split())
    if "," not in cleaned:
        return cleaned
    surname_part, given_part = cleaned.split(",", 1)
    given_clean = given_part.strip()
    surname_clean = surname_part.strip()
    if given_clean and surname_clean:
        return f"{given_clean} {surname_clean}"
    return cleaned
