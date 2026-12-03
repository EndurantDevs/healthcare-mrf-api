# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite capture store for TruAssure Dental windows, merged rows, NPIs, and M5 blocks."""

from __future__ import annotations

import json
import sqlite3
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime

from process.truassure_dental_directory_contract import RESOURCE_TYPES, TruAssureSearchResponse, require
from process.vsp_directory_contract import canonical_json

_RESOURCE_BLOCK_SIZE = 500
_AIN_OFFSET = 20_000_000
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "search_windows",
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
    CREATE TABLE search_windows (
        window_key TEXT PRIMARY KEY,
        zip_code TEXT NOT NULL,
        radius_miles INTEGER NOT NULL,
        max_records INTEGER NOT NULL,
        origin_latitude REAL,
        origin_longitude REAL,
        row_count INTEGER NOT NULL,
        max_distance REAL,
        is_capped INTEGER NOT NULL,
        is_ungeocodable INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE provider_rows (
        row_key TEXT PRIMARY KEY,
        facility_id TEXT NOT NULL,
        first_name TEXT NOT NULL,
        middle_initial TEXT NOT NULL,
        last_name TEXT NOT NULL,
        suffix TEXT NOT NULL,
        gender_code TEXT NOT NULL,
        business_name TEXT NOT NULL,
        address_one TEXT NOT NULL,
        address_two TEXT NOT NULL,
        city TEXT NOT NULL,
        state_code TEXT NOT NULL,
        zip_code TEXT NOT NULL,
        phone TEXT NOT NULL,
        office_email TEXT NOT NULL,
        provider_email TEXT NOT NULL,
        url TEXT NOT NULL,
        latitude REAL,
        longitude REAL,
        handicapped_accessible TEXT NOT NULL,
        public_trans_avail TEXT NOT NULL,
        specialties_json TEXT NOT NULL,
        office_languages_json TEXT NOT NULL,
        provider_languages_json TEXT NOT NULL,
        office_times_json TEXT NOT NULL,
        education_json TEXT NOT NULL,
        products_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE off_plan_checks (
        zip_code TEXT PRIMARY KEY,
        returned_rows INTEGER NOT NULL,
        missing_keys_json TEXT NOT NULL,
        checked_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE npi_resolutions (
        row_key TEXT PRIMARY KEY,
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


@dataclass(frozen=True)
class SearchWindowRecord:
    """Validated TruAssure ZCTA search window ready for atomic SQLite persistence."""

    window_key: str
    zip_code: str
    radius_miles: int
    max_records: int
    response: TruAssureSearchResponse
    raw_bytes: bytes
    sha256: str


def _configure_connection(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=MEMORY")


def _utc_now():
    return datetime.now(UTC).isoformat()


def is_initialized_capture(connection):
    """Report whether an existing SQLite database contains the full TruAssure capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "truassure_dental_capture_schema_invalid")
    return True


def _merge_unique_strings(existing_list, incoming_tuple):
    merged_texts = list(existing_list)
    seen_texts = {text.casefold() for text in merged_texts}
    for text in incoming_tuple:
        folded = text.casefold()
        if folded not in seen_texts:
            seen_texts.add(folded)
            merged_texts.append(text)
    return merged_texts


def _merge_products(existing_pairs, incoming_pairs):
    products_by_key = {}
    for product_type, accepts_new in existing_pairs:
        products_by_key[product_type.casefold()] = (product_type, accepts_new)
    for product_type, accepts_new in incoming_pairs:
        folded = product_type.casefold()
        prior = products_by_key.get(folded)
        if prior is None:
            products_by_key[folded] = (product_type, accepts_new)
        elif prior[1] is not True and accepts_new is True:
            products_by_key[folded] = (prior[0], True)
        elif prior[1] is None and accepts_new is not None:
            products_by_key[folded] = (prior[0], accepts_new)
    return sorted(products_by_key.values(), key=lambda pair: pair[0].casefold())


def _merge_provider_entry(existing_by_field, incoming_by_field):
    if existing_by_field is None:
        return {
            **incoming_by_field,
            "specialties": list(incoming_by_field["specialties"]),
            "office_languages": list(incoming_by_field["office_languages"]),
            "provider_languages": list(incoming_by_field["provider_languages"]),
            "office_times": list(incoming_by_field["office_times"]),
            "education": list(incoming_by_field["education"]),
            "products": [list(pair) for pair in incoming_by_field["products"]],
        }
    merged_by_field = dict(existing_by_field)
    for text_field in (
        "facility_id",
        "first_name",
        "middle_initial",
        "last_name",
        "suffix",
        "gender_code",
        "business_name",
        "address_one",
        "address_two",
        "city",
        "state_code",
        "zip_code",
        "phone",
        "office_email",
        "provider_email",
        "url",
        "handicapped_accessible",
        "public_trans_avail",
    ):
        if not merged_by_field[text_field] and incoming_by_field[text_field]:
            merged_by_field[text_field] = incoming_by_field[text_field]
    if merged_by_field["latitude"] is None and incoming_by_field["latitude"] is not None:
        merged_by_field["latitude"] = incoming_by_field["latitude"]
        merged_by_field["longitude"] = incoming_by_field["longitude"]
    for list_field in ("specialties", "office_languages", "provider_languages", "office_times", "education"):
        merged_by_field[list_field] = _merge_unique_strings(merged_by_field[list_field], incoming_by_field[list_field])
    merged_by_field["products"] = [
        list(pair) for pair in _merge_products(merged_by_field["products"], incoming_by_field["products"])
    ]
    return merged_by_field


def _load_existing_rows_by_key(connection, keys):
    existing_by_key = {}
    unique_keys = sorted(set(keys))
    for offset in range(0, len(unique_keys), 500):
        batch = unique_keys[offset : offset + 500]
        placeholders = ",".join("?" for _ in batch)
        cursor = connection.execute(
            f"SELECT row_key, facility_id, first_name, middle_initial, last_name, suffix, gender_code, "
            f"business_name, address_one, address_two, city, state_code, zip_code, phone, office_email, "
            f"provider_email, url, latitude, longitude, handicapped_accessible, public_trans_avail, "
            f"specialties_json, office_languages_json, provider_languages_json, office_times_json, "
            f"education_json, products_json "
            f"FROM provider_rows WHERE row_key IN ({placeholders})",
            batch,
        )
        for found in cursor.fetchall():
            existing_by_key[found[0]] = {
                "row_key": found[0],
                "facility_id": found[1],
                "first_name": found[2],
                "middle_initial": found[3],
                "last_name": found[4],
                "suffix": found[5],
                "gender_code": found[6],
                "business_name": found[7],
                "address_one": found[8],
                "address_two": found[9],
                "city": found[10],
                "state_code": found[11],
                "zip_code": found[12],
                "phone": found[13],
                "office_email": found[14],
                "provider_email": found[15],
                "url": found[16],
                "latitude": float(found[17]) if found[17] is not None else None,
                "longitude": float(found[18]) if found[18] is not None else None,
                "handicapped_accessible": found[19],
                "public_trans_avail": found[20],
                "specialties": json.loads(found[21]),
                "office_languages": json.loads(found[22]),
                "provider_languages": json.loads(found[23]),
                "office_times": json.loads(found[24]),
                "education": json.loads(found[25]),
                "products": json.loads(found[26]),
            }
    return existing_by_key


def _upsert_provider_rows(connection, incoming_entries):
    if not incoming_entries:
        return
    existing_by_key = _load_existing_rows_by_key(connection, [entry["row_key"] for entry in incoming_entries])
    merged_by_key = dict(existing_by_key)
    for incoming_by_field in incoming_entries:
        row_key = incoming_by_field["row_key"]
        merged_by_key[row_key] = _merge_provider_entry(merged_by_key.get(row_key), incoming_by_field)
    params = [
        (
            entry["row_key"],
            entry["facility_id"],
            entry["first_name"],
            entry["middle_initial"],
            entry["last_name"],
            entry["suffix"],
            entry["gender_code"],
            entry["business_name"],
            entry["address_one"],
            entry["address_two"],
            entry["city"],
            entry["state_code"],
            entry["zip_code"],
            entry["phone"],
            entry["office_email"],
            entry["provider_email"],
            entry["url"],
            entry["latitude"],
            entry["longitude"],
            entry["handicapped_accessible"],
            entry["public_trans_avail"],
            canonical_json(entry["specialties"]),
            canonical_json(entry["office_languages"]),
            canonical_json(entry["provider_languages"]),
            canonical_json(entry["office_times"]),
            canonical_json(entry["education"]),
            canonical_json(entry["products"]),
        )
        for entry in merged_by_key.values()
    ]
    connection.executemany(
        "INSERT OR REPLACE INTO provider_rows ("
        "row_key, facility_id, first_name, middle_initial, last_name, suffix, gender_code, "
        "business_name, address_one, address_two, city, state_code, zip_code, phone, office_email, "
        "provider_email, url, latitude, longitude, handicapped_accessible, public_trans_avail, "
        "specialties_json, office_languages_json, provider_languages_json, office_times_json, "
        "education_json, products_json"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params,
    )


class TruAssureDentalCapture:
    """Persist resumable TruAssure search windows, merged provider rows, NPI bindings, and M5 blocks."""

    def __init__(self, connection, scope_identity, max_origin_requests, *, is_fresh):
        self.connection = connection
        self.max_origin_requests = max_origin_requests
        _configure_connection(connection)
        if is_fresh:
            self._initialize_schema_atomically(scope_identity)
        else:
            stored_scope = self.get_meta("scope")
            require(stored_scope == scope_identity, "truassure_dental_capture_scope_mismatch")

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
        return None if found is None else json.loads(found[0])

    def set_meta(self, key, metadata_val):
        """Upsert one JSON-encoded metadata key immediately."""
        with self.connection:
            self.connection.execute(
                "INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, canonical_json(metadata_val)),
            )

    def has_window(self, window_key):
        """Check whether one ZCTA search window has already been persisted."""
        found = self.connection.execute("SELECT 1 FROM search_windows WHERE window_key = ?", (window_key,)).fetchone()
        return found is not None

    def record_search_window(self, window):
        """Persist one validated ZCTA search window and merge all provider rows atomically."""
        compressed = zlib.compress(window.raw_bytes, level=6)
        resp = window.response
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO search_windows "
                "(window_key, zip_code, radius_miles, max_records, origin_latitude, origin_longitude, "
                "row_count, max_distance, is_capped, is_ungeocodable, sha256, body_zlib, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    window.window_key,
                    window.zip_code,
                    window.radius_miles,
                    window.max_records,
                    resp.origin_latitude,
                    resp.origin_longitude,
                    len(resp.entries),
                    resp.max_distance,
                    int(resp.is_capped),
                    int(resp.is_ungeocodable),
                    window.sha256,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )
            _upsert_provider_rows(self.connection, resp.entries)

    def iter_replay_windows(self):
        """Yield persisted search windows in insertion order for exact planner reconstruction."""
        cursor = self.connection.execute(
            "SELECT window_key, zip_code, radius_miles, max_records, origin_latitude, origin_longitude, "
            "max_distance, is_capped, is_ungeocodable "
            "FROM search_windows ORDER BY rowid"
        )
        for found in cursor.fetchall():
            replay_response = TruAssureSearchResponse(
                entries=(),
                origin_latitude=float(found[4]) if found[4] is not None else None,
                origin_longitude=float(found[5]) if found[5] is not None else None,
                max_distance=float(found[6]) if found[6] is not None else None,
                is_capped=bool(found[7]),
                is_ungeocodable=bool(found[8]),
            )
            yield found[0], found[1], int(found[2]), int(found[3]), replay_response

    def known_row_keys(self):
        """Return the set of all captured clinician-at-facility row keys."""
        return {found[0] for found in self.connection.execute("SELECT row_key FROM provider_rows").fetchall()}

    def provider_row_count(self):
        """Return the count of distinct captured clinician-at-facility rows."""
        return int(self.connection.execute("SELECT COUNT(*) FROM provider_rows").fetchone()[0])

    def window_count(self):
        """Return the count of persisted ZCTA search windows."""
        return int(self.connection.execute("SELECT COUNT(*) FROM search_windows").fetchone()[0])

    def completed_off_plan_zips(self):
        """Return ZIP codes whose off-plan completeness verification has already persisted."""
        return {found[0] for found in self.connection.execute("SELECT zip_code FROM off_plan_checks").fetchall()}

    def record_off_plan_check(self, zip_code, returned_rows, missing_keys):
        """Persist one off-plan ZIP completeness verification result."""
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO off_plan_checks (zip_code, returned_rows, missing_keys_json, checked_at) "
                "VALUES (?, ?, ?, ?)",
                (zip_code, returned_rows, canonical_json(sorted(missing_keys)), _utc_now()),
            )

    def off_plan_summary(self):
        """Summarize completed off-plan completeness verification probes."""
        found_checks = self.connection.execute(
            "SELECT zip_code, returned_rows, missing_keys_json FROM off_plan_checks ORDER BY zip_code"
        ).fetchall()
        missing_by_zip = {}
        total_checked = 0
        for zip_code, returned_rows, missing_json in found_checks:
            total_checked += int(returned_rows)
            missing_keys = json.loads(missing_json)
            if missing_keys:
                missing_by_zip[zip_code] = missing_keys
        return {
            "checked_zips": len(found_checks),
            "checked_rows": total_checked,
            "missing_row_count": sum(len(keys) for keys in missing_by_zip.values()),
            "missing_by_zip": missing_by_zip,
        }

    def iter_provider_rows(self):
        """Yield all captured provider rows deterministically ordered by row_key."""
        cursor = self.connection.execute(
            "SELECT row_key, facility_id, first_name, middle_initial, last_name, suffix, gender_code, "
            "business_name, address_one, address_two, city, state_code, zip_code, phone, office_email, "
            "provider_email, url, latitude, longitude, handicapped_accessible, public_trans_avail, "
            "specialties_json, office_languages_json, provider_languages_json, office_times_json, "
            "education_json, products_json "
            "FROM provider_rows ORDER BY row_key"
        )
        for found in cursor:
            yield {
                "row_key": found[0],
                "facility_id": found[1],
                "first_name": found[2],
                "middle_initial": found[3],
                "last_name": found[4],
                "suffix": found[5],
                "gender_code": found[6],
                "business_name": found[7],
                "address_one": found[8],
                "address_two": found[9],
                "city": found[10],
                "state_code": found[11],
                "zip_code": found[12],
                "phone": found[13],
                "office_email": found[14],
                "provider_email": found[15],
                "url": found[16],
                "latitude": float(found[17]) if found[17] is not None else None,
                "longitude": float(found[18]) if found[18] is not None else None,
                "handicapped_accessible": found[19],
                "public_trans_avail": found[20],
                "specialties": tuple(json.loads(found[21])),
                "office_languages": tuple(json.loads(found[22])),
                "provider_languages": tuple(json.loads(found[23])),
                "office_times": tuple(json.loads(found[24])),
                "education": tuple(json.loads(found[25])),
                "products": tuple((pair[0], pair[1]) for pair in json.loads(found[26])),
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
                "INSERT INTO npi_resolutions (row_key, npi, tier) VALUES (?, ?, ?)",
                resolved_entries,
            )

    def npi_lookup_map(self):
        """Return {row_key: (npi_or_none, tier)} across all persisted NPI resolutions."""
        cursor = self.connection.execute("SELECT row_key, npi, tier FROM npi_resolutions")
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
                "truassure_dental_resource_invalid",
            )
            current_key = (family, identifier)
            require(previous_key is None or current_key > previous_key, "truassure_dental_resource_order_invalid")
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

    def progress(self, uncovered_count):
        """Return compact live capture counters for progress updates."""
        return {
            "truassure_dental_windows_completed": self.window_count(),
            "truassure_dental_uncovered_zctas": uncovered_count,
            "truassure_dental_rows_captured": self.provider_row_count(),
        }

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return compact proof metrics without raw provider rows."""
        counts_by_family = self.get_meta("resource_counts") or dict.fromkeys(resource_types, 0)
        telemetry_by_field = self.get_meta("normalization_telemetry") or {}
        return {
            "resource_counts": {family: int(counts_by_family.get(family, 0)) for family in resource_types},
            "windows_fetched": self.window_count(),
            "rows_captured": self.provider_row_count(),
            "npi_resolution_by_tier": self.npi_tier_counts(),
            "off_plan_check": self.off_plan_summary(),
            **telemetry_by_field,
        }


def build_npi_candidate_entries(provider_entries):
    """Project TruAssure rows into the shared deterministic NPPES resolver input shape with sex tie-break."""
    candidate_entries = []
    row_key_by_ain = {}
    for index, entry in enumerate(provider_entries, start=1):
        ain = str(_AIN_OFFSET + index)
        row_key_by_ain[ain] = entry["row_key"]
        name_parts = [
            part for part in (entry["first_name"], entry["middle_initial"], entry["last_name"], entry["suffix"]) if part
        ]
        candidate_entries.append(
            {
                "ain": ain,
                "name": " ".join(name_parts),
                "gender": entry["gender_code"],
                "npi": "",
                "stdAddress": entry["address_one"],
                "stdAddress2": entry["address_two"],
                "stdCity": entry["city"],
                "stdState": entry["state_code"],
                "stdZip": entry["zip_code"],
                "phone": entry["phone"],
            }
        )
    return candidate_entries, row_key_by_ain
