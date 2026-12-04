# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durable SQLite capture store for Cofinity search pages, provider details, and M5 blocks."""

from __future__ import annotations

import json
import sqlite3
import zlib
from dataclasses import asdict
from datetime import UTC, datetime

from process.cofinity_directory_contract import RESOURCE_TYPES, CofinitySearchSlice, require
from process.vsp_directory_contract import canonical_json

_RESOURCE_BLOCK_SIZE = 500
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "slices",
        "search_pages",
        "page_provider_keys",
        "provider_rows",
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
    CREATE TABLE slices (
        slice_key TEXT PRIMARY KEY,
        state_code TEXT NOT NULL,
        county_name TEXT NOT NULL,
        location_type TEXT NOT NULL,
        total_records INTEGER NOT NULL,
        total_pages INTEGER NOT NULL,
        status TEXT NOT NULL,
        probed_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE search_pages (
        slice_key TEXT NOT NULL,
        page_index INTEGER NOT NULL,
        total_records INTEGER NOT NULL,
        total_pages INTEGER NOT NULL,
        card_count INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL,
        PRIMARY KEY (slice_key, page_index)
    )
    """,
    """
    CREATE TABLE page_provider_keys (
        slice_key TEXT NOT NULL,
        page_index INTEGER NOT NULL,
        composite_key TEXT NOT NULL,
        PRIMARY KEY (slice_key, page_index, composite_key)
    )
    """,
    """
    CREATE INDEX idx_page_provider_keys_composite_key ON page_provider_keys(composite_key)
    """,
    """
    CREATE TABLE provider_rows (
        composite_key TEXT PRIMARY KEY,
        provider_id TEXT NOT NULL,
        location_id TEXT NOT NULL,
        tin TEXT NOT NULL,
        state_code TEXT NOT NULL,
        county_name TEXT NOT NULL,
        location_type TEXT NOT NULL,
        provider_type_id TEXT NOT NULL,
        raw_name TEXT NOT NULL,
        practice_name TEXT NOT NULL,
        address_line1 TEXT NOT NULL,
        address_line2 TEXT NOT NULL,
        city TEXT NOT NULL,
        address_state TEXT NOT NULL,
        zip_code TEXT NOT NULL,
        phone TEXT NOT NULL,
        specialties_json TEXT NOT NULL,
        focus_types_json TEXT NOT NULL,
        is_pcp INTEGER,
        is_virtual INTEGER NOT NULL,
        virtual_check TEXT NOT NULL,
        virtual_care_type TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX idx_provider_rows_provider_id ON provider_rows(provider_id)
    """,
    """
    CREATE TABLE provider_details (
        provider_id TEXT PRIMARY KEY,
        sample_composite_key TEXT NOT NULL,
        provider_type TEXT NOT NULL,
        npi TEXT NOT NULL,
        gender TEXT NOT NULL,
        accepting_new_patients INTEGER,
        medical_license TEXT NOT NULL,
        practice_name TEXT NOT NULL,
        ecp_flag TEXT NOT NULL,
        specialties_json TEXT NOT NULL,
        board_certifications_json TEXT NOT NULL,
        hospital_affiliations_json TEXT NOT NULL,
        locations_json TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        body_zlib BLOB NOT NULL,
        fetched_at TEXT NOT NULL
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
    """Report whether an existing SQLite database contains the full Cofinity capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "cofinity_capture_schema_invalid")
    return True


def _bool_to_int(flag_val):
    if flag_val is None:
        return None
    return 1 if flag_val else 0


def _int_to_bool(int_val):
    if int_val is None:
        return None
    return bool(int_val)


class CofinityCapture:
    """Persist Cofinity discovery, search pages, provider details, and staged Plan-Net M5 blocks."""

    def __init__(self, connection, plan_identity, max_requests, *, is_fresh):
        self.connection = connection
        _configure_connection(connection)
        if is_fresh:
            self._initialize_fresh_schema(plan_identity, max_requests)
        else:
            stored_identity = self.get_meta("plan_identity")
            require(stored_identity == plan_identity, "cofinity_plan_identity_mismatch")

    def _initialize_fresh_schema(self, plan_identity, max_requests):
        connection = self.connection
        previous_isolation = connection.isolation_level
        connection.isolation_level = None
        try:
            connection.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA_STATEMENTS:
                connection.execute(statement)
            connection.execute(
                "INSERT INTO meta(key, value) VALUES('plan_identity', ?)", (canonical_json(plan_identity),)
            )
            connection.execute(
                "INSERT INTO meta(key, value) VALUES('max_requests', ?)", (canonical_json(max_requests),)
            )
            connection.execute("INSERT INTO meta(key, value) VALUES('created_at', ?)", (canonical_json(_utc_now()),))
            connection.execute("COMMIT")
        except BaseException:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise
        finally:
            connection.isolation_level = previous_isolation

    def get_meta(self, key):
        """Return one JSON-decoded metadata entry or None when absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if found is None:
            return None
        return json.loads(found[0])

    def set_meta(self, key, entry_val):
        """Upsert one JSON-encoded metadata entry durably."""
        with self.connection:
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, canonical_json(entry_val)),
            )

    def record_slice(self, search_slice, total_records, total_pages, *, status="probed"):
        """Persist one discovered state or county slice with its frozen expected count."""
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO slices(
                    slice_key, state_code, county_name, location_type,
                    total_records, total_pages, status, probed_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(slice_key) DO UPDATE SET
                    total_records=excluded.total_records,
                    total_pages=excluded.total_pages,
                    status=excluded.status,
                    probed_at=excluded.probed_at
                """,
                (
                    search_slice.slice_key,
                    search_slice.state_code,
                    search_slice.county_name,
                    search_slice.location_type,
                    int(total_records),
                    int(total_pages),
                    status,
                    _utc_now(),
                ),
            )

    def get_slice(self, slice_key):
        """Return persisted metadata for one slice or None when not yet probed."""
        found = self.connection.execute(
            "SELECT slice_key, state_code, county_name, location_type, total_records, total_pages, status "
            "FROM slices WHERE slice_key=?",
            (slice_key,),
        ).fetchone()
        if found is None:
            return None
        return {
            "slice_key": found[0],
            "state_code": found[1],
            "county_name": found[2],
            "location_type": found[3],
            "total_records": int(found[4]),
            "total_pages": int(found[5]),
            "status": found[6],
        }

    def list_slices(self):
        """Return all persisted capture slices ordered deterministically by slice_key."""
        fetched = self.connection.execute(
            "SELECT slice_key, state_code, county_name, location_type, total_records, total_pages, status "
            "FROM slices ORDER BY slice_key"
        ).fetchall()
        return [
            {
                "slice": CofinitySearchSlice(
                    slice_key=entry[0],
                    state_code=entry[1],
                    county_name=entry[2],
                    location_type=entry[3],
                ),
                "total_records": int(entry[4]),
                "total_pages": int(entry[5]),
                "status": entry[6],
            }
            for entry in fetched
        ]

    def completed_page_indices(self, slice_key):
        """Return the set of page indices already persisted for one slice."""
        fetched = self.connection.execute(
            "SELECT page_index FROM search_pages WHERE slice_key=?",
            (slice_key,),
        ).fetchall()
        return {int(entry[0]) for entry in fetched}

    def slice_page_card_counts(self, slice_key):
        """Return persisted card_count indexed by page_index for one slice."""
        fetched = self.connection.execute(
            "SELECT page_index, card_count FROM search_pages WHERE slice_key=?",
            (slice_key,),
        ).fetchall()
        return {int(entry[0]): int(entry[1]) for entry in fetched}

    def slice_distinct_key_count(self, slice_key):
        """Return the number of distinct composite_keys recorded across all pages of one slice."""
        found = self.connection.execute(
            "SELECT COUNT(DISTINCT composite_key) FROM page_provider_keys WHERE slice_key=?",
            (slice_key,),
        ).fetchone()
        return int(found[0]) if found else 0

    def _card_insert_tuples(self, search_slice, cards):
        return [
            (
                card.composite_key,
                card.provider_id,
                card.location_id,
                card.tin,
                search_slice.state_code,
                search_slice.county_name,
                search_slice.location_type,
                card.provider_type_id,
                card.raw_name,
                card.practice_name,
                card.address_line1,
                card.address_line2,
                card.city,
                card.address_state,
                card.zip_code,
                card.phone,
                canonical_json(list(card.specialties)),
                canonical_json(list(card.focus_types)),
                _bool_to_int(card.is_pcp),
                1 if card.is_virtual else 0,
                card.virtual_check,
                card.virtual_care_type,
            )
            for card in cards
        ]

    def _upsert_provider_rows(self, card_params):
        if not card_params:
            return
        self.connection.executemany(
            """
            INSERT INTO provider_rows(
                composite_key, provider_id, location_id, tin, state_code, county_name, location_type,
                provider_type_id, raw_name, practice_name, address_line1, address_line2, city,
                address_state, zip_code, phone, specialties_json, focus_types_json,
                is_pcp, is_virtual, virtual_check, virtual_care_type
            )
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(composite_key) DO UPDATE SET
                county_name=CASE WHEN provider_rows.county_name=''
                    THEN excluded.county_name ELSE provider_rows.county_name END,
                practice_name=CASE WHEN provider_rows.practice_name=''
                    THEN excluded.practice_name ELSE provider_rows.practice_name END,
                phone=CASE WHEN provider_rows.phone=''
                    THEN excluded.phone ELSE provider_rows.phone END,
                virtual_check=CASE WHEN provider_rows.virtual_check=''
                    THEN excluded.virtual_check ELSE provider_rows.virtual_check END,
                virtual_care_type=CASE WHEN provider_rows.virtual_care_type=''
                    THEN excluded.virtual_care_type ELSE provider_rows.virtual_care_type END
            """,
            card_params,
        )

    def _replace_page_membership(self, slice_key, page_index, new_keys):
        prior_keys = {
            row_val[0]
            for row_val in self.connection.execute(
                "SELECT composite_key FROM page_provider_keys WHERE slice_key=? AND page_index=?",
                (slice_key, page_index),
            ).fetchall()
        }
        self.connection.execute(
            "DELETE FROM page_provider_keys WHERE slice_key=? AND page_index=?",
            (slice_key, page_index),
        )
        if new_keys:
            self.connection.executemany(
                "INSERT OR IGNORE INTO page_provider_keys(slice_key, page_index, composite_key) VALUES(?, ?, ?)",
                [(slice_key, page_index, key) for key in new_keys],
            )
        return prior_keys - set(new_keys)

    def record_search_page(self, search_slice, page_index, page, raw_bytes, sha256_hex):
        """Store one raw compressed search page and atomically replace its page-to-provider membership."""
        compressed = zlib.compress(raw_bytes, level=6)
        card_params = self._card_insert_tuples(search_slice, page.cards)
        new_keys = [card.composite_key for card in page.cards]
        page_num = int(page_index)
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO search_pages(
                    slice_key, page_index, total_records, total_pages, card_count, sha256, body_zlib, fetched_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(slice_key, page_index) DO UPDATE SET
                    total_records=excluded.total_records,
                    total_pages=excluded.total_pages,
                    card_count=excluded.card_count,
                    sha256=excluded.sha256,
                    body_zlib=excluded.body_zlib,
                    fetched_at=excluded.fetched_at
                """,
                (
                    search_slice.slice_key,
                    page_num,
                    int(page.total_records),
                    int(page.page_count),
                    len(page.cards),
                    sha256_hex,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )
            stale_keys = self._replace_page_membership(search_slice.slice_key, page_num, new_keys)
            self._upsert_provider_rows(card_params)
            if stale_keys:
                self.connection.executemany(
                    "DELETE FROM provider_rows WHERE composite_key=? "
                    "AND NOT EXISTS (SELECT 1 FROM page_provider_keys WHERE composite_key=?)",
                    [(stale_key, stale_key) for stale_key in stale_keys],
                )

    def pending_provider_details(self):
        """Return unique (provider_id, sample_composite_key, virtual_check) tuples missing from provider_details."""
        fetched = self.connection.execute(
            """
            SELECT pr.provider_id, MIN(pr.composite_key), MAX(pr.virtual_check)
            FROM provider_rows pr
            LEFT JOIN provider_details pd ON pd.provider_id = pr.provider_id
            WHERE pd.provider_id IS NULL
            GROUP BY pr.provider_id
            ORDER BY pr.provider_id
            """
        ).fetchall()
        return [(entry[0], entry[1], entry[2] or "") for entry in fetched]

    def record_provider_detail(self, sample_composite_key, detail, raw_bytes, sha256_hex):
        """Store one compressed provider detail response and its parsed attributes."""
        compressed = zlib.compress(raw_bytes, level=6)
        locations_serialized = canonical_json([asdict(loc) for loc in detail.locations])
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO provider_details(
                    provider_id, sample_composite_key, provider_type, npi, gender, accepting_new_patients,
                    medical_license, practice_name, ecp_flag, specialties_json, board_certifications_json,
                    hospital_affiliations_json, locations_json, sha256, body_zlib, fetched_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(provider_id) DO UPDATE SET
                    provider_type=excluded.provider_type,
                    npi=excluded.npi,
                    gender=excluded.gender,
                    accepting_new_patients=excluded.accepting_new_patients,
                    medical_license=excluded.medical_license,
                    practice_name=excluded.practice_name,
                    ecp_flag=excluded.ecp_flag,
                    specialties_json=excluded.specialties_json,
                    board_certifications_json=excluded.board_certifications_json,
                    hospital_affiliations_json=excluded.hospital_affiliations_json,
                    locations_json=excluded.locations_json,
                    sha256=excluded.sha256,
                    body_zlib=excluded.body_zlib,
                    fetched_at=excluded.fetched_at
                """,
                (
                    detail.provider_id,
                    sample_composite_key,
                    detail.provider_type,
                    detail.npi,
                    detail.gender,
                    _bool_to_int(detail.accepting_new_patients),
                    detail.medical_license,
                    detail.practice_name,
                    detail.ecp_flag,
                    canonical_json(list(detail.specialties)),
                    canonical_json(list(detail.board_certifications)),
                    canonical_json(list(detail.hospital_affiliations)),
                    locations_serialized,
                    sha256_hex,
                    sqlite3.Binary(compressed),
                    _utc_now(),
                ),
            )

    def completed_off_plan_zips(self):
        """Return ZCTAs already verified during off-plan sampling."""
        fetched = self.connection.execute("SELECT zip_code FROM off_plan_checks").fetchall()
        return {entry[0] for entry in fetched}

    def known_composite_keys(self):
        """Return the set of all captured composite provider-location keys."""
        fetched = self.connection.execute("SELECT composite_key FROM provider_rows").fetchall()
        return {entry[0] for entry in fetched}

    def record_off_plan_check(self, zip_code, returned_rows, total_records, missing_keys):
        """Persist the outcome of one off-plan ZCTA completeness probe."""
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO off_plan_checks(zip_code, returned_rows, total_records, missing_ids_json, checked_at)
                VALUES(?, ?, ?, ?, ?)
                ON CONFLICT(zip_code) DO UPDATE SET
                    returned_rows=excluded.returned_rows,
                    total_records=excluded.total_records,
                    missing_ids_json=excluded.missing_ids_json,
                    checked_at=excluded.checked_at
                """,
                (
                    zip_code,
                    int(returned_rows),
                    int(total_records),
                    canonical_json(list(missing_keys)),
                    _utc_now(),
                ),
            )

    def off_plan_summary(self):
        """Aggregate off-plan ZCTA verification counts with deduplicated missing composite keys."""
        fetched = self.connection.execute(
            "SELECT zip_code, returned_rows, total_records, missing_ids_json FROM off_plan_checks ORDER BY zip_code"
        ).fetchall()
        total_returned = 0
        missing_keys = set()
        for _zip_code, returned, _tot, missing_json in fetched:
            total_returned += int(returned)
            missing_keys.update(json.loads(missing_json))
        return {
            "zips_checked": len(fetched),
            "returned_rows": total_returned,
            "missing_row_count": len(missing_keys),
        }

    def iter_provider_rows(self):
        """Stream all captured provider-location entries in deterministic composite_key order."""
        cursor = self.connection.execute(
            """
            SELECT
                composite_key, provider_id, location_id, tin, state_code, county_name, location_type,
                provider_type_id, raw_name, practice_name, address_line1, address_line2, city,
                address_state, zip_code, phone, specialties_json, focus_types_json,
                is_pcp, is_virtual, virtual_check, virtual_care_type
            FROM provider_rows
            ORDER BY composite_key
            """
        )
        for entry in cursor:
            yield {
                "composite_key": entry[0],
                "provider_id": entry[1],
                "location_id": entry[2],
                "tin": entry[3],
                "state_code": entry[4],
                "county_name": entry[5],
                "location_type": entry[6],
                "provider_type_id": entry[7],
                "raw_name": entry[8],
                "practice_name": entry[9],
                "address_line1": entry[10],
                "address_line2": entry[11],
                "city": entry[12],
                "address_state": entry[13],
                "zip_code": entry[14],
                "phone": entry[15],
                "specialties": tuple(json.loads(entry[16])),
                "focus_types": tuple(json.loads(entry[17])),
                "is_pcp": _int_to_bool(entry[18]),
                "is_virtual": bool(entry[19]),
                "virtual_check": entry[20],
                "virtual_care_type": entry[21],
            }

    def detail_lookup_map(self):
        """Load all persisted provider details indexed by provider_id."""
        details_by_provider_id = {}
        cursor = self.connection.execute(
            """
            SELECT
                provider_id, provider_type, npi, gender, accepting_new_patients,
                medical_license, practice_name, ecp_flag, specialties_json,
                board_certifications_json, hospital_affiliations_json, locations_json
            FROM provider_details
            """
        )
        for entry in cursor:
            details_by_provider_id[entry[0]] = {
                "provider_id": entry[0],
                "provider_type": entry[1],
                "npi": entry[2],
                "gender": entry[3],
                "accepting_new_patients": _int_to_bool(entry[4]),
                "medical_license": entry[5],
                "practice_name": entry[6],
                "ecp_flag": entry[7],
                "specialties": tuple(json.loads(entry[8])),
                "board_certifications": tuple(json.loads(entry[9])),
                "hospital_affiliations": tuple(json.loads(entry[10])),
                "locations": tuple(json.loads(entry[11])),
            }
        return details_by_provider_id

    def has_resource_blocks(self):
        """Return whether normalized Plan-Net M5 blocks have already been staged."""
        found = self.connection.execute("SELECT COUNT(*) FROM resource_blocks").fetchone()
        return bool(found and found[0] > 0)

    def store_resource_blocks(self, resource_iter, *, telemetry_builder):
        """Compress and persist normalized Plan-Net M5 resource blocks atomically."""
        counts_by_family = dict.fromkeys(RESOURCE_TYPES, 0)
        pending_resources = []
        block_index = 0
        with self.connection:
            self.connection.execute("DELETE FROM resource_blocks")
            for resource_by_field in resource_iter:
                family = resource_by_field["resourceType"]
                counts_by_family[family] += 1
                pending_resources.append(resource_by_field)
                if len(pending_resources) >= _RESOURCE_BLOCK_SIZE:
                    compressed = zlib.compress(canonical_json(pending_resources).encode("utf-8"), level=6)
                    self.connection.execute(
                        "INSERT INTO resource_blocks(block_index, resource_count, payload_zlib) VALUES(?, ?, ?)",
                        (block_index, len(pending_resources), sqlite3.Binary(compressed)),
                    )
                    block_index += 1
                    pending_resources = []
            if pending_resources:
                compressed = zlib.compress(canonical_json(pending_resources).encode("utf-8"), level=6)
                self.connection.execute(
                    "INSERT INTO resource_blocks(block_index, resource_count, payload_zlib) VALUES(?, ?, ?)",
                    (block_index, len(pending_resources), sqlite3.Binary(compressed)),
                )
            telemetry_by_field = telemetry_builder(counts_by_family)
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES('normalization_telemetry', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (canonical_json(telemetry_by_field),),
            )

    def iter_resources(self):
        """Yield staged normalized Plan-Net M5 resources in deterministic block order."""
        cursor = self.connection.execute("SELECT payload_zlib FROM resource_blocks ORDER BY block_index")
        for (compressed,) in cursor:
            yield from json.loads(zlib.decompress(compressed).decode("utf-8"))

    def progress(self):
        """Return compact capture progress counters for run telemetry."""
        pages_fetched = int(self.connection.execute("SELECT COUNT(*) FROM search_pages").fetchone()[0])
        pages_expected = int(self.connection.execute("SELECT COALESCE(SUM(total_pages), 0) FROM slices").fetchone()[0])
        rows_captured = int(self.connection.execute("SELECT COUNT(*) FROM provider_rows").fetchone()[0])
        unique_providers = int(
            self.connection.execute("SELECT COUNT(DISTINCT provider_id) FROM provider_rows").fetchone()[0]
        )
        details_fetched = int(self.connection.execute("SELECT COUNT(*) FROM provider_details").fetchone()[0])
        return {
            "pages_fetched": pages_fetched,
            "pages_expected": pages_expected,
            "provider_rows_captured": rows_captured,
            "unique_providers": unique_providers,
            "details_fetched": details_fetched,
        }

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return final capture and staging proof metrics."""
        telemetry_by_field = self.get_meta("normalization_telemetry") or {}
        counts_by_family = telemetry_by_field.get("resource_counts") or dict.fromkeys(resource_types, 0)
        return {
            **self.progress(),
            "slices_count": int(self.connection.execute("SELECT COUNT(*) FROM slices").fetchone()[0]),
            "resource_counts": {family: int(counts_by_family.get(family, 0)) for family in resource_types},
        }
