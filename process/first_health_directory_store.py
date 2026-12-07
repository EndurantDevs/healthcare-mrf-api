# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compact, blob-free WAL SQLite store for multi-network First Health capture and M5 staging."""

from __future__ import annotations

import json
import sqlite3
import zlib
from dataclasses import asdict
from datetime import UTC, datetime

from process.first_health_directory_contract import (
    PAGE_SIZE,
    RESOURCE_TYPES,
    UNAVAILABLE_DETAIL_SHA256_PREFIX,
    FirstHealthSearchSlice,
    require,
)
from process.vsp_directory_contract import canonical_json

_RESOURCE_BLOCK_SIZE = 500
_EXPECTED_TABLES = frozenset(
    {
        "meta",
        "slices",
        "search_pages",
        "page_provider_keys",
        "provider_network_rows",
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
        network_slug TEXT NOT NULL,
        state_code TEXT NOT NULL,
        total_records INTEGER NOT NULL,
        total_pages INTEGER NOT NULL,
        latest_records INTEGER NOT NULL,
        latest_pages INTEGER NOT NULL,
        drift_events INTEGER NOT NULL DEFAULT 0,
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
    CREATE INDEX idx_fh_page_provider_keys_composite_key
        ON page_provider_keys(composite_key, slice_key)
    """,
    """
    CREATE TABLE provider_network_rows (
        network_slug TEXT NOT NULL,
        composite_key TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        location_id TEXT NOT NULL,
        tin TEXT NOT NULL,
        state_code TEXT NOT NULL,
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
        virtual_care_type TEXT NOT NULL,
        PRIMARY KEY (network_slug, composite_key)
    )
    """,
    """
    CREATE INDEX idx_fh_provider_network_rows_provider_id
        ON provider_network_rows(provider_id)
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
        fetched_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE off_plan_checks (
        check_key TEXT PRIMARY KEY,
        network_slug TEXT NOT NULL,
        zip_code TEXT NOT NULL,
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


_UPSERT_PROVIDER_ROW_SQL = """
INSERT INTO provider_network_rows(
    network_slug, composite_key, provider_id, location_id, tin, state_code,
    provider_type_id, raw_name, practice_name, address_line1, address_line2,
    city, address_state, zip_code, phone, specialties_json, focus_types_json,
    is_pcp, is_virtual, virtual_check, virtual_care_type
)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(network_slug, composite_key) DO UPDATE SET
    provider_type_id=CASE
        WHEN excluded.provider_type_id != '' THEN excluded.provider_type_id
        ELSE provider_network_rows.provider_type_id
    END,
    practice_name=CASE
        WHEN excluded.practice_name != '' THEN excluded.practice_name
        ELSE provider_network_rows.practice_name
    END,
    phone=CASE
        WHEN excluded.phone != '' THEN excluded.phone
        ELSE provider_network_rows.phone
    END,
    virtual_check=CASE
        WHEN excluded.virtual_check != '' THEN excluded.virtual_check
        ELSE provider_network_rows.virtual_check
    END
"""


def _configure_connection(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA temp_store=DEFAULT")
    connection.execute("PRAGMA cache_size=-65536")


def _utc_now():
    return datetime.now(UTC).isoformat()


def expected_slice_page_count(latest_records, latest_pages, drift_events, *, observed_pages=None):
    """Return required pages for a slice's latest record total, reconciling stale drifted high-water marks."""
    records = int(latest_records)
    pages = int(latest_pages)
    if records <= 0 or pages <= 0:
        return 0
    if int(drift_events) <= 0:
        return pages
    target_pages = (
        int(observed_pages)
        if observed_pages is not None and int(observed_pages) > 0
        else (records + PAGE_SIZE - 1) // PAGE_SIZE
    )
    return target_pages if pages > target_pages else pages


def is_initialized_capture(connection):
    """Report whether an existing SQLite database contains the First Health capture schema."""
    found_tables = {
        found[0] for found in connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if not found_tables:
        return False
    require(_EXPECTED_TABLES.issubset(found_tables), "first_health_capture_schema_invalid")
    return True


def _bool_to_int(flag_val):
    if flag_val is None:
        return None
    return 1 if flag_val else 0


def _int_to_bool(flag_int):
    if flag_int is None:
        return None
    return bool(flag_int)


def _provider_row_tuple(search_slice, card):
    return (
        search_slice.network_slug,
        card.composite_key,
        card.provider_id,
        card.location_id,
        card.tin,
        search_slice.state_code,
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


def _detail_tuple(sample_composite_key, detail, sha256_hex, now_iso):
    location_records = [asdict(loc) for loc in detail.locations]
    return (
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
        canonical_json(location_records),
        sha256_hex,
        now_iso,
    )


def _decode_provider_network_entry(columns):
    return {
        "network_slug": columns[0],
        "composite_key": columns[1],
        "provider_id": columns[2],
        "location_id": columns[3],
        "tin": columns[4],
        "state_code": columns[5],
        "provider_type_id": columns[6],
        "raw_name": columns[7],
        "practice_name": columns[8],
        "address_line1": columns[9],
        "address_line2": columns[10],
        "city": columns[11],
        "address_state": columns[12],
        "zip_code": columns[13],
        "phone": columns[14],
        "specialties": tuple(json.loads(columns[15])),
        "focus_types": tuple(json.loads(columns[16])),
        "is_pcp": _int_to_bool(columns[17]),
        "is_virtual": bool(columns[18]),
        "virtual_check": columns[19],
        "virtual_care_type": columns[20],
    }


def _decode_detail_entry(columns):
    if columns[0] is None:
        return {}
    return {
        "provider_id": columns[0],
        "provider_type": columns[1],
        "npi": columns[2],
        "gender": columns[3],
        "accepting_new_patients": _int_to_bool(columns[4]),
        "medical_license": columns[5],
        "practice_name": columns[6],
        "ecp_flag": columns[7],
        "specialties": tuple(json.loads(columns[8])),
        "board_certifications": tuple(json.loads(columns[9])),
        "hospital_affiliations": tuple(json.loads(columns[10])),
        "locations": tuple(json.loads(columns[11])),
    }


class FirstHealthCapture:
    """Durable, batched SQLite checkpoint for resumable multi-network First Health capture."""

    def __init__(self, connection, plan_identity, max_requests, *, is_fresh):
        self.connection = connection
        _configure_connection(connection)
        if is_fresh:
            with connection:
                for statement in _SCHEMA_STATEMENTS:
                    connection.execute(statement)
                connection.executemany(
                    "INSERT INTO meta(key, value) VALUES(?, ?)",
                    (
                        ("plan_identity", canonical_json(plan_identity)),
                        ("max_requests", canonical_json(int(max_requests))),
                    ),
                )
            return
        require(is_initialized_capture(connection), "first_health_capture_schema_invalid")
        stored_identity = self.get_meta("plan_identity")
        require(stored_identity == plan_identity, "first_health_plan_identity_changed")

    def checkpoint_wal(self):
        """Truncate the WAL file periodically so disk usage remains tightly bounded."""
        self.connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def get_meta(self, key):
        """Read one JSON-encoded metadata entry or return None if absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return None if found is None else json.loads(found[0])

    def set_meta(self, key, payload):
        """Persist one JSON-encoded metadata entry atomically."""
        with self.connection:
            self.connection.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, canonical_json(payload)),
            )

    def record_slice(self, search_slice, total_records, total_pages):
        """Register one discovered (network, state) partition and its initial page geometry."""
        status = "empty" if total_records == 0 else "discovered"
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO slices(
                    slice_key, network_slug, state_code,
                    total_records, total_pages, latest_records, latest_pages, drift_events, status, probed_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT(slice_key) DO UPDATE SET
                    total_records=excluded.total_records,
                    total_pages=excluded.total_pages,
                    latest_records=excluded.latest_records,
                    latest_pages=excluded.latest_pages,
                    status=excluded.status,
                    probed_at=excluded.probed_at
                """,
                (
                    search_slice.slice_key,
                    search_slice.network_slug,
                    search_slice.state_code,
                    int(total_records),
                    int(total_pages),
                    int(total_records),
                    int(total_pages),
                    status,
                    _utc_now(),
                ),
            )

    def record_slice_drift(self, slice_key, observed_records, observed_pages):
        """Record an upstream mid-sweep total change so latest_pages tracks latest_records."""
        with self.connection:
            self.connection.execute(
                """
                UPDATE slices
                SET latest_records = ?,
                    latest_pages = ?,
                    drift_events = drift_events + 1
                WHERE slice_key = ?
                """,
                (int(observed_records), int(observed_pages), slice_key),
            )

    def get_slice(self, slice_key):
        """Return slice metadata for one (network, state) key or None if not yet probed."""
        found = self.connection.execute(
            """
            SELECT slice_key, network_slug, state_code,
                   total_records, total_pages, latest_records, latest_pages, drift_events, status
            FROM slices WHERE slice_key = ?
            """,
            (slice_key,),
        ).fetchone()
        if found is None:
            return None
        return {
            "slice": FirstHealthSearchSlice(slice_key=found[0], network_slug=found[1], state_code=found[2]),
            "total_records": int(found[3]),
            "total_pages": int(found[4]),
            "latest_records": int(found[5]),
            "latest_pages": int(found[6]),
            "drift_events": int(found[7]),
            "status": found[8],
        }

    def list_slices(self):
        """Return all discovered (network, state) slices sorted largest-first for balanced scheduling."""
        rows_found = self.connection.execute(
            """
            SELECT slice_key, network_slug, state_code,
                   total_records, total_pages, latest_records, latest_pages, drift_events, status
            FROM slices
            ORDER BY latest_pages DESC, slice_key ASC
            """
        ).fetchall()
        return [
            {
                "slice": FirstHealthSearchSlice(slice_key=entry[0], network_slug=entry[1], state_code=entry[2]),
                "total_records": int(entry[3]),
                "total_pages": int(entry[4]),
                "latest_records": int(entry[5]),
                "latest_pages": int(entry[6]),
                "drift_events": int(entry[7]),
                "status": entry[8],
            }
            for entry in rows_found
        ]

    def completed_page_indices(self, slice_key):
        """Return the set of page indices already persisted for one slice."""
        cursor = self.connection.execute(
            "SELECT page_index FROM search_pages WHERE slice_key = ?",
            (slice_key,),
        )
        return {int(found[0]) for found in cursor.fetchall()}

    def _build_page_batch_tuples(self, page_entries, now_iso):
        page_tuples = []
        key_delete_targets = []
        key_tuples = []
        provider_tuples = []
        for search_slice, page_index, page, sha256_hex in page_entries:
            page_tuples.append(
                (
                    search_slice.slice_key,
                    int(page_index),
                    int(page.total_records),
                    int(page.page_count),
                    len(page.cards),
                    sha256_hex,
                    now_iso,
                )
            )
            key_delete_targets.append((search_slice.slice_key, int(page_index)))
            for card in page.cards:
                key_tuples.append((search_slice.slice_key, int(page_index), card.composite_key))
                provider_tuples.append(_provider_row_tuple(search_slice, card))
        return page_tuples, key_delete_targets, key_tuples, provider_tuples

    def _existing_page_members(self, page_entries):
        existing_pairs = set()
        for search_slice, page_index, _page, _sha256 in page_entries:
            cursor = self.connection.execute(
                "SELECT composite_key FROM page_provider_keys WHERE slice_key = ? AND page_index = ?",
                (search_slice.slice_key, int(page_index)),
            )
            for (composite_key,) in cursor.fetchall():
                existing_pairs.add((search_slice.network_slug, composite_key))
        return existing_pairs

    def _prune_orphaned_provider_rows(self, removed_pairs):
        if not removed_pairs:
            return
        self.connection.executemany(
            """
            DELETE FROM provider_network_rows
            WHERE network_slug = ? AND composite_key = ?
              AND NOT EXISTS (
                  SELECT 1
                  FROM page_provider_keys k
                  JOIN slices s ON s.slice_key = k.slice_key
                  WHERE k.composite_key = provider_network_rows.composite_key
                    AND s.network_slug = provider_network_rows.network_slug
              )
            """,
            sorted(removed_pairs),
        )

    def record_search_pages_batch(self, page_entries):
        """Atomically persist a batch of parsed search pages, key memberships, and provider rows."""
        if not page_entries:
            return
        page_tuples, key_delete_targets, key_tuples, provider_tuples = self._build_page_batch_tuples(
            page_entries, _utc_now()
        )
        new_pairs = {
            (search_slice.network_slug, card.composite_key)
            for search_slice, _page_index, page, _sha in page_entries
            for card in page.cards
        }
        with self.connection:
            removed_pairs = self._existing_page_members(page_entries) - new_pairs
            self.connection.executemany(
                """
                INSERT INTO search_pages(
                    slice_key, page_index, total_records, total_pages, card_count, sha256, fetched_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(slice_key, page_index) DO UPDATE SET
                    total_records=excluded.total_records,
                    total_pages=excluded.total_pages,
                    card_count=excluded.card_count,
                    sha256=excluded.sha256,
                    fetched_at=excluded.fetched_at
                """,
                page_tuples,
            )
            self.connection.executemany(
                "DELETE FROM page_provider_keys WHERE slice_key = ? AND page_index = ?",
                key_delete_targets,
            )
            self.connection.executemany(
                """
                INSERT OR REPLACE INTO page_provider_keys(slice_key, page_index, composite_key)
                VALUES(?, ?, ?)
                """,
                key_tuples,
            )
            self.connection.executemany(_UPSERT_PROVIDER_ROW_SQL, provider_tuples)
            self._prune_orphaned_provider_rows(removed_pairs)

    def record_search_page(self, search_slice, page_index, page, sha256_hex):
        """Persist one validated search page cleanly via the batch path."""
        self.record_search_pages_batch(((search_slice, page_index, page, sha256_hex),))

    def slice_page_card_counts(self, slice_key):
        """Return {page_index: card_count} for every stored page of one slice."""
        cursor = self.connection.execute(
            "SELECT page_index, card_count FROM search_pages WHERE slice_key = ? ORDER BY page_index",
            (slice_key,),
        )
        return {int(found[0]): int(found[1]) for found in cursor.fetchall()}

    def slice_distinct_key_count(self, slice_key):
        """Return the number of distinct provider-location keys stored for one slice."""
        found = self.connection.execute(
            "SELECT COUNT(DISTINCT composite_key) FROM page_provider_keys WHERE slice_key = ?",
            (slice_key,),
        ).fetchone()
        return int(found[0]) if found else 0

    def pending_provider_details(self):
        """Return unique (provider_id, composite_key, virtual_check) tuples missing detail rows."""
        cursor = self.connection.execute(
            """
            SELECT r.provider_id,
                   MIN(
                       (CASE WHEN r.provider_type_id = '2' THEN '1|' ELSE '0|' END)
                       || r.composite_key || char(31) || COALESCE(r.virtual_check, '')
                   )
            FROM provider_network_rows r
            LEFT JOIN provider_details d ON d.provider_id = r.provider_id
            WHERE d.provider_id IS NULL
            GROUP BY r.provider_id
            ORDER BY r.provider_id
            """
        )
        pending_specs = []
        for provider_id, packed_key in cursor.fetchall():
            composite_key, _sep, virtual_check = packed_key[2:].partition("\x1f")
            pending_specs.append((provider_id, composite_key, virtual_check))
        return pending_specs

    def alternate_detail_keys(self, provider_id, exclude_key, exclude_virtual_check="", *, limit=3):
        """Return up to limit distinct alternate (composite_key, virtual_check) pairs, non-hospital first."""
        cursor = self.connection.execute(
            """
            SELECT composite_key, COALESCE(virtual_check, '')
            FROM provider_network_rows
            WHERE provider_id = ?
              AND NOT (composite_key = ? AND COALESCE(virtual_check, '') = ?)
            GROUP BY composite_key, COALESCE(virtual_check, '')
            ORDER BY MIN(CASE WHEN provider_type_id = '2' THEN 1 ELSE 0 END), MIN(provider_type_id), composite_key
            LIMIT ?
            """,
            (provider_id, exclude_key, exclude_virtual_check or "", int(limit)),
        )
        return [(row[0], row[1]) for row in cursor.fetchall()]

    def sample_healthy_detail_key(self):
        """Return one previously served (provider_id, composite_key, virtual_check) control tuple, if any."""
        found = self.connection.execute(
            """
            SELECT d.provider_id, d.sample_composite_key, COALESCE(r.virtual_check, '')
            FROM provider_details d
            LEFT JOIN provider_network_rows r
              ON r.provider_id = d.provider_id AND r.composite_key = d.sample_composite_key
            WHERE substr(d.sha256, 1, length(?)) != ?
            LIMIT 1
            """,
            (UNAVAILABLE_DETAIL_SHA256_PREFIX, UNAVAILABLE_DETAIL_SHA256_PREFIX),
        ).fetchone()
        return None if found is None else (found[0], found[1], found[2] or "")

    def unavailable_detail_count(self):
        """Return count of providers whose detail endpoint deterministically returned an upstream error JSON."""
        return int(
            self.connection.execute(
                "SELECT COUNT(*) FROM provider_details WHERE substr(sha256, 1, length(?)) = ?",
                (UNAVAILABLE_DETAIL_SHA256_PREFIX, UNAVAILABLE_DETAIL_SHA256_PREFIX),
            ).fetchone()[0]
        )

    def record_provider_details_batch(self, detail_entries):
        """Persist a batch of validated GetDetailedProviderInfo rows atomically."""
        if not detail_entries:
            return
        now_iso = _utc_now()
        tuples = [
            _detail_tuple(sample_key, detail, sha256_hex, now_iso) for sample_key, detail, sha256_hex in detail_entries
        ]
        with self.connection:
            self.connection.executemany(
                """
                INSERT INTO provider_details(
                    provider_id, sample_composite_key, provider_type, npi, gender,
                    accepting_new_patients, medical_license, practice_name, ecp_flag,
                    specialties_json, board_certifications_json, hospital_affiliations_json,
                    locations_json, sha256, fetched_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    fetched_at=excluded.fetched_at
                """,
                tuples,
            )

    def record_provider_detail(self, sample_composite_key, detail, sha256_hex):
        """Persist one validated provider detail via the batch path."""
        self.record_provider_details_batch(((sample_composite_key, detail, sha256_hex),))

    def has_network_composite_key(self, network_slug, composite_key):
        """Check membership of one composite key in one network via primary-key index lookup."""
        found = self.connection.execute(
            "SELECT 1 FROM provider_network_rows WHERE network_slug = ? AND composite_key = ? LIMIT 1",
            (network_slug, composite_key),
        ).fetchone()
        return found is not None

    def completed_off_plan_keys(self):
        """Return already-completed off-plan check keys (`network_slug|zip_code`)."""
        cursor = self.connection.execute("SELECT check_key FROM off_plan_checks")
        return {found[0] for found in cursor.fetchall()}

    def record_off_plan_check(self, network_slug, zip_code, returned_rows, total_records, missing_ids):
        """Persist one off-plan ZCTA completeness probe result."""
        check_key = f"{network_slug}|{zip_code}"
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO off_plan_checks(
                    check_key, network_slug, zip_code, returned_rows, total_records, missing_ids_json, checked_at
                )
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(check_key) DO UPDATE SET
                    returned_rows=excluded.returned_rows,
                    total_records=excluded.total_records,
                    missing_ids_json=excluded.missing_ids_json,
                    checked_at=excluded.checked_at
                """,
                (
                    check_key,
                    network_slug,
                    zip_code,
                    int(returned_rows),
                    int(total_records),
                    canonical_json(sorted(missing_ids)),
                    _utc_now(),
                ),
            )

    def off_plan_summary(self):
        """Aggregate off-plan ZCTA probe completeness across all checked networks."""
        cursor = self.connection.execute(
            "SELECT network_slug, zip_code, returned_rows, total_records, missing_ids_json "
            "FROM off_plan_checks ORDER BY network_slug, zip_code"
        )
        checks_count = 0
        total_checked_rows = 0
        missing_keys = set()
        for network_slug, _zip_code, returned_rows, _total_records, missing_json in cursor.fetchall():
            checks_count += 1
            total_checked_rows += int(returned_rows)
            for missing_key in json.loads(missing_json):
                missing_keys.add(f"{network_slug}|{missing_key}")
        return {
            "checks_count": checks_count,
            "checked_rows": total_checked_rows,
            "missing_row_count": len(missing_keys),
        }

    def iter_provider_groups(self):
        """Stream (provider_id, detail_dict, rows_list) ordered by provider_id with O(1) detail RAM."""
        cursor = self.connection.execute(
            """
            SELECT
                r.network_slug, r.composite_key, r.provider_id, r.location_id, r.tin, r.state_code,
                r.provider_type_id, r.raw_name, r.practice_name, r.address_line1, r.address_line2,
                r.city, r.address_state, r.zip_code, r.phone, r.specialties_json, r.focus_types_json,
                r.is_pcp, r.is_virtual, r.virtual_check, r.virtual_care_type,
                d.provider_id, d.provider_type, d.npi, d.gender, d.accepting_new_patients,
                d.medical_license, d.practice_name, d.ecp_flag, d.specialties_json,
                d.board_certifications_json, d.hospital_affiliations_json, d.locations_json
            FROM provider_network_rows r
            LEFT JOIN provider_details d ON d.provider_id = r.provider_id
            WHERE EXISTS (
                SELECT 1
                FROM page_provider_keys k
                JOIN slices s ON s.slice_key = k.slice_key
                WHERE k.composite_key = r.composite_key
                  AND s.network_slug = r.network_slug
            )
            ORDER BY r.provider_id, r.network_slug, r.composite_key
            """
        )
        current_pid = None
        current_detail_by_field = {}
        current_rows = []
        for columns in cursor:
            pid = columns[2]
            if current_pid is not None and pid != current_pid:
                yield current_pid, current_detail_by_field, current_rows
                current_rows = []
            if pid != current_pid:
                current_pid = pid
                current_detail_by_field = _decode_detail_entry(columns[21:])
            current_rows.append(_decode_provider_network_entry(columns[:21]))
        if current_pid is not None:
            yield current_pid, current_detail_by_field, current_rows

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
        self.checkpoint_wal()

    def iter_resources(self):
        """Yield staged normalized Plan-Net M5 resources in deterministic block order."""
        cursor = self.connection.execute("SELECT payload_zlib FROM resource_blocks ORDER BY block_index")
        for (compressed,) in cursor:
            yield from json.loads(zlib.decompress(compressed).decode("utf-8"))

    def expected_slice_pages(self, slice_key, latest_records, latest_pages, drift_events):
        """Return required pages for one slice using stored search-page geometry when reconciling drift."""
        records = int(latest_records)
        pages = int(latest_pages)
        drift = int(drift_events)
        observed_pages = None
        if drift > 0 and records > 0 and pages > (records + PAGE_SIZE - 1) // PAGE_SIZE:
            found = self.connection.execute(
                "SELECT MAX(total_pages) FROM search_pages WHERE slice_key = ? AND total_records = ?",
                (slice_key, records),
            ).fetchone()
            if found and found[0] is not None:
                observed_pages = int(found[0])
        return expected_slice_page_count(records, pages, drift, observed_pages=observed_pages)

    def progress(self):
        """Return compact capture progress counters for run telemetry."""
        pages_fetched = int(self.connection.execute("SELECT COUNT(*) FROM search_pages").fetchone()[0])
        pages_expected = sum(
            self.expected_slice_pages(slice_key, rec, pages, drift)
            for slice_key, rec, pages, drift in self.connection.execute(
                "SELECT slice_key, latest_records, latest_pages, drift_events FROM slices"
            ).fetchall()
        )
        rows_captured = int(self.connection.execute("SELECT COUNT(*) FROM provider_network_rows").fetchone()[0])
        unique_providers = int(
            self.connection.execute("SELECT COUNT(DISTINCT provider_id) FROM provider_network_rows").fetchone()[0]
        )
        details_unavailable = self.unavailable_detail_count()
        details_total = int(self.connection.execute("SELECT COUNT(*) FROM provider_details").fetchone()[0])
        return {
            "pages_fetched": pages_fetched,
            "pages_expected": pages_expected,
            "provider_rows_captured": rows_captured,
            "unique_providers": unique_providers,
            "details_fetched": max(0, details_total - details_unavailable),
            "details_unavailable": details_unavailable,
        }

    def summary(self, resource_types=RESOURCE_TYPES):
        """Return final capture and staging proof metrics."""
        telemetry_by_field = self.get_meta("normalization_telemetry") or {}
        counts_by_family = telemetry_by_field.get("resource_counts") or dict.fromkeys(resource_types, 0)
        network_rows_cursor = self.connection.execute(
            "SELECT network_slug, COUNT(*) FROM provider_network_rows GROUP BY network_slug ORDER BY network_slug"
        )
        return {
            **self.progress(),
            "slices_count": int(self.connection.execute("SELECT COUNT(*) FROM slices").fetchone()[0]),
            "network_row_counts": {slug: int(cnt) for slug, cnt in network_rows_cursor.fetchall()},
            "resource_counts": {family: int(counts_by_family.get(family, 0)) for family in resource_types},
        }
