# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durably retain Davis Vision locator exchanges, detail queue state, and FHIR resource blocks."""

import json
import sqlite3
import zlib
from collections import Counter
from itertools import batched

from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

_KEEP_ROW_KEYS = (
    "AffiliationCode",
    "AltLanguages",
    "City",
    "County",
    "DisplayName",
    "FullName",
    "GenderCode",
    "Group",
    "HandiCapAccess",
    "Location",
    "Panelcode",
    "ProviderAssociateNumber",
    "ProviderDbaName",
    "ProviderFullName",
    "ProviderListIndicator",
    "ProviderNumber",
    "ProviderPhone",
    "ProviderPrimaryAddress1",
    "ProviderPrimaryAddress2",
    "ProviderPrimaryAddress3",
    "ProviderType",
    "Retail",
    "ServiceCode",
    "ServiceDescription",
    "State",
    "StateLicense",
    "StatusCode",
    "StreetAddress",
    "Title",
    "ZipCode",
)


def _configure_sqlite_connection(connection):
    databases = connection.execute("PRAGMA database_list").fetchall()
    if not databases or not databases[0][2]:
        return
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA busy_timeout=10000")
    connection.execute("PRAGMA cache_size=-65536")


def _is_compatible_scope(stored_scope, incoming_scope):
    if stored_scope == incoming_scope:
        return True
    try:
        stored_parts = strict_json(stored_scope)
        incoming_parts = strict_json(incoming_scope)
        if not (isinstance(stored_parts, list) and isinstance(incoming_parts, list)):
            return False
        if len(stored_parts) != 2 or len(incoming_parts) != 2 or stored_parts[0] != incoming_parts[0]:
            return False
        stored_plan = strict_json(stored_parts[1])
        incoming_plan = strict_json(incoming_parts[1])
        if not (isinstance(stored_plan, dict) and isinstance(incoming_plan, dict)):
            return False
        return (
            stored_plan.get("version") == incoming_plan.get("version")
            and stored_plan.get("jurisdictions") == incoming_plan.get("jurisdictions")
            and stored_plan.get("off_plan_zip_sample_size") == incoming_plan.get("off_plan_zip_sample_size")
        )
    except KeyError, TypeError, ValueError:
        return False


def clean_text(entry_by_field, field):
    """Validate and trim a bounded string field on a publisher payload."""
    raw_val = entry_by_field.get(field)
    if raw_val is None:
        return ""
    if not isinstance(raw_val, str) or len(raw_val) > 4096:
        raise ValueError("davis_vision_directory_text_invalid")
    return raw_val.strip()


def sanitize_search_row(raw_entry):
    """Validate required identity keys and retain relevant search row fields."""
    if not isinstance(raw_entry, dict):
        raise ValueError("davis_vision_directory_row_invalid")
    provider_number = clean_text(raw_entry, "ProviderNumber")
    associate_number = clean_text(raw_entry, "ProviderAssociateNumber")
    state = clean_text(raw_entry, "State").upper()
    group_code = clean_text(raw_entry, "Group").upper()
    panel_code = clean_text(raw_entry, "Panelcode").upper()
    if not (provider_number and associate_number and len(state) == 2 and state.isalpha() and group_code and panel_code):
        raise ValueError("davis_vision_directory_row_invalid")
    cleaned_by_field = {key: raw_entry.get(key) for key in _KEEP_ROW_KEYS if key in raw_entry}
    cleaned_by_field["ProviderNumber"] = provider_number
    cleaned_by_field["ProviderAssociateNumber"] = associate_number
    cleaned_by_field["State"] = state
    cleaned_by_field["Group"] = group_code
    cleaned_by_field["Panelcode"] = panel_code
    return cleaned_by_field


def is_initialized_capture(connection):
    """Return True when the SQLite database already holds a committed edition header."""
    has_edition = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='edition'").fetchone()
    if not has_edition:
        return False
    return connection.execute("SELECT count(*) FROM edition").fetchone()[0] == 1


def _create_schema(connection, scope):
    connection.executescript("""
        BEGIN IMMEDIATE;
        CREATE TABLE edition (
            scope TEXT NOT NULL,
            attempts INTEGER NOT NULL,
            edition_date_start TEXT,
            edition_date_end TEXT
        );
        CREATE TABLE request (
            kind TEXT NOT NULL,
            payload TEXT NOT NULL,
            status TEXT NOT NULL,
            body BLOB,
            PRIMARY KEY (kind, payload)
        ) WITHOUT ROWID;
        CREATE INDEX pending_request ON request (kind, status, payload);
        CREATE TABLE attempts (
            kind TEXT PRIMARY KEY,
            amount INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE provider_row (
            provider_number TEXT NOT NULL,
            associate_number TEXT NOT NULL,
            state TEXT NOT NULL,
            payload BLOB NOT NULL,
            PRIMARY KEY (provider_number, associate_number)
        ) WITHOUT ROWID;
        CREATE INDEX provider_row_state ON provider_row (state);
        CREATE TABLE window_audit (
            window_key TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            reason TEXT,
            row_count INTEGER NOT NULL,
            split_into INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE resource_block (
            block_index INTEGER PRIMARY KEY,
            body BLOB NOT NULL
        );
        CREATE TABLE resource_count (
            family TEXT PRIMARY KEY,
            amount INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE capture_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        ) WITHOUT ROWID;
    """)
    with connection:
        connection.execute("INSERT INTO edition VALUES (?, 0, NULL, NULL)", (scope,))


def _compress_bytes(raw_bytes):
    return zlib.compress(raw_bytes, level=1)


def _decompress_bytes(blob):
    return zlib.decompress(blob)


def _pack_resource_blocks(resources):
    """Serialize and zlib-compress FHIR resources in sorted 512-item JSONL chunks."""
    counts_by_family = Counter()
    blocks = []
    pending_items = []
    prev_key = None
    iterator = iter(resources)
    for res_by_field in iterator:
        key = (res_by_field["resourceType"], res_by_field["id"])
        counts_by_family[key[0]] += 1
        line_text = canonical_json(res_by_field)
        if prev_key is not None and key < prev_key:
            return _repack_unsorted_blocks(blocks, pending_items, (key, line_text), iterator, counts_by_family)
        prev_key = key
        pending_items.append(line_text)
        if len(pending_items) >= 512:
            blocks.append(_compress_bytes("\n".join(pending_items).encode()))
            pending_items.clear()
    if pending_items:
        blocks.append(_compress_bytes("\n".join(pending_items).encode()))
    return blocks, counts_by_family


def _repack_unsorted_blocks(prior_blocks, pending_items, current_item, remaining_iter, counts_by_family):
    all_items = []
    for compressed_block in prior_blocks:
        for line_text in zlib.decompress(compressed_block).decode().split("\n"):
            parsed_by_field = strict_json(line_text)
            all_items.append(((parsed_by_field["resourceType"], parsed_by_field["id"]), line_text))
    for line_text in pending_items:
        parsed_by_field = strict_json(line_text)
        all_items.append(((parsed_by_field["resourceType"], parsed_by_field["id"]), line_text))
    all_items.append(current_item)
    for res_by_field in remaining_iter:
        key = (res_by_field["resourceType"], res_by_field["id"])
        counts_by_family[key[0]] += 1
        all_items.append((key, canonical_json(res_by_field)))
    all_items.sort(key=lambda pair: pair[0])
    sorted_blocks = [
        _compress_bytes("\n".join(line for _k, line in chunk).encode()) for chunk in batched(all_items, 512)
    ]
    return sorted_blocks, counts_by_family


class DavisVisionCapture:
    """Retain request outcomes, deduplicated provider rows, detail queue state, and FHIR blocks."""

    def __init__(self, connection, scope, budget, *, is_fresh):
        self.db = connection
        self.budget = budget
        _configure_sqlite_connection(self.db)
        if is_fresh:
            _create_schema(self.db, scope)
        stored_scopes = self.db.execute("SELECT scope FROM edition").fetchall()
        if len(stored_scopes) != 1 or not _is_compatible_scope(stored_scopes[0][0], scope):
            raise ValueError("davis_vision_directory_retained_scope_changed")
        if not is_fresh:
            self.release_interrupted_sends()

    def set_edition_date(self, field, value):
        """Record start or end listing date observed from GetTableColumnData."""
        if field not in {"edition_date_start", "edition_date_end"}:
            raise ValueError("davis_vision_directory_edition_field_invalid")
        with self.db:
            if field == "edition_date_start":
                self.db.execute(
                    "UPDATE edition SET edition_date_start=COALESCE(edition_date_start, ?)",
                    (value,),
                )
            else:
                self.db.execute("UPDATE edition SET edition_date_end=?", (value,))

    def edition_dates(self):
        """Return (edition_date_start, edition_date_end)."""
        return self.db.execute("SELECT edition_date_start, edition_date_end FROM edition").fetchone()

    def lookup(self, kind, key):
        """Return retained decompressed response bytes for a completed request."""
        row = self.db.execute(
            "SELECT body FROM request WHERE kind=? AND payload=? AND status IN ('received', 'projected') AND body IS NOT NULL",
            (kind, key),
        ).fetchone()
        return _decompress_bytes(row[0]) if row is not None else None

    def reserve(self, kind, key):
        """Charge the request budget before contacting the origin."""
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO request VALUES (?, ?, 'pending', NULL)", (kind, key))
            if not self.db.execute(
                "UPDATE request SET status='sent' WHERE kind=? AND payload=? AND status='pending'",
                (kind, key),
            ).rowcount:
                raise ValueError("davis_vision_directory_request_outcome_unresolved")
            if not self.db.execute(
                "UPDATE edition SET attempts=attempts+1 WHERE attempts < ?",
                (self.budget,),
            ).rowcount:
                raise ValueError("davis_vision_directory_request_budget_exhausted")
            self.db.execute(
                "INSERT INTO attempts VALUES (?, 1) ON CONFLICT(kind) DO UPDATE SET amount=amount+1",
                (kind,),
            )

    def store(self, kind, key, raw_bytes):
        """Persist compressed origin bytes and transition the request to received."""
        with self.db:
            updated = self.db.execute(
                "UPDATE request SET status='received', body=? WHERE kind=? AND payload=? AND status='sent'",
                (_compress_bytes(raw_bytes), kind, key),
            ).rowcount
            if not updated:
                raise ValueError("davis_vision_directory_request_not_reserved")

    def release_transient(self, kind, key):
        """Return an unsuccessful in-flight attempt back to pending."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE kind=? AND payload=? AND status='sent' AND body IS NULL",
                (kind, key),
            )

    def mark_superseded(self, kind, key):
        """Mark a failed or split search/filter request superseded so it is not left pending."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='superseded' WHERE kind=? AND payload=? AND status IN ('pending', 'sent', 'received')",
                (kind, key),
            )

    def is_superseded(self, kind, key):
        """Return True when a prior attempt permanently superseded this request key."""
        return bool(
            self.db.execute(
                "SELECT 1 FROM request WHERE kind=? AND payload=? AND status='superseded' LIMIT 1",
                (kind, key),
            ).fetchone()
        )

    def release_interrupted_sends(self):
        """Recover in-flight requests interrupted by a worker restart."""
        with self.db:
            self.db.execute("UPDATE request SET status='pending' WHERE status='sent' AND body IS NULL")

    def attempt_count(self):
        """Return total charged origin attempts."""
        return self.db.execute("SELECT attempts FROM edition").fetchone()[0]

    def record_provider_rows(self, cleaned_rows):
        """Deduplicate search rows by (ProviderNumber, ProviderAssociateNumber) and enqueue details."""
        row_params = []
        detail_params = []
        for entry_by_field in cleaned_rows:
            pnum = entry_by_field["ProviderNumber"]
            anum = entry_by_field["ProviderAssociateNumber"]
            state = entry_by_field["State"]
            compressed = _compress_bytes(canonical_json(entry_by_field).encode())
            row_params.append((pnum, anum, state, compressed))
            detail_params.append((canonical_json({"ProviderNumber": pnum, "ProviderAssociateNumber": anum}),))
        if not row_params:
            return
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO provider_row VALUES (?, ?, ?, ?)",
                row_params,
            )
            self.db.executemany(
                "INSERT OR IGNORE INTO request VALUES ('detail', ?, 'pending', NULL)",
                detail_params,
            )

    def has_provider_pair(self, provider_number, associate_number):
        """Return True when the (ProviderNumber, ProviderAssociateNumber) pair was captured."""
        return bool(
            self.db.execute(
                "SELECT 1 FROM provider_row WHERE provider_number=? AND associate_number=? LIMIT 1",
                (provider_number, associate_number),
            ).fetchone()
        )

    def pending_detail_batch(self, after, limit):
        """Read indexed pending detail keys in keyset order."""
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='pending' AND payload>? "
            "ORDER BY payload LIMIT ?",
            (after, limit),
        ).fetchall()

    def received_detail_batch(self, limit):
        """Read retained detail keys awaiting projection validation."""
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='received' ORDER BY payload LIMIT ?",
            (limit,),
        ).fetchall()

    def mark_detail_projected(self, key):
        """Transition a validated detail response from received to projected."""
        with self.db:
            if not self.db.execute(
                "UPDATE request SET status='projected' WHERE kind='detail' AND payload=? AND status='received'",
                (key,),
            ).rowcount:
                raise ValueError("davis_vision_directory_detail_not_received")

    def detail_queue_counts(self):
        """Return counts of detail requests grouped by status."""
        counts_by_status = {"pending": 0, "sent": 0, "received": 0, "projected": 0}
        for status, amount in self.db.execute(
            "SELECT status, count(*) FROM request WHERE kind='detail' GROUP BY status"
        ):
            counts_by_status[status] = amount
        return counts_by_status

    def iter_provider_rows(self):
        """Yield deduplicated search rows in deterministic (ProviderNumber, ProviderAssociateNumber) order."""
        cursor = self.db.execute("SELECT payload FROM provider_row ORDER BY provider_number, associate_number")
        for (blob,) in cursor:
            yield json.loads(_decompress_bytes(blob))

    def lookup_detail(self, provider_number, associate_number):
        """Return parsed detail JSON for a projected or received pair, or None."""
        key = canonical_json({"ProviderNumber": provider_number, "ProviderAssociateNumber": associate_number})
        raw = self.lookup("detail", key)
        return json.loads(raw) if raw is not None else None

    def provider_row_count(self):
        """Return total unique (ProviderNumber, ProviderAssociateNumber) pairs."""
        return self.db.execute("SELECT count(*) FROM provider_row").fetchone()[0]

    def record_window(self, window_key, status, *, reason=None, row_count=0, split_into=0):
        """Record the outcome of a planned state, county, city, or fallback window."""
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO window_audit VALUES (?, ?, ?, ?, ?)",
                (window_key, status, reason, int(row_count), int(split_into)),
            )

    def window_status(self, window_key):
        """Return the recorded status ('accepted', 'split', 'failed') for a window, or None."""
        row = self.db.execute("SELECT status FROM window_audit WHERE window_key=?", (window_key,)).fetchone()
        return row[0] if row is not None else None

    def window_summary(self):
        """Summarize window audit outcomes."""
        by_status = dict(self.db.execute("SELECT status, count(*) FROM window_audit GROUP BY status"))
        split_keys = [
            key
            for (key,) in self.db.execute(
                "SELECT window_key FROM window_audit WHERE status='split' ORDER BY window_key"
            )
        ]
        failed_keys = [
            key
            for (key,) in self.db.execute(
                "SELECT window_key FROM window_audit WHERE status='failed' ORDER BY window_key"
            )
        ]
        return {"counts": by_status, "split_windows": split_keys, "failed_windows": failed_keys}

    def has_resource_blocks(self):
        """Return True when normalized FHIR resource blocks are already staged in SQLite."""
        return bool(self.db.execute("SELECT 1 FROM resource_count LIMIT 1").fetchone())

    def set_meta(self, key, value_by_field):
        """Persist non-sensitive normalization or proof metadata in SQLite."""
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO capture_meta VALUES (?, ?)",
                (key, canonical_json(value_by_field)),
            )

    def get_meta(self, key):
        """Load persisted metadata JSON by key, or None."""
        row = self.db.execute("SELECT value FROM capture_meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row is not None else None

    def store_resource_blocks(self, resources):
        """Stage normalized FHIR resources into compressed SQLite blocks."""
        blocks, counts_by_family = _pack_resource_blocks(resources)
        with self.db:
            self.db.execute("DELETE FROM resource_block")
            self.db.execute("DELETE FROM resource_count")
            self.db.executemany(
                "INSERT INTO resource_block VALUES (?, ?)",
                enumerate(blocks),
            )
            self.db.executemany(
                "INSERT INTO resource_count VALUES (?, ?)",
                counts_by_family.items(),
            )
        return dict(counts_by_family)

    def iter_resources(self):
        """Yield normalized FHIR resources in canonical family and ID order."""
        for (blob,) in self.db.execute("SELECT body FROM resource_block ORDER BY block_index"):
            for line_text in zlib.decompress(blob).decode().split("\n"):
                yield json.loads(line_text)

    def resource_counts(self, families):
        """Return staged row counts for every expected M5 resource family."""
        counts_by_family = dict.fromkeys(families, 0)
        counts_by_family.update(self.db.execute("SELECT family, amount FROM resource_count"))
        return counts_by_family

    def progress(self):
        """Return non-sensitive progress telemetry."""
        return {
            "origin_requests_by_kind": dict(self.db.execute("SELECT kind, amount FROM attempts")),
            "captured_provider_rows": self.provider_row_count(),
            "detail_queue": self.detail_queue_counts(),
        }

    def summary(self, families):
        """Verify capture and detail completeness and return the acquisition proof summary."""
        if self.db.execute("SELECT 1 FROM window_audit WHERE status='failed' LIMIT 1").fetchone():
            raise ValueError("davis_vision_directory_window_incomplete")
        if self.db.execute("SELECT 1 FROM request WHERE status IN ('pending', 'sent') LIMIT 1").fetchone():
            raise ValueError("davis_vision_directory_request_outcome_unresolved")
        if self.db.execute("SELECT 1 FROM request WHERE kind='detail' AND status != 'projected' LIMIT 1").fetchone():
            raise ValueError("davis_vision_directory_detail_unprojected")
        if not self.has_resource_blocks():
            raise ValueError("davis_vision_directory_resources_unprepared")
        start_date, end_date = self.edition_dates()
        return {
            **self.progress(),
            "edition_date_start": start_date,
            "edition_date_end": end_date,
            "edition_date_changed": bool(start_date and end_date and start_date != end_date),
            "origin_requests": self.attempt_count(),
            "requests_by_kind": dict(self.db.execute("SELECT kind, count(*) FROM request GROUP BY kind")),
            "windows": self.window_summary(),
            "resource_counts": self.resource_counts(families),
        }
