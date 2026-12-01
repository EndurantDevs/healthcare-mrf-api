# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durably retain Superior Vision locator exchanges, office/clinician memberships, and FHIR blocks."""

import json
import math
import re
import zlib
from collections import Counter
from itertools import batched

from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

NETWORK_SPECS = (
    ("S", "superior-vision-network-national", "Superior National"),
    ("SVBV", "superior-vision-network-select", "Superior Select"),
    ("SVWI", "superior-vision-network-select-midwest", "Superior Select Midwest"),
    ("SVTX", "superior-vision-network-select-southwest", "Superior Select Southwest"),
)
NETWORK_CODES = tuple(spec[0] for spec in NETWORK_SPECS)
NETWORK_SPEC_BY_CODE = {spec[0]: spec for spec in NETWORK_SPECS}

_KEEP_OFFICE_FIELDS = (
    "OfficeId",
    "OfficeName",
    "PracticeName",
    "Address1",
    "Address2",
    "City",
    "State",
    "Zip",
    "County",
    "ContactPhone",
    "ContactExt",
    "LATITUDE",
    "LONGITUDE",
    "WheelchairAccess",
    "OfficeHours",
    "ExtendedOfficeHours",
    "ExamOnly",
    "IsPediatricProvider",
    "Services",
    "IsSafetyEyewear",
    "IsExclusiveCollection",
    "IsTelService",
)
_KEEP_CLINICIAN_FIELDS = (
    "ProviderId",
    "ProviderFirstName",
    "ProviderLastName",
    "ProviderType",
    "ProviderEntityType",
    "ShowInWebDirectory",
    "ProviderSpecialtyPrimary",
    "ProviderSpecialtyOther",
    "ProviderSex",
    "LanguagesSpoken",
    "PrimaryLicenseNumber",
    "ProviderTelService",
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
            and set(incoming_plan.get("networks") or ()) <= set(stored_plan.get("networks") or ())
        )
    except KeyError, TypeError, ValueError:
        return False


def clean_text(entry_by_field, field):
    """Validate and trim a bounded string field on a publisher payload."""
    raw_field = entry_by_field.get(field)
    if raw_field is None:
        return ""
    if not isinstance(raw_field, str) or len(raw_field) > 4096:
        raise ValueError("superior_vision_directory_text_invalid")
    return raw_field.strip()


def require_digits_id(entry_by_field, field):
    """Require a positive numeric publisher identifier as canonical digits."""
    raw_field = entry_by_field.get(field)
    text_field = str(raw_field).strip() if type(raw_field) in (int, str) else ""
    if not re.fullmatch(r"[0-9]{1,32}", text_field) or text_field == "0":
        raise ValueError("superior_vision_directory_publisher_id_invalid")
    return text_field


def _valid_coord(raw_coord, bound):
    if raw_coord in (None, "") or type(raw_coord) not in (int, float, str):
        return None
    try:
        coord_val = float(raw_coord)
    except ValueError, OverflowError:
        return None
    if not (math.isfinite(coord_val) and -bound <= coord_val <= bound):
        return None
    return coord_val


def _clean_services(raw_office):
    services = []
    seen_codes = set()
    raw_list = raw_office.get("Services")
    if isinstance(raw_list, list):
        for svc_entry in raw_list:
            if not isinstance(svc_entry, dict):
                continue
            code = clean_text(svc_entry, "Code").upper()
            name = clean_text(svc_entry, "Name")
            if code and code not in seen_codes:
                seen_codes.add(code)
                services.append({"Code": code, "Name": name})
    for idx in range(1, 6):
        code = clean_text(raw_office, f"AdditionalService{idx}").upper()
        name = clean_text(raw_office, f"AdditionalService{idx}Name")
        if code and code not in seen_codes:
            seen_codes.add(code)
            services.append({"Code": code, "Name": name})
    services.sort(key=lambda entry: entry["Code"])
    return services


def _clean_hours(raw_office):
    raw_hours = raw_office.get("OfficeHours")
    if not isinstance(raw_hours, list):
        return []
    cleaned_hours = []
    for hour_entry in raw_hours:
        if not isinstance(hour_entry, dict):
            continue
        day = clean_text(hour_entry, "Day")
        start_time = clean_text(hour_entry, "StartTime")
        end_time = clean_text(hour_entry, "EndTime")
        if day and start_time and end_time:
            cleaned_hours.append({"Day": day, "StartTime": start_time, "EndTime": end_time})
    return cleaned_hours


def _sanitize_office(raw_office):
    if not isinstance(raw_office, dict):
        raise ValueError("superior_vision_directory_office_invalid")
    office_id = require_digits_id(raw_office, "OfficeId")
    state = clean_text(raw_office, "State").upper()
    addr1 = clean_text(raw_office, "Address1")
    city = clean_text(raw_office, "City")
    zip_digits = re.sub(r"\D", "", clean_text(raw_office, "Zip"))
    if not (addr1 and city and re.fullmatch(r"[A-Z]{2}", state) and len(zip_digits) >= 5):
        raise ValueError("superior_vision_directory_address_invalid")
    lat_val = _valid_coord(raw_office.get("LATITUDE"), 90.0)
    lon_val = _valid_coord(raw_office.get("LONGITUDE"), 180.0)
    if lat_val is None or lon_val is None or (lat_val == 0.0 and lon_val == 0.0):
        lat_val = lon_val = None
    cleaned_by_field = {key: raw_office.get(key) for key in _KEEP_OFFICE_FIELDS if key in raw_office}
    cleaned_by_field["OfficeId"] = office_id
    cleaned_by_field["OfficeName"] = clean_text(raw_office, "OfficeName")
    cleaned_by_field["PracticeName"] = clean_text(raw_office, "PracticeName")
    cleaned_by_field["Address1"] = addr1
    cleaned_by_field["Address2"] = clean_text(raw_office, "Address2")
    cleaned_by_field["City"] = city
    cleaned_by_field["State"] = state
    cleaned_by_field["Zip"] = zip_digits
    cleaned_by_field["County"] = clean_text(raw_office, "County")
    cleaned_by_field["ContactPhone"] = clean_text(raw_office, "ContactPhone")
    cleaned_by_field["ContactExt"] = clean_text(raw_office, "ContactExt")
    cleaned_by_field["LATITUDE"] = lat_val
    cleaned_by_field["LONGITUDE"] = lon_val
    cleaned_by_field["WheelchairAccess"] = clean_text(raw_office, "WheelchairAccess").upper()
    cleaned_by_field["Services"] = _clean_services(raw_office)
    cleaned_by_field["OfficeHours"] = _clean_hours(raw_office)
    return cleaned_by_field


def _is_directory_visible(raw_clinician):
    flag = raw_clinician.get("ShowInWebDirectory")
    if flag is False:
        return False
    if isinstance(flag, str) and flag.strip().upper() in {"N", "NO", "FALSE", "0"}:
        return False
    return True


def _sanitize_clinician(raw_clinician):
    if not isinstance(raw_clinician, dict):
        raise ValueError("superior_vision_directory_clinician_invalid")
    if not _is_directory_visible(raw_clinician):
        return None
    provider_id = require_digits_id(raw_clinician, "ProviderId")
    first_name = clean_text(raw_clinician, "ProviderFirstName")
    last_name = clean_text(raw_clinician, "ProviderLastName")
    if not (first_name or last_name):
        raise ValueError("superior_vision_directory_clinician_name_missing")
    raw_langs = raw_clinician.get("LanguagesSpoken")
    languages = (
        sorted({lang.strip() for lang in raw_langs if isinstance(lang, str) and lang.strip()})
        if isinstance(raw_langs, list)
        else []
    )
    cleaned_by_field = {key: raw_clinician.get(key) for key in _KEEP_CLINICIAN_FIELDS if key in raw_clinician}
    cleaned_by_field["ProviderId"] = provider_id
    cleaned_by_field["ProviderFirstName"] = first_name
    cleaned_by_field["ProviderLastName"] = last_name
    cleaned_by_field["ProviderType"] = clean_text(raw_clinician, "ProviderType").upper()
    cleaned_by_field["ProviderSpecialtyPrimary"] = clean_text(raw_clinician, "ProviderSpecialtyPrimary")
    cleaned_by_field["ProviderSpecialtyOther"] = clean_text(raw_clinician, "ProviderSpecialtyOther")
    cleaned_by_field["ProviderSex"] = clean_text(raw_clinician, "ProviderSex").upper()
    cleaned_by_field["PrimaryLicenseNumber"] = clean_text(raw_clinician, "PrimaryLicenseNumber")
    cleaned_by_field["LanguagesSpoken"] = languages
    cleaned_by_field["ShowInWebDirectory"] = "Y"
    return cleaned_by_field


def sanitize_medimart_entry(raw_entry):
    """Validate and strip query-relative fields from one Medimart provider entry."""
    if not isinstance(raw_entry, dict):
        raise ValueError("superior_vision_directory_entry_invalid")
    office = _sanitize_office(raw_entry.get("Office"))
    raw_clinicians = raw_entry.get("Providers")
    if raw_clinicians is None:
        raw_clinicians = []
    if not isinstance(raw_clinicians, list):
        raise ValueError("superior_vision_directory_clinician_list_invalid")
    clinicians = []
    for raw_clinician in raw_clinicians:
        cleaned_clinician = _sanitize_clinician(raw_clinician)
        if cleaned_clinician is not None:
            clinicians.append(cleaned_clinician)
    return office, clinicians


def _merge_office_entries(prior_office, incoming_office):
    merged_by_field = dict(prior_office)
    for field in ("OfficeName", "PracticeName", "Address2", "County", "ContactPhone", "ContactExt", "WheelchairAccess"):
        if not merged_by_field.get(field) and incoming_office.get(field):
            merged_by_field[field] = incoming_office[field]
    if merged_by_field.get("LATITUDE") is None and incoming_office.get("LATITUDE") is not None:
        merged_by_field["LATITUDE"] = incoming_office["LATITUDE"]
        merged_by_field["LONGITUDE"] = incoming_office["LONGITUDE"]
    if not merged_by_field.get("OfficeHours") and incoming_office.get("OfficeHours"):
        merged_by_field["OfficeHours"] = incoming_office["OfficeHours"]
    svc_by_code = {svc["Code"]: svc for svc in merged_by_field.get("Services") or ()}
    for svc in incoming_office.get("Services") or ():
        svc_by_code.setdefault(svc["Code"], svc)
    merged_by_field["Services"] = [svc_by_code[code] for code in sorted(svc_by_code)]
    return merged_by_field


def _merge_clinician_entries(prior_clinician, incoming_clinician):
    merged_by_field = dict(prior_clinician)
    for field in (
        "ProviderFirstName",
        "ProviderLastName",
        "ProviderType",
        "ProviderSpecialtyPrimary",
        "ProviderSpecialtyOther",
        "ProviderSex",
        "PrimaryLicenseNumber",
    ):
        if not merged_by_field.get(field) and incoming_clinician.get(field):
            merged_by_field[field] = incoming_clinician[field]
    merged_by_field["LanguagesSpoken"] = sorted(
        set(merged_by_field.get("LanguagesSpoken") or ()) | set(incoming_clinician.get("LanguagesSpoken") or ())
    )
    return merged_by_field


def is_initialized_capture(connection):
    """Return True when the SQLite database already holds a committed edition header."""
    has_edition = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='edition'").fetchone()
    if not has_edition:
        return False
    return connection.execute("SELECT count(*) FROM edition").fetchone()[0] == 1


_SCHEMA_SQL = """
    BEGIN IMMEDIATE;
    CREATE TABLE edition (
        scope TEXT NOT NULL,
        attempts INTEGER NOT NULL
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
    CREATE TABLE office_row (
        office_id TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        payload BLOB NOT NULL
    ) WITHOUT ROWID;
    CREATE INDEX office_row_state ON office_row (state);
    CREATE TABLE office_network (
        office_id TEXT NOT NULL,
        network_code TEXT NOT NULL,
        PRIMARY KEY (office_id, network_code)
    ) WITHOUT ROWID;
    CREATE TABLE clinician_row (
        office_id TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        state TEXT NOT NULL,
        payload BLOB NOT NULL,
        PRIMARY KEY (office_id, provider_id)
    ) WITHOUT ROWID;
    CREATE INDEX clinician_row_provider ON clinician_row (provider_id);
    CREATE TABLE clinician_network (
        office_id TEXT NOT NULL,
        provider_id TEXT NOT NULL,
        network_code TEXT NOT NULL,
        PRIMARY KEY (office_id, provider_id, network_code)
    ) WITHOUT ROWID;
    CREATE TABLE window_audit (
        window_key TEXT PRIMARY KEY,
        status TEXT NOT NULL,
        reason TEXT,
        office_count INTEGER NOT NULL,
        split_into INTEGER NOT NULL
    ) WITHOUT ROWID;
    CREATE TABLE coverage_gap (
        window_key TEXT PRIMARY KEY,
        network_code TEXT NOT NULL,
        reason TEXT NOT NULL,
        reported INTEGER NOT NULL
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
"""


def _create_schema(connection, scope):
    connection.executescript(_SCHEMA_SQL)
    with connection:
        connection.execute("INSERT INTO edition VALUES (?, 0)", (scope,))


def _compress_bytes(raw_bytes):
    return zlib.compress(raw_bytes, level=1)


def _decompress_bytes(blob):
    return zlib.decompress(blob)


def _pack_resource_blocks(resources):
    """Serialize and zlib-compress FHIR resources in sorted 512-item JSONL chunks."""
    counts_by_family = Counter()
    blocks = []
    pending_lines = []
    prev_key = None
    iterator = iter(resources)
    for resource_by_field in iterator:
        key = (resource_by_field["resourceType"], resource_by_field["id"])
        counts_by_family[key[0]] += 1
        line_text = canonical_json(resource_by_field)
        if prev_key is not None and key < prev_key:
            return _repack_unsorted_blocks(blocks, pending_lines, (key, line_text), iterator, counts_by_family)
        prev_key = key
        pending_lines.append(line_text)
        if len(pending_lines) >= 512:
            blocks.append(_compress_bytes("\n".join(pending_lines).encode()))
            pending_lines.clear()
    if pending_lines:
        blocks.append(_compress_bytes("\n".join(pending_lines).encode()))
    return blocks, counts_by_family


def _repack_unsorted_blocks(prior_blocks, pending_lines, current_pair, remaining_iter, counts_by_family):
    all_pairs = []
    for compressed_block in prior_blocks:
        for line_text in zlib.decompress(compressed_block).decode().split("\n"):
            parsed_by_field = strict_json(line_text)
            all_pairs.append(((parsed_by_field["resourceType"], parsed_by_field["id"]), line_text))
    for line_text in pending_lines:
        parsed_by_field = strict_json(line_text)
        all_pairs.append(((parsed_by_field["resourceType"], parsed_by_field["id"]), line_text))
    all_pairs.append(current_pair)
    for resource_by_field in remaining_iter:
        key = (resource_by_field["resourceType"], resource_by_field["id"])
        counts_by_family[key[0]] += 1
        all_pairs.append((key, canonical_json(resource_by_field)))
    all_pairs.sort(key=lambda pair: pair[0])
    sorted_blocks = [
        _compress_bytes("\n".join(line for _k, line in chunk).encode()) for chunk in batched(all_pairs, 512)
    ]
    return sorted_blocks, counts_by_family


class SuperiorVisionCapture:
    """Retain request outcomes, per-network office/clinician rosters, NPI bindings, and FHIR blocks."""

    def __init__(self, connection, scope, budget, *, is_fresh):
        self.db = connection
        self.budget = budget
        self._npi_by_pair = None
        self._npi_tier_counts = None
        _configure_sqlite_connection(self.db)
        if is_fresh:
            _create_schema(self.db, scope)
        stored_scopes = self.db.execute("SELECT scope FROM edition").fetchall()
        if len(stored_scopes) != 1 or not _is_compatible_scope(stored_scopes[0][0], scope):
            raise ValueError("superior_vision_directory_retained_scope_changed")
        if not is_fresh:
            self.release_interrupted_sends()

    def lookup(self, kind, key):
        """Return retained decompressed response bytes for a completed request."""
        found = self.db.execute(
            "SELECT body FROM request WHERE kind=? AND payload=? AND status='received' AND body IS NOT NULL",
            (kind, key),
        ).fetchone()
        return _decompress_bytes(found[0]) if found is not None else None

    def reserve(self, kind, key):
        """Charge the request budget before contacting the origin."""
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO request VALUES (?, ?, 'pending', NULL)", (kind, key))
            if not self.db.execute(
                "UPDATE request SET status='sent' WHERE kind=? AND payload=? AND status='pending'",
                (kind, key),
            ).rowcount:
                raise ValueError("superior_vision_directory_request_outcome_unresolved")
            if not self.db.execute(
                "UPDATE edition SET attempts=attempts+1 WHERE attempts < ?",
                (self.budget,),
            ).rowcount:
                raise ValueError("superior_vision_directory_request_budget_exhausted")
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
                raise ValueError("superior_vision_directory_request_not_reserved")

    def release_transient(self, kind, key):
        """Return an unsuccessful in-flight attempt back to pending."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE kind=? AND payload=? AND status='sent' AND body IS NULL",
                (kind, key),
            )

    def mark_superseded(self, kind, key):
        """Mark a split or timed-out window request superseded so it is not left pending."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='superseded' "
                "WHERE kind=? AND payload=? AND status IN ('pending', 'sent', 'received')",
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

    def record_network_entries(self, network_code, cleaned_entries):
        """Upsert canonical offices, clinicians, and explicit per-network memberships."""
        if network_code not in NETWORK_SPEC_BY_CODE:
            raise ValueError("superior_vision_directory_network_invalid")
        if not cleaned_entries:
            return
        with self.db:
            for office, clinicians in cleaned_entries:
                self._upsert_office(office, network_code)
                for clinician in clinicians:
                    self._upsert_clinician(office["OfficeId"], office["State"], clinician, network_code)

    def _upsert_office(self, office, network_code):
        office_id = office["OfficeId"]
        state = office["State"]
        serialized = canonical_json(office).encode()
        prior = self.db.execute("SELECT payload FROM office_row WHERE office_id=?", (office_id,)).fetchone()
        if prior is None:
            self.db.execute(
                "INSERT INTO office_row VALUES (?, ?, ?)",
                (office_id, state, _compress_bytes(serialized)),
            )
        else:
            prior_office = strict_json(_decompress_bytes(prior[0]))
            merged = _merge_office_entries(prior_office, office)
            merged_bytes = canonical_json(merged).encode()
            if merged_bytes != canonical_json(prior_office).encode():
                self.db.execute(
                    "UPDATE office_row SET payload=? WHERE office_id=?",
                    (_compress_bytes(merged_bytes), office_id),
                )
        self.db.execute("INSERT OR IGNORE INTO office_network VALUES (?, ?)", (office_id, network_code))

    def _upsert_clinician(self, office_id, state, clinician, network_code):
        provider_id = clinician["ProviderId"]
        serialized = canonical_json(clinician).encode()
        prior = self.db.execute(
            "SELECT payload FROM clinician_row WHERE office_id=? AND provider_id=?",
            (office_id, provider_id),
        ).fetchone()
        if prior is None:
            self.db.execute(
                "INSERT INTO clinician_row VALUES (?, ?, ?, ?)",
                (office_id, provider_id, state, _compress_bytes(serialized)),
            )
        else:
            prior_clinician = strict_json(_decompress_bytes(prior[0]))
            merged = _merge_clinician_entries(prior_clinician, clinician)
            merged_bytes = canonical_json(merged).encode()
            if merged_bytes != canonical_json(prior_clinician).encode():
                self.db.execute(
                    "UPDATE clinician_row SET payload=? WHERE office_id=? AND provider_id=?",
                    (_compress_bytes(merged_bytes), office_id, provider_id),
                )
        self.db.execute(
            "INSERT OR IGNORE INTO clinician_network VALUES (?, ?, ?)",
            (office_id, provider_id, network_code),
        )

    def has_office_network(self, office_id, network_code):
        """Return True when office_id was captured in network_code."""
        return bool(
            self.db.execute(
                "SELECT 1 FROM office_network WHERE office_id=? AND network_code=? LIMIT 1",
                (office_id, network_code),
            ).fetchone()
        )

    def record_window(self, window_key, status, *, reason=None, office_count=0, split_into=0):
        """Record a search window disposition for restart idempotency and audit."""
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO window_audit VALUES (?, ?, ?, ?, ?)",
                (window_key, status, reason, int(office_count), int(split_into)),
            )

    def window_status(self, window_key):
        """Return prior disposition of a window key, if recorded."""
        found = self.db.execute("SELECT status FROM window_audit WHERE window_key=?", (window_key,)).fetchone()
        return found[0] if found is not None else None

    def record_gap(self, window_key, network_code, reason, reported):
        """Record an unresolved capped window so incomplete captures cannot publish."""
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO coverage_gap VALUES (?, ?, ?, ?)",
                (window_key, network_code, reason, int(reported)),
            )

    def has_gaps(self):
        """Return True if any geographic window remains unresolved."""
        return bool(self.db.execute("SELECT 1 FROM coverage_gap LIMIT 1").fetchone())

    def iter_offices(self):
        """Yield canonical deduplicated office dicts in deterministic OfficeId order."""
        for (blob,) in self.db.execute("SELECT payload FROM office_row ORDER BY office_id"):
            yield json.loads(_decompress_bytes(blob))

    def office_networks_map(self):
        """Return mapping of office_id -> sorted tuple of network codes."""
        networks_by_office = {}
        for office_id, net_code in self.db.execute(
            "SELECT office_id, network_code FROM office_network ORDER BY office_id, network_code"
        ):
            networks_by_office.setdefault(office_id, []).append(net_code)
        return {office_id: tuple(codes) for office_id, codes in networks_by_office.items()}

    def iter_clinicians(self):
        """Yield (office_id, provider_id, state, clinician_dict) in deterministic order."""
        for office_id, provider_id, state, blob in self.db.execute(
            "SELECT office_id, provider_id, state, payload FROM clinician_row ORDER BY office_id, provider_id"
        ):
            yield office_id, provider_id, state, json.loads(_decompress_bytes(blob))

    def clinician_networks_map(self):
        """Return mapping of (office_id, provider_id) -> sorted tuple of network codes."""
        networks_by_pair = {}
        for office_id, provider_id, net_code in self.db.execute(
            "SELECT office_id, provider_id, network_code FROM clinician_network "
            "ORDER BY office_id, provider_id, network_code"
        ):
            networks_by_pair.setdefault((office_id, provider_id), []).append(net_code)
        return {pair: tuple(codes) for pair, codes in networks_by_pair.items()}

    def store_npi_resolutions(self, resolution_tuples):
        """Stage deterministic NPI bindings and tier attributions in memory and metadata."""
        entries = list(resolution_tuples)
        self._npi_by_pair = {(office_id, provider_id): npi for office_id, provider_id, npi, _tier in entries if npi}
        self._npi_tier_counts = dict(sorted(Counter(tier for _oid, _pid, _npi, tier in entries).items()))
        self.set_meta("npi_resolution_by_tier", self._npi_tier_counts)

    def npi_lookup_map(self):
        """Return resolved NPI by (office_id, provider_id)."""
        return dict(self._npi_by_pair or {})

    def npi_tier_counts(self):
        """Return per-tier NPI resolution summary."""
        if self._npi_tier_counts is not None:
            return dict(self._npi_tier_counts)
        return self.get_meta("npi_resolution_by_tier") or {}

    def store_resource_blocks(self, resources):
        """Compress and persist sorted FHIR resource blocks atomically."""
        blocks, counts_by_family = _pack_resource_blocks(resources)
        with self.db:
            self.db.execute("DELETE FROM resource_block")
            self.db.execute("DELETE FROM resource_count")
            self.db.executemany(
                "INSERT INTO resource_block VALUES (?, ?)",
                ((idx, block) for idx, block in enumerate(blocks)),
            )
            self.db.executemany(
                "INSERT INTO resource_count VALUES (?, ?)",
                sorted(counts_by_family.items()),
            )
        return dict(counts_by_family)

    def has_resource_blocks(self):
        """Return True when normalized resource blocks have been staged."""
        return bool(self.db.execute("SELECT 1 FROM resource_block LIMIT 1").fetchone())

    def iter_resources(self):
        """Stream normalized FHIR resources from compressed SQLite blocks."""
        for (compressed_block,) in self.db.execute("SELECT body FROM resource_block ORDER BY block_index"):
            for line_text in zlib.decompress(compressed_block).decode().split("\n"):
                yield json.loads(line_text)

    def resource_counts(self, families):
        """Return projected row counts for every expected M5 resource family."""
        counts_by_family = dict.fromkeys(families, 0)
        counts_by_family.update(self.db.execute("SELECT family, amount FROM resource_count"))
        return counts_by_family

    def set_meta(self, key, meta_obj):
        """Persist a JSON metadata summary value."""
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO capture_meta VALUES (?, ?)", (key, canonical_json(meta_obj)))

    def get_meta(self, key):
        """Read a persisted JSON metadata summary value."""
        found = self.db.execute("SELECT value FROM capture_meta WHERE key=?", (key,)).fetchone()
        return strict_json(found[0]) if found is not None else None

    def progress(self):
        """Return non-sensitive progress telemetry."""
        return {
            "origin_requests_by_kind": dict(self.db.execute("SELECT kind, amount FROM attempts")),
            "captured_offices": self.db.execute("SELECT count(*) FROM office_row").fetchone()[0],
            "captured_office_network_memberships": self.db.execute("SELECT count(*) FROM office_network").fetchone()[0],
            "captured_clinician_offices": self.db.execute("SELECT count(*) FROM clinician_row").fetchone()[0],
            "coverage_gaps": self.db.execute("SELECT count(*) FROM coverage_gap").fetchone()[0],
            "windows_by_status": dict(self.db.execute("SELECT status, count(*) FROM window_audit GROUP BY status")),
        }

    def summary(self, families):
        """Verify completeness and build the acquisition proof summary."""
        if self.has_gaps():
            raise ValueError("superior_vision_directory_coverage_incomplete")
        if self.db.execute("SELECT 1 FROM request WHERE status IN ('pending', 'sent') LIMIT 1").fetchone():
            raise ValueError("superior_vision_directory_request_outcome_unresolved")
        return {
            **self.progress(),
            "origin_requests": self.attempt_count(),
            "requests_by_kind": dict(self.db.execute("SELECT kind, count(*) FROM request GROUP BY kind")),
            "npi_resolution_by_tier": self.npi_tier_counts(),
            "resource_counts": self.resource_counts(families),
        }
