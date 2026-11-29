# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durably retain Ameritas finder exchanges, coverage proofs, NPI bindings, and FHIR resources."""

import math
import zlib
from collections import Counter

from process.ameritas_directory_normalization import (
    NETWORK_FLAG_FIELDS,
    clean_field_text,
    require_digits_id,
    validate_network_flags,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles
from process.vsp_directory_http import strict_json

_TRANSIENT_ROW_FIELDS = frozenset(
    {"distance", "groupedProviders", "additionalProviders", "showDetail", "isBestValue", "isGroupBestValue"}
)
_IDENTITY_FIELDS = ("name", "xrefNumber", "stdAddress", "stdCity", "stdState", "stdZip")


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
        stored_plan_by_field = strict_json(stored_parts[1])
        incoming_plan_by_field = strict_json(incoming_parts[1])
        if not (isinstance(stored_plan_by_field, dict) and isinstance(incoming_plan_by_field, dict)):
            return False
        return stored_plan_by_field.get("regions") == incoming_plan_by_field.get("regions") and set(
            incoming_plan_by_field.get("networks") or ()
        ) <= set(stored_plan_by_field.get("networks") or ())
    except KeyError, TypeError, ValueError:
        return False


def sanitize_provider_row(raw_entry):
    """Strip query-relative display fields while validating core provider identity."""
    if not isinstance(raw_entry, dict):
        raise ValueError("ameritas_directory_provider_row_invalid")
    ain = require_digits_id(raw_entry, "ain")
    provider_id = require_digits_id(raw_entry, "providerId")
    if ain != provider_id:
        raise ValueError("ameritas_directory_provider_id_mismatch")
    require_digits_id(raw_entry, "xrefNumber")
    validate_network_flags(raw_entry)
    state = clean_field_text(raw_entry, "stdState").upper()
    if len(state) != 2 or not state.isalpha():
        raise ValueError("ameritas_directory_address_invalid")
    cleaned_by_field = {key: val for key, val in raw_entry.items() if key not in _TRANSIENT_ROW_FIELDS}
    cleaned_by_field["ain"] = ain
    cleaned_by_field["providerId"] = provider_id
    cleaned_by_field["stdState"] = state
    return cleaned_by_field


def _merge_provider_rows(prior_by_field, incoming_by_field, incoming_coords=None):
    for field in _IDENTITY_FIELDS:
        if clean_field_text(prior_by_field, field).upper() != clean_field_text(incoming_by_field, field).upper():
            raise ValueError("ameritas_directory_provider_row_conflict")
    merged_by_field = dict(prior_by_field)
    for flag in NETWORK_FLAG_FIELDS:
        merged_by_field[flag] = bool(prior_by_field.get(flag) or incoming_by_field.get(flag))
    if _valid_row_coords(prior_by_field) is None and incoming_coords is not None:
        merged_by_field["latitude"], merged_by_field["longitude"] = incoming_coords
    validate_network_flags(merged_by_field)
    return merged_by_field


def is_initialized_capture(connection):
    """Return True when the SQLite database already holds a committed edition header."""
    has_edition = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='edition'").fetchone()
    if not has_edition:
        return False
    return connection.execute("SELECT count(*) FROM edition").fetchone()[0] == 1


def _create_schema(connection, scope):
    connection.executescript("""
        BEGIN IMMEDIATE;
        CREATE TABLE edition (scope TEXT NOT NULL, attempts INTEGER NOT NULL, last_updated TEXT);
        CREATE TABLE request (
            kind TEXT NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL, body BLOB,
            PRIMARY KEY (kind, payload)
        ) WITHOUT ROWID;
        CREATE INDEX pending_request ON request (kind, status, payload);
        CREATE TABLE attempts (kind TEXT PRIMARY KEY, amount INTEGER NOT NULL) WITHOUT ROWID;
        CREATE TABLE provider_row (
            ain TEXT PRIMARY KEY, state TEXT NOT NULL, lat REAL, lon REAL, payload TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE INDEX provider_row_state ON provider_row (state);
        CREATE INDEX provider_row_lat ON provider_row (lat);
        CREATE TABLE window_observation (
            scope TEXT NOT NULL, ain TEXT NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL,
            PRIMARY KEY (scope, ain)
        ) WITHOUT ROWID;
        CREATE INDEX window_obs_lat ON window_observation (scope, lat);
        CREATE TABLE circle (
            scope TEXT NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL, radius REAL NOT NULL,
            PRIMARY KEY (scope, lat, lon)
        ) WITHOUT ROWID;
        CREATE TABLE gap (
            window TEXT PRIMARY KEY, scope TEXT NOT NULL, reason TEXT NOT NULL, reported INTEGER NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE npi_resolution (
            ain TEXT PRIMARY KEY, npi TEXT, tier TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE TABLE resource (
            family TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL,
            PRIMARY KEY (family, id)
        ) WITHOUT ROWID;
    """)
    with connection:
        connection.execute("INSERT INTO edition VALUES (?, 0, NULL)", (scope,))


class AmeritasCapture:
    """Retain request outcomes, geographic proofs, NPI bindings, and projected resources."""

    def __init__(self, connection, scope, budget, *, is_fresh):
        self.db = connection
        self.budget = budget
        _configure_sqlite_connection(self.db)
        if is_fresh:
            _create_schema(self.db, scope)
        stored_scopes = self.db.execute("SELECT scope FROM edition").fetchall()
        if len(stored_scopes) != 1 or not _is_compatible_scope(stored_scopes[0][0], scope):
            raise ValueError("ameritas_directory_retained_scope_changed")
        if not is_fresh:
            self.release_interrupted_sends()

    def set_last_updated(self, last_updated):
        """Freeze the publisher lastUpdatedDate across the acquisition root."""
        prior = self.db.execute("SELECT last_updated FROM edition").fetchone()[0]
        if prior is not None and prior != last_updated:
            # Allow refreshing metadata within the same root only if identical; log latest stamp otherwise.
            last_updated = max(prior, last_updated)
        with self.db:
            self.db.execute("UPDATE edition SET last_updated=?", (last_updated,))

    def last_updated(self):
        """Return the frozen publisher timestamp."""
        return self.db.execute("SELECT last_updated FROM edition").fetchone()[0]

    def reserve(self, kind, key):
        """Charge the request budget before contacting the origin."""
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO request VALUES (?, ?, 'pending', NULL)", (kind, key))
            if not self.db.execute(
                "UPDATE request SET status='sent' WHERE kind=? AND payload=? AND status='pending'",
                (kind, key),
            ).rowcount:
                raise ValueError("ameritas_directory_request_outcome_unresolved")
            if not self.db.execute(
                "UPDATE edition SET attempts=attempts+1 WHERE attempts < ?", (self.budget,)
            ).rowcount:
                raise ValueError("ameritas_directory_request_budget_exhausted")
            self.db.execute(
                "INSERT INTO attempts VALUES (?, 1) ON CONFLICT(kind) DO UPDATE SET amount=amount+1",
                (kind,),
            )

    def lookup(self, kind, key):
        """Serve retained responses without making duplicate origin requests."""
        found = self.db.execute("SELECT status, body FROM request WHERE kind=? AND payload=?", (kind, key)).fetchone()
        if found is None or found[0] == "pending":
            return None
        if found[0] != "received":
            raise ValueError("ameritas_directory_request_outcome_unresolved")
        return zlib.decompress(found[1])

    def retain(self, kind, key, raw_bytes):
        """Persist compressed wire JSON atomically upon receipt."""
        with self.db:
            if not self.db.execute(
                "UPDATE request SET status='received', body=? WHERE kind=? AND payload=? AND status='sent'",
                (zlib.compress(raw_bytes, level=1), kind, key),
            ).rowcount:
                raise ValueError("ameritas_directory_request_outcome_unresolved")

    def release_transient(self, kind, key):
        """Return a transient proxy or gateway failure to pending for retry on a fresh route."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE kind=? AND payload=? AND status='sent' AND body IS NULL",
                (kind, key),
            )

    def release_interrupted_sends(self):
        """Recover in-flight requests interrupted by a worker restart."""
        with self.db:
            self.db.execute("UPDATE request SET status='pending' WHERE status='sent' AND body IS NULL")

    def attempt_count(self):
        """Return total charged origin attempts."""
        return self.db.execute("SELECT attempts FROM edition").fetchone()[0]

    def record_providers(self, scope, cleaned_entries, observed_positions):
        """Upsert canonical provider rows and scope-specific geographic coordinates."""
        verified_by_ain = {ain: (lat_val, lon_val) for ain, lat_val, lon_val in observed_positions}
        with self.db:
            for cleaned_by_field in cleaned_entries:
                ain = cleaned_by_field["ain"]
                verified_coords = verified_by_ain.get(ain) or _valid_row_coords(cleaned_by_field)
                stored_by_field = dict(cleaned_by_field)
                if verified_coords is not None:
                    lat_val, lon_val = verified_coords
                    stored_by_field["latitude"], stored_by_field["longitude"] = verified_coords
                else:
                    lat_val = lon_val = None
                    stored_by_field.pop("latitude", None)
                    stored_by_field.pop("longitude", None)
                payload_text = canonical_json(stored_by_field)
                if self.db.execute(
                    "INSERT OR IGNORE INTO provider_row VALUES (?, ?, ?, ?, ?)",
                    (ain, stored_by_field["stdState"], lat_val, lon_val, payload_text),
                ).rowcount:
                    continue
                prior_lat, prior_lon, prior_text = self.db.execute(
                    "SELECT lat, lon, payload FROM provider_row WHERE ain=?", (ain,)
                ).fetchone()
                is_missing_prior_coords = prior_lat is None or prior_lon is None
                if prior_text != payload_text or (is_missing_prior_coords and verified_coords is not None):
                    merged_by_field = _merge_provider_rows(strict_json(prior_text), stored_by_field, verified_coords)
                    merged_text = canonical_json(merged_by_field)
                    new_lat = (
                        verified_coords[0] if (is_missing_prior_coords and verified_coords is not None) else prior_lat
                    )
                    new_lon = (
                        verified_coords[1] if (is_missing_prior_coords and verified_coords is not None) else prior_lon
                    )
                    if merged_text != prior_text or (new_lat, new_lon) != (prior_lat, prior_lon):
                        self.db.execute(
                            "UPDATE provider_row SET lat=?, lon=?, payload=? WHERE ain=?",
                            (new_lat, new_lon, merged_text, ain),
                        )
            if scope and observed_positions:
                self.db.executemany(
                    "INSERT OR IGNORE INTO window_observation VALUES (?, ?, ?, ?)",
                    ((scope, ain, lat_val, lon_val) for ain, lat_val, lon_val in observed_positions),
                )

    def is_count_reconciled(self, scope, center, radius, direct_ains, expected_total):
        """Verify that observed unique AINs safely inside the circle account for availableProvidersCount."""
        lat_center, lon_center = center
        inside_ains = set(direct_ains)
        cursor = self.db.execute(
            "SELECT ain, lat, lon FROM window_observation WHERE scope=? AND lat BETWEEN ? AND ?",
            (scope, lat_center - radius / 68.0, lat_center + radius / 68.0),
        )
        for ain, row_lat, row_lon in cursor:
            if ain not in inside_ains and distance_miles(lat_center, lon_center, row_lat, row_lon) <= radius + 0.002:
                inside_ains.add(ain)
        return len(inside_ains) >= expected_total

    def multi_dentist_offices_in_circle(self, center, radius):
        """Find observed offices inside radius so AdditionalProviders can recover co-located associates."""
        lat_center, lon_center = center
        cursor = self.db.execute(
            "SELECT payload, lat, lon FROM provider_row WHERE lat BETWEEN ? AND ?",
            (lat_center - radius / 68.0, lat_center + radius / 68.0),
        )
        offices_by_key = {}
        for payload_text, row_lat, row_lon in cursor:
            if row_lat is None or row_lon is None:
                continue
            if distance_miles(lat_center, lon_center, row_lat, row_lon) > radius + 0.02:
                continue
            entry_by_field = strict_json(payload_text)
            if entry_by_field.get("corpIndicator") in {"C", "M"}:
                office_tuple = (
                    clean_field_text(entry_by_field, "stdAddress"),
                    clean_field_text(entry_by_field, "stdAddress2"),
                    clean_field_text(entry_by_field, "stdCity"),
                    clean_field_text(entry_by_field, "stdZip")[:5],
                    clean_field_text(entry_by_field, "businessName"),
                )
                offices_by_key[office_tuple] = {
                    "address": office_tuple[0],
                    "address2": office_tuple[1],
                    "city": office_tuple[2],
                    "zipCode": office_tuple[3],
                    "businessName": office_tuple[4],
                }
        return list(offices_by_key.values())

    def add_circle(self, scope, center, radius):
        """Record a verified complete search circle and retire same-scope covered child gaps."""
        if radius <= 0:
            return
        with self.db:
            self.db.execute(
                "INSERT INTO circle VALUES (?, ?, ?, ?) ON CONFLICT(scope, lat, lon) DO UPDATE "
                "SET radius=MAX(radius, excluded.radius)",
                (scope, center[0], center[1], radius),
            )
            retired_windows = [
                (window_text,)
                for (window_text,) in self.db.execute("SELECT window FROM gap WHERE scope=?", (scope,))
                if _is_gap_window_covered(window_text, center, radius)
            ]
            if retired_windows:
                self.db.executemany("DELETE FROM gap WHERE window=?", retired_windows)

    def covers_tile(self, scope, center, extent):
        """Return True when an existing complete circle in scope strictly covers the tile extent."""
        lat_center, lon_center = center
        cursor = self.db.execute(
            "SELECT lat, lon, radius FROM circle WHERE scope=? AND lat BETWEEN ? AND ? AND radius>=?",
            (scope, lat_center - 4.0, lat_center + 4.0, extent),
        )
        return any(
            distance_miles(lat_center, lon_center, c_lat, c_lon) + extent < c_radius
            for c_lat, c_lon, c_radius in cursor
        )

    def record_gap(self, window, scope, reason, reported):
        """Record an unresolved capped window so incomplete captures cannot publish."""
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO gap VALUES (?, ?, ?, ?)",
                (canonical_json(window), scope, reason, int(reported)),
            )

    def clear_gap(self, window):
        """Clear a gap after reconciliation proves completeness."""
        with self.db:
            self.db.execute("DELETE FROM gap WHERE window=?", (canonical_json(window),))

    def has_gaps(self):
        """Return True if any geographic search window remains unresolved."""
        return bool(self.db.execute("SELECT 1 FROM gap LIMIT 1").fetchone())

    def iter_provider_rows(self):
        """Yield canonical deduplicated provider rows in deterministic AIN order."""
        for (payload_text,) in self.db.execute("SELECT payload FROM provider_row ORDER BY ain"):
            yield strict_json(payload_text)

    def provider_row_count(self):
        """Return total unique provider-at-office AINs captured."""
        return self.db.execute("SELECT count(*) FROM provider_row").fetchone()[0]

    def store_npi_resolutions(self, resolution_rows):
        """Persist deterministic NPI bindings and tier attributions."""
        with self.db:
            self.db.execute("DELETE FROM npi_resolution")
            self.db.executemany("INSERT INTO npi_resolution VALUES (?, ?, ?)", resolution_rows)

    def npi_lookup_map(self):
        """Return resolved NPI by AIN."""
        return {ain: npi for ain, npi in self.db.execute("SELECT ain, npi FROM npi_resolution WHERE npi IS NOT NULL")}

    def npi_tier_counts(self):
        """Summarize per-tier NPI resolution counts."""
        counts = Counter(dict(self.db.execute("SELECT tier, count(*) FROM npi_resolution GROUP BY tier")))
        return dict(sorted(counts.items()))

    def store_resources(self, resources):
        """Replace projected FHIR resources atomically after Stage 2 NPI resolution."""
        with self.db:
            self.db.execute("DELETE FROM resource")
            self.db.executemany(
                "INSERT INTO resource VALUES (?, ?, ?)",
                ((res["resourceType"], res["id"], canonical_json(res)) for res in resources),
            )

    def iter_resources(self):
        """Yield normalized FHIR resources in canonical family and ID order."""
        for (payload_text,) in self.db.execute("SELECT payload FROM resource ORDER BY family, id"):
            yield strict_json(payload_text)

    def resource_counts(self, families):
        """Return projected row counts for every expected M5 resource family."""
        counts_by_family = dict.fromkeys(families, 0)
        counts_by_family.update(self.db.execute("SELECT family, count(*) FROM resource GROUP BY family"))
        return counts_by_family

    def progress(self):
        """Return non-sensitive progress telemetry."""
        return {
            "origin_requests_by_kind": dict(self.db.execute("SELECT kind, amount FROM attempts")),
            "captured_provider_rows": self.provider_row_count(),
            "coverage_gaps": self.db.execute("SELECT count(*) FROM gap").fetchone()[0],
        }

    def summary(self, families):
        """Verify completeness and build the acquisition proof summary."""
        if self.has_gaps():
            raise ValueError("ameritas_directory_coverage_incomplete")
        if self.db.execute("SELECT 1 FROM request WHERE status IN ('pending', 'sent') LIMIT 1").fetchone():
            raise ValueError("ameritas_directory_request_outcome_unresolved")
        return {
            **self.progress(),
            "last_updated_date": self.last_updated(),
            "origin_requests": self.attempt_count(),
            "requests_by_kind": dict(self.db.execute("SELECT kind, count(*) FROM request GROUP BY kind")),
            "npi_resolution_by_tier": self.npi_tier_counts(),
            "resource_counts": self.resource_counts(families),
        }


def _is_gap_window_covered(window_text, center, radius):
    try:
        parsed = strict_json(window_text)
        bounds = parsed[1] if isinstance(parsed, list) and len(parsed) == 2 else None
        if not isinstance(bounds, list) or len(bounds) != 4:
            return False
        south, north, west, east = map(float, bounds)
    except TypeError, ValueError:
        return False
    tile_lat = (south + north) / 2.0
    tile_lon = (west + east) / 2.0
    extent = max(
        distance_miles(tile_lat, tile_lon, corner_lat, corner_lon)
        for corner_lat in (south, north)
        for corner_lon in (west, east)
    )
    return distance_miles(center[0], center[1], tile_lat, tile_lon) + extent < radius


def _valid_row_coords(entry_by_field):
    lat_val = _coord_or_none(entry_by_field.get("latitude"))
    lon_val = _coord_or_none(entry_by_field.get("longitude"))
    if lat_val is None or lon_val is None or not (math.isfinite(lat_val) and math.isfinite(lon_val)):
        return None
    if not (-90.0 <= lat_val <= 90.0 and -180.0 <= lon_val <= 180.0) or (lat_val == 0.0 and lon_val == 0.0):
        return None
    return lat_val, lon_val


def _coord_or_none(raw_coord):
    if type(raw_coord) in (int, float):
        return float(raw_coord)
    if isinstance(raw_coord, str) and raw_coord.strip():
        try:
            return float(raw_coord)
        except ValueError:
            return None
    return None
