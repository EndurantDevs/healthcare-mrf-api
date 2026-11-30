# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Durably charge origin requests and retain a replayable registry of directory details."""

import hashlib
import zlib
from collections import Counter

from process.guardian_directory_direct_identity import DirectPractitionerBindings, initialize_direct_bindings
from process.guardian_directory_facility import migrate_facilities, register_facilities
from process.guardian_directory_normalization import merge_guardian_resources
from process.guardian_directory_reconcile import elite_counterpart_key, has_local_elite_network
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_geometry import distance_miles
from process.vsp_directory_http import strict_json


def _selector_set(entries):
    if not isinstance(entries, list) or not entries:
        return None
    return {(entry["planType"], entry.get("clientType", "")) for entry in entries}


def _is_compatible_scope(stored, incoming):
    """Allow resuming a retained capture with tuned pacing or a subset of verified selectors."""
    if stored == incoming:
        return True
    try:
        stored_parts = strict_json(stored)
        incoming_parts = strict_json(incoming)
        if not (isinstance(stored_parts, list) and isinstance(incoming_parts, list)):
            return False
        if len(stored_parts) != 2 or len(incoming_parts) != 2 or stored_parts[0] != incoming_parts[0]:
            return False
        stored_plan = strict_json(stored_parts[1])
        incoming_plan = strict_json(incoming_parts[1])
        if not (isinstance(stored_plan, dict) and isinstance(incoming_plan, dict)):
            return False
        if stored_plan.get("regions") != incoming_plan.get("regions"):
            return False
        stored_selectors = _selector_set(stored_plan.get("selectors"))
        incoming_selectors = _selector_set(incoming_plan.get("selectors"))
    except KeyError, TypeError, ValueError:
        return False
    return bool(stored_selectors and incoming_selectors and incoming_selectors <= stored_selectors)


def _configure_file_connection(connection):
    """Enable WAL and bounded write caching on file-backed SQLite captures."""
    databases = connection.execute("PRAGMA database_list").fetchall()
    if not databases or not databases[0][2]:
        return
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=NORMAL")
    connection.execute("PRAGMA busy_timeout=10000")
    connection.execute("PRAGMA cache_size=-65536")


class GuardianCapture:
    """Retain request outcomes, coverage gaps and normalized resources for one acquisition."""

    def __init__(self, connection, scope, budget, *, fresh):
        self.db = connection
        self.budget = budget
        self.coverage_invalidated = False
        _configure_file_connection(self.db)
        if fresh:
            self.db.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE edition (scope TEXT NOT NULL, attempts INTEGER NOT NULL);
                CREATE TABLE request (
                    kind TEXT NOT NULL, payload TEXT NOT NULL, status TEXT NOT NULL, body BLOB,
                    PRIMARY KEY (kind, payload)
                ) WITHOUT ROWID;
                CREATE INDEX pending_request ON request (kind, status, payload);
                CREATE TABLE attempts (kind TEXT PRIMARY KEY, amount INTEGER NOT NULL) WITHOUT ROWID;
                CREATE TABLE delegation (
                    request TEXT PRIMARY KEY, window TEXT NOT NULL, destination TEXT NOT NULL
                ) WITHOUT ROWID;
                CREATE TABLE facility_npi (payload TEXT PRIMARY KEY) WITHOUT ROWID;
                CREATE TABLE gap (
                    window TEXT PRIMARY KEY, scope TEXT NOT NULL, reason TEXT NOT NULL, reported INTEGER, keys TEXT, observed_span REAL
                ) WITHOUT ROWID;
                CREATE INDEX gap_scope ON gap(scope,window);
                CREATE TABLE observation (
                    scope TEXT NOT NULL, payload TEXT NOT NULL, lat REAL, lon REAL, office TEXT, dentist TEXT,
                    PRIMARY KEY (scope,payload)
                ) WITHOUT ROWID;
                CREATE INDEX observation_position ON observation (scope,lat);
                CREATE TABLE circle (
                    scope TEXT NOT NULL, lat REAL NOT NULL, lon REAL NOT NULL, radius REAL NOT NULL,
                    PRIMARY KEY (scope,lat,lon)
                ) WITHOUT ROWID;
                CREATE TABLE resource (
                    family TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (family, id)
                ) WITHOUT ROWID;
            """)
            with self.db:
                self.db.execute("INSERT INTO edition VALUES (?, 0)", (scope,))
        stored_scopes = self.db.execute("SELECT scope FROM edition").fetchall()
        if len(stored_scopes) != 1 or not _is_compatible_scope(stored_scopes[0][0], scope):
            raise ValueError("guardian_retained_scope_changed")
        self.db.execute("CREATE TABLE IF NOT EXISTS ambiguous_site_position (id TEXT PRIMARY KEY) WITHOUT ROWID")
        self._prepare_exchange_tables()
        if not self.db.execute("PRAGMA user_version").fetchone()[0]:
            # Rebuild legacy geographic shortcuts from retained responses under the current rules.
            with self.db:
                self.db.execute("DELETE FROM circle")
                self.db.execute("PRAGMA user_version=1")

        if self.db.execute("PRAGMA user_version").fetchone()[0] < 2:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                migrate_facilities(self.db)
                self.db.execute("PRAGMA user_version=2")

        if self.db.execute("PRAGMA user_version").fetchone()[0] < 3:
            initialize_direct_bindings(self.db, fresh)
        self.direct_people = DirectPractitionerBindings(self.db)

    def _prepare_exchange_tables(self):
        """Open the retained diagnostic and one-use exchange ledgers on fresh or existing captures."""
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS header_rejection (
                kind TEXT NOT NULL, payload TEXT NOT NULL, request_id TEXT NOT NULL, http_status INTEGER NOT NULL,
                media_category TEXT NOT NULL, encoding_category TEXT NOT NULL, PRIMARY KEY (kind, payload, request_id)
            ) WITHOUT ROWID
        """)
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS detail_recovery (
                payload TEXT PRIMARY KEY, charged_count INTEGER NOT NULL
            ) WITHOUT ROWID
        """)

    def reserve(self, kind, key):
        """Charge before sending. A lost response must never be silently replayed."""
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO request VALUES (?, ?, 'pending', NULL)", (kind, key))
            if not self.db.execute(
                "UPDATE request SET status='sent' WHERE kind=? AND payload=? AND status='pending'", (kind, key)
            ).rowcount:
                raise ValueError("guardian_request_outcome_unresolved")
            self._charge(kind)

    def _charge(self, kind):
        """Increment both counters inside the caller's reservation transaction."""
        if not self.db.execute("UPDATE edition SET attempts=attempts+1 WHERE attempts < ?", (self.budget,)).rowcount:
            raise ValueError("guardian_request_budget_exhausted")
        self.db.execute("INSERT INTO attempts VALUES (?,1) ON CONFLICT(kind) DO UPDATE SET amount=amount+1", (kind,))

    def unresolved_detail_key(self, recovery):
        """Find the exact retained wire without admitting it."""
        if self.attempt_count() == recovery.charged_count:
            for (key,) in self.db.execute(
                "SELECT payload FROM request WHERE kind='detail' AND status='sent' AND body IS NULL"
            ):
                if hashlib.sha256(key.encode()).hexdigest() == recovery.key_sha256:
                    return key
        raise ValueError("guardian_detail_recovery_unavailable")

    def reserve_recovery(self, kind, key, recovery):
        """Consume the selected repeat and charge it atomically without making the original wire pending."""
        if kind != "detail" or hashlib.sha256(key.encode()).hexdigest() != recovery.key_sha256:
            raise ValueError("guardian_detail_recovery_unavailable")
        with self.db:
            if not self.db.execute(
                "INSERT INTO detail_recovery SELECT payload,? FROM request WHERE kind='detail' AND payload=? "
                "AND status='sent' AND body IS NULL AND (SELECT attempts FROM edition)=? "
                "ON CONFLICT(payload) DO NOTHING",
                (recovery.charged_count, key, recovery.charged_count),
            ).rowcount:
                raise ValueError("guardian_detail_recovery_unavailable")
            self._charge(kind)

    def lookup(self, kind, key):
        """Serve retained results before admitting another origin request."""
        row = self.db.execute("SELECT status,body FROM request WHERE kind=? AND payload=?", (kind, key)).fetchone()
        if row is None or row[0] == "pending":
            return None
        if row[0] in ("sent", "superseded"):
            raise ValueError("guardian_request_outcome_unresolved")
        if row[0] == "absent":
            return b""
        return zlib.decompress(row[1])

    def mark_absent_detail(self, key):
        """Record a detail confirmed empty by repeated zero-byte 200 responses."""
        with self.db:
            if not self.db.execute(
                "UPDATE request SET status='absent',body=NULL WHERE kind='detail' AND payload=? AND status='sent'",
                (key,),
            ).rowcount:
                raise ValueError("guardian_request_outcome_unresolved")

    def retain(self, kind, key, raw):
        """Persist the received bytes before validating or projecting their contents."""
        with self.db:
            if not self.db.execute(
                "UPDATE request SET status='received',body=? WHERE kind=? AND payload=? AND status='sent'",
                (zlib.compress(raw, level=1), kind, key),
            ).rowcount:
                raise ValueError("guardian_request_outcome_unresolved")

    def record_header_rejection(self, kind, key, request_id, status, media, encoding):
        """Associate the client exchange and safe header categories with its outstanding charge."""
        with self.db:
            if not self.db.execute(
                "INSERT INTO header_rejection SELECT kind,payload,?,?,?,? FROM request "
                "WHERE kind=? AND payload=? AND status='sent' AND body IS NULL",
                (request_id, status, media, encoding, kind, key),
            ).rowcount:
                raise ValueError("guardian_request_outcome_unresolved")

    def release_limited(self, kind, key):
        """Only a confirmed, finitely deferred 429 permits repeating the same request."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE kind=? AND payload=? AND status='sent' "
                "AND NOT EXISTS (SELECT 1 FROM detail_recovery WHERE request.kind='detail' AND payload=request.payload)",
                (kind, key),
            )

    def release_transient(self, kind, key):
        """Return a failed transport or gateway attempt to pending without discarding its charge."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE kind=? AND payload=? AND status='sent' AND body IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM detail_recovery WHERE request.kind='detail' AND payload=request.payload)",
                (kind, key),
            )

    def release_interrupted_sends(self):
        """Recover orphaned in-flight rows from an interrupted worker before resuming normal capture."""
        with self.db:
            self.db.execute(
                "UPDATE request SET status='pending' WHERE status='sent' AND body IS NULL "
                "AND NOT EXISTS (SELECT 1 FROM detail_recovery WHERE request.kind='detail' AND payload=request.payload)"
            )

    def supersede_covered_elite_detail(self, fields, detail):
        """Skip a redundant ELITE detail lookup once the PPO detail explicitly proves Local Elite."""
        counterpart = elite_counterpart_key(fields)
        if counterpart is None or not has_local_elite_network(detail):
            return
        with self.db:
            self.db.execute(
                "UPDATE request SET status='superseded' WHERE kind='detail' AND payload=? "
                "AND status='pending' AND body IS NULL",
                (counterpart,),
            )

    def pending_detail_batch(self, after, limit, *, elite_only=False):
        """Read indexed pending details, draining PPO and MDC before remaining ELITE entries."""
        comparator = "=" if elite_only else "!="
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='pending' AND payload>? "
            f"AND COALESCE(json_extract(payload,'$.planType'),'') {comparator} 'ELITE' "
            "ORDER BY payload LIMIT ?",
            (after, limit),
        ).fetchall()

    def enqueue_details(self, keys, facility_observations=()):
        """Deduplicate exact publisher detail keys across all search modes."""
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO request VALUES ('detail',?,'pending',NULL)", ((canonical_json(k),) for k in keys)
            )
            register_facilities(self.db, facility_observations)

    def facility_bindings(self, key):
        """Require direct search evidence before admitting a name-routed facility request."""
        bindings = self.db.execute("SELECT card,address FROM facility_card WHERE wire=?", (key,)).fetchall()
        if not bindings:
            raise ValueError("guardian_facility_lookup_unobserved")
        return bindings

    def ambiguous_facility_count(self):
        """Count exact facility lookups that cannot distinguish their observed offices."""
        return self.db.execute(
            "SELECT count(*) FROM (SELECT 1 FROM facility_card GROUP BY wire HAVING min(address)<>max(address))"
        ).fetchone()[0]

    def detail_batch(self, after, limit):
        """Use keyset order so retained progress needs no unbounded in-memory identifier set."""
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND payload>? "
            "AND status NOT IN ('projected','superseded','absent') ORDER BY payload LIMIT ?",
            (after, limit),
        ).fetchall()

    def received_detail_batch(self, limit):
        """Read retained details awaiting projection before admitting new requests."""
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='received' ORDER BY payload LIMIT ?", (limit,)
        ).fetchall()

    def pending_practitioner_details(self, masters, limit):
        """Select already queued direct lookups for a practitioner with conflicting observations."""
        return self.db.execute(
            "SELECT payload FROM request WHERE kind='detail' AND status='pending' "
            "AND json_extract(payload,'$.cardType')='P' AND CAST(json_extract(payload,'$.denMastId') AS TEXT) "
            "IN (SELECT value FROM json_each(?)) ORDER BY payload LIMIT ?",
            (canonical_json(sorted(masters)), limit),
        ).fetchall()

    def projected_count(self):
        """Count acknowledged detail projections when reopening the capture."""
        return self.db.execute("SELECT count(*) FROM request WHERE kind='detail' AND status='projected'").fetchone()[0]

    def project(self, key, resources, *, unattributed_facility_npi=False):
        """Commit a whole detail and refuse contradictory data under one canonical identity."""
        with self.db:
            if unattributed_facility_npi:
                self.db.execute("INSERT OR IGNORE INTO facility_npi VALUES (?)", (key,))
            for resource in resources:
                self._merge_resource(resource)
            if not self.db.execute(
                "UPDATE request SET status='projected' WHERE kind='detail' AND payload=? AND status='received'", (key,)
            ).rowcount:
                raise ValueError("guardian_detail_not_received")

    def _merge_resource(self, resource):
        family, identifier, payload = resource["resourceType"], resource["id"], canonical_json(resource)
        if family == "Practitioner" and self.direct_people.by_npi:
            self.direct_people.check(resource)
        if self.db.execute("INSERT OR IGNORE INTO resource VALUES (?,?,?)", (family, identifier, payload)).rowcount:
            return
        (prior,) = self.db.execute(
            "SELECT payload FROM resource WHERE family=? AND id=?", (family, identifier)
        ).fetchone()
        if prior != payload:
            previous = strict_json(prior)
            if family == "Location" and "position" in resource and resource["position"] != previous.get("position"):
                previous, resource = self._site_positions(previous, resource)
            merged = canonical_json(merge_guardian_resources(previous, resource))
            if merged != prior:
                self.db.execute("UPDATE resource SET payload=? WHERE family=? AND id=?", (merged, family, identifier))

    def _site_positions(self, prior, incoming):
        """Omit conflicting positions permanently for this site within the acquired edition."""
        site_id = incoming["id"]
        if "position" in prior:
            self.db.execute("INSERT OR IGNORE INTO ambiguous_site_position VALUES (?)", (site_id,))
        elif not self.db.execute("SELECT 1 FROM ambiguous_site_position WHERE id=?", (site_id,)).fetchone():
            return prior, incoming
        return (
            {field: value for field, value in prior.items() if field != "position"},
            {field: value for field, value in incoming.items() if field != "position"},
        )

    def attempt_count(self):
        """Count charged requests including interrupted attempts and confirmed rate limits."""
        return self.db.execute("SELECT attempts FROM edition").fetchone()[0]

    def observe(self, scope, observations):
        """Exclude coordinate conflicts from cross-window coverage proofs."""
        with self.db:
            conflicts = self.db.executemany(
                "UPDATE observation SET lat=NULL,lon=NULL WHERE scope=? AND payload=? AND lat IS NOT NULL "
                "AND (lat IS NOT ? OR lon IS NOT ?)",
                ((scope, key, lat, lon) for key, lat, lon, *_ in observations),
            ).rowcount
            self.db.executemany(
                "INSERT OR IGNORE INTO observation VALUES (?,?,?,?,?,?)", ((scope, *row) for row in observations)
            )
            if conflicts:
                # A previously credited position may have closed a window earlier in this sweep.
                self.db.execute("DELETE FROM circle WHERE scope IN (?,?)", (scope, self.circle_scope(scope)))
                self.coverage_invalidated = True

    def has_locations_for_all_keys(self, scope, keys):
        """A reusable geographic proof needs unambiguous retained positions for its direct cards."""
        if not keys:
            return False
        missing = self.db.execute(
            "SELECT 1 FROM json_each(?) AS keys WHERE NOT EXISTS ("
            "SELECT 1 FROM observation WHERE scope=? AND payload=keys.value AND lat IS NOT NULL) LIMIT 1",
            (canonical_json(sorted(keys)), scope),
        ).fetchone()
        return missing is None

    def is_count_reconciled(self, scope, center, radius, keys, total):
        """Count only unambiguous same-selector identities safely inside this actual search circle."""
        lat, lon = center
        rows = self.db.execute(
            "SELECT payload,lat,lon FROM observation WHERE scope=? AND lat BETWEEN ? AND ?",
            (scope, lat - radius / 68, lat + radius / 68),
        )
        inside = len(keys)
        for key, row_lat, row_lon in rows:
            if key not in keys and distance_miles(lat, lon, row_lat, row_lon) * 1.01 + 0.1 < radius:
                inside += 1
                if inside > total:
                    return False
        return inside == total

    def boundary_names(self, scope, center, radius, keys, total):
        """Rank names for checking geometrically plausible boundary cards against the original search."""
        lat, lon = center
        rows = self.db.execute(
            "SELECT payload,lat,lon,office,dentist FROM observation WHERE scope=? AND lat BETWEEN ? AND ?",
            (scope, lat - radius / 68, lat + radius / 68),
        )
        candidates = Counter()
        nominal = len(keys)
        for key, row_lat, row_lon, office, dentist in rows:
            if key in keys:
                continue
            distance = distance_miles(lat, lon, row_lat, row_lon)
            if distance > radius:
                continue
            nominal += 1
            if distance * 1.01 + 0.1 >= radius:
                for field, name in (("officeName", office), ("dentistName", dentist)):
                    if isinstance(name, str) and 3 <= len(name) <= 200 and name.isprintable():
                        candidates[(field, name)] += 1
        if nominal < total:
            return ()
        return sorted(candidates, key=lambda item: (-candidates[item], item[0] != "officeName", item[1]))

    @staticmethod
    def circle_scope(scope):
        """Reuse complete coverage circles across regions sharing one state and search selector."""
        try:
            parts = strict_json(scope)
        except ValueError:
            return scope
        if isinstance(parts, list) and len(parts) == 4 and all(isinstance(part, str) for part in parts):
            return canonical_json([parts[0], "", parts[2], parts[3]])
        return scope

    def add_circle(self, scope, center, radius):
        """Record the maximum independently reconciled radius at this center."""
        circle_key = self.circle_scope(scope)
        with self.db:
            self.db.execute(
                "INSERT INTO circle VALUES (?,?,?,?) ON CONFLICT(scope,lat,lon) DO UPDATE "
                "SET radius=MAX(radius,excluded.radius)",
                (circle_key, *center, radius),
            )

    def covers_tile(self, scope, center, extent):
        """A prior complete circle covers a new rectangle only if its farthest corner also fits."""
        lat, lon = center
        circle_key = self.circle_scope(scope)
        rows = self.db.execute(
            "SELECT lat,lon,radius FROM circle WHERE scope=? AND lat BETWEEN ? AND ? AND radius>=?",
            (circle_key, lat - 3, lat + 3, extent),
        )
        return any(distance_miles(lat, lon, a, b) + extent < radius for a, b, radius in rows)

    def clear_gap(self, window):
        """Remove a covered cell from the outstanding coverage ledger."""
        with self.db:
            self.db.execute("DELETE FROM gap WHERE window=?", (canonical_json(window),))

    def has_gaps(self):
        """Detect unresolved geographic or publisher redirect gaps."""
        return bool(self.db.execute("SELECT 1 FROM gap LIMIT 1").fetchone())

    def record_delegation(self, query, window, destination):
        """Keep the exact source search and its delegated destination without following the handoff."""
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO delegation VALUES (?,?,?)",
                (canonical_json(query), canonical_json(window), destination),
            )

    def record_gap(self, window, reason, count, keys, observed_span):
        """Store an unresolved cell and its direct publisher evidence."""
        window_key = canonical_json(window)
        occurrences = Counter(keys)
        with self.db:
            prior = self.db.execute("SELECT keys,reason,reported FROM gap WHERE window=?", (window_key,)).fetchone()
            if prior:
                if prior[2] != count:
                    raise ValueError("guardian_search_count_mismatch")
                occurrences |= Counter(strict_json(prior[0]))
                if prior[1] == "direct_only_result_cap":
                    reason = prior[1]
            self.db.execute(
                "INSERT OR REPLACE INTO gap VALUES (?,?,?,?,?,?)",
                (window_key, window[0], reason, count, canonical_json(sorted(occurrences.elements())), observed_span),
            )

    def gap_scopes(self):
        """Provide independent selector scopes in bounded pages."""
        after = ""
        while rows := self.db.execute(
            "SELECT DISTINCT scope FROM gap WHERE scope>? ORDER BY scope LIMIT 32", (after,)
        ).fetchall():
            yield from (row[0] for row in rows)
            after = rows[-1][0]

    def gap_batches(self, scope):
        """Read one selector's unresolved search windows without revisiting cleared rows."""
        after = ""
        while rows := self.db.execute(
            "SELECT window,reported,keys,observed_span,reason FROM gap WHERE scope=? AND window>? "
            "AND reason IN ('unresolved_result_cap','direct_only_result_cap','search_cardinality_mismatch') "
            "ORDER BY window LIMIT 32",
            (scope, after),
        ).fetchall():
            for window, count, keys, observed_span, reason in rows:
                yield strict_json(window), count, Counter(strict_json(keys)), observed_span, reason
            after = rows[-1][0]

    def progress(self):
        """Report the live attempt and coverage counters without exposing provider records."""
        return {
            "origin_requests_by_kind": dict(self.db.execute("SELECT kind,amount FROM attempts")),
            "coverage_gaps": self.db.execute("SELECT count(*) FROM gap").fetchone()[0],
            "ambiguous_facility_lookups": self.ambiguous_facility_count(),
            "superseded_facility_requests": self.db.execute(
                "SELECT count(*) FROM request WHERE status='superseded'"
            ).fetchone()[0],
            "absent_detail_requests": self.db.execute(
                "SELECT count(*) FROM request WHERE kind='detail' AND status='absent'"
            ).fetchone()[0],
            "delegated_windows": self.db.execute("SELECT count(*) FROM delegation").fetchone()[0],
        }

    def iter_resources(self):
        """Yield normalized resources in canonical family and ID order."""
        for (payload,) in self.db.execute("SELECT payload FROM resource ORDER BY family,id"):
            yield strict_json(payload)

    def summary(self, families):
        """Require complete coverage and account for all normalized resource families."""
        if self.db.execute("SELECT 1 FROM gap LIMIT 1").fetchone():
            raise ValueError("guardian_directory_coverage_incomplete")
        if self.ambiguous_facility_count():
            raise ValueError("guardian_facility_lookup_coverage_incomplete")
        if self.db.execute("SELECT 1 FROM request WHERE status IN ('pending','sent') LIMIT 1").fetchone():
            raise ValueError("guardian_request_outcome_unresolved")
        if self.db.execute(
            "SELECT 1 FROM request WHERE kind='detail' AND status NOT IN ('projected','superseded','absent') LIMIT 1"
        ).fetchone():
            raise ValueError("guardian_detail_coverage_incomplete")
        counts = dict.fromkeys(families, 0)
        counts.update(self.db.execute("SELECT family,count(*) FROM resource GROUP BY family"))
        return {
            **self.progress(),
            "delegated_destinations": dict(
                self.db.execute("SELECT destination,count(*) FROM delegation GROUP BY destination")
            ),
            "partner_membership_complete": False,
            "origin_requests": self.attempt_count(),
            "requests_by_kind": dict(self.db.execute("SELECT kind,count(*) FROM request GROUP BY kind")),
            "resource_counts": counts,
            "facility_details_with_unattributed_npi": self.db.execute("SELECT count(*) FROM facility_npi").fetchone()[
                0
            ],
        }
