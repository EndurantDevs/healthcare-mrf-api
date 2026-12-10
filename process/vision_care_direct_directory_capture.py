# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable nationwide capture of the Vision Care Direct office and doctor directory."""

import json
import os
import re
import sqlite3
import string
from contextlib import asynccontextmanager, closing
from pathlib import Path
from tempfile import gettempdir

import aiohttp

from process.beam_directory_pacing import BeamAdaptiveSlots
from process.ext.source_http_proxy import SourceProxyError
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.superior_vision_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.vba_vision_directory_capture import _gather_cancelling
from process.vba_vision_directory_contract import US_JURISDICTIONS, VbaVisionDirectoryError
from process.vba_vision_directory_http import VbaVisionHTTP
from process.vision_care_direct_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SERVER_MAX_ROWS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    VisionCareDirectDirectoryError,
    details_url,
    parse_details,
    parse_office,
    parse_search,
    require,
    search_url,
)
from process.vision_care_direct_directory_normalization import (
    build_npi_resolution_inputs,
    normalize,
    unanimous_npis,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_store import _directory

MAX_CONCURRENCY = 8
MAX_REQUESTS_PER_SECOND = 6.0
MAX_ORIGIN_REQUESTS = 20_000
_PARSE_ATTEMPTS = 3
_ENUMERATION_ATTEMPTS = 3
_PROGRESS_INTERVAL_OFFICES = 250
_NEXT_CITY_CHARACTERS = string.ascii_lowercase + "'.- "
# The publisher matches city names as typed, and a few offices have a space before the city.
_FIRST_CITY_PREFIXES = (*string.ascii_lowercase, *(" " + letter for letter in string.ascii_lowercase))

__all__ = (
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "acquire_directory",
    "candidate_write_scope",
    "load_search_plan",
    "prepare_capture",
)


def load_search_plan():
    """Return this source's directory inside the persistent artifact volume."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    resolved = configured.resolve()
    require(
        configured.is_absolute()
        and resolved != Path("/")
        and not resolved.is_relative_to(Path(gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return _directory(resolved / SOURCE_ID)


class VisionCareDirectHTTP(VbaVisionHTTP):
    """Send the publisher's JSONP requests through the shared proxied, adaptively paced GET client."""

    request_headers = {
        "User-Agent": "HealthPorta-Provider-Directory/1.0",
        "Accept": "*/*",
        "Accept-Encoding": "gzip, deflate",
    }

    def __init__(self, session, proxy_binding, **options):
        super().__init__(session, proxy_binding, max_requests=MAX_ORIGIN_REQUESTS, **options)
        self.slots = BeamAdaptiveSlots(
            capacity=MAX_CONCURRENCY, initial_limit=4, max_rps=MAX_REQUESTS_PER_SECOND, rate_per_slot=1.0
        )

    async def _fetch(self, url, cursor, parse):
        for attempt in range(1, _PARSE_ATTEMPTS + 1):
            try:
                raw_bytes = await self._get_with_retries(url, f"{cursor}:{attempt}")
            except VbaVisionDirectoryError as error:
                raise VisionCareDirectDirectoryError(str(error).replace("vba_vision", PREFIX)) from error
            try:
                return parse(raw_bytes)
            except VisionCareDirectDirectoryError:
                if attempt == _PARSE_ATTEMPTS:
                    raise

    async def search(self, *, city="", state=""):
        """Return raw office rows by id for one city prefix, one state, or both."""
        return await self._fetch(search_url(city=city, state=state), f"search:{state}:{city}", parse_search)

    async def details(self, office_id):
        """Return one office's services and doctors."""
        return await self._fetch(details_url(office_id), f"details:{office_id}", parse_details)


class VisionCareDirectCapture:
    """Keep the office list and each office's details so a retry continues where the run stopped."""

    def __init__(self, connection):
        self.connection = connection
        self.resources = ()
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=NORMAL")
        with connection:
            connection.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS offices "
                "(office_id INTEGER PRIMARY KEY, row_json TEXT NOT NULL, details_json TEXT)"
            )

    def get_meta(self, key):
        """Return one stored JSON value, or None if absent."""
        found = self.connection.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return json.loads(found[0]) if found else None

    def set_meta(self, key, value):
        """Store one JSON value."""
        with self.connection:
            self._write_meta(key, value)

    def _write_meta(self, key, value):
        self.connection.execute("INSERT OR REPLACE INTO meta VALUES (?, ?)", (key, canonical_json(value)))

    def store_offices(self, rows_by_id):
        """Commit the complete cross-checked office list at once."""
        with self.connection:
            self.connection.executemany(
                "INSERT INTO offices (office_id, row_json) VALUES (?, ?)",
                ((office_id, canonical_json(row)) for office_id, row in sorted(rows_by_id.items())),
            )
            self._write_meta("offices_listed", len(rows_by_id))

    def store_details(self, office_id, details):
        """Keep one office's details, or drop an office the publisher has removed."""
        with self.connection:
            if details is None:
                self.connection.execute("DELETE FROM offices WHERE office_id = ?", (office_id,))
            else:
                self.connection.execute(
                    "UPDATE offices SET details_json = ? WHERE office_id = ?", (canonical_json(details), office_id)
                )

    def pending_offices(self):
        """Return offices whose details are not captured yet."""
        pending = self.connection.execute(
            "SELECT row_json FROM offices WHERE details_json IS NULL ORDER BY office_id"
        ).fetchall()
        return [parse_office(json.loads(row_json)) for (row_json,) in pending]

    def listings(self):
        """Return every captured office with its details."""
        captured = self.connection.execute("SELECT row_json, details_json FROM offices ORDER BY office_id")
        return [(parse_office(json.loads(row_json)), json.loads(details)) for row_json, details in captured]

    def iter_resources(self):
        """Stream the normalized resources built by prepare_capture."""
        return iter(self.resources)


async def _city_window(client, prefix):
    """Return every office whose city starts with the prefix, splitting a window that hits the row cap."""
    rows_by_id = await client.search(city=prefix)
    require(
        all(parse_office(row).city.lower().startswith(prefix.lstrip()) for row in rows_by_id.values()),
        "city_window_mismatch",
    )
    if len(rows_by_id) < SERVER_MAX_ROWS:
        return rows_by_id
    # shortcut: one city with 500 or more offices cannot be split and fails here; add a ZIP split if that happens.
    windows = await _gather_cancelling(_city_window(client, prefix + character) for character in _NEXT_CITY_CHARACTERS)
    split_rows_by_id = {office_id: row for window in windows for office_id, row in window.items()}
    require(rows_by_id.keys() <= split_rows_by_id.keys(), "city_window_incomplete")
    return split_rows_by_id


async def _check_state(client, state, listed_ids):
    """Compare an independent state search with the offices the city windows found in that state."""
    state_ids = (await client.search(state=state)).keys()
    is_complete = state_ids <= listed_ids if len(state_ids) >= SERVER_MAX_ROWS else state_ids == listed_ids
    require(is_complete, "state_check_mismatch")


async def _list_offices(client):
    windows = await _gather_cancelling(_city_window(client, prefix) for prefix in _FIRST_CITY_PREFIXES)
    rows_by_id = {office_id: row for window in windows for office_id, row in window.items()}
    require(rows_by_id, "empty")
    ids_by_state = {state: set() for state in US_JURISDICTIONS}
    for office_id, row in rows_by_id.items():
        office = parse_office(row)
        require(office.state in ids_by_state, "jurisdiction_invalid")
        if office.listed_state:
            ids_by_state[office.listed_state].add(office_id)
    await _gather_cancelling(_check_state(client, state, ids) for state, ids in sorted(ids_by_state.items()))
    return rows_by_id


async def list_offices(client):
    """List every office twice, by city and by state, and start over if the directory changed in between."""
    for attempt in range(1, _ENUMERATION_ATTEMPTS + 1):
        try:
            return await _list_offices(client)
        except VisionCareDirectDirectoryError as error:
            if attempt == _ENUMERATION_ATTEMPTS or not str(error).endswith(("_mismatch", "_incomplete")):
                raise


async def _office_details(client, office):
    try:
        return await client.details(office.office_id)
    except VisionCareDirectDirectoryError as error:
        if not str(error).endswith("_retry_exhausted"):
            raise
        # The publisher answers HTTP 500 for an office it removed after the search.
        rows_by_id = await client.search(city=office.city, state=office.listed_state)
        if office.office_id in rows_by_id or len(rows_by_id) >= SERVER_MAX_ROWS:
            raise
        return None


async def _capture_details(capture, client, cancel_check, progress):
    offices = capture.pending_offices()
    shared_queue = enumerate(offices, start=1)

    async def _work():
        for position, office in shared_queue:
            await cancel_check()
            capture.store_details(office.office_id, await _office_details(client, office))
            if position % _PROGRESS_INTERVAL_OFFICES == 0:
                await progress({f"{PREFIX}_offices_pending": len(offices) - position, **client.transport_snapshot()})

    await _gather_cancelling(_work() for _ in range(MAX_CONCURRENCY))


async def prepare_capture(directory, capture, proof_by_field, *, progress, cancel_check):
    """Resolve missing NPIs from read-only local reference data and build the Plan-Net resources."""
    listings = capture.listings()
    npi_by_doctor = capture.get_meta("npi_by_doctor")
    if npi_by_doctor is None:
        offices_by_id, clinician_entries = build_npi_resolution_inputs(listings)
        keys_by_office = compute_office_address_keys(offices_by_id)
        reference_index = await load_reference_index_from_db(
            directory, offices_by_id, clinician_entries, keys_by_office, cancel_check
        )
        npi_by_doctor = unanimous_npis(
            resolve_clinicians_from_reference_index(offices_by_id, clinician_entries, keys_by_office, reference_index)
        )
        capture.set_meta("npi_by_doctor", npi_by_doctor)
    capture.resources, summary_by_field = normalize(listings, npi_by_doctor)
    proof_by_field.update(summary_by_field)
    await progress({f"{PREFIX}_{name}": value for name, value in summary_by_field.items()})


@asynccontextmanager
async def acquire_directory(
    plan,
    root_run_id,
    binding,
    *,
    cancel_check,
    progress,
    pause,
    require_retained=False,
):
    """Capture the directory inside the source lock without holding any PostgreSQL lock."""
    require(
        isinstance(root_run_id, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id) is not None,
        "acquisition_root_invalid",
    )
    if binding is None:
        raise SourceProxyError(f"{PREFIX}_authenticated_proxy_required")
    lock = PTG2ArtifactStore(plan).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire() is not None, "capture_active")
    try:
        db_path = plan / root_run_id / "capture.sqlite3"
        require(db_path.is_file() or not require_retained, "retained_capture_required")
        _directory(db_path.parent)
        with closing(sqlite3.connect(db_path)) as connection:
            capture = VisionCareDirectCapture(connection)
            async with aiohttp.ClientSession() as session:
                client = VisionCareDirectHTTP(session, binding, pause=pause, cancel_check=cancel_check)
                if capture.get_meta("offices_listed") is None:
                    capture.store_offices(await list_offices(client))
                await _capture_details(capture, client, cancel_check, progress)
            yield (
                capture,
                {
                    "adapter_id": ADAPTER_ID,
                    "coverage_mode": COVERAGE_MODE,
                    "offices_listed": capture.get_meta("offices_listed"),
                    **client.transport_snapshot(),
                },
            )
    finally:
        lock.release()
