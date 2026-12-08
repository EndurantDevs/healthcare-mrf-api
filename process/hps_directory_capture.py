# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Resumable 50-egress-aware HPS PDX API capture, SQLite checkpointing, and retained replay."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import re
import sqlite3
import ssl
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import aiohttp

from process.hps_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    ANCHOR_DISTANCE_MILES,
    ANCHOR_ZIP,
    ATOMIC_PAYER_IDS,
    COVERAGE_MODE,
    DEFAULT_DIRECT_CONCURRENCY,
    DEFAULT_PROXY_CONCURRENCY,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    FETCH_URL,
    MAX_FETCH_ATTEMPTS,
    MAX_RESPONSE_BYTES,
    MAX_RESULT_WINDOW,
    NETWORKS_URL,
    OFFICE_TYPE_SEARCH_URL,
    ORG_NAME,
    PAGE_SIZE,
    PREFIX,
    PROXY_COOLDOWN_SECONDS,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    SOURCE_ID,
    SPECIALTY_MASTER_URL,
    TRANSPORT,
    URN,
    USER_AGENT,
    HpsDirectoryError,
    build_fetch_payload,
    clean_text,
    require,
    validate_networks_payload,
    validate_page_envelope,
    validate_specialties_payload,
    validated_url,
)
from process.hps_directory_normalization import (
    build_roster_from_entries,
    write_normalized_families,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _directory

_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CHUNK_BYTES = 256 * 1024

__all__ = [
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
    "CompletedHpsCapture",
    "HpsHTTPClient",
    "candidate_write_scope",
    "capture_hps_directory",
    "configured_root",
]


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".hps-", dir=file_path.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw_bytes)
            handle.flush()
            os.fsync(handle.fileno())
            os.fchmod(handle.fileno(), 0o640)
        os.replace(temp_name, file_path)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated HPS directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "hps_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "hps_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise HpsDirectoryError("hps_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedHpsCapture:
    """Immutable verified normalized M5 output ready for isolated candidate COPY."""

    path: Path
    manifest_by_field: dict[str, Any]
    capture_id: str

    @property
    def proof(self) -> dict[str, Any]:
        """Return a shallow copy of the verified completion manifest."""
        return dict(self.manifest_by_field)

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return verified normalized resource counts keyed by FHIR resource family."""
        return dict(self.manifest_by_field["resource_counts"])

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs = self.manifest_by_field.get("outputs_by_family")
        require(type(outputs) is dict and set(outputs) == set(RESOURCE_TYPES), "hps_directory_manifest_invalid")
        normalized_dir = self.path / "normalized"
        for family in RESOURCE_TYPES:
            meta = outputs[family]
            expected_count = meta.get("count")
            expected_sha = meta.get("sha256")
            filename = meta.get("filename")
            require(
                type(expected_count) is int
                and expected_count >= 0
                and type(expected_sha) is str
                and _SHA256_RE.fullmatch(expected_sha) is not None
                and filename == f"{family}.ndjson.gz",
                "hps_directory_manifest_invalid",
            )
            gz_path = normalized_dir / filename
            require(gz_path.is_file(), "hps_directory_normalized_missing")
            hasher = hashlib.sha256()
            observed = 0
            with gzip.open(gz_path, "rb") as handle:
                for raw_line in handle:
                    hasher.update(raw_line)
                    resource = json.loads(raw_line.decode("utf-8"))
                    require(
                        type(resource) is dict and resource.get("resourceType") == family,
                        "hps_directory_normalized_corrupt",
                    )
                    observed += 1
                    yield resource
            require(
                observed == expected_count and hasher.hexdigest() == expected_sha,
                "hps_directory_normalized_corrupt",
            )


class HpsHTTPClient:
    """Verified-TLS async HTTP client with 50-egress proxy rotation and backoff."""

    def __init__(self, *, proxy_binding: Any = None, max_attempts: int = MAX_FETCH_ATTEMPTS) -> None:
        self.proxy_binding = proxy_binding
        self.max_attempts = max_attempts
        self._ssl_ctx = ssl.create_default_context()
        self._session: aiohttp.ClientSession | None = None
        self._route_index = 0

    async def __aenter__(self) -> HpsHTTPClient:
        connector = aiohttp.TCPConnector(limit=64, ssl=self._ssl_ctx)
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS)
        self._session = aiohttp.ClientSession(connector=connector, timeout=timeout)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    def _select_proxy(self, target_url: str, excluded: set[str]) -> tuple[str | None, dict[str, Any]]:
        if self.proxy_binding is None:
            return None, {"ssl": self._ssl_ctx}
        cursor_key = f"hps:{self._route_index}"
        self._route_index += 1
        choice = self.proxy_binding.select(target_url, cursor_key, exclude_ids=frozenset(excluded))
        options_by_name = dict(choice.request_options)
        context = options_by_name.get("ssl")
        require(
            bool(options_by_name.get("proxy"))
            and isinstance(context, ssl.SSLContext)
            and context.check_hostname
            and context.verify_mode == ssl.CERT_REQUIRED,
            "hps_directory_proxy_required",
        )
        return choice.proxy_id, options_by_name

    def _defer_proxy(self, proxy_id: str | None) -> None:
        if self.proxy_binding is None or not proxy_id:
            return
        until = (datetime.now(UTC) + timedelta(seconds=PROXY_COOLDOWN_SECONDS)).isoformat().replace("+00:00", "Z")
        self.proxy_binding.defer(proxy_id, until)

    async def _read_bounded(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            total += len(chunk)
            require(total <= MAX_RESPONSE_BYTES, "hps_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def request_json(
        self,
        method: str,
        url: str,
        *,
        body: dict[str, Any] | None = None,
        cancel_check=None,
    ) -> Any:
        """Send a bounded JSON GET/POST request with proxy rotation on 403/429 and retry on 5xx."""
        require(self._session is not None, "hps_directory_session_uninitialized")
        target_url = validated_url(url, allowed_hosts=ALLOWED_HOSTS)
        headers_by_name = {
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        }
        body_bytes = None
        if body is not None:
            headers_by_name["Content-Type"] = "application/json"
            body_bytes = json.dumps(body, separators=(",", ":")).encode("utf-8")

        excluded_proxies: set[str] = set()
        for attempt in range(self.max_attempts):
            if cancel_check is not None:
                await cancel_check()
            proxy_id, request_options = self._select_proxy(target_url, excluded_proxies)
            try:
                async with self._session.request(
                    method,
                    target_url,
                    data=body_bytes,
                    headers=headers_by_name,
                    allow_redirects=False,
                    **request_options,
                ) as response:
                    raw = await self._read_bounded(response)
                    status = response.status
            except aiohttp.ClientError, TimeoutError:
                if proxy_id:
                    excluded_proxies.add(proxy_id)
                if attempt + 1 >= self.max_attempts:
                    raise HpsDirectoryError("hps_directory_http_failed") from None
                await asyncio.sleep(retry_delay(attempt))
                continue

            if status == 200:
                return strict_json(raw.decode("utf-8")) if raw.strip() else None
            if status in {403, 429}:
                if proxy_id:
                    self._defer_proxy(proxy_id)
                    excluded_proxies.add(proxy_id)
                if attempt + 1 >= self.max_attempts:
                    raise HpsDirectoryError(f"hps_directory_http_{status}")
                await asyncio.sleep(retry_delay(attempt))
                continue
            if status in _TRANSIENT_STATUSES and attempt + 1 < self.max_attempts:
                await asyncio.sleep(retry_delay(attempt))
                continue
            raise HpsDirectoryError("hps_directory_http_status_invalid")
        raise HpsDirectoryError("hps_directory_http_failed")


class HpsCaptureStore:
    """Durable SQLite checkpoint store for resumable HPS slice/page capture."""

    def __init__(self, db_path: Path) -> None:
        _directory(db_path.parent)
        self._conn = sqlite3.connect(db_path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS slices ("
            "slice_key TEXT PRIMARY KEY, payer_id INTEGER NOT NULL, kind TEXT NOT NULL, "
            "filter_value TEXT NOT NULL, total_elements INTEGER NOT NULL, "
            "total_pages INTEGER NOT NULL, completed INTEGER NOT NULL DEFAULT 0)"
        )
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS pages ("
            "slice_key TEXT NOT NULL, page_num INTEGER NOT NULL, payer_id INTEGER NOT NULL, "
            "payload_gz BLOB NOT NULL, PRIMARY KEY (slice_key, page_num))"
        )
        self._conn.execute("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        self._conn.commit()

    def close(self) -> None:
        """Close the SQLite connection cleanly."""
        self._conn.close()

    def record_root_run_id(self, root_run_id: str) -> None:
        """Bind this SQLite checkpoint to one acquisition root run ID."""
        row = self._conn.execute("SELECT value FROM meta WHERE key = 'root_run_id'").fetchone()
        if row is not None:
            require(row[0] == root_run_id, "hps_directory_retained_capture_required")
            return
        self._conn.execute("INSERT INTO meta(key, value) VALUES ('root_run_id', ?)", (root_run_id,))
        self._conn.commit()

    def has_resumable_progress(self, root_run_id: str) -> bool:
        """Return True when this SQLite checkpoint has recorded slice or page state for root_run_id."""
        row = self._conn.execute("SELECT value FROM meta WHERE key = 'root_run_id'").fetchone()
        if row is not None and row[0] != root_run_id:
            return False
        slice_count = self._conn.execute("SELECT COUNT(*) FROM slices").fetchone()[0]
        page_count = self._conn.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
        return bool(slice_count or page_count)

    def is_slice_completed(self, slice_key: str) -> bool:
        """Return True when all pages of this slice have been persisted."""
        row = self._conn.execute("SELECT completed FROM slices WHERE slice_key = ?", (slice_key,)).fetchone()
        return bool(row and row[0] == 1)

    def persisted_pages(self, slice_key: str) -> set[int]:
        """Return the set of page indices already saved for a slice."""
        rows = self._conn.execute("SELECT page_num FROM pages WHERE slice_key = ?", (slice_key,)).fetchall()
        return {int(r[0]) for r in rows}

    def clear_slice_pages(self, slice_key: str) -> None:
        """Discard partial pages from an incomplete slice before recapturing it."""
        self._conn.execute("DELETE FROM pages WHERE slice_key = ?", (slice_key,))

    def upsert_slice(self, slice_key: str, payer_id: int, kind: str, filter_value: str, total: int, pages: int) -> None:
        """Record discovered slice totals before or during pagination."""
        self._conn.execute(
            "INSERT INTO slices(slice_key, payer_id, kind, filter_value, total_elements, total_pages, completed) "
            "VALUES (?, ?, ?, ?, ?, ?, 0) "
            "ON CONFLICT(slice_key) DO UPDATE SET total_elements=excluded.total_elements, total_pages=excluded.total_pages",
            (slice_key, payer_id, kind, filter_value, total, pages),
        )
        self._conn.commit()

    def save_page(self, slice_key: str, page_num: int, payer_id: int, rows: list[dict[str, Any]]) -> None:
        """Persist one compressed page of raw HPS PDX rows."""
        blob = gzip.compress(json.dumps(rows, separators=(",", ":")).encode("utf-8"), mtime=0)
        self._conn.execute(
            "INSERT OR REPLACE INTO pages(slice_key, page_num, payer_id, payload_gz) VALUES (?, ?, ?, ?)",
            (slice_key, page_num, payer_id, blob),
        )
        self._conn.commit()

    def commit_slice_complete(self, slice_key: str) -> None:
        """Mark a slice durably complete."""
        self._conn.execute("UPDATE slices SET completed = 1 WHERE slice_key = ?", (slice_key,))
        self._conn.commit()

    def load_all_entries(self, active_slice_keys: set[str] | None = None) -> list[tuple[int, dict[str, Any]]]:
        """Read completed persisted raw HPS entries for the active slice plan in deterministic order."""
        entries: list[tuple[int, dict[str, Any]]] = []
        cursor = self._conn.execute(
            "SELECT p.slice_key, p.payer_id, p.payload_gz "
            "FROM pages p INNER JOIN slices s ON s.slice_key = p.slice_key "
            "WHERE s.completed = 1 ORDER BY p.slice_key ASC, p.page_num ASC"
        )
        for slice_key, payer_id, blob in cursor:
            if active_slice_keys is not None and slice_key not in active_slice_keys:
                continue
            rows = json.loads(gzip.decompress(blob).decode("utf-8"))
            for row in rows:
                entries.append((int(payer_id), row))
        return entries

    def stats(self, active_slice_keys: set[str] | None = None) -> tuple[int, int]:
        """Return (completed_slices, total_pages) for completed active slices."""
        if active_slice_keys is None:
            slices = self._conn.execute("SELECT COUNT(*) FROM slices WHERE completed = 1").fetchone()[0]
            pages = self._conn.execute(
                "SELECT COUNT(*) FROM pages p INNER JOIN slices s ON s.slice_key = p.slice_key WHERE s.completed = 1"
            ).fetchone()[0]
            return int(slices), int(pages)
        completed_keys = {
            row[0]
            for row in self._conn.execute("SELECT slice_key FROM slices WHERE completed = 1").fetchall()
            if row[0] in active_slice_keys
        }
        pages = sum(
            1 for (key,) in self._conn.execute("SELECT slice_key FROM pages").fetchall() if key in completed_keys
        )
        return len(completed_keys), pages


@dataclass(frozen=True)
class _HpsSliceSpec:
    """Identity and request body for one bounded HPS PDX query slice."""

    slice_key: str
    payer_id: int
    kind: str
    filter_value: str
    request_body: dict[str, Any]


async def _fetch_office_types(client: HpsHTTPClient, payer_id: int, cancel_check) -> tuple[str, ...]:
    request_body = build_fetch_payload(payer_id=payer_id, zip_code=ANCHOR_ZIP, distance=ANCHOR_DISTANCE_MILES)
    first = await client.request_json(
        "POST", f"{OFFICE_TYPE_SEARCH_URL}?size={PAGE_SIZE}&page=0", body=request_body, cancel_check=cancel_check
    )
    total, total_pages, first_entries = validate_page_envelope(first)
    _validate_slice_page_bounds(total, total_pages, first_entries)
    office_types: list[str] = []
    seen_types: set[str] = set()
    for entry in first_entries:
        if (val := clean_text(entry.get("officeType"))) and val not in seen_types:
            seen_types.add(val)
            office_types.append(val)
    for pg in range(1, total_pages):
        doc = await client.request_json(
            "POST", f"{OFFICE_TYPE_SEARCH_URL}?size={PAGE_SIZE}&page={pg}", body=request_body, cancel_check=cancel_check
        )
        page_total, page_total_pages, page_entries = validate_page_envelope(doc)
        require(
            page_total == total
            and page_total_pages == total_pages
            and len(page_entries) == _expected_page_rows(total, total_pages, pg),
            "hps_directory_page_consistency_failed",
        )
        for entry in page_entries:
            if (val := clean_text(entry.get("officeType"))) and val not in seen_types:
                seen_types.add(val)
                office_types.append(val)
    return tuple(office_types)


async def _gather_cancellable(coros: list[Any]) -> list[Any]:
    tasks = [asyncio.create_task(coro) for coro in coros]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _expected_page_rows(total: int, total_pages: int, page_num: int) -> int:
    if total == 0:
        return 0
    if page_num + 1 < total_pages:
        return PAGE_SIZE
    return total - (total_pages - 1) * PAGE_SIZE


def _validate_slice_page_bounds(total: int, total_pages: int, first_entries: list[dict[str, Any]]) -> None:
    require(total <= MAX_RESULT_WINDOW, "hps_directory_slice_exceeds_window")
    if total == 0:
        require(total_pages == 0 and not first_entries, "hps_directory_page_bounds_invalid")
        return
    expected_pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    max_pages = MAX_RESULT_WINDOW // PAGE_SIZE
    require(total_pages == expected_pages and total_pages <= max_pages, "hps_directory_page_bounds_invalid")
    require(len(first_entries) == _expected_page_rows(total, total_pages, 0), "hps_directory_page_consistency_failed")


async def _persist_slice_pages(
    client: HpsHTTPClient,
    store: HpsCaptureStore,
    sem: asyncio.Semaphore,
    spec: _HpsSliceSpec,
    *,
    total: int,
    total_pages: int,
    first_entries: list[dict[str, Any]],
    cancel_check,
) -> None:
    _validate_slice_page_bounds(total, total_pages, first_entries)
    store.clear_slice_pages(spec.slice_key)
    store.upsert_slice(spec.slice_key, spec.payer_id, spec.kind, spec.filter_value, total, total_pages)
    if total == 0:
        store.commit_slice_complete(spec.slice_key)
        return
    store.save_page(spec.slice_key, 0, spec.payer_id, first_entries)

    async def _fetch_one(pg: int) -> tuple[int, list[dict[str, Any]]]:
        async with sem:
            doc = await client.request_json(
                "POST", f"{FETCH_URL}?size={PAGE_SIZE}&page={pg}", body=spec.request_body, cancel_check=cancel_check
            )
        page_total, page_total_pages, page_entries = validate_page_envelope(doc)
        require(
            page_total == total
            and page_total_pages == total_pages
            and len(page_entries) == _expected_page_rows(total, total_pages, pg),
            "hps_directory_page_consistency_failed",
        )
        return pg, page_entries

    for batch_start in range(1, total_pages, 32):
        batch = range(batch_start, min(batch_start + 32, total_pages))
        page_results = await _gather_cancellable([_fetch_one(pg) for pg in batch])
        for pg, page_entries in page_results:
            store.save_page(spec.slice_key, pg, spec.payer_id, page_entries)
    store.commit_slice_complete(spec.slice_key)


async def _capture_slice(
    client: HpsHTTPClient,
    store: HpsCaptureStore,
    sem: asyncio.Semaphore,
    *,
    payer_id: int,
    kind: str,
    filter_value: str,
    cancel_check,
) -> str:
    base_key = f"{payer_id}|{kind}|{filter_value}"
    if store.is_slice_completed(base_key):
        return base_key
    filter_kwargs = {"speciality": filter_value} if kind == "specialty" else {"office_type": filter_value}
    base_spec = _HpsSliceSpec(
        slice_key=base_key,
        payer_id=payer_id,
        kind=kind,
        filter_value=filter_value,
        request_body=build_fetch_payload(payer_id=payer_id, **filter_kwargs),
    )
    async with sem:
        probe = await client.request_json(
            "POST", f"{FETCH_URL}?size={PAGE_SIZE}&page=0", body=base_spec.request_body, cancel_check=cancel_check
        )
    if probe is None:
        store.clear_slice_pages(base_key)
        store.upsert_slice(base_key, payer_id, kind, filter_value, 0, 0)
        store.commit_slice_complete(base_key)
        return base_key
    total, total_pages, first_entries = validate_page_envelope(probe)
    await _persist_slice_pages(
        client,
        store,
        sem,
        base_spec,
        total=total,
        total_pages=total_pages,
        first_entries=first_entries,
        cancel_check=cancel_check,
    )
    return base_key


def _load_completed_capture(run_dir: Path, root_run_id: str) -> CompletedHpsCapture | None:
    manifest_path = run_dir / "complete.json"
    if not manifest_path.is_file():
        return None
    manifest_by_field = json.loads(manifest_path.read_text(encoding="utf-8"))
    require(
        type(manifest_by_field) is dict
        and manifest_by_field.get("adapter_id") == ADAPTER_ID
        and manifest_by_field.get("source_id") == SOURCE_ID
        and manifest_by_field.get("root_run_id") == root_run_id,
        "hps_directory_manifest_invalid",
    )
    outputs_by_family = manifest_by_field.get("outputs_by_family")
    require(
        type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
        "hps_directory_manifest_invalid",
    )
    expected_sha = hashlib.sha256(canonical_json(outputs_by_family).encode("utf-8")).hexdigest()
    require(manifest_by_field.get("capture_sha256") == expected_sha, "hps_directory_manifest_invalid")
    return CompletedHpsCapture(path=run_dir, manifest_by_field=manifest_by_field, capture_id=expected_sha)


async def _run_capture_slices(
    client: HpsHTTPClient,
    store: HpsCaptureStore,
    sem: asyncio.Semaphore,
    *,
    progress_callback,
    cancel_check,
) -> tuple[tuple[int, ...], set[str]]:
    networks_doc = await client.request_json("GET", NETWORKS_URL, cancel_check=cancel_check)
    observed_payers = validate_networks_payload(networks_doc)
    specialties_doc = await client.request_json("GET", SPECIALTY_MASTER_URL, cancel_check=cancel_check)
    specialties = validate_specialties_payload(specialties_doc)
    work_items: list[tuple[int, str, str]] = []
    for payer_id in ATOMIC_PAYER_IDS:
        office_types = await _fetch_office_types(client, payer_id, cancel_check)
        work_items.extend((payer_id, "specialty", spec) for spec in specialties)
        work_items.extend((payer_id, "office_type", ot) for ot in office_types)
    active_slice_keys: set[str] = set()
    total_slices = len(work_items)
    for idx in range(0, total_slices, 16):
        batch = work_items[idx : idx + 16]
        completed_batch_keys = await _gather_cancellable(
            [
                _capture_slice(client, store, sem, payer_id=pid, kind=kind, filter_value=val, cancel_check=cancel_check)
                for pid, kind, val in batch
            ]
        )
        active_slice_keys.update(completed_batch_keys)
        if progress_callback is not None:
            await progress_callback(
                {
                    "phase": "capture",
                    "completed_slices": min(idx + len(batch), total_slices),
                    "total_slices": total_slices,
                }
            )
    return observed_payers, active_slice_keys


def _build_capture_manifest(
    *,
    root_run_id: str,
    observed_payers: tuple[int, ...],
    completed_slices: int,
    total_pages: int,
    summary: Any,
    capture_sha: str,
) -> dict[str, Any]:
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "entry_id": ENTRY_ID,
        "root_run_id": root_run_id,
        "endpoint_scope": ENDPOINT_SCOPE,
        "observed_atomic_payers": list(observed_payers),
        "completed_slices": completed_slices,
        "total_pages": total_pages,
        "total_offices": summary.total_offices,
        "total_practitioners": summary.total_practitioners,
        "practitioners_with_npi": summary.practitioners_with_npi,
        "practitioners_without_npi": summary.practitioners_without_npi,
        "network_role_counts": summary.network_role_counts,
        "network_affiliation_counts": summary.network_affiliation_counts,
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "capture_sha256": capture_sha,
        "completed_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
    }


def _has_resumable_checkpoint(checkpoint_path: Path, root_run_id: str) -> bool:
    if not checkpoint_path.is_file():
        return False
    store = HpsCaptureStore(checkpoint_path)
    try:
        return store.has_resumable_progress(root_run_id)
    finally:
        store.close()


async def _acquire_raw_entries(
    checkpoint_path: Path,
    root_run_id: str,
    *,
    proxy_binding: Any,
    http_client: HpsHTTPClient | None,
    progress_callback,
    cancel_check,
) -> tuple[tuple[int, ...], list[tuple[int, dict[str, Any]]], int, int]:
    concurrency = DEFAULT_PROXY_CONCURRENCY if proxy_binding is not None else DEFAULT_DIRECT_CONCURRENCY
    sem = asyncio.Semaphore(concurrency)
    store = HpsCaptureStore(checkpoint_path)
    try:
        store.record_root_run_id(root_run_id)
        is_managed_client = http_client is None
        client = http_client if http_client is not None else HpsHTTPClient(proxy_binding=proxy_binding)
        if is_managed_client:
            await client.__aenter__()
        try:
            observed_payers, active_slice_keys = await _run_capture_slices(
                client, store, sem, progress_callback=progress_callback, cancel_check=cancel_check
            )
        finally:
            if is_managed_client:
                await client.__aexit__(None, None, None)
        raw_entries = store.load_all_entries(active_slice_keys)
        completed_slices, total_pages = store.stats(active_slice_keys)
        return observed_payers, raw_entries, completed_slices, total_pages
    finally:
        store.close()


async def capture_hps_directory(
    *,
    root_run_id: str,
    proxy_binding: Any = None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    allow_incomplete_resume: bool = False,
    http_client: HpsHTTPClient | None = None,
    artifact_root: Path | None = None,
) -> CompletedHpsCapture:
    """Acquire all three HPS PDX networks into verified sorted Plan-Net M5 NDJSON."""
    base_root = _directory(artifact_root) if artifact_root is not None else configured_root()
    run_dir = _directory(base_root / root_run_id)
    if existing := _load_completed_capture(run_dir, root_run_id):
        return existing
    checkpoint_path = run_dir / "capture.sqlite3"
    if require_retained and not (allow_incomplete_resume and _has_resumable_checkpoint(checkpoint_path, root_run_id)):
        raise HpsDirectoryError("hps_directory_retained_capture_required")

    observed_payers, raw_entries, completed_slices, total_pages = await _acquire_raw_entries(
        checkpoint_path,
        root_run_id,
        proxy_binding=proxy_binding,
        http_client=http_client,
        progress_callback=progress_callback,
        cancel_check=cancel_check,
    )
    offices_by_id, practitioners_by_id, roles_by_pair = build_roster_from_entries(raw_entries)
    summary = write_normalized_families(run_dir / "normalized", offices_by_id, practitioners_by_id, roles_by_pair)
    capture_sha = hashlib.sha256(canonical_json(summary.outputs_by_family).encode("utf-8")).hexdigest()
    manifest_by_field = _build_capture_manifest(
        root_run_id=root_run_id,
        observed_payers=observed_payers,
        completed_slices=completed_slices,
        total_pages=total_pages,
        summary=summary,
        capture_sha=capture_sha,
    )
    _atomic_write_bytes(run_dir / "complete.json", (canonical_json(manifest_by_field) + "\n").encode("utf-8"))
    return CompletedHpsCapture(path=run_dir, manifest_by_field=manifest_by_field, capture_id=capture_sha)
