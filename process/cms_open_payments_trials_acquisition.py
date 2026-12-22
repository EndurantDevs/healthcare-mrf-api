# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Dynamic Open Payments metastore acquisition and batched ClinicalTrials.gov v2 enrichment."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse

import aiohttp

from process.cms_open_payments_trials_rows import (
    ERROR_PREFIX,
    normalize_ctgov_study,
    parse_valid_nct_id,
)
from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile import _hash, _now
from process.massachusetts_profile_acquisition import write_new_json
from process.socrata_license_roster import is_html_document_bytes

OPEN_PAYMENTS_METASTORE_URL = "https://openpaymentsdata.cms.gov/api/1/metastore/schemas/dataset/items"
CLINICAL_TRIALS_API_URL = "https://clinicaltrials.gov/api/v2/studies"
CLINICAL_TRIALS_FIELDS = (
    "NCTId,BriefTitle,OfficialTitle,OverallStatus,StudyType,Phase,Condition,"
    "LeadSponsorName,StartDate,PrimaryCompletionDate,CompletionDate,LastUpdatePostDate"
)

DEFAULT_MAX_PROGRAM_YEARS = 5
MAX_METASTORE_BYTES = 16 * 1024 * 1024
MAX_CSV_BYTES = 2 * 1024 * 1024 * 1024
MAX_CTGOV_RESPONSE_BYTES = 8 * 1024 * 1024
STREAM_CHUNK_BYTES = 64 * 1024
CHECKPOINT_INTERVAL_BYTES = 4 * 1024 * 1024
CHECKPOINT_INTERVAL_SECONDS = 2.0

CTGOV_BATCH_SIZE = 50
CTGOV_PAGE_SIZE = 100
CTGOV_CONCURRENCY = 3
CTGOV_REQUEST_INTERVAL_SECONDS = 0.35
_CTGOV_MAX_ATTEMPTS = 5
_CTGOV_MAX_PAGES_PER_BATCH = 20
_CTGOV_MAX_RETRY_AFTER_SECONDS = 60.0
_TRANSIENT_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504})
_OPEN_PAYMENTS_MAX_ATTEMPTS = 3
_OPEN_PAYMENTS_TRANSIENT_STATUSES = _TRANSIENT_HTTP_STATUSES | {408}

_STANDARD_HTTP_USER_AGENT = "Mozilla/5.0"
_RESEARCH_TITLE_RE = re.compile(r"^(20\d{2})\s+Research Payment Data$")
_SHA256_RE = re.compile(r"^[a-f0-9]{64}$")

CheckpointCallback = Callable[[], Awaitable[None]]


class _ChunkedContentStream(Protocol):
    def iter_chunked(self, n: int, /) -> Any:
        """Yield bounded response chunks."""


class _ChunkedStreamResponse(Protocol):
    @property
    def content(self) -> _ChunkedContentStream:
        """Return the chunk-iterable response stream."""


@dataclass(frozen=True)
class OpenPaymentsDatasetEntry:
    """Resolved CMS Open Payments Research dataset entry for one program year."""

    program_year: int
    title: str
    identifier: str
    modified: str
    download_url: str


@dataclass(frozen=True)
class AcquiredCsvFile:
    """Downloaded or resumed Open Payments CSV file verified by SHA-256."""

    program_year: int
    path: Path
    download_url: str
    identifier: str
    modified: str
    content_sha256: str
    content_bytes: int
    is_resumed: bool


def _is_valid_https_url(candidate: object) -> bool:
    if not isinstance(candidate, str) or not candidate.strip():
        return False
    parsed = urlparse(candidate.strip())
    return parsed.scheme == "https" and bool(parsed.netloc)


def _select_research_csv_url(distributions: Any) -> str | None:
    if not isinstance(distributions, list):
        return None
    for dist in distributions:
        if not isinstance(dist, Mapping):
            continue
        url = str(dist.get("downloadURL") or "").strip()
        if not _is_valid_https_url(url):
            continue
        parsed_path = urlparse(url).path
        if "OP_DTL_RSRCH_" in parsed_path and parsed_path.lower().endswith(".csv"):
            return url
    return None


def resolve_open_payments_datasets(
    metastore_items: Sequence[Any],
    *,
    max_program_years: int = DEFAULT_MAX_PROGRAM_YEARS,
    program_years: Sequence[int] | None = None,
) -> list[OpenPaymentsDatasetEntry]:
    """Select newest CMS Open Payments Research Payment Data CSV entries dynamically from metastore."""
    if not isinstance(metastore_items, Sequence) or isinstance(metastore_items, (str, bytes)):
        raise ValueError(f"{ERROR_PREFIX}_catalog_invalid")
    entries_by_year: dict[int, OpenPaymentsDatasetEntry] = {}
    for dataset_entry in metastore_items:
        if not isinstance(dataset_entry, Mapping):
            continue
        title = str(dataset_entry.get("title") or "").strip()
        match = _RESEARCH_TITLE_RE.fullmatch(title)
        if match is None:
            continue
        csv_url = _select_research_csv_url(dataset_entry.get("distribution"))
        if csv_url is None:
            continue
        program_year = int(match.group(1))
        entry = OpenPaymentsDatasetEntry(
            program_year=program_year,
            title=title,
            identifier=str(dataset_entry.get("identifier") or "").strip(),
            modified=str(dataset_entry.get("modified") or "").strip(),
            download_url=csv_url,
        )
        incumbent = entries_by_year.get(program_year)
        if incumbent is None or entry.modified >= incumbent.modified:
            entries_by_year[program_year] = entry
    if not entries_by_year:
        raise ValueError(f"{ERROR_PREFIX}_catalog_dataset_missing")
    if program_years is not None:
        selected_entries: list[OpenPaymentsDatasetEntry] = []
        for year in sorted(set(program_years), reverse=True):
            if year not in entries_by_year:
                raise ValueError(f"{ERROR_PREFIX}_program_year_missing:{year}")
            selected_entries.append(entries_by_year[year])
        return selected_entries
    ordered_entries = sorted(entries_by_year.values(), key=lambda entry: entry.program_year, reverse=True)
    return ordered_entries[:max_program_years]


async def _stream_bounded_bytes(response: _ChunkedStreamResponse, *, max_bytes: int) -> bytes:
    buffer = bytearray()
    async for chunk in response.content.iter_chunked(STREAM_CHUNK_BYTES):
        buffer.extend(chunk)
        if len(buffer) > max_bytes:
            raise RuntimeError(f"{ERROR_PREFIX}_size_limit_exceeded")
    raw_bytes = bytes(buffer)
    if is_html_document_bytes(raw_bytes):
        raise RuntimeError(f"{ERROR_PREFIX}_unexpected_html_response")
    return raw_bytes


async def _maybe_run_checkpoint(
    checkpoint: CheckpointCallback | None,
    bytes_since_checkpoint: int,
    last_checkpoint: float,
    *,
    checkpoint_bytes: int,
    checkpoint_seconds: float,
) -> tuple[int, float]:
    if checkpoint is None:
        return bytes_since_checkpoint, last_checkpoint
    now_mono = time.monotonic()
    if bytes_since_checkpoint >= checkpoint_bytes or (now_mono - last_checkpoint >= checkpoint_seconds):
        await checkpoint()
        return 0, now_mono
    return bytes_since_checkpoint, last_checkpoint


async def _stream_bounded_csv_file(
    response: _ChunkedStreamResponse,
    target_path: Path,
    *,
    max_bytes: int = MAX_CSV_BYTES,
    checkpoint: CheckpointCallback | None = None,
    checkpoint_bytes: int = CHECKPOINT_INTERVAL_BYTES,
    checkpoint_seconds: float = CHECKPOINT_INTERVAL_SECONDS,
) -> tuple[str, int]:
    _reject_symlinks(target_path)
    digest = hashlib.sha256()
    total_bytes = 0
    bytes_since_checkpoint = 0
    last_checkpoint = time.monotonic()
    is_first_chunk = True
    try:
        with target_path.open("wb") as handle:
            async for chunk in response.content.iter_chunked(STREAM_CHUNK_BYTES):
                if is_first_chunk and chunk and is_html_document_bytes(chunk):
                    raise RuntimeError(f"{ERROR_PREFIX}_unexpected_html_response")
                if chunk:
                    is_first_chunk = False
                total_bytes += len(chunk)
                if total_bytes > max_bytes:
                    raise RuntimeError(f"{ERROR_PREFIX}_size_limit_exceeded")
                digest.update(chunk)
                handle.write(chunk)
                bytes_since_checkpoint, last_checkpoint = await _maybe_run_checkpoint(
                    checkpoint,
                    bytes_since_checkpoint + len(chunk),
                    last_checkpoint,
                    checkpoint_bytes=checkpoint_bytes,
                    checkpoint_seconds=checkpoint_seconds,
                )
    except BaseException:
        target_path.unlink(missing_ok=True)
        raise
    if total_bytes <= 0:
        target_path.unlink(missing_ok=True)
        raise RuntimeError(f"{ERROR_PREFIX}_csv_empty")
    return digest.hexdigest(), total_bytes


def _file_sha256_and_bytes(file_path: Path) -> tuple[str, int]:
    _reject_symlinks(file_path)
    digest = hashlib.sha256()
    total_bytes = 0
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(STREAM_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            total_bytes += len(chunk)
    return digest.hexdigest(), total_bytes


def _try_resume_csv(
    resume_dir: Path | None,
    entry: OpenPaymentsDatasetEntry,
) -> AcquiredCsvFile | None:
    if resume_dir is None:
        return None
    csv_path = resume_dir / f"op_dtl_rsrch_{entry.program_year}.csv"
    meta_path = resume_dir / f"op_dtl_rsrch_{entry.program_year}.meta.json"
    _reject_symlinks(csv_path)
    _reject_symlinks(meta_path)
    if not csv_path.is_file() or not meta_path.is_file():
        return None
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except ValueError, OSError:
        return None
    if (
        not isinstance(meta, dict)
        or meta.get("download_url") != entry.download_url
        or meta.get("identifier") != entry.identifier
        or meta.get("modified") != entry.modified
        or not isinstance(meta.get("content_sha256"), str)
        or not _SHA256_RE.fullmatch(meta["content_sha256"])
    ):
        return None
    actual_sha, actual_bytes = _file_sha256_and_bytes(csv_path)
    if actual_sha != meta["content_sha256"] or actual_bytes <= 0:
        return None
    return AcquiredCsvFile(
        program_year=entry.program_year,
        path=csv_path,
        download_url=entry.download_url,
        identifier=entry.identifier,
        modified=entry.modified,
        content_sha256=actual_sha,
        content_bytes=actual_bytes,
        is_resumed=True,
    )


async def _fetch_metastore_bytes_once(
    session: aiohttp.ClientSession,
    metastore_url: str,
    attempt: int,
) -> tuple[bytes | None, float]:
    async with session.get(metastore_url) as response:
        if response.status == 200:
            return await _stream_bounded_bytes(response, max_bytes=MAX_METASTORE_BYTES), 0.0
        if response.status in _OPEN_PAYMENTS_TRANSIENT_STATUSES and attempt < _OPEN_PAYMENTS_MAX_ATTEMPTS:
            return None, _parse_retry_after_seconds(response.headers.get("Retry-After"), attempt)
        raise RuntimeError(f"{ERROR_PREFIX}_catalog_http_{response.status}")


async def _fetch_metastore_bytes(
    session: aiohttp.ClientSession,
    metastore_url: str,
    checkpoint: CheckpointCallback | None,
) -> bytes:
    for attempt in range(1, _OPEN_PAYMENTS_MAX_ATTEMPTS + 1):
        if checkpoint is not None:
            await checkpoint()
        try:
            payload_bytes, retry_delay = await _fetch_metastore_bytes_once(session, metastore_url, attempt)
        except aiohttp.ClientError, TimeoutError:
            if attempt >= _OPEN_PAYMENTS_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(_parse_retry_after_seconds(None, attempt))
            continue
        if payload_bytes is not None:
            return payload_bytes
        await asyncio.sleep(retry_delay)
    raise RuntimeError(f"{ERROR_PREFIX}_catalog_retries_exhausted")


async def _download_year_csv_once(
    session: aiohttp.ClientSession,
    entry: OpenPaymentsDatasetEntry,
    target_path: Path,
    attempt: int,
    checkpoint: CheckpointCallback | None,
) -> tuple[tuple[str, int] | None, float]:
    async with session.get(entry.download_url, headers={"Accept": "*/*"}) as csv_response:
        if csv_response.status == 200:
            streamed = await _stream_bounded_csv_file(
                csv_response,
                target_path,
                max_bytes=MAX_CSV_BYTES,
                checkpoint=checkpoint,
            )
            return streamed, 0.0
        if csv_response.status in _OPEN_PAYMENTS_TRANSIENT_STATUSES and attempt < _OPEN_PAYMENTS_MAX_ATTEMPTS:
            return None, _parse_retry_after_seconds(csv_response.headers.get("Retry-After"), attempt)
        raise RuntimeError(f"{ERROR_PREFIX}_csv_http_{csv_response.status}:{entry.program_year}")


async def _download_year_csv(
    session: aiohttp.ClientSession,
    entry: OpenPaymentsDatasetEntry,
    directory: Path,
    *,
    resume_dir: Path | None,
    checkpoint: CheckpointCallback | None,
) -> AcquiredCsvFile:
    resumed = await asyncio.to_thread(_try_resume_csv, resume_dir, entry) if resume_dir is not None else None
    if resumed is not None:
        return resumed
    target_path = directory / f"op_dtl_rsrch_{entry.program_year}.csv"
    streamed_pair: tuple[str, int] | None = None
    for attempt in range(1, _OPEN_PAYMENTS_MAX_ATTEMPTS + 1):
        if checkpoint is not None:
            await checkpoint()
        try:
            streamed_pair, retry_delay = await _download_year_csv_once(session, entry, target_path, attempt, checkpoint)
        except aiohttp.ClientError, TimeoutError:
            target_path.unlink(missing_ok=True)
            if attempt >= _OPEN_PAYMENTS_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(_parse_retry_after_seconds(None, attempt))
            continue
        if streamed_pair is not None:
            break
        await asyncio.sleep(retry_delay)
    if streamed_pair is None:
        raise RuntimeError(f"{ERROR_PREFIX}_csv_retries_exhausted:{entry.program_year}")
    content_sha256, content_bytes = streamed_pair
    meta_by_field = {
        "program_year": entry.program_year,
        "identifier": entry.identifier,
        "modified": entry.modified,
        "download_url": entry.download_url,
        "content_sha256": content_sha256,
        "content_bytes": content_bytes,
    }
    write_new_json(directory / f"op_dtl_rsrch_{entry.program_year}.meta.json", meta_by_field)
    return AcquiredCsvFile(
        program_year=entry.program_year,
        path=target_path,
        download_url=entry.download_url,
        identifier=entry.identifier,
        modified=entry.modified,
        content_sha256=content_sha256,
        content_bytes=content_bytes,
        is_resumed=False,
    )


def _build_acquisition_evidence(
    ordered_files: Sequence[AcquiredCsvFile],
    *,
    run_id: str,
    artifact_id: str,
    metastore_url: str,
) -> dict[str, Any]:
    snapshot_sha256 = _hash([f"{csv_file.program_year}:{csv_file.content_sha256}" for csv_file in ordered_files])
    return {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": metastore_url,
        "snapshot_sha256": snapshot_sha256,
        "total_content_bytes": sum(csv_file.content_bytes for csv_file in ordered_files),
        "program_years": [csv_file.program_year for csv_file in ordered_files],
        "datasets": [
            {
                "program_year": csv_file.program_year,
                "identifier": csv_file.identifier,
                "modified": csv_file.modified,
                "download_url": csv_file.download_url,
                "content_sha256": csv_file.content_sha256,
                "content_bytes": csv_file.content_bytes,
                "resumed": csv_file.is_resumed,
            }
            for csv_file in ordered_files
        ],
        "published_at": _now(),
    }


async def acquire_open_payments_csvs(
    directory: Path,
    *,
    run_id: str,
    artifact_id: str,
    max_program_years: int = DEFAULT_MAX_PROGRAM_YEARS,
    program_years: Sequence[int] | None = None,
    resume_dir: Path | None = None,
    checkpoint: CheckpointCallback | None = None,
    metastore_url: str = OPEN_PAYMENTS_METASTORE_URL,
) -> tuple[list[AcquiredCsvFile], dict[str, Any]]:
    """Resolve and stream multi-year Open Payments Research CSVs with resume verification."""
    timeout = aiohttp.ClientTimeout(total=1800, connect=30, sock_read=120)
    headers_by_name = {"User-Agent": _STANDARD_HTTP_USER_AGENT, "Accept": "application/json"}
    async with aiohttp.ClientSession(timeout=timeout, headers=headers_by_name) as session:
        metastore_bytes = await _fetch_metastore_bytes(session, metastore_url, checkpoint)
        entries = resolve_open_payments_datasets(
            json.loads(metastore_bytes.decode("utf-8")),
            max_program_years=max_program_years,
            program_years=program_years,
        )
        acquired_files: list[AcquiredCsvFile] = []
        for entry in entries:
            acquired_files.append(
                await _download_year_csv(session, entry, directory, resume_dir=resume_dir, checkpoint=checkpoint)
            )
    ordered_files = sorted(acquired_files, key=lambda csv_file: csv_file.program_year, reverse=True)
    evidence_by_field = _build_acquisition_evidence(
        ordered_files,
        run_id=run_id,
        artifact_id=artifact_id,
        metastore_url=metastore_url,
    )
    return ordered_files, evidence_by_field


class _AsyncRequestPacer:
    """Space outbound API requests across concurrent workers without blocking the event loop."""

    def __init__(self, interval_seconds: float) -> None:
        self._interval = max(0.0, float(interval_seconds))
        self._lock = asyncio.Lock()
        self._next_allowed = 0.0

    async def wait_turn(self) -> None:
        """Await the next polite request slot."""
        if self._interval <= 0.0:
            return
        async with self._lock:
            now_mono = time.monotonic()
            delay = self._next_allowed - now_mono
            if delay > 0.0:
                await asyncio.sleep(delay)
                now_mono = time.monotonic()
            self._next_allowed = now_mono + self._interval


@dataclass(frozen=True)
class _CtgovBatchConfig:
    cache_dir: Path
    resume_cache_dir: Path | None
    api_url: str
    checkpoint: CheckpointCallback | None


def _parse_retry_after_seconds(raw_header: str | None, attempt: int) -> float:
    fallback = min(1.5 * (2 ** (attempt - 1)), _CTGOV_MAX_RETRY_AFTER_SECONDS)
    if not raw_header:
        return fallback
    try:
        parsed = float(raw_header.strip())
    except ValueError:
        return fallback
    return min(parsed, _CTGOV_MAX_RETRY_AFTER_SECONDS) if parsed > 0.0 else fallback


def _try_load_cached_ctgov_batch(
    cache_path: Path | None,
    expected_batch_sha: str,
) -> dict[str, dict[str, Any]] | None:
    if cache_path is None:
        return None
    _reject_symlinks(cache_path)
    if not cache_path.is_file():
        return None
    try:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except ValueError, OSError:
        return None
    if not isinstance(payload, dict) or payload.get("batch_nct_sha256") != expected_batch_sha:
        return None
    studies_by_nct = payload.get("studies_by_nct")
    if not isinstance(studies_by_nct, dict):
        return None
    encoded = json.dumps(studies_by_nct, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if hashlib.sha256(encoded).hexdigest() != payload.get("response_sha256"):
        return None
    return studies_by_nct


async def _request_ctgov_page_once(
    session: aiohttp.ClientSession,
    api_url: str,
    params_by_name: Mapping[str, str],
    attempt: int,
) -> tuple[dict[str, Any] | None, float]:
    async with session.get(api_url, params=dict(params_by_name)) as response:
        if response.status == 200:
            raw_bytes = await _stream_bounded_bytes(response, max_bytes=MAX_CTGOV_RESPONSE_BYTES)
            parsed = json.loads(raw_bytes.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise RuntimeError(f"{ERROR_PREFIX}_ctgov_payload_invalid")
            return parsed, 0.0
        if response.status in _TRANSIENT_HTTP_STATUSES and attempt < _CTGOV_MAX_ATTEMPTS:
            return None, _parse_retry_after_seconds(response.headers.get("Retry-After"), attempt)
        raise RuntimeError(f"{ERROR_PREFIX}_ctgov_http_{response.status}")


async def _fetch_ctgov_page(
    session: aiohttp.ClientSession,
    pacer: _AsyncRequestPacer,
    params_by_name: Mapping[str, str],
    *,
    api_url: str,
    checkpoint: CheckpointCallback | None,
) -> dict[str, Any]:
    for attempt in range(1, _CTGOV_MAX_ATTEMPTS + 1):
        if checkpoint is not None:
            await checkpoint()
        await pacer.wait_turn()
        try:
            page_payload, retry_delay = await _request_ctgov_page_once(session, api_url, params_by_name, attempt)
        except aiohttp.ClientError, TimeoutError:
            if attempt >= _CTGOV_MAX_ATTEMPTS:
                raise
            await asyncio.sleep(_parse_retry_after_seconds(None, attempt))
            continue
        if page_payload is not None:
            return page_payload
        await asyncio.sleep(retry_delay)
    raise RuntimeError(f"{ERROR_PREFIX}_ctgov_retries_exhausted")


def _collect_matching_studies(
    page_payload: Mapping[str, Any],
    batch_set: set[str],
    studies_by_nct: dict[str, dict[str, Any]],
) -> None:
    raw_studies = page_payload.get("studies")
    if not isinstance(raw_studies, list):
        return
    for raw_study in raw_studies:
        if not isinstance(raw_study, Mapping):
            continue
        normalized = normalize_ctgov_study(raw_study)
        if normalized is not None and normalized["nct_id"] in batch_set:
            studies_by_nct[normalized["nct_id"]] = normalized


async def _fetch_one_ctgov_batch(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    pacer: _AsyncRequestPacer,
    batch_index: int,
    batch_ncts: Sequence[str],
    config: _CtgovBatchConfig,
) -> tuple[dict[str, dict[str, Any]], bool, int]:
    """Fetch, paginate, match, and cache one ClinicalTrials.gov v2 NCT batch."""
    batch_sha = _hash(list(batch_ncts))
    batch_file_name = f"batch_{batch_index:04d}.json"
    for candidate_dir in (config.resume_cache_dir, config.cache_dir):
        cached = _try_load_cached_ctgov_batch(candidate_dir / batch_file_name, batch_sha) if candidate_dir else None
        if cached is not None:
            return cached, True, 0
    batch_set = set(batch_ncts)
    studies_by_nct: dict[str, dict[str, Any]] = {}
    next_token: str | None = None
    pages_fetched = 0
    async with semaphore:
        while True:
            pages_fetched += 1
            if pages_fetched > _CTGOV_MAX_PAGES_PER_BATCH:
                raise RuntimeError(f"{ERROR_PREFIX}_ctgov_page_limit_exceeded")
            params_by_name = {
                "filter.ids": ",".join(batch_ncts),
                "pageSize": str(CTGOV_PAGE_SIZE),
                "fields": CLINICAL_TRIALS_FIELDS,
            }
            if next_token:
                params_by_name["pageToken"] = next_token
            page_payload = await _fetch_ctgov_page(
                session,
                pacer,
                params_by_name,
                api_url=config.api_url,
                checkpoint=config.checkpoint,
            )
            _collect_matching_studies(page_payload, batch_set, studies_by_nct)
            token_value = page_payload.get("nextPageToken")
            if not isinstance(token_value, str) or not token_value.strip() or len(studies_by_nct) >= len(batch_set):
                break
            next_token = token_value.strip()
    encoded = json.dumps(studies_by_nct, sort_keys=True, separators=(",", ":")).encode("utf-8")
    batch_record_by_field = {
        "batch_index": batch_index,
        "batch_nct_sha256": batch_sha,
        "response_sha256": hashlib.sha256(encoded).hexdigest(),
        "page_count": pages_fetched,
        "studies_by_nct": studies_by_nct,
    }
    write_new_json(config.cache_dir / batch_file_name, batch_record_by_field)
    return studies_by_nct, False, pages_fetched


def _summarize_ctgov_batches(
    ordered_ncts: Sequence[str],
    batch_count: int,
    batch_outputs: Sequence[tuple[dict[str, dict[str, Any]], bool, int]],
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    verified_by_nct: dict[str, dict[str, Any]] = {}
    cached_batches = 0
    pages_fetched = 0
    for studies_by_nct, is_cached, batch_pages in batch_outputs:
        verified_by_nct.update(studies_by_nct)
        if is_cached:
            cached_batches += 1
        pages_fetched += batch_pages
    metrics_by_name = {
        "requested_nct_ids": len(ordered_ncts),
        "verified_nct_ids": len(verified_by_nct),
        "unverified_nct_ids": len(ordered_ncts) - len(verified_by_nct),
        "ctgov_batches": batch_count,
        "ctgov_cached_batches": cached_batches,
        "ctgov_pages_fetched": pages_fetched,
    }
    return verified_by_nct, metrics_by_name


async def fetch_clinical_trials_batches(
    nct_ids: Sequence[str],
    *,
    cache_dir: Path,
    resume_cache_dir: Path | None = None,
    checkpoint: CheckpointCallback | None = None,
    batch_size: int = CTGOV_BATCH_SIZE,
    concurrency: int = CTGOV_CONCURRENCY,
    request_interval_seconds: float = CTGOV_REQUEST_INTERVAL_SECONDS,
    api_url: str = CLINICAL_TRIALS_API_URL,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Fetch and cache ClinicalTrials.gov v2 protocol metadata in polite paginated batches."""
    _reject_symlinks(cache_dir)
    cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    ordered_ncts = sorted({nct for raw in nct_ids if (nct := parse_valid_nct_id(raw)) is not None})
    if not ordered_ncts:
        return _summarize_ctgov_batches([], 0, [])
    batches = [ordered_ncts[idx : idx + batch_size] for idx in range(0, len(ordered_ncts), batch_size)]
    config = _CtgovBatchConfig(
        cache_dir=cache_dir,
        resume_cache_dir=resume_cache_dir,
        api_url=api_url,
        checkpoint=checkpoint,
    )
    semaphore = asyncio.Semaphore(max(1, concurrency))
    pacer = _AsyncRequestPacer(request_interval_seconds)
    timeout = aiohttp.ClientTimeout(total=120, connect=20, sock_read=60)
    headers_by_name = {"User-Agent": _STANDARD_HTTP_USER_AGENT, "Accept": "application/json"}
    async with aiohttp.ClientSession(timeout=timeout, headers=headers_by_name) as session:
        tasks = [
            _fetch_one_ctgov_batch(session, semaphore, pacer, batch_idx, batch_ncts, config)
            for batch_idx, batch_ncts in enumerate(batches)
        ]
        batch_outputs = await asyncio.gather(*tasks)
    return _summarize_ctgov_batches(ordered_ncts, len(batches), batch_outputs)
