# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source override validation, CMS/SVI URL discovery, downloads, and CSV chunk splitting."""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import aiohttp
from aiofile import async_open

from process.provider_quality_parts.materialization.compat import (
    facade_logger,
    provider_quality_facade,
)

_PY_YEAR_RE = re.compile(r"\b(?:PY|performance\s+year)\s*(20\d{2})\b", re.IGNORECASE)
_SVI_YEAR_RE = re.compile(r"SVI[_-]?(20\d{2})", re.IGNORECASE)
_SOURCE_OVERRIDE_ALLOWED_FIELDS = frozenset({"url", "urls_by_year", "dataset_id", "year"})


async def _write_bounded_csv_response(response: Any, path: str, max_bytes: int) -> None:
    """Stream up to max_bytes from an HTTP CSV response into path."""
    downloaded = 0
    async with async_open(path, "wb+") as afp:
        async for chunk in response.content.iter_chunked(1024 * 1024):
            if not chunk:
                break
            remaining = max_bytes - downloaded
            if remaining <= 0:
                break
            chunk = chunk if len(chunk) <= remaining else chunk[:remaining]
            await afp.write(chunk)
            downloaded += len(chunk)
            if downloaded >= max_bytes:
                break


async def _download_csv_head(url: str, path: str, max_bytes: int) -> None:
    """Download the leading max_bytes of a CSV URL for bounded test-mode imports."""
    pq = provider_quality_facade()
    client = await pq.get_http_client()
    async with client:
        async with client.get(
            url,
            timeout=aiohttp.ClientTimeout(total=600, connect=60, sock_read=600),
        ) as response:
            response.raise_for_status()
            await pq._write_bounded_csv_response(response, path, max_bytes)


def _parse_positive_test_cap(raw_cap: Any, *, field_name: str, minimum: int) -> int:
    """Validate that a test-mode row or byte cap is an integer at least minimum."""
    if isinstance(raw_cap, bool) or not isinstance(raw_cap, int) or raw_cap < minimum:
        raise ValueError(f"{field_name} must be an integer >= {minimum}, got {raw_cap!r}")
    return raw_cap


def _parse_provider_quality_test_overrides(
    task: Mapping[str, Any],
    *,
    test_mode: bool,
) -> dict[str, int | None]:
    """Validate optional per-run provider-quality test caps and reject them outside test mode."""
    caps_by_name: dict[str, int | None] = {
        "test_qpp_rows": None,
        "test_svi_rows": None,
        "test_max_download_bytes": None,
    }
    specs = (
        ("test_qpp_rows", 10),
        ("test_svi_rows", 10),
        ("test_max_download_bytes", 1),
    )
    for field_name, minimum in specs:
        raw_cap = task.get(field_name)
        if raw_cap is None:
            continue
        if not test_mode:
            raise ValueError(f"Provider quality task override {field_name!r} requires test_mode=True.")
        caps_by_name[field_name] = _parse_positive_test_cap(raw_cap, field_name=field_name, minimum=minimum)
    return caps_by_name


def _normalize_source_override_entry(dataset_key: str, raw_entry: Any) -> dict[str, Any]:
    """Normalize a single dataset source override from a URL string or validated mapping."""
    if isinstance(raw_entry, str):
        return {"url": raw_entry.strip()}
    if not isinstance(raw_entry, Mapping):
        raise ValueError(f"source_overrides[{dataset_key!r}] must be a URL string or mapping.")
    unknown_keys = sorted(set(raw_entry) - _SOURCE_OVERRIDE_ALLOWED_FIELDS)
    if unknown_keys:
        raise ValueError(f"source_overrides[{dataset_key!r}] has unknown field(s): {', '.join(unknown_keys)}")
    return dict(raw_entry)


def _parse_provider_quality_source_overrides(task: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Validate optional per-run source overrides keyed by provider-quality dataset key."""
    pq = provider_quality_facade()
    raw_overrides = task.get("source_overrides")
    if raw_overrides is None:
        return {}
    if not isinstance(raw_overrides, Mapping):
        raise ValueError("Provider quality task 'source_overrides' must be a mapping.")
    overrides_by_dataset: dict[str, dict[str, Any]] = {}
    for dataset_key, raw_entry in raw_overrides.items():
        if dataset_key not in pq.DATASET_BY_KEY:
            raise ValueError(f"Unknown provider quality source_overrides dataset key: {dataset_key!r}")
        overrides_by_dataset[dataset_key] = _normalize_source_override_entry(dataset_key, raw_entry)
    return overrides_by_dataset


def _qpp_urls_by_year_map(qpp_override: Mapping[str, Any] | None = None) -> dict[int, str]:
    """Resolve explicit year-to-URL overrides for QPP from task overrides or configured JSON."""
    pq = provider_quality_facade()
    logger = facade_logger()
    override_map = qpp_override.get("urls_by_year") if qpp_override else None
    if isinstance(override_map, Mapping):
        parsed_map: Any = override_map
    else:
        raw_json = str(pq.QPP_CSV_URLS_JSON or "").strip()
        if not raw_json:
            return {}
        try:
            parsed_map = json.loads(raw_json)
        except json.JSONDecodeError:
            logger.warning("Invalid QPP CSV URLs map; ignoring map")
            return {}
    if not isinstance(parsed_map, Mapping):
        return {}
    url_by_year: dict[int, str] = {}
    for raw_year, raw_url in parsed_map.items():
        year_int = pq._to_int(raw_year)
        url_text = str(raw_url or "").strip()
        if year_int is not None and url_text:
            url_by_year[year_int] = url_text
    return url_by_year


def _qpp_url_for_year(year: int, qpp_override: Mapping[str, Any] | None = None) -> str:
    """Return the QPP CSV URL for a reporting year from explicit overrides or template."""
    pq = provider_quality_facade()
    explicit_by_year = pq._qpp_urls_by_year_map(qpp_override)
    if year in explicit_by_year:
        return str(explicit_by_year[year])
    template = str((qpp_override or {}).get("url") or pq.QPP_CSV_URL_TEMPLATE).strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    if len(pq.PROVIDER_QUALITY_YEAR_WINDOW) > 1 and year != max(pq.PROVIDER_QUALITY_YEAR_WINDOW):
        return ""
    return template


def _svi_url_for_year(year: int, svi_override: Mapping[str, Any] | None = None) -> str:
    """Return the CDC SVI ZCTA CSV URL for a reporting year."""
    pq = provider_quality_facade()
    override_map = (svi_override or {}).get("urls_by_year")
    if isinstance(override_map, Mapping):
        for raw_year, raw_url in override_map.items():
            url_text = str(raw_url or "").strip()
            if pq._to_int(raw_year) == year and url_text:
                return url_text
    template = str((svi_override or {}).get("url") or pq.SVI_CSV_URL_TEMPLATE).strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    return template


def _extract_svi_release_year(url: str) -> int | None:
    """Return the 4-digit SVI vintage embedded in a source URL, or None when unspecified."""
    match = _SVI_YEAR_RE.search(url or "")
    return int(match.group(1)) if match else None


def _extract_metastore_py_year(dataset: Mapping[str, Any]) -> int | None:
    """Extract the 4-digit performance year from CMS metastore title or description."""
    for field_name in ("title", "description"):
        text_val = str(dataset.get(field_name) or "")
        match = _PY_YEAR_RE.search(text_val)
        if match:
            return int(match.group(1))
    return None


def _metastore_csv_urls(dataset: Mapping[str, Any]) -> list[str]:
    """Return candidate CSV download URLs advertised in a CMS metastore dataset document."""
    distributions = dataset.get("distribution")
    if not isinstance(distributions, list):
        return []
    candidate_urls: list[str] = []
    for distribution in distributions:
        if not isinstance(distribution, Mapping):
            continue
        url = str(distribution.get("downloadURL") or "").strip()
        if not url:
            continue
        media_type = str(distribution.get("mediaType") or "").lower()
        if "csv" in media_type or url.lower().endswith(".csv"):
            candidate_urls.append(url)
    return candidate_urls


async def _fetch_qpp_metastore_url(
    year: int,
    *,
    dataset_id_override: str | None = None,
) -> tuple[str | None, int | None]:
    """Resolve the current CMS QPP CSV URL from Provider Data metastore with PY validation."""
    pq = provider_quality_facade()
    logger = facade_logger()
    dataset_id = str(dataset_id_override or pq.QPP_DATASET_ID or "").strip()
    if not dataset_id:
        return None, None
    metastore_url = pq.QPP_METASTORE_DATASET_URL.format(dataset_id=dataset_id)
    try:
        client = await pq.get_http_client()
        async with client:
            async with client.get(metastore_url, timeout=aiohttp.ClientTimeout(total=60)) as response:
                response.raise_for_status()
                dataset = await response.json(content_type=None)
    except Exception as exc:
        logger.warning("QPP CMS metastore lookup failed for dataset=%s: %r", dataset_id, exc)
        return None, None
    if not isinstance(dataset, Mapping):
        return None, None
    detected_py = pq._extract_metastore_py_year(dataset)
    if detected_py is None and len(pq.PROVIDER_QUALITY_YEAR_WINDOW) > 1:
        logger.warning(
            "QPP CMS metastore dataset=%s omits performance year for multi-year window; skipping year=%s",
            dataset_id,
            year,
        )
        return None, None
    if detected_py is not None and detected_py != year:
        logger.warning(
            "QPP CMS metastore dataset=%s reports PY %s which does not match target year=%s; skipping",
            dataset_id,
            detected_py,
            year,
        )
        return None, detected_py
    candidate_urls = pq._metastore_csv_urls(dataset)
    if not candidate_urls:
        return None, detected_py
    return candidate_urls[0], detected_py


def _resolve_sources(
    test_mode: bool = False,
    *,
    source_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Build baseline QPP and SVI source specs from configured templates and overrides."""
    pq = provider_quality_facade()
    years = list(pq.PROVIDER_QUALITY_YEAR_WINDOW)
    if test_mode and years:
        years = [max(years)]
    overrides_by_dataset = source_overrides or {}

    source_specs_by_dataset: dict[str, list[dict[str, Any]]] = {"qpp_provider": [], "svi_zcta": []}
    for year in years:
        qpp_url = pq._qpp_url_for_year(year, overrides_by_dataset.get("qpp_provider"))
        if qpp_url:
            source_specs_by_dataset["qpp_provider"].append(
                {
                    "url": qpp_url,
                    "reporting_year": year,
                    "dataset_title": "QPP Provider Performance",
                }
            )
        svi_url = pq._svi_url_for_year(year, overrides_by_dataset.get("svi_zcta"))
        if svi_url:
            source_specs_by_dataset["svi_zcta"].append(
                {
                    "url": svi_url,
                    "reporting_year": year,
                    "release_year": pq._extract_svi_release_year(svi_url),
                    "dataset_title": "CDC SVI ZCTA",
                }
            )
    return source_specs_by_dataset


def _explicit_task_qpp_url(year: int, qpp_override: Mapping[str, Any] | None) -> str:
    """Resolve an explicit task-level QPP URL template for the requested year."""
    pq = provider_quality_facade()
    template = str((qpp_override or {}).get("url") or "").strip()
    if not template:
        return ""
    if "{year}" in template:
        return template.format(year=year)
    if len(pq.PROVIDER_QUALITY_YEAR_WINDOW) > 1 and year != max(pq.PROVIDER_QUALITY_YEAR_WINDOW):
        return ""
    return template


async def _resolve_qpp_year_spec(
    year: int,
    explicit_by_year: dict[int, str],
    seen_qpp_urls: set[str],
    qpp_override: Mapping[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Resolve one distinct QPP source spec using per-year, task, metastore, or template precedence."""
    pq = provider_quality_facade()
    if year in explicit_by_year:
        explicit_url = explicit_by_year[year]
        if explicit_url and explicit_url not in seen_qpp_urls:
            seen_qpp_urls.add(explicit_url)
            return {
                "url": explicit_url,
                "reporting_year": year,
                "dataset_title": "QPP Provider Performance",
                "resolution": "per_year_override",
            }
        return None
    task_url = pq._explicit_task_qpp_url(year, qpp_override)
    if task_url:
        if task_url in seen_qpp_urls:
            return None
        seen_qpp_urls.add(task_url)
        return {
            "url": task_url,
            "reporting_year": year,
            "dataset_title": "QPP Provider Performance",
            "resolution": "task_url_override",
        }
    dataset_id_override = str((qpp_override or {}).get("dataset_id") or "").strip() or None
    metastore_url, detected_py = (
        await pq._fetch_qpp_metastore_url(year, dataset_id_override=dataset_id_override)
        if dataset_id_override
        else await pq._fetch_qpp_metastore_url(year)
    )
    if metastore_url and metastore_url not in seen_qpp_urls:
        seen_qpp_urls.add(metastore_url)
        return {
            "url": metastore_url,
            "reporting_year": year,
            "performance_year": detected_py or year,
            "dataset_id": dataset_id_override or pq.QPP_DATASET_ID,
            "dataset_title": "QPP Provider Performance",
            "resolution": "cms_metastore",
        }
    fallback_url = pq._qpp_url_for_year(year, qpp_override)
    if fallback_url and fallback_url not in seen_qpp_urls:
        seen_qpp_urls.add(fallback_url)
        return {
            "url": fallback_url,
            "reporting_year": year,
            "dataset_title": "QPP Provider Performance",
            "resolution": "template_fallback",
        }
    return None


async def _resolve_sources_async(
    test_mode: bool = False,
    *,
    source_overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Resolve QPP (preferring per-year overrides, then live CMS metastore, then template) and SVI."""
    pq = provider_quality_facade()
    overrides_by_dataset = source_overrides or {}
    qpp_override = overrides_by_dataset.get("qpp_provider")
    source_specs_by_dataset = pq._resolve_sources(test_mode=test_mode, source_overrides=overrides_by_dataset)
    explicit_by_year = pq._qpp_urls_by_year_map(qpp_override)
    years = (
        [max(pq.PROVIDER_QUALITY_YEAR_WINDOW)]
        if (test_mode and pq.PROVIDER_QUALITY_YEAR_WINDOW)
        else list(pq.PROVIDER_QUALITY_YEAR_WINDOW)
    )

    resolved_qpp_specs: list[dict[str, Any]] = []
    seen_qpp_urls: set[str] = set()
    missing_qpp_years: list[int] = []
    for year in years:
        qpp_spec = await pq._resolve_qpp_year_spec(year, explicit_by_year, seen_qpp_urls, qpp_override)
        if qpp_spec is not None:
            resolved_qpp_specs.append(qpp_spec)
        else:
            missing_qpp_years.append(year)
    if missing_qpp_years and pq._should_fail_on_source_error(test_mode):
        raise RuntimeError(f"Failed to resolve distinct QPP source URLs for reporting year(s) {missing_qpp_years}.")
    source_specs_by_dataset["qpp_provider"] = resolved_qpp_specs
    v50_options_by_name: dict[str, Any] = {
        "py_extractor": pq._extract_metastore_py_year,
        "fail_on_source_error": pq._should_fail_on_source_error(test_mode),
    }
    if overrides_by_dataset:
        v50_options_by_name["source_overrides"] = overrides_by_dataset
    source_specs_by_dataset.update(await pq.resolve_v50_cms_sources(years, **v50_options_by_name))
    return source_specs_by_dataset


def _write_empty_csv_file(path: str, header: tuple[str, ...] | list[str]) -> None:
    """Write a single CSV header line to path."""
    with open(path, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)


async def _create_empty_source_file(dataset_key: str, temp_dir: str, reporting_year: int) -> str:
    """Write a header-only CSV placeholder for degraded test-mode fallback."""
    pq = provider_quality_facade()
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    filename = f"{dataset_key}_{reporting_year}_empty.csv"
    path = str(Path(temp_dir) / filename)
    dataset = pq.DATASET_BY_KEY[dataset_key]
    _write_empty_csv_file(path, dataset.header)
    return path


async def _download_source_file(
    dataset_key: str,
    source_spec: dict[str, Any],
    temp_dir: str,
    test_mode: bool,
    *,
    max_download_bytes: int | None = None,
) -> tuple[str, bool]:
    """Download one source CSV with retries or return an empty fallback in degraded test mode."""
    pq = provider_quality_facade()
    logger = facade_logger()
    reporting_year = max(pq._safe_int(source_spec.get("reporting_year"), pq.PROVIDER_QUALITY_MIN_YEAR), 2013)
    Path(temp_dir).mkdir(parents=True, exist_ok=True)
    filename = f"{dataset_key}_{reporting_year}.csv"
    path = str(Path(temp_dir) / filename)

    url = str(source_spec.get("url") or "").strip()
    if not url:
        msg = f"provider-quality source URL is missing: dataset={dataset_key} year={reporting_year}"
        if pq._should_fail_on_source_error(test_mode):
            raise RuntimeError(msg)
        logger.warning("%s; using empty fallback in degraded test mode", msg)
        return await pq._create_empty_source_file(dataset_key, temp_dir, reporting_year), True

    effective_max_bytes = max_download_bytes if max_download_bytes is not None else pq.TEST_MAX_DOWNLOAD_BYTES
    for attempt in range(1, pq.DOWNLOAD_RETRIES + 1):
        try:
            if test_mode:
                await pq._download_csv_head(url, path, effective_max_bytes)
            else:
                await pq.download_it_and_save(url, path)
            return path, False
        except pq.Retry:
            if attempt >= pq.DOWNLOAD_RETRIES:
                break
            await pq.asyncio.sleep(min(5 * attempt, 20))
        except Exception as exc:
            logger.warning(
                "provider-quality download failed (%s/%s) for %s: %r",
                attempt,
                pq.DOWNLOAD_RETRIES,
                url,
                exc,
            )
            if attempt >= pq.DOWNLOAD_RETRIES:
                break
            await pq.asyncio.sleep(min(5 * attempt, 20))

    msg = (
        f"provider-quality source download failed after retries: dataset={dataset_key} year={reporting_year} url={url}"
    )
    if pq._should_fail_on_source_error(test_mode):
        raise RuntimeError(msg)
    logger.warning("%s; using empty fallback in degraded test mode", msg)
    return await pq._create_empty_source_file(dataset_key, temp_dir, reporting_year), True


def _provider_quality_chunk_descriptor(
    dataset_key: str,
    chunk_index: int,
    chunk_path: Path,
) -> dict[str, Any]:
    """Return the manifest descriptor dictionary for a single split CSV chunk."""
    return {
        "dataset_key": dataset_key,
        "chunk_index": chunk_index,
        "chunk_path": str(chunk_path),
    }


def _write_provider_quality_chunk(
    dataset_key: str,
    chunks_dir: Path,
    header_fields: list[str],
    chunk_records: list[list[str]],
    chunk_index: int,
) -> dict[str, Any]:
    """Write one CSV-record-safe provider-quality chunk and return its descriptor."""
    chunk_path = chunks_dir / f"chunk_{chunk_index:05d}.csv"
    with open(chunk_path, "w", encoding="utf-8", newline="") as out_handle:
        writer = csv.writer(out_handle)
        writer.writerow(header_fields)
        writer.writerows(chunk_records)
    return _provider_quality_chunk_descriptor(dataset_key, chunk_index, chunk_path)


def _split_source_into_chunks_sync(
    dataset_key: str,
    source_path: str,
    chunks_dir: Path,
    test_mode: bool,
    row_limit: int,
) -> list[dict[str, Any]]:
    """Read a CSV source synchronously and write bounded record-safe chunk files."""
    pq = provider_quality_facade()
    chunks: list[dict[str, Any]] = []
    chunk_records: list[list[str]] = []
    chunk_bytes = 0
    chunk_index = 0

    with open(source_path, encoding="utf-8-sig", newline="") as src_handle:
        reader = csv.reader(src_handle)
        header_fields = next(reader, None)
        if not header_fields:
            return []
        row_number = 0
        accepted = 0

        for csv_fields in reader:
            row_number += 1
            if test_mode:
                if not pq._is_row_allowed_for_test(row_number):
                    continue
                if accepted >= row_limit:
                    break

            chunk_records.append(csv_fields)
            chunk_bytes += sum(len(field.encode("utf-8", errors="ignore")) + 1 for field in csv_fields) + 1
            accepted += 1
            if chunk_bytes >= pq.PROVIDER_QUALITY_CHUNK_TARGET_BYTES:
                chunks.append(
                    _write_provider_quality_chunk(dataset_key, chunks_dir, header_fields, chunk_records, chunk_index)
                )
                chunk_records = []
                chunk_bytes = 0
                chunk_index += 1
        if chunk_records:
            chunks.append(
                _write_provider_quality_chunk(dataset_key, chunks_dir, header_fields, chunk_records, chunk_index)
            )
    return chunks


async def _split_source_into_chunks(
    dataset_key: str,
    source_path: str,
    chunks_dir: Path,
    test_mode: bool,
    *,
    row_limit_override: int | None = None,
) -> list[dict[str, Any]]:
    """Split a provider-quality CSV into bounded record-safe import chunks."""
    pq = provider_quality_facade()
    chunks_dir.mkdir(parents=True, exist_ok=True)
    dataset = pq.DATASET_BY_KEY.get(dataset_key)
    row_limit = row_limit_override if row_limit_override is not None else (dataset.row_limit_test if dataset else 5000)
    return _split_source_into_chunks_sync(dataset_key, source_path, chunks_dir, test_mode, row_limit)
