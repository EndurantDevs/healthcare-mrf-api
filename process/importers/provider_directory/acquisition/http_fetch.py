# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTTP JSON fetching, source retry/pacing, and pagination cooldown helpers."""

from __future__ import annotations

import asyncio
import datetime
import email.utils
import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from functools import partial
from typing import Any

import aiohttp

from process import provider_directory_cigna as cigna
from process import provider_directory_fhir_response as fhir_response
from process import provider_directory_humana as humana
from process import provider_directory_network_traversal as network_traversal
from process import provider_directory_source_selection as source_selection
from process.importers.provider_directory.acquisition.pagination_links import (
    _fhir_collection_search_resource_type,
    _is_bundle_payload,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.provider_directory_fetch_types import (
    PaginationCheckpointContext,
    RestPaginationCooldownResult,
)
from process.provider_directory_fhir_census_binding import current_version_census_contract
from process.provider_directory_fhir_response import is_empty_search_set as _is_empty_fhir_search_set
from process.provider_directory_source_selection import is_anonymous_source_url as _is_anonymous_source_url

__all__ = (
    "_aetna_resource_search_payload_error",
    "_checkpoint_non_bundle_retry_not_before",
    "_cigna_empty_collection_retry_delays",
    "_current_version_census_retry_delay_seconds",
    "_fetch_cooldown_checkpoint_page",
    "_fetch_current_version_census_json",
    "_fetch_current_version_census_json_once",
    "_fetch_json",
    "_fetch_json_sync",
    "_fetch_json_with_options",
    "_fetch_source_json",
    "_fetch_source_json_attempt",
    "_fetch_source_json_candidate",
    "_fetch_source_json_once",
    "_fetch_source_json_pinned_session",
    "_fetch_source_json_unpaced",
    "_is_current_version_census_fetch_retryable",
    "_is_rest_pagination_cooldown_failure",
    "_is_transient_source_fetch_failure",
    "_molina_quota_retry_not_before",
    "_pace_source_request",
    "_post_json_sync",
    "_record_terminal_source_fetch_diagnostic",
    "_resource_search_payload_error",
    "_rest_pagination_cooldown_delay_seconds",
    "_retry_not_before_timestamp",
    "_retry_rest_pagination_after_cooldown",
    "_should_reduce_source_page_size",
    "_source_fetch_attempt_delay",
    "_source_fetch_candidate_urls",
    "_source_fetch_response_class",
    "_source_fetch_result_with_elapsed",
    "_source_fetch_result_with_payload_error",
    "_source_fetch_retry_attempts",
    "_source_fetch_retry_delay_seconds",
    "_source_request_interval_seconds",
    "_source_retry_after_seconds",
    "_terminal_source_fetch_diagnostic",
    "_transient_source_retry_not_before",
)


def _fetch_json_sync(
    url: str,
    *,
    timeout: int,
    extra_headers: dict[str, str] | None = None,
    query_params_by_name: dict[str, str] | None = None,
    allow_gzip: bool = False,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Delegate to the existing bounded source transport."""
    return monolith_override("fhir_response", fhir_response).fetch_json_sync(
        monolith_module(),
        url,
        timeout=timeout,
        extra_headers=extra_headers,
        query_params_by_name=query_params_by_name,
        allow_gzip=allow_gzip,
    )


def _post_json_sync(
    url: str,
    request_payload: dict[str, Any],
    *,
    timeout: int,
    extra_headers: dict[str, str] | None = None,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    request_headers_by_name = {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "User-Agent": monolith_attr("USER_AGENT"),
    }
    if extra_headers:
        request_headers_by_name.update(extra_headers)
    clock = monolith_override("time", time)
    started = clock.monotonic()
    urllib_mod = monolith_override("urllib", urllib)
    request = urllib_mod.request.Request(
        url,
        data=json.dumps(request_payload).encode("utf-8"),
        headers=request_headers_by_name,
        method="POST",
    )
    decode_json_body = monolith_attr("_decode_json_body")
    try:
        with urllib_mod.request.urlopen(request, timeout=timeout, context=monolith_attr("_ssl_context")()) as response:
            body = monolith_attr("_read_response_body_with_deadline")(response, timeout=timeout)
            return response.status, decode_json_body(body), None, int((clock.monotonic() - started) * 1000)
    except urllib_mod.error.HTTPError as exc:
        try:
            body = exc.read(1024 * 1024)
        except Exception:
            body = b""
        return exc.code, decode_json_body(body), None, int((clock.monotonic() - started) * 1000)
    except Exception as exc:
        return None, None, f"{type(exc).__name__}: {exc}", int((clock.monotonic() - started) * 1000)


async def _fetch_json(url: str, *, timeout: int) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    source_session = monolith_attr("_SOURCE_HTTP_SESSION").get()
    if source_session is not None and monolith_override("_is_anonymous_source_url", _is_anonymous_source_url)(url):
        return await monolith_attr("_fetch_json_with_source_session")(source_session, url, timeout=timeout)
    return await monolith_override("asyncio", asyncio).to_thread(
        monolith_override("_fetch_json_sync", _fetch_json_sync), url, timeout=timeout
    )


async def _fetch_json_with_options(
    url: str,
    *,
    timeout: int,
    extra_headers: dict[str, str] | None = None,
    query_params_by_name: dict[str, str] | None = None,
    allow_gzip: bool = False,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    fetch_sync = monolith_override("_fetch_json_sync", _fetch_json_sync)
    return await monolith_override("asyncio", asyncio).to_thread(
        partial(fetch_sync, allow_gzip=True) if allow_gzip else fetch_sync,
        url,
        timeout=timeout,
        extra_headers=extra_headers,
        query_params_by_name=query_params_by_name,
    )


def _source_fetch_retry_attempts() -> int:
    return max(1, monolith_attr("DEFAULT_SOURCE_FETCH_RETRY_ATTEMPTS"))


def _is_transient_source_fetch_failure(
    status_code: int | None,
    fetch_error: str | None,
    *,
    source_record: dict[str, Any] | None = None,
) -> bool:
    return monolith_override("source_selection", source_selection).is_transient_source_fetch_failure(
        monolith_module(), status_code, fetch_error, source_record=source_record
    )


def _aetna_resource_search_payload_error(
    source_record: dict[str, Any],
    request_url: str,
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
) -> str | None:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    if (
        api_base in monolith_attr("AETNA_PROVIDER_DIRECTORY_BASES")
        and status_code == 200
        and isinstance(fhir_payload, dict)
        and fhir_payload.get("resourceType") == "OperationOutcome"
        and monolith_override("_fhir_collection_search_resource_type", _fhir_collection_search_resource_type)(
            source_record, request_url
        )
    ):
        return monolith_attr("AETNA_RESOURCE_SEARCH_OPERATION_OUTCOME_ERROR")
    return None


def _resource_search_payload_error(
    source_record: dict[str, Any],
    request_url: str,
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
) -> str | None:
    """Reject errored or ambiguous successful collection responses."""
    return monolith_override("fhir_response", fhir_response).resource_search_payload_error(
        monolith_module(), source_record, request_url, status_code, fhir_payload
    )


def _source_fetch_retry_delay_seconds(attempt_index: int) -> float:
    return min(2.0, 0.25 * (2 ** max(0, attempt_index)))


def _source_fetch_response_class(
    status_code: int | None,
    fetch_error: str | None,
) -> str | None:
    return monolith_override("fhir_response", fhir_response).source_fetch_response_class(status_code, fetch_error)


def _cigna_empty_collection_retry_delays(
    source_record: dict[str, Any],
    request_url: str,
) -> tuple[float, ...]:
    """Return cooldowns for Cigna's transient HTTP-200 empty search sets."""
    return monolith_override("cigna", cigna).empty_collection_retry_delays(
        monolith_module(), source_record, request_url
    )


def _source_fetch_candidate_urls(url: str) -> list[str]:
    return monolith_override("fhir_response", fhir_response).source_fetch_candidate_urls(monolith_module(), url)


def _should_reduce_source_page_size(
    status_code: int | None,
    fetch_error: str | None,
) -> bool:
    return fetch_error is None and status_code in {400, 413}


def _source_request_interval_seconds(source_record: dict[str, Any]) -> float:
    api_base = monolith_attr("_canonical_base")(
        source_record.get("canonical_api_base") or source_record.get("api_base")
    )
    configured_interval = monolith_attr("_source_metadata")(source_record).get(
        "provider_directory_request_interval_seconds"
    )
    try:
        interval_seconds = float(configured_interval)
    except TypeError, ValueError:
        interval_seconds = monolith_attr("SOURCE_REQUEST_INTERVAL_SECONDS_BY_BASE").get(api_base or "", 0.0)
    return max(0.0, interval_seconds)


async def _pace_source_request(
    source_record: dict[str, Any],
    *,
    allow_census_defer: bool = False,
    ready: Callable[[], bool] | None = None,
) -> None:
    interval_seconds = monolith_override("_source_request_interval_seconds", _source_request_interval_seconds)(
        source_record
    )
    pacing_state = source_record.get("_provider_directory_request_pacing_state", source_record)
    if interval_seconds <= 0 and not pacing_state.get("retry_after_monotonic"):
        return
    asyncio_mod = monolith_override("asyncio", asyncio)
    clock = monolith_override("time", time)
    selection_module = monolith_override("source_selection", source_selection)
    pacing_lock = pacing_state.get("_provider_directory_request_pacing_lock")
    if pacing_lock is None:
        pacing_lock = asyncio_mod.Lock()
        pacing_state["_provider_directory_request_pacing_lock"] = pacing_lock
    async with pacing_lock:
        last_started_at = float(pacing_state.get("_provider_directory_last_request_monotonic") or 0.0)
        while True:
            if allow_census_defer and selection_module.has_census_cooldown(monolith_module(), source_record):
                raise selection_module.CensusRequestDeferred
            next_request_at = max(last_started_at + interval_seconds, pacing_state.get("retry_after_monotonic", 0.0))
            wait_seconds = next_request_at - clock.monotonic()
            if wait_seconds <= 0:
                break
            await asyncio_mod.sleep(wait_seconds)
        if ready is None or ready():
            pacing_state["_provider_directory_last_request_monotonic"] = clock.monotonic()


def _source_retry_after_seconds(
    fhir_payload: dict[str, Any] | None,
    *,
    max_delay_seconds: float | None = 600.0,
    now_utc: datetime.datetime | None = None,
) -> float | None:
    retry_after = monolith_attr("_clean_text")((fhir_payload or {}).get(monolith_attr("SOURCE_RETRY_AFTER_FIELD")))
    if not retry_after:
        return None
    try:
        numeric_delay = float(retry_after)
    except ValueError:
        numeric_delay = None
    if numeric_delay is not None:
        if math.isfinite(numeric_delay):
            delay_seconds = max(0.0, numeric_delay)
            return min(max_delay_seconds, delay_seconds) if max_delay_seconds is not None else delay_seconds
        if numeric_delay > 0 and retry_after.isascii() and retry_after.isdigit():
            return max_delay_seconds if max_delay_seconds is not None else math.inf
    try:
        retry_at = email.utils.parsedate_to_datetime(retry_after)
    except TypeError, ValueError, OverflowError:
        return None
    datetime_mod = monolith_override("datetime", datetime)
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=datetime_mod.UTC)
    current_time = now_utc or datetime_mod.datetime.now(datetime_mod.UTC)
    delay_seconds = max(0.0, (retry_at - current_time).total_seconds())
    return min(max_delay_seconds, delay_seconds) if max_delay_seconds is not None else delay_seconds


def _transient_source_retry_not_before(
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
    fetch_error: str | None,
    *,
    retry_count: int,
    max_delay_seconds: float | None = 600.0,
    fallback_seconds: float | None = None,
    now_utc: datetime.datetime | None = None,
    source_record: dict[str, Any] | None = None,
) -> str | None:
    """Return a generic defer time after a terminal transient fetch."""
    effective_fallback = (
        monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS") if fallback_seconds is None else fallback_seconds
    )
    if not monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
        status_code, fetch_error, source_record=source_record
    ):
        return None
    retry_after_seconds = (
        monolith_override("_source_retry_after_seconds", _source_retry_after_seconds)(
            fhir_payload, max_delay_seconds=max_delay_seconds, now_utc=now_utc
        )
        if monolith_override("source_selection", source_selection).has_retry_after_status(
            monolith_module(), source_record, status_code
        )
        else None
    )
    retry_delay = monolith_override("_source_fetch_retry_delay_seconds", _source_fetch_retry_delay_seconds)
    delay_seconds = (
        retry_after_seconds if retry_after_seconds is not None else max(effective_fallback, retry_delay(retry_count))
    )
    datetime_mod = monolith_override("datetime", datetime)
    current_time = now_utc or datetime_mod.datetime.now(datetime_mod.UTC)
    return monolith_override("_retry_not_before_timestamp", _retry_not_before_timestamp)(current_time, delay_seconds)


def _retry_not_before_timestamp(
    current_time: datetime.datetime,
    delay_seconds: float,
) -> str:
    """Return one representable UTC boundary for an arbitrary safe delay."""
    datetime_mod = monolith_override("datetime", datetime)
    try:
        retry_at = current_time + datetime_mod.timedelta(seconds=math.ceil(delay_seconds))
    except OverflowError, ValueError:
        retry_at = datetime_mod.datetime.max.replace(tzinfo=datetime_mod.UTC, microsecond=0)
    return retry_at.isoformat(timespec="seconds").replace("+00:00", "Z")


def _checkpoint_non_bundle_retry_not_before(
    checkpoint_context: PaginationCheckpointContext | None,
    is_continuation: bool,
    status_code: int | None,
    response_payload: dict[str, Any] | None,
    *,
    now_utc: datetime.datetime | None = None,
    max_delay_seconds: float | None = 600.0,
) -> str | None:
    """Return a bounded defer time for an invalid checkpoint continuation."""
    is_bundle = monolith_override("_is_bundle_payload", _is_bundle_payload)
    if checkpoint_context is None or not is_continuation or status_code != 200 or is_bundle(response_payload):
        return None
    retry_delay_seconds = monolith_override("_source_retry_after_seconds", _source_retry_after_seconds)(
        response_payload, now_utc=now_utc, max_delay_seconds=max_delay_seconds
    )
    if retry_delay_seconds is None:
        retry_delay_seconds = float(monolith_attr("SOURCE_TRANSIENT_RETRY_FALLBACK_SECONDS"))
    datetime_mod = monolith_override("datetime", datetime)
    current_time = now_utc or datetime_mod.datetime.now(datetime_mod.UTC)
    retry_at = current_time + datetime_mod.timedelta(seconds=math.ceil(retry_delay_seconds))
    return retry_at.isoformat(timespec="seconds").replace("+00:00", "Z")


def _molina_quota_retry_not_before(
    source_record: dict[str, Any],
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
    *,
    now_utc: datetime.datetime | None = None,
) -> str | None:
    if not monolith_attr("_is_molina_quota_response")(source_record, status_code, fhir_payload):
        return None
    payload_text = monolith_attr("_source_error_payload_text")(fhir_payload)
    duration_match = monolith_attr("MOLINA_QUOTA_DURATION_PATTERN").search(payload_text)
    duration_seconds = None
    if duration_match:
        hours, minutes, seconds = (int(duration_part) for duration_part in duration_match.groups())
        if minutes < 60 and seconds < 60:
            duration_seconds = (hours * 60 * 60) + (minutes * 60) + seconds
    retry_after_seconds = monolith_override("_source_retry_after_seconds", _source_retry_after_seconds)(
        fhir_payload, max_delay_seconds=None, now_utc=now_utc
    )
    valid_delays = [
        delay_seconds for delay_seconds in (duration_seconds, retry_after_seconds) if delay_seconds is not None
    ]
    if not valid_delays:
        return None
    datetime_mod = monolith_override("datetime", datetime)
    current_time = now_utc or datetime_mod.datetime.now(datetime_mod.UTC)
    return monolith_override("_retry_not_before_timestamp", _retry_not_before_timestamp)(
        current_time, max(valid_delays) + monolith_attr("MOLINA_QUOTA_RESET_GRACE_SECONDS")
    )


async def _fetch_source_json_once(
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Hold a source request slot through pacing, response and throttle accounting."""
    return await monolith_override("fhir_response", fhir_response).fetch_paced_source_response(
        monolith_module(), source_record, url, timeout=timeout
    )


async def _fetch_source_json_unpaced(
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Delegate to the existing bounded source transport."""
    return await monolith_override("source_selection", source_selection).fetch_unpaced_source_json(
        monolith_module(), source_record, url, timeout=timeout
    )


def _source_fetch_result_with_payload_error(
    source_record: dict[str, Any],
    request_url: str,
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    status_code, fhir_payload, fetch_error, elapsed_ms = fetch_result
    payload_error = monolith_override("_resource_search_payload_error", _resource_search_payload_error)(
        source_record, request_url, status_code, fhir_payload
    )
    if monolith_attr("_is_molina_quota_response")(source_record, status_code, fhir_payload):
        return status_code, fhir_payload, monolith_attr("SOURCE_QUOTA_EXHAUSTED_ERROR"), elapsed_ms
    if not payload_error:
        return fetch_result
    return status_code, fhir_payload, payload_error, elapsed_ms


def _source_fetch_attempt_delay(
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
    attempt_index: int,
    empty_collection_retry_delays: tuple[float, ...],
    should_retry_empty_collection: bool,
    now_utc: datetime.datetime | None = None,
    max_delay_seconds: float | None = 600.0,
) -> float:
    if should_retry_empty_collection:
        return empty_collection_retry_delays[min(attempt_index, len(empty_collection_retry_delays) - 1)]
    retry_after_seconds = (
        monolith_override("_source_retry_after_seconds", _source_retry_after_seconds)(
            fhir_payload, now_utc=now_utc, max_delay_seconds=max_delay_seconds
        )
        if status_code in monolith_attr("SOURCE_TRANSIENT_HTTP_STATUSES")
        else None
    )
    if retry_after_seconds is not None:
        return retry_after_seconds
    return monolith_override("_source_fetch_retry_delay_seconds", _source_fetch_retry_delay_seconds)(attempt_index)


async def _fetch_source_json_attempt(
    source_record: dict[str, Any],
    candidate_url: str,
    *,
    timeout: int,
    empty_collection_retry_delays: tuple[float, ...],
) -> tuple[
    tuple[int | None, dict[str, Any] | None, str | None, int],
    bool,
    bool,
    bool,
]:
    page_response = await monolith_override("_fetch_source_json_once", _fetch_source_json_once)(
        source_record, candidate_url, timeout=timeout
    )
    humana_mod = monolith_override("humana", humana)
    if page_response[0] == 502 and candidate_url.startswith(f"{humana_mod.API_BASE}/"):
        page_response = await humana_mod.retry_oversized_page(
            monolith_module(), source_record, candidate_url, page_response, timeout
        )
    fetch_result = monolith_override(
        "_source_fetch_result_with_payload_error", _source_fetch_result_with_payload_error
    )(source_record, candidate_url, page_response)
    status_code, fhir_payload, fetch_error, _elapsed_ms = fetch_result
    if monolith_override("fhir_response", fhir_response).is_optum_partition_page_error(fetch_result) or (
        monolith_override("cigna", cigna).is_oversized_page_outcome(
            monolith_module(), source_record, candidate_url, fetch_result
        )
    ):
        return fetch_result, True, False, False
    should_retry_empty_collection = bool(
        empty_collection_retry_delays
        and monolith_override("_is_empty_fhir_search_set", _is_empty_fhir_search_set)(
            status_code, fhir_payload, fetch_error
        )
    )
    should_retry_fetch = should_retry_empty_collection or monolith_override(
        "_is_transient_source_fetch_failure", _is_transient_source_fetch_failure
    )(status_code, fetch_error, source_record=source_record)
    should_reduce = monolith_override("_should_reduce_source_page_size", _should_reduce_source_page_size)(
        status_code, fetch_error
    )
    return fetch_result, should_reduce, should_retry_fetch, should_retry_empty_collection


def _source_fetch_result_with_elapsed(
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
    elapsed_ms: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Replace one fetch result's elapsed value with its aggregate duration."""
    return fetch_result[0], fetch_result[1], fetch_result[2], elapsed_ms


async def _fetch_source_json_candidate(
    source_record: dict[str, Any],
    candidate_url: str,
    *,
    timeout: int,
    is_last_candidate: bool,
) -> tuple[tuple[int | None, dict[str, Any] | None, str | None, int], bool, int]:
    """Fetch one page-size candidate and report whether to try a smaller page."""
    return await monolith_override("source_selection", source_selection).fetch_source_candidate(
        monolith_module(), source_record, candidate_url, timeout=timeout, is_last_candidate=is_last_candidate
    )


def _record_terminal_source_fetch_diagnostic(
    source_record: dict[str, Any],
    request_url: str,
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
    *,
    retry_count: int,
) -> None:
    """Keep only safe terminal transient-fetch facts for resource diagnostics."""
    diagnostic_field = monolith_attr("SOURCE_FETCH_DIAGNOSTIC_FIELD")
    source_record.pop(diagnostic_field, None)
    status_code, _fhir_payload, fetch_error, elapsed_ms = fetch_result
    if not monolith_override("_is_transient_source_fetch_failure", _is_transient_source_fetch_failure)(
        status_code, fetch_error, source_record=source_record
    ):
        return
    response_class = monolith_override("_source_fetch_response_class", _source_fetch_response_class)(
        status_code, fetch_error
    )
    if response_class is None:
        return
    source_record[diagnostic_field] = {
        "status": status_code,
        "url_hash": monolith_attr("_pagination_url_hash")(request_url),
        "retry_count": retry_count,
        "elapsed_ms": elapsed_ms,
        "response_class": response_class,
    }


def _terminal_source_fetch_diagnostic(
    source_record: dict[str, Any],
    request_url: str,
) -> dict[str, Any] | None:
    diagnostic = source_record.get(monolith_attr("SOURCE_FETCH_DIAGNOSTIC_FIELD"))
    if not isinstance(diagnostic, dict):
        return None
    if diagnostic.get("url_hash") != monolith_attr("_pagination_url_hash")(request_url):
        return None
    return dict(diagnostic)


async def _fetch_current_version_census_json_once(
    source_record: dict[str, Any],
    request_url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch one reviewed traversal request without retries or substitution."""
    raw_result = await monolith_override("_fetch_source_json_once", _fetch_source_json_once)(
        source_record, request_url, timeout=timeout
    )
    return monolith_override("_source_fetch_result_with_payload_error", _source_fetch_result_with_payload_error)(
        source_record, request_url, raw_result
    )


def _is_current_version_census_fetch_retryable(
    status_code: int | None,
    fetch_error: str | None,
) -> bool:
    """Limit reviewed traversal retries to transport and transient HTTP failures."""
    if status_code is None:
        return bool(fetch_error) and monolith_override(
            "_is_transient_source_fetch_failure", _is_transient_source_fetch_failure
        )(status_code, fetch_error)
    return fetch_error is None and status_code in monolith_attr("CURRENT_VERSION_CENSUS_RETRYABLE_HTTP_STATUSES")


def _current_version_census_retry_delay_seconds(
    fhir_payload: dict[str, Any] | None,
    *,
    retry_index: int,
    retry_waited_seconds: float,
    now_utc: datetime.datetime | None = None,
) -> float | None:
    """Return the next fixed-schedule delay without charging request time."""
    retry_target_seconds = monolith_attr("CURRENT_VERSION_CENSUS_RETRY_WAIT_TARGETS_SECONDS")[retry_index]
    nominal_delay_seconds = max(0.0, retry_target_seconds - retry_waited_seconds)
    retry_after_seconds = monolith_override("_source_retry_after_seconds", _source_retry_after_seconds)(
        fhir_payload, max_delay_seconds=None, now_utc=now_utc
    )
    if retry_after_seconds is not None and retry_after_seconds > monolith_attr(
        "CURRENT_VERSION_CENSUS_RETRY_AFTER_MAX_SECONDS"
    ):
        return None
    delay_seconds = max(nominal_delay_seconds, retry_after_seconds if retry_after_seconds is not None else 0.0)
    if retry_waited_seconds + delay_seconds >= monolith_attr("CURRENT_VERSION_CENSUS_RETRY_WAIT_BUDGET_SECONDS"):
        return None
    return delay_seconds


async def _fetch_current_version_census_json(
    source_record: dict[str, Any],
    request_url: str,
    *,
    timeout: int,
) -> tuple[
    tuple[int | None, dict[str, Any] | None, str | None, int],
    int,
]:
    """Fetch one reviewed URL on a fixed, bounded transient-retry schedule."""
    retry_waited_seconds = 0.0
    total_elapsed_ms = 0
    retry_count = 0
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int] = (
        None,
        None,
        "request_not_attempted",
        0,
    )
    retry_targets = monolith_attr("CURRENT_VERSION_CENSUS_RETRY_WAIT_TARGETS_SECONDS")
    fetch_once = monolith_override("_fetch_current_version_census_json_once", _fetch_current_version_census_json_once)
    with_elapsed = monolith_override("_source_fetch_result_with_elapsed", _source_fetch_result_with_elapsed)
    is_retryable = monolith_override(
        "_is_current_version_census_fetch_retryable", _is_current_version_census_fetch_retryable
    )
    retry_delay = monolith_override(
        "_current_version_census_retry_delay_seconds", _current_version_census_retry_delay_seconds
    )
    asyncio_mod = monolith_override("asyncio", asyncio)
    for attempt_index in range(len(retry_targets) + 1):
        fetch_result = await fetch_once(source_record, request_url, timeout=timeout)
        total_elapsed_ms += fetch_result[3]
        fetch_result = with_elapsed(fetch_result, total_elapsed_ms)
        if not is_retryable(fetch_result[0], fetch_result[2]):
            break
        if attempt_index < len(retry_targets):
            delay_seconds = retry_delay(
                fetch_result[1], retry_index=attempt_index, retry_waited_seconds=retry_waited_seconds
            )
            if delay_seconds is None:
                break
            await asyncio_mod.sleep(delay_seconds)
            retry_waited_seconds += delay_seconds
            retry_count += 1
    monolith_override("_record_terminal_source_fetch_diagnostic", _record_terminal_source_fetch_diagnostic)(
        source_record, request_url, fetch_result, retry_count=retry_count
    )
    return fetch_result, retry_count


async def _fetch_source_json(
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch FHIR JSON with source retries and page-size fallback."""
    if monolith_override("current_version_census_contract", current_version_census_contract)(source_record) is not None:
        fetch_result, _retry_count = await monolith_override(
            "_fetch_current_version_census_json", _fetch_current_version_census_json
        )(source_record, url, timeout=timeout)
        return fetch_result
    total_elapsed_ms = 0
    fetch_result = (None, None, "request_not_attempted", 0)
    net_traversal = monolith_override("network_traversal", network_traversal)
    candidate_urls = (
        [url]
        if net_traversal.is_source(source_record)
        else monolith_override("_source_fetch_candidate_urls", _source_fetch_candidate_urls)(url)
    )
    retry_count = 0
    fetch_candidate = monolith_override("_fetch_source_json_candidate", _fetch_source_json_candidate)
    with_elapsed = monolith_override("_source_fetch_result_with_elapsed", _source_fetch_result_with_elapsed)
    for candidate_index, candidate_url in enumerate(candidate_urls):
        fetch_result, should_try_smaller_page, candidate_retry_count = await fetch_candidate(
            source_record, candidate_url, timeout=timeout, is_last_candidate=candidate_index == len(candidate_urls) - 1
        )
        retry_count += candidate_retry_count
        total_elapsed_ms += fetch_result[3]
        fetch_result = with_elapsed(fetch_result, total_elapsed_ms)
        if not should_try_smaller_page:
            break
    monolith_override("_record_terminal_source_fetch_diagnostic", _record_terminal_source_fetch_diagnostic)(
        source_record, url, fetch_result, retry_count=retry_count
    )
    return fetch_result


async def _fetch_source_json_pinned_session(
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
    session: aiohttp.ClientSession,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch through one selected cancellable session for every retry."""
    pinned_var = monolith_attr("_SOURCE_HTTP_PINNED_ANONYMOUS_SESSION")
    session_token = pinned_var.set(session)
    try:
        return await monolith_override("_fetch_source_json", _fetch_source_json)(source_record, url, timeout=timeout)
    finally:
        pinned_var.reset(session_token)


def _is_rest_pagination_cooldown_failure(
    status_code: int | None,
    fetch_error: str | None,
    *,
    source_record: dict[str, Any] | None = None,
) -> bool:
    """Classify cooldown failures under the reviewed source transport policy."""
    return monolith_override("source_selection", source_selection).is_pagination_cooldown_failure(
        monolith_module(), status_code, fetch_error, source_record=source_record
    )


def _rest_pagination_cooldown_delay_seconds(
    status_code: int | None,
    fhir_payload: dict[str, Any] | None,
    *,
    max_delay_seconds: float | None = 600.0,
    source_record: dict[str, Any] | None = None,
) -> float:
    return monolith_override("source_selection", source_selection).pagination_cooldown_delay_seconds(
        monolith_module(),
        status_code,
        fhir_payload,
        max_delay_seconds=max_delay_seconds,
        source_record=source_record,
    )


async def _retry_rest_pagination_after_cooldown(
    source_record: dict[str, Any],
    request_url: str,
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
    *,
    timeout: int,
    deadline_at: float | None,
    is_retryable: Callable[[tuple[int | None, dict[str, Any] | None, str | None, int]], bool] | None = None,
) -> RestPaginationCooldownResult:
    """Retry one unchanged checkpoint URL after terminal quick-retry failures."""
    cooldown_failure = monolith_override("_is_rest_pagination_cooldown_failure", _is_rest_pagination_cooldown_failure)

    def should_retry(response: tuple[int | None, dict[str, Any] | None, str | None, int]) -> bool:
        """Check each retry response against the cursor's transport policy."""
        return (
            is_retryable(response)
            if is_retryable is not None
            else cooldown_failure(response[0], response[2], source_record=source_record)
        )

    selection_module = monolith_override("source_selection", source_selection)
    retry_cap = selection_module.pagination_cooldown_retry_cap(
        monolith_module(), source_record, monolith_attr("REST_PAGINATION_COOLDOWN_RETRY_CAP")
    )
    cooldown_delay = monolith_override(
        "_rest_pagination_cooldown_delay_seconds", _rest_pagination_cooldown_delay_seconds
    )
    fetch_cooldown_page = monolith_override("_fetch_cooldown_checkpoint_page", _fetch_cooldown_checkpoint_page)
    clock = monolith_override("time", time)
    asyncio_mod = monolith_override("asyncio", asyncio)
    retries, wait_seconds = 0, 0.0
    while retries < retry_cap and should_retry(fetch_result):
        status_code, fhir_payload, _fetch_error, _elapsed_ms = fetch_result
        if selection_module.should_defer_census_retry(monolith_module(), source_record, fhir_payload):
            break
        delay_seconds = cooldown_delay(
            status_code,
            fhir_payload,
            max_delay_seconds=selection_module.retry_after_limit(monolith_module(), source_record),
            source_record=source_record,
        )
        if deadline_at is not None and clock.monotonic() + delay_seconds >= deadline_at:
            return RestPaginationCooldownResult(fetch_result, retries, wait_seconds, deadline_blocked=True)
        await asyncio_mod.sleep(delay_seconds)
        wait_seconds += delay_seconds
        retries += 1
        fetch_result, is_deadline_blocked = await fetch_cooldown_page(
            source_record, request_url, fetch_result, timeout=timeout, deadline_at=deadline_at
        )
        if is_deadline_blocked:
            return RestPaginationCooldownResult(fetch_result, retries, wait_seconds, deadline_blocked=True)
    return RestPaginationCooldownResult(
        fetch_result=fetch_result,
        retries=retries,
        wait_seconds=wait_seconds,
        recovered=(retries > 0 and fetch_result[0] == 200 and fetch_result[2] is None),
        exhausted=(retries >= retry_cap and should_retry(fetch_result)),
    )


async def _fetch_cooldown_checkpoint_page(
    source_record: dict[str, Any],
    request_url: str,
    prior_fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
    *,
    timeout: int,
    deadline_at: float | None,
) -> tuple[
    tuple[int | None, dict[str, Any] | None, str | None, int],
    bool,
]:
    """Fetch one unchanged checkpoint page without overrunning its deadline."""
    fetch_source_json = monolith_override("_fetch_source_json", _fetch_source_json)
    if deadline_at is None:
        return await fetch_source_json(source_record, request_url, timeout=timeout), False
    remaining_seconds = deadline_at - monolith_override("time", time).monotonic()
    if remaining_seconds <= 0:
        return prior_fetch_result, True
    try:
        return (
            await monolith_override("asyncio", asyncio).wait_for(
                fetch_source_json(
                    source_record,
                    request_url,
                    timeout=min(timeout, max(1, math.ceil(remaining_seconds))),
                ),
                timeout=remaining_seconds,
            ),
            False,
        )
    except TimeoutError:
        return (None, None, "TimeoutError: resource deadline reached during cooldown retry", 0), True
