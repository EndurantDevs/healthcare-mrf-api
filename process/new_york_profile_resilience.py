# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Transient retries, non-fatal NYSED fallback, and retained-capture resume for NYPP."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from process import new_york_nysed_profile as nysed
from process import new_york_nysed_profile_acquisition as nysed_acquisition
from process import new_york_nysed_profile_retries as nysed_retries
from process import new_york_profile_acquisition as acquisition
from process.control_cancel import ImportCancelledError
from process.kentucky_profile_acquisition import _read_artifact, _reject_symlinks
from process.massachusetts_profile_acquisition import encoded_json, write_new_json
from process.new_york_profile_binding import ACQUISITION_FILES
from process.new_york_profile_retained import (
    HELD_FILES,
    read_acquisition,
    read_held_acquisition,
)
from process.new_york_profile_retained import _response as _retained_response

NYPP_RETRY_DELAYS = (2, 5, 12)
NYSED_RETRY_DELAYS = (5, 15, 30)
NYPP_RETRYABLE_HTTP_STATUSES = frozenset({429, 502, 503, 504})
NYSED_RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504})
TRANSIENT_ERROR_TYPES = frozenset(
    {
        "ClientConnectorDNSError",
        "ClientConnectorError",
        "ClientOSError",
        "ClientPayloadError",
        "ClientResponseError",
        "ServerDisconnectedError",
        "ServerTimeoutError",
        "TimeoutError",
    }
)
NYSED_UNAVAILABLE_REASON = "nysed_temporarily_unavailable"
_HEX_RUN_ID = re.compile(r"[0-9a-f]{64}")


def _hash(content: Any) -> str:
    return hashlib.sha256(encoded_json(content)).hexdigest()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def validate_resume_from(raw_resume_from: Any) -> str | None:
    """Validate optional 64-hex prior NYPP run identifier for retained-capture reuse."""
    if raw_resume_from is None:
        return None
    if not isinstance(raw_resume_from, str) or not _HEX_RUN_ID.fullmatch(raw_resume_from):
        raise ValueError("new_york_profile_complete_cohort_required")
    return raw_resume_from


def resolve_resume_directory(artifact_root: Path, resume_from: str | None) -> Path | None:
    """Return the verified retained run directory when resume_from is requested."""
    if resume_from is None:
        return None
    prior_dir = artifact_root / resume_from
    _reject_symlinks(prior_dir)
    if not prior_dir.is_dir():
        raise ValueError("new_york_profile_resume_directory_missing")
    for required_name in ("snapshot.json", "cohort.json"):
        required_path = prior_dir / required_name
        _reject_symlinks(required_path)
        if not required_path.is_file():
            raise ValueError("new_york_profile_resume_inputs_missing")
    return prior_dir


def copy_resumed_inputs(
    prior_dir: Path,
    destination: Path,
    budget: dict[str, Any],
    write_json_fn: Any,
) -> tuple[str, int, dict[str, Any]]:
    """Copy pinned snapshot.json and cohort.json from a prior NYPP run directory."""
    snapshot_bytes = (prior_dir / "snapshot.json").read_bytes()
    cohort_bytes = (prior_dir / "cohort.json").read_bytes()
    snapshot_by_field = json.loads(snapshot_bytes.decode("utf-8"))
    cohort_by_field = json.loads(cohort_bytes.decode("utf-8"))
    snapshot_pin, _ = write_json_fn(destination / "snapshot.json", snapshot_by_field, budget)
    if cohort_by_field.get("snapshot_sha256") != snapshot_pin:
        raise ValueError("new_york_profile_resume_snapshot_mismatch")
    write_json_fn(destination / "cohort.json", cohort_by_field, budget)
    return snapshot_pin, int(snapshot_by_field["row_count"]), cohort_by_field


def _read_json_if_file(path: Path, max_bytes: int) -> dict[str, Any] | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        return _read_artifact(path, max_bytes)
    except Exception:
        return None


def _is_retryable_nypp_failure(destination: Path) -> bool:
    for stage in ("education", "search"):
        response_by_field = _read_json_if_file(
            destination / f"{stage}.response.json", acquisition.MAX_PROFILE_BYTES * 2
        )
        if response_by_field is None:
            continue
        if response_by_field.get("error_type") in TRANSIENT_ERROR_TYPES:
            return True
        if response_by_field.get("status") in NYPP_RETRYABLE_HTTP_STATUSES:
            return True
        return False
    return False


def _is_retryable_nysed_failure(destination: Path) -> bool:
    response_by_field = _read_json_if_file(destination / "response.json", nysed.MAX_RESPONSE_BYTES * 2)
    if response_by_field is not None:
        if response_by_field.get("error_type") in TRANSIENT_ERROR_TYPES:
            return True
        if response_by_field.get("status") in NYSED_RETRYABLE_HTTP_STATUSES:
            return True
    receipt_by_field = _read_json_if_file(destination / "result.json", nysed.MAX_METADATA_BYTES)
    return bool(receipt_by_field and receipt_by_field.get("error_type") in TRANSIENT_ERROR_TYPES)


def _is_unavailable_nysed_failure(destination: Path) -> bool:
    return _is_retryable_nysed_failure(destination)


def _write_unavailable_nysed_receipt(destination: Path) -> None:
    manifest_by_field = _read_artifact(destination / "manifest.json", nysed.MAX_METADATA_BYTES)
    request_by_field = _read_artifact(destination / "request.json", nysed.MAX_METADATA_BYTES)
    response_by_field = _read_artifact(destination / "response.json", nysed.MAX_RESPONSE_BYTES * 2)
    result_path = destination / "result.json"
    result_path.unlink(missing_ok=True)
    receipt_by_field = {
        "schema_version": nysed.SCHEMA_VERSION,
        "outcome": "unavailable",
        "reason": NYSED_UNAVAILABLE_REASON,
        "completed_at": _utc_now(),
        "manifest_sha256": _hash(manifest_by_field),
        "request_sha256": _hash(request_by_field),
        "response_sha256": _hash(response_by_field),
        "fact_count": 0,
    }
    write_new_json(result_path, receipt_by_field)


async def acquire_nypp_with_retry(
    license_number: str,
    destination: Path,
    *,
    run_id: str,
    checkpoint: Any,
) -> dict[str, Any]:
    """Acquire one NYPP license with bounded retries only on transient network/5xx/429 errors."""
    for attempt in range(len(NYPP_RETRY_DELAYS) + 1):
        try:
            return await acquisition.acquire_license(license_number, destination, run_id=run_id)
        except asyncio.CancelledError, ImportCancelledError, KeyboardInterrupt, SystemExit:
            raise
        except Exception:
            if attempt >= len(NYPP_RETRY_DELAYS) or not _is_retryable_nypp_failure(destination):
                raise
            shutil.rmtree(destination, ignore_errors=True)
            await checkpoint()
            await asyncio.sleep(NYPP_RETRY_DELAYS[attempt])
            await checkpoint()
    raise AssertionError("nypp retry bound exhausted")


async def acquire_nysed_with_resilience(
    license_number: str,
    destination: Path,
    *,
    run_id: str,
    api_key: str,
    checkpoint: Any,
) -> None:
    """Acquire NYSED support with bounded retries and non-fatal unavailable fallback."""
    for attempt in range(len(NYSED_RETRY_DELAYS) + 1):
        try:
            await nysed_acquisition.acquire_license(
                license_number,
                destination,
                run_id=run_id,
                api_key=api_key,
                checkpoint=checkpoint,
            )
            return
        except asyncio.CancelledError, ImportCancelledError, KeyboardInterrupt, SystemExit:
            raise
        except Exception:
            if attempt < len(NYSED_RETRY_DELAYS) and _is_retryable_nysed_failure(destination):
                shutil.rmtree(destination, ignore_errors=True)
                await checkpoint()
                await asyncio.sleep(NYSED_RETRY_DELAYS[attempt])
                await checkpoint()
                continue
            if _is_unavailable_nysed_failure(destination) and (destination / "response.json").is_file():
                _write_unavailable_nysed_receipt(destination)
                return
            raise


def _expected_capture_digest(destination: Path, file_names: tuple[str, ...]) -> str:
    digests_by_name = {
        file_name: hashlib.sha256((destination / file_name).read_bytes()).hexdigest() for file_name in file_names
    }
    return _hash(digests_by_name)


def _write_rebuilt_acquired_result(destination: Path, new_manifest: dict[str, Any]) -> None:
    session_id = new_manifest["session_id"]
    license_number = new_manifest["license_number"]
    search_request = acquisition._request(
        "POST", acquisition.SEARCH_URL, session_id, acquisition._search_fields(license_number)
    )
    search_body, search_response = _retained_response(destination, "search", search_request)
    physician_by_field, _ = acquisition._search_result(search_body)
    if physician_by_field is None:
        raise ValueError("new_york_acquisition_search_not_singleton")
    physician_id = physician_by_field["physicianID"]
    profile_url = acquisition.PROFILE_URL + physician_id + f"?sections=EDUCATIONALL&physicianId={physician_id}"
    edu_body, edu_response = _retained_response(
        destination, "education", acquisition._request("GET", profile_url, session_id)
    )
    rebuilt = acquisition._education_result(new_manifest, physician_by_field, search_response, edu_body, edu_response)
    summary_by_field = {key: value for key, value in rebuilt.items() if key not in {"source_record", "facts"}}
    summary_by_field["fact_count"] = len(rebuilt["facts"])
    write_new_json(destination / "result.json", summary_by_field)


def try_reuse_nypp_capture(
    prior_dir: Path | None,
    license_number: str,
    destination: Path,
    run_id: str,
) -> dict[str, Any] | None:
    """Reuse and cryptographically re-pin a completed NYPP capture from a prior run."""
    if prior_dir is None:
        return None
    prior_license_dir = prior_dir / "profiles" / license_number
    if not prior_license_dir.is_dir() or prior_license_dir.is_symlink():
        return None
    prior_result = _read_json_if_file(prior_license_dir / "result.json", HELD_FILES["result.json"])
    if not prior_result or prior_result.get("outcome") not in {"acquired", "held"}:
        return None
    outcome = prior_result["outcome"]
    prior_reason = prior_result.get("reason")
    has_education = outcome == "acquired" or prior_reason == acquisition.EMPTY_PROFILE_HELD_REASON
    expected_files = tuple(name for name, _ in ACQUISITION_FILES) if has_education else tuple(HELD_FILES)
    if {path.name for path in prior_license_dir.iterdir()} != set(expected_files):
        return None
    prior_manifest = _read_json_if_file(prior_license_dir / "manifest.json", HELD_FILES["manifest.json"])
    if not prior_manifest or prior_manifest.get("license_number") != license_number:
        return None
    try:
        destination.mkdir(mode=0o700, exist_ok=False)
        for file_name in expected_files:
            if file_name in {"manifest.json", "result.json"}:
                continue
            source_file = prior_license_dir / file_name
            _reject_symlinks(source_file)
            shutil.copyfile(source_file, destination / file_name)
        manifest_by_field = {**prior_manifest, "run_id": run_id}
        write_new_json(destination / "manifest.json", manifest_by_field)
        if outcome == "held":
            write_new_json(destination / "result.json", prior_result)
        else:
            _write_rebuilt_acquired_result(destination, manifest_by_field)
        manifest_sha = hashlib.sha256((destination / "manifest.json").read_bytes()).hexdigest()
        acq_sha = _expected_capture_digest(destination, expected_files)
        if outcome == "held":
            read_held_acquisition(destination, manifest_sha256=manifest_sha, acquisition_sha256=acq_sha)
        else:
            read_acquisition(destination, manifest_sha256=manifest_sha)
        return {"outcome": outcome, "reason": prior_reason}
    except Exception:
        shutil.rmtree(destination, ignore_errors=True)
        return None


def has_reused_nysed_capture(
    prior_dir: Path | None,
    license_number: str,
    destination: Path,
    run_id: str,
) -> bool:
    """Reuse and cryptographically re-pin a completed NYSED support capture from a prior run."""
    if prior_dir is None:
        return False
    prior_nysed_dir = prior_dir / "nysed" / license_number
    if not prior_nysed_dir.is_dir() or prior_nysed_dir.is_symlink():
        return False
    prior_result = _read_json_if_file(prior_nysed_dir / "result.json", nysed.MAX_METADATA_BYTES)
    if not prior_result or prior_result.get("outcome") not in {"acquired", "held", "invalid"}:
        return False
    prior_manifest = _read_json_if_file(prior_nysed_dir / "manifest.json", nysed.MAX_METADATA_BYTES)
    if not prior_manifest or prior_manifest.get("license_number") != license_number:
        return False
    try:
        extra_files = nysed_retries.timeout_files(prior_result, prior_manifest)
        expected_names = {"manifest.json", "request.json", "response.json", "result.json"} | set(extra_files)
        if {path.name for path in prior_nysed_dir.iterdir()} != expected_names:
            return False
        destination.mkdir(mode=0o700, exist_ok=False)
        for file_name in sorted(expected_names - {"manifest.json", "result.json"}):
            source_file = prior_nysed_dir / file_name
            _reject_symlinks(source_file)
            shutil.copyfile(source_file, destination / file_name)
        manifest_by_field = {**prior_manifest, "run_id": run_id}
        write_new_json(destination / "manifest.json", manifest_by_field)
        result_by_field = {**prior_result, "manifest_sha256": _hash(manifest_by_field)}
        write_new_json(destination / "result.json", result_by_field)
        reader_by_outcome = {
            "acquired": nysed.read_acquisition,
            "held": nysed.read_held_acquisition,
            "invalid": nysed.read_invalid_acquisition,
        }
        reader_by_outcome[result_by_field["outcome"]](destination, receipt_sha256=_hash(result_by_field))
        return True
    except Exception:
        shutil.rmtree(destination, ignore_errors=True)
        return False


ORDINARY_PERSIST_BATCH_SIZE = 250


async def flush_ordinary_records(
    pending_records: list[dict[str, Any]],
    pending_facts: list[dict[str, Any]],
) -> None:
    """Persist one bounded batch of ordinary-mode NYPP source records and facts atomically."""
    if not pending_records and not pending_facts:
        return
    from db.models import ProviderProfileFact, ProviderProfileSourceRecord, db
    from process.florida_mqa_profile import _upsert_rows

    async with db.transaction():
        if pending_records:
            await _upsert_rows(ProviderProfileSourceRecord, pending_records, "record_id")
        if pending_facts:
            await _upsert_rows(ProviderProfileFact, pending_facts, "fact_id")
    pending_records.clear()
    pending_facts.clear()
