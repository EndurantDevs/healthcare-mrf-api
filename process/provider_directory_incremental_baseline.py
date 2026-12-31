# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Baseline watermarks and update-check accounting for incremental FHIR imports."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from process.provider_directory_role_merge import is_role_repeat_source
from process.provider_directory_time_partition_primitives import (
    format_utc_instant,
    parse_utc_instant,
)

INCREMENTAL_BASELINE_METADATA_KEY = "fhir_incremental_baseline_v1"
INCREMENTAL_SUMMARY_METADATA_KEY = "fhir_incremental_execution_v1"
SOURCE_UPDATE_CHECK_METRIC_KEY = "source_update_check"
SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY = "source_acquisition_unchanged"
DEFAULT_INCREMENTAL_MAX_AGE_DAYS = 30
DEFAULT_DELTA_OVERLAP_SECONDS = 300
MAX_DELTA_ROWS = 25_000
MAX_UNCHANGED_OVERLAP_VERIFY_ROWS = 500


def configured_incremental_max_age_days(max_age_days: int | None = None) -> int:
    """Return the maximum age in days before forcing a full reconciliation scan."""
    resolved = DEFAULT_INCREMENTAL_MAX_AGE_DAYS if max_age_days is None else max_age_days
    return max(1, min(365, resolved))


def configured_delta_overlap_seconds(overlap_seconds: int | None = None) -> int:
    """Return the overlap window subtracted from max(meta.lastUpdated) on deltas."""
    resolved = DEFAULT_DELTA_OVERLAP_SECONDS if overlap_seconds is None else overlap_seconds
    return max(0, min(86_400, resolved))


def utc_now_iso() -> str:
    """Format the current UTC wall clock in canonical ISO-8601 Z notation."""
    return format_utc_instant(dt.datetime.now(dt.UTC))


def parse_fhir_instant_utc(raw_timestamp: str) -> dt.datetime:
    """Parse a timezone-aware FHIR instant (Z or ±HH:MM) into an aware UTC datetime."""
    trimmed = raw_timestamp.strip()
    if not trimmed:
        raise ValueError("empty timestamp")
    try:
        return parse_utc_instant(trimmed)
    except ValueError:
        iso_text = trimmed[:-1] + "+00:00" if trimmed.endswith(("Z", "z")) else trimmed
    parsed_dt = dt.datetime.fromisoformat(iso_text)
    if parsed_dt.tzinfo is None or parsed_dt.utcoffset() is None:
        raise ValueError("timezone offset required")
    return parsed_dt.astimezone(dt.UTC)


def normalize_utc_timestamp(raw_timestamp: Any) -> str | None:
    """Normalize a datetime or ISO-8601 string into canonical UTC Z notation."""
    if isinstance(raw_timestamp, dt.datetime):
        aware_dt = (
            raw_timestamp.replace(tzinfo=dt.UTC) if raw_timestamp.tzinfo is None else raw_timestamp.astimezone(dt.UTC)
        )
        return format_utc_instant(aware_dt)
    if not isinstance(raw_timestamp, str):
        return None
    trimmed = raw_timestamp.strip()
    if not trimmed:
        return None
    try:
        return format_utc_instant(parse_fhir_instant_utc(trimmed))
    except ValueError:
        return None


def is_strong_etag(raw_etag: Any) -> bool:
    """Return whether an HTTP ETag header is a quoted RFC 9110 strong entity-tag."""
    if not isinstance(raw_etag, str):
        return False
    trimmed = raw_etag.strip()
    if len(trimmed) < 3 or len(trimmed) > 512 or trimmed.lower().startswith("w/"):
        return False
    return trimmed.startswith('"') and trimmed.endswith('"') and '"' not in trimmed[1:-1]


def is_sha256_hex(raw_value: Any) -> bool:
    """Return whether raw_value is a 64-character lowercase hexadecimal SHA-256 digest."""
    return isinstance(raw_value, str) and len(raw_value) == 64 and all(ch in "0123456789abcdef" for ch in raw_value)


def stable_bulk_output_url_sha256(raw_url: Any) -> str | None:
    """Hash a credential-free, query-free Bulk output URL to bind validators to one resource."""
    if not isinstance(raw_url, str):
        return None
    trimmed = raw_url.strip()
    if not trimmed:
        return None
    parsed = urllib.parse.urlsplit(trimmed)
    if (
        parsed.scheme.lower() not in {"http", "https"}
        or not parsed.hostname
        or not parsed.path
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        return None
    return hashlib.sha256(trimmed.encode("utf-8")).hexdigest()


@dataclass
class CollectionScanObservation:
    """Bounded O(1)-memory watermark counters accumulated during one collection scan."""

    mode: str = "rest_last_updated"
    first_bundle_total: int | None = None
    last_bundle_total: int | None = None
    has_inconsistent_bundle_total: bool = False
    observed_rows: int = 0
    max_last_updated: dt.datetime | None = None
    missing_last_updated_count: int = 0
    at_max_ids: set[str] = field(default_factory=set)
    has_at_max_overflow: bool = False
    bulk_outputs: list[dict[str, Any]] = field(default_factory=list)
    has_weak_or_missing_bulk_validator: bool = False

    def observe_bundle_payload(self, bundle_by_field: Mapping[str, Any]) -> None:
        """Record Bundle.total stability across pages of a REST search scan."""
        raw_total = bundle_by_field.get("total")
        if isinstance(raw_total, bool) or not isinstance(raw_total, int) or raw_total < 0:
            if self.first_bundle_total is not None:
                self.has_inconsistent_bundle_total = True
            return
        if self.first_bundle_total is None:
            self.first_bundle_total = raw_total
        elif self.first_bundle_total != raw_total:
            self.has_inconsistent_bundle_total = True
        self.last_bundle_total = raw_total

    def observe_parsed_resource(self, resource_by_field: Mapping[str, Any]) -> None:
        """Update max(meta.lastUpdated) and missing-timestamp counters in O(1) memory."""
        self.observed_rows += 1
        fhir_meta_by_key = resource_by_field.get("fhir_meta")
        raw_last_updated = fhir_meta_by_key.get("lastUpdated") if isinstance(fhir_meta_by_key, Mapping) else None
        if not isinstance(raw_last_updated, str) or not raw_last_updated.strip():
            self.missing_last_updated_count += 1
            return
        try:
            parsed_dt = parse_fhir_instant_utc(raw_last_updated.strip())
        except ValueError:
            self.missing_last_updated_count += 1
            return
        raw_id = str(resource_by_field.get("resource_id") or resource_by_field.get("id") or "").strip()
        if self.max_last_updated is None or parsed_dt > self.max_last_updated:
            self.max_last_updated = parsed_dt
            self.has_at_max_overflow = False
            self.at_max_ids = {raw_id} if raw_id else set()
        elif parsed_dt == self.max_last_updated and not self.has_at_max_overflow and raw_id:
            self.at_max_ids.add(raw_id)
            if len(self.at_max_ids) > MAX_UNCHANGED_OVERLAP_VERIFY_ROWS:
                self.at_max_ids.clear()
                self.has_at_max_overflow = True

    def observe_bulk_output(
        self,
        etag: Any,
        content_length: Any,
        *,
        resource_type: str = "",
        output_ordinal: int | None = None,
        output_url_sha256: str | None = None,
    ) -> None:
        """Record one Bulk $export NDJSON output validator bound to its resource_type, ordinal, and URL hash."""
        self.mode = "bulk_etag"
        has_valid_len = not isinstance(content_length, bool) and isinstance(content_length, int) and content_length >= 0
        if not is_strong_etag(etag) or not has_valid_len or not is_sha256_hex(output_url_sha256):
            self.has_weak_or_missing_bulk_validator = True
            return
        ordinal = len(self.bulk_outputs) if output_ordinal is None else int(output_ordinal)
        entry_by_key: dict[str, Any] = {
            "ordinal": ordinal,
            "etag": str(etag).strip(),
            "content_length": int(content_length),
            "output_url_sha256": str(output_url_sha256),
        }
        if resource_type:
            entry_by_key["resource_type"] = resource_type
        self.bulk_outputs.append(entry_by_key)

    def to_diagnostic_dict(self) -> dict[str, Any]:
        """Serialize bounded scan observations onto the collection diagnostic map."""
        if self.mode == "bulk_etag":
            return {
                "mode": "bulk_etag",
                "observed_rows": self.observed_rows,
                "outputs": list(self.bulk_outputs),
                "validators_complete": bool(not self.has_weak_or_missing_bulk_validator),
            }
        bundle_total = (
            self.first_bundle_total
            if not self.has_inconsistent_bundle_total and self.first_bundle_total is not None
            else None
        )
        at_max_count = (
            len(self.at_max_ids)
            if self.max_last_updated is not None and not self.has_at_max_overflow and self.at_max_ids
            else None
        )
        return {
            "mode": "rest_last_updated",
            "bundle_total": bundle_total,
            "observed_rows": self.observed_rows,
            "max_last_updated": format_utc_instant(self.max_last_updated)
            if self.max_last_updated is not None
            else None,
            "at_max_last_updated_count": at_max_count,
            "missing_last_updated_count": self.missing_last_updated_count,
        }


def is_raw_fhir_id_resource(resource_type: str, resource_hash_contract: str, source_ids: tuple[str, ...]) -> bool:
    """Return whether stored resource_id values map 1:1 to raw upstream FHIR IDs."""
    if resource_type != "PractitionerRole":
        return True
    if is_role_repeat_source(list(source_ids)):
        return False
    return resource_hash_contract == "transport_neutral_v2"


def acquisition_contract_sha256(
    *,
    endpoint_id: str,
    source_ids: tuple[str, ...],
    selected_resources: tuple[str, ...],
    resource_hash_contract: str,
) -> str:
    """Compute a deterministic digest over the configuration governing resource normalization."""
    contract_by_field = {
        "version": 1,
        "endpoint_id": endpoint_id.strip(),
        "source_ids": list(sorted(set(source_ids))),
        "selected_resources": list(sorted(set(selected_resources))),
        "resource_hash_contract": resource_hash_contract,
        "merged_roles": bool(is_role_repeat_source(list(source_ids))),
    }
    encoded = json.dumps(contract_by_field, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _rest_baseline_entry_from_observation(
    obs_by_field: Mapping[str, Any],
    finalized_count: int,
    *,
    id_is_raw: bool,
) -> dict[str, Any] | None:
    bundle_total = obs_by_field.get("bundle_total")
    missing_count = obs_by_field.get("missing_last_updated_count")
    max_lu = obs_by_field.get("max_last_updated")
    if isinstance(bundle_total, bool) or not isinstance(bundle_total, int) or bundle_total < 0:
        return None
    if isinstance(missing_count, bool) or not isinstance(missing_count, int) or missing_count < 0:
        return None
    if id_is_raw and finalized_count != bundle_total:
        return None
    if bundle_total == 0 and finalized_count == 0:
        return {
            "mode": "rest_last_updated",
            "raw_count": 0,
            "bundle_total": 0,
            "max_last_updated": None,
            "missing_last_updated_count": 0,
            "id_is_raw_fhir_id": id_is_raw,
        }
    normalized_lu = normalize_utc_timestamp(max_lu)
    if normalized_lu is None:
        return None
    raw_at_max = obs_by_field.get("at_max_last_updated_count")
    at_max_count = raw_at_max if type(raw_at_max) is int and raw_at_max > 0 else None
    entry_by_key: dict[str, Any] = {
        "mode": "rest_last_updated",
        "raw_count": finalized_count if id_is_raw else int(obs_by_field.get("observed_rows") or 0),
        "bundle_total": bundle_total,
        "max_last_updated": normalized_lu,
        "missing_last_updated_count": missing_count,
        "id_is_raw_fhir_id": id_is_raw,
    }
    if at_max_count is not None:
        entry_by_key["at_max_last_updated_count"] = at_max_count
    return entry_by_key


def _baseline_entry_from_diagnostic(
    resource_type: str,
    diagnostic_by_field: Mapping[str, Any],
    finalized_count: int,
    *,
    id_is_raw: bool,
) -> dict[str, Any] | None:
    """Derive a persisted incremental baseline entry from a completed collection diagnostic."""
    _ = resource_type
    carried_by_field = diagnostic_by_field.get("incremental_baseline_entry")
    if isinstance(carried_by_field, Mapping):
        entry_by_field = dict(carried_by_field)
        entry_by_field["id_is_raw_fhir_id"] = id_is_raw
        if id_is_raw:
            entry_by_field["raw_count"] = finalized_count
        return entry_by_field
    obs_by_field = diagnostic_by_field.get("incremental_observation")
    if not isinstance(obs_by_field, Mapping):
        return None
    if obs_by_field.get("mode") == "bulk_etag":
        outputs = obs_by_field.get("outputs")
        if obs_by_field.get("validators_complete") is not True or not isinstance(outputs, list):
            return None
        return {
            "mode": "bulk_etag",
            "raw_count": finalized_count if id_is_raw else int(obs_by_field.get("observed_rows") or 0),
            "outputs": outputs,
            "id_is_raw_fhir_id": id_is_raw,
        }
    return _rest_baseline_entry_from_observation(obs_by_field, finalized_count, id_is_raw=id_is_raw)


def _classify_completed_diagnostics(
    selected_resources: tuple[str, ...],
    diagnostics_by_resource: Mapping[str, Any],
    finalized_counts_by_resource: Mapping[str, int],
    *,
    resource_hash_contract: str,
    source_ids: tuple[str, ...],
) -> tuple[dict[str, Any], list[str], list[str], list[str]]:
    resources_by_type: dict[str, Any] = {}
    reused_types: list[str] = []
    delta_types: list[str] = []
    full_types: list[str] = []
    for resource_type in sorted(selected_resources):
        diag_by_field = diagnostics_by_resource.get(resource_type)
        if not isinstance(diag_by_field, Mapping) or not diag_by_field.get("complete"):
            continue
        fetch_mode = str(diag_by_field.get("fetch_mode") or "")
        if fetch_mode == "reused_predecessor":
            reused_types.append(resource_type)
        elif fetch_mode == "incremental_delta":
            delta_types.append(resource_type)
        else:
            full_types.append(resource_type)
        is_raw_id = is_raw_fhir_id_resource(resource_type, resource_hash_contract, source_ids)
        final_count = int(finalized_counts_by_resource.get(resource_type, 0))
        entry_by_field = _baseline_entry_from_diagnostic(resource_type, diag_by_field, final_count, id_is_raw=is_raw_id)
        if entry_by_field is not None:
            resources_by_type[resource_type] = entry_by_field
    return resources_by_type, reused_types, delta_types, full_types


def compose_dataset_incremental_metadata(
    *,
    endpoint_id: str,
    source_ids: tuple[str, ...],
    selected_resources: tuple[str, ...],
    resource_hash_contract: str,
    diagnostics_by_resource: Mapping[str, Any],
    finalized_counts_by_resource: Mapping[str, int],
    prior_full_scan_completed_at: str | None = None,
) -> dict[str, Any]:
    """Assemble fhir_incremental_baseline_v1 and execution summary for publication metadata."""
    completed_at = utc_now_iso()
    contract_hash = acquisition_contract_sha256(
        endpoint_id=endpoint_id,
        source_ids=source_ids,
        selected_resources=selected_resources,
        resource_hash_contract=resource_hash_contract,
    )
    if prior_full_scan_completed_at is None:
        for diag_entry in diagnostics_by_resource.values():
            if isinstance(diag_entry, Mapping) and diag_entry.get("prior_full_scan_completed_at"):
                prior_full_scan_completed_at = str(diag_entry["prior_full_scan_completed_at"])
                break
    resources_by_type, reused_types, delta_types, full_types = _classify_completed_diagnostics(
        selected_resources,
        diagnostics_by_resource,
        finalized_counts_by_resource,
        resource_hash_contract=resource_hash_contract,
        source_ids=source_ids,
    )
    has_incremental_reuse = bool(reused_types or delta_types)
    full_scan_ts = (
        normalize_utc_timestamp(prior_full_scan_completed_at) or completed_at if has_incremental_reuse else completed_at
    )
    return {
        INCREMENTAL_BASELINE_METADATA_KEY: {
            "version": 1,
            "acquisition_contract_sha256": contract_hash,
            "completed_at": completed_at,
            "full_scan_completed_at": full_scan_ts,
            "resources": resources_by_type,
        },
        INCREMENTAL_SUMMARY_METADATA_KEY: {
            "version": 1,
            "reused_resources": reused_types,
            "delta_resources": delta_types,
            "full_scan_resources": full_types,
        },
    }


def candidate_metadata(
    candidate: Any,
    diagnostics_by_resource: Mapping[str, Any],
    content_proof: Any,
) -> dict[str, Any]:
    """Build incremental baseline metadata for an EndpointDatasetCandidate."""
    return compose_dataset_incremental_metadata(
        endpoint_id=candidate.endpoint_id,
        source_ids=candidate.source_ids,
        selected_resources=candidate.selected_resources,
        resource_hash_contract=candidate.resource_hash_contract,
        diagnostics_by_resource=diagnostics_by_resource,
        finalized_counts_by_resource=content_proof.resource_counts,
    )


def merge_rest_scan_diagnostic(
    base_diagnostic_by_field: dict[str, Any] | None,
    observation: CollectionScanObservation,
    *,
    is_eligible_single_pass: bool,
) -> dict[str, Any] | None:
    """Attach a REST scan watermark observation onto fetch_diagnostic when single-pass complete."""
    if not is_eligible_single_pass:
        return base_diagnostic_by_field
    merged_by_field = dict(base_diagnostic_by_field) if isinstance(base_diagnostic_by_field, Mapping) else {}
    merged_by_field["incremental_observation"] = observation.to_diagnostic_dict()
    return merged_by_field


def bulk_checkpoints_diagnostic(
    output_checkpoints: list[dict[str, Any]],
    extract_validator: Any,
    *,
    resource_type: str = "",
) -> dict[str, Any] | None:
    """Build incremental_observation from checkpointed Bulk $export output validators."""
    if not output_checkpoints:
        return None
    obs = CollectionScanObservation(mode="bulk_etag")
    sorted_outputs = sorted(output_checkpoints, key=lambda item: int(item.get("output_index") or 0))
    for cp_by_field in sorted_outputs:
        obs.observed_rows += max(0, int(cp_by_field.get("rows_written") or 0))
        try:
            validator = extract_validator(cp_by_field)
        except ValueError, RuntimeError:
            validator = None
        etag = getattr(validator, "etag", None) if validator is not None else None
        length = getattr(validator, "content_length_bytes", None) if validator is not None else None
        cp_res_type = str(cp_by_field.get("resource_type") or resource_type)
        raw_idx = cp_by_field.get("output_index")
        ordinal = int(raw_idx) if type(raw_idx) is int and raw_idx >= 0 else None
        raw_url_hash = cp_by_field.get("output_url_hash")
        url_sha256 = (
            str(raw_url_hash)
            if is_sha256_hex(raw_url_hash)
            else stable_bulk_output_url_sha256(cp_by_field.get("output_url"))
        )
        obs.observe_bulk_output(
            etag,
            length,
            resource_type=cp_res_type,
            output_ordinal=ordinal,
            output_url_sha256=url_sha256,
        )
    return {"incremental_observation": obs.to_diagnostic_dict()}


def observe_http_bulk_headers(
    observation: CollectionScanObservation,
    response: Any,
    rows_fetched: int,
    *,
    resource_type: str = "",
    output_url: str = "",
) -> None:
    """Record strong ETag, Content-Length, and stable URL hash from a legacy Bulk NDJSON HTTP response."""
    headers_by_name = {
        str(header_key).lower(): str(header_val) for header_key, header_val in getattr(response, "headers", {}).items()
    }
    encoding = headers_by_name.get("content-encoding", "identity").strip().lower()
    raw_len = headers_by_name.get("content-length", "").strip()
    is_identity_encoding = encoding in {"", "identity"}
    parsed_len = int(raw_len) if is_identity_encoding and raw_len.isdigit() else None
    observation.observed_rows += max(0, rows_fetched)
    observation.observe_bulk_output(
        headers_by_name.get("etag"),
        parsed_len,
        resource_type=resource_type,
        output_url_sha256=stable_bulk_output_url_sha256(output_url),
    )


def apply_run_update_check_metrics(
    metrics_by_key: dict[str, Any],
    ctx_by_key: Mapping[str, Any],
    *,
    source_ids: list[str],
    force_reimport: bool,
    checked_at: str | None = None,
) -> None:
    """Propagate unchanged-skip or completed update-check audit receipts onto run metrics."""
    ctx_inner = ctx_by_key.get("context")
    audit_by_key = ctx_inner.get("audit") if isinstance(ctx_inner, Mapping) else None
    if isinstance(audit_by_key, Mapping):
        if SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY in audit_by_key:
            metrics_by_key[SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY] = audit_by_key[
                SOURCE_ACQUISITION_UNCHANGED_METRIC_KEY
            ]
        if SOURCE_UPDATE_CHECK_METRIC_KEY in audit_by_key:
            metrics_by_key[SOURCE_UPDATE_CHECK_METRIC_KEY] = audit_by_key[SOURCE_UPDATE_CHECK_METRIC_KEY]
            return
    if not source_ids:
        return
    metrics_by_key[SOURCE_UPDATE_CHECK_METRIC_KEY] = {
        "version": 1,
        "checked_at": checked_at or utc_now_iso(),
        "outcome": "forced_reimport" if force_reimport else "acquired",
        "source_ids": sorted(set(source_ids)),
        "force_reimport": bool(force_reimport),
    }


_SOURCE_PROBE_COLUMN_SPECS: tuple[tuple[str, str], ...] = (
    ("last_probed_at", "timestamp"),
    ("last_probe_run_id", "varchar(64)"),
    ("last_probe_error", "text"),
    ("updated_at", "timestamp"),
)


async def ensure_source_probe_columns(
    database: Any,
    schema_name: str,
) -> None:
    """Idempotently add missing probe columns to an existing provider_directory_source table."""
    if not is_safe_identifier(schema_name) or not hasattr(database, "all"):
        return
    column_records = await database.all(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = :schema_name AND table_name = 'provider_directory_source'",
        schema_name=schema_name,
    )
    existing_names = {
        str((col_rec._mapping if hasattr(col_rec, "_mapping") else col_rec)["column_name"]).strip()
        for col_rec in (column_records or ())
    }
    if not existing_names:
        return
    missing_clauses = [
        f"ADD COLUMN IF NOT EXISTS {col_name} {col_type}"
        for col_name, col_type in _SOURCE_PROBE_COLUMN_SPECS
        if col_name not in existing_names
    ]
    if not missing_clauses:
        return
    async with database.transaction():
        await database.status("SET LOCAL lock_timeout = '500ms'")
        await database.status(f'ALTER TABLE "{schema_name}"."provider_directory_source" ' + ", ".join(missing_clauses))


async def record_source_update_check_timestamp(
    database: Any,
    schema_name: str,
    source_ids: list[str] | tuple[str, ...],
    *,
    run_id: str | None,
    checked_at: dt.datetime | None = None,
) -> None:
    """Persist last_probed_at on provider_directory_source without blocking readers."""
    cleaned_ids = sorted({str(sid).strip() for sid in source_ids if str(sid or "").strip()})
    if not cleaned_ids or not is_safe_identifier(schema_name):
        return
    naive_utc = (checked_at or dt.datetime.now(dt.UTC)).astimezone(dt.UTC).replace(tzinfo=None)
    try:
        await ensure_source_probe_columns(database, schema_name)
        async with database.transaction():
            await database.status("SET LOCAL lock_timeout = '500ms'")
            await database.status(
                f'UPDATE "{schema_name}"."provider_directory_source" '
                "SET last_probed_at = :checked_at, "
                "last_probe_run_id = COALESCE(:run_id, last_probe_run_id), "
                "last_probe_error = NULL, "
                "updated_at = now() "
                "WHERE source_id = ANY(CAST(:source_ids AS varchar[]))",
                checked_at=naive_utc,
                run_id=run_id,
                source_ids=cleaned_ids,
            )
    except Exception:
        # Mock test harnesses or read-only fixtures without provider_directory_source must not fail acquisition.
        return


async def _sync_optional_source_boolean_flag(
    database: Any,
    schema_name: str,
    source_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    *,
    column_name: str,
) -> None:
    """Persist an optional boolean column on provider_directory_source when the column exists."""
    ids_by_flag: dict[bool, list[str]] = {False: [], True: []}
    for source_by_field in source_rows or ():
        if column_name not in source_by_field:
            continue
        source_id = str(source_by_field.get("source_id") or "").strip()
        if source_id:
            ids_by_flag[bool(source_by_field[column_name])].append(source_id)
    if not (ids_by_flag[False] or ids_by_flag[True]) or not is_safe_identifier(schema_name):
        return
    if not (hasattr(database, "all") and hasattr(database, "status") and hasattr(database, "transaction")):
        return
    column_records = await database.all(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = :schema_name AND table_name = 'provider_directory_source' "
        f"AND column_name = '{column_name}'",
        schema_name=schema_name,
    )
    if not column_records:
        return
    async with database.transaction():
        await database.status("SET LOCAL lock_timeout = '500ms'")
        for flag_value, source_ids in ids_by_flag.items():
            if not source_ids:
                continue
            param_name = "eligible" if column_name == "corroboration_eligible" else "flag_value"
            await database.status(
                f'UPDATE "{schema_name}"."provider_directory_source" '
                f"SET {column_name} = :{param_name} "
                "WHERE source_id = ANY(CAST(:source_ids AS varchar[])) "
                f"AND {column_name} IS DISTINCT FROM :{param_name}",
                **{param_name: flag_value, "source_ids": sorted(set(source_ids))},
            )


async def sync_source_corroboration_eligibility(
    database: Any,
    schema_name: str,
    source_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
) -> None:
    """Persist optional corroboration_eligible flags when the column exists on provider_directory_source."""
    await _sync_optional_source_boolean_flag(database, schema_name, source_rows, column_name="corroboration_eligible")


async def sync_source_first_party_operator(
    database: Any,
    schema_name: str,
    source_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
) -> None:
    """Persist optional is_first_party_operator flags when the column exists on provider_directory_source."""
    await _sync_optional_source_boolean_flag(database, schema_name, source_rows, column_name="is_first_party_operator")


async def sync_provider_directory_source_flags(
    database: Any,
    schema_name: str,
    source_rows: list[dict[str, Any]] | tuple[dict[str, Any], ...],
) -> None:
    """Persist all optional boolean flags on provider_directory_source when their columns exist."""
    await sync_source_corroboration_eligibility(database, schema_name, source_rows)
    await sync_source_first_party_operator(database, schema_name, source_rows)


def is_safe_identifier(name: str) -> bool:
    """Verify a safe PostgreSQL identifier."""
    return bool(name) and len(name) <= 63 and name.replace("_", "").isalnum() and not name[0].isdigit()
