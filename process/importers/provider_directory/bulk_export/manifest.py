# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export manifest normalization, transaction-time validation, and retry-after helpers."""

from __future__ import annotations

import datetime
import email.utils
import hashlib
import urllib.parse
from typing import Any

from process.importers.provider_directory.bulk_export.security import (
    _is_durable_bulk_checkpoint_context,
    _is_safe_bulk_https_url,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.pagination import (
    BulkExportCheckpointIdentity,
    BulkExportManifest,
    BulkExportManifestOutput,
)
from process.importers.provider_directory.publication import _identity_hash
from process.provider_directory_fetch_types import PaginationCheckpointContext

__all__ = (
    "_assert_bulk_transaction_time_window",
    "_bulk_export_checkpoint_identity",
    "_bulk_export_manifest_from_payload",
    "_bulk_export_now_utc",
    "_bulk_export_output_urls",
    "_bulk_export_payload_error",
    "_bulk_export_pending_deadline",
    "_bulk_export_retry_after_seconds",
    "_bulk_export_utc_datetime",
    "_bulk_manifest_audit_payload",
    "_bulk_manifest_identity_map",
    "_bulk_manifest_outputs",
    "_is_bulk_export_status_payload",
    "_normalized_bulk_manifest_entries",
    "_normalized_bulk_request_identity",
    "_parsed_bulk_transaction_time",
    "_retry_after_seconds",
    "_should_bulk_export_pre_stream_fallback",
    "_validated_bulk_transaction_time",
)


def _bulk_manifest_audit_payload(payload: dict[str, Any]) -> dict[str, Any]:
    def hashed_entries(field_name: str) -> list[dict[str, str]]:
        """Return URL-free identities for one manifest entry collection."""
        return [
            {
                "type": str(item["type"]),
                "url_hash": monolith_override("hashlib", hashlib).sha256(str(item["url"]).encode("utf-8")).hexdigest(),
            }
            for item in payload.get(field_name, [])
            if isinstance(item, dict) and item.get("type") and item.get("url")
        ]

    request_url = str(payload.get("request") or "")
    return {
        "transactionTime": payload.get("transactionTime"),
        "request_hash": monolith_override("hashlib", hashlib).sha256(request_url.encode("utf-8")).hexdigest(),
        "normalized_request_hash": monolith_override("hashlib", hashlib)
        .sha256(
            monolith_override("_normalized_bulk_request_identity", _normalized_bulk_request_identity)(
                request_url
            ).encode("utf-8")
        )
        .hexdigest(),
        "requiresAccessToken": payload.get("requiresAccessToken"),
        "output": hashed_entries("output"),
        "deleted": hashed_entries("deleted"),
    }


def _normalized_bulk_manifest_entries(
    status_payload: dict[str, Any],
    field_name: str,
    *,
    is_required: bool,
) -> list[dict[str, str]]:
    raw_outputs = status_payload.get(field_name)
    if raw_outputs is None and not is_required:
        return []
    if not isinstance(raw_outputs, list):
        raise ValueError("bulk_export_manifest_invalid_output")
    normalized_outputs: list[dict[str, str]] = []
    for raw_output in raw_outputs:
        if not isinstance(raw_output, dict):
            raise ValueError("bulk_export_manifest_invalid_output")
        output_type = monolith_attr("_clean_text")(raw_output.get("type"))
        output_url = monolith_attr("_clean_text")(raw_output.get("url"))
        if not output_type or not output_url:
            raise ValueError("bulk_export_manifest_invalid_output")
        if not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(output_url):
            raise ValueError("bulk_export_untrusted_output_url")
        normalized_outputs.append({"type": output_type, "url": output_url})
    normalized_outputs.sort(key=lambda output: (output["type"], output["url"]))
    if len({(output["type"], output["url"]) for output in normalized_outputs}) != len(normalized_outputs):
        raise ValueError("bulk_export_manifest_duplicate_output")
    return normalized_outputs


def _normalized_bulk_request_identity(url: str) -> str:
    if not monolith_override("_is_safe_bulk_https_url", _is_safe_bulk_https_url)(url):
        raise ValueError("bulk_export_manifest_invalid_request")
    parsed_url = monolith_override("urllib", urllib).parse.urlsplit(url)
    normalized_query = monolith_override("urllib", urllib).parse.urlencode(
        sorted(monolith_override("urllib", urllib).parse.parse_qsl(parsed_url.query, keep_blank_values=True)),
        doseq=True,
    )
    hostname = (parsed_url.hostname or "").rstrip(".").lower()
    port = parsed_url.port or 443
    netloc = hostname if port == 443 else f"{hostname}:{port}"
    return monolith_override("urllib", urllib).parse.urlunsplit(
        ("https", netloc, parsed_url.path, normalized_query, "")
    )


def _validated_bulk_transaction_time(value: Any) -> str:
    transaction_time = monolith_attr("_clean_text")(value)
    if not transaction_time:
        raise ValueError("bulk_export_manifest_missing_transaction_time")
    try:
        parsed_time = monolith_override("datetime", datetime).datetime.fromisoformat(
            transaction_time.replace("Z", "+00:00")
        )
    except ValueError as exc:
        raise ValueError("bulk_export_manifest_invalid_transaction_time") from exc
    if parsed_time.tzinfo is None:
        raise ValueError("bulk_export_manifest_invalid_transaction_time")
    return transaction_time


def _parsed_bulk_transaction_time(value: Any) -> datetime.datetime:
    transaction_time = monolith_override("_validated_bulk_transaction_time", _validated_bulk_transaction_time)(value)
    return monolith_override("datetime", datetime).datetime.fromisoformat(transaction_time.replace("Z", "+00:00"))


def _assert_bulk_transaction_time_window(
    transaction_time: str,
    *,
    reference_time: datetime.datetime | None = None,
) -> None:
    parsed_time = monolith_override("_parsed_bulk_transaction_time", _parsed_bulk_transaction_time)(
        transaction_time
    ).astimezone(monolith_override("datetime", datetime).UTC)
    observed_time = reference_time or monolith_override("datetime", datetime).datetime.now(
        monolith_override("datetime", datetime).UTC
    )
    if observed_time.tzinfo is None:
        observed_time = observed_time.replace(tzinfo=monolith_override("datetime", datetime).UTC)
    observed_time = observed_time.astimezone(monolith_override("datetime", datetime).UTC)
    max_age_seconds = max(24 * 60 * 60, monolith_attr("BULK_EXPORT_DEFAULT_MAX_AGE_SECONDS"))
    future_skew_seconds = max(0, min(24 * 60 * 60, monolith_attr("BULK_EXPORT_DEFAULT_FUTURE_SKEW_SECONDS")))
    if parsed_time < observed_time - monolith_override("datetime", datetime).timedelta(seconds=max_age_seconds):
        raise ValueError("bulk_export_manifest_transaction_time_stale")
    if parsed_time > observed_time + monolith_override("datetime", datetime).timedelta(seconds=future_skew_seconds):
        raise ValueError("bulk_export_manifest_transaction_time_future")


def _bulk_manifest_identity_map(
    status_payload: dict[str, Any],
    transaction_time: str,
    request_url: str,
    requires_access_token: bool,
    normalized_outputs: list[dict[str, str]],
    normalized_deleted: list[dict[str, str]],
) -> dict[str, Any]:
    return {
        "transactionTime": transaction_time,
        "request": request_url,
        "requiresAccessToken": requires_access_token,
        "output": normalized_outputs,
        "deleted": normalized_deleted,
        "error": (status_payload.get("error") if isinstance(status_payload.get("error"), list) else []),
    }


def _bulk_manifest_outputs(
    selected_outputs: list[dict[str, str]],
    resource_type: str,
) -> tuple[BulkExportManifestOutput, ...]:
    return tuple(
        monolith_override("BulkExportManifestOutput", BulkExportManifestOutput)(
            output_index=output_index,
            resource_type=resource_type,
            url=output_record["url"],
            url_hash=monolith_override("hashlib", hashlib).sha256(output_record["url"].encode("utf-8")).hexdigest(),
            identity_hash=monolith_override("_identity_hash", _identity_hash)(
                {
                    "resource_type": resource_type,
                    "url": output_record["url"],
                }
            ),
        )
        for output_index, output_record in enumerate(selected_outputs)
    )


def _bulk_export_manifest_from_payload(
    status_payload: dict[str, Any] | None,
    resource_type: str,
    *,
    expected_request_url: str | None = None,
) -> BulkExportManifest:
    """Normalize and hash the immutable fields of one ready export manifest."""
    if not monolith_override("_is_bulk_export_status_payload", _is_bulk_export_status_payload)(status_payload):
        raise ValueError("bulk_export_status_non_bulk_payload")
    assert isinstance(status_payload, dict)
    requires_access_token = status_payload.get("requiresAccessToken")
    if not isinstance(requires_access_token, bool):
        raise ValueError("bulk_export_manifest_invalid_requires_access_token")
    transaction_time = monolith_override("_validated_bulk_transaction_time", _validated_bulk_transaction_time)(
        status_payload.get("transactionTime")
    )
    request_url = monolith_attr("_clean_text")(status_payload.get("request"))
    if not request_url:
        raise ValueError("bulk_export_manifest_missing_request")
    request_identity = monolith_override("_normalized_bulk_request_identity", _normalized_bulk_request_identity)(
        request_url
    )
    if expected_request_url and request_identity != monolith_override(
        "_normalized_bulk_request_identity", _normalized_bulk_request_identity
    )(expected_request_url):
        raise ValueError("bulk_export_manifest_request_mismatch")
    normalized_outputs = monolith_override("_normalized_bulk_manifest_entries", _normalized_bulk_manifest_entries)(
        status_payload,
        "output",
        is_required=True,
    )
    normalized_deleted = monolith_override("_normalized_bulk_manifest_entries", _normalized_bulk_manifest_entries)(
        status_payload,
        "deleted",
        is_required=False,
    )
    selected_outputs = [output for output in normalized_outputs if output["type"] == resource_type]
    if not selected_outputs:
        raise ValueError("bulk_export_manifest_missing_resource_output")
    manifest_map = monolith_override("_bulk_manifest_identity_map", _bulk_manifest_identity_map)(
        status_payload,
        transaction_time,
        request_url,
        requires_access_token,
        normalized_outputs,
        normalized_deleted,
    )
    return monolith_override("BulkExportManifest", BulkExportManifest)(
        identity_hash=monolith_override("_identity_hash", _identity_hash)(manifest_map),
        payload=manifest_map,
        requires_access_token=requires_access_token,
        outputs=monolith_override("_bulk_manifest_outputs", _bulk_manifest_outputs)(selected_outputs, resource_type),
    )


def _bulk_export_checkpoint_identity(
    checkpoint_context: PaginationCheckpointContext,
    resource_type: str,
    start_url: str,
) -> BulkExportCheckpointIdentity:
    if not monolith_override("_is_durable_bulk_checkpoint_context", _is_durable_bulk_checkpoint_context)(
        checkpoint_context
    ):
        raise ValueError("bulk_export_checkpoint_context_incomplete")
    start_url_hash = monolith_override("hashlib", hashlib).sha256(start_url.encode("utf-8")).hexdigest()
    identity_map = {
        "canonical_api_base": checkpoint_context.canonical_api_base,
        "resource_type": resource_type,
        "source_scope_hash": checkpoint_context.source_scope_hash,
        "strategy_version": monolith_attr("BULK_EXPORT_CHECKPOINT_STRATEGY_VERSION"),
        "acquisition_root_run_id": checkpoint_context.acquisition_root_run_id,
        "endpoint_id": checkpoint_context.endpoint_id,
        "dataset_id": checkpoint_context.dataset_id,
        "start_url_hash": start_url_hash,
    }
    return monolith_override("BulkExportCheckpointIdentity", BulkExportCheckpointIdentity)(
        checkpoint_id=monolith_override("_identity_hash", _identity_hash)(identity_map),
        canonical_api_base=checkpoint_context.canonical_api_base,
        resource_type=resource_type,
        source_scope_hash=checkpoint_context.source_scope_hash,
        strategy_version=monolith_attr("BULK_EXPORT_CHECKPOINT_STRATEGY_VERSION"),
        acquisition_root_run_id=checkpoint_context.acquisition_root_run_id or "",
        owner_run_id=checkpoint_context.owner_run_id,
        retry_of_run_id=checkpoint_context.retry_of_run_id,
        endpoint_id=checkpoint_context.endpoint_id or "",
        dataset_id=checkpoint_context.dataset_id or "",
        start_url=start_url,
        start_url_hash=start_url_hash,
        lineage_verified=checkpoint_context.lineage_verified,
    )


def _retry_after_seconds(value: str | None) -> int | None:
    text = monolith_attr("_clean_text")(value)
    if not text:
        return None
    try:
        return max(0, min(int(text), 60))
    except ValueError:
        return None


def _bulk_export_now_utc() -> datetime.datetime:
    return monolith_override("datetime", datetime).datetime.now(monolith_override("datetime", datetime).UTC)


def _bulk_export_utc_datetime(value: Any, *, error: str) -> datetime.datetime:
    if isinstance(value, monolith_override("datetime", datetime).datetime):
        parsed_value = value
    else:
        value_text = monolith_attr("_clean_text")(value)
        if not value_text:
            raise ValueError(error)
        try:
            parsed_value = monolith_override("datetime", datetime).datetime.fromisoformat(
                value_text.replace("Z", "+00:00")
            )
        except ValueError as exc:
            raise ValueError(error) from exc
    if parsed_value.tzinfo is None:
        parsed_value = parsed_value.replace(tzinfo=monolith_override("datetime", datetime).UTC)
    return parsed_value.astimezone(monolith_override("datetime", datetime).UTC)


def _bulk_export_pending_deadline(
    accepted_at: Any,
    max_pending_seconds: int,
) -> datetime.datetime:
    accepted_time = monolith_override("_bulk_export_utc_datetime", _bulk_export_utc_datetime)(
        accepted_at,
        error="bulk_export_checkpoint_accepted_at_invalid",
    )
    return accepted_time + monolith_override("datetime", datetime).timedelta(seconds=max(1, int(max_pending_seconds)))


def _bulk_export_retry_after_seconds(
    value: str | None,
    *,
    now_utc: datetime.datetime | None = None,
) -> float | None:
    retry_after = monolith_attr("_clean_text")(value)
    if not retry_after:
        return None
    try:
        delay_seconds = int(retry_after)
    except ValueError:
        delay_seconds = None
    if delay_seconds is not None:
        return float(max(0, delay_seconds))
    try:
        retry_at = monolith_override("email", email).utils.parsedate_to_datetime(retry_after)
    except TypeError, ValueError, OverflowError:
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=monolith_override("datetime", datetime).UTC)
    current_time = now_utc or monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)()
    return max(
        0.0,
        (
            retry_at.astimezone(monolith_override("datetime", datetime).UTC)
            - current_time.astimezone(monolith_override("datetime", datetime).UTC)
        ).total_seconds(),
    )


def _bulk_export_output_urls(payload: dict[str, Any] | None, resource_type: str) -> list[str]:
    if not isinstance(payload, dict):
        return []
    urls: list[str] = []
    for item in payload.get("output") or []:
        if not isinstance(item, dict):
            continue
        if monolith_attr("_clean_text")(item.get("type")) != resource_type:
            continue
        url = monolith_attr("_clean_text")(item.get("url"))
        if url:
            urls.append(url)
    return urls


def _is_bulk_export_status_payload(payload: dict[str, Any] | None) -> bool:
    if not isinstance(payload, dict):
        return False
    return any(key in payload for key in ("transactionTime", "request", "requiresAccessToken", "output", "error"))


def _bulk_export_payload_error(payload: dict[str, Any] | None) -> str | None:
    if not isinstance(payload, dict):
        return "bulk_export_invalid_status_payload"
    errors = payload.get("error")
    if not isinstance(errors, list) or not errors:
        return None
    first_error = next((item for item in errors if isinstance(item, dict)), None)
    if not first_error:
        return "bulk_export_error_output"
    error_type = monolith_attr("_clean_text")(first_error.get("type"))
    response_code = monolith_attr("_clean_text")(first_error.get("responseCode") or first_error.get("response_code"))
    if response_code:
        return f"bulk_export_error_http_{response_code}"
    if error_type:
        return f"bulk_export_error_{error_type}"
    return "bulk_export_error_output"


def _should_bulk_export_pre_stream_fallback(status_code: int | None, error: str | None) -> bool:
    if error:
        return True
    return status_code not in {200, 202}
