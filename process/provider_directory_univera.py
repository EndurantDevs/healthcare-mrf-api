# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Univera Healthcare public FHIR endpoint identity, transport, and reference closure."""

from __future__ import annotations

from typing import Any

from process import provider_directory_excellus as excellus

API_BASE = "https://fhir.univerahealthcare.com/fhir/api"
SOURCE_ID = "pdfhir_be3434632b17deec2c439f44"
ENTRY_ID = "univera"
DOC_URL = "https://news.excellusbcbs.com/developer-info/interoperability-apis"

RESOURCES = excellus.RESOURCES
FETCH_ORDER = excellus.FETCH_ORDER
PAGE_COUNT = excellus.PAGE_COUNT
REQUEST_TIMEOUT_SECONDS = excellus.REQUEST_TIMEOUT_SECONDS
CONCURRENCY_ENV = "HLTHPRT_UNIVERA_CONCURRENCY"
PARTITION_PLAN_KEY = "univera_partition_plan"
PAYER_ORG_IDS = ("10-40-0002", "10-40-0001")
PRIMARY_PAYER_ORG_ID = "10-40-0002"
REFERENCE_REPAIR_ERROR = "univera_reference_repair_incomplete"

PROFILE = excellus.LifetimeEndpointProfile(
    api_base=API_BASE,
    source_id=SOURCE_ID,
    entry_id=ENTRY_ID,
    label="Univera",
    concurrency_env=CONCURRENCY_ENV,
    partition_plan_key=PARTITION_PLAN_KEY,
    payer_org_ids=PAYER_ORG_IDS,
    primary_payer_org_id=PRIMARY_PAYER_ORG_ID,
    diagnostic_key="univera_acquisition",
    error_prefix="univera",
    reference_repair_error=REFERENCE_REPAIR_ERROR,
    exclude_legacy_network_snapshot=False,
)


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match the Univera Healthcare public FHIR endpoint."""
    return excellus.is_source(directory, source_record, profile=PROFILE)


def partition_concurrency() -> int:
    """Return bounded worker concurrency for Univera partitioned scans."""
    return excellus.partition_concurrency(PROFILE)


def request_concurrency(directory: Any, source_records: list[dict[str, Any]]) -> int:
    """Size the verified HTTP connector pool when Univera is in the active source group."""
    return excellus.request_concurrency(directory, source_records, profile=PROFILE)


def is_partition_or_continuation_url(directory: Any, url: str) -> bool:
    """Recognize Univera partition, _id batch, or direct-read URLs eligible for proxy rotation on HTTP 403."""
    return excellus.is_partition_or_continuation_url(directory, url, api_base=API_BASE)


def build_direct_read_url(resource_type: str, resource_id: str) -> str:
    """Build an exact same-origin Univera FHIR read URL for one logical ID."""
    return excellus.build_direct_read_url(resource_type, resource_id, api_base=API_BASE)


def build_id_batch_url(resource_type: str, resource_ids: list[str], *, count: int = PAGE_COUNT) -> str:
    """Build a bounded same-origin Univera _id batch search URL."""
    return excellus.build_id_batch_url(resource_type, resource_ids, count=count, api_base=API_BASE)


async def fetch_gzip_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous Univera FHIR JSON with gzip compression over the active source session."""
    return await excellus.fetch_gzip_json(directory, source_record, url, timeout=timeout)


async def close_references(
    directory: Any,
    source_record: dict[str, Any],
    persist: Any,
    diagnostics_by_type: dict[str, dict[str, Any]],
    count_by_type: dict[str, int],
    *,
    timeout: int,
    run_id: str | None,
) -> None:
    """Verify referential closure across all six Univera A6 collections and repair missing nodes."""
    await excellus.close_references(
        directory,
        source_record,
        persist,
        diagnostics_by_type,
        count_by_type,
        timeout=timeout,
        run_id=run_id,
        profile=PROFILE,
    )
