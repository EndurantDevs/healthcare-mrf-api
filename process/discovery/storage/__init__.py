# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Row builders, observation helpers, and bounded persistence for MRF discovery."""

from __future__ import annotations

from process.discovery.storage.persistence import DISCOVERY_TABLES as DISCOVERY_TABLES
from process.discovery.storage.persistence import WRITE_BATCH_BYTES as WRITE_BATCH_BYTES
from process.discovery.storage.persistence import _ensure_catalog_tables as _ensure_catalog_tables
from process.discovery.storage.persistence import _estimate_crawl_row_write_bytes as _estimate_crawl_row_write_bytes
from process.discovery.storage.persistence import _next_crawl_write_chunk as _next_crawl_write_chunk
from process.discovery.storage.persistence import _push_crawl_row_batches as _push_crawl_row_batches
from process.discovery.storage.persistence import _retag_sources_for_discovery_run as _retag_sources_for_discovery_run
from process.discovery.storage.persistence import _source_url_observation as _source_url_observation
from process.discovery.storage.persistence import _store_observations as _store_observations
from process.discovery.storage.rows import MRF_URL_OBSERVATION_NULLABLE_KEYS as MRF_URL_OBSERVATION_NULLABLE_KEYS
from process.discovery.storage.rows import _candidate_metadata as _candidate_metadata
from process.discovery.storage.rows import _candidate_payer_row as _candidate_payer_row
from process.discovery.storage.rows import _candidate_source_key as _candidate_source_key
from process.discovery.storage.rows import _candidate_source_row as _candidate_source_row
from process.discovery.storage.rows import _candidate_to_rows as _candidate_to_rows
from process.discovery.storage.rows import _crawl_failed_observation as _crawl_failed_observation
from process.discovery.storage.rows import _crawl_ok_observation as _crawl_ok_observation
from process.discovery.storage.rows import _crawl_skipped_observation as _crawl_skipped_observation
from process.discovery.storage.rows import _merge_payer_candidate_row as _merge_payer_candidate_row
from process.discovery.storage.rows import _normalize_url_observation_rows as _normalize_url_observation_rows
from process.discovery.storage.toc_rows import _metadata_text_fields as _metadata_text_fields
from process.discovery.storage.toc_rows import _metadata_text_file_row as _metadata_text_file_row
from process.discovery.storage.toc_rows import _metadata_text_file_type as _metadata_text_file_type
from process.discovery.storage.toc_rows import _metadata_text_plan_row as _metadata_text_plan_row
from process.discovery.storage.toc_rows import _metadata_text_rows_from_content as _metadata_text_rows_from_content
from process.discovery.storage.toc_rows import _plan_rows_from_target_metadata as _plan_rows_from_target_metadata
from process.discovery.storage.toc_rows import _target_fetch_max_bytes as _target_fetch_max_bytes
from process.discovery.storage.toc_rows import _toc_file_row as _toc_file_row
from process.discovery.storage.toc_rows import _toc_plan_row as _toc_plan_row
from process.discovery.storage.toc_rows import _toc_rows_from_content as _toc_rows_from_content
from process.discovery.storage.toc_rows import _toc_target_file_row as _toc_target_file_row
from process.discovery.storage.toc_rows import _toc_target_plan_fields as _toc_target_plan_fields

__all__ = [
    "DISCOVERY_TABLES",
    "WRITE_BATCH_BYTES",
    "MRF_URL_OBSERVATION_NULLABLE_KEYS",
    "_candidate_payer_row",
    "_candidate_source_key",
    "_candidate_source_row",
    "_candidate_metadata",
    "_candidate_to_rows",
    "_merge_payer_candidate_row",
    "_crawl_skipped_observation",
    "_crawl_failed_observation",
    "_crawl_ok_observation",
    "_normalize_url_observation_rows",
    "_toc_plan_row",
    "_toc_file_row",
    "_toc_rows_from_content",
    "_metadata_text_file_type",
    "_metadata_text_fields",
    "_metadata_text_plan_row",
    "_metadata_text_file_row",
    "_metadata_text_rows_from_content",
    "_plan_rows_from_target_metadata",
    "_target_fetch_max_bytes",
    "_toc_target_plan_fields",
    "_toc_target_file_row",
    "_ensure_catalog_tables",
    "_retag_sources_for_discovery_run",
    "_source_url_observation",
    "_store_observations",
    "_estimate_crawl_row_write_bytes",
    "_next_crawl_write_chunk",
    "_push_crawl_row_batches",
]
