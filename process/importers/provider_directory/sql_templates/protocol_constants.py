# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk-export, campaign, receipt, twin-root, and endpoint-dataset status tables."""

from __future__ import annotations

import re

from process.importers.provider_directory.publication.models import ENDPOINT_DATASET_PUBLISHED
from process.importers.provider_directory.sql_templates.schema_constants import SEMANTIC_PROJECTION_AS_OF_METADATA_KEY
from process.provider_directory_fhir_census_contract import (
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
)
from process.provider_directory_fhir_root_policy import REVIEWED_ROOT_POLICY_METADATA_KEY
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY
from process.provider_directory_resource_hash import RESOURCE_HASH_CONTRACT_METADATA_KEY
from process.provider_directory_source_summary import SOURCE_SUMMARY_METADATA_KEY
from process.uhc_final_publication_contract import PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY

__all__ = (
    "ARTIFACT_SOURCE_CONTRACT_METADATA_KEYS",
    "BULK_EXPORT_CAPABILITY_REFRESH_ERRORS",
    "BULK_EXPORT_FENCING_ERRORS",
    "ENDPOINT_DATASET_ACQUISITION_ABANDONED",
    "ENDPOINT_DATASET_ACQUISITION_RETIRED",
    "ENDPOINT_DATASET_SUPERSEDED",
    "ENDPOINT_DATASET_VALIDATED",
    "ENDPOINT_DATASET_VERIFICATION_BASELINE",
    "ENDPOINT_DATASET_VERIFICATION_MISMATCH",
    "IMMUTABLE_ENDPOINT_DATASET_STATUSES",
    "LAST_UPDATED_PARTITION_METADATA_KEY",
    "MOLINA_QUOTA_DURATION_PATTERN",
    "REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID",
    "SERVER_ISSUED_SUBSET_ACQUISITION_METADATA_KEYS",
    "SERVER_ISSUED_SUBSET_ARTIFACT_METADATA_KEYS",
    "TWIN_ROOT_ACQUISITION_METADATA_KEYS",
    "_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS",
)

MOLINA_QUOTA_DURATION_PATTERN = re.compile(
    r"\breplenished\s+in\s+(\d{1,3}):(\d{2}):(\d{2})\b",
    re.IGNORECASE,
)
LAST_UPDATED_PARTITION_METADATA_KEY = "provider_directory_last_updated_partition_acquisition"
BULK_EXPORT_FENCING_ERRORS = frozenset(
    {
        "bulk_export_checkpoint_worker_guard_lost",
        "bulk_export_checkpoint_ownership_lost",
        "bulk_export_output_ownership_lost",
    }
)
BULK_EXPORT_CAPABILITY_REFRESH_ERRORS = frozenset(
    {
        "bulk_export_output_http_403",
        "bulk_export_output_http_404",
        "bulk_export_output_http_410",
        "bulk_export_output_url_expired",
    }
)
ENDPOINT_DATASET_ACQUISITION_ABANDONED = "acquisition_abandoned"
ENDPOINT_DATASET_ACQUISITION_RETIRED = "acquisition_retired"
ENDPOINT_DATASET_VALIDATED = "validated"
ENDPOINT_DATASET_SUPERSEDED = "superseded"
ENDPOINT_DATASET_VERIFICATION_BASELINE = "verification_baseline"
ENDPOINT_DATASET_VERIFICATION_MISMATCH = "verification_mismatch"
REVIEWED_PROVIDER_DIRECTORY_CAMPAIGN_BY_SEED_ID = {
    "cms-sma-iowa-reviewed-candidate": "provider-directory-iowa-2026-07-19-v1",
    "cms-sma-pennsylvania-reviewed-candidate": ("provider-directory-pennsylvania-2026-07-19-v1"),
    "san-bernardino-county-dbh-reviewed-candidate": ("provider-directory-san-bernardino-2026-07-19-v1"),
    "san-mateo-county-bhrs-reviewed-candidate": ("provider-directory-san-mateo-2026-07-19-v1"),
    "simpra-advantage-reviewed-candidate": ("provider-directory-simpra-2026-07-19-v1"),
}
_ARTIFACT_SELECTION_RECEIPT_METADATA_KEYS = (
    "source_ids",
    "selected_resources",
    "expected_resources",
    RESOURCE_HASH_CONTRACT_METADATA_KEY,
    SEMANTIC_PROJECTION_AS_OF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_RESOURCE_SCOPE_METADATA_KEY,
    PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY,
    SOURCE_SUMMARY_METADATA_KEY,
    "verification_campaign_id",
    "verification_source_scope_hash",
    REVIEWED_ROOT_POLICY_METADATA_KEY,
    "source_id",
    "dataset_id",
    "endpoint_id",
    "acquisition_root_run_id",
    "source_authority_id",
    "cohort_complete",
    "endpoint_collection_complete",
    "endpoint_complete",
    "admission_id",
    "admission_contract_id",
    "publication_acquisition_id",
    "attempt_id",
    "comparison_acquisition_id",
    "acquisition_operation_key",
    "retry_exhausted_count",
    "request_failure_coverage",
    "baseline_acquisition_id",
    "baseline_run_id",
    "operation_key",
    "publication_contract_id",
    "publication_kind",
    "rooted_graph_complete",
    "resource_counts",
    "root_variant",
    "root_source_id",
    "root_endpoint_id",
    "acquisition_source_id",
    "acquisition_endpoint_id",
    "practitioner_origin_source_id",
    "practitioner_origin_endpoint_id",
)
TWIN_ROOT_ACQUISITION_METADATA_KEYS = (
    "provider_directory_supported_resources",
    "provider_directory_fully_enumerable_resources",
    "provider_directory_expected_nonempty_resources",
    "provider_directory_resource_page_count_caps",
    "provider_directory_page_count_caps",
    "provider_directory_resource_page_count_cap",
    LAST_UPDATED_PARTITION_METADATA_KEY,
    "provider_directory_acquisition_enabled",
    "provider_directory_coverage_mode",
)
SERVER_ISSUED_SUBSET_ACQUISITION_METADATA_KEYS = (
    "provider_directory_manual_only",
    "provider_directory_server_issued_subset_resources",
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
)
ARTIFACT_SOURCE_CONTRACT_METADATA_KEYS = (
    "provider_directory_supported_resources",
    "provider_directory_fully_enumerable_resources",
    "provider_directory_resource_page_count_caps",
    LAST_UPDATED_PARTITION_METADATA_KEY,
    "provider_directory_acquisition_enabled",
    "provider_directory_coverage_mode",
)
SERVER_ISSUED_SUBSET_ARTIFACT_METADATA_KEYS = (
    "provider_directory_manual_only",
    "provider_directory_server_issued_subset_resources",
    CURRENT_VERSION_CENSUS_METADATA_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_CONTRACT_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_PAGE_COUNT_FIELD,
    CURRENT_VERSION_CENSUS_STRATEGY_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_TRAVERSAL_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_CANONICALIZATION_VERSION_FIELD,
    CURRENT_VERSION_CENSUS_COMPLETION_SCOPES_FIELD,
    CURRENT_VERSION_CENSUS_CONTINUATION_STRATEGY_FIELD,
    CURRENT_VERSION_CENSUS_START_URLS_FIELD,
)
IMMUTABLE_ENDPOINT_DATASET_STATUSES = (
    ENDPOINT_DATASET_ACQUISITION_ABANDONED,
    ENDPOINT_DATASET_ACQUISITION_RETIRED,
    ENDPOINT_DATASET_VALIDATED,
    ENDPOINT_DATASET_PUBLISHED,
    ENDPOINT_DATASET_SUPERSEDED,
    ENDPOINT_DATASET_VERIFICATION_BASELINE,
    ENDPOINT_DATASET_VERIFICATION_MISMATCH,
)
