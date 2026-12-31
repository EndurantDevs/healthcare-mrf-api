# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Decomposed MRF source discovery core modules and resolvers."""

from __future__ import annotations

from process.discovery.compat import discovery_attr as discovery_attr
from process.discovery.compat import discovery_override as discovery_override
from process.discovery.file_probing import _file_probe_observation as _file_probe_observation
from process.discovery.file_probing import _file_probe_target_host as _file_probe_target_host
from process.discovery.file_probing import _file_probe_update_values as _file_probe_update_values
from process.discovery.file_probing import _file_probe_worker as _file_probe_worker
from process.discovery.file_probing import _file_probe_writer as _file_probe_writer
from process.discovery.file_probing import _FileProbeExecutionContext as _FileProbeExecutionContext
from process.discovery.file_probing import _flush_file_probe_rows as _flush_file_probe_rows
from process.discovery.file_probing import (
    _interleave_file_probe_targets_by_host as _interleave_file_probe_targets_by_host,
)
from process.discovery.file_probing import _load_file_probe_targets as _load_file_probe_targets
from process.discovery.file_probing import _probe_mrf_file_heads as _probe_mrf_file_heads
from process.discovery.file_probing import _update_mrf_file_probe_metadata as _update_mrf_file_probe_metadata
from process.discovery.html_links import _HTML_ATTR_MRF_REFERENCE_RE as _HTML_ATTR_MRF_REFERENCE_RE
from process.discovery.html_links import _crawl_targets_from_html_mrf_links as _crawl_targets_from_html_mrf_links
from process.discovery.html_links import _decode_embedded_url_text as _decode_embedded_url_text
from process.discovery.html_links import _delegated_mrf_source_urls_from_html as _delegated_mrf_source_urls_from_html
from process.discovery.html_links import _embedded_http_urls as _embedded_http_urls
from process.discovery.html_links import _embedded_mrf_host_urls as _embedded_mrf_host_urls
from process.discovery.html_links import _hcsc_asomrf_urls_from_html as _hcsc_asomrf_urls_from_html
from process.discovery.html_links import _html_link_candidates as _html_link_candidates
from process.discovery.html_links import _html_mrf_frame_urls as _html_mrf_frame_urls
from process.discovery.html_links import _html_mrf_target_identity as _html_mrf_target_identity
from process.discovery.html_links import _is_extensionless_html_mrf_body_text as _is_extensionless_html_mrf_body_text
from process.discovery.html_links import _is_extensionless_html_mrf_toc as _is_extensionless_html_mrf_toc
from process.discovery.html_links import _is_html_json_mrf_toc as _is_html_json_mrf_toc
from process.discovery.html_links import _is_html_label_fileish as _is_html_label_fileish
from process.discovery.html_links import _is_html_label_planish as _is_html_label_planish
from process.discovery.html_links import _is_html_mrf_body_reference as _is_html_mrf_body_reference
from process.discovery.html_links import _is_html_mrf_toc_url as _is_html_mrf_toc_url
from process.discovery.html_links import _MidlandsChoiceMrfParser as _MidlandsChoiceMrfParser
from process.discovery.html_links import _mrf_file_type_from_html_link_context as _mrf_file_type_from_html_link_context
from process.discovery.html_links import _mrf_type_from_html_link_context as _mrf_type_from_html_link_context
from process.discovery.html_links import _MRFHtmlLinkParser as _MRFHtmlLinkParser
from process.discovery.html_links import _parse_html_mrf_links as _parse_html_mrf_links
from process.discovery.html_links import _parse_midlandschoice_mrf_rows as _parse_midlandschoice_mrf_rows
from process.discovery.html_links import _parsed_html_mrf_link as _parsed_html_mrf_link
from process.discovery.html_links import _point32_directory_urls_from_html as _point32_directory_urls_from_html
from process.discovery.html_links import _resolve_midlandschoice_mrf as _resolve_midlandschoice_mrf
from process.discovery.models import _BENEFIT_LINE_ALIASES as _BENEFIT_LINE_ALIASES
from process.discovery.models import _MONTH_NAME_TO_NUMBER as _MONTH_NAME_TO_NUMBER
from process.discovery.models import _SOURCE_TIER_ALIASES as _SOURCE_TIER_ALIASES
from process.discovery.models import CRAWL_ROW_WRITE_TIMEOUT_SECONDS as CRAWL_ROW_WRITE_TIMEOUT_SECONDS
from process.discovery.models import DEFAULT_CONCURRENCY as DEFAULT_CONCURRENCY
from process.discovery.models import DEFAULT_FILE_PROBE_TYPES as DEFAULT_FILE_PROBE_TYPES
from process.discovery.models import (
    DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS as DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS,
)
from process.discovery.models import DISCOVERY_CATALOG_EXPORT_VERSION as DISCOVERY_CATALOG_EXPORT_VERSION
from process.discovery.models import HTTP_READ_TIMEOUT as HTTP_READ_TIMEOUT
from process.discovery.models import HTTP_TOTAL_TIMEOUT as HTTP_TOTAL_TIMEOUT
from process.discovery.models import LEGAL_ENTITY_QUERY_STOPWORDS as LEGAL_ENTITY_QUERY_STOPWORDS
from process.discovery.models import MAX_TOC_BYTES_DEFAULT as MAX_TOC_BYTES_DEFAULT
from process.discovery.models import NON_IMPORTABLE_SOURCE_STATUSES as NON_IMPORTABLE_SOURCE_STATUSES
from process.discovery.models import SOURCE_QUERY_EXPANSION_PLATFORM_RANK as SOURCE_QUERY_EXPANSION_PLATFORM_RANK
from process.discovery.models import (
    TARGETED_SOURCE_QUERY_EXPANSION_PLATFORMS as TARGETED_SOURCE_QUERY_EXPANSION_PLATFORMS,
)
from process.discovery.models import TOC_LEVEL_QUERY_EXPANSION_RESOLVERS as TOC_LEVEL_QUERY_EXPANSION_RESOLVERS
from process.discovery.models import TOC_TARGET_TIMEOUT_SECONDS as TOC_TARGET_TIMEOUT_SECONDS
from process.discovery.models import USER_AGENT as USER_AGENT
from process.discovery.models import WRITE_BATCH_SIZE as WRITE_BATCH_SIZE
from process.discovery.models import CrawlTarget as CrawlTarget
from process.discovery.models import DiscoveryResult as DiscoveryResult
from process.discovery.models import PrivateQueryContext as PrivateQueryContext
from process.discovery.models import SourceCandidate as SourceCandidate
from process.discovery.models import _add_months as _add_months
from process.discovery.models import _as_int as _as_int
from process.discovery.models import _benefit_line_values as _benefit_line_values
from process.discovery.models import _canonical_or_none as _canonical_or_none
from process.discovery.models import _clean_text as _clean_text
from process.discovery.models import _dedupe_crawl_targets_by_url as _dedupe_crawl_targets_by_url
from process.discovery.models import _domain as _domain
from process.discovery.models import _first_http_url as _first_http_url
from process.discovery.models import _http_urls as _http_urls
from process.discovery.models import _id as _id
from process.discovery.models import _is_placeholder_source_url as _is_placeholder_source_url
from process.discovery.models import _metadata_plan_info as _metadata_plan_info
from process.discovery.models import _mrf_file_plan_label as _mrf_file_plan_label
from process.discovery.models import _normalize_benefit_lines as _normalize_benefit_lines
from process.discovery.models import _normalize_source_tier as _normalize_source_tier
from process.discovery.models import _parse_size_bytes as _parse_size_bytes
from process.discovery.models import _plan_info_from_label as _plan_info_from_label
from process.discovery.models import _slug as _slug
from process.discovery.models import _slug_label as _slug_label
from process.discovery.models import _source_target_payer_query as _source_target_payer_query
from process.discovery.models import _strip_html_tags as _strip_html_tags
from process.discovery.models import _truncate_text as _truncate_text
from process.discovery.models import _url_origin as _url_origin
from process.discovery.models import _utc_now as _utc_now
from process.discovery.platform_classifier import _container_format as _container_format
from process.discovery.platform_classifier import _is_cmstic_keyed_toc_url as _is_cmstic_keyed_toc_url
from process.discovery.platform_classifier import _is_direct_mrf_body_url as _is_direct_mrf_body_url
from process.discovery.platform_classifier import _is_direct_toc_url as _is_direct_toc_url
from process.discovery.platform_classifier import _is_explicit_tic_index_reference as _is_explicit_tic_index_reference
from process.discovery.platform_classifier import _is_non_tic_mrf_reference as _is_non_tic_mrf_reference
from process.discovery.platform_classifier import _is_non_tic_plan_reference as _is_non_tic_plan_reference
from process.discovery.platform_classifier import _is_static_non_tic_reference as _is_static_non_tic_reference
from process.discovery.platform_classifier import (
    _is_tic_table_of_contents_reference as _is_tic_table_of_contents_reference,
)
from process.discovery.platform_classifier import _mrf_body_file_type_from_text as _mrf_body_file_type_from_text
from process.discovery.platform_classifier import _mrf_file_type_from_html_section as _mrf_file_type_from_html_section
from process.discovery.platform_classifier import _mrf_file_type_from_text as _mrf_file_type_from_text
from process.discovery.platform_classifier import _query_mrf_file_name as _query_mrf_file_name
from process.discovery.platform_classifier import classify_hosting_platform as classify_hosting_platform
from process.discovery.target_filtering import (
    _LEGACY_SOURCE_QUERY_CONTEXT_KEYS as _LEGACY_SOURCE_QUERY_CONTEXT_KEYS,
)
from process.discovery.target_filtering import (
    _candidate_source_query_expansion_rank as _candidate_source_query_expansion_rank,
)
from process.discovery.target_filtering import _candidate_with_target_payer_query as _candidate_with_target_payer_query
from process.discovery.target_filtering import _discovery_run_mode as _discovery_run_mode
from process.discovery.target_filtering import _has_candidate_catalog_source as _has_candidate_catalog_source
from process.discovery.target_filtering import _is_candidate_importable_source as _is_candidate_importable_source
from process.discovery.target_filtering import (
    _is_candidate_query_expansion_supported as _is_candidate_query_expansion_supported,
)
from process.discovery.target_filtering import _is_candidate_search_name_match as _is_candidate_search_name_match
from process.discovery.target_filtering import _is_search_value_query_match as _is_search_value_query_match
from process.discovery.target_filtering import _is_source_row_importable as _is_source_row_importable
from process.discovery.target_filtering import _query_match_tokens as _query_match_tokens
from process.discovery.target_filtering import _query_token_variants as _query_token_variants
from process.discovery.target_filtering import _query_tokens as _query_tokens
from process.discovery.target_filtering import _rank_query_expansion_candidates as _rank_query_expansion_candidates
from process.discovery.target_filtering import _search_match_text as _search_match_text
from process.discovery.target_filtering import _source_private_context_values as _source_private_context_values
from process.discovery.target_filtering import _source_query_context_metadata as _source_query_context_metadata
from process.discovery.target_filtering import _source_query_context_text as _source_query_context_text
from process.discovery.target_filtering import _source_query_context_value as _source_query_context_value
from process.discovery.target_filtering import _source_row_source_tier as _source_row_source_tier
from process.discovery.toc_inspection import _consume_bounded_crawl_targets as _consume_bounded_crawl_targets
from process.discovery.toc_inspection import _consume_completed_crawl_tasks as _consume_completed_crawl_tasks
from process.discovery.toc_inspection import _crawl_one_toc_target as _crawl_one_toc_target
from process.discovery.toc_inspection import _crawl_target_rows as _crawl_target_rows
from process.discovery.toc_inspection import _crawl_toc_metadata as _crawl_toc_metadata
from process.discovery.toc_inspection import _crawl_toc_target_with_limits as _crawl_toc_target_with_limits
from process.discovery.toc_inspection import _CrawlExecutionContext as _CrawlExecutionContext
from process.discovery.toc_inspection import _persist_incomplete_toc as _persist_incomplete_toc
from process.discovery.toc_inspection import _resolve_toc_crawl_targets as _resolve_toc_crawl_targets
from process.discovery.toc_inspection import _TocCrawlAccumulator as _TocCrawlAccumulator

__all__ = [
    "discovery_attr",
    "discovery_override",
    "MAX_TOC_BYTES_DEFAULT",
    "DEFAULT_CONCURRENCY",
    "WRITE_BATCH_SIZE",
    "HTTP_TOTAL_TIMEOUT",
    "HTTP_READ_TIMEOUT",
    "DEFAULT_FILE_PROBE_TYPES",
    "DISCOVERY_CATALOG_EXPORT_VERSION",
    "USER_AGENT",
    "TOC_TARGET_TIMEOUT_SECONDS",
    "CRAWL_ROW_WRITE_TIMEOUT_SECONDS",
    "DEFAULT_SOURCE_QUERY_EXPANSION_PLATFORMS",
    "TARGETED_SOURCE_QUERY_EXPANSION_PLATFORMS",
    "TOC_LEVEL_QUERY_EXPANSION_RESOLVERS",
    "SOURCE_QUERY_EXPANSION_PLATFORM_RANK",
    "NON_IMPORTABLE_SOURCE_STATUSES",
    "LEGAL_ENTITY_QUERY_STOPWORDS",
    "_MONTH_NAME_TO_NUMBER",
    "_SOURCE_TIER_ALIASES",
    "_BENEFIT_LINE_ALIASES",
    "SourceCandidate",
    "PrivateQueryContext",
    "DiscoveryResult",
    "CrawlTarget",
    "_utc_now",
    "_id",
    "_clean_text",
    "_slug",
    "_slug_label",
    "_mrf_file_plan_label",
    "_http_urls",
    "_first_http_url",
    "_is_placeholder_source_url",
    "_domain",
    "_url_origin",
    "_as_int",
    "_truncate_text",
    "_parse_size_bytes",
    "_canonical_or_none",
    "_strip_html_tags",
    "_normalize_source_tier",
    "_normalize_benefit_lines",
    "_benefit_line_values",
    "_add_months",
    "_dedupe_crawl_targets_by_url",
    "_source_target_payer_query",
    "_plan_info_from_label",
    "_metadata_plan_info",
    "_query_mrf_file_name",
    "_container_format",
    "_mrf_file_type_from_text",
    "_is_static_non_tic_reference",
    "_is_explicit_tic_index_reference",
    "_is_tic_table_of_contents_reference",
    "_is_non_tic_plan_reference",
    "_is_non_tic_mrf_reference",
    "_is_direct_mrf_body_url",
    "_is_direct_toc_url",
    "_mrf_body_file_type_from_text",
    "_mrf_file_type_from_html_section",
    "_is_cmstic_keyed_toc_url",
    "classify_hosting_platform",
    "_is_candidate_search_name_match",
    "_query_tokens",
    "_query_match_tokens",
    "_query_token_variants",
    "_search_match_text",
    "_is_search_value_query_match",
    "_is_candidate_query_expansion_supported",
    "_candidate_source_query_expansion_rank",
    "_rank_query_expansion_candidates",
    "_candidate_with_target_payer_query",
    "_is_candidate_importable_source",
    "_source_row_source_tier",
    "_is_source_row_importable",
    "_has_candidate_catalog_source",
    "_discovery_run_mode",
    "_file_probe_target_host",
    "_interleave_file_probe_targets_by_host",
    "_load_file_probe_targets",
    "_file_probe_observation",
    "_file_probe_update_values",
    "_update_mrf_file_probe_metadata",
    "_FileProbeExecutionContext",
    "_file_probe_worker",
    "_flush_file_probe_rows",
    "_file_probe_writer",
    "_probe_mrf_file_heads",
    "_CrawlExecutionContext",
    "_crawl_target_rows",
    "_persist_incomplete_toc",
    "_crawl_one_toc_target",
    "_resolve_toc_crawl_targets",
    "_crawl_toc_target_with_limits",
    "_TocCrawlAccumulator",
    "_consume_completed_crawl_tasks",
    "_consume_bounded_crawl_targets",
    "_crawl_toc_metadata",
    "_HTML_ATTR_MRF_REFERENCE_RE",
    "_MRFHtmlLinkParser",
    "_html_link_candidates",
    "_MidlandsChoiceMrfParser",
    "_parse_midlandschoice_mrf_rows",
    "_resolve_midlandschoice_mrf",
    "_embedded_http_urls",
    "_decode_embedded_url_text",
    "_is_html_json_mrf_toc",
    "_is_extensionless_html_mrf_toc",
    "_is_html_mrf_toc_url",
    "_is_extensionless_html_mrf_body_text",
    "_is_html_mrf_body_reference",
    "_html_mrf_frame_urls",
    "_is_html_label_fileish",
    "_is_html_label_planish",
    "_mrf_type_from_html_link_context",
    "_mrf_file_type_from_html_link_context",
    "_html_mrf_target_identity",
    "_parsed_html_mrf_link",
    "_parse_html_mrf_links",
    "_crawl_targets_from_html_mrf_links",
    "_embedded_mrf_host_urls",
    "_delegated_mrf_source_urls_from_html",
    "_hcsc_asomrf_urls_from_html",
    "_point32_directory_urls_from_html",
    "_LEGACY_SOURCE_QUERY_CONTEXT_KEYS",
    "_source_query_context_value",
    "_source_query_context_text",
    "_source_private_context_values",
    "_source_query_context_metadata",
]
