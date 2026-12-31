# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Platform-specific MRF discovery resolvers."""

from __future__ import annotations

from process.discovery.resolvers.anthem import AnthemLookupContext as AnthemLookupContext
from process.discovery.resolvers.anthem import _anthem_candidate_matches as _anthem_candidate_matches
from process.discovery.resolvers.anthem import _anthem_employer_match_values as _anthem_employer_match_values
from process.discovery.resolvers.anthem import _anthem_name_matches_for_context as _anthem_name_matches_for_context
from process.discovery.resolvers.anthem import _anthem_s3_bases_from_script as _anthem_s3_bases_from_script
from process.discovery.resolvers.anthem import _anthem_s3_employer_file_type as _anthem_s3_employer_file_type
from process.discovery.resolvers.anthem import _anthem_s3_employer_identity as _anthem_s3_employer_identity
from process.discovery.resolvers.anthem import _anthem_s3_employer_name_queries as _anthem_s3_employer_name_queries
from process.discovery.resolvers.anthem import (
    _anthem_s3_employer_target_metadata as _anthem_s3_employer_target_metadata,
)
from process.discovery.resolvers.anthem import _anthem_s3_employer_targets as _anthem_s3_employer_targets
from process.discovery.resolvers.anthem import _anthem_s3_name_index_key as _anthem_s3_name_index_key
from process.discovery.resolvers.anthem import _anthem_s3_name_index_matches as _anthem_s3_name_index_matches
from process.discovery.resolvers.anthem import (
    _anthem_s3_status_urls_from_script as _anthem_s3_status_urls_from_script,
)
from process.discovery.resolvers.anthem import (
    _anthem_s3_toc_patterns_from_script as _anthem_s3_toc_patterns_from_script,
)
from process.discovery.resolvers.anthem import _anthem_s3_toc_targets as _anthem_s3_toc_targets
from process.discovery.resolvers.anthem import _anthem_status_urls_from_script as _anthem_status_urls_from_script
from process.discovery.resolvers.anthem import _anthem_toc_patterns_from_script as _anthem_toc_patterns_from_script
from process.discovery.resolvers.anthem import _apply_anthem_merged_identity as _apply_anthem_merged_identity
from process.discovery.resolvers.anthem import _fetch_anthem_s3_name_matches as _fetch_anthem_s3_name_matches
from process.discovery.resolvers.anthem import _mark_anthem_name_index_fallback as _mark_anthem_name_index_fallback
from process.discovery.resolvers.anthem import _merge_anthem_employer_matches as _merge_anthem_employer_matches
from process.discovery.resolvers.anthem import _merge_anthem_plan_records as _merge_anthem_plan_records
from process.discovery.resolvers.anthem import _merge_anthem_s3_employer_targets as _merge_anthem_s3_employer_targets
from process.discovery.resolvers.anthem import _merge_anthem_target_metadata as _merge_anthem_target_metadata
from process.discovery.resolvers.anthem import _resolve_anthem_candidate_targets as _resolve_anthem_candidate_targets
from process.discovery.resolvers.anthem import _resolve_anthem_s3_context as _resolve_anthem_s3_context
from process.discovery.resolvers.anthem import _resolve_anthem_s3_context_files as _resolve_anthem_s3_context_files
from process.discovery.resolvers.anthem import _resolve_anthem_s3_employer_files as _resolve_anthem_s3_employer_files
from process.discovery.resolvers.anthem import _resolve_anthem_s3_mrf as _resolve_anthem_s3_mrf
from process.discovery.resolvers.anthem import (
    _resolve_configured_anthem_s3_targets as _resolve_configured_anthem_s3_targets,
)
from process.discovery.resolvers.anthem import _strict_anthem_context_ein as _strict_anthem_context_ein
from process.discovery.resolvers.auxiant_sapphire import _auxiant_anchor_links as _auxiant_anchor_links
from process.discovery.resolvers.auxiant_sapphire import _auxiant_annotated_target as _auxiant_annotated_target
from process.discovery.resolvers.auxiant_sapphire import _auxiant_container_format as _auxiant_container_format
from process.discovery.resolvers.auxiant_sapphire import _auxiant_direct_target as _auxiant_direct_target
from process.discovery.resolvers.auxiant_sapphire import _auxiant_directory_url as _auxiant_directory_url
from process.discovery.resolvers.auxiant_sapphire import _auxiant_display_label as _auxiant_display_label
from process.discovery.resolvers.auxiant_sapphire import _auxiant_download_extension as _auxiant_download_extension
from process.discovery.resolvers.auxiant_sapphire import _auxiant_file_type as _auxiant_file_type
from process.discovery.resolvers.auxiant_sapphire import _auxiant_landing_target as _auxiant_landing_target
from process.discovery.resolvers.auxiant_sapphire import _auxiant_nested_link_targets as _auxiant_nested_link_targets
from process.discovery.resolvers.auxiant_sapphire import _auxiant_network_label as _auxiant_network_label
from process.discovery.resolvers.auxiant_sapphire import _auxiant_network_targets as _auxiant_network_targets
from process.discovery.resolvers.auxiant_sapphire import (
    _collect_sapphire_mapping_toc_links as _collect_sapphire_mapping_toc_links,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _collect_sapphire_query_toc_links as _collect_sapphire_query_toc_links,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _healthgram_network_page_targets as _healthgram_network_page_targets,
)
from process.discovery.resolvers.auxiant_sapphire import _is_auxiant_download_link as _is_auxiant_download_link
from process.discovery.resolvers.auxiant_sapphire import (
    _parse_auxiant_directory_networks as _parse_auxiant_directory_networks,
)
from process.discovery.resolvers.auxiant_sapphire import _parse_auxiant_page_links as _parse_auxiant_page_links
from process.discovery.resolvers.auxiant_sapphire import (
    _parse_healthgram_network_pages as _parse_healthgram_network_pages,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _parse_sapphire_static_query_toc_links as _parse_sapphire_static_query_toc_links,
)
from process.discovery.resolvers.auxiant_sapphire import _parse_sapphire_toc_links as _parse_sapphire_toc_links
from process.discovery.resolvers.auxiant_sapphire import (
    _resolve_auxiant_wordpress_directory as _resolve_auxiant_wordpress_directory,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _resolve_healthgram_network_index as _resolve_healthgram_network_index,
)
from process.discovery.resolvers.auxiant_sapphire import (
    _resolve_sapphire_static_query_toc_links as _resolve_sapphire_static_query_toc_links,
)
from process.discovery.resolvers.auxiant_sapphire import _sapphire_origin_url as _sapphire_origin_url
from process.discovery.resolvers.auxiant_sapphire import _sapphire_page_data_url as _sapphire_page_data_url
from process.discovery.resolvers.auxiant_sapphire import _sapphire_query_probe_targets as _sapphire_query_probe_targets
from process.discovery.resolvers.auxiant_sapphire import _sapphire_query_slug_variants as _sapphire_query_slug_variants
from process.discovery.resolvers.auxiant_sapphire import _sapphire_static_query_hashes as _sapphire_static_query_hashes
from process.discovery.resolvers.auxiant_sapphire import _sapphire_static_query_url as _sapphire_static_query_url
from process.discovery.resolvers.auxiant_sapphire import _sapphire_toc_target as _sapphire_toc_target
from process.discovery.resolvers.auxiant_sapphire import _wordpress_entry_content as _wordpress_entry_content
from process.discovery.resolvers.healthsparq import _healthsparq_direct_metadata_url as _healthsparq_direct_metadata_url
from process.discovery.resolvers.healthsparq import _healthsparq_file_name as _healthsparq_file_name
from process.discovery.resolvers.healthsparq import _healthsparq_file_path as _healthsparq_file_path
from process.discovery.resolvers.healthsparq import _healthsparq_file_row as _healthsparq_file_row
from process.discovery.resolvers.healthsparq import _healthsparq_file_schema as _healthsparq_file_schema
from process.discovery.resolvers.healthsparq import _healthsparq_file_type as _healthsparq_file_type
from process.discovery.resolvers.healthsparq import _healthsparq_file_url as _healthsparq_file_url
from process.discovery.resolvers.healthsparq import _healthsparq_last_updated_on as _healthsparq_last_updated_on
from process.discovery.resolvers.healthsparq import _healthsparq_metadata_files as _healthsparq_metadata_files
from process.discovery.resolvers.healthsparq import (
    _healthsparq_metadata_params_from_url as _healthsparq_metadata_params_from_url,
)
from process.discovery.resolvers.healthsparq import (
    _healthsparq_metadata_targets_or_fallback as _healthsparq_metadata_targets_or_fallback,
)
from process.discovery.resolvers.healthsparq import _healthsparq_plan_info as _healthsparq_plan_info
from process.discovery.resolvers.healthsparq import _healthsparq_plan_row as _healthsparq_plan_row
from process.discovery.resolvers.healthsparq import _healthsparq_plan_value as _healthsparq_plan_value
from process.discovery.resolvers.healthsparq import _healthsparq_public_params as _healthsparq_public_params
from process.discovery.resolvers.healthsparq import _healthsparq_query_plan_label as _healthsparq_query_plan_label
from process.discovery.resolvers.healthsparq import (
    _healthsparq_reporting_entity_name as _healthsparq_reporting_entity_name,
)
from process.discovery.resolvers.healthsparq import (
    _healthsparq_reporting_entity_type as _healthsparq_reporting_entity_type,
)
from process.discovery.resolvers.healthsparq import _healthsparq_reporting_plans as _healthsparq_reporting_plans
from process.discovery.resolvers.healthsparq import _healthsparq_rows_from_metadata as _healthsparq_rows_from_metadata
from process.discovery.resolvers.healthsparq import (
    _healthsparq_service_metadata_url as _healthsparq_service_metadata_url,
)
from process.discovery.resolvers.healthsparq import _healthsparq_service_url as _healthsparq_service_url
from process.discovery.resolvers.healthsparq import _healthsparq_target as _healthsparq_target
from process.discovery.resolvers.healthsparq import (
    _healthsparq_targets_from_metadata as _healthsparq_targets_from_metadata,
)
from process.discovery.resolvers.healthsparq import _healthsparq_tenant as _healthsparq_tenant
from process.discovery.resolvers.healthsparq import _healthsparq_value as _healthsparq_value
from process.discovery.resolvers.healthsparq import _is_healthsparq_file_query_match as _is_healthsparq_file_query_match
from process.discovery.resolvers.healthsparq import _is_plan_info_query_match as _is_plan_info_query_match
from process.discovery.resolvers.healthsparq import _matching_plan_info_query as _matching_plan_info_query
from process.discovery.resolvers.healthsparq import _plan_info_query_values as _plan_info_query_values
from process.discovery.resolvers.healthsparq import _plan_info_search_values as _plan_info_search_values
from process.discovery.resolvers.healthsparq import _query_expanded_plan_info as _query_expanded_plan_info
from process.discovery.resolvers.healthsparq import (
    _resolve_healthsparq_direct_metadata as _resolve_healthsparq_direct_metadata,
)
from process.discovery.resolvers.healthsparq import _resolve_healthsparq_public_mrf as _resolve_healthsparq_public_mrf
from process.discovery.resolvers.kaiser_azure_triples import (
    _azure_mrf_listing_targets_from_xml as _azure_mrf_listing_targets_from_xml,
)
from process.discovery.resolvers.kaiser_azure_triples import _bcbsma_monthly_toc_targets as _bcbsma_monthly_toc_targets
from process.discovery.resolvers.kaiser_azure_triples import (
    _build_monthly_toc_crawl_target as _build_monthly_toc_crawl_target,
)
from process.discovery.resolvers.kaiser_azure_triples import _crawl_target_priority_key as _crawl_target_priority_key
from process.discovery.resolvers.kaiser_azure_triples import _kaiser_inventory_months as _kaiser_inventory_months
from process.discovery.resolvers.kaiser_azure_triples import (
    _kaiser_inventory_target_from_line as _kaiser_inventory_target_from_line,
)
from process.discovery.resolvers.kaiser_azure_triples import (
    _kaiser_inventory_target_metadata as _kaiser_inventory_target_metadata,
)
from process.discovery.resolvers.kaiser_azure_triples import (
    _kaiser_inventory_targets_from_text as _kaiser_inventory_targets_from_text,
)
from process.discovery.resolvers.kaiser_azure_triples import _KaiserInventoryContext as _KaiserInventoryContext
from process.discovery.resolvers.kaiser_azure_triples import (
    _latest_triples_file_entries as _latest_triples_file_entries,
)
from process.discovery.resolvers.kaiser_azure_triples import _monthly_toc_targets as _monthly_toc_targets
from process.discovery.resolvers.kaiser_azure_triples import _resolve_azure_mrf_listing as _resolve_azure_mrf_listing
from process.discovery.resolvers.kaiser_azure_triples import (
    _resolve_kaiser_monthly_inventory as _resolve_kaiser_monthly_inventory,
)
from process.discovery.resolvers.kaiser_azure_triples import _resolve_triples_mtt_api as _resolve_triples_mtt_api
from process.discovery.resolvers.kaiser_azure_triples import _triples_mtt_crawl_target as _triples_mtt_crawl_target
from process.discovery.resolvers.kaiser_azure_triples import (
    _triples_mtt_latest_year_month as _triples_mtt_latest_year_month,
)
from process.discovery.resolvers.kaiser_azure_triples import (
    _triples_mtt_targets_from_payload as _triples_mtt_targets_from_payload,
)
from process.discovery.resolvers.kaiser_azure_triples import _url_with_query_params as _url_with_query_params
from process.discovery.resolvers.meritain_hbb import (
    _annotate_healthcarebluebook_nested_target as _annotate_healthcarebluebook_nested_target,
)
from process.discovery.resolvers.meritain_hbb import (
    _annotate_html_healthcarebluebook_target as _annotate_html_healthcarebluebook_target,
)
from process.discovery.resolvers.meritain_hbb import (
    _healthcarebluebook_direct_target as _healthcarebluebook_direct_target,
)
from process.discovery.resolvers.meritain_hbb import _healthcarebluebook_file_type as _healthcarebluebook_file_type
from process.discovery.resolvers.meritain_hbb import _healthcarebluebook_grid_items as _healthcarebluebook_grid_items
from process.discovery.resolvers.meritain_hbb import _healthcarebluebook_item_values as _healthcarebluebook_item_values
from process.discovery.resolvers.meritain_hbb import (
    _healthcarebluebook_link_items_from_context as _healthcarebluebook_link_items_from_context,
)
from process.discovery.resolvers.meritain_hbb import (
    _healthcarebluebook_nested_targets as _healthcarebluebook_nested_targets,
)
from process.discovery.resolvers.meritain_hbb import (
    _healthcarebluebook_source_format as _healthcarebluebook_source_format,
)
from process.discovery.resolvers.meritain_hbb import _html_enclosing_fragment as _html_enclosing_fragment
from process.discovery.resolvers.meritain_hbb import (
    _html_healthcarebluebook_targets as _html_healthcarebluebook_targets,
)
from process.discovery.resolvers.meritain_hbb import _html_mrf_direct_targets as _html_mrf_direct_targets
from process.discovery.resolvers.meritain_hbb import (
    _is_healthcarebluebook_item_query_match as _is_healthcarebluebook_item_query_match,
)
from process.discovery.resolvers.meritain_hbb import (
    _is_healthcarebluebook_numeric_url_downloadable as _is_healthcarebluebook_numeric_url_downloadable,
)
from process.discovery.resolvers.meritain_hbb import (
    _is_healthcarebluebook_relative_file_url as _is_healthcarebluebook_relative_file_url,
)
from process.discovery.resolvers.meritain_hbb import (
    _meritain_group_id_from_healthsparq_url as _meritain_group_id_from_healthsparq_url,
)
from process.discovery.resolvers.meritain_hbb import (
    _parse_meritain_mrf_search_targets as _parse_meritain_mrf_search_targets,
)
from process.discovery.resolvers.meritain_hbb import _resolve_healthcarebluebook_mrf as _resolve_healthcarebluebook_mrf
from process.discovery.resolvers.meritain_hbb import (
    _resolve_html_mrf_with_healthcarebluebook as _resolve_html_mrf_with_healthcarebluebook,
)
from process.discovery.resolvers.meritain_hbb import _resolve_meritain_mrf_search as _resolve_meritain_mrf_search
from process.discovery.resolvers.mymedicalshopper import (
    _has_mymedicalshopper_employer_query_match as _has_mymedicalshopper_employer_query_match,
)
from process.discovery.resolvers.mymedicalshopper import _MmsEmployerDiscoveryContext as _MmsEmployerDiscoveryContext
from process.discovery.resolvers.mymedicalshopper import _MmsEmployerQuery as _MmsEmployerQuery
from process.discovery.resolvers.mymedicalshopper import _mymedicalshopper_ddp_call as _mymedicalshopper_ddp_call
from process.discovery.resolvers.mymedicalshopper import _mymedicalshopper_ddp_connect as _mymedicalshopper_ddp_connect
from process.discovery.resolvers.mymedicalshopper import _mymedicalshopper_ddp_recv as _mymedicalshopper_ddp_recv
from process.discovery.resolvers.mymedicalshopper import _mymedicalshopper_ddp_send as _mymedicalshopper_ddp_send
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_ddp_subscribe_collect as _mymedicalshopper_ddp_subscribe_collect,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_discovery_context as _mymedicalshopper_employer_discovery_context,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_docs_from_messages as _mymedicalshopper_employer_docs_from_messages,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_query as _mymedicalshopper_employer_query,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_search_pattern as _mymedicalshopper_employer_search_pattern,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_search_selector as _mymedicalshopper_employer_search_selector,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_search_values as _mymedicalshopper_employer_search_values,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_selector as _mymedicalshopper_employer_selector,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_slug_from_url as _mymedicalshopper_employer_slug_from_url,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_employer_target_context as _mymedicalshopper_employer_target_context,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_config_from_messages as _mymedicalshopper_entity_config_from_messages,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_employer_page as _mymedicalshopper_entity_employer_page,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_employer_selectors as _mymedicalshopper_entity_employer_selectors,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_employers as _mymedicalshopper_entity_employers,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_employers_for_context as _mymedicalshopper_entity_employers_for_context,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_employers_for_query as _mymedicalshopper_entity_employers_for_query,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entity_slug_from_url as _mymedicalshopper_entity_slug_from_url,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entry_history as _mymedicalshopper_entry_history,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_entry_plan_value as _mymedicalshopper_entry_plan_value,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_generated_entries as _mymedicalshopper_generated_entries,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_generated_for_employer as _mymedicalshopper_generated_for_employer,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_generated_target as _mymedicalshopper_generated_target,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_group_id_from_employer_slug as _mymedicalshopper_group_id_from_employer_slug,
)
from process.discovery.resolvers.mymedicalshopper import _mymedicalshopper_oid_value as _mymedicalshopper_oid_value
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_query_fallback_max_employers as _mymedicalshopper_query_fallback_max_employers,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_sockjs_messages as _mymedicalshopper_sockjs_messages,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_sockjs_ws_url as _mymedicalshopper_sockjs_ws_url,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_tabular_info_from_messages as _mymedicalshopper_tabular_info_from_messages,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_talon_employers as _mymedicalshopper_talon_employers,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_talon_targets as _mymedicalshopper_talon_targets,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_targets_from_generated as _mymedicalshopper_targets_from_generated,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_tpa_name_from_config as _mymedicalshopper_tpa_name_from_config,
)
from process.discovery.resolvers.mymedicalshopper import (
    _mymedicalshopper_tpa_slug_from_employer_slug as _mymedicalshopper_tpa_slug_from_employer_slug,
)
from process.discovery.resolvers.mymedicalshopper import (
    _resolve_mymedicalshopper_talon_mrf as _resolve_mymedicalshopper_talon_mrf,
)
from process.discovery.resolvers.payercompass import _PAYERCOMPASS_FILE_ID_KEYS as _PAYERCOMPASS_FILE_ID_KEYS
from process.discovery.resolvers.payercompass import _PAYERCOMPASS_FILE_NAME_KEYS as _PAYERCOMPASS_FILE_NAME_KEYS
from process.discovery.resolvers.payercompass import _PAYERCOMPASS_FILE_SIZE_KEYS as _PAYERCOMPASS_FILE_SIZE_KEYS
from process.discovery.resolvers.payercompass import (
    _enrich_payercompass_target_plan_info as _enrich_payercompass_target_plan_info,
)
from process.discovery.resolvers.payercompass import _is_payercompass_index_target as _is_payercompass_index_target
from process.discovery.resolvers.payercompass import _payercompass_add_plan_info as _payercompass_add_plan_info
from process.discovery.resolvers.payercompass import _payercompass_as_list as _payercompass_as_list
from process.discovery.resolvers.payercompass import _payercompass_download_url as _payercompass_download_url
from process.discovery.resolvers.payercompass import _payercompass_file_list_items as _payercompass_file_list_items
from process.discovery.resolvers.payercompass import _payercompass_file_match_keys as _payercompass_file_match_keys
from process.discovery.resolvers.payercompass import (
    _payercompass_file_name_from_value as _payercompass_file_name_from_value,
)
from process.discovery.resolvers.payercompass import _payercompass_file_type as _payercompass_file_type
from process.discovery.resolvers.payercompass import (
    _payercompass_normalized_plan_info as _payercompass_normalized_plan_info,
)
from process.discovery.resolvers.payercompass import _payercompass_plan_index as _payercompass_plan_index
from process.discovery.resolvers.payercompass import (
    _payercompass_plan_info_by_file_key as _payercompass_plan_info_by_file_key,
)
from process.discovery.resolvers.payercompass import _payercompass_plan_key as _payercompass_plan_key
from process.discovery.resolvers.payercompass import _payercompass_target_for_file as _payercompass_target_for_file
from process.discovery.resolvers.payercompass import _payercompass_target_match_keys as _payercompass_target_match_keys
from process.discovery.resolvers.payercompass import (
    _payercompass_targets_from_structure as _payercompass_targets_from_structure,
)
from process.discovery.resolvers.payercompass import _payercompass_value as _payercompass_value
from process.discovery.resolvers.payercompass import _resolve_payercompass_mrf as _resolve_payercompass_mrf
from process.discovery.resolvers.providence_s3_cigna import _fetch_json_with_headers as _fetch_json_with_headers
from process.discovery.resolvers.providence_s3_cigna import (
    _healthez_normalized_outbound_url as _healthez_normalized_outbound_url,
)
from process.discovery.resolvers.providence_s3_cigna import _healthez_outbound_file_type as _healthez_outbound_file_type
from process.discovery.resolvers.providence_s3_cigna import _healthez_plan_label as _healthez_plan_label
from process.discovery.resolvers.providence_s3_cigna import _healthez_targets_from_html as _healthez_targets_from_html
from process.discovery.resolvers.providence_s3_cigna import (
    _healthspace_execute_soap_envelope as _healthspace_execute_soap_envelope,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _healthspace_mrf_target_from_element as _healthspace_mrf_target_from_element,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _healthspace_mrf_targets_from_soap as _healthspace_mrf_targets_from_soap,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _healthspace_session_id_from_html as _healthspace_session_id_from_html,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _providence_group_toc_targets as _providence_group_toc_targets,
)
from process.discovery.resolvers.providence_s3_cigna import _providence_groups_by_id as _providence_groups_by_id
from process.discovery.resolvers.providence_s3_cigna import (
    _providence_toc_targets_from_payload as _providence_toc_targets_from_payload,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _resolve_cigna_static_mrf_lookup as _resolve_cigna_static_mrf_lookup,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _resolve_healthez_benefits_mrf as _resolve_healthez_benefits_mrf,
)
from process.discovery.resolvers.providence_s3_cigna import (
    _resolve_healthspace_machine_readable_files as _resolve_healthspace_machine_readable_files,
)
from process.discovery.resolvers.providence_s3_cigna import _resolve_providence_mrf_api as _resolve_providence_mrf_api
from process.discovery.resolvers.providence_s3_cigna import _resolve_s3_xml_listing as _resolve_s3_xml_listing
from process.discovery.resolvers.providence_s3_cigna import _s3_listing_prefixes as _s3_listing_prefixes
from process.discovery.resolvers.providence_s3_cigna import _s3_listing_targets_from_xml as _s3_listing_targets_from_xml
from process.discovery.resolvers.providence_s3_cigna import _s3_object_target as _s3_object_target
from process.discovery.resolvers.providence_s3_cigna import (
    _s3_xml_listing_targets_from_xml as _s3_xml_listing_targets_from_xml,
)
from process.discovery.resolvers.providence_s3_cigna import _xml_child_text as _xml_child_text
from process.discovery.resolvers.viva_magnacare_asr import _ASR_SEED_CONTEXT_KEYS as _ASR_SEED_CONTEXT_KEYS
from process.discovery.resolvers.viva_magnacare_asr import (
    _VIVA_HEALTH_COMMERCIAL_MRF_FILES as _VIVA_HEALTH_COMMERCIAL_MRF_FILES,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _apply_crawl_context_to_file_rows as _apply_crawl_context_to_file_rows,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _apply_crawl_target_context_to_file_rows as _apply_crawl_target_context_to_file_rows,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _asr_configured_group_numbers as _asr_configured_group_numbers,
)
from process.discovery.resolvers.viva_magnacare_asr import _asr_group_number_from_url as _asr_group_number_from_url
from process.discovery.resolvers.viva_magnacare_asr import (
    _asr_group_numbers_for_source as _asr_group_numbers_for_source,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _asr_group_numbers_from_seed_list as _asr_group_numbers_from_seed_list,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _asr_group_targets_for_source as _asr_group_targets_for_source,
)
from process.discovery.resolvers.viva_magnacare_asr import _asr_seed_context_metadata as _asr_seed_context_metadata
from process.discovery.resolvers.viva_magnacare_asr import (
    _asr_seed_rows_from_seed_list as _asr_seed_rows_from_seed_list,
)
from process.discovery.resolvers.viva_magnacare_asr import _asr_toc_url as _asr_toc_url
from process.discovery.resolvers.viva_magnacare_asr import (
    _collect_viva_health_commercial_targets as _collect_viva_health_commercial_targets,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _collect_viva_health_employer_landing_targets as _collect_viva_health_employer_landing_targets,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _crawl_target_context_metadata as _crawl_target_context_metadata,
)
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_crawl_target as _magnacare_crawl_target
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_download_url as _magnacare_download_url
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_file_type as _magnacare_file_type
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_grouped_results as _magnacare_grouped_results
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_html_attrs as _magnacare_html_attrs
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_result_rows as _magnacare_result_rows
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_results_url as _magnacare_results_url
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_row_plan_info as _magnacare_row_plan_info
from process.discovery.resolvers.viva_magnacare_asr import (
    _magnacare_search_term_variants as _magnacare_search_term_variants,
)
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_search_terms as _magnacare_search_terms
from process.discovery.resolvers.viva_magnacare_asr import _magnacare_target_key as _magnacare_target_key
from process.discovery.resolvers.viva_magnacare_asr import (
    _merge_crawl_target_plan_info as _merge_crawl_target_plan_info,
)
from process.discovery.resolvers.viva_magnacare_asr import _plan_info_match_key as _plan_info_match_key
from process.discovery.resolvers.viva_magnacare_asr import (
    _resolve_asr_health_benefits_mrf as _resolve_asr_health_benefits_mrf,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _resolve_magnacare_transparency_mrf as _resolve_magnacare_transparency_mrf,
)
from process.discovery.resolvers.viva_magnacare_asr import _resolve_viva_health_mrf as _resolve_viva_health_mrf
from process.discovery.resolvers.viva_magnacare_asr import (
    _viva_health_commercial_target as _viva_health_commercial_target,
)
from process.discovery.resolvers.viva_magnacare_asr import (
    _viva_health_employer_landing_target as _viva_health_employer_landing_target,
)
from process.discovery.resolvers.webtpa_cmstic_github import _cmstic_api_url as _cmstic_api_url
from process.discovery.resolvers.webtpa_cmstic_github import (
    _cmstic_brand_candidates_from_url as _cmstic_brand_candidates_from_url,
)
from process.discovery.resolvers.webtpa_cmstic_github import _cmstic_brand_from_url as _cmstic_brand_from_url
from process.discovery.resolvers.webtpa_cmstic_github import (
    _cmstic_keyed_toc_crawl_target as _cmstic_keyed_toc_crawl_target,
)
from process.discovery.resolvers.webtpa_cmstic_github import _cmstic_target_from_payload as _cmstic_target_from_payload
from process.discovery.resolvers.webtpa_cmstic_github import _github_mrf_plan_label as _github_mrf_plan_label
from process.discovery.resolvers.webtpa_cmstic_github import _github_raw_url as _github_raw_url
from process.discovery.resolvers.webtpa_cmstic_github import _github_repo_parts_from_url as _github_repo_parts_from_url
from process.discovery.resolvers.webtpa_cmstic_github import _github_tree_mrf_target as _github_tree_mrf_target
from process.discovery.resolvers.webtpa_cmstic_github import _resolve_cmstic_file_info as _resolve_cmstic_file_info
from process.discovery.resolvers.webtpa_cmstic_github import (
    _resolve_cmstic_keyed_toc_redirect as _resolve_cmstic_keyed_toc_redirect,
)
from process.discovery.resolvers.webtpa_cmstic_github import _resolve_github_repo_mrf as _resolve_github_repo_mrf
from process.discovery.resolvers.webtpa_cmstic_github import _resolve_webtpa_mrf_api as _resolve_webtpa_mrf_api
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_api_base_url as _webtpa_api_base_url
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_endpoint_specs as _webtpa_endpoint_specs
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_file_id as _webtpa_file_id
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_file_location as _webtpa_file_location
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_plan_id as _webtpa_plan_id
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_plan_name as _webtpa_plan_name
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_record_location as _webtpa_record_location
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_record_target as _webtpa_record_target
from process.discovery.resolvers.webtpa_cmstic_github import _webtpa_targets_for_plan as _webtpa_targets_for_plan

__all__ = [
    "_mymedicalshopper_entity_slug_from_url",
    "_mymedicalshopper_employer_slug_from_url",
    "_mymedicalshopper_group_id_from_employer_slug",
    "_mymedicalshopper_tpa_slug_from_employer_slug",
    "_mymedicalshopper_employer_selector",
    "_mymedicalshopper_employer_search_pattern",
    "_mymedicalshopper_employer_search_selector",
    "_mymedicalshopper_entity_employer_selectors",
    "_mymedicalshopper_sockjs_ws_url",
    "_mymedicalshopper_sockjs_messages",
    "_mymedicalshopper_ddp_send",
    "_mymedicalshopper_ddp_recv",
    "_mymedicalshopper_ddp_connect",
    "_mymedicalshopper_ddp_call",
    "_mymedicalshopper_ddp_subscribe_collect",
    "_mymedicalshopper_entity_config_from_messages",
    "_mymedicalshopper_tpa_name_from_config",
    "_mymedicalshopper_oid_value",
    "_mymedicalshopper_tabular_info_from_messages",
    "_mymedicalshopper_employer_docs_from_messages",
    "_mymedicalshopper_employer_search_values",
    "_has_mymedicalshopper_employer_query_match",
    "_mymedicalshopper_query_fallback_max_employers",
    "_MmsEmployerQuery",
    "_MmsEmployerDiscoveryContext",
    "_mymedicalshopper_entity_employer_page",
    "_mymedicalshopper_entity_employers_for_query",
    "_mymedicalshopper_employer_discovery_context",
    "_mymedicalshopper_employer_query",
    "_mymedicalshopper_entity_employers_for_context",
    "_mymedicalshopper_entity_employers",
    "_mymedicalshopper_generated_for_employer",
    "_mymedicalshopper_generated_entries",
    "_mymedicalshopper_entry_plan_value",
    "_mymedicalshopper_entry_history",
    "_mymedicalshopper_employer_target_context",
    "_mymedicalshopper_generated_target",
    "_mymedicalshopper_targets_from_generated",
    "_mymedicalshopper_talon_employers",
    "_mymedicalshopper_talon_targets",
    "_resolve_mymedicalshopper_talon_mrf",
    "_VIVA_HEALTH_COMMERCIAL_MRF_FILES",
    "_viva_health_commercial_target",
    "_collect_viva_health_commercial_targets",
    "_viva_health_employer_landing_target",
    "_collect_viva_health_employer_landing_targets",
    "_resolve_viva_health_mrf",
    "_magnacare_results_url",
    "_magnacare_download_url",
    "_magnacare_html_attrs",
    "_magnacare_file_type",
    "_magnacare_row_plan_info",
    "_magnacare_result_rows",
    "_magnacare_target_key",
    "_magnacare_search_term_variants",
    "_magnacare_search_terms",
    "_magnacare_grouped_results",
    "_magnacare_crawl_target",
    "_resolve_magnacare_transparency_mrf",
    "_asr_group_number_from_url",
    "_crawl_target_context_metadata",
    "_apply_crawl_context_to_file_rows",
    "_apply_crawl_target_context_to_file_rows",
    "_plan_info_match_key",
    "_merge_crawl_target_plan_info",
    "_asr_group_numbers_from_seed_list",
    "_asr_seed_rows_from_seed_list",
    "_ASR_SEED_CONTEXT_KEYS",
    "_asr_seed_context_metadata",
    "_asr_configured_group_numbers",
    "_asr_group_targets_for_source",
    "_asr_group_numbers_for_source",
    "_asr_toc_url",
    "_resolve_asr_health_benefits_mrf",
    "_wordpress_entry_content",
    "_auxiant_directory_url",
    "_auxiant_network_label",
    "_auxiant_anchor_links",
    "_parse_auxiant_directory_networks",
    "_auxiant_download_extension",
    "_auxiant_container_format",
    "_is_auxiant_download_link",
    "_auxiant_file_type",
    "_parse_auxiant_page_links",
    "_auxiant_display_label",
    "_auxiant_direct_target",
    "_auxiant_landing_target",
    "_auxiant_annotated_target",
    "_auxiant_nested_link_targets",
    "_auxiant_network_targets",
    "_resolve_auxiant_wordpress_directory",
    "_sapphire_toc_target",
    "_parse_sapphire_toc_links",
    "_sapphire_origin_url",
    "_sapphire_query_slug_variants",
    "_sapphire_query_probe_targets",
    "_sapphire_page_data_url",
    "_sapphire_static_query_url",
    "_sapphire_static_query_hashes",
    "_collect_sapphire_mapping_toc_links",
    "_collect_sapphire_query_toc_links",
    "_parse_sapphire_static_query_toc_links",
    "_resolve_sapphire_static_query_toc_links",
    "_parse_healthgram_network_pages",
    "_healthgram_network_page_targets",
    "_resolve_healthgram_network_index",
    "_payercompass_file_type",
    "_payercompass_download_url",
    "_PAYERCOMPASS_FILE_ID_KEYS",
    "_PAYERCOMPASS_FILE_NAME_KEYS",
    "_PAYERCOMPASS_FILE_SIZE_KEYS",
    "_payercompass_value",
    "_payercompass_target_for_file",
    "_payercompass_file_list_items",
    "_payercompass_as_list",
    "_payercompass_file_name_from_value",
    "_payercompass_file_match_keys",
    "_payercompass_normalized_plan_info",
    "_payercompass_plan_key",
    "_payercompass_add_plan_info",
    "_payercompass_plan_info_by_file_key",
    "_is_payercompass_index_target",
    "_payercompass_target_match_keys",
    "_payercompass_plan_index",
    "_enrich_payercompass_target_plan_info",
    "_payercompass_targets_from_structure",
    "_resolve_payercompass_mrf",
    "_webtpa_api_base_url",
    "_webtpa_plan_id",
    "_webtpa_plan_name",
    "_webtpa_file_id",
    "_webtpa_record_location",
    "_webtpa_record_target",
    "_webtpa_endpoint_specs",
    "_webtpa_file_location",
    "_webtpa_targets_for_plan",
    "_resolve_webtpa_mrf_api",
    "_cmstic_brand_from_url",
    "_cmstic_brand_candidates_from_url",
    "_cmstic_api_url",
    "_cmstic_keyed_toc_crawl_target",
    "_resolve_cmstic_keyed_toc_redirect",
    "_cmstic_target_from_payload",
    "_resolve_cmstic_file_info",
    "_github_repo_parts_from_url",
    "_github_raw_url",
    "_github_mrf_plan_label",
    "_github_tree_mrf_target",
    "_resolve_github_repo_mrf",
    "_resolve_anthem_s3_context_files",
    "_resolve_anthem_s3_mrf",
    "AnthemLookupContext",
    "_anthem_s3_employer_file_type",
    "_anthem_s3_employer_name_queries",
    "_anthem_s3_name_index_key",
    "_anthem_s3_name_index_matches",
    "_fetch_anthem_s3_name_matches",
    "_anthem_s3_employer_identity",
    "_anthem_s3_employer_target_metadata",
    "_anthem_s3_employer_targets",
    "_resolve_anthem_s3_employer_files",
    "_merge_anthem_plan_records",
    "_merge_anthem_employer_matches",
    "_anthem_employer_match_values",
    "_apply_anthem_merged_identity",
    "_merge_anthem_target_metadata",
    "_merge_anthem_s3_employer_targets",
    "_resolve_configured_anthem_s3_targets",
    "_mark_anthem_name_index_fallback",
    "_strict_anthem_context_ein",
    "_anthem_name_matches_for_context",
    "_anthem_candidate_matches",
    "_resolve_anthem_candidate_targets",
    "_resolve_anthem_s3_context",
    "_anthem_status_urls_from_script",
    "_anthem_s3_status_urls_from_script",
    "_anthem_s3_bases_from_script",
    "_anthem_toc_patterns_from_script",
    "_anthem_s3_toc_patterns_from_script",
    "_anthem_s3_toc_targets",
    "_meritain_group_id_from_healthsparq_url",
    "_parse_meritain_mrf_search_targets",
    "_resolve_meritain_mrf_search",
    "_healthcarebluebook_file_type",
    "_healthcarebluebook_source_format",
    "_html_enclosing_fragment",
    "_healthcarebluebook_link_items_from_context",
    "_healthcarebluebook_grid_items",
    "_is_healthcarebluebook_relative_file_url",
    "_is_healthcarebluebook_numeric_url_downloadable",
    "_is_healthcarebluebook_item_query_match",
    "_annotate_healthcarebluebook_nested_target",
    "_healthcarebluebook_item_values",
    "_healthcarebluebook_direct_target",
    "_healthcarebluebook_nested_targets",
    "_resolve_healthcarebluebook_mrf",
    "_html_mrf_direct_targets",
    "_annotate_html_healthcarebluebook_target",
    "_html_healthcarebluebook_targets",
    "_resolve_html_mrf_with_healthcarebluebook",
    "_bcbsma_monthly_toc_targets",
    "_build_monthly_toc_crawl_target",
    "_monthly_toc_targets",
    "_KaiserInventoryContext",
    "_kaiser_inventory_target_metadata",
    "_kaiser_inventory_target_from_line",
    "_kaiser_inventory_targets_from_text",
    "_kaiser_inventory_months",
    "_resolve_kaiser_monthly_inventory",
    "_azure_mrf_listing_targets_from_xml",
    "_crawl_target_priority_key",
    "_resolve_azure_mrf_listing",
    "_url_with_query_params",
    "_triples_mtt_latest_year_month",
    "_latest_triples_file_entries",
    "_triples_mtt_crawl_target",
    "_triples_mtt_targets_from_payload",
    "_resolve_triples_mtt_api",
    "_healthsparq_file_type",
    "_healthsparq_file_url",
    "_healthsparq_metadata_files",
    "_healthsparq_value",
    "_healthsparq_reporting_plans",
    "_healthsparq_plan_value",
    "_healthsparq_file_name",
    "_healthsparq_file_path",
    "_healthsparq_file_schema",
    "_healthsparq_reporting_entity_name",
    "_healthsparq_reporting_entity_type",
    "_healthsparq_last_updated_on",
    "_healthsparq_plan_row",
    "_healthsparq_file_row",
    "_healthsparq_rows_from_metadata",
    "_healthsparq_public_params",
    "_healthsparq_service_url",
    "_healthsparq_tenant",
    "_healthsparq_direct_metadata_url",
    "_healthsparq_metadata_params_from_url",
    "_healthsparq_target",
    "_healthsparq_query_plan_label",
    "_query_expanded_plan_info",
    "_plan_info_query_values",
    "_plan_info_search_values",
    "_matching_plan_info_query",
    "_is_plan_info_query_match",
    "_healthsparq_plan_info",
    "_is_healthsparq_file_query_match",
    "_healthsparq_targets_from_metadata",
    "_resolve_healthsparq_direct_metadata",
    "_healthsparq_metadata_targets_or_fallback",
    "_healthsparq_service_metadata_url",
    "_resolve_healthsparq_public_mrf",
    "_xml_child_text",
    "_healthspace_session_id_from_html",
    "_healthspace_execute_soap_envelope",
    "_healthspace_mrf_target_from_element",
    "_healthspace_mrf_targets_from_soap",
    "_resolve_healthspace_machine_readable_files",
    "_healthez_outbound_file_type",
    "_healthez_normalized_outbound_url",
    "_healthez_plan_label",
    "_healthez_targets_from_html",
    "_resolve_healthez_benefits_mrf",
    "_s3_listing_prefixes",
    "_s3_object_target",
    "_s3_listing_targets_from_xml",
    "_s3_xml_listing_targets_from_xml",
    "_resolve_s3_xml_listing",
    "_resolve_cigna_static_mrf_lookup",
    "_fetch_json_with_headers",
    "_providence_toc_targets_from_payload",
    "_providence_groups_by_id",
    "_providence_group_toc_targets",
    "_resolve_providence_mrf_api",
]
