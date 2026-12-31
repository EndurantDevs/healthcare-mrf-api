use super::*;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderGraphV4Layout {
    Direct,
    Pattern,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4RelationSummary {
    pub relation: String,
    pub member_object_kind: String,
    pub locator_object_kind: String,
    pub owner_base: u32,
    pub owner_count: u64,
    pub logical_member_count: u64,
    pub vector_member_count: u64,
    pub member_width: u8,
    pub member_page_bytes: u64,
    pub locator_page_bytes: u64,
    pub locator_owner_span: u32,
    pub member_block_count: u64,
    pub locator_block_count: u64,
    pub raw_vector_bytes: u64,
    pub raw_locator_bytes: u64,
    pub encoded_byte_count: u64,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4HeavyBitmapSummary {
    pub relation: String,
    pub object_kind: String,
    pub owner_key: u32,
    pub member_count: u64,
    pub member_base: u32,
    pub member_span: u64,
    pub raw_byte_count: u64,
    pub vector_byte_count: u64,
    pub saved_decode_bytes: u64,
    pub block_count: u64,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4OutputArtifactSummary {
    pub name: String,
    pub path: PathBuf,
    pub byte_count: u64,
    pub sha256: String,
    pub row_count: u64,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct ProviderGraphV4NpiScopeSummary {
    pub format: String,
    pub row_count: u64,
    pub source_owner_count: u64,
    pub input_byte_count: u64,
    pub input_sha256: String,
    pub output_byte_count: u64,
    pub output_sha256: String,
    pub output_path: PathBuf,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4TaxSourceOrdinal {
    pub shard_id: String,
    pub ordinal: u32,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4TaxIdentitySummary {
    pub contract: String,
    pub token_policy_id: String,
    pub token_policy_descriptor_sha256: String,
    pub normalization_contract: String,
    pub hmac_contract: String,
    pub candidate_prefix_contract: String,
    pub authority_contract: String,
    pub source_ordinal_contract: String,
    pub source_ordinal_map: Vec<V4TaxSourceOrdinal>,
    pub source_ordinal_map_digest: String,
    pub source_shard_count: u64,
    pub source_bitmap_bytes: u64,
    pub provider_group_count: u64,
    pub tax_identity_count: u64,
    pub matched_ein_count: u64,
    pub missing_count: u64,
    pub malformed_count: u64,
    pub unsupported_type_count: u64,
    pub content_digest: String,
}

#[derive(Clone, Debug, Default, Serialize, Eq, PartialEq)]
pub struct V4ObserveCounters {
    pub component_count: u64,
    pub group_count: u64,
    pub provider_set_count: u64,
    pub provider_set_audit_npi_count: u64,
    pub npi_count: u64,
    pub set_component_edge_count: u64,
    pub component_group_edge_count: u64,
    pub group_npi_edge_count: u64,
    pub group_component_edge_count: u64,
    pub group_set_incidence_count: u64,
    pub pattern_count: u64,
    pub pattern_set_edge_count: u64,
    pub set_pattern_edge_count: u64,
    pub npi_pattern_edge_count: u64,
    pub multi_component_group_count: u64,
    pub maximum_components_per_group: u64,
    pub maximum_sets_per_group: u64,
    pub maximum_groups_per_set: u64,
    pub maximum_groups_per_npi: u64,
    pub maximum_patterns_per_npi: u64,
    pub npi_patterns_per_npi_p50: u64,
    pub npi_patterns_per_npi_p95: u64,
    pub npi_patterns_per_npi_p99: u64,
    pub maximum_patterns_per_set: u64,
    pub maximum_components_per_set: u64,
    pub pattern_overflow_set_count: u64,
    pub maximum_components_per_pattern_overflow_set: u64,
    pub pattern_component_over_cap_set_count: u64,
    pub pattern_component_over_cap_prefix_covered_set_count: u64,
    pub unsafe_pattern_component_set_count: u64,
    pub npi_prefix_group_unsafe_set_count: u64,
    pub npi_prefix_physical_unsafe_set_count: u64,
    pub npi_prefix_simulated_set_count: u64,
    pub npi_prefix_group_merge_member_visits: u64,
    pub npi_prefix_worst_online_probe_merge_member_visits: u64,
    pub npi_prefix_override_owner_count: u64,
    pub npi_prefix_override_member_count: u64,
    pub npi_prefix_override_raw_bytes: u64,
    pub npi_prefix_override_encoded_bytes: u64,
    pub npi_prefix_groups_to_target_p50: u64,
    pub npi_prefix_groups_to_target_p95: u64,
    pub npi_prefix_groups_to_target_p99: u64,
    pub npi_prefix_groups_to_target_max: u64,
    pub npi_prefix_worst_provider_set_key: Option<u32>,
    pub npi_prefix_worst_groups_to_target: u64,
    pub npi_prefix_worst_provider_set_uses_override: bool,
    pub npi_prefix_worst_uses_component_fallback: bool,
    pub npi_prefix_worst_member_count: u64,
    pub npi_prefix_worst_member_digest: Option<String>,
    pub npi_prefix_worst_source_owner_work: u64,
    pub npi_prefix_worst_source_member_work: u64,
    pub npi_prefix_worst_source_page_work: u64,
    pub npi_prefix_worst_source_byte_work: u64,
    pub npi_prefix_worst_group_npi_member_work: u64,
    pub npi_prefix_worst_group_npi_locator_page_work: u64,
    pub npi_prefix_worst_group_npi_member_page_work: u64,
    pub npi_prefix_worst_group_npi_byte_work: u64,
    pub npi_prefix_worst_group_npi_batch_work: u64,
    pub npi_prefix_worst_online_provider_set_key: Option<u32>,
    pub npi_prefix_worst_online_groups_to_target: u64,
    pub npi_prefix_worst_online_groups_to_target_exact: bool,
    pub npi_prefix_worst_online_uses_component_fallback: bool,
    pub npi_prefix_worst_online_group_work_bound: u64,
    pub npi_prefix_worst_online_member_count: u64,
    pub npi_prefix_worst_online_member_digest: Option<String>,
    pub npi_prefix_worst_online_source_owner_work: u64,
    pub npi_prefix_worst_online_source_member_work: u64,
    pub npi_prefix_worst_online_source_page_work: u64,
    pub npi_prefix_worst_online_source_byte_work: u64,
    pub npi_prefix_worst_online_group_npi_member_work: u64,
    pub npi_prefix_worst_online_group_npi_locator_page_work: u64,
    pub npi_prefix_worst_online_group_npi_member_page_work: u64,
    pub npi_prefix_worst_online_group_npi_byte_work: u64,
    pub npi_prefix_worst_online_group_npi_batch_work: u64,
    pub maximum_online_source_owner_work: u64,
    pub maximum_online_source_member_work: u64,
    pub maximum_online_source_page_work: u64,
    pub maximum_online_source_byte_work: u64,
    pub maximum_online_group_npi_member_work: u64,
    pub maximum_online_group_npi_locator_page_work: u64,
    pub maximum_online_group_npi_member_page_work: u64,
    pub maximum_online_group_npi_byte_work: u64,
    pub maximum_online_group_npi_batch_work: u64,
    pub empty_incidence_group_count: u64,
    pub maximum_groups_per_set_computed: u64,
    pub group_set_expansion_owner_visits: u64,
    pub group_set_expansion_edge_visits: u64,
    pub direct_group_set_emission_owner_visits: u64,
    pub direct_group_set_emission_edge_visits: u64,
    pub set_group_expansion_owner_visits: u64,
    pub set_group_expansion_edge_visits: u64,
    pub single_component_group_fast_path_count: u64,
    pub multi_component_group_union_count: u64,
    pub component_tuple_pattern_cache_owner_count: u64,
    pub component_tuple_pattern_cache_member_count: u64,
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct V4ResourceAdmissionSummary {
    pub formula: String,
    pub input_factor_bytes: u64,
    pub provider_set_key_map_bytes: u64,
    pub factor_edge_count: u64,
    pub factor_owner_count: u64,
    pub tax_identity_merge_bitmap_upper_bound_bytes: u64,
    pub tax_identity_source_ordinal_upper_bound_bytes: u64,
    pub tax_identity_projection_upper_bound_bytes: u64,
    pub base_estimated_model_bytes: u64,
    pub derived_projection_bytes: u64,
    pub tax_identity_projection_bytes: u64,
    pub retained_scratch_high_water_bytes: u64,
    pub bounded_emission_buffer_bytes: u64,
    pub estimated_peak_bytes: u64,
    pub max_estimated_model_bytes: Option<u64>,
    pub max_factor_edges: Option<u64>,
}

#[derive(Debug)]
pub(super) struct ResourceAdmissionTracker {
    pub(super) summary: V4ResourceAdmissionSummary,
    pub(super) tax_identity_projection_reconciled: bool,
}

impl ResourceAdmissionTracker {
    pub(super) fn checked_peak(
        &self,
        derived_projection_bytes: u64,
        retained_scratch_high_water_bytes: u64,
    ) -> ProviderGraphV4Result<u64> {
        self.summary
            .base_estimated_model_bytes
            .checked_add(derived_projection_bytes)
            .and_then(|value| value.checked_add(self.summary.tax_identity_projection_bytes))
            .and_then(|value| value.checked_add(retained_scratch_high_water_bytes))
            .and_then(|value| value.checked_add(self.summary.bounded_emission_buffer_bytes))
            .ok_or(invalid(
                "resource_admission: estimated peak byte count overflows",
            ))
    }

    fn ensure_within_limit(
        &self,
        estimated_peak_bytes: u64,
        label: &str,
    ) -> ProviderGraphV4Result<()> {
        if self
            .summary
            .max_estimated_model_bytes
            .is_some_and(|limit| estimated_peak_bytes > limit)
        {
            return Err(invalid(format!(
                "resource_admission: estimated peak bytes {estimated_peak_bytes} exceeds configured limit {} while {label}",
                self.summary
                    .max_estimated_model_bytes
                    .expect("checked above")
            )));
        }
        Ok(())
    }

    pub(super) fn reserve_projection(
        &mut self,
        label: &str,
        bytes: u64,
    ) -> ProviderGraphV4Result<()> {
        let derived_projection_bytes = self
            .summary
            .derived_projection_bytes
            .checked_add(bytes)
            .ok_or(invalid(
                "resource_admission: derived resident byte count overflows",
            ))?;
        let estimated_peak_bytes = self.checked_peak(
            derived_projection_bytes,
            self.summary.retained_scratch_high_water_bytes,
        )?;
        self.ensure_within_limit(
            estimated_peak_bytes,
            &format!("reserving {label}; derived resident bytes {derived_projection_bytes}"),
        )?;
        self.summary.derived_projection_bytes = derived_projection_bytes;
        self.summary.estimated_peak_bytes = estimated_peak_bytes;
        Ok(())
    }

    pub(super) fn reserve_scratch_members(
        &mut self,
        label: &str,
        members: usize,
    ) -> ProviderGraphV4Result<()> {
        let requested = estimated_u32_capacity_bytes(members)?;
        self.reserve_scratch_bytes(label, requested)
    }

    pub(super) fn reconcile_tax_identity_projection(
        &mut self,
        bytes: u64,
    ) -> ProviderGraphV4Result<()> {
        if self.tax_identity_projection_reconciled {
            return Err(invalid(
                "resource_admission: tax identity projection was reconciled twice",
            ));
        }
        if bytes > self.summary.tax_identity_projection_upper_bound_bytes {
            return Err(invalid(
                "resource_admission: exact tax identity projection exceeds its preflight upper bound",
            ));
        }
        self.summary.tax_identity_projection_bytes = bytes;
        let estimated_peak_bytes = self.checked_peak(
            self.summary.derived_projection_bytes,
            self.summary.retained_scratch_high_water_bytes,
        )?;
        self.ensure_within_limit(
            estimated_peak_bytes,
            &format!("reserving provider tax identity projection; bytes {bytes}"),
        )?;
        self.summary.estimated_peak_bytes = estimated_peak_bytes;
        self.tax_identity_projection_reconciled = true;
        Ok(())
    }

    pub(super) fn reserve_scratch_bytes(
        &mut self,
        label: &str,
        requested: u64,
    ) -> ProviderGraphV4Result<()> {
        if requested <= self.summary.retained_scratch_high_water_bytes {
            return Ok(());
        }
        let estimated_peak_bytes =
            self.checked_peak(self.summary.derived_projection_bytes, requested)?;
        self.ensure_within_limit(
            estimated_peak_bytes,
            &format!("reserving {label}; scratch high-water bytes {requested}"),
        )?;
        self.summary.retained_scratch_high_water_bytes = requested;
        self.summary.estimated_peak_bytes = estimated_peak_bytes;
        Ok(())
    }

    pub(super) fn into_summary(self) -> V4ResourceAdmissionSummary {
        self.summary
    }
}

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
pub struct ProviderGraphV4ConversionSummary {
    pub format: String,
    pub selected_layout: ProviderGraphV4Layout,
    pub member_page_bytes: u64,
    pub locator_page_bytes: u64,
    pub heavy_owner_member_threshold: u64,
    pub heavy_bitmap_minimum_savings_bytes: u64,
    pub pattern_layout_serving_degree_eligible: bool,
    pub pattern_layout_sparse_prefix_eligible: bool,
    pub direct_layout_complete_prefix_eligible: bool,
    pub pattern_sparse_prefix_owner_count: u64,
    pub pattern_sparse_prefix_member_count: u64,
    pub pattern_sparse_prefix_raw_bytes: u64,
    pub pattern_sparse_prefix_projection_encoded_bytes: u64,
    pub max_set_patterns_per_set: u64,
    pub max_set_components_per_fallback_set: u64,
    pub max_online_group_keys_per_set: u64,
    pub max_online_source_owners_per_set: u64,
    pub max_online_source_members_per_set: u64,
    pub max_online_source_pages_per_set: u64,
    pub max_online_source_bytes_per_set: u64,
    pub online_group_npi_batch_size: u64,
    pub max_online_group_npi_members_per_set: u64,
    pub max_online_group_npi_locator_pages_per_set: u64,
    pub max_online_group_npi_member_pages_per_set: u64,
    pub max_online_group_npi_bytes_per_set: u64,
    pub max_online_group_npi_batches_per_set: u64,
    pub provider_expansion_rate_page_rows: u64,
    pub max_online_provider_expansion_rate_rows: u64,
    pub max_online_provider_expansion_provider_sets: u64,
    pub max_online_provider_expansion_graph_batches: u64,
    pub npi_prefix_target: u64,
    pub max_npi_prefix_override_owners: u64,
    pub max_npi_prefix_override_bytes: u64,
    pub max_online_inferred_taxonomy_candidates: u64,
    pub max_online_candidate_pattern_projection_members: u64,
    pub direct_complete_prefix_projection_encoded_bytes: u64,
    pub direct_graph_encoded_bytes: u64,
    pub pattern_graph_encoded_bytes: u64,
    pub direct_mapping_persistence_encoded_bytes: u64,
    pub pattern_mapping_persistence_encoded_bytes: u64,
    pub direct_map_payload_encoded_bytes: u64,
    pub pattern_map_payload_encoded_bytes: u64,
    pub direct_map_coordinate_count: u64,
    pub pattern_map_coordinate_count: u64,
    pub direct_map_pack_count: u64,
    pub pattern_map_pack_count: u64,
    pub direct_map_object_kind_count: u64,
    pub pattern_map_object_kind_count: u64,
    pub direct_complete_encoded_bytes: u64,
    pub pattern_complete_encoded_bytes: u64,
    pub direct_inferred_taxonomy_encoded_bytes: u64,
    pub pattern_inferred_taxonomy_encoded_bytes: u64,
    pub direct_inferred_taxonomy_eligible: bool,
    pub pattern_inferred_taxonomy_eligible: bool,
    pub direct_inferred_taxonomy_rejection_reason: Option<String>,
    pub direct_inferred_taxonomy_rejection_rule_digest: Option<String>,
    pub direct_inferred_taxonomy_rejection_observed_count: Option<u64>,
    pub direct_inferred_taxonomy_rejection_cap: Option<u64>,
    pub pattern_inferred_taxonomy_rejection_reason: Option<String>,
    pub pattern_inferred_taxonomy_rejection_rule_digest: Option<String>,
    pub pattern_inferred_taxonomy_rejection_observed_count: Option<u64>,
    pub pattern_inferred_taxonomy_rejection_cap: Option<u64>,
    pub common_encoded_bytes: u64,
    pub selected_graph_encoded_bytes: u64,
    pub selected_encoded_bytes: u64,
    pub block_copy_path: PathBuf,
    pub reference_manifest_path: PathBuf,
    pub group_copy_path: PathBuf,
    pub component_copy_path: PathBuf,
    pub npi_copy_path: PathBuf,
    pub provider_set_audit_npi_copy_path: PathBuf,
    pub provider_set_npi_prefix_override_copy_path: PathBuf,
    pub provider_tax_identity_copy_path: PathBuf,
    pub provider_group_tax_identity_copy_path: PathBuf,
    pub pattern_copy_path: Option<PathBuf>,
    pub inferred_taxonomy_copy_path: PathBuf,
    pub summary_path: PathBuf,
    pub block_count: u64,
    pub block_copy_bytes: u64,
    pub relation_summaries: Vec<V4RelationSummary>,
    pub heavy_bitmaps: Vec<V4HeavyBitmapSummary>,
    pub output_artifacts: Vec<V4OutputArtifactSummary>,
    pub tax_identity: V4TaxIdentitySummary,
    pub observe: V4ObserveCounters,
    pub resource_admission: V4ResourceAdmissionSummary,
    pub input_byte_count: u64,
    pub input_sha256: String,
}
