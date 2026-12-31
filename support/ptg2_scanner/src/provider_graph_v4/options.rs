use super::*;

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct V4MembershipMetadata {
    pub record_format: String,
    pub sha256: String,
    pub byte_count: u64,
    pub owner_count: u64,
    pub member_count: u64,
    #[serde(default)]
    pub member_global_count: Option<u64>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub source_shard_id: Option<String>,
    #[serde(default)]
    pub shard_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct V4MembershipArtifactDescriptor {
    pub path: PathBuf,
    pub metadata: V4MembershipMetadata,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct V4NpiScopeMetadata {
    pub record_format: String,
    pub sha256: String,
    pub byte_count: u64,
    pub row_count: u64,
    pub provider_npi_group_sha256: String,
    pub provider_npi_group_record_format: String,
    pub provider_npi_group_byte_count: u64,
    pub provider_npi_group_owner_count: u64,
    pub provider_npi_group_member_count: u64,
    pub provider_npi_group_member_global_count: u64,
    pub binding_contract: String,
    pub binding_sha256: String,
    pub shard_binding_contract: String,
    pub shard_binding_sha256: String,
    pub retention_contract: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub source_shard_id: Option<String>,
    #[serde(default)]
    pub shard_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct V4NpiScopeArtifactDescriptor {
    pub path: PathBuf,
    pub metadata: V4NpiScopeMetadata,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct V4TaxIdentityMetadata {
    pub record_format: String,
    pub sha256: String,
    pub byte_count: u64,
    pub row_count: u64,
    pub provider_group_count: u64,
    pub matched_ein_count: u64,
    pub missing_count: u64,
    pub malformed_count: u64,
    pub unsupported_type_count: u64,
    pub version: u16,
    pub record_bytes: u16,
    pub token_policy_id: String,
    pub normalization_contract: String,
    pub hmac_contract: String,
    #[serde(rename = "final")]
    pub final_file: bool,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub source_shard_id: Option<String>,
    #[serde(default)]
    pub shard_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct V4TaxIdentityArtifactDescriptor {
    pub path: PathBuf,
    pub metadata: V4TaxIdentityMetadata,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct V4ProviderGraphShardDescriptor {
    pub shard_id: String,
    pub provider_set_component: V4MembershipArtifactDescriptor,
    pub provider_component_group: V4MembershipArtifactDescriptor,
    pub provider_group_npi: V4MembershipArtifactDescriptor,
    pub provider_npi_group: V4MembershipArtifactDescriptor,
    pub provider_npi_scope: V4NpiScopeArtifactDescriptor,
    pub provider_group_tax_identity: V4TaxIdentityArtifactDescriptor,
}

#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(default)]
pub struct ProviderGraphV4Options {
    pub member_page_bytes: usize,
    pub locator_page_bytes: usize,
    pub heavy_owner_member_threshold: usize,
    pub heavy_bitmap_minimum_savings_bytes: usize,
    pub max_set_patterns_per_set: usize,
    pub max_set_components_per_fallback_set: usize,
    pub max_online_group_keys_per_set: usize,
    pub max_online_source_owners_per_set: usize,
    pub max_online_source_members_per_set: usize,
    pub max_online_source_pages_per_set: usize,
    pub max_online_source_bytes_per_set: u64,
    pub online_group_npi_batch_size: usize,
    pub max_online_group_npi_members_per_set: usize,
    pub max_online_group_npi_locator_pages_per_set: usize,
    pub max_online_group_npi_member_pages_per_set: usize,
    pub max_online_group_npi_bytes_per_set: u64,
    pub max_online_group_npi_batches_per_set: usize,
    pub provider_expansion_rate_page_rows: usize,
    pub max_online_provider_expansion_rate_rows: usize,
    pub max_online_provider_expansion_provider_sets: usize,
    pub max_online_provider_expansion_graph_batches: usize,
    pub npi_prefix_target: usize,
    pub max_npi_prefix_override_owners: usize,
    pub max_npi_prefix_override_bytes: u64,
    pub max_online_inferred_taxonomy_candidates: usize,
    pub max_online_candidate_pattern_projection_members: usize,
    pub max_estimated_model_bytes: Option<u64>,
    pub max_factor_edges: Option<u64>,
}

impl Default for ProviderGraphV4Options {
    fn default() -> Self {
        Self {
            member_page_bytes: DEFAULT_PAGE_BYTES,
            locator_page_bytes: DEFAULT_PAGE_BYTES,
            heavy_owner_member_threshold: 4_096,
            heavy_bitmap_minimum_savings_bytes: 512,
            max_set_patterns_per_set: DEFAULT_MAX_SET_PATTERNS_PER_SET,
            max_set_components_per_fallback_set: DEFAULT_MAX_SET_COMPONENTS_PER_FALLBACK_SET,
            max_online_group_keys_per_set: DEFAULT_MAX_ONLINE_GROUP_KEYS_PER_SET,
            max_online_source_owners_per_set: DEFAULT_MAX_ONLINE_SOURCE_OWNERS_PER_SET,
            max_online_source_members_per_set: DEFAULT_MAX_ONLINE_SOURCE_MEMBERS_PER_SET,
            max_online_source_pages_per_set: DEFAULT_MAX_ONLINE_SOURCE_PAGES_PER_SET,
            max_online_source_bytes_per_set: DEFAULT_MAX_ONLINE_SOURCE_BYTES_PER_SET,
            online_group_npi_batch_size: DEFAULT_ONLINE_GROUP_NPI_BATCH_SIZE,
            max_online_group_npi_members_per_set: DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBERS_PER_SET,
            max_online_group_npi_locator_pages_per_set:
                DEFAULT_MAX_ONLINE_GROUP_NPI_LOCATOR_PAGES_PER_SET,
            max_online_group_npi_member_pages_per_set:
                DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBER_PAGES_PER_SET,
            max_online_group_npi_bytes_per_set: DEFAULT_MAX_ONLINE_GROUP_NPI_BYTES_PER_SET,
            max_online_group_npi_batches_per_set: DEFAULT_MAX_ONLINE_GROUP_NPI_BATCHES_PER_SET,
            provider_expansion_rate_page_rows: DEFAULT_PROVIDER_EXPANSION_RATE_PAGE_ROWS,
            max_online_provider_expansion_rate_rows:
                DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_RATE_ROWS,
            max_online_provider_expansion_provider_sets:
                DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_PROVIDER_SETS,
            max_online_provider_expansion_graph_batches:
                DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_GRAPH_BATCHES,
            npi_prefix_target: DEFAULT_NPI_PREFIX_TARGET,
            max_npi_prefix_override_owners: DEFAULT_MAX_NPI_PREFIX_OVERRIDE_OWNERS,
            max_npi_prefix_override_bytes: DEFAULT_MAX_NPI_PREFIX_OVERRIDE_BYTES,
            max_online_inferred_taxonomy_candidates:
                DEFAULT_MAX_ONLINE_INFERRED_TAXONOMY_CANDIDATES,
            max_online_candidate_pattern_projection_members:
                DEFAULT_MAX_ONLINE_CANDIDATE_PATTERN_PROJECTION_MEMBERS,
            max_estimated_model_bytes: None,
            max_factor_edges: None,
        }
    }
}

impl ProviderGraphV4Options {
    pub(super) fn validate(&self) -> ProviderGraphV4Result<()> {
        if self.member_page_bytes < 4 || self.member_page_bytes > i32::MAX as usize {
            return Err(invalid(
                "V4 member page bytes must be between 4 and int32::MAX",
            ));
        }
        if self.locator_page_bytes < LOCATOR_BYTES || self.locator_page_bytes > i32::MAX as usize {
            return Err(invalid(
                "V4 locator page bytes must be between 12 and int32::MAX",
            ));
        }
        if self.heavy_owner_member_threshold == 0 {
            return Err(invalid("V4 heavy-owner threshold must be positive"));
        }
        if self.max_set_patterns_per_set == 0 {
            return Err(invalid(
                "V4 maximum set-to-pattern serving degree must be positive",
            ));
        }
        if self.max_set_components_per_fallback_set == 0 {
            return Err(invalid(
                "V4 maximum set-to-component fallback degree must be positive",
            ));
        }
        if self.max_online_group_keys_per_set == 0 {
            return Err(invalid("V4 maximum online set/group work must be positive"));
        }
        if self.max_online_source_owners_per_set == 0 {
            return Err(invalid(
                "V4 maximum online source-owner work must be positive",
            ));
        }
        if self.max_online_source_members_per_set == 0 {
            return Err(invalid(
                "V4 maximum online source-member work must be positive",
            ));
        }
        if self.max_online_source_pages_per_set == 0 {
            return Err(invalid(
                "V4 maximum online source-page work must be positive",
            ));
        }
        if self.max_online_source_bytes_per_set == 0 {
            return Err(invalid(
                "V4 maximum online source-byte work must be positive",
            ));
        }
        if self.online_group_npi_batch_size == 0 {
            return Err(invalid(
                "V4 online group-to-NPI batch size must be positive",
            ));
        }
        if self.max_online_group_npi_members_per_set == 0 {
            return Err(invalid(
                "V4 maximum online group-to-NPI member work must be positive",
            ));
        }
        if self.max_online_group_npi_locator_pages_per_set == 0 {
            return Err(invalid(
                "V4 maximum online group-to-NPI locator-page work must be positive",
            ));
        }
        if self.max_online_group_npi_member_pages_per_set == 0 {
            return Err(invalid(
                "V4 maximum online group-to-NPI member-page work must be positive",
            ));
        }
        if self.max_online_group_npi_bytes_per_set == 0 {
            return Err(invalid(
                "V4 maximum online group-to-NPI byte work must be positive",
            ));
        }
        if self.max_online_group_npi_batches_per_set == 0 {
            return Err(invalid(
                "V4 maximum online group-to-NPI batch work must be positive",
            ));
        }
        if self.provider_expansion_rate_page_rows == 0 {
            return Err(invalid(
                "V4 provider-expansion rate page rows must be positive",
            ));
        }
        if self.max_online_provider_expansion_rate_rows == 0 {
            return Err(invalid(
                "V4 maximum online provider-expansion rate rows must be positive",
            ));
        }
        if self.max_online_provider_expansion_provider_sets == 0 {
            return Err(invalid(
                "V4 maximum online provider-expansion provider sets must be positive",
            ));
        }
        if self.max_online_provider_expansion_graph_batches == 0 {
            return Err(invalid(
                "V4 maximum online provider-expansion graph batches must be positive",
            ));
        }
        if self.npi_prefix_target == 0 {
            return Err(invalid("V4 NPI prefix target must be positive"));
        }
        if self.max_npi_prefix_override_owners == 0 {
            return Err(invalid(
                "V4 maximum NPI prefix override owners must be positive",
            ));
        }
        if self.max_npi_prefix_override_bytes == 0 {
            return Err(invalid(
                "V4 maximum NPI prefix override bytes must be positive",
            ));
        }
        if self.max_online_inferred_taxonomy_candidates == 0 {
            return Err(invalid(
                "V4 maximum inferred-taxonomy candidates must be positive",
            ));
        }
        if self.max_online_candidate_pattern_projection_members == 0 {
            return Err(invalid(
                "V4 maximum inferred-taxonomy pattern members must be positive",
            ));
        }
        if self.max_estimated_model_bytes == Some(0) {
            return Err(invalid("V4 estimated-model byte limit must be positive"));
        }
        if self.max_factor_edges == Some(0) {
            return Err(invalid("V4 factor-edge limit must be positive"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct ProviderGraphV4Manifest {
    pub shards: Vec<V4ProviderGraphShardDescriptor>,
    pub provider_set_key_map_path: PathBuf,
    pub npi_scope: ProviderGraphV4NpiScopeInput,
    pub inferred_taxonomy: ProviderGraphV4InferredTaxonomyInput,
    pub output_directory: PathBuf,
    #[serde(default)]
    pub options: ProviderGraphV4Options,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGraphV4NpiScopeManifest {
    pub shards: Vec<V4ProviderGraphShardDescriptor>,
    pub output_path: PathBuf,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGraphV4NpiScopeInput {
    pub format: String,
    pub row_count: u64,
    pub source_owner_count: u64,
    pub input_byte_count: u64,
    pub input_sha256: String,
    pub output_byte_count: u64,
    pub output_sha256: String,
    pub output_path: PathBuf,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGraphV4InputArtifact {
    pub path: PathBuf,
    pub byte_count: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGraphV4InferredTaxonomyRuleInput {
    pub rule_digest: String,
    pub catalog_digest: String,
    pub member_count: u64,
    pub member_offset_bytes: u64,
    pub member_byte_count: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGraphV4InferredTaxonomyInput {
    pub contract: String,
    pub catalog_contract: String,
    pub vector_format: String,
    pub npi_scope_sha256: String,
    pub rule_set_digest: String,
    pub members: ProviderGraphV4InputArtifact,
    pub rules: Vec<ProviderGraphV4InferredTaxonomyRuleInput>,
}
