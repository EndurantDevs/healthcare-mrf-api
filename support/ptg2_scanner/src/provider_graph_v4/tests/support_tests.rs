use super::super::*;
pub(super) use serde_json::Value;
pub(super) use std::collections::BTreeMap;
pub(super) use tempfile::TempDir;

pub(super) fn global(domain: u8, value: u64) -> GlobalId {
    let mut result = [0u8; 16];
    result[0] = domain;
    result[8..].copy_from_slice(&value.to_be_bytes());
    result
}

pub(super) fn npi(value: u64) -> GlobalId {
    let mut result = [0u8; 16];
    result[8..].copy_from_slice(&value.to_be_bytes());
    result
}

pub(super) fn normalized_pairs(
    pairs: impl IntoIterator<Item = (GlobalId, GlobalId)>,
) -> BTreeMap<GlobalId, Vec<GlobalId>> {
    let mut result: BTreeMap<GlobalId, Vec<GlobalId>> = BTreeMap::new();
    for (owner, member) in pairs {
        result.entry(owner).or_default().push(member);
    }
    for members in result.values_mut() {
        members.sort_unstable();
        members.dedup();
    }
    result
}

pub(super) fn write_membership(
    path: &Path,
    shard_id: &str,
    name: &str,
    pairs: impl IntoIterator<Item = (GlobalId, GlobalId)>,
    dense: bool,
) -> V4MembershipArtifactDescriptor {
    let pairs = normalized_pairs(pairs);
    let member_count = pairs.values().map(Vec::len).sum::<usize>();
    let mut bytes = Vec::new();
    let dictionary = if dense {
        let mut values: Vec<GlobalId> = pairs
            .values()
            .flat_map(|members| members.iter().copied())
            .collect();
        values.sort_unstable();
        values.dedup();
        values
    } else {
        Vec::new()
    };
    bytes.extend_from_slice(if dense { DENSE_MAGIC } else { STANDARD_MAGIC });
    bytes.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    bytes.extend_from_slice(&(pairs.len() as u64).to_le_bytes());
    if dense {
        bytes.extend_from_slice(&(dictionary.len() as u64).to_le_bytes());
    }
    let mut member_offset = 0u64;
    for (owner, members) in &pairs {
        bytes.extend_from_slice(owner);
        bytes.extend_from_slice(&member_offset.to_le_bytes());
        bytes.extend_from_slice(&(members.len() as u32).to_le_bytes());
        member_offset += members.len() as u64;
    }
    if dense {
        for member in &dictionary {
            bytes.extend_from_slice(member);
        }
        let local: HashMap<GlobalId, u32> = dictionary
            .iter()
            .copied()
            .enumerate()
            .map(|(index, value)| (value, index as u32))
            .collect();
        for members in pairs.values() {
            for member in members {
                bytes.extend_from_slice(&local[member].to_le_bytes());
            }
        }
    } else {
        for members in pairs.values() {
            for member in members {
                bytes.extend_from_slice(member);
            }
        }
    }
    fs::write(path, &bytes).unwrap();
    V4MembershipArtifactDescriptor {
        path: path.to_path_buf(),
        metadata: V4MembershipMetadata {
            record_format: if dense { DENSE_FORMAT } else { STANDARD_FORMAT }.to_owned(),
            sha256: hex(&Sha256::digest(&bytes)),
            byte_count: bytes.len() as u64,
            owner_count: pairs.len() as u64,
            member_count: member_count as u64,
            member_global_count: dense.then_some(dictionary.len() as u64),
            name: Some(name.to_owned()),
            source_shard_id: Some(shard_id.to_owned()),
            shard_id: None,
        },
    }
}

pub(super) fn write_tax_identity(
    path: &Path,
    shard_id: &str,
    policy_id: &str,
    records: impl IntoIterator<Item = (GlobalId, V4TaxIdentityState, Option<[u8; 32]>)>,
) -> V4TaxIdentityArtifactDescriptor {
    let mut records = records.into_iter().collect::<Vec<_>>();
    records.sort_unstable_by_key(|record| record.0);
    let mut bytes = Vec::new();
    bytes.extend_from_slice(TAX_IDENTITY_MAGIC);
    bytes.extend_from_slice(&TAX_IDENTITY_VERSION.to_le_bytes());
    bytes.extend_from_slice(&TAX_IDENTITY_RECORD_BYTES.to_le_bytes());
    bytes.push(policy_id.len() as u8);
    bytes.extend_from_slice(policy_id.as_bytes());
    let mut counts = [0u64; 4];
    for (group, state, hmac) in &records {
        bytes.extend_from_slice(group);
        bytes.push(match state {
            V4TaxIdentityState::MatchedEin => 1,
            V4TaxIdentityState::Missing => 2,
            V4TaxIdentityState::Malformed => 3,
            V4TaxIdentityState::UnsupportedType => 4,
        });
        let hmac = hmac.unwrap_or([0; 32]);
        bytes.extend_from_slice(&hmac[..16]);
        bytes.extend_from_slice(&hmac);
        match state {
            V4TaxIdentityState::MatchedEin => counts[0] += 1,
            V4TaxIdentityState::Missing => counts[1] += 1,
            V4TaxIdentityState::Malformed => counts[2] += 1,
            V4TaxIdentityState::UnsupportedType => counts[3] += 1,
        }
    }
    fs::write(path, &bytes).unwrap();
    V4TaxIdentityArtifactDescriptor {
        path: path.to_path_buf(),
        metadata: V4TaxIdentityMetadata {
            record_format: TAX_IDENTITY_FORMAT.to_owned(),
            sha256: hex(&Sha256::digest(&bytes)),
            byte_count: bytes.len() as u64,
            row_count: records.len() as u64,
            provider_group_count: records.len() as u64,
            matched_ein_count: counts[0],
            missing_count: counts[1],
            malformed_count: counts[2],
            unsupported_type_count: counts[3],
            version: TAX_IDENTITY_VERSION,
            record_bytes: TAX_IDENTITY_RECORD_BYTES,
            token_policy_id: policy_id.to_owned(),
            normalization_contract: TAX_IDENTITY_NORMALIZATION_CONTRACT.to_owned(),
            hmac_contract: TAX_IDENTITY_HMAC_CONTRACT.to_owned(),
            final_file: true,
            name: Some("provider_group_tax_identity".to_owned()),
            source_shard_id: Some(shard_id.to_owned()),
            shard_id: None,
        },
    }
}

pub(super) fn write_missing_tax_identity(
    path: &Path,
    shard_id: &str,
    groups: impl IntoIterator<Item = GlobalId>,
) -> V4TaxIdentityArtifactDescriptor {
    write_tax_identity(
        path,
        shard_id,
        "ptg-tin-hmac-sha256-v1:test",
        groups
            .into_iter()
            .map(|group| (group, V4TaxIdentityState::Missing, None)),
    )
}

pub(super) fn write_provider_map(path: &Path, sets: &[GlobalId], key_base: u32) {
    let mut sorted = sets.to_vec();
    sorted.sort_unstable();
    let mut output = String::new();
    for (index, set) in sorted.iter().enumerate() {
        output.push_str(&hex(set));
        output.push('\t');
        output.push_str(&(key_base + index as u32).to_string());
        output.push('\n');
    }
    fs::write(path, output).unwrap();
}

pub(super) fn write_npi_scope(
    path: &Path,
    shard_id: &str,
    reciprocal: &V4MembershipArtifactDescriptor,
) -> V4NpiScopeArtifactDescriptor {
    let artifact = ValidatedArtifact::open(reciprocal).unwrap();
    let mut output = PgCopyFileWriter::create(path).unwrap();
    for owner_index in 0..artifact.owner_count {
        let npi = npi_from_global_id(artifact.owner(owner_index).unwrap().owner).unwrap();
        output.row(&[&(npi as i64).to_be_bytes()]).unwrap();
    }
    output.finish().unwrap();
    let bytes = fs::read(path).unwrap();
    let mut metadata = V4NpiScopeMetadata {
        record_format: NPI_SCOPE_ARTIFACT_FORMAT.to_owned(),
        sha256: hex(&Sha256::digest(&bytes)),
        byte_count: bytes.len() as u64,
        row_count: artifact.owner_count,
        provider_npi_group_sha256: reciprocal.metadata.sha256.clone(),
        provider_npi_group_record_format: reciprocal.metadata.record_format.clone(),
        provider_npi_group_byte_count: reciprocal.metadata.byte_count,
        provider_npi_group_owner_count: reciprocal.metadata.owner_count,
        provider_npi_group_member_count: reciprocal.metadata.member_count,
        provider_npi_group_member_global_count: reciprocal
            .metadata
            .member_global_count
            .unwrap_or(0),
        binding_contract: NPI_SCOPE_BINDING_CONTRACT.to_owned(),
        binding_sha256: String::new(),
        shard_binding_contract: NPI_SCOPE_SHARD_BINDING_CONTRACT.to_owned(),
        shard_binding_sha256: String::new(),
        retention_contract: NPI_SCOPE_RETENTION_CONTRACT.to_owned(),
        name: Some("provider_npi_scope".to_owned()),
        source_shard_id: Some(shard_id.to_owned()),
        shard_id: None,
    };
    metadata.binding_sha256 = hex(&npi_scope_binding_digest(&metadata).unwrap());
    metadata.shard_binding_sha256 =
        hex(&npi_scope_shard_binding_digest(&metadata, shard_id).unwrap());
    V4NpiScopeArtifactDescriptor {
        path: path.to_path_buf(),
        metadata,
    }
}

pub(super) struct Fixture {
    pub(super) _temporary: TempDir,
    pub(super) shard: V4ProviderGraphShardDescriptor,
    pub(super) provider_map: PathBuf,
    pub(super) output: PathBuf,
}

pub(super) fn shared_pattern_fixture_with_shard_id(
    group_count: usize,
    set_count: usize,
    shard_id: &str,
) -> Fixture {
    let temporary = tempfile::tempdir().unwrap();
    let component = global(2, 1);
    let groups: Vec<GlobalId> = (0..group_count)
        .map(|index| global(3, index as u64 + 1))
        .collect();
    let sets: Vec<GlobalId> = (0..set_count)
        .map(|index| global(1, index as u64 + 1))
        .collect();
    let provider_npi = npi(1_234_567_890);
    let set_component = write_membership(
        &temporary.path().join("set-component.sidecar"),
        shard_id,
        "provider_set_component",
        sets.iter().copied().map(|set| (set, component)),
        true,
    );
    let component_group = write_membership(
        &temporary.path().join("component-group.sidecar"),
        shard_id,
        "provider_component_group",
        groups.iter().copied().map(|group| (component, group)),
        true,
    );
    let group_npi = write_membership(
        &temporary.path().join("group-npi.sidecar"),
        shard_id,
        "provider_group_npi",
        groups.iter().copied().map(|group| (group, provider_npi)),
        true,
    );
    let npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        shard_id,
        "provider_npi_group",
        groups.iter().copied().map(|group| (provider_npi, group)),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        shard_id,
        &npi_group,
    );
    let provider_map = temporary.path().join("provider-map.copy");
    write_provider_map(&provider_map, &sets, 1);
    let output = temporary.path().join("output");
    let provider_group_tax_identity = write_missing_tax_identity(
        &temporary.path().join("group-tax-identity.sidecar"),
        shard_id,
        groups,
    );
    Fixture {
        _temporary: temporary,
        shard: V4ProviderGraphShardDescriptor {
            shard_id: shard_id.to_owned(),
            provider_set_component: set_component,
            provider_component_group: component_group,
            provider_group_npi: group_npi,
            provider_npi_group: npi_group,
            provider_npi_scope,
            provider_group_tax_identity,
        },
        provider_map,
        output,
    }
}

pub(super) fn shared_pattern_fixture(group_count: usize, set_count: usize) -> Fixture {
    shared_pattern_fixture_with_shard_id(group_count, set_count, "source-a")
}

pub(super) fn scope_input(
    summary: &ProviderGraphV4NpiScopeSummary,
) -> ProviderGraphV4NpiScopeInput {
    ProviderGraphV4NpiScopeInput {
        format: summary.format.clone(),
        row_count: summary.row_count,
        source_owner_count: summary.source_owner_count,
        input_byte_count: summary.input_byte_count,
        input_sha256: summary.input_sha256.clone(),
        output_byte_count: summary.output_byte_count,
        output_sha256: summary.output_sha256.clone(),
        output_path: summary.output_path.clone(),
    }
}

pub(super) fn inferred_rule(rule_ordinal: u8, member_count: usize) -> V4InferredTaxonomyRule {
    V4InferredTaxonomyRule {
        rule_digest: [rule_ordinal; 32],
        catalog_digest: [rule_ordinal.saturating_add(32); 32],
        member_keys: (0..member_count as u32).collect(),
    }
}

pub(super) fn one_rule_taxonomy_input(
    members_path: &Path,
    members: &[u8],
    scope_sha256: &str,
) -> ProviderGraphV4InferredTaxonomyInput {
    fs::write(members_path, members).unwrap();
    let rule_digest = [7u8; 32];
    let mut rule_set_digest = Sha256::new();
    rule_set_digest.update(INFERRED_TAXONOMY_RULE_SET_DIGEST_DOMAIN);
    rule_set_digest.update(1u32.to_be_bytes());
    rule_set_digest.update(rule_digest);
    ProviderGraphV4InferredTaxonomyInput {
        contract: INFERRED_TAXONOMY_INPUT_CONTRACT.to_owned(),
        catalog_contract: INFERRED_TAXONOMY_CATALOG_CONTRACT.to_owned(),
        vector_format: INFERRED_TAXONOMY_VECTOR_FORMAT.to_owned(),
        npi_scope_sha256: scope_sha256.to_owned(),
        rule_set_digest: hex(&rule_set_digest.finalize()),
        members: ProviderGraphV4InputArtifact {
            path: members_path.to_path_buf(),
            byte_count: members.len() as u64,
            sha256: hex(&Sha256::digest(members)),
        },
        rules: vec![ProviderGraphV4InferredTaxonomyRuleInput {
            rule_digest: hex(&rule_digest),
            catalog_digest: hex(&[8; 32]),
            member_count: members.len() as u64 / 4,
            member_offset_bytes: 0,
            member_byte_count: members.len() as u64,
        }],
    }
}

pub(super) fn mixed_pattern_component_fixture(groups_per_component: usize) -> Fixture {
    let temporary = tempfile::tempdir().unwrap();
    let sets = [global(1, 1), global(1, 2), global(1, 3)];
    let components = [global(2, 1), global(2, 2)];
    let first_groups = (0..groups_per_component)
        .map(|index| global(3, index as u64 + 1))
        .collect::<Vec<_>>();
    let second_groups = (0..groups_per_component)
        .map(|index| global(3, groups_per_component as u64 + index as u64 + 1))
        .collect::<Vec<_>>();
    let provider_npi = npi(1_234_567_890);
    let set_component = write_membership(
        &temporary.path().join("set-component.sidecar"),
        "shard-mixed",
        "provider_set_component",
        [
            (sets[0], components[0]),
            (sets[0], components[1]),
            (sets[1], components[0]),
            (sets[2], components[1]),
        ],
        true,
    );
    let component_group = write_membership(
        &temporary.path().join("component-group.sidecar"),
        "shard-mixed",
        "provider_component_group",
        first_groups
            .iter()
            .copied()
            .map(|group| (components[0], group))
            .chain(
                second_groups
                    .iter()
                    .copied()
                    .map(|group| (components[1], group)),
            ),
        true,
    );
    let groups = first_groups
        .iter()
        .chain(&second_groups)
        .copied()
        .collect::<Vec<_>>();
    let group_npi = write_membership(
        &temporary.path().join("group-npi.sidecar"),
        "shard-mixed",
        "provider_group_npi",
        groups.iter().copied().map(|group| (group, provider_npi)),
        true,
    );
    let npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        "shard-mixed",
        "provider_npi_group",
        groups.iter().copied().map(|group| (provider_npi, group)),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        "shard-mixed",
        &npi_group,
    );
    let provider_map = temporary.path().join("provider-map.copy");
    write_provider_map(&provider_map, &sets, 1);
    let output = temporary.path().join("output");
    let provider_group_tax_identity = write_missing_tax_identity(
        &temporary.path().join("group-tax-identity.sidecar"),
        "shard-mixed",
        groups,
    );
    Fixture {
        _temporary: temporary,
        shard: V4ProviderGraphShardDescriptor {
            shard_id: "shard-mixed".to_owned(),
            provider_set_component: set_component,
            provider_component_group: component_group,
            provider_group_npi: group_npi,
            provider_npi_group: npi_group,
            provider_npi_scope,
            provider_group_tax_identity,
        },
        provider_map,
        output,
    }
}

pub(super) fn independent_fixture() -> Fixture {
    let temporary = tempfile::tempdir().unwrap();
    let sets = vec![global(1, 1), global(1, 2)];
    let components = [global(2, 1), global(2, 2)];
    let groups = [global(3, 1), global(3, 2)];
    let npis = [npi(1_111_111_111), npi(2_222_222_222)];
    let set_component = write_membership(
        &temporary.path().join("set-component.sidecar"),
        "shard-b",
        "provider_set_component",
        sets.iter().copied().zip(components),
        false,
    );
    let component_group = write_membership(
        &temporary.path().join("component-group.sidecar"),
        "shard-b",
        "provider_component_group",
        components.into_iter().zip(groups),
        false,
    );
    let group_npi = write_membership(
        &temporary.path().join("group-npi.sidecar"),
        "shard-b",
        "provider_group_npi",
        groups.into_iter().zip(npis),
        false,
    );
    let npi_group = write_membership(
        &temporary.path().join("npi-group.sidecar"),
        "shard-b",
        "provider_npi_group",
        npis.into_iter().zip(groups),
        true,
    );
    let provider_npi_scope = write_npi_scope(
        &temporary.path().join("npi-scope.copy"),
        "shard-b",
        &npi_group,
    );
    let provider_map = temporary.path().join("provider-map.copy");
    write_provider_map(&provider_map, &sets, 0);
    let output = temporary.path().join("output");
    let provider_group_tax_identity = write_missing_tax_identity(
        &temporary.path().join("group-tax-identity.sidecar"),
        "shard-b",
        groups,
    );
    Fixture {
        _temporary: temporary,
        shard: V4ProviderGraphShardDescriptor {
            shard_id: "shard-b".to_owned(),
            provider_set_component: set_component,
            provider_component_group: component_group,
            provider_group_npi: group_npi,
            provider_npi_group: npi_group,
            provider_npi_scope,
            provider_group_tax_identity,
        },
        provider_map,
        output,
    }
}

pub(super) fn reference_kinds(path: &Path) -> Vec<String> {
    let references: Vec<Value> = BufReader::new(File::open(path).unwrap())
        .lines()
        .map(|line| {
            let value: Value = serde_json::from_str(&line.unwrap()).unwrap();
            assert_eq!(value["codec"], "none");
            value
        })
        .collect();
    let coordinates: Vec<(&str, i64, i64)> = references
        .iter()
        .map(|value| {
            (
                value["object_kind"].as_str().unwrap(),
                value["block_key"].as_i64().unwrap(),
                value["fragment_no"].as_i64().unwrap(),
            )
        })
        .collect();
    assert!(coordinates.windows(2).all(|pair| pair[0] < pair[1]));
    references
        .iter()
        .map(|value| value["object_kind"].as_str().unwrap().to_owned())
        .collect()
}

pub(super) fn copy_payloads_for_kind(path: &Path, expected_kind: &str) -> Vec<Vec<u8>> {
    let bytes = fs::read(path).unwrap();
    assert_eq!(&bytes[..PG_COPY_HEADER.len()], PG_COPY_HEADER);
    let mut offset = PG_COPY_HEADER.len();
    let mut payloads = Vec::new();
    loop {
        let field_count = i16::from_be_bytes(bytes[offset..offset + 2].try_into().unwrap());
        offset += 2;
        if field_count == -1 {
            assert_eq!(offset, bytes.len());
            return payloads;
        }
        assert_eq!(field_count, 10);
        let mut fields = Vec::with_capacity(10);
        for _ in 0..10 {
            let width = i32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
            offset += 4;
            assert!(width >= 0);
            let end = offset + width as usize;
            fields.push(&bytes[offset..end]);
            offset = end;
        }
        if fields[2] == expected_kind.as_bytes() {
            payloads.push(fields[9].to_vec());
        }
    }
}

pub(super) fn descriptor_for_bytes(
    path: &Path,
    bytes: &[u8],
    record_format: &str,
    owner_count: u64,
    member_count: u64,
    member_global_count: Option<u64>,
) -> V4MembershipArtifactDescriptor {
    fs::write(path, bytes).unwrap();
    V4MembershipArtifactDescriptor {
        path: path.to_path_buf(),
        metadata: V4MembershipMetadata {
            record_format: record_format.to_owned(),
            sha256: hex(&Sha256::digest(bytes)),
            byte_count: bytes.len() as u64,
            owner_count,
            member_count,
            member_global_count,
            name: Some("coverage".to_owned()),
            source_shard_id: Some("coverage-shard".to_owned()),
            shard_id: None,
        },
    }
}

pub(super) fn standard_bytes(entries: &[(GlobalId, u64, u32)], members: &[GlobalId]) -> Vec<u8> {
    let mut bytes = STANDARD_MAGIC.to_vec();
    bytes.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    bytes.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for (owner, offset, count) in entries {
        bytes.extend_from_slice(owner);
        bytes.extend_from_slice(&offset.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
    }
    for member in members {
        bytes.extend_from_slice(member);
    }
    bytes
}

pub(super) fn dense_bytes(
    entries: &[(GlobalId, u64, u32)],
    dictionary: &[GlobalId],
    local_members: &[u32],
) -> Vec<u8> {
    let mut bytes = DENSE_MAGIC.to_vec();
    bytes.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    bytes.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&(dictionary.len() as u64).to_le_bytes());
    for (owner, offset, count) in entries {
        bytes.extend_from_slice(owner);
        bytes.extend_from_slice(&offset.to_le_bytes());
        bytes.extend_from_slice(&count.to_le_bytes());
    }
    for member in dictionary {
        bytes.extend_from_slice(member);
    }
    for member in local_members {
        bytes.extend_from_slice(&member.to_le_bytes());
    }
    bytes
}

pub(super) fn temporary_missing_path(root: &Path) -> PathBuf {
    root.join("missing-provider-map")
}

pub(super) fn blank_admission(max_estimated_model_bytes: Option<u64>) -> ResourceAdmissionTracker {
    ResourceAdmissionTracker {
        summary: V4ResourceAdmissionSummary {
            formula: "coverage".to_owned(),
            input_factor_bytes: 0,
            provider_set_key_map_bytes: 0,
            factor_edge_count: 0,
            factor_owner_count: 0,
            tax_identity_merge_bitmap_upper_bound_bytes: 0,
            tax_identity_source_ordinal_upper_bound_bytes: 0,
            tax_identity_projection_upper_bound_bytes: 0,
            base_estimated_model_bytes: 0,
            derived_projection_bytes: 0,
            tax_identity_projection_bytes: 0,
            retained_scratch_high_water_bytes: 0,
            bounded_emission_buffer_bytes: 0,
            estimated_peak_bytes: 0,
            max_estimated_model_bytes,
            max_factor_edges: None,
        },
        tax_identity_projection_reconciled: false,
    }
}
