use super::*;

#[derive(Debug)]
pub(super) struct RawFactors {
    pub(super) set_components: HashMap<GlobalId, Vec<GlobalId>>,
    pub(super) component_groups: HashMap<GlobalId, Vec<GlobalId>>,
    pub(super) group_npis: HashMap<GlobalId, Vec<GlobalId>>,
    pub(super) tax_identities: V4TaxIdentityFactors,
    pub(super) input_byte_count: u64,
    pub(super) input_digest: Sha256,
}

#[derive(Clone, Debug)]
pub(super) struct V4MergedTaxIdentity {
    pub(super) state: V4TaxIdentityState,
    pub(super) tin_hmac_sha256: Option<[u8; 32]>,
    pub(super) source_bitmap: Vec<u8>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct V4TaxIdentityFactors {
    pub(super) token_policy_id: String,
    pub(super) source_ordinals: Vec<V4TaxSourceOrdinal>,
    pub(super) source_ordinal_sha256: [u8; 32],
    pub(super) source_bitmap_bytes: usize,
    pub(super) by_group: BTreeMap<GlobalId, V4MergedTaxIdentity>,
}

impl RawFactors {
    pub(super) fn new() -> Self {
        let mut input_digest = Sha256::new();
        input_digest.update(b"PTG2V4INPUT\x01");
        Self {
            set_components: HashMap::new(),
            component_groups: HashMap::new(),
            group_npis: HashMap::new(),
            tax_identities: V4TaxIdentityFactors::default(),
            input_byte_count: 0,
            input_digest,
        }
    }

    fn record_artifact(&mut self, label: &str, artifact: &ValidatedArtifact) {
        self.record_input(label, artifact.sha256, artifact.byte_count);
    }

    fn record_tax_artifact(&mut self, label: &str, artifact: &ValidatedTaxIdentityArtifact) {
        self.record_input(label, artifact.sha256, artifact.byte_count);
    }

    fn record_input(&mut self, label: &str, sha256: [u8; 32], byte_count: u64) {
        self.input_digest.update((label.len() as u32).to_be_bytes());
        self.input_digest.update(label.as_bytes());
        self.input_digest.update(sha256);
        self.input_digest.update(byte_count.to_be_bytes());
        self.input_byte_count = self.input_byte_count.saturating_add(byte_count);
    }
}

pub(super) fn tax_source_ordinal_sha256(
    source_ordinals: &[V4TaxSourceOrdinal],
) -> ProviderGraphV4Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    hasher.update(TAX_SOURCE_ORDINAL_HASH_DOMAIN);
    hasher.update(
        invalid_conversion(
            u32::try_from(source_ordinals.len()),
            "V4 tax identity source count exceeds uint32",
        )?
        .to_be_bytes(),
    );
    for source in source_ordinals {
        update_length_prefixed(&mut hasher, source.shard_id.as_bytes())?;
        hasher.update(source.ordinal.to_be_bytes());
    }
    Ok(hasher.finalize().into())
}

pub(super) fn token_policy_descriptor_sha256(
    token_policy_id: &str,
) -> ProviderGraphV4Result<[u8; 32]> {
    token_policy_descriptor_sha256_fields([
        token_policy_id,
        TAX_IDENTITY_NORMALIZATION_CONTRACT,
        TAX_IDENTITY_HMAC_CONTRACT,
        TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT,
        TAX_IDENTITY_AUTHORITY_CONTRACT,
    ])
}

pub(super) fn token_policy_descriptor_sha256_fields(
    fields: [&str; 5],
) -> ProviderGraphV4Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    hasher.update(TAX_POLICY_DESCRIPTOR_HASH_DOMAIN);
    for field in fields {
        update_length_prefixed(&mut hasher, field.as_bytes())?;
    }
    Ok(hasher.finalize().into())
}

pub(super) fn merge_tax_identity_artifact(
    factors: &mut V4TaxIdentityFactors,
    artifact: &ValidatedTaxIdentityArtifact,
    source_ordinal: usize,
    progress: &mut ProgressReporter<'_>,
    completed_items: &mut u64,
    total_items: u64,
) -> ProviderGraphV4Result<()> {
    let bitmap_index = source_ordinal / 8;
    let bitmap_bit = 1u8 << (source_ordinal % 8);
    for index in 0..artifact.row_count {
        let record = artifact.record(index)?;
        let token =
            (record.state == V4TaxIdentityState::MatchedEin).then_some(record.tin_hmac_sha256);
        let merged = factors
            .by_group
            .entry(record.provider_group_global_id)
            .or_insert_with(|| V4MergedTaxIdentity {
                state: record.state,
                tin_hmac_sha256: token,
                source_bitmap: vec![0; factors.source_bitmap_bytes],
            });
        if let (Some(left), Some(right)) = (merged.tin_hmac_sha256, token)
            && left != right
        {
            return Err(invalid(
                "V4 provider group has conflicting full tax identity HMACs",
            ));
        }
        if record.state.priority() > merged.state.priority() {
            merged.state = record.state;
            merged.tin_hmac_sha256 = token;
        }
        *merged.source_bitmap.get_mut(bitmap_index).ok_or(invalid(
            "V4 tax identity source bitmap ordinal is out of range",
        ))? |= bitmap_bit;
        *completed_items = completed_items
            .checked_add(1)
            .ok_or(invalid("V4 factor progress count overflows"))?;
        progress.periodic(
            "load_factors",
            *completed_items,
            total_items,
            "factor_items",
        );
    }
    Ok(())
}

fn normalize_map(map: &mut HashMap<GlobalId, Vec<GlobalId>>) {
    for members in map.values_mut() {
        members.sort_unstable();
        members.dedup();
    }
}

fn merge_artifact_into(
    artifact: &ValidatedArtifact,
    target: &mut HashMap<GlobalId, Vec<GlobalId>>,
    progress: &mut ProgressReporter<'_>,
    completed_edges: &mut u64,
    total_edges: u64,
) -> ProviderGraphV4Result<()> {
    artifact.for_each_pair(|owner, member| {
        target.entry(owner).or_default().push(member);
        *completed_edges = completed_edges
            .checked_add(1)
            .ok_or(invalid("V4 factor progress count overflows"))?;
        progress.periodic(
            "load_factors",
            *completed_edges,
            total_edges,
            "factor_items",
        );
        Ok(())
    })
}

fn group_npi_fingerprint(
    artifact: &ValidatedArtifact,
    reversed: bool,
    progress: &mut ProgressReporter<'_>,
    completed_edges: &mut u64,
    total_edges: u64,
) -> ProviderGraphV4Result<EdgeFingerprint> {
    let mut fingerprint = EdgeFingerprint::default();
    artifact.for_each_pair(|owner, member| {
        let (group, npi) = if reversed {
            (member, owner)
        } else {
            (owner, member)
        };
        let npi_value = npi_from_global_id(npi)?;
        let mut edge = [0u8; 24];
        edge[..16].copy_from_slice(&group);
        edge[16..].copy_from_slice(&npi_value.to_be_bytes());
        fingerprint.add(&edge);
        *completed_edges = completed_edges
            .checked_add(1)
            .ok_or(invalid("V4 factor progress count overflows"))?;
        progress.periodic(
            "load_factors",
            *completed_edges,
            total_edges,
            "factor_items",
        );
        Ok(())
    })?;
    Ok(fingerprint)
}

pub(super) fn load_raw_factors(
    descriptors: &[V4ProviderGraphShardDescriptor],
    progress: &mut ProgressReporter<'_>,
) -> ProviderGraphV4Result<RawFactors> {
    if descriptors.is_empty() {
        return Err(invalid("V4 provider graph requires at least one shard"));
    }
    let mut ordered_descriptors = descriptors.iter().collect::<Vec<_>>();
    ordered_descriptors.sort_by(|left, right| left.shard_id.cmp(&right.shard_id));
    let total_edges = ordered_descriptors
        .iter()
        .try_fold(0u64, |total, descriptor| {
            let reciprocal_group_npi_edges = descriptor
                .provider_group_npi
                .metadata
                .member_count
                .checked_mul(2)
                .ok_or(invalid("V4 factor progress total overflows"))?;
            total
                .checked_add(descriptor.provider_set_component.metadata.member_count)
                .and_then(|value| {
                    value.checked_add(descriptor.provider_component_group.metadata.member_count)
                })
                .and_then(|value| value.checked_add(reciprocal_group_npi_edges))
                .and_then(|value| {
                    value.checked_add(descriptor.provider_npi_group.metadata.member_count)
                })
                .and_then(|value| {
                    value.checked_add(descriptor.provider_group_tax_identity.metadata.row_count)
                })
                .ok_or(invalid("V4 factor progress total overflows"))
        })?;
    let mut completed_edges = 0u64;
    progress.periodic("load_factors", 0, total_edges, "factor_items");
    let mut seen = HashSet::new();
    let mut raw = RawFactors::new();
    let source_bitmap_bytes = ordered_descriptors
        .len()
        .checked_add(7)
        .ok_or(invalid("V4 tax identity source bitmap width overflows"))?
        / 8;
    if source_bitmap_bytes == 0 {
        return Err(invalid(
            "V4 provider tax identity source set must not be empty",
        ));
    }
    raw.tax_identities.source_bitmap_bytes = source_bitmap_bytes;
    raw.tax_identities.source_ordinals = ordered_descriptors
        .iter()
        .enumerate()
        .map(|(ordinal, descriptor)| {
            Ok(V4TaxSourceOrdinal {
                shard_id: descriptor.shard_id.clone(),
                ordinal: invalid_conversion(
                    u32::try_from(ordinal),
                    "V4 tax identity source ordinal exceeds uint32",
                )?,
            })
        })
        .collect::<ProviderGraphV4Result<Vec<_>>>()?;
    raw.tax_identities.source_ordinal_sha256 =
        tax_source_ordinal_sha256(&raw.tax_identities.source_ordinals)?;
    for (source_ordinal, descriptor) in ordered_descriptors.into_iter().enumerate() {
        let shard_id = descriptor.shard_id.trim();
        if shard_id.is_empty()
            || descriptor.shard_id != shard_id
            || !seen.insert(shard_id.to_owned())
        {
            return Err(invalid(
                "V4 provider graph shard IDs must be non-empty and unique",
            ));
        }
        for metadata in [
            &descriptor.provider_set_component.metadata,
            &descriptor.provider_component_group.metadata,
            &descriptor.provider_group_npi.metadata,
            &descriptor.provider_npi_group.metadata,
        ] {
            let source = metadata.source_shard_id.as_deref().map(str::trim);
            let alias = metadata.shard_id.as_deref().map(str::trim);
            if source.is_some() && alias.is_some() && source != alias {
                return Err(invalid("V4 membership has contradictory shard IDs"));
            }
            if source.or(alias).is_some_and(|value| value != shard_id) {
                return Err(invalid(format!(
                    "V4 membership shard ID does not match bundle {shard_id}"
                )));
            }
        }
        let tax_metadata = &descriptor.provider_group_tax_identity.metadata;
        let source = tax_metadata.source_shard_id.as_deref().map(str::trim);
        let alias = tax_metadata.shard_id.as_deref().map(str::trim);
        if source.is_some() && alias.is_some() && source != alias {
            return Err(invalid(
                "V4 provider tax identity has contradictory shard IDs",
            ));
        }
        if source.or(alias) != Some(shard_id) {
            return Err(invalid(format!(
                "V4 provider tax identity shard ID does not match bundle {shard_id}"
            )));
        }
        let set_component = ValidatedArtifact::open(&descriptor.provider_set_component)?;
        let component_group = ValidatedArtifact::open(&descriptor.provider_component_group)?;
        let group_npi = ValidatedArtifact::open(&descriptor.provider_group_npi)?;
        let npi_group = ValidatedArtifact::open(&descriptor.provider_npi_group)?;
        let tax_identity =
            ValidatedTaxIdentityArtifact::open(&descriptor.provider_group_tax_identity)?;
        if raw.tax_identities.token_policy_id.is_empty() {
            raw.tax_identities.token_policy_id = tax_identity.token_policy_id.clone();
        } else if raw.tax_identities.token_policy_id != tax_identity.token_policy_id {
            return Err(invalid(
                "V4 provider tax identity token policy differs across shards",
            ));
        }
        if group_npi_fingerprint(
            &group_npi,
            false,
            progress,
            &mut completed_edges,
            total_edges,
        )? != group_npi_fingerprint(
            &npi_group,
            true,
            progress,
            &mut completed_edges,
            total_edges,
        )? {
            return Err(invalid(format!(
                "V4 shard {shard_id} group/NPI directions are not reciprocal"
            )));
        }
        raw.record_artifact("provider_set_component", &set_component);
        raw.record_artifact("provider_component_group", &component_group);
        raw.record_artifact("provider_group_npi", &group_npi);
        raw.record_artifact("provider_npi_group", &npi_group);
        raw.record_tax_artifact("provider_group_tax_identity", &tax_identity);
        merge_tax_identity_artifact(
            &mut raw.tax_identities,
            &tax_identity,
            source_ordinal,
            progress,
            &mut completed_edges,
            total_edges,
        )?;
        merge_artifact_into(
            &set_component,
            &mut raw.set_components,
            progress,
            &mut completed_edges,
            total_edges,
        )?;
        merge_artifact_into(
            &component_group,
            &mut raw.component_groups,
            progress,
            &mut completed_edges,
            total_edges,
        )?;
        // Store one exact direction only. The reciprocal sidecar has already
        // been validated and would otherwise double peak graph memory.
        merge_artifact_into(
            &group_npi,
            &mut raw.group_npis,
            progress,
            &mut completed_edges,
            total_edges,
        )?;
    }
    if completed_edges != total_edges {
        return Err(invalid("V4 factor progress count differs from metadata"));
    }
    normalize_map(&mut raw.set_components);
    normalize_map(&mut raw.component_groups);
    normalize_map(&mut raw.group_npis);
    if raw.tax_identities.token_policy_id.is_empty() {
        return Err(invalid(
            "V4 provider tax identity token policy is unavailable",
        ));
    }
    Ok(raw)
}
