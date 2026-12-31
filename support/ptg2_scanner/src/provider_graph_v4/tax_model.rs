use super::*;

#[derive(Debug)]
pub(super) struct V4TaxIdentityModel {
    pub(super) token_policy_id: String,
    pub(super) source_ordinals: Vec<V4TaxSourceOrdinal>,
    pub(super) source_ordinal_sha256: [u8; 32],
    pub(super) source_bitmap_bytes: usize,
    pub(super) tin_hmacs: Vec<[u8; 32]>,
    pub(super) group_rows: Vec<(GlobalId, V4TaxIdentityState, Option<u32>, Vec<u8>)>,
}

impl V4TaxIdentityModel {
    pub(super) fn build(
        factors: &V4TaxIdentityFactors,
        provider_group_globals: &[GlobalId],
    ) -> ProviderGraphV4Result<Self> {
        let observed_groups = factors.by_group.keys().copied().collect::<Vec<_>>();
        if observed_groups != provider_group_globals {
            return Err(invalid(
                "V4 provider tax identity group set differs from provider-group dictionary",
            ));
        }
        let mut tin_hmacs = factors
            .by_group
            .values()
            .filter_map(|identity| identity.tin_hmac_sha256)
            .collect::<Vec<_>>();
        tin_hmacs.sort_unstable();
        tin_hmacs.dedup();
        if tin_hmacs.len() > u32::MAX as usize {
            return Err(invalid(
                "V4 provider tax identity dictionary exceeds uint32",
            ));
        }
        let tin_key_by_hmac = tin_hmacs
            .iter()
            .copied()
            .enumerate()
            .map(|(index, hmac)| (hmac, index as u32))
            .collect::<HashMap<_, _>>();
        let mut group_rows = Vec::with_capacity(provider_group_globals.len());
        for group in provider_group_globals {
            let identity = factors
                .by_group
                .get(group)
                .ok_or(invalid("V4 provider tax identity group disappeared"))?;
            if identity.source_bitmap.len() != factors.source_bitmap_bytes
                || identity.source_bitmap.iter().all(|byte| *byte == 0)
            {
                return Err(invalid(
                    "V4 provider tax identity source bitmap is not canonical",
                ));
            }
            let unused_bits = factors.source_bitmap_bytes * 8 - factors.source_ordinals.len();
            if unused_bits > 0 {
                let valid_bits = 8 - unused_bits;
                let invalid_mask = !((1u8 << valid_bits) - 1);
                if identity.source_bitmap.last().copied().unwrap_or_default() & invalid_mask != 0 {
                    return Err(invalid(
                        "V4 provider tax identity source bitmap has out-of-range bits",
                    ));
                }
            }
            let tin_key = match (identity.state, identity.tin_hmac_sha256) {
                (V4TaxIdentityState::MatchedEin, Some(hmac)) => {
                    Some(*tin_key_by_hmac.get(&hmac).ok_or(invalid(
                        "V4 provider tax identity dictionary lookup is inconsistent",
                    ))?)
                }
                (V4TaxIdentityState::MatchedEin, None) => {
                    return Err(invalid("V4 matched provider tax identity has no full HMAC"));
                }
                (_, None) => None,
                (_, Some(_)) => {
                    return Err(invalid(
                        "V4 unavailable provider tax identity has a full HMAC",
                    ));
                }
            };
            group_rows.push((
                *group,
                identity.state,
                tin_key,
                identity.source_bitmap.clone(),
            ));
        }
        Ok(Self {
            token_policy_id: factors.token_policy_id.clone(),
            source_ordinals: factors.source_ordinals.clone(),
            source_ordinal_sha256: factors.source_ordinal_sha256,
            source_bitmap_bytes: factors.source_bitmap_bytes,
            tin_hmacs,
            group_rows,
        })
    }

    pub(super) fn content_digest(&self) -> ProviderGraphV4Result<[u8; 32]> {
        let mut hasher = Sha256::new();
        hasher.update(TAX_CONTENT_HASH_DOMAIN);
        hasher.update(token_policy_descriptor_sha256(&self.token_policy_id)?);
        hasher.update(self.source_ordinal_sha256);
        hasher.update(
            invalid_conversion(
                u64::try_from(self.tin_hmacs.len()),
                "V4 tax identity dictionary count exceeds uint64",
            )?
            .to_be_bytes(),
        );
        for hmac in &self.tin_hmacs {
            hasher.update(hmac);
        }
        hasher.update(
            invalid_conversion(
                u64::try_from(self.group_rows.len()),
                "V4 provider tax identity row count exceeds uint64",
            )?
            .to_be_bytes(),
        );
        for (group, state, tin_key, source_bitmap) in &self.group_rows {
            hasher.update(group);
            hasher.update([state.code()]);
            match tin_key {
                Some(value) => {
                    hasher.update([1]);
                    hasher.update(value.to_be_bytes());
                }
                None => hasher.update([0]),
            }
            update_length_prefixed(&mut hasher, source_bitmap)?;
        }
        Ok(hasher.finalize().into())
    }

    pub(super) fn summary(&self) -> ProviderGraphV4Result<V4TaxIdentitySummary> {
        let mut counts = [0u64; 4];
        for (_, state, _, _) in &self.group_rows {
            match state {
                V4TaxIdentityState::MatchedEin => counts[0] += 1,
                V4TaxIdentityState::Missing => counts[1] += 1,
                V4TaxIdentityState::Malformed => counts[2] += 1,
                V4TaxIdentityState::UnsupportedType => counts[3] += 1,
            }
        }
        Ok(V4TaxIdentitySummary {
            contract: TAX_IDENTITY_PROJECTION_CONTRACT.to_owned(),
            token_policy_id: self.token_policy_id.clone(),
            token_policy_descriptor_sha256: hex(&token_policy_descriptor_sha256(
                &self.token_policy_id,
            )?),
            normalization_contract: TAX_IDENTITY_NORMALIZATION_CONTRACT.to_owned(),
            hmac_contract: TAX_IDENTITY_HMAC_CONTRACT.to_owned(),
            candidate_prefix_contract: TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT.to_owned(),
            authority_contract: TAX_IDENTITY_AUTHORITY_CONTRACT.to_owned(),
            source_ordinal_contract: TAX_SOURCE_ORDINAL_CONTRACT.to_owned(),
            source_ordinal_map: self.source_ordinals.clone(),
            source_ordinal_map_digest: hex(&self.source_ordinal_sha256),
            source_shard_count: self.source_ordinals.len() as u64,
            source_bitmap_bytes: self.source_bitmap_bytes as u64,
            provider_group_count: self.group_rows.len() as u64,
            tax_identity_count: self.tin_hmacs.len() as u64,
            matched_ein_count: counts[0],
            missing_count: counts[1],
            malformed_count: counts[2],
            unsupported_type_count: counts[3],
            content_digest: hex(&self.content_digest()?),
        })
    }
}

pub(super) fn dense_global_map(
    values: &[GlobalId],
    label: &str,
) -> ProviderGraphV4Result<HashMap<GlobalId, u32>> {
    if values.len() > u32::MAX as usize {
        return Err(invalid(format!("V4 {label} dictionary exceeds uint32")));
    }
    Ok(values
        .iter()
        .copied()
        .enumerate()
        .map(|(index, value)| (value, index as u32))
        .collect())
}

pub(super) fn advance_build_progress(
    progress: &mut ProgressReporter<'_>,
    done: &mut u64,
    total: u64,
) -> ProviderGraphV4Result<()> {
    *done = done
        .checked_add(1)
        .ok_or(invalid("V4 model progress count overflows"))?;
    progress.periodic("build_model", *done, total, "factor_items");
    Ok(())
}

pub(super) fn map_key(
    map: &HashMap<GlobalId, u32>,
    global: GlobalId,
    label: &str,
) -> ProviderGraphV4Result<u32> {
    match map.get(&global).copied() {
        Some(key) => Ok(key),
        None => Err(invalid(format!(
            "V4 {label} is absent from its dense dictionary"
        ))),
    }
}

pub(super) fn estimated_u32_capacity_bytes(members: usize) -> ProviderGraphV4Result<u64> {
    invalid_conversion(
        u64::try_from(members),
        "resource_admission: vector member count exceeds uint64",
    )?
    .checked_mul(ESTIMATED_U32_CAPACITY_BYTES)
    .ok_or(invalid(
        "resource_admission: vector capacity byte count overflows",
    ))
}

pub(super) fn estimated_vec_owner_bytes(owners: usize) -> ProviderGraphV4Result<u64> {
    invalid_conversion(
        u64::try_from(owners),
        "resource_admission: vector owner count exceeds uint64",
    )?
    .checked_mul(ESTIMATED_VEC_OWNER_BYTES)
    .ok_or(invalid(
        "resource_admission: vector owner byte count overflows",
    ))
}

pub(super) fn checked_estimated_sum(
    values: impl IntoIterator<Item = u64>,
    message: &'static str,
) -> ProviderGraphV4Result<u64> {
    values.into_iter().try_fold(0u64, |total, value| {
        total.checked_add(value).ok_or_else(|| invalid(message))
    })
}

pub(super) fn validate_factor_completeness(
    raw: &RawFactors,
    provider_sets: &ProviderSetMap,
) -> ProviderGraphV4Result<()> {
    let mut factor_sets = raw.set_components.keys().copied().collect::<Vec<_>>();
    factor_sets.sort_unstable();
    for factor_set in factor_sets {
        provider_sets.key(factor_set)?;
    }

    let mut referenced_components = HashSet::new();
    for set_global in &provider_sets.globals_by_index {
        let Some(components) = raw.set_components.get(set_global) else {
            return Err(invalid(
                "V4 incomplete factor truth: authoritative provider set has no components",
            ));
        };
        if components.is_empty() {
            return Err(invalid(
                "V4 incomplete factor truth: authoritative provider set has no components",
            ));
        }
        referenced_components.extend(components.iter().copied());
    }
    for component in referenced_components {
        if raw
            .component_groups
            .get(&component)
            .is_none_or(Vec::is_empty)
        {
            return Err(invalid(
                "V4 incomplete factor truth: referenced component has no groups",
            ));
        }
    }
    // A referenced group is intentionally allowed to have no NPI edge.
    // TIN-only and quarantined-only source groups retain group identity while
    // contributing no exact NPI membership.
    Ok(())
}

pub(super) fn sorted_union_into<'a>(
    lists: impl IntoIterator<Item = &'a [u32]>,
    scratch: &mut Vec<u32>,
) {
    scratch.clear();
    for list in lists {
        scratch.extend_from_slice(list);
    }
    scratch.sort_unstable();
    scratch.dedup();
}
