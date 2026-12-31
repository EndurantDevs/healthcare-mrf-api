use super::*;

#[derive(Clone, Debug)]
pub(super) struct V4InferredTaxonomyRule {
    pub(super) rule_digest: [u8; 32],
    pub(super) catalog_digest: [u8; 32],
    pub(super) member_keys: Vec<u32>,
}

#[derive(Clone, Debug)]
pub(super) struct V4InferredTaxonomyModel {
    pub(super) rules: Vec<V4InferredTaxonomyRule>,
}

#[derive(Clone, Debug)]
pub(super) struct V4InferredTaxonomyRow {
    pub(super) rule_digest: [u8; 32],
    pub(super) catalog_digest: [u8; 32],
    pub(super) member_digest: [u8; 32],
    pub(super) member_keys: Vec<u8>,
    pub(super) representation: &'static str,
    pub(super) observe_reason: Option<&'static str>,
    pub(super) observe_count_lower_bound: Option<u64>,
    pub(super) pattern_count: u32,
    pub(super) pattern_member_count: u64,
    pub(super) pattern_member_digest: [u8; 32],
    pub(super) pattern_member_payload: Vec<u8>,
}

#[derive(Clone, Debug)]
pub(super) struct V4InferredTaxonomyRejection {
    pub(super) reason: &'static str,
    pub(super) rule_digest: [u8; 32],
    pub(super) observed_count: u64,
    pub(super) cap: u64,
}

#[derive(Clone, Debug)]
pub(super) struct V4InferredTaxonomyProjection {
    pub(super) rows: Vec<V4InferredTaxonomyRow>,
    pub(super) encoded_bytes: u64,
    pub(super) eligible: bool,
    pub(super) rejection: Option<V4InferredTaxonomyRejection>,
}

pub(super) fn strict_u32le_members(
    bytes: &[u8],
    npi_count: usize,
) -> ProviderGraphV4Result<Vec<u32>> {
    if !bytes.len().is_multiple_of(4) {
        return Err(invalid(
            "V4 inferred-taxonomy candidate member payload is misaligned",
        ));
    }
    let mut members = Vec::with_capacity(bytes.len() / 4);
    let mut previous = None;
    for member in bytes.as_chunks::<4>().0 {
        let key = u32::from_le_bytes(*member);
        if previous.is_some_and(|value| key <= value) || key as usize >= npi_count {
            return Err(invalid(
                "V4 inferred-taxonomy candidate members are outside the NPI scope",
            ));
        }
        members.push(key);
        previous = Some(key);
    }
    Ok(members)
}

pub(super) fn validate_inferred_taxonomy_rule_envelope(
    input: &ProviderGraphV4InferredTaxonomyInput,
) -> ProviderGraphV4Result<()> {
    let mut previous_digest = None;
    let mut expected_offset = 0u64;
    let mut rule_set_hasher = Sha256::new();
    rule_set_hasher.update(INFERRED_TAXONOMY_RULE_SET_DIGEST_DOMAIN);
    rule_set_hasher.update(
        invalid_conversion(
            u32::try_from(input.rules.len()),
            "V4 inferred-taxonomy rule count exceeds uint32",
        )?
        .to_be_bytes(),
    );
    for raw_rule in &input.rules {
        let rule_digest = parse_sha256(&raw_rule.rule_digest)?;
        parse_sha256(&raw_rule.catalog_digest)?;
        let expected_member_bytes = raw_rule.member_count.checked_mul(4).ok_or(invalid(
            "V4 inferred-taxonomy candidate member bytes overflow",
        ))?;
        if previous_digest.is_some_and(|value| rule_digest <= value)
            || raw_rule.member_offset_bytes != expected_offset
            || raw_rule.member_byte_count != expected_member_bytes
        {
            return Err(invalid(
                "V4 inferred-taxonomy rules must be strict and contiguous",
            ));
        }
        expected_offset = expected_offset
            .checked_add(raw_rule.member_byte_count)
            .ok_or(invalid("V4 inferred-taxonomy member range overflows"))?;
        rule_set_hasher.update(rule_digest);
        previous_digest = Some(rule_digest);
    }
    if expected_offset != input.members.byte_count
        || parse_sha256(&input.rule_set_digest)? != rule_set_hasher.finalize().as_slice()
    {
        return Err(invalid("V4 inferred-taxonomy compiler input is incomplete"));
    }
    Ok(())
}

fn reserve_inferred_taxonomy_memory(
    input: &ProviderGraphV4InferredTaxonomyInput,
    admission: &mut ResourceAdmissionTracker,
) -> ProviderGraphV4Result<()> {
    let rule_count = invalid_conversion(
        u64::try_from(input.rules.len()),
        "resource_admission: inferred-taxonomy rule count exceeds uint64",
    )?;
    let member_count = input.members.byte_count / 4;
    let model_member_bytes = member_count
        .checked_mul(ESTIMATED_U32_CAPACITY_BYTES)
        .ok_or(invalid(
            "resource_admission: inferred-taxonomy model bytes overflow",
        ))?;
    let retained_bytes = model_member_bytes
        .checked_add(rule_count.saturating_mul(ESTIMATED_VEC_OWNER_BYTES))
        .ok_or(invalid(
            "resource_admission: inferred-taxonomy model bytes overflow",
        ))?;
    admission.reserve_projection("inferred-taxonomy model", retained_bytes)?;
    admission.reserve_scratch_bytes(
        "authenticated inferred-taxonomy member input",
        input.members.byte_count.max(64 * 1024),
    )
}

pub(super) fn reserve_inferred_taxonomy_projection_memory(
    npi_patterns: &[Vec<u32>],
    input: &V4InferredTaxonomyModel,
    options: &ProviderGraphV4Options,
    admission: &mut ResourceAdmissionTracker,
) -> ProviderGraphV4Result<()> {
    let observe_threshold = options
        .max_online_inferred_taxonomy_candidates
        .checked_add(1)
        .ok_or(invalid("V4 inferred-taxonomy candidate cap overflows"))?;
    let pattern_cap = invalid_conversion(
        u64::try_from(options.max_online_candidate_pattern_projection_members),
        "resource_admission: inferred-taxonomy pattern cap exceeds uint64",
    )?;
    let rule_count = invalid_conversion(
        u64::try_from(input.rules.len()),
        "resource_admission: inferred-taxonomy rule count exceeds uint64",
    )?;
    let member_payload_bytes = input.rules.iter().try_fold(0u64, |total, rule| {
        total
            .checked_add(
                invalid_conversion(
                    u64::try_from(rule.member_keys.len()),
                    "resource_admission: inferred-taxonomy candidate count exceeds uint64",
                )?
                .checked_mul(4)
                .ok_or(invalid(
                    "resource_admission: inferred-taxonomy candidate bytes overflow",
                ))?,
            )
            .ok_or(invalid(
                "resource_admission: inferred-taxonomy candidate bytes overflow",
            ))
    })?;
    let mut retained_pattern_payload_bytes = 0u64;
    let mut maximum_pattern_scratch_members = 0u64;
    let mut pattern_rejected = false;
    for rule in &input.rules {
        if pattern_rejected
            || rule.member_keys.is_empty()
            || rule.member_keys.len() == observe_threshold
        {
            continue;
        }
        let mut associations = 0u64;
        for npi_key in &rule.member_keys {
            let patterns = npi_patterns.get(*npi_key as usize).ok_or(invalid(
                "resource_admission: inferred-taxonomy candidate exceeds pattern scope",
            ))?;
            associations = associations
                .checked_add(invalid_conversion(
                    u64::try_from(patterns.len()),
                    "resource_admission: inferred-taxonomy pattern count exceeds uint64",
                )?)
                .ok_or(invalid(
                    "resource_admission: inferred-taxonomy pattern member count overflows",
                ))?;
            if associations > pattern_cap {
                maximum_pattern_scratch_members =
                    maximum_pattern_scratch_members.max(pattern_cap.saturating_add(1));
                pattern_rejected = true;
                break;
            }
        }
        if !pattern_rejected {
            maximum_pattern_scratch_members = maximum_pattern_scratch_members.max(associations);
            retained_pattern_payload_bytes = retained_pattern_payload_bytes
                .checked_add(
                    associations
                        .checked_mul(ESTIMATED_PATTERN_PAYLOAD_BYTES_PER_MEMBER)
                        .and_then(|value| value.checked_add(48))
                        .ok_or(invalid(
                            "resource_admission: inferred-taxonomy pattern payload bytes overflow",
                        ))?,
                )
                .ok_or(invalid(
                    "resource_admission: inferred-taxonomy pattern payload bytes overflow",
                ))?;
        }
    }
    let projection_bytes = member_payload_bytes
        .checked_mul(2)
        .and_then(|value| {
            value.checked_add(
                rule_count
                    .saturating_mul(2)
                    .saturating_mul(ESTIMATED_INFERRED_TAXONOMY_ROW_BYTES),
            )
        })
        .and_then(|value| value.checked_add(retained_pattern_payload_bytes))
        .ok_or(invalid(
            "resource_admission: inferred-taxonomy simultaneous projection bytes overflow",
        ))?;
    admission.reserve_projection(
        "simultaneous direct/pattern inferred-taxonomy projections",
        projection_bytes,
    )?;
    let pattern_scratch_bytes = maximum_pattern_scratch_members
        .checked_mul(ESTIMATED_PATTERN_POSTING_SCRATCH_BYTES)
        .ok_or(invalid(
            "resource_admission: inferred-taxonomy pattern scratch bytes overflow",
        ))?;
    admission.reserve_scratch_bytes("inferred-taxonomy pattern postings", pattern_scratch_bytes)
}

pub(super) fn read_inferred_taxonomy_model(
    input: &ProviderGraphV4InferredTaxonomyInput,
    scope: &ProviderGraphV4NpiScopeInput,
    npi_count: usize,
    admission: &mut ResourceAdmissionTracker,
) -> ProviderGraphV4Result<V4InferredTaxonomyModel> {
    if input.contract != INFERRED_TAXONOMY_INPUT_CONTRACT
        || input.catalog_contract != INFERRED_TAXONOMY_CATALOG_CONTRACT
        || input.vector_format != INFERRED_TAXONOMY_VECTOR_FORMAT
        || parse_sha256(&input.npi_scope_sha256)? != parse_sha256(&scope.output_sha256)?
        || input.rules.is_empty()
    {
        return Err(invalid(
            "V4 inferred-taxonomy compiler input contract is incompatible",
        ));
    }
    validate_inferred_taxonomy_rule_envelope(input)?;
    let expected_members_digest = parse_sha256(&input.members.sha256)?;
    let mut member_file = File::open(&input.members.path).map_err(|error| {
        invalid(format!(
            "V4 inferred-taxonomy member input is unavailable ({}): {error}",
            input.members.path.display()
        ))
    })?;
    if member_file.metadata()?.len() != input.members.byte_count {
        return Err(invalid(
            "V4 inferred-taxonomy member input byte count changed",
        ));
    }
    let mut authenticated_digest = Sha256::new();
    let mut authentication_buffer = [0u8; 64 * 1024];
    loop {
        let count = member_file.read(&mut authentication_buffer)?;
        if count == 0 {
            break;
        }
        authenticated_digest.update(&authentication_buffer[..count]);
    }
    if authenticated_digest.finalize().as_slice() != expected_members_digest {
        return Err(invalid(
            "V4 inferred-taxonomy member input checksum changed",
        ));
    }
    reserve_inferred_taxonomy_memory(input, admission)?;
    member_file.seek(SeekFrom::Start(0))?;
    let member_len = invalid_conversion(
        usize::try_from(input.members.byte_count),
        "V4 inferred-taxonomy member input exceeds addressable memory",
    )?;
    let mut member_bytes = vec![0u8; member_len];
    member_file.read_exact(&mut member_bytes)?;
    if Sha256::digest(&member_bytes).as_slice() != expected_members_digest {
        return Err(invalid(
            "V4 inferred-taxonomy member input changed after authentication",
        ));
    }
    let mut trailing = [0u8; 1];
    if member_file.read(&mut trailing)? != 0 {
        return Err(invalid(
            "V4 inferred-taxonomy member input grew after authentication",
        ));
    }
    let mut rules = Vec::with_capacity(input.rules.len());
    let mut previous_digest = None;
    let mut expected_offset = 0u64;
    let mut rule_set_hasher = Sha256::new();
    rule_set_hasher.update(INFERRED_TAXONOMY_RULE_SET_DIGEST_DOMAIN);
    rule_set_hasher.update(
        invalid_conversion(
            u32::try_from(input.rules.len()),
            "V4 inferred-taxonomy rule count exceeds uint32",
        )?
        .to_be_bytes(),
    );
    for raw_rule in &input.rules {
        let rule_digest = parse_sha256(&raw_rule.rule_digest)?;
        let catalog_digest = parse_sha256(&raw_rule.catalog_digest)?;
        let expected_member_bytes = raw_rule.member_count.checked_mul(4).ok_or(invalid(
            "V4 inferred-taxonomy candidate member bytes overflow",
        ))?;
        if previous_digest.is_some_and(|value| rule_digest <= value)
            || raw_rule.member_offset_bytes != expected_offset
            || raw_rule.member_byte_count != expected_member_bytes
        {
            return Err(invalid(
                "V4 inferred-taxonomy rules must be strict and contiguous",
            ));
        }
        let start = invalid_conversion(
            usize::try_from(raw_rule.member_offset_bytes),
            "V4 inferred-taxonomy member offset exceeds addressable memory",
        )?;
        let end = invalid_conversion(
            usize::try_from(
                raw_rule
                    .member_offset_bytes
                    .checked_add(raw_rule.member_byte_count)
                    .ok_or(invalid("V4 inferred-taxonomy member range overflows"))?,
            ),
            "V4 inferred-taxonomy member range exceeds addressable memory",
        )?;
        let members = strict_u32le_members(
            member_bytes.get(start..end).ok_or(invalid(
                "V4 inferred-taxonomy member range is outside its artifact",
            ))?,
            npi_count,
        )?;
        if members.len() as u64 != raw_rule.member_count {
            return Err(invalid(
                "V4 inferred-taxonomy candidate member count changed",
            ));
        }
        rule_set_hasher.update(rule_digest);
        rules.push(V4InferredTaxonomyRule {
            rule_digest,
            catalog_digest,
            member_keys: members,
        });
        expected_offset = end as u64;
        previous_digest = Some(rule_digest);
    }
    if expected_offset != input.members.byte_count
        || parse_sha256(&input.rule_set_digest)? != rule_set_hasher.finalize().as_slice()
    {
        return Err(invalid("V4 inferred-taxonomy compiler input is incomplete"));
    }
    Ok(V4InferredTaxonomyModel { rules })
}

fn inferred_taxonomy_member_digest(
    rule_digest: &[u8; 32],
    member_payload: &[u8],
) -> ProviderGraphV4Result<[u8; 32]> {
    if !member_payload.len().is_multiple_of(4) {
        return Err(invalid(
            "V4 inferred-taxonomy candidate member payload is misaligned",
        ));
    }
    let mut digest = Sha256::new();
    digest.update(INFERRED_TAXONOMY_MEMBER_DIGEST_DOMAIN);
    digest.update(rule_digest);
    digest.update((member_payload.len() as u64 / 4).to_be_bytes());
    digest.update(member_payload);
    Ok(digest.finalize().into())
}

fn inferred_taxonomy_pattern_digest(
    rule_digest: &[u8; 32],
    representation: &str,
    pattern_count: u32,
    pattern_member_count: u64,
    pattern_payload: &[u8],
) -> ProviderGraphV4Result<[u8; 32]> {
    let representation_bytes = representation.as_bytes();
    let mut digest = Sha256::new();
    digest.update(INFERRED_TAXONOMY_PATTERN_MEMBER_DIGEST_DOMAIN);
    digest.update(rule_digest);
    digest.update(
        invalid_conversion(
            u16::try_from(representation_bytes.len()),
            "V4 inferred-taxonomy representation exceeds uint16",
        )?
        .to_be_bytes(),
    );
    digest.update(representation_bytes);
    digest.update(u64::from(pattern_count).to_be_bytes());
    digest.update(pattern_member_count.to_be_bytes());
    digest.update((pattern_payload.len() as u64).to_be_bytes());
    digest.update(pattern_payload);
    Ok(digest.finalize().into())
}

fn pack_pattern_postings(
    postings: &BTreeMap<u32, Vec<u32>>,
    member_count: u64,
) -> ProviderGraphV4Result<Vec<u8>> {
    if postings.is_empty() {
        return Ok(Vec::new());
    }
    let mut payload = Vec::new();
    payload.extend_from_slice(INFERRED_TAXONOMY_PATTERN_PAYLOAD_MAGIC);
    payload.extend_from_slice(&INFERRED_TAXONOMY_PATTERN_PAYLOAD_VERSION.to_le_bytes());
    payload.extend_from_slice(
        &invalid_conversion(
            u32::try_from(postings.len()),
            "V4 inferred-taxonomy pattern count exceeds uint32",
        )?
        .to_le_bytes(),
    );
    payload.extend_from_slice(&member_count.to_le_bytes());
    for (pattern_key, npi_keys) in postings {
        if npi_keys.is_empty() {
            return Err(invalid("V4 inferred-taxonomy pattern posting is empty"));
        }
        payload.extend_from_slice(&pattern_key.to_le_bytes());
        payload.extend_from_slice(
            &invalid_conversion(
                u32::try_from(npi_keys.len()),
                "V4 inferred-taxonomy pattern posting exceeds uint32",
            )?
            .to_le_bytes(),
        );
        for npi_key in npi_keys {
            payload.extend_from_slice(&npi_key.to_le_bytes());
        }
    }
    Ok(payload)
}

fn candidate_row_encoded_bytes(row: &V4InferredTaxonomyRow) -> ProviderGraphV4Result<u64> {
    copy_row_encoded_bytes(&[
        32,
        INFERRED_TAXONOMY_CATALOG_CONTRACT.len(),
        32,
        INFERRED_TAXONOMY_VECTOR_FORMAT.len(),
        4,
        32,
        row.member_keys.len(),
        row.representation.len(),
        row.observe_reason.map_or(0, str::len),
        row.observe_count_lower_bound.map_or(0, |_| 8),
        4,
        8,
        8,
        32,
        row.pattern_member_payload.len(),
    ])
}

pub(super) fn inferred_taxonomy_projection(
    npi_patterns: &[Vec<u32>],
    input: &V4InferredTaxonomyModel,
    layout: ProviderGraphV4Layout,
    options: &ProviderGraphV4Options,
) -> ProviderGraphV4Result<V4InferredTaxonomyProjection> {
    let mut rows = Vec::with_capacity(input.rules.len());
    let mut encoded_bytes = (PG_COPY_HEADER.len() + 2) as u64;
    for rule in &input.rules {
        let observe_threshold = options
            .max_online_inferred_taxonomy_candidates
            .checked_add(1)
            .ok_or(invalid("V4 inferred-taxonomy candidate cap overflows"))?;
        if rule.member_keys.len() > observe_threshold {
            return Err(invalid(
                "V4 inferred-taxonomy candidate witness exceeds its bounded cap",
            ));
        }
        let mut member_payload = Vec::with_capacity(rule.member_keys.len() * 4);
        for npi_key in &rule.member_keys {
            member_payload.extend_from_slice(&npi_key.to_le_bytes());
        }
        let mut representation = INFERRED_TAXONOMY_DIRECT_REPRESENTATION;
        let mut observe_reason = None;
        let mut observe_count_lower_bound = None;
        let mut pattern_count = 0u32;
        let mut pattern_member_count = 0u64;
        let mut pattern_payload = Vec::new();
        if rule.member_keys.len() == observe_threshold {
            representation = INFERRED_TAXONOMY_OBSERVE_REPRESENTATION;
            observe_reason = Some(INFERRED_TAXONOMY_CANDIDATE_CAP_REASON);
            observe_count_lower_bound = Some(observe_threshold as u64);
        } else if layout == ProviderGraphV4Layout::Pattern && !rule.member_keys.is_empty() {
            let mut postings = BTreeMap::<u32, Vec<u32>>::new();
            for npi_key in &rule.member_keys {
                let patterns = npi_patterns.get(*npi_key as usize).ok_or(invalid(
                    "V4 inferred-taxonomy candidate exceeds pattern scope",
                ))?;
                if patterns.is_empty() {
                    return Err(invalid(
                        "V4 inferred-taxonomy candidate has no pattern evidence",
                    ));
                }
                for pattern_key in patterns {
                    pattern_member_count = pattern_member_count.checked_add(1).ok_or(invalid(
                        "V4 inferred-taxonomy pattern member count overflows",
                    ))?;
                    if pattern_member_count
                        > options.max_online_candidate_pattern_projection_members as u64
                    {
                        return Ok(V4InferredTaxonomyProjection {
                            rows: Vec::new(),
                            encoded_bytes: 0,
                            eligible: false,
                            rejection: Some(V4InferredTaxonomyRejection {
                                reason: INFERRED_TAXONOMY_PATTERN_CAP_REASON,
                                rule_digest: rule.rule_digest,
                                observed_count: pattern_member_count,
                                cap: options.max_online_candidate_pattern_projection_members as u64,
                            }),
                        });
                    }
                    postings.entry(*pattern_key).or_default().push(*npi_key);
                }
            }
            pattern_count = invalid_conversion(
                u32::try_from(postings.len()),
                "V4 inferred-taxonomy pattern count exceeds uint32",
            )?;
            pattern_payload = pack_pattern_postings(&postings, pattern_member_count)?;
            representation = INFERRED_TAXONOMY_PATTERN_REPRESENTATION;
        }
        let row = V4InferredTaxonomyRow {
            rule_digest: rule.rule_digest,
            catalog_digest: rule.catalog_digest,
            member_digest: inferred_taxonomy_member_digest(&rule.rule_digest, &member_payload)?,
            member_keys: member_payload,
            representation,
            observe_reason,
            observe_count_lower_bound,
            pattern_count,
            pattern_member_count,
            pattern_member_digest: inferred_taxonomy_pattern_digest(
                &rule.rule_digest,
                representation,
                pattern_count,
                pattern_member_count,
                &pattern_payload,
            )?,
            pattern_member_payload: pattern_payload,
        };
        encoded_bytes = encoded_bytes
            .checked_add(candidate_row_encoded_bytes(&row)?)
            .ok_or(invalid(
                "V4 inferred-taxonomy candidate encoded bytes overflow",
            ))?;
        rows.push(row);
    }
    Ok(V4InferredTaxonomyProjection {
        rows,
        encoded_bytes,
        eligible: true,
        rejection: None,
    })
}

pub(super) fn emit_inferred_taxonomy_candidates(
    path: &Path,
    projection: &V4InferredTaxonomyProjection,
    ownership: &mut OutputOwnership,
) -> ProviderGraphV4Result<()> {
    if !projection.eligible {
        return Err(invalid(projection.rejection.as_ref().map_or(
            "V4 inferred-taxonomy projection is ineligible",
            |value| value.reason,
        )));
    }
    let mut output = PgCopyFileWriter::create_tracked(path, ownership)?;
    for row in &projection.rows {
        let member_count = invalid_conversion(
            i32::try_from(row.member_keys.len() / 4),
            "V4 inferred-taxonomy candidate count exceeds int32",
        )?;
        let pattern_count = invalid_conversion(
            i32::try_from(row.pattern_count),
            "V4 inferred-taxonomy pattern count exceeds int32",
        )?;
        let pattern_member_count = invalid_conversion(
            i64::try_from(row.pattern_member_count),
            "V4 inferred-taxonomy pattern member count exceeds int64",
        )?;
        let pattern_member_bytes = invalid_conversion(
            i64::try_from(row.pattern_member_payload.len()),
            "V4 inferred-taxonomy pattern payload exceeds int64",
        )?;
        let observe_count_lower_bound = row
            .observe_count_lower_bound
            .map(|value| {
                invalid_conversion(
                    i64::try_from(value),
                    "V4 inferred-taxonomy observe count exceeds int64",
                )
                .map(i64::to_be_bytes)
            })
            .transpose()?;
        output.row_nullable(&[
            Some(&row.rule_digest),
            Some(INFERRED_TAXONOMY_CATALOG_CONTRACT.as_bytes()),
            Some(&row.catalog_digest),
            Some(INFERRED_TAXONOMY_VECTOR_FORMAT.as_bytes()),
            Some(&member_count.to_be_bytes()),
            Some(&row.member_digest),
            Some(&row.member_keys),
            Some(row.representation.as_bytes()),
            row.observe_reason.map(str::as_bytes),
            observe_count_lower_bound.as_ref().map(<[u8; 8]>::as_slice),
            Some(&pattern_count.to_be_bytes()),
            Some(&pattern_member_count.to_be_bytes()),
            Some(&pattern_member_bytes.to_be_bytes()),
            Some(&row.pattern_member_digest),
            Some(&row.pattern_member_payload),
        ])?;
    }
    output.finish()
}
