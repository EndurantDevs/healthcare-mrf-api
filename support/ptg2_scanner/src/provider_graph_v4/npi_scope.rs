use super::*;

fn validate_scope_shard<'a>(
    descriptor: &'a V4ProviderGraphShardDescriptor,
    seen_shards: &mut HashSet<String>,
) -> ProviderGraphV4Result<(
    &'a V4NpiScopeArtifactDescriptor,
    &'a V4MembershipArtifactDescriptor,
)> {
    let shard_id = descriptor.shard_id.trim();
    if shard_id.is_empty()
        || descriptor.shard_id != shard_id
        || !seen_shards.insert(shard_id.to_owned())
    {
        return Err(invalid(
            "V4 provider graph shard IDs must be non-empty and unique",
        ));
    }
    for (label, source, alias) in [
        (
            "membership",
            descriptor
                .provider_npi_group
                .metadata
                .source_shard_id
                .as_deref()
                .map(str::trim),
            descriptor
                .provider_npi_group
                .metadata
                .shard_id
                .as_deref()
                .map(str::trim),
        ),
        (
            "NPI scope",
            descriptor
                .provider_npi_scope
                .metadata
                .source_shard_id
                .as_deref()
                .map(str::trim),
            descriptor
                .provider_npi_scope
                .metadata
                .shard_id
                .as_deref()
                .map(str::trim),
        ),
    ] {
        if source.is_some() && alias.is_some() && source != alias {
            return Err(invalid(format!("V4 {label} has contradictory shard IDs")));
        }
        if source.or(alias).is_some_and(|value| value != shard_id) {
            return Err(invalid(format!(
                "V4 {label} shard ID does not match bundle {shard_id}"
            )));
        }
    }
    Ok((
        &descriptor.provider_npi_scope,
        &descriptor.provider_npi_group,
    ))
}

pub(super) fn npi_scope_binding_digest(
    metadata: &V4NpiScopeMetadata,
) -> ProviderGraphV4Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(NPI_SCOPE_BINDING_HASH_DOMAIN);
    update_length_prefixed(&mut digest, metadata.record_format.as_bytes())?;
    digest.update(parse_sha256(&metadata.sha256)?);
    digest.update(metadata.byte_count.to_be_bytes());
    digest.update(metadata.row_count.to_be_bytes());
    digest.update(parse_sha256(&metadata.provider_npi_group_sha256)?);
    update_length_prefixed(
        &mut digest,
        metadata.provider_npi_group_record_format.as_bytes(),
    )?;
    digest.update(metadata.provider_npi_group_byte_count.to_be_bytes());
    digest.update(metadata.provider_npi_group_owner_count.to_be_bytes());
    digest.update(metadata.provider_npi_group_member_count.to_be_bytes());
    digest.update(
        metadata
            .provider_npi_group_member_global_count
            .to_be_bytes(),
    );
    Ok(digest.finalize().into())
}

pub(super) fn npi_scope_shard_binding_digest(
    metadata: &V4NpiScopeMetadata,
    shard_id: &str,
) -> ProviderGraphV4Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN);
    digest.update(parse_sha256(&metadata.binding_sha256)?);
    update_length_prefixed(&mut digest, shard_id.as_bytes())?;
    Ok(digest.finalize().into())
}

fn reciprocal_npi_scope_member_global_count(
    reciprocal: &V4MembershipArtifactDescriptor,
) -> ProviderGraphV4Result<u64> {
    if reciprocal.metadata.record_format != DENSE_FORMAT {
        return Err(invalid(
            "V4 provider NPI scope reciprocal graph must use the dense format",
        ));
    }
    reciprocal.metadata.member_global_count.ok_or_else(|| {
        invalid("V4 provider NPI scope reciprocal graph must declare its global member count")
    })
}

pub(super) struct ValidatedNpiScopeArtifact {
    pub(super) reader: BufReader<File>,
    pub(super) remaining_rows: u64,
    pub(super) previous_npi: u64,
    pub(super) finished: bool,
}

impl ValidatedNpiScopeArtifact {
    pub(super) fn open(
        descriptor: &V4NpiScopeArtifactDescriptor,
        reciprocal: &V4MembershipArtifactDescriptor,
        shard_id: &str,
    ) -> ProviderGraphV4Result<Self> {
        let metadata = &descriptor.metadata;
        let reciprocal_member_global_count = reciprocal_npi_scope_member_global_count(reciprocal)?;
        if metadata.record_format != NPI_SCOPE_ARTIFACT_FORMAT
            || metadata.binding_contract != NPI_SCOPE_BINDING_CONTRACT
            || metadata.shard_binding_contract != NPI_SCOPE_SHARD_BINDING_CONTRACT
            || metadata.retention_contract != NPI_SCOPE_RETENTION_CONTRACT
            || metadata.provider_npi_group_sha256 != reciprocal.metadata.sha256
            || metadata.provider_npi_group_record_format != reciprocal.metadata.record_format
            || metadata.provider_npi_group_byte_count != reciprocal.metadata.byte_count
            || metadata.provider_npi_group_owner_count != reciprocal.metadata.owner_count
            || metadata.provider_npi_group_member_count != reciprocal.metadata.member_count
            || metadata.provider_npi_group_member_global_count != reciprocal_member_global_count
            || metadata.row_count != reciprocal.metadata.owner_count
            || parse_sha256(&metadata.binding_sha256)? != npi_scope_binding_digest(metadata)?
            || parse_sha256(&metadata.shard_binding_sha256)?
                != npi_scope_shard_binding_digest(metadata, shard_id)?
        {
            return Err(invalid(
                "V4 provider NPI scope binding does not match its reciprocal graph",
            ));
        }
        let expected_bytes = (PG_COPY_HEADER.len() as u64)
            .checked_add(
                metadata
                    .row_count
                    .checked_mul(14)
                    .ok_or(invalid("V4 provider NPI scope byte count overflows"))?,
            )
            .and_then(|value| value.checked_add(2))
            .ok_or(invalid("V4 provider NPI scope byte count overflows"))?;
        let path_metadata = fs::symlink_metadata(&descriptor.path)?;
        if path_metadata.file_type().is_symlink()
            || !path_metadata.is_file()
            || path_metadata.len() != metadata.byte_count
            || metadata.byte_count != expected_bytes
        {
            return Err(invalid("V4 provider NPI scope artifact changed"));
        }
        let mut file = File::open(&descriptor.path)?;
        let mut hasher = Sha256::new();
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        if parse_sha256(&metadata.sha256)? != hasher.finalize().as_slice() {
            return Err(invalid("V4 provider NPI scope checksum changed"));
        }
        file.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(file);
        let mut header = vec![0u8; PG_COPY_HEADER.len()];
        reader
            .read_exact(&mut header)
            .map_err(|_| invalid("V4 provider NPI scope header is truncated"))?;
        if header != PG_COPY_HEADER {
            return Err(invalid("V4 provider NPI scope header is invalid"));
        }
        Ok(Self {
            reader,
            remaining_rows: metadata.row_count,
            previous_npi: 0,
            finished: false,
        })
    }

    pub(super) fn next_npi(&mut self) -> ProviderGraphV4Result<Option<u64>> {
        if self.remaining_rows == 0 {
            if !self.finished {
                let mut trailer = [0u8; 2];
                self.reader
                    .read_exact(&mut trailer)
                    .map_err(|_| invalid("V4 provider NPI scope trailer is truncated"))?;
                let mut extra = [0u8; 1];
                if trailer != (-1i16).to_be_bytes() || self.reader.read(&mut extra)? != 0 {
                    return Err(invalid("V4 provider NPI scope trailer is invalid"));
                }
                self.finished = true;
            }
            return Ok(None);
        }
        let mut row = [0u8; 14];
        self.reader
            .read_exact(&mut row)
            .map_err(|_| invalid("V4 provider NPI scope row is truncated"))?;
        if row[..2] != 1i16.to_be_bytes() {
            return Err(invalid(
                "V4 provider NPI scope row has an invalid field count",
            ));
        }
        if row[2..6] != 8i32.to_be_bytes() {
            return Err(invalid(
                "V4 provider NPI scope source NPI has an invalid width",
            ));
        }
        let npi = u64::from_be_bytes(row[6..].try_into().expect("source NPI width"));
        if !(MIN_NPI..=MAX_NPI).contains(&npi) || npi <= self.previous_npi {
            return Err(invalid(
                "V4 provider NPI scope rows must contain strict sorted ten-digit NPIs",
            ));
        }
        self.previous_npi = npi;
        self.remaining_rows -= 1;
        Ok(Some(npi))
    }
}

fn extract_provider_graph_v4_npi_scope_inner(
    shards: &[V4ProviderGraphShardDescriptor],
    output_path: &Path,
) -> ProviderGraphV4Result<ProviderGraphV4NpiScopeSummary> {
    extract_provider_graph_v4_npi_scope_inner_with_hook(shards, output_path, |_| {})
}

pub(super) fn npi_scope_auth_worker_count(
    available_parallelism: usize,
    shard_count: usize,
) -> usize {
    available_parallelism
        .min(MAX_NPI_SCOPE_AUTH_WORKERS)
        .min(shard_count)
        .max(1)
}

pub(super) fn extract_provider_graph_v4_npi_scope_inner_with_hook(
    shards: &[V4ProviderGraphShardDescriptor],
    output_path: &Path,
    after_output_flush: impl FnOnce(&Path),
) -> ProviderGraphV4Result<ProviderGraphV4NpiScopeSummary> {
    if shards.is_empty() {
        return Err(invalid("V4 provider graph requires at least one shard"));
    }
    let mut ordered = shards.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.shard_id.cmp(&right.shard_id));
    let mut seen_shards = HashSet::new();
    let mut scope_inputs = Vec::with_capacity(ordered.len());
    let mut input_digest = Sha256::new();
    input_digest.update(NPI_SCOPE_INPUT_HASH_DOMAIN);
    let mut input_byte_count = 0u64;
    let mut source_owner_count = 0u64;
    for descriptor in ordered {
        let (scope_descriptor, reciprocal_descriptor) =
            validate_scope_shard(descriptor, &mut seen_shards)?;
        scope_inputs.push((descriptor, scope_descriptor, reciprocal_descriptor));
    }
    let worker_count = npi_scope_auth_worker_count(
        std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1),
        scope_inputs.len(),
    );
    let worker_pool = rayon::ThreadPoolBuilder::new()
        .num_threads(worker_count)
        .thread_name(|index| format!("ptg2-v4-npi-auth-{index}"))
        .build()
        .map_err(io::Error::other)?;
    let opened = worker_pool.install(|| {
        scope_inputs
            .par_iter()
            .map(|(descriptor, scope_descriptor, reciprocal_descriptor)| {
                ValidatedNpiScopeArtifact::open(
                    scope_descriptor,
                    reciprocal_descriptor,
                    &descriptor.shard_id,
                )
            })
            .collect::<Vec<_>>()
    });
    let mut artifacts = opened
        .into_iter()
        .collect::<ProviderGraphV4Result<Vec<_>>>()?;
    for (descriptor, scope_descriptor, _reciprocal_descriptor) in scope_inputs {
        input_byte_count = input_byte_count
            .checked_add(scope_descriptor.metadata.byte_count)
            .ok_or(invalid("V4 NPI scope input byte count overflows"))?;
        source_owner_count = source_owner_count
            .checked_add(scope_descriptor.metadata.row_count)
            .ok_or(invalid("V4 NPI scope source owner count overflows"))?;
        update_length_prefixed(&mut input_digest, descriptor.shard_id.as_bytes())?;
        input_digest.update(parse_sha256(&scope_descriptor.metadata.sha256)?);
        input_digest.update(scope_descriptor.metadata.byte_count.to_be_bytes());
        input_digest.update(scope_descriptor.metadata.row_count.to_be_bytes());
        input_digest.update(parse_sha256(&scope_descriptor.metadata.binding_sha256)?);
    }

    let mut heap = BinaryHeap::new();
    for (artifact_index, artifact) in artifacts.iter_mut().enumerate() {
        if let Some(npi) = artifact.next_npi()? {
            heap.push(Reverse((npi, artifact_index)));
        }
    }
    let mut output = PgCopyFileWriter::create(output_path)?;
    let mut previous_npi = None;
    let mut row_count = 0u64;
    while let Some(Reverse((npi, artifact_index))) = heap.pop() {
        if previous_npi != Some(npi) {
            let key = invalid_conversion(
                i32::try_from(row_count),
                "V4 NPI scope row count exceeds int32",
            )?;
            let npi = invalid_conversion(i64::try_from(npi), "V4 NPI exceeds int64")?;
            output.npi_scope_row(key, npi)?;
            row_count = row_count
                .checked_add(1)
                .ok_or(invalid("V4 NPI scope row count overflows"))?;
            previous_npi = Some(npi as u64);
        }
        if let Some(next_npi) = artifacts[artifact_index].next_npi()? {
            heap.push(Reverse((next_npi, artifact_index)));
        }
    }
    for artifact in &mut artifacts {
        if artifact.next_npi()?.is_some() {
            return Err(invalid("V4 provider NPI scope merge is incomplete"));
        }
    }
    let (output_byte_count, output_sha256) =
        output.finish_and_digest_with_hook(after_output_flush)?;
    Ok(ProviderGraphV4NpiScopeSummary {
        format: NPI_SCOPE_FORMAT.to_owned(),
        row_count,
        source_owner_count,
        input_byte_count,
        input_sha256: hex(&input_digest.finalize()),
        output_byte_count,
        output_sha256: hex(&output_sha256),
        output_path: output_path.to_path_buf(),
    })
}

/// Extract the exact sorted snapshot NPI universe from authenticated reciprocal
/// NPI-to-group factor owners without loading their member edges.
pub fn extract_provider_graph_v4_npi_scope(
    shards: &[V4ProviderGraphShardDescriptor],
    output_path: impl AsRef<Path>,
) -> ProviderGraphV4Result<ProviderGraphV4NpiScopeSummary> {
    let output_path = output_path.as_ref();
    if fs::symlink_metadata(output_path).is_ok() {
        return Err(invalid(format!(
            "V4 NPI scope output already exists: {}",
            output_path.display()
        )));
    }
    extract_provider_graph_v4_npi_scope_inner(shards, output_path)
}

pub(super) fn expected_npi_scope_input_identity(
    shards: &[V4ProviderGraphShardDescriptor],
) -> ProviderGraphV4Result<(u64, u64, [u8; 32])> {
    if shards.is_empty() {
        return Err(invalid("V4 provider graph requires at least one shard"));
    }
    let mut ordered = shards.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| left.shard_id.cmp(&right.shard_id));
    let mut seen_shards = HashSet::new();
    let mut input_byte_count = 0u64;
    let mut source_owner_count = 0u64;
    let mut input_digest = Sha256::new();
    input_digest.update(NPI_SCOPE_INPUT_HASH_DOMAIN);
    for descriptor in ordered {
        let (artifact, reciprocal) = validate_scope_shard(descriptor, &mut seen_shards)?;
        let reciprocal_member_global_count = reciprocal_npi_scope_member_global_count(reciprocal)?;
        if artifact.metadata.record_format != NPI_SCOPE_ARTIFACT_FORMAT
            || artifact.metadata.binding_contract != NPI_SCOPE_BINDING_CONTRACT
            || artifact.metadata.shard_binding_contract != NPI_SCOPE_SHARD_BINDING_CONTRACT
            || artifact.metadata.retention_contract != NPI_SCOPE_RETENTION_CONTRACT
            || artifact.metadata.provider_npi_group_sha256 != reciprocal.metadata.sha256
            || artifact.metadata.provider_npi_group_record_format
                != reciprocal.metadata.record_format
            || artifact.metadata.provider_npi_group_byte_count != reciprocal.metadata.byte_count
            || artifact.metadata.provider_npi_group_owner_count != reciprocal.metadata.owner_count
            || artifact.metadata.provider_npi_group_member_count != reciprocal.metadata.member_count
            || artifact.metadata.provider_npi_group_member_global_count
                != reciprocal_member_global_count
            || artifact.metadata.row_count != reciprocal.metadata.owner_count
            || parse_sha256(&artifact.metadata.binding_sha256)?
                != npi_scope_binding_digest(&artifact.metadata)?
            || parse_sha256(&artifact.metadata.shard_binding_sha256)?
                != npi_scope_shard_binding_digest(&artifact.metadata, &descriptor.shard_id)?
        {
            return Err(invalid(
                "V4 provider NPI scope binding does not match its reciprocal graph",
            ));
        }
        input_byte_count = input_byte_count
            .checked_add(artifact.metadata.byte_count)
            .ok_or(invalid("V4 NPI scope input byte count overflows"))?;
        source_owner_count = source_owner_count
            .checked_add(artifact.metadata.row_count)
            .ok_or(invalid("V4 NPI scope source owner count overflows"))?;
        update_length_prefixed(&mut input_digest, descriptor.shard_id.as_bytes())?;
        input_digest.update(parse_sha256(&artifact.metadata.sha256)?);
        input_digest.update(artifact.metadata.byte_count.to_be_bytes());
        input_digest.update(artifact.metadata.row_count.to_be_bytes());
        input_digest.update(parse_sha256(&artifact.metadata.binding_sha256)?);
    }
    Ok((
        input_byte_count,
        source_owner_count,
        input_digest.finalize().into(),
    ))
}

pub(super) fn validate_npi_scope_input(
    shards: &[V4ProviderGraphShardDescriptor],
    input: &ProviderGraphV4NpiScopeInput,
    model_npis: &[u64],
) -> ProviderGraphV4Result<()> {
    validate_npi_scope_input_with_hook(shards, input, model_npis, |_| {})
}

pub(super) fn validate_npi_scope_input_with_hook(
    shards: &[V4ProviderGraphShardDescriptor],
    input: &ProviderGraphV4NpiScopeInput,
    model_npis: &[u64],
    after_open: impl FnOnce(&Path),
) -> ProviderGraphV4Result<()> {
    let (input_byte_count, source_owner_count, input_digest) =
        expected_npi_scope_input_identity(shards)?;
    if input.format != NPI_SCOPE_FORMAT
        || input.input_byte_count != input_byte_count
        || input.source_owner_count != source_owner_count
        || parse_sha256(&input.input_sha256)? != input_digest
        || input.row_count != model_npis.len() as u64
    {
        return Err(invalid("V4 NPI scope prepass identity changed"));
    }
    let path_metadata = fs::symlink_metadata(&input.output_path)?;
    if path_metadata.file_type().is_symlink()
        || !path_metadata.is_file()
        || path_metadata.len() != input.output_byte_count
    {
        return Err(invalid("V4 NPI scope prepass artifact changed"));
    }
    let path_identity = OutputFileIdentity::from_metadata(&path_metadata)?;
    let file = File::open(&input.output_path)?;
    let descriptor_metadata = file.metadata()?;
    if descriptor_metadata.len() != input.output_byte_count
        || !path_identity.matches_metadata(&descriptor_metadata)
    {
        return Err(invalid("V4 NPI scope prepass artifact changed"));
    }
    after_open(&input.output_path);
    let mut reader = BufReader::new(file);
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = reader.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
    }
    if parse_sha256(&input.output_sha256)? != digest.finalize().as_slice() {
        return Err(invalid("V4 NPI scope prepass checksum changed"));
    }
    reader.seek(SeekFrom::Start(0))?;
    let rows = read_npi_scope_copy_reader(&mut reader)?;
    let final_metadata = reader.get_ref().metadata()?;
    let current_path_metadata = fs::symlink_metadata(&input.output_path)?;
    if final_metadata.len() != input.output_byte_count
        || current_path_metadata.len() != input.output_byte_count
        || current_path_metadata.file_type().is_symlink()
        || !path_identity.matches_metadata(&final_metadata)
        || !path_identity.matches_metadata(&current_path_metadata)
    {
        return Err(invalid("V4 NPI scope prepass artifact changed"));
    }
    if rows.len() != model_npis.len()
        || rows
            .iter()
            .zip(model_npis)
            .any(|((key, npi), expected_npi)| {
                *key as usize >= model_npis.len() || *npi != *expected_npi
            })
    {
        return Err(invalid(
            "V4 NPI scope prepass differs from the complete graph model",
        ));
    }
    Ok(())
}

fn read_copy_i32(reader: &mut BufReader<File>, label: &'static str) -> ProviderGraphV4Result<i32> {
    let mut bytes = [0u8; 4];
    reader
        .read_exact(&mut bytes)
        .map_err(|_| invalid(format!("V4 NPI scope {label} is truncated")))?;
    Ok(i32::from_be_bytes(bytes))
}

fn read_copy_field<const N: usize>(
    reader: &mut BufReader<File>,
    label: &'static str,
) -> ProviderGraphV4Result<[u8; N]> {
    let length = read_copy_i32(reader, label)?;
    if length != N as i32 {
        return Err(invalid(format!(
            "V4 NPI scope {label} has an invalid width"
        )));
    }
    let mut value = [0u8; N];
    reader
        .read_exact(&mut value)
        .map_err(|_| invalid(format!("V4 NPI scope {label} is truncated")))?;
    Ok(value)
}

#[cfg(test)]
pub(super) fn read_npi_scope_copy(path: &Path) -> ProviderGraphV4Result<Vec<(u32, u64)>> {
    let mut reader = BufReader::new(File::open(path)?);
    read_npi_scope_copy_reader(&mut reader)
}

fn read_npi_scope_copy_reader(
    reader: &mut BufReader<File>,
) -> ProviderGraphV4Result<Vec<(u32, u64)>> {
    let mut header = vec![0u8; PG_COPY_HEADER.len()];
    reader
        .read_exact(&mut header)
        .map_err(|_| invalid("V4 NPI scope COPY header is truncated"))?;
    if header != PG_COPY_HEADER {
        return Err(invalid("V4 NPI scope COPY header is invalid"));
    }
    let mut rows = Vec::new();
    loop {
        let mut field_count_bytes = [0u8; 2];
        reader
            .read_exact(&mut field_count_bytes)
            .map_err(|_| invalid("V4 NPI scope COPY row header is truncated"))?;
        let field_count = i16::from_be_bytes(field_count_bytes);
        if field_count == -1 {
            let mut trailing = [0u8; 1];
            if reader.read(&mut trailing)? != 0 {
                return Err(invalid("V4 NPI scope COPY has trailing bytes"));
            }
            break;
        }
        if field_count != 2 {
            return Err(invalid("V4 NPI scope COPY row must have two fields"));
        }
        let key = i32::from_be_bytes(read_copy_field::<4>(reader, "key")?);
        let npi = i64::from_be_bytes(read_copy_field::<8>(reader, "NPI")?);
        if key < 0 || !(MIN_NPI..=MAX_NPI).contains(&(npi as u64)) {
            return Err(invalid("V4 NPI scope COPY row is outside its domain"));
        }
        let key = key as u32;
        let npi = npi as u64;
        if key as usize != rows.len()
            || rows
                .last()
                .is_some_and(|(_, previous_npi)| npi <= *previous_npi)
        {
            return Err(invalid(
                "V4 NPI scope COPY rows must be dense and NPI-sorted",
            ));
        }
        rows.push((key, npi));
    }
    Ok(rows)
}
