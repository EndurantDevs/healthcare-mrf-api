use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) struct OwnerRecord {
    pub(super) owner: GlobalId,
    pub(super) member_offset: u64,
    pub(super) member_count: u32,
}

pub(super) struct ValidatedArtifact {
    pub(super) _file: File,
    pub(super) bytes: Mmap,
    pub(super) owner_count: u64,
    pub(super) member_count: u64,
    pub(super) member_global_count: u64,
    pub(super) index_start: usize,
    pub(super) dictionary_start: usize,
    pub(super) members_start: usize,
    pub(super) dense: bool,
    pub(super) byte_count: u64,
    pub(super) sha256: [u8; 32],
}

impl ValidatedArtifact {
    pub(super) fn open(descriptor: &V4MembershipArtifactDescriptor) -> ProviderGraphV4Result<Self> {
        let expected_digest = parse_sha256(&descriptor.metadata.sha256)?;
        let file = match File::open(&descriptor.path) {
            Ok(file) => file,
            Err(error) => {
                return Err(invalid(format!(
                    "V4 membership sidecar is unavailable ({}): {error}",
                    descriptor.path.display()
                )));
            }
        };
        let observed_size = file.metadata()?.len();
        if observed_size != descriptor.metadata.byte_count {
            return Err(invalid(format!(
                "V4 membership byte count mismatch for {}: expected {}, got {}",
                descriptor.path.display(),
                descriptor.metadata.byte_count,
                observed_size
            )));
        }
        // SAFETY: completed scanner sidecars are immutable for the conversion.
        let bytes = unsafe { MmapOptions::new().map(&file)? };
        let observed_digest: [u8; 32] = Sha256::digest(&bytes).into();
        if observed_digest != expected_digest {
            return Err(invalid(format!(
                "V4 membership checksum mismatch: {}",
                descriptor.path.display()
            )));
        }
        if bytes.len() < 8 {
            return Err(invalid("V4 membership sidecar is missing its header"));
        }
        let (dense, header_size, owner_count, member_global_count) =
            if &bytes[..8] == STANDARD_MAGIC {
                if descriptor.metadata.record_format != STANDARD_FORMAT {
                    return Err(invalid("V4 standard membership format metadata mismatch"));
                }
                if bytes.len() < STANDARD_HEADER_BYTES {
                    return Err(invalid("V4 membership sidecar has a truncated header"));
                }
                let version = read_u32_le(&bytes, 8)?;
                if version != MANIFEST_VERSION {
                    return Err(invalid(format!(
                        "unsupported V4 source membership version: {version}"
                    )));
                }
                (false, STANDARD_HEADER_BYTES, read_u64_le(&bytes, 12)?, 0)
            } else if &bytes[..8] == DENSE_MAGIC {
                if descriptor.metadata.record_format != DENSE_FORMAT {
                    return Err(invalid("V4 dense membership format metadata mismatch"));
                }
                if bytes.len() < DENSE_HEADER_BYTES {
                    return Err(invalid(
                        "V4 dense membership sidecar has a truncated header",
                    ));
                }
                let version = read_u32_le(&bytes, 8)?;
                if version != MANIFEST_VERSION {
                    return Err(invalid(format!(
                        "unsupported V4 source membership version: {version}"
                    )));
                }
                (
                    true,
                    DENSE_HEADER_BYTES,
                    read_u64_le(&bytes, 12)?,
                    read_u64_le(&bytes, 20)?,
                )
            } else {
                return Err(invalid("V4 membership sidecar has an invalid magic header"));
            };
        if owner_count != descriptor.metadata.owner_count {
            return Err(invalid("V4 membership owner count metadata mismatch"));
        }
        if dense && descriptor.metadata.member_global_count != Some(member_global_count) {
            return Err(invalid(
                "V4 dense membership dictionary count metadata mismatch",
            ));
        }
        let owner_count_usize = invalid_conversion(
            usize::try_from(owner_count),
            "V4 membership owner count exceeds addressable memory",
        )?;
        let member_count_usize = invalid_conversion(
            usize::try_from(descriptor.metadata.member_count),
            "V4 membership member count exceeds addressable memory",
        )?;
        let dictionary_count_usize = invalid_conversion(
            usize::try_from(member_global_count),
            "V4 membership dictionary exceeds addressable memory",
        )?;
        let index_bytes = owner_count_usize
            .checked_mul(OWNER_RECORD_BYTES)
            .ok_or(invalid("V4 membership index size overflows"))?;
        let dictionary_start = header_size
            .checked_add(index_bytes)
            .ok_or(invalid("V4 membership layout overflows"))?;
        let members_start = dictionary_start
            .checked_add(
                dictionary_count_usize
                    .checked_mul(GLOBAL_ID_BYTES)
                    .ok_or(invalid("V4 membership dictionary size overflows"))?,
            )
            .ok_or(invalid("V4 membership layout overflows"))?;
        let member_width = if dense { 4 } else { GLOBAL_ID_BYTES };
        let expected_size = members_start
            .checked_add(
                member_count_usize
                    .checked_mul(member_width)
                    .ok_or(invalid("V4 membership member size overflows"))?,
            )
            .ok_or(invalid("V4 membership layout overflows"))?;
        if expected_size != bytes.len() {
            return Err(invalid(format!(
                "V4 membership layout size mismatch: expected {expected_size}, got {}",
                bytes.len()
            )));
        }
        let artifact = Self {
            _file: file,
            bytes,
            owner_count,
            member_count: descriptor.metadata.member_count,
            member_global_count,
            index_start: header_size,
            dictionary_start,
            members_start,
            dense,
            byte_count: descriptor.metadata.byte_count,
            sha256: observed_digest,
        };
        artifact.validate()?;
        Ok(artifact)
    }

    pub(super) fn validate(&self) -> ProviderGraphV4Result<()> {
        if self.dense {
            let mut previous = None;
            for index in 0..self.member_global_count {
                let current = self.dictionary_global(index)?;
                if previous.is_some_and(|value| current <= value) {
                    return Err(invalid(
                        "V4 dense membership dictionary must be sorted and unique",
                    ));
                }
                previous = Some(current);
            }
        }
        let mut previous_owner = None;
        let mut expected_offset = 0u64;
        for owner_index in 0..self.owner_count {
            let owner = self.owner(owner_index)?;
            if previous_owner.is_some_and(|value| owner.owner <= value) {
                return Err(invalid("V4 membership owners must be sorted and unique"));
            }
            if owner.member_offset != expected_offset {
                return Err(invalid("V4 membership offsets must be contiguous"));
            }
            let mut previous_member = None;
            for member_index in
                owner.member_offset..owner.member_offset + u64::from(owner.member_count)
            {
                let member = self.member_global(member_index)?;
                if previous_member.is_some_and(|value| member <= value) {
                    return Err(invalid("V4 membership members must be sorted and unique"));
                }
                previous_member = Some(member);
            }
            expected_offset = expected_offset
                .checked_add(u64::from(owner.member_count))
                .ok_or(invalid("V4 membership member count overflows"))?;
            previous_owner = Some(owner.owner);
        }
        if expected_offset != self.member_count {
            return Err(invalid("V4 membership member count mismatch"));
        }
        Ok(())
    }

    pub(super) fn owner(&self, index: u64) -> ProviderGraphV4Result<OwnerRecord> {
        if index >= self.owner_count {
            return Err(invalid("V4 membership owner index is out of range"));
        }
        let index = invalid_conversion(
            usize::try_from(index),
            "V4 membership owner index exceeds addressable memory",
        )?;
        let offset = self
            .index_start
            .checked_add(index * OWNER_RECORD_BYTES)
            .ok_or(invalid("V4 membership owner offset overflows"))?;
        Ok(OwnerRecord {
            owner: read_global_id(&self.bytes, offset)?,
            member_offset: read_u64_le(&self.bytes, offset + 16)?,
            member_count: read_u32_le(&self.bytes, offset + 24)?,
        })
    }

    pub(super) fn dictionary_global(&self, index: u64) -> ProviderGraphV4Result<GlobalId> {
        if index >= self.member_global_count {
            return Err(invalid("V4 dense membership ID is out of range"));
        }
        let index = invalid_conversion(
            usize::try_from(index),
            "V4 membership dictionary index is too large",
        )?;
        read_global_id(&self.bytes, self.dictionary_start + index * GLOBAL_ID_BYTES)
    }

    pub(super) fn member_global(&self, index: u64) -> ProviderGraphV4Result<GlobalId> {
        if index >= self.member_count {
            return Err(invalid("V4 membership member index is out of range"));
        }
        let index = invalid_conversion(
            usize::try_from(index),
            "V4 membership member index is too large",
        )?;
        if self.dense {
            let local = read_u32_le(&self.bytes, self.members_start + index * 4)?;
            self.dictionary_global(u64::from(local))
        } else {
            read_global_id(&self.bytes, self.members_start + index * GLOBAL_ID_BYTES)
        }
    }

    pub(super) fn for_each_pair(
        &self,
        mut consume: impl FnMut(GlobalId, GlobalId) -> ProviderGraphV4Result<()>,
    ) -> ProviderGraphV4Result<()> {
        for owner_index in 0..self.owner_count {
            let owner = self.owner(owner_index)?;
            for member_index in
                owner.member_offset..owner.member_offset + u64::from(owner.member_count)
            {
                consume(owner.owner, self.member_global(member_index)?)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum V4TaxIdentityState {
    MatchedEin,
    Missing,
    Malformed,
    UnsupportedType,
}

impl V4TaxIdentityState {
    pub(super) fn parse(value: u8) -> ProviderGraphV4Result<Self> {
        match value {
            1 => Ok(Self::MatchedEin),
            2 => Ok(Self::Missing),
            3 => Ok(Self::Malformed),
            4 => Ok(Self::UnsupportedType),
            _ => Err(invalid(
                "V4 provider tax identity record has an invalid state",
            )),
        }
    }

    pub(super) fn priority(self) -> u8 {
        match self {
            Self::MatchedEin => 4,
            Self::UnsupportedType => 3,
            Self::Malformed => 2,
            Self::Missing => 1,
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::MatchedEin => "matched_ein",
            Self::Missing => "missing",
            Self::Malformed => "malformed",
            Self::UnsupportedType => "unsupported_type",
        }
    }

    pub(super) fn code(self) -> u8 {
        match self {
            Self::MatchedEin => 1,
            Self::Missing => 2,
            Self::Malformed => 3,
            Self::UnsupportedType => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct V4TaxIdentityRecord {
    pub(super) provider_group_global_id: GlobalId,
    pub(super) state: V4TaxIdentityState,
    pub(super) tin_id_128: [u8; 16],
    pub(super) tin_hmac_sha256: [u8; 32],
}

#[derive(Debug)]
pub(super) struct ValidatedTaxIdentityArtifact {
    pub(super) _file: File,
    pub(super) bytes: Mmap,
    pub(super) header_bytes: usize,
    pub(super) row_count: u64,
    pub(super) token_policy_id: String,
    pub(super) byte_count: u64,
    pub(super) sha256: [u8; 32],
}

impl ValidatedTaxIdentityArtifact {
    pub(super) fn open(
        descriptor: &V4TaxIdentityArtifactDescriptor,
    ) -> ProviderGraphV4Result<Self> {
        let metadata = &descriptor.metadata;
        if metadata.record_format != TAX_IDENTITY_FORMAT
            || metadata.name.as_deref() != Some("provider_group_tax_identity")
            || metadata.version != TAX_IDENTITY_VERSION
            || metadata.record_bytes != TAX_IDENTITY_RECORD_BYTES
            || metadata.normalization_contract != TAX_IDENTITY_NORMALIZATION_CONTRACT
            || metadata.hmac_contract != TAX_IDENTITY_HMAC_CONTRACT
            || !metadata.final_file
            || metadata.provider_group_count != metadata.row_count
            || metadata
                .matched_ein_count
                .checked_add(metadata.missing_count)
                .and_then(|value| value.checked_add(metadata.malformed_count))
                .and_then(|value| value.checked_add(metadata.unsupported_type_count))
                != Some(metadata.row_count)
        {
            return Err(invalid("V4 provider tax identity metadata is inconsistent"));
        }
        let policy_bytes = metadata.token_policy_id.as_bytes();
        if !valid_tax_token_policy_id(&metadata.token_policy_id) {
            return Err(invalid(
                "V4 provider tax identity token policy ID is invalid",
            ));
        }
        let expected_digest = parse_sha256(&metadata.sha256)?;
        let file = File::open(&descriptor.path).map_err(|error| {
            invalid(format!(
                "V4 provider tax identity sidecar is unavailable ({}): {error}",
                descriptor.path.display()
            ))
        })?;
        let observed_size = file.metadata()?.len();
        if observed_size != metadata.byte_count {
            return Err(invalid(
                "V4 provider tax identity byte count metadata mismatch",
            ));
        }
        // SAFETY: completed scanner sidecars are immutable for the conversion.
        let bytes = unsafe { MmapOptions::new().map(&file)? };
        let observed_digest: [u8; 32] = Sha256::digest(&bytes).into();
        if observed_digest != expected_digest {
            return Err(invalid(
                "V4 provider tax identity checksum metadata mismatch",
            ));
        }
        let header_bytes = TAX_IDENTITY_FIXED_HEADER_BYTES
            .checked_add(policy_bytes.len())
            .ok_or(invalid("V4 provider tax identity header size overflows"))?;
        let expected_size = header_bytes
            .checked_add(
                invalid_conversion(
                    usize::try_from(metadata.row_count),
                    "V4 provider tax identity row count exceeds addressable memory",
                )?
                .checked_mul(TAX_IDENTITY_RECORD_BYTES as usize)
                .ok_or(invalid("V4 provider tax identity artifact size overflows"))?,
            )
            .ok_or(invalid("V4 provider tax identity artifact size overflows"))?;
        if bytes.len() != expected_size
            || bytes.get(..8) != Some(TAX_IDENTITY_MAGIC)
            || bytes.get(8..10) != Some(TAX_IDENTITY_VERSION.to_le_bytes().as_slice())
            || bytes.get(10..12) != Some(TAX_IDENTITY_RECORD_BYTES.to_le_bytes().as_slice())
            || bytes.get(12).copied() != Some(policy_bytes.len() as u8)
            || bytes.get(13..header_bytes) != Some(policy_bytes)
        {
            return Err(invalid(
                "V4 provider tax identity artifact header or size is invalid",
            ));
        }
        let artifact = Self {
            _file: file,
            bytes,
            header_bytes,
            row_count: metadata.row_count,
            token_policy_id: metadata.token_policy_id.clone(),
            byte_count: metadata.byte_count,
            sha256: observed_digest,
        };
        artifact.validate(metadata)?;
        Ok(artifact)
    }

    pub(super) fn record(&self, index: u64) -> ProviderGraphV4Result<V4TaxIdentityRecord> {
        if index >= self.row_count {
            return Err(invalid(
                "V4 provider tax identity row index is out of range",
            ));
        }
        let offset = self
            .header_bytes
            .checked_add(
                invalid_conversion(
                    usize::try_from(index),
                    "V4 provider tax identity row index exceeds addressable memory",
                )?
                .checked_mul(TAX_IDENTITY_RECORD_BYTES as usize)
                .ok_or(invalid("V4 provider tax identity row offset overflows"))?,
            )
            .ok_or(invalid("V4 provider tax identity row offset overflows"))?;
        let provider_group_global_id = read_global_id(&self.bytes, offset)?;
        let state = V4TaxIdentityState::parse(
            *self
                .bytes
                .get(offset + 16)
                .ok_or(invalid("V4 provider tax identity state is truncated"))?,
        )?;
        let tin_id_128: [u8; 16] = invalid_conversion(
            self.bytes
                .get(offset + 17..offset + 33)
                .ok_or(invalid("V4 provider tax identity candidate is truncated"))?
                .try_into(),
            "V4 provider tax identity candidate width changed",
        )?;
        let tin_hmac_sha256: [u8; 32] = invalid_conversion(
            self.bytes
                .get(offset + 33..offset + 65)
                .ok_or(invalid("V4 provider tax identity token is truncated"))?
                .try_into(),
            "V4 provider tax identity token width changed",
        )?;
        match state {
            V4TaxIdentityState::MatchedEin => {
                if tin_id_128 != tin_hmac_sha256[..16] {
                    return Err(invalid(
                        "V4 provider tax identity candidate does not match its full HMAC",
                    ));
                }
            }
            _ if tin_id_128 != [0; 16] || tin_hmac_sha256 != [0; 32] => {
                return Err(invalid(
                    "V4 unavailable provider tax identity carries a token",
                ));
            }
            _ => {}
        }
        Ok(V4TaxIdentityRecord {
            provider_group_global_id,
            state,
            tin_id_128,
            tin_hmac_sha256,
        })
    }

    pub(super) fn validate(&self, metadata: &V4TaxIdentityMetadata) -> ProviderGraphV4Result<()> {
        let mut previous_group = None;
        let mut counts = [0u64; 4];
        for index in 0..self.row_count {
            let record = self.record(index)?;
            if previous_group.is_some_and(|previous| record.provider_group_global_id <= previous) {
                return Err(invalid(
                    "V4 provider tax identity groups must be sorted and unique",
                ));
            }
            match record.state {
                V4TaxIdentityState::MatchedEin => counts[0] += 1,
                V4TaxIdentityState::Missing => counts[1] += 1,
                V4TaxIdentityState::Malformed => counts[2] += 1,
                V4TaxIdentityState::UnsupportedType => counts[3] += 1,
            }
            previous_group = Some(record.provider_group_global_id);
        }
        if counts
            != [
                metadata.matched_ein_count,
                metadata.missing_count,
                metadata.malformed_count,
                metadata.unsupported_type_count,
            ]
        {
            return Err(invalid("V4 provider tax identity state counts changed"));
        }
        Ok(())
    }
}

fn valid_tax_token_policy_id(value: &str) -> bool {
    let Some(key_id) = value.strip_prefix("ptg-tin-hmac-sha256-v1:") else {
        return false;
    };
    value.len() <= 55
        && !key_id.is_empty()
        && key_id.as_bytes().iter().enumerate().all(|(index, byte)| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || (index > 0 && matches!(byte, b'.' | b'_' | b'-'))
        })
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct EdgeFingerprint {
    pub(super) xor: [u8; 32],
    pub(super) sum: [u64; 4],
    pub(super) count: u64,
}

impl EdgeFingerprint {
    pub(super) fn add(&mut self, edge: &[u8]) {
        let mut xor_hasher = Sha256::new();
        xor_hasher.update(EDGE_XOR_DOMAIN);
        xor_hasher.update(edge);
        let xor_hash: [u8; 32] = xor_hasher.finalize().into();
        for (destination, value) in self.xor.iter_mut().zip(xor_hash) {
            *destination ^= value;
        }
        let mut sum_hasher = Sha256::new();
        sum_hasher.update(EDGE_SUM_DOMAIN);
        sum_hasher.update(edge);
        let sum_hash: [u8; 32] = sum_hasher.finalize().into();
        for (index, destination) in self.sum.iter_mut().enumerate() {
            let offset = index * 8;
            *destination = destination.wrapping_add(u64::from_be_bytes(
                sum_hash[offset..offset + 8]
                    .try_into()
                    .expect("fixed digest width"),
            ));
        }
        self.count = self.count.saturating_add(1);
    }
}

#[derive(Debug)]
pub(super) struct ProviderSetMap {
    pub(super) by_global: HashMap<GlobalId, u32>,
    pub(super) globals_by_index: Vec<GlobalId>,
    pub(super) key_base: u32,
}

impl ProviderSetMap {
    pub(super) fn read(path: &Path) -> ProviderGraphV4Result<Self> {
        let mut reader = BufReader::new(File::open(path)?);
        let mut line = String::new();
        let mut by_global = HashMap::new();
        let mut globals_by_index = Vec::new();
        let mut previous = None;
        let mut key_base = None;
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            while line.ends_with(['\n', '\r']) {
                line.pop();
            }
            let mut fields = line.split('\t');
            let global = parse_global_id_hex(
                fields
                    .next()
                    .ok_or(invalid("V4 provider-set map row is invalid"))?,
            )?;
            let key = invalid_conversion(
                fields
                    .next()
                    .ok_or(invalid("V4 provider-set map row is invalid"))?
                    .parse::<u32>(),
                "V4 provider-set key is invalid",
            )?;
            if fields.next().is_some() {
                return Err(invalid("V4 provider-set map row has extra fields"));
            }
            if previous.is_some_and(|value| global <= value) {
                return Err(invalid(
                    "V4 provider-set global IDs must be sorted and unique",
                ));
            }
            let base = *key_base.get_or_insert(key);
            if base != 0 && base != 1 {
                return Err(invalid("V4 provider-set keys must start at zero or one"));
            }
            let expected = base
                .checked_add(invalid_conversion(
                    u32::try_from(globals_by_index.len()),
                    "V4 provider-set map exceeds uint32",
                )?)
                .ok_or(invalid("V4 provider-set key overflows uint32"))?;
            if key != expected {
                return Err(invalid(
                    "V4 provider-set keys must be dense in global-ID order",
                ));
            }
            by_global.insert(global, key);
            globals_by_index.push(global);
            previous = Some(global);
        }
        let key_base = key_base.ok_or(invalid("V4 provider-set map is empty"))?;
        Ok(Self {
            by_global,
            globals_by_index,
            key_base,
        })
    }

    pub(super) fn key(&self, global: GlobalId) -> ProviderGraphV4Result<u32> {
        match self.by_global.get(&global).copied() {
            Some(key) => Ok(key),
            None => Err(invalid(
                "V4 factor references a provider set absent from the authoritative map",
            )),
        }
    }

    pub(super) fn index(&self, key: u32) -> ProviderGraphV4Result<usize> {
        let relative = key.checked_sub(self.key_base).ok_or(invalid(
            "V4 provider-set key precedes authoritative key base",
        ))?;
        let index = relative as usize;
        if index >= self.globals_by_index.len() {
            return Err(invalid("V4 provider-set key is outside authoritative map"));
        }
        Ok(index)
    }
}
