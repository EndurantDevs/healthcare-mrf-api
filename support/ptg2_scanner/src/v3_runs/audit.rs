use super::codec::to_invalid_data;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::Path;

pub const AUDIT_CANDIDATE_FORMAT: &str = "ptg2_v3_audit_candidates_v2";
pub const AUDIT_CANDIDATE_FORMAT_VERSION: u32 = 2;
pub const AUDIT_CANDIDATE_MAX_RECORDS: usize = 4096;
pub const AUDIT_CANDIDATE_RECORD_BYTES: usize = 20;
pub const AUDIT_CANDIDATE_SELECTION: &str = "equal_interval_assigned_rows_v1";

/// One bounded audit seed selected from the final source-multiset serving stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuditCandidateRecord {
    pub code_key: u32,
    pub provider_set_key: u32,
    pub price_key: u32,
    pub source_key: u32,
    pub provider_count: u32,
}

impl AuditCandidateRecord {
    pub fn encode(&self) -> [u8; AUDIT_CANDIDATE_RECORD_BYTES] {
        let mut encoded = [0u8; AUDIT_CANDIDATE_RECORD_BYTES];
        encoded[0..4].copy_from_slice(&self.code_key.to_be_bytes());
        encoded[4..8].copy_from_slice(&self.provider_set_key.to_be_bytes());
        encoded[8..12].copy_from_slice(&self.price_key.to_be_bytes());
        encoded[12..16].copy_from_slice(&self.source_key.to_be_bytes());
        encoded[16..20].copy_from_slice(&self.provider_count.to_be_bytes());
        encoded
    }

    pub fn decode(encoded: &[u8]) -> io::Result<Self> {
        if encoded.len() != AUDIT_CANDIDATE_RECORD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "audit candidate record must contain {AUDIT_CANDIDATE_RECORD_BYTES} bytes, got {}",
                    encoded.len()
                ),
            ));
        }
        Ok(Self {
            code_key: u32::from_be_bytes(encoded[0..4].try_into().map_err(to_invalid_data)?),
            provider_set_key: u32::from_be_bytes(
                encoded[4..8].try_into().map_err(to_invalid_data)?,
            ),
            price_key: u32::from_be_bytes(encoded[8..12].try_into().map_err(to_invalid_data)?),
            source_key: u32::from_be_bytes(encoded[12..16].try_into().map_err(to_invalid_data)?),
            provider_count: u32::from_be_bytes(
                encoded[16..20].try_into().map_err(to_invalid_data)?,
            ),
        })
    }
}

/// Bounded equal-interval selection over an already ordered stream with a known row count.
pub struct AuditCandidateSelector {
    population_count: u64,
    target_count: u64,
    observed_count: u64,
    next_sample_index: u64,
    next_sample_ordinal: Option<u64>,
    records: Vec<AuditCandidateRecord>,
}

impl AuditCandidateSelector {
    pub fn new(population_count: u64) -> Self {
        let target_count = population_count.min(AUDIT_CANDIDATE_MAX_RECORDS as u64);
        let next_sample_ordinal = (target_count > 0).then_some(0);
        Self {
            population_count,
            target_count,
            observed_count: 0,
            next_sample_index: 0,
            next_sample_ordinal,
            records: Vec::with_capacity(target_count as usize),
        }
    }

    pub fn observe(
        &mut self,
        code_key: u32,
        provider_set_key: u32,
        price_key: u32,
        source_key: u32,
        provider_count: u32,
    ) -> io::Result<()> {
        if self.observed_count >= self.population_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "audit candidate selector observed more rows than declared",
            ));
        }
        let row_ordinal = self.observed_count;
        if self.next_sample_ordinal == Some(row_ordinal) {
            self.records.push(AuditCandidateRecord {
                code_key,
                provider_set_key,
                price_key,
                source_key,
                provider_count,
            });
            self.next_sample_index += 1;
            self.next_sample_ordinal = if self.next_sample_index < self.target_count {
                Some(stratified_audit_ordinal(
                    self.population_count,
                    self.target_count,
                    self.next_sample_index,
                ))
            } else {
                None
            };
        }
        self.observed_count += 1;
        Ok(())
    }

    pub fn finish(&self) -> io::Result<&[AuditCandidateRecord]> {
        if self.observed_count != self.population_count
            || self.records.len() as u64 != self.target_count
            || self.next_sample_ordinal.is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "audit candidate selection mismatch: observed {}, expected {}, selected {}, expected {}",
                    self.observed_count,
                    self.population_count,
                    self.records.len(),
                    self.target_count
                ),
            ));
        }
        Ok(&self.records)
    }
}

pub(super) fn stratified_audit_ordinal(
    population_count: u64,
    target_count: u64,
    index: u64,
) -> u64 {
    debug_assert!(population_count > 0);
    debug_assert!(target_count > 0);
    debug_assert!(target_count <= population_count);
    debug_assert!(index < target_count);
    if target_count == 1 {
        return 0;
    }
    let numerator = u128::from(index) * u128::from(population_count - 1);
    (numerator / u128::from(target_count - 1)) as u64
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuditCandidateFileSummary {
    pub byte_count: u64,
    pub sha256: [u8; 32],
}

pub fn write_audit_candidate_file(
    path: impl AsRef<Path>,
    population_count: u64,
    records: &[AuditCandidateRecord],
) -> io::Result<AuditCandidateFileSummary> {
    let expected_count = population_count.min(AUDIT_CANDIDATE_MAX_RECORDS as u64);
    if records.len() as u64 != expected_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "audit candidate file requires {expected_count} records for population {population_count}, got {}",
                records.len()
            ),
        ));
    }
    let path = path.as_ref();
    let file = OpenOptions::new().write(true).create_new(true).open(path)?;
    let mut writer = BufWriter::new(file);
    let mut digest = Sha256::new();
    for record in records {
        let encoded = record.encode();
        writer.write_all(&encoded)?;
        digest.update(encoded);
    }
    writer.flush()?;
    writer.get_ref().sync_all()?;
    let byte_count = (records.len() as u64).saturating_mul(AUDIT_CANDIDATE_RECORD_BYTES as u64);
    Ok(AuditCandidateFileSummary {
        byte_count,
        sha256: digest.finalize().into(),
    })
}

pub fn read_audit_candidate_file(path: impl AsRef<Path>) -> io::Result<Vec<AuditCandidateRecord>> {
    let mut reader = BufReader::new(File::open(path)?);
    let byte_count = reader.get_ref().metadata()?.len();
    if byte_count % AUDIT_CANDIDATE_RECORD_BYTES as u64 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "audit candidate file is not record-aligned",
        ));
    }
    let record_count = byte_count / AUDIT_CANDIDATE_RECORD_BYTES as u64;
    if record_count > AUDIT_CANDIDATE_MAX_RECORDS as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "audit candidate file exceeds the bounded record count",
        ));
    }
    let mut records = Vec::with_capacity(record_count as usize);
    let mut encoded = [0u8; AUDIT_CANDIDATE_RECORD_BYTES];
    for _ in 0..record_count {
        reader.read_exact(&mut encoded)?;
        records.push(AuditCandidateRecord::decode(&encoded)?);
    }
    if reader.read(&mut [0u8; 1])? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "audit candidate file has trailing bytes",
        ));
    }
    Ok(records)
}
