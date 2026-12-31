//! Adaptive strict-V4 provider graph compiler.
//!
//! The source scanner already emits the two exact factor relations
//! `provider_set -> component -> group` and the reciprocal exact NPI/group
//! relations.  This compiler keeps those factors intact, derives a
//! snapshot-local quotient of identical group/set incidence vectors, and
//! chooses the smaller *complete* direct or pattern projection.  It never
//! materializes the flat group/set expansion: every group or set union is
//! composed into one reusable scratch vector and immediately counted,
//! hashed, or emitted.

use memmap2::{Mmap, MmapOptions};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

mod admission;
mod encoding;
mod factors;
mod inferred_taxonomy;
mod inputs;
mod layout;
mod layout_sizing;
mod memory;
mod model;
mod npi_scope;
mod options;
mod prefix_plan;
mod prefix_work;
mod publication;
mod relation_emitter;
mod summary;
mod tax_model;

pub use npi_scope::extract_provider_graph_v4_npi_scope;
pub use options::{
    ProviderGraphV4InferredTaxonomyInput, ProviderGraphV4InferredTaxonomyRuleInput,
    ProviderGraphV4InputArtifact, ProviderGraphV4Manifest, ProviderGraphV4NpiScopeInput,
    ProviderGraphV4NpiScopeManifest, ProviderGraphV4Options, V4MembershipArtifactDescriptor,
    V4MembershipMetadata, V4NpiScopeArtifactDescriptor, V4NpiScopeMetadata,
    V4ProviderGraphShardDescriptor, V4TaxIdentityArtifactDescriptor, V4TaxIdentityMetadata,
};
pub use publication::{compile_provider_graph_v4, compile_provider_graph_v4_manifest};
pub use summary::{
    ProviderGraphV4ConversionSummary, ProviderGraphV4Layout, ProviderGraphV4NpiScopeSummary,
    V4HeavyBitmapSummary, V4ObserveCounters, V4OutputArtifactSummary, V4RelationSummary,
    V4ResourceAdmissionSummary, V4TaxIdentitySummary, V4TaxSourceOrdinal,
};

use admission::{dual_ineligibility_summary, online_source_work, SourceWorkInputs};
use encoding::*;
use factors::*;
use inferred_taxonomy::*;
use inputs::*;
use layout::*;
use layout_sizing::*;
use memory::{resource_admission_preflight, unique_sorted_globals};
use model::*;
use npi_scope::*;
use prefix_plan::*;
use prefix_work::*;
#[cfg(test)]
use publication::*;
use relation_emitter::*;
use summary::*;
use tax_model::*;

const MANIFEST_VERSION: u32 = 1;
const STANDARD_MAGIC: &[u8; 8] = b"PTG2MNSC";
const DENSE_MAGIC: &[u8; 8] = b"PTG2MNDS";
const TAX_IDENTITY_MAGIC: &[u8; 8] = b"PTG2TAX1";
const TAX_IDENTITY_FORMAT: &str = "ptg2_provider_group_tax_identity_v1";
const TAX_IDENTITY_VERSION: u16 = 1;
const TAX_IDENTITY_RECORD_BYTES: u16 = 65;
const TAX_IDENTITY_FIXED_HEADER_BYTES: usize = 13;
const TAX_IDENTITY_NORMALIZATION_CONTRACT: &str = "ein_ascii_digits_or_2_7_hyphen_v1";
const TAX_IDENTITY_HMAC_CONTRACT: &str = "hmac_sha256_ptg_tin_v1";
const TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT: &str = "tin_id_128=first_16_bytes(tin_hmac_sha256)";
const TAX_IDENTITY_AUTHORITY_CONTRACT: &str = "tin_hmac_sha256_full_32_bytes_authoritative";
const TAX_IDENTITY_PROJECTION_CONTRACT: &str = "ptg2_provider_tax_identity_projection_v1";
const TAX_SOURCE_ORDINAL_CONTRACT: &str = "snapshot_shard_id_sorted_lsb0_bitmap_v1";
const TAX_SOURCE_ORDINAL_FIXED_UPPER_BOUND_BYTES: u64 = 256;
const TAX_SOURCE_IDENTITY_COPY_UPPER_BOUND: u64 = 2;
const TAX_IDENTITY_GROUP_ENTRY_UPPER_BOUND_BYTES: u64 = 256;
const TAX_IDENTITY_DICTIONARY_ENTRY_UPPER_BOUND_BYTES: u64 = 128;
const TAX_POLICY_DESCRIPTOR_HASH_DOMAIN: &[u8] = b"PTG2V4TINPOLICY\x01";
const TAX_SOURCE_ORDINAL_HASH_DOMAIN: &[u8] = b"PTG2V4TAXORD\x01";
const TAX_CONTENT_HASH_DOMAIN: &[u8] = b"PTG2V4TAXCONTENT\x01";
const STANDARD_FORMAT: &str = "magic8:uint32_le_version:uint64_le_entry_count:index(owner16:uint64_le_offset:uint32_le_count):members16";
const DENSE_FORMAT: &str = "magic8:uint32_le_version:uint64_le_entry_count:uint64_le_member_global_count:index(owner16:uint64_le_offset:uint32_le_count):member_globals16:members_uint32_le";
const STANDARD_HEADER_BYTES: usize = 20;
const DENSE_HEADER_BYTES: usize = 28;
const OWNER_RECORD_BYTES: usize = 28;
const GLOBAL_ID_BYTES: usize = 16;
const MIN_NPI: u64 = 1_000_000_000;
const MAX_NPI: u64 = 9_999_999_999;
const LOCATOR_BYTES: usize = 12;
const HEAVY_BITMAP_HEADER_BYTES: usize = 24;
const HEAVY_BITMAP_FRAGMENT_HEADER_BYTES: usize = 32;
const HEAVY_BITMAP_FRAGMENT_MAGIC: &[u8; 8] = b"PTG2V4BF";
const V4_MAP_HEADER_BYTES: u64 = 80;
const V4_MAP_RECORD_BYTES: u64 = 52;
const V4_MAP_COORDINATES_PER_PACK: u64 = 256;
const V4_MAP_BLOCK_KIND: &str = "snapshot_coordinate_map_v1";
const DEFAULT_PAGE_BYTES: usize = 16 * 1024;
const DEFAULT_MAX_SET_PATTERNS_PER_SET: usize = 1_024;
const DEFAULT_MAX_SET_COMPONENTS_PER_FALLBACK_SET: usize = 4_096;
const DEFAULT_MAX_ONLINE_GROUP_KEYS_PER_SET: usize = 4_096;
const DEFAULT_MAX_ONLINE_SOURCE_OWNERS_PER_SET: usize = 4_096;
const DEFAULT_MAX_ONLINE_SOURCE_MEMBERS_PER_SET: usize = 16_384;
const DEFAULT_MAX_ONLINE_SOURCE_PAGES_PER_SET: usize = 64;
const DEFAULT_MAX_ONLINE_SOURCE_BYTES_PER_SET: u64 = 1024 * 1024;
const DEFAULT_ONLINE_GROUP_NPI_BATCH_SIZE: usize = 32;
const DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBERS_PER_SET: usize = 32_768;
const DEFAULT_MAX_ONLINE_GROUP_NPI_LOCATOR_PAGES_PER_SET: usize = 16;
const DEFAULT_MAX_ONLINE_GROUP_NPI_MEMBER_PAGES_PER_SET: usize = 128;
const DEFAULT_MAX_ONLINE_GROUP_NPI_BYTES_PER_SET: u64 = 4 * 1024 * 1024;
const DEFAULT_MAX_ONLINE_GROUP_NPI_BATCHES_PER_SET: usize = 4;
const ONLINE_NPI_DICTIONARY_ENTRY_BYTES: u64 = 16;
const DEFAULT_PROVIDER_EXPANSION_RATE_PAGE_ROWS: usize = 64;
const DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_RATE_ROWS: usize = 256;
const DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_PROVIDER_SETS: usize = 64;
const DEFAULT_MAX_ONLINE_PROVIDER_EXPANSION_GRAPH_BATCHES: usize = 64;
const DEFAULT_NPI_PREFIX_TARGET: usize = 201;
const DEFAULT_MAX_NPI_PREFIX_OVERRIDE_OWNERS: usize = 2_000_000;
const DEFAULT_MAX_NPI_PREFIX_OVERRIDE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const REFERENCE_ENCODE_BUFFER_BYTES: u64 = 4 * 1024;
const REFERENCE_SPOOL_WRITER_BYTES: u64 = 8 * 1024;
const MAX_REFERENCE_OBJECT_KINDS: usize = 32;
const REFERENCE_SPOOL_FIXED_BYTES: u64 = REFERENCE_ENCODE_BUFFER_BYTES
    + REFERENCE_SPOOL_WRITER_BYTES * MAX_REFERENCE_OBJECT_KINDS as u64;
// Vec capacity can grow to just under twice its logical length. These
// admission estimates deliberately account for that allocator slack rather
// than relying on the current allocator's exact growth strategy.
const ESTIMATED_U32_CAPACITY_BYTES: u64 = 8;
const ESTIMATED_VEC_OWNER_BYTES: u64 = 64;
const ESTIMATED_PATTERN_INDEX_BYTES: u64 = 256;
const ESTIMATED_INFERRED_TAXONOMY_ROW_BYTES: u64 = 512;
const ESTIMATED_PATTERN_POSTING_SCRATCH_BYTES: u64 = 128;
const ESTIMATED_PATTERN_PAYLOAD_BYTES_PER_MEMBER: u64 = 24;
// V4 is a logical graph generation. Immutable CAS blocks intentionally retain
// the existing physical V3 wire contract so they can share `ptg2_v3_block`.
const SHARED_FORMAT_VERSION: i16 = 2;
const BLOCK_HASH_DOMAIN: &[u8] = b"PTG2V3BLOCK\x01";
const PATTERN_HASH_DOMAIN: &[u8] = b"PTG2V4PATTERN\x01";
const NPI_PREFIX_HASH_DOMAIN: &[u8] = b"PTG2V4NPI-PREFIX\x01";
const EDGE_XOR_DOMAIN: &[u8] = b"PTG2V4EDGE-XOR\x01";
const EDGE_SUM_DOMAIN: &[u8] = b"PTG2V4EDGE-SUM\x01";
const PG_COPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";
const PROGRESS_PREFIX: &str = "PTG2_V4_PROGRESS\t";
const PROGRESS_VERSION: u8 = 1;
const PROGRESS_MAX_PERIODIC_EVENTS: u64 = 256;
const NPI_SCOPE_FORMAT: &str = "ptg2_provider_graph_v4_npi_scope_v1";
const NPI_SCOPE_INPUT_HASH_DOMAIN: &[u8] = b"PTG2V4NPISCOPE\x01";
const NPI_SCOPE_ARTIFACT_FORMAT: &str = "ptg2_provider_npi_scope_pg_binary_int8_v1";
const NPI_SCOPE_BINDING_CONTRACT: &str = "provider_npi_scope_to_provider_npi_group_v1";
const NPI_SCOPE_BINDING_HASH_DOMAIN: &[u8] = b"ptg2:v4:provider-npi-scope-binding:v1\x00";
const NPI_SCOPE_SHARD_BINDING_CONTRACT: &str = "provider_npi_scope_shard_binding_v1";
const NPI_SCOPE_SHARD_BINDING_HASH_DOMAIN: &[u8] =
    b"ptg2:v4:provider-npi-scope-shard-binding:v1\x00";
const NPI_SCOPE_RETENTION_CONTRACT: &str = "shared_v4_publication_scratch_v1";
const MAX_NPI_SCOPE_AUTH_WORKERS: usize = 8;
const INFERRED_TAXONOMY_INPUT_CONTRACT: &str = "ptg2_v4_inferred_taxonomy_compiler_input_v1";
const INFERRED_TAXONOMY_CATALOG_CONTRACT: &str = "snapshot_npi_live_catalog_individual_v1";
const INFERRED_TAXONOMY_VECTOR_FORMAT: &str = "sorted_u32le_v1";
const INFERRED_TAXONOMY_DIRECT_REPRESENTATION: &str = "direct_v1";
const INFERRED_TAXONOMY_PATTERN_REPRESENTATION: &str = "pattern_v1";
const INFERRED_TAXONOMY_OBSERVE_REPRESENTATION: &str = "observe_v1";
const INFERRED_TAXONOMY_CANDIDATE_CAP_REASON: &str = "candidate_cap_exceeded";
const INFERRED_TAXONOMY_PATTERN_CAP_REASON: &str = "pattern_projection_cap_exceeded";
const INFERRED_TAXONOMY_MEMBER_DIGEST_DOMAIN: &[u8] = b"ptg2:v4:inferred-taxonomy-members:v1\x00";
const INFERRED_TAXONOMY_RULE_SET_DIGEST_DOMAIN: &[u8] =
    b"ptg2:v4:inferred-taxonomy-rule-set:v1\x00";
const INFERRED_TAXONOMY_PATTERN_MEMBER_DIGEST_DOMAIN: &[u8] =
    b"ptg2:v4:inferred-taxonomy-pattern-members:v2\x00";
const INFERRED_TAXONOMY_PATTERN_PAYLOAD_MAGIC: &[u8; 8] = b"PTG4TXP2";
const INFERRED_TAXONOMY_PATTERN_PAYLOAD_VERSION: u32 = 1;
const DEFAULT_MAX_ONLINE_INFERRED_TAXONOMY_CANDIDATES: usize = 37_000;
const DEFAULT_MAX_ONLINE_CANDIDATE_PATTERN_PROJECTION_MEMBERS: usize = 131_072;

const OUTPUT_NAMES: [&str; 12] = [
    "v4-graph-blocks.copy",
    "v4-graph-references.jsonl",
    "v4-provider-groups.copy",
    "v4-provider-components.copy",
    "v4-npi-scope.copy",
    "v4-provider-set-audit-npi.copy",
    "v4-provider-set-npi-prefix-overrides.copy",
    "v4-provider-tax-identities.copy",
    "v4-provider-group-tax-identities.copy",
    "v4-patterns.copy",
    "v4-inferred-taxonomy-candidates.copy",
    "v4-summary.json",
];

type GlobalId = [u8; GLOBAL_ID_BYTES];

#[derive(Clone, Debug, Serialize, Eq, PartialEq)]
struct V4ProgressEvent {
    version: u8,
    seq: u64,
    phase: &'static str,
    done: u64,
    total: u64,
    unit: &'static str,
    elapsed_ms: u64,
    terminal: bool,
}

struct ProgressReporter<'a> {
    sink: &'a mut dyn FnMut(&V4ProgressEvent),
    started_at: Instant,
    next_seq: u64,
    last_phase: Option<&'static str>,
    last_done: u64,
}

impl<'a> ProgressReporter<'a> {
    fn new(sink: &'a mut dyn FnMut(&V4ProgressEvent)) -> Self {
        Self {
            sink,
            started_at: Instant::now(),
            next_seq: 1,
            last_phase: None,
            last_done: 0,
        }
    }

    fn emit(
        &mut self,
        phase: &'static str,
        done: u64,
        total: u64,
        unit: &'static str,
        terminal: bool,
    ) {
        debug_assert!(done <= total);
        let event = V4ProgressEvent {
            version: PROGRESS_VERSION,
            seq: self.next_seq,
            phase,
            done,
            total,
            unit,
            elapsed_ms: self
                .started_at
                .elapsed()
                .as_millis()
                .min(u128::from(u64::MAX)) as u64,
            terminal,
        };
        self.next_seq = self.next_seq.saturating_add(1);
        self.last_phase = Some(phase);
        self.last_done = done;
        (self.sink)(&event);
    }

    fn periodic(&mut self, phase: &'static str, done: u64, total: u64, unit: &'static str) {
        let phase_changed = self.last_phase != Some(phase);
        let interval = (total / PROGRESS_MAX_PERIODIC_EVENTS)
            .saturating_add(u64::from(
                !total.is_multiple_of(PROGRESS_MAX_PERIODIC_EVENTS),
            ))
            .max(1);
        let advanced = phase_changed || done.saturating_sub(self.last_done) >= interval;
        if phase_changed || done == 0 || done == total || advanced {
            self.emit(phase, done, total, unit, false);
        }
    }
}

fn stderr_progress_sink(event: &V4ProgressEvent) {
    if let Ok(payload) = serde_json::to_string(event) {
        let _ = writeln!(io::stderr().lock(), "{PROGRESS_PREFIX}{payload}");
    }
}

#[derive(Debug)]
pub enum ProviderGraphV4Error {
    Io(io::Error),
    InvalidData(Cow<'static, str>),
    Json(serde_json::Error),
}

impl fmt::Display for ProviderGraphV4Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => error.fmt(formatter),
            Self::InvalidData(message) => formatter.write_str(message),
            Self::Json(error) => error.fmt(formatter),
        }
    }
}

impl Error for ProviderGraphV4Error {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::InvalidData(_) => None,
        }
    }
}

impl From<io::Error> for ProviderGraphV4Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<serde_json::Error> for ProviderGraphV4Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

pub type ProviderGraphV4Result<T> = Result<T, ProviderGraphV4Error>;

fn invalid(message: impl Into<Cow<'static, str>>) -> ProviderGraphV4Error {
    ProviderGraphV4Error::InvalidData(message.into())
}

fn invalid_conversion<T, E>(
    result: Result<T, E>,
    message: &'static str,
) -> ProviderGraphV4Result<T> {
    match result {
        Ok(value) => Ok(value),
        Err(_) => Err(invalid(message)),
    }
}

fn shared_block_hash(
    object_kind: &str,
    codec: &str,
    payload: &[u8],
) -> ProviderGraphV4Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    hasher.update(BLOCK_HASH_DOMAIN);
    hasher.update(SHARED_FORMAT_VERSION.to_be_bytes());
    update_length_prefixed(&mut hasher, object_kind.as_bytes())?;
    update_length_prefixed(&mut hasher, codec.as_bytes())?;
    update_length_prefixed(&mut hasher, payload)?;
    Ok(hasher.finalize().into())
}

fn output_artifact(
    name: &str,
    path: &Path,
    row_count: u64,
) -> ProviderGraphV4Result<V4OutputArtifactSummary> {
    let file = File::open(path)?;
    let byte_count = file.metadata()?.len();
    let mut reader = BufReader::new(file);
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = std::io::Read::read(&mut reader, &mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(V4OutputArtifactSummary {
        name: name.to_owned(),
        path: path.to_path_buf(),
        byte_count,
        sha256: hex(&hasher.finalize()),
        row_count,
    })
}

fn update_length_prefixed(hasher: &mut Sha256, value: &[u8]) -> ProviderGraphV4Result<()> {
    let length = invalid_conversion(
        u32::try_from(value.len()),
        "V4 shared block hash field exceeds uint32",
    )?;
    hasher.update(length.to_be_bytes());
    hasher.update(value);
    Ok(())
}

fn npi_from_global_id(global_id: GlobalId) -> ProviderGraphV4Result<u64> {
    if global_id[..8] != [0; 8] {
        return Err(invalid("V4 NPI membership uses an invalid global ID"));
    }
    let npi = u64::from_be_bytes(global_id[8..].try_into().expect("fixed global ID width"));
    if !(MIN_NPI..=MAX_NPI).contains(&npi) {
        return Err(invalid("V4 NPI membership uses an invalid NPI"));
    }
    Ok(npi)
}

fn parse_sha256(value: &str) -> ProviderGraphV4Result<[u8; 32]> {
    if value.len() != 64 {
        return Err(invalid("V4 membership metadata requires a SHA-256 digest"));
    }
    let mut result = [0u8; 32];
    for (index, destination) in result.iter_mut().enumerate() {
        *destination = (decode_hex(value.as_bytes()[index * 2])? << 4)
            | decode_hex(value.as_bytes()[index * 2 + 1])?;
    }
    Ok(result)
}

fn parse_global_id_hex(value: &str) -> ProviderGraphV4Result<GlobalId> {
    if value.len() != 32 {
        return Err(invalid("V4 global IDs must contain 32 hex characters"));
    }
    let mut result = [0u8; 16];
    for (index, destination) in result.iter_mut().enumerate() {
        *destination = (decode_hex(value.as_bytes()[index * 2])? << 4)
            | decode_hex(value.as_bytes()[index * 2 + 1])?;
    }
    Ok(result)
}

fn decode_hex(value: u8) -> ProviderGraphV4Result<u8> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        b'A'..=b'F' => Ok(value - b'A' + 10),
        _ => Err(invalid("V4 metadata contains invalid hexadecimal text")),
    }
}

fn read_global_id(bytes: &[u8], offset: usize) -> ProviderGraphV4Result<GlobalId> {
    let end = offset
        .checked_add(GLOBAL_ID_BYTES)
        .ok_or(invalid("V4 global ID offset overflows"))?;
    invalid_conversion(
        bytes
            .get(offset..end)
            .ok_or(invalid("V4 membership global ID is truncated"))?
            .try_into(),
        "V4 membership global ID width changed",
    )
}

fn read_u32_le(bytes: &[u8], offset: usize) -> ProviderGraphV4Result<u32> {
    let value = bytes
        .get(offset..offset.saturating_add(4))
        .ok_or(invalid("V4 membership uint32 is truncated"))?;
    Ok(u32::from_le_bytes(
        value.try_into().expect("validated uint32 slice"),
    ))
}

fn read_u64_le(bytes: &[u8], offset: usize) -> ProviderGraphV4Result<u64> {
    let value = bytes
        .get(offset..offset.saturating_add(8))
        .ok_or(invalid("V4 membership uint64 is truncated"))?;
    Ok(u64::from_le_bytes(
        value.try_into().expect("validated uint64 slice"),
    ))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(DIGITS[(byte >> 4) as usize] as char);
        output.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests;
