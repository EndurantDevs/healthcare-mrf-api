use std::cmp::Ordering;
use std::io::{self, Read, Write};

pub const SERVING_RUN_RECORD_BYTES: usize = 52;
pub const SERVING_RUN_FORMAT: &str = "ptg2_v3_serving_run";
pub const SERVING_RUN_FORMAT_VERSION: u32 = 1;

const MAX_TAGGED_SERVING_RUN_RECORD_BYTES: usize = SERVING_RUN_RECORD_BYTES + 4;

pub(super) fn to_invalid_data(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

/// One fixed-width V3 serving record. The three IDs form its identity.
#[derive(Clone, Copy, Debug)]
pub struct ServingRunRecord {
    pub code_id: [u8; 16],
    pub provider_set_id: [u8; 16],
    pub price_set_id: [u8; 16],
    pub provider_count: u32,
}

impl ServingRunRecord {
    pub fn encode(&self) -> [u8; SERVING_RUN_RECORD_BYTES] {
        let mut encoded = [0u8; SERVING_RUN_RECORD_BYTES];
        encoded[0..16].copy_from_slice(&self.code_id);
        encoded[16..32].copy_from_slice(&self.provider_set_id);
        encoded[32..48].copy_from_slice(&self.price_set_id);
        encoded[48..52].copy_from_slice(&self.provider_count.to_be_bytes());
        encoded
    }

    pub fn decode(encoded: &[u8]) -> io::Result<Self> {
        if encoded.len() != SERVING_RUN_RECORD_BYTES {
            let detail = if encoded.len() < SERVING_RUN_RECORD_BYTES {
                "truncated"
            } else {
                "oversized"
            };
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{detail} serving run record: expected {SERVING_RUN_RECORD_BYTES} bytes, got {}",
                    encoded.len()
                ),
            ));
        }

        let mut code_id = [0u8; 16];
        let mut provider_set_id = [0u8; 16];
        let mut price_set_id = [0u8; 16];
        let mut provider_count = [0u8; 4];
        code_id.copy_from_slice(&encoded[0..16]);
        provider_set_id.copy_from_slice(&encoded[16..32]);
        price_set_id.copy_from_slice(&encoded[32..48]);
        provider_count.copy_from_slice(&encoded[48..52]);

        Ok(Self {
            code_id,
            provider_set_id,
            price_set_id,
            provider_count: u32::from_be_bytes(provider_count),
        })
    }

    pub fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.encode())
    }

    /// Reads one record, returning `None` only for EOF at a record boundary.
    pub fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        let mut encoded = [0u8; SERVING_RUN_RECORD_BYTES];
        let mut bytes_read = 0;

        while bytes_read < encoded.len() {
            match reader.read(&mut encoded[bytes_read..]) {
                Ok(0) if bytes_read == 0 => return Ok(None),
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "truncated serving run record: expected {SERVING_RUN_RECORD_BYTES} bytes, got {bytes_read}"
                        ),
                    ));
                }
                Ok(count) => bytes_read += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }

        Self::decode(&encoded).map(Some)
    }

    pub fn same_identity(&self, other: &Self) -> bool {
        self.code_id == other.code_id
            && self.provider_set_id == other.provider_set_id
            && self.price_set_id == other.price_set_id
    }
}

impl PartialEq for ServingRunRecord {
    fn eq(&self, other: &Self) -> bool {
        self.same_identity(other)
    }
}

impl Eq for ServingRunRecord {}

impl PartialOrd for ServingRunRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ServingRunRecord {
    fn cmp(&self, other: &Self) -> Ordering {
        self.code_id
            .cmp(&other.code_id)
            .then_with(|| self.provider_set_id.cmp(&other.provider_set_id))
            .then_with(|| self.price_set_id.cmp(&other.price_set_id))
    }
}

/// Finalizer-only serving record tagged with its dense source key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaggedServingRunCodec {
    source_count: u64,
    source_key_bytes: u8,
    record_bytes: usize,
}

impl TaggedServingRunCodec {
    pub fn new(source_count: u64, source_key_bytes: u8) -> io::Result<Self> {
        validate_source_key_bytes(source_count, source_key_bytes)?;
        Ok(Self {
            source_count,
            source_key_bytes,
            record_bytes: SERVING_RUN_RECORD_BYTES + usize::from(source_key_bytes),
        })
    }

    pub fn source_count(self) -> u64 {
        self.source_count
    }

    pub fn source_key_bytes(self) -> u8 {
        self.source_key_bytes
    }

    pub fn record_bytes(self) -> usize {
        self.record_bytes
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TaggedServingRunRecord {
    pub record: ServingRunRecord,
    pub source_key: u32,
}

impl TaggedServingRunRecord {
    pub fn encode(&self, codec: TaggedServingRunCodec) -> io::Result<Vec<u8>> {
        if u64::from(self.source_key) >= codec.source_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "tagged serving source_key {} is outside source_count {}",
                    self.source_key, codec.source_count,
                ),
            ));
        }
        let source_key_bytes = usize::from(codec.source_key_bytes);
        let mut encoded = vec![0u8; codec.record_bytes];
        encoded[0..16].copy_from_slice(&self.record.code_id);
        encoded[16..32].copy_from_slice(&self.record.provider_set_id);
        encoded[32..48].copy_from_slice(&self.record.price_set_id);
        if source_key_bytes > 0 {
            let source_key = self.source_key.to_be_bytes();
            encoded[48..48 + source_key_bytes].copy_from_slice(&source_key[4 - source_key_bytes..]);
        }
        encoded[48 + source_key_bytes..52 + source_key_bytes]
            .copy_from_slice(&self.record.provider_count.to_be_bytes());
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8], codec: TaggedServingRunCodec) -> io::Result<Self> {
        let source_key_bytes = usize::from(codec.source_key_bytes);
        let expected_bytes = codec.record_bytes;
        if encoded.len() != expected_bytes {
            let detail = if encoded.len() < expected_bytes {
                "truncated"
            } else {
                "oversized"
            };
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{detail} tagged serving run record: expected {expected_bytes} bytes, got {}",
                    encoded.len()
                ),
            ));
        }
        let mut code_id = [0u8; 16];
        let mut provider_set_id = [0u8; 16];
        let mut price_set_id = [0u8; 16];
        code_id.copy_from_slice(&encoded[0..16]);
        provider_set_id.copy_from_slice(&encoded[16..32]);
        price_set_id.copy_from_slice(&encoded[32..48]);
        let mut source_key = [0u8; 4];
        if source_key_bytes > 0 {
            source_key[4 - source_key_bytes..].copy_from_slice(&encoded[48..48 + source_key_bytes]);
        }
        let source_key = u32::from_be_bytes(source_key);
        if u64::from(source_key) >= codec.source_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "tagged serving source_key {source_key} is outside source_count {}",
                    codec.source_count
                ),
            ));
        }
        Ok(Self {
            record: ServingRunRecord {
                code_id,
                provider_set_id,
                price_set_id,
                provider_count: u32::from_be_bytes(
                    encoded[48 + source_key_bytes..52 + source_key_bytes]
                        .try_into()
                        .map_err(to_invalid_data)?,
                ),
            },
            source_key,
        })
    }

    pub fn write_to<W: Write>(
        &self,
        writer: &mut W,
        codec: TaggedServingRunCodec,
    ) -> io::Result<()> {
        if u64::from(self.source_key) >= codec.source_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "tagged serving source_key {} is outside source_count {}",
                    self.source_key, codec.source_count,
                ),
            ));
        }
        writer.write_all(&self.record.code_id)?;
        writer.write_all(&self.record.provider_set_id)?;
        writer.write_all(&self.record.price_set_id)?;
        let source_key_bytes = usize::from(codec.source_key_bytes);
        if source_key_bytes > 0 {
            let source_key = self.source_key.to_be_bytes();
            writer.write_all(&source_key[4 - source_key_bytes..])?;
        }
        writer.write_all(&self.record.provider_count.to_be_bytes())
    }

    pub fn read_from<R: Read>(
        reader: &mut R,
        codec: TaggedServingRunCodec,
    ) -> io::Result<Option<Self>> {
        let record_bytes = codec.record_bytes;
        let mut encoded = [0u8; MAX_TAGGED_SERVING_RUN_RECORD_BYTES];
        let mut bytes_read = 0usize;
        while bytes_read < record_bytes {
            match reader.read(&mut encoded[bytes_read..record_bytes]) {
                Ok(0) if bytes_read == 0 => return Ok(None),
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "truncated tagged serving run record: expected {record_bytes} bytes, got {bytes_read}"
                        ),
                    ));
                }
                Ok(count) => bytes_read += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        Self::decode(&encoded[..record_bytes], codec).map(Some)
    }

    pub(super) fn same_identity(&self, other: &Self) -> bool {
        self.record.same_identity(&other.record) && self.source_key == other.source_key
    }
}

impl PartialEq for TaggedServingRunRecord {
    fn eq(&self, other: &Self) -> bool {
        self.same_identity(other)
    }
}

impl Eq for TaggedServingRunRecord {}

impl PartialOrd for TaggedServingRunRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TaggedServingRunRecord {
    fn cmp(&self, other: &Self) -> Ordering {
        self.record
            .cmp(&other.record)
            .then_with(|| self.source_key.cmp(&other.source_key))
    }
}

pub fn source_key_bits(source_count: u64) -> io::Result<u8> {
    const POSTGRES_INTEGER_SOURCE_CAPACITY: u64 = (i32::MAX as u64) + 1;
    if source_count == 0 || source_count > POSTGRES_INTEGER_SOURCE_CAPACITY {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "source_count must be in 1..=2^31 for PostgreSQL integer source keys",
        ));
    }
    if source_count == 1 {
        return Ok(0);
    }
    Ok((u64::BITS - (source_count - 1).leading_zeros()) as u8)
}

pub fn source_key_bytes(source_count: u64) -> io::Result<u8> {
    Ok(source_key_bits(source_count)?.div_ceil(8))
}

pub fn tagged_serving_run_record_bytes(source_count: u64) -> io::Result<usize> {
    Ok(SERVING_RUN_RECORD_BYTES + usize::from(source_key_bytes(source_count)?))
}

fn validate_source_key_bytes(source_count: u64, configured_bytes: u8) -> io::Result<()> {
    let expected_bytes = source_key_bytes(source_count)?;
    if configured_bytes != expected_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "source_key_bytes mismatch for source_count {source_count}: expected {expected_bytes}, got {configured_bytes}"
            ),
        ));
    }
    Ok(())
}

pub fn validate_partition_count(partition_count: usize) -> io::Result<()> {
    if !(1..=256).contains(&partition_count) || !partition_count.is_power_of_two() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("partition_count must be a power of two in 1..=256, got {partition_count}"),
        ));
    }
    Ok(())
}

/// Selects a partition from the leading bits of the code ID.
pub fn partition_for_code_id(code_id: &[u8; 16], partition_count: usize) -> io::Result<usize> {
    validate_partition_count(partition_count)?;
    let partition_bits = partition_count.trailing_zeros();
    if partition_bits == 0 {
        return Ok(0);
    }
    Ok(usize::from(code_id[0] >> (8 - partition_bits)))
}

pub fn partition_for_record(
    record: &ServingRunRecord,
    partition_count: usize,
) -> io::Result<usize> {
    partition_for_code_id(&record.code_id, partition_count)
}
