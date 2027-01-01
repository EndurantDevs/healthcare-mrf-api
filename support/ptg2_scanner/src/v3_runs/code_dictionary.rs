use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};

pub const CODE_DICTIONARY_FORMAT: &str = "ptg2_v3_serving_code_dictionary";
pub const CODE_DICTIONARY_FORMAT_VERSION: u32 = 4;
pub const CODE_IDENTITY_VERSION: u32 = 4;
pub const COVERAGE_SCOPE_ID_BYTES: usize = 32;

const CODE_IDENTITY_DOMAIN: &[u8] = b"healthporta.ptg2.v3.serving-code-identity";
pub(super) const CODE_DICTIONARY_MAGIC: &[u8; 8] = b"PTG2CDR4";

pub fn parse_coverage_scope_id(value: &str) -> io::Result<[u8; COVERAGE_SCOPE_ID_BYTES]> {
    if value.len() != COVERAGE_SCOPE_ID_BYTES * 2
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID must be exactly 64 lowercase hex characters",
        ));
    }
    let mut scope = [0u8; COVERAGE_SCOPE_ID_BYTES];
    for (index, pair) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        scope[index] = (lower_hex_nibble(pair[0]) << 4) | lower_hex_nibble(pair[1]);
    }
    Ok(scope)
}

fn lower_hex_nibble(value: u8) -> u8 {
    match value {
        b'0'..=b'9' => value - b'0',
        b'a'..=b'f' => value - b'a' + 10,
        _ => unreachable!("coverage-scope syntax is validated before decoding"),
    }
}

/// Stable 128-bit identity for the exact strict-V3 code tuple.
pub fn natural_lean_code_identity(
    coverage_scope_id: &[u8; COVERAGE_SCOPE_ID_BYTES],
    reported_code_system: Option<&str>,
    reported_code: Option<&str>,
    negotiation_arrangement: Option<&str>,
    billing_code_type_version: Option<&str>,
    name: Option<&str>,
    description: Option<&str>,
) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(CODE_IDENTITY_DOMAIN);
    hasher.update([0]);
    hasher.update(CODE_IDENTITY_VERSION.to_be_bytes());
    update_required_identity_field(&mut hasher, coverage_scope_id);
    update_optional_identity_field(&mut hasher, reported_code_system);
    update_optional_identity_field(&mut hasher, reported_code);
    update_optional_identity_field(&mut hasher, negotiation_arrangement);
    update_optional_identity_field(&mut hasher, billing_code_type_version);
    update_optional_identity_field(&mut hasher, name);
    update_optional_identity_field(&mut hasher, description);
    let digest = hasher.finalize();
    let mut identity = [0u8; 16];
    identity.copy_from_slice(&digest[..16]);
    identity
}

fn update_required_identity_field(hasher: &mut Sha256, value: &[u8]) {
    hasher.update([1]);
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn update_optional_identity_field(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        None => hasher.update([0]),
        Some(value) => update_required_identity_field(hasher, value.as_bytes()),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NaturalLeanCode {
    pub code_id: [u8; 16],
    pub coverage_scope_id: [u8; COVERAGE_SCOPE_ID_BYTES],
    pub reported_code_system: Option<String>,
    pub reported_code: Option<String>,
    pub negotiation_arrangement: Option<String>,
    pub billing_code_type_version: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub struct NaturalLeanCodeFields<'a> {
    pub coverage_scope_id: &'a [u8; COVERAGE_SCOPE_ID_BYTES],
    pub reported_code_system: Option<&'a str>,
    pub reported_code: Option<&'a str>,
    pub negotiation_arrangement: Option<&'a str>,
    pub billing_code_type_version: Option<&'a str>,
    pub name: Option<&'a str>,
    pub description: Option<&'a str>,
}

impl NaturalLeanCodeFields<'_> {
    pub fn identity(&self) -> [u8; 16] {
        natural_lean_code_identity(
            self.coverage_scope_id,
            self.reported_code_system,
            self.reported_code,
            self.negotiation_arrangement,
            self.billing_code_type_version,
            self.name,
            self.description,
        )
    }

    pub(super) fn into_owned(self, code_id: [u8; 16]) -> NaturalLeanCode {
        NaturalLeanCode {
            code_id,
            coverage_scope_id: *self.coverage_scope_id,
            reported_code_system: self.reported_code_system.map(str::to_owned),
            reported_code: self.reported_code.map(str::to_owned),
            negotiation_arrangement: self.negotiation_arrangement.map(str::to_owned),
            billing_code_type_version: self.billing_code_type_version.map(str::to_owned),
            name: self.name.map(str::to_owned),
            description: self.description.map(str::to_owned),
        }
    }

    pub(super) fn matches(self, code: &NaturalLeanCode) -> bool {
        code.coverage_scope_id == *self.coverage_scope_id
            && code.reported_code_system.as_deref() == self.reported_code_system
            && code.reported_code.as_deref() == self.reported_code
            && code.negotiation_arrangement.as_deref() == self.negotiation_arrangement
            && code.billing_code_type_version.as_deref() == self.billing_code_type_version
            && code.name.as_deref() == self.name
            && code.description.as_deref() == self.description
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PreparedNaturalLeanCode {
    code_id: [u8; 16],
}

impl PreparedNaturalLeanCode {
    pub(super) fn new(code_id: [u8; 16]) -> Self {
        Self { code_id }
    }

    pub fn code_id(self) -> [u8; 16] {
        self.code_id
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CodeDictionaryFile {
    pub path: PathBuf,
    pub record_count: u64,
    pub bytes: u64,
    pub sha256: [u8; 32],
}

pub(super) fn write_code_dictionary_record<W: Write>(
    writer: &mut W,
    code: &NaturalLeanCode,
) -> io::Result<()> {
    writer.write_all(&code.code_id)?;
    writer.write_all(&code.coverage_scope_id)?;
    write_dictionary_optional_text(writer, code.reported_code_system.as_deref())?;
    write_dictionary_optional_text(writer, code.reported_code.as_deref())?;
    write_dictionary_optional_text(writer, code.negotiation_arrangement.as_deref())?;
    write_dictionary_optional_text(writer, code.billing_code_type_version.as_deref())?;
    write_dictionary_optional_text(writer, code.name.as_deref())?;
    write_dictionary_optional_text(writer, code.description.as_deref())
}

fn write_dictionary_text<W: Write>(writer: &mut W, value: &str) -> io::Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary text exceeds u32 length",
        )
    })?;
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(value.as_bytes())
}

fn write_dictionary_optional_text<W: Write>(writer: &mut W, value: Option<&str>) -> io::Result<()> {
    match value {
        None => writer.write_all(&[0]),
        Some(value) => {
            writer.write_all(&[1])?;
            write_dictionary_text(writer, value)
        }
    }
}

pub fn read_code_dictionary(path: impl AsRef<Path>) -> io::Result<Vec<NaturalLeanCode>> {
    let path = path.as_ref();
    let file_bytes = path.metadata()?.len();
    read_code_dictionary_inner(path, file_bytes, None)
}

pub fn read_code_dictionary_exact(
    path: impl AsRef<Path>,
    expected_record_count: u64,
    expected_file_bytes: u64,
) -> io::Result<Vec<NaturalLeanCode>> {
    let path = path.as_ref();
    let actual_file_bytes = path.metadata()?.len();
    if actual_file_bytes != expected_file_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary byte count changed before parsing",
        ));
    }
    read_code_dictionary_inner(path, actual_file_bytes, Some(expected_record_count))
}

fn read_code_dictionary_inner(
    path: &Path,
    file_bytes: u64,
    expected_record_count: Option<u64>,
) -> io::Result<Vec<NaturalLeanCode>> {
    const HEADER_BYTES: u64 = 8 + 4 + 8;
    const MINIMUM_RECORD_BYTES: u64 = 16 + COVERAGE_SCOPE_ID_BYTES as u64 + 6;

    if file_bytes < HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary is shorter than its header",
        ));
    }
    let mut reader = BufReader::new(File::open(path)?);
    let mut magic = [0u8; CODE_DICTIONARY_MAGIC.len()];
    reader.read_exact(&mut magic)?;
    if &magic != CODE_DICTIONARY_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary has invalid magic",
        ));
    }
    let version = read_u32(&mut reader)?;
    if version != CODE_DICTIONARY_FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "serving code dictionary version mismatch: expected {CODE_DICTIONARY_FORMAT_VERSION}, got {version}"
            ),
        ));
    }
    let record_count = read_u64(&mut reader)?;
    if expected_record_count.is_some_and(|expected| expected != record_count) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary record count differs from its authenticated manifest",
        ));
    }
    let minimum_file_bytes = record_count
        .checked_mul(MINIMUM_RECORD_BYTES)
        .and_then(|bytes| bytes.checked_add(HEADER_BYTES))
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "serving code dictionary minimum size overflow",
            )
        })?;
    if minimum_file_bytes > file_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary record count cannot fit in the file",
        ));
    }
    let capacity = usize::try_from(record_count).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary record count exceeds addressable memory",
        )
    })?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(capacity.min(1_000_000))
        .map_err(|_| io::Error::other("serving code dictionary record allocation failed"))?;
    for _ in 0..record_count {
        let mut code_id = [0u8; 16];
        reader.read_exact(&mut code_id)?;
        let mut coverage_scope_id = [0u8; COVERAGE_SCOPE_ID_BYTES];
        reader.read_exact(&mut coverage_scope_id)?;
        let reported_code_system = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let reported_code = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let negotiation_arrangement = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let billing_code_type_version = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let name = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let description = read_dictionary_optional_text(&mut reader, file_bytes)?;
        let expected = natural_lean_code_identity(
            &coverage_scope_id,
            reported_code_system.as_deref(),
            reported_code.as_deref(),
            negotiation_arrangement.as_deref(),
            billing_code_type_version.as_deref(),
            name.as_deref(),
            description.as_deref(),
        );
        if expected != code_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving code dictionary tuple does not match its code identity",
            ));
        }
        records.push(NaturalLeanCode {
            code_id,
            coverage_scope_id,
            reported_code_system,
            reported_code,
            negotiation_arrangement,
            billing_code_type_version,
            name,
            description,
        });
    }
    let mut trailing = [0u8; 1];
    if reader.read(&mut trailing)? != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary has trailing bytes",
        ));
    }
    Ok(records)
}

fn read_u32<R: Read>(reader: &mut R) -> io::Result<u32> {
    let mut value = [0u8; 4];
    reader.read_exact(&mut value)?;
    Ok(u32::from_be_bytes(value))
}

fn read_u64<R: Read>(reader: &mut R) -> io::Result<u64> {
    let mut value = [0u8; 8];
    reader.read_exact(&mut value)?;
    Ok(u64::from_be_bytes(value))
}

fn read_dictionary_text<R: Read + Seek>(reader: &mut R, file_bytes: u64) -> io::Result<String> {
    let length = u64::from(read_u32(reader)?);
    let position = reader.stream_position()?;
    if position > file_bytes || length > file_bytes - position {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary text length exceeds remaining file bytes",
        ));
    }
    let length = usize::try_from(length).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "serving code dictionary text length exceeds addressable memory",
        )
    })?;
    let mut value = Vec::new();
    value
        .try_reserve_exact(length)
        .map_err(|_| io::Error::other("serving code dictionary text allocation failed"))?;
    value.resize(length, 0);
    reader.read_exact(&mut value)?;
    String::from_utf8(value).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("serving code dictionary contains invalid UTF-8: {error}"),
        )
    })
}

fn read_dictionary_optional_text<R: Read + Seek>(
    reader: &mut R,
    file_bytes: u64,
) -> io::Result<Option<String>> {
    let mut tag = [0u8; 1];
    reader.read_exact(&mut tag)?;
    match tag[0] {
        0 => Ok(None),
        1 => read_dictionary_text(reader, file_bytes).map(Some),
        value => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("serving code dictionary has invalid nullable tag {value}"),
        )),
    }
}
