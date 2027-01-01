use super::audit::stratified_audit_ordinal;
use super::codec::to_invalid_data;
use super::fixed_sort::FixedSortRecord;
use super::*;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

mod sorting;

static NEXT_TEST_DIRECTORY_ID: AtomicU64 = AtomicU64::new(0);

struct TestDirectory {
    path: PathBuf,
}

impl TestDirectory {
    fn new(label: &str) -> Self {
        loop {
            let id = NEXT_TEST_DIRECTORY_ID.fetch_add(1, AtomicOrdering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "ptg2-v3-runs-{label}-{}-{id:016x}",
                std::process::id()
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("failed to create test directory: {error}"),
            }
        }
    }

    fn join(&self, path: &str) -> PathBuf {
        self.path.join(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn record(code: u8, provider: u8, price: u8, provider_count: u32) -> ServingRunRecord {
    ServingRunRecord {
        code_id: [code; 16],
        provider_set_id: [provider; 16],
        price_set_id: [price; 16],
        provider_count,
    }
}

fn write_records(path: &Path, records: &[ServingRunRecord]) {
    let file = File::create(path).unwrap();
    let mut writer = BufWriter::new(file);
    for record in records {
        record.write_to(&mut writer).unwrap();
    }
    writer.flush().unwrap();
}

fn read_records(path: &Path) -> Vec<ServingRunRecord> {
    let file = File::open(path).unwrap();
    let mut reader = BufReader::new(file);
    let mut records = Vec::new();
    while let Some(record) = ServingRunRecord::read_from(&mut reader).unwrap() {
        records.push(record);
    }
    records
}

fn directory_is_empty(path: &Path) -> bool {
    fs::read_dir(path).unwrap().next().is_none()
}

#[test]
fn audit_candidates_include_every_small_stream_row_in_raw_big_endian_format() {
    let base = TestDirectory::new("audit-small");
    let path = base.join("audit-candidates.bin");
    let mut selector = AuditCandidateSelector::new(3);
    selector.observe(1, 11, 21, 41, 31).unwrap();
    selector.observe(2, 12, 22, 42, 32).unwrap();
    selector.observe(3, 13, 23, 43, 33).unwrap();
    let records = selector.finish().unwrap();

    let summary = write_audit_candidate_file(&path, 3, records).unwrap();

    assert_eq!(summary.byte_count, 3 * AUDIT_CANDIDATE_RECORD_BYTES as u64);
    let bytes = fs::read(&path).unwrap();
    assert_eq!(bytes.len(), 3 * AUDIT_CANDIDATE_RECORD_BYTES);
    assert_eq!(
        &bytes[..AUDIT_CANDIDATE_RECORD_BYTES],
        &[0, 0, 0, 1, 0, 0, 0, 11, 0, 0, 0, 21, 0, 0, 0, 41, 0, 0, 0, 31,]
    );
    let expected_digest: [u8; 32] = Sha256::digest(&bytes).into();
    assert_eq!(summary.sha256, expected_digest);
    assert_eq!(read_audit_candidate_file(&path).unwrap(), records);
}

#[test]
fn audit_candidates_are_deterministic_equal_interval_and_bounded() {
    let population_count = 8_193u64;
    let collect = || {
        let mut selector = AuditCandidateSelector::new(population_count);
        for ordinal in 0..population_count {
            selector.observe(ordinal as u32, 7, 9, 10, 11).unwrap();
        }
        selector.finish().unwrap().to_vec()
    };

    let first = collect();
    let second = collect();

    assert_eq!(first, second);
    assert_eq!(first.len(), AUDIT_CANDIDATE_MAX_RECORDS);
    assert_eq!(first.first().unwrap().code_key, 0);
    assert_eq!(first.last().unwrap().code_key, 8_192);
    for (index, record) in first.iter().enumerate() {
        assert_eq!(
            u64::from(record.code_key),
            stratified_audit_ordinal(
                population_count,
                AUDIT_CANDIDATE_MAX_RECORDS as u64,
                index as u64,
            )
        );
    }
}

#[test]
fn audit_candidate_selector_rejects_incomplete_or_excess_streams() {
    let mut incomplete = AuditCandidateSelector::new(2);
    incomplete.observe(1, 2, 3, 4, 5).unwrap();
    assert!(incomplete.finish().is_err());

    let mut excess = AuditCandidateSelector::new(1);
    excess.observe(1, 2, 3, 4, 5).unwrap();
    assert!(excess.observe(6, 7, 8, 9, 10).is_err());
}

#[test]
fn codec_roundtrip_and_exact_big_endian_bytes() {
    let record = ServingRunRecord {
        code_id: [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f,
        ],
        provider_set_id: [
            0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
            0x1e, 0x1f,
        ],
        price_set_id: [
            0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d,
            0x2e, 0x2f,
        ],
        provider_count: 0x0102_0304,
    };
    let expected = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
        0x1e, 0x1f, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c,
        0x2d, 0x2e, 0x2f, 0x01, 0x02, 0x03, 0x04,
    ];

    assert_eq!(record.encode(), expected);
    let decoded = ServingRunRecord::decode(&expected).unwrap();
    assert_eq!(decoded.code_id, record.code_id);
    assert_eq!(decoded.provider_set_id, record.provider_set_id);
    assert_eq!(decoded.price_set_id, record.price_set_id);
    assert_eq!(decoded.provider_count, record.provider_count);

    let different_payload = ServingRunRecord {
        provider_count: 99,
        ..record
    };
    assert_eq!(record.cmp(&different_payload), Ordering::Equal);
    assert_eq!(record, different_payload);
}

#[test]
fn tagged_codec_uses_minimum_source_width_at_boundaries() {
    let row = record(0, 1, 2, 3);
    for (source_count, expected_bits, expected_bytes, source_key) in [
        (1, 0, 0, 0),
        (2, 1, 1, 1),
        (256, 8, 1, 255),
        (257, 9, 2, 256),
        (65_536, 16, 2, 65_535),
        (65_537, 17, 3, 65_536),
        (1 << 24, 24, 3, (1 << 24) - 1),
        ((1 << 24) + 1, 25, 4, 1 << 24),
        (1_u64 << 31, 31, 4, i32::MAX as u32),
    ] {
        assert_eq!(source_key_bits(source_count).unwrap(), expected_bits);
        assert_eq!(source_key_bytes(source_count).unwrap(), expected_bytes);
        assert_eq!(
            tagged_serving_run_record_bytes(source_count).unwrap(),
            SERVING_RUN_RECORD_BYTES + usize::from(expected_bytes)
        );
        let tagged = TaggedServingRunRecord {
            record: row,
            source_key,
        };
        let codec = TaggedServingRunCodec::new(source_count, expected_bytes).unwrap();
        let encoded = tagged.encode(codec).unwrap();
        assert_eq!(
            encoded.len(),
            SERVING_RUN_RECORD_BYTES + usize::from(expected_bytes)
        );
        if source_count == 1 {
            assert_eq!(encoded, row.encode());
        }
        assert_eq!(
            TaggedServingRunRecord::decode(&encoded, codec).unwrap(),
            tagged
        );
        assert!(TaggedServingRunRecord::decode(&encoded[..encoded.len() - 1], codec).is_err());
        let mut truncated_reader = io::Cursor::new(&encoded[..encoded.len() - 1]);
        assert!(TaggedServingRunRecord::read_from(&mut truncated_reader, codec).is_err());
        let mut oversized = encoded.clone();
        oversized.push(0);
        assert!(TaggedServingRunRecord::decode(&oversized, codec).is_err());
    }
    let row = TaggedServingRunRecord {
        record: row,
        source_key: 2,
    };
    assert!(row
        .encode(TaggedServingRunCodec::new(2, 1).unwrap())
        .is_err());
    assert!(TaggedServingRunCodec::new(2, 2).is_err());
    let mut out_of_range = TaggedServingRunRecord {
        record: row.record,
        source_key: 0,
    }
    .encode(TaggedServingRunCodec::new(2, 1).unwrap())
    .unwrap();
    out_of_range[48] = 2;
    assert!(TaggedServingRunRecord::decode(
        &out_of_range,
        TaggedServingRunCodec::new(2, 1).unwrap(),
    )
    .is_err());
    for source_count in [0, (1_u64 << 31) + 1] {
        assert!(source_key_bits(source_count).is_err());
        assert!(source_key_bytes(source_count).is_err());
        assert!(tagged_serving_run_record_bytes(source_count).is_err());
    }
}

#[test]
fn tagged_record_codec_exposes_exact_width_and_identity_contract() {
    let codec = TaggedServingRunCodec::new(257, 2).unwrap();
    assert_eq!(codec.source_count(), 257);
    assert_eq!(codec.source_key_bytes(), 2);
    assert_eq!(codec.record_bytes(), SERVING_RUN_RECORD_BYTES + 2);

    let base_record = record(1, 2, 3, 4);
    let same_identity = record(1, 2, 3, 99);
    assert_eq!(base_record, same_identity);
    let tagged = TaggedServingRunRecord {
        record: base_record,
        source_key: 256,
    };
    let encoded = tagged.encode(codec).unwrap();
    assert_eq!(encoded.len(), codec.record_bytes());
    assert_eq!(&encoded[48..50], &[1, 0]);
    assert_eq!(
        TaggedServingRunRecord::decode(&encoded, codec).unwrap(),
        tagged
    );

    let outside_scope = TaggedServingRunRecord {
        source_key: 257,
        ..tagged
    };
    assert!(outside_scope.encode(codec).is_err());
}

#[test]
fn coverage_scope_id_requires_exact_lowercase_hex() {
    let encoded = "00112233445566778899aabbccddeeff0123456789abcdef0011223344556677";
    assert_eq!(
        parse_coverage_scope_id(encoded).unwrap(),
        [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x00, 0x11, 0x22, 0x33,
            0x44, 0x55, 0x66, 0x77,
        ]
    );
    for invalid in [
        "",
        "00112233445566778899aabbccddeeff0123456789abcdef001122334455667",
        "00112233445566778899aabbccddeeff0123456789abcdef00112233445566770",
        "00112233445566778899aabbccddeeff0123456789abcdef001122334455667A",
        "00112233445566778899aabbccddeeff0123456789abcdef001122334455667g",
        " 0112233445566778899aabbccddeeff0123456789abcdef0011223344556677",
    ] {
        let error = parse_coverage_scope_id(invalid).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}

#[test]
fn natural_lean_code_identity_covers_scope_code_and_arrangement() {
    let scope = [0x11; COVERAGE_SCOPE_ID_BYTES];
    let other_scope = [0x22; COVERAGE_SCOPE_ID_BYTES];
    let identity = natural_lean_code_identity(
        &scope,
        Some("CPT"),
        Some("99213"),
        Some("FFS"),
        Some("2026"),
        Some("Office visit"),
        Some("Established patient visit"),
    );
    assert_eq!(
        identity,
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some("2026"),
            Some("Office visit"),
            Some("Established patient visit"),
        )
    );
    assert_ne!(
        identity,
        natural_lean_code_identity(
            &other_scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some("2026"),
            Some("Office visit"),
            Some("Established patient visit"),
        )
    );
    assert_ne!(
        natural_lean_code_identity(&scope, None, Some("99213"), Some("FFS"), None, None, None),
        natural_lean_code_identity(
            &scope,
            Some(""),
            Some("99213"),
            Some("FFS"),
            None,
            None,
            None,
        )
    );
    assert_ne!(
        natural_lean_code_identity(&scope, Some("CPT"), None, Some("FFS"), None, None, None),
        natural_lean_code_identity(&scope, Some("CPT"), Some(""), Some("FFS"), None, None, None,)
    );
    assert_ne!(
        identity,
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("BUNDLE"),
            Some("2026"),
            Some("Office visit"),
            Some("Established patient visit"),
        )
    );
    assert_ne!(
        natural_lean_code_identity(&scope, Some("CPT"), Some("99213"), None, None, None, None),
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some(""),
            None,
            None,
            None,
        )
    );
    for variant in [
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some("2025"),
            Some("Office visit"),
            Some("Established patient visit"),
        ),
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some("2026"),
            Some("Different source name"),
            Some("Established patient visit"),
        ),
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some("2026"),
            Some("Office visit"),
            Some("Different source description"),
        ),
    ] {
        assert_ne!(identity, variant);
    }
    assert_ne!(
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            None,
            None,
            None,
        ),
        natural_lean_code_identity(
            &scope,
            Some("CPT"),
            Some("99213"),
            Some("FFS"),
            Some(""),
            Some(""),
            Some(""),
        )
    );
}

#[test]
fn invalid_partition_configurations_are_rejected() {
    for partition_count in [0, 3, 255, 257] {
        let error = validate_partition_count(partition_count).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    for partition_count in [1, 2, 4, 8, 16, 32, 64, 128, 256] {
        validate_partition_count(partition_count).unwrap();
    }
}

#[test]
fn partitioning_uses_leading_code_id_bits_deterministically() {
    let mut code_id = [0u8; 16];
    code_id[0] = 0b1011_0110;

    let expected = [(1, 0), (2, 1), (4, 2), (8, 5), (16, 11), (256, 182)];
    for (partition_count, partition_index) in expected {
        assert_eq!(
            partition_for_code_id(&code_id, partition_count).unwrap(),
            partition_index
        );
        assert_eq!(
            partition_for_code_id(&code_id, partition_count).unwrap(),
            partition_index
        );
    }
}

#[test]
fn partition_writer_opens_only_used_files() {
    let base = TestDirectory::new("partition-writer");
    let directory = base.join("partitions");
    let mut writer =
        ServingRunPartitionWriter::with_buffer_capacity(&directory, 4, "worker0001", 52).unwrap();
    assert!(directory_is_empty(&directory));

    assert_eq!(writer.write_record(&record(0x00, 1, 1, 2)).unwrap(), 0);
    assert_eq!(writer.write_record(&record(0x01, 2, 2, 3)).unwrap(), 0);
    assert_eq!(writer.write_record(&record(0xff, 3, 3, 4)).unwrap(), 3);
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);

    let output = writer.finish().unwrap();
    let files = output.partition_files;
    assert!(output.code_dictionary_file.is_none());
    assert_eq!(files.len(), 2);
    assert_eq!(files[0].partition_index, 0);
    assert_eq!(files[0].record_count, 2);
    assert_eq!(files[1].partition_index, 3);
    assert_eq!(files[1].record_count, 1);
    assert_eq!(files[0].bytes, 104);
    assert_eq!(files[1].bytes, 52);
    assert_eq!(fs::metadata(&files[0].path).unwrap().len(), 104);
    assert_eq!(fs::metadata(&files[1].path).unwrap().len(), 52);
    assert!(files
        .iter()
        .all(|file| file.path.extension().is_some_and(|value| value == "ready")));
    assert!(fs::read_dir(&directory).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains("partial")));
}

#[test]
fn default_writer_and_fixed_record_helpers_are_exact() {
    let base = TestDirectory::new("default-writer");
    let writer = ServingRunPartitionWriter::new(base.join("runs"), 4, "worker-default")
        .expect("default partition writer");
    drop(writer);

    let assigned = AssignedServingRecord([7; ASSIGNED_SERVING_RECORD_BYTES]);
    assigned.validate_duplicate(&assigned).unwrap();

    let error = to_invalid_data("invalid test value");
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid test value");
}

#[test]
fn code_dictionary_roundtrips_nullable_tuple_and_rejects_corruption() {
    let base = TestDirectory::new("code-dictionary");
    let directory = base.join("runs");
    let mut writer =
        ServingRunPartitionWriter::with_buffer_capacity(&directory, 4, "worker-codes", 52).unwrap();
    let coverage_scope_id = [0x5a; COVERAGE_SCOPE_ID_BYTES];
    let code_fields = NaturalLeanCodeFields {
        coverage_scope_id: &coverage_scope_id,
        reported_code_system: None,
        reported_code: Some(""),
        negotiation_arrangement: Some("FFS"),
        billing_code_type_version: Some("2026"),
        name: Some("Source name"),
        description: Some("Source description"),
    };
    let code_id = code_fields.identity();
    let record = ServingRunRecord {
        code_id,
        provider_set_id: [1; 16],
        price_set_id: [2; 16],
        provider_count: 3,
    };
    let prepared = writer.register_natural_lean_code(code_fields).unwrap();
    assert_eq!(prepared.code_id(), code_id);
    writer
        .write_prepared_natural_lean_record(&record, prepared)
        .unwrap();
    writer
        .write_prepared_natural_lean_record(&record, prepared)
        .unwrap();
    let output = writer.finish().unwrap();
    let dictionary = output.code_dictionary_file.unwrap();
    assert_eq!(dictionary.record_count, 1);
    assert_eq!(
        read_code_dictionary_exact(&dictionary.path, dictionary.record_count, dictionary.bytes,)
            .unwrap(),
        vec![NaturalLeanCode {
            code_id,
            coverage_scope_id,
            reported_code_system: None,
            reported_code: Some("".to_string()),
            negotiation_arrangement: Some("FFS".to_string()),
            billing_code_type_version: Some("2026".to_string()),
            name: Some("Source name".to_string()),
            description: Some("Source description".to_string()),
        }]
    );

    let bytes = fs::read(&dictionary.path).unwrap();
    assert_eq!(&bytes[..8], b"PTG2CDR4");
    assert_eq!(&bytes[8..12], &CODE_DICTIONARY_FORMAT_VERSION.to_be_bytes());
    assert_eq!(&bytes[36..68], &coverage_scope_id);
    let truncated = base.join("truncated.codes");
    fs::write(&truncated, &bytes[..bytes.len() - 1]).unwrap();
    assert!(read_code_dictionary(&truncated).is_err());
    let trailing = base.join("trailing.codes");
    let mut trailing_bytes = bytes;
    trailing_bytes.push(0);
    fs::write(&trailing, trailing_bytes).unwrap();
    assert!(read_code_dictionary(&trailing).is_err());

    let mut impossible_count_bytes = fs::read(&dictionary.path).unwrap();
    impossible_count_bytes[12..20].copy_from_slice(&u64::MAX.to_be_bytes());
    let impossible_count = base.join("impossible-count.codes");
    fs::write(&impossible_count, &impossible_count_bytes).unwrap();
    let count_error = read_code_dictionary_exact(
        &impossible_count,
        dictionary.record_count,
        impossible_count_bytes.len() as u64,
    )
    .unwrap_err();
    assert_eq!(count_error.kind(), io::ErrorKind::InvalidData);
    assert!(count_error.to_string().contains("authenticated manifest"));

    let mut impossible_text_bytes = fs::read(&dictionary.path).unwrap();
    impossible_text_bytes[70..74].copy_from_slice(&u32::MAX.to_be_bytes());
    let impossible_text = base.join("impossible-text.codes");
    fs::write(&impossible_text, &impossible_text_bytes).unwrap();
    let text_error = read_code_dictionary_exact(
        &impossible_text,
        dictionary.record_count,
        impossible_text_bytes.len() as u64,
    )
    .unwrap_err();
    assert_eq!(text_error.kind(), io::ErrorKind::InvalidData);
    assert!(text_error.to_string().contains("remaining file bytes"));
}

#[test]
fn arrangement_variants_produce_distinct_code_ids_and_dictionary_rows() {
    let base = TestDirectory::new("code-arrangements");
    let mut writer = ServingRunPartitionWriter::with_buffer_capacity(
        base.join("runs"),
        4,
        "arrangements",
        SERVING_RUN_RECORD_BYTES,
    )
    .unwrap();
    let coverage_scope_id = [0x33; COVERAGE_SCOPE_ID_BYTES];
    let ffs_id = natural_lean_code_identity(
        &coverage_scope_id,
        Some("CPT"),
        Some("99213"),
        Some("FFS"),
        None,
        None,
        None,
    );
    let bundle_id = natural_lean_code_identity(
        &coverage_scope_id,
        Some("CPT"),
        Some("99213"),
        Some("BUNDLE"),
        None,
        None,
        None,
    );
    assert_ne!(ffs_id, bundle_id);

    for (code_id, arrangement) in [(ffs_id, "FFS"), (bundle_id, "BUNDLE")] {
        let code_fields = NaturalLeanCodeFields {
            coverage_scope_id: &coverage_scope_id,
            reported_code_system: Some("CPT"),
            reported_code: Some("99213"),
            negotiation_arrangement: Some(arrangement),
            billing_code_type_version: None,
            name: None,
            description: None,
        };
        writer
            .write_natural_lean_record(
                &ServingRunRecord {
                    code_id,
                    provider_set_id: [1; 16],
                    price_set_id: [2; 16],
                    provider_count: 3,
                },
                code_fields,
            )
            .unwrap();
    }

    let output = writer.finish().unwrap();
    assert_eq!(
        output
            .partition_files
            .iter()
            .map(|file| file.record_count)
            .sum::<u64>(),
        2
    );
    assert!(output
        .partition_files
        .iter()
        .all(|file| file.bytes == file.record_count * SERVING_RUN_RECORD_BYTES as u64));
    let dictionary = output.code_dictionary_file.unwrap();
    assert_eq!(dictionary.record_count, 2);
    let rows = read_code_dictionary(&dictionary.path).unwrap();
    assert_eq!(rows.len(), 2);
    for (code_id, arrangement) in [(ffs_id, "FFS"), (bundle_id, "BUNDLE")] {
        let row = rows.iter().find(|row| row.code_id == code_id).unwrap();
        assert_eq!(row.coverage_scope_id, coverage_scope_id);
        assert_eq!(row.reported_code_system.as_deref(), Some("CPT"));
        assert_eq!(row.reported_code.as_deref(), Some("99213"));
        assert_eq!(row.negotiation_arrangement.as_deref(), Some(arrangement));
    }
}

#[test]
fn code_dictionary_detects_identity_tuple_collision() {
    let base = TestDirectory::new("code-collision");
    let mut writer =
        ServingRunPartitionWriter::with_buffer_capacity(base.join("runs"), 4, "collision", 52)
            .unwrap();
    let coverage_scope_id = [0x11; COVERAGE_SCOPE_ID_BYTES];
    let code_id = natural_lean_code_identity(
        &coverage_scope_id,
        Some("CPT"),
        Some("99213"),
        Some("FFS"),
        None,
        None,
        None,
    );
    writer.code_dictionary.insert(
        code_id,
        NaturalLeanCode {
            code_id,
            coverage_scope_id,
            reported_code_system: Some("CPT".to_string()),
            reported_code: Some("99213".to_string()),
            negotiation_arrangement: Some("BUNDLE".to_string()),
            billing_code_type_version: None,
            name: None,
            description: None,
        },
    );
    let code_fields = NaturalLeanCodeFields {
        coverage_scope_id: &coverage_scope_id,
        reported_code_system: Some("CPT"),
        reported_code: Some("99213"),
        negotiation_arrangement: Some("FFS"),
        billing_code_type_version: None,
        name: None,
        description: None,
    };
    let error = writer
        .write_natural_lean_record(
            &ServingRunRecord {
                code_id,
                provider_set_id: [1; 16],
                price_set_id: [2; 16],
                provider_count: 1,
            },
            code_fields,
        )
        .unwrap_err();
    assert!(error.to_string().contains("collision"));
}

#[test]
fn dropped_or_failed_partition_writer_leaves_no_ready_partial() {
    let base = TestDirectory::new("partition-cancel");
    let cancelled_directory = base.join("cancelled");
    {
        let mut writer = ServingRunPartitionWriter::with_buffer_capacity(
            &cancelled_directory,
            4,
            "cancelled",
            52,
        )
        .unwrap();
        writer.write_record(&record(0x00, 1, 1, 2)).unwrap();
    }
    assert!(directory_is_empty(&cancelled_directory));

    let failed_directory = base.join("failed");
    let mut writer =
        ServingRunPartitionWriter::with_buffer_capacity(&failed_directory, 4, "failed", 52)
            .unwrap();
    writer.write_record(&record(0x00, 1, 1, 2)).unwrap();
    let conflicting_ready_path = writer.ready_path(0);
    fs::create_dir(&conflicting_ready_path).unwrap();
    let error = writer.finish().unwrap_err();
    assert!(matches!(
        error.kind(),
        io::ErrorKind::AlreadyExists | io::ErrorKind::IsADirectory
    ));
    assert!(fs::read_dir(&failed_directory).unwrap().all(|entry| {
        let entry = entry.unwrap();
        entry.path() == conflicting_ready_path
            || !entry.file_name().to_string_lossy().ends_with(".ready")
    }));
    assert!(fs::read_dir(&failed_directory).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .contains("partial")));
}
