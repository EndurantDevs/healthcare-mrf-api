use super::super::*;
use super::support_tests::*;

#[test]
fn npi_scope_auth_workers_are_bounded_by_cpu_shards_and_cap() {
    assert_eq!(npi_scope_auth_worker_count(1, 192), 1);
    assert_eq!(npi_scope_auth_worker_count(64, 3), 3);
    assert_eq!(npi_scope_auth_worker_count(64, 192), 8);
}

#[test]
fn npi_scope_prepass_merges_shards_in_model_key_order() {
    let shared = shared_pattern_fixture(4, 2);
    let independent = independent_fixture();
    let temporary = tempfile::tempdir().unwrap();
    let output_path = temporary.path().join("v4-npi-scope.copy");
    let summary = extract_provider_graph_v4_npi_scope(
        &[shared.shard.clone(), independent.shard.clone()],
        &output_path,
    )
    .unwrap();

    assert_eq!(summary.format, "ptg2_provider_graph_v4_npi_scope_v1");
    assert_eq!(summary.row_count, 3);
    let output_bytes = fs::read(&output_path).unwrap();
    assert_eq!(summary.output_sha256, hex(&Sha256::digest(&output_bytes)));
    let expected_rows = vec![(0, 1_111_111_111), (1, 1_234_567_890), (2, 2_222_222_222)];
    assert_eq!(read_npi_scope_copy(&output_path).unwrap(), expected_rows);
    let mut expected_bytes = PG_COPY_HEADER.to_vec();
    for (key, npi) in expected_rows {
        expected_bytes.extend_from_slice(&2i16.to_be_bytes());
        expected_bytes.extend_from_slice(&4i32.to_be_bytes());
        expected_bytes.extend_from_slice(&key.to_be_bytes());
        expected_bytes.extend_from_slice(&8i32.to_be_bytes());
        expected_bytes.extend_from_slice(&(npi as i64).to_be_bytes());
    }
    expected_bytes.extend_from_slice(&(-1i16).to_be_bytes());
    assert_eq!(output_bytes, expected_bytes);
}

#[test]
fn npi_scope_output_refuses_existing_paths_without_mutation() {
    let fixture = shared_pattern_fixture(4, 2);
    let temporary = tempfile::tempdir().unwrap();
    let existing = temporary.path().join("existing.copy");
    fs::write(&existing, b"caller-owned").unwrap();

    assert!(
        extract_provider_graph_v4_npi_scope(std::slice::from_ref(&fixture.shard), &existing,)
            .is_err()
    );
    assert_eq!(fs::read(&existing).unwrap(), b"caller-owned");
    assert!(PgCopyFileWriter::create(&existing).is_err());
    assert_eq!(fs::read(&existing).unwrap(), b"caller-owned");

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        let target = temporary.path().join("must-not-be-created.copy");
        let link = temporary.path().join("dangling.copy");
        symlink(&target, &link).unwrap();
        assert!(
            extract_provider_graph_v4_npi_scope(std::slice::from_ref(&fixture.shard), &link,)
                .is_err()
        );
        assert!(fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(!target.exists());
        assert!(PgCopyFileWriter::create(&link).is_err());
        assert!(fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(!target.exists());
    }
}

#[test]
fn npi_scope_output_is_removed_after_partial_merge_failure() {
    let mut fixture = independent_fixture();
    let scope = &mut fixture.shard.provider_npi_scope;
    let mut bytes = fs::read(&scope.path).unwrap();
    let second_npi_offset = PG_COPY_HEADER.len() + 14 + 2 + 4;
    bytes[second_npi_offset..second_npi_offset + 8].copy_from_slice(&(MIN_NPI - 1).to_be_bytes());
    fs::write(&scope.path, &bytes).unwrap();
    scope.metadata.sha256 = hex(&Sha256::digest(&bytes));
    scope.metadata.binding_sha256 = hex(&npi_scope_binding_digest(&scope.metadata).unwrap());
    scope.metadata.shard_binding_sha256 =
        hex(&npi_scope_shard_binding_digest(&scope.metadata, &fixture.shard.shard_id).unwrap());
    let temporary = tempfile::tempdir().unwrap();
    let output = temporary.path().join("partial.copy");

    assert!(
        extract_provider_graph_v4_npi_scope(std::slice::from_ref(&fixture.shard), &output,)
            .is_err()
    );
    assert!(!output.exists());
}

#[test]
fn npi_scope_post_finish_race_preserves_the_foreign_replacement() {
    let fixture = shared_pattern_fixture(4, 2);
    let temporary = tempfile::tempdir().unwrap();
    let output = temporary.path().join("raced.copy");
    let error = extract_provider_graph_v4_npi_scope_inner_with_hook(
        std::slice::from_ref(&fixture.shard),
        &output,
        |path| {
            fs::remove_file(path).unwrap();
            fs::write(path, b"foreign-output").unwrap();
        },
    )
    .unwrap_err();

    assert!(error.to_string().contains("output path changed"));
    assert_eq!(fs::read(&output).unwrap(), b"foreign-output");
}

#[test]
fn npi_scope_validation_reads_one_descriptor_and_rejects_path_replacement() {
    let fixture = shared_pattern_fixture(4, 2);
    let temporary = tempfile::tempdir().unwrap();
    let output = temporary.path().join("scope.copy");
    let summary =
        extract_provider_graph_v4_npi_scope(std::slice::from_ref(&fixture.shard), &output).unwrap();
    let input = scope_input(&summary);
    let error = validate_npi_scope_input_with_hook(
        std::slice::from_ref(&fixture.shard),
        &input,
        &[1_234_567_890],
        |path| {
            fs::remove_file(path).unwrap();
            fs::write(path, b"foreign-output").unwrap();
        },
    )
    .unwrap_err();

    assert!(error.to_string().contains("prepass artifact changed"));
    assert_eq!(fs::read(&output).unwrap(), b"foreign-output");
}

#[cfg(unix)]
#[test]
fn npi_scope_validation_rejects_dangling_symlink_without_following_it() {
    use std::os::unix::fs::symlink;

    let fixture = shared_pattern_fixture(4, 2);
    let temporary = tempfile::tempdir().unwrap();
    let output = temporary.path().join("scope.copy");
    let summary =
        extract_provider_graph_v4_npi_scope(std::slice::from_ref(&fixture.shard), &output).unwrap();
    fs::remove_file(&output).unwrap();
    let target = temporary.path().join("must-not-be-created.copy");
    symlink(&target, &output).unwrap();

    assert!(validate_npi_scope_input(
        std::slice::from_ref(&fixture.shard),
        &scope_input(&summary),
        &[1_234_567_890],
    )
    .is_err());
    assert!(fs::symlink_metadata(&output)
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(!target.exists());
}

#[test]
fn npi_scope_requires_dense_reciprocal_global_count_metadata() {
    let fixture = shared_pattern_fixture(4, 2);
    let temporary = tempfile::tempdir().unwrap();
    for (name, record_format, member_global_count) in [
        (
            "standard",
            STANDARD_FORMAT,
            fixture
                .shard
                .provider_npi_group
                .metadata
                .member_global_count,
        ),
        ("missing-count", DENSE_FORMAT, None),
        (
            "wrong-count",
            DENSE_FORMAT,
            fixture
                .shard
                .provider_npi_group
                .metadata
                .member_global_count
                .map(|count| count + 1),
        ),
    ] {
        let mut shard = fixture.shard.clone();
        shard.provider_npi_group.metadata.record_format = record_format.to_owned();
        shard.provider_npi_group.metadata.member_global_count = member_global_count;
        let output = temporary.path().join(format!("{name}.copy"));
        assert!(
            extract_provider_graph_v4_npi_scope(std::slice::from_ref(&shard), &output).is_err(),
            "{name}",
        );
        assert!(
            expected_npi_scope_input_identity(std::slice::from_ref(&shard)).is_err(),
            "{name}",
        );
        assert!(!output.exists(), "{name}");
    }
}

#[test]
fn npi_scope_copy_reader_rejects_values_outside_exact_ten_digit_range() {
    let temporary = tempfile::tempdir().unwrap();
    for npi in [MIN_NPI - 1, MAX_NPI + 1] {
        let path = temporary.path().join(format!("{npi}.copy"));
        let mut writer = PgCopyFileWriter::create(&path).unwrap();
        writer
            .row(&[&0i32.to_be_bytes(), &(npi as i64).to_be_bytes()])
            .unwrap();
        writer.finish().unwrap();
        assert!(read_npi_scope_copy(&path).is_err(), "{npi}");
    }
}

#[test]
fn npi_scope_copy_reader_rejects_every_framing_boundary() {
    let temporary = tempfile::tempdir().unwrap();
    let rejects = |name: &str, bytes: &[u8]| {
        let path = temporary.path().join(name);
        fs::write(&path, bytes).unwrap();
        assert!(read_npi_scope_copy(&path).is_err(), "{name}");
    };

    rejects("truncated-header.copy", b"");
    rejects("invalid-header.copy", &[0; PG_COPY_HEADER.len()]);

    let mut bytes = PG_COPY_HEADER.to_vec();
    rejects("truncated-row-header.copy", &bytes);
    bytes.extend_from_slice(&1i16.to_be_bytes());
    rejects("wrong-field-count.copy", &bytes);

    let mut bytes = PG_COPY_HEADER.to_vec();
    bytes.extend_from_slice(&(-1i16).to_be_bytes());
    bytes.push(0);
    rejects("trailing-byte.copy", &bytes);

    let mut bytes = PG_COPY_HEADER.to_vec();
    bytes.extend_from_slice(&2i16.to_be_bytes());
    rejects("truncated-key-length.copy", &bytes);
    bytes.extend_from_slice(&3i32.to_be_bytes());
    rejects("wrong-key-width.copy", &bytes);

    let mut bytes = PG_COPY_HEADER.to_vec();
    bytes.extend_from_slice(&2i16.to_be_bytes());
    bytes.extend_from_slice(&4i32.to_be_bytes());
    bytes.extend_from_slice(&[0; 2]);
    rejects("truncated-key.copy", &bytes);

    let mut bytes = PG_COPY_HEADER.to_vec();
    bytes.extend_from_slice(&2i16.to_be_bytes());
    bytes.extend_from_slice(&4i32.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    rejects("truncated-npi-length.copy", &bytes);
    bytes.extend_from_slice(&7i32.to_be_bytes());
    rejects("wrong-npi-width.copy", &bytes);

    let mut bytes = PG_COPY_HEADER.to_vec();
    bytes.extend_from_slice(&2i16.to_be_bytes());
    bytes.extend_from_slice(&4i32.to_be_bytes());
    bytes.extend_from_slice(&(-1i32).to_be_bytes());
    bytes.extend_from_slice(&8i32.to_be_bytes());
    bytes.extend_from_slice(&(MIN_NPI as i64).to_be_bytes());
    bytes.extend_from_slice(&(-1i16).to_be_bytes());
    rejects("negative-key.copy", &bytes);

    let direct = |name: &str, bytes: &[u8], remaining_rows: u64| {
        let path = temporary.path().join(name);
        fs::write(&path, bytes).unwrap();
        let mut artifact = ValidatedNpiScopeArtifact {
            reader: BufReader::new(File::open(path).unwrap()),
            remaining_rows,
            previous_npi: 0,
            finished: false,
        };
        assert!(artifact.next_npi().is_err(), "{name}");
    };
    direct("truncated-trailer.copy", b"", 0);
    direct("truncated-source-row.copy", b"", 1);
    direct("truncated-source-length.copy", &1i16.to_be_bytes(), 1);
    let mut invalid_field_count = [0u8; 14];
    invalid_field_count[..2].copy_from_slice(&2i16.to_be_bytes());
    invalid_field_count[2..6].copy_from_slice(&8i32.to_be_bytes());
    invalid_field_count[6..].copy_from_slice(&MIN_NPI.to_be_bytes());
    direct("invalid-source-field-count.copy", &invalid_field_count, 1);
    let mut invalid_field_width = invalid_field_count;
    invalid_field_width[..2].copy_from_slice(&1i16.to_be_bytes());
    invalid_field_width[2..6].copy_from_slice(&7i32.to_be_bytes());
    direct("invalid-source-field-width.copy", &invalid_field_width, 1);
    let mut truncated_value = 1i16.to_be_bytes().to_vec();
    truncated_value.extend_from_slice(&8i32.to_be_bytes());
    truncated_value.extend_from_slice(&[0; 4]);
    direct("truncated-source-value.copy", &truncated_value, 1);
}
