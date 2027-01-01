use super::super::fixed_sort::FixedSortRecord;
use super::super::scratch::{
    create_unique_file, BoundedRunAccumulator, TemporaryFiles, TemporaryRunMerger,
    DEFAULT_SORT_MERGE_FAN_IN,
};
use super::super::*;
use super::{directory_is_empty, read_records, record, write_records, TestDirectory};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

struct MetadataTestRunMerger<'a> {
    directory: &'a Path,
    temporary_files: &'a mut TemporaryFiles,
}

impl TemporaryRunMerger for MetadataTestRunMerger<'_> {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf> {
        let (path, file) = create_unique_file(self.directory, "metadata-merge")?;
        drop(file);
        self.temporary_files.track(path.clone());
        self.temporary_files.remove_all(&run_paths)?;
        Ok(path)
    }
}

#[test]
fn tagged_sort_orders_by_source_and_preserves_duplicate_multiplicity_across_spills() {
    let base = TestDirectory::new("tagged-sort");
    let source_one_path = base.join("source-one.ready");
    let source_zero_path = base.join("source-zero.ready");
    let output_path = base.join("tagged.sorted");
    let row = record(0, 1, 2, 3);
    write_records(&source_one_path, &[row]);
    write_records(&source_zero_path, &vec![row; 65]);
    let codec = TaggedServingRunCodec::new(2, 1).unwrap();

    let stats = external_sort_tagged_partition_files(
        &[(source_one_path, 1), (source_zero_path, 0)],
        &output_path,
        &base.path,
        1,
        0,
        4,
        codec,
    )
    .unwrap();

    let mut reader = BufReader::new(File::open(&output_path).unwrap());
    let mut tagged = Vec::new();
    while let Some(record) = TaggedServingRunRecord::read_from(&mut reader, codec).unwrap() {
        tagged.push(record);
    }
    assert_eq!(tagged.len(), 66);
    assert!(tagged[..65].iter().all(|record| record.source_key == 0));
    assert_eq!(tagged[65].source_key, 1);
    assert!(tagged
        .iter()
        .all(|record| record.record.encode() == row.encode()));
    assert_eq!(stats.input_records, 66);
    assert_eq!(stats.unique_records, 2);
    assert_eq!(stats.duplicate_records, 64);
    assert_eq!(stats.chunk_count, 66);
    assert_eq!(stats.input_bytes, 66 * SERVING_RUN_RECORD_BYTES as u64);
    assert_eq!(stats.output_bytes, 66 * 53);
}

#[test]
fn multi_file_partition_sort_spills_and_dedupes_overlaps() {
    let base = TestDirectory::new("multi-partition-sort");
    let input_a = base.join("a.run");
    let input_b = base.join("b.run");
    let output = base.join("sorted.run");
    let temporary = base.join("temporary");
    let first = record(0x01, 1, 1, 2);
    let second = record(0x02, 2, 2, 3);
    let third = record(0x03, 3, 3, 4);
    write_records(&input_a, &[second, first]);
    write_records(&input_b, &[third, first]);

    let stats = external_sort_dedupe_partition_files(
        &[input_b.clone(), input_a.clone()],
        &output,
        &temporary,
        1,
        0,
        4,
    )
    .unwrap();

    assert_eq!(stats.input_file_count, 2);
    assert_eq!(stats.input_records, 4);
    assert_eq!(stats.unique_records, 3);
    assert_eq!(stats.duplicate_records, 1);
    assert!(stats.chunk_count > 1);
    assert_eq!(read_records(&output), vec![first, second, third]);
}

#[test]
fn multi_file_partition_sort_retains_duplicate_serving_occurrences() {
    let base = TestDirectory::new("multi-partition-multiset");
    let input_a = base.join("a.run");
    let input_b = base.join("b.run");
    let output = base.join("sorted.run");
    let first = record(0x01, 1, 1, 2);
    let second = record(0x02, 2, 2, 3);
    let third = record(0x03, 3, 3, 4);
    write_records(&input_a, &[second, first]);
    write_records(&input_b, &[third, first]);

    let stats = external_sort_partition_files(
        &[input_b, input_a],
        &output,
        base.join("temporary"),
        1,
        0,
        4,
    )
    .unwrap();

    assert_eq!(stats.input_records, 4);
    assert_eq!(stats.unique_records, 3);
    assert_eq!(stats.duplicate_records, 1);
    assert_eq!(stats.output_bytes, 4 * SERVING_RUN_RECORD_BYTES as u64);
    assert_eq!(read_records(&output), vec![first, first, second, third]);
}

#[test]
fn assigned_sort_is_fixed_width_and_preserves_duplicate_multiplicity() {
    let base = TestDirectory::new("assigned-multiset");
    let input = base.join("assigned.bin");
    let output = base.join("assigned.sorted");
    let mut first = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    first[3] = 1;
    let mut second = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    second[3] = 2;
    let mut writer = BufWriter::new(File::create(&input).unwrap());
    for record in [second, first, first, second, first] {
        writer.write_all(&record).unwrap();
    }
    writer.flush().unwrap();

    let stats =
        external_sort_assigned_serving_records(&[input], &output, base.join("temporary"), 1)
            .unwrap();

    assert_eq!(stats.input_records, 5);
    assert_eq!(stats.unique_records, 5);
    assert_eq!(stats.duplicate_records, 0);
    assert_eq!(stats.output_bytes, 5 * ASSIGNED_SERVING_RECORD_BYTES as u64);
    assert_eq!(stats.final_copy_bytes, stats.output_bytes);
    assert_eq!(
        fs::read(output).unwrap(),
        [first, first, first, second, second].concat()
    );
}

#[test]
fn assigned_sort_promotes_a_single_sorted_run_without_a_final_copy() {
    let base = TestDirectory::new("assigned-single-run-promotion");
    let input = base.join("assigned.bin");
    let output = base.join("assigned.sorted");
    let temporary = base.join("temporary");
    let mut first = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    first[3] = 1;
    let mut second = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    second[3] = 2;
    let mut writer = BufWriter::new(File::create(&input).unwrap());
    for record in [second, first, first] {
        writer.write_all(&record).unwrap();
    }
    writer.flush().unwrap();

    let stats = external_sort_assigned_serving_records(&[input], &output, &temporary, 3).unwrap();

    assert_eq!(stats.input_records, 3);
    assert_eq!(stats.unique_records, 3);
    assert_eq!(stats.duplicate_records, 0);
    assert_eq!(stats.chunk_count, 1);
    assert_eq!(stats.spill_bytes, 3 * ASSIGNED_SERVING_RECORD_BYTES as u64);
    assert_eq!(stats.output_bytes, stats.spill_bytes);
    assert_eq!(stats.final_copy_bytes, 0);
    assert_eq!(fs::read(output).unwrap(), [first, first, second].concat());
    assert!(fs::read_dir(temporary).unwrap().next().is_none());
}

#[test]
fn assigned_run_builder_streams_multiple_sorted_runs_without_materialized_copies() {
    let base = TestDirectory::new("assigned-direct-runs");
    let temporary = base.join("temporary");
    let mut first = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    first[3] = 1;
    let mut second = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    second[3] = 2;
    let mut builder = AssignedServingRunBuilder::new(&temporary, 2).unwrap();
    for record in [second, first, first, second, first] {
        builder.push(record).unwrap();
    }

    let run_set = builder.finish().unwrap();

    assert_eq!(run_set.stats.input_records, 5);
    assert_eq!(run_set.stats.unique_records, 5);
    assert_eq!(run_set.stats.duplicate_records, 0);
    assert_eq!(run_set.stats.chunk_count, 3);
    assert_eq!(
        run_set.stats.input_bytes,
        5 * ASSIGNED_SERVING_RECORD_BYTES as u64
    );
    assert_eq!(run_set.stats.spill_bytes, run_set.stats.input_bytes);
    assert_eq!(run_set.stats.output_bytes, run_set.stats.input_bytes);
    assert_eq!(run_set.stats.final_copy_bytes, 0);
    assert_eq!(run_set.paths.len(), 3);
    assert_eq!(run_set.sync_stats.sync_calls, 3);
    assert_eq!(
        run_set.sync_stats.sync_bytes,
        5 * ASSIGNED_SERVING_RECORD_BYTES as u64
    );
    assert_eq!(run_set.sync_stats.skipped_sync_calls, 0);
    assert_eq!(run_set.sync_stats.skipped_sync_bytes, 0);
    assert!(!temporary.join("assigned.unsorted").exists());
    assert!(!temporary.join("assigned.sorted").exists());

    let mut merger = AssignedServingRunMerger::new(&run_set.paths).unwrap();
    let mut actual = Vec::new();
    while let Some(record) = merger.next_record().unwrap() {
        actual.push(record);
    }
    assert_eq!(actual, vec![first, first, first, second, second]);
}

#[test]
fn assigned_run_builder_ephemeral_output_is_flushed_and_rejects_truncation() {
    let base = TestDirectory::new("assigned-ephemeral-truncation");
    let temporary = base.join("temporary");
    let mut record = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
    record[3] = 1;
    let mut builder = AssignedServingRunBuilder::with_scratch_durability(
        &temporary,
        1,
        ScratchDurability::Ephemeral,
    )
    .unwrap();
    builder.push(record).unwrap();

    let run_set = builder.finish().unwrap();

    assert_eq!(run_set.paths.len(), 1);
    assert_eq!(fs::read(&run_set.paths[0]).unwrap(), record);
    assert_eq!(run_set.sync_stats.sync_calls, 0);
    assert_eq!(run_set.sync_stats.sync_bytes, 0);
    assert_eq!(run_set.sync_stats.sync_seconds, 0.0);
    assert_eq!(run_set.sync_stats.sync_max_seconds, 0.0);
    assert_eq!(run_set.sync_stats.skipped_sync_calls, 1);
    assert_eq!(
        run_set.sync_stats.skipped_sync_bytes,
        ASSIGNED_SERVING_RECORD_BYTES as u64
    );

    OpenOptions::new()
        .write(true)
        .open(&run_set.paths[0])
        .unwrap()
        .set_len((ASSIGNED_SERVING_RECORD_BYTES - 1) as u64)
        .unwrap();
    let error = match AssignedServingRunMerger::new(&run_set.paths) {
        Ok(_) => panic!("truncated assigned scratch was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("not aligned"));
}

#[test]
fn scratch_durability_and_assigned_builder_bounds_fail_closed() {
    assert_eq!(
        ScratchDurability::parse("durable").unwrap().as_str(),
        "durable"
    );
    assert_eq!(
        ScratchDurability::parse("ephemeral").unwrap().as_str(),
        "ephemeral"
    );
    assert_eq!(
        ScratchDurability::parse("volatile").unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    let base = TestDirectory::new("assigned-builder-bounds");
    let allocation_overflow = match AssignedServingRunBuilder::with_scratch_durability(
        base.join("allocation-overflow"),
        usize::MAX,
        ScratchDurability::Ephemeral,
    ) {
        Ok(_) => panic!("overflowing assigned-run allocation was accepted"),
        Err(error) => error,
    };
    assert_eq!(allocation_overflow.kind(), io::ErrorKind::InvalidInput);

    let capacity_overflow = match AssignedServingRunBuilder::with_scratch_durability(
        base.join("capacity-overflow"),
        usize::MAX / std::mem::size_of::<AssignedServingRecord>(),
        ScratchDurability::Ephemeral,
    ) {
        Ok(_) => panic!("oversized assigned-run capacity was accepted"),
        Err(error) => error,
    };
    assert_eq!(capacity_overflow.kind(), io::ErrorKind::OutOfMemory);

    let mut record_overflow = AssignedServingRunBuilder::new(base.join("records"), 2).unwrap();
    record_overflow.input_records = u64::MAX;
    assert_eq!(
        record_overflow
            .push([0; ASSIGNED_SERVING_RECORD_BYTES])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );

    let mut byte_overflow = AssignedServingRunBuilder::new(base.join("bytes"), 2).unwrap();
    byte_overflow.input_bytes = u64::MAX;
    assert_eq!(
        byte_overflow
            .push([0; ASSIGNED_SERVING_RECORD_BYTES])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn assigned_run_builder_bounds_final_merge_fan_in() {
    let base = TestDirectory::new("assigned-direct-runs-fan-in");
    let temporary = base.join("temporary");
    let row_count = DEFAULT_SORT_MERGE_FAN_IN + 1;
    let mut expected = Vec::with_capacity(row_count);
    let mut builder = AssignedServingRunBuilder::new(&temporary, 1).unwrap();
    for index in (0..row_count).rev() {
        let mut record = [0u8; ASSIGNED_SERVING_RECORD_BYTES];
        record[..8].copy_from_slice(&(index as u64).to_be_bytes());
        expected.push(record);
        builder.push(record).unwrap();
    }
    expected.sort_unstable();

    let run_set = builder.finish().unwrap();

    assert_eq!(run_set.stats.chunk_count, row_count as u64);
    assert!(run_set.paths.len() <= DEFAULT_SORT_MERGE_FAN_IN);
    assert!(run_set.stats.final_copy_bytes > 0);
    let mut merger = AssignedServingRunMerger::new(&run_set.paths).unwrap();
    let mut actual = Vec::new();
    while let Some(record) = merger.next_record().unwrap() {
        actual.push(record);
    }
    assert_eq!(actual, expected);
}

#[test]
fn provider_code_pair_sort_is_fixed_width_deduped_and_limit_exact() {
    let base = TestDirectory::new("provider-code-pairs");
    let input = base.join("pairs.bin");
    let output = base.join("pairs.sorted");
    let pair = |provider_key: i32, code_key: i32| {
        let mut encoded = [0u8; PROVIDER_CODE_PAIR_RECORD_BYTES];
        encoded[..4].copy_from_slice(&provider_key.to_be_bytes());
        encoded[4..].copy_from_slice(&code_key.to_be_bytes());
        encoded
    };
    let first = pair(1, 4);
    let second = pair(1, 9);
    let third = pair(2, 3);
    let mut writer = BufWriter::new(File::create(&input).unwrap());
    for record in [third, second, third, first, second] {
        writer.write_all(&record).unwrap();
    }
    writer.flush().unwrap();

    let stats =
        external_sort_provider_code_pairs(&[input], &output, base.join("temporary"), 2).unwrap();

    assert_eq!(stats.input_records, 5);
    assert_eq!(stats.unique_records, 3);
    assert_eq!(stats.duplicate_records, 2);
    assert_eq!(stats.chunk_count, 3);
    assert_eq!(
        stats.input_bytes,
        5 * PROVIDER_CODE_PAIR_RECORD_BYTES as u64
    );
    assert_eq!(stats.spill_bytes, stats.input_bytes);
    assert_eq!(
        stats.output_bytes,
        3 * PROVIDER_CODE_PAIR_RECORD_BYTES as u64
    );
    assert_eq!(fs::read(output).unwrap(), [first, second, third].concat());
}

#[test]
fn sorted_provider_identity_merge_dedupes_across_partitions() {
    let base = TestDirectory::new("provider-identity-merge");
    let input_a = base.join("providers-a.sorted");
    let input_b = base.join("providers-b.sorted");
    let output = base.join("providers.sorted");
    let provider = |identity_byte: u8, provider_count: u32| {
        let mut encoded = [0u8; PROVIDER_IDENTITY_RECORD_BYTES];
        encoded[..16].fill(identity_byte);
        encoded[16..].copy_from_slice(&provider_count.to_be_bytes());
        encoded
    };
    let first = provider(1, 2);
    let second = provider(2, 3);
    let third = provider(3, 4);
    fs::write(&input_a, [first, second].concat()).unwrap();
    fs::write(&input_b, [first, third].concat()).unwrap();

    let stats = merge_sorted_provider_identities(&[input_a, input_b], &output).unwrap();

    assert_eq!(stats.input_file_count, 2);
    assert_eq!(stats.input_records, 4);
    assert_eq!(stats.unique_records, 3);
    assert_eq!(stats.duplicate_records, 1);
    assert_eq!(stats.spill_bytes, 0);
    assert_eq!(
        stats.output_bytes,
        3 * PROVIDER_IDENTITY_RECORD_BYTES as u64
    );
    assert_eq!(fs::read(output).unwrap(), [first, second, third].concat());
}

#[test]
fn sorted_provider_identity_merge_rejects_unsorted_or_partial_inputs() {
    let base = TestDirectory::new("provider-identity-merge-invalid");
    let provider = |identity_byte: u8| {
        let mut encoded = [0u8; PROVIDER_IDENTITY_RECORD_BYTES];
        encoded[..16].fill(identity_byte);
        encoded[16..].copy_from_slice(&1u32.to_be_bytes());
        encoded
    };
    let unsorted = base.join("unsorted.bin");
    fs::write(&unsorted, [provider(2), provider(1)].concat()).unwrap();
    let error = merge_sorted_provider_identities(&[unsorted], base.join("unsorted-output.bin"))
        .unwrap_err();
    assert!(error.to_string().contains("not sorted"));

    let partial = base.join("partial.bin");
    fs::write(&partial, [0u8; PROVIDER_IDENTITY_RECORD_BYTES - 1]).unwrap();
    let error =
        merge_sorted_provider_identities(&[partial], base.join("partial-output.bin")).unwrap_err();
    assert!(error.to_string().contains("not aligned"));
}

#[test]
fn external_sorts_use_bounded_fan_in_across_many_spills() {
    let base = TestDirectory::new("bounded-fan-in");
    let serving_input = base.join("serving.run");
    let mut serving_records = (0u8..130)
        .rev()
        .map(|value| record(0x01, value, value, 2))
        .collect::<Vec<_>>();
    let duplicate_records = serving_records.iter().take(5).copied().collect::<Vec<_>>();
    serving_records.extend_from_slice(&duplicate_records);
    write_records(&serving_input, &serving_records);
    let serving_stats = external_sort_partition_files(
        &[serving_input],
        base.join("serving.sorted"),
        base.join("serving-tmp"),
        1,
        0,
        4,
    )
    .unwrap();
    assert!(serving_stats.chunk_count > DEFAULT_SORT_MERGE_FAN_IN as u64);
    assert_eq!(serving_stats.unique_records, 130);
    assert_eq!(serving_stats.duplicate_records, 5);
    assert!(serving_stats.spill_bytes > serving_stats.input_bytes);
    let sorted_serving = read_records(&base.join("serving.sorted"));
    assert_eq!(sorted_serving.len(), 135);
    assert!(sorted_serving.windows(2).all(|pair| pair[0] <= pair[1]));

    let dense_input = base.join("dense.bin");
    let mut dense_writer = BufWriter::new(File::create(&dense_input).unwrap());
    for value in (0u8..130).rev() {
        DenseIdRecord([value; 16])
            .write_to(&mut dense_writer)
            .unwrap();
    }
    dense_writer.flush().unwrap();
    let dense_output = base.join("dense.sorted");
    let dense_stats =
        external_sort_dense_ids(&[dense_input], &dense_output, base.join("dense-tmp"), 1).unwrap();
    assert!(dense_stats.chunk_count > DEFAULT_SORT_MERGE_FAN_IN as u64);
    assert_eq!(dense_stats.unique_records, 130);
    assert!(dense_stats.spill_bytes > dense_stats.input_bytes);
    let dense_bytes = fs::read(dense_output).unwrap();
    assert!(dense_bytes
        .as_chunks::<DENSE_ID_RECORD_BYTES>()
        .0
        .windows(2)
        .all(|pair| pair[0] < pair[1]));

    let lex_input = base.join("lex.bin");
    let mut lex_writer = BufWriter::new(File::create(&lex_input).unwrap());
    for value in (0u32..130).rev() {
        lex_writer.write_all(&value.to_be_bytes()).unwrap();
    }
    lex_writer.flush().unwrap();
    let lex_output = base.join("lex.sorted");
    let lex_stats = external_sort_lexicographic_records(
        &[lex_input],
        &lex_output,
        base.join("lex-tmp"),
        4,
        1,
        false,
    )
    .unwrap();
    assert!(lex_stats.chunk_count > DEFAULT_SORT_MERGE_FAN_IN as u64);
    assert_eq!(lex_stats.unique_records, 130);
    assert_eq!(lex_stats.duplicate_records, 0);
    assert!(lex_stats.spill_bytes > lex_stats.input_bytes);
    let lex_bytes = fs::read(lex_output).unwrap();
    assert!(lex_bytes
        .as_chunks::<4>()
        .0
        .windows(2)
        .all(|pair| pair[0] < pair[1]));
}

#[test]
fn leveled_run_accumulator_bounds_and_releases_path_metadata() {
    const FAN_IN: usize = 4;
    const INITIAL_RUNS: usize = 1024;

    let base = TestDirectory::new("bounded-run-metadata");
    let mut temporary_files = TemporaryFiles::default();
    let mut runs = BoundedRunAccumulator::new(FAN_IN);
    let mut merger = MetadataTestRunMerger {
        directory: &base.path,
        temporary_files: &mut temporary_files,
    };

    for _ in 0..INITIAL_RUNS {
        let (path, mut file) = create_unique_file(&base.path, "metadata-run").unwrap();
        file.write_all(&[0]).unwrap();
        drop(file);
        merger.temporary_files.track(path.clone());
        runs.push_initial(path, &mut merger).unwrap();
    }

    assert_eq!(runs.initial_run_count(), INITIAL_RUNS as u64);
    assert!(
        runs.peak_active_path_count()
            <= BoundedRunAccumulator::maximum_active_path_metadata(FAN_IN)
    );
    let final_paths = runs.finish(&mut merger).unwrap();
    assert!(final_paths.len() <= FAN_IN);
    assert!(
        merger.temporary_files.peak_path_count()
            <= BoundedRunAccumulator::maximum_active_path_metadata(FAN_IN) + 1
    );
    assert!(merger.temporary_files.peak_path_count() < INITIAL_RUNS);
    assert_eq!(
        merger.temporary_files.active_path_count(),
        final_paths.len()
    );
    assert!(final_paths.iter().all(|path| path.exists()));

    merger.temporary_files.remove_all(&final_paths).unwrap();
    assert_eq!(merger.temporary_files.active_path_count(), 0);
}

#[test]
fn multi_file_partition_sort_rejects_count_conflict_and_wrong_partition() {
    let base = TestDirectory::new("multi-partition-errors");
    let conflict_a = base.join("conflict-a.run");
    let conflict_b = base.join("conflict-b.run");
    write_records(&conflict_a, &[record(0x01, 1, 1, 2)]);
    write_records(&conflict_b, &[record(0x01, 1, 1, 3)]);
    let error = external_sort_dedupe_partition_files(
        &[conflict_a, conflict_b],
        base.join("conflict.out"),
        base.join("conflict-tmp"),
        1,
        0,
        4,
    )
    .unwrap_err();
    assert!(error.to_string().contains("provider_count"));

    let wrong = base.join("wrong.run");
    write_records(&wrong, &[record(0xff, 1, 1, 2)]);
    let error = external_sort_dedupe_partition_files(
        &[wrong],
        base.join("wrong.out"),
        base.join("wrong-tmp"),
        1,
        0,
        4,
    )
    .unwrap_err();
    assert!(error.to_string().contains("belongs to partition"));
}

#[test]
fn provider_identity_sort_rejects_count_conflict() {
    let base = TestDirectory::new("provider-conflict");
    let input = base.join("providers.bin");
    let mut writer = BufWriter::new(File::create(&input).unwrap());
    ProviderIdentityRecord {
        id: [7; 16],
        provider_count: 2,
    }
    .write_to(&mut writer)
    .unwrap();
    ProviderIdentityRecord {
        id: [7; 16],
        provider_count: 3,
    }
    .write_to(&mut writer)
    .unwrap();
    writer.flush().unwrap();
    let error = external_sort_provider_identities(
        &[input],
        base.join("providers.sorted"),
        base.join("temporary"),
        1,
    )
    .unwrap_err();
    assert!(error.to_string().contains("provider_count"));
}

#[test]
fn truncated_input_is_invalid_data() {
    let base = TestDirectory::new("truncated");
    let input = base.join("input.run");
    let output = base.join("output.run");
    let temporary = base.join("temporary");
    fs::write(&input, [7u8; SERVING_RUN_RECORD_BYTES - 1]).unwrap();

    let error = external_sort_dedupe_partition(&input, &output, &temporary, 2).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(!output.exists());
    assert!(directory_is_empty(&temporary));
    assert_eq!(
        ServingRunRecord::decode(&[0u8; SERVING_RUN_RECORD_BYTES - 1])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn multi_run_sort_deduplicates_in_identity_order() {
    let base = TestDirectory::new("multi-run");
    let input = base.join("input.run");
    let output = base.join("output.run");
    let temporary = base.join("temporary");
    let records = [
        record(3, 1, 1, 30),
        record(1, 2, 2, 10),
        record(2, 1, 2, 20),
        record(1, 2, 2, 10),
        record(0, 9, 9, 5),
        record(3, 1, 1, 30),
        record(1, 2, 2, 10),
    ];
    write_records(&input, &records);

    let stats = external_sort_dedupe_partition(&input, &output, &temporary, 2).unwrap();

    assert_eq!(
        stats,
        ExternalSortStats {
            input_records: 7,
            unique_records: 4,
            duplicate_records: 3,
            output_bytes: 4 * SERVING_RUN_RECORD_BYTES as u64,
        }
    );
    let output_records = read_records(&output);
    assert_eq!(
        output_records,
        vec![records[4], records[1], records[2], records[0]]
    );
    assert_eq!(
        output_records
            .iter()
            .map(|record| record.provider_count)
            .collect::<Vec<_>>(),
        vec![5, 10, 20, 30]
    );
    assert!(directory_is_empty(&temporary));
}

#[test]
fn conflicting_duplicate_is_rejected_and_cleaned_up() {
    let base = TestDirectory::new("conflict");
    let input = base.join("input.run");
    let output = base.join("output.run");
    let temporary = base.join("temporary");
    write_records(&input, &[record(1, 2, 3, 10), record(1, 2, 3, 11)]);
    fs::write(&output, b"existing-output").unwrap();

    let error = external_sort_dedupe_partition(&input, &output, &temporary, 1).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(error.to_string().contains("provider_count"));
    assert_eq!(fs::read(&output).unwrap(), b"existing-output");
    assert!(directory_is_empty(&temporary));
}

#[test]
fn empty_input_produces_empty_output() {
    let base = TestDirectory::new("empty");
    let input = base.join("input.run");
    let output = base.join("output.run");
    let temporary = base.join("temporary");
    fs::write(&input, []).unwrap();
    fs::write(&output, b"old-output").unwrap();

    let stats = external_sort_dedupe_partition(&input, &output, &temporary, 4).unwrap();

    assert_eq!(
        stats,
        ExternalSortStats {
            input_records: 0,
            unique_records: 0,
            duplicate_records: 0,
            output_bytes: 0,
        }
    );
    assert!(fs::read(&output).unwrap().is_empty());
    assert!(directory_is_empty(&temporary));
}
