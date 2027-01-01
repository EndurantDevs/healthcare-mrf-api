use super::codec::{
    partition_for_record, validate_partition_count, ServingRunRecord, TaggedServingRunCodec,
    TaggedServingRunRecord, SERVING_RUN_RECORD_BYTES,
};
use super::scratch::{
    create_unique_file, usable_parent, BoundedRunAccumulator, ExternalSortStats,
    MultiFileSortStats, TemporaryFiles, TemporaryRunMerger, DEFAULT_SORT_BUFFER_BYTES,
    DEFAULT_SORT_MERGE_FAN_IN,
};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

trait ServingSortRecord: Copy + Ord {
    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>>;
    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()>;
    fn same_identity(&self, other: &Self) -> bool;
    fn provider_count(&self) -> u32;
}

impl ServingSortRecord for ServingRunRecord {
    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        Self::read_from(reader)
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        self.write_to(writer)
    }

    fn same_identity(&self, other: &Self) -> bool {
        self.same_identity(other)
    }

    fn provider_count(&self) -> u32 {
        self.provider_count
    }
}

pub fn external_sort_dedupe_partition_files(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
    expected_partition: usize,
    partition_count: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_partition_files_with_mode(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        expected_partition,
        partition_count,
        true,
    )
}

/// Sorts partition files while retaining every source serving-row occurrence.
pub fn external_sort_partition_files(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
    expected_partition: usize,
    partition_count: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_partition_files_with_mode(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        expected_partition,
        partition_count,
        false,
    )
}

fn external_sort_partition_files_with_mode(
    input_paths: &[PathBuf],
    output_path: &Path,
    temporary_directory: &Path,
    in_memory_record_limit: usize,
    expected_partition: usize,
    partition_count: usize,
    dedupe: bool,
) -> io::Result<MultiFileSortStats> {
    if in_memory_record_limit == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "in-memory record limit must be greater than zero",
        ));
    }
    validate_partition_count(partition_count)?;
    if expected_partition >= partition_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected serving run partition is outside partition_count",
        ));
    }
    fs::create_dir_all(temporary_directory)?;
    let mut temporary_files = TemporaryFiles::default();
    let mut records = Vec::with_capacity(in_memory_record_limit.min(8192));
    let mut runs = BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN);
    let mut merger = ServingRunMerger::<ServingRunRecord> {
        temporary_directory,
        temporary_files: &mut temporary_files,
        dedupe,
        duplicate_records: 0,
        spill_bytes: 0,
        record: std::marker::PhantomData,
    };
    let mut input_records = 0u64;
    let mut input_bytes = 0u64;
    for input_path in input_paths {
        let metadata = input_path.metadata()?;
        if metadata.len() % SERVING_RUN_RECORD_BYTES as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "serving run file {} is not aligned to {SERVING_RUN_RECORD_BYTES} bytes",
                    input_path.display()
                ),
            ));
        }
        input_bytes = input_bytes.saturating_add(metadata.len());
        let mut reader = BufReader::new(File::open(input_path)?);
        while let Some(record) = ServingRunRecord::read_from(&mut reader)? {
            let actual_partition = partition_for_record(&record, partition_count)?;
            if actual_partition != expected_partition {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run record belongs to partition {actual_partition}, expected {expected_partition}"
                    ),
                ));
            }
            input_records = input_records.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "input record count overflow")
            })?;
            records.push(record);
            if records.len() == in_memory_record_limit {
                let path =
                    spill_sorted_run(&mut records, temporary_directory, merger.temporary_files)?;
                merger.record_initial_spill(&path)?;
                runs.push_initial(path, &mut merger)?;
            }
        }
    }
    if !records.is_empty() {
        let path = spill_sorted_run(&mut records, temporary_directory, merger.temporary_files)?;
        merger.record_initial_spill(&path)?;
        runs.push_initial(path, &mut merger)?;
    }
    let initial_chunk_count = runs.initial_run_count();
    let run_paths = runs.finish(&mut merger)?;
    let intermediate_duplicates = merger.duplicate_records;
    let spill_bytes = merger.spill_bytes;
    let output_parent = usable_parent(output_path);
    fs::create_dir_all(output_parent)?;
    let (staged_output_path, staged_output) =
        create_unique_file(output_parent, "partition-output")?;
    temporary_files.track(staged_output_path.clone());
    let mut output = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_output);
    let (output_records, final_duplicates) =
        merge_sorted_runs::<ServingRunRecord, _>(&run_paths, &mut output, dedupe)?;
    let duplicate_records = if dedupe {
        intermediate_duplicates.saturating_add(final_duplicates)
    } else {
        final_duplicates
    };
    output.flush()?;
    output.get_ref().sync_all()?;
    drop(output);
    temporary_files.remove_all(&run_paths)?;
    let merged_input_records = if dedupe {
        output_records.saturating_add(duplicate_records)
    } else {
        output_records
    };
    if merged_input_records != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "serving run partition merge count mismatch",
        ));
    }
    let unique_records = output_records.saturating_sub(if dedupe { 0 } else { duplicate_records });
    let output_bytes = output_records
        .checked_mul(SERVING_RUN_RECORD_BYTES as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "output byte count overflow"))?;
    fs::rename(&staged_output_path, output_path)?;
    temporary_files.release(&staged_output_path);
    Ok(MultiFileSortStats {
        input_file_count: input_paths.len() as u64,
        input_records,
        unique_records,
        duplicate_records,
        input_bytes,
        spill_bytes,
        chunk_count: initial_chunk_count,
        output_bytes,
        final_copy_bytes: output_bytes,
    })
}

/// Tags scanner run records with manifest provenance and sorts without deduplication.
pub fn external_sort_tagged_partition_files(
    input_paths: &[(PathBuf, u32)],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
    expected_partition: usize,
    partition_count: usize,
    codec: TaggedServingRunCodec,
) -> io::Result<MultiFileSortStats> {
    if in_memory_record_limit == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "in-memory record limit must be greater than zero",
        ));
    }
    validate_partition_count(partition_count)?;
    if expected_partition >= partition_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected serving run partition is outside partition_count",
        ));
    }
    let output_path = output_path.as_ref();
    let temporary_directory = temporary_directory.as_ref();
    fs::create_dir_all(temporary_directory)?;
    let mut temporary_files = TemporaryFiles::default();
    let mut records = Vec::with_capacity(in_memory_record_limit.min(8192));
    let mut runs = BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN);
    let mut merger = TaggedRunMerger {
        temporary_directory,
        temporary_files: &mut temporary_files,
        codec,
        spill_bytes: 0,
    };
    let mut input_records = 0u64;
    let mut input_bytes = 0u64;
    for (input_path, source_key) in input_paths {
        if u64::from(*source_key) >= codec.source_count() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "serving run source_key {source_key} is outside source_count {}",
                    codec.source_count()
                ),
            ));
        }
        let metadata = input_path.metadata()?;
        if metadata.len() % SERVING_RUN_RECORD_BYTES as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "serving run file {} is not aligned to {SERVING_RUN_RECORD_BYTES} bytes",
                    input_path.display()
                ),
            ));
        }
        input_bytes = input_bytes.saturating_add(metadata.len());
        let mut reader = BufReader::new(File::open(input_path)?);
        while let Some(record) = ServingRunRecord::read_from(&mut reader)? {
            let actual_partition = partition_for_record(&record, partition_count)?;
            if actual_partition != expected_partition {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "serving run record belongs to partition {actual_partition}, expected {expected_partition}"
                    ),
                ));
            }
            input_records = input_records.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "input record count overflow")
            })?;
            records.push(TaggedServingRunRecord {
                record,
                source_key: *source_key,
            });
            if records.len() == in_memory_record_limit {
                let path = spill_tagged_sorted_run(
                    &mut records,
                    temporary_directory,
                    merger.temporary_files,
                    codec,
                )?;
                merger.record_initial_spill(&path)?;
                runs.push_initial(path, &mut merger)?;
            }
        }
    }
    if !records.is_empty() {
        let path = spill_tagged_sorted_run(
            &mut records,
            temporary_directory,
            merger.temporary_files,
            codec,
        )?;
        merger.record_initial_spill(&path)?;
        runs.push_initial(path, &mut merger)?;
    }
    let initial_chunk_count = runs.initial_run_count();
    let run_paths = runs.finish(&mut merger)?;
    let spill_bytes = merger.spill_bytes;
    let output_parent = usable_parent(output_path);
    fs::create_dir_all(output_parent)?;
    let (staged_output_path, staged_output) =
        create_unique_file(output_parent, "tagged-partition-output")?;
    temporary_files.track(staged_output_path.clone());
    let mut output = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_output);
    let (output_records, duplicate_records) =
        merge_tagged_sorted_runs(&run_paths, &mut output, codec)?;
    output.flush()?;
    output.get_ref().sync_all()?;
    drop(output);
    temporary_files.remove_all(&run_paths)?;
    if output_records != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "tagged serving run partition merge count mismatch",
        ));
    }
    let tagged_record_bytes = codec.record_bytes() as u64;
    let output_bytes = output_records
        .checked_mul(tagged_record_bytes)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "output byte count overflow"))?;
    fs::rename(&staged_output_path, output_path)?;
    temporary_files.release(&staged_output_path);
    Ok(MultiFileSortStats {
        input_file_count: input_paths.len() as u64,
        input_records,
        unique_records: output_records.saturating_sub(duplicate_records),
        duplicate_records,
        input_bytes,
        spill_bytes,
        chunk_count: initial_chunk_count,
        output_bytes,
        final_copy_bytes: output_bytes,
    })
}

/// Sorts and strictly deduplicates one fixed-width partition.
pub fn external_sort_dedupe_partition(
    input_path: impl AsRef<Path>,
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
) -> io::Result<ExternalSortStats> {
    if in_memory_record_limit == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "in-memory record limit must be greater than zero",
        ));
    }

    let input_path = input_path.as_ref();
    let output_path = output_path.as_ref();
    let temporary_directory = temporary_directory.as_ref();
    fs::create_dir_all(temporary_directory)?;
    let mut temporary_files = TemporaryFiles::default();

    let (run_paths, input_records, intermediate_duplicates) = create_sorted_runs(
        input_path,
        temporary_directory,
        in_memory_record_limit,
        &mut temporary_files,
    )?;

    let output_parent = usable_parent(output_path);
    fs::create_dir_all(output_parent)?;
    let (staged_output_path, staged_output) = create_unique_file(output_parent, "output")?;
    temporary_files.track(staged_output_path.clone());
    let mut output = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_output);
    let (unique_records, final_duplicates) =
        merge_sorted_runs::<ServingRunRecord, _>(&run_paths, &mut output, true)?;
    let duplicate_records = intermediate_duplicates.saturating_add(final_duplicates);
    output.flush()?;
    drop(output);
    temporary_files.remove_all(&run_paths)?;

    let merged_records = unique_records
        .checked_add(duplicate_records)
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "merged record count overflow")
        })?;
    if merged_records != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("merged record count mismatch: expected {input_records}, got {merged_records}"),
        ));
    }

    let output_bytes = unique_records
        .checked_mul(SERVING_RUN_RECORD_BYTES as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "output byte count overflow"))?;
    fs::rename(&staged_output_path, output_path)?;
    temporary_files.release(&staged_output_path);

    Ok(ExternalSortStats {
        input_records,
        unique_records,
        duplicate_records,
        output_bytes,
    })
}

fn create_sorted_runs(
    input_path: &Path,
    temporary_directory: &Path,
    in_memory_record_limit: usize,
    temporary_files: &mut TemporaryFiles,
) -> io::Result<(Vec<PathBuf>, u64, u64)> {
    let input = File::open(input_path)?;
    let mut input = BufReader::with_capacity(DEFAULT_SORT_BUFFER_BYTES, input);
    let mut records = Vec::with_capacity(in_memory_record_limit.min(8192));
    let mut runs = BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN);
    let mut merger = ServingRunMerger::<ServingRunRecord> {
        temporary_directory,
        temporary_files,
        dedupe: true,
        duplicate_records: 0,
        spill_bytes: 0,
        record: std::marker::PhantomData,
    };
    let mut input_records = 0u64;

    while let Some(record) = ServingRunRecord::read_from(&mut input)? {
        input_records = input_records.checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "input record count overflow")
        })?;
        records.push(record);
        if records.len() == in_memory_record_limit {
            let path = spill_sorted_run(&mut records, temporary_directory, merger.temporary_files)?;
            merger.record_initial_spill(&path)?;
            runs.push_initial(path, &mut merger)?;
        }
    }
    if !records.is_empty() {
        let path = spill_sorted_run(&mut records, temporary_directory, merger.temporary_files)?;
        merger.record_initial_spill(&path)?;
        runs.push_initial(path, &mut merger)?;
    }

    let run_paths = runs.finish(&mut merger)?;
    Ok((run_paths, input_records, merger.duplicate_records))
}

fn spill_sorted_run<T: ServingSortRecord>(
    records: &mut Vec<T>,
    temporary_directory: &Path,
    temporary_files: &mut TemporaryFiles,
) -> io::Result<PathBuf> {
    records.sort_unstable();
    let (path, file) = create_unique_file(temporary_directory, "run")?;
    temporary_files.track(path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
    for record in records.iter() {
        record.write_to(&mut writer)?;
    }
    writer.flush()?;
    records.clear();
    Ok(path)
}

fn merge_sorted_runs<T: ServingSortRecord, W: Write>(
    run_paths: &[PathBuf],
    output: &mut W,
    dedupe: bool,
) -> io::Result<(u64, u64)> {
    let mut readers = run_paths
        .iter()
        .map(|path| File::open(path).map(BufReader::new))
        .collect::<io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (run_index, reader) in readers.iter_mut().enumerate() {
        if let Some(record) = T::read_from(reader)? {
            heap.push(Reverse((record, run_index)));
        }
    }

    let mut previous = None;
    let mut output_records = 0u64;
    let mut duplicate_records = 0u64;
    while let Some(Reverse((record, run_index))) = heap.pop() {
        let is_duplicate =
            previous.is_some_and(|previous_record| record.same_identity(&previous_record));
        if let Some(previous_record) = previous
            && is_duplicate
        {
            if record.provider_count() != previous_record.provider_count() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "duplicate serving identity has conflicting provider_count values {} and {}",
                        previous_record.provider_count(),
                        record.provider_count()
                    ),
                ));
            }
            duplicate_records = duplicate_records.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate record count overflow",
                )
            })?;
        }
        if !is_duplicate || !dedupe {
            record.write_to(output)?;
            output_records = output_records.checked_add(1).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "output record count overflow")
            })?;
        }
        previous = Some(record);

        if let Some(next_record) = T::read_from(&mut readers[run_index])? {
            heap.push(Reverse((next_record, run_index)));
        }
    }

    Ok((output_records, duplicate_records))
}

struct ServingRunMerger<'a, T> {
    temporary_directory: &'a Path,
    temporary_files: &'a mut TemporaryFiles,
    dedupe: bool,
    duplicate_records: u64,
    spill_bytes: u64,
    record: std::marker::PhantomData<T>,
}

impl<T: ServingSortRecord> ServingRunMerger<'_, T> {
    fn record_initial_spill(&mut self, path: &Path) -> io::Result<()> {
        self.spill_bytes = self.spill_bytes.saturating_add(path.metadata()?.len());
        Ok(())
    }
}

impl<T: ServingSortRecord> TemporaryRunMerger for ServingRunMerger<'_, T> {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf> {
        let (path, file) = create_unique_file(self.temporary_directory, "serving-merge")?;
        self.temporary_files.track(path.clone());
        let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
        let (_output_records, group_duplicates) =
            merge_sorted_runs::<T, _>(&run_paths, &mut writer, self.dedupe)?;
        writer.flush()?;
        drop(writer);
        let output_bytes = path.metadata()?.len();
        self.temporary_files.remove_all(&run_paths)?;
        if self.dedupe {
            self.duplicate_records = self.duplicate_records.saturating_add(group_duplicates);
        }
        self.spill_bytes = self.spill_bytes.saturating_add(output_bytes);
        Ok(path)
    }
}

fn spill_tagged_sorted_run(
    records: &mut Vec<TaggedServingRunRecord>,
    temporary_directory: &Path,
    temporary_files: &mut TemporaryFiles,
    codec: TaggedServingRunCodec,
) -> io::Result<PathBuf> {
    records.sort_unstable();
    let (path, file) = create_unique_file(temporary_directory, "tagged-run")?;
    temporary_files.track(path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
    for record in records.iter() {
        record.write_to(&mut writer, codec)?;
    }
    writer.flush()?;
    records.clear();
    Ok(path)
}

fn merge_tagged_sorted_runs<W: Write>(
    run_paths: &[PathBuf],
    output: &mut W,
    codec: TaggedServingRunCodec,
) -> io::Result<(u64, u64)> {
    let mut readers = run_paths
        .iter()
        .map(|path| File::open(path).map(BufReader::new))
        .collect::<io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (run_index, reader) in readers.iter_mut().enumerate() {
        if let Some(record) = TaggedServingRunRecord::read_from(reader, codec)? {
            heap.push(Reverse((record, run_index)));
        }
    }

    let mut previous = None;
    let mut output_records = 0u64;
    let mut duplicate_records = 0u64;
    while let Some(Reverse((record, run_index))) = heap.pop() {
        if let Some(previous_record) = previous
            && record.same_identity(&previous_record)
        {
            if record.record.provider_count != previous_record.record.provider_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "duplicate tagged serving identity has conflicting provider_count values {} and {}",
                        previous_record.record.provider_count, record.record.provider_count
                    ),
                ));
            }
            duplicate_records = duplicate_records.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate tagged record count overflow",
                )
            })?;
        }
        record.write_to(output, codec)?;
        output_records = output_records.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "tagged output record count overflow",
            )
        })?;
        previous = Some(record);

        if let Some(next_record) =
            TaggedServingRunRecord::read_from(&mut readers[run_index], codec)?
        {
            heap.push(Reverse((next_record, run_index)));
        }
    }
    Ok((output_records, duplicate_records))
}

struct TaggedRunMerger<'a> {
    temporary_directory: &'a Path,
    temporary_files: &'a mut TemporaryFiles,
    codec: TaggedServingRunCodec,
    spill_bytes: u64,
}

impl TaggedRunMerger<'_> {
    fn record_initial_spill(&mut self, path: &Path) -> io::Result<()> {
        self.spill_bytes = self.spill_bytes.saturating_add(path.metadata()?.len());
        Ok(())
    }
}

impl TemporaryRunMerger for TaggedRunMerger<'_> {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf> {
        let (path, file) = create_unique_file(self.temporary_directory, "tagged-merge")?;
        self.temporary_files.track(path.clone());
        let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
        merge_tagged_sorted_runs(&run_paths, &mut writer, self.codec)?;
        writer.flush()?;
        drop(writer);
        let output_bytes = path.metadata()?.len();
        self.temporary_files.remove_all(&run_paths)?;
        self.spill_bytes = self.spill_bytes.saturating_add(output_bytes);
        Ok(path)
    }
}
