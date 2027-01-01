use super::scratch::{
    create_unique_file, usable_parent, BoundedRunAccumulator, MultiFileSortStats, TemporaryFiles,
    TemporaryRunMerger, DEFAULT_SORT_BUFFER_BYTES, DEFAULT_SORT_MERGE_FAN_IN,
};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

pub const DENSE_ID_RECORD_BYTES: usize = 16;
pub const PROVIDER_IDENTITY_RECORD_BYTES: usize = 20;
pub const ASSIGNED_SERVING_RECORD_BYTES: usize = 20;
pub const PROVIDER_CODE_PAIR_RECORD_BYTES: usize = 8;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DenseIdRecord(pub [u8; 16]);

#[derive(Clone, Copy, Debug)]
pub struct ProviderIdentityRecord {
    pub id: [u8; 16],
    pub provider_count: u32,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct AssignedServingRecord(pub [u8; ASSIGNED_SERVING_RECORD_BYTES]);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ProviderCodePairRecord([u8; PROVIDER_CODE_PAIR_RECORD_BYTES]);

impl PartialEq for ProviderIdentityRecord {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for ProviderIdentityRecord {}

impl PartialOrd for ProviderIdentityRecord {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ProviderIdentityRecord {
    fn cmp(&self, other: &Self) -> Ordering {
        self.id.cmp(&other.id)
    }
}

pub(super) trait FixedSortRecord: Copy + Ord {
    const BYTE_COUNT: usize;

    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>>;
    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()>;
    fn validate_duplicate(&self, duplicate: &Self) -> io::Result<()>;
}

impl FixedSortRecord for DenseIdRecord {
    const BYTE_COUNT: usize = DENSE_ID_RECORD_BYTES;

    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        read_fixed_bytes(reader, "dense identity").map(|value| value.map(Self))
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.0)
    }

    fn validate_duplicate(&self, _duplicate: &Self) -> io::Result<()> {
        Ok(())
    }
}

impl FixedSortRecord for ProviderIdentityRecord {
    const BYTE_COUNT: usize = PROVIDER_IDENTITY_RECORD_BYTES;

    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        let Some(encoded) =
            read_fixed_bytes::<_, PROVIDER_IDENTITY_RECORD_BYTES>(reader, "provider identity")?
        else {
            return Ok(None);
        };
        let mut id = [0u8; 16];
        id.copy_from_slice(&encoded[..16]);
        let mut provider_count = [0u8; 4];
        provider_count.copy_from_slice(&encoded[16..]);
        Ok(Some(Self {
            id,
            provider_count: u32::from_be_bytes(provider_count),
        }))
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.id)?;
        writer.write_all(&self.provider_count.to_be_bytes())
    }

    fn validate_duplicate(&self, duplicate: &Self) -> io::Result<()> {
        if self.provider_count != duplicate.provider_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "provider identity has conflicting provider_count values {} and {}",
                    self.provider_count, duplicate.provider_count
                ),
            ));
        }
        Ok(())
    }
}

impl FixedSortRecord for AssignedServingRecord {
    const BYTE_COUNT: usize = ASSIGNED_SERVING_RECORD_BYTES;

    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        read_fixed_bytes(reader, "assigned serving record").map(|value| value.map(Self))
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.0)
    }

    fn validate_duplicate(&self, _duplicate: &Self) -> io::Result<()> {
        Ok(())
    }
}

impl FixedSortRecord for ProviderCodePairRecord {
    const BYTE_COUNT: usize = PROVIDER_CODE_PAIR_RECORD_BYTES;

    fn read_from<R: Read>(reader: &mut R) -> io::Result<Option<Self>> {
        read_fixed_bytes(reader, "provider-code pair").map(|value| value.map(Self))
    }

    fn write_to<W: Write>(&self, writer: &mut W) -> io::Result<()> {
        writer.write_all(&self.0)
    }

    fn validate_duplicate(&self, _duplicate: &Self) -> io::Result<()> {
        Ok(())
    }
}

pub fn external_sort_dense_ids(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_fixed_records::<DenseIdRecord>(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        true,
    )
}

pub fn external_sort_provider_identities(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_fixed_records::<ProviderIdentityRecord>(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        true,
    )
}

/// Merge provider-identity files that were independently sorted and deduplicated.
///
/// The finalizer uses this after partition-local sorting. It avoids sorting the
/// complete source-row population a second time while still deduplicating
/// provider identities that occur in more than one code partition.
pub fn merge_sorted_provider_identities(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
) -> io::Result<MultiFileSortStats> {
    let output_path = output_path.as_ref();
    let output_parent = usable_parent(output_path);
    fs::create_dir_all(output_parent)?;

    let mut input_records = 0u64;
    let mut input_bytes = 0u64;
    for input_path in input_paths {
        let bytes = input_path.metadata()?.len();
        if bytes % PROVIDER_IDENTITY_RECORD_BYTES as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "sorted provider identity file {} is not aligned to {} bytes",
                    input_path.display(),
                    PROVIDER_IDENTITY_RECORD_BYTES
                ),
            ));
        }
        input_bytes = input_bytes.saturating_add(bytes);
        input_records = input_records.saturating_add(bytes / PROVIDER_IDENTITY_RECORD_BYTES as u64);
    }

    let mut temporary_files = TemporaryFiles::default();
    let (staged_path, staged_file) = create_unique_file(output_parent, "provider-output")?;
    temporary_files.track(staged_path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_file);
    let (unique_records, duplicate_records) =
        merge_fixed_sort_runs::<ProviderIdentityRecord, _>(input_paths, &mut writer, true)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    if unique_records.saturating_add(duplicate_records) != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "sorted provider identity merge count mismatch",
        ));
    }
    let output_bytes = unique_records
        .checked_mul(PROVIDER_IDENTITY_RECORD_BYTES as u64)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "provider identity output byte count overflow",
            )
        })?;
    fs::rename(&staged_path, output_path)?;
    temporary_files.release(&staged_path);
    Ok(MultiFileSortStats {
        input_file_count: input_paths.len() as u64,
        input_records,
        unique_records,
        duplicate_records,
        input_bytes,
        spill_bytes: 0,
        chunk_count: 0,
        output_bytes,
        final_copy_bytes: output_bytes,
    })
}

/// Sorts and deduplicates fixed-width provider/code key pairs by encoded byte order.
pub fn external_sort_provider_code_pairs(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_fixed_records::<ProviderCodePairRecord>(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        true,
    )
}

/// Sorts dense assigned rows while preserving every duplicate occurrence.
pub fn external_sort_assigned_serving_records(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    in_memory_record_limit: usize,
) -> io::Result<MultiFileSortStats> {
    external_sort_fixed_records::<AssignedServingRecord>(
        input_paths,
        output_path.as_ref(),
        temporary_directory.as_ref(),
        in_memory_record_limit,
        false,
    )
}

fn read_fixed_bytes<R: Read, const N: usize>(
    reader: &mut R,
    label: &str,
) -> io::Result<Option<[u8; N]>> {
    let mut encoded = [0u8; N];
    let mut offset = 0usize;
    while offset < N {
        match reader.read(&mut encoded[offset..]) {
            Ok(0) if offset == 0 => return Ok(None),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{label} file ended with a partial record"),
                ));
            }
            Ok(read_bytes) => offset += read_bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(Some(encoded))
}

fn external_sort_fixed_records<T: FixedSortRecord>(
    input_paths: &[PathBuf],
    output_path: &Path,
    temporary_directory: &Path,
    in_memory_record_limit: usize,
    dedupe: bool,
) -> io::Result<MultiFileSortStats> {
    if in_memory_record_limit == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "in-memory record limit must be greater than zero",
        ));
    }
    fs::create_dir_all(temporary_directory)?;
    let mut temporary_files = TemporaryFiles::default();
    let allocation_bytes = in_memory_record_limit
        .checked_mul(std::mem::size_of::<T>())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "fixed-record sort allocation size overflow",
            )
        })?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(in_memory_record_limit)
        .map_err(|error| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "unable to reserve {allocation_bytes} bytes for fixed-record sorting: {error}"
                ),
            )
        })?;
    let mut runs = BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN);
    let mut merger = FixedRunMerger::<T> {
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
        let bytes = input_path.metadata()?.len();
        if bytes % T::BYTE_COUNT as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "fixed record file {} is not aligned to {} bytes",
                    input_path.display(),
                    T::BYTE_COUNT
                ),
            ));
        }
        input_bytes = input_bytes.saturating_add(bytes);
        let mut reader = BufReader::new(File::open(input_path)?);
        while let Some(record) = T::read_from(&mut reader)? {
            input_records = input_records.saturating_add(1);
            records.push(record);
            if records.len() == in_memory_record_limit {
                let path = spill_fixed_sort_run(
                    &mut records,
                    temporary_directory,
                    merger.temporary_files,
                )?;
                merger.record_initial_spill(&path)?;
                runs.push_initial(path, &mut merger)?;
            }
        }
    }
    if !records.is_empty() {
        let path = spill_fixed_sort_run(&mut records, temporary_directory, merger.temporary_files)?;
        merger.record_initial_spill(&path)?;
        runs.push_initial(path, &mut merger)?;
    }
    drop(records);
    let initial_chunk_count = runs.initial_run_count();
    let run_paths = runs.finish(&mut merger)?;
    let intermediate_duplicates = merger.duplicate_records;
    let spill_bytes = merger.spill_bytes;
    fs::create_dir_all(usable_parent(output_path))?;
    if !dedupe && run_paths.len() == 1 {
        let promoted_path = &run_paths[0];
        let output_bytes = promoted_path.metadata()?.len();
        if output_bytes
            != input_records
                .checked_mul(T::BYTE_COUNT as u64)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "output byte count overflow")
                })?
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "single fixed-record sort run changed the input population",
            ));
        }
        File::open(promoted_path)?.sync_all()?;
        match fs::rename(promoted_path, output_path) {
            Ok(()) => {
                temporary_files.release(promoted_path);
                return Ok(MultiFileSortStats {
                    input_file_count: input_paths.len() as u64,
                    input_records,
                    unique_records: input_records,
                    duplicate_records: 0,
                    input_bytes,
                    spill_bytes,
                    chunk_count: 1,
                    output_bytes,
                    final_copy_bytes: 0,
                });
            }
            Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {}
            Err(error) => return Err(error),
        }
    }
    let (staged_path, staged_file) =
        create_unique_file(usable_parent(output_path), "dense-output")?;
    temporary_files.track(staged_path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_file);
    let (unique_records, final_duplicates) =
        merge_fixed_sort_runs::<T, _>(&run_paths, &mut writer, dedupe)?;
    let duplicate_records = intermediate_duplicates.saturating_add(final_duplicates);
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    temporary_files.remove_all(&run_paths)?;
    if unique_records.saturating_add(duplicate_records) != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "fixed record external sort count mismatch",
        ));
    }
    let output_bytes = unique_records
        .checked_mul(T::BYTE_COUNT as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "output byte count overflow"))?;
    fs::rename(&staged_path, output_path)?;
    temporary_files.release(&staged_path);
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

pub(super) fn spill_fixed_sort_run<T: FixedSortRecord>(
    records: &mut Vec<T>,
    temporary_directory: &Path,
    temporary_files: &mut TemporaryFiles,
) -> io::Result<PathBuf> {
    records.sort_unstable();
    let (path, file) = create_unique_file(temporary_directory, "dense-run")?;
    temporary_files.track(path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
    for record in records.iter() {
        record.write_to(&mut writer)?;
    }
    writer.flush()?;
    records.clear();
    Ok(path)
}

fn merge_fixed_sort_runs<T: FixedSortRecord, W: Write>(
    run_paths: &[PathBuf],
    writer: &mut W,
    dedupe: bool,
) -> io::Result<(u64, u64)> {
    let mut readers = run_paths
        .iter()
        .map(|path| File::open(path).map(BufReader::new))
        .collect::<io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (reader_index, reader) in readers.iter_mut().enumerate() {
        if let Some(record) = T::read_from(reader)? {
            heap.push(Reverse((record, reader_index)));
        }
    }
    let mut previous: Option<T> = None;
    let mut unique_records = 0u64;
    let mut duplicate_records = 0u64;
    while let Some(Reverse((record, reader_index))) = heap.pop() {
        if let Some(previous_record) = previous {
            if dedupe && record == previous_record {
                previous_record.validate_duplicate(&record)?;
                duplicate_records = duplicate_records.saturating_add(1);
            } else {
                record.write_to(writer)?;
                unique_records = unique_records.saturating_add(1);
                previous = Some(record);
            }
        } else {
            record.write_to(writer)?;
            unique_records = 1;
            previous = Some(record);
        }
        if let Some(next_record) = T::read_from(&mut readers[reader_index])? {
            if next_record < record {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "fixed-record merge input is not sorted",
                ));
            }
            heap.push(Reverse((next_record, reader_index)));
        }
    }
    Ok((unique_records, duplicate_records))
}

pub(super) struct FixedRunMerger<'a, T> {
    pub(super) temporary_directory: &'a Path,
    pub(super) temporary_files: &'a mut TemporaryFiles,
    pub(super) dedupe: bool,
    pub(super) duplicate_records: u64,
    pub(super) spill_bytes: u64,
    pub(super) record: std::marker::PhantomData<T>,
}

impl<T: FixedSortRecord> FixedRunMerger<'_, T> {
    fn record_initial_spill(&mut self, path: &Path) -> io::Result<()> {
        self.spill_bytes = self.spill_bytes.saturating_add(path.metadata()?.len());
        Ok(())
    }
}

impl<T: FixedSortRecord> TemporaryRunMerger for FixedRunMerger<'_, T> {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf> {
        let (path, file) = create_unique_file(self.temporary_directory, "fixed-merge")?;
        self.temporary_files.track(path.clone());
        let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
        let (_output_records, group_duplicates) =
            merge_fixed_sort_runs::<T, _>(&run_paths, &mut writer, self.dedupe)?;
        writer.flush()?;
        drop(writer);
        let output_bytes = path.metadata()?.len();
        self.temporary_files.remove_all(&run_paths)?;
        self.duplicate_records = self.duplicate_records.saturating_add(group_duplicates);
        self.spill_bytes = self.spill_bytes.saturating_add(output_bytes);
        Ok(path)
    }
}
