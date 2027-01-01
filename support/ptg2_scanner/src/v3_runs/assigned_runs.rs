use super::fixed_sort::{
    spill_fixed_sort_run, AssignedServingRecord, FixedRunMerger, FixedSortRecord,
    ASSIGNED_SERVING_RECORD_BYTES,
};
use super::scratch::{
    BoundedRunAccumulator, MultiFileSortStats, ScratchDurability, ScratchSyncStats, TemporaryFiles,
    DEFAULT_SORT_MERGE_FAN_IN,
};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};

/// Builds bounded sorted assigned-row runs directly, without materializing an
/// unsorted input file or copying a final merged file.
pub struct AssignedServingRunBuilder {
    temporary_directory: PathBuf,
    record_limit: usize,
    scratch_durability: ScratchDurability,
    records: Vec<AssignedServingRecord>,
    runs: BoundedRunAccumulator,
    temporary_files: TemporaryFiles,
    pub(super) input_records: u64,
    pub(super) input_bytes: u64,
    merge_bytes: u64,
}

impl AssignedServingRunBuilder {
    pub fn new(temporary_directory: impl AsRef<Path>, record_limit: usize) -> io::Result<Self> {
        Self::with_scratch_durability(
            temporary_directory,
            record_limit,
            ScratchDurability::Durable,
        )
    }

    pub fn with_scratch_durability(
        temporary_directory: impl AsRef<Path>,
        record_limit: usize,
        scratch_durability: ScratchDurability,
    ) -> io::Result<Self> {
        if record_limit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "assigned serving run record limit must be greater than zero",
            ));
        }
        let temporary_directory = temporary_directory.as_ref().to_path_buf();
        fs::create_dir_all(&temporary_directory)?;
        let allocation_bytes = record_limit
            .checked_mul(std::mem::size_of::<AssignedServingRecord>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "assigned serving run allocation size overflow",
                )
            })?;
        let mut records = Vec::new();
        records.try_reserve_exact(record_limit).map_err(|error| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "unable to reserve {allocation_bytes} bytes for assigned serving runs: {error}"
                ),
            )
        })?;
        Ok(Self {
            temporary_directory,
            record_limit,
            scratch_durability,
            records,
            runs: BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN),
            temporary_files: TemporaryFiles::default(),
            input_records: 0,
            input_bytes: 0,
            merge_bytes: 0,
        })
    }

    pub fn push(&mut self, encoded: [u8; ASSIGNED_SERVING_RECORD_BYTES]) -> io::Result<()> {
        self.records.push(AssignedServingRecord(encoded));
        self.input_records = self.input_records.checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "assigned serving run record count overflow",
            )
        })?;
        self.input_bytes = self
            .input_bytes
            .checked_add(ASSIGNED_SERVING_RECORD_BYTES as u64)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "assigned serving run byte count overflow",
                )
            })?;
        if self.records.len() == self.record_limit {
            self.spill_current_run()?;
        }
        Ok(())
    }

    fn spill_current_run(&mut self) -> io::Result<()> {
        if self.records.is_empty() {
            return Ok(());
        }
        let path = spill_fixed_sort_run(
            &mut self.records,
            &self.temporary_directory,
            &mut self.temporary_files,
        )?;
        let mut merger = FixedRunMerger::<AssignedServingRecord> {
            temporary_directory: &self.temporary_directory,
            temporary_files: &mut self.temporary_files,
            dedupe: false,
            duplicate_records: 0,
            spill_bytes: 0,
            record: std::marker::PhantomData,
        };
        self.runs.push_initial(path, &mut merger)?;
        self.merge_bytes = self.merge_bytes.saturating_add(merger.spill_bytes);
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<AssignedServingRunSet> {
        self.spill_current_run()?;
        let initial_chunk_count = self.runs.initial_run_count();
        let AssignedServingRunBuilder {
            temporary_directory,
            records: _,
            runs,
            mut temporary_files,
            input_records,
            input_bytes,
            mut merge_bytes,
            scratch_durability,
            ..
        } = self;
        let mut merger = FixedRunMerger::<AssignedServingRecord> {
            temporary_directory: &temporary_directory,
            temporary_files: &mut temporary_files,
            dedupe: false,
            duplicate_records: 0,
            spill_bytes: 0,
            record: std::marker::PhantomData,
        };
        let paths = runs.finish(&mut merger)?;
        merge_bytes = merge_bytes.saturating_add(merger.spill_bytes);
        let output_bytes = paths.iter().try_fold(0u64, |total, path| {
            path.metadata()
                .map(|metadata| total.saturating_add(metadata.len()))
        })?;
        if output_bytes != input_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "assigned serving run builder changed the input population",
            ));
        }
        let mut sync_stats = ScratchSyncStats::default();
        for path in &paths {
            sync_stats.add(scratch_durability.sync_path(path)?);
            temporary_files.release(path);
        }
        Ok(AssignedServingRunSet {
            paths,
            sync_stats,
            stats: MultiFileSortStats {
                input_file_count: 0,
                input_records,
                unique_records: input_records,
                duplicate_records: 0,
                input_bytes,
                spill_bytes: input_bytes.saturating_add(merge_bytes),
                chunk_count: initial_chunk_count,
                output_bytes,
                final_copy_bytes: merge_bytes,
            },
        })
    }
}

pub struct AssignedServingRunSet {
    pub paths: Vec<PathBuf>,
    pub stats: MultiFileSortStats,
    pub sync_stats: ScratchSyncStats,
}

/// K-way reader for one partition's bounded assigned-row runs.
pub struct AssignedServingRunMerger {
    readers: Vec<BufReader<File>>,
    heap: BinaryHeap<Reverse<(AssignedServingRecord, usize)>>,
}

impl AssignedServingRunMerger {
    pub fn new(paths: &[PathBuf]) -> io::Result<Self> {
        let mut readers = Vec::with_capacity(paths.len());
        for path in paths {
            let bytes = path.metadata()?.len();
            if bytes % ASSIGNED_SERVING_RECORD_BYTES as u64 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "assigned serving run {} is not aligned to {} bytes",
                        path.display(),
                        ASSIGNED_SERVING_RECORD_BYTES
                    ),
                ));
            }
            readers.push(BufReader::new(File::open(path)?));
        }
        let mut heap = BinaryHeap::with_capacity(readers.len());
        for (reader_index, reader) in readers.iter_mut().enumerate() {
            if let Some(record) = AssignedServingRecord::read_from(reader)? {
                heap.push(Reverse((record, reader_index)));
            }
        }
        Ok(Self { readers, heap })
    }

    pub fn next_record(&mut self) -> io::Result<Option<[u8; ASSIGNED_SERVING_RECORD_BYTES]>> {
        let Some(Reverse((record, reader_index))) = self.heap.pop() else {
            return Ok(None);
        };
        if let Some(next_record) =
            AssignedServingRecord::read_from(&mut self.readers[reader_index])?
        {
            if next_record < record {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "assigned serving run input is not sorted",
                ));
            }
            self.heap.push(Reverse((next_record, reader_index)));
        }
        Ok(Some(record.0))
    }
}
