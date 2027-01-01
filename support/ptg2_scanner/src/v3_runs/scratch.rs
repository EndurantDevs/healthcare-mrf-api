use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Instant;

pub(super) const DEFAULT_PARTITION_BUFFER_BYTES: usize = 64 * 1024;
pub(super) const DEFAULT_SORT_BUFFER_BYTES: usize = 1024 * 1024;
pub(super) const DEFAULT_SORT_MERGE_FAN_IN: usize = 64;
static NEXT_TEMP_FILE_ID: AtomicU64 = AtomicU64::new(0);

pub(super) fn next_temp_file_id() -> u64 {
    NEXT_TEMP_FILE_ID.fetch_add(1, AtomicOrdering::Relaxed)
}

/// Controls whether rebuildable, per-attempt files are synced before use.
///
/// Durable is deliberately the default so standalone scanner invocations keep
/// their existing crash-durability contract. Ephemeral is reserved for callers
/// that own cleanup and can rebuild an uncommitted attempt after a host crash.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ScratchDurability {
    #[default]
    Durable,
    Ephemeral,
}

impl ScratchDurability {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Ephemeral => "ephemeral",
        }
    }

    pub fn parse(value: &str) -> io::Result<Self> {
        match value {
            "durable" => Ok(Self::Durable),
            "ephemeral" => Ok(Self::Ephemeral),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "scratch durability must be durable or ephemeral",
            )),
        }
    }

    pub fn sync_file(self, file: &File, byte_count: u64) -> io::Result<ScratchSyncStats> {
        if self == Self::Ephemeral {
            return Ok(ScratchSyncStats {
                skipped_sync_calls: 1,
                skipped_sync_bytes: byte_count,
                ..ScratchSyncStats::default()
            });
        }
        let started_at = Instant::now();
        file.sync_all()?;
        let sync_seconds = started_at.elapsed().as_secs_f64();
        Ok(ScratchSyncStats {
            sync_calls: 1,
            sync_bytes: byte_count,
            sync_seconds,
            sync_max_seconds: sync_seconds,
            ..ScratchSyncStats::default()
        })
    }

    pub fn sync_path(self, path: &Path) -> io::Result<ScratchSyncStats> {
        let file = File::open(path)?;
        let byte_count = file.metadata()?.len();
        self.sync_file(&file, byte_count)
    }
}

/// Observable sync work for one rebuildable file category.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ScratchSyncStats {
    pub sync_calls: u64,
    pub sync_bytes: u64,
    pub sync_seconds: f64,
    pub sync_max_seconds: f64,
    pub skipped_sync_calls: u64,
    pub skipped_sync_bytes: u64,
}

impl ScratchSyncStats {
    pub fn add(&mut self, value: Self) {
        self.sync_calls = self.sync_calls.saturating_add(value.sync_calls);
        self.sync_bytes = self.sync_bytes.saturating_add(value.sync_bytes);
        self.sync_seconds += value.sync_seconds;
        self.sync_max_seconds = self.sync_max_seconds.max(value.sync_max_seconds);
        self.skipped_sync_calls = self
            .skipped_sync_calls
            .saturating_add(value.skipped_sync_calls);
        self.skipped_sync_bytes = self
            .skipped_sync_bytes
            .saturating_add(value.skipped_sync_bytes);
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExternalSortStats {
    pub input_records: u64,
    pub unique_records: u64,
    pub duplicate_records: u64,
    pub output_bytes: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MultiFileSortStats {
    pub input_file_count: u64,
    pub input_records: u64,
    pub unique_records: u64,
    pub duplicate_records: u64,
    pub input_bytes: u64,
    pub spill_bytes: u64,
    pub chunk_count: u64,
    pub output_bytes: u64,
    pub final_copy_bytes: u64,
}

pub(super) trait TemporaryRunMerger {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf>;
}

pub(super) struct BoundedRunAccumulator {
    fan_in: usize,
    levels: Vec<Vec<PathBuf>>,
    initial_run_count: u64,
    #[cfg(test)]
    peak_active_path_count: usize,
}

impl BoundedRunAccumulator {
    pub(super) fn new(fan_in: usize) -> Self {
        assert!(
            fan_in >= 2,
            "external sort merge fan-in must be at least two"
        );
        Self {
            fan_in,
            levels: Vec::new(),
            initial_run_count: 0,
            #[cfg(test)]
            peak_active_path_count: 0,
        }
    }

    pub(super) fn push_initial<M: TemporaryRunMerger>(
        &mut self,
        path: PathBuf,
        merger: &mut M,
    ) -> io::Result<()> {
        self.initial_run_count = self.initial_run_count.checked_add(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "initial run count overflow")
        })?;
        self.push_at_level(0, path, merger)
    }

    fn push_at_level<M: TemporaryRunMerger>(
        &mut self,
        level: usize,
        path: PathBuf,
        merger: &mut M,
    ) -> io::Result<()> {
        if self.levels.len() == level {
            self.levels.push(Vec::with_capacity(self.fan_in));
        }
        self.levels[level].push(path);
        #[cfg(test)]
        {
            self.peak_active_path_count = self
                .peak_active_path_count
                .max(self.levels.iter().map(Vec::len).sum());
        }
        if self.levels[level].len() < self.fan_in {
            return Ok(());
        }

        let group = std::mem::replace(&mut self.levels[level], Vec::with_capacity(self.fan_in));
        let merged_path = merger.merge_runs(group)?;
        self.push_at_level(level + 1, merged_path, merger)
    }

    pub(super) fn initial_run_count(&self) -> u64 {
        self.initial_run_count
    }

    pub(super) fn finish<M: TemporaryRunMerger>(self, merger: &mut M) -> io::Result<Vec<PathBuf>> {
        let mut run_paths = self.levels.into_iter().flatten().collect::<Vec<_>>();
        while run_paths.len() > self.fan_in {
            let group = run_paths.drain(..self.fan_in).collect();
            run_paths.push(merger.merge_runs(group)?);
        }
        Ok(run_paths)
    }

    #[cfg(test)]
    pub(super) fn peak_active_path_count(&self) -> usize {
        self.peak_active_path_count
    }

    #[cfg(test)]
    pub(super) fn maximum_active_path_metadata(fan_in: usize) -> usize {
        (fan_in - 1)
            .saturating_mul(u64::BITS as usize)
            .saturating_add(1)
    }
}

#[derive(Default)]
pub(super) struct TemporaryFiles {
    paths: Vec<PathBuf>,
    #[cfg(test)]
    peak_path_count: usize,
}

impl TemporaryFiles {
    pub(super) fn track(&mut self, path: PathBuf) {
        debug_assert!(!self.paths.contains(&path));
        self.paths.push(path);
        #[cfg(test)]
        {
            self.peak_path_count = self.peak_path_count.max(self.paths.len());
        }
    }

    fn untrack(&mut self, path: &Path) -> bool {
        let Some(index) = self.paths.iter().position(|tracked| tracked == path) else {
            return false;
        };
        self.paths.swap_remove(index);
        true
    }

    pub(super) fn remove_all(&mut self, paths: &[PathBuf]) -> io::Result<()> {
        for path in paths {
            match fs::remove_file(path) {
                Ok(()) => {
                    let was_tracked = self.untrack(path);
                    debug_assert!(was_tracked);
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.untrack(path);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    pub(super) fn release(&mut self, path: &Path) {
        let was_tracked = self.untrack(path);
        debug_assert!(was_tracked);
    }

    #[cfg(test)]
    pub(super) fn active_path_count(&self) -> usize {
        self.paths.len()
    }

    #[cfg(test)]
    pub(super) fn peak_path_count(&self) -> usize {
        self.peak_path_count
    }
}

impl Drop for TemporaryFiles {
    fn drop(&mut self) {
        for path in self.paths.iter().rev() {
            let _ = fs::remove_file(path);
        }
    }
}

pub(super) fn create_unique_file(directory: &Path, label: &str) -> io::Result<(PathBuf, File)> {
    loop {
        let id = next_temp_file_id();
        let path = directory.join(format!(
            ".ptg2-v3-{label}-{}-{id:016x}.tmp",
            std::process::id()
        ));
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

pub(super) fn usable_parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}
