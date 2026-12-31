use super::count_pair_owners;
use super::dedup_manifest_member_ids_with_progress;
use super::dedup_manifest_pairs_with_progress;
use super::ensure_manifest_sidecar_parent;
use super::manifest_pair_temporary_path;
use super::merge_sorted_pair_chunks;
use super::read_manifest_pair;
use super::sort_manifest_member_ids_with_progress;
use super::sort_manifest_pairs_with_progress;
use super::write_dense_sidecar_from_sorted_pairs;
use super::ManifestPairTemporaryFiles;
use crate::runtime_env as env;
use ptg2_scanner::manifest::normalized_sidecar_entries;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::manifest::SidecarEntry;
use ptg2_scanner::manifest::GLOBAL_ID_BYTES;
use ptg2_scanner::progress::ScannerSemanticProgress;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;

pub(crate) struct ManifestPairSpool {
    pub(crate) path: PathBuf,
    pub(crate) writer: BufWriter<File>,
    pub(crate) row_count: u64,
}

pub(crate) const MANIFEST_PAIR_RECORD_BYTES: usize = GLOBAL_ID_BYTES * 2;
const DEFAULT_MANIFEST_PAIR_SORT_CHUNK_BYTES: usize = 256 * 1024 * 1024;
const MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH: u64 = 4_096;
pub(crate) const MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH: u64 = 1_048_576;

pub(crate) struct ManifestFinalizeProgress {
    pub(crate) semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    pub(crate) pending_bytes: u64,
    pub(crate) pending_pairs: u64,
}

impl ManifestFinalizeProgress {
    pub(crate) fn new(semantic_progress: Option<Arc<ScannerSemanticProgress>>) -> Self {
        Self {
            semantic_progress,
            pending_bytes: 0,
            pending_pairs: 0,
        }
    }

    pub(crate) fn record(&mut self, bytes_processed: u64, pairs_processed: u64) {
        if self.semantic_progress.is_none() {
            return;
        }
        self.pending_bytes = self.pending_bytes.saturating_add(bytes_processed);
        self.pending_pairs = self.pending_pairs.saturating_add(pairs_processed);
        let byte_batch = MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH * MANIFEST_PAIR_RECORD_BYTES as u64;
        if self.pending_pairs >= MANIFEST_FINALIZE_PROGRESS_PAIR_BATCH
            || self.pending_bytes >= byte_batch
        {
            self.flush();
        }
    }

    pub(crate) fn record_chunk_sorted(&mut self) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(0, 0, 1, 0);
        }
    }

    pub(crate) fn record_chunk_merged(&mut self) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(0, 0, 0, 1);
        }
    }

    pub(crate) fn record_sort_comparisons(&mut self, comparisons: u64) {
        self.flush();
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_sort_comparisons(comparisons);
        }
    }

    pub(crate) fn flush(&mut self) {
        if self.pending_bytes == 0 && self.pending_pairs == 0 {
            return;
        }
        if let Some(progress) = self.semantic_progress.as_ref() {
            progress.record_scan_finalize_work(self.pending_bytes, self.pending_pairs, 0, 0);
        }
        self.pending_bytes = 0;
        self.pending_pairs = 0;
    }
}

impl Drop for ManifestFinalizeProgress {
    fn drop(&mut self) {
        self.flush();
    }
}

impl ManifestPairSpool {
    pub(crate) fn new(kind: &str) -> io::Result<Self> {
        let base_dir = env::var_os("HLTHPRT_PTG2_MANIFEST_SPILL_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(env::temp_dir);
        std::fs::create_dir_all(&base_dir)?;
        let process_id = std::process::id();
        for attempt in 0..1000u32 {
            let path = base_dir.join(format!(
                "ptg2_manifest_{kind}_{process_id}_{:?}_{attempt}.pairs",
                thread::current().id()
            ));
            match OpenOptions::new().create_new(true).write(true).open(&path) {
                Ok(file) => {
                    return Ok(Self {
                        path,
                        writer: BufWriter::new(file),
                        row_count: 0,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "unable to allocate PTG2 manifest spill file",
        ))
    }

    pub(crate) fn push(&mut self, owner: GlobalId128, member: GlobalId128) -> io::Result<()> {
        self.writer.write_all(&owner.0)?;
        self.writer.write_all(&member.0)?;
        self.row_count = self.row_count.saturating_add(1);
        Ok(())
    }

    pub(crate) fn entries(&mut self) -> io::Result<Vec<SidecarEntry>> {
        self.writer.flush()?;
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut pairs = Vec::with_capacity(self.row_count.min(usize::MAX as u64) as usize);
        let mut buffer = [0u8; GLOBAL_ID_BYTES * 2];
        loop {
            match reader.read_exact(&mut buffer) {
                Ok(()) => {
                    let mut owner = [0u8; GLOBAL_ID_BYTES];
                    owner.copy_from_slice(&buffer[..GLOBAL_ID_BYTES]);
                    let mut member = [0u8; GLOBAL_ID_BYTES];
                    member.copy_from_slice(&buffer[GLOBAL_ID_BYTES..]);
                    pairs.push((GlobalId128(owner), vec![GlobalId128(member)]));
                }
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            }
        }
        Ok(normalized_sidecar_entries(pairs))
    }

    pub(crate) fn write_standard_sidecar(&mut self, path: &str) -> io::Result<(u64, u64)> {
        let pairs = self.sorted_unique_pairs()?;
        let entry_count = count_pair_owners(&pairs);
        let member_count = pairs.len() as u64;

        ensure_manifest_sidecar_parent(path)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(b"PTG2MNSC")?;
        writer.write_all(&1u32.to_le_bytes())?;
        writer.write_all(&entry_count.to_le_bytes())?;

        let mut offset = 0u64;
        let mut index = 0usize;
        while index < pairs.len() {
            let owner = &pairs[index][..GLOBAL_ID_BYTES];
            let start = index;
            index += 1;
            while index < pairs.len() && &pairs[index][..GLOBAL_ID_BYTES] == owner {
                index += 1;
            }
            let count = (index - start) as u32;
            writer.write_all(owner)?;
            writer.write_all(&offset.to_le_bytes())?;
            writer.write_all(&count.to_le_bytes())?;
            offset = offset.saturating_add(u64::from(count));
        }
        for pair in &pairs {
            writer.write_all(&pair[GLOBAL_ID_BYTES..])?;
        }
        writer.flush()?;
        Ok((entry_count, member_count))
    }

    pub(crate) fn write_dense_sidecar(&mut self, path: &str) -> io::Result<(u64, u64)> {
        self.write_dense_sidecar_with_progress(path, None)
    }

    pub(crate) fn write_dense_sidecar_with_progress(
        &mut self,
        path: &str,
        semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    ) -> io::Result<(u64, u64)> {
        let chunk_bytes = DEFAULT_MANIFEST_PAIR_SORT_CHUNK_BYTES.max(MANIFEST_PAIR_RECORD_BYTES);
        self.write_dense_sidecar_with_chunk_bytes_and_progress(path, chunk_bytes, semantic_progress)
    }

    #[cfg(test)]
    pub(crate) fn write_dense_sidecar_with_chunk_bytes(
        &mut self,
        path: &str,
        chunk_bytes: usize,
    ) -> io::Result<(u64, u64)> {
        self.write_dense_sidecar_with_chunk_bytes_and_progress(path, chunk_bytes, None)
    }

    pub(crate) fn write_dense_sidecar_with_chunk_bytes_and_progress(
        &mut self,
        path: &str,
        chunk_bytes: usize,
        semantic_progress: Option<Arc<ScannerSemanticProgress>>,
    ) -> io::Result<(u64, u64)> {
        if let Some(progress) = semantic_progress.as_ref() {
            progress.record_scan_finalize_job_started();
        }
        let completion_progress = semantic_progress.clone();
        let mut finalize_progress = ManifestFinalizeProgress::new(semantic_progress);
        let spool_bytes = self
            .row_count
            .saturating_mul(MANIFEST_PAIR_RECORD_BYTES as u64);
        let result = if spool_bytes <= chunk_bytes as u64 {
            self.write_dense_sidecar_in_memory(path, &mut finalize_progress)
        } else {
            self.write_dense_sidecar_external(path, chunk_bytes, &mut finalize_progress)
        };
        finalize_progress.flush();
        if result.is_ok()
            && let Some(progress) = completion_progress
        {
            progress.record_scan_finalize_job_completed();
        }
        result
    }

    pub(crate) fn write_dense_sidecar_in_memory(
        &mut self,
        path: &str,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<(u64, u64)> {
        let pairs = self.sorted_unique_pairs_with_progress(finalize_progress)?;
        let entry_count = count_pair_owners(&pairs);
        let member_count = pairs.len() as u64;
        let mut member_ids: Vec<[u8; GLOBAL_ID_BYTES]> = pairs
            .iter()
            .map(|pair| {
                let mut member = [0u8; GLOBAL_ID_BYTES];
                member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
                member
            })
            .collect();
        sort_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);
        dedup_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);

        ensure_manifest_sidecar_parent(path)?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(b"PTG2MNDS")?;
        writer.write_all(&1u32.to_le_bytes())?;
        writer.write_all(&entry_count.to_le_bytes())?;
        writer.write_all(&(member_ids.len() as u64).to_le_bytes())?;
        finalize_progress.record(28, 0);

        let mut offset = 0u64;
        let mut index = 0usize;
        while index < pairs.len() {
            let owner = &pairs[index][..GLOBAL_ID_BYTES];
            let start = index;
            index += 1;
            while index < pairs.len() && &pairs[index][..GLOBAL_ID_BYTES] == owner {
                index += 1;
            }
            let count = (index - start) as u32;
            writer.write_all(owner)?;
            writer.write_all(&offset.to_le_bytes())?;
            writer.write_all(&count.to_le_bytes())?;
            offset = offset.saturating_add(u64::from(count));
            finalize_progress.record(28, count as u64);
        }
        for member_id in &member_ids {
            writer.write_all(member_id)?;
            finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
        }
        for pair in &pairs {
            let mut member = [0u8; GLOBAL_ID_BYTES];
            member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
            let local_id = member_ids.binary_search(&member).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "dense sidecar member is missing from local dictionary",
                )
            })? as u32;
            writer.write_all(&local_id.to_le_bytes())?;
            finalize_progress.record(u32::BITS as u64 / 8, 1);
        }
        writer.flush()?;
        Ok((entry_count, member_count))
    }

    pub(crate) fn write_dense_sidecar_external(
        &mut self,
        path: &str,
        chunk_bytes: usize,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<(u64, u64)> {
        self.writer.flush()?;
        let mut temporary_files = ManifestPairTemporaryFiles::default();
        let chunk_paths =
            self.write_sorted_pair_chunks(chunk_bytes, &mut temporary_files, finalize_progress)?;
        let merged = merge_sorted_pair_chunks(
            &self.path,
            &chunk_paths,
            &mut temporary_files,
            finalize_progress,
        )?;
        for chunk_path in &chunk_paths {
            let _ = std::fs::remove_file(chunk_path);
        }
        write_dense_sidecar_from_sorted_pairs(path, &merged, finalize_progress)
    }

    pub(crate) fn write_sorted_pair_chunks(
        &self,
        chunk_bytes: usize,
        temporary_files: &mut ManifestPairTemporaryFiles,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<Vec<PathBuf>> {
        let records_per_chunk = (chunk_bytes / MANIFEST_PAIR_RECORD_BYTES).max(1);
        let mut reader = BufReader::new(File::open(&self.path)?);
        let mut chunk_paths = Vec::new();
        loop {
            let mut pairs = Vec::with_capacity(records_per_chunk);
            while pairs.len() < records_per_chunk {
                let Some(pair) = read_manifest_pair(&mut reader)? else {
                    break;
                };
                pairs.push(pair);
                finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            }
            if pairs.is_empty() {
                break;
            }
            sort_manifest_pairs_with_progress(&mut pairs, finalize_progress);
            dedup_manifest_pairs_with_progress(&mut pairs, finalize_progress);
            finalize_progress.record_chunk_sorted();
            let chunk_path =
                manifest_pair_temporary_path(&self.path, "sorted-chunk", chunk_paths.len());
            let mut writer = BufWriter::new(File::create(&chunk_path)?);
            for pair in pairs {
                writer.write_all(&pair)?;
                finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            }
            writer.flush()?;
            temporary_files.track(chunk_path.clone());
            chunk_paths.push(chunk_path);
        }
        Ok(chunk_paths)
    }

    pub(crate) fn sorted_unique_pairs(&mut self) -> io::Result<Vec<[u8; GLOBAL_ID_BYTES * 2]>> {
        let mut finalize_progress = ManifestFinalizeProgress::new(None);
        self.sorted_unique_pairs_with_progress(&mut finalize_progress)
    }

    pub(crate) fn sorted_unique_pairs_with_progress(
        &mut self,
        finalize_progress: &mut ManifestFinalizeProgress,
    ) -> io::Result<Vec<[u8; GLOBAL_ID_BYTES * 2]>> {
        self.writer.flush()?;
        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut pairs: Vec<[u8; GLOBAL_ID_BYTES * 2]> =
            Vec::with_capacity(self.row_count.min(usize::MAX as u64) as usize);
        loop {
            let mut pair = [0u8; GLOBAL_ID_BYTES * 2];
            match reader.read_exact(&mut pair) {
                Ok(()) => {
                    pairs.push(pair);
                    finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
                }
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(error) => return Err(error),
            }
        }
        sort_manifest_pairs_with_progress(&mut pairs, finalize_progress);
        dedup_manifest_pairs_with_progress(&mut pairs, finalize_progress);
        finalize_progress.record_chunk_sorted();
        Ok(pairs)
    }
}

impl Drop for ManifestPairSpool {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}
