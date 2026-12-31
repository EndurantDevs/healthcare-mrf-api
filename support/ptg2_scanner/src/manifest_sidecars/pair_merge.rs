use super::ensure_manifest_sidecar_parent;
use super::ManifestFinalizeProgress;
use super::MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH;
use super::MANIFEST_PAIR_RECORD_BYTES;
use ptg2_scanner::manifest::GLOBAL_ID_BYTES;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

#[derive(Default)]
pub(crate) struct ManifestPairTemporaryFiles {
    pub(crate) paths: Vec<PathBuf>,
}

impl ManifestPairTemporaryFiles {
    pub(crate) fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }
}

impl Drop for ManifestPairTemporaryFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) struct MergedManifestPairs {
    pub(crate) path: PathBuf,
    pub(crate) entry_count: u64,
    pub(crate) member_count: u64,
    pub(crate) member_ids: Vec<[u8; GLOBAL_ID_BYTES]>,
}

#[derive(Eq)]
pub(crate) struct ManifestPairMergeItem {
    pub(crate) pair: [u8; MANIFEST_PAIR_RECORD_BYTES],
    pub(crate) reader_index: usize,
}

impl Ord for ManifestPairMergeItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .pair
            .cmp(&self.pair)
            .then_with(|| other.reader_index.cmp(&self.reader_index))
    }
}

impl PartialOrd for ManifestPairMergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ManifestPairMergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.pair == other.pair && self.reader_index == other.reader_index
    }
}

pub(crate) fn manifest_pair_temporary_path(
    source_path: &Path,
    kind: &str,
    index: usize,
) -> PathBuf {
    let source_name = source_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("ptg2-manifest-pairs");
    source_path.with_file_name(format!("{source_name}.{kind}.{index}"))
}

pub(crate) fn read_manifest_pair<R: Read>(
    reader: &mut R,
) -> io::Result<Option<[u8; MANIFEST_PAIR_RECORD_BYTES]>> {
    let mut pair = [0u8; MANIFEST_PAIR_RECORD_BYTES];
    let mut offset = 0usize;
    while offset < pair.len() {
        let bytes_read = reader.read(&mut pair[offset..])?;
        if bytes_read == 0 {
            if offset == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "manifest pair spool ended with a partial record",
            ));
        }
        offset += bytes_read;
    }
    Ok(Some(pair))
}

fn record_manifest_pair_comparisons(
    finalize_progress: &mut ManifestFinalizeProgress,
    comparisons: u64,
) {
    finalize_progress.record_sort_comparisons(comparisons);
}

pub(crate) fn sort_manifest_pairs_with_progress(
    pairs: &mut [[u8; MANIFEST_PAIR_RECORD_BYTES]],
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        pairs.sort_unstable();
        return;
    }
    let mut comparisons = 0u64;
    pairs.sort_unstable_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_pair_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left.cmp(right)
    });
    record_manifest_pair_comparisons(finalize_progress, comparisons);
}

pub(crate) fn dedup_manifest_pairs_with_progress(
    pairs: &mut Vec<[u8; MANIFEST_PAIR_RECORD_BYTES]>,
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        pairs.dedup();
        return;
    }
    let mut comparisons = 0u64;
    pairs.dedup_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_pair_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left == right
    });
    record_manifest_pair_comparisons(finalize_progress, comparisons);
}

fn record_manifest_member_comparisons(
    finalize_progress: &mut ManifestFinalizeProgress,
    comparisons: u64,
) {
    finalize_progress.record_sort_comparisons(comparisons);
}

pub(crate) fn sort_manifest_member_ids_with_progress(
    member_ids: &mut [[u8; GLOBAL_ID_BYTES]],
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        member_ids.sort_unstable();
        return;
    }
    let mut comparisons = 0u64;
    member_ids.sort_unstable_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_member_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left.cmp(right)
    });
    record_manifest_member_comparisons(finalize_progress, comparisons);
}

pub(crate) fn dedup_manifest_member_ids_with_progress(
    member_ids: &mut Vec<[u8; GLOBAL_ID_BYTES]>,
    finalize_progress: &mut ManifestFinalizeProgress,
) {
    if finalize_progress.semantic_progress.is_none() {
        member_ids.dedup();
        return;
    }
    let mut comparisons = 0u64;
    member_ids.dedup_by(|left, right| {
        comparisons += 1;
        if comparisons >= MANIFEST_FINALIZE_PROGRESS_COMPARISON_BATCH {
            record_manifest_member_comparisons(finalize_progress, comparisons);
            comparisons = 0;
        }
        left == right
    });
    record_manifest_member_comparisons(finalize_progress, comparisons);
}

pub(crate) fn merge_sorted_pair_chunks(
    source_path: &Path,
    chunk_paths: &[PathBuf],
    temporary_files: &mut ManifestPairTemporaryFiles,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<MergedManifestPairs> {
    let merged_path = manifest_pair_temporary_path(source_path, "sorted-unique", 0);
    let mut output = BufWriter::new(File::create(&merged_path)?);
    temporary_files.track(merged_path.clone());
    let mut readers = Vec::with_capacity(chunk_paths.len());
    for chunk_path in chunk_paths {
        readers.push(BufReader::new(File::open(chunk_path)?));
    }
    let mut heap = BinaryHeap::new();
    for (reader_index, reader) in readers.iter_mut().enumerate() {
        if let Some(pair) = read_manifest_pair(reader)? {
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            heap.push(ManifestPairMergeItem { pair, reader_index });
        } else {
            finalize_progress.record_chunk_merged();
        }
    }

    let mut previous_pair = None;
    let mut previous_owner = None;
    let mut member_ids = HashSet::new();
    let mut entry_count = 0u64;
    let mut member_count = 0u64;
    while let Some(item) = heap.pop() {
        if previous_pair != Some(item.pair) {
            let mut owner = [0u8; GLOBAL_ID_BYTES];
            owner.copy_from_slice(&item.pair[..GLOBAL_ID_BYTES]);
            if previous_owner != Some(owner) {
                entry_count = entry_count.saturating_add(1);
                previous_owner = Some(owner);
            }
            let mut member = [0u8; GLOBAL_ID_BYTES];
            member.copy_from_slice(&item.pair[GLOBAL_ID_BYTES..]);
            member_ids.insert(member);
            output.write_all(&item.pair)?;
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            member_count = member_count.saturating_add(1);
            previous_pair = Some(item.pair);
        }
        if let Some(pair) = read_manifest_pair(&mut readers[item.reader_index])? {
            finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
            heap.push(ManifestPairMergeItem {
                pair,
                reader_index: item.reader_index,
            });
        } else {
            finalize_progress.record_chunk_merged();
        }
    }
    output.flush()?;
    let mut member_ids: Vec<[u8; GLOBAL_ID_BYTES]> = member_ids.into_iter().collect();
    sort_manifest_member_ids_with_progress(&mut member_ids, finalize_progress);
    Ok(MergedManifestPairs {
        path: merged_path,
        entry_count,
        member_count,
        member_ids,
    })
}

pub(crate) fn write_dense_sidecar_from_sorted_pairs(
    output_path: &str,
    merged: &MergedManifestPairs,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<(u64, u64)> {
    ensure_manifest_sidecar_parent(output_path)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(output_path)?;
    let mut writer = BufWriter::new(file);
    writer.write_all(b"PTG2MNDS")?;
    writer.write_all(&1u32.to_le_bytes())?;
    writer.write_all(&merged.entry_count.to_le_bytes())?;
    writer.write_all(&(merged.member_ids.len() as u64).to_le_bytes())?;
    finalize_progress.record(28, 0);
    write_dense_sidecar_owner_index(
        &mut writer,
        &merged.path,
        merged.entry_count,
        finalize_progress,
    )?;
    for member_id in &merged.member_ids {
        writer.write_all(member_id)?;
        finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
    }
    let mut local_ids = HashMap::with_capacity(merged.member_ids.len());
    for (index, member_id) in merged.member_ids.iter().copied().enumerate() {
        let local_id = u32::try_from(index).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "dense sidecar member dictionary exceeds u32 capacity",
            )
        })?;
        local_ids.insert(member_id, local_id);
        finalize_progress.record(GLOBAL_ID_BYTES as u64, 0);
    }
    let mut reader = BufReader::new(File::open(&merged.path)?);
    while let Some(pair) = read_manifest_pair(&mut reader)? {
        finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
        let mut member = [0u8; GLOBAL_ID_BYTES];
        member.copy_from_slice(&pair[GLOBAL_ID_BYTES..]);
        let local_id = local_ids.get(&member).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "dense sidecar member is missing from local dictionary",
            )
        })?;
        writer.write_all(&local_id.to_le_bytes())?;
        finalize_progress.record(u32::BITS as u64 / 8, 1);
    }
    writer.flush()?;
    Ok((merged.entry_count, merged.member_count))
}

fn write_dense_sidecar_owner_index<W: Write>(
    writer: &mut W,
    pair_path: &Path,
    expected_entry_count: u64,
    finalize_progress: &mut ManifestFinalizeProgress,
) -> io::Result<()> {
    let mut reader = BufReader::new(File::open(pair_path)?);
    let mut current_owner = None;
    let mut current_count = 0u32;
    let mut offset = 0u64;
    let mut written_entries = 0u64;
    while let Some(pair) = read_manifest_pair(&mut reader)? {
        finalize_progress.record(MANIFEST_PAIR_RECORD_BYTES as u64, 1);
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        owner.copy_from_slice(&pair[..GLOBAL_ID_BYTES]);
        if current_owner == Some(owner) {
            current_count = current_count.checked_add(1).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "dense sidecar owner exceeds u32 member capacity",
                )
            })?;
            continue;
        }
        if let Some(previous_owner) = current_owner.replace(owner) {
            write_dense_sidecar_owner(writer, &previous_owner, offset, current_count)?;
            finalize_progress.record(28, u64::from(current_count));
            offset = offset.saturating_add(u64::from(current_count));
            written_entries = written_entries.saturating_add(1);
        }
        current_count = 1;
    }
    if let Some(owner) = current_owner {
        write_dense_sidecar_owner(writer, &owner, offset, current_count)?;
        finalize_progress.record(28, u64::from(current_count));
        written_entries = written_entries.saturating_add(1);
    }
    if written_entries != expected_entry_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "dense sidecar owner count changed during external sort",
        ));
    }
    Ok(())
}

fn write_dense_sidecar_owner<W: Write>(
    writer: &mut W,
    owner: &[u8; GLOBAL_ID_BYTES],
    offset: u64,
    count: u32,
) -> io::Result<()> {
    writer.write_all(owner)?;
    writer.write_all(&offset.to_le_bytes())?;
    writer.write_all(&count.to_le_bytes())
}

pub(crate) fn count_pair_owners(pairs: &[[u8; GLOBAL_ID_BYTES * 2]]) -> u64 {
    let mut entry_count = 0u64;
    let mut previous_owner: Option<[u8; GLOBAL_ID_BYTES]> = None;
    for pair in pairs {
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        owner.copy_from_slice(&pair[..GLOBAL_ID_BYTES]);
        if previous_owner != Some(owner) {
            entry_count = entry_count.saturating_add(1);
            previous_owner = Some(owner);
        }
    }
    entry_count
}
