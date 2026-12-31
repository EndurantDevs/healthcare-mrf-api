use crate::compact_model::to_io_error;
use crate::compact_scan::panic_payload_message;
use crate::manifest_sidecars::npi_member_id;
use crate::manifest_sidecars::ManifestPairSpool;
use crate::runtime_env as env;
use crate::serving_v3_copy::write_pg_binary_copy_header;
use crate::serving_v3_copy::write_pg_binary_copy_i64_field;
use crate::serving_v3_copy::write_pg_binary_copy_trailer;
#[cfg(test)]
use ptg2_scanner::config::DEFAULT_MANIFEST_MERGE_CHUNK_BYTES;
#[cfg(test)]
use ptg2_scanner::config::DEFAULT_MANIFEST_MERGE_SORT_WORKERS;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::manifest::GLOBAL_ID_BYTES;
use ptg2_scanner::output::emit_json_record;
use serde_json::json;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::thread;

mod pg_binary;

pub(crate) use pg_binary::*;

fn manifest_copy_key(kind: &str, line: &[u8]) -> Vec<u8> {
    match kind {
        "manifest_lean_serving" => line.strip_suffix(b"\n").unwrap_or(line).to_vec(),
        "price_set_atom" => line.strip_suffix(b"\n").unwrap_or(line).to_vec(),
        "provider_group_member" => {
            let mut tabs_seen = 0;
            for (index, byte) in line.iter().enumerate() {
                if *byte == b'\t' {
                    tabs_seen += 1;
                    if tabs_seen == 2 {
                        return line[..index].to_vec();
                    }
                }
            }
            line.strip_suffix(b"\n").unwrap_or(line).to_vec()
        }
        _ => {
            let end = line
                .iter()
                .position(|byte| *byte == b'\t' || *byte == b'\n')
                .unwrap_or(line.len());
            line[..end].to_vec()
        }
    }
}

fn manifest_serving_trace_is_null(line: &[u8]) -> bool {
    let mut column = 0usize;
    let mut start = 0usize;
    for (index, byte) in line.iter().enumerate() {
        if *byte == b'\t' || *byte == b'\n' {
            if column == 8 {
                return &line[start..index] == b"\\N";
            }
            column += 1;
            start = index + 1;
        }
    }
    column <= 8
}

fn manifest_prefer_row(kind: &str, current: Vec<u8>, candidate: Vec<u8>) -> Vec<u8> {
    if kind == "manifest_serving"
        && manifest_serving_trace_is_null(&current)
        && !manifest_serving_trace_is_null(&candidate)
    {
        return candidate;
    }
    current
}

struct ManifestChunkRow {
    pub(crate) key: Vec<u8>,
    pub(crate) line: Vec<u8>,
}

fn manifest_sort_chunk(
    kind: &str,
    rows: Vec<Vec<u8>>,
    chunk_index: usize,
    temp_dir: &Path,
) -> io::Result<PathBuf> {
    let mut keyed_rows: Vec<ManifestChunkRow> = rows
        .into_iter()
        .map(|line| ManifestChunkRow {
            key: manifest_copy_key(kind, &line),
            line,
        })
        .collect();
    keyed_rows.sort_unstable_by(|left, right| {
        left.key
            .cmp(&right.key)
            .then_with(|| left.line.cmp(&right.line))
    });
    let path = temp_dir.join(format!(
        "ptg2_manifest_merge_{}_{}_{}.chunk",
        kind,
        std::process::id(),
        chunk_index
    ));
    let mut writer = BufWriter::new(File::create(&path)?);
    for row in keyed_rows {
        writer.write_all(&row.line)?;
    }
    writer.flush()?;
    Ok(path)
}

fn manifest_spawn_sort_chunk(
    kind: &str,
    rows: Vec<Vec<u8>>,
    chunk_index: usize,
    temp_dir: &Path,
) -> thread::JoinHandle<io::Result<(usize, PathBuf)>> {
    let kind = kind.to_string();
    let temp_dir = temp_dir.to_path_buf();
    thread::spawn(move || {
        manifest_sort_chunk(&kind, rows, chunk_index, &temp_dir).map(|path| (chunk_index, path))
    })
}

fn manifest_join_sort_chunk(
    handle: thread::JoinHandle<io::Result<(usize, PathBuf)>>,
) -> io::Result<(usize, PathBuf)> {
    match handle.join() {
        Ok(result) => result,
        Err(payload) => Err(io::Error::other(format!(
            "manifest copy merge sort worker panicked: {}",
            panic_payload_message(payload.as_ref())
        ))),
    }
}

fn manifest_flush_sort_handles(
    handles: &mut Vec<thread::JoinHandle<io::Result<(usize, PathBuf)>>>,
    sorted_chunks: &mut Vec<(usize, PathBuf)>,
    max_pending: usize,
) -> io::Result<()> {
    while handles.len() >= max_pending {
        let handle = handles.remove(0);
        sorted_chunks.push(manifest_join_sort_chunk(handle)?);
    }
    Ok(())
}

#[derive(Eq)]
pub(crate) struct ManifestMergeItem {
    pub(crate) key: Vec<u8>,
    pub(crate) line: Vec<u8>,
    pub(crate) reader_index: usize,
}

impl Ord for ManifestMergeItem {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.line.cmp(&self.line))
            .then_with(|| other.reader_index.cmp(&self.reader_index))
    }
}

impl PartialOrd for ManifestMergeItem {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ManifestMergeItem {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.line == other.line && self.reader_index == other.reader_index
    }
}

fn manifest_merge_read_next(
    kind: &str,
    reader_index: usize,
    readers: &mut [BufReader<File>],
    heap: &mut BinaryHeap<ManifestMergeItem>,
) -> io::Result<()> {
    let mut line = Vec::new();
    let bytes = readers[reader_index].read_until(b'\n', &mut line)?;
    if bytes > 0 {
        heap.push(ManifestMergeItem {
            key: manifest_copy_key(kind, &line),
            line,
            reader_index,
        });
    }
    Ok(())
}

pub(crate) fn global_id_from_hex_bytes(value: &[u8]) -> io::Result<GlobalId128> {
    if value.len() != GLOBAL_ID_BYTES * 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider group global id must contain 32 hex characters",
        ));
    }
    let mut decoded = [0u8; GLOBAL_ID_BYTES];
    for (index, pair) in value.as_chunks::<2>().0.iter().enumerate() {
        let high = (pair[0] as char).to_digit(16).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid provider group global id",
            )
        })? as u8;
        let low = (pair[1] as char).to_digit(16).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid provider group global id",
            )
        })? as u8;
        decoded[index] = (high << 4) | low;
    }
    Ok(GlobalId128(decoded))
}

pub(crate) fn write_provider_npi_scope_from_dense_sidecar(
    npi_group_path: &Path,
    npi_scope_copy_path: &Path,
    expected_owner_count: u64,
    expected_member_count: u64,
    expected_member_global_count: u64,
) -> io::Result<()> {
    let mut input = BufReader::new(File::open(npi_group_path)?);
    let mut header = [0u8; 28];
    input.read_exact(&mut header)?;
    if &header[..8] != b"PTG2MNDS"
        || u32::from_le_bytes(header[8..12].try_into().expect("version width")) != 1
        || u64::from_le_bytes(header[12..20].try_into().expect("owner width"))
            != expected_owner_count
        || u64::from_le_bytes(header[20..28].try_into().expect("member-global width"))
            != expected_member_global_count
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider NPI scope source has an invalid dense header",
        ));
    }
    let scope_parent = npi_scope_copy_path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "provider NPI scope output has no parent directory",
        )
    })?;
    let scope_file = tempfile::NamedTempFile::new_in(scope_parent)?;
    let mut output = BufWriter::new(scope_file);
    write_pg_binary_copy_header(&mut output)?;
    let mut expected_offset = 0u64;
    let mut previous_npi = 0i64;
    for _owner_index in 0..expected_owner_count {
        let mut owner = [0u8; GLOBAL_ID_BYTES];
        let mut offset = [0u8; 8];
        let mut count = [0u8; 4];
        input.read_exact(&mut owner)?;
        input.read_exact(&mut offset)?;
        input.read_exact(&mut count)?;
        let owner_offset = u64::from_le_bytes(offset);
        let owner_count = u32::from_le_bytes(count);
        let npi = i64::try_from(u64::from_be_bytes(
            owner[8..].try_into().expect("NPI global id width"),
        ))
        .map_err(to_io_error)?;
        if owner[..8] != [0; 8]
            || !(1_000_000_000..=9_999_999_999).contains(&npi)
            || npi <= previous_npi
            || owner_offset != expected_offset
            || owner_count == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "provider NPI scope source index is inconsistent",
            ));
        }
        output.write_all(&1i16.to_be_bytes())?;
        write_pg_binary_copy_i64_field(&mut output, npi)?;
        expected_offset = expected_offset.saturating_add(u64::from(owner_count));
        previous_npi = npi;
    }
    if expected_offset != expected_member_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider NPI scope source member count changed",
        ));
    }
    write_pg_binary_copy_trailer(&mut output)?;
    output.flush()?;
    output.get_ref().as_file().sync_all()?;
    let scope_file = output.into_inner().map_err(|error| error.into_error())?;
    scope_file
        .persist_noclobber(npi_scope_copy_path)
        .map_err(|error| error.error)?;
    Ok(())
}

pub(crate) fn parse_provider_membership_npi(value: &[u8]) -> io::Result<Option<i64>> {
    if value == b"0" {
        return Ok(None);
    }
    if value.len() != 10 || !value.iter().all(u8::is_ascii_digit) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership NPI must be the exact zero sentinel or ten ASCII digits",
        ));
    }
    let npi = value.iter().try_fold(0i64, |result, digit| {
        result
            .checked_mul(10)
            .and_then(|current| current.checked_add(i64::from(digit - b'0')))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider membership NPI exceeds int64",
                )
            })
    })?;
    if !(1_000_000_000..=9_999_999_999).contains(&npi) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership NPI must contain exactly ten digits",
        ));
    }
    Ok(Some(npi))
}

pub(crate) fn write_provider_membership_sidecars(
    group_npi_path: &Path,
    npi_group_path: &Path,
    npi_scope_copy_path: &Path,
    input_paths: &[String],
) -> io::Result<()> {
    let mut group_npi_pairs = ManifestPairSpool::new("provider_group_npi")?;
    let mut npi_group_pairs = ManifestPairSpool::new("provider_npi_group")?;
    let mut input_rows = 0u64;
    for input_path in input_paths {
        let file = match File::open(input_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let mut reader = BufReader::new(file);
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line)? > 0 {
            while matches!(line.last().copied(), Some(b'\n' | b'\r')) {
                line.pop();
            }
            let mut fields = line.splitn(3, |byte| *byte == b'\t');
            let group_value = fields.next().unwrap_or_default();
            let npi_value = fields.next().unwrap_or_default();
            if group_value.is_empty() || npi_value.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "provider membership COPY row must contain group id and NPI",
                ));
            }
            let provider_group_id = global_id_from_hex_bytes(group_value)?;
            if let Some(npi) = parse_provider_membership_npi(npi_value)? {
                let provider_npi_id = npi_member_id(npi);
                group_npi_pairs.push(provider_group_id, provider_npi_id)?;
                npi_group_pairs.push(provider_npi_id, provider_group_id)?;
            }
            input_rows = input_rows.saturating_add(1);
            line.clear();
        }
    }

    let group_npi_text = group_npi_path.to_string_lossy();
    let npi_group_text = npi_group_path.to_string_lossy();
    let (group_count, membership_count) =
        group_npi_pairs.write_dense_sidecar(group_npi_text.as_ref())?;
    let (npi_count, reverse_membership_count) =
        npi_group_pairs.write_dense_sidecar(npi_group_text.as_ref())?;
    if membership_count != reverse_membership_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "provider membership sidecars contain different edge counts",
        ));
    }

    write_provider_npi_scope_from_dense_sidecar(
        npi_group_path,
        npi_scope_copy_path,
        npi_count,
        reverse_membership_count,
        group_count,
    )?;

    emit_json_record(
        &mut io::stdout().lock(),
        "provider_membership_sidecars",
        &json!({
            "input_files": input_paths.len(),
            "input_rows": input_rows,
            "membership_count": membership_count,
            "provider_group_count": group_count,
            "provider_npi_count": npi_count,
            "npi_scope_count": npi_count,
            "provider_group_npi_path": group_npi_path.display().to_string(),
            "provider_group_npi_bytes": group_npi_path.metadata()?.len(),
            "provider_npi_group_path": npi_group_path.display().to_string(),
            "provider_npi_group_bytes": npi_group_path.metadata()?.len(),
            "provider_npi_scope_copy_path": npi_scope_copy_path.display().to_string(),
            "provider_npi_scope_copy_format":
                "ptg2_provider_npi_scope_pg_binary_int8_v1",
            "provider_npi_scope_copy_bytes": npi_scope_copy_path.metadata()?.len(),
            "provider_npi_scope_copy_rows": npi_count,
        }),
    )
}

#[cfg(test)]
pub(crate) fn merge_manifest_copy_files(
    kind: &str,
    output_path: &Path,
    input_paths: &[String],
) -> io::Result<()> {
    merge_manifest_copy_files_with_options(
        kind,
        output_path,
        input_paths,
        DEFAULT_MANIFEST_MERGE_CHUNK_BYTES,
        DEFAULT_MANIFEST_MERGE_SORT_WORKERS,
    )
}

pub(crate) fn merge_manifest_copy_files_with_options(
    kind: &str,
    output_path: &Path,
    input_paths: &[String],
    chunk_max_bytes: usize,
    sort_workers: usize,
) -> io::Result<()> {
    let temp_dir = env::var_os("HLTHPRT_PTG2_MANIFEST_MERGE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(env::temp_dir);
    std::fs::create_dir_all(&temp_dir)?;
    let chunk_max_bytes = chunk_max_bytes.max(1024 * 1024);
    let sort_workers = sort_workers.max(1);
    let mut sort_handles: Vec<thread::JoinHandle<io::Result<(usize, PathBuf)>>> = Vec::new();
    let mut sorted_chunks: Vec<(usize, PathBuf)> = Vec::new();
    let mut chunk_rows: Vec<Vec<u8>> = Vec::new();
    let mut chunk_bytes = 0usize;
    let mut input_rows = 0u64;
    let mut chunk_count = 0usize;
    for raw_path in input_paths {
        let file = match File::open(raw_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        let mut reader = BufReader::new(file);
        loop {
            let mut line = Vec::new();
            let bytes = reader.read_until(b'\n', &mut line)?;
            if bytes == 0 {
                break;
            }
            chunk_bytes = chunk_bytes.saturating_add(bytes);
            input_rows = input_rows.saturating_add(1);
            chunk_rows.push(line);
            if chunk_bytes >= chunk_max_bytes {
                let rows = std::mem::take(&mut chunk_rows);
                sort_handles.push(manifest_spawn_sort_chunk(
                    kind,
                    rows,
                    chunk_count,
                    &temp_dir,
                ));
                chunk_count += 1;
                chunk_bytes = 0;
                manifest_flush_sort_handles(&mut sort_handles, &mut sorted_chunks, sort_workers)?;
            }
        }
    }
    if !chunk_rows.is_empty() {
        let rows = std::mem::take(&mut chunk_rows);
        sort_handles.push(manifest_spawn_sort_chunk(
            kind,
            rows,
            chunk_count,
            &temp_dir,
        ));
    }
    for handle in sort_handles {
        sorted_chunks.push(manifest_join_sort_chunk(handle)?);
    }
    sorted_chunks.sort_unstable_by_key(|(index, _)| *index);
    let chunk_paths: Vec<PathBuf> = sorted_chunks.into_iter().map(|(_, path)| path).collect();
    let mut output = BufWriter::new(File::create(output_path)?);
    let mut output_rows = 0u64;
    if !chunk_paths.is_empty() {
        let mut readers = Vec::with_capacity(chunk_paths.len());
        for chunk_path in &chunk_paths {
            readers.push(BufReader::new(File::open(chunk_path)?));
        }
        let mut heap = BinaryHeap::new();
        for reader_index in 0..readers.len() {
            manifest_merge_read_next(kind, reader_index, &mut readers, &mut heap)?;
        }
        let mut current_key: Option<Vec<u8>> = None;
        let mut selected_line: Option<Vec<u8>> = None;
        while let Some(item) = heap.pop() {
            if current_key.as_ref() != Some(&item.key) {
                if let Some(line) = selected_line.take() {
                    output.write_all(&line)?;
                    output_rows = output_rows.saturating_add(1);
                }
                current_key = Some(item.key.clone());
                selected_line = Some(item.line);
            } else if let Some(line) = selected_line.take() {
                selected_line = Some(manifest_prefer_row(kind, line, item.line));
            }
            manifest_merge_read_next(kind, item.reader_index, &mut readers, &mut heap)?;
        }
        if let Some(line) = selected_line.take() {
            output.write_all(&line)?;
            output_rows = output_rows.saturating_add(1);
        }
    }
    output.flush()?;
    for chunk_path in &chunk_paths {
        let _ = std::fs::remove_file(chunk_path);
    }
    emit_json_record(
        &mut io::stdout().lock(),
        "manifest_copy_merge_summary",
        &json!({
            "kind": kind,
            "input_files": input_paths.len(),
            "input_rows": input_rows,
            "output_rows": output_rows,
            "dropped_rows": input_rows.saturating_sub(output_rows),
            "chunk_count": chunk_paths.len(),
            "chunk_max_bytes": chunk_max_bytes,
            "sort_workers": sort_workers,
            "output_path": output_path.display().to_string(),
        }),
    )?;
    Ok(())
}
