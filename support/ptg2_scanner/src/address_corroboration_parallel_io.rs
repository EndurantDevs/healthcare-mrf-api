//! Parallel newline-aligned TSV chunking, buffered shard writers, and thread-local
//! interning caches for `address_corroboration_score`.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::{Mutex, RwLock};

use crate::address_corroboration_v9_suite::CompatSigInterner;

/// Byte range `[start, end)` inside one TSV input file.
///
/// Record-start ownership: a line belongs to this chunk iff its first byte falls
/// within `[start, end)`. For non-regular files (e.g. FIFOs), `start = 0` and
/// `end = u64::MAX` reads sequentially until EOF.
#[derive(Debug, Clone)]
pub struct TsvChunk {
    pub path: PathBuf,
    pub start: u64,
    pub end: u64,
}

/// Partition one or more TSV files into newline-aligned byte chunks for parallel ingest.
pub fn plan_tsv_chunks(
    paths: &[PathBuf],
    target_chunks_per_stream: usize,
    min_chunk_bytes: u64,
) -> io::Result<Vec<TsvChunk>> {
    let min_bytes = min_chunk_bytes.max(1);
    let total_chunks = target_chunks_per_stream.max(1);
    let mut file_sizes: Vec<(PathBuf, Option<u64>)> = Vec::with_capacity(paths.len());
    let mut total_regular_bytes = 0u64;
    for path in paths {
        let meta = std::fs::metadata(path)?;
        if meta.is_file() {
            let len = meta.len();
            total_regular_bytes = total_regular_bytes.saturating_add(len);
            file_sizes.push((path.clone(), Some(len)));
        } else {
            file_sizes.push((path.clone(), None));
        }
    }

    let mut chunks = Vec::new();
    for (path, size_opt) in file_sizes {
        let Some(len) = size_opt else {
            chunks.push(TsvChunk {
                path,
                start: 0,
                end: u64::MAX,
            });
            continue;
        };
        if len == 0 {
            continue;
        }
        let max_by_size = (len / min_bytes) as usize;
        let proportional = if total_regular_bytes > 0 {
            ((len as u128 * total_chunks as u128) / total_regular_bytes as u128).max(1) as usize
        } else {
            1
        };
        let n_parts = proportional.min(max_by_size).max(1);
        if n_parts <= 1 {
            chunks.push(TsvChunk {
                path,
                start: 0,
                end: len,
            });
            continue;
        }
        let mut file = File::open(&path)?;
        let mut boundaries = Vec::with_capacity(n_parts + 1);
        boundaries.push(0u64);
        for i in 1..n_parts {
            let approx = (len as u128 * i as u128 / n_parts as u128) as u64;
            let next_start = find_next_line_start(&mut file, approx, len)?;
            if next_start > *boundaries.last().unwrap() && next_start < len {
                boundaries.push(next_start);
            }
        }
        boundaries.push(len);
        for pair in boundaries.windows(2) {
            if pair[0] < pair[1] {
                chunks.push(TsvChunk {
                    path: path.clone(),
                    start: pair[0],
                    end: pair[1],
                });
            }
        }
    }
    Ok(chunks)
}

fn find_next_line_start(file: &mut File, offset: u64, file_len: u64) -> io::Result<u64> {
    if offset >= file_len {
        return Ok(file_len);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut buf = [0u8; 64 * 1024];
    let mut pos = offset;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(file_len);
        }
        if let Some(rel) = buf[..n].iter().position(|&b| b == b'\n') {
            return Ok((pos + rel as u64 + 1).min(file_len));
        }
        pos += n as u64;
        if pos >= file_len {
            return Ok(file_len);
        }
    }
}

/// Stream every non-empty TSV line whose starting byte lies in `[chunk.start, chunk.end)`.
pub fn for_each_tsv_line<F>(chunk: &TsvChunk, mut on_line: F) -> io::Result<()>
where
    F: FnMut(&str) -> io::Result<()>,
{
    let mut file = File::open(&chunk.path)?;
    if chunk.start > 0 {
        file.seek(SeekFrom::Start(chunk.start))?;
    }
    let mut reader = BufReader::with_capacity(512 * 1024, file);
    let mut line = String::with_capacity(256);
    let mut pos = chunk.start;
    while pos < chunk.end {
        line.clear();
        let read_bytes = reader.read_line(&mut line)?;
        if read_bytes == 0 {
            break;
        }
        pos = pos.saturating_add(read_bytes as u64);
        if line.ends_with('\n') {
            line.pop();
        }
        if line.ends_with('\r') {
            line.pop();
        }
        if !line.is_empty() {
            on_line(&line)?;
        }
    }
    Ok(())
}

/// Shared pool of `K` per-shard files protected by fine-grained per-shard mutexes.
pub struct ShardFilePool {
    writers: Vec<Mutex<BufWriter<File>>>,
}

impl ShardFilePool {
    pub fn create(paths: &[PathBuf]) -> io::Result<Self> {
        let mut writers = Vec::with_capacity(paths.len());
        for path in paths {
            let file = File::create(path)?;
            writers.push(Mutex::new(BufWriter::with_capacity(128 * 1024, file)));
        }
        Ok(Self { writers })
    }

    pub fn write_shard(&self, shard: usize, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let mut guard = self.writers[shard].lock().unwrap();
        guard.write_all(data)
    }

    pub fn flush_all(self) -> io::Result<()> {
        for writer in self.writers {
            writer.into_inner().unwrap().flush()?;
        }
        Ok(())
    }
}

/// Thread-local per-shard byte buffers that batch writes before taking shard locks.
pub struct LocalShardBuffers {
    buffers: Vec<Vec<u8>>,
    flush_threshold: usize,
}

impl LocalShardBuffers {
    pub fn new(shards: usize, flush_threshold: usize) -> Self {
        Self {
            buffers: (0..shards)
                .map(|_| Vec::with_capacity(flush_threshold.min(64 * 1024)))
                .collect(),
            flush_threshold: flush_threshold.max(4096),
        }
    }

    #[inline]
    pub fn buffer_mut(&mut self, shard: usize) -> &mut Vec<u8> {
        &mut self.buffers[shard]
    }

    #[inline]
    pub fn maybe_flush(&mut self, shard: usize, pool: &ShardFilePool) -> io::Result<()> {
        if self.buffers[shard].len() >= self.flush_threshold {
            pool.write_shard(shard, &self.buffers[shard])?;
            self.buffers[shard].clear();
        }
        Ok(())
    }

    pub fn flush_all(mut self, pool: &ShardFilePool) -> io::Result<()> {
        for (shard, buf) in self.buffers.iter_mut().enumerate() {
            if !buf.is_empty() {
                pool.write_shard(shard, buf)?;
                buf.clear();
            }
        }
        Ok(())
    }
}

/// Thread-local cache over one shared `CompatSigInterner` namespace.
pub struct LocalCompatSigCache<'a> {
    shared: &'a RwLock<CompatSigInterner>,
    local: HashMap<String, u32>,
}

impl<'a> LocalCompatSigCache<'a> {
    pub fn new(shared: &'a RwLock<CompatSigInterner>) -> Self {
        Self {
            shared,
            local: HashMap::with_capacity(4096),
        }
    }

    #[inline]
    pub fn intern(&mut self, sig: &str) -> u32 {
        if sig.is_empty() {
            return 0;
        }
        if let Some(&id) = self.local.get(sig) {
            return id;
        }
        if let Some(id) = self.shared.read().unwrap().lookup_id(sig) {
            if self.local.len() < 262_144 {
                self.local.insert(sig.to_owned(), id);
            }
            return id;
        }
        let id = self.shared.write().unwrap().intern(sig);
        if self.local.len() < 262_144 {
            self.local.insert(sig.to_owned(), id);
        }
        id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_tsv_chunks_preserves_every_line_across_boundaries_and_missing_eof_newline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sample.tsv");
        let mut expected = Vec::new();
        let mut body = String::new();
        for idx in 0..200 {
            let line = format!("row_{idx:04}\tvalue_{}", "x".repeat((idx % 17) + 1));
            expected.push(line.clone());
            body.push_str(&line);
            if idx + 1 < 200 {
                body.push('\n');
            }
        }
        std::fs::write(&path, body.as_bytes()).expect("write");

        for target in [1, 2, 4, 8, 32] {
            let chunks = plan_tsv_chunks(std::slice::from_ref(&path), target, 64).expect("plan");
            let mut observed = Vec::new();
            for chunk in &chunks {
                for_each_tsv_line(chunk, |line| {
                    observed.push(line.to_owned());
                    Ok(())
                })
                .expect("read");
            }
            assert_eq!(observed, expected, "mismatch for target={target}");
        }
    }

    #[test]
    fn plan_tsv_chunks_handles_empty_and_multi_file_inputs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let empty = dir.path().join("empty.tsv");
        let part1 = dir.path().join("p1.tsv");
        let part2 = dir.path().join("p2.tsv");
        std::fs::write(&empty, b"").expect("empty");
        std::fs::write(&part1, b"a\tb\r\nc\td\n").expect("p1");
        std::fs::write(&part2, b"\ne\tf").expect("p2");

        let chunks = plan_tsv_chunks(&[empty, part1, part2], 8, 4).expect("plan");
        let mut observed = Vec::new();
        for chunk in &chunks {
            for_each_tsv_line(chunk, |line| {
                observed.push(line.to_owned());
                Ok(())
            })
            .expect("read");
        }
        assert_eq!(observed, vec!["a\tb", "c\td", "e\tf"]);
    }
}
