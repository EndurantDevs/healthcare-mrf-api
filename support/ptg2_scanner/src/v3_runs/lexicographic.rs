use super::scratch::{
    create_unique_file, usable_parent, BoundedRunAccumulator, MultiFileSortStats, TemporaryFiles,
    TemporaryRunMerger, DEFAULT_SORT_BUFFER_BYTES, DEFAULT_SORT_MERGE_FAN_IN,
};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

pub fn external_sort_lexicographic_records(
    input_paths: &[PathBuf],
    output_path: impl AsRef<Path>,
    temporary_directory: impl AsRef<Path>,
    record_bytes: usize,
    in_memory_record_limit: usize,
    dedupe: bool,
) -> io::Result<MultiFileSortStats> {
    if record_bytes == 0 || in_memory_record_limit == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "lexicographic external sort requires positive record and memory limits",
        ));
    }
    let temporary_directory = temporary_directory.as_ref();
    fs::create_dir_all(temporary_directory)?;
    let mut temporary_files = TemporaryFiles::default();
    let mut records: Vec<Vec<u8>> = Vec::with_capacity(in_memory_record_limit.min(8192));
    let mut runs = BoundedRunAccumulator::new(DEFAULT_SORT_MERGE_FAN_IN);
    let mut merger = LexicographicRunMerger {
        temporary_directory,
        temporary_files: &mut temporary_files,
        record_bytes,
        dedupe,
        duplicate_records: 0,
        spill_bytes: 0,
    };
    let mut input_records = 0u64;
    let mut input_bytes = 0u64;
    for input_path in input_paths {
        let bytes = input_path.metadata()?.len();
        if bytes % record_bytes as u64 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "lexicographic input {} is not aligned to {record_bytes} bytes",
                    input_path.display()
                ),
            ));
        }
        input_bytes = input_bytes.saturating_add(bytes);
        let mut reader = BufReader::new(File::open(input_path)?);
        while let Some(record) = read_dynamic_fixed_record(&mut reader, record_bytes)? {
            input_records = input_records.saturating_add(1);
            records.push(record);
            if records.len() == in_memory_record_limit {
                let path = spill_lexicographic_run(
                    &mut records,
                    temporary_directory,
                    merger.temporary_files,
                    dedupe,
                )?;
                merger.record_initial_spill(&path)?;
                runs.push_initial(path, &mut merger)?;
            }
        }
    }
    if !records.is_empty() {
        let path = spill_lexicographic_run(
            &mut records,
            temporary_directory,
            merger.temporary_files,
            dedupe,
        )?;
        merger.record_initial_spill(&path)?;
        runs.push_initial(path, &mut merger)?;
    }
    let initial_chunk_count = runs.initial_run_count();
    let run_paths = runs.finish(&mut merger)?;
    let intermediate_duplicates = merger.duplicate_records;
    let spill_bytes = merger.spill_bytes;
    let output_path = output_path.as_ref();
    fs::create_dir_all(usable_parent(output_path))?;
    let (staged_path, staged_file) = create_unique_file(usable_parent(output_path), "lex-output")?;
    temporary_files.track(staged_path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, staged_file);
    let (unique_records, final_duplicates) =
        merge_lexicographic_runs(&run_paths, &mut writer, record_bytes, dedupe)?;
    let duplicate_records = intermediate_duplicates.saturating_add(final_duplicates);
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    temporary_files.remove_all(&run_paths)?;
    if unique_records.saturating_add(duplicate_records) != input_records {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "lexicographic external sort count mismatch",
        ));
    }
    let output_bytes = unique_records
        .checked_mul(record_bytes as u64)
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

fn read_dynamic_fixed_record<R: Read>(
    reader: &mut R,
    record_bytes: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut record = vec![0u8; record_bytes];
    let mut offset = 0usize;
    while offset < record_bytes {
        match reader.read(&mut record[offset..]) {
            Ok(0) if offset == 0 => return Ok(None),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "lexicographic input ended with a partial record",
                ));
            }
            Ok(read_bytes) => offset += read_bytes,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(Some(record))
}

fn spill_lexicographic_run(
    records: &mut Vec<Vec<u8>>,
    temporary_directory: &Path,
    temporary_files: &mut TemporaryFiles,
    _dedupe: bool,
) -> io::Result<PathBuf> {
    records.sort_unstable();
    let (path, file) = create_unique_file(temporary_directory, "lex-run")?;
    temporary_files.track(path.clone());
    let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
    for record in records.iter() {
        writer.write_all(record)?;
    }
    writer.flush()?;
    records.clear();
    Ok(path)
}

fn merge_lexicographic_runs<W: Write>(
    run_paths: &[PathBuf],
    writer: &mut W,
    record_bytes: usize,
    dedupe: bool,
) -> io::Result<(u64, u64)> {
    let mut readers = run_paths
        .iter()
        .map(|path| File::open(path).map(BufReader::new))
        .collect::<io::Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::with_capacity(readers.len());
    for (reader_index, reader) in readers.iter_mut().enumerate() {
        if let Some(record) = read_dynamic_fixed_record(reader, record_bytes)? {
            heap.push(Reverse((record, reader_index)));
        }
    }
    let mut previous: Option<Vec<u8>> = None;
    let mut output_records = 0u64;
    let mut duplicate_records = 0u64;
    while let Some(Reverse((record, reader_index))) = heap.pop() {
        if dedupe && previous.as_ref() == Some(&record) {
            duplicate_records = duplicate_records.saturating_add(1);
        } else {
            writer.write_all(&record)?;
            output_records = output_records.saturating_add(1);
            previous = Some(record);
        }
        if let Some(next_record) =
            read_dynamic_fixed_record(&mut readers[reader_index], record_bytes)?
        {
            heap.push(Reverse((next_record, reader_index)));
        }
    }
    Ok((output_records, duplicate_records))
}

struct LexicographicRunMerger<'a> {
    temporary_directory: &'a Path,
    temporary_files: &'a mut TemporaryFiles,
    record_bytes: usize,
    dedupe: bool,
    duplicate_records: u64,
    spill_bytes: u64,
}

impl LexicographicRunMerger<'_> {
    fn record_initial_spill(&mut self, path: &Path) -> io::Result<()> {
        self.spill_bytes = self.spill_bytes.saturating_add(path.metadata()?.len());
        Ok(())
    }
}

impl TemporaryRunMerger for LexicographicRunMerger<'_> {
    fn merge_runs(&mut self, run_paths: Vec<PathBuf>) -> io::Result<PathBuf> {
        let (path, file) = create_unique_file(self.temporary_directory, "lex-merge")?;
        self.temporary_files.track(path.clone());
        let mut writer = BufWriter::with_capacity(DEFAULT_SORT_BUFFER_BYTES, file);
        let (_output_records, group_duplicates) =
            merge_lexicographic_runs(&run_paths, &mut writer, self.record_bytes, self.dedupe)?;
        writer.flush()?;
        drop(writer);
        let output_bytes = path.metadata()?.len();
        self.temporary_files.remove_all(&run_paths)?;
        self.duplicate_records = self.duplicate_records.saturating_add(group_duplicates);
        self.spill_bytes = self.spill_bytes.saturating_add(output_bytes);
        Ok(path)
    }
}
