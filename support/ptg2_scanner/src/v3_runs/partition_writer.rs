use super::code_dictionary::{
    write_code_dictionary_record, CodeDictionaryFile, NaturalLeanCode, NaturalLeanCodeFields,
    PreparedNaturalLeanCode, CODE_DICTIONARY_FORMAT_VERSION, CODE_DICTIONARY_MAGIC,
};
use super::codec::{
    partition_for_record, validate_partition_count, ServingRunRecord, SERVING_RUN_FORMAT_VERSION,
};
use super::scratch::{next_temp_file_id, DEFAULT_PARTITION_BUFFER_BYTES};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PartitionFile {
    pub partition_index: usize,
    pub partition_count: usize,
    pub path: PathBuf,
    pub record_count: u64,
    pub bytes: u64,
    pub sha256: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServingRunOutput {
    pub partition_files: Vec<PartitionFile>,
    pub code_dictionary_file: Option<CodeDictionaryFile>,
}

struct PartitionSink {
    staged_path: PathBuf,
    ready_path: PathBuf,
    writer: BufWriter<File>,
    sha256: Sha256,
}

/// Buffered, lazily opened staged files for code-ID partitions.
pub struct ServingRunPartitionWriter {
    directory: PathBuf,
    writer_token: String,
    file_id: u64,
    buffer_capacity: usize,
    writers: Vec<Option<PartitionSink>>,
    counts: Vec<u64>,
    poisoned: bool,
    committed: bool,
    staged_cleanup_paths: Vec<PathBuf>,
    renamed_ready_paths: Vec<PathBuf>,
    pub(super) code_dictionary: BTreeMap<[u8; 16], NaturalLeanCode>,
}

impl ServingRunPartitionWriter {
    pub fn new(
        directory: impl AsRef<Path>,
        partition_count: usize,
        writer_token: impl AsRef<str>,
    ) -> io::Result<Self> {
        Self::with_buffer_capacity(
            directory,
            partition_count,
            writer_token,
            DEFAULT_PARTITION_BUFFER_BYTES,
        )
    }

    pub fn with_buffer_capacity(
        directory: impl AsRef<Path>,
        partition_count: usize,
        writer_token: impl AsRef<str>,
        buffer_capacity: usize,
    ) -> io::Result<Self> {
        validate_partition_count(partition_count)?;
        if buffer_capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "partition buffer capacity must be greater than zero",
            ));
        }

        let directory = directory.as_ref().to_path_buf();
        fs::create_dir_all(&directory)?;
        let writer_token = sanitize_writer_token(writer_token.as_ref())?;
        Ok(Self {
            directory,
            writer_token,
            file_id: next_temp_file_id(),
            buffer_capacity,
            writers: std::iter::repeat_with(|| None)
                .take(partition_count)
                .collect(),
            counts: vec![0; partition_count],
            poisoned: false,
            committed: false,
            staged_cleanup_paths: Vec::new(),
            renamed_ready_paths: Vec::new(),
            code_dictionary: BTreeMap::new(),
        })
    }

    pub fn partition_count(&self) -> usize {
        self.writers.len()
    }

    pub fn write_record(&mut self, record: &ServingRunRecord) -> io::Result<usize> {
        if self.poisoned {
            return Err(io::Error::other(
                "partition writer is unusable after an earlier write failure",
            ));
        }

        let partition_index = partition_for_record(record, self.partition_count())?;
        let next_count = self.counts[partition_index].checked_add(1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "partition record count overflow",
            )
        })?;
        let encoded = record.encode();
        let write_result = self.sink_for_partition(partition_index).and_then(|sink| {
            sink.writer.write_all(&encoded)?;
            sink.sha256.update(encoded);
            Ok(())
        });
        if let Err(error) = write_result {
            self.poisoned = true;
            return Err(error);
        }
        self.counts[partition_index] = next_count;
        Ok(partition_index)
    }

    pub fn write_natural_lean_record(
        &mut self,
        record: &ServingRunRecord,
        code_fields: NaturalLeanCodeFields<'_>,
    ) -> io::Result<usize> {
        let expected_code_id = code_fields.identity();
        if record.code_id != expected_code_id {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving run code identity does not match its natural-lean tuple",
            ));
        }
        let prepared = self.register_natural_lean_code_with_id(expected_code_id, code_fields)?;
        self.write_prepared_natural_lean_record(record, prepared)
    }

    pub fn register_natural_lean_code(
        &mut self,
        code_fields: NaturalLeanCodeFields<'_>,
    ) -> io::Result<PreparedNaturalLeanCode> {
        let code_id = code_fields.identity();
        self.register_natural_lean_code_with_id(code_id, code_fields)
    }

    pub fn write_prepared_natural_lean_record(
        &mut self,
        record: &ServingRunRecord,
        prepared: PreparedNaturalLeanCode,
    ) -> io::Result<usize> {
        if record.code_id != prepared.code_id() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "serving run code identity does not match its prepared natural-lean code",
            ));
        }
        self.write_record(record)
    }

    fn register_natural_lean_code_with_id(
        &mut self,
        code_id: [u8; 16],
        code_fields: NaturalLeanCodeFields<'_>,
    ) -> io::Result<PreparedNaturalLeanCode> {
        if let Some(existing) = self.code_dictionary.get(&code_id) {
            if !code_fields.matches(existing) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "serving run code identity collision has conflicting natural-lean tuples",
                ));
            }
        } else {
            self.code_dictionary
                .insert(code_id, code_fields.into_owned(code_id));
        }
        Ok(PreparedNaturalLeanCode::new(code_id))
    }

    pub fn finish(mut self) -> io::Result<ServingRunOutput> {
        if self.poisoned {
            return Err(io::Error::other(
                "partition writer had an earlier write failure",
            ));
        }

        for sink in self.writers.iter_mut().flatten() {
            sink.writer.flush()?;
            sink.writer.get_ref().sync_all()?;
        }

        let code_dictionary_sink = self.stage_code_dictionary()?;

        let partition_count = self.partition_count();
        let mut files = Vec::new();
        for (partition_index, sink) in self.writers.iter_mut().enumerate() {
            let Some(sink) = sink.take() else {
                continue;
            };
            let bytes = sink.writer.get_ref().metadata()?.len();
            drop(sink.writer);
            fs::rename(&sink.staged_path, &sink.ready_path)?;
            self.renamed_ready_paths.push(sink.ready_path.clone());
            files.push(PartitionFile {
                partition_index,
                partition_count,
                path: sink.ready_path,
                record_count: self.counts[partition_index],
                bytes,
                sha256: sink.sha256.finalize().into(),
            });
        }
        let code_dictionary_file = if let Some(sink) = code_dictionary_sink {
            let bytes = sink.writer.get_ref().metadata()?.len();
            drop(sink.writer);
            fs::rename(&sink.staged_path, &sink.ready_path)?;
            self.renamed_ready_paths.push(sink.ready_path.clone());
            Some(CodeDictionaryFile {
                path: sink.ready_path,
                record_count: self.code_dictionary.len() as u64,
                bytes,
                sha256: sink.sha256.finalize().into(),
            })
        } else {
            None
        };
        sync_directory(&self.directory)?;
        self.committed = true;
        Ok(ServingRunOutput {
            partition_files: files,
            code_dictionary_file,
        })
    }

    fn staged_path(&self, partition_index: usize) -> PathBuf {
        self.directory.join(format!(
            ".ptg2-v3-serving-{}-{}-{:016x}-partition-{partition_index:03}.partial",
            self.writer_token,
            std::process::id(),
            self.file_id,
        ))
    }

    pub(super) fn ready_path(&self, partition_index: usize) -> PathBuf {
        self.directory.join(format!(
            "ptg2-v3-serving-{}-{}-{:016x}-partition-{partition_index:03}.v{SERVING_RUN_FORMAT_VERSION}.ready",
            self.writer_token,
            std::process::id(),
            self.file_id,
        ))
    }

    fn code_dictionary_paths(&self) -> (PathBuf, PathBuf) {
        let stem = format!(
            "ptg2-v3-serving-{}-{}-{:016x}-codes.v{CODE_DICTIONARY_FORMAT_VERSION}",
            self.writer_token,
            std::process::id(),
            self.file_id,
        );
        (
            self.directory.join(format!(".{stem}.partial")),
            self.directory.join(format!("{stem}.ready")),
        )
    }

    fn stage_code_dictionary(&mut self) -> io::Result<Option<PartitionSink>> {
        if self.code_dictionary.is_empty() {
            return Ok(None);
        }
        let (staged_path, ready_path) = self.code_dictionary_paths();
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&staged_path)?;
        self.staged_cleanup_paths.push(staged_path.clone());
        let mut sink = PartitionSink {
            staged_path,
            ready_path,
            writer: BufWriter::with_capacity(self.buffer_capacity, file),
            sha256: Sha256::new(),
        };
        {
            let mut writer = Sha256Writer {
                writer: &mut sink.writer,
                sha256: &mut sink.sha256,
            };
            writer.write_all(CODE_DICTIONARY_MAGIC)?;
            writer.write_all(&CODE_DICTIONARY_FORMAT_VERSION.to_be_bytes())?;
            writer.write_all(&(self.code_dictionary.len() as u64).to_be_bytes())?;
            for code in self.code_dictionary.values() {
                write_code_dictionary_record(&mut writer, code)?;
            }
            writer.flush()?;
        }
        sink.writer.get_ref().sync_all()?;
        Ok(Some(sink))
    }

    fn sink_for_partition(&mut self, partition_index: usize) -> io::Result<&mut PartitionSink> {
        if self.writers[partition_index].is_none() {
            let staged_path = self.staged_path(partition_index);
            let ready_path = self.ready_path(partition_index);
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&staged_path)?;
            self.staged_cleanup_paths.push(staged_path.clone());
            self.writers[partition_index] = Some(PartitionSink {
                staged_path,
                ready_path,
                writer: BufWriter::with_capacity(self.buffer_capacity, file),
                sha256: Sha256::new(),
            });
        }
        self.writers[partition_index]
            .as_mut()
            .ok_or_else(|| io::Error::other("partition writer was not initialized"))
    }
}

struct Sha256Writer<'a, W> {
    writer: &'a mut W,
    sha256: &'a mut Sha256,
}

impl<W: Write> Write for Sha256Writer<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.writer.write(bytes)?;
        self.sha256.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl Drop for ServingRunPartitionWriter {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        self.writers.clear();
        for path in self.staged_cleanup_paths.iter().rev() {
            let _ = fs::remove_file(path);
        }
        for path in self.renamed_ready_paths.iter().rev() {
            let _ = fs::remove_file(path);
        }
    }
}

fn sanitize_writer_token(value: &str) -> io::Result<String> {
    let sanitized: String = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_') {
                character
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "partition writer token must not be empty",
        ));
    }
    Ok(sanitized)
}

fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}
