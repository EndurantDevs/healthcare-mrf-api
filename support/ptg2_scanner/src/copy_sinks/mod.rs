use crate::compact_model::DEFAULT_V3_SERVING_RUN_PARTITIONS;
use crate::compact_model::DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES;
use crate::compact_scan::CopyFileEvent;
use crate::v3_finalizer::sha256_hex;
use ptg2_scanner::copy_format::emit_compact_copy_row;
use ptg2_scanner::copy_format::CompactCopyRow;
use ptg2_scanner::manifest::GlobalId128;
#[cfg(test)]
use ptg2_scanner::output::emit_json_record;
use ptg2_scanner::v3_runs::NaturalLeanCodeFields;
use ptg2_scanner::v3_runs::PreparedNaturalLeanCode;
use ptg2_scanner::v3_runs::ServingRunPartitionWriter;
use ptg2_scanner::v3_runs::ServingRunRecord;
use ptg2_scanner::v3_runs::COVERAGE_SCOPE_ID_BYTES;
use ptg2_scanner::v3_runs::SERVING_RUN_FORMAT;
use ptg2_scanner::v3_runs::SERVING_RUN_FORMAT_VERSION;
#[cfg(test)]
use serde_json::json;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::time::Instant;

mod dictionary_prices;
mod dictionary_providers;

pub(crate) struct TimedFileWriter {
    pub(crate) file: File,
    pub(crate) write_micros: u128,
}

impl TimedFileWriter {
    pub(crate) fn new(file: File) -> Self {
        Self {
            file,
            write_micros: 0,
        }
    }
}

impl Write for TimedFileWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let started_at = Instant::now();
        let result = self.file.write(buffer);
        self.write_micros = self
            .write_micros
            .saturating_add(started_at.elapsed().as_micros());
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        let started_at = Instant::now();
        let result = self.file.flush();
        self.write_micros = self
            .write_micros
            .saturating_add(started_at.elapsed().as_micros());
        result
    }
}

pub(crate) struct CompactCopySink {
    pub(crate) base_path: Option<String>,
    pub(crate) record_kind: String,
    pub(crate) writer: Option<BufWriter<TimedFileWriter>>,
    pub(crate) chunk_index: u64,
    pub(crate) row_count: u64,
    pub(crate) rotate_bytes: u64,
    pub(crate) completed_write_micros: u128,
}

impl CompactCopySink {
    pub(crate) fn new_file(base_path: String, rotate_bytes: u64) -> io::Result<Self> {
        Ok(Self {
            writer: Some(Self::open_writer(&base_path)?),
            base_path: Some(base_path),
            record_kind: "compact_copy_file".to_string(),
            chunk_index: 0,
            row_count: 0,
            rotate_bytes,
            completed_write_micros: 0,
        })
    }

    pub(crate) fn new_named_file(
        base_path: String,
        rotate_bytes: u64,
        record_kind: &str,
    ) -> io::Result<Self> {
        Ok(Self {
            writer: Some(Self::open_writer(&base_path)?),
            base_path: Some(base_path),
            record_kind: record_kind.to_string(),
            chunk_index: 0,
            row_count: 0,
            rotate_bytes,
            completed_write_micros: 0,
        })
    }

    pub(crate) fn open_writer(path: &str) -> io::Result<BufWriter<TimedFileWriter>> {
        Ok(BufWriter::new(TimedFileWriter::new(
            OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(path)?,
        )))
    }

    pub(crate) fn write_micros(&self) -> u128 {
        self.completed_write_micros.saturating_add(
            self.writer
                .as_ref()
                .map_or(0, |writer| writer.get_ref().write_micros),
        )
    }

    pub(crate) fn write_row(&mut self, row: &CompactCopyRow<'_>) -> io::Result<()> {
        let writer = self.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        emit_compact_copy_row(writer, row)?;
        self.row_count += 1;
        Ok(())
    }

    pub(crate) fn maybe_rotate_silent(&mut self) -> io::Result<Option<CopyFileEvent>> {
        if self.rotate_bytes == 0 {
            return Ok(None);
        }
        let writer = self.writer.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        if bytes < self.rotate_bytes {
            return Ok(None);
        }
        let base_path = self.base_path.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "compact copy path is not configured",
            )
        })?;
        let ready_path = format!("{}.part{:06}.ready", base_path, self.chunk_index);
        self.chunk_index += 1;
        self.completed_write_micros = self
            .completed_write_micros
            .saturating_add(writer.get_ref().write_micros);
        let old_writer = self.writer.take();
        drop(old_writer);
        std::fs::rename(base_path, &ready_path)?;
        self.writer = Some(Self::open_writer(base_path)?);
        let event = CopyFileEvent {
            record_kind: self.record_kind.clone(),
            path: ready_path,
            bytes,
            row_count: self.row_count,
            final_file: false,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        };
        self.row_count = 0;
        Ok(Some(event))
    }

    #[cfg(test)]
    pub(crate) fn finish<W: Write>(mut self, stdout: &mut W) -> io::Result<()> {
        let mut writer = self.writer.take().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        drop(writer);
        if bytes > 0 {
            emit_json_record(
                stdout,
                &self.record_kind,
                &json!({
                    "path": self.base_path.unwrap_or_default(),
                    "bytes": bytes,
                    "row_count": self.row_count,
                    "final": true,
                }),
            )?;
            stdout.flush()?;
        }
        Ok(())
    }

    pub(crate) fn finish_silent(mut self) -> io::Result<Option<CopyFileEvent>> {
        let mut writer = self.writer.take().ok_or_else(|| {
            io::Error::new(io::ErrorKind::BrokenPipe, "compact copy writer is closed")
        })?;
        writer.flush()?;
        let bytes = writer.get_ref().file.metadata()?.len();
        drop(writer);
        if bytes == 0 {
            return Ok(None);
        }
        Ok(Some(CopyFileEvent {
            record_kind: self.record_kind,
            path: self.base_path.unwrap_or_default(),
            bytes,
            row_count: self.row_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        }))
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ServingRunMetrics {
    pub(crate) file_count: u64,
    pub(crate) row_count: u64,
    pub(crate) bytes: u64,
    pub(crate) code_dictionary_file_count: u64,
    pub(crate) code_dictionary_row_count: u64,
    pub(crate) code_dictionary_bytes: u64,
}

impl ServingRunMetrics {
    pub(crate) fn record(&mut self, event: &CopyFileEvent) {
        if event.record_kind != "v3_serving_run_partition_file" {
            return;
        }
        self.file_count = self.file_count.saturating_add(1);
        self.row_count = self.row_count.saturating_add(event.row_count);
        self.bytes = self.bytes.saturating_add(event.bytes);
    }

    pub(crate) fn record_code_dictionary(&mut self, event: &CopyFileEvent) {
        if event.record_kind != "v3_serving_code_dictionary_file" {
            return;
        }
        self.code_dictionary_file_count = self.code_dictionary_file_count.saturating_add(1);
        self.code_dictionary_row_count = self
            .code_dictionary_row_count
            .saturating_add(event.row_count);
        self.code_dictionary_bytes = self.code_dictionary_bytes.saturating_add(event.bytes);
    }
}

pub(crate) struct V3ServingRunSink {
    pub(crate) writer: ServingRunPartitionWriter,
    pub(crate) coverage_scope_id: [u8; COVERAGE_SCOPE_ID_BYTES],
}

#[derive(Clone, Copy)]
pub(crate) struct V3ServingCodeFields<'a> {
    pub(crate) reported_code_system: Option<&'a str>,
    pub(crate) reported_code: Option<&'a str>,
    pub(crate) negotiation_arrangement: Option<&'a str>,
    pub(crate) billing_code_type_version: Option<&'a str>,
    pub(crate) procedure_name: Option<&'a str>,
    pub(crate) procedure_description: Option<&'a str>,
}

impl V3ServingRunSink {
    pub(crate) fn new(
        directory: &str,
        writer_token: &str,
        coverage_scope_id: [u8; COVERAGE_SCOPE_ID_BYTES],
    ) -> io::Result<Self> {
        let partition_count = DEFAULT_V3_SERVING_RUN_PARTITIONS;
        let buffer_bytes = DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES;
        let writer = ServingRunPartitionWriter::with_buffer_capacity(
            directory,
            partition_count,
            writer_token,
            buffer_bytes,
        )?;
        Ok(Self {
            writer,
            coverage_scope_id,
        })
    }

    pub(crate) fn prepare_code(
        &mut self,
        code: V3ServingCodeFields<'_>,
    ) -> io::Result<PreparedNaturalLeanCode> {
        self.writer
            .register_natural_lean_code(NaturalLeanCodeFields {
                coverage_scope_id: &self.coverage_scope_id,
                reported_code_system: code.reported_code_system,
                reported_code: code.reported_code,
                negotiation_arrangement: code.negotiation_arrangement,
                billing_code_type_version: code.billing_code_type_version,
                name: code.procedure_name,
                description: code.procedure_description,
            })
    }

    pub(crate) fn write_record(
        &mut self,
        code: PreparedNaturalLeanCode,
        provider_set_id: GlobalId128,
        provider_count: i64,
        price_set_id: GlobalId128,
    ) -> io::Result<()> {
        let provider_count = u32::try_from(provider_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("provider_count is outside the v3 u32 range: {provider_count}"),
            )
        })?;
        let record = ServingRunRecord {
            code_id: code.code_id(),
            provider_set_id: provider_set_id.0,
            price_set_id: price_set_id.0,
            provider_count,
        };
        self.writer
            .write_prepared_natural_lean_record(&record, code)?;
        Ok(())
    }

    pub(crate) fn write_micros(&self) -> u128 {
        0
    }

    pub(crate) fn maybe_rotate_silent(&mut self) -> io::Result<Vec<CopyFileEvent>> {
        Ok(Vec::new())
    }

    pub(crate) fn finish_silent(self) -> io::Result<(Vec<CopyFileEvent>, ServingRunMetrics)> {
        serving_run_partition_events(self.writer)
    }
}

fn serving_run_partition_events(
    writer: ServingRunPartitionWriter,
) -> io::Result<(Vec<CopyFileEvent>, ServingRunMetrics)> {
    let mut metrics = ServingRunMetrics::default();
    let output = writer.finish()?;
    let mut events = output
        .partition_files
        .into_iter()
        .map(|file| {
            let event = CopyFileEvent {
                record_kind: "v3_serving_run_partition_file".to_string(),
                path: file.path.display().to_string(),
                bytes: file.bytes,
                row_count: file.record_count,
                final_file: true,
                partition: Some(file.partition_index),
                partition_count: Some(file.partition_count),
                format: Some(SERVING_RUN_FORMAT.to_string()),
                version: Some(SERVING_RUN_FORMAT_VERSION),
                sha256: Some(sha256_hex(&file.sha256)),
            };
            metrics.record(&event);
            event
        })
        .collect::<Vec<_>>();
    if let Some(file) = output.code_dictionary_file {
        let event = CopyFileEvent {
            record_kind: "v3_serving_code_dictionary_file".to_string(),
            path: file.path.display().to_string(),
            bytes: file.bytes,
            row_count: file.record_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: Some(ptg2_scanner::v3_runs::CODE_DICTIONARY_FORMAT.to_string()),
            version: Some(ptg2_scanner::v3_runs::CODE_DICTIONARY_FORMAT_VERSION),
            sha256: Some(sha256_hex(&file.sha256)),
        };
        metrics.record_code_dictionary(&event);
        events.push(event);
    }
    Ok((events, metrics))
}

pub(crate) struct DictionaryCopySinks {
    pub(crate) manifest_price_atom: Option<CompactCopySink>,
    pub(crate) manifest_price_set_atom: Option<CompactCopySink>,
    pub(crate) manifest_price_set_summary: Option<CompactCopySink>,
    pub(crate) manifest_provider_group_member: Option<CompactCopySink>,
    pub(crate) manifest_code_count: Option<CompactCopySink>,
    pub(crate) manifest_provider_set_dictionary: Option<CompactCopySink>,
    pub(crate) procedure: Option<CompactCopySink>,
    pub(crate) price_code_set: Option<CompactCopySink>,
    pub(crate) price_atom: Option<CompactCopySink>,
    pub(crate) price_set_entry: Option<CompactCopySink>,
    pub(crate) provider_set: Option<CompactCopySink>,
    pub(crate) provider_set_component: Option<CompactCopySink>,
    pub(crate) provider_set_entry: Option<CompactCopySink>,
    pub(crate) provider_entry_component: Option<CompactCopySink>,
    pub(crate) provider_group_member: Option<CompactCopySink>,
}
