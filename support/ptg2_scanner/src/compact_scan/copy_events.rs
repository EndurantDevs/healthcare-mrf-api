use super::InNetworkEnqueueIo;
use super::RawChunkStats;
use super::RawRateChunk;
use super::WorkerJob;
use crate::copy_paths::configured_output_paths;
use crate::copy_paths::normalized_absolute_lexical_path;
use crate::copy_paths::normalized_absolute_lexical_path_value;
use crate::copy_paths::worker_owned_output_paths;
use crate::copy_paths::CopyPathConfig;
use crossbeam_channel::Receiver;
use crossbeam_channel::RecvTimeoutError;
use crossbeam_channel::Sender;
use crossbeam_channel::TrySendError;
use ptg2_scanner::output::emit_json_record;
use serde_json::json;
use serde_json::Map;
use serde_json::Value;
use std::any::Any;
use std::collections::HashSet;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

pub(crate) struct CopyFileEvent {
    pub(crate) record_kind: String,
    pub(crate) path: String,
    pub(crate) bytes: u64,
    pub(crate) row_count: u64,
    pub(crate) final_file: bool,
    pub(crate) partition: Option<usize>,
    pub(crate) partition_count: Option<usize>,
    pub(crate) format: Option<String>,
    pub(crate) version: Option<u32>,
    pub(crate) sha256: Option<String>,
}

pub(crate) fn emit_copy_file_event<W: Write>(
    writer: &mut W,
    event: &CopyFileEvent,
) -> io::Result<()> {
    let mut payload = Map::new();
    payload.insert("path".to_string(), json!(event.path));
    payload.insert("bytes".to_string(), json!(event.bytes));
    payload.insert("row_count".to_string(), json!(event.row_count));
    payload.insert("final".to_string(), json!(event.final_file));
    if let Some(partition) = event.partition {
        payload.insert("partition".to_string(), json!(partition));
    }
    if let Some(partition_count) = event.partition_count {
        payload.insert("partition_count".to_string(), json!(partition_count));
    }
    if let Some(format) = event.format.as_ref() {
        payload.insert("format".to_string(), json!(format));
    }
    if let Some(version) = event.version {
        payload.insert("version".to_string(), json!(version));
    }
    if let Some(sha256) = event.sha256.as_ref() {
        payload.insert("sha256".to_string(), json!(sha256));
    }
    emit_json_record(writer, &event.record_kind, &Value::Object(payload))
}

pub(crate) struct CopyFileEventGate {
    pub(crate) deferred: Option<Vec<CopyFileEvent>>,
    pub(crate) baseline_paths: HashSet<PathBuf>,
    pub(crate) cleanup_paths: HashSet<PathBuf>,
}

impl CopyFileEventGate {
    pub(crate) fn passthrough() -> Self {
        Self {
            deferred: None,
            baseline_paths: HashSet::new(),
            cleanup_paths: HashSet::new(),
        }
    }

    pub(crate) fn deferred_for_scan(
        paths: &CopyPathConfig,
        worker_count: usize,
        provider_ref_worker_count: usize,
    ) -> io::Result<Self> {
        let configured_paths = configured_output_paths(paths)?;
        let mut parent_directories = configured_paths
            .iter()
            .filter_map(|(_name, path)| path.parent().map(Path::to_path_buf))
            .collect::<HashSet<_>>();
        if let Some(directory) = paths.v3_serving_run_directory.as_deref() {
            parent_directories.insert(normalized_absolute_lexical_path(directory)?);
        }
        let mut baseline_paths = HashSet::new();
        for directory in parent_directories {
            match std::fs::read_dir(directory) {
                Ok(entries) => {
                    for entry in entries.filter_map(Result::ok) {
                        baseline_paths
                            .insert(normalized_absolute_lexical_path_value(&entry.path())?);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }

        let mut task_paths = configured_paths
            .into_iter()
            .map(|(_name, path)| path)
            .collect::<Vec<_>>();
        for worker_id in 0..worker_count.max(1) {
            task_paths.extend(
                worker_owned_output_paths(&paths.for_worker(worker_id))?
                    .into_iter()
                    .map(|(_name, path)| path),
            );
        }
        let provider_paths = paths.for_provider_refs();
        for worker_id in 0..provider_ref_worker_count.max(1) {
            task_paths.extend(
                worker_owned_output_paths(&provider_paths.for_worker(worker_id))?
                    .into_iter()
                    .map(|(_name, path)| path),
            );
        }
        let cleanup_paths = task_paths
            .into_iter()
            .filter(|path| !baseline_paths.contains(path))
            .collect();
        Ok(Self {
            deferred: Some(Vec::new()),
            baseline_paths,
            cleanup_paths,
        })
    }

    pub(crate) fn publish<W: Write>(
        &mut self,
        writer: &mut W,
        event: CopyFileEvent,
    ) -> io::Result<bool> {
        if let Some(events) = self.deferred.as_mut() {
            let path = normalized_absolute_lexical_path(&event.path)?;
            if !self.baseline_paths.contains(&path) {
                self.cleanup_paths.insert(path);
            }
            events.push(event);
            return Ok(false);
        }
        emit_copy_file_event(writer, &event)?;
        Ok(true)
    }

    pub(crate) fn release<W: Write>(&mut self, writer: &mut W) -> io::Result<()> {
        let Some(events) = self.deferred.as_mut() else {
            return Ok(());
        };
        for event in std::mem::take(events) {
            emit_copy_file_event(writer, &event)?;
        }
        writer.flush()?;
        self.deferred = None;
        self.cleanup_paths.clear();
        Ok(())
    }
}

impl Drop for CopyFileEventGate {
    fn drop(&mut self) {
        if self.deferred.is_none() {
            return;
        }
        for path in self.cleanup_paths.drain() {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) fn drain_copy_file_events<W: Write>(
    event_rx: &Receiver<CopyFileEvent>,
    writer: &mut W,
    gate: &mut CopyFileEventGate,
) -> io::Result<()> {
    let mut emitted = false;
    for event in event_rx.try_iter() {
        emitted |= gate.publish(writer, event)?;
    }
    if emitted {
        writer.flush()?;
    }
    Ok(())
}

pub(crate) fn drain_copy_file_events_until_workers_finish<W: Write, T>(
    event_rx: &Receiver<CopyFileEvent>,
    handles: &[(usize, thread::JoinHandle<T>)],
    writer: &mut W,
    gate: &mut CopyFileEventGate,
) -> io::Result<()> {
    let mut emitted = false;
    while handles
        .iter()
        .any(|(_worker_id, handle)| !handle.is_finished())
    {
        match event_rx.recv_timeout(Duration::from_millis(10)) {
            Ok(event) => {
                emitted |= gate.publish(writer, event)?;
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    for event in event_rx.try_iter() {
        emitted |= gate.publish(writer, event)?;
    }
    if emitted {
        writer.flush()?;
    }
    Ok(())
}

pub(crate) fn send_worker_job<W: Write>(
    io_state: &mut InNetworkEnqueueIo<'_, W>,
    mut job: WorkerJob,
) -> io::Result<()> {
    let mut blocked_since: Option<Instant> = None;
    let queued_bytes = job.raw_byte_len();
    loop {
        if io_state
            .cancelled
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "parallel range production cancelled",
            ));
        }
        let depth_before_send = io_state.tx.len();
        io_state
            .raw_chunk_stats
            .queue_bytes
            .begin_send(queued_bytes);
        match io_state.tx.try_send(job) {
            Ok(()) => {
                io_state.raw_chunk_stats.record_queue_depth(
                    depth_before_send
                        .saturating_add(1)
                        .min(io_state.tx.capacity().unwrap_or(usize::MAX)),
                );
                if let Some(started_at) = blocked_since.take() {
                    *io_state.producer_blocked_micros = io_state
                        .producer_blocked_micros
                        .saturating_add(started_at.elapsed().as_micros());
                }
                return Ok(());
            }
            Err(TrySendError::Full(returned_job)) => {
                io_state
                    .raw_chunk_stats
                    .queue_bytes
                    .finish_receive(queued_bytes);
                if blocked_since.is_none() {
                    blocked_since = Some(Instant::now());
                    io_state.raw_chunk_stats.record_queue_blocked();
                }
                io_state
                    .raw_chunk_stats
                    .record_queue_depth(io_state.tx.capacity().unwrap_or(depth_before_send));
                job = returned_job;
                drain_copy_file_events(
                    io_state.event_rx,
                    io_state.writer,
                    io_state.copy_file_event_gate,
                )?;
                thread::yield_now();
            }
            Err(TrySendError::Disconnected(returned_job)) => {
                io_state
                    .raw_chunk_stats
                    .queue_bytes
                    .finish_receive(queued_bytes);
                if let Some(flag) = io_state.cancelled {
                    flag.store(true, Ordering::Release);
                }
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    format!(
                        "compact worker queue closed while sending {}",
                        returned_job.name()
                    ),
                ));
            }
        }
    }
}

pub(crate) fn send_provider_ref_batch<W: Write>(
    tx: &Sender<RawRateChunk>,
    event_rx: &Receiver<CopyFileEvent>,
    writer: &mut W,
    producer_blocked_micros: &mut u128,
    raw_chunk_stats: &mut RawChunkStats,
    gate: &mut CopyFileEventGate,
    mut batch: RawRateChunk,
) -> io::Result<()> {
    let mut blocked_since: Option<Instant> = None;
    let queued_bytes = batch.byte_len();
    loop {
        let depth_before_send = tx.len();
        raw_chunk_stats.queue_bytes.begin_send(queued_bytes);
        match tx.try_send(batch) {
            Ok(()) => {
                raw_chunk_stats.record_queue_depth(
                    depth_before_send
                        .saturating_add(1)
                        .min(tx.capacity().unwrap_or(usize::MAX)),
                );
                if let Some(started_at) = blocked_since.take() {
                    *producer_blocked_micros =
                        producer_blocked_micros.saturating_add(started_at.elapsed().as_micros());
                }
                return Ok(());
            }
            Err(TrySendError::Full(returned_batch)) => {
                raw_chunk_stats.queue_bytes.finish_receive(queued_bytes);
                if blocked_since.is_none() {
                    blocked_since = Some(Instant::now());
                    raw_chunk_stats.record_queue_blocked();
                }
                raw_chunk_stats.record_queue_depth(tx.capacity().unwrap_or(depth_before_send));
                batch = returned_batch;
                drain_copy_file_events(event_rx, writer, gate)?;
                thread::yield_now();
            }
            Err(TrySendError::Disconnected(_returned_batch)) => {
                raw_chunk_stats.queue_bytes.finish_receive(queued_bytes);
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "provider-reference worker queue closed while sending raw batch",
                ));
            }
        }
    }
}

pub(crate) fn panic_payload_message(payload: &(dyn Any + Send + 'static)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        return (*message).to_string();
    }
    if let Some(message) = payload.downcast_ref::<String>() {
        return message.clone();
    }
    "non-string panic payload".to_string()
}

pub(crate) fn emit_worker_failure<W: Write>(
    writer: &mut W,
    worker_id: usize,
    failure_type: &str,
    message: &str,
) -> io::Result<()> {
    eprintln!(
        "PTG2_SCANNER_WORKER_FAILED\tworker_id={worker_id}\ttype={failure_type}\terror={message}"
    );
    emit_json_record(
        writer,
        "scanner_worker_error",
        &json!({
            "worker_id": worker_id,
            "type": failure_type,
            "error": message,
        }),
    )?;
    writer.flush()
}

pub(crate) fn log_worker_failure(worker_id: usize, failure_type: &str, message: &str) {
    eprintln!(
        "PTG2_SCANNER_WORKER_FAILED\tworker_id={worker_id}\ttype={failure_type}\terror={message}"
    );
}
