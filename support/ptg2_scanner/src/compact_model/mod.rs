use crate::manifest_sidecars::ManifestSidecarCollector;
use ptg2_scanner::config::READ_BUF_SIZE;
use std::cell::Cell;
use std::fmt::Display;
use std::io;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Instant;

mod provider_definitions;
mod provider_resolution;
mod rate_types;

pub(crate) use provider_definitions::*;
pub(crate) use provider_resolution::*;
pub(crate) use rate_types::*;

pub(crate) const DEFAULT_PROVIDER_REF_CHUNK_ITEMS: usize = 1024;
pub(crate) const DEFAULT_INDEXED_RANGE_PRODUCERS: usize = 4;
pub(crate) const MAX_INDEXED_RANGE_PRODUCERS: usize = 16;
pub(crate) const MAX_RETAINED_CAPTURE_BYTES: usize = READ_BUF_SIZE;
pub(crate) const DEFAULT_V3_SERVING_RUN_PARTITIONS: usize = 64;
pub(crate) const DEFAULT_V3_SERVING_RUN_PARTITION_BUFFER_BYTES: usize = 64 * 1024;
pub(crate) const DEFAULT_LOCAL_DEDUPE_ENTRIES: usize = 131_072;
pub(crate) const DEFAULT_MANIFEST_SIDECAR_WRITE_WORKERS: usize = 4;
pub(crate) const REQUIRED_SNAPSHOT_ARCH: &str = "postgres_binary_v3";
pub(crate) const REQUIRED_STORAGE_GENERATION: &str = "shared_blocks_v3";
pub(crate) const REQUIRED_COLD_LOOKUP_CONTRACT: &str = "ptg_v3_cold_v2";
pub(crate) const REQUIRED_SHARED_BLOCK_LAYOUT: &str = "dense_shared_blocks_v3";
pub(crate) const V3_SCRATCH_DURABILITY_CONTRACT: &str = "ptg2_v3_scratch_durability_v1";
pub(crate) const V3_COVERAGE_SCOPE_ID_ENV: &str = "HLTHPRT_PTG2_V3_COVERAGE_SCOPE_ID";
pub(crate) const V3_RAW_SOURCE_SHA256_ENV: &str = "HLTHPRT_PTG2_RAW_SOURCE_SHA256";
pub(crate) const INVALID_PRICE_EXCLUSION_ENV: &str = "HLTHPRT_PTG2_INVALID_PRICE_EXCLUSION_JSON";
pub(crate) const INVALID_PRICE_EXCLUSION_MAX_JSON_BYTES: usize = 65_536;
pub(crate) const GROUP_NEGOTIATED_RATE_CHUNKS_ENV: &str =
    "HLTHPRT_PTG2_RUST_GROUP_NEGOTIATED_RATE_CHUNKS";
pub(crate) const RATE_SCHEDULE_OBSERVE_ENV: &str = "HLTHPRT_PTG2_RATE_SCHEDULE_OBSERVE";
pub(crate) const PROVIDER_GRAPH_V4_ENV: &str = "HLTHPRT_PTG2_PROVIDER_GRAPH_V4";
pub(crate) const PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH_ENV: &str =
    "HLTHPRT_PTG2_MANIFEST_PROVIDER_GROUP_TAX_IDENTITY_V2_SIDECAR_PATH";

thread_local! {
    static SIDECAR_LOCK_WAIT_MICROS: Cell<u128> = const { Cell::new(0) };
}

pub(crate) fn lock_manifest_sidecars(
    sidecars: &Arc<Mutex<ManifestSidecarCollector>>,
) -> io::Result<MutexGuard<'_, ManifestSidecarCollector>> {
    let started_at = Instant::now();
    let guard = crate::lock_mutex(sidecars, "manifest sidecar")?;
    let waited = started_at.elapsed().as_micros();
    SIDECAR_LOCK_WAIT_MICROS.with(|total| total.set(total.get().saturating_add(waited)));
    Ok(guard)
}

pub(crate) fn take_sidecar_lock_wait_micros() -> u128 {
    SIDECAR_LOCK_WAIT_MICROS.with(|total| total.replace(0))
}

pub(crate) fn to_io_error(error: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

pub(crate) fn compact_pipeline_error(
    worker_error: Option<io::Error>,
    producer_error: Option<io::Error>,
) -> Option<io::Error> {
    match (worker_error, producer_error) {
        (Some(error), Some(producer_error))
            if matches!(
                producer_error.kind(),
                io::ErrorKind::Interrupted | io::ErrorKind::BrokenPipe
            ) =>
        {
            Some(error)
        }
        (_, Some(error)) | (Some(error), None) => Some(error),
        (None, None) => None,
    }
}

pub(crate) fn capture_producer_error(
    cancelled: &AtomicBool,
    result: io::Result<()>,
) -> Option<io::Error> {
    match result {
        Ok(()) => None,
        Err(error) => {
            cancelled.store(true, Ordering::Release);
            Some(error)
        }
    }
}

pub(crate) fn primary_producer_failure_diagnostic(error: &io::Error) -> Option<String> {
    if matches!(
        error.kind(),
        io::ErrorKind::Interrupted | io::ErrorKind::BrokenPipe
    ) {
        return None;
    }
    Some(format!(
        "PTG2_SCANNER_PRIMARY_FAILED\ttype=producer_error\terror={error}"
    ))
}
