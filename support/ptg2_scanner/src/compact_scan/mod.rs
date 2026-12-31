use crate::compact_model::V3_RAW_SOURCE_SHA256_ENV;
use crate::copy_paths::configured_v4_factor_mode;
use crate::copy_paths::CopyPathConfig;
use crate::env_bool;
use crate::env_usize;
use crate::progress_interval;
use crate::rate_wire::InvalidPriceExclusionPolicy;
use crate::runtime_env as env;
use crate::SourceWitnessCollector;
use ptg2_scanner::config::DEFAULT_COMPACT_COPY_ROTATE_BYTES;
use ptg2_scanner::config::DEFAULT_COMPACT_RUST_WORKERS;
use ptg2_scanner::config::DEFAULT_COMPACT_RUST_WORK_QUEUE;
use ptg2_scanner::config::DEFAULT_PARSE_IN_WORKERS;
use ptg2_scanner::config::DEFAULT_TOP_LEVEL_BYTE_SCAN;
use ptg2_scanner::input::is_gzip;
use ptg2_scanner::input::RapidgzipConfig;
use ptg2_scanner::output::emit_json_record;
use std::collections::HashSet;
use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

mod copy_events;
mod indexed_ranges;
#[cfg(test)]
mod local_rate_helpers_tests;
mod parallel_config;
mod parallel_finalize;
mod parallel_in_network;
mod parallel_scan;
mod provider_ref_workers;
mod source_witness_capture;
mod top_level_indexer;
mod worker_enqueue;
mod worker_provider_resolve;
mod worker_rate_processing;
mod worker_types;

pub(crate) use copy_events::*;
pub(crate) use indexed_ranges::*;
#[cfg(test)]
pub(crate) use local_rate_helpers_tests::*;
use parallel_config::*;
use parallel_finalize::*;
use parallel_in_network::*;
pub(crate) use parallel_scan::*;
pub(crate) use provider_ref_workers::*;
pub(crate) use source_witness_capture::*;
pub(crate) use top_level_indexer::*;
pub(crate) use worker_enqueue::*;
pub(crate) use worker_provider_resolve::*;
pub(crate) use worker_rate_processing::*;
pub(crate) use worker_types::*;

pub(crate) struct ServingRunScanGuard {
    pub(crate) directory: Option<PathBuf>,
    pub(crate) baseline_paths: HashSet<PathBuf>,
    pub(crate) committed: bool,
}

impl ServingRunScanGuard {
    pub(crate) fn from_config(copy_paths: &CopyPathConfig) -> Self {
        let directory = copy_paths
            .v3_serving_run_directory
            .as_ref()
            .map(PathBuf::from);
        let baseline_paths = directory
            .as_deref()
            .and_then(|directory| std::fs::read_dir(directory).ok())
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .collect();
        Self {
            directory,
            baseline_paths,
            committed: false,
        }
    }

    pub(crate) fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ServingRunScanGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let Some(directory) = self.directory.as_deref() else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(directory) else {
            return;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            let file_name = entry.file_name();
            let file_name = file_name.to_string_lossy();
            if self.baseline_paths.contains(&path)
                || !(file_name.starts_with(".ptg2-v3-serving-")
                    || file_name.starts_with("ptg2-v3-serving-")
                    || file_name.starts_with("ptg2-v3-source-witness-"))
            {
                continue;
            }
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) fn scan_compact_struson(path: &Path) -> io::Result<()> {
    let copy_paths = CopyPathConfig::from_env()?;
    let mut serving_run_guard = ServingRunScanGuard::from_config(&copy_paths);
    let source_witness_directory =
        copy_paths.v3_serving_run_directory.clone().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "strict V3 scan is missing its source-witness output directory",
            )
        })?;
    let raw_source_sha256 = env::var(V3_RAW_SOURCE_SHA256_ENV).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("strict V3 scan requires {V3_RAW_SOURCE_SHA256_ENV}"),
        )
    })?;
    let invalid_price_exclusion =
        InvalidPriceExclusionPolicy::from_env(&raw_source_sha256)?.map(Arc::new);
    let source_witness = Arc::new(SourceWitnessCollector::new(&raw_source_sha256)?);
    let result = scan_compact_struson_inner(
        path,
        copy_paths,
        Arc::clone(&source_witness),
        invalid_price_exclusion,
    )
    .and_then(|()| {
        let summary = source_witness.write_bundle(Path::new(&source_witness_directory))?;
        let stdout = io::stdout();
        let mut writer = BufWriter::new(stdout.lock());
        emit_json_record(&mut writer, "source_audit_witness_file", &summary)?;
        writer.flush()
    });
    if result.is_ok() {
        serving_run_guard.commit();
    }
    result
}

pub(crate) fn scan_compact_struson_inner(
    path: &Path,
    copy_paths: CopyPathConfig,
    source_witness: Arc<SourceWitnessCollector>,
    invalid_price_exclusion: Option<Arc<InvalidPriceExclusionPolicy>>,
) -> io::Result<()> {
    configured_v4_factor_mode(&copy_paths)?;
    let snapshot_id = env::var("HLTHPRT_PTG2_COMPACT_SNAPSHOT_ID").unwrap_or_default();
    let plan_id = env::var("HLTHPRT_PTG2_COMPACT_PLAN_ID").unwrap_or_default();
    let plan_month_id = env::var("HLTHPRT_PTG2_COMPACT_PLAN_MONTH_ID").unwrap_or_default();
    let source_trace_set_hash =
        env::var("HLTHPRT_PTG2_COMPACT_SOURCE_TRACE_SET_HASH").unwrap_or_default();
    let confidence_code = env::var("HLTHPRT_PTG2_COMPACT_CONFIDENCE_CODE")
        .unwrap_or_else(|_| "tic_rate_npi_tin".to_string());
    let compact_copy_rotate_bytes = progress_interval(
        "HLTHPRT_PTG2_COMPACT_SERVING_COPY_ROTATE_BYTES",
        DEFAULT_COMPACT_COPY_ROTATE_BYTES,
    );
    let rust_worker_count =
        env_usize("HLTHPRT_PTG2_RUST_WORKERS", DEFAULT_COMPACT_RUST_WORKERS).max(1);
    let rust_queue_size = env_usize(
        "HLTHPRT_PTG2_RUST_WORK_QUEUE",
        DEFAULT_COMPACT_RUST_WORK_QUEUE,
    );
    if !env_bool(
        "HLTHPRT_PTG2_RUST_PARSE_IN_WORKERS",
        DEFAULT_PARSE_IN_WORKERS,
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 source attestation requires worker-side raw rate parsing",
        ));
    }
    if !copy_paths.has_file_paths() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "strict V3 source attestation requires configured file outputs",
        ));
    }
    let top_level_byte_scan_requested = env_bool(
        "HLTHPRT_PTG2_RUST_TOP_LEVEL_BYTE_SCAN",
        DEFAULT_TOP_LEVEL_BYTE_SCAN,
    );
    let provider_refs_in_workers_requested =
        env_bool("HLTHPRT_PTG2_RUST_PROVIDER_REFS_IN_WORKERS", true);
    let rapidgzip_config = RapidgzipConfig {
        enabled: env_bool("HLTHPRT_PTG2_RUST_RAPIDGZIP_ENABLED", true),
        executable: env::var("HLTHPRT_PTG2_RUST_RAPIDGZIP_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("rapidgzip")),
        decoder_threads: env_usize("HLTHPRT_PTG2_RUST_RAPIDGZIP_THREADS", 4),
    };
    let rapidgzip_index_config = RapidgzipConfig {
        enabled: rapidgzip_config.enabled,
        executable: rapidgzip_config.executable.clone(),
        decoder_threads: env_usize(
            "HLTHPRT_PTG2_RUST_RAPIDGZIP_INDEX_THREADS",
            rapidgzip_config
                .decoder_threads
                .saturating_mul(2)
                .min(8)
                .max(rapidgzip_config.decoder_threads),
        ),
    };
    let gzip_input = is_gzip(path)?;
    let use_indexed_reorder = top_level_byte_scan_requested
        && provider_refs_in_workers_requested
        && rapidgzip_config.enabled
        && gzip_input;
    let use_plain_reorder =
        top_level_byte_scan_requested && provider_refs_in_workers_requested && !gzip_input;
    let indexed_range_producers_requested = if use_indexed_reorder {
        indexed_range_producers_requested()?
    } else {
        1
    };
    let indexed_range_producers_selected =
        indexed_range_producers_requested.min(rapidgzip_config.decoder_threads.max(1));
    let provider_reference_preflight = compact_provider_reference_order(
        path,
        use_indexed_reorder,
        use_plain_reorder,
        &rapidgzip_index_config,
        indexed_range_producers_requested,
        indexed_range_producers_selected,
    )?;
    let provider_reference_order_label = provider_reference_preflight.order.label();
    let parallel_top_level_order_supported = matches!(
        &provider_reference_preflight.order,
        CompactProviderReferenceOrder::None
            | CompactProviderReferenceOrder::BeforeInNetwork
            | CompactProviderReferenceOrder::AfterInNetworkIndexed(_)
            | CompactProviderReferenceOrder::AfterInNetworkPlain(_)
    );
    if !top_level_byte_scan_requested
        || !provider_refs_in_workers_requested
        || !parallel_top_level_order_supported
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "strict V3 source attestation requires the parallel top-level byte scanner; provider_reference_order={provider_reference_order_label}"
            ),
        ));
    }
    let (indexed_reorder, plain_reorder) = match provider_reference_preflight.order {
        CompactProviderReferenceOrder::None | CompactProviderReferenceOrder::BeforeInNetwork => {
            (None, None)
        }
        CompactProviderReferenceOrder::AfterInNetworkIndexed(indexed_reorder) => {
            (Some(indexed_reorder), None)
        }
        CompactProviderReferenceOrder::AfterInNetworkPlain(plain_reorder) => {
            (None, Some(plain_reorder))
        }
        _ => unreachable!("parallel top-level order was checked above"),
    };
    scan_compact_byte_top_level_parallel(
        path,
        CompactContext {
            snapshot_id,
            plan_id,
            plan_month_id,
            source_trace_set_hash,
            confidence_code,
            source_witness: Arc::clone(&source_witness),
            invalid_price_exclusion,
        },
        rust_worker_count,
        rust_queue_size,
        copy_paths,
        compact_copy_rotate_bytes,
        CompactByteScanOptions {
            preflight_metrics: provider_reference_preflight.metrics,
            rapidgzip_config,
            indexed_reorder,
            plain_reorder,
        },
    )
}

pub(crate) fn scan_compact(path: &Path) -> io::Result<()> {
    scan_compact_struson(path)
}
