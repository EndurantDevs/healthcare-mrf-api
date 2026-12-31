use crate::compact_model::DEFAULT_MANIFEST_SIDECAR_WRITE_WORKERS;
use crate::compact_scan::emit_copy_file_event;
use crate::compact_scan::panic_payload_message;
use crate::compact_scan::CopyFileEvent;
use crate::copy_paths::CopyPathConfig;
use crate::copy_sinks::V3ServingCodeFields;
use crate::copy_sinks::V3ServingRunSink;
use ptg2_scanner::manifest::write_dense_member_sidecar;
use ptg2_scanner::manifest::write_global_sidecar;
use ptg2_scanner::manifest::GlobalId128;
use ptg2_scanner::manifest::SidecarEntry;
use ptg2_scanner::progress::ScannerSemanticProgress;
use ptg2_scanner::v3_runs::PreparedNaturalLeanCode;
use std::fs::OpenOptions;
use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::thread;

mod collector;
mod pair_merge;
mod pair_spool;

pub(crate) use collector::*;
pub(crate) use pair_merge::*;
pub(crate) use pair_spool::*;

pub(crate) fn provider_component_global_id_from_hash(provider_component_hash: i64) -> GlobalId128 {
    let hash_text = provider_component_hash.to_string();
    GlobalId128::from_parts("provider_component_manifest_v1", &[&hash_text])
}

pub(crate) fn npi_member_id(npi: i64) -> GlobalId128 {
    let mut out = [0u8; 16];
    out[8..16].copy_from_slice(&(npi as u64).to_be_bytes());
    GlobalId128(out)
}

pub(crate) struct V3ServingOutputRecord {
    pub(crate) code: PreparedNaturalLeanCode,
    pub(crate) provider_set_id: GlobalId128,
    pub(crate) provider_count: i64,
    pub(crate) price_set_id: GlobalId128,
}

pub(crate) fn prepare_v3_serving_code_once(
    sink: &mut V3ServingRunSink,
    prepared: &mut Option<PreparedNaturalLeanCode>,
    fields: V3ServingCodeFields<'_>,
) -> io::Result<PreparedNaturalLeanCode> {
    if let Some(code) = *prepared {
        return Ok(code);
    }
    let code = sink.prepare_code(fields)?;
    *prepared = Some(code);
    Ok(code)
}

pub(crate) fn write_v3_serving_output(
    sink: &mut V3ServingRunSink,
    output: V3ServingOutputRecord,
) -> io::Result<()> {
    sink.write_record(
        output.code,
        output.provider_set_id,
        output.provider_count,
        output.price_set_id,
    )
}

pub(crate) struct ManifestSidecarWriteJob {
    pub(crate) order: usize,
    pub(crate) record_kind: &'static str,
    pub(crate) path: String,
    pub(crate) spool: ManifestPairSpool,
}

pub(crate) struct ManifestSidecarWriteResult {
    pub(crate) order: usize,
    pub(crate) record_kind: &'static str,
    pub(crate) path: String,
    pub(crate) entry_count: u64,
}

pub(crate) fn configured_spooled_manifest_sidecars(
    paths: &CopyPathConfig,
    collector: &mut ManifestSidecarCollector,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<Option<Vec<ManifestSidecarWriteResult>>> {
    let Some(spools) = collector.spools.take() else {
        return Ok(None);
    };
    let ManifestSidecarSpools {
        provider_forward,
        provider_inverted,
        provider_set_component,
        provider_component_group,
        provider_npi,
        price_forward,
    } = spools;
    let mut jobs = Vec::new();
    push_manifest_sidecar_write_job(
        &mut jobs,
        0,
        "provider_forward",
        "manifest_provider_forward_sidecar_file",
        paths.manifest_provider_forward_sidecar.as_deref(),
        provider_forward,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        1,
        "provider_inverted",
        "manifest_provider_inverted_sidecar_file",
        paths.manifest_provider_inverted_sidecar.as_deref(),
        provider_inverted,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        2,
        "provider_set_component",
        "manifest_provider_set_component_sidecar_file",
        paths.manifest_provider_set_component_sidecar.as_deref(),
        provider_set_component,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        3,
        "provider_component_group",
        "manifest_provider_component_group_sidecar_file",
        paths.manifest_provider_component_group_sidecar.as_deref(),
        provider_component_group,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        4,
        "provider_npi",
        "manifest_provider_npi_sidecar_file",
        paths.manifest_provider_npi_sidecar.as_deref(),
        provider_npi,
    )?;
    push_manifest_sidecar_write_job(
        &mut jobs,
        5,
        "price_forward",
        "manifest_price_forward_sidecar_file",
        paths.manifest_price_forward_sidecar.as_deref(),
        price_forward,
    )?;
    let worker_count = DEFAULT_MANIFEST_SIDECAR_WRITE_WORKERS
        .max(1)
        .min(jobs.len().max(1));
    write_manifest_sidecar_jobs(jobs, worker_count, semantic_progress).map(Some)
}

fn push_manifest_sidecar_write_job(
    jobs: &mut Vec<ManifestSidecarWriteJob>,
    order: usize,
    sidecar_name: &'static str,
    record_kind: &'static str,
    path: Option<&str>,
    spool: Option<ManifestPairSpool>,
) -> io::Result<()> {
    match (path, spool) {
        (Some(path), Some(spool)) => jobs.push(ManifestSidecarWriteJob {
            order,
            record_kind,
            path: path.to_string(),
            spool,
        }),
        (Some(_), None) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("configured manifest sidecar {sidecar_name} has no spool"),
            ));
        }
        (None, _) => {}
    }
    Ok(())
}

fn write_manifest_sidecar_jobs(
    jobs: Vec<ManifestSidecarWriteJob>,
    worker_count: usize,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<Vec<ManifestSidecarWriteResult>> {
    let mut pending_jobs = jobs.into_iter();
    let mut results = Vec::new();
    loop {
        let batch: Vec<ManifestSidecarWriteJob> =
            pending_jobs.by_ref().take(worker_count.max(1)).collect();
        if batch.is_empty() {
            break;
        }
        if batch.len() == 1 {
            results.push(write_manifest_sidecar_job(
                batch.into_iter().next().unwrap(),
                semantic_progress.clone(),
            )?);
            continue;
        }
        let handles: Vec<_> = batch
            .into_iter()
            .map(|job| {
                let semantic_progress = semantic_progress.clone();
                thread::spawn(move || write_manifest_sidecar_job(job, semantic_progress))
            })
            .collect();
        let mut first_error = None;
        for handle in handles {
            let result = match handle.join() {
                Ok(result) => result,
                Err(payload) => Err(io::Error::other(format!(
                    "manifest sidecar writer panicked: {}",
                    panic_payload_message(payload.as_ref())
                ))),
            };
            match result {
                Ok(result) => results.push(result),
                Err(error) if first_error.is_none() => first_error = Some(error),
                Err(_) => {}
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
    }
    results.sort_unstable_by_key(|result| result.order);
    Ok(results)
}

pub(crate) fn write_manifest_sidecar_job(
    mut job: ManifestSidecarWriteJob,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<ManifestSidecarWriteResult> {
    ensure_manifest_sidecar_parent(&job.path)?;
    let spool_path = job.spool.path.display().to_string();
    let (entry_count, _member_count) = job
        .spool
        .write_dense_sidecar_with_progress(&job.path, semantic_progress)
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "failed to finalize {} from manifest spool {} into {}: {}",
                    job.record_kind, spool_path, job.path, error
                ),
            )
        })?;
    Ok(ManifestSidecarWriteResult {
        order: job.order,
        record_kind: job.record_kind,
        path: job.path,
        entry_count,
    })
}

pub(crate) fn ensure_manifest_sidecar_parent(path: &str) -> io::Result<()> {
    let output_path = Path::new(path);
    let Some(parent) = output_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    else {
        return Ok(());
    };
    std::fs::create_dir_all(parent).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "failed to create manifest sidecar directory {} for {}: {}",
                parent.display(),
                output_path.display(),
                error
            ),
        )
    })
}

fn emit_manifest_sidecar_file<W: Write>(
    writer: &mut W,
    record_kind: &str,
    path: &str,
    entries: &[SidecarEntry],
    dense_members: bool,
) -> io::Result<()> {
    ensure_manifest_sidecar_parent(path)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)?;
    let mut sidecar_writer = BufWriter::new(file);
    if dense_members {
        write_dense_member_sidecar(&mut sidecar_writer, entries)?;
    } else {
        write_global_sidecar(&mut sidecar_writer, entries)?;
    }
    sidecar_writer.flush()?;
    let bytes = sidecar_writer.get_ref().metadata()?.len();
    drop(sidecar_writer);
    emit_copy_file_event(
        writer,
        &CopyFileEvent {
            record_kind: record_kind.to_string(),
            path: path.to_string(),
            bytes,
            row_count: entries.len() as u64,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        },
    )
}

fn emit_manifest_sidecar_path<W: Write>(
    writer: &mut W,
    record_kind: &str,
    path: &str,
    entry_count: u64,
) -> io::Result<()> {
    let bytes = std::fs::metadata(path)
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("manifest sidecar output {path} is unavailable before emission: {error}"),
            )
        })?
        .len();
    emit_copy_file_event(
        writer,
        &CopyFileEvent {
            record_kind: record_kind.to_string(),
            path: path.to_string(),
            bytes,
            row_count: entry_count,
            final_file: true,
            partition: None,
            partition_count: None,
            format: None,
            version: None,
            sha256: None,
        },
    )
}

pub(crate) fn emit_configured_manifest_sidecars<W: Write>(
    writer: &mut W,
    paths: &CopyPathConfig,
    collector: Option<&mut ManifestSidecarCollector>,
    semantic_progress: Option<Arc<ScannerSemanticProgress>>,
) -> io::Result<()> {
    let Some(collector) = collector else {
        return Ok(());
    };
    if let Some(results) =
        configured_spooled_manifest_sidecars(paths, collector, semantic_progress)?
    {
        for result in results {
            emit_manifest_sidecar_path(
                writer,
                result.record_kind,
                &result.path,
                result.entry_count,
            )?;
        }
        return Ok(());
    }
    if let Some(path) = paths.manifest_provider_forward_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_forward", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_forward_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_forward_sidecar_file",
                path,
                &collector.provider_forward_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_inverted_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_inverted", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_inverted_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_inverted_sidecar_file",
                path,
                &collector.provider_inverted_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_set_component_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_set_component", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_set_component_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_set_component_sidecar_file",
                path,
                &collector.provider_set_component_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_component_group_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_component_group", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_component_group_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_component_group_sidecar_file",
                path,
                &collector.provider_component_group_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_provider_npi_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("provider_npi", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_provider_npi_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_provider_npi_sidecar_file",
                path,
                &collector.provider_npi_entries()?,
                true,
            )?;
        }
    }
    if let Some(path) = paths.manifest_price_forward_sidecar.as_deref() {
        if let Some((entry_count, _member_count)) =
            collector.write_spooled_standard_sidecar("price_forward", path, true)?
        {
            emit_manifest_sidecar_path(
                writer,
                "manifest_price_forward_sidecar_file",
                path,
                entry_count,
            )?;
        } else {
            emit_manifest_sidecar_file(
                writer,
                "manifest_price_forward_sidecar_file",
                path,
                &collector.price_forward_entries()?,
                true,
            )?;
        }
    }
    Ok(())
}
