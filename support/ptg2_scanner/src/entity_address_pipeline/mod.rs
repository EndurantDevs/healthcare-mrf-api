//! Native Rust streaming unified address materializer (`address_corroboration_score unify`).
//!
//! Eliminates `_raw` table writes, enrichment rewrites, `_raw` indexes, SQL aggregation,
//! evidence scans, cross-role phone SQL, and coordinate backfill SQL in one streaming pass.

pub mod aggregate;
pub mod archive_index;
pub mod bucket_codec;
pub mod emitters;
pub mod geohash;
pub mod post_passes;
pub mod raw_codec;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Mutex;

use rayon::prelude::*;
use serde::Serialize;
use xxhash_rust::xxh3::xxh3_64;

use crate::address_canon::decode_copy_field;
use crate::address_corroboration_parallel_io::{
    for_each_tsv_line, plan_tsv_chunks, LocalShardBuffers, ShardFilePool,
};
use crate::entity_address_pipeline::aggregate::aggregate_bucket_entries;
use crate::entity_address_pipeline::archive_index::{
    AliasViolation, ArchiveGapRecord, ArchiveIndex, ArchiveResolveOptions, EvidenceMatchKey,
};
use crate::entity_address_pipeline::bucket_codec::{
    read_bucket_entry, read_npi_context_record, write_bucket_entry, write_npi_context_record,
    NpiContextRecord,
};
use crate::entity_address_pipeline::emitters::{
    write_archive_gaps_tsv, write_corrob_stage_shard_tsv, write_evidence_shard_tsv,
    write_stage_shard_tsv,
};
use crate::entity_address_pipeline::geohash::{parse_pg_int_array, parse_pg_timestamp_micros};
use crate::entity_address_pipeline::post_passes::{
    apply_post_passes_and_cluster_sort, BucketPassMetrics,
};
use crate::entity_address_pipeline::raw_codec::{
    parse_and_enrich_source_line, CachedCanonFields, CanonTupleKey, ParseLineCaches,
    ParseLineOutcome, ParseSourceOptions, RawBucketEntry, ALIAS_BASE_ADDRESS_VERSION_PREFIX,
};
use crate::entity_address_rows::trim_slice;

pub const NON_PORTABLE_EXIT_CODE: i32 = 42;
pub const ARCHIVE_GAPS_EXIT_CODE: i32 = 43;
const MIN_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
const LOCAL_FLUSH_BYTES: usize = 256 * 1024;

struct UnifyCliArgs {
    archive: Option<PathBuf>,
    aliases: Option<PathBuf>,
    alias_generation: i64,
    sources: Vec<PathBuf>,
    overlay_sources: Vec<PathBuf>,
    npi_context: Vec<PathBuf>,
    npi_dates: Option<PathBuf>,
    work_dir: PathBuf,
    stage_out_dir: PathBuf,
    evidence_out_dir: Option<PathBuf>,
    corrob_stage_out_dir: Option<PathBuf>,
    archive_gaps_out: Option<PathBuf>,
    stats_out: PathBuf,
    source_run_id: String,
    node_id: Option<String>,
    freshness_cutoff: String,
    compact_record_ids: bool,
    prefer_computed_key: bool,
    enable_evidence_alias_match: bool,
    pg_unicode_space: bool,
    pg_unicode_case: bool,
    delete_inputs: bool,
    buckets: usize,
    threads: usize,
}

#[derive(Debug, Default, Serialize)]
pub struct UnifyStatsReport {
    pub raw_rows: usize,
    pub stage_rows: usize,
    pub evidence_rows: usize,
    pub corrob_stage_rows: usize,
    pub unformatted_rows: usize,
    pub archive_gap_rows: usize,
    pub cross_role_phone_rows: usize,
    pub archive_same_key_coord_rows: usize,
    pub archive_inherited_coord_rows: usize,
    pub archive_ambiguous_coord_rows: usize,
    pub same_provider_backfill_rows: usize,
    pub invalid_coord_clear_rows: usize,
    pub has_non_npi_provider_npi: bool,
    pub alias_violation: Option<AliasViolation>,
}

fn parse_unify_args(args: &[String]) -> Result<UnifyCliArgs, String> {
    let mut archive = None;
    let mut aliases = None;
    let mut alias_generation = 0i64;
    let mut sources = Vec::new();
    let mut overlay_sources = Vec::new();
    let mut npi_context = Vec::new();
    let mut npi_dates = None;
    let mut work_dir = None;
    let mut stage_out_dir = None;
    let mut evidence_out_dir = None;
    let mut corrob_stage_out_dir = None;
    let mut archive_gaps_out = None;
    let mut stats_out = None;
    let mut source_run_id = String::new();
    let mut node_id = None;
    let mut freshness_cutoff = String::new();
    let mut compact_record_ids = false;
    let mut prefer_computed_key = false;
    let mut enable_evidence_alias_match = false;
    let mut pg_unicode_space = false;
    let mut pg_unicode_case = false;
    let mut delete_inputs = false;
    let mut buckets = 32usize;
    let mut threads = 8usize;
    let mut idx = 0usize;
    while idx < args.len() {
        let flag = args[idx].as_str();
        let next_str = |pos: usize| -> Result<String, String> {
            args.get(pos + 1)
                .cloned()
                .ok_or_else(|| format!("missing value for {flag}"))
        };
        match flag {
            "--archive" => {
                archive = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--aliases" => {
                aliases = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--alias-generation" => {
                alias_generation = next_str(idx)?
                    .parse()
                    .map_err(|e| format!("bad generation: {e}"))?;
                idx += 2;
            }
            "--source" => {
                sources.push(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--overlay-source" => {
                overlay_sources.push(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--npi-context" => {
                npi_context.push(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--npi-dates" => {
                npi_dates = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--work-dir" => {
                work_dir = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--stage-out-dir" => {
                stage_out_dir = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--evidence-out-dir" => {
                evidence_out_dir = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--corrob-stage-out-dir" => {
                corrob_stage_out_dir = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--archive-gaps-out" => {
                archive_gaps_out = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--stats-out" => {
                stats_out = Some(PathBuf::from(next_str(idx)?));
                idx += 2;
            }
            "--source-run-id" => {
                source_run_id = next_str(idx)?;
                idx += 2;
            }
            "--node-id" => {
                node_id = Some(next_str(idx)?);
                idx += 2;
            }
            "--freshness-cutoff" => {
                freshness_cutoff = next_str(idx)?;
                idx += 2;
            }
            "--compact-record-ids" => {
                compact_record_ids = true;
                idx += 1;
            }
            "--prefer-computed-key" => {
                prefer_computed_key = true;
                idx += 1;
            }
            "--enable-evidence-alias-match" => {
                enable_evidence_alias_match = true;
                idx += 1;
            }
            "--pg-unicode-locale" => {
                pg_unicode_space = true;
                pg_unicode_case = true;
                idx += 1;
            }
            "--pg-unicode-space" => {
                pg_unicode_space = true;
                idx += 1;
            }
            "--pg-unicode-case" => {
                pg_unicode_case = true;
                idx += 1;
            }
            "--delete-inputs" => {
                delete_inputs = true;
                idx += 1;
            }
            "--buckets" => {
                buckets = next_str(idx)?
                    .parse::<usize>()
                    .map_err(|e| format!("bad buckets: {e}"))?
                    .clamp(1, 256);
                idx += 2;
            }
            "--threads" => {
                threads = next_str(idx)?
                    .parse::<usize>()
                    .map_err(|e| format!("bad threads: {e}"))?
                    .clamp(1, 64);
                idx += 2;
            }
            other => return Err(format!("unknown unify argument: {other}")),
        }
    }
    Ok(UnifyCliArgs {
        archive,
        aliases,
        alias_generation,
        sources,
        overlay_sources,
        npi_context,
        npi_dates,
        work_dir: work_dir.ok_or("--work-dir is required")?,
        stage_out_dir: stage_out_dir.ok_or("--stage-out-dir is required")?,
        evidence_out_dir,
        corrob_stage_out_dir,
        archive_gaps_out,
        stats_out: stats_out.ok_or("--stats-out is required")?,
        source_run_id,
        node_id,
        freshness_cutoff,
        compact_record_ids,
        prefer_computed_key,
        enable_evidence_alias_match,
        pg_unicode_space,
        pg_unicode_case,
        delete_inputs,
        buckets,
        threads,
    })
}

fn load_npi_dates(path: Option<&Path>) -> io::Result<HashMap<i64, String>> {
    let Some(file_path) = path else {
        return Ok(HashMap::new());
    };
    let file = File::open(file_path)?;
    let reader = BufReader::with_capacity(256 * 1024, file);
    let mut map = HashMap::new();
    for line_res in reader.lines() {
        let line = line_res?;
        if let Some((npi_s, date_s)) = line.split_once('\t')
            && let Ok(npi) = npi_s.parse::<i64>()
            && date_s != r"\N"
            && let Some(decoded) = decode_copy_field(date_s)
            && !decoded.is_empty()
        {
            map.insert(npi, decoded);
        }
    }
    Ok(map)
}

fn bucket_for_entity(entity_type: &str, entity_id: &str, buckets: usize) -> usize {
    let mut key = String::with_capacity(entity_type.len() + entity_id.len() + 1);
    key.push_str(entity_type);
    key.push('\x1f');
    key.push_str(entity_id);
    (xxh3_64(key.as_bytes()) as usize) % buckets
}

fn load_bucket_entries(path: &Path) -> io::Result<Vec<RawBucketEntry>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err),
    };
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let mut entries = Vec::new();
    while let Some(entry) = read_bucket_entry(&mut reader)? {
        entries.push(entry);
    }
    Ok(entries)
}

fn decode_opt_field(raw: &str) -> Option<String> {
    if raw == r"\N" {
        return None;
    }
    decode_copy_field(raw)
}

fn bucket_npi_context_files(
    paths: &[PathBuf],
    bucket_paths: &[PathBuf],
    buckets: usize,
    threads: usize,
) -> Result<(), String> {
    if paths.is_empty() {
        return Ok(());
    }
    let pool =
        ShardFilePool::create(bucket_paths).map_err(|e| format!("create npi_ctx buckets: {e}"))?;
    let chunks = plan_tsv_chunks(paths, threads, MIN_CHUNK_BYTES)
        .map_err(|e| format!("plan npi_ctx chunks: {e}"))?;
    let res: Result<(), String> = chunks.par_iter().try_for_each(|chunk| {
        let mut local_bufs = LocalShardBuffers::new(buckets, LOCAL_FLUSH_BYTES);
        for_each_tsv_line(chunk, |line| {
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 7 {
                return Ok(());
            }
            let Ok(npi) = cols[0].parse::<i64>() else {
                return Ok(());
            };
            let rec = NpiContextRecord {
                npi,
                entity_name: decode_opt_field(cols[1])
                    .and_then(|s| trim_slice(Some(&s)).map(str::to_owned)),
                entity_subtype: decode_opt_field(cols[2])
                    .and_then(|s| trim_slice(Some(&s)).map(str::to_owned)),
                taxonomy_array: decode_opt_field(cols[3])
                    .map(|s| parse_pg_int_array(&s))
                    .filter(|arr| !arr.is_empty())
                    .unwrap_or_else(|| vec![0]),
                plans_network_array: decode_opt_field(cols[4])
                    .map(|s| parse_pg_int_array(&s))
                    .filter(|arr| !arr.is_empty())
                    .unwrap_or_else(|| vec![0]),
                procedures_array: decode_opt_field(cols[5])
                    .map(|s| parse_pg_int_array(&s))
                    .filter(|arr| !arr.is_empty())
                    .unwrap_or_else(|| vec![0]),
                medications_array: decode_opt_field(cols[6])
                    .map(|s| parse_pg_int_array(&s))
                    .filter(|arr| !arr.is_empty())
                    .unwrap_or_else(|| vec![0]),
            };
            let bucket = bucket_for_entity("npi", cols[0], buckets);
            let buf = local_bufs.buffer_mut(bucket);
            write_npi_context_record(buf, &rec)?;
            local_bufs.maybe_flush(bucket, &pool)?;
            Ok(())
        })
        .map_err(|e| format!("read npi_ctx chunk: {e}"))?;
        local_bufs
            .flush_all(&pool)
            .map_err(|e| format!("flush npi_ctx buffers: {e}"))
    });
    res?;
    pool.flush_all()
        .map_err(|e| format!("flush npi_ctx pool: {e}"))
}

fn load_npi_context_bucket(path: &Path) -> io::Result<HashMap<i64, NpiContextRecord>> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(err) => return Err(err),
    };
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let mut map = HashMap::new();
    while let Some(rec) = read_npi_context_record(&mut reader)? {
        map.insert(rec.npi, rec);
    }
    Ok(map)
}

fn hydrate_overlay_npi_context(entries: &mut [RawBucketEntry], ctx_path: &Path) -> io::Result<()> {
    if !entries.iter().any(|entry| entry.needs_npi_context) {
        let _ = fs::remove_file(ctx_path);
        return Ok(());
    }
    let ctx_map = load_npi_context_bucket(ctx_path)?;
    let _ = fs::remove_file(ctx_path);
    for entry in entries.iter_mut() {
        if !entry.needs_npi_context {
            continue;
        }
        if let Some(ctx) = entry.npi.and_then(|npi| ctx_map.get(&npi)) {
            entry.entity_name = ctx.entity_name.clone();
            entry.entity_subtype = ctx.entity_subtype.clone();
            entry.taxonomy_array = ctx.taxonomy_array.clone();
            entry.plans_network_array = ctx.plans_network_array.clone();
            entry.procedures_array = ctx.procedures_array.clone();
            entry.medications_array = ctx.medications_array.clone();
        } else {
            entry.entity_name = None;
            entry.entity_subtype = None;
            entry.taxonomy_array = vec![0];
            entry.plans_network_array = vec![0];
            entry.procedures_array = vec![0];
            entry.medications_array = vec![0];
        }
        entry.needs_npi_context = false;
    }
    Ok(())
}

struct IngestOutcome {
    bucket_counts: Vec<usize>,
    alias_violation: Option<AliasViolation>,
    archive_gaps: Vec<ArchiveGapRecord>,
}

fn ingest_sources_into_buckets(
    cli: &UnifyCliArgs,
    archive: &ArchiveIndex,
    bucket_paths: &[PathBuf],
) -> Result<IngestOutcome, String> {
    let pool = ShardFilePool::create(bucket_paths).map_err(|e| format!("create buckets: {e}"))?;
    let base_ver = format!(
        "{ALIAS_BASE_ADDRESS_VERSION_PREFIX}{}",
        cli.alias_generation
    );
    let resolve_options = ArchiveResolveOptions {
        prefer_computed_key: cli.prefer_computed_key,
        enable_evidence_alias_match: cli.enable_evidence_alias_match,
    };
    let track_gaps = cli.archive_gaps_out.is_some();
    let mut tagged_chunks = Vec::new();
    for chunk in plan_tsv_chunks(&cli.sources, cli.threads, MIN_CHUNK_BYTES)
        .map_err(|e| format!("plan source chunks: {e}"))?
    {
        tagged_chunks.push((chunk, false));
    }
    for chunk in plan_tsv_chunks(&cli.overlay_sources, cli.threads, MIN_CHUNK_BYTES)
        .map_err(|e| format!("plan overlay source chunks: {e}"))?
    {
        tagged_chunks.push((chunk, true));
    }
    let bucket_counts: Vec<AtomicUsize> = (0..cli.buckets).map(|_| AtomicUsize::new(0)).collect();
    let best_violation: Mutex<Option<AliasViolation>> = Mutex::new(None);
    let merged_gaps: Mutex<HashSet<ArchiveGapRecord>> = Mutex::new(HashSet::new());

    let chunk_res: Result<(), String> =
        tagged_chunks
            .par_iter()
            .try_for_each(|(chunk, needs_npi_context)| {
                let mut local_bufs = LocalShardBuffers::new(cli.buckets, LOCAL_FLUSH_BYTES);
                let mut canon_cache: HashMap<CanonTupleKey, CachedCanonFields> = HashMap::new();
                let mut evidence_cache: HashMap<EvidenceMatchKey, bool> = HashMap::new();
                let mut local_gaps: HashSet<ArchiveGapRecord> = HashSet::new();
                let mut local_counts = vec![0usize; cli.buckets];
                let mut local_violation: Option<AliasViolation> = None;
                let parse_opts = ParseSourceOptions {
                    archive_resolve: resolve_options,
                    pg_unicode_space: cli.pg_unicode_space,
                    pg_unicode_case: cli.pg_unicode_case,
                    needs_npi_context: *needs_npi_context,
                };

                for_each_tsv_line(chunk, |line| {
                    let mut caches = ParseLineCaches {
                        canon_cache: &mut canon_cache,
                        evidence_cache: &mut evidence_cache,
                        archive_gaps: track_gaps.then_some(&mut local_gaps),
                    };
                    match parse_and_enrich_source_line(
                        line,
                        archive,
                        &base_ver,
                        parse_opts,
                        &mut caches,
                    ) {
                        ParseLineOutcome::Skipped => {}
                        ParseLineOutcome::Enriched(entry, violation) => {
                            if let Some(v) = violation
                                && local_violation.as_ref().is_none_or(|cur| &v < cur)
                            {
                                local_violation = Some(v);
                            }
                            let bucket = bucket_for_entity(
                                &entry.entity_type,
                                &entry.entity_id,
                                cli.buckets,
                            );
                            let buf = local_bufs.buffer_mut(bucket);
                            write_bucket_entry(buf, &entry)?;
                            local_bufs.maybe_flush(bucket, &pool)?;
                            local_counts[bucket] += 1;
                        }
                    }
                    Ok(())
                })
                .map_err(|e| format!("read source chunk: {e}"))?;

                local_bufs
                    .flush_all(&pool)
                    .map_err(|e| format!("flush bucket buffers: {e}"))?;
                for (bucket_idx, cnt) in local_counts.into_iter().enumerate() {
                    if cnt > 0 {
                        bucket_counts[bucket_idx].fetch_add(cnt, AtomicOrdering::Relaxed);
                    }
                }
                if let Some(v) = local_violation {
                    let mut guard = best_violation.lock().unwrap();
                    if guard.as_ref().is_none_or(|cur| &v < cur) {
                        *guard = Some(v);
                    }
                }
                if !local_gaps.is_empty() {
                    let mut guard = merged_gaps.lock().unwrap();
                    guard.extend(local_gaps);
                }
                Ok(())
            });
    chunk_res?;
    pool.flush_all()
        .map_err(|e| format!("flush bucket pool: {e}"))?;
    let counts: Vec<usize> = bucket_counts
        .into_iter()
        .map(|c| c.load(AtomicOrdering::Relaxed))
        .collect();
    let violation = best_violation.into_inner().unwrap();
    let mut archive_gaps: Vec<ArchiveGapRecord> =
        merged_gaps.into_inner().unwrap().into_iter().collect();
    archive_gaps.sort();
    Ok(IngestOutcome {
        bucket_counts: counts,
        alias_violation: violation,
        archive_gaps,
    })
}

struct BucketReduceOutcome {
    stage_rows: usize,
    evidence_rows: usize,
    corrob_rows: usize,
    unformatted_rows: usize,
    metrics: BucketPassMetrics,
}

struct ReduceBucketCtx<'a> {
    cli: &'a UnifyCliArgs,
    archive: &'a ArchiveIndex,
    npi_dates: &'a HashMap<i64, String>,
    npi_ctx_paths: &'a [PathBuf],
    freshness_cutoff_micros: i64,
}

fn reduce_one_bucket(
    bucket_idx: usize,
    bucket_path: &Path,
    ev_offset: i64,
    ctx: &ReduceBucketCtx<'_>,
) -> Result<BucketReduceOutcome, String> {
    let mut raw_entries =
        load_bucket_entries(bucket_path).map_err(|e| format!("read bucket {bucket_idx}: {e}"))?;
    if raw_entries.is_empty() {
        let _ = fs::remove_file(&ctx.npi_ctx_paths[bucket_idx]);
        return Ok(BucketReduceOutcome {
            stage_rows: 0,
            evidence_rows: 0,
            corrob_rows: 0,
            unformatted_rows: 0,
            metrics: BucketPassMetrics::default(),
        });
    }
    hydrate_overlay_npi_context(&mut raw_entries, &ctx.npi_ctx_paths[bucket_idx])
        .map_err(|e| format!("hydrate npi_ctx bucket {bucket_idx}: {e}"))?;
    let (mut unified, unformatted_rows) = aggregate_bucket_entries(
        &raw_entries,
        ctx.freshness_cutoff_micros,
        ctx.cli.compact_record_ids,
    );
    let metrics = apply_post_passes_and_cluster_sort(&mut unified, &raw_entries, ctx.archive);
    let stage_path = ctx
        .cli
        .stage_out_dir
        .join(format!("stage_{bucket_idx:03}.tsv"));
    let stage_rows = write_stage_shard_tsv(&stage_path, &unified)
        .map_err(|e| format!("write stage shard {bucket_idx}: {e}"))?;
    let corrob_rows = if let Some(ref corrob_dir) = ctx.cli.corrob_stage_out_dir {
        let corrob_path = corrob_dir.join(format!("corrob_stage_{bucket_idx:03}.tsv"));
        write_corrob_stage_shard_tsv(&corrob_path, &unified, ctx.npi_dates)
            .map_err(|e| format!("write corrob shard {bucket_idx}: {e}"))?
    } else {
        0
    };
    let evidence_rows = if let Some(ref ev_dir) = ctx.cli.evidence_out_dir {
        let ev_path = ev_dir.join(format!("evidence_{bucket_idx:03}.tsv"));
        write_evidence_shard_tsv(
            &ev_path,
            &raw_entries,
            ev_offset,
            &ctx.cli.source_run_id,
            ctx.cli.node_id.as_deref(),
        )
        .map_err(|e| format!("write evidence shard {bucket_idx}: {e}"))?
    } else {
        0
    };
    let _ = fs::remove_file(bucket_path);
    Ok(BucketReduceOutcome {
        stage_rows,
        evidence_rows,
        corrob_rows,
        unformatted_rows,
        metrics,
    })
}

/// CLI entry point for `address_corroboration_score unify`. Returns `Ok(exit_code)`.
pub fn run_unify_cli(args: &[String]) -> Result<i32, String> {
    let cli = parse_unify_args(args)?;
    rayon::ThreadPoolBuilder::new()
        .num_threads(cli.threads)
        .build_global()
        .ok();
    let archive = ArchiveIndex::load(cli.archive.as_deref(), cli.aliases.as_deref())
        .map_err(|e| format!("load archive/aliases: {e}"))?;
    let freshness_cutoff_micros = parse_pg_timestamp_micros(&cli.freshness_cutoff)
        .ok_or_else(|| format!("invalid --freshness-cutoff: {}", cli.freshness_cutoff))?;
    let npi_dates =
        load_npi_dates(cli.npi_dates.as_deref()).map_err(|e| format!("load npi dates: {e}"))?;

    fs::create_dir_all(&cli.work_dir).map_err(|e| format!("mkdir work_dir: {e}"))?;
    fs::create_dir_all(&cli.stage_out_dir).map_err(|e| format!("mkdir stage_out_dir: {e}"))?;
    if let Some(ref dir) = cli.evidence_out_dir {
        fs::create_dir_all(dir).map_err(|e| format!("mkdir evidence_out_dir: {e}"))?;
    }
    if let Some(ref dir) = cli.corrob_stage_out_dir {
        fs::create_dir_all(dir).map_err(|e| format!("mkdir corrob_stage_out_dir: {e}"))?;
    }

    let bucket_paths: Vec<PathBuf> = (0..cli.buckets)
        .map(|idx| cli.work_dir.join(format!("bucket_{idx:03}.bin")))
        .collect();
    let npi_ctx_paths: Vec<PathBuf> = (0..cli.buckets)
        .map(|idx| cli.work_dir.join(format!("npi_ctx_{idx:03}.bin")))
        .collect();
    let ingest = ingest_sources_into_buckets(&cli, &archive, &bucket_paths)?;
    if !ingest.archive_gaps.is_empty()
        && let Some(ref gaps_path) = cli.archive_gaps_out
    {
        write_archive_gaps_tsv(gaps_path, &ingest.archive_gaps)
            .map_err(|e| format!("write archive gaps: {e}"))?;
        let report = UnifyStatsReport {
            raw_rows: ingest.bucket_counts.iter().sum(),
            archive_gap_rows: ingest.archive_gaps.len(),
            ..UnifyStatsReport::default()
        };
        let body = serde_json::to_string_pretty(&report).map_err(|e| format!("json: {e}"))?;
        fs::write(&cli.stats_out, body).map_err(|e| format!("write stats: {e}"))?;
        return Ok(ARCHIVE_GAPS_EXIT_CODE);
    }
    if cli.delete_inputs {
        for src_path in cli.sources.iter().chain(cli.overlay_sources.iter()) {
            let _ = fs::remove_file(src_path);
        }
    }
    if let Some(violation) = ingest.alias_violation {
        let report = UnifyStatsReport {
            raw_rows: ingest.bucket_counts.iter().sum(),
            alias_violation: Some(violation),
            ..UnifyStatsReport::default()
        };
        let body = serde_json::to_string_pretty(&report).map_err(|e| format!("json: {e}"))?;
        fs::write(&cli.stats_out, body).map_err(|e| format!("write stats: {e}"))?;
        return Ok(0);
    }
    if !cli.overlay_sources.is_empty() && !cli.npi_context.is_empty() {
        bucket_npi_context_files(&cli.npi_context, &npi_ctx_paths, cli.buckets, cli.threads)?;
        if cli.delete_inputs {
            for ctx_path in &cli.npi_context {
                let _ = fs::remove_file(ctx_path);
            }
        }
    }

    let mut ev_offsets: Vec<i64> = Vec::with_capacity(cli.buckets);
    let mut running = 0i64;
    for &cnt in &ingest.bucket_counts {
        ev_offsets.push(running);
        running += cnt as i64;
    }
    let reduce_ctx = ReduceBucketCtx {
        cli: &cli,
        archive: &archive,
        npi_dates: &npi_dates,
        npi_ctx_paths: &npi_ctx_paths,
        freshness_cutoff_micros,
    };
    let outcomes: Vec<BucketReduceOutcome> = (0..cli.buckets)
        .into_par_iter()
        .map(|idx| reduce_one_bucket(idx, &bucket_paths[idx], ev_offsets[idx], &reduce_ctx))
        .collect::<Result<Vec<_>, _>>()?;

    let mut report = UnifyStatsReport {
        raw_rows: ingest.bucket_counts.iter().sum(),
        ..UnifyStatsReport::default()
    };
    for outcome in outcomes {
        report.stage_rows += outcome.stage_rows;
        report.evidence_rows += outcome.evidence_rows;
        report.corrob_stage_rows += outcome.corrob_rows;
        report.unformatted_rows += outcome.unformatted_rows;
        report.cross_role_phone_rows += outcome.metrics.cross_role_phone_rows;
        report.archive_same_key_coord_rows += outcome.metrics.archive_same_key_coord_rows;
        report.archive_inherited_coord_rows += outcome.metrics.archive_inherited_coord_rows;
        report.archive_ambiguous_coord_rows += outcome.metrics.archive_ambiguous_coord_rows;
        report.same_provider_backfill_rows += outcome.metrics.same_provider_backfill_rows;
        report.invalid_coord_clear_rows += outcome.metrics.invalid_coord_clear_rows;
        report.has_non_npi_provider_npi |= outcome.metrics.has_non_npi_provider_npi;
    }
    let body = serde_json::to_string_pretty(&report).map_err(|e| format!("json: {e}"))?;
    fs::write(&cli.stats_out, body).map_err(|e| format!("write stats: {e}"))?;
    Ok(0)
}
