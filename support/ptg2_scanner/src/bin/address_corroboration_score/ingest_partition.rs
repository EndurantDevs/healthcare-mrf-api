// Licensed under the HealthPorta Non-Commercial License (see LICENSE).
//! Parallel TSV ingestion and radix-sharding into binary stage, taxonomy, and payer shards.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::RwLock;
use std::time::Instant;

use rayon::prelude::*;
use xxhash_rust::xxh3::xxh3_64;

use ptg2_scanner::address_canon::parse_street_and_unit_norm;
use ptg2_scanner::address_corroboration::{
    alias_normalize_compat_sig, is_mailbox_canonical, is_organization_subtype,
    normalize_building_key_and_compat_with_line2, street_office_key,
};
use ptg2_scanner::address_corroboration_parallel_io::{
    for_each_tsv_line, plan_tsv_chunks, LocalCompatSigCache, LocalShardBuffers, ShardFilePool,
};
use ptg2_scanner::address_corroboration_v8::SampleAnchorMeta;
use ptg2_scanner::address_corroboration_v9_suite::CompatSigInterner;

use super::cli_and_cutoffs::{
    parse_iso_ymd, Args, CMS_DOCTORS_SOURCE_BIT, FLAG_HAS_GEO, FLAG_IS_CMS_DOC, FLAG_IS_MAIL,
    FLAG_IS_NPPES_SECONDARY, FLAG_IS_ORG, FLAG_IS_PECOS_FFS, FLAG_IS_PRIMARY, FLAG_IS_RECENT_PRI,
    FLAG_PREC_CITY_ZIP, FLAG_PREC_UNKNOWN, FLAG_RECENT_REGISTRY, FLAG_RECENT_REGISTRY_12M,
    FLAG_RECENT_REGISTRY_6M, FLAG_STALE_60M_REGISTRY, NPPES_SOURCE_BIT,
    PECOS_FFS_ADDRESS_SOURCE_BIT,
};
use super::payer_ingest::{partition_payer_rows, PayerPartitionInput};
use super::reference_inputs::{merge_sample_bldg_keys, OfficeAliases, ReferenceInputs};
use super::shard_records::{
    parse_pri_lic_states_csv, pg_field_fast, pg_unescape_cow, shard_path, split_tsv_fixed,
    write_stage_rec, write_tax_rec, ParentInterner, StageRecRef,
};

pub(super) const MIN_PARALLEL_INGEST_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
pub(super) const LOCAL_SHARD_FLUSH_BYTES: usize = 128 * 1024;

pub(super) type SampleStageMap = HashMap<u64, Vec<(u64, u32, SampleAnchorMeta)>>;
pub(super) type SamplePayerMap = HashMap<u64, Vec<(u64, u32, u16)>>;

#[derive(Default)]
pub(super) struct IngestCounters {
    pub total_stage_rows_in: u64,
    pub total_stage_rows: u64,
    pub stage_rows_skipped: u64,
    pub stage_rows_mailbox: u64,
    pub total_fhir_rows_in: u64,
    pub fhir_rows_accepted: u64,
    pub fhir_rows_excluded_mailbox: u64,
    pub fhir_rows_excluded_stale_source: u64,
    pub fhir_rows_skipped: u64,
    pub total_mrf_rows_in: u64,
    pub mrf_rows_accepted: u64,
    pub mrf_rows_excluded_mailbox: u64,
    pub mrf_rows_skipped: u64,
}

#[derive(Default)]
pub(super) struct SampleIngestRaw {
    pub stage_raw: SampleStageMap,
    pub fhir_raw: SamplePayerMap,
    pub mrf_raw: SamplePayerMap,
    pub bldg_keys: HashMap<u64, String>,
}

pub(super) struct IngestPartitionOutput {
    pub compat_interner: CompatSigInterner,
    pub interner: ParentInterner,
    pub counters: IngestCounters,
    pub sample_raw: SampleIngestRaw,
}

struct StageChunkAcc {
    total_in: u64,
    total_rows: u64,
    skipped: u64,
    mailbox: u64,
    sample_stage: SampleStageMap,
    sample_bldg: HashMap<u64, String>,
}

fn parse_stage_state_code(raw: &str) -> [u8; 2] {
    let mut state = [0u8; 2];
    let sb = raw.trim().as_bytes();
    if sb.len() >= 2 && sb[0].is_ascii_alphabetic() && sb[1].is_ascii_alphabetic() {
        state[0] = sb[0].to_ascii_uppercase();
        state[1] = sb[1].to_ascii_uppercase();
    }
    state
}

fn parse_stage_geo(lat_col: &str, lon_col: &str) -> (f32, f32, bool) {
    let lat_opt = pg_field_fast(lat_col).and_then(|s| s.parse::<f64>().ok());
    let lon_opt = pg_field_fast(lon_col).and_then(|s| s.parse::<f64>().ok());
    match (lat_opt, lon_opt) {
        (Some(la), Some(lo))
            if la.abs() <= 90.0 && lo.abs() <= 180.0 && (la != 0.0 || lo != 0.0) =>
        {
            (la as f32, lo as f32, true)
        }
        _ => (0.0, 0.0, false),
    }
}

fn evaluate_registry_date_flags(
    reg_date: &str,
    args: &Args,
) -> io::Result<(bool, bool, bool, bool)> {
    if reg_date.is_empty() {
        return Ok((false, false, false, false));
    }
    if parse_iso_ymd(reg_date).is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid registry_activity_date in stage TSV: {reg_date}"),
        ));
    }
    Ok((
        reg_date >= args.recent_cutoff.as_str(),
        reg_date <= args.stale_primary_cutoff.as_str(),
        reg_date >= args.recent_12m_cutoff.as_str(),
        reg_date >= args.recent_6m_cutoff.as_str(),
    ))
}

pub(super) fn resolve_aliased_building<'a>(
    aliases: &'a OfficeAliases,
    npi: u64,
    raw_bk: &'a str,
    raw_compat_sig: String,
) -> (&'a str, String) {
    let bk = aliases.key(npi, raw_bk);
    let effective_compat_sig = if bk != raw_bk {
        alias_normalize_compat_sig(&raw_compat_sig, raw_bk, bk)
    } else {
        raw_compat_sig
    };
    (bk, effective_compat_sig)
}

/// Phase 1: Partition stage rows into K binary shards & capture raw sample observations in parallel.
/// Expected TSV columns (16; cols 14 and 15 optional):
/// 0:location_key, 1:npi, 2:first_line, 3:second_line, 4:postal_code,
/// 5:premise_key, 6:address_key, 7:type, 8:address_source_mask, 9:date_added,
/// 10:state_code, 11:lat, 12:long, 13:address_precision, 14:entity_subtype,
/// 15:registry_activity_date
fn partition_stage_rows(
    args: &Args,
    aliases: &OfficeAliases,
    compat_interner_lock: &RwLock<CompatSigInterner>,
    should_sample: bool,
    t0: Instant,
) -> io::Result<(IngestCounters, SampleStageMap, HashMap<u64, String>)> {
    let target_ingest_chunks = (args.threads * 4).max(8);
    let stage_paths: Vec<PathBuf> = (0..args.shards)
        .map(|s| shard_path(&args.work_dir, "stage", s))
        .collect();
    let stage_pool = ShardFilePool::create(&stage_paths)?;
    let stage_chunks = plan_tsv_chunks(
        &args.stage,
        target_ingest_chunks,
        MIN_PARALLEL_INGEST_CHUNK_BYTES,
    )?;

    let cutoff = args.recent_cutoff.as_str();
    let stage_accs: Result<Vec<StageChunkAcc>, io::Error> = stage_chunks
        .par_iter()
        .map(|chunk| {
            let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
            let mut sig_cache = LocalCompatSigCache::new(compat_interner_lock);
            let mut acc = StageChunkAcc {
                total_in: 0,
                total_rows: 0,
                skipped: 0,
                mailbox: 0,
                sample_stage: HashMap::new(),
                sample_bldg: HashMap::new(),
            };
            for_each_tsv_line(chunk, |line| {
                acc.total_in += 1;
                let (cols, col_count) = split_tsv_fixed::<16>(line);
                if col_count < 14 {
                    acc.skipped += 1;
                    return Ok(());
                }
                let Some(npi) = pg_field_fast(cols[1]).and_then(|s| s.parse::<u64>().ok()) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let Some(location_key) = pg_unescape_cow(cols[0]) else {
                    acc.skipped += 1;
                    return Ok(());
                };
                let first_line = pg_unescape_cow(cols[2]);
                let second_line = pg_unescape_cow(cols[3]);
                let postal_code = pg_unescape_cow(cols[4]);
                let fallback = pg_field_fast(cols[5]).or_else(|| pg_field_fast(cols[6]));
                let (street_norm_opt, unit_norm) =
                    parse_street_and_unit_norm(first_line.as_deref(), second_line.as_deref());
                let typ = pg_field_fast(cols[7]).unwrap_or("");
                let is_mailbox_row =
                    is_mailbox_canonical(street_norm_opt.as_deref().unwrap_or(""), &unit_norm);
                let is_mail = typ.eq_ignore_ascii_case("mail") || is_mailbox_row;
                let (raw_bk, raw_compat_sig) = match normalize_building_key_and_compat_with_line2(
                    first_line.as_deref(),
                    second_line.as_deref(),
                    postal_code.as_deref(),
                    fallback,
                ) {
                    (Some(bk_val), sig_val) => (bk_val, sig_val),
                    (None, _) if is_mail => (String::new(), String::new()),
                    (None, _) => {
                        acc.skipped += 1;
                        return Ok(());
                    }
                };
                if is_mailbox_row {
                    acc.mailbox += 1;
                }
                let (bk, effective_compat_sig) = if is_mail {
                    (raw_bk.as_str(), raw_compat_sig)
                } else {
                    resolve_aliased_building(aliases, npi, &raw_bk, raw_compat_sig)
                };
                let base_bldg_hash = if bk.is_empty() {
                    0
                } else {
                    xxh3_64(bk.as_bytes())
                };
                let compat_sig_id = if is_mail {
                    0
                } else {
                    sig_cache.intern(&effective_compat_sig)
                };
                let mask = pg_field_fast(cols[8])
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                let date_added = pg_field_fast(cols[9]).unwrap_or("");
                let state = parse_stage_state_code(pg_field_fast(cols[10]).unwrap_or(""));
                let (lat, lon, has_geo) = parse_stage_geo(cols[11], cols[12]);
                let prec = pg_field_fast(cols[13]).unwrap_or("");
                let is_org = is_organization_subtype(
                    (col_count >= 15).then(|| pg_field_fast(cols[14])).flatten(),
                );
                let reg_date = (col_count >= 16)
                    .then(|| pg_field_fast(cols[15]))
                    .flatten()
                    .unwrap_or("");
                let (is_recent_reg, is_stale_60m_reg, is_recent_12m_reg, is_recent_6m_reg) =
                    evaluate_registry_date_flags(reg_date, args)?;

                let is_nppes = (mask & NPPES_SOURCE_BIT) != 0;
                let is_primary = !is_mail && typ.eq_ignore_ascii_case("primary") && is_nppes;
                let is_secondary = !is_mail && typ.eq_ignore_ascii_case("secondary") && is_nppes;
                let is_recent_pri = is_primary && !date_added.is_empty() && date_added >= cutoff;
                let is_cms_doc = !is_mail && (mask & CMS_DOCTORS_SOURCE_BIT) != 0;
                let is_pecos_ffs = !is_mail && (mask & PECOS_FFS_ADDRESS_SOURCE_BIT) != 0;

                let mut flags = 0u16;
                if is_mail {
                    flags |= FLAG_IS_MAIL;
                }
                if is_primary {
                    flags |= FLAG_IS_PRIMARY;
                }
                if is_secondary {
                    flags |= FLAG_IS_NPPES_SECONDARY;
                }
                if is_recent_pri {
                    flags |= FLAG_IS_RECENT_PRI;
                }
                if is_cms_doc {
                    flags |= FLAG_IS_CMS_DOC;
                }
                if is_pecos_ffs {
                    flags |= FLAG_IS_PECOS_FFS;
                }
                if is_org {
                    flags |= FLAG_IS_ORG;
                }
                if is_recent_reg {
                    flags |= FLAG_RECENT_REGISTRY;
                }
                if is_stale_60m_reg {
                    flags |= FLAG_STALE_60M_REGISTRY;
                }
                if is_recent_12m_reg {
                    flags |= FLAG_RECENT_REGISTRY_12M;
                }
                if is_recent_6m_reg {
                    flags |= FLAG_RECENT_REGISTRY_6M;
                }
                if prec.eq_ignore_ascii_case("unknown") {
                    flags |= FLAG_PREC_UNKNOWN;
                } else if prec.eq_ignore_ascii_case("city_zip") {
                    flags |= FLAG_PREC_CITY_ZIP;
                }
                if has_geo {
                    flags |= FLAG_HAS_GEO;
                }

                let sh = (npi as usize) % args.shards;
                write_stage_rec(
                    local_bufs.buffer_mut(sh),
                    &StageRecRef {
                        npi,
                        base_bldg_hash,
                        compat_sig_id,
                        office_key: street_office_key(cols[6], prec, is_mail),
                        flags,
                        state,
                        lat,
                        lon,
                        location_key: location_key.as_ref(),
                        building_key: bk,
                        unit_norm: if is_mail { "" } else { unit_norm.as_str() },
                    },
                )?;
                local_bufs.maybe_flush(sh, &stage_pool)?;
                acc.total_rows += 1;

                if should_sample && !is_mail && npi % args.sample_mod == 0 {
                    acc.sample_bldg
                        .entry(base_bldg_hash)
                        .or_insert_with(|| bk.to_owned());
                    acc.sample_stage.entry(npi).or_default().push((
                        base_bldg_hash,
                        compat_sig_id,
                        SampleAnchorMeta {
                            has_doc: is_cms_doc,
                            has_pri: is_primary,
                            has_pecos: is_pecos_ffs,
                            is_org,
                            state,
                        },
                    ));
                }
                Ok(())
            })?;
            local_bufs.flush_all(&stage_pool)?;
            Ok(acc)
        })
        .collect();

    stage_pool.flush_all()?;
    let mut sample_stage_raw: SampleStageMap = HashMap::new();
    let mut sample_bldg_keys: HashMap<u64, String> = HashMap::new();
    let mut counters = IngestCounters::default();
    for acc in stage_accs? {
        counters.total_stage_rows_in += acc.total_in;
        counters.total_stage_rows += acc.total_rows;
        counters.stage_rows_skipped += acc.skipped;
        counters.stage_rows_mailbox += acc.mailbox;
        merge_sample_bldg_keys(&mut sample_bldg_keys, acc.sample_bldg);
        for (npi, rows) in acc.sample_stage {
            sample_stage_raw.entry(npi).or_default().extend(rows);
        }
    }
    eprintln!(
        "[{:.1}s] partitioned {} stage rows ({} skipped, {} mailbox, {} sampled NPIs)",
        t0.elapsed().as_secs_f64(),
        counters.total_stage_rows,
        counters.stage_rows_skipped,
        counters.stage_rows_mailbox,
        sample_stage_raw.len()
    );
    Ok((counters, sample_stage_raw, sample_bldg_keys))
}

/// Phase 1b: Optionally partition NPI taxonomy & primary-license TSV into K binary shards for V13 C1.
/// Expected TSV (3 cols): 0:npi, 1:is_telehealth_spec ('t'/'f'), 2:pri_lic_states_csv
fn partition_npi_taxonomy(
    args: &Args,
    tax_path: &PathBuf,
    target_ingest_chunks: usize,
    t0: Instant,
) -> io::Result<()> {
    let tax_paths: Vec<PathBuf> = (0..args.shards)
        .map(|s| shard_path(&args.work_dir, "tax", s))
        .collect();
    let tax_pool = ShardFilePool::create(&tax_paths)?;
    let tax_chunks = plan_tsv_chunks(
        std::slice::from_ref(tax_path),
        target_ingest_chunks,
        MIN_PARALLEL_INGEST_CHUNK_BYTES,
    )?;
    let tax_counts: Result<Vec<u64>, io::Error> = tax_chunks
        .par_iter()
        .map(|chunk| {
            let mut local_bufs = LocalShardBuffers::new(args.shards, LOCAL_SHARD_FLUSH_BYTES);
            let mut parsed_states: Vec<[u8; 2]> = Vec::new();
            let mut accepted = 0u64;
            for_each_tsv_line(chunk, |line| {
                let (cols, col_count) = split_tsv_fixed::<3>(line);
                if col_count < 2 {
                    return Ok(());
                }
                let Some(npi) = pg_field_fast(cols[0]).and_then(|s| s.parse::<u64>().ok()) else {
                    return Ok(());
                };
                let is_telehealth = pg_field_fast(cols[1])
                    .is_some_and(|v| matches!(v, "t" | "true" | "TRUE" | "1"));
                parsed_states.clear();
                if col_count >= 3
                    && let Some(raw_states) = pg_unescape_cow(cols[2])
                {
                    parse_pri_lic_states_csv(raw_states.as_ref(), &mut parsed_states);
                }
                if !is_telehealth && parsed_states.is_empty() {
                    return Ok(());
                }
                let sh = (npi as usize) % args.shards;
                write_tax_rec(
                    local_bufs.buffer_mut(sh),
                    npi,
                    is_telehealth,
                    &parsed_states,
                )?;
                local_bufs.maybe_flush(sh, &tax_pool)?;
                accepted += 1;
                Ok(())
            })?;
            local_bufs.flush_all(&tax_pool)?;
            Ok(accepted)
        })
        .collect();
    tax_pool.flush_all()?;
    let tax_total: u64 = tax_counts?.into_iter().sum();
    eprintln!(
        "[{:.1}s] partitioned {} npi_taxonomy rows",
        t0.elapsed().as_secs_f64(),
        tax_total
    );
    Ok(())
}

pub(super) fn partition_ingest_inputs(
    args: &Args,
    refs: &ReferenceInputs,
    interner: ParentInterner,
    should_sample: bool,
    t0: Instant,
) -> io::Result<IngestPartitionOutput> {
    let compat_interner_lock = RwLock::new(CompatSigInterner::new());
    let target_ingest_chunks = (args.threads * 4).max(8);

    let (mut counters, stage_raw, bldg_keys) = partition_stage_rows(
        args,
        &refs.aliases,
        &compat_interner_lock,
        should_sample,
        t0,
    )?;

    if let Some(ref tax_path) = args.npi_taxonomy {
        partition_npi_taxonomy(args, tax_path, target_ingest_chunks, t0)?;
    }

    let mut sample_raw = SampleIngestRaw {
        stage_raw,
        fhir_raw: HashMap::new(),
        mrf_raw: HashMap::new(),
        bldg_keys,
    };
    let interner = partition_payer_rows(
        PayerPartitionInput {
            args,
            refs,
            compat_interner_lock: &compat_interner_lock,
            target_ingest_chunks,
            should_sample,
            t0,
        },
        interner,
        &mut counters,
        &mut sample_raw,
    )?;

    Ok(IngestPartitionOutput {
        compat_interner: compat_interner_lock.into_inner().unwrap(),
        interner,
        counters,
        sample_raw,
    })
}
